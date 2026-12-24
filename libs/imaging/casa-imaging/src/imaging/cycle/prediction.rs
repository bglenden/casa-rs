// SPDX-License-Identifier: LGPL-3.0-or-later
//! Separate visibility traversals after the final tuned major cycle.

use casa_imaging_runtime::pass::{BlockPredictor, NativeBlock, PredictionDomain, SampleContent};
use num_complex::Complex32;

use super::{
    Admitted, ImagingError, ModeSet, ModelGeneration, PassError, PassPlan, PlaneRange, Residency,
    Run, prepare_model,
};

/// Persist continuum-corrected values on the tuned fit/output selection.
pub(super) fn write_corrected(run: &mut Run<'_>) -> Result<u64, ImagingError> {
    let target = run.visibility_write.expect("a split write has a target");
    let mut writer = target
        .begin_corrected(run.problem.visibility_transform())
        .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?;
    let planes = run.domains[0].operator.basis().planes();
    run.source
        .begin(
            PlaneRange::new(0, planes),
            false,
            SampleContent::Visibilities,
        )
        .map_err(|error| ImagingError::Pass(PassError::Source(error)))?;
    let mut block = NativeBlock::with_layout(run.source.maximum_block_layout());
    while run
        .source
        .fill(&mut block)
        .map_err(|error| ImagingError::Pass(PassError::Source(error)))?
    {
        if run.cancel.is_cancelled() {
            return Err(ImagingError::Pass(PassError::Cancelled));
        }
        writer
            .write(&block, &[])
            .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?;
    }
    writer
        .complete()
        .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))
}

/// Reserve the final predictor and writer before either split traversal
/// can change the observation. The same reservation covers the corrected
/// traversal, whose source and writer are a subset of this demand.
pub(super) fn admit_model(run: &Run<'_>) -> Result<Admitted<PassPlan>, ImagingError> {
    if run.wstack.is_some() {
        return super::wstack::admit_predict(run);
    }
    let team = run.teams.streaming();
    let layout = run.source.maximum_block_layout();
    let shape = layout.shape;
    let predictor_bytes = BlockPredictor::bytes_for(
        run.domains
            .iter()
            .map(|domain| (&domain.operator, &domain.resampler)),
        run.backend,
        shape,
        team.workers(),
        Some(crate::default_device_driver()),
    );
    // The full major-wave demand bounds model preparation; predictor scratch
    // is admitted separately. The source already admits its blocks and output.
    let plan = run.admit_pass(
        ModeSet::DATA,
        true,
        run.visibility_write_bytes + predictor_bytes,
        true,
    )?;
    if plan.value.residency != Residency::All {
        return Err(ImagingError::Pass(PassError::VisibilityWriteWaves));
    }
    Ok(plan)
}

/// Predict the final model on the parent selection without changing the
/// residual or its normal state, retaining its earlier admission.
pub(super) fn write_model(
    run: &mut Run<'_>,
    model: &ModelGeneration,
    plan: Admitted<PassPlan>,
) -> Result<u64, ImagingError> {
    let target = run.visibility_write.expect("a split write has a target");
    let writer = target
        .begin_prediction(run.problem.visibility_transform())
        .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?;
    if run.wstack.is_some() {
        return super::wstack::write_prediction_stream(
            run,
            model,
            writer,
            SampleContent::Prediction,
            false,
            plan.value.wstack_residency,
        );
    }
    write_prediction_stream(run, model, writer, SampleContent::Prediction)
}

/// Predict and write the final model (and optionally continuum-corrected
/// visibilities) on the tuned selection without re-gridding the residual or
/// PSF.
pub(super) fn write_tuned(
    run: &mut Run<'_>,
    model: &ModelGeneration,
    plan: Admitted<PassPlan>,
) -> Result<u64, ImagingError> {
    let target = run.visibility_write.expect("a tuned write has a target");
    if !target.writes_model() && target.writes_corrected() {
        return write_corrected(run);
    }
    let writer = target
        .begin(run.problem.visibility_transform())
        .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?;
    let content = if target.writes_corrected() {
        SampleContent::Visibilities
    } else {
        SampleContent::Prediction
    };
    if run.wstack.is_some() {
        return super::wstack::write_prediction_stream(
            run,
            model,
            writer,
            content,
            true,
            plan.value.wstack_residency,
        );
    }
    write_prediction_stream(run, model, writer, content)
}

/// Overlap source filling with prediction and disk writeback across the
/// admitted two-slot block stream.
fn write_prediction_stream(
    run: &mut Run<'_>,
    model: &ModelGeneration,
    mut writer: super::VisibilityWriter<'_>,
    content: SampleContent,
) -> Result<u64, ImagingError> {
    let team = run.teams.streaming();
    let layout = run.source.maximum_block_layout();
    let shape = layout.shape;
    let planes = PlaneRange::new(0, run.domains[0].operator.basis().planes());
    let models = run
        .domains
        .iter()
        .zip(&run.charts)
        .map(|(domain, chart)| {
            prepare_model(
                &domain.operator,
                model,
                (chart.domain, chart.window),
                planes,
                casa_imaging_runtime::pass::model_uses_half_plane(&domain.operator, run.backend),
                Some(team),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let domains = run
        .domains
        .iter()
        .zip(&models)
        .map(|(domain, model)| PredictionDomain {
            operator: &domain.operator,
            resampler: &domain.resampler,
            model: model.into(),
        })
        .collect::<Vec<_>>();
    let mut predictor = BlockPredictor::new_with_device(
        &domains,
        run.backend,
        shape,
        team.workers(),
        run.metal_stage_timing,
        Some(crate::default_device_driver()),
    )?;
    run.source
        .begin(planes, false, content)
        .map_err(|error| ImagingError::Pass(PassError::Source(error)))?;
    let mut values = vec![Complex32::default(); shape.rows * shape.channels() * shape.correlations];
    let cancel = &run.cancel;
    let source = &mut run.source;
    std::thread::scope(|scope| {
        let (full_tx, full_rx) = std::sync::mpsc::sync_channel::<
            Result<NativeBlock, casa_imaging_runtime::pass::SourceError>,
        >(2);
        let (free_tx, free_rx) = std::sync::mpsc::sync_channel::<NativeBlock>(2);
        for _ in 0..2 {
            free_tx
                .send(NativeBlock::with_layout(layout))
                .expect("free queue holds both slots");
        }
        let producer = scope.spawn(move || {
            while let Ok(mut block) = free_rx.recv() {
                if cancel.is_cancelled() {
                    return;
                }
                match source.fill_with(&mut block, Some(team)) {
                    Ok(true) => {
                        if full_tx.send(Ok(block)).is_err() {
                            return;
                        }
                    }
                    Ok(false) => return,
                    Err(error) => {
                        let _ = full_tx.send(Err(error));
                        return;
                    }
                }
            }
        });
        let mut loop_error: Option<ImagingError> = None;
        for message in full_rx {
            let block = match message {
                Ok(block) => block,
                Err(error) => {
                    loop_error = Some(ImagingError::Pass(PassError::Source(error)));
                    break;
                }
            };
            if cancel.is_cancelled() {
                loop_error = Some(ImagingError::Pass(PassError::Cancelled));
                break;
            }
            let cells = block.len() * block.channels() * block.correlations();
            if let Err(error) = predictor.predict_into(&block, team, &mut values[..cells]) {
                loop_error = Some(ImagingError::Pass(error));
                break;
            }
            if let Err(error) = writer.write(&block, &values[..cells]) {
                loop_error = Some(ImagingError::Pass(PassError::VisibilityWrite(error)));
                break;
            }
            let _ = free_tx.send(block);
        }
        drop(free_tx);
        if producer.join().is_err() && loop_error.is_none() {
            loop_error = Some(ImagingError::Pass(PassError::ProducerPanicked));
        }
        if let Some(error) = loop_error {
            return Err(error);
        }
        writer
            .complete()
            .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))
    })
}
