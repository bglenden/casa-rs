// SPDX-License-Identifier: LGPL-3.0-or-later
//! Major-cycle, admission, and `savemodel='modelcolumn'` orchestration for
//! widefield improved W-stacking (`wgridder`).

use casa_imaging_deconvolution::{ModelGeneration, PassAppender};
use casa_imaging_model::CompiledProblem;
use casa_imaging_operator::{
    DeviceAccounting, ModeSet, PlaneRange, WStackConfig, WStackPlan, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BoundedSource, Cancel, MetalSvdAdmission, PassError, PassSummary, Residency,
    SampleContent, VisibilitySink, WStackPass, WStackResidency, WStackStoreState, WorkerTeam,
    plan_wstack_residency, run_wstack_major_cycle, run_wstack_predict_to_sink,
    scan_wstack_max_abs_w, wstack_pass_owners,
};
use casa_imaging_runtime::{Admitted, Demand, OwnerBytes, Reservation, admit_owned, free_memory};

use super::super::ImagingError;
use super::super::charts::Chart;
use super::super::images::{model_images, pass_images};
use super::super::measurement::DomainOperator;
use super::super::observation_source::WriteCharge;
use super::super::visibility_write::VisibilityWriter;
use super::{PassPlan, Run, SeparatePsf, continuation};

/// Persistent W-stacking state carried on [`Run`] across major cycles.
///
/// Field declaration order guarantees `state` (owning
/// [`casa_imaging_operator::WStackSampleStore`]) drops BEFORE `store_reservation`
/// returns its `OwnerBytes` to the global pool.
pub(super) struct WStackRunState {
    pub(super) plan: WStackPlan,
    pub(super) max_samples: usize,
    pub(super) last_residency: WStackResidency,
    pub(super) state: WStackStoreState,
    pub(super) store_reservation: Reservation,
}

impl WStackRunState {
    /// Release any resident sample store and its reservation immediately.
    pub(super) fn drop_store(&mut self) {
        self.state.store = None;
        self.store_reservation = Reservation::none();
    }
}

/// Whether `domains` is a single widefield domain configured for W-stacking.
#[must_use]
pub(super) fn is_active(domains: &[DomainOperator]) -> bool {
    domains.len() == 1 && domains[0].wstack.is_some()
}

/// Upper-bound selected sample count (`rows * channels`) for `problem`.
#[must_use]
pub(crate) fn estimated_selected_samples(problem: &CompiledProblem, channels: usize) -> usize {
    let rows: u64 = problem
        .observation()
        .sources()
        .iter()
        .map(|s| s.selection().samples())
        .sum();
    usize::try_from(rows.saturating_mul(channels as u64)).unwrap_or(u32::MAX as usize)
}

/// Build [`WStackRunState`] after weighting completes, determining exact
/// image-frame `max(|w|)` from `weighting` (or scanning `source` if weighting
/// did not build a density grid).
#[allow(clippy::too_many_arguments)]
pub(super) fn open(
    problem: &CompiledProblem,
    domains: &[DomainOperator],
    weighting: &WeightingGeneration,
    source: &mut dyn BoundedSource,
    streaming: &WorkerTeam,
    cancel: &Cancel,
    writes_model: bool,
) -> Result<Option<WStackRunState>, ImagingError> {
    if !is_active(domains) {
        return Ok(None);
    }
    let domain = &domains[0];
    let spec = domain.wstack.expect("is_active checked wstack");
    let observed_w = match weighting.observed_max_abs_w_lambda() {
        Some(w) => w,
        None => scan_wstack_max_abs_w(
            &domain.operator,
            &domain.resampler,
            source,
            streaming,
            cancel,
        )?,
    };
    let w_max = observed_w
        .max(spec.contract_max_w_lambda)
        .min(spec.admit_rule.max_admitted_w());
    let plan = WStackPlan::new(
        domain.operator.geometry().clone(),
        domain.operator.basis(),
        domain.operator.polarization().clone(),
        w_max,
        Some(spec.admit_rule),
        WStackConfig::default(),
    );
    let max_samples = estimated_selected_samples(problem, source.maximum_block().channels());
    tracing::info!(
        grid_nx = plan.geometry().grid_shape()[0],
        grid_ny = plan.geometry().grid_shape()[1],
        n_w = plan.n_w(),
        n_buckets = plan.n_buckets(),
        w_uv = plan.uv_kernel().width,
        w_w = plan.w_kernel().width,
        w_max_lambda = format_args!("{w_max:.1}"),
        max_samples,
        "wstack plan finalized"
    );
    let init_res = WStackResidency::Resident {
        max_samples,
        store_bytes: 0,
    };
    Ok(Some(WStackRunState {
        plan,
        max_samples,
        last_residency: init_res,
        state: WStackStoreState::empty(writes_model),
        store_reservation: Reservation::none(),
    }))
}

/// Drop any cached resident store when a tighter phase (such as a minor cycle)
/// needs memory headroom.
pub(super) fn drop_store(slot: &mut Option<WStackRunState>) {
    if let Some(ws) = slot.as_mut() {
        ws.drop_store();
    }
}

/// Transfer the exact `resident_bytes()` of a newly populated resident
/// [`casa_imaging_operator::WStackSampleStore`] from the pass reservation into `store_reservation`,
/// or drop the store on the final pass.
pub(super) fn retain_store(
    slot: &mut Option<WStackRunState>,
    keep: bool,
    pass: &mut Reservation,
    retained_memory: u64,
    resident_normal: u64,
) {
    let Some(ws) = slot.as_mut() else {
        return;
    };
    if !keep {
        ws.drop_store();
        return;
    }
    if ws.state.store.is_none() || ws.store_reservation.memory() > 0 {
        return;
    }
    let needed = ws.state.resident_bytes();
    let total_held = retained_memory.saturating_add(pass.memory());
    if needed > 0 && pass.memory() >= needed && total_held.saturating_sub(resident_normal) >= needed
    {
        let mut charge = pass.split(needed);
        charge.reassign(OwnerBytes {
            visibilities: needed,
            ..Default::default()
        });
        ws.store_reservation = charge;
    } else {
        ws.drop_store();
    }
}

/// Admit one W-stacking major-cycle pass, choosing `Resident` or bounded
/// `StreamingChunks` based on free memory.
pub(super) fn admit_pass(
    run: &Run<'_>,
    modes: ModeSet,
    with_model: bool,
    besides: u64,
    writes: bool,
) -> Result<Admitted<PassPlan>, ImagingError> {
    let ws = run.wstack.as_ref().expect("wstack active");
    let (image_reader, stitched_bytes_per_channel) = run.pass_image_bytes(modes);
    let workers = run.teams.streaming().workers();
    let precision = run.domains[0].operator.precision();
    let accounting = (run.backend == BackendChoice::Metal)
        .then_some(crate::default_device_driver() as &dyn DeviceAccounting);
    let block_layout = run.source.maximum_block_layout();
    let store_reserved = ws.state.store.is_some() && ws.store_reservation.memory() > 0;
    let writes_inline_blocks = !store_reserved && writes && with_model;
    let write_charge = writes.then_some(run.visibility_write_charge);
    let write_queue = write_charge.map(WriteCharge::wstack_queue);
    let besides = besides
        .saturating_add(image_reader)
        .saturating_add(stitched_bytes_per_channel)
        .saturating_add(write_charge.map_or(0, |c| c.updater.saturating_add(c.patch)));
    let free = free_memory(&run.host, &run.policy).saturating_sub(besides);

    let residency = if store_reserved {
        WStackResidency::Resident {
            max_samples: ws
                .state
                .store
                .as_ref()
                .map_or(ws.max_samples, |s| s.total_samples()),
            store_bytes: ws.store_reservation.memory(),
        }
    } else {
        plan_wstack_residency(
            &ws.plan,
            ws.max_samples,
            free,
            modes,
            with_model,
            writes_inline_blocks,
            write_queue,
            precision,
            run.backend,
            accounting,
            block_layout,
            workers,
        )
    };
    let mut owners = wstack_pass_owners(
        &ws.plan,
        residency,
        store_reserved,
        modes,
        with_model,
        writes_inline_blocks,
        write_queue,
        precision,
        run.backend,
        accounting,
        block_layout,
        workers,
    );
    owners.scratch = owners.scratch.saturating_add(besides);
    let memory = owners.total();
    let reservation = admit_owned(
        &run.host,
        &run.policy,
        &Demand {
            phase: "major-cycle pass (wstack)",
            memory,
        },
        0,
        owners,
    )?;
    Ok(Admitted {
        value: PassPlan {
            residency: Residency::All,
            chunk_placements: casa_imaging_runtime::pass::CHUNK_PLACEMENTS,
            chunk_sets: 1,
            metal_svd: MetalSvdAdmission::None,
            wstack_residency: Some(residency),
        },
        reservation,
    })
}

/// Execute one W-stacking major-cycle pass and append its normal images into
/// `state`.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_pass(
    run: &mut Run<'_>,
    modes: ModeSet,
    model: Option<&ModelGeneration>,
    plan: PassPlan,
    mut state: PassAppender<'_>,
    initial: bool,
    mut writer: Option<&mut VisibilityWriter<'_>>,
) -> Result<PassSummary, ImagingError> {
    let team = run.teams.streaming();
    let compute_team = run.teams.compute();
    let Chart { domain, window } = run.charts[0];
    let model_imgs = model
        .map(|generation| model_images(generation, (domain, window), PlaneRange::new(0, 1), false))
        .transpose()?;
    let precision = run.domains[0].operator.precision();
    let writes_corrected = run
        .visibility_write
        .as_ref()
        .is_some_and(|t| t.writes_corrected());
    let write_content = if writes_corrected {
        SampleContent::Visibilities
    } else {
        SampleContent::Prediction
    };

    let mut ws = run.wstack.take().expect("wstack active");
    let residency = plan
        .wstack_residency
        .expect("wstack admit_pass sets wstack_residency");
    ws.last_residency = residency;

    let pass = WStackPass {
        plan: &ws.plan,
        operator: &run.domains[0].operator,
        resampler: &run.domains[0].resampler,
        weighting: &run.weighting,
        modes,
        model: model_imgs.as_ref(),
        precision,
        backend: run.backend,
        residency,
        metal_stage_timing: run.metal_stage_timing,
        write_content,
    };

    let predictions = writer.as_deref().map(VisibilityWriter::needs_predictions);
    let mut write_cb = |blk: &_, preds: &[_]| match writer.as_deref_mut() {
        Some(w) => w.write(blk, preds),
        None => Ok(()),
    };
    let mut sink = predictions.map(|predictions| VisibilitySink {
        predictions,
        write: &mut write_cb,
    });
    let driver = (run.backend == BackendChoice::Metal).then_some(crate::default_device_driver());
    let run_res = run_wstack_major_cycle(
        &pass,
        &mut ws.state,
        run.source.as_mut(),
        team,
        &run.cancel,
        driver,
        sink.as_mut(),
    );
    run.wstack = Some(ws);
    let (images, summary) = run_res?;

    let basis = run.domains[0].operator.basis();
    let refills_saved_sums = !run.forms.psf
        && run.forms.residual
        && !run.outlier_products.is_empty()
        && state.needs_scalar_weight();
    let gridded_sum = refills_saved_sums.then(|| images.data_sumwt(0, 0, 0));
    let stitched = run
        .stitch
        .accept(
            0,
            pass_images(0, &images, initial, basis, Some(compute_team)),
        )
        .map_err(|error| ImagingError::Pass(PassError::Images(error.into())))?;
    if let Some(mut pass_imgs) = stitched {
        let separate = SeparatePsf::for_window(
            &mut run.separate_psf,
            initial,
            &mut pass_imgs,
            run.problem.geometry().spectral().output_channels(),
        )?;
        if !modes.data {
            continuation::set_residual(
                run.existing.as_ref(),
                &mut pass_imgs,
                basis.data_terms(),
                !run.outlier_products.is_empty(),
            )
            .map_err(|error| ImagingError::Pass(PassError::Images(Box::new(error))))?;
        }
        if let Some(sd) = &mut run.single_dish {
            sd.combine(&mut pass_imgs, model)
                .map_err(|e| ImagingError::Pass(PassError::Images(e)))?;
        }
        let appended = compute_team
            .install(|| match gridded_sum {
                Some(sum) => state.append_with_scalar_weight(pass_imgs, sum),
                None => state.append(pass_imgs),
            })
            .map_err(|error| ImagingError::Pass(PassError::Images(Box::new(error))));
        drop(separate);
        appended?;
    }
    Ok(summary)
}

/// Admit standalone final-model prediction (`predict_final_model`) for W-stacking.
///
/// Drops any retained store immediately when reuse is disallowed (mandatory
/// fresh parent traversal) or when the store lacks prediction-only samples,
/// and retries without a reusable store if keeping it does not fit.
pub(super) fn admit_predict(
    run: &mut Run<'_>,
    reuse_resident: bool,
) -> Result<Admitted<PassPlan>, ImagingError> {
    let can_reuse = reuse_resident
        && run.wstack.as_ref().is_some_and(|ws| {
            ws.state.includes_prediction_only
                && ws.state.store.is_some()
                && ws.store_reservation.memory() > 0
        });
    if !can_reuse {
        drop_store(&mut run.wstack);
    }
    match admit_pass(run, ModeSet::DATA, true, 0, true) {
        Ok(admitted) => Ok(admitted),
        Err(ImagingError::Admission(_)) if can_reuse => {
            drop_store(&mut run.wstack);
            admit_pass(run, ModeSet::DATA, true, 0, true)
        }
        Err(error) => Err(error),
    }
}

/// Execute standalone final-model prediction (`savemodel='modelcolumn'`) via
/// W-stacking, reusing the resident store when available and aligned.
pub(super) fn write_prediction_stream(
    run: &mut Run<'_>,
    model: &ModelGeneration,
    mut writer: VisibilityWriter<'_>,
    content: SampleContent,
    reuse_resident: bool,
    planned_residency: Option<WStackResidency>,
) -> Result<u64, ImagingError> {
    let team = run.teams.streaming();
    let Chart { domain, window } = run.charts[0];
    let model_imgs = model_images(model, (domain, window), PlaneRange::new(0, 1), false)?;
    let precision = run.domains[0].operator.precision();
    let ws = run.wstack.as_ref().expect("wstack active");
    let can_reuse = reuse_resident && ws.state.includes_prediction_only;
    debug_assert!(
        can_reuse || ws.state.store.is_none(),
        "fresh WStack prediction must release any retained store before admission"
    );
    let resident_store = if can_reuse {
        ws.state.store.as_ref()
    } else {
        None
    };
    let chunk_samples = match planned_residency.unwrap_or(ws.last_residency) {
        WStackResidency::StreamingChunks { chunk_samples, .. } => chunk_samples,
        WStackResidency::Resident { max_samples, .. } => max_samples.max(1),
    };
    let mut write_cb = |blk: &_, preds: &[_]| writer.write(blk, preds);
    let mut sink = VisibilitySink {
        predictions: true,
        write: &mut write_cb,
    };
    let driver = (run.backend == BackendChoice::Metal).then_some(crate::default_device_driver());
    run_wstack_predict_to_sink(
        &ws.plan,
        &run.domains[0].operator,
        &run.domains[0].resampler,
        &model_imgs,
        precision,
        run.backend,
        run.metal_stage_timing,
        resident_store,
        chunk_samples,
        content,
        run.source.as_mut(),
        team,
        &run.cancel,
        driver,
        &mut sink,
    )?;
    writer
        .complete()
        .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))
}
