// SPDX-License-Identifier: LGPL-3.0-or-later
//! Widefield improved W-stacking (`wgridder`) major-cycle pass, bounded
//! streaming-chunk fallback, and `savemodel='modelcolumn'` prediction writer.
//!
//! Zero direct dependency on `casa-imaging-metal` (ADR-0016 Amendment 14):
//! GPU execution routes exclusively through [`DeviceDriver::create_wstacker`]
//! and [`casa_imaging_operator::DeviceAccounting::wstack_layer_bytes`].

use std::f64::consts::TAU;
use std::time::Instant;

use casa_imaging_operator::{
    CfKey, CpuWStacker, DeviceDriver, DeviceWStacker, GridPrecision, MeasurementOperator, ModeSet,
    ModelImages, ModelPrescale, NativeRow, NormalImages, OperatorError, Placement, PlaneRange,
    SampleBuffer, SpectralResampler, WStackPlan, WStackSampleStore, WStackStoreBuilder,
    WeightingGeneration, accumulate_normal_images,
};
use num_complex::{Complex32, Complex64};

mod plan;

#[cfg(test)]
use plan::MIN_STREAMING_CHUNK_SAMPLES;
use plan::{INGEST_CHUNKS_PER_WORKER, max_pending_blocks};
pub use plan::{
    WStackResidency, WStackStoreState, WStackWriteQueue, plan_wstack_residency,
    wstack_ingest_scratch_bytes, wstack_layer_working_bytes, wstack_pass_owners,
    wstack_store_estimated_bytes, wstack_write_chunk_block_bytes, wstack_write_values_bytes,
};

#[cfg(test)]
use super::BlockShape;
use super::stream::stream_blocks;
use super::{
    BackendChoice, BoundedSource, CHUNK_PLACEMENTS, Cancel, NativeBlock, PassError, PassSummary,
    SampleContent, VisibilitySink, WorkerTeam, chunk_ranges, chunk_rows, slices,
};

/// CASA `C::c` (metres per second).
const SPEED_OF_LIGHT_M_PER_S: f64 = 299_792_458.0;

/// Fast `FlagsAndWeights`-only traversal scanning exact image-frame `max(|w|)`
/// in wavelengths when [`WeightingGeneration::observed_max_abs_w_lambda`] is
/// `None` (e.g. `Natural` or `Radial` weighting).
///
/// # Errors
///
/// Propagates source I/O or cancellation errors.
pub fn scan_wstack_max_abs_w(
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<f64, PassError> {
    let npol = operator.polarization().correlations().len();
    let all_pol_mask = (1_u32 << npol) - 1;
    let predict_autocorr = resampler.predicts_autocorrelations();
    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            SampleContent::FlagsAndWeights,
        )
        .map_err(PassError::Source)?;
    let mut max_w = 0.0_f64;
    stream_blocks(source, cancel, false, Some(team), |block| {
        for row_idx in 0..block.len() {
            let row = block.row(0, row_idx);
            if row.row_flag {
                continue;
            }
            if !predict_autocorr && row.context.antennas[0] == row.context.antennas[1] {
                continue;
            }
            let w_m = row.uvw_m[2].abs();
            if !w_m.is_finite() || w_m == 0.0 {
                continue;
            }
            for (ch, &freq_hz) in row.frequencies_hz.iter().enumerate() {
                if row.flags.channel_flag_bits(npol, ch) == all_pol_mask {
                    continue;
                }
                let w_lam = w_m * (freq_hz / SPEED_OF_LIGHT_M_PER_S);
                if w_lam.is_finite() && w_lam > max_w {
                    max_w = w_lam;
                }
            }
        }
        Ok(())
    })?;
    Ok(max_w)
}

enum WStackExecutor {
    Cpu(Box<CpuWStacker>),
    Device(Box<dyn DeviceWStacker>),
}

impl WStackExecutor {
    fn new<D: DeviceDriver>(
        plan: &WStackPlan,
        precision: GridPrecision,
        backend: BackendChoice,
        driver: Option<&D>,
        fft_threads: usize,
        stage_timing: bool,
    ) -> Result<Self, PassError> {
        if backend == BackendChoice::Metal
            && let Some(driver) = driver
            && let Some(dev) = driver.create_wstacker(plan, fft_threads, stage_timing)?
        {
            return Ok(Self::Device(dev));
        }
        Ok(Self::Cpu(Box::new(CpuWStacker::new(
            plan.clone(),
            precision,
        ))))
    }

    fn grid_data_psf(
        &mut self,
        store: &WStackSampleStore,
        modes: ModeSet,
        team: &WorkerTeam,
    ) -> Result<NormalImages, OperatorError> {
        match self {
            Self::Cpu(cpu) => cpu.grid_data_psf(store, modes, team),
            Self::Device(dev) => dev.grid_data_psf(store, modes),
        }
    }

    fn predict_shifted(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        team: &WorkerTeam,
    ) -> Result<Vec<Complex32>, OperatorError> {
        match self {
            Self::Cpu(cpu) => cpu.predict_shifted(store, model, prescale, team),
            Self::Device(dev) => dev.predict_shifted(store, model, prescale),
        }
    }

    fn predict_and_grid_residual(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        modes: ModeSet,
        return_predictions: bool,
        team: &WorkerTeam,
    ) -> Result<(NormalImages, Option<Vec<Complex32>>), OperatorError> {
        match self {
            Self::Cpu(cpu) => cpu.predict_and_grid_residual(
                store,
                model,
                prescale,
                modes,
                return_predictions,
                team,
            ),
            Self::Device(dev) => {
                dev.predict_and_grid_residual(store, model, prescale, modes, return_predictions)
            }
        }
    }
}

/// Parameters of one W-stacking major-cycle pass.
pub struct WStackPass<'a> {
    /// Compiled W-stacking plan for the single widefield domain.
    pub plan: &'a WStackPlan,
    /// Measurement operator (with lightweight `Spheroidal` placeholder `cf`).
    pub operator: &'a MeasurementOperator,
    /// Direct spectral resampler (`Constant` or `Taylor`).
    pub resampler: &'a SpectralResampler,
    /// Global imaging weighting generation.
    pub weighting: &'a WeightingGeneration,
    /// Modes to grid (`DATA`, `PSF`, or `DATA_PSF`).
    pub modes: ModeSet,
    /// Model images for residual gridding and/or `savemodel` prediction.
    pub model: Option<&'a ModelImages>,
    /// Target gridding precision (`F64` on CPU, `F32` on Metal).
    pub precision: GridPrecision,
    /// Execution backend (`Cpu` or `Metal`).
    pub backend: BackendChoice,
    /// Residency choice planned by [`plan_wstack_residency`].
    pub residency: WStackResidency,
    /// Enable Metal stage timing logs.
    pub metal_stage_timing: bool,
    /// Content needed when streaming blocks to `VisibilitySink`
    /// (`SampleContent::Visibilities` when also writing corrected data, else
    /// `SampleContent::Prediction`).
    pub write_content: SampleContent,
}

/// Run one widefield W-stacking major-cycle pass (either reusing/populating the
/// resident [`WStackSampleStore`] or streaming bounded chunks) and optionally
/// writing predictions to `visibilities`.
///
/// # Errors
///
/// Propagates operator, device, source, cancellation, or visibility-write errors.
#[allow(clippy::too_many_arguments)]
pub fn run_wstack_major_cycle<D: DeviceDriver>(
    pass: &WStackPass<'_>,
    state: &mut WStackStoreState,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    driver: Option<&D>,
    visibilities: Option<&mut VisibilitySink<'_>>,
) -> Result<(NormalImages, PassSummary), PassError> {
    let sink_predictions = visibilities.as_ref().is_some_and(|s| s.predictions);
    let needs_preds = sink_predictions && pass.model.is_some();

    match pass.residency {
        // When no resident store is cached yet AND a visibility writer is armed
        // (e.g. `niter=0, savemodel='modelcolumn'` or a store evicted before the
        // final pass), NEVER open two `source.begin(...)` traversals on the
        // armed source: execute the fused single-traversal chunk path instead.
        WStackResidency::Resident { max_samples, .. }
            if state.store.is_none() && visibilities.is_some() =>
        {
            run_wstack_streaming_chunks(
                pass,
                max_samples,
                source,
                team,
                cancel,
                driver,
                visibilities,
            )
        }
        WStackResidency::Resident { .. } => {
            if state.store.is_none() {
                let t_ingest = Instant::now();
                let (store, samples, blocks) = ingest_resident_store(
                    pass.plan,
                    pass.operator,
                    pass.resampler,
                    pass.weighting,
                    state.includes_prediction_only || needs_preds,
                    source,
                    team,
                    cancel,
                )?;
                tracing::info!(
                    samples,
                    blocks,
                    buckets = store.buckets().len(),
                    layers = pass.plan.n_w(),
                    resident_mb = format_args!("{:.1}", store.resident_bytes() as f64 / 1e6),
                    elapsed_s = format_args!("{:.2}", t_ingest.elapsed().as_secs_f64()),
                    "wstack resident store ingested"
                );
                state.store = Some(store);
                state.samples = samples;
                state.blocks = blocks;
            }
            let (total_samples, images, preds_opt) = {
                let store = state.store.as_ref().expect("store populated");
                let total_samples = store.total_samples();
                let mut exec = WStackExecutor::new(
                    pass.plan,
                    pass.precision,
                    pass.backend,
                    driver,
                    team.workers(),
                    pass.metal_stage_timing,
                )?;
                let (images, preds_opt) = match pass.model {
                    Some(model) => exec.predict_and_grid_residual(
                        store,
                        model,
                        ModelPrescale::Unit,
                        pass.modes,
                        needs_preds,
                        team,
                    )?,
                    None => (exec.grid_data_psf(store, pass.modes, team)?, None),
                };
                (total_samples, images, preds_opt)
            };
            if let Some(sink) = visibilities {
                // Release the resident sample store before opening MS write
                // buffers (`savemodel` is the final pass and never reads the
                // store again), cutting peak RSS by `store.resident_bytes()`.
                state.store = None;
                if let Some(preds) = preds_opt.as_deref() {
                    write_predictions_from_resident(
                        pass.plan,
                        pass.operator,
                        pass.resampler,
                        preds,
                        total_samples,
                        pass.write_content,
                        source,
                        team,
                        cancel,
                        sink,
                    )?;
                } else {
                    write_empty_predictions(
                        source,
                        pass.operator,
                        pass.write_content,
                        cancel,
                        sink,
                    )?;
                }
            }
            let summary = PassSummary {
                samples: state.samples,
                blocks: state.blocks,
                row_work: Vec::new(),
            };
            Ok((images, summary))
        }
        WStackResidency::StreamingChunks { chunk_samples, .. } => run_wstack_streaming_chunks(
            pass,
            chunk_samples,
            source,
            team,
            cancel,
            driver,
            visibilities,
        ),
    }
}

/// Standalone final model prediction + writeback (`savemodel='modelcolumn'`
/// via `predict_final_model` or `calcres=False`).
///
/// Reuses `resident_store` when present and matching the selection
/// (`reuse_store == true`); otherwise ingests `source` with
/// `SampleContent::Prediction` in bounded chunks.
///
/// # Errors
///
/// Propagates operator, device, source, cancellation, or write errors.
#[allow(clippy::too_many_arguments)]
pub fn run_wstack_predict_to_sink<D: DeviceDriver>(
    plan: &WStackPlan,
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    model: &ModelImages,
    precision: GridPrecision,
    backend: BackendChoice,
    metal_stage_timing: bool,
    resident_store: Option<&WStackSampleStore>,
    chunk_samples: usize,
    content: SampleContent,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    driver: Option<&D>,
    sink: &mut VisibilitySink<'_>,
) -> Result<(), PassError> {
    if let Some(store) = resident_store {
        let preds = {
            let mut exec = WStackExecutor::new(
                plan,
                precision,
                backend,
                driver,
                team.workers(),
                metal_stage_timing,
            )?;
            exec.predict_shifted(store, model, ModelPrescale::Unit, team)?
        };
        return write_predictions_from_resident(
            plan,
            operator,
            resampler,
            &preds,
            store.total_samples(),
            content,
            source,
            team,
            cancel,
            sink,
        );
    }

    // Fresh prediction traversal (e.g. parent selection or non-resident fallback):
    // stream bounded chunks of blocks, predict each chunk, and write back.
    let mut exec = WStackExecutor::new(
        plan,
        precision,
        backend,
        driver,
        team.workers(),
        metal_stage_timing,
    )?;
    let npol = operator.polarization().correlations().len();
    let layout = source.maximum_block_layout();
    let max_block = layout.shape;
    let chunk_cap = chunk_samples.max(1);
    let pending_cap = max_pending_blocks(layout, chunk_cap);
    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            content,
        )
        .map_err(PassError::Source)?;

    let mut builder: Option<WStackStoreBuilder> = None;
    let mut pending_blocks: Vec<NativeBlock> = Vec::with_capacity(pending_cap);
    let mut row_buf = SampleBuffer::with_capacity(npol, max_block.channels().max(1));
    let mut values =
        vec![Complex32::default(); max_block.rows * max_block.channels() * max_block.correlations];

    let flush_chunk = |builder: &mut Option<WStackStoreBuilder>,
                       pending: &mut Vec<NativeBlock>,
                       exec: &mut WStackExecutor,
                       values: &mut [Complex32],
                       sink: &mut VisibilitySink<'_>|
     -> Result<(), PassError> {
        if pending.is_empty() {
            return Ok(());
        }
        let (preds, expected_samples) = match builder.take() {
            Some(b) if !b.is_empty() => {
                let finished = b.finish(team)?;
                let total = finished.total_samples();
                let preds = exec.predict_shifted(&finished, model, ModelPrescale::Unit, team)?;
                (preds, total)
            }
            _ => (Vec::new(), 0),
        };
        let mut cursor = 0_usize;
        for blk in pending.drain(..) {
            let cells = blk.len() * blk.channels() * blk.correlations();
            unshift_block_predictions(
                plan,
                operator,
                resampler,
                &blk,
                &preds,
                &mut cursor,
                &mut values[..cells],
            );
            (sink.write)(&blk, &values[..cells]).map_err(PassError::VisibilityWrite)?;
        }
        debug_assert_eq!(cursor, expected_samples);
        Ok(())
    };

    loop {
        if cancel.is_cancelled() {
            return Err(PassError::Cancelled);
        }
        if pending_blocks.len() >= pending_cap {
            flush_chunk(
                &mut builder,
                &mut pending_blocks,
                &mut exec,
                &mut values,
                sink,
            )?;
        }
        let mut block = NativeBlock::with_layout(layout);
        if !source
            .fill_with(&mut block, Some(team))
            .map_err(PassError::Source)?
        {
            drop(block);
            break;
        }
        let block_est = block.len().saturating_mul(block.channels());
        if !pending_blocks.is_empty()
            && builder
                .as_ref()
                .map_or(0, WStackStoreBuilder::len)
                .saturating_add(block_est)
                > chunk_cap
        {
            flush_chunk(
                &mut builder,
                &mut pending_blocks,
                &mut exec,
                &mut values,
                sink,
            )?;
        }
        let b = builder.get_or_insert_with(|| WStackSampleStore::builder(plan.clone()));
        for row_idx in 0..block.len() {
            row_buf.clear();
            place_prediction_only_row(
                operator,
                resampler,
                plan,
                &block.row(0, row_idx),
                &mut row_buf,
            );
            b.push_block_with_options(&row_buf.block(), true, None)?;
        }
        pending_blocks.push(block);
    }
    flush_chunk(
        &mut builder,
        &mut pending_blocks,
        &mut exec,
        &mut values,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_resident_store(
    plan: &WStackPlan,
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    weighting: &WeightingGeneration,
    include_prediction_only: bool,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<(WStackSampleStore, u64, u64), PassError> {
    let npol = operator.polarization().correlations().len();
    let maximum = source.maximum_block();
    let count = team.workers() * INGEST_CHUNKS_PER_WORKER;
    let row = maximum.channels().max(1);
    let rows_per_chunk = chunk_rows(row, maximum.rows, count, CHUNK_PLACEMENTS);
    let placements = rows_per_chunk * row;
    let mut chunks = (0..count)
        .map(|_| (0..0, SampleBuffer::with_capacity(npol, placements)))
        .collect::<Vec<_>>();

    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            SampleContent::Visibilities,
        )
        .map_err(PassError::Source)?;

    let mut builder = WStackSampleStore::builder(plan.clone());
    let mut placed_samples = 0_u64;
    let blocks = stream_blocks(source, cancel, false, Some(team), |block| {
        for slice in slices(block.len(), count, rows_per_chunk) {
            let mut used = 0;
            for ((range, _), rows) in chunks.iter_mut().zip(chunk_ranges(slice, count)) {
                *range = rows;
                used += 1;
            }
            team.for_each_mut(&mut chunks[..used], |_, (range, buffer)| {
                buffer.clear();
                let mut row_items = Vec::new();
                for row_idx in range.clone() {
                    place_row_for_wstack(
                        operator,
                        resampler,
                        weighting,
                        plan,
                        &block.row(0, row_idx),
                        include_prediction_only,
                        buffer,
                        &mut row_items,
                    )?;
                }
                Ok::<_, PassError>(())
            })?;
            for (_, buffer) in &chunks[..used] {
                let b = buffer.block();
                placed_samples += count_weighted_samples(&b);
                builder.push_block_with_options(&b, include_prediction_only, None)?;
            }
        }
        Ok(())
    })?;

    let store = builder.finish(team)?;
    Ok((store, placed_samples, blocks))
}

#[allow(clippy::too_many_arguments)]
fn run_wstack_streaming_chunks<D: DeviceDriver>(
    pass: &WStackPass<'_>,
    chunk_samples: usize,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    driver: Option<&D>,
    mut visibilities: Option<&mut VisibilitySink<'_>>,
) -> Result<(NormalImages, PassSummary), PassError> {
    let sink_predictions = visibilities.as_ref().is_some_and(|s| s.predictions);
    let chunk_cap = chunk_samples.max(1);
    if sink_predictions && let (Some(model), Some(sink)) = (pass.model, visibilities.as_deref_mut())
    {
        return run_wstack_streaming_write_predictions(
            pass, model, chunk_cap, source, team, cancel, driver, sink,
        );
    }

    let npol = pass.operator.polarization().correlations().len();
    let maximum = source.maximum_block();
    let count = team.workers() * INGEST_CHUNKS_PER_WORKER;
    let row = maximum.channels().max(1);
    let rows_per_chunk = chunk_rows(row, maximum.rows, count, CHUNK_PLACEMENTS);
    let placements = rows_per_chunk * row;
    let mut chunks = (0..count)
        .map(|_| (0..0, SampleBuffer::with_capacity(npol, placements)))
        .collect::<Vec<_>>();

    let mut exec = WStackExecutor::new(
        pass.plan,
        pass.precision,
        pass.backend,
        driver,
        team.workers(),
        pass.metal_stage_timing,
    )?;

    source
        .begin(
            PlaneRange::new(0, pass.operator.basis().planes()),
            false,
            SampleContent::Visibilities,
        )
        .map_err(PassError::Source)?;

    let mut builder = WStackSampleStore::builder(pass.plan.clone());
    let mut total_images: Option<NormalImages> = None;
    let mut total_samples = 0_u64;
    let zeros = if sink_predictions {
        vec![Complex32::default(); maximum.rows * maximum.channels() * maximum.correlations]
    } else {
        Vec::new()
    };

    let flush_store = |builder: &mut WStackStoreBuilder,
                       exec: &mut WStackExecutor,
                       total_images: &mut Option<NormalImages>|
     -> Result<(), PassError> {
        if builder.is_empty() {
            return Ok(());
        }
        let store = std::mem::replace(builder, WStackSampleStore::builder(pass.plan.clone()))
            .finish(team)?;
        let chunk_img = match pass.model {
            Some(model) => {
                exec.predict_and_grid_residual(
                    &store,
                    model,
                    ModelPrescale::Unit,
                    pass.modes,
                    false,
                    team,
                )?
                .0
            }
            None => exec.grid_data_psf(&store, pass.modes, team)?,
        };
        match total_images {
            Some(acc) => accumulate_normal_images(acc, &chunk_img),
            None => *total_images = Some(chunk_img),
        }
        Ok(())
    };

    let blocks = stream_blocks(source, cancel, false, Some(team), |block| {
        for slice in slices(block.len(), count, rows_per_chunk) {
            let mut used = 0;
            for ((range, _), rows) in chunks.iter_mut().zip(chunk_ranges(slice, count)) {
                *range = rows;
                used += 1;
            }
            team.for_each_mut(&mut chunks[..used], |_, (range, buffer)| {
                buffer.clear();
                let mut row_items = Vec::new();
                for row_idx in range.clone() {
                    place_row_for_wstack(
                        pass.operator,
                        pass.resampler,
                        pass.weighting,
                        pass.plan,
                        &block.row(0, row_idx),
                        false,
                        buffer,
                        &mut row_items,
                    )?;
                }
                Ok::<_, PassError>(())
            })?;
            for (_, buffer) in &chunks[..used] {
                let b = buffer.block();
                if !builder.is_empty() && builder.len() + b.len() > chunk_cap {
                    flush_store(&mut builder, &mut exec, &mut total_images)?;
                }
                total_samples += count_weighted_samples(&b);
                builder.push_block_with_options(&b, false, None)?;
            }
        }
        if let Some(sink) = visibilities.as_deref_mut() {
            let preds = if sink.predictions {
                let cells = block.len() * block.channels() * block.correlations();
                &zeros[..cells]
            } else {
                &[]
            };
            (sink.write)(block, preds).map_err(PassError::VisibilityWrite)?;
        }
        Ok(())
    })?;
    flush_store(&mut builder, &mut exec, &mut total_images)?;

    // Ensure an empty selection still returns zeroed `NormalImages` with the right shape.
    let images = match total_images {
        Some(img) => img,
        None => {
            let empty = WStackSampleStore::builder(pass.plan.clone()).finish(team)?;
            exec.grid_data_psf(&empty, pass.modes, team)?
        }
    };

    Ok((
        images,
        PassSummary {
            samples: total_samples,
            blocks,
            row_work: Vec::new(),
        },
    ))
}

/// Fused single-traversal streaming residual gridding + `savemodel` prediction
/// writeback: reads `source` ONCE, buffers at most `pending_cap` `NativeBlock`s
/// per chunk (`<= chunk_cap` samples), runs `predict_and_grid_residual` once
/// per chunk, unshifts predictions, and writes every block to `sink` in order.
#[allow(clippy::too_many_arguments)]
fn run_wstack_streaming_write_predictions<D: DeviceDriver>(
    pass: &WStackPass<'_>,
    model: &ModelImages,
    chunk_cap: usize,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    driver: Option<&D>,
    sink: &mut VisibilitySink<'_>,
) -> Result<(NormalImages, PassSummary), PassError> {
    let npol = pass.operator.polarization().correlations().len();
    let layout = source.maximum_block_layout();
    let max_block = layout.shape;
    let pending_cap = max_pending_blocks(layout, chunk_cap);
    tracing::info!(
        chunk_cap,
        pending_cap,
        layers = pass.plan.n_w(),
        "wstack fused streaming savemodel pass"
    );
    let count = team.workers() * INGEST_CHUNKS_PER_WORKER;
    let row = max_block.channels().max(1);
    let rows_per_chunk = chunk_rows(row, max_block.rows, count, CHUNK_PLACEMENTS);
    let placements = rows_per_chunk * row;
    let mut chunks = (0..count)
        .map(|_| (0..0, SampleBuffer::with_capacity(npol, placements)))
        .collect::<Vec<_>>();

    let mut exec = WStackExecutor::new(
        pass.plan,
        pass.precision,
        pass.backend,
        driver,
        team.workers(),
        pass.metal_stage_timing,
    )?;

    source
        .begin(
            PlaneRange::new(0, pass.operator.basis().planes()),
            false,
            SampleContent::Visibilities,
        )
        .map_err(PassError::Source)?;

    let mut builder: Option<WStackStoreBuilder> = None;
    let mut pending_blocks: Vec<NativeBlock> = Vec::with_capacity(pending_cap);
    let mut values =
        vec![Complex32::default(); max_block.rows * max_block.channels() * max_block.correlations];
    let mut total_images: Option<NormalImages> = None;
    let mut total_samples = 0_u64;
    let mut blocks = 0_u64;

    let flush_chunk = |builder: &mut Option<WStackStoreBuilder>,
                       pending: &mut Vec<NativeBlock>,
                       exec: &mut WStackExecutor,
                       total_images: &mut Option<NormalImages>,
                       values: &mut [Complex32],
                       sink: &mut VisibilitySink<'_>|
     -> Result<(), PassError> {
        if pending.is_empty() {
            return Ok(());
        }
        let (preds, expected_samples) = match builder.take() {
            Some(b) if !b.is_empty() => {
                let store = b.finish(team)?;
                let total = store.total_samples();
                let (chunk_img, preds_opt) = exec.predict_and_grid_residual(
                    &store,
                    model,
                    ModelPrescale::Unit,
                    pass.modes,
                    true,
                    team,
                )?;
                match total_images {
                    Some(acc) => accumulate_normal_images(acc, &chunk_img),
                    None => *total_images = Some(chunk_img),
                }
                (preds_opt.expect("return_predictions requested"), total)
            }
            _ => (Vec::new(), 0),
        };
        let mut cursor = 0_usize;
        for blk in pending.drain(..) {
            let cells = blk.len() * blk.channels() * blk.correlations();
            unshift_block_predictions(
                pass.plan,
                pass.operator,
                pass.resampler,
                &blk,
                &preds,
                &mut cursor,
                &mut values[..cells],
            );
            (sink.write)(&blk, &values[..cells]).map_err(PassError::VisibilityWrite)?;
        }
        debug_assert_eq!(
            cursor, expected_samples,
            "wstack fused streaming prediction cursor mismatch"
        );
        Ok(())
    };

    loop {
        if cancel.is_cancelled() {
            return Err(PassError::Cancelled);
        }
        if pending_blocks.len() >= pending_cap {
            flush_chunk(
                &mut builder,
                &mut pending_blocks,
                &mut exec,
                &mut total_images,
                &mut values,
                sink,
            )?;
        }
        let mut block = NativeBlock::with_layout(layout);
        if !source
            .fill_with(&mut block, Some(team))
            .map_err(PassError::Source)?
        {
            drop(block);
            break;
        }
        blocks += 1;
        let block_est = block.len().saturating_mul(block.channels());
        if !pending_blocks.is_empty()
            && builder
                .as_ref()
                .map_or(0, WStackStoreBuilder::len)
                .saturating_add(block_est)
                > chunk_cap
        {
            flush_chunk(
                &mut builder,
                &mut pending_blocks,
                &mut exec,
                &mut total_images,
                &mut values,
                sink,
            )?;
        }
        let b_store = builder.get_or_insert_with(|| WStackSampleStore::builder(pass.plan.clone()));
        for slice in slices(block.len(), count, rows_per_chunk) {
            let mut used = 0;
            for ((range, _), rows) in chunks.iter_mut().zip(chunk_ranges(slice, count)) {
                *range = rows;
                used += 1;
            }
            team.for_each_mut(&mut chunks[..used], |_, (range, buffer)| {
                buffer.clear();
                let mut row_items = Vec::new();
                for row_idx in range.clone() {
                    place_row_for_wstack(
                        pass.operator,
                        pass.resampler,
                        pass.weighting,
                        pass.plan,
                        &block.row(0, row_idx),
                        true,
                        buffer,
                        &mut row_items,
                    )?;
                }
                Ok::<_, PassError>(())
            })?;
            for (_, buffer) in &chunks[..used] {
                let b = buffer.block();
                total_samples += count_weighted_samples(&b);
                b_store.push_block_with_options(&b, true, None)?;
            }
        }
        pending_blocks.push(block);
    }
    flush_chunk(
        &mut builder,
        &mut pending_blocks,
        &mut exec,
        &mut total_images,
        &mut values,
        sink,
    )?;

    let images = match total_images {
        Some(img) => img,
        None => {
            let empty = WStackSampleStore::builder(pass.plan.clone()).finish(team)?;
            exec.grid_data_psf(&empty, pass.modes, team)?
        }
    };

    Ok((
        images,
        PassSummary {
            samples: total_samples,
            blocks,
            row_work: Vec::new(),
        },
    ))
}

fn count_weighted_samples(block: &casa_imaging_operator::SampleBlock<'_>) -> u64 {
    let mut n = 0_u64;
    for i in 0..block.len() {
        if block.weights_of(i).iter().any(|&w| w > 0.0) {
            n += 1;
        }
    }
    n
}

type PlacedRowEntry = (u32, Placement, [Complex32; 4], [f32; 4]);

#[allow(clippy::too_many_arguments)]
fn place_row_for_wstack(
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    weighting: &WeightingGeneration,
    plan: &WStackPlan,
    row: &NativeRow<'_>,
    include_prediction_only: bool,
    out: &mut SampleBuffer,
    row_items: &mut Vec<PlacedRowEntry>,
) -> Result<(), OperatorError> {
    if !include_prediction_only {
        return resampler.place(operator, weighting, row, out);
    }
    if row.row_flag
        || (!resampler.predicts_autocorrelations()
            && row.context.antennas[0] == row.context.antennas[1])
    {
        return Ok(());
    }
    let npol = operator.polarization().correlations().len();
    let all_pol_mask = (1_u32 << npol) - 1;
    row_items.clear();
    resampler.place_each_sourced(operator, weighting, row, 0, None, |p, vals, wts, src| {
        let mut v_arr = [Complex32::default(); 4];
        let mut w_arr = [0.0_f32; 4];
        v_arr[..npol].copy_from_slice(vals);
        w_arr[..npol].copy_from_slice(wts);
        row_items.push((src.cells[0], p, v_arr, w_arr));
    })?;
    let mut cursor = 0_usize;
    let zero_v = [Complex32::default(); 4];
    let zero_w = [0.0_f32; 4];
    for (ch, &freq_hz) in row.frequencies_hz.iter().enumerate() {
        let ch_u32 = ch as u32;
        while cursor < row_items.len() && row_items[cursor].0 < ch_u32 {
            cursor += 1;
        }
        let flagged_all = row.flags.channel_flag_bits(npol, ch) == all_pol_mask;
        if cursor < row_items.len() && row_items[cursor].0 == ch_u32 {
            let (_, p, v_arr, w_arr) = row_items[cursor];
            cursor += 1;
            if !flagged_all {
                out.push(p, &v_arr[..npol], &w_arr[..npol]);
            }
            continue;
        }
        if flagged_all {
            continue;
        }
        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
        let u = row.uvw_m[0] * scale;
        let v = row.uvw_m[1] * scale;
        let w = row.uvw_m[2] * scale;
        if !plan.accepts_uvw(u, v, w) {
            continue;
        }
        let p = Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: TAU * row.phase_shift_m * scale,
            plane: 0,
            spectral: operator.basis().spectral(freq_hz),
            cf: CfKey::default(),
            gradient: [0.0; 2],
        };
        out.push(p, &zero_v[..npol], &zero_w[..npol]);
    }
    Ok(())
}

fn place_prediction_only_row(
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    plan: &WStackPlan,
    row: &NativeRow<'_>,
    out: &mut SampleBuffer,
) {
    if row.row_flag
        || (!resampler.predicts_autocorrelations()
            && row.context.antennas[0] == row.context.antennas[1])
    {
        return;
    }
    let npol = operator.polarization().correlations().len();
    let all_pol_mask = (1_u32 << npol) - 1;
    let zero_v = [Complex32::default(); 4];
    let zero_w = [0.0_f32; 4];
    for (ch, &freq_hz) in row.frequencies_hz.iter().enumerate() {
        if row.flags.channel_flag_bits(npol, ch) == all_pol_mask {
            continue;
        }
        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
        let u = row.uvw_m[0] * scale;
        let v = row.uvw_m[1] * scale;
        let w = row.uvw_m[2] * scale;
        if !plan.accepts_uvw(u, v, w) {
            continue;
        }
        let p = Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: TAU * row.phase_shift_m * scale,
            plane: 0,
            spectral: operator.basis().spectral(freq_hz),
            cf: CfKey::default(),
            gradient: [0.0; 2],
        };
        out.push(p, &zero_v[..npol], &zero_w[..npol]);
    }
}

#[allow(clippy::too_many_arguments)]
fn write_predictions_from_resident(
    plan: &WStackPlan,
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    preds: &[Complex32],
    expected_samples: usize,
    content: SampleContent,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    sink: &mut VisibilitySink<'_>,
) -> Result<(), PassError> {
    let shape = source.maximum_block();
    let mut values = vec![Complex32::default(); shape.rows * shape.channels() * shape.correlations];
    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            content,
        )
        .map_err(PassError::Source)?;
    let mut cursor = 0_usize;
    stream_blocks(source, cancel, false, Some(team), |block| {
        let cells = block.len() * block.channels() * block.correlations();
        unshift_block_predictions(
            plan,
            operator,
            resampler,
            block,
            preds,
            &mut cursor,
            &mut values[..cells],
        );
        (sink.write)(block, &values[..cells]).map_err(PassError::VisibilityWrite)
    })?;
    debug_assert_eq!(
        cursor, expected_samples,
        "wstack prediction writeback cursor mismatch"
    );
    Ok(())
}

fn unshift_block_predictions(
    plan: &WStackPlan,
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    block: &NativeBlock,
    preds: &[Complex32],
    cursor: &mut usize,
    out: &mut [Complex32],
) {
    out.fill(Complex32::default());
    let pol = plan.polarization();
    let gpols = pol.grid_pols();
    let pol_map = pol.pol_map();
    let partner = pol.conj_partner().unwrap_or([0, 1, 2, 3]);
    let npol = operator.polarization().correlations().len();
    let all_pol_mask = (1_u32 << npol) - 1;
    let predict_autocorr = resampler.predicts_autocorrelations();
    let nchan = block.channels();
    let row_stride = nchan * block.correlations();

    for row_idx in 0..block.len() {
        let row = block.row(0, row_idx);
        if row.row_flag || (!predict_autocorr && row.context.antennas[0] == row.context.antennas[1])
        {
            continue;
        }
        let row_out = &mut out[row_idx * row_stride..(row_idx + 1) * row_stride];
        for (ch, &freq_hz) in row.frequencies_hz.iter().enumerate() {
            let flags = row.flags.channel_flag_bits(npol, ch);
            if flags == all_pol_mask {
                continue;
            }
            let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
            let u = row.uvw_m[0] * scale;
            let v = row.uvw_m[1] * scale;
            let w = row.uvw_m[2] * scale;
            if !plan.accepts_uvw(u, v, w) {
                continue;
            }
            let orig = *cursor;
            *cursor += 1;
            let w_flipped = w < 0.0;
            let ph_shift = plan.shift_phasor(w.abs());
            let phase = TAU * row.phase_shift_m * scale;
            let (ms_s, ms_c) = (-phase).sin_cos();
            let ph_ms = Complex64::new(ms_c, ms_s);
            let ch_out = &mut row_out[ch * npol..(ch + 1) * npol];
            for vpol in 0..npol {
                if (flags & (1_u32 << vpol)) != 0 {
                    continue;
                }
                let Some(raw_g) = pol_map[vpol] else {
                    continue;
                };
                let g_idx = if w_flipped {
                    usize::from(partner[usize::from(raw_g)])
                } else {
                    usize::from(raw_g)
                };
                let pr = preds[orig * gpols + g_idx];
                let p64 = Complex64::new(f64::from(pr.re), f64::from(pr.im)) * ph_shift;
                let p_img = if w_flipped { p64.conj() } else { p64 };
                let p_ms = p_img * ph_ms;
                ch_out[vpol] = Complex32::new(p_ms.re as f32, p_ms.im as f32);
            }
        }
    }
}

fn write_empty_predictions(
    source: &mut dyn BoundedSource,
    operator: &MeasurementOperator,
    content: SampleContent,
    cancel: &Cancel,
    sink: &mut VisibilitySink<'_>,
) -> Result<(), PassError> {
    let maximum = source.maximum_block();
    let zeros = if sink.predictions {
        vec![Complex32::default(); maximum.rows * maximum.channels() * maximum.correlations]
    } else {
        Vec::new()
    };
    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            content,
        )
        .map_err(PassError::Source)?;
    stream_blocks(source, cancel, false, None, |block| {
        let preds = if sink.predictions {
            let cells = block.len() * block.channels() * block.correlations();
            &zeros[..cells]
        } else {
            &[]
        };
        (sink.write)(block, preds).map_err(PassError::VisibilityWrite)
    })?;
    Ok(())
}

#[cfg(test)]
mod tests;
