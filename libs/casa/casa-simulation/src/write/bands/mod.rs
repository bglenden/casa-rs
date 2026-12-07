// SPDX-License-Identifier: LGPL-3.0-or-later
//! Channel-band planning and tiled visibility window helpers (#849).

mod fresh;
mod patch;

pub(super) use fresh::{preflight_fresh_band_range, write_fresh_band_range, write_fresh_bands};
pub(super) use patch::patch_existing_bands;

use std::ops::Range;
use std::time::Duration;

use casa_core::Complex32;
use casa_imaging_runtime::pass::BackendChoice;
use casa_imaging_runtime::{Admission, CoreAllocation};
use casa_ms::casa_visibility_tile_shape;
use casa_ms::observation_io::Msv2PackedPatch;
use casa_tables::TiledComplex32WindowPatch;
use ndarray::ArrayView3;

use super::data::DataStage;
use super::geometry::RowGeometry;
use super::resources::{ANTENNA_SCRATCH_BYTES, NoiseScales};
use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::prediction::Prediction;

/// The phase a channel-band pass's prediction and write buffers are admitted as.
const BAND_PIPELINE_PHASE: &str = "the simulator's channel-band prediction and write";

/// Target visibility buffer per batch during channel-band writes (4 MiB).
const BAND_TARGET_CELL_BYTES: usize = 4 << 20;

/// Planned execution parameters for one contiguous channel band.
#[derive(Debug, Clone)]
pub(super) struct BandPlan {
    channels: Range<usize>,
    batch_rows: usize,
    block_rows: usize,
    cores: CoreAllocation,
    policy_cores: CoreAllocation,
}

#[derive(Clone, Copy)]
struct FreshBandCost {
    correlations: usize,
    largest_integration: usize,
    antennas: usize,
    scans: usize,
    noise_scales: NoiseScales,
    tile_bytes: u64,
    scratch: [bool; 2],
}

#[derive(Clone, Copy)]
struct PatchBandCost {
    correlations: usize,
    scans: usize,
    antennas: usize,
    reads_data: bool,
    reads_flags: bool,
    writes_corrected: bool,
    writes_model: bool,
    partial_rows: bool,
    airmass: bool,
    times: bool,
    noise_scales: NoiseScales,
    tile_bytes: u64,
}

#[derive(Clone, Copy)]
enum BandCost {
    Fresh(FreshBandCost),
    Patch(PatchBandCost),
}

impl BandCost {
    fn correlations(self) -> usize {
        match self {
            Self::Fresh(cost) => cost.correlations,
            Self::Patch(cost) => cost.correlations,
        }
    }

    fn pipeline_bytes(
        self,
        stage: Option<&DataStage<'_>>,
        band_channels: usize,
        batch_rows: usize,
        block_rows: usize,
        cores: CoreAllocation,
    ) -> u64 {
        match self {
            Self::Fresh(cost) => {
                fresh_band_pipeline_bytes(stage, cost, band_channels, batch_rows, block_rows, cores)
            }
            Self::Patch(cost) => {
                patch_band_pipeline_bytes(stage, cost, band_channels, batch_rows, block_rows, cores)
            }
        }
    }
}

#[derive(Default)]
pub(super) struct BandPassStats {
    pub(super) batches: usize,
    pub(super) grid_preparations: usize,
    pub(super) grid_prepare: Duration,
    pub(super) max_grid_bytes: u64,
    pub(super) max_reserved: u64,
    pub(super) workers: usize,
    pub(super) policy_workers: usize,
    pub(super) batch_rows: usize,
    pub(super) block_rows: usize,
    pub(super) backend: Option<BackendChoice>,
}

fn most_runs(scans: usize, batch_rows: usize) -> usize {
    scans.min(batch_rows).max(1)
}

fn fresh_band_pipeline_bytes(
    stage: Option<&DataStage<'_>>,
    cost: FreshBandCost,
    band_channels: usize,
    batch_rows: usize,
    block_rows: usize,
    cores: CoreAllocation,
) -> u64 {
    let samples = (cost.correlations * band_channels) as u64;
    let rows = batch_rows as u64;
    let largest = cost.largest_integration as u64;
    let cell = samples * size_of::<Complex32>() as u64;
    let scratch_cells = if cost.scratch[0] { rows * cell } else { 0 };
    let band_data = rows * cell;
    let geometry = (rows + 2 * largest) * size_of::<RowGeometry>() as u64;
    let integrations = (rows + 2) * (size_of::<usize>() * 2 + size_of::<f64>()) as u64;
    let present = rows * size_of::<(usize, usize)>() as u64;
    let workers = cores.streaming_workers as u64 * cost.antennas as u64 * ANTENNA_SCRATCH_BYTES;
    let noise = cost.noise_scales.bytes(batch_rows, cores.streaming_workers);
    let runs = crate::write::patch::run_bytes(cost.scans, batch_rows);
    let patcher = cost.tile_bytes + rows * 48 + most_runs(cost.scans, batch_rows) as u64 * 16;
    let stage_bytes = stage.map_or(0, |stage| {
        stage.bytes(block_rows, cores.streaming_workers, batch_rows)
    });
    band_data
        + scratch_cells
        + geometry
        + integrations
        + present
        + workers
        + noise
        + runs
        + patcher
        + stage_bytes
}

fn patch_band_pipeline_bytes(
    stage: Option<&DataStage<'_>>,
    cost: PatchBandCost,
    band_channels: usize,
    batch_rows: usize,
    block_rows: usize,
    cores: CoreAllocation,
) -> u64 {
    let samples = (cost.correlations * band_channels) as u64;
    let rows = batch_rows as u64;
    let cell = samples * size_of::<Complex32>() as u64;
    let staged = 1 + crate::write::patch::READ_CELL_COPIES;
    let read = staged
        * (if cost.reads_data { cell } else { 0 } + if cost.reads_flags { samples } else { 0 });
    let times = staged * 8 * (u64::from(cost.times) + u64::from(cost.airmass));
    let write_scratch = if cost.writes_model { rows * cell } else { 0 }
        + if cost.partial_rows && (cost.writes_corrected || cost.writes_model) {
            rows * samples
        } else {
            0
        };
    let row = 4
        + 4
        + 1
        + staged * 3 * 8
        + times
        + read
        + size_of::<RowGeometry>() as u64
        + cell
        + size_of::<usize>() as u64
        + size_of::<(usize, usize)>() as u64
        + 48;
    let antennas = if cost.airmass {
        cost.antennas as u64 * crate::write::patch::AIRMASS_ANTENNA_BYTES
    } else {
        0
    };
    let noise = cost.noise_scales.bytes(batch_rows, cores.streaming_workers);
    let stage_bytes = stage.map_or(0, |stage| {
        stage.bytes(block_rows, cores.streaming_workers, batch_rows)
    });
    rows * row
        + write_scratch
        + crate::write::patch::TILED_IO_BYTES
        + cost.tile_bytes
        + crate::write::patch::run_bytes(cost.scans, batch_rows)
        + antennas
        + noise
        + stage_bytes
}

fn default_tile_shape(correlations: usize, channels: usize, telescope: &str) -> ([usize; 3], u64) {
    let vec = casa_visibility_tile_shape(correlations, channels, telescope);
    let shape = [vec[0], vec[1], vec[2]];
    let bytes = (shape[0] * shape[1] * shape[2] * size_of::<Complex32>()) as u64;
    (shape, bytes)
}

/// Partition `0..total_channels` into contiguous atomic channel groups so no
/// contiguous run of channels mapped to the same model plane is split unless a
/// single atomic group itself exceeds memory.
fn atomic_channel_groups(
    session: &Simulator,
    scan_scope: Range<usize>,
    total_channels: usize,
) -> Vec<Range<usize>> {
    if total_channels == 0 {
        return Vec::new();
    }
    let mut window_ids: Vec<usize> = session.scans()[scan_scope]
        .iter()
        .map(|scan| scan.spectral_window_id)
        .filter(|&id| session.spectral_windows()[id].channel_count >= total_channels)
        .collect();
    window_ids.sort_unstable();
    window_ids.dedup();
    let window_freqs: Vec<Vec<f64>> = window_ids
        .into_iter()
        .map(|id| session.spectral_windows()[id].channel_frequencies_hz())
        .collect();
    let banded: Vec<&Prediction> = session
        .data_plan()
        .phases()
        .iter()
        .flat_map(|phase| phase.predictions().map(|(prediction, _)| prediction))
        .filter(|prediction| prediction.is_banded())
        .collect();
    let mut groups = Vec::new();
    let mut start = 0usize;
    for channel in 1..total_channels {
        let same_plane = window_freqs.iter().any(|freqs| {
            banded.iter().any(|prediction| {
                let prev = prediction.nearest_plane(freqs[channel - 1]);
                prev.is_some() && prev == prediction.nearest_plane(freqs[channel])
            })
        });
        if !same_plane {
            groups.push(start..channel);
            start = channel;
        }
    }
    groups.push(start..total_channels);
    groups
}

fn band_batch_rows(
    tile_shape: Option<[usize; 3]>,
    total_rows: usize,
    correlations: usize,
    band_channels: usize,
) -> usize {
    if total_rows == 0 {
        return 0;
    }
    let row_bytes = (correlations * band_channels.max(1) * size_of::<Complex32>()).max(1);
    let raw = (BAND_TARGET_CELL_BYTES / row_bytes).max(1);
    let t_row = tile_shape.map_or(1, |shape| shape[2].max(1));
    let snapped = if raw >= t_row {
        (raw / t_row) * t_row
    } else {
        t_row
    };
    snapped.clamp(1, total_rows)
}

#[derive(Clone, Copy)]
enum WorkerTarget {
    FullPolicy,
    Exact(usize),
    Shrink,
}

#[allow(clippy::too_many_arguments, reason = "band admission probe inputs")]
fn try_fit_range(
    session: &Simulator,
    channels: Range<usize>,
    scan_scope: Range<usize>,
    partial_rows: bool,
    tile_shape: Option<[usize; 3]>,
    total_rows: usize,
    free: u64,
    cost: BandCost,
    target: WorkerTarget,
) -> SimulatorResult<(Option<BandPlan>, u64)> {
    let resources = &session.options().resources;
    let correlations = cost.correlations();
    let stage = DataStage::for_scans_band(
        session,
        correlations,
        channels.clone(),
        resources.prediction_backend(),
        scan_scope,
        partial_rows,
    )?;
    let policy_cores = resources.close_cores(
        stage
            .as_ref()
            .is_some_and(|stage| stage.backend() == BackendChoice::Metal),
    );
    let max_workers = match target {
        WorkerTarget::FullPolicy | WorkerTarget::Shrink => policy_cores.streaming_workers,
        WorkerTarget::Exact(cap) => cap,
    }
    .max(1);
    let default_batch =
        band_batch_rows(tile_shape, total_rows, correlations, channels.len()).max(1);
    let t_row = tile_shape.map_or(1, |shape| shape[2].max(1));
    let block_for = |batch: usize, cores: CoreAllocation| -> (usize, u64) {
        let full = cost.pipeline_bytes(stage.as_ref(), channels.len(), batch, batch, cores);
        if full <= free {
            return (batch, full);
        }
        let small = stage
            .as_ref()
            .map_or(batch, |stage| stage.small_block_rows(batch));
        let bytes = cost.pipeline_bytes(stage.as_ref(), channels.len(), batch, small, cores);
        (small, bytes)
    };
    let initial_cores = policy_cores.at_most(max_workers);
    let (block_rows, needed) = block_for(default_batch, initial_cores);
    if needed <= free {
        return Ok((
            Some(BandPlan {
                channels,
                batch_rows: default_batch,
                block_rows,
                cores: initial_cores,
                policy_cores,
            }),
            needed,
        ));
    }
    if !matches!(target, WorkerTarget::Shrink) {
        return Ok((None, needed));
    }
    for workers in (1..policy_cores.streaming_workers).rev() {
        let cores = policy_cores.at_most(workers);
        let (block_rows, bytes) = block_for(default_batch, cores);
        if bytes <= free {
            return Ok((
                Some(BandPlan {
                    channels,
                    batch_rows: default_batch,
                    block_rows,
                    cores,
                    policy_cores,
                }),
                bytes,
            ));
        }
    }
    let one_core = policy_cores.at_most(1);
    let mut batch = (default_batch / 2).max(1);
    if batch > t_row {
        batch = (batch / t_row).max(1) * t_row;
    }
    let mut smallest_needed;
    loop {
        let (block_rows, bytes) = block_for(batch, one_core);
        smallest_needed = bytes;
        if bytes <= free {
            return Ok((
                Some(BandPlan {
                    channels,
                    batch_rows: batch,
                    block_rows,
                    cores: one_core,
                    policy_cores,
                }),
                bytes,
            ));
        }
        if batch == 1 {
            return Ok((None, smallest_needed));
        }
        batch = (batch / 2).max(1);
    }
}

#[allow(clippy::too_many_arguments, reason = "band planning inputs")]
fn plan_channel_bands(
    session: &Simulator,
    scan_scope: Range<usize>,
    total_rows: usize,
    total_channels: usize,
    partial_rows: bool,
    tile_shape: Option<[usize; 3]>,
    free: u64,
    cost: BandCost,
) -> SimulatorResult<Vec<BandPlan>> {
    if total_channels == 0 {
        return Ok(Vec::new());
    }
    let groups = atomic_channel_groups(session, scan_scope.clone(), total_channels);
    let tile_channels = tile_shape.map_or(1, |shape| shape[1].max(1));
    let mut bands = Vec::new();
    let mut group_idx = 0usize;
    while group_idx < groups.len() {
        let start = groups[group_idx].start;
        let first_end = groups[group_idx].end;
        let (first_full, _) = try_fit_range(
            session,
            start..first_end,
            scan_scope.clone(),
            partial_rows,
            tile_shape,
            total_rows,
            free,
            cost,
            WorkerTarget::FullPolicy,
        )?;
        let search_target = if first_full.is_some() {
            WorkerTarget::FullPolicy
        } else {
            let (first_shrunk, _) = try_fit_range(
                session,
                start..first_end,
                scan_scope.clone(),
                partial_rows,
                tile_shape,
                total_rows,
                free,
                cost,
                WorkerTarget::Shrink,
            )?;
            if let Some(fitted) = first_shrunk {
                WorkerTarget::Exact(fitted.cores.streaming_workers)
            } else {
                plan_scalar_channels(
                    session,
                    start..first_end,
                    scan_scope.clone(),
                    total_rows,
                    partial_rows,
                    tile_shape,
                    free,
                    cost,
                    &mut bands,
                )?;
                group_idx += 1;
                continue;
            }
        };
        let (mut lo, mut hi) = (group_idx + 1, groups.len());
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            let end = groups[mid - 1].end;
            let (fits, _) = try_fit_range(
                session,
                start..end,
                scan_scope.clone(),
                partial_rows,
                tile_shape,
                total_rows,
                free,
                cost,
                search_target,
            )?;
            if fits.is_some() {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        let mut chosen_group = lo;
        if chosen_group < groups.len() && tile_channels > 1 {
            let full_width = groups[chosen_group - 1].end - start;
            if let Some(snapped) = ((group_idx + 1)..=chosen_group).rev().find(|&candidate| {
                let end = groups[candidate - 1].end;
                end.is_multiple_of(tile_channels) && end - start >= full_width / 2
            }) {
                chosen_group = snapped;
            }
        }
        let chosen_end = groups[chosen_group - 1].end;
        let (plan, needed) = try_fit_range(
            session,
            start..chosen_end,
            scan_scope.clone(),
            partial_rows,
            tile_shape,
            total_rows,
            free,
            cost,
            WorkerTarget::Shrink,
        )?;
        let Some(plan) = plan else {
            return Err(SimulatorError::admission(Admission {
                phase: BAND_PIPELINE_PHASE,
                required: needed,
                available: free,
            }));
        };
        bands.push(plan);
        group_idx = chosen_group;
    }
    Ok(bands)
}

#[allow(clippy::too_many_arguments, reason = "per-channel fallback planner")]
fn plan_scalar_channels(
    session: &Simulator,
    range: Range<usize>,
    scan_scope: Range<usize>,
    total_rows: usize,
    partial_rows: bool,
    tile_shape: Option<[usize; 3]>,
    free: u64,
    cost: BandCost,
    out: &mut Vec<BandPlan>,
) -> SimulatorResult<()> {
    let mut ch = range.start;
    while ch < range.end {
        let (first_plan, required) = try_fit_range(
            session,
            ch..ch + 1,
            scan_scope.clone(),
            partial_rows,
            tile_shape,
            total_rows,
            free,
            cost,
            WorkerTarget::Shrink,
        )?;
        let Some(first_plan) = first_plan else {
            return Err(SimulatorError::admission(Admission {
                phase: BAND_PIPELINE_PHASE,
                required,
                available: free,
            }));
        };
        let cap = first_plan.cores.streaming_workers;
        let (mut lo, mut hi) = (ch + 1, range.end);
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            let (fits, _) = try_fit_range(
                session,
                ch..mid,
                scan_scope.clone(),
                partial_rows,
                tile_shape,
                total_rows,
                free,
                cost,
                WorkerTarget::Exact(cap),
            )?;
            if fits.is_some() {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        let (plan, needed) = try_fit_range(
            session,
            ch..lo,
            scan_scope.clone(),
            partial_rows,
            tile_shape,
            total_rows,
            free,
            cost,
            WorkerTarget::Shrink,
        )?;
        out.push(plan.ok_or_else(|| {
            SimulatorError::admission(Admission {
                phase: BAND_PIPELINE_PHASE,
                required: needed,
                available: free,
            })
        })?);
        ch = lo;
    }
    Ok(())
}

fn column_tile_shape3(packed: &Msv2PackedPatch, column: &str) -> Option<[usize; 3]> {
    let shape = packed.column_tile_shape(column).ok().flatten()?;
    if shape.len() == 3 {
        Some([shape[0], shape[1], shape[2]])
    } else {
        None
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "tiled 2-D window patch parameters"
)]
fn patch_window_column(
    packed: &mut Msv2PackedPatch,
    column: &str,
    present: &[(usize, usize)],
    first_channel: usize,
    cell_channels: usize,
    cell_correlations: usize,
    products: &[usize],
    band_channels: usize,
    data: &[Complex32],
    written_mask: Option<&[bool]>,
) -> SimulatorResult<()> {
    let shape = (present.len(), band_channels, products.len());
    let values = ArrayView3::from_shape(shape, data)
        .map_err(|error| SimulatorError::raised(format!("patch view {column}: {error}")))?;
    let written = written_mask
        .map(|mask| {
            ArrayView3::from_shape(shape, mask)
                .map_err(|error| SimulatorError::raised(format!("patch mask {column}: {error}")))
        })
        .transpose()?;
    let patch = TiledComplex32WindowPatch {
        present,
        first_channel,
        cell_channels,
        cell_correlations,
        products,
        values,
        written,
    };
    let applied = packed
        .patch_complex32_window(column, &patch)
        .map_err(|error| SimulatorError::raised(format!("patch {column} window: {error}")))?;
    if !applied {
        return Err(SimulatorError::not_yet_implemented(
            "channel-band patching requires tiled visibility columns (#849)",
        ));
    }
    Ok(())
}
