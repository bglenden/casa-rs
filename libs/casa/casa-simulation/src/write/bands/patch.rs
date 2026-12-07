// SPDX-License-Identifier: LGPL-3.0-or-later
//! Existing MSv2 channel-band patching for `openfromms` (#849).

use std::ops::Range;
use std::time::Instant;

use casa_core::Complex32;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_imaging_runtime::{Demand, ReservationWindow, admit, charge_process_caches, free_memory};
use casa_ms::observation_io::Msv2PackedPatch;
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut};

use super::super::data::{DataBatch, DataStage};
use super::super::geometry::{ArrayGeometry, RowGeometry};
use super::super::noise_varies_by_row;
use super::super::resources::{NoiseScales, admit_field_grids};
use super::{
    BAND_PIPELINE_PHASE, BandCost, BandPassStats, BandPlan, PatchBandCost, column_tile_shape3,
    default_tile_shape, most_runs, patch_band_pipeline_bytes, patch_window_column,
    plan_channel_bands,
};
use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::Scan;

/// Patch an existing MSv2 row range across all channels in channel-band passes.
pub(in crate::write) fn patch_existing_bands(
    session: &Simulator,
    packed: &mut Msv2PackedPatch,
    row_range: &Range<usize>,
    (correlations, total_channels): (usize, usize),
    partial_rows: bool,
    preflight: bool,
) -> SimulatorResult<()> {
    let started = Instant::now();
    let window = ReservationWindow::open();
    let plan = session.data_plan();
    let scans = session.scans();
    let scan_scope = scans
        .partition_point(|scan| scan.on_disk().expect("stored rows").end <= row_range.start)
        ..scans.partition_point(|scan| scan.on_disk().expect("stored rows").start < row_range.end);
    let opened = session.opened().expect("checked stored MS");
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    charge_process_caches(host, policy).map_err(SimulatorError::admission)?;
    let (fallback_tile, fallback_tile_bytes) =
        default_tile_shape(correlations, total_channels, session.telescope());
    let tile_shape = column_tile_shape3(packed, "DATA").or(Some(fallback_tile));
    let writes_model = opened.model_data && plan.predicts();
    let writes_corrected = opened.corrected_data;
    let mut tile_bytes = packed
        .column_tile_bytes("DATA")
        .ok()
        .flatten()
        .map_or(fallback_tile_bytes, |b| b as u64);
    if writes_corrected {
        let col_bytes = packed
            .column_tile_bytes("CORRECTED_DATA")
            .ok()
            .flatten()
            .map_or(fallback_tile_bytes, |b| b as u64);
        tile_bytes = tile_bytes.max(col_bytes);
    }
    if writes_model {
        let col_bytes = packed
            .column_tile_bytes("MODEL_DATA")
            .ok()
            .flatten()
            .map_or(fallback_tile_bytes, |b| b as u64);
        tile_bytes = tile_bytes.max(col_bytes);
    }
    let airmass = noise_varies_by_row(plan);
    let times = plan
        .phases()
        .iter()
        .flat_map(|phase| phase.noise_for_scan(0))
        .any(crate::corrupt::NoiseApplication::needs_time)
        || plan
            .phases()
            .iter()
            .flat_map(|phase| phase.single_dish_for_scan(0))
            .any(crate::predict::SingleDishPrediction::needs_epoch)
        || plan.corrupts_by_jones()
        || plan.has_query()
        || plan
            .phases()
            .iter()
            .flat_map(|phase| phase.predictions())
            .any(|(prediction, _)| {
                prediction.focus.is_some()
                    || prediction.tangent.refer()
                        != casa_core::measures::direction::DirectionRef::J2000
            })
        || plan
            .phases()
            .iter()
            .flat_map(|phase| phase.components_for_scan(0))
            .any(crate::predict::ComponentPrediction::needs_epoch);
    let cost = BandCost::Patch(PatchBandCost {
        correlations,
        scans: scans.len(),
        antennas: session.antennas().len(),
        reads_data: !plan.replaced(),
        reads_flags: plan.predicts_images() || plan.predicts_single_dish(),
        writes_corrected,
        writes_model,
        partial_rows,
        airmass,
        times,
        noise_scales: NoiseScales::of(plan, total_channels, None),
        tile_bytes,
    });
    let free = free_memory(host, policy);
    let bands = plan_channel_bands(
        session,
        scan_scope.clone(),
        row_range.len(),
        total_channels,
        partial_rows,
        tile_shape,
        free,
        cost,
    )?;
    if preflight {
        return Ok(());
    }
    let products: Vec<usize> = (0..correlations).collect();
    let mut stats = BandPassStats::default();
    let patch_cost = match cost {
        BandCost::Patch(c) => c,
        BandCost::Fresh(_) => unreachable!("patch cost"),
    };
    for band in &bands {
        run_patch_band(
            session,
            packed,
            &scan_scope,
            row_range,
            total_channels,
            band,
            patch_cost,
            &products,
            &mut stats,
        )?;
    }
    tracing::info!(
        rows = row_range.len(),
        columns = 1 + usize::from(writes_corrected) + usize::from(writes_model),
        reads_data = patch_cost.reads_data,
        batches = stats.batches,
        backend = ?stats.backend,
        workers = stats.workers,
        block_rows = stats.block_rows,
        grid_bytes = stats.max_grid_bytes,
        grid_preparations = stats.grid_preparations,
        grid_prepare_s = stats.grid_prepare.as_secs_f64(),
        reserved_bytes = stats.max_reserved,
        peak_reserved_bytes = window.close(),
        bytes_written = 0_u64,
        writer_write_s = 0.0_f64,
        channel_bands = bands.len() as u64,
        total_s = started.elapsed().as_secs_f64(),
        "simulation patch"
    );
    Ok(())
}

#[derive(Default)]
struct PatchBandBuffers {
    row_indices: Vec<usize>,
    present: Vec<(usize, usize)>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    flag_row: Vec<bool>,
    uvw: Vec<f64>,
    time: Vec<f64>,
    exposure: Vec<f64>,
    flags: Vec<bool>,
    stored: Vec<Complex32>,
    data: Vec<Complex32>,
    model_data: Vec<Complex32>,
    written_mask: Vec<bool>,
    geometry: Vec<RowGeometry>,
    runs: Vec<(usize, usize, usize)>,
    airmasses: Vec<f32>,
    airmass_at: Option<(usize, u64)>,
}

#[allow(
    clippy::too_many_arguments,
    reason = "single patch channel-band execution"
)]
fn run_patch_band(
    session: &Simulator,
    packed: &mut Msv2PackedPatch,
    scan_scope: &Range<usize>,
    row_range: &Range<usize>,
    total_channels: usize,
    band: &BandPlan,
    cost: PatchBandCost,
    products: &[usize],
    stats: &mut BandPassStats,
) -> SimulatorResult<()> {
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    let band_channels = band.channels.len();
    let band_samples = cost.correlations * band_channels;
    let mut stage = DataStage::for_scans_band(
        session,
        cost.correlations,
        band.channels.clone(),
        resources.prediction_backend(),
        scan_scope.clone(),
        cost.partial_rows,
    )?;
    let pipeline_bytes = patch_band_pipeline_bytes(
        stage.as_ref(),
        cost,
        band_channels,
        band.batch_rows,
        band.block_rows,
        band.cores,
    );
    let mut band_res = admit(
        host,
        policy,
        &Demand {
            phase: BAND_PIPELINE_PHASE,
            memory: pipeline_bytes,
        },
    )
    .map_err(SimulatorError::admission)?;
    let grid_bytes = admit_field_grids(resources, stage.as_ref(), &mut band_res)?;
    stats.max_reserved = stats.max_reserved.max(band_res.memory());
    stats.max_grid_bytes = stats.max_grid_bytes.max(grid_bytes);
    stats.workers = stats.workers.max(band.cores.streaming_workers);
    stats.batch_rows = stats.batch_rows.max(band.batch_rows);
    stats.block_rows = stats.block_rows.max(band.block_rows);
    if let Some(stage_ref) = &stage {
        stats.backend.get_or_insert(stage_ref.backend());
    }
    if let Some(stage_mut) = &mut stage {
        stage_mut.start(
            band.block_rows,
            band.cores.streaming_workers,
            grid_bytes,
            band.batch_rows,
        );
    }
    let team = WorkerTeam::new(band.cores.streaming_workers)
        .map_err(|error| SimulatorError::raised(format!("the worker team: {error}")))?;
    let array = cost
        .airmass
        .then(|| {
            ArrayGeometry::new(
                session.telescope(),
                session.antennas(),
                session.options().measures.clone(),
            )
        })
        .transpose()?;
    let mut bufs = PatchBandBuffers {
        runs: Vec::with_capacity(most_runs(cost.scans, band.batch_rows)),
        ..PatchBandBuffers::default()
    };
    let mut scan_cursor = scan_scope.start;
    let mut first = row_range.start;
    while first < row_range.end {
        let count = band.batch_rows.min(row_range.end - first);
        bufs.row_indices.clear();
        bufs.row_indices.extend(first..first + count);
        read_patch_batch(packed, &mut bufs, &band.channels, cost, first)?;
        fill_patch_runs(
            session.scans(),
            &mut scan_cursor,
            &mut bufs.runs,
            first,
            count,
        );
        if let Some(array) = &array {
            fill_patch_airmass(array, session.scans(), &mut bufs, cost.antennas)?;
        }
        bufs.data.clear();
        bufs.data
            .resize(count * band_samples, Complex32::new(0.0, 0.0));
        if let Some(stage_mut) = &mut stage {
            stage_mut.apply(
                &team,
                DataBatch {
                    rows: &bufs.geometry,
                    runs: &bufs.runs,
                    first_row: first as u64,
                    flags: cost.reads_flags.then_some(bufs.flags.as_slice()),
                    stored: cost.reads_data.then_some(bufs.stored.as_slice()),
                },
                &mut bufs.data,
                &cost.noise_scales,
                false,
            )?;
        }
        bufs.present.clear();
        bufs.present
            .extend((0..count).map(|local| (local, first + local)));
        patch_window_column(
            packed,
            "DATA",
            &bufs.present,
            band.channels.start,
            total_channels,
            cost.correlations,
            products,
            band_channels,
            &bufs.data,
            None,
        )?;
        write_patch_scratch(
            packed,
            stage.as_ref(),
            &mut bufs,
            band.channels.start,
            total_channels,
            cost,
            products,
            band_channels,
            count,
        )?;
        stats.batches += 1;
        first += count;
    }
    if let Some((preps, dur)) = stage.as_ref().map(DataStage::grid_preparations) {
        stats.grid_preparations += preps;
        stats.grid_prepare += dur;
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "scratch column patching parameters"
)]
fn write_patch_scratch(
    packed: &mut Msv2PackedPatch,
    stage: Option<&DataStage<'_>>,
    bufs: &mut PatchBandBuffers,
    first_channel: usize,
    total_channels: usize,
    cost: PatchBandCost,
    products: &[usize],
    band_channels: usize,
    count: usize,
) -> SimulatorResult<()> {
    let band_samples = cost.correlations * band_channels;
    if cost.writes_corrected {
        let mask = if cost.partial_rows {
            bufs.written_mask.clear();
            for local in 0..count {
                let touched = stage.is_none_or(|stage| stage.row_touched(local));
                bufs.written_mask
                    .extend(std::iter::repeat_n(touched, band_samples));
            }
            Some(bufs.written_mask.as_slice())
        } else {
            None
        };
        patch_window_column(
            packed,
            "CORRECTED_DATA",
            &bufs.present,
            first_channel,
            total_channels,
            cost.correlations,
            products,
            band_channels,
            &bufs.data,
            mask,
        )?;
    }
    if cost.writes_model {
        bufs.model_data.clear();
        bufs.model_data
            .resize(count * band_samples, Complex32::new(1.0, 0.0));
        let mask = if cost.partial_rows {
            bufs.written_mask.clear();
            for local in 0..count {
                let predicted = stage.is_none_or(|stage| stage.row_predicted(local));
                bufs.written_mask
                    .extend(std::iter::repeat_n(predicted, band_samples));
            }
            Some(bufs.written_mask.as_slice())
        } else {
            None
        };
        patch_window_column(
            packed,
            "MODEL_DATA",
            &bufs.present,
            first_channel,
            total_channels,
            cost.correlations,
            products,
            band_channels,
            &bufs.model_data,
            mask,
        )?;
    }
    Ok(())
}

fn read_patch_batch(
    packed: &Msv2PackedPatch,
    bufs: &mut PatchBandBuffers,
    band_channels: &Range<usize>,
    cost: PatchBandCost,
    first_row: usize,
) -> SimulatorResult<()> {
    let view = packed.rows_view(&bufs.row_indices);
    let rows = bufs.row_indices.len();
    let error = |what: &str| {
        let what = what.to_string();
        move |err: casa_tables::TableError| {
            SimulatorError::raised(format!("read MAIN {what}: {err}"))
        }
    };
    bufs.antenna1.clear();
    bufs.antenna2.clear();
    bufs.flag_row.clear();
    view.read_scalars(&mut [
        RequiredScalarColumnDestination::new(
            "ANTENNA1",
            RequiredScalarColumnValuesMut::Int32(&mut bufs.antenna1),
        ),
        RequiredScalarColumnDestination::new(
            "ANTENNA2",
            RequiredScalarColumnValuesMut::Int32(&mut bufs.antenna2),
        ),
        RequiredScalarColumnDestination::new(
            "FLAG_ROW",
            RequiredScalarColumnValuesMut::Bool(&mut bufs.flag_row),
        ),
    ])
    .map_err(error("ANTENNA1, ANTENNA2 and FLAG_ROW"))?;
    bufs.time.clear();
    bufs.exposure.clear();
    if cost.airmass {
        view.read_scalars(&mut [
            RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(&mut bufs.time),
            ),
            RequiredScalarColumnDestination::new(
                "EXPOSURE",
                RequiredScalarColumnValuesMut::Float64(&mut bufs.exposure),
            ),
        ])
        .map_err(error("TIME and EXPOSURE"))?;
    } else if cost.times {
        view.read_scalars(&mut [RequiredScalarColumnDestination::new(
            "TIME",
            RequiredScalarColumnValuesMut::Float64(&mut bufs.time),
        )])
        .map_err(error("TIME"))?;
    }
    bufs.uvw.clear();
    view.read_uvw(&mut bufs.uvw).map_err(error("UVW"))?;
    if bufs.uvw.len() != 3 * rows {
        return Err(SimulatorError::raised(
            "read MAIN UVW: a cell does not hold 3 values",
        ));
    }
    let band_samples = cost.correlations * band_channels.len();
    bufs.flags.clear();
    if cost.reads_flags {
        view.read_flags_channel_range(band_channels.start, band_channels.len(), &mut bufs.flags)
            .map_err(error("FLAG"))?;
        if bufs.flags.len() != rows * band_samples {
            return Err(SimulatorError::raised(
                "read MAIN FLAG: a cell is not of the shape its window gives",
            ));
        }
    }
    bufs.stored.clear();
    if cost.reads_data {
        view.read_visibilities_channel_range(
            "DATA",
            band_channels.start,
            band_channels.len(),
            &mut bufs.stored,
        )
        .map_err(error("DATA"))?;
        if bufs.stored.len() != rows * band_samples {
            return Err(SimulatorError::raised(
                "read MAIN DATA: a cell is not of the shape its window gives",
            ));
        }
    }
    bufs.geometry.clear();
    for index in 0..rows {
        let antenna = |value: i32| {
            usize::try_from(value)
                .ok()
                .filter(|&antenna| antenna < cost.antennas)
                .ok_or_else(|| {
                    SimulatorError::raised(format!(
                        "MAIN row {} names antenna {value}, which ANTENNA does not have",
                        first_row + index
                    ))
                })
        };
        let uvw = &bufs.uvw[3 * index..3 * index + 3];
        bufs.geometry.push(RowGeometry {
            antenna1: antenna(bufs.antenna1[index])?,
            antenna2: antenna(bufs.antenna2[index])?,
            uvw_m: [uvw[0], uvw[1], uvw[2]],
            flagged: bufs.flag_row[index],
            time_s: bufs.time.get(index).copied().unwrap_or(0.0),
            airmass: [f32::NAN; 2],
            exposure_s: bufs.exposure.get(index).copied().unwrap_or(0.0),
            ..RowGeometry::default()
        });
    }
    Ok(())
}

fn fill_patch_runs(
    scans: &[Scan],
    cursor: &mut usize,
    runs: &mut Vec<(usize, usize, usize)>,
    first: usize,
    count: usize,
) {
    let end = first + count;
    let rows = |scan: &Scan| scan.on_disk().expect("stored rows");
    while scans
        .get(*cursor)
        .is_some_and(|scan| rows(scan).end <= first)
    {
        *cursor += 1;
    }
    runs.clear();
    for (index, scan) in scans.iter().enumerate().skip(*cursor) {
        let range = rows(scan);
        if range.start >= end {
            break;
        }
        let (start, stop) = (range.start.max(first), range.end.min(end));
        runs.push((index, start - first, stop - start));
    }
}

fn fill_patch_airmass(
    array: &ArrayGeometry<'_>,
    scans: &[Scan],
    bufs: &mut PatchBandBuffers,
    antennas: usize,
) -> SimulatorResult<()> {
    for &(scan, start, count) in &bufs.runs {
        for index in start..start + count {
            let time_s = bufs.geometry[index].time_s;
            if bufs.airmass_at != Some((scan, time_s.to_bits())) {
                bufs.airmasses = array.airmasses(scans[scan].phase_center_rad, time_s, antennas)?;
                bufs.airmass_at = Some((scan, time_s.to_bits()));
            }
            let row = &mut bufs.geometry[index];
            row.airmass = [bufs.airmasses[row.antenna1], bufs.airmasses[row.antenna2]];
        }
    }
    Ok(())
}
