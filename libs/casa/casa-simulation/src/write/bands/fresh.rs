// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fresh MSv2 channel-band creation writer (#849).

use std::ops::Range;
use std::time::Instant;

use casa_core::Complex32;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_imaging_runtime::{Demand, ReservationWindow, admit, charge_process_caches, free_memory};
use casa_ms::MeasurementSetCreateTarget;
use casa_ms::observation_io::Msv2PackedPatch;

use super::super::data::{DataBatch, DataStage};
use super::super::geometry::{ArrayGeometry, RowGeometry};
use super::super::resources::{MainShape, NoiseScales, admit_field_grids, admit_main_write};
use super::super::{MainWriter, noise_varies_by_row, run_main, subtables, write_error};
use super::{
    BAND_PIPELINE_PHASE, BandCost, BandPassStats, BandPlan, FreshBandCost, column_tile_shape3,
    default_tile_shape, patch_window_column, plan_channel_bands,
};
use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::PlannedScan;

#[derive(Clone, Copy)]
struct BandIntegration {
    scan: usize,
    time_s: f64,
    first: usize,
}

/// Cursor streaming geometry and scan runs for planned batches across a row range.
struct GeometryCursor<'s, I> {
    planned: &'s [PlannedScan<'s>],
    geometry: &'s ArrayGeometry<'s>,
    team: &'s WorkerTeam,
    next: I,
    integrations: Vec<BandIntegration>,
    rows: Vec<RowGeometry>,
    carried_scan: usize,
}

impl<'s, I: Iterator<Item = (usize, f64)>> GeometryCursor<'s, I> {
    fn new(
        planned: &'s [PlannedScan<'s>],
        geometry: &'s ArrayGeometry<'s>,
        team: &'s WorkerTeam,
        next: I,
    ) -> Self {
        Self {
            planned,
            geometry,
            team,
            next,
            integrations: Vec::new(),
            rows: Vec::new(),
            carried_scan: 0,
        }
    }

    fn advance(&mut self, count: usize) -> SimulatorResult<()> {
        self.integrations.clear();
        let mut covered = self.rows.len();
        while covered < count {
            let (scan, time_s) = self
                .next
                .next()
                .ok_or_else(|| SimulatorError::raised("the scans have fewer rows than planned"))?;
            self.integrations.push(BandIntegration {
                scan,
                time_s,
                first: covered,
            });
            covered += self.planned[scan].rows.baseline_count();
        }
        let carried = self.rows.len();
        self.rows.resize(covered, RowGeometry::default());
        let mut jobs = Vec::with_capacity(self.integrations.len());
        let mut rest = &mut self.rows[carried..];
        for integration in &self.integrations {
            let (rows, after) =
                rest.split_at_mut(self.planned[integration.scan].rows.baseline_count());
            jobs.push((*integration, rows));
            rest = after;
        }
        let (planned, geometry) = (self.planned, self.geometry);
        self.team.for_each_mut(&mut jobs, |_, (integration, rows)| {
            geometry.integration_rows(planned[integration.scan], integration.time_s, rows)
        })
    }

    fn segments(&self, count: usize) -> Vec<(usize, usize, usize)> {
        let carried = self
            .integrations
            .first()
            .map_or(self.rows.len(), |integration| integration.first);
        let mut segments: Vec<(usize, usize, usize)> = Vec::new();
        let mut push = |scan: usize, start: usize, end: usize| {
            let end = end.min(count);
            if start >= end {
                return;
            }
            match segments.last_mut() {
                Some((last, _, n)) if *last == scan => *n += end - start,
                _ => segments.push((scan, start, end - start)),
            }
        };
        push(self.carried_scan, 0, carried);
        for integration in &self.integrations {
            let end = integration.first + self.planned[integration.scan].rows.baseline_count();
            push(integration.scan, integration.first, end);
        }
        segments
    }

    fn carry(&mut self, count: usize) {
        if let Some(last) = self.integrations.last() {
            self.carried_scan = last.scan;
        }
        self.rows.drain(..count);
    }
}

/// Write a uniform-shape fresh MeasurementSet using sequential channel-band passes.
pub(in crate::write) fn write_fresh_bands(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    shape: &MainShape<'_>,
    window: &ReservationWindow,
) -> SimulatorResult<()> {
    let started = Instant::now();
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    charge_process_caches(host, policy).map_err(SimulatorError::admission)?;
    let (expected_tile, expected_tile_bytes) =
        default_tile_shape(shape.correlations, shape.channels, shape.telescope);
    let preflight_cost = BandCost::Fresh(FreshBandCost {
        correlations: shape.correlations,
        largest_integration: shape.largest_integration,
        antennas: shape.antennas,
        scans: session.scans().len(),
        noise_scales: shape.noise_scales,
        tile_bytes: expected_tile_bytes,
        scratch: [false; 2],
    });
    let preflight_free = free_memory(host, policy).saturating_sub(256 << 10);
    let _preflight = plan_channel_bands(
        session,
        0..session.scans().len(),
        shape.rows,
        shape.channels,
        false,
        Some(expected_tile),
        preflight_free,
        preflight_cost,
    )?;

    let target = MeasurementSetCreateTarget::prepare(session.path(), true)
        .map_err(write_error("prepare the MeasurementSet"))?;
    let staging = target.staging_path().to_path_buf();
    let (setup_time, finish_time, bytes_written, writer_write_s, writer_finalize_s) = {
        let generated = subtables::subtable_overrides(session, planned)?;
        let skeleton_shape = MainShape {
            noise_scales: NoiseScales::default(),
            ..*shape
        };
        let admission = admit_main_write(resources, &skeleton_shape, None)?;
        let (mut ms, mut writer) = MainWriter::create(session, &staging, admission.plan.clone())?;
        let summary = run_main(
            session,
            planned,
            &skeleton_shape,
            (&admission.pipeline, None),
            &mut writer,
            0..session.scans().len(),
            0..shape.rows,
        )?;
        let finishing = Instant::now();
        let written = writer.finish(&mut ms, &generated)?;
        (
            summary.setup,
            finishing.elapsed(),
            written.bytes_written,
            written.write_seconds,
            written.finalize_seconds,
        )
    };

    let opening = admit(
        host,
        policy,
        &Demand {
            phase: "opening MAIN for channel-band writes",
            memory: Msv2PackedPatch::opening_bytes(&staging) as u64,
        },
    )
    .map_err(SimulatorError::admission)?;
    let mut packed = Msv2PackedPatch::open(&staging, shape.rows, None)
        .map_err(|e| SimulatorError::raised(e.to_string()))?;
    let (bands_count, stats) = write_fresh_band_range(
        session,
        planned,
        &mut packed,
        0..session.scans().len(),
        0..shape.rows,
        (shape.correlations, shape.channels),
        shape.noise_scales,
        [false; 2],
    )?;
    packed
        .finish()
        .map_err(|e| SimulatorError::raised(format!("finish channel-band lock: {e}")))?;
    drop(opening);
    target
        .commit()
        .map_err(write_error("publish the MeasurementSet"))?;
    tracing::info!(
        rows = shape.rows,
        batch_rows = stats.batch_rows.max(1),
        block_rows = stats.block_rows,
        batches = stats.batches,
        workers = stats.workers,
        policy_workers = stats.policy_workers,
        backend = ?stats.backend.unwrap_or_else(|| resources.resolved_backend(false)),
        reserved_bytes = stats.max_reserved,
        peak_reserved_bytes = window.close(),
        geometry_s = 0.0_f64,
        zero_s = 0.0_f64,
        predict_s = 0.0_f64,
        block_fill_s = 0.0_f64,
        grid_bytes = stats.max_grid_bytes,
        grid_preparations = stats.grid_preparations,
        grid_prepare_s = stats.grid_prepare.as_secs_f64(),
        cells_s = 0.0_f64,
        send_wait_s = 0.0_f64,
        setup_s = setup_time.as_secs_f64(),
        finish_s = finish_time.as_secs_f64(),
        writer_write_s,
        writer_finalize_s,
        bytes_written,
        channel_bands = bands_count as u64,
        total_s = started.elapsed().as_secs_f64(),
        "simulation pass"
    );
    Ok(())
}

/// Pre-flight check for one contiguous scan/row span of a mixed-shape MS.
pub(in crate::write) fn preflight_fresh_band_range(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    scan_scope: Range<usize>,
    rows: Range<usize>,
    (correlations, channels): (usize, usize),
    noise_scales: NoiseScales,
    scratch: [bool; 2],
) -> SimulatorResult<()> {
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    charge_process_caches(host, policy).map_err(SimulatorError::admission)?;
    let (tile_shape, tile_bytes) = default_tile_shape(correlations, channels, session.telescope());
    let cost = BandCost::Fresh(FreshBandCost {
        correlations,
        largest_integration: planned[scan_scope.clone()]
            .iter()
            .map(|scan| scan.rows.baseline_count())
            .max()
            .unwrap_or(0),
        antennas: planned[scan_scope.clone()]
            .iter()
            .map(|scan| scan.rows.antenna_count)
            .max()
            .unwrap_or(0),
        scans: session.scans().len(),
        noise_scales,
        tile_bytes,
        scratch,
    });
    let free = free_memory(host, policy).saturating_sub(256 << 10);
    let _ = plan_channel_bands(
        session,
        scan_scope,
        rows.len(),
        channels,
        false,
        Some(tile_shape),
        free,
        cost,
    )?;
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "band execution over a scan/row span"
)]
pub(in crate::write) fn write_fresh_band_range(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    packed: &mut Msv2PackedPatch,
    scan_scope: Range<usize>,
    row_range: Range<usize>,
    (correlations, channels): (usize, usize),
    noise_scales: NoiseScales,
    scratch: [bool; 2],
) -> SimulatorResult<(usize, BandPassStats)> {
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    let (fallback_tile, fallback_tile_bytes) =
        default_tile_shape(correlations, channels, session.telescope());
    let tile_shape = column_tile_shape3(packed, "DATA").or(Some(fallback_tile));
    let mut tile_bytes = packed
        .column_tile_bytes("DATA")
        .ok()
        .flatten()
        .map_or(fallback_tile_bytes, |b| b as u64);
    for (present, name) in [(scratch[0], "MODEL_DATA"), (scratch[1], "CORRECTED_DATA")] {
        if present {
            let col_bytes = packed
                .column_tile_bytes(name)
                .ok()
                .flatten()
                .map_or(fallback_tile_bytes, |b| b as u64);
            tile_bytes = tile_bytes.max(col_bytes);
        }
    }
    let largest_integration = planned[scan_scope.clone()]
        .iter()
        .map(|scan| scan.rows.baseline_count())
        .max()
        .unwrap_or(0);
    let antennas = planned[scan_scope.clone()]
        .iter()
        .map(|scan| scan.rows.antenna_count)
        .max()
        .unwrap_or(0);
    let cost = BandCost::Fresh(FreshBandCost {
        correlations,
        largest_integration,
        antennas,
        scans: session.scans().len(),
        noise_scales,
        tile_bytes,
        scratch,
    });
    let free = free_memory(host, policy);
    let bands = plan_channel_bands(
        session,
        scan_scope.clone(),
        row_range.len(),
        channels,
        false,
        tile_shape,
        free,
        cost,
    )?;
    let mut stats = BandPassStats::default();
    let products: Vec<usize> = (0..correlations).collect();
    for band in &bands {
        run_fresh_band(
            session,
            planned,
            packed,
            &scan_scope,
            &row_range,
            (correlations, channels),
            band,
            cost,
            scratch,
            &products,
            &mut stats,
        )?;
    }
    Ok((bands.len(), stats))
}

#[allow(
    clippy::too_many_arguments,
    reason = "single fresh channel-band execution"
)]
fn run_fresh_band(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    packed: &mut Msv2PackedPatch,
    scan_scope: &Range<usize>,
    row_range: &Range<usize>,
    (correlations, total_channels): (usize, usize),
    band: &BandPlan,
    cost: BandCost,
    scratch: [bool; 2],
    products: &[usize],
    stats: &mut BandPassStats,
) -> SimulatorResult<()> {
    let resources = &session.options().resources;
    let (host, policy) = (resources.host(), resources.policy());
    let band_channels = band.channels.len();
    let band_samples = correlations * band_channels;
    let mut stage = DataStage::for_scans_band(
        session,
        correlations,
        band.channels.clone(),
        resources.prediction_backend(),
        scan_scope.clone(),
        false,
    )?;
    let pipeline_bytes = cost.pipeline_bytes(
        stage.as_ref(),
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
    stats.policy_workers = stats
        .policy_workers
        .max(band.policy_cores.streaming_workers);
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
    let array = ArrayGeometry::new(
        session.telescope(),
        session.antennas(),
        session.options().measures.clone(),
    )?
    .with_airmass(noise_varies_by_row(session.data_plan()));
    let integrations = planned[scan_scope.clone()]
        .iter()
        .enumerate()
        .filter(|(_, scan)| scan.rows.baseline_count() > 0)
        .flat_map(|(offset, scan)| {
            let scan_idx = scan_scope.start + offset;
            scan.rows
                .integration_times_s()
                .map(move |time| (scan_idx, time))
        });
    let mut cursor = GeometryCursor::new(planned, &array, &team, integrations);
    let mut band_data: Vec<Complex32> = Vec::with_capacity(band.batch_rows * band_samples);
    let mut present: Vec<(usize, usize)> = Vec::with_capacity(band.batch_rows);
    let mut model_data = if scratch[0] {
        Vec::with_capacity(band.batch_rows * band_samples)
    } else {
        Vec::new()
    };
    let noise_scales = match cost {
        BandCost::Fresh(fresh) => fresh.noise_scales,
        BandCost::Patch(_) => unreachable!("fresh band cost"),
    };
    let mut first_row = row_range.start;
    while first_row < row_range.end {
        let count = band.batch_rows.min(row_range.end - first_row);
        cursor.advance(count)?;
        let runs = cursor.segments(count);
        band_data.clear();
        band_data.resize(count * band_samples, Complex32::new(0.0, 0.0));
        if let Some(stage_mut) = &mut stage {
            stage_mut.apply(
                &team,
                DataBatch {
                    rows: &cursor.rows[..count],
                    runs: &runs,
                    first_row: first_row as u64,
                    flags: None,
                    stored: None,
                },
                &mut band_data,
                &noise_scales,
                false,
            )?;
        }
        present.clear();
        present.extend((0..count).map(|local| (local, first_row + local)));
        patch_window_column(
            packed,
            "DATA",
            &present,
            band.channels.start,
            total_channels,
            correlations,
            products,
            band_channels,
            &band_data,
            None,
        )?;
        if scratch[1] {
            patch_window_column(
                packed,
                "CORRECTED_DATA",
                &present,
                band.channels.start,
                total_channels,
                correlations,
                products,
                band_channels,
                &band_data,
                None,
            )?;
        }
        if scratch[0] {
            model_data.clear();
            model_data.resize(count * band_samples, Complex32::new(1.0, 0.0));
            patch_window_column(
                packed,
                "MODEL_DATA",
                &present,
                band.channels.start,
                total_channels,
                correlations,
                products,
                band_channels,
                &model_data,
                None,
            )?;
        }
        stats.batches += 1;
        cursor.carry(count);
        first_row += count;
    }
    if let Some((preps, dur)) = stage.as_ref().map(DataStage::grid_preparations) {
        stats.grid_preparations += preps;
        stats.grid_prepare += dur;
    }
    Ok(())
}
