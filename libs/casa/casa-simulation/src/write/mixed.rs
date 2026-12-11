// SPDX-License-Identifier: LGPL-3.0-or-later
//! Different visibility shapes through the common calculation pipeline.
use std::collections::BTreeMap;

use casa_imaging_runtime::{Demand, Reservation, ReservationWindow, admit, free_memory};
use casa_ms::observation_io::creation::msv2_array_columns;
use casa_ms::{
    MeasurementSetCreateTarget, MeasurementSetWritePlan, MeasurementSetWriteResources,
    standard_main_scalar_column_plans,
};
use casa_tables::streamed_tiled::STREAMING_TILED_COLUMN_BUFFER_BYTES;

use super::*;

fn cell(session: &Simulator, scan: &crate::session::observe::Scan) -> (usize, usize) {
    (
        session.correlations_for_scan(scan).len(),
        session.spectral_windows()[scan.spectral_window_id].channel_count,
    )
}

pub(super) fn needed(session: &Simulator) -> bool {
    session.scans().first().is_some_and(|first| {
        session
            .scans()
            .iter()
            .any(|scan| cell(session, scan) != cell(session, first))
    })
}

pub(crate) fn write(session: &Simulator, scratch: [bool; 2]) -> SimulatorResult<()> {
    let started = Instant::now();
    let window = ReservationWindow::open();
    let resources = &session.options().resources;
    // Histograms and the two live plan copies are bounded by scan count.
    let _metadata = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "the simulator's mixed-shape creation plan",
            memory: session.scans().len() as u64 * 2048 + (64 << 10),
        },
    )
    .map_err(SimulatorError::admission)?;
    let planned = PlannedScan::of_all(session.scans())
        .ok_or_else(|| SimulatorError::raised("only planned scans make a new MeasurementSet"))?;
    let mut position = 0;
    let runs = super::patch_ranges::plan(
        session.scans().iter().map(|scan| {
            let first = position;
            position += scan.row_count();
            (first..position, cell(session, scan))
        }),
        resources.host(),
        resources.policy(),
    )
    .map_err(SimulatorError::admission)?;
    if position == 0 {
        return empty(session, &planned);
    }
    let free = free_memory(resources.host(), resources.policy());
    let plan = plan(
        session,
        &runs.value,
        position,
        scratch,
        usize::try_from(free / 2).unwrap_or(usize::MAX),
    )
    .map_err(|error| {
        let required = resources::minimum_writer_bytes_for(|budget| {
            plan(session, &runs.value, position, scratch, budget)
        })
        .map_or(u64::MAX, |bytes| (bytes as u64).saturating_mul(2));
        resources::refusal_or(error, resources::WRITER_PHASE, required, free)
    })?;
    if session.data_plan().has_banded_predictions() {
        preflight_banded_runs(session, &planned, &runs.value, scratch)?;
    }
    let generated = subtables::subtable_overrides(session, &planned)?;
    let target = MeasurementSetCreateTarget::prepare(session.path(), true)
        .map_err(write_error("prepare the MeasurementSet"))?;
    let written = if session.data_plan().has_banded_predictions() {
        write_banded_runs(
            session,
            &planned,
            &runs.value,
            &plan,
            &generated,
            target.staging_path(),
            position,
            scratch,
        )?
    } else {
        write_single_pass_runs(
            session,
            &planned,
            &runs.value,
            &plan,
            &generated,
            target.staging_path(),
        )?
    };
    target
        .commit()
        .map_err(write_error("publish the MeasurementSet"))?;
    tracing::info!(
        rows = position,
        runs = runs.value.len(),
        peak_reserved_bytes = window.close(),
        bytes_written = written.bytes_written,
        total_s = started.elapsed().as_secs_f64(),
        "simulation mixed-shape pass"
    );
    Ok(())
}

fn next_scan_scope(
    scans: &[crate::session::observe::Scan],
    first_scan: &mut usize,
    rows_seen: &mut usize,
    rows: &std::ops::Range<usize>,
) -> std::ops::Range<usize> {
    let start = *first_scan;
    while *rows_seen < rows.end {
        *rows_seen += scans[*first_scan].row_count();
        *first_scan += 1;
    }
    start..*first_scan
}

fn preflight_banded_runs(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    runs: &[super::patch_ranges::Run],
    scratch: [bool; 2],
) -> SimulatorResult<()> {
    let (mut first_scan, mut rows_seen) = (0, 0);
    for (rows, cell) in runs {
        if rows.is_empty() {
            continue;
        }
        let scope = next_scan_scope(session.scans(), &mut first_scan, &mut rows_seen, rows);
        let shape = main_shape(session, &planned[scope.clone()], *cell);
        bands::preflight_fresh_band_range(
            session,
            planned,
            scope,
            rows.clone(),
            *cell,
            shape.noise_scales,
            scratch,
        )?;
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "mixed-shape banded write helpers"
)]
fn write_banded_runs(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    runs: &[super::patch_ranges::Run],
    plan: &MeasurementSetWritePlan,
    generated: &casa_ms::SubtableColumnOverrides,
    staging: &std::path::Path,
    position: usize,
    scratch: [bool; 2],
) -> SimulatorResult<MeasurementSetWriteTelemetry> {
    let resources = &session.options().resources;
    let written = {
        let reservation = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: resources::WRITER_PHASE,
                memory: plan.maximum_resident_bytes() as u64 + subtables::generated_bytes(planned),
            },
        )
        .map_err(SimulatorError::admission)?;
        let (mut ms, mut writer) = MainWriter::create(session, staging, plan.clone())?;
        writer._reservation = reservation;
        let (mut first_scan, mut rows_seen) = (0, 0);
        for (rows, cell) in runs {
            if rows.is_empty() {
                continue;
            }
            let scope = next_scan_scope(session.scans(), &mut first_scan, &mut rows_seen, rows);
            let skeleton_shape = MainShape {
                noise_scales: NoiseScales::default(),
                ..main_shape(session, &planned[scope.clone()], *cell)
            };
            let admission = resources::admit_pipeline(
                resources,
                &skeleton_shape,
                None,
                plan.batch_rows(),
                Reservation::none(),
            )?;
            writer.variable = Some(*cell);
            run_main(
                session,
                planned,
                &skeleton_shape,
                (&admission, None),
                &mut writer,
                scope,
                rows.clone(),
            )?;
        }
        writer.finish(&mut ms, generated)?
    };
    let opening = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "opening MAIN for mixed channel-band writes",
            memory: casa_ms::observation_io::Msv2PackedPatch::opening_bytes(staging) as u64,
        },
    )
    .map_err(SimulatorError::admission)?;
    let mut packed = casa_ms::observation_io::Msv2PackedPatch::open(staging, position, None)
        .map_err(|e| SimulatorError::raised(e.to_string()))?;
    let (mut first_scan, mut rows_seen) = (0, 0);
    for (rows, cell) in runs {
        if rows.is_empty() {
            continue;
        }
        let scope = next_scan_scope(session.scans(), &mut first_scan, &mut rows_seen, rows);
        let shape = main_shape(session, &planned[scope.clone()], *cell);
        bands::write_fresh_band_range(
            session,
            planned,
            &mut packed,
            scope,
            rows.clone(),
            *cell,
            shape.noise_scales,
            scratch,
        )?;
    }
    packed
        .finish()
        .map_err(|e| SimulatorError::raised(e.to_string()))?;
    drop(opening);
    Ok(written)
}

fn write_single_pass_runs(
    session: &Simulator,
    planned: &[PlannedScan<'_>],
    runs: &[super::patch_ranges::Run],
    plan: &MeasurementSetWritePlan,
    generated: &casa_ms::SubtableColumnOverrides,
    staging: &std::path::Path,
) -> SimulatorResult<MeasurementSetWriteTelemetry> {
    let resources = &session.options().resources;
    let reservation = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: resources::WRITER_PHASE,
            memory: plan.maximum_resident_bytes() as u64 + subtables::generated_bytes(planned),
        },
    )
    .map_err(SimulatorError::admission)?;
    let (mut ms, mut writer) = MainWriter::create(session, staging, plan.clone())?;
    writer._reservation = reservation;
    let (mut first_scan, mut rows_seen) = (0, 0);
    for (rows, cell) in runs {
        if rows.is_empty() {
            continue;
        }
        let scope = next_scan_scope(session.scans(), &mut first_scan, &mut rows_seen, rows);
        let prediction = DataStage::for_scans(
            session,
            *cell,
            resources.prediction_backend(),
            scope.clone(),
            false,
        )?;
        let shape = main_shape(session, &planned[scope.clone()], *cell);
        let admission = resources::admit_pipeline(
            resources,
            &shape,
            prediction.as_ref(),
            plan.batch_rows(),
            Reservation::none(),
        )?;
        writer.variable = Some(*cell);
        run_main(
            session,
            planned,
            &shape,
            (&admission, prediction),
            &mut writer,
            scope,
            rows.clone(),
        )?;
    }
    writer.finish(&mut ms, generated)
}

fn empty(session: &Simulator, planned: &[PlannedScan<'_>]) -> SimulatorResult<()> {
    let resources = &session.options().resources;
    let _reservation = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: resources::WRITER_PHASE,
            memory: subtables::generated_bytes(planned) + (256 << 10),
        },
    )
    .map_err(SimulatorError::admission)?;
    let target = MeasurementSetCreateTarget::prepare(session.path(), true)
        .map_err(write_error("prepare the empty MeasurementSet"))?;
    write_empty_ms(
        session,
        target.staging_path(),
        || subtables::subtable_overrides(session, planned),
        "save the empty MeasurementSet",
    )?;
    target
        .commit()
        .map_err(write_error("publish the empty MeasurementSet"))
}

fn plan(
    session: &Simulator,
    runs: &[super::patch_ranges::Run],
    rows: usize,
    scratch: [bool; 2],
    available_bytes: usize,
) -> Result<MeasurementSetWritePlan, casa_ms::MeasurementSetWriteError> {
    let mut counts = BTreeMap::new();
    for (range, cell) in runs {
        if !range.is_empty() {
            *counts.entry(*cell).or_insert(0) += range.len();
        }
    }
    let names: Vec<_> = ["DATA"]
        .into_iter()
        .chain(
            ["MODEL_DATA", "CORRECTED_DATA"]
                .into_iter()
                .zip(scratch)
                .filter_map(|(name, present)| present.then_some(name)),
        )
        .collect();
    let mut columns = msv2_array_columns(&counts, &names, session.telescope(), 3)
        .map_err(|error| casa_ms::MeasurementSetWriteError::InvalidPlan(error.to_string()))?;
    // Use the existing simulator's fixed-width UVW tile layout.
    if let Some(uvw) = columns.iter_mut().find(|column| column.name == "UVW") {
        uvw.shapes[0].tile_shape = vec![3, 1024];
    }
    MeasurementSetWritePlan::variable_array_creation(
        rows,
        columns,
        standard_main_scalar_column_plans(),
        MeasurementSetWriteResources {
            available_bytes,
            maximum_live_batches: 2,
            tiled_column_buffer_bytes: STREAMING_TILED_COLUMN_BUFFER_BYTES,
        },
    )
}
