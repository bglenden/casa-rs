// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct in-place tiled creation and window patching for MSv2 visibility columns.

use std::mem::size_of;

use casa_observation::{ObservationError, PatchValues};
use casa_tables::{Table, TableWriteLock, TiledComplex32Fill, TiledComplex32WindowPatch};
use num_complex::Complex32;

use super::Msv2Observation;
use super::index::NO_ROW;
use super::update::Window;
use crate::observation_io::update::{request_error, storage};
use crate::schema::main_table::initial_model_visibility;

/// Distinct seed vectors across `observation`'s partitions and each partition's pattern index.
fn partition_seed_patterns(observation: &Msv2Observation) -> (Vec<Vec<Complex32>>, Vec<u32>) {
    let partitions = &observation.catalogue().partitions;
    let mut patterns: Vec<Vec<Complex32>> = Vec::new();
    let mut partition_pattern = Vec::with_capacity(partitions.len());
    for entry in partitions {
        let seed: Vec<Complex32> = entry
            .correlations
            .iter()
            .map(|corr| initial_model_visibility(corr.casacore_code()))
            .collect();
        let idx = if let Some(existing) = patterns.iter().position(|known| *known == seed) {
            existing
        } else {
            patterns.push(seed);
            patterns.len() - 1
        };
        partition_pattern.push(idx as u32);
    }
    (patterns, partition_pattern)
}

/// Workspace bytes needed when creating `MODEL_DATA` via a direct seeded clone
/// across partitions with distinct correlation seed vectors.
pub(super) fn mixed_model_seed_map_bytes(observation: &Msv2Observation) -> usize {
    let (patterns, _) = partition_seed_patterns(observation);
    if patterns.len() <= 1 {
        0
    } else {
        // Caller `row_patterns` plus cloned per-cube row map in `casa-tables`.
        observation.main_rows().saturating_mul(2 * size_of::<u32>())
    }
}

/// Create `MODEL_DATA` directly on disk as a seeded clone of `DATA`'s tiled
/// storage manager, writing CASA's initial model in a single pass without
/// copying `DATA`'s `.tsm` payload or running `seed_model`.
pub(super) fn install_seeded_tiled_model(
    table: &mut Table,
    lock: &mut TableWriteLock,
    observation: &Msv2Observation,
) -> Result<usize, ObservationError> {
    let rows = observation.main_rows();
    let (patterns, partition_pattern) = partition_seed_patterns(observation);

    let (row_patterns, uniform_only) = if patterns.len() <= 1 {
        (Vec::new(), true)
    } else {
        let mut row_patterns = vec![u32::MAX; rows];
        for (partition, &pat_idx) in observation.partitions.iter().zip(&partition_pattern) {
            for &row in partition.grid.cells.iter().filter(|row| **row != NO_ROW) {
                let slot = row_patterns.get_mut(row as usize).ok_or_else(|| {
                    request_error(format!("MODEL_DATA seed grid has invalid MAIN row {row}"))
                })?;
                if *slot != u32::MAX {
                    return Err(request_error(format!(
                        "MODEL_DATA seed grid repeats MAIN row {row}"
                    )));
                }
                *slot = pat_idx;
            }
        }
        if row_patterns.contains(&u32::MAX) {
            return Err(request_error(
                "not every MAIN row is placed in a partition for MODEL_DATA seeding",
            ));
        }
        (row_patterns, false)
    };

    let fill = if uniform_only {
        let uniform = patterns.first().map(Vec::as_slice).unwrap_or(&[]);
        TiledComplex32Fill::UniformCorrelations(uniform)
    } else {
        TiledComplex32Fill::PerRowCorrelations {
            patterns: &patterns,
            row_patterns: &row_patterns,
        }
    };

    table
        .prepare_patch()
        .and_then(|patch| {
            patch
                .using_write_lock(Some(lock))
                .add_tiled_column_clone_complex32_filled(
                    "DATA",
                    "MODEL_DATA",
                    "TiledMODEL_DATA",
                    fill,
                )
        })
        .map_err(storage)?;
    lock.record_write();
    Ok(rows)
}

/// Attempt to patch a 2-D `Complex32` visibility window directly inside an
/// eligible single-column tiled manager. Returns `Ok(false)` when the caller
/// must fall back to `column_cells` + `mutate`.
pub(super) fn try_patch_tiled_visibilities(
    table: &mut Table,
    lock: &mut TableWriteLock,
    column: &str,
    value: &PatchValues<'_>,
    present: &[(usize, usize)],
    window: &Window<'_>,
) -> Result<bool, ObservationError> {
    let PatchValues::Visibilities { values, written } = value else {
        return Ok(false);
    };
    let patch = TiledComplex32WindowPatch {
        present,
        first_channel: window.first_channel,
        cell_channels: window.channels,
        cell_correlations: window.correlations,
        products: window.products,
        values: *values,
        written: *written,
    };
    let applied = table
        .prepare_patch()
        .and_then(|handle| {
            handle
                .using_write_lock(Some(lock))
                .patch_tiled_complex32_window(column, &patch)
        })
        .map_err(storage)?;
    if applied {
        lock.record_write();
    }
    Ok(applied)
}
