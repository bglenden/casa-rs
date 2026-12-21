// SPDX-License-Identifier: LGPL-3.0-or-later
//! Prepare the first input and missing scratch columns on private MS copies.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, Value};
use casa_ms::observation_io::creation::default_memory_bytes;
use casa_ms::observation_io::{OpenOptions, open_update};
use casa_observation::{
    AccessRequest, CorrelationRequest, FieldSelection, Grouping, ObservationError, Roles,
    TimeSelection, UpdateTarget, WeightRequest, WritableRole,
};
use casa_tables::{
    SelectedArray1DCellsMut, SelectedArray2DCellsMut, Table, TableOptions, TableWriteLock,
    TileReadSession,
};

use super::{Source, invalid, storage};
use crate::tool_concatenate::weight_factor;

/// Row chunk size when scanning optional array column shapes.
/// Bounded to 16,384 shape descriptors (< ~1 MiB) while cutting per-batch calls 4×.
const SHAPE_SCAN_ROWS: usize = 16_384;
/// Target memory budget per chunk when scaling weight/sigma columns in place.
const SCALE_TARGET_BYTES: usize = 32 << 20;

pub(super) fn missing_scratch(table: &Table, needed: [bool; 2]) -> bool {
    let present = scratch(table);
    (0..2).any(|i| needed[i] && !present[i])
}

pub(super) fn scratch(table: &Table) -> [bool; 2] {
    ["CORRECTED_DATA", "MODEL_DATA"].map(|c| table.schema().is_some_and(|s| s.contains_column(c)))
}

/// The tool appends optional arrays only when the first cells are
/// defined on both sides. Refuse a lossy append, including a column
/// whose first row is empty but whose later rows contain data.
pub(super) fn validated_union(sources: &[Source<'_>]) -> Result<[bool; 2], ObservationError> {
    let mut layout = None;
    for source in sources {
        let table = &source.main;
        let schema = table
            .schema()
            .ok_or_else(|| invalid("missing MAIN schema"))?;
        for col in schema.columns() {
            if !casa_ms::schema::main_table::REQUIRED_COLUMNS
                .iter()
                .any(|c| c.name == col.name())
                && !matches!(
                    col.name(),
                    "CORRECTED_DATA"
                        | "MODEL_DATA"
                        | "DATA"
                        | "FLOAT_DATA"
                        | "WEIGHT_SPECTRUM"
                        | "SIGMA_SPECTRUM"
                )
            {
                return Err(invalid(format!(
                    "unsupported physical MAIN column {} (#2782)",
                    col.name()
                )));
            }
        }
        let floats = schema.contains_column("FLOAT_DATA");
        if floats == schema.contains_column("DATA")
            || layout.replace(floats).is_some_and(|v| v != floats)
        {
            return Err(invalid(
                "physical inputs must share DATA or FLOAT_DATA (#2782)",
            ));
        }
    }
    for name in ["FLAG_CATEGORY", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"] {
        let active = first_defined(&sources[0].main, name)?;
        for source in &sources[1..] {
            let table = &source.main;
            if !table.schema().is_some_and(|s| s.contains_column(name))
                || (active && first_defined(table, name)?)
            {
                continue;
            }
            let column = table.column_accessor(name).map_err(storage)?;
            for start in (0..table.row_count()).step_by(SHAPE_SCAN_ROWS) {
                let rows =
                    (start..table.row_count().min(start + SHAPE_SCAN_ROWS)).collect::<Vec<_>>();
                if column
                    .array_shapes_uncached(&rows)
                    .map_err(storage)?
                    .into_iter()
                    .flatten()
                    .any(|shape| !shape.is_empty() && !shape.contains(&0))
                {
                    return Err(invalid(format!(
                        "cannot preserve donor {name} in physical concat (#2782)"
                    )));
                }
            }
        }
    }
    Ok(std::array::from_fn(|i| {
        sources.iter().any(|s| scratch(&s.main)[i])
    }))
}

fn first_defined(table: &Table, name: &str) -> Result<bool, ObservationError> {
    if table.row_count() == 0 || !table.schema().is_some_and(|s| s.contains_column(name)) {
        return Ok(false);
    }
    table
        .column_accessor(name)
        .and_then(|c| c.array_cell_is_defined_uncached(0))
        .map_err(storage)
}

/// The observation updater seeds an entire new column before it accepts a
/// single batch. Use that operation without overwriting any existing samples.
pub(super) fn complete(path: &Path, needed: [bool; 2]) -> Result<(), ObservationError> {
    let present = scratch(&Table::open(TableOptions::new(path)).map_err(storage)?);
    let targets = ["corrected", "model"]
        .into_iter()
        .enumerate()
        .filter(|(i, _)| needed[*i] && !present[*i])
        .map(|(_, name)| UpdateTarget {
            create: true,
            ..UpdateTarget::new(name, WritableRole::Visibilities)
        })
        .collect::<Vec<_>>();
    if targets.is_empty() {
        return Ok(());
    }
    let session = open_update(path, &OpenOptions::default(), &targets)?;
    let catalogue = session.observation().catalogue();
    let id = catalogue
        .partition_ids()
        .into_iter()
        .next()
        .ok_or_else(|| invalid("no data for scratch columns"))?;
    let request = AccessRequest {
        partitions: vec![id],
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: false,
            weights: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: false,
        },
        channels: 0..catalogue.partition(id).frequencies_hz.len(),
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: super::super::concat_batch_bytes(default_memory_bytes()?),
    };
    session
        .updater(&request, &(0..targets.len()).collect::<Vec<_>>())?
        .finish()?;
    Ok(())
}

pub(super) fn invalidate_sort(path: &Path) -> Result<(), ObservationError> {
    let mut lock = TableWriteLock::acquire_to_reread(path, 1).map_err(storage)?;
    let mut table = Table::open(TableOptions::new(path)).map_err(storage)?;
    let changed = table.keywords_mut().remove("SORTED_TABLE").is_some();
    if table.keywords_mut().remove("SORT_COLUMNS").is_some() || changed {
        table.save_keywords_atomically(path).map_err(storage)?;
        lock.record_write();
    }
    lock.release().map_err(storage)?;
    // Only invalidate the private copy of the derived index. Never follow
    // a keyword to a table outside the stage.
    let cache = path.join("SORTED_TABLE");
    if changed && cache.join("table.dat").is_file() {
        std::fs::remove_dir_all(cache).map_err(storage)?;
    }
    Ok(())
}

pub(super) fn scale(path: &Path, scale: f32) -> Result<(), ObservationError> {
    if scale == 1.0 {
        return Ok(());
    }
    let row_count = Table::open(TableOptions::new(path))
        .map_err(storage)?
        .row_count();
    if row_count == 0 {
        return Ok(());
    }
    for name in ["WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"] {
        let factor = weight_factor(name, scale);
        let is_2d = matches!(name, "WEIGHT_SPECTRUM" | "SIGMA_SPECTRUM");
        let patched = try_scale_column_chunked(path, name, row_count, factor, is_2d)?;
        if !patched {
            scale_column_replacement(path, name, row_count, factor)?;
        }
    }
    Ok(())
}

fn uniform_defined_shape(
    table: &Table,
    name: &str,
    row_count: usize,
    expected_rank: usize,
) -> Result<Option<Vec<usize>>, ObservationError> {
    if !table.schema().is_some_and(|s| s.contains_column(name)) {
        return Ok(None);
    }
    let column = table.column_accessor(name).map_err(storage)?;
    let mut uniform: Option<Vec<usize>> = None;
    for start in (0..row_count).step_by(SHAPE_SCAN_ROWS) {
        let rows: Vec<usize> = (start..row_count.min(start + SHAPE_SCAN_ROWS)).collect();
        for shape in column.array_shapes_uncached(&rows).map_err(storage)? {
            let Some(shape) = shape else {
                return Ok(None);
            };
            if shape.len() != expected_rank || shape.contains(&0) {
                return Ok(None);
            }
            match &uniform {
                None => uniform = Some(shape),
                Some(first) if *first != shape => return Ok(None),
                Some(_) => {}
            }
        }
    }
    Ok(uniform)
}

fn try_scale_column_chunked(
    path: &Path,
    name: &str,
    row_count: usize,
    factor: f32,
    is_2d: bool,
) -> Result<bool, ObservationError> {
    let mut table = Table::open(TableOptions::new(path)).map_err(storage)?;
    if !table.schema().is_some_and(|s| s.contains_column(name)) {
        return Ok(true);
    }
    let rank = if is_2d { 2 } else { 1 };
    let Some(shape) = uniform_defined_shape(&table, name, row_count, rank)? else {
        return Ok(false);
    };
    let elems_per_row: usize = shape.iter().product();
    let row_bytes = elems_per_row.saturating_mul(size_of::<f32>()).max(1);
    let chunk_rows = (SCALE_TARGET_BYTES / row_bytes).clamp(1, SHAPE_SCAN_ROWS);
    let mut buf = Vec::new();
    let mut session = TileReadSession::new();
    let mut rows = Vec::with_capacity(chunk_rows.min(row_count));
    for start in (0..row_count).step_by(chunk_rows) {
        let end = row_count.min(start + chunk_rows);
        rows.clear();
        rows.extend(start..end);
        let ok = if is_2d {
            let cell_shape = [shape[0], shape[1]];
            let read = table
                .column_accessor(name)
                .and_then(|c| {
                    c.fill_array_cells_2d_channel_range_typed_uncached_with_session(
                        &rows,
                        0,
                        cell_shape[1],
                        SelectedArray2DCellsMut::RowChannelFloat32(&mut buf),
                        &mut session,
                    )
                })
                .map_err(storage)?;
            let Some(got) = read else {
                return if start == 0 {
                    Ok(false)
                } else {
                    Err(invalid(format!("{name} lost uniform shape during scaling")))
                };
            };
            if got.row_count != rows.len()
                || got.axis0_count != cell_shape[0]
                || got.channel_count != cell_shape[1]
            {
                return if start == 0 {
                    Ok(false)
                } else {
                    Err(invalid(format!("{name} shape changed during scaling")))
                };
            }
            for x in &mut buf {
                *x *= factor;
            }
            session.clear();
            let mut patch = table.prepare_patch().map_err(storage)?;
            patch
                .patch_tiled_float32_rows(name, &rows, cell_shape, &buf)
                .map_err(storage)?
        } else {
            let cell_len = shape[0];
            let got = table
                .column_accessor(name)
                .and_then(|c| {
                    c.fill_array_cells_1d_typed_uncached_with_session(
                        &rows,
                        SelectedArray1DCellsMut::Float32(&mut buf),
                        &mut session,
                    )
                })
                .map_err(storage)?;
            if got.row_count != rows.len() || got.axis0_count != cell_len {
                return if start == 0 {
                    Ok(false)
                } else {
                    Err(invalid(format!("{name} shape changed during scaling")))
                };
            }
            for x in &mut buf {
                *x *= factor;
            }
            session.clear();
            let mut patch = table.prepare_patch().map_err(storage)?;
            patch
                .patch_tiled_float32_vec1d_rows(name, &rows, cell_len, &buf)
                .map_err(storage)?
        };
        if !ok {
            return if start == 0 {
                Ok(false)
            } else {
                Err(invalid(format!("{name} patch failed mid-column")))
            };
        }
    }
    Ok(true)
}

fn scale_column_replacement(
    path: &Path,
    name: &str,
    row_count: usize,
    factor: f32,
) -> Result<(), ObservationError> {
    let mut lock = TableWriteLock::acquire_to_reread(path, 1).map_err(storage)?;
    let table = Table::open(TableOptions::new(path)).map_err(storage)?;
    if !table.schema().is_some_and(|s| s.contains_column(name)) {
        return lock.release().map_err(storage);
    }
    let rows: Vec<usize> = (0..row_count).collect();
    let cells = table
        .column_accessor(name)
        .and_then(|c| c.array_cells_owned_uncached(&rows))
        .map_err(storage)?;
    if cells.iter().all(Option::is_none) {
        return lock.release().map_err(storage);
    }
    let mut output = Vec::with_capacity(cells.len());
    for cell in cells {
        output.push(match cell {
            Some(ArrayValue::Float32(mut a)) => {
                a.mapv_inplace(|x| x * factor);
                Some(Value::Array(ArrayValue::Float32(a)))
            }
            None => None,
            _ => return Err(invalid(format!("{name} must hold floats"))),
        });
    }
    let changes = BTreeMap::from([(name.to_owned(), output)]);
    let mut edit = table
        .prepare_column_replacement(&changes, None, &mut lock)
        .map_err(storage)?;
    edit.publish().map_err(storage)?;
    edit.synchronize().map_err(storage)?;
    drop(edit);
    lock.release().map_err(storage)
}
