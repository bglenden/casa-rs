// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;

use casa_core::ArrayValue;
use casa_tables::{RequiredScalarColumnValues, Table};

use super::cube::{SampleAxes, read_cells_layout, required};
use super::packed::PhysicalPart;
use super::reduction::Moments;
use super::rows::Row;
use super::spec::Column;
use casa_ms::selection::ResolvedMsSelection;
use casa_ms::{MeasurementSet, MsError, MsResult};

#[allow(clippy::too_many_arguments)]
pub(super) fn reduce(
    table: &Table,
    parts: Option<&[PhysicalPart]>,
    rows: &[Row],
    column: Column,
    mask: bool,
    legacy: bool,
    dataset: usize,
    moments: &mut Moments,
) -> MsResult<()> {
    let mut extra = Vec::new();
    let mut uvw = Vec::new();
    match column {
        Column::Scalar(name @ ("FEED1" | "FEED2")) => {
            let physical: Vec<_> = rows.iter().map(|row| row.physical).collect();
            let mut values = table.required_scalar_columns_owned_for_rows(&[name], &physical)?;
            let Some(RequiredScalarColumnValues::Int32(values)) = values.remove(name) else {
                return Err(invalid_column(name));
            };
            if values.len() != rows.len() {
                return Err(invalid_column(name));
            }
            extra = values;
        }
        Column::UvDistance => {
            let physical: Vec<_> = rows.iter().map(|row| row.physical).collect();
            uvw = read_cells_layout(table, parts, "UVW", &physical)?;
        }
        _ => {}
    }
    for (index, row) in rows.iter().enumerate() {
        if mask && row.flag {
            continue;
        }
        let value = match column {
            Column::FlagRow => f64::from(u8::from(row.flag)),
            Column::Scalar("ARRAY_ID") => f64::from(row.array),
            Column::Scalar("FIELD_ID") => f64::from(row.field),
            Column::Scalar("DATA_DESC_ID") => f64::from(row.data_description),
            Column::Scalar("SCAN_NUMBER") => f64::from(row.scan),
            Column::Scalar("TIME") => row.time,
            Column::Scalar("INTERVAL") => row.interval,
            Column::Scalar("ANTENNA1") => f64::from(row.antenna1),
            Column::Scalar("ANTENNA2") => f64::from(row.antenna2),
            Column::Scalar("FEED1" | "FEED2") => f64::from(extra[index]),
            Column::UvDistance => {
                let ArrayValue::Float64(values) = required(&uvw, index, row.physical, "UVW")?
                else {
                    return Err(invalid_column("UVW"));
                };
                if values.shape() != [3] {
                    return Err(invalid_column("UVW"));
                }
                values[[0]].hypot(values[[1]])
            }
            _ => unreachable!("this reducer handles scalar statistics columns"),
        };
        push_sample(moments, value, legacy, dataset, index);
    }
    Ok(())
}

fn push_sample(moments: &mut Moments, value: f64, legacy: bool, dataset: usize, index: usize) {
    let (value, square) = if legacy {
        let narrow = value as f32;
        (f64::from(narrow), f64::from(narrow * narrow))
    } else {
        (value, value * value)
    };
    moments.push(value, square, 1.0, dataset, index);
}

const VECTOR_BLOCK_ROWS: usize = 65_536;

pub(super) fn reduce_vector(
    ms: &MeasurementSet,
    parts: Option<&[PhysicalPart]>,
    selection: Option<&ResolvedMsSelection>,
    rows: &[Row],
    column: &str,
) -> MsResult<Vec<Moments>> {
    let mut result = Vec::new();
    let mut initialized = false;
    let mut grid = BTreeMap::new();
    for (block_start, chunk) in rows.chunks(VECTOR_BLOCK_ROWS).enumerate() {
        let base = block_start * VECTOR_BLOCK_ROWS;
        let physical: Vec<_> = chunk.iter().map(|row| row.physical).collect();
        let cells = read_cells_layout(ms.main_table(), parts, column, &physical)?;
        for (local_index, row) in chunk.iter().enumerate() {
            let index = base + local_index;
            let cell = required(&cells, local_index, row.physical, column)?;
            match (column, cell) {
                ("UVW", ArrayValue::Float64(values)) if values.shape() == [3] => {
                    add_components(
                        &mut result,
                        &mut initialized,
                        [values[[0]], values[[1]], values[[2]]].into_iter(),
                        index,
                    )?;
                }
                ("WEIGHT" | "SIGMA", ArrayValue::Float32(values)) => {
                    let axes = match grid.entry(row.data_description) {
                        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
                            SampleAxes::for_description(ms, selection, row.data_description)?,
                        ),
                    };
                    let projections = axes
                        .correlations
                        .iter()
                        .map(|&correlation| {
                            values
                                .get([correlation])
                                .copied()
                                .map(f64::from)
                                .ok_or_else(|| invalid_column(column))
                        })
                        .collect::<MsResult<Vec<_>>>()?;
                    add_components(
                        &mut result,
                        &mut initialized,
                        projections.into_iter(),
                        index,
                    )?;
                }
                _ => return Err(invalid_column(column)),
            }
        }
    }
    Ok(result)
}

fn add_components(
    moments: &mut Vec<Moments>,
    initialized: &mut bool,
    values: impl ExactSizeIterator<Item = f64>,
    index: usize,
) -> MsResult<()> {
    if !*initialized {
        moments.resize_with(values.len(), || Moments::new(true));
        *initialized = true;
    } else if moments.len() != values.len() {
        return Err(MsError::InvalidInput(
            "statisticsold requires a uniform selected vector shape".into(),
        ));
    }
    for (moments, value) in moments.iter_mut().zip(values) {
        push_sample(moments, value, true, 0, index);
    }
    Ok(())
}

fn invalid_column(column: &str) -> MsError {
    MsError::InvalidInput(format!(
        "unexpected MeasurementSet cell type or shape for {column}"
    ))
}
