// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded array and bulk scalar reads for calibration tables.

use casa_core::ScalarValue;

use super::{ApplyExecutionError, ArrayValue, COL_FLAG, MsError, Path, Table};

pub(super) struct GainArrayBatch {
    flags: Vec<Option<ArrayValue>>,
    params: Vec<Option<ArrayValue>>,
}

impl GainArrayBatch {
    pub(super) const ROWS: usize = 8_192;

    pub(super) fn read(table: &Table, first: usize, param_col: &str) -> Option<Self> {
        let end = first.saturating_add(Self::ROWS).min(table.row_count());
        let rows: Vec<_> = (first..end).collect();
        let read = |column| {
            table
                .column_accessor(column)
                .and_then(|accessor| accessor.array_cells_owned_uncached(&rows))
                .ok()
        };
        Some(Self {
            flags: read(COL_FLAG)?,
            params: read(param_col)?,
        })
    }

    pub(super) fn cells(&self, row: usize) -> (Option<&ArrayValue>, Option<&ArrayValue>) {
        let offset = row % Self::ROWS;
        (
            self.flags.get(offset).and_then(Option::as_ref),
            self.params.get(offset).and_then(Option::as_ref),
        )
    }
}

/// Preloaded scalar columns for calibration table row iteration.
/// Each column falls back to row-wise `cell_accessor` when bulk read fails.
pub(super) struct CalScalarColumns {
    pub(super) field_id: Option<Vec<i32>>,
    pub(super) spw_id: Option<Vec<i32>>,
    pub(super) time: Option<Vec<f64>>,
    pub(super) antenna1: Option<Vec<i32>>,
    pub(super) antenna2: Option<Vec<i32>>,
}

impl CalScalarColumns {
    pub(super) fn read(table: &Table, need_antenna2: bool) -> Self {
        let read_i32 = |col| {
            table
                .column_accessor(col)
                .and_then(|acc| acc.scalar_cells_owned())
                .ok()?
                .into_iter()
                .map(|cell| match cell {
                    Some(ScalarValue::Int32(v)) => Some(v),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        };
        let read_f64 = |col| {
            table
                .column_accessor(col)
                .and_then(|acc| acc.scalar_cells_owned())
                .ok()?
                .into_iter()
                .map(|cell| match cell {
                    Some(ScalarValue::Float64(v)) => Some(v),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        };
        Self {
            field_id: read_i32(super::COL_FIELD_ID),
            spw_id: read_i32(super::COL_SPECTRAL_WINDOW_ID),
            time: read_f64(super::COL_TIME),
            antenna1: read_i32(super::COL_ANTENNA1),
            antenna2: need_antenna2
                .then(|| read_i32(super::COL_ANTENNA2))
                .flatten(),
        }
    }

    pub(super) fn field_id(&self, table: &Table, row: usize) -> Result<i32, ApplyExecutionError> {
        match &self.field_id {
            Some(slice) => Ok(slice[row]),
            None => super::get_i32(table, row, super::COL_FIELD_ID),
        }
    }

    pub(super) fn spw_id(&self, table: &Table, row: usize) -> Result<i32, ApplyExecutionError> {
        match &self.spw_id {
            Some(slice) => Ok(slice[row]),
            None => super::get_i32(table, row, super::COL_SPECTRAL_WINDOW_ID),
        }
    }

    pub(super) fn time(&self, table: &Table, row: usize) -> Result<f64, ApplyExecutionError> {
        match &self.time {
            Some(slice) => Ok(slice[row]),
            None => super::get_f64(table, row, super::COL_TIME),
        }
    }
}

pub(super) fn load_array<'a>(
    table: &'a Table,
    path: &Path,
    row: usize,
    column: &str,
    prefetched: Option<&'a ArrayValue>,
) -> Result<&'a ArrayValue, ApplyExecutionError> {
    if let Some(value) = prefetched {
        return Ok(value);
    }
    // Let the normal cell read report missing data and read failures in row order.
    table
        .cell_accessor(row, column)
        .and_then(|cell| cell.array())
        .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: MsError::from(source),
        })
}
