// SPDX-License-Identifier: LGPL-3.0-or-later

//! MAIN rows in physical order, for the selections that CASA defines by a
//! row's place in the table: `MSSelection`'s time defaults come from the
//! first row the other expressions select (`MSTimeParse::getDefaults`), which
//! a partition traversal cannot name.

use std::ops::{ControlFlow, Range};

use casa_core::{ArrayValue, ScalarValue};
use casa_observation::ObservationError;
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, Table};

use super::{Msv2Observation, storage, table_error};
use crate::{MeasurementSet, MsError, MsResult};

/// Rows read per block while searching MAIN in order.
const ROWS_PER_BLOCK: usize = 4096;
const METADATA_ROWS_PER_BLOCK: usize = 1 << 16;
const INTEGER_KEYS: [&str; 8] = [
    "FIELD_ID",
    "DATA_DESC_ID",
    "ANTENNA1",
    "ANTENNA2",
    "SCAN_NUMBER",
    "OBSERVATION_ID",
    "STATE_ID",
    "ARRAY_ID",
];

/// The key columns of one MAIN row a row-level selection tests.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MainRowKeys {
    /// The zero-based row in the MAIN table or view being visited.
    pub row: usize,
    /// `FIELD_ID`.
    pub field: i32,
    /// `DATA_DESC_ID`.
    pub data_description: i32,
    /// `ANTENNA1`.
    pub antenna1: i32,
    /// `ANTENNA2`.
    pub antenna2: i32,
    /// `SCAN_NUMBER`.
    pub scan: i32,
    /// `OBSERVATION_ID`.
    pub observation: i32,
    /// `STATE_ID`.
    pub state: i32,
    /// `ARRAY_ID`.
    pub array: i32,
    /// `TIME`, in seconds as stored.
    pub time_s: f64,
}

/// A persisted scan sample with its spectral window resolved by the adapter.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Msv2ScanSample {
    /// The observing session ID.
    pub observation: i32,
    /// The stored array ID.
    pub array: i32,
    /// The scan number within the session and array.
    pub scan: i32,
    /// The field ID.
    pub field: i32,
    /// The spectral-window ID.
    pub window: i32,
    /// The stored state ID, which can be negative when absent.
    pub state: i32,
    /// The recorded pair of antennas in their stored order.
    pub antennas: [i32; 2],
    /// Seconds in the stored TIME reference.
    pub time_s: f64,
}

/// A bounded block of held MSv2 scan samples in MAIN row order.
pub struct Msv2ScanSamples<'a> {
    rows: &'a MainRowBlock,
    windows: &'a [i32],
}

impl Msv2ScanSamples<'_> {
    /// Iterate the samples without cloning the block.
    /// A row referring to an unknown data description returns an error.
    pub fn samples(&self) -> impl Iterator<Item = MsResult<Msv2ScanSample>> + '_ {
        self.rows.keys().map(|row| {
            let window = *self
                .windows
                .get(row.data_description as usize)
                .ok_or_else(|| {
                    MsError::InvalidInput(format!(
                        "Unknown data description ID {}",
                        row.data_description
                    ))
                })?;
            Ok(Msv2ScanSample {
                observation: row.observation,
                array: row.array,
                scan: row.scan,
                field: row.field,
                window,
                state: row.state,
                antennas: [row.antenna1, row.antenna2],
                time_s: row.time_s,
            })
        })
    }
}

/// Visit ordered scan metadata through an already-held MeasurementSet.
/// References and concatenations use their routed row IDs. Reads only the
/// scalar acquisition keys and the data-description-to-window mapping.
///
/// # Errors
/// A required column cannot be read or the visitor returns an error.
pub fn visit_msv2_scan_samples(
    ms: &MeasurementSet,
    mut visit: impl FnMut(Msv2ScanSamples<'_>) -> MsResult<()>,
) -> MsResult<()> {
    let descriptions = ms.data_description()?;
    let windows = (0..descriptions.row_count())
        .map(|row| descriptions.spectral_window_id(row))
        .collect::<MsResult<Vec<_>>>()?;
    visit_msv2_main_blocks(ms, |rows| {
        visit(Msv2ScanSamples {
            rows,
            windows: &windows,
        })
    })
}

/// Visit the stored scalar acquisition keys through a held MeasurementSet,
/// in its row order. Reference and concatenated tables resolve their own
/// row mappings. The returned row index is local to the supplied table or
/// view. Raw data-description IDs are preserved for CASA records that
/// distinguish descriptions sharing the same spectral window.
///
/// # Errors
///
/// A required column cannot be read or the visitor returns an error.
pub fn visit_msv2_main_rows(
    ms: &MeasurementSet,
    mut visit: impl FnMut(MainRowKeys) -> MsResult<()>,
) -> MsResult<()> {
    visit_msv2_main_blocks(ms, |block| block.keys().try_for_each(&mut visit))
}

fn visit_msv2_main_blocks(
    ms: &MeasurementSet,
    mut visit: impl FnMut(&MainRowBlock) -> MsResult<()>,
) -> MsResult<()> {
    let main = ms.main_table();
    let direct = if let Some(path) = ms.path() {
        !main.is_reference_table()? && Table::concatenated_source_paths(path)?.is_none()
    } else {
        false
    };
    let rows = main.row_count();
    let mut block = MainRowBlock::new(rows.min(METADATA_ROWS_PER_BLOCK));
    for start in (0..rows).step_by(METADATA_ROWS_PER_BLOCK) {
        let end = (start + METADATA_ROWS_PER_BLOCK).min(rows);
        block.read(main, start..end, direct)?;
        visit(&block)?;
    }
    Ok(())
}

struct MainRowBlock {
    rows: Vec<usize>,
    columns: [Vec<i32>; 8],
    times: Vec<f64>,
}

impl MainRowBlock {
    fn new(capacity: usize) -> Self {
        Self {
            rows: Vec::with_capacity(capacity),
            columns: Default::default(),
            times: Vec::new(),
        }
    }

    fn read(&mut self, main: &Table, rows: Range<usize>, direct: bool) -> MsResult<()> {
        self.rows.clear();
        self.rows.extend(rows);
        if !direct {
            for (column, values) in INTEGER_KEYS.into_iter().zip(&mut self.columns) {
                read_selected(main, &self.rows, column, values, |value| match value {
                    ScalarValue::Int32(value) => Some(value),
                    _ => None,
                })?;
            }
            return read_selected(
                main,
                &self.rows,
                "TIME",
                &mut self.times,
                |value| match value {
                    ScalarValue::Float64(value) => Some(value),
                    _ => None,
                },
            );
        }
        self.times.clear();
        let mut destinations = INTEGER_KEYS
            .into_iter()
            .zip(&mut self.columns)
            .map(|(name, values)| {
                values.clear();
                RequiredScalarColumnDestination::new(
                    name,
                    RequiredScalarColumnValuesMut::Int32(values),
                )
            })
            .chain(std::iter::once(RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(&mut self.times),
            )))
            .collect::<Vec<_>>();
        main.required_scalar_columns_for_rows_into(&self.rows, &mut destinations)?;
        Ok(())
    }

    fn keys(&self) -> impl Iterator<Item = MainRowKeys> + '_ {
        self.rows
            .iter()
            .enumerate()
            .map(|(offset, &row)| MainRowKeys {
                row,
                field: self.columns[0][offset],
                data_description: self.columns[1][offset],
                antenna1: self.columns[2][offset],
                antenna2: self.columns[3][offset],
                scan: self.columns[4][offset],
                observation: self.columns[5][offset],
                state: self.columns[6][offset],
                array: self.columns[7][offset],
                time_s: self.times[offset],
            })
    }
}

fn read_selected<T>(
    main: &Table,
    rows: &[usize],
    column: &str,
    values: &mut Vec<T>,
    cast: impl Fn(ScalarValue) -> Option<T>,
) -> MsResult<()> {
    values.clear();
    for cell in main
        .column_accessor(column)?
        .scalar_cells_owned_for_rows(rows)?
    {
        let value = cell.and_then(&cast).ok_or_else(|| {
            MsError::InvalidInput(format!(
                "MAIN.{column} has a missing or wrongly typed value"
            ))
        })?;
        values.push(value);
    }
    Ok(())
}

impl Msv2Observation {
    /// The first MAIN row, in physical order, that `accept` accepts, or
    /// `None` when it accepts none. Key columns are read a block of rows at a
    /// time and the search stops at the first accepted row, so a selection
    /// that holds MAIN's first rows reads one block.
    ///
    /// # Errors
    ///
    /// A key column that cannot be read, or `accept`'s own error.
    pub fn first_main_row(
        &self,
        mut accept: impl FnMut(&MainRowKeys) -> Result<bool, ObservationError>,
    ) -> Result<Option<usize>, ObservationError> {
        let mut first = None;
        self.scan_main_rows(|keys| {
            if accept(keys)? {
                first = Some(keys.row);
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(first)
    }

    /// Visit every MAIN row's keys in physical order, a block of rows at a
    /// time.
    ///
    /// # Errors
    ///
    /// A key column that cannot be read, or `visit`'s own error.
    pub fn for_each_main_row(
        &self,
        mut visit: impl FnMut(&MainRowKeys) -> Result<(), ObservationError>,
    ) -> Result<(), ObservationError> {
        self.scan_main_rows(|keys| visit(keys).map(|()| ControlFlow::Continue(())))
    }

    /// Read MAIN's key columns a block at a time and hand each row's keys
    /// to `visit` until it breaks.
    fn scan_main_rows(
        &self,
        mut visit: impl FnMut(&MainRowKeys) -> Result<ControlFlow<()>, ObservationError>,
    ) -> Result<(), ObservationError> {
        let rows = self.ms.row_count();
        let mut block = MainRowBlock::new(ROWS_PER_BLOCK.min(rows));
        for start in (0..rows).step_by(ROWS_PER_BLOCK) {
            let end = (start + ROWS_PER_BLOCK).min(rows);
            block
                .read(self.ms.main_table(), start..end, true)
                .map_err(storage)?;
            for keys in block.keys() {
                if visit(&keys)?.is_break() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// MAIN row `row`'s `TIME` and `EXPOSURE`, in seconds as stored.
    ///
    /// # Errors
    ///
    /// When either cannot be read.
    pub fn main_row_time_exposure(&self, row: usize) -> Result<(f64, f64), ObservationError> {
        let (mut time, mut exposure) = (Vec::with_capacity(1), Vec::with_capacity(1));
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(
                &[row],
                &mut [
                    RequiredScalarColumnDestination::new(
                        "TIME",
                        RequiredScalarColumnValuesMut::Float64(&mut time),
                    ),
                    RequiredScalarColumnDestination::new(
                        "EXPOSURE",
                        RequiredScalarColumnValuesMut::Float64(&mut exposure),
                    ),
                ],
            )
            .map_err(table_error)?;
        Ok((time[0], exposure[0]))
    }

    /// MAIN row `row`'s `UVW` in metres.
    ///
    /// # Errors
    ///
    /// When the cell cannot be read or is not three `Float64` values.
    pub fn main_row_uvw(&self, row: usize) -> Result<[f64; 3], ObservationError> {
        let cells = self
            .ms
            .main_table()
            .column_accessor("UVW")
            .map_err(table_error)?
            .array_cells_owned(&[row])
            .map_err(table_error)?;
        match cells.into_iter().next().flatten() {
            Some(ArrayValue::Float64(values)) => match values.as_slice() {
                Some([u, v, w]) => Ok([*u, *v, *w]),
                _ => Err(super::invalid(format!("UVW row {row} is not three values"))),
            },
            _ => Err(super::invalid(format!("UVW row {row} is not Float64"))),
        }
    }
}
