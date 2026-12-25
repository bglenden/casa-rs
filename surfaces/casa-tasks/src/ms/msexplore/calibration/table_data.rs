// SPDX-License-Identifier: LGPL-3.0-or-later
//! Casacore table metadata and parameter cells for calibration plots.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::{Table, TableOptions, add_directory};
use num_complex::Complex64;

use super::axis::SampleCoordinates;

const SOLUTION_WINDOW_ROWS: usize = 8_192;

struct ScalarColumns {
    time: Vec<Option<f64>>,
    interval: Vec<Option<f64>>,
    scan: Vec<Option<i32>>,
    field: Vec<Option<i32>>,
    window: Vec<Option<i32>>,
    antenna1: Vec<Option<i32>>,
    antenna2: Vec<Option<i32>>,
    feed1: Vec<Option<i32>>,
    observation: Vec<Option<i32>>,
}

impl ScalarColumns {
    fn read(table: &Table) -> Self {
        let rows = table.row_count();
        let read_f64 = |col: &str| -> Vec<Option<f64>> {
            table
                .column_accessor(col)
                .and_then(|acc| acc.scalar_cells_owned())
                .map(|cells| {
                    cells
                        .into_iter()
                        .map(|cell| match cell {
                            Some(ScalarValue::Float64(v)) => Some(v),
                            Some(ScalarValue::Float32(v)) => Some(f64::from(v)),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_else(|_| vec![None; rows])
        };
        let read_i32 = |col: &str| -> Vec<Option<i32>> {
            table
                .column_accessor(col)
                .and_then(|acc| acc.scalar_cells_owned())
                .map(|cells| {
                    cells
                        .into_iter()
                        .map(|cell| match cell {
                            Some(ScalarValue::Int32(v)) => Some(v),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_else(|_| vec![None; rows])
        };
        Self {
            time: read_f64("TIME"),
            interval: read_f64("INTERVAL"),
            scan: read_i32("SCAN_NUMBER"),
            field: read_i32("FIELD_ID"),
            window: read_i32("SPECTRAL_WINDOW_ID"),
            antenna1: read_i32("ANTENNA1"),
            antenna2: read_i32("ANTENNA2"),
            feed1: read_i32("FEED1"),
            observation: read_i32("OBSERVATION_ID"),
        }
    }
}

#[derive(Default)]
struct SolutionWindow {
    start: usize,
    values: Vec<Option<Arc<ArrayValue>>>,
    flags: Vec<Option<Arc<ArrayValue>>>,
    snr: Vec<Option<Arc<ArrayValue>>>,
    weights: Vec<Option<Arc<ArrayValue>>>,
}

impl SolutionWindow {
    fn contains(&self, row: usize) -> bool {
        row >= self.start && row < self.start + self.values.len()
    }

    fn load(table: &Table, parameter_column: &str, row: usize) -> Result<Self, String> {
        let row_count = table.row_count();
        let start = (row / SOLUTION_WINDOW_ROWS) * SOLUTION_WINDOW_ROWS;
        let end = (start + SOLUTION_WINDOW_ROWS).min(row_count);
        let rows: Vec<usize> = (start..end).collect();
        let read_req = |col: &str| -> Result<Vec<Option<Arc<ArrayValue>>>, String> {
            table
                .column_accessor(col)
                .and_then(|acc| acc.array_cells_owned_uncached(&rows))
                .map(|cells| cells.into_iter().map(|cell| cell.map(Arc::new)).collect())
                .map_err(|error| error.to_string())
        };
        let read_opt = |col: &str| -> Vec<Option<Arc<ArrayValue>>> {
            if !has_column(table, col) {
                return Vec::new();
            }
            read_req(col).unwrap_or_default()
        };
        Ok(Self {
            start,
            values: read_req(parameter_column)?,
            flags: read_req("FLAG")?,
            snr: read_opt("SNR"),
            weights: read_opt("WEIGHT"),
        })
    }
}

pub(super) struct CalibrationTable {
    pub(super) table: Table,
    pub(super) windows: Vec<Window>,
    pub(super) antennas: Vec<Antenna>,
    pub(super) fields: Vec<Field>,
    pub(super) subtype: String,
    pub(super) parameter_column: &'static str,
    scalars: ScalarColumns,
    solutions: RefCell<SolutionWindow>,
}

pub(super) struct Window {
    pub(super) name: String,
    pub(super) frequencies: Vec<f64>,
    pub(super) widths: Vec<f64>,
    pub(super) reference: f64,
    pub(super) bandwidth: f64,
    pub(super) flagged: bool,
}

pub(super) struct Antenna {
    pub(super) name: String,
    pub(super) station: String,
    pub(super) position: [f64; 3],
}

pub(super) struct Field {
    pub(super) name: String,
    pub(super) code: String,
    pub(super) flagged: bool,
}

pub(super) struct Solution {
    pub(super) coordinates: SampleCoordinates,
    pub(super) values: Arc<ArrayValue>,
    pub(super) flags: Arc<ArrayValue>,
    pub(super) snr: Option<Arc<ArrayValue>>,
    weights: Option<Arc<ArrayValue>>,
}

impl CalibrationTable {
    pub(super) fn read(table: Table, path: &Path) -> Result<Self, String> {
        let parameter_column = if has_column(&table, "CPARAM") {
            "CPARAM"
        } else {
            "FPARAM"
        };
        if !has_column(&table, parameter_column) {
            return Err("calibration plot requires CPARAM or FPARAM".into());
        }
        let subtype = table
            .keywords()
            .get("VisCal")
            .and_then(|value| match value {
                Value::Scalar(ScalarValue::String(value)) => Some(value.as_str()),
                _ => None,
            })
            .unwrap_or(&table.info().sub_type)
            .to_string();
        let window_table = subtable(&table, path, "SPECTRAL_WINDOW")?;
        let antenna_table = subtable(&table, path, "ANTENNA")?;
        let field_table = subtable(&table, path, "FIELD")?;
        let windows = (0..window_table.row_count())
            .map(|row| Window::read(&window_table, row))
            .collect::<Result<_, _>>()?;
        let antennas = (0..antenna_table.row_count())
            .map(|row| Antenna::read(&antenna_table, row))
            .collect::<Result<_, _>>()?;
        let fields = (0..field_table.row_count())
            .map(|row| Field::read(&field_table, row))
            .collect();
        let scalars = ScalarColumns::read(&table);
        Ok(Self {
            table,
            windows,
            antennas,
            fields,
            subtype,
            parameter_column,
            scalars,
            solutions: RefCell::new(SolutionWindow::default()),
        })
    }

    pub(super) fn rows(&self) -> usize {
        self.table.row_count()
    }

    pub(super) fn position_parameters(&self) -> bool {
        self.subtype.starts_with("KAntPos")
    }

    pub(super) fn position_label(component: i32) -> &'static str {
        match component {
            0 => "X",
            1 => "Y",
            2 => "Z",
            _ => "*",
        }
    }

    pub(super) fn taql_rows(&self, expression: &str) -> Result<Option<BTreeSet<usize>>, String> {
        let expression = expression.trim();
        if expression.is_empty() {
            return Ok(None);
        }
        let rows = self
            .table
            .query(&format!("SELECT * WHERE ({expression})"))
            .map_err(|error| error.to_string())?;
        Ok(Some(rows.row_numbers().iter().copied().collect()))
    }

    pub(super) fn coordinates(&self, row: usize) -> Result<SampleCoordinates, String> {
        let s = &self.scalars;
        Ok(SampleCoordinates {
            row,
            channel: 0,
            receptor: 0,
            frequency_ghz: 0.0,
            time: s
                .time
                .get(row)
                .copied()
                .flatten()
                .ok_or("calibration row has no TIME")?,
            interval: s.interval.get(row).copied().flatten().unwrap_or_default(),
            scan: s.scan.get(row).copied().flatten().unwrap_or(-1),
            field: s.field.get(row).copied().flatten().unwrap_or(-1),
            window: s
                .window
                .get(row)
                .copied()
                .flatten()
                .ok_or("calibration row has no SPECTRAL_WINDOW_ID")?,
            antennas: [
                s.antenna1.get(row).copied().flatten().unwrap_or(-1),
                s.antenna2.get(row).copied().flatten().unwrap_or(-1),
            ],
            baseline: 0,
            feed1: s.feed1.get(row).copied().flatten().unwrap_or(-1),
            observation: s.observation.get(row).copied().flatten().unwrap_or(-1),
        })
    }

    pub(super) fn solution(&self, coordinates: SampleCoordinates) -> Result<Solution, String> {
        let row = coordinates.row;
        let mut window = self.solutions.borrow_mut();
        if !window.contains(row)
            && let Ok(loaded) = SolutionWindow::load(&self.table, self.parameter_column, row)
        {
            *window = loaded;
        }
        if window.contains(row) {
            let offset = row - window.start;
            let val = window.values.get(offset).and_then(Option::as_ref).cloned();
            let flg = window.flags.get(offset).and_then(Option::as_ref).cloned();
            if let (Some(values), Some(flags)) = (val, flg) {
                let snr = window.snr.get(offset).and_then(Option::as_ref).cloned();
                let weights = window.weights.get(offset).and_then(Option::as_ref).cloned();
                if values.shape().len() != 2 || flags.shape() != values.shape() {
                    return Err(format!(
                        "calibration row {row} needs matching receptor/channel parameter and FLAG axes"
                    ));
                }
                return Ok(Solution {
                    coordinates,
                    values,
                    flags,
                    snr,
                    weights,
                });
            }
        }
        let table = &self.table;
        let values = Arc::new(array(table, row, self.parameter_column)?.clone());
        let flags = Arc::new(array(table, row, "FLAG")?.clone());
        if values.shape().len() != 2 || flags.shape() != values.shape() {
            return Err(format!(
                "calibration row {row} needs matching receptor/channel parameter and FLAG axes"
            ));
        }
        Ok(Solution {
            coordinates,
            values,
            flags,
            snr: array(table, row, "SNR").ok().cloned().map(Arc::new),
            weights: array(table, row, "WEIGHT").ok().cloned().map(Arc::new),
        })
    }
}

impl Solution {
    pub(super) fn value(&self, receptor: usize, channel: usize) -> Option<Complex64> {
        let index = [receptor, channel];
        match self.values.as_ref() {
            ArrayValue::Complex32(values) => values
                .get(index)
                .copied()
                .map(|value| Complex64::new(f64::from(value.re), f64::from(value.im))),
            ArrayValue::Complex64(values) => values.get(index).copied(),
            ArrayValue::Float32(values) => values
                .get(index)
                .map(|&value| Complex64::new(f64::from(value), 0.0)),
            ArrayValue::Float64(values) => {
                values.get(index).map(|&value| Complex64::new(value, 0.0))
            }
            _ => None,
        }
    }

    pub(super) fn snr(&self, receptor: usize, channel: usize) -> Option<f64> {
        let index = [receptor, channel];
        match self.snr.as_deref()? {
            ArrayValue::Float32(values) => values.get(index).map(|&value| f64::from(value)),
            ArrayValue::Float64(values) => values.get(index).copied(),
            _ => None,
        }
    }

    pub(super) fn weight(&self, receptor: usize, channel: usize) -> f64 {
        let index = [receptor, channel];
        match self.weights.as_deref() {
            Some(ArrayValue::Float32(values)) => values.get(index).map(|&value| f64::from(value)),
            Some(ArrayValue::Float64(values)) => values.get(index).copied(),
            _ => None,
        }
        .unwrap_or(1.0)
        .max(f64::from(f32::MIN_POSITIVE))
    }

    pub(super) fn flagged(&self, receptor: usize, channel: usize) -> bool {
        let ArrayValue::Bool(flags) = self.flags.as_ref() else {
            return true;
        };
        flags.get([receptor, channel]).copied().unwrap_or(true)
    }
}

impl Window {
    fn read(table: &Table, row: usize) -> Result<Self, String> {
        let frequencies = double_array(table, row, "CHAN_FREQ")?;
        Ok(Self {
            name: text(table, row, "NAME").unwrap_or_default().into(),
            reference: number(table, row, "REF_FREQUENCY")
                .or_else(|| frequencies.first().copied())
                .unwrap_or_default(),
            bandwidth: number(table, row, "TOTAL_BANDWIDTH").unwrap_or_default(),
            widths: double_array(table, row, "CHAN_WIDTH")?,
            frequencies,
            flagged: boolean(table, row, "FLAG_ROW").unwrap_or(false),
        })
    }
}

impl Antenna {
    fn read(table: &Table, row: usize) -> Result<Self, String> {
        let position = double_array(table, row, "POSITION")?
            .try_into()
            .map_err(|_| format!("ANTENNA row {row} needs a three-element POSITION"))?;
        Ok(Self {
            name: text(table, row, "NAME").unwrap_or_default().into(),
            station: text(table, row, "STATION").unwrap_or_default().into(),
            position,
        })
    }

    pub(super) fn label(&self) -> String {
        format!("{}@{}", self.name, self.station)
    }
}

impl Field {
    fn read(table: &Table, row: usize) -> Self {
        Self {
            name: text(table, row, "NAME").unwrap_or_default().into(),
            code: text(table, row, "CODE").unwrap_or_default().into(),
            flagged: boolean(table, row, "FLAG_ROW").unwrap_or(false),
        }
    }
}

pub(super) fn subtable(table: &Table, owner: &Path, name: &str) -> Result<Table, String> {
    let child = table
        .keywords()
        .get(name)
        .and_then(Value::as_table_ref)
        .map_or_else(
            || owner.join(name),
            |location| add_directory(location, owner),
        );
    Table::open(TableOptions::new(child)).map_err(|error| error.to_string())
}

fn has_column(table: &Table, column: &str) -> bool {
    table
        .schema()
        .is_some_and(|schema| schema.column(column).is_some())
}

pub(super) fn array<'a>(
    table: &'a Table,
    row: usize,
    column: &str,
) -> Result<&'a ArrayValue, String> {
    table
        .cell_accessor(row, column)
        .and_then(|cell| cell.array())
        .map_err(|error| error.to_string())
}

fn double_array(table: &Table, row: usize, column: &str) -> Result<Vec<f64>, String> {
    match array(table, row, column)? {
        ArrayValue::Float64(values) => Ok(values.iter().copied().collect()),
        _ => Err(format!("row {row} has a non-double {column} array")),
    }
}

fn scalar<'a>(table: &'a Table, row: usize, column: &str) -> Option<&'a ScalarValue> {
    table.cell_accessor(row, column).ok()?.scalar().ok()
}

pub(super) fn text<'a>(table: &'a Table, row: usize, column: &str) -> Option<&'a str> {
    match scalar(table, row, column)? {
        ScalarValue::String(value) => Some(value),
        _ => None,
    }
}

pub(super) fn number(table: &Table, row: usize, column: &str) -> Option<f64> {
    match scalar(table, row, column)? {
        ScalarValue::Float64(value) => Some(*value),
        ScalarValue::Float32(value) => Some(f64::from(*value)),
        _ => None,
    }
}

pub(super) fn integer(table: &Table, row: usize, column: &str) -> Option<i32> {
    match scalar(table, row, column)? {
        ScalarValue::Int32(value) => Some(*value),
        _ => None,
    }
}

fn boolean(table: &Table, row: usize, column: &str) -> Option<bool> {
    match scalar(table, row, column)? {
        ScalarValue::Bool(value) => Some(*value),
        _ => None,
    }
}
