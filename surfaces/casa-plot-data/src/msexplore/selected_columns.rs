// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[derive(Debug, Clone)]
pub(super) struct ComplexGrid {
    pub(super) corr_count: usize,
    pub(super) chan_count: usize,
    pub(super) values: Vec<Complex64>,
    pub(super) model: Option<(VisibilityColumnProjection, Vec<Complex64>)>,
    pub(super) signed_amplitude: bool,
}

impl ComplexGrid {
    fn with_model(
        mut self,
        model: Self,
        projection: VisibilityColumnProjection,
    ) -> Result<Self, String> {
        check_grid_shapes(&self, &model)?;
        self.model = Some((projection, model.values));
        Ok(self)
    }
}

#[derive(Debug, Clone)]
pub(super) struct FloatGrid {
    pub(super) corr_count: usize,
    pub(super) chan_count: usize,
    pub(super) values: Vec<f64>,
}

pub(super) fn selected_bool_values(
    table: &Table,
    column: &'static str,
    rows: &[usize],
) -> Result<Vec<bool>, String> {
    selected_scalar_values(table, column, rows, |value| match value {
        ScalarValue::Bool(value) => Ok(value),
        other => Err(format!(
            "msexplore requires BOOL {column} cells, found {:?}",
            other.primitive_type()
        )),
    })
}

/// Reads selected integer scalar values in the requested row order.
pub fn selected_i32_values(
    table: &Table,
    column: &'static str,
    rows: &[usize],
) -> Result<Vec<i32>, String> {
    selected_scalar_values(table, column, rows, |value| match value {
        ScalarValue::Int32(value) => Ok(value),
        other => Err(format!(
            "msexplore requires INT {column} cells, found {:?}",
            other.primitive_type()
        )),
    })
}

/// Reads selected double-precision scalar values in the requested row order.
pub fn selected_f64_values(
    table: &Table,
    column: &'static str,
    rows: &[usize],
) -> Result<Vec<f64>, String> {
    selected_scalar_values(table, column, rows, |value| match value {
        ScalarValue::Float64(value) => Ok(value),
        other => Err(format!(
            "msexplore requires DOUBLE {column} cells, found {:?}",
            other.primitive_type()
        )),
    })
}

pub(super) fn selected_scalar_values<T>(
    table: &Table,
    column: &'static str,
    rows: &[usize],
    convert: impl Fn(ScalarValue) -> Result<T, String>,
) -> Result<Vec<T>, String> {
    table
        .column_accessor(column)
        .map_err(|error| error.to_string())?
        .scalar_cells_owned_for_rows(rows)
        .map_err(|error| error.to_string())?
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(value, row)| {
            value
                .ok_or_else(|| format!("msexplore requires {column} data for row {row}"))
                .and_then(&convert)
        })
        .collect()
}

pub(super) fn selected_uvw_values(
    table: &Table,
    column: &'static str,
    rows: &[usize],
) -> Result<Vec<[f64; 3]>, String> {
    table
        .column_accessor(column)
        .map_err(|error| error.to_string())?
        .array_cells_owned(rows)
        .map_err(|error| error.to_string())?
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(value, row)| {
            let value =
                value.ok_or_else(|| format!("msexplore requires {column} data for row {row}"))?;
            match value {
                ArrayValue::Float64(values) => {
                    let slice = values.as_slice().ok_or_else(|| {
                        format!("msexplore requires contiguous {column} f64[3] cells")
                    })?;
                    if slice.len() != 3 {
                        return Err(format!(
                            "msexplore requires {column} cells with shape [3], found [{}]",
                            slice.len()
                        ));
                    }
                    Ok([slice[0], slice[1], slice[2]])
                }
                other => Err(format!(
                    "msexplore requires DOUBLE array {column} cells, found {:?}",
                    other.primitive_type()
                )),
            }
        })
        .collect()
}

pub(super) fn selected_plot_weight_spectrum<'a>(
    ms: &'a MeasurementSet,
    rows: &[usize],
    calibration: Option<&PlotMsInput<'a>>,
) -> Result<Option<SelectedArrayColumn<'a>>, String> {
    let has_spectrum = match calibration.and_then(|input| input.rows) {
        Some(calibrated) => rows
            .first()
            .and_then(|row| calibrated.get(row))
            .is_some_and(|row| row.weight_spectrum.is_some()),
        None => WeightSpectrumColumn::new(ms.main_table()).is_ok(),
    };
    has_spectrum
        .then(|| {
            SelectedArrayColumn::load_for_plot(
                ms.main_table(),
                "WEIGHT_SPECTRUM",
                rows,
                calibration,
            )
        })
        .transpose()
}

const DEFAULT_PAGE_WINDOW_ROWS: usize = 128;
const TARGET_PAGE_WINDOW_BYTES: usize = 16 * 1024 * 1024;
const MIN_PAGE_WINDOW_ROWS: usize = 32;
const MAX_PAGE_WINDOW_ROWS: usize = 2048;

pub(super) enum CellRef<'a> {
    Borrowed(&'a ArrayValue),
    Cached(std::cell::Ref<'a, ArrayValue>),
}

impl std::ops::Deref for CellRef<'_> {
    type Target = ArrayValue;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(value) => value,
            Self::Cached(value) => value,
        }
    }
}

struct PagedWindow {
    start: usize,
    cells: Vec<Option<ArrayValue>>,
    window_rows: usize,
}

impl Default for PagedWindow {
    fn default() -> Self {
        Self {
            start: 0,
            cells: Vec::new(),
            window_rows: DEFAULT_PAGE_WINDOW_ROWS,
        }
    }
}

pub(super) struct PagedArrayColumn<'a> {
    table: &'a Table,
    column: &'static str,
    row_indices: Vec<usize>,
    window: std::cell::RefCell<PagedWindow>,
    buffer_first_present: std::cell::RefCell<Option<(usize, bool)>>,
}

fn estimate_cell_bytes(value: &ArrayValue) -> usize {
    match value {
        ArrayValue::Bool(values) => values.len(),
        ArrayValue::UInt8(values) => values.len(),
        ArrayValue::UInt16(values) => values.len() * 2,
        ArrayValue::Int16(values) => values.len() * 2,
        ArrayValue::Float32(values) => values.len() * 4,
        ArrayValue::Int32(values) => values.len() * 4,
        ArrayValue::UInt32(values) => values.len() * 4,
        ArrayValue::Float64(values) => values.len() * 8,
        ArrayValue::Complex32(values) => values.len() * 8,
        ArrayValue::Int64(values) => values.len() * 8,
        ArrayValue::Complex64(values) => values.len() * 16,
        ArrayValue::String(values) => values.len() * 24,
    }
}

impl PagedArrayColumn<'_> {
    fn ensure_window(&self, row_slot: usize) -> Result<(), String> {
        {
            let win = self.window.borrow();
            if row_slot >= win.start && row_slot < win.start + win.cells.len() {
                return Ok(());
            }
        }
        if row_slot >= self.row_indices.len() {
            return Ok(());
        }
        let window_rows = self.window.borrow().window_rows;
        let end = (row_slot + window_rows).min(self.row_indices.len());
        let cells = self
            .table
            .column_accessor(self.column)
            .map_err(|error| error.to_string())?
            .array_cells_owned(&self.row_indices[row_slot..end])
            .map_err(|error| error.to_string())?;
        let next_window_rows = cells
            .iter()
            .flatten()
            .next()
            .map_or(window_rows, |sample| {
                let cell_bytes = estimate_cell_bytes(sample).max(1);
                (TARGET_PAGE_WINDOW_BYTES / cell_bytes)
                    .clamp(MIN_PAGE_WINDOW_ROWS, MAX_PAGE_WINDOW_ROWS)
            });
        *self.window.borrow_mut() = PagedWindow {
            start: row_slot,
            cells,
            window_rows: next_window_rows,
        };
        Ok(())
    }

    fn try_find(&self, row_slot: usize) -> Result<Option<CellRef<'_>>, String> {
        self.ensure_window(row_slot)?;
        let win = self.window.borrow();
        let Some(offset) = row_slot
            .checked_sub(win.start)
            .filter(|&index| index < win.cells.len())
        else {
            return Ok(None);
        };
        if win.cells[offset].is_none() {
            return Ok(None);
        }
        Ok(Some(CellRef::Cached(std::cell::Ref::map(win, |w| {
            w.cells[offset].as_ref().expect("checked defined cell")
        }))))
    }

    fn has_row_without_evicting(&self, row_slot: usize) -> Result<bool, String> {
        if let Some(&(cached_slot, present)) = self.buffer_first_present.borrow().as_ref()
            && cached_slot == row_slot
        {
            return Ok(present);
        }
        if row_slot >= self.row_indices.len() {
            return Ok(false);
        }
        let present = {
            let win = self.window.borrow();
            row_slot
                .checked_sub(win.start)
                .filter(|&index| index < win.cells.len())
                .map(|offset| win.cells[offset].is_some())
        };
        let present = match present {
            Some(found) => found,
            None => self
                .table
                .column_accessor(self.column)
                .map_err(|error| error.to_string())?
                .array_cells_owned(&[self.row_indices[row_slot]])
                .map_err(|error| error.to_string())?
                .first()
                .is_some_and(Option::is_some),
        };
        *self.buffer_first_present.borrow_mut() = Some((row_slot, present));
        Ok(present)
    }
}

pub(super) enum SelectedArrayValues<'a> {
    Paged(PagedArrayColumn<'a>),
    Projected(Vec<Option<&'a ArrayValue>>),
    DefaultModel(Vec<Arc<ArrayValue>>),
}

pub(super) struct SelectedArrayColumn<'a> {
    pub(super) column: &'static str,
    pub(super) values: SelectedArrayValues<'a>,
}

impl<'a> SelectedArrayColumn<'a> {
    pub(super) fn load(
        table: &'a Table,
        column: &'static str,
        row_indices: &[usize],
    ) -> Result<Self, String> {
        let _ = table
            .column_accessor(column)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            column,
            values: SelectedArrayValues::Paged(PagedArrayColumn {
                table,
                column,
                row_indices: row_indices.to_vec(),
                window: std::cell::RefCell::new(PagedWindow::default()),
                buffer_first_present: std::cell::RefCell::new(None),
            }),
        })
    }

    pub(super) fn load_for_plot(
        table: &'a Table,
        column: &'static str,
        rows: &[usize],
        calibration: Option<&PlotMsInput<'a>>,
    ) -> Result<Self, String> {
        if column == "MODEL_DATA"
            && let Some(models) = calibration.and_then(|input| input.models)
        {
            return Ok(Self {
                column,
                values: SelectedArrayValues::Projected(
                    rows.iter().map(|row| models.get(row)).collect(),
                ),
            });
        }
        let cell: fn(&PlotMsCalibratedRow) -> Option<&ArrayValue> = match column {
            "CORRECTED_DATA" => |row| Some(&row.corrected_data),
            "FLAG" => |row| Some(&row.flags),
            "WEIGHT" => |row| Some(&row.weight),
            "WEIGHT_SPECTRUM" => |row| row.weight_spectrum.as_ref(),
            _ => return Self::load(table, column, rows),
        };
        let Some(calibrated) = calibration.and_then(|input| input.rows) else {
            return Self::load(table, column, rows);
        };
        let values = rows
            .iter()
            .map(|row| calibrated.get(row).and_then(cell))
            .collect();
        Ok(Self {
            column,
            values: SelectedArrayValues::Projected(values),
        })
    }

    pub(super) fn try_find(&self, row_slot: usize) -> Result<Option<CellRef<'_>>, String> {
        match &self.values {
            SelectedArrayValues::Paged(paged) => paged.try_find(row_slot),
            SelectedArrayValues::Projected(values) => Ok(values
                .get(row_slot)
                .copied()
                .flatten()
                .map(CellRef::Borrowed)),
            SelectedArrayValues::DefaultModel(values) => {
                Ok(values.get(row_slot).map(|v| CellRef::Borrowed(v.as_ref())))
            }
        }
    }

    pub(super) fn find(&self, row_slot: usize) -> Option<CellRef<'_>> {
        self.try_find(row_slot).ok().flatten()
    }

    pub(super) fn get(&self, row_slot: usize) -> Result<CellRef<'_>, String> {
        self.try_find(row_slot)?.ok_or_else(|| {
            format!(
                "msexplore requires {} data for selected row slot {row_slot}",
                self.column
            )
        })
    }

    pub(super) fn spectrum_in_buffer(
        &self,
        row_slot: usize,
        buffer_first: Option<usize>,
    ) -> Result<Option<CellRef<'_>>, String> {
        match buffer_first {
            Some(first) => {
                let present = match &self.values {
                    SelectedArrayValues::Paged(paged) => paged.has_row_without_evicting(first)?,
                    _ => self.try_find(first)?.is_some(),
                };
                if present {
                    self.get(row_slot).map(Some)
                } else {
                    Ok(None)
                }
            }
            None => self.try_find(row_slot),
        }
    }

    fn visibility_grid(&self, row_slot: usize) -> Result<ComplexGrid, String> {
        let cell = self.get(row_slot)?;
        if self.column == "FLOAT_DATA" {
            float_visibility_grid(&cell)
        } else {
            complex_grid_from_array(&cell)
        }
    }
}

pub(super) enum PreparedSelectedDataSource<'a> {
    Single(SelectedArrayColumn<'a>),
    Difference {
        left: SelectedArrayColumn<'a>,
        right: SelectedArrayColumn<'a>,
        scalar: bool,
    },
    Ratio {
        numerator: SelectedArrayColumn<'a>,
        denominator: SelectedArrayColumn<'a>,
        scalar: bool,
    },
}

impl<'a> PreparedSelectedDataSource<'a> {
    pub(super) fn new(
        ms: &'a MeasurementSet,
        column: MsDataColumn,
        row_indices: &[usize],
        calibration: Option<&PlotMsInput<'a>>,
    ) -> Result<Self, String> {
        let load = |name| {
            if name == "MODEL_DATA"
                && calibration.is_some_and(|input| input.rows.is_none() && input.models.is_none())
                && ms.main_table().schema().is_some_and(|schema| {
                    schema.column("MODEL_DATA").is_none()
                        && schema.column("FLOAT_DATA").is_none()
                        && (schema.column("DATA").is_some()
                            || schema.column("CORRECTED_DATA").is_some())
                })
            {
                return Ok(SelectedArrayColumn {
                    column: name,
                    values: SelectedArrayValues::DefaultModel(plotms_model::default_cells(
                        ms,
                        row_indices,
                    )?),
                });
            }
            SelectedArrayColumn::load_for_plot(ms.main_table(), name, row_indices, calibration)
        };
        let observed = if calibration.is_some_and(|input| input.prefer_float_data) {
            "FLOAT_DATA"
        } else {
            "DATA"
        };
        match column {
            MsDataColumn::Data => Ok(Self::Single(load(observed)?)),
            MsDataColumn::Float => Ok(Self::Single(load("FLOAT_DATA")?)),
            MsDataColumn::Corrected => Ok(Self::Single(load("CORRECTED_DATA")?)),
            MsDataColumn::Model => Ok(Self::Single(load("MODEL_DATA")?)),
            MsDataColumn::CorrectedMinusModel => Ok(Self::Difference {
                left: load("CORRECTED_DATA")?,
                right: load("MODEL_DATA")?,
                scalar: false,
            }),
            MsDataColumn::CorrectedMinusModelScalar => Ok(Self::Difference {
                left: load("CORRECTED_DATA")?,
                right: load("MODEL_DATA")?,
                scalar: true,
            }),
            MsDataColumn::DataMinusModel => Ok(Self::Difference {
                left: load(observed)?,
                right: load("MODEL_DATA")?,
                scalar: false,
            }),
            MsDataColumn::DataMinusModelScalar => Ok(Self::Difference {
                left: load(observed)?,
                right: load("MODEL_DATA")?,
                scalar: true,
            }),
            MsDataColumn::CorrectedDivModel => Ok(Self::Ratio {
                numerator: load("CORRECTED_DATA")?,
                denominator: load("MODEL_DATA")?,
                scalar: false,
            }),
            MsDataColumn::CorrectedDivModelScalar => Ok(Self::Ratio {
                numerator: load("CORRECTED_DATA")?,
                denominator: load("MODEL_DATA")?,
                scalar: true,
            }),
            MsDataColumn::DataDivModel => Ok(Self::Ratio {
                numerator: load(observed)?,
                denominator: load("MODEL_DATA")?,
                scalar: false,
            }),
            MsDataColumn::DataDivModelScalar => Ok(Self::Ratio {
                numerator: load(observed)?,
                denominator: load("MODEL_DATA")?,
                scalar: true,
            }),
        }
    }

    pub(super) fn row(
        &self,
        row_slot: usize,
        project_plotms_columns: bool,
        project_after_average: bool,
    ) -> Result<ComplexGrid, String> {
        match self {
            Self::Single(column) => column.visibility_grid(row_slot),
            Self::Difference {
                left,
                right,
                scalar,
            } => {
                let left = left.visibility_grid(row_slot)?;
                let right = right.visibility_grid(row_slot)?;
                if *scalar && project_plotms_columns {
                    return left.with_model(right, VisibilityColumnProjection::ScalarResidual);
                }
                if project_plotms_columns && project_after_average {
                    return left.with_model(right, VisibilityColumnProjection::VectorResidual);
                }
                combine_grids(left, right, |left, right| {
                    if *scalar {
                        Complex64::new(left.norm() - right.norm(), 0.0)
                    } else {
                        left - right
                    }
                })
            }
            Self::Ratio {
                numerator,
                denominator,
                scalar,
            } => {
                let numerator = numerator.visibility_grid(row_slot)?;
                let denominator = denominator.visibility_grid(row_slot)?;
                if project_plotms_columns {
                    let projection = if *scalar {
                        VisibilityColumnProjection::ScalarRatio
                    } else {
                        VisibilityColumnProjection::VectorRatio
                    };
                    return numerator.with_model(denominator, projection);
                }
                combine_grids(numerator, denominator, |left, right| {
                    if *scalar {
                        if right.norm() == 0.0 {
                            Complex64::new(f64::NAN, f64::NAN)
                        } else {
                            Complex64::new(left.norm() / right.norm(), 0.0)
                        }
                    } else if right == Complex64::new(0.0, 0.0) {
                        Complex64::new(f64::NAN, f64::NAN)
                    } else {
                        left / right
                    }
                })
            }
        }
    }
}
