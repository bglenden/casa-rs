// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::MeasFrame;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, direction_from_record};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasOffsetDesc, MeasRefDesc, TableMeasDesc};
use casa_tables::{ColumnType, Table};

use crate::{MsError, MsResult};

/// A direction and the optional reference offset preserved by the CASA
/// measure record. The direction components are relative to its reference.
#[derive(Debug, Clone)]
pub struct MetadataDirection {
    /// The direction components and frame.
    pub direction: MDirection,
    /// A stored offset measure, including any offset in its own reference.
    pub offset: Option<Box<MetadataDirection>>,
}

impl MetadataDirection {
    pub(super) fn new(direction: MDirection) -> Self {
        Self {
            direction,
            offset: None,
        }
    }

    /// Apply the stored measure offset in the supplied observation frame.
    ///
    /// # Errors
    /// The offset cannot be converted to the direction's reference.
    pub fn resolve_offset(&self, frame: &MeasFrame) -> MsResult<MDirection> {
        let Some(offset) = &self.offset else {
            return Ok(self.direction.clone());
        };
        let reference = self.direction.refer();
        let offset = offset
            .resolve_offset(frame)?
            .convert_to(reference, frame)?
            .cosines();
        let direction = self.direction.cosines();
        let sum = std::array::from_fn(|axis| direction[axis] + offset[axis]);
        Ok(MDirection::from_cosines(sum, reference))
    }

    fn from_offset_record(record: &RecordValue) -> MsResult<Self> {
        let mut components = record.clone();
        let offset = match components.remove("offset") {
            Some(Value::Record(offset)) => Some(Box::new(Self::from_offset_record(&offset)?)),
            Some(_) => {
                return Err(MsError::InvalidInput(
                    "Direction offset must be a record".into(),
                ));
            }
            None => None,
        };
        let direction = direction_from_record(&components)?;
        Ok(Self { direction, offset })
    }
}

fn reference_value(
    table: &Table,
    column: &str,
    row: usize,
    element: usize,
) -> MsResult<ScalarValue> {
    let missing = || {
        MsError::InvalidInput(format!(
            "Missing measure reference value in {column} row {row}"
        ))
    };
    if table
        .schema()
        .and_then(|schema| schema.column(column))
        .is_some_and(|definition| *definition.column_type() == ColumnType::Scalar)
    {
        return table
            .column_accessor(column)?
            .scalar_cells_owned_for_rows(&[row])?
            .pop()
            .flatten()
            .ok_or_else(missing);
    }
    let value = table.cell_accessor(row, column)?.value()?;
    let scalar = match value {
        Some(Value::Scalar(value)) => Some(value.clone()),
        Some(Value::Array(ArrayValue::String(values))) => {
            values.iter().nth(element).cloned().map(ScalarValue::String)
        }
        Some(Value::Array(ArrayValue::Int32(values))) => {
            values.iter().nth(element).copied().map(ScalarValue::Int32)
        }
        Some(Value::Array(ArrayValue::Int64(values))) => {
            values.iter().nth(element).copied().map(ScalarValue::Int64)
        }
        Some(Value::Array(ArrayValue::UInt32(values))) => {
            values.iter().nth(element).copied().map(ScalarValue::UInt32)
        }
        _ => None,
    };
    scalar.ok_or_else(|| {
        MsError::InvalidInput(format!("Missing measure reference in {column} row {row}"))
    })
}

fn reference_name(
    table: &Table,
    desc: &TableMeasDesc,
    row: usize,
    element: usize,
    default_code: impl FnOnce(i32) -> Option<&'static str>,
) -> MsResult<String> {
    let (column, mapping) = match desc.ref_desc() {
        MeasRefDesc::Fixed { refer } => return Ok(refer.clone()),
        MeasRefDesc::VariableInt {
            ref_column,
            tab_ref_types,
            tab_ref_codes,
        } => (ref_column, Some((tab_ref_types, tab_ref_codes))),
        MeasRefDesc::VariableString { ref_column } => (ref_column, None),
    };
    let value = reference_value(table, column, row, element)?;
    let code = match value {
        ScalarValue::String(refer) if mapping.is_none() => return Ok(refer),
        ScalarValue::Int32(value) => Some(value),
        ScalarValue::Int64(value) => i32::try_from(value).ok(),
        ScalarValue::UInt32(value) => i32::try_from(value).ok(),
        _ => None,
    };
    let refer = code.and_then(|code| match mapping {
        Some((types, codes)) => codes
            .iter()
            .position(|&candidate| candidate == code)
            .and_then(|index| types.get(index).map(String::as_str)),
        None => default_code(code),
    });
    refer.map(String::from).ok_or_else(|| {
        MsError::InvalidInput(format!("Invalid measure reference in {column} row {row}"))
    })
}

pub(super) fn field_epoch_reference(table: &Table, row: usize) -> MsResult<EpochRef> {
    epoch_reference(table, "TIME", row, 0)
}

/// Resolve the epoch reference frame for `column` at `row` and `element`.
pub fn epoch_reference(
    table: &Table,
    column: &str,
    row: usize,
    element: usize,
) -> MsResult<EpochRef> {
    let Some(desc) = TableMeasDesc::reconstruct(table, column) else {
        return Ok(EpochRef::UTC);
    };
    let name = reference_name(table, &desc, row, element, |code| {
        EpochRef::ALL
            .iter()
            .find(|kind| kind.casacore_code() == code)
            .map(|kind| kind.casacore_name())
    })?;
    Ok(name.parse()?)
}

/// Column metadata is shared by the polynomial terms in one direction cell.
/// Resolve references and offsets separately for each requested element.
pub(super) struct DirectionCell<'a> {
    table: &'a Table,
    column: &'a str,
    row: usize,
    values: &'a ndarray::ArrayD<f64>,
    units: [f64; 2],
    desc: Option<TableMeasDesc>,
}

impl<'a> DirectionCell<'a> {
    pub(super) fn new(
        table: &'a Table,
        column: &'a str,
        row: usize,
        values: &'a ArrayValue,
    ) -> MsResult<Self> {
        let ArrayValue::Float64(values) = values else {
            return Err(MsError::InvalidInput(format!(
                "{column} direction values must be double"
            )));
        };
        Ok(Self {
            table,
            column,
            row,
            values,
            units: super::metadata_field::direction_radians(table, column)?,
            desc: TableMeasDesc::reconstruct(table, column),
        })
    }

    pub(super) fn coefficient(&self, element: usize) -> MsResult<MetadataDirection> {
        self.read(element, &mut Vec::new())
    }

    fn stored_angle(&self, element: usize, axis: usize) -> MsResult<f64> {
        match self.values.shape() {
            [2] if element == 0 => self.values.get(ndarray::IxDyn(&[axis])),
            [2, _] => self.values.get(ndarray::IxDyn(&[axis, element])),
            _ => None,
        }
        .copied()
        .ok_or_else(|| {
            MsError::InvalidInput(format!("{} has an invalid direction shape", self.column))
        })
    }

    /// Constant longitude and radians per unit, before direction-cosine conversion.
    pub(super) fn stored_longitude(&self) -> MsResult<(f64, f64)> {
        Ok((self.stored_angle(0, 0)?, self.units[0]))
    }

    fn read(&self, element: usize, visited: &mut Vec<String>) -> MsResult<MetadataDirection> {
        let angles = [
            self.stored_angle(element, 0)? * self.units[0],
            self.stored_angle(element, 1)? * self.units[1],
        ];
        let Some(desc) = &self.desc else {
            return Ok(MetadataDirection::new(MDirection::from_angles(
                angles[0],
                angles[1],
                DirectionRef::J2000,
            )));
        };
        let name = reference_name(self.table, desc, self.row, element, |code| {
            DirectionRef::ALL
                .iter()
                .find(|kind| kind.casacore_code() == code)
                .map(|kind| kind.as_str())
        })?;
        let direction = MDirection::from_angles(angles[0], angles[1], name.parse()?);
        let offset = match desc.offset_desc() {
            Some(MeasOffsetDesc::Fixed { offset }) => {
                Some(MetadataDirection::from_offset_record(offset)?)
            }
            Some(MeasOffsetDesc::Variable { offset_column }) => {
                if visited.contains(offset_column) || offset_column == self.column {
                    return Err(MsError::InvalidInput(
                        "Cyclic direction offset columns".into(),
                    ));
                }
                visited.push(self.column.to_string());
                let values = self.table.cell_accessor(self.row, offset_column)?.array()?;
                // A shared direction can be stored as [2, 1]. Only legacy
                // descriptors without RefOffvarPerArr rely on the cell shape.
                let index = match desc.offset_per_element() {
                    Some(false) => 0,
                    None if values.shape() == [2] => 0,
                    _ => element,
                };
                let offset = DirectionCell::new(self.table, offset_column, self.row, values)?
                    .read(index, visited)?;
                visited.pop();
                Some(offset)
            }
            None => None,
        };
        Ok(MetadataDirection {
            direction,
            offset: offset.map(Box::new),
        })
    }
}
