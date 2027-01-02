// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::MeasFrame;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, direction_from_record};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnType, Table};

use crate::{MsError, MsResult};

const MAX_OFFSET_DEPTH: usize = 16;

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

    fn from_offset_record(record: &RecordValue, depth: usize) -> MsResult<Self> {
        if depth > MAX_OFFSET_DEPTH {
            return Err(MsError::InvalidInput(
                "Direction offsets are too deeply nested".into(),
            ));
        }
        let mut components = record.clone();
        let offset = match components.remove("offset") {
            Some(Value::Record(offset)) => {
                Some(Box::new(Self::from_offset_record(&offset, depth + 1)?))
            }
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

enum ValidatedRefDesc {
    Fixed {
        refer: String,
    },
    VariableInt {
        ref_column: String,
        tab_ref_types: Vec<String>,
        tab_ref_codes: Vec<i32>,
    },
    VariableUnmapped {
        ref_column: String,
    },
}

struct ValidatedMeasDesc {
    ref_desc: ValidatedRefDesc,
    fixed_offset: Option<RecordValue>,
    variable_offset: Option<String>,
    offset_per_element: Option<bool>,
}

impl ValidatedMeasDesc {
    fn has_offset(&self) -> bool {
        self.fixed_offset.is_some() || self.variable_offset.is_some()
    }
}

fn parse_tab_ref_codes(column: &str, value: &Value) -> MsResult<Vec<i32>> {
    match value {
        Value::Array(ArrayValue::Int32(codes)) if codes.ndim() == 1 => {
            Ok(codes.iter().copied().collect())
        }
        Value::Array(ArrayValue::UInt32(codes)) if codes.ndim() == 1 => codes
            .iter()
            .map(|&code| {
                i32::try_from(code).map_err(|_| {
                    MsError::InvalidInput(format!(
                        "{column} MEASINFO.TabRefCodes value {code} out of Int32 range"
                    ))
                })
            })
            .collect(),
        Value::Array(ArrayValue::Int64(codes)) if codes.ndim() == 1 => codes
            .iter()
            .map(|&code| {
                i32::try_from(code).map_err(|_| {
                    MsError::InvalidInput(format!(
                        "{column} MEASINFO.TabRefCodes value {code} out of Int32 range"
                    ))
                })
            })
            .collect(),
        _ => Err(MsError::InvalidInput(format!(
            "{column} MEASINFO.TabRefCodes must be a 1-D integer array"
        ))),
    }
}

fn parse_ref_desc(column: &str, measinfo: &RecordValue) -> MsResult<ValidatedRefDesc> {
    if let Some(var_ref) = measinfo.get("VarRefCol") {
        let Value::Scalar(ScalarValue::String(ref_column)) = var_ref else {
            return Err(MsError::InvalidInput(format!(
                "{column} MEASINFO.VarRefCol must be a string"
            )));
        };
        if ref_column.is_empty() {
            return Err(MsError::InvalidInput(format!(
                "{column} MEASINFO.VarRefCol must be nonempty"
            )));
        }
        return match (measinfo.get("TabRefTypes"), measinfo.get("TabRefCodes")) {
            (None, None) => Ok(ValidatedRefDesc::VariableUnmapped {
                ref_column: ref_column.clone(),
            }),
            (Some(types_val), Some(codes_val)) => {
                let Value::Array(ArrayValue::String(types)) = types_val else {
                    return Err(MsError::InvalidInput(format!(
                        "{column} MEASINFO.TabRefTypes must be a 1-D string array"
                    )));
                };
                if types.ndim() != 1 {
                    return Err(MsError::InvalidInput(format!(
                        "{column} MEASINFO.TabRefTypes must be a 1-D string array"
                    )));
                }
                let tab_ref_types: Vec<String> = types.iter().cloned().collect();
                let tab_ref_codes = parse_tab_ref_codes(column, codes_val)?;
                if tab_ref_types.len() != tab_ref_codes.len() {
                    return Err(MsError::InvalidInput(format!(
                        "{column} MEASINFO TabRefTypes ({}) and TabRefCodes ({}) length mismatch",
                        tab_ref_types.len(),
                        tab_ref_codes.len()
                    )));
                }
                Ok(ValidatedRefDesc::VariableInt {
                    ref_column: ref_column.clone(),
                    tab_ref_types,
                    tab_ref_codes,
                })
            }
            _ => Err(MsError::InvalidInput(format!(
                "{column} MEASINFO must provide both TabRefTypes and TabRefCodes together"
            ))),
        };
    }

    match measinfo.get("Ref") {
        Some(Value::Scalar(ScalarValue::String(refer))) => Ok(ValidatedRefDesc::Fixed {
            refer: refer.clone(),
        }),
        Some(_) => Err(MsError::InvalidInput(format!(
            "{column} MEASINFO.Ref must be a string"
        ))),
        None => Err(MsError::InvalidInput(format!(
            "{column} MEASINFO missing Ref and VarRefCol"
        ))),
    }
}

fn parse_measinfo(
    table: &Table,
    column: &str,
    expected_type: &str,
) -> MsResult<Option<ValidatedMeasDesc>> {
    let Some(raw) = table
        .column_keywords(column)
        .and_then(|kw| kw.get("MEASINFO"))
    else {
        return Ok(None);
    };
    let Value::Record(measinfo) = raw else {
        return Err(MsError::InvalidInput(format!(
            "{column} MEASINFO must be a record"
        )));
    };
    let Some(Value::Scalar(ScalarValue::String(measure_type))) = measinfo.get("type") else {
        return Err(MsError::InvalidInput(format!(
            "{column} MEASINFO missing string type"
        )));
    };
    if !measure_type.eq_ignore_ascii_case(expected_type) {
        return Err(MsError::InvalidInput(format!(
            "{column} MEASINFO has type '{measure_type}', expected '{expected_type}'"
        )));
    }
    let ref_desc = parse_ref_desc(column, measinfo)?;
    let fixed_offset = match measinfo.get("RefOffMsr") {
        None => None,
        Some(Value::Record(offset)) => Some(offset.clone()),
        Some(_) => {
            return Err(MsError::InvalidInput(format!(
                "{column} MEASINFO.RefOffMsr must be a record"
            )));
        }
    };
    let offset_per_element = match measinfo.get("RefOffvarPerArr") {
        None => None,
        Some(Value::Scalar(ScalarValue::Bool(value))) => Some(*value),
        Some(_) => {
            return Err(MsError::InvalidInput(format!(
                "{column} MEASINFO.RefOffvarPerArr must be a bool"
            )));
        }
    };
    let variable_offset = match measinfo.get("RefOffCol") {
        None => None,
        Some(Value::Scalar(ScalarValue::String(col))) if !col.is_empty() => Some(col.clone()),
        Some(_) => {
            return Err(MsError::InvalidInput(format!(
                "{column} MEASINFO.RefOffCol must be a nonempty string"
            )));
        }
    };
    Ok(Some(ValidatedMeasDesc {
        ref_desc,
        fixed_offset,
        variable_offset,
        offset_per_element,
    }))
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
        Some(Value::Array(ArrayValue::String(values))) if values.ndim() == 1 => {
            values.iter().nth(element).cloned().map(ScalarValue::String)
        }
        Some(Value::Array(ArrayValue::Int32(values))) if values.ndim() == 1 => {
            values.iter().nth(element).copied().map(ScalarValue::Int32)
        }
        Some(Value::Array(ArrayValue::Int64(values))) if values.ndim() == 1 => {
            values.iter().nth(element).copied().map(ScalarValue::Int64)
        }
        Some(Value::Array(ArrayValue::UInt32(values))) if values.ndim() == 1 => {
            values.iter().nth(element).copied().map(ScalarValue::UInt32)
        }
        Some(Value::Array(_)) => {
            return Err(MsError::InvalidInput(format!(
                "Measure reference array in {column} row {row} must be 1-D string or integer"
            )));
        }
        _ => None,
    };
    scalar.ok_or_else(|| {
        MsError::InvalidInput(format!("Missing measure reference in {column} row {row}"))
    })
}

fn reference_name(
    table: &Table,
    desc: &ValidatedMeasDesc,
    row: usize,
    element: usize,
    default_code: impl FnOnce(i32) -> Option<&'static str>,
) -> MsResult<String> {
    let (column, mapping) = match &desc.ref_desc {
        ValidatedRefDesc::Fixed { refer } => return Ok(refer.clone()),
        ValidatedRefDesc::VariableInt {
            ref_column,
            tab_ref_types,
            tab_ref_codes,
        } => (ref_column.as_str(), Some((tab_ref_types, tab_ref_codes))),
        ValidatedRefDesc::VariableUnmapped { ref_column } => (ref_column.as_str(), None),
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
///
/// # Errors
/// Returns an error if `MEASINFO` is malformed, has a non-epoch type, carries an
/// unsupported epoch reference offset, or resolves to an invalid epoch frame.
pub fn epoch_reference(
    table: &Table,
    column: &str,
    row: usize,
    element: usize,
) -> MsResult<EpochRef> {
    let Some(desc) = parse_measinfo(table, column, "epoch")? else {
        return Ok(EpochRef::UTC);
    };
    if desc.has_offset() {
        return Err(MsError::InvalidInput(format!(
            "{column} epoch reference offsets are unsupported"
        )));
    }
    let name = reference_name(table, &desc, row, element, |code| {
        EpochRef::ALL
            .iter()
            .find(|kind| kind.casacore_code() == code)
            .map(|kind| kind.casacore_name())
    })?;
    Ok(name.parse()?)
}

pub(super) fn direction_reference_without_offset(
    table: &Table,
    column: &str,
    row: usize,
    element: usize,
) -> MsResult<DirectionRef> {
    let Some(desc) = parse_measinfo(table, column, "direction")? else {
        return Ok(DirectionRef::J2000);
    };
    if desc.has_offset() {
        return Err(MsError::InvalidInput(format!(
            "{column} direction reference offsets are unsupported in this operation"
        )));
    }
    let name = reference_name(table, &desc, row, element, |code| {
        DirectionRef::ALL
            .iter()
            .find(|kind| kind.casacore_code() == code)
            .map(|kind| kind.as_str())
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
    desc: Option<ValidatedMeasDesc>,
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
            units: super::metadata_field::direction_radians_for_row(table, column, row)?,
            desc: parse_measinfo(table, column, "direction")?,
        })
    }

    pub(super) fn check_polynomial_len(&self, order: usize) -> MsResult<()> {
        let required = order.checked_add(1).ok_or_else(|| {
            MsError::InvalidInput(format!("{} polynomial order overflow", self.column))
        })?;
        match self.values.shape() {
            [2, cols] if *cols >= required => Ok(()),
            _ => Err(MsError::InvalidInput(format!(
                "{} has an invalid direction polynomial shape",
                self.column
            ))),
        }
    }

    pub(super) fn coefficient(&self, element: usize) -> MsResult<MetadataDirection> {
        self.read(element, &mut Vec::new(), 0)
    }

    fn stored_angle(&self, element: usize, axis: usize) -> MsResult<f64> {
        let value = match self.values.shape() {
            [2] if element == 0 => self.values.get(ndarray::IxDyn(&[axis])),
            [2, _] => self.values.get(ndarray::IxDyn(&[axis, element])),
            _ => None,
        }
        .copied()
        .ok_or_else(|| {
            MsError::InvalidInput(format!("{} has an invalid direction shape", self.column))
        })?;
        if !value.is_finite() {
            return Err(MsError::InvalidInput(format!(
                "{} direction contains a nonfinite value",
                self.column
            )));
        }
        Ok(value)
    }

    /// Constant longitude and radians per unit, before direction-cosine conversion.
    pub(super) fn stored_longitude(&self) -> MsResult<(f64, f64)> {
        Ok((self.stored_angle(0, 0)?, self.units[0]))
    }

    fn read(
        &self,
        element: usize,
        visited: &mut Vec<String>,
        depth: usize,
    ) -> MsResult<MetadataDirection> {
        if depth > MAX_OFFSET_DEPTH {
            return Err(MsError::InvalidInput(
                "Direction offsets are too deeply nested".into(),
            ));
        }
        let angles = [
            self.stored_angle(element, 0)? * self.units[0],
            self.stored_angle(element, 1)? * self.units[1],
        ];
        if !angles[0].is_finite() || !angles[1].is_finite() {
            return Err(MsError::InvalidInput(format!(
                "{} scaled direction angle is nonfinite",
                self.column
            )));
        }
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
        let offset = self.read_offset(desc, element, visited, depth)?;
        Ok(MetadataDirection {
            direction,
            offset: offset.map(Box::new),
        })
    }

    fn read_offset(
        &self,
        desc: &ValidatedMeasDesc,
        element: usize,
        visited: &mut Vec<String>,
        depth: usize,
    ) -> MsResult<Option<MetadataDirection>> {
        // Casacore TableMeasOffsetDesc gives RefOffCol precedence over
        // RefOffMsr while still validating RefOffMsr when both are present.
        if let Some(offset_column) = &desc.variable_offset {
            if let Some(fixed) = &desc.fixed_offset {
                let _ = MetadataDirection::from_offset_record(fixed, depth + 1)?;
            }
            if visited.contains(offset_column) || offset_column == self.column {
                return Err(MsError::InvalidInput(
                    "Cyclic direction offset columns".into(),
                ));
            }
            visited.push(self.column.to_string());
            let values = self.table.cell_accessor(self.row, offset_column)?.array()?;
            // A shared direction can be stored as [2, 1]. Only legacy
            // descriptors without RefOffvarPerArr rely on the cell shape.
            let index = match desc.offset_per_element {
                Some(false) => 0,
                None if values.shape() == [2] => 0,
                _ => element,
            };
            let result = DirectionCell::new(self.table, offset_column, self.row, values)?.read(
                index,
                visited,
                depth + 1,
            );
            visited.pop();
            return result.map(Some);
        }
        desc.fixed_offset
            .as_ref()
            .map(|offset| MetadataDirection::from_offset_record(offset, depth + 1))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::ArrayD;

    fn direction_record(lon: f64, lat: f64) -> RecordValue {
        let mut m0 = RecordValue::default();
        m0.upsert("value", Value::Scalar(ScalarValue::Float64(lon)));
        m0.upsert("unit", Value::Scalar(ScalarValue::String("rad".into())));
        let mut m1 = RecordValue::default();
        m1.upsert("value", Value::Scalar(ScalarValue::Float64(lat)));
        m1.upsert("unit", Value::Scalar(ScalarValue::String("rad".into())));
        let mut rec = RecordValue::default();
        rec.upsert(
            "type",
            Value::Scalar(ScalarValue::String("direction".into())),
        );
        rec.upsert("refer", Value::Scalar(ScalarValue::String("J2000".into())));
        rec.upsert("m0", Value::Record(m0));
        rec.upsert("m1", Value::Record(m1));
        rec
    }

    fn set_measinfo(table: &mut Table, col: &str, value: Value) {
        let mut kw = table.column_keywords(col).cloned().unwrap_or_default();
        kw.upsert("MEASINFO", value);
        table.set_column_keywords(col, kw);
    }

    #[test]
    fn epoch_reference_rejects_malformed_measinfo_wrong_type_and_offsets() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::array_variable("TIME_REF", PrimitiveType::Int32, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(4.8e9))),
                RecordField::new(
                    "TIME_REF",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![1, 1], vec![0]).unwrap(),
                    )),
                ),
            ]))
            .unwrap();

        set_measinfo(&mut table, "TIME", Value::Scalar(ScalarValue::Int32(7)));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());

        let mut wrong_type = RecordValue::default();
        wrong_type.upsert(
            "type",
            Value::Scalar(ScalarValue::String("direction".into())),
        );
        wrong_type.upsert("Ref", Value::Scalar(ScalarValue::String("UTC".into())));
        set_measinfo(&mut table, "TIME", Value::Record(wrong_type));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());

        let mut half_map = RecordValue::default();
        half_map.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
        half_map.upsert(
            "VarRefCol",
            Value::Scalar(ScalarValue::String("TIME_REF".into())),
        );
        half_map.upsert(
            "TabRefTypes",
            Value::Array(ArrayValue::from_string_vec(vec!["UTC".into()])),
        );
        set_measinfo(&mut table, "TIME", Value::Record(half_map));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());

        let mut multid_ref = RecordValue::default();
        multid_ref.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
        multid_ref.upsert(
            "VarRefCol",
            Value::Scalar(ScalarValue::String("TIME_REF".into())),
        );
        set_measinfo(&mut table, "TIME", Value::Record(multid_ref));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());

        let mut overflow_code = RecordValue::default();
        overflow_code.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
        overflow_code.upsert(
            "VarRefCol",
            Value::Scalar(ScalarValue::String("TIME_REF".into())),
        );
        overflow_code.upsert(
            "TabRefTypes",
            Value::Array(ArrayValue::from_string_vec(vec!["UTC".into()])),
        );
        overflow_code.upsert(
            "TabRefCodes",
            Value::Array(ArrayValue::UInt32(
                ArrayD::from_shape_vec(vec![1], vec![u32::MAX]).unwrap(),
            )),
        );
        set_measinfo(&mut table, "TIME", Value::Record(overflow_code));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());

        let mut with_offset = RecordValue::default();
        with_offset.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
        with_offset.upsert("Ref", Value::Scalar(ScalarValue::String("UTC".into())));
        with_offset.upsert(
            "RefOffCol",
            Value::Scalar(ScalarValue::String("TIME".into())),
        );
        set_measinfo(&mut table, "TIME", Value::Record(with_offset));
        assert!(epoch_reference(&table, "TIME", 0, 0).is_err());
    }

    #[test]
    fn direction_cell_enforces_offset_precedence_depth_and_variable_units() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("DIR", PrimitiveType::Float64, Some(2)),
            ColumnSchema::array_variable("OFF_DIR", PrimitiveType::Float64, Some(2)),
            ColumnSchema::scalar("DIR_UNITS", PrimitiveType::String),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![2, 1], vec![90.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "DIR_UNITS",
                    Value::Scalar(ScalarValue::String("deg".into())),
                ),
                RecordField::new(
                    "OFF_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![2, 1], vec![0.25, 0.1]).unwrap(),
                    )),
                ),
            ]))
            .unwrap();

        let mut kw = RecordValue::default();
        kw.upsert(
            "VariableUnits",
            Value::Scalar(ScalarValue::String("DIR_UNITS".into())),
        );
        let mut info = RecordValue::default();
        info.upsert(
            "type",
            Value::Scalar(ScalarValue::String("direction".into())),
        );
        info.upsert("Ref", Value::Scalar(ScalarValue::String("J2000".into())));
        info.upsert(
            "RefOffCol",
            Value::Scalar(ScalarValue::String("OFF_DIR".into())),
        );
        info.upsert("RefOffMsr", Value::Record(direction_record(0.5, 0.5)));
        kw.upsert("MEASINFO", Value::Record(info));
        table.set_column_keywords("DIR", kw);

        let values = table.cell_accessor(0, "DIR").unwrap().array().unwrap();
        let cell = DirectionCell::new(&table, "DIR", 0, values).unwrap();
        let read = cell.coefficient(0).unwrap();
        let (lon, _) = read.direction.as_angles();
        assert!((lon - std::f64::consts::FRAC_PI_2).abs() < 1e-12);
        let (off_lon, _) = read.offset.unwrap().direction.as_angles();
        assert!((off_lon - 0.25).abs() < 1e-12);

        // Invalid RefOffMsr is rejected even when RefOffCol takes precedence.
        let mut bad_info = RecordValue::default();
        bad_info.upsert(
            "type",
            Value::Scalar(ScalarValue::String("direction".into())),
        );
        bad_info.upsert("Ref", Value::Scalar(ScalarValue::String("J2000".into())));
        bad_info.upsert(
            "RefOffCol",
            Value::Scalar(ScalarValue::String("OFF_DIR".into())),
        );
        bad_info.upsert("RefOffMsr", Value::Record(RecordValue::default()));
        set_measinfo(&mut table, "DIR", Value::Record(bad_info));
        let values = table.cell_accessor(0, "DIR").unwrap().array().unwrap();
        assert!(
            DirectionCell::new(&table, "DIR", 0, values)
                .unwrap()
                .coefficient(0)
                .is_err()
        );

        // Exceeding MAX_OFFSET_DEPTH in nested RefOffMsr is rejected.
        let mut nested = direction_record(0.1, 0.0);
        for _ in 0..=MAX_OFFSET_DEPTH {
            let mut outer = direction_record(0.1, 0.0);
            outer.upsert("offset", Value::Record(nested));
            nested = outer;
        }
        assert!(MetadataDirection::from_offset_record(&nested, 0).is_err());
    }
}
