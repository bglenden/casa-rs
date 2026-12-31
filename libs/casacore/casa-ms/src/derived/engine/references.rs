// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Return the stored FIELD phase-direction measure without changing its frame.
///
/// Storage-owned spectral-range evaluation needs the original measure reference
/// because CASA applies dynamic references such as ITRF at every selected row
/// epoch instead of freezing them at the FIELD reference epoch.
pub fn raw_field_phase_direction(ms: &MeasurementSet, field_id: usize) -> MsResult<MDirection> {
    let field = ms.field()?;
    let raw = field.phase_dir(field_id)?;
    let (longitude, latitude) = phase_dir_constant(raw, "PHASE_DIR")?;
    let reference = resolve_direction_reference(field.table(), "FIELD", "PHASE_DIR", field_id)?;
    Ok(MDirection::from_angles(longitude, latitude, reference))
}

/// Return the stored FIELD reference direction in its original measure frame.
pub fn raw_field_reference_direction(ms: &MeasurementSet, field_id: usize) -> MsResult<MDirection> {
    let field = ms.field()?;
    let (longitude, latitude) =
        phase_dir_constant(field.reference_dir(field_id)?, "REFERENCE_DIR")?;
    let reference = resolve_direction_reference(field.table(), "FIELD", "REFERENCE_DIR", field_id)?;
    Ok(MDirection::from_angles(longitude, latitude, reference))
}

pub(super) enum BorrowedMeasureReference<'a> {
    Fixed(&'a str),
    VariableInt {
        ref_column: &'a str,
        tab_ref_types: &'a ArrayD<String>,
        tab_ref_codes: BorrowedReferenceCodes<'a>,
    },
    VariableString {
        ref_column: &'a str,
    },
}

#[derive(Clone, Copy)]
pub(super) enum BorrowedReferenceCodes<'a> {
    Int32(&'a ArrayD<i32>),
    UInt32(&'a ArrayD<u32>),
    Int64(&'a ArrayD<i64>),
}

impl BorrowedReferenceCodes<'_> {
    fn position(self, code: i32) -> Option<usize> {
        match self {
            Self::Int32(values) => values.iter().position(|candidate| *candidate == code),
            Self::UInt32(values) => values
                .iter()
                .position(|candidate| i32::try_from(*candidate).ok() == Some(code)),
            Self::Int64(values) => values
                .iter()
                .position(|candidate| i32::try_from(*candidate).ok() == Some(code)),
        }
    }
}

pub(super) fn borrowed_measure_reference<'a>(
    table: &'a Table,
    column: &str,
) -> Option<BorrowedMeasureReference<'a>> {
    let Value::Record(measinfo) = table.column_keywords(column)?.get("MEASINFO")? else {
        return None;
    };
    let Value::Scalar(ScalarValue::String(measure_type)) = measinfo.get("type")? else {
        return None;
    };
    if ![
        "epoch",
        "direction",
        "position",
        "frequency",
        "doppler",
        "radialvelocity",
        "uvw",
        "baseline",
    ]
    .iter()
    .any(|candidate| measure_type.eq_ignore_ascii_case(candidate))
    {
        return None;
    }

    if let Some(Value::Scalar(ScalarValue::String(ref_column))) = measinfo.get("VarRefCol") {
        let tab_ref_types = match measinfo.get("TabRefTypes") {
            Some(Value::Array(ArrayValue::String(values))) => Some(values),
            _ => None,
        };
        let tab_ref_codes = match measinfo.get("TabRefCodes") {
            Some(Value::Array(ArrayValue::Int32(values))) => {
                Some(BorrowedReferenceCodes::Int32(values))
            }
            Some(Value::Array(ArrayValue::UInt32(values))) => {
                Some(BorrowedReferenceCodes::UInt32(values))
            }
            Some(Value::Array(ArrayValue::Int64(values))) => {
                Some(BorrowedReferenceCodes::Int64(values))
            }
            _ => None,
        };
        return match (tab_ref_types, tab_ref_codes) {
            (Some(tab_ref_types), Some(tab_ref_codes)) => {
                Some(BorrowedMeasureReference::VariableInt {
                    ref_column,
                    tab_ref_types,
                    tab_ref_codes,
                })
            }
            _ => Some(BorrowedMeasureReference::VariableString { ref_column }),
        };
    }
    match measinfo.get("Ref") {
        Some(Value::Scalar(ScalarValue::String(refer))) => {
            Some(BorrowedMeasureReference::Fixed(refer))
        }
        _ => None,
    }
}

pub(super) fn detect_time_reference(ms: &MeasurementSet) -> EpochRef {
    detect_epoch_reference(ms.main_table(), "TIME", EpochRef::UTC)
}

/// Detect the fixed epoch reference frame from a table column's measure metadata.
///
/// Columns with variable per-row epoch references or missing metadata return `default`.
pub fn detect_epoch_reference(table: &Table, column: &str, default: EpochRef) -> EpochRef {
    let Some(reference) = borrowed_measure_reference(table, column) else {
        return default;
    };
    match reference {
        BorrowedMeasureReference::Fixed(refer) => refer.parse::<EpochRef>().unwrap_or(default),
        BorrowedMeasureReference::VariableInt { .. }
        | BorrowedMeasureReference::VariableString { .. } => default,
    }
}

pub(super) fn phase_dir_constant(dir: &ArrayValue, column: &str) -> MsResult<(f64, f64)> {
    match dir {
        ArrayValue::Float64(arr) => {
            let shape = arr.shape();
            if shape.len() != 2 || shape[0] != 2 || shape[1] == 0 {
                return Err(MsError::ColumnTypeMismatch {
                    column: column.to_string(),
                    table: "FIELD".to_string(),
                    expected: "Float64 array shaped [2, nPoly+1]".to_string(),
                    found: format!("Float64 array with shape {shape:?}"),
                });
            }
            Ok((arr[[0, 0]], arr[[1, 0]]))
        }
        other => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: "FIELD".to_string(),
            expected: "Float64 array shaped [2, nPoly+1]".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

pub(super) fn selected_scalar_value(
    table: &Table,
    row: usize,
    column: &str,
) -> MsResult<ScalarValue> {
    table
        .column_accessor(column)?
        .scalar_cells_owned_for_rows(&[row])?
        .pop()
        .flatten()
        .ok_or_else(|| {
            MsError::InvalidInput(format!(
                "required selected metadata {column} row {row} is undefined"
            ))
        })
}

fn resolve_direction_reference_with(
    table: &Table,
    table_name: &str,
    column: &str,
    row: usize,
    read_scalar: impl FnOnce(&Table, usize, &str) -> MsResult<ScalarValue>,
) -> MsResult<DirectionRef> {
    let Some(description) = borrowed_measure_reference(table, column) else {
        return Ok(DirectionRef::J2000);
    };
    let reference = match description {
        BorrowedMeasureReference::Fixed(refer) => Cow::Borrowed(refer),
        BorrowedMeasureReference::VariableInt {
            ref_column,
            tab_ref_types,
            tab_ref_codes,
        } => {
            let code = match read_scalar(table, row, ref_column)? {
                ScalarValue::Int32(value) => value,
                ScalarValue::Int64(value) => {
                    i32::try_from(value).map_err(|_| MsError::ColumnTypeMismatch {
                        column: ref_column.to_string(),
                        table: table_name.to_string(),
                        expected: "an integer direction reference in the Int32 domain".to_string(),
                        found: value.to_string(),
                    })?
                }
                ScalarValue::UInt32(value) => {
                    i32::try_from(value).map_err(|_| MsError::ColumnTypeMismatch {
                        column: ref_column.to_string(),
                        table: table_name.to_string(),
                        expected: "an integer direction reference in the Int32 domain".to_string(),
                        found: value.to_string(),
                    })?
                }
                other => {
                    return Err(MsError::ColumnTypeMismatch {
                        column: ref_column.to_string(),
                        table: table_name.to_string(),
                        expected: "Int scalar".to_string(),
                        found: format!("{other:?}"),
                    });
                }
            };
            let Some(index) = tab_ref_codes.position(code) else {
                return Err(MsError::InvalidMeasureCode {
                    table: table_name.to_string(),
                    column: ref_column.to_string(),
                    code,
                });
            };
            tab_ref_types
                .iter()
                .nth(index)
                .map(|reference| Cow::Borrowed(reference.as_str()))
                .ok_or_else(|| MsError::ColumnTypeMismatch {
                    column: column.to_string(),
                    table: table_name.to_string(),
                    expected: "TabRefTypes index in bounds".to_string(),
                    found: format!("missing entry for TabRefCodes[{index}]"),
                })?
        }
        BorrowedMeasureReference::VariableString { ref_column } => {
            match read_scalar(table, row, ref_column)? {
                ScalarValue::String(value) => Cow::Owned(value),
                other => {
                    return Err(MsError::ColumnTypeMismatch {
                        column: ref_column.to_string(),
                        table: table_name.to_string(),
                        expected: "String scalar".to_string(),
                        found: format!("{other:?}"),
                    });
                }
            }
        }
    };
    reference
        .parse::<DirectionRef>()
        .map_err(|_| MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: table_name.to_string(),
            expected: "a supported direction reference".to_string(),
            found: reference.into_owned(),
        })
}

/// Resolve the direction reference frame for a selected row without reading all rows.
pub fn resolve_direction_reference_selected(
    table: &Table,
    table_name: &str,
    column: &str,
    row: usize,
) -> MsResult<DirectionRef> {
    resolve_direction_reference_with(table, table_name, column, row, selected_scalar_value)
}

/// Resolve the direction reference frame for one row of a table direction or UVW column.
pub fn resolve_direction_reference(
    table: &Table,
    table_name: &str,
    column: &str,
    row: usize,
) -> MsResult<DirectionRef> {
    resolve_direction_reference_with(table, table_name, column, row, |tab, r, col| {
        Ok(tab.cell_accessor(r, col)?.scalar()?.clone())
    })
}

pub(super) fn resolve_observatory_position(
    ms: &MeasurementSet,
    antenna_positions: &[MPosition],
    measures: &dyn MeasuresProvider,
) -> MPosition {
    let telescope = ms.observation().ok().and_then(|observation| {
        (0..observation.row_count()).find_map(|row| observation.string(row, "TELESCOPE_NAME").ok())
    });
    MPosition::casa_array_reference(telescope.as_deref(), antenna_positions.first(), measures)
}

pub(super) fn resolve_field_phase_direction_j2000_with_observatory(
    dir: MDirection,
    field: &crate::subtables::MsField<'_>,
    field_id: usize,
    epoch_ref: EpochRef,
    observatory_position: &MPosition,
    measures: Arc<dyn MeasuresProvider>,
) -> MsResult<MDirection> {
    if dir.refer() == DirectionRef::J2000 || dir.refer() == DirectionRef::COMET {
        return Ok(dir);
    }
    let field_time_s = field.time(field_id)?;
    if dir.refer().casacore_code() >= 32 {
        if !field_time_s.is_finite() {
            return Ok(dir);
        }
        let frame = MeasFrame::new()
            .with_epoch(MEpoch::from_mjd_seconds(field_time_s, epoch_ref))
            .with_position(observatory_position.clone())
            .with_measures(measures);
        return Ok(dir.convert_to(DirectionRef::J2000, &frame).unwrap_or(dir));
    }
    ensure_finite_time(field_time_s)?;
    let epoch = MEpoch::from_mjd_seconds(field_time_s, epoch_ref);
    let frame = MeasFrame::new()
        .with_epoch(epoch)
        .with_position(observatory_position.clone())
        .with_measures(measures);
    Ok(dir.convert_to(DirectionRef::J2000, &frame)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::IxDyn;

    fn make_table_with_measinfo(
        col_name: &str,
        measure_type: &str,
        ref_fields: Vec<RecordField>,
    ) -> Table {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            col_name,
            PrimitiveType::Float64,
            vec![3],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let mut meas_fields = vec![RecordField::new(
            "type",
            Value::Scalar(ScalarValue::String(measure_type.to_string())),
        )];
        meas_fields.extend(ref_fields);
        let keywords = RecordValue::new(vec![RecordField::new(
            "MEASINFO",
            Value::Record(RecordValue::new(meas_fields)),
        )]);
        table.set_column_keywords(col_name, keywords);
        table
    }

    #[test]
    fn resolve_direction_reference_reads_uvw_and_baseline_measinfo_types() {
        for (measure_type, expected_ref) in [
            ("uvw", DirectionRef::ITRF),
            ("uvw", DirectionRef::GALACTIC),
            ("uvw", DirectionRef::ICRS),
            ("uvw", DirectionRef::B1950),
            ("baseline", DirectionRef::ICRS),
        ] {
            let table = make_table_with_measinfo(
                "UVW",
                measure_type,
                vec![RecordField::new(
                    "Ref",
                    Value::Scalar(ScalarValue::String(expected_ref.as_str().to_string())),
                )],
            );
            assert_eq!(
                resolve_direction_reference(&table, "MAIN", "UVW", 0).unwrap(),
                expected_ref
            );
            assert_eq!(
                resolve_direction_reference_selected(&table, "MAIN", "UVW", 0).unwrap(),
                expected_ref
            );
        }
    }

    #[test]
    fn borrowed_reference_codes_reject_u32_and_i64_truncation_wraparound() {
        let wrapped_i64 = ArrayD::from_shape_vec(IxDyn(&[1]), vec![1_i64 << 32]).unwrap();
        assert_eq!(
            BorrowedReferenceCodes::Int64(&wrapped_i64).position(0),
            None
        );

        let wrapped_u32 = ArrayD::from_shape_vec(IxDyn(&[1]), vec![u32::MAX]).unwrap();
        assert_eq!(
            BorrowedReferenceCodes::UInt32(&wrapped_u32).position(-1),
            None
        );

        let valid_i64 = ArrayD::from_shape_vec(IxDyn(&[2]), vec![4_i64, 21_i64]).unwrap();
        assert_eq!(
            BorrowedReferenceCodes::Int64(&valid_i64).position(21),
            Some(1)
        );
    }

    #[test]
    fn resolve_direction_reference_handles_variable_string_and_error_column_name() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![3]),
            ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::String),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.set_column_keywords(
            "PHASE_DIR",
            RecordValue::new(vec![RecordField::new(
                "MEASINFO",
                Value::Record(RecordValue::new(vec![
                    RecordField::new(
                        "type",
                        Value::Scalar(ScalarValue::String("direction".into())),
                    ),
                    RecordField::new(
                        "VarRefCol",
                        Value::Scalar(ScalarValue::String("PhaseDir_Ref".into())),
                    ),
                ])),
            )]),
        );
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "PhaseDir_Ref",
                    Value::Scalar(ScalarValue::String("GALACTIC".to_string())),
                ),
            ]))
            .unwrap();

        assert_eq!(
            resolve_direction_reference(&table, "FIELD", "PHASE_DIR", 0).unwrap(),
            DirectionRef::GALACTIC
        );
        assert_eq!(
            resolve_direction_reference_selected(&table, "FIELD", "PHASE_DIR", 0).unwrap(),
            DirectionRef::GALACTIC
        );

        let bad_arr =
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap());
        let err = phase_dir_constant(&bad_arr, "REFERENCE_DIR").unwrap_err();
        assert!(
            matches!(err, MsError::ColumnTypeMismatch { ref column, .. } if column == "REFERENCE_DIR"),
            "unexpected error: {err:?}"
        );
    }
}
