// SPDX-License-Identifier: LGPL-3.0-or-later
//! Validation logic for MeasurementSet structure.
//!
//! Checks that all required subtables are present as table keywords,
//! all required columns exist with correct data types, that required
//! `QuantumUnits` / `MEASINFO.type` metadata is present, and that the
//! MS_VERSION keyword is present.

use std::collections::HashMap;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::{ColumnType, Table};

use crate::MeasurementSet;
use crate::column_def::{ColumnDef, ColumnKind};
use crate::error::{MsError, MsResult};
use crate::metadata::{measure_type_name_for, quantum_units_for};
use crate::schema::{self, SubtableId};

/// CASA's `MSChecker::checkReferentialIntegrity` checks only these MAIN IDs.
pub(crate) fn check_referential_integrity(ms: &MeasurementSet) -> MsResult<()> {
    let main = ms.main_table();
    for (column, subtable) in [
        ("ANTENNA1", SubtableId::Antenna),
        ("ANTENNA2", SubtableId::Antenna),
        ("DATA_DESC_ID", SubtableId::DataDescription),
        ("FIELD_ID", SubtableId::Field),
        ("OBSERVATION_ID", SubtableId::Observation),
    ] {
        let name = subtable.name();
        let limit = ms
            .subtable(subtable)
            .ok_or_else(|| MsError::MissingSubtable(name.to_owned()))?
            .row_count();
        let reader = main.column_accessor(column)?;
        for start in (0..main.row_count()).step_by(65_536) {
            let rows: Vec<_> =
                (start..main.row_count().min(start.saturating_add(65_536))).collect();
            for value in reader.scalar_cells_owned_for_rows(&rows)? {
                let Some(ScalarValue::Int32(id)) = value else {
                    return Err(MsError::InvalidInput(format!(
                        "MAIN {column} is not a defined Int32"
                    )));
                };
                if id < 0 || usize::try_from(id).is_ok_and(|idx| idx >= limit) {
                    return Err(MsError::InvalidInput(format!(
                        "Illegal {column} value {id} found in MAIN. {name} only has {limit} rows (IDs)"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Validation issue found during MS validation.
#[derive(Debug, Clone)]
pub enum ValidationIssue {
    /// A required subtable keyword is missing.
    MissingSubtable(SubtableId),
    /// A required column is missing from a table.
    MissingColumn {
        /// The table or subtable name.
        table_name: String,
        /// The missing column name.
        column_name: String,
    },
    /// A column exists but has the wrong data type.
    WrongColumnType {
        /// The table or subtable name.
        table_name: String,
        /// The column name.
        column_name: String,
        /// Expected type description.
        expected: String,
        /// Actual type description.
        found: String,
    },
    /// A required `QuantumUnits` keyword is missing.
    MissingQuantumUnits {
        /// The table or subtable name.
        table_name: String,
        /// The column name.
        column_name: String,
    },
    /// A `QuantumUnits` keyword exists but has the wrong value.
    WrongQuantumUnits {
        /// The table or subtable name.
        table_name: String,
        /// The column name.
        column_name: String,
        /// Expected unit vector.
        expected: Vec<String>,
        /// Actual unit vector.
        found: Vec<String>,
    },
    /// A required `MEASINFO` keyword is missing.
    MissingMeasureInfo {
        /// The table or subtable name.
        table_name: String,
        /// The column name.
        column_name: String,
    },
    /// A `MEASINFO.type` value exists but does not match the MS schema.
    WrongMeasureType {
        /// The table or subtable name.
        table_name: String,
        /// The column name.
        column_name: String,
        /// Expected measure type.
        expected: String,
        /// Actual measure type.
        found: String,
    },
    /// The MS_VERSION keyword is missing.
    MissingMsVersion,
}

impl std::fmt::Display for ValidationIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ValidationIssue::MissingSubtable(id) => {
                write!(f, "required subtable '{}' missing", id.name())
            }
            ValidationIssue::MissingColumn {
                table_name,
                column_name,
            } => write!(f, "required column '{column_name}' missing in {table_name}"),
            ValidationIssue::WrongColumnType {
                table_name,
                column_name,
                expected,
                found,
            } => write!(
                f,
                "column '{column_name}' in {table_name}: expected {expected}, found {found}"
            ),
            ValidationIssue::MissingQuantumUnits {
                table_name,
                column_name,
            } => write!(
                f,
                "column '{column_name}' in {table_name}: missing QuantumUnits"
            ),
            ValidationIssue::WrongQuantumUnits {
                table_name,
                column_name,
                expected,
                found,
            } => write!(
                f,
                "column '{column_name}' in {table_name}: expected QuantumUnits {:?}, found {:?}",
                expected, found
            ),
            ValidationIssue::MissingMeasureInfo {
                table_name,
                column_name,
            } => write!(
                f,
                "column '{column_name}' in {table_name}: missing MEASINFO"
            ),
            ValidationIssue::WrongMeasureType {
                table_name,
                column_name,
                expected,
                found,
            } => write!(
                f,
                "column '{column_name}' in {table_name}: expected MEASINFO.type {expected}, found {found}"
            ),
            ValidationIssue::MissingMsVersion => write!(f, "MS_VERSION keyword missing"),
        }
    }
}

/// Validate the main table has all required subtable keywords.
pub fn validate_subtable_keywords(
    main_table: &Table,
    subtables: &HashMap<SubtableId, Table>,
) -> Vec<ValidationIssue> {
    let mut issues = Vec::new();
    for id in SubtableId::ALL_REQUIRED {
        if !subtables.contains_key(id) || main_table.keywords().get(id.name()).is_none() {
            issues.push(ValidationIssue::MissingSubtable(*id));
        }
    }
    // Check MS_VERSION keyword
    if main_table.keywords().get("MS_VERSION").is_none() {
        issues.push(ValidationIssue::MissingMsVersion);
    }
    issues
}

/// Validate that a table has all required columns with correct data types.
pub fn validate_columns(
    table: &Table,
    table_name: &str,
    required_columns: &[ColumnDef],
) -> Vec<ValidationIssue> {
    let mut issues = Vec::new();
    let Some(schema) = table.schema() else {
        for col_def in required_columns {
            issues.push(ValidationIssue::MissingColumn {
                table_name: table_name.to_string(),
                column_name: col_def.name.to_string(),
            });
        }
        return issues;
    };

    for col_def in required_columns {
        match schema.column(col_def.name) {
            None => {
                issues.push(ValidationIssue::MissingColumn {
                    table_name: table_name.to_string(),
                    column_name: col_def.name.to_string(),
                });
            }
            Some(col_schema) => {
                let kind_matches = matches!(
                    (col_def.column_kind, col_schema.column_type()),
                    (ColumnKind::Scalar, ColumnType::Scalar)
                        | (
                            ColumnKind::FixedArray { .. } | ColumnKind::VariableArray { .. },
                            ColumnType::Array(_),
                        )
                );
                match col_schema.data_type() {
                    None => {
                        issues.push(ValidationIssue::WrongColumnType {
                            table_name: table_name.to_string(),
                            column_name: col_def.name.to_string(),
                            expected: format!("{:?}", col_def.data_type),
                            found: "Record".to_string(),
                        });
                    }
                    Some(found_type) if !kind_matches => {
                        let expected_kind = match col_def.column_kind {
                            ColumnKind::Scalar => "Scalar",
                            ColumnKind::FixedArray { .. } | ColumnKind::VariableArray { .. } => {
                                "Array"
                            }
                        };
                        let found_kind = match col_schema.column_type() {
                            ColumnType::Scalar => "Scalar",
                            ColumnType::Array(_) => "Array",
                            ColumnType::Record => "Record",
                        };
                        issues.push(ValidationIssue::WrongColumnType {
                            table_name: table_name.to_string(),
                            column_name: col_def.name.to_string(),
                            expected: format!("{expected_kind}({:?})", col_def.data_type),
                            found: format!("{found_kind}({found_type:?})"),
                        });
                    }
                    Some(found_type) if found_type != col_def.data_type => {
                        issues.push(ValidationIssue::WrongColumnType {
                            table_name: table_name.to_string(),
                            column_name: col_def.name.to_string(),
                            expected: format!("{:?}", col_def.data_type),
                            found: format!("{found_type:?}"),
                        });
                    }
                    Some(_) => {}
                }
            }
        }
    }
    issues
}

/// Validate that required column keywords match casacore's MS expectations.
pub fn validate_column_metadata(
    table: &Table,
    table_name: &str,
    required_columns: &[ColumnDef],
) -> Vec<ValidationIssue> {
    let mut issues = Vec::new();
    let Some(schema) = table.schema() else {
        return issues;
    };

    for col_def in required_columns {
        if !schema.contains_column(col_def.name) {
            continue;
        }
        let col_keywords = table.column_keywords(col_def.name);

        if let Some(expected_units) = quantum_units_for(col_def) {
            match col_keywords.and_then(|keywords| keywords.get("QuantumUnits")) {
                Some(Value::Array(ArrayValue::String(units))) => {
                    let found: Vec<String> = units.iter().cloned().collect();
                    if found != expected_units {
                        issues.push(ValidationIssue::WrongQuantumUnits {
                            table_name: table_name.to_string(),
                            column_name: col_def.name.to_string(),
                            expected: expected_units,
                            found,
                        });
                    }
                }
                _ => issues.push(ValidationIssue::MissingQuantumUnits {
                    table_name: table_name.to_string(),
                    column_name: col_def.name.to_string(),
                }),
            }
        }

        if let Some(expected_measure_type) = measure_type_name_for(col_def) {
            match col_keywords.and_then(|keywords| keywords.get("MEASINFO")) {
                Some(Value::Record(measinfo)) => match measinfo.get("type") {
                    Some(Value::Scalar(ScalarValue::String(found_measure_type))) => {
                        if found_measure_type != &expected_measure_type {
                            issues.push(ValidationIssue::WrongMeasureType {
                                table_name: table_name.to_string(),
                                column_name: col_def.name.to_string(),
                                expected: expected_measure_type,
                                found: found_measure_type.clone(),
                            });
                        }
                    }
                    _ => issues.push(ValidationIssue::MissingMeasureInfo {
                        table_name: table_name.to_string(),
                        column_name: col_def.name.to_string(),
                    }),
                },
                _ => issues.push(ValidationIssue::MissingMeasureInfo {
                    table_name: table_name.to_string(),
                    column_name: col_def.name.to_string(),
                }),
            }
        }
    }

    issues
}

/// Full validation of an MS: checks main table + all present subtables.
///
/// # Errors
///
/// Currently infallible; structural problems are returned in the issue list.
pub fn validate_ms(
    main_table: &Table,
    subtables: &HashMap<SubtableId, Table>,
) -> MsResult<Vec<ValidationIssue>> {
    let mut all_issues = Vec::new();

    // Check subtable presence and MS_VERSION
    all_issues.extend(validate_subtable_keywords(main_table, subtables));

    // Check main table columns
    all_issues.extend(validate_columns(
        main_table,
        "MAIN",
        schema::main_table::REQUIRED_COLUMNS,
    ));
    all_issues.extend(validate_column_metadata(
        main_table,
        "MAIN",
        schema::main_table::REQUIRED_COLUMNS,
    ));

    // Check each subtable's required columns in deterministic order
    let mut ids: Vec<SubtableId> = subtables.keys().copied().collect();
    ids.sort();
    for id in ids {
        let table = &subtables[&id];
        let required = schema::required_columns(id);
        all_issues.extend(validate_columns(table, id.name(), required));
        all_issues.extend(validate_column_metadata(table, id.name(), required));
    }

    Ok(all_issues)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MeasurementSetBuilder;
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_tables::{ColumnSchema, TableSchema};

    fn make_record(columns: &[ColumnDef]) -> RecordValue {
        RecordValue::new(
            columns
                .iter()
                .map(|c| RecordField::new(c.name, crate::test_helpers::default_value_for_def(c)))
                .collect(),
        )
    }

    #[test]
    fn check_referential_integrity_rejects_negative_and_out_of_range_ids() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        // Empty MAIN passes even with empty subtables.
        assert!(check_referential_integrity(&ms).is_ok());

        ms.subtable_mut(SubtableId::Antenna)
            .unwrap()
            .add_row(make_record(schema::antenna::REQUIRED_COLUMNS))
            .unwrap();
        ms.data_description_mut()
            .unwrap()
            .table_mut()
            .add_row(make_record(schema::data_description::REQUIRED_COLUMNS))
            .unwrap();
        ms.field_mut()
            .unwrap()
            .table_mut()
            .add_row(make_record(schema::field::REQUIRED_COLUMNS))
            .unwrap();
        let mut obs = make_record(schema::observation::REQUIRED_COLUMNS);
        for col in ["LOG", "SCHEDULE"] {
            obs.upsert(
                col,
                Value::Array(ArrayValue::String(
                    ndarray::ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                )),
            );
        }
        ms.observation_mut()
            .unwrap()
            .table_mut()
            .add_row(obs)
            .unwrap();

        let mut row = make_record(schema::main_table::REQUIRED_COLUMNS);
        row.upsert("ANTENNA1", Value::Scalar(ScalarValue::Int32(0)));
        row.upsert("ANTENNA2", Value::Scalar(ScalarValue::Int32(0)));
        row.upsert("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0)));
        row.upsert("FIELD_ID", Value::Scalar(ScalarValue::Int32(0)));
        row.upsert("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0)));
        ms.main_table_mut().add_row(row).unwrap();
        assert!(check_referential_integrity(&ms).is_ok());

        // Negative ID must be rejected.
        ms.main_table_mut()
            .cell_accessor_mut(0, "ANTENNA1")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Int32(-1)))
            .unwrap();
        assert!(matches!(
            check_referential_integrity(&ms),
            Err(MsError::InvalidInput(msg)) if msg.contains("ANTENNA1") && msg.contains("-1")
        ));

        // Out-of-range positive ID must be rejected.
        ms.main_table_mut()
            .cell_accessor_mut(0, "ANTENNA1")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Int32(0)))
            .unwrap();
        ms.main_table_mut()
            .cell_accessor_mut(0, "FIELD_ID")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Int32(1)))
            .unwrap();
        assert!(matches!(
            check_referential_integrity(&ms),
            Err(MsError::InvalidInput(msg)) if msg.contains("FIELD_ID")
        ));
    }

    #[test]
    fn validate_columns_catches_schemaless_record_and_kind_mismatches() {
        let schemaless = Table::new();
        let issues = validate_columns(&schemaless, "MAIN", schema::main_table::REQUIRED_COLUMNS);
        assert_eq!(issues.len(), schema::main_table::REQUIRED_COLUMNS.len());
        assert!(
            issues
                .iter()
                .all(|i| matches!(i, ValidationIssue::MissingColumn { .. }))
        );
        // Metadata check does not duplicate issues for absent columns.
        assert!(
            validate_column_metadata(&schemaless, "MAIN", schema::main_table::REQUIRED_COLUMNS)
                .is_empty()
        );

        let bad_schema = TableSchema::new(vec![
            ColumnSchema::record("TIME"),
            ColumnSchema::scalar("UVW", PrimitiveType::Float64),
            ColumnSchema::array_fixed("ANTENNA1", PrimitiveType::Int32, vec![1]),
        ])
        .unwrap();
        let table = Table::with_schema(bad_schema);
        let defs = [
            ColumnDef::scalar("TIME", PrimitiveType::Float64, ""),
            ColumnDef::fixed("UVW", PrimitiveType::Float64, &[3], ""),
            ColumnDef::scalar("ANTENNA1", PrimitiveType::Int32, ""),
        ];
        let issues = validate_columns(&table, "MAIN", &defs);
        assert_eq!(issues.len(), 3);
        assert!(
            issues
                .iter()
                .all(|issue| matches!(issue, ValidationIssue::WrongColumnType { .. }))
        );
    }

    #[test]
    fn validate_subtable_keywords_requires_main_keyword_even_if_subtable_loaded() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        ms.main_table_mut().keywords_mut().remove("ANTENNA");
        let issues = ms.validate().unwrap();
        assert!(
            issues.iter().any(|issue| matches!(
                issue,
                ValidationIssue::MissingSubtable(SubtableId::Antenna)
            ))
        );
    }
}
