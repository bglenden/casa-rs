// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn seconds_to_nanos(seconds: f64) -> u64 {
    if !seconds.is_finite() || seconds <= 0.0 {
        return 0;
    }
    (seconds * 1_000_000_000.0).min(u64::MAX as f64) as u64
}

pub(super) fn align_direction_for_epoch(
    source_direction: [f64; 2],
    source_epoch: DirectionEpoch,
    target_epoch: DirectionEpoch,
) -> Result<[f64; 2], VlaError> {
    if source_epoch == target_epoch {
        return Ok(source_direction);
    }
    Err(VlaError::import(format!(
        "mixed direction epochs are not implemented yet: source={source_epoch:?} target={target_epoch:?}"
    )))
}

pub(super) fn normalize_longitude_radians(value: f64) -> f64 {
    let two_pi = 2.0 * PI;
    let wrapped = (value + PI).rem_euclid(two_pi) - PI;
    if wrapped == -PI { PI } else { wrapped }
}

pub(super) fn canonical_f64_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else {
        value.to_bits()
    }
}

pub(super) fn direction_measure_ref(epoch: DirectionEpoch) -> &'static str {
    match epoch {
        DirectionEpoch::J2000 => "J2000",
        DirectionEpoch::B1950Vla => "B1950_VLA",
        DirectionEpoch::Apparent => "APP",
        DirectionEpoch::Unknown(_) => "J2000",
    }
}

fn set_measure_reference(table: &mut Table, column: &str, reference: &str) -> Result<(), VlaError> {
    let mut keywords = table.column_keywords(column).cloned().unwrap_or_default();
    let Some(Value::Record(mut measinfo)) = keywords.get("MEASINFO").cloned() else {
        return Err(VlaError::import(format!(
            "{column} column is missing MEASINFO keywords"
        )));
    };
    measinfo.upsert(
        "Ref",
        Value::Scalar(ScalarValue::String(reference.to_string())),
    );
    keywords.upsert("MEASINFO", Value::Record(measinfo));
    table.set_column_keywords(column, keywords);
    Ok(())
}

pub(super) fn set_direction_measure_reference(
    table: &mut Table,
    column: &str,
    epoch: DirectionEpoch,
) -> Result<(), VlaError> {
    set_measure_reference(table, column, direction_measure_ref(epoch))
}

pub(super) fn set_epoch_measure_reference(
    table: &mut Table,
    column: &str,
    epoch_ref: EpochRef,
) -> Result<(), VlaError> {
    set_measure_reference(table, column, &epoch_ref.to_string())
}

pub(super) fn set_flag_category_names(table: &mut Table) -> Result<(), VlaError> {
    let mut keywords = table
        .column_keywords("FLAG_CATEGORY")
        .cloned()
        .unwrap_or_default();
    keywords.upsert(
        "CATEGORY",
        Value::Array(ArrayValue::from_string_vec(
            FLAG_CATEGORY_NAMES
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        )),
    );
    table.set_column_keywords("FLAG_CATEGORY", keywords);
    Ok(())
}

pub(super) fn make_row_from_columns(
    columns: &[casa_ms::ColumnDef],
    overrides: &[(&str, Value)],
) -> Result<RecordValue, VlaError> {
    let mut fields = Vec::with_capacity(columns.len());
    for column in columns {
        let value =
            if let Some((_, value)) = overrides.iter().find(|(name, _)| *name == column.name) {
                value.clone()
            } else {
                default_value_for_column(column)?
            };
        fields.push(RecordField::new(column.name, value));
    }
    Ok(RecordValue::new(fields))
}

fn default_array<T: Clone>(
    shape: &[usize],
    fill: T,
    column_name: &str,
) -> Result<ArrayD<T>, VlaError> {
    let total = shape
        .iter()
        .try_fold(1usize, |acc, &dim| acc.checked_mul(dim))
        .ok_or_else(|| {
            VlaError::import(format!("default array shape overflow for {column_name}"))
        })?;
    ArrayD::from_shape_vec(IxDyn(shape).f(), vec![fill; total])
        .map_err(|error| VlaError::import(format!("shape default array {column_name}: {error}")))
}

pub(super) fn default_value_for_column(column: &casa_ms::ColumnDef) -> Result<Value, VlaError> {
    use casa_core::PrimitiveType;
    use casa_ms::ColumnKind;

    Ok(match column.column_kind {
        ColumnKind::Scalar => Value::Scalar(match column.data_type {
            PrimitiveType::Int32 => ScalarValue::Int32(0),
            PrimitiveType::Float32 => ScalarValue::Float32(0.0),
            PrimitiveType::Float64 => ScalarValue::Float64(0.0),
            PrimitiveType::Bool => ScalarValue::Bool(false),
            PrimitiveType::String => ScalarValue::String(String::new()),
            _ => {
                return Err(VlaError::import(format!(
                    "no default scalar value for {}",
                    column.name
                )));
            }
        }),
        ColumnKind::FixedArray { shape } => Value::Array(match column.data_type {
            PrimitiveType::Float64 => ArrayValue::Float64(default_array(shape, 0.0, column.name)?),
            PrimitiveType::Complex32 => {
                ArrayValue::Complex32(default_array(shape, Complex32::new(0.0, 0.0), column.name)?)
            }
            _ => {
                return Err(VlaError::import(format!(
                    "no default fixed-array value for {}",
                    column.name
                )));
            }
        }),
        ColumnKind::VariableArray { ndim } => {
            let shape = vec![1; ndim];
            Value::Array(match column.data_type {
                PrimitiveType::Bool => ArrayValue::Bool(default_array(&shape, false, column.name)?),
                PrimitiveType::Float32 => {
                    ArrayValue::Float32(default_array(&shape, 0.0, column.name)?)
                }
                PrimitiveType::Float64 => {
                    ArrayValue::Float64(default_array(&shape, 0.0, column.name)?)
                }
                PrimitiveType::Int32 => ArrayValue::Int32(default_array(&shape, 0, column.name)?),
                PrimitiveType::String => {
                    ArrayValue::String(default_array(&shape, String::new(), column.name)?)
                }
                PrimitiveType::Complex32 => ArrayValue::Complex32(default_array(
                    &shape,
                    Complex32::new(0.0, 0.0),
                    column.name,
                )?),
                _ => {
                    return Err(VlaError::import(format!(
                        "no default variable-array value for {}",
                        column.name
                    )));
                }
            })
        }
    })
}
