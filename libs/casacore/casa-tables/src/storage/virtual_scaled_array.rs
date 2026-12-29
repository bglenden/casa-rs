// SPDX-License-Identifier: LGPL-3.0-or-later
//! Scaled column engines — virtual columns that apply a linear transform.
//!
//! This module provides a single Rust implementation ([`ScaledColumnEngine`])
//! that handles two distinct C++ casacore on-disk formats:
//!
//! ## ScaledArrayEngine (C++ `ScaledArrayEngine<VT, ST>`)
//!
//! Computes `virtual = stored * scale + offset` with real-valued scale/offset.
//! Stored and virtual arrays have identical shapes. Used for numeric (non-complex)
//! type pairs like `<Double, Int>` and `<Float, UChar>`.
//!
//! Keywords: `_ScaledArrayEngine_*` and `_BaseMappedArrayEngine_Name`.
//! DM type: `"ScaledArrayEngine<double  ,Int     >"`.
//!
//! ## ScaledComplexData (C++ `ScaledComplexData<VT, ST>`)
//!
//! Stores complex values with a prepended dimension of 2 for real/imaginary parts.
//! Scale and offset are complex-valued, applied per-component:
//! - `re_virtual = re_stored * scale.re + offset.re`
//! - `im_virtual = im_stored * scale.im + offset.im`
//!
//! Virtual shape `[N]` → stored shape `[2, N]` on disk.
//!
//! Keywords: `_ScaledComplexData_*` and `_BaseMappedArrayEngine_Name`.
//! DM type: `"ScaledComplexData<Complex ,Short   >"`.
//!
//! C++ needs two separate template classes because `ScaledArrayEngine<Complex, Short>`
//! fails to compile (template bug: `if (offset == 0)` compares complex with int).
//! Rust handles both in one struct via runtime dispatch on the [`ScaledVariant`].

use casa_core::{
    Complex32, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use ndarray::{ArrayD, Axis, Zip};

use super::StorageError;
use super::table_control::{ColumnDescContents, PlainColumnEntry};
use super::virtual_engine::{VirtualColumnEngine, VirtualContext};

// -- Keyword name constants --------------------------------------------------

// Shared: stored column name.
const KW_STORED_COL: &str = "_BaseMappedArrayEngine_Name";

// ScaledArrayEngine keywords (real-valued scale/offset).
const KW_SA_FIXED_SCALE: &str = "_ScaledArrayEngine_FixedScale";
const KW_SA_SCALE: &str = "_ScaledArrayEngine_Scale";
const KW_SA_FIXED_OFFSET: &str = "_ScaledArrayEngine_FixedOffset";
const KW_SA_OFFSET: &str = "_ScaledArrayEngine_Offset";
const KW_SA_SCALE_NAME: &str = "_ScaledArrayEngine_ScaleName";
const KW_SA_OFFSET_NAME: &str = "_ScaledArrayEngine_OffsetName";

// ScaledComplexData keywords (complex-valued scale/offset).
const KW_SC_FIXED_SCALE: &str = "_ScaledComplexData_FixedScale";
const KW_SC_SCALE: &str = "_ScaledComplexData_Scale";
const KW_SC_FIXED_OFFSET: &str = "_ScaledComplexData_FixedOffset";
const KW_SC_OFFSET: &str = "_ScaledComplexData_Offset";
const KW_SC_SCALE_NAME: &str = "_ScaledComplexData_ScaleName";
const KW_SC_OFFSET_NAME: &str = "_ScaledComplexData_OffsetName";

// -- Variant enum ------------------------------------------------------------

/// Which C++ on-disk format this engine instance handles.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ScaledVariant {
    /// C++ `ScaledArrayEngine<VT, ST>`: 1-to-1 shape, real scale/offset.
    Array,
    /// C++ `ScaledComplexData<VT, ST>`: stored shape prepends dim 2, complex scale/offset.
    ComplexData,
}

// -- Engine struct -----------------------------------------------------------

/// Unified virtual column engine for scaled array and scaled complex data.
///
/// Handles both `ScaledArrayEngine` and `ScaledComplexData` C++ on-disk formats
/// via runtime dispatch on [`ScaledVariant`].
///
/// # C++ equivalents
///
/// - `ScaledArrayEngine<VT, ST>` in `casacore/tables/DataMan/ScaledArrayEngine.h`
/// - `ScaledComplexData<VT, ST>` in `casacore/tables/DataMan/ScaledComplexData.h`
#[derive(Debug)]
pub(crate) struct ScaledColumnEngine {
    pub variant: ScaledVariant,
}

impl VirtualColumnEngine for ScaledColumnEngine {
    fn type_name(&self) -> &str {
        match self.variant {
            ScaledVariant::Array => "ScaledArrayEngine",
            ScaledVariant::ComplexData => "ScaledComplexData",
        }
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        self.materialize_with_undefined(ctx, bound_cols, rows, &mut [])
    }

    fn materialize_with_undefined(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
        undefined: &mut [std::collections::HashSet<String>],
    ) -> Result<(), StorageError> {
        match self.variant {
            ScaledVariant::Array => materialize_array(ctx, bound_cols, rows),
            ScaledVariant::ComplexData => {
                materialize_complex_data(ctx, bound_cols, rows, undefined)
            }
        }
    }
}

// -- ScaledArrayEngine materialization ---------------------------------------

/// Materialize columns for the `ScaledArrayEngine` variant.
fn materialize_array(
    ctx: &VirtualContext,
    bound_cols: &[(usize, &PlainColumnEntry)],
    rows: &mut [RecordValue],
) -> Result<(), StorageError> {
    for &(desc_idx, _pc) in bound_cols {
        let col_desc = &ctx.col_descs[desc_idx];
        let col_name = &col_desc.col_name;
        let kw = &col_desc.keywords;
        let target_type = col_desc.require_primitive_type()?;

        let stored_col_name = get_string_keyword(kw, KW_STORED_COL, col_name)?;

        // Scale configuration (real-valued).
        let fixed_scale = get_bool_keyword(kw, KW_SA_FIXED_SCALE).unwrap_or(true);
        let base_scale = if fixed_scale {
            get_f64_keyword(kw, KW_SA_SCALE).unwrap_or(1.0)
        } else {
            1.0
        };
        let scale_col_name = if !fixed_scale {
            get_string_keyword(kw, KW_SA_SCALE_NAME, col_name).ok()
        } else {
            None
        };

        // Offset configuration (real-valued).
        let fixed_offset = get_bool_keyword(kw, KW_SA_FIXED_OFFSET).unwrap_or(true);
        let base_offset = if fixed_offset {
            get_f64_keyword(kw, KW_SA_OFFSET).unwrap_or(0.0)
        } else {
            0.0
        };
        let offset_col_name = if !fixed_offset {
            get_string_keyword(kw, KW_SA_OFFSET_NAME, col_name).ok()
        } else {
            None
        };

        for (row_idx, row) in rows.iter_mut().enumerate() {
            let scale = if let Some(ref sc_name) = scale_col_name {
                get_scalar_f64_from_row(&ctx.rows[row_idx], sc_name).unwrap_or(base_scale)
            } else {
                base_scale
            };
            let offset = if let Some(ref off_name) = offset_col_name {
                get_scalar_f64_from_row(&ctx.rows[row_idx], off_name).unwrap_or(base_offset)
            } else {
                base_offset
            };

            let stored_value = ctx.rows[row_idx].get(&stored_col_name);
            let virtual_value = match stored_value {
                Some(v) => apply_real_scale_offset(v, scale, offset, target_type)?,
                None => {
                    return Err(StorageError::FormatMismatch(format!(
                        "ScaledArrayEngine: stored column '{stored_col_name}' \
                         not found in row {row_idx}"
                    )));
                }
            };
            row.push(RecordField::new(col_name.clone(), virtual_value));
        }
    }
    Ok(())
}

/// Apply real-valued `virtual = stored * scale + offset`, producing Float32 or Float64.
fn apply_real_scale_offset(
    stored: &Value,
    scale: f64,
    offset: f64,
    target_type: PrimitiveType,
) -> Result<Value, StorageError> {
    match stored {
        Value::Scalar(sv) => {
            let v = scalar_to_f64(sv)?;
            let scaled = v * scale + offset;
            let out = match target_type {
                PrimitiveType::Float32 => ScalarValue::Float32(scaled as f32),
                _ => ScalarValue::Float64(scaled),
            };
            Ok(Value::Scalar(out))
        }
        Value::Array(av) => {
            let arr = array_to_f64(av)?;
            let scaled = arr.mapv(|x| x * scale + offset);
            let out = match target_type {
                PrimitiveType::Float32 => casa_core::ArrayValue::Float32(scaled.mapv(|x| x as f32)),
                _ => casa_core::ArrayValue::Float64(scaled),
            };
            Ok(Value::Array(out))
        }
        Value::Record(_) => Err(StorageError::FormatMismatch(
            "ScaledArrayEngine: cannot scale a Record value".to_string(),
        )),
        Value::TableRef(_) => Err(StorageError::FormatMismatch(
            "ScaledArrayEngine: cannot scale a table reference".to_string(),
        )),
    }
}

// -- ScaledComplexData materialization ---------------------------------------

/// Materialize columns for the `ScaledComplexData` variant.
///
/// Stored arrays have shape `[2, ...]` where the first axis holds `[real, imag]`.
/// Scale and offset are complex-valued; scaling is applied per-component.
fn materialize_complex_data(
    ctx: &VirtualContext,
    bound_cols: &[(usize, &PlainColumnEntry)],
    rows: &mut [RecordValue],
    undefined: &mut [std::collections::HashSet<String>],
) -> Result<(), StorageError> {
    for &(desc_idx, _pc) in bound_cols {
        let col_desc = &ctx.col_descs[desc_idx];
        let col_name = &col_desc.col_name;
        let kw = &col_desc.keywords;
        let target_type = col_desc.require_primitive_type()?;

        let stored_col_name = get_string_keyword(kw, KW_STORED_COL, col_name)?;

        // Scale configuration (complex-valued).
        let fixed_scale = get_bool_keyword(kw, KW_SC_FIXED_SCALE).unwrap_or(true);
        let base_scale = if fixed_scale {
            get_complex64_keyword(kw, KW_SC_SCALE).unwrap_or(Complex64::new(1.0, 1.0))
        } else {
            Complex64::new(1.0, 1.0)
        };
        let scale_col_name = if !fixed_scale {
            get_string_keyword(kw, KW_SC_SCALE_NAME, col_name).ok()
        } else {
            None
        };

        // Offset configuration (complex-valued).
        let fixed_offset = get_bool_keyword(kw, KW_SC_FIXED_OFFSET).unwrap_or(true);
        let base_offset = if fixed_offset {
            get_complex64_keyword(kw, KW_SC_OFFSET).unwrap_or(Complex64::new(0.0, 0.0))
        } else {
            Complex64::new(0.0, 0.0)
        };
        let offset_col_name = if !fixed_offset {
            get_string_keyword(kw, KW_SC_OFFSET_NAME, col_name).ok()
        } else {
            None
        };

        for (row_idx, row) in rows.iter_mut().enumerate() {
            let scale = if let Some(ref sc_name) = scale_col_name {
                get_complex64_from_row(&ctx.rows[row_idx], sc_name).unwrap_or(base_scale)
            } else {
                base_scale
            };
            let offset = if let Some(ref off_name) = offset_col_name {
                get_complex64_from_row(&ctx.rows[row_idx], off_name).unwrap_or(base_offset)
            } else {
                base_offset
            };

            let stored_value = ctx.rows[row_idx].get(&stored_col_name);
            let virtual_value = match stored_value {
                Some(v) => apply_complex_scale_offset(v, scale, offset, target_type)?,
                None if undefined
                    .get(row_idx)
                    .is_some_and(|cells| cells.contains(&stored_col_name)) =>
                {
                    undefined[row_idx].insert(col_name.clone());
                    continue;
                }
                None => {
                    return Err(StorageError::FormatMismatch(format!(
                        "ScaledComplexData: stored column '{stored_col_name}' \
                         not found in row {row_idx}"
                    )));
                }
            };
            row.push(RecordField::new(col_name.clone(), virtual_value));
        }
    }
    Ok(())
}

pub(super) fn complex_shape(stored: &[usize]) -> Result<&[usize], StorageError> {
    match stored {
        [2, shape @ ..] => Ok(shape),
        _ => Err(StorageError::FormatMismatch(format!(
            "ScaledComplexData: stored array first dimension must be 2, got {stored:?}"
        ))),
    }
}

/// Apply complex-valued scale/offset to a stored array with prepended dimension of 2.
///
/// Stored shape: `[2, d0, d1, ...]` → virtual shape: `[d0, d1, ...]`.
/// For each element pair `(re_stored, im_stored)`:
/// - `re_virtual = re_stored * scale.re + offset.re`
/// - `im_virtual = im_stored * scale.im + offset.im`
fn apply_complex_scale_offset(
    stored: &Value,
    scale: Complex64,
    offset: Complex64,
    target_type: PrimitiveType,
) -> Result<Value, StorageError> {
    use casa_core::ArrayValue;
    let Value::Array(array) = stored else {
        return Err(StorageError::FormatMismatch(
            "ScaledComplexData: expected array value".to_string(),
        ));
    };
    complex_shape(array.shape())?;

    // ScaledComplexData::scaleOnGet uses the virtual component precision
    // for the coefficients. A stored double promotes the expression even
    // for Complex32. Rounding only after the addition changes cancellation.
    macro_rules! scale_pairs {
        ($array:expr, $component:ty) => {{
            let pairs = Zip::from($array.index_axis(Axis(0), 0))
                .and($array.index_axis(Axis(0), 1));
            match target_type {
                PrimitiveType::Complex32 => {
                    let sr = scale.re as f32 as $component;
                    let si = scale.im as f32 as $component;
                    let zr = offset.re as f32 as $component;
                    let zi = offset.im as f32 as $component;
                    ArrayValue::Complex32(pairs.map_collect(|&r, &i| {
                        let re = r as $component * sr;
                        let im = i as $component * si;
                        if zr == 0.0 && zi == 0.0 {
                            Complex32::new(re as f32, im as f32)
                        } else {
                            Complex32::new((re + zr) as f32, (im + zi) as f32)
                        }
                    }))
                }
                PrimitiveType::Complex64 => ArrayValue::Complex64(pairs.map_collect(|&r, &i| {
                    let value = Complex64::new(r as f64 * scale.re, i as f64 * scale.im);
                    if offset == Complex64::new(0.0, 0.0) { value } else { value + offset }
                })),
                _ => return Err(StorageError::FormatMismatch(format!(
                    "ScaledComplexData: unsupported virtual type {target_type:?}, expected Complex32/Complex64"
                ))),
            }
        }};
    }
    Ok(Value::Array(match array {
        ArrayValue::Int16(a) => scale_pairs!(a, f32),
        ArrayValue::Int32(a) => scale_pairs!(a, f32),
        ArrayValue::Int64(a) => scale_pairs!(a, f32),
        ArrayValue::UInt8(a) => scale_pairs!(a, f32),
        ArrayValue::UInt16(a) => scale_pairs!(a, f32),
        ArrayValue::UInt32(a) => scale_pairs!(a, f32),
        ArrayValue::Float32(a) => scale_pairs!(a, f32),
        ArrayValue::Float64(a) => scale_pairs!(a, f64),
        other => {
            return Err(StorageError::FormatMismatch(format!(
                "ScaledColumnEngine: unsupported stored array type: {:?}",
                std::mem::discriminant(other)
            )));
        }
    }))
}

// -- Shared helpers ----------------------------------------------------------

/// Convert a scalar value to f64.
fn scalar_to_f64(sv: &ScalarValue) -> Result<f64, StorageError> {
    match sv {
        ScalarValue::Int16(v) => Ok(*v as f64),
        ScalarValue::Int32(v) => Ok(*v as f64),
        ScalarValue::Int64(v) => Ok(*v as f64),
        ScalarValue::UInt8(v) => Ok(*v as f64),
        ScalarValue::UInt16(v) => Ok(*v as f64),
        ScalarValue::UInt32(v) => Ok(*v as f64),
        ScalarValue::Float32(v) => Ok(*v as f64),
        ScalarValue::Float64(v) => Ok(*v),
        other => Err(StorageError::FormatMismatch(format!(
            "ScaledColumnEngine: unsupported stored scalar type: {:?}",
            other
        ))),
    }
}

/// Convert an array value to `ArrayD<f64>`.
fn array_to_f64(av: &casa_core::ArrayValue) -> Result<ArrayD<f64>, StorageError> {
    use casa_core::ArrayValue;
    match av {
        ArrayValue::Int16(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::Int32(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::Int64(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::UInt8(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::UInt16(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::UInt32(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::Float32(a) => Ok(a.mapv(|x| x as f64)),
        ArrayValue::Float64(a) => Ok(a.clone()),
        other => Err(StorageError::FormatMismatch(format!(
            "ScaledColumnEngine: unsupported stored array type: {:?}",
            std::mem::discriminant(other)
        ))),
    }
}

/// Read a scalar f64 from a row by column name, promoting integer types.
fn get_scalar_f64_from_row(row: &RecordValue, col_name: &str) -> Option<f64> {
    match row.get(col_name)? {
        Value::Scalar(sv) => scalar_to_f64(sv).ok(),
        _ => None,
    }
}

/// Read a Complex64 scalar from a row by column name.
fn get_complex64_from_row(row: &RecordValue, col_name: &str) -> Option<Complex64> {
    match row.get(col_name)? {
        Value::Scalar(ScalarValue::Complex64(c)) => Some(*c),
        Value::Scalar(ScalarValue::Complex32(c)) => Some(Complex64::new(c.re as f64, c.im as f64)),
        _ => None,
    }
}

/// Extract a string keyword value.
pub(super) fn scaled_array_stored_column(
    keywords: &RecordValue,
    column: &str,
) -> Result<String, StorageError> {
    get_string_keyword(keywords, KW_STORED_COL, column)
}

fn get_string_keyword(kw: &RecordValue, key: &str, col_name: &str) -> Result<String, StorageError> {
    match kw.get(key) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s.clone()),
        Some(_) => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': keyword '{key}' is not a string"
        ))),
        None => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': missing keyword '{key}'"
        ))),
    }
}

/// Extract a bool keyword value.
fn get_bool_keyword(kw: &RecordValue, key: &str) -> Option<bool> {
    match kw.get(key)? {
        Value::Scalar(ScalarValue::Bool(b)) => Some(*b),
        _ => None,
    }
}

/// Extract an f64 keyword value.
fn get_f64_keyword(kw: &RecordValue, key: &str) -> Option<f64> {
    match kw.get(key)? {
        Value::Scalar(ScalarValue::Float64(v)) => Some(*v),
        Value::Scalar(ScalarValue::Float32(v)) => Some(*v as f64),
        _ => None,
    }
}

/// Extract a Complex64 keyword value.
fn get_complex64_keyword(kw: &RecordValue, key: &str) -> Option<Complex64> {
    match kw.get(key)? {
        Value::Scalar(ScalarValue::Complex64(c)) => Some(*c),
        Value::Scalar(ScalarValue::Complex32(c)) => Some(Complex64::new(c.re as f64, c.im as f64)),
        _ => None,
    }
}

/// Resolve the virtual column descriptor for a bound column.
#[allow(dead_code)]
pub(crate) fn virtual_col_desc<'a>(
    col_descs: &'a [ColumnDescContents],
    col_name: &str,
) -> Option<&'a ColumnDescContents> {
    col_descs.iter().find(|c| c.col_name == col_name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::data_type::CasacoreDataType;
    use casa_core::ArrayValue;
    use ndarray::IxDyn;
    use std::path::Path;

    fn record(fields: impl IntoIterator<Item = (&'static str, Value)>) -> RecordValue {
        let mut record = RecordValue::default();
        for (name, value) in fields {
            record.upsert(name, value);
        }
        record
    }

    fn column_desc(
        col_name: &str,
        data_type: CasacoreDataType,
        primitive_type: PrimitiveType,
        keywords: RecordValue,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: col_name.to_string(),
            comment: String::new(),
            data_manager_type: "ScaledArrayEngine".to_string(),
            data_manager_group: "Scaled".to_string(),
            data_type,
            option: 0,
            nrdim: 1,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords,
            is_array: true,
            primitive_type: Some(primitive_type),
        }
    }

    fn plain_column(name: &str) -> PlainColumnEntry {
        PlainColumnEntry {
            original_name: name.to_string(),
            dm_seq_nr: 0,
            is_array: true,
        }
    }

    #[test]
    fn materialize_scaled_array_uses_row_scale_and_offset_columns() {
        let keywords = record([
            (
                KW_STORED_COL,
                Value::Scalar(ScalarValue::String("STORED".to_string())),
            ),
            (KW_SA_FIXED_SCALE, Value::Scalar(ScalarValue::Bool(false))),
            (
                KW_SA_SCALE_NAME,
                Value::Scalar(ScalarValue::String("SCALE".to_string())),
            ),
            (KW_SA_FIXED_OFFSET, Value::Scalar(ScalarValue::Bool(false))),
            (
                KW_SA_OFFSET_NAME,
                Value::Scalar(ScalarValue::String("OFFSET".to_string())),
            ),
        ]);
        let col_desc = column_desc(
            "FLOAT_DATA",
            CasacoreDataType::TpArrayFloat,
            PrimitiveType::Float32,
            keywords,
        );
        let source_rows = vec![record([
            (
                "STORED",
                Value::Array(ArrayValue::Int16(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![2, 4]).unwrap(),
                )),
            ),
            ("SCALE", Value::Scalar(ScalarValue::Float32(3.0))),
            ("OFFSET", Value::Scalar(ScalarValue::Float64(1.0))),
        ])];
        let ctx = VirtualContext {
            col_descs: std::slice::from_ref(&col_desc),
            table_keywords: None,
            rows: &source_rows,
            table_path: Path::new("."),
            nrrow: 1,
        };
        let plain = plain_column("FLOAT_DATA");
        let mut rows = vec![RecordValue::default()];

        ScaledColumnEngine {
            variant: ScaledVariant::Array,
        }
        .materialize(&ctx, &[(0, &plain)], &mut rows)
        .unwrap();

        let Value::Array(ArrayValue::Float32(values)) = rows[0].get("FLOAT_DATA").unwrap() else {
            panic!("expected Float32 array");
        };
        assert_eq!(values.as_slice().unwrap(), &[7.0, 13.0]);
    }

    #[test]
    fn materialize_scaled_complex_data_uses_row_scale_and_offset_columns() {
        let keywords = record([
            (
                KW_STORED_COL,
                Value::Scalar(ScalarValue::String("STORED".to_string())),
            ),
            (KW_SC_FIXED_SCALE, Value::Scalar(ScalarValue::Bool(false))),
            (
                KW_SC_SCALE_NAME,
                Value::Scalar(ScalarValue::String("SCALE".to_string())),
            ),
            (KW_SC_FIXED_OFFSET, Value::Scalar(ScalarValue::Bool(false))),
            (
                KW_SC_OFFSET_NAME,
                Value::Scalar(ScalarValue::String("OFFSET".to_string())),
            ),
        ]);
        let col_desc = column_desc(
            "DATA",
            CasacoreDataType::TpArrayDComplex,
            PrimitiveType::Complex64,
            keywords,
        );
        let source_rows = vec![record([
            (
                "STORED",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 10.0, 20.0]).unwrap(),
                )),
            ),
            (
                "SCALE",
                Value::Scalar(ScalarValue::Complex32(Complex32::new(2.0, 3.0))),
            ),
            (
                "OFFSET",
                Value::Scalar(ScalarValue::Complex64(Complex64::new(1.0, -1.0))),
            ),
        ])];
        let ctx = VirtualContext {
            col_descs: std::slice::from_ref(&col_desc),
            table_keywords: None,
            rows: &source_rows,
            table_path: Path::new("."),
            nrrow: 1,
        };
        let plain = plain_column("DATA");
        let mut rows = vec![RecordValue::default()];

        ScaledColumnEngine {
            variant: ScaledVariant::ComplexData,
        }
        .materialize(&ctx, &[(0, &plain)], &mut rows)
        .unwrap();

        let Value::Array(ArrayValue::Complex64(values)) = rows[0].get("DATA").unwrap() else {
            panic!("expected Complex64 array");
        };
        assert_eq!(
            values.as_slice().unwrap(),
            &[Complex64::new(3.0, 29.0), Complex64::new(5.0, 59.0)]
        );
    }

    #[test]
    fn scaled_array_reports_non_numeric_and_missing_inputs() {
        assert!(
            apply_real_scale_offset(&Value::table_ref("other"), 1.0, 0.0, PrimitiveType::Float64)
                .unwrap_err()
                .to_string()
                .contains("table reference")
        );
        assert!(
            apply_real_scale_offset(
                &Value::Scalar(ScalarValue::String("bad".to_string())),
                1.0,
                0.0,
                PrimitiveType::Float64,
            )
            .unwrap_err()
            .to_string()
            .contains("unsupported stored scalar type")
        );

        let keywords = record([(
            KW_STORED_COL,
            Value::Scalar(ScalarValue::String("MISSING".to_string())),
        )]);
        let col_desc = column_desc(
            "FLOAT_DATA",
            CasacoreDataType::TpDouble,
            PrimitiveType::Float64,
            keywords,
        );
        let source_rows = vec![RecordValue::default()];
        let ctx = VirtualContext {
            col_descs: std::slice::from_ref(&col_desc),
            table_keywords: None,
            rows: &source_rows,
            table_path: Path::new("."),
            nrrow: 1,
        };
        let plain = plain_column("FLOAT_DATA");
        let err = ScaledColumnEngine {
            variant: ScaledVariant::Array,
        }
        .materialize(&ctx, &[(0, &plain)], &mut [RecordValue::default()])
        .unwrap_err();
        assert!(err.to_string().contains("stored column 'MISSING'"));
    }

    #[test]
    fn scaled_complex_data_validates_shape_and_target_type() {
        let bad_shape = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[3]), vec![1.0, 2.0, 3.0]).unwrap(),
        ));
        assert!(
            apply_complex_scale_offset(
                &bad_shape,
                Complex64::new(1.0, 1.0),
                Complex64::new(0.0, 0.0),
                PrimitiveType::Complex64,
            )
            .unwrap_err()
            .to_string()
            .contains("first dimension must be 2")
        );

        let unsupported_target = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![1.0, 2.0]).unwrap(),
        ));
        assert!(
            apply_complex_scale_offset(
                &unsupported_target,
                Complex64::new(1.0, 1.0),
                Complex64::new(0.0, 0.0),
                PrimitiveType::Float64,
            )
            .unwrap_err()
            .to_string()
            .contains("unsupported virtual type")
        );
    }
}
