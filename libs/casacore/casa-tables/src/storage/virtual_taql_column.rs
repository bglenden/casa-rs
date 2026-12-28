// SPDX-License-Identifier: LGPL-3.0-or-later
//! VirtualTaQLColumn engine — computes column values from a TaQL expression.
//!
//! A virtual column whose value is derived by evaluating a TaQL expression
//! against each row's already-loaded stored columns.
//!
//! # C++ equivalent
//!
//! `VirtualTaQLColumn` in `casacore/tables/DataMan/VirtualTaQLColumn.h`.
//!
//! The C++ implementation stores the expression string as a column keyword
//! named `_VirtualTaQLEngine_CalcExpr`.

use casa_core::{PrimitiveType, RecordValue, ScalarValue, Value};

use super::StorageError;
use super::table_control::ColumnDescContents;
use super::virtual_engine::{VirtualColumnEngine, VirtualContext};
use crate::taql;
use crate::taql::eval::{EvalContext, ExprValue, eval_expr};
use crate::taql::exec::{expr_array_to_typed_value, expr_scalar_to_type};

/// The column keyword name that stores the TaQL expression.
///
/// C++ reference: `VirtualTaQLColumn::create64`.
pub(super) const EXPR_KEYWORD: &str = "_VirtualTaQLEngine_CalcExpr";
const STYLE_KEYWORD: &str = "_VirtualTaQLEngine_Style";
const LEGACY_EXPR_KEYWORD: &str = "_VirtualTaQLColumn_CalcExpr";

/// Virtual engine that evaluates a TaQL expression per row.
///
/// The expression is read from the column keyword `_VirtualTaQLEngine_CalcExpr`
/// during materialization. Example: an expression `"flux * 2.0"` would produce
/// a virtual column whose value is twice the `flux` stored column.
///
/// # C++ equivalent
///
/// `VirtualTaQLColumn` in `casacore/tables/DataMan/VirtualTaQLColumn.h`.
#[derive(Debug)]
pub(crate) struct VirtualTaQLColumnEngine;

impl VirtualColumnEngine for VirtualTaQLColumnEngine {
    fn type_name(&self) -> &str {
        "VirtualTaQLColumn"
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &super::table_control::PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        for &(desc_idx, _col_entry) in bound_cols {
            let desc = &ctx.col_descs[desc_idx];
            let col_name = &desc.col_name;

            // Read the expression from column keywords.
            let calc = parse_expression(desc)?;

            // Evaluate for each row.
            for (i, row) in rows.iter_mut().enumerate() {
                let eval_ctx = EvalContext {
                    row,
                    row_index: i,
                    style: calc.style,
                    measures: None,
                };
                let val = eval_expr(&calc.expr, &eval_ctx).map_err(|e| {
                    StorageError::FormatMismatch(format!(
                        "VirtualTaQLColumn: column '{col_name}' evaluation error at row {i}: {e}"
                    ))
                })?;

                let table_val = expr_value_to_value(&val, desc).map_err(|why| {
                    StorageError::FormatMismatch(format!(
                        "VirtualTaQLColumn: column '{col_name}', row {i}: {why}"
                    ))
                })?;
                row.upsert(col_name, table_val);
            }
        }
        Ok(())
    }
}

pub(crate) fn expression(keywords: &RecordValue) -> Option<&str> {
    match keywords
        .get(EXPR_KEYWORD)
        .or_else(|| keywords.get(LEGACY_EXPR_KEYWORD))
    {
        Some(Value::Scalar(ScalarValue::String(expr))) => Some(expr),
        _ => None,
    }
}

pub(super) fn parse_expression(
    desc: &ColumnDescContents,
) -> Result<taql::ast::CalcStatement, StorageError> {
    let name = &desc.col_name;
    let Some(expr) = expression(&desc.keywords) else {
        return Err(StorageError::FormatMismatch(format!(
            "VirtualTaQLColumn: column '{name}' needs a string keyword '{EXPR_KEYWORD}'"
        )));
    };
    let style = match desc.keywords.get(STYLE_KEYWORD) {
        Some(Value::Scalar(ScalarValue::String(style))) if !style.trim().is_empty() => {
            format!("USING STYLE {style} ")
        }
        Some(Value::Scalar(ScalarValue::String(_))) | None => String::new(),
        Some(_) => {
            return Err(StorageError::FormatMismatch(format!(
                "VirtualTaQLColumn: column '{name}' needs a string keyword '{STYLE_KEYWORD}'"
            )));
        }
    };
    match taql::parse(&format!("{style}CALC {expr}")) {
        Ok(taql::ast::Statement::Calc(calc)) if calc.from.is_none() => Ok(calc),
        Ok(_) => Err(StorageError::FormatMismatch(format!(
            "VirtualTaQLColumn: column '{name}' needs a table-local CALC expression"
        ))),
        Err(error) => Err(StorageError::FormatMismatch(format!(
            "VirtualTaQLColumn: column '{name}' could not parse '{expr}': {error}"
        ))),
    }
}

pub(super) fn expr_value_to_value(
    val: &ExprValue,
    desc: &ColumnDescContents,
) -> Result<Value, String> {
    match val {
        ExprValue::Array(array) if desc.is_array => materialize_array(array, desc),
        ExprValue::MaskedArray(..) if desc.is_array => {
            Err("masked result cannot be stored in a table array cell".to_string())
        }
        ExprValue::Array(_) | ExprValue::MaskedArray(..) => {
            Err("array result for a scalar column".to_string())
        }
        _ if desc.is_array => Err("scalar result for an array column".to_string()),
        _ => {
            let ptype = desc
                .require_primitive_type()
                .map_err(|error| error.to_string())?;
            // VirtualTaQLColumn checks the expression family first, then
            // narrows the evaluator's wide value at the column boundary.
            if accepts_element(ptype)(val)
                && let Some(value) = expr_scalar_to_type(val, ptype)
            {
                return Ok(Value::Scalar(value));
            }
            Err(format!(
                "expression result has an incompatible scalar type for {ptype:?}"
            ))
        }
    }
}

pub(super) fn validate_shape(shape: &[usize], desc: &ColumnDescContents) -> Result<(), String> {
    if (desc.nrdim > 0 && shape.len() != desc.nrdim as usize)
        || (!desc.shape.is_empty()
            && !shape
                .iter()
                .copied()
                .map(i32::try_from)
                .eq(desc.shape.iter().copied().map(Ok)))
    {
        return Err(format!(
            "result shape {:?} does not match declared shape {:?} and rank {}",
            shape, desc.shape, desc.nrdim
        ));
    }
    Ok(())
}

fn accepts_element(ptype: PrimitiveType) -> fn(&ExprValue) -> bool {
    match ptype {
        PrimitiveType::Bool => |value| matches!(value, ExprValue::Bool(_)),
        PrimitiveType::UInt8
        | PrimitiveType::UInt16
        | PrimitiveType::UInt32
        | PrimitiveType::Int16
        | PrimitiveType::Int32
        | PrimitiveType::Int64 => |value| matches!(value, ExprValue::Int(_)),
        PrimitiveType::Float32 | PrimitiveType::Float64 => |value| {
            matches!(
                value,
                ExprValue::Float(_) | ExprValue::Quantity(_) | ExprValue::DateTime(_)
            )
        },
        PrimitiveType::Complex32 | PrimitiveType::Complex64 => {
            |value| matches!(value, ExprValue::Complex(_))
        }
        PrimitiveType::String => |value| matches!(value, ExprValue::String(_)),
    }
}

fn materialize_array(
    array: &taql::eval::ArrayValue,
    desc: &ColumnDescContents,
) -> Result<Value, String> {
    let ptype = desc
        .require_primitive_type()
        .map_err(|error| error.to_string())?;
    validate_shape(&array.shape, desc)?;
    let accepts = accepts_element(ptype);
    if array.data.iter().any(|value| !accepts(value)) {
        return Err(format!(
            "expression result has an incompatible element type for {ptype:?}"
        ));
    }
    let result = expr_array_to_typed_value(array, ptype);
    if !matches!(&result, Value::Array(value) if value.shape() == array.shape) {
        return Err(format!(
            "expression has an invalid array shape {:?}",
            array.shape
        ));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::data_type::CasacoreDataType;
    use crate::storage::table_control::{ColumnDescContents, PlainColumnEntry};
    use crate::storage::virtual_engine::VirtualContext;
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use std::path::Path;

    fn make_col_desc(name: &str, expr: &str) -> ColumnDescContents {
        let mut kw = RecordValue::default();
        kw.upsert(
            EXPR_KEYWORD,
            Value::Scalar(ScalarValue::String(expr.to_string())),
        );
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "VirtualTaQLColumn".to_string(),
            data_manager_group: "VirtualTaQLColumn".to_string(),
            data_type: CasacoreDataType::TpDouble,
            option: 0,
            nrdim: 0,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: kw,
            is_array: false,
            primitive_type: Some(PrimitiveType::Float64),
        }
    }

    fn make_plain_col_entry(seq_nr: u32) -> PlainColumnEntry {
        PlainColumnEntry {
            original_name: String::new(),
            dm_seq_nr: seq_nr,
            is_array: false,
        }
    }

    #[test]
    fn eval_simple_expression() {
        let engine = VirtualTaQLColumnEngine;
        let desc = make_col_desc("doubled_flux", "flux * 2.0");
        let entry = make_plain_col_entry(0);

        let mut rows = vec![
            RecordValue::new(vec![RecordField::new(
                "flux",
                Value::Scalar(ScalarValue::Float64(1.5)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "flux",
                Value::Scalar(ScalarValue::Float64(3.0)),
            )]),
        ];

        let ctx = VirtualContext {
            col_descs: &[desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 2,
        };

        engine.materialize(&ctx, &[(0, &entry)], &mut rows).unwrap();

        // Check that doubled_flux was added
        assert_eq!(
            rows[0].get("doubled_flux"),
            Some(&Value::Scalar(ScalarValue::Float64(3.0)))
        );
        assert_eq!(
            rows[1].get("doubled_flux"),
            Some(&Value::Scalar(ScalarValue::Float64(6.0)))
        );
    }

    #[test]
    fn constant_expression() {
        let engine = VirtualTaQLColumnEngine;
        let desc = make_col_desc("const_col", "42.5");
        let entry = make_plain_col_entry(0);

        let mut rows = vec![RecordValue::default(), RecordValue::default()];

        let ctx = VirtualContext {
            col_descs: &[desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 2,
        };

        engine.materialize(&ctx, &[(0, &entry)], &mut rows).unwrap();

        for row in &rows {
            assert_eq!(
                row.get("const_col"),
                Some(&Value::Scalar(ScalarValue::Float64(42.5)))
            );
        }
    }

    #[test]
    fn missing_keyword_errors() {
        let engine = VirtualTaQLColumnEngine;
        // Column desc without the expression keyword
        let desc = ColumnDescContents {
            class_name: String::new(),
            col_name: "bad_col".to_string(),
            comment: String::new(),
            data_manager_type: "VirtualTaQLColumn".to_string(),
            data_manager_group: "VirtualTaQLColumn".to_string(),
            data_type: CasacoreDataType::TpDouble,
            option: 0,
            nrdim: 0,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(PrimitiveType::Float64),
        };
        let entry = make_plain_col_entry(0);
        let mut rows = vec![RecordValue::default()];

        let ctx = VirtualContext {
            col_descs: &[desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 1,
        };

        let result = engine.materialize(&ctx, &[(0, &entry)], &mut rows);
        assert!(result.is_err());
    }

    #[test]
    fn quantity_expression_materializes_as_numeric_scalar() {
        let engine = VirtualTaQLColumnEngine;
        let desc = make_col_desc("speed", "1 'km/s'");
        let entry = make_plain_col_entry(0);
        let mut rows = vec![RecordValue::default()];
        let ctx = VirtualContext {
            col_descs: &[desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 1,
        };

        engine.materialize(&ctx, &[(0, &entry)], &mut rows).unwrap();
        assert_eq!(
            rows[0].get("speed"),
            Some(&Value::Scalar(ScalarValue::Float64(1.0)))
        );
    }

    #[test]
    fn parse_and_eval_errors_are_reported() {
        let engine = VirtualTaQLColumnEngine;
        let entry = make_plain_col_entry(0);
        let mut rows = vec![RecordValue::default()];

        let parse_desc = make_col_desc("bad_parse", "flux +");
        let parse_ctx = VirtualContext {
            col_descs: &[parse_desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 1,
        };
        assert!(
            engine
                .materialize(&parse_ctx, &[(0, &entry)], &mut rows)
                .is_err()
        );

        let eval_desc = make_col_desc("bad_eval", "missing_col + 1");
        let eval_ctx = VirtualContext {
            col_descs: &[eval_desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 1,
        };
        assert!(
            engine
                .materialize(&eval_ctx, &[(0, &entry)], &mut rows)
                .is_err()
        );
    }

    #[test]
    fn virtual_scalars_obey_declared_types() {
        let mut desc = make_col_desc("value", "0");
        let quantity = expr_value_to_value(
            &ExprValue::Quantity(casa_core::quanta::Quantity::new(2.5, "rad").unwrap()),
            &desc,
        )
        .unwrap();
        assert_eq!(quantity, Value::Scalar(ScalarValue::Float64(2.5)));

        for invalid in [
            ExprValue::Regex {
                pattern: "a.*".to_owned(),
                flags: "i".to_owned(),
            },
            ExprValue::Null,
            ExprValue::Int(1),
        ] {
            assert!(expr_value_to_value(&invalid, &desc).is_err());
        }
        for (kind, input, expected) in [
            (
                PrimitiveType::UInt8,
                ExprValue::Int(257),
                ScalarValue::UInt8(1),
            ),
            (
                PrimitiveType::Int16,
                ExprValue::Int(65535),
                ScalarValue::Int16(-1),
            ),
            (
                PrimitiveType::Float32,
                ExprValue::Float(256.000001),
                ScalarValue::Float32(256.0),
            ),
        ] {
            desc.primitive_type = Some(kind);
            assert_eq!(
                expr_value_to_value(&input, &desc).unwrap(),
                Value::Scalar(expected)
            );
        }
    }

    #[test]
    fn legacy_metadata_and_persisted_index_style_are_read() {
        let mut desc = make_col_desc("value", "flux[0]");
        let expression = desc.keywords.remove(EXPR_KEYWORD).unwrap();
        desc.keywords.upsert(LEGACY_EXPR_KEYWORD, expression);
        desc.keywords.upsert(
            STYLE_KEYWORD,
            Value::Scalar(ScalarValue::String("python".into())),
        );
        let entry = make_plain_col_entry(0);
        let mut rows = vec![RecordValue::new(vec![RecordField::new(
            "flux",
            Value::Array(casa_core::ArrayValue::from_f64_vec(vec![4.0, 8.0])),
        )])];
        let ctx = VirtualContext {
            col_descs: &[desc],
            table_keywords: None,
            rows: &rows.clone(),
            table_path: Path::new("/tmp/test"),
            nrrow: 1,
        };
        VirtualTaQLColumnEngine
            .materialize(&ctx, &[(0, &entry)], &mut rows)
            .unwrap();
        assert_eq!(
            rows[0].get("value"),
            Some(&Value::Scalar(ScalarValue::Float64(4.0)))
        );
    }

    #[test]
    fn array_declarations_reject_incompatible_shapes_and_types() {
        let values = taql::eval::ArrayValue {
            shape: vec![2, 1],
            data: vec![ExprValue::Float(1.0), ExprValue::Float(2.0)],
        };
        let mut desc = make_col_desc("value", "0");
        let err = expr_value_to_value(&ExprValue::Array(values.clone()), &desc).unwrap_err();
        assert!(err.contains("array result for a scalar column"), "{err}");
        desc.is_array = true;
        desc.nrdim = 2;
        desc.shape = vec![1, 2];
        let err = expr_value_to_value(&ExprValue::Array(values.clone()), &desc).unwrap_err();
        assert!(err.contains("does not match declared shape"), "{err}");
        desc.shape = vec![2, 1];
        desc.primitive_type = Some(PrimitiveType::Int32);
        let err = expr_value_to_value(&ExprValue::Array(values.clone()), &desc).unwrap_err();
        assert!(err.contains("incompatible element type"), "{err}");
        desc.primitive_type = Some(PrimitiveType::Float64);
        let err = expr_value_to_value(
            &ExprValue::MaskedArray(Box::new(values), vec![true, false]),
            &desc,
        )
        .unwrap_err();
        assert!(err.contains("masked result"), "{err}");
    }
}
