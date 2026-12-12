// SPDX-License-Identifier: LGPL-3.0-or-later
//! Standalone record expressions using the ordinary TaQL row evaluator.

use super::ast::{Expr, IndexStyle};
use super::eval::{EvalContext, ExprValue, eval_expr};
use super::{TaqlError, parser::Parser};
use casa_core::RecordValue;

/// A parsed expression reusable across standalone records. Fields act as
/// columns of a single row. There is no table or measures provider.
pub struct RecordExpression {
    style: IndexStyle,
    expression: Expr,
}

impl RecordExpression {
    /// Parse one expression, optionally prefixed by `USING STYLE PYTHON`.
    ///
    /// # Errors
    /// Invalid syntax or trailing input.
    pub fn parse(source: &str) -> Result<Self, TaqlError> {
        let (style, expression) = Parser::new(source).record_expression()?;
        Ok(Self { style, expression })
    }

    /// Evaluate against the supplied record without constructing a table.
    ///
    /// # Errors
    /// Propagates field lookup, type and expression errors.
    pub fn evaluate(&self, row: &RecordValue) -> Result<ExprValue, TaqlError> {
        eval_expr(
            &self.expression,
            &EvalContext {
                row,
                row_index: 0,
                style: self.style,
                measures: None,
            },
        )
    }

    /// Evaluate a scalar Boolean predicate.
    ///
    /// # Errors
    /// Propagates evaluation errors and rejects non-Boolean or array results.
    pub fn matches(&self, row: &RecordValue) -> Result<bool, TaqlError> {
        match self.evaluate(row)? {
            ExprValue::Bool(value) => Ok(value),
            _ => Err(TaqlError::TypeError {
                message: "expected a scalar Boolean record predicate".into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ascii::{AsciiInput, read_ascii};
    use crate::log_table::{CasaLogRecord, CasaPriority, LogFilterTaql};

    #[test]
    fn expressions_evaluate_imported_csv_and_whitespace_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observations");
        let expression = RecordExpression::parse("flux * 2.0").unwrap();
        let matches = RecordExpression::parse("flux > 1 && label == 'a,b'").unwrap();
        for separator in [" ", ","] {
            let input = "flux|label\nD|A\n1.5|\"a,b\"\n0.0|faint\n".replace('|', separator);
            std::fs::write(&path, input).unwrap();
            let table = read_ascii(
                &path,
                &AsciiInput {
                    header: None,
                    auto_header: false,
                    separator,
                    comment_marker: "",
                    first_line: 1,
                    last_line: -1,
                    column_names: &[],
                    data_types: &[],
                },
            )
            .unwrap();
            let row = table.row(0).unwrap();
            assert!(matches!(expression.evaluate(row).unwrap(), ExprValue::Float(v) if v == 3.0));
            assert!(expression.matches(row).is_err());
            assert!(matches.matches(row).unwrap());
            assert!(!matches.matches(table.row(1).unwrap()).unwrap());
        }
    }

    #[test]
    fn standalone_expressions_reject_trailing_input_and_unknown_fields() {
        for invalid in ["", "1 +", "1 2", "1 FROM observations", "1 `"] {
            assert!(RecordExpression::parse(invalid).is_err(), "{invalid}");
        }
        let missing = RecordExpression::parse("unknown_column + 1").unwrap();
        assert!(missing.evaluate(&RecordValue::default()).is_err());
    }

    #[test]
    fn log_predicate_uses_persisted_fields_and_requires_a_boolean() {
        let mut entry =
            CasaLogRecord::new(CasaPriority::Warn, "bad data\n", "gaincal").with_object_id("VLA");
        let filter = LogFilterTaql::parse(
            "TIME > 0 && PRIORITY == 'WARN' && MESSAGE == 'bad data' && LOCATION == 'gaincal' && OBJECT_ID == 'VLA'"
        ).unwrap();
        assert!(filter.matches(&entry).unwrap());
        entry.priority = CasaPriority::Info;
        assert!(!filter.matches(&entry).unwrap());
        assert!(
            LogFilterTaql::parse("TIME")
                .unwrap()
                .matches(&entry)
                .is_err()
        );
    }
}
