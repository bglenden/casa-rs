// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical first-row search for MeasurementSet time defaults.

use casa_core::{RecordField, RecordValue, Value};

use super::TaqlError;
use super::ast::{BinaryOp, Expr, SelectStatement, UnaryOp};
use super::eval::{EvalContext, eval_expr};

/// Find the first physical row satisfying a prepared selection's WHERE
/// expression. This is used for MeasurementSet time defaults, for which
/// ORDER BY and LIMIT are not part of the selection grammar.
/// # Errors
/// The predicate cannot be prepared or evaluated for a candidate row.
#[doc(hidden)]
pub fn first_matching_row(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<Option<usize>, TaqlError> {
    let Some(mut predicate) = sel.where_clause.clone() else {
        return Ok((table.row_count() > 0).then_some(0));
    };
    super::mscal_lookup::bind(&mut predicate, table, sel.style)?;
    super::mscal_help::fold_filter(&mut predicate, table, sel.style)?;
    let mut indices = Vec::new();
    let scalar_guard = super::type_check::check_guard(&predicate, table, |i| indices.push(i))?;
    let columns = table.schema().map(|schema| {
        if !scalar_guard {
            indices.clear();
            if collect_filter_columns(&mut predicate, schema, &mut indices).is_err() {
                return schema.columns().iter().collect();
            }
        }
        // Preserve schema read order and read repeated references only once.
        indices.sort_unstable();
        indices.dedup();
        indices
            .into_iter()
            .map(|i| &schema.columns()[i])
            .collect::<Vec<_>>()
    });
    for row_index in 0..table.row_count() {
        let row;
        let fields = if let Some(columns) = &columns {
            row = read_expression_row(table, row_index, columns)?;
            &row
        } else {
            table
                .row_accessor()
                .row(row_index)
                .map_err(|error| TaqlError::Table(error.to_string()))?
        };
        let context = EvalContext {
            row: fields,
            row_index,
            style: sel.style,
            measures: table.measures_provider(),
        };
        if matches_where(&predicate, &context, scalar_guard)? {
            return Ok(Some(row_index));
        }
    }
    Ok(None)
}

// Bound row functions and UDFs can inspect the entire row.
fn collect_filter_columns(
    expr: &mut Expr,
    schema: &crate::TableSchema,
    indices: &mut Vec<usize>,
) -> Result<(), ()> {
    match expr {
        Expr::ColumnRef(column) => indices.extend(schema.column_index(&column.column)),
        Expr::BoundRowFunction(_) => return Err(()),
        Expr::FunctionCall { name, .. } if super::functions::has_udf(name) => return Err(()),
        _ => {}
    }
    expr.try_for_each_child_mut(&mut |child| collect_filter_columns(child, schema, indices))
}

fn read_expression_row(
    table: &crate::Table,
    row_index: usize,
    columns: &[&crate::ColumnSchema],
) -> Result<RecordValue, TaqlError> {
    use crate::ColumnType;
    let convert_error = |error: crate::TableError| TaqlError::Table(error.to_string());
    let fields = columns
        .iter()
        .map(|column| {
            let name = column.name();
            let accessor = table.column_accessor(name).map_err(convert_error)?;
            let value = match column.column_type() {
                ColumnType::Scalar => accessor
                    .scalar_cells_owned_for_rows(&[row_index])
                    .map_err(convert_error)?
                    .pop()
                    .flatten()
                    .map(Value::Scalar),
                ColumnType::Array(_) => accessor
                    .array_cells_owned_uncached(&[row_index])
                    .map_err(convert_error)?
                    .pop()
                    .flatten()
                    .map(Value::Array),
                ColumnType::Record => Some(Value::Record(
                    accessor.record_cell(row_index).map_err(convert_error)?,
                )),
            };
            Ok(value.map(|value| RecordField {
                name: name.into(),
                value,
            }))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordValue::new(fields.into_iter().flatten().collect()))
}

pub(super) fn matches_where(
    expr: &Expr,
    context: &EvalContext<'_>,
    scalar_guard: bool,
) -> Result<bool, TaqlError> {
    let matches = |child| matches_where(child, context, scalar_guard);
    match expr {
        // First-row searches also accept dynamic predicates. Negating the
        // WHERE truth value of a nullable operand would turn NULL into true.
        Expr::Unary {
            op: UnaryOp::Not,
            operand,
        } if scalar_guard => Ok(!matches(operand)?),
        Expr::Binary {
            left,
            op: BinaryOp::Or,
            right,
        } => Ok(matches(left)? || matches(right)?),
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => Ok(matches(left)? && matches(right)?),
        _ => eval_expr(expr, context)?.to_bool(),
    }
}
