// SPDX-License-Identifier: LGPL-3.0-or-later
//! Infer virtual array shapes without evaluating the numerical expression.

use super::table_control::ColumnDescContents;
use super::{
    CompositeStorage, RetainedTableReadMetadata, StorageError, column_is_virtual,
    virtual_taql_column,
};
use crate::taql::ast::{Expr, IndexStyle, Literal};
use crate::taql::eval::{EvalContext, ExprValue, eval_expr};
use casa_core::{PrimitiveType, RecordValue, Value};
use std::path::Path;

type Shapes = Vec<Option<Vec<usize>>>;

enum ResultShape {
    Scalar,
    Array(Shapes),
}

fn unavailable() -> StorageError {
    StorageError::ArrayShapeUnavailable("VirtualTaQLColumn".into())
}

pub(super) fn shapes(
    path: &Path,
    metadata: &RetainedTableReadMetadata,
    desc: &ColumnDescContents,
    rows: &[usize],
) -> Result<Shapes, StorageError> {
    let calc = virtual_taql_column::parse_expression(desc)?;
    let ResultShape::Array(shapes) = infer(&calc.expr, path, metadata, rows, calc.style)? else {
        return Err(unavailable());
    };
    for shape in shapes.iter().flatten() {
        virtual_taql_column::validate_shape(shape, desc).map_err(StorageError::FormatMismatch)?;
    }
    Ok(shapes)
}

fn infer(
    expr: &Expr,
    path: &Path,
    metadata: &RetainedTableReadMetadata,
    rows: &[usize],
    style: IndexStyle,
) -> Result<ResultShape, StorageError> {
    use ResultShape::{Array, Scalar};
    let recurse = |operand| infer(operand, path, metadata, rows, style);
    match expr {
        Expr::Literal(_) => Ok(Scalar),
        Expr::ColumnRef(reference) if reference.table.is_none() => {
            let name = &reference.column;
            let table = &metadata.table_dat;
            let desc = table
                .table_desc
                .columns
                .iter()
                .find(|desc| desc.col_name == *name)
                .ok_or_else(unavailable)?;
            if !desc.is_array {
                return Ok(Scalar);
            }
            // Do not recursively evaluate another expression or follow a
            // potentially cyclic virtual dependency.
            if column_is_virtual(table, name) {
                return Err(unavailable());
            }
            CompositeStorage
                .plain_array_cell_shapes_uncached(path, metadata, name, rows)
                .map(Array)
        }
        // TaQL broadcasts scalars. Two arrays must conform at each row.
        Expr::Binary { left, right, .. } => match (recurse(left)?, recurse(right)?) {
            (Scalar, other) | (other, Scalar) => Ok(other),
            (Array(a), Array(b)) if a == b => Ok(Array(a)),
            _ => Err(unavailable()),
        },
        Expr::ArrayLiteral(items) if items.iter().all(|item| matches!(item, Expr::Literal(_))) => {
            Ok(Array(vec![Some(vec![items.len()]); rows.len()]))
        }
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("array") && args.len() > 1 =>
        {
            let mut shapes = vec![Vec::with_capacity(args.len() - 1); rows.len()];
            for axis in &args[1..] {
                if let Expr::Literal(Literal::Int(n)) = axis {
                    let extent = usize::try_from(*n).map_err(|_| unavailable())?;
                    for shape in &mut shapes {
                        shape.push(extent);
                    }
                } else {
                    let extents = integer_rows(axis, style, path, &metadata.table_dat, rows)?;
                    for (shape, n) in shapes.iter_mut().zip(extents) {
                        shape.push(usize::try_from(n).map_err(|_| unavailable())?);
                    }
                }
            }
            Ok(Array(shapes.into_iter().map(Some).collect()))
        }
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("transpose") && args.len() == 1 =>
        {
            let Array(mut shapes) = recurse(&args[0])? else {
                return Err(unavailable());
            };
            for shape in shapes.iter_mut().flatten() {
                shape.reverse();
            }
            Ok(Array(shapes))
        }
        _ => Err(unavailable()),
    }
}

/// Evaluate only scalar arithmetic, sharing TaQL's row numbering, type
/// conversions and evaluation rules. Never follow virtual dependencies.
fn integer_rows(
    expr: &Expr,
    style: IndexStyle,
    path: &Path,
    table: &super::TableDatContents,
    rows: &[usize],
) -> Result<Vec<i64>, StorageError> {
    let mut records = vec![RecordValue::new(vec![]); rows.len()];
    let mut pending = vec![expr];
    while let Some(node) = pending.pop() {
        match node {
            Expr::Literal(Literal::Int(_)) => {}
            Expr::Unary { operand, .. } => pending.push(operand),
            Expr::Binary { left, right, .. } => {
                pending.push(left);
                pending.push(right);
            }
            Expr::FunctionCall { name, args }
                if args.is_empty()
                    && (name.eq_ignore_ascii_case("rownr")
                        || name.eq_ignore_ascii_case("rownumber")) => {}
            Expr::ColumnRef(reference) if reference.table.is_none() => {
                let name = &reference.column;
                if records.first().is_some_and(|r| r.get(name).is_some()) {
                    continue;
                }
                let desc = table
                    .table_desc
                    .columns
                    .iter()
                    .find(|d| d.col_name == *name)
                    .ok_or_else(unavailable)?;
                if desc.is_array
                    || desc.is_record()
                    || desc.require_primitive_type()? == PrimitiveType::String
                {
                    return Err(unavailable());
                }
                let values = CompositeStorage
                    .selected_stored_scalars(path, table, name, rows, true)?
                    .ok_or_else(unavailable)?;
                for (record, value) in records.iter_mut().zip(values) {
                    record.upsert(name, Value::Scalar(value.ok_or_else(unavailable)?));
                }
            }
            _ => return Err(unavailable()),
        }
    }
    rows.iter()
        .zip(records)
        .map(|(&row_index, row)| {
            let ctx = EvalContext {
                row: &row,
                row_index,
                style,
                measures: None,
            };
            match eval_expr(expr, &ctx) {
                Ok(ExprValue::Int(n)) => Ok(n),
                _ => Err(unavailable()),
            }
        })
        .collect()
}

pub(super) fn indexed_rows(
    path: &Path,
    table: &super::TableDatContents,
    column: &str,
    rows: &[usize],
) -> Result<Vec<usize>, StorageError> {
    let desc = table
        .table_desc
        .columns
        .iter()
        .find(|d| d.col_name == column)
        .ok_or_else(unavailable)?;
    let calc = virtual_taql_column::parse_expression(desc)?;
    Ok(integer_rows(&calc.expr, calc.style, path, table, rows)?
        .into_iter()
        .map(|n| n as usize)
        .collect())
}
