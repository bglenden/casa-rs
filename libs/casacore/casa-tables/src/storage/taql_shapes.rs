// SPDX-License-Identifier: LGPL-3.0-or-later
//! Infer virtual array shapes without evaluating the numerical expression.

use super::table_control::ColumnDescContents;
use super::{
    CompositeStorage, RetainedTableReadMetadata, StorageError, column_is_virtual,
    virtual_taql_column,
};
use crate::taql::ast::{Expr, Literal};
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
    let ResultShape::Array(shapes) = infer(&calc.expr, path, metadata, rows)? else {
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
) -> Result<ResultShape, StorageError> {
    use ResultShape::{Array, Scalar};
    let recurse = |operand| infer(operand, path, metadata, rows);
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
            let shape = args[1..]
                .iter()
                .map(|axis| match axis {
                    Expr::Literal(Literal::Int(n)) => {
                        usize::try_from(*n).map_err(|_| unavailable())
                    }
                    _ => Err(unavailable()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Array(vec![Some(shape); rows.len()]))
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
