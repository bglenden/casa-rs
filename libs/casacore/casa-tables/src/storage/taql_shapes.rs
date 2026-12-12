// SPDX-License-Identifier: LGPL-3.0-or-later
//! Infer virtual array shapes without evaluating the numerical expression.

use super::table_control::ColumnDescContents;
use super::{
    CompositeStorage, RetainedTableReadMetadata, StorageError, column_manager_type,
    virtual_taql_column,
};
use crate::taql::ast::{Expr, IndexElement, IndexStyle, Literal};
use crate::taql::eval::{EvalContext, ExprValue, eval_expr};
use crate::taql::functions::array::{element_count, extent};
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
    ShapeReader {
        path,
        metadata,
        rows,
        cache: Default::default(),
    }
    .column(desc)
}

struct ShapeReader<'a> {
    path: &'a Path,
    metadata: &'a RetainedTableReadMetadata,
    rows: &'a [usize],
    // A pending entry marks the current dependency path. Shared expressions
    // are resolved only once per selected batch.
    cache: std::collections::HashMap<String, Option<Shapes>>,
}

impl ShapeReader<'_> {
    fn column(&mut self, desc: &ColumnDescContents) -> Result<Shapes, StorageError> {
        if let Some(entry) = self.cache.get(&desc.col_name) {
            return entry.clone().ok_or_else(unavailable);
        }
        let root = self.cache.is_empty();
        self.cache.insert(desc.col_name.clone(), None);
        let calc = virtual_taql_column::parse_expression(desc)?;
        let ResultShape::Array(shapes) = self.infer(&calc.expr, calc.style)? else {
            return Err(unavailable());
        };
        for shape in shapes.iter().flatten() {
            virtual_taql_column::validate_shape(shape, desc)
                .map_err(StorageError::FormatMismatch)?;
        }
        if !root {
            self.cache
                .insert(desc.col_name.clone(), Some(shapes.clone()));
        }
        Ok(shapes)
    }

    fn infer(&mut self, expr: &Expr, style: IndexStyle) -> Result<ResultShape, StorageError> {
        let (path, metadata, rows) = (self.path, self.metadata, self.rows);
        use ResultShape::{Array, Scalar};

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
                if column_manager_type(table, name) == Some("VirtualTaQLColumn") {
                    return self.column(desc).map(Array);
                }
                CompositeStorage
                    .stored_operand_shapes(path, metadata, name, rows)
                    .map(Array)
            }
            Expr::Unary { operand, .. } => self.infer(operand, style),
            Expr::ArrayIndex { array, indices } => {
                let Array(mut shapes) = self.infer(array, style)? else {
                    return Err(unavailable());
                };
                let bounds = indices
                    .iter()
                    .flat_map(|index| match index {
                        IndexElement::Single(expr) => [Some(expr), None, None],
                        IndexElement::Slice { start, end, step } => {
                            [start.as_ref(), end.as_ref(), step.as_ref()]
                        }
                    })
                    .flatten()
                    .collect();
                let records = scalar_records(bounds, path, &metadata.table_dat, rows)?;
                let empty = RecordValue::default();
                for (slot, (&row_index, shape)) in rows.iter().zip(&mut shapes).enumerate() {
                    let Some(shape) = shape else { continue };
                    let ctx = EvalContext {
                        row: records.get(slot).unwrap_or(&empty),
                        row_index,
                        style,
                        measures: None,
                    };
                    *shape = crate::taql::eval::slice_shape(shape, indices, &ctx)
                        .filter(|dims| !dims.is_empty())
                        .ok_or_else(unavailable)?;
                }
                Ok(Array(shapes))
            }
            // TaQL broadcasts scalars. Two arrays must conform at each row.
            Expr::Binary { left, right, .. } => {
                match (self.infer(left, style)?, self.infer(right, style)?) {
                    (Scalar, other) | (other, Scalar) => Ok(other),
                    (Array(a), Array(b)) if a == b => Ok(Array(a)),
                    _ => Err(unavailable()),
                }
            }
            Expr::ArrayLiteral(items)
                if items.iter().all(|item| matches!(item, Expr::Literal(_))) =>
            {
                Ok(Array(vec![Some(vec![items.len()]); rows.len()]))
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("array") && args.len() > 1 =>
            {
                self.constructed_shapes(&args[1..], style).map(Array)
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("shape") && args.len() == 1 =>
            {
                let Array(mut shapes) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                for shape in shapes.iter_mut().flatten() {
                    let rank = shape.len();
                    shape.clear();
                    shape.push(rank);
                }
                Ok(Array(shapes))
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("transpose") && args.len() == 1 =>
            {
                let Array(mut shapes) = self.infer(&args[0], style)? else {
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
    fn constructed_shapes(
        &mut self,
        axes: &[Expr],
        style: IndexStyle,
    ) -> Result<Shapes, StorageError> {
        let axes = match axes {
            [Expr::FunctionCall { name, args }]
                if name.eq_ignore_ascii_case("shape") && args.len() == 1 =>
            {
                let ResultShape::Array(shapes) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                return Ok(shapes);
            }
            [Expr::ArrayLiteral(items)] => items.as_slice(),
            axes => axes,
        };
        let mut shapes = vec![Vec::with_capacity(axes.len()); self.rows.len()];
        for axis in axes {
            if let Expr::Literal(Literal::Int(n)) = axis {
                let size = extent(*n).map_err(StorageError::FormatMismatch)?;
                for shape in &mut shapes {
                    shape.push(size);
                }
            } else {
                let extents =
                    integer_rows(axis, style, self.path, &self.metadata.table_dat, self.rows)?;
                for (shape, n) in shapes.iter_mut().zip(extents) {
                    shape.push(extent(n).map_err(StorageError::FormatMismatch)?);
                }
            }
        }
        for shape in &shapes {
            element_count(shape).map_err(StorageError::FormatMismatch)?;
        }
        Ok(shapes.into_iter().map(Some).collect())
    }
}

/// Load only stored scalar operands, once per column for all bounds. Literal
/// and row-number expressions need no per-row records.
fn scalar_records(
    mut pending: Vec<&Expr>,
    path: &Path,
    table: &super::TableDatContents,
    rows: &[usize],
) -> Result<Vec<RecordValue>, StorageError> {
    let mut records = Vec::<RecordValue>::new();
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
                records.resize_with(rows.len(), RecordValue::default);
                for (record, value) in records.iter_mut().zip(values) {
                    record.upsert(name, Value::Scalar(value.ok_or_else(unavailable)?));
                }
            }
            _ => return Err(unavailable()),
        }
    }
    Ok(records)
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
    let records = scalar_records(vec![expr], path, table, rows)?;
    let empty = RecordValue::default();
    rows.iter()
        .enumerate()
        .map(|(slot, &row_index)| {
            let ctx = EvalContext {
                row: records.get(slot).unwrap_or(&empty),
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
