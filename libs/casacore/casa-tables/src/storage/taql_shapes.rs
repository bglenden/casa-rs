// SPDX-License-Identifier: LGPL-3.0-or-later
//! Infer virtual array shapes without evaluating the numerical expression.

use super::table_control::ColumnDescContents;
use super::{
    CompositeStorage, RetainedTableReadMetadata, StorageError, column_manager_type,
    virtual_taql_column,
};
use crate::taql::ast::{Expr, IndexElement, IndexStyle, Literal};
use crate::taql::eval::{EvalContext, ExprValue, eval_expr};
use crate::taql::functions::array::{axis_extent, element_count};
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

// Table cells do not carry masks. A mask introduced inside a TaQL
// expression can change the length of flatten() until explicitly removed.
fn may_have_mask(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args } => match name.to_ascii_lowercase().as_str() {
            "marray" | "negatemask" => true,
            "arraydata" | "getarrdata" | "arraymask" | "getarrmask" | "shape" | "flatten"
            | "arrayflatten" => false,
            _ => args.iter().any(may_have_mask),
        },
        Expr::Unary { operand, .. } | Expr::ArrayIndex { array: operand, .. } => {
            may_have_mask(operand)
        }
        Expr::Binary { left, right, .. } => may_have_mask(left) || may_have_mask(right),
        _ => false,
    }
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
            Expr::FunctionCall { name, .. } if crate::taql::functions::has_udf(name) => {
                Err(unavailable())
            }
            Expr::FunctionCall { name, args }
                if args.is_empty()
                    && (name.eq_ignore_ascii_case("rownr")
                        || name.eq_ignore_ascii_case("rownumber")) =>
            {
                Ok(Scalar)
            }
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
                if name.eq_ignore_ascii_case("iif") && args.len() == 3 =>
            {
                self.conditional_shape(args, style)
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("array") && args.len() > 1 =>
            {
                self.constructed_shapes(&args[1..], style, None).map(Array)
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("resize") && args.len() > 1 =>
            {
                let Array(input) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                self.constructed_shapes(&args[1..], style, Some(&input))
                    .map(Array)
            }
            Expr::FunctionCall { name, args }
                if args.len() == 2
                    && matches!(
                        name.to_ascii_lowercase().as_str(),
                        "marray" | "replacemasked" | "replaceunmasked"
                    ) =>
            {
                let Array(data) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                match self.infer(&args[1], style)? {
                    Array(other) if data == other => Ok(Array(data)),
                    Scalar if !name.eq_ignore_ascii_case("marray") => Ok(Array(data)),
                    _ => Err(unavailable()),
                }
            }
            Expr::FunctionCall { name, args } if args.len() == 1 => {
                let function = name.to_ascii_lowercase();
                if matches!(
                    function.as_str(),
                    "sin"
                        | "cos"
                        | "tan"
                        | "asin"
                        | "acos"
                        | "atan"
                        | "sinh"
                        | "cosh"
                        | "tanh"
                        | "exp"
                        | "log"
                        | "ln"
                        | "log10"
                        | "sqrt"
                        | "abs"
                        | "floor"
                        | "ceil"
                        | "round"
                        | "real"
                        | "float"
                        | "double"
                        | "imag"
                ) {
                    return self.infer(&args[0], style);
                }
                if !matches!(
                    function.as_str(),
                    "shape"
                        | "transpose"
                        | "areverse"
                        | "arraydata"
                        | "getarrdata"
                        | "arraymask"
                        | "getarrmask"
                        | "negatemask"
                        | "flatten"
                        | "arrayflatten"
                        | "diagonal"
                ) {
                    return Err(unavailable());
                }
                let Array(mut shapes) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                if matches!(function.as_str(), "flatten" | "arrayflatten")
                    && may_have_mask(&args[0])
                {
                    return Err(unavailable());
                }
                for dims in shapes.iter_mut().flatten() {
                    match function.as_str() {
                        "transpose" => dims.reverse(),
                        "shape" => *dims = vec![dims.len()],
                        "flatten" | "arrayflatten" => {
                            *dims = vec![element_count(dims).map_err(StorageError::FormatMismatch)?]
                        }
                        "diagonal" => {
                            *dims = crate::taql::functions::array::diagonal_shape(dims)
                                .map_err(StorageError::FormatMismatch)?
                        }
                        _ => (),
                    }
                }
                Ok(Array(shapes))
            }
            _ => Err(unavailable()),
        }
    }

    fn conditional_shape(
        &mut self,
        args: &[Expr],
        style: IndexStyle,
    ) -> Result<ResultShape, StorageError> {
        use ResultShape::{Array, Scalar};
        let condition = self.infer(&args[0], style)?;
        let yes = self.infer(&args[1], style)?;
        let no = self.infer(&args[2], style)?;
        if let Array(flags) = condition {
            for branch in [&yes, &no] {
                if let Array(shapes) = branch
                    && shapes != &flags
                {
                    return Err(unavailable());
                }
            }
            return Ok(Array(flags));
        }
        match (yes, no) {
            (Scalar, other) | (other, Scalar) => Ok(other),
            (Array(mut yes), Array(no)) => {
                if yes != no {
                    // Only a scalar predicate can choose between shapes.
                    // Never read flag or visibility arrays to make that choice.
                    let flags = scalar_rows(
                        &args[0],
                        style,
                        self.path,
                        &self.metadata.table_dat,
                        self.rows,
                        |v| v.to_bool().ok(),
                    )?;
                    for ((dest, other), keep) in yes.iter_mut().zip(no).zip(flags) {
                        if !keep {
                            *dest = other;
                        }
                    }
                }
                Ok(Array(yes))
            }
        }
    }

    fn axis_values(&mut self, axis: &Expr, style: IndexStyle) -> Result<Vec<i64>, StorageError> {
        if let Expr::FunctionCall { name, args } = axis
            && args.len() == 1
            && matches!(
                name.to_ascii_lowercase().as_str(),
                "ndim" | "nelements" | "count"
            )
            && !crate::taql::functions::has_udf(name)
        {
            let name = name.to_ascii_lowercase();
            let ResultShape::Array(shapes) = self.infer(&args[0], style)? else {
                return Err(unavailable());
            };
            return shapes
                .into_iter()
                .map(|dims| {
                    let dims = dims.ok_or_else(unavailable)?;
                    match crate::taql::functions::array::inspect(&name, Some(&dims))
                        .map_err(StorageError::FormatMismatch)?
                    {
                        ExprValue::Int(value) => Ok(value),
                        _ => Err(unavailable()),
                    }
                })
                .collect();
        }
        integer_rows(axis, style, self.path, &self.metadata.table_dat, self.rows)
    }

    fn constructed_shapes(
        &mut self,
        axes: &[Expr],
        style: IndexStyle,
        input: Option<&Shapes>,
    ) -> Result<Shapes, StorageError> {
        let axes = match axes {
            [Expr::FunctionCall { name, args }]
                if name.eq_ignore_ascii_case("shape")
                    && args.len() == 1
                    && !crate::taql::functions::has_udf(name) =>
            {
                let ResultShape::Array(shapes) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                return Ok(shapes);
            }
            [Expr::ArrayLiteral(items)] => items.as_slice(),
            axes => axes,
        };
        let mut shapes = (0..self.rows.len())
            .map(|_| Vec::with_capacity(axes.len()))
            .collect::<Vec<_>>();
        for (index, axis) in axes.iter().enumerate() {
            let values = match axis {
                Expr::Literal(Literal::Int(_)) => Vec::new(),
                _ => self.axis_values(axis, style)?,
            };
            for (slot, shape) in shapes.iter_mut().enumerate() {
                let original = match input {
                    Some(rows) => Some(rows[slot].as_deref().ok_or_else(unavailable)?),
                    None => None,
                };
                let n = match axis {
                    Expr::Literal(Literal::Int(n)) => *n,
                    _ => values[slot],
                };
                shape.push(axis_extent(n, index, original).map_err(StorageError::FormatMismatch)?);
            }
        }
        for shape in &shapes {
            element_count(shape).map_err(StorageError::FormatMismatch)?;
        }
        Ok(shapes.into_iter().map(Some).collect())
    }
}

/// Validate a scalar-only expression before evaluating any of its inputs.
/// Array-valued operands must never enter the shape reader's evaluator.
fn scalar_columns<'a>(
    mut pending: Vec<&Expr>,
    table: &'a super::TableDatContents,
) -> Result<Vec<&'a ColumnDescContents>, StorageError> {
    let mut columns = Vec::new();
    while let Some(node) = pending.pop() {
        match node {
            Expr::Literal(Literal::Int(_) | Literal::Float(_) | Literal::Bool(_)) => {}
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
                columns.push(desc);
            }
            _ => return Err(unavailable()),
        }
    }
    Ok(columns)
}

/// Visit virtual scalar dependencies in postorder. A shared operand is
/// loaded once per batch. Literal and row-number expressions need no records.
fn scalar_records(
    expressions: Vec<&Expr>,
    path: &Path,
    table: &super::TableDatContents,
    rows: &[usize],
) -> Result<Vec<RecordValue>, StorageError> {
    enum Step<'a> {
        Visit(&'a ColumnDescContents),
        Evaluate(&'a ColumnDescContents, Box<crate::taql::ast::CalcStatement>),
    }
    let mut pending = scalar_columns(expressions, table)?
        .into_iter()
        .map(Step::Visit)
        .collect::<Vec<_>>();
    let mut active = std::collections::HashSet::new();
    let mut records = Vec::<RecordValue>::new();
    if pending.is_empty() || rows.is_empty() {
        return Ok(records);
    }
    records.resize_with(rows.len(), RecordValue::default);
    while let Some(step) = pending.pop() {
        match step {
            Step::Visit(desc) => {
                let name = desc.col_name.as_str();
                if records[0].get(name).is_some() {
                    continue;
                }
                if column_manager_type(table, name) == Some("VirtualTaQLColumn") {
                    if !active.insert(name) {
                        return Err(unavailable());
                    }
                    let calc = virtual_taql_column::parse_expression(desc)?;
                    let inputs = scalar_columns(vec![&calc.expr], table)?;
                    pending.push(Step::Evaluate(desc, Box::new(calc)));
                    pending.extend(inputs.into_iter().map(Step::Visit));
                } else {
                    let values = CompositeStorage
                        .selected_stored_scalars(path, table, name, rows, true)?
                        .ok_or_else(unavailable)?;
                    for (record, value) in records.iter_mut().zip(values) {
                        record.upsert(name, Value::Scalar(value.ok_or_else(unavailable)?));
                    }
                }
            }
            Step::Evaluate(desc, calc) => {
                for (record, &row_index) in records.iter_mut().zip(rows) {
                    let ctx = EvalContext {
                        row: record,
                        row_index,
                        style: calc.style,
                        measures: None,
                    };
                    let expr = eval_expr(&calc.expr, &ctx).map_err(|_| unavailable())?;
                    let value = virtual_taql_column::expr_value_to_value(&expr, desc)
                        .map_err(StorageError::FormatMismatch)?;
                    record.upsert(&desc.col_name, value);
                }
                active.remove(desc.col_name.as_str());
            }
        }
    }
    Ok(records)
}

fn integer_rows(
    expr: &Expr,
    style: IndexStyle,
    path: &Path,
    table: &super::TableDatContents,
    rows: &[usize],
) -> Result<Vec<i64>, StorageError> {
    scalar_rows(expr, style, path, table, rows, |v| match v {
        ExprValue::Int(n) => Some(n),
        _ => None,
    })
}

fn scalar_rows<T>(
    expr: &Expr,
    style: IndexStyle,
    path: &Path,
    table: &super::TableDatContents,
    rows: &[usize],
    convert: impl Fn(ExprValue) -> Option<T>,
) -> Result<Vec<T>, StorageError> {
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
            convert(eval_expr(expr, &ctx).map_err(|_| unavailable())?).ok_or_else(unavailable)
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
