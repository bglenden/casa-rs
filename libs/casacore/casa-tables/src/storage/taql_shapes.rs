// SPDX-License-Identifier: LGPL-3.0-or-later
//! Infer virtual array shapes without evaluating the numerical expression.

use super::table_control::ColumnDescContents;
use super::{
    CompositeStorage, RetainedTableReadMetadata, StorageError, column_manager_type,
    virtual_taql_column,
};
use crate::taql::ast::{BinaryOp, Expr, IndexElement, IndexStyle, Literal};
use crate::taql::eval::{EvalContext, ExprValue, eval_expr};
use crate::taql::functions::FloatTest;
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
        grant: None,
        path,
        metadata,
        rows,
        counts: Default::default(),
        cache: Default::default(),
    }
    .column(desc)
}

/// Retry inference with permission to reduce a single stored Boolean cell.
/// A refused grant unwinds inference before the selected read takes place.
pub(crate) fn probe_content(
    path: &Path,
    metadata: &RetainedTableReadMetadata,
    column: &str,
    row: usize,
    grant: &mut dyn FnMut(usize) -> bool,
) -> Result<Option<bool>, StorageError> {
    let table = &metadata.table_dat;
    if column_manager_type(table, column) != Some("VirtualTaQLColumn") {
        return Ok(None);
    }
    let desc = table
        .table_desc
        .columns
        .iter()
        .find(|d| d.col_name == column && d.is_array)
        .ok_or_else(unavailable)?;
    let mut reader = ShapeReader {
        path,
        metadata,
        rows: &[row],
        grant: Some(grant),
        counts: Default::default(),
        cache: Default::default(),
    };
    match reader.column(desc) {
        Ok(mut shapes) => Ok(shapes
            .pop()
            .map(|shape| shape.is_some_and(|dims| !dims.is_empty() && !dims.contains(&0)))),
        Err(StorageError::ArrayShapeUnavailable(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

struct ShapeReader<'a, 'g> {
    grant: Option<&'g mut dyn FnMut(usize) -> bool>,
    // Only a single-row granted probe reads cells. Keep counts, never cells.
    counts: Vec<(Expr, IndexStyle, (usize, usize))>,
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
            | "arrayflatten" | "any" | "all" | "ntrue" | "nfalse" | "ndim" | "nelements"
            | "count" => false,
            _ => args.iter().any(may_have_mask),
        },
        Expr::Unary { operand, .. } | Expr::ArrayIndex { array: operand, .. } => {
            may_have_mask(operand)
        }
        Expr::Binary { left, right, .. } => may_have_mask(left) || may_have_mask(right),
        _ => false,
    }
}

/// A comparison with a scalar does not require a materialized Bool
/// array. Compare in the original operand order with TaQL scalar semantics.
struct Comparison {
    op: BinaryOp,
    value: Threshold,
    reversed: bool,
}

enum Threshold {
    Integer(i64),
    Real(f64),
}

enum MaskPredicate {
    Comparison(Comparison),
    Classify(FloatTest),
}

impl MaskPredicate {
    fn operand<'a>(
        expr: &'a Expr,
        reader: &ShapeReader<'_, '_>,
        style: IndexStyle,
    ) -> Result<(&'a str, Option<Self>), StorageError> {
        use BinaryOp::*;
        let table = &reader.metadata.table_dat;
        let array = |name: &str| {
            table
                .table_desc
                .columns
                .iter()
                .any(|d| d.col_name == name && d.is_array)
        };
        let (column, comparison) = match expr {
            Expr::ColumnRef(reference) => (reference, None),
            Expr::FunctionCall { name, args } if !crate::taql::functions::has_udf(name) => {
                let [Expr::ColumnRef(c)] = args.as_slice() else {
                    return Err(unavailable());
                };
                let test = FloatTest::parse(&name.to_ascii_lowercase()).ok_or_else(unavailable)?;
                (c, Some(Self::Classify(test)))
            }
            Expr::Binary { left, op, right } if matches!(op, Eq | Ne | Lt | Le | Gt | Ge) => {
                let (column, scalar, reversed) = match (left.as_ref(), right.as_ref()) {
                    (Expr::ColumnRef(c), v) if array(&c.column) => (c, v, false),
                    (v, Expr::ColumnRef(c)) if array(&c.column) => (c, v, true),
                    _ => return Err(unavailable()),
                };
                // Validate every scalar dependency before reading either operand.
                // A second array cannot enter the scalar evaluator.
                let value = scalar_rows(
                    scalar,
                    style,
                    reader.path,
                    table,
                    reader.rows,
                    |v| match v {
                        ExprValue::Int(n) => Some(Threshold::Integer(n)),
                        ExprValue::Float(n) => Some(Threshold::Real(n)),
                        _ => None,
                    },
                )?
                .pop()
                .ok_or_else(unavailable)?;
                (
                    column,
                    Some(Self::Comparison(Comparison {
                        op: *op,
                        value,
                        reversed,
                    })),
                )
            }
            _ => return Err(unavailable()),
        };
        if column.table.is_some() {
            return Err(unavailable());
        }
        Ok((&column.column, comparison))
    }

    fn count(&self, array: &casa_core::ArrayValue) -> Result<usize, StorageError> {
        use casa_core::ArrayValue as A;
        let test = match self {
            Self::Comparison(cmp) => return cmp.count(array),
            Self::Classify(test) => test,
        };
        Ok(match array {
            A::Float32(a) => a.iter().filter(|&&v| test.real(v.into())).count(),
            A::Float64(a) => a.iter().filter(|&&v| test.real(v)).count(),
            A::Complex32(a) => a
                .iter()
                .filter(|v| test.complex(v.re.into(), v.im.into()))
                .count(),
            A::Complex64(a) => a.iter().filter(|v| test.complex(v.re, v.im)).count(),
            _ => return Err(unavailable()),
        })
    }
}

impl Comparison {
    fn count(&self, array: &casa_core::ArrayValue) -> Result<usize, StorageError> {
        use casa_core::ArrayValue as A;
        use std::cmp::Ordering;
        let hit = |order: Option<Ordering>| {
            crate::taql::eval::predicate_matches(
                self.op,
                if self.reversed {
                    order.map(Ordering::reverse)
                } else {
                    order
                },
            )
        };
        let threshold = match self.value {
            Threshold::Integer(n) => n as f64,
            Threshold::Real(n) => n,
        };
        let real = |v: f64| hit(v.partial_cmp(&threshold));
        // Keep both integers exact, even beyond the 53-bit f64 mantissa.
        let integer = |v: i64| match self.value {
            Threshold::Integer(n) => hit(Some(v.cmp(&n))),
            Threshold::Real(_) => real(v as f64),
        };
        Ok(match array {
            A::Float32(a) => a.iter().filter(|&&v| real(v.into())).count(),
            A::Float64(a) => a.iter().filter(|&&v| real(v)).count(),
            A::Int32(a) => a.iter().filter(|&&v| integer(v.into())).count(),
            A::Int16(a) => a.iter().filter(|&&v| integer(v.into())).count(),
            A::Int64(a) => a.iter().filter(|&&v| integer(v)).count(),
            A::UInt8(a) => a.iter().filter(|&&v| integer(v.into())).count(),
            A::UInt16(a) => a.iter().filter(|&&v| integer(v.into())).count(),
            A::UInt32(a) => a.iter().filter(|&&v| integer(v.into())).count(),
            _ => return Err(unavailable()),
        })
    }
}

// Scalar-only bounds can share a single batched record read. An array
// inspection nested in arithmetic needs the selected operand shapes first.
fn inspects_array(expr: &Expr) -> bool {
    match expr {
        Expr::ArrayIndex { .. } => true,
        Expr::FunctionCall { args, .. } => !args.is_empty(),
        Expr::Unary { operand, .. } => inspects_array(operand),
        Expr::Binary { left, right, .. } => inspects_array(left) || inspects_array(right),
        _ => false,
    }
}

impl ShapeReader<'_, '_> {
    fn column(&mut self, desc: &ColumnDescContents) -> Result<Shapes, StorageError> {
        if let Some(entry) = self.cache.get(&desc.col_name) {
            return entry.clone().ok_or_else(unavailable);
        }
        let root = self.cache.is_empty();
        self.cache.insert(desc.col_name.clone(), None);
        let calc = virtual_taql_column::parse_expression(desc)?;
        if may_have_mask(&calc.expr) {
            return Err(unavailable());
        }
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

        if let Expr::FunctionCall { name, args } = expr
            && args.len() == 2
            && !crate::taql::functions::has_udf(name)
            && let Some(reduction) =
                crate::taql::functions::reductions::Reduction::parse(&name.to_ascii_lowercase())
        {
            let Array(mut shapes) = self.infer(&args[0], style)? else {
                return Err(unavailable());
            };
            let axes = self.axis_values(&args[1], style)?;
            if shapes.len() != rows.len() || axes.len() != rows.len() {
                return Err(unavailable());
            }
            for (dims, axis) in shapes.iter_mut().zip(axes) {
                if let Some(dims) = dims {
                    reduction
                        .reshape(dims, axis, style)
                        .map_err(|error| StorageError::FormatMismatch(error.to_string()))?;
                }
            }
            return Ok(Array(shapes));
        }
        match expr {
            Expr::Literal(_) | Expr::RowNumber => Ok(Scalar),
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
                self.sliced_shapes(array, indices, style).map(Array)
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
                self.constructed_array_shapes(&args[0], &args[1..], style)
                    .map(Array)
            }
            Expr::FunctionCall { name, args }
                if name.eq_ignore_ascii_case("nullarray") && !args.is_empty() =>
            {
                self.constructed_shapes(args, style, None).map(Array)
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
                if FloatTest::parse(&function).is_some() {
                    return self.infer(&args[0], style);
                }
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
                if matches!(
                    function.as_str(),
                    "any" | "all" | "ntrue" | "nfalse" | "ndim" | "nelements" | "count"
                ) {
                    self.infer(&args[0], style)?;
                    return Ok(Scalar);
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
                    self.flatten_masked(&args[0], &mut shapes, style)?;
                    return Ok(Array(shapes));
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

    fn constructed_array_shapes(
        &mut self,
        fill_expr: &Expr,
        axes: &[Expr],
        style: IndexStyle,
    ) -> Result<Shapes, StorageError> {
        let fill = self.infer(fill_expr, style)?;
        let shapes = self.constructed_shapes(axes, style, None)?;
        if let ResultShape::Array(source) = fill {
            if source.len() != shapes.len() {
                return Err(unavailable());
            }
            for (src, dst) in source.iter().zip(&shapes) {
                let Some(src_dims) = src else {
                    return Err(unavailable());
                };
                let Some(dst_dims) = dst else {
                    continue;
                };
                let dst_elems = element_count(dst_dims).map_err(StorageError::FormatMismatch)?;
                let src_elems = element_count(src_dims).map_err(StorageError::FormatMismatch)?;
                if dst_elems != 0 && src_elems == 0 {
                    return Err(StorageError::FormatMismatch(
                        "cannot fill a nonempty array from an empty array".into(),
                    ));
                }
            }
        }
        Ok(shapes)
    }

    fn sliced_shapes(
        &mut self,
        array: &Expr,
        indices: &[IndexElement],
        style: IndexStyle,
    ) -> Result<Shapes, StorageError> {
        use ResultShape::Array;
        let (path, metadata, rows) = (self.path, self.metadata, self.rows);
        let Array(mut shapes) = self.infer(array, style)? else {
            return Err(unavailable());
        };
        if shapes.len() != rows.len() {
            return Err(unavailable());
        }
        let bounds = indices
            .iter()
            .flat_map(|index| match index {
                IndexElement::Single(expr) => [Some(expr), None, None],
                IndexElement::Slice { start, end, step } => {
                    [start.as_ref(), end.as_ref(), step.as_ref()]
                }
            })
            .flatten();
        // Keep scalar dependencies in one batch. Resolve array
        // inspections once per bound, using only the operand shapes.
        let mut scalar = Vec::new();
        let mut computed = Vec::new();
        for bound in bounds {
            if inspects_array(bound) {
                let values = self.axis_values(bound, style)?;
                if values.len() != rows.len() {
                    return Err(unavailable());
                }
                computed.push((bound, values));
            } else {
                scalar.push(bound);
            }
        }
        let records = scalar_records(scalar, path, &metadata.table_dat, rows)?;
        let empty = RecordValue::default();
        for (slot, (&row_index, shape)) in rows.iter().zip(&mut shapes).enumerate() {
            let Some(shape) = shape else { continue };
            let ctx = EvalContext {
                row: records.get(slot).unwrap_or(&empty),
                row_index,
                style,
                measures: None,
            };
            *shape = crate::taql::eval::slice_shape(shape, indices, &ctx, |expr| {
                computed
                    .iter()
                    .find(|(bound, _)| std::ptr::eq(*bound, expr))
                    .map(|(_, values)| values[slot])
            })
            .filter(|dims| !dims.is_empty())
            .ok_or_else(unavailable)?;
        }
        Ok(shapes)
    }

    /// Reordering elements preserves the number selected by flatten().
    /// Negating a mask interchanges selected and excluded elements.
    fn flatten_masked(
        &mut self,
        mut expr: &Expr,
        shapes: &mut [Option<Vec<usize>>],
        style: IndexStyle,
    ) -> Result<(), StorageError> {
        let mut inverted = false;
        while let Expr::FunctionCall { name, args } = expr {
            if args.len() != 1 {
                break;
            }
            match name.to_ascii_lowercase().as_str() {
                "negatemask" => inverted = !inverted,
                "transpose" | "areverse" => {}
                _ => break,
            }
            expr = &args[0];
        }
        if !may_have_mask(expr) {
            for dims in shapes.iter_mut().flatten() {
                *dims = vec![if inverted {
                    0
                } else {
                    element_count(dims).map_err(StorageError::FormatMismatch)?
                }];
            }
            return Ok(());
        }
        let Expr::FunctionCall { name, args } = expr else {
            return Err(unavailable());
        };
        if !name.eq_ignore_ascii_case("marray") || args.len() != 2 || may_have_mask(&args[0]) {
            return Err(unavailable());
        }
        let [Some(dims)] = shapes else {
            return Err(unavailable());
        };
        let expected_total = element_count(dims).map_err(StorageError::FormatMismatch)?;
        let (masked, total) = self.true_count(&args[1], style)?;
        if total != expected_total {
            return Err(unavailable());
        }
        let unmasked = total.checked_sub(masked).ok_or_else(unavailable)?;
        *dims = vec![if inverted { masked } else { unmasked }];
        Ok(())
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
                if yes.len() != self.rows.len() || no.len() != self.rows.len() {
                    return Err(unavailable());
                }
                if yes != no {
                    // A scalar predicate only matters when the shapes differ.
                    let predicate = self.fold_mask_reductions(&args[0], style)?;
                    let flags = scalar_rows(
                        &predicate,
                        style,
                        self.path,
                        &self.metadata.table_dat,
                        self.rows,
                        |v| v.to_bool().ok(),
                    )?;
                    if flags.len() != self.rows.len() {
                        return Err(unavailable());
                    }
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

    /// Resolve a mask or numeric comparison with one shape-checked cell.
    /// Only the admitted path can call this. A manager without a selected
    /// reader must never silently substitute a whole-table read here.
    fn true_count(
        &mut self,
        expr: &Expr,
        style: IndexStyle,
    ) -> Result<(usize, usize), StorageError> {
        if let Expr::Unary {
            op: crate::taql::ast::UnaryOp::Not,
            operand,
        } = expr
        {
            let (yes, total) = self.true_count(operand, style)?;
            let negated = total.checked_sub(yes).ok_or_else(unavailable)?;
            return Ok((negated, total));
        }
        if self.grant.is_none() || self.rows.len() != 1 {
            return Err(unavailable());
        }
        if let Some((_, _, counts)) = self
            .counts
            .iter()
            .find(|(key, index, _)| key == expr && *index == style)
        {
            return Ok(*counts);
        }
        let (logical, predicate) = MaskPredicate::operand(expr, self, style)?;
        let table = &self.metadata.table_dat;
        let columns = &table.table_desc.columns;
        let desc = columns
            .iter()
            .find(|d| d.col_name == logical && d.is_array)
            .ok_or_else(unavailable)?;
        let kind = desc.require_primitive_type()?;
        // Integer values are always finite. Their count needs only a
        // header, even for an arbitrarily wide cell.
        if let Some(MaskPredicate::Classify(test)) = &predicate
            && matches!(
                kind,
                PrimitiveType::Int16
                    | PrimitiveType::Int32
                    | PrimitiveType::Int64
                    | PrimitiveType::UInt8
                    | PrimitiveType::UInt16
                    | PrimitiveType::UInt32
            )
        {
            let shape = CompositeStorage
                .stored_operand_shapes(self.path, self.metadata, logical, self.rows)?
                .pop()
                .flatten()
                .ok_or_else(unavailable)?;
            let total = element_count(&shape).map_err(StorageError::FormatMismatch)?;
            let yes = if matches!(test, FloatTest::Finite) {
                total
            } else {
                0
            };
            return Ok((yes, total));
        }
        let (name, width, mask) = if let Some(test) = &predicate {
            match kind {
                PrimitiveType::Bool | PrimitiveType::String => return Err(unavailable()),
                PrimitiveType::Complex32 | PrimitiveType::Complex64
                    if matches!(test, MaskPredicate::Comparison(_)) =>
                {
                    return Err(unavailable());
                }
                _ => {}
            }
            (
                logical,
                kind.fixed_width_bytes().ok_or_else(unavailable)?,
                None,
            )
        } else if kind != PrimitiveType::Bool {
            return Err(unavailable());
        } else if column_manager_type(table, logical)
            .is_some_and(|kind| kind.starts_with("BitFlagsEngine"))
        {
            let (name, width, mask) = super::virtual_bitflags::mask_source(columns, desc)?;
            (name, width, Some(mask))
        } else {
            (logical, 1, None)
        };
        let Some(cell) = self.admitted_cell(name, width)? else {
            return Ok((0, 0));
        };
        let yes = match (predicate, mask, &cell) {
            (Some(test), _, array) => test.count(array)?,
            (_, Some(mask), array) => super::virtual_bitflags::count_set(array, mask)?,
            (_, None, casa_core::ArrayValue::Bool(values)) => values.iter().filter(|&&v| v).count(),
            _ => {
                return Err(StorageError::FormatMismatch(format!(
                    "expected Boolean cell in '{name}'"
                )));
            }
        };
        let counts = (yes, cell.len());
        self.counts.push((expr.clone(), style, counts));
        Ok(counts)
    }

    /// None represents a defined, zero-element cell and requires no read.
    fn admitted_cell(
        &mut self,
        name: &str,
        width: usize,
    ) -> Result<Option<casa_core::ArrayValue>, StorageError> {
        let &[row] = self.rows else {
            return Err(unavailable());
        };
        let Some(grant) = self.grant.as_mut() else {
            return Err(unavailable());
        };
        let table = &self.metadata.table_dat;
        let storage = CompositeStorage;
        let tiled = match column_manager_type(table, name) {
            Some("StandardStMan" | "IncrementalStMan" | "StManAipsIO") => false,
            Some("TiledShapeStMan" | "TiledCellStMan" | "TiledColumnStMan" | "TiledDataStMan") => {
                true
            }
            _ => return Err(unavailable()),
        };
        let shape = storage
            .stored_operand_shapes(self.path, self.metadata, name, self.rows)?
            .pop()
            .flatten()
            .ok_or_else(unavailable)?;
        let total = element_count(&shape).map_err(StorageError::FormatMismatch)?;
        if total == 0 {
            return Ok(None);
        }
        let workspace = if tiled {
            storage.plain_array_batch_read_buffer_bytes(self.metadata, name)?
        } else {
            storage.checked_array_workspace_bytes(self.path, table, name)?
        };
        // The stored input, decoded array and two cell-sized
        // temporaries, plus the manager's buffers and selection metadata.
        let bytes = workspace
            .saturating_add(total.saturating_mul(width.saturating_mul(4)))
            .saturating_add(table.table_desc.columns.len().saturating_mul(64))
            .saturating_add(64 << 10);
        if !grant(bytes) {
            return Err(unavailable());
        }
        let mut cells = if tiled {
            storage
                .load_selected_array_cells(
                    self.path,
                    table,
                    name,
                    &[row],
                    Some(&self.metadata.tiled),
                )?
                .ok_or_else(unavailable)?
        } else {
            storage.checked_array_cells_with_shape(self.path, table, name, &[row], &shape)?
        };
        let Some(cell) = cells.pop().flatten() else {
            return Err(StorageError::FormatMismatch(format!(
                "missing mask operand {name} at row {row}"
            )));
        };
        if cell.shape() != shape {
            return Err(StorageError::FormatMismatch(format!(
                "Mask operand '{name}' changed shape while reading row {row}"
            )));
        }
        Ok(Some(cell))
    }

    /// Substitute admitted mask counts before the ordinary scalar evaluator
    /// handles arithmetic and comparisons. No mask data enters the expression.
    fn fold_mask_reductions<'a>(
        &mut self,
        expr: &'a Expr,
        style: IndexStyle,
    ) -> Result<std::borrow::Cow<'a, Expr>, StorageError> {
        use std::borrow::Cow;
        if self.grant.is_none()
            || !matches!(
                expr,
                Expr::Unary { .. } | Expr::Binary { .. } | Expr::FunctionCall { .. }
            )
        {
            return Ok(Cow::Borrowed(expr));
        }
        let mut folded = expr.clone();
        let mut pending = vec![&mut folded];
        while let Some(node) = pending.pop() {
            match node {
                Expr::Unary { operand, .. } => pending.push(operand),
                Expr::Binary { left, right, .. } => {
                    pending.push(right);
                    pending.push(left);
                }
                Expr::FunctionCall { name, args }
                    if args.len() == 1
                        && matches!(
                            name.to_ascii_lowercase().as_str(),
                            "any" | "all" | "ntrue" | "nfalse"
                        )
                        && !crate::taql::functions::has_udf(name) =>
                {
                    let function = name.to_ascii_lowercase();
                    let (yes, total) = self.true_count(&args[0], style)?;
                    let false_count = total.checked_sub(yes).ok_or_else(unavailable)?;
                    *node = Expr::Literal(match function.as_str() {
                        "any" => Literal::Bool(yes != 0),
                        "all" => Literal::Bool(yes == total),
                        "ntrue" => Literal::Int(i64::try_from(yes).map_err(|_| unavailable())?),
                        _ => Literal::Int(i64::try_from(false_count).map_err(|_| unavailable())?),
                    });
                }
                Expr::FunctionCall { name, args } if scalar_builtin(name) => pending.extend(args),
                _ => {}
            }
        }
        Ok(Cow::Owned(folded))
    }

    fn axis_values(&mut self, axis: &Expr, style: IndexStyle) -> Result<Vec<i64>, StorageError> {
        use crate::taql::eval::{eval_binary, eval_unary};
        let integer = |result| match result {
            Ok(ExprValue::Int(n)) => Ok(n),
            _ => Err(unavailable()),
        };
        match axis {
            Expr::Binary { left, op, right } if inspects_array(axis) => {
                let mut values = self.axis_values(left, style)?;
                let rhs = self.axis_values(right, style)?;
                if values.len() != rhs.len() {
                    return Err(unavailable());
                }
                for (value, other) in values.iter_mut().zip(rhs) {
                    *value = integer(eval_binary(
                        *op,
                        ExprValue::Int(*value),
                        ExprValue::Int(other),
                    ))?;
                }
                return Ok(values);
            }
            Expr::Unary { op, operand } if inspects_array(operand) => {
                let mut values = self.axis_values(operand, style)?;
                for value in &mut values {
                    *value = integer(eval_unary(*op, ExprValue::Int(*value)))?;
                }
                return Ok(values);
            }
            _ => {}
        }
        if let Expr::ArrayIndex { array, indices } = axis
            && let Expr::FunctionCall { name, args } = array.as_ref()
            && name.eq_ignore_ascii_case("shape")
            && args.len() == 1
            && !crate::taql::functions::has_udf(name)
            && let [IndexElement::Single(index)] = indices.as_slice()
        {
            let ResultShape::Array(shapes) = self.infer(&args[0], style)? else {
                return Err(unavailable());
            };
            let positions = self.axis_values(index, style)?;
            if shapes.len() != positions.len() {
                return Err(unavailable());
            }
            return shapes
                .into_iter()
                .zip(positions)
                .map(|(dims, index)| {
                    let dims = dims.ok_or_else(unavailable)?;
                    let pos = crate::taql::eval::single_index(index, dims.len() as i64, style)
                        .map_err(|_| unavailable())?;
                    i64::try_from(dims[pos]).map_err(|_| unavailable())
                })
                .collect();
        }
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
        let axis = self.fold_mask_reductions(axis, style)?;
        integer_rows(&axis, style, self.path, &self.metadata.table_dat, self.rows)
    }

    fn constructed_shapes(
        &mut self,
        axes: &[Expr],
        style: IndexStyle,
        input: Option<&Shapes>,
    ) -> Result<Shapes, StorageError> {
        if let Some(rows) = input
            && rows.len() != self.rows.len()
        {
            return Err(unavailable());
        }
        let axes = match axes {
            [Expr::FunctionCall { name, args }]
                if name.eq_ignore_ascii_case("shape")
                    && args.len() == 1
                    && !crate::taql::functions::has_udf(name) =>
            {
                let ResultShape::Array(shapes) = self.infer(&args[0], style)? else {
                    return Err(unavailable());
                };
                if shapes.len() != self.rows.len() {
                    return Err(unavailable());
                }
                if let Some(input_rows) = input
                    && input_rows.iter().any(Option::is_none)
                {
                    return Err(unavailable());
                }
                for dims in shapes.iter().flatten() {
                    element_count(dims).map_err(StorageError::FormatMismatch)?;
                }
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
                _ => {
                    let values = self.axis_values(axis, style)?;
                    if values.len() != self.rows.len() {
                        return Err(unavailable());
                    }
                    values
                }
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
// These deterministic builtins return a scalar when every argument is
// scalar. The scalar walker still validates each operand and every virtual
// dependency before evaluation. Never run a registered override here.
fn scalar_builtin(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "rownr"
            | "rownumber"
            | "int"
            | "integer"
            | "float"
            | "real"
            | "double"
            | "abs"
            | "sign"
            | "floor"
            | "ceil"
            | "round"
            | "min"
            | "max"
            | "sqrt"
            | "iif"
            | "bool"
            | "boolean"
    ) && !crate::taql::functions::has_udf(name)
}

/// Array-valued operands must never enter the shape reader's evaluator.
fn scalar_columns<'a>(
    mut pending: Vec<&Expr>,
    table: &'a super::TableDatContents,
) -> Result<Vec<&'a ColumnDescContents>, StorageError> {
    let mut columns = Vec::new();
    while let Some(node) = pending.pop() {
        match node {
            Expr::RowNumber
            | Expr::Literal(Literal::Int(_) | Literal::Float(_) | Literal::Bool(_)) => {}
            Expr::Unary { operand, .. } => pending.push(operand),
            Expr::Binary { left, right, .. } => {
                pending.push(left);
                pending.push(right);
            }
            Expr::FunctionCall { name, args } if scalar_builtin(name) => pending.extend(args),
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
                    if values.len() != records.len() {
                        return Err(unavailable());
                    }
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
        .find(|d| d.col_name == column && !d.is_array && !d.is_record())
        .ok_or_else(unavailable)?;
    let calc = virtual_taql_column::parse_expression(desc)?;
    let raw = integer_rows(&calc.expr, calc.style, path, table, rows)?;
    if raw.len() != rows.len() {
        return Err(unavailable());
    }
    raw.into_iter()
        .zip(rows)
        .map(|(n, &row)| {
            let value = virtual_taql_column::expr_value_to_value(&ExprValue::Int(n), desc)
                .map_err(StorageError::FormatMismatch)?;
            match value {
                Value::Scalar(scalar) => {
                    Ok(super::virtual_forward::indexed_row(&scalar).unwrap_or(row))
                }
                _ => Err(unavailable()),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
    use crate::{ColumnSchema, Table, TableOptions, TableSchema};
    use casa_core::{ArrayValue, RecordField, ScalarValue};
    use ndarray::{ArrayD, IxDyn};

    fn build_taql_table(dir: &Path) -> RetainedTableReadMetadata {
        let mut table = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("ID", PrimitiveType::Int32),
                ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
                ColumnSchema::array_variable("MAYBE", PrimitiveType::Float32, Some(2)),
                ColumnSchema::scalar("WRAP_IDX", PrimitiveType::UInt16),
                ColumnSchema::scalar("FLOAT_IDX", PrimitiveType::Float64),
                ColumnSchema::array_variable("MASKED_TOP", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("FILL_EMPTY", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("FILL_MISSING", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("RESIZE_UNDEF", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("FLAT_OK", PrimitiveType::Float32, Some(1)),
                ColumnSchema::array_variable("NTRUE_MASK", PrimitiveType::Float32, Some(2)),
            ])
            .unwrap(),
        );
        table.bind_taql_column("WRAP_IDX", "ID + 65536").unwrap();
        table.bind_taql_column("FLOAT_IDX", "ID + 1").unwrap();
        table
            .bind_taql_column("MASKED_TOP", "marray(DATA, FLAG)")
            .unwrap();
        table
            .bind_taql_column("FILL_EMPTY", "array(DATA, 2, 2)")
            .unwrap();
        table
            .bind_taql_column("FILL_MISSING", "array(NO_SUCH_COL, 2, 2)")
            .unwrap();
        table
            .bind_taql_column("RESIZE_UNDEF", "resize(MAYBE, shape(DATA))")
            .unwrap();
        table
            .bind_taql_column("FLAT_OK", "flatten(marray(DATA, FLAG))")
            .unwrap();
        table
            .bind_taql_column("NTRUE_MASK", "array(1., 2, ntrue(marray(DATA, FLAG)))")
            .unwrap();

        // Row 0: empty DATA [2, 0], undefined MAYBE.
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ID", Value::Scalar(ScalarValue::Int32(3))),
                RecordField::new("WRAP_IDX", Value::Scalar(ScalarValue::UInt16(0))),
                RecordField::new("FLOAT_IDX", Value::Scalar(ScalarValue::Float64(0.0))),
                RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Float32(ArrayD::zeros(IxDyn(&[2, 0])))),
                ),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[2, 0]), false))),
                ),
            ]))
            .unwrap();
        // Row 1: non-empty DATA [2, 2], defined MAYBE [2, 1].
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ID", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("WRAP_IDX", Value::Scalar(ScalarValue::UInt16(0))),
                RecordField::new("FLOAT_IDX", Value::Scalar(ScalarValue::Float64(0.0))),
                RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Float32(ArrayD::ones(IxDyn(&[2, 2])))),
                ),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[2, 2]), false))),
                ),
                RecordField::new(
                    "MAYBE",
                    Value::Array(ArrayValue::Float32(ArrayD::ones(IxDyn(&[2, 1])))),
                ),
            ]))
            .unwrap();
        table.save(TableOptions::new(dir)).unwrap();
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&dir.join(super::super::TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };
        RetainedTableReadMetadata::open(dir, dat).unwrap()
    }

    fn col_desc<'a>(metadata: &'a RetainedTableReadMetadata, name: &str) -> &'a ColumnDescContents {
        metadata
            .table_dat
            .table_desc
            .columns
            .iter()
            .find(|c| c.col_name == name)
            .unwrap()
    }

    #[test]
    fn rejects_top_level_masked_empty_fill_missing_fill_and_undefined_resize() {
        let dir = tempfile::tempdir().unwrap();
        let metadata = build_taql_table(dir.path());

        assert!(matches!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "MASKED_TOP"),
                &[1]
            ),
            Err(StorageError::ArrayShapeUnavailable(_))
        ));
        assert!(matches!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "FILL_EMPTY"),
                &[0]
            ),
            Err(StorageError::FormatMismatch(_))
        ));
        assert_eq!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "FILL_EMPTY"),
                &[1]
            )
            .unwrap(),
            vec![Some(vec![2, 2])]
        );
        assert!(matches!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "FILL_MISSING"),
                &[1]
            ),
            Err(StorageError::ArrayShapeUnavailable(_))
        ));
        assert!(matches!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "RESIZE_UNDEF"),
                &[0]
            ),
            Err(StorageError::ArrayShapeUnavailable(_))
        ));
        assert_eq!(
            shapes(
                dir.path(),
                &metadata,
                col_desc(&metadata, "RESIZE_UNDEF"),
                &[1]
            )
            .unwrap(),
            vec![Some(vec![2, 2])]
        );
        // Unmasked flatten(marray(...)) remains accepted with a grant.
        assert_eq!(
            probe_content(dir.path(), &metadata, "FLAT_OK", 1, &mut |_| true).unwrap(),
            Some(true)
        );
    }

    #[test]
    fn indexed_rows_narrows_through_column_type_and_rejects_non_integer_or_array() {
        let dir = tempfile::tempdir().unwrap();
        let metadata = build_taql_table(dir.path());
        assert_eq!(
            indexed_rows(dir.path(), &metadata.table_dat, "WRAP_IDX", &[0, 1]).unwrap(),
            vec![3, 5]
        );
        assert!(matches!(
            indexed_rows(dir.path(), &metadata.table_dat, "FLOAT_IDX", &[0]),
            Err(StorageError::FormatMismatch(_))
        ));
        assert!(matches!(
            indexed_rows(dir.path(), &metadata.table_dat, "FLAT_OK", &[0]),
            Err(StorageError::ArrayShapeUnavailable(_))
        ));
    }
}
