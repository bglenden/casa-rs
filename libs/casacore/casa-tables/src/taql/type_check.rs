// SPDX-License-Identifier: LGPL-3.0-or-later
//! Check casacore record selections against column types without reading rows.

use casa_core::PrimitiveType;

use super::ast::{BinaryOp, Expr, InSetElement, IndexElement, Literal, UnaryOp};
use super::{TaqlError, functions};
use crate::{ArrayShapeContract, ColumnType, Table};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Unknown,
    Bool,
    Int,
    Real,
    Complex,
    Text,
    Date,
    Regex,
}

impl Kind {
    fn numeric(self) -> bool {
        matches!(self, Self::Int | Self::Real | Self::Complex)
    }

    fn combine(self, other: Self) -> Result<Self, TaqlError> {
        match (self, other) {
            (Self::Unknown, _) | (_, Self::Unknown) => Ok(Self::Unknown),
            (left, right) if left == right => Ok(left),
            (left, right) if left.numeric() && right.numeric() => {
                if matches!(left, Self::Complex) || matches!(right, Self::Complex) {
                    Ok(Self::Complex)
                } else {
                    Ok(Self::Real)
                }
            }
            _ => Err(invalid(format!(
                "cannot combine {self:?} and {other:?} operands"
            ))),
        }
    }

    fn require(
        self,
        allowed: &[Self],
        expression: impl std::fmt::Display,
    ) -> Result<(), TaqlError> {
        if self == Self::Unknown || allowed.contains(&self) {
            Ok(())
        } else {
            Err(invalid(format!(
                "{expression} does not accept a {self:?} operand"
            )))
        }
    }
}

const NUMERIC: &[Kind] = &[Kind::Int, Kind::Real, Kind::Complex];
const REAL: &[Kind] = &[Kind::Int, Kind::Real];
const ORDERED: &[Kind] = &[Kind::Int, Kind::Real, Kind::Complex, Kind::Text, Kind::Date];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Unknown,
    Scalar,
    Array(Option<usize>),
}

impl Shape {
    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Scalar, other) | (other, Self::Scalar) => other,
            (Self::Array(left), Self::Array(right)) if left == right => Self::Array(left),
            (Self::Array(_), Self::Array(_)) => Self::Array(None),
            _ => Self::Unknown,
        }
    }
}

type ExprType = (Kind, Shape);

fn scalar(kind: Kind) -> ExprType {
    (kind, Shape::Scalar)
}

fn invalid(message: impl Into<String>) -> TaqlError {
    TaqlError::TypeError {
        message: message.into(),
    }
}

/// Validate an expression parsed with casacore's record-selection rules.
/// The expression itself may be non-Boolean. The result reports whether
/// it has a type that can be used as a row predicate.
/// # Errors
/// A known operand type, column, array index, or function call is invalid.
#[doc(hidden)]
pub fn validate_record_expression(
    expr: &Expr,
    table: &Table,
) -> Result<RecordExpressionType, TaqlError> {
    super::calc::validate_calc_columns(expr, table)?;
    let (kind, shape) = check(expr, table)?;
    Ok(match (kind, shape) {
        (Kind::Bool | Kind::Unknown, Shape::Array(_)) => RecordExpressionType::BooleanArray,
        (Kind::Bool | Kind::Unknown, _) => RecordExpressionType::PossibleRowPredicate,
        _ => RecordExpressionType::NonBoolean,
    })
}

/// Whether an expression can participate in a CASA Boolean row selection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RecordExpressionType {
    /// Scalar Boolean, including expressions with a dynamic result type.
    PossibleRowPredicate,
    /// Boolean elements, but an array result cannot directly select rows.
    BooleanArray,
    /// A known non-Boolean element type.
    NonBoolean,
}

/// Validate a WHERE expression statically before scanning rows and return
/// whether row-dependent Boolean `AND`/`OR`/`NOT` guards may short-circuit.
pub(super) fn can_short_circuit(expr: &Expr, table: &Table) -> Result<bool, TaqlError> {
    check_guard_with_style(expr, table, None, |_| {})
}

/// Validate a WHERE expression statically and report resolved schema column
/// positions. Only a `true` result guarantees that the column projection is
/// complete and that every row-dependent Boolean guard is scalar.
pub(super) fn check_guard_with_style(
    expr: &Expr,
    table: &Table,
    style: Option<super::ast::IndexStyle>,
    visit: impl FnMut(usize),
) -> Result<bool, TaqlError> {
    let mut checker = Checker {
        table,
        style,
        visit,
        safe_projection: table.schema().is_some(),
    };
    let ((kind, shape), _) = checker.check(expr)?;
    if matches!(shape, Shape::Array(_)) || !matches!(kind, Kind::Bool | Kind::Unknown) {
        return Err(invalid("WHERE expression result is not a Bool scalar"));
    }
    Ok(checker.safe_projection && (kind, shape) == scalar(Kind::Bool))
}

struct Checker<'a, F> {
    table: &'a Table,
    style: Option<super::ast::IndexStyle>,
    visit: F,
    safe_projection: bool,
}

fn check(expr: &Expr, table: &Table) -> Result<ExprType, TaqlError> {
    let mut checker = Checker {
        table,
        style: None,
        visit: |_| {},
        safe_projection: table.schema().is_some(),
    };
    checker.check(expr).map(|(ty, _)| ty)
}

impl<F: FnMut(usize)> Checker<'_, F> {
    fn check(&mut self, expr: &Expr) -> Result<(ExprType, bool), TaqlError> {
        use Expr::*;
        let result = match expr {
            Literal(super::ast::Literal::Null) => {
                self.safe_projection = false;
                ((Kind::Unknown, Shape::Scalar), false)
            }
            Literal(value) => (scalar(literal_kind(value)), true),
            PreparedConstant(value) => (prepared_constant_type(value), true),
            RowNumber => (scalar(Kind::Int), false),
            ColumnRef(column) => {
                let Some(schema) = self.table.schema() else {
                    self.safe_projection = false;
                    return Ok(((Kind::Unknown, Shape::Unknown), false));
                };
                let index = schema.column_index(&column.column).ok_or_else(|| {
                    TaqlError::ColumnNotFound {
                        name: column.to_string(),
                    }
                })?;
                (self.visit)(index);
                let col = &schema.columns()[index];
                let shape = match col.column_type() {
                    ColumnType::Scalar => Shape::Scalar,
                    ColumnType::Array(ArrayShapeContract::Fixed { shape }) => {
                        Shape::Array(Some(shape.len()))
                    }
                    ColumnType::Array(ArrayShapeContract::Variable { ndim }) => Shape::Array(*ndim),
                    ColumnType::Record => {
                        self.safe_projection = false;
                        Shape::Unknown
                    }
                };
                (
                    (col.data_type().map_or(Kind::Unknown, primitive_kind), shape),
                    false,
                )
            }
            Unary { op, operand } => {
                let ((kind, shape), is_const) = self.check(operand)?;
                match op {
                    UnaryOp::Not => kind.require(&[Kind::Bool], "logical NOT")?,
                    UnaryOp::BitNot => kind.require(&[Kind::Int], "bitwise NOT")?,
                    UnaryOp::Negate => kind.require(NUMERIC, "negation")?,
                }
                ((kind, shape), is_const)
            }
            Binary { left, op, right } => {
                let (ltype, lconst) = self.check(left)?;
                let (rtype, rconst) = self.check(right)?;
                (binary(*op, ltype, rtype)?, lconst && rconst)
            }
            ArrayIndex { array, indices } => self.check_index(array, indices)?,
            ArrayLiteral(values) => {
                let mut kind = Kind::Unknown;
                let mut is_const = true;
                for (i, value) in values.iter().enumerate() {
                    let ((item_kind, _), item_const) = self.check(value)?;
                    kind = if i == 0 {
                        item_kind
                    } else {
                        kind.combine(item_kind)?
                    };
                    is_const &= item_const;
                }
                ((kind, Shape::Array(None)), is_const)
            }
            FunctionCall { name, args } => {
                let is_udf = functions::has_udf(name);
                if is_udf {
                    self.safe_projection = false;
                }
                let lower = name.to_ascii_lowercase();
                if matches!(lower.as_str(), "iscolumn" | "iskeyword") {
                    self.safe_projection = false;
                }
                functions::validate_function_call(name, args.len())?;
                let mut operands = Vec::with_capacity(args.len());
                let mut all_const = is_pure_builtin(&lower, is_udf);
                for arg in args {
                    let (ty, arg_const) = self.check(arg)?;
                    operands.push(ty);
                    all_const &= arg_const;
                }
                let ty = function_type(&lower, name, is_udf, &operands)?;
                if all_const {
                    let _ = eval_const_value(expr)?;
                }
                (ty, all_const)
            }
            Between {
                expr: target,
                low,
                high,
                ..
            } => {
                let (left, target_const) = self.check(target)?;
                let (low_ty, low_const) = self.check(low)?;
                binary(BinaryOp::Ge, left, low_ty)?;
                let (high_ty, high_const) = self.check(high)?;
                let ty = binary(BinaryOp::Le, left, high_ty)?;
                (ty, target_const && low_const && high_const)
            }
            In {
                expr: target,
                values,
                ..
            } => {
                let ((left, shape), mut all_const) = self.check(target)?;
                for value in values {
                    let ((item_kind, _), item_const) = self.check(value)?;
                    left.combine(item_kind)?;
                    all_const &= item_const;
                }
                ((Kind::Bool, shape), all_const)
            }
            InSet {
                expr: target,
                elements,
                ..
            } => {
                if elements.is_empty() {
                    return Err(invalid("set selection requires at least one element"));
                }
                let ((left, shape), mut all_const) = self.check(target)?;
                for element in elements {
                    match element {
                        InSetElement::Value(value) => {
                            let ((item_kind, _), item_const) = self.check(value)?;
                            left.combine(item_kind)?;
                            all_const &= item_const;
                        }
                        InSetElement::Range { start, end, step } => {
                            for value in [start, end].into_iter().flatten() {
                                let ((item_kind, _), item_const) = self.check(value)?;
                                left.combine(item_kind)?;
                                all_const &= item_const;
                            }
                            if let Some(step_expr) = step {
                                let ((item_kind, _), item_const) = self.check(step_expr)?;
                                left.combine(item_kind)?;
                                all_const &= item_const;
                                if item_const {
                                    check_nonzero_range_step(step_expr)?;
                                }
                            }
                        }
                    }
                }
                ((Kind::Bool, shape), all_const)
            }
            Like {
                expr: target,
                pattern,
                ..
            } => {
                let ((operand, shape), target_const) = self.check(target)?;
                operand.require(&[Kind::Text], "pattern match")?;
                let ((pat_kind, _), pat_const) = self.check(pattern)?;
                pat_kind.require(&[Kind::Text, Kind::Regex], "pattern match")?;
                ((Kind::Bool, shape), target_const && pat_const)
            }
            RegexMatch {
                expr: target,
                pattern,
                ..
            } => {
                let ((operand, shape), target_const) = self.check(target)?;
                operand.require(&[Kind::Text], "pattern match")?;
                let ((pat_kind, _), pat_const) = self.check(pattern)?;
                pat_kind.require(&[Kind::Text, Kind::Regex], "pattern match")?;
                if pat_const {
                    validate_const_regex(pattern)?;
                }
                ((Kind::Bool, shape), target_const && pat_const)
            }
            IsNull { expr: target, .. } => {
                let ((_, shape), is_const) = self.check(target)?;
                ((Kind::Bool, shape), is_const)
            }
            BoundRowLookup { index, .. } => {
                self.check(index)?;
                ((Kind::Unknown, Shape::Unknown), false)
            }
            Aggregate { arg, .. } => {
                self.safe_projection = false;
                self.check(arg)?;
                ((Kind::Unknown, Shape::Unknown), false)
            }
            BoundRowFunction(_) | Star | Subquery(_) => {
                self.safe_projection = false;
                ((Kind::Unknown, Shape::Unknown), false)
            }
        };
        Ok(result)
    }

    fn check_index(
        &mut self,
        array: &Expr,
        indices: &[IndexElement],
    ) -> Result<(ExprType, bool), TaqlError> {
        let (array_type, _) = self.check(array)?;
        if array_type.1 == Shape::Scalar {
            return Err(invalid("indexing requires an array"));
        }
        let mut slices = 0;
        let mut const_singles = Vec::new();
        for (pos, element) in indices.iter().enumerate() {
            match element {
                IndexElement::Single(expr) => {
                    let ((kind, shape), is_const) = self.check(expr)?;
                    if kind == Kind::Bool && matches!(shape, Shape::Array(_)) && indices.len() == 1
                    {
                        return Ok(((array_type.0, Shape::Array(None)), false));
                    }
                    kind.require(&[Kind::Int], "array index")?;
                    if is_const {
                        const_singles.push((pos, expr));
                    }
                }
                IndexElement::Slice { start, end, step } => {
                    slices += 1;
                    for expr in [start, end].into_iter().flatten() {
                        self.check(expr)?.0.0.require(&[Kind::Int], "array slice")?;
                    }
                    if let Some(step_expr) = step {
                        let ((kind, _), step_const) = self.check(step_expr)?;
                        kind.require(&[Kind::Int], "array slice")?;
                        if step_const
                            && let Some(super::eval::ExprValue::Int(stride)) =
                                eval_const_value(step_expr)?
                            && stride <= 0
                        {
                            return Err(invalid("array slice stride must be positive"));
                        }
                    }
                }
            }
        }
        if matches!(array_type.1, Shape::Array(Some(ndim)) if ndim != indices.len()) {
            return Err(invalid(
                "number of subscripts does not match array dimensionality",
            ));
        }
        if !const_singles.is_empty()
            && let Some(dims) = self.fixed_array_dims(array)
        {
            self.check_const_bounds(
                &dims,
                &const_singles,
                matches!(array, Expr::ArrayLiteral(_)),
            )?;
        }
        Ok((
            (
                array_type.0,
                if slices == 0 {
                    Shape::Scalar
                } else {
                    Shape::Array(Some(slices))
                },
            ),
            false,
        ))
    }

    fn fixed_array_dims(&self, array: &Expr) -> Option<Vec<usize>> {
        match array {
            Expr::ColumnRef(column) => {
                match self.table.schema()?.column(&column.column)?.column_type() {
                    ColumnType::Array(ArrayShapeContract::Fixed { shape }) => Some(shape.clone()),
                    _ => None,
                }
            }
            Expr::ArrayLiteral(values) => Some(vec![values.len()]),
            _ => None,
        }
    }

    fn check_const_bounds(
        &mut self,
        dims: &[usize],
        const_singles: &[(usize, &Expr)],
        is_literal: bool,
    ) -> Result<(), TaqlError> {
        for &(pos, idx_expr) in const_singles {
            let Some(super::eval::ExprValue::Int(idx)) = eval_const_value(idx_expr)? else {
                continue;
            };
            if let Some(style) = self.style {
                let dim = if style.is_fortran_order() {
                    pos
                } else {
                    dims.len() - 1 - pos
                };
                let Ok(len) = i64::try_from(dims[dim]) else {
                    self.safe_projection = false;
                    continue;
                };
                if is_literal || idx >= 0 {
                    super::eval::single_index(idx, len, style)?;
                } else if idx < -len {
                    // Match CASA's static tolerance for negative fixed-column
                    // subscripts while avoiding skipping any existing rejection.
                    self.safe_projection = false;
                }
            } else if dims.len() == 1 {
                let Ok(len) = i64::try_from(dims[0]) else {
                    self.safe_projection = false;
                    continue;
                };
                if idx > len {
                    return Err(invalid(format!(
                        "array index {idx} out of bounds (length {len})"
                    )));
                }
                if !(-len..len).contains(&idx) {
                    self.safe_projection = false;
                }
            } else {
                let (Ok(max_dim), Ok(min_dim)) = (
                    i64::try_from(dims.iter().copied().max().unwrap_or(0)),
                    i64::try_from(dims.iter().copied().min().unwrap_or(0)),
                ) else {
                    self.safe_projection = false;
                    continue;
                };
                if idx > max_dim {
                    return Err(invalid(format!("array index {idx} out of bounds")));
                }
                if !(-min_dim..min_dim).contains(&idx) {
                    self.safe_projection = false;
                }
            }
        }
        Ok(())
    }
}

fn is_pure_builtin(lower: &str, is_udf: bool) -> bool {
    !is_udf
        && !lower.starts_with("meas.")
        && !lower.starts_with("mscal.")
        && !lower.starts_with("derivedmscal.")
        && !matches!(
            lower,
            "rownumber" | "rownr" | "rowid" | "iscolumn" | "iskeyword" | "rand"
        )
}

fn eval_const_value(expr: &Expr) -> Result<Option<super::eval::ExprValue>, TaqlError> {
    let row = casa_core::RecordValue::default();
    let ctx = super::eval::EvalContext {
        row: &row,
        row_index: 0,
        style: super::ast::IndexStyle::Glish,
        measures: None,
    };
    match super::eval::eval_expr(expr, &ctx) {
        Ok(value) => Ok(Some(value)),
        Err(TaqlError::DivisionByZero) => Ok(None),
        Err(error) => Err(error),
    }
}

fn check_nonzero_range_step(expr: &Expr) -> Result<(), TaqlError> {
    let value = eval_const_value(expr)?;
    if matches!(value, Some(super::eval::ExprValue::Int(0)))
        || matches!(value, Some(super::eval::ExprValue::Float(v)) if v == 0.0)
    {
        return Err(invalid("Increment in a range must be non-zero"));
    }
    Ok(())
}

fn validate_const_regex(pattern: &Expr) -> Result<(), TaqlError> {
    let Some(value) = eval_const_value(pattern)? else {
        return Ok(());
    };
    let compiled = match value {
        super::eval::ExprValue::Regex { pattern, flags } => {
            if flags.contains('i') {
                regex::Regex::new(&format!("(?i){pattern}"))
            } else {
                regex::Regex::new(&pattern)
            }
        }
        super::eval::ExprValue::String(pattern) => regex::Regex::new(&pattern),
        _ => return Ok(()),
    };
    compiled
        .map(|_| ())
        .map_err(|e| invalid(format!("invalid regex: {e}")))
}

fn prepared_constant_type(value: &super::eval::ExprValue) -> ExprType {
    use super::eval::ExprValue;
    match value {
        ExprValue::Bool(_) => scalar(Kind::Bool),
        ExprValue::Int(_) => scalar(Kind::Int),
        ExprValue::Float(_) | ExprValue::Quantity(_) => scalar(Kind::Real),
        ExprValue::Complex(_) => scalar(Kind::Complex),
        ExprValue::String(_) => scalar(Kind::Text),
        ExprValue::DateTime(_) => scalar(Kind::Date),
        ExprValue::Regex { .. } => scalar(Kind::Regex),
        ExprValue::Array(_) | ExprValue::MaskedArray(..) => (Kind::Unknown, Shape::Array(None)),
        ExprValue::Null => (Kind::Unknown, Shape::Scalar),
    }
}

fn primitive_kind(ty: PrimitiveType) -> Kind {
    use PrimitiveType::*;
    match ty {
        Bool => Kind::Bool,
        UInt8 | UInt16 | UInt32 | Int16 | Int32 | Int64 => Kind::Int,
        Float32 | Float64 => Kind::Real,
        Complex32 | Complex64 => Kind::Complex,
        String => Kind::Text,
    }
}

fn literal_kind(value: &Literal) -> Kind {
    match value {
        Literal::Bool(_) => Kind::Bool,
        Literal::Int(_) => Kind::Int,
        Literal::Float(_) | Literal::Quantity { .. } => Kind::Real,
        Literal::Complex(_) => Kind::Complex,
        Literal::String(_) => Kind::Text,
        Literal::Regex { .. } => Kind::Regex,
        Literal::Null => Kind::Unknown,
    }
}

fn binary(op: BinaryOp, left: ExprType, right: ExprType) -> Result<ExprType, TaqlError> {
    use BinaryOp::*;
    let shape = left.1.combine(right.1);
    if matches!(op, Eq | Ne)
        && matches!(
            (left.0, right.0),
            (Kind::Text, Kind::Regex) | (Kind::Regex, Kind::Text)
        )
    {
        return Ok((Kind::Bool, shape));
    }
    if matches!(op, Eq | Ne | Lt | Le | Gt | Ge)
        && matches!(
            (left.0, right.0),
            (Kind::Date, Kind::Int | Kind::Real | Kind::Text)
                | (Kind::Int | Kind::Real | Kind::Text, Kind::Date)
        )
    {
        return Ok((Kind::Bool, shape));
    }
    if matches!(op, Add | Sub) && (left.0 == Kind::Date || right.0 == Kind::Date) {
        let kinds = (left.0, right.0);
        match kinds {
            (Kind::Date, Kind::Date) if op == Sub => return Ok((Kind::Real, shape)),
            (Kind::Date, Kind::Int | Kind::Real | Kind::Unknown) => return Ok((Kind::Date, shape)),
            (Kind::Int | Kind::Real | Kind::Unknown, Kind::Date) if op == Add => {
                return Ok((Kind::Date, shape));
            }
            _ => {}
        }
    }
    let compatible = left.0.combine(right.0)?;
    let inputs = match op {
        And | Or => &[Kind::Bool][..],
        BitAnd | BitOr | BitXor => &[Kind::Int][..],
        Eq | Ne => return Ok((Kind::Bool, shape)),
        Lt | Le | Gt | Ge => ORDERED,
        Add if left.0 == Kind::Text || right.0 == Kind::Text => &[Kind::Text][..],
        _ => NUMERIC,
    };
    let expression = format_args!("{op:?}");
    left.0.require(inputs, expression)?;
    right.0.require(inputs, expression)?;
    let kind = match op {
        And | Or | Lt | Le | Gt | Ge => Kind::Bool,
        BitAnd | BitOr | BitXor => Kind::Int,
        Div | IntDiv if compatible == Kind::Int => Kind::Real,
        _ => compatible,
    };
    Ok((kind, shape))
}

const DATE_INPUT: &[Kind] = &[Kind::Date, Kind::Int, Kind::Real];

fn require_scalar_arg(arg: ExprType, allowed: &[Kind], name: &str) -> Result<(), TaqlError> {
    if matches!(arg.1, Shape::Array(_)) {
        return Err(invalid(format!("{name} requires a scalar argument")));
    }
    arg.0.require(allowed, name)
}

pub(super) fn is_always_scalar_builtin(lower: &str) -> bool {
    matches!(
        lower,
        "any"
            | "all"
            | "ntrue"
            | "nfalse"
            | "ndim"
            | "nelements"
            | "count"
            | "rownumber"
            | "rownr"
            | "rowid"
            | "iscolumn"
            | "iskeyword"
            | "pi"
            | "e"
            | "c"
            | "rand"
            | "isnull"
            | "isdefined"
    )
}

pub(super) fn is_scalar_preserving_builtin(lower: &str) -> bool {
    matches!(
        lower,
        "datetime"
            | "ctod"
            | "date"
            | "time"
            | "mjd"
            | "year"
            | "month"
            | "day"
            | "cmonth"
            | "weekday"
            | "dow"
            | "cdow"
            | "week"
            | "cdate"
            | "ctime"
            | "mjdtodate"
            | "mjd2date"
            | "upper"
            | "upcase"
            | "lower"
            | "downcase"
            | "trim"
            | "ltrim"
            | "rtrim"
            | "length"
            | "strlen"
            | "len"
            | "substr"
            | "substring"
            | "replace"
            | "capitalize"
            | "sreverse"
            | "reversestring"
            | "pattern"
            | "sqlpattern"
            | "abs"
            | "norm"
            | "arg"
            | "phase"
            | "imag"
            | "asin"
            | "acos"
            | "atan"
            | "sin"
            | "cos"
            | "tan"
            | "sinh"
            | "cosh"
            | "tanh"
            | "exp"
            | "log"
            | "ln"
            | "log10"
            | "sqrt"
            | "conj"
            | "square"
            | "sqr"
            | "cube"
            | "floor"
            | "ceil"
            | "round"
            | "sign"
            | "isnan"
            | "isinf"
            | "isfinite"
            | "real"
            | "double"
            | "float"
            | "int"
            | "integer"
            | "bool"
            | "boolean"
            | "string"
            | "str"
            | "complex"
            | "atan2"
            | "pow"
            | "fmod"
            | "min"
            | "max"
            | "near"
            | "nearabs"
            | "iif"
            | "hms"
            | "dms"
            | "hdms"
            | "angdist"
            | "angdistx"
            | "normangle"
            | "anycone"
    )
}

fn function_type(
    lower: &str,
    name: &str,
    is_udf: bool,
    args: &[ExprType],
) -> Result<ExprType, TaqlError> {
    if is_udf {
        return Ok((Kind::Unknown, Shape::Unknown));
    }
    let first_pair = args
        .first()
        .copied()
        .unwrap_or((Kind::Unknown, Shape::Unknown));
    let (first, shape) = first_pair;
    let result = match lower {
        "abs" | "norm" => {
            first.require(NUMERIC, name)?;
            (
                if first == Kind::Complex {
                    Kind::Real
                } else {
                    first
                },
                shape,
            )
        }
        "arg" | "phase" | "imag" => {
            first.require(NUMERIC, name)?;
            (Kind::Real, shape)
        }
        "asin" | "acos" | "atan" | "sin" | "cos" | "tan" | "sinh" | "cosh" | "tanh" | "exp"
        | "log" | "ln" | "log10" | "sqrt" | "conj" => {
            first.require(NUMERIC, name)?;
            (
                if first == Kind::Complex {
                    Kind::Complex
                } else {
                    Kind::Real
                },
                shape,
            )
        }
        "square" | "sqr" | "cube" => {
            first.require(NUMERIC, name)?;
            (first, shape)
        }
        "floor" | "ceil" | "round" | "sign" => {
            first.require(REAL, name)?;
            (first, shape)
        }
        "any" | "all" => {
            first.require(&[Kind::Bool], name)?;
            scalar(Kind::Bool)
        }
        "ntrue" | "nfalse" => {
            first.require(&[Kind::Bool], name)?;
            scalar(Kind::Int)
        }
        "isnan" | "isinf" | "isfinite" => {
            first.require(NUMERIC, name)?;
            (Kind::Bool, shape)
        }
        "real" | "double" | "float" => (Kind::Real, shape),
        "int" | "integer" => (Kind::Int, shape),
        "bool" | "boolean" => (Kind::Bool, shape),
        "string" | "str" => (Kind::Text, shape),
        "complex" => scalar(Kind::Complex),
        "isnull" | "isdefined" | "near" | "nearabs" | "iscolumn" | "iskeyword" | "anycone" => {
            scalar(Kind::Bool)
        }
        "rownumber" | "rownr" | "rowid" | "nelements" | "ndim" | "count" => scalar(Kind::Int),
        "pi" | "e" | "c" | "rand" | "angdist" | "angdistx" | "normangle" => scalar(Kind::Real),
        "hms" | "dms" | "hdms" => scalar(Kind::Text),
        "shape" => (Kind::Int, Shape::Array(Some(1))),
        "datetime" | "ctod" => {
            require_scalar_arg(first_pair, &[Kind::Text], name)?;
            scalar(Kind::Date)
        }
        "date" => {
            require_scalar_arg(first_pair, DATE_INPUT, name)?;
            scalar(Kind::Date)
        }
        "mjd" | "time" => {
            require_scalar_arg(first_pair, DATE_INPUT, name)?;
            scalar(Kind::Real)
        }
        "year" | "month" | "day" | "weekday" | "dow" | "week" => {
            require_scalar_arg(first_pair, DATE_INPUT, name)?;
            scalar(Kind::Int)
        }
        "mjdtodate" | "mjd2date" | "cmonth" | "cdow" | "cdate" | "ctime" => {
            require_scalar_arg(first_pair, DATE_INPUT, name)?;
            scalar(Kind::Text)
        }
        "upper" | "upcase" | "lower" | "downcase" | "trim" | "ltrim" | "rtrim" | "capitalize"
        | "sreverse" | "reversestring" | "pattern" | "sqlpattern" => {
            require_scalar_arg(first_pair, &[Kind::Text], name)?;
            scalar(Kind::Text)
        }
        "length" | "strlen" | "len" => {
            require_scalar_arg(first_pair, &[Kind::Text], name)?;
            scalar(Kind::Int)
        }
        "substr" | "substring" => {
            require_scalar_arg(first_pair, &[Kind::Text], name)?;
            for &arg in &args[1..] {
                require_scalar_arg(arg, &[Kind::Int], name)?;
            }
            scalar(Kind::Text)
        }
        "replace" => {
            for &arg in args {
                require_scalar_arg(arg, &[Kind::Text], name)?;
            }
            scalar(Kind::Text)
        }
        "atan2" | "pow" => {
            for &arg in args {
                arg.0.require(REAL, name)?;
            }
            scalar(Kind::Real)
        }
        "fmod" => {
            for &arg in args {
                arg.0.require(REAL, name)?;
            }
            if args.len() == 2 && args[0].0 == Kind::Int && args[1].0 == Kind::Int {
                scalar(Kind::Int)
            } else {
                scalar(Kind::Real)
            }
        }
        "min" | "max" if args.len() == 2 => (args[0].0.combine(args[1].0)?, Shape::Scalar),
        "iif" if args.len() == 3 => {
            args[0].0.require(&[Kind::Bool], name)?;
            (
                args[1].0.combine(args[2].0)?,
                args[0].1.combine(args[1].1).combine(args[2].1),
            )
        }
        _ => (Kind::Unknown, Shape::Unknown),
    };
    Ok(result)
}

/// Detect array keys before a sort even when WHERE selected no rows.
/// Dynamic return types still need the per-row check.
pub(super) fn known_array(expr: &Expr, table: &Table) -> bool {
    // The record checker leaves these builtins dynamic. A sort key
    // cannot use their array result, even if no rows survive WHERE.
    if let Expr::FunctionCall { name, .. } = expr
        && matches!(
            name.to_ascii_lowercase().as_str(),
            "shape"
                | "array"
                | "marray"
                | "nullarray"
                | "resize"
                | "transpose"
                | "areverse"
                | "diagonal"
                | "flatten"
                | "arrayflatten"
                | "arraydata"
                | "getarrdata"
                | "arraymask"
                | "getarrmask"
                | "negatemask"
                | "replacemasked"
                | "replaceunmasked"
        )
        && !functions::has_udf(name)
    {
        return true;
    }
    matches!(check(expr, table), Ok((_, Shape::Array(_))))
}
