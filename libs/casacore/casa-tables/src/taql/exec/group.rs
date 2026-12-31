// SPDX-License-Identifier: LGPL-3.0-or-later
//! GROUP BY execution, array-AVG resolution, and post-HAVING ordering/pagination.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use casa_core::{RecordField, RecordValue, Value};

use super::super::ast::{
    self, AggregateFunc, Expr, IndexElement, Literal, OrderBySpec, SelectColumn, SelectStatement,
};
use super::super::error::TaqlError;
use super::super::eval::{EvalContext, ExprValue, eval_expr};
use super::convert::{col_schema_from_value, expr_value_to_value_untyped};
use super::{ExprValueKey, GroupKey, TaqlResult, apply_select_limits, extract_column_names};
use crate::taql::aggregate::Accumulator;

/// Execute a SELECT with GROUP BY or aggregates.
pub(super) fn execute_group_by(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    let row_count = table.row_count();
    let style = sel.style;

    let row_indices: Vec<usize> = if let Some(ref where_clause) = sel.where_clause {
        let mut resolved = Cow::Borrowed(where_clause);
        if expr_has_avg(where_clause) {
            let mut cloned = where_clause.clone();
            if resolve_array_avg(&mut cloned, table) {
                resolved = Cow::Owned(cloned);
            }
        }
        let mut indices = Vec::new();
        for i in 0..row_count {
            let row = table
                .row_accessor()
                .row(i)
                .map_err(|err| TaqlError::Table(err.to_string()))?;
            let ctx = EvalContext {
                row,
                row_index: i,
                style,
                measures: table.measures_provider(),
            };
            let val = eval_expr(&resolved, &ctx)?;
            if val.to_bool()? {
                indices.push(i);
            }
        }
        indices
    } else if sel.group_by.is_empty() {
        // No selection or keys: the entire table forms one implicit group.
        return materialize_groups(sel, table, std::iter::once(0..row_count));
    } else {
        (0..row_count).collect()
    };

    if sel.group_by.is_empty() {
        return materialize_groups(sel, table, std::iter::once(row_indices.iter().copied()));
    }
    let groups = group_rows(&row_indices, &sel.group_by, table, style)?;
    materialize_groups(sel, table, groups.iter().map(|rows| rows.iter().copied()))
}

fn materialize_groups<I>(
    sel: &SelectStatement,
    table: &crate::Table,
    groups: impl IntoIterator<Item = I>,
) -> Result<TaqlResult, TaqlError>
where
    I: ExactSizeIterator<Item = usize> + DoubleEndedIterator + Clone,
{
    if !sel.order_by.is_empty() || sel.offset.is_some() || sel.limit.is_some() {
        return materialize_groups_ordered(sel, table, groups);
    }

    let style = sel.style;
    let col_names = extract_column_names(&sel.columns, table)?;

    let mut record_rows: Vec<RecordValue> = Vec::new();
    for (ordinal, group) in groups.into_iter().enumerate() {
        if group.len() == 0 {
            continue;
        }
        // Compute aggregate values for this group
        let mut col_values: Vec<ExprValue> = Vec::new();
        for col in &sel.columns {
            let val = eval_aggregate_column(&col.expr, group.clone(), ordinal, table, style)?;
            col_values.push(val);
        }

        // HAVING filter
        if let Some(ref having) = sel.having {
            let having_val = eval_aggregate_expr(having, group, ordinal, table, style)?;
            if !having_val.to_bool()? {
                continue;
            }
        }

        // Convert ExprValue row to RecordValue
        let fields: Vec<RecordField> = col_names
            .iter()
            .zip(&col_values)
            .map(|(name, val)| RecordField::new(name, expr_value_to_value_untyped(val)))
            .collect();
        record_rows.push(RecordValue::new(fields));
    }

    build_materialized_table(col_names, record_rows)
}

enum OrderBinding {
    Direct(usize),
    Expr(Expr),
}

fn prepare_group_order_bindings(
    order_by: &[OrderBySpec],
    col_names: &[String],
    table: &crate::Table,
) -> Result<(Vec<OrderBinding>, bool), TaqlError> {
    let mut bindings = Vec::with_capacity(order_by.len());
    let mut needs_source_row = false;
    for spec in order_by {
        let mut expr = spec.expr.clone();
        if expr_has_avg(&expr) {
            resolve_array_avg(&mut expr, table);
        }
        if expr_has_aggregate(&expr) {
            return Err(TaqlError::TypeError {
                message: "Error in select expression: Invalid use of an aggregate function \
                          (only use in SELECT or HAVING clause)"
                    .to_string(),
            });
        }
        if is_array_expr(&expr, table) {
            return Err(TaqlError::TypeError {
                message: "ORDERBY column/expression must be a scalar".into(),
            });
        }
        if let Expr::ColumnRef(cr) = &expr
            && cr.table.is_none()
            && let Some(idx) = col_names.iter().position(|name| name == &cr.column)
        {
            bindings.push(OrderBinding::Direct(idx));
        } else {
            if expr_needs_source_row(&expr, col_names) {
                needs_source_row = true;
            }
            bindings.push(OrderBinding::Expr(expr));
        }
    }
    Ok((bindings, needs_source_row))
}

fn expr_any(expr: &Expr, pred: &impl Fn(&Expr) -> bool) -> bool {
    if pred(expr) {
        return true;
    }
    match expr {
        Expr::Aggregate { arg, .. }
        | Expr::Unary { operand: arg, .. }
        | Expr::IsNull { expr: arg, .. }
        | Expr::BoundRowLookup { index: arg, .. } => expr_any(arg, pred),
        Expr::Binary { left, right, .. }
        | Expr::Like {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::RegexMatch {
            expr: left,
            pattern: right,
            ..
        } => expr_any(left, pred) || expr_any(right, pred),
        Expr::FunctionCall { args, .. } | Expr::ArrayLiteral(args) => {
            args.iter().any(|arg| expr_any(arg, pred))
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_any(expr, pred) || expr_any(low, pred) || expr_any(high, pred),
        Expr::In { expr, values, .. } => {
            expr_any(expr, pred) || values.iter().any(|v| expr_any(v, pred))
        }
        Expr::InSet { expr, elements, .. } => {
            expr_any(expr, pred)
                || elements.iter().any(|el| match el {
                    ast::InSetElement::Value(v) => expr_any(v, pred),
                    ast::InSetElement::Range { start, end, step } => [start, end, step]
                        .into_iter()
                        .flatten()
                        .any(|e| expr_any(e, pred)),
                })
        }
        Expr::ArrayIndex { array, indices } => {
            expr_any(array, pred)
                || indices.iter().any(|el| match el {
                    IndexElement::Single(e) => expr_any(e, pred),
                    IndexElement::Slice { start, end, step } => [start, end, step]
                        .into_iter()
                        .flatten()
                        .any(|e| expr_any(e, pred)),
                })
        }
        _ => false,
    }
}

fn expr_needs_source_row(expr: &Expr, col_names: &[String]) -> bool {
    expr_any(expr, &|node| match node {
        Expr::ColumnRef(cr) => {
            cr.table.is_some() || !col_names.iter().any(|name| name == &cr.column)
        }
        Expr::RowNumber | Expr::BoundRowLookup { .. } | Expr::BoundRowFunction(_) => true,
        Expr::FunctionCall { name, .. } => {
            name.eq_ignore_ascii_case("rowid")
                || name.eq_ignore_ascii_case("iscolumn")
                || name.eq_ignore_ascii_case("iskeyword")
                || name.eq_ignore_ascii_case("rand")
                || super::super::functions::has_udf(name)
        }
        _ => false,
    })
}

fn bind_group_order_expr(
    expr: &mut Expr,
    col_names: &[String],
    col_values: &[ExprValue],
) -> Result<(), TaqlError> {
    if let Expr::ColumnRef(cr) = expr
        && cr.table.is_none()
        && let Some(idx) = col_names.iter().position(|name| name == &cr.column)
    {
        *expr = Expr::PreparedConstant(Arc::new(col_values[idx].clone()));
        return Ok(());
    }
    expr.try_for_each_child_mut(&mut |child| bind_group_order_expr(child, col_names, col_values))
}

fn eval_group_sort_keys(
    bindings: &[OrderBinding],
    col_names: &[String],
    col_values: &[ExprValue],
    ctx: &EvalContext<'_>,
    ordinal: usize,
) -> Result<Vec<ExprValue>, TaqlError> {
    let mut keys = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let value = match binding {
            OrderBinding::Direct(idx) => col_values[*idx].clone(),
            OrderBinding::Expr(expr) => {
                let mut bound = expr.clone();
                bind_group_order_expr(&mut bound, col_names, col_values)?;
                eval_group_scalar(&bound, ctx, ordinal)?
            }
        };
        if matches!(value, ExprValue::Array(_) | ExprValue::MaskedArray(..)) {
            return Err(TaqlError::TypeError {
                message: "ORDERBY column/expression must be a scalar".into(),
            });
        }
        keys.push(value);
    }
    Ok(keys)
}

#[inline(never)]
fn materialize_groups_ordered<I>(
    sel: &SelectStatement,
    table: &crate::Table,
    groups: impl IntoIterator<Item = I>,
) -> Result<TaqlResult, TaqlError>
where
    I: ExactSizeIterator<Item = usize> + DoubleEndedIterator + Clone,
{
    let style = sel.style;
    let col_names = extract_column_names(&sel.columns, table)?;
    let (bindings, needs_source_row) =
        prepare_group_order_bindings(&sel.order_by, &col_names, table)?;
    let empty_row = RecordValue::default();

    let mut rows_values: Vec<Vec<ExprValue>> = Vec::new();
    let mut sort_keys: Vec<Vec<ExprValue>> = Vec::new();
    for (ordinal, group) in groups.into_iter().enumerate() {
        if group.len() == 0 {
            continue;
        }
        let mut col_values = Vec::with_capacity(sel.columns.len());
        for col in &sel.columns {
            col_values.push(eval_aggregate_column(
                &col.expr,
                group.clone(),
                ordinal,
                table,
                style,
            )?);
        }
        if let Some(ref having) = sel.having
            && !eval_aggregate_expr(having, group.clone(), ordinal, table, style)?.to_bool()?
        {
            continue;
        }
        if !bindings.is_empty() {
            let (row, row_index) = if needs_source_row {
                let idx = group.clone().next_back().unwrap_or(0);
                let row = table
                    .row_accessor()
                    .row(idx)
                    .map_err(|err| TaqlError::Table(err.to_string()))?;
                (row, idx)
            } else {
                (&empty_row, 0)
            };
            let ctx = EvalContext {
                row,
                row_index,
                style,
                measures: table.measures_provider(),
            };
            sort_keys.push(eval_group_sort_keys(
                &bindings,
                &col_names,
                &col_values,
                &ctx,
                ordinal,
            )?);
        }
        rows_values.push(col_values);
    }

    let mut indices: Vec<usize> = (0..rows_values.len()).collect();
    if !sel.order_by.is_empty() {
        sort_group_indices(&mut indices, &sort_keys, &sel.order_by, sel.order_distinct);
    }
    if sel.offset.is_some() || sel.limit.is_some() {
        indices = apply_select_limits(indices, sel.offset.as_ref(), sel.limit.as_ref(), style)?;
    }

    let record_rows = indices
        .into_iter()
        .map(|idx| {
            let fields = col_names
                .iter()
                .zip(&rows_values[idx])
                .map(|(name, val)| RecordField::new(name, expr_value_to_value_untyped(val)))
                .collect();
            RecordValue::new(fields)
        })
        .collect();
    build_materialized_table(col_names, record_rows)
}

fn sort_group_indices(
    indices: &mut Vec<usize>,
    sort_keys: &[Vec<ExprValue>],
    order_by: &[OrderBySpec],
    order_distinct: bool,
) {
    indices.sort_by(|&a, &b| {
        for (i, spec) in order_by.iter().enumerate() {
            let cmp = sort_keys[a][i]
                .compare(&sort_keys[b][i])
                .unwrap_or(std::cmp::Ordering::Equal);
            let cmp = if spec.ascending { cmp } else { cmp.reverse() };
            if cmp != std::cmp::Ordering::Equal {
                return cmp;
            }
        }
        std::cmp::Ordering::Equal
    });
    if order_distinct {
        let mut seen: HashSet<GroupKey> = HashSet::new();
        indices.retain(|&idx| {
            let key = GroupKey(sort_keys[idx].iter().cloned().map(ExprValueKey).collect());
            seen.insert(key)
        });
    }
}

fn build_materialized_table(
    col_names: Vec<String>,
    record_rows: Vec<RecordValue>,
) -> Result<TaqlResult, TaqlError> {
    use crate::schema::{ColumnSchema, TableSchema};

    let mut mat_table = if let Some(first_row) = record_rows.first() {
        let schema_cols: Vec<ColumnSchema> = col_names
            .iter()
            .map(|name| col_schema_from_value(name, first_row.get(name)))
            .collect();
        if let Ok(schema) = TableSchema::new(schema_cols) {
            crate::Table::with_schema_memory(schema)
        } else {
            crate::Table::new_memory()
        }
    } else {
        crate::Table::new_memory()
    };

    for row in record_rows {
        mat_table
            .add_row(row)
            .map_err(|e| TaqlError::Table(format!("group-by materialization error: {e}")))?;
    }

    Ok(TaqlResult::Materialized {
        table: Box::new(mat_table),
    })
}

/// Group rows by GROUP BY expressions, returning groups of row indices.
pub(super) fn group_rows(
    row_indices: &[usize],
    group_by: &[Expr],
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<Vec<Vec<usize>>, TaqlError> {
    let mut groups: HashMap<GroupKey, Vec<usize>> = HashMap::new();
    let mut key_order: Vec<GroupKey> = Vec::new();

    for &row_idx in row_indices {
        let row = table
            .row_accessor()
            .row(row_idx)
            .map_err(|err| TaqlError::Table(err.to_string()))?;
        let ctx = EvalContext {
            row,
            row_index: row_idx,
            style,
            measures: table.measures_provider(),
        };
        let key = GroupKey(
            group_by
                .iter()
                .map(|expr| eval_expr(expr, &ctx).map(ExprValueKey))
                .collect::<Result<_, _>>()?,
        );

        if !groups.contains_key(&key) {
            key_order.push(key.clone());
        }
        groups.entry(key).or_default().push(row_idx);
    }

    // Return groups in insertion order
    Ok(key_order
        .into_iter()
        .filter_map(|k| groups.remove(&k))
        .collect())
}

/// Evaluate an aggregate column expression for a group of rows.
fn eval_aggregate_column(
    expr: &Expr,
    mut group: impl ExactSizeIterator<Item = usize> + DoubleEndedIterator,
    ordinal: usize,
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<ExprValue, TaqlError> {
    match expr {
        Expr::Aggregate {
            func: AggregateFunc::Count,
            arg,
        } if matches!(**arg, Expr::Star) => {
            // GCOUNT() and GCOUNT(*) count selected rows without fetching their values.
            i64::try_from(group.len())
                .map(ExprValue::Int)
                .map_err(|_| TaqlError::Table("group count exceeds Int64".into()))
        }
        Expr::Aggregate { func, arg } => {
            let mut acc = Accumulator::new(*func);
            let direct_col = if *func == AggregateFunc::GroupMean {
                direct_mean_source(arg)
            } else {
                None
            };
            for row_idx in group {
                let row = table
                    .row(row_idx)
                    .map_err(|err| TaqlError::Table(err.to_string()))?;
                // GROWID collects row indices; others evaluate the expression.
                if *func == AggregateFunc::RowId {
                    acc.accumulate_row_id(row_idx as i64);
                    continue;
                }
                if let Some((data_name, flag_name)) = direct_col
                    && let Some(data_val) = row.get(data_name)
                {
                    let flags = match flag_name {
                        Some(name) => match row.get(name) {
                            Some(Value::Array(casa_core::ArrayValue::Bool(mask))) => Some(mask),
                            _ => None,
                        },
                        None => None,
                    };
                    if (flag_name.is_none() || flags.is_some())
                        && acc.try_accumulate_table_array(data_val, flags)?
                    {
                        continue;
                    }
                }
                let ctx = EvalContext {
                    row,
                    row_index: row_idx,
                    style,
                    measures: table.measures_provider(),
                };
                let val = if matches!(**arg, Expr::Star) {
                    ExprValue::Int(1)
                } else {
                    eval_expr(arg, &ctx)?
                };
                acc.try_accumulate(&val)?;
            }
            Ok(acc.finish())
        }
        _ => {
            // Non-aggregate expressions read the final selected source row.
            let Some(row_idx) = group.next_back() else {
                return Ok(ExprValue::Null);
            };
            let row = table
                .row_accessor()
                .row(row_idx)
                .map_err(|err| TaqlError::Table(err.to_string()))?;
            let ctx = EvalContext {
                row,
                row_index: row_idx,
                style,
                measures: table.measures_provider(),
            };
            eval_group_scalar(expr, &ctx, ordinal)
        }
    }
}

fn direct_mean_source(arg: &Expr) -> Option<(&str, Option<&str>)> {
    match arg {
        Expr::ColumnRef(col) if col.table.is_none() => Some((col.column.as_str(), None)),
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("marray")
                && !super::super::functions::has_udf("marray") =>
        {
            match args.as_slice() {
                [Expr::ColumnRef(data), Expr::ColumnRef(flag)]
                    if data.table.is_none() && flag.table.is_none() =>
                {
                    Some((data.column.as_str(), Some(flag.column.as_str())))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// ROWID() and registered functions see the source row. Only the built-in
/// ROWNUMBER()/ROWNR() use the group position before HAVING, even when
/// both identifiers occur inside the same scalar expression.
fn eval_group_scalar(
    expr: &Expr,
    ctx: &EvalContext<'_>,
    ordinal: usize,
) -> Result<ExprValue, TaqlError> {
    // Ordinary arithmetic and calls on source columns need no expression
    // copy per group. Unclassified nodes go through the full operand walk.
    fn source_only(expr: &Expr) -> bool {
        match expr {
            Expr::ColumnRef(_) | Expr::Literal(_) | Expr::RowNumber => true,
            Expr::Unary { operand, .. } => source_only(operand),
            Expr::Binary { left, right, .. } => source_only(left) && source_only(right),
            Expr::FunctionCall { args, .. } => !args.is_empty() && args.iter().all(source_only),
            _ => false,
        }
    }
    if ctx.row_index == ordinal || source_only(expr) {
        return eval_expr(expr, ctx);
    }

    fn bind(expr: &mut Expr, number: i64) -> Result<(), TaqlError> {
        if let Expr::FunctionCall { name, args } = expr
            && args.is_empty()
            && (name.eq_ignore_ascii_case("rownumber") || name.eq_ignore_ascii_case("rownr"))
            && !super::super::functions::has_udf(name)
        {
            *expr = Expr::Literal(Literal::Int(number));
            return Ok(());
        }
        expr.try_for_each_child_mut(&mut |child| bind(child, number))
    }

    let mut bound = expr.clone();
    bind(
        &mut bound,
        (ordinal + usize::from(ctx.style.is_one_based())) as i64,
    )?;
    eval_expr(&bound, ctx)
}

/// Evaluate an aggregate expression (used for HAVING).
pub(super) fn eval_aggregate_expr(
    expr: &Expr,
    group: impl ExactSizeIterator<Item = usize> + DoubleEndedIterator + Clone,
    ordinal: usize,
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<ExprValue, TaqlError> {
    match expr {
        Expr::Binary { left, op, right } => {
            let lval = eval_aggregate_expr(left, group.clone(), ordinal, table, style)?;
            let rval = eval_aggregate_expr(right, group, ordinal, table, style)?;
            super::super::eval::eval_expr(
                &Expr::Binary {
                    left: Box::new(Expr::Literal(expr_value_to_literal(&lval))),
                    op: *op,
                    right: Box::new(Expr::Literal(expr_value_to_literal(&rval))),
                },
                &EvalContext {
                    row: &RecordValue::new(vec![]),
                    row_index: 0,
                    style,
                    measures: table.measures_provider(),
                },
            )
        }
        _ => eval_aggregate_column(expr, group, ordinal, table, style),
    }
}

pub(super) fn expr_value_to_literal(val: &ExprValue) -> Literal {
    match val {
        ExprValue::Bool(b) => Literal::Bool(*b),
        ExprValue::Int(n) => Literal::Int(*n),
        ExprValue::Float(v) => Literal::Float(*v),
        ExprValue::Quantity(q) => Literal::Quantity {
            value: q.value(),
            unit: q.unit().name().to_string(),
        },
        ExprValue::Complex(c) => Literal::Complex(*c),
        ExprValue::String(s) => Literal::String(s.clone()),
        ExprValue::DateTime(v) => Literal::Float(*v),
        ExprValue::Array(_) | ExprValue::MaskedArray(..) => Literal::Null, // arrays have no literal form
        ExprValue::Regex { pattern, flags } => Literal::Regex {
            pattern: pattern.clone(),
            flags: flags.clone(),
        },
        ExprValue::Null => Literal::Null,
    }
}

// ── Aggregate / array-AVG resolution helpers ──

/// Check if any column in the SELECT list contains aggregate functions.
pub(super) fn has_aggregates_in_columns(columns: &[SelectColumn]) -> bool {
    columns.iter().any(|c| expr_has_aggregate(&c.expr))
}

/// Check if any column in the SELECT list contains a group aggregate after resolving `AVG(array)`.
pub(in crate::taql) fn has_group_aggregates(
    columns: &[SelectColumn],
    table: &crate::Table,
) -> bool {
    let resolved = resolve_columns_array_avg(columns, table);
    has_aggregates_in_columns(&resolved)
}

fn expr_has_aggregate(expr: &Expr) -> bool {
    expr_any(expr, &|node| matches!(node, Expr::Aggregate { .. }))
}

pub(super) fn expr_has_avg(expr: &Expr) -> bool {
    expr_any(expr, &|node| {
        matches!(
            node,
            Expr::Aggregate {
                func: AggregateFunc::Avg,
                ..
            }
        )
    })
}

/// Rewrite `AVG(array)` nodes to per-cell `FunctionCall("avg", [array])` in post-order.
///
/// Returns `true` if any node was rewritten.
pub(super) fn resolve_array_avg(expr: &mut Expr, table: &crate::Table) -> bool {
    let mut changed = false;
    let _ = expr.try_for_each_child_mut::<std::convert::Infallible>(&mut |child| {
        changed |= resolve_array_avg(child, table);
        Ok(())
    });
    if let Expr::Aggregate {
        func: AggregateFunc::Avg,
        arg,
    } = expr
        && is_array_expr(arg, table)
    {
        let owned_arg = std::mem::replace(arg.as_mut(), Expr::Star);
        *expr = Expr::FunctionCall {
            name: "avg".into(),
            args: vec![owned_arg],
        };
        return true;
    }
    changed
}

pub(super) fn resolve_columns_array_avg<'a>(
    columns: &'a [SelectColumn],
    table: &crate::Table,
) -> Cow<'a, [SelectColumn]> {
    if !columns.iter().any(|c| expr_has_avg(&c.expr)) {
        return Cow::Borrowed(columns);
    }
    let mut cloned = columns.to_vec();
    let mut changed = false;
    for col in &mut cloned {
        changed |= resolve_array_avg(&mut col.expr, table);
    }
    if changed {
        Cow::Owned(cloned)
    } else {
        Cow::Borrowed(columns)
    }
}

pub(super) fn resolve_select_array_avg<'a>(
    sel: &'a SelectStatement,
    table: &crate::Table,
) -> Cow<'a, SelectStatement> {
    let needs_check = sel.columns.iter().any(|c| expr_has_avg(&c.expr))
        || sel.where_clause.as_ref().is_some_and(expr_has_avg)
        || sel.having.as_ref().is_some_and(expr_has_avg);
    if !needs_check {
        return Cow::Borrowed(sel);
    }
    let mut cloned = sel.clone();
    let mut changed = false;
    for col in &mut cloned.columns {
        changed |= resolve_array_avg(&mut col.expr, table);
    }
    if let Some(ref mut w) = cloned.where_clause {
        changed |= resolve_array_avg(w, table);
    }
    if let Some(ref mut h) = cloned.having {
        changed |= resolve_array_avg(h, table);
    }
    if changed {
        Cow::Owned(cloned)
    } else {
        Cow::Borrowed(sel)
    }
}

fn is_array_expr(expr: &Expr, table: &crate::Table) -> bool {
    match expr {
        Expr::ArrayLiteral(_) => true,
        Expr::ColumnRef(col) => table
            .schema()
            .and_then(|s| s.column(&col.column))
            .is_some_and(|c| matches!(c.column_type(), crate::ColumnType::Array(_))),
        Expr::Unary { operand, .. } => is_array_expr(operand, table),
        Expr::Binary { left, right, .. } => {
            is_array_expr(left, table) || is_array_expr(right, table)
        }
        Expr::ArrayIndex { indices, .. } => {
            indices
                .iter()
                .any(|el| matches!(el, IndexElement::Slice { .. }))
                || (indices.len() == 1
                    && matches!(&indices[0], IndexElement::Single(idx) if is_array_expr(idx, table)))
        }
        Expr::FunctionCall { name, args } => {
            if super::super::functions::has_udf(name) {
                return false;
            }
            let lower = name.to_ascii_lowercase();
            match lower.as_str() {
                "iif" => args.iter().any(|arg| is_array_expr(arg, table)),
                "shape" | "array" | "marray" | "nullarray" | "resize" | "transpose"
                | "areverse" | "diagonal" | "flatten" | "arrayflatten" | "arraydata"
                | "getarrdata" | "arraymask" | "getarrmask" | "negatemask" | "replacemasked"
                | "replaceunmasked" => true,
                "abs" | "norm" | "arg" | "phase" | "real" | "float" | "double" | "imag" | "int"
                | "integer" | "bool" | "boolean" | "conj" | "sin" | "cos" | "tan" | "asin"
                | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "exp" | "log" | "ln" | "log10"
                | "sqrt" | "square" | "sqr" | "cube" | "floor" | "ceil" | "round" | "sign"
                | "isnan" | "isinf" | "isfinite" => {
                    args.first().is_some_and(|arg| is_array_expr(arg, table))
                }
                _ => super::super::functions::reductions::Reduction::parse(&lower).is_some(),
            }
        }
        _ => false,
    }
}
