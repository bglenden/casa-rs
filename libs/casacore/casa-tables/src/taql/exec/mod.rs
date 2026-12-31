// SPDX-License-Identifier: LGPL-3.0-or-later
//! Query execution engine for TaQL.
//!
//! Executes parsed [`Statement`] nodes against
//! a [`Table`](crate::Table), producing [`TaqlResult`] values.
//!
//! The SELECT pipeline: WHERE filter → ORDER BY sort → DISTINCT → OFFSET → LIMIT → projection.
//!
//! # C++ reference
//!
//! `TaQLNode.cc` — `TaQLNode::process()`.

use std::collections::HashSet;

use casa_core::{RecordField, RecordValue, ScalarValue, Value};

use super::ast::{self, *};
use super::error::TaqlError;
use super::eval::{EvalContext, ExprValue, eval_expr};

mod convert;
mod group;
mod mutate;
mod projection_order;

use convert::{col_schema_from_value, expr_value_to_table_value, expr_value_to_value_untyped};
pub(crate) use convert::{expr_array_to_typed_value, expr_scalar_to_type};
pub(super) use group::has_group_aggregates;
use group::{
    eval_aggregate_expr, execute_group_by, expr_has_avg, group_rows, has_aggregates_in_columns,
    resolve_array_avg, resolve_columns_array_avg, resolve_select_array_avg,
};
use mutate::*;

/// The result of executing a TaQL statement.
#[derive(Debug)]
pub enum TaqlResult {
    /// SELECT result: row indices and column names for building a RefTable.
    Select {
        /// Matching row indices in the source table.
        row_indices: Vec<usize>,
        /// Column names to include (empty = all columns).
        columns: Vec<String>,
    },
    /// Materialized SELECT result: an in-memory table with computed values.
    ///
    /// Produced when SELECT columns contain expressions (not just column refs),
    /// or when GROUP BY / aggregate functions are used. The table holds the
    /// fully evaluated result rows.
    ///
    /// C++ equivalent: the result of `makeProjectExprTable()` → `doProjectExpr()`.
    Materialized {
        /// The in-memory result table (boxed to avoid large enum variant).
        table: Box<crate::Table>,
    },
    /// UPDATE result.
    Update {
        /// Number of rows modified.
        rows_affected: usize,
    },
    /// INSERT result.
    Insert {
        /// Number of rows inserted.
        rows_inserted: usize,
    },
    /// DELETE result.
    Delete {
        /// Number of rows deleted.
        rows_deleted: usize,
    },
    /// COUNT SELECT result.
    Count {
        /// Number of matching rows.
        count: usize,
    },
    /// CREATE TABLE result.
    CreateTable {
        /// Path of the created table.
        table_name: String,
    },
    /// DROP TABLE result.
    DropTable {
        /// Path of the dropped table.
        table_name: String,
    },
}

/// Extended execution outcome carrying modified/inserted row indices.
#[derive(Debug)]
pub struct TaqlExecution {
    /// Primary statement result.
    pub result: TaqlResult,
    /// Affected row indices in the target table (`UPDATE`, `INSERT`).
    pub affected_rows: Vec<usize>,
}

/// Execute a parsed TaQL statement against a mutable table, returning both
/// the [`TaqlResult`] and any affected row indices.
pub fn execute_with_rows(
    stmt: &Statement,
    table: &mut crate::Table,
) -> Result<TaqlExecution, TaqlError> {
    match stmt {
        Statement::Select(sel) => Ok(TaqlExecution {
            result: execute_select(sel, table)?,
            affected_rows: Vec::new(),
        }),
        Statement::CountSelect(sel) => Ok(TaqlExecution {
            result: execute_count_select(sel, table)?,
            affected_rows: Vec::new(),
        }),
        Statement::Count(cnt) => Ok(TaqlExecution {
            result: execute_count(cnt, table)?,
            affected_rows: Vec::new(),
        }),
        Statement::Update(upd) => execute_update_with_rows(upd, table),
        Statement::Insert(ins) => execute_insert_with_rows(ins, table),
        Statement::Delete(del) => Ok(TaqlExecution {
            result: execute_delete(del, table)?,
            affected_rows: Vec::new(),
        }),
        Statement::Calc(calc) => Ok(TaqlExecution {
            result: execute_calc(calc, table)?,
            affected_rows: Vec::new(),
        }),
        Statement::CreateTable(ct) => Ok(TaqlExecution {
            result: execute_create_table(ct)?,
            affected_rows: Vec::new(),
        }),
        Statement::DropTable(dt) => Ok(TaqlExecution {
            result: execute_drop_table(dt)?,
            affected_rows: Vec::new(),
        }),
        Statement::AlterTable(alt) => Ok(TaqlExecution {
            result: execute_alter_table(alt, table)?,
            affected_rows: Vec::new(),
        }),
    }
}

/// Execute a parsed TaQL statement against a mutable table, materializing
/// computed `SELECT` projections and returning affected row indices.
pub fn execute_for_tool(
    stmt: &Statement,
    table: &mut crate::Table,
) -> Result<TaqlExecution, TaqlError> {
    let exec = execute_with_rows(stmt, table)?;
    if let TaqlResult::Select {
        ref row_indices,
        ref columns,
    } = exec.result
        && let Statement::Select(sel) = stmt
        && !sel.columns.is_empty()
        && has_computed_columns(&sel.columns)
    {
        return Ok(TaqlExecution {
            result: materialize_select(sel, row_indices, columns, table)?,
            affected_rows: Vec::new(),
        });
    }
    Ok(exec)
}

/// Read-only counterpart to [`execute_for_tool`] for `SELECT` and `COUNT`.
pub fn execute_readonly_for_tool(
    stmt: &Statement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    execute_materializing_readonly(stmt, table)
}

/// Execute a parsed TaQL statement against a table.
pub fn execute(stmt: &Statement, table: &mut crate::Table) -> Result<TaqlResult, TaqlError> {
    execute_with_rows(stmt, table).map(|exec| exec.result)
}

/// Execute a parsed TaQL statement against a table without allowing mutation.
pub fn execute_readonly(stmt: &Statement, table: &crate::Table) -> Result<TaqlResult, TaqlError> {
    match stmt {
        Statement::Select(sel) => execute_select(sel, table),
        Statement::CountSelect(sel) => execute_count_select(sel, table),
        Statement::Count(cnt) => execute_count(cnt, table),
        Statement::Calc(calc) => execute_calc(calc, table),
        _ => Err(TaqlError::Table(
            "statement requires mutable table access".to_string(),
        )),
    }
}

/// Evaluate WHERE, JOIN, ORDER BY, NODUPLICATES, DISTINCT, OFFSET, and LIMIT for a SELECT.
pub(super) fn select_row_indices(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<Vec<usize>, TaqlError> {
    select_rows_impl(sel, table, false)
}

/// Evaluate a row-view selection. A GROUP BY keeps one source row per group
/// instead of constructing a new table of aggregate columns.
///
/// # Errors
/// A query expression is invalid or a referenced cell cannot be read.
pub fn select_view_rows(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<Vec<usize>, TaqlError> {
    select_rows_impl(sel, table, true)
}

fn select_rows_impl(
    sel: &SelectStatement,
    table: &crate::Table,
    project_groups: bool,
) -> Result<Vec<usize>, TaqlError> {
    let row_count = table.row_count();
    let style = sel.style;

    // 1. WHERE filter
    let mut row_indices: Vec<usize> = if let Some(ref where_clause) = sel.where_clause {
        let mut where_clause = where_clause.clone();
        if expr_has_avg(&where_clause) {
            resolve_array_avg(&mut where_clause, table);
        }
        super::mscal_lookup::bind(&mut where_clause, table, style)?;
        super::mscal_help::fold_filter(&mut where_clause, table, style)?;
        let scalar_guard = super::type_check::can_short_circuit(&where_clause, table)?;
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
            let selected = if scalar_guard {
                super::selection_filter::matches_where(&where_clause, &ctx, scalar_guard)?
            } else {
                eval_expr(&where_clause, &ctx)?.to_bool()?
            };
            if selected {
                indices.push(i);
            }
        }
        indices
    } else {
        (0..row_count).collect()
    };

    // 1b. JOIN — nested-loop join against same table (self-join)
    if !sel.joins.is_empty() {
        row_indices = execute_joins(&row_indices, &sel.joins, table, style)?;
    }

    if project_groups && !sel.group_by.is_empty() {
        let resolved_having = sel.having.as_ref().map(|having| {
            if expr_has_avg(having) {
                let mut cloned = having.clone();
                resolve_array_avg(&mut cloned, table);
                std::borrow::Cow::Owned(cloned)
            } else {
                std::borrow::Cow::Borrowed(having)
            }
        });
        let groups = group_rows(&row_indices, &sel.group_by, table, style)?;
        row_indices.clear();
        for (ordinal, group) in groups.into_iter().enumerate() {
            if let Some(having) = &resolved_having
                && !eval_aggregate_expr(having, group.iter().copied(), ordinal, table, style)?
                    .to_bool()?
            {
                continue;
            }
            if let Some(&last) = group.last() {
                row_indices.push(last);
            }
        }
    }

    // 2. ORDER BY
    let projected = if sel.distinct || !sel.order_by.is_empty() {
        projection_order::prepare(sel, table)?
    } else {
        None
    };
    let order_by = projected.as_deref().unwrap_or(&sel.order_by);
    if !order_by.is_empty() {
        // Select the key checks once, outside the per-row evaluation loop.
        if projected.is_some() {
            sort_rows::<true>(&mut row_indices, order_by, table, style)?;
        } else {
            sort_rows::<false>(&mut row_indices, order_by, table, style)?;
        }
        if sel.order_distinct {
            let order_exprs: Vec<Expr> = order_by.iter().map(|s| s.expr.clone()).collect();
            deduplicate_by_exprs(&mut row_indices, &order_exprs, table, style)?;
        }
    }

    // 3. DISTINCT
    if sel.distinct {
        deduplicate_rows(&mut row_indices, &sel.columns, table, style)?;
    }

    if sel.offset.is_none() && sel.limit.is_none() {
        return Ok(row_indices);
    }
    apply_select_limits(row_indices, sel.offset.as_ref(), sel.limit.as_ref(), style)
}

/// Apply casacore's signed row-view OFFSET and LIMIT to selected row indices.
/// A zero limit preserves the rows after the offset. Bounds are evaluated
/// in the default TaQL style and rounded to the nearest row, ties away from zero.
///
/// # Errors
/// An offset or limit cannot be evaluated as a numeric scalar.
pub fn apply_view_limits(
    rows: Vec<usize>,
    offset: Option<&Expr>,
    limit: Option<&Expr>,
) -> Result<Vec<usize>, TaqlError> {
    apply_select_limits(rows, offset, limit, ast::IndexStyle::default())
}

fn apply_select_limits(
    mut rows: Vec<usize>,
    offset: Option<&Expr>,
    limit: Option<&Expr>,
    style: ast::IndexStyle,
) -> Result<Vec<usize>, TaqlError> {
    let bound = |expr: &Expr| {
        // TableParseQuery::evalIntScaExpr rounds before resolving negative
        // positions. Truncating 0.5 to zero would remove the limit entirely.
        let value = match eval_bound(expr, style)? {
            ExprValue::Int(n) => n as f64,
            ExprValue::Float(n) => n,
            ExprValue::Quantity(q) => q.value(),
            _ => {
                return Err(TaqlError::TypeError {
                    message: "LIMIT and OFFSET require numeric scalars".into(),
                });
            }
        };
        // Pinned CASA converts non-finite and out-of-range bounds to
        // Int64::MIN. Rust's NaN cast would give zero (unlimited).
        if !(i64::MIN as f64..i64::MAX as f64).contains(&value) {
            return Ok(i64::MIN);
        }
        Ok((value + 0.5_f64.copysign(value)) as i64)
    };
    let count = rows.len() as i64;
    let from_end = |value: i64| {
        if value < 0 {
            (count + value).max(0)
        } else {
            value
        }
    };
    let offset = offset.map(bound).transpose()?.unwrap_or(0);
    let limit = limit.map(bound).transpose()?.unwrap_or(0);
    let start = from_end(offset).min(count);
    let end = if limit == 0 {
        count
    } else {
        // Pinned Linux CASA returns an empty page when the signed end
        // overflows in TableParseQuery::doLimOff.
        let Some(end) = start.checked_add(from_end(limit)) else {
            return Ok(Vec::new());
        };
        end.min(count)
    };
    rows.truncate(end as usize);
    if start > 0 {
        rows.drain(..start as usize);
        // A view of the last few rows can outlive the query.
        rows.shrink_to_fit();
    }
    Ok(rows)
}

pub(super) fn select_columns_expr_list(
    columns: &[SelectColumn],
    table: &crate::Table,
) -> Result<Vec<Expr>, TaqlError> {
    if columns.is_empty() {
        let cols: Vec<Expr> = table
            .schema()
            .into_iter()
            .flat_map(|s| s.columns())
            .map(|c| {
                Expr::ColumnRef(ColumnRef {
                    table: None,
                    column: c.name().to_string(),
                })
            })
            .collect();
        return Ok(cols);
    }
    Ok(columns.iter().map(|c| c.expr.clone()).collect())
}

/// Execute a SELECT statement.
fn execute_select(sel: &SelectStatement, table: &crate::Table) -> Result<TaqlResult, TaqlError> {
    if sel.giving_expr.is_some() {
        return Err(TaqlError::TypeError {
            message:
                "Error in select expression: A query in a FROM can only have 'GIVING tablename'"
                    .to_string(),
        });
    }
    // Check for GROUP BY / aggregates (after resolving per-cell AVG(array))
    let sel = resolve_select_array_avg(sel, table);
    if !sel.group_by.is_empty() || has_aggregates_in_columns(&sel.columns) {
        return execute_group_by(&sel, table);
    }

    let row_indices = select_row_indices(&sel, table)?;

    // 6. Column projection
    let columns = extract_column_names(&sel.columns, table)?;

    Ok(TaqlResult::Select {
        row_indices,
        columns,
    })
}

/// Execute a parsed TaQL statement against a table, materializing computed SELECTs.
pub(crate) fn execute_materializing_readonly(
    stmt: &Statement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    let result = execute_readonly(stmt, table)?;
    match result {
        TaqlResult::Select {
            ref row_indices,
            ref columns,
        } => {
            if let Statement::Select(sel) = stmt
                && !sel.columns.is_empty()
                && has_computed_columns(&sel.columns)
            {
                return materialize_select(sel, row_indices, columns, table);
            }
            Ok(result)
        }
        other => Ok(other),
    }
}

/// Returns `true` if any SELECT column requires materialization.
///
/// A column needs materialization if it's not a plain `ColumnRef`, or if it
/// has an alias (which renames the column in the output).
fn has_computed_columns(columns: &[SelectColumn]) -> bool {
    columns.iter().any(|c| {
        // An alias on a ColumnRef renames the output column — must materialize
        if c.alias.is_some() {
            return true;
        }
        !matches!(&c.expr, Expr::ColumnRef(_))
    })
}

fn direct_sources<'a>(
    columns: &'a [SelectColumn],
    table: &'a crate::Table,
    occupied: &mut HashSet<&'a str>,
) -> Result<Option<Vec<&'a crate::ColumnSchema>>, TaqlError> {
    let Some(schema) = table.schema() else {
        return Ok(None);
    };
    let mut sources = Vec::new();
    for column in columns {
        let Expr::ColumnRef(cr) = &column.expr else {
            return Ok(None);
        };
        if cr.table.is_some() || !occupied.insert(cr.column.as_str()) {
            return Ok(None);
        }
        let Some(source) = schema.column(&cr.column) else {
            return Err(TaqlError::ColumnNotFound {
                name: cr.column.clone(),
            });
        };
        if matches!(source.column_type(), crate::ColumnType::Record) {
            return Ok(None);
        }
        sources.push(source);
    }

    Ok(Some(sources))
}

/// A direct rename preserves element types and array shape contracts, even
/// for empty results. Repeated or computed columns make the entire list an
/// expression projection in casacore.
fn project_renamed_columns(
    columns: &[SelectColumn],
    indices: &[usize],
    names: &[String],
    table: &crate::Table,
) -> Result<Option<crate::Table>, TaqlError> {
    let mut occupied = HashSet::new();
    let Some(sources) = direct_sources(columns, table, &mut occupied)? else {
        return Ok(None);
    };
    // The reference projects the original names first, then renames in order.
    let mut descriptors = Vec::with_capacity(sources.len());
    for (i, source) in sources.iter().enumerate() {
        occupied.remove(source.name());
        if !occupied.insert(&names[i]) {
            return Err(TaqlError::Table(format!(
                "TableDesc::renameColumn - new name {} already exists",
                names[i]
            )));
        }
        descriptors.push((*source).clone().renamed(names[i].clone()));
    }
    let schema =
        crate::TableSchema::new(descriptors).map_err(|e| TaqlError::Table(e.to_string()))?;
    let mut output = crate::Table::with_schema_memory(schema);
    for (i, source) in sources.iter().enumerate() {
        if let Some(keywords) = table.column_keywords(source.name()) {
            output.set_column_keywords(&names[i], keywords.clone());
        }
    }
    for &index in indices {
        let row = table
            .row_accessor()
            .row(index)
            .map_err(|e| TaqlError::Table(e.to_string()))?;
        let mut fields = Vec::with_capacity(sources.len());
        for (i, source) in sources.iter().enumerate() {
            if let Some(value) = row.get(source.name()) {
                fields.push(RecordField::new(&names[i], value.clone()));
            } else if !matches!(
                source.column_type(),
                crate::ColumnType::Array(crate::ArrayShapeContract::Variable { .. })
            ) {
                // Omit undefined variable arrays instead of fabricating empty cells.
                return Err(TaqlError::ColumnNotFound {
                    name: source.name().to_owned(),
                });
            }
        }
        output
            .add_row(RecordValue::new(fields))
            .map_err(|e| TaqlError::Table(format!("materialization error: {e}")))?;
    }
    Ok(Some(output))
}

/// Materialize a SELECT with computed columns into an in-memory Table.
///
/// Evaluates each column expression for each selected row and builds a new
/// Table containing the computed values.
///
/// C++ equivalent: `makeProjectExprTable()` → `doProjectExpr()` → `doUpdate()`.
fn materialize_select(
    sel: &SelectStatement,
    row_indices: &[usize],
    col_names: &[String],
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    use crate::schema::{ColumnSchema, TableSchema};

    let style = sel.style;

    if let Some(output) = project_renamed_columns(&sel.columns, row_indices, col_names, table)? {
        return Ok(TaqlResult::Materialized {
            table: Box::new(output),
        });
    }

    let resolved_columns = resolve_columns_array_avg(&sel.columns, table);

    // Build result rows by evaluating each expression per row
    let mut result_rows: Vec<RecordValue> = Vec::with_capacity(row_indices.len());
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
        let mut fields = Vec::with_capacity(resolved_columns.len());
        for (ci, col) in resolved_columns.iter().enumerate() {
            let val = eval_expr(&col.expr, &ctx)?;
            let value = expr_value_to_value_untyped(&val);
            fields.push(RecordField::new(&col_names[ci], value));
        }
        result_rows.push(RecordValue::new(fields));
    }

    // Computed expressions still determine their output types from the first row.
    let mut mat_table = if let Some(first_row) = result_rows.first() {
        let schema_cols: Vec<ColumnSchema> = col_names
            .iter()
            .map(|name| {
                let val = first_row.get(name);
                col_schema_from_value(name, val)
            })
            .collect();
        if let Ok(schema) = TableSchema::new(schema_cols) {
            crate::Table::with_schema_memory(schema)
        } else {
            crate::Table::new_memory()
        }
    } else {
        crate::Table::new_memory()
    };

    for row in result_rows {
        mat_table
            .add_row(row)
            .map_err(|e| TaqlError::Table(format!("materialization error: {e}")))?;
    }

    Ok(TaqlResult::Materialized {
        table: Box::new(mat_table),
    })
}

/// Execute a COUNT SELECT statement — returns the count of matching rows.
fn execute_count_select(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    let result = execute_select(sel, table)?;
    let count = match result {
        TaqlResult::Select { row_indices, .. } => row_indices.len(),
        TaqlResult::Materialized { ref table } => table.row_count(),
        _ => 0,
    };
    Ok(TaqlResult::Count { count })
}

/// Execute JOIN clauses using nested-loop against the same table (self-join).
///
/// For each left row in `left_rows`, scans all table rows for the right side
/// and evaluates the ON condition with a merged row context.
/// Returns the unique set of left-row indices that matched.
///
/// C++ reference: `TableParseJoin`.
fn execute_joins(
    left_rows: &[usize],
    joins: &[JoinClause],
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<Vec<usize>, TaqlError> {
    let mut result_rows: Vec<usize> = left_rows.to_vec();

    for join in joins {
        let right_count = table.row_count();
        let mut matched: Vec<usize> = Vec::new();
        let mut left_matched: HashSet<usize> = HashSet::new();

        for &left_idx in &result_rows {
            let left_row = table
                .row_accessor()
                .row(left_idx)
                .map_err(|err| TaqlError::Table(err.to_string()))?;
            let mut found_match = false;

            if join.join_type == JoinType::Cross {
                // Cross join: every left row pairs with every right row
                if !left_matched.contains(&left_idx) {
                    matched.push(left_idx);
                    left_matched.insert(left_idx);
                }
                continue;
            }

            for right_idx in 0..right_count {
                let right_row = table
                    .row_accessor()
                    .row(right_idx)
                    .map_err(|err| TaqlError::Table(err.to_string()))?;

                // Merge left and right rows for ON evaluation.
                // Fields from right are accessible with the join table alias prefix,
                // but for self-joins we merge into one context.
                let merged = merge_rows(left_row, right_row, join.table.alias.as_deref());

                let ctx = EvalContext {
                    row: &merged,
                    row_index: left_idx,
                    style,
                    measures: table.measures_provider(),
                };

                let passes = if let Some(ref on_expr) = join.on {
                    eval_expr(on_expr, &ctx)?.to_bool()?
                } else {
                    true
                };

                if passes {
                    found_match = true;
                    if left_matched.insert(left_idx) {
                        matched.push(left_idx);
                    }
                }
            }

            // LEFT JOIN: include unmatched left rows
            if join.join_type == JoinType::Left && !found_match && left_matched.insert(left_idx) {
                matched.push(left_idx);
            }
        }

        result_rows = matched;
    }

    Ok(result_rows)
}

/// Merge two rows into one, optionally prefixing right-side fields with an alias.
fn merge_rows<'a>(
    left: &'a RecordValue,
    right: &'a RecordValue,
    right_alias: Option<&str>,
) -> RecordValue {
    let mut fields: Vec<RecordField> = left
        .fields()
        .iter()
        .map(|f| RecordField::new(&f.name, f.value.clone()))
        .collect();

    for f in right.fields() {
        let name = if let Some(alias) = right_alias {
            format!("{}.{}", alias, f.name)
        } else {
            f.name.clone()
        };
        fields.push(RecordField::new(&name, f.value.clone()));
    }

    RecordValue::new(fields)
}

/// A wrapper around ExprValue that implements Hash+Eq for use as HashMap keys.
#[derive(Debug, Clone)]
struct ExprValueKey(ExprValue);

impl PartialEq for ExprValueKey {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (ExprValue::Bool(a), ExprValue::Bool(b)) => a == b,
            (ExprValue::Int(a), ExprValue::Int(b)) => a == b,
            (ExprValue::Float(a), ExprValue::Float(b)) => a.to_bits() == b.to_bits(),
            (ExprValue::Quantity(a), ExprValue::Quantity(b)) => {
                a.unit().conformant(b.unit())
                    && a.get_si_value().to_bits() == b.get_si_value().to_bits()
            }
            (ExprValue::Complex(a), ExprValue::Complex(b)) => {
                a.re.to_bits() == b.re.to_bits() && a.im.to_bits() == b.im.to_bits()
            }
            (ExprValue::String(a), ExprValue::String(b)) => a == b,
            (ExprValue::Null, ExprValue::Null) => true,
            _ => false,
        }
    }
}

impl Eq for ExprValueKey {}

impl std::hash::Hash for ExprValueKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(&self.0).hash(state);
        match &self.0 {
            ExprValue::Bool(b) => b.hash(state),
            ExprValue::Int(n) => n.hash(state),
            ExprValue::Float(v) => v.to_bits().hash(state),
            ExprValue::Quantity(q) => {
                q.unit().name().hash(state);
                q.get_si_value().to_bits().hash(state);
            }
            ExprValue::Complex(c) => {
                c.re.to_bits().hash(state);
                c.im.to_bits().hash(state);
            }
            ExprValue::String(s) => s.hash(state),
            ExprValue::DateTime(v) => v.to_bits().hash(state),
            ExprValue::Array(arr) => {
                arr.shape.hash(state);
                arr.data.len().hash(state);
            }
            ExprValue::MaskedArray(arr, mask) => {
                arr.shape.hash(state);
                arr.data.len().hash(state);
                mask.hash(state);
            }
            ExprValue::Regex { pattern, flags } => {
                pattern.hash(state);
                flags.hash(state);
            }
            ExprValue::Null => {}
        }
    }
}

/// Sort row indices by ORDER BY expressions.
fn sort_rows<const ARRAY_PROJECTION: bool>(
    row_indices: &mut [usize],
    order_by: &[OrderBySpec],
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<(), TaqlError> {
    // Pre-evaluate all sort keys for all rows to avoid repeated evaluation.
    let mut sort_keys: Vec<Vec<ExprValue>> = Vec::with_capacity(row_indices.len());
    for &row_idx in row_indices.iter() {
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
        let keys: Vec<ExprValue> = order_by
            .iter()
            .map(|spec| {
                let value = eval_expr(&spec.expr, &ctx)?;
                if ARRAY_PROJECTION {
                    projection_order::validate(&value)?;
                }
                Ok(value)
            })
            .collect::<Result<_, _>>()?;
        sort_keys.push(keys);
    }

    // Build index array and sort
    let mut indices: Vec<usize> = (0..row_indices.len()).collect();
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

    // Reorder row_indices according to sorted order
    let original: Vec<usize> = row_indices.to_vec();
    for (i, &sorted_idx) in indices.iter().enumerate() {
        row_indices[i] = original[sorted_idx];
    }
    Ok(())
}

/// Remove duplicate rows based on projected column values.
fn deduplicate_rows(
    row_indices: &mut Vec<usize>,
    columns: &[SelectColumn],
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<(), TaqlError> {
    let exprs: Vec<Expr> = columns.iter().map(|c| c.expr.clone()).collect();
    deduplicate_by_exprs(row_indices, &exprs, table, style)
}

/// Remove duplicate rows based on key expressions (`columns` empty -> all row columns).
fn deduplicate_by_exprs(
    row_indices: &mut Vec<usize>,
    exprs: &[Expr],
    table: &crate::Table,
    style: ast::IndexStyle,
) -> Result<(), TaqlError> {
    let mut seen: HashSet<GroupKey> = HashSet::new();
    let mut deduped = Vec::with_capacity(row_indices.len());

    for &row_idx in row_indices.iter() {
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

        let key = GroupKey(if exprs.is_empty() {
            // SELECT DISTINCT * — use all columns
            row.fields()
                .iter()
                .map(|f| ExprValueKey(ExprValue::from(&f.value)))
                .collect()
        } else {
            exprs
                .iter()
                .map(|expr| eval_expr(expr, &ctx).map(ExprValueKey))
                .collect::<Result<_, _>>()?
        });

        if seen.insert(key) {
            deduped.push(row_idx);
        }
    }

    *row_indices = deduped;
    Ok(())
}

/// A hashable key made from a vector of ExprValueKey values.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupKey(Vec<ExprValueKey>);

impl std::hash::Hash for GroupKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for k in &self.0 {
            k.hash(state);
        }
    }
}

/// Extract column names from SELECT column list.
fn extract_column_names(
    columns: &[SelectColumn],
    table: &crate::Table,
) -> Result<Vec<String>, TaqlError> {
    if columns.is_empty() {
        // SELECT * — return empty to signal "all columns"
        return Ok(vec![]);
    }
    let mut names = Vec::new();
    for col in columns {
        let name = if let Some(ref alias) = col.alias {
            alias.clone()
        } else {
            match &col.expr {
                Expr::ColumnRef(cr) => cr.column.clone(),
                _ => col.expr.to_string(),
            }
        };
        names.push(name);
    }
    // Verify all simple column refs exist in schema
    if let Some(schema) = table.schema() {
        for col in columns {
            if let Expr::ColumnRef(cr) = &col.expr
                && cr.table.is_none()
                && !schema.columns().iter().any(|c| c.name() == cr.column)
            {
                return Err(TaqlError::ColumnNotFound {
                    name: cr.column.clone(),
                });
            }
        }
    }
    Ok(names)
}

/// UPDATE and DELETE keep their existing integer conversion.
fn eval_const_int(expr: &Expr) -> Result<i64, TaqlError> {
    eval_bound(expr, ast::IndexStyle::default())?.to_int()
}

fn eval_bound(expr: &Expr, style: ast::IndexStyle) -> Result<ExprValue, TaqlError> {
    let empty = RecordValue::default();
    let ctx = EvalContext {
        row: &empty,
        row_index: 0,
        style,
        measures: None,
    };
    eval_expr(expr, &ctx)
}

#[cfg(test)]
mod tests;
