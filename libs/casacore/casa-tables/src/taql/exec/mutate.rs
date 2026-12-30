// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Execute an UPDATE statement, returning both summary count and modified row indices.
pub(super) fn execute_update_with_rows(
    upd: &UpdateStatement,
    table: &mut crate::Table,
) -> Result<TaqlExecution, TaqlError> {
    let row_count = table.row_count();
    let style = upd.style;

    // Find matching rows
    let mut matching_rows: Vec<usize> = if let Some(ref where_clause) = upd.where_clause {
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
            let val = eval_expr(where_clause, &ctx)?;
            if val.to_bool()? {
                indices.push(i);
            }
        }
        indices
    } else {
        (0..row_count).collect()
    };

    // Apply LIMIT
    if let Some(ref limit_expr) = upd.limit {
        let limit = eval_const_int(limit_expr)? as usize;
        matching_rows.truncate(limit);
    }

    // TableParseQuery::doUpdate skips unit checks on an empty selection.
    let mut literals = Vec::with_capacity(upd.assignments.len());
    if !matching_rows.is_empty() {
        for assignment in &upd.assignments {
            literals.push(update_quantity_literal(assignment, table)?);
        }
    }

    // Stage values before mutation. The statement already owns the column names.
    let mut updates = Vec::with_capacity(matching_rows.len());
    for &row_idx in &matching_rows {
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
        let mut row_updates = Vec::with_capacity(upd.assignments.len());
        for (assignment, literal) in upd.assignments.iter().zip(&literals) {
            let val = match literal {
                Some(number) => ExprValue::Float(*number),
                None => eval_expr(&assignment.value, &ctx)?,
            };
            row_updates.push(expr_value_to_table_value(&val, table, &assignment.column)?);
        }
        updates.push(row_updates);
    }

    // Apply updates
    let count = matching_rows.len();
    for (&row_idx, row_updates) in matching_rows.iter().zip(updates) {
        for (assignment, value) in upd.assignments.iter().zip(row_updates) {
            table
                .cell_accessor_mut(row_idx, &assignment.column)
                .and_then(|mut cell| cell.set(value))
                .map_err(|e| TaqlError::Table(e.to_string()))?;
        }
    }

    Ok(TaqlExecution {
        result: TaqlResult::Update {
            rows_affected: count,
        },
        affected_rows: matching_rows,
    })
}

// Convert signed literals once, before narrowing to the column type. A computed
// expression may depend on source column units that are absent from its row.
fn update_quantity_literal(
    assignment: &Assignment,
    table: &crate::Table,
) -> Result<Option<f64>, TaqlError> {
    use casa_core::PrimitiveType::{Float32, Float64};
    use casa_core::quanta::{Dimension, Quantity, UnitDim, casacore};

    let mut expr = &assignment.value;
    let mut negative = false;
    while let Expr::Unary {
        op: UnaryOp::Negate,
        operand,
    } = expr
    {
        negative = !negative;
        expr = operand;
    }
    let Expr::Literal(Literal::Quantity { value, unit }) = expr else {
        return Ok(None);
    };
    let Some(column) = table.schema().and_then(|s| s.column(&assignment.column)) else {
        return Ok(None);
    };
    if !matches!(column.column_type(), crate::ColumnType::Scalar)
        || !matches!(column.data_type(), Some(Float32 | Float64))
    {
        return Ok(None);
    }
    let number = if negative { -*value } else { *value };
    let Some(target) = crate::taql::column_unit(table, &assignment.column)? else {
        return Ok(Some(number));
    };
    if unit.is_empty() || unit == target.name() {
        return Ok(Some(number));
    }

    // Like TableExprNodeUnit::set, convert one and multiply by the resulting
    // factor. Directly converting the value can round differently.
    let one = Quantity::new(1., unit).map_err(|err| TaqlError::TypeError {
        message: err.to_string(),
    })?;
    // TableExprNodeUnit accepts angle/time, but not frequency/wavelength.
    let angle = UnitDim::basis(Dimension::Angle);
    let time = UnitDim::basis(Dimension::Time);
    let pair = (one.unit().val().dim, target.val().dim);
    if !one.unit().conformant(&target) && pair != (angle, time) && pair != (time, angle) {
        return Err(TaqlError::TypeError {
            message: format!("Units {} and {} do not conform", target.name(), unit),
        });
    }
    Ok(Some(number * casacore::get_value(&one, &target)))
}

/// Execute an INSERT statement, returning inserted row indices.
pub(super) fn execute_insert_with_rows(
    ins: &InsertStatement,
    table: &mut crate::Table,
) -> Result<TaqlExecution, TaqlError> {
    let schema_columns: Vec<String> = if !ins.columns.is_empty() {
        ins.columns.clone()
    } else {
        // Use all columns from schema
        table
            .schema()
            .map(|s| s.columns().iter().map(|c| c.name().to_string()).collect())
            .unwrap_or_default()
    };

    let start_row = table.row_count();
    let mut count = 0;
    for value_row in &ins.values {
        if !ins.columns.is_empty() && value_row.len() != ins.columns.len() {
            return Err(TaqlError::InsertColumnMismatch {
                columns: ins.columns.len(),
                values: value_row.len(),
            });
        }

        // Build a RecordValue for the row
        let empty_row = RecordValue::new(vec![]);
        let ctx = EvalContext {
            row: &empty_row,
            row_index: 0,
            style: ins.style,
            measures: table.measures_provider(),
        };

        let mut fields = Vec::new();
        for (i, expr) in value_row.iter().enumerate() {
            let val = eval_expr(expr, &ctx)?;
            let col_name = schema_columns
                .get(i)
                .ok_or(TaqlError::InsertColumnMismatch {
                    columns: schema_columns.len(),
                    values: value_row.len(),
                })?;
            let value = expr_value_to_table_value(&val, table, col_name)?;
            fields.push(RecordField::new(col_name.as_str(), value));
        }

        append_row(table, fields)?;
        count += 1;
    }

    let affected_rows = (start_row..table.row_count()).collect();
    Ok(TaqlExecution {
        result: TaqlResult::Insert {
            rows_inserted: count,
        },
        affected_rows,
    })
}

/// Execute a DELETE statement.
pub(super) fn execute_delete(
    del: &DeleteStatement,
    table: &mut crate::Table,
) -> Result<TaqlResult, TaqlError> {
    let row_count = table.row_count();

    // Find matching rows
    let mut matching_rows: Vec<usize> = if let Some(ref where_clause) = del.where_clause {
        let mut indices = Vec::new();
        for i in 0..row_count {
            let row = table
                .row_accessor()
                .row(i)
                .map_err(|err| TaqlError::Table(err.to_string()))?;
            let ctx = EvalContext {
                row,
                row_index: i,
                style: del.style,
                measures: table.measures_provider(),
            };
            let val = eval_expr(where_clause, &ctx)?;
            if val.to_bool()? {
                indices.push(i);
            }
        }
        indices
    } else {
        (0..row_count).collect()
    };

    // Apply LIMIT
    if let Some(ref limit_expr) = del.limit {
        let limit = eval_const_int(limit_expr)? as usize;
        matching_rows.truncate(limit);
    }

    // Sort and deduplicate (remove_rows requires sorted, unique indices)
    matching_rows.sort_unstable();
    matching_rows.dedup();

    let count = matching_rows.len();
    table
        .remove_rows(&matching_rows)
        .map_err(|e| TaqlError::Table(e.to_string()))?;

    Ok(TaqlResult::Delete {
        rows_deleted: count,
    })
}

/// Execute a `COUNT (col, ...) FROM ...` statement, returning a materialized table
/// with each grouping expression and a `_COUNT_` column.
pub(super) fn execute_count(
    cnt: &CountStatement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    let mut select_cols: Vec<SelectColumn> = cnt
        .columns
        .iter()
        .cloned()
        .map(|expr| SelectColumn { expr, alias: None })
        .collect();
    select_cols.push(SelectColumn {
        expr: Expr::Aggregate {
            func: AggregateFunc::Count,
            arg: Box::new(Expr::Star),
        },
        alias: Some("_COUNT_".to_string()),
    });
    let synthetic = SelectStatement {
        columns: select_cols,
        from: cnt.from.clone(),
        joins: Vec::new(),
        where_clause: cnt.where_clause.clone(),
        group_by: cnt.columns.clone(),
        having: None,
        order_by: Vec::new(),
        order_distinct: false,
        limit: None,
        offset: None,
        distinct: false,
        style: cnt.style,
        giving: None,
        giving_expr: None,
    };
    execute_group_by(&synthetic, table)
}

/// Execute a CALC statement.
///
/// Evaluates the expression in the context of the first row (if available)
/// and returns a single-row, single-column result.
pub(super) fn execute_calc(
    calc: &CalcStatement,
    table: &crate::Table,
) -> Result<TaqlResult, TaqlError> {
    // Use row 0 if the table has rows, otherwise an empty context
    let empty_row = casa_core::RecordValue::default();
    let row = if table.row_count() > 0 {
        table.row_accessor().row(0).unwrap_or(&empty_row)
    } else {
        &empty_row
    };
    let ctx = EvalContext {
        row,
        row_index: 0,
        style: calc.style,
        measures: table.measures_provider(),
    };
    let _val = eval_expr(&calc.expr, &ctx)?;

    // CALC returns the source row as context; report row 0 as the result row.
    Ok(TaqlResult::Select {
        columns: vec!["result".to_string()],
        row_indices: if table.row_count() > 0 {
            vec![0]
        } else {
            vec![]
        },
    })
}

pub(super) fn added_row_count(count: Option<&Expr>) -> Result<usize, TaqlError> {
    let count = count.map(eval_const_int).transpose()?.unwrap_or(1);
    usize::try_from(count).map_err(|_| TaqlError::TypeError {
        message: format!("invalid ADD ROW count {count}"),
    })
}

/// Execute an ALTER TABLE statement.
pub(super) fn execute_alter_table(
    alt: &AlterTableStatement,
    table: &mut crate::Table,
) -> Result<TaqlResult, TaqlError> {
    match &alt.operation {
        AlterOperation::AddColumn { name, data_type } => {
            let column = crate::ColumnSchema::scalar(name, parse_data_type(data_type)?);
            let initial = column.initial_value();
            table
                .add_column(column, initial)
                .map_err(|e| TaqlError::Table(e.to_string()))?;
            Ok(TaqlResult::Update { rows_affected: 0 })
        }
        AlterOperation::DropColumn { name } => {
            table
                .remove_column(name)
                .map_err(|e| TaqlError::Table(e.to_string()))?;
            Ok(TaqlResult::Update { rows_affected: 0 })
        }
        AlterOperation::RenameColumn { old_name, new_name } => {
            table
                .rename_column(old_name, new_name)
                .map_err(|e| TaqlError::Table(e.to_string()))?;
            Ok(TaqlResult::Update { rows_affected: 0 })
        }
        AlterOperation::AddRow { count } => {
            let n = added_row_count(count.as_ref())?;
            for _ in 0..n {
                append_row(table, Vec::new())?;
            }
            Ok(TaqlResult::Insert { rows_inserted: n })
        }
        AlterOperation::SetKeyword { name, value } => {
            let empty_row = casa_core::RecordValue::default();
            let ctx = EvalContext {
                row: &empty_row,
                row_index: 0,
                style: ast::IndexStyle::default(),
                measures: table.measures_provider(),
            };
            let val = eval_expr(value, &ctx)?;
            let kw_val = match val {
                ExprValue::Bool(b) => Value::Scalar(ScalarValue::Bool(b)),
                ExprValue::Int(n) => Value::Scalar(ScalarValue::Int64(n)),
                ExprValue::Float(v) => Value::Scalar(ScalarValue::Float64(v)),
                ExprValue::Quantity(q) => Value::Scalar(ScalarValue::Float64(q.value())),
                ExprValue::String(s) => Value::Scalar(ScalarValue::String(s)),
                _ => {
                    return Err(TaqlError::TypeError {
                        message: "keyword value must be a scalar".to_string(),
                    });
                }
            };
            table.keywords_mut().upsert(name, kw_val);
            Ok(TaqlResult::Update { rows_affected: 0 })
        }
    }
}

/// Execute a CREATE TABLE statement.
///
/// This creates a new in-memory table with the specified schema. The resulting
/// table is not persisted — callers should use `Table::create_new` for disk
/// tables. The return value confirms the schema was valid.
pub(super) fn execute_create_table(ct: &CreateTableStatement) -> Result<TaqlResult, TaqlError> {
    // Validate all column types
    for col_def in &ct.columns {
        parse_data_type(&col_def.data_type)?;
    }

    Ok(TaqlResult::CreateTable {
        table_name: ct.table_name.clone(),
    })
}

/// Execute a DROP TABLE statement.
///
/// This validates the statement but does not perform filesystem operations.
/// Actual table deletion requires filesystem access via `Table::delete`.
pub(super) fn execute_drop_table(dt: &DropTableStatement) -> Result<TaqlResult, TaqlError> {
    Ok(TaqlResult::DropTable {
        table_name: dt.table_name.clone(),
    })
}

/// Parse a data type string into a PrimitiveType.
fn parse_data_type(type_str: &str) -> Result<casa_core::PrimitiveType, TaqlError> {
    use casa_core::PrimitiveType;
    match type_str.to_lowercase().as_str() {
        "bool" | "boolean" => Ok(PrimitiveType::Bool),
        "int16" | "short" => Ok(PrimitiveType::Int16),
        "int32" | "int" | "integer" => Ok(PrimitiveType::Int32),
        "int64" | "long" => Ok(PrimitiveType::Int64),
        "float32" | "float" => Ok(PrimitiveType::Float32),
        "float64" | "double" => Ok(PrimitiveType::Float64),
        "complex" | "complex32" => Ok(PrimitiveType::Complex32),
        "dcomplex" | "complex64" => Ok(PrimitiveType::Complex64),
        "string" | "text" => Ok(PrimitiveType::String),
        other => Err(TaqlError::TypeError {
            message: format!("unknown data type '{other}'"),
        }),
    }
}

/// Return a zero-initialized Fortran-layout array value for a fixed-shape column.
fn default_array_for_type(ptype: casa_core::PrimitiveType, shape: &[usize]) -> Value {
    use casa_core::{ArrayValue as AV, PrimitiveType as PT};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let fshape = IxDyn(shape).f();
    let av = match ptype {
        PT::Bool => AV::Bool(ArrayD::from_elem(fshape, false)),
        PT::UInt8 => AV::UInt8(ArrayD::zeros(fshape)),
        PT::UInt16 => AV::UInt16(ArrayD::zeros(fshape)),
        PT::UInt32 => AV::UInt32(ArrayD::zeros(fshape)),
        PT::Int16 => AV::Int16(ArrayD::zeros(fshape)),
        PT::Int32 => AV::Int32(ArrayD::zeros(fshape)),
        PT::Int64 => AV::Int64(ArrayD::zeros(fshape)),
        PT::Float32 => AV::Float32(ArrayD::zeros(fshape)),
        PT::Float64 => AV::Float64(ArrayD::zeros(fshape)),
        PT::Complex32 => AV::Complex32(ArrayD::zeros(fshape)),
        PT::Complex64 => AV::Complex64(ArrayD::zeros(fshape)),
        PT::String => AV::String(ArrayD::from_elem(fshape, String::new())),
    };
    Value::Array(av)
}

/// INSERT and ALTER ADD ROW leave variable arrays undefined. Fixed arrays
/// use TaQL's column-major layout and record cells start defined and empty.
fn append_row(table: &mut crate::Table, mut fields: Vec<RecordField>) -> Result<(), TaqlError> {
    use crate::schema::{ArrayShapeContract, ColumnType};

    if let Some(schema) = table.schema() {
        let supplied = fields.len();
        for column in schema.columns() {
            if fields[..supplied]
                .iter()
                .any(|field| field.name == column.name())
            {
                continue;
            }
            let initial = match column.column_type() {
                ColumnType::Array(ArrayShapeContract::Fixed { shape }) => column
                    .data_type()
                    .map(|ty| default_array_for_type(ty, shape)),
                ColumnType::Record => Some(Value::Record(RecordValue::default())),
                _ => column.initial_value(),
            };
            if let Some(value) = initial {
                fields.push(RecordField::new(column.name(), value));
            }
        }
    }
    table
        .add_row(RecordValue::new(fields))
        .map_err(|e| TaqlError::Table(e.to_string()))
}
