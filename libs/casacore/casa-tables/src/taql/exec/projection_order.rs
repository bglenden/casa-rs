// SPDX-License-Identifier: LGPL-3.0-or-later
//! ORDER BY binding and key checks for direct array renames.

use super::{
    Expr, ExprValue, HashSet, IndexElement, OrderBySpec, SelectColumn, SelectStatement, TaqlError,
    direct_sources,
};

/// TableParseProject::handleKeyCol tries the output names first for an
/// unqualified ORDER BY reference. WHERE still reads the original row.
pub(super) fn prepare(
    sel: &SelectStatement,
    table: &crate::Table,
) -> Result<Option<Vec<OrderBySpec>>, TaqlError> {
    fn bind(
        expr: &mut Expr,
        columns: &[SelectColumn],
        ambiguous_slice: bool,
    ) -> Result<(), TaqlError> {
        if let Expr::ColumnRef(cr) = expr
            && cr.table.is_none()
            && let Some(source) = columns
                .iter()
                .find(|c| c.alias.as_deref() == Some(&cr.column))
        {
            if ambiguous_slice && source.expr != *expr {
                return Err(TaqlError::Unsupported {
                    message: "ORDER BY on a projected alias needs explicit slice bounds".into(),
                });
            }
            *expr = source.expr.clone();
            return Ok(());
        }
        // The parser represents both [0,] and [0,:] as an omitted
        // dimension. Only the first spelling is valid in casacore.
        let ambiguous_slice = ambiguous_slice
            || matches!(expr,
                Expr::ArrayIndex { indices, .. } if indices.iter().any(|index|
                    matches!(index, IndexElement::Slice { start: None, end: None, step: None }))
            );
        expr.try_for_each_child_mut(&mut |child| bind(child, columns, ambiguous_slice))
    }

    if !sel.columns.iter().any(|column| column.alias.is_some()) {
        return Ok(None);
    }
    let Some(sources) = direct_sources(&sel.columns, table, &mut HashSet::new())? else {
        return Ok(None);
    };
    let Some(array) = sources
        .iter()
        .position(|c| matches!(c.column_type(), crate::ColumnType::Array(_)))
    else {
        return Ok(None);
    };
    // DISTINCT sorts the projected table on every output column.
    if sel.distinct {
        let name = sel.columns[array]
            .alias
            .as_deref()
            .unwrap_or(sources[array].name());
        return Err(TaqlError::Table(format!(
            "Invalid table sort: Sort column {name} is not a scalar"
        )));
    }
    let mut keys = sel.order_by.clone();
    for key in &mut keys {
        bind(&mut key.expr, &sel.columns, false)?;
        super::super::calc::validate_calc_columns(&key.expr, table)?;
        if super::super::type_check::known_array(&key.expr, table) {
            return Err(array_sort_error());
        }
    }
    Ok(Some(keys))
}

fn array_sort_error() -> TaqlError {
    TaqlError::TypeError {
        message: "ORDERBY column/expression must be a scalar".into(),
    }
}

/// The ordinary comparator treats a failed comparison as a tie. Do not
/// enable that fallback for a newly resolved complex visibility.
pub(super) fn validate(value: &ExprValue) -> Result<(), TaqlError> {
    match value {
        ExprValue::Array(_) | ExprValue::MaskedArray(..) => Err(array_sort_error()),
        ExprValue::Complex(_) => Err(TaqlError::Unsupported {
            message: "complex ORDER BY keys in direct array projections".into(),
        }),
        _ => Ok(()),
    }
}
