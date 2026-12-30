// SPDX-License-Identifier: LGPL-3.0-or-later
//! Grouped scalar expressions distinguish source row IDs from group positions.

use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_tables::taql::{self, Statement, TaqlError, exec::select_view_rows};
use casa_tables::{QueryResult, Table};

fn input() -> Table {
    Table::from_rows(
        [2, 0, 2, 1, 0, 1, 2, 1]
            .into_iter()
            .enumerate()
            .map(|(i, key)| {
                RecordValue::new(vec![
                    RecordField::new("K", Value::Scalar(ScalarValue::Int32(key))),
                    RecordField::new("STAMP", Value::Scalar(ScalarValue::Int64(100 + i as i64))),
                ])
            })
            .collect(),
    )
}

fn rows(sql: &str) -> Vec<Vec<i64>> {
    let table = input();
    let QueryResult::Materialized(result) = table.query_result(sql).unwrap() else {
        panic!("expected a grouped result")
    };
    (0..result.row_count())
        .map(|i| {
            result
                .schema()
                .unwrap()
                .columns()
                .iter()
                .map(|c| {
                    let ScalarValue::Int64(n) =
                        result.row_accessor().scalar_cell(i, c.name()).unwrap()
                    else {
                        panic!("expected Int64")
                    };
                    *n
                })
                .collect()
        })
        .collect()
}

#[test]
fn grouped_scalars_keep_the_last_selected_row_and_pre_having_position() {
    // WHERE removes row 7, then HAVING removes the first group (K=2).
    assert_eq!(
        rows(
            "USING STYLE PYTHON SELECT K, STAMP, ROWID() AS S, ROWNUMBER() AS R, \
              ABS(10*ROWID()+ROWNR()) AS P, GFIRST(STAMP) AS A, GLAST(STAMP) AS B, GCOUNT() AS N \
              WHERE STAMP<107 GROUP BY K HAVING STAMP<106 AND ROWID()*10+ROWNUMBER()>40"
        ),
        [
            [0, 104, 4, 1, 41, 101, 104, 2],
            [1, 105, 5, 2, 52, 103, 105, 2]
        ]
    );
    assert_eq!(
        rows("SELECT ROWID() AS S, ROWNUMBER() AS R, GCOUNT() AS N GROUP BY K HAVING ROWNR()>1"),
        [[4, 2, 2], [7, 3, 3]]
    );
    assert_eq!(
        rows("USING STYLE PYTHON SELECT STAMP, ROWID() AS S, ROWNUMBER() AS R, GCOUNT() AS N"),
        [[107, 7, 0, 8]]
    );
}

#[test]
fn grouped_view_filters_by_the_same_representative_and_preserves_errors() {
    let view = |having: &str| {
        let Statement::Select(select) = taql::parse(&format!(
            "USING STYLE PYTHON SELECT * WHERE STAMP<107 GROUP BY K HAVING {having}"
        ))
        .unwrap() else {
            unreachable!()
        };
        select_view_rows(&select, &input())
    };
    assert_eq!(
        view("STAMP<106 AND ABS(ROWID()*10+ROWNR())>41").unwrap(),
        [5]
    );
    assert!(matches!(
        view("ROWNUMBER(1)>0"),
        Err(TaqlError::ArgumentCount { got: 1, .. })
    ));
}
