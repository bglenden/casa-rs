// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for #3200 (per-cell MEAN/AVG, complex IIF/AREVERSE, GMEAN)
//! and #3064 (grouped ORDER BY / OFFSET / LIMIT after HAVING).

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::taql::{
    self,
    aggregate::Accumulator,
    ast::AggregateFunc,
    eval::{ArrayValue as EvalArray, ExprValue},
};
use casa_tables::{ColumnSchema, Table, TableError, TableSchema};
use ndarray::{Array2, ArrayD, IxDyn, ShapeBuilder};
use num_complex::{Complex32, Complex64};

fn table_v() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("K", PrimitiveType::Int32),
        ColumnSchema::scalar("X", PrimitiveType::Float64),
        ColumnSchema::array_variable("V", PrimitiveType::Float64, Some(1)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    let rows: &[(i32, f64, &[f64])] = &[
        (0, 2.0, &[1.0, 3.0]),
        (0, 12.0, &[9.0, 12.0, 15.0]),
        (1, 9.0, &[9.0]),
        (1, 7.0, &[4.0, 10.0]),
    ];
    for &(k, x, v) in rows {
        let arr = ArrayD::from_shape_vec(IxDyn(&[v.len()]).f(), v.to_vec()).unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("K", Value::Scalar(ScalarValue::Int32(k))),
                RecordField::new("X", Value::Scalar(ScalarValue::Float64(x))),
                RecordField::new("V", Value::Array(ArrayValue::Float64(arr))),
            ]))
            .unwrap();
    }
    table
}

fn complex_flagged_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ID", PrimitiveType::Int32),
        ColumnSchema::array_fixed("DATA", PrimitiveType::Complex32, vec![2, 2]),
        ColumnSchema::array_fixed("FLAG", PrimitiveType::Bool, vec![2, 2]),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    let rows = [
        // Row 0: completely flagged (mirrors mssel_test_small.ms row 0)
        (
            0,
            vec![
                Complex32::new(1.0, 2.0),
                Complex32::new(3.0, 4.0),
                Complex32::new(5.0, 6.0),
                Complex32::new(7.0, 8.0),
            ],
            vec![true, true, true, true],
        ),
        // Row 1: partially flagged
        (
            1,
            vec![
                Complex32::new(99.0, -99.0),
                Complex32::new(2.0, 4.0),
                Complex32::new(4.0, 8.0),
                Complex32::new(6.0, 0.0),
            ],
            vec![true, false, false, false],
        ),
        // Row 2: unflagged
        (
            2,
            vec![
                Complex32::new(1.0, 1.0),
                Complex32::new(3.0, -1.0),
                Complex32::new(5.0, 3.0),
                Complex32::new(7.0, -3.0),
            ],
            vec![false, false, false, false],
        ),
    ];
    for (id, data, flags) in rows {
        let d = Array2::from_shape_vec((2, 2).f(), data).unwrap().into_dyn();
        let f = Array2::from_shape_vec((2, 2).f(), flags)
            .unwrap()
            .into_dyn();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ID", Value::Scalar(ScalarValue::Int32(id))),
                RecordField::new("DATA", Value::Array(ArrayValue::Complex32(d))),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(f))),
            ]))
            .unwrap();
    }
    table
}

fn col_f64(table: &Table, sql: &str, col: &str) -> Vec<f64> {
    let res = table.query_result(sql).unwrap();
    (0..res.row_count())
        .map(|i| match res.row(i).unwrap().get(col) {
            Some(Value::Scalar(ScalarValue::Float64(v))) => *v,
            other => panic!("row {i} col {col}: expected Float64, got {other:?}"),
        })
        .collect()
}

fn col_c64(table: &Table, sql: &str, col: &str) -> Vec<Complex64> {
    let res = table.query_result(sql).unwrap();
    (0..res.row_count())
        .map(|i| match res.row(i).unwrap().get(col) {
            Some(Value::Scalar(ScalarValue::Complex64(c))) => *c,
            other => panic!("row {i} col {col}: expected Complex64, got {other:?}"),
        })
        .collect()
}

fn assert_c64_close(actual: &[Complex64], expected: &[Complex64], tol: f64) {
    assert_eq!(actual.len(), expected.len());
    for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
        assert!(
            (*a - *e).norm() <= tol,
            "row {i}: expected {e:?}, got {a:?}"
        );
    }
}

fn assert_f64_close(actual: &[f64], expected: &[f64], tol: f64) {
    assert_eq!(actual.len(), expected.len());
    for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
        assert!((*a - *e).abs() <= tol, "row {i}: expected {e}, got {a}");
    }
}

#[test]
fn mean_avg_gmean_contract_matches_taql_note_199_and_sql_avg() {
    let table = table_v();

    assert_f64_close(
        &col_f64(&table, "SELECT MEAN(V) AS M", "M"),
        &[2.0, 12.0, 9.0, 7.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT AVG(V) AS M", "M"),
        &[2.0, 12.0, 9.0, 7.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT MEAN(X) AS M", "M"),
        &[2.0, 12.0, 9.0, 7.0],
        1e-12,
    );
    assert_f64_close(&col_f64(&table, "SELECT AVG(X) AS M", "M"), &[7.5], 1e-12);
    assert_f64_close(
        &col_f64(&table, "SELECT GMEAN(V) AS S", "S"),
        &[63.0 / 8.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT GAVG(V) AS S", "S"),
        &[63.0 / 8.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT GMEAN(MEAN(V)) AS R", "R"),
        &[30.0 / 4.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT K, GMEAN(V) AS S GROUP BY K ORDER BY K", "S"),
        &[8.0, 23.0 / 3.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(
            &table,
            "SELECT K, GMEAN(MEAN(V)) AS R GROUP BY K ORDER BY K",
            "R",
        ),
        &[7.0, 8.0],
        1e-12,
    );
    // Grouped bare MEAN(X) takes the last selected row per group (#3380).
    assert_f64_close(
        &col_f64(&table, "SELECT K, MEAN(X) AS M GROUP BY K ORDER BY K", "M"),
        &[12.0, 7.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(&table, "SELECT K, AVG(X) AS M GROUP BY K ORDER BY K", "M"),
        &[7.0, 8.0],
        1e-12,
    );
    // AVG(array) alongside GCOUNT() stays per-cell on the representative row.
    assert_f64_close(
        &col_f64(
            &table,
            "SELECT K, AVG(V) AS M, GCOUNT() AS N GROUP BY K ORDER BY K",
            "M",
        ),
        &[12.0, 7.0],
        1e-12,
    );
    // Nested AVG(AVG(V)): inner AVG(V) is per-cell scalar, outer AVG is SQL group mean.
    assert_f64_close(
        &col_f64(&table, "SELECT AVG(AVG(V)) AS M", "M"),
        &[7.5],
        1e-12,
    );
    // WHERE with per-cell AVG(array) matches MEAN(array) on every row.
    let eq_rows = table
        .query_result("SELECT K WHERE AVG(V) = MEAN(V)")
        .unwrap();
    assert_eq!(eq_rows.row_count(), 4);
    // CALC subquery with AVG(array) evaluates per row rather than erroring as non-materialized.
    let taql::Statement::Calc(calc_stmt) = taql::parse("CALC [SELECT AVG(V)] FROM mem").unwrap()
    else {
        panic!("expected Calc");
    };
    let sub_out =
        taql::evaluate_calc(&calc_stmt, Some((std::path::Path::new("mem"), &table))).unwrap();
    let taql::eval::ExprValue::Array(arr) = &sub_out.values[0] else {
        panic!(
            "expected Array from CALC subquery, got {:?}",
            sub_out.values
        );
    };
    let sub_vals: Vec<f64> = arr.data.iter().map(|v| v.to_float().unwrap()).collect();
    assert_f64_close(&sub_vals, &[2.0, 12.0, 9.0, 7.0], 1e-12);
}

#[test]
fn complex_promotion_in_iif_and_areverse_and_masked_mean() {
    let table = complex_flagged_table();

    assert_f64_close(
        &col_f64(
            &table,
            "USING STYLE PYTHON SELECT AVG(IIF(FLAG,0,1)) AS M",
            "M",
        ),
        &[0.0, 0.75, 1.0],
        1e-12,
    );
    assert_f64_close(
        &col_f64(
            &table,
            "USING STYLE PYTHON SELECT MEAN(IIF(FLAG,0,1)) AS M",
            "M",
        ),
        &[0.0, 0.75, 1.0],
        1e-12,
    );

    // Row 0 is all flagged: IIF(FLAG, 0, DATA) must promote 0 to Complex64(0, 0).
    let expected_iif_plus_1 = [
        Complex64::new(1.0, 0.0),
        Complex64::new(4.0, 3.0),
        Complex64::new(5.0, 0.0),
    ];
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT AVG(IIF(FLAG,0,DATA))+1 AS M",
            "M",
        ),
        &expected_iif_plus_1,
        1e-12,
    );
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT MEAN(IIF(FLAG,0,DATA))+1 AS M",
            "M",
        ),
        &expected_iif_plus_1,
        1e-12,
    );
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT AVG(IIF(FLAG,0,DATA)) AS M",
            "M",
        ),
        &[
            Complex64::new(0.0, 0.0),
            Complex64::new(3.0, 3.0),
            Complex64::new(4.0, 0.0),
        ],
        1e-12,
    );
    // AREVERSE preserves Complex64: reversed row 1 has (6+0j) at index 0 (flagged).
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT AVG(IIF(FLAG,0,AREVERSE(DATA))) AS M",
            "M",
        ),
        &[
            Complex64::new(0.0, 0.0),
            Complex64::new(105.0 / 4.0, -87.0 / 4.0),
            Complex64::new(4.0, 0.0),
        ],
        1e-12,
    );
    // Masked mean preserves complex typed zero on row 0 and ignores flagged row-1 outlier.
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT MEAN(MARRAY(DATA,FLAG)) AS M",
            "M",
        ),
        &[
            Complex64::new(0.0, 0.0),
            Complex64::new(4.0, 4.0),
            Complex64::new(4.0, 0.0),
        ],
        1e-12,
    );
    // GMEAN over DATA (12 samples) vs MARRAY(DATA,FLAG) (7 unflagged) vs GMEAN(MEAN(DATA)).
    assert_c64_close(
        &col_c64(&table, "USING STYLE PYTHON SELECT GMEAN(DATA) AS S", "S"),
        &[Complex64::new(143.0 / 12.0, -67.0 / 12.0)],
        1e-12,
    );
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT GMEAN(MARRAY(DATA,FLAG)) AS S",
            "S",
        ),
        &[Complex64::new(28.0 / 7.0, 12.0 / 7.0)],
        1e-12,
    );
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT GMEAN(MEAN(DATA)) AS R",
            "R",
        ),
        &[Complex64::new(
            (4.0 + 111.0 / 4.0 + 4.0) / 3.0,
            (5.0 - 87.0 / 4.0) / 3.0,
        )],
        1e-12,
    );
    // Scalar indexing into DATA stays scalar for SQL AVG.
    assert_c64_close(
        &col_c64(&table, "USING STYLE PYTHON SELECT AVG(DATA[0,0]) AS M", "M"),
        &[Complex64::new(
            (1.0 + 99.0 + 1.0) / 3.0,
            (2.0 - 99.0 + 1.0) / 3.0,
        )],
        1e-12,
    );
    // WHERE accepts per-cell MEAN and AVG over masked arrays, rejecting scalar AVG.
    let sel_mean = table
        .query("USING STYLE PYTHON SELECT * WHERE ABS(MEAN(MARRAY(DATA,FLAG))) > 0")
        .unwrap();
    assert_eq!(sel_mean.row_numbers(), &[1, 2]);
    let sel_avg = table
        .query("USING STYLE PYTHON SELECT * WHERE ABS(AVG(MARRAY(DATA,FLAG))) > 0")
        .unwrap();
    assert_eq!(sel_avg.row_numbers(), &[1, 2]);
    assert!(matches!(
        table.query("SELECT * WHERE AVG(ID) > 0"),
        Err(TableError::Taql(_))
    ));
}

#[test]
fn mean_and_iif_edge_cases_and_errors() {
    let table = complex_flagged_table();

    // Scalar condition with mixed numeric branches promotes the selected branch.
    assert_c64_close(
        &col_c64(
            &table,
            "USING STYLE PYTHON SELECT MEAN(IIF(TRUE,0,DATA))+1 AS M LIMIT 1",
            "M",
        ),
        &[Complex64::new(1.0, 0.0)],
        1e-12,
    );
    assert_f64_close(
        &col_f64(
            &table,
            "USING STYLE PYTHON SELECT IIF(TRUE,0,1.5) AS M LIMIT 1",
            "M",
        ),
        &[0.0],
        1e-12,
    );
    // Reject Bool/String mixed with numeric in IIF.
    for query in [
        "SELECT IIF(TRUE, TRUE, 1) AS M LIMIT 1",
        "SELECT IIF(TRUE, 'a', 1) AS M LIMIT 1",
        "SELECT MEAN(FLAG) AS M LIMIT 1",
        "SELECT MEAN([TRUE, FALSE]) AS M LIMIT 1",
        "SELECT MEAN(MARRAY([1, 'bad'], [FALSE, TRUE])) AS M LIMIT 1",
        "SELECT GMEAN(MARRAY([TRUE, FALSE], [TRUE, FALSE])) AS M",
    ] {
        assert!(
            matches!(table.query_result(query), Err(TableError::Taql(_))),
            "expected error for {query}"
        );
    }
    // Fully masked complex array yields typed complex zero in GMEAN.
    assert_c64_close(
        &col_c64(
            &table,
            "SELECT GMEAN(MARRAY(DATA, FLAG)) AS M WHERE ID = 0",
            "M",
        ),
        &[Complex64::new(0.0, 0.0)],
        1e-12,
    );
    // Direct infallible Accumulator ignores invalid input without incrementing count.
    let mut acc = Accumulator::new(AggregateFunc::Avg);
    acc.accumulate(&ExprValue::Float(4.0));
    acc.accumulate(&ExprValue::String("bad".into()));
    acc.accumulate(&ExprValue::Array(EvalArray {
        shape: vec![2],
        data: vec![ExprValue::Int(1), ExprValue::Int(2)],
    }));
    assert_eq!(acc.finish(), ExprValue::Float(4.0));
    // Physical empty array remains Null.
    assert_eq!(
        taql::functions::call_function(
            "mean",
            &[ExprValue::Array(EvalArray {
                shape: vec![0],
                data: vec![],
            })],
            &taql::eval::EvalContext {
                row: &RecordValue::default(),
                row_index: 0,
                style: taql::IndexStyle::Python,
                measures: None,
            },
        )
        .unwrap(),
        ExprValue::Null
    );
    // Mismatched mask length rejected in GMEAN.
    assert!(
        table
            .query_result("SELECT GMEAN(MARRAY([1.0, 2.0], [FALSE])) AS M")
            .is_err()
    );
    // UDF overrides for mean, avg, and marray still take precedence over fast paths.
    taql::functions::register_udf("mean", |_, _| Ok(ExprValue::Float(42.0)));
    taql::functions::register_udf("avg", |_, _| Ok(ExprValue::Float(99.0)));
    let mean_override = col_f64(&table, "SELECT MEAN(DATA) AS M LIMIT 1", "M");
    let avg_override = col_f64(&table, "SELECT AVG(DATA) AS M LIMIT 1", "M");
    taql::functions::unregister_udf("mean");
    taql::functions::unregister_udf("avg");
    assert_eq!(mean_override, [42.0]);
    assert_eq!(avg_override, [99.0]);
}

fn antenna_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ANTENNA1", PrimitiveType::Int32),
        ColumnSchema::scalar("STAMP", PrimitiveType::Int64),
        ColumnSchema::array_fixed("VEC", PrimitiveType::Float64, vec![2]),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    // Deliberately non-monotonic encounter order with varying group sizes.
    let entries: &[(i32, i64)] = &[
        (3, 10),
        (1, 20),
        (10, 30),
        (11, 40),
        (1, 21),
        (9, 50),
        (10, 31),
        (9, 51),
        (9, 52),
        (11, 41),
        (3, 11),
    ];
    for &(ant, stamp) in entries {
        let vec = ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![ant as f64, stamp as f64]).unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(ant))),
                RecordField::new("STAMP", Value::Scalar(ScalarValue::Int64(stamp))),
                RecordField::new("VEC", Value::Array(ArrayValue::Float64(vec))),
            ]))
            .unwrap();
    }
    table
}

fn pairs(table: &Table, sql: &str, c1: &str, c2: &str) -> Vec<(i64, i64)> {
    let res = table.query_result(sql).unwrap();
    (0..res.row_count())
        .map(|i| {
            let row = res.row(i).unwrap();
            let get = |name: &str| match row.get(name) {
                Some(Value::Scalar(ScalarValue::Int64(n))) => *n,
                other => panic!("row {i} col {name}: expected Int64, got {other:?}"),
            };
            (get(c1), get(c2))
        })
        .collect()
}

#[test]
fn grouped_order_by_offset_and_limit_apply_after_having() {
    let mut table = antenna_table();

    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 DESC LIMIT 2",
            "ANTENNA1",
            "N",
        ),
        vec![(11, 2), (10, 2)]
    );
    // Alias sort with tie-break and OFFSET.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY N DESC, ANTENNA1 ASC LIMIT 3 OFFSET 1",
            "ANTENNA1",
            "N",
        ),
        vec![(1, 2), (3, 2), (10, 2)]
    );
    // Expression using alias and non-projected source column fallback.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1 AS A1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY N + 0 DESC, -A1 ASC LIMIT 2",
            "A1",
            "N",
        ),
        vec![(9, 3), (11, 2)]
    );
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1 AS A1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY STAMP DESC LIMIT 2",
            "A1",
            "N",
        ),
        vec![(9, 3), (11, 2)]
    );
    // HAVING filters before ORDER BY / OFFSET / LIMIT, preserving pre-HAVING ROWNUMBER.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, ROWNUMBER() AS R \
             GROUP BY ANTENNA1 HAVING gcount() >= 2 AND ANTENNA1 > 1 \
             ORDER BY ANTENNA1 DESC LIMIT 2 OFFSET 1",
            "ANTENNA1",
            "R",
        ),
        vec![(10, 2), (9, 4)]
    );
    // Signed OFFSET and LIMIT rules match casacore apply_select_limits.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 LIMIT 2 OFFSET -2",
            "ANTENNA1",
            "N",
        ),
        vec![(10, 2), (11, 2)]
    );
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 LIMIT 0 OFFSET 3",
            "ANTENNA1",
            "N",
        ),
        vec![(10, 2), (11, 2)]
    );
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 LIMIT -1",
            "ANTENNA1",
            "N",
        ),
        vec![(1, 2), (3, 2), (9, 3), (10, 2)]
    );
    // NODUPLICATES removes duplicate sort keys.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY NODUPLICATES N DESC",
            "ANTENNA1",
            "N",
        ),
        vec![(9, 3), (3, 2)]
    );
    // OFFSET past end returns empty table.
    let empty = table
        .query_result(
            "using style python SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 LIMIT 5 OFFSET 100",
        )
        .unwrap();
    assert_eq!(empty.row_count(), 0);
    // Direct aggregate and array sort keys are rejected in grouped ORDER BY.
    for query in [
        "SELECT ANTENNA1, gcount() AS N GROUP BY ANTENNA1 ORDER BY gcount() DESC",
        "SELECT ANTENNA1, V AS VA GROUP BY ANTENNA1 ORDER BY VA DESC",
    ] {
        assert!(
            matches!(table.query_result(query), Err(TableError::Taql(_))),
            "expected error for {query}"
        );
    }
    // COUNT SELECT reflects post-LIMIT group count.
    let cnt = table
        .execute_taql(
            "using style python COUNT SELECT ANTENNA1, gcount() AS N \
             GROUP BY ANTENNA1 ORDER BY ANTENNA1 DESC LIMIT 2",
        )
        .unwrap();
    assert!(matches!(cnt, taql::TaqlResult::Count { count: 2 }));
    // Unordered grouped query preserves encounter order.
    assert_eq!(
        pairs(
            &table,
            "using style python SELECT ANTENNA1, gcount() AS N GROUP BY ANTENNA1",
            "ANTENNA1",
            "N",
        ),
        vec![(3, 2), (1, 2), (10, 2), (11, 2), (9, 3)]
    );
}
