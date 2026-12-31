// SPDX-License-Identifier: LGPL-3.0-or-later
//! TaQL mixed-unit real vector normalization and subtraction tests (#3067).

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{
    ColumnSchema, Table, TableSchema,
    taql::{
        self, TaqlError,
        ast::{IndexStyle, Statement},
        eval::{EvalContext, ExprValue, eval_expr},
    },
};
use ndarray::Array1;
use std::path::Path;

fn sample_table() -> Table {
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("V", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("I", PrimitiveType::Int64, Some(1)),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
            ColumnSchema::scalar("S", PrimitiveType::Float64),
        ])
        .unwrap(),
    );
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "V",
                Value::Array(ArrayValue::Float64(
                    Array1::from_vec(vec![10.0, 30.0, 50.0]).into_dyn(),
                )),
            ),
            RecordField::new(
                "I",
                Value::Array(ArrayValue::Int64(
                    Array1::from_vec(vec![10, 30, 50]).into_dyn(),
                )),
            ),
            RecordField::new(
                "FLAG",
                Value::Array(ArrayValue::Bool(
                    Array1::from_vec(vec![false, true, false]).into_dyn(),
                )),
            ),
            RecordField::new("S", Value::Scalar(ScalarValue::Float64(1.0))),
        ]))
        .unwrap();
    table
}

fn try_table_calc(table: &Table, expr: &str) -> Result<ExprValue, TaqlError> {
    let Statement::Calc(calc) = taql::parse(&format!("CALC {expr} FROM mem"))? else {
        panic!("expected CALC statement for {expr}");
    };
    let output = taql::evaluate_calc(&calc, Some((Path::new("mem"), table)))?;
    assert_eq!(output.values.len(), 1, "{expr}: expected 1 row");
    Ok(output.values.into_iter().next().unwrap())
}

fn calc_f64_vec(table: &Table, expr: &str) -> Vec<f64> {
    let value = try_table_calc(table, expr).unwrap_or_else(|e| panic!("calc({expr}) failed: {e}"));
    let (arr, _) = match &value {
        ExprValue::Array(arr) => (arr, None),
        ExprValue::MaskedArray(arr, mask) => (arr.as_ref(), Some(mask.as_slice())),
        other => panic!("calc({expr}) expected Array, got {other:?}"),
    };
    arr.data
        .iter()
        .map(|item| match item {
            ExprValue::Float(v) => *v,
            ExprValue::Quantity(q) => q.value(),
            ExprValue::Int(n) => *n as f64,
            other => panic!("calc({expr}) expected real element, got {other:?}"),
        })
        .collect()
}

fn assert_close_vec(actual: &[f64], expected: &[f64], expr: &str) {
    assert_eq!(actual.len(), expected.len(), "{expr}: length mismatch");
    for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
        let diff = (a - e).abs();
        assert!(
            diff <= 1e-12 * (1.0 + e.abs()),
            "{expr}[{i}]: expected {e}, got {a} (diff={diff})"
        );
    }
}

#[test]
fn mixed_unit_real_vectors_normalize_to_first_explicit_unit() {
    let table = sample_table();
    // Pinned CASA 6.7.6.14 outputs for #3067.
    let cases: &[(&str, &[f64])] = &[
        ("1 - [1km,200m,3km]", &[0.0, 0.8, -2.0]),
        ("1 - [1 'km',200 'm',3 'km']", &[0.0, 0.8, -2.0]),
        ("[1km,200m,3km] - 50m", &[0.95, 0.15, 2.95]),
        ("[10,30,50] - [1km,200m,3km]", &[9.0, 29.8, 47.0]),
        ("V - [1km,200m,3km]", &[9.0, 29.8, 47.0]),
        ("I - [1km,200m,3km]", &[9.0, 29.8, 47.0]),
        ("S - [1km,200m,3km]", &[0.0, 0.8, -2.0]),
        ("[1km,200m,3km] - [10,30,50]", &[-9.0, -29.8, -47.0]),
        ("[1km,200m,3km] - V", &[-9.0, -29.8, -47.0]),
        ("[1km,200m,3km] - 1", &[0.0, -0.8, 2.0]),
        ("[1,200m,3km]", &[1.0, 200.0, 3000.0]),
        ("[1,200m,3km] - 1", &[0.0, 199.0, 2999.0]),
        ("[1,200m,3km] - 50m", &[-49.0, 150.0, 2950.0]),
        ("1 - [1,200m,3km]", &[0.0, -199.0, -2999.0]),
        ("[1,200m,3km] - [1,2,3]", &[0.0, 198.0, 2997.0]),
        ("[1km,200m,3km] - [50m,1km,2]", &[0.95, -0.8, 2.998]),
        ("[1,2,3km] - [4,5,6cm]", &[0.99996, 1.99995, 2.99994]),
        ("1km - [2,300m,4cm]", &[0.998, 0.7, 0.99996]),
        ("50m - [1,2km,3cm]", &[-950.0, -1950.0, 49.97]),
        ("[1,2,3] - [100m,2km,300m]", &[-99.0, -1998.0, -297.0]),
        ("[10,20,30] - [1,200m,3km]", &[9.0, -180.0, -2970.0]),
        ("[1m,2km,3cm] - [50cm,1m,2km]", &[0.5, 1999.0, -1999.97]),
        ("[1km,200m,3km] + 50m", &[1.05, 0.25, 3.05]),
        ("[1deg,60arcmin,3600arcsec] - 0.5deg", &[0.5, 0.5, 0.5]),
        ("[1km,-200m,3km] - 50m", &[0.95, -0.25, 2.95]),
        ("[1km,2*100m,3km] - 50m", &[0.95, 0.15, 2.95]),
        ("marray([1km,200m,3km],FLAG) - 50m", &[0.95, 0.15, 2.95]),
        ("[1km,200m,3km] / 50m", &[20.0, 4.0, 60.0]),
    ];
    for &(expr, expected) in cases {
        let actual = calc_f64_vec(&table, expr);
        assert_close_vec(&actual, expected, expr);
    }

    // Verify query projection returns the same Float64 values.
    let result = table
        .query_result("SELECT 1 - [1km,200m,3km] AS a, [1,200m,3km] - 50m AS b")
        .unwrap();
    let row = result.row(0).unwrap();
    match row.get("a") {
        Some(Value::Array(ArrayValue::Float64(arr))) => {
            assert_close_vec(arr.as_slice().unwrap(), &[0.0, 0.8, -2.0], "SELECT a");
        }
        other => panic!("unexpected a: {other:?}"),
    }
    match row.get("b") {
        Some(Value::Array(ArrayValue::Float64(arr))) => {
            assert_close_vec(arr.as_slice().unwrap(), &[-49.0, 150.0, 2950.0], "SELECT b");
        }
        other => panic!("unexpected b: {other:?}"),
    }
}

fn eval_calc(text: &str) -> ExprValue {
    let Statement::Calc(calc) = taql::parse(&format!("CALC {text}")).unwrap() else {
        panic!("expected CALC statement for {text}");
    };
    let row = RecordValue::new(vec![]);
    let ctx = EvalContext {
        row: &row,
        row_index: 0,
        style: IndexStyle::default(),
        measures: None,
    };
    eval_expr(&calc.expr, &ctx).unwrap()
}

#[test]
fn mixed_unit_vectors_preserve_unit_metadata_per_element() {
    let val = eval_calc("[1,200m,3km]");
    let ExprValue::Array(arr) = val else {
        panic!("expected Array, got {val:?}");
    };
    assert_eq!(arr.shape, [3]);
    let expected = [(1.0, "m"), (200.0, "m"), (3000.0, "m")];
    for (item, (num, unit)) in arr.data.iter().zip(expected) {
        let ExprValue::Quantity(q) = item else {
            panic!("expected Quantity, got {item:?}");
        };
        assert_eq!(q.unit().name(), unit);
        assert!((q.value() - num).abs() < 1e-12);
    }

    // Repeated alternating units hit the single-entry cache and keep the first unit.
    let ExprValue::Array(arr) = eval_calc("[1km,200m,2km,500m]") else {
        panic!("expected Array");
    };
    for (item, num) in arr.data.iter().zip([1.0, 0.2, 2.0, 0.5]) {
        let ExprValue::Quantity(q) = item else {
            panic!("expected Quantity, got {item:?}");
        };
        assert_eq!(q.unit().name(), "km");
        assert!((q.value() - num).abs() < 1e-12);
    }

    // Explicit empty unit strings stay unitless until a real unit appears.
    let ExprValue::Array(arr) = eval_calc("[1 '',2,3km]") else {
        panic!("expected Array");
    };
    for (item, num) in arr.data.iter().zip([1.0, 2.0, 3.0]) {
        let ExprValue::Quantity(q) = item else {
            panic!("expected Quantity, got {item:?}");
        };
        assert_eq!(q.unit().name(), "km");
        assert!((q.value() - num).abs() < 1e-12);
    }
}

#[test]
fn mixed_unit_vectors_reject_incompatible_dimensions_and_types() {
    let table = sample_table();
    for bad in [
        "[1km,200m,3s]",
        "[1,200m,3s]",
        "[1km,200m] - 50s",
        "[1km,200m] - [1s,2s]",
        "[1km,200m] - [100m,10s]",
        "[1km,2*1s]",
        "[1km,true]",
        "[true,1km]",
        "[1km,'abc']",
        "[1km,2+3i]",
        "[1+2i,1km]",
        "[1,2+3i,1km]",
    ] {
        let result = try_table_calc(&table, bad);
        assert!(result.is_err(), "{bad} unexpectedly succeeded: {result:?}");
    }
}

#[test]
fn plain_vector_literals_preserve_existing_types() {
    let table = sample_table();
    match try_table_calc(&table, "[1,2,3]").unwrap() {
        ExprValue::Array(arr) => {
            assert_eq!(
                arr.data,
                vec![ExprValue::Int(1), ExprValue::Int(2), ExprValue::Int(3)]
            );
        }
        other => panic!("expected Int array, got {other:?}"),
    }
    match try_table_calc(&table, "[1.0,2.0,3.0]").unwrap() {
        ExprValue::Array(arr) => {
            assert_eq!(
                arr.data,
                vec![
                    ExprValue::Float(1.0),
                    ExprValue::Float(2.0),
                    ExprValue::Float(3.0)
                ]
            );
        }
        other => panic!("expected Float array, got {other:?}"),
    }
    match try_table_calc(&table, "[1,2.5,3]").unwrap() {
        ExprValue::Array(arr) => {
            assert_eq!(
                arr.data,
                vec![
                    ExprValue::Float(1.0),
                    ExprValue::Float(2.5),
                    ExprValue::Float(3.0)
                ]
            );
        }
        other => panic!("expected Float array, got {other:?}"),
    }
    match try_table_calc(&table, "[1km,200m] == [1000m,0.2km]").unwrap() {
        ExprValue::Array(arr) => {
            assert_eq!(arr.data, vec![ExprValue::Bool(true), ExprValue::Bool(true)]);
        }
        other => panic!("expected Bool array, got {other:?}"),
    }
}
