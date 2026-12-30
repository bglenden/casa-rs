// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-cell TaQL MEDIAN on real spectra.

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, Table, TableError, TableSchema};
use ndarray::Array1;

fn spectra(rows: &[(&[f64], &[bool])]) -> Table {
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("X", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
        ])
        .unwrap(),
    );
    for &(data, flags) in rows {
        let x = ArrayValue::Float64(Array1::from_vec(data.to_vec()).into_dyn());
        let f = ArrayValue::Bool(Array1::from_vec(flags.to_vec()).into_dyn());
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("X", Value::Array(x)),
                RecordField::new("FLAG", Value::Array(f)),
            ]))
            .unwrap();
    }
    table
}

fn check(table: &Table, expr: &str, expected: &[f64]) {
    let result = table
        .query_result(&format!("SELECT median({expr}) AS m"))
        .unwrap();
    assert_eq!(result.row_count(), expected.len());
    for (i, target) in expected.iter().enumerate() {
        let row = result.row(i).unwrap();
        let Some(Value::Scalar(ScalarValue::Float64(actual))) = row.get("m") else {
            panic!("row {i} expected a double")
        };
        if target.is_nan() {
            assert!(actual.is_nan(), "row {i}");
        } else {
            assert_eq!(
                actual.to_bits(),
                target.to_bits(),
                "row {i} expected {target}, got {actual}"
            );
        }
    }
}

#[test]
fn median_removes_flags_before_ranking_and_filters_on_the_result() {
    let table = spectra(&[
        (&[0., 10., 20., 90.], &[true, false, false, false]),
        (&[99., 2.], &[true, true]),
        (&[f64::NAN, 1., 2.], &[true, false, false]),
    ]);
    check(&table, "marray(X,FLAG)", &[20., 0., 1.5]);
    let view = table
        .query("SELECT * WHERE median(marray(X,FLAG)) > 16")
        .unwrap();
    assert_eq!(view.row_numbers(), &[0]);
}

#[test]
fn even_pair_rule_depends_on_original_size() {
    let table = spectra(&[
        (&[1., 3.].repeat(50), &[false; 100]),
        (&[1., 3.].repeat(51), &[false; 102]),
        (&[1., 3.].repeat(52), &[true, false, false, true].repeat(26)),
    ]);
    check(&table, "X", &[2., 1., 1.]);
    // The last cell retains just 52 samples and still takes the lower middle.
    check(&table, "marray(X,FLAG)", &[2., 1., 1.]);
    check(&table, "array([1,3],102)", &[1.; 3]);
}

#[test]
fn unordered_samples_preserve_pinned_casa_partition_order() {
    let table = spectra(&[
        (&[f64::NAN, 1., 2.], &[false; 3]),
        (&[f64::NAN, 1., 2., 3.], &[false; 4]),
        (&[0., -0., 0., -0., 0.], &[false; 5]),
        (&[f64::MAX; 2], &[false; 2]),
    ]);
    check(&table, "X", &[1., f64::NAN, -0., f64::INFINITY]);
}

#[test]
fn median_rejects_nonreal_samples_even_when_hidden() {
    let table = spectra(&[(&[1., 2.], &[true; 2])]);
    for expr in ["FLAG", "marray(FLAG,FLAG)", "marray([1i,2i],FLAG)"] {
        let result = table.query_result(&format!("SELECT median({expr}) AS m"));
        assert!(matches!(result, Err(TableError::Taql(_))), "{expr}");
    }
}

#[test]
fn repeated_skewed_partitions_preserve_the_sign_of_zero() {
    // Ten partitions each peel off two negative values. Pinned CASA
    // selects +0 from the remaining ties on the bounded fallback path.
    let mut data = [0.; 63];
    for i in (21..63).step_by(2) {
        data[i] = -0.;
    }
    for i in (0..20).step_by(2).rev() {
        data[i] = i as f64 - 19.;
        data[i + 1] = i as f64 - 20.;
        data.swap(i, (i + 63) / 2);
    }
    check(&spectra(&[(&data, &[false; 63])]), "X", &[0.]);
}
