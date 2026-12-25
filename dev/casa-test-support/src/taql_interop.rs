// SPDX-License-Identifier: LGPL-3.0-or-later
//! TaQL cross-matrix interop infrastructure.
//!
//! Provides helpers to run a TaQL query on both Rust and C++ casacore
//! implementations and compare the results across a 2x2 matrix:
//! RR (Rust write, Rust query), CC (C++ write, C++ query),
//! CR (C++ write, Rust query), RC (Rust write, C++ query).

use std::path::Path;

#[cfg(has_casacore_cpp)]
use crate::oracle_ffi::{
    cpp_table_free_error, cpp_taql_free_result, cpp_taql_query as ffi_taql_query,
    cpp_taql_write_array_fixture, cpp_taql_write_simple_fixture, cpp_taql_write_varshape_fixture,
};
#[cfg(has_casacore_cpp)]
use crate::oracle_runtime::CasacoreOracleRuntime;
use crate::oracle_runtime::{OracleError, oracle_operation};

use crate::table_interop::{MatrixCellResult, assert_matrix_results};
use casa_core::*;
#[cfg(has_casacore_cpp)]
use casa_tables::TableOptions;
use casa_tables::taql::format as taql_fmt;
use casa_tables::{ColumnSchema, Table, TableSchema};

/// String-grid result from a TaQL query.
#[derive(Debug, Clone)]
pub struct TaqlQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

/// Which fixture to use for a cross-matrix test.
#[derive(Debug, Clone, Copy)]
pub enum TaqlFixtureKind {
    Simple,
    Array,
    VarShape,
}

/// Result from the C++ query side, including timing.
#[derive(Debug)]
pub struct CppTaqlQueryResult {
    pub grid: TaqlQueryResult,
    pub nrow: u64,
    pub ncol: u64,
    pub elapsed_ns: u64,
}

/// Build `n` rows of scalar data. At 50 rows this matches C++ `write_simple_fixture_impl`.
///
/// Schema: id(Int32), name(String), ra(Float64), dec(Float64), flux(Float64),
///         category(String), flag(Bool), bigid(Int64), vis(Complex64/DComplex)
pub fn build_simple_fixture_n(n: usize) -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("name", PrimitiveType::String),
        ColumnSchema::scalar("ra", PrimitiveType::Float64),
        ColumnSchema::scalar("dec", PrimitiveType::Float64),
        ColumnSchema::scalar("flux", PrimitiveType::Float64),
        ColumnSchema::scalar("category", PrimitiveType::String),
        ColumnSchema::scalar("flag", PrimitiveType::Bool),
        ColumnSchema::scalar("bigid", PrimitiveType::Int64),
        ColumnSchema::scalar("vis", PrimitiveType::Complex64),
    ])
    .unwrap();

    let categories = ["star", "galaxy", "pulsar", "quasar", "nebula"];
    let mut table = Table::with_schema(schema);
    for i in 0..n {
        let cat = categories[i % categories.len()];
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(i as i32))),
                RecordField::new(
                    "name",
                    Value::Scalar(ScalarValue::String(format!("SRC_{i:03}"))),
                ),
                RecordField::new("ra", Value::Scalar(ScalarValue::Float64(i as f64 * 7.2))),
                RecordField::new(
                    "dec",
                    Value::Scalar(ScalarValue::Float64(-45.0 + i as f64 * 1.8)),
                ),
                RecordField::new(
                    "flux",
                    Value::Scalar(ScalarValue::Float64(0.1 + i as f64 * 0.5)),
                ),
                RecordField::new(
                    "category",
                    Value::Scalar(ScalarValue::String(cat.to_string())),
                ),
                RecordField::new("flag", Value::Scalar(ScalarValue::Bool((i % 3) != 0))),
                RecordField::new(
                    "bigid",
                    Value::Scalar(ScalarValue::Int64(i as i64 * 1_000_000)),
                ),
                RecordField::new(
                    "vis",
                    Value::Scalar(ScalarValue::Complex64(casa_core::Complex64::new(
                        i as f64 * 0.1,
                        i as f64 * -0.2,
                    ))),
                ),
            ]))
            .unwrap();
    }
    table
}

/// Build the 10-row array fixture (matches C++ `write_array_fixture_impl`).
fn build_array_fixture() -> Table {
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("idata", PrimitiveType::Int32, vec![2, 3]),
        ColumnSchema::array_fixed("fdata", PrimitiveType::Float64, vec![3, 2]),
    ])
    .unwrap();

    let mut table = Table::with_schema(schema);
    for row in 0..10u32 {
        // idata: [2,3], values = row*6 + flat_idx (column-major storage order)
        // Use Fortran layout (.f()) so sequential fill matches C++ casacore's
        // `iarr.data()[j] = row*6 + j` which fills raw Fortran storage.
        let idata: Vec<i32> = (0..6).map(|j| (row as i32) * 6 + j).collect();
        let iarr = ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), idata).unwrap();

        // fdata: [3,2], values = row*6.0 + idx + 0.5
        let fdata: Vec<f64> = (0..6)
            .map(|j| (row as f64) * 6.0 + j as f64 + 0.5)
            .collect();
        let farr = ArrayD::from_shape_vec(IxDyn(&[3, 2]).f(), fdata).unwrap();

        table
            .add_row(RecordValue::new(vec![
                RecordField::new("idata", Value::Array(ArrayValue::Int32(iarr))),
                RecordField::new("fdata", Value::Array(ArrayValue::Float64(farr))),
            ]))
            .unwrap();
    }
    table
}

/// Execute a TaQL statement via `execute_taql()`, returning `Ok(())` on success.
///
/// Use this for queries that produce computed columns (GROUP BY, expressions in
/// SELECT, etc.) where `table.query()` would fail because the result is not a
/// simple `RefTable`.
fn rust_taql_exec_ok(table: &mut Table, query: &str) -> Result<(), String> {
    table
        .execute_taql(query)
        .map_err(|e| format!("Rust exec error: {e}"))?;
    Ok(())
}

/// Execute a TaQL SELECT on a Rust table and return the result as a string grid.
///
/// The query should omit `FROM` — it operates on the table directly.
/// Handles both simple SELECTs (RefTable view) and computed/aggregate
/// SELECTs (materialized table) via `Table::query_result()`.
pub fn rust_taql_query(table: &mut Table, query: &str) -> Result<TaqlQueryResult, String> {
    let qr = table
        .query_result(query)
        .map_err(|e| format!("Rust query error: {e}"))?;
    let columns = qr.column_names();
    let mut rows = Vec::with_capacity(qr.row_count());
    for i in 0..qr.row_count() {
        let row_rec = qr.row(i).map_err(|e| format!("row {i}: {e}"))?;
        let mut cells = Vec::with_capacity(columns.len());
        for col in &columns {
            let val = row_rec
                .get(col)
                .ok_or_else(|| format!("missing column {col} in row {i}"))?;
            cells.push(taql_fmt::format_value(val));
        }
        rows.push(cells);
    }
    Ok(TaqlQueryResult { columns, rows })
}

/// Typed Rust-facing access to casacore's TaQL oracle.
pub struct TaqlOracle;

impl TaqlOracle {
    /// Execute `query` using C++ casacore with `$1` bound to `table_path`.
    #[cfg_attr(not(has_casacore_cpp), allow(unused_variables))]
    pub fn query(table_path: &Path, query: &str) -> Result<CppTaqlQueryResult, OracleError> {
        oracle_operation!("taql.query", { cpp_taql_query(table_path, query) })
    }
}

#[cfg(has_casacore_cpp)]
fn write_cpp_fixture(kind: TaqlFixtureKind, path: &Path) -> Result<(), String> {
    use TaqlFixtureKind::*;
    type Write = unsafe extern "C" fn(*const std::ffi::c_char, *mut *mut std::ffi::c_char) -> i32;
    let (operation, write): (_, Write) = match kind {
        Simple => ("taql.write_simple_fixture", cpp_taql_write_simple_fixture),
        Array => ("taql.write_array_fixture", cpp_taql_write_array_fixture),
        VarShape => (
            "taql.write_variable_shape_fixture",
            cpp_taql_write_varshape_fixture,
        ),
    };
    let result = || -> Result<(), OracleError> {
        oracle_operation!(operation, {
            let path = CasacoreOracleRuntime::c_path("TaQL table path", path)?;
            let mut error = std::ptr::null_mut();
            unsafe {
                let status = write(path.as_ptr(), &mut error);
                CasacoreOracleRuntime::cpp_status(operation, status, error, cpp_table_free_error)
            }
        })
    };
    result().map_err(|error| error.to_string())
}

/// Execute a TaQL query via C++ casacore.
///
/// The query should use `$1` to reference the table at `table_path`.
#[cfg(has_casacore_cpp)]
fn cpp_taql_query(table_path: &Path, query: &str) -> Result<CppTaqlQueryResult, OracleError> {
    let c_path = CasacoreOracleRuntime::c_path("TaQL table path", table_path)?;
    let c_query = CasacoreOracleRuntime::c_string("TaQL query", query)?;

    let mut out_result: *mut std::ffi::c_char = std::ptr::null_mut();
    let mut out_nrow: u64 = 0;
    let mut out_ncol: u64 = 0;
    let mut out_elapsed_ns: u64 = 0;
    let mut out_error: *mut std::ffi::c_char = std::ptr::null_mut();

    let rc = unsafe {
        ffi_taql_query(
            c_path.as_ptr(),
            c_query.as_ptr(),
            &mut out_result,
            &mut out_nrow,
            &mut out_ncol,
            &mut out_elapsed_ns,
            &mut out_error,
        )
    };

    unsafe {
        CasacoreOracleRuntime::cpp_status("taql.query", rc, out_error, cpp_table_free_error)?;
    }

    let result_str = if out_result.is_null() {
        String::new()
    } else {
        unsafe {
            CasacoreOracleRuntime::owned_string("taql.query", out_result, cpp_taql_free_result)?
        }
    };

    let grid = parse_tsv_grid(&result_str);

    Ok(CppTaqlQueryResult {
        grid,
        nrow: out_nrow,
        ncol: out_ncol,
        elapsed_ns: out_elapsed_ns,
    })
}

/// Compare two query result grids with optional floating-point tolerance.
///
/// Numeric strings (parseable as f64) are compared within `tolerance`.
/// Other strings are compared exactly.
///
/// Ignore an automatic C++ name such as `Col_1` only at its own position.
pub fn results_match(
    a: &TaqlQueryResult,
    b: &TaqlQueryResult,
    tolerance: f64,
) -> Result<(), String> {
    if a.columns.len() != b.columns.len() {
        return Err(format!(
            "column count mismatch: {:?} vs {:?}",
            a.columns, b.columns
        ));
    }
    if a.columns
        .iter()
        .zip(&b.columns)
        .any(|(a, b)| a != b && !auto_column_name(a) && !auto_column_name(b))
    {
        return Err(format!(
            "column mismatch: {:?} vs {:?}",
            a.columns, b.columns
        ));
    }
    if a.rows.len() != b.rows.len() {
        return Err(format!(
            "row count mismatch: {} vs {}",
            a.rows.len(),
            b.rows.len()
        ));
    }
    for (ri, (row_a, row_b)) in a.rows.iter().zip(&b.rows).enumerate() {
        if row_a.len() != a.columns.len() || row_b.len() != b.columns.len() {
            return Err(format!(
                "row {ri}: column count mismatch: expected {}, got {} vs {}",
                a.columns.len(),
                row_a.len(),
                row_b.len()
            ));
        }
        for (ci, (va, vb)) in row_a.iter().zip(row_b).enumerate() {
            if !values_close(va, vb, tolerance) {
                return Err(format!(
                    "row {ri}, col {} ({}): '{}' vs '{}'",
                    ci, a.columns[ci], va, vb,
                ));
            }
        }
    }
    Ok(())
}

fn auto_column_name(name: &str) -> bool {
    name.strip_prefix("Col_")
        .is_some_and(|index| index.parse::<u32>().is_ok())
}

/// What a TaQL query must demonstrate in each writer/reader direction.
#[derive(Clone, Copy)]
pub enum TaqlCheck {
    /// Compare the full result with Rust's baseline at this absolute tolerance.
    Compare(f64),
    /// Compare every row, including duplicates, when no order is specified.
    Unordered,
    /// Run a non-SELECT command that has no Rust query grid.
    Execute,
}

impl TaqlCheck {
    fn grid(self, mut grid: TaqlQueryResult) -> Option<TaqlQueryResult> {
        match self {
            Self::Unordered => grid.rows.sort_unstable(),
            Self::Compare(_) => {}
            Self::Execute => return None,
        }
        Some(grid)
    }

    fn rust(self, table: &mut Table, query: &str) -> Result<Option<TaqlQueryResult>, String> {
        match self {
            Self::Execute => rust_taql_exec_ok(table, query).map(|()| None),
            _ => rust_taql_query(table, query).map(|grid| self.grid(grid)),
        }
    }
}

/// Check Rust and every available C++ read/write direction. The Rust query
/// uses the fixture directly and the C++ query refers to it as `$1`.
#[track_caller]
pub fn assert_taql_cross_matrix(
    fixture: TaqlFixtureKind,
    rust_query: &str,
    cpp_query: &str,
    check: TaqlCheck,
) {
    let cells = run_matrix(fixture, rust_query, cpp_query, check);
    assert_matrix_results(rust_query, &cells);
    let expected: &[&str] = if cfg!(has_casacore_cpp) {
        &["RR", "CC", "CR", "RC"]
    } else {
        &["RR"]
    };
    assert_eq!(
        cells.iter().map(|cell| cell.label).collect::<Vec<_>>(),
        expected,
        "{rust_query}"
    );
}

fn run_matrix(
    fixture: TaqlFixtureKind,
    rust_query: &str,
    cpp_query: &str,
    check: TaqlCheck,
) -> Vec<MatrixCellResult> {
    let baseline = check.rust(&mut build_fixture(fixture), rust_query);
    let rr = MatrixCellResult {
        label: "RR",
        result: baseline.as_ref().map(|_| ()).map_err(Clone::clone),
    };
    #[cfg(not(has_casacore_cpp))]
    {
        let _ = cpp_query;
        vec![rr]
    }
    #[cfg(has_casacore_cpp)]
    {
        let expected = match baseline {
            Ok(grid) => grid,
            Err(_) if matches!(check, TaqlCheck::Execute) => None,
            Err(_) => return vec![rr],
        };
        let tmp = tempfile::tempdir().expect("TaQL fixture directory");
        let cell = |label, run: &dyn Fn(&Path) -> Result<Option<TaqlQueryResult>, String>| {
            let result =
                run(&tmp.path().join(label)).and_then(|actual| match (&expected, actual) {
                    (Some(a), Some(b)) => {
                        let tolerance = if let TaqlCheck::Compare(tol) = check {
                            tol
                        } else {
                            0.0
                        };
                        results_match(a, &b, tolerance)
                    }
                    (None, None) => Ok(()),
                    _ => Err("only one query returned a grid".into()),
                });
            MatrixCellResult { label, result }
        };
        let cpp = |path: &Path| {
            TaqlOracle::query(path, cpp_query)
                .map(|result| check.grid(result.grid))
                .map_err(|error| error.to_string())
        };
        vec![
            rr,
            cell("CC", &|path| {
                write_cpp_fixture(fixture, path)?;
                cpp(path)
            }),
            cell("CR", &|path| {
                write_cpp_fixture(fixture, path)?;
                let mut table =
                    Table::open(TableOptions::new(path)).map_err(|e| format!("Rust open: {e}"))?;
                check.rust(&mut table, rust_query)
            }),
            cell("RC", &|path| {
                build_fixture(fixture)
                    .save(TableOptions::new(path))
                    .map_err(|e| format!("Rust save: {e}"))?;
                cpp(path)
            }),
        ]
    }
}

fn build_fixture(kind: TaqlFixtureKind) -> Table {
    match kind {
        TaqlFixtureKind::Simple => build_simple_fixture_n(50),
        TaqlFixtureKind::Array => build_array_fixture(),
        TaqlFixtureKind::VarShape => build_varshape_fixture(),
    }
}

/// Parse a tab-separated grid string into a `TaqlQueryResult`.
#[cfg(has_casacore_cpp)]
fn parse_tsv_grid(tsv: &str) -> TaqlQueryResult {
    let mut lines = tsv.lines();
    let columns: Vec<String> = match lines.next() {
        Some(header) => header.split('\t').map(|s| s.to_string()).collect(),
        None => {
            return TaqlQueryResult {
                columns: vec![],
                rows: vec![],
            };
        }
    };

    let rows: Vec<Vec<String>> = lines
        .map(|line| line.split('\t').map(|s| s.to_string()).collect())
        .collect();

    TaqlQueryResult { columns, rows }
}

/// Check if two value strings are "close enough".
///
/// If both parse as f64, compare within tolerance.
/// Otherwise compare as exact strings.
fn values_close(a: &str, b: &str, tolerance: f64) -> bool {
    if a == b {
        return true;
    }
    // Adjacent Int64 values above 2^53 collapse to the same f64.
    if let (Ok(ia), Ok(ib)) = (a.parse::<i64>(), b.parse::<i64>()) {
        return ia.abs_diff(ib) as f64 <= tolerance;
    }
    if let (Ok(fa), Ok(fb)) = (a.parse::<f64>(), b.parse::<f64>()) {
        return (fa - fb).abs() <= tolerance;
    }
    false
}

/// Build the 10-row variable-shape fixture (matches C++ `write_varshape_fixture_impl`).
///
/// Schema: vardata(Float64, variable-shape), label(String)
/// Row i gets a 1D array of length i+1.
fn build_varshape_fixture() -> Table {
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("vardata", PrimitiveType::Float64, Some(1)),
        ColumnSchema::scalar("label", PrimitiveType::String),
    ])
    .unwrap();

    let mut table = Table::with_schema(schema);
    for row in 0..10u32 {
        let len = row as usize + 1;
        let data: Vec<f64> = (0..len)
            .map(|j| row as f64 * 10.0 + j as f64 + 0.5)
            .collect();
        let arr = ArrayD::from_shape_vec(IxDyn(&[len]).f(), data).unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("vardata", Value::Array(ArrayValue::Float64(arr))),
                RecordField::new(
                    "label",
                    Value::Scalar(ScalarValue::String(format!("R{row}"))),
                ),
            ]))
            .unwrap();
    }
    table
}

/// Build a large array fixture with `n` rows for benchmarking.
/// Each row has an array column of the given shape.
pub fn build_array_fixture_n(n: usize, shape: &[usize]) -> Table {
    use ndarray::{ArrayD, IxDyn};

    let nelems: usize = shape.iter().product();
    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        shape.to_vec(),
    )])
    .unwrap();

    let mut table = Table::with_schema(schema);
    for row in 0..n {
        let vals: Vec<f64> = (0..nelems)
            .map(|j| (row * nelems + j) as f64 * 0.1)
            .collect();
        let arr = ArrayD::from_shape_vec(IxDyn(shape), vals).unwrap();
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Float64(arr)),
            )]))
            .unwrap();
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query_result(columns: &[&str], rows: &[&[&str]]) -> TaqlQueryResult {
        TaqlQueryResult {
            columns: columns.iter().map(|s| (*s).to_string()).collect(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|s| (*s).to_string()).collect())
                .collect(),
        }
    }

    #[test]
    fn fixture_builders_have_expected_shapes() {
        let simple = build_fixture(TaqlFixtureKind::Simple);
        assert_eq!(simple.row_count(), 50);
        assert_eq!(
            simple
                .schema()
                .unwrap()
                .columns()
                .iter()
                .map(|column| column.name().to_string())
                .collect::<Vec<_>>(),
            vec![
                "id", "name", "ra", "dec", "flux", "category", "flag", "bigid", "vis"
            ]
        );

        let arrays = build_array_fixture();
        assert_eq!(arrays.row_count(), 10);
        assert_eq!(
            match arrays
                .cell_accessor(0, "idata")
                .and_then(|cell| cell.value())
                .unwrap()
                .unwrap()
            {
                Value::Array(array) => array.shape().to_vec(),
                other => panic!("expected array value, got {other:?}"),
            },
            vec![2, 3]
        );

        let varshape = build_varshape_fixture();
        assert_eq!(varshape.row_count(), 10);
        assert_eq!(
            match varshape
                .cell_accessor(9, "vardata")
                .and_then(|cell| cell.value())
                .unwrap()
                .unwrap()
            {
                Value::Array(array) => array.shape().to_vec(),
                other => panic!("expected array value, got {other:?}"),
            },
            vec![10]
        );

        let simple_n = build_simple_fixture_n(7);
        assert_eq!(simple_n.row_count(), 7);
        for (column, expected) in [
            ("name", ScalarValue::String("SRC_003".into())),
            ("category", ScalarValue::String("quasar".into())),
            ("flag", ScalarValue::Bool(false)),
            ("bigid", ScalarValue::Int64(3_000_000)),
        ] {
            assert_eq!(
                simple_n.cell_accessor(3, column).unwrap().value().unwrap(),
                Some(&Value::Scalar(expected)),
                "row 3 {column}"
            );
        }

        let arrays_n = build_array_fixture_n(3, &[2, 2, 2]);
        assert_eq!(arrays_n.row_count(), 3);
        assert_eq!(
            match arrays_n
                .cell_accessor(2, "data")
                .and_then(|cell| cell.value())
                .unwrap()
                .unwrap()
            {
                Value::Array(array) => array.shape().to_vec(),
                other => panic!("expected array value, got {other:?}"),
            },
            vec![2, 2, 2]
        );
    }

    #[test]
    fn results_match_handles_tolerance_auto_names_and_errors() {
        let baseline = query_result(&["flux"], &[&["1.000"], &["2.5"]]);
        let within_tolerance = query_result(&["flux"], &[&["1.001"], &["2.5004"]]);
        results_match(&baseline, &within_tolerance, 0.01).unwrap();

        let auto_names = query_result(&["Col_1"], &[&["1.000"], &["2.5"]]);
        results_match(&baseline, &auto_names, 0.01).unwrap();

        let column_count = query_result(&["a", "b"], &[&["1", "2"]]);
        assert!(
            results_match(&baseline, &column_count, 0.0)
                .unwrap_err()
                .contains("column count mismatch")
        );

        let column_mismatch = query_result(&["other"], &[&["1.000"], &["2.5"]]);
        assert!(
            results_match(&baseline, &column_mismatch, 0.0)
                .unwrap_err()
                .contains("column mismatch")
        );

        let row_count = query_result(&["flux"], &[&["1.0"]]);
        assert!(
            results_match(&baseline, &row_count, 0.0)
                .unwrap_err()
                .contains("row count mismatch")
        );

        let row_width = query_result(&["flux"], &[&["1.0", "2.0"], &["2.5"]]);
        assert!(
            results_match(&baseline, &row_width, 0.0)
                .unwrap_err()
                .contains("column count mismatch")
        );

        let cell_value = query_result(&["flux"], &[&["9.0"], &["2.5"]]);
        assert!(
            results_match(&baseline, &cell_value, 0.0)
                .unwrap_err()
                .contains("row 0, col 0")
        );

        let named = query_result(&["id", "flux"], &[&["0", "1.0"]]);
        let renamed = query_result(&["wrong", "Col_2"], &[&["0", "1.0"]]);
        assert!(results_match(&named, &renamed, 0.0).is_err());
        let short = query_result(&["id", "flux"], &[&["0"]]);
        assert!(results_match(&named, &short, 0.0).is_err());
        assert!(!auto_column_name("Col_x"));
        assert!(!values_close("9007199254740992", "9007199254740993", 0.0));
        assert!(values_close("2.0", "2.001", 0.01));
        assert!(values_close("abc", "abc", 0.0));
        assert!(!values_close("abc", "def", 0.0));
    }

    #[test]
    fn simple_query_returns_the_selected_rows() {
        let mut table = build_fixture(TaqlFixtureKind::Simple);
        let queried = rust_taql_query(&mut table, "SELECT id, name WHERE id >= 48").unwrap();
        assert_eq!(queried.columns, vec!["id".to_string(), "name".to_string()]);
        assert_eq!(queried.rows, [["48", "SRC_048"], ["49", "SRC_049"]]);

        rust_taql_exec_ok(&mut table, "SELECT category, COUNT(*) GROUP BY category").unwrap();

        assert_taql_cross_matrix(
            TaqlFixtureKind::Simple,
            "SELECT id WHERE id < 3",
            "SELECT id FROM $1 WHERE id < 3",
            TaqlCheck::Compare(0.0),
        );
    }

    #[test]
    fn distinct_categories_include_each_fixture_value_once() {
        let mut table = build_fixture(TaqlFixtureKind::Simple);
        let mut distinct = rust_taql_query(&mut table, "SELECT DISTINCT category").unwrap();
        distinct.rows.sort_unstable();
        assert_eq!(
            distinct.rows,
            [["galaxy"], ["nebula"], ["pulsar"], ["quasar"], ["star"]]
        );
    }

    #[test]
    fn invalid_select_stops_at_the_rust_baseline() {
        let results = run_matrix(
            TaqlFixtureKind::Simple,
            "select missing",
            "select missing from $1",
            TaqlCheck::Compare(0.0),
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].label, "RR");
        assert!(
            results[0]
                .result
                .as_ref()
                .unwrap_err()
                .contains("Rust query error")
        );
    }

    #[test]
    fn array_shape_expression_executes_in_all_available_directions() {
        assert_taql_cross_matrix(
            TaqlFixtureKind::Array,
            "select shape(idata) as dims, shape(fdata) as fdims",
            "select shape(idata) as dims, shape(fdata) as fdims from $1",
            TaqlCheck::Execute,
        );
    }

    #[cfg(has_casacore_cpp)]
    #[test]
    fn successful_queries_with_different_rows_fail_both_cpp_readers() {
        let results = run_matrix(
            TaqlFixtureKind::Simple,
            "SELECT id WHERE id = 1",
            "SELECT id FROM $1 WHERE id = 2",
            TaqlCheck::Compare(0.0),
        );
        let failed: Vec<_> = results
            .iter()
            .filter(|cell| cell.result.is_err())
            .map(|cell| cell.label)
            .collect();
        assert_eq!(failed, ["CC", "RC"]);
    }

    #[cfg(has_casacore_cpp)]
    #[test]
    fn single_column_ffi_preserves_empty_string_rows() {
        assert_eq!(parse_tsv_grid("name\n\nabc\n").rows, [[""], ["abc"]]);
    }
}
