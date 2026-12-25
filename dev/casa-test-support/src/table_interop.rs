// SPDX-License-Identifier: LGPL-3.0-or-later
use crate::TableOracle;
use std::path::Path;

use casa_core::RecordValue;
use casa_tables::{
    ColumnBinding, DataManagerKind, EndianFormat, Table, TableError, TableOptions, TableSchema,
};

use crate::CppTableFixture;

/// A complete table fixture: schema, rows, table keywords, and column keywords.
///
/// Column keywords are stored as `(column_name, RecordValue)` pairs.
/// `cpp_fixture` maps this to the C++ shim fixture enum for interop tests.
/// `tile_shape` is used for tiled storage managers.
///
/// `column_bindings` binds columns to their own storage managers, as a
/// MeasurementSet does (DATA tiled, ANTENNA1 in `StandardStMan`, TIME in
/// `IncrementalStMan`). Unbound columns use the matrix's manager. Every
/// direction of the matrix saves with the bindings, and the Rust reads
/// check that each bound column is stored by its manager.
#[derive(Debug, Clone)]
pub struct TableFixture {
    pub schema: TableSchema,
    pub rows: Vec<RecordValue>,
    pub table_keywords: RecordValue,
    pub column_keywords: Vec<(String, RecordValue)>,
    pub cpp_fixture: Option<CppTableFixture>,
    pub tile_shape: Option<Vec<usize>>,
    pub column_bindings: Vec<(String, ColumnBinding)>,
}

impl TableFixture {
    /// Check the default encoding with every available reader and writer.
    #[track_caller]
    pub fn check_default_order(&self, manager: DataManagerKind) {
        self.check_cells(manager, &run_full_cross_matrix(self, manager));
    }

    /// Check the default encoding and both explicit byte orders with every available reader.
    #[track_caller]
    pub fn check_all_orders(&self, manager: DataManagerKind) {
        let mut cells = run_full_cross_matrix(self, manager);
        cells.extend(run_endian_cross_matrix(self, manager));
        self.check_cells(manager, &cells);
    }

    #[track_caller]
    fn check_cells(&self, manager: DataManagerKind, cells: &[MatrixCellResult]) {
        let case = match self.cpp_fixture {
            Some(id) => format!("{manager:?} {id:?}"),
            None => format!("{manager:?}"),
        };
        assert_matrix_results(&case, cells);
    }
}

/// Result of one cell in the 2x2 interop matrix.
#[derive(Debug)]
pub struct MatrixCellResult {
    /// Writer and reader (R for Rust, C for C++) and the requested byte order, if any.
    pub label: &'static str,
    pub(crate) result: Result<(), String>,
}

/// Report every failed direction for this fixture in one assertion.
#[track_caller]
pub fn assert_matrix_results(case: &str, results: &[MatrixCellResult]) {
    let mut failures = Vec::new();
    for cell in results {
        if let Err(error) = &cell.result {
            failures.push(format!("[{case}] {}: {error}", cell.label));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn save_opts(
    fixture: &TableFixture,
    manager: DataManagerKind,
    dir: &Path,
    endian: Option<EndianFormat>,
) -> TableOptions {
    let mut opts = TableOptions::new(dir).with_data_manager(manager);
    if let Some(ts) = &fixture.tile_shape {
        opts = opts.with_tile_shape(ts.clone());
    }
    if let Some(endian) = endian {
        opts = opts.with_endian_format(endian);
    }
    opts
}

fn rust_write(
    fixture: &TableFixture,
    manager: DataManagerKind,
    path: &Path,
    endian: Option<EndianFormat>,
) -> Result<(), String> {
    let table = build_table_from_fixture(fixture).map_err(|e| format!("build table: {e}"))?;
    let options = save_opts(fixture, manager, path, endian);
    if fixture.column_bindings.is_empty() {
        table.save(options)
    } else {
        let bindings = fixture.column_bindings.iter().cloned().collect();
        table.save_with_bindings(options, &bindings)
    }
    .map_err(|e| format!("Rust save: {e}"))
}

/// Read a table written by either implementation and compare it with the fixture.
pub fn read_and_verify(fixture: &TableFixture, dir: &Path) -> Result<(), String> {
    let table = Table::open(TableOptions::new(dir)).map_err(|e| format!("open: {e}"))?;
    compare_table_to_fixture(&table, fixture)
}

fn cell(label: &'static str, run: impl FnOnce(&Path) -> Result<(), String>) -> MatrixCellResult {
    let result = tempfile::tempdir()
        .map_err(|e| format!("create table matrix temp dir: {e}"))
        .and_then(|dir| run(&dir.path().join("table")));
    MatrixCellResult { label, result }
}

fn cpp_write(fixture: CppTableFixture, path: &Path) -> Result<(), String> {
    TableOracle::table_write(fixture, path).map_err(|e| format!("C++ write failed: {e}"))
}

fn cpp_verify(fixture: CppTableFixture, path: &Path) -> Result<(), String> {
    TableOracle::table_verify(fixture, path).map_err(|e| format!("C++ verify failed: {e}"))
}

fn available_cpp(fixture: &TableFixture) -> Option<CppTableFixture> {
    fixture
        .cpp_fixture
        .filter(|_| crate::casacore_oracle_available())
}

fn run_cc(cpp: CppTableFixture) -> MatrixCellResult {
    cell("CC", |path| {
        cpp_write(cpp, path)?;
        cpp_verify(cpp, path)
    })
}

fn run_cr(fixture: &TableFixture, cpp: CppTableFixture) -> MatrixCellResult {
    cell("CR", |path| {
        cpp_write(cpp, path)?;
        read_and_verify(fixture, path)
    })
}

fn run_rr(
    fixture: &TableFixture,
    manager: DataManagerKind,
    endian: Option<EndianFormat>,
) -> MatrixCellResult {
    let label = match endian {
        None => "RR",
        Some(EndianFormat::BigEndian) => "RR-BE",
        Some(EndianFormat::LittleEndian) => "RR-LE",
        Some(EndianFormat::LocalEndian) => "RR-Local",
    };
    cell(label, |path| {
        rust_write(fixture, manager, path, endian)?;
        read_and_verify(fixture, path)
    })
}

fn run_rc(
    fixture: &TableFixture,
    manager: DataManagerKind,
    cpp: CppTableFixture,
    endian: Option<EndianFormat>,
) -> MatrixCellResult {
    let label = match endian {
        None => "RC",
        Some(EndianFormat::BigEndian) => "RC-BE",
        Some(EndianFormat::LittleEndian) => "RC-LE",
        Some(EndianFormat::LocalEndian) => "RC-Local",
    };
    cell(label, |path| {
        rust_write(fixture, manager, path, endian)?;
        cpp_verify(cpp, path)
    })
}

/// Run the C++ self-check when the fixture and SDK support it.
pub fn run_cc_only(fixture: &TableFixture) -> Option<MatrixCellResult> {
    available_cpp(fixture).map(run_cc)
}

/// Test a layout that Rust can read but cannot write. No cells run without C++.
pub fn run_read_cross_matrix(fixture: &TableFixture) -> Vec<MatrixCellResult> {
    match available_cpp(fixture) {
        Some(cpp) => vec![run_cc(cpp), run_cr(fixture, cpp)],
        None => Vec::new(),
    }
}

/// Run RR, plus CC, CR and RC when the fixture and SDK support C++.
pub fn run_full_cross_matrix(
    fixture: &TableFixture,
    manager: DataManagerKind,
) -> Vec<MatrixCellResult> {
    let mut results = vec![run_rr(fixture, manager, None)];
    if let Some(cpp) = available_cpp(fixture) {
        results.extend([
            run_cc(cpp),
            run_cr(fixture, cpp),
            run_rc(fixture, manager, cpp, None),
        ]);
    }
    results
}

/// Check Rust writes in both byte orders with each available reader.
///
/// StManAipsIO data stays big-endian while the table.dat marker varies.
/// StandardStMan stores bucket data in the requested byte order.
pub fn run_endian_cross_matrix(
    fixture: &TableFixture,
    manager: DataManagerKind,
) -> Vec<MatrixCellResult> {
    let orders = [EndianFormat::BigEndian, EndianFormat::LittleEndian];
    let mut results = Vec::with_capacity(4);
    results.extend(orders.map(|order| run_rr(fixture, manager, Some(order))));
    if let Some(cpp) = available_cpp(fixture) {
        results.extend(orders.map(|order| run_rc(fixture, manager, cpp, Some(order))));
    }
    results
}

fn build_table_from_fixture(fixture: &TableFixture) -> Result<Table, TableError> {
    let mut table = Table::from_rows_with_schema(fixture.rows.clone(), fixture.schema.clone())?;

    *table.keywords_mut() = fixture.table_keywords.clone();
    for (col_name, kw) in &fixture.column_keywords {
        table.set_column_keywords(col_name.clone(), kw.clone());
    }

    Ok(table)
}

fn compare_table_to_fixture(table: &Table, fixture: &TableFixture) -> Result<(), String> {
    let schema = table.schema().ok_or("reopened table has no schema")?;

    // The columns, not the description's name: casacore fixtures name their
    // descriptions and Rust fixtures leave them empty.
    if schema.columns() != fixture.schema.columns() {
        return Err(format!(
            "schema mismatch:\n  expected: {:?}\n  found:    {:?}",
            fixture.schema, schema
        ));
    }

    // Each bound column is stored by its manager; the Debug names of
    // `DataManagerKind` are casacore's type names.
    for (column, binding) in &fixture.column_bindings {
        let expected = format!("{:?}", binding.data_manager);
        let found = table
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns.iter().any(|name| name == column))
            .map(|manager| manager.dm_type.as_str());
        if found != Some(expected.as_str()) {
            return Err(format!(
                "column \"{column}\" is stored by {found:?}, expected {expected}"
            ));
        }
    }

    if table.row_count() != fixture.rows.len() {
        return Err(format!(
            "row count mismatch: expected {}, found {}",
            fixture.rows.len(),
            table.row_count()
        ));
    }

    for (row_idx, expected_row) in fixture.rows.iter().enumerate() {
        for col_schema in fixture.schema.columns() {
            let col_name = col_schema.name();
            let expected = expected_row.get(col_name);
            let actual = table
                .cell_accessor(row_idx, col_name)
                .and_then(|cell| cell.value())
                .map_err(|err| {
                    format!("cell read error at row={row_idx}, col={col_name:?}: {err}")
                })?;
            if expected != actual {
                let reason = match (expected, actual) {
                    (None, _) => "unexpected cell",
                    (_, None) => "cell missing",
                    _ => "cell mismatch",
                };
                return Err(format!(
                    "{reason} at row={row_idx}, col={col_name:?}:\n  expected: {expected:?}\n  found:    {actual:?}"
                ));
            }
        }
    }

    compare_keywords("table", &fixture.table_keywords, table.keywords())?;
    for (column, expected) in &fixture.column_keywords {
        let actual = table
            .column_keywords(column)
            .ok_or_else(|| format!("column keywords missing for column {column:?}"))?;
        compare_keywords(&format!("column {column:?}"), expected, actual)?;
    }
    Ok(())
}

// Storage managers can add their own fields. Compare every requested field exactly.
fn compare_keywords(
    owner: &str,
    expected: &RecordValue,
    actual: &RecordValue,
) -> Result<(), String> {
    for field in expected.fields() {
        let name = &field.name;
        let found = actual
            .get(name)
            .ok_or_else(|| format!("{owner} keyword {name:?} missing"))?;
        if found != &field.value {
            return Err(format!(
                "{owner} keyword {name:?} mismatch:\n  expected: {:?}\n  found:    {found:?}",
                field.value
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, ScalarValue, Value};

    fn keyword(name: &str, value: &str) -> RecordValue {
        RecordValue::new(vec![RecordField::new(
            name,
            Value::Scalar(ScalarValue::String(value.into())),
        )])
    }

    fn scalar_fixture() -> TableFixture {
        let schema = TableSchema::new(vec![
            casa_tables::ColumnSchema::scalar("id", PrimitiveType::Int32),
            casa_tables::ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap();
        let rows = vec![
            RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("name", Value::Scalar(ScalarValue::String("one".into()))),
            ]),
            RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new("name", Value::Scalar(ScalarValue::String("two".into()))),
            ]),
        ];
        let table_keywords = keyword("observer", "Rust");
        let column_keywords = vec![("id".to_string(), keyword("UNIT", "count"))];
        TableFixture {
            schema,
            rows,
            table_keywords,
            column_keywords,
            cpp_fixture: None,
            tile_shape: None,
            column_bindings: Vec::new(),
        }
    }

    #[test]
    fn rust_roundtrip_and_matrix_helpers_cover_rr_paths() {
        let fixture = scalar_fixture();
        let manager = DataManagerKind::StandardStMan;
        let results = run_full_cross_matrix(&fixture, manager);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].label, "RR");
        assert_matrix_results("Rust only", &results);
        let endian = run_endian_cross_matrix(&fixture, manager);
        assert_eq!(endian.len(), 2);
        assert_eq!(endian[0].label, "RR-BE");
        assert_eq!(endian[1].label, "RR-LE");
        assert_matrix_results("Rust only", &endian);
        let local = run_rr(&fixture, manager, Some(EndianFormat::LocalEndian));
        assert_eq!(local.label, "RR-Local");
        assert_matrix_results("Rust only", &[local]);
        assert!(run_cc_only(&fixture).is_none());
        assert!(run_read_cross_matrix(&fixture).is_empty());
    }

    #[test]
    #[should_panic(expected = "[bad row] RR-BE: open: missing\n[bad row] RC-LE: wrong shape")]
    fn matrix_failure_names_case_direction_and_error_for_each_failure() {
        let results = [
            cell("RR-BE", |_| Err("open: missing".into())),
            cell("RR-LE", |_| Ok(())),
            cell("RC-LE", |_| Err("wrong shape".into())),
        ];
        assert_matrix_results("bad row", &results);
    }

    #[cfg(not(has_casacore_cpp))]
    #[test]
    fn cpp_matrix_cells_report_unavailable_backend_cleanly() {
        let mut fixture = scalar_fixture();
        let cpp = CppTableFixture::ScalarPrimitives;
        fixture.cpp_fixture = Some(cpp);
        let manager = DataManagerKind::StandardStMan;
        assert!(run_read_cross_matrix(&fixture).is_empty());
        assert!(run_cc_only(&fixture).is_none());
        for (result, label, stage) in [
            (run_cc(cpp), "CC", "C++ write failed"),
            (run_cr(&fixture, cpp), "CR", "C++ write failed"),
            (
                run_rc(&fixture, manager, cpp, None),
                "RC",
                "C++ verify failed",
            ),
            (
                run_rc(&fixture, manager, cpp, Some(EndianFormat::LittleEndian)),
                "RC-LE",
                "C++ verify failed",
            ),
        ] {
            assert_eq!(result.label, label);
            assert!(result.result.unwrap_err().contains(stage));
        }
    }

    #[test]
    fn save_options_preserve_manager_tile_shape_and_endian() {
        let mut fixture = scalar_fixture();
        fixture.tile_shape = Some(vec![2, 3, 4]);
        let dir = tempfile::tempdir().unwrap();
        let opts = save_opts(
            &fixture,
            DataManagerKind::TiledColumnStMan,
            dir.path(),
            None,
        );
        assert_eq!(opts.path(), dir.path());
        assert_eq!(opts.data_manager(), DataManagerKind::TiledColumnStMan);
        assert_eq!(opts.tile_shape(), Some(&[2, 3, 4][..]));

        let endian_opts = save_opts(
            &fixture,
            DataManagerKind::TiledCellStMan,
            dir.path(),
            Some(EndianFormat::LittleEndian),
        );
        assert_eq!(endian_opts.data_manager(), DataManagerKind::TiledCellStMan);
        assert_eq!(endian_opts.endian_format(), EndianFormat::LittleEndian);
        assert_eq!(endian_opts.tile_shape(), Some(&[2, 3, 4][..]));
    }

    #[test]
    fn read_and_verify_reports_missing_table() {
        let fixture = scalar_fixture();
        let dir = tempfile::tempdir().unwrap();
        let err = read_and_verify(&fixture, dir.path()).unwrap_err();
        assert!(err.contains("open:"));
    }

    #[test]
    fn compare_table_to_fixture_checks_schema_and_row_count() {
        let fixture = scalar_fixture();
        let table = build_table_from_fixture(&fixture).unwrap();

        let mut schema_mismatch = fixture.clone();
        schema_mismatch.schema = TableSchema::new(vec![casa_tables::ColumnSchema::scalar(
            "id",
            PrimitiveType::Int32,
        )])
        .unwrap();
        assert!(
            compare_table_to_fixture(&table, &schema_mismatch)
                .unwrap_err()
                .contains("schema mismatch")
        );

        let mut row_count_mismatch = fixture.clone();
        row_count_mismatch.rows.pop();
        assert!(
            compare_table_to_fixture(&table, &row_count_mismatch)
                .unwrap_err()
                .contains("row count mismatch")
        );
    }

    #[test]
    fn keyword_failures_name_the_owner_and_field() {
        let fixture = scalar_fixture();
        let table = build_table_from_fixture(&fixture).unwrap();
        for (column, name, message) in [
            (None, "observer", r#"table keyword "observer" mismatch"#),
            (None, "project", r#"table keyword "project" missing"#),
            (Some("id"), "UNIT", r#"column "id" keyword "UNIT" mismatch"#),
            (Some("id"), "NOTE", r#"column "id" keyword "NOTE" missing"#),
            (
                Some("name"),
                "UNIT",
                r#"column keywords missing for column "name""#,
            ),
        ] {
            let mut expected = fixture.clone();
            let fields = keyword(name, "other");
            if let Some(column) = column {
                expected.column_keywords = vec![(column.to_owned(), fields)];
            } else {
                expected.table_keywords = fields;
            }
            let error = compare_table_to_fixture(&table, &expected).unwrap_err();
            assert!(
                error.starts_with(message),
                "expected {message}, got {error}"
            );
        }
    }

    #[test]
    fn compare_table_to_fixture_detects_cell_mismatch_paths() {
        let fixture = scalar_fixture();
        let table = build_table_from_fixture(&fixture).unwrap();

        let mut wrong_value = fixture.clone();
        wrong_value.rows[0] = RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(99))),
            RecordField::new("name", Value::Scalar(ScalarValue::String("one".into()))),
        ]);
        assert!(
            compare_table_to_fixture(&table, &wrong_value)
                .unwrap_err()
                .contains("cell mismatch")
        );

        let mut missing_cell = fixture.clone();
        missing_cell.rows[0] = RecordValue::new(vec![RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("one".into())),
        )]);
        assert!(
            compare_table_to_fixture(&table, &missing_cell)
                .unwrap_err()
                .contains("unexpected cell")
        );
    }
}
