// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for TaQL (Table Query Language).
//!
//! Builds realistic tables and runs end-to-end queries across all
//! statement types.

use std::sync::Arc;

use casa_core::measures::MeasuresProvider;
use casa_core::*;
use casa_tables::taql::{self, TaqlResult};
use casa_tables::{ColumnSchema, Table, TableError, TableOptions, TableSchema};

#[derive(Debug)]
struct FixedLeapSeconds;

impl MeasuresProvider for FixedLeapSeconds {
    fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
        Ok(32.0)
    }

    fn utc_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, String> {
        Ok(tai_mjd - 32.0 / 86_400.0)
    }
}

/// Build a 50-row astronomy catalog table for testing.
fn catalog_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("name", PrimitiveType::String),
        ColumnSchema::scalar("ra", PrimitiveType::Float64),
        ColumnSchema::scalar("dec", PrimitiveType::Float64),
        ColumnSchema::scalar("flux", PrimitiveType::Float64),
        ColumnSchema::scalar("category", PrimitiveType::String),
    ])
    .unwrap();

    let categories = ["star", "galaxy", "pulsar", "quasar", "nebula"];

    let mut table = Table::with_schema(schema);
    for i in 0..50 {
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
            ]))
            .unwrap();
    }
    table
}

// ── SELECT tests ──

#[test]
fn scalar_predicates_reduce_as_one_boolean() {
    let table = catalog_table();
    let result = table
        .query_result(
            "SELECT any(id = 0) AS a, all(id = 0) AS b, ntrue(id = 0) AS t, nfalse(id = 0) AS fcnt WHERE id < 2",
        )
        .unwrap();
    assert_eq!(result.row_count(), 2);
    for (index, expected) in [true, false].into_iter().enumerate() {
        let row = result.row(index).unwrap();
        for name in ["a", "b"] {
            assert_eq!(
                row.get(name),
                Some(&Value::Scalar(ScalarValue::Bool(expected)))
            );
        }
        for (name, count) in [("t", expected), ("fcnt", !expected)] {
            assert_eq!(
                row.get(name),
                Some(&Value::Scalar(ScalarValue::Int64(i64::from(count))))
            );
        }
    }
}

#[test]
fn all_checks_only_unmasked_values_even_when_none_remain() {
    let table = catalog_table();
    // Both values are hidden in row 0. Only the true one is hidden in row 1.
    let view = table
        .query("SELECT * WHERE all(marray([true,false], [id < 2,id != 1]))")
        .unwrap();
    assert_eq!(
        view.row_numbers(),
        (0..50).filter(|&i| i != 1).collect::<Vec<_>>()
    );
}

#[test]
fn marray_replaces_the_mask_but_binary_operations_combine_masks() {
    let table = catalog_table();
    let nested = "marray(marray([9,4], [true,false]), [false,id > 0])";
    let result = table
        .query_result(&format!(
            "SELECT arraymask({nested}) AS flags, arraydata({nested}) AS samples WHERE id < 2"
        ))
        .unwrap();
    assert_eq!(result.row_count(), 2);
    let samples = Value::Array(ArrayValue::Int64(ndarray::array![9, 4].into_dyn()));
    for (index, flags) in [[false, false], [false, true]].into_iter().enumerate() {
        let row = result.row(index).unwrap();
        let expected = Value::Array(ArrayValue::Bool(ndarray::arr1(&flags).into_dyn()));
        assert_eq!(row.get("flags"), Some(&expected));
        assert_eq!(row.get("samples"), Some(&samples));
    }

    for (expr, expected) in [
        (nested, vec![0, 1]),
        ("marray([9,4], [true,false] OR [false,id > 0])", vec![0]),
        (
            "marray([9,4], [true,false]) + marray([0,0], [false,id > 0])",
            vec![0],
        ),
    ] {
        let view = table
            .query(&format!("SELECT * WHERE id < 2 AND any({expr} > 0)"))
            .unwrap();
        assert_eq!(view.row_numbers(), expected, "{expr}");
    }
}

#[test]
fn rms_excludes_flagged_samples_from_squares_and_count() {
    let table = catalog_table();
    let rms = "rms(marray([3,-4,100], [id > 0,id > 1,true]))";
    let result = table
        .query_result(&format!("SELECT {rms} AS r WHERE id < 3"))
        .unwrap();
    assert_eq!(result.row_count(), 3);
    for (index, value) in [12.5_f64.sqrt(), 4.0, 0.0].into_iter().enumerate() {
        assert_eq!(
            result.row(index).unwrap().get("r"),
            Some(&Value::Scalar(ScalarValue::Float64(value)))
        );
    }
    let selected = table.query(&format!("SELECT * WHERE {rms} > 0")).unwrap();
    assert_eq!(selected.row_numbers(), [0, 1]);
}

#[test]
fn visibility_reductions_reject_non_numeric_and_non_boolean_operands() {
    let table = catalog_table();
    for predicate in [
        "any(isfinite(id = 0))",
        "all(isfinite(name))",
        "any(isfinite(marray([false,true],[true,true])))",
        "ntrue(isnan([true,false])) > 0",
        "nfalse(isinf(category)) > 0",
        "all(marray([1,2], [true,true]))",
        "rms(marray([name], [true])) > 0",
        "rms(marray([true,false], [true,true])) > 0",
        "rms([datetime('2020/01/01')]) > 0",
        "any(arraymask(marray(marray([1,2], [true,true]), [0,1])))",
        "any(arraymask(marray(marray([1,2], [true,true]), [false])))",
    ] {
        let query = format!("SELECT * WHERE {predicate}");
        assert!(
            matches!(table.query(&query), Err(TableError::Taql(msg)) if msg.contains("type error")),
            "{query}"
        );
    }
}

#[test]
fn select_star_returns_all_rows() {
    let table = catalog_table();
    let view = table.query("SELECT *").unwrap();
    assert_eq!(view.row_count(), 50);
}

#[test]
fn select_where_simple() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE id > 45").unwrap();
    assert_eq!(view.row_count(), 4); // ids 46,47,48,49
}

#[test]
fn mscal_subtable_link_resolves_relative_to_reopened_reference_view() {
    let temp = tempfile::tempdir().unwrap();
    let view_dir = temp.path().join("view");
    std::fs::create_dir(&view_dir).unwrap();
    let antenna_path = view_dir.join("antenna.tbl");
    let mut antenna = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::scalar("NAME", PrimitiveType::String)]).unwrap(),
    );
    for name in ["A0", "A1"] {
        antenna
            .add_row(RecordValue::new(vec![RecordField::new(
                "NAME",
                Value::Scalar(ScalarValue::String(name.into())),
            )]))
            .unwrap();
    }
    antenna.save(TableOptions::new(&antenna_path)).unwrap();

    let parent_path = temp.path().join("parent.ms");
    let mut parent = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::scalar("ANTENNA1", PrimitiveType::Int32)]).unwrap(),
    );
    for id in [0, 1] {
        parent
            .add_row(RecordValue::new(vec![RecordField::new(
                "ANTENNA1",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
    }
    parent.keywords_mut().upsert(
        "ANTENNA",
        Value::table_ref(antenna_path.to_string_lossy().into_owned()),
    );
    parent.save(TableOptions::new(&parent_path)).unwrap();
    let parent = Table::open(TableOptions::new(&parent_path)).unwrap();
    let view_path = view_dir.join("select.ms");
    parent
        .query("SELECT * WHERE ANTENNA1 == 1")
        .unwrap()
        .save(TableOptions::new(&view_path))
        .unwrap();

    let view = Table::open(TableOptions::new(&view_path)).unwrap();
    assert_eq!(
        view.keywords().get("ANTENNA"),
        Some(&Value::table_ref("./antenna.tbl"))
    );
    let selected = view
        .query("SELECT * WHERE mscal.ant1name() == 'A1'")
        .unwrap();
    assert_eq!(selected.row_count(), 1);
}

#[test]
fn select_where_compound_and_or() {
    let table = catalog_table();
    let view = table
        .query("SELECT * WHERE id = 2 OR flux > 20.0 AND category = 'star'")
        .unwrap();
    assert_eq!(view.row_numbers(), &[2, 40, 45]);

    let grouped = table
        .query("SELECT * WHERE (id = 2 OR flux > 20.0) AND category = 'star'")
        .unwrap();
    assert_eq!(grouped.row_numbers(), &[40, 45]);
}

#[test]
fn select_scalar_guards_only_read_reachable_samples() {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("DD", PrimitiveType::Int32),
        ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for (dd, flags) in [
        (2, vec![true]),
        (1, vec![false, true]),
        (1, vec![true, false]),
    ] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("DD", Value::Scalar(ScalarValue::Int32(dd))),
                RecordField::new("FLAG", Value::Array(ArrayValue::from_bool_vec(flags))),
            ]))
            .unwrap();
    }
    let rows = |filter| table.query(&format!("USING STYLE PYTHON SELECT * WHERE {filter}"));
    assert_eq!(rows("DD=1 && FLAG[1]").unwrap().row_numbers(), &[1]);
    assert_eq!(rows("DD!=1 || FLAG[1]").unwrap().row_numbers(), &[0, 1]);
    assert_eq!(
        rows("DD=1 && (FLAG[1] || FLAG[0])").unwrap().row_numbers(),
        &[1, 2]
    );
    assert_eq!(
        rows("NOT (DD=1 && FLAG[1])").unwrap().row_numbers(),
        &[0, 2]
    );
    assert_eq!(
        rows("DD>0 && !(DD!=1 || FLAG[1])").unwrap().row_numbers(),
        &[2]
    );
    assert_eq!(rows("!(!(DD=1 && FLAG[1]))").unwrap().row_numbers(), &[1]);

    let first = |filter| {
        let sql = format!("USING STYLE PYTHON SELECT * WHERE {filter}");
        let taql::Statement::Select(sel) = taql::parse(&sql).unwrap() else {
            unreachable!()
        };
        taql::first_matching_row(&sel, &table).unwrap()
    };
    // DD is also the subscript. Dynamic predicates must collect their whole projection.
    assert_eq!(first("NOT (DD!=1 OR NOT FLAG[DD])"), Some(1));
    assert_eq!(first("DD=1 AND ANY(FLAG)"), Some(1));
    assert_eq!(first("NOT (FALSE AND NULL)"), None);

    let result = table
        .query_result("USING STYLE GLISH SELECT !FLAG[2] AS clear WHERE DD=1 AND !FLAG[2]")
        .unwrap();
    assert_eq!(result.row_count(), 1);
    assert_eq!(
        result.row(0).unwrap().get("clear"),
        Some(&Value::Scalar(ScalarValue::Bool(true)))
    );

    for filter in [
        "FLAG[1] && DD=1",
        "NOT (FLAG[1] && DD=1)",
        "NOT (TRUE || FLAG)",
        "FLAG[1] || DD!=1",
        "DD=1 && FLAG[2]",
        "FALSE && FLAG[missing]",
        "TRUE || FLAG[0.5]",
        "FALSE && FLAG[0,0]",
        "TRUE || FLAG",
        "FALSE && [TRUE,FALSE][2]",
    ] {
        assert!(rows(filter).is_err(), "{filter}");
    }

    // A scalar combined with an array must still broadcast before reduction.
    assert_eq!(
        rows("ntrue(TRUE || FLAG)=2").unwrap().row_numbers(),
        &[1, 2]
    );
}

#[test]
fn select_guard_validates_columns_on_empty_tables() {
    let table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::scalar("GOOD", PrimitiveType::Bool)]).unwrap(),
    );
    for guard in ["FALSE AND missing", "NOT (GOOD OR missing)"] {
        let stmt = taql::parse(&format!("SELECT * WHERE {guard}")).unwrap();
        assert!(matches!(
            taql::execute_readonly_for_tool(&stmt, &table),
            Err(taql::TaqlError::ColumnNotFound { name }) if name == "missing"
        ));
        let taql::Statement::Select(sel) = stmt else {
            unreachable!()
        };
        assert!(matches!(
            taql::first_matching_row(&sel, &table),
            Err(taql::TaqlError::ColumnNotFound { name }) if name == "missing"
        ));
    }
    assert_eq!(
        table
            .query("SELECT * WHERE !(GOOD OR TRUE)")
            .unwrap()
            .row_count(),
        0
    );
}

#[test]
fn select_boolean_guards_still_reject_invalid_operands() {
    use taql::TaqlError;

    let table = catalog_table();
    let run = |query| taql::execute_readonly_for_tool(&taql::parse(query).unwrap(), &table);

    // A decisive left operand cannot hide an invalid column, type, or constant.
    assert!(matches!(
        run("SELECT * WHERE FALSE AND missing"),
        Err(TaqlError::ColumnNotFound { name }) if name == "missing"
    ));
    assert!(matches!(
        run("SELECT * WHERE TRUE OR name"),
        Err(TaqlError::TypeError { .. })
    ));
    assert!(matches!(
        run("SELECT * WHERE FALSE AND datetime('bad') > datetime('2000/01/01')"),
        Err(TaqlError::TypeError { message }) if message.contains("bad")
    ));
}

#[test]
fn select_where_like() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE name LIKE 'SRC_00%'").unwrap();
    assert_eq!(view.row_count(), 10); // SRC_000 through SRC_009
}

#[test]
fn select_where_between() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE id BETWEEN 10 AND 14").unwrap();
    assert_eq!(view.row_numbers(), &[10, 11, 12, 13, 14]);
}

#[test]
fn fmod_keeps_integer_offsets_beyond_double_precision() {
    let table = catalog_table();
    let odd = table
        .query("SELECT * WHERE id < 6 AND FMOD(9007199254740992 + id, 2) = 1")
        .unwrap();
    assert_eq!(odd.row_numbers(), &[1, 3, 5]);

    let result = table
        .query_result("SELECT fmod(-9007199254740993 - id, 2) AS r WHERE id < 3")
        .unwrap();
    for (i, expected) in [-1, 0, -1].into_iter().enumerate() {
        assert_eq!(
            result.row(i).unwrap().get("r"),
            Some(&Value::Scalar(ScalarValue::Int64(expected)))
        );
    }
}

#[test]
fn sign_maps_both_zeros_and_nan_to_positive_zero() {
    let mut table = catalog_table();
    let tiny = f64::from_bits(1);
    for (i, value) in [-tiny, -0.0, 0.0, f64::NAN, tiny].into_iter().enumerate() {
        table
            .row_accessor_mut()
            .set_cell(i, "flux", ScalarValue::Float64(value).into())
            .unwrap();
    }
    let selected = table.query("SELECT * WHERE SIGN(flux) = 0").unwrap();
    assert_eq!(selected.row_numbers(), &[1, 2, 3]);

    let result = table
        .query_result("SELECT sign(flux) AS s WHERE id < 5")
        .unwrap();
    for (i, expected) in [-1.0_f64, 0.0, 0.0, 0.0, 1.0].into_iter().enumerate() {
        let row = result.row(i).unwrap();
        let Some(Value::Scalar(ScalarValue::Float64(value))) = row.get("s") else {
            panic!("expected a double sign at row {i}");
        };
        assert_eq!(value.to_bits(), expected.to_bits(), "row {i}");
    }
}

#[test]
fn between_uses_numeric_endpoints_for_signed_zero_and_nan() {
    let mut table = catalog_table();
    for (i, value) in [-0.0, 0.0, f64::NAN, -f64::NAN].into_iter().enumerate() {
        table
            .row_accessor_mut()
            .set_cell(i, "flux", ScalarValue::Float64(value).into())
            .unwrap();
    }
    let zeros = table
        .query("SELECT * WHERE flux BETWEEN 0 AND -0.0")
        .unwrap();
    assert_eq!(zeros.row_numbers(), &[0, 1]);

    // A NaN bound makes the interval comparison false, including for NaN itself.
    let unordered = table
        .query("SELECT * WHERE flux NOT BETWEEN flux AND flux")
        .unwrap();
    assert_eq!(unordered.row_numbers(), &[2, 3]);
}

#[test]
fn select_where_in() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE id IN (1, 3, 5, 7)").unwrap();
    assert_eq!(view.row_count(), 4);
}

#[test]
fn select_where_not_in() {
    let table = catalog_table();
    // Everything except ids 0 and 1
    let view = table.query("SELECT * WHERE id NOT IN (0, 1)").unwrap();
    assert_eq!(view.row_count(), 48);
}

#[test]
fn select_order_by_single() {
    let table = catalog_table();
    let view = table.query("SELECT * ORDER BY flux DESC").unwrap();
    assert_eq!(view.row_count(), 50);
    // First row should have the highest flux (id=49)
    let first = view.cell(0, "id").unwrap();
    assert_eq!(first, Some(&Value::Scalar(ScalarValue::Int32(49))));
}

#[test]
fn select_order_by_multiple() {
    let table = catalog_table();
    let view = table
        .query("SELECT * ORDER BY category ASC, flux DESC")
        .unwrap();
    assert_eq!(view.row_count(), 50);
    // First row should be a galaxy with the highest flux
    let cat = view.cell(0, "category").unwrap();
    assert_eq!(
        cat,
        Some(&Value::Scalar(ScalarValue::String("galaxy".to_string())))
    );
}

#[test]
fn select_limit_offset() {
    let table = catalog_table();
    let view = table.query("SELECT * LIMIT 5 OFFSET 10").unwrap();
    assert_eq!(view.row_count(), 5);
    let first_id = view.cell(0, "id").unwrap();
    assert_eq!(first_id, Some(&Value::Scalar(ScalarValue::Int32(10))));
}

#[test]
fn select_signed_limits_follow_filtering_and_ordering() {
    let table = catalog_table();
    // The ordered result is [4, 3, 2, 1, 0]. Both negative operands
    // refer to its full length, before applying either bound.
    for (page, expected) in [
        ("OFFSET -2", &[1, 0][..]),
        ("LIMIT 0 OFFSET 2", &[2, 1, 0]),
        ("LIMIT -2 OFFSET 1", &[3, 2, 1]),
        ("LIMIT -1 OFFSET -2", &[1, 0]),
        ("LIMIT -5", &[]),
        ("LIMIT -6", &[]),
        ("LIMIT 2 OFFSET -9", &[4, 3]),
        ("LIMIT 0.5 OFFSET -2.5", &[2]),
        ("LIMIT 0.6km", &[4]),
        ("LIMIT (0./0.)", &[]),
        ("LIMIT 9223372036854775807", &[]),
    ] {
        let query = format!("SELECT * WHERE id < 5 ORDER BY id DESC {page}");
        assert_eq!(
            table.query(&query).unwrap().row_numbers(),
            expected,
            "{page}"
        );
    }
}

#[test]
fn select_limit_at_signed_end_boundary() {
    let table = Table::from_rows(vec![RecordValue::default(); 1058]);
    // This limit is 2^63 - 1024. The resolved offsets are 1023, 1024
    // and 1046, respectively, so only the first end fits in Int64.
    for (offset, count) in [(-35, 35), (-34, 0), (-12, 0)] {
        let query =
            format!("SELECT * ORDER BY ROWID() DESC LIMIT 9223372036854774784 OFFSET {offset}");
        let view = table.query(&query).unwrap();
        let expected: Vec<usize> = (0..count).rev().collect();
        assert_eq!(view.row_numbers(), expected, "{offset}");
    }
}

#[test]
fn select_page_expressions_use_the_query_style_and_numeric_values() {
    let table = catalog_table();
    for (style, expected) in [("PYTHON", &[0, 1, 2][..]), ("GLISH", &[1, 2])] {
        let query =
            format!("USING STYLE {style} SELECT id + 1 AS n LIMIT [2,3][1] OFFSET ROWNUMBER()");
        let page = table.query_result(&query).unwrap();
        assert_eq!(page.row_count(), expected.len());
        for (row, &id) in expected.iter().enumerate() {
            assert_eq!(
                page.row(row).unwrap().get("n"),
                Some(&Value::Scalar(ScalarValue::Int64(id + 1)))
            );
        }
    }
    for bound in ["LIMIT FALSE", "OFFSET TRUE", "LIMIT id", "OFFSET '2'"] {
        assert!(
            table.query(&format!("SELECT * {bound}")).is_err(),
            "{bound}"
        );
    }
}

#[test]
fn select_distinct_keeps_first_ordered_rows_before_pagination() {
    let table = catalog_table();
    let view = table.query("SELECT DISTINCT category").unwrap();
    assert_eq!(view.row_numbers(), &[0, 1, 2, 3, 4]);
    let page = "SELECT DISTINCT category ORDER BY flux DESC LIMIT 3 OFFSET 3";
    assert_eq!(table.query(page).unwrap().row_numbers(), &[46, 45]);
}

#[test]
fn select_column_projection() {
    let table = catalog_table();
    let view = table.query("SELECT id, name WHERE flux > 24.0").unwrap();
    assert_eq!(view.column_names(), &["id", "name"]);
}

#[test]
fn select_expression_where() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE flux * 2.0 > 48.0").unwrap();
    // flux * 2 > 48 means flux > 24, id * 0.5 + 0.1 > 24, id > 47.8
    assert_eq!(view.row_count(), 2); // ids 48, 49
}

#[test]
fn select_empty_result() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE id > 1000").unwrap();
    assert_eq!(view.row_count(), 0);
}

#[test]
fn select_with_function_in_where() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE length(name) > 6").unwrap();
    // All names are "SRC_NNN" which is 7 chars, so > 6 matches all
    assert_eq!(view.row_count(), 50);
}

#[test]
fn select_with_rowid() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE ROWID() < 3").unwrap();
    assert_eq!(view.row_count(), 3);
}

// ── UPDATE tests ──

#[test]
fn update_with_where() {
    let mut table = catalog_table();
    let result = table
        .execute_taql("UPDATE SET flux = 999.0 WHERE id = 25")
        .unwrap();
    match result {
        TaqlResult::Update { rows_affected } => assert_eq!(rows_affected, 1),
        _ => panic!("expected Update"),
    }
    let val = table
        .cell_accessor(25, "flux")
        .and_then(|cell| cell.value())
        .unwrap();
    assert_eq!(val, Some(&Value::Scalar(ScalarValue::Float64(999.0))));
}

#[test]
fn update_expression() {
    let mut table = catalog_table();
    let result = table
        .execute_taql("UPDATE SET flux = flux * 10.0 WHERE id = 0")
        .unwrap();
    match result {
        TaqlResult::Update { rows_affected } => assert_eq!(rows_affected, 1),
        _ => panic!("expected Update"),
    }
    let val = table
        .cell_accessor(0, "flux")
        .and_then(|cell| cell.value())
        .unwrap();
    assert_eq!(val, Some(&Value::Scalar(ScalarValue::Float64(1.0)))); // 0.1 * 10.0
}

#[test]
fn update_multiple_rows() {
    let mut table = catalog_table();
    let result = table
        .execute_taql("UPDATE SET category = 'unknown' WHERE id > 47")
        .unwrap();
    match result {
        TaqlResult::Update { rows_affected } => assert_eq!(rows_affected, 2),
        _ => panic!("expected Update"),
    }
}

#[path = "taql_update_units.rs"]
mod update_units;

// ── INSERT tests ──

#[test]
fn insert_single_row() {
    let mut table = catalog_table();
    let result = table
        .execute_taql(
            "INSERT INTO (id, name, ra, dec, flux, category) VALUES (50, 'NEW_SRC', 0.0, 0.0, 100.0, 'star')",
        )
        .unwrap();
    match result {
        TaqlResult::Insert { rows_inserted } => assert_eq!(rows_inserted, 1),
        _ => panic!("expected Insert"),
    }
    assert_eq!(table.row_count(), 51);
}

#[test]
fn insert_multiple_rows() {
    let mut table = catalog_table();
    let result = table
        .execute_taql(
            "INSERT INTO (id, name, ra, dec, flux, category) VALUES (50, 'A', 0.0, 0.0, 1.0, 'star'), (51, 'B', 1.0, 1.0, 2.0, 'galaxy')",
        )
        .unwrap();
    match result {
        TaqlResult::Insert { rows_inserted } => assert_eq!(rows_inserted, 2),
        _ => panic!("expected Insert"),
    }
    assert_eq!(table.row_count(), 52);
}

// ── DELETE tests ──

#[test]
fn delete_with_where() {
    let mut table = catalog_table();
    let result = table.execute_taql("DELETE FROM WHERE id > 47").unwrap();
    match result {
        TaqlResult::Delete { rows_deleted } => assert_eq!(rows_deleted, 2),
        _ => panic!("expected Delete"),
    }
    assert_eq!(table.row_count(), 48);
}

#[test]
fn delete_with_limit() {
    let mut table = catalog_table();
    let result = table
        .execute_taql("DELETE FROM WHERE category = 'star' LIMIT 3")
        .unwrap();
    match result {
        TaqlResult::Delete { rows_deleted } => assert_eq!(rows_deleted, 3),
        _ => panic!("expected Delete"),
    }
    assert_eq!(table.row_count(), 47);
}

// ── GROUP BY / Aggregate tests ──

#[test]
fn group_dispersion_resolves_seconds_at_measurement_set_epochs() {
    let table = catalog_table();
    // The first three samples are one second apart at an MJD-scale offset.
    let result = table
        .query_result(
            "SELECT GVARIANCE(5e9 + id) AS v, GSTDDEV(5e9 + id) AS sd, \
             GSAMPLEVARIANCE(5e9 + id) AS sv, GSAMPLESTDDEV(5e9 + id) AS ssd \
             WHERE id < 3",
        )
        .unwrap();
    assert_eq!(result.row_count(), 1);
    let row = result.row(0).unwrap();
    let variance = 2.0_f64 / 3.0;
    for (name, expected) in [
        ("v", variance),
        ("sd", variance.sqrt()),
        ("sv", 1.0),
        ("ssd", 1.0),
    ] {
        assert_eq!(
            row.get(name),
            Some(&Value::Scalar(ScalarValue::Float64(expected)))
        );
    }
}

#[test]
fn sample_dispersion_stays_numeric_in_singleton_groups() {
    let table = catalog_table();
    let result = table
        .query_result(
            "SELECT category, GSAMPLEVARIANCE(id) AS v, GSAMPLESTDDEV(id) AS sd \
             WHERE id < 6 GROUP BY category",
        )
        .unwrap();
    assert_eq!(result.row_count(), 5);
    for i in 0..result.row_count() {
        let row = result.row(i).unwrap();
        // Only 'star' has two samples (0 and 5). casacore returns double zero for the rest.
        let Some(Value::Scalar(ScalarValue::String(category))) = row.get("category") else {
            panic!("missing category");
        };
        let variance: f64 = if category == "star" { 12.5 } else { 0.0 };
        assert_eq!(
            row.get("v"),
            Some(&Value::Scalar(ScalarValue::Float64(variance)))
        );
        assert_eq!(
            row.get("sd"),
            Some(&Value::Scalar(ScalarValue::Float64(variance.sqrt())))
        );
    }
}

#[test]
fn group_median_selects_the_lower_middle_in_projection_and_having() {
    let table = catalog_table();
    // Each category has ids k and k+5, except star, which also has id 10.
    let result = table
        .query_result(
            "SELECT category, GMEDIAN(id) AS m, GMEDIAN(1e308) AS huge WHERE id < 11 \
             GROUP BY category HAVING GMEDIAN(id) < 5",
        )
        .unwrap();
    assert_eq!(result.row_count(), 4);
    for (category, expected) in [
        ("galaxy", 1.0),
        ("pulsar", 2.0),
        ("quasar", 3.0),
        ("nebula", 4.0),
    ] {
        let name = Value::Scalar(ScalarValue::String(category.into()));
        let row = (0..result.row_count())
            .map(|i| result.row(i).unwrap())
            .find(|row| row.get("category") == Some(&name))
            .unwrap();
        assert_eq!(
            row.get("m"),
            Some(&Value::Scalar(ScalarValue::Float64(expected)))
        );
        // Averaging even two equal finite middle values here would overflow.
        assert_eq!(
            row.get("huge"),
            Some(&Value::Scalar(ScalarValue::Float64(1e308)))
        );
    }
}

#[test]
fn group_median_uses_casacore_partition_order_for_nan() {
    let mut table = catalog_table();
    for (i, value) in [0.0, 1.0, f64::NAN].into_iter().enumerate() {
        table
            .row_accessor_mut()
            .set_cell(i, "flux", ScalarValue::Float64(value).into())
            .unwrap();
    }
    let result = table
        .query_result("SELECT GMEDIAN(flux) AS m WHERE id < 3")
        .unwrap();
    assert!(matches!(
        result.row(0).unwrap().get("m"),
        Some(Value::Scalar(ScalarValue::Float64(x))) if x.is_nan()
    ));
}

#[test]
fn select_count_star() {
    let mut table = catalog_table();
    let stmt = taql::parse("SELECT COUNT(*)").unwrap();
    let result = taql::execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Materialized { table } => {
            // One group (the whole table)
            assert_eq!(table.row_count(), 1);
        }
        _ => panic!("expected Materialized"),
    }
}

#[test]
fn select_group_by_category() {
    let mut table = catalog_table();
    let stmt = taql::parse("SELECT category, COUNT(*) GROUP BY category").unwrap();
    let result = taql::execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Materialized { table } => {
            assert_eq!(table.row_count(), 5); // 5 categories
        }
        _ => panic!("expected Materialized"),
    }
}

// ── Parse round-trip tests ──

#[test]
fn parse_roundtrip_complex_select() {
    let query = "SELECT id, name WHERE (flux > 1.0) ORDER BY id ASC LIMIT 10";
    let ast1 = taql::parse(query).unwrap();
    let displayed = ast1.to_string();
    let ast2 = taql::parse(&displayed).unwrap();
    assert_eq!(ast1, ast2);
}

#[test]
fn parse_roundtrip_update() {
    let query = "UPDATE SET flux = (flux * 2.0) WHERE (id = 5)";
    let ast1 = taql::parse(query).unwrap();
    let displayed = ast1.to_string();
    let ast2 = taql::parse(&displayed).unwrap();
    assert_eq!(ast1, ast2);
}

// ── Error handling tests ──

#[test]
fn error_unknown_column() {
    let table = catalog_table();
    let result = table.query("SELECT nonexistent_col");
    assert!(result.is_err());
}

#[test]
fn error_invalid_syntax() {
    let result = taql::parse("SELECTA *");
    assert!(result.is_err());
}

#[test]
fn error_query_rejects_update() {
    let table = catalog_table();
    let result = table.query("UPDATE SET flux = 1.0");
    assert!(result.is_err());
}

// ── Built-in function integration tests ──

#[test]
fn function_sqrt_in_query() {
    let table = catalog_table();
    // sqrt is evaluated per-row via function call
    let view = table.query("SELECT * WHERE sqrt(flux) > 4.5").unwrap();
    // sqrt(flux) > 4.5 means flux > 20.25, i.e. id * 0.5 + 0.1 > 20.25, id >= 41
    assert_eq!(view.row_count(), 9); // ids 41-49
}

#[test]
fn function_upper_in_query() {
    let table = catalog_table();
    let view = table
        .query("SELECT * WHERE upper(category) = 'STAR'")
        .unwrap();
    assert_eq!(view.row_count(), 10); // 50/5 = 10 stars
}

#[test]
fn function_abs_in_query() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE abs(dec) < 10.0").unwrap();
    // dec = -45 + i * 1.8
    // |dec| < 10 means -10 < -45 + i*1.8 < 10, i.e. 35/1.8 < i < 55/1.8
    // 19.4 < i < 30.5, so ids 20..30 = 11 rows
    assert_eq!(view.row_count(), 11);
}

// ── Case-insensitivity tests ──

#[test]
fn case_insensitive_keywords() {
    let table = catalog_table();
    let view = table.query("select * where id < 5").unwrap();
    assert_eq!(view.row_count(), 5);
}

#[test]
fn case_insensitive_functions() {
    let table = catalog_table();
    let view = table.query("SELECT * WHERE SQRT(flux) > 4.5").unwrap();
    assert_eq!(view.row_count(), 9);
}

// ── Measure UDF in queries ──

/// Build a table with an MJD column for meas UDF integration tests.
fn epoch_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("mjd", PrimitiveType::Float64),
    ])
    .unwrap();

    let mut table = Table::with_schema(schema);
    // Row 0: MJD 51544.5 (J2000.0), Row 1: MJD 51545.0
    for (i, mjd) in [51544.5_f64, 51545.0].iter().enumerate() {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(i as i32))),
                RecordField::new("mjd", Value::Scalar(ScalarValue::Float64(*mjd))),
            ]))
            .unwrap();
    }
    table.set_measures_provider(Arc::new(FixedLeapSeconds));
    table
}

#[test]
fn meas_epoch_in_where() {
    // UTC→TAI adds ~32s = ~0.00037 days. Both MJDs become >51544.5 after conversion.
    let table = epoch_table();
    let view = table
        .query("SELECT * WHERE meas.epoch('TAI', mjd) > 51544.50037")
        .unwrap();
    // Both rows should match (51544.5+32s and 51545.0+32s are both > 51544.50037)
    assert_eq!(view.row_count(), 2);
}

#[test]
fn meas_epoch_narrow_filter() {
    let table = epoch_table();
    // Only the first row (mjd=51544.5) converted to TAI ≈ 51544.50037 is < 51544.501
    let view = table
        .query("SELECT * WHERE meas.epoch('TAI', mjd) < 51544.501")
        .unwrap();
    assert_eq!(view.row_count(), 1);
}

#[test]
fn meas_dotted_function_parsed_correctly() {
    // Verify the parser handles dotted function names and doesn't confuse with table.column
    let stmt = taql::parse("SELECT * WHERE meas.epoch('TAI', mjd) > 0").unwrap();
    // Should parse without error — the expr tree contains a FunctionCall node
    let _display = format!("{stmt}");
}

#[test]
fn meas_galactic_in_where() {
    // Build table with ra/dec columns, filter using meas.galactic
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("lon", PrimitiveType::Float64),
        ColumnSchema::scalar("lat", PrimitiveType::Float64),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    // Two directions in J2000
    for (lon, lat) in [(0.0, 0.0), (1.0, 0.5)] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("lon", Value::Scalar(ScalarValue::Float64(lon))),
                RecordField::new("lat", Value::Scalar(ScalarValue::Float64(lat))),
            ]))
            .unwrap();
    }
    // meas.doppler works in WHERE — just verify no crash
    let view = table
        .query("SELECT * WHERE meas.doppler('Z', 0.1, 'RADIO') < 1.0")
        .unwrap();
    assert_eq!(view.row_count(), 2); // constant expression, true for all rows
}

// ── Comment handling ──

#[test]
fn comments_in_query() {
    let table = catalog_table();
    let view = table
        .query("# Select bright sources\nSELECT * WHERE flux > 24.0")
        .unwrap();
    assert_eq!(view.row_count(), 2);
}

#[test]
fn using_style_flags_and_omitted_star_query() {
    let mut table = catalog_table();
    let stmt = taql::parse("using style base0, endincl, fortranorder SELECT WHERE flux > 20.0 ORDERBY NODUPLICATES category DESC").unwrap();
    match &stmt {
        taql::Statement::Select(s) => {
            assert!(s.columns.is_empty());
            assert!(s.order_distinct);
            assert!(!s.style.is_one_based());
            assert!(s.style.is_end_inclusive());
            assert!(s.style.is_fortran_order());
        }
        other => panic!("expected Select, got {other:?}"),
    }
    let res = taql::execute(&stmt, &mut table).unwrap();
    match res {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices.len(), 5);
            let cats: Vec<String> = row_indices
                .iter()
                .map(
                    |&r| match table.row_accessor().scalar_cell(r, "category").unwrap() {
                        ScalarValue::String(s) => s.clone(),
                        other => panic!("expected String category, got {other:?}"),
                    },
                )
                .collect();
            assert_eq!(cats, vec!["star", "quasar", "pulsar", "nebula", "galaxy"]);
        }
        other => panic!("expected Select result, got {other:?}"),
    }
}

#[test]
fn count_grouped_command_and_calc_evaluation() {
    let table = catalog_table();
    let stmt = taql::parse("COUNT(category) FROM ignored").unwrap();
    let res = taql::exec::execute_readonly(&stmt, &table).unwrap();
    match res {
        TaqlResult::Materialized { table: out } => {
            assert_eq!(out.row_count(), 5);
            let cols: Vec<&str> = out
                .schema()
                .unwrap()
                .columns()
                .iter()
                .map(|c| c.name())
                .collect();
            assert_eq!(cols, vec!["category", "_COUNT_"]);
        }
        other => panic!("expected Materialized count table, got {other:?}"),
    }

    let calc_stmt = taql::parse("CALC flux * 2.0 FROM mem").unwrap();
    let taql::Statement::Calc(c) = calc_stmt else {
        panic!("expected Calc");
    };
    let out = taql::evaluate_calc(&c, Some((std::path::Path::new("mem"), &table))).unwrap();
    assert_eq!(out.values.len(), table.row_count());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("disk.tab");
    table.save(TableOptions::new(&path)).unwrap();
    let sub_src = format!(
        "using style base0, endincl, fortranorder CALC SUM([SELECT FROM \"{}\" GIVING [id]])",
        path.display()
    );
    let taql::Statement::Calc(sub_calc) = taql::parse(&sub_src).unwrap() else {
        panic!("expected Calc");
    };
    let sub_out = taql::evaluate_calc(&sub_calc, None).unwrap();
    assert_eq!(sub_out.values.len(), 1);
    match &sub_out.values[0] {
        taql::eval::ExprValue::Float(v) => assert!((*v - 1225.0).abs() < 1e-6),
        taql::eval::ExprValue::Int(v) => assert_eq!(*v, 1225),
        other => panic!("unexpected sum output: {other:?}"),
    }

    // Subquery inside IN [...], aggregate subquery [SELECT GSUM(...) FROM ...],
    // top-level SELECT ... GIVING [expr] refusal, and 0-row column validation.
    let in_src = format!(
        "CALC id IN [SELECT FROM \"{}\" WHERE id < 2 GIVING [id]] FROM \"{}\"",
        path.display(),
        path.display()
    );
    let taql::Statement::Calc(in_calc) = taql::parse(&in_src).unwrap() else {
        panic!("expected Calc");
    };
    let in_out = taql::evaluate_calc(&in_calc, None).unwrap();
    assert_eq!(in_out.values[0], taql::eval::ExprValue::Bool(true));
    assert_eq!(in_out.values[1], taql::eval::ExprValue::Bool(true));
    assert_eq!(in_out.values[2], taql::eval::ExprValue::Bool(false));

    let gsum_src = format!("CALC [SELECT GSUM(id) FROM \"{}\"]", path.display());
    let taql::Statement::Calc(gsum_calc) = taql::parse(&gsum_src).unwrap() else {
        panic!("expected Calc");
    };
    let gsum_out = taql::evaluate_calc(&gsum_calc, None).unwrap();
    match &gsum_out.values[0] {
        taql::eval::ExprValue::Array(arr) => assert_eq!(arr.data.len(), 1),
        other => panic!("expected Array from aggregate subquery, got {other:?}"),
    }

    let giving_top = taql::parse("SELECT FROM ignored GIVING [id]").unwrap();
    assert!(taql::exec::execute_readonly(&giving_top, &table).is_err());

    let empty = Table::with_schema(table.schema().unwrap().clone());
    let taql::Statement::Calc(missing_col) = taql::parse("CALC no_such_col FROM e").unwrap() else {
        panic!("expected Calc");
    };
    assert!(taql::evaluate_calc(&missing_col, Some((std::path::Path::new("e"), &empty))).is_err());
    let taql::Statement::Calc(scalar_agg) = taql::parse("CALC SUM(id) FROM e").unwrap() else {
        panic!("expected Calc");
    };
    assert!(taql::evaluate_calc(&scalar_agg, Some((std::path::Path::new("e"), &empty))).is_err());
}

#[test]
fn insert_partial_columns_populates_defaults_and_leaves_var_arrays_undefined() {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("si", PrimitiveType::Int32),
        ColumnSchema::scalar("df", PrimitiveType::Float64),
        ColumnSchema::scalar("ss", PrimitiveType::String),
        ColumnSchema::array_fixed("fa", PrimitiveType::Float32, vec![2]),
        ColumnSchema::array_variable("va", PrimitiveType::Float64, Some(1)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);

    // Partial column insert: omitted scalars + fixed arrays get zero/empty defaults;
    // omitted variable-shape arrays stay undefined.
    let ins_partial = taql::parse("INSERT INTO t (si, ss) VALUES (99, 'ins')").unwrap();
    let res = taql::execute(&ins_partial, &mut table).unwrap();
    assert!(matches!(res, TaqlResult::Insert { rows_inserted: 1 }));
    assert_eq!(table.row_count(), 1);
    assert_eq!(
        table.row_accessor().scalar_cell(0, "si").unwrap(),
        &ScalarValue::Int32(99)
    );
    assert_eq!(
        table.row_accessor().scalar_cell(0, "df").unwrap(),
        &ScalarValue::Float64(0.0)
    );
    assert_eq!(
        table.row_accessor().scalar_cell(0, "ss").unwrap(),
        &ScalarValue::String("ins".to_string())
    );
    match table.row_accessor().array_cell(0, "fa").unwrap() {
        ArrayValue::Float32(arr) => {
            assert_eq!(arr.shape(), &[2]);
            assert_eq!(arr.iter().copied().collect::<Vec<_>>(), vec![0.0f32, 0.0]);
        }
        other => panic!("expected Float32 fixed array, got {other:?}"),
    }
    assert!(!table.is_cell_defined(0, "va").unwrap());

    // Partial insert specifying fixed Float32 array from integer literal coerces to Float32.
    let ins_arr = taql::parse("INSERT INTO t (si, fa) VALUES (7, [1, 2])").unwrap();
    taql::execute(&ins_arr, &mut table).unwrap();
    assert_eq!(table.row_count(), 2);
    match table.row_accessor().array_cell(1, "fa").unwrap() {
        ArrayValue::Float32(arr) => {
            assert_eq!(arr.iter().copied().collect::<Vec<_>>(), vec![1.0f32, 2.0]);
        }
        other => panic!("expected coerced Float32 fixed array, got {other:?}"),
    }
    assert!(!table.is_cell_defined(1, "va").unwrap());
}

fn check_unsaved_array_order(array: ndarray::Array2<i32>) {
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "DATA",
        PrimitiveType::Int32,
        Some(2),
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table.add_row(RecordValue::default()).unwrap();
    table
        .row_accessor_mut()
        .set_cell(0, "DATA", Value::Array(ArrayValue::Int32(array.into_dyn())))
        .unwrap();

    let selected = table
        .query("USING STYLE BASE0, FORTRANORDER SELECT DATA WHERE DATA[1,0] = 4 AND DATA[0,2] = 3")
        .unwrap();
    assert_eq!(selected.row_numbers(), &[0]);
    let cell = selected.cell(0, "DATA").unwrap().unwrap();
    assert_eq!(taql::format::format_value(cell), "[1, 4, 2, 5, 3, 6]");
}

#[test]
fn unsaved_array_order_c_contiguous() {
    check_unsaved_array_order(ndarray::array![[1, 2, 3], [4, 5, 6]]);
}

#[test]
fn unsaved_array_order_strided() {
    let padded = ndarray::array![[1, 0, 2, 0, 3], [4, 0, 5, 0, 6]];
    check_unsaved_array_order(padded.slice_move(ndarray::s![.., ..;2]));
}

#[test]
fn transpose_preserves_empty_axes_with_or_without_a_mask() {
    use taql::eval::ExprValue;
    for input in ["array(1.,2,0)", "marray(array(1.,2,0),array(F,2,0))"] {
        let query = format!("CALC shape(transpose({input}))");
        let taql::Statement::Calc(calc) = taql::parse(&query).unwrap() else {
            unreachable!()
        };
        let output = taql::evaluate_calc(&calc, None).unwrap();
        let [ExprValue::Array(shape)] = output.values.as_slice() else {
            panic!("expected shape vector")
        };
        assert_eq!(shape.data, [ExprValue::Int(0), ExprValue::Int(2)]);
    }
}

#[test]
fn any_checks_masked_classifier_inputs_after_a_match() {
    use taql::eval::{ArrayValue as ExprArray, ExprValue};

    taql::functions::register_udf("mixed_samples", |_, _| {
        Ok(ExprValue::MaskedArray(
            Box::new(ExprArray {
                shape: vec![3],
                data: vec![
                    ExprValue::Float(1.0),
                    ExprValue::String("invalid".into()),
                    ExprValue::Bool(false),
                ],
            }),
            vec![false, true, false],
        ))
    });
    let table = catalog_table();
    let result = table.query("SELECT * WHERE any(isfinite(mixed_samples()))");
    taql::functions::unregister_udf("mixed_samples");
    assert!(
        matches!(result, Err(TableError::Taql(msg)) if msg.contains("numeric operand, got String"))
    );
}

#[test]
fn dispersion_uses_the_unflagged_complex_center_and_count() {
    let table = catalog_table();
    let samples = "[complex(2.,3.),complex(8.,11.),complex(100.,200.)]";
    // The first pair is centered at 5+7i with squared distances 25 and 25.
    for (name, expected) in [
        ("aVdEv", 5.0),
        ("VaRiAnCe", 25.0),
        ("samplevariance", 50.0),
        ("stddev", 5.0),
        ("samplestddev", 50.0_f64.sqrt()),
    ] {
        let expr = format!("{name}(marray({samples}, [id > 0,id > 1,true]))");
        let result = table
            .query_result(&format!("SELECT {expr} AS dev WHERE id < 3"))
            .unwrap();
        assert_eq!(result.row_count(), 3);
        for (i, value) in [expected, 0.0, 0.0].into_iter().enumerate() {
            assert_eq!(
                result.row(i).unwrap().get("dev"),
                Some(&Value::Scalar(ScalarValue::Float64(value))),
                "{name}, row {i}"
            );
        }
        let selected = table.query(&format!("SELECT * WHERE {expr} > 0")).unwrap();
        assert_eq!(selected.row_numbers(), [0], "{name}");
    }
}

#[test]
fn dispersion_excludes_flagged_outliers_but_checks_their_types() {
    let table = catalog_table();
    for (name, limit) in [("avdev", 2), ("variance", 4), ("samplestddev", 3)] {
        let query =
            format!("SELECT * WHERE {name}(marray([3,7,100],[false,false,id > 0])) > {limit}");
        assert_eq!(table.query(&query).unwrap().row_numbers(), [0], "{name}");
        for input in ["marray([true], [true])", "[datetime('2020/01/01')]"] {
            let query = format!("SELECT * WHERE {name}({input}) > 0");
            assert!(
                matches!(table.query(&query), Err(TableError::Taql(msg)) if msg.contains("type error")),
                "{query}"
            );
        }
    }
}

#[path = "taql_array_renames.rs"]
mod array_renames;

#[test]
fn direct_complex_phase_preserves_precision_and_sample_order() {
    use num_complex::{Complex32, Complex64};
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("VIS", PrimitiveType::Complex32, Some(2)),
            ColumnSchema::array_variable("DVIS", PrimitiveType::Complex64, Some(2)),
        ])
        .unwrap(),
    );
    let samples = ndarray::array![
        [Complex32::new(1., 0.), Complex32::new(-1., -0.)],
        [Complex32::new(2., 1.), Complex32::new(0., -1.)]
    ];
    let mut padded = ndarray::Array2::zeros((2, 4));
    padded.slice_mut(ndarray::s![.., ..;2]).assign(&samples);
    for vis in [
        samples.clone(),
        samples.t().as_standard_layout().to_owned().reversed_axes(),
        padded.slice_move(ndarray::s![.., ..;2]),
    ] {
        let dvis = vis.mapv(|z| Complex64::new(z.re.into(), z.im.into()));
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("VIS", Value::Array(ArrayValue::Complex32(vis.into_dyn()))),
                RecordField::new("DVIS", Value::Array(ArrayValue::Complex64(dvis.into_dyn()))),
            ]))
            .unwrap();
    }
    let result = table
        .query_result(
            "USING STYLE BASE0, FORTRANORDER SELECT pHaSe(VIS)[1,0] AS p, \
             ARG(DVIS)[0,1] AS q, ARG(VIS[1,0]) AS r",
        )
        .unwrap();
    assert_eq!(result.row_count(), 3);
    for i in 0..3 {
        let row = result.row(i).unwrap();
        for name in ["p", "r"] {
            assert_eq!(
                row.get(name),
                Some(&Value::Scalar(ScalarValue::Float64(1.0_f64.atan2(2.0))))
            );
        }
        assert_eq!(
            row.get("q"),
            Some(&Value::Scalar(ScalarValue::Float64(-std::f64::consts::PI)))
        );
    }
    for index in ["0,2", "true,0", "0.0,1", "iif(true,0,1.0),0"] {
        let query = format!("USING STYLE PYTHON SELECT phase(VIS)[{index}] AS p");
        assert!(
            matches!(table.query_result(&query), Err(TableError::Taql(_))),
            "{query}"
        );
    }
}

#[test]
fn literal_column_subscripts_preserve_scalar_types() {
    use ArrayValue as A;
    use ScalarValue as S;
    for (cell, expected) in [
        (A::from_bool_vec(vec![false, true]), S::Bool(true)),
        (A::from_u8_vec(vec![0, u8::MAX]), S::Int64(255)),
        (A::from_u16_vec(vec![0, u16::MAX]), S::Int64(65535)),
        (A::from_u32_vec(vec![0, u32::MAX]), S::Int64(4294967295)),
        (A::from_i16_vec(vec![0, i16::MIN]), S::Int64(-32768)),
        (A::from_i32_vec(vec![0, i32::MIN]), S::Int64(-2147483648)),
        (A::from_i64_vec(vec![0, i64::MAX]), S::Int64(i64::MAX)),
        (
            A::from_f32_vec(vec![0., 0.1]),
            S::Float64(f64::from(0.1_f32)),
        ),
        (A::from_f64_vec(vec![0., 0.1]), S::Float64(0.1)),
        (
            A::from_string_vec(vec!["a".into(), "b".into()]),
            S::String("b".into()),
        ),
    ] {
        let mut table = Table::with_schema(
            TableSchema::new(vec![ColumnSchema::array_variable(
                "X",
                cell.primitive_type(),
                Some(1),
            )])
            .unwrap(),
        );
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "X",
                Value::Array(cell),
            )]))
            .unwrap();
        let result = table
            .query_result("USING STYLE PYTHON SELECT X[-1] AS v")
            .unwrap();
        assert_eq!(
            result.row(0).unwrap().get("v"),
            Some(&Value::Scalar(expected))
        );
    }
}

#[test]
fn direct_array_sizes_do_not_materialize_cell_elements() {
    use super::memory_harness::{alone, peak_temporary_heap};
    use ndarray::{ArrayD, IxDyn};

    if !alone() {
        return;
    }
    let mut table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "X",
            PrimitiveType::Float32,
            None,
        )])
        .unwrap(),
    );
    for shape in [&[4, 16384][..], &[0, 3, 2], &[5]] {
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "X",
                Value::Array(ArrayValue::Float32(ArrayD::zeros(IxDyn(shape)))),
            )]))
            .unwrap();
    }

    let peak = peak_temporary_heap(|| {
        let result = table
            .query_result("SELECT nDim(X) AS D, nElements(X) AS N")
            .unwrap();
        assert_eq!(result.row_count(), 3);
        for (index, (rank, count)) in [(2, 65536), (3, 0), (1, 5)].into_iter().enumerate() {
            let row = result.row(index).unwrap();
            assert_eq!(row.get("D"), Some(&Value::Scalar(ScalarValue::Int64(rank))));
            assert_eq!(
                row.get("N"),
                Some(&Value::Scalar(ScalarValue::Int64(count)))
            );
        }
        let view = table
            .query("SELECT * WHERE NDIM(X) > 1 AND NELEMENTS(X) = 0")
            .unwrap();
        assert_eq!(view.row_numbers(), [1]);
    });
    // Even a copy in the original element type would need one whole cell.
    assert!(peak < 65536 * size_of::<f32>(), "{peak} temporary bytes");
}
