// SPDX-License-Identifier: LGPL-3.0-or-later
//! Static WHERE validation and row-dependent Boolean guard tests (#3058).

use casa_core::{
    ArrayValue as CoreArray, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};

use crate::taql::{self, Statement, TaqlError};
use crate::{ColumnSchema, Table, TableError, TableSchema};

fn schema() -> TableSchema {
    TableSchema::new(vec![
        ColumnSchema::scalar("ID", PrimitiveType::Int32),
        ColumnSchema::scalar("GOOD", PrimitiveType::Bool),
        ColumnSchema::scalar("STAMP", PrimitiveType::String),
        ColumnSchema::scalar("VAL", PrimitiveType::Float64),
        ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
        ColumnSchema::array_fixed("FIXFLAG", PrimitiveType::Bool, vec![2]),
    ])
    .unwrap()
}

type GuardRow<'a> = (i32, bool, &'a str, f64, Vec<bool>, [bool; 2]);

fn build_table(rows: &[GuardRow<'_>]) -> Table {
    let mut table = Table::with_schema(schema());
    for (id, good, stamp, val, flag, fixflag) in rows {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ID", Value::Scalar(ScalarValue::Int32(*id))),
                RecordField::new("GOOD", Value::Scalar(ScalarValue::Bool(*good))),
                RecordField::new("STAMP", Value::Scalar(ScalarValue::String((*stamp).into()))),
                RecordField::new("VAL", Value::Scalar(ScalarValue::Float64(*val))),
                RecordField::new("FLAG", Value::Array(CoreArray::from_bool_vec(flag.clone()))),
                RecordField::new(
                    "FIXFLAG",
                    Value::Array(CoreArray::from_bool_vec(fixflag.to_vec())),
                ),
            ]))
            .unwrap();
    }
    table
}

fn fixtures() -> (Table, Table, Table) {
    let mixed = [
        (
            0,
            true,
            "2000/01/01/12:00:00",
            1.0,
            vec![false, true],
            [false, true],
        ),
        (1, false, "bad", 2.0, vec![true], [true, false]),
        (
            2,
            true,
            "1999/12/31/23:59:59",
            3.0,
            vec![false, false],
            [false, false],
        ),
        (3, false, "not-a-date", 4.0, vec![false], [true, true]),
        (
            4,
            true,
            "2000-01-02T00:00:00",
            5.0,
            vec![true, false],
            [false, true],
        ),
        (5, false, "2000/99/99", 0.0, vec![true], [false, false]),
    ];
    let bad: Vec<_> = mixed.iter().filter(|r| !r.1).cloned().collect();
    (build_table(&mixed), build_table(&bad), build_table(&[]))
}

fn select_ids(table: &Table, predicate: &str) -> Result<Vec<i32>, TaqlError> {
    let sql = format!("USING STYLE PYTHON SELECT ID WHERE {predicate}");
    let stmt = taql::parse(&sql)?;
    match taql::execute_readonly_for_tool(&stmt, table)? {
        taql::TaqlResult::Select { row_indices, .. } => {
            let mut ids = Vec::with_capacity(row_indices.len());
            for row_idx in row_indices {
                match table.row_accessor().row(row_idx).unwrap().get("ID") {
                    Some(Value::Scalar(ScalarValue::Int32(id))) => ids.push(*id),
                    other => panic!("unexpected ID cell {other:?} for {predicate}"),
                }
            }
            Ok(ids)
        }
        taql::TaqlResult::Materialized { table: result } => {
            let mut ids = Vec::with_capacity(result.row_count());
            for i in 0..result.row_count() {
                match result.row(i).unwrap().get("ID") {
                    Some(Value::Scalar(ScalarValue::Int32(id))) => ids.push(*id),
                    other => panic!("unexpected ID cell {other:?} for {predicate}"),
                }
            }
            Ok(ids)
        }
        other => panic!("unexpected TaqlResult {other:?} for {predicate}"),
    }
}

fn first_match(table: &Table, predicate: &str) -> Result<Option<usize>, TaqlError> {
    let sql = format!("USING STYLE PYTHON SELECT ID WHERE {predicate}");
    let Statement::Select(sel) = taql::parse(&sql)? else {
        unreachable!()
    };
    taql::first_matching_row(&sel, table)
}

#[test]
fn datetime_parser_handles_slash_time_and_rejects_bad_times() {
    let call = |text: &str| {
        let stmt = taql::parse(&format!(
            "SELECT ID WHERE datetime('{text}') > datetime('2000/01/01')"
        ))
        .unwrap();
        let table = build_table(&[(0, true, "2000/01/01", 1.0, vec![false], [false, false])]);
        taql::execute_readonly_for_tool(&stmt, &table).map(|res| match res {
            taql::TaqlResult::Select { row_indices, .. } => row_indices.len(),
            taql::TaqlResult::Materialized { table: t } => t.row_count(),
            _ => panic!("expected select result"),
        })
    };
    assert_eq!(call("2000/01/01/12:00:00").unwrap(), 1);
    assert_eq!(call("2000-01-01T12:00:00.5").unwrap(), 1);
    assert_eq!(call("2000/01/01/99:00:00").unwrap(), 1);
    assert_eq!(call("2000/99/99").unwrap(), 1);
    assert_eq!(call("2000/01/01").unwrap(), 0);
    for bad in [
        "bad",
        "bad_fixed",
        "2000/01/01/xx:00:00",
        "2000/01/01/12:xx:00",
        "2000/01/01/12:00:NaN",
        "2000/01/01/12:00:-1",
        "2000/01/01/",
        "2000-01-01-extra",
        "2000/01/01/12:00:00:00",
    ] {
        assert!(call(bad).is_err(), "expected error for {bad}");
    }
}

#[test]
fn guarded_row_predicates_match_casa_across_mixed_bad_and_empty_tables() {
    let (mixed, bad, empty) = fixtures();
    let cases: &[(&str, &[i32], &[i32])] = &[
        (
            "GOOD AND datetime(STAMP) > datetime('2000/01/01')",
            &[0, 4],
            &[],
        ),
        (
            "(NOT GOOD) OR datetime(STAMP) > datetime('2000/01/01')",
            &[0, 1, 3, 4, 5],
            &[1, 3, 5],
        ),
        (
            "NOT (GOOD AND datetime(STAMP) > datetime('2000/01/01'))",
            &[1, 2, 3, 5],
            &[1, 3, 5],
        ),
        (
            "NOT ((NOT GOOD) OR datetime(STAMP) > datetime('2000/01/01'))",
            &[2],
            &[],
        ),
        (
            "(GOOD AND datetime(STAMP) > datetime('2000/01/01')) = TRUE",
            &[0, 4],
            &[],
        ),
        (
            "TRUE = (GOOD AND datetime(STAMP) > datetime('2000/01/01'))",
            &[0, 4],
            &[],
        ),
        ("(GOOD AND FLAG[1]) = TRUE", &[0], &[]),
        ("IIF(GOOD AND FLAG[1], 1, 0) = 1", &[0], &[]),
        (
            "GOOD AND ctod(STAMP) > datetime('2000/01/01')",
            &[0, 4],
            &[],
        ),
        ("GOOD AND year(datetime(STAMP)) >= 2000", &[0, 4], &[]),
        ("GOOD AND mjd(datetime(STAMP)) > 51544", &[0, 4], &[]),
        ("GOOD AND upper(STAMP) == '2000/01/01/12:00:00'", &[0], &[]),
        (
            "GOOD AND datetime(upper(STAMP)) > datetime('2000/01/01')",
            &[0, 4],
            &[],
        ),
        (
            "GOOD AND datetime(STAMP) = datetime('2000/01/01/12:00:00')",
            &[0],
            &[],
        ),
        (
            "GOOD AND (FLAG[1] AND datetime(STAMP) > datetime('2000/01/01'))",
            &[0],
            &[],
        ),
        ("GOOD AND FLAG[0 + 1]", &[0], &[]),
        ("GOOD AND FIXFLAG[1]", &[0, 4], &[]),
        ("GOOD AND any(FLAG)", &[0, 4], &[]),
        ("GOOD AND all(FLAG)", &[], &[]),
        ("GOOD AND ntrue(FLAG) > 0", &[0, 4], &[]),
        ("GOOD AND (ntrue(FLAG) > 0) AND (FLAG[1])", &[0], &[]),
        ("GOOD AND (ntrue(TRUE || FLAG) = 2)", &[0, 2, 4], &[]),
        ("GOOD AND (1.0 / VAL > 0.2)", &[0, 2], &[]),
        (
            "(VAL != 0) AND (int(10 / VAL) % int(VAL) = 0)",
            &[0, 2],
            &[],
        ),
        ("(VAL != 0) AND (10 % int(VAL) = 0)", &[0, 1, 4], &[1]),
        ("GOOD AND (substr(STAMP, 0, 4) == '2000')", &[0, 4], &[]),
        ("GOOD AND (STAMP LIKE '2000%')", &[0, 4], &[]),
        ("GOOD AND (ID IN [0, 2, 4])", &[0, 2, 4], &[]),
        ("GOOD AND (ID BETWEEN 0 AND 2)", &[0, 2], &[]),
        ("(GOOD AND (FLAG[0] OR FLAG[1]))", &[0, 4], &[]),
        ("FALSE AND any(FLAG[1:2])", &[], &[]),
        ("FALSE AND (1 % 0 = 0)", &[], &[]),
        ("FALSE AND (1 / 0 > 0)", &[], &[]),
        ("FALSE AND (sqrt(-1) > 0)", &[], &[]),
        ("FALSE AND (log(0) > 0)", &[], &[]),
        ("FALSE AND FLAG[int(STAMP)]", &[], &[]),
        (
            "FALSE AND (datetime('2000/01/01') + 1 > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        (
            "FALSE AND (datetime('2000/01/01') - datetime('1999/01/01') > 0)",
            &[],
            &[],
        ),
        (
            "FALSE AND (datetime('2000/99/99') > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        (
            "FALSE AND (datetime('2000/01/01/99:00:00') > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        ("FALSE AND (FLAG[0:2][0])", &[], &[]),
        ("GOOD AND (1 / 0 > 0)", &[0, 2, 4], &[]),
        (
            "datetime('2000/01/01/12:00:00') > datetime('2000/01/01')",
            &[0, 1, 2, 3, 4, 5],
            &[1, 3, 5],
        ),
        (
            "(ID < 0) AND (FLAG[1] OR datetime(STAMP) > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        (
            "(STAMP == 'x' AND datetime(STAMP) > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        (
            "TRUE AND GOOD AND datetime(STAMP) > datetime('2000/01/01')",
            &[0, 4],
            &[],
        ),
        (
            "NOT (NOT GOOD) AND datetime(STAMP) > datetime('2000/01/01')",
            &[0, 4],
            &[],
        ),
        (
            "NOT (GOOD AND (NOT (datetime(STAMP) > datetime('2000/01/01'))))",
            &[0, 1, 3, 4, 5],
            &[1, 3, 5],
        ),
        (
            "GOOD AND ((VAL > 10) OR (datetime(STAMP) > datetime('2000/01/01')))",
            &[0, 4],
            &[],
        ),
        (
            "(NOT (GOOD AND (datetime(STAMP) > datetime('2000/01/01')))) OR (VAL > 10)",
            &[1, 2, 3, 5],
            &[1, 3, 5],
        ),
        ("(GOOD AND (FLAG[1] AND VAL > 0))", &[0], &[]),
        (
            "(ID == 0) AND (datetime(STAMP) > datetime('2000/01/01'))",
            &[0],
            &[],
        ),
        ("GOOD AND (mjd(datetime(STAMP)) > 51544.4)", &[0, 4], &[]),
        (
            "GOOD AND (FIXFLAG[0] AND datetime(STAMP) > datetime('2000/01/01'))",
            &[],
            &[],
        ),
        ("FALSE AND (STAMP LIKE 'a')", &[], &[]),
    ];

    for &(predicate, expected_mixed, expected_bad) in cases {
        assert_eq!(
            select_ids(&mixed, predicate).unwrap(),
            expected_mixed,
            "mixed: {predicate}"
        );
        assert_eq!(
            select_ids(&bad, predicate).unwrap(),
            expected_bad,
            "bad: {predicate}"
        );
        assert_eq!(
            select_ids(&empty, predicate).unwrap(),
            &[] as &[i32],
            "empty: {predicate}"
        );
        let expected_first = expected_mixed.first().map(|&id| id as usize);
        assert_eq!(
            first_match(&mixed, predicate).unwrap(),
            expected_first,
            "first mixed: {predicate}"
        );
        assert_eq!(
            first_match(&empty, predicate).unwrap(),
            None,
            "first empty: {predicate}"
        );
    }
}

#[test]
fn reversed_row_guards_still_report_required_row_errors() {
    let (mixed, bad, empty) = fixtures();
    for predicate in [
        "datetime(STAMP) > datetime('2000/01/01') AND GOOD",
        "GOOD OR datetime(STAMP) > datetime('2000/01/01')",
        "(ID == 1) AND (datetime(STAMP) > datetime('2000/01/01'))",
        "(GOOD AND (VAL > 10)) OR (datetime(STAMP) > datetime('2000/01/01'))",
        "FLAG[1] AND GOOD",
    ] {
        assert!(select_ids(&mixed, predicate).is_err(), "mixed: {predicate}");
        assert!(select_ids(&bad, predicate).is_err(), "bad: {predicate}");
        assert_eq!(
            select_ids(&empty, predicate).unwrap(),
            &[] as &[i32],
            "empty: {predicate}"
        );
    }
}

#[test]
fn static_errors_fail_even_behind_decisive_guards_and_on_empty_tables() {
    let (mixed, bad, empty) = fixtures();
    let invalid_cases = [
        "FALSE AND datetime('bad') > datetime('2000/01/01')",
        "TRUE OR datetime('bad') > datetime('2000/01/01')",
        "FALSE AND datetime(upper('bad_fixed')) > datetime('2000/01/01')",
        "TRUE OR datetime(upper('bad_fixed')) > datetime('2000/01/01')",
        "GOOD AND datetime(upper('bad_fixed')) > datetime('2000/01/01')",
        "GOOD AND datetime(STAMP) > datetime('bad_fixed')",
        "(GOOD AND datetime(STAMP) > datetime('2000/01/01')) AND datetime(upper('bad_fixed')) > datetime('2000/01/01')",
        "FALSE AND ctod(upper('bad_fixed')) > datetime('2000/01/01')",
        "FALSE AND year(datetime('bad_fixed')) > 2000",
        "FALSE AND mjdtodate(datetime('bad_fixed')) == 'x'",
        "FALSE AND (datetime('2000/01/01/xx:00:00') > datetime('2000/01/01'))",
        "FALSE AND (mjd('bad_fixed') > 0)",
        "FALSE AND (year('bad_fixed') > 0)",
        "FALSE AND (date('bad_fixed') > datetime('2000/01/01'))",
        "FALSE AND (time('bad_fixed') > 0)",
        "FALSE AND (cdate('bad_fixed') == 'x')",
        "FALSE AND (ctime('bad_fixed') == 'x')",
        "FALSE AND (month('bad_fixed') > 0)",
        "FALSE AND (day('bad_fixed') > 0)",
        "FALSE AND (weekday('bad_fixed') > 0)",
        "FALSE AND (week('bad_fixed') > 0)",
        "FALSE AND (cmonth('bad_fixed') == 'x')",
        "FALSE AND (cdow('bad_fixed') == 'x')",
        "FALSE AND (1 + 2 = 'a')",
        "FALSE AND (1 + 'a' > 0)",
        "FALSE AND (STAMP > 1)",
        "FALSE AND (datetime(1) > datetime('2000/01/01'))",
        "FALSE AND (datetime(FLAG) > datetime('2000/01/01'))",
        "FALSE AND missing",
        "TRUE OR missing",
        "missing",
        "TRUE OR STAMP",
        "FALSE AND VAL",
        "FALSE AND nosuchfunc(1)",
        "FALSE AND upper(1, 2)",
        "FALSE AND upper(1)",
        "FALSE AND upper(STAMP)",
        "FALSE AND lower(123) == 'x'",
        "FALSE AND trim(123) == 'x'",
        "FALSE AND length(123) == 1",
        "FALSE AND substr(123, 0, 1) == 'x'",
        "FALSE AND substr('abc', 'x') == 'a'",
        "FALSE AND replace(123, 'a', 'b') == 'x'",
        "FALSE AND (1 % 0)",
        "TRUE OR FLAG",
        "FALSE AND FLAG",
        "FALSE AND (FLAG AND GOOD)",
        "FALSE AND (NOT FLAG)",
        "FLAG",
        "1",
        "ID",
        "FALSE AND FIXFLAG[5]",
        "GOOD AND FIXFLAG[5]",
        "FALSE AND (VAL[0])",
        "FALSE AND (FLAG[0,0])",
        "FALSE AND (FIXFLAG[0,0])",
        "FALSE AND (FLAG[1:0:-1])",
        "FALSE AND (FLAG[0:2:0])",
        "FALSE AND (FLAG[0:2:1-1])",
        "FALSE AND (1 IN [1, 2:3:0])",
        "FALSE AND (ID IN [0:2:0])",
        "FALSE AND (ID IN [0:2:1-1])",
        "FALSE AND (ID IN [1, 'a'])",
        "FALSE AND (1 BETWEEN 'a' AND 2)",
        "FALSE AND (TRUE + 1)",
        "FALSE AND (FLAG[0] = 1)",
        "FALSE AND (GOOD = 1)",
        "FALSE AND (GOOD = 'true')",
        "FALSE AND (1 == 'a')",
        "FALSE AND (STAMP LIKE 1)",
        "FALSE AND (1 LIKE 'a')",
        "FALSE AND (1 ~ p/a/)",
        "FALSE AND (STAMP ~ '[')",
        "FALSE AND (any(STAMP))",
        "FALSE AND (any(ID))",
        "FALSE AND (ntrue(ID) > 0)",
        "FALSE AND (abs(STAMP) > 0)",
        "FALSE AND (sin(STAMP) > 0)",
        "FALSE AND (isnan(STAMP))",
        "FALSE AND (datetime('2000/01/01') + 'a' > datetime('2000/01/01'))",
        "FALSE AND (datetime('2000/01/01') + datetime('1999/01/01') > 0)",
        "datetime('bad') > datetime('2000/01/01')",
        "GOOD AND (datetime(STAMP) > datetime('2000/01/01') OR datetime(STAMP) > datetime('bad_fixed'))",
        "(FALSE AND (1 + 'x' > 0)) AND missing",
        "(missing) AND (1 + 'x' > 0)",
        "FALSE AND (NOT 1)",
        "FALSE AND (NOT STAMP)",
    ];

    for predicate in invalid_cases {
        assert!(
            select_ids(&mixed, predicate).is_err(),
            "mixed should fail: {predicate}"
        );
        assert!(
            select_ids(&bad, predicate).is_err(),
            "bad should fail: {predicate}"
        );
        assert!(
            select_ids(&empty, predicate).is_err(),
            "empty should fail: {predicate}"
        );
        assert!(
            first_match(&empty, predicate).is_err(),
            "first empty should fail: {predicate}"
        );
    }

    // first_matching_row knows IndexStyle, so Python-only upper bounds fail on empty input too.
    for predicate in ["FALSE AND FIXFLAG[2]", "FALSE AND [TRUE, FALSE][2]"] {
        assert!(
            first_match(&empty, predicate).is_err(),
            "first empty should fail: {predicate}"
        );
        assert!(
            select_ids(&mixed, predicate).is_err(),
            "mixed should fail: {predicate}"
        );
    }
}

#[test]
fn static_errors_follow_source_order_and_precede_row_scans() {
    let (mixed, _, empty) = fixtures();

    let missing_first = "FALSE AND (missing OR datetime('bad') > datetime('2000/01/01'))";
    assert!(matches!(
        select_ids(&empty, missing_first),
        Err(TaqlError::ColumnNotFound { name }) if name == "missing"
    ));
    let date_first = "FALSE AND (datetime('bad') > datetime('2000/01/01') OR missing)";
    assert!(matches!(
        select_ids(&empty, date_first),
        Err(TaqlError::TypeError { message }) if message.contains("bad")
    ));

    // Static errors in the right operand must fire before row 1's bad STAMP.
    assert!(matches!(
        select_ids(&mixed, "datetime(STAMP) > datetime('2000/01/01') AND missing"),
        Err(TaqlError::ColumnNotFound { name }) if name == "missing"
    ));
    assert!(matches!(
        select_ids(
            &mixed,
            "datetime(STAMP) > datetime('2000/01/01') AND datetime(upper('bad_fixed')) > datetime('2000/01/01')"
        ),
        Err(TaqlError::TypeError { message }) if message.contains("BAD_FIXED")
    ));
    assert!(matches!(
        mixed.query("USING STYLE PYTHON SELECT ID WHERE FALSE AND datetime(upper('bad_fixed')) > datetime('2000/01/01')"),
        Err(TableError::Taql(msg)) if msg.contains("BAD_FIXED")
    ));
}

#[test]
fn unvalidated_eval_expr_and_record_validation_preserve_contracts() {
    let (mixed, _, empty) = fixtures();

    // NULL still propagates without short-circuiting through NOT.
    assert_eq!(first_match(&mixed, "NOT (FALSE AND NULL)").unwrap(), None);

    // Record validation classifies arrays and non-booleans without rejecting them.
    let parse_where = |predicate: &str| {
        let Statement::Select(sel) =
            taql::parse(&format!("USING STYLE PYTHON SELECT ID WHERE {predicate}")).unwrap()
        else {
            unreachable!()
        };
        sel.where_clause.unwrap()
    };
    assert!(matches!(
        taql::validate_record_expression(&parse_where("FLAG"), &empty).unwrap(),
        taql::RecordExpressionType::BooleanArray
    ));
    assert!(matches!(
        taql::validate_record_expression(&parse_where("1 + 2"), &empty).unwrap(),
        taql::RecordExpressionType::NonBoolean
    ));
    assert!(
        taql::validate_record_expression(
            &parse_where("FALSE AND datetime(upper('bad_fixed')) > datetime('2000/01/01')"),
            &empty
        )
        .is_err()
    );
}
