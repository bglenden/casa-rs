// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::Table;
use crate::schema::{ColumnSchema, TableSchema};
use casa_core::PrimitiveType;

fn test_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("name", PrimitiveType::String),
        ColumnSchema::scalar("flux", PrimitiveType::Float64),
    ])
    .unwrap();

    let mut table = Table::with_schema(schema);
    for i in 0..10 {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
                RecordField::new(
                    "name",
                    Value::Scalar(ScalarValue::String(format!("source_{i}"))),
                ),
                RecordField::new("flux", Value::Scalar(ScalarValue::Float64(i as f64 * 1.5))),
            ]))
            .unwrap();
    }
    table
}

#[test]
fn select_star() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT *").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select {
            row_indices,
            columns,
        } => {
            assert_eq!(row_indices.len(), 10);
            assert!(columns.is_empty()); // all columns
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_where_gt() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * WHERE id > 5").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices.len(), 4); // rows 6,7,8,9
            assert_eq!(row_indices, vec![6, 7, 8, 9]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn scalar_integer_set_selection_preserves_source_order() {
    let table = test_table();
    for (style, predicate, expected) in [
        ("python", "IN [2:8:2]", vec![2, 4, 6]),
        ("glish", "IN [2:8:2]", vec![2, 4, 6, 8]),
        ("python", "IN [8:2:-2]", vec![4, 6, 8]),
        ("glish", "IN [8:2:-2]", vec![2, 4, 6, 8]),
        ("endexcl", "IN [3:3]", vec![]),
        ("python", "IN [3:2:2]", vec![3]),
        ("python", "NOT IN [0:5]", vec![5, 6, 7, 8, 9]),
        ("glish", "IN [3:2:2, id+8]", vec![]),
    ] {
        let query = format!("USING STYLE {style} SELECT id WHERE id {predicate}");
        let selected = table.query(&query).unwrap();
        assert_eq!(selected.row_numbers(), expected, "{query}");
    }
    assert!(table.query("SELECT id WHERE id IN [8:2:0]").is_err());
}

#[test]
fn select_order_by_desc() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * ORDER BY id DESC").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices, vec![9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_limit() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * LIMIT 3").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices.len(), 3);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_offset() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * OFFSET 8").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices.len(), 2);
            assert_eq!(row_indices, vec![8, 9]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_limit_offset() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * ORDER BY id DESC LIMIT 3 OFFSET 2").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices, vec![7, 6, 5]); // rows 9,8,7,6,5... skip 2, take 3
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_empty_result() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * WHERE id > 100").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert!(row_indices.is_empty());
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_expression_where() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * WHERE flux * 2.0 > 20.0").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            // flux = i * 1.5, so flux * 2 > 20 means i * 3 > 20, i.e. i >= 7
            assert_eq!(row_indices, vec![7, 8, 9]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_column_projection() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT id, name WHERE flux > 1.0").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { columns, .. } => {
            assert_eq!(columns, vec!["id", "name"]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn select_distinct() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar(
        "category",
        PrimitiveType::String,
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for cat in &["A", "B", "A", "C", "B"] {
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "category",
                Value::Scalar(ScalarValue::String(cat.to_string())),
            )]))
            .unwrap();
    }

    let stmt = crate::taql::parse("SELECT DISTINCT category").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert_eq!(row_indices.len(), 3); // A, B, C
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn update_basic() {
    let mut table = test_table();
    let stmt = crate::taql::parse("UPDATE SET flux = 99.0 WHERE id = 5").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Update { rows_affected } => {
            assert_eq!(rows_affected, 1);
        }
        _ => panic!("expected Update"),
    }
    let val = table
        .cell_accessor(5, "flux")
        .and_then(|cell| cell.value())
        .unwrap();
    assert_eq!(val, Some(&Value::Scalar(ScalarValue::Float64(99.0))));
}

#[test]
fn update_expression_rhs() {
    let mut table = test_table();
    let stmt = crate::taql::parse("UPDATE SET flux = flux * 2.0 WHERE id = 3").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Update { rows_affected } => {
            assert_eq!(rows_affected, 1);
        }
        _ => panic!("expected Update"),
    }
    let val = table
        .cell_accessor(3, "flux")
        .and_then(|cell| cell.value())
        .unwrap();
    assert_eq!(val, Some(&Value::Scalar(ScalarValue::Float64(9.0)))); // 3 * 1.5 * 2.0
}

#[test]
fn insert_basic() {
    let mut table = test_table();
    let stmt = crate::taql::parse("INSERT INTO (id, name, flux) VALUES (10, 'new', 42.0)").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Insert { rows_inserted } => {
            assert_eq!(rows_inserted, 1);
        }
        _ => panic!("expected Insert"),
    }
    assert_eq!(table.row_count(), 11);
    let val = table
        .cell_accessor(10, "id")
        .and_then(|cell| cell.value())
        .unwrap();
    assert_eq!(val, Some(&Value::Scalar(ScalarValue::Int32(10))));
}

#[test]
fn insert_multiple() {
    let mut table = test_table();
    let stmt =
        crate::taql::parse("INSERT INTO (id, name, flux) VALUES (10, 'a', 1.0), (11, 'b', 2.0)")
            .unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Insert { rows_inserted } => {
            assert_eq!(rows_inserted, 2);
        }
        _ => panic!("expected Insert"),
    }
    assert_eq!(table.row_count(), 12);
}

#[test]
fn delete_with_where() {
    let mut table = test_table();
    let stmt = crate::taql::parse("DELETE FROM WHERE id > 7").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Delete { rows_deleted } => {
            assert_eq!(rows_deleted, 2); // rows 8,9
        }
        _ => panic!("expected Delete"),
    }
    assert_eq!(table.row_count(), 8);
}

#[test]
fn delete_with_limit() {
    let mut table = test_table();
    let stmt = crate::taql::parse("DELETE FROM WHERE id > 5 LIMIT 2").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Delete { rows_deleted } => {
            assert_eq!(rows_deleted, 2);
        }
        _ => panic!("expected Delete"),
    }
    assert_eq!(table.row_count(), 8);
}

// ── CALC tests ──

#[test]
fn calc_simple() {
    let mut table = test_table();
    let stmt = crate::taql::parse("CALC 1 + 2").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select {
            row_indices,
            columns,
        } => {
            assert_eq!(columns, vec!["result"]);
            assert_eq!(row_indices, vec![0]);
        }
        _ => panic!("expected Select from CALC"),
    }
}

#[test]
fn calc_empty_table() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    let stmt = crate::taql::parse("CALC 42").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            assert!(row_indices.is_empty());
        }
        _ => panic!("expected Select from CALC"),
    }
}

// ── ALTER TABLE tests ──

#[test]
fn alter_add_column_initializes_existing_rows_for_each_alias() {
    use ScalarValue::*;
    for (alias, expected) in [
        ("BOOLEAN", Bool(false)),
        ("short", Int16(0)),
        ("integer", Int32(0)),
        ("long", Int64(0)),
        ("float", Float32(0.0)),
        ("double", Float64(0.0)),
        ("FLOAT64", Float64(0.0)),
        ("complex", Complex32(Default::default())),
        ("dcomplex", Complex64(Default::default())),
        ("text", String(Default::default())),
    ] {
        let mut table = test_table();
        let stmt = crate::taql::parse(&format!("ALTER TABLE ADD COLUMN new_col {alias}")).unwrap();
        let result = execute(&stmt, &mut table).unwrap();
        assert!(matches!(result, TaqlResult::Update { rows_affected: 0 }));
        assert_eq!(table.schema().unwrap().columns().len(), 4);
        for row in 0..10 {
            assert_eq!(
                table.row_accessor().scalar_cell(row, "new_col").unwrap(),
                &expected,
                "{alias} row {row}"
            );
        }
    }
}

#[test]
fn alter_drop_column_exec() {
    let mut table = test_table();
    let stmt = crate::taql::parse("ALTER TABLE DROP COLUMN flux").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    assert!(matches!(result, TaqlResult::Update { rows_affected: 0 }));
    assert!(
        table
            .schema()
            .unwrap()
            .columns()
            .iter()
            .all(|c| c.name() != "flux")
    );
}

#[test]
fn alter_rename_column_exec() {
    let mut table = test_table();
    let stmt = crate::taql::parse("ALTER TABLE RENAME COLUMN flux TO brightness").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    assert!(matches!(result, TaqlResult::Update { rows_affected: 0 }));
    assert!(
        table
            .schema()
            .unwrap()
            .columns()
            .iter()
            .any(|c| c.name() == "brightness")
    );
}

#[test]
fn alter_rejects_negative_row_counts_before_insertion() {
    let stmt = crate::taql::parse("ALTER TABLE ADD ROW -1").unwrap();
    let Statement::AlterTable(AlterTableStatement {
        operation: AlterOperation::AddRow { count },
        ..
    }) = stmt
    else {
        panic!("expected ADD ROW");
    };
    // A wrapping cast would try to append usize::MAX rows if executed.
    assert!(
        matches!(added_row_count(count.as_ref()), Err(TaqlError::TypeError { message }) if message.contains("-1"))
    );
}

#[test]
fn alter_set_keyword_exec() {
    let mut table = test_table();
    let stmt = crate::taql::parse("ALTER TABLE SET KEYWORD mykey = 42").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    assert!(matches!(result, TaqlResult::Update { rows_affected: 0 }));
    assert_eq!(
        table.keywords().get("mykey"),
        Some(&Value::Scalar(ScalarValue::Int64(42)))
    );
}

#[test]
fn alter_add_column_bad_type() {
    let mut table = test_table();
    let stmt = crate::taql::parse("ALTER TABLE ADD COLUMN bad_col FOOBAR").unwrap();
    assert!(
        matches!(execute(&stmt, &mut table), Err(TaqlError::TypeError { message }) if message.contains("foobar"))
    );
    assert_eq!(table.schema().unwrap().columns().len(), 3);
}

#[test]
fn alter_add_rows_and_insert_share_omitted_cell_defaults() {
    use casa_core::ArrayValue;

    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("u8", PrimitiveType::UInt8),
        ColumnSchema::scalar("u16", PrimitiveType::UInt16),
        ColumnSchema::scalar("u32", PrimitiveType::UInt32),
        ColumnSchema::array_fixed("fixed", PrimitiveType::Float32, vec![2, 3]),
        ColumnSchema::array_variable("variable", PrimitiveType::Float32, Some(2)),
        ColumnSchema::record("meta"),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for (sql, count) in [
        ("ALTER TABLE ADD ROW 2", 2),
        ("ALTER TABLE ADD ROW 0", 0),
        ("INSERT INTO t (id) VALUES (42)", 1),
        ("ALTER TABLE ADD ROW", 1),
    ] {
        let result = execute(&crate::taql::parse(sql).unwrap(), &mut table).unwrap();
        assert!(matches!(result, TaqlResult::Insert { rows_inserted } if rows_inserted == count));
    }
    assert_eq!(table.row_count(), 4);
    let rows = table.row_accessor();
    for (row, id) in [0, 0, 42, 0].into_iter().enumerate() {
        assert_eq!(
            rows.scalar_cell(row, "id").unwrap(),
            &ScalarValue::Int32(id)
        );
        assert_eq!(rows.scalar_cell(row, "u8").unwrap(), &ScalarValue::UInt8(0));
        assert_eq!(
            rows.scalar_cell(row, "u16").unwrap(),
            &ScalarValue::UInt16(0)
        );
        assert_eq!(
            rows.scalar_cell(row, "u32").unwrap(),
            &ScalarValue::UInt32(0)
        );
        let ArrayValue::Float32(array) = rows.array_cell(row, "fixed").unwrap() else {
            panic!("expected Float32 fixed array in row {row}");
        };
        assert_eq!(array.shape(), &[2, 3]);
        assert_eq!(array.strides(), &[1, 2]);
        assert!(array.iter().all(|&value| value == 0.0));
        assert!(!table.is_cell_defined(row, "variable").unwrap());
        assert_eq!(
            rows.row(row).unwrap().get("meta"),
            Some(&Value::Record(RecordValue::default()))
        );
    }
}

// ── Wave 8: Aliases, COUNT SELECT, HAVING ───────────────────

#[test]
fn alias_propagation() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT id AS source_id, flux AS brightness").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { columns, .. } => {
            assert_eq!(columns, vec!["source_id", "brightness"]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn scalar_rename_preserves_the_input_primitive_only_for_direct_lists() {
    let mut table = test_table();
    for (columns, expected) in [
        ("id AS source_id, flux", PrimitiveType::Int32),
        ("id AS source_id, id AS copy_id", PrimitiveType::Int64),
        (
            "id AS source_id, abs(flux) AS magnitude",
            PrimitiveType::Int64,
        ),
    ] {
        let stmt = crate::taql::parse(&format!("SELECT {columns} WHERE id = 4")).unwrap();
        let TaqlResult::Materialized { table: output } =
            execute_for_tool(&stmt, &mut table).unwrap().result
        else {
            panic!("expected materialized projection");
        };
        let column = output.schema().unwrap().column("source_id").unwrap();
        assert_eq!(column.data_type(), Some(expected), "{columns}");
    }
}

#[test]
fn scalar_rename_checks_names_in_projection_order() {
    let table = test_table();
    let ok = table
        .query_result("SELECT id AS number_id, flux AS id WHERE id = 4")
        .unwrap();
    assert_eq!(
        ok.row(0).unwrap().get("number_id"),
        Some(&Value::Scalar(ScalarValue::Int32(4)))
    );
    for columns in ["id AS other_id, flux AS other_id", "id AS flux, flux AS id"] {
        let stmt = crate::taql::parse(&format!("SELECT {columns}")).unwrap();
        assert!(matches!(
            execute_readonly_for_tool(&stmt, &table),
            Err(TaqlError::Table(message)) if message.contains("already exists")
        ));
    }
}

#[test]
fn alias_mixed_with_bare_columns() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT id, flux AS brightness").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { columns, .. } => {
            assert_eq!(columns, vec!["id", "brightness"]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn count_select_all() {
    let mut table = test_table();
    let stmt = crate::taql::parse("COUNT SELECT *").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Count { count } => assert_eq!(count, 10),
        _ => panic!("expected Count"),
    }
}

#[test]
fn count_select_with_where() {
    let mut table = test_table();
    let stmt = crate::taql::parse("COUNT SELECT * WHERE id > 5").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Count { count } => assert_eq!(count, 4),
        _ => panic!("expected Count"),
    }
}

#[test]
fn count_select_empty() {
    let mut table = test_table();
    let stmt = crate::taql::parse("COUNT SELECT * WHERE id > 100").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Count { count } => assert_eq!(count, 0),
        _ => panic!("expected Count"),
    }
}

#[test]
fn having_filters_groups() {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("category", PrimitiveType::String),
        ColumnSchema::scalar("val", PrimitiveType::Int32),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    // category A: 3 rows, category B: 1 row, category C: 2 rows
    for (cat, v) in &[("A", 1), ("A", 2), ("A", 3), ("B", 10), ("C", 5), ("C", 6)] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "category",
                    Value::Scalar(ScalarValue::String(cat.to_string())),
                ),
                RecordField::new("val", Value::Scalar(ScalarValue::Int32(*v))),
            ]))
            .unwrap();
    }

    let stmt =
        crate::taql::parse("SELECT category, COUNT(*) GROUP BY category HAVING COUNT(*) > 1")
            .unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Materialized { table } => {
            // Only A (3 rows) and C (2 rows) pass HAVING COUNT(*) > 1
            assert_eq!(table.row_count(), 2);
        }
        _ => panic!("expected Materialized"),
    }
}

#[test]
fn having_sum_threshold() {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("grp", PrimitiveType::String),
        ColumnSchema::scalar("amount", PrimitiveType::Float64),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for (g, a) in &[("X", 10.0), ("X", 20.0), ("Y", 1.0), ("Y", 2.0)] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("grp", Value::Scalar(ScalarValue::String(g.to_string()))),
                RecordField::new("amount", Value::Scalar(ScalarValue::Float64(*a))),
            ]))
            .unwrap();
    }

    let stmt = crate::taql::parse("SELECT grp, SUM(amount) GROUP BY grp HAVING SUM(amount) > 5.0")
        .unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Materialized { table } => {
            // Only X (sum=30) passes; Y (sum=3) does not
            assert_eq!(table.row_count(), 1);
        }
        _ => panic!("expected Materialized"),
    }
}

// ── Wave 9: GIVING, subqueries ──────────────

#[test]
fn giving_clause_parses() {
    let stmt = crate::taql::parse("SELECT * GIVING output_table").unwrap();
    match stmt {
        Statement::Select(s) => {
            let g = s.giving.as_ref().unwrap();
            assert_eq!(g.table_name, "output_table");
            assert!(g.output_type.is_none());
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn giving_clause_with_type() {
    let stmt = crate::taql::parse("SELECT * GIVING output AS MEMORY").unwrap();
    match stmt {
        Statement::Select(s) => {
            let g = s.giving.as_ref().unwrap();
            assert_eq!(g.table_name, "output");
            assert_eq!(g.output_type.as_deref(), Some("MEMORY"));
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn subquery_in_expr_parses() {
    let stmt = crate::taql::parse("SELECT * WHERE id IN (SELECT id WHERE flux > 5.0)").unwrap();
    match stmt {
        Statement::Select(s) => {
            assert!(s.where_clause.is_some());
        }
        _ => panic!("expected Select"),
    }
}

// ── Wave 10: CREATE TABLE, DROP TABLE ───────────────────────

#[test]
fn create_table_basic() {
    let stmt = crate::taql::parse("CREATE TABLE mytab (col1 INT32, col2 FLOAT64)").unwrap();
    match &stmt {
        Statement::CreateTable(ct) => {
            assert_eq!(ct.table_name, "mytab");
            assert_eq!(ct.columns.len(), 2);
            assert_eq!(ct.columns[0].name, "col1");
            assert_eq!(ct.columns[0].data_type, "INT32");
            assert_eq!(ct.columns[1].name, "col2");
            assert_eq!(ct.columns[1].data_type, "FLOAT64");
        }
        _ => panic!("expected CreateTable"),
    }
    // Execute validates types
    let mut table = test_table();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::CreateTable { table_name } => assert_eq!(table_name, "mytab"),
        _ => panic!("expected CreateTable result"),
    }
}

#[test]
fn create_table_invalid_type() {
    let stmt = crate::taql::parse("CREATE TABLE t (col BADTYPE)").unwrap();
    let mut table = test_table();
    let result = execute(&stmt, &mut table);
    assert!(result.is_err());
}

#[test]
fn drop_table_basic() {
    let stmt = crate::taql::parse("DROP TABLE mytab").unwrap();
    match &stmt {
        Statement::DropTable(dt) => assert_eq!(dt.table_name, "mytab"),
        _ => panic!("expected DropTable"),
    }
    let mut table = test_table();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::DropTable { table_name } => assert_eq!(table_name, "mytab"),
        _ => panic!("expected DropTable result"),
    }
}

#[test]
fn create_table_roundtrip() {
    let stmt = crate::taql::parse("CREATE TABLE t (a INT32, b STRING)").unwrap();
    let displayed = stmt.to_string();
    let reparsed = crate::taql::parse(&displayed).unwrap();
    assert!(matches!(reparsed, Statement::CreateTable(_)));
}

// ── Wave 11: JOIN execution ─────────────────────────────────

#[test]
fn inner_join_self() {
    let mut table = test_table();
    // Self-join: every row joins with itself on matching id
    let stmt =
        crate::taql::parse("SELECT * FROM t JOIN t AS t2 ON id = t2.id WHERE id < 3").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            // Each row joins with itself, so rows 0,1,2 all match
            assert_eq!(row_indices, vec![0, 1, 2]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn cross_join() {
    let mut table = test_table();
    let stmt = crate::taql::parse("SELECT * FROM t CROSS JOIN t AS t2 WHERE id < 3").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            // Cross join includes all left rows that pass WHERE (0,1,2)
            assert_eq!(row_indices, vec![0, 1, 2]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn left_join_preserves_unmatched() {
    let mut table = test_table();
    // LEFT JOIN with an ON condition that never matches
    let stmt =
        crate::taql::parse("SELECT * FROM t LEFT JOIN t AS t2 ON id = 999 WHERE id < 3").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    match result {
        TaqlResult::Select { row_indices, .. } => {
            // LEFT JOIN: unmatched rows are still included
            assert_eq!(row_indices, vec![0, 1, 2]);
        }
        _ => panic!("expected Select"),
    }
}

#[test]
fn join_parse_roundtrip() {
    let stmt = crate::taql::parse("SELECT * FROM t JOIN t AS t2 ON id = t2.id").unwrap();
    let displayed = stmt.to_string();
    let reparsed = crate::taql::parse(&displayed).unwrap();
    assert!(matches!(reparsed, Statement::Select(_)));
}

#[test]
fn alter_set_keyword_accepts_quantity_and_rejects_non_scalar() {
    let mut table = test_table();
    let stmt = crate::taql::parse("ALTER TABLE SET KEYWORD speed = 1 'km/s'").unwrap();
    let result = execute(&stmt, &mut table).unwrap();
    assert!(matches!(result, TaqlResult::Update { rows_affected: 0 }));
    assert_eq!(
        table.keywords().get("speed"),
        Some(&Value::Scalar(ScalarValue::Float64(1.0)))
    );

    let stmt = crate::taql::parse("ALTER TABLE SET KEYWORD arr = meas.j2000(0, 0)").unwrap();
    assert!(execute(&stmt, &mut table).is_err());
}

#[test]
fn expr_value_materialization_handles_quantities() {
    let quantity = ExprValue::Quantity(casa_core::quanta::Quantity::new(2.5, "rad").unwrap());
    assert!(matches!(
        group::expr_value_to_literal(&quantity),
        Literal::Quantity { value, ref unit }
            if (value - 2.5).abs() < 1e-12 && unit == "rad"
    ));
    assert_eq!(
        expr_value_to_value_untyped(&quantity),
        Value::Scalar(ScalarValue::Float64(2.5))
    );
}
