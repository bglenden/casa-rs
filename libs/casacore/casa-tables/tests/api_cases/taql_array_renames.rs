// SPDX-License-Identifier: LGPL-3.0-or-later
//! Public TaQL direct array projection, schema and sort checks.

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, Table, TableError, TableSchema};

#[test]
fn array_rename_preserves_descriptors_and_variable_cells() {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("DD", PrimitiveType::Int32),
        ColumnSchema::array_variable("WEIGHT", PrimitiveType::Float32, Some(1))
            .with_comment("per channel"),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table.set_column_keywords(
        "WEIGHT",
        RecordValue::new(vec![RecordField::new(
            "unit",
            Value::Scalar(ScalarValue::String("Jy".into())),
        )]),
    );
    let query = "SELECT WEIGHT AS W, DD AS ID";
    let project = |source: &Table, query: &str| {
        let casa_tables::QueryResult::Materialized(output) = source.query_result(query).unwrap()
        else {
            panic!("renames require a materialized result")
        };
        let schema = output.schema().unwrap();
        let w = schema.column("W").unwrap();
        assert_eq!(w.data_type(), Some(PrimitiveType::Float32));
        assert_eq!(
            w.column_type(),
            source
                .schema()
                .unwrap()
                .column("WEIGHT")
                .unwrap()
                .column_type()
        );
        assert_eq!(w.comment(), "per channel");
        assert_eq!(
            output.column_keywords("W"),
            source.column_keywords("WEIGHT")
        );
        assert_eq!(
            schema.column("ID").unwrap().data_type(),
            Some(PrimitiveType::Int32)
        );
        output
    };
    assert_eq!(project(&table, query).row_count(), 0);
    for (dd, weights) in [Some(vec![1.5, -2.]), None, Some(vec![]), Some(vec![3.])]
        .into_iter()
        .enumerate()
    {
        let mut fields = vec![RecordField::new(
            "DD",
            Value::Scalar(ScalarValue::Int32(dd as i32)),
        )];
        if let Some(values) = weights {
            fields.push(RecordField::new(
                "WEIGHT",
                Value::Array(ArrayValue::from_f32_vec(values)),
            ));
        }
        table.add_row(RecordValue::new(fields)).unwrap();
    }
    assert_eq!(
        project(&table, &format!("{query} WHERE DD<0")).row_count(),
        0
    );
    let out = project(&table, &format!("{query} ORDER BY DD DESC"));
    assert_eq!(out.row_count(), 4);
    for i in 0..4 {
        let src = table.row_accessor().row(3 - i).unwrap();
        let row = out.row_accessor().row(i).unwrap();
        assert_eq!(row.get("ID"), src.get("DD"));
        assert_eq!(row.get("W"), src.get("WEIGHT"));
    }
    assert!(out.is_cell_defined(1, "W").unwrap());
    assert!(!out.is_cell_defined(2, "W").unwrap());
}

#[test]
fn array_rename_keeps_whole_projection_rules() {
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_fixed("X", PrimitiveType::Float32, vec![2]),
            ColumnSchema::scalar("DD", PrimitiveType::Int32),
        ])
        .unwrap(),
    );
    table
        .add_row(RecordValue::new(vec![
            RecordField::new("X", Value::Array(ArrayValue::from_f32_vec(vec![2., 3.]))),
            RecordField::new("DD", Value::Scalar(ScalarValue::Int32(4))),
        ]))
        .unwrap();
    for (list, expected) in [
        ("X AS Y", PrimitiveType::Float32),
        ("X AS Y, X AS Z", PrimitiveType::Float64),
        ("X AS Y, DD+1 AS Z", PrimitiveType::Float64),
    ] {
        let result = table.query_result(&format!("SELECT {list}")).unwrap();
        let Some(Value::Array(array)) = result.row(0).unwrap().get("Y") else {
            panic!("{list}")
        };
        assert_eq!(array.primitive_type(), expected, "{list}");
    }
    assert!(table.query_result("SELECT X AS DD, DD AS ID").is_err());
}

#[test]
fn array_rename_binds_order_aliases_without_changing_where() {
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("ANT", PrimitiveType::Int32),
            ColumnSchema::scalar("DD", PrimitiveType::Int32),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
        ])
        .unwrap(),
    );
    for (ant, dd, n) in [(2, 1, 2), (1, 2, 1), (0, 3, 4)] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ANT", Value::Scalar(ScalarValue::Int32(ant))),
                RecordField::new("DD", Value::Scalar(ScalarValue::Int32(dd))),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::from_bool_vec(vec![false; n])),
                ),
            ]))
            .unwrap();
    }
    let select = "SELECT FLAG AS BAD, ANT AS SOURCE, DD AS ANT WHERE ANT>0 ORDER BY";
    for key in [
        "ANT DESC",
        "ANT+1 DESC",
        "SOURCE ASC",
        "NELEMENTS(BAD) ASC",
        "NODUPLICATES ANT DESC",
    ] {
        let result = table
            .query_result(&format!("{select} {key} LIMIT 1"))
            .unwrap();
        let row = result.row(0).unwrap();
        assert_eq!(
            row.get("ANT"),
            Some(&Value::Scalar(ScalarValue::Int32(2))),
            "{key}"
        );
        assert_eq!(
            row.get("BAD"),
            table.row_accessor().row(1).unwrap().get("FLAG")
        );
    }
}

#[test]
fn array_rename_rejects_array_sort_keys_even_on_empty_input() {
    let table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("ANT", PrimitiveType::Int32),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(1)),
        ])
        .unwrap(),
    );
    for query in [
        "SELECT DISTINCT FLAG AS BAD",
        "SELECT ANT AS SOURCE, FLAG AS ANT ORDER BY ANT",
        "SELECT FLAG AS BAD ORDER BY !BAD",
        "SELECT FLAG AS BAD ORDER BY SHAPE(BAD)",
        "SELECT FLAG AS BAD ORDER BY MARRAY(BAD,BAD)",
        "SELECT FLAG AS BAD ORDER BY TRANSPOSE(BAD)",
    ] {
        let result = table.query_result(query);
        assert!(
            matches!(result, Err(TableError::Taql(ref message)) if message.contains("scalar")),
            "{query}"
        );
    }
}

#[test]
fn array_rename_does_not_treat_complex_sort_keys_as_equal() {
    use num_complex::Complex32;
    let mut table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
        ])
        .unwrap(),
    );
    for (n, value) in [(2, 1.0), (1, -3.0)] {
        let data = ndarray::Array2::from_elem((1, n), Complex32::new(0.0, value));
        let flag = ndarray::Array2::from_elem((1, n), false);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("DATA", Value::Array(ArrayValue::Complex32(data.into_dyn()))),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flag.into_dyn()))),
            ]))
            .unwrap();
    }
    let select = "USING STYLE PYTHON SELECT DATA AS VIS ORDER BY";
    for key in [
        "VIS[0,0]",
        "CONJ(VIS[0,0])",
        "VIS[0,0]+1",
        "MARRAY(VIS,FLAG)[0,0]",
    ] {
        let result = table.query_result(&format!("{select} {key} DESC LIMIT 1"));
        assert!(
            matches!(result, Err(TableError::Taql(ref message)) if message.contains("complex")),
            "{key}"
        );
    }
    let output = table
        .query_result(&format!("{select} ABS(VIS[0,0]) DESC LIMIT 1"))
        .unwrap();
    assert_eq!(
        output.row(0).unwrap().get("VIS"),
        table.row_accessor().row(1).unwrap().get("DATA")
    );
}

#[test]
fn array_rename_requires_unambiguous_slices_for_sort_aliases() {
    let mut table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "FLAG",
            PrimitiveType::Bool,
            Some(2),
        )])
        .unwrap(),
    );
    let flag = ndarray::Array2::from_elem((2, 2), false);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "FLAG",
            Value::Array(ArrayValue::Bool(flag.into_dyn())),
        )]))
        .unwrap();
    let select = "USING STYLE PYTHON SELECT FLAG AS BAD ORDER BY";
    assert!(
        table
            .query_result(&format!("{select} NELEMENTS(BAD[0,:])"))
            .is_err()
    );
    assert_eq!(
        table
            .query_result(&format!("{select} NELEMENTS(BAD[0,0:1])"))
            .unwrap()
            .row_count(),
        1
    );
}
