// SPDX-License-Identifier: LGPL-3.0-or-later
//! Admission and selected-cell reads for data-dependent TaQL shapes.

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

#[test]
fn mask_reductions_admit_only_selected_boolean_cells() {
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::TiledShapeStMan,
        DataManagerKind::IncrementalStMan,
        DataManagerKind::StManAipsIO,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flags");
        let mut source = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_variable("DATA", PrimitiveType::Bool, Some(2)),
                ColumnSchema::array_variable("weights", PrimitiveType::Float32, Some(2)),
                ColumnSchema::array_variable("sigma", PrimitiveType::Float32, Some(2)),
            ])
            .unwrap(),
        );
        source
            .bind_taql_column("weights", "array(1.0, 2, nfalse(DATA))")
            .unwrap();
        source
            .bind_taql_column(
                "sigma",
                "array(1.0, 2, nelements(flatten(marray(array(1.0, shape(DATA)), DATA))))",
            )
            .unwrap();
        for (name, expr) in [
            ("some", "iif(any(DATA),array(1.,2,1),array(1.,2,0))"),
            ("every", "iif(all(DATA),array(1.,2,1),array(1.,2,0))"),
            ("same", "iif(any(DATA),array(1.,2,1),array(2.,2,1))"),
            (
                "nomask",
                "array(1.,2,nelements(flatten(negatemask(array(1.,shape(DATA))))))",
            ),
            ("negated", "array(1.,2,ntrue(!DATA))"),
            (
                "inverted",
                "array(1.,2,nelements(flatten(negatemask(transpose(marray(array(1.,shape(DATA)),DATA))))))",
            ),
            (
                "reversed",
                "array(1.,2,nelements(flatten(areverse(marray(array(1.,shape(DATA)),DATA)))))",
            ),
            ("sum", "array(1.,2,ntrue(DATA)+nfalse(DATA))"),
            ("compare", "iif(nfalse(DATA)>0,array(1.,2,1),array(1.,2,0))"),
            ("none", "iif(!any(DATA),array(1.,2,1),array(1.,2,0))"),
            ("mixed", "array(1.,ntrue(DATA),nfalse(DATA))"),
            ("cast_mask", "array(1.,2,int(nfalse(DATA)))"),
        ] {
            source
                .add_column(
                    ColumnSchema::array_variable(name, PrimitiveType::Float32, Some(2)),
                    None,
                )
                .unwrap();
            source.bind_taql_column(name, expr).unwrap();
        }
        for (width, flag) in [(8, true), (4096, false), (0, false)] {
            source
                .add_row(RecordValue::new(vec![RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(
                        IxDyn(&[2, width]).f(),
                        flag,
                    ))),
                )]))
                .unwrap();
        }
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![true, false]).unwrap(),
                )),
            )]))
            .unwrap();
        super::array_shape_metadata::save(&source, &path, manager);
        let table = Table::open(TableOptions::new(&path)).unwrap();
        assert!(
            table
                .column_accessor("same")
                .unwrap()
                .array_cell_has_content_uncached(1)
                .unwrap()
        );
        assert!(
            !table
                .column_accessor("nomask")
                .unwrap()
                .array_cell_has_content_uncached(1)
                .unwrap()
        );
        for (name, answers) in [
            ("weights", [false, true, false, true]),
            ("sigma", [false, true, false, true]),
            ("some", [true, false, false, true]),
            ("every", [true, false, true, false]),
            ("negated", [false, true, false, true]),
            ("inverted", [true, false, false, true]),
            ("reversed", [false, true, false, true]),
            ("sum", [true, true, false, true]),
            ("compare", [false, true, false, true]),
            ("none", [false, true, true, false]),
            ("mixed", [false, false, false, true]),
            ("cast_mask", [false, true, false, true]),
        ] {
            let cells = table.column_accessor(name).unwrap();
            assert!(cells.array_cell_has_content_uncached(1).is_err());
            let Err(casa_tables::ArrayProbeError::Refused(denied)) =
                cells.probe_taql_array_content(1, &mut Err)
            else {
                panic!("expected a refused mask probe")
            };
            assert!(denied >= 2 * 4096, "{manager:?}");
            for (row, expected) in answers.into_iter().enumerate() {
                let mut requests = vec![];
                let actual = cells
                    .probe_taql_array_content(row, &mut |bytes| {
                        requests.push(bytes);
                        Ok::<_, ()>(())
                    })
                    .unwrap();
                assert_eq!(actual, Some(expected), "{manager:?} {name} {row}");
                assert_eq!(requests.len(), usize::from(row != 2));
                if row == 1 {
                    assert_eq!(requests, [denied]);
                }
            }
        }
        if manager == DataManagerKind::TiledShapeStMan {
            drop(table);
            for entry in std::fs::read_dir(&path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name().to_string_lossy().contains("_TSM") {
                    std::fs::remove_file(entry.path()).unwrap();
                }
            }
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let cells = table.column_accessor("weights").unwrap();
            let result = cells.probe_taql_array_content(1, &mut |_| Ok::<_, ()>(()));
            assert!(
                matches!(result, Err(casa_tables::ArrayProbeError::Read(_))),
                "{result:?}"
            );
        }
    }
}

#[test]
fn zero_stop_in_flag_slices_respects_the_query_style() {
    let row = |flags| {
        RecordValue::new(vec![RecordField::new(
            "FLAG",
            Value::Array(ArrayValue::Bool(flags)),
        )])
    };
    let table = Table::from_rows(vec![
        row(ndarray::array![[true, false]].into_dyn()),
        row(ndarray::array![[false, true]].into_dyn()),
    ]);
    for (style, slice, expected) in [
        ("USING STYLE PYTHON", "0:0,0:1", &[][..]),
        ("USING STYLE PYTHON", "0:1,0:1", &[0]),
        ("USING STYLE PYTHON", "0:,0:1", &[0, 1]),
        ("USING STYLE BASE0,ENDEXCL", "0:1,0:0", &[]),
        ("USING STYLE BASE0,ENDINCL", "0:0,0:0", &[0]),
        ("", "1:1,1:1", &[0]),
    ] {
        let query = format!("{style} SELECT * WHERE ANY(FLAG[{slice}])");
        assert_eq!(
            table.query(&query).unwrap().row_numbers(),
            expected,
            "{query}"
        );
    }
}

#[test]
fn direct_flag_reductions_respect_empty_contiguous_and_strided_cells() {
    let mut table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "FLAG",
            PrimitiveType::Bool,
            Some(2),
        )])
        .unwrap(),
    );
    let mixed = ndarray::array![[false, true, false], [true, false, false]];
    // The skipped values in each strided cell would change its reduction.
    let padded = ndarray::array![[true, false, true, false], [true, false, true, false]];
    for flags in [
        ndarray::Array2::from_elem((2, 0), false),
        mixed.clone(),
        mixed.reversed_axes(),
        padded.clone().slice_move(ndarray::s![.., ..;2]),
        padded.slice_move(ndarray::s![.., 1..;2]),
    ] {
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "FLAG",
                Value::Array(ArrayValue::Bool(flags.into_dyn())),
            )]))
            .unwrap();
    }
    for (row, strides) in [(1, [3, 1]), (2, [1, 3]), (3, [4, 2]), (4, [4, 2])] {
        let Some(Value::Array(ArrayValue::Bool(flags))) =
            table.row_accessor().row(row).unwrap().get("FLAG")
        else {
            panic!("missing FLAG");
        };
        assert_eq!(flags.strides(), strides);
        assert_eq!(flags.as_slice_memory_order().is_some(), row < 3);
    }
    for (predicate, expected) in [
        ("AnY(FLAG)", vec![1, 2, 3]),
        ("ALL(FLAG)", vec![0, 3]),
        ("ntrue(FLAG) = 2", vec![1, 2]),
        ("nfalse(FLAG) = 4", vec![1, 2, 4]),
    ] {
        let rows = table.query(&format!("SELECT * WHERE {predicate}")).unwrap();
        assert_eq!(rows.row_numbers(), expected, "{predicate}");
    }
}

#[test]
fn any_classifies_strided_values_with_their_logical_mask() {
    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("VIS", PrimitiveType::Float64, Some(2)),
        ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    // The only finite sample is at [1,0]. The skipped padding is also finite.
    let padded = ndarray::array![[f64::NAN, 4., f64::INFINITY, 4.], [1., 4., f64::NAN, 4.]];
    let vis = padded.slice_move(ndarray::s![.., ..;2]);
    let mask = ndarray::array![[false, true], [false, false]].reversed_axes();
    for (values, flags) in [
        (vis.clone(), mask.clone()),
        (vis, mask.mapv(|v| !v)),
        (
            ndarray::Array2::zeros((2, 0)),
            ndarray::Array2::from_elem((2, 0), false),
        ),
    ] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("VIS", Value::Array(ArrayValue::Float64(values.into_dyn()))),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flags.into_dyn()))),
            ]))
            .unwrap();
    }
    for (predicate, expected) in [
        ("AnY(IsFinite(VIS))", vec![0, 1]),
        ("any(isfinite(marray(VIS,FLAG)))", vec![1]),
        ("any(isinf(marray(VIS,FLAG)))", vec![0]),
        ("any(isnan(marray(VIS,FLAG)))", vec![0]),
    ] {
        let view = table.query(&format!("SELECT * WHERE {predicate}")).unwrap();
        assert_eq!(view.row_numbers(), expected, "{predicate}");
    }
}
