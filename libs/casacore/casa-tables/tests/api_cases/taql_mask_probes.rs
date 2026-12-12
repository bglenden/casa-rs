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
