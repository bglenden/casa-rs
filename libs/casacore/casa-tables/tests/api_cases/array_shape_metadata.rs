// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shapes come from storage headers, with row order and undefinedness intact.
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{
    ColumnBinding, ColumnOptions, ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema,
};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use std::path::Path;

fn table(shapes: &[Option<Vec<usize>>], fixed: bool) -> Table {
    let column = if fixed {
        ColumnSchema::array_fixed("DATA", PrimitiveType::Float32, vec![2, 3])
            .with_options(ColumnOptions {
                direct: true,
                undefined: false,
            })
            .unwrap()
    } else {
        ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2))
    };
    let mut table = Table::with_schema(TableSchema::new(vec![column]).unwrap());
    for shape in shapes {
        let fields = shape
            .as_ref()
            .map(|shape| {
                vec![RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                        IxDyn(shape).f(),
                        7.0,
                    ))),
                )]
            })
            .unwrap_or_default();
        table.add_row(RecordValue::new(fields)).unwrap();
    }
    table
}

fn save(table: &Table, path: &Path, manager: DataManagerKind) {
    let tile_shape = if manager == DataManagerKind::TiledCellStMan {
        vec![2, 4]
    } else {
        vec![2, 4, 2]
    };
    let bindings = std::collections::HashMap::from([(
        "DATA".to_string(),
        ColumnBinding {
            data_manager: manager,
            tile_shape: Some(tile_shape),
        },
    )]);
    table
        .save_with_bindings(
            TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan),
            &bindings,
        )
        .unwrap_or_else(|error| panic!("{manager:?} input: {error}"));
}

#[test]
fn variable_string_shapes_fall_back_to_cells_for_standard_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("strings");
    let column = ColumnSchema::array_variable("DATA", PrimitiveType::String, Some(1));
    let mut table = Table::with_schema(TableSchema::new(vec![column]).unwrap());
    let strings = ArrayD::from_elem(IxDyn(&[2]), "line".to_owned());
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "DATA",
            Value::Array(ArrayValue::String(strings)),
        )]))
        .unwrap();
    table.add_row(RecordValue::new(vec![])).unwrap();
    save(&table, &path, DataManagerKind::StandardStMan);
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert!(reopened.is_cell_defined(0, "DATA").unwrap());
    assert!(!reopened.is_cell_defined(1, "DATA").unwrap());
    assert_eq!(reopened.array_shape(0, "DATA").unwrap(), Some(vec![2]));
    assert_eq!(reopened.array_shape_uncached(1, "DATA").unwrap(), None);
}

#[test]
fn metadata_shapes_preserve_rows_duplicates_and_undefined_cells() {
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::StManAipsIO,
        DataManagerKind::IncrementalStMan,
        DataManagerKind::TiledShapeStMan,
        DataManagerKind::TiledCellStMan,
        DataManagerKind::TiledColumnStMan,
    ] {
        let fixed = matches!(
            manager,
            DataManagerKind::TiledColumnStMan | DataManagerKind::IncrementalStMan
        );
        let undefined = matches!(
            manager,
            DataManagerKind::StandardStMan
                | DataManagerKind::StManAipsIO
                | DataManagerKind::TiledShapeStMan
        );
        let shapes = if fixed {
            vec![Some(vec![2, 3]); 4]
        } else {
            vec![
                Some(vec![2, 1]),
                if undefined { None } else { Some(vec![3, 2]) },
                Some(vec![1, 5]),
                Some(vec![2, 4]),
            ]
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("arrays");
        save(&table(&shapes, fixed), &path, manager);
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let column = reopened.column_accessor("DATA").unwrap();
        let selected = [3, 0, 1, 3, 2];
        let expected = selected
            .iter()
            .map(|&row| shapes[row].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            column.array_shapes_uncached(&selected).unwrap(),
            expected,
            "{manager:?}"
        );
        assert_eq!(
            column.array_shapes_uncached(&[]).unwrap(),
            Vec::<Option<Vec<usize>>>::new()
        );
        assert!(column.array_shapes_uncached(&[4]).is_err());
        for (row, shape) in shapes.iter().enumerate() {
            assert_eq!(
                column.array_cell_is_defined_uncached(row).unwrap(),
                shape.is_some(),
                "{manager:?} row {row}"
            );
            assert_eq!(
                column.array_cell_has_content_uncached(row).unwrap(),
                shape.is_some(),
                "{manager:?} row {row}"
            );
            assert_eq!(
                reopened.array_shape(row, "DATA").unwrap(),
                *shape,
                "{manager:?} row {row}"
            );
        }
    }
}

#[test]
fn array_content_uses_resident_and_pending_shapes() {
    let in_memory = table(&[None, Some(vec![0, 2]), Some(vec![2, 3])], false);
    let column = in_memory.column_accessor("DATA").unwrap();
    assert!(!column.array_cell_has_content_uncached(0).unwrap());
    assert!(!column.array_cell_has_content_uncached(1).unwrap());
    assert!(column.array_cell_has_content_uncached(2).unwrap());

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("edited-shapes");
    save(&in_memory, &path, DataManagerKind::StandardStMan);
    let mut reopened = Table::open(TableOptions::new(&path)).unwrap();
    reopened
        .row_accessor_mut()
        .set_cell(
            2,
            "DATA",
            Value::Array(ArrayValue::Float32(ArrayD::zeros(IxDyn(&[2, 0])))),
        )
        .unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    for row in 0..3 {
        assert!(!column.array_cell_has_content_uncached(row).unwrap());
    }
}

#[test]
fn array_content_uses_the_backing_shape_for_scaled_float_columns() {
    for compressed in [false, true] {
        let virtual_type = if compressed {
            PrimitiveType::Float32
        } else {
            PrimitiveType::Float64
        };
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", virtual_type, Some(2)),
            ColumnSchema::array_variable("STORED", PrimitiveType::Int16, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        if compressed {
            table
                .bind_compress_float_column("DATA", "STORED", 1.0, 0.0)
                .unwrap();
        } else {
            table
                .bind_scaled_array_column("DATA", "STORED", 1.0, 0.0)
                .unwrap();
        }
        for shape in [[2, 0], [2, 3]] {
            let stored = Value::Array(ArrayValue::Int16(ArrayD::from_elem(IxDyn(&shape), 1)));
            table
                .add_row(RecordValue::new(vec![RecordField::new("STORED", stored)]))
                .unwrap();
        }
        table
            .add_column(
                ColumnSchema::array_variable("derived", virtual_type, Some(2)),
                None,
            )
            .unwrap();
        table
            .bind_taql_column("derived", "transpose(DATA)")
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mapped-shapes");
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            reopened
                .column_accessor("derived")
                .unwrap()
                .array_shapes_uncached(&[1, 0, 1])
                .unwrap(),
            [Some(vec![3, 2]), Some(vec![0, 2]), Some(vec![3, 2])]
        );
        let column = reopened.column_accessor("DATA").unwrap();
        assert!(column.array_cell_is_defined_uncached(0).unwrap());
        assert!(!column.array_cell_has_content_uncached(0).unwrap());
        assert!(column.array_cell_has_content_uncached(1).unwrap());
    }
}

#[test]
fn array_content_uses_the_shape_at_the_forwarded_table() {
    let directory = tempfile::tempdir().unwrap();
    let origin = directory.path().join("stored");
    let forward = directory.path().join("forward");
    let manager = DataManagerKind::StandardStMan;
    save(
        &table(&[Some(vec![2, 0]), Some(vec![2, 7])], false),
        &origin,
        manager,
    );
    let mut forwarded = table(&[None, None], false);
    forwarded.bind_forward_column("DATA", &origin).unwrap();
    forwarded
        .save(TableOptions::new(&forward).with_data_manager(manager))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&forward)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    assert!(!column.array_cell_has_content_uncached(0).unwrap());
    assert!(column.array_cell_has_content_uncached(1).unwrap());
}

#[test]
fn indexed_forward_shapes_follow_selected_rows_without_reading_tiles() {
    let directory = tempfile::tempdir().unwrap();
    let origin = directory.path().join("tiled");
    save(
        &table(&[Some(vec![2, 3]), None, Some(vec![1, 4096])], false),
        &origin,
        DataManagerKind::TiledShapeStMan,
    );
    let projection = directory.path().join("projected");
    Table::open(TableOptions::new(&origin))
        .unwrap()
        .select_rows(&[2, 1, 0])
        .unwrap()
        .save(TableOptions::new(&projection))
        .unwrap();
    let first_hop = directory.path().join("first_hop");
    let second_hop = directory.path().join("second_hop");
    for (path, backing) in [(&first_hop, &origin), (&second_hop, &first_hop)] {
        let mut forwarded = table(&[None, None, None], false);
        forwarded.bind_forward_column("DATA", backing).unwrap();
        forwarded
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
    }

    let mut count = 0;
    for entry in std::fs::read_dir(&origin).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().contains("_TSM") {
            std::fs::remove_file(entry.path()).unwrap();
            count += 1;
        }
    }
    assert!(count > 0);

    for (name, backing, first, last) in [
        ("computed", origin.clone(), vec![2, 3], vec![1, 4096]),
        ("indexed", origin, vec![2, 3], vec![1, 4096]),
        (
            "twice",
            directory.path().join("indexed"),
            vec![1, 4096],
            vec![2, 3],
        ),
        ("forwarded_indexed", second_hop, vec![2, 3], vec![1, 4096]),
        ("projected_indexed", projection, vec![1, 4096], vec![2, 3]),
    ] {
        let path = directory.path().join(name);
        let mut forward = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
                ColumnSchema::scalar("source_row", PrimitiveType::UInt32),
            ])
            .unwrap(),
        );
        forward
            .bind_forward_column_indexed("DATA", &backing, "source_row")
            .unwrap();
        for index in [2, 1, 0, u32::MAX] {
            forward
                .add_row(RecordValue::new(vec![RecordField::new(
                    "source_row",
                    Value::Scalar(ScalarValue::UInt32(index)),
                )]))
                .unwrap();
        }
        if name == "computed" {
            forward
                .bind_taql_column("source_row", "3 - rownumber()")
                .unwrap();
        }
        forward
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let column = reopened.column_accessor("DATA").unwrap();
        assert_eq!(
            column.array_shapes_uncached(&[2, 0, 1, 3, 0]).unwrap(),
            [Some(first), Some(last.clone()), None, None, Some(last)],
            "{name}"
        );
    }
}

#[test]
fn indexed_forward_shapes_follow_concat_members_without_reading_tiles() {
    assert_indexed_concat_member_shapes(false, false);
}

#[test]
fn indexed_forward_shapes_follow_saved_reference_members_without_reading_tiles() {
    assert_indexed_concat_member_shapes(true, false);
}

#[test]
fn indexed_forward_shapes_follow_repeated_nested_concats_without_reading_tiles() {
    assert_indexed_concat_member_shapes(true, true);
}

fn assert_indexed_concat_member_shapes(reference: bool, nested: bool) {
    let directory = tempfile::tempdir().unwrap();
    let left = directory.path().join("left");
    let right = directory.path().join("right");
    let left_shapes = if reference {
        vec![Some(vec![3, 7]), None, Some(vec![2, 3])]
    } else {
        vec![Some(vec![2, 3]), None]
    };
    save(
        &table(&left_shapes, false),
        &left,
        DataManagerKind::TiledShapeStMan,
    );
    save(
        &table(&[Some(vec![2, 0]), Some(vec![2, 8192])], false),
        &right,
        DataManagerKind::StandardStMan,
    );
    let left_member = if reference {
        let projection = directory.path().join("left_reference");
        Table::open(TableOptions::new(&left))
            .unwrap()
            .select_rows(&[2, 1])
            .unwrap()
            .save(TableOptions::new(&projection))
            .unwrap();
        projection
    } else {
        left.clone()
    };
    let backing = directory.path().join("concat");
    Table::concat(vec![
        Table::open(TableOptions::new(&left_member)).unwrap(),
        Table::open(TableOptions::new(&right)).unwrap(),
    ])
    .unwrap()
    .save(TableOptions::new(&backing))
    .unwrap();
    let backing = if nested {
        let outer = directory.path().join("outer");
        Table::concat(vec![
            Table::open(TableOptions::new(&backing)).unwrap(),
            Table::open(TableOptions::new(&backing)).unwrap(),
        ])
        .unwrap()
        .save(TableOptions::new(&outer))
        .unwrap();
        outer
    } else {
        backing
    };
    let path = directory.path().join("indexed");
    let mut forward = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
            ColumnSchema::scalar("source_row", PrimitiveType::UInt32),
        ])
        .unwrap(),
    );
    forward
        .bind_forward_column_indexed("DATA", &backing, "source_row")
        .unwrap();
    for index in if nested {
        [7, 0, 5, 2, u32::MAX]
    } else {
        [3, 0, 1, 2, u32::MAX]
    } {
        forward
            .add_row(RecordValue::new(vec![RecordField::new(
                "source_row",
                Value::Scalar(ScalarValue::UInt32(index)),
            )]))
            .unwrap();
    }
    forward
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let tiled_data = std::fs::read_dir(&left)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_name().to_string_lossy().contains("_TSM"))
        .collect::<Vec<_>>();
    assert!(!tiled_data.is_empty());
    for entry in tiled_data {
        std::fs::remove_file(entry.path()).unwrap();
    }

    for projection in [&left_member, &backing] {
        let projected = Table::open(TableOptions::new(projection)).unwrap();
        assert_eq!(projected.array_shape(0, "DATA").unwrap(), Some(vec![2, 3]));
        assert!(!projected.is_cell_defined(1, "DATA").unwrap());
        let data = projected.column_accessor("DATA").unwrap();
        assert!(data.array_cell_is_defined_uncached(0).unwrap());
        assert!(!data.array_cell_is_defined_uncached(1).unwrap());
    }
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    assert_eq!(
        column.array_shapes_uncached(&[1, 0, 3, 2, 4, 0]).unwrap(),
        [
            Some(vec![2, 3]),
            Some(vec![2, 8192]),
            Some(vec![2, 0]),
            None,
            None,
            Some(vec![2, 8192])
        ]
    );
    assert!(!column.array_cell_has_content_uncached(3).unwrap());
}

#[test]
fn tiled_shape_metadata_never_reads_the_numerical_files() {
    for manager in [
        DataManagerKind::TiledColumnStMan,
        DataManagerKind::TiledShapeStMan,
        DataManagerKind::TiledCellStMan,
    ] {
        let fixed = manager == DataManagerKind::TiledColumnStMan;
        let shapes = if fixed {
            vec![Some(vec![2, 3]); 2]
        } else {
            vec![Some(vec![2, 4096]), Some(vec![1, 4096])]
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("arrays");
        save(&table(&shapes, fixed), &path, manager);
        let mut removed = 0;
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().contains("_TSM") {
                std::fs::remove_file(entry.path()).unwrap();
                removed += 1;
            }
        }
        assert!(removed > 0);
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(reopened.array_shape(1, "DATA").unwrap(), shapes[1]);
        assert_eq!(reopened.array_shape_uncached(0, "DATA").unwrap(), shapes[0]);
        assert!(reopened.is_cell_defined(1, "DATA").unwrap());
        assert_eq!(
            reopened
                .column_accessor("DATA")
                .unwrap()
                .array_shapes_uncached(&[1, 0])
                .unwrap(),
            vec![shapes[1].clone(), shapes[0].clone()],
            "{manager:?}"
        );
        assert!(
            reopened
                .column_accessor("DATA")
                .unwrap()
                .array_cell(0)
                .is_err(),
            "{manager:?}: missing payload must not be readable"
        );
    }
}

#[test]
fn pending_array_edits_cannot_be_mistaken_for_persisted_shapes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("arrays");
    table(&[Some(vec![2, 3])], false)
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let mut reopened = Table::open(TableOptions::new(&path)).unwrap();
    reopened
        .cell_accessor_mut(0, "DATA")
        .unwrap()
        .set(Value::Array(ArrayValue::Float32(ArrayD::from_elem(
            IxDyn(&[2, 4]).f(),
            1.0,
        ))))
        .unwrap();
    assert_eq!(reopened.array_shape(0, "DATA").unwrap(), Some(vec![2, 4]));
    assert_eq!(
        reopened.array_shape_uncached(0, "DATA").unwrap(),
        Some(vec![2, 4])
    );
    assert!(
        reopened
            .column_accessor("DATA")
            .unwrap()
            .array_shapes_uncached(&[0])
            .is_err()
    );
}

#[test]
fn compressed_cell_read_buffers_use_physical_headers_without_payloads() {
    let directory = tempfile::tempdir().unwrap();
    let bytes = include_bytes!("../data/compressed-cell-headers.tar.gz");
    tar::Archive::new(flate2::read::GzDecoder::new(&bytes[..]))
        .unpack(directory.path())
        .unwrap();
    for manager in ["CompressComplex", "CompressComplexSD"] {
        let path = directory.path().join(manager);
        // The C++ fixture deliberately has no numerical payload files.
        assert!(!path.join("table.f0_TSM0").exists());
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        for name in ["DATA", "PACKED"] {
            assert_eq!(reopened.array_shape(0, name).unwrap(), Some(vec![1, 9]));
            assert!(reopened.is_cell_defined(0, name).unwrap());
            let column = reopened.column_accessor(name).unwrap();
            // Nine 32-byte Int32 tiles: one decoded tile plus all nine
            // tiles in the contiguous file buffer, independent of logical dtype.
            assert_eq!(
                column.array_cell_read_buffer_bytes().unwrap(),
                320,
                "{name}, {manager}"
            );
            assert_eq!(
                column.array_shapes_uncached(&[0]).unwrap(),
                vec![Some(vec![1, 9])]
            );
        }
    }
}

#[test]
fn cpp_incremental_shapes_include_carried_forward_and_undefined_rows() {
    let directory = tempfile::tempdir().unwrap();
    for (name, bytes) in [
        (
            "table.dat",
            &include_bytes!("../data/ism_variable_shapes/table.dat")[..],
        ),
        (
            "table.f0",
            &include_bytes!("../data/ism_variable_shapes/table.f0")[..],
        ),
        (
            "table.f0i",
            &include_bytes!("../data/ism_variable_shapes/table.f0i")[..],
        ),
        (
            "table.info",
            &include_bytes!("../data/ism_variable_shapes/table.info")[..],
        ),
    ] {
        std::fs::write(directory.path().join(name), bytes).unwrap();
    }
    let table = Table::open(TableOptions::new(directory.path())).unwrap();
    let expected = vec![
        None,
        Some(vec![2, 1]),
        Some(vec![2, 1]),
        Some(vec![1, 5]),
        Some(vec![2, 4]),
    ];
    assert_eq!(
        table
            .column_accessor("DATA")
            .unwrap()
            .array_shapes_uncached(&[0, 1, 2, 3, 4])
            .unwrap(),
        expected
    );
    assert_eq!(
        table
            .column_accessor("DATA")
            .unwrap()
            .array_shapes_uncached(&[4, 2, 0, 2])
            .unwrap(),
        vec![
            expected[4].clone(),
            expected[2].clone(),
            None,
            expected[2].clone()
        ]
    );
    for (row, shape) in expected.iter().enumerate() {
        assert_eq!(&table.array_shape(row, "DATA").unwrap(), shape);
        assert_eq!(
            table
                .column_accessor("DATA")
                .unwrap()
                .array_cell_has_content_uncached(row)
                .unwrap(),
            shape.is_some()
        );
        let column = table.column_accessor("DATA").unwrap();
        for (row, shape) in expected.iter().enumerate() {
            assert_eq!(
                column.array_shapes_uncached(&[row]).unwrap(),
                vec![shape.clone()]
            );
        }
    }
}

/// Historical payload length and active marker+i64 offsets must not make
/// small live cells unreadable. Sparse holes keep the fixture physically small.
#[test]
fn large_aipsio_files_keep_shape_headers_and_active_64_bit_offsets_readable() {
    use std::io::{Seek, SeekFrom, Write};
    for active_large_offset in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = if let Some(root) = std::env::var_os("CASA_RS_LARGE_AIPSIO_OUT") {
            let path = std::path::PathBuf::from(root).join(if active_large_offset {
                "large-offset"
            } else {
                "historical-length"
            });
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            path
        } else {
            directory.path().join("arrays")
        };
        let shapes = vec![Some(vec![2, 1]), Some(vec![1, 5])];
        save(&table(&shapes, false), &path, DataManagerKind::StManAipsIO);
        let array_path = std::fs::read_dir(&path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.file_name().unwrap().to_string_lossy().ends_with('i'))
            .unwrap();
        let original = std::fs::read(&array_path).unwrap();
        let large_offset = (1u64 << 31) + 64;
        let mut array = std::fs::OpenOptions::new()
            .write(true)
            .open(&array_path)
            .unwrap();
        array.seek(SeekFrom::Start(large_offset)).unwrap();
        // Independently encoded version1 rank2 [2,1] Float32 cell,
        // exactly the original first cell, at an active 64-bit file position.
        array.write_all(&original[16..40]).unwrap();
        let length = large_offset + 24;
        array.set_len(length).unwrap();
        array.seek(SeekFrom::Start(4)).unwrap();
        array.write_all(&(length as i64).to_be_bytes()).unwrap();
        drop(array);
        if active_large_offset {
            let main_path =
                std::path::PathBuf::from(array_path.to_string_lossy().strip_suffix('i').unwrap());
            let mut bytes = std::fs::read(&main_path).unwrap();
            let pattern = [2u32.to_be_bytes(), 16u32.to_be_bytes(), 40u32.to_be_bytes()].concat();
            let matches = bytes
                .windows(pattern.len())
                .enumerate()
                .filter_map(|(index, value)| (value == pattern).then_some(index))
                .collect::<Vec<_>>();
            assert_eq!(matches.len(), 1);
            let slot = matches[0] + 4;
            // AipsIO object lengths include the added i64; all three
            // enclosing objects are patched, so the existing full reader
            // and actual C++ can consume the same independently encoded file.
            for tag in [
                "StManAipsIO",
                "StManColumnIndArrayAipsIO",
                "StManColumnAipsIO",
            ] {
                let offsets = bytes
                    .windows(tag.len())
                    .enumerate()
                    .filter_map(|(index, value)| (value == tag.as_bytes()).then_some(index))
                    .collect::<Vec<_>>();
                assert_eq!(offsets.len(), 1);
                let start = offsets[0] - 8;
                let old = u32::from_be_bytes(bytes[start..start + 4].try_into().unwrap());
                bytes[start..start + 4].copy_from_slice(&(old + 8).to_be_bytes());
            }
            let marker = (1u32 << 31) + 1;
            bytes.splice(
                slot..slot + 4,
                [
                    marker.to_be_bytes().to_vec(),
                    (large_offset as i64).to_be_bytes().to_vec(),
                ]
                .concat(),
            );
            std::fs::write(main_path, bytes).unwrap();
        }
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let column = reopened.column_accessor("DATA").unwrap();
        let checked = column
            .read_checked_array_cells_with_shape(&[0, 0], &[2, 1])
            .unwrap();
        assert!(
            checked.iter().all(
                |cell| matches!(cell,Some(ArrayValue::Float32(a)) if a.iter().all(|&v| v==7.0))
            )
        );
        let selected = column.array_cells_owned_uncached(&[1, 0, 1]).unwrap();
        for (cell, row) in selected.iter().zip([1, 0, 1]) {
            assert_eq!(cell.as_ref().map(|v| v.shape().to_vec()), shapes[row]);
        }
        // The ordinary reader already accepts this format before the new
        // shape API: this check distinguishes a regression from new scope.
        for (row, expected) in shapes.iter().enumerate() {
            assert_eq!(reopened.array_shape(row, "DATA").unwrap(), *expected);
            let ArrayValue::Float32(values) = reopened
                .cell_accessor(row, "DATA")
                .unwrap()
                .array()
                .unwrap()
            else {
                panic!("float")
            };
            assert!(values.iter().all(|&value| value == 7.0));
        }
        assert_eq!(
            reopened
                .column_accessor("DATA")
                .unwrap()
                .array_shapes_uncached(&[1, 0, 1])
                .unwrap(),
            vec![shapes[1].clone(), shapes[0].clone(), shapes[1].clone()]
        );
    }
}

#[test]
fn indexed_forward_writes_row_map_under_the_engine_sequence() {
    let directory = tempfile::tempdir().unwrap();
    let origin = directory.path().join("origin");
    save(
        &table(&[Some(vec![2, 3]), Some(vec![1, 7])], false),
        &origin,
        DataManagerKind::StandardStMan,
    );
    let mut forward = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
            ColumnSchema::scalar("source_row", PrimitiveType::UInt32),
            ColumnSchema::scalar("marker", PrimitiveType::Int32),
        ])
        .unwrap(),
    );
    forward
        .bind_forward_column_indexed("DATA", &origin, "source_row")
        .unwrap();
    forward
        .add_row(RecordValue::new(vec![
            RecordField::new("source_row", Value::Scalar(ScalarValue::UInt32(1))),
            RecordField::new("marker", Value::Scalar(ScalarValue::Int32(42))),
        ]))
        .unwrap();

    for (name, sequence) in [("one_manager", 1), ("two_managers", 2)] {
        let path = directory.path().join(name);
        let options = TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan);
        if sequence == 1 {
            forward.save(options).unwrap();
        } else {
            let bindings = std::collections::HashMap::from([(
                "source_row".to_string(),
                ColumnBinding {
                    data_manager: DataManagerKind::IncrementalStMan,
                    tile_shape: None,
                },
            )]);
            forward.save_with_bindings(options, &bindings).unwrap();
        }
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            reopened
                .keywords()
                .get(&format!("_ForwardColumn_RowName_{sequence}")),
            Some(&Value::Scalar(ScalarValue::String("source_row".into()))),
        );
        let column = reopened.column_accessor("DATA").unwrap();
        assert_eq!(
            column.array_shapes_uncached(&[0]).unwrap(),
            [Some(vec![1, 7])]
        );
    }
}

#[test]
fn indexed_forward_through_ordinary_forward_reads_selected_ref_rows() {
    let directory = tempfile::tempdir().unwrap();
    let origin = directory.path().join("origin");
    save(
        &table(&[Some(vec![2, 3])], false),
        &origin,
        DataManagerKind::StandardStMan,
    );
    let projected = directory.path().join("projected");
    Table::open(TableOptions::new(&origin))
        .unwrap()
        .select_rows(&[0])
        .unwrap()
        .save(TableOptions::new(&projected))
        .unwrap();
    let forwarded = directory.path().join("forwarded");
    let mut forward_hop = table(&[None], false);
    forward_hop.bind_forward_column("DATA", &projected).unwrap();
    forward_hop
        .save(TableOptions::new(&forwarded).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let indexed = directory.path().join("indexed");
    let mut index_table = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
            ColumnSchema::scalar("source_row", PrimitiveType::UInt32),
        ])
        .unwrap(),
    );
    index_table
        .bind_forward_column_indexed("DATA", &forwarded, "source_row")
        .unwrap();
    index_table
        .add_row(RecordValue::new(vec![RecordField::new(
            "source_row",
            Value::Scalar(ScalarValue::UInt32(0)),
        )]))
        .unwrap();
    index_table
        .save(TableOptions::new(&indexed).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();

    let reopened = Table::open(TableOptions::new(&indexed)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    assert_eq!(
        column.array_shapes_uncached(&[0, 0]).unwrap(),
        [Some(vec![2, 3]), Some(vec![2, 3])]
    );

    // A truncated map is corrupt storage, not a reason to decode the table.
    let ref_control = projected.join("table.dat");
    let len = std::fs::metadata(&ref_control).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&ref_control)
        .unwrap()
        .set_len(len - 4)
        .unwrap();

    let reopened = Table::open(TableOptions::new(&indexed)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    assert!(column.array_shapes_uncached(&[0]).is_err());
}

#[test]
fn computed_array_shapes_need_no_numerical_tiles() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = table(&[Some(vec![2, 4096]), Some(vec![2, 0])], false);
    source
        .add_column(
            ColumnSchema::scalar("WIDTH", PrimitiveType::Int32),
            Some(Value::Scalar(ScalarValue::Int32(0))),
        )
        .unwrap();
    source
        .row_accessor_mut()
        .set_cell(0, "WIDTH", Value::Scalar(ScalarValue::Int32(2048)))
        .unwrap();
    for (name, expression) in [
        ("TWICE", "WIDTH + WIDTH"),
        ("EXTENT", "TWICE + rownr() - rownr()"),
        ("LOOP", "LOOP + 1"),
    ] {
        source
            .add_column(
                ColumnSchema::scalar(name, PrimitiveType::Int64),
                Some(Value::Scalar(ScalarValue::Int64(0))),
            )
            .unwrap();
        source.bind_taql_column(name, expression).unwrap();
    }
    for (name, expression) in [
        ("alias", "DATA"),
        ("sliced", "-DATA[:,::3]"),
        ("rank_stride", "DATA[:,::ndim(DATA)]"),
        ("axis_size", "array(1., ndim(DATA), shape(DATA)[2])"),
        ("last_axis", "array(1., ndim(DATA), shape(DATA)[-1])"),
        ("axis_stride", "DATA[:,::shape(DATA)[1]]"),
        ("variable_slice", "DATA[:,1:WIDTH * 2:rownr() + 1]"),
        ("cycle", "cycle + DATA"),
        (
            "by_mask",
            "array(1.0, 2, nelements(flatten(marray(DATA, DATA > 0.0))))",
        ),
        ("rectangular", "array(1.0, 2, nelements(diagonal(DATA)))"),
        ("scaled", "DATA * 2.0 + DATA"),
        (
            "masked_values",
            "arraydata(replacemasked(marray(DATA, DATA > 0.0), 0.0))",
        ),
        (
            "rank_size",
            "array(1.0, ndim(DATA), nelements(marray(DATA, DATA > 0.0)))",
        ),
        ("boxed", "boxedmean(runningsum(DATA, 1), 2)"),
        ("partial", "array(1., 2, nelements(means(DATA, 1)))"),
        ("sigma", "sqrt(abs(DATA))"),
        ("log_weights", "log10(DATA)"),
        ("chained", "transpose(scaled + alias) + transpose(scaled)"),
        ("reversed", "transpose(DATA)"),
        ("wide", "array(1.0, 2, 1048576)"),
        ("dynamic", "array(1.0, 2, WIDTH * 2)"),
        ("chain_width", "array(1.0, 2, EXTENT)"),
        ("loop_width", "array(1.0, 2, LOOP)"),
        ("conditional", "iif(WIDTH > 0, DATA, transpose(DATA))"),
        ("broadcast", "iif(WIDTH == 0, DATA, 1.0)"),
        ("per_cell", "iif(DATA > 0.0, 1.0, DATA)"),
        ("resized", "resize(DATA, 3, -1)"),
        ("restored", "array(1.0, shape(areverse(DATA)))"),
        ("from_shape", "array(1.0, shape(DATA))"),
        ("vector_shape", "array(1.0, [2, WIDTH * 2])"),
    ] {
        source
            .add_column(
                ColumnSchema::array_variable(name, PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        source.bind_taql_column(name, expression).unwrap();
    }
    let path = dir.path().join("computed");
    save(&source, &path, DataManagerKind::TiledShapeStMan);
    let mut removed = 0;
    for entry in std::fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().contains("_TSM") {
            std::fs::remove_file(entry.path()).unwrap();
            removed += 1;
        }
    }
    assert!(removed > 0);
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    for name in ["cycle", "loop_width", "by_mask", "rectangular"] {
        assert!(
            reopened
                .column_accessor(name)
                .unwrap()
                .array_shapes_uncached(&[0])
                .is_err()
        );
    }
    for name in [
        "alias",
        "sliced",
        "variable_slice",
        "rank_stride",
        "axis_size",
        "last_axis",
        "axis_stride",
        "scaled",
        "masked_values",
        "rank_size",
        "boxed",
        "partial",
        "sigma",
        "log_weights",
        "chained",
        "reversed",
        "wide",
        "dynamic",
        "chain_width",
        "conditional",
        "broadcast",
        "per_cell",
        "resized",
        "restored",
        "from_shape",
        "vector_shape",
    ] {
        let col = reopened.column_accessor(name).unwrap();
        let (full, empty) = match name {
            "boxed" => (vec![1, 4096], vec![1, 0]),
            "rank_size" => (vec![2, 8192], vec![2, 0]),
            "conditional" => (vec![2, 4096], vec![0, 2]),
            "resized" => (vec![3, 4096], vec![3, 0]),
            "variable_slice" | "rank_stride" | "axis_stride" => (vec![2, 2048], vec![2, 0]),
            "sliced" => (vec![2, 1366], vec![2, 0]),
            "wide" => (vec![2, 1048576], vec![2, 1048576]),
            "reversed" | "chained" => (vec![4096, 2], vec![0, 2]),
            _ => (vec![2, 4096], vec![2, 0]),
        };
        assert_eq!(reopened.array_shape(0, name).unwrap(), Some(full.clone()));
        assert_eq!(
            reopened.array_shape_uncached(1, name).unwrap(),
            Some(empty.clone())
        );
        assert!(reopened.is_cell_defined(1, name).unwrap());
        assert_eq!(
            col.array_shapes_uncached(&[1, 0, 1]).unwrap(),
            [Some(empty.clone()), Some(full), Some(empty)],
            "{name}"
        );
        assert_eq!(
            col.array_cell_has_content_uncached(1).unwrap(),
            name == "wide"
        );
    }
}

#[test]
fn mapped_visibility_shapes_preserve_empty_and_undefined_backing_cells() {
    let dir = tempfile::tempdir().unwrap();
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::StManAipsIO,
        DataManagerKind::IncrementalStMan,
        DataManagerKind::TiledShapeStMan,
    ] {
        let path = dir.path().join(format!("{manager:?}"));
        let mut source = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_variable("wide", PrimitiveType::Complex64, Some(2)),
                ColumnSchema::array_variable("view", PrimitiveType::Complex32, Some(2)),
            ])
            .unwrap(),
        );
        for width in [3, 0] {
            source
                .add_row(RecordValue::new(vec![RecordField::new(
                    "wide",
                    Value::Array(ArrayValue::Complex64(ArrayD::zeros(IxDyn(&[2, width])))),
                )]))
                .unwrap();
        }
        source.add_row(RecordValue::default()).unwrap();
        source.bind_mapped_array_column("view", "wide").unwrap();
        source
            .add_column(
                ColumnSchema::array_variable("derived", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
        source
            .bind_taql_column("derived", "transpose(view)")
            .unwrap();
        source
            .save(TableOptions::new(&path).with_data_manager(manager))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            reopened
                .column_accessor("derived")
                .unwrap()
                .array_shapes_uncached(&[2, 1, 0])
                .unwrap(),
            [None, Some(vec![0, 2]), Some(vec![3, 2])]
        );
        let view = reopened.column_accessor("view").unwrap();
        assert_eq!(
            view.array_shapes_uncached(&[2, 1, 0, 1]).unwrap(),
            [None, Some(vec![2, 0]), Some(vec![2, 3]), Some(vec![2, 0])]
        );
        for row in 0..3 {
            assert_eq!(view.array_cell_is_defined_uncached(row).unwrap(), row != 2);
            assert_eq!(view.array_cell_has_content_uncached(row).unwrap(), row == 0);
        }
    }
}

#[test]
fn checked_legacy_array_batches_respect_shapes_and_row_order() {
    for (manager, fixed) in [
        (DataManagerKind::IncrementalStMan, true),
        (DataManagerKind::IncrementalStMan, false),
        (DataManagerKind::StManAipsIO, false),
        (DataManagerKind::StManAipsIO, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("arrays");
        let mut source = table(&[Some(vec![2, 3]), Some(vec![2, 3])], fixed);
        source
            .row_accessor_mut()
            .set_cell(
                1,
                "DATA",
                Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                    IxDyn(&[2, 3]).f(),
                    19.0,
                ))),
            )
            .unwrap();
        save(&source, &path, manager);
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let column = reopened.column_accessor("DATA").unwrap();
        assert!(column.checked_array_workspace_bytes().is_ok());
        assert!(
            column
                .read_checked_array_cells_with_shape(&[0], &[3, 2])
                .is_err()
        );
        let cells = column
            .read_checked_array_cells_with_shape(&[1, 0, 1], &[2, 3])
            .unwrap();
        for (cell, expected) in cells.iter().zip([19., 7., 19.]) {
            let Some(ArrayValue::Float32(values)) = cell else {
                panic!("missing cell")
            };
            assert_eq!(values.shape(), [2, 3]);
            assert!(values.iter().all(|v| *v == expected));
        }
    }
}

#[test]
fn scaled_complex_shapes_hide_the_stored_component_axis() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("complex");
    let mut source = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("stored", PrimitiveType::Int16, Some(3)),
            ColumnSchema::array_variable("data", PrimitiveType::Complex32, Some(2)),
            ColumnSchema::array_variable("derived", PrimitiveType::Complex32, Some(2)),
        ])
        .unwrap(),
    );
    source
        .bind_scaled_complex_column(
            "data",
            "stored",
            casa_core::Complex64::new(1.0, 1.0),
            Default::default(),
        )
        .unwrap();
    source
        .bind_taql_column("derived", "transpose(data)")
        .unwrap();
    for shape in [[2, 4, 3], [2, 4, 0], [3, 4, 5]] {
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "stored",
                Value::Array(ArrayValue::Int16(ArrayD::zeros(IxDyn(&shape)))),
            )]))
            .unwrap();
    }
    source.add_row(RecordValue::default()).unwrap();
    source
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let table = Table::open(TableOptions::new(&path)).unwrap();
    let data = table.column_accessor("data").unwrap();
    assert_eq!(
        data.array_shapes_uncached(&[3, 1, 0]).unwrap(),
        [None, Some(vec![4, 0]), Some(vec![4, 3])]
    );
    assert!(data.array_cell_is_defined_uncached(1).unwrap());
    assert!(!data.array_cell_has_content_uncached(1).unwrap());
    assert!(data.array_shapes_uncached(&[2]).is_err());
    assert_eq!(
        table
            .column_accessor("derived")
            .unwrap()
            .array_shapes_uncached(&[0])
            .unwrap(),
        [Some(vec![3, 4])]
    );
}

#[test]
fn bitflags_shapes_follow_integer_storage_without_tiles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flags");
    let mut source = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::UInt8, Some(2)),
            ColumnSchema::array_variable("FLAGS", PrimitiveType::Bool, Some(2)),
            ColumnSchema::array_variable("derived", PrimitiveType::Float32, Some(2)),
        ])
        .unwrap(),
    );
    source.bind_bitflags_column("FLAGS", "DATA", 3, 1).unwrap();
    source
        .bind_taql_column("derived", "array(1.0, shape(FLAGS))")
        .unwrap();
    for width in [Some(7), None, Some(0)] {
        source
            .add_row(RecordValue::new(
                width
                    .map(|w| {
                        vec![RecordField::new(
                            "DATA",
                            Value::Array(ArrayValue::UInt8(ArrayD::from_elem(
                                IxDyn(&[2, w]).f(),
                                4,
                            ))),
                        )]
                    })
                    .unwrap_or_default(),
            ))
            .unwrap();
    }
    save(&source, &path, DataManagerKind::TiledShapeStMan);
    let mut removed = 0;
    for entry in std::fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().contains("_TSM") {
            std::fs::remove_file(entry.path()).unwrap();
            removed += 1;
        }
    }
    assert!(removed > 0);
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert_eq!(
        reopened
            .column_keywords("FLAGS")
            .unwrap()
            .get("_BaseMappedArrayEngine_Name"),
        Some(&Value::Scalar(ScalarValue::String("DATA".into())))
    );
    assert_eq!(
        reopened
            .column_accessor("FLAGS")
            .unwrap()
            .array_shapes_uncached(&[2, 1, 0, 1])
            .unwrap(),
        vec![Some(vec![2, 0]), None, Some(vec![2, 7]), None]
    );
    assert!(!reopened.is_cell_defined(1, "FLAGS").unwrap());
    assert_eq!(
        reopened.array_shape(0, "derived").unwrap(),
        Some(vec![2, 7])
    );
}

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
        save(&source, &path, manager);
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
fn default_manager_preserves_virtual_array_bindings() {
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::StManAipsIO,
        DataManagerKind::IncrementalStMan,
        DataManagerKind::TiledShapeStMan,
        DataManagerKind::TiledCellStMan,
        DataManagerKind::TiledColumnStMan,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("virtual");
        let mut source = table(
            &[Some(vec![2, 3]), Some(vec![2, 3])],
            manager == DataManagerKind::TiledColumnStMan,
        );
        let input =
            ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1., 2., 3., 4., 5., 6.]).unwrap();
        source
            .row_accessor_mut()
            .set_cell(1, "DATA", Value::Array(ArrayValue::Float32(input.clone())))
            .unwrap();
        source
            .add_column(
                ColumnSchema::array_variable("derived", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        source
            .bind_taql_column("derived", "transpose(DATA)")
            .unwrap();
        source
            .save(TableOptions::new(&path).with_data_manager(manager))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            reopened.array_shape(1, "derived").unwrap(),
            Some(vec![3, 2]),
            "{manager:?}"
        );
        let cells = reopened
            .column_accessor("derived")
            .unwrap()
            .array_cells_owned_uncached(&[1])
            .unwrap();
        let Some(ArrayValue::Float32(values)) = &cells[0] else {
            panic!("{manager:?} lost derived array")
        };
        assert_eq!(values.shape(), [3, 2]);
        assert_eq!(values, &input.reversed_axes(), "{manager:?}");
    }
}

#[test]
fn copying_reopened_virtual_arrays_preserves_live_expressions() {
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original");
    let mut input = table(&[Some(vec![2, 3])], false);
    input
        .add_column(
            ColumnSchema::array_variable("derived", PrimitiveType::Float32, Some(2)),
            None,
        )
        .unwrap();
    input
        .bind_taql_column("derived", "transpose(DATA)")
        .unwrap();
    input
        .save(TableOptions::new(&original).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&original)).unwrap();
    for explicit in [false, true] {
        let copy = dir.path().join(format!("copy-{explicit}"));
        if explicit {
            save(&reopened, &copy, DataManagerKind::TiledShapeStMan);
        } else {
            reopened
                .save(TableOptions::new(&copy).with_data_manager(DataManagerKind::IncrementalStMan))
                .unwrap();
        }
        let copied = Table::open(TableOptions::new(&copy)).unwrap();
        assert!(
            copied
                .data_manager_info()
                .iter()
                .any(|dm| dm.dm_type == "VirtualTaQLColumn" && dm.columns == ["derived"])
        );
        assert_eq!(copied.array_shape(0, "derived").unwrap(), Some(vec![3, 2]));
        assert_eq!(
            copied
                .column_keywords("derived")
                .unwrap()
                .fields()
                .iter()
                .filter(|f| f.name == "_VirtualTaQLEngine_CalcExpr")
                .count(),
            1
        );
    }
}
