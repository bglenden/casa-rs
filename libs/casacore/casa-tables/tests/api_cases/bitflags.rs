// SPDX-License-Identifier: LGPL-3.0-or-later
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};

#[test]
fn bitflags_rejects_unregistered_backing_types_on_save() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::UInt32, Some(1)),
            ColumnSchema::array_variable("FLAGS", PrimitiveType::Bool, Some(1)),
        ])
        .unwrap(),
    );
    source.bind_bitflags_column("FLAGS", "DATA", 1, 1).unwrap();
    let error = source
        .save(TableOptions::new(dir.path().join("unsupported")))
        .unwrap_err();
    assert!(error.to_string().contains("BitFlagsEngine"), "{error}");
}

#[test]
fn bitflags_engine_matches_backing_width_and_survives_copy() {
    let dir = tempfile::tempdir().unwrap();
    for (dtype, engine, mask, values) in [
        (
            PrimitiveType::UInt8,
            "BitFlagsEngine<uChar   ",
            128,
            ArrayValue::UInt8(ndarray::arr1(&[1, 128]).into_dyn()),
        ),
        (
            PrimitiveType::Int16,
            "BitFlagsEngine<Short   ",
            32768,
            ArrayValue::Int16(ndarray::arr1(&[1, i16::MIN]).into_dyn()),
        ),
        (
            PrimitiveType::Int32,
            "BitFlagsEngine<Int     ",
            1u32 << 31,
            ArrayValue::Int32(ndarray::arr1(&[1, i32::MIN]).into_dyn()),
        ),
    ] {
        let mut source = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_variable("DATA", dtype, Some(1)),
                ColumnSchema::array_variable("FLAGS", PrimitiveType::Bool, Some(1)),
            ])
            .unwrap(),
        );
        source
            .bind_bitflags_column("FLAGS", "DATA", mask, 1)
            .unwrap();
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(values),
            )]))
            .unwrap();
        for copy in 0..2 {
            let path = dir.path().join(format!("{dtype:?}-{copy}"));
            source.save(TableOptions::new(&path)).unwrap();
            source = Table::open(TableOptions::new(&path)).unwrap();
            assert!(
                source
                    .data_manager_info()
                    .iter()
                    .any(|dm| dm.dm_type == engine)
            );
            assert_eq!(
                source
                    .column_accessor("FLAGS")
                    .unwrap()
                    .array_cell(0)
                    .unwrap(),
                &ArrayValue::Bool(ndarray::arr1(&[false, true]).into_dyn())
            );
        }
    }
}
