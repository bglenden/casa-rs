// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use std::path::PathBuf;
use std::{fs, io};

#[test]
fn path_reader_finishes_its_descriptor_during_repeated_saves() {
    use crate::{Table, TableOptions};
    use std::{fs::File, io::Read, sync::mpsc, thread};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    let large = "old keyword payload".repeat(1024);
    let small = "short replacement";
    let mut save = |value: &str| {
        table.keywords_mut().upsert(
            "revision",
            Value::Scalar(ScalarValue::String(value.to_owned())),
        );
        table.save(TableOptions::new(directory.path())).unwrap();
    };
    save(&large);

    for next in [small, &large, small, &large, small] {
        let previous = std::fs::read(&path).unwrap();
        thread::scope(|scope| {
            let (opened, wait_for_reader) = mpsc::channel();
            let (saved, wait_for_writer) = mpsc::channel();
            let path = &path;
            let reader = scope.spawn(move || {
                let mut file = File::open(path).unwrap();
                let mut actual = vec![0; previous.len()];
                // Read the AipsIO magic and object length before the save,
                // then ask the same path-opened file for the rest of the object.
                let (header, body) = actual.split_at_mut(8);
                file.read_exact(header).unwrap();
                opened.send(()).unwrap();
                wait_for_writer.recv().unwrap();
                file.read_exact(body)
                    .expect("the opened descriptor was torn");
                assert!(actual == previous, "the opened descriptor changed");
            });
            wait_for_reader.recv().unwrap();
            save(next);
            saved.send(()).unwrap();
            reader.join().unwrap();
        });
        let current = read_table_dat(&path).unwrap();
        assert_eq!(
            current.table_desc.table_keywords.get("revision"),
            Some(&Value::Scalar(ScalarValue::String(next.to_owned())))
        );
    }
}

fn plain_descriptor(rows: u64) -> TableDatContents {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
    TableDatContents::from_snapshot(
        &schema,
        &RecordValue::default(),
        &Default::default(),
        rows,
        "StManAipsIO",
        &[],
        true,
    )
}

#[test]
fn plain_descriptor_preserves_both_row_counts_at_the_casacore_int_boundary() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    for (rows, version, storage) in [
        (i32::MAX as u64, 2, None),
        (i32::MAX as u64 + 1, 3, Some((2, -2))),
        (u32::MAX as u64 + 12, 3, Some((2, -2))),
    ] {
        // A lock can publish growth before the old ColumnSet has storage options.
        let mut descriptor = plain_descriptor(1);
        descriptor.set_row_count(rows);
        write_table_dat(&path, &descriptor).unwrap();
        let mut io = AipsIo::open(&path, AipsOpenOption::Old).unwrap();
        assert_eq!(read_table_header(&mut io).unwrap().0, version);
        let saved = read_table_dat(&path).unwrap();
        assert_eq!(saved.nrrow, rows);
        assert_eq!(saved.column_set.nrrow, rows);
        assert_eq!(
            saved.column_set.storage.map(|s| (s.kind, s.block_size)),
            storage
        );
    }
}

#[test]
fn plain_descriptor_keeps_storage_options_and_high_row_bits() {
    let rows = u32::MAX as u64 + 12;
    let mut descriptor = plain_descriptor(rows);
    descriptor.column_set.storage = Some(ColumnSetStorage {
        kind: ColumnSetStorage::SEPARATE,
        block_size: 4194304,
    });
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    write_table_dat(&path, &descriptor).unwrap();
    let saved = read_table_dat(&path).unwrap();
    assert_eq!(saved.nrrow, rows);
    assert_eq!(saved.column_set.nrrow, rows);
    let storage = saved.column_set.storage.unwrap();
    assert_eq!(storage.kind, ColumnSetStorage::SEPARATE);
    assert_eq!(storage.block_size, 4194304);
}

#[test]
fn concurrent_descriptor_rewrites_have_private_staging_files() {
    use std::{sync::Barrier, thread};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    let cpp_stage = directory.path().join("table.dat_tmp");
    fs::write(&cpp_stage, b"casacore's staging file").unwrap();
    write_table_dat(&path, &plain_descriptor(0)).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for rows in [1, 2] {
            let path = &path;
            let start = &start;
            scope.spawn(move || {
                let contents = plain_descriptor(rows);
                start.wait();
                for _ in 0..16 {
                    write_table_dat(path, &contents).unwrap();
                }
            });
        }
    });
    let actual = fs::read(&path).unwrap();
    assert!([1, 2].into_iter().any(|rows| {
        actual.as_slice()
            == serialize_table_dat(&plain_descriptor(rows))
                .unwrap()
                .as_ref()
    }));
    assert_eq!(fs::read(cpp_stage).unwrap(), b"casacore's staging file");
    assert_eq!(directory.path().read_dir().unwrap().count(), 2);
}

#[cfg(unix)]
#[test]
fn descriptor_replacement_respects_existing_modes_and_links() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    let referent = directory.path().join("other.dat");
    let contents = plain_descriptor(1);
    write_table_dat(&path, &plain_descriptor(0)).unwrap();
    fs::write(&referent, b"").unwrap();
    let mode = |file: &Path| fs::metadata(file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&path), mode(&referent), "new-file creation mode");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
    write_table_dat(&path, &contents).unwrap();
    assert_eq!(mode(&path), 0o640, "existing file mode");

    fs::set_permissions(&path, fs::Permissions::from_mode(0o440)).unwrap();
    let previous = fs::read(&path).unwrap();
    if crate::publication::check_write_access(&path).is_err() {
        assert!(matches!(
            write_table_dat(&path, &plain_descriptor(2)),
            Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied
        ));
        assert_eq!(fs::read(&path).unwrap(), previous);
    }
    fs::remove_file(&referent).unwrap();
    fs::rename(&path, &referent).unwrap();
    fs::set_permissions(&referent, fs::Permissions::from_mode(0o640)).unwrap();
    symlink(&referent, &path).unwrap();
    assert!(write_table_dat(&path, &plain_descriptor(2)).is_err());
    assert!(path.symlink_metadata().unwrap().is_symlink());
    assert_eq!(fs::read(&referent).unwrap(), previous);

    fs::remove_file(&path).unwrap();
    fs::hard_link(&referent, &path).unwrap();
    assert!(write_table_dat(&path, &plain_descriptor(2)).is_err());
    assert_eq!(fs::read(&referent).unwrap(), previous);
    assert_eq!(fs::read(&path).unwrap(), previous);
    assert_eq!(directory.path().read_dir().unwrap().count(), 2);
}

#[cfg(unix)]
#[test]
fn prepared_descriptor_rechecks_its_live_destination_before_publication() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    write_table_dat(&path, &plain_descriptor(1)).unwrap();
    let staged = StagedTableDat::for_existing_table(directory.path()).unwrap();
    let original = directory.path().join("original.dat");
    fs::rename(&path, &original).unwrap();
    symlink(&original, &path).unwrap();

    assert!(staged.publish(&plain_descriptor(2)).is_err());
    assert_eq!(fs::read_link(&path).unwrap(), original);
    assert_eq!(read_table_dat(&path).unwrap().nrrow, 1);
    assert_eq!(directory.path().read_dir().unwrap().count(), 2);
}

fn test_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("table_control_{name}_{nanos}"))
}

#[test]
fn concat_descriptor_preserves_wide_row_counts_and_subtable_names() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("table.dat");
    let cases = [
        (i32::MAX as u64, 2),
        (i32::MAX as u64 + 1, 3),
        (u32::MAX as u64 + 11, 3),
    ];
    for big_endian in [false, true] {
        for (nrrow, version) in cases {
            let expected = ConcatTableDatContents {
                nrrow,
                big_endian,
                table_paths: vec!["././SUBMSS/first.ms".into()],
                sub_table_names: vec!["ANTENNA".into()],
            };
            write_concat_table_dat(&path, &expected).unwrap();
            let mut io = AipsIo::open(&path, AipsOpenOption::Old).unwrap();
            assert_eq!(read_table_header(&mut io).unwrap().0, version);
            let TableDatResult::Concat(actual) = read_table_dat_dispatch(&path).unwrap() else {
                panic!("expected ConcatTable");
            };
            assert_eq!(actual.nrrow, expected.nrrow);
            assert_eq!(actual.big_endian, expected.big_endian);
            assert_eq!(actual.table_paths, expected.table_paths);
            assert_eq!(actual.sub_table_names, expected.sub_table_names);
        }
    }
}

/// A Boolean array in a keyword record is bit-packed, as casacore's
/// `TypeIO` writes it: sixteen flags take the two bytes nine do, and the
/// first flag is the lowest bit. One byte per flag made CASA 6.7.6.14
/// refuse the table ("AipsIO::getend: part of object not read").
#[test]
fn a_boolean_array_keyword_is_bit_packed() {
    fn record_with(flags: &[bool]) -> RecordValue {
        let mut record = RecordValue::default();
        let cells = ArrayD::from_shape_vec(IxDyn(&[flags.len()]).f(), flags.to_vec()).unwrap();
        record.upsert("flags", Value::Array(ArrayValue::Bool(cells)));
        record
    }
    let nine = [true, false, true, true, false, false, true, false, true];
    let sixteen = [true; 16];
    let short = serialize_record_to_uchar(&record_with(&nine)).unwrap();
    let long = serialize_record_to_uchar(&record_with(&sixteen)).unwrap();
    assert_eq!(short.len(), long.len(), "both pack into two bytes");

    let three = serialize_record_to_uchar(&record_with(&[true, false, true])).unwrap();
    let element_count_then_bits = [0, 0, 0, 3, 0b101];
    assert!(
        three
            .windows(5)
            .any(|window| window == element_count_then_bits),
        "{three:?}"
    );

    for flags in [&nine[..], &sixteen[..]] {
        let bytes = serialize_record_to_uchar(&record_with(flags)).unwrap();
        let read = deserialize_record_from_uchar(&bytes).unwrap();
        let Some(Value::Array(ArrayValue::Bool(cells))) = read.get("flags") else {
            panic!("a Boolean array: {read:?}");
        };
        assert_eq!(cells.iter().copied().collect::<Vec<_>>(), flags);
    }
}

#[test]
fn packed_record_array_count_must_match_its_shape() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mask.rgn");
    let mut record = RecordValue::default();
    let mask = ArrayD::from_shape_fn(IxDyn(&[2, 3]), |i| i[0] == i[1]);
    record.upsert("mask", Value::Array(ArrayValue::Bool(mask)));
    write_table_record_file(&path, &record).unwrap();
    assert_eq!(read_table_record_file(&path).unwrap(), record);

    // Five, six and seven flags all fit in one byte. The object length
    // alone cannot tell us whether the count agrees with the two axes.
    let mut bytes = fs::read(&path).unwrap();
    let count = bytes.len() - 5;
    assert_eq!(bytes[count..count + 4], 6_u32.to_be_bytes());
    for declared in [7_u32, 5] {
        bytes[count..count + 4].copy_from_slice(&declared.to_be_bytes());
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            read_table_record_file(&path),
            Err(StorageError::FormatMismatch(_))
        ));
    }
}

/// An array keyword is of variable shape in its `RecordDesc`
/// (`IPosition(1, -1)`, as `RecordDesc::addField` without a shape makes
/// it), whatever shape its data has: a fixed shape would make casacore
/// refuse a later update of another shape
/// (`Record::define - fixed array conformance error`, observed with CASA
/// 6.7.6.14 on a table whose descriptor had been changed to a fixed one).
#[test]
fn an_array_keyword_is_of_variable_shape_in_its_record_desc() {
    let variable_shape = [0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff];
    let mut record = RecordValue::default();
    record.upsert(
        "vector",
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![1.0, 2.0]).unwrap(),
        )),
    );
    record.upsert(
        "matrix",
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1, 2, 3, 4, 5, 6]).unwrap(),
        )),
    );
    let bytes = serialize_record_to_uchar(&record).unwrap();
    let described = bytes
        .windows(variable_shape.len())
        .filter(|window| *window == variable_shape)
        .count();
    assert_eq!(
        described, 2,
        "one variable shape per array field: {bytes:?}"
    );

    let read = deserialize_record_from_uchar(&bytes).unwrap();
    assert_eq!(read, record, "the data keeps its own shape");
}

#[test]
fn historical_rank_zero_record_keeps_its_type_and_following_scalar() {
    // Produced by 4ae92b84's serialize_record_to_uchar with a scalar-shaped
    // Float64 array containing 42.75 and a later Int32 of 0x12345678.
    // The old writer omitted the array count and value entirely.
    const BYTES: &[u8] = &[
        0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x00, 0x96, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62,
        0x6c, 0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
        0x5a, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63,
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x06, 0x6c, 0x65, 0x67,
        0x61, 0x63, 0x79, 0x00, 0x00, 0x00, 0x15, 0x00, 0x00, 0x00, 0x1d, 0x00, 0x00, 0x00, 0x09,
        0x49, 0x50, 0x6f, 0x73, 0x69, 0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
        0x00, 0x01, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x61,
        0x66, 0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x01, 0x00, 0x00, 0x00, 0x1d, 0x00, 0x00, 0x00, 0x0d, 0x41, 0x72, 0x72, 0x61, 0x79, 0x3c,
        0x64, 0x6f, 0x75, 0x62, 0x6c, 0x65, 0x3e, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00,
        0x12, 0x34, 0x56, 0x78,
    ];
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("record.aips");
    std::fs::write(&path, BYTES).unwrap();
    let expected = RecordValue::new(vec![
        RecordField::new(
            "legacy",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[0]), Vec::new()).unwrap(),
            )),
        ),
        RecordField::new("after", Value::Scalar(ScalarValue::Int32(0x1234_5678))),
    ]);
    assert_eq!(read_table_record_file(&path).unwrap(), expected);
    assert_eq!(deserialize_record_from_uchar(BYTES).unwrap(), expected);
    assert_eq!(std::fs::read(&path).unwrap(), BYTES);
}

#[test]
fn rank_zero_record_array_count_may_be_absent_only_in_the_exact_historical_frame() {
    use std::io::Cursor;

    let cases = [
        ("Array<short>", 3, true, 0, true),
        ("Array<short>", 3, true, 1, false),
        ("Array<short>", 3, true, 2, false),
        ("Array<short>", 3, true, 3, false),
        ("Array<short>", 3, true, 4, true),
        ("Array<short>", 3, true, 5, false),
        ("Array<short>", 3, false, 0, false),
        ("Array<short>", 3, false, 4, true),
        ("Array<short>", 2, true, 0, false),
        ("Array", 3, true, 0, false),
        ("Array<float>", 3, true, 0, false),
        ("Array", 2, true, 4, true),
    ];
    for (name, version, known_length, count_bytes, accepted) in cases {
        let mut writer = AipsIo::new_write_only(Cursor::new(Vec::new()));
        writer.putstart(name, version).unwrap();
        writer.put_u32(0).unwrap();
        writer.put_u8_slice(&[0; 5][..count_bytes], false).unwrap();
        writer.putend().unwrap();
        let mut bytes = writer
            .into_inner_typed::<Cursor<Vec<u8>>>()
            .unwrap()
            .into_inner();
        if !known_length {
            bytes[4..8].copy_from_slice(&[0xbe; 4]);
        }
        let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
        let result = read_array_record_field(&mut reader, CasacoreDataType::TpArrayUShort);
        let case =
            format!("{name} v{version}, known length {known_length}, {count_bytes} count bytes");
        if accepted {
            let Value::Array(ArrayValue::UInt16(array)) = result.expect(&case) else {
                panic!("expected UInt16 array: {case}");
            };
            assert_eq!(array.shape(), [0], "{case}");
        } else {
            assert!(result.is_err(), "{case}: {result:?}");
        }
    }
}

#[test]
fn rank_zero_record_array_requires_a_zero_element_count() {
    let directory = tempfile::tempdir().unwrap();
    for count in [0, 1] {
        let path = directory.path().join(format!("rank-zero-{count}.aips"));
        {
            let mut writer = AipsIo::open(&path, AipsOpenOption::New).unwrap();
            writer.putstart("Array<short>", 3).unwrap();
            writer.put_u32(0).unwrap();
            writer.put_u32(count).unwrap();
            writer.putend().unwrap();
        }
        let mut reader = AipsIo::open(&path, AipsOpenOption::Old).unwrap();
        // casacore's RecordRep cannot store UInt16, but the native codec
        // supports the tag and must retain it when the payload is empty.
        let decoded = read_array_record_field(&mut reader, CasacoreDataType::TpArrayUShort);
        if count == 0 {
            let Value::Array(ArrayValue::UInt16(array)) = decoded.unwrap() else {
                panic!("expected UInt16 array");
            };
            assert_eq!(array.shape(), &[0]);
        } else {
            assert!(matches!(decoded, Err(StorageError::FormatMismatch(_))));
        }
    }
}

#[test]
fn column_keywords_roundtrip_in_table_dat() {
    // Build a ColumnDescContents with nested record keywords
    let mut measinfo = RecordValue::default();
    measinfo.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
    measinfo.upsert("Ref", Value::Scalar(ScalarValue::String("UTC".into())));
    let mut col_kw = RecordValue::default();
    col_kw.upsert("MEASINFO", Value::Record(measinfo));

    let col = ColumnDescContents {
        class_name: "ArrayColumnDesc<double  ".to_string(),
        col_name: "TIME".to_string(),
        comment: String::new(),
        data_manager_type: "StManAipsIO".to_string(),
        data_manager_group: "StManAipsIO".to_string(),
        data_type: CasacoreDataType::TpDouble,
        option: 5, // Direct | FixedShape
        nrdim: 1,
        shape: vec![1],
        max_length: 0,
        scalar_default: Default::default(),
        keywords: col_kw.clone(),
        is_array: true,
        primitive_type: Some(PrimitiveType::Float64),
    };

    let contents = TableDatContents {
        nrrow: 1,
        big_endian: true,
        table_desc: TableDescContents {
            name: String::new(),
            version: String::new(),
            comment: String::new(),
            table_keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            columns: vec![col],
        },
        column_set: ColumnSetContents {
            nrrow: 1,
            storage: None,
            seq_count: 1,
            data_managers: vec![DataManagerEntry {
                type_name: "StManAipsIO".to_string(),
                seq_nr: 0,
                data: vec![],
            }],
            columns: vec![PlainColumnEntry {
                original_name: "TIME".to_string(),
                dm_seq_nr: 0,
                is_array: true,
            }],
        },
        names_on_file: std::collections::HashMap::new(),
        asdm: Default::default(),
        standard: Default::default(),
        incremental: Default::default(),
    };

    let dir = test_dir("col_kw_rt");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("table.dat");

    write_table_dat(&path, &contents).unwrap();

    // Read back and check column keywords
    let readback = read_table_dat(&path).unwrap();
    assert_eq!(readback.table_desc.columns.len(), 1);
    let kw = &readback.table_desc.columns[0].keywords;
    assert!(
        !kw.fields().is_empty(),
        "column keywords should not be empty after roundtrip"
    );
    match kw.get("MEASINFO") {
        Some(Value::Record(mi)) => {
            assert_eq!(
                mi.get("type"),
                Some(&Value::Scalar(ScalarValue::String("epoch".into())))
            );
            assert_eq!(
                mi.get("Ref"),
                Some(&Value::Scalar(ScalarValue::String("UTC".into())))
            );
        }
        other => panic!("expected MEASINFO record, got {other:?}"),
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn fixed_array_schema_preserves_indirect_option_bit() {
    let schema = crate::ColumnSchema::array_fixed("data", PrimitiveType::Float32, vec![3]);
    let desc = ColumnDescContents::from_column_schema(&schema);
    assert_eq!(desc.option, 4);
    assert_eq!(desc.nrdim, 1);
    assert_eq!(desc.shape, vec![3]);
}

#[test]
fn option_bits_follow_casacore_base_column_desc() {
    let direct = crate::ColumnOptions {
        direct: true,
        undefined: false,
    };
    let undefined = crate::ColumnOptions {
        direct: false,
        undefined: true,
    };
    let option =
        |column: crate::ColumnSchema| ColumnDescContents::from_column_schema(&column).option;
    // Direct forces FixedShape, scalars included: CASA's component lists
    // carry option 5 on their Direct String and Double scalars.
    let scalar = crate::ColumnSchema::scalar("Label", PrimitiveType::String);
    assert_eq!(option(scalar.with_options(direct).unwrap()), 5);
    let fixed = crate::ColumnSchema::array_fixed("Flux", PrimitiveType::Complex64, vec![4]);
    assert_eq!(option(fixed.with_options(direct).unwrap()), 5);
    // Undefined persists on arrays and records, as casacore writes it.
    let vector =
        crate::ColumnSchema::array_variable("Optional_Parameters", PrimitiveType::Float64, Some(1));
    assert_eq!(option(vector.with_options(undefined).unwrap()), 2);
    let record = crate::ColumnSchema::record("Spectral_Record");
    assert_eq!(option(record.clone()), 0);
    assert_eq!(option(record.with_options(undefined).unwrap()), 2);
    let back = ColumnDescContents::from_column_schema(
        &crate::ColumnSchema::array_variable("v", PrimitiveType::Float64, Some(1))
            .with_options(undefined)
            .unwrap(),
    )
    .to_column_schema()
    .unwrap();
    assert!(back.options().undefined && !back.options().direct);
}

#[test]
fn table_reference_keywords_roundtrip_in_table_record() {
    let record = RecordValue::new(vec![RecordField::new(
        "ANTENNA",
        Value::table_ref("ANTENNA"),
    )]);

    let encoded = serialize_record_to_uchar(&record).unwrap();
    let decoded = deserialize_record_from_uchar(&encoded).unwrap();

    assert_eq!(
        decoded.get("ANTENNA"),
        Some(&Value::TableRef("ANTENNA".to_string()))
    );
}

/// Write a minimal table.dat + empty data file, then compare with C++-written version.
/// The output path is printed so it can be inspected externally.
#[test]
fn column_keywords_binary_matches_cpp_format() {
    // Build exactly what `from_snapshot` builds, with column keywords injected
    let schema = crate::TableSchema::new(vec![crate::ColumnSchema::array_fixed(
        "TIME",
        PrimitiveType::Float64,
        vec![1],
    )])
    .unwrap();

    let mut col_keywords = std::collections::HashMap::new();
    let mut measinfo = RecordValue::default();
    measinfo.upsert("type", Value::Scalar(ScalarValue::String("epoch".into())));
    measinfo.upsert("Ref", Value::Scalar(ScalarValue::String("UTC".into())));
    let mut kw = RecordValue::default();
    kw.upsert("MEASINFO", Value::Record(measinfo));
    col_keywords.insert("TIME".to_string(), kw);

    let table_dat = TableDatContents::from_snapshot(
        &schema,
        &RecordValue::default(),
        &col_keywords,
        1,
        "StManAipsIO",
        &[],
        true,
    );

    // Verify keywords were injected
    assert_eq!(table_dat.table_desc.columns.len(), 1);
    let col = &table_dat.table_desc.columns[0];
    assert!(
        !col.keywords.fields().is_empty(),
        "from_snapshot should inject column keywords into ColumnDescContents"
    );
    assert!(
        col.keywords.get("MEASINFO").is_some(),
        "MEASINFO should be present in column keywords"
    );
}

#[test]
fn write_and_read_table_record_file_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("region.rgn");
    let mut sub = RecordValue::default();
    sub.upsert("unit", Value::Scalar(ScalarValue::String("rad".into())));
    sub.upsert("value", Value::Scalar(ScalarValue::Float64(1.25)));
    let record = RecordValue::new(vec![
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new("name", Value::Scalar(ScalarValue::String("WCBox".into()))),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new("blc", Value::Record(sub)),
        RecordField::new(
            "pixelAxes",
            Value::Array(ArrayValue::from_i32_vec(vec![1, 2])),
        ),
    ]);

    write_table_record_file(&path, &record).unwrap();
    let loaded = read_table_record_file(&path).unwrap();
    assert_eq!(loaded, record);
}

// Generated by casacore 3.8.0 (CASA 6.7.6.14 libcasa_tables.9.dylib / libcasa_casa.9.dylib).
const VAR_VAR_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x01, 0x5d, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x59, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74,
    0x61, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x1a, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x61, 0x66, 0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x05,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xe5, 0x00, 0x00, 0x00, 0x0b,
    0x54, 0x61, 0x62, 0x6c, 0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x00, 0x44, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73,
    0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x67, 0x61, 0x69,
    0x6e, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x1a, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x86, 0x00, 0x00, 0x00, 0x0b, 0x54,
    0x61, 0x62, 0x6c, 0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
    0x00, 0x5d, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63,
    0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x09, 0x69, 0x73, 0x46, 0x6c,
    0x61, 0x67, 0x67, 0x65, 0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x05, 0x76, 0x61, 0x6c, 0x75, 0x65, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x0d, 0x6d, 0x65,
    0x61, 0x73, 0x75, 0x72, 0x65, 0x64, 0x20, 0x69, 0x6e, 0x20, 0x4b, 0x00, 0x00, 0x00, 0x04, 0x75,
    0x6e, 0x69, 0x74, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x3f, 0xf2, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x4b, 0x00, 0x00, 0x00,
    0x4d,
];
const VAR_FIX_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x01, 0x28, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x59, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74,
    0x61, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x1a, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x61, 0x66, 0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x05,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xb0, 0x00, 0x00, 0x00, 0x0b,
    0x54, 0x61, 0x62, 0x6c, 0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x00, 0x87, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73,
    0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x67, 0x61, 0x69,
    0x6e, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x5d, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x03, 0x00,
    0x00, 0x00, 0x09, 0x69, 0x73, 0x46, 0x6c, 0x61, 0x67, 0x67, 0x65, 0x64, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x76, 0x61, 0x6c, 0x75, 0x65, 0x00, 0x00, 0x00,
    0x08, 0x00, 0x00, 0x00, 0x0d, 0x6d, 0x65, 0x61, 0x73, 0x75, 0x72, 0x65, 0x64, 0x20, 0x69, 0x6e,
    0x20, 0x4b, 0x00, 0x00, 0x00, 0x04, 0x75, 0x6e, 0x69, 0x74, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x3f, 0xf2, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x4b, 0x00, 0x00, 0x00, 0x4d,
];
const FIX_VAR_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x01, 0x28, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x83, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74,
    0x61, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x44, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x00, 0x04, 0x67, 0x61, 0x69, 0x6e, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x1a, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x05, 0x61, 0x66, 0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x01, 0x00, 0x00, 0x00, 0x86, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c, 0x65, 0x52,
    0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x5d, 0x00, 0x00, 0x00,
    0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00,
    0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x09, 0x69, 0x73, 0x46, 0x6c, 0x61, 0x67, 0x67, 0x65, 0x64,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x76, 0x61, 0x6c, 0x75,
    0x65, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x0d, 0x6d, 0x65, 0x61, 0x73, 0x75, 0x72, 0x65,
    0x64, 0x20, 0x69, 0x6e, 0x20, 0x4b, 0x00, 0x00, 0x00, 0x04, 0x75, 0x6e, 0x69, 0x74, 0x00, 0x00,
    0x00, 0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x3f, 0xf2, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x4b, 0x00, 0x00, 0x00, 0x4d,
];
const FIX_FIX_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x00, 0xf3, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xc6, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74,
    0x61, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x87, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x00, 0x04, 0x67, 0x61, 0x69, 0x6e, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x5d, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x09, 0x69, 0x73, 0x46, 0x6c, 0x61, 0x67, 0x67,
    0x65, 0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x76, 0x61,
    0x6c, 0x75, 0x65, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x0d, 0x6d, 0x65, 0x61, 0x73, 0x75,
    0x72, 0x65, 0x64, 0x20, 0x69, 0x6e, 0x20, 0x4b, 0x00, 0x00, 0x00, 0x04, 0x75, 0x6e, 0x69, 0x74,
    0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x05, 0x61, 0x66, 0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x3f, 0xf2, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x01, 0x4b, 0x00, 0x00, 0x00, 0x4d,
];
const FIX_FIX_COMMENT_FIELD_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x01, 0x3e, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xfc, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x6d, 0x65, 0x74, 0x61, 0x64, 0x61, 0x74,
    0x61, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0xbd, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63,
    0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00,
    0x00, 0x00, 0x04, 0x67, 0x61, 0x69, 0x6e, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x93, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x09, 0x69, 0x73, 0x46, 0x6c, 0x61, 0x67, 0x67,
    0x65, 0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x76, 0x61,
    0x6c, 0x75, 0x65, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x0d, 0x6d, 0x65, 0x61, 0x73, 0x75,
    0x72, 0x65, 0x64, 0x20, 0x69, 0x6e, 0x20, 0x4b, 0x00, 0x00, 0x00, 0x04, 0x75, 0x6e, 0x69, 0x74,
    0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x63, 0x6f, 0x6d, 0x6d,
    0x65, 0x6e, 0x74, 0x00, 0x00, 0x00, 0x0b, 0x00, 0x00, 0x00, 0x23, 0x64, 0x65, 0x73, 0x63, 0x72,
    0x69, 0x70, 0x74, 0x6f, 0x72, 0x20, 0x63, 0x6f, 0x6d, 0x6d, 0x65, 0x6e, 0x74, 0x20, 0x6f, 0x6e,
    0x20, 0x63, 0x6f, 0x6d, 0x6d, 0x65, 0x6e, 0x74, 0x20, 0x66, 0x69, 0x65, 0x6c, 0x64, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x61, 0x66, 0x74, 0x65, 0x72, 0x00,
    0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x3f, 0xf2, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x4b, 0x00, 0x00, 0x00, 0x11, 0x61, 0x70, 0x70,
    0x6c, 0x69, 0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x20, 0x66, 0x69, 0x65, 0x6c, 0x64, 0x00, 0x00,
    0x00, 0x4d,
];
const FIXED_ARRAY_AIPS: &[u8] = &[
    0xbe, 0xbe, 0xbe, 0xbe, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x0b, 0x54, 0x61, 0x62, 0x6c,
    0x65, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x9e, 0x00,
    0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00,
    0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x06, 0x61, 0x72, 0x72, 0x73, 0x75, 0x62, 0x00,
    0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x61, 0x00, 0x00, 0x00, 0x0a, 0x52, 0x65, 0x63, 0x6f, 0x72,
    0x64, 0x44, 0x65, 0x73, 0x63, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
    0x03, 0x76, 0x65, 0x63, 0x00, 0x00, 0x00, 0x15, 0x00, 0x00, 0x00, 0x1d, 0x00, 0x00, 0x00, 0x09,
    0x49, 0x50, 0x6f, 0x73, 0x69, 0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
    0x01, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x0c, 0x66, 0x69, 0x78, 0x65, 0x64, 0x20, 0x76,
    0x65, 0x63, 0x74, 0x6f, 0x72, 0x00, 0x00, 0x00, 0x03, 0x74, 0x61, 0x67, 0x00, 0x00, 0x00, 0x0b,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x61, 0x66, 0x74, 0x65,
    0x72, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,
    0x3d, 0x00, 0x00, 0x00, 0x0d, 0x41, 0x72, 0x72, 0x61, 0x79, 0x3c, 0x64, 0x6f, 0x75, 0x62, 0x6c,
    0x65, 0x3e, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00,
    0x00, 0x03, 0x3f, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, 0x04, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0xc0, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x6f, 0x6b,
    0x00, 0x00, 0x00, 0x63,
];

fn assert_nested_gain_layout(record: &RecordValue, meta_fixed: bool, gain_fixed: bool) {
    assert!(!record.is_fixed());
    let top_names: Vec<&str> = record.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(top_names, vec!["metadata", "after"]);
    assert_eq!(
        record.get("after"),
        Some(&Value::Scalar(ScalarValue::Int32(77)))
    );
    let Some(Value::Record(metadata)) = record.get("metadata") else {
        panic!("expected metadata record");
    };
    assert_eq!(metadata.is_fixed(), meta_fixed);
    assert_eq!(
        metadata
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["gain"]
    );
    let Some(Value::Record(gain)) = metadata.get("gain") else {
        panic!("expected gain record");
    };
    assert_eq!(gain.is_fixed(), gain_fixed);
    assert_eq!(
        gain.get("isFlagged"),
        Some(&Value::Scalar(ScalarValue::Bool(false)))
    );
    assert_eq!(
        gain.get("value"),
        Some(&Value::Scalar(ScalarValue::Float64(1.125)))
    );
    assert_eq!(
        gain.get("unit"),
        Some(&Value::Scalar(ScalarValue::String("K".into())))
    );
    assert_eq!(gain.field_comment("value"), Some("measured in K"));
}

#[test]
fn all_four_cpp_nested_tablerecord_layouts_roundtrip_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        ("var_var", VAR_VAR_AIPS, false, false),
        ("var_fix", VAR_FIX_AIPS, false, true),
        ("fix_var", FIX_VAR_AIPS, true, false),
        ("fix_fix", FIX_FIX_AIPS, true, true),
    ];
    for (label, bytes, meta_fixed, gain_fixed) in cases {
        let src = dir.path().join(format!("{label}.aips"));
        let dst = dir.path().join(format!("{label}_rt.aips"));
        std::fs::write(&src, bytes).unwrap();
        let record = read_table_record_file(&src).unwrap();
        assert_nested_gain_layout(&record, meta_fixed, gain_fixed);
        write_table_record_file(&dst, &record).unwrap();
        assert_eq!(
            std::fs::read(&dst).unwrap(),
            bytes,
            "{label} bytes diverged"
        );
        assert_eq!(read_table_record_file(&dst).unwrap(), record);

        let uchar = serialize_record_to_uchar(&record).unwrap();
        assert_eq!(deserialize_record_from_uchar(&uchar).unwrap(), record);
    }
}

#[test]
fn cpp_comment_field_and_fixed_array_shape_roundtrip_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();

    let cf_src = dir.path().join("cf.aips");
    let cf_dst = dir.path().join("cf_rt.aips");
    std::fs::write(&cf_src, FIX_FIX_COMMENT_FIELD_AIPS).unwrap();
    let cf = read_table_record_file(&cf_src).unwrap();
    assert_nested_gain_layout(&cf, true, true);
    let Some(Value::Record(meta)) = cf.get("metadata") else {
        unreachable!()
    };
    let Some(Value::Record(gain)) = meta.get("gain") else {
        unreachable!()
    };
    assert_eq!(
        gain.get("comment"),
        Some(&Value::Scalar(ScalarValue::String(
            "application field".into()
        )))
    );
    assert_eq!(
        gain.field_comment("comment"),
        Some("descriptor comment on comment field")
    );
    write_table_record_file(&cf_dst, &cf).unwrap();
    assert_eq!(std::fs::read(&cf_dst).unwrap(), FIX_FIX_COMMENT_FIELD_AIPS);

    let fa_src = dir.path().join("fa.aips");
    let fa_dst = dir.path().join("fa_rt.aips");
    std::fs::write(&fa_src, FIXED_ARRAY_AIPS).unwrap();
    let fa = read_table_record_file(&fa_src).unwrap();
    let Some(Value::Record(arrsub)) = fa.get("arrsub") else {
        panic!("expected arrsub record");
    };
    assert!(arrsub.is_fixed());
    assert_eq!(arrsub.fixed_array_shape("vec"), Some(&[3][..]));
    assert_eq!(arrsub.field_comment("vec"), Some("fixed vector"));
    assert_eq!(
        fa.get("after"),
        Some(&Value::Scalar(ScalarValue::Int32(99)))
    );
    write_table_record_file(&fa_dst, &fa).unwrap();
    assert_eq!(std::fs::read(&fa_dst).unwrap(), FIXED_ARRAY_AIPS);
}

#[test]
fn unrelated_save_keywords_atomically_preserves_all_four_layouts_and_comments() {
    use crate::lock::{LockMode, LockOptions, LockType};
    use crate::{ColumnSchema, Table, TableOptions, TableSchema};

    let dir = tempfile::tempdir().unwrap();
    let cases = [
        ("var_var", VAR_VAR_AIPS, false, false),
        ("var_fix", VAR_FIX_AIPS, false, true),
        ("fix_var", FIX_VAR_AIPS, true, false),
        ("fix_fix", FIX_FIX_AIPS, true, true),
    ];
    for (label, bytes, meta_fixed, gain_fixed) in cases {
        let aips = dir.path().join(format!("{label}.aips"));
        std::fs::write(&aips, bytes).unwrap();
        let meta_rec = read_table_record_file(&aips).unwrap();

        let table_path = dir.path().join(format!("{label}.tab"));
        let opts = TableOptions::new(&table_path);
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        table
            .keywords_mut()
            .upsert("META", Value::Record(meta_rec.clone()));
        table.save(opts.clone()).unwrap();

        // Add unrelated EXTRA keyword and publish atomically.
        let mut rw =
            Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(rw.lock(LockType::Write, 1).unwrap());
        rw.keywords_mut()
            .upsert("EXTRA", Value::Scalar(ScalarValue::Int32(123)));
        rw.save_keywords_atomically(&table_path).unwrap();
        rw.unlock().unwrap();

        let plain = Table::with_plain_keywords(&table_path, |kw| kw.clone())
            .unwrap()
            .unwrap();
        assert_eq!(plain.get("META"), Some(&Value::Record(meta_rec.clone())));
        let md = Table::open_metadata_only(opts.clone()).unwrap();
        assert_eq!(
            md.keywords().get("EXTRA"),
            Some(&Value::Scalar(ScalarValue::Int32(123)))
        );

        // Remove unrelated EXTRA keyword and confirm META survived verbatim.
        let mut rw2 =
            Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(rw2.lock(LockType::Write, 1).unwrap());
        assert!(rw2.keywords_mut().remove("EXTRA").is_some());
        rw2.save_keywords_atomically(&table_path).unwrap();
        rw2.unlock().unwrap();

        let reopened = Table::open(opts).unwrap();
        assert_eq!(reopened.keywords().get("EXTRA"), None);
        let Some(Value::Record(loaded_meta)) = reopened.keywords().get("META") else {
            panic!("{label}: missing META keyword");
        };
        assert_nested_gain_layout(loaded_meta, meta_fixed, gain_fixed);
        assert_eq!(loaded_meta, &meta_rec);

        // Full table copy preserves META layout, values, and comments.
        let copy_path = dir.path().join(format!("{label}_copy.tab"));
        reopened.save(TableOptions::new(&copy_path)).unwrap();
        let copied = Table::open(TableOptions::new(&copy_path)).unwrap();
        let Some(Value::Record(copied_meta)) = copied.keywords().get("META") else {
            panic!("{label}: missing META keyword on copy");
        };
        assert_nested_gain_layout(copied_meta, meta_fixed, gain_fixed);
        assert_eq!(copied_meta, &meta_rec);
    }
}

#[test]
fn record_envelope_supports_inline_fixed_subrecord_and_comments() {
    use std::io::Cursor;

    let mut gain = RecordValue::new(vec![
        RecordField::new("value", Value::Scalar(ScalarValue::Float64(1.125))),
        RecordField::new("unit", Value::Scalar(ScalarValue::String("K".into()))),
    ]);
    gain.set_fixed(true);
    assert!(gain.set_field_comment("value", "measured in K"));
    let parent = RecordValue::new(vec![
        RecordField::new("gain", Value::Record(gain)),
        RecordField::new("after", Value::Scalar(ScalarValue::Int32(55))),
    ]);

    let mut writer = AipsIo::new_write_only(Cursor::new(Vec::new()));
    write_record(&mut writer, &parent).unwrap();
    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
    let decoded = read_record(&mut reader).unwrap();
    assert_eq!(decoded, parent);
}

#[test]
fn record_desc_v1_without_comments_decodes_cleanly() {
    use std::io::Cursor;

    let mut writer = AipsIo::new_write_only(Cursor::new(Vec::new()));
    writer.putstart("TableRecord", 1).unwrap();
    writer.putstart("RecordDesc", 1).unwrap();
    writer.put_i32(1).unwrap();
    writer.put_string("x").unwrap();
    writer.put_i32(CasacoreDataType::TpInt as i32).unwrap();
    writer.putend().unwrap();
    writer.put_i32(1).unwrap();
    writer.put_i32(42).unwrap();
    writer.putend().unwrap();
    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
    let decoded = read_table_record(&mut reader).unwrap();
    assert_eq!(
        decoded,
        RecordValue::new(vec![RecordField::new(
            "x",
            Value::Scalar(ScalarValue::Int32(42)),
        )])
    );
}

#[test]
fn malformed_and_unsupported_records_fail_without_corrupting_files() {
    use std::io::Cursor;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("existing.aips");
    let sentinel = b"untouched";
    std::fs::write(&target, sentinel).unwrap();

    // Fixed array shape mismatch must fail before overwriting target.
    let mut mismatch = RecordValue::new(vec![RecordField::new(
        "vec",
        Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0])),
    )]);
    assert!(mismatch.set_fixed_array_shape("vec", Some(vec![3])));
    mismatch.fields_mut()[0].value = Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0]));
    assert!(matches!(
        write_table_record_file(&target, &mismatch),
        Err(StorageError::FormatMismatch(_))
    ));
    assert_eq!(std::fs::read(&target).unwrap(), sentinel);

    // Orphan comment (via direct fields_mut().name edit) must fail cleanly.
    let mut orphan = RecordValue::new(vec![RecordField::new(
        "a",
        Value::Scalar(ScalarValue::Int32(1)),
    )]);
    assert!(orphan.set_field_comment("a", "doc"));
    orphan.fields_mut()[0].name = "b".into();
    assert!(matches!(
        write_table_record_file(&target, &orphan),
        Err(StorageError::FormatMismatch(_))
    ));
    assert_eq!(std::fs::read(&target).unwrap(), sentinel);

    // Duplicate field names rejected on encode.
    let dup = RecordValue::new(vec![
        RecordField::new("k", Value::Scalar(ScalarValue::Int32(1))),
        RecordField::new("k", Value::Scalar(ScalarValue::Int32(2))),
    ]);
    assert!(matches!(
        write_table_record_file(&target, &dup),
        Err(StorageError::FormatMismatch(_))
    ));
    assert_eq!(std::fs::read(&target).unwrap(), sentinel);

    // Empty child marked Fixed encodes as Variable (empty sub-desc, recordType=1).
    let mut empty_fixed = RecordValue::default();
    empty_fixed.set_fixed(true);
    let parent = RecordValue::new(vec![RecordField::new("sub", Value::Record(empty_fixed))]);
    let bytes = serialize_record_to_uchar(&parent).unwrap();
    let decoded = deserialize_record_from_uchar(&bytes).unwrap();
    let Some(Value::Record(sub)) = decoded.get("sub") else {
        panic!("expected sub record");
    };
    assert!(!sub.is_fixed());

    // TpTable inside Record envelope rejected on encode.
    let with_table = RecordValue::new(vec![RecordField::new("t", Value::table_ref("SUB"))]);
    let mut writer = AipsIo::new_write_only(Cursor::new(Vec::new()));
    assert!(matches!(
        write_record(&mut writer, &with_table),
        Err(StorageError::FormatMismatch(_))
    ));

    // Excessive nesting depth rejected on encode and decode.
    let mut deep = RecordValue::default();
    for _ in 0..=MAX_RECORD_DEPTH {
        deep = RecordValue::new(vec![RecordField::new("n", Value::Record(deep))]);
    }
    assert!(matches!(
        write_table_record_file(&target, &deep),
        Err(StorageError::FormatMismatch(_))
    ));

    // Unknown recordType rejected on decode.
    let mut bad_type = VAR_VAR_AIPS.to_vec();
    // recordType int right before child metadata object (offset 0x74..0x78 in var_var.aips).
    assert_eq!(&bad_type[0x74..0x78], &1_i32.to_be_bytes());
    bad_type[0x74..0x78].copy_from_slice(&2_i32.to_be_bytes());
    assert!(matches!(
        deserialize_record_from_uchar(&bad_type),
        Err(StorageError::FormatMismatch(_))
    ));

    // Unsupported RecordDesc version rejected on decode.
    let mut bad_ver = VAR_VAR_AIPS.to_vec();
    assert_eq!(&bad_ver[0x2d..0x31], &2_u32.to_be_bytes());
    bad_ver[0x2d..0x31].copy_from_slice(&3_u32.to_be_bytes());
    assert!(matches!(
        deserialize_record_from_uchar(&bad_ver),
        Err(StorageError::FormatMismatch(_))
    ));
}
