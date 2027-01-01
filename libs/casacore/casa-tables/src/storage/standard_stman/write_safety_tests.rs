// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for StandardStMan write, string-array, index, append,
//! array-update, and fixed-array safety contracts (#3394).

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};

use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use ndarray::{ArrayD, IxDyn};

use super::*;
use crate::{
    ColumnOptions, ColumnSchema, DataManagerKind, EndianFormat, Table, TableOptions, TableSchema,
};

fn direct_opts() -> ColumnOptions {
    ColumnOptions {
        direct: true,
        undefined: false,
    }
}

#[test]
fn f1_string_arrays_with_max_length_use_string_buckets_and_enforce_limit() {
    for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("str_arr_max");
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("DIR_MAX", PrimitiveType::String, vec![2])
                .with_options(direct_opts())
                .unwrap()
                .with_max_length(6),
            ColumnSchema::array_fixed("IND_FIXED_MAX", PrimitiveType::String, vec![2])
                .with_max_length(6),
            ColumnSchema::array_variable("IND_VAR_MAX2", PrimitiveType::String, Some(1))
                .with_max_length(2),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema.clone());
        // 10 rows exercises row_in_bucket >= 8, which previously panicked OOB
        // when max_length=2 allocated 2 bytes/row while writing 8-byte offsets.
        for r in 0..10usize {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new(
                        "DIR_MAX",
                        Value::Array(ArrayValue::String(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec![format!("d{r}"), "xy".into()])
                                .unwrap(),
                        )),
                    ),
                    RecordField::new(
                        "IND_FIXED_MAX",
                        Value::Array(ArrayValue::String(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec![format!("f{r}"), "z".into()])
                                .unwrap(),
                        )),
                    ),
                    RecordField::new(
                        "IND_VAR_MAX2",
                        Value::Array(ArrayValue::String(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec!["a".into(), format!("{r}")])
                                .unwrap(),
                        )),
                    ),
                ]))
                .unwrap();
        }
        table
            .save(
                TableOptions::new(&path)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_endian_format(endian),
            )
            .expect("save string arrays with max_length");
        // String arrays never create a StManArrayFile (.f0i).
        assert!(
            !path.join("table.f0i").exists(),
            "string arrays must use string buckets, not table.f0i"
        );
        let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
        for r in 0..10usize {
            assert_eq!(
                reopened
                    .column_accessor("DIR_MAX")
                    .unwrap()
                    .array_cell(r)
                    .unwrap(),
                &ArrayValue::String(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![format!("d{r}"), "xy".into()])
                        .unwrap()
                )
            );
            assert_eq!(
                reopened
                    .column_accessor("IND_FIXED_MAX")
                    .unwrap()
                    .array_cell(r)
                    .unwrap(),
                &ArrayValue::String(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![format!("f{r}"), "z".into()]).unwrap()
                )
            );
            assert_eq!(
                reopened
                    .column_accessor("IND_VAR_MAX2")
                    .unwrap()
                    .array_cell(r)
                    .unwrap(),
                &ArrayValue::String(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec!["a".into(), format!("{r}")]).unwrap()
                )
            );
        }

        // Element exceeding max_length must be rejected.
        let bad_dir = tempfile::tempdir().unwrap();
        let mut bad_table = Table::with_schema(schema);
        bad_table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "DIR_MAX",
                    Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec!["1234567".into(), "xy".into()])
                            .unwrap(),
                    )),
                ),
                RecordField::new(
                    "IND_FIXED_MAX",
                    Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec!["ok".into(), "ok".into()])
                            .unwrap(),
                    )),
                ),
                RecordField::new(
                    "IND_VAR_MAX2",
                    Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(IxDyn(&[1]), vec!["ok".into()]).unwrap(),
                    )),
                ),
            ]))
            .unwrap();
        assert!(
            bad_table
                .save(
                    TableOptions::new(bad_dir.path().join("bad"))
                        .with_data_manager(DataManagerKind::StandardStMan)
                        .with_endian_format(endian),
                )
                .is_err()
        );
    }
}

#[test]
fn f2_fixed_scalar_string_rejects_over_length_and_preserves_utf8() {
    let dir = tempfile::tempdir().unwrap();
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("FIXED", PrimitiveType::String).with_max_length(6),
    ])
    .unwrap();

    // 7-byte UTF-8 string ("aaaaa" + 2-byte "é") must be rejected, not sliced mid-codepoint.
    let mut bad = Table::with_schema(schema.clone());
    bad.add_row(RecordValue::new(vec![RecordField::new(
        "FIXED",
        Value::Scalar(ScalarValue::String("aaaaaé".into())),
    )]))
    .unwrap();
    assert!(
        bad.save(
            TableOptions::new(dir.path().join("bad"))
                .with_data_manager(DataManagerKind::StandardStMan),
        )
        .is_err()
    );

    // Exact 6-byte UTF-8 string ("aaaa" + 2-byte "é") round-trips cleanly.
    let ok_path = dir.path().join("ok");
    let mut good = Table::with_schema(schema);
    good.add_row(RecordValue::new(vec![RecordField::new(
        "FIXED",
        Value::Scalar(ScalarValue::String("aaaaé".into())),
    )]))
    .unwrap();
    good.save(TableOptions::new(&ok_path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&ok_path)).unwrap();
    assert_eq!(
        reopened
            .column_accessor("FIXED")
            .unwrap()
            .scalar_cell(0)
            .unwrap(),
        &ScalarValue::String("aaaaé".into())
    );

    // replace_scalars also rejects over-length fixed scalar strings.
    let desc = ColumnDescContents::from_column_schema(
        &ColumnSchema::scalar("FIXED", PrimitiveType::String).with_max_length(6),
    );
    let data_path = ok_path.join("table.f0");
    let staged_path = dir.path().join("staged.f0");
    let dm_entry = crate::storage::table_control::DataManagerEntry {
        type_name: "StandardStMan".into(),
        seq_nr: 0,
        data: serialize_ssm_dm_blob("StandardStMan", &[0], 1).unwrap(),
    };
    let mut replacements = BTreeMap::new();
    replacements.insert(
        "FIXED".into(),
        vec![Some(Value::Scalar(ScalarValue::String("aaaaaé".into())))],
    );
    assert!(
        replace_scalars::stage_scalar_replacement(
            &data_path,
            &staged_path,
            &dm_entry,
            &[desc],
            &replacements,
            1,
        )
        .is_err()
    );
}

#[test]
fn f3_index_lookup_honors_n_used_with_trailing_zero_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("idx_nused");
    let bucket_size = 128u32;
    let last_row = [9u64, 19u64, 0u64, 0u64];
    let bucket_number = [0u32, 1u32, 0u32, 0u32];
    let sink = index::IndexBucketSink::new(File::create(&path).unwrap(), 2, bucket_size as usize)
        .write_index(
            2,
            10,
            1,
            &[],
            last_row.into_iter(),
            bucket_number.into_iter(),
            false,
        )
        .unwrap();
    let (mut file, nr_idx_buckets, index_length) = sink.finish().unwrap();
    let header_buf = serialize_ssm_header(
        bucket_size,
        (2 + nr_idx_buckets) as u32,
        0,
        -1,
        nr_idx_buckets as u32,
        2,
        index::index_bucket_offset(index_length, bucket_size as usize),
        -1,
        index_length as u32,
        1,
        2,
        false,
    )
    .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&header_buf).unwrap();
    file.set_len(bucket_offset(2 + nr_idx_buckets, bucket_size as usize))
        .unwrap();
    drop(file);

    let header = parse_ssm_header(&mut DataFile::open(&path).unwrap()).unwrap();
    let indices = parse_ssm_indices(&mut DataFile::open(&path).unwrap(), &header).unwrap();
    for (row, expected_bucket, expected_start) in [(0, 0, 0), (9, 0, 0), (10, 1, 10), (19, 1, 10)] {
        let (_, bucket, start) =
            index::single_row_bucket(DataFile::open(&path).unwrap(), &header, 0, row).unwrap();
        assert_eq!((bucket, start), (expected_bucket, expected_start));
        assert_eq!(
            indices[0].find_bucket(row).map(|(b, s, _)| (b, s)),
            Some((expected_bucket, expected_start))
        );
    }
    assert!(index::single_row_bucket(DataFile::open(&path).unwrap(), &header, 0, 20).is_err());
    assert_eq!(indices[0].find_bucket(20), None);
}

#[test]
fn f4_string_arrays_decode_rejects_negative_and_oversized_shapes() {
    assert!(string_arrays::decode(&[0; 8], Some(&[-1])).is_err());
    assert!(string_arrays::decode_empty_fixed(&[-2]).is_err());

    // 16-byte variable-shape payload claiming 10^18 elements with filled=1.
    let mut bad_filled = Vec::new();
    bad_filled.extend_from_slice(&2u32.to_be_bytes());
    bad_filled.extend_from_slice(&(1_073_741_824i32).to_be_bytes());
    bad_filled.extend_from_slice(&(1_073_741_824i32).to_be_bytes());
    bad_filled.extend_from_slice(&1u32.to_be_bytes());
    assert!(string_arrays::decode(&bad_filled, None).is_err());

    // Huge shape with filled=0 must fail cleanly via try_reserve_exact instead of panicking.
    let mut bad_unfilled = Vec::new();
    bad_unfilled.extend_from_slice(&2u32.to_be_bytes());
    bad_unfilled.extend_from_slice(&(1_073_741_824i32).to_be_bytes());
    bad_unfilled.extend_from_slice(&(1_073_741_824i32).to_be_bytes());
    bad_unfilled.extend_from_slice(&0u32.to_be_bytes());
    assert!(string_arrays::decode(&bad_unfilled, None).is_err());
}

#[test]
fn f5_column_writer_preserves_array_file_on_layout_error_and_rejects_tiny_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.f0");
    let arr_path = dir.path().join("table.f0i");
    let original = b"ORIGINAL_ARRAY_FILE_BYTES_1234";
    std::fs::write(&arr_path, original).unwrap();
    let descs = vec![
        ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
            "IND",
            PrimitiveType::Int32,
            Some(1),
        )),
        ColumnDescContents::from_column_schema(
            &ColumnSchema::array_fixed("BIG", PrimitiveType::Float64, vec![100])
                .with_options(direct_opts())
                .unwrap(),
        ),
    ];
    let rows: Vec<RecordValue> = vec![];
    assert!(
        column_writer::write_ssm_file_columns_with_layout(
            &path,
            &descs,
            &column_writer::RowCells::new(&rows, None, &descs),
            false,
            false,
            "SSM",
            Some((Some(128), 2)),
        )
        .is_err()
    );
    assert_eq!(std::fs::read(&arr_path).unwrap(), original);

    // Tiny bucket sizes (<= 16) return Err cleanly instead of panicking or looping.
    let scalar_descs = vec![ColumnDescContents::from_column_schema(
        &ColumnSchema::scalar("I32", PrimitiveType::Int32),
    )];
    let one_row = vec![RecordValue::new(vec![RecordField::new(
        "I32",
        Value::Scalar(ScalarValue::Int32(1)),
    )])];
    for tiny in [0u32, 8, 16] {
        assert!(
            column_writer::write_ssm_file_columns_with_layout(
                &dir.path().join(format!("tiny_{tiny}")),
                &scalar_descs,
                &column_writer::RowCells::new(&one_row, None, &scalar_descs),
                false,
                false,
                "SSM",
                Some((Some(tiny), 2)),
            )
            .is_err()
        );
        let mut sb = StringBuckets::default();
        assert!(
            sb.stream(b"hello world!", tiny as usize, |_, _| Ok(()))
                .is_err()
        );
    }
}

#[test]
fn f6_array_updates_validates_direct_complex32_shape() {
    for big_endian in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.f0");
        let descs = vec![ColumnDescContents::from_column_schema(
            &ColumnSchema::array_fixed("C", PrimitiveType::Complex32, vec![2])
                .with_options(direct_opts())
                .unwrap(),
        )];
        let orig = ArrayValue::Complex32(
            ArrayD::from_shape_vec(
                IxDyn(&[2]),
                vec![Complex32::new(1.0, 2.0), Complex32::new(3.0, 4.0)],
            )
            .unwrap(),
        );
        let rows = vec![RecordValue::new(vec![RecordField::new(
            "C",
            Value::Array(orig),
        )])];
        let blob = write_ssm_file(&path, &descs, &rows, big_endian).unwrap();
        let before = std::fs::read(&path).unwrap();

        let wrong_shape = ArrayValue::Complex32(
            ArrayD::from_shape_vec(IxDyn(&[1]), vec![Complex32::new(9.0, 8.0)]).unwrap(),
        );
        assert!(
            save_ssm_array_rows_in_place(
                &path,
                &blob,
                &descs,
                vec![Some(vec![(0, Some(&wrong_shape))])],
                big_endian,
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "failed shape check must not mutate table.f0"
        );

        let valid = ArrayValue::Complex32(
            ArrayD::from_shape_vec(
                IxDyn(&[2]),
                vec![Complex32::new(-5.0, 6.0), Complex32::new(7.0, -8.0)],
            )
            .unwrap(),
        );
        assert!(
            save_ssm_array_rows_in_place(
                &path,
                &blob,
                &descs,
                vec![Some(vec![(0, Some(&valid))])],
                big_endian,
            )
            .unwrap()
        );
        let refs = descs.iter().enumerate().collect::<Vec<_>>();
        let cols = read_ssm_file_columns(&path, &blob, &refs, 1).unwrap();
        let SsmColumnResult::Flat(ColumnRawData::Complex32(vals)) = &cols[0].1 else {
            panic!("expected flat Complex32");
        };
        assert_eq!(
            vals,
            &[Complex32::new(-5.0, 6.0), Complex32::new(7.0, -8.0)]
        );
    }
}

#[test]
fn f7_fixed_string_array_empty_locator_and_var_empty_compact_block() {
    // Zero-length locator on fixed-shape string array reads as defined empty strings (matching CASA).
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.f0");
    let descs = vec![
        ColumnDescContents::from_column_schema(
            &ColumnSchema::array_fixed("DIR_STR", PrimitiveType::String, vec![2])
                .with_options(direct_opts())
                .unwrap(),
        ),
        ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
            "VAR_STR",
            PrimitiveType::String,
            Some(1),
        )),
    ];
    let rows = vec![RecordValue::new(vec![
        RecordField::new(
            "DIR_STR",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec!["a".into(), "b".into()]).unwrap(),
            )),
        ),
        RecordField::new(
            "VAR_STR",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec!["".into(), "".into()]).unwrap(),
            )),
        ),
    ])];
    let blob = write_ssm_file(&path, &descs, &rows, false).unwrap();

    // Check variable-shape ["", ""] stored compactly as 12 bytes ([ndim=1, dim0=2, filled=0]).
    let mut file = File::open(&path).unwrap();
    let header = parse_ssm_header(&mut file).unwrap();
    let bucket0 = read_bucket(&mut file, &header, 0).unwrap();
    let dm = parse_ssm_dm_blob(&blob).unwrap();
    let var_off = dm.column_offsets[1] as usize;
    let var_len = i32::from_le_bytes(bucket0[var_off + 8..var_off + 12].try_into().unwrap());
    assert_eq!(var_len, 12);

    // Zero out DIR_STR row 0 locator (simulating CASA unwritten addrows row) and verify readback.
    let mut raw = std::fs::read(&path).unwrap();
    let dir_off = SSM_HEADER_SIZE as usize + dm.column_offsets[0] as usize;
    raw[dir_off..dir_off + 12].fill(0);
    std::fs::write(&path, &raw).unwrap();

    let refs = descs.iter().enumerate().collect::<Vec<_>>();
    let cols = read_ssm_file_columns(&path, &blob, &refs, 1).unwrap();
    let SsmColumnResult::Indirect(dir_vals) = &cols[0].1 else {
        panic!("expected string array");
    };
    assert_eq!(
        dir_vals[0],
        Some(Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec!["".into(), "".into()]).unwrap()
        )))
    );
    let SsmColumnResult::Indirect(var_vals) = &cols[1].1 else {
        panic!("expected string array");
    };
    assert_eq!(
        var_vals[0],
        Some(Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec!["".into(), "".into()]).unwrap()
        )))
    );

    // Fixed-shape string array rejects wrong shape [3] vs [2].
    let bad_rows = vec![RecordValue::new(vec![RecordField::new(
        "DIR_STR",
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[3]), vec!["a".into(), "b".into(), "c".into()]).unwrap(),
        )),
    )])];
    assert!(write_ssm_file(&dir.path().join("bad.f0"), &descs[..1], &bad_rows, false).is_err());
}

#[test]
fn f8_and_f9_free_space_preserved_old_rows_validated_and_fixed_2d_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.f0");
    let descs = vec![
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("I32", PrimitiveType::Int32)),
        ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
            "ARR",
            PrimitiveType::Float32,
            Some(2),
        )),
    ];
    let rows: Vec<RecordValue> = (0..4)
        .map(|r| {
            let shape = if r == 0 { vec![2, 2] } else { vec![2, 3] };
            let vals = vec![r as f32; shape[0] * shape[1]];
            RecordValue::new(vec![
                RecordField::new("I32", Value::Scalar(ScalarValue::Int32(r))),
                RecordField::new(
                    "ARR",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&shape), vals).unwrap(),
                    )),
                ),
            ])
        })
        .collect();
    let blob = write_ssm_file(&path, &descs, &rows, false).unwrap();

    // Rewrite the index with a non-empty free_space map (as casacore writes),
    // then verify parse_ssm_indices reads it and append::stage_records preserves it.
    let expected_free = vec![(512i32, 32_256i32)];
    {
        let mut rw = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let header = parse_ssm_header(&mut rw).unwrap();
        let indices = parse_ssm_indices(&mut rw, &header).unwrap();
        let first_idx = header.first_idx_bucket as usize;
        let sink = index::IndexBucketSink::new(
            rw.try_clone().unwrap(),
            first_idx,
            header.bucket_size as usize,
        )
        .write_index(
            indices[0].n_used,
            indices[0].rows_per_bucket,
            descs.len() as i32,
            &expected_free,
            indices[0].last_row.iter().copied(),
            indices[0].bucket_number.iter().copied(),
            false,
        )
        .unwrap();
        let (_, nr_idx_buckets, index_length) = sink.finish().unwrap();
        let updated_header = serialize_ssm_header(
            header.bucket_size,
            (first_idx + nr_idx_buckets) as u32,
            0,
            -1,
            nr_idx_buckets as u32,
            first_idx as i32,
            index::index_bucket_offset(index_length, header.bucket_size as usize),
            header.last_string_bucket,
            index_length as u32,
            1,
            header.pers_cache_size,
            false,
        )
        .unwrap();
        rw.rewind().unwrap();
        rw.write_all(&updated_header).unwrap();
    }
    let mut file = File::open(&path).unwrap();
    let header = parse_ssm_header(&mut file).unwrap();
    let indices = parse_ssm_indices(&mut file, &header).unwrap();
    assert_eq!(indices[0].free_space, expected_free);

    // append::stage_records rejects mismatched old_rows.
    let staged = dir.path().join("staged.f0");
    assert!(
        append::stage_records(
            &path,
            &staged,
            &descs,
            &blob,
            99, // mismatch: actual is 4
            &rows[..1],
            &RecordValue::default(),
        )
        .is_err()
    );

    // Valid append preserves free_space in the revised index.
    let mut rec = append::stage_records(
        &path,
        &staged,
        &descs,
        &blob,
        4,
        &rows[1..2],
        &RecordValue::default(),
    )
    .unwrap();
    // Apply staged update to a copy and verify preserved free_space.
    let applied = dir.path().join("applied.f0");
    std::fs::copy(&path, &applied).unwrap();
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&applied)
        .unwrap();
    out.seek(SeekFrom::Start(rec.retained_end)).unwrap();
    std::io::copy(&mut rec.tail, &mut out).unwrap();
    out.set_len(rec.new_end).unwrap();
    out.rewind().unwrap();
    out.write_all(&rec.header).unwrap();
    let mut check = File::open(&applied).unwrap();
    let new_header = parse_ssm_header(&mut check).unwrap();
    let new_indices = parse_ssm_indices(&mut check, &new_header).unwrap();
    assert_eq!(new_indices[0].free_space, expected_free);

    // F9: fixed_arrays::read_fixed_2d_cells returns None on row 0 shape mismatch,
    // and succeeds for uniform rows [1, 3, 2].
    let desc_refs: Vec<&ColumnDescContents> = descs.iter().collect();
    assert!(
        fixed_arrays::read_fixed_2d_cells(&path, &blob, &desc_refs, 1, &[0, 1, 2, 3], [2, 3])
            .unwrap()
            .is_none()
    );
    let ok = fixed_arrays::read_fixed_2d_cells(&path, &blob, &desc_refs, 1, &[1, 3, 2], [2, 3])
        .unwrap()
        .expect("matching rows");
    let crate::table::SelectedArray2DCells::Float32(arr) = ok else {
        panic!("expected f32");
    };
    assert_eq!(arr.row_count(), 3);
    assert_eq!(arr.values().len(), 3 * 2 * 3);
}

#[test]
fn zero_row_append_rewrites_stale_ssm_index_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let table_path = dir.path().join("history.tab");
    let schema =
        TableSchema::new(vec![ColumnSchema::scalar("MESSAGE", PrimitiveType::String)]).unwrap();
    Table::with_schema(schema)
        .save(TableOptions::new(&table_path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();

    // Mimic CASA 6.7.6-14's smooth-input.ms/HISTORY: table.dat has 0 rows,
    // while table.f0 retains a stale SSMIndex entry (n_used=1, last_row=[20]).
    let f0 = table_path.join("table.f0");
    {
        let mut rw = OpenOptions::new().read(true).write(true).open(&f0).unwrap();
        let header = parse_ssm_header(&mut rw).unwrap();
        let indices = parse_ssm_indices(&mut rw, &header).unwrap();
        let first_idx = header.first_idx_bucket as usize;
        let sink = index::IndexBucketSink::new(
            rw.try_clone().unwrap(),
            first_idx,
            header.bucket_size as usize,
        )
        .write_index(
            1,
            indices[0].rows_per_bucket.max(32),
            1,
            &[],
            [20u64].into_iter(),
            [0u32].into_iter(),
            header.big_endian,
        )
        .unwrap();
        let (_, nr_idx_buckets, index_length) = sink.finish().unwrap();
        let updated_header = serialize_ssm_header(
            header.bucket_size,
            (first_idx + nr_idx_buckets) as u32,
            0,
            -1,
            nr_idx_buckets as u32,
            first_idx as i32,
            index::index_bucket_offset(index_length, header.bucket_size as usize),
            header.last_string_bucket,
            index_length as u32,
            1,
            header.pers_cache_size,
            header.big_endian,
        )
        .unwrap();
        rw.rewind().unwrap();
        rw.write_all(&updated_header).unwrap();
    }

    let mut table = Table::open(TableOptions::new(&table_path)).unwrap();
    assert_eq!(table.row_count(), 0);
    table
        .append_records_in_place(&[RecordValue::new(vec![RecordField::new(
            "MESSAGE",
            Value::Scalar(ScalarValue::String("appended".into())),
        )])])
        .unwrap();
    let reopened = Table::open(TableOptions::new(&table_path)).unwrap();
    assert_eq!(reopened.row_count(), 1);
    let cells = reopened
        .column_accessor("MESSAGE")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert_eq!(cells, vec![Some(ScalarValue::String("appended".into()))]);
}
