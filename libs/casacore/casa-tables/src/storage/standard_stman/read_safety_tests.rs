// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for Wave 4 StandardStMan read, retained, and replacement hardening (#3394).

use super::*;
use crate::storage::table_control::{ColumnDescContents, DataManagerEntry};
use crate::{ColumnSchema, DataManagerKind, EndianFormat, Table, TableOptions, TableSchema};
use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

#[allow(clippy::too_many_arguments)]
fn write_minimal_ssm_file(
    path: &Path,
    bucket_size: u32,
    data_buckets: &[Vec<u8>],
    extra_buckets: &[Vec<u8>],
    last_row: &[u64],
    bucket_number: &[u32],
    n_used: u32,
    last_string_bucket: i32,
    big_endian: bool,
) {
    let first_idx_bucket = data_buckets.len() + extra_buckets.len();
    let mut file = File::create(path).unwrap();
    file.set_len(bucket_offset(first_idx_bucket, bucket_size as usize))
        .unwrap();
    for (idx, bucket) in data_buckets.iter().chain(extra_buckets.iter()).enumerate() {
        assert_eq!(bucket.len(), bucket_size as usize);
        file.seek(SeekFrom::Start(bucket_offset(idx, bucket_size as usize)))
            .unwrap();
        file.write_all(bucket).unwrap();
    }
    let sink = index::IndexBucketSink::new(file, first_idx_bucket, bucket_size as usize)
        .write_index(
            n_used,
            10,
            1,
            &[],
            last_row.iter().copied(),
            bucket_number.iter().copied(),
            big_endian,
        )
        .unwrap();
    let (mut file, nr_idx_buckets, index_length) = sink.finish().unwrap();
    let nr_buckets = (first_idx_bucket + nr_idx_buckets) as u32;
    let header_buf = serialize_ssm_header(
        bucket_size,
        nr_buckets,
        0,
        -1,
        nr_idx_buckets as u32,
        first_idx_bucket as i32,
        index::index_bucket_offset(index_length, bucket_size as usize),
        last_string_bucket,
        index_length as u32,
        1,
        2,
        big_endian,
    )
    .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&header_buf).unwrap();
}

#[test]
fn f1_required_scalar_bounds_overflow_and_dm_blob_safety() {
    let bucket = vec![0u8; 8];
    let mut bool_out = RequiredScalarColumnData::Bool(vec![false; 2]);
    assert!(
        copy_ssm_required_scalar_range(&mut bool_out, &bucket, 9, 0, 0, 1, false).is_err(),
        "OOB column_offset in Bool copy must fail cleanly"
    );
    assert!(
        copy_ssm_required_scalar_range(&mut bool_out, &bucket, 0, 64, 0, 1, false).is_err(),
        "OOB bit offset in Bool copy must fail cleanly"
    );
    assert!(
        copy_ssm_required_scalar_range(&mut bool_out, &bucket, 0, 0, 1, 2, false).is_err(),
        "OOB output range in Bool copy must fail cleanly"
    );

    let mut i32_out = RequiredScalarColumnData::Int32(vec![0; 4]);
    assert!(copy_ssm_required_scalar_range(&mut i32_out, &bucket, 4, 0, 0, 2, false).is_err());
    assert!(copy_ssm_required_scalar_range(&mut i32_out, &bucket, 0, 0, 3, 2, false).is_err());

    let mut f32_out = RequiredScalarColumnData::Float32(vec![0.0; 4]);
    assert!(copy_ssm_required_scalar_range(&mut f32_out, &bucket, 8, 0, 0, 1, true).is_err());

    let mut f64_out = RequiredScalarColumnData::Float64(vec![0.0; 4]);
    assert!(copy_ssm_required_scalar_range(&mut f64_out, &bucket, 4, 0, 0, 1, false).is_err());

    // Corrupt DM blob with column_offsets.len() > col_index_map.len().
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("short_map.f0");
    write_minimal_ssm_file(&path, 128, &[vec![0u8; 128]], &[], &[3], &[0], 1, -1, false);
    let bad_blob = serialize_ssm_dm_blob_mapped("SSM", &[0], &[]).unwrap();
    let int_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("A", PrimitiveType::Int32));
    assert!(read_ssm_file_columns(&path, &bad_blob, &[(0, &int_desc)], 4).is_err());

    // Required scalar reader: [usize::MAX, usize::MAX] must not overflow,
    // unsupported type must not pollute outputs, and empty col_descs must short-circuit.
    let good_blob = serialize_ssm_dm_blob("SSM", &[0], 1).unwrap();
    let mut outputs = HashMap::new();
    assert!(
        read_ssm_required_scalar_columns_rows_reusing(
            &path,
            &good_blob,
            None,
            &[(0, &int_desc)],
            &[usize::MAX, usize::MAX],
            &mut outputs,
        )
        .is_err()
    );

    let str_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("S", PrimitiveType::String));
    let mut str_outputs = HashMap::new();
    assert!(
        read_ssm_required_scalar_columns_rows_reusing(
            &path,
            &good_blob,
            None,
            &[(0, &str_desc)],
            &[0],
            &mut str_outputs,
        )
        .is_err()
    );
    assert!(
        !str_outputs.contains_key("S"),
        "unsupported type must not leave bogus entry in outputs"
    );

    let mut prefilled = HashMap::new();
    prefilled.insert(
        "OTHER".to_string(),
        RequiredScalarColumnData::Int32(vec![1]),
    );
    let missing = dir.path().join("does_not_exist.f0");
    read_ssm_required_scalar_columns_rows_reusing(
        &missing,
        &good_blob,
        None,
        &[],
        &[0],
        &mut prefilled,
    )
    .expect("empty col_descs must return Ok without opening manager file");
}

#[test]
fn f2_string_chain_cycle_zero_progress_oom_and_zero_bucket_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("str_corrupt.f0");
    let bucket_size = 64u32;

    // Two buckets forming a 2-cycle: bucket 0 -> bucket 1 -> bucket 0.
    let mut b0 = vec![0u8; bucket_size as usize];
    write_i32_be(&mut b0[4..8], 48);
    write_i32_be(&mut b0[12..16], 1);
    let mut b1 = vec![0u8; bucket_size as usize];
    write_i32_be(&mut b1[4..8], 48);
    write_i32_be(&mut b1[12..16], 0);
    // Bucket 2 self-loops: bucket 2 -> bucket 2.
    let mut b2 = vec![0u8; bucket_size as usize];
    write_i32_be(&mut b2[4..8], 48);
    write_i32_be(&mut b2[12..16], 2);

    let mut file = File::create(&path).unwrap();
    let header_buf =
        serialize_ssm_header(bucket_size, 3, 0, -1, 0, -1, 0, 2, 0, 0, 2, false).unwrap();
    file.write_all(&header_buf).unwrap();
    file.write_all(&b0).unwrap();
    file.write_all(&b1).unwrap();
    file.write_all(&b2).unwrap();
    file.flush().unwrap();

    let mut reader = File::open(&path).unwrap();
    let header = parse_ssm_header(&mut reader).unwrap();
    let mut cache = LastBucket::default();

    // 2 GiB length on tiny file must fail immediately without OOM.
    assert!(read_ssm_string_bytes(&mut reader, &header, &mut cache, 0, 0, i32::MAX).is_err());
    // 2-bucket cycle (length = 120 > 48 + 48) must fail cleanly.
    assert!(read_ssm_string_bytes(&mut reader, &header, &mut cache, 0, 0, 120).is_err());
    // Self-loop bucket (length = 60 > 48) must fail cleanly.
    assert!(read_ssm_string_bytes(&mut reader, &header, &mut cache, 2, 0, 60).is_err());
    // Zero-available offset (offset == capacity == 48) must fail cleanly.
    assert!(read_ssm_string_bytes(&mut reader, &header, &mut cache, 2, 48, 4).is_err());

    // Zero bucket_size must be rejected by header parser, validated_bucket_offset, and ReadBuckets.
    let zero_path = dir.path().join("zero_bucket.f0");
    let zero_header = serialize_ssm_header(0, 0, 0, -1, 0, -1, 0, -1, 0, 0, 1, false).unwrap();
    std::fs::write(&zero_path, &zero_header).unwrap();
    assert!(parse_ssm_header(&mut File::open(&zero_path).unwrap()).is_err());
    let mut raw_zero_header = header.clone();
    raw_zero_header.bucket_size = 0;
    assert!(validated_bucket_offset(&mut reader, &raw_zero_header, 0).is_err());
    let mut rb = ReadBuckets::new(File::open(&path).unwrap()).unwrap();
    assert!(rb.read(&raw_zero_header, 0).is_err());

    // Inflated nrrow on 1-bucket index must fail before reserving output Vec.
    let fake_idx = SsmIndex {
        n_used: 1,
        rows_per_bucket: 16,
        free_space: Vec::new(),
        last_row: vec![500_000_000],
        bucket_number: vec![0],
    };
    assert!(
        read_column_from_buckets(
            &mut reader,
            &header,
            &fake_idx,
            0,
            CasacoreDataType::TpDouble,
            0,
            1,
            0,
            500_000_000,
        )
        .is_err()
    );

    // nr_indices > 0 with first_idx_bucket < 0 must fail in parse_ssm_indices.
    let mut bad_idx_header = header.clone();
    bad_idx_header.nr_indices = 1;
    bad_idx_header.first_idx_bucket = -1;
    assert!(parse_ssm_indices(&mut reader, &bad_idx_header).is_err());

    // Cyclic index bucket chain must fail cleanly.
    let cyc_path = dir.path().join("cyc_idx.f0");
    let mut cyc_bucket = vec![0u8; 64];
    write_i32_be(&mut cyc_bucket[0..4], 0);
    write_i32_be(&mut cyc_bucket[4..8], 0); // self-loop
    let mut cyc_file = File::create(&cyc_path).unwrap();
    let cyc_hdr = serialize_ssm_header(64, 2, 0, -1, 2, 0, 0, -1, 100, 1, 2, false).unwrap();
    cyc_file.write_all(&cyc_hdr).unwrap();
    cyc_file.write_all(&cyc_bucket).unwrap();
    cyc_file.write_all(&cyc_bucket).unwrap();
    let mut cyc_reader = File::open(&cyc_path).unwrap();
    let parsed_cyc = parse_ssm_header(&mut cyc_reader).unwrap();
    assert!(parse_ssm_indices(&mut cyc_reader, &parsed_cyc).is_err());
}

#[test]
fn f3_index_rejects_non_monotonic_and_negative_last_row() {
    let dir = tempfile::tempdir().unwrap();
    let cases: &[(&str, &[u64])] = &[
        ("decreasing", &[10, 5]),
        ("duplicate", &[10, 10]),
        ("negative_i64", &[u64::MAX]),
    ];
    for &(name, last_rows) in cases {
        let path = dir.path().join(format!("{name}.f0"));
        let buckets = vec![vec![0u8; 128]; last_rows.len()];
        let nums: Vec<u32> = (0..last_rows.len() as u32).collect();
        write_minimal_ssm_file(
            &path,
            128,
            &buckets,
            &[],
            last_rows,
            &nums,
            last_rows.len() as u32,
            -1,
            false,
        );
        let mut f = File::open(&path).unwrap();
        let header = parse_ssm_header(&mut f).unwrap();
        assert!(
            parse_ssm_indices(&mut f, &header).is_err(),
            "case {name} must fail parse_ssm_indices"
        );
    }

    // Synthetic SsmIndex with u64::MAX must never panic in find_bucket.
    let synthetic = SsmIndex {
        n_used: 2,
        rows_per_bucket: 1,
        free_space: Vec::new(),
        last_row: vec![u64::MAX, u64::MAX],
        bucket_number: vec![0, 1],
    };
    assert_eq!(synthetic.find_bucket(u64::MAX), Some((0, 0, u64::MAX)));
}

#[test]
fn f4_negative_and_overflowing_fixed_shapes_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shape.f0");
    write_minimal_ssm_file(&path, 128, &[vec![0u8; 128]], &[], &[1], &[0], 1, -1, false);
    let blob = serialize_ssm_dm_blob("SSM", &[0], 1).unwrap();

    for bad_shape in [
        vec![-1, 2],
        vec![1_000_000_000, 1_000_000_000, 1_000_000_000],
    ] {
        let mut desc = ColumnDescContents::from_column_schema(&ColumnSchema::array_fixed(
            "ARR",
            PrimitiveType::Int32,
            vec![1],
        ));
        desc.option |= 1; // Direct fixed-shape array stored inline in data buckets.
        desc.shape = bad_shape.clone();
        desc.nrdim = bad_shape.len() as i32;

        assert!(read_ssm_file_columns(&path, &blob, &[(0, &desc)], 1).is_err());
        assert!(read_ssm_array_column_shapes(&path, &blob, &[&desc], 0, &[0]).is_err());
        assert!(read_ssm_array_column_rows(&path, &blob, None, &[&desc], 0, &[0]).is_err());
        assert!(read_ssm_array_rows_with_shape(&path, &blob, &[&desc], 0, &[0], &[1]).is_err());
    }

    // Variable-shape TpString array column declines shape-checked read cleanly via Ok(None).
    let var_str_arr = ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
        "LABELS",
        PrimitiveType::String,
        None,
    ));
    assert!(
        read_ssm_array_rows_with_shape(&path, &blob, &[&var_str_arr], 0, &[0], &[2])
            .unwrap()
            .is_none()
    );
}

#[test]
fn f5_replace_scalars_guards_against_aliasing_cycles_and_preserves_valid_edits() {
    let dir = tempfile::tempdir().unwrap();
    let str_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("S", PrimitiveType::String));
    let dm_entry = DataManagerEntry {
        type_name: "StandardStMan".into(),
        seq_nr: 0,
        data: serialize_ssm_dm_blob("SSM", &[0], 1).unwrap(),
    };

    // Case 1: corrupt locator pointing to data bucket 0 must fall back (Ok(false)).
    let data_alias_path = dir.path().join("alias_data.f0");
    let mut data_b = vec![0u8; 128];
    write_i32_le(&mut data_b[0..4], 0); // bucket 0 (itself!)
    write_i32_le(&mut data_b[4..8], 0);
    write_i32_le(&mut data_b[8..12], 12);
    write_minimal_ssm_file(
        &data_alias_path,
        128,
        &[data_b],
        &[],
        &[0],
        &[0],
        1,
        -1,
        false,
    );
    let mut repl = BTreeMap::new();
    repl.insert(
        "S".into(),
        vec![Some(Value::Scalar(ScalarValue::String("short".into())))],
    );
    let staged = dir.path().join("alias_data_staged.f0");
    assert!(
        !stage_scalar_replacement(
            &data_alias_path,
            &staged,
            &dm_entry,
            std::slice::from_ref(&str_desc),
            &repl,
            1
        )
        .unwrap()
    );

    // Case 2: row 0 appends a new string bucket (nr == orig_nr_buckets == 2);
    // row 1 has a corrupt locator pointing to bucket 2 -> must fall back instead of colliding!
    let new_alias_path = dir.path().join("alias_new.f0");
    let mut data_b2 = vec![0u8; 128];
    // Row 0: inline empty string (len 0).
    // Row 1: corrupt locator (bucket=2, offset=0, len=10).
    write_i32_le(&mut data_b2[12..16], 2);
    write_i32_le(&mut data_b2[16..20], 0);
    write_i32_le(&mut data_b2[20..24], 10);
    write_minimal_ssm_file(
        &new_alias_path,
        128,
        &[data_b2],
        &[],
        &[1],
        &[0],
        1,
        -1,
        false,
    );
    let mut repl2 = BTreeMap::new();
    repl2.insert(
        "S".into(),
        vec![
            Some(Value::Scalar(ScalarValue::String(
                "0123456789abcdef".into(),
            ))),
            Some(Value::Scalar(ScalarValue::String("tiny".into()))),
        ],
    );
    let staged2 = dir.path().join("alias_new_staged.f0");
    assert!(
        !stage_scalar_replacement(
            &new_alias_path,
            &staged2,
            &dm_entry,
            std::slice::from_ref(&str_desc),
            &repl2,
            2
        )
        .unwrap()
    );

    // Case 3: row count mismatch (extra trailing values) must fall back (Ok(false)).
    let mut repl_extra = BTreeMap::new();
    repl_extra.insert(
        "S".into(),
        vec![
            Some(Value::Scalar(ScalarValue::String("a".into()))),
            Some(Value::Scalar(ScalarValue::String("b".into()))),
        ],
    );
    assert!(
        !stage_scalar_replacement(
            &data_alias_path,
            &staged,
            &dm_entry,
            std::slice::from_ref(&str_desc),
            &repl_extra,
            1,
        )
        .unwrap()
    );

    // Case 4: unsupported scalar type TpChar must return Ok(false).
    let mut char_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("C", PrimitiveType::UInt8));
    char_desc.data_type = CasacoreDataType::TpChar;
    let mut repl_char = BTreeMap::new();
    repl_char.insert("C".into(), vec![Some(Value::Scalar(ScalarValue::UInt8(7)))]);
    assert!(
        !stage_scalar_replacement(
            &data_alias_path,
            &staged,
            &dm_entry,
            &[char_desc],
            &repl_char,
            1
        )
        .unwrap()
    );

    // Case 5: valid variable-string replacements round-trip for both LE and BE.
    for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
        let tbl_path = dir.path().join(format!("valid_{endian:?}"));
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("S", PrimitiveType::String)]).unwrap();
        let mut table = Table::with_schema(schema);
        let initial = [
            "short",
            "0123456789abcdef",
            "long_string_to_shrink_down",
            "keep_same_long",
        ];
        for text in initial {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "S",
                    Value::Scalar(ScalarValue::String(text.into())),
                )]))
                .unwrap();
        }
        table
            .save(
                TableOptions::new(&tbl_path)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_endian_format(endian),
            )
            .unwrap();
        let orig_f0 = tbl_path.join("table.f0");
        let staged_f0 = dir.path().join(format!("staged_{endian:?}.f0"));
        let updated = [
            "now_a_much_longer_string_payload",
            "tiny",
            "shorter_but_still_long",
            "keep_same_long",
        ];
        let mut map = BTreeMap::new();
        map.insert(
            "S".into(),
            updated
                .iter()
                .map(|s| Some(Value::Scalar(ScalarValue::String((*s).into()))))
                .collect(),
        );
        assert!(
            stage_scalar_replacement(
                &orig_f0,
                &staged_f0,
                &dm_entry,
                std::slice::from_ref(&str_desc),
                &map,
                updated.len() as u64,
            )
            .unwrap()
        );
        let cols = read_ssm_file_columns(&staged_f0, &dm_entry.data, &[(0, &str_desc)], 4).unwrap();
        let SsmColumnResult::Flat(ColumnRawData::String(got)) = &cols[0].1 else {
            panic!("expected flat string column");
        };
        assert_eq!(got, &updated);
    }
}

#[test]
fn f6_in_place_mutators_prevent_partial_writes_on_later_bucket_errors() {
    let dir = tempfile::tempdir().unwrap();
    let dm_entry = DataManagerEntry {
        type_name: "StandardStMan".into(),
        seq_nr: 0,
        data: serialize_ssm_dm_blob("SSM", &[0], 1).unwrap(),
    };
    let int_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("I", PrimitiveType::Int32));

    // Bucket 0 is valid on disk; index claims bucket 99 (out of range) for rows 4..=7.
    let path = dir.path().join("partial_int.f0");
    let mut b0 = vec![0u8; 128];
    for i in 0..4_i32 {
        write_i32_le(&mut b0[i as usize * 4..], 100 + i);
    }
    write_minimal_ssm_file(&path, 128, &[b0], &[], &[3, 7], &[0, 99], 2, -1, false);
    let before = std::fs::read(&path).unwrap();

    // replace_int32_columns with original == target must fail and leave file untouched.
    let new_vals = vec![999_i32; 8];
    assert!(replace_int32_columns(&path, &path, &dm_entry, &[(0, &new_vals)], 8).is_err());
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "replace_int32_columns must not partially mutate bucket 0 when bucket 1 fails"
    );

    // Extra trailing values must also be rejected cleanly.
    let good_path = dir.path().join("good_int.f0");
    write_minimal_ssm_file(
        &good_path,
        128,
        &[vec![0u8; 128]],
        &[],
        &[3],
        &[0],
        1,
        -1,
        false,
    );
    assert!(
        replace_int32_columns(
            &good_path,
            &good_path,
            &dm_entry,
            &[(0, &[1, 2, 3, 4, 5])],
            4
        )
        .is_err()
    );

    // save_ssm_file_scalar_columns_sparse_rows_in_place must not mutate bucket 0 if bucket 1 is OOB.
    let sparse = vec![Some(vec![
        (0, Some(ScalarValue::Int32(777))),
        (4, Some(ScalarValue::Int32(888))),
    ])];
    assert!(
        save_ssm_file_scalar_columns_sparse_rows_in_place(
            &path,
            &dm_entry.data,
            &[int_desc],
            &sparse,
            &[0, 4],
            false,
        )
        .is_err()
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "sparse in-place scalar save must not partially mutate bucket 0 when bucket 1 fails"
    );

    // Unsupported scalar type TpChar must return Ok(false).
    let mut char_desc =
        ColumnDescContents::from_column_schema(&ColumnSchema::scalar("C", PrimitiveType::UInt8));
    char_desc.data_type = CasacoreDataType::TpChar;
    let char_sparse = vec![Some(vec![(0, Some(ScalarValue::UInt8(1)))])];
    assert!(
        !save_ssm_file_scalar_columns_sparse_rows_in_place(
            &good_path,
            &dm_entry.data,
            &[char_desc],
            &char_sparse,
            &[0],
            false,
        )
        .unwrap()
    );
}

#[test]
fn f7_retained_accounts_free_space_and_uses_n_used_for_string_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nused_strings.f0");
    let bucket_size = 128u32;
    // 2 active data buckets, 3 string buckets, 1 index bucket -> nr_buckets = 6.
    // Block<uInt> has 16 entries (14 unused trailing zeros), mimicking casacore preallocation.
    let mut last_row = vec![0u64; 16];
    last_row[0] = 3;
    last_row[1] = 7;
    let mut bucket_number = vec![0u32; 16];
    bucket_number[0] = 0;
    bucket_number[1] = 1;
    let data = vec![vec![0u8; 128]; 2];
    let strings = vec![vec![0u8; 128]; 3];
    write_minimal_ssm_file(
        &path,
        bucket_size,
        &data,
        &strings,
        &last_row,
        &bucket_number,
        2,
        4,
        false,
    );
    assert_eq!(
        string_bucket_bytes_from_file(&path),
        Some(3 * bucket_size as usize),
        "string_buckets_size must use n_used, not bucket_number.len()"
    );

    // retained_heap_bytes must include SsmIndex.free_space capacity.
    let mut file = DataFile::open(&path).unwrap();
    let dm_blob = serialize_ssm_dm_blob("SSM", &[0], 1).unwrap();
    let mut layout = retained::SelectedScalarLayout::read(&mut file, &dm_blob).unwrap();
    let without_free = layout.retained_heap_bytes().unwrap();
    layout.indices[0].free_space = Vec::with_capacity(32);
    let with_free = layout.retained_heap_bytes().unwrap();
    assert_eq!(with_free - without_free, 32 * size_of::<(i32, i32)>());
}

#[test]
fn f8_scalar_decoder_checks_all_widths_and_last_bucket_recovers_after_error() {
    for dt in [
        CasacoreDataType::TpUChar,
        CasacoreDataType::TpShort,
        CasacoreDataType::TpUShort,
        CasacoreDataType::TpInt,
        CasacoreDataType::TpUInt,
        CasacoreDataType::TpFloat,
        CasacoreDataType::TpDouble,
        CasacoreDataType::TpInt64,
        CasacoreDataType::TpComplex,
        CasacoreDataType::TpDComplex,
    ] {
        for be in [false, true] {
            assert!(extract_scalar_from_ssm_bytes(&[], dt, be).is_err());
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("last_bucket.f0");
    let b0 = vec![0xAA; 128];
    let b1 = vec![0xBB; 128];
    write_minimal_ssm_file(
        &path,
        128,
        &[b0.clone(), b1.clone()],
        &[],
        &[3, 7],
        &[0, 1],
        2,
        -1,
        false,
    );
    let mut file = File::open(&path).unwrap();
    let header = parse_ssm_header(&mut file).unwrap();
    let mut cache = LastBucket::default();
    assert_eq!(cache.read(&mut file, &header, 0).unwrap(), b0.as_slice());
    assert!(cache.read(&mut file, &header, 99).is_err());
    assert_eq!(cache.read(&mut file, &header, 0).unwrap(), b0.as_slice());
    assert_eq!(cache.read(&mut file, &header, 1).unwrap(), b1.as_slice());
}
