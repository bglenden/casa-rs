// SPDX-License-Identifier: LGPL-3.0-or-later
//! Discriminating regression tests for IncrementalStMan write, decode, layout,
//! append, sparse-update, replacement, and cell safety (Wave 2 #3394 F1-F10).

use std::collections::BTreeMap;
use std::io::Cursor;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn};

use super::cells::Cell;
use super::*;
use crate::storage::table_control::read_table_dat;
use crate::{
    ColumnOptions, ColumnSchema, DataManagerKind, EndianFormat, GeneratedScalarValueRun, Table,
    TableOptions, TableSchema,
};

fn scalar_desc(
    name: &str,
    dt: CasacoreDataType,
    ptype: PrimitiveType,
    max_length: u32,
) -> ColumnDescContents {
    ColumnDescContents {
        class_name: format!("ScalarColumnDesc<{name}>"),
        col_name: name.to_string(),
        comment: String::new(),
        data_manager_type: "IncrementalStMan".to_string(),
        data_manager_group: "ISMData".to_string(),
        data_type: dt,
        option: 0,
        nrdim: 0,
        shape: vec![],
        max_length,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array: false,
        primitive_type: Some(ptype),
    }
}

#[test]
fn f1_empty_table_writes_casacore_default_bucket_and_replace_ints_handles_zero_rows() {
    let tmp = tempfile::tempdir().unwrap();
    for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
        let path = tmp.path().join(format!("empty_{endian:?}"));
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("ID", PrimitiveType::Int32),
            ColumnSchema::scalar("TAG", PrimitiveType::String),
        ])
        .unwrap();
        let table = Table::with_schema(schema);
        table
            .save(
                TableOptions::new(&path)
                    .with_data_manager(DataManagerKind::IncrementalStMan)
                    .with_endian_format(endian),
            )
            .unwrap();

        let f0 = path.join("table.f0");
        let mut file = File::open(&f0).unwrap();
        let header = parse_ism_header(&mut file).unwrap();
        let index = parse_ism_index(&mut file, &header).unwrap();
        assert_eq!(
            header.nr_buckets, 1,
            "casacore ISM always initializes bucket 0"
        );
        assert_eq!(index.used, 1);
        assert_eq!(index.rows, vec![0, 0]);
        assert_eq!(index.bucket_nrs, vec![0]);

        // Bucket 0 must parse cleanly and contain row-0 defaults for both columns.
        let raw = read_ism_bucket(&mut file, &header, 0).unwrap();
        let bucket = parse_ism_bucket(&raw, 2, header.big_endian).unwrap();
        assert_eq!(bucket.col_indices.len(), 2);
        assert_eq!(bucket.col_indices[0].row_nrs, vec![0]);
        assert_eq!(bucket.col_indices[1].row_nrs, vec![0]);

        // Layout check must succeed and stage_int32_replacement must return Ok(false)
        // rather than FormatMismatch on casacore's 0-row [0, 0] interval.
        assert_eq!(check_incremental_layout(&f0, 2).unwrap(), None);
        let dat = read_table_dat(&path.join("table.dat")).unwrap();
        let req = BTreeMap::from([("ID".to_string(), Vec::<Option<Value>>::new())]);
        let staged = tmp.path().join(format!("staged_{endian:?}.f0"));
        assert!(!stage_int32_replacement(&f0, &staged, &dat.table_desc.columns, &req, 0).unwrap());

        // Scalar-run 0-row path must also emit 1 default bucket.
        let runs_f0 = tmp.path().join(format!("empty_runs_{endian:?}.f0"));
        let col_info = vec![
            (CasacoreDataType::TpInt, 1),
            (CasacoreDataType::TpString, 1),
        ];
        let empty: &[GeneratedScalarValueRun] = &[];
        write_ism_file_scalar_run_columns(
            &runs_f0,
            0,
            &col_info,
            &[0, 0],
            &[empty, empty],
            32768,
            endian == EndianFormat::BigEndian,
            1,
            "ISM_RUNS",
        )
        .unwrap();
        let mut rfile = File::open(&runs_f0).unwrap();
        let rhdr = parse_ism_header(&mut rfile).unwrap();
        let ridx = parse_ism_index(&mut rfile, &rhdr).unwrap();
        assert_eq!(rhdr.nr_buckets, 1);
        assert_eq!(ridx.used, 1);
        assert_eq!(ridx.rows, vec![0, 0]);
        assert_eq!(ridx.bucket_nrs, vec![0]);
    }
}

#[test]
fn f2_fixed_shape_indirect_array_defines_default_cells_for_omitted_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("ind_fixed");
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ID", PrimitiveType::Int32),
        ColumnSchema::array_fixed("ARR", PrimitiveType::Float32, vec![2, 3]),
    ])
    .unwrap();
    let table = Table::with_schema(schema);
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();

    let mut opened = Table::open(TableOptions::new(&path)).unwrap();
    opened
        .append_rows_in_place(2, &RecordValue::default())
        .unwrap();

    // Every row in a fixed-shape indirect ISM column must have a non-zero .f0i offset
    // and decode to a defined [2, 3] zero array (matching casacore ISMIndColumn::addRow).
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert_eq!(reopened.row_count(), 2);
    for row in 0..2 {
        let cell = reopened.row(row).unwrap().get("ARR").unwrap().clone();
        let expected = Value::Array(ArrayValue::Float32(ArrayD::zeros(IxDyn(&[2, 3]))));
        assert_eq!(cell, expected);
    }

    // Verify raw bucket offsets are non-zero.
    let mut f0 = File::open(path.join("table.f0")).unwrap();
    let hdr = parse_ism_header(&mut f0).unwrap();
    let raw = read_ism_bucket(&mut f0, &hdr, 0).unwrap();
    let bucket = parse_ism_bucket(&raw, 2, hdr.big_endian).unwrap();
    for &off in &bucket.col_indices[1].offsets {
        let Value::Scalar(ScalarValue::Int64(file_offset)) = read_scalar_at(
            &bucket.data,
            off as usize,
            CasacoreDataType::TpInt64,
            hdr.big_endian,
        )
        .unwrap() else {
            panic!("expected i64 offset");
        };
        assert!(
            file_offset > 0,
            "fixed-shape indirect array offset must be non-zero"
        );
    }
}

#[test]
fn f3_named_writers_preserve_custom_dm_name() {
    let tmp = tempfile::tempdir().unwrap();
    let col = scalar_desc("A", CasacoreDataType::TpInt, PrimitiveType::Int32, 0);
    let rows = vec![RecordValue::new(vec![RecordField::new(
        "A",
        Value::Scalar(ScalarValue::Int32(7)),
    )])];
    let blob1 = write_ism_file_named(
        &tmp.path().join("f1"),
        std::slice::from_ref(&col),
        &rows,
        false,
        "ISM_ALPHA",
    )
    .unwrap();
    assert_eq!(dm_name_from_blob(&blob1).as_deref(), Some("ISM_ALPHA"));

    let vals = vec![Some(ScalarValue::Int32(9))];
    let blob2 = write_ism_file_scalar_columns_named(
        &tmp.path().join("f2"),
        std::slice::from_ref(&col),
        &[vals.as_slice()],
        (false, None, 1),
        "ISM_BETA",
    )
    .unwrap();
    assert_eq!(dm_name_from_blob(&blob2).as_deref(), Some("ISM_BETA"));

    let sources = ColumnSources::materialized(1, &[vals.as_slice()]);
    let blob3 = write_ism_file_column_sources_named(
        &tmp.path().join("f3"),
        std::slice::from_ref(&col),
        &sources,
        false,
        "ISM_GAMMA",
    )
    .unwrap();
    assert_eq!(dm_name_from_blob(&blob3).as_deref(), Some("ISM_GAMMA"));
}

#[test]
fn f4_untrusted_bucket_header_and_truncated_index_rejected_without_panic_or_oom() {
    // 1. 16-byte bucket with n_values = u32::MAX must return Err cleanly (no 16 GiB OOM).
    let mut crafted_oom = vec![0u8; 16];
    crafted_oom[0..4].copy_from_slice(&4u32.to_le_bytes());
    crafted_oom[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(parse_ism_bucket(&crafted_oom, 1, false).is_err());

    // 2. index_offset < 4 must return Err (no slice start > end panic).
    assert!(parse_ism_bucket(&[0u8; 16], 1, false).is_err());

    // 3. Truncated column index must return Err (never silently drop columns).
    let mut crafted_trunc = vec![0u8; 16];
    crafted_trunc[0..4].copy_from_slice(&16u32.to_le_bytes());
    assert!(parse_ism_bucket(&crafted_trunc, 3, false).is_err());

    // 4. High 4 bits (0x1000_0000) must be rejected as non-32-bit bucket format.
    let mut crafted_flags = vec![0u8; 16];
    crafted_flags[0..4].copy_from_slice(&0x1000_0004u32.to_le_bytes());
    assert!(parse_ism_bucket(&crafted_flags, 1, false).is_err());

    // 5. read_scalar_at, read_ism_string, and decode_array_cell bounds checks.
    assert!(read_scalar_at(&[1, 2], 10, CasacoreDataType::TpInt, false).is_err());
    assert!(read_scalar_at(&[1, 2], 0, CasacoreDataType::TpInt, false).is_err());
    assert!(read_ism_string(&[1, 2], 1, false).is_err());
    assert!(read_ism_string(&[0, 0, 0, 0], 1, false).is_err());
    let mut bad_str = 1000u32.to_le_bytes().to_vec();
    bad_str.extend_from_slice(b"abc");
    assert!(read_ism_string(&bad_str, 1, false).is_err());
    assert!(decode_array_cell(&[0u8; 2], CasacoreDataType::TpDouble, 4, &[4], false).is_err());
    assert!(decode_array_cell(&[0u8; 16], CasacoreDataType::TpInt, 4, &[-1], false).is_err());

    // 6. Legacy version 1 header (no nr_free_buckets / first_free_bucket) parses cleanly.
    let mut w = AipsIoBufferWriter::new(ByteOrder::BigEndian);
    w.putstart("IncrementalStMan", 1).unwrap();
    w.put_u32(32768);
    w.put_u32(1);
    w.put_u32(1);
    w.put_u32(0);
    w.putend().unwrap();
    let mut bytes = w.into_bytes();
    bytes.resize(512, 0);
    let v1 = parse_ism_header(&mut Cursor::new(bytes)).unwrap();
    assert_eq!(v1.version, 1);
    assert_eq!(v1.bucket_size, 32768);
    assert_eq!(v1.first_free_bucket, -1);

    // 7. Header with bucket_size >= ISM_MAX_BUCKET_SIZE rejected.
    let mut bad_hdr = AipsIoBufferWriter::new(ByteOrder::LittleEndian);
    bad_hdr.putstart("IncrementalStMan", 5).unwrap();
    bad_hdr.put_bool(false);
    bad_hdr.put_u32(u32::MAX);
    bad_hdr.put_u32(1);
    bad_hdr.put_u32(1);
    bad_hdr.put_u32(0);
    bad_hdr.put_u32(0);
    bad_hdr.put_i32(-1);
    bad_hdr.putend().unwrap();
    let mut bad_hdr_bytes = bad_hdr.into_bytes();
    bad_hdr_bytes.resize(512, 0);
    assert!(parse_ism_header(&mut Cursor::new(bad_hdr_bytes)).is_err());

    // 8. Truncated file missing trailing ISMIndex must fail parse_ism_index and check_incremental_layout.
    let tmp = tempfile::tempdir().unwrap();
    let p = tmp.path().join("trunc");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
    let mut t = Table::with_schema(schema);
    t.add_row(RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Scalar(ScalarValue::Int32(1)),
    )]))
    .unwrap();
    t.save(TableOptions::new(&p).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();
    let f0 = p.join("table.f0");
    let hdr = parse_ism_header(&mut File::open(&f0).unwrap()).unwrap();
    let trunc_len = ISM_HEADER_SIZE + u64::from(hdr.nr_buckets) * u64::from(hdr.bucket_size);
    OpenOptions::new()
        .write(true)
        .open(&f0)
        .unwrap()
        .set_len(trunc_len)
        .unwrap();
    assert!(parse_ism_index(&mut File::open(&f0).unwrap(), &hdr).is_err());
    assert!(check_incremental_layout(&f0, 1).is_err());
}

#[test]
fn f5_max_length_enforced_for_scalar_direct_and_indirect_strings() {
    let tmp = tempfile::tempdir().unwrap();
    let dir_opts = ColumnOptions {
        direct: true,
        ..Default::default()
    };

    // Scalar string > max_length rejected.
    let schema_scalar = TableSchema::new(vec![
        ColumnSchema::scalar("S", PrimitiveType::String).with_max_length(4),
    ])
    .unwrap();
    let mut t_s = Table::with_schema(schema_scalar);
    t_s.add_row(RecordValue::new(vec![RecordField::new(
        "S",
        Value::Scalar(ScalarValue::String("toolong".into())),
    )]))
    .unwrap();
    assert!(
        t_s.save(
            TableOptions::new(tmp.path().join("s_over"))
                .with_data_manager(DataManagerKind::IncrementalStMan)
        )
        .is_err()
    );

    // Direct string array element > max_length rejected.
    let schema_dir = TableSchema::new(vec![
        ColumnSchema::array_fixed("SA", PrimitiveType::String, vec![2])
            .with_options(dir_opts)
            .unwrap()
            .with_max_length(4),
    ])
    .unwrap();
    let mut t_d = Table::with_schema(schema_dir);
    t_d.add_row(RecordValue::new(vec![RecordField::new(
        "SA",
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec!["ok".into(), "exceeds".into()]).unwrap(),
        )),
    )]))
    .unwrap();
    assert!(
        t_d.save(
            TableOptions::new(tmp.path().join("d_over"))
                .with_data_manager(DataManagerKind::IncrementalStMan)
        )
        .is_err()
    );

    // Indirect string array element > max_length rejected.
    let schema_ind = TableSchema::new(vec![
        ColumnSchema::array_variable("SI", PrimitiveType::String, Some(1)).with_max_length(4),
    ])
    .unwrap();
    let mut t_i = Table::with_schema(schema_ind);
    t_i.add_row(RecordValue::new(vec![RecordField::new(
        "SI",
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[1]), vec!["exceeds".into()]).unwrap(),
        )),
    )]))
    .unwrap();
    assert!(
        t_i.save(
            TableOptions::new(tmp.path().join("i_over"))
                .with_data_manager(DataManagerKind::IncrementalStMan)
        )
        .is_err()
    );

    // Within max_length succeeds.
    let schema_ok = TableSchema::new(vec![
        ColumnSchema::scalar("S", PrimitiveType::String).with_max_length(4),
    ])
    .unwrap();
    let mut t_ok = Table::with_schema(schema_ok);
    t_ok.add_row(RecordValue::new(vec![RecordField::new(
        "S",
        Value::Scalar(ScalarValue::String("abcd".into())),
    )]))
    .unwrap();
    t_ok.save(
        TableOptions::new(tmp.path().join("s_ok"))
            .with_data_manager(DataManagerKind::IncrementalStMan),
    )
    .unwrap();
}

#[test]
fn f6_stage_scalar_append_guards_empty_and_rejects_non_scalar_or_mistyped() {
    let tmp = tempfile::tempdir().unwrap();
    let p = tmp.path().join("append_guard");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
    let mut t = Table::with_schema(schema);
    t.add_row(RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Scalar(ScalarValue::Int32(42)),
    )]))
    .unwrap();
    t.save(TableOptions::new(&p).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();
    let dat = read_table_dat(&p.join("table.dat")).unwrap();
    let f0 = p.join("table.f0");
    let mgr = &dat.column_set.data_managers[0].data;

    // Empty records and old_rows == 0 return Ok(false) without panicking.
    assert!(
        !stage_scalar_append(
            &f0,
            &tmp.path().join("empty.f0"),
            &dat.table_desc.columns,
            mgr,
            &[],
            1
        )
        .unwrap()
    );
    let valid_rec = RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Scalar(ScalarValue::Int32(1)),
    )]);
    assert!(
        !stage_scalar_append(
            &f0,
            &tmp.path().join("zero_old.f0"),
            &dat.table_desc.columns,
            mgr,
            &[valid_rec],
            0
        )
        .unwrap()
    );

    // Non-scalar Value in records[0] must return Err (never silently write 0).
    let array_rec = RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(&[1]), vec![99]).unwrap(),
        )),
    )]);
    assert!(
        stage_scalar_append(
            &f0,
            &tmp.path().join("non_scalar.f0"),
            &dat.table_desc.columns,
            mgr,
            &[array_rec],
            1
        )
        .is_err()
    );

    // Wrong scalar primitive type must return Err.
    let mistyped_rec = RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Scalar(ScalarValue::Float64(3.5)),
    )]);
    assert!(
        stage_scalar_append(
            &f0,
            &tmp.path().join("mistyped.f0"),
            &dat.table_desc.columns,
            mgr,
            &[mistyped_rec],
            1
        )
        .is_err()
    );
}

#[test]
fn f7_sparse_save_rejects_oob_rows_and_empty_bucket_range() {
    let tmp = tempfile::tempdir().unwrap();
    let p = tmp.path().join("sparse");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
    let mut t = Table::with_schema(schema);
    for r in 0..5 {
        t.add_row(RecordValue::new(vec![RecordField::new(
            "ID",
            Value::Scalar(ScalarValue::Int32(r)),
        )]))
        .unwrap();
    }
    t.save(TableOptions::new(&p).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();
    let dat = read_table_dat(&p.join("table.dat")).unwrap();
    let sparse = vec![Some(vec![
        (0usize, Some(ScalarValue::Int32(100))),
        (999usize, Some(ScalarValue::Int32(999))),
    ])];
    assert!(
        save_ism_file_scalar_columns_sparse_rows_in_place(
            &p.join("table.f0"),
            &dat.table_desc.columns,
            &sparse,
            &[0, 999],
            dat.big_endian,
        )
        .is_err()
    );

    // Empty row range in build_ism_scalar_bucket_for_row_range must error rather than emit zeros.
    let col_info = vec![(CasacoreDataType::TpInt, 1)];
    let col0: &[Option<ScalarValue>] = &[Some(ScalarValue::Int32(1))];
    assert!(
        build_ism_scalar_bucket_for_row_range(&col_info, &[0], &[col0], 1, 1, 128, false).is_err()
    );
}

#[test]
fn f8_patch_vectors_guards_oob_column_and_shared_bucket() {
    let tmp = tempfile::tempdir().unwrap();
    let p = tmp.path().join("vec");
    let dir_opts = ColumnOptions {
        direct: true,
        ..Default::default()
    };
    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("VEC", PrimitiveType::Float64, vec![2])
            .with_options(dir_opts)
            .unwrap(),
    ])
    .unwrap();
    let mut t = Table::with_schema(schema);
    for r in 0..2 {
        let v = ArrayD::from_shape_vec(IxDyn(&[2]), vec![r as f64, 1.0]).unwrap();
        t.add_row(RecordValue::new(vec![RecordField::new(
            "VEC",
            Value::Array(ArrayValue::Float64(v)),
        )]))
        .unwrap();
    }
    t.save(TableOptions::new(&p).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();
    let dat = read_table_dat(&p.join("table.dat")).unwrap();
    let f0 = p.join("table.f0");
    let upd = ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[2]), vec![9.0, 9.0]).unwrap());

    // OOB column returns Ok(false) rather than panicking.
    assert!(
        !patch_vectors(
            &f0,
            &dat.table_desc.columns,
            5,
            &[(0, Some(&upd))],
            dat.big_endian
        )
        .unwrap()
    );

    // Valid single-row patch succeeds.
    assert!(
        patch_vectors(
            &f0,
            &dat.table_desc.columns,
            0,
            &[(0, Some(&upd))],
            dat.big_endian
        )
        .unwrap()
    );
    let reopened = Table::open(TableOptions::new(&p)).unwrap();
    assert_eq!(
        reopened.row(0).unwrap().get("VEC"),
        Some(&Value::Array(upd.clone()))
    );

    // Two index intervals aliasing the same physical bucket must fall back (Ok(false)).
    let hdr = parse_ism_header(&mut File::open(&f0).unwrap()).unwrap();
    let aliased_idx = serialize_ism_index(&[0, 1, 2], &[0, 0], hdr.big_endian).unwrap();
    let idx_off = ISM_HEADER_SIZE + u64::from(hdr.nr_buckets) * u64::from(hdr.bucket_size);
    let mut file = OpenOptions::new().write(true).open(&f0).unwrap();
    file.seek(SeekFrom::Start(idx_off)).unwrap();
    file.write_all(&aliased_idx).unwrap();
    file.set_len(idx_off + aliased_idx.len() as u64).unwrap();
    drop(file);
    assert!(
        !patch_vectors(
            &f0,
            &dat.table_desc.columns,
            0,
            &[(0, Some(&upd)), (1, Some(&upd))],
            dat.big_endian
        )
        .unwrap()
    );
}

#[test]
fn f9_and_f10_scalar_runs_encode_cell_and_replace_ints_guards() {
    let tmp = tempfile::tempdir().unwrap();

    // Duplicate start_row=0 in write_ism_file_scalar_run_columns must error.
    let f0 = tmp.path().join("dup_run.f0");
    let col_info = vec![(CasacoreDataType::TpInt, 1)];
    let dup_runs = vec![
        GeneratedScalarValueRun::new(0, Some(ScalarValue::Int32(1))),
        GeneratedScalarValueRun::new(0, Some(ScalarValue::Int32(2))),
    ];
    assert!(
        write_ism_file_scalar_run_columns(
            &f0,
            5,
            &col_info,
            &[0],
            &[dup_runs.as_slice()],
            32768,
            false,
            1,
            "ISM"
        )
        .is_err()
    );

    // encode_cell must reject mistyped scalar, wrong-length array, and unsupported type.
    assert!(
        encode_cell(
            Cell::Scalar(&ScalarValue::Float64(1.5)),
            CasacoreDataType::TpInt,
            1,
            0,
            false
        )
        .is_err()
    );
    let wrong_len =
        ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&[5]), vec![1, 2, 3, 4, 5]).unwrap());
    assert!(
        encode_cell(
            Cell::Array(&wrong_len),
            CasacoreDataType::TpInt,
            2,
            0,
            false
        )
        .is_err()
    );
    assert!(encode_cell(Cell::Undefined, CasacoreDataType::TpRecord, 1, 0, false).is_err());

    // stage_int32_replacement must reject Int32 array columns (return Ok(false)).
    let dir_opts = ColumnOptions {
        direct: true,
        ..Default::default()
    };
    let p_arr = tmp.path().join("int_arr");
    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("A", PrimitiveType::Int32, vec![2])
            .with_options(dir_opts)
            .unwrap(),
    ])
    .unwrap();
    let mut t = Table::with_schema(schema);
    t.add_row(RecordValue::new(vec![RecordField::new(
        "A",
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![1, 2]).unwrap(),
        )),
    )]))
    .unwrap();
    t.save(TableOptions::new(&p_arr).with_data_manager(DataManagerKind::IncrementalStMan))
        .unwrap();
    let dat = read_table_dat(&p_arr.join("table.dat")).unwrap();
    let req = BTreeMap::from([(
        "A".to_string(),
        vec![Some(Value::Scalar(ScalarValue::Int32(9)))],
    )]);
    assert!(
        !stage_int32_replacement(
            &p_arr.join("table.f0"),
            &tmp.path().join("staged_arr.f0"),
            &dat.table_desc.columns,
            &req,
            1
        )
        .unwrap()
    );
}
