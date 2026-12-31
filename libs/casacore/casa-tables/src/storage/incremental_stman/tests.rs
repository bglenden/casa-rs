// SPDX-License-Identifier: LGPL-3.0-or-later

use super::super::canonical::write_i32_be;
use super::*;

#[test]
fn ism_element_sizes() {
    assert_eq!(ism_element_size(CasacoreDataType::TpBool), 1);
    assert_eq!(ism_element_size(CasacoreDataType::TpUChar), 1);
    assert_eq!(ism_element_size(CasacoreDataType::TpShort), 2);
    assert_eq!(ism_element_size(CasacoreDataType::TpInt), 4);
    assert_eq!(ism_element_size(CasacoreDataType::TpFloat), 4);
    assert_eq!(ism_element_size(CasacoreDataType::TpDouble), 8);
    assert_eq!(ism_element_size(CasacoreDataType::TpInt64), 8);
    assert_eq!(ism_element_size(CasacoreDataType::TpComplex), 8);
    assert_eq!(ism_element_size(CasacoreDataType::TpDComplex), 16);
    assert_eq!(ism_element_size(CasacoreDataType::TpString), 0);
}

#[test]
fn get_interval_basic() {
    let col_idx = IsmBucketColIndex {
        n_values: 3,
        row_nrs: vec![0, 3, 7],
        offsets: vec![0, 4, 8],
    };
    // Row 0 → interval 0
    assert_eq!(get_interval(&col_idx, 0), 0);
    // Row 2 → interval 0 (still in [0, 3))
    assert_eq!(get_interval(&col_idx, 2), 0);
    // Row 3 → interval 1 (at boundary)
    assert_eq!(get_interval(&col_idx, 3), 1);
    // Row 5 → interval 1 (in [3, 7))
    assert_eq!(get_interval(&col_idx, 5), 1);
    // Row 7 → interval 2 (at boundary)
    assert_eq!(get_interval(&col_idx, 7), 2);
    // Row 10 → interval 2 (past last, stays at last)
    assert_eq!(get_interval(&col_idx, 10), 2);
}

#[test]
fn get_interval_single_entry() {
    let col_idx = IsmBucketColIndex {
        n_values: 1,
        row_nrs: vec![0],
        offsets: vec![0],
    };
    assert_eq!(get_interval(&col_idx, 0), 0);
    assert_eq!(get_interval(&col_idx, 5), 0);
}

#[test]
fn parse_header_be() {
    // Synthesize a BE header
    let io_order = ByteOrder::BigEndian;
    let mut buf = AipsIoBufferWriter::new(io_order);
    buf.putstart("IncrementalStMan", 4).unwrap();
    buf.put_u32(32768); // bucket_size
    buf.put_u32(10); // nr_buckets
    buf.put_u32(1); // persCacheSize
    buf.put_u32(0); // uniqnr
    buf.put_u32(0); // nFreeBucket
    buf.put_i32(-1); // firstFreeBucket
    buf.putend().unwrap();
    let mut header = buf.into_bytes();
    header.resize(512, 0);

    // Parse it
    let mut cursor = std::io::Cursor::new(header);
    let hdr = parse_ism_header(&mut cursor).unwrap();
    assert_eq!(hdr.bucket_size, 32768);
    assert_eq!(hdr.nr_buckets, 10);
    assert!(hdr.big_endian);
}

#[test]
fn parse_header_le() {
    let io_order = ByteOrder::LittleEndian;
    let mut buf = AipsIoBufferWriter::new(io_order);
    buf.putstart("IncrementalStMan", 5).unwrap();
    buf.put_bool(false); // LE
    buf.put_u32(16384); // bucket_size
    buf.put_u32(5); // nr_buckets
    buf.put_u32(1); // persCacheSize
    buf.put_u32(0); // uniqnr
    buf.put_u32(0); // nFreeBucket
    buf.put_i32(-1); // firstFreeBucket
    buf.putend().unwrap();
    let mut header = buf.into_bytes();
    header.resize(512, 0);

    let mut cursor = std::io::Cursor::new(header);
    let hdr = parse_ism_header(&mut cursor).unwrap();
    assert_eq!(hdr.bucket_size, 16384);
    assert_eq!(hdr.nr_buckets, 5);
    assert!(!hdr.big_endian);
}

#[test]
fn string_encoding_round_trip() {
    for big_endian in [true, false] {
        let val = ScalarValue::String("hello".to_string());
        let encoded = encode_cell(
            Some(&val).into(),
            CasacoreDataType::TpString,
            1,
            0,
            big_endian,
        )
        .unwrap();
        let decoded = read_ism_string(&encoded, 1, big_endian).unwrap();
        assert_eq!(decoded, vec!["hello"]);
    }
}

#[test]
fn string_encoding_empty() {
    for big_endian in [true, false] {
        let val = ScalarValue::String(String::new());
        let encoded = encode_cell(
            Some(&val).into(),
            CasacoreDataType::TpString,
            1,
            0,
            big_endian,
        )
        .unwrap();
        let decoded = read_ism_string(&encoded, 1, big_endian).unwrap();
        assert_eq!(decoded, vec![""]);
    }
}

#[test]
fn bool_encoding_round_trip() {
    for big_endian in [true, false] {
        let val_true = ScalarValue::Bool(true);
        let val_false = ScalarValue::Bool(false);
        let enc_true = encode_cell(
            Some(&val_true).into(),
            CasacoreDataType::TpBool,
            1,
            0,
            big_endian,
        )
        .unwrap();
        let enc_false = encode_cell(
            Some(&val_false).into(),
            CasacoreDataType::TpBool,
            1,
            0,
            big_endian,
        )
        .unwrap();
        assert_eq!(enc_true.len(), 1);
        assert_eq!(enc_false.len(), 1);
        assert_eq!(enc_true[0], 1);
        assert_eq!(enc_false[0], 0);
    }
}

#[test]
fn bucket_round_trip() {
    // Build a bucket for 5 rows of i32 column: [1, 1, 1, 2, 2]
    let big_endian = true;
    let bucket_size = 256u32;
    let ncol = 1;

    // Data area: value 1 at offset 0, value 2 at offset 4
    let mut data_area = vec![0u8; 8];
    write_i32_be(&mut data_area[0..], 1);
    write_i32_be(&mut data_area[4..], 2);

    // Per-column index: 2 entries
    // row_nrs = [0, 3], offsets = [0, 4]
    let n_values = 2u32;
    let mut index_area = Vec::new();
    index_area.extend_from_slice(&n_values.to_be_bytes());
    index_area.extend_from_slice(&0u32.to_be_bytes()); // row_nr 0
    index_area.extend_from_slice(&3u32.to_be_bytes()); // row_nr 3
    index_area.extend_from_slice(&0u32.to_be_bytes()); // offset 0
    index_area.extend_from_slice(&4u32.to_be_bytes()); // offset 4

    let mut raw = vec![0u8; bucket_size as usize];
    let index_start = bucket_size as usize - index_area.len();

    // Write index_offset at byte 0
    raw[0..4].copy_from_slice(&(index_start as u32).to_be_bytes());
    // Write data area at byte 4
    raw[4..4 + data_area.len()].copy_from_slice(&data_area);
    // Write index at end
    raw[index_start..index_start + index_area.len()].copy_from_slice(&index_area);

    // Parse the bucket
    let bucket = parse_ism_bucket(&raw, ncol, big_endian).unwrap();
    assert_eq!(bucket.col_indices.len(), 1);
    assert_eq!(bucket.col_indices[0].n_values, 2);
    assert_eq!(bucket.col_indices[0].row_nrs, vec![0, 3]);
    assert_eq!(bucket.col_indices[0].offsets, vec![0, 4]);

    // Verify all 5 rows read back correctly
    for rel_row in 0..5u32 {
        let k = get_interval(&bucket.col_indices[0], rel_row);
        let offset = bucket.col_indices[0].offsets[k] as usize;
        let val =
            read_scalar_at(&bucket.data, offset, CasacoreDataType::TpInt, big_endian).unwrap();
        let expected = if rel_row < 3 { 1 } else { 2 };
        assert_eq!(
            val,
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(expected)),
            "row {rel_row}"
        );
    }
}

#[test]
fn scalar_column_writer_matches_row_writer_for_scalar_columns() {
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};
    use tempfile::TempDir;

    let schema = vec![
        ColumnDescContents {
            class_name: "ScalarColumnDesc".to_string(),
            col_name: "flag_row".to_string(),
            comment: String::new(),
            data_manager_type: String::new(),
            data_manager_group: String::new(),
            shape: vec![],
            data_type: CasacoreDataType::TpBool,
            option: 0,
            nrdim: 0,
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(casa_core::PrimitiveType::Bool),
        },
        ColumnDescContents {
            class_name: "ScalarColumnDesc".to_string(),
            col_name: "scan".to_string(),
            comment: String::new(),
            data_manager_type: String::new(),
            data_manager_group: String::new(),
            shape: vec![],
            data_type: CasacoreDataType::TpInt,
            option: 0,
            nrdim: 0,
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(casa_core::PrimitiveType::Int32),
        },
    ];

    let rows = vec![
        RecordValue::new(vec![
            RecordField::new("flag_row", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("scan", Value::Scalar(ScalarValue::Int32(1))),
        ]),
        RecordValue::new(vec![
            RecordField::new("flag_row", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("scan", Value::Scalar(ScalarValue::Int32(1))),
        ]),
        RecordValue::new(vec![
            RecordField::new("flag_row", Value::Scalar(ScalarValue::Bool(true))),
            RecordField::new("scan", Value::Scalar(ScalarValue::Int32(2))),
        ]),
        RecordValue::new(vec![
            RecordField::new("flag_row", Value::Scalar(ScalarValue::Bool(true))),
            RecordField::new("scan", Value::Scalar(ScalarValue::Int32(2))),
        ]),
    ];

    let flag_values = vec![
        Some(ScalarValue::Bool(false)),
        Some(ScalarValue::Bool(false)),
        Some(ScalarValue::Bool(true)),
        Some(ScalarValue::Bool(true)),
    ];
    let scan_values = vec![
        Some(ScalarValue::Int32(1)),
        Some(ScalarValue::Int32(1)),
        Some(ScalarValue::Int32(2)),
        Some(ScalarValue::Int32(2)),
    ];
    let scalar_columns = vec![flag_values.as_slice(), scan_values.as_slice()];

    for big_endian in [true, false] {
        let dir = TempDir::new().expect("tempdir");
        let row_path = dir.path().join(if big_endian {
            "row_be.ism"
        } else {
            "row_le.ism"
        });
        let scalar_path = dir.path().join(if big_endian {
            "scalar_be.ism"
        } else {
            "scalar_le.ism"
        });

        let row_dm = write_ism_file(&row_path, &schema, &rows, big_endian).expect("row writer");
        let scalar_dm =
            write_ism_file_scalar_columns(&scalar_path, &schema, &scalar_columns, big_endian)
                .expect("scalar writer");

        assert_eq!(row_dm, scalar_dm);
        assert_eq!(
            std::fs::read(&row_path).expect("read row file"),
            std::fs::read(&scalar_path).expect("read scalar file")
        );
    }
}

#[test]
fn selected_scalar_reader_ignores_array_siblings_owned_by_same_manager() {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::TempDir;

    let scalar_desc = ColumnDescContents {
        class_name: "ScalarColumnDesc".to_string(),
        col_name: "FIELD_ID".to_string(),
        comment: String::new(),
        data_manager_type: "IncrementalStMan".to_string(),
        data_manager_group: "ISMData".to_string(),
        data_type: CasacoreDataType::TpInt,
        option: 0,
        nrdim: 0,
        shape: vec![],
        max_length: 0,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array: false,
        primitive_type: Some(PrimitiveType::Int32),
    };
    let physical_sibling_desc = ColumnDescContents {
        col_name: "UVW".to_string(),
        ..scalar_desc.clone()
    };
    let rows = [0, 0, 2, 2]
        .into_iter()
        .map(|field_id| {
            RecordValue::new(vec![
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(field_id))),
                RecordField::new("UVW", Value::Scalar(ScalarValue::Int32(17))),
            ])
        })
        .collect::<Vec<_>>();
    let dir = TempDir::new().expect("tempdir");
    let file_path = dir.path().join("mixed-manager.ism");
    let dm_blob = write_ism_file(
        &file_path,
        &[scalar_desc.clone(), physical_sibling_desc.clone()],
        &rows,
        false,
    )
    .expect("write ISM fixture");

    let array_sibling_desc = ColumnDescContents {
        class_name: "ArrayColumnDesc<double>".to_string(),
        data_type: CasacoreDataType::TpArrayDouble,
        nrdim: 1,
        shape: vec![3],
        is_array: true,
        primitive_type: Some(PrimitiveType::Float64),
        ..physical_sibling_desc
    };
    let selected = read_ism_scalar_columns_rows_uncached(
        &file_path,
        &dm_blob,
        None,
        &[&scalar_desc, &array_sibling_desc],
        &[3, 0, 2],
        false,
    )
    .expect("read scalar column beside array sibling");

    assert_eq!(
        selected[0],
        vec![
            Some(ScalarValue::Int32(2)),
            Some(ScalarValue::Int32(0)),
            Some(ScalarValue::Int32(2)),
        ]
    );
    assert_eq!(selected[1], vec![None, None, None]);
}

/// Verifies `ism_source_layout` against the intended `ISMBase::init()` +
/// `ISMColumn::init()` arithmetic (and checks overflow/28-bit bounds). Note:
/// C++ casacore 3.7.1's `ISMBase::create64()` calls `ISMBase::init()` before
/// `ISMColumn::init()` (documented in `docs/CASA (C++) bugs.md`); casa-rs
/// follows the intended `ISMColumn::init()` semantics.
#[test]
fn ism_source_layout_matches_casacore_ismbase_init() {
    use casa_core::{PrimitiveType, RecordValue};

    let make_desc = |name: &str,
                     dt: CasacoreDataType,
                     pt: PrimitiveType,
                     is_array: bool,
                     shape: Vec<i32>,
                     direct: bool| ColumnDescContents {
        class_name: if is_array {
            "ArrayColumnDesc"
        } else {
            "ScalarColumnDesc"
        }
        .to_string(),
        col_name: name.to_string(),
        comment: String::new(),
        data_manager_type: "IncrementalStMan".to_string(),
        data_manager_group: "ISMData".to_string(),
        data_type: dt,
        option: i32::from(direct),
        nrdim: shape.len() as i32,
        shape,
        max_length: 0,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array,
        primitive_type: Some(pt),
    };

    // 1) Empty and small scalar columns hit the 32,768-byte floor.
    let (_, empty_bucket) = write_columns::ism_source_layout(&[]).expect("empty");
    assert_eq!(empty_bucket, 32_768);

    let time_col = make_desc(
        "TIME",
        CasacoreDataType::TpDouble,
        PrimitiveType::Float64,
        false,
        vec![],
        false,
    );
    let name_col = make_desc(
        "NAME",
        CasacoreDataType::TpString,
        PrimitiveType::String,
        false,
        vec![],
        false,
    );
    let (_, scalar_bucket) =
        write_columns::ism_source_layout(&[time_col, name_col]).expect("scalar");
    // header = 4*(2+1)=12; TIME fixed=8+8=16; NAME fixed=8+4*(1+1)=16, var=32;
    // 100*(16+16+32)+12 = 6412 < 32768 => clamped to 32,768.
    assert_eq!(scalar_bucket, 32_768);

    // 2) 100-row target within (32_768, 327_680]: Float64[100] direct -> fixed=8+800=808,
    //    header=8 -> 8 + 100*808 = 80_808.
    let f64_100 = make_desc(
        "A100",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![100],
        true,
    );
    let (_, b100) = write_columns::ism_source_layout(&[f64_100]).expect("100-row target");
    assert_eq!(b100, 80_808);

    // 3) 100-row target > 327_680 steps down to 10 rows: Float64[1000] direct ->
    //    fixed=8+8000=8008, header=8 -> 8 + 10*8008 = 80_088.
    let f64_1000 = make_desc(
        "A1000",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![1000],
        true,
    );
    let (_, b10) = write_columns::ism_source_layout(&[f64_1000]).expect("10-row fallback");
    assert_eq!(b10, 80_088);

    // 4) 10-row target > 327_680 and 2-row < 327_680 clamps to 327_680: Float64[5000] direct ->
    //    fixed=40_008, 10 rows = 400_088 > 327_680, 2 rows = 80_024 < 327_680 => 327_680.
    let f64_5000 = make_desc(
        "A5000",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![5000],
        true,
    );
    let (_, b_clamp) = write_columns::ism_source_layout(&[f64_5000]).expect("2-row clamped");
    assert_eq!(b_clamp, 327_680);

    // 5) 2-row target > 327_680 keeps exact 2-row size: Float64[25000] direct ->
    //    fixed=200_008, header=8 -> 8 + 2*200_008 = 400_024.
    let f64_25000 = make_desc(
        "A25000",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![25_000],
        true,
    );
    let (_, b2) = write_columns::ism_source_layout(&[f64_25000]).expect("2-row > 327680");
    assert_eq!(b2, 400_024);

    // 6) Direct string array nrelem=4: fixed=8 + 4*(4+1) = 28, var=32*4=128 -> row=156;
    //    with 45 elements: fixed=8 + 4*46 = 192, var=32*45=1440 -> row=1632; 8 + 100*1632 = 163_208.
    let str_45 = make_desc(
        "S45",
        CasacoreDataType::TpArrayString,
        PrimitiveType::String,
        true,
        vec![45],
        true,
    );
    let (_, b_str_arr) = write_columns::ism_source_layout(&[str_45]).expect("direct string array");
    assert_eq!(b_str_arr, 163_208);

    // 7) Indirect fixed-shape array (!direct) acts as an 8-byte TpInt64 offset column -> 32_768.
    let indirect = make_desc(
        "INDIRECT",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![25_000],
        false,
    );
    let (indirect_info, b_ind) = write_columns::ism_source_layout(&[indirect]).expect("indirect");
    assert_eq!(indirect_info, vec![(CasacoreDataType::TpInt64, 1)]);
    assert_eq!(b_ind, 32_768);

    // 8) Direct Bool array bit-packing branch: nrelem.div_ceil(8).
    //    65 bools -> 9 bytes fixed + 8 index = 17 row_size -> 32_768 floor.
    let bool_65 = make_desc(
        "B65",
        CasacoreDataType::TpArrayBool,
        PrimitiveType::Bool,
        true,
        vec![65],
        true,
    );
    let (_, b_bool_65) = write_columns::ism_source_layout(&[bool_65]).expect("bool[65]");
    assert_eq!(b_bool_65, 32_768);
    //    4000 bools -> 500 bytes fixed + 8 index = 508 row_size -> 8 + 100*508 = 50_808.
    let bool_4000 = make_desc(
        "B4000",
        CasacoreDataType::TpArrayBool,
        PrimitiveType::Bool,
        true,
        vec![4000],
        true,
    );
    let (_, b_bool_4000) = write_columns::ism_source_layout(&[bool_4000]).expect("bool[4000]");
    assert_eq!(b_bool_4000, 50_808);

    // 9) Exact 327_680 and 28-bit ceiling boundaries ((1 << 28) - 2 ok vs 1 << 28 refused).
    let exact_327680 = make_desc(
        "U327680",
        CasacoreDataType::TpArrayUChar,
        PrimitiveType::UInt8,
        true,
        vec![163_828],
        true,
    );
    let (_, b_exact) = write_columns::ism_source_layout(&[exact_327680]).expect("exact 327_680");
    assert_eq!(b_exact, 327_680);

    let max_valid_28 = make_desc(
        "UMAX",
        CasacoreDataType::TpArrayUChar,
        PrimitiveType::UInt8,
        true,
        vec![134_217_715],
        true,
    );
    let (_, b_max_ok) =
        write_columns::ism_source_layout(&[max_valid_28]).expect("(1 << 28) - 2 fits");
    assert_eq!(b_max_ok, (1 << 28) - 2);

    let exact_1_shl_28 = make_desc(
        "UOVER",
        CasacoreDataType::TpArrayUChar,
        PrimitiveType::UInt8,
        true,
        vec![134_217_716],
        true,
    );
    let err =
        write_columns::ism_source_layout(&[exact_1_shl_28]).expect_err("1 << 28 exact must fail");
    assert!(err.to_string().contains("28 bits"), "{err}");

    // 10) Malformed negative shape extent or multi-axis shape product overflow is refused cleanly.
    let neg_shape = make_desc(
        "NEG",
        CasacoreDataType::TpArrayDouble,
        PrimitiveType::Float64,
        true,
        vec![-4],
        true,
    );
    let neg_err = write_columns::ism_source_layout(&[neg_shape]).expect_err("negative shape");
    assert!(
        neg_err.to_string().contains("negative shape extent"),
        "{neg_err}"
    );

    let overflow_shape = make_desc(
        "OVF",
        CasacoreDataType::TpArrayUChar,
        PrimitiveType::UInt8,
        true,
        vec![i32::MAX, i32::MAX, i32::MAX],
        true,
    );
    let ovf_err =
        write_columns::ism_source_layout(&[overflow_shape]).expect_err("shape product overflow");
    assert!(ovf_err.to_string().contains("overflows usize"), "{ovf_err}");
}

#[test]
fn selected_scalar_rows_decode_sparse_rows_within_large_bucket() {
    use casa_core::{PrimitiveType, RecordValue, ScalarValue};
    use tempfile::TempDir;

    let make_scalar_desc = |name: &str, option: i32| ColumnDescContents {
        class_name: "ScalarColumnDesc<int>".to_string(),
        col_name: name.to_string(),
        comment: String::new(),
        data_manager_type: "IncrementalStMan".to_string(),
        data_manager_group: "ISMData".to_string(),
        data_type: CasacoreDataType::TpInt,
        option,
        nrdim: 0,
        shape: vec![],
        max_length: 0,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array: false,
        primitive_type: Some(PrimitiveType::Int32),
    };

    let row_count = 25_000usize;
    let constant_desc = make_scalar_desc("CONST_COL", 0);
    let step_desc = make_scalar_desc("STEP_COL", 0);
    // Option flag 2 causes 0 defaults to return None unless preserve_defaults=true.
    let default_zero_desc = make_scalar_desc("OPT_DEFAULT_COL", 2);

    let const_col = vec![Some(ScalarValue::Int32(7)); row_count];
    let step_col: Vec<Option<ScalarValue>> = (0..row_count)
        .map(|row| Some(ScalarValue::Int32((row / 5_000) as i32 + 10)))
        .collect();
    let default_zero_col: Vec<Option<ScalarValue>> = (0..row_count)
        .map(|row| {
            let value = if row % 7_000 == 0 && row > 0 { 42 } else { 0 };
            Some(ScalarValue::Int32(value))
        })
        .collect();

    let dir = TempDir::new().expect("tempdir");
    let file_path = dir.path().join("large-bucket.ism");
    let col_descs = vec![
        constant_desc.clone(),
        step_desc.clone(),
        default_zero_desc.clone(),
    ];
    let dm_blob = write_ism_file_scalar_columns(
        &file_path,
        &col_descs,
        &[
            const_col.as_slice(),
            step_col.as_slice(),
            default_zero_col.as_slice(),
        ],
        false,
    )
    .expect("write large single-bucket ISM file");
    let header =
        parse_ism_header(&mut DataFile::open(&file_path).expect("open ism")).expect("parse header");
    assert_eq!(header.nr_buckets, 1);

    let refs = [&constant_desc, &step_desc, &default_zero_desc];
    let non_contiguous = [24_999usize, 0, 14_000, 5_000, 7_000, 4_999];
    let step_vals =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 1, &non_contiguous, false)
            .expect("read step col")
            .expect("scalar result");
    assert_eq!(
        step_vals,
        vec![
            Some(ScalarValue::Int32(14)),
            Some(ScalarValue::Int32(10)),
            Some(ScalarValue::Int32(12)),
            Some(ScalarValue::Int32(11)),
            Some(ScalarValue::Int32(11)),
            Some(ScalarValue::Int32(10)),
        ]
    );

    let contiguous: Vec<usize> = (6_998..=7_002).collect();
    let const_vals =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 0, &contiguous, false)
            .expect("read const col")
            .expect("scalar result");
    assert_eq!(const_vals, vec![Some(ScalarValue::Int32(7)); 5]);

    let masked =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 2, &non_contiguous, false)
            .expect("read masked default col")
            .expect("scalar result");
    assert_eq!(
        masked,
        vec![
            None,
            None,
            Some(ScalarValue::Int32(42)),
            None,
            Some(ScalarValue::Int32(42)),
            None,
        ]
    );

    let preserved =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 2, &non_contiguous, true)
            .expect("read preserved default col")
            .expect("scalar result");
    assert_eq!(
        preserved,
        vec![
            Some(ScalarValue::Int32(0)),
            Some(ScalarValue::Int32(0)),
            Some(ScalarValue::Int32(42)),
            Some(ScalarValue::Int32(0)),
            Some(ScalarValue::Int32(42)),
            Some(ScalarValue::Int32(0)),
        ]
    );
}

#[test]
fn selected_scalar_run_survives_a_bucket_split_in_another_column() {
    use crate::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pointing.tab");
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ANTENNA_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("TIME", PrimitiveType::Float64),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for row in 0..4099 {
        let antenna = if (37..4083).contains(&row) { 12 } else { 7 };
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(antenna))),
                RecordField::new(
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(f64::from(row) + 0.5)),
                ),
            ]))
            .expect("add pointing row");
    }
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::IncrementalStMan))
        .expect("save");

    // TIME changes on every row, forcing the long ANTENNA_ID run across
    // buckets. Locate a real split without depending on the bucket size.
    let mut file = std::fs::File::open(path.join("table.f0")).expect("manager file");
    let header = parse_ism_header(&mut file).expect("ISM header");
    let index = parse_ism_index(&mut file, &header).expect("ISM index");
    let split = index
        .rows
        .into_iter()
        .find(|row| (38..4082).contains(row))
        .expect("bucket starts inside the repeated run") as usize;

    let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
    let read = |name: &str, rows: &[usize]| {
        reopened
            .column_accessor(name)
            .expect("column")
            .scalar_cells_owned_for_rows(rows)
            .expect("selected scalars")
    };
    let block: Vec<_> = (35..4086).collect();
    let mut expected = vec![Some(ScalarValue::Int32(7)); block.len()];
    expected[2..block.len() - 3].fill(Some(ScalarValue::Int32(12)));
    assert_eq!(read("ANTENNA_ID", &block), expected);

    let rows = [split, 36, split - 1, 4083, split, 37, 4082, split + 1];
    assert_eq!(
        read("TIME", &rows),
        rows.map(|row| Some(ScalarValue::Float64(row as f64 + 0.5)))
    );
    assert_eq!(
        read("ANTENNA_ID", &rows),
        [12, 7, 12, 7, 12, 12, 12, 12].map(|id| Some(ScalarValue::Int32(id)))
    );
}

#[test]
fn selected_scalar_rows_handle_multi_bucket_missing_column_and_oob() {
    use casa_core::{PrimitiveType, RecordValue, ScalarValue};
    use tempfile::TempDir;

    let make_scalar_desc = |name: &str, option: i32| ColumnDescContents {
        class_name: "ScalarColumnDesc<int>".to_string(),
        col_name: name.to_string(),
        comment: String::new(),
        data_manager_type: "IncrementalStMan".to_string(),
        data_manager_group: "ISMData".to_string(),
        data_type: CasacoreDataType::TpInt,
        option,
        nrdim: 0,
        shape: vec![],
        max_length: 0,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array: false,
        primitive_type: Some(PrimitiveType::Int32),
    };

    let row_count = 64usize;
    let val_desc = make_scalar_desc("VAL_COL", 0);
    let values: Vec<Option<ScalarValue>> = (0..row_count)
        .map(|row| Some(ScalarValue::Int32((row as i32) * 3 + 1)))
        .collect();

    let dir = TempDir::new().expect("tempdir");
    let file_path = dir.path().join("multi-bucket.ism");
    let dm_blob = write_ism_scalar_columns_with_layout(
        &file_path,
        std::slice::from_ref(&val_desc),
        &[values.as_slice()],
        (false, Some(128), 1),
    )
    .expect("write multi-bucket ISM file");
    let header =
        parse_ism_header(&mut DataFile::open(&file_path).expect("open ism")).expect("parse header");
    assert!(
        header.nr_buckets >= 3,
        "expected >= 3 buckets, got {}",
        header.nr_buckets
    );

    let refs = [&val_desc];
    let across_buckets = [63usize, 1, 31, 0, 48, 17, 62, 16];
    let got =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 0, &across_buckets, false)
            .expect("read across buckets")
            .expect("scalar result");
    let expected: Vec<_> = across_buckets
        .iter()
        .map(|&row| Some(ScalarValue::Int32((row as i32) * 3 + 1)))
        .collect();
    assert_eq!(got, expected);

    let oob_err =
        read_ism_scalar_column_rows(&file_path, &dm_blob, None, &refs, 0, &[row_count], false)
            .expect_err("out-of-range row must error");
    assert!(
        oob_err
            .to_string()
            .contains("ISM index has no bucket for row"),
        "{oob_err}"
    );

    // Missing column index falls back to default_value and honors preserve_defaults.
    let short_bucket = IsmBucket {
        data: Vec::new(),
        col_indices: Vec::new(),
    };
    let opt_default_desc = make_scalar_desc("MISSING_OPT", 2);
    assert_eq!(
        write::decode_ism_scalar_bucket_cell(
            &short_bucket,
            &opt_default_desc,
            0,
            0,
            write::IsmScalarCellDecode {
                dt: CasacoreDataType::TpInt,
                big_endian: false,
                preserve_defaults: false,
            },
        )
        .expect("masked default"),
        None
    );
    assert_eq!(
        write::decode_ism_scalar_bucket_cell(
            &short_bucket,
            &opt_default_desc,
            0,
            0,
            write::IsmScalarCellDecode {
                dt: CasacoreDataType::TpInt,
                big_endian: false,
                preserve_defaults: true,
            },
        )
        .expect("preserved default"),
        Some(ScalarValue::Int32(0))
    );

    // Malformed empty column index returns FormatMismatch rather than panicking.
    let malformed_bucket = IsmBucket {
        data: Vec::new(),
        col_indices: vec![IsmBucketColIndex {
            n_values: 0,
            row_nrs: Vec::new(),
            offsets: Vec::new(),
        }],
    };
    let malformed_err = write::decode_ism_scalar_bucket_cell(
        &malformed_bucket,
        &val_desc,
        0,
        0,
        write::IsmScalarCellDecode {
            dt: CasacoreDataType::TpInt,
            big_endian: false,
            preserve_defaults: false,
        },
    )
    .expect_err("missing offset must error cleanly");
    assert!(
        malformed_err.to_string().contains("offset missing"),
        "{malformed_err}"
    );
}

#[test]
fn serialize_ism_bucket_writes_index_right_after_data() {
    let raw = write::serialize_ism_bucket(8192, &[0x01], &[(vec![0], vec![0])], false)
        .expect("serialize succeeds")
        .expect("bucket fits");
    assert_eq!(u32::from_le_bytes(raw[0..4].try_into().unwrap()), 5);
    assert_eq!(raw[4], 0x01);
    assert_eq!(u32::from_le_bytes(raw[5..9].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(raw[9..13].try_into().unwrap()), 0);
    assert_eq!(u32::from_le_bytes(raw[13..17].try_into().unwrap()), 0);
    assert!(raw[17..].iter().all(|&b| b == 0));
}
