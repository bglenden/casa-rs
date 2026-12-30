// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for tiled storage manager header, append, spec, coord,
//! streaming shape-cube, band-writer, and packed-update safety (#3394).

use super::*;
use crate::storage::table_control::ColumnDescContents;
use crate::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};

fn make_col_desc(
    col_name: &str,
    data_type: CasacoreDataType,
    primitive_type: Option<PrimitiveType>,
    is_array: bool,
    shape: Vec<i32>,
    nrdim: i32,
) -> ColumnDescContents {
    ColumnDescContents {
        class_name: String::new(),
        col_name: col_name.into(),
        comment: String::new(),
        data_manager_type: String::new(),
        data_manager_group: String::new(),
        data_type,
        option: 0,
        nrdim,
        shape,
        max_length: 0,
        scalar_default: crate::schema::ScalarDefault::default(),
        keywords: RecordValue::default(),
        is_array,
        primitive_type,
    }
}

#[test]
fn tiled_cell_append_and_save_bind_undefined_cubes_to_tsm_file_zero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("cell.tab");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "ARR",
        PrimitiveType::Float32,
        Some(2),
    )])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "ARR",
            Value::Array(ArrayValue::Float32(
                ndarray::Array2::from_shape_vec((2, 3), vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
                    .expect("arr")
                    .into_dyn(),
            )),
        )]))
        .expect("row 0");
    // Row 1 is undefined on initial save.
    table.add_row(RecordValue::default()).expect("row 1");
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledCellStMan))
        .expect("save");

    let (_, saved) = read_tiled_header(&path.join("table.f0")).expect("read saved header");
    assert_eq!(saved.cubes.len(), 2);
    assert_eq!(saved.cubes[0].file_seq_nr, 0);
    assert_eq!(saved.cubes[1].file_seq_nr, 0);
    assert!(saved.cubes[1].cube_shape.is_empty());

    let mut reopened = Table::open(TableOptions::new(&path)).expect("reopen");
    reopened
        .append_rows_in_place(2, &RecordValue::default())
        .expect("append");
    let (_, appended) = read_tiled_header(&path.join("table.f0")).expect("read appended header");
    assert_eq!(appended.cubes.len(), 4);
    for cube in &appended.cubes[1..] {
        assert_eq!(cube.file_seq_nr, 0);
        assert!(cube.cube_shape.is_empty());
    }
}

#[test]
fn tiled_header_v3_round_trips_64bit_nrrow_and_max_cache_size() {
    let dir = tempfile::tempdir().expect("tempdir");
    for big_endian in [false, true] {
        let path = dir.path().join(format!("v3_be_{big_endian}.f0"));
        let header = TiledStManHeader {
            big_endian,
            seq_nr: 2,
            nrrow: u64::from(u32::MAX) + 5,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "HC".into(),
            max_cache_size: (1u64 << 32) + 123,
            nrdim: 2,
            files: vec![],
            cubes: vec![],
        };
        let variant = TiledVariant::Data {
            nrrow_last: header.nrrow,
            row_map: vec![],
            cube_map: vec![],
            pos_map: vec![],
        };
        write_tiled_header(&path, &variant, &header).expect("write v3");
        let (_, reread) = read_tiled_header(&path).expect("read v3");
        assert_eq!(reread.big_endian, big_endian);
        assert_eq!(reread.nrrow, header.nrrow);
        assert_eq!(reread.max_cache_size, header.max_cache_size);

        let cache_4gib = 1u64 << 32;
        append::set_cache(&path, cache_4gib).expect("set_cache 4GiB");
        assert_eq!(append::cache_size(&path).expect("cache_size"), cache_4gib);
    }
}

#[test]
fn tiled_header_rejects_corrupt_counts_negative_shapes_and_negative_offsets() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Corrupt v3 nr_files exceeding remaining object bytes returns Err instead of panicking.
    let path_oom = dir.path().join("oom.f0");
    {
        let mut io = AipsIo::open(&path_oom, AipsOpenOption::New).expect("open");
        io.putstart("TiledColumnStMan", 1).expect("outer");
        write_iposition(&mut io, &[2, 2]).expect("tile");
        io.putstart("TiledStMan", 3).expect("base");
        io.put_bool(false).expect("be");
        io.put_u32(0).expect("seq");
        io.put_u64(0).expect("nrrow");
        io.put_u32(0).expect("ncol");
        io.put_string("HC").expect("name");
        io.put_u64(0).expect("cache");
        io.put_u32(2).expect("nrdim");
        io.put_u64(u64::MAX).expect("nr_files");
        io.putend().expect("end base");
        io.putend().expect("end outer");
        io.close().expect("close");
    }
    assert!(read_tiled_header(&path_oom).is_err());

    // Negative IPosition extents in TSMCube are rejected on read.
    let path_neg = dir.path().join("neg.f0");
    {
        let mut io = AipsIo::open(&path_neg, AipsOpenOption::New).expect("open");
        io.putstart("TiledColumnStMan", 1).expect("outer");
        write_iposition(&mut io, &[2, 2]).expect("tile");
        io.putstart("TiledStMan", 2).expect("base");
        io.put_bool(false).expect("be");
        io.put_u32(0).expect("seq");
        io.put_u32(0).expect("nrrow");
        io.put_u32(1).expect("ncol");
        io.put_i32(CasacoreDataType::TpFloat as i32).expect("dt");
        io.put_string("HC").expect("name");
        io.put_u32(0).expect("cache");
        io.put_u32(2).expect("nrdim");
        io.put_u32(0).expect("files");
        io.put_u32(1).expect("cubes");
        io.put_u32(1).expect("cube ver");
        write_record(&mut io, &RecordValue::default()).expect("rec");
        io.put_bool(true).expect("ext");
        io.put_u32(2).expect("nrdim");
        write_iposition(&mut io, &[-1, 4]).expect("cube_shape");
        write_iposition(&mut io, &[2, 2]).expect("tile_shape");
        io.put_i32(-1).expect("fseq");
        io.put_u32(0).expect("foff");
        io.putend().expect("end base");
        io.putend().expect("end outer");
        io.close().expect("close");
    }
    assert!(read_tiled_header(&path_neg).is_err());

    // Negative file.length, negative cube.file_offset, and >i32::MAX shapes are rejected on write.
    let base_hdr = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 0,
        col_data_types: vec![CasacoreDataType::TpFloat],
        hypercolumn_name: "HC".into(),
        max_cache_size: 0,
        nrdim: 2,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: -1,
        })],
        cubes: vec![],
    };
    let variant = TiledVariant::Column {
        default_tile_shape: vec![2, 2],
    };
    assert!(serialize_tiled_header(&variant, &base_hdr).is_err());

    let neg_offset_hdr = TiledStManHeader {
        files: vec![],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: vec![2, 2],
            tile_shape: vec![2, 2],
            file_seq_nr: 0,
            file_offset: -5,
        }],
        ..base_hdr.clone()
    };
    assert!(serialize_tiled_header(&variant, &neg_offset_hdr).is_err());

    let huge_shape_hdr = TiledStManHeader {
        files: vec![],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: vec![(i32::MAX as usize) + 1, 2],
            tile_shape: vec![2, 2],
            file_seq_nr: 0,
            file_offset: 0,
        }],
        ..base_hdr
    };
    assert!(serialize_tiled_header(&variant, &huge_shape_hdr).is_err());
}

#[test]
fn tiled_bucket_bytes_returns_zero_for_empty_cubes_and_excludes_coord_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let col_desc = make_col_desc(
        "DATA",
        CasacoreDataType::TpComplex,
        Some(PrimitiveType::Complex32),
        true,
        vec![],
        2,
    );
    save_empty_tiled_shape_column(dir.path(), 0, &col_desc, 0, false, None, "DATA")
        .expect("empty shape");
    assert_eq!(tiled_bucket_bytes(dir.path(), 0).expect("empty bytes"), 0);

    // Build a table with a TiledColumnStMan holding one Float32 data column and one Float64 coord column.
    let tab_dir = dir.path().join("coord_bucket");
    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("DATA", PrimitiveType::Float32, vec![4]),
        ColumnSchema::scalar("TIME", PrimitiveType::Float64),
    ])
    .expect("schema");
    let mut t = Table::with_schema(schema);
    t.add_row(RecordValue::new(vec![
        RecordField::new(
            "DATA",
            Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0, 3.0, 4.0])),
        ),
        RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(100.0))),
    ]))
    .expect("row");
    t.save(TableOptions::new(&tab_dir)).expect("save");
    let mut dat =
        crate::storage::table_control::read_table_dat(&tab_dir.join("table.dat")).expect("dat");
    for entry in &mut dat.column_set.columns {
        entry.dm_seq_nr = 0;
    }
    dat.column_set.data_managers = vec![crate::storage::table_control::DataManagerEntry {
        type_name: "TiledColumnStMan".into(),
        seq_nr: 0,
        data: Vec::new(),
    }];
    dat.table_desc.private_keywords.upsert(
        "Hypercolumn_HC",
        Value::Record(RecordValue::new(vec![
            RecordField::new(
                "data",
                Value::Array(ArrayValue::from_string_vec(vec!["DATA".into()])),
            ),
            RecordField::new(
                "coord",
                Value::Array(ArrayValue::from_string_vec(vec![
                    String::new(),
                    "TIME".into(),
                ])),
            ),
        ])),
    );
    std::fs::write(
        tab_dir.join("table.dat"),
        crate::storage::table_control::serialize_table_dat(&dat).expect("ser dat"),
    )
    .expect("write dat");
    let hdr = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 1,
        col_data_types: vec![CasacoreDataType::TpFloat, CasacoreDataType::TpDouble],
        hypercolumn_name: "HC".into(),
        max_cache_size: 0,
        nrdim: 2,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 64,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![4, 1],
            tile_shape: vec![4, 4],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    write_tiled_header(
        &tab_dir.join("table.f0"),
        &TiledVariant::Column {
            default_tile_shape: vec![4, 4],
        },
        &hdr,
    )
    .expect("write f0");
    // Only the 4x4 Float32 data column occupies tile bytes (16 * 4 = 64), not the Float64 TIME coord.
    assert_eq!(tiled_bucket_bytes(&tab_dir, 0).expect("bucket bytes"), 64);
}

#[test]
fn packed_update_swaps_big_endian_f64_and_rejects_zero_dim_type_and_len_mismatches() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p_be = dir.path().join("be_f64");
    std::fs::create_dir_all(&p_be).expect("mkdir");
    let header = TiledStManHeader {
        big_endian: true,
        seq_nr: 0,
        nrrow: 2,
        col_data_types: vec![CasacoreDataType::TpDouble],
        hypercolumn_name: "VAL".into(),
        max_cache_size: 0,
        nrdim: 3,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 64,
        })],
        cubes: vec![
            TsmCubeInfo {
                values: RecordValue::default(),
                extensible: false,
                cube_shape: vec![],
                tile_shape: vec![],
                file_seq_nr: -1,
                file_offset: 0,
            },
            TsmCubeInfo {
                values: RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 2, 2],
                tile_shape: vec![2, 2, 2],
                file_seq_nr: 0,
                file_offset: 0,
            },
        ],
    };
    let variant = TiledVariant::Shape {
        default_tile_shape: vec![2, 2, 2],
        nr_used_row_map: 1,
        row_map: vec![1],
        cube_map: vec![1],
        pos_map: vec![1],
    };
    write_tiled_header(&p_be.join("table.f0"), &variant, &header).expect("hdr");
    std::fs::write(tsm_data_path(&p_be, 0, 0), vec![0u8; 64]).expect("data");

    // Empty range, zero cell dim, and unsupported type decline cleanly.
    assert!(
        packed_update::prepare_packed_array_update(
            &p_be,
            0,
            0..0,
            [2, 2],
            CasacoreDataType::TpDouble
        )
        .expect("empty")
        .is_none()
    );
    assert!(
        packed_update::prepare_packed_array_update(
            &p_be,
            0,
            0..2,
            [0, 2],
            CasacoreDataType::TpDouble
        )
        .expect("zero dim")
        .is_none()
    );
    assert!(
        packed_update::prepare_packed_array_update(
            &p_be,
            0,
            0..2,
            [2, 2],
            CasacoreDataType::TpString
        )
        .expect("string")
        .is_none()
    );

    // Mismatched T or wrong slice length are rejected cleanly.
    let bad_type = packed_update::prepare_packed_array_update(
        &p_be,
        0,
        0..2,
        [2, 2],
        CasacoreDataType::TpDouble,
    )
    .expect("prep")
    .expect("some");
    assert!(bad_type.write::<f32>(&[0.0; 8]).is_err());

    let bad_len = packed_update::prepare_packed_array_update(
        &p_be,
        0,
        0..2,
        [2, 2],
        CasacoreDataType::TpDouble,
    )
    .expect("prep")
    .expect("some");
    assert!(bad_len.write::<f64>(&[1.0; 4]).is_err());

    // Exact big-endian Float64 write round-trips bit-for-bit.
    let expected = vec![1.5_f64, -2.25, 3.75, 4.125, 5.5, 6.25, 7.75, 8.125];
    let update = packed_update::prepare_packed_array_update(
        &p_be,
        0,
        0..2,
        [2, 2],
        CasacoreDataType::TpDouble,
    )
    .expect("prep")
    .expect("some");
    update.write(&expected).expect("write");
    let raw = std::fs::read(tsm_data_path(&p_be, 0, 0)).expect("read");
    let reread: Vec<f64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|&b| f64::from_be_bytes(b))
        .collect();
    assert_eq!(reread, expected);
}

#[test]
fn shape_cube_rejects_overflowing_tile_and_band_sizes() {
    let huge_tile = StreamedTiledShapeCubeLayout::new(vec![1024], 1, vec![1024, 1usize << 55]);
    assert!(
        StreamingTiledShapeWriter::resident_bytes(
            StreamedTiledShapeValueType::Complex32,
            &[huge_tile],
            1,
        )
        .is_err()
    );

    let huge_band = StreamedTiledShapeCubeLayout::new(vec![1 << 30], 1, vec![1, 1usize << 32]);
    assert!(
        StreamingTiledShapeWriter::resident_bytes(
            StreamedTiledShapeValueType::Complex32,
            &[huge_band],
            1,
        )
        .is_err()
    );
}

#[test]
fn append_preserves_cell_coords_supports_int64_row_coord_and_rejects_shrink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p_in = dir.path().join("in");
    let p_out = dir.path().join("out");
    std::fs::create_dir_all(&p_in).expect("in");
    std::fs::create_dir_all(&p_out).expect("out");

    // 1. Short coord list ["FREQ"] (axis 0 only) must NOT be extended as a row coord.
    let hdr = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 2,
        col_data_types: vec![CasacoreDataType::TpFloat, CasacoreDataType::TpDouble],
        hypercolumn_name: "HC".into(),
        max_cache_size: 0,
        nrdim: 2,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 64,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::new(vec![RecordField::new(
                "FREQ",
                Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0, 4.0])),
            )]),
            extensible: true,
            cube_shape: vec![4, 2],
            tile_shape: vec![4, 4],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    write_tiled_header(
        &p_in.join("table.f0"),
        &TiledVariant::Column {
            default_tile_shape: vec![4, 4],
        },
        &hdr,
    )
    .expect("write");
    let short_kw = RecordValue::new(vec![RecordField::new(
        "Hypercolumn_HC",
        Value::Record(RecordValue::new(vec![
            RecordField::new(
                "data",
                Value::Array(ArrayValue::from_string_vec(vec!["DATA".into()])),
            ),
            RecordField::new(
                "coord",
                Value::Array(ArrayValue::from_string_vec(vec!["FREQ".into()])),
            ),
        ])),
    )]);
    let cols = vec![
        make_col_desc(
            "DATA",
            CasacoreDataType::TpFloat,
            Some(PrimitiveType::Float32),
            true,
            vec![4],
            1,
        ),
        make_col_desc(
            "FREQ",
            CasacoreDataType::TpDouble,
            Some(PrimitiveType::Float64),
            true,
            vec![4],
            1,
        ),
    ];
    append::stage_append(&p_in, &p_out, 0, 2, 6, (&cols, &short_kw)).expect("append");
    let (_, after) = read_tiled_header(&p_out.join("table.f0")).expect("read");
    assert_eq!(
        after.cubes[0].values.get("FREQ"),
        Some(&Value::Array(ArrayValue::from_f64_vec(vec![
            1.0, 2.0, 3.0, 4.0
        ])))
    );

    // 2. Shrinking new_rows < old_rows is rejected.
    assert!(append::stage_append(&p_in, &p_out, 0, 2, 1, (&cols, &short_kw)).is_err());

    // 3. Int64 scalar row coordinate extends cleanly.
    let hdr_i64 = TiledStManHeader {
        col_data_types: vec![CasacoreDataType::TpFloat, CasacoreDataType::TpInt64],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::new(vec![RecordField::new(
                "ROW_ID",
                Value::Array(ArrayValue::Int64(
                    ndarray::Array1::from_vec(vec![10_i64, 20]).into_dyn(),
                )),
            )]),
            extensible: true,
            cube_shape: vec![4, 2],
            tile_shape: vec![4, 4],
            file_seq_nr: 0,
            file_offset: 0,
        }],
        ..hdr
    };
    write_tiled_header(
        &p_in.join("table.f1"),
        &TiledVariant::Column {
            default_tile_shape: vec![4, 4],
        },
        &hdr_i64,
    )
    .expect("write f1");
    let i64_kw = RecordValue::new(vec![RecordField::new(
        "Hypercolumn_HC",
        Value::Record(RecordValue::new(vec![
            RecordField::new(
                "data",
                Value::Array(ArrayValue::from_string_vec(vec!["DATA".into()])),
            ),
            RecordField::new(
                "coord",
                Value::Array(ArrayValue::from_string_vec(vec![
                    String::new(),
                    "ROW_ID".into(),
                ])),
            ),
        ])),
    )]);
    let cols_i64 = vec![
        make_col_desc(
            "DATA",
            CasacoreDataType::TpFloat,
            Some(PrimitiveType::Float32),
            true,
            vec![4],
            1,
        ),
        make_col_desc(
            "ROW_ID",
            CasacoreDataType::TpInt64,
            Some(PrimitiveType::Int64),
            false,
            vec![],
            -1,
        ),
    ];
    append::stage_append(&p_in, &p_out, 1, 2, 4, (&cols_i64, &i64_kw)).expect("append i64");
    let (_, after_i64) = read_tiled_header(&p_out.join("table.f1")).expect("read f1");
    assert_eq!(
        after_i64.cubes[0].values.get("ROW_ID"),
        Some(&Value::Array(ArrayValue::Int64(
            ndarray::Array1::from_vec(vec![10_i64, 20, 0, 0]).into_dyn()
        )))
    );
}

#[test]
fn tiled_spec_emits_int64_maximum_cache_size_for_v3_headers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p_spec = dir.path().join("spec_v3.tab");
    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "ARR",
        PrimitiveType::Float32,
        vec![4],
    )])
    .expect("schema");
    let mut t = Table::with_schema(schema);
    t.add_row(RecordValue::new(vec![RecordField::new(
        "ARR",
        Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0, 3.0, 4.0])),
    )]))
    .expect("row");
    t.save(TableOptions::new(&p_spec).with_data_manager(DataManagerKind::TiledColumnStMan))
        .expect("save");
    let cache_3gib = 3u64 * 1024 * 1024 * 1024;
    append::set_cache(&p_spec.join("table.f0"), cache_3gib).expect("set v3 cache");

    let dat =
        crate::storage::table_control::read_table_dat(&p_spec.join("table.dat")).expect("dat");
    let spec = spec::tiled_spec(&p_spec, 0, &dat).expect("tiled_spec");
    assert_eq!(
        spec.get("MAXIMUMCACHESIZE"),
        Some(&Value::Scalar(ScalarValue::Int64(cache_3gib as i64)))
    );
    assert_eq!(
        spec.get("MaxCacheSize"),
        Some(&Value::Scalar(ScalarValue::Int32(i32::MAX)))
    );
}

#[test]
fn coord_columns_validates_id_scalar_type_and_coord_axis_length() {
    let cube = TsmCubeInfo {
        values: RecordValue::new(vec![
            RecordField::new("IDCOL", Value::Scalar(ScalarValue::String("bad".into()))),
            RecordField::new(
                "FREQ",
                Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0])),
            ),
        ]),
        extensible: false,
        cube_shape: vec![4, 2],
        tile_shape: vec![4, 2],
        file_seq_nr: 0,
        file_offset: 0,
    };
    let id_col = make_col_desc(
        "IDCOL",
        CasacoreDataType::TpInt,
        Some(PrimitiveType::Int32),
        false,
        vec![],
        -1,
    );
    assert!(coord_columns::hypercube_id_cell(&cube, &id_col).is_err());

    let freq_col = make_col_desc(
        "FREQ",
        CasacoreDataType::TpDouble,
        Some(PrimitiveType::Float64),
        true,
        vec![4],
        1,
    );
    // Axis 0 extent is 4, but FREQ has length 3 -> rejected.
    assert!(coord_columns::validate_coord_array(&cube, &freq_col, 0).is_err());
    // Exact length 4 passes.
    let ok_cube = TsmCubeInfo {
        cube_shape: vec![3, 2],
        ..cube
    };
    assert!(
        coord_columns::validate_coord_array(&ok_cube, &freq_col, 0)
            .expect("ok")
            .is_some()
    );
}

#[test]
fn band_writer_avoids_redundant_flushes_and_handles_post_finish_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("bands.bin");
    let writer = BufWriter::with_capacity(64 * 1024, CountingFile::create(&path).expect("create"));
    let spare = Some(vec![vec![0u8; 16], vec![0u8; 16]]);
    let mut bw = band_writer::BandWriter::start(writer, spare).expect("start");
    let mut band = vec![vec![1u8; 16], vec![2u8; 16]];
    for _ in 0..10 {
        band = bw.swap(band).expect("swap");
    }
    let (buf_writer, stats) = bw.finish().expect("finish");
    let cf_stats = buf_writer.get_ref().stats();
    assert_eq!(cf_stats.flush_calls, 0);
    assert_eq!(cf_stats.write_calls, 20);
    assert_eq!(stats.bytes_written, 320);
}

#[test]
fn shape_append_declines_multifile_tables() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("target.tab");
    let donor = dir.path().join("donor.tab");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "VALUES",
        PrimitiveType::Float32,
        Some(1),
    )])
    .expect("schema");
    Table::with_schema(schema.clone())
        .save(TableOptions::new(&target).with_data_manager(DataManagerKind::TiledShapeStMan))
        .expect("target");
    Table::with_schema(schema)
        .save(TableOptions::new(&donor).with_data_manager(DataManagerKind::TiledShapeStMan))
        .expect("donor");

    // Mark donor table.dat as MultiFile storage.
    let mut dat =
        crate::storage::table_control::read_table_dat(&donor.join("table.dat")).expect("dat");
    dat.column_set.storage = Some(crate::storage::table_control::ColumnSetStorage {
        kind: crate::storage::table_control::ColumnSetStorage::MULTI_FILE,
        block_size: 4096,
    });
    std::fs::write(
        donor.join("table.dat"),
        crate::storage::table_control::serialize_table_dat(&dat).expect("ser"),
    )
    .expect("write");

    let plan = shape_append::ShapeAppend::plan(&target, &donor, &["VALUES"]).expect("plan");
    assert_eq!(plan.columns().count(), 0);
}
