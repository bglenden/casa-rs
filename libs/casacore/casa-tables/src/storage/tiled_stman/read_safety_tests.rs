// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for tiled storage manager read, cache, session, shared
//! cache, strided slice, and tile-byte soundness (#3394 Wave 2).

use casa_core::{ArrayValue, Complex64, PrimitiveType, RecordValue};
use ndarray::{ArrayD, IxDyn, s};
use tempfile::tempdir;

use super::*;
use crate::storage::data_type::CasacoreDataType;
use crate::{Table, TableOptions};

#[test]
fn put_slice_rejects_short_oob_type_mismatch_and_handles_empty_without_panic() {
    let dir = tempdir().unwrap();
    let mut storage =
        TiledArrayStorage::create::<f32>(dir.path(), &[4, 4], &[2, 2], false, 0, "DATA").unwrap();
    storage
        .put_slice_fortran(&[1.0f32; 16], &[0, 0], &[4, 4])
        .unwrap();

    // F1: short slice must be rejected with FormatMismatch (never OOB read via unsafe).
    let backing = [1.0f32, 2.0, 3.0, 4.0, 777.0, 888.0];
    assert!(matches!(
        storage.put_slice_c_order(&backing[..4], &[0, 0], &[2, 3]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage.put_slice_fortran(&backing[..4], &[0, 0], &[2, 3]),
        Err(StorageError::FormatMismatch(_))
    ));

    // F1: out-of-bounds slices must error rather than silently truncating.
    let oob = vec![9.0f32; 16];
    assert!(matches!(
        storage.put_slice_c_order(&oob, &[2, 2], &[4, 4]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage.put_slice_fortran(&oob, &[2, 2], &[4, 4]),
        Err(StorageError::FormatMismatch(_))
    ));
    let oob_arr = ArrayD::from_shape_vec(IxDyn(&[4, 4]), oob).unwrap();
    assert!(matches!(
        storage.put_slice(&oob_arr, &[2, 2]),
        Err(StorageError::FormatMismatch(_))
    ));

    // F1: rank mismatch and multiply-overflow shape must error cleanly.
    assert!(matches!(
        storage.put_slice_c_order(&[1.0f32], &[0], &[1, 1]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage.put_slice_c_order::<f32>(&[], &[0, 0], &[1, usize::MAX / 2 + 1]),
        Err(StorageError::FormatMismatch(_))
    ));

    // F1: empty in-bounds slices short-circuit cleanly without subtraction underflow;
    // empty slices with non-empty data or OOB start error.
    storage
        .put_slice_c_order::<f32>(&[], &[0, 0], &[0, 2])
        .unwrap();
    storage
        .put_slice_fortran::<f32>(&[], &[0, 0], &[0, 2])
        .unwrap();
    let empty_arr = ArrayD::<f32>::zeros(IxDyn(&[0, 2]));
    storage.put_slice(&empty_arr, &[0, 0]).unwrap();
    assert!(matches!(
        storage.put_slice_c_order(&[1.0f32], &[0, 0], &[0, 2]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage.put_slice_c_order::<f32>(&[], &[5, 0], &[0, 2]),
        Err(StorageError::FormatMismatch(_))
    ));

    // F1: get_slice validates bounds BEFORE allocating output Vec (no OOM/capacity panic).
    assert!(matches!(
        storage.get_slice::<f32>(&[0, 0], &[usize::MAX, 1]),
        Err(StorageError::FormatMismatch(_))
    ));

    // F1: direct TiledFileIO calls reject mismatched T::STORAGE_TYPE.
    assert!(matches!(
        storage.inner.get_slice::<f64>(&[0, 0], &[2, 2]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage
            .inner
            .get_strided_slice::<f64>(&[0, 0], &[2, 2], &[1, 1]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        storage
            .inner
            .put_slice_c_order(&[0.0f64; 4], &[0, 0], &[2, 2]),
        Err(StorageError::FormatMismatch(_))
    ));

    // Verify original data remained completely intact across all rejected writes.
    assert_eq!(
        storage
            .get_all::<f32>()
            .unwrap()
            .as_slice_memory_order()
            .unwrap(),
        &[1.0f32; 16]
    );
}

#[test]
fn single_pixel_bool_tiles_unpack_bit_zero_matching_casacore() {
    let dir = tempdir().unwrap();
    // On-disk bytes with non-zero unused padding bits 1..7:
    // casacore Conversion::bitToBool tests only bit 0 -> [true, false, true, false].
    let raw_bytes = [0xFFu8, 0x02, 0x03, 0xFE];
    let expected = [true, false, true, false];

    // 1. TiledArrayStorage (Flat and LRU caches) via get_all, get_at, get_strided_slice.
    let cell_dir = dir.path().join("bool1px_cell");
    let layout =
        TiledArrayStorageLayout::new(&[4], &[1], PrimitiveType::Bool, false, 0, "B", 1024).unwrap();
    TiledArrayStorage::create_filled_bool_table(&cell_dir, &layout, false).unwrap();
    std::fs::write(tsm_data_path(&cell_dir, 0, 0), raw_bytes).unwrap();

    for budget in [1024usize, 2usize] {
        let mut st = TiledArrayStorage::open_with_cache::<bool>(&cell_dir, 0, budget).unwrap();
        assert_eq!(st.get_all::<bool>().unwrap().as_slice().unwrap(), &expected);
        for (i, &exp) in expected.iter().enumerate() {
            assert_eq!(st.get_at::<bool>(&[i]).unwrap(), exp);
        }
        assert_eq!(
            st.get_strided_slice::<bool>(&[0], &[2], &[2])
                .unwrap()
                .as_slice()
                .unwrap(),
            &[true, true]
        );
        assert_eq!(
            st.get_strided_slice::<bool>(&[1], &[2], &[2])
                .unwrap()
                .as_slice()
                .unwrap(),
            &[false, false]
        );
        // Round-trip write back produces canonical 0/1 bytes on disk.
        st.put_slice_fortran(&expected, &[0], &[4]).unwrap();
        st.flush().unwrap();
        assert_eq!(
            std::fs::read(tsm_data_path(&cell_dir, 0, 0)).unwrap(),
            vec![1u8, 0, 1, 0]
        );
        // Restore raw non-canonical bytes for the second budget iteration.
        std::fs::write(tsm_data_path(&cell_dir, 0, 0), raw_bytes).unwrap();
    }

    // 2. Shared & streamed tile loaders (read_session.rs) unpack bit 0 canonically.
    let shape_dir = dir.path().join("bool1px_shape");
    std::fs::create_dir_all(&shape_dir).unwrap();
    std::fs::write(tsm_data_path(&shape_dir, 0, 0), raw_bytes).unwrap();
    let header = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 1,
        col_data_types: vec![CasacoreDataType::TpBool],
        hypercolumn_name: "FLAG".to_string(),
        max_cache_size: 0,
        nrdim: 3,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 4,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![1, 4, 1],
            tile_shape: vec![1, 1, 1],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    let mut session = TileReadSession::new();
    let mut streamed = Vec::new();
    for (tile_idx, &exp_bit) in [1u8, 0, 1, 0].iter().enumerate() {
        let shared = load_shared_column_tile(
            &shape_dir,
            0,
            &header,
            0,
            &header.cubes[0],
            0,
            1,
            0,
            CasacoreDataType::TpBool,
            tile_idx,
            &mut session,
        )
        .unwrap();
        assert_eq!(shared.as_ref(), &[exp_bit]);
        load_streamed_column_tile(
            &shape_dir,
            0,
            &header,
            &header.cubes[0],
            1,
            0,
            CasacoreDataType::TpBool,
            tile_idx,
            4 - tile_idx,
            &mut session,
            &mut streamed,
        )
        .unwrap();
        assert_eq!(streamed.as_slice(), &[exp_bit]);
    }
}

#[test]
fn lru_read_error_preserves_slot_bijection_and_dirty_writes() {
    let dir = tempdir().unwrap();
    // 6 tiles of 4 f32s = 16 bytes each; 3-slot LRU (48 bytes).
    {
        let mut init = TiledFileIO::create_with_cache_limit(
            dir.path(),
            &[24],
            &[4],
            PrimitiveType::Float32,
            false,
            1,
            "DATA2",
            48,
        )
        .unwrap();
        for t in 0..6usize {
            init.put_slice_fortran(&[(t + 1) as f32; 4], &[t * 4], &[4])
                .unwrap();
        }
        init.flush().unwrap();
    }
    let mut io = TiledFileIO::open_with_cache_limit(dir.path(), 1, 48).unwrap();
    assert_eq!(
        io.get_slice::<f32>(&[0], &[4]).unwrap().as_slice().unwrap(),
        &[1.0; 4]
    );
    assert_eq!(
        io.get_slice::<f32>(&[4], &[4]).unwrap().as_slice().unwrap(),
        &[2.0; 4]
    );
    assert_eq!(
        io.get_slice::<f32>(&[8], &[4]).unwrap().as_slice().unwrap(),
        &[3.0; 4]
    );

    // Truncate file to 64 bytes (tiles 0..=3 readable; tiles 4,5 missing).
    // Request tile 3 -> batch load [3, 4, 5] fails; cache must remain consistent.
    let tsm = tsm_data_path(dir.path(), 1, 0);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&tsm)
        .unwrap()
        .set_len(64)
        .unwrap();
    assert!(io.get_slice::<f32>(&[12], &[4]).is_err());

    // Subsequent reads, dirty writes, evictions, and flush must preserve dirty 42.0 -> 55.0.
    assert_eq!(
        io.get_slice::<f32>(&[0], &[4]).unwrap().as_slice().unwrap(),
        &[1.0; 4]
    );
    io.put_slice_fortran(&[42.0f32; 4], &[8], &[4]).unwrap();
    assert_eq!(
        io.get_slice::<f32>(&[4], &[4]).unwrap().as_slice().unwrap(),
        &[2.0; 4]
    );
    assert_eq!(
        io.get_slice::<f32>(&[8], &[4]).unwrap().as_slice().unwrap(),
        &[42.0; 4]
    );
    io.put_slice_fortran(&[55.0f32; 4], &[8], &[4]).unwrap();
    io.flush().unwrap();

    // Restore file length to 96 bytes so verify open succeeds, and confirm tile 2 holds 55.0.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&tsm)
        .unwrap()
        .set_len(96)
        .unwrap();
    let mut verify = TiledFileIO::open_with_cache_limit(dir.path(), 1, 48).unwrap();
    assert_eq!(
        verify
            .get_slice::<f32>(&[8], &[4])
            .unwrap()
            .as_slice()
            .unwrap(),
        &[55.0; 4]
    );
}

#[test]
fn tiled_file_io_open_rejects_high_rank_multicol_negative_offset_and_truncated() {
    let dir = tempdir().unwrap();

    // 1. 9-D header (> MAX_NDIM) rejected on open instead of panicking later.
    let p9 = dir.path().join("nine_d");
    std::fs::create_dir_all(&p9).unwrap();
    let h9 = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 1,
        col_data_types: vec![CasacoreDataType::TpFloat],
        hypercolumn_name: "A".to_string(),
        max_cache_size: 0,
        nrdim: 9,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 4,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: vec![1; 9],
            tile_shape: vec![1; 9],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    write_tiled_header(
        &p9.join("table.f0"),
        &TiledVariant::Cell {
            default_tile_shape: vec![1; 9],
        },
        &h9,
    )
    .unwrap();
    std::fs::write(tsm_data_path(&p9, 0, 0), 42.0f32.to_le_bytes()).unwrap();
    assert!(matches!(
        TiledFileIO::open(&p9, 0),
        Err(StorageError::FormatMismatch(_))
    ));

    // 2. Multi-column TiledCellStMan rejected on open instead of reading wrong bucket offsets.
    let pm = dir.path().join("multicol");
    std::fs::create_dir_all(&pm).unwrap();
    let hm = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 1,
        col_data_types: vec![CasacoreDataType::TpFloat, CasacoreDataType::TpDouble],
        hypercolumn_name: "M".to_string(),
        max_cache_size: 0,
        nrdim: 1,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 24,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: vec![2],
            tile_shape: vec![1],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    write_tiled_header(
        &pm.join("table.f0"),
        &TiledVariant::Cell {
            default_tile_shape: vec![1],
        },
        &hm,
    )
    .unwrap();
    std::fs::write(tsm_data_path(&pm, 0, 0), [0u8; 24]).unwrap();
    assert!(matches!(
        TiledFileIO::open(&pm, 0),
        Err(StorageError::FormatMismatch(_))
    ));

    // 3. Truncated TSM file rejected on open before preallocating per-tile tables.
    let pt = dir.path().join("truncated");
    std::fs::create_dir_all(&pt).unwrap();
    let ht = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 1,
        col_data_types: vec![CasacoreDataType::TpFloat],
        hypercolumn_name: "T".to_string(),
        max_cache_size: 0,
        nrdim: 1,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 400,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: vec![100],
            tile_shape: vec![1],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    write_tiled_header(
        &pt.join("table.f0"),
        &TiledVariant::Cell {
            default_tile_shape: vec![1],
        },
        &ht,
    )
    .unwrap();
    std::fs::write(tsm_data_path(&pt, 0, 0), [0u8; 16]).unwrap();
    assert!(matches!(
        TiledFileIO::open(&pt, 0),
        Err(StorageError::FormatMismatch(_))
    ));
}

#[test]
fn tiled_array_flush_and_aligned_write_invalidate_shared_tile_cache() {
    let dir = tempdir().unwrap();

    // 1. Flat/LRU flush invalidates SHARED_TILE_CACHE for already-open Table handles.
    let path = dir.path().join("flush_coherence");
    let layout = TiledArrayStorageLayout::new(
        &[2, 2],
        &[2, 2],
        PrimitiveType::Float32,
        false,
        0,
        "MAP",
        1024,
    )
    .unwrap();
    {
        let mut st = TiledArrayStorage::create_planned_table(&path, &layout).unwrap();
        st.put_slice_fortran(&[1.0f32, 2.0, 3.0, 4.0], &[0, 0], &[2, 2])
            .unwrap();
        st.flush().unwrap();
    }
    let reader = Table::open(TableOptions::new(&path)).unwrap();
    let Some(ArrayValue::Float32(before)) =
        &reader.get_array_cells_owned_uncached("MAP", &[0]).unwrap()[0]
    else {
        panic!("expected Float32");
    };
    assert_eq!(before[[0, 0]], 1.0);

    {
        let mut st = TiledArrayStorage::open::<f32>(&path, 0).unwrap();
        st.put_slice_fortran(&[99.0f32, 98.0, 97.0, 96.0], &[0, 0], &[2, 2])
            .unwrap();
        st.flush().unwrap();
    }
    let Some(ArrayValue::Float32(after)) =
        &reader.get_array_cells_owned_uncached("MAP", &[0]).unwrap()[0]
    else {
        panic!("expected Float32");
    };
    assert_eq!(after[[0, 0]], 99.0);

    // 2. put_aligned_c_order_tiles also invalidates SHARED_TILE_CACHE for existing Table handles.
    let aligned_path = dir.path().join("aligned_coherence");
    let aligned_layout = TiledArrayStorageLayout::new(
        &[2, 2, 1, 2],
        &[2, 2, 1, 1],
        PrimitiveType::Float32,
        false,
        0,
        "MAP",
        16,
    )
    .unwrap();
    {
        let mut st =
            TiledArrayStorage::create_planned_table(&aligned_path, &aligned_layout).unwrap();
        st.put_slice_fortran(&[1.0f32; 8], &[0, 0, 0, 0], &[2, 2, 1, 2])
            .unwrap();
        st.flush().unwrap();
    }
    let reader2 = Table::open(TableOptions::new(&aligned_path)).unwrap();
    let Some(ArrayValue::Float32(before2)) =
        &reader2.get_array_cells_owned_uncached("MAP", &[0]).unwrap()[0]
    else {
        panic!("expected Float32");
    };
    assert_eq!(before2[[0, 0, 0, 0]], 1.0);

    {
        let mut st = TiledArrayStorage::open_with_cache::<f32>(&aligned_path, 0, 16).unwrap();
        assert!(
            st.put_aligned_c_order_tiles(&[77.0f32; 8], &[0, 0, 0, 0], &[2, 2, 1, 2])
                .unwrap()
        );
    }
    let Some(ArrayValue::Float32(after2)) =
        &reader2.get_array_cells_owned_uncached("MAP", &[0]).unwrap()[0]
    else {
        panic!("expected Float32");
    };
    assert_eq!(after2[[0, 0, 0, 0]], 77.0);
}

#[test]
fn shared_cache_overwrite_accounting_retired_rejection_and_session_invalidation() {
    // 1. Overwriting an existing key does not leak `bytes_used`, and retired manager_ids are rejected.
    let mut state = SharedTileCacheState {
        budget_bytes: 16,
        bytes_used: 0,
        clock: 0,
        next_manager_id: 1,
        manager_ids: std::collections::HashMap::new(),
        active_managers: std::collections::HashSet::new(),
        entries: std::collections::HashMap::new(),
    };
    let active_id = state.manager_id(Path::new("/tmp/test_accounting"), 0);
    let key = SharedTileKey {
        manager_id: active_id,
        cube_idx: 0,
        target_col_idx: 0,
        tile_index: 0,
        is_bool: false,
        tile_nelem: 2,
    };
    let tile = Arc::<[u8]>::from(vec![1u8; 8]);
    state.insert(key.clone(), Arc::clone(&tile));
    state.insert(key.clone(), Arc::clone(&tile));
    state.insert(key.clone(), Arc::clone(&tile));
    assert_eq!(state.entries.len(), 1);
    assert_eq!(state.bytes_used, 8);

    // Retired manager_id must not be accepted back into the cache.
    let retired_key = SharedTileKey {
        manager_id: active_id + 999,
        ..key.clone()
    };
    state.insert(retired_key.clone(), Arc::clone(&tile));
    assert!(!state.entries.contains_key(&retired_key));
    assert_eq!(state.bytes_used, 8);

    // 2. Reused TileReadSession refreshes after invalidate_shared_tile_cache_for_table
    // and never injects zombie entries under retired manager_ids.
    let dir = tempdir().unwrap();
    let table_path = dir.path().join("session_refresh");
    std::fs::create_dir_all(&table_path).unwrap();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&10.0f32.to_le_bytes());
    bytes.extend_from_slice(&20.0f32.to_le_bytes());
    std::fs::write(tsm_data_path(&table_path, 0, 0), &bytes).unwrap();
    let header = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 2,
        col_data_types: vec![CasacoreDataType::TpFloat],
        hypercolumn_name: "DATA".to_string(),
        max_cache_size: 0,
        nrdim: 2,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 8,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![1, 2],
            tile_shape: vec![1, 1],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    let mut session = TileReadSession::new();
    let t0 = load_shared_column_tile(
        &table_path,
        0,
        &header,
        0,
        &header.cubes[0],
        0,
        4,
        0,
        CasacoreDataType::TpFloat,
        0,
        &mut session,
    )
    .unwrap();
    assert_eq!(decode_f32_scalar(&t0, SHARED_TILE_BIG_ENDIAN), 10.0);

    let mut updated = Vec::new();
    updated.extend_from_slice(&111.0f32.to_le_bytes());
    updated.extend_from_slice(&222.0f32.to_le_bytes());
    std::fs::write(tsm_data_path(&table_path, 0, 0), &updated).unwrap();
    invalidate_shared_tile_cache_for_table(&table_path);

    let t0_fresh = load_shared_column_tile(
        &table_path,
        0,
        &header,
        0,
        &header.cubes[0],
        0,
        4,
        0,
        CasacoreDataType::TpFloat,
        0,
        &mut session,
    )
    .unwrap();
    assert_eq!(decode_f32_scalar(&t0_fresh, SHARED_TILE_BIG_ENDIAN), 111.0);
}

#[test]
fn failed_shared_tile_read_resets_session_file_position_for_streamed_reads() {
    let dir = tempdir().unwrap();
    let table_path = dir.path().join("file_pos_recovery");
    std::fs::create_dir_all(&table_path).unwrap();
    let mut bytes = Vec::new();
    for v in [10.0f32, 20.0, 30.0] {
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    std::fs::write(tsm_data_path(&table_path, 0, 0), &bytes).unwrap();
    let header = TiledStManHeader {
        big_endian: false,
        seq_nr: 0,
        nrrow: 3,
        col_data_types: vec![CasacoreDataType::TpFloat],
        hypercolumn_name: "DATA".to_string(),
        max_cache_size: 0,
        nrdim: 2,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: 12,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![1, 3],
            tile_shape: vec![1, 1],
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    let mut session = TileReadSession::new();
    let mut buf = Vec::new();
    load_streamed_column_tile(
        &table_path,
        0,
        &header,
        &header.cubes[0],
        4,
        0,
        CasacoreDataType::TpFloat,
        0,
        1,
        &mut session,
        &mut buf,
    )
    .unwrap();
    assert_eq!(decode_f32_scalar(&buf, SHARED_TILE_BIG_ENDIAN), 10.0);

    // Failed shared read seeks OS cursor to 12 and hits EOF; must invalidate file_position.
    assert!(
        load_shared_column_tile(
            &table_path,
            0,
            &header,
            0,
            &header.cubes[0],
            0,
            4,
            0,
            CasacoreDataType::TpFloat,
            3,
            &mut session,
        )
        .is_err()
    );

    // Next streamed read at offset 4 must seek back and return 20.0.
    load_streamed_column_tile(
        &table_path,
        0,
        &header,
        &header.cubes[0],
        4,
        0,
        CasacoreDataType::TpFloat,
        1,
        1,
        &mut session,
        &mut buf,
    )
    .unwrap();
    assert_eq!(decode_f32_scalar(&buf, SHARED_TILE_BIG_ENDIAN), 20.0);
}

#[test]
fn tile_bytes_and_read_ahead_span_validate_inputs_without_panicking() {
    assert!(matches!(
        checked_tile_layout(&[CasacoreDataType::TpString], &[2, 2]),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        reconstruct_cube_column(
            &[0u8; 64],
            0,
            &[4, 4],
            &[0, 4],
            0,
            16,
            CasacoreDataType::TpFloat,
            4
        ),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        reconstruct_cube_column(
            &[0u8; 4],
            0,
            &[1_000_000, 1000],
            &[1000, 1000],
            0,
            4_000_000,
            CasacoreDataType::TpFloat,
            4
        ),
        Err(StorageError::FormatMismatch(_))
    ));
    assert!(matches!(
        decode_array_value(&[0u8; 2], &[4], CasacoreDataType::TpFloat, false),
        Err(StorageError::FormatMismatch(_))
    ));
    assert_eq!(
        read_ahead_span(usize::MAX, 16, 16),
        Some(STREAMING_TILED_READ_AHEAD_BYTES)
    );
    assert_eq!(read_ahead_span(0, 16, 16), None);
}

#[test]
fn analytic_be_le_lru_batch_flush_and_non_contiguous_ndarray_round_trip() {
    let dir = tempdir().unwrap();

    // Big-endian Complex64 + LRU batch flush (in-place swap, zero duplicate buffer) + strided skip.
    let be_path = dir.path().join("be_c64_lru");
    let cube_shape = [5usize, 7, 3];
    let tile_shape = [3usize, 4, 2];
    let layout = TiledArrayStorageLayout::new(
        &cube_shape,
        &tile_shape,
        PrimitiveType::Complex64,
        true,
        0,
        "VIS",
        3 * 4 * 2 * 16 * 2, // 2-slot LRU -> exercises batch flush & batch load
    )
    .unwrap();
    let mut st = TiledArrayStorage::create_planned_table(&be_path, &layout).unwrap();
    let c_vals: Vec<Complex64> = (0..(5 * 7 * 3))
        .map(|i| Complex64::new(i as f64 * 0.5, -(i as f64) * 0.125))
        .collect();
    let c_arr = ArrayD::from_shape_vec(IxDyn(&cube_shape), c_vals).unwrap();
    // Exercise put_slice_ndarray C-order fast path and non-contiguous fallback.
    st.put_slice(&c_arr, &[0, 0, 0]).unwrap();
    let strided_sub = c_arr
        .slice(s![0..4;2, 0..6;2, 0..3;2])
        .to_owned()
        .into_dyn();
    let mut non_contig = c_arr.clone();
    non_contig.swap_axes(0, 2); // non-standard, non-Fortran strides
    let non_contig_shape = non_contig.shape().to_vec();
    let nc_path = dir.path().join("non_contig_c64");
    let nc_layout = TiledArrayStorageLayout::new(
        &non_contig_shape,
        &[2, 4, 3],
        PrimitiveType::Complex64,
        true,
        0,
        "NC",
        1024 * 1024,
    )
    .unwrap();
    let mut nc_st = TiledArrayStorage::create_planned_table(&nc_path, &nc_layout).unwrap();
    nc_st.put_slice(&non_contig, &[0, 0, 0]).unwrap();
    assert_eq!(nc_st.get_all::<Complex64>().unwrap(), non_contig);
    st.flush().unwrap();

    let mut reopened =
        TiledArrayStorage::open_with_cache::<Complex64>(&be_path, 0, 3 * 4 * 2 * 16 * 2).unwrap();
    assert_eq!(reopened.get_all::<Complex64>().unwrap(), c_arr);
    let strided = reopened
        .get_strided_slice::<Complex64>(&[0, 0, 0], &[2, 3, 2], &[2, 2, 2])
        .unwrap();
    assert_eq!(strided, strided_sub);

    // Verify Flat BufWriter flush failure does not falsely mark tile_on_disk = true.
    let fail_path = dir.path().join("flat_fail_on_disk");
    let fail_layout = TiledArrayStorageLayout::new(
        &[2, 2, 1],
        &[2, 2, 1],
        PrimitiveType::Float32,
        cfg!(target_endian = "big"),
        0,
        "V",
        64,
    )
    .unwrap();
    let mut fail_st = TiledArrayStorage::create_planned_table(&fail_path, &fail_layout).unwrap();
    fail_st
        .put_slice_fortran(&[1.0f32, 2.0, 3.0, 4.0], &[0, 0, 0], &[2, 2, 1])
        .unwrap();
    assert!(
        fail_st
            .inner
            .flush_with_flat_file(|path| File::open(path))
            .is_err()
    );
    assert!(
        fail_st.inner.tile_on_disk.iter().all(|&on| !on),
        "failed BufWriter::flush must not mark tile_on_disk true"
    );
    fail_st.flush().unwrap();
    assert!(fail_st.inner.tile_on_disk.iter().all(|&on| on));

    // Verify array_memory_order_values single-allocation C-order conversion matches Fortran order.
    let c2 = ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![1i32, 2, 3, 4, 5, 6]).unwrap();
    assert_eq!(
        array_memory_order_values(&c2).as_ref(),
        &[1i32, 4, 2, 5, 3, 6]
    );
}
