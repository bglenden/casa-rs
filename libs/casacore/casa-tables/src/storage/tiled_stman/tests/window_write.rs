// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeSet;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::symlink;

use casa_core::{Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use ndarray::{Array3, ArrayD, IxDyn, ShapeBuilder};

use super::*;
use crate::table::EndianFormat;
use crate::{ColumnBinding, TiledComplex32Fill, TiledComplex32WindowPatch};

fn complex_cell(corrs: usize, chans: usize, seed: f32) -> Value {
    let mut data = Vec::with_capacity(corrs * chans);
    for ch in 0..chans {
        for corr in 0..corrs {
            data.push(Complex32::new(
                seed + ch as f32 * 0.1 + corr as f32,
                -(seed + ch as f32 * 0.05 + corr as f32),
            ));
        }
    }
    Value::Array(ArrayValue::Complex32(
        ArrayD::from_shape_vec(IxDyn(&[corrs, chans]).f(), data).expect("complex cell"),
    ))
}

fn create_complex_tiled_table(
    dir: &Path,
    dm: DataManagerKind,
    endian: EndianFormat,
    shapes: &[(usize, usize)],
    tile_shape: Vec<usize>,
) -> Table {
    let col_schema = |name: &str| {
        if dm == DataManagerKind::TiledColumnStMan {
            let (corrs, chans) = shapes[0];
            ColumnSchema::array_fixed(name, PrimitiveType::Complex32, vec![corrs, chans])
        } else {
            ColumnSchema::array_variable(name, PrimitiveType::Complex32, Some(2))
        }
    };
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        col_schema("DATA"),
        col_schema("MODEL_DATA"),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for (row_idx, &(corrs, chans)) in shapes.iter().enumerate() {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(row_idx as i32))),
                RecordField::new("DATA", complex_cell(corrs, chans, (row_idx + 1) as f32)),
                RecordField::new("MODEL_DATA", complex_cell(corrs, chans, 0.0)),
            ]))
            .expect("add row");
    }
    let mut bindings = HashMap::new();
    bindings.insert(
        "DATA".to_string(),
        ColumnBinding {
            data_manager: dm,
            tile_shape: Some(tile_shape),
        },
    );
    bindings.insert(
        "id".to_string(),
        ColumnBinding {
            data_manager: DataManagerKind::StandardStMan,
            tile_shape: None,
        },
    );
    bindings.insert(
        "MODEL_DATA".to_string(),
        ColumnBinding {
            data_manager: dm,
            tile_shape: None,
        },
    );
    table
        .save_with_bindings(
            TableOptions::new(dir)
                .with_data_manager(dm)
                .with_endian_format(endian),
            &bindings,
        )
        .expect("save source table");
    Table::open(TableOptions::new(dir)).expect("reopen source table")
}

fn create_data_only_tiled_table(
    dir: &Path,
    dm: DataManagerKind,
    endian: EndianFormat,
    shapes: &[(usize, usize)],
    tile_shape: Vec<usize>,
) -> Table {
    let data_schema = if dm == DataManagerKind::TiledColumnStMan {
        let (corrs, chans) = shapes[0];
        ColumnSchema::array_fixed("DATA", PrimitiveType::Complex32, vec![corrs, chans])
    } else {
        ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2))
    };
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        data_schema,
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for (row_idx, &(corrs, chans)) in shapes.iter().enumerate() {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(row_idx as i32))),
                RecordField::new("DATA", complex_cell(corrs, chans, (row_idx + 1) as f32)),
            ]))
            .expect("add row");
    }
    let mut bindings = HashMap::new();
    bindings.insert(
        "id".to_string(),
        ColumnBinding {
            data_manager: DataManagerKind::StandardStMan,
            tile_shape: None,
        },
    );
    bindings.insert(
        "DATA".to_string(),
        ColumnBinding {
            data_manager: dm,
            tile_shape: Some(tile_shape),
        },
    );
    table
        .save_with_bindings(
            TableOptions::new(dir)
                .with_data_manager(dm)
                .with_endian_format(endian),
            &bindings,
        )
        .expect("save data-only table");
    let mut reopened = Table::open(TableOptions::new(dir)).expect("open table");
    reopened
        .add_column(
            ColumnSchema::array_variable("MODEL_DATA", PrimitiveType::Complex32, Some(2)),
            None,
        )
        .expect("add schema column");
    reopened
}

fn read_complex_cell(table: &Table, column: &str, row: usize) -> ArrayD<Complex32> {
    let accessor = table.column_accessor(column).expect("column accessor");
    let value = accessor
        .array_cells_owned_uncached(&[row])
        .expect("uncached cell read")
        .into_iter()
        .next()
        .flatten()
        .expect("defined cell");
    let ArrayValue::Complex32(array) = value else {
        panic!("expected Complex32 array");
    };
    array
}

#[test]
fn clone_complex32_filled_uniform_covers_shape_column_endianness_and_edge_padding() {
    for (dm, shapes, tile) in [
        (
            DataManagerKind::TiledShapeStMan,
            vec![(2, 11); 7],
            vec![2, 4, 3],
        ),
        (
            DataManagerKind::TiledColumnStMan,
            vec![(2, 11); 7],
            vec![1, 4, 3],
        ),
    ] {
        for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let root = tempdir().expect("tempdir");
            let path = root.path().join("uniform.ms");
            let mut table = create_data_only_tiled_table(&path, dm, endian, &shapes, tile.clone());
            let pattern = [Complex32::new(1.0, 0.0), Complex32::new(0.0, 0.0)];
            table
                .prepare_patch()
                .expect("row-stable patch")
                .add_tiled_column_clone_complex32_filled(
                    "DATA",
                    "MODEL_DATA",
                    "TiledMODEL_DATA",
                    TiledComplex32Fill::UniformCorrelations(&pattern),
                )
                .expect("seeded clone");

            let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
            for (row, &(corrs, chans)) in shapes.iter().enumerate() {
                let actual = read_complex_cell(&reopened, "MODEL_DATA", row);
                assert_eq!(actual.shape(), &[corrs, chans]);
                for ch in 0..chans {
                    for corr in 0..corrs {
                        assert_eq!(
                            actual[[corr, ch]],
                            pattern[corr],
                            "row {row} corr {corr} ch {ch}"
                        );
                    }
                }
            }
            // Verify zeroed edge padding in the cloned TSM0 file.
            let target_dm = reopened
                .data_manager_info()
                .iter()
                .find(|info| info.columns == ["MODEL_DATA"])
                .expect("MODEL_DATA manager");
            let tsm_bytes = fs::read(path.join(format!("table.f{}_TSM0", target_dm.seq_nr)))
                .expect("read cloned TSM0");
            let (_, header) = read_tiled_header(&path.join(format!("table.f{}", target_dm.seq_nr)))
                .expect("read cloned header");
            let cube = header
                .cubes
                .iter()
                .find(|c| c.file_seq_nr >= 0)
                .expect("active cube");
            assert_eq!(
                tsm_bytes.len() as i64,
                header.files[0].as_ref().expect("file 0").length
            );
            // Last channel tile of row_tile 0 has actual_chans=3 out of t_chan=4; verify padded channel bytes are zero.
            let t_corr = tile[0];
            let t_chan = tile[1];
            let bucket_bytes = t_corr * t_chan * tile[2] * 8;
            let corr_tiles = 2usize.div_ceil(t_corr);
            let chan_tiles = 11usize.div_ceil(t_chan);
            let last_ch_tile_idx = (chan_tiles - 1) * corr_tiles;
            let off = cube.file_offset as usize + last_ch_tile_idx * bucket_bytes;
            let padded_ch_start = off + (3 * t_corr) * 8;
            assert!(
                tsm_bytes[padded_ch_start..padded_ch_start + t_corr * 8]
                    .iter()
                    .all(|&b| b == 0),
                "trailing padded channel pixel in edge tile must be zero"
            );
        }
    }
}

#[test]
fn clone_complex32_filled_per_row_mixed_cubes_and_split_corrs() {
    let root = tempdir().expect("tempdir");
    let path = root.path().join("mixed.ms");
    // Interleaved 2-corr and 4-corr rows force multi-cube TiledShapeStMan with mixed corr counts.
    let shapes = vec![(2, 5), (4, 7), (2, 5), (4, 7), (2, 5)];
    let mut table = create_data_only_tiled_table(
        &path,
        DataManagerKind::TiledShapeStMan,
        EndianFormat::LittleEndian,
        &shapes,
        vec![1, 3, 2],
    );
    let patterns = vec![
        vec![Complex32::new(1.0, 0.0), Complex32::new(1.0, 0.0)],
        vec![
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 0.0),
            Complex32::new(0.0, 0.0),
            Complex32::new(1.0, 0.0),
        ],
    ];
    let row_patterns = vec![0, 1, 0, 1, 0];
    table
        .prepare_patch()
        .expect("row-stable patch")
        .add_tiled_column_clone_complex32_filled(
            "DATA",
            "MODEL_DATA",
            "TiledMODEL_DATA",
            TiledComplex32Fill::PerRowCorrelations {
                patterns: &patterns,
                row_patterns: &row_patterns,
            },
        )
        .expect("mixed seeded clone");

    let reopened = Table::open(TableOptions::new(&path)).expect("reopen mixed");
    for (row, &(corrs, chans)) in shapes.iter().enumerate() {
        let cell = read_complex_cell(&reopened, "MODEL_DATA", row);
        assert_eq!(cell.shape(), &[corrs, chans]);
        let pat = &patterns[row_patterns[row] as usize];
        for ch in 0..chans {
            for corr in 0..corrs {
                assert_eq!(cell[[corr, ch]], pat[corr], "row {row} corr {corr} ch {ch}");
            }
        }
    }
}

#[test]
fn clone_complex32_filled_cleans_up_files_on_error() {
    let root = tempdir().expect("tempdir");
    let path = root.path().join("cleanup.ms");
    let mut table = create_data_only_tiled_table(
        &path,
        DataManagerKind::TiledShapeStMan,
        EndianFormat::LittleEndian,
        &[(2, 6); 4],
        vec![2, 3, 2],
    );
    let before_entries: BTreeSet<String> = fs::read_dir(&path)
        .expect("read_dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let table_dat_before = fs::read(path.join("table.dat")).expect("read table.dat");

    let bad_pattern = [Complex32::new(1.0, 0.0); 3];
    let err = table
        .prepare_patch()
        .and_then(|mut patch| {
            patch.add_tiled_column_clone_complex32_filled(
                "DATA",
                "MODEL_DATA",
                "TiledMODEL_DATA",
                TiledComplex32Fill::UniformCorrelations(&bad_pattern),
            )
        })
        .expect_err("wrong correlation length must fail");
    assert!(err.to_string().contains("correlations"), "{err}");

    let after_entries: BTreeSet<String> = fs::read_dir(&path)
        .expect("read_dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert_eq!(
        after_entries, before_entries,
        "orphan files left on failure"
    );
    assert_eq!(
        fs::read(path.join("table.dat")).expect("table.dat after"),
        table_dat_before
    );
}

#[test]
fn window_patch_preserves_untouched_channel_tiles_and_handles_permutations_and_endianness() {
    for (dm, tile) in [
        (DataManagerKind::TiledShapeStMan, vec![2, 8, 2]),
        (DataManagerKind::TiledColumnStMan, vec![1, 8, 2]),
    ] {
        for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let root = tempdir().expect("tempdir");
            let path = root.path().join("window.ms");
            let mut table =
                create_complex_tiled_table(&path, dm, endian, &[(2, 64); 6], tile.clone());
            let data_dm = table
                .data_manager_info()
                .iter()
                .find(|info| info.columns == ["DATA"])
                .expect("DATA dm")
                .seq_nr;
            let tsm_path = path.join(format!("table.f{data_dm}_TSM0"));
            let before_tsm = fs::read(&tsm_path).expect("read TSM0 before");

            // Tile size in DATA: [t_corr, 8, 2]. Full 8-channel window [16..24] touches chan_tile=2 only.
            let chan_tiles = 8usize;
            let bucket_bytes = tile.iter().product::<usize>() * 8;
            let corr_tiles = if dm == DataManagerKind::TiledShapeStMan {
                1usize
            } else {
                2usize
            };

            // Warm array cache on `DATA` first (without materializing all rows) so cache invalidation is exercised too.
            let cached = match table
                .column_accessor("DATA")
                .expect("accessor")
                .array_cell(0)
                .expect("cached cell read")
            {
                ArrayValue::Complex32(array) => array,
                _ => panic!("expected Complex32 array"),
            };
            assert_eq!(cached[[0, 0]], Complex32::new(1.0, -1.0));

            let replacement = Array3::from_shape_fn((4, 8, 2), |(s, c, p)| {
                Complex32::new(500.0 + s as f32 * 10.0 + c as f32, p as f32 + 1.0)
            });
            // Exercise non-contiguous strided view by slicing rows with reversed correlation permutation [1, 0].
            let strided_backing = Array3::from_shape_fn((4, 16, 2), |(s, c, p)| {
                if c % 2 == 0 {
                    replacement[[s, c / 2, p]]
                } else {
                    Complex32::new(-999.0, -999.0)
                }
            });
            let strided_view = strided_backing.slice(ndarray::s![.., ..;2, ..]);
            let present = vec![(0, 0), (1, 1), (2, 4), (3, 5)];
            let patch = TiledComplex32WindowPatch {
                present: &present,
                first_channel: 16,
                cell_channels: 64,
                cell_correlations: 2,
                products: &[1, 0],
                values: strided_view,
                written: None,
            };
            let applied = table
                .prepare_patch()
                .expect("row-stable patch")
                .patch_tiled_complex32_window("DATA", &patch)
                .expect("direct window patch");
            assert!(applied);

            // Cache must observe patched values immediately.
            let after_cached = match table
                .column_accessor("DATA")
                .expect("accessor")
                .array_cell(0)
                .expect("cached cell read after patch")
            {
                ArrayValue::Complex32(array) => array,
                _ => panic!("expected Complex32 array"),
            };
            assert_eq!(after_cached[[1, 16]], replacement[[0, 0, 0]]);
            assert_eq!(after_cached[[0, 16]], replacement[[0, 0, 1]]);
            assert_eq!(after_cached[[0, 0]], Complex32::new(1.0, -1.0));

            let after_tsm = fs::read(&tsm_path).expect("read TSM0 after");
            // Check untouched channel tiles (chan_tile != 2) stayed byte-for-byte identical.
            for row_tile in 0..3 {
                for ch_tile in 0..chan_tiles {
                    if ch_tile == 2 && (row_tile == 0 || row_tile == 2) {
                        continue;
                    }
                    for c_tile in 0..corr_tiles {
                        let linear = (row_tile * chan_tiles + ch_tile) * corr_tiles + c_tile;
                        let start = linear * bucket_bytes;
                        assert_eq!(
                            &after_tsm[start..start + bucket_bytes],
                            &before_tsm[start..start + bucket_bytes],
                            "untouched tile row={row_tile} ch={ch_tile} corr={c_tile} mutated"
                        );
                    }
                }
            }

            let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
            for (sample, row) in [(0, 0), (1, 1), (2, 4), (3, 5)] {
                let cell = read_complex_cell(&reopened, "DATA", row);
                for ch in 0..8 {
                    assert_eq!(cell[[1, 16 + ch]], replacement[[sample, ch, 0]]);
                    assert_eq!(cell[[0, 16 + ch]], replacement[[sample, ch, 1]]);
                }
                assert_eq!(
                    cell[[0, 15]],
                    Complex32::new((row + 1) as f32 + 1.5, -((row + 1) as f32 + 0.75))
                );
            }
        }
    }
}

#[test]
fn failed_window_patch_reloads_rows_written_before_the_error() {
    let root = tempdir().unwrap();
    let path = root.path().join("window.ms");
    let mut table = create_complex_tiled_table(
        &path,
        DataManagerKind::TiledShapeStMan,
        EndianFormat::LittleEndian,
        &[(2, 4); 3],
        vec![2, 4, 1],
    );
    let cached = |table: &Table| {
        let column = table.column_accessor("DATA").unwrap();
        let ArrayValue::Complex32(cell) = column.array_cell(0).unwrap() else {
            panic!("expected complex DATA");
        };
        cell[[0, 0]]
    };
    assert_eq!(cached(&table), Complex32::new(1.0, -1.0));

    // Separate runs for rows 0 and 2. Omit the last tile so the second
    // read-modify-write fails after the first has changed the file.
    let manager = table
        .data_manager_info()
        .iter()
        .find(|info| info.columns == ["DATA"])
        .unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(path.join(format!("table.f{}_TSM0", manager.seq_nr)))
        .unwrap()
        .set_len(2 * 2 * 4 * 8)
        .unwrap();
    let replacement = Complex32::new(91.0, -23.0);
    let values = Array3::from_elem((2, 1, 1), replacement);
    let patch = TiledComplex32WindowPatch {
        present: &[(0, 0), (1, 2)],
        first_channel: 0,
        cell_channels: 4,
        cell_correlations: 2,
        products: &[0],
        values: values.view(),
        written: None,
    };
    table
        .prepare_patch()
        .unwrap()
        .patch_tiled_complex32_window("DATA", &patch)
        .unwrap_err();

    assert_eq!(read_complex_cell(&table, "DATA", 0)[[0, 0]], replacement);
    assert_eq!(cached(&table), replacement);
}

#[test]
fn window_patch_respects_written_mask_fallbacks_and_linked_descriptor() {
    let root = tempdir().expect("tempdir");
    let path = root.path().join("mask_and_fallback.ms");
    let mut table = create_complex_tiled_table(
        &path,
        DataManagerKind::TiledShapeStMan,
        EndianFormat::LittleEndian,
        &[(2, 16); 4],
        vec![2, 4, 2],
    );
    let data_before = (0..4)
        .map(|row| read_complex_cell(&table, "DATA", row))
        .collect::<Vec<_>>();

    let values = Array3::from_elem((2, 6, 2), Complex32::new(77.0, -33.0));
    let mut written = Array3::from_elem((2, 6, 2), false);
    written[[0, 1, 0]] = true;
    written[[1, 5, 1]] = true;
    let patch = TiledComplex32WindowPatch {
        present: &[(0, 0), (1, 2)],
        first_channel: 3,
        cell_channels: 16,
        cell_correlations: 2,
        products: &[0, 1],
        values: values.view(),
        written: Some(written.view()),
    };
    assert!(
        table
            .prepare_patch()
            .expect("row-stable patch")
            .patch_tiled_complex32_window("DATA", &patch)
            .expect("masked patch")
    );
    let row0 = read_complex_cell(&table, "DATA", 0);
    let row2 = read_complex_cell(&table, "DATA", 2);
    assert_eq!(row0[[0, 4]], Complex32::new(77.0, -33.0));
    assert_eq!(row0[[1, 4]], data_before[0][[1, 4]]);
    assert_eq!(row2[[1, 8]], Complex32::new(77.0, -33.0));
    assert_eq!(row2[[0, 8]], data_before[2][[0, 8]]);

    // Fallback when pending_array_cells exist on column.
    {
        let mut writer = table
            .row_accessor_mut()
            .prepare(&["DATA"])
            .expect("prepare");
        writer.seek(1).expect("seek");
        writer
            .set_value_at(0, complex_cell(2, 16, 99.0))
            .expect("pending edit");
        writer.flush().expect("flush");
    }
    assert!(
        !table
            .prepare_patch()
            .expect("row-stable patch")
            .patch_tiled_complex32_window("DATA", &patch)
            .expect("pending fallback")
    );

    // Fallback when full rows have already been materialized in memory.
    let mut loaded_table = Table::open(TableOptions::new(&path)).expect("reopen for loaded_rows");
    let _ = loaded_table.rows().expect("load rows");
    assert!(
        !loaded_table
            .prepare_patch()
            .expect("row-stable patch")
            .patch_tiled_complex32_window("DATA", &patch)
            .expect("loaded_rows fallback")
    );

    // Refuses hard-linked / symlinked table.dat before mutating TSM files.
    for hard_link in [false, true] {
        let dir = tempdir().expect("link dir");
        let link_ms = dir.path().join("linked.ms");
        let mut linked_table = create_complex_tiled_table(
            &link_ms,
            DataManagerKind::TiledShapeStMan,
            EndianFormat::LittleEndian,
            &[(2, 8); 2],
            vec![2, 4, 2],
        );
        let dm_seq = linked_table
            .data_manager_info()
            .iter()
            .find(|info| info.columns == ["DATA"])
            .expect("DATA dm")
            .seq_nr;
        let tsm_file = link_ms.join(format!("table.f{dm_seq}_TSM0"));
        let before_tsm = fs::read(&tsm_file).expect("read TSM0");
        let descriptor = link_ms.join("table.dat");
        let referent = dir.path().join("target.dat");
        if hard_link {
            fs::hard_link(&descriptor, &referent).expect("hard link");
        } else {
            fs::rename(&descriptor, &referent).expect("rename");
            #[cfg(unix)]
            symlink(&referent, &descriptor).expect("symlink");
        }
        let values = Array3::from_elem((1, 4, 2), Complex32::new(9.0, 9.0));
        let err = linked_table
            .prepare_patch()
            .and_then(|mut patch| {
                patch.patch_tiled_complex32_window(
                    "DATA",
                    &TiledComplex32WindowPatch {
                        present: &[(0, 0)],
                        first_channel: 0,
                        cell_channels: 8,
                        cell_correlations: 2,
                        products: &[0, 1],
                        values: values.view(),
                        written: None,
                    },
                )
            })
            .expect_err("linked descriptor must fail");
        assert!(err.to_string().contains("table.dat"), "{err}");
        assert_eq!(fs::read(&tsm_file).expect("TSM0 untouched"), before_tsm);
    }

    // Fallback Ok(false) on StandardStMan.
    let ssm_dir = tempdir().expect("ssm dir");
    let ssm_ms = ssm_dir.path().join("ssm.table");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "DATA",
        PrimitiveType::Complex32,
        Some(2),
    )])
    .expect("schema");
    let mut ssm = Table::with_schema(schema);
    ssm.add_row(RecordValue::new(vec![RecordField::new(
        "DATA",
        complex_cell(2, 8, 1.0),
    )]))
    .expect("add row");
    ssm.save(TableOptions::new(&ssm_ms).with_data_manager(DataManagerKind::StandardStMan))
        .expect("save ssm");
    let mut ssm = Table::open(TableOptions::new(&ssm_ms)).expect("open ssm");
    let ssm_values = Array3::from_elem((1, 4, 2), Complex32::new(2.0, 2.0));
    assert!(
        !ssm.prepare_patch()
            .expect("row-stable patch")
            .patch_tiled_complex32_window(
                "DATA",
                &TiledComplex32WindowPatch {
                    present: &[(0, 0)],
                    first_channel: 0,
                    cell_channels: 8,
                    cell_correlations: 2,
                    products: &[0, 1],
                    values: ssm_values.view(),
                    written: None,
                },
            )
            .expect("non-tiled fallback")
    );
}

#[test]
fn full_row_and_constant_patches_cover_shape_column_endianness_and_fallbacks() {
    for (dm, shapes, tile) in [
        (
            DataManagerKind::TiledShapeStMan,
            vec![(2, 8); 6],
            vec![2, 4, 3],
        ),
        (
            DataManagerKind::TiledColumnStMan,
            vec![(2, 8); 6],
            vec![1, 4, 3],
        ),
        (
            DataManagerKind::TiledShapeStMan,
            vec![(2, 11); 7],
            vec![1, 4, 3],
        ),
    ] {
        let (corrs, chans) = shapes[0];
        for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let root = tempdir().expect("tempdir");
            let path = root.path().join("full_rows.ms");
            let mut table = create_complex_tiled_table(&path, dm, endian, &shapes, tile.clone());

            let all_rows: Vec<usize> = (0..shapes.len()).collect();
            let all_values: Vec<Complex32> = (0..shapes.len())
                .flat_map(|row| {
                    (0..chans).flat_map(move |ch| {
                        (0..corrs).map(move |corr| {
                            Complex32::new(100.0 + row as f32 + ch as f32 * 0.25, -(corr as f32))
                        })
                    })
                })
                .collect();
            assert!(
                table
                    .prepare_patch()
                    .expect("row-stable patch")
                    .patch_tiled_complex32_rows("DATA", &all_rows, [corrs, chans], &all_values)
                    .expect("full row patch")
            );
            let reopened = Table::open(TableOptions::new(&path)).expect("reopen full patch");
            for (row, _) in shapes.iter().enumerate() {
                let cell = read_complex_cell(&reopened, "DATA", row);
                for ch in 0..chans {
                    for corr in 0..corrs {
                        let expected = all_values[(row * chans + ch) * corrs + corr];
                        assert_eq!(cell[[corr, ch]], expected);
                    }
                }
            }

            let subset = [shapes.len() - 1, 1, 3];
            let sub_values: Vec<Complex32> = (0..subset.len())
                .flat_map(|sample| {
                    (0..chans).flat_map(move |ch| {
                        (0..corrs).map(move |corr| {
                            Complex32::new(-(sample as f32 + 1.0), ch as f32 + corr as f32 * 0.5)
                        })
                    })
                })
                .collect();
            assert!(
                table
                    .prepare_patch()
                    .expect("row-stable patch")
                    .patch_tiled_complex32_rows("DATA", &subset, [corrs, chans], &sub_values)
                    .expect("unsorted sparse row patch")
            );
            let reopened = Table::open(TableOptions::new(&path)).expect("reopen sparse patch");
            for (sample, &row) in subset.iter().enumerate() {
                let cell = read_complex_cell(&reopened, "DATA", row);
                for ch in 0..chans {
                    for corr in 0..corrs {
                        assert_eq!(
                            cell[[corr, ch]],
                            sub_values[(sample * chans + ch) * corrs + corr]
                        );
                    }
                }
            }
            let untouched_cell = read_complex_cell(&reopened, "DATA", 0);
            assert_eq!(untouched_cell[[0, 0]], all_values[0]);

            let constant = Complex32::new(1.25, -0.75);
            assert!(
                table
                    .prepare_patch()
                    .expect("row-stable patch")
                    .patch_tiled_complex32_constant("DATA", &all_rows, [corrs, chans], constant)
                    .expect("constant full patch")
            );
            let reopened = Table::open(TableOptions::new(&path)).expect("reopen constant patch");
            for row in 0..shapes.len() {
                let cell = read_complex_cell(&reopened, "DATA", row);
                assert!(cell.iter().all(|v| *v == constant));
            }
        }
    }

    let root = tempdir().expect("validation tempdir");
    let path = root.path().join("validation.ms");
    let mut table = create_complex_tiled_table(
        &path,
        DataManagerKind::TiledShapeStMan,
        EndianFormat::LittleEndian,
        &[(2, 4); 3],
        vec![2, 4, 2],
    );
    let dup_err = table
        .prepare_patch()
        .and_then(|mut patch| {
            patch.patch_tiled_complex32_constant(
                "DATA",
                &[2, 0, 2],
                [2, 4],
                Complex32::new(1.0, 0.0),
            )
        })
        .expect_err("duplicate row must error");
    assert!(dup_err.to_string().contains("duplicate"), "{dup_err}");

    let len_err = table
        .prepare_patch()
        .and_then(|mut patch| {
            patch.patch_tiled_complex32_rows(
                "DATA",
                &[0, 1],
                [2, 4],
                &[Complex32::new(0.0, 0.0); 3],
            )
        })
        .expect_err("length mismatch must error");
    assert!(
        len_err.to_string().contains("expected 16 samples"),
        "{len_err}"
    );

    // Pending cells force Ok(false) fallback cleanly.
    {
        let mut writer = table
            .row_accessor_mut()
            .prepare(&["DATA"])
            .expect("prepare");
        writer.seek(0).expect("seek");
        writer
            .set_value_at(0, complex_cell(2, 4, 9.0))
            .expect("pending write");
        writer.flush().expect("flush");
    }
    assert!(
        !table
            .prepare_patch()
            .expect("row-stable patch")
            .patch_tiled_complex32_constant("DATA", &[1], [2, 4], Complex32::new(1.0, 0.0))
            .expect("pending cells trigger Ok(false) fallback")
    );
}

fn build_typed_rows_table(
    path: &std::path::Path,
    dm: DataManagerKind,
    (corrs, chans, n_rows): (usize, usize, usize),
    (tile_2d, tile_1d): (&[usize], &[usize]),
    endian: EndianFormat,
) -> Table {
    let col_2d = |name: &str, ty: PrimitiveType| {
        if dm == DataManagerKind::TiledColumnStMan {
            ColumnSchema::array_fixed(name, ty, vec![corrs, chans])
        } else {
            ColumnSchema::array_variable(name, ty, Some(2))
        }
    };
    let col_1d = |name: &str| {
        if dm == DataManagerKind::TiledColumnStMan {
            ColumnSchema::array_fixed(name, PrimitiveType::Float32, vec![corrs])
        } else {
            ColumnSchema::array_variable(name, PrimitiveType::Float32, Some(1))
        }
    };
    let schema = TableSchema::new(vec![
        col_2d("WS", PrimitiveType::Float32),
        col_2d("FLAG", PrimitiveType::Bool),
        col_1d("WEIGHT"),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for row in 0..n_rows {
        let ws: Vec<f32> = (0..corrs * chans).map(|i| (row * 100 + i) as f32).collect();
        let fl: Vec<bool> = (0..corrs * chans).map(|i| (row + i) % 3 == 0).collect();
        let wt: Vec<f32> = (0..corrs).map(|c| 1.0 + row as f32 + c as f32).collect();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "WS",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[corrs, chans]).f(), ws).unwrap(),
                    )),
                ),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[corrs, chans]).f(), fl).unwrap(),
                    )),
                ),
                RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[corrs]).f(), wt).unwrap(),
                    )),
                ),
            ]))
            .expect("add row");
    }
    let mut bindings = std::collections::HashMap::new();
    for (name, tile) in [("WS", tile_2d), ("FLAG", tile_2d), ("WEIGHT", tile_1d)] {
        bindings.insert(
            name.to_string(),
            ColumnBinding {
                data_manager: dm,
                tile_shape: Some(tile.to_vec()),
            },
        );
    }
    table
        .save_with_bindings(
            TableOptions::new(path)
                .with_data_manager(dm)
                .with_endian_format(endian),
            &bindings,
        )
        .expect("save");
    Table::open(TableOptions::new(path)).expect("open")
}

fn verify_typed_full_rows_round_trip(
    dm: DataManagerKind,
    (corrs, chans, n_rows): (usize, usize, usize),
    (tile_2d, tile_1d): (&[usize], &[usize]),
    endian: EndianFormat,
) {
    let root = tempdir().expect("tempdir");
    let path = root.path().join("typed_rows.ms");
    let mut table = build_typed_rows_table(
        &path,
        dm,
        (corrs, chans, n_rows),
        (tile_2d, tile_1d),
        endian,
    );

    let all_rows: Vec<usize> = (0..n_rows).collect();
    let ws_all: Vec<f32> = (0..n_rows)
        .flat_map(|r| {
            (0..chans).flat_map(move |ch| {
                (0..corrs).map(move |c| 500.0 + r as f32 + ch as f32 * 0.5 + c as f32 * 0.1)
            })
        })
        .collect();
    let fl_all: Vec<bool> = (0..n_rows)
        .flat_map(|r| {
            (0..chans).flat_map(move |ch| (0..corrs).map(move |c| (r * 5 + ch * 3 + c) % 2 == 0))
        })
        .collect();
    let wt_all: Vec<f32> = (0..n_rows)
        .flat_map(|r| (0..corrs).map(move |c| 10.0 + r as f32 * 2.0 + c as f32 * 0.25))
        .collect();
    let subset = [n_rows - 1, 2, 0];
    let ws_sub: Vec<f32> = (0..subset.len() * chans * corrs)
        .map(|i| -(i as f32) - 1.0)
        .collect();
    let fl_sub: Vec<bool> = (0..subset.len() * chans * corrs)
        .map(|i| i % 4 == 1)
        .collect();
    let wt_sub: Vec<f32> = (0..subset.len() * corrs)
        .map(|i| 900.0 + i as f32)
        .collect();

    for (rows, ws, fl, wt) in [
        (all_rows.as_slice(), &ws_all, &fl_all, &wt_all),
        (subset.as_slice(), &ws_sub, &fl_sub, &wt_sub),
    ] {
        assert!(
            table
                .prepare_patch()
                .unwrap()
                .patch_tiled_float32_rows("WS", rows, [corrs, chans], ws)
                .unwrap()
        );
        assert!(
            table
                .prepare_patch()
                .unwrap()
                .patch_tiled_bool_rows("FLAG", rows, [corrs, chans], fl)
                .unwrap()
        );
        assert!(
            table
                .prepare_patch()
                .unwrap()
                .patch_tiled_float32_vec1d_rows("WEIGHT", rows, corrs, wt)
                .unwrap()
        );
    }

    let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
    for row in 0..n_rows {
        let sub_pos = subset.iter().position(|&r| r == row);
        let ArrayValue::Float32(ws) = reopened
            .column_accessor("WS")
            .unwrap()
            .array_cell(row)
            .unwrap()
        else {
            panic!("expected Float32 WS");
        };
        let ArrayValue::Bool(fl) = reopened
            .column_accessor("FLAG")
            .unwrap()
            .array_cell(row)
            .unwrap()
        else {
            panic!("expected Bool FLAG");
        };
        let ArrayValue::Float32(wt) = reopened
            .column_accessor("WEIGHT")
            .unwrap()
            .array_cell(row)
            .unwrap()
        else {
            panic!("expected Float32 WEIGHT");
        };
        for ch in 0..chans {
            for c in 0..corrs {
                let (exp_ws, exp_fl) = match sub_pos {
                    Some(s) => (
                        ws_sub[(s * chans + ch) * corrs + c],
                        fl_sub[(s * chans + ch) * corrs + c],
                    ),
                    None => (
                        ws_all[(row * chans + ch) * corrs + c],
                        fl_all[(row * chans + ch) * corrs + c],
                    ),
                };
                assert_eq!(ws[[c, ch]], exp_ws, "WS mismatch row={row} c={c} ch={ch}");
                assert_eq!(fl[[c, ch]], exp_fl, "FLAG mismatch row={row} c={c} ch={ch}");
            }
        }
        for c in 0..corrs {
            let exp_wt = sub_pos.map_or(wt_all[row * corrs + c], |s| wt_sub[s * corrs + c]);
            assert_eq!(wt[[c]], exp_wt, "WEIGHT mismatch row={row} c={c}");
        }
    }
}

#[test]
fn direct_typed_full_rows_and_coalesced_runs_round_trip() {
    for (dm, shape, tiles) in [
        (
            DataManagerKind::TiledColumnStMan,
            (4, 8, 9),
            (&[4, 8, 2][..], &[4, 2][..]),
        ),
        (
            DataManagerKind::TiledShapeStMan,
            (3, 5, 7),
            (&[2, 3, 2][..], &[2, 2][..]),
        ), // 12 px: unaligned TpBool
        (
            DataManagerKind::TiledShapeStMan,
            (2, 4, 10),
            (&[2, 4, 2][..], &[2, 3][..]),
        ), // 16 px: aligned TpBool
    ] {
        for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            verify_typed_full_rows_round_trip(dm, shape, tiles, endian);
        }
    }
}
