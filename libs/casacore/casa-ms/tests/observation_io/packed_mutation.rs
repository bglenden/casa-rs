// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs;
use std::path::Path;
use std::sync::Arc;

use casa_core::ArrayValue;
use casa_ms::observation_io::Msv2PackedPatch;
use casa_ms::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession,
};
use casa_tables::{ColumnSchema, DataManagerKind};
use num_complex::Complex32;
use tempfile::tempdir;

use super::layouts::{cell_shape, many_rows, relayout};

fn add_tiled_scratch_columns(path: &Path, columns: &[&str]) {
    let mut ms = MeasurementSet::open(path).expect("open MS");
    for &name in columns {
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable(name, casa_core::PrimitiveType::Complex32, Some(2)),
                None,
            )
            .expect("add scratch schema");
    }
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        vec![0],
        columns
            .iter()
            .map(|&name| MeasurementSetWriteColumnPlan {
                name: name.to_string(),
                bytes_per_row: 512,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: None,
                create_source_column: Some("DATA".to_string()),
            })
            .collect(),
        MeasurementSetWriteResources {
            available_bytes: 512 * columns.len(),
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: 0,
        },
    )
    .expect("create plan");
    drop(MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, plan).expect("install"));
}

#[test]
fn direct_complex32_grid_and_constant_batches_skip_table_dat_and_fall_back_on_ssm() {
    let root = tempdir().expect("tempdir");
    let model_val = Complex32::new(1.0, -0.25);
    verify_direct_tiled_batches(root.path(), model_val);
    verify_ssm_fallback(root.path(), model_val);
}

fn verify_direct_tiled_batches(root: &Path, model_val: Complex32) {
    let tiled_path = many_rows(root, "tiled", 8, 4.0);
    add_tiled_scratch_columns(&tiled_path, &["CORRECTED_DATA", "MODEL_DATA"]);

    let cell = cell_shape(&tiled_path, "DATA");
    let rows = {
        let ms = MeasurementSet::open(&tiled_path).expect("open tiled");
        let packed = Msv2PackedPatch::open(&tiled_path, ms.row_count(), None).expect("packed");
        let tile_shape = packed
            .column_tile_shape("DATA")
            .expect("tile shape query")
            .expect("DATA is tiled");
        let tile_bytes = packed
            .column_tile_bytes("DATA")
            .expect("tile bytes query")
            .expect("DATA tile bytes");
        assert_eq!(&tile_shape[..2], &cell);
        assert!(tile_bytes > 0);
        drop(packed);
        ms.row_count()
    };

    let samples = cell[0] * cell[1];
    let selected: Vec<usize> = (0..rows).collect();
    let per_row_bytes = samples * size_of::<Complex32>();
    let batch_limit = 300;
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        selected.clone(),
        ["DATA", "CORRECTED_DATA", "MODEL_DATA"]
            .into_iter()
            .map(|name| MeasurementSetWriteColumnPlan {
                name: name.to_string(),
                bytes_per_row: per_row_bytes,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            })
            .collect(),
        MeasurementSetWriteResources {
            available_bytes: batch_limit * per_row_bytes * 3,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: 0,
        },
    )
    .expect("mutation plan");
    assert!(plan.batch_rows() < rows, "expected multiple batches");

    let table_dat_path = tiled_path.join("table.dat");
    let before_table_dat = fs::read(&table_dat_path).expect("read table.dat before");

    let mut ms = MeasurementSet::open(&tiled_path).expect("open for mutation");
    let mut session =
        MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, plan).expect("start");
    loop {
        let batch_rows = session.next_mutation_rows().expect("next rows").to_vec();
        if batch_rows.is_empty() {
            break;
        }
        let mut grid = Vec::with_capacity(batch_rows.len() * samples);
        for &row in &batch_rows {
            for ch in 0..cell[1] {
                for corr in 0..cell[0] {
                    grid.push(Complex32::new(
                        row as f32 + ch as f32 * 0.125,
                        corr as f32 * -0.5,
                    ));
                }
            }
        }
        let shared = Arc::new(grid);
        let batch = MeasurementSetMutationBatch {
            row_indices: batch_rows.clone(),
            columns: vec![
                MeasurementSetMutationColumnBatch {
                    name: "DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: cell,
                        values: Arc::clone(&shared),
                    },
                },
                MeasurementSetMutationColumnBatch {
                    name: "CORRECTED_DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: cell,
                        values: shared,
                    },
                },
                MeasurementSetMutationColumnBatch {
                    name: "MODEL_DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Constant {
                        cell_shape: cell,
                        value: model_val,
                        row_count: batch_rows.len(),
                    },
                },
            ],
        };
        session
            .write_mutation_batch(&mut ms, batch)
            .expect("write tiled batch");
    }
    let telemetry = session.finish_mutation().expect("finish mutation");
    drop(ms);

    let after_table_dat = fs::read(&table_dat_path).expect("read table.dat after");
    assert_eq!(
        after_table_dat, before_table_dat,
        "direct tiled Complex32 writes must not rewrite table.dat"
    );
    assert_eq!(telemetry.rows_written, rows);
    assert_eq!(telemetry.bytes_written, rows * per_row_bytes * 3);

    let reopened = MeasurementSet::open(&tiled_path).expect("reopen tiled");
    for row in [0, 1, rows / 2, rows - 1] {
        for col in ["DATA", "CORRECTED_DATA", "MODEL_DATA"] {
            let value = reopened
                .main_table()
                .column_accessor(col)
                .expect("acc")
                .array_cells_owned_uncached(&[row])
                .expect("read")[0]
                .clone()
                .expect("cell");
            let ArrayValue::Complex32(arr) = value else {
                panic!("expected Complex32");
            };
            for ch in 0..cell[1] {
                for corr in 0..cell[0] {
                    let expected = if col == "MODEL_DATA" {
                        model_val
                    } else {
                        Complex32::new(row as f32 + ch as f32 * 0.125, corr as f32 * -0.5)
                    };
                    assert_eq!(arr[[corr, ch]], expected, "tiled col={col} row={row}");
                }
            }
        }
    }
}

fn verify_ssm_fallback(root: &Path, model_val: Complex32) {
    // StandardStMan MS falls back cleanly on Complex32Grid and Complex32Constant.
    let ssm_path = many_rows(root, "ssm", 4, 2.0);
    relayout(
        &ssm_path,
        &["CORRECTED_DATA", "MODEL_DATA"],
        DataManagerKind::StandardStMan,
    );
    let mut ssm_ms = MeasurementSet::open(&ssm_path).expect("open ssm");
    let ssm_rows = ssm_ms.row_count();
    let ssm_cell = cell_shape(&ssm_path, "DATA");
    let ssm_samples = ssm_cell[0] * ssm_cell[1];
    let ssm_plan = MeasurementSetWritePlan::selected_row_mutation(
        (0..ssm_rows).collect(),
        ["DATA", "CORRECTED_DATA", "MODEL_DATA"]
            .into_iter()
            .map(|name| MeasurementSetWriteColumnPlan {
                name: name.to_string(),
                bytes_per_row: ssm_samples * size_of::<Complex32>(),
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            })
            .collect(),
        MeasurementSetWriteResources {
            available_bytes: 16 * 1024 * 1024,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: 0,
        },
    )
    .expect("ssm plan");
    let mut ssm_session =
        MeasurementSetWriteSession::start_selected_row_mutation(&mut ssm_ms, ssm_plan)
            .expect("ssm start");
    let batch_rows = ssm_session.next_mutation_rows().expect("ssm rows").to_vec();
    let grid: Vec<Complex32> = batch_rows
        .iter()
        .flat_map(|&row| (0..ssm_samples).map(move |i| Complex32::new(row as f32, i as f32)))
        .collect();
    let shared = Arc::new(grid);
    ssm_session
        .write_mutation_batch(
            &mut ssm_ms,
            MeasurementSetMutationBatch {
                row_indices: batch_rows.clone(),
                columns: vec![
                    MeasurementSetMutationColumnBatch {
                        name: "DATA".to_string(),
                        values: MeasurementSetMutationColumnValues::Complex32Grid {
                            cell_shape: ssm_cell,
                            values: Arc::clone(&shared),
                        },
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "CORRECTED_DATA".to_string(),
                        values: MeasurementSetMutationColumnValues::Complex32Grid {
                            cell_shape: ssm_cell,
                            values: shared,
                        },
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "MODEL_DATA".to_string(),
                        values: MeasurementSetMutationColumnValues::Complex32Constant {
                            cell_shape: ssm_cell,
                            value: model_val,
                            row_count: batch_rows.len(),
                        },
                    },
                ],
            },
        )
        .expect("write ssm fallback batch");
    ssm_session.finish_mutation().expect("ssm finish");
    drop(ssm_ms);

    let reopened_ssm = MeasurementSet::open(&ssm_path).expect("reopen ssm");
    for row in [0, ssm_rows - 1] {
        for col in ["DATA", "CORRECTED_DATA", "MODEL_DATA"] {
            let value = reopened_ssm
                .main_table()
                .column_accessor(col)
                .expect("acc")
                .array_cells_owned_uncached(&[row])
                .expect("read")[0]
                .clone()
                .expect("cell");
            let ArrayValue::Complex32(arr) = value else {
                panic!("expected Complex32");
            };
            for ch in 0..ssm_cell[1] {
                for corr in 0..ssm_cell[0] {
                    let idx = ch * ssm_cell[0] + corr;
                    let expected = if col == "MODEL_DATA" {
                        model_val
                    } else {
                        Complex32::new(row as f32, idx as f32)
                    };
                    assert_eq!(arr[[corr, ch]], expected, "ssm col={col} row={row}");
                }
            }
        }
    }
}
