// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for the staged applycal row spool.

use std::sync::Arc;

use casa_ms::{
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues,
};
use num_complex::Complex32;

use super::{StagedRows, pack_bool_grid_rows};

#[test]
fn staged_single_ms_spool_round_trips_packed_typed_batches_and_shape_change_fallback() {
    let rows_per_batch = 16usize;
    let mut staged = StagedRows::new(None);
    let mut all_rows = Vec::new();
    for b in 0..3usize {
        let row_indices: Vec<usize> = (b * rows_per_batch..(b + 1) * rows_per_batch).collect();
        all_rows.extend_from_slice(&row_indices);
        let c: Vec<Complex32> = row_indices
            .iter()
            .flat_map(|&r| {
                (0..8).map(move |k| Complex32::new(r as f32 + k as f32 * 0.25, -(k as f32)))
            })
            .collect();
        let f: Vec<bool> = row_indices
            .iter()
            .flat_map(|&r| (0..8).map(move |k| (r + k) % 3 == 0))
            .collect();
        let ws: Vec<f32> = row_indices
            .iter()
            .flat_map(|&r| (0..8).map(move |k| 1.0 + r as f32 + k as f32 * 0.5))
            .collect();
        let wt: Vec<f32> = row_indices
            .iter()
            .flat_map(|&r| (0..2).map(move |k| 2.0 + r as f32 + k as f32))
            .collect();
        staged
            .push(MeasurementSetMutationBatch {
                row_indices,
                columns: vec![
                    MeasurementSetMutationColumnBatch {
                        name: "CORRECTED_DATA".into(),
                        values: MeasurementSetMutationColumnValues::Complex32Grid {
                            cell_shape: [2, 4],
                            values: Arc::new(c),
                        },
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "FLAG".into(),
                        values: MeasurementSetMutationColumnValues::BoolGrid {
                            cell_shape: [2, 4],
                            values: Arc::new(f),
                        },
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "WEIGHT_SPECTRUM".into(),
                        values: MeasurementSetMutationColumnValues::Float32Grid {
                            cell_shape: [2, 4],
                            values: Arc::new(ws),
                        },
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "WEIGHT".into(),
                        values: MeasurementSetMutationColumnValues::Float32Vec1D {
                            cell_len: 2,
                            values: Arc::new(wt),
                        },
                    },
                ],
            })
            .unwrap();
    }
    let mut replay = staged.finish().unwrap();
    let batch = replay.read(&all_rows, rows_per_batch).unwrap();
    assert_eq!(batch.row_indices, all_rows);
    let MeasurementSetMutationColumnValues::Complex32Grid {
        cell_shape: [2, 4],
        values: got_c,
    } = &batch.columns[0].values
    else {
        panic!("expected Complex32Grid");
    };
    let MeasurementSetMutationColumnValues::BoolGrid {
        cell_shape: [2, 4],
        values: got_f,
    } = &batch.columns[1].values
    else {
        panic!("expected BoolGrid");
    };
    let MeasurementSetMutationColumnValues::Float32Grid {
        cell_shape: [2, 4],
        values: got_ws,
    } = &batch.columns[2].values
    else {
        panic!("expected Float32Grid");
    };
    let MeasurementSetMutationColumnValues::Float32Vec1D {
        cell_len: 2,
        values: got_wt,
    } = &batch.columns[3].values
    else {
        panic!("expected Float32Vec1D");
    };
    assert_eq!(got_c.len(), 48 * 8);
    assert_eq!(got_f.len(), 48 * 8);
    assert_eq!(got_ws.len(), 48 * 8);
    assert_eq!(got_wt.len(), 48 * 2);
    assert_eq!(got_c[47 * 8 + 7], Complex32::new(47.0 + 7.0 * 0.25, -7.0));
    assert_eq!(got_f[47 * 8 + 1], (47 + 1) % 3 == 0);
    assert_eq!(got_ws[47 * 8 + 3], 1.0 + 47.0 + 3.0 * 0.5);
    assert_eq!(got_wt[47 * 2 + 1], 2.0 + 47.0 + 1.0);

    // Mixed shapes across spilled chunks fall back to Arrays cleanly.
    let mut mixed = StagedRows::new(None);
    mixed
        .push(MeasurementSetMutationBatch {
            row_indices: vec![0],
            columns: vec![MeasurementSetMutationColumnBatch {
                name: "FLAG".into(),
                values: MeasurementSetMutationColumnValues::BoolGrid {
                    cell_shape: [2, 2],
                    values: Arc::new(vec![true, false, true, false]),
                },
            }],
        })
        .unwrap();
    mixed
        .push(MeasurementSetMutationBatch {
            row_indices: vec![1],
            columns: vec![MeasurementSetMutationColumnBatch {
                name: "FLAG".into(),
                values: MeasurementSetMutationColumnValues::BoolGrid {
                    cell_shape: [2, 3],
                    values: Arc::new(vec![false; 6]),
                },
            }],
        })
        .unwrap();
    let mut replay = mixed.finish().unwrap();
    let merged = replay.read(&[0, 1], 1).unwrap();
    let MeasurementSetMutationColumnValues::Arrays(arrs) = &merged.columns[0].values else {
        panic!("expected Arrays fallback on shape change");
    };
    assert_eq!(arrs.len(), 2);
    assert_eq!(arrs[0].shape(), &[2, 2]);
    assert_eq!(arrs[1].shape(), &[2, 3]);
}

#[test]
fn staged_spool_packs_bool_bits_skips_unchanged_and_splits_coalescing_on_mask_change() {
    // 1. All-Unchanged batches allocate no spill file and report no changed columns.
    let mut noop = StagedRows::new(None);
    for b in 0..4usize {
        noop.push(MeasurementSetMutationBatch {
            row_indices: vec![b * 2, b * 2 + 1],
            columns: vec![MeasurementSetMutationColumnBatch {
                name: "FLAG".into(),
                values: MeasurementSetMutationColumnValues::Unchanged,
            }],
        })
        .unwrap();
    }
    let mut noop_replay = noop.finish().unwrap();
    assert!(!noop_replay.has_any_changed_columns());
    let mut offset = 0;
    let rows: Vec<usize> = (0..8).collect();
    assert!(noop_replay.changed_selected_rows(&rows).is_empty());
    assert!(
        noop_replay
            .next_coalesced_batch(&rows, &mut offset, 64, true)
            .unwrap()
            .is_none()
    );
    assert_eq!(offset, 8);

    // 2. Mixed Unchanged + BoolPackedGrid + Float32Vec1D across 4 chunks:
    //    chunks 0,1: (FLAG=Unchanged, WEIGHT=changed) -> coalesced into one batch
    //    chunk 2:    (FLAG=BoolPackedGrid, WEIGHT=changed) -> separate batch
    //    chunk 3:    (FLAG=BoolPackedGrid, WEIGHT=changed) -> coalesced with chunk 2
    let shape = [2, 5]; // 10 bits -> 2 bytes per row (non-byte-aligned!)
    let mut staged = StagedRows::new(None);
    let mut all_rows = Vec::new();
    let mut expected_packed = Vec::new();
    for b in 0..4usize {
        let row_indices = vec![b * 3, b * 3 + 1, b * 3 + 2];
        all_rows.extend_from_slice(&row_indices);
        let flag_val = if b < 2 {
            MeasurementSetMutationColumnValues::Unchanged
        } else {
            let bits: Vec<bool> = (0..30).map(|k| (b * 7 + k) % 4 == 1).collect();
            let mut packed = Vec::new();
            let row_bytes = pack_bool_grid_rows(shape, &bits, &mut packed);
            assert_eq!(row_bytes, 2);
            expected_packed.extend_from_slice(&packed);
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape: shape,
                row_bytes,
                bytes: Arc::new(packed),
            }
        };
        let wt: Vec<f32> = row_indices
            .iter()
            .flat_map(|&r| [r as f32, r as f32 + 0.5])
            .collect();
        staged
            .push(MeasurementSetMutationBatch {
                row_indices,
                columns: vec![
                    MeasurementSetMutationColumnBatch {
                        name: "FLAG".into(),
                        values: flag_val,
                    },
                    MeasurementSetMutationColumnBatch {
                        name: "WEIGHT".into(),
                        values: MeasurementSetMutationColumnValues::Float32Vec1D {
                            cell_len: 2,
                            values: Arc::new(wt),
                        },
                    },
                ],
            })
            .unwrap();
    }
    let mut replay = staged.finish().unwrap();
    assert!(replay.has_any_changed_columns());
    assert_eq!(replay.changed_selected_rows(&all_rows), all_rows);
    let mut off = 0;
    let b0 = replay
        .next_coalesced_batch(&all_rows, &mut off, 100, true)
        .unwrap()
        .expect("first coalesced batch");
    assert_eq!(b0.row_indices, vec![0, 1, 2, 3, 4, 5]);
    assert!(matches!(
        b0.columns[0].values,
        MeasurementSetMutationColumnValues::Unchanged
    ));
    let b1 = replay
        .next_coalesced_batch(&all_rows, &mut off, 100, true)
        .unwrap()
        .expect("second coalesced batch");
    assert_eq!(b1.row_indices, vec![6, 7, 8, 9, 10, 11]);
    let MeasurementSetMutationColumnValues::BoolPackedGrid {
        cell_shape,
        row_bytes,
        bytes,
    } = &b1.columns[0].values
    else {
        panic!("expected BoolPackedGrid");
    };
    assert_eq!(*cell_shape, shape);
    assert_eq!(*row_bytes, 2);
    assert_eq!(bytes.as_slice(), expected_packed.as_slice());
    assert!(
        replay
            .next_coalesced_batch(&all_rows, &mut off, 100, true)
            .unwrap()
            .is_none()
    );
    assert_eq!(off, 12);
}

#[test]
fn staged_spool_changed_selected_rows_and_full_replay_cover_all_unchanged_patterns() {
    let make_staged = |changed_chunks: &[bool]| {
        let mut staged = StagedRows::new(None);
        let mut all_rows = Vec::new();
        for (chunk_idx, &changed) in changed_chunks.iter().enumerate() {
            let row_indices = vec![chunk_idx * 4 + 10, chunk_idx * 4 + 11];
            all_rows.extend_from_slice(&row_indices);
            let values = if changed {
                let byte = u8::try_from(chunk_idx + 1).unwrap();
                MeasurementSetMutationColumnValues::BoolPackedGrid {
                    cell_shape: [2, 2],
                    row_bytes: 1,
                    bytes: Arc::new(vec![byte, byte | 0x80]),
                }
            } else {
                MeasurementSetMutationColumnValues::Unchanged
            };
            staged
                .push(MeasurementSetMutationBatch {
                    row_indices,
                    columns: vec![MeasurementSetMutationColumnBatch {
                        name: "FLAG".into(),
                        values,
                    }],
                })
                .unwrap();
        }
        (staged, all_rows)
    };

    // Patterns:
    // A: leading unchanged + spilled + middle unchanged + spilled + trailing unchanged
    // B: first retained + middle unchanged + spilled + trailing unchanged
    // C: all unchanged
    let patterns: &[&[bool]] = &[
        &[false, false, true, true, false, true, false],
        &[true, false, true, false],
        &[false, false, false],
    ];

    for &pattern in patterns {
        let expected_changed: Vec<usize> = pattern
            .iter()
            .enumerate()
            .filter(|&(_, &c)| c)
            .flat_map(|(i, _)| [i * 4 + 10, i * 4 + 11])
            .collect();

        // 1. skip_unchanged = true: emitted rows match changed_selected_rows() 1:1.
        let (staged, all_rows) = make_staged(pattern);
        let mut replay = staged.finish().unwrap();
        let planned = replay.changed_selected_rows(&all_rows);
        assert_eq!(planned, expected_changed);
        let mut offset = 0usize;
        let mut emitted = Vec::new();
        while let Some(batch) = replay
            .next_coalesced_batch(&all_rows, &mut offset, 100, true)
            .unwrap()
        {
            assert!(!matches!(
                batch.columns[0].values,
                MeasurementSetMutationColumnValues::Unchanged
            ));
            emitted.extend_from_slice(&batch.row_indices);
        }
        assert_eq!(emitted, planned);
        assert_eq!(offset, all_rows.len());

        // 2. skip_unchanged = false: emitted batches cover all_rows 1:1 in exact order.
        let (staged, all_rows) = make_staged(pattern);
        let mut replay = staged.finish().unwrap();
        let mut offset = 0usize;
        let mut emitted = Vec::new();
        while let Some(batch) = replay
            .next_coalesced_batch(&all_rows, &mut offset, 4, false)
            .unwrap()
        {
            assert!(batch.row_indices.len() <= 4);
            let is_unchanged = matches!(
                batch.columns[0].values,
                MeasurementSetMutationColumnValues::Unchanged
            );
            for &row in &batch.row_indices {
                let chunk_idx = (row - 10) / 4;
                assert_eq!(!is_unchanged, pattern[chunk_idx]);
            }
            emitted.extend_from_slice(&batch.row_indices);
        }
        assert_eq!(emitted, all_rows);
        assert_eq!(offset, all_rows.len());
    }
}
