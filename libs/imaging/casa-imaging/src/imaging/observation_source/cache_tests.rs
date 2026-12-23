// SPDX-License-Identifier: LGPL-3.0-or-later

use std::sync::Arc;

use casa_imaging_operator::RowContext;
use casa_imaging_runtime::pass::{
    BlockShape, CompactBlockPayload, CompactWeights, DomainProjection, NativeRowHeader, RowAddress,
};
use num_complex::Complex32;

use super::super::admission::{compact_partition_upper_bound, select_cache_budget};
use super::*;

fn sample_block(rows: usize, channels: usize, correlations: usize, domains: usize) -> NativeBlock {
    let shape = BlockShape {
        rows,
        spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
        correlations,
        domains,
    };
    let mut block = NativeBlock::with_capacity(shape);
    let chan_idx = (0..channels as u32).collect::<Vec<_>>();
    let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
    block.reset(domains, &chan_idx, &corr_idx);
    block.set_partition(3);
    let cells = channels * correlations;
    for row in 0..rows {
        let time_group = row / 2;
        let freqs = (0..channels)
            .map(|c| 1.0e9 + time_group as f64 * 1.0e6 + c as f64 * 1.0e4)
            .collect::<Vec<_>>();
        let values = (0..cells)
            .map(|c| Complex32::new((row * cells + c) as f32, -(c as f32)))
            .collect::<Vec<_>>();
        let weights = (0..cells)
            .map(|c| 0.5 + (row + c) as f32)
            .collect::<Vec<_>>();
        let flags = (0..cells)
            .map(|c| (row * 7 + c) % 5 == 0)
            .collect::<Vec<_>>();
        let projs = (0..domains)
            .map(|d| DomainProjection {
                row_flag: false,
                uvw_m: [row as f64, d as f64 + 0.5, -1.25],
                phase_shift_m: 0.125 * d as f64,
                pointing_offset_rad: [0.01 * row as f64, -0.02 * d as f64],
            })
            .collect::<Vec<_>>();
        let header = NativeRowHeader {
            selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
            row_flag: row % 3 == 0,
            context: RowContext {
                native_frequency_ratio: 1.0 + row as f64 * 1e-5,
                original_uvw_m: Some([row as f64, 2.0, 3.0]),
                time_s: time_group as f64,
                antennas: [0, row as u32 + 1],
                antenna_types: [0, 1],
                parallactic_angle_rad: [0.1, 0.2],
                field: 1,
                spectral_window: 2,
            },
            field_row: row as u64,
            address: RowAddress::UNADDRESSED,
        };
        block.push_row(header, &projs, &freqs, &values, &weights, &flags);
    }
    block
}

fn assert_block_bitwise_equal(original: &NativeBlock, replayed: &NativeBlock) {
    assert_eq!(replayed.partition(), original.partition());
    assert_eq!(replayed.len(), original.len());
    assert_eq!(replayed.domains(), original.domains());
    assert_eq!(replayed.channel_indices(), original.channel_indices());
    assert_eq!(
        replayed.correlation_indices(),
        original.correlation_indices()
    );
    let channels = original.channels();
    let correlations = original.correlations();
    for row in 0..original.len() {
        let (oh, rh) = (original.header(row), replayed.header(row));
        assert_eq!(rh.field_row, oh.field_row);
        assert_eq!(rh.row_flag, oh.row_flag);
        assert_eq!(rh.address, oh.address);
        assert_eq!(
            rh.selection_centres_hz.map(|s| s.map(f64::to_bits)),
            oh.selection_centres_hz.map(|s| s.map(f64::to_bits))
        );
        assert_eq!(rh.context.time_s.to_bits(), oh.context.time_s.to_bits());
        assert_eq!(rh.context.antennas, oh.context.antennas);
        assert_eq!(rh.context.antenna_types, oh.context.antenna_types);
        assert_eq!(
            rh.context.native_frequency_ratio.to_bits(),
            oh.context.native_frequency_ratio.to_bits()
        );
        assert_eq!(
            rh.context.original_uvw_m.map(|v| v.map(f64::to_bits)),
            oh.context.original_uvw_m.map(|v| v.map(f64::to_bits))
        );
        assert_eq!(
            rh.context.parallactic_angle_rad.map(f64::to_bits),
            oh.context.parallactic_angle_rad.map(f64::to_bits)
        );
        assert_eq!(rh.context.field, oh.context.field);
        assert_eq!(rh.context.spectral_window, oh.context.spectral_window);
        for domain in 0..original.domains() {
            let (a, b) = (original.row(domain, row), replayed.row(domain, row));
            assert_eq!(
                a.uvw_m.map(f64::to_bits),
                b.uvw_m.map(f64::to_bits),
                "row {row} domain {domain}"
            );
            assert_eq!(a.phase_shift_m.to_bits(), b.phase_shift_m.to_bits());
            assert_eq!(
                a.pointing_offset_rad.map(f64::to_bits),
                b.pointing_offset_rad.map(f64::to_bits)
            );
            assert_eq!(
                a.frequencies_hz
                    .iter()
                    .copied()
                    .map(f64::to_bits)
                    .collect::<Vec<_>>(),
                b.frequencies_hz
                    .iter()
                    .copied()
                    .map(f64::to_bits)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                a.values
                    .iter()
                    .map(|v| (v.re.to_bits(), v.im.to_bits()))
                    .collect::<Vec<_>>(),
                b.values
                    .iter()
                    .map(|v| (v.re.to_bits(), v.im.to_bits()))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                a.weights
                    .to_vec(channels, correlations)
                    .into_iter()
                    .map(f32::to_bits)
                    .collect::<Vec<_>>(),
                b.weights
                    .to_vec(channels, correlations)
                    .into_iter()
                    .map(f32::to_bits)
                    .collect::<Vec<_>>()
            );
            assert_eq!(a.flags, b.flags);
            assert_eq!(a.row_flag, b.row_flag);
        }
    }
}

fn build_run_pattern_block(
    run_lengths: &[usize],
    channels: usize,
    correlations: usize,
) -> (NativeBlock, BlockShape) {
    let total_rows: usize = run_lengths.iter().sum();
    let cells = channels * correlations;
    let shape = BlockShape {
        rows: total_rows,
        spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
        correlations,
        domains: 2,
    };
    let mut block = NativeBlock::with_capacity(shape);
    let chan_idx = (0..channels as u32).collect::<Vec<_>>();
    let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
    block.reset(2, &chan_idx, &corr_idx);
    block.set_partition(7);
    let mut row_idx = 0usize;
    for (run_idx, &run_len) in run_lengths.iter().enumerate() {
        let freqs = (0..channels)
            .map(|c| 2.0e9 + run_idx as f64 * 5.0e6 + c as f64 * 1.25e4)
            .collect::<Vec<_>>();
        for local in 0..run_len {
            let values = (0..cells)
                .map(|c| {
                    if row_idx == 0 && c == 0 {
                        Complex32::new(f32::from_bits(0x7fc0_1234), -0.0)
                    } else {
                        Complex32::new((row_idx * cells + c) as f32, -(c as f32))
                    }
                })
                .collect::<Vec<_>>();
            let weights = (0..cells)
                .map(|c| {
                    if c % 11 == 0 {
                        -0.0
                    } else {
                        0.25 + (row_idx + c) as f32
                    }
                })
                .collect::<Vec<_>>();
            let flags = (0..cells)
                .map(|c| match (row_idx * cells + c) / 64 {
                    0 => false,
                    1 => true,
                    2 => false,
                    3 => true,
                    _ => ((row_idx * 13 + c * 7) & 3) == 1,
                })
                .collect::<Vec<_>>();
            let projs = (0..2)
                .map(|d| DomainProjection {
                    row_flag: false,
                    uvw_m: [row_idx as f64, d as f64 + 0.5, -1.25],
                    phase_shift_m: 0.125 * d as f64,
                    pointing_offset_rad: [0.01 * row_idx as f64, -0.02 * d as f64],
                })
                .collect::<Vec<_>>();
            let header = NativeRowHeader {
                selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
                row_flag: local % 4 == 0,
                context: RowContext {
                    native_frequency_ratio: 1.0 + row_idx as f64 * 1e-6,
                    original_uvw_m: Some([row_idx as f64, 2.0, 3.0]),
                    time_s: run_idx as f64,
                    antennas: [0, (total_rows - row_idx) as u32],
                    antenna_types: [0, 1],
                    parallactic_angle_rad: [0.1, 0.2],
                    field: run_idx as u32,
                    spectral_window: 2,
                },
                field_row: row_idx as u64,
                address: RowAddress {
                    physical_row: row_idx as u64,
                    data_description: 1,
                },
            };
            block.push_row(header, &projs, &freqs, &values, &weights, &flags);
            row_idx += 1;
        }
    }
    (block, shape)
}

fn dirty_block_like(template: &NativeBlock, shape: BlockShape) -> NativeBlock {
    let mut dst = NativeBlock::with_capacity(shape);
    let channels = template.channels();
    let cells = channels * template.correlations();
    dst.reset(
        template.domains(),
        template.channel_indices(),
        template.correlation_indices(),
    );
    dst.set_partition(99);
    let dirty_projs = vec![
        DomainProjection {
            row_flag: false,
            uvw_m: [9.0; 3],
            phase_shift_m: 9.0,
            pointing_offset_rad: [9.0; 2],
        };
        template.domains()
    ];
    for r in 0..template.len() {
        dst.push_row(
            *template.header(r),
            &dirty_projs,
            &vec![9.0; channels],
            &vec![Complex32::new(9.0, 9.0); cells],
            &vec![9.0; cells],
            &vec![true; cells],
        );
    }
    dst.order_rows_by_baseline();
    dst
}

#[test]
fn compact_payload_attaches_zero_copy_and_counts_exact_bytes() {
    let original = sample_block(5, 17, 2, 2);
    let compact = Arc::new(CompactBlockPayload::from_block(&original));
    assert_eq!(
        compact.total_bytes(),
        CompactBlockPayload::estimate_bytes(&original)
    );
    assert_eq!(compact.freq_spectra().len() / 17, 3);
    let shape = BlockShape {
        rows: 5,
        spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(17),
        correlations: 2,
        domains: 2,
    };
    let mut replayed = NativeBlock::with_capacity(shape);
    replayed.attach_shared(Arc::clone(&compact));
    assert!(replayed.is_shared_payload());
    assert_eq!(replayed.capacity_bytes(), 0);
    assert_block_bitwise_equal(&original, &replayed);
    assert!(
        compact.total_bytes() as u64
            <= compact_partition_upper_bound(3, 2, 17, 2, 2, 3, 0.0, 0, true, false)
    );

    let run_lengths = [1usize, 5, 2, 11];
    for &(channels, correlations) in &[(16usize, 4usize), (17, 2), (7, 3), (3, 1)] {
        let (mut block, case_shape) = build_run_pattern_block(&run_lengths, channels, correlations);
        let compact = Arc::new(CompactBlockPayload::from_block(&block));
        assert_eq!(
            compact.total_bytes(),
            CompactBlockPayload::estimate_bytes(&block)
        );
        assert_eq!(compact.freq_spectra().len() / channels, 4);
        let mut dst = dirty_block_like(&block, case_shape);
        dst.attach_shared(Arc::clone(&compact));
        assert_eq!(dst.ordered_row(1), 1, "attach starts in arrival order");
        assert_block_bitwise_equal(&block, &dst);
        assert_eq!(dst.capacity_bytes(), 0);
        block.order_rows_by_baseline();
        dst.order_rows_by_baseline();
        for pos in 0..block.len() {
            assert_eq!(dst.ordered_row(pos), block.ordered_row(pos));
        }
    }
}

#[test]
fn block_cache_spills_cleanly_when_over_budget_without_partial_entry() {
    let block = sample_block(4, 9, 2, 1);
    let one_block = CompactBlockPayload::estimate_bytes(&block);
    let key = CacheKey {
        planes: PlaneRange::new(0, 1),
        restrict: false,
        field_filter: None,
    };
    let tight =
        size_of::<CachedTraversal>() + one_block + size_of::<Arc<CompactBlockPayload>>() * 2;
    let mut cache = BlockCache::new(tight);
    assert!(cache.begin_recording(key));
    assert!(cache.record_block(&block).is_some());
    assert!(cache.used_bytes() <= tight);
    assert!(cache.record_block(&block).is_none());
    assert_eq!(cache.stats().spills, 1);
    assert_eq!(cache.stats().entries, 0);
    assert_eq!(cache.stats().cached_blocks, 0);
    assert!(cache.find(key).is_none());
}

#[test]
fn block_cache_retains_prefix_and_resume_when_partial_enabled() {
    let block = sample_block(4, 9, 2, 1);
    let one_block = CompactBlockPayload::estimate_bytes(&block);
    let resume_bytes = 4 * size_of::<u64>();
    let budget = size_of::<CachedTraversal>()
        + 2 * one_block
        + 3 * size_of::<Arc<CompactBlockPayload>>()
        + resume_bytes;
    let key = CacheKey {
        planes: PlaneRange::new(0, 1),
        restrict: false,
        field_filter: None,
    };
    let mut cache = BlockCache::with_policy(budget, true, resume_bytes);
    assert!(cache.begin_recording(key));
    assert!(cache.record_block(&block).is_some());
    cache.set_recording_resume(0, Some(10.0), &[4, 0, 0, 0]);
    assert!(cache.record_block(&block).is_some());
    cache.set_recording_resume(0, Some(20.0), &[8, 0, 0, 0]);
    assert!(cache.record_block(&block).is_none());
    assert!(cache.has_pending_recording());
    cache.finish_recording();
    let stats = cache.stats();
    assert_eq!(stats.spills, 0);
    assert_eq!(stats.entries, 1);
    assert_eq!(stats.cached_blocks, 2);
    assert!(stats.cached_bytes <= budget);
    let entry = cache.find(key).expect("partial entry");
    assert!(
        cache.find_complete(key).is_none(),
        "partial entry with resume must not satisfy find_complete"
    );
    let resume = cache.entry_resume(entry).expect("resume point");
    assert_eq!(resume.window_index, 0);
    assert_eq!(resume.after_time_s, Some(20.0));
    assert_eq!(resume.field_rows.as_slice(), &[8, 0, 0, 0]);
}

#[test]
fn block_cache_find_complete_matches_only_complete_entries() {
    let block = sample_block(4, 9, 2, 1);
    let one_block = CompactBlockPayload::estimate_bytes(&block);
    let key = CacheKey {
        planes: PlaneRange::new(0, 8),
        restrict: false,
        field_filter: None,
    };
    let resume_bytes = 4 * size_of::<u64>();
    let budget = size_of::<CachedTraversal>()
        + 4 * one_block
        + 8 * size_of::<Arc<CompactBlockPayload>>()
        + resume_bytes;
    let mut cache = BlockCache::with_policy(budget, true, resume_bytes);
    assert!(cache.begin_recording(key));
    assert!(cache.record_block(&block).is_some());
    cache.set_recording_resume(0, Some(10.0), &[4, 0]);
    assert!(cache.record_block(&block).is_some());
    cache.set_recording_resume(0, Some(20.0), &[8, 0]);
    // Finishes without hitting partial_stopped -> complete entry clears resume.
    cache.finish_recording();
    let entry = cache.find(key).expect("complete entry");
    assert_eq!(cache.find_complete(key), Some(entry));
    assert!(cache.entry_resume(entry).is_none());
}

#[test]
fn block_cache_handles_many_small_split_blocks_without_spilling() {
    let block = sample_block(1, 16, 4, 1);
    let est = CACHE_ENTRIES_OVERHEAD
        + compact_partition_upper_bound(64, 1, 16, 4, 1, 16, 0.0, 64, false, false);
    let (budget, partial) = select_cache_budget(est, est * 2);
    assert!(!partial);
    let key = CacheKey {
        planes: PlaneRange::new(0, 1),
        restrict: false,
        field_filter: None,
    };
    let mut cache = BlockCache::new(budget);
    assert!(cache.begin_recording(key));
    for _ in 0..64 {
        assert!(cache.record_block(&block).is_some());
    }
    cache.finish_recording();
    assert_eq!(cache.stats().spills, 0);
    assert_eq!(cache.stats().entries, 1);
    assert_eq!(cache.stats().cached_blocks, 64);
    assert!(cache.used_bytes() <= budget);
    assert!(cache.find(key).is_some());
}

#[test]
fn compact_weights_round_trip_all_encodings_bitwise() {
    let make_with =
        |rows: usize, ch: usize, corr: usize, weight_fn: &dyn Fn(usize, usize, usize) -> f32| {
            let shape = BlockShape {
                rows,
                spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(ch),
                correlations: corr,
                domains: 1,
            };
            let mut block = NativeBlock::with_capacity(shape);
            let ch_idx: Vec<u32> = (0..ch as u32).collect();
            let corr_idx: Vec<u32> = (0..corr as u32).collect();
            block.reset(1, &ch_idx, &corr_idx);
            let freqs: Vec<f64> = (0..ch).map(|c| 2.0e9 + c as f64 * 1.0e5).collect();
            let proj = [DomainProjection {
                row_flag: false,
                uvw_m: [1.0, 2.0, 3.0],
                phase_shift_m: 0.0,
                pointing_offset_rad: [0.0; 2],
            }];
            for r in 0..rows {
                let vals: Vec<Complex32> = (0..ch * corr)
                    .map(|i| Complex32::new((r + i) as f32, -(i as f32)))
                    .collect();
                let mut wts = Vec::with_capacity(ch * corr);
                for c in 0..ch {
                    for p in 0..corr {
                        wts.push(weight_fn(r, c, p));
                    }
                }
                let flags: Vec<bool> = (0..ch * corr).map(|i| (r * 7 + i) % 5 == 0).collect();
                let header = NativeRowHeader {
                    selection_centres_hz: None,
                    row_flag: false,
                    context: RowContext {
                        native_frequency_ratio: 1.0,
                        original_uvw_m: None,
                        time_s: r as f64,
                        antennas: [0, 1],
                        antenna_types: [0, 0],
                        parallactic_angle_rad: [0.0; 2],
                        field: 0,
                        spectral_window: 0,
                    },
                    field_row: r as u64,
                    address: RowAddress::UNADDRESSED,
                };
                block.push_row(header, &proj, &freqs, &vals, &wts, &flags);
            }
            (block, shape)
        };
    type WeightCase = (
        &'static str,
        usize,
        usize,
        usize,
        fn(usize, usize, usize) -> f32,
    );
    let cases: [WeightCase; 5] = [
        ("uniform", 5, 17, 4, |_, _, _| -0.0_f32),
        ("per_row", 5, 17, 4, |r, _, _| 1.0 + r as f32),
        ("per_row_pol", 5, 17, 4, |r, _, p| {
            if r == 0 && p == 2 {
                f32::from_bits(0x7fc0_0042)
            } else if p == 1 {
                -0.0
            } else {
                (r + 1) as f32 + p as f32 * 0.25
            }
        }),
        ("per_channel", 5, 17, 4, |r, c, _| 0.5 + (r * 31 + c) as f32),
        ("full", 4, 7, 3, |r, c, p| {
            0.25 + (r * 21 + c * 3 + p) as f32
        }),
    ];
    for (name, rows, ch, corr, f) in cases {
        let (block, shape) = make_with(rows, ch, corr, &f);
        let compact = Arc::new(CompactBlockPayload::from_block(&block));
        assert_eq!(
            compact.total_bytes(),
            CompactBlockPayload::estimate_bytes(&block),
            "{name}"
        );
        match name {
            "uniform" => assert!(matches!(compact.weights(), CompactWeights::Uniform(_))),
            "per_row" => assert!(matches!(compact.weights(), CompactWeights::PerRow(_))),
            "per_row_pol" => {
                assert!(matches!(compact.weights(), CompactWeights::PerRowPol(_)));
                assert!(
                    compact.total_bytes() as u64
                        <= compact_partition_upper_bound(
                            rows, 1, ch, corr, 1, rows, 0.0, 0, false, true
                        )
                );
            }
            "per_channel" => assert!(matches!(compact.weights(), CompactWeights::PerChannel(_))),
            "full" => assert!(matches!(compact.weights(), CompactWeights::Full(_))),
            _ => unreachable!(),
        }
        let mut replayed = dirty_block_like(&block, shape);
        replayed.attach_shared(Arc::clone(&compact));
        assert_eq!(replayed.ordered_row(0), 0, "{name}: attach clears order");
        assert_block_bitwise_equal(&block, &replayed);
        assert_eq!(replayed.capacity_bytes(), 0, "{name}");
    }
    for corr in [1usize, 2, 3, 4] {
        let (block, shape) = make_with(3, 9, corr, &|r, c, p| {
            if corr == 1 {
                0.5 + c as f32 + r as f32 * 10.0
            } else {
                (r + 1) as f32 + p as f32 * 0.125
            }
        });
        let compact = Arc::new(CompactBlockPayload::from_block(&block));
        let mut replayed = dirty_block_like(&block, shape);
        replayed.attach_shared(compact);
        assert_block_bitwise_equal(&block, &replayed);
        assert_eq!(replayed.capacity_bytes(), 0);
        let (ch_block, ch_shape) = make_with(3, 9, corr, &|r, c, _| 0.25 + (r * 13 + c) as f32);
        let ch_compact = Arc::new(CompactBlockPayload::from_block(&ch_block));
        let mut ch_replayed = dirty_block_like(&ch_block, ch_shape);
        ch_replayed.attach_shared(ch_compact);
        assert_block_bitwise_equal(&ch_block, &ch_replayed);
        assert_eq!(ch_replayed.capacity_bytes(), 0);
    }
    let (empty, empty_shape) = make_with(0, 4, 2, &|_, _, _| 1.0);
    let empty_compact = Arc::new(CompactBlockPayload::from_block(&empty));
    let mut empty_replayed = NativeBlock::with_capacity(empty_shape);
    empty_replayed.attach_shared(empty_compact);
    assert_eq!(empty_replayed.len(), 0);
}
