// SPDX-License-Identifier: LGPL-3.0-or-later

use serde_json::json;

use super::*;
use crate::ResourcePolicy;
use crate::counting_heap::{
    HOST, context, request as base_request,
    synthetic_observation::{CELL_ARCSEC, observation},
};
use crate::imaging::VisibilityWriteTarget;
use casa_imaging_runtime::pass::{CompactBlockPayload, NativeBlock};

#[test]
fn partial_prefix_replays_cached_head_streams_tail_and_clears_on_prediction() {
    let root = tempfile::tempdir().expect("tempdir");
    let ms = observation(root.path(), 16);
    let req = base_request(json!({
        "vis": ms,
        "imagename": root.path().join("partial"),
        "imsize": 256,
        "cell": format!("{CELL_ARCSEC}arcsec"),
        "weighting": "natural",
        "niter": 10,
        "savemodel": "modelcolumn",
    }));
    let ctx = crate::RunContext {
        host: HOST,
        ..context(ResourcePolicy::Explicit {
            workers: 2,
            memory: 4 << 30,
        })
    };
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) =
        crate::compile_run(&req, &ctx, &resolved).expect("compile");
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )
    .expect("route");
    let count = match problem.reconstruction().basis() {
        casa_imaging_model::ReconstructionBasis::ChannelLocal { channels } => channels as u32,
        _ => 1,
    };
    let all = PlaneRange::new(0, count);

    // First probe how many blocks and bytes the full traversal takes.
    let (total_blocks, full_cached_bytes, first_block_bytes) = {
        let mut probe = ObservationSource::new(
            &problem,
            &admitted.value,
            count,
            crate::imaging::plane_bounds(&problem),
            false,
        );
        let mut spare = casa_imaging_runtime::free_memory(
            &native.runtime.host,
            &native.runtime.resource_policy,
        );
        probe
            .admit_cache(
                &native.runtime.host,
                &native.runtime.resource_policy,
                spare / 2,
                &mut spare,
            )
            .expect("probe cache");
        let mut block = NativeBlock::with_layout(probe.maximum_block_layout());
        let mut blocks = 0usize;
        let mut first = 0usize;
        probe
            .begin(all, false, SampleContent::Visibilities)
            .expect("probe begin");
        while probe.fill(&mut block).expect("probe fill") {
            assert!(
                block.is_shared_payload(),
                "pass 1 direct cache recording attaches shared Arc payload"
            );
            if blocks == 0 {
                first = CompactBlockPayload::estimate_bytes(&block);
            }
            blocks += 1;
        }
        let stats = probe.cache_stats();
        (blocks, stats.cached_bytes, first)
    };
    assert!(
        total_blocks >= 2,
        "expected multiple blocks: {total_blocks}"
    );

    // Configure a tight partial budget that holds a non-empty prefix (< full).
    let resume_bytes = admitted
        .value
        .stores
        .iter()
        .map(|s| s.observation().catalogue().fields.len())
        .max()
        .unwrap_or(0)
        * size_of::<u64>();
    let prefix_budget = (full_cached_bytes / 2).max(first_block_bytes + 4096 + resume_bytes);
    assert!(prefix_budget < full_cached_bytes);

    let mut source = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        crate::imaging::plane_bounds(&problem),
        false,
    );
    source.set_cache_for_test(prefix_budget, true, resume_bytes);
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    let snapshot_block = |blk: &NativeBlock, dst: &mut Vec<_>| {
        let channels = blk.channels();
        let correlations = blk.correlations();
        for row in 0..blk.len() {
            let h = blk.header(row);
            let r = blk.row(0, row);
            dst.push((
                h.field_row,
                h.context.time_s.to_bits(),
                r.uvw_m.map(f64::to_bits),
                r.frequencies_hz
                    .iter()
                    .copied()
                    .map(f64::to_bits)
                    .collect::<Vec<_>>(),
                r.values
                    .iter()
                    .map(|v| (v.re.to_bits(), v.im.to_bits()))
                    .collect::<Vec<_>>(),
                r.weights
                    .to_vec(channels, correlations)
                    .into_iter()
                    .map(f32::to_bits)
                    .collect::<Vec<_>>(),
                r.flags.to_vec(),
            ));
        }
    };

    // Pass 1: populates prefix, streams tail, commits partial entry with spills=0.
    let mut pass1 = Vec::new();
    source
        .begin(all, false, SampleContent::Visibilities)
        .expect("pass 1 begin");
    while source.fill(&mut block).expect("pass 1 fill") {
        snapshot_block(&block, &mut pass1);
    }
    let after_pass1 = source.cache_stats();
    assert_eq!(after_pass1.spills, 0);
    assert_eq!(after_pass1.entries, 1);
    assert!(after_pass1.cached_blocks > 0);
    assert!(after_pass1.cached_blocks < total_blocks);
    assert!(after_pass1.cached_bytes <= prefix_budget);
    assert_eq!(after_pass1.ms_blocks_packed, total_blocks);

    // Pass 2: hits cached prefix (zero-copy Arc), streams ONLY the uncached tail, bit-identical!
    let mut pass2 = Vec::new();
    source
        .begin(all, false, SampleContent::Visibilities)
        .expect("pass 2 begin");
    let mut pass2_blocks = 0usize;
    while source.fill(&mut block).expect("pass 2 fill") {
        if pass2_blocks < after_pass1.cached_blocks {
            assert!(
                block.is_shared_payload(),
                "cached prefix block {pass2_blocks} must attach zero-copy Arc"
            );
            assert_eq!(block.capacity_bytes(), 0);
        } else {
            assert!(
                !block.is_shared_payload(),
                "uncached tail block {pass2_blocks} must stream into owned block"
            );
            assert!(block.capacity_bytes() <= source.maximum_block_layout().bytes());
        }
        snapshot_block(&block, &mut pass2);
        pass2_blocks += 1;
    }
    let after_pass2 = source.cache_stats();
    assert_eq!(after_pass2.hits, 1);
    assert_eq!(after_pass2.spills, 0);
    assert_eq!(
        after_pass2.ms_blocks_packed,
        total_blocks + (total_blocks - after_pass1.cached_blocks)
    );
    assert_eq!(pass2, pass1);

    // Entering a Prediction write pass clears the cache immediately.
    let target = VisibilityWriteTarget(&admitted.value);
    let _writer = target
        .begin(problem.visibility_transform())
        .expect("begin write_back");
    source
        .begin(all, false, SampleContent::Prediction)
        .expect("prediction begin");
    let after_pred = source.cache_stats();
    assert_eq!(after_pred.cached_blocks, 0);
    assert_eq!(after_pred.cached_bytes, 0);
}

#[test]
fn restricted_subwaves_hit_complete_full_band_cache_and_skip_partial_full_band() {
    use crate::counting_heap::synthetic_observation::two_window_observation;

    let root = tempfile::tempdir().expect("tempdir");
    let ms = two_window_observation(root.path(), 4);
    let req = base_request(json!({
        "vis": ms,
        "imagename": root.path().join("superset"),
        "imsize": 128,
        "cell": format!("{CELL_ARCSEC}arcsec"),
        "specmode": "cube",
        "weighting": "natural",
        "niter": 10,
    }));
    let ctx = crate::RunContext {
        host: HOST,
        ..context(ResourcePolicy::Explicit {
            workers: 2,
            memory: 4 << 30,
        })
    };
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) =
        crate::compile_run(&req, &ctx, &resolved).expect("compile");
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )
    .expect("route");
    let casa_imaging_model::ReconstructionBasis::ChannelLocal { channels } =
        problem.reconstruction().basis()
    else {
        panic!("expected ChannelLocal cube basis");
    };
    let count = channels as u32;
    assert!(count >= 4, "expected multi-plane cube: {count}");
    let all = PlaneRange::new(0, count);
    let lo = PlaneRange::new(0, count / 2);
    let hi = PlaneRange::new(count / 2, count);

    let drain = |src: &mut ObservationSource<'_>,
                 blk: &mut NativeBlock,
                 planes: PlaneRange,
                 restrict: bool| {
        src.begin(planes, restrict, SampleContent::Visibilities)
            .expect("begin");
        let mut rows = Vec::new();
        let mut shared_count = 0usize;
        let mut total = 0usize;
        while src.fill(blk).expect("fill") {
            if blk.is_shared_payload() {
                shared_count += 1;
            }
            total += 1;
            let ch = blk.channels();
            let corr = blk.correlations();
            for row in 0..blk.len() {
                let h = blk.header(row);
                let r = blk.row(0, row);
                rows.push((
                    blk.partition(),
                    h.field_row,
                    h.context.time_s.to_bits(),
                    r.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>(),
                    r.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>(),
                    r.weights
                        .to_vec(ch, corr)
                        .into_iter()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>(),
                    r.flags.to_vec(),
                ));
            }
        }
        (rows, shared_count, total)
    };

    // Part 1: Complete full-band entry -> restricted sub-waves hit zero-copy!
    let mut source = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        crate::imaging::plane_bounds(&problem),
        false,
    );
    let mut spare =
        casa_imaging_runtime::free_memory(&native.runtime.host, &native.runtime.resource_policy);
    source
        .admit_cache(
            &native.runtime.host,
            &native.runtime.resource_policy,
            spare / 2,
            &mut spare,
        )
        .expect("admit cache");
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    let (full_rows, _, full_blocks) = drain(&mut source, &mut block, all, false);
    let after_full = source.cache_stats();
    assert_eq!(after_full.entries, 1);
    assert_eq!(after_full.hits, 0);
    assert_eq!(after_full.misses, 1);
    assert_eq!(after_full.ms_blocks_packed, full_blocks);

    for sub in [lo, hi] {
        let (sub_rows, sub_shared, sub_blocks) = drain(&mut source, &mut block, sub, true);
        assert_eq!(sub_blocks, full_blocks);
        assert_eq!(
            sub_shared, full_blocks,
            "superset hit must replay zero-copy"
        );
        assert_eq!(sub_rows, full_rows, "superset replay must be bit-identical");
    }
    let after_subs = source.cache_stats();
    assert_eq!(after_subs.hits, 2);
    assert_eq!(after_subs.misses, 1);
    assert_eq!(after_subs.entries, 1);
    assert_eq!(after_subs.ms_blocks_packed, full_blocks);

    // Part 2: Partial full-band entry -> restricted sub-wave MUST NOT reuse the
    // partial prefix (whose resume window/time may belong to an excluded partition).
    let first_block_bytes = {
        let mut probe = ObservationSource::new(
            &problem,
            &admitted.value,
            count,
            crate::imaging::plane_bounds(&problem),
            false,
        );
        let mut blk = NativeBlock::with_layout(probe.maximum_block_layout());
        probe
            .begin(all, false, SampleContent::Visibilities)
            .expect("probe");
        assert!(probe.fill(&mut blk).expect("first block"));
        CompactBlockPayload::estimate_bytes(&blk)
    };
    let resume_bytes = admitted
        .value
        .stores
        .iter()
        .map(|s| s.observation().catalogue().fields.len())
        .max()
        .unwrap_or(0)
        * size_of::<u64>();
    assert!(full_blocks >= 2, "expected >=2 blocks across two windows");
    let partial_budget = first_block_bytes + 512 + resume_bytes;
    assert!(partial_budget < after_full.cached_bytes);

    let mut partial_src = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        crate::imaging::plane_bounds(&problem),
        false,
    );
    partial_src.set_cache_for_test(partial_budget, true, resume_bytes);
    let mut pblk = NativeBlock::with_layout(partial_src.maximum_block_layout());
    let _ = drain(&mut partial_src, &mut pblk, all, false);
    let after_partial = partial_src.cache_stats();
    assert_eq!(after_partial.entries, 1);
    assert!(after_partial.cached_blocks > 0 && after_partial.cached_blocks < full_blocks);

    // Reference restricted `hi` traversal with cache disabled.
    let mut uncached = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        crate::imaging::plane_bounds(&problem),
        false,
    );
    let mut ublk = NativeBlock::with_layout(uncached.maximum_block_layout());
    let (expected_hi, _, _) = drain(&mut uncached, &mut ublk, hi, true);
    let (actual_hi, _, _) = drain(&mut partial_src, &mut pblk, hi, true);
    assert_eq!(
        partial_src.cache_stats().hits,
        0,
        "restricted sub-wave must not superset-hit a partial full-band entry"
    );
    assert_eq!(actual_hi, expected_hi);
}
