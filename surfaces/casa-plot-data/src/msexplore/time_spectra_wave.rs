// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-read double-buffered wave execution and parallel `local_group`
//! scatter for direct unbounded-time PlotMS streaming.

use std::collections::HashMap;

use casa_core::{Complex32, Complex64};
use casa_mstransform::{WeightKind, weight_from_sigma};
use rayon::prelude::*;

use super::time_spectra::{StreamCtx, accumulate_fallback_block, accumulate_packed_block};
use super::time_spectra_columns::{BlockVis, PackedVis, RowFlags, RowWeightBufs, Shape};
use super::time_spectra_direct::{DirectPlan, PanelSlicePlan};
use super::time_spectra_spectral::{BatchSums, FrameConversionCache, GroupSpectralAcc};
use super::{MsAxis, VisibilityColumnProjection};

pub(super) const TIME_SUM_SOA32_BASE_BYTES: usize = 12;

/// Structure-of-arrays float32 time accumulator matching `Option<TimeProjection>`
/// with `projection == None` in 12.125 B/cell (vs 16 B/cell AoS `TimeSum32` and
/// 32 B/cell `Option<TimeProjection>`).
///
/// Each group occupies `row_stride` contiguous slots in `sum_re`, `sum_im`, and
/// `weight`, plus `bit_stride = row_stride.div_ceil(8)` bytes in `present`.
pub(super) struct TimeSumSoa32 {
    pub(super) sum_re: Vec<f32>,
    pub(super) sum_im: Vec<f32>,
    pub(super) weight: Vec<f32>,
    pub(super) present: Vec<u8>,
    pub(super) row_stride: usize,
    pub(super) bit_stride: usize,
}

/// Disjoint mutable shard view over a contiguous range of `TimeSumSoa32` groups.
pub(super) struct TimeSumSoa32Mut<'a> {
    pub(super) sum_re: &'a mut [f32],
    pub(super) sum_im: &'a mut [f32],
    pub(super) weight: &'a mut [f32],
    pub(super) present: &'a mut [u8],
    pub(super) row_stride: usize,
    pub(super) bit_stride: usize,
}

#[inline]
pub(super) fn project_complex32_axis(axis: MsAxis, re: f32, im: f32) -> f64 {
    let (re64, im64) = (f64::from(re), f64::from(im));
    if axis == MsAxis::Amplitude {
        // Finite f32 squares lie well within f64 normal range (~1e-90..1e77);
        // match `VisibilityColumnProjection::vector_axis_value`'s f32 result.
        let r2 = re64 * re64 + im64 * im64;
        if r2.is_finite() {
            return f64::from(r2.sqrt() as f32);
        }
    }
    VisibilityColumnProjection::vector_axis_value(axis, Complex64::new(re64, im64))
}

impl TimeSumSoa32 {
    pub(super) fn new(groups: usize, row_stride: usize) -> Self {
        let cells = groups * row_stride;
        let bit_stride = row_stride.div_ceil(8);
        Self {
            sum_re: vec![0.0; cells],
            sum_im: vec![0.0; cells],
            weight: vec![0.0; cells],
            present: vec![0u8; groups * bit_stride],
            row_stride,
            bit_stride,
        }
    }

    #[inline]
    pub(super) fn group_byte_size(row_stride: usize) -> Option<usize> {
        row_stride
            .checked_mul(TIME_SUM_SOA32_BASE_BYTES)?
            .checked_add(row_stride.div_ceil(8))
    }

    /// Maximum number of `TimeSumSoa32` cells fitting within `byte_budget`,
    /// derived from [`Self::group_byte_size`] for 8-cell bitmask blocks.
    #[inline]
    pub(super) fn cell_budget_for_bytes(byte_budget: usize) -> usize {
        let block_bytes =
            Self::group_byte_size(8).expect("8-cell TimeSumSoa32 block fits in usize");
        ((byte_budget / block_bytes) * 8).max(1)
    }

    pub(super) fn as_mut_view(&mut self) -> TimeSumSoa32Mut<'_> {
        TimeSumSoa32Mut {
            sum_re: &mut self.sum_re,
            sum_im: &mut self.sum_im,
            weight: &mut self.weight,
            present: &mut self.present,
            row_stride: self.row_stride,
            bit_stride: self.bit_stride,
        }
    }

    #[inline]
    pub(super) fn push_cell(&mut self, group: usize, cell: usize, value: Complex32, weight: f32) {
        let p_idx = group * self.bit_stride + (cell >> 3);
        let bit = 1u8 << (cell & 7);
        let idx = group * self.row_stride + cell;
        let wr = value.re * weight;
        let wi = value.im * weight;
        if (self.present[p_idx] & bit) != 0 {
            self.sum_re[idx] += wr;
            self.sum_im[idx] += wi;
            self.weight[idx] += weight;
        } else {
            self.sum_re[idx] = wr;
            self.sum_im[idx] = wi;
            self.weight[idx] = weight;
            self.present[p_idx] |= bit;
        }
    }

    #[inline]
    pub(super) fn project_cell(&self, group: usize, cell: usize, axis: MsAxis) -> Option<f64> {
        let p_byte = self.present[group * self.bit_stride + (cell >> 3)];
        if (p_byte & (1u8 << (cell & 7))) == 0 {
            return None;
        }
        let idx = group * self.row_stride + cell;
        let (mut re, mut im) = (self.sum_re[idx], self.sum_im[idx]);
        let w = self.weight[idx];
        // AveragingTvi2 keeps the accumulated value for a nonpositive weight.
        if w > 0.0 {
            re /= w;
            im /= w;
        }
        Some(project_complex32_axis(axis, re, im))
    }
}

impl<'a> TimeSumSoa32Mut<'a> {
    #[inline]
    fn group_slices_mut(
        &mut self,
        rel_group: usize,
    ) -> (&mut [f32], &mut [f32], &mut [f32], &mut [u8]) {
        let r0 = rel_group * self.row_stride;
        let r1 = r0 + self.row_stride;
        let p0 = rel_group * self.bit_stride;
        let p1 = p0 + self.bit_stride;
        (
            &mut self.sum_re[r0..r1],
            &mut self.sum_im[r0..r1],
            &mut self.weight[r0..r1],
            &mut self.present[p0..p1],
        )
    }

    fn split_shards_mut(self, groups_per: usize) -> Vec<TimeSumSoa32Mut<'a>> {
        let row_stride = self.row_stride;
        let bit_stride = self.bit_stride;
        let val_chunk = groups_per * row_stride;
        let bit_chunk = groups_per * bit_stride;
        self.sum_re
            .chunks_mut(val_chunk)
            .zip(self.sum_im.chunks_mut(val_chunk))
            .zip(self.weight.chunks_mut(val_chunk))
            .zip(self.present.chunks_mut(bit_chunk))
            .map(|(((sum_re, sum_im), weight), present)| TimeSumSoa32Mut {
                sum_re,
                sum_im,
                weight,
                present,
                row_stride,
                bit_stride,
            })
            .collect()
    }
}

#[inline]
fn push_chunk8_unflagged(
    sum_re: &mut [f32],
    sum_im: &mut [f32],
    weight: &mut [f32],
    pres: &mut u8,
    d: &[Complex32],
    w: [f32; 8],
) {
    let p = *pres;
    if p == 0xFF {
        for k in 0..8 {
            let wt = w[k];
            sum_re[k] += d[k].re * wt;
            sum_im[k] += d[k].im * wt;
            weight[k] += wt;
        }
    } else if p == 0x00 {
        for k in 0..8 {
            let wt = w[k];
            sum_re[k] = d[k].re * wt;
            sum_im[k] = d[k].im * wt;
            weight[k] = wt;
        }
        *pres = 0xFF;
    } else {
        for k in 0..8 {
            let bit = 1u8 << k;
            let wt = w[k];
            let wr = d[k].re * wt;
            let wi = d[k].im * wt;
            if (p & bit) != 0 {
                sum_re[k] += wr;
                sum_im[k] += wi;
                weight[k] += wt;
            } else {
                sum_re[k] = wr;
                sum_im[k] = wi;
                weight[k] = wt;
            }
        }
        *pres = 0xFF;
    }
}

#[inline]
fn push_direct_single_slice_bits(
    dst: &mut TimeSumSoa32Mut<'_>,
    rel_group: usize,
    d_row: &[Complex32],
    f_bits: &[u8],
    len: usize,
    weight_chunk: impl Fn(usize) -> [f32; 8],
    weight_one: impl Fn(usize) -> f32,
) -> bool {
    let (sum_re, sum_im, weight, present) = dst.group_slices_mut(rel_group);
    let mut contributed = false;
    let mut i = 0usize;
    while i + 8 <= len {
        let fb = f_bits[i >> 3];
        if fb == 0x00 {
            contributed = true;
            push_chunk8_unflagged(
                &mut sum_re[i..i + 8],
                &mut sum_im[i..i + 8],
                &mut weight[i..i + 8],
                &mut present[i >> 3],
                &d_row[i..i + 8],
                weight_chunk(i),
            );
        } else if fb != 0xFF {
            let mut p = present[i >> 3];
            let mut clear = !fb;
            while clear != 0 {
                let k = clear.trailing_zeros() as usize;
                clear &= clear - 1;
                contributed = true;
                let bit = 1u8 << k;
                let idx = i + k;
                let wt = weight_one(idx);
                let wr = d_row[idx].re * wt;
                let wi = d_row[idx].im * wt;
                if (p & bit) != 0 {
                    sum_re[idx] += wr;
                    sum_im[idx] += wi;
                    weight[idx] += wt;
                } else {
                    sum_re[idx] = wr;
                    sum_im[idx] = wi;
                    weight[idx] = wt;
                    p |= bit;
                }
            }
            present[i >> 3] = p;
        }
        i += 8;
    }
    while i < len {
        if ((f_bits[i >> 3] >> (i & 7)) & 1) == 0 {
            contributed = true;
            let p_idx = i >> 3;
            let bit = 1u8 << (i & 7);
            let wt = weight_one(i);
            let wr = d_row[i].re * wt;
            let wi = d_row[i].im * wt;
            if (present[p_idx] & bit) != 0 {
                sum_re[i] += wr;
                sum_im[i] += wi;
                weight[i] += wt;
            } else {
                sum_re[i] = wr;
                sum_im[i] = wi;
                weight[i] = wt;
                present[p_idx] |= bit;
            }
        }
        i += 1;
    }
    contributed
}

#[inline]
fn push_direct_single_slice_bool(
    dst: &mut TimeSumSoa32Mut<'_>,
    rel_group: usize,
    d_row: &[Complex32],
    f_row: &[bool],
    len: usize,
    weight_chunk: impl Fn(usize) -> [f32; 8],
    weight_one: impl Fn(usize) -> f32,
) -> bool {
    let (sum_re, sum_im, weight, present) = dst.group_slices_mut(rel_group);
    let mut contributed = false;
    let mut i = 0usize;
    while i + 8 <= len {
        let mask = u64::from_ne_bytes([
            u8::from(f_row[i]),
            u8::from(f_row[i + 1]),
            u8::from(f_row[i + 2]),
            u8::from(f_row[i + 3]),
            u8::from(f_row[i + 4]),
            u8::from(f_row[i + 5]),
            u8::from(f_row[i + 6]),
            u8::from(f_row[i + 7]),
        ]);
        if mask == 0 {
            contributed = true;
            push_chunk8_unflagged(
                &mut sum_re[i..i + 8],
                &mut sum_im[i..i + 8],
                &mut weight[i..i + 8],
                &mut present[i >> 3],
                &d_row[i..i + 8],
                weight_chunk(i),
            );
        } else if mask != 0x0101_0101_0101_0101 {
            let mut p = present[i >> 3];
            for k in 0..8 {
                if !f_row[i + k] {
                    contributed = true;
                    let bit = 1u8 << k;
                    let wt = weight_one(i + k);
                    let wr = d_row[i + k].re * wt;
                    let wi = d_row[i + k].im * wt;
                    if (p & bit) != 0 {
                        sum_re[i + k] += wr;
                        sum_im[i + k] += wi;
                        weight[i + k] += wt;
                    } else {
                        sum_re[i + k] = wr;
                        sum_im[i + k] = wi;
                        weight[i + k] = wt;
                        p |= bit;
                    }
                }
            }
            present[i >> 3] = p;
        }
        i += 8;
    }
    while i < len {
        if !f_row[i] {
            contributed = true;
            let p_idx = i >> 3;
            let bit = 1u8 << (i & 7);
            let wt = weight_one(i);
            let wr = d_row[i].re * wt;
            let wi = d_row[i].im * wt;
            if (present[p_idx] & bit) != 0 {
                sum_re[i] += wr;
                sum_im[i] += wi;
                weight[i] += wt;
            } else {
                sum_re[i] = wr;
                sum_im[i] = wi;
                weight[i] = wt;
                present[p_idx] |= bit;
            }
        }
        i += 1;
    }
    contributed
}

#[inline]
fn push_direct_single_slice(
    dst: &mut TimeSumSoa32Mut<'_>,
    rel_group: usize,
    d_row: &[Complex32],
    f_row: RowFlags<'_>,
    len: usize,
    weight_chunk: impl Fn(usize) -> [f32; 8],
    weight_one: impl Fn(usize) -> f32,
) -> bool {
    match f_row {
        RowFlags::Bits(bits) => push_direct_single_slice_bits(
            dst,
            rel_group,
            d_row,
            bits,
            len,
            weight_chunk,
            weight_one,
        ),
        RowFlags::Bool(bools) => push_direct_single_slice_bool(
            dst,
            rel_group,
            d_row,
            bools,
            len,
            weight_chunk,
            weight_one,
        ),
    }
}

fn push_direct_single_scalar_corr(
    dst: &mut TimeSumSoa32Mut<'_>,
    rel_group: usize,
    d_row: &[Complex32],
    f_row: RowFlags<'_>,
    len: usize,
    weights: &[f32],
    n_corr: usize,
) -> bool {
    match n_corr {
        1 => {
            let w0 = weights[0];
            let w8 = [w0; 8];
            push_direct_single_slice(dst, rel_group, d_row, f_row, len, |_| w8, |_| w0)
        }
        2 => {
            let w = [weights[0], weights[1]];
            let w8 = [w[0], w[1], w[0], w[1], w[0], w[1], w[0], w[1]];
            push_direct_single_slice(dst, rel_group, d_row, f_row, len, |_| w8, |idx| w[idx & 1])
        }
        4 => {
            let w = [weights[0], weights[1], weights[2], weights[3]];
            let w8 = [w[0], w[1], w[2], w[3], w[0], w[1], w[2], w[3]];
            push_direct_single_slice(dst, rel_group, d_row, f_row, len, |_| w8, |idx| w[idx & 3])
        }
        _ => push_direct_single_slice(
            dst,
            rel_group,
            d_row,
            f_row,
            len,
            |i| std::array::from_fn(|k| weights[(i + k) % n_corr]),
            |idx| weights[idx % n_corr],
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn push_direct_single_identity_row(
    dst: &mut TimeSumSoa32Mut<'_>,
    rel_group: usize,
    d_row: &[Complex32],
    f_row: RowFlags<'_>,
    n_corr: usize,
    n_chan: usize,
    kind: WeightKind,
    w_row: Option<&[f32]>,
    s_row: Option<&[f32]>,
    cal: &[f32],
    obs: &[f32],
) -> bool {
    let len = n_corr * n_chan;
    match (kind, w_row, s_row) {
        (WeightKind::Unit, _, _) => {
            push_direct_single_slice(dst, rel_group, d_row, f_row, len, |_| [1.0; 8], |_| 1.0)
        }
        (WeightKind::Calibrated, Some(ws), _) => push_direct_single_slice(
            dst,
            rel_group,
            d_row,
            f_row,
            len,
            |i| ws[i..i + 8].try_into().expect("8 weights"),
            |idx| ws[idx],
        ),
        (WeightKind::Calibrated, None, _) if n_corr > 0 => {
            push_direct_single_scalar_corr(dst, rel_group, d_row, f_row, len, cal, n_corr)
        }
        (WeightKind::Observed, _, Some(ss)) => push_direct_single_slice(
            dst,
            rel_group,
            d_row,
            f_row,
            len,
            |i| std::array::from_fn(|k| weight_from_sigma(ss[i + k])),
            |idx| weight_from_sigma(ss[idx]),
        ),
        (WeightKind::Observed, _, None) if n_corr > 0 => {
            push_direct_single_scalar_corr(dst, rel_group, d_row, f_row, len, obs, n_corr)
        }
        _ => false,
    }
}

type LoadedDdChunk = (usize, Vec<(usize, usize)>, BlockVis);

fn slice_group_count(sl: &PanelSlicePlan, ds: usize) -> usize {
    sl.dd_counts
        .iter()
        .find(|&&(k, _)| k == ds)
        .expect("dd count present")
        .1
}

/// Scatter one decoded packed `DirectSingle` block into disjoint `local_group`
/// shards in parallel, preserving exact ascending row order per group.
fn scatter_direct_single_packed(
    ctx: &StreamCtx<'_>,
    vis: &PackedVis,
    rows_and_groups: &[(usize, usize)],
    targets: Vec<(TimeSumSoa32Mut<'_>, usize, usize)>,
) -> Result<(), String> {
    let row_stride = vis.n_corr * vis.n_chan;
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let total_groups: usize = targets.iter().map(|(_, _, n)| *n).sum();
    let n_threads = rayon::current_num_threads().max(1);
    let target_shards = (n_threads * 2).min(total_groups.max(1));
    let mut shards: Vec<(TimeSumSoa32Mut<'_>, usize, usize)> = Vec::new();
    for (slots, base_lg, n_groups) in targets {
        if n_groups == 0 {
            continue;
        }
        let want = ((n_groups * target_shards) / total_groups.max(1)).clamp(1, n_groups);
        let groups_per = n_groups.div_ceil(want);
        let mut g_off = 0usize;
        for shard in slots.split_shards_mut(groups_per) {
            let chunk_groups = shard.sum_re.len() / row_stride;
            shards.push((shard, base_lg + g_off, chunk_groups));
            g_off += chunk_groups;
        }
    }
    shards.sort_unstable_by_key(|&(_, base, _)| base);
    let boundaries: Vec<usize> = shards.iter().map(|&(_, base, _)| base).collect();
    let mut buckets: Vec<Vec<(usize, usize)>> = vec![Vec::new(); shards.len()];
    for &(r_idx, abs_lg) in rows_and_groups {
        let pos = boundaries.partition_point(|&b| b <= abs_lg);
        if pos > 0 {
            let s_idx = pos - 1;
            let (_, base, count) = shards[s_idx];
            if abs_lg < base + count {
                buckets[s_idx].push((r_idx, abs_lg - base));
            }
        }
    }
    let scatter_one = |(mut slots, _, _): (TimeSumSoa32Mut<'_>, usize, usize),
                       pairs: &[(usize, usize)]|
     -> Result<(), String> {
        if pairs.is_empty() {
            return Ok(());
        }
        let mut row_w = RowWeightBufs::default();
        for &(r_idx, rel_lg) in pairs {
            row_w.load(vis, r_idx)?;
            let r_base = r_idx * row_stride;
            push_direct_single_identity_row(
                &mut slots,
                rel_lg,
                &d_slice[r_base..r_base + row_stride],
                vis.flags.row_flags(r_idx),
                vis.n_corr,
                vis.n_chan,
                ctx.data_weight_kind,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                s_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
                &row_w.observed,
            );
        }
        Ok(())
    };
    if shards.len() <= 1 || rows_and_groups.len() <= 8 {
        for (shard, pairs) in shards.into_iter().zip(buckets.iter()) {
            scatter_one(shard, pairs)?;
        }
        return Ok(());
    }
    shards
        .into_par_iter()
        .zip(buckets.par_iter())
        .try_for_each(|(shard, pairs)| scatter_one(shard, pairs))
}

fn scatter_wave_chunk(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    slices: &[PanelSlicePlan],
    dd_slice_ids: &HashMap<usize, Vec<usize>>,
    slice_sums: &mut [HashMap<usize, BatchSums>],
    loaded: Vec<LoadedDdChunk>,
) -> Result<(), String> {
    for (ds, pairs, vis) in loaded {
        let d = dp.dd_meta[ds].0;
        let sh = &shapes[&d];
        let owners = &dd_slice_ids[&ds];
        let fast_direct = sh.is_identity_layout
            && ctx.derived.is_none()
            && !ctx.use_operands
            && !ctx.use_time_channel
            && ctx.bins.is_none()
            && !ctx.spectral.need_freq_transform
            && ctx.use_time_projection;
        match vis {
            BlockVis::Packed(packed) if fast_direct => {
                let mut targets: Vec<(TimeSumSoa32Mut<'_>, usize, usize)> = Vec::new();
                let mut rest = &mut *slice_sums;
                let mut prev = 0usize;
                for &si in owners {
                    let (_skip, tail) = rest.split_at_mut(si - prev);
                    let (head, after) = tail.split_first_mut().expect("slice index");
                    rest = after;
                    prev = si + 1;
                    let base_lg = slices[si].dd_base[&ds];
                    let n_groups = slice_group_count(&slices[si], ds);
                    let slots = head
                        .get_mut(&ds)
                        .expect("sum")
                        .direct_single_mut()
                        .expect("DirectSingle");
                    targets.push((slots, base_lg, n_groups));
                }
                scatter_direct_single_packed(ctx, &packed, &pairs, targets)?;
            }
            BlockVis::Packed(packed) => {
                let mut by_owner: Vec<Vec<(usize, usize)>> = vec![Vec::new(); owners.len()];
                for &(r_idx, abs_lg) in &pairs {
                    for (oi, &si) in owners.iter().enumerate() {
                        let base = slices[si].dd_base[&ds];
                        let count = slice_group_count(&slices[si], ds);
                        if abs_lg >= base && abs_lg < base + count {
                            by_owner[oi].push((r_idx, abs_lg - base));
                            break;
                        }
                    }
                }
                let mut target_sums: Vec<&mut BatchSums> = Vec::new();
                let mut rest = &mut *slice_sums;
                let mut prev = 0usize;
                for &si in owners {
                    let (_skip, tail) = rest.split_at_mut(si - prev);
                    let (head, after) = tail.split_first_mut().expect("slice index");
                    rest = after;
                    prev = si + 1;
                    target_sums.push(head.get_mut(&ds).expect("sum"));
                }
                target_sums
                    .into_par_iter()
                    .zip(by_owner.par_iter())
                    .try_for_each(|(sums, sub_pairs)| {
                        if sub_pairs.is_empty() {
                            return Ok::<_, String>(());
                        }
                        let mut row_w = RowWeightBufs::default();
                        let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
                        let mut spec_acc = GroupSpectralAcc::None;
                        let (mut uvws, mut buf_tracker, mut no_gt) = (None, None, None);
                        accumulate_packed_block(
                            ctx,
                            sh,
                            sub_pairs,
                            &packed,
                            None,
                            &mut row_w,
                            sums,
                            &mut uvws,
                            &mut frame_cache,
                            &mut spec_acc,
                            &mut buf_tracker,
                            &mut no_gt,
                        )?;
                        Ok(())
                    })?;
            }
            BlockVis::Fallback { rows: fb_rows } => {
                let mut fb_w = Vec::new();
                let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
                let mut spec_acc = GroupSpectralAcc::None;
                let (mut uvws, mut buf_tracker, mut no_gt) = (None, None, None);
                for &si in owners {
                    let base = slices[si].dd_base[&ds];
                    let count = slice_group_count(&slices[si], ds);
                    let mut sub_rows = Vec::new();
                    let mut sub_pairs = Vec::new();
                    for &(r_idx, abs_lg) in &pairs {
                        if abs_lg >= base && abs_lg < base + count {
                            sub_rows.push(fb_rows[r_idx]);
                            sub_pairs.push((0, abs_lg - base));
                        }
                    }
                    if sub_pairs.is_empty() {
                        continue;
                    }
                    let sums = slice_sums[si].get_mut(&ds).expect("sum");
                    accumulate_fallback_block(
                        ctx,
                        sh,
                        &sub_pairs,
                        &sub_rows,
                        None,
                        &mut fb_w,
                        sums,
                        &mut uvws,
                        &mut frame_cache,
                        &mut spec_acc,
                        &mut buf_tracker,
                        &mut no_gt,
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// Read every row chunk of `wave_entries` ONCE (double-buffered against compute)
/// and scatter each decoded block across all active slices in `slices`.
pub(super) fn execute_wave_single_read(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    slices: &[PanelSlicePlan],
    wave_entries: &[(usize, usize, usize)],
) -> Result<Vec<HashMap<usize, BatchSums>>, String> {
    let mut slice_sums: Vec<HashMap<usize, BatchSums>> = slices
        .iter()
        .map(|sl| {
            sl.dd_counts
                .iter()
                .map(|&(ds, count)| {
                    let d = dp.dd_meta[ds].0;
                    let sh = &shapes[&d];
                    (
                        ds,
                        BatchSums::new(
                            ctx.batches_cfg(),
                            &sh.spectral,
                            sh.correlations.len(),
                            count,
                        ),
                    )
                })
                .collect()
        })
        .collect();
    let mut active_dds: Vec<usize> = slices
        .iter()
        .flat_map(|sl| sl.dds.iter().copied())
        .collect();
    active_dds.sort_unstable();
    active_dds.dedup();
    let mut dd_slice_ids: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut dd_group_ranges: HashMap<usize, Vec<(usize, usize)>> = HashMap::new();
    for &ds in &active_dds {
        let mut owners = Vec::new();
        let mut ranges = Vec::new();
        for (si, sl) in slices.iter().enumerate() {
            if let Some(&base) = sl.dd_base.get(&ds) {
                owners.push(si);
                ranges.push((base, base + slice_group_count(sl, ds)));
            }
        }
        dd_slice_ids.insert(ds, owners);
        dd_group_ranges.insert(ds, ranges);
    }

    let read_chunk_dds = |chunk: &[(usize, usize, usize)],
                          flag_session: &mut casa_tables::TileReadSession|
     -> Result<Vec<LoadedDdChunk>, String> {
        type DdRowBucket = (Vec<usize>, Vec<(usize, usize)>);
        let mut by_dd: HashMap<usize, DdRowBucket> = active_dds
            .iter()
            .map(|&ds| (ds, (Vec::new(), Vec::new())))
            .collect();
        for &(row_idx, ds, abs_lg) in chunk {
            let Some(ranges) = dd_group_ranges.get(&ds) else {
                continue;
            };
            if !ranges.iter().any(|&(lo, hi)| abs_lg >= lo && abs_lg < hi) {
                continue;
            }
            let (rows, pairs) = by_dd.get_mut(&ds).expect("active dd");
            let r_idx = rows.len();
            rows.push(row_idx);
            pairs.push((r_idx, abs_lg));
        }
        let mut out = Vec::new();
        for &ds in &active_dds {
            let (rows, pairs) = by_dd.remove(&ds).expect("active dd");
            if rows.is_empty() {
                continue;
            }
            let d = dp.dd_meta[ds].0;
            let sh = &shapes[&d];
            let vis = BlockVis::read(
                ctx.ms,
                ctx.block_cols,
                &rows,
                sh.ncorr,
                sh.nchan,
                flag_session,
            )?;
            out.push((ds, pairs, vis));
        }
        Ok(out)
    };

    if wave_entries.len() <= dp.chunk_rows {
        let mut flag_session = casa_tables::TileReadSession::new();
        for chunk in wave_entries.chunks(dp.chunk_rows) {
            scatter_wave_chunk(
                ctx,
                shapes,
                dp,
                slices,
                &dd_slice_ids,
                &mut slice_sums,
                read_chunk_dds(chunk, &mut flag_session)?,
            )?;
        }
        return Ok(slice_sums);
    }
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = scope.spawn(move || {
            let mut flag_session = casa_tables::TileReadSession::new();
            for chunk in wave_entries.chunks(dp.chunk_rows) {
                let item = read_chunk_dds(chunk, &mut flag_session);
                let stop = item.is_err();
                if tx.send(item).is_err() || stop {
                    return;
                }
            }
        });
        let mut status = Ok(());
        for item in rx {
            match item {
                Ok(loaded) => {
                    if let Err(err) = scatter_wave_chunk(
                        ctx,
                        shapes,
                        dp,
                        slices,
                        &dd_slice_ids,
                        &mut slice_sums,
                        loaded,
                    ) {
                        status = Err(err);
                        break;
                    }
                }
                Err(err) => {
                    status = Err(err);
                    break;
                }
            }
        }
        let _ = reader.join();
        status.map(|()| slice_sums)
    })
}

/// Iterate `rows` in `chunk_rows`-sized slices, loading the four scalar
/// metadata columns (`DATA_DESC_ID`, `FLAG_ROW`, `ANTENNA1`, `ANTENNA2`) once
/// per chunk.
pub(super) fn for_each_meta_chunk(
    table: &casa_tables::Table,
    rows: &[usize],
    chunk_rows: usize,
    mut f: impl FnMut(usize, &[usize], &[i32], &[bool], &[i32], &[i32]) -> Result<(), String>,
) -> Result<(), String> {
    for (ci, chunk) in rows.chunks(chunk_rows).enumerate() {
        let ids = super::selected_i32_values(table, "DATA_DESC_ID", chunk)?;
        let flags = super::selected_bool_values(table, "FLAG_ROW", chunk)?;
        let ant1 = super::selected_i32_values(table, "ANTENNA1", chunk)?;
        let ant2 = super::selected_i32_values(table, "ANTENNA2", chunk)?;
        f(ci * chunk_rows, chunk, &ids, &flags, &ant1, &ant2)?;
    }
    Ok(())
}

/// Return non-empty group indices stably grouped by ascending panel id.
pub(super) fn order_groups_by_panel(group_count: &[u32], group_panel: &[i32]) -> Vec<usize> {
    let mut panel_ids: Vec<i32> = group_count
        .iter()
        .zip(group_panel)
        .filter_map(|(&cnt, &p)| (cnt > 0).then_some(p))
        .collect();
    panel_ids.sort_unstable();
    panel_ids.dedup();
    let pos = |p: i32| panel_ids.binary_search(&p).expect("present");
    let mut counts = vec![0usize; panel_ids.len()];
    for (&cnt, &panel) in group_count.iter().zip(group_panel) {
        if cnt > 0 {
            counts[pos(panel)] += 1;
        }
    }
    let mut cursor = vec![0usize; panel_ids.len()];
    let mut total = 0usize;
    for (dst, &c) in cursor.iter_mut().zip(&counts) {
        *dst = total;
        total += c;
    }
    let mut ordered = vec![0usize; total];
    for (g, (&cnt, &panel)) in group_count.iter().zip(group_panel).enumerate() {
        if cnt > 0 {
            let pi = pos(panel);
            ordered[cursor[pi]] = g;
            cursor[pi] += 1;
        }
    }
    ordered
}

/// Project one `TimeSumSoa32` scope for `MsAxis::Channel` directly into packed
/// LE `(x, y)` pairs while updating `update_bounds`-equivalent extrema.
#[allow(clippy::too_many_arguments)]
pub(super) fn project_direct_single_channel_scope(
    soa: &TimeSumSoa32,
    sh: &Shape,
    local_group: usize,
    axis: MsAxis,
    out: &mut Vec<[u8; 16]>,
    x_lo: &mut f64,
    x_hi: &mut f64,
    y_lo: &mut f64,
    y_hi: &mut f64,
) {
    let nc = sh.correlations.len();
    let val_base = local_group * soa.row_stride;
    let pres_base = local_group * soa.bit_stride;
    let mut cell = 0usize;
    for bin in &sh.spectral.bins {
        let xr = bin.display_channel() as f64;
        let xs_bytes = xr.to_le_bytes();
        let mut ci_hit = false;
        for _ki in 0..nc {
            let p_byte = soa.present[pres_base + (cell >> 3)];
            if (p_byte & (1u8 << (cell & 7))) != 0 {
                let idx = val_base + cell;
                let (mut re, mut im) = (soa.sum_re[idx], soa.sum_im[idx]);
                let w = soa.weight[idx];
                if w > 0.0 {
                    re /= w;
                    im /= w;
                }
                let val = project_complex32_axis(axis, re, im);
                let mut pair = [0u8; 16];
                pair[..8].copy_from_slice(&xs_bytes);
                pair[8..].copy_from_slice(&val.to_le_bytes());
                out.push(pair);
                if val.is_finite() {
                    *y_lo = y_lo.min(val);
                    *y_hi = y_hi.max(val);
                }
                ci_hit = true;
            }
            cell += 1;
        }
        if ci_hit {
            *x_lo = x_lo.min(xr);
            *x_hi = x_hi.max(xr);
        }
    }
}

/// Merge disjoint panel entry lists in ascending physical row index order so a
/// multi-panel wave reads every row chunk once sequentially.
pub(super) fn merge_wave_entries(
    panel_entries: &[Vec<(usize, usize, usize)>],
    wave: &[PanelSlicePlan],
) -> Vec<(usize, usize, usize)> {
    let total: usize = wave
        .iter()
        .map(|sl| panel_entries[sl.panel_idx].len())
        .sum();
    let mut merged = Vec::with_capacity(total);
    let all_sorted = wave
        .iter()
        .all(|sl| panel_entries[sl.panel_idx].is_sorted_by_key(|e| e.0));
    if !all_sorted {
        for sl in wave {
            merged.extend_from_slice(&panel_entries[sl.panel_idx]);
        }
        merged.sort_by_key(|e| e.0);
        return merged;
    }
    let mut cursors = vec![0usize; wave.len()];
    for _ in 0..total {
        let mut best: Option<(usize, usize)> = None;
        for (wi, sl) in wave.iter().enumerate() {
            let list = &panel_entries[sl.panel_idx];
            if let Some(entry) = list.get(cursors[wi])
                && best.is_none_or(|(_, row)| entry.0 < row)
            {
                best = Some((wi, entry.0));
            }
        }
        let (wi, _) = best.expect("remaining entry");
        let list = &panel_entries[wave[wi].panel_idx];
        merged.push(list[cursors[wi]]);
        cursors[wi] += 1;
    }
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_wave_entries_orders_rows_across_panels() {
        let mk_slice = |panel_idx: usize| PanelSlicePlan {
            panel_idx,
            scope_range: 0..1,
            acc_bytes: 16,
            dds: vec![panel_idx],
            dd_counts: vec![(panel_idx, 1)],
            dd_base: HashMap::from([(panel_idx, 0)]),
        };
        let s0 = mk_slice(0);
        let s1 = mk_slice(1);
        let s2 = mk_slice(2);
        let panel_entries = vec![
            vec![(0, 0, 0), (3, 0, 0), (8, 0, 0)],
            vec![(1, 1, 0), (4, 1, 0)],
            vec![(2, 2, 0), (5, 2, 0), (6, 2, 0)],
        ];
        let merged = merge_wave_entries(&panel_entries, &[s0.clone(), s1.clone(), s2.clone()]);
        assert_eq!(
            merged.iter().map(|e| e.0).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4, 5, 6, 8]
        );
        let unsorted = vec![
            vec![(8, 0, 0), (0, 0, 0)],
            vec![(4, 1, 0), (1, 1, 0)],
            vec![(5, 2, 0)],
        ];
        let merged_unsorted = merge_wave_entries(&unsorted, &[s0, s1, s2]);
        assert_eq!(
            merged_unsorted.iter().map(|e| e.0).collect::<Vec<_>>(),
            vec![0, 1, 4, 5, 8]
        );
    }

    #[test]
    fn time_sum_soa32_preserves_present_weight_and_phase_edges() {
        // Non-multiple-of-8 row_stride (10 cells -> bit_stride 2).
        let mut soa = TimeSumSoa32::new(2, 10);
        assert_eq!(TimeSumSoa32::group_byte_size(8), Some(97));
        assert_eq!(TimeSumSoa32::group_byte_size(10), Some(122));
        assert_eq!(
            TimeSumSoa32::cell_budget_for_bytes(128 * 1024 * 1024),
            (128 * 1024 * 1024 / 97) * 8
        );
        assert_eq!(TimeSumSoa32::cell_budget_for_bytes(0), 1);
        assert_eq!(soa.present.len(), 4);

        let d0 = vec![
            Complex32::new(3.0, 4.0),
            Complex32::new(-1.0, 0.0), // weight 0 -> (-0.0, 0.0) phase 180 deg
            Complex32::new(f32::NAN, 0.0),
            Complex32::new(1.0, 2.0),
            Complex32::new(1.0, 0.0),
            Complex32::new(2.0, 0.0),
            Complex32::new(3.0, 0.0),
            Complex32::new(4.0, 0.0),
            Complex32::new(5.0, 0.0),
            Complex32::new(6.0, 0.0),
        ];
        let f_partial = [
            false, false, false, true, false, false, false, false, true, false,
        ];
        let w_spec = [1.0_f32, 0.0, 1.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 2.0];
        {
            let mut view = soa.as_mut_view();
            assert!(push_direct_single_identity_row(
                &mut view,
                0,
                &d0,
                RowFlags::Bool(&f_partial),
                2,
                5,
                WeightKind::Calibrated,
                Some(&w_spec),
                None,
                &[],
                &[],
            ));
            // Second row unflagged -> transitions partial byte -> 0xFF.
            let f_none = [false; 10];
            assert!(push_direct_single_identity_row(
                &mut view,
                0,
                &d0,
                RowFlags::Bool(&f_none),
                2,
                5,
                WeightKind::Calibrated,
                Some(&w_spec),
                None,
                &[],
                &[],
            ));
            // Third row unflagged on group 1 -> transitions 0x00 -> 0xFF, then 0xFF -> 0xFF.
            assert!(push_direct_single_identity_row(
                &mut view,
                1,
                &d0,
                RowFlags::Bool(&f_none),
                2,
                5,
                WeightKind::Calibrated,
                None,
                None,
                &[1.0, 0.0],
                &[],
            ));
            assert!(push_direct_single_identity_row(
                &mut view,
                1,
                &d0,
                RowFlags::Bool(&f_none),
                2,
                5,
                WeightKind::Calibrated,
                None,
                None,
                &[1.0, 2.0],
                &[],
            ));
        }
        assert_eq!(soa.project_cell(0, 0, MsAxis::Amplitude), Some(5.0));
        assert_eq!(soa.project_cell(0, 1, MsAxis::Amplitude), Some(0.0));
        assert_eq!(
            soa.project_cell(0, 1, MsAxis::Phase),
            Some(VisibilityColumnProjection::vector_axis_value(
                MsAxis::Phase,
                Complex64::new(-0.0, 0.0),
            ))
        );
        assert!(soa.project_cell(0, 2, MsAxis::Amplitude).unwrap().is_nan());
        // Cell 3 flagged in row 0, present in row 1.
        assert_eq!(soa.project_cell(0, 3, MsAxis::Real), Some(1.0));
        assert_eq!(soa.project_cell(0, 3, MsAxis::Imaginary), Some(2.0));
        // Cell 8 flagged in row 0, present in row 1.
        assert_eq!(soa.project_cell(0, 8, MsAxis::Real), Some(5.0));
        // Group 1 cell 1 had weight 0 then weight 2.
        assert_eq!(soa.project_cell(1, 1, MsAxis::Real), Some(-1.0));
        assert_eq!(soa.project_cell(1, 0, MsAxis::Amplitude), Some(5.0));
        assert_eq!(soa.project_cell(1, 8, MsAxis::Real), Some(5.0));
        assert_eq!(soa.project_cell(1, 9, MsAxis::Real), Some(6.0));
        let fresh = TimeSumSoa32::new(1, 10);
        assert_eq!(fresh.project_cell(0, 0, MsAxis::Amplitude), None);
        // Verify split_shards_mut splits value and present slices in lockstep.
        let mut sharded = TimeSumSoa32::new(4, 10);
        let mut shards = sharded.as_mut_view().split_shards_mut(2);
        assert_eq!(shards.len(), 2);
        push_direct_single_identity_row(
            &mut shards[1],
            1,
            &d0,
            RowFlags::Bool(&[false; 10]),
            2,
            5,
            WeightKind::Unit,
            None,
            None,
            &[],
            &[],
        );
        assert_eq!(sharded.project_cell(3, 0, MsAxis::Amplitude), Some(5.0));
        assert_eq!(sharded.project_cell(2, 0, MsAxis::Amplitude), None);
    }

    #[test]
    fn packed_flags_bits_matches_bool_for_push_direct_single_and_uv_any_clear() {
        use super::super::ChannelBin;
        use super::super::raw_stream_helpers::uv_any_clear;
        use super::super::time_spectra_columns::PackedFlags;
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let pack = |bools: &[bool]| -> Vec<u8> {
            let mut out = vec![0u8; bools.len().div_ceil(8)];
            for (i, &b) in bools.iter().enumerate() {
                if b {
                    out[i >> 3] |= 1u8 << (i & 7);
                }
            }
            out
        };

        // 4-pol x 10-ch = 40 samples (5 bytes: covers 0x00, 0xFF, partial bytes)
        // plus 2-pol x 5-ch = 10 samples (non-multiple-of-8 tail).
        for (n_corr, n_chan) in [(4usize, 10usize), (2, 5), (1, 17), (3, 6)] {
            let len = n_corr * n_chan;
            let row_patterns: Vec<Vec<bool>> = vec![
                vec![false; len],
                vec![true; len],
                (0..len).map(|i| (i * 7 + 3) % 5 == 0).collect(),
                (0..len).map(|i| (i % 9) != 0).collect(),
            ];
            let data: Vec<Complex32> = (0..len)
                .map(|i| Complex32::new((i as f32) * 0.5 - 3.0, (i as f32) * -0.25 + 1.5))
                .collect();
            let w_spec: Vec<f32> = (0..len).map(|i| 0.5 + (i % 7) as f32).collect();
            let s_spec: Vec<f32> = (0..len).map(|i| 1.0 + (i % 5) as f32 * 0.25).collect();
            let cal: Vec<f32> = (0..n_corr).map(|c| 1.0 + c as f32).collect();
            let obs: Vec<f32> = (0..n_corr).map(|c| 0.5 + c as f32 * 0.5).collect();

            for (kind, w_opt, s_opt) in [
                (WeightKind::Unit, None, None),
                (WeightKind::Calibrated, Some(w_spec.as_slice()), None),
                (WeightKind::Calibrated, None, None),
                (WeightKind::Observed, None, Some(s_spec.as_slice())),
                (WeightKind::Observed, None, None),
            ] {
                let mut soa_bits = TimeSumSoa32::new(2, len);
                let mut soa_bool = TimeSumSoa32::new(2, len);
                for (r, pat) in row_patterns.iter().enumerate() {
                    let bits = pack(pat);
                    let group = r & 1;
                    let c_bits = push_direct_single_identity_row(
                        &mut soa_bits.as_mut_view(),
                        group,
                        &data,
                        RowFlags::Bits(&bits),
                        n_corr,
                        n_chan,
                        kind,
                        w_opt,
                        s_opt,
                        &cal,
                        &obs,
                    );
                    let c_bool = push_direct_single_identity_row(
                        &mut soa_bool.as_mut_view(),
                        group,
                        &data,
                        RowFlags::Bool(pat),
                        n_corr,
                        n_chan,
                        kind,
                        w_opt,
                        s_opt,
                        &cal,
                        &obs,
                    );
                    assert_eq!(c_bits, c_bool);
                }
                assert_eq!(soa_bits.present, soa_bool.present);
                assert_eq!(
                    soa_bits
                        .sum_re
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>(),
                    soa_bool
                        .sum_re
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    soa_bits
                        .sum_im
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>(),
                    soa_bool
                        .sum_im
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    soa_bits
                        .weight
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>(),
                    soa_bool
                        .weight
                        .iter()
                        .map(|v| v.to_bits())
                        .collect::<Vec<_>>()
                );
            }

            // Verify PackedFlags::Bits vs PackedFlags::Bool parity across uv_any_clear.
            if len.is_multiple_of(8) {
                let n_rows = row_patterns.len();
                let mut all_bools = Vec::with_capacity(n_rows * len);
                let mut all_bytes = Vec::with_capacity(n_rows * (len / 8));
                for pat in &row_patterns {
                    all_bools.extend_from_slice(pat);
                    all_bytes.extend_from_slice(&pack(pat));
                }
                let pf_bits = PackedFlags::Bits(casa_tables::PackedBoolBits2D::new(
                    [n_corr, n_chan, n_rows],
                    len / 8,
                    all_bytes,
                ));
                let pf_bool = PackedFlags::Bool(
                    ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan, n_rows]).f(), all_bools)
                        .unwrap(),
                );
                let all_corrs: Vec<usize> = (0..n_corr).collect();
                let sub_corrs: Vec<usize> = vec![0];
                let mk_bin = |start: usize, end: usize, stride: usize| ChannelBin {
                    start,
                    end,
                    stride,
                    ordinal: 0,
                    averaged: false,
                    selection: None,
                    selection_width: 0,
                };
                let bins = [
                    None,
                    Some(mk_bin(0, n_chan, 1)),
                    Some(mk_bin(1, (n_chan - 1).max(1), 1)),
                    Some(mk_bin(0, n_chan, 2)),
                ];
                for r in 0..n_rows {
                    for corrs in [&all_corrs, &sub_corrs] {
                        for bin in &bins {
                            assert_eq!(
                                uv_any_clear(&pf_bits, r, n_corr, n_chan, corrs, bin.as_ref()),
                                uv_any_clear(&pf_bool, r, n_corr, n_chan, corrs, bin.as_ref()),
                            );
                        }
                    }
                }
            }
        }
    }
}
