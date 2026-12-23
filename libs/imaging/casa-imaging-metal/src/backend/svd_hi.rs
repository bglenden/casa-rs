// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sparse signed high-word (`hi_hash`) tracking, host draining, `pub` delta
//! patching, sparse rescale fixups, and optional dense-`hi` promotion for
//! [`super::svd_grid`].

use std::collections::HashMap;
use std::sync::Arc;

use casa_imaging_operator::{
    DeviceFailure, OperatorError, SPHEROIDAL_SUPPORT, SPHEROIDAL_SVD_RANK, SpheroidalSvd,
};
use objc2_metal::MTLDevice;

use super::fixed::{GridDims, MetalGrid};
use super::svd_grid::{
    M22_MODES, SVD22_MODES, SvdBuffers, SvdGridState, SvdLayout, SvdPublishInfo,
};
use crate::device::Buffer;
use crate::svd_budget::SVD22_TABLES_BYTES;
pub(super) use crate::svd_budget::{SVD22_HI_HASH_BYTES, SVD22_HI_HASH_SLOTS};

const TAPS: usize = SPHEROIDAL_SUPPORT as usize;
const RANK: usize = SPHEROIDAL_SVD_RANK;

/// Promote sparse `hi_hash` to dense `hi` at 50% load when memory caps allow.
pub(super) const SVD22_HI_PROMOTE_SLOTS: usize = SVD22_HI_HASH_SLOTS / 2;

/// High-word storage for the signed `V = hi * 2^32 + lo` (`lo: i32`) SVD accumulator.
pub(super) enum SvdHiBuffers {
    /// Default `32 MiB + 16 B` open-addressing atomic hash table (`key = idx + 1`).
    Sparse {
        keys: Buffer,
        vals: Buffer,
        meta: Buffer,
    },
    /// Rare dense `hi: atomic_int` fallback allocated only past 50% hash load.
    Dense { hi: Buffer },
}

pub(super) enum CpuHi<'a> {
    Dense(&'a [i32]),
    Sparse(&'a HashMap<u32, i64>),
}

impl CpuHi<'_> {
    #[inline]
    pub(super) fn get(&self, idx: usize) -> i128 {
        match self {
            Self::Dense(slice) => i128::from(slice[idx]),
            Self::Sparse(map) => i128::from(map.get(&(idx as u32)).copied().unwrap_or(0)),
        }
    }
}

pub(super) fn svd_hi_overflow_err() -> OperatorError {
    OperatorError::Device(DeviceFailure::CommandFailed { code: -3 })
}

/// Drain any completed GPU sparse-`hi` hash entries into `svd_state.sparse_hi`
/// and clear the table in place. Fast-path returns immediately when `meta[0..2] == [0, 0]`.
pub(super) fn drain_hi_log(svd_state: &mut SvdGridState) -> Result<bool, OperatorError> {
    if svd_state.hi_overflowed {
        return Err(svd_hi_overflow_err());
    }
    let Some(buffers) = Arc::get_mut(&mut svd_state.buffers) else {
        return drain_hi_log_shared(&svd_state.buffers, &mut svd_state.sparse_hi).inspect_err(
            |_| {
                svd_state.hi_overflowed = true;
            },
        );
    };
    let SvdHiBuffers::Sparse { keys, vals, meta } = &mut buffers.hi else {
        return Ok(false);
    };
    let meta_s = meta.slice_mut::<u32>(4);
    let used = meta_s[0];
    let overflow = meta_s[1];
    if used == 0 && overflow == 0 {
        return Ok(false);
    }
    let keys_s = keys.slice_mut::<u32>(SVD22_HI_HASH_SLOTS);
    let vals_s = vals.slice_mut::<i32>(SVD22_HI_HASH_SLOTS);
    let merge_res = merge_and_zero_hi_hash(keys_s, vals_s, &mut svd_state.sparse_hi);
    meta_s[0] = 0;
    meta_s[1] = 0;
    tracing::info!(
        used,
        overflow,
        host_overflow = merge_res.is_err(),
        sparse_entries = svd_state.sparse_hi.len(),
        "metal svd22 drained sparse hi"
    );
    if overflow != 0 || merge_res.is_err() {
        svd_state.hi_overflowed = true;
        return Err(svd_hi_overflow_err());
    }
    Ok(true)
}

fn drain_hi_log_shared(
    buffers: &Arc<SvdBuffers>,
    sparse_hi: &mut HashMap<u32, i64>,
) -> Result<bool, OperatorError> {
    let SvdHiBuffers::Sparse { keys, vals, meta } = &buffers.hi else {
        return Ok(false);
    };
    // SAFETY: callers have waited for all GPU commands referencing `buffers`,
    // and hold `meta`'s mutex on `MetalGrid`.
    let meta_s =
        unsafe { std::slice::from_raw_parts_mut(meta.contents().cast::<u32>().as_ptr(), 4) };
    let used = meta_s[0];
    let overflow = meta_s[1];
    if used == 0 && overflow == 0 {
        return Ok(false);
    }
    // SAFETY: as above; `keys` and `vals` hold `SVD22_HI_HASH_SLOTS` elements.
    let keys_s = unsafe {
        std::slice::from_raw_parts_mut(keys.contents().cast::<u32>().as_ptr(), SVD22_HI_HASH_SLOTS)
    };
    // SAFETY: as above.
    let vals_s = unsafe {
        std::slice::from_raw_parts_mut(vals.contents().cast::<i32>().as_ptr(), SVD22_HI_HASH_SLOTS)
    };
    let merge_res = merge_and_zero_hi_hash(keys_s, vals_s, sparse_hi);
    meta_s[0] = 0;
    meta_s[1] = 0;
    tracing::info!(
        used,
        overflow,
        host_overflow = merge_res.is_err(),
        sparse_entries = sparse_hi.len(),
        shared = true,
        "metal svd22 drained sparse hi"
    );
    if overflow != 0 || merge_res.is_err() {
        return Err(svd_hi_overflow_err());
    }
    Ok(true)
}

fn merge_and_zero_hi_hash(
    keys: &mut [u32],
    vals: &mut [i32],
    sparse_hi: &mut HashMap<u32, i64>,
) -> Result<(), OperatorError> {
    let mut overflowed = false;
    for (k, v) in keys.iter_mut().zip(vals.iter_mut()) {
        if *k != 0 {
            let idx = *k - 1;
            let delta = i64::from(*v);
            *k = 0;
            *v = 0;
            if delta != 0 && !overflowed {
                let entry = sparse_hi.entry(idx).or_insert(0);
                match entry.checked_add(delta) {
                    Some(0) => {
                        sparse_hi.remove(&idx);
                    }
                    Some(sum) => *entry = sum,
                    None => overflowed = true,
                }
            }
        }
    }
    if overflowed {
        return Err(svd_hi_overflow_err());
    }
    Ok(())
}

/// Promote a busy `Sparse` `hi_hash` accumulator to a dense `hi: atomic_int`
/// buffer without reallocating or copying `lo`, if byte, admitted, and
/// working-set caps allow.
pub(super) fn try_promote_to_dense(
    device: &crate::device::Device,
    dims: GridDims,
    svd_state: &mut SvdGridState,
    svd_budget: Option<u64>,
    active_model_bytes: u64,
) -> Result<bool, OperatorError> {
    if svd_state.buffers.has_dense_hi() {
        return Ok(false);
    }
    let lo_bytes = svd_state.buffers.lo.bytes as u64;
    let total_bytes = lo_bytes.saturating_mul(2);
    let working_set = device.device.recommendedMaxWorkingSetSize();
    let allocated = device.device.currentAllocatedSize() as u64;
    let max_buf = device.device.maxBufferLength() as u64;
    let over_ws = working_set > 0 && allocated.saturating_add(lo_bytes) > (working_set * 3) / 4;
    let peak_with_dense = total_bytes
        .saturating_add(SVD22_HI_HASH_BYTES)
        .saturating_add(SVD22_TABLES_BYTES)
        .saturating_add(active_model_bytes);
    let over_admitted = svd_budget.is_some_and(|budget| peak_with_dense > budget);
    let dense_cap = device.capabilities.svd_memory_caps().dense_hi_total_cap;
    if total_bytes > dense_cap || lo_bytes > max_buf || over_ws || over_admitted {
        tracing::info!(
            kind = ?svd_state.kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            entries = svd_state.sparse_hi.len(),
            lo_bytes,
            total_bytes,
            allocated,
            working_set,
            max_buf,
            admitted_svd_budget = svd_budget,
            reason = if over_admitted {
                "admitted_budget"
            } else {
                "memory_budget"
            },
            "metal svd22 dense hi promotion skipped"
        );
        return Ok(false);
    }
    let Ok(mut hi_buf) = device.buffer(lo_bytes as usize) else {
        tracing::info!(
            kind = ?svd_state.kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            entries = svd_state.sparse_hi.len(),
            lo_bytes,
            total_bytes,
            reason = "alloc_failed",
            "metal svd22 dense hi promotion skipped"
        );
        return Ok(false);
    };
    let hi_slice = hi_buf.slice_mut::<i32>(svd_state.lo_elems);
    for (&idx, &hi_val) in &svd_state.sparse_hi {
        let Ok(v) = i32::try_from(hi_val) else {
            svd_state.hi_overflowed = true;
            return Err(svd_hi_overflow_err());
        };
        hi_slice[idx as usize] = v;
    }
    let entries = svd_state.sparse_hi.len();
    svd_state.sparse_hi.clear();
    svd_state.sparse_hi.shrink_to_fit();
    let lo = Arc::clone(&svd_state.buffers.lo);
    svd_state.buffers = Arc::new(SvdBuffers {
        lo,
        hi: SvdHiBuffers::Dense { hi: hi_buf },
    });
    tracing::info!(
        kind = ?svd_state.kind,
        planes = dims.planes,
        tile_shape = ?dims.tile_shape,
        entries,
        lo_bytes,
        total_bytes,
        "metal svd22 promoted sparse hi to dense"
    );
    Ok(true)
}

fn decode_svd_index(
    idx: u32,
    dims: GridDims,
    kind: SvdLayout,
) -> (usize, usize, usize, usize, usize) {
    let ncomp = kind.ncomp() as usize;
    let tile_cells = dims.tile_cells();
    let nx = dims.tile_shape[0] as usize;
    let mut rem = idx as usize;
    let lane = rem % SVD22_MODES;
    rem /= SVD22_MODES;
    let comp = rem % ncomp;
    rem /= ncomp;
    let plane = rem / tile_cells;
    let in_plane = rem % tile_cells;
    let ay = in_plane / nx;
    let ax = in_plane % nx;
    (plane, ax, ay, comp, lane)
}

fn decode_comp(kind: SvdLayout, terms: usize, comp: usize) -> (usize, usize, usize) {
    match kind {
        SvdLayout::Ilv28 => {
            let gpol = comp / 7;
            let slot = comp - gpol * 7;
            if slot < 4 {
                (gpol, slot >> 1, slot & 1)
            } else {
                (gpol, slot - 2, 0)
            }
        }
        SvdLayout::Dense { .. } => {
            let cpg = 2 * terms;
            let gpol = comp / cpg;
            let rem = comp - gpol * cpg;
            (gpol, rem >> 1, rem & 1)
        }
    }
}

#[inline]
fn bit_set(bits: &mut [u64], idx: usize) {
    bits[idx >> 6] |= 1_u64 << (idx & 63);
}

#[inline]
fn bit_get(bits: &[u64], idx: usize) -> bool {
    (bits[idx >> 6] & (1_u64 << (idx & 63))) != 0
}

#[allow(clippy::too_many_arguments)]
fn recompute_sparse_hi_component(
    pub_slice: &mut [f32],
    lo_slice: &[i32],
    sparse_hi: &HashMap<u32, i64>,
    basis: &[[f32; TAPS]; RANK],
    dims: GridDims,
    kind: SvdLayout,
    plane: usize,
    comp: usize,
    (x0, y0, x1, y1): (usize, usize, usize, usize),
    inv_scale: f32,
    anchors: &[(usize, usize)],
) {
    let nx = dims.tile_shape[0] as usize;
    let ny = dims.tile_shape[1] as usize;
    let ncomp = kind.ncomp() as usize;
    let tile_cells = dims.tile_cells();
    let (gpol, term, is_imag) = decode_comp(kind, dims.terms, comp);
    let block = (plane * dims.gpols + gpol) * dims.terms + term;
    let block_base = 2 * block * tile_cells;
    let inv_scale_f64 = f64::from(inv_scale);

    let (mut ox0, mut oy0, mut ox1, mut oy1) = (x1, y1, x0, y0);
    for &(ax, ay) in anchors {
        ox0 = ox0.min(ax.saturating_sub(3).max(x0));
        oy0 = oy0.min(ay.saturating_sub(3).max(y0));
        ox1 = ox1.max((ax + 4).min(x1));
        oy1 = oy1.max((ay + 4).min(y1));
    }
    if ox0 >= ox1 || oy0 >= oy1 {
        return;
    }
    let (ow, oh) = (ox1 - ox0, oy1 - oy0);
    let ax_lo = ox0.saturating_sub(3);
    let ax_hi = (ox1 + 3).min(nx);
    let ay_lo = oy0.saturating_sub(3);
    let ay_hi = (oy1 + 3).min(ny);
    let (aw, ah) = (ax_hi - ax_lo, ay_hi - ay_lo);

    let mut touched_out = vec![0_u64; (ow * oh).div_ceil(64)];
    let mut row_active = vec![false; oh];
    let mut hi_anchors = vec![0_u64; (aw * ah).div_ceil(64)];
    for &(ax, ay) in anchors {
        if ax >= ax_lo && ax < ax_hi && ay >= ay_lo && ay < ay_hi {
            bit_set(&mut hi_anchors, (ay - ay_lo) * aw + (ax - ax_lo));
        }
        let ys = ay.saturating_sub(3).max(oy0);
        let ye = (ay + 4).min(oy1);
        let xs = ax.saturating_sub(3).max(ox0);
        let xe = (ax + 4).min(ox1);
        for y in ys..ye {
            row_active[y - oy0] = true;
            let rbase = (y - oy0) * ow;
            for x in xs..xe {
                bit_set(&mut touched_out, rbase + (x - ox0));
            }
        }
    }

    let mut in_row = vec![[0.0_f64; SVD22_MODES]; aw];
    let mut ring = vec![[0.0_f64; RANK]; TAPS * ow];
    let mut col_needed = vec![false; ow];
    for step in 0..(oh + 6) {
        let ay = oy0 as isize - 3 + step as isize;
        let slot = step % TAPS;
        let y_lo = (ay - 3).max(oy0 as isize) as usize;
        let y_hi = (ay + 4).min(oy1 as isize) as usize;
        let need_ay = y_lo < y_hi && row_active[y_lo - oy0..y_hi - oy0].iter().any(|&a| a);
        if need_ay {
            col_needed.fill(false);
            let (mut x_min, mut x_max) = (ow, 0);
            for y in y_lo..y_hi {
                if !row_active[y - oy0] {
                    continue;
                }
                let rbase = (y - oy0) * ow;
                for (dx, slot_need) in col_needed.iter_mut().enumerate() {
                    if !*slot_need && bit_get(&touched_out, rbase + dx) {
                        *slot_need = true;
                        x_min = x_min.min(dx);
                        x_max = x_max.max(dx + 1);
                    }
                }
            }
            if ay >= 0 && ay < ny as isize && x_min < x_max {
                let ay_u = ay as usize;
                let a_start = (ox0 + x_min).saturating_sub(3).max(ax_lo);
                let a_end = (ox0 + x_max + 3).min(ax_hi);
                for ax in a_start..a_end {
                    let base = ((plane * tile_cells + ay_u * nx + ax) * ncomp + comp) * SVD22_MODES;
                    let has_hi = bit_get(&hi_anchors, (ay_u - ay_lo) * aw + (ax - ax_lo));
                    let dst = &mut in_row[ax - ax_lo];
                    for (m, out) in dst.iter_mut().enumerate() {
                        let lo = i128::from(lo_slice[base + m]);
                        let hi = if has_hi {
                            i128::from(sparse_hi.get(&((base + m) as u32)).copied().unwrap_or(0))
                        } else {
                            0
                        };
                        *out = (((hi << 32) + lo) as f64) * inv_scale_f64;
                    }
                }
                for dx in x_min..x_max {
                    if !col_needed[dx] {
                        continue;
                    }
                    let x = ox0 + dx;
                    let mut xr = [0.0_f64; RANK];
                    for k in 0..TAPS {
                        let ax = x as isize - 3 + k as isize;
                        if ax >= a_start as isize && ax < a_end as isize {
                            let vals = &in_row[ax as usize - ax_lo];
                            let tx = 6 - k;
                            for (m, &(r, c)) in M22_MODES.iter().enumerate() {
                                xr[r as usize] += vals[m] * f64::from(basis[c as usize][tx]);
                            }
                        }
                    }
                    ring[slot * ow + dx] = xr;
                }
            } else if x_min < x_max {
                for dx in x_min..x_max {
                    if col_needed[dx] {
                        ring[slot * ow + dx] = [0.0; RANK];
                    }
                }
            }
        }
        if step >= 6 {
            let y = oy0 + (step - 6);
            if row_active[y - oy0] {
                let rbase = (y - oy0) * ow;
                let row_base = block_base + y * 2 * nx;
                for dx in 0..ow {
                    if !bit_get(&touched_out, rbase + dx) {
                        continue;
                    }
                    let mut sum = 0.0_f64;
                    for k in 0..TAPS {
                        let s = (step - 6 + k) % TAPS;
                        let ty = 6 - k;
                        let xr = &ring[s * ow + dx];
                        for (r, &xr_r) in xr.iter().enumerate() {
                            sum += xr_r * f64::from(basis[r][ty]);
                        }
                    }
                    pub_slice[row_base + 2 * (ox0 + dx) + is_imag] = sum as f32;
                }
            }
        }
    }
}

/// Deterministically recompute every published `f32` grid cell whose `7×7`
/// synthesis window overlaps any non-zero `sparse_hi` entry directly from
/// exact `((hi << 32) + lo)` in `f64`, eliminating both `post_convolve_svd22`
/// `lo`-only `2^32` cancellation and `HashMap` iteration-order rounding drift.
pub(super) fn apply_sparse_hi_to_pub(
    pub_buffer: &Buffer,
    lo_slice: &[i32],
    dims: GridDims,
    kind: SvdLayout,
    sparse_hi: &HashMap<u32, i64>,
    inv_scales: &[f32],
    bboxes: &[(u32, u32, u32, u32, u32)],
) {
    if sparse_hi.is_empty() || bboxes.is_empty() {
        return;
    }
    let ncomp = kind.ncomp() as usize;
    let total_pc = dims.planes * ncomp;
    let mut by_pc: Vec<Vec<(usize, usize)>> = vec![Vec::new(); total_pc];
    for (&idx, &hi_val) in sparse_hi {
        if hi_val == 0 {
            continue;
        }
        let (plane, ax, ay, comp, _) = decode_svd_index(idx, dims, kind);
        by_pc[plane * ncomp + comp].push((ax, ay));
    }
    let svd_basis = SpheroidalSvd::compute();
    let basis = svd_basis.basis_taps();
    let comp_floats = dims.comp_floats();
    // SAFETY: caller waited for `post_convolve_svd22` to finish and holds exclusive access.
    let pub_slice = unsafe {
        std::slice::from_raw_parts_mut(pub_buffer.contents().cast::<f32>().as_ptr(), comp_floats)
    };
    for (pc, anchors) in by_pc.iter().enumerate() {
        if anchors.is_empty() {
            continue;
        }
        let plane = pc / ncomp;
        let comp = pc % ncomp;
        let Some(&(_, x0, y0, x1, y1)) = bboxes.iter().find(|&&(p, ..)| p as usize == plane) else {
            continue;
        };
        let (gpol, term, _) = decode_comp(kind, dims.terms, comp);
        let block = (plane * dims.gpols + gpol) * dims.terms + term;
        let inv_scale = inv_scales[block];
        if inv_scale == 0.0 {
            continue;
        }
        recompute_sparse_hi_component(
            pub_slice,
            lo_slice,
            sparse_hi,
            basis,
            dims,
            kind,
            plane,
            comp,
            (x0 as usize, y0 as usize, x1 as usize, y1 as usize),
            inv_scale,
            anchors,
        );
    }
}

/// Complete host-side sparse `hi` draining, `pub` patching, and optional dense
/// promotion after `post_convolve_svd22` finishes on the GPU.
pub(super) fn finish_svd_publish(
    device: &crate::device::Device,
    grid: &Arc<MetalGrid>,
    info: SvdPublishInfo,
    svd_budget: Option<u64>,
    active_model_bytes: u64,
) -> Result<(), OperatorError> {
    let dims = grid.dims;
    let SvdPublishInfo {
        guard,
        inv_scales,
        bboxes,
        used_dense_hi,
    } = info;
    drop(guard);
    let mut meta = grid.lock_meta();
    let Some(svd_state) = meta.svd.as_mut() else {
        return Ok(());
    };
    if !used_dense_hi && !svd_state.buffers.has_dense_hi() {
        drain_hi_log(svd_state)?;
        if !svd_state.sparse_hi.is_empty() {
            let lo_slice = svd_state.buffers.lo.slice::<i32>(svd_state.lo_elems);
            apply_sparse_hi_to_pub(
                &grid.buffer,
                lo_slice,
                dims,
                svd_state.kind,
                &svd_state.sparse_hi,
                &inv_scales,
                &bboxes,
            );
            if svd_state.sparse_hi.len() >= SVD22_HI_PROMOTE_SLOTS {
                try_promote_to_dense(device, dims, svd_state, svd_budget, active_model_bytes)?;
            }
        }
    } else if svd_state.hi_overflowed {
        return Err(svd_hi_overflow_err());
    }
    Ok(())
}

/// Plan exact signed `i128` rescale fixups and `delta >= 64` removals for any
/// `sparse_hi` entries covered by `jobs`.
pub(super) fn plan_sparse_rescale_fixups(
    dims: GridDims,
    kind: SvdLayout,
    sparse_hi: &HashMap<u32, i64>,
    lo_slice: &[i32],
    jobs: &[(usize, [u32; 2], [u32; 2], u32)],
) -> (Vec<(u32, i32, i64)>, Vec<u32>) {
    let mut fixups = Vec::new();
    let mut removals = Vec::new();
    for (&idx, &hi_val) in sparse_hi {
        let (plane, ax, ay, comp, _) = decode_svd_index(idx, dims, kind);
        let mut matched_delta = None;
        for &(block, low, high, delta) in jobs {
            if delta == 0 {
                continue;
            }
            let jp = block / (dims.gpols * dims.terms);
            if jp != plane
                || ax < low[0] as usize
                || ax >= high[0] as usize
                || ay < low[1] as usize
                || ay >= high[1] as usize
            {
                continue;
            }
            let rem = block % (dims.gpols * dims.terms);
            let (slot_base, slot_count) = kind.slots_for_term(rem / dims.terms, rem % dims.terms);
            if comp >= slot_base as usize && comp < (slot_base + slot_count) as usize {
                matched_delta = Some(delta);
                break;
            }
        }
        let Some(delta) = matched_delta else {
            continue;
        };
        if delta >= 64 {
            removals.push(idx);
            continue;
        }
        let total = (i128::from(hi_val) << 32) + i128::from(lo_slice[idx as usize]);
        let neg = total < 0;
        let mag = total.unsigned_abs();
        let shifted = (mag + (1_u128 << (delta - 1))) >> delta;
        let res = if neg {
            -(shifted as i128)
        } else {
            shifted as i128
        };
        let new_lo = (res as i64) as i32;
        let new_hi = ((res - i128::from(new_lo)) >> 32) as i64;
        fixups.push((idx, new_lo, new_hi));
    }
    (fixups, removals)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_dims(w: usize, h: usize, terms: usize) -> GridDims {
        GridDims {
            cells: w * h * 4 * terms,
            planes: 1,
            gpols: 4,
            terms,
            tile_shape: [w as u32, h as u32],
            is_full_grid: true,
            is_half_plane: false,
        }
    }

    #[test]
    fn sparse_hi_hash_coalesce_cancel_and_signed_rescale_split() {
        let mut keys = [0_u32; 8];
        let mut vals = [0_i32; 8];
        keys[1] = 42;
        vals[1] = 2;
        keys[3] = 99;
        vals[3] = -1;
        let mut map = HashMap::new();
        merge_and_zero_hi_hash(&mut keys, &mut vals, &mut map).unwrap();
        assert_eq!(map.get(&41), Some(&2));
        assert_eq!(map.get(&98), Some(&-1));
        assert!(keys.iter().all(|&k| k == 0) && vals.iter().all(|&v| v == 0));
        keys[2] = 42;
        vals[2] = -2;
        merge_and_zero_hi_hash(&mut keys, &mut vals, &mut map).unwrap();
        assert!(!map.contains_key(&41));

        // Checked host `hi` overflow returns a typed error instead of saturating.
        let mut ovf_map = HashMap::new();
        ovf_map.insert(7, i64::MAX);
        keys[0] = 8;
        vals[0] = 1;
        assert_eq!(
            merge_and_zero_hi_hash(&mut keys, &mut vals, &mut ovf_map),
            Err(svd_hi_overflow_err())
        );
        assert!(keys[0] == 0 && vals[0] == 0);

        ovf_map.insert(9, i64::MIN);
        keys[1] = 10;
        vals[1] = -1;
        assert_eq!(
            merge_and_zero_hi_hash(&mut keys, &mut vals, &mut ovf_map),
            Err(svd_hi_overflow_err())
        );

        let d = mk_dims(16, 16, 1);
        let idx = ((8 * 16 + 8) * 8 * 22) as u32;
        let mut lo_buf = vec![0_i32; 16 * 16 * 8 * 22];
        lo_buf[idx as usize] = i32::MIN;
        let mut sh = HashMap::new();
        sh.insert(idx, 1_i64);
        let (fixups, removals) = plan_sparse_rescale_fixups(
            d,
            SvdLayout::Dense { terms: 1 },
            &sh,
            &lo_buf,
            &[(0, [0, 0], [16, 16], 1)],
        );
        assert!(removals.is_empty());
        assert_eq!(fixups, vec![(idx, 1_i32 << 30, 0)]);

        lo_buf[idx as usize] = i32::MAX;
        sh.insert(idx, -1_i64);
        let (fixups_neg, _) = plan_sparse_rescale_fixups(
            d,
            SvdLayout::Dense { terms: 1 },
            &sh,
            &lo_buf,
            &[(0, [0, 0], [16, 16], 1)],
        );
        assert_eq!(fixups_neg, vec![(idx, -(1_i32 << 30) - 1, 0)]);

        lo_buf[idx as usize] = 0;
        sh.insert(idx, 1_i64);
        let (fixups_32, _) = plan_sparse_rescale_fixups(
            d,
            SvdLayout::Dense { terms: 1 },
            &sh,
            &lo_buf,
            &[(0, [0, 0], [16, 16], 32)],
        );
        assert_eq!(fixups_32, vec![(idx, 1, 0)]);
    }

    #[test]
    fn promote_sparse_hi_to_dense_preserves_values() {
        let Ok(device) = crate::device::Device::shared() else {
            return;
        };
        let d = mk_dims(16, 16, 1);
        let kind = SvdLayout::Dense { terms: 1 };
        let mut state =
            super::super::svd_grid::try_allocate_svd_state(device, d, kind, None).unwrap();
        let idx = ((8 * 16 + 8) * 8 * 22) as u32;
        state.sparse_hi.insert(idx, 7);
        state.sparse_hi.insert(idx + 5, -3);
        // Tight admitted budget cleanly skips dense promotion.
        let skipped = try_promote_to_dense(device, d, &mut state, Some(1), 0).unwrap();
        assert!(!skipped);
        assert!(!state.buffers.has_dense_hi());
        let promoted = try_promote_to_dense(device, d, &mut state, None, 0).unwrap();
        assert!(promoted);
        assert!(state.buffers.has_dense_hi());
        assert!(state.sparse_hi.is_empty());
        let SvdHiBuffers::Dense { hi } = &state.buffers.hi else {
            unreachable!();
        };
        let hi_slice = hi.slice::<i32>(state.lo_elems);
        assert_eq!(hi_slice[idx as usize], 7);
        assert_eq!(hi_slice[(idx + 5) as usize], -3);
    }

    #[test]
    fn sparse_hi_publish_eliminates_cancellation_and_hash_order_drift() {
        let Ok(device) = crate::device::Device::shared() else {
            return;
        };
        let d = mk_dims(16, 16, 5);
        let kind = SvdLayout::Ilv28;
        let ncomp = kind.ncomp() as usize;
        let tile_cells = d.tile_cells();
        let mut lo_buf = vec![0_i32; tile_cells * ncomp * SVD22_MODES];
        let mut entries: Vec<(u32, i32, i64)> = Vec::new();
        // Place large opposite-sign wrapped (hi, lo) pairs at adjacent anchors
        // (7, 8) and (8, 8) on comp=0 (gpol=0, term=0, re) across modes so
        // lo-only f32 synthesis suffers catastrophic 2^32 cancellation.
        for m in 0..SVD22_MODES {
            let idx_a = (((8 * 16 + 7) * ncomp) * SVD22_MODES + m) as u32;
            let idx_b = (((8 * 16 + 8) * ncomp) * SVD22_MODES + m) as u32;
            let small = (m as i32) * 3 + 7;
            entries.push((idx_a, i32::MIN + small, 1));
            entries.push((idx_b, i32::MAX - (small - 1), -1));
        }
        for &(idx, lo, _) in &entries {
            lo_buf[idx as usize] = lo;
        }
        let mut map_fwd = HashMap::new();
        for &(idx, _, hi) in &entries {
            map_fwd.insert(idx, hi);
        }
        let mut map_rev = HashMap::new();
        for &(idx, _, hi) in entries.iter().rev() {
            map_rev.insert(idx, hi);
        }
        let inv_scale = 2.0_f32.powi(-20);
        let inv_scales = vec![inv_scale; d.num_blocks()];
        let bboxes = [(0_u32, 0_u32, 0_u32, 16_u32, 16_u32)];

        let run_once = |map: &HashMap<u32, i64>| -> Vec<f32> {
            let mut pub_buf = device.buffer(d.comp_floats() * size_of::<f32>()).unwrap();
            pub_buf.slice_mut::<f32>(d.comp_floats()).fill(42.5_f32);
            apply_sparse_hi_to_pub(&pub_buf, &lo_buf, d, kind, map, &inv_scales, &bboxes);
            pub_buf.slice::<f32>(d.comp_floats()).to_vec()
        };
        let out_fwd = run_once(&map_fwd);
        let out_rev = run_once(&map_rev);
        for (i, (&a, &b)) in out_fwd.iter().zip(&out_rev).enumerate() {
            assert_eq!(
                a.to_bits(),
                b.to_bits(),
                "pub float {i} differed across HashMap orderings: {a} vs {b}"
            );
        }
        // Untouched corner pixel must retain sentinel; touched pixels must match exact f64.
        assert_eq!(out_fwd[0], 42.5_f32);
        let svd_basis = SpheroidalSvd::compute();
        let basis = svd_basis.basis_taps();
        for y in 5..=11 {
            for x in 4..=11 {
                let mut expected = 0.0_f64;
                for (ax, hi_val, lo_val_fn) in [
                    (
                        7_isize,
                        1_i128,
                        (|m: usize| i128::from(i32::MIN + (m as i32) * 3 + 7)) as fn(usize) -> i128,
                    ),
                    (
                        8_isize,
                        -1_i128,
                        (|m: usize| i128::from(i32::MAX - ((m as i32) * 3 + 6)))
                            as fn(usize) -> i128,
                    ),
                ] {
                    let dx = (x as isize) - ax + 3;
                    let dy = (y as isize) - 8 + 3;
                    if (0..7).contains(&dx) && (0..7).contains(&dy) {
                        for (m, &(r, c)) in M22_MODES.iter().enumerate() {
                            let total = (hi_val << 32) + lo_val_fn(m);
                            let val = (total as f64) * f64::from(inv_scale);
                            expected += val
                                * f64::from(basis[r as usize][dy as usize])
                                * f64::from(basis[c as usize][dx as usize]);
                        }
                    }
                }
                let got = out_fwd[2 * (y * 16 + x)];
                let exp_f32 = expected as f32;
                assert!(
                    (got - exp_f32).abs() <= exp_f32.abs() * 1e-6 + 1e-12,
                    "pixel ({x},{y}) mismatch: got={got}, expected={exp_f32}"
                );
            }
        }
    }
}
