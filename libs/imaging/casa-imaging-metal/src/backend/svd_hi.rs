// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sparse signed high-word (`hi_hash`) tracking, host draining, `pub` delta
//! patching, sparse rescale fixups, and optional dense-`hi` promotion for
//! [`super::svd_grid`].

use std::collections::HashMap;
use std::sync::Arc;

use casa_imaging_operator::{DeviceFailure, OperatorError, SPHEROIDAL_SUPPORT, SpheroidalSvd};
use objc2_metal::MTLDevice;

use super::fixed::{GridDims, MetalGrid};
use super::svd_grid::{
    M22_MODES, SVD22_MODES, SvdBuffers, SvdGridState, SvdLayout, SvdPublishInfo,
};
use crate::device::Buffer;
use crate::svd_budget::SVD22_TABLES_BYTES;
pub(super) use crate::svd_budget::{SVD22_HI_HASH_BYTES, SVD22_HI_HASH_SLOTS};

const TAPS: usize = SPHEROIDAL_SUPPORT as usize;
const TWO_POW_32_F64: f64 = 4_294_967_296.0;

/// Byte cap for lazy promotion to a dense `hi` buffer (`8.0 GiB`, matching M15 W1).
pub(super) const SVD22_DENSE_HI_TOTAL_CAP: u64 = 8 * 1024 * 1024 * 1024;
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
    if total_bytes > SVD22_DENSE_HI_TOTAL_CAP || lo_bytes > max_buf || over_ws || over_admitted {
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

/// Add exact `f64` `7×7` synthesis deltas for every entry in `sparse_hi` onto
/// the published `f32` grid section produced by `post_convolve_svd22(..., has_hi = 0)`.
pub(super) fn apply_sparse_hi_to_pub(
    pub_buffer: &Buffer,
    dims: GridDims,
    kind: SvdLayout,
    sparse_hi: &HashMap<u32, i64>,
    inv_scales: &[f32],
    bboxes: &[(u32, u32, u32, u32, u32)],
) {
    if sparse_hi.is_empty() || bboxes.is_empty() {
        return;
    }
    let nx = dims.tile_shape[0] as usize;
    let tile_cells = dims.tile_cells();
    let comp_floats = dims.comp_floats();
    let svd_basis = SpheroidalSvd::compute();
    let basis = svd_basis.basis_taps();
    // SAFETY: caller waited for `post_convolve_svd22` to finish and holds exclusive access.
    let pub_slice = unsafe {
        std::slice::from_raw_parts_mut(pub_buffer.contents().cast::<f32>().as_ptr(), comp_floats)
    };
    for (&idx, &hi_val) in sparse_hi {
        if hi_val == 0 {
            continue;
        }
        let (plane, ax, ay, comp, lane) = decode_svd_index(idx, dims, kind);
        let Some(&(_, x0, y0, x1, y1)) = bboxes.iter().find(|&&(p, ..)| p as usize == plane) else {
            continue;
        };
        let (gpol, term, is_imag) = decode_comp(kind, dims.terms, comp);
        let block = (plane * dims.gpols + gpol) * dims.terms + term;
        let inv_scale = inv_scales[block];
        if inv_scale == 0.0 {
            continue;
        }
        let (r, c) = M22_MODES[lane];
        let hi_f64 = (hi_val as f64) * TWO_POW_32_F64 * f64::from(inv_scale);
        let block_base = 2 * block * tile_cells;
        for dy in 0..TAPS {
            let y = ay as isize - 3 + dy as isize;
            if y < y0 as isize || y >= y1 as isize {
                continue;
            }
            let wy = hi_f64 * f64::from(basis[r as usize][dy]);
            let row_base = block_base + (y as usize) * 2 * nx;
            for (dx, &bx) in basis[c as usize].iter().enumerate() {
                let x = ax as isize - 3 + dx as isize;
                if x < x0 as isize || x >= x1 as isize {
                    continue;
                }
                let out_at = row_base + 2 * (x as usize) + is_imag;
                let delta = wy * f64::from(bx);
                pub_slice[out_at] = (f64::from(pub_slice[out_at]) + delta) as f32;
            }
        }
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
            apply_sparse_hi_to_pub(
                &grid.buffer,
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
}
