// SPDX-License-Identifier: LGPL-3.0-or-later
//! Coarse UV-tile counting sort for GPU cache-line locality in
//! [`super::MetalBackend`] (zero `unsafe`, zero `rayon`).

use crate::records::SampleRecord;

/// Minimum sample count in a SIMD-group bucket before sorting by coarse UV
/// tile (`64×64` for large grids, `32×32` for grids `<= 1024`).
pub(super) const UV_SORT_MIN_SIMD_SAMPLES: usize = 128;

/// Minimum sample count in a single-lane bucket before sorting by coarse UV
/// tile (skipped when `hot_tile` already isolates the UV centre).
pub(super) const UV_SORT_MIN_SINGLE_SAMPLES: usize = 1024;

/// Maximum number of coarse tile bins in the counting-sort histogram (`<= 32 KiB`
/// L1-resident table).
const MAX_UV_BINS: usize = 8192;

/// Reusable scratch buffers for coarse UV-tile counting sort.
pub(super) struct UvSortScratch {
    counts: Vec<u32>,
    offsets: Vec<u32>,
    tmp: Vec<u32>,
}

impl UvSortScratch {
    pub(super) fn new() -> Self {
        Self {
            counts: Vec::new(),
            offsets: Vec::new(),
            tmp: Vec::new(),
        }
    }
}

/// Choose a power-of-two tile shift so `tiles_x * tiles_y <= MAX_UV_BINS`.
fn tile_shift([nx, ny]: [u32; 2]) -> (u32, usize, usize) {
    let nx = nx.max(1) as usize;
    let ny = ny.max(1) as usize;
    let mut shift = if nx.max(ny) > 1024 { 6_u32 } else { 5_u32 };
    loop {
        let tx = nx.div_ceil(1_usize << shift);
        let ty = ny.div_ceil(1_usize << shift);
        if tx * ty <= MAX_UV_BINS || shift >= 12 {
            return (shift, tx, ty);
        }
        shift += 1;
    }
}

/// Range and geometry parameters for [`uv_sort_range`].
pub(super) struct UvSortRange {
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) use_order: bool,
    pub(super) tile_shape: [u32; 2],
    pub(super) min_samples: usize,
}

/// Counting-sort `order[range.offset..range.offset + range.len]` by
/// `(plane % plane_bins, ty, tx)`.
///
/// When `range.use_order` is `false`, `order[offset..offset + len]` is
/// populated with the sorted indices `offset..offset + len` directly. Returns
/// `true` when the range was UV-sorted.
pub(super) fn uv_sort_range(
    records: &[SampleRecord],
    order: &mut [u32],
    range: UvSortRange,
    scratch: &mut UvSortScratch,
) -> bool {
    let UvSortRange {
        offset,
        len,
        use_order,
        tile_shape,
        min_samples,
    } = range;
    if len < min_samples || tile_shape[0] == 0 || tile_shape[1] == 0 {
        return false;
    }
    let (shift, tx_count, ty_count) = tile_shift(tile_shape);
    let spatial_bins = tx_count * ty_count;
    let mut max_plane = 0_u32;
    if use_order {
        for &idx in &order[offset..offset + len] {
            max_plane = max_plane.max(records[idx as usize].plane);
        }
    } else {
        for rec in &records[offset..offset + len] {
            max_plane = max_plane.max(rec.plane);
        }
    }
    let planes = (max_plane as usize) + 1;
    let plane_bins = if planes * spatial_bins <= MAX_UV_BINS {
        planes
    } else {
        (MAX_UV_BINS / spatial_bins.max(1)).max(1)
    };
    let total_bins = plane_bins * spatial_bins;
    if total_bins <= 1 {
        return false;
    }

    scratch.counts.clear();
    scratch.counts.resize(total_bins, 0);
    let tx_max = tx_count - 1;
    let ty_max = ty_count - 1;
    let bin_of = |rec: &SampleRecord| -> usize {
        let tx = ((rec.origin[0].max(0) as usize) >> shift).min(tx_max);
        let ty = ((rec.origin[1].max(0) as usize) >> shift).min(ty_max);
        let p = if plane_bins == 1 {
            0
        } else {
            (rec.plane as usize) % plane_bins
        };
        (p * ty_count + ty) * tx_count + tx
    };

    if use_order {
        for &idx in &order[offset..offset + len] {
            scratch.counts[bin_of(&records[idx as usize])] += 1;
        }
    } else {
        for rec in &records[offset..offset + len] {
            scratch.counts[bin_of(rec)] += 1;
        }
    }

    scratch.offsets.clear();
    scratch.offsets.resize(total_bins, 0);
    let mut cursor = 0_u32;
    for (dst, &cnt) in scratch.offsets.iter_mut().zip(&scratch.counts) {
        *dst = cursor;
        cursor += cnt;
    }

    if scratch.tmp.len() < len {
        scratch.tmp.resize(len, 0);
    }
    let tmp = &mut scratch.tmp[..len];
    if use_order {
        for &idx in &order[offset..offset + len] {
            let b = bin_of(&records[idx as usize]);
            tmp[scratch.offsets[b] as usize] = idx;
            scratch.offsets[b] += 1;
        }
    } else {
        for (i, rec) in records[offset..offset + len].iter().enumerate() {
            let b = bin_of(rec);
            tmp[scratch.offsets[b] as usize] = (offset + i) as u32;
            scratch.offsets[b] += 1;
        }
    }
    order[offset..offset + len].copy_from_slice(tmp);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uv_sort_groups_nearby_tiles_and_preserves_every_index() {
        let mut records = Vec::new();
        let coords = [
            [400, 400],
            [10, 10],
            [410, 405],
            [12, 15],
            [200, 200],
            [15, 11],
        ];
        for _ in 0..24 {
            for origin in coords {
                records.push(SampleRecord {
                    origin,
                    plane: 0,
                    ..SampleRecord::default()
                });
            }
        }
        let n = records.len();
        let mut order = vec![0_u32; n];
        let mut scratch = UvSortScratch::new();
        assert!(uv_sort_range(
            &records,
            &mut order,
            UvSortRange {
                offset: 0,
                len: n,
                use_order: false,
                tile_shape: [512, 512],
                min_samples: UV_SORT_MIN_SIMD_SAMPLES,
            },
            &mut scratch,
        ));
        let mut seen = vec![false; n];
        for &idx in &order {
            assert!(!seen[idx as usize]);
            seen[idx as usize] = true;
        }
        let keys: Vec<i32> = order
            .iter()
            .map(|&i| records[i as usize].origin[0])
            .collect();
        assert!(keys.windows(2).all(|w| (w[0] >> 5) <= (w[1] >> 5)));
    }
}
