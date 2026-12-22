// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-plane dirty bounding boxes, `128×128` tile bitsets, and register
//! `sumwt` / dirty-box run accumulators for host preparation.

use std::ops::Range;

use casa_imaging_operator::AccumulatorLayout;

use crate::FOLD_TILE_SIDE;
use crate::records::{MAX_POLS, MAX_TERMS, Route, Routes, SampleRecord};

const _: () = assert!(FOLD_TILE_SIDE == 128);

/// Per-plane dirty bounding box and sample counter for `fold_grid_tiles`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PlaneDirty {
    pub low: [u32; 2],
    pub high: [u32; 2],
    pub samples: u32,
}

impl PlaneDirty {
    pub(crate) const EMPTY: Self = Self {
        low: [u32::MAX; 2],
        high: [0; 2],
        samples: 0,
    };

    pub(crate) const fn is_empty(self) -> bool {
        self.samples == 0 || self.low[0] >= self.high[0] || self.low[1] >= self.high[1]
    }
}

/// Per-plane dirty rectangles, `128×128` tile bitsets, and ramp presence
/// gathered during one chunk/sub-block of host preparation.
#[derive(Clone, Debug)]
pub(crate) struct DirtyBatch {
    pub tiles_x: u32,
    pub words_per_plane: usize,
    pub planes: Vec<PlaneDirty>,
    pub tile_bits: Vec<u64>,
    pub touched: Vec<u32>,
    pub has_ramp: bool,
}

impl DirtyBatch {
    #[cfg(test)]
    pub(crate) fn new(plane_count: usize, tile_shape: [u32; 2]) -> Self {
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = tile_shape[0].div_ceil(tile_side);
        let tiles_y = tile_shape[1].div_ceil(tile_side);
        let words_per_plane = ((tiles_x as usize) * (tiles_y as usize)).div_ceil(64);
        Self {
            tiles_x,
            words_per_plane,
            planes: vec![PlaneDirty::EMPTY; plane_count],
            tile_bits: vec![0_u64; plane_count * words_per_plane],
            touched: Vec::new(),
            has_ramp: false,
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            tiles_x: 0,
            words_per_plane: 0,
            planes: Vec::new(),
            tile_bits: Vec::new(),
            touched: Vec::new(),
            has_ramp: false,
        }
    }

    /// Reset for reuse on a grid of `(plane_count, tile_shape)` without
    /// reallocating when already sized to match.
    pub(crate) fn reset_for(&mut self, plane_count: usize, tile_shape: [u32; 2]) {
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = tile_shape[0].div_ceil(tile_side);
        let tiles_y = tile_shape[1].div_ceil(tile_side);
        let words_per_plane = ((tiles_x as usize) * (tiles_y as usize)).div_ceil(64);
        let bits_len = plane_count * words_per_plane;
        if self.planes.len() != plane_count || self.tile_bits.len() != bits_len {
            self.planes.clear();
            self.planes.resize(plane_count, PlaneDirty::EMPTY);
            self.tile_bits.clear();
            self.tile_bits.resize(bits_len, 0);
        } else {
            for &plane_u32 in &self.touched {
                let p = plane_u32 as usize;
                self.planes[p] = PlaneDirty::EMPTY;
                let base = p * words_per_plane;
                self.tile_bits[base..base + words_per_plane].fill(0);
            }
        }
        self.tiles_x = tiles_x;
        self.words_per_plane = words_per_plane;
        self.touched.clear();
        self.has_ramp = false;
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn include(&mut self, record: &SampleRecord, half: [u16; 2]) {
        let mut run = PlaneDirtyRun::new(self);
        run.include_record(self, record, half);
        run.flush(self);
    }

    /// Mark all `128×128` tiles covered by `[lo_x..hi_x, lo_y..hi_y]` using
    /// shift-only `>> 7` indexing and loop-free updates for `<= 2×2` tile spans.
    #[inline]
    pub(crate) fn mark_tiles_shift(
        &mut self,
        plane: usize,
        lo_x: u32,
        lo_y: u32,
        hi_x: u32,
        hi_y: u32,
    ) {
        let tx0 = lo_x >> 7;
        let tx1 = (hi_x - 1) >> 7;
        let ty0 = lo_y >> 7;
        let ty1 = (hi_y - 1) >> 7;
        let base = plane * self.words_per_plane;
        let tiles_x = self.tiles_x;
        if tx1 - tx0 <= 1 && ty1 - ty0 <= 1 {
            let mut set = |tx: u32, ty: u32| {
                let bit = (ty * tiles_x + tx) as usize;
                self.tile_bits[base + (bit >> 6)] |= 1_u64 << (bit & 63);
            };
            set(tx0, ty0);
            if tx1 != tx0 {
                set(tx1, ty0);
            }
            if ty1 != ty0 {
                set(tx0, ty1);
                if tx1 != tx0 {
                    set(tx1, ty1);
                }
            }
        } else {
            for ty in ty0..=ty1 {
                let row_tile = ty * tiles_x;
                for tx in tx0..=tx1 {
                    let bit = (row_tile + tx) as usize;
                    self.tile_bits[base + (bit >> 6)] |= 1_u64 << (bit & 63);
                }
            }
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.has_ramp |= other.has_ramp;
        if other.touched.is_empty() {
            return;
        }
        if self.planes.is_empty() {
            *self = other.clone();
            return;
        }
        for &plane_u32 in &other.touched {
            let p = plane_u32 as usize;
            let src = other.planes[p];
            let dst = &mut self.planes[p];
            if dst.samples == 0 {
                self.touched.push(plane_u32);
            }
            dst.samples = dst.samples.saturating_add(src.samples);
            dst.low[0] = dst.low[0].min(src.low[0]);
            dst.low[1] = dst.low[1].min(src.low[1]);
            dst.high[0] = dst.high[0].max(src.high[0]);
            dst.high[1] = dst.high[1].max(src.high[1]);
            let base = p * self.words_per_plane;
            for w in 0..self.words_per_plane {
                self.tile_bits[base + w] |= other.tile_bits[base + w];
            }
        }
    }
}

/// Register-buffered bounding-box accumulator for one active plane.
///
/// For small grids (`words_per_plane == 1`, e.g. `<= 1024²`), tile bits are
/// populated once per plane run from `[low..high]`. For larger grids, tile bits
/// are marked per sample via shift-only `>> 7` indexing so sparse UV tracks do
/// not dirty empty corners.
pub(crate) struct PlaneDirtyRun {
    plane: u32,
    low: [u32; 2],
    high: [u32; 2],
    samples: u32,
    small_grid: bool,
}

impl PlaneDirtyRun {
    #[inline]
    pub(crate) fn new(dirty: &DirtyBatch) -> Self {
        Self {
            plane: 0,
            low: [u32::MAX; 2],
            high: [0; 2],
            samples: 0,
            small_grid: dirty.words_per_plane == 1,
        }
    }

    /// Include an unclipped whole-support rectangle `[origin..origin + support]`.
    #[inline]
    pub(crate) fn include_rect(
        &mut self,
        dirty: &mut DirtyBatch,
        plane: u32,
        lo_x: u32,
        lo_y: u32,
        hi_x: u32,
        hi_y: u32,
    ) {
        if self.samples != 0 && self.plane != plane {
            self.flush(dirty);
        }
        if self.samples == 0 {
            self.plane = plane;
            self.low = [lo_x, lo_y];
            self.high = [hi_x, hi_y];
        } else {
            if lo_x < self.low[0] {
                self.low[0] = lo_x;
            }
            if lo_y < self.low[1] {
                self.low[1] = lo_y;
            }
            if hi_x > self.high[0] {
                self.high[0] = hi_x;
            }
            if hi_y > self.high[1] {
                self.high[1] = hi_y;
            }
        }
        self.samples = self.samples.saturating_add(1);
        if !self.small_grid {
            dirty.mark_tiles_shift(plane as usize, lo_x, lo_y, hi_x, hi_y);
        }
    }

    /// Include a possibly clipped `SampleRecord`, ignoring empty intersections.
    #[inline]
    pub(crate) fn include_record(
        &mut self,
        dirty: &mut DirtyBatch,
        record: &SampleRecord,
        half: [u16; 2],
    ) {
        let mut lo = [0_u32; 2];
        let mut hi = [0_u32; 2];
        for (axis, radius) in half.into_iter().enumerate() {
            let start = record.origin[axis];
            let l = start.max(record.clip_low[axis]);
            let h = start
                .saturating_add(2 * i32::from(radius) + 1)
                .min(record.clip_high[axis]);
            if h <= l {
                return;
            }
            lo[axis] = l as u32;
            hi[axis] = h as u32;
        }
        self.include_rect(dirty, record.plane, lo[0], lo[1], hi[0], hi[1]);
    }

    /// Flush the accumulated plane bounding box (and small-grid tile mask) into `dirty`.
    #[inline]
    pub(crate) fn flush(&mut self, dirty: &mut DirtyBatch) {
        if self.samples == 0 {
            return;
        }
        let plane = self.plane as usize;
        let entry = &mut dirty.planes[plane];
        if entry.samples == 0 {
            dirty.touched.push(self.plane);
        }
        entry.samples = entry.samples.saturating_add(self.samples);
        entry.low[0] = entry.low[0].min(self.low[0]);
        entry.low[1] = entry.low[1].min(self.low[1]);
        entry.high[0] = entry.high[0].max(self.high[0]);
        entry.high[1] = entry.high[1].max(self.high[1]);
        if self.small_grid {
            let tx0 = self.low[0] >> 7;
            let tx1 = (self.high[0] - 1) >> 7;
            let ty0 = self.low[1] >> 7;
            let ty1 = (self.high[1] - 1) >> 7;
            let width_bits = tx1 - tx0 + 1;
            let row_mask = (u64::MAX >> (64 - width_bits)) << tx0;
            let tiles_x = dirty.tiles_x;
            let mut bits = 0_u64;
            for ty in ty0..=ty1 {
                bits |= row_mask << (ty * tiles_x);
            }
            dirty.tile_bits[plane] |= bits;
        }
        self.samples = 0;
        self.low = [u32::MAX; 2];
        self.high = [0; 2];
    }
}

/// Register-buffered `UnitSum` `sumwt` accumulator over one
/// `(plane, w_positive)` run, preserving exact CPU `f64` addition order by
/// loading prior `sumwt` on run start and storing back once on flush.
pub(crate) struct SumwtRun {
    active: bool,
    plane: usize,
    w_positive: bool,
    gpols: usize,
    data_terms: usize,
    psf_terms: usize,
    data: [[f64; MAX_TERMS]; MAX_POLS],
    psf: [[f64; MAX_TERMS]; MAX_POLS],
}

impl SumwtRun {
    #[inline]
    pub(crate) fn new(gpols: usize, data_terms: usize, psf_terms: usize) -> Self {
        Self {
            active: false,
            plane: 0,
            w_positive: false,
            gpols,
            data_terms,
            psf_terms,
            data: [[0.0; MAX_TERMS]; MAX_POLS],
            psf: [[0.0; MAX_TERMS]; MAX_POLS],
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add(
        &mut self,
        plane: usize,
        w_positive: bool,
        spectral: f32,
        weights: &[f32],
        adjoint_routes: &[Routes; 2],
        layout: &AccumulatorLayout,
        terms: &Range<usize>,
        psf_terms: Option<&Range<usize>>,
        sumwt: &mut [f64],
    ) {
        debug_assert!(
            psf_terms.is_none_or(|p| p.end <= terms.start || p.start >= terms.end),
            "SumwtRun expects disjoint data and PSF term ranges"
        );
        if self.active && (self.plane != plane || self.w_positive != w_positive) {
            self.flush(layout, terms, psf_terms, sumwt);
        }
        if !self.active {
            self.plane = plane;
            self.w_positive = w_positive;
            for gpol in 0..self.gpols {
                let first = layout.block_index(plane, gpol, 0);
                for (t, term) in terms.clone().enumerate() {
                    self.data[gpol][t] = sumwt[first + term];
                }
                if let Some(psf) = psf_terms {
                    for (t, term) in psf.clone().enumerate() {
                        self.psf[gpol][t] = sumwt[first + term];
                    }
                }
            }
            self.active = true;
        }
        let max_terms = self.data_terms.max(self.psf_terms);
        if max_terms == 1 && self.psf_terms == 0 {
            for &Route { gpol, vpol, .. } in adjoint_routes[usize::from(w_positive)].iter() {
                let w = weights[vpol];
                if w != 0.0 {
                    self.data[gpol][0] += f64::from(w);
                }
            }
            return;
        }
        let mut powers = [0.0_f64; MAX_TERMS];
        let s = f64::from(spectral);
        let mut p = 1.0_f64;
        for target in &mut powers[..max_terms] {
            *target = p;
            p *= s;
        }
        for &Route { gpol, vpol, .. } in adjoint_routes[usize::from(w_positive)].iter() {
            let w = weights[vpol];
            if w == 0.0 {
                continue;
            }
            let wf = f64::from(w);
            for (t, &power) in powers[..self.data_terms].iter().enumerate() {
                self.data[gpol][t] += wf * power;
            }
            for (t, &power) in powers[..self.psf_terms].iter().enumerate() {
                self.psf[gpol][t] += wf * power;
            }
        }
    }

    #[inline]
    pub(crate) fn flush(
        &mut self,
        layout: &AccumulatorLayout,
        terms: &Range<usize>,
        psf_terms: Option<&Range<usize>>,
        sumwt: &mut [f64],
    ) {
        if !self.active {
            return;
        }
        for gpol in 0..self.gpols {
            let first = layout.block_index(self.plane, gpol, 0);
            for (t, term) in terms.clone().enumerate() {
                sumwt[first + term] = self.data[gpol][t];
            }
            if let Some(psf) = psf_terms {
                for (t, term) in psf.clone().enumerate() {
                    sumwt[first + term] = self.psf[gpol][t];
                }
            }
        }
        self.active = false;
    }
}

/// Register-buffered single-term `UnitSum` `sumwt` accumulator for
/// `prepare_linear_cube_standard` (`[f64; MAX_POLS]`), preserving exact CPU
/// `f64` addition order.
pub(crate) struct SingleSumwtRun {
    active: bool,
    plane: usize,
    w_positive: bool,
    gpols: usize,
    acc: [f64; MAX_POLS],
}

impl SingleSumwtRun {
    #[inline]
    pub(crate) fn new(gpols: usize) -> Self {
        Self {
            active: false,
            plane: 0,
            w_positive: false,
            gpols,
            acc: [0.0; MAX_POLS],
        }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add(
        &mut self,
        plane: usize,
        w_positive: bool,
        weights: &[f32],
        adjoint_routes: &[Routes; 2],
        layout: &AccumulatorLayout,
        term: usize,
        sumwt: &mut [f64],
    ) {
        if self.active && (self.plane != plane || self.w_positive != w_positive) {
            self.flush(layout, term, sumwt);
        }
        if !self.active {
            self.plane = plane;
            self.w_positive = w_positive;
            for gpol in 0..self.gpols {
                self.acc[gpol] = sumwt[layout.block_index(plane, gpol, term)];
            }
            self.active = true;
        }
        for &Route { gpol, vpol, .. } in adjoint_routes[usize::from(w_positive)].iter() {
            let w = weights[vpol];
            if w != 0.0 {
                self.acc[gpol] += f64::from(w);
            }
        }
    }

    #[inline]
    pub(crate) fn flush(&mut self, layout: &AccumulatorLayout, term: usize, sumwt: &mut [f64]) {
        if !self.active {
            return;
        }
        for gpol in 0..self.gpols {
            sumwt[layout.block_index(self.plane, gpol, term)] = self.acc[gpol];
        }
        self.active = false;
    }
}

#[cfg(test)]
mod tests {
    use super::{DirtyBatch, PlaneDirty};
    use crate::records::SampleRecord;

    #[test]
    fn fold_bounds_cover_every_clipped_tap_and_merge_sub_blocks() {
        let mut dirty = DirtyBatch::new(2, [256, 256]);
        // Negative origins and empty support occur along tile boundaries.
        let mut record = SampleRecord {
            origin: [-2, 11],
            clip_low: [0, 12],
            clip_high: [18, 19],
            plane: 0,
            ..SampleRecord::default()
        };
        dirty.include(&record, [3, 1]);
        assert_eq!(
            dirty.planes[0],
            PlaneDirty {
                low: [0, 12],
                high: [5, 14],
                samples: 1,
            }
        );
        assert_eq!(dirty.planes[1], PlaneDirty::EMPTY);
        record.origin = [11, 2];
        dirty.include(&record, [3, 1]);
        assert_eq!(dirty.planes[0].samples, 1);

        let mut second = DirtyBatch::new(2, [256, 256]);
        record.origin = [16, 1];
        record.clip_low = [0, 0];
        second.include(&record, [4, 5]);
        dirty.merge(&second);
        dirty.merge(&DirtyBatch::empty());
        assert_eq!(
            dirty.planes[0],
            PlaneDirty {
                low: [0, 1],
                high: [18, 14],
                samples: 2,
            }
        );
        // Only tile (0, 0) on plane 0 should be marked dirty.
        assert_eq!(dirty.tile_bits[0], 1);
        assert_eq!(dirty.tile_bits[dirty.words_per_plane], 0);
    }

    #[test]
    fn large_grid_shift_marks_cover_all_spanned_tiles() {
        let mut dirty = DirtyBatch::new(1, [2048, 2048]);
        assert!(dirty.words_per_plane > 1);
        // Spans tiles (0, 0), (1, 0), (0, 1), (1, 1) on a 16x16 tile grid.
        dirty.mark_tiles_shift(0, 120, 120, 136, 136);
        let expected = (1_u64 << 0) | (1_u64 << 1) | (1_u64 << 16) | (1_u64 << 17);
        assert_eq!(dirty.tile_bits[0], expected);
    }
}
