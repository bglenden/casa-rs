// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct-to-ring-slot host filling for uniform, standard, single-lane
//! dispatches (`DirectRingFiller`), bypassing intermediate `SampleBuffer` and
//! `LinearCubePair` allocations, `order` writes, and slice compaction (#482).
//!
//! Implemented strictly in safe, single-threaded Rust.

use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use casa_imaging_operator::{
    AccumulatorLayout, CellLocation, ConvolutionFunctionSet, DeviceCells, GridEdge,
    HermitianSymmetry, KernelNormalisation, Mode, NativeSource, OperatorError, Placement,
    PreparedModelGrids, TapUse,
};
use num_complex::Complex32;

use super::bin_tile::{
    MAX_UNIQUE_LEGS_PER_SLOT, NO_UNIQUE_LEG, SliceBinner, UniqueModelLeg, bin_tile_kernel_eligible,
    ensure_bin_leg_refs, merge_direct_bin_plans,
};
use super::bounds::{BoundsSpec, BoundsTracker};
use super::fixed::{BlockBounds, MetalGrid, ModelCopy};
use super::linear_cube::{
    LinearTableInfo, PackedLinearSample, ResolvedLeg, pack_linear_sample_with_legs,
    resolve_uniform_leg,
};
use super::state::Bucket;
use super::{Kernel, MetalBackend, THREAD_TAPS, device_cells};
use crate::records::{
    DirtyBatch, LinearPairRecord, MAX_POLS, MAX_TERMS, Params, PlaneDirtyRun, RouteTable,
    SampleRecord, SingleSumwtRun, StandardTableInfo, SumwtRun, Targets, prepare_standard_one,
    tile_extent,
};
use crate::{LinearCubePair, MAX_SUB, RING};

/// Pre-resolved uniform kernel metadata shared across all worker slices.
#[derive(Clone, Copy)]
struct DirectTableInfo {
    adj: StandardTableInfo,
    fwd_index: u32,
    fwd_oversampling: u16,
    fwd_half_support: [u16; 2],
    fwd_dense: bool,
    fwd_conj: [bool; 2],
    pointing_shift: bool,
    all_separable: bool,
    all_spheroidal7: bool,
}

impl DirectTableInfo {
    fn linear_adj(self) -> LinearTableInfo {
        LinearTableInfo {
            index: self.adj.index,
            oversampling: self.adj.oversampling,
            half_support: self.adj.half_support,
            dense: self.adj.dense,
            conj: self.adj.adj_conj,
        }
    }

    fn linear_fwd(self) -> LinearTableInfo {
        LinearTableInfo {
            index: self.fwd_index,
            oversampling: self.fwd_oversampling,
            half_support: self.fwd_half_support,
            dense: self.fwd_dense,
            conj: self.fwd_conj,
        }
    }
}

/// Reusable per-slice accumulator scratch for [`DirectRingFiller`].
struct DirectChunkState {
    dirty: DirtyBatch,
    bounds: BlockBounds,
    sumwt: Vec<f64>,
    binner: SliceBinner,
}

impl DirectChunkState {
    fn new() -> Self {
        Self {
            dirty: DirtyBatch::empty(),
            bounds: BlockBounds::empty(),
            sumwt: Vec::new(),
            binner: SliceBinner::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reset_for(
        &mut self,
        planes: usize,
        tile_shape: [u32; 2],
        num_blocks: usize,
        sw_len: usize,
        bin_enabled: bool,
        leg_cap: usize,
        track_legs: bool,
    ) {
        self.dirty.reset_for(planes, tile_shape);
        self.bounds.reset_for(num_blocks);
        self.binner
            .reset(bin_enabled, tile_shape, leg_cap, track_legs);
        if sw_len > 0 {
            self.sumwt.clear();
            self.sumwt.resize(sw_len, 0.0_f64);
        } else {
            self.sumwt.clear();
        }
    }
}

/// Reusable host scratch across [`DirectRingFiller`] dispatches so streaming
/// `MAX_SUB`-bounded slices incurs zero per-slot heap allocations.
pub struct DirectFillScratch {
    offsets: Vec<usize>,
    written: Vec<usize>,
    chunks: Vec<DirectChunkState>,
    merged_dirty: DirtyBatch,
    merged_bounds: BlockBounds,
}

impl Default for DirectFillScratch {
    fn default() -> Self {
        Self {
            offsets: Vec::new(),
            written: Vec::new(),
            chunks: Vec::new(),
            merged_dirty: DirtyBatch::empty(),
            merged_bounds: BlockBounds::empty(),
        }
    }
}

impl DirectFillScratch {
    /// Create empty reusable scratch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

pub use casa_imaging_operator::DirectFillWork;

/// Reserved ring-slot writer allowing worker threads to place samples directly
/// into disjoint slices of Metal shared memory with zero intermediate buffers,
/// zero `order` writes, and zero slice compaction.
pub struct DirectRingFiller<'a> {
    backend: &'a mut MetalBackend,
    slot: usize,
    kernel: Kernel,
    capacity: usize,
    npol: usize,
    model_buf: Option<&'a ModelCopy>,
    model_info: Option<(f32, bool)>,
    grid: &'a Arc<MetalGrid>,
    cells: &'a DeviceCells,
    sumwt: Option<&'a mut [f64]>,
    adj_layout: &'a AccumulatorLayout,
    model_layout: Option<&'a AccumulatorLayout>,
    term_range: Range<usize>,
    psf_terms: Option<Range<usize>>,
    half_plane: bool,
    adjoint_hp: bool,
    model_hp: bool,
    params: Params,
    table: DirectTableInfo,
    adjoint_routes: [crate::records::Routes; 2],
    lut: Vec<(f32, f32, bool)>,
    started: Instant,
    slice_count: usize,
}

impl<'a> DirectRingFiller<'a> {
    /// Maximum samples reserved in this ring slot (`<= MAX_SUB`).
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Visibility polarization count per sample.
    #[must_use]
    pub fn npol(&self) -> usize {
        self.npol
    }

    /// Whether this slot accepts linear-cube pairs via [`DirectSlice::push_linear_cube`].
    #[must_use]
    pub fn is_linear_cube(&self) -> bool {
        self.kernel == Kernel::LinearCubeResidual
    }

    /// Oversampling factor of the uniform adjoint convolution table.
    #[must_use]
    pub fn adjoint_oversampling(&self) -> u16 {
        self.table.adj.oversampling
    }

    /// Half-support `[hx, hy]` of the uniform adjoint convolution table.
    #[must_use]
    pub fn adjoint_half_support(&self) -> [u16; 2] {
        self.table.adj.half_support
    }

    /// Oversampling factor of the uniform forward convolution table.
    #[must_use]
    pub fn forward_oversampling(&self) -> u16 {
        self.table.fwd_oversampling
    }

    /// Split the reserved ring slot into `slice_count` disjoint, `Send` worker
    /// slices backed directly by shared Metal buffers and per-slice scratch.
    ///
    /// Drop all returned slices (or call [`DirectSlice::finish`]) before
    /// calling [`Self::commit`].
    ///
    /// # Panics
    ///
    /// Panics when `slice_count == 0` or `slice_count > self.capacity()`.
    pub fn slices_mut<'s>(
        &'s mut self,
        slice_count: usize,
        scratch: &'s mut DirectFillScratch,
    ) -> Vec<DirectSlice<'s>> {
        assert!(slice_count > 0, "direct fill needs at least one slice");
        assert!(
            slice_count <= self.capacity,
            "direct fill slice_count ({slice_count}) exceeds capacity ({})",
            self.capacity
        );
        self.slice_count = slice_count;
        let model_aligned = self
            .model_layout
            .is_none_or(|_| self.adjoint_hp == self.model_hp);
        let bin_enabled = bin_tile_kernel_eligible(
            self.kernel,
            self.grid.dims,
            &self.params,
            self.table.all_spheroidal7,
            self.backend.bin_tile_enabled,
            model_aligned,
        );
        let track_legs = bin_enabled && self.kernel == Kernel::LinearCubeResidual;
        let (base_len, rem) = reset_slice_scratch(
            scratch,
            slice_count,
            self.capacity,
            self.adj_layout.planes().len(),
            self.params.tile_shape,
            self.grid.dims.num_blocks(),
            self.sumwt.as_deref().map_or(0, <[f64]>::len),
            bin_enabled,
            track_legs,
        );

        let slot_ref = &mut self.backend.ring[self.slot];
        let mut records = slot_ref.records.slice_mut::<SampleRecord>(self.capacity);
        let mut values = slot_ref
            .values
            .slice_mut::<Complex32>(self.capacity * self.npol);
        let mut weights = slot_ref.weights.slice_mut::<f32>(self.capacity * self.npol);
        let mut order = slot_ref.order.slice_mut::<u32>(self.capacity);
        let mut leg_refs = (track_legs
            && slot_ref.leg_refs.bytes >= self.capacity * size_of::<u32>())
        .then(|| slot_ref.leg_refs.slice_mut::<u32>(self.capacity));
        let mut norms = (self.kernel == Kernel::Residual).then(|| {
            slot_ref
                .norms
                .slice_mut::<Complex32>(self.capacity * self.npol)
        });
        let mut pair_out = (self.kernel == Kernel::LinearCubeResidual).then(|| {
            slot_ref
                .sources
                .slice_mut::<LinearPairRecord>(self.capacity)
        });

        let geometry = self.adj_layout.geometry();
        let shape = geometry.grid_shape();
        let cx = (shape[0] / 2) as i64;
        let tile_full_clip = [[0; 2], self.adj_layout.tile().shape.map(tile_extent)];
        let is_linear = self.kernel == Kernel::LinearCubeResidual;
        let npol = self.npol;
        let gpols = self.params.gpols as usize;
        let data_terms = self.term_range.len();
        let psf_term_len = self.psf_terms.as_ref().map_or(0, Range::len);
        let (adj_tap_abs, _, adj_dense) = self.lut[self.table.adj.index as usize];
        let (_, fwd_l1, fwd_dense) = self.lut[self.table.fwd_index as usize];
        let spec = SliceParams {
            kernel: self.kernel,
            npol,
            gpols,
            terms: self.params.terms as usize,
            term_base: self.params.term_base as usize,
            term_count: self.params.term_count as usize,
            psf_term_base: self.params.psf_term_base as usize,
            psf_term_count: self.params.psf_term_count as usize,
            model_terms: self.params.model_terms as usize,
            weighted: self.params.weighted != 0,
            has_model: self.model_layout.is_some(),
            adjoint_hp: self.adjoint_hp,
            model_hp: self.model_hp,
            shape,
            cx,
            tile_full_clip,
            linear_term: self.term_range.start,
            adj_layout: self.adj_layout,
            model_layout: self.model_layout,
            term_range: self.term_range.clone(),
            psf_terms: self.psf_terms.clone(),
            adjoint: &self.params.adjoint,
            conj_gpol: if self.adjoint_hp {
                self.params.conj_gpol
            } else {
                [0, 1, 2, 3]
            },
            adjoint_routes: &self.adjoint_routes,
            model_info: self.model_info,
            table: self.table,
            adj_tap_abs,
            adj_dense,
            fwd_l1,
            fwd_dense,
            lut: self.lut.as_slice(),
        };

        let mut out = Vec::with_capacity(slice_count);
        for (i, (chunk, written_slot)) in scratch.chunks[..slice_count]
            .iter_mut()
            .zip(scratch.written.iter_mut())
            .enumerate()
        {
            let slice_len = base_len + usize::from(i < rem);
            let slice_offset = scratch.offsets[i];
            let cell_len = slice_len * npol;
            let (rec_s, rest_rec) = records.split_at_mut(slice_len);
            records = rest_rec;
            let (val_s, rest_val) = values.split_at_mut(cell_len);
            values = rest_val;
            let (wt_s, rest_wt) = weights.split_at_mut(cell_len);
            weights = rest_wt;
            let (ord_s, rest_ord) = order.split_at_mut(slice_len);
            order = rest_ord;
            let leg_ref_s = leg_refs.take().map(|slice| {
                let (head, tail) = slice.split_at_mut(slice_len);
                leg_refs = Some(tail);
                head
            });
            let norm_s = norms.take().map(|slice| {
                let (head, tail) = slice.split_at_mut(cell_len);
                norms = Some(tail);
                head
            });
            let pair_s = pair_out.take().map(|slice| {
                let (head, tail) = slice.split_at_mut(slice_len);
                pair_out = Some(tail);
                head
            });
            let sw_opt = (!chunk.sumwt.is_empty()).then_some(chunk.sumwt.as_mut_slice());
            let dirty_run = PlaneDirtyRun::new(&chunk.dirty);
            let sumwt_run = (!is_linear && sw_opt.is_some())
                .then(|| SumwtRun::new(gpols, data_terms, psf_term_len));
            let single_sumwt_run =
                (is_linear && sw_opt.is_some()).then(|| SingleSumwtRun::new(gpols));
            let bounds_spec = BoundsSpec {
                kernel: spec.kernel,
                npol: spec.npol,
                gpols: spec.gpols,
                terms: spec.terms,
                term_base: spec.term_base,
                term_count: spec.term_count,
                psf_term_base: spec.psf_term_base,
                psf_term_count: spec.psf_term_count,
                model_terms: spec.model_terms,
                weighted: spec.weighted,
                adjoint: spec.adjoint,
                conj_gpol: spec.conj_gpol,
                model_info: spec.model_info,
                lut: spec.lut,
            };
            if !adj_tap_abs.is_finite() {
                chunk.bounds.has_nonfinite = true;
            }
            let tracker = if chunk.bounds.has_nonfinite {
                None
            } else {
                Some(BoundsTracker::new(bounds_spec, &mut chunk.bounds))
            };
            out.push(DirectSlice {
                records: rec_s,
                values: val_s,
                weights: wt_s,
                order: ord_s,
                leg_refs: leg_ref_s,
                slice_offset,
                norms: norm_s,
                pair_out: pair_s,
                dirty: &mut chunk.dirty,
                dirty_run,
                sumwt: sw_opt,
                sumwt_run,
                single_sumwt_run,
                tracker,
                binner: &mut chunk.binner,
                row_leg_cache: [(u64::MAX, ResolvedLeg::default(), NO_UNIQUE_LEG); 2],
                row_leg_cache_active: false,
                written: written_slot,
                finished: false,
                spec: spec.clone(),
            });
        }
        out
    }

    /// Merge per-slice `sumwt`, `dirty`, and `bounds`, emit `use_order = false`
    /// buckets for each non-empty worker slice, and dispatch the ring slot.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] if command preparation, submission, or
    /// completion fails.
    pub fn commit(mut self, scratch: &mut DirectFillScratch) -> Result<(), OperatorError> {
        let slice_count = self.slice_count;
        if slice_count == 0 {
            return Ok(());
        }
        let planes = self.adj_layout.planes().len();
        let tile_shape = self.params.tile_shape;
        let num_blocks = self.grid.dims.num_blocks();
        scratch.merged_dirty.reset_for(planes, tile_shape);
        scratch.merged_bounds.reset_for(num_blocks);

        let mut total_written = 0_usize;
        let model_aligned = self
            .model_layout
            .is_none_or(|_| self.adjoint_hp == self.model_hp);
        let device = self.backend.device;
        let bin_tile_ok = bin_tile_kernel_eligible(
            self.kernel,
            self.grid.dims,
            &self.params,
            self.table.all_spheroidal7,
            self.backend.bin_tile_enabled,
            model_aligned,
        );
        let slot_ref = &mut self.backend.ring[self.slot];
        slot_ref.buckets.clear();
        slot_ref.tile_plan.clear();
        slot_ref.bin_plan.clear();
        slot_ref.all_separable = self.table.all_separable;
        slot_ref.all_spheroidal7 = self.table.all_spheroidal7;
        for i in 0..slice_count {
            let len = scratch.written[i];
            if len == 0 {
                continue;
            }
            let chunk = &scratch.chunks[i];
            scratch.merged_dirty.merge(&chunk.dirty);
            scratch.merged_bounds.merge(&chunk.bounds);
            if let Some(dst) = self.sumwt.as_deref_mut() {
                for (acc, &value) in dst.iter_mut().zip(&chunk.sumwt) {
                    *acc += value;
                }
            }
            slot_ref.buckets.push(Bucket {
                offset: scratch.offsets[i],
                len,
                single: true,
                separable: self.table.all_separable,
                ramp_stride: 0,
                use_order: false,
                hot_tile: None,
                cache_tap: false,
                tap_stride: 0,
            });
            total_written += len;
        }
        if total_written == 0 {
            return Ok(());
        }
        if bin_tile_ok {
            let binners: Vec<&SliceBinner> = scratch.chunks[..slice_count]
                .iter()
                .map(|c| &c.binner)
                .collect();
            merge_direct_bin_plans(
                device,
                slot_ref,
                self.kernel,
                self.npol,
                model_aligned,
                &scratch.written[..slice_count],
                &binners,
            )?;
        } else {
            slot_ref.bin_plan.direct_fill = true;
        }
        if self.kernel == Kernel::Residual && bin_tile_ok && !slot_ref.bin_plan.active {
            let norms_all = slot_ref
                .norms
                .slice_mut::<Complex32>(self.capacity * self.npol);
            for i in 0..slice_count {
                let len = scratch.written[i];
                if len > 0 {
                    let base = scratch.offsets[i] * self.npol;
                    norms_all[base..base + len * self.npol].fill(Complex32::new(1.0, 0.0));
                }
            }
        }
        self.backend.usage.applies += 1;
        self.backend.usage.samples += total_written as u64;
        if matches!(self.kernel, Kernel::Residual | Kernel::LinearCubeResidual) {
            self.backend.usage.predicted += total_written as u64;
        }
        self.backend.usage.sub_blocks += 1;
        self.backend.usage.prepare += self.started.elapsed();
        if let Some(sw) = self.sumwt.as_deref() {
            self.grid.lock_meta().record_sumwt(sw);
        }
        let used_twosum = self.backend.dispatch_prepared_slot(
            self.slot,
            self.kernel,
            Some(self.grid),
            self.model_buf,
            None,
            &scratch.merged_dirty,
            &scratch.merged_bounds,
            &self.params,
            0..total_written,
            self.half_plane,
            model_aligned,
            false,
        )?;
        let defer = self.backend.defer_grid;
        if !defer {
            if used_twosum || self.backend.fold_tracker.has_dirty() {
                self.backend.flush_folds(true)?;
            }
            self.backend.flush_fixed_publishes()?;
            let mut result = self.backend.wait(self.slot).map(|_| ());
            let folds = self.backend.wait_folds();
            if result.is_ok() {
                result = folds;
            }
            let published = self.backend.wait_publish_with(result.is_ok());
            if result.is_ok() {
                result = published;
            }
            let hi = self.backend.drain_grid_svd_hi(self.grid);
            if result.is_ok() {
                result = hi;
            }
            let overflow = self.backend.check_overflow_flag();
            if result.is_ok() {
                result = overflow;
            }
            if let Err(err) = &result {
                self.grid.poison(err.clone());
            }
            self.backend.usage.failed |= result.is_err();
            return result;
        }
        if let Some(command) = self.backend.last_committed.clone() {
            let grid_arc = Arc::clone(self.grid);
            let target_gen = grid_arc.lock_meta().write_gen;
            self.backend
                .defer_cells_wait(self.cells, command, grid_arc, target_gen);
        }
        Ok(())
    }
}

#[derive(Clone)]
struct SliceParams<'a> {
    kernel: Kernel,
    npol: usize,
    gpols: usize,
    terms: usize,
    term_base: usize,
    term_count: usize,
    psf_term_base: usize,
    psf_term_count: usize,
    model_terms: usize,
    weighted: bool,
    has_model: bool,
    adjoint_hp: bool,
    model_hp: bool,
    shape: [usize; 2],
    cx: i64,
    tile_full_clip: [[i32; 2]; 2],
    linear_term: usize,
    adj_layout: &'a AccumulatorLayout,
    model_layout: Option<&'a AccumulatorLayout>,
    term_range: Range<usize>,
    psf_terms: Option<Range<usize>>,
    adjoint: &'a [RouteTable; 2],
    conj_gpol: [u8; 4],
    adjoint_routes: &'a [crate::records::Routes; 2],
    model_info: Option<(f32, bool)>,
    table: DirectTableInfo,
    adj_tap_abs: f32,
    adj_dense: bool,
    fwd_l1: f32,
    fwd_dense: bool,
    lut: &'a [(f32, f32, bool)],
}

/// Disjoint, `Send` slice backed directly by a reserved [`DirectRingFiller`]
/// ring slot's mapped buffers.
pub struct DirectSlice<'a> {
    records: &'a mut [SampleRecord],
    values: &'a mut [Complex32],
    weights: &'a mut [f32],
    order: &'a mut [u32],
    leg_refs: Option<&'a mut [u32]>,
    slice_offset: usize,
    norms: Option<&'a mut [Complex32]>,
    pair_out: Option<&'a mut [LinearPairRecord]>,
    dirty: &'a mut DirtyBatch,
    dirty_run: PlaneDirtyRun,
    sumwt: Option<&'a mut [f64]>,
    sumwt_run: Option<SumwtRun>,
    single_sumwt_run: Option<SingleSumwtRun>,
    tracker: Option<BoundsTracker<'a>>,
    binner: &'a mut SliceBinner,
    row_leg_cache: [(u64, ResolvedLeg, u16); 2],
    row_leg_cache_active: bool,
    written: &'a mut usize,
    finished: bool,
    spec: SliceParams<'a>,
}

impl DirectSlice<'_> {
    /// Total sample capacity reserved for this slice.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.records.len()
    }

    /// Number of in-bounds samples written to this slice so far.
    #[must_use]
    pub fn written(&self) -> usize {
        *self.written
    }

    /// Remaining sample slots before this slice is full.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.records.len() - *self.written
    }

    /// Prepare and write one standard (`Data`, `Psf`, `DataPsf`, or `Residual`)
    /// sample directly into the mapped ring slot, reusing `located` when
    /// already computed with [`DirectRingFiller::adjoint_oversampling`].
    ///
    /// Returns `true` if the sample fell inside the grid and was written, or
    /// `false` if it was skipped as off-grid.
    ///
    /// # Panics
    ///
    /// Panics if called on a linear-cube filler, when slice lengths mismatch
    /// `npol`, or when [`Self::remaining`] is `0`.
    pub fn push_standard(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        assert_ne!(
            self.spec.kernel,
            Kernel::LinearCubeResidual,
            "use push_linear_cube for LinearCubeResidual fillers"
        );
        let idx = *self.written;
        assert!(idx < self.records.len(), "direct fill slice overflow");
        let npol = self.spec.npol;
        assert_eq!(values.len(), npol, "values length must match npol");
        assert_eq!(weights.len(), npol, "weights length must match npol");

        let plane = self.spec.adj_layout.planes().local(placement.plane) as u32;
        let model_plane = self
            .spec
            .model_layout
            .map_or(0, |l| l.planes().local(placement.plane) as u32);
        let (record_val, whole, predicts, has_ramp) = prepare_standard_one(
            self.spec.adj_layout.geometry(),
            self.spec.shape,
            self.spec.cx,
            self.spec.adj_layout,
            self.spec.tile_full_clip,
            self.spec.adjoint_hp,
            self.spec.model_hp,
            true,
            self.spec.has_model,
            plane,
            model_plane,
            placement,
            located,
            self.spec.table.adj,
            self.spec.table.fwd_index,
            self.spec.table.fwd_oversampling,
            self.spec.table.fwd_half_support,
            self.spec.table.fwd_dense,
        );
        if !whole {
            return false;
        }
        if has_ramp {
            self.dirty.has_ramp = true;
        }
        self.records[idx] = record_val;
        let base = idx * npol;
        self.values[base..base + npol].copy_from_slice(values);
        self.weights[base..base + npol].copy_from_slice(weights);
        let has_unit_norm = if let Some(norms) = self.norms.as_deref_mut() {
            if !self.binner.is_enabled() {
                norms[base..base + npol].fill(Complex32::new(1.0, 0.0));
            }
            true
        } else {
            false
        };
        self.binner.record_sample(plane, record_val.origin);
        let lo_x = record_val.origin[0] as u32;
        let lo_y = record_val.origin[1] as u32;
        let hi_x = lo_x + 2 * u32::from(self.spec.table.adj.half_support[0]) + 1;
        let hi_y = lo_y + 2 * u32::from(self.spec.table.adj.half_support[1]) + 1;
        self.dirty_run
            .include_rect(self.dirty, plane, lo_x, lo_y, hi_x, hi_y);
        let w_positive = placement.w > 0.0;
        if let (Some(run), Some(sw)) = (self.sumwt_run.as_mut(), self.sumwt.as_deref_mut()) {
            run.add(
                plane as usize,
                w_positive,
                placement.spectral,
                weights,
                self.spec.adjoint_routes,
                self.spec.adj_layout,
                &self.spec.term_range,
                self.spec.psf_terms.as_ref(),
                sw,
            );
        }
        if let Some(tracker) = self.tracker.as_mut()
            && tracker.is_active()
        {
            tracker.record_sample_uniform(
                plane as usize,
                w_positive,
                self.spec.adj_tap_abs,
                self.spec.adj_dense,
                self.spec.fwd_l1,
                self.spec.fwd_dense,
                predicts,
                placement.gradient,
                placement.spectral,
                has_unit_norm,
                values,
                weights,
            );
        }
        *self.written = idx + 1;
        true
    }

    /// Hint that a new baseline row is starting so subsequent
    /// [`Self::push_linear_cube`] calls may cache per-plane model cell
    /// locations and deduplicated leg indices across channels of this row.
    #[inline]
    pub fn begin_linear_row(&mut self) {
        self.row_leg_cache_active = true;
        self.row_leg_cache = [(u64::MAX, ResolvedLeg::default(), NO_UNIQUE_LEG); 2];
    }

    #[inline]
    fn resolve_cached_leg(
        &mut self,
        model_layout: &AccumulatorLayout,
        placement: &Placement,
        location: CellLocation,
        pair: &LinearCubePair,
        leg: usize,
    ) -> (ResolvedLeg, u16) {
        let plane_u16 = pair.plane[leg];
        let alpha = pair.alpha[leg];
        if plane_u16 == LinearCubePair::UNUSED_PLANE || (alpha[0] == 0.0 && alpha[1] == 0.0) {
            return (ResolvedLeg::default(), NO_UNIQUE_LEG);
        }
        let cache_key = u64::from(plane_u16)
            | (u64::from(pair.cf_group[leg]) << 16)
            | (u64::from(pair.w_positive(leg)) << 32);
        if self.row_leg_cache_active {
            if self.row_leg_cache[leg].0 == cache_key {
                let (_, mut resolved, leg_idx) = self.row_leg_cache[leg];
                resolved.alpha = alpha;
                return (resolved, leg_idx);
            }
            let other = leg ^ 1;
            if self.row_leg_cache[other].0 == cache_key {
                let entry = self.row_leg_cache[other];
                self.row_leg_cache[leg] = entry;
                let (_, mut resolved, leg_idx) = entry;
                resolved.alpha = alpha;
                return (resolved, leg_idx);
            }
        }
        let resolved = resolve_uniform_leg(
            model_layout,
            model_layout.geometry(),
            model_layout.planes(),
            self.spec.model_hp,
            self.spec.cx,
            self.spec.shape,
            placement.u,
            placement.v,
            location,
            self.spec.table.adj.oversampling,
            self.spec.table.linear_fwd(),
            pair,
            leg,
        );
        let leg_idx = if resolved.predicts {
            self.binner.intern_leg(
                leg,
                UniqueModelLeg {
                    model_origin: resolved.origin,
                    model_plane: resolved.plane,
                    table: resolved.table,
                    fine: resolved.fine,
                    flags: u32::from(resolved.w_positive)
                        | (u32::from(resolved.conj_predicted) << 1),
                },
            )
        } else {
            NO_UNIQUE_LEG
        };
        if self.row_leg_cache_active {
            self.row_leg_cache[leg] = (cache_key, resolved, leg_idx);
        }
        (resolved, leg_idx)
    }

    /// Prepare and write one standard 2-plane linear-cube residual sample
    /// directly into the mapped ring slot, reusing `located` when already
    /// computed with [`DirectRingFiller::adjoint_oversampling`].
    ///
    /// Returns `true` if the sample fell inside the grid and was written, or
    /// `false` if it was skipped as off-grid.
    ///
    /// # Panics
    ///
    /// Panics if called on a non-linear-cube filler, when slice lengths
    /// mismatch `npol`, or when [`Self::remaining`] is `0`.
    pub fn push_linear_cube(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        pair: &LinearCubePair,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        assert_eq!(
            self.spec.kernel,
            Kernel::LinearCubeResidual,
            "use push_standard for non-linear fillers"
        );
        let idx = *self.written;
        assert!(idx < self.records.len(), "direct fill slice overflow");
        let npol = self.spec.npol;
        assert_eq!(values.len(), npol, "values length must match npol");
        assert_eq!(weights.len(), npol, "weights length must match npol");

        let geometry = self.spec.adj_layout.geometry();
        let location = located.unwrap_or_else(|| {
            geometry.locate(placement.u, placement.v, self.spec.table.adj.oversampling)
        });
        if !geometry.fits(location, self.spec.table.adj.half_support) {
            return false;
        }
        let model_layout = self.spec.model_layout.expect("linear cube has model");
        let (l0_res, leg0_idx) =
            self.resolve_cached_leg(model_layout, placement, location, pair, 0);
        let (l1_res, leg1_idx) =
            self.resolve_cached_leg(model_layout, placement, location, pair, 1);
        let PackedLinearSample {
            record: record_val,
            pair: pair_val,
            whole,
            l0,
            l1,
            has_ramp,
        } = pack_linear_sample_with_legs(
            self.spec.adj_layout,
            self.spec.tile_full_clip,
            self.spec.adjoint_hp,
            self.spec.table.pointing_shift,
            self.spec.table.linear_adj(),
            placement,
            location,
            l0_res,
            l1_res,
        );
        if !whole {
            return false;
        }
        if has_ramp {
            self.dirty.has_ramp = true;
        }
        self.records[idx] = record_val;
        if let Some(pair_out) = self.pair_out.as_deref_mut() {
            pair_out[idx] = pair_val;
        }
        let base = idx * npol;
        self.values[base..base + npol].copy_from_slice(values);
        self.weights[base..base + npol].copy_from_slice(weights);
        let plane = record_val.plane;
        self.binner.record_sample(plane, record_val.origin);
        if let Some(leg_refs) = self.leg_refs.as_deref_mut() {
            leg_refs[idx] = u32::from(leg0_idx) | (u32::from(leg1_idx) << 16);
        }
        let lo_x = record_val.origin[0] as u32;
        let lo_y = record_val.origin[1] as u32;
        let hi_x = lo_x + 2 * u32::from(self.spec.table.adj.half_support[0]) + 1;
        let hi_y = lo_y + 2 * u32::from(self.spec.table.adj.half_support[1]) + 1;
        self.dirty_run
            .include_rect(self.dirty, plane, lo_x, lo_y, hi_x, hi_y);
        let w_positive = placement.w > 0.0;
        if let (Some(run), Some(sw)) = (self.single_sumwt_run.as_mut(), self.sumwt.as_deref_mut()) {
            run.add(
                plane as usize,
                w_positive,
                weights,
                self.spec.adjoint_routes,
                self.spec.adj_layout,
                self.spec.linear_term,
                sw,
            );
        }
        if let Some(tracker) = self.tracker.as_mut()
            && tracker.is_active()
        {
            tracker.record_linear_cube_uniform(
                plane as usize,
                w_positive,
                self.spec.adj_tap_abs,
                self.spec.adj_dense,
                self.spec.fwd_l1,
                self.spec.fwd_dense,
                placement.gradient,
                (l0.0, l0.2),
                (l1.0, l1.2),
                values,
                weights,
            );
        }
        *self.written = idx + 1;
        true
    }

    fn flush_runs(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.binner
            .finalize(self.slice_offset, *self.written, self.order);
        self.dirty_run.flush(self.dirty);
        if let (Some(run), Some(sw)) = (self.sumwt_run.as_mut(), self.sumwt.as_deref_mut()) {
            run.flush(
                self.spec.adj_layout,
                &self.spec.term_range,
                self.spec.psf_terms.as_ref(),
                sw,
            );
        }
        if let (Some(run), Some(sw)) = (self.single_sumwt_run.as_mut(), self.sumwt.as_deref_mut()) {
            run.flush(self.spec.adj_layout, self.spec.linear_term, sw);
        }
        if let Some(tracker) = self.tracker.take() {
            tracker.finish();
        }
    }

    /// Flush buffered `dirty`, `sumwt`, and fixed-point bounds runs and return
    /// the number of written samples.
    #[must_use]
    pub fn finish(mut self) -> usize {
        self.flush_runs();
        *self.written
    }
}

impl Drop for DirectSlice<'_> {
    fn drop(&mut self) {
        self.flush_runs();
    }
}

#[allow(clippy::too_many_arguments)]
fn reset_slice_scratch(
    scratch: &mut DirectFillScratch,
    slice_count: usize,
    capacity: usize,
    planes: usize,
    tile_shape: [u32; 2],
    num_blocks: usize,
    sw_len: usize,
    bin_enabled: bool,
    track_legs: bool,
) -> (usize, usize) {
    scratch.offsets.clear();
    scratch.written.clear();
    scratch.offsets.reserve(slice_count);
    scratch.written.resize(slice_count, 0);
    while scratch.chunks.len() < slice_count {
        scratch.chunks.push(DirectChunkState::new());
    }
    let leg_cap = (MAX_UNIQUE_LEGS_PER_SLOT / slice_count.max(1)).max(1);
    for chunk in &mut scratch.chunks[..slice_count] {
        chunk.reset_for(
            planes,
            tile_shape,
            num_blocks,
            sw_len,
            bin_enabled,
            leg_cap,
            track_legs,
        );
    }
    let base_len = capacity / slice_count;
    let rem = capacity % slice_count;
    let mut cursor = 0_usize;
    for i in 0..slice_count {
        scratch.offsets.push(cursor);
        cursor += base_len + usize::from(i < rem);
    }
    (base_len, rem)
}

fn ensure_direct_slot_capacity(
    device: &crate::device::Device,
    slot_ref: &mut super::state::Slot,
    count: usize,
    npol: usize,
) -> Result<(), OperatorError> {
    if slot_ref.capacity < count || slot_ref.npol != npol {
        let capacity = count.max(slot_ref.capacity);
        slot_ref.records = device.buffer(capacity * size_of::<SampleRecord>())?;
        slot_ref.values = device.buffer(capacity * npol * size_of::<Complex32>())?;
        slot_ref.weights = device.buffer(capacity * npol * size_of::<f32>())?;
        slot_ref.norms = device.buffer(capacity * npol * size_of::<Complex32>())?;
        slot_ref.out = device.buffer(capacity * npol * size_of::<Complex32>())?;
        slot_ref.sources = device.buffer(capacity * size_of::<NativeSource>())?;
        slot_ref.order = device.buffer(capacity * size_of::<u32>())?;
        slot_ref.capacity = capacity;
        slot_ref.npol = npol;
    }
    Ok(())
}

type TableLut = Vec<(f32, f32, bool)>;

impl MetalBackend {
    fn resolve_direct_table(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        uniform_key: casa_imaging_operator::CfKey,
        mode: Mode,
        has_model: bool,
    ) -> Option<(DirectTableInfo, TableLut)> {
        let state = self.kernels.read_state();
        let adj_id = cf.tap_id(uniform_key, TapUse::Grid(mode));
        let adj_kt = state.known.get(&adj_id)?;
        let fwd_kt = if has_model {
            let fwd_id = cf.tap_id(uniform_key, TapUse::Predict);
            state.known.get(&fwd_id)?
        } else {
            adj_kt
        };
        let adj_taps_x = usize::from(adj_kt.half_support[0]) * 2 + 1;
        let adj_taps_y = usize::from(adj_kt.half_support[1]) * 2 + 1;
        let fwd_taps_x = usize::from(fwd_kt.half_support[0]) * 2 + 1;
        let fwd_taps_y = usize::from(fwd_kt.half_support[1]) * 2 + 1;
        if adj_taps_x * adj_taps_y > THREAD_TAPS || fwd_taps_x * fwd_taps_y > THREAD_TAPS {
            return None;
        }
        let max_idx = (adj_kt.index.max(fwd_kt.index) as usize) + 1;
        let mut lut = vec![(0.0_f32, 0.0_f32, false); max_idx];
        lut[adj_kt.index as usize] = (adj_kt.max_tap_abs, adj_kt.max_tap_l1, adj_kt.dense);
        lut[fwd_kt.index as usize] = (fwd_kt.max_tap_abs, fwd_kt.max_tap_l1, fwd_kt.dense);
        let adj_sep = !adj_kt.dense && adj_taps_x <= 16;
        let fwd_sep = !fwd_kt.dense && fwd_taps_x <= 16;
        let adj_sph7 = !adj_kt.dense && adj_kt.half_support == [3, 3] && adj_kt.oversampling == 100;
        let fwd_sph7 = !has_model
            || (!fwd_kt.dense && fwd_kt.half_support == [3, 3] && fwd_kt.oversampling == 100);
        let pred_conj = if has_model {
            [
                cf.prediction_conjugates(uniform_key, false),
                cf.prediction_conjugates(uniform_key, true),
            ]
        } else {
            [false, false]
        };
        let info = DirectTableInfo {
            adj: StandardTableInfo {
                index: adj_kt.index,
                oversampling: adj_kt.oversampling,
                half_support: adj_kt.half_support,
                dense: adj_kt.dense,
                adj_conj: [
                    cf.adjoint_conjugates(uniform_key, mode, false),
                    cf.adjoint_conjugates(uniform_key, mode, true),
                ],
                pred_conj,
            },
            fwd_index: fwd_kt.index,
            fwd_oversampling: fwd_kt.oversampling,
            fwd_half_support: fwd_kt.half_support,
            fwd_dense: fwd_kt.dense,
            fwd_conj: pred_conj,
            pointing_shift: cf.pointing_origin_shift(uniform_key, mode != Mode::Data),
            all_separable: adj_sep && (!has_model || fwd_sep),
            all_spheroidal7: cf.is_canonical_spheroidal() && adj_sph7 && fwd_sph7,
        };
        Some((info, lut))
    }

    /// Reserve one ring slot (at most `MAX_SUB` samples) for direct worker
    /// placement bypassing `SampleBuffer`, `LinearCubePair`, `order`, and
    /// compaction.
    ///
    /// Returns `Ok(None)` cleanly when the configuration does not satisfy the
    /// Phase 1 gate (`uniform_key().is_some()`, `GridEdge::Whole`,
    /// `HermitianSymmetry::Even`, `KernelNormalisation::UnitSum`,
    /// `widest <= THREAD_TAPS`, fusable `DataPsf`, and single-term
    /// same-geometry `LinearCubeResidual`).
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] on device upload, buffer allocation, or prior
    /// slot completion failure.
    pub fn begin_direct_fill<'a>(
        &'a mut self,
        cf: &dyn ConvolutionFunctionSet,
        work: DirectFillWork<'a>,
        max_samples: usize,
    ) -> Result<Option<DirectRingFiller<'a>>, OperatorError> {
        assert!(
            self.kernels.matches_cf(cf),
            "a Metal backend serves the kernel set it was made for"
        );
        let started = Instant::now();
        let capacity = max_samples.min(MAX_SUB);
        if capacity == 0 {
            return Ok(None);
        }
        let Some(uniform_key) = cf.uniform_key() else {
            return Ok(None);
        };
        if cf.grid_edge() != GridEdge::Whole
            || cf.hermitian_symmetry() != HermitianSymmetry::Even
            || cf.normalisation() != KernelNormalisation::UnitSum
        {
            return Ok(None);
        }
        let npol = cf.mueller().visibility_pols();
        let gpols = cf.mueller().grid_pols();
        if npol > MAX_POLS || gpols > MAX_POLS {
            return Ok(None);
        }

        let (kernel, weighted, mode, acc, model_opt) = match work {
            DirectFillWork::DataPsf { acc } => {
                (Kernel::SpreadDataPsf, false, Mode::Data, acc, None)
            }
            DirectFillWork::Grid { mode, acc } => {
                if mode == Mode::Weight {
                    return Ok(None);
                }
                (Kernel::Spread, mode != Mode::Data, mode, acc, None)
            }
            DirectFillWork::Residual { model, acc } => {
                (Kernel::Residual, false, Mode::Data, acc, Some(model))
            }
            DirectFillWork::LinearCubeResidual { model, acc } => (
                Kernel::LinearCubeResidual,
                false,
                Mode::Data,
                acc,
                Some(model),
            ),
        };
        let model_buf = match model_opt {
            Some(m) => Some(self.model_copy(m)?),
            None => None,
        };
        let model_layout = model_opt.map(PreparedModelGrids::layout);
        let model_info = model_buf.map(|m| (m.max_abs, m.has_nonfinite));
        let (adj_layout, storage, sumwt) = acc.backend_parts();
        let Some(term_range) = adj_layout.term_range(mode) else {
            return Ok(None);
        };
        let psf_terms = if kernel == Kernel::SpreadDataPsf {
            let Some(psf) = adj_layout.term_range(Mode::Psf) else {
                return Ok(None);
            };
            if term_range.len() > MAX_TERMS || psf.len() > MAX_TERMS || psf.start != term_range.end
            {
                return Ok(None);
            }
            let data_id = cf.tap_id(uniform_key, TapUse::Grid(Mode::Data));
            if data_id != cf.tap_id(uniform_key, TapUse::Grid(Mode::Psf))
                || cf.adjoint_conjugates(uniform_key, Mode::Data, false)
                    != cf.adjoint_conjugates(uniform_key, Mode::Psf, false)
                || cf.adjoint_conjugates(uniform_key, Mode::Data, true)
                    != cf.adjoint_conjugates(uniform_key, Mode::Psf, true)
                || cf.pointing_origin_shift(uniform_key, false)
                    != cf.pointing_origin_shift(uniform_key, true)
            {
                return Ok(None);
            }
            Some(psf)
        } else {
            None
        };
        if term_range.len() > MAX_TERMS {
            return Ok(None);
        }
        if kernel == Kernel::LinearCubeResidual {
            let mlayout = model_layout.expect("linear cube has model");
            let ag = adj_layout.geometry();
            let mg = mlayout.geometry();
            if mlayout.terms() != 1 || term_range.len() != 1 || (!std::ptr::eq(ag, mg) && ag != mg)
            {
                return Ok(None);
            }
        }

        let targets = Targets {
            mode,
            adjoint: Some((adj_layout, term_range.clone())),
            psf_terms: psf_terms.clone(),
            model: model_layout,
        };
        // Upload the uniform key cells via a 1-element dummy learn call.
        self.usage.uploaded_cells += self.learn_uniform_key(cf, uniform_key, &targets)?;
        let Some((table, lut)) =
            self.resolve_direct_table(cf, uniform_key, mode, model_layout.is_some())
        else {
            return Ok(None);
        };

        let cells = device_cells(storage);
        let grid = cells
            .owner()
            .downcast_ref::<Arc<MetalGrid>>()
            .expect("the Metal backend grids into accumulators from MetalBackend::accumulator");
        let mueller = cf.mueller();
        let route_tables = |forward: bool| {
            [false, true].map(|w_pos| RouteTable::of(mueller.table(w_pos, forward)))
        };
        let adjoint_routes =
            [false, true].map(|w_pos| crate::records::Routes::of(mueller.table(w_pos, false)));
        let shape_u32 =
            |extent: [usize; 2]| extent.map(|n| u32::try_from(n).expect("grid extent fits u32"));
        let tile = adj_layout.tile();
        let model_tile = model_layout.map_or(tile, AccumulatorLayout::tile);
        let params = Params {
            samples: 0,
            npol: npol as u32,
            gpols: gpols as u32,
            terms: adj_layout.terms() as u32,
            term_base: term_range.start as u32,
            term_count: term_range.len() as u32,
            model_terms: model_layout.map_or(0, AccumulatorLayout::terms) as u32,
            weighted: u32::from(weighted),
            write_residual: 0,
            lanes: 0,
            batch_offset: 0,
            native: 0,
            add: 0,
            stride: 0,
            tile_shape: shape_u32(tile.shape),
            tile_origin: shape_u32(tile.origin),
            grid_shape: shape_u32(adj_layout.geometry().grid_shape()),
            model_shape: shape_u32(model_tile.shape),
            model_origin: shape_u32(model_tile.origin),
            adjoint: route_tables(false),
            forward: route_tables(true),
            compensation: 2 * adj_layout.cells() as u64,
            ramp_stride: 0,
            psf_term_base: psf_terms.as_ref().map_or(0, |r| r.start as u32),
            psf_term_count: psf_terms.as_ref().map_or(0, |r| r.len() as u32),
            bucket_offset: 0,
            use_order: 0,
            ilv28: 0,
            uv_clip_low: [0; 2],
            uv_clip_high: [0; 2],
            tap_cache_stride: 0,
            conj_gpol: mueller.conj_partner(),
        };
        let adjoint_hp = adj_layout.is_half_plane();
        let model_hp = model_layout.is_some_and(AccumulatorLayout::is_half_plane);
        let plane_count = adj_layout.planes().len();
        self.detect_direct_reset(grid, sumwt.as_deref());
        self.ensure_publish_target(grid)?;
        self.prepare_fold_target(&grid.buffer, &params, plane_count)?;

        let slot = self.next;
        self.next = (self.next + 1) % RING;
        let _ = self.wait(slot)?;
        ensure_direct_slot_capacity(self.device, &mut self.ring[slot], capacity, npol)?;
        if kernel == Kernel::LinearCubeResidual && table.all_spheroidal7 && self.bin_tile_enabled {
            ensure_bin_leg_refs(self.device, &mut self.ring[slot], capacity)?;
        }

        Ok(Some(DirectRingFiller {
            backend: self,
            slot,
            kernel,
            capacity,
            npol,
            model_buf,
            model_info,
            grid,
            cells,
            sumwt,
            adj_layout,
            model_layout,
            term_range,
            psf_terms,
            half_plane: adjoint_hp || model_hp,
            adjoint_hp,
            model_hp,
            params,
            table,
            adjoint_routes,
            lut,
            started,
            slice_count: 0,
        }))
    }

    fn learn_uniform_key(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        key: casa_imaging_operator::CfKey,
        targets: &Targets<'_>,
    ) -> Result<u64, OperatorError> {
        let dummy_placement = Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: key,
            gradient: [0.0; 2],
            prediction_w_positive: false,
        };
        let dummy_vals = [Complex32::default(); MAX_POLS];
        let dummy_wts = [0.0_f32; MAX_POLS];
        let npol = cf.mueller().visibility_pols();
        let block = casa_imaging_operator::SampleBlock {
            placements: std::slice::from_ref(&dummy_placement),
            values: &dummy_vals[..npol],
            weights: &dummy_wts[..npol],
            sources: &[],
            npol,
        };
        self.kernels.learn(cf, &block, 0..1, targets)
    }
}
