// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host-side ring-slot preparation (sequential and parallel), W-plane support
//! bucketing, and fused data+PSF dispatch helpers for [`MetalBackend`].

use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use casa_imaging_operator::{
    ConvolutionFunctionSet, GridAccumulator, Mode, NO_CELL, NativeSource, OperatorError,
    SampleBlock, Work,
};
use num_complex::{Complex32, Complex64};

use super::bounds::{BoundsSpec, BoundsTracker};
use super::fixed::BlockBounds;
use super::linear_cube::prepare_linear_cube;
use super::state::Bucket;
use super::{Kernel, MetalBackend, ParallelFor, Readback, THREAD_TAPS, device_cells};
use crate::LinearCubePair;
use crate::records::{
    DirtyBatch, KnownTables, LinearPairRecord, MAX_TERMS, P1_PREDICTS, PREDICTS, Params,
    PredictOutRecord, SampleRecord, TableRecord, Targets, prepare,
};

/// Minimum sample count in a ring sub-block before fanning out `prepare`
/// across the caller's worker pool.
const PARALLEL_FILL_MIN_SAMPLES: usize = 4096;

/// Target samples per parallel chunk; capped below 8 chunks (or 4 for large
/// `sumwt` arrays) so per-chunk `sumwt` buffers stay tiny and cache-hot.
const PARALLEL_CHUNK_SAMPLES: usize = 1024;
const LARGE_SUMWT_LEN: usize = 8192;

struct ChunkBuffers<'a> {
    records: &'a mut [SampleRecord],
    norms: Option<&'a mut [Complex32]>,
    values: &'a mut [Complex32],
    weights: &'a mut [f32],
    sources: Option<&'a mut [NativeSource]>,
    pred_out: Option<&'a mut [PredictOutRecord]>,
    pair_out: Option<&'a mut [LinearPairRecord]>,
    segments: &'a [(usize, Range<usize>)],
}

/// Reusable per-chunk scratch buffers hoisted out of `fill_chunk`.
struct ChunkScratch {
    dirty: DirtyBatch,
    bounds: BlockBounds,
    sumwt: Vec<f64>,
    copy: Duration,
}

impl ChunkScratch {
    fn new() -> Self {
        Self {
            dirty: DirtyBatch::empty(),
            bounds: BlockBounds::empty(),
            sumwt: Vec::new(),
            copy: Duration::ZERO,
        }
    }
}

/// Reusable host preparation and bucketing scratch owned by [`MetalBackend`].
pub(super) struct FillScratch {
    lut: Vec<(f32, f32, bool)>,
    lut_known_len: usize,
    plan: Vec<SegmentChunk>,
    chunks: Vec<Mutex<ChunkScratch>>,
    pub(super) merged_dirty: DirtyBatch,
    pub(super) merged_bounds: BlockBounds,
    bucket_counts: Vec<usize>,
    bucket_offsets: Vec<usize>,
    bucket_write_pos: Vec<usize>,
    bucket_ramp_max: Vec<usize>,
    bucket_bins: Vec<u32>,
    tile: super::tile::TileScratch,
}

impl FillScratch {
    pub(super) fn new() -> Self {
        Self {
            lut: Vec::new(),
            lut_known_len: 0,
            plan: Vec::new(),
            chunks: Vec::new(),
            merged_dirty: DirtyBatch::empty(),
            merged_bounds: BlockBounds::empty(),
            bucket_counts: Vec::new(),
            bucket_offsets: Vec::new(),
            bucket_write_pos: Vec::new(),
            bucket_ramp_max: Vec::new(),
            bucket_bins: Vec::new(),
            tile: super::tile::TileScratch::new(),
        }
    }
}

fn update_table_bound_lut(
    lut: &mut Vec<(f32, f32, bool)>,
    lut_known_len: &mut usize,
    known: &KnownTables,
) {
    if *lut_known_len == known.len() {
        return;
    }
    let len = known
        .values()
        .map(|t| t.index as usize + 1)
        .max()
        .unwrap_or(0);
    lut.clear();
    lut.resize(len, (0.0_f32, 0.0_f32, false));
    for t in known.values() {
        lut[t.index as usize] = (t.max_tap_abs, t.max_tap_l1, t.dense);
    }
    *lut_known_len = known.len();
}

/// Optional fixed-point bound-scanning configuration passed into `fill`.
pub(super) struct FillScan<'a> {
    pub(super) params: &'a Params,
    pub(super) model_info: Option<(f32, bool)>,
    pub(super) num_blocks: usize,
}

impl MetalBackend {
    /// Write the records, values, weights, inverse norms, and optional native
    /// sources or prediction output records of `segments` into ring slot
    /// `slot`, optionally fanning chunks across `parallel`, and build the
    /// sub-block's W-plane support buckets. Results land in
    /// `self.fill_scratch.merged_dirty` and `self.fill_scratch.merged_bounds`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fill(
        &mut self,
        slot: usize,
        kernel: Kernel,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        cell_indices: Option<&[&[u32]]>,
        linear_pairs: Option<&[&[LinearCubePair]]>,
        segments: &[(usize, Range<usize>)],
        targets: &Targets<'_>,
        sumwt: Option<&mut [f64]>,
        scan: Option<FillScan<'_>>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let npol = parts[0].npol;
        let count = segments.iter().map(|(_, range)| range.len()).sum::<usize>();
        ensure_slot_capacity(self.device, &mut self.ring[slot], count, npol)?;
        let slot_ref = &mut self.ring[slot];
        let forward = matches!(
            kernel,
            Kernel::Predict
                | Kernel::PredictNative
                | Kernel::Residual
                | Kernel::PredictAndGridResidual
        );
        let records = slot_ref.records.slice_mut::<SampleRecord>(count);
        let norms = forward.then(|| slot_ref.norms.slice_mut::<Complex32>(count * npol));
        let values = slot_ref.values.slice_mut::<Complex32>(count * npol);
        let weights = slot_ref.weights.slice_mut::<f32>(count * npol);
        let (sources, pred_out, pair_out) = match kernel {
            Kernel::NativeResidual => (
                Some(slot_ref.sources.slice_mut::<NativeSource>(count)),
                None,
                None,
            ),
            Kernel::PredictAndGridResidual => (
                None,
                Some(slot_ref.sources.slice_mut::<PredictOutRecord>(count)),
                None,
            ),
            Kernel::LinearCubeResidual => (
                None,
                None,
                Some(slot_ref.sources.slice_mut::<LinearPairRecord>(count)),
            ),
            _ => (None, None, None),
        };
        let kernel_cf = cf;
        let stage_timing = self.stage_timing;
        let scan_ref = scan.as_ref();
        let scratch = &mut self.fill_scratch;

        let sumwt_len = sumwt.as_ref().map_or(0, |s| s.len());
        let parallel_plan = parallel
            .filter(|_| count >= PARALLEL_FILL_MIN_SAMPLES)
            .and_then(|pf| {
                let n = split_segments_into(segments, count, sumwt_len, &mut scratch.plan);
                (n > 1).then_some((pf, n))
            });
        let copy = if let Some((parallel_for, chunk_count)) = parallel_plan {
            fill_parallel(
                &self.kernels,
                parallel_for,
                chunk_count,
                kernel_cf,
                kernel,
                parts,
                cell_indices,
                linear_pairs,
                targets,
                sumwt,
                sumwt_len,
                records,
                norms,
                values,
                weights,
                sources,
                pred_out,
                pair_out,
                npol,
                scan_ref,
                stage_timing,
                scratch,
            )
        } else {
            let lut_vec = &mut scratch.lut;
            let lut_known_len = &mut scratch.lut_known_len;
            let merged_dirty = &mut scratch.merged_dirty;
            let merged_bounds = &mut scratch.merged_bounds;
            self.kernels.with_known(|known| {
                let lut_slice = if scan_ref.is_some() {
                    update_table_bound_lut(lut_vec, lut_known_len, known);
                    Some(lut_vec.as_slice())
                } else {
                    None
                };
                fill_chunk(
                    kernel_cf,
                    known,
                    kernel,
                    parts,
                    cell_indices,
                    linear_pairs,
                    segments,
                    targets,
                    sumwt,
                    records,
                    norms,
                    values,
                    weights,
                    sources,
                    pred_out,
                    pair_out,
                    npol,
                    scan_ref,
                    lut_slice,
                    stage_timing,
                    merged_dirty,
                    merged_bounds,
                )
            })
        };
        if stage_timing {
            self.usage.copy += copy;
        }

        let kernel_state = self.kernels.read_state();
        let slot_ref = &mut self.ring[slot];
        slot_ref.all_separable = kernel_state
            .tables
            .iter()
            .all(|t| t.dense == 0 && t.support[0] <= 16);
        slot_ref.all_spheroidal7 = cf.is_canonical_spheroidal()
            && !kernel_state.tables.is_empty()
            && kernel_state
                .tables
                .iter()
                .all(|t| t.dense == 0 && t.support == [7, 7] && t.oversampling == 100)
            && cf.grid_edge() == casa_imaging_operator::GridEdge::Whole
            && cf.normalisation() == casa_imaging_operator::KernelNormalisation::UnitSum
            && cf.hermitian_symmetry() == casa_imaging_operator::HermitianSymmetry::Even;
        let records = slot_ref.records.slice::<SampleRecord>(count);
        let order = slot_ref.order.slice_mut::<u32>(count);
        let hot_target = hot_tile_target(kernel, targets);
        let (single_route, tile_cfg) = match (scan_ref, targets.adjoint.as_ref()) {
            (Some(sc), Some((layout, terms))) => {
                let p = sc.params;
                let sr = p.gpols == 1 && p.adjoint[0].count <= 1 && p.adjoint[1].count <= 1;
                let psf_active = targets.psf_terms.as_ref().map_or(0, |r| r.len() as u32);
                (
                    sr,
                    Some(super::tile::TileConfig {
                        kernel,
                        tile_shape: p.tile_shape,
                        planes: layout.planes().len(),
                        gpols: p.gpols,
                        active_terms: terms.len() as u32,
                        psf_active_terms: psf_active,
                        all_separable: slot_ref.all_separable,
                        tuning: self.tuning,
                        write_residual: p.write_residual != 0,
                    }),
                )
            }
            _ => (false, None),
        };
        let tiled = tile_cfg.is_some_and(super::tile::TileConfig::should_tile);
        if let (true, Some(cfg)) = (tiled, tile_cfg) {
            super::tile::build_tile_plan(
                cfg,
                records,
                &kernel_state.tables,
                kernel_state.ramp_stride,
                &mut slot_ref.tile_plan,
                &mut scratch.tile,
            );
            if slot_ref.tile_plan.active {
                let need_bytes = slot_ref.tile_plan.total_indices * size_of::<u32>();
                if slot_ref.tile_order.bytes < need_bytes {
                    slot_ref.tile_order = self.device.buffer(need_bytes)?;
                }
                let src = &scratch.tile.tile_indices[..slot_ref.tile_plan.total_indices];
                slot_ref
                    .tile_order
                    .slice_mut::<u32>(src.len())
                    .copy_from_slice(src);
                slot_ref.buckets.clear();
                return Ok(());
            }
        } else {
            slot_ref.tile_plan.clear();
        }
        build_buckets(
            kernel,
            records,
            &kernel_state.tables,
            kernel_state.widest,
            kernel_state.ramp_stride,
            order,
            hot_target,
            &mut slot_ref.buckets,
            scratch,
            single_route,
            scratch.merged_dirty.has_ramp,
            self.tuning,
            tile_cfg.map_or(u64::MAX, super::tile::TileConfig::lo_bytes),
            self.device.max_tg_bytes,
        );
        Ok(())
    }

    /// Grid both `Mode::Data` and `Mode::Psf` from `parts` into `acc`, fusing
    /// separable or dense kernels (`spread_single_data_psf`,
    /// `spread_single_dense_data_psf`, `spread_simd_data_psf`) into a single
    /// dispatch when all referenced cells qualify.
    ///
    /// Falls back to sequential `Data` then `Psf` dispatches via
    /// [`Self::apply_parts_parallel`] when any cell uses distinct Data vs PSF
    /// taps, conjugation, or pointing origin shift, or when term ranges are
    /// not contiguous.
    ///
    /// # Errors
    ///
    /// As [`casa_imaging_operator::GridBackend::apply`].
    pub fn apply_data_and_psf_parts(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(
            self.kernels.matches_cf(cf),
            "a Metal backend serves the kernel set it was made for"
        );
        for part in parts {
            assert_eq!(
                part.npol,
                cf.mueller().visibility_pols(),
                "block polarizations must match the kernel set routing"
            );
        }
        if parts.iter().all(SampleBlock::is_empty) {
            return Ok(());
        }
        let fusable = {
            let (layout, _, _) = acc.backend_parts();
            let data_terms = layout
                .term_range(Mode::Data)
                .expect("fused data+PSF gridding needs data terms");
            let psf_terms = layout
                .term_range(Mode::Psf)
                .expect("fused data+PSF gridding needs PSF terms");
            let shape_ok = data_terms.len() <= MAX_TERMS
                && psf_terms.len() <= MAX_TERMS
                && psf_terms.start == data_terms.end;
            if shape_ok {
                let probe_targets = Targets {
                    mode: Mode::Data,
                    adjoint: Some((layout, data_terms.clone())),
                    psf_terms: Some(psf_terms.clone()),
                    model: None,
                };
                let (ok, uploaded) =
                    self.kernels
                        .can_fuse_data_and_psf(cf, parts, &probe_targets)?;
                self.usage.uploaded_cells += uploaded;
                ok.then_some((data_terms, psf_terms))
            } else {
                None
            }
        };
        if let Some((data_terms, psf_terms)) = fusable {
            let (layout, storage, sumwt) = acc.backend_parts();
            let targets = Targets {
                mode: Mode::Data,
                adjoint: Some((layout, data_terms)),
                psf_terms: Some(psf_terms.clone()),
                model: None,
            };
            let mut params = self.params(cf, &parts[0], &targets, false);
            params.psf_term_base = psf_terms.start as u32;
            params.psf_term_count = psf_terms.len() as u32;
            return self.run(
                Kernel::SpreadDataPsf,
                cf,
                parts,
                None,
                None,
                &targets,
                sumwt,
                Some(device_cells(storage)),
                None,
                None,
                Readback::None,
                false,
                params,
                parallel,
            );
        }
        self.apply_parts_parallel(
            parts,
            cf,
            Work::Grid {
                mode: Mode::Data,
                acc,
            },
            parallel,
        )?;
        self.apply_parts_parallel(
            parts,
            cf,
            Work::Grid {
                mode: Mode::Psf,
                acc,
            },
            parallel,
        )
    }
}

/// Minimum samples in a single-lane bucket before probing for a central
/// `40×40` hotspot tile (`>= 25%` of strided samples centred in the tile).
const HOT_TILE_MIN_SAMPLES: usize = 4096;
const HOT_TILE_PROBES: usize = 1024;

#[allow(clippy::too_many_arguments)]
fn fill_parallel(
    kernels: &super::kernels::DeviceKernels,
    parallel_for: ParallelFor<'_>,
    chunk_count: usize,
    kernel_cf: &dyn ConvolutionFunctionSet,
    kernel: Kernel,
    parts: &[SampleBlock<'_>],
    cell_indices: Option<&[&[u32]]>,
    linear_pairs: Option<&[&[LinearCubePair]]>,
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    sumwt_len: usize,
    records: &mut [SampleRecord],
    norms: Option<&mut [Complex32]>,
    values: &mut [Complex32],
    weights: &mut [f32],
    sources: Option<&mut [NativeSource]>,
    pred_out: Option<&mut [PredictOutRecord]>,
    pair_out: Option<&mut [LinearPairRecord]>,
    npol: usize,
    scan_ref: Option<&FillScan<'_>>,
    stage_timing: bool,
    scratch: &mut FillScratch,
) -> Duration {
    let values_per_sample = if kernel == Kernel::PredictNative {
        1
    } else {
        npol
    };
    while scratch.chunks.len() < chunk_count {
        scratch.chunks.push(Mutex::new(ChunkScratch::new()));
    }
    let plan_slice = &scratch.plan[..chunk_count];
    let mut chunks = carve_chunk_buffers(
        plan_slice,
        records,
        norms,
        values,
        weights,
        sources,
        pred_out,
        pair_out,
        npol,
        values_per_sample,
    );
    let slots: Vec<Mutex<Option<ChunkBuffers<'_>>>> =
        chunks.drain(..).map(|c| Mutex::new(Some(c))).collect();
    let chunk_scratch = &scratch.chunks[..chunk_count];
    let lut_vec = &mut scratch.lut;
    let lut_known_len = &mut scratch.lut_known_len;
    kernels.with_known(|known| {
        let lut_slice = if scan_ref.is_some() {
            update_table_bound_lut(lut_vec, lut_known_len, known);
            Some(lut_vec.as_slice())
        } else {
            None
        };
        parallel_for(slots.len(), &|idx| {
            let mut buf = slots[idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("each parallel fill chunk runs once");
            let mut sc = chunk_scratch[idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let ChunkScratch {
                dirty,
                bounds,
                sumwt: sc_sumwt,
                copy,
            } = &mut *sc;
            let local_sumwt = if sumwt_len > 0 {
                sc_sumwt.clear();
                sc_sumwt.resize(sumwt_len, 0.0_f64);
                Some(sc_sumwt.as_mut_slice())
            } else {
                None
            };
            *copy = fill_chunk(
                kernel_cf,
                known,
                kernel,
                parts,
                cell_indices,
                linear_pairs,
                buf.segments,
                targets,
                local_sumwt,
                buf.records,
                buf.norms.as_deref_mut(),
                buf.values,
                buf.weights,
                buf.sources.as_deref_mut(),
                buf.pred_out.as_deref_mut(),
                buf.pair_out.as_deref_mut(),
                npol,
                scan_ref,
                lut_slice,
                stage_timing,
                dirty,
                bounds,
            );
        });
    });
    reset_merged_targets(
        targets,
        scan_ref,
        &mut scratch.merged_dirty,
        &mut scratch.merged_bounds,
    );
    let mut max_copy = Duration::ZERO;
    for sc_mutex in &mut scratch.chunks[..chunk_count] {
        let sc = sc_mutex.get_mut().unwrap_or_else(PoisonError::into_inner);
        scratch.merged_dirty.merge(&sc.dirty);
        scratch.merged_bounds.merge(&sc.bounds);
        max_copy = max_copy.max(sc.copy);
        if let Some(dst) = sumwt.as_deref_mut() {
            for (acc, &value) in dst.iter_mut().zip(&sc.sumwt) {
                *acc += value;
            }
        }
    }
    max_copy
}

fn ensure_slot_capacity(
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

fn hot_tile_target(kernel: Kernel, targets: &Targets<'_>) -> Option<[u32; 2]> {
    if !matches!(kernel, Kernel::Spread | Kernel::SpreadDataPsf) {
        return None;
    }
    let (layout, terms) = targets.adjoint.as_ref()?;
    let tile = layout.tile();
    let grid_shape = layout.geometry().grid_shape();
    let psf_ok =
        kernel != Kernel::SpreadDataPsf || targets.psf_terms.as_ref().is_some_and(|p| p.len() == 1);
    if layout.planes().len() != 1
        || layout.pols() != 1
        || terms.len() != 1
        || !psf_ok
        || tile.shape[0] < 40
        || tile.shape[1] < 40
    {
        return None;
    }
    let dc_x = (grid_shape[0] / 2) as i64 - tile.origin[0] as i64;
    let dc_y = (grid_shape[1] / 2) as i64 - tile.origin[1] as i64;
    Some([
        (dc_x - 20).clamp(0, tile.shape[0] as i64 - 40) as u32,
        (dc_y - 20).clamp(0, tile.shape[1] as i64 - 40) as u32,
    ])
}

fn detect_hot_tile(
    records: &[SampleRecord],
    order: &[u32],
    offset: usize,
    len: usize,
    use_order: bool,
    candidate: Option<[u32; 2]>,
) -> Option<[u32; 2]> {
    let [tx0, ty0] = candidate?;
    if len < HOT_TILE_MIN_SAMPLES {
        return None;
    }
    let step = (len / HOT_TILE_PROBES).max(1);
    let mut sampled = 0_usize;
    let mut hits = 0_usize;
    let mut pos = 0_usize;
    while pos < len {
        let idx = if use_order {
            order[offset + pos] as usize
        } else {
            offset + pos
        };
        let rec = &records[idx];
        // Check approximate tap centre (`origin + 3`) inside `[tx0..tx0+40, ty0..ty0+40]`.
        let cx = rec.origin[0].wrapping_add(3);
        let cy = rec.origin[1].wrapping_add(3);
        if rec.plane == 0
            && (cx.wrapping_sub(tx0 as i32) as u32) < 40
            && (cy.wrapping_sub(ty0 as i32) as u32) < 40
        {
            hits += 1;
        }
        sampled += 1;
        pos += step;
    }
    (hits * 4 >= sampled).then_some([tx0, ty0])
}

/// Partition `records` into support buckets:
/// - Fast path: if every uploaded table fits in single-lane (`widest <= THREAD_TAPS`)
///   and (for `SpreadDataPsf`) all tables share the same separable/dense class,
///   emit one direct bucket with `use_order = false` (zero sorting cost).
/// - General path (e.g. W-projection with mixed `7×7`..`121×121` W-planes):
///   counting-sort sample indices into `order` with:
///   1. Small separable bucket (`dense == 0 && sx <= 16 && max_taps <= 81`, single-lane)
///   2. Small dense bucket (`max_taps <= 81`, single-lane)
///   3. One SIMD-group bucket per distinct large-support `table` (`max_taps > 81`)
///      so every threadgroup runs homogeneous W-plane supports with hot L2 CF reuse
///      and preserves golden-ratio `permutation_stride` within each bucket.
#[allow(clippy::too_many_arguments)]
fn build_buckets(
    kernel: Kernel,
    records: &[SampleRecord],
    tables: &[TableRecord],
    widest: usize,
    global_ramp_stride: usize,
    order: &mut [u32],
    hot_target: Option<[u32; 2]>,
    buckets: &mut Vec<Bucket>,
    scratch: &mut FillScratch,
    single_route: bool,
    has_ramp: bool,
    tuning: super::tile::MetalTuning,
    per_plane_lo_bytes: u64,
    max_tg_bytes: usize,
) {
    buckets.clear();
    let count = records.len();
    if count == 0 || kernel == Kernel::NativeModel {
        return;
    }
    let is_separable_fast = |t: TableRecord| t.dense == 0 && t.support[0] <= 16;
    let table_taps = |t: TableRecord| usize::from(t.support[0]) * usize::from(t.support[1]);
    let table_ramp = |t: TableRecord| {
        if t.dense != 0 {
            usize::from(t.support[0]) + usize::from(t.support[1])
        } else {
            0
        }
    };

    if widest <= THREAD_TAPS {
        let uniform_sep = tables.iter().all(|&t| is_separable_fast(t));
        let uniform_dense = tables.iter().all(|&t| !is_separable_fast(t));
        if kernel != Kernel::SpreadDataPsf || uniform_sep || uniform_dense {
            let hot_tile = detect_hot_tile(records, order, 0, count, false, hot_target);
            buckets.push(Bucket {
                offset: 0,
                len: count,
                single: true,
                separable: uniform_sep,
                ramp_stride: 0,
                use_order: false,
                hot_tile,
                cache_tap: false,
                tap_stride: 0,
            });
            return;
        }
    }

    let checks_pred = matches!(
        kernel,
        Kernel::Residual | Kernel::PredictAndGridResidual | Kernel::LinearCubeResidual
    );
    let checks_p1 = kernel == Kernel::LinearCubeResidual;
    let num_tables = tables.len();
    // Bucket IDs: 0 = small separable, 1 = small dense, 2 + table_idx = large table bucket.
    let total_bins = 2 + num_tables;
    scratch.bucket_counts.clear();
    scratch.bucket_counts.resize(total_bins, 0);
    scratch.bucket_ramp_max.clear();
    scratch.bucket_ramp_max.resize(num_tables, 0);
    if scratch.bucket_bins.len() < count {
        scratch.bucket_bins.resize(count, 0);
    }

    let classify = |rec: &SampleRecord| -> (usize, usize) {
        let t = tables[rec.table as usize];
        let mut max_taps = table_taps(t);
        let mut r_stride = table_ramp(t);
        if checks_pred
            && (!checks_p1 || (rec.flags & PREDICTS) != 0)
            && rec.prediction_table != rec.table
        {
            let fwd = tables[rec.prediction_table as usize];
            max_taps = max_taps.max(table_taps(fwd));
            r_stride = r_stride.max(table_ramp(fwd));
        }
        if checks_p1 && (rec.flags & P1_PREDICTS) != 0 {
            let t1_idx = rec.spectral.to_bits();
            if t1_idx != rec.table {
                let fwd1 = tables[t1_idx as usize];
                max_taps = max_taps.max(table_taps(fwd1));
                r_stride = r_stride.max(table_ramp(fwd1));
            }
        }
        if max_taps <= THREAD_TAPS {
            if is_separable_fast(t) { (0, 0) } else { (1, 0) }
        } else {
            (2 + rec.table as usize, r_stride)
        }
    };

    let counts = &mut scratch.bucket_counts;
    let ramp_max = &mut scratch.bucket_ramp_max;
    let bins = &mut scratch.bucket_bins[..count];
    for (i, rec) in records.iter().enumerate() {
        let (bin, r_stride) = classify(rec);
        bins[i] = bin as u32;
        counts[bin] += 1;
        if bin >= 2 {
            let tidx = bin - 2;
            ramp_max[tidx] = ramp_max[tidx].max(r_stride);
        }
    }

    scratch.bucket_offsets.clear();
    scratch.bucket_offsets.resize(total_bins, 0);
    let mut cursor = 0_usize;
    for (offset, &bin_count) in scratch.bucket_offsets.iter_mut().zip(counts.iter()) {
        *offset = cursor;
        cursor += bin_count;
    }
    scratch.bucket_write_pos.clear();
    scratch
        .bucket_write_pos
        .extend_from_slice(&scratch.bucket_offsets);
    let write_pos = &mut scratch.bucket_write_pos;
    for (i, &bin) in bins.iter().enumerate() {
        let b = bin as usize;
        order[write_pos[b]] = i as u32;
        write_pos[b] += 1;
    }

    if scratch.bucket_counts[0] > 0 {
        push_single_bucket(0, true, records, order, hot_target, buckets, scratch);
    }
    if scratch.bucket_counts[1] > 0 {
        push_single_bucket(1, false, records, order, hot_target, buckets, scratch);
    }
    for (tidx, &table) in tables.iter().enumerate() {
        let len = scratch.bucket_counts[2 + tidx];
        if len > 0 {
            let separable = is_separable_fast(table) && scratch.bucket_ramp_max[tidx] == 0;
            let ramp_stride = scratch.bucket_ramp_max[tidx].min(global_ramp_stride);
            let (cache_tap, tap_stride) = super::tile::bucket_tap_cache(
                kernel,
                table,
                single_route,
                has_ramp && !separable,
                tuning.enable_cache_tap,
                per_plane_lo_bytes,
                tuning.tile_threshold_bytes,
                max_tg_bytes,
            );
            super::tile::push_table_buckets_with_fine(
                records,
                order,
                scratch.bucket_offsets[2 + tidx],
                len,
                table,
                separable,
                ramp_stride,
                cache_tap,
                tap_stride,
                tuning.fine_bucket_min_len,
                buckets,
                &mut scratch.tile,
            );
        }
    }
}

fn push_single_bucket(
    bin: usize,
    separable: bool,
    records: &[SampleRecord],
    order: &mut [u32],
    hot_target: Option<[u32; 2]>,
    buckets: &mut Vec<Bucket>,
    scratch: &mut FillScratch,
) {
    let offset = scratch.bucket_offsets[bin];
    let len = scratch.bucket_counts[bin];
    let hot_tile = detect_hot_tile(records, order, offset, len, true, hot_target);
    buckets.push(Bucket {
        offset,
        len,
        single: true,
        separable,
        ramp_stride: 0,
        use_order: true,
        hot_tile,
        cache_tap: false,
        tap_stride: 0,
    });
}

type SegmentChunk = (usize, Vec<(usize, Range<usize>)>);

/// Partition `segments` (whose total length is `total`) into balanced
/// `(chunk_sample_count, chunk_segments)` entries inside `plan`, reusing inner
/// segment `Vec` capacities across calls; returns the active chunk count.
fn split_segments_into(
    segments: &[(usize, Range<usize>)],
    total: usize,
    sumwt_len: usize,
    plan: &mut Vec<SegmentChunk>,
) -> usize {
    let max_chunks = if sumwt_len > LARGE_SUMWT_LEN { 4 } else { 8 };
    let target = (total / PARALLEL_CHUNK_SAMPLES).clamp(2, max_chunks);
    let chunk_size = total.div_ceil(target);
    if plan.len() < target {
        plan.resize_with(target, || (0, Vec::new()));
    }
    let mut chunk_idx = 0_usize;
    let mut cur_len = 0_usize;
    plan[0].1.clear();
    for (part, range) in segments {
        let mut start = range.start;
        while start < range.end {
            let take = (range.end - start).min(chunk_size - cur_len);
            plan[chunk_idx].1.push((*part, start..start + take));
            cur_len += take;
            start += take;
            if cur_len == chunk_size {
                plan[chunk_idx].0 = cur_len;
                chunk_idx += 1;
                cur_len = 0;
                if chunk_idx == plan.len() {
                    plan.push((0, Vec::new()));
                } else {
                    plan[chunk_idx].1.clear();
                }
            }
        }
    }
    if cur_len > 0 {
        plan[chunk_idx].0 = cur_len;
        chunk_idx += 1;
    }
    chunk_idx
}

fn reset_merged_targets(
    targets: &Targets<'_>,
    scan: Option<&FillScan<'_>>,
    dirty: &mut DirtyBatch,
    bounds: &mut BlockBounds,
) {
    match &targets.adjoint {
        Some((layout, _)) => {
            dirty.reset_for(layout.planes().len(), layout.tile().shape.map(|n| n as u32));
        }
        None => dirty.reset_for(0, [0, 0]),
    }
    if let Some(sc) = scan {
        bounds.reset_for(sc.num_blocks);
    } else {
        bounds.reset_for(0);
    }
}

#[allow(clippy::too_many_arguments)]
fn carve_chunk_buffers<'a>(
    plan: &'a [SegmentChunk],
    mut records: &'a mut [SampleRecord],
    mut norms: Option<&'a mut [Complex32]>,
    mut values: &'a mut [Complex32],
    mut weights: &'a mut [f32],
    mut sources: Option<&'a mut [NativeSource]>,
    mut pred_out: Option<&'a mut [PredictOutRecord]>,
    mut pair_out: Option<&'a mut [LinearPairRecord]>,
    npol: usize,
    values_per_sample: usize,
) -> Vec<ChunkBuffers<'a>> {
    let mut out = Vec::with_capacity(plan.len());
    for (len, segs) in plan {
        let cells = len * npol;
        let (rec, rest_rec) = records.split_at_mut(*len);
        records = rest_rec;
        let (val, rest_val) = values.split_at_mut(*len * values_per_sample);
        values = rest_val;
        let (wt, rest_wt) = weights.split_at_mut(cells);
        weights = rest_wt;
        let src = sources.take().map(|slice| {
            let (head, tail) = slice.split_at_mut(*len);
            sources = Some(tail);
            head
        });
        let po = pred_out.take().map(|slice| {
            let (head, tail) = slice.split_at_mut(*len);
            pred_out = Some(tail);
            head
        });
        let lp = pair_out.take().map(|slice| {
            let (head, tail) = slice.split_at_mut(*len);
            pair_out = Some(tail);
            head
        });
        let norm = norms.take().map(|slice| {
            let (head, tail) = slice.split_at_mut(cells);
            norms = Some(tail);
            head
        });
        out.push(ChunkBuffers {
            records: rec,
            norms: norm,
            values: val,
            weights: wt,
            sources: src,
            pred_out: po,
            pair_out: lp,
            segments: segs.as_slice(),
        });
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn fill_chunk(
    kernel_cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    kernel: Kernel,
    parts: &[SampleBlock<'_>],
    cell_indices: Option<&[&[u32]]>,
    linear_pairs: Option<&[&[LinearCubePair]]>,
    segments: &[(usize, Range<usize>)],
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    mut norms: Option<&mut [Complex32]>,
    values: &mut [Complex32],
    weights: &mut [f32],
    mut sources: Option<&mut [NativeSource]>,
    mut pred_out: Option<&mut [PredictOutRecord]>,
    mut pair_out: Option<&mut [LinearPairRecord]>,
    npol: usize,
    scan: Option<&FillScan<'_>>,
    lut: Option<&[(f32, f32, bool)]>,
    stage_timing: bool,
    dirty: &mut DirtyBatch,
    bounds: &mut BlockBounds,
) -> Duration {
    reset_merged_targets(targets, scan, dirty, bounds);
    let mut tracker = match (scan, lut) {
        (Some(sc), Some(lut)) => {
            let p = sc.params;
            let adjoint_hp = targets
                .adjoint
                .as_ref()
                .is_some_and(|(l, _)| l.is_half_plane());
            Some(BoundsTracker::new(
                BoundsSpec {
                    kernel,
                    npol,
                    gpols: p.gpols as usize,
                    terms: p.terms as usize,
                    term_base: p.term_base as usize,
                    term_count: p.term_count as usize,
                    psf_term_base: p.psf_term_base as usize,
                    psf_term_count: p.psf_term_count as usize,
                    model_terms: p.model_terms as usize,
                    weighted: p.weighted != 0,
                    adjoint: &p.adjoint,
                    conj_gpol: if adjoint_hp {
                        p.conj_gpol
                    } else {
                        [0, 1, 2, 3]
                    },
                    model_info: sc.model_info,
                    lut,
                },
                bounds,
            ))
        }
        _ => None,
    };
    let mut copy = Duration::ZERO;
    let mut at = 0;
    for (part, range) in segments {
        let block = &parts[*part];
        let (here, cells) = (at..at + range.len(), at * npol..(at + range.len()) * npol);
        if kernel == Kernel::LinearCubeResidual {
            prepare_linear_cube(
                kernel_cf,
                known,
                block,
                linear_pairs.expect("linear cube residual provides pairs")[*part],
                range.clone(),
                targets,
                sumwt.as_deref_mut(),
                &mut records[here.clone()],
                &mut pair_out.as_deref_mut().expect("linear cube pair buffer")[here.clone()],
                dirty,
                tracker.as_mut(),
            );
        } else {
            prepare(
                kernel_cf,
                known,
                block,
                range.clone(),
                targets,
                sumwt.as_deref_mut(),
                &mut records[here.clone()],
                norms.as_deref_mut().map(|norms| &mut norms[cells.clone()]),
                dirty,
                tracker.as_mut(),
            );
        }
        match kernel {
            Kernel::Predict | Kernel::NativeModel => {}
            Kernel::PredictNative => {
                let mut prev_phase: Option<f64> = None;
                let mut prev_phasor = Complex32::new(1.0, 0.0);
                for (phasor, placement) in values[here.clone()]
                    .iter_mut()
                    .zip(&block.placements[range.clone()])
                {
                    if placement.phase == 0.0 {
                        *phasor = Complex32::new(1.0, 0.0);
                    } else if prev_phase == Some(placement.phase) {
                        *phasor = prev_phasor;
                    } else {
                        let value = Complex64::from_polar(1.0, -placement.phase);
                        let p = Complex32::new(value.re as f32, value.im as f32);
                        prev_phase = Some(placement.phase);
                        prev_phasor = p;
                        *phasor = p;
                    }
                }
            }
            Kernel::Spread
            | Kernel::SpreadDataPsf
            | Kernel::Residual
            | Kernel::NativeResidual
            | Kernel::PredictAndGridResidual
            | Kernel::LinearCubeResidual => {
                let start = stage_timing.then(std::time::Instant::now);
                let source = range.start * npol..range.end * npol;
                values[cells.clone()].copy_from_slice(&block.values[source.clone()]);
                weights[cells.clone()].copy_from_slice(&block.weights[source]);
                if kernel == Kernel::NativeResidual
                    && let Some(dst) = sources.as_deref_mut()
                {
                    dst[here.clone()].copy_from_slice(&block.sources[range.clone()]);
                } else if kernel == Kernel::PredictAndGridResidual
                    && let (Some(dst), Some(indices)) = (pred_out.as_deref_mut(), cell_indices)
                {
                    let mut prev_phase: Option<f64> = None;
                    let mut prev_phasor = [1.0_f32, 0.0_f32];
                    for ((out_rec, placement), &cell) in dst[here.clone()]
                        .iter_mut()
                        .zip(&block.placements[range.clone()])
                        .zip(&indices[*part][range.clone()])
                    {
                        let phasor = if cell == NO_CELL || placement.phase == 0.0 {
                            [1.0_f32, 0.0_f32]
                        } else if prev_phase == Some(placement.phase) {
                            prev_phasor
                        } else {
                            let value = Complex64::from_polar(1.0, -placement.phase);
                            let p = [value.re as f32, value.im as f32];
                            prev_phase = Some(placement.phase);
                            prev_phasor = p;
                            p
                        };
                        *out_rec = PredictOutRecord {
                            cell,
                            _pad: 0,
                            phasor,
                        };
                    }
                }
                if let Some(t) = start {
                    copy += t.elapsed();
                }
            }
        }
        at += range.len();
    }
    if let Some(tracker) = tracker {
        tracker.finish();
    }
    copy
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        Basis, CfKey, CpuBackend, GridBackend, GridGeometry, GridPadding, GridPrecision,
        ImageExtent, MeasurementOperator, ModeSet, Placement, PlaneRange, PolarizationRouting,
        SampleBuffer, Spheroidal,
    };

    fn test_operator(basis: Basis) -> MeasurementOperator {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [32, 32],
                increment_rad: [-1e-5, 1e-5],
                reference_pixel: [16, 16],
            },
            GridPadding::None,
        )
        .unwrap();
        let routing = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .unwrap();
        let cf = Spheroidal::new(&geometry, &routing);
        MeasurementOperator::new(geometry, basis, routing, Box::new(cf), GridPrecision::F32)
    }

    fn make_samples(count: usize, seed: u64, taylor: bool) -> SampleBuffer {
        let mut state = seed;
        let mut next_f32 = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (((state >> 40) as f32) / ((1u32 << 24) as f32)) * 2.0 - 1.0
        };
        let mut buf = SampleBuffer::new(2);
        for _ in 0..count {
            let u = f64::from(next_f32() * 6.0e3);
            let v = f64::from(next_f32() * 6.0e3);
            let spectral = if taylor { next_f32() * 0.25 } else { 0.0 };
            let values = [
                Complex32::new(next_f32() * 2.0, next_f32() * 2.0),
                Complex32::new(next_f32() * 2.0, next_f32() * 2.0),
            ];
            let weights = [next_f32().abs() + 0.1, next_f32().abs() + 0.1];
            buf.push(
                Placement {
                    u,
                    v,
                    w: 0.0,
                    phase: 0.0,
                    plane: 0,
                    spectral,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &values,
                &weights,
            );
        }
        buf
    }

    fn compare_grids(label: &str, actual: &[Complex32], expected: &[Complex32]) {
        assert_eq!(actual.len(), expected.len(), "{label}: grid length");
        let mut max_err = 0.0_f64;
        let mut err_sq = 0.0_f64;
        let mut ref_sq = 0.0_f64;
        for (a, e) in actual.iter().zip(expected) {
            let dr = f64::from(a.re) - f64::from(e.re);
            let di = f64::from(a.im) - f64::from(e.im);
            let d = (dr * dr + di * di).sqrt();
            max_err = max_err.max(d);
            err_sq += dr * dr + di * di;
            ref_sq += f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        }
        let nrms = if ref_sq > 0.0 {
            (err_sq / ref_sq).sqrt()
        } else {
            err_sq.sqrt()
        };
        let peak_ref = expected
            .iter()
            .map(|c| (f64::from(c.re).powi(2) + f64::from(c.im).powi(2)).sqrt())
            .fold(0.0_f64, f64::max)
            .max(1.0);
        assert!(
            max_err / peak_ref <= 1.0e-4 && nrms <= 1.0e-5,
            "{label}: rel_peak={} nrms={nrms}",
            max_err / peak_ref
        );
    }

    fn assert_sumwt_bits_eq(label: &str, actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len(), "{label}: sumwt length");
        for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
            assert_eq!(a.to_bits(), e.to_bits(), "{label}: sumwt[{i}] {a} != {e}");
        }
    }

    #[test]
    fn fused_data_and_psf_matches_cpu_and_separate_metal_for_single_and_mtmfs() {
        if !crate::available() {
            return;
        }
        for (label, basis, taylor) in [
            ("constant", Basis::Constant, false),
            (
                "mtmfs",
                Basis::Taylor {
                    terms: 2,
                    reference_hz: 1.0e9,
                },
                true,
            ),
        ] {
            let operator = test_operator(basis);
            let samples = make_samples(600, 42, taylor);
            let block = samples.block();
            let layout =
                operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

            let mut cpu = CpuBackend::new();
            let mut cpu_acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
            cpu.apply(
                &block,
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut cpu_acc,
                },
            )
            .unwrap();
            cpu.apply(
                &block,
                operator.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc: &mut cpu_acc,
                },
            )
            .unwrap();

            let mut sep = MetalBackend::new(operator.cf(), false).unwrap();
            let mut sep_acc = MetalBackend::accumulator(layout.clone()).unwrap();
            sep.apply_parts(
                std::slice::from_ref(&block),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut sep_acc,
                },
            )
            .unwrap();
            sep.apply_parts(
                std::slice::from_ref(&block),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc: &mut sep_acc,
                },
            )
            .unwrap();
            sep.complete().unwrap();

            let mut fused = MetalBackend::new(operator.cf(), false).unwrap();
            let mut fused_acc = MetalBackend::accumulator(layout).unwrap();
            fused
                .apply_data_and_psf_parts(
                    std::slice::from_ref(&block),
                    operator.cf(),
                    &mut fused_acc,
                    None,
                )
                .unwrap();
            fused.complete().unwrap();

            let (_, _, sep_sw) = sep_acc.backend_parts();
            let sep_sw = sep_sw.unwrap().to_vec();
            let (_, _, fused_sw) = fused_acc.backend_parts();
            let fused_sw = fused_sw.unwrap().to_vec();
            assert_sumwt_bits_eq(label, &fused_sw, &sep_sw);

            let cpu_cells = casa_imaging_operator::GridScalar::cells(cpu_acc.storage());
            let fused_cells = casa_imaging_operator::GridScalar::cells(fused_acc.storage());
            compare_grids(label, fused_cells, cpu_cells);
        }
    }

    #[test]
    fn parallel_fill_matches_sequential_sumwt_and_grids() {
        if !crate::available() {
            return;
        }
        let operator = test_operator(Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        });
        let p0 = make_samples(1_700, 1, true);
        let p1 = make_samples(1_600, 2, true);
        let p2 = make_samples(1_700, 3, true);
        let parts = [p0.block(), p1.block(), p2.block()];
        let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

        let mut seq = MetalBackend::new(operator.cf(), false).unwrap();
        let mut seq_acc = MetalBackend::accumulator(layout.clone()).unwrap();
        seq.apply_data_and_psf_parts(&parts, operator.cf(), &mut seq_acc, None)
            .unwrap();
        seq.complete().unwrap();

        let mut par = MetalBackend::new(operator.cf(), false).unwrap();
        let mut par_acc = MetalBackend::accumulator(layout).unwrap();
        let scoped_par = |count: usize, body: &(dyn Fn(usize) + Sync)| {
            std::thread::scope(|scope| {
                let handles: Vec<_> = (0..count)
                    .map(|idx| scope.spawn(move || body(idx)))
                    .collect();
                for handle in handles {
                    handle.join().unwrap();
                }
            });
        };
        par.apply_data_and_psf_parts(&parts, operator.cf(), &mut par_acc, Some(&scoped_par))
            .unwrap();
        par.complete().unwrap();

        let (_, _, seq_sw) = seq_acc.backend_parts();
        let seq_sw = seq_sw.unwrap().to_vec();
        let (_, _, par_sw) = par_acc.backend_parts();
        let par_sw = par_sw.unwrap().to_vec();
        assert_eq!(par_sw.len(), seq_sw.len(), "parallel_fill: sumwt length");
        for (i, (a, e)) in par_sw.iter().zip(&seq_sw).enumerate() {
            let scale = e.abs().max(1.0);
            assert!(
                (a - e).abs() <= 1.0e-12 * scale,
                "parallel_fill: sumwt[{i}] {a} != {e}"
            );
        }

        let seq_cells = casa_imaging_operator::GridScalar::cells(seq_acc.storage());
        let par_cells = casa_imaging_operator::GridScalar::cells(par_acc.storage());
        compare_grids("parallel_fill", par_cells, seq_cells);
    }

    #[test]
    fn parallel_predict_native_fill_matches_sequential_phasors() {
        if !crate::available() {
            return;
        }
        let operator = test_operator(Basis::Constant);
        let count = 5_000usize;
        let mut samples = SampleBuffer::new(2);
        for i in 0..count {
            let phase = (i as f64) * 0.013_7 - 1.2;
            samples.push(
                Placement {
                    u: 100.0 + (i % 17) as f64,
                    v: -50.0 + (i % 23) as f64,
                    w: 0.0,
                    phase,
                    plane: 0,
                    spectral: 0.0,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(0.0, 0.0); 2],
                &[1.0, 1.0],
            );
        }
        let block = samples.block();
        let parts = [block];
        let segments = [(0, 0..count)];
        let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
        let targets = Targets {
            mode: Mode::Data,
            adjoint: None,
            psf_terms: None,
            model: Some(&layout),
        };
        let mut seq = MetalBackend::new(operator.cf(), false).unwrap();
        seq.kernels
            .learn(operator.cf(), &block, 0..count, &targets)
            .unwrap();
        seq.fill(
            0,
            Kernel::PredictNative,
            operator.cf(),
            &parts,
            None,
            None,
            &segments,
            &targets,
            None,
            None,
            None,
        )
        .unwrap();
        let seq_phasors = seq.ring[0].values.slice::<Complex32>(count).to_vec();

        let scoped_par = |chunks: usize, body: &(dyn Fn(usize) + Sync)| {
            std::thread::scope(|scope| {
                let handles: Vec<_> = (0..chunks)
                    .map(|idx| scope.spawn(move || body(idx)))
                    .collect();
                for handle in handles {
                    handle.join().unwrap();
                }
            });
        };
        let mut par = MetalBackend::new(operator.cf(), false).unwrap();
        par.kernels
            .learn(operator.cf(), &block, 0..count, &targets)
            .unwrap();
        par.fill(
            0,
            Kernel::PredictNative,
            operator.cf(),
            &parts,
            None,
            None,
            &segments,
            &targets,
            None,
            None,
            Some(&scoped_par),
        )
        .unwrap();
        let par_phasors = par.ring[0].values.slice::<Complex32>(count).to_vec();
        for (i, (a, e)) in par_phasors.iter().zip(&seq_phasors).enumerate() {
            assert_eq!(a.re.to_bits(), e.re.to_bits(), "phasor[{i}].re mismatch");
            assert_eq!(a.im.to_bits(), e.im.to_bits(), "phasor[{i}].im mismatch");
        }
    }
}
