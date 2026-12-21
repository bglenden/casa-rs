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
use super::fixed::{BlockBounds, table_bound_lut};
use super::linear_cube::prepare_linear_cube;
use super::state::Bucket;
use super::{Kernel, MetalBackend, ParallelFor, Readback, THREAD_TAPS, device_cells};
use crate::LinearCubePair;
use crate::records::{
    DirtyBatch, LinearPairRecord, MAX_TERMS, P1_PREDICTS, PREDICTS, Params, PredictOutRecord,
    SampleRecord, TableRecord, Targets, prepare,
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
    segments: Vec<(usize, Range<usize>)>,
}

struct ChunkOutcome {
    dirty: DirtyBatch,
    bounds: BlockBounds,
    sumwt: Option<Vec<f64>>,
    copy: Duration,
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
    /// sub-block's W-plane support buckets.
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
        mut sumwt: Option<&mut [f64]>,
        scan: Option<FillScan<'_>>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(DirtyBatch, BlockBounds), OperatorError> {
        let npol = parts[0].npol;
        let count = segments.iter().map(|(_, range)| range.len()).sum::<usize>();
        let slot_ref = &mut self.ring[slot];
        if slot_ref.capacity < count || slot_ref.npol != npol {
            let capacity = count.max(slot_ref.capacity);
            let device = self.device;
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
        let forward = matches!(
            kernel,
            Kernel::Predict
                | Kernel::PredictNative
                | Kernel::Residual
                | Kernel::PredictAndGridResidual
        );
        let records = slot_ref.records.slice_mut::<SampleRecord>(count);
        let mut norms = forward.then(|| slot_ref.norms.slice_mut::<Complex32>(count * npol));
        let values = slot_ref.values.slice_mut::<Complex32>(count * npol);
        let weights = slot_ref.weights.slice_mut::<f32>(count * npol);
        let (mut sources, mut pred_out, mut pair_out) = match kernel {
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

        let sumwt_len = sumwt.as_ref().map_or(0, |s| s.len());
        let plan = parallel
            .filter(|_| count >= PARALLEL_FILL_MIN_SAMPLES)
            .map(|pf| (pf, split_segments(segments, count, sumwt_len)))
            .filter(|(_, p)| p.len() > 1);
        let (dirty, bounds) = if let Some((parallel_for, plan)) = plan {
            let values_per_sample = if kernel == Kernel::PredictNative {
                1
            } else {
                npol
            };
            let mut chunks = carve_chunk_buffers(
                &plan,
                records,
                norms.as_deref_mut(),
                values,
                weights,
                sources.as_deref_mut(),
                pred_out.as_deref_mut(),
                pair_out.as_deref_mut(),
                npol,
                values_per_sample,
            );
            let outcomes: Vec<Mutex<Option<ChunkOutcome>>> =
                (0..chunks.len()).map(|_| Mutex::new(None)).collect();
            let slots: Vec<Mutex<Option<ChunkBuffers<'_>>>> =
                chunks.drain(..).map(|c| Mutex::new(Some(c))).collect();
            self.kernels.with_known(|known| {
                let lut = scan_ref.map(|_| table_bound_lut(known));
                let lut_slice = lut.as_deref();
                parallel_for(slots.len(), &|idx| {
                    let mut buf = slots[idx]
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take()
                        .expect("each parallel fill chunk runs once");
                    let mut local_sumwt = (sumwt_len > 0).then(|| vec![0.0_f64; sumwt_len]);
                    let (dirty, bounds, copy) = fill_chunk(
                        kernel_cf,
                        known,
                        kernel,
                        parts,
                        cell_indices,
                        linear_pairs,
                        &buf.segments,
                        targets,
                        local_sumwt.as_deref_mut(),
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
                    );
                    *outcomes[idx].lock().unwrap_or_else(PoisonError::into_inner) =
                        Some(ChunkOutcome {
                            dirty,
                            bounds,
                            sumwt: local_sumwt,
                            copy,
                        });
                });
            });
            let mut merged = DirtyBatch::empty();
            let mut merged_bounds = BlockBounds::empty();
            let mut max_copy = Duration::ZERO;
            for outcome in outcomes {
                let outcome = outcome
                    .into_inner()
                    .unwrap_or_else(PoisonError::into_inner)
                    .expect("every parallel fill chunk completed");
                merged.merge(&outcome.dirty);
                merged_bounds.merge(&outcome.bounds);
                max_copy = max_copy.max(outcome.copy);
                if let (Some(dst), Some(src)) = (sumwt.as_deref_mut(), outcome.sumwt) {
                    for (acc, value) in dst.iter_mut().zip(src) {
                        *acc += value;
                    }
                }
            }
            if stage_timing {
                self.usage.copy += max_copy;
            }
            (merged, merged_bounds)
        } else {
            let (dirty, bounds, copy) = self.kernels.with_known(|known| {
                let lut = scan_ref.map(|_| table_bound_lut(known));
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
                    lut.as_deref(),
                    stage_timing,
                )
            });
            if stage_timing {
                self.usage.copy += copy;
            }
            (dirty, bounds)
        };

        let kernel_state = self.kernels.read_state();
        let slot_ref = &mut self.ring[slot];
        let records = slot_ref.records.slice::<SampleRecord>(count);
        let order = slot_ref.order.slice_mut::<u32>(count);
        build_buckets(
            kernel,
            records,
            &kernel_state.tables,
            kernel_state.widest,
            kernel_state.ramp_stride,
            order,
            &mut slot_ref.buckets,
        );
        Ok((dirty, bounds))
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
fn build_buckets(
    kernel: Kernel,
    records: &[SampleRecord],
    tables: &[TableRecord],
    widest: usize,
    global_ramp_stride: usize,
    order: &mut [u32],
    buckets: &mut Vec<Bucket>,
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
            buckets.push(Bucket {
                offset: 0,
                len: count,
                single: true,
                separable: uniform_sep,
                ramp_stride: 0,
                use_order: false,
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
    let mut counts = vec![0_usize; total_bins];
    let mut ramp_max = vec![0_usize; num_tables];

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

    for rec in records {
        let (bin, r_stride) = classify(rec);
        counts[bin] += 1;
        if bin >= 2 {
            let tidx = bin - 2;
            ramp_max[tidx] = ramp_max[tidx].max(r_stride);
        }
    }

    let mut offsets = vec![0_usize; total_bins];
    let mut cursor = 0_usize;
    for bin in 0..total_bins {
        offsets[bin] = cursor;
        cursor += counts[bin];
    }
    let mut write_pos = offsets.clone();
    for (i, rec) in records.iter().enumerate() {
        let (bin, _) = classify(rec);
        order[write_pos[bin]] = i as u32;
        write_pos[bin] += 1;
    }

    if counts[0] > 0 {
        buckets.push(Bucket {
            offset: offsets[0],
            len: counts[0],
            single: true,
            separable: true,
            ramp_stride: 0,
            use_order: true,
        });
    }
    if counts[1] > 0 {
        buckets.push(Bucket {
            offset: offsets[1],
            len: counts[1],
            single: true,
            separable: false,
            ramp_stride: 0,
            use_order: true,
        });
    }
    for tidx in 0..num_tables {
        let len = counts[2 + tidx];
        if len > 0 {
            buckets.push(Bucket {
                offset: offsets[2 + tidx],
                len,
                single: false,
                separable: is_separable_fast(tables[tidx]) && ramp_max[tidx] == 0,
                ramp_stride: ramp_max[tidx].min(global_ramp_stride),
                use_order: true,
            });
        }
    }
}

type SegmentChunk = (usize, Vec<(usize, Range<usize>)>);

/// Partition `segments` (whose total length is `total`) into balanced
/// `(chunk_sample_count, chunk_segments)` entries.
fn split_segments(
    segments: &[(usize, Range<usize>)],
    total: usize,
    sumwt_len: usize,
) -> Vec<SegmentChunk> {
    let max_chunks = if sumwt_len > LARGE_SUMWT_LEN { 4 } else { 8 };
    let target = (total / PARALLEL_CHUNK_SAMPLES).clamp(2, max_chunks);
    let chunk_size = total.div_ceil(target);
    let mut plan = Vec::with_capacity(target);
    let mut cur_len = 0_usize;
    let mut cur_segs = Vec::new();
    for (part, range) in segments {
        let mut start = range.start;
        while start < range.end {
            let take = (range.end - start).min(chunk_size - cur_len);
            cur_segs.push((*part, start..start + take));
            cur_len += take;
            start += take;
            if cur_len == chunk_size {
                plan.push((cur_len, std::mem::take(&mut cur_segs)));
                cur_len = 0;
            }
        }
    }
    if cur_len > 0 {
        plan.push((cur_len, cur_segs));
    }
    plan
}

#[allow(clippy::too_many_arguments)]
fn carve_chunk_buffers<'a>(
    plan: &[SegmentChunk],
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
            segments: segs.clone(),
        });
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn fill_chunk(
    kernel_cf: &dyn ConvolutionFunctionSet,
    known: &crate::records::KnownTables,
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
) -> (DirtyBatch, BlockBounds, Duration) {
    let mut dirty = match &targets.adjoint {
        Some((layout, _)) => {
            DirtyBatch::new(layout.planes().len(), layout.tile().shape.map(|n| n as u32))
        }
        None => DirtyBatch::empty(),
    };
    let mut bounds = scan.map_or_else(BlockBounds::empty, |sc| BlockBounds::new(sc.num_blocks));
    let mut tracker = match (scan, lut) {
        (Some(sc), Some(lut)) => {
            let p = sc.params;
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
                    model_info: sc.model_info,
                    lut,
                },
                &mut bounds,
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
                &mut dirty,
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
                &mut dirty,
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
    (dirty, bounds, copy)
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
        assert_sumwt_bits_eq("parallel_fill", &par_sw, &seq_sw);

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
