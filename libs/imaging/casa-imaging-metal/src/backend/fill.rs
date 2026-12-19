// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host-side ring-slot preparation (sequential and parallel) and fused
//! separable data+PSF dispatch helpers for [`MetalBackend`].

use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use casa_imaging_operator::{
    ConvolutionFunctionSet, GridAccumulator, Mode, NativeSource, OperatorError, SampleBlock, Work,
};
use num_complex::{Complex32, Complex64};

use super::{Kernel, MetalBackend, ParallelFor, Readback, device_cells};
use crate::records::{Footprint, MAX_TERMS, SampleRecord, Targets, prepare};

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
    sources: &'a mut [NativeSource],
    segments: Vec<(usize, Range<usize>)>,
}

struct ChunkOutcome {
    footprint: Footprint,
    sumwt: Option<Vec<f64>>,
    copy: Duration,
}

impl MetalBackend<'_> {
    /// Write the records, values, weights and inverse norms of the samples
    /// of `segments` (each a range of one of `parts`), in order, into ring
    /// slot `slot`, optionally fanning chunks across `parallel`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fill(
        &mut self,
        slot: usize,
        kernel: Kernel,
        parts: &[SampleBlock<'_>],
        segments: &[(usize, Range<usize>)],
        targets: &Targets<'_>,
        mut sumwt: Option<&mut [f64]>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<Footprint, OperatorError> {
        let npol = parts[0].npol;
        let count = segments.iter().map(|(_, range)| range.len()).sum::<usize>();
        let slot = &mut self.ring[slot];
        if slot.capacity < count || slot.npol != npol {
            let capacity = count.max(slot.capacity);
            let device = self.device;
            slot.records = device.buffer(capacity * size_of::<SampleRecord>())?;
            slot.values = device.buffer(capacity * npol * size_of::<Complex32>())?;
            slot.weights = device.buffer(capacity * npol * size_of::<f32>())?;
            slot.norms = device.buffer(capacity * npol * size_of::<Complex32>())?;
            slot.out = device.buffer(capacity * npol * size_of::<Complex32>())?;
            slot.sources = device.buffer(capacity * size_of::<NativeSource>())?;
            slot.capacity = capacity;
            slot.npol = npol;
        }
        let forward = matches!(
            kernel,
            Kernel::Predict | Kernel::PredictNative | Kernel::Residual
        );
        let records = slot.records.slice_mut::<SampleRecord>(count);
        let mut norms = forward.then(|| slot.norms.slice_mut::<Complex32>(count * npol));
        let values = slot.values.slice_mut::<Complex32>(count * npol);
        let weights = slot.weights.slice_mut::<f32>(count * npol);
        let sources = slot.sources.slice_mut::<NativeSource>(count);
        let kernel_cf = self.kernels.cf();
        let stage_timing = self.stage_timing;

        if let Some(parallel_for) = parallel
            && count >= PARALLEL_FILL_MIN_SAMPLES
        {
            let sumwt_len = sumwt.as_ref().map_or(0, |s| s.len());
            let plan = split_segments(segments, count, sumwt_len);
            if plan.len() > 1 {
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
                    sources,
                    npol,
                    values_per_sample,
                );
                let outcomes: Vec<Mutex<Option<ChunkOutcome>>> =
                    (0..chunks.len()).map(|_| Mutex::new(None)).collect();
                let slots: Vec<Mutex<Option<ChunkBuffers<'_>>>> =
                    chunks.drain(..).map(|c| Mutex::new(Some(c))).collect();
                self.kernels.with_known(|known| {
                    parallel_for(slots.len(), &|idx| {
                        let mut buf = slots[idx]
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take()
                            .expect("each parallel fill chunk runs once");
                        let mut local_sumwt = (sumwt_len > 0).then(|| vec![0.0_f64; sumwt_len]);
                        let (footprint, copy) = fill_chunk(
                            kernel_cf,
                            known,
                            kernel,
                            parts,
                            &buf.segments,
                            targets,
                            local_sumwt.as_deref_mut(),
                            buf.records,
                            buf.norms.as_deref_mut(),
                            buf.values,
                            buf.weights,
                            buf.sources,
                            npol,
                            stage_timing,
                        );
                        *outcomes[idx].lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(ChunkOutcome {
                                footprint,
                                sumwt: local_sumwt,
                                copy,
                            });
                    });
                });
                let mut footprint = Footprint::EMPTY;
                let mut max_copy = Duration::ZERO;
                for outcome in outcomes {
                    let outcome = outcome
                        .into_inner()
                        .unwrap_or_else(PoisonError::into_inner)
                        .expect("every parallel fill chunk completed");
                    footprint.merge(outcome.footprint);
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
                return Ok(footprint);
            }
        }

        let (footprint, copy) = self.kernels.with_known(|known| {
            fill_chunk(
                kernel_cf,
                known,
                kernel,
                parts,
                segments,
                targets,
                sumwt,
                records,
                norms,
                values,
                weights,
                sources,
                npol,
                stage_timing,
            )
        });
        if stage_timing {
            self.usage.copy += copy;
        }
        Ok(footprint)
    }

    /// Grid both `Mode::Data` and `Mode::Psf` from `parts` into `acc`, fusing
    /// separable small-support kernels into a single `spread_single_data_psf`
    /// dispatch when all referenced cells qualify.
    ///
    /// Falls back to sequential `Data` then `Psf` dispatches via
    /// [`Self::apply_parts_parallel`] when any cell is dense, oversized, or
    /// uses distinct Data vs PSF taps, or when the term ranges are not
    /// contiguous.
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
            std::ptr::addr_eq(cf, self.kernels.cf()),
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
                let (ok, uploaded) = self.kernels.can_fuse_data_and_psf(parts, &probe_targets)?;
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
            let mut params = self.params(&parts[0], &targets, false);
            params.psf_term_base = psf_terms.start as u32;
            params.psf_term_count = psf_terms.len() as u32;
            return self.run(
                Kernel::SpreadDataPsf,
                parts,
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
    mut sources: &'a mut [NativeSource],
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
        let (src, rest_src) = sources.split_at_mut(*len);
        sources = rest_src;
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
    segments: &[(usize, Range<usize>)],
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    mut norms: Option<&mut [Complex32]>,
    values: &mut [Complex32],
    weights: &mut [f32],
    sources: &mut [NativeSource],
    npol: usize,
    stage_timing: bool,
) -> (Footprint, Duration) {
    let mut footprint = Footprint::EMPTY;
    let mut copy = Duration::ZERO;
    let mut at = 0;
    for (part, range) in segments {
        let block = &parts[*part];
        let (here, cells) = (at..at + range.len(), at * npol..(at + range.len()) * npol);
        footprint.merge(prepare(
            kernel_cf,
            known,
            block,
            range.clone(),
            targets,
            sumwt.as_deref_mut(),
            &mut records[here.clone()],
            norms.as_deref_mut().map(|norms| &mut norms[cells.clone()]),
        ));
        match kernel {
            Kernel::Predict | Kernel::NativeModel => {}
            Kernel::PredictNative => {
                // The phase-centre phasor of each prediction, `e^{−iφ}`,
                // taken in f64 on the host (skipping trig when phase is 0).
                for (phasor, placement) in values[here.clone()]
                    .iter_mut()
                    .zip(&block.placements[range.clone()])
                {
                    if placement.phase == 0.0 {
                        *phasor = Complex32::new(1.0, 0.0);
                    } else {
                        let value = Complex64::from_polar(1.0, -placement.phase);
                        *phasor = Complex32::new(value.re as f32, value.im as f32);
                    }
                }
            }
            Kernel::Spread | Kernel::SpreadDataPsf | Kernel::Residual | Kernel::NativeResidual => {
                let start = stage_timing.then(std::time::Instant::now);
                let source = range.start * npol..range.end * npol;
                values[cells.clone()].copy_from_slice(&block.values[source.clone()]);
                weights[cells].copy_from_slice(&block.weights[source]);
                if kernel == Kernel::NativeResidual {
                    sources[here].copy_from_slice(&block.sources[range.clone()]);
                }
                if let Some(t) = start {
                    copy += t.elapsed();
                }
            }
        }
        at += range.len();
    }
    (footprint, copy)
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
        seq.kernels.learn(&block, 0..count, &targets).unwrap();
        seq.fill(
            0,
            Kernel::PredictNative,
            &parts,
            &segments,
            &targets,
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
        par.kernels.learn(&block, 0..count, &targets).unwrap();
        par.fill(
            0,
            Kernel::PredictNative,
            &parts,
            &segments,
            &targets,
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
