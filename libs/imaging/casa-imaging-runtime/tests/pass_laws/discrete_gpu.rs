// SPDX-License-Identifier: LGPL-3.0-or-later
//! Non-mappable discrete-GPU backend seam laws (#2840).
//!
//! Simulates a CUDA/Vulkan-style discrete GPU where neither grid accumulators
//! ([`DeviceCells::new_staged`]) nor native prediction buffers
//! ([`DeviceNativeCells::new_opaque`]) are host-mappable, and direct-fill
//! ring writes go through explicit staged host→device DMA leases
//! ([`DirectRingLease`]) rather than unified shared memory. Proves every
//! `casa-imaging-runtime` GPU path (direct-fill `DATA_PSF`/`Residual`/
//! `LinearCubeResidual` + `DevicePassCache`, direct single-pass `savemodel`
//! with partial flags and missed rows, multi-domain `PredictNative` +
//! `NativeResidualGrid` + `PendingSinkPredictions`, and `BlockPredictor` with
//! on-device cell noise) executes with zero unified-memory assumptions and
//! matches CPU `f32` results within `1e-5`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use casa_imaging_operator::{
    AccumulatorLayout, Basis, CellLocation, ConvolutionFunctionSet, CpuBackend, DeviceAccounting,
    DeviceCapabilities, DeviceCells, DeviceDriver, DeviceGridBackend, DeviceKernelStore,
    DeviceNativeCells, DeviceNoiseRow, DeviceNoiseTerm, DirectFillSlice, DirectFillWork,
    DirectRingLease, GridAccumulator, GridBackend, GridPrecision, GridStorage, LinearCubePair,
    Mode, ModeSet, NativeModel, NativeTarget, OperatorError, ParallelFor, Placement, PlaneRange,
    PreparedModelGrids, SampleBlock, SampleBuffer, SpectralAxis, SpectralKernel, SpectralResampler,
    StagedDeviceCells, WeightingGeneration, Work,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockPredictor, BoundedSource, CHUNK_PLACEMENTS, Cancel, DeviceNoise,
    DevicePassCache, MajorCyclePass, MetalSvdAdmission, NativeBlock, Partition, PassDomain,
    PassError, PredictionDomain, Residency, SourceError, VisibilitySink, WaveDemand, WorkerTeam,
    run_major_cycle, run_major_cycle_with_device,
};
use num_complex::Complex32;

use super::fixture::{
    FIRST_HZ, IMAGE, Rows, WIDTH_HZ, nearest_cube, operator, prediction_block, prediction_rows,
    prediction_shape, sparse_model, window_of, worst_relative,
};

const PARITY_TOLERANCE: f64 = 1.0e-5;

/// Counters proving staged DMA transfers and explicit readback occur instead
/// of direct unified-memory pointer dereferences.
#[derive(Default)]
struct DiscreteTelemetry {
    h2d_direct_leases: AtomicU64,
    h2d_direct_samples: AtomicU64,
    d2h_grid_downloads: AtomicU64,
    d2h_native_reads: AtomicU64,
    native_zeros: AtomicU64,
    completions: AtomicU64,
    device_noise_calls: AtomicU64,
    deferred_waits: AtomicU64,
}

/// Non-mappable discrete VRAM backing a [`GridAccumulator`].
struct MockDiscreteVramCells {
    vram: Mutex<Vec<Complex32>>,
    telemetry: Arc<DiscreteTelemetry>,
}

impl StagedDeviceCells for MockDiscreteVramCells {
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }

    fn download_to_host(&self, dst: &mut [Complex32]) {
        self.telemetry
            .d2h_grid_downloads
            .fetch_add(1, Ordering::Relaxed);
        let guard = self.vram.lock().expect("vram lock");
        dst.copy_from_slice(&guard[..dst.len()]);
    }

    fn clear_device(&self) {
        self.vram
            .lock()
            .expect("vram lock")
            .fill(Complex32::default());
    }
}

/// Non-mappable discrete VRAM backing [`DeviceNativeCells`].
struct MockDiscreteNativeVram {
    vram: Mutex<Vec<Complex32>>,
}

#[derive(Clone)]
struct MockDiscreteDriver {
    capabilities: DeviceCapabilities,
    telemetry: Arc<DiscreteTelemetry>,
}

impl MockDiscreteDriver {
    fn new() -> Self {
        Self {
            capabilities: DeviceCapabilities {
                unified_memory: false,
                max_working_set_bytes: 8 << 30,
                max_buffer_bytes: 4 << 30,
                slc_bytes: 4 << 20,
                max_threadgroup_bytes: 48 << 10,
                simd_width: 32,
                max_sub_samples: 65_536,
                max_single_lane_taps: 81,
                max_pols: 4,
                max_terms: 16,
                supports_direct_fill: true,
                supports_svd22: false,
            },
            telemetry: Arc::new(DiscreteTelemetry::default()),
        }
    }
}

#[derive(Clone)]
struct MockDiscreteKernels {
    bytes: u64,
}

impl DeviceKernelStore for MockDiscreteKernels {
    fn bytes_held(&self) -> u64 {
        self.bytes
    }
}

#[derive(Clone, Copy)]
struct MockCommandToken(u64);

#[derive(Default)]
struct MockDirectScratch {
    staged: Vec<StagedSliceBuf>,
}

struct StagedSliceBuf {
    npol: usize,
    placements: Vec<Placement>,
    values: Vec<Complex32>,
    weights: Vec<f32>,
    pairs: Vec<LinearCubePair>,
}

impl StagedSliceBuf {
    fn reset(&mut self, npol: usize, linear: bool) {
        self.npol = npol;
        self.placements.clear();
        self.values.clear();
        self.weights.clear();
        self.pairs.clear();
        let _ = linear;
    }
}

struct MockStagedDirectSlice<'s> {
    buf: &'s mut StagedSliceBuf,
    cap: usize,
    linear: bool,
}

impl DirectFillSlice for MockStagedDirectSlice<'_> {
    fn capacity(&self) -> usize {
        self.cap
    }

    fn written(&self) -> usize {
        self.buf.placements.len()
    }

    fn remaining(&self) -> usize {
        self.cap.saturating_sub(self.buf.placements.len())
    }

    fn push_standard(
        &mut self,
        placement: &Placement,
        _located: Option<CellLocation>,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        if self.remaining() == 0 {
            return false;
        }
        self.buf.placements.push(*placement);
        self.buf.values.extend_from_slice(&values[..self.buf.npol]);
        self.buf
            .weights
            .extend_from_slice(&weights[..self.buf.npol]);
        true
    }

    fn push_linear_cube(
        &mut self,
        placement: &Placement,
        _located: Option<CellLocation>,
        pair: &LinearCubePair,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        assert!(self.linear);
        if self.remaining() == 0 {
            return false;
        }
        self.buf.placements.push(*placement);
        self.buf.values.extend_from_slice(&values[..self.buf.npol]);
        self.buf
            .weights
            .extend_from_slice(&weights[..self.buf.npol]);
        self.buf.pairs.push(*pair);
        true
    }

    fn finish(self) -> usize {
        self.buf.placements.len()
    }
}

struct MockStagedDirectLease<'a> {
    backend: &'a mut MockDiscreteBackend,
    cf: &'a dyn ConvolutionFunctionSet,
    work: DirectFillWork<'a>,
    capacity: usize,
    npol: usize,
    linear: bool,
    slice_count: usize,
}

impl<'a> DirectRingLease<'a> for MockStagedDirectLease<'a> {
    type Scratch = MockDirectScratch;
    type Slice<'s>
        = MockStagedDirectSlice<'s>
    where
        Self: 's;

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn npol(&self) -> usize {
        self.npol
    }

    fn is_linear_cube(&self) -> bool {
        self.linear
    }

    fn slices_mut<'s>(
        &'s mut self,
        slice_count: usize,
        scratch: &'s mut Self::Scratch,
    ) -> Vec<Self::Slice<'s>> {
        self.slice_count = slice_count;
        while scratch.staged.len() < slice_count {
            scratch.staged.push(StagedSliceBuf {
                npol: self.npol,
                placements: Vec::new(),
                values: Vec::new(),
                weights: Vec::new(),
                pairs: Vec::new(),
            });
        }
        let per_slice = self.capacity / slice_count;
        scratch.staged[..slice_count]
            .iter_mut()
            .map(|buf| {
                buf.reset(self.npol, self.linear);
                MockStagedDirectSlice {
                    buf,
                    cap: per_slice,
                    linear: self.linear,
                }
            })
            .collect()
    }

    fn commit(self, scratch: &mut Self::Scratch) -> Result<(), OperatorError> {
        let mut total_samples = 0usize;
        for buf in &scratch.staged[..self.slice_count] {
            total_samples += buf.placements.len();
        }
        self.backend
            .telemetry
            .h2d_direct_leases
            .fetch_add(1, Ordering::Relaxed);
        self.backend
            .telemetry
            .h2d_direct_samples
            .fetch_add(total_samples as u64, Ordering::Relaxed);
        if total_samples == 0 {
            return Ok(());
        }
        let mut combined = SampleBuffer::with_capacity(self.npol, total_samples);
        let mut pairs = Vec::with_capacity(if self.linear { total_samples } else { 0 });
        for buf in &scratch.staged[..self.slice_count] {
            for (i, &pl) in buf.placements.iter().enumerate() {
                let lo = i * self.npol;
                let hi = lo + self.npol;
                combined.push(pl, &buf.values[lo..hi], &buf.weights[lo..hi]);
                if self.linear {
                    pairs.push(buf.pairs[i]);
                }
            }
        }
        let block = combined.block();
        let parts = [block];
        match self.work {
            DirectFillWork::DataPsf { acc } => self
                .backend
                .apply_data_and_psf_parts(&parts, self.cf, acc, None),
            DirectFillWork::Grid { mode, acc } => {
                self.backend
                    .apply_parts_parallel(&parts, self.cf, Work::Grid { mode, acc }, None)
            }
            DirectFillWork::Residual { model, acc } => self.backend.apply_parts_parallel(
                &parts,
                self.cf,
                Work::ResidualGrid {
                    model,
                    acc,
                    residual_out: None,
                },
                None,
            ),
            DirectFillWork::LinearCubeResidual { model, acc } => self.backend.linear_cube_residual(
                &parts,
                &[pairs.as_slice()],
                self.cf,
                model,
                acc,
                None,
            ),
        }
    }
}

struct MockDiscreteBackend {
    cpu: CpuBackend,
    telemetry: Arc<DiscreteTelemetry>,
    next_token: u64,
    last_token: Option<MockCommandToken>,
}

impl MockDiscreteBackend {
    fn bump_token(&mut self) -> MockCommandToken {
        self.next_token += 1;
        let tok = MockCommandToken(self.next_token);
        self.last_token = Some(tok);
        tok
    }

    /// Execute a `CpuBackend` operation against a temporary host accumulator
    /// mirroring non-mappable VRAM, then commit updated cells back into VRAM
    /// with a deferred fence and invalidated host mirror.
    fn with_vram_accumulator(
        &mut self,
        acc: &mut GridAccumulator,
        op: impl FnOnce(&mut CpuBackend, &mut GridAccumulator) -> Result<(), OperatorError>,
    ) -> Result<(), OperatorError> {
        let layout = acc.layout().clone();
        let track_sumwt = acc.sums_weights();
        let (vram_arc, prior_sumwt) = {
            let (_, storage, sumwt) = acc.backend_parts();
            let cells = storage
                .device()
                .expect("discrete backend requires DeviceCells accumulator");
            assert!(
                !cells.is_mapped(),
                "discrete VRAM accumulator must be non-mappable"
            );
            let vram = cells
                .owner()
                .downcast_ref::<MockDiscreteVramCells>()
                .expect("MockDiscreteVramCells");
            let snapshot = vram.vram.lock().expect("vram lock").clone();
            let prior_sw = sumwt.as_deref().map(<[f64]>::to_vec);
            (snapshot, prior_sw)
        };

        let mut host_acc = GridAccumulator::with_storage(layout, GridStorage::F32(vram_arc));
        if !track_sumwt {
            host_acc = host_acc.without_weight_sums();
        }
        if let Some(src_sw) = prior_sumwt.as_deref()
            && let Some(dst_sw) = host_acc.backend_parts().2
        {
            dst_sw.copy_from_slice(src_sw);
        }
        op(&mut self.cpu, &mut host_acc)?;

        let updated_sw = host_acc.backend_parts().2.as_deref().map(<[f64]>::to_vec);
        let (_, storage, sumwt) = acc.backend_parts();
        if let (Some(dst_sw), Some(src_sw)) = (sumwt, updated_sw.as_deref()) {
            dst_sw.copy_from_slice(src_sw);
        }
        let cells = storage.device().expect("device cells");
        let vram = cells
            .owner()
            .downcast_ref::<MockDiscreteVramCells>()
            .expect("MockDiscreteVramCells");
        let GridStorage::F32(updated) = host_acc.storage() else {
            unreachable!()
        };
        vram.vram
            .lock()
            .expect("vram lock")
            .copy_from_slice(updated);
        let telemetry = Arc::clone(&self.telemetry);
        // SAFETY: all device writes to `vram` are complete before `wait` runs,
        // and `defer` invalidates any cached host mirror so the next host read
        // runs `StagedDeviceCells::download_to_host`.
        unsafe {
            cells.defer(Box::new(move || {
                telemetry.deferred_waits.fetch_add(1, Ordering::Relaxed);
            }));
        }
        self.bump_token();
        Ok(())
    }

    fn apply_one(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError> {
        if block.is_empty() {
            return Ok(());
        }
        match work {
            Work::Grid { mode, acc } => self.with_vram_accumulator(acc, |cpu, host| {
                cpu.apply(block, cf, Work::Grid { mode, acc: host })
            }),
            Work::ResidualGrid {
                model,
                acc,
                residual_out,
            } => self.with_vram_accumulator(acc, |cpu, host| {
                cpu.apply(
                    block,
                    cf,
                    Work::ResidualGrid {
                        model,
                        acc: host,
                        residual_out,
                    },
                )
            }),
            Work::Predict { model, out } => self.cpu.apply(block, cf, Work::Predict { model, out }),
            Work::PredictNative {
                grids,
                terms,
                model,
                add,
            } => match model {
                NativeTarget::Host { cells, first } => self.cpu.apply(
                    block,
                    cf,
                    Work::PredictNative {
                        grids,
                        terms,
                        model: NativeTarget::Host { cells, first },
                        add,
                    },
                ),
                NativeTarget::Device(dev_cells) => {
                    assert!(
                        !dev_cells.is_mapped(),
                        "discrete native cells must be non-mappable"
                    );
                    let native = dev_cells
                        .owner()
                        .downcast_ref::<MockDiscreteNativeVram>()
                        .expect("MockDiscreteNativeVram");
                    let mut guard = native.vram.lock().expect("native vram lock");
                    self.cpu.apply(
                        block,
                        cf,
                        Work::PredictNative {
                            grids,
                            terms,
                            model: NativeTarget::Host {
                                cells: guard.as_mut_slice(),
                                first: 0,
                            },
                            add,
                        },
                    )?;
                    self.bump_token();
                    Ok(())
                }
            },
            Work::NativeResidualGrid { model, acc } => match model {
                NativeModel::Host { cells, first } => {
                    self.with_vram_accumulator(acc, |cpu, host| {
                        cpu.apply(
                            block,
                            cf,
                            Work::NativeResidualGrid {
                                model: NativeModel::Host { cells, first },
                                acc: host,
                            },
                        )
                    })
                }
                NativeModel::Device(dev_cells) => {
                    assert!(
                        !dev_cells.is_mapped(),
                        "discrete native cells must be non-mappable"
                    );
                    let native = dev_cells
                        .owner()
                        .downcast_ref::<MockDiscreteNativeVram>()
                        .expect("MockDiscreteNativeVram");
                    let snapshot = native.vram.lock().expect("native vram lock").clone();
                    self.with_vram_accumulator(acc, |cpu, host| {
                        cpu.apply(
                            block,
                            cf,
                            Work::NativeResidualGrid {
                                model: NativeModel::Host {
                                    cells: &snapshot,
                                    first: 0,
                                },
                                acc: host,
                            },
                        )
                    })
                }
            },
        }
    }
}

impl GridBackend for MockDiscreteBackend {
    fn apply(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError> {
        self.apply_one(block, cf, work)
    }
}

impl DeviceGridBackend for MockDiscreteBackend {
    type CommandToken = MockCommandToken;
    type DirectScratch = MockDirectScratch;
    type DirectLease<'a>
        = MockStagedDirectLease<'a>
    where
        Self: 'a;

    fn set_svd_budget(&mut self, _bytes: Option<u64>) {}

    fn reset_accumulators(
        &mut self,
        accumulators: &mut [GridAccumulator],
    ) -> Result<(), OperatorError> {
        for acc in accumulators {
            acc.reset();
        }
        self.last_token = None;
        Ok(())
    }

    fn complete(&mut self) -> Result<(), OperatorError> {
        self.telemetry.completions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn last_command_token(&self) -> Option<Self::CommandToken> {
        self.last_token
    }

    fn wait_command_token(&mut self, token: Self::CommandToken) -> Result<(), OperatorError> {
        assert!(token.0 <= self.next_token, "command token out of sequence");
        Ok(())
    }

    fn zero_native_cells(
        &mut self,
        cells: &DeviceNativeCells,
        len: usize,
    ) -> Result<(), OperatorError> {
        assert!(!cells.is_mapped());
        self.telemetry.native_zeros.fetch_add(1, Ordering::Relaxed);
        let native = cells
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        native.vram.lock().expect("native vram lock")[..len].fill(Complex32::default());
        self.bump_token();
        Ok(())
    }

    fn read_native_cells<'s>(
        &self,
        cells: &'s DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s [Complex32], OperatorError> {
        assert!(!cells.is_mapped());
        // SAFETY: opaque cells must return `None` from `mapped_cells`.
        assert!(unsafe { cells.mapped_cells() }.is_none());
        self.telemetry
            .d2h_native_reads
            .fetch_add(1, Ordering::Relaxed);
        let native = cells
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        let guard = native.vram.lock().expect("native vram lock");
        staging.clear();
        staging.extend_from_slice(&guard[..len]);
        Ok(staging.as_slice())
    }

    fn read_native_cells_mut<'s>(
        &self,
        cells: &'s mut DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s mut [Complex32], OperatorError> {
        assert!(!cells.is_mapped());
        // SAFETY: opaque cells must return `None` from `mapped_cells_mut`.
        assert!(unsafe { cells.mapped_cells_mut() }.is_none());
        self.telemetry
            .d2h_native_reads
            .fetch_add(1, Ordering::Relaxed);
        let native = cells
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        let guard = native.vram.lock().expect("native vram lock");
        staging.clear();
        staging.extend_from_slice(&guard[..len]);
        Ok(staging.as_mut_slice())
    }

    fn copy_native_cells_to_host(
        &self,
        cells: &DeviceNativeCells,
        out: &mut [Complex32],
    ) -> Result<(), OperatorError> {
        assert!(!cells.is_mapped());
        self.telemetry
            .d2h_native_reads
            .fetch_add(1, Ordering::Relaxed);
        let native = cells
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        let guard = native.vram.lock().expect("native vram lock");
        out.copy_from_slice(&guard[..out.len()]);
        Ok(())
    }

    fn add_cell_noise(
        &mut self,
        cells: &DeviceNativeCells,
        rows: &[DeviceNoiseRow],
        terms: &[DeviceNoiseTerm],
        (channels, correlations): (usize, usize),
    ) -> Result<(), OperatorError> {
        assert!(!cells.is_mapped());
        self.telemetry
            .device_noise_calls
            .fetch_add(1, Ordering::Relaxed);
        let native = cells
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        let mut guard = native.vram.lock().expect("native vram lock");
        let width = channels * correlations;
        for (i, row) in rows.iter().enumerate() {
            let slice = &mut guard[i * width..(i + 1) * width];
            let row_id = u64::from(row.row[0]) | (u64::from(row.row[1]) << 32);
            for term in terms {
                let noise = casa_numerics::cell_noise::CellNoise::new(term.key, term.sigma);
                noise.add_to_row(row_id, row.autocorrelation != 0, correlations, slice);
            }
        }
        self.bump_token();
        Ok(())
    }

    fn apply_parts_parallel(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        mut work: Work<'_>,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        for part in parts {
            let sub = match &mut work {
                Work::Grid { mode, acc } => Work::Grid { mode: *mode, acc },
                Work::ResidualGrid { model, acc, .. } => Work::ResidualGrid {
                    model,
                    acc,
                    residual_out: None,
                },
                Work::NativeResidualGrid { model, acc } => {
                    Work::NativeResidualGrid { model: *model, acc }
                }
                Work::PredictNative {
                    grids,
                    terms,
                    model,
                    add,
                } => Work::PredictNative {
                    grids,
                    terms,
                    model: match model {
                        NativeTarget::Host { cells, first } => NativeTarget::Host {
                            cells,
                            first: *first,
                        },
                        NativeTarget::Device(c) => NativeTarget::Device(c),
                    },
                    add: *add,
                },
                Work::Predict { .. } => unreachable!("apply_parts_parallel Predict"),
            };
            self.apply_one(part, cf, sub)?;
        }
        Ok(())
    }

    fn apply_data_and_psf_parts(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        acc: &mut GridAccumulator,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        self.with_vram_accumulator(acc, |cpu, host| {
            for part in parts {
                if !part.is_empty() {
                    cpu.apply_data_and_psf(part, cf, host)?;
                }
            }
            Ok(())
        })
    }

    fn predict_and_grid_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        cell_indices: &[&[u32]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        predicted_out: &DeviceNativeCells,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(!predicted_out.is_mapped());
        let native = predicted_out
            .owner()
            .downcast_ref::<MockDiscreteNativeVram>()
            .expect("MockDiscreteNativeVram");
        let mut pred_vram = native.vram.lock().expect("native vram lock");
        self.with_vram_accumulator(acc, |cpu, host| {
            for (part, &indices) in parts.iter().zip(cell_indices) {
                if part.is_empty() {
                    continue;
                }
                let mut preds = vec![Complex32::default(); part.len() * part.npol];
                cpu.apply(
                    part,
                    cf,
                    Work::Predict {
                        model,
                        out: &mut preds,
                    },
                )?;
                for (i, &cell) in indices.iter().enumerate() {
                    if cell == u32::MAX {
                        continue;
                    }
                    let dst = cell as usize * part.npol;
                    let src = i * part.npol;
                    pred_vram[dst..dst + part.npol].copy_from_slice(&preds[src..src + part.npol]);
                }
                cpu.apply(
                    part,
                    cf,
                    Work::ResidualGrid {
                        model,
                        acc: host,
                        residual_out: None,
                    },
                )?;
            }
            Ok(())
        })
    }

    fn linear_cube_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        linear_pairs: &[&[LinearCubePair]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let model_first = model.layout().planes().start;
        self.with_vram_accumulator(acc, |cpu, host| {
            for (part, &pairs) in parts.iter().zip(linear_pairs) {
                if part.is_empty() {
                    continue;
                }
                let npol = part.npol;
                let mut residuals = part.values.to_vec();
                let mut leg_buf = SampleBuffer::with_capacity(npol, 1);
                let mut leg_pred = vec![Complex32::default(); npol];
                let zero_vals = vec![Complex32::default(); npol];
                let one_wts = vec![1.0_f32; npol];
                for (i, (&pl, &pair)) in part.placements.iter().zip(pairs).enumerate() {
                    let mut sum = vec![Complex32::default(); npol];
                    for leg in 0..2 {
                        let plane = pair.plane_index(leg);
                        if plane == casa_imaging_operator::NO_CELL {
                            continue;
                        }
                        let scale = pair.freq_scale(leg);
                        let mut leg_pl = pl;
                        leg_pl.u *= scale;
                        leg_pl.v *= scale;
                        leg_pl.w *= scale;
                        leg_pl.phase = 0.0;
                        leg_pl.plane = plane;
                        leg_pl.cf = pair.cf_key(leg);
                        leg_pl.prediction_w_positive = pair.w_positive(leg);
                        let _ = model_first;
                        leg_buf.clear();
                        leg_buf.push(leg_pl, &zero_vals, &one_wts);
                        leg_pred.fill(Complex32::default());
                        cpu.apply(
                            &leg_buf.block(),
                            cf,
                            Work::Predict {
                                model,
                                out: &mut leg_pred,
                            },
                        )?;
                        let alpha = Complex32::new(pair.alpha[leg][0], pair.alpha[leg][1]);
                        for (s, &p) in sum.iter_mut().zip(&leg_pred) {
                            *s += alpha * p;
                        }
                    }
                    let base = i * npol;
                    for p in 0..npol {
                        residuals[base + p] -= sum[p] * part.weights[base + p];
                    }
                }
                let res_block = SampleBlock {
                    placements: part.placements,
                    values: &residuals,
                    weights: part.weights,
                    sources: &[],
                    npol,
                };
                cpu.apply(
                    &res_block,
                    cf,
                    Work::Grid {
                        mode: Mode::Data,
                        acc: host,
                    },
                )?;
            }
            Ok(())
        })
    }

    fn begin_direct_fill<'a>(
        &'a mut self,
        cf: &'a dyn ConvolutionFunctionSet,
        work: DirectFillWork<'a>,
        max_samples: usize,
    ) -> Result<Option<Self::DirectLease<'a>>, OperatorError> {
        let linear = matches!(work, DirectFillWork::LinearCubeResidual { .. });
        let npol = cf.mueller().visibility_pols();
        Ok(Some(MockStagedDirectLease {
            backend: self,
            cf,
            work,
            capacity: max_samples.min(65_536),
            npol,
            linear,
            slice_count: 0,
        }))
    }
}

impl DeviceAccounting for MockDiscreteDriver {
    fn capabilities(&self) -> Option<DeviceCapabilities> {
        Some(self.capabilities)
    }

    fn kernel_bytes(&self, cf: &dyn ConvolutionFunctionSet) -> u64 {
        cf.tap_footprint().tap_bytes + cf.tap_footprint().norm_bytes
    }

    fn ring_bytes(&self, npol: usize) -> u64 {
        (65_536 * (64 + npol * 24)) as u64
    }

    fn batch_bytes(&self, npol: usize, samples: usize) -> u64 {
        (samples * npol * size_of::<Complex32>()) as u64
    }

    fn accumulator_extra_bytes(&self, layout: &AccumulatorLayout) -> u64 {
        layout.cells() as u64 * 16
    }

    fn svd_extra_bytes(&self, _: &dyn ConvolutionFunctionSet, _: &AccumulatorLayout) -> u64 {
        0
    }

    fn svd_model_extra_bytes(
        &self,
        _: &dyn ConvolutionFunctionSet,
        _: &AccumulatorLayout,
        _: &AccumulatorLayout,
    ) -> u64 {
        0
    }

    fn noise_bytes(&self, rows: usize, terms: usize) -> u64 {
        (rows * size_of::<DeviceNoiseRow>() + terms * size_of::<DeviceNoiseTerm>()) as u64
    }

    fn backend_record_bytes(&self) -> usize {
        size_of::<MockDiscreteBackend>()
    }

    fn direct_fill_scratch_bytes(
        &self,
        _grid_shape: [usize; 2],
        _planes: usize,
        _gpols: usize,
        _terms: usize,
        workers: usize,
    ) -> u64 {
        (workers.max(1) * 4096) as u64
    }
}

impl DeviceDriver for MockDiscreteDriver {
    type Kernels = MockDiscreteKernels;
    type CommandToken = MockCommandToken;
    type DirectScratch = MockDirectScratch;
    type Backend = MockDiscreteBackend;

    fn create_kernels(
        &self,
        cf: &dyn ConvolutionFunctionSet,
    ) -> Result<Self::Kernels, OperatorError> {
        Ok(MockDiscreteKernels {
            bytes: self.kernel_bytes(cf),
        })
    }

    fn create_backend(
        &self,
        _kernels: &Self::Kernels,
        _stage_timing: bool,
        _defer_grid: bool,
    ) -> Result<Self::Backend, OperatorError> {
        Ok(MockDiscreteBackend {
            cpu: CpuBackend::new(),
            telemetry: Arc::clone(&self.telemetry),
            next_token: 0,
            last_token: None,
        })
    }

    fn create_accumulator(
        &self,
        layout: AccumulatorLayout,
    ) -> Result<GridAccumulator, OperatorError> {
        let len = layout.cells();
        let staged = Box::new(MockDiscreteVramCells {
            vram: Mutex::new(vec![Complex32::default(); len]),
            telemetry: Arc::clone(&self.telemetry),
        });
        let cells = DeviceCells::new_staged(len, staged);
        assert!(!cells.is_mapped());
        Ok(GridAccumulator::with_storage(
            layout,
            GridStorage::Device(cells),
        ))
    }

    fn create_native_cells(&self, len: usize) -> Result<DeviceNativeCells, OperatorError> {
        let native = DeviceNativeCells::new_opaque(
            len,
            Box::new(MockDiscreteNativeVram {
                vram: Mutex::new(vec![Complex32::default(); len]),
            }),
        );
        assert!(!native.is_mapped());
        Ok(native)
    }
}

#[test]
fn opaque_discrete_native_cells_refuse_direct_host_pointer_dereference() {
    let driver = MockDiscreteDriver::new();
    let cells = driver.create_native_cells(16).expect("opaque cells");
    assert!(!cells.is_mapped());
    // SAFETY: `mapped_cells()` checks backing kind and returns `None` for opaque VRAM.
    assert!(unsafe { cells.mapped_cells() }.is_none());
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: intentional negative contract test verifying `host_cells` refuses opaque VRAM.
        let _ = unsafe { cells.host_cells() };
    }));
    assert!(
        panicked.is_err(),
        "host_cells must panic on opaque discrete VRAM"
    );
}

#[test]
fn discrete_gpu_direct_fill_staged_dma_and_pass_cache_match_cpu() {
    let driver = MockDiscreteDriver::new();
    // 1. Standard continuum DATA_PSF + Residual through staged DirectRingLease
    //    (discrete `direct_fill_min_acc_bytes() == 0` enables direct fill on 64^2).
    let op = operator(GridPrecision::F32, Basis::Constant);
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 501);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&op, &model, planes))
    };
    let mut rows = Rows::random(120, 503, op.geometry());
    let domain = PassDomain {
        operator: &op,
        resampler: &direct,
        partition: Partition::regions(&op, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut cache = DevicePassCache::<MockDiscreteDriver>::new();

    for (label, modes, with_model) in [
        ("data_psf", ModeSet::DATA_PSF, false),
        ("residual", ModeSet::DATA, true),
    ] {
        let cpu_pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes,
            refill_scalar_sum_weight: false,
            model: with_model.then_some(&prepare as &_),
            residency: Residency::All,
            native_spacing_hz: WIDTH_HZ,
            backend: BackendChoice::Cpu,
            metal_stage_timing: false,
            metal_svd: MetalSvdAdmission::None,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut cpu_imgs = Vec::new();
        run_major_cycle(
            &cpu_pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                cpu_imgs.push(img);
                Ok(())
            },
            None,
        )
        .expect("cpu pass");

        let gpu_pass = MajorCyclePass {
            backend: BackendChoice::Metal,
            ..cpu_pass
        };
        let mut gpu_imgs = Vec::new();
        run_major_cycle_with_device(
            &gpu_pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                gpu_imgs.push(img);
                Ok(())
            },
            None,
            Some(&driver),
            Some(&mut cache),
        )
        .expect("discrete gpu pass");

        assert!(!cache.is_empty());
        assert!(cache.admitted_bytes() > 0);
        let worst = worst_relative(&gpu_imgs[0], &cpu_imgs[0]);
        assert!(worst <= PARITY_TOLERANCE, "{label}: worst={worst}");
    }
    assert!(driver.telemetry.h2d_direct_leases.load(Ordering::Relaxed) >= 2);
    assert!(driver.telemetry.h2d_direct_samples.load(Ordering::Relaxed) > 0);
    assert!(driver.telemetry.d2h_grid_downloads.load(Ordering::Relaxed) >= 2);
    assert!(driver.telemetry.deferred_waits.load(Ordering::Relaxed) >= 2);

    // 2. Linear-cube residual over staged `DirectRingLease` (`push_linear_cube`) in waves.
    let axis = SpectralAxis::new(FIRST_HZ + 0.7 * WIDTH_HZ, 2.0 * WIDTH_HZ, 3).expect("axis");
    let lin_resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let lin_op = operator(GridPrecision::F32, lin_resampler.basis());
    let lin_model = sparse_model(IMAGE, 3, 509);
    let lin_prepare =
        |_: usize, p: PlaneRange| -> Result<_, PassError> { Ok(window_of(&lin_op, &lin_model, p)) };
    let mut lin_rows = Rows::at(
        100,
        521,
        lin_op.geometry(),
        (0..10).map(|c| FIRST_HZ + c as f64 * WIDTH_HZ).collect(),
    );
    let lin_domain = PassDomain {
        operator: &lin_op,
        resampler: &lin_resampler,
        partition: Partition::Planes { owners: 1 },
    };
    let leases_before = driver.telemetry.h2d_direct_leases.load(Ordering::Relaxed);
    let mut run_lin = |backend| {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&lin_domain),
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&lin_prepare),
            residency: Residency::Waves { planes_per_wave: 2 },
            native_spacing_hz: WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: MetalSvdAdmission::None,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut joined: Option<casa_imaging_operator::NormalImages> = None;
        let drv = (backend == BackendChoice::Metal).then_some(&driver);
        run_major_cycle_with_device(
            &pass,
            &mut lin_rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                match &mut joined {
                    Some(acc) => acc.planes.extend(img.planes),
                    None => joined = Some(img),
                }
                Ok(())
            },
            None,
            drv,
            None,
        )
        .expect("linear cube");
        joined.expect("images")
    };
    let cpu_lin = run_lin(BackendChoice::Cpu);
    let gpu_lin = run_lin(BackendChoice::Metal);
    assert!(driver.telemetry.h2d_direct_leases.load(Ordering::Relaxed) > leases_before);
    let worst = worst_relative(&gpu_lin, &cpu_lin);
    assert!(worst <= PARITY_TOLERANCE, "linear cube worst={worst}");
}

#[test]
fn discrete_gpu_direct_savemodel_matches_cpu_and_drains_after_write_failure() {
    const REFUSAL: &str = "second block refused";
    let driver = MockDiscreteDriver::new();
    let zeros = || driver.telemetry.native_zeros.load(Ordering::Relaxed);
    let op = operator(GridPrecision::F32, Basis::Constant);
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 541);
    let prepare =
        |_: usize, p: PlaneRange| -> Result<_, PassError> { Ok(window_of(&op, &model, p)) };
    let mut rows = Rows::random(48, 547, op.geometry());
    rows.block_rows = 16;
    for row in &mut rows.rows {
        row.flags.fill(false);
    }
    // Block 1 all-flagged (zero_native_cells only), block 2 partial flag + zero-weight row.
    for row in &mut rows.rows[16..32] {
        row.flags.fill(true);
    }
    rows.rows[34].flags[0] = true;
    rows.rows[38].weights.fill(0.0);

    let domain = PassDomain {
        operator: &op,
        resampler: &direct,
        partition: Partition::regions(&op, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut save = |backend, fail_second: bool| {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: MetalSvdAdmission::None,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut preds = Vec::new();
        let mut completions_at_error = None;
        let mut write = |_b: &NativeBlock, p: &[Complex32]| {
            if fail_second && !preds.is_empty() {
                completions_at_error = Some(driver.telemetry.completions.load(Ordering::Relaxed));
                return Err(REFUSAL.into());
            }
            preds.extend_from_slice(p);
            Ok::<_, SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut imgs = Vec::new();
        let drv = (backend == BackendChoice::Metal).then_some(&driver);
        let result = run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                imgs.push(img);
                Ok(())
            },
            Some(&mut sink),
            drv,
            None,
        );
        if let Some(before) = completions_at_error {
            assert!(imgs.is_empty());
            assert!(driver.telemetry.completions.load(Ordering::Relaxed) > before);
        }
        result.map(|_| (imgs.pop().expect("img"), preds))
    };
    let (cpu_img, cpu_preds) = save(BackendChoice::Cpu, false).expect("CPU savemodel");
    let (gpu_img, gpu_preds) = save(BackendChoice::Metal, false).expect("device savemodel");
    assert!(zeros() >= 3);
    assert!(driver.telemetry.d2h_native_reads.load(Ordering::Relaxed) >= 3);
    assert_eq!(gpu_preds.len(), cpu_preds.len());
    let peak = cpu_preds.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
    let worst_pred = gpu_preds
        .iter()
        .zip(&cpu_preds)
        .map(|(g, c)| (g - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(peak > 0.0 && f64::from(worst_pred / peak) <= PARITY_TOLERANCE);
    assert!(worst_relative(&gpu_img, &cpu_img) <= PARITY_TOLERANCE);

    // The third block is submitted before the second write fails. Require
    // the owner to drain after that failure, even though no images return.
    let before = zeros();
    let failed = save(BackendChoice::Metal, true);
    assert!(matches!(failed, Err(PassError::VisibilityWrite(e)) if e.to_string() == REFUSAL));
    assert_eq!(zeros() - before, 3);
}

#[test]
fn discrete_gpu_multi_domain_native_residuals_match_cpu() {
    let driver = MockDiscreteDriver::new();
    let op = operator(GridPrecision::F32, Basis::Constant);
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 541);
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");

    // Multi-domain `PredictNative` + `NativeResidualGrid` + `PendingSinkPredictions`
    // through staged D2H readback.
    let op2 = operator(GridPrecision::F32, Basis::Constant);
    let model2 = sparse_model(IMAGE, 1, 557);
    let mut multi_rows = Rows::random(40, 563, op.geometry());
    multi_rows.add_domain(0.35, 569);
    let prepare_multi = |idx: usize, p: PlaneRange| -> Result<_, PassError> {
        if idx == 0 {
            Ok(window_of(&op, &model, p))
        } else {
            Ok(window_of(&op2, &model2, p))
        }
    };
    let multi_domains = [
        PassDomain {
            operator: &op,
            resampler: &direct,
            partition: Partition::regions(&op, 1),
        },
        PassDomain {
            operator: &op2,
            resampler: &direct,
            partition: Partition::regions(&op2, 1),
        },
    ];
    let reads_before = driver.telemetry.d2h_native_reads.load(Ordering::Relaxed);
    let mut run_multi = |backend| {
        let pass = MajorCyclePass {
            domains: &multi_domains,
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare_multi),
            residency: Residency::All,
            native_spacing_hz: WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: MetalSvdAdmission::None,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut preds = Vec::new();
        let mut write = |_b: &NativeBlock, p: &[Complex32]| {
            preds.extend_from_slice(p);
            Ok::<_, SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut imgs = Vec::new();
        let drv = (backend == BackendChoice::Metal).then_some(&driver);
        run_major_cycle_with_device(
            &pass,
            &mut multi_rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                imgs.push(img);
                Ok(())
            },
            Some(&mut sink),
            drv,
            None,
        )
        .expect("multi-domain savemodel");
        (imgs, preds)
    };
    let (cpu_multi_imgs, cpu_multi_preds) = run_multi(BackendChoice::Cpu);
    let (gpu_multi_imgs, gpu_multi_preds) = run_multi(BackendChoice::Metal);
    assert!(driver.telemetry.d2h_native_reads.load(Ordering::Relaxed) > reads_before);
    let peak_m = cpu_multi_preds
        .iter()
        .map(|c| c.norm())
        .fold(0.0_f32, f32::max);
    let worst_m = gpu_multi_preds
        .iter()
        .zip(&cpu_multi_preds)
        .map(|(g, c)| (g - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(peak_m > 0.0 && f64::from(worst_m / peak_m) <= PARITY_TOLERANCE);
    for (g, c) in gpu_multi_imgs.iter().zip(&cpu_multi_imgs) {
        assert!(worst_relative(g, c) <= PARITY_TOLERANCE);
    }

    // Verify `WaveDemand` charges explicit readback staging on discrete GPUs
    // (`!unified_memory`) and zero staging on Apple Silicon unified memory.
    let block = multi_rows.maximum_block();
    let expected_staging =
        (block.rows * block.channels() * block.correlations * size_of::<Complex32>()) as u64;
    assert_eq!(
        driver.native_readback_staging_bytes(block.rows * block.channels() * block.correlations),
        expected_staging
    );
    assert_eq!(
        casa_imaging_metal::MetalDriver
            .native_readback_staging_bytes(block.rows * block.channels() * block.correlations),
        0
    );
    let discrete_write = WaveDemand {
        domains: &multi_domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: WIDTH_HZ,
        workers: 2,
        backend: BackendChoice::Metal,
        device: Some(&driver),
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: true,
        stitched_bytes_per_channel: 0,
    };
    let discrete_no_write = WaveDemand {
        writes_predictions: false,
        ..discrete_write
    };
    assert!(
        discrete_write.owners(1).visibilities
            >= discrete_no_write.owners(1).visibilities + expected_staging
    );
}

#[test]
fn discrete_gpu_block_predictor_with_device_noise_matches_cpu() {
    let driver = MockDiscreteDriver::new();
    let resampler = nearest_cube().predicting_autocorrelations();
    let op1 = operator(GridPrecision::F32, resampler.basis());
    let op2 = operator(GridPrecision::F32, resampler.basis());
    let m1 = window_of(&op1, &sparse_model(IMAGE, 3, 601), PlaneRange::new(0, 3));
    let m2 = window_of(&op2, &sparse_model(IMAGE, 3, 607), PlaneRange::new(0, 3));
    let rows = prediction_rows(50, 613, &op1, 2);
    let domains = [
        PredictionDomain {
            operator: &op1,
            resampler: &resampler,
            model: (&m1).into(),
        },
        PredictionDomain {
            operator: &op2,
            resampler: &resampler,
            model: (&m2).into(),
        },
    ];
    let shape = prediction_shape(&rows, 25);
    let team = WorkerTeam::new(2).expect("team");
    let mut cpu_pred =
        BlockPredictor::new(&domains, BackendChoice::Cpu, shape, 2, false).expect("cpu predictor");
    let mut gpu_pred = BlockPredictor::new_with_device(
        &domains,
        BackendChoice::Metal,
        shape,
        2,
        false,
        Some(&driver),
    )
    .expect("discrete predictor");
    assert!(gpu_pred.adds_noise_on_device());
    assert!(!cpu_pred.adds_noise_on_device());

    let block = prediction_block(&rows, 0..25);
    let width = block.channels() * block.correlations();
    let mut cpu_out = vec![Complex32::default(); block.len() * width];
    let mut gpu_out = vec![Complex32::default(); block.len() * width];
    let noise_rows: Vec<DeviceNoiseRow> = (0..block.len())
        .map(|r| DeviceNoiseRow {
            row: [r as u32, (r as u64 >> 32) as u32],
            autocorrelation: u32::from(r % 5 == 0),
        })
        .collect();
    let noise_terms = [DeviceNoiseTerm {
        key: [77, 0x0100_0001],
        sigma: 0.25,
    }];
    cpu_pred
        .predict_into(&block, &team, &mut cpu_out)
        .expect("cpu predict");
    for (r, row) in noise_rows.iter().enumerate() {
        let noise =
            casa_numerics::cell_noise::CellNoise::new(noise_terms[0].key, noise_terms[0].sigma);
        noise.add_to_row(
            r as u64,
            row.autocorrelation != 0,
            block.correlations(),
            &mut cpu_out[r * width..(r + 1) * width],
        );
    }
    gpu_pred
        .predict_into_with_noise(
            &block,
            &team,
            &mut gpu_out,
            DeviceNoise {
                rows: &noise_rows,
                terms: &noise_terms,
            },
        )
        .expect("discrete predict with noise");

    assert_eq!(
        driver.telemetry.device_noise_calls.load(Ordering::Relaxed),
        1
    );
    assert_eq!(driver.telemetry.d2h_native_reads.load(Ordering::Relaxed), 1);
    let peak = cpu_out.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
    let worst = gpu_out
        .iter()
        .zip(&cpu_out)
        .map(|(g, c)| (g - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(peak > 0.0 && f64::from(worst / peak) <= PARITY_TOLERANCE);
}
