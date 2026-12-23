// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zero-cost [`casa_imaging_operator::DeviceDriver`] and
//! [`casa_imaging_operator::DeviceGridBackend`] implementations for Apple
//! Silicon Metal unified memory.

use casa_imaging_operator::{
    AccumulatorLayout, CellLocation, ConvolutionFunctionSet, DeviceAccounting, DeviceCapabilities,
    DeviceDriver, DeviceGridBackend, DeviceKernelStore, DeviceNativeCells, DeviceNoiseRow,
    DeviceNoiseTerm, DeviceTuning, DeviceWStacker, DirectFillSlice, DirectFillWork,
    DirectRingLease, GridAccumulator, LinearCubePair, ModeSet, OperatorError, ParallelFor,
    Placement, PreparedModelGrids, SampleBlock, WStackPlan, Work,
};
use num_complex::Complex32;

use crate::{
    CommandToken, DeviceKernels, DirectFillScratch, DirectRingFiller, DirectSlice, MetalBackend,
};

/// Concrete [`DeviceDriver`] for Apple Silicon unified-memory Metal devices.
///
/// Wired into `casa-imaging-runtime` from the `casa-imaging` composition
/// layer so `casa-imaging-runtime` carries zero dependency on
/// `casa-imaging-metal`.
#[derive(Clone, Copy, Debug, Default)]
pub struct MetalDriver;

impl DeviceAccounting for MetalDriver {
    fn capabilities(&self) -> Option<DeviceCapabilities> {
        crate::capabilities()
    }

    fn kernel_bytes(&self, cf: &dyn ConvolutionFunctionSet) -> u64 {
        crate::kernel_bytes(cf)
    }

    fn ring_bytes(&self, npol: usize) -> u64 {
        crate::ring_bytes(npol)
    }

    fn batch_bytes(&self, npol: usize, samples: usize) -> u64 {
        crate::batch_bytes(npol, samples)
    }

    fn accumulator_extra_bytes(&self, layout: &AccumulatorLayout) -> u64 {
        crate::accumulator_extra_bytes(layout.cells() as u64) + crate::fold_state_bytes(layout)
    }

    fn svd_extra_bytes(&self, cf: &dyn ConvolutionFunctionSet, layout: &AccumulatorLayout) -> u64 {
        let caps = self.planning_capabilities();
        let tuning = DeviceTuning::from_capabilities(caps);
        crate::svd22_extra_bytes_for(cf, layout, caps, tuning)
    }

    fn svd_model_extra_bytes(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        acc_layout: &AccumulatorLayout,
        model_layout: &AccumulatorLayout,
    ) -> u64 {
        let caps = self.planning_capabilities();
        let tuning = DeviceTuning::from_capabilities(caps);
        crate::svd22_model_extra_bytes_for(cf, acc_layout, model_layout, caps, tuning)
    }

    fn noise_bytes(&self, rows: usize, terms: usize) -> u64 {
        crate::noise_bytes(rows, terms)
    }

    fn backend_record_bytes(&self) -> usize {
        size_of::<MetalBackend>()
    }

    fn direct_fill_scratch_bytes(
        &self,
        grid_shape: [usize; 2],
        planes: usize,
        gpols: usize,
        terms: usize,
        workers: usize,
    ) -> u64 {
        const CHUNK_STATE_HEADER_BYTES: usize = 256;
        const BASE_SLACK_BYTES: usize = 1024;
        let [nx, ny] = grid_shape;
        let tiles_x = nx.div_ceil(crate::FOLD_TILE_SIDE);
        let tiles_y = (ny + 1).div_ceil(crate::FOLD_TILE_SIDE);
        let words_per_plane = (tiles_x * tiles_y).div_ceil(64);
        let planes_n = planes.max(1);
        let num_blocks = planes_n * gpols * terms;
        let dirty_bytes = planes_n * (24 + words_per_plane * size_of::<u64>() + size_of::<u32>());
        let bounds_bytes = if num_blocks <= crate::DENSE_BOUNDS_LIMIT {
            2 * num_blocks * size_of::<f32>()
        } else {
            2 * num_blocks * 32
        };
        let sumwt_bytes = num_blocks * size_of::<f64>();
        let per_state = dirty_bytes + bounds_bytes + sumwt_bytes;
        let cap_workers = workers.max(1).next_power_of_two();
        let vec_headers = cap_workers * (2 * size_of::<usize>() + CHUNK_STATE_HEADER_BYTES);
        (size_of::<DirectFillScratch>()
            + vec_headers
            + (workers.max(1) + 1) * per_state
            + BASE_SLACK_BYTES) as u64
    }

    fn wstack_layer_bytes(&self, plan: &WStackPlan, modes: ModeSet) -> u64 {
        crate::wstack_layer_bytes(plan, modes)
    }
}

impl DeviceDriver for MetalDriver {
    type Kernels = DeviceKernels;
    type CommandToken = CommandToken;
    type DirectScratch = DirectFillScratch;
    type Backend = MetalBackend;

    fn create_kernels(
        &self,
        cf: &dyn ConvolutionFunctionSet,
    ) -> Result<Self::Kernels, OperatorError> {
        DeviceKernels::new(cf)
    }

    fn create_backend(
        &self,
        kernels: &Self::Kernels,
        stage_timing: bool,
        defer_grid: bool,
    ) -> Result<Self::Backend, OperatorError> {
        let backend = MetalBackend::with_kernels(kernels, stage_timing)?;
        Ok(if defer_grid {
            backend.with_deferred_grid_completion()
        } else {
            backend
        })
    }

    fn create_accumulator(
        &self,
        layout: AccumulatorLayout,
    ) -> Result<GridAccumulator, OperatorError> {
        MetalBackend::accumulator(layout)
    }

    fn create_native_cells(&self, len: usize) -> Result<DeviceNativeCells, OperatorError> {
        MetalBackend::native_cells(len)
    }

    fn create_wstacker(
        &self,
        plan: &WStackPlan,
        fft_threads: usize,
        stage_timing: bool,
    ) -> Result<Option<Box<dyn DeviceWStacker>>, OperatorError> {
        if !crate::available() {
            return Ok(None);
        }
        let wstacker = crate::MetalWStacker::new(plan.clone(), fft_threads, stage_timing)?;
        Ok(Some(Box::new(wstacker)))
    }
}

impl DeviceKernelStore for DeviceKernels {
    fn bytes_held(&self) -> u64 {
        DeviceKernels::bytes_held(self)
    }
}

impl DirectFillSlice for DirectSlice<'_> {
    #[inline]
    fn capacity(&self) -> usize {
        DirectSlice::capacity(self)
    }

    #[inline]
    fn written(&self) -> usize {
        DirectSlice::written(self)
    }

    #[inline]
    fn remaining(&self) -> usize {
        DirectSlice::remaining(self)
    }

    #[inline]
    fn push_standard(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        DirectSlice::push_standard(self, placement, located, values, weights)
    }

    #[inline]
    fn begin_linear_row(&mut self) {
        DirectSlice::begin_linear_row(self);
    }

    #[inline]
    fn push_linear_cube(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        pair: &LinearCubePair,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool {
        DirectSlice::push_linear_cube(self, placement, located, pair, values, weights)
    }

    #[inline]
    fn finish(self) -> usize {
        DirectSlice::finish(self)
    }
}

impl<'a> DirectRingLease<'a> for DirectRingFiller<'a> {
    type Scratch = DirectFillScratch;
    type Slice<'s>
        = DirectSlice<'s>
    where
        Self: 's;

    fn capacity(&self) -> usize {
        DirectRingFiller::capacity(self)
    }

    fn npol(&self) -> usize {
        DirectRingFiller::npol(self)
    }

    fn is_linear_cube(&self) -> bool {
        DirectRingFiller::is_linear_cube(self)
    }

    fn slices_mut<'s>(
        &'s mut self,
        slice_count: usize,
        scratch: &'s mut Self::Scratch,
    ) -> Vec<Self::Slice<'s>> {
        DirectRingFiller::slices_mut(self, slice_count, scratch)
    }

    fn commit(self, scratch: &mut Self::Scratch) -> Result<(), OperatorError> {
        DirectRingFiller::commit(self, scratch)
    }
}

impl DeviceGridBackend for MetalBackend {
    type CommandToken = CommandToken;
    type DirectScratch = DirectFillScratch;
    type DirectLease<'a>
        = DirectRingFiller<'a>
    where
        Self: 'a;

    fn set_svd_budget(&mut self, bytes: Option<u64>) {
        MetalBackend::set_svd_budget(self, bytes);
    }

    fn reset_accumulators(
        &mut self,
        accumulators: &mut [GridAccumulator],
    ) -> Result<(), OperatorError> {
        MetalBackend::reset_accumulators(self, accumulators)
    }

    fn complete(&mut self) -> Result<(), OperatorError> {
        MetalBackend::complete(self)
    }

    fn last_command_token(&self) -> Option<Self::CommandToken> {
        MetalBackend::last_command_token(self)
    }

    fn wait_command_token(&mut self, token: Self::CommandToken) -> Result<(), OperatorError> {
        MetalBackend::wait_command_token(self, token)
    }

    fn zero_native_cells(
        &mut self,
        cells: &DeviceNativeCells,
        len: usize,
    ) -> Result<(), OperatorError> {
        MetalBackend::zero_native_cells(self, cells, len)
    }

    fn read_native_cells<'s>(
        &self,
        cells: &'s DeviceNativeCells,
        len: usize,
        _staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s [Complex32], OperatorError> {
        // SAFETY: the caller waited for device commands writing `cells`, and
        // `MetalBackend::native_cells` allocates shared unified memory.
        let mapped = unsafe { cells.mapped_cells() }
            .expect("MetalBackend::native_cells allocates host-mappable unified memory");
        Ok(&mapped[..len])
    }

    fn read_native_cells_mut<'s>(
        &self,
        cells: &'s mut DeviceNativeCells,
        len: usize,
        _staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s mut [Complex32], OperatorError> {
        // SAFETY: the caller waited for device commands accessing `cells`, and
        // `MetalBackend::native_cells` allocates shared unified memory.
        let mapped = unsafe { cells.mapped_cells_mut() }
            .expect("MetalBackend::native_cells allocates host-mappable unified memory");
        Ok(&mut mapped[..len])
    }

    fn copy_native_cells_to_host(
        &self,
        cells: &DeviceNativeCells,
        out: &mut [Complex32],
    ) -> Result<(), OperatorError> {
        // SAFETY: the caller waited for device commands writing `cells`, and
        // `MetalBackend::native_cells` allocates shared unified memory.
        let mapped = unsafe { cells.mapped_cells() }
            .expect("MetalBackend::native_cells allocates host-mappable unified memory");
        out.copy_from_slice(&mapped[..out.len()]);
        Ok(())
    }

    fn add_cell_noise(
        &mut self,
        cells: &DeviceNativeCells,
        rows: &[DeviceNoiseRow],
        terms: &[DeviceNoiseTerm],
        shape: (usize, usize),
    ) -> Result<(), OperatorError> {
        MetalBackend::add_cell_noise(self, cells, rows, terms, shape)
    }

    fn apply_parts_parallel(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        MetalBackend::apply_parts_parallel(self, parts, cf, work, parallel)
    }

    fn apply_data_and_psf_parts(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        MetalBackend::apply_data_and_psf_parts(self, parts, cf, acc, parallel)
    }

    fn predict_and_grid_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        cell_indices: &[&[u32]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        predicted_out: &DeviceNativeCells,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        MetalBackend::predict_and_grid_residual(
            self,
            parts,
            cell_indices,
            cf,
            model,
            acc,
            predicted_out,
            parallel,
        )
    }

    fn linear_cube_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        linear_pairs: &[&[LinearCubePair]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        MetalBackend::linear_cube_residual(self, parts, linear_pairs, cf, model, acc, parallel)
    }

    fn begin_direct_fill<'a>(
        &'a mut self,
        cf: &'a dyn ConvolutionFunctionSet,
        work: DirectFillWork<'a>,
        max_samples: usize,
    ) -> Result<Option<Self::DirectLease<'a>>, OperatorError> {
        MetalBackend::begin_direct_fill(self, cf, work, max_samples)
    }
}
