// SPDX-License-Identifier: LGPL-3.0-or-later
//! The backend on hosts without Metal: it cannot be constructed.

use std::convert::Infallible;

use casa_imaging_operator::{
    AccumulatorLayout, CellLocation, ConvolutionFunctionSet, DeviceCapabilities, DeviceFailure,
    DeviceNativeCells, DeviceWStacker, GridAccumulator, GridBackend, ModeSet, ModelImages,
    ModelPrescale, NormalImages, OperatorError, Placement, PreparedModelGrids, SampleBlock,
    WStackPlan, WStackSampleStore, Work,
};
pub use casa_imaging_operator::{DeviceTuning as MetalTuning, DirectFillWork, ParallelFor};
use num_complex::Complex32;

/// Shared Metal device buffers and lookup tables for one kernel set; this
/// host has no Metal, so [`DeviceKernels::new`] always fails with
/// [`DeviceFailure::Unavailable`].
#[derive(Clone)]
pub struct DeviceKernels {
    never: Infallible,
}

impl DeviceKernels {
    /// Always [`DeviceFailure::Unavailable`] on this host.
    pub fn new(_kernels: &dyn ConvolutionFunctionSet) -> Result<Self, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Unreachable: no kernel store exists on this host.
    #[must_use]
    pub fn bytes_held(&self) -> u64 {
        match self.never {}
    }
}

/// Opaque handle to a committed GPU command buffer; this host has no Metal.
#[derive(Clone)]
pub struct CommandToken {
    never: Infallible,
}

/// Reusable host scratch across [`DirectRingFiller`] dispatches (no-op on
/// hosts without Metal).
#[derive(Default)]
pub struct DirectFillScratch {
    _private: (),
}

impl DirectFillScratch {
    /// Create empty reusable scratch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Reserved ring-slot writer for direct worker placement into Metal shared
/// buffers; unreachable on hosts without Metal.
pub struct DirectRingFiller<'a> {
    never: Infallible,
    _marker: std::marker::PhantomData<&'a mut ()>,
}

impl<'a> DirectRingFiller<'a> {
    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn capacity(&self) -> usize {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn npol(&self) -> usize {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn is_linear_cube(&self) -> bool {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn adjoint_oversampling(&self) -> u16 {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn adjoint_half_support(&self) -> [u16; 2] {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn forward_oversampling(&self) -> u16 {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    pub fn slices_mut<'s>(
        &'s mut self,
        _slice_count: usize,
        _scratch: &'s mut DirectFillScratch,
    ) -> Vec<DirectSlice<'s>> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn commit(self, _scratch: &mut DirectFillScratch) -> Result<(), OperatorError> {
        match self.never {}
    }
}

/// Disjoint worker slice into a reserved [`DirectRingFiller`] ring slot;
/// unreachable on hosts without Metal.
pub struct DirectSlice<'a> {
    never: Infallible,
    _marker: std::marker::PhantomData<&'a mut ()>,
}

impl DirectSlice<'_> {
    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn capacity(&self) -> usize {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn written(&self) -> usize {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn remaining(&self) -> usize {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    pub fn push_standard(
        &mut self,
        _placement: &Placement,
        _located: Option<CellLocation>,
        _values: &[Complex32],
        _weights: &[f32],
    ) -> bool {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    pub fn begin_linear_row(&mut self) {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    pub fn push_linear_cube(
        &mut self,
        _placement: &Placement,
        _located: Option<CellLocation>,
        _pair: &crate::LinearCubePair,
        _values: &[Complex32],
        _weights: &[f32],
    ) -> bool {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn finish(self) -> usize {
        match self.never {}
    }
}

/// Exact worst-case extra device bytes allocated for `slot.tile_order` across
/// all ring slots when UV-tiling is active on supports `<= tile_dim`.
#[must_use]
pub const fn uv_tile_order_max_bytes() -> u64 {
    (crate::RING * crate::MAX_SUB * 4 * size_of::<u32>()) as u64
}

/// The Metal gridding backend; this host has no Metal, so
/// [`MetalBackend::new`] always fails with [`DeviceFailure::Unavailable`].
pub struct MetalBackend {
    never: Infallible,
}

impl MetalBackend {
    /// Always [`DeviceFailure::Unavailable`] on this host.
    #[must_use]
    pub fn with_bin_tile(self, _enabled: bool) -> Self {
        match self.never {}
    }

    /// Always [`DeviceFailure::Unavailable`] on this host.
    pub fn new(
        _kernels: &dyn ConvolutionFunctionSet,
        _stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Always [`DeviceFailure::Unavailable`] on this host.
    pub fn with_kernels(
        _kernels: &DeviceKernels,
        _stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Total device bytes of an accumulator for `layout`: primary `Complex32`
    /// grid plus compensated rounding-loss grids (full-plane or half-plane).
    #[must_use]
    pub const fn grid_bytes(layout: &AccumulatorLayout) -> u64 {
        let cells = layout.cells() as u64;
        cells
            .saturating_mul(size_of::<num_complex::Complex32>() as u64)
            .saturating_add(crate::accumulator_extra_bytes(cells))
    }

    /// Always [`DeviceFailure::Unavailable`] on this host.
    pub fn accumulator(_layout: AccumulatorLayout) -> Result<GridAccumulator, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Always [`DeviceFailure::Unavailable`] on this host.
    pub fn native_cells(_len: usize) -> Result<DeviceNativeCells, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn reset_accumulators(
        &mut self,
        _accumulators: &mut [GridAccumulator],
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn zero_native_cells(
        &mut self,
        _cells: &DeviceNativeCells,
        _len: usize,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn with_deferred_grid_completion(self) -> Self {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn capabilities(&self) -> DeviceCapabilities {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn tuning(&self) -> MetalTuning {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn with_tuning(self, _tuning: MetalTuning) -> Self {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn with_svd_budget(self, _bytes: Option<u64>) -> Self {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    pub fn set_svd_budget(&mut self, _bytes: Option<u64>) {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn kernel_bytes_held(&self) -> u64 {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    #[must_use]
    pub fn last_command_token(&self) -> Option<CommandToken> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn wait_command_token(&mut self, token: CommandToken) -> Result<(), OperatorError> {
        match token.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn complete(&mut self) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn add_cell_noise(
        &mut self,
        _cells: &DeviceNativeCells,
        _rows: &[crate::MetalNoiseRow],
        _terms: &[crate::MetalNoiseTerm],
        _shape: (usize, usize),
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn apply_parts(
        &mut self,
        _parts: &[SampleBlock<'_>],
        _cf: &dyn ConvolutionFunctionSet,
        _work: Work<'_>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn apply_parts_parallel(
        &mut self,
        _parts: &[SampleBlock<'_>],
        _cf: &dyn ConvolutionFunctionSet,
        _work: Work<'_>,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn apply_data_and_psf_parts(
        &mut self,
        _parts: &[SampleBlock<'_>],
        _cf: &dyn ConvolutionFunctionSet,
        _acc: &mut GridAccumulator,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    #[allow(clippy::too_many_arguments)]
    pub fn predict_and_grid_residual(
        &mut self,
        _parts: &[SampleBlock<'_>],
        _cell_indices: &[&[u32]],
        _cf: &dyn ConvolutionFunctionSet,
        _model: &PreparedModelGrids,
        _acc: &mut GridAccumulator,
        _predicted_out: &DeviceNativeCells,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    #[allow(clippy::too_many_arguments)]
    pub fn linear_cube_residual(
        &mut self,
        _parts: &[SampleBlock<'_>],
        _linear_pairs: &[&[crate::LinearCubePair]],
        _cf: &dyn ConvolutionFunctionSet,
        _model: &PreparedModelGrids,
        _acc: &mut GridAccumulator,
        _parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }

    /// Unreachable: no backend exists on this host.
    ///
    /// # Errors
    ///
    /// None; no backend exists on this host.
    pub fn begin_direct_fill<'a>(
        &'a mut self,
        _cf: &dyn ConvolutionFunctionSet,
        _work: DirectFillWork<'a>,
        _max_samples: usize,
    ) -> Result<Option<DirectRingFiller<'a>>, OperatorError> {
        match self.never {}
    }
}

impl Drop for DirectRingFiller<'_> {
    fn drop(&mut self) {
        match self.never {}
    }
}

impl Drop for DirectSlice<'_> {
    fn drop(&mut self) {
        match self.never {}
    }
}

impl Drop for MetalBackend {
    fn drop(&mut self) {
        match self.never {}
    }
}

impl GridBackend for MetalBackend {
    fn apply(
        &mut self,
        _block: &SampleBlock<'_>,
        _cf: &dyn ConvolutionFunctionSet,
        _work: Work<'_>,
    ) -> Result<(), OperatorError> {
        match self.never {}
    }
}

/// Widefield Metal W-stacking executor stub on hosts without Metal.
pub struct MetalWStacker {
    never: Infallible,
}

impl MetalWStacker {
    /// Always [`DeviceFailure::Unavailable`] on this host.
    ///
    /// # Errors
    ///
    /// Always returns [`OperatorError::Device`] with [`DeviceFailure::Unavailable`].
    pub fn new(
        _plan: WStackPlan,
        _fft_threads: usize,
        _stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Unreachable: no Metal device exists on this host.
    #[must_use]
    pub fn uses_gpu_fft(&self) -> bool {
        match self.never {}
    }

    /// Unreachable: no Metal device exists on this host.
    ///
    /// # Errors
    ///
    /// None; unreachable.
    pub fn force_cpu_fft_fallback(&mut self) -> Result<(), OperatorError> {
        match self.never {}
    }
}

impl DeviceWStacker for MetalWStacker {
    fn grid_data_psf(
        &mut self,
        _store: &WStackSampleStore,
        _modes: ModeSet,
    ) -> Result<NormalImages, OperatorError> {
        match self.never {}
    }

    fn predict_shifted(
        &mut self,
        _store: &WStackSampleStore,
        _model: &ModelImages,
        _prescale: ModelPrescale<'_>,
    ) -> Result<Vec<Complex32>, OperatorError> {
        match self.never {}
    }

    fn predict_and_grid_residual(
        &mut self,
        _store: &WStackSampleStore,
        _model: &ModelImages,
        _prescale: ModelPrescale<'_>,
        _modes: ModeSet,
        _return_predictions: bool,
    ) -> Result<(NormalImages, Option<Vec<Complex32>>), OperatorError> {
        match self.never {}
    }

    fn device_bytes(&self) -> u64 {
        match self.never {}
    }
}
