// SPDX-License-Identifier: LGPL-3.0-or-later
//! The backend on hosts without Metal: it cannot be constructed.

use std::convert::Infallible;

use casa_imaging_operator::{
    AccumulatorLayout, ConvolutionFunctionSet, DeviceFailure, DeviceNativeCells, GridAccumulator,
    GridBackend, OperatorError, PreparedModelGrids, SampleBlock, Work,
};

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

/// Host parallel loop callback: invokes `body(index)` for each `0..count`.
pub type ParallelFor<'a> = &'a (dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync);

/// The Metal gridding backend; this host has no Metal, so
/// [`MetalBackend::new`] always fails with [`DeviceFailure::Unavailable`].
pub struct MetalBackend {
    never: Infallible,
}

impl MetalBackend {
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
