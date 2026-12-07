// SPDX-License-Identifier: LGPL-3.0-or-later
//! The backend contract: one dispatch over one sample block.

use std::any::Any;
use std::sync::OnceLock;

use num_complex::{Complex, Complex32};

use crate::accumulator::{
    AccumulatorLayout, GridAccumulator, GridPrecision, GridScalar, GridStorage, Mode,
};
use crate::convolution::ConvolutionFunctionSet;
use crate::error::OperatorError;
#[cfg(doc)]
use crate::native::NativeSource;
use crate::native::{NativeModel, NativeTarget, NativeTerm};
use crate::sample::SampleBlock;

/// Model grids ready for degridding: the forward FFT of the corrected,
/// polarization-expanded model, one full-grid block per
/// `(plane, grid pol, Taylor term)` in the operator's precision.
///
/// The grids are immutable. A device backend keeps its copy of them in the
/// grids themselves ([`PreparedModelGrids::device_copy`]), made once and
/// dropped with them.
pub struct PreparedModelGrids {
    layout: AccumulatorLayout,
    storage: GridStorage,
    device: OnceLock<Box<dyn Any + Send + Sync>>,
}

impl PreparedModelGrids {
    pub(crate) fn new(layout: AccumulatorLayout, storage: GridStorage) -> Self {
        debug_assert_eq!(storage.len(), layout.cells());
        debug_assert!(layout.is_full_grid());
        Self {
            layout,
            storage,
            device: OnceLock::new(),
        }
    }

    /// A device backend's copy of the grids, made by `copy` from the cells
    /// the first time any caller asks; later calls, from any thread, return
    /// the same copy. A failed copy is kept like a successful one, so a
    /// backend stores a `Result` when copying can fail.
    ///
    /// Panics when an earlier caller stored a copy of another type: one
    /// backend type serves a model.
    pub fn device_copy<C: Any + Send + Sync>(&self, copy: impl FnOnce(&GridStorage) -> C) -> &C {
        self.device
            .get_or_init(|| Box::new(copy(&self.storage)))
            .downcast_ref()
            .expect("one device backend type serves a model")
    }

    /// Layout of the grids (data terms only, full grid).
    #[must_use]
    pub const fn layout(&self) -> &AccumulatorLayout {
        &self.layout
    }

    /// Cell precision.
    #[must_use]
    pub const fn precision(&self) -> GridPrecision {
        self.storage.precision()
    }

    /// The cells.
    #[must_use]
    pub const fn storage(&self) -> &GridStorage {
        &self.storage
    }

    /// Cells of block `(plane_local, pol, term)` at precision `T`.
    #[must_use]
    pub fn block<T: GridScalar>(
        &self,
        plane_local: usize,
        pol: usize,
        term: usize,
    ) -> &[Complex<T>] {
        let offset = self.layout.block_offset(plane_local, pol, term);
        &T::cells(&self.storage)[offset..offset + self.layout.block_cells()]
    }

    /// Bytes the grids' cells hold in host memory; a device copy
    /// ([`Self::device_copy`]), once made, holds as many again in the
    /// device's.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.layout.bytes(self.storage.precision()) as u64
    }

    pub(crate) fn cells_mut<T: GridScalar>(&mut self) -> &mut [Complex<T>] {
        drop(self.device.take());
        T::cells_mut(&mut self.storage)
    }

    /// Every plane's grids, in plane order, each for
    /// [`MeasurementOperator::fill_model_plane`](crate::MeasurementOperator::fill_model_plane):
    /// the planes are disjoint, so they can be filled at once on several
    /// threads. Any device copy is dropped, since the cells change; a
    /// device backend copies the filled grids again when it first meets
    /// them.
    pub fn planes_mut(&mut self) -> Vec<ModelPlaneGrids<'_>> {
        let Self {
            layout,
            storage,
            device,
        } = self;
        drop(device.take());
        let layout: &AccumulatorLayout = layout;
        let per_plane = layout.pols() * layout.terms() * layout.block_cells();
        let first = layout.planes().start;
        let plane = |index: usize| first + index as u32;
        match storage {
            GridStorage::F32(cells) => cells
                .chunks_exact_mut(per_plane)
                .enumerate()
                .map(|(index, cells)| ModelPlaneGrids {
                    layout,
                    plane: plane(index),
                    cells: PlaneCells::F32(cells),
                })
                .collect(),
            GridStorage::F64(cells) => cells
                .chunks_exact_mut(per_plane)
                .enumerate()
                .map(|(index, cells)| ModelPlaneGrids {
                    layout,
                    plane: plane(index),
                    cells: PlaneCells::F64(cells),
                })
                .collect(),
            GridStorage::Device(cells) => cells
                .cells_mut()
                .chunks_exact_mut(per_plane)
                .enumerate()
                .map(|(index, cells)| ModelPlaneGrids {
                    layout,
                    plane: plane(index),
                    cells: PlaneCells::F32(cells),
                })
                .collect(),
        }
    }
}

/// One plane's model grids within [`PreparedModelGrids`]: every grid
/// polarization and Taylor term of grid plane [`Self::plane`], which
/// [`MeasurementOperator::fill_model_plane`](crate::MeasurementOperator::fill_model_plane)
/// fills from that plane's model images.
pub struct ModelPlaneGrids<'a> {
    pub(crate) layout: &'a AccumulatorLayout,
    plane: u32,
    pub(crate) cells: PlaneCells<'a>,
}

impl ModelPlaneGrids<'_> {
    /// The grid plane these grids hold.
    #[must_use]
    pub const fn plane(&self) -> u32 {
        self.plane
    }

    /// Fill a grid block from a persisted single-precision Fourier image.
    /// The cells are already transformed and corrected, with x varying fastest.
    ///
    /// # Errors
    /// The grid uses another precision, or the block does not match its layout.
    pub fn load_f32_block(
        &mut self,
        polarization: usize,
        term: usize,
        source: &[Complex<f32>],
    ) -> Result<(), OperatorError> {
        let count = self.layout.block_cells();
        if source.len() != count
            || polarization >= self.layout.pols()
            || term >= self.layout.terms()
        {
            return Err(OperatorError::ModelShape {
                reason: "persisted model grid block does not match the operator",
            });
        }
        let PlaneCells::F32(cells) = &mut self.cells else {
            return Err(OperatorError::ModelShape {
                reason: "persisted model grid requires single-precision cells",
            });
        };
        let offset = (polarization * self.layout.terms() + term) * count;
        cells[offset..offset + count].copy_from_slice(source);
        Ok(())
    }
}

impl std::fmt::Debug for ModelPlaneGrids<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ModelPlaneGrids")
            .field("plane", &self.plane)
            .finish_non_exhaustive()
    }
}

/// The cells of one plane's grids, `[pol][term][y][x]`, in the grids'
/// precision.
pub(crate) enum PlaneCells<'a> {
    F32(&'a mut [Complex<f32>]),
    F64(&'a mut [Complex<f64>]),
}

impl Clone for PreparedModelGrids {
    /// The clone holds no device copy.
    fn clone(&self) -> Self {
        Self::new(self.layout.clone(), self.storage.clone())
    }
}

impl PartialEq for PreparedModelGrids {
    fn eq(&self, other: &Self) -> bool {
        self.layout == other.layout && self.storage == other.storage
    }
}

impl std::fmt::Debug for PreparedModelGrids {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedModelGrids")
            .field("layout", &self.layout)
            .field("storage", &self.storage)
            .finish_non_exhaustive()
    }
}

/// What one dispatch does with a sample block.
pub enum Work<'a> {
    /// Accumulate the block into `acc` in `mode`.
    Grid {
        /// Data, PSF or weight terms.
        mode: Mode,
        /// Target accumulator; it must hold `mode`.
        acc: &'a mut GridAccumulator,
    },
    /// Predict raw visibilities (`npol` per placement, sample-major,
    /// phase-centre phasor applied) from `model`. Reads only the block's
    /// placements, so its values and weights may be empty.
    Predict {
        /// Prepared model grids covering every plane in the block.
        model: &'a PreparedModelGrids,
        /// `npol × placements` predicted visibilities.
        out: &'a mut [Complex32],
    },
    /// Predict, subtract from the block and grid the residual data terms in
    /// one dispatch; optionally hand back the raw residual samples. The
    /// read-back serves the T0 laws: the major-cycle pass passes `None`, and
    /// its visibility writer takes the native-channel predictions instead.
    ResidualGrid {
        /// Prepared model grids covering every plane in the block.
        model: &'a PreparedModelGrids,
        /// Target accumulator; it must hold the data terms.
        acc: &'a mut GridAccumulator,
        /// `npol × placements` raw residual visibilities, when wanted.
        residual_out: Option<&'a mut [Complex32]>,
    },
    /// Predict the block's placements from `grids`, phase-centre phasor
    /// applied, as [`Work::Predict`] does, and interpolate the predictions
    /// to native cells ([`NativeTerm`]): the model of each term's cell is
    /// written into `model`, or with `add` added to it, so that several
    /// image domains' predictions sum before the residual is formed
    /// (`SIMapperCollection::degrid`). Reads only the block's placements.
    ///
    /// A device backend may leave the work running when `apply` returns;
    /// later device work that reads `model` runs after it, and the host
    /// reads device cells only once the backend has completed it.
    PredictNative {
        /// Prepared model grids covering every plane in the block.
        grids: &'a PreparedModelGrids,
        /// One term per native cell to form.
        terms: &'a [NativeTerm],
        /// Where the model at native cells goes.
        model: NativeTarget<'a>,
        /// Add to the cells instead of writing them.
        add: bool,
    },
    /// Grid the residual at native channels into the data terms of `acc`:
    /// each placement's values (`W·V·e^{iφ}` interpolated between its native
    /// endpoints) less `scale · Σ factors · M[cells]` of its endpoints
    /// ([`SampleBlock::sources`], [`NativeSource`]) in `model`.
    NativeResidualGrid {
        /// The model at native cells, from [`Work::PredictNative`].
        model: NativeModel<'a>,
        /// Target accumulator; it must hold the data terms.
        acc: &'a mut GridAccumulator,
    },
}

/// A gridding backend: CPU or device. One implementation of the operator's
/// kernel contract, selected by the runtime.
pub trait GridBackend: Send {
    /// Apply `work` to one block with kernel set `cf`; the work is complete
    /// when this returns, except that a device backend may leave grid-only
    /// work running on device cells, which the host's next access to the
    /// cells waits for ([`DeviceCells::defer`](crate::DeviceCells::defer)).
    ///
    /// Every placement must lie on a plane the target holds and have its
    /// whole support inside the target's tile; the block's polarization
    /// count must equal the kernel set's visibility polarizations.
    fn apply(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError>;
}
