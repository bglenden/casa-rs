// SPDX-License-Identifier: LGPL-3.0-or-later
//! The model at native channels, as a backend forms it for a residual taken
//! at native channels ([`Work::PredictNative`](crate::Work::PredictNative),
//! [`Work::NativeResidualGrid`](crate::Work::NativeResidualGrid)).
//!
//! CASA predicts the model at its image frequencies, interpolates it to each
//! native channel (`FTMachine::interpolateFrequencyFromgrid`), subtracts it
//! there and interpolates the residual to its gridding frequencies
//! (`interpolateFrequencyTogrid`). Both interpolations are linear in the
//! values they interpolate, linear or cubic in frequency, so a
//! backend grids `W·e^{iφ}·interp(V) − W·e^{iφ}·interp(M)`: the observed
//! value the host places, less the model at the same native endpoints with
//! the same factors. The host computes each placement's observed value, its
//! native endpoints and the native terms of every row; the backend predicts,
//! interpolates the predictions to native cells and subtracts, without
//! handing the predictions back.

use std::any::Any;

use num_complex::Complex32;

/// No prediction or native cell: the term contributes zero.
pub const NO_CELL: u32 = u32::MAX;

/// The most points one spectral interpolation reads: the four of a cubic
/// polynomial (casacore `InterpolateArray1D::cubic`); a linear one reads
/// two and a nearest one one, the rest [`NO_CELL`] with factor zero.
pub const STENCIL: usize = 4;

/// The model at one native cell (`npol` values from `cell · npol`): the
/// predictions of a batch at the output-channel points it interpolates,
/// `Σ factors · P[points]` for each unflagged polarization and zero for a
/// flagged one. A missing prediction ([`NO_CELL`]) is zero.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct NativeTerm {
    /// Native cell of the model.
    pub cell: u32,
    /// Batch indices of the predictions the model interpolates.
    pub points: [u32; STENCIL],
    /// Interpolation factor of each point.
    pub factors: [f32; STENCIL],
    /// Bit `p`: polarization `p` is flagged and its model stays zero.
    pub flags: u32,
}

/// The native points of one placed sample: its value interpolates the
/// observed values at `cells` with `factors`, and the backend subtracts
/// `scale · Σ factors · M[cells]`, where `scale = W·e^{iφ}` is the factor the
/// placement's values already carry. Unused points are [`NO_CELL`] with
/// factor zero, so a sample at one native channel reads no neighbour, whose
/// value may be NaN.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct NativeSource {
    /// Native cells of the points.
    pub cells: [u32; STENCIL],
    /// Interpolation factor of each point.
    pub factors: [f32; STENCIL],
    /// The imaging weight times the phase-centre phasor, `W·e^{iφ}`.
    pub scale: Complex32,
}

enum NativeCellsBacking {
    Mapped {
        cells: std::ptr::NonNull<Complex32>,
        owner: Box<dyn Any + Send + Sync>,
    },
    Opaque {
        owner: Box<dyn Any + Send + Sync>,
    },
}

/// Model cells a device backend allocated in memory it addresses, for one
/// block's native cells.
///
/// Unified-memory backends construct host-mapped cells via [`Self::new`] for
/// zero-copy reads/writes once device work completes; non-mappable discrete
/// GPUs construct opaque VRAM handles via [`Self::new_opaque`] that cannot be
/// dereferenced directly by the host and must be transferred through
/// [`DeviceGridBackend::read_native_cells`](crate::DeviceGridBackend::read_native_cells)
/// or
/// [`DeviceGridBackend::copy_native_cells_to_host`](crate::DeviceGridBackend::copy_native_cells_to_host).
pub struct DeviceNativeCells {
    len: usize,
    backing: NativeCellsBacking,
}

// SAFETY: shared access only reads mapped cells through `host_cells` (excluding
// concurrent device writes), mutable access requires `&mut self` through
// `host_cells_mut` (excluding concurrent device reads or writes), and the owner
// is `Send + Sync`.
unsafe impl Send for DeviceNativeCells {}
// SAFETY: as for `Send`.
unsafe impl Sync for DeviceNativeCells {}

impl DeviceNativeCells {
    /// `len` host-mapped unified-memory cells at `cells`, kept alive by `owner`.
    ///
    /// # Safety
    ///
    /// `cells` must point to `len` aligned `Complex32` values that stay valid
    /// for as long as `owner` lives, and no device command may access them
    /// concurrently with host reads ([`Self::host_cells`]) or host-writable
    /// mutations ([`Self::host_cells_mut`]).
    #[must_use]
    pub unsafe fn new(
        cells: std::ptr::NonNull<Complex32>,
        len: usize,
        owner: Box<dyn Any + Send + Sync>,
    ) -> Self {
        Self {
            len,
            backing: NativeCellsBacking::Mapped { cells, owner },
        }
    }

    /// `len` non-mappable device-only cells kept alive by `owner`. The host
    /// cannot read or write these cells directly without an explicit backend
    /// device→host transfer.
    #[must_use]
    pub fn new_opaque(len: usize, owner: Box<dyn Any + Send + Sync>) -> Self {
        Self {
            len,
            backing: NativeCellsBacking::Opaque { owner },
        }
    }

    /// Whether these cells are host-mapped unified memory (`true`) or opaque
    /// non-mappable device VRAM (`false`).
    #[must_use]
    pub const fn is_mapped(&self) -> bool {
        matches!(self.backing, NativeCellsBacking::Mapped { .. })
    }

    /// Number of cells.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no cells.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The allocation that keeps the cells alive.
    #[must_use]
    pub fn owner(&self) -> &(dyn Any + Send + Sync) {
        match &self.backing {
            NativeCellsBacking::Mapped { owner, .. } | NativeCellsBacking::Opaque { owner } => {
                owner.as_ref()
            }
        }
    }

    /// The cells as a host slice when backed by host-mapped memory, or `None`
    /// for opaque non-mappable device VRAM.
    ///
    /// # Safety
    ///
    /// Every device command that writes the cells must have completed, and
    /// none may be issued while the slice lives.
    #[must_use]
    pub unsafe fn mapped_cells(&self) -> Option<&[Complex32]> {
        match &self.backing {
            NativeCellsBacking::Mapped { cells, .. } => {
                // SAFETY: `new`'s contract and the caller's.
                Some(unsafe { std::slice::from_raw_parts(cells.as_ptr(), self.len) })
            }
            NativeCellsBacking::Opaque { .. } => None,
        }
    }

    /// The cells as a mutable host slice when backed by host-mapped memory, or
    /// `None` for opaque non-mappable device VRAM.
    ///
    /// # Safety
    ///
    /// The backing allocation must be host-writable, every device command that
    /// reads or writes the cells must have completed, and none may be issued
    /// while the slice lives.
    #[must_use]
    pub unsafe fn mapped_cells_mut(&mut self) -> Option<&mut [Complex32]> {
        match &mut self.backing {
            NativeCellsBacking::Mapped { cells, .. } => {
                // SAFETY: `new`'s contract, exclusive `&mut self`, and the caller's.
                Some(unsafe { std::slice::from_raw_parts_mut(cells.as_ptr(), self.len) })
            }
            NativeCellsBacking::Opaque { .. } => None,
        }
    }

    /// The cells, as the host reads them.
    ///
    /// # Panics
    ///
    /// Panics if these cells are opaque non-mappable device VRAM
    /// ([`Self::new_opaque`]).
    ///
    /// # Safety
    ///
    /// Every device command that writes the cells must have completed, and
    /// none may be issued while the slice lives.
    #[must_use]
    pub unsafe fn host_cells(&self) -> &[Complex32] {
        // SAFETY: caller upholds `mapped_cells` preconditions.
        unsafe { self.mapped_cells() }
            .expect("opaque discrete-GPU native cells cannot be dereferenced directly on the host")
    }

    /// The cells, as the host mutates them in place.
    ///
    /// # Panics
    ///
    /// Panics if these cells are opaque non-mappable device VRAM
    /// ([`Self::new_opaque`]).
    ///
    /// # Safety
    ///
    /// The backing allocation must be host-writable (for example, Metal
    /// `StorageModeShared`), every device command that reads or writes the
    /// cells must have completed, and none may be issued while the slice lives.
    #[must_use]
    pub unsafe fn host_cells_mut(&mut self) -> &mut [Complex32] {
        // SAFETY: caller upholds `mapped_cells_mut` preconditions.
        unsafe { self.mapped_cells_mut() }
            .expect("opaque discrete-GPU native cells cannot be mutated directly on the host")
    }
}

impl std::fmt::Debug for DeviceNativeCells {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeviceNativeCells")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

/// Where [`Work::PredictNative`](crate::Work::PredictNative) writes the
/// model at native cells.
pub enum NativeTarget<'a> {
    /// Host cells, `npol` per native cell, native cell `first` first; the
    /// terms address cells within them.
    Host {
        /// The cells.
        cells: &'a mut [Complex32],
        /// The native cell at index 0.
        first: u32,
    },
    /// Cells of the backend's device ([`DeviceNativeCells`]).
    Device(&'a DeviceNativeCells),
}

/// Where [`Work::NativeResidualGrid`](crate::Work::NativeResidualGrid)
/// reads the model at native cells.
#[derive(Clone, Copy)]
pub enum NativeModel<'a> {
    /// Host cells, `npol` per native cell, native cell `first` first.
    Host {
        /// The cells.
        cells: &'a [Complex32],
        /// The native cell at index 0.
        first: u32,
    },
    /// Cells of the backend's device ([`DeviceNativeCells`]).
    Device(&'a DeviceNativeCells),
}

/// Write (or with `add`, add) each term's model into `cells`, whose index 0
/// is native cell `first`, from `predicted` (`npol` per batch placement).
pub(crate) fn interpolate_terms(
    predicted: &[Complex32],
    npol: usize,
    terms: &[NativeTerm],
    cells: &mut [Complex32],
    first: u32,
    add: bool,
) {
    let at = |index: u32, pol: usize| {
        if index == NO_CELL {
            Complex32::default()
        } else {
            predicted[index as usize * npol + pol]
        }
    };
    for term in terms {
        let base = (term.cell - first) as usize * npol;
        for pol in 0..npol {
            let model = if (term.flags >> pol) & 1 == 1 {
                Complex32::default()
            } else {
                term.points
                    .iter()
                    .zip(term.factors)
                    .filter(|(point, _)| **point != NO_CELL)
                    .fold(Complex32::default(), |model, (point, factor)| {
                        model + at(*point, pol) * factor
                    })
            };
            if add {
                cells[base + pol] += model;
            } else {
                cells[base + pol] = model;
            }
        }
    }
}

/// `values` (`W·V·e^{iφ}` per polarization) less `source`'s share of the
/// model in `cells` (index 0 is native cell `first`), into `out`.
pub(crate) fn residual_values(
    values: &[Complex32],
    source: &NativeSource,
    cells: &[Complex32],
    first: u32,
    out: &mut [Complex32],
) {
    let npol = values.len();
    for (pol, (out, value)) in out.iter_mut().zip(values).enumerate() {
        let mut model = Complex32::default();
        for (cell, factor) in source.cells.iter().zip(source.factors) {
            if *cell != NO_CELL {
                model += cells[(cell - first) as usize * npol + pol] * factor;
            }
        }
        *out = value - source.scale * model;
    }
}
