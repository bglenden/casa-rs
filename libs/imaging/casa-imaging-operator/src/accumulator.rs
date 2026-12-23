// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-worker grid storage shared by the CPU and device backends.

use std::ops::Range;

use casa_fft::FftScalar;
use num_complex::{Complex, Complex32, Complex64};
use num_traits::Float;

use crate::error::OperatorError;
use crate::geometry::GridGeometry;
use crate::runner::{SerialRunner, TaskRunner};

/// Arithmetic precision of a grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GridPrecision {
    /// Interleaved `f32` complex cells with compensated accumulation.
    F32,
    /// Interleaved `f64` complex cells (default; taps and values stay `f32`).
    F64,
}

/// What a gridding pass accumulates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Weighted visibilities: the dirty or residual image terms.
    Data,
    /// Weights with unit visibility: the point-spread-function terms.
    Psf,
    /// Weights with the `FT[PB²]` taps at the uv origin: the sensitivity image.
    Weight,
}

/// The modes one accumulator holds; each present mode owns its own terms
/// and `sumwt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ModeSet {
    /// Hold the data terms.
    pub data: bool,
    /// Hold the PSF terms.
    pub psf: bool,
    /// Hold the weight image.
    pub weight: bool,
}

impl ModeSet {
    /// Data terms only.
    pub const DATA: Self = Self {
        data: true,
        psf: false,
        weight: false,
    };
    /// PSF terms only.
    pub const PSF: Self = Self {
        data: false,
        psf: true,
        weight: false,
    };
    /// Data and PSF terms.
    pub const DATA_PSF: Self = Self {
        data: true,
        psf: true,
        weight: false,
    };
    /// Every mode.
    pub const ALL: Self = Self {
        data: true,
        psf: true,
        weight: true,
    };

    /// Whether `mode` is held.
    #[must_use]
    pub const fn contains(self, mode: Mode) -> bool {
        match mode {
            Mode::Data => self.data,
            Mode::Psf => self.psf,
            Mode::Weight => self.weight,
        }
    }
}

/// Half-open range of grid planes `[start, end)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PlaneRange {
    /// First plane.
    pub start: u32,
    /// One past the last plane.
    pub end: u32,
}

impl PlaneRange {
    /// `[start, end)`.
    #[must_use]
    pub const fn new(start: u32, end: u32) -> Self {
        assert!(start <= end, "plane range runs backwards");
        Self { start, end }
    }

    /// The single plane `plane`.
    #[must_use]
    pub const fn single(plane: u32) -> Self {
        Self {
            start: plane,
            end: plane + 1,
        }
    }

    /// Number of planes.
    #[must_use]
    pub const fn len(self) -> usize {
        (self.end - self.start) as usize
    }

    /// Whether the range is empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.start == self.end
    }

    /// Whether `plane` lies in the range.
    #[must_use]
    pub const fn contains(self, plane: u32) -> bool {
        plane >= self.start && plane < self.end
    }

    /// Local index of `plane` inside the range.
    #[must_use]
    pub const fn local(self, plane: u32) -> usize {
        assert!(self.contains(plane), "plane outside the accumulator range");
        (plane - self.start) as usize
    }
}

/// A rectangular window of the padded grid an accumulator covers, in grid
/// cells. A tile is the region a worker owns plus the kernel halo; every
/// sample routed to it must have its whole support inside.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Tile {
    /// First cell `[x, y]`.
    pub origin: [usize; 2],
    /// Extent `[nx, ny]`.
    pub shape: [usize; 2],
}

impl Tile {
    /// The whole padded grid.
    #[must_use]
    pub const fn full(grid_shape: [usize; 2]) -> Self {
        Self {
            origin: [0, 0],
            shape: grid_shape,
        }
    }

    /// The whole Hermitian half-plane window `[cx - halo_x, nx] × [0, ny]`
    /// of a grid with even `grid_shape`, including left halo and Nyquist
    /// wrap column/row at `x = nx` and `y = ny`.
    #[must_use]
    pub const fn half_plane(grid_shape: [usize; 2], halo_x: usize) -> Self {
        Self::half_plane_rows(grid_shape, halo_x, 0, grid_shape[1] + 1)
    }

    /// Horizontal strip `[first_row, end_row)` across the Hermitian
    /// half-plane window of `grid_shape` with `halo_x` columns left of `nx / 2`.
    #[must_use]
    pub const fn half_plane_rows(
        grid_shape: [usize; 2],
        halo_x: usize,
        first_row: usize,
        end_row: usize,
    ) -> Self {
        let [nx, ny] = grid_shape;
        let cx = nx / 2;
        assert!(
            nx.is_multiple_of(2) && ny.is_multiple_of(2),
            "grid extents must be even"
        );
        assert!(halo_x <= cx, "half-plane halo exceeds half grid");
        assert!(
            first_row < end_row && end_row <= ny + 1,
            "half-plane tile rows out of range"
        );
        let x0 = cx - halo_x;
        Self {
            origin: [x0, first_row],
            shape: [nx - x0 + 1, end_row - first_row],
        }
    }

    /// Cells in the tile.
    #[must_use]
    pub const fn cells(self) -> usize {
        self.shape[0] * self.shape[1]
    }

    /// Whether `other` lies inside this tile.
    #[must_use]
    pub const fn contains(self, other: Tile) -> bool {
        other.origin[0] >= self.origin[0]
            && other.origin[1] >= self.origin[1]
            && other.origin[0] + other.shape[0] <= self.origin[0] + self.shape[0]
            && other.origin[1] + other.shape[1] <= self.origin[1] + self.shape[1]
    }
}

/// Scalar type of a grid: `f32` or `f64`.
pub trait GridScalar:
    Float + FftScalar + Default + std::fmt::Debug + Send + Sync + 'static
{
    /// The precision this scalar realises.
    const PRECISION: GridPrecision;
    /// Widen or keep an `f32`.
    fn from_f32(value: f32) -> Self;
    /// Narrow or keep an `f64`.
    fn from_f64(value: f64) -> Self;
    /// Widen or keep to `f64`.
    fn into_f64(self) -> f64;
    /// Narrow or keep to `f32`.
    fn into_f32(self) -> f32;
    /// The cells of a storage of this precision.
    ///
    /// Panics when the storage holds the other precision; callers dispatch
    /// on [`GridStorage::precision`] first.
    fn cells(storage: &GridStorage) -> &[Complex<Self>];
    /// Mutable cells of a storage of this precision.
    fn cells_mut(storage: &mut GridStorage) -> &mut [Complex<Self>];
}

impl GridScalar for f32 {
    const PRECISION: GridPrecision = GridPrecision::F32;
    fn from_f32(value: f32) -> Self {
        value
    }
    fn from_f64(value: f64) -> Self {
        value as f32
    }
    fn into_f64(self) -> f64 {
        f64::from(self)
    }
    fn into_f32(self) -> f32 {
        self
    }
    fn cells(storage: &GridStorage) -> &[Complex<Self>] {
        match storage {
            GridStorage::F32(cells) => cells,
            GridStorage::Device(cells) => cells.cells(),
            GridStorage::F64(_) => panic!("f32 kernel on an f64 grid"),
        }
    }
    fn cells_mut(storage: &mut GridStorage) -> &mut [Complex<Self>] {
        match storage {
            GridStorage::F32(cells) => cells,
            GridStorage::Device(cells) => cells.cells_mut(),
            GridStorage::F64(_) => panic!("f32 kernel on an f64 grid"),
        }
    }
}

impl GridScalar for f64 {
    const PRECISION: GridPrecision = GridPrecision::F64;
    fn from_f32(value: f32) -> Self {
        f64::from(value)
    }
    fn from_f64(value: f64) -> Self {
        value
    }
    fn into_f64(self) -> f64 {
        self
    }
    fn into_f32(self) -> f32 {
        self as f32
    }
    fn cells(storage: &GridStorage) -> &[Complex<Self>] {
        match storage {
            GridStorage::F64(cells) => cells,
            GridStorage::F32(_) | GridStorage::Device(_) => panic!("f64 kernel on an f32 grid"),
        }
    }
    fn cells_mut(storage: &mut GridStorage) -> &mut [Complex<Self>] {
        match storage {
            GridStorage::F64(cells) => cells,
            GridStorage::F32(_) | GridStorage::Device(_) => panic!("f64 kernel on an f32 grid"),
        }
    }
}

/// Interleaved complex cells in one of the two precisions.
#[derive(Debug)]
pub enum GridStorage {
    /// `f32` cells.
    F32(Vec<Complex32>),
    /// `f64` cells.
    F64(Vec<Complex64>),
    /// `f32` cells in memory a device backend allocated and addresses
    /// directly; the host reads them like [`GridStorage::F32`].
    Device(DeviceCells),
}

impl Clone for GridStorage {
    /// A device storage clones into host cells.
    fn clone(&self) -> Self {
        match self {
            Self::F32(cells) => Self::F32(cells.clone()),
            Self::F64(cells) => Self::F64(cells.clone()),
            Self::Device(cells) => Self::F32(cells.cells().to_vec()),
        }
    }
}

impl PartialEq for GridStorage {
    /// Equal precision and equal cells, wherever they live.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::F64(mine), Self::F64(theirs)) => mine == theirs,
            (Self::F64(_), _) | (_, Self::F64(_)) => false,
            _ => f32::cells(self) == f32::cells(other),
        }
    }
}

/// Non-mappable discrete-GPU grid buffer backing [`DeviceCells::new_staged`].
///
/// The host cannot dereference discrete VRAM directly; [`DeviceCells::cells`]
/// runs [`Self::download_to_host`] into a host mirror once deferred GPU work
/// completes, and [`DeviceCells::clear`] invokes [`Self::clear_device`].
///
/// Justified by imaging code rule 7 in `docs/architecture.md`: separates
/// non-mappable discrete GPU memory (CUDA/Vulkan/mock) behind the
/// `casa-imaging-operator` seam alongside unified-memory [`DeviceCells::new`].
pub trait StagedDeviceCells: std::any::Any + Send + Sync {
    /// Downcast handle for the owning backend ([`DeviceCells::owner`]).
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync);
    /// Transfer `dst.len()` complex cells from device VRAM into host `dst`
    /// after deferred GPU work has completed.
    fn download_to_host(&self, dst: &mut [Complex32]);
    /// Zero the device VRAM allocation (and any trailing accumulation scratch).
    fn clear_device(&self);
}

enum DeviceCellsBacking {
    /// Coherent unified / host-mapped memory (zero-copy direct pointer, e.g.
    /// Apple Silicon Metal `StorageModeShared`).
    Mapped {
        cells: std::ptr::NonNull<Complex32>,
        clear_len: usize,
        owner: Box<dyn std::any::Any + Send + Sync>,
    },
    /// Non-mappable discrete device VRAM requiring explicit device→host DMA
    /// staging into `host_mirror` on host reads.
    Staged {
        staged: Box<dyn StagedDeviceCells>,
        host_mirror: std::cell::UnsafeCell<Vec<Complex32>>,
        mirror_valid: std::sync::atomic::AtomicBool,
    },
}

/// `f32` cells in memory a device allocator owns: either host-mapped unified
/// memory ([`Self::new`], zero-copy on Apple Silicon) or non-mappable discrete
/// device VRAM ([`Self::new_staged`], staged into a host mirror on read).
///
/// A device backend dispatches against these cells only while it holds the
/// accumulator in [`GridBackend::apply`](crate::GridBackend::apply). Work it
/// leaves running when `apply` returns it records with
/// [`DeviceCells::defer`], and the host's next read or write of the cells
/// waits for that work first, so the host never sees cells the device is
/// still writing. The owner keeps the memory alive and is dropped with the
/// cells; a backend reads it back with [`DeviceCells::owner`].
pub struct DeviceCells {
    len: usize,
    backing: DeviceCellsBacking,
    /// Waits for device work that may still write the cells (and serializes
    /// lazy device→host mirror downloads for staged discrete buffers).
    pending: std::sync::Mutex<Option<DeferredWork>>,
}

/// Blocks until device work that writes a [`DeviceCells`] is done.
pub type DeferredWork = Box<dyn FnOnce() + Send>;

// SAFETY: `Mapped` cells are plain `f32` pairs reached only after deferred
// device work completes; `Staged` populates `host_mirror` exclusively under
// `pending` mutex before exposing shared slices, and invalidates it only when
// the backend holds exclusive access (`&mut` or `defer` contract).
unsafe impl Send for DeviceCells {}
// SAFETY: as for `Send`: concurrent shared readers serialize through `pending`
// until `settle()` completes (and `mirror_valid` is true for `Staged`).
unsafe impl Sync for DeviceCells {}

impl DeviceCells {
    /// Host-mapped unified-memory cells at `cells`, kept alive by `owner`.
    ///
    /// # Safety
    ///
    /// `cells` must point to `clear_len >= len` initialised, aligned
    /// `Complex32` values. The first `len` are exposed to the host; a reset
    /// also zeros any trailing device accumulation scratch. All values must
    /// stay valid for as long as `owner` lives, and nothing may read or
    /// write them except through the returned value: a device may write
    /// them only while its backend holds `&mut` access to this value, or
    /// afterwards while the work it recorded with [`Self::defer`] runs.
    #[must_use]
    pub unsafe fn new(
        cells: std::ptr::NonNull<Complex32>,
        len: usize,
        clear_len: usize,
        owner: Box<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        assert!(clear_len >= len, "clear span includes exposed device cells");
        Self {
            len,
            backing: DeviceCellsBacking::Mapped {
                cells,
                clear_len,
                owner,
            },
            pending: std::sync::Mutex::new(None),
        }
    }

    /// Non-mappable discrete-GPU cells backed by `staged` VRAM storage; host
    /// reads invoke [`StagedDeviceCells::download_to_host`] lazily after any
    /// deferred GPU work finishes.
    #[must_use]
    pub fn new_staged(len: usize, staged: Box<dyn StagedDeviceCells>) -> Self {
        Self {
            len,
            backing: DeviceCellsBacking::Staged {
                staged,
                host_mirror: std::cell::UnsafeCell::new(Vec::new()),
                mirror_valid: std::sync::atomic::AtomicBool::new(false),
            },
            pending: std::sync::Mutex::new(None),
        }
    }

    /// Whether these cells are directly host-mapped (`true` for unified memory,
    /// `false` for non-mappable staged discrete VRAM).
    #[must_use]
    pub const fn is_mapped(&self) -> bool {
        matches!(self.backing, DeviceCellsBacking::Mapped { .. })
    }

    /// Record device work that may still write the cells: `wait` blocks
    /// until it is done, and the host's next read or write of the cells, on
    /// any thread, waits for it first. It replaces any wait recorded before.
    /// A wait that panics leaves the cells unreachable: every later access
    /// panics.
    ///
    /// Recording a wait is unsafe, so code that can only read the cells
    /// cannot replace a backend's wait with one that returns early:
    ///
    /// ```compile_fail,E0133
    /// fn replace(cells: &casa_imaging_operator::DeviceCells) {
    ///     cells.defer(Box::new(|| {}));
    /// }
    /// ```
    ///
    /// # Safety
    ///
    /// When `wait` returns, every device write to the cells issued so far
    /// must be complete, including the writes an earlier wait covered (a
    /// device queue that completes the commands writing one buffer in
    /// commit order gives this by waiting for the last of them). The device
    /// may write the cells afterwards only in work a later call records.
    pub unsafe fn defer(&self, wait: DeferredWork) {
        let mut pending = self.pending();
        if let DeviceCellsBacking::Staged { mirror_valid, .. } = &self.backing {
            mirror_valid.store(false, std::sync::atomic::Ordering::Release);
        }
        *pending = Some(wait);
    }

    /// Mark any cached host mirror of staged discrete VRAM stale after
    /// synchronous device writes that did not record a deferred wait.
    pub fn invalidate_host_mirror(&mut self) {
        if let DeviceCellsBacking::Staged { mirror_valid, .. } = &self.backing {
            mirror_valid.store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// Wait for any deferred device work and, for staged discrete VRAM,
    /// download into the host mirror if stale. The lock is held through both,
    /// so concurrent readers wait until the mirror is ready.
    fn settle(&self) {
        let mut pending = self.pending();
        if let Some(wait) = pending.take() {
            wait();
        }
        if let DeviceCellsBacking::Staged {
            staged,
            host_mirror,
            mirror_valid,
        } = &self.backing
            && !mirror_valid.load(std::sync::atomic::Ordering::Acquire)
        {
            // SAFETY: `pending` mutex serializes mirror initialization, and no
            // host slice can exist before `mirror_valid` becomes `true` (or
            // while a backend invalidates it under exclusive access).
            let mirror = unsafe { &mut *host_mirror.get() };
            mirror.resize(self.len, Complex32::default());
            staged.download_to_host(&mut mirror[..self.len]);
            mirror_valid.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// The pending wait. A wait that panicked may have returned before the
    /// device finished, so its lock stays poisoned and this panics.
    fn pending(&self) -> std::sync::MutexGuard<'_, Option<DeferredWork>> {
        self.pending
            .lock()
            .expect("a wait for device work on these cells panicked")
    }

    /// The cells, once any deferred device work is done.
    #[must_use]
    pub fn cells(&self) -> &[Complex32] {
        self.settle();
        match &self.backing {
            DeviceCellsBacking::Mapped { cells, .. } => {
                // SAFETY: `new`'s contract; the device's work is done.
                unsafe { std::slice::from_raw_parts(cells.as_ptr(), self.len) }
            }
            DeviceCellsBacking::Staged { host_mirror, .. } => {
                // SAFETY: `settle()` populated `host_mirror` to `self.len` and
                // set `mirror_valid = true`; no writer can mutate it while
                // `&self` lives.
                unsafe { &(&*host_mirror.get())[..self.len] }
            }
        }
    }

    /// The cells, mutably, once any deferred device work is done.
    pub fn cells_mut(&mut self) -> &mut [Complex32] {
        self.settle();
        match &mut self.backing {
            DeviceCellsBacking::Mapped { cells, .. } => {
                // SAFETY: `new`'s contract; `&mut self` is the only access and
                // the device's work is done.
                unsafe { std::slice::from_raw_parts_mut(cells.as_ptr(), self.len) }
            }
            DeviceCellsBacking::Staged { host_mirror, .. } => {
                &mut host_mirror.get_mut()[..self.len]
            }
        }
    }

    fn clear(&mut self) {
        let mut pending = self.pending();
        if let Some(wait) = pending.take() {
            wait();
        }
        drop(pending);
        match &mut self.backing {
            DeviceCellsBacking::Mapped {
                cells, clear_len, ..
            } => {
                // SAFETY: the constructor guarantees this full initialized span;
                // exclusive access and settlement exclude host/device access.
                unsafe { cells.as_ptr().write_bytes(0, *clear_len) };
            }
            DeviceCellsBacking::Staged {
                staged,
                host_mirror,
                mirror_valid,
            } => {
                staged.clear_device();
                host_mirror.get_mut().clear();
                mirror_valid.store(false, std::sync::atomic::Ordering::Release);
            }
        }
    }

    /// The allocation that keeps the cells alive.
    #[must_use]
    pub fn owner(&self) -> &(dyn std::any::Any + Send + Sync) {
        match &self.backing {
            DeviceCellsBacking::Mapped { owner, .. } => owner.as_ref(),
            DeviceCellsBacking::Staged { staged, .. } => staged.as_any(),
        }
    }
}

impl std::fmt::Debug for DeviceCells {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeviceCells")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl GridStorage {
    /// `len` zero cells of `precision`.
    #[must_use]
    pub fn zeros(precision: GridPrecision, len: usize) -> Self {
        match precision {
            GridPrecision::F32 => Self::F32(vec![Complex32::default(); len]),
            GridPrecision::F64 => Self::F64(vec![Complex64::default(); len]),
        }
    }

    /// Precision of the cells.
    #[must_use]
    pub const fn precision(&self) -> GridPrecision {
        match self {
            Self::F32(_) | Self::Device(_) => GridPrecision::F32,
            Self::F64(_) => GridPrecision::F64,
        }
    }

    /// Number of cells.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::F32(cells) => cells.len(),
            Self::F64(cells) => cells.len(),
            Self::Device(cells) => cells.len,
        }
    }

    /// The device cells, when the storage lives on a device.
    #[must_use]
    pub fn device(&self) -> Option<&DeviceCells> {
        match self {
            Self::Device(cells) => Some(cells),
            Self::F32(_) | Self::F64(_) => None,
        }
    }

    /// Whether there are no cells.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Set every cell to zero.
    pub fn fill_zero(&mut self) {
        match self {
            Self::F32(cells) => cells.fill(Complex32::default()),
            Self::F64(cells) => cells.fill(Complex64::default()),
            Self::Device(cells) => cells.clear(),
        }
    }
}

/// Whether an accumulator covers the full uv grid or the non-negative half-plane
/// plus left conjugation halo for Hermitian-symmetric gridding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum GridDomain {
    /// Whole `[0, nx) × [0, ny)` padded grid.
    #[default]
    Full,
    /// Non-negative half-plane `[nx / 2 - halo_x, nx] × [0, ny]` storing
    /// reflected samples directly and Nyquist aliases at `x = nx` and `y = ny`.
    HalfPlane {
        /// Kernel half-support halo kept to the left of `x = nx / 2`.
        halo_x: usize,
    },
}

/// Shape of an accumulator: which planes, polarizations, terms and window
/// it holds, over which geometry.
///
/// Cells are laid out `[plane][pol][term][y][x]`, x fastest, with the terms
/// of each held mode concatenated in the order data, PSF, weight. The same
/// layout is the device buffer, so a device copy is one memcpy.
#[derive(Clone, Debug, PartialEq)]
pub struct AccumulatorLayout {
    geometry: GridGeometry,
    planes: PlaneRange,
    pols: usize,
    data_terms: usize,
    psf_terms: usize,
    weight_terms: usize,
    tile: Tile,
    domain: GridDomain,
}

impl AccumulatorLayout {
    /// Layout holding `modes` over `planes` × `pols` grid polarizations.
    ///
    /// `data_terms` is the number of Taylor terms (1 for other bases) and
    /// `psf_terms` is `2·data_terms − 1`. The weight image has the PSF's
    /// terms: CASA's multi-term weight images are the PSF moments' Taylor
    /// sums of the weight kernel (`MultiTermFTNew`, `.weight.tt0`…).
    #[must_use]
    pub fn new(
        geometry: GridGeometry,
        planes: PlaneRange,
        pols: usize,
        modes: ModeSet,
        data_terms: usize,
        psf_terms: usize,
        tile: Option<Tile>,
    ) -> Self {
        assert!(pols > 0, "an accumulator needs at least one polarization");
        assert!(data_terms > 0 && psf_terms > 0, "term counts are positive");
        let full = Tile::full(geometry.grid_shape());
        let tile = tile.unwrap_or(full);
        assert!(full.contains(tile), "tile lies outside the padded grid");
        assert!(tile.cells() > 0, "tile is empty");
        Self {
            geometry,
            planes,
            pols,
            data_terms: if modes.data { data_terms } else { 0 },
            psf_terms: if modes.psf { psf_terms } else { 0 },
            weight_terms: if modes.weight { psf_terms } else { 0 },
            tile,
            domain: GridDomain::Full,
        }
    }

    /// Layout holding `modes` on the Hermitian half-plane domain covering
    /// `halo_x` columns left of `nx / 2` and Nyquist wrap row/column, or
    /// `tile` within that half-plane window.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new_half_plane(
        geometry: GridGeometry,
        planes: PlaneRange,
        pols: usize,
        modes: ModeSet,
        data_terms: usize,
        psf_terms: usize,
        halo_x: usize,
        tile: Option<Tile>,
    ) -> Self {
        assert!(pols > 0, "an accumulator needs at least one polarization");
        assert!(data_terms > 0 && psf_terms > 0, "term counts are positive");
        let full = Tile::half_plane(geometry.grid_shape(), halo_x);
        let tile = tile.unwrap_or(full);
        assert!(
            full.contains(tile),
            "tile lies outside the half-plane domain"
        );
        assert!(tile.cells() > 0, "tile is empty");
        Self {
            geometry,
            planes,
            pols,
            data_terms: if modes.data { data_terms } else { 0 },
            psf_terms: if modes.psf { psf_terms } else { 0 },
            weight_terms: if modes.weight { psf_terms } else { 0 },
            tile,
            domain: GridDomain::HalfPlane { halo_x },
        }
    }

    /// The grid geometry.
    #[must_use]
    pub const fn geometry(&self) -> &GridGeometry {
        &self.geometry
    }

    /// Planes held.
    #[must_use]
    pub const fn planes(&self) -> PlaneRange {
        self.planes
    }

    /// Grid polarizations per plane.
    #[must_use]
    pub const fn pols(&self) -> usize {
        self.pols
    }

    /// Window covered.
    #[must_use]
    pub const fn tile(&self) -> Tile {
        self.tile
    }

    /// Domain covered (full grid or Hermitian half-plane).
    #[must_use]
    pub const fn domain(&self) -> GridDomain {
        self.domain
    }

    /// Whether this layout stores only the Hermitian half-plane.
    #[must_use]
    pub const fn is_half_plane(&self) -> bool {
        matches!(self.domain, GridDomain::HalfPlane { .. })
    }

    /// Whether the window is the whole domain (full grid or whole half-plane).
    #[must_use]
    pub fn is_full_grid(&self) -> bool {
        match self.domain {
            GridDomain::Full => self.tile == Tile::full(self.geometry.grid_shape()),
            GridDomain::HalfPlane { halo_x } => {
                self.tile == Tile::half_plane(self.geometry.grid_shape(), halo_x)
            }
        }
    }

    /// Terms per (plane, polarization) over every held mode.
    #[must_use]
    pub const fn terms(&self) -> usize {
        self.data_terms + self.psf_terms + self.weight_terms
    }

    /// Term indices of `mode`, or `None` when the layout does not hold it.
    #[must_use]
    pub fn term_range(&self, mode: Mode) -> Option<Range<usize>> {
        let (start, count) = match mode {
            Mode::Data => (0, self.data_terms),
            Mode::Psf => (self.data_terms, self.psf_terms),
            Mode::Weight => (self.data_terms + self.psf_terms, self.weight_terms),
        };
        (count > 0).then_some(start..start + count)
    }

    /// Cells per `[y][x]` block.
    #[must_use]
    pub const fn block_cells(&self) -> usize {
        self.tile.cells()
    }

    /// Number of `[y][x]` blocks.
    #[must_use]
    pub const fn blocks(&self) -> usize {
        self.planes.len() * self.pols * self.terms()
    }

    /// Total cells.
    #[must_use]
    pub const fn cells(&self) -> usize {
        self.blocks() * self.block_cells()
    }

    /// Bytes of cell storage at `precision`.
    #[must_use]
    pub const fn bytes(&self, precision: GridPrecision) -> usize {
        let cell = match precision {
            GridPrecision::F32 => 8,
            GridPrecision::F64 => 16,
        };
        self.cells() * cell
    }

    /// Index of block `(plane_local, pol, term)`.
    #[must_use]
    pub const fn block_index(&self, plane_local: usize, pol: usize, term: usize) -> usize {
        (plane_local * self.pols + pol) * self.terms() + term
    }

    /// First cell of block `(plane_local, pol, term)`.
    #[must_use]
    pub const fn block_offset(&self, plane_local: usize, pol: usize, term: usize) -> usize {
        self.block_index(plane_local, pol, term) * self.block_cells()
    }
}

/// Per-worker grid: the cells of an [`AccumulatorLayout`] plus `sumwt`
/// (one `f64` per block) accumulated in the kernel, unless the accumulator
/// was made [`Self::without_weight_sums`].
#[derive(Clone, Debug, PartialEq)]
pub struct GridAccumulator {
    layout: AccumulatorLayout,
    storage: GridStorage,
    sumwt: Vec<f64>,
    sums_weights: bool,
    // Lazily allocated only by CPU f32 gridding or a host merge (#991).
    correction: Vec<Complex32>,
}

pub(crate) struct CpuGridParts<'a, T> {
    pub layout: &'a AccumulatorLayout,
    pub cells: &'a mut [Complex<T>],
    pub correction: &'a mut [Complex32],
    pub sumwt: Option<&'a mut [f64]>,
}

impl GridAccumulator {
    /// Zeroed accumulator for `layout` at `precision`.
    #[must_use]
    pub fn new(layout: AccumulatorLayout, precision: GridPrecision) -> Self {
        let storage = GridStorage::zeros(precision, layout.cells());
        Self::with_storage(layout, storage)
    }

    /// Accumulator for `layout` over `storage`, which a device backend
    /// allocates in memory it addresses; the cells must be zero.
    ///
    /// Panics when `storage` does not hold exactly `layout.cells()` cells.
    #[must_use]
    pub fn with_storage(layout: AccumulatorLayout, storage: GridStorage) -> Self {
        assert_eq!(
            storage.len(),
            layout.cells(),
            "accumulator storage must hold the layout's cells"
        );
        let sumwt = vec![0.0; layout.blocks()];
        Self {
            layout,
            storage,
            sumwt,
            sums_weights: true,
            correction: Vec::new(),
        }
    }

    /// This accumulator, leaving `sumwt` zero instead of summing it per
    /// sample: for a residual pass, whose sums no one reads, since CASA keeps
    /// the PSF gridding's `.sumwt` through the data passes
    /// (`FTMachine::finalizeToSkyNew`). The pre-refactor cube skipped them
    /// the same way.
    #[must_use]
    pub fn without_weight_sums(mut self) -> Self {
        self.sums_weights = false;
        self
    }

    /// Whether gridding sums `sumwt`.
    #[must_use]
    pub const fn sums_weights(&self) -> bool {
        self.sums_weights
    }

    /// The layout.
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

    /// The cells, mutably.
    pub(crate) fn storage_mut(&mut self) -> &mut GridStorage {
        &mut self.storage
    }

    /// `sumwt` per block, indexed by [`AccumulatorLayout::block_index`].
    #[must_use]
    pub fn sumwt(&self) -> &[f64] {
        &self.sumwt
    }

    /// `sumwt` of block `(plane_local, pol, term)`.
    #[must_use]
    pub fn sumwt_at(&self, plane_local: usize, pol: usize, term: usize) -> f64 {
        self.sumwt[self.layout.block_index(plane_local, pol, term)]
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

    /// Zero every cell and `sumwt`.
    pub fn reset(&mut self) {
        self.storage.fill_zero();
        self.sumwt.fill(0.0);
        self.correction.fill(Complex32::default());
    }

    fn validate_merge_source(&self, other: &GridAccumulator) -> Result<(), OperatorError> {
        let mine = &self.layout;
        let theirs = &other.layout;
        if mine.geometry != theirs.geometry {
            return Err(OperatorError::AccumulatorLayout { reason: "geometry" });
        }
        if mine.domain != theirs.domain {
            return Err(OperatorError::AccumulatorLayout { reason: "domain" });
        }
        if mine.planes != theirs.planes
            || mine.pols != theirs.pols
            || mine.data_terms != theirs.data_terms
            || mine.psf_terms != theirs.psf_terms
            || mine.weight_terms != theirs.weight_terms
        {
            return Err(OperatorError::AccumulatorLayout {
                reason: "planes, polarizations or terms",
            });
        }
        if self.precision() != other.precision() {
            return Err(OperatorError::AccumulatorLayout {
                reason: "precision",
            });
        }
        if !mine.tile.contains(theirs.tile) {
            return Err(OperatorError::AccumulatorLayout {
                reason: "tile lies outside the target",
            });
        }
        Ok(())
    }

    /// Add `other`'s cells and `sumwt` into this accumulator.
    ///
    /// Both must share geometry, planes, polarizations, terms and precision;
    /// `other`'s tile must lie inside this one.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::AccumulatorLayout`] when `other` does not match
    /// this accumulator's layout or precision or lies outside its tile.
    pub fn merge_from(&mut self, other: &GridAccumulator) -> Result<(), OperatorError> {
        self.merge_from_all_with(&[other], &SerialRunner)
    }

    /// Add every source accumulator's cells and `sumwt` into this accumulator in
    /// slice order, using `runner` to merge disjoint grid bands in parallel.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::AccumulatorLayout`] when any source does not match
    /// this accumulator's layout or precision or lies outside its tile.
    pub fn merge_from_all_with(
        &mut self,
        sources: &[&GridAccumulator],
        runner: &impl TaskRunner,
    ) -> Result<(), OperatorError> {
        for other in sources {
            self.validate_merge_source(other)?;
        }
        if sources.is_empty() {
            return Ok(());
        }
        // The production region merge writes a host accumulator. Explicit
        // generic device destinations still synchronize through cells_mut;
        // ordinary Metal owners never allocate a host correction here.
        self.prepare_correction();
        let mine = &self.layout;
        match self.storage.precision() {
            GridPrecision::F32 => {
                let target = f32::cells_mut(&mut self.storage);
                if runner.parallelism() <= 1 {
                    for &other in sources {
                        add_tiles::<f32, true>(
                            target,
                            f32::cells(&other.storage),
                            &mut self.correction,
                            &other.correction,
                            mine,
                            &other.layout,
                        );
                    }
                } else {
                    let tile_sources: Vec<_> = sources
                        .iter()
                        .map(|other| {
                            TileSource::new(
                                f32::cells(&other.storage),
                                &other.correction,
                                mine,
                                &other.layout,
                            )
                        })
                        .collect();
                    add_tiles_parallel::<f32, true>(
                        target,
                        &mut self.correction,
                        mine,
                        &tile_sources,
                        runner,
                    )?;
                }
            }
            GridPrecision::F64 => {
                let target = f64::cells_mut(&mut self.storage);
                if runner.parallelism() <= 1 {
                    for &other in sources {
                        add_tiles::<f64, false>(
                            target,
                            f64::cells(&other.storage),
                            &mut self.correction,
                            &other.correction,
                            mine,
                            &other.layout,
                        );
                    }
                } else {
                    let tile_sources: Vec<_> = sources
                        .iter()
                        .map(|other| {
                            TileSource::new(
                                f64::cells(&other.storage),
                                &other.correction,
                                mine,
                                &other.layout,
                            )
                        })
                        .collect();
                    add_tiles_parallel::<f64, false>(
                        target,
                        &mut self.correction,
                        mine,
                        &tile_sources,
                        runner,
                    )?;
                }
            }
        }
        for other in sources {
            for (target, source) in self.sumwt.iter_mut().zip(&other.sumwt) {
                *target += source;
            }
        }
        Ok(())
    }

    /// Layout, cell storage and `sumwt` for a backend that dispatches on the
    /// storage itself: a device backend reads the buffer behind
    /// [`GridStorage::Device`] and adds `sumwt` on the host. `sumwt` is
    /// `None` when the accumulator does not sum weights.
    pub fn backend_parts(&mut self) -> (&AccumulatorLayout, &GridStorage, Option<&mut [f64]>) {
        if let GridStorage::Device(cells) = &mut self.storage {
            cells.invalidate_host_mirror();
        }
        let sumwt = self.sums_weights.then_some(self.sumwt.as_mut_slice());
        (&self.layout, &self.storage, sumwt)
    }

    /// Extra bytes kept by a CPU f32 accumulator through finishing.
    /// Models and device owners do not use this host correction; charge
    /// them separately.
    #[must_use]
    pub const fn cpu_correction_bytes(cells: u64, precision: GridPrecision) -> u64 {
        if matches!(precision, GridPrecision::F32) {
            cells * size_of::<Complex32>() as u64
        } else {
            0
        }
    }

    fn prepare_correction(&mut self) {
        if Self::cpu_correction_bytes(self.layout.cells() as u64, self.precision()) != 0
            && self.correction.is_empty()
        {
            self.correction
                .resize(self.layout.cells(), Complex32::default());
        }
    }

    /// CPU kernel views at precision `T`. Correction is empty for f64;
    /// `sumwt` is absent when this accumulator skips weights.
    pub(crate) fn parts_mut<T: GridScalar>(&mut self) -> CpuGridParts<'_, T> {
        self.prepare_correction();
        let sumwt = self.sums_weights.then_some(self.sumwt.as_mut_slice());
        CpuGridParts {
            layout: &self.layout,
            cells: T::cells_mut(&mut self.storage),
            correction: &mut self.correction,
            sumwt,
        }
    }
}

struct TileSource<'a, T: GridScalar> {
    cells: &'a [Complex<T>],
    correction: &'a [Complex32],
    dx: usize,
    dy: usize,
    shape: [usize; 2],
    block_cells: usize,
}

impl<'a, T: GridScalar> TileSource<'a, T> {
    fn new(
        cells: &'a [Complex<T>],
        correction: &'a [Complex32],
        mine: &AccumulatorLayout,
        theirs: &AccumulatorLayout,
    ) -> Self {
        Self {
            cells,
            correction,
            dx: theirs.tile.origin[0] - mine.tile.origin[0],
            dy: theirs.tile.origin[1] - mine.tile.origin[1],
            shape: theirs.tile.shape,
            block_cells: theirs.block_cells(),
        }
    }
}

struct MergeBand<'a, T: GridScalar> {
    block: usize,
    y_start: usize,
    y_end: usize,
    target: &'a mut [Complex<T>],
    correction: &'a mut [Complex32],
}

fn add_tiles_parallel<T: GridScalar, const COMPENSATED: bool>(
    target: &mut [Complex<T>],
    correction: &mut [Complex32],
    mine: &AccumulatorLayout,
    sources: &[TileSource<'_, T>],
    runner: &impl TaskRunner,
) -> Result<(), OperatorError> {
    let blocks = mine.blocks();
    if blocks == 0 {
        return Ok(());
    }
    let [target_nx, target_ny] = mine.tile.shape;
    let parallelism = runner.parallelism().max(1);
    let bands_per_block = if blocks >= parallelism * 2 {
        1
    } else {
        (parallelism * 4).div_ceil(blocks).clamp(1, target_ny)
    };
    let mut bands = Vec::with_capacity(blocks * bands_per_block);
    let mut target_rest = target;
    let mut corr_rest = if COMPENSATED { correction } else { &mut [] };
    for block in 0..blocks {
        for band in 0..bands_per_block {
            let y_start = band * target_ny / bands_per_block;
            let y_end = (band + 1) * target_ny / bands_per_block;
            let band_cells = (y_end - y_start) * target_nx;
            let (target_band, rest) = target_rest.split_at_mut(band_cells);
            target_rest = rest;
            let corr_band = if COMPENSATED {
                let (band_c, rest_c) = corr_rest.split_at_mut(band_cells);
                corr_rest = rest_c;
                band_c
            } else {
                &mut []
            };
            bands.push(MergeBand {
                block,
                y_start,
                y_end,
                target: target_band,
                correction: corr_band,
            });
        }
    }
    debug_assert!(target_rest.is_empty());
    debug_assert!(!COMPENSATED || corr_rest.is_empty());
    runner.run_mut(&mut bands, |_, band| {
        for source in sources {
            add_source_band::<T, COMPENSATED>(band, source, target_nx);
        }
        Ok(())
    })
}

fn add_source_band<T: GridScalar, const COMPENSATED: bool>(
    band: &mut MergeBand<'_, T>,
    source: &TileSource<'_, T>,
    target_nx: usize,
) {
    let [source_nx, source_ny] = source.shape;
    let y0 = band.y_start.max(source.dy);
    let y1 = band.y_end.min(source.dy + source_ny);
    if y0 >= y1 {
        return;
    }
    let src_start = band.block * source.block_cells;
    let source_block = &source.cells[src_start..src_start + source.block_cells];
    let has_corr = COMPENSATED && !source.correction.is_empty();
    let source_corr = if has_corr {
        &source.correction[src_start..src_start + source.block_cells]
    } else {
        &[]
    };
    for ty in y0..y1 {
        let sy = ty - source.dy;
        let local_offset = (ty - band.y_start) * target_nx + source.dx;
        let target_row = &mut band.target[local_offset..][..source_nx];
        let source_row = &source_block[sy * source_nx..][..source_nx];
        for (x, (cell, value)) in target_row.iter_mut().zip(source_row).enumerate() {
            let target_index = local_offset + x;
            crate::compensation::add::<T, COMPENSATED>(cell, band.correction, target_index, *value);
            if has_corr {
                let low = source_corr[sy * source_nx + x];
                crate::compensation::add::<T, COMPENSATED>(
                    cell,
                    band.correction,
                    target_index,
                    Complex::new(T::from_f32(low.re), T::from_f32(low.im)),
                );
            }
        }
    }
}

fn add_tiles<T: GridScalar, const COMPENSATED: bool>(
    target: &mut [Complex<T>],
    source: &[Complex<T>],
    correction: &mut [Complex32],
    source_correction: &[Complex32],
    mine: &AccumulatorLayout,
    theirs: &AccumulatorLayout,
) {
    let dx = theirs.tile.origin[0] - mine.tile.origin[0];
    let dy = theirs.tile.origin[1] - mine.tile.origin[1];
    let [source_nx, source_ny] = theirs.tile.shape;
    let target_nx = mine.tile.shape[0];
    for block in 0..mine.blocks() {
        let target_block =
            &mut target[block * mine.block_cells()..(block + 1) * mine.block_cells()];
        let source_block =
            &source[block * theirs.block_cells()..(block + 1) * theirs.block_cells()];
        for y in 0..source_ny {
            let target_row = &mut target_block[(y + dy) * target_nx + dx..][..source_nx];
            let source_row = &source_block[y * source_nx..][..source_nx];
            for (x, (cell, value)) in target_row.iter_mut().zip(source_row).enumerate() {
                let target_index = block * mine.block_cells() + (y + dy) * target_nx + dx + x;
                crate::compensation::add::<T, COMPENSATED>(cell, correction, target_index, *value);
                if COMPENSATED && !source_correction.is_empty() {
                    let low = source_correction[block * theirs.block_cells() + y * source_nx + x];
                    crate::compensation::add::<T, COMPENSATED>(
                        cell,
                        correction,
                        target_index,
                        Complex::new(T::from_f32(low.re), T::from_f32(low.im)),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod correction_laws {
    use super::*;
    use crate::{GridPadding, ImageExtent, PaddingFactor};

    fn layout(tile: Option<Tile>) -> AccumulatorLayout {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [16, 16],
                increment_rad: [-0.001, 0.001],
                reference_pixel: [8, 8],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
        AccumulatorLayout::new(
            geometry,
            PlaneRange::single(0),
            1,
            ModeSet::DATA,
            1,
            1,
            tile,
        )
    }

    #[test]
    fn correction_is_lazy_reused_reset_and_charged_per_host_f32_cell() {
        for precision in [GridPrecision::F32, GridPrecision::F64] {
            let mut acc = GridAccumulator::new(layout(None), precision);
            assert_eq!(acc.correction.capacity(), 0);
            acc.prepare_correction();
            let cells = acc.layout.cells();
            assert_eq!(
                acc.correction.len(),
                if precision == GridPrecision::F32 {
                    cells
                } else {
                    0
                }
            );
            assert_eq!(
                GridAccumulator::cpu_correction_bytes(cells as u64, precision),
                (acc.correction.len() * size_of::<Complex32>()) as u64
            );
            let allocation = acc.correction.as_ptr();
            acc.prepare_correction();
            assert_eq!(acc.correction.as_ptr(), allocation);
            acc.correction.fill(Complex32::new(0.25, -0.5));
            acc.reset();
            assert_eq!(acc.correction.as_ptr(), allocation);
            assert!(
                acc.correction
                    .iter()
                    .all(|value| *value == Complex32::default())
            );
        }
    }

    #[test]
    fn region_merge_transfers_both_source_parts_and_preserves_target_loss() {
        let tile = Tile {
            origin: [3, 5],
            shape: [2, 2],
        };
        let mut source = GridAccumulator::new(layout(Some(tile)), GridPrecision::F32);
        let mut target = GridAccumulator::new(layout(None), GridPrecision::F32);
        let index = 5 * target.layout.tile.shape[0] + 3;
        source.prepare_correction();
        f32::cells_mut(&mut source.storage)[0] = Complex32::new(1.0e8, -1.0e8);
        source.correction[0] = Complex32::new(1.0, -1.0);
        target
            .merge_from(&source)
            .expect("merge source high and low");
        source.reset();
        f32::cells_mut(&mut source.storage)[0] = Complex32::new(-1.0e8, 1.0e8);
        target.merge_from(&source).expect("merge cancellation");
        assert_eq!(
            f32::cells(&target.storage)[index],
            Complex32::new(1.0, -1.0)
        );
        assert_eq!(target.correction.len(), target.layout.cells());
        target.reset();
        assert!(
            target
                .correction
                .iter()
                .all(|value| *value == Complex32::default())
        );
    }
}
