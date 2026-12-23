// SPDX-License-Identifier: LGPL-3.0-or-later
//! Convolution-function sets: tap layouts, Mueller routing, the paired
//! image-domain correction and the per-set normalisation rule.

use std::sync::Arc;

use num_complex::{Complex32, Complex64};

use crate::accumulator::Mode;
use crate::error::OperatorError;
use crate::geometry::{CellLocation, GridGeometry};
use crate::sample::CfKey;

/// Taps of one convolution-function cell in the layout the kernels read.
///
/// Fine-offset rows are indexed by [`CellLocation`]'s
/// `ox`/`oy`, which run over `0..CellLocation::fine_rows(oversampling)`.
#[derive(Clone, Copy, Debug)]
pub enum TapLayout<'a> {
    /// Separable real kernel (standard spheroidal). `rows[o * support + i]`
    /// is tap `i`, at grid offset `i − support/2` from the anchor, for fine
    /// offset row `o`; one fractional offset is one contiguous row
    /// (oversampling-major, Obit `ConvFunc`).
    SeparableReal {
        /// `fine_rows × support` tap values.
        rows: &'a [f32],
        /// Taps per axis (odd).
        support: u16,
        /// Fine sampling intervals per cell.
        oversampling: u16,
    },
    /// Dense complex kernel (W, AW, mosaic) ordered
    /// `[oy][ox][mueller][iy][ix]`, x fastest, with one contiguous
    /// `mueller × sy × sx` tile per fractional offset. Tap `(ix, iy)` sits
    /// at grid offset `(ix − sx/2, iy − sy/2)` from the anchor.
    Dense {
        /// `fine_rows² × mueller_planes × sy × sx` tap values.
        data: &'a [Complex32],
        /// Each tile's tap sum in `f64`, `fine_rows² ×
        /// mueller_planes` of them in the tiles' order
        /// ([`DenseCell::new`]), from which [`TapLayout::norm`] reads a
        /// sample's norm rather than summing its tile.
        norms: &'a [Complex64],
        /// Taps per axis `[sx, sy]` (odd).
        support: [u16; 2],
        /// Fine sampling intervals per cell.
        oversampling: u16,
        /// Mueller planes per tile; 1 for a scalar kernel.
        mueller_planes: u8,
    },
}

impl TapLayout<'_> {
    /// Taps on each side of the anchor, `[x, y]`.
    #[must_use]
    pub fn half_support(&self) -> [u16; 2] {
        match self {
            Self::SeparableReal { support, .. } => [support / 2, support / 2],
            Self::Dense { support, .. } => [support[0] / 2, support[1] / 2],
        }
    }

    /// Fine offsets per cell.
    #[must_use]
    pub fn oversampling(&self) -> u16 {
        match self {
            Self::SeparableReal { oversampling, .. } | Self::Dense { oversampling, .. } => {
                *oversampling
            }
        }
    }

    /// Mueller planes per cell.
    #[must_use]
    pub fn mueller_planes(&self) -> u8 {
        match self {
            Self::SeparableReal { .. } => 1,
            Self::Dense { mueller_planes, .. } => *mueller_planes,
        }
    }

    /// Bytes of the tap values: what a device backend copies for the cell.
    #[must_use]
    pub fn tap_bytes(&self) -> u64 {
        match self {
            Self::SeparableReal { rows, .. } => std::mem::size_of_val(*rows) as u64,
            Self::Dense { data, .. } => std::mem::size_of_val(*data) as u64,
        }
    }

    /// Bytes of the norms a backend tabulates for the cell: one `Complex64`
    /// per fine offset and Mueller plane ([`Self::norm`] at every
    /// `(ox, oy)`).
    #[must_use]
    pub fn norm_bytes(&self) -> u64 {
        let rows = CellLocation::fine_rows(self.oversampling()) as u64;
        rows * rows * u64::from(self.mueller_planes()) * size_of::<Complex64>() as u64
    }

    /// Bytes of a scalar (`mueller_planes == 1`), oversampling-4, odd-support
    /// dense complex cell compressed into de-interleaved `16 × (hx + 1) × (hy + 1)`
    /// quarter-planes, or `None` when the cell does not have that shape.
    #[must_use]
    pub const fn quadrant_os4_tap_bytes(&self) -> Option<u64> {
        match self {
            Self::Dense {
                support,
                oversampling: 4,
                mueller_planes: 1,
                ..
            } if support[0] % 2 == 1 && support[1] % 2 == 1 => {
                let hx = (support[0] / 2) as u64;
                let hy = (support[1] / 2) as u64;
                Some(16 * (hx + 1) * (hy + 1) * size_of::<Complex32>() as u64)
            }
            _ => None,
        }
    }

    /// The kernel norm `Σ (conjugate ? conj(t) : t)` of Mueller plane
    /// `mueller` at the fine offsets of `location`, summed in `f64` without
    /// the pointing ramp: the forward normalisation every backend divides
    /// by and whose magnitude `sumwt` accumulates (CASA
    /// `AWVisResampler::faccumulateFromGrid`).
    #[must_use]
    pub fn norm(&self, location: CellLocation, mueller: u8, conjugate: bool) -> Complex64 {
        crate::cpu::kernel::norm(self, location, mueller, conjugate)
    }
}

/// The taps of every cell a set can lend, as a device backend that copies
/// each cell it meets holds them ([`ConvolutionFunctionSet::tap_footprint`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TapFootprint {
    /// Bytes of the tap values ([`TapLayout::tap_bytes`]).
    pub tap_bytes: u64,
    /// Bytes of the per-offset norms a backend tabulates for each cell
    /// ([`TapLayout::norm_bytes`]).
    pub norm_bytes: u64,
    /// Cells: one per key and kind (imaging, weight) the set lends.
    pub cells: usize,
}

impl TapFootprint {
    /// The footprint of `layouts`, one per cell and kind.
    #[must_use]
    pub fn of<'a>(layouts: impl IntoIterator<Item = TapLayout<'a>>) -> Self {
        layouts
            .into_iter()
            .fold(Self::default(), |sum, layout| Self {
                tap_bytes: sum.tap_bytes + layout.tap_bytes(),
                norm_bytes: sum.norm_bytes + layout.norm_bytes(),
                cells: sum.cells + 1,
            })
    }
}

/// Each tile's tap sum of dense taps `data` in the [`TapLayout::Dense`]
/// order: for every fine offset and Mueller plane, `Σ t` over its
/// `sy × sx` taps in `f64`, in tap order. A sample's kernel norm is its
/// tile's sum, or its conjugate, so the kernels read it rather than sum the
/// tile for every sample (#449: 7% of a B3 residual pass).
fn dense_norms(data: &[Complex32], support: [u16; 2]) -> Box<[Complex64]> {
    let taps = usize::from(support[0]) * usize::from(support[1]);
    debug_assert!(
        taps > 0 && data.len().is_multiple_of(taps),
        "dense taps are whole sy × sx tiles"
    );
    data.chunks_exact(taps.max(1))
        .map(|tile| {
            tile.iter()
                .map(|tap| Complex64::new(f64::from(tap.re), f64::from(tap.im)))
                .sum::<Complex64>()
        })
        .collect()
}

/// Dense taps of one cell in the [`TapLayout::Dense`] order, owned so a
/// bounded cache can hand them out while it evicts others.
///
/// The fields are private so that each tile's stored sum, which the
/// kernels divide by, stays the sum of the taps beside it: a cell is built
/// once by [`Self::new`] and read through [`Self::layout`] and the
/// accessors (#770 review).
#[derive(Clone, Debug, PartialEq)]
pub struct DenseCell {
    /// `fine_rows² × mueller_planes × sy × sx` tap values.
    data: Box<[Complex32]>,
    /// Each tile's tap sum, in the tiles' order.
    norms: Box<[Complex64]>,
    /// Taps per axis `[sx, sy]` (odd).
    support: [u16; 2],
    /// Fine sampling intervals per cell.
    oversampling: u16,
    /// Mueller planes per tile.
    mueller_planes: u8,
}

impl DenseCell {
    /// The cell of tap values `data` in the [`TapLayout::Dense`] order,
    /// with each tile's sum: for every fine offset and Mueller plane,
    /// `Σ t` over its `sy × sx` taps in `f64`, in tap order.
    #[must_use]
    pub fn new(
        data: Box<[Complex32]>,
        support: [u16; 2],
        oversampling: u16,
        mueller_planes: u8,
    ) -> Self {
        let norms = dense_norms(&data, support);
        Self {
            data,
            norms,
            support,
            oversampling,
            mueller_planes,
        }
    }

    /// The cell as a tap layout.
    #[must_use]
    pub fn layout(&self) -> TapLayout<'_> {
        TapLayout::Dense {
            data: &self.data,
            norms: &self.norms,
            support: self.support,
            oversampling: self.oversampling,
            mueller_planes: self.mueller_planes,
        }
    }

    /// Bytes of the tap values and their tiles' sums.
    #[must_use]
    pub fn bytes(&self) -> usize {
        std::mem::size_of_val(self.data.as_ref()) + std::mem::size_of_val(self.norms.as_ref())
    }

    /// The tap values, `fine_rows² × mueller_planes × sy × sx` of
    /// them in the [`TapLayout::Dense`] order.
    #[must_use]
    pub fn data(&self) -> &[Complex32] {
        &self.data
    }

    /// Each tile's tap sum, `fine_rows² × mueller_planes` of them
    /// in the tiles' order.
    #[must_use]
    pub fn norms(&self) -> &[Complex64] {
        &self.norms
    }

    /// Taps per axis `[sx, sy]` (odd).
    #[must_use]
    pub const fn support(&self) -> [u16; 2] {
        self.support
    }

    /// Fine sampling intervals per cell.
    #[must_use]
    pub const fn oversampling(&self) -> u16 {
        self.oversampling
    }

    /// Mueller planes per tile.
    #[must_use]
    pub const fn mueller_planes(&self) -> u8 {
        self.mueller_planes
    }
}

/// A caller-owned slot that keeps one cell of a bounded cache alive while
/// the taps borrowed from it are in use.
///
/// Resident sets ignore it and lend their own storage. A set whose cells
/// come and go ([`AwCatalog`](crate::AwCatalog)) parks the cell here, so
/// the cache may drop its own reference without invalidating the borrow.
/// A hold keeps at most one cell beyond the cache's bound, and none while
/// it fetches another ([`Self::lend_keyed`]).
#[derive(Clone, Debug, Default)]
pub struct CellHold {
    cell: Option<Arc<DenseCell>>,
    /// The cell's key and the set's slot (imaging, weight, prediction cell)
    /// when parked through [`Self::lend_keyed`]; a repeated key lends the
    /// parked cell again without touching the set's cache.
    keyed: Option<(CfKey, u8)>,
}

impl CellHold {
    /// An empty slot.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            cell: None,
            keyed: None,
        }
    }

    /// Park `cell` and lend its taps.
    pub fn lend(&mut self, cell: Arc<DenseCell>) -> TapLayout<'_> {
        self.keyed = None;
        self.cell.insert(cell).layout()
    }

    /// Lend the taps of the cell parked for `key` in the set's `slot` (the
    /// set numbers its kinds of cell), fetching it with `load` when another
    /// cell is parked: rows of one key in sequence cost one fetch. The
    /// parked cell is released before `load` runs, so a fetch never has the
    /// old cell beside the one it builds (#773 review).
    pub fn lend_keyed(
        &mut self,
        key: CfKey,
        slot: u8,
        load: impl FnOnce() -> Arc<DenseCell>,
    ) -> TapLayout<'_> {
        if self.keyed != Some((key, slot)) || self.cell.is_none() {
            self.clear();
            self.cell = Some(load());
            self.keyed = Some((key, slot));
        }
        self.cell.as_ref().expect("a parked cell").layout()
    }

    /// Release the parked cell.
    pub fn clear(&mut self) {
        self.cell = None;
        self.keyed = None;
    }
}

/// How a set's kernels are normalised: what a prediction divides by and
/// what `sumwt` accumulates, with `N` the sum of the w-conjugated taps a
/// visibility polarization uses at its fine offset, without the pointing
/// ramp (#650). CASA's machines differ, so the
/// rule is a property of the set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KernelNormalisation {
    /// Unit-sum taps: predictions are the gathered sums and `sumwt += W`
    /// (CASA `GridFT`, `MosaicFT`: `fgridft.f`, `fmosaic.f` add the weight
    /// without a kernel sum).
    UnitSum,
    /// Predictions are the gathered sums and `sumwt += W · Re N` (CASA
    /// `WProjectFT`: `wprojgrid.f` accumulates `norm += real(cwt)` and adds
    /// `weight · norm`; `dwgrid` does not divide).
    RealSum,
    /// A prediction divides once by `N` summed over its routed Mueller
    /// planes and `sumwt += W · |N|` (CASA `AWVisResampler::DataToGrid`,
    /// `GridToData` and `faccumulateFromGrid.f`).
    KernelSum,
}

/// How a set's gridding treats a sample whose support overruns the grid.
/// Prediction drops such a sample under either rule: its model visibility
/// is zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GridEdge {
    /// The sample is not gridded (`gridft.f`'s and `wprojgrid.f`'s
    /// `ogrid`, `AWVisResampler::onGrid`).
    Whole,
    /// The taps of a sample whose support reaches the grid are gridded where
    /// they fall on it, and its weight counts in `sumwt` only when its
    /// anchor cell lies on the grid: `MosaicFT`'s sectioned gridders
    /// (`fmosaic.f` `sectgmosd2` and `gmoswgtd2` through `onmosgrid`), whose
    /// degridder keeps the whole support (`sectdmos2` through `omos`).
    Clipped,
    /// The taps of a sample whose support reaches the grid are gridded where
    /// they fall on it, as under [`Self::Clipped`], and its weight counts in
    /// `sumwt` by the kernel sum of the taps gridded, wherever its anchor
    /// cell lies: `WProjectFT`'s sectioned gridders (`wprojgrid.f`
    /// `sectgwgridd` and `sectgwgrids` through `onmywgrid`, each sector
    /// adding `weight · Σ Re(cwt)` over its own taps), whose degridder keeps
    /// the whole support (`sectdwgrid` through `owp`).
    Sectioned,
}

/// Which kernel Mueller plane serves each (grid polarization, visibility
/// polarization) pair, per direction of the transform and sign of `w`.
///
/// Four `[grid pol][visibility pol]` tables; `None` skips a pair. CASA
/// routes the two directions differently (`AWVisResampler`):
/// `getConvFunc_p` selects the cell by the sign of `w` (`mNdx` for
/// `w > 0`, `conjMNdx` otherwise; `GridToData` passes the two swapped),
/// then `DataToGrid` reads the visibility of the selected cell's own hand
/// (`muellerElement % nDataPol`) into the outer grid polarization, while
/// `GridToData` reads the model grid of that hand into the outer
/// visibility polarization. A forward table is therefore not a swap of an
/// adjoint one. Tap conjugation is separate from the routing: adjoint
/// taps are conjugated for `w > 0`, forward taps for `w ≤ 0`
/// (`accumulateToGrid.inc`, `accumulateFromGrid.inc`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MuellerRouting {
    /// Adjoint tables, indexed by `usize::from(w > 0)`.
    pub adjoint: [Vec<Vec<Option<u8>>>; 2],
    /// Forward tables, indexed by `usize::from(w > 0)`.
    pub forward: [Vec<Vec<Option<u8>>>; 2],
    /// Conjugate-partner grid polarization under Hermitian half-plane
    /// reflection `u -> -u` (`[0, 1, 2, 3]` for real-only planes; e.g.
    /// `[0, 2, 1, 3]` for `IQUV` where `RL <-> LR` or `XY <-> YX`).
    pub conj_partner: [u8; 4],
}

impl MuellerRouting {
    /// Identity conjugate-partner mapping for real-only or full-plane grids.
    pub const IDENTITY_CONJ_PARTNER: [u8; 4] = [0, 1, 2, 3];

    /// Scalar routing: Mueller plane 0 for every pair `pol_map` joins
    /// (visibility polarization `p` feeds grid polarization `pol_map[p]`),
    /// with identical tables for both directions and signs of w.
    #[must_use]
    pub fn scalar(pol_map: &[Option<u8>], grid_pols: usize) -> Self {
        let direct = (0..grid_pols)
            .map(|gpol| {
                pol_map
                    .iter()
                    .map(|target| (*target == Some(gpol as u8)).then_some(0))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        Self {
            adjoint: [direct.clone(), direct.clone()],
            forward: [direct.clone(), direct],
            conj_partner: Self::IDENTITY_CONJ_PARTNER,
        }
    }

    /// Scalar routing configured from `polarization`, propagating its
    /// half-plane conjugate-partner involution when closed under conjugation.
    #[must_use]
    pub fn scalar_for(polarization: &crate::polarization::PolarizationRouting) -> Self {
        Self::scalar(polarization.pol_map(), polarization.grid_pols()).with_conj_partner(
            polarization
                .conj_partner()
                .unwrap_or(Self::IDENTITY_CONJ_PARTNER),
        )
    }

    /// Set the Hermitian half-plane conjugate-partner involution.
    #[must_use]
    pub const fn with_conj_partner(mut self, conj_partner: [u8; 4]) -> Self {
        self.conj_partner = conj_partner;
        self
    }

    /// Conjugate-partner grid polarization mapping under `u -> -u`.
    #[must_use]
    pub const fn conj_partner(&self) -> [u8; 4] {
        self.conj_partner
    }

    /// Whether every active route uses Mueller plane `0` and all four
    /// `(direction, w_positive)` routing tables are identical.
    #[must_use]
    pub fn is_scalar(&self) -> bool {
        let base = &self.adjoint[0];
        self.adjoint[1] == *base
            && self.forward[0] == *base
            && self.forward[1] == *base
            && base
                .iter()
                .all(|row| row.iter().all(|plane| matches!(plane, None | Some(0))))
    }

    /// Bytes a routing of at most four correlations and four grid
    /// polarizations holds at most.
    pub const MAXIMUM_BYTES: u64 =
        4 * (4 * size_of::<Vec<Option<u8>>>() as u64 + 16 * size_of::<Option<u8>>() as u64);

    /// Bytes the routing's tables hold, from their capacities.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.adjoint
            .iter()
            .chain(&self.forward)
            .map(|table| {
                table.capacity() * size_of::<Vec<Option<u8>>>()
                    + table
                        .iter()
                        .map(|row| row.capacity() * size_of::<Option<u8>>())
                        .sum::<usize>()
            })
            .sum::<usize>() as u64
    }

    /// Number of grid polarizations.
    #[must_use]
    pub fn grid_pols(&self) -> usize {
        self.adjoint[0].len()
    }

    /// Number of visibility polarizations.
    #[must_use]
    pub fn visibility_pols(&self) -> usize {
        self.adjoint[0].first().map_or(0, Vec::len)
    }

    /// The complete routing for one transform and sign of w.
    #[must_use]
    pub fn table(&self, w_positive: bool, forward: bool) -> &[Vec<Option<u8>>] {
        if forward {
            &self.forward[usize::from(w_positive)]
        } else {
            &self.adjoint[usize::from(w_positive)]
        }
    }
}

/// Per-row context a kernel set keys its cells on.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RowContext {
    /// Ratio of the native channel frequency to the frequency presented to
    /// the resampler, for selecting AW cells in the observing frame.
    pub native_frequency_ratio: f64,
    /// The row's MeasurementSet `UVW` in metres before the phase-centre
    /// rotation, when the source rotated the row; `None` when the row's
    /// uvw are the MeasurementSet's. The AW set keys its prediction cell
    /// and parity on its w ([`ConvolutionFunctionSet::prediction_w`]), and
    /// the standard density rule bins it, as CASA's
    /// `VisImagingWeight` bins the MeasurementSet uvw (the rotation belongs
    /// to the gridder, `FTMachine::rotateUVW`).
    pub original_uvw_m: Option<[f64; 3]>,
    /// Row time in seconds (MeasurementSet `TIME`).
    pub time_s: f64,
    /// Antenna pair.
    pub antennas: [u32; 2],
    /// Antenna type of each antenna: an index into the kernel set's
    /// antenna classes (CASA `HetArrayConvFunc` dish classes, AW baseline
    /// types); 0 for a homogeneous array.
    pub antenna_types: [u8; 2],
    /// Negated physical angles for kernel selection. AW rows carry antenna
    /// 0's angle in both entries before the catalog adds its feed-0 angle.
    /// Other rows carry the selected antennas' angles.
    pub parallactic_angle_rad: [f64; 2],
    /// Field (pointing) identifier.
    pub field: u32,
    /// Spectral window of the row's data description; kernel sets with
    /// per-window frequency cells key on it.
    pub spectral_window: u32,
}

/// Image-domain gridding correction: one real vector per grid axis on each
/// side of the operator, applied as `x[gx] · y[gy]` to the image the
/// adjoint forms ([`Self::at`]) and to the model the forward transform
/// reads ([`Self::model_at`]).
///
/// CASA's `GridFT` divides the model and the dirty image by the same
/// response ([`Self::new`]); `MosaicFT` (`prepGridForDegrid`, `getImage`)
/// and `WProjectFT` (`initializeToVis`, `getImage`) multiply the model by
/// their sinc and divide the image by it, so the sides differ
/// ([`Self::split`]).
#[derive(Clone, Debug, PartialEq)]
pub struct ImageCorrection {
    x: Box<[f64]>,
    y: Box<[f64]>,
    model_x: Box<[f64]>,
    model_y: Box<[f64]>,
}

impl ImageCorrection {
    /// The same correction vectors on both sides, over the padded grid
    /// axes.
    #[must_use]
    pub fn new(x: Vec<f64>, y: Vec<f64>) -> Self {
        Self {
            model_x: x.clone().into_boxed_slice(),
            model_y: y.clone().into_boxed_slice(),
            x: x.into_boxed_slice(),
            y: y.into_boxed_slice(),
        }
    }

    /// Different vectors for the image side (`x`, `y`) and the model side
    /// (`model_x`, `model_y`).
    #[must_use]
    pub fn split(x: Vec<f64>, y: Vec<f64>, model_x: Vec<f64>, model_y: Vec<f64>) -> Self {
        Self {
            x: x.into_boxed_slice(),
            y: y.into_boxed_slice(),
            model_x: model_x.into_boxed_slice(),
            model_y: model_y.into_boxed_slice(),
        }
    }

    /// MosaicFT's sampling sinc: multiply the model and divide the dirty
    /// image and PSF, leaving the weight image to the kernel set's rule.
    #[must_use]
    pub fn mosaic_sinc([nx, ny]: [usize; 2], oversampling: u16) -> Self {
        let sinc = |len: usize| {
            (0..len)
                .map(|index| {
                    let x = std::f32::consts::PI * (index as f32 - (len / 2) as f32)
                        / (len as f32 * f32::from(oversampling));
                    if index == len / 2 {
                        1.0
                    } else {
                        f64::from(x.sin() / x)
                    }
                })
                .collect::<Vec<_>>()
        };
        let model_x = sinc(nx);
        let model_y = sinc(ny);
        let image_x = model_x.iter().map(|value| 1.0 / value).collect();
        let image_y = model_y.iter().map(|value| 1.0 / value).collect();
        Self::split(image_x, image_y, model_x, model_y)
    }

    /// Bytes the four correction vectors of a grid of `grid` hold.
    #[must_use]
    pub const fn bytes(grid: [usize; 2]) -> u64 {
        (2 * (grid[0] + grid[1]) * size_of::<f64>()) as u64
    }

    /// Bytes the four correction vectors hold.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        ((self.x.len() + self.y.len() + self.model_x.len() + self.model_y.len()) * size_of::<f64>())
            as u64
    }

    /// Image-side correction along the grid x axis.
    #[must_use]
    pub fn x(&self) -> &[f64] {
        &self.x
    }

    /// Image-side correction along the grid y axis.
    #[must_use]
    pub fn y(&self) -> &[f64] {
        &self.y
    }

    /// Model-side correction along the grid x axis.
    #[must_use]
    pub fn model_x(&self) -> &[f64] {
        &self.model_x
    }

    /// Model-side correction along the grid y axis.
    #[must_use]
    pub fn model_y(&self) -> &[f64] {
        &self.model_y
    }

    /// Image-side correction at grid cell `(gx, gy)`.
    #[must_use]
    pub fn at(&self, gx: usize, gy: usize) -> f64 {
        self.x[gx] * self.y[gy]
    }

    /// Model-side correction at grid cell `(gx, gy)`.
    #[must_use]
    pub fn model_at(&self, gx: usize, gy: usize) -> f64 {
        self.model_x[gx] * self.model_y[gy]
    }
}

/// `HetArrayConvFunc::checkPBOfField`: discard a pointing outside the
/// image after truncating the coordinates to integers.
pub(crate) fn mosaic_pointing_on_image(geometry: &GridGeometry, offset_rad: [f64; 2]) -> bool {
    let image = geometry.image();
    offset_rad.into_iter().enumerate().all(|(axis, offset)| {
        let pixel = image.reference_pixel[axis] as f64 + offset / image.increment_rad[axis];
        (0.0..image.shape[axis] as f64).contains(&pixel.trunc())
    })
}

/// How a convolution-function set behaves under uv conjugate reflection
/// `(x, y) -> (nx - x, ny - y)` for Hermitian half-plane gridding and
/// prediction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum HermitianSymmetry {
    /// Cannot use half-plane gridding or real FFTs (e.g. legacy rotated pointing).
    #[default]
    None,
    /// Kernel is point-symmetric (`K(-dx, -dy) = K(dx, dy)`) with no pointing
    /// ramp (`Spheroidal`, `Boxcar`, `WPlanes`): reflection mirrors the
    /// fine-offset indices `(ox, oy)` and conjugates the taps/weight.
    Even,
    /// Asymmetric or complex dense kernel: reflection mirrors taps `(sx - 1 - ix,
    /// sy - 1 - iy)` with negated pointing gradient sign and conjugated taps.
    General,
}

/// Which transform reads a placement's convolution cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TapUse {
    /// Adjoint transform at the sample, or at the origin for sensitivity.
    Grid(Mode),
    /// Forward transform at the sample.
    Predict,
}

impl TapUse {
    /// Borrow the same cell the CPU uses for this transform. Only a
    /// sensitivity request can lack a matching cell.
    #[inline]
    pub fn taps<'a>(
        self,
        cf: &'a dyn ConvolutionFunctionSet,
        key: CfKey,
        hold: &'a mut CellHold,
    ) -> Option<TapLayout<'a>> {
        match self {
            Self::Grid(Mode::Data) => Some(cf.taps(key, hold)),
            Self::Grid(Mode::Psf) => Some(cf.psf_taps(key, hold)),
            Self::Grid(Mode::Weight) => cf.weight_taps(key, hold),
            Self::Predict => Some(cf.prediction_taps(key, hold)),
        }
    }
}

/// A kernel set: pure cell selection plus the taps, routing and correction
/// the kernels read. Implementations: the standard spheroidal set, W-planes,
/// the AW catalog and the mosaic primary beam.
pub trait ConvolutionFunctionSet: Send + Sync {
    /// Cell for one row at `freq_hz` and `w_lambda`. Pure; CASA-pinned
    /// rounding rules for w-planes, frequency and parallactic-angle cells
    /// live here.
    fn key(&self, row: &RowContext, freq_hz: f64, w_lambda: f64) -> CfKey;

    /// Prediction cell for a native channel. Legacy A/W can look up the
    /// visibility buffer's channel index independently of its frequency.
    fn prediction_key(
        &self,
        row: &RowContext,
        freq_hz: f64,
        w_lambda: f64,
        _channel: usize,
    ) -> CfKey {
        self.key(row, freq_hz, w_lambda)
    }

    /// Check that a selected row can be keyed before any of its samples
    /// enter the grid or prediction. Imported AW caches require PA coverage.
    ///
    /// # Errors
    ///
    /// The cache does not have a suitable buffer for this row.
    fn validate_row_context(&self, _row: &RowContext) -> Result<(), OperatorError> {
        Ok(())
    }

    /// The one cell every sample keys, when the set's cell depends on
    /// nothing (`GridFT`'s spheroidal). Such a set must also admit every w
    /// ([`Self::admits`]) and predict with the image-frame w
    /// ([`Self::prediction_w`]), so placement asks the set once rather than
    /// three times per sample. `None` (the default) when cells vary by row,
    /// frequency or w.
    fn uniform_key(&self) -> Option<CfKey> {
        None
    }

    /// Imaging taps of a cell. A set that pages cells parks the cell in
    /// `hold` and lends from it; resident sets lend their own storage.
    fn taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s>;

    /// [`TapLayout::half_support`] of the imaging taps of `key`
    /// ([`Self::taps`]), without lending them: a region router reads it for
    /// every placement (#744). The default asks the taps, which a resident
    /// set lends from its own storage; a set that pages its cells answers
    /// from their metadata, so that routing neither loads a cell nor takes
    /// the cache's lock.
    fn gridding_half_support(&self, key: CfKey) -> [u16; 2] {
        self.taps(key, &mut CellHold::new()).half_support()
    }

    /// [`TapLayout::oversampling`] of the imaging taps of `key`, without
    /// lending them, as [`Self::gridding_half_support`]: placement reads it
    /// at every change of a row's key.
    fn gridding_oversampling(&self, key: CfKey) -> u16 {
        self.taps(key, &mut CellHold::new()).oversampling()
    }

    /// The largest [`TapLayout::half_support`] of any cell `key` can
    /// return, `[x, y]`: the halo a tile needs so that every sample anchored
    /// inside it keeps its whole support in the tile.
    fn max_half_support(&self) -> [u16; 2];

    /// `FT[PB²]` taps for the weight (sensitivity) image, placed at the uv
    /// origin; `None` for sets without a weight image.
    fn weight_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> Option<TapLayout<'s>>;

    /// [`TapLayout::half_support`] of the weight taps of `key`
    /// ([`Self::weight_taps`]) without lending them, as
    /// [`Self::gridding_half_support`]: a row-work pass reads it for every
    /// placement to weigh the weight image's work. `None` for sets without
    /// a weight image.
    fn weight_half_support(&self, key: CfKey) -> Option<[u16; 2]> {
        self.weight_taps(key, &mut CellHold::new())
            .map(|taps| taps.half_support())
    }

    /// [`TapLayout::half_support`] of the PSF taps of `key`
    /// ([`Self::psf_taps`]) without lending them, as
    /// [`Self::gridding_half_support`].
    fn psf_half_support(&self, key: CfKey) -> [u16; 2] {
        self.psf_taps(key, &mut CellHold::new()).half_support()
    }

    /// Mueller plane routing for every cell of the set.
    fn mueller(&self) -> &MuellerRouting;

    /// The w in wavelengths a prediction of `row`'s sample at `freq_hz`
    /// keys its cell and tap conjugation on: the image-frame `w_lambda` the
    /// gridding uses, for every set but AW. `AWVisResampler::GridToData`
    /// reads the MeasurementSet w before the phase-centre rotation
    /// (`vb_p->uvw()(2, irow)`) for the w-plane and the sign, while its u,
    /// v and phasor are the rotated ones (`sgrid` on `uvw_p`);
    /// `DataToGrid` reads the rotated w for both.
    fn prediction_w(&self, _row: &RowContext, _freq_hz: f64, w_lambda: f64) -> f64 {
        w_lambda
    }

    /// Whether the adjoint conjugates its selected cell before applying
    /// the pointing phase. AWPLPG's signed row map also depends on the mode.
    fn adjoint_conjugates(
        &self,
        _key: CfKey,
        _mode: crate::accumulator::Mode,
        w_positive: bool,
    ) -> bool {
        w_positive
    }

    /// Whether the forward transform conjugates the selected cell
    /// before applying the pointing phase and taking the tap's adjoint.
    fn prediction_conjugates(&self, _key: CfKey, w_positive: bool) -> bool {
        w_positive
    }

    /// The paired image-domain correction.
    fn image_correction(&self) -> &ImageCorrection;

    /// The normalisation rule of the set's kernels.
    fn normalisation(&self) -> KernelNormalisation;

    /// Whether placements carry the pointing phase gradient
    /// (`Placement::gradient`): the kernels encode a pointing offset from
    /// the image centre as `e^{i(k·g)}` over the taps (mosaic, AW).
    fn pointing_ramp(&self) -> bool;

    /// Sine and cosine of the fine-tap rotation when CPU prediction uses
    /// rotated pointing coordinates for both the phase and the kernel sum.
    /// Only dense prediction taps provide this rotation.
    fn prediction_pointing_rotation(&self, _key: CfKey) -> Option<(f64, f64)> {
        None
    }

    /// Whether this pointing supplies a convolution function on the image.
    /// Called for sets that apply a pointing ramp. A rejected pointing
    /// contributes neither a gridded sample nor a model prediction.
    fn admits_pointing(&self, _geometry: &GridGeometry, _offset_rad: [f64; 2]) -> bool {
        true
    }

    /// Whether CASA's pointing-gradient origin is one fine pixel after the
    /// array centre for this cell. Weight includes PSF and sensitivity
    /// taps; prediction uses imaging taps. Other sets centre the ramp.
    fn pointing_origin_shift(&self, _key: CfKey, _weight: bool) -> bool {
        false
    }

    /// Identity of the cell lent for this placement and transform. Equal
    /// identities share one upload, including its support and norm table.
    /// Sets with distinct PSF or prediction cells must identify them here.
    fn tap_id(&self, key: CfKey, usage: TapUse) -> (CfKey, TapUse) {
        match usage {
            TapUse::Grid(Mode::Weight) => (key, usage),
            _ => (key, TapUse::Grid(Mode::Data)),
        }
    }

    /// All distinct cells a device store may encounter in a pass, including
    /// cells evicted from a paged host cache. Count every [`Self::tap_id`]
    /// once, with all its Mueller planes and fine offsets.
    fn tap_footprint(&self) -> TapFootprint;

    /// The taps `Mode::Psf` grids a sample with at its uv position: the
    /// imaging taps for `GridFT`, `WProjectFT` and `MosaicFT`; the AW
    /// catalog grids its PSF with the weight cells (`AWProjectFT::
    /// findConvFunction` maps `cfwts2_p` when `makingPSF`).
    fn psf_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        self.taps(key, hold)
    }

    /// The taps a prediction gathers with: the gridding taps for every set
    /// but the AW catalog, whose `GridToData` reads the native-frequency
    /// cell (`CFBuffer::nearestFreqNdx(spw, chan)` without `conjBeams`)
    /// where `DataToGrid` read the conjugate one.
    fn prediction_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        self.taps(key, hold)
    }

    /// The half support a placement keyed `key` must keep inside the grid:
    /// the largest of every tap layout the key can lend.
    fn placement_half_support(&self, key: CfKey, hold: &mut CellHold) -> [u16; 2] {
        self.taps(key, hold).half_support()
    }

    /// How the gridding treats a sample whose support overruns the grid
    /// ([`GridEdge`]); every set but the mosaic and W projection drops it.
    fn grid_edge(&self) -> GridEdge {
        GridEdge::Whole
    }

    /// How the set transforms under Hermitian conjugate reflection across the
    /// uv centre, governing whether half-plane gridding and real FFTs apply.
    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        HermitianSymmetry::None
    }

    /// Whether the weight image counts a sample whose support overruns the
    /// grid. `AWProjectWBFT::resampleCFToGrid` puts every row's weight cell
    /// at the uv origin, where `onGrid` holds whenever the cell fits the
    /// image, so a row the data and the PSF drop still weighs in the
    /// sensitivity. Such a placement is
    /// kept, and each other mode skips it by its own [`Reach`](crate::Reach).
    /// Every other set forms no such image, or keeps every sample it can.
    fn weighs_samples_off_the_grid(&self) -> bool {
        false
    }

    /// Whether a sample at `w_lambda` is gridded at all. `WProjectFT`'s
    /// gridder drops a row whose plane index `nint(√(wScale·|w|))` lies
    /// beyond the last plane (`wprojgrid.f` `owp` tests the unclamped
    /// `loc(3)`); every other set accepts every `w` (the AW catalog clamps,
    /// `CFBuffer::nearestWNdx`).
    fn admits(&self, w_lambda: f64) -> bool {
        let _ = w_lambda;
        true
    }

    /// Whether the weight (sensitivity) image receives the image-side
    /// correction. `AWProjectFT::getWeightImage` divides its average PB by
    /// the sampling sinc as `getImage` does; `MosaicFT` publishes the
    /// transform of its gridded weight functions as `skyCoverage_p` with
    /// no correction at all, while its `getImage` divides the data and PSF
    /// by the sinc.
    fn corrects_weight_image(&self) -> bool {
        true
    }

    /// Whether the weight (sensitivity) image is the magnitude of the
    /// polarization-combined complex transform rather than its real part.
    /// AW sensitivity keeps the magnitude of the polarization combination.
    /// This preserves an odd Taylor moment Σ W·s·K even when its signed
    /// value is negative. CASA's `makeWBSensitivityImage` loses the computed
    /// polarization average for a multi-correlation grid (see CASA bugs).
    fn weight_image_magnitude(&self) -> bool {
        false
    }

    /// Whether this kernel set is the canonical CASA `7×7`,
    /// `oversampling = 100` prolate-spheroidal set ([`crate::Spheroidal`])
    /// whose taps match [`crate::SpheroidalSvd`].
    ///
    /// Backends that accelerate gridding or model gathers with precomputed
    /// Spheroidal SVD tables MUST check this method rather than inferring
    /// Spheroidal identity from tap shape alone.
    fn is_canonical_spheroidal(&self) -> bool {
        false
    }

    /// Whether every cell this set lends is a scalar (`mueller_planes == 1`),
    /// oversampling-4 (`oversampling == 4`), odd-support dense complex kernel
    /// whose taps are exact 4-quadrant reflections `K(±px, ±py) = Q(|px|, |py|)`
    /// of its positive quadrant ([`crate::WPlanes`] with more than one plane).
    ///
    /// Device backends may pack each cell into de-interleaved
    /// `16 × (hx + 1) × (hy + 1)` quarter-planes without scanning its taps.
    fn is_quadrant_symmetric_os4(&self) -> bool {
        false
    }

    /// Total device tap bytes of the compressed `16 × (hx + 1) × (hy + 1)`
    /// quarter-plane layout across every distinct cell counted by
    /// [`Self::tap_footprint`], when [`Self::is_quadrant_symmetric_os4`] holds.
    fn quadrant_os4_tap_bytes(&self) -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(value: f32) -> Arc<DenseCell> {
        let taps = vec![Complex32::new(value, 0.0); 9].into_boxed_slice();
        Arc::new(DenseCell::new(taps, [1, 1], 2, 1))
    }

    /// #773 review: a hold releases the cell it parks before it fetches
    /// another, for another key or another slot, so beside a fetch it keeps
    /// nothing alive; and a repeated key in its slot lends the parked cell
    /// without fetching.
    #[test]
    fn a_hold_releases_its_cell_before_it_fetches_another() {
        let mut hold = CellHold::new();
        let key = |group| CfKey::new(group, 0);
        let first = cell(1.0);
        let mut parked = Arc::downgrade(&first);
        let _ = hold.lend_keyed(key(0), 0, move || first);
        let _ = hold.lend_keyed(key(0), 0, || panic!("a parked key fetched again"));
        assert!(parked.upgrade().is_some(), "the hold parks the cell");
        for (group, slot) in [(1, 0), (1, 2), (2, 2)] {
            let before = parked.clone();
            let next = cell(f32::from(group));
            parked = Arc::downgrade(&next);
            let _ = hold.lend_keyed(key(group), slot, move || {
                assert!(
                    before.upgrade().is_none(),
                    "the parked cell is alive while slot {slot} fetches group {group}"
                );
                next
            });
            assert!(parked.upgrade().is_some(), "the hold parks group {group}");
        }
    }
}
