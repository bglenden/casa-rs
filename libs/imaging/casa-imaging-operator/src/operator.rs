// SPDX-License-Identifier: LGPL-3.0-or-later
//! The measurement operator: `A = Degrid ∘ Fft ∘ Correction ∘ PolBasis⁻¹ ∘
//! ModelPrescale` and `A* = PolBasis ∘ Correction ∘ Fft⁻¹ ∘ Grid`.

use ndarray::Array2;
use num_complex::{Complex, Complex64};

use crate::accumulator::{
    AccumulatorLayout, GridAccumulator, GridDomain, GridPrecision, GridScalar, GridStorage, Mode,
    ModeSet, PlaneRange, Tile,
};
use crate::backend::{ModelPlaneGrids, PlaneCells, PreparedModelGrids};
use crate::convolution::{CellHold, ConvolutionFunctionSet, HermitianSymmetry, ImageCorrection};
use crate::error::OperatorError;
use crate::fft::PlaneFft;
use crate::geometry::{CellLocation, GridGeometry};
use crate::half_plane::{RealPlaneFft, half_plane_anchor_row};
use crate::polarization::{PolarizationRouting, SumwtSource};
use crate::runner::{SerialRunner, TaskRunner};
use crate::sample::Placement;

/// Frequency-domain model basis.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Basis {
    /// One plane shared across frequency.
    Constant,
    /// One independent plane per output channel.
    ChannelLocal {
        /// Number of output channels.
        planes: u32,
    },
    /// Taylor polynomial in `(ν − ν₀)/ν₀` on one plane.
    Taylor {
        /// Number of Taylor terms.
        terms: u32,
        /// Reference frequency `ν₀` in Hz.
        reference_hz: f64,
    },
}

impl Basis {
    /// Grid planes.
    #[must_use]
    pub const fn planes(self) -> u32 {
        match self {
            Self::Constant | Self::Taylor { .. } => 1,
            Self::ChannelLocal { planes } => planes,
        }
    }

    /// Data (residual) terms per plane.
    #[must_use]
    pub const fn data_terms(self) -> usize {
        match self {
            Self::Constant | Self::ChannelLocal { .. } => 1,
            Self::Taylor { terms, .. } => terms as usize,
        }
    }

    /// PSF terms per plane: `2·N_t − 1` for a Taylor basis.
    #[must_use]
    pub const fn psf_terms(self) -> usize {
        2 * self.data_terms() - 1
    }

    /// The Taylor expansion variable `(ν − ν₀)/ν₀` at `freq_hz`; 0 for
    /// other bases.
    ///
    /// CASA's `MultiTermFTNew` narrows each channel frequency to `Float`
    /// before forming the variable against its `Double` reference frequency,
    /// for both gridding weights and model prediction (#980).
    #[must_use]
    pub fn spectral(self, freq_hz: f64) -> f32 {
        match self {
            Self::Taylor { reference_hz, .. } => {
                let freq_hz = f64::from(freq_hz as f32);
                ((freq_hz - reference_hz) / reference_hz) as f32
            }
            Self::Constant | Self::ChannelLocal { .. } => 0.0,
        }
    }
}

/// Model coefficient images for a range of planes, in requested
/// polarization coordinates.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelImages {
    /// Grid plane of `planes[0]`.
    pub first_plane: u32,
    /// One entry per plane.
    pub planes: Vec<ModelPlane>,
}

/// Model images of one plane: `images[term * pols + pol]`, each `[y][x]`
/// over the image extent.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelPlane {
    /// Term-major, polarization-minor images.
    pub images: Vec<Array2<f32>>,
}

/// Image-domain factor applied to the model before correction (the primary
/// beam when the product contract is `flatnoise`).
#[derive(Clone, Copy, Debug)]
pub enum ModelPrescale<'a> {
    /// No factor.
    Unit,
    /// One `[y][x]` factor per model plane, shared by every term and polarization.
    Planes(&'a [Array2<f32>]),
    /// One `[y][x]` factor per model plane and grid polarization, in plane-major
    /// order. Apply after converting the requested Stokes or receptor planes.
    GridPlanes(&'a [Array2<f32>]),
}

#[derive(Clone, Copy)]
pub(crate) enum ModelPlanePrescale<'a> {
    Shared(Option<&'a Array2<f32>>),
    ByGridPol(&'a [Array2<f32>]),
}

/// Unnormalised image-domain results of one accumulator, in requested
/// polarization coordinates.
///
/// Images are `[y][x]` over the image extent and indexed term-major:
/// `data[term * pols + pol]` over `data_terms`, `psf[term * pols + pol]`
/// over `psf_terms`, `weight[pol]`. A mode the accumulator did not hold
/// leaves its vector empty. The accessors do the indexing.
#[derive(Clone, Debug, PartialEq)]
pub struct NormalImages {
    /// Grid plane of `planes[0]`.
    pub first_plane: u32,
    /// Requested polarizations per term.
    pub pols: usize,
    /// Data terms per plane; 0 when the data mode was not accumulated.
    pub data_terms: usize,
    /// PSF terms per plane; 0 when the PSF mode was not accumulated.
    pub psf_terms: usize,
    /// One entry per accumulated plane.
    pub planes: Vec<NormalPlane>,
}

/// Images of one plane with one `sumwt` per image.
#[derive(Clone, Debug, PartialEq)]
pub struct NormalPlane {
    /// Dirty or residual images, `[term][pol]`.
    pub data: Vec<Array2<f32>>,
    /// Point-spread-function images, `[term][pol]`.
    pub psf: Vec<Array2<f32>>,
    /// Sensitivity images, one per polarization.
    pub weight: Vec<Array2<f32>>,
    /// One `sumwt` per image, in the order `data`, `psf`, `weight`. A
    /// requested Stokes plane carries grid plane 0's `sumwt` (CASA
    /// `ToStokesSumWt`). Zero from an accumulator made
    /// [`GridAccumulator::without_weight_sums`].
    pub sumwt: Vec<f64>,
}

impl NormalImages {
    /// Data image `(term, pol)` of `plane`.
    #[must_use]
    pub fn data(&self, plane: usize, term: usize, pol: usize) -> &Array2<f32> {
        &self.planes[plane].data[term * self.pols + pol]
    }

    /// PSF image `(term, pol)` of `plane`.
    #[must_use]
    pub fn psf(&self, plane: usize, term: usize, pol: usize) -> &Array2<f32> {
        &self.planes[plane].psf[term * self.pols + pol]
    }

    /// Weight image `(term, pol)` of `plane`, when the weight mode was
    /// accumulated: the term's spectral moment Σ W·s^term of the weight
    /// kernel, one per PSF term (`MultiTermFTNew`).
    #[must_use]
    pub fn weight(&self, plane: usize, term: usize, pol: usize) -> Option<&Array2<f32>> {
        self.planes[plane].weight.get(term * self.pols + pol)
    }

    /// `sumwt` of data image `(term, pol)` of `plane`.
    #[must_use]
    pub fn data_sumwt(&self, plane: usize, term: usize, pol: usize) -> f64 {
        self.planes[plane].sumwt[term * self.pols + pol]
    }

    /// `sumwt` of PSF image `(term, pol)` of `plane`.
    #[must_use]
    pub fn psf_sumwt(&self, plane: usize, term: usize, pol: usize) -> f64 {
        let plane = &self.planes[plane];
        plane.sumwt[plane.data.len() + term * self.pols + pol]
    }

    /// `sumwt` of weight image `(term, pol)` of `plane`.
    #[must_use]
    pub fn weight_sumwt(&self, plane: usize, term: usize, pol: usize) -> f64 {
        let plane = &self.planes[plane];
        plane.sumwt[plane.data.len() + plane.psf.len() + term * self.pols + pol]
    }
}

/// The measurement operator for one geometry, basis, polarization routing,
/// kernel set and precision.
pub struct MeasurementOperator {
    geometry: GridGeometry,
    basis: Basis,
    polarization: PolarizationRouting,
    cf: Box<dyn ConvolutionFunctionSet>,
    precision: GridPrecision,
}

impl MeasurementOperator {
    /// Assemble an operator. The kernel set's routing must match
    /// `polarization` and its correction the padded grid.
    #[must_use]
    pub fn new(
        geometry: GridGeometry,
        basis: Basis,
        polarization: PolarizationRouting,
        cf: Box<dyn ConvolutionFunctionSet>,
        precision: GridPrecision,
    ) -> Self {
        let mueller = cf.mueller();
        assert_eq!(
            mueller.visibility_pols(),
            polarization.correlations().len(),
            "kernel set routing must cover the selected correlations"
        );
        assert_eq!(
            mueller.grid_pols(),
            polarization.grid_pols(),
            "kernel set routing must cover the grid polarizations"
        );
        let correction = cf.image_correction();
        let [nx, ny] = geometry.grid_shape();
        assert_eq!(
            correction.x().len(),
            nx,
            "correction x axis must span the grid"
        );
        assert_eq!(
            correction.y().len(),
            ny,
            "correction y axis must span the grid"
        );
        assert_eq!(
            (correction.model_x().len(), correction.model_y().len()),
            (nx, ny),
            "model-side correction must span the grid"
        );
        Self {
            geometry,
            basis,
            polarization,
            cf,
            precision,
        }
    }

    /// The grid geometry.
    #[must_use]
    pub const fn geometry(&self) -> &GridGeometry {
        &self.geometry
    }

    /// The model basis.
    #[must_use]
    pub const fn basis(&self) -> Basis {
        self.basis
    }

    /// The polarization routing.
    #[must_use]
    pub const fn polarization(&self) -> &PolarizationRouting {
        &self.polarization
    }

    /// The kernel set.
    #[must_use]
    pub fn cf(&self) -> &dyn ConvolutionFunctionSet {
        self.cf.as_ref()
    }

    /// The grid precision.
    #[must_use]
    pub const fn precision(&self) -> GridPrecision {
        self.precision
    }

    /// The kernel norm a prediction of `placement`'s visibility
    /// polarization `vpol` is divided by: the sum, over the Mueller planes
    /// the forward table routes to `vpol`, of the taps at the sample's fine
    /// offset conjugated for `w ≤ 0` (`accumulateFromGrid.inc` sums the
    /// taps it multiplies the grid by), without the pointing ramp. `sumwt`
    /// accumulates `W · |norm|` of the cells the adjoint routes. Where the
    /// two directions route the same cells (every set but AW, whose
    /// forward tables are not a swap of its adjoint ones), the operator
    /// pair is adjoint once each sample's data are divided by the
    /// conjugate norm.
    #[must_use]
    pub fn prediction_norm(&self, placement: &Placement, vpol: usize) -> Complex64 {
        let mut hold = CellHold::new();
        let taps = self.cf.prediction_taps(placement.cf, &mut hold);
        let location = self
            .geometry
            .locate(placement.u, placement.v, taps.oversampling());
        let w_positive = placement.prediction_w_positive;
        let conjugate = self.cf.prediction_conjugates(placement.cf, w_positive);
        self.cf
            .mueller()
            .table(w_positive, true)
            .iter()
            .filter_map(|row| row[vpol])
            .map(|mueller| crate::cpu::kernel::norm(&taps, location, mueller, !conjugate))
            .sum()
    }

    /// Whether `modes` may accumulate or predict on Hermitian half-plane
    /// grids with real FFTs (excludes non-conjugate cross-hand requests,
    /// polarized/squint Mueller tables with cross-hand pairs, legacy rotated
    /// pointings, AW weight-magnitude passes and grids too small for the
    /// half-plane halo).
    #[must_use]
    pub fn supports_half_plane(&self, modes: ModeSet) -> bool {
        if self.cf.hermitian_symmetry() == HermitianSymmetry::None
            || (modes.weight && self.cf.weight_image_magnitude())
        {
            return false;
        }
        let Some(partner) = self.polarization.conj_partner() else {
            return false;
        };
        if self.polarization.has_cross_hand_conjugation()
            && (!self.cf.mueller().is_scalar() || self.cf.mueller().conj_partner() != partner)
        {
            return false;
        }
        let nx = self.geometry.grid_shape()[0];
        nx / 2 + usize::from(self.cf.max_half_support()[0]) + 1 < nx
    }

    /// Anchor grid row on the Hermitian half-plane after reflecting samples
    /// with `x < nx / 2` across `(nx / 2, ny / 2)`.
    #[must_use]
    pub fn half_plane_anchor_row(&self, location: CellLocation) -> usize {
        half_plane_anchor_row(location, self.geometry.grid_shape())
    }

    /// The layout of an accumulator holding `modes` over `planes`, covering
    /// `tile` or the whole grid.
    ///
    /// A planner charges `layout.bytes(precision)` for the pass it intends
    /// to run before anything is allocated; the runtime then allocates
    /// exactly that layout with [`MeasurementOperator::accumulator`].
    #[must_use]
    pub fn accumulator_layout(
        &self,
        planes: PlaneRange,
        tile: Option<Tile>,
        modes: ModeSet,
    ) -> AccumulatorLayout {
        assert!(
            planes.end <= self.basis.planes(),
            "plane range exceeds the basis"
        );
        AccumulatorLayout::new(
            self.geometry.clone(),
            planes,
            self.polarization.grid_pols(),
            modes,
            self.basis.data_terms(),
            self.basis.psf_terms(),
            tile,
        )
    }

    /// Hermitian half-plane layout holding `modes` over `planes`, covering
    /// `tile` or the whole half-plane domain `[nx / 2 - halo_x, nx] × [0, ny]`.
    #[must_use]
    pub fn accumulator_layout_half_plane(
        &self,
        planes: PlaneRange,
        tile: Option<Tile>,
        modes: ModeSet,
    ) -> AccumulatorLayout {
        assert!(
            planes.end <= self.basis.planes(),
            "plane range exceeds the basis"
        );
        let halo_x = usize::from(self.cf.max_half_support()[0]);
        AccumulatorLayout::new_half_plane(
            self.geometry.clone(),
            planes,
            self.polarization.grid_pols(),
            modes,
            self.basis.data_terms(),
            self.basis.psf_terms(),
            halo_x,
            tile,
        )
    }

    /// A zeroed accumulator with [`MeasurementOperator::accumulator_layout`]'s
    /// layout at the operator's precision.
    #[must_use]
    pub fn accumulator(
        &self,
        planes: PlaneRange,
        tile: Option<Tile>,
        modes: ModeSet,
    ) -> GridAccumulator {
        GridAccumulator::new(self.accumulator_layout(planes, tile, modes), self.precision)
    }

    /// A zeroed Hermitian half-plane accumulator with
    /// [`MeasurementOperator::accumulator_layout_half_plane`]'s layout at the
    /// operator's precision.
    #[must_use]
    pub fn accumulator_half_plane(
        &self,
        planes: PlaneRange,
        tile: Option<Tile>,
        modes: ModeSet,
    ) -> GridAccumulator {
        GridAccumulator::new(
            self.accumulator_layout_half_plane(planes, tile, modes),
            self.precision,
        )
    }

    /// Prepare `model` for degridding: expand requested polarizations to
    /// grid planes, multiply by `prescale` and the correction, embed in the
    /// padded grid and transform forward. This is
    /// [`Self::empty_model_grids`] for the model's planes, each then filled
    /// by [`Self::fill_model_plane`] in turn.
    pub fn prepare_model(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
    ) -> Result<PreparedModelGrids, OperatorError> {
        self.prepare_model_with(model, prescale, &SerialRunner)
    }

    /// Prepare `model` for degridding, running independent `(plane, pol, term)`
    /// forward FFTs through `runner`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] when inputs or planes do not match
    /// the operator, or [`OperatorError::Fft`] on a transform failure.
    pub fn prepare_model_with(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        runner: &impl TaskRunner,
    ) -> Result<PreparedModelGrids, OperatorError> {
        self.prepare_model_with_correction_and_runner(
            model,
            prescale,
            self.cf.image_correction(),
            runner,
        )
    }

    /// Transform `model` into Hermitian half-plane grids via forward real
    /// FFTs for degridding when [`Self::supports_half_plane`] holds for
    /// [`ModeSet::DATA`].
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] if half-plane grids are not
    /// supported or if `model` dimensions do not match the operator.
    pub fn prepare_model_half_plane(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
    ) -> Result<PreparedModelGrids, OperatorError> {
        self.prepare_model_half_plane_with(model, prescale, &SerialRunner)
    }

    /// Transform `model` into Hermitian half-plane grids, running independent
    /// `(plane, pol, term)` forward real FFTs through `runner`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] if half-plane grids are not
    /// supported or `model` dimensions do not match, or [`OperatorError::Fft`]
    /// on a transform failure.
    pub fn prepare_model_half_plane_with(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        runner: &impl TaskRunner,
    ) -> Result<PreparedModelGrids, OperatorError> {
        self.prepare_model_half_plane_with_runner(model, prescale, runner)
    }

    /// Transform the model with a supplied grid correction. This lets a
    /// virtual-model writer prepare a portable grid before loading the
    /// visibility-dependent convolution for the reader.
    ///
    /// # Errors
    /// The correction does not cover the grid, or [`Self::prepare_model`]
    /// cannot prepare the model images.
    pub fn prepare_model_with_correction(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        correction: &ImageCorrection,
    ) -> Result<PreparedModelGrids, OperatorError> {
        self.prepare_model_with_correction_and_runner(model, prescale, correction, &SerialRunner)
    }

    pub(crate) fn validate_model_inputs(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        correction: &ImageCorrection,
    ) -> Result<u32, OperatorError> {
        let [nx, ny] = self.geometry.grid_shape();
        if correction.model_x().len() != nx || correction.model_y().len() != ny {
            return Err(OperatorError::ModelShape {
                reason: "the model correction does not match the grid shape",
            });
        }
        let planes = u32::try_from(model.planes.len())
            .ok()
            .and_then(|count| model.first_plane.checked_add(count))
            .ok_or(OperatorError::ModelShape {
                reason: "plane range exceeds the basis",
            })?;
        if let ModelPrescale::Planes(factors) = prescale
            && factors.len() != model.planes.len()
        {
            return Err(OperatorError::ModelShape {
                reason: "one prescale image per model plane",
            });
        }
        let grid_pols = self.polarization.grid_pols();
        if let ModelPrescale::GridPlanes(factors) = prescale
            && model.planes.len().checked_mul(grid_pols) != Some(factors.len())
        {
            return Err(OperatorError::ModelShape {
                reason: "one prescale image per model plane and grid polarization",
            });
        }
        Ok(planes)
    }

    /// Zeroed model grids for `planes`, in the operator's precision, whose
    /// planes [`Self::fill_model_plane`] fills one at a time
    /// ([`PreparedModelGrids::planes_mut`]). They hold
    /// [`PreparedModelGrids::bytes`], which a caller admits before it calls
    /// this.
    ///
    /// # Errors
    ///
    /// [`OperatorError::ModelShape`] when `planes` reaches past the basis.
    pub fn empty_model_grids(
        &self,
        planes: PlaneRange,
    ) -> Result<PreparedModelGrids, OperatorError> {
        if planes.end > self.basis.planes() {
            return Err(OperatorError::ModelShape {
                reason: "plane range exceeds the basis",
            });
        }
        let layout = self.model_layout(planes);
        let storage = GridStorage::zeros(self.precision, layout.cells());
        Ok(PreparedModelGrids::new(layout, storage))
    }

    /// Zeroed Hermitian half-plane model grids for `planes` in the
    /// operator's precision.
    ///
    /// # Errors
    ///
    /// [`OperatorError::ModelShape`] when the operator does not support
    /// half-plane gridding for data or `planes` reaches past the basis.
    pub fn empty_model_grids_half_plane(
        &self,
        planes: PlaneRange,
    ) -> Result<PreparedModelGrids, OperatorError> {
        if !self.supports_half_plane(ModeSet::DATA) {
            return Err(OperatorError::ModelShape {
                reason: "operator does not support half-plane model grids",
            });
        }
        if planes.end > self.basis.planes() {
            return Err(OperatorError::ModelShape {
                reason: "plane range exceeds the basis",
            });
        }
        let layout = self.model_layout_half_plane(planes);
        let storage = GridStorage::zeros(self.precision, layout.cells());
        Ok(PreparedModelGrids::new(layout, storage))
    }

    /// The layout of model grids over `planes`: the data terms of every
    /// grid polarization over the whole grid.
    fn model_layout(&self, planes: PlaneRange) -> AccumulatorLayout {
        AccumulatorLayout::new(
            self.geometry.clone(),
            planes,
            self.polarization.grid_pols(),
            ModeSet::DATA,
            self.basis.data_terms(),
            self.basis.psf_terms(),
            None,
        )
    }

    fn model_layout_half_plane(&self, planes: PlaneRange) -> AccumulatorLayout {
        AccumulatorLayout::new_half_plane(
            self.geometry.clone(),
            planes,
            self.polarization.grid_pols(),
            ModeSet::DATA,
            self.basis.data_terms(),
            self.basis.psf_terms(),
            usize::from(self.cf.max_half_support()[0]),
            None,
        )
    }

    /// Fill one plane's model grids `grids` from that plane's model images
    /// `plane` (term-major, polarization-minor, as [`ModelPlane`] holds
    /// them): expand the requested polarizations to grid polarizations,
    /// multiply by the plane's `prescale` and the correction, embed in the
    /// padded grid and transform forward, as [`Self::prepare_model`] does
    /// for each plane. Everything the grids held before is replaced.
    ///
    /// # Errors
    ///
    /// [`OperatorError::ModelShape`] when the images or the prescale are
    /// not of the image extent, when `plane` has another number of images
    /// than terms × requested polarizations, or when `grids` were made for
    /// another operator's grid, polarizations, terms or precision; a
    /// transform failure.
    pub fn fill_model_plane(
        &self,
        plane: &ModelPlane,
        prescale: Option<&Array2<f32>>,
        grids: ModelPlaneGrids<'_>,
    ) -> Result<(), OperatorError> {
        self.fill_model_plane_corrected(
            plane,
            ModelPlanePrescale::Shared(prescale),
            grids,
            self.cf.image_correction(),
        )
    }

    pub(crate) fn validate_plane_inputs(
        &self,
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
    ) -> Result<(), OperatorError> {
        let terms = self.basis.data_terms();
        let requested = self.polarization.requested().len();
        let image_shape = self.geometry.image().shape;
        let expected = [image_shape[1], image_shape[0]];
        if plane.images.len() != terms * requested {
            return Err(OperatorError::ModelShape {
                reason: "images per plane must be terms × requested polarizations",
            });
        }
        if plane.images.iter().any(|image| image.shape() != expected) {
            return Err(OperatorError::ModelShape {
                reason: "image shape must be [ny, nx] of the image extent",
            });
        }
        let shape_matches = match prescale {
            ModelPlanePrescale::Shared(factor) => {
                factor.is_none_or(|factor| factor.shape() == expected)
            }
            ModelPlanePrescale::ByGridPol(factors) => {
                factors.iter().all(|factor| factor.shape() == expected)
            }
        };
        if !shape_matches {
            return Err(OperatorError::ModelShape {
                reason: "prescale image shape must be [ny, nx] of the image extent",
            });
        }
        Ok(())
    }

    pub(crate) fn validate_half_plane_prescale(
        &self,
        prescale: ModelPlanePrescale<'_>,
    ) -> Result<(), OperatorError> {
        if let ModelPlanePrescale::ByGridPol(factors) = prescale
            && let Some(partner) = self.polarization.conj_partner()
        {
            for gpol in 0..self.polarization.grid_pols() {
                let p = usize::from(partner[gpol]);
                if gpol < p && factors[gpol] != factors[p] {
                    return Err(OperatorError::ModelShape {
                        reason: "half-plane cross-hand model prescales must match across conjugate partners",
                    });
                }
            }
        }
        Ok(())
    }

    fn fill_model_plane_corrected(
        &self,
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        grids: ModelPlaneGrids<'_>,
        correction: &ImageCorrection,
    ) -> Result<(), OperatorError> {
        self.validate_plane_inputs(plane, prescale)?;
        let layout = grids.layout;
        match layout.domain() {
            GridDomain::Full => {
                if *layout != self.model_layout(layout.planes()) {
                    return Err(OperatorError::ModelShape {
                        reason: "the model grids were made for another operator",
                    });
                }
                match (grids.cells, self.precision) {
                    (PlaneCells::F32(cells), GridPrecision::F32) => {
                        self.fill_plane_cells(layout, plane, prescale, cells, correction)
                    }
                    (PlaneCells::F64(cells), GridPrecision::F64) => {
                        self.fill_plane_cells(layout, plane, prescale, cells, correction)
                    }
                    _ => Err(OperatorError::ModelShape {
                        reason: "the model grids were made for another operator",
                    }),
                }
            }
            GridDomain::HalfPlane { halo_x } => {
                if *layout != self.model_layout_half_plane(layout.planes()) {
                    return Err(OperatorError::ModelShape {
                        reason: "the model grids were made for another operator",
                    });
                }
                self.validate_half_plane_prescale(prescale)?;
                match (grids.cells, self.precision) {
                    (PlaneCells::F32(cells), GridPrecision::F32) => {
                        let mut fft = RealPlaneFft::<f32>::new(
                            self.geometry.grid_shape(),
                            self.measured_fft(),
                        )?;
                        let mut work = vec![Complex::default(); fft.spectrum_len()];
                        let mut work_im = if self.polarization.has_cross_hand_conjugation() {
                            vec![Complex::default(); fft.spectrum_len()]
                        } else {
                            Vec::new()
                        };
                        self.fill_plane_cells_half_plane_with(
                            &mut fft,
                            &mut work,
                            &mut work_im,
                            layout,
                            plane,
                            prescale,
                            cells,
                            correction,
                            halo_x,
                        )
                    }
                    (PlaneCells::F64(cells), GridPrecision::F64) => {
                        let mut fft = RealPlaneFft::<f64>::new(
                            self.geometry.grid_shape(),
                            self.measured_fft(),
                        )?;
                        let mut work = vec![Complex::default(); fft.spectrum_len()];
                        let mut work_im = if self.polarization.has_cross_hand_conjugation() {
                            vec![Complex::default(); fft.spectrum_len()]
                        } else {
                            Vec::new()
                        };
                        self.fill_plane_cells_half_plane_with(
                            &mut fft,
                            &mut work,
                            &mut work_im,
                            layout,
                            plane,
                            prescale,
                            cells,
                            correction,
                            halo_x,
                        )
                    }
                    _ => Err(OperatorError::ModelShape {
                        reason: "the model grids were made for another operator",
                    }),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn fill_plane_cells_half_plane_with<T: GridScalar>(
        &self,
        fft: &mut RealPlaneFft<T>,
        work: &mut [Complex<T>],
        work_im: &mut [Complex<T>],
        layout: &AccumulatorLayout,
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        cells: &mut [Complex<T>],
        correction: &ImageCorrection,
        halo_x: usize,
    ) -> Result<(), OperatorError> {
        let partner = self.polarization.conj_partner().unwrap_or([0, 1, 2, 3]);
        let block_cells = layout.block_cells();
        for term in 0..layout.terms() {
            for (gpol, &partner_u8) in partner.iter().enumerate().take(layout.pols()) {
                let p = usize::from(partner_u8);
                if p == gpol {
                    let offset = layout.block_offset(0, gpol, term);
                    let half_grid = &mut cells[offset..offset + block_cells];
                    self.fill_half_model_block(
                        fft,
                        work,
                        plane,
                        prescale,
                        correction,
                        (gpol, term),
                        half_grid,
                        halo_x,
                    )?;
                } else if gpol < p {
                    let off_g = layout.block_offset(0, gpol, term);
                    let off_p = layout.block_offset(0, p, term);
                    let (head, tail) = cells.split_at_mut(off_p);
                    let half_g = &mut head[off_g..off_g + block_cells];
                    let half_p = &mut tail[..block_cells];
                    self.fill_half_model_pair(
                        fft,
                        work,
                        work_im,
                        plane,
                        prescale,
                        correction,
                        (gpol, term),
                        half_g,
                        half_p,
                        halo_x,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// [`Self::fill_model_plane`] on the plane's `[pol][term][y][x]` cells.
    fn fill_plane_cells<T: GridScalar>(
        &self,
        layout: &AccumulatorLayout,
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        cells: &mut [Complex<T>],
        correction: &ImageCorrection,
    ) -> Result<(), OperatorError> {
        let mut fft = PlaneFft::<T>::new(self.geometry.grid_shape(), self.measured_fft())?;
        for term in 0..layout.terms() {
            for gpol in 0..layout.pols() {
                let offset = layout.block_offset(0, gpol, term);
                let grid = &mut cells[offset..offset + layout.block_cells()];
                self.fill_full_model_block(
                    &mut fft, plane, prescale, correction, gpol, term, grid, true,
                )?;
            }
        }
        Ok(())
    }

    /// Transform an accumulator to unnormalised images: inverse FFT,
    /// correction, crop to the image extent and conversion to the requested
    /// polarization coordinates, with `sumwt` per image.
    ///
    /// The accumulator must cover the whole grid; merge tiles first.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::TiledAccumulator`] when `acc` covers a sub-tile,
    /// or [`OperatorError::Fft`] when planning or execution fails.
    pub fn finish(&self, acc: GridAccumulator) -> Result<NormalImages, OperatorError> {
        self.finish_with(acc, &SerialRunner)
    }

    /// Transform an accumulator to unnormalised images, running independent
    /// inverse FFTs, image cropping and polarization conversion across `runner`.
    ///
    /// The accumulator must cover the whole grid; merge tiles first.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::TiledAccumulator`] when `acc` covers a sub-tile,
    /// or [`OperatorError::Fft`] when planning or execution fails.
    pub fn finish_with(
        &self,
        acc: GridAccumulator,
        runner: &impl TaskRunner,
    ) -> Result<NormalImages, OperatorError> {
        if !acc.layout().is_full_grid() {
            return Err(OperatorError::TiledAccumulator);
        }
        match (acc.precision(), acc.layout().domain()) {
            (GridPrecision::F32, GridDomain::Full) => self.finish_planes_with::<f32>(acc, runner),
            (GridPrecision::F64, GridDomain::Full) => self.finish_planes_with::<f64>(acc, runner),
            (GridPrecision::F32, GridDomain::HalfPlane { halo_x }) => {
                self.finish_planes_half_plane_with::<f32>(&acc, halo_x, runner)
            }
            (GridPrecision::F64, GridDomain::HalfPlane { halo_x }) => {
                self.finish_planes_half_plane_with::<f64>(&acc, halo_x, runner)
            }
        }
    }

    /// `MultiTermFTNew::finalizeToSkyNew` gives every Stokes plane of a Taylor
    /// term the first gridded correlation's sum (`ToStokesSumWt` without
    /// coordinates), where a single-term gridder pairs the correlations each
    /// Stokes plane is formed from.
    pub(crate) fn plane_sumwt(
        &self,
        acc: &GridAccumulator,
        plane_local: usize,
        pol: usize,
        term: usize,
    ) -> f64 {
        let source = match self.basis {
            Basis::Taylor { .. } => SumwtSource::Plane(0),
            Basis::Constant | Basis::ChannelLocal { .. } => self.polarization.sumwt_source(pol),
        };
        source.sumwt(|gpol| acc.sumwt_at(plane_local, gpol, term))
    }

    /// Small channel-local cubes use estimated planning, as constant and
    /// Taylor operators do: measuring a plan dominates their first pass.
    /// Cubes with more than four planes retain measured planning so its
    /// setup can be amortized over their transforms.
    pub(crate) const fn measured_fft(&self) -> bool {
        matches!(self.basis, Basis::ChannelLocal { planes } if planes > 4)
    }

    /// Polarization basis conversion of cropped real half-plane transforms into
    /// requested plane `pol`.
    ///
    /// For self-conjugate grid polarizations (`partner[g] == g`), `gpol_images[g]`
    /// holds `Re(IFFT(G_g))` and is weighted by `coeff.re`. For conjugate pairs
    /// `(g, p)` (`g < p`), `gpol_images[g]` holds the `Plus` transform
    /// `Re(IFFT(0.5*(G_g + G_p)))` weighted by `2 * coeff.re`, and `gpol_images[p]`
    /// holds the `Minus` transform `Re(IFFT(-0.5i*(G_g - G_p)))` weighted by
    /// `-2 * coeff.im`.
    pub(crate) fn requested_real_image(
        &self,
        pol: usize,
        gpol_images: &[Vec<f64>],
        mode: Mode,
    ) -> Array2<f32> {
        let [width, height] = self.geometry.image().shape;
        let mut image = Array2::<f32>::zeros((height, width));
        let partner = self.polarization.conj_partner().unwrap_or([0, 1, 2, 3]);
        let mut coefficients = Vec::with_capacity(gpol_images.len());
        for (gpol, grid_image) in gpol_images.iter().enumerate() {
            let p = usize::from(partner[gpol]);
            let coeff = match mode {
                Mode::Data => self.polarization.to_requested(pol, gpol),
                Mode::Psf | Mode::Weight => self.polarization.to_requested_psf(pol, gpol),
            };
            let weight = if p == gpol {
                coeff.re
            } else if gpol < p {
                2.0 * coeff.re
            } else {
                // `gpol_images[p]` holds the `Minus` image of pair `(partner, gpol)`.
                let base = match mode {
                    Mode::Data => self.polarization.to_requested(pol, p),
                    Mode::Psf | Mode::Weight => self.polarization.to_requested_psf(pol, p),
                };
                -2.0 * base.im
            };
            if weight != 0.0 {
                coefficients.push((weight, grid_image));
            }
        }
        let magnitude = mode == Mode::Weight && self.cf.weight_image_magnitude();
        debug_assert!(
            !magnitude,
            "weight magnitude images require full complex grids"
        );
        for (index, target) in image.iter_mut().enumerate() {
            let value = coefficients
                .iter()
                .map(|(coefficient, grid_image)| coefficient * grid_image[index])
                .sum::<f64>();
            *target = if magnitude { value.abs() } else { value } as f32;
        }
        image
    }
}

pub(crate) fn plane_prescale<'a>(
    prescale: ModelPrescale<'a>,
    index: usize,
    grid_pols: usize,
) -> ModelPlanePrescale<'a> {
    match prescale {
        ModelPrescale::Unit => ModelPlanePrescale::Shared(None),
        ModelPrescale::Planes(factors) => ModelPlanePrescale::Shared(Some(&factors[index])),
        ModelPrescale::GridPlanes(factors) => {
            ModelPlanePrescale::ByGridPol(&factors[index * grid_pols..][..grid_pols])
        }
    }
}
