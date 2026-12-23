// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibility prediction from an external sky model, as CASA's simulator
//! tool predicts it (`sm.predict` with its default `GridFT`, with
//! `WProjectFT` after `setoptions(ftmachine='wproject')`, or with
//! `MosaicFTNew` after `setoptions(ftmachine='mosaic')`).
//!
//! CASA's `Simulator::predict` degrids the model through the FTMachine
//! `setoptions` chose ([`FtMachine`]):
//! - `GridFT`'s grid is padded by `setoptions(padding=…)`, 1.3 by default.
//!   `WProjectFT`'s is padded by 1, its constructor's default, and degrids
//!   through `wprojplanes` W-projection planes. `MosaicFTNew`'s is not
//!   padded, and degrids through the primary beams of each pair of dish
//!   classes, the pointing applied as a phase ramp on them.
//! - The tangent point is the direction of pixel `(nx/2, ny/2)`, whatever
//!   the image's reference pixel is (`FTMachine::initMaps`), and every row is
//!   rotated to it (`FTMachine::rotateUVW`).
//! - Each MeasurementSet channel takes the nearest model plane, with no
//!   frequency-frame conversion.
//! - `GridFT` and `MosaicFTNew` predict autocorrelations, as the model's
//!   zero spacing (their `usezero` is on); `WProjectFT` is built with
//!   `usezero` off and predicts them as zero.
//! - After `setvp(dovp=True)`, a `VPSkyJones` multiplies the model by the
//!   primary beam's power pattern in the image plane, centred on the
//!   pointing, except through `MosaicFTNew`, whose kernels carry the beams
//!   whatever `setvp` says (`SkyEquation::applySkyJones` skips machines
//!   named `MosaicFT…`).
//!
//! The model is prepared on the imaging measurement operator, one plane at
//! a time ([`SkyModel`] reads a plane, the beam multiplies it, the operator
//! transforms it into the plane's grids):
//! - the spheroidal or W-projection kernel set on a
//!   [`GridPadding::CasaComposite`] grid, or the mosaic set
//!   ([`MosaicRules::Simulator`]) on an unpadded one;
//! - a channel-local basis with nearest mapping, predicting
//!   autocorrelations through `GridFT` and `MosaicFTNew`;
//! - the beam, outside the mosaic machine, as the plane's prescale factor.
//!
//! The session predicts the rows it writes from the same preparation, in
//! blocks on the worker team; [`ModelPredictor`] predicts one row at a time
//! and is the reference the session is tested against.
//!
//! The model must contain Stokes I/Q/U/V, use a supported celestial reference
//! and use the axis order `simobserve`
//! writes.
//!
//! `setoptions(ftmachine='sd')` predicts total power instead, by sampling
//! the model in the image plane as CASA's `SDGrid` does, with no gridding
//! (`single_dish`).

mod beam;
mod components;
pub(crate) mod image_beam;
pub(crate) mod jones;
mod jones_mosaic;
mod model;
pub(crate) use model::PointingGeometry;
mod single_dish;

pub(crate) fn fixed_direction_frame(
    reference: casa_core::measures::direction::DirectionRef,
) -> bool {
    use casa_core::measures::direction::DirectionRef;
    matches!(
        reference,
        DirectionRef::J2000
            | DirectionRef::B1950
            | DirectionRef::B1950Vla
            | DirectionRef::GALACTIC
            | DirectionRef::ICRS
            | DirectionRef::SUPERGAL
            | DirectionRef::ECLIPTIC
    )
}

pub(crate) use beam::BeamPattern;
pub use beam::PrimaryBeam;
pub(crate) use components::{
    BeamContext, ComponentBeamConfig, ComponentPrediction, ComponentRefusal, ComponentTargets,
    ComponentWindow,
};
pub use model::SkyModel;
pub use single_dish::SingleDishKernel;
pub(crate) use single_dish::{SingleDishPointings, SingleDishPrediction, SingleDishWindow};

use casa_coordinates::CoordinateError;
use casa_core::Correlation;
use casa_images::ImageError;
use casa_imaging_operator::{
    Boxcar, ConvolutionFunctionSet, CpuBackend, GridGeometry, GridPadding, GridPrecision,
    ImageExtent, MeasurementOperator, ModeSet, ModelPlane, ModelPlaneGrids, MosaicPb, MosaicRules,
    MosaicWindow, NativeRow, OperatorError, PaddingFactor, PlaneRange, PolarizationRouting,
    PredictionScratch, PreparedModelGrids, RowContext, RowFlags, RowWeights, SpectralAxis,
    SpectralKernel, SpectralResampler, Spheroidal, WPlaneCount, WPlanes,
};
use casa_imaging_runtime::pass::WorkerTeam;
use num_complex::Complex32;
use thiserror::Error;

/// A failure to read a sky model or to predict from it.
#[derive(Debug, Error)]
pub enum PredictError {
    /// The model image could not be read.
    #[error("model image {path}: {source}")]
    Image {
        /// The image path.
        path: String,
        /// The image error.
        #[source]
        source: ImageError,
    },
    /// A pixel could not be converted to a world coordinate, or back.
    #[error("model image coordinates: {0}")]
    Coordinates(#[from] CoordinateError),
    /// The model image has a shape or coordinate system this predictor does
    /// not support yet.
    #[error("unsupported model image: {0}")]
    UnsupportedModel(String),
    /// A model layout CASA's simulator refuses before prediction.
    #[error("invalid simulator model image: {0}")]
    InvalidModel(String),
    /// The measurement operator refused the model or a row.
    #[error(transparent)]
    Operator(#[from] OperatorError),
}

/// The FTMachine a prediction degrids through (`sm.setoptions(ftmachine=…)`,
/// `Simulator::createSkyEquation`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FtMachine {
    /// `GridFT` (`ftmachine='ft'`, the default): the spheroidal kernel on a
    /// grid padded by `setoptions(padding=…)`, predicting autocorrelations
    /// as the model's zero spacing.
    Grid(PaddingFactor),
    /// GridFT with CASA's nearest-pixel BOX kernel and sinc correction.
    GridBox(PaddingFactor),
    /// GridBoth's interferometric term: SF GridFT with autocorrelations disabled.
    Both(PaddingFactor),
    /// `WProjectFT` (`ftmachine='wproject'`) with `wprojplanes` planes, at
    /// least two, reaching `|w| = 0.25/|Δx|`. CASA's simulator builds it
    /// with its constructor's padding of 1, whatever `setoptions(padding=…)`
    /// says, and with `usezero` false, so autocorrelations predict zero.
    WProject(u32),
    /// `MosaicFTNew` with the heterogeneous-array beams of
    /// `TransformMachines/HetArrayConvFunc` (`ftmachine='mosaic'`): the
    /// primary beams of each dish pair convolved into the kernels, the
    /// pointing a phase ramp on them, on an unpadded grid, predicting
    /// autocorrelations (`usezero` true). The session builds its beams from
    /// the array's dish classes and the windows observed.
    Mosaic,
}

/// What the simulator's mosaic machine builds its kernels from: an Airy
/// dish per class of dish diameter (`HetArrayConvFunc::findAntennaSizes`)
/// and the spectral windows predicted.
#[derive(Clone, Debug)]
pub(crate) struct MosaicBeams {
    /// SimplePBConvFunc uses one common telescope beam for all antennas.
    pub(crate) common: bool,
    pub(crate) custom_pattern: Option<crate::session::voltage_patterns::BeamSource>,
    pub(crate) image_angles_rad: Vec<(u32, f64)>,
    /// One dish's Airy pattern per class, in class order.
    pub(crate) dishes: Vec<PrimaryBeam>,
    /// The windows of the scans predicted, every channel selected.
    pub(crate) windows: Vec<MosaicWindow>,
}

impl MosaicBeams {
    pub(crate) fn simple_screens(
        &self,
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
    ) -> Result<casa_imaging_operator::SimpleMosaicScreens, PredictError> {
        if let Some(image) = self.custom_pattern.as_ref().and_then(|beam| beam.image()) {
            return Ok(MosaicPb::simple_sampled_screens(
                geometry,
                polarization,
                &self.windows,
                |plane, side, increments, frequency, window, weight| {
                    let angle = self
                        .image_angles_rad
                        .iter()
                        .find(|v| v.0 == window)
                        .map_or(0., |v| v.1);
                    image.fill_mosaic_screen(plane, side, increments, frequency, angle, weight);
                    Ok(())
                },
            )?);
        }
        let pattern = self
            .custom_pattern
            .as_ref()
            .map(|beam| beam.pattern())
            .transpose()
            .map_err(|e| PredictError::UnsupportedModel(e.to_string()))?
            .unwrap_or_else(|| self.dishes[0].pattern());
        Ok(MosaicPb::simple_pattern_screens(
            geometry,
            polarization,
            &pattern,
            &self.windows,
        )?)
    }
}

/// The grid, polarization routing and spectral resampler of a model's
/// operator for one FTMachine, before its kernels are built: the session
/// admits the kernels from it ([`Self::geometry`]) and builds them in stages,
/// as imaging does; [`Self::kernels`] builds them in one.
pub(crate) struct ModelLayout {
    machine: FtMachine,
    geometry: GridGeometry,
    polarization: PolarizationRouting,
    spectral_axis: SpectralAxis,
    resampler: SpectralResampler,
    /// The model's frequency at spectral pixel 0, which sizes the mosaic
    /// screen (`PBMath1D::support`).
    image_frequency_hz: f64,
    /// The mosaic machine's beams; `None` for the others.
    beams: Option<MosaicBeams>,
}

impl ModelLayout {
    pub(crate) fn with_full_stokes(
        mut self,
        correlations: &[Correlation],
    ) -> Result<Self, PredictError> {
        use casa_imaging_model::PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
        self.polarization =
            PolarizationRouting::compile(correlations, &[StokesI, StokesQ, StokesU, StokesV])?;
        Ok(self)
    }
    /// The layout for `model` on rows with `correlations` through `machine`,
    /// with `beams` for [`FtMachine::Mosaic`] (the others ignore them).
    ///
    /// # Errors
    ///
    /// A geometry the grid cannot hold, correlations the model’s Stokes planes
    /// cannot feed, or the mosaic machine without beams.
    pub(crate) fn new(
        model: &SkyModel,
        correlations: &[Correlation],
        machine: FtMachine,
        beams: Option<MosaicBeams>,
    ) -> Result<Self, PredictError> {
        let [nx, ny] = model.shape();
        let padding = match machine {
            FtMachine::Grid(padding) | FtMachine::GridBox(padding) | FtMachine::Both(padding) => {
                GridPadding::CasaComposite(padding)
            }
            FtMachine::WProject(_) => GridPadding::CasaComposite(PaddingFactor::SIMULATOR_WPROJECT),
            FtMachine::Mosaic => GridPadding::None,
        };
        let beams = match machine {
            FtMachine::Mosaic => Some(beams.ok_or_else(|| {
                PredictError::UnsupportedModel(
                    "the mosaic machine needs the array's dish classes and windows".into(),
                )
            })?),
            FtMachine::Grid(_)
            | FtMachine::GridBox(_)
            | FtMachine::Both(_)
            | FtMachine::WProject(_) => None,
        };
        // The pointing ramp (`pixFieldDir`) is measured from pixel
        // `(nx/2, ny/2)`, the reference pixel here.
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [nx, ny],
                increment_rad: model.increment_rad,
                reference_pixel: [nx / 2, ny / 2],
            },
            padding,
        )?;
        let polarization = PolarizationRouting::compile(correlations, model.polarizations())?;
        let planes = u32::try_from(model.planes())
            .map_err(|_| PredictError::UnsupportedModel("too many model planes".into()))?;
        let axis = SpectralAxis::new(
            model.first_frequency_hz,
            model.frequency_increment_hz,
            planes,
        )?;
        let resampler = SpectralResampler::channel_local(axis.clone(), SpectralKernel::Nearest);
        let resampler = match machine {
            FtMachine::Grid(_) | FtMachine::GridBox(_) | FtMachine::Mosaic => {
                resampler.predicting_autocorrelations()
            }
            FtMachine::Both(_) | FtMachine::WProject(_) => resampler,
        };
        Ok(Self {
            machine,
            geometry,
            polarization,
            spectral_axis: axis,
            resampler,
            image_frequency_hz: model.first_frequency_hz,
            beams,
        })
    }

    /// The FTMachine.
    pub(crate) const fn machine(&self) -> FtMachine {
        self.machine
    }

    /// The model's frequency at spectral pixel 0.
    pub(crate) const fn image_frequency_hz(&self) -> f64 {
        self.image_frequency_hz
    }

    /// The mosaic machine's beams.
    pub(crate) const fn beams(&self) -> Option<&MosaicBeams> {
        self.beams.as_ref()
    }

    /// The padded grid the kernels are built for.
    pub(crate) const fn geometry(&self) -> &GridGeometry {
        &self.geometry
    }

    /// The polarization routing the kernels are built for.
    pub(crate) const fn polarization(&self) -> &PolarizationRouting {
        &self.polarization
    }

    /// The machine's kernel set, built in one step.
    ///
    /// # Errors
    ///
    /// The W-projection planes or the mosaic beams cannot be built.
    pub(crate) fn kernels(&self) -> Result<Box<dyn ConvolutionFunctionSet>, PredictError> {
        Ok(match (self.machine, &self.beams) {
            (FtMachine::Grid(_) | FtMachine::Both(_), _) => {
                Box::new(Spheroidal::new(&self.geometry, &self.polarization))
            }
            (FtMachine::GridBox(_), _) => Box::new(Boxcar::new(&self.geometry, &self.polarization)),
            (FtMachine::WProject(planes), _) => Box::new(WPlanes::new(
                &self.geometry,
                &self.polarization,
                WPlaneCount::Fixed(planes),
            )?),
            (FtMachine::Mosaic, Some(beams)) if beams.common => Box::new(
                beams
                    .simple_screens(&self.geometry, &self.polarization)?
                    .finish()?,
            ),
            (FtMachine::Mosaic, Some(beams)) => Box::new(MosaicPb::new(
                MosaicRules::Simulator,
                &self.geometry,
                &self.polarization,
                self.image_frequency_hz,
                &beams.dishes,
                &beams.windows,
            )?),
            (FtMachine::Mosaic, None) => unreachable!("the layout of a mosaic has its beams"),
        })
    }
}

/// The measurement operator and spectral resampler that predict one model
/// on rows of one correlation set, as CASA's `GridFT` or `WProjectFT` does,
/// and the preparation of the model's grids. The session and
/// [`ModelPredictor`] share it, so both predict from the same grids.
pub(crate) struct ModelOperator {
    pub(crate) operator: MeasurementOperator,
    pub(crate) resampler: SpectralResampler,
    spectral_axis: SpectralAxis,
    machine: FtMachine,
}

impl ModelOperator {
    pub(crate) fn image_beam_scratch_bytes(&self, model: &SkyModel) -> u64 {
        let [nx, ny] = model.shape();
        self.plane_scratch_bytes(model) + (4 * nx * ny * size_of::<f32>() + 1024) as u64
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "image beam plane-range preparation inputs"
    )]
    pub(crate) fn prepare_image_beam_range(
        &self,
        model: &SkyModel,
        planes: PlaneRange,
        image: &image_beam::ImageBeam,
        pointing: [f64; 2],
        angle: f64,
        frame: Option<&casa_core::measures::MeasFrame>,
        team: &WorkerTeam,
    ) -> Result<PreparedModelGrids, PredictError> {
        let mut grids = self.operator.empty_model_grids(planes)?;
        let mut jobs: Vec<Option<ModelPlaneGrids<'_>>> =
            grids.planes_mut().into_iter().map(Some).collect();
        let first = planes.start as usize;
        team.for_each_mut(&mut jobs, |index, target| {
            let Some(target) = target.take() else {
                return Ok(());
            };
            let plane = first + index;
            let images = image.apply_plane(
                model,
                plane,
                model.read_polarizations(plane)?,
                pointing,
                angle,
                frame,
            )?;
            self.operator
                .fill_model_plane(&ModelPlane { images }, None, target)?;
            Ok::<_, PredictError>(())
        })?;
        drop(jobs);
        Ok(grids)
    }

    /// The operator of `layout` with `kernels` (its machine's set), in
    /// `precision`.
    pub(crate) fn new(
        layout: ModelLayout,
        kernels: Box<dyn ConvolutionFunctionSet>,
        precision: GridPrecision,
    ) -> Self {
        let ModelLayout {
            machine,
            geometry,
            polarization,
            spectral_axis,
            resampler,
            ..
        } = layout;
        let operator = MeasurementOperator::new(
            geometry,
            resampler.basis(),
            polarization,
            kernels,
            precision,
        );
        Self {
            operator,
            resampler,
            spectral_axis,
            machine,
        }
    }

    /// The FTMachine the operator degrids through.
    pub(crate) const fn machine(&self) -> FtMachine {
        self.machine
    }

    /// The number of model planes in the operator's basis.
    pub(crate) const fn model_planes(&self) -> usize {
        self.operator.basis().planes() as usize
    }

    /// The model plane mapped nearest to `frequency_hz`, or `None` when
    /// `frequency_hz` lies outside every plane's half-channel interval.
    pub(crate) fn nearest_plane(&self, frequency_hz: f64) -> Option<u32> {
        self.spectral_axis.nearest_channel(frequency_hz)
    }

    /// The planes of the model's grids: every plane of the basis.
    fn planes(&self) -> PlaneRange {
        PlaneRange::new(0, self.operator.basis().planes())
    }

    /// Bytes one set of the model's grids holds
    /// ([`PreparedModelGrids::bytes`]), known before they are allocated.
    pub(crate) fn grid_bytes(&self) -> u64 {
        self.grid_bytes_for(self.planes())
    }

    /// Bytes held by prepared grids covering `planes`.
    pub(crate) fn grid_bytes_for(&self, planes: PlaneRange) -> u64 {
        self.operator
            .accumulator_layout(planes, None, ModeSet::DATA)
            .bytes(self.operator.precision()) as u64
    }

    /// Bytes held by one prepared model plane's grids.
    pub(crate) fn single_plane_grid_bytes(&self) -> u64 {
        self.grid_bytes_for(PlaneRange::single(0))
    }

    /// Bytes one worker holds while it prepares a plane, beside the grids:
    /// the plane read and its slice, the beam's power on it, and the
    /// transform's padded plane.
    pub(crate) fn plane_scratch_bytes(&self, model: &SkyModel) -> u64 {
        let [nx, ny] = model.shape();
        let [gx, gy] = self.operator.geometry().grid_shape();
        let cell = match self.operator.precision() {
            GridPrecision::F32 => size_of::<Complex32>(),
            GridPrecision::F64 => 2 * size_of::<Complex32>(),
        };
        model.plane_bytes() + (nx * ny * size_of::<f32>() + 2 * gx * gy * cell) as u64
    }

    /// The model's grids: each plane read, multiplied by `beam`'s power
    /// pattern centred on its pixel when there is one, and transformed into
    /// the plane's grids. Planes are prepared on `team`'s workers, one plane
    /// per job, or in turn on the caller without one; the grids do not
    /// depend on which.
    ///
    /// # Errors
    ///
    /// A plane that cannot be read, or the operator's refusal.
    pub(crate) fn prepare(
        &self,
        model: &SkyModel,
        beam: Option<(&BeamPattern, [f64; 2])>,
        team: Option<&WorkerTeam>,
    ) -> Result<PreparedModelGrids, PredictError> {
        self.prepare_range(model, self.planes(), beam, team)
    }

    /// Prepare only the contiguous model plane range `planes`.
    pub(crate) fn prepare_range(
        &self,
        model: &SkyModel,
        planes: PlaneRange,
        beam: Option<(&BeamPattern, [f64; 2])>,
        team: Option<&WorkerTeam>,
    ) -> Result<PreparedModelGrids, PredictError> {
        let mut grids = self.operator.empty_model_grids(planes)?;
        let mut jobs: Vec<Option<ModelPlaneGrids<'_>>> =
            grids.planes_mut().into_iter().map(Some).collect();
        let first = planes.start as usize;
        let prepare = |index: usize, target: &mut Option<ModelPlaneGrids<'_>>| {
            let Some(target) = target.take() else {
                return Ok(());
            };
            let plane = first + index;
            let images = model.read_polarizations(plane)?;
            let factor =
                beam.map(|(pattern, centre)| beam::power_plane(pattern, model, plane, centre));
            self.operator
                .fill_model_plane(&ModelPlane { images }, factor.as_ref(), target)?;
            Ok::<_, PredictError>(())
        };
        match team {
            Some(team) => team.for_each_mut(&mut jobs, prepare)?,
            None => jobs
                .iter_mut()
                .enumerate()
                .try_for_each(|(plane, target)| prepare(plane, target))?,
        }
        drop(jobs);
        debug_assert_eq!(grids.bytes(), self.grid_bytes_for(planes));
        Ok(grids)
    }
}

/// How [`ModelPredictor`] grids, as `sm.setoptions` and `sm.setvp` choose.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PredictOptions {
    /// The FTMachine, with `GridFT`'s padding (`setoptions(ftmachine=…,
    /// padding=…, wprojplanes=…)`).
    pub ft_machine: FtMachine,
    /// The primary beam, when `setvp(dovp=True)`.
    pub primary_beam: Option<PrimaryBeam>,
    /// Grid arithmetic. CASA's simulator FTMachines run in `Float`.
    pub precision: GridPrecision,
}

impl Default for PredictOptions {
    fn default() -> Self {
        Self {
            ft_machine: FtMachine::Grid(PaddingFactor::SIMULATOR),
            primary_beam: None,
            precision: GridPrecision::F32,
        }
    }
}

/// One MeasurementSet row to predict.
#[derive(Clone, Copy, Debug)]
pub struct PredictRow<'a> {
    /// Baseline coordinates in metres towards the model's tangent point, in
    /// GridFT's convention: the row's `UVW` rotated by
    /// [`casa_imaging_model::GridFtProjection`].
    pub uvw_m: [f64; 3],
    /// GridFT's phase shift in metres (`−dphase`), from the same rotation.
    pub phase_shift_m: f64,
    /// Channel frequencies in Hz.
    pub frequencies_hz: &'a [f64],
    /// Sample flags, `[channel][correlation]`.
    pub flags: &'a [bool],
    /// The row flag.
    pub row_flag: bool,
    /// Antenna pair; an autocorrelation predicts the model's zero spacing
    /// through `GridFT`, and zero through `WProjectFT`.
    pub antennas: [u32; 2],
}

/// Reusable per-thread buffers for [`ModelPredictor::predict_row`].
#[derive(Debug, Default)]
pub struct PredictionWorkspace {
    scratch: PredictionScratch,
    backend: CpuBackend,
    values: Vec<Complex32>,
    weights: Vec<f32>,
}

/// A model prepared for prediction on one correlation set, predicting a row
/// at a time on the CPU: the reference the session's block prediction is
/// tested against.
pub struct ModelPredictor {
    model: ModelOperator,
    grids: PreparedModelGrids,
}

impl ModelPredictor {
    /// Prepare `model` for rows with `correlations`, its primary beam (when
    /// requested) centred on `pointing_rad`.
    ///
    /// # Errors
    ///
    /// A geometry the grid cannot hold, correlations the model’s Stokes planes
    /// cannot feed, a pointing outside the model's coordinate system, or a
    /// plane that cannot be read.
    pub fn new(
        model: &SkyModel,
        correlations: &[Correlation],
        pointing_rad: [f64; 2],
        options: &PredictOptions,
    ) -> Result<Self, PredictError> {
        let layout = ModelLayout::new(model, correlations, options.ft_machine, None)?;
        let kernels = layout.kernels()?;
        let operator = ModelOperator::new(layout, kernels, options.precision);
        let pattern = options.primary_beam.map(PrimaryBeam::pattern);
        let beam = match &pattern {
            Some(pattern) => Some((pattern, model.pixel_of(pointing_rad)?)),
            None => None,
        };
        let grids = operator.prepare(model, beam, None)?;
        Ok(Self {
            model: operator,
            grids,
        })
    }

    /// Correlations per sample.
    #[must_use]
    pub fn correlations(&self) -> usize {
        self.model.operator.polarization().correlations().len()
    }

    /// The model visibility of every sample of `row`, written to `out` as
    /// `[channel][correlation]`. Flagged samples and flagged rows predict
    /// zero; an autocorrelation predicts the model's zero spacing through
    /// `GridFT` and zero through `WProjectFT`.
    ///
    /// # Errors
    ///
    /// A row inconsistent with the predictor, or an `out` of the wrong
    /// length.
    pub fn predict_row(
        &self,
        workspace: &mut PredictionWorkspace,
        row: &PredictRow<'_>,
        out: &mut [Complex32],
    ) -> Result<(), PredictError> {
        let cells = row.frequencies_hz.len() * self.correlations();
        workspace.values.resize(cells, Complex32::new(0.0, 0.0));
        workspace.weights.resize(cells, 1.0);
        let native = NativeRow {
            selection_centres_hz: None,
            uvw_m: row.uvw_m,
            phase_shift_m: row.phase_shift_m,
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: row.frequencies_hz,
            values: &workspace.values,
            weights: RowWeights::Full(&workspace.weights),
            flags: RowFlags::Bool(row.flags),
            row_flag: row.row_flag,
            context: RowContext {
                native_frequency_ratio: 1.0,
                original_uvw_m: None,
                time_s: 0.0,
                antennas: row.antennas,
                antenna_types: [0, 0],
                parallactic_angle_rad: [0.0, 0.0],
                field: 0,
                spectral_window: 0,
            },
        };
        self.model.resampler.predict_row(
            &self.model.operator,
            &mut workspace.backend,
            &self.grids,
            &native,
            &mut workspace.scratch,
            out,
        )?;
        Ok(())
    }
}
