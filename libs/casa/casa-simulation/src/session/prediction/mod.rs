// SPDX-License-Identifier: LGPL-3.0-or-later
//! `sm.predict`, `sm.setoptions` and `sm.setvp`: the model DATA is predicted
//! from.
//!
//! As in CASA's `Simulator`:
//! - `setoptions` and `setvp` only record; `predict` reads them.
//! - `predict` reads the model image when it is called and predicts it into
//!   the rows observed so far: replacing their DATA, or adding to it when
//!   `incremental`. Scans observed later are not predicted by it.
//! - The primary beam (`setvp(dovp=True)`) is the default voltage pattern of
//!   the telescope of the first `observe` (OBSERVATION row 0), centred on
//!   each field.
//!
//! The model is read when `predict` is called, so a model changed or
//! deleted afterwards predicts as in CASA and errors surface at the call:
//! - Without the beam, or under it with one field observed, it is prepared
//!   then (multiplied by the beam and transformed into one set of grids).
//!   The grids are admitted against the session's memory budget and held
//!   until the step is replaced or the session closes.
//! - Under the beam with several fields, each field's grids have the beam
//!   centred on that field, and one set per field may not fit the budget
//!   (a 106-pointing mosaic of a 1873² model needed 5.3 GB). The step holds
//!   the model's planes instead, and `close` prepares each field's grids as
//!   its write reaches the field, keeping as many as its budget allows and
//!   preparing a field again when it returns, as CASA's `GridFT` transforms
//!   the model again whenever the field changes.
//!
//! `close` degrids the grids into the rows it writes.
//!
//! Divergences: CASA rewrites the model image's spectral units and frame in
//! place; casa-rs never writes it (`docs/CASA (C++) bugs.md`). MODEL_DATA
//! and CORRECTED_DATA are not created (plan decision 6), even for an
//! incremental predict, whose sum CASA forms through MODEL_DATA; a
//! MeasurementSet `openfromms` opened keeps those it has in step with DATA.

mod bands;
mod fields;
mod image_beams;
mod kernels;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_components::ComponentList;
use casa_core::Correlation;
use casa_imaging_operator::{
    ConvolutionFunctionSet, GridPrecision, MAX_W_PLANES, MosaicPb, MosaicRules, OperatorError,
    PaddingFactor, PreparedModelGrids, Spheroidal, WPlaneCount, WPlanes,
};
use casa_imaging_runtime::pass::WorkerTeam;
use casa_imaging_runtime::{Demand, Reservation, admit, charge_process_caches, free_memory};

use super::Simulator;
use super::error::{SimulatorError, SimulatorResult};
use super::resources::SessionResources;
use crate::predict::{
    BeamPattern, ComponentPrediction, ComponentRefusal, ComponentTargets, ComponentWindow,
    FtMachine, ModelLayout, ModelOperator, PredictError, PrimaryBeam, SingleDishKernel, SkyModel,
};

/// The phase a model's grids are admitted as.
pub(crate) const MODEL_PHASE: &str = "the simulator's model grids";

/// The phase a component list's prepared fluxes and beams are admitted as.
const COMPONENTS_PHASE: &str = "the simulator's component list";

/// The phase the workers preparing a model are admitted as.
const PREPARATION_PHASE: &str = "the simulator's model preparation";

/// The phase the W-projection screens are admitted as while the planes are
/// transformed on them.
const W_SCREENS_PHASE: &str = "the simulator's W-projection screens";

/// The phase a model's kernels are admitted as.
const KERNEL_PHASE: &str = "the simulator's convolution functions";

/// The phase the mosaic screens are admitted as while the beams are
/// transformed on them.
const MOSAIC_SCREENS_PHASE: &str = "the simulator's mosaic screens";

/// The phase the mosaic machine's pointings, dish classes and beams'
/// inputs are admitted as.
const MOSAIC_STATE_PHASE: &str = "the simulator's mosaic pointings and dish classes";

/// The arguments of `sm.predict`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PredictSpec {
    /// `imagename`: the model images; empty names are skipped, as CASA skips
    /// them.
    pub images: Vec<PathBuf>,
    /// `complist`: the component lists, predicted together; empty names are
    /// skipped. CASA's binding takes one list, `''` for none. `simobserve`
    /// predicts its model's list and its calibrator's at once, which CASA
    /// cannot (`docs/CASA (C++) bugs.md`).
    pub component_lists: Vec<PathBuf>,
    /// `incremental`: add the prediction to DATA rather than replace it.
    pub incremental: bool,
}

impl PredictSpec {
    /// The model images named, without the empty names.
    fn named_images(&self) -> Vec<&Path> {
        named(&self.images)
    }

    /// The component lists named, without the empty names.
    fn named_lists(&self) -> Vec<&Path> {
        named(&self.component_lists)
    }

    /// The check casatools' binding makes before `Simulator::predict`, even
    /// before `open`: every named image exists and opens as an image
    /// (`ImageFactory::fromFile`). Here it must open as the simulator reads
    /// it, a CASA image of `Float` pixels: CASA's binding also accepts FITS
    /// and complex images, which its simulator then refuses with `False`
    /// (`docs/CASA (C++) bugs.md`).
    ///
    /// # Errors
    ///
    /// Raised: "File … does not exist." or "Unable to open image …".
    pub fn check_images(&self) -> SimulatorResult<()> {
        for path in self.named_images() {
            if !path.exists() {
                return Err(SimulatorError::raised(format!(
                    "File {} does not exist.",
                    path.display()
                )));
            }
            if SkyModel::open(path).is_err_and(|error| matches!(error, PredictError::Image { .. }))
            {
                return Err(SimulatorError::raised(format!(
                    "Unable to open image {}.",
                    path.display()
                )));
            }
        }
        Ok(())
    }
}

/// The arguments of `sm.setoptions` that casa-rs reads. `cache`, `tile`,
/// `facets` and `maxdata` do not change the supported prediction path;
/// the session's memory budget stands for `cache`.
#[derive(Debug, Clone, PartialEq)]
pub struct PredictionOptions {
    /// `ftmachine`: `WProjectFT` for `wproject`, `SDGrid` for `sd`, and
    /// joint GridFT/SDGrid for `both`, and MosaicFTNew for `mosaic`.
    /// `pbwproject` records the mode but CASA refuses prediction because
    /// its required pointing-error term is disabled. Names are case-insensitive.
    pub ftmachine: String,
    /// `gridfunction`: GridFT uses BOX or the default spheroid; WProjectFT
    /// and mosaics ignore it. SDGrid and the single-dish part of `both`
    /// accept PB, BOX, SF, GAUSS and GJINC; other names refuse at prediction.
    pub grid_function: String,
    /// `padding`, `GridFT`'s; factors below 1 are ignored, as CASA ignores
    /// them. `WProjectFT` pads by 1 whatever it is.
    pub padding: f64,
    /// `wprojplanes`, `WProjectFT`'s planes.
    pub w_planes: i64,
    /// `location`: the FTMachine's reference position in ITRF metres,
    /// used when converting native image direction frames. Defaults to
    /// the geocentre, as CASA's unset `MPosition` does.
    pub location_itrf_m: [f64; 3],
}

impl Default for PredictionOptions {
    /// CASA's binding defaults: `ft`, `SF`, 1.3 and one plane.
    fn default() -> Self {
        Self {
            ftmachine: "ft".to_string(),
            grid_function: "SF".to_string(),
            padding: 1.3,
            w_planes: 1,
            location_itrf_m: [0.; 3],
        }
    }
}

/// The arguments of `sm.setvp` that casa-rs reads. `skyposthreshold` and
/// `pblimit` do not change a radially symmetric beam's prediction
/// (`PBMath1D::apply` uses the cutoff only to divide by the beam).
#[derive(Debug, Clone, PartialEq)]
pub struct VoltagePatternSpec {
    /// `dovp`: multiply the model by the primary beam.
    pub dovp: bool,
    /// `usedefaultvp`: the default voltage patterns. Without them and
    /// without a table CASA uses its voltage-pattern manager's patterns,
    /// which are the defaults in a fresh session.
    pub use_default_vp: bool,
    /// `vptable`: a voltage-pattern table, read when not `usedefaultvp`.
    pub vp_table: String,
    /// `dosquint`: apply CASA's VLA component squint. Its EVLA implementation
    /// accepts the flag with no effect. Stokes-I images stay unsquinted;
    /// polarized circular-feed images use separate RR/LL pointing offsets.
    pub do_squint: bool,
    /// `parangleinc`, degrees (CASA's 360 for `[]`): threshold for
    /// refreshing the component beam's feed angle.
    pub parallactic_angle_increment_deg: f64,
}

impl Default for VoltagePatternSpec {
    /// CASA's binding defaults.
    fn default() -> Self {
        Self {
            dovp: true,
            use_default_vp: true,
            vp_table: String::new(),
            do_squint: true,
            parallactic_angle_increment_deg: 360.0,
        }
    }
}

/// A predict step's prepared model: the operator and grids `close` degrids
/// the covered scans' rows from.
pub(crate) struct Prediction {
    pub(crate) model: ModelOperator,
    /// The model's tangent point (pixel `(nx/2, ny/2)`) in its native frame.
    pub(crate) tangent: casa_core::measures::direction::MDirection,
    frame_measures: std::sync::Arc<dyn casa_core::measures::MeasuresProvider>,
    frame_position_itrf_m: [f64; 3],
    phase_centres: Option<super::from_ms::polynomial::PhaseCentres>,
    pub(crate) focus: Option<super::focus::Positions>,
    pub(crate) distance_m: f64,
    /// The grids, or what `close` prepares each field's from.
    grids: StepGrids,
    /// The mosaic machine's pointing offsets, from the model's pixel
    /// `(nx/2, ny/2)`, by phase centre (its bits), sorted by the bits; empty
    /// for the others.
    pointings: Vec<super::mosaic::MosaicPointing>,
    mosaic_geometry: Option<Box<super::mosaic::MosaicGeometry>>,
    /// The mosaic machine's dish class of each antenna; empty for the
    /// others.
    antenna_types: Vec<u8>,
    /// The memory of the grids, or of the planes held, admitted at
    /// `predict` and released with them.
    _reservation: Reservation,
    /// What the operator's kernels keep, and the mosaic machine's pointings
    /// and dish classes, admitted as they were built and released with
    /// them.
    _kernels: Reservation,
}

/// The grids a step predicts from.
enum StepGrids {
    /// Prepared at `predict`: one set for every field without a beam
    /// (`None`), or for the one field observed under it.
    Prepared(Option<usize>, Box<PreparedModelGrids>),
    /// One set per observed field under the beam, centred on the field,
    /// which `close` prepares ([`Prediction::prepare_field_range`]).
    PerField(Box<FieldModel>),
    ImageBeam(Box<ImageBeamModel>),
    /// Retained model metadata prepared per channel band during `close`.
    ChannelBands(Box<bands::BandModel>),
}

/// What `close` prepares a field's grids from: the model with its planes
/// held, the beam's power pattern, and each observed field's beam centre
/// on the model's pixels, by field.
struct FieldModel {
    model: SkyModel,
    pattern: BeamPattern,
    centres: Vec<([u64; 2], [f64; 2])>,
}

struct ImageBeamModel {
    model: SkyModel,
    image: crate::predict::image_beam::ImageBeam,
    centres: Vec<image_beams::BeamCentre>,
    visits: Vec<image_beams::BeamVisit>,
    timed: bool,
    observer_position_itrf_m: Option<[f64; 3]>,
}

/// Where the grids of a field come from: a set prepared at `predict`, or
/// one `close` prepares ([`Prediction::prepare_field_range`]).
pub(crate) enum FieldGrids<'p> {
    Prepared(&'p PreparedModelGrids),
    PerField,
}

impl std::fmt::Debug for Prediction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let fields: Vec<Option<usize>> = match &self.grids {
            StepGrids::Prepared(field, _) => vec![*field],
            StepGrids::ImageBeam(held) => (0..held.centres.len()).map(Some).collect(),
            StepGrids::PerField(held) => (0..held.centres.len()).map(Some).collect(),
            StepGrids::ChannelBands(held) => match &held.beam {
                bands::BandBeam::None => vec![None],
                bands::BandBeam::Radial { centres, .. } => (0..centres.len()).map(Some).collect(),
                bands::BandBeam::Image { centres, .. } => (0..centres.len()).map(Some).collect(),
            },
        };
        formatter
            .debug_struct("Prediction")
            .field("fields", &fields)
            .field("per_field", &self.per_field())
            .finish_non_exhaustive()
    }
}

impl Prediction {
    pub(crate) fn matches_correlations(&self, codes: &[i32]) -> bool {
        self.model
            .operator
            .polarization()
            .correlations()
            .iter()
            .map(|correlation| correlation.casacore_code())
            .eq(codes.iter().copied())
    }
    pub(crate) fn has_selected_chunk(&self, scan: &super::observe::Scan) -> bool {
        let covered = self.pointings.is_empty()
            || self
                .pointings
                .binary_search_by_key(&scan.pointing_rad.map(f64::to_bits), |(key, _)| *key)
                .map(|index| self.pointings[index].1.is_some())
                .expect("a mosaic step measured its scan's pointing");
        covered
            && (!self.is_image_beam() || self.image_visit(scan, None).is_some())
            && (self.tangent.refer() == casa_core::measures::direction::DirectionRef::J2000
                || super::from_ms::polynomial::epoch(self.phase_centres.as_ref(), scan).is_some())
    }

    pub(crate) fn frame(
        &self,
        scan: &super::observe::Scan,
    ) -> SimulatorResult<casa_core::measures::MeasFrame> {
        use casa_core::measures::{EpochRef, MEpoch, MeasFrame};
        let frame = MeasFrame::new()
            .with_measures(self.frame_measures.clone())
            .with_position({
                let [x, y, z] = self.frame_position_itrf_m;
                casa_core::measures::MPosition::new_itrf(x, y, z)
            });
        if self.tangent.refer() == casa_core::measures::direction::DirectionRef::J2000 {
            return Ok(frame);
        }
        let time = super::from_ms::polynomial::epoch(self.phase_centres.as_ref(), scan)
            .ok_or_else(|| SimulatorError::raised("missing selected image-frame epoch"))?;
        Ok(frame.with_epoch(MEpoch::from_mjd(time / 86400., EpochRef::UTC)))
    }

    pub(crate) fn phase_centre(&self, scan: &super::observe::Scan) -> [f64; 2] {
        super::from_ms::polynomial::centre(self.phase_centres.as_ref(), scan)
    }

    /// The offset of rows pointed at `centre_rad`, which the mosaic
    /// machine's kernels ramp by; zero for the other machines.
    pub(crate) fn pointing_offset_rad(&self, centre_rad: [f64; 2]) -> [f64; 2] {
        let key = centre_rad.map(f64::to_bits);
        let found = self
            .pointings
            .binary_search_by_key(&key, |(known, _)| *known)
            .ok()
            .map(|index| &self.pointings[index]);
        // A mosaic step measured every scan it covers.
        debug_assert!(
            found.is_some() || self.pointings.is_empty(),
            "a mosaic step predicts rows pointed at {centre_rad:?}, which it did not measure"
        );
        found.and_then(|(_, offset)| *offset).unwrap_or([0.0; 2])
    }

    pub(crate) fn has_timed_mosaic(&self) -> bool {
        self.mosaic_geometry.is_some()
    }

    pub(crate) fn mosaic_buffer_frame(
        &self,
        scan: &super::observe::Scan,
        row: u64,
        time: f64,
        antenna: usize,
    ) -> SimulatorResult<(f64, usize)> {
        self.mosaic_geometry
            .as_ref()
            .expect("a timed mosaic")
            .sample(scan, row, time, antenna)
    }

    pub(crate) fn mosaic_pointing_at(
        &self,
        scan: &super::observe::Scan,
        time: f64,
        observer: [f64; 3],
    ) -> SimulatorResult<Option<[f64; 2]>> {
        let frame = self
            .frame(scan)?
            .with_epoch(casa_core::measures::MEpoch::from_mjd(
                time / 86400.,
                casa_core::measures::EpochRef::UTC,
            ));
        let [x, y, z] = observer;
        let frame = frame.with_position(casa_core::measures::MPosition::new_itrf(x, y, z));
        self.mosaic_geometry
            .as_ref()
            .expect("a timed mosaic")
            .offset(scan.pointing_rad, &frame)
            .map_err(model_error)
    }

    /// Each antenna's dish class, which keys the mosaic machine's kernels;
    /// empty for the other machines.
    pub(crate) fn antenna_types(&self) -> &[u8] {
        &self.antenna_types
    }
}

impl Simulator {
    /// `sm.setoptions(...)`: record the FTMachine `predict` degrids through,
    /// `GridFT`'s padding and `WProjectFT`'s planes. Each call sets the
    /// FTMachine anew, as CASA's does.
    ///
    /// # Errors
    ///
    /// Invalid padding cannot be represented. CASA's mode/grid-function
    /// refusals are recorded here and reported when prediction is requested.
    pub fn set_options(&mut self, options: &PredictionOptions) -> SimulatorResult<()> {
        let ftmachine = options.ftmachine.to_lowercase();
        let grid_function = options.grid_function.to_lowercase();
        let total_power = matches!(ftmachine.as_str(), "sd" | "both");
        let single_dish = total_power
            .then(|| SingleDishKernel::from_grid_function(&grid_function))
            .flatten();
        let ft_refusal = if ftmachine == "pbwproject" {
            Some(
                "Failed to create SkyEquation: Antenna pointing related term (EPJones) not set. This is required when using pbwproject FTMachine. (pointing errors temporarily disabled)",
            )
        } else if total_power && single_dish.is_none() {
            Some("Caught exception: Unknown convolution function")
        } else {
            None
        };
        tracing::info!("Setting processing options");
        // CASA keeps a padding of at least 1 and ignores the rest.
        let padding = options.padding as f32;
        if padding >= 1.0 {
            self.padding = PaddingFactor::new(padding)
                .map_err(|error| SimulatorError::raised(format!("padding {padding}: {error}")))?;
        }
        self.w_projection_planes = (ftmachine == "wproject").then_some(options.w_planes);
        self.mosaic = ftmachine == "mosaic";
        self.ft_refusal = ft_refusal;
        self.single_dish = single_dish;
        self.joint_grid = ftmachine == "both";
        self.grid_box = !total_power && grid_function == "box";
        self.prediction_location_itrf_m = options.location_itrf_m;
        Ok(())
    }

    /// The FTMachine `predict` degrids through, as `setoptions` chose it.
    ///
    /// # Errors
    ///
    /// - CASA's `False`: `WProjectFT` with one plane, whose convolution
    ///   function CASA's `WPConvFunc` cannot normalise.
    /// - Raised: `WProjectFT` with no planes or fewer, where CASA's
    ///   simulator crashes (`docs/CASA (C++) bugs.md`), or more than
    ///   casa-rs's [`MAX_W_PLANES`] (65,536).
    fn ft_machine(&self) -> SimulatorResult<FtMachine> {
        if self.mosaic {
            return Ok(FtMachine::Mosaic);
        }
        if self.joint_grid {
            return Ok(FtMachine::Both(self.padding));
        }
        let Some(planes) = self.w_projection_planes else {
            return Ok(if self.grid_box {
                FtMachine::GridBox(self.padding)
            } else {
                FtMachine::Grid(self.padding)
            });
        };
        match planes {
            ..=0 => Err(SimulatorError::raised(format!(
                "setoptions(ftmachine='wproject', wprojplanes={planes}): W projection needs at \
                 least two planes"
            ))),
            1 => Err(SimulatorError::refused(
                "Caught exception: Convolution function integral is not positive",
            )),
            _ => {
                let planes = u32::try_from(planes)
                    .ok()
                    .filter(|&planes| planes as usize <= MAX_W_PLANES)
                    .ok_or_else(|| {
                        SimulatorError::raised(format!(
                            "setoptions(ftmachine='wproject', wprojplanes={planes}): casa-rs \
                             builds at most 65,536 W planes"
                        ))
                    })?;
                Ok(FtMachine::WProject(planes))
            }
        }
    }

    /// `sm.setvp(...)`: record whether `predict` applies the primary beam.
    ///
    /// # Errors
    ///
    /// Admission fails before retaining the optional voltage-pattern path.
    /// Like CASA, the table itself is read by `predict`.
    pub fn set_vp(&mut self, spec: &VoltagePatternSpec) -> SimulatorResult<()> {
        let table = super::voltage_patterns::capture_path(self, spec)?;
        tracing::info!("Setting voltage pattern parameters");
        if spec.use_default_vp {
            tracing::info!("Using system default voltage patterns for each telescope");
        }
        if spec.do_squint {
            tracing::info!("Beam Squint will be included in the VP model");
            tracing::info!(
                "and the parallactic angle increment is {} degrees",
                spec.parallactic_angle_increment_deg
            );
        }
        self.voltage_pattern = spec.dovp;
        self.voltage_pattern_table = table;
        self.squint = spec.do_squint;
        self.beam_angle_increment_rad = spec.parallactic_angle_increment_deg.to_radians();
        Ok(())
    }

    /// `sm.predict(imagename, complist, incremental)`: predict the model
    /// into the rows observed so far, replacing their DATA or, when
    /// `incremental`, adding to it.
    ///
    /// # Errors
    ///
    /// - Raised, as casatools' binding raises before predicting: a named
    ///   image that does not exist or does not open
    ///   ([`PredictSpec::check_images`]).
    /// - Not yet implemented: a model layout CASA reads
    ///   and casa-rs does not (other than Stokes I/Q/U/V, J2000,
    ///   direction–Stokes–spectral axes), a component casa-rs does not
    ///   predict (a direction not in J2000, or a flux, spectrum or shape
    ///   casa-components does not evaluate), scans whose windows differ in
    ///   correlations, or
    ///   `setvp(dovp=True)` for a telescope whose default pattern casa-rs
    ///   does not have (it supports ALMA, ACA, VLA, EVLA, ngVLA, ATA and SMA), or
    ///   a fresh total-power prediction with a displaced beam pointing.
    /// - CASA's `False`: no model image ("No model images found"), or no
    ///   rows observed yet.
    /// - Raised: a scan of 3 correlations ("No such VisVector type"), or
    ///   model grids or kernels, or a component list's read or preparation,
    ///   that do not fit the session's memory budget
    ///   ([`SimulatorError::admission_refused`]).
    /// - As the FTMachine `setoptions` chose refuses: `WProjectFT` with
    ///   fewer than two planes, or a disabled CASA mode/kernel.
    pub fn predict(&mut self, spec: &PredictSpec) -> SimulatorResult<()> {
        spec.check_images()?;
        let images = spec.named_images();
        let lists = spec.named_lists();
        if self.opened_observation.is_some()
            && (!images.is_empty() || self.voltage_pattern || self.single_dish.is_some())
        {
            return Err(SimulatorError::not_yet_implemented(
                "openfromms on MSv4 supports component-only prediction without a voltage pattern (#1055)",
            ));
        }
        tracing::info!(
            "Predicting visibilities using model: {images:?} and componentList: {}",
            list_label(&lists)
        );
        if spec.incremental {
            tracing::info!("The data column will be incremented");
        } else {
            tracing::info!("The data column will be replaced");
        }
        if images.is_empty() && lists.is_empty() {
            return Err(SimulatorError::refused(
                "Failed to create SkyEquation: No model images found",
            ));
        }
        // `createSkyEquation` reads the component list before the images.
        let list = read_component_lists(&lists, &self.options.resources)?;
        let model = images
            .first()
            .map(|path| SkyModel::open(path).map_err(model_error))
            .transpose()?;
        let mut frame_epoch = model.as_ref().is_some_and(|model| {
            model.tangent_direction().refer() != casa_core::measures::direction::DirectionRef::J2000
        });
        // Validate every header before changing the DATA plan. Later
        // images are reopened for preparation, one at a time, so the
        // input count does not keep that many open images or tile caches.
        for path in images.iter().skip(1) {
            frame_epoch |= SkyModel::open(path)
                .map_err(model_error)?
                .tangent_direction()
                .refer()
                != casa_core::measures::direction::DirectionRef::J2000;
        }
        if self.planned_rows() == 0 {
            return Err(SimulatorError::refused(
                "Failed to create SkyEquation: Caught exception: MSIter::construct - Input \
                 MeasurementSet.has zero selected rows",
            ));
        }
        if let Some(reason) = self.ft_refusal {
            return Err(SimulatorError::refused(reason));
        }
        let correlations = self.predicted_correlations()?;
        let selected_beam = self.voltage_pattern_beam()?;
        let component_beam = selected_beam.as_ref().filter(|_| self.voltage_pattern);
        let beam = component_beam.map(|beam| &beam.pattern);
        frame_epoch |= selected_beam
            .as_ref()
            .is_some_and(|beam| beam.pattern.image().is_some() || beam.squint.is_some());
        if (self.mosaic && model.is_some()) || beam.is_some() || self.single_dish.is_some() {
            self.load_pointings()?;
        }
        let mut total_predictions = Vec::new();
        if let Some(kernel) = self.single_dish {
            total_predictions = images
                .iter()
                .map(|path| SkyModel::open(path).map_err(model_error))
                .map(|model| self.prepare_single_dish(model?, kernel, component_beam))
                .collect::<SimulatorResult<Vec<_>>>()?;
        }

        let component_frame_epoch = beam.is_some_and(|beam| beam.image().is_some())
            || component_beam.is_some_and(|beam| beam.squint.is_some())
            || (self.squint
                && beam.is_some_and(|beam| beam.configured().is_some_and(PrimaryBeam::squints)))
            || list.as_ref().is_some_and(|(_, list, _)| {
                list.components().iter().any(|component| {
                    component.shape().reference_direction().refer()
                        != casa_core::measures::direction::DirectionRef::J2000
                })
            });
        let phase_centres = if list.is_some() {
            super::from_ms::polynomial::selected_centres(self, false, component_frame_epoch)?
        } else {
            None
        };
        let components = list
            .map(|(label, list, held)| {
                self.prepare_components(
                    &label,
                    (list, held),
                    component_beam,
                    phase_centres.as_ref(),
                )
            })
            .transpose()?;
        let image_centres = if model.is_some() {
            super::from_ms::polynomial::selected_centres(self, true, frame_epoch)?
        } else {
            None
        };
        let mut predictions = Vec::with_capacity(images.len() * correlations.len());
        let mut first_model = model;
        for (group, correlations) in correlations
            .iter()
            .enumerate()
            .filter(|_| self.single_dish.is_none() || self.joint_grid)
        {
            let first = if group == 0 {
                first_model.take()
            } else {
                images
                    .first()
                    .map(|path| SkyModel::open(path).map_err(model_error))
                    .transpose()?
            };
            for model in opened_models(first, &images) {
                predictions.push(self.prepare_image(
                    model?,
                    correlations,
                    selected_beam.as_ref(),
                    image_centres.clone(),
                )?);
            }
        }
        if predictions
            .iter()
            .any(|prediction| prediction.distance_m != 0.)
        {
            let focus = super::focus::capture(self)?;
            for prediction in &mut predictions {
                if prediction.distance_m != 0. {
                    prediction.focus = Some(focus.clone());
                }
            }
        }
        let scans = self.scans.len();
        let appended_scans = if spec.incremental
            && components.is_some()
            && predictions.is_empty()
            && total_predictions.is_empty()
        {
            self.first_appended_scan().map(|first| first..scans)
        } else {
            None
        };
        self.data_plan
            .begin_prediction(spec.incremental, appended_scans);
        for prediction in total_predictions {
            self.data_plan
                .predict_single_dish(Arc::new(prediction), scans);
        }
        if let Some(components) = components {
            self.data_plan
                .predict_components(Arc::new(components), scans);
        }
        for prediction in predictions {
            self.data_plan.predict(Arc::new(prediction), scans);
        }
        Ok(())
    }

    fn prediction_frame(
        &self,
        phase_centres: Option<&super::from_ms::polynomial::PhaseCentres>,
    ) -> casa_core::measures::MeasFrame {
        use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame};
        let mut frame = MeasFrame::new()
            .with_measures(self.options.measures.clone())
            .with_position({
                let [x, y, z] = self.prediction_location_itrf_m;
                MPosition::new_itrf(x, y, z)
            });
        if let Some(time) = self
            .scans
            .iter()
            .find_map(|scan| super::from_ms::polynomial::epoch(phase_centres, scan))
        {
            frame = frame.with_epoch(MEpoch::from_mjd(time / 86400., EpochRef::UTC));
        }
        frame
    }

    /// `model` admitted and prepared for rows with `correlations` through
    /// the FTMachine `setoptions` chose: its kernels, then its grids, with
    /// `beam` in the image plane except through the mosaic machine, whose
    /// kernels carry the beams and which keeps each scan's pointing and
    /// each antenna's dish class. The model, with its image's tile cache,
    /// is dropped once it is read ([`Self::prepare`]).
    fn prepare_image(
        &self,
        model: SkyModel,
        correlations: &[Correlation],
        selected_beam: Option<&super::voltage_patterns::ResolvedBeam>,
        phase_centres: Option<super::from_ms::polynomial::PhaseCentres>,
    ) -> SimulatorResult<Prediction> {
        let beam = selected_beam.map(|beam| &beam.pattern);
        let transformed_beam = self.transformed_image_beam(&model, correlations, selected_beam)?;
        let frame = self.prediction_frame(phase_centres.as_ref());
        let model = model.with_frame(frame);
        let machine = self.ft_machine()?;
        let mut mosaic_state = None;
        let (beams, antenna_types, pointings, mosaic_geometry) = match machine {
            FtMachine::Mosaic => {
                // What the machine keeps per pointing and antenna, and its
                // beams' inputs until the kernels are built, admitted before
                // they are formed.
                let (kept, building) = self.mosaic_state_bytes(&model, phase_centres.as_ref());
                let resources = &self.options.resources;
                let reservation = admit(
                    resources.host(),
                    resources.policy(),
                    &Demand {
                        phase: MOSAIC_STATE_PHASE,
                        memory: kept + building,
                    },
                )
                .map_err(SimulatorError::admission)?;
                mosaic_state = Some((reservation, kept));
                let (mut beams, antenna_types) = self.mosaic_beams(
                    selected_beam
                        .filter(|beam| !beam.standard)
                        .map(|beam| &beam.pattern),
                )?;
                if beams
                    .custom_pattern
                    .as_ref()
                    .is_some_and(|beam| beam.image().is_some())
                {
                    beams.image_angles_rad = self.mosaic_jones_angles(phase_centres.as_ref())?;
                }
                let timed =
                    !crate::predict::fixed_direction_frame(model.tangent_direction().refer());
                let observer = if timed {
                    self.mosaic_observer(&model)?
                } else {
                    None
                };
                let mut geometry = timed.then(|| {
                    Box::new(super::mosaic::MosaicGeometry::new(
                        &model,
                        observer,
                        !beams.common,
                        phase_centres.as_ref(),
                        self.antennas.len(),
                    ))
                });
                if let Some(geometry) = &mut geometry {
                    geometry.set_time_order(self, phase_centres.as_ref())?;
                }
                let pointings = if timed {
                    Vec::new()
                } else {
                    self.mosaic_pointings(&model, !beams.common)?
                };
                (Some(beams), antenna_types, pointings, geometry)
            }
            FtMachine::Grid(_)
            | FtMachine::GridBox(_)
            | FtMachine::Both(_)
            | FtMachine::WProject(_) => {
                if self
                    .antennas
                    .windows(2)
                    .any(|pair| pair[0].diameter_m != pair[1].diameter_m)
                {
                    tracing::warn!(
                        "Heterogeneous array is only supported for ALMA,ACA,OVRO telescopes, \
                         and only with option ftmachine=mosaic."
                    );
                }
                (None, Vec::new(), Vec::new(), None)
            }
        };
        let layout = ModelLayout::new(&model, correlations, machine, beams)
            .map_err(|error| correlation_error(error, correlations))?;
        let layout = if transformed_beam.is_some() {
            layout.with_full_stokes(correlations).map_err(model_error)?
        } else {
            layout
        };
        let (kernels, mut kernel_reservation) = self.admitted_kernels(&layout)?;
        // The operator drops the layout's beams.
        let operator = ModelOperator::new(layout, kernels, GridPrecision::F32);
        if let Some((mut reservation, kept)) = mosaic_state {
            debug_assert_eq!(
                (pointings.capacity() * size_of::<super::mosaic::MosaicPointing>()
                    + antenna_types.capacity()) as u64
                    + mosaic_geometry
                        .as_ref()
                        .map_or(0, |geometry| geometry.bytes()),
                kept,
                "the mosaic state keeps what was admitted for it"
            );
            reservation.retain(kept);
            kernel_reservation.join(reservation);
        }
        let image_beam = beam.filter(|_| machine != FtMachine::Mosaic);
        let distance_m = self
            .fields
            .last()
            .filter(|field| field.distance_m != 0.)
            .map_or(model.distance_m, |field| field.distance_m);
        let mut prediction = if let Some(image) = transformed_beam {
            self.prepare_image_beam(
                model,
                operator,
                image,
                kernel_reservation,
                phase_centres.as_ref(),
            )?
        } else {
            self.prepare(model, operator, image_beam, kernel_reservation)?
        };
        prediction.distance_m = distance_m;
        prediction.phase_centres = phase_centres;
        prediction.pointings = pointings;
        prediction.mosaic_geometry = mosaic_geometry;
        prediction.antenna_types = antenna_types;
        Ok(prediction)
    }

    /// `list` prepared for the session's windows, with `beam` per observed
    /// field, and admitted. The admission is made when the list has been
    /// read: what the prediction will hold, known from the list's length,
    /// and its preparation's scratch. The list's own share of the read's
    /// admission, `held_list`, is released when the list is dropped here.
    fn prepare_components(
        &self,
        label: &str,
        (list, held_list): (ComponentList, Reservation),
        selected_beam: Option<&super::voltage_patterns::ResolvedBeam>,
        phase_centres: Option<&super::from_ms::polynomial::PhaseCentres>,
    ) -> SimulatorResult<ComponentPrediction> {
        let mut squint = selected_beam
            .filter(|beam| self.squint && beam.standard)
            .and_then(|beam| beam.pattern.configured())
            .filter(|beam| beam.squints())
            .map(|beam| -> SimulatorResult<_> {
                Ok(crate::predict::ComponentBeamConfig::squint(
                    beam,
                    self.reference_frequency_hz(),
                    self.beam_angle_increment_rad,
                    super::voltage_patterns::squint_mount(self)?,
                ))
            })
            .transpose()?;
        let beam = selected_beam.map(|beam| &beam.pattern);
        if let Some((offset, reference)) = selected_beam.and_then(|beam| beam.squint) {
            squint = Some(crate::predict::ComponentBeamConfig::offset(
                offset,
                reference,
                self.beam_angle_increment_rad,
                super::voltage_patterns::squint_mount(self)?,
            ));
        }
        if let Some(image) = beam.and_then(super::voltage_patterns::BeamSource::image) {
            squint = Some(crate::predict::ComponentBeamConfig::image(
                image.clone(),
                self.beam_angle_increment_rad,
                super::voltage_patterns::squint_mount(self)?,
            ));
        }
        let radial = beam.filter(|beam| beam.image().is_none());
        if squint.is_none()
            && radial.is_some()
            && list.components().iter().any(|component| {
                !crate::predict::fixed_direction_frame(
                    component.shape().reference_direction().refer(),
                )
            })
        {
            squint = Some(crate::predict::ComponentBeamConfig::unsquinted(
                self.beam_angle_increment_rad,
                super::voltage_patterns::squint_mount(self)?,
            ));
        }
        if self
            .antennas
            .windows(2)
            .any(|pair| pair[0].diameter_m != pair[1].diameter_m)
        {
            tracing::warn!(
                "Heterogeneous array is not supported for simulation from components.  \
                 Primary beam will be applied by telescope name."
            );
        }
        let resources = &self.options.resources;
        let _target_memory = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: COMPONENTS_PHASE,
                memory: (self.scans.len() as u64)
                    .saturating_mul(128)
                    .saturating_add((self.data_descriptions.len() as u64).saturating_mul(256))
                    .saturating_add(128 << 10),
            },
        )
        .map_err(SimulatorError::admission)?;
        let mut bands = HashMap::new();
        let mut windows = Vec::new();
        let window_of_scan: Vec<usize> = self
            .scans
            .iter()
            .map(|scan| {
                *bands
                    .entry((scan.spectral_window_id, scan.polarization_id))
                    .or_insert_with(|| {
                        let window = &self.spectral_windows[scan.spectral_window_id];
                        let id = windows.len();
                        windows.push(ComponentWindow {
                            stored_frequencies: window.stored_frequencies.clone(),
                            first_hz: window.start_frequency_hz,
                            step_hz: window.channel_width_hz,
                            channels: window.channel_count,
                            correlations: self.correlations_for_scan(scan).to_vec(),
                        });
                        id
                    })
            })
            .collect();
        let pattern = radial
            .map(super::voltage_patterns::BeamSource::pattern)
            .transpose()?;
        // A scan is phased on its field's phase centre, as CASA's
        // `VisBuffer` phases it, with the beam centred independently on
        // POINTING. Only equal phase/beam pairs share prepared terms.
        let mut pointings: Vec<(usize, [f64; 2], [f64; 2])> = Vec::new();
        let pointing_of_scan: Vec<usize> = self
            .scans
            .iter()
            .map(|scan| {
                let direction = super::from_ms::polynomial::centre(phase_centres, scan);
                let centre = direction.map(f64::to_bits);
                pointings
                    .iter()
                    .position(|(_, known, beam)| {
                        known.map(f64::to_bits) == centre
                            && beam.map(f64::to_bits) == scan.pointing_rad.map(f64::to_bits)
                    })
                    .unwrap_or_else(|| {
                        pointings.push((pointings.len(), direction, scan.pointing_rad));
                        pointings.len() - 1
                    })
            })
            .collect();
        let [x, y, z] = self.antennas[0].position_itrf_m;
        let frame = self
            .prediction_frame(phase_centres)
            .with_position(casa_core::measures::MPosition::new_itrf(x, y, z));
        let targets = ComponentTargets {
            windows: &windows,
            pointings: &pointings,
            pointing_of_scan: &pointing_of_scan,
            window_of_scan: &window_of_scan,
            beam: pattern.as_ref(),
            frame: &frame,
            squint,
            workers: self
                .options
                .resources
                .close_cores(
                    self.options.resources.prediction_backend()
                        == casa_imaging_runtime::pass::BackendChoice::Metal,
                )
                .streaming_workers,
        };
        let resources = &self.options.resources;
        let preparation = ComponentTargets::preparation_bytes(list.len());
        let mut reservation = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: COMPONENTS_PHASE,
                memory: targets.bytes(list.len()) + preparation,
            },
        )
        .map_err(SimulatorError::admission)?;
        let held_preparation = reservation.split(preparation);
        let prediction = ComponentPrediction::new(&list, targets, reservation).map_err(
            |ComponentRefusal::NotYetImplemented(reason)| {
                SimulatorError::not_yet_implemented(format!(
                    "predict(complist='{label}'): {reason} (#1053)"
                ))
            },
        )?;
        drop(held_preparation);
        tracing::info!(
            components = list.len(),
            bytes = prediction.bytes(),
            "prepared the component list {label}"
        );
        drop(list);
        drop(held_list);
        Ok(prediction)
    }

    /// The correlations of the scans observed so far, which one operator
    /// predicts.
    fn predicted_correlations(&self) -> SimulatorResult<Vec<Vec<Correlation>>> {
        self.check_visibility_correlations("predicted")?;
        let mut groups = Vec::<Vec<Correlation>>::new();
        for scan in &self.scans {
            if !self.data_plan.selection().contains_scan(scan) {
                continue;
            }
            let codes = self.correlations_for_scan(scan);
            if groups.iter().any(|group| {
                group
                    .iter()
                    .map(|c| c.casacore_code())
                    .eq(codes.iter().copied())
            }) {
                continue;
            }
            let group = codes.iter().map(|&code|Correlation::from_casacore_code(code).ok_or_else(|| {
                SimulatorError::not_yet_implemented(format!("predicting correlation code {code} is not yet implemented in casa-rs (#1295)"))
            })).collect::<SimulatorResult<Vec<_>>>()?;
            groups.push(group);
        }
        Ok(groups)
    }

    /// The primary beam `setvp` asks for: the default pattern of OBSERVATION
    /// row 0's telescope at spectral window 0's REF_FREQUENCY
    /// (`VPSkyJones`).
    fn voltage_pattern_beam(
        &self,
    ) -> SimulatorResult<Option<super::voltage_patterns::ResolvedBeam>> {
        if !self.voltage_pattern && !(self.mosaic && self.voltage_pattern_table.is_some()) {
            return Ok(None);
        }
        if let Some(path) = &self.voltage_pattern_table {
            return super::voltage_patterns::read(self, Path::new(&path.value)).map(Some);
        }
        let telescope = self.observing_telescope();
        // PBMath aliases do not imply VPManager registered a simulator default.
        if matches!(telescope, "BIMA" | "NRAO140FT" | "NONE") {
            return Err(SimulatorError::refused(format!(
                "vpmanager does not have a beam for {telescope}; supply a voltage-pattern table"
            )));
        }
        let beam = PrimaryBeam::for_telescope(telescope, self.reference_frequency_hz())
            .ok_or_else(|| {
                SimulatorError::not_yet_implemented(format!(
                    "setvp(dovp=True) for telescope {telescope} is not yet implemented in \
                     casa-rs (#1297)"
                ))
            })?;
        Ok(Some(super::voltage_patterns::ResolvedBeam {
            pattern: super::voltage_patterns::BeamSource::Configured(beam),
            standard: true,
            squint: None,
        }))
    }

    /// OBSERVATION row 0's telescope, whose patterns CASA's `VPSkyJones`
    /// takes (`msc.observation().telescopeName()(0)`).
    pub(super) fn observing_telescope(&self) -> &str {
        self.observations
            .first()
            .map_or(self.telescope.as_str(), |observation| {
                observation.telescope.as_str()
            })
    }

    /// Spectral window 0's REF_FREQUENCY, which picks the VLA's pattern by
    /// band (`VPSkyJones`), Hz.
    pub(super) fn reference_frequency_hz(&self) -> f64 {
        self.spectral_windows
            .first()
            .map_or(0.0, |window| window.reference_frequency_hz)
    }

    /// The remaining fresh total-power beam path requires pointings at
    /// their fields until its displaced-pointing consumer is implemented
    /// in SIM-12/22 (#1299). Interferometric prediction instead keeps the
    /// phase and beam directions separately, correcting CASA's field-only
    /// beam cache (documented in `docs/CASA (C++) bugs.md`).
    /// Admit and prepare `model`'s grids: one set, without `beam` or with
    /// one field observed (the beam centred on it). With several fields
    /// under the beam, the model's planes are held for `close` to prepare
    /// each field's grids ([`Self::hold_for_fields`]). The model and its
    /// image's tile cache are dropped before their preparation or read
    /// admission is released. The prediction keeps `kernels`, the
    /// reservation of the operator's kernels.
    fn prepare(
        &self,
        model: SkyModel,
        operator: ModelOperator,
        beam: Option<&super::voltage_patterns::BeamSource>,
        kernels: Reservation,
    ) -> SimulatorResult<Prediction> {
        let resources = &self.options.resources;
        let (host, policy) = (resources.host(), resources.policy());
        charge_process_caches(host, policy).map_err(SimulatorError::admission)?;
        let point_memory = admit(
            host,
            policy,
            &Demand {
                phase: PREPARATION_PHASE,
                memory: if beam.is_some() {
                    (self.scans.len() as u64)
                        .saturating_mul(64)
                        .saturating_add(256)
                } else {
                    0
                },
            },
        )
        .map_err(SimulatorError::admission)?;
        let mut pointings: Vec<_> = if beam.is_some() {
            self.scans.iter().map(|scan| scan.pointing_rad).collect()
        } else {
            Vec::new()
        };
        pointings.sort_unstable_by_key(|direction| direction.map(f64::to_bits));
        pointings.dedup_by_key(|direction| direction.map(f64::to_bits));
        let _ = &point_memory;
        let pattern = beam
            .map(super::voltage_patterns::BeamSource::pattern)
            .transpose()?;
        let tangent = model.tangent_direction().clone();
        let (grids, reservation) = match pattern {
            Some(pattern) if pointings.len() > 1 => {
                self.hold_for_fields(model, &operator, pattern, &pointings)?
            }
            pattern => {
                let grid_kept =
                    operator.grid_bytes() + pattern.as_ref().map_or(0, |_| BeamPattern::BYTES);
                let scratch = operator.plane_scratch_bytes(&model);
                let free = free_memory(host, policy);
                if model.planes() > 1
                    && (grid_kept + model.cache_bytes() + scratch > free || grid_kept > free / 2)
                {
                    self.hold_for_channel_bands_radial(model, &operator, pattern, &pointings)?
                } else {
                    let field = None;
                    let reservation = admit(
                        host,
                        policy,
                        &Demand {
                            phase: MODEL_PHASE,
                            memory: grid_kept,
                        },
                    )
                    .map_err(SimulatorError::admission)?;
                    let tile_cache = admit(
                        host,
                        policy,
                        &Demand {
                            phase: PREPARATION_PHASE,
                            memory: model.cache_bytes(),
                        },
                    )
                    .map_err(SimulatorError::admission)?;
                    let free = free_memory(host, policy);
                    let workers = (1..=resources.cores().workers.max(1))
                        .rev()
                        .find(|workers| *workers as u64 * scratch <= free)
                        .unwrap_or(1);
                    let preparation = admit(
                        host,
                        policy,
                        &Demand {
                            phase: PREPARATION_PHASE,
                            memory: workers as u64 * scratch,
                        },
                    )
                    .map_err(SimulatorError::admission)?;
                    let team = WorkerTeam::new(workers).map_err(|error| {
                        SimulatorError::raised(format!("the worker team: {error}"))
                    })?;
                    let centre = pattern
                        .as_ref()
                        .map(|pattern| {
                            model
                                .pixel_of(pointings[0])
                                .map(|pixel| (pattern, pixel))
                                .map_err(model_error)
                        })
                        .transpose()?;
                    let prepared = operator.prepare(&model, centre, Some(&team)).inspect(|_| {
                        tracing::info!(
                            planes = model.planes(),
                            grids = 1,
                            workers,
                            bytes = operator.grid_bytes(),
                            "prepared the model {}",
                            model.path().display()
                        );
                    });
                    drop(model);
                    drop(tile_cache);
                    let prepared = prepared.map_err(model_error)?;
                    drop(preparation);
                    (StepGrids::Prepared(field, Box::new(prepared)), reservation)
                }
            }
        };
        Ok(Prediction {
            model: operator,
            tangent,
            frame_measures: self.options.measures.clone(),
            frame_position_itrf_m: self.prediction_location_itrf_m,
            phase_centres: None,
            focus: None,
            distance_m: 0.,
            grids,
            pointings: Vec::new(),
            mosaic_geometry: None,
            antenna_types: Vec::new(),
            _reservation: reservation,
            _kernels: kernels,
        })
    }

    /// `model`'s planes read and held for `close` to prepare the grids of
    /// each of `fields` with `pattern` centred on it, each field's centre
    /// placed on the model's pixels: the planes and the pattern admitted
    /// and kept, the read's scratch (a plane, and the image's tile cache)
    /// admitted while it reads. One field's grids and their preparation on
    /// one worker, the least `close` holds, are admitted and released
    /// again, so a model too large for the budget is refused here, as when
    /// `predict` prepared every field's grids.
    fn hold_for_fields(
        &self,
        model: SkyModel,
        operator: &ModelOperator,
        pattern: BeamPattern,
        pointings: &[[f64; 2]],
    ) -> SimulatorResult<(StepGrids, Reservation)> {
        let resources = &self.options.resources;
        let (host, policy) = (resources.host(), resources.policy());
        let admitted = |phase, memory| {
            admit(host, policy, &Demand { phase, memory }).map_err(SimulatorError::admission)
        };
        let free = free_memory(host, policy);
        let kept = model.held_bytes()
            + BeamPattern::BYTES
            + (size_of::<FieldModel>() + pointings.len() * size_of::<([u64; 2], [f64; 2])>())
                as u64;
        let grids_needed = operator.grid_bytes() + operator.plane_scratch_bytes(&model);
        let read_needed = model.plane_bytes() + model.cache_bytes();
        if model.planes() > 1
            && (kept + grids_needed.max(read_needed) > free
                || kept > free / 2
                || operator.grid_bytes() > free / 2)
        {
            return self.hold_for_channel_bands_radial(model, operator, Some(pattern), pointings);
        }
        let centres = pointings
            .iter()
            .map(|&pointing| {
                Ok((
                    pointing.map(f64::to_bits),
                    model.pixel_of(pointing).map_err(model_error)?,
                ))
            })
            .collect::<SimulatorResult<Vec<_>>>()?;
        let kept = model.held_bytes()
            + BeamPattern::BYTES
            + (size_of::<FieldModel>() + centres.capacity() * size_of::<([u64; 2], [f64; 2])>())
                as u64;
        let reservation = admitted(MODEL_PHASE, kept)?;
        drop(admitted(MODEL_PHASE, grids_needed)?);
        let reading = admitted(PREPARATION_PHASE, read_needed)?;
        let held = model.held().map_err(model_error)?;
        drop(model);
        drop(reading);
        tracing::info!(
            planes = held.planes(),
            pointings = pointings.len(),
            bytes = held.held_bytes(),
            grid_bytes = operator.grid_bytes(),
            "held the model {} for each field's grids",
            held.path().display()
        );
        Ok((
            StepGrids::PerField(Box::new(FieldModel {
                model: held,
                pattern,
                centres,
            })),
            reservation,
        ))
    }
}

/// The first image's already open header, then each later image reopened
/// only when it is prepared. No DATA step is recorded until they all fit.
fn opened_models<'a>(
    first: Option<SkyModel>,
    paths: &'a [&'a Path],
) -> impl Iterator<Item = SimulatorResult<SkyModel>> + 'a {
    first.into_iter().map(Ok).chain(
        paths
            .iter()
            .skip(1)
            .map(|path| SkyModel::open(path).map_err(model_error)),
    )
}

/// The names in `paths` that are not empty.
fn named(paths: &[PathBuf]) -> Vec<&Path> {
    paths
        .iter()
        .map(PathBuf::as_path)
        .filter(|path| !path.as_os_str().is_empty())
        .collect()
}

/// Component list names as one label, comma-separated as CASA's
/// `simobserve` joins them.
fn list_label(paths: &[&Path]) -> String {
    paths
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(",")
}

/// The component lists at `paths` as one list, their components in order,
/// with the label naming them and what [`read_component_list`] holds for
/// each; `None` for no lists.
fn read_component_lists(
    paths: &[&Path],
    resources: &SessionResources,
) -> SimulatorResult<Option<(String, ComponentList, Reservation)>> {
    let mut joined: Option<(ComponentList, Reservation)> = None;
    for path in paths {
        let (list, held) = read_component_list(path, resources)?;
        match &mut joined {
            None => joined = Some((list, held)),
            Some((components, reservation)) => {
                for component in list.into_components() {
                    components.push(component);
                }
                reservation.join(held);
            }
        }
    }
    Ok(joined.map(|(list, held)| (list_label(paths), list, held)))
}

/// The component list at `path`, as `createSkyEquation` reads it: CASA's
/// `False` when the path is not a readable table ("ComponentList … not
/// readable"), and when the table is not a component list CASA reads
/// (`ComponentList`'s constructor throws, and `predict` catches it). The
/// read is admitted within `resources` before it starts; once the list is
/// formed, the list's share of that admission is returned with it and the
/// rest released.
fn read_component_list(
    path: &Path,
    resources: &SessionResources,
) -> SimulatorResult<(ComponentList, Reservation)> {
    if !path.join("table.dat").is_file() {
        return Err(SimulatorError::refused(format!(
            "Failed to create SkyEquation: ComponentList {} not readable",
            path.display()
        )));
    }
    let refused = |error| SimulatorError::refused(format!("Caught exception: {error}"));
    let reading_bytes = ComponentList::read_table_bytes(path).map_err(refused)?;
    let mut reading = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: COMPONENTS_PHASE,
            memory: reading_bytes,
        },
    )
    .map_err(SimulatorError::admission)?;
    let list = ComponentList::read_table(path).map_err(refused)?;
    let held = reading.split(list.bytes().min(reading_bytes));
    Ok((list, held))
}

/// A model that cannot be read or prepared, as CASA reports it: a layout
/// CASA reads and casa-rs does not is not yet implemented; the rest is
/// raised.
fn model_error(error: PredictError) -> SimulatorError {
    match error {
        PredictError::InvalidModel(reason) => {
            SimulatorError::refused(format!("Caught exception: {reason}"))
        }
        PredictError::UnsupportedModel(reason) => SimulatorError::not_yet_implemented(format!(
            "predict from this model is not yet implemented in casa-rs (#1053): {reason}"
        )),
        PredictError::Image { path, .. } => {
            SimulatorError::raised(format!("Unable to open image {path}."))
        }
        other => SimulatorError::raised(format!("Caught exception: {other}")),
    }
}

/// An operator refusal for `correlations`: a correlation set the Stokes I
/// model cannot feed is not yet implemented; the rest is raised.
fn correlation_error(error: PredictError, correlations: &[Correlation]) -> SimulatorError {
    match error {
        PredictError::Operator(OperatorError::Polarization { reason }) => {
            SimulatorError::not_yet_implemented(format!(
                "predicting a Stokes I model into the correlations {correlations:?} is not yet \
                 implemented in casa-rs (#1053): {reason}"
            ))
        }
        other => model_error(other),
    }
}
