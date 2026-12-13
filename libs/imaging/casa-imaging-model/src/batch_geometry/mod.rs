// SPDX-License-Identifier: LGPL-3.0-or-later
//! Row geometry over observation batches: what the imaging operators need
//! of each sample, compiled once from the observation's catalogue and
//! applied to each [`VisibilityBatch`].
//!
//! For each row sample (a time and baseline the caller images) and each
//! chart, the stored UVW reprojected to the chart's phase centre with the
//! phase shift that goes with it ([`GridFtProjection`]); the antennas'
//! pointing directions; their parallactic angles; on AW-projection runs
//! with pointing, the grouped pointing pixel on each chart; and the
//! antennas' aperture classes. For each time, the channel frequencies in
//! the output frame. Each quantity is computed as often as it changes: a
//! reprojection per field and chart, a parallactic angle per antenna,
//! field and time, a pointing direction per antenna and time, a frequency
//! conversion per time.
//!
//! The arithmetic goes through the shared pieces ([`GridFtProjection`],
//! [`ObservationPointingLaw::resolve`](crate::ObservationPointingLaw::resolve),
//! [`AwPointingEpochs`], `casa-types` Measures). It agreed to rounding with
//! the row route it replaced on every T1 run (#932, step 3b), and with
//! itself across stores (`casa-imaging`'s store law).
//!
//! AW pointing groups carry state from epoch to epoch (a time of one
//! partition), in the order the batches arrive: partition by partition,
//! each in time order. [`GeometryTraversal`] holds it for one traversal.
//! A traversal visits every epoch of the partitions it reads.
//!
//! A field that follows an ephemeris ([`FieldEntry::ephemeris`]) is
//! observed towards the body's direction from the observatory at each time,
//! shifted by its phase centre, as CASA's imager evaluates it (casacore
//! shifts by the true angle; the imager adds the observatory and reads the
//! samples at the time's TDB); its reprojections, parallactic angles and
//! frequency conversions are computed per time. A moving phase centre
//! follows a body or source Measures names, each field's own ephemeris
//! (`TRACKFIELD`), or an ephemeris table the caller reads. A conversion
//! into or out of the rest frame needs the source's radial velocity, which
//! the last two give; under any other phase centre a batch that needs one
//! is refused.
//!
//! A cube gridded through LSRK ([`FrequencyFrame::gridded_through_lsrk`])
//! is gridded as CASA grids it: CASA fixes the image's channels in LSRK at
//! the image's anchor (an LSRK conversion layer on the grid's coordinates,
//! `SIImageStore::forwardGrid`) and takes each row to LSRK at its own time
//! (`FTMachine::matchChannel`). A time's frequencies are therefore its LSRK
//! frequencies over `A`, the output frame's LSRK factor at the anchor, so a
//! row at the anchor keeps its own frequencies exactly, as CASA's equal
//! output and native channels convert alike; and its projected baselines
//! are scaled by `A`, so `uvw · ν / c` and the phase-centre phase are those
//! of the LSRK frequency CASA grids at (`GridFT::put`).
//!
//! [`FieldEntry::ephemeris`]: casa_observation::FieldEntry::ephemeris
//! [`FrequencyFrame::gridded_through_lsrk`]: crate::FrequencyFrame::gridded_through_lsrk

mod frames;
mod pointing;
mod projection;

use std::fmt;
use std::mem::size_of;
use std::sync::Arc;

use casa_core::measures::direction::MDirection;
use casa_core::measures::epoch::MEpoch;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::radial_velocity::MRadialVelocity;
use casa_core::measures::{
    EpochRef, MeasureError, MeasuresProvider, MjdHighPrec, PreparedFrequencyConversion,
};
use casa_observation::{
    AntennaId, Catalogue, FieldEphemeris, FieldId, PointingSeries, VisibilityBatch,
};

use self::frames::Frames;
use self::pointing::{TimeContext, TimeDirections};
use self::projection::Chart;
use crate::aw_pointing::{AwPointingEpochs, AwPointingError, AwPointingGrouping};
use crate::compiled_problem::{CompiledProblem, InstrumentModel};
use crate::geometry::{
    DirectionFrame, PhaseCentreLaw, PointingCentreLaw, PointingTimeSampling, SkyDirection,
    SpectralCoordinateSpec, SpectralFrameAnchor,
};
use crate::pointing_law::PointingLawError;
use crate::sample_antennas::{
    AntennaResponseClass, SelectedAntennaResponses, SelectedPointingDirections,
};
use crate::uvw_projection::GridFtProjection;

/// Why batch geometry cannot be formed.
#[derive(Debug, thiserror::Error)]
pub enum BatchGeometryError {
    /// The catalogue lacks what geometry needs, or the batch is not of the
    /// compiled observation.
    #[error("the observation's catalogue {0}")]
    Catalogue(&'static str),
    /// A fixed phase or pointing centre outside J2000.
    #[error("a fixed centre in {0:?} (imaging geometry takes J2000)")]
    FixedCentreFrame(DirectionFrame),
    /// The interpolation grid and the TOPO WCS describe different planes.
    #[error("source LSRK grid does not agree with the anchored TOPO spectral coordinate")]
    SourceGridWcs,
    /// A faceted domain under the mosaic UVW law.
    #[error("a faceted image domain under the mosaic UVW law")]
    FacetedMosaic,
    /// A problem without an image domain.
    #[error("the problem has no image domain to project to")]
    NoImageDomain,
    /// A moving phase centre that is neither `TRACKFIELD`, nor a body or
    /// source Measures names, nor an ephemeris table the caller gave.
    #[error(
        "the moving phase centre {0:?} is not TRACKFIELD, a body or source Measures names, \
         or an ephemeris table"
    )]
    UnsupportedEphemeris(String),
    /// An ephemeris table given for a phase centre that does not move with
    /// one.
    #[error("an ephemeris table for a phase centre that is not a table's")]
    UnusedEphemerisTable,
    /// A field without an ephemeris under a phase centre that follows each
    /// field's own (`TRACKFIELD`).
    #[error("{0:?} follows no ephemeris for TRACKFIELD to track")]
    FieldWithoutEphemeris(FieldId),
    /// A time outside the samples of the ephemeris a direction or velocity
    /// is read from.
    #[error("the ephemeris of {body} does not cover MJD {mjd}")]
    EphemerisCoverage {
        /// The body.
        body: String,
        /// The time asked for, MJD days on the scale it is read at.
        mjd: f64,
    },
    /// A domain whose PSF is centred elsewhere than its model, which no
    /// consumer reads.
    #[error("an image domain with a PSF phase centre of its own")]
    DistinctPsfCentre,
    /// A batch without what geometry reads: stored UVW, time centroids for
    /// centroid-sampled pointing, or pointing samples for an observation
    /// pointing law.
    #[error("the batch carries no {0}")]
    MissingInput(&'static str),
    /// A conversion into or out of the rest frame under a phase centre
    /// that gives no source velocity: only `TRACKFIELD` and an ephemeris
    /// table do.
    #[error("rest-frame frequencies need a source velocity")]
    RestFrameWithoutVelocity,
    /// An antenna the instrument model gives no aperture class.
    #[error("{0:?} has no CASA aperture class")]
    UnclassifiedAntenna(AntennaId),
    /// A Measures conversion failed.
    #[error(transparent)]
    Measures(#[from] MeasureError),
    /// The pointing samples could not be read or evaluated.
    #[error(transparent)]
    Observation(#[from] casa_observation::ObservationError),
    /// The pointing law gives no direction.
    #[error("{antenna:?} at {time_s} s: {law}")]
    Pointing {
        /// The antenna.
        antenna: AntennaId,
        /// The query time, on the partition's time system.
        time_s: f64,
        /// Why.
        law: PointingLawError,
    },
    /// AW pointing pixels could not be formed.
    #[error(transparent)]
    AwPointing(#[from] AwPointingError),
}

/// One chart's reprojection of one sample.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ChartProjection {
    /// The reprojected UVW in metres.
    pub uvw_m: [f64; 3],
    /// The phase shift in metres the gridder applies.
    pub phase_shift_m: f64,
}

impl ChartProjection {
    const ABSENT: Self = Self {
        uvw_m: [f64::NAN; 3],
        phase_shift_m: f64::NAN,
    };
}

/// The geometry of one problem on one observation, compiled once.
pub struct GeometryPlan {
    catalogue: Arc<Catalogue>,
    frames: Frames,
    phase: PhaseCentre,
    /// The main domain's model phase centre, which every chart's target
    /// follows under a moving phase centre.
    anchor: SkyDirection,
    pointing: PointingCentreLaw,
    charts: Vec<Chart>,
    mosaic: bool,
    /// Whether each row's pointing is placed on each chart
    /// ([`BatchGeometry::chart_pointing`]): under the mosaic law, when the
    /// phase centre moves or a chart is outside J2000.
    chart_pointing: bool,
    output_frame: FrequencyRef,
    /// `A`, the factor that takes an output-frame frequency to LSRK at the
    /// image's anchor, for a cube gridded through LSRK.
    output_in_lsrk: Option<f64>,
    /// Factor between the interpolation frequency coordinate and LSRK.
    grid_in_lsrk: f64,
    /// A retained LSRK grid with converted inputs compares native channels
    /// after each Doppler hop, preserving CASA's nearest-weight boundary.
    convert_lsrk_hops: bool,
    parallactic: bool,
    aw_pa: bool,
    responses: Responses,
    aw: Option<AwPointingGrouping>,
}

impl fmt::Debug for GeometryPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GeometryPlan")
            .field("phase", &self.phase)
            .field("pointing", &self.pointing)
            .field("charts", &self.charts.len())
            .field("mosaic", &self.mosaic)
            .field("chart_pointing", &self.chart_pointing)
            .field("output_frame", &self.output_frame)
            .field("output_in_lsrk", &self.output_in_lsrk)
            .field("parallactic", &self.parallactic)
            .field("aw", &self.aw.is_some())
            .finish_non_exhaustive()
    }
}

/// The phase-tracking centre the problem's law resolves to.
enum PhaseCentre {
    /// Each row's own field direction.
    Observation,
    /// A fixed J2000 direction.
    Fixed(SkyDirection),
    /// A body or source Measures names.
    Named(String),
    /// Each field's own ephemeris, without the field's offset from it
    /// (`TRACKFIELD`).
    FieldEphemerides,
    /// The body of an ephemeris table.
    Table(Arc<FieldEphemeris>),
}

impl fmt::Debug for PhaseCentre {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Observation => formatter.write_str("Observation"),
            Self::Fixed(direction) => formatter.debug_tuple("Fixed").field(direction).finish(),
            Self::Named(name) => formatter.debug_tuple("Named").field(name).finish(),
            Self::FieldEphemerides => formatter.write_str("FieldEphemerides"),
            Self::Table(table) => formatter.debug_tuple("Table").field(&table.name()).finish(),
        }
    }
}

impl PhaseCentre {
    /// `law`'s centre: `table`, an ephemeris table the caller read, is the
    /// body a moving law other than `TRACKFIELD` names; without one, that
    /// law names a body or source Measures has a model of.
    fn resolve(
        law: &PhaseCentreLaw,
        table: Option<Arc<FieldEphemeris>>,
        frames: &Frames,
    ) -> Result<Self, BatchGeometryError> {
        Ok(match (law, table) {
            (PhaseCentreLaw::Ephemeris(name), Some(table)) if name != TRACKFIELD => {
                Self::Table(table)
            }
            (_, Some(_)) => return Err(BatchGeometryError::UnusedEphemerisTable),
            (PhaseCentreLaw::Observation, None) => Self::Observation,
            (PhaseCentreLaw::Fixed(direction), None) => Self::Fixed(*direction),
            (PhaseCentreLaw::Ephemeris(name), None) if name == TRACKFIELD => Self::FieldEphemerides,
            (PhaseCentreLaw::Ephemeris(name), None) => {
                frames.check_named(name).map_err(|error| match error {
                    MeasureError::UnknownSourceName { .. } => {
                        BatchGeometryError::UnsupportedEphemeris(name.clone())
                    }
                    error => BatchGeometryError::Measures(error),
                })?;
                Self::Named(name.clone())
            }
        })
    }

    const fn moves(&self) -> bool {
        matches!(
            self,
            Self::Named(_) | Self::FieldEphemerides | Self::Table(_)
        )
    }
}

/// The moving phase-centre law that follows each field's own ephemeris.
const TRACKFIELD: &str = "TRACKFIELD";

/// The aperture classes the instrument model assigns.
enum Responses {
    None,
    /// One class for every antenna.
    Uniform(AntennaResponseClass),
    Heterogeneous {
        classes: Vec<Option<AntennaResponseClass>>,
        envelope: Option<AntennaResponseClass>,
    },
}

/// One traversal's state: the AW pointing groups carried from epoch to
/// epoch. A traversal starts from a new one, so every pass over the same
/// batches gives the same pixels.
#[derive(Debug, Default)]
pub struct GeometryTraversal {
    aw: AwPointingEpochs<AntennaId>,
}

/// The geometry of one batch, in buffers reused from batch to batch.
/// Samples that are not rows hold no geometry (NaN), and neither do the
/// frequencies of a time without rows.
#[derive(Debug, Default)]
pub struct BatchGeometry {
    charts: usize,
    channels: usize,
    projections: Vec<ChartProjection>,
    pointing: Vec<SelectedPointingDirections>,
    parallactic: Vec<[f64; 2]>,
    aw_pa: Vec<f32>,
    aw_pixels: Vec<[f64; 2]>,
    chart_pointing: Vec<SkyDirection>,
    responses: Vec<Option<SelectedAntennaResponses>>,
    frequencies_hz: Vec<f64>,
}

impl BatchGeometry {
    /// Sample `sample`'s reprojection to chart `chart`.
    #[must_use]
    pub fn projection(&self, sample: usize, chart: usize) -> ChartProjection {
        self.projections[sample * self.charts + chart]
    }

    /// Sample `sample`'s antennas' pointing directions (J2000).
    #[must_use]
    pub fn pointing(&self, sample: usize) -> SelectedPointingDirections {
        self.pointing[sample]
    }

    /// Sample `sample`'s antennas' parallactic angles as the polarization
    /// operator takes them (negated), when the problem needs them.
    #[must_use]
    pub fn parallactic_angles(&self, sample: usize) -> Option<[f64; 2]> {
        self.parallactic.get(sample).copied()
    }

    /// The physical parallactic angle of antenna 0 at `time`, before adding
    /// its feed-0 receptor angle (`getPA`, `VisBufferImpl2::feedPa`).
    #[must_use]
    pub fn aw_parallactic_angle(&self, time: usize) -> Option<f32> {
        self.aw_pa.get(time).copied()
    }

    /// Sample `sample`'s AW pointing pixel on chart `chart`, on an AW run
    /// with pointing.
    #[must_use]
    pub fn aw_pointing_pixel(&self, sample: usize, chart: usize) -> Option<[f64; 2]> {
        self.aw_pixels.get(sample * self.charts + chart).copied()
    }

    /// Sample `sample`'s antenna-1 pointing on chart `chart`, in the
    /// chart's frame and less the moving phase centre's shift since the
    /// image's epoch, as CASA's `SimplePBConvFunc::toPix` places a mosaic
    /// row's pointing (`MosaicFT` passes it the shift negated); `None`
    /// where the chart takes the J2000 pointing as it is
    /// ([`Self::pointing`]): a fixed phase centre with every chart in
    /// J2000, or a law other than the mosaic's.
    #[must_use]
    pub fn chart_pointing(&self, sample: usize, chart: usize) -> Option<SkyDirection> {
        self.chart_pointing
            .get(sample * self.charts + chart)
            .copied()
    }

    /// Sample `sample`'s antennas' aperture classes, when the instrument
    /// model assigns them.
    #[must_use]
    pub fn antenna_responses(&self, sample: usize) -> Option<SelectedAntennaResponses> {
        self.responses.get(sample).copied().flatten()
    }

    /// Time `time`'s channel frequencies in the output frame.
    #[must_use]
    pub fn frequencies_hz(&self, time: usize) -> &[f64] {
        &self.frequencies_hz[time * self.channels..(time + 1) * self.channels]
    }
}

impl BatchGeometry {
    /// Bytes the buffers hold, from their capacities: at most
    /// [`GeometryPlan::geometry_bytes`] of the largest batch applied.
    #[must_use]
    pub fn capacity_bytes(&self) -> usize {
        self.projections.capacity() * size_of::<ChartProjection>()
            + self.pointing.capacity() * size_of::<SelectedPointingDirections>()
            + self.parallactic.capacity() * size_of::<[f64; 2]>()
            + self.aw_pa.capacity() * size_of::<f32>()
            + self.aw_pixels.capacity() * size_of::<[f64; 2]>()
            + self.chart_pointing.capacity() * size_of::<SkyDirection>()
            + self.responses.capacity() * size_of::<Option<SelectedAntennaResponses>>()
            + self.frequencies_hz.capacity() * size_of::<f64>()
    }
}

/// `buffer` emptied and filled with `len` copies of `value`, growing to
/// exactly `len` when it must grow.
fn refill<T: Clone>(buffer: &mut Vec<T>, len: usize, value: T) {
    buffer.clear();
    buffer.reserve_exact(len);
    buffer.resize(len, value);
}

impl GeometryPlan {
    /// The geometry of `problem` on the observation `catalogue` describes,
    /// converting with `measures`. `phase_table` is the ephemeris table a
    /// moving phase centre names, when it names one rather than a body
    /// (CASA's `phasecenter` takes both): the caller reads it, since a law
    /// names a table and a body alike.
    ///
    /// # Errors
    ///
    /// [`BatchGeometryError`] for a catalogue without what geometry needs,
    /// a centre law or domain it does not take (among them a moving centre
    /// that is not `TRACKFIELD` and that Measures does not name or has no
    /// model of, without a table), a table for a centre that does not
    /// move, or a failed conversion.
    pub fn compile(
        problem: &CompiledProblem,
        catalogue: &Arc<Catalogue>,
        measures: Arc<dyn MeasuresProvider>,
        phase_table: Option<Arc<FieldEphemeris>>,
    ) -> Result<Self, BatchGeometryError> {
        let frames = Frames::new(catalogue, measures)?;
        let centres = problem.geometry().centres();
        for fixed in [
            match centres.phase_tracking() {
                PhaseCentreLaw::Fixed(direction) => Some(*direction),
                _ => None,
            },
            match centres.pointing() {
                PointingCentreLaw::Fixed(direction) => Some(*direction),
                _ => None,
            },
        ]
        .into_iter()
        .flatten()
        {
            if fixed.frame() != DirectionFrame::J2000 {
                return Err(BatchGeometryError::FixedCentreFrame(fixed.frame()));
            }
        }
        let domains = problem.geometry().domains();
        if domains
            .iter()
            .any(|domain| domain.psf_phase_centre() != domain.model_phase_centre())
        {
            return Err(BatchGeometryError::DistinctPsfCentre);
        }
        let anchor = domains
            .first()
            .ok_or(BatchGeometryError::NoImageDomain)?
            .model_phase_centre();
        let phase = PhaseCentre::resolve(centres.phase_tracking(), phase_table, &frames)?;
        let (charts, mosaic) = projection::charts(problem)?;
        let chart_pointing = mosaic
            && (phase.moves()
                || charts
                    .iter()
                    .any(|chart| chart.centre.frame() != DirectionFrame::J2000));
        let responses = match problem.science().instrument_model() {
            None
            | Some(
                InstrumentModel::CasaEvlaWidebandAwV1
                | InstrumentModel::CasaVlaAwplpg
                | InstrumentModel::CasaVlaAwplpgSquint,
            ) => Responses::None,
            Some(InstrumentModel::CasaAca7mInterferometricDirectPbV1) => {
                Responses::Uniform(AntennaResponseClass::CasaAca7m)
            }
            Some(InstrumentModel::CasaVlaCommon { .. }) => {
                Responses::Uniform(AntennaResponseClass::CasaVla)
            }
            Some(InstrumentModel::CasaEvlaCommonInterferometricResponseV1) => {
                Responses::Uniform(AntennaResponseClass::CasaEvla)
            }
            Some(InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1) => {
                let classes = frames.alma_aca_classes(catalogue);
                let envelope = AntennaResponseClass::family_envelope(&classes);
                Responses::Heterogeneous { classes, envelope }
            }
            Some(InstrumentModel::CasaAiryHeterogeneousInterferometricResponseV1) => {
                let classes = frames.airy_classes();
                let envelope = AntennaResponseClass::family_envelope(&classes);
                Responses::Heterogeneous { classes, envelope }
            }
        };
        let spectral = problem.geometry().spectral();
        let output_in_lsrk = output_in_lsrk(spectral, &frames)?;
        let grid_in_lsrk = interpolation_frequency_scale(spectral, output_in_lsrk)?;
        Ok(Self {
            catalogue: Arc::clone(catalogue),
            output_in_lsrk,
            grid_in_lsrk,
            convert_lsrk_hops: spectral.reporting_conversions().is_some(),
            frames,
            phase,
            anchor,
            pointing: centres.pointing().clone(),
            charts,
            mosaic,
            chart_pointing,
            output_frame: spectral.output_frame().frequency_ref(),
            parallactic: problem.requires_parallactic_angles(),
            aw_pa: problem
                .science()
                .measurement_equation()
                .aw_projection()
                .is_some()
                || (problem.requires_parallactic_angles()
                    && matches!(
                        problem.science().instrument_model(),
                        Some(InstrumentModel::CasaVlaAwplpg | InstrumentModel::CasaVlaAwplpgSquint)
                    )),
            responses,
            aw: AwPointingGrouping::new(problem)?,
        })
    }

    /// The number of charts, domain-major with each faceted domain's facets
    /// in turn.
    #[must_use]
    pub fn charts(&self) -> usize {
        self.charts.len()
    }

    /// Factor converting an output-frame frequency to LSRK at the image's
    /// anchor, when the image has an LSRK conversion layer.
    #[must_use]
    pub const fn output_lsrk_factor(&self) -> Option<f64> {
        self.output_in_lsrk
    }

    /// Convert a frequency on the resampler's grid into the frequency
    /// used for gridder UVW. For an anchored TOPO or BARY cube this takes
    /// the grid's coordinate into LSRK, and is also used with the
    /// unrotated W in AW prediction.
    #[must_use]
    pub const fn gridding_frequency_scale(&self) -> f64 {
        self.grid_in_lsrk
    }

    /// Scale mapping `domain_spectral`'s grid coordinate into the batch
    /// geometry's row-frequency coordinate (`1.0` when identical to the main
    /// domain or when grids are already evaluated in LSRK).
    pub fn domain_resampler_frequency_scale(
        &self,
        domain_spectral: &SpectralCoordinateSpec,
    ) -> Result<f64, BatchGeometryError> {
        let Some(main_lsrk) = self.output_in_lsrk else {
            return Ok(1.0);
        };
        if domain_spectral.has_source_lsrk_grid() {
            return Ok(1.0);
        }
        let Some(domain_lsrk) = output_in_lsrk(domain_spectral, &self.frames)? else {
            return Ok(1.0);
        };
        if domain_lsrk == main_lsrk {
            return Ok(1.0);
        }
        Ok(domain_lsrk / self.grid_in_lsrk)
    }

    /// Whether [`Self::apply`] needs the batch's pointing samples.
    #[must_use]
    pub fn reads_pointing(&self) -> bool {
        matches!(self.pointing, PointingCentreLaw::Observation(_))
    }

    /// Whether [`Self::apply`] uses A/W projection's pointing coverage.
    #[must_use]
    pub const fn reads_aw_pointing(&self) -> bool {
        self.aw.is_some()
    }

    /// Whether [`Self::apply`] needs the batch's time centroids: the
    /// pointing law samples each row's pointing at its time centroid.
    #[must_use]
    pub fn reads_time_centroids(&self) -> bool {
        matches!(
            &self.pointing,
            PointingCentreLaw::Observation(law)
                if law.time_sampling() == PointingTimeSampling::VisibilityTimeCentroid
        )
    }

    /// At most the bytes the plan has come to hold beyond its compiled
    /// state: the parallactic angles of every (time, time scale, field) a
    /// batch with rows has asked for, one per antenna, kept for the
    /// observation's other partitions, and the table that finds them. Once
    /// a traversal has read every batch it holds, for each distinct (time,
    /// field) with rows, 8 bytes an antenna and at most about 80 bytes of
    /// table: the size step 4's admission charges. The table's share is bounded from the standard
    /// table's layout; a counting law (`batch_geometry_memory`) holds the
    /// bound to what is allocated.
    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.frames.parallactic_bytes()
    }

    /// At most what [`Self::cached_bytes`] reports once a traversal has
    /// read rows at `keys` distinct (time, field) pairs, known before any
    /// batch is read: the source's admission charges it. Zero when the
    /// problem needs no parallactic angle.
    #[must_use]
    pub fn cache_bound(&self, keys: usize) -> usize {
        if self.parallactic {
            self.frames.parallactic_bound(keys)
        } else {
            0
        }
    }

    /// The bytes a [`BatchGeometry`] holds for a batch of `samples` samples
    /// over `times` times of `channels` channels
    /// ([`BatchGeometry::capacity_bytes`] after [`Self::apply`] on the
    /// largest such batch).
    #[must_use]
    pub fn geometry_bytes(&self, samples: usize, times: usize, channels: usize) -> usize {
        let charts = self.charts.len();
        let mut per_sample =
            charts * size_of::<ChartProjection>() + size_of::<SelectedPointingDirections>();
        if self.parallactic {
            per_sample += size_of::<[f64; 2]>();
        }
        if self.aw.is_some() {
            per_sample += charts * size_of::<[f64; 2]>();
        }
        if self.chart_pointing {
            per_sample += charts * size_of::<SkyDirection>();
        }
        if !matches!(self.responses, Responses::None) {
            per_sample += size_of::<Option<SelectedAntennaResponses>>();
        }
        samples * per_sample
            + times * channels * size_of::<f64>()
            + usize::from(self.aw_pa) * times * size_of::<f32>()
    }

    /// CASA's aperture classes of the observation's antennas under the
    /// instrument model, sorted and without repeats: the dishes a mosaic's
    /// kernel set keys on (`HetArrayConvFunc::findAntennaSizes`); none
    /// without an aperture response.
    #[must_use]
    pub fn aperture_classes(&self) -> Vec<AntennaResponseClass> {
        let mut classes = match &self.responses {
            Responses::None => Vec::new(),
            Responses::Uniform(class) => vec![*class],
            Responses::Heterogeneous { classes, .. } => {
                classes.iter().copied().flatten().collect::<Vec<_>>()
            }
        };
        classes.sort_unstable();
        classes.dedup();
        classes
    }

    /// The factor that takes a frequency in `frame`, observed towards
    /// field `field` at `time_mjd_s` on `scale`, to the output frame:
    /// [`Self::apply`] gives each channel its native frequency times this
    /// factor, to rounding. A source sizes a wave's channel window from it
    /// without reading a batch.
    ///
    /// # Errors
    ///
    /// As [`Self::apply`]'s frequency conversion: a conversion into or out
    /// of the rest frame without a source velocity, a field's ephemeris
    /// that does not cover the time, or a failed conversion.
    pub fn frequency_factor(
        &self,
        frame: FrequencyRef,
        field: FieldId,
        time_mjd_s: f64,
        scale: EpochRef,
    ) -> Result<f64, BatchGeometryError> {
        Ok(self.frequency_converter(frame, field, time_mjd_s, scale)?(
            1.0,
        ))
    }

    /// Prepare the same channel-centre conversion as [`Self::apply`].
    /// A wave uses it to recover the selected channel centres it did not
    /// read, including the first pair needed for linear interpolation.
    ///
    /// # Errors
    ///
    /// As [`Self::frequency_factor`].
    pub fn frequency_converter(
        &self,
        frame: FrequencyRef,
        field: FieldId,
        time_mjd_s: f64,
        scale: EpochRef,
    ) -> Result<impl Fn(f64) -> f64, BatchGeometryError> {
        let direction = self.frames.field_at(field, time_mjd_s, scale)?;
        let conversion =
            self.frequency_conversion((time_mjd_s, scale), field, &direction, frame)?;
        Ok(move |frequency_hz| conversion.convert_hz(frequency_hz))
    }

    /// The geometry of `batch`'s row samples (`rows`, one flag a sample)
    /// into `out`; `pointing` holds the batch partition's samples over its
    /// times when [`Self::reads_pointing`].
    ///
    /// # Errors
    ///
    /// [`BatchGeometryError`] for a batch of another observation or without
    /// what geometry reads, frequencies to convert into or out of the rest
    /// frame, a failed conversion, or a pointing law that gives no
    /// direction.
    ///
    /// # Panics
    ///
    /// If `rows` does not have one flag for each sample.
    pub fn apply(
        &self,
        batch: &VisibilityBatch<'_>,
        rows: &[bool],
        pointing: Option<&PointingSeries>,
        traversal: &mut GeometryTraversal,
        out: &mut BatchGeometry,
    ) -> Result<(), BatchGeometryError> {
        assert_eq!(rows.len(), batch.samples(), "one row flag a sample");
        if !Arc::ptr_eq(batch.catalogue, &self.catalogue) {
            return Err(BatchGeometryError::Catalogue(
                "the batch belongs to is not the compiled one",
            ));
        }
        let uvw = batch
            .group
            .uvw
            .ok_or(BatchGeometryError::MissingInput("UVW"))?;
        self.reset(batch, out);
        let scale = batch.time.reference();
        let samples_per_time = batch.samples_per_time();
        let mjd_origin = MjdHighPrec::new(0.0, 0.0);
        let mut reprojections: Option<(FieldId, Vec<Option<GridFtProjection>>)> = None;
        let mut directions = TimeDirections::default();
        for time in 0..batch.times() {
            let samples = time * samples_per_time..(time + 1) * samples_per_time;
            if !rows[samples.clone()].iter().any(|row| *row) {
                continue;
            }
            let time_mjd_s = batch.time.seconds_since(time, mjd_origin);
            let field = batch.field[time];
            let field_direction = self.frames.field_at(field, time_mjd_s, scale)?;
            let (longitude, latitude) = field_direction.as_angles();
            let observation = SkyDirection::new(DirectionFrame::J2000, longitude, latitude);
            let context = TimeContext {
                batch,
                time,
                time_mjd_s,
                field,
                phase: self.phase_direction(time_mjd_s, scale, field, observation)?,
                observation,
                rows,
            };
            if self.time_varying()
                || self.frames.moves(field)
                || reprojections
                    .as_ref()
                    .is_none_or(|(known, _)| *known != field)
            {
                reprojections = Some((field, self.reprojections(&context, &field_direction)?));
            }
            let machines = &reprojections.as_ref().expect("reprojections formed").1;
            // Convert the grid's coordinate to LSRK wavelengths.
            let in_lsrk = self.gridding_frequency_scale();
            for sample in context.row_samples() {
                let raw = uvw.metres_at(sample);
                for (chart, machine) in machines.iter().enumerate() {
                    let (uvw_m, phase_shift_m) =
                        machine.map_or((raw, 0.0), |machine| machine.apply(raw));
                    out.projections[sample * out.charts + chart] = ChartProjection {
                        uvw_m: uvw_m.map(|metres| metres * in_lsrk),
                        phase_shift_m: phase_shift_m * in_lsrk,
                    };
                }
            }
            self.antenna_quantities(&context, &field_direction, out)?;
            directions.clear();
            self.pointing_directions(&context, pointing, &mut directions, out)?;
            if self.chart_pointing {
                self.chart_pointings(&context, out)?;
            }
            if let Some(grouping) = &self.aw {
                let series =
                    pointing.ok_or(BatchGeometryError::MissingInput("pointing samples"))?;
                self.aw_pixels(
                    &context,
                    series,
                    grouping,
                    &mut directions,
                    &mut traversal.aw,
                    out,
                )?;
            }
            let conversion = self.frequency_conversion(
                (time_mjd_s, scale),
                field,
                &field_direction,
                batch.frequency.reference(),
            )?;
            let channels = out.channels;
            for (slot, frequency) in out.frequencies_hz[time * channels..(time + 1) * channels]
                .iter_mut()
                .zip(batch.frequency.hz())
            {
                *slot = conversion.convert_hz(*frequency);
            }
        }
        Ok(())
    }

    /// Size `out` for `batch`, every sample without geometry.
    /// Each buffer is reserved exactly, so it holds what the largest batch
    /// needs and no more ([`Self::geometry_bytes`]).
    fn reset(&self, batch: &VisibilityBatch<'_>, out: &mut BatchGeometry) {
        let samples = batch.samples();
        out.charts = self.charts.len();
        out.channels = batch.channel_count();
        refill(
            &mut out.projections,
            samples * out.charts,
            ChartProjection::ABSENT,
        );
        let nowhere = SkyDirection::new(DirectionFrame::J2000, f64::NAN, f64::NAN);
        refill(
            &mut out.pointing,
            samples,
            SelectedPointingDirections {
                antenna1: nowhere,
                antenna2: nowhere,
            },
        );
        let parallactic = if self.parallactic { samples } else { 0 };
        refill(&mut out.parallactic, parallactic, [f64::NAN; 2]);
        refill(
            &mut out.aw_pa,
            usize::from(self.aw_pa) * batch.times(),
            f32::NAN,
        );
        let aw = if self.aw.is_some() {
            samples * out.charts
        } else {
            0
        };
        refill(&mut out.aw_pixels, aw, [f64::NAN; 2]);
        let charted = if self.chart_pointing {
            samples * out.charts
        } else {
            0
        };
        refill(&mut out.chart_pointing, charted, nowhere);
        let responses = if matches!(self.responses, Responses::None) {
            0
        } else {
            samples
        };
        refill(&mut out.responses, responses, None);
        refill(
            &mut out.frequencies_hz,
            batch.times() * out.channels,
            f64::NAN,
        );
    }

    /// Whether the charts' targets move with time: a moving phase centre,
    /// or a chart centre outside J2000.
    fn time_varying(&self) -> bool {
        self.phase.moves()
            || self
                .charts
                .iter()
                .any(|chart| chart.centre.frame() != DirectionFrame::J2000)
    }

    /// Each chart's reprojection of the time's rows, observed towards the
    /// field's J2000 phase centre `field` at the time.
    fn reprojections(
        &self,
        context: &TimeContext<'_, '_>,
        field: &MDirection,
    ) -> Result<Vec<Option<GridFtProjection>>, BatchGeometryError> {
        let scale = context.batch.time.reference();
        let shift = self.moving_shift(context.time_mjd_s, scale, context.phase)?;
        self.charts
            .iter()
            .map(|chart| {
                if chart.centre.frame() != DirectionFrame::J2000
                    && shift.is_none()
                    && !chart.faceted
                {
                    let frame = self.frames.observatory_at(context.time_mjd_s, scale);
                    return projection::native_reprojection(field, chart, &frame, self.mosaic)
                        .map(Some)
                        .map_err(Into::into);
                }
                let mut target = self.frames.j2000(
                    context.time_mjd_s,
                    scale,
                    [chart.centre.longitude_rad(), chart.centre.latitude_rad()],
                    chart.centre.frame().direction_ref(),
                )?;
                if let Some([longitude, latitude]) = shift {
                    if self.mosaic {
                        let (field_lon, field_lat) = field.as_angles();
                        let shifted_field = MDirection::from_angles(
                            field_lon + longitude,
                            field_lat + latitude,
                            DirectionFrame::J2000.direction_ref(),
                        );
                        let target = MDirection::from_angles(
                            target[0],
                            target[1],
                            DirectionFrame::J2000.direction_ref(),
                        );
                        return Ok(Some(GridFtProjection::mosaic_through_shifted_field(
                            field,
                            &shifted_field,
                            &target,
                        )));
                    }
                    target[0] += longitude;
                    target[1] += latitude;
                }
                Ok(projection::reprojection(
                    context.observation,
                    field,
                    target,
                    chart.faceted,
                    self.mosaic,
                ))
            })
            .collect()
    }

    /// The parallactic angles and aperture classes of the time's rows,
    /// observed towards `field`, the field's J2000 phase centre at the time.
    fn antenna_quantities(
        &self,
        context: &TimeContext<'_, '_>,
        field: &MDirection,
        out: &mut BatchGeometry,
    ) -> Result<(), BatchGeometryError> {
        let per_time = context.batch.samples_per_time();
        let angles = if self.parallactic {
            let mut antennas = context.row_antennas();
            if self.aw_pa && antennas.first() != Some(&AntennaId(0)) {
                antennas.push(AntennaId(0));
            }
            let angles = self.frames.parallactic_angles(
                (context.time_mjd_s, context.batch.time.reference()),
                context.field,
                field,
                &antennas,
            )?;
            if self.aw_pa {
                out.aw_pa[context.time] = angles[0] as f32;
            }
            Some(angles)
        } else {
            None
        };
        for sample in context.row_samples() {
            let baseline = context.batch.baselines[sample % per_time];
            if let Some(angles) = &angles {
                out.parallactic[sample] = [
                    -angles[baseline.antenna1.0 as usize],
                    -angles[baseline.antenna2.0 as usize],
                ];
            }
            if let Some(responses) = out.responses.get_mut(sample) {
                *responses = self.antenna_responses(baseline.antenna1, baseline.antenna2)?;
            }
        }
        Ok(())
    }

    /// The phase-tracking direction at `time_mjd_s` of rows of `field`
    /// observed in `observation`.
    fn phase_direction(
        &self,
        time_mjd_s: f64,
        scale: EpochRef,
        field: FieldId,
        observation: SkyDirection,
    ) -> Result<SkyDirection, BatchGeometryError> {
        let moving = match &self.phase {
            PhaseCentre::Observation => return Ok(observation),
            PhaseCentre::Fixed(direction) => return Ok(*direction),
            PhaseCentre::Named(name) => self.frames.named(time_mjd_s, scale, name)?,
            PhaseCentre::FieldEphemerides => self.frames.ephemeris_direction(
                self.frames
                    .field_ephemeris(field)
                    .ok_or(BatchGeometryError::FieldWithoutEphemeris(field))?,
                time_mjd_s,
                scale,
            )?,
            PhaseCentre::Table(table) => {
                self.frames.ephemeris_direction(table, time_mjd_s, scale)?
            }
        };
        let (longitude, latitude) = moving.as_angles();
        Ok(SkyDirection::new(
            DirectionFrame::J2000,
            longitude,
            latitude,
        ))
    }

    /// The source's radial velocity at `time_mjd_s` for rows of `field`,
    /// under a phase centre that follows an ephemeris: `TRACKFIELD`'s
    /// field ephemeris or the table's. `None` under any other.
    fn source_velocity(
        &self,
        (time_mjd_s, scale): (f64, EpochRef),
        field: FieldId,
    ) -> Result<Option<MRadialVelocity>, BatchGeometryError> {
        let ephemeris = match &self.phase {
            PhaseCentre::FieldEphemerides => self
                .frames
                .field_ephemeris(field)
                .ok_or(BatchGeometryError::FieldWithoutEphemeris(field))?,
            PhaseCentre::Table(table) => table,
            PhaseCentre::Observation | PhaseCentre::Fixed(_) | PhaseCentre::Named(_) => {
                return Ok(None);
            }
        };
        Ok(Some(
            self.frames
                .ephemeris_velocity(ephemeris, time_mjd_s, scale)?,
        ))
    }

    /// Under a moving phase centre, its offset at `time_mjd_s` from the
    /// main domain's model phase centre, which every chart's target
    /// follows.
    fn moving_shift(
        &self,
        time_mjd_s: f64,
        scale: EpochRef,
        phase: SkyDirection,
    ) -> Result<Option<[f64; 2]>, BatchGeometryError> {
        if !self.phase.moves() {
            return Ok(None);
        }
        let anchor = self.frames.j2000(
            time_mjd_s,
            scale,
            [self.anchor.longitude_rad(), self.anchor.latitude_rad()],
            self.anchor.frame().direction_ref(),
        )?;
        Ok(Some([
            phase.longitude_rad() - anchor[0],
            phase.latitude_rad() - anchor[1],
        ]))
    }

    /// The aperture classes of a baseline's antennas and their family.
    fn antenna_responses(
        &self,
        antenna1: AntennaId,
        antenna2: AntennaId,
    ) -> Result<Option<SelectedAntennaResponses>, BatchGeometryError> {
        Ok(match &self.responses {
            Responses::None => None,
            Responses::Uniform(class) => Some(SelectedAntennaResponses {
                antenna1: *class,
                antenna2: *class,
                family_envelope: *class,
            }),
            Responses::Heterogeneous { classes, envelope } => {
                let class = |antenna: AntennaId| {
                    classes
                        .get(antenna.0 as usize)
                        .copied()
                        .flatten()
                        .ok_or(BatchGeometryError::UnclassifiedAntenna(antenna))
                };
                Some(SelectedAntennaResponses {
                    antenna1: class(antenna1)?,
                    antenna2: class(antenna2)?,
                    family_envelope: envelope
                        .ok_or(BatchGeometryError::UnclassifiedAntenna(antenna1))?,
                })
            }
        })
    }

    /// The conversion of frequencies in `source` at `time_mjd_s` to the
    /// output frame, in the observatory's frame towards `direction`, field
    /// `field`'s direction at the time (CASA's visibility iterator converts
    /// towards the field's own direction, whatever the imaging phase
    /// centre), with the source's radial velocity when the conversion is
    /// into or out of the rest frame ([`Self::source_velocity`]).
    fn frequency_conversion(
        &self,
        (time_mjd_s, scale): (f64, EpochRef),
        field: FieldId,
        direction: &MDirection,
        source: FrequencyRef,
    ) -> Result<RowFrequencies, BatchGeometryError> {
        if self.output_in_lsrk.is_some() && source != FrequencyRef::REST {
            // Rows convert at their own time to the interpolation grid's
            // frequency coordinate. A source-defined grid is already in LSRK.
            let frame = self
                .frames
                .observatory_at(time_mjd_s, scale)
                .with_direction(direction.clone());
            let lsrk = PreparedFrequencyConversion::new(
                source,
                FrequencyRef::LSRK,
                Some(&frame),
                Some(&frame),
            )?;
            if self.convert_lsrk_hops {
                return Ok(RowFrequencies::Direct(lsrk));
            }
            return Ok(RowFrequencies::ThroughLsrk(
                lsrk.convert_hz(1.0) / self.grid_in_lsrk,
            ));
        }
        if source == self.output_frame {
            return Ok(RowFrequencies::Direct(PreparedFrequencyConversion::new(
                source, source, None, None,
            )?));
        }
        let mut frame = self
            .frames
            .observatory_at(time_mjd_s, scale)
            .with_direction(direction.clone());
        if source == FrequencyRef::REST || self.output_frame == FrequencyRef::REST {
            let velocity = self
                .source_velocity((time_mjd_s, scale), field)?
                .ok_or(BatchGeometryError::RestFrameWithoutVelocity)?;
            frame = frame.with_radial_velocity(velocity);
        }
        Ok(RowFrequencies::Direct(PreparedFrequencyConversion::new(
            source,
            self.output_frame,
            Some(&frame),
            Some(&frame),
        )?))
    }
}

/// How one time's channel frequencies reach the output frame.
enum RowFrequencies {
    /// Straight to the output frame, hop by hop.
    Direct(PreparedFrequencyConversion),
    /// To LSRK at the time, then to the output frame by the factor at the
    /// image's anchor: one factor.
    ThroughLsrk(f64),
}

impl RowFrequencies {
    fn convert_hz(&self, frequency_hz: f64) -> f64 {
        match self {
            Self::Direct(conversion) => conversion.convert_hz(frequency_hz),
            Self::ThroughLsrk(factor) => frequency_hz * factor,
        }
    }
}

/// The interpolation grid and its UVW scale share a frequency coordinate.
/// Verify that the retained LSRK grid represents the anchored TOPO planes.
fn interpolation_frequency_scale(
    spectral: &SpectralCoordinateSpec,
    output_in_lsrk: Option<f64>,
) -> Result<f64, BatchGeometryError> {
    let factor = output_in_lsrk.unwrap_or(1.0);
    if !spectral.has_source_lsrk_grid() {
        return Ok(factor);
    }
    let [_, first, step] = spectral.linear_grid().expect("source LSRK grid is linear");
    let channels = spectral.output_channels();
    let last = first + (channels - 1) as f64 * step;
    let world = [0, channels - 1]
        .map(|plane| spectral.channel_centre_hz(plane).expect("in-range plane") * factor);
    // Forward and reverse Doppler hops, plus regridChanBounds' stepping
    // and linearization, incur roundoff proportional to the channel count.
    // The two grids must also agree on the identity of the edge channels.
    let relative_bound = 16.0 * (channels as f64 + 1.0) * f64::EPSILON;
    for (actual, expected) in world.into_iter().zip([first, last]) {
        let bound = (expected * relative_bound).min(step.abs() / 2.0);
        if !actual.is_finite() || (actual - expected).abs() > bound {
            return Err(BatchGeometryError::SourceGridWcs);
        }
    }
    Ok(1.0)
}

/// `A`, the factor that takes `spectral`'s output frame to LSRK at its
/// anchor, for a cube gridded through LSRK: CASA's LSRK conversion layer at
/// the image's epoch and reference direction, from the observatory the rows
/// convert from, as CASA's grid and rows share one.
fn output_in_lsrk(
    spectral: &SpectralCoordinateSpec,
    frames: &Frames,
) -> Result<Option<f64>, BatchGeometryError> {
    let output = spectral.output_frame();
    let SpectralFrameAnchor::Conversion {
        epoch, direction, ..
    } = spectral.anchor()
    else {
        return Ok(None);
    };
    if !output.gridded_through_lsrk() {
        return Ok(None);
    }
    let frame = frames
        .observatory_at_epoch(MEpoch::from_mjd(
            epoch.mjd_days(),
            epoch.scale().epoch_ref(),
        ))
        .with_direction(MDirection::from_angles(
            direction.longitude_rad(),
            direction.latitude_rad(),
            direction.frame().direction_ref(),
        ));
    let factor = PreparedFrequencyConversion::new(
        output.frequency_ref(),
        FrequencyRef::LSRK,
        Some(&frame),
        Some(&frame),
    )?
    .convert_hz(1.0);
    Ok(Some(factor))
}

#[cfg(test)]
mod source_grid_tests {
    use super::*;
    use crate::{DopplerConvention, FrequencyFrame, RestFrequency, SourceLsrkGrid, SpectralWcs};

    #[test]
    fn source_grid_must_identify_the_anchored_topo_planes() {
        let factor = 0.99995;
        let first = 1.0e9;
        let step = 50.0e6;
        let spectral = SpectralCoordinateSpec::new(
            FrequencyFrame::Lsrk,
            FrequencyFrame::Topocentric,
            SpectralFrameAnchor::NotApplicable,
            SpectralWcs::Linear {
                channels: 5,
                reference_pixel: 0.0,
                reference_frequency_hz: first / factor,
                increment_hz: step / factor,
            },
            RestFrequency::NotApplicable,
            DopplerConvention::Radio,
        );
        let grid = |first_hz, increment_hz| {
            Some(SourceLsrkGrid {
                first_hz,
                increment_hz,
                reporting_conversions: None,
                terminal_plane_outside: false,
            })
        };
        let correct = spectral.clone().with_source_lsrk_grid(grid(first, step));
        assert_eq!(
            interpolation_frequency_scale(&correct, Some(factor)).unwrap(),
            1.0
        );
        for wrong in [[first + step, step], [first, step * 2.0]] {
            let wrong = spectral
                .clone()
                .with_source_lsrk_grid(grid(wrong[0], wrong[1]));
            assert!(matches!(
                interpolation_frequency_scale(&wrong, Some(factor)),
                Err(BatchGeometryError::SourceGridWcs)
            ));
        }
    }
}
