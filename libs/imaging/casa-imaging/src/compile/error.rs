// SPDX-License-Identifier: LGPL-3.0-or-later

//! The failures of compiling a request against its MeasurementSet and of
//! deploying the compiled run, each one a user can act on.

use std::collections::BTreeSet;
use std::path::PathBuf;

use casa_coordinates::ProjectionType;
use casa_core::measures::{
    direction::DirectionRef, doppler::DopplerRef, epoch::EpochRef, frequency::FrequencyRef,
};
use casa_imaging_model::InstrumentModel;

/// Why a request could not be compiled against its MeasurementSet, or the
/// compiled run could not be deployed.
///
/// Every variant names something the user can change: the request, the
/// MeasurementSet, an input file or the resource policy. A failure no user
/// action can cause is a bug and panics with the invariant it broke.
#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    /// The initial MVC execution cannot honour this run's controls yet.
    #[error(
        "MVC requires one LSRK MeasurementSet and no model-column or virtual-model writes. \
         Use one field, up to two for squinted AWP2, or multiple fields for mosaic. \
         For CLEAN use a spatial-only user region or full mask and set nsigma=0 unless using \
         the explicit SDINT grid. To continue CLEAN with the standard gridder, recalculate \
         the residual or supply both the saved PSF and residual (#1069)"
    )]
    MvcExecutionUnsupported,
    /// The additional MVC view is not yet bounded for this configuration.
    #[error(
        "MVC supports one fixed-centre Stokes I domain and two Taylor terms, with natural weighting for a single standard or W-projection facet, a flat-noise mosaic or AW projection, or unsquinted zero-W AWP2, or uniform weighting for squinted AWP2 (#1069, #1071)"
    )]
    MvcViewUnsupported,
    /// CASA MVC could not choose enough output channels for its Taylor terms.
    #[error("invalid MVC cube depth: {reason} (#1069)")]
    MvcCubeDepth {
        /// The invalid band or channel count.
        reason: &'static str,
    },
    /// The selected observation falls outside the initial AWP2 branch.
    #[error(
        "AWP2 currently requires fixed VLA or EVLA fields and L-band TOPO data from one MeasurementSet, with one continuum window, single-channel windows for multi-window MT-MFS, or nearest interpolation for a cube that includes multichannel windows (#1071)"
    )]
    Awp2Selection,
    /// AWPLPG would evaluate a buffer with no valid cross-row at MJD zero.
    #[error(
        "AWP2 squint with an integration that has no unflagged cross-correlation uses an MJD-zero PA in CASA and is unsupported (#1071)"
    )]
    Awp2FlaggedPaEpoch,
    /// The required physical dish surface could not be located.
    #[error(
        "AWP2 needs the VLA dish surface: supply evla_surface or install VLA.surface under ~/.casa/data/nrao/VLA/"
    )]
    Awp2SurfacePath,
    /// Existing products require CASA restart, which is not implemented yet.
    #[error(
        "existing image product {path:?}: this CASA restart configuration is not implemented yet (#944); previous products were preserved; choose a new imagename and, when applicable, supply the previous model with startmodel"
    )]
    ExistingImageProduct {
        /// The occupied scientific product path.
        path: PathBuf,
    },
    /// The existing image cannot be reused under the requested continuation.
    #[error("cannot restart from {path:?}: {reason}; previous products were preserved (#944)")]
    Restart {
        /// Existing product.
        path: PathBuf,
        /// Incompatible request or image header.
        reason: String,
    },
    /// The output namespace could not be inspected before a run.
    #[error("cannot inspect output directory {path:?}: {source}")]
    InspectOutputDirectory {
        /// The directory containing the output prefix.
        path: PathBuf,
        /// The filesystem failure.
        source: std::io::Error,
    },
    /// The MeasurementSet, or one of its subtables or columns, could not be
    /// read.
    #[error(transparent)]
    MeasurementSet(#[from] casa_ms::MsError),
    /// The resource policy leaves too little memory for opening the
    /// observation or compile's survey of it.
    #[error(transparent)]
    Admission(#[from] casa_imaging_runtime::Admission),
    /// The selection cannot be read through the observation's partitions.
    #[error(transparent)]
    Partitions(#[from] super::PartitionSelectionError),
    /// The MeasurementSet could not be opened as an observation: a store
    /// the observation boundary refuses, or rows its grids cannot hold.
    #[error(transparent)]
    Opening(#[from] casa_observation::ObservationError),
    /// The resolved observation could not be compiled.
    #[error(transparent)]
    Observation(#[from] casa_imaging_model::CompileObservationError),
    /// A named, external or attached ephemeris could not be bound.
    #[error(transparent)]
    Ephemeris(#[from] casa_ms::PhaseCentreEphemerisError),
    /// A direction could not be converted between frames.
    #[error(transparent)]
    Measures(#[from] casa_core::measures::MeasureError),
    /// A mask box, mask plan or mask reprojection is invalid.
    #[error(transparent)]
    Mask(#[from] casa_imaging_deconvolution::MaskError),
    /// The image's model-state bounds are invalid (no pixels, planes or
    /// polarizations).
    #[error(transparent)]
    ModelBounds(#[from] casa_imaging_model::ModelContractError),
    /// The products refuse the compiled problem: a `normtype` with no
    /// direction-dependent image response, or controls they cannot apply.
    #[error(transparent)]
    ImageResponse(#[from] casa_imaging_products::ProductsError),
    /// The supplied CASA VPManager table did not provide a supported beam.
    #[error("tclean vptable: {0}")]
    VoltagePattern(#[from] casa_ms::VoltagePatternError),
    /// A saved COMMONPB entry follows a different beam law from an absent table.
    #[error("tclean vptable: saved built-in beam for {telescope} is unsupported (#1307)")]
    SavedCommonBeam {
        /// Telescope whose saved default selects COMMONPB.
        telescope: String,
    },
    /// A supplied joint-mosaic beam is admitted for one EVLA store.
    #[error(
        "tclean vptable: joint mosaic accepts a supplied circular beam for one EVLA MeasurementSet (#1307)"
    )]
    SavedMosaicBeamScope,
    /// `pblimit` is outside the primary-beam validity contract.
    #[error(transparent)]
    PrimaryBeamValidity(#[from] casa_imaging_model::ProductValidityPolicyError),
    /// The W-projection planes or W range are outside its contract.
    #[error(transparent)]
    WProjection(#[from] casa_imaging_model::WProjectionContractError),
    /// The AW-projection parameters are outside its contract.
    #[error(transparent)]
    AwProjection(#[from] casa_imaging_model::AwProjectionContractError),
    /// `fitspw` and `fitorder` are outside the continuum transform's contract.
    #[error(transparent)]
    ContinuumTransform(#[from] casa_imaging_model::ContinuumTransformContractError),
    /// `psfcutoff` is not in (0, 1).
    #[error("psfcutoff {psfcutoff} must be in (0, 1)")]
    PsfCutoff {
        /// The requested cutoff.
        psfcutoff: f64,
    },
    /// Two image domains, the main image's or the outlier file's, write to
    /// the same output.
    #[error("image domains must have distinct output names; {} is named twice", path.display())]
    DuplicateOutput {
        /// The output both domains name.
        path: PathBuf,
    },
    /// The selection holds no sample.
    #[error("selection resolved to no samples")]
    NoSelectedSamples,
    /// A stage that images one MeasurementSet was given several.
    #[error(
        "{stage} images one MeasurementSet; several ({count}) are not implemented by casa-rs \
         yet (#980)"
    )]
    SeveralMeasurementSets {
        /// The stage.
        stage: &'static str,
        /// The MeasurementSets imaged.
        count: usize,
    },
    /// A continuum `reffreq` with an `outframe` other than LSRK: CASA
    /// converts the header's reference to LSRK for gridding and Taylor
    /// expansion through the image's frame conversion, which casa-rs does
    /// not yet do for a given reference.
    #[error(
        "reffreq with outframe={outframe:?} is not implemented by casa-rs yet (#980): give \
         outframe='LSRK' or no reffreq"
    )]
    ReferenceFrequencyOutsideLsrk {
        /// The requested output frame.
        outframe: casa_core::measures::frequency::FrequencyRef,
    },
    /// A `timerange` selects an MSv4 processing set's times: CASA's time
    /// grammar takes a partial time's defaults from the first MAIN row the
    /// other selections select, which an MSv4 has no counterpart of.
    #[error(
        "timerange is not implemented for an MSv4 processing set (#980): CASA's time \
         selection takes its defaults from MeasurementSet MAIN rows"
    )]
    TimeRangeWithoutMainRows,
    /// A `ddid` selection names a data description of an observation that
    /// has none: an MSv4 processing set.
    #[error("DATA_DESC_ID {ddid} is selected, but the observation has no data descriptions")]
    NoDataDescriptions {
        /// The data description.
        ddid: i32,
    },
    /// An `intent` selector selects no observing mode: a pattern no mode
    /// matches, or a state number the observation has no state for.
    #[error("the intent selection {selector:?} matches no observing mode")]
    UnmatchedIntent {
        /// The selector, or the whole selection when it selects nothing.
        selector: String,
    },
    /// An acquired sample has unusable coordinates; padding is excluded
    /// using the store's acquisition index, not coordinate finiteness.
    #[error(
        "non-finite UVW in partition {partition} at time {time_mjd_seconds} on baseline {antennas:?}"
    )]
    NonFiniteUvw {
        /// The observation partition.
        partition: u32,
        /// Seconds from MJD zero in the partition's time scale.
        time_mjd_seconds: f64,
        /// Catalogue antenna identifiers.
        antennas: [u32; 2],
    },
    /// A requested `DATA_DESC_ID` is not a `DATA_DESCRIPTION` row, or binds
    /// a negative spectral-window or polarization id.
    #[error("DATA_DESC_ID {ddid} does not bind a spectral window and polarization")]
    InvalidDataDescription {
        /// The data description.
        ddid: i32,
    },
    /// `channel_start` and `channel_count` select no channel, or run past
    /// the window's last channel.
    #[error(
        "channel_start {start} and channel_count {count} do not fit SPW {spw_id}'s {channels} channels"
    )]
    ChannelRange {
        /// The spectral window.
        spw_id: usize,
        /// The first requested channel.
        start: usize,
        /// The requested channel count.
        count: usize,
        /// The window's channel count.
        channels: usize,
    },
    /// The cube's output axis and the `spw` selector share no source channel.
    #[error("cube axis and SPW selector have no common source channels")]
    NoCommonCubeChannels,
    /// A cube's first output channel does not fit the cube axis.
    #[error("cube start channel {channel} exceeds the cube axis range")]
    CubeStartChannel {
        /// The requested channel.
        channel: usize,
    },
    /// A source-frame cube with a per-channel density: CASA pads its
    /// density axis by the swing it estimates in the source's frame
    /// (`BriggsCubeWeightor::estimateSwingChanPad` with the ephemeris),
    /// which casa-rs does not yet.
    #[error(
        "a per-channel density weighting (perchanweightdensity=True with uniform or Briggs \
         weighting) of a source-frame cube (specmode cubesource) is not implemented by casa-rs \
         yet (#980)"
    )]
    SourceFrameCubeDensity,
    /// The verified moving-source AW density scope.
    #[error(
        "Briggs and uniform AW density on a source-frame cube require one TOPO field, \
         cubic interpolation, perchanweightdensity=True and no uv taper (#1121)"
    )]
    RestAwCubeDensity,
    /// A sky polygon vertex could not be projected onto the output image.
    #[error("mask: cannot project a sky polygon vertex onto the image: {source}")]
    MaskPolygonProjection {
        /// The coordinate error.
        #[source]
        source: casa_coordinates::CoordinateError,
    },
    /// The mask polygon has an invalid shape or unpaired scanline crossings.
    #[error("mask: the sky mask does not form a finite closed region")]
    MaskPolygon,
    /// A CRTF region's spectral range has an end that is not a finite pixel
    /// on the image's spectral axis.
    #[error("mask: the spectral range {range:?} has no finite pixel on the image's axis")]
    MaskRange {
        /// The range.
        range: crate::SpectralMaskRange,
    },
    /// The cube's output frequency increment is zero or not finite.
    #[error("cube output frequency increment must be finite and non-zero (got {increment_hz} Hz)")]
    CubeIncrement {
        /// The derived increment.
        increment_hz: f64,
    },
    /// An optical-velocity request outside the supported gridding combinations.
    #[error("optical velocity requires an LSRK cube with standard gridding (#1096)")]
    OpticalVelocityGrid,
    /// A constant spectral coordinate cannot pair with these cube controls.
    #[error("a one-entry optical frequency table requires a single image plane (#1096)")]
    DegenerateOpticalCube,
    /// The cube asks for a Doppler convention native imaging has no law for.
    #[error("cube Doppler convention {convention} is not supported")]
    UnsupportedDoppler {
        /// The convention.
        convention: DopplerRef,
    },
    /// A selected spectral window's axis does not describe channels.
    #[error(
        "SPW {spw_id}'s channel frequencies are not all finite and positive, or its first \
         channel width is zero or not finite"
    )]
    SpectralWindowCoordinates {
        /// The spectral window.
        spw_id: usize,
    },
    /// A continuum run's selected channels convert to no finite LSRK
    /// interval.
    #[error("the selected channels span no finite LSRK interval ({edges_hz:?} Hz)")]
    SpectralEnvelope {
        /// The edges they convert to.
        edges_hz: [f64; 2],
    },
    /// The selected spectral windows are stored in different frames.
    #[error("selected spectral windows use different source frequency frames")]
    MixedSourceFrames,
    /// Native imaging has no law for this frequency frame.
    #[error("native imaging does not support the frequency frame {reference}")]
    UnsupportedFrequencyFrame {
        /// The frame.
        reference: FrequencyRef,
    },
    /// Native imaging has no law for the MeasurementSet's time scale.
    #[error("native imaging does not support the MeasurementSet epoch reference {reference}")]
    UnsupportedEpochReference {
        /// The epoch reference.
        reference: EpochRef,
    },
    /// A stage that images one spectral window was given several.
    #[error("{stage} requires exactly one selected spectral window; {selected} are selected")]
    OneSpectralWindow {
        /// The stage.
        stage: &'static str,
        /// The number selected.
        selected: usize,
    },
    /// A source-frame cube (`specmode='cubesource'`) over several spectral
    /// windows, which casa-rs has not ported from CASA yet.
    #[error(
        "a source-frame cube (specmode cubesource) over several spectral windows ({selected} \
         are selected) is not implemented by casa-rs yet (#1059)"
    )]
    SourceFrameCubeWindows {
        /// The number selected.
        selected: usize,
    },
    /// `fitspw` does not name exactly the selected spectral window.
    #[error("continuum fit selector must name exactly the selected spectral window")]
    ContinuumFitWindow,
    /// `fitorder` is beyond the continuum fit's range.
    #[error("continuum fit order {order} exceeds the supported range")]
    ContinuumFitOrder {
        /// The requested order.
        order: usize,
    },
    /// The image centre's field is outside the FIELD table.
    #[error(
        "phase-center FIELD_ID {field} is out of range for a FIELD table with {field_count} rows"
    )]
    PhaseCentreField {
        /// The requested field.
        field: i32,
        /// The number of FIELD rows.
        field_count: usize,
    },
    /// `phasecenter` is not a supported fixed-frame longitude/latitude literal.
    #[error(
        "phasecenter {text:?} must give a supported frame and two angles, for example 'J2000 19:59:28.500 +40.44.01.50'"
    )]
    PhaseCentreSyntax {
        /// The given text.
        text: String,
    },
    /// A `phasecenter` angle is neither sexagesimal nor `rad` or `deg`.
    #[error("unsupported phasecenter angle {angle:?}")]
    PhaseCentreAngle {
        /// The given angle.
        angle: String,
    },
    /// One native channel does not constrain a moving mosaic's Taylor slope.
    #[error(
        "psfphasecenter for a tracked Taylor mosaic requires more than one selected native channel (#1062)"
    )]
    MovingTaylorPsfSingleChannel,
    /// Separate PSF views must have one channel for each main image plane.
    #[error("psfphasecenter gives {psf} cube channels for {main} main image channels (#1062)")]
    AlternatePsfChannelCount {
        /// Channels in the main image.
        main: usize,
        /// Channels in the alternate PSF.
        psf: usize,
    },
    /// A moving source's fields are only partly attached to ephemerides.
    #[error("moving-source selection mixes FIELD rows with and without attached ephemerides")]
    MixedEphemerisFields,
    /// A source-frame cube needs an ephemeris phase centre.
    #[error("source-frame cube imaging requires a moving phase centre")]
    MovingPhaseCentre,
    /// An analytic primary beam for a field that follows an ephemeris under
    /// a fixed phase centre, where CASA's `makePrimaryBeam` tracks no beam.
    #[error(
        "write_pb and pbcor need a moving phase centre for a field that follows an ephemeris, \
         with the standard and wproject gridders"
    )]
    MovingAnalyticPrimaryBeam,
    /// An analytic primary beam for a field whose `PHASE_DIR` polynomial
    /// has a nonzero rate term: CASA evaluates it at the field's first
    /// selected time (`SIMapper::addPB`'s `phaseDirMeas`), which casa-rs
    /// does not.
    #[error(
        "write_pb and pbcor need constant field directions with the standard and wproject \
         gridders; FIELD {field_id} has a time-varying PHASE_DIR"
    )]
    PolynomialFieldPrimaryBeam {
        /// The selected field with a time-varying phase direction.
        field_id: usize,
    },
    /// A selected field's pointing could not be projected onto an image
    /// domain for its analytic primary beam.
    #[error("cannot place FIELD {field_id}'s pointing on an image for its primary beam: {source}")]
    PrimaryBeamPointing {
        /// The selected field.
        field_id: usize,
        /// The coordinate failure.
        #[source]
        source: casa_coordinates::CoordinateError,
    },
    /// A source-frame cube needs the source's rest frequency.
    #[error("source-frame cube imaging requires REST_FREQUENCY metadata")]
    RestFrequencyMissing,
    /// The selected observations disagree on telescope or observer.
    #[error(
        "image observation metadata requires consistent telescope and observer labels for \
         selected OBSERVATION_IDs {observation_ids:?}; found {labels:?}"
    )]
    ObservationLabels {
        /// The selected observations.
        observation_ids: BTreeSet<i32>,
        /// The `(telescope, observer)` pairs found.
        labels: BTreeSet<(String, String)>,
    },
    /// The MeasurementSet has neither `CORRECTED_DATA` nor `DATA`.
    #[error("MS has neither CORRECTED_DATA nor DATA")]
    NoVisibilityColumn,
    /// A strict standalone image request named a visibility column absent from the MS.
    #[error("requested visibility column {0} does not exist")]
    MissingVisibilityColumn(&'static str),
    /// The ANTENNA table is empty; a primary beam needs dish diameters.
    #[error("a primary-beam response requires ANTENNA dish metadata")]
    NoAntennaDishes,
    /// ALMA's analytic beam needs one dish class.
    #[error(
        "ALMA primary-beam publication requires one homogeneous dish class; row {row} has \
         diameter {diameter_m} m"
    )]
    MixedAlmaDishes {
        /// The ANTENNA row.
        row: usize,
        /// Its dish diameter.
        diameter_m: f64,
    },
    /// The OBSERVATION table names no telescope.
    #[error("standard primary-beam publication requires OBSERVATION telescope metadata")]
    NoTelescope,
    /// No analytic primary beam is installed for these telescopes.
    #[error(
        "standard primary-beam publication has no installed analytic model for telescope set \
         {telescopes:?}"
    )]
    NoAnalyticPrimaryBeam {
        /// The OBSERVATION telescope names.
        telescopes: Vec<String>,
    },
    /// The gridder's instrument response does not cover these telescopes.
    #[error("requested instrument response is unsupported for observation metadata {telescopes:?}")]
    UnsupportedInstrument {
        /// The OBSERVATION telescope names.
        telescopes: Vec<String>,
    },
    /// An antenna's dish is outside the instrument response.
    #[error("the {model:?} response does not cover ANTENNA row {row}'s {diameter_m} m dish")]
    DishOutsideResponse {
        /// The response.
        model: InstrumentModel,
        /// The ANTENNA row.
        row: usize,
        /// Its dish diameter.
        diameter_m: f64,
    },
    /// Native aperture generation models the EVLA only; without the
    /// aperture a VLA observation serves too.
    #[error(
        "native aperture generation requires an EVLA observation (or a VLA one with aterm=False)"
    )]
    NativeAwTelescope,
    /// Native EVLA generation models 25 m dishes only.
    #[error("native EVLA generation requires the explicit homogeneous 25 m dish model")]
    NativeAwDishes,
    /// The EVLA surface file could not be read.
    #[error("cannot read the EVLA surface {}: {source}", path.display())]
    EvlaSurface {
        /// The surface file.
        path: PathBuf,
        /// The file-system failure.
        source: std::io::Error,
    },
    /// The EVLA surface file is not UTF-8 text.
    #[error("the EVLA surface {} is not UTF-8 text", path.display())]
    EvlaSurfaceText {
        /// The surface file.
        path: PathBuf,
    },
    /// The EVLA surface file is larger than its reference-data bound.
    #[error("native EVLA surface exceeds the 1 MiB reference-data bound")]
    NativeAwSurfaceSize,
    /// The native AW request (the surface, grid or frequencies) is invalid.
    #[error(transparent)]
    NativeAwRequest(#[from] casa_imaging_model::NativeAwRequestError),
    /// Native EVLA AW images Stokes I or one circular parallel hand.
    #[error("native EVLA AW currently supports Stokes I or one circular parallel hand")]
    NativeAwPolarization,
    /// A FEED row has no finite first receptor angle.
    #[error("native EVLA feed has no finite receptor-zero angle")]
    FeedAngleNotFinite,
    /// The applicable FEED rows give different receptor angles.
    #[error("native EVLA receptor-zero angle is ambiguous for the selected epoch/SPW")]
    FeedAngleAmbiguous,
    /// No FEED row applies to antenna zero at the selected epoch and window.
    #[error("native EVLA request has no applicable antenna-zero feed metadata")]
    NoApplicableFeed,
    /// Native AW reads the parallactic angle of an unflagged
    /// cross-correlation sample, and the selection has none.
    #[error("native AW has no unflagged cross-correlation sample")]
    NoCrossCorrelationRow,
    /// Native cache generation at a non-default PA compute step outside its verified scope.
    #[error(
        "native computepastep currently supports MFS with one selected EVLA field and spectral window (#1070)"
    )]
    NativeAwPaScope,
    /// CASA cannot reload both generated PA buffers at this spacing.
    #[error("computepastep cannot preserve native PA coverage when CASA reloads the cache (#1070)")]
    NativeAwPaSpacing,
    /// Runtime rotation's remaining imaging combinations.
    #[error(
        "rotatepastep currently supports fresh imported AW continuum on one VLA or EVLA field with the aperture, default computepastep and recomputed PSF and residual: dirty or Högbom with one spectral window, or wideband MT-MFS with one partition per window, a common array and feed angle, and matching valid integration times (#1070)"
    )]
    AwRotationScope,
    /// `cf_resident_mb` is larger than the address space.
    #[error("cf_resident_mb {megabytes} exceeds addressable memory")]
    CfResidentSize {
        /// The requested megabytes.
        megabytes: usize,
    },
    /// A native AW cache cannot serve the selected policy: it
    /// was generated for another request, lacks cells the request names, or
    /// holds cells it does not name (#735).
    #[error(
        "native AW cache reuse refused: {state}. Use generate-missing for an incomplete matching cache, \
         a separate native_cf_cache for another request, or regenerate to explicitly replace the cache."
    )]
    AwCacheNotReusable {
        /// How the directory stands against the request.
        state: casa_imaging_operator::NativeCacheState,
    },
    /// The native AW cache could not be cleared or its cells generated.
    #[error(transparent)]
    AwCatalog(#[from] casa_imaging_operator::AwCatalogError),
    /// The image is too large to address its model samples.
    #[error("the image's model samples exceed addressable memory")]
    ImageSize,
    /// A mask image could not be read.
    #[error(transparent)]
    MaskImage(#[from] casa_images::ImageError),
    /// A reconstruction mask image is complex-valued.
    #[error("reconstruction masks require a real CASA image")]
    ComplexMaskImage,
    /// A reconstruction mask image has an axis besides its direction,
    /// Stokes and spectral axes with more than one pixel.
    #[error(
        "a reconstruction mask image has direction, Stokes and spectral axes, and any other \
         axis one pixel long; shape {shape:?}"
    )]
    MaskImageShape {
        /// The image shape.
        shape: Vec<usize>,
    },
    /// A reconstruction mask image has no direction coordinate.
    #[error("mask image has no direction coordinate")]
    MaskImageDirection,
    /// tclean cannot expand a mask image to the image's channels or Stokes
    /// planes (`SDMaskHandler::expandMask`), and refuses it.
    #[error("Error in constructing the clean mask from {}: {reason}", path.display())]
    MaskImageExpansion {
        /// The mask image.
        path: PathBuf,
        /// CASA's reason.
        reason: String,
    },
    /// A mask image tclean regrids along frequency or Stokes onto the image
    /// (`SDMaskHandler::copyMask`), which casa-rs does not yet.
    #[error(
        "mask image {} of shape {shape:?} would be regridded along frequency or Stokes onto \
         the image, which casa-rs does not implement yet (#980)",
        path.display()
    )]
    MaskImageRegrid {
        /// The mask image.
        path: PathBuf,
        /// Its shape.
        shape: Vec<usize>,
    },
    /// Image lists currently accept one aligned continuum plane per input.
    #[error("mask image {} must be one plane on the output direction grid (#823)", path.display())]
    MaskListGrid {
        /// The supplied mask image.
        path: PathBuf,
    },
    /// MEM's image mask needs the output tangent plane for direction import.
    #[error("MEM mask image {} must share the output tangent plane (#823)", path.display())]
    MemMaskGrid {
        /// The supplied mask image.
        path: PathBuf,
    },
    /// `projection='NCP'` centred on the celestial equator, where its SIN
    /// slant `cot δ₀` is infinite. CASA writes it unguarded and places every
    /// pixel at NaN; casa-rs refuses it (`docs/CASA (C++) bugs.md`).
    #[error(
        "projection 'NCP' is undefined for an image centred on the celestial equator: its \
         slant cot(dec) is infinite (CASA writes it and places every pixel at NaN)"
    )]
    NcpAtEquator,
    /// A mask image's projection, with its parameters, is not one casa-rs
    /// images in (`casa_imaging_model::Projection`).
    #[error(
        "a mask image in projection {projection:?} with these parameters is not one casa-rs \
         images in yet (#1101)"
    )]
    MaskImageProjection {
        /// The mask's projection.
        projection: ProjectionType,
    },
    /// The mask's direction frame has no native law.
    #[error("mask direction frame {frame} is not supported by native imaging")]
    MaskImageFrame {
        /// The mask's frame.
        frame: DirectionRef,
    },
    /// A mask grid's native and converted frames cannot yet be represented.
    #[error("mask direction conversion from {native} to {conversion} is unsupported (#977)")]
    MaskImageConversion {
        /// The native frame.
        native: DirectionRef,
        /// The conversion frame.
        conversion: DirectionRef,
    },
    /// A `startmodel` casa-rs cannot start from.
    #[error("startmodel {}: {reason}", path.display())]
    StartModel {
        /// The start model.
        path: PathBuf,
        /// Why it is refused.
        reason: String,
    },
    /// The outlier file could not be read or describes no valid domain.
    #[error("outlier file {}: {problem}", path.display())]
    OutlierFile {
        /// The outlier file.
        path: PathBuf,
        /// What is wrong with it.
        problem: OutlierProblem,
    },
    /// An output directory could not be created.
    #[error("cannot create output directory {}: {source}", path.display())]
    OutputDirectory {
        /// The directory.
        path: PathBuf,
        /// The file-system failure.
        source: std::io::Error,
    },
}

/// What is wrong with an outlier file.
#[derive(Debug, thiserror::Error)]
pub enum OutlierProblem {
    /// The file could not be read.
    #[error("cannot read: {0}")]
    Read(#[source] std::io::Error),
    /// The file defines no image domain.
    #[error("did not define any image domains")]
    Empty,
    /// A line is not one `parameter=value` pair.
    #[error("line {line} must contain one parameter=value pair")]
    NotAPair {
        /// The 1-based line.
        line: usize,
    },
    /// A line holds more than one `=`.
    #[error("line {line} contains more than one '='")]
    SeveralEquals {
        /// The 1-based line.
        line: usize,
    },
    /// A line repeats a field of its image.
    #[error("line {line} repeats field {key:?}")]
    RepeatedField {
        /// The 1-based line.
        line: usize,
        /// The field.
        key: String,
    },
    /// An image sets fields native imaging does not support.
    #[error("outlier image {ordinal} contains unsupported field(s): {}", fields.join(", "))]
    UnsupportedFields {
        /// The image, counted from zero.
        ordinal: usize,
        /// The fields.
        fields: Vec<String>,
    },
    /// An image lacks a required field.
    #[error("outlier image {ordinal} is missing required {key}")]
    MissingField {
        /// The image, counted from zero.
        ordinal: usize,
        /// The field.
        key: &'static str,
    },
    /// A field takes a value outside the installed multi-domain slice.
    #[error("outlier field {key}={value:?} is outside the installed multi-domain slice")]
    OutsideSlice {
        /// The field.
        key: &'static str,
        /// Its value.
        value: String,
    },
    /// `imsize` is not one positive size or a positive x, y pair.
    #[error("outlier imsize must be one positive size or a positive pair")]
    ImageSize,
    /// `cell` is not one positive arcsec value or a positive x, y pair.
    #[error("outlier cell must be one positive arcsec value or a positive pair")]
    Cell,
    /// A `cell` value is not a number.
    #[error("invalid outlier cell {text:?}")]
    CellValue {
        /// The given value.
        text: String,
    },
    /// `mask` is not `circle[[xpix,ypix],rpix]` in finite pixels.
    #[error("outlier mask must use circle[[xpix,ypix],rpix] with finite pix values")]
    MaskSyntax,
    /// The mask circle's centre is outside its image or its radius negative.
    #[error("outlier circle mask exceeds its image domain")]
    MaskOutside,
    /// An outlier field selects a mode that conflicts with the main field.
    #[error(
        "outlier image {ordinal} sets {key}={value:?}, which conflicts with the main field's {main:?}"
    )]
    HeterogeneousField {
        /// The image, counted from zero.
        ordinal: usize,
        /// The conflicting field.
        key: &'static str,
        /// The outlier value.
        value: String,
        /// The main field value.
        main: String,
    },
    /// An outlier field value is malformed or out of range.
    #[error("outlier image {ordinal} has invalid {key}={value:?}: {reason}")]
    InvalidField {
        /// The image, counted from zero.
        ordinal: usize,
        /// The invalid field.
        key: &'static str,
        /// The supplied value.
        value: String,
        /// Why it is invalid.
        reason: String,
    },
    /// An outlier mask string could not be parsed.
    #[error("outlier image {ordinal} mask is invalid: {message}")]
    InvalidMask {
        /// The image, counted from zero.
        ordinal: usize,
        /// The mask error detail.
        message: String,
    },
}
