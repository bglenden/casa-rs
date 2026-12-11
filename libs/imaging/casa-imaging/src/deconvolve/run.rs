// SPDX-License-Identifier: LGPL-3.0-or-later

//! Execution engine for standalone image-domain `deconvolve` (#2698).
//!
//! Opens on-disk `.psf`/`.residual` (`.tt*` for `mtmfs`) and optional `.pb` /
//! `.mask` / `.model` images, compiles a synthetic [`CompiledProblem`], runs
//! [`prepare_minor_cycle_with_residual_masks`] and [`run_minor_cycle`] (with
//! `retain_end_residual: true`), refreshes the normal state with the minor
//! cycle's end residual, and publishes products via
//! [`produce_continuum_members`] and [`CasaImageWriter`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_coordinates::{CoordinateModel, CoordinateSystem, CoordinateType, StokesType};
use casa_core::Correlation;
use casa_core::measures::frequency::FrequencyRef;
use casa_imageanalysis::RegridTemplate;
use casa_images::{ImageError, PagedImage};
use casa_imaging_deconvolution::{
    CleanStop, Controller, CycleControls, ImageDomainReconstructionMaskPlans, MajorCycle,
    MajorCycleCompletion, MajorCycleError, ModelLifecycle, ModelLifecycleError, ModelStoragePlan,
    NormalStateError, NormalStoragePlan, PassImages, PlaneShape, ReconstructionMaskSet,
    ResidualStatistics, RestoringBeam, Support,
};
use casa_imaging_model::{
    CompileObservationError, CompileProblemError, CompiledProblem, CorrelationProduct,
    DeclaredInnerProducts, DirectionCoordinateSpec, DopplerConvention, FiniteValuePolicy,
    FlagPolicy, FrequencyFrame, GeometryInput, HogbomIterationAccounting, IdSelection,
    InstrumentResponse, IntentSelection, MeasurementEquationContract, ModelBounds,
    ModelColumnWrite, ModelContractError, ModelInnerProduct, ModelLifecycleRequirements,
    NumericPrecision, NumericalStage, NumericsContract, ObservationSelection,
    ObservationSnapshotInput, ObservationSourceInput, ObservationSourceProvenance,
    ObservationTransactionRequirements, PartitionSelection, PhaseCentreLaw, PointingCentreLaw,
    PolarizationContract, PolarizationCoordinate, PrimaryBeamValidityPolicy, ProblemInput,
    ProblemSpecification, ProductBlankingPolicy, ProductKind, ProductNormalization,
    ProductRequirements, ProductSupportComparison, ProductValidityPolicies,
    ProductValidityPolicyError, ReconstructionAlgorithm, ReconstructionBasis,
    ReconstructionContract, ReconstructionControls, ReductionPolicy, RestFrequency,
    RestoringBeamPolicy, RowSelection, ScientificContract, SelectedColumns, SpectralContract,
    SpectralCoordinateSpec, SpectralCoupling, SpectralFrameAnchor, SpectralSamplingLaw,
    SpectralWcs, SpectralWindowSelection, StageErrorBudget, TaylorSupportReference,
    TaylorValidityPolicy, UncorrectedImageMaskPolicy, UvSelection, UvwCoordinateLaw,
    VisibilityColumn, VisibilityInnerProduct, WeightColumn, WeightDensityScope, WeightingContract,
    WeightingScheme, compile_observation,
};
use casa_imaging_products::{
    CasaImageDomainOutput, CasaImageWriter, ContinuumProductControls, ContinuumProductInputs,
    DEFAULT_PSF_CUTOFF, PlannedContinuumGeneration, ProductStoragePlan, ProductsError,
    SavedMosaicBeam, produce_continuum_members,
};
use casa_imaging_runtime::pass::{BackendChoice, PassError, WorkerTeams};
use casa_imaging_runtime::{
    Admission, Cancelled, MinorCycleOutcome, MinorCycleRunError, MinorCycleSetup, PsfCache,
    Reservation, RunStatus, RunSummary, admit, free_memory,
    prepare_minor_cycle_with_residual_masks, run_phase,
};
use casa_observation::PartitionId;
use thiserror::Error;

use crate::compile::domains::{direction_model_spec, mask_plans, named_with_pbmask, request_mask};
use crate::compile::{DomainMask, ImageSpectralCoordinate, PreparedImageDomain, StartModel};
use crate::restart::{Family, MaskInput, complete_psf_beams, product_path, residual_pixel_beams};
use crate::{
    Deconvolver, ImagingRequest, NativeMinorCycleOutcome, NativeMinorCycleStopReason, PlaneRows,
    PrepareError, RunContext, SpecMode, UseMask,
};

use super::DeconvolveRequest;

const CACHE_BYTES: usize = 64 * 1024;
const DEFAULT_REST_FREQUENCY_HZ: f64 = 1.420_405_751_786e9;

/// Failure running image-domain [`execute_deconvolve`].
#[derive(Debug, Error)]
pub enum DeconvolveError {
    /// Required input `.psf`, `.residual`, or `.tt*` image does not exist.
    #[error("input image {path:?} does not exist")]
    MissingInputImage {
        /// Path of the missing image.
        path: PathBuf,
    },
    /// User specified `mask=<path>` under `usemask='user'`, and the image is missing.
    #[error("mask image {path:?} does not exist")]
    MissingMaskImage {
        /// Path of the missing mask image.
        path: PathBuf,
    },
    /// Operation requires `.pb` (or `.pb.tt0` for `mtmfs`), which does not exist.
    #[error("primary beam image {path:?} is required for this mode but does not exist")]
    MissingPrimaryBeam {
        /// Path of the missing primary beam image.
        path: PathBuf,
    },
    /// `startmodel` cannot be used when the output `.model` image already exists.
    #[error("startmodel cannot be specified when model image {path:?} already exists")]
    StartModelWithExistingModel {
        /// Path of the colliding existing model image.
        path: PathBuf,
    },
    /// Input image headers or shapes are inconsistent with `deconvolve`.
    #[error("invalid deconvolve image metadata: {reason}")]
    InvalidImage {
        /// Explanation of the metadata mismatch.
        reason: String,
    },
    /// Underlying CASA image I/O error.
    #[error(transparent)]
    Image(#[from] ImageError),
    /// Request preparation failure (`StartModel`, mask parsing, or restart reuse).
    #[error(transparent)]
    Prepare(#[from] PrepareError),
    /// Problem compilation failure.
    #[error(transparent)]
    Compile(#[from] CompileProblemError),
    /// Observation compilation failure.
    #[error(transparent)]
    CompileObservation(#[from] CompileObservationError),
    /// Model contract failure.
    #[error(transparent)]
    ModelContract(#[from] ModelContractError),
    /// Product validity policy failure.
    #[error(transparent)]
    ProductValidity(#[from] ProductValidityPolicyError),
    /// Model initialization or update failure.
    #[error(transparent)]
    ModelLifecycle(#[from] ModelLifecycleError),
    /// Normal-state assembly failure.
    #[error(transparent)]
    NormalState(#[from] NormalStateError),
    /// Major-cycle normal-state assembly failure.
    #[error(transparent)]
    MajorCycle(#[from] MajorCycleError),
    /// Minor-cycle preparation or solver failure.
    #[error(transparent)]
    MinorCycle(#[from] MinorCycleRunError),
    /// Product generation or image publication failure.
    #[error(transparent)]
    Products(#[from] ProductsError),
    /// Memory admission failure.
    #[error(transparent)]
    Admission(#[from] Admission),
    /// Worker team creation failure.
    #[error(transparent)]
    WorkerPool(#[from] PassError),
    /// Deconvolution run was cancelled before publication.
    #[error("deconvolve run was cancelled")]
    Cancelled,
}

impl From<Cancelled> for DeconvolveError {
    fn from(_: Cancelled) -> Self {
        Self::Cancelled
    }
}

/// Complete output of standalone [`execute_deconvolve`].
pub struct DeconvolveOutcome {
    /// Synthetic compiled problem matching the on-disk image geometry.
    pub problem: CompiledProblem,
    /// Minor-cycle summary (at most one minor cycle for `deconvolve`).
    pub minor_cycles: Vec<NativeMinorCycleOutcome>,
    /// Per-plane records formatted for CASA's `summaryminor`.
    pub plane_rows: PlaneRows,
    /// Statistics measured during minor-cycle preparation (`initMinorCycle`).
    pub final_residual_statistics: Option<ResidualStatistics>,
    /// Clean stop reason (or `None` when [`Self::zero_iterations_stop`] is true).
    pub stop: Option<CleanStop>,
    /// True when zero minor iterations executed (`niter == 0`, peak already
    /// below threshold, or empty mask -> CASA `stopcode = 3`).
    pub zero_iterations_stop: bool,
    /// Total controller iterations charged in this `deconvolve` call.
    pub total_minor_iterations: usize,
    /// Total actual components applied in this `deconvolve` call.
    pub total_actual_minor_iterations: usize,
    /// Maximum fitted PSF sidelobe magnitude across planes.
    pub max_psf_sidelobe: f64,
    /// Configured `niter` limit.
    pub niter: usize,
    /// Loop gain.
    pub gain: f32,
    /// User threshold in Jy/beam.
    pub threshold_jy: f64,
    /// Configured `nsigma`.
    pub nsigma: f64,
    /// Maximum PSF fraction control (`0.8` default).
    pub max_psf_fraction: f32,
    /// Minimum PSF fraction control (`0.1` default).
    pub min_psf_fraction: f32,
    /// Whether full `summaryminor` fields were requested.
    pub fullsummary: bool,
    /// Paths of image products written/updated on disk.
    pub published_products: Vec<String>,
    /// Phase/memory run summary.
    pub summary: RunSummary,
}

struct InspectedImages {
    family: Family,
    shape: [usize; 2],
    polarizations: usize,
    channels: usize,
    stokes: Vec<PolarizationCoordinate>,
    direction: DirectionCoordinateSpec,
    spectral: ImageSpectralCoordinate,
    coordinates: CoordinateSystem,
    object_name: String,
    telescope: String,
    psf_beams: Option<Arc<[RestoringBeam]>>,
    psf_pixel_beams: Option<Arc<[RestoringBeam]>>,
    mask_beams: Option<Arc<[RestoringBeam]>>,
    saved_pb: Option<SavedMosaicBeam>,
    residual_masks: Vec<Option<Support>>,
    saved_residual_mask_bytes: Option<u64>,
    model_paths: Vec<Option<PathBuf>>,
    has_existing_model: bool,
}

/// Run CASA `deconvolve` on the images at `request.imaging.imagename`.
///
/// # Errors
///
/// Returns [`DeconvolveError`] on missing inputs, `startmodel`/`.model`
/// collisions, inconsistent headers, minor-cycle failure, or product write error.
pub fn execute_deconvolve(
    mut request: DeconvolveRequest,
    context: RunContext,
) -> Result<DeconvolveOutcome, DeconvolveError> {
    let mut summary = RunSummary::begin(
        context.summary.as_ref().map_or_else(
            || {
                serde_json::json!({
                    "task": "deconvolve",
                    "imagename": request.imaging.imagename,
                })
            },
            |target| target.request.clone(),
        ),
        context.policy.memory(&context.host),
        BackendChoice::Cpu,
    );
    let result = run_inner(&mut request, &context, &mut summary);
    if let Some(target) = &context.summary {
        let status = match &result {
            Ok(_) => RunStatus::Completed,
            Err(DeconvolveError::Cancelled) => RunStatus::Cancelled,
            Err(error) => RunStatus::Failed {
                error: error.to_string(),
            },
        };
        if let Err(write_err) = summary.write(&status, &target.path) {
            tracing::warn!("failed to write deconvolve run summary: {write_err}");
        }
    }
    result
}

fn run_inner(
    request: &mut DeconvolveRequest,
    context: &RunContext,
    summary: &mut RunSummary,
) -> Result<DeconvolveOutcome, DeconvolveError> {
    let cancel = context.cancel.clone();
    let inspected = inspect_images(&request.imaging)?;
    configure_imaging_from_disk(&mut request.imaging, &inspected);

    let (problem, domain, domain_output) = build_compiled_problem(request, &inspected)?;
    let teams = WorkerTeams::new(context.policy.cores(&context.host))?;
    let team = teams.compute();

    let (start_model, start_model_flux) = prepare_initial_model(request, &inspected, &domain)?;
    let cells = inspected.shape[0] * inspected.shape[1];
    let model_lifecycle = ModelLifecycle::new(&problem, ModelStoragePlan::resident(cells)?);
    let model = if let Some(start) = &start_model {
        let samples = start.main_samples()?;
        model_lifecycle.initial_from_start_model(&samples)?
    } else {
        model_lifecycle.initial_empty()?
    };
    let prepared_model = model_lifecycle.prepare_final_model(model, std::iter::empty())?;

    let initial_pass = read_initial_pass_images(&request.imaging.imagename, &inspected)?;
    let normal_storage = NormalStoragePlan::resident(inspected.channels)?;
    let mut cycle = MajorCycle::initial(&problem, prepared_model, normal_storage.clone())?;
    cycle.parts().1.append(initial_pass)?;
    let mut scientific = cycle.finish_read()?;

    let (mask_plans, _mask_resident) = prepare_mask_plans(request, &inspected, &domain, context)?;
    let mut setup = build_minor_setup(&request.imaging, &inspected, &mask_plans);
    let mut cache = if inspected.family == Family::Single {
        PsfCache::for_reused_single_psf()
    } else {
        PsfCache::default()
    };

    let diagnostics = request.imaging.diagnostics;
    let prepared = run_phase(
        "minor-cycle preparation",
        &cancel,
        diagnostics,
        summary,
        || {
            prepare_minor_cycle_with_residual_masks(
                &scientific,
                &mask_plans,
                &setup,
                &mut cache,
                team,
                inspected.residual_masks.clone(),
            )
            .map_err(DeconvolveError::from)
        },
    )?;

    let statistics = prepared.statistics;
    let controls = problem.reconstruction().controls();
    let global_threshold = controls
        .threshold_jy_per_beam()
        .max(statistics.nsigma_threshold);
    let max_psf_sidelobe = statistics.psf_sidelobe;

    let minor_phase = execute_minor_phase(
        MinorPhaseInputs {
            request,
            problem: &problem,
            model_lifecycle: &model_lifecycle,
            inspected: &inspected,
            normal_storage,
            setup: &setup,
            cache: &mut cache,
            team,
            context,
            controls: &controls,
            statistics,
            global_threshold,
            start_model_flux,
        },
        prepared,
        scientific,
        summary,
    )?;
    scientific = minor_phase.scientific;
    let _ = setup.saved_primary_beam.take();
    drop(cache);

    if cancel.is_cancelled() {
        return Err(DeconvolveError::Cancelled);
    }

    let published_products = publish_deconvolve_products(
        &request.imaging,
        &problem,
        &scientific,
        &minor_phase.masks,
        &inspected,
        domain_output,
        team,
        context,
        minor_phase.mem_alpha,
        minor_phase.total_actual_minor_iterations,
    )?;

    summary.minor_cycles = usize::from(!minor_phase.minor_cycles.is_empty());
    summary.minor_iterations = minor_phase.total_minor_iterations;
    summary.products = published_products.clone();

    let mut summary_out = RunSummary::begin(
        summary.request.clone(),
        summary.capacity_bytes,
        summary.backend,
    );
    std::mem::swap(&mut summary_out, summary);
    Ok(DeconvolveOutcome {
        problem,
        minor_cycles: minor_phase.minor_cycles,
        plane_rows: minor_phase.plane_rows,
        final_residual_statistics: minor_phase.final_residual_statistics,
        stop: minor_phase.stop,
        zero_iterations_stop: minor_phase.zero_iterations_stop,
        total_minor_iterations: minor_phase.total_minor_iterations,
        total_actual_minor_iterations: minor_phase.total_actual_minor_iterations,
        max_psf_sidelobe,
        niter: request.imaging.niter,
        gain: request.imaging.gain as f32,
        threshold_jy: request.imaging.threshold,
        nsigma: request.imaging.nsigma,
        max_psf_fraction: request.imaging.maxpsffraction as f32,
        min_psf_fraction: request.imaging.minpsffraction as f32,
        fullsummary: request.fullsummary,
        published_products,
        summary: summary_out,
    })
}

struct MinorPhaseInputs<'a> {
    request: &'a DeconvolveRequest,
    problem: &'a CompiledProblem,
    model_lifecycle: &'a ModelLifecycle,
    inspected: &'a InspectedImages,
    normal_storage: NormalStoragePlan,
    setup: &'a MinorCycleSetup<'a>,
    cache: &'a mut PsfCache,
    team: &'a casa_imaging_runtime::pass::WorkerTeam,
    context: &'a RunContext,
    controls: &'a ReconstructionControls,
    statistics: ResidualStatistics,
    global_threshold: f64,
    start_model_flux: Vec<([usize; 3], f64)>,
}

struct MinorPhaseOutput {
    scientific: MajorCycleCompletion,
    masks: ReconstructionMaskSet,
    minor_cycles: Vec<NativeMinorCycleOutcome>,
    plane_rows: PlaneRows,
    final_residual_statistics: Option<ResidualStatistics>,
    stop: Option<CleanStop>,
    zero_iterations_stop: bool,
    total_minor_iterations: usize,
    total_actual_minor_iterations: usize,
    mem_alpha: Option<f32>,
}

fn execute_minor_phase(
    inputs: MinorPhaseInputs<'_>,
    prepared: casa_imaging_runtime::PreparedMinorCycle,
    mut scientific: MajorCycleCompletion,
    summary: &mut RunSummary,
) -> Result<MinorPhaseOutput, DeconvolveError> {
    let cancel = &inputs.context.cancel;
    let diagnostics = inputs.request.imaging.diagnostics;
    let statistics = inputs.statistics;
    let mut minor_cycles = Vec::new();
    let mut plane_rows = PlaneRows {
        start_model_flux: inputs.start_model_flux,
        cycles: Vec::new(),
    };
    let mut masks = ReconstructionMaskSet::Domains(prepared.masks().clone());
    let mut total_minor_iterations = 0;
    let mut total_actual_minor_iterations = 0;
    let mut mem_alpha = None;
    let mut stop: Option<CleanStop> = None;
    let mut zero_iterations_stop = false;
    let mut final_residual_statistics = Some(statistics);

    let can_iterate = inputs.request.imaging.niter > 0
        && statistics.mask_sum > 0
        && statistics.peak > inputs.global_threshold * (1.0 + 0.01);

    if can_iterate {
        let cycle_controls = CycleControls {
            iterations: inputs.request.imaging.niter,
            threshold: inputs.global_threshold,
            threshold_reached: true,
            gain: inputs.request.imaging.gain,
            nsigma: inputs.request.imaging.nsigma,
        };
        let minor = run_phase("minor cycle", cancel, diagnostics, summary, || {
            casa_imaging_runtime::run_minor_cycle(
                prepared,
                &scientific,
                inputs.setup,
                &cycle_controls,
                inputs.cache,
                inputs.team,
                (&inputs.context.host, &inputs.context.policy),
            )
            .map_err(DeconvolveError::from)
        })?;

        if minor.mem_alpha.is_some() {
            mem_alpha = minor.mem_alpha;
        }
        masks = ReconstructionMaskSet::Domains(minor.masks.clone());
        total_minor_iterations = minor.summary.iterations;
        total_actual_minor_iterations = minor.summary.components;

        if minor.summary.iterations == 0 {
            zero_iterations_stop = true;
        } else {
            let mut controller = Controller::new(inputs.controls);
            controller.record_minor_cycle(minor.summary.iterations, minor.summary.peak);
            let after_stats = ResidualStatistics {
                peak: minor.summary.peak,
                peak_no_mask: statistics.peak_no_mask.min(minor.summary.peak),
                psf_sidelobe: statistics.psf_sidelobe,
                nsigma_threshold: statistics.nsigma_threshold,
                mask_sum: statistics.mask_sum,
            };
            let fallback_stop = if total_minor_iterations >= inputs.request.imaging.niter {
                Some(CleanStop::Iterations)
            } else if inputs.request.imaging.nsigma > 0.0
                && statistics.nsigma_threshold >= inputs.request.imaging.threshold
            {
                Some(CleanStop::NSigma)
            } else {
                Some(CleanStop::Threshold)
            };
            stop = controller.clean_complete(&after_stats).or(fallback_stop);
            final_residual_statistics = Some(ResidualStatistics {
                peak: minor.summary.peak,
                ..statistics
            });

            let support = Arc::<[bool]>::from(
                minor
                    .masks
                    .primary()
                    .plane(0, 0)
                    .expect("mask has first plane"),
            );
            minor_cycles.push(NativeMinorCycleOutcome {
                cycle: 1,
                iterations_entering: 0,
                iterations: minor.summary.iterations,
                total_iterations: total_minor_iterations,
                actual_iterations_entering: 0,
                actual_iterations: minor.summary.components,
                total_actual_iterations: total_actual_minor_iterations,
                total_flux: minor.summary.absolute_flux,
                model_flux: minor.summary.model_flux,
                initial_peak_flux: minor.summary.start_peak,
                final_peak_flux: minor.summary.peak,
                noise_rms: minor.summary.noise_rms,
                effective_threshold: inputs.global_threshold,
                global_threshold: inputs.global_threshold,
                cycle_threshold: Some(inputs.global_threshold),
                stop_reason: NativeMinorCycleStopReason::from_planes(&minor.summary.stops),
                clark_refreshes: minor.summary.refreshes,
                associated_replay_ordinal: 1,
                recorded_components: minor.summary.trace.clone(),
                mask_support: support,
                auto_mask: minor.auto_masks[0].as_ref().map(|e| *e.primary()),
            });
            plane_rows.cycles.push(minor.summary.planes.clone());

            scientific = apply_minor_updates_and_refresh(
                inputs.problem,
                inputs.model_lifecycle,
                scientific,
                minor,
                inputs.inspected,
                inputs.normal_storage,
            )?;
        }
    } else {
        zero_iterations_stop = true;
        drop(prepared);
    }

    Ok(MinorPhaseOutput {
        scientific,
        masks,
        minor_cycles,
        plane_rows,
        final_residual_statistics,
        stop,
        zero_iterations_stop,
        total_minor_iterations,
        total_actual_minor_iterations,
        mem_alpha,
    })
}

fn inspect_images(imaging: &ImagingRequest) -> Result<InspectedImages, DeconvolveError> {
    let prefix = &imaging.imagename;
    let family = Family::of(imaging);

    for base in ["psf", "residual"] {
        for name in family.names(base) {
            let path = product_path(prefix, &name);
            if !path.exists() {
                return Err(DeconvolveError::MissingInputImage { path });
            }
        }
    }
    if imaging.usemask == UseMask::User {
        for mask_path in &imaging.mask_images {
            if !mask_path.exists() {
                return Err(DeconvolveError::MissingMaskImage {
                    path: mask_path.clone(),
                });
            }
        }
    }

    let model_names = family.names("model");
    let model_paths: Vec<Option<PathBuf>> = model_names
        .iter()
        .map(|name| {
            let path = product_path(prefix, name);
            path.exists().then_some(path)
        })
        .collect();
    let has_existing_model = model_paths.iter().any(Option::is_some);
    if imaging.has_start_model()
        && let Some(path) = model_paths.iter().flatten().next()
    {
        return Err(DeconvolveError::StartModelWithExistingModel { path: path.clone() });
    }

    let principal_res_path = product_path(prefix, &family.names("residual")[0]);
    let res_img = PagedImage::<f32>::open_with_cache(&principal_res_path, CACHE_BYTES)?;
    let &[nx, ny, polarizations, channels] = res_img.shape() else {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "{principal_res_path:?} must be 4-dimensional, found shape {:?}",
                res_img.shape()
            ),
        });
    };
    if matches!(family, Family::Taylor { .. }) && channels != 1 {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "mtmfs requires single-plane Taylor images; {principal_res_path:?} has {channels} channels"
            ),
        });
    }
    let expected_shape = [nx, ny, polarizations, channels];

    for base in ["psf", "residual"] {
        for name in family.names(base) {
            let path = product_path(prefix, &name);
            let img = PagedImage::<f32>::open_with_cache(&path, CACHE_BYTES)?;
            if img.shape() != expected_shape {
                return Err(DeconvolveError::InvalidImage {
                    reason: format!(
                        "{path:?} has shape {:?}, expected {expected_shape:?}",
                        img.shape()
                    ),
                });
            }
        }
    }

    let coordinates = res_img.coordinates().clone();
    let obs_info = coordinates.obs_info().clone();
    let direction_idx = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| DeconvolveError::InvalidImage {
            reason: "residual image has no direction coordinate".into(),
        })?;
    let direction = direction_model_spec(coordinates.coordinate(direction_idx))?;
    let stokes = extract_stokes(&coordinates)?;
    if stokes.len() != polarizations {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "residual image Stokes axis has {} entries, shape has {polarizations}",
                stokes.len()
            ),
        });
    }
    let spectral = extract_spectral(&coordinates, channels);

    let info = res_img.image_info()?;
    let object_name = info.object_name.clone();
    let telescope = obs_info.telescope.clone();

    let cell_rad = direction.increment_rad()[1]
        .abs()
        .max(direction.increment_rad()[0].abs());
    let mask_beams = residual_pixel_beams(&info.beam_set, channels, polarizations, cell_rad)
        .map_err(|reason| DeconvolveError::InvalidImage { reason })?;

    let mut residual_masks = Vec::with_capacity(channels);
    let mut saved_residual_mask_bytes: Option<u64> = None;
    if res_img.default_mask_name().is_some() {
        for ch in 0..channels {
            let slice = res_img.get_mask_slice(&[0, 0, 0, ch], &[nx, ny, 1, 1], &[1; 4])?;
            residual_masks.push(
                slice.map(|m| Support::new(PlaneShape::new(nx, ny), m.iter().copied().collect())),
            );
        }
        saved_residual_mask_bytes = Some((nx * ny * 4) as u64);
    }

    let psf_path = product_path(prefix, &family.names("psf")[0]);
    let psf_img = PagedImage::<f32>::open_with_cache(&psf_path, CACHE_BYTES)?;
    let psf_info = psf_img.image_info()?;
    let psf_beams =
        complete_psf_beams(&psf_info.beam_set, channels, polarizations).map_err(|e| {
            DeconvolveError::InvalidImage {
                reason: e.to_string(),
            }
        })?;
    let psf_pixel_beams = psf_beams
        .as_ref()
        .map(|beams| {
            beams
                .iter()
                .map(|b| {
                    RestoringBeam::new(
                        b.major_fwhm_rad() / cell_rad,
                        b.minor_fwhm_rad() / cell_rad,
                        b.position_angle_rad(),
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Vec::into_boxed_slice)
                .map(Arc::from)
        })
        .transpose()
        .map_err(|e| DeconvolveError::InvalidImage {
            reason: e.to_string(),
        })?;

    let pb_name = family
        .names("pb")
        .into_iter()
        .next()
        .unwrap_or_else(|| "pb".to_string());
    let pb_path = product_path(prefix, &pb_name);
    let needs_pb = imaging.nsigma > 0.0 || imaging.usemask == UseMask::Pb || imaging.pbmask > 0.0;
    let saved_pb = if pb_path.exists() {
        let pb_img = PagedImage::<f32>::open_with_cache(&pb_path, CACHE_BYTES)?;
        Some(SavedMosaicBeam::new(&pb_path, &pb_img)?)
    } else if needs_pb {
        return Err(DeconvolveError::MissingPrimaryBeam { path: pb_path });
    } else {
        None
    };

    Ok(InspectedImages {
        family,
        shape: [nx, ny],
        polarizations,
        channels,
        stokes,
        direction,
        spectral,
        coordinates,
        object_name,
        telescope,
        psf_beams,
        psf_pixel_beams,
        mask_beams,
        saved_pb,
        residual_masks,
        saved_residual_mask_bytes,
        model_paths,
        has_existing_model,
    })
}

fn configure_imaging_from_disk(imaging: &mut ImagingRequest, inspected: &InspectedImages) {
    imaging.imsize = inspected.shape;
    imaging.stokes = inspected.stokes.clone();
    imaging.specmode = if matches!(inspected.family, Family::Single) && inspected.channels > 1 {
        SpecMode::Cube
    } else {
        SpecMode::Mfs
    };
}

fn extract_stokes(
    coordinates: &CoordinateSystem,
) -> Result<Vec<PolarizationCoordinate>, DeconvolveError> {
    let Some(idx) = coordinates.find_coordinate(CoordinateType::Stokes) else {
        return Ok(vec![PolarizationCoordinate::StokesI]);
    };
    let CoordinateModel::Stokes(stokes) = coordinates.coordinate(idx) else {
        return Ok(vec![PolarizationCoordinate::StokesI]);
    };
    stokes
        .stokes()
        .iter()
        .map(|s| match s {
            StokesType::I => Ok(PolarizationCoordinate::StokesI),
            StokesType::Q => Ok(PolarizationCoordinate::StokesQ),
            StokesType::U => Ok(PolarizationCoordinate::StokesU),
            StokesType::V => Ok(PolarizationCoordinate::StokesV),
            StokesType::RR => Ok(PolarizationCoordinate::CircularRr),
            StokesType::RL => Ok(PolarizationCoordinate::CircularRl),
            StokesType::LR => Ok(PolarizationCoordinate::CircularLr),
            StokesType::LL => Ok(PolarizationCoordinate::CircularLl),
            StokesType::XX => Ok(PolarizationCoordinate::LinearXx),
            StokesType::XY => Ok(PolarizationCoordinate::LinearXy),
            StokesType::YX => Ok(PolarizationCoordinate::LinearYx),
            StokesType::YY => Ok(PolarizationCoordinate::LinearYy),
            other => Err(DeconvolveError::InvalidImage {
                reason: format!("unsupported Stokes axis value {other:?}"),
            }),
        })
        .collect()
}

fn extract_spectral(coordinates: &CoordinateSystem, channels: usize) -> ImageSpectralCoordinate {
    let Some(idx) = coordinates.find_coordinate(CoordinateType::Spectral) else {
        return ImageSpectralCoordinate {
            frequency_reference: FrequencyRef::LSRK,
            reference_frequency_hz: DEFAULT_REST_FREQUENCY_HZ,
            increment_hz: 1.0e6,
            channel_table_hz: None,
            rest_frequency_hz: DEFAULT_REST_FREQUENCY_HZ,
            additional_rest_frequencies_hz: Vec::new(),
            undefined_frame: false,
        };
    };
    let CoordinateModel::Spectral(spec) = coordinates.coordinate(idx) else {
        unreachable!("CoordinateType::Spectral must hold CoordinateModel::Spectral");
    };
    let ref_freq = spec
        .world_frequency_hz(0.0)
        .unwrap_or(DEFAULT_REST_FREQUENCY_HZ);
    let inc = spec
        .world_increment_hz()
        .ok()
        .filter(|v| v.is_finite() && *v != 0.0)
        .unwrap_or(1.0e6);
    let rest_freqs = spec.rest_frequencies();
    let primary_rest = rest_freqs
        .first()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(DEFAULT_REST_FREQUENCY_HZ);
    let additional = rest_freqs.iter().skip(1).copied().collect();
    let table = if !spec.has_linear_mapping() && channels > 1 {
        (0..channels)
            .map(|ch| spec.world_frequency_hz(ch as f64))
            .collect::<Result<Vec<_>, _>>()
            .ok()
    } else {
        None
    };
    ImageSpectralCoordinate {
        frequency_reference: spec.frequency_ref(),
        reference_frequency_hz: ref_freq,
        increment_hz: inc,
        channel_table_hz: table,
        rest_frequency_hz: primary_rest,
        additional_rest_frequencies_hz: additional,
        undefined_frame: spec.has_undefined_frame(),
    }
}

fn deconvolve_algorithm(imaging: &ImagingRequest) -> ReconstructionAlgorithm {
    let scales_px = if imaging.scales.is_empty() {
        vec![0.0]
    } else {
        imaging.scales.clone()
    };
    match imaging.deconvolver {
        Deconvolver::Mtmfs => ReconstructionAlgorithm::Mtmfs {
            scales_px,
            small_scale_bias: imaging.smallscalebias,
        },
        _ if !imaging.solves() => ReconstructionAlgorithm::Dirty,
        Deconvolver::Hogbom => ReconstructionAlgorithm::Hogbom,
        Deconvolver::Clark => ReconstructionAlgorithm::Clark,
        Deconvolver::ClarkStokes => ReconstructionAlgorithm::ClarkStokes,
        Deconvolver::Mem => ReconstructionAlgorithm::Mem,
        Deconvolver::Multiscale => ReconstructionAlgorithm::Multiscale {
            scales_px,
            small_scale_bias: imaging.smallscalebias,
        },
    }
}

fn build_compiled_problem(
    request: &DeconvolveRequest,
    inspected: &InspectedImages,
) -> Result<(CompiledProblem, PreparedImageDomain, CasaImageDomainOutput), DeconvolveError> {
    let imaging = &request.imaging;
    let mtmfs = matches!(inspected.family, Family::Taylor { .. });
    let basis = if mtmfs {
        ReconstructionBasis::Taylor {
            terms: imaging.nterms,
        }
    } else if inspected.channels > 1 {
        ReconstructionBasis::ChannelLocal {
            channels: inspected.channels,
        }
    } else {
        ReconstructionBasis::Constant
    };
    let algorithm = deconvolve_algorithm(imaging);

    let controls = if algorithm == ReconstructionAlgorithm::Dirty {
        ReconstructionControls::new(0, 1.0, 0.0)
    } else {
        let iterations = imaging.iterations();
        let base = ReconstructionControls::new(iterations, imaging.gain, imaging.threshold)
            .with_cycle_limits(iterations.max(1), None)
            .with_hogbom_iteration_accounting(if algorithm == ReconstructionAlgorithm::Hogbom {
                imaging.hogbom_iteration_mode
            } else {
                HogbomIterationAccounting::Strict
            })
            .with_cycle_threshold(1.0, 0.05, 0.8)
            .with_noise_estimate(if imaging.fastnoise {
                casa_imaging_deconvolution::NoiseEstimate::Fast
            } else {
                casa_imaging_deconvolution::NoiseEstimate::Robust
            })
            .with_primary_beam_mask(imaging.pbmask);
        if imaging.nsigma > 0.0 {
            base.with_noise_sigma(imaging.nsigma)
        } else {
            base
        }
    };

    let restoring_beam = match imaging.restoringbeam {
        _ if !imaging.restoration => RestoringBeamPolicy::None,
        RestoringBeamPolicy::PerPlane if mtmfs && inspected.stokes.len() == 1 => {
            RestoringBeamPolicy::Common
        }
        policy => policy,
    };

    let mut products = vec![
        ProductKind::Psf,
        ProductKind::SumWeights,
        ProductKind::Beam,
        ProductKind::Residual,
        ProductKind::Mask,
    ];
    if imaging.niter > 0
        || imaging.restoration
        || imaging.has_start_model()
        || inspected.has_existing_model
    {
        products.push(ProductKind::Model);
    }
    if imaging.restoration {
        products.push(ProductKind::RestoredImage);
    }
    if mtmfs {
        products.push(ProductKind::TaylorTerms);
        if imaging.restoration
            && imaging.nterms > 1
            && inspected.stokes == [PolarizationCoordinate::StokesI]
        {
            products.extend([ProductKind::SpectralIndex, ProductKind::SpectralIndexError]);
            if imaging.nterms > 2 {
                products.push(ProductKind::SpectralCurvature);
            }
        }
    }

    let science = ScientificContract::new(
        SpectralContract::new(
            SpectralSamplingLaw::NEAREST,
            if restoring_beam == RestoringBeamPolicy::Common {
                SpectralCoupling::CommonRestoringBeam
            } else {
                SpectralCoupling::Independent
            },
        ),
        MeasurementEquationContract::new(
            InstrumentResponse::Scalar,
            DeclaredInnerProducts::new(
                ModelInnerProduct::HermitianEuclidean,
                VisibilityInnerProduct::HermitianEuclidean,
            ),
        ),
    );
    let specification = ProblemSpecification::new(
        science,
        ReconstructionContract::new(
            basis,
            algorithm,
            controls,
            PolarizationContract::new(inspected.stokes.clone()),
        ),
        WeightingContract::new(WeightingScheme::Natural, WeightDensityScope::NotApplicable),
        ProductRequirements::new(
            products,
            ProductNormalization::UnitResponse,
            restoring_beam,
            ProductValidityPolicies::new(
                PrimaryBeamValidityPolicy::new(
                    0.2,
                    ProductSupportComparison::StrictlyGreater,
                    ProductBlankingPolicy::Zero,
                )?,
                TaylorValidityPolicy::new(
                    TaylorSupportReference::PrincipalResidualTaylor0PositiveMaximum,
                    0.1,
                    ProductSupportComparison::StrictlyGreater,
                    ProductBlankingPolicy::Zero,
                )?,
            )
            .with_uncorrected_mask(UncorrectedImageMaskPolicy::None),
        ),
        ObservationTransactionRequirements::new(ModelColumnWrite::Disabled)
            .with_corrected_data_write(casa_imaging_model::CorrectedDataWrite::Disabled),
        NumericsContract::new(
            vec![NumericPrecision::F64],
            ReductionPolicy::UnorderedWithinBudget,
            FiniteValuePolicy::RejectUnflaggedInput,
            NumericalStage::ALL
                .into_iter()
                .map(|stage| (stage, StageErrorBudget::new(1.0e-7, 1.0e-3)))
                .collect(),
        ),
    );

    let domain = PreparedImageDomain {
        role: casa_imaging_model::ImageDomainRole::Main,
        output: imaging.imagename.clone(),
        image_size: inspected.shape,
        direction: inspected.direction,
        coordinates: inspected.coordinates.clone(),
        object_name: inspected.object_name.clone(),
        telescope: inspected.telescope.clone(),
        mask: DomainMask::FullPlane,
        outlier_start_model: None,
        facets: casa_imaging_model::FacetLayout::Single,
        gridder: casa_imaging_model::DomainGridderOverride::Inherit,
        spectral: None,
    };
    let domain_output = domain.output();
    let geometry = build_synthetic_geometry(inspected, &domain);
    build_problem_from_parts(
        imaging,
        inspected,
        specification,
        geometry,
        domain,
        domain_output,
    )
}

fn build_synthetic_geometry(
    inspected: &InspectedImages,
    domain: &PreparedImageDomain,
) -> GeometryInput {
    let sky = inspected.direction.reference_direction();
    let spectral_wcs = match &inspected.spectral.channel_table_hz {
        Some(table) if table.len() == inspected.channels && inspected.channels >= 2 => {
            let mut edges = Vec::with_capacity(table.len() + 1);
            edges.push(table[0] - 0.5 * (table[1] - table[0]));
            for pair in table.windows(2) {
                edges.push(0.5 * (pair[0] + pair[1]));
            }
            edges.push(
                table[table.len() - 1] + 0.5 * (table[table.len() - 1] - table[table.len() - 2]),
            );
            SpectralWcs::Tabular {
                channel_centres_hz: table.clone(),
                channel_boundaries_hz: edges,
            }
        }
        _ => SpectralWcs::Linear {
            channels: inspected.channels,
            reference_pixel: 0.0,
            reference_frequency_hz: inspected.spectral.reference_frequency_hz,
            increment_hz: inspected.spectral.increment_hz,
        },
    };
    let spectral_spec = SpectralCoordinateSpec::new(
        FrequencyFrame::Lsrk,
        FrequencyFrame::Lsrk,
        SpectralFrameAnchor::NotApplicable,
        spectral_wcs,
        RestFrequency::Line {
            hertz: inspected.spectral.rest_frequency_hz,
        },
        DopplerConvention::Radio,
    );
    GeometryInput::new(
        vec![domain.spec()],
        casa_imaging_model::CentreLaws::new(
            PhaseCentreLaw::Fixed(sky),
            PointingCentreLaw::PhaseTrackingCentre,
        ),
        UvwCoordinateLaw::PhaseTrackingCentre,
        spectral_spec,
    )
}

fn build_problem_from_parts(
    imaging: &ImagingRequest,
    inspected: &InspectedImages,
    specification: ProblemSpecification,
    geometry: GeometryInput,
    domain: PreparedImageDomain,
    domain_output: CasaImageDomainOutput,
) -> Result<(CompiledProblem, PreparedImageDomain, CasaImageDomainOutput), DeconvolveError> {
    let spw = SpectralWindowSelection::new(0, vec![0]);
    let partition = PartitionSelection::new(
        PartitionId(0),
        0,
        vec![CorrelationProduct::new(0, Correlation::I)],
    );
    let row_sel = RowSelection::new(
        IdSelection::Only(vec![0]),
        UvSelection::All,
        IntentSelection::All,
    );
    let source = ObservationSourceInput::new(
        ObservationSourceProvenance::new(imaging.imagename.display().to_string()),
        ObservationSelection::new(1, row_sel, vec![partition], vec![spw]),
        SelectedColumns::new(
            VisibilityColumn::CorrectedData,
            FlagPolicy::FlagOrFlagRow,
            WeightColumn::Weight,
        ),
        true,
    );
    let observation = compile_observation(ObservationSnapshotInput::new(vec![source]))?;
    let cells = inspected.shape[0]
        .saturating_mul(inspected.shape[1])
        .saturating_mul(inspected.polarizations)
        .saturating_mul(match inspected.family {
            Family::Single => inspected.channels,
            Family::Taylor { terms } => terms,
        })
        .max(1);
    let model_lifecycle = ModelLifecycleRequirements::new(
        ModelBounds::new(cells, cells, f64::MAX, f64::MAX)?,
        NumericPrecision::F64,
    );

    let problem = casa_imaging_model::compile(ProblemInput::new(
        specification,
        geometry,
        observation,
        model_lifecycle,
    ))?;
    Ok((problem, domain, domain_output))
}

type PreparedStartModel = (Option<StartModel>, Vec<([usize; 3], f64)>);

fn prepare_initial_model(
    request: &DeconvolveRequest,
    inspected: &InspectedImages,
    domain: &PreparedImageDomain,
) -> Result<PreparedStartModel, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let planes = match inspected.family {
        Family::Single => inspected.channels,
        Family::Taylor { terms } => terms,
    };
    let terms = match inspected.family {
        Family::Single => 1,
        Family::Taylor { terms } => terms,
    };
    let start_model = if request.imaging.has_start_model() {
        Some(StartModel::prepare(
            &request.imaging.startmodel,
            domain,
            inspected.polarizations,
            (planes, terms),
        )?)
    } else if inspected.has_existing_model {
        for path in inspected.model_paths.iter().flatten() {
            let img = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
            if img.shape() != [nx, ny, inspected.polarizations, inspected.channels] {
                return Err(DeconvolveError::InvalidImage {
                    reason: format!(
                        "existing model {path:?} has shape {:?}, expected {:?}",
                        img.shape(),
                        [nx, ny, inspected.polarizations, inspected.channels]
                    ),
                });
            }
        }
        Some(StartModel::restart(
            inspected.model_paths.clone().into_boxed_slice(),
            RegridTemplate {
                coordinates: inspected.coordinates.clone(),
                shape: vec![nx, ny, inspected.polarizations, planes],
            },
        ))
    } else {
        None
    };

    let mut fluxes = Vec::new();
    if let Some(model) = &start_model {
        let samples = model.main_samples()?;
        let cells = nx * ny;
        let pols = inspected.polarizations;
        let reported_planes = match inspected.family {
            Family::Single => inspected.channels,
            Family::Taylor { .. } => 1,
        };
        for ch in 0..reported_planes {
            for pol in 0..pols {
                let offset = (ch * pols + pol) * cells;
                let sum: f64 = samples[offset..offset + cells]
                    .iter()
                    .map(|&v| f64::from(v))
                    .sum();
                fluxes.push(([0, ch, pol], sum));
            }
        }
    }
    Ok((start_model, fluxes))
}

fn read_image_x_major(
    path: &Path,
    nx: usize,
    ny: usize,
    pols: usize,
    channels: usize,
) -> Result<ndarray::ArrayD<f32>, ImageError> {
    let image = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
    image.get_slice(&[0, 0, 0, 0], &[nx, ny, pols, channels])
}

fn read_initial_pass_images(
    prefix: &Path,
    inspected: &InspectedImages,
) -> Result<PassImages, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let cells = nx * ny;
    let pols = inspected.polarizations;
    let channels = inspected.channels;
    let (terms, moments) = match inspected.family {
        Family::Single => (1, 1),
        Family::Taylor { terms } => (terms, 2 * terms - 1),
    };

    let mut residual = vec![0.0_f32; channels * terms * pols * cells];
    for (term, name) in inspected.family.names("residual").iter().enumerate() {
        let path = product_path(prefix, name);
        let data = read_image_x_major(&path, nx, ny, pols, channels)?;
        for ch in 0..channels {
            for pol in 0..pols {
                let plane = (ch * terms + term) * pols + pol;
                let out = &mut residual[plane * cells..(plane + 1) * cells];
                for (index, val) in out.iter_mut().enumerate() {
                    let (x, y) = (index / ny, index % ny);
                    *val = data[&[x, y, pol, ch][..]];
                }
            }
        }
    }

    let mut psf = vec![0.0_f32; channels * moments * pols * cells];
    for (moment, name) in inspected.family.names("psf").iter().enumerate() {
        let path = product_path(prefix, name);
        let data = read_image_x_major(&path, nx, ny, pols, channels)?;
        for ch in 0..channels {
            for pol in 0..pols {
                let plane = (ch * moments + moment) * pols + pol;
                let out = &mut psf[plane * cells..(plane + 1) * cells];
                for (index, val) in out.iter_mut().enumerate() {
                    let (x, y) = (index / ny, index % ny);
                    *val = data[&[x, y, pol, ch][..]];
                }
            }
        }
    }

    let sum_count = channels * moments * pols;
    Ok(PassImages {
        domain: 0,
        shape: [nx, ny],
        channels: 0..channels,
        polarizations: pols,
        residual,
        psf: Some(psf),
        sum_weights: vec![1.0; sum_count],
        published_sum_weights: vec![1.0; sum_count],
        weight: None,
    })
}

fn prepare_mask_plans(
    request: &DeconvolveRequest,
    inspected: &InspectedImages,
    domain: &PreparedImageDomain,
    context: &RunContext,
) -> Result<(ImageDomainReconstructionMaskPlans, Reservation), DeconvolveError> {
    let imaging = &request.imaging;
    let mask_path = product_path(&imaging.imagename, "mask");
    let has_explicit_user_mask = !imaging.mask_images.is_empty()
        || !imaging.mask_box.is_empty()
        || imaging.mask_polygon.is_some()
        || imaging.explicit_empty_mask;

    let domain_mask = match (imaging.usemask, mask_path.exists()) {
        (UseMask::AutoMultithresh, true) => {
            let previous = MaskInput::open(&mask_path)?.read()?;
            DomainMask::AutoMultithresh {
                controls: crate::compile::domains::automask_controls(imaging),
                previous: Some((previous.0, previous.1.into())),
            }
        }
        (UseMask::User, true) if !has_explicit_user_mask => {
            let (planes, support) = MaskInput::open(&mask_path)?.read()?;
            let base = DomainMask::PixelSupport {
                planes,
                support: support.into(),
            };
            named_with_pbmask(base, imaging.pbmask)
        }
        _ => request_mask(imaging, &inspected.spectral, inspected.channels)?,
    };

    let mask_domain = PreparedImageDomain {
        role: domain.role.clone(),
        output: domain.output.clone(),
        image_size: domain.image_size,
        direction: domain.direction,
        coordinates: domain.coordinates.clone(),
        object_name: domain.object_name.clone(),
        telescope: domain.telescope.clone(),
        mask: domain_mask,
        outlier_start_model: None,
        facets: domain.facets,
        gridder: domain.gridder,
        spectral: None,
    };
    Ok(mask_plans(&[mask_domain], inspected.channels, context)?)
}

fn build_minor_setup<'a>(
    imaging: &ImagingRequest,
    inspected: &'a InspectedImages,
    mask_plans: &ImageDomainReconstructionMaskPlans,
) -> MinorCycleSetup<'a> {
    MinorCycleSetup {
        psf_cutoff: DEFAULT_PSF_CUTOFF,
        psf_beams: inspected.psf_pixel_beams.clone(),
        outlier_psf_beams: Vec::new(),
        mask_beams: inspected.mask_beams.clone(),
        algorithm: deconvolve_algorithm(imaging),
        accounting: imaging.hogbom_iteration_mode,
        response: None,
        saved_weighted_residual: false,
        nsigma: imaging.nsigma,
        noise: if imaging.fastnoise {
            casa_imaging_deconvolution::NoiseEstimate::Fast
        } else {
            casa_imaging_deconvolution::NoiseEstimate::Robust
        },
        automask: mask_plans.automatic(),
        primary_beam: None,
        saved_primary_beam: inspected.saved_pb.as_ref(),
        residual_pixel_mask: false,
        pbmask: imaging.pbmask,
        retain_end_residual: true,
    }
}

fn apply_minor_updates_and_refresh(
    problem: &CompiledProblem,
    model_lifecycle: &ModelLifecycle,
    scientific: MajorCycleCompletion,
    minor: MinorCycleOutcome,
    inspected: &InspectedImages,
    normal_storage: NormalStoragePlan,
) -> Result<MajorCycleCompletion, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let cells = nx * ny;
    let pols = inspected.polarizations;
    let channels = inspected.channels;
    let terms = match inspected.family {
        Family::Single => 1,
        Family::Taylor { terms } => terms,
    };

    let mut refreshed_residual = vec![0.0_f32; channels * terms * pols * cells];
    for plane in minor.end_residuals {
        debug_assert_eq!(plane.domain, 0);
        debug_assert_eq!(plane.terms.len(), terms);
        for (term, values) in plane.terms.into_iter().enumerate() {
            let dst_idx = (plane.channel * terms + term) * pols + plane.polarization;
            let dst = &mut refreshed_residual[dst_idx * cells..(dst_idx + 1) * cells];
            for (dst_val, src_val) in dst.iter_mut().zip(values) {
                *dst_val = src_val as f32;
            }
        }
    }

    let (previous_normal, base_model) = scientific.into_parts();
    let updated_model =
        model_lifecycle.prepare_final_updates(base_model, minor.terms, minor.dense)?;
    let mut refresh = MajorCycle::refresh(problem, previous_normal, updated_model, normal_storage)?;
    refresh.parts().1.append(PassImages {
        domain: 0,
        shape: [nx, ny],
        channels: 0..channels,
        polarizations: pols,
        residual: refreshed_residual,
        psf: None,
        sum_weights: Vec::new(),
        published_sum_weights: Vec::new(),
        weight: None,
    })?;
    Ok(refresh.finish_read()?)
}

#[allow(clippy::too_many_arguments)]
fn publish_deconvolve_products(
    imaging: &ImagingRequest,
    problem: &CompiledProblem,
    scientific: &MajorCycleCompletion,
    masks: &ReconstructionMaskSet,
    inspected: &InspectedImages,
    domain_output: CasaImageDomainOutput,
    team: &casa_imaging_runtime::pass::WorkerTeam,
    context: &RunContext,
    mem_alpha: Option<f32>,
    actual_iterations: usize,
) -> Result<Vec<String>, DeconvolveError> {
    let mut controls = ContinuumProductControls::default()
        .preserving_saved_psfs(false, false)
        .with_reused_single_psf();
    if actual_iterations == 0 {
        controls = controls.preserving_saved_residuals();
    }
    if let Some(mask_bytes) = inspected.saved_residual_mask_bytes {
        controls = controls.with_saved_residual_mask(mask_bytes);
    }

    let mut inputs = ContinuumProductInputs::from_major_cycle(problem, scientific);
    inputs = match masks {
        ReconstructionMaskSet::Shared(mask) => inputs.with_reconstruction_mask(mask),
        ReconstructionMaskSet::Domains(masks) => inputs.with_domain_reconstruction_masks(masks),
    };
    if let Some(beams) = inspected.psf_beams.as_deref() {
        inputs = inputs.with_saved_psf_beams(beams)?;
    }
    if let Some(saved_pb) = &inspected.saved_pb {
        controls = controls.preserving_mosaic_products(saved_pb.reading_bytes(), false);
        inputs = inputs.with_saved_mosaic_beam(saved_pb)?;
    }

    let mut planned = PlannedContinuumGeneration::new(&inputs, &controls)?;
    if actual_iterations == 0
        && !imaging.restoration
        && !imaging.has_start_model()
        && !inspected.has_existing_model
    {
        planned = planned.without_single_term_model();
    }

    let free = free_memory(&context.host, &context.policy);
    let workers = team.workers();
    let mut writer = CasaImageWriter::for_domains([domain_output]);
    if let Some(alpha) = mem_alpha {
        writer.set_mem_alpha(alpha)?;
    }

    let mut window = ProductStoragePlan::new(1, workers)?;
    let mut demand = planned.demand(&inputs, window, &writer)?;
    if demand.peak_residency_bytes() > free {
        for count in (1..workers).rev() {
            window = ProductStoragePlan::new(1, count)?;
            demand = planned.demand(&inputs, window, &writer)?;
            if demand.peak_residency_bytes() <= free {
                break;
            }
        }
    }
    let _held = admit(
        &context.host,
        &context.policy,
        &casa_imaging_runtime::Demand {
            phase: "products",
            memory: demand.peak_residency_bytes(),
        },
    )?;

    produce_continuum_members(&planned, &inputs, window, team, &writer)?;
    let mut published = Vec::new();
    writer.publish(|image: &Path| published.push(image.to_string_lossy().into_owned()))?;
    Ok(published)
}
