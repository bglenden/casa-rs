// SPDX-License-Identifier: LGPL-3.0-or-later

//! Execution engine for standalone image-domain `deconvolve` (#2698).
//!
//! Opens on-disk `.psf`/`.residual` (`.tt*` for `mtmfs`) and optional `.pb` /
//! `.mask` / `.model` images, compiles a synthetic [`CompiledProblem`], runs
//! [`prepare_minor_cycle_with_residual_masks`] and [`casa_imaging_runtime::run_minor_cycle`] (with
//! `retain_end_residual: true`), refreshes the normal state with the minor
//! cycle's end residual, and publishes products via
//! [`produce_continuum_members`] and [`CasaImageWriter`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::Correlation;
use casa_imageanalysis::RegridTemplate;
use casa_images::{ImageError, PagedImage};
use casa_imaging_deconvolution::{
    CleanStop, Controller, CycleControls, ImageDomainReconstructionMaskPlans, MajorCycle,
    MajorCycleCompletion, MajorCycleError, ModelLifecycle, ModelLifecycleError, ModelStoragePlan,
    NormalStateError, NormalStoragePlan, NormalValues, PassImages, ReconstructionMaskSet,
    ResidualStatistics,
};
use casa_imaging_model::{
    CompileObservationError, CompileProblemError, CompiledProblem, CorrelationProduct,
    DeclaredInnerProducts, DopplerConvention, FiniteValuePolicy, FlagPolicy, FrequencyFrame,
    GeometryInput, HogbomIterationAccounting, IdSelection, InstrumentResponse, IntentSelection,
    MeasurementEquationContract, ModelBounds, ModelColumnWrite, ModelContractError,
    ModelInnerProduct, ModelLifecycleRequirements, NumericPrecision, NumericalStage,
    NumericsContract, ObservationSelection, ObservationSnapshotInput, ObservationSourceInput,
    ObservationSourceProvenance, ObservationTransactionRequirements, PartitionSelection,
    PhaseCentreLaw, PointingCentreLaw, PolarizationContract, PolarizationCoordinate,
    PrimaryBeamValidityPolicy, ProblemInput, ProblemSpecification, ProductBlankingPolicy,
    ProductKind, ProductNormalization, ProductRequirements, ProductSupportComparison,
    ProductValidityPolicies, ProductValidityPolicyError, ReconstructionAlgorithm,
    ReconstructionBasis, ReconstructionContract, ReconstructionControls, ReductionPolicy,
    RestFrequency, RestoringBeamPolicy, RowSelection, ScientificContract, SelectedColumns,
    SpectralContract, SpectralCoordinateSpec, SpectralCoupling, SpectralFrameAnchor,
    SpectralSamplingLaw, SpectralWcs, SpectralWindowSelection, StageErrorBudget,
    TaylorSupportReference, TaylorValidityPolicy, UncorrectedImageMaskPolicy, UvSelection,
    UvwCoordinateLaw, VisibilityColumn, VisibilityInnerProduct, WeightColumn, WeightDensityScope,
    WeightingContract, WeightingScheme, compile_observation,
};
use casa_imaging_products::{
    CasaImageDomainOutput, CasaImageWriter, ContinuumProductControls, ContinuumProductInputs,
    DEFAULT_PSF_CUTOFF, PlannedContinuumGeneration, ProductStoragePlan, ProductsError,
    produce_continuum_members,
};
use casa_imaging_runtime::pass::{BackendChoice, PassError, WorkerTeams};
use casa_imaging_runtime::{
    Admission, Cancelled, MinorCycleOutcome, MinorCycleRunError, MinorCycleSetup, OwnerBytes,
    PsfCache, Reservation, RunStatus, RunSummary, admit, admit_owned, free_memory, mask_bytes,
    prepare_bytes, prepare_minor_cycle_with_residual_masks, psf_cache_bytes, run_phase,
};
use casa_observation::PartitionId;
use thiserror::Error;

use crate::compile::domains::{mask_plans, named_with_pbmask, request_mask};
use crate::compile::{DomainMask, PreparedImageDomain, StartModel};
use crate::restart::{Family, product_path};
use crate::{
    Deconvolver, ImagingRequest, NativeMinorCycleOutcome, NativeMinorCycleStopReason, PlaneRows,
    PrepareError, RunContext, UseMask,
};

use super::DeconvolveRequest;
use super::inspect::{InspectedImages, configure_imaging_from_disk, inspect_images};
use super::memory::{
    admit_resident_and_scratch, admit_scratch, plan_setup_memory, refresh_extra_bytes,
    residual_masks_clone_bytes,
};

pub(super) const CACHE_BYTES: usize = 64 * 1024;
pub(super) const DEFAULT_REST_FREQUENCY_HZ: f64 = 1.420_405_751_786e9;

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

/// Run CASA `deconvolve` on the images at `request.imaging.imagename`.
///
/// # Errors
///
/// Returns [`DeconvolveError`] on missing inputs, `startmodel`/`.model`
/// collisions, inconsistent headers, minor-cycle failure, or product write error.
/// On odd image grids, only Högbom and saved single-term images without a
/// solve support restoration by convolution. Other solvers return
/// [`ProductsError::UnsupportedProblem`] before publication (#2960).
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
    result.map(|outcome| outcome(summary))
}

fn run_inner<'a>(
    request: &'a mut DeconvolveRequest,
    context: &RunContext,
    summary: &mut RunSummary,
) -> Result<impl FnOnce(RunSummary) -> DeconvolveOutcome + use<'a>, DeconvolveError> {
    let cancel = context.cancel.clone();
    let inspected = inspect_images(&request.imaging, context)?;
    configure_imaging_from_disk(&mut request.imaging, &inspected);

    let (problem, domain, domain_output) = build_compiled_problem(request, &inspected)?;
    let teams = WorkerTeams::new(context.policy.cores(&context.host))?;
    let team = teams.compute();

    let cells = inspected.shape[0] * inspected.shape[1];
    let model_lifecycle = ModelLifecycle::new(&problem, ModelStoragePlan::resident(cells)?);
    let normal_storage = NormalStoragePlan::resident(inspected.channels)?;
    let start_model = prepare_start_model(request, &inspected, &domain)?;
    let partial_existing_merge = request.imaging.has_start_model() && inspected.has_existing_model;
    let setup_plan = plan_setup_memory(
        &inspected,
        &model_lifecycle,
        &domain,
        start_model.as_ref(),
        partial_existing_merge,
    )?;
    let mut setup_charge = admit_resident_and_scratch(
        context,
        "deconvolve state",
        setup_plan.retained_bytes,
        setup_plan.peak_bytes - setup_plan.retained_bytes,
    )?;

    let (start_samples, start_model_flux) =
        read_start_model_samples(request, &inspected, start_model)?;
    let model = if let Some(samples) = &start_samples {
        model_lifecycle.initial_from_start_model(samples)?
    } else {
        model_lifecycle.initial_empty()?
    };
    drop(start_samples);
    let prepared_model = model_lifecycle.prepare_final_model(model, std::iter::empty())?;

    let initial_pass = read_initial_pass_images(&request.imaging.imagename, &inspected)?;
    let mut cycle = MajorCycle::initial(&problem, prepared_model, normal_storage.clone())?;
    cycle.parts().1.append(initial_pass)?;
    let mut scientific = cycle.finish_read()?;
    setup_charge.retain(setup_plan.retained_bytes);

    let (mask_plans, _mask_resident) = prepare_mask_plans(request, &inspected, &domain, context)?;
    let mut setup = build_minor_setup(&request.imaging, &inspected, &mask_plans);
    let mut cache = if inspected.family == Family::Single {
        PsfCache::for_reused_single_psf()
    } else {
        PsfCache::default()
    };

    let diagnostics = request.imaging.diagnostics;
    let mask_gen_bytes = mask_bytes(&scientific, &mask_plans);
    let mask_copies = if mask_plans.automatic() { 2 } else { 1 };
    let _masks_charge = admit_resident_and_scratch(
        context,
        "reconstruction masks",
        mask_copies * mask_gen_bytes,
        0,
    )?;
    let psf_bytes = psf_cache_bytes(&scientific);
    let psf_cache_charge = admit_owned(
        &context.host,
        &context.policy,
        &casa_imaging_runtime::Demand {
            phase: "psf cache",
            memory: psf_bytes,
        },
        0,
        OwnerBytes {
            other: psf_bytes,
            ..OwnerBytes::default()
        },
    )?;
    let (prepared, kept) = run_phase(
        "minor-cycle preparation",
        &cancel,
        diagnostics,
        summary,
        || {
            let clone_bytes = residual_masks_clone_bytes(&inspected.residual_masks);
            let mut preparing = admit_scratch(
                context,
                "minor-cycle preparation",
                prepare_bytes(&scientific, &mask_plans, &setup, &cache, team.workers())
                    .saturating_add(clone_bytes),
            )?;
            let prepared = prepare_minor_cycle_with_residual_masks(
                &scientific,
                &mask_plans,
                &setup,
                &mut cache,
                team,
                inspected.residual_masks.clone(),
                None,
            )
            .map_err(DeconvolveError::from)?;
            let kept = preparing.split(prepared.retained_bytes().saturating_add(clone_bytes));
            Ok::<_, DeconvolveError>((prepared, kept))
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
            mask_plans: &mask_plans,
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
        kept,
        scientific,
        summary,
    )?;
    scientific = minor_phase.scientific;
    let _ = setup.saved_primary_beam.take();
    drop((cache, psf_cache_charge));

    summary.minor_cycles = usize::from(!minor_phase.minor_cycles.is_empty());
    summary.minor_iterations = minor_phase.total_minor_iterations;
    summary.stop = minor_phase.stop;

    if cancel.is_cancelled() {
        return Err(DeconvolveError::Cancelled);
    }

    publish_deconvolve_products(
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
        &mut summary.products,
    )?;
    drop(setup_charge);

    Ok(move |summary: RunSummary| DeconvolveOutcome {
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
        published_products: summary.products.clone(),
        summary,
    })
}

struct MinorPhaseInputs<'a> {
    request: &'a DeconvolveRequest,
    problem: &'a CompiledProblem,
    model_lifecycle: &'a ModelLifecycle,
    inspected: &'a InspectedImages,
    normal_storage: NormalStoragePlan,
    mask_plans: &'a ImageDomainReconstructionMaskPlans,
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
    kept: Reservation,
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

    let mut controller = Controller::new(inputs.controls);
    if controller.clean_complete(&statistics).is_none() {
        let cycle_controls = CycleControls {
            iterations: inputs.request.imaging.niter,
            threshold: inputs.global_threshold,
            threshold_reached: true,
            gain: inputs.request.imaging.gain,
            nsigma: inputs.request.imaging.nsigma,
        };
        let minor = run_phase("minor cycle", cancel, diagnostics, summary, || {
            let _solving = super::memory::admit_minor_cycle(
                inputs.context,
                &scientific,
                inputs.mask_plans,
                inputs.setup,
                &cycle_controls,
                inputs.cache,
                inputs.team.workers(),
                prepared.retained_bytes(),
            )?;
            let minor = casa_imaging_runtime::run_minor_cycle(
                prepared,
                &scientific,
                inputs.setup,
                &cycle_controls,
                inputs.cache,
                inputs.team,
                (&inputs.context.host, &inputs.context.policy),
            )
            .map_err(DeconvolveError::from);
            // `deconvolve` runs a single minor cycle, so drop cached solver PSF
            // products before `_solving` releases the minor-cycle reservation.
            *inputs.cache = PsfCache::default();
            minor
        })?;
        drop(kept);

        if minor.mem_alpha.is_some() {
            mem_alpha = minor.mem_alpha;
        }
        masks = ReconstructionMaskSet::Domains(minor.masks.clone());
        total_minor_iterations = minor.summary.iterations;
        total_actual_minor_iterations = minor.summary.components;

        if minor.summary.iterations == 0 {
            zero_iterations_stop = true;
        } else {
            controller.record_minor_cycle(minor.summary.iterations, minor.summary.peak);
            let after_stats = ResidualStatistics {
                peak: minor.summary.peak,
                peak_no_mask: statistics.peak_no_mask.min(minor.summary.peak),
                psf_sidelobe: statistics.psf_sidelobe,
                nsigma_threshold: statistics.nsigma_threshold,
                mask_sum: statistics.mask_sum,
            };
            stop = controller.clean_complete(&after_stats);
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
                inputs.team.workers(),
                inputs.context,
            )?;
        }
    } else {
        zero_iterations_stop = true;
        drop((prepared, kept));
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
        // CASA stores the Jy threshold as Float before both the initial
        // convergence check and the minor cycle's strict threshold test.
        let threshold = f64::from(imaging.threshold as f32);
        let base = ReconstructionControls::new(iterations, imaging.gain, threshold)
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

type PreparedStartModel = (Option<Vec<f32>>, Vec<([usize; 3], f64)>);

fn prepare_start_model(
    request: &DeconvolveRequest,
    inspected: &InspectedImages,
    domain: &PreparedImageDomain,
) -> Result<Option<StartModel>, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let planes = match inspected.family {
        Family::Single => inspected.channels,
        Family::Taylor { terms } => terms,
    };
    let terms = match inspected.family {
        Family::Single => 1,
        Family::Taylor { terms } => terms,
    };
    Ok(if request.imaging.has_start_model() {
        Some(StartModel::prepare(
            &request.imaging.startmodel,
            domain,
            inspected.polarizations,
            (planes, terms),
        )?)
    } else if inspected.has_existing_model {
        Some(StartModel::restart(
            inspected.model_paths.clone().into_boxed_slice(),
            RegridTemplate {
                coordinates: inspected.coordinates.clone(),
                shape: vec![nx, ny, inspected.polarizations, planes],
            },
        ))
    } else {
        None
    })
}

fn read_start_model_samples(
    request: &DeconvolveRequest,
    inspected: &InspectedImages,
    start_model: Option<StartModel>,
) -> Result<PreparedStartModel, DeconvolveError> {
    let Some(model) = start_model else {
        return Ok((None, Vec::new()));
    };
    let [nx, ny] = inspected.shape;
    let mut samples = model.main_samples()?;
    let cells = nx * ny;
    let pols = inspected.polarizations;
    if request.imaging.has_start_model() && inspected.has_existing_model {
        let per_plane = cells * pols;
        for (term, existing_opt) in inspected.model_paths.iter().enumerate() {
            if request
                .imaging
                .startmodel
                .get(term)
                .and_then(Option::as_ref)
                .is_none()
                && let Some(path) = existing_opt
            {
                let img = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
                let values = img.get()?;
                let offset = term * per_plane;
                for (dst, &src) in samples[offset..offset + per_plane]
                    .iter_mut()
                    .zip(values.reversed_axes().iter())
                {
                    *dst = src;
                }
            }
        }
    }

    let mut fluxes = Vec::new();
    match inspected.family {
        Family::Single => {
            for ch in 0..inspected.channels {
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
        Family::Taylor { .. } => {
            for pol in 0..pols {
                let offset = pol * cells;
                let sum: f64 = samples[offset..offset + cells]
                    .iter()
                    .map(|&v| f64::from(v))
                    .sum();
                fluxes.push(([0, 0, pol], sum));
            }
        }
    }
    Ok((Some(samples), fluxes))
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
    let mut residual_has_finite = vec![false; channels * pols];
    for (term, name) in inspected.family.names("residual").iter().enumerate() {
        let path = product_path(prefix, name);
        let data = read_image_x_major(&path, nx, ny, pols, channels)?;
        for ch in 0..channels {
            for pol in 0..pols {
                let plane = (ch * terms + term) * pols + pol;
                let out = &mut residual[plane * cells..(plane + 1) * cells];
                let mut any_finite = false;
                for (index, val) in out.iter_mut().enumerate() {
                    let (x, y) = (index / ny, index % ny);
                    let raw = data[&[x, y, pol, ch][..]];
                    if raw.is_finite() {
                        *val = raw;
                        any_finite = true;
                    } else {
                        *val = 0.0;
                    }
                }
                if term == 0 {
                    residual_has_finite[ch * pols + pol] = any_finite;
                }
            }
        }
    }

    let mut psf = vec![0.0_f32; channels * moments * pols * cells];
    let mut plane_valid = vec![false; channels * pols];
    let plane_shape = casa_imaging_deconvolution::PlaneShape::new(nx, ny);
    for (moment, name) in inspected.family.names("psf").iter().enumerate() {
        let path = product_path(prefix, name);
        let data = read_image_x_major(&path, nx, ny, pols, channels)?;
        for ch in 0..channels {
            for pol in 0..pols {
                let plane = (ch * moments + moment) * pols + pol;
                let out = &mut psf[plane * cells..(plane + 1) * cells];
                for (index, val) in out.iter_mut().enumerate() {
                    let (x, y) = (index / ny, index % ny);
                    let raw = data[&[x, y, pol, ch][..]];
                    *val = if raw.is_finite() { raw } else { 0.0 };
                }
                if moment == 0 {
                    let psf_peak_ok = casa_imaging_deconvolution::psf_peak(out, plane_shape)
                        .is_some_and(|idx| out[idx].is_finite() && out[idx] > 0.0);
                    plane_valid[ch * pols + pol] =
                        residual_has_finite[ch * pols + pol] && psf_peak_ok;
                }
            }
        }
    }

    let sum_count = channels * moments * pols;
    let mut sum_weights = vec![0.0_f64; sum_count];
    for ch in 0..channels {
        for moment in 0..moments {
            for pol in 0..pols {
                if plane_valid[ch * pols + pol] {
                    sum_weights[(ch * moments + moment) * pols + pol] = 1.0;
                }
            }
        }
    }
    Ok(PassImages {
        domain: 0,
        shape: [nx, ny],
        channels: 0..channels,
        polarizations: pols,
        residual,
        psf: Some(psf),
        sum_weights: sum_weights.clone(),
        published_sum_weights: sum_weights,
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

    let cells = inspected.shape[0] * inspected.shape[1];
    let mut existing_mask_charge = Reservation::none();
    let domain_mask = match (imaging.usemask, mask_path.exists()) {
        (UseMask::AutoMultithresh, true) => {
            let (planes, support, charge) =
                super::memory::admit_and_read_existing_mask(&mask_path, cells, context)?;
            existing_mask_charge = charge;
            DomainMask::AutoMultithresh {
                controls: crate::compile::domains::automask_controls(imaging),
                previous: Some((planes, support.into())),
            }
        }
        (UseMask::User, true) if !has_explicit_user_mask => {
            let (planes, support, charge) =
                super::memory::admit_and_read_existing_mask(&mask_path, cells, context)?;
            existing_mask_charge = charge;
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
    let (plans, mut resident) = mask_plans(&[mask_domain], inspected.channels, context)?;
    resident.join(existing_mask_charge);
    Ok((plans, resident))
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

#[allow(clippy::too_many_arguments)]
fn apply_minor_updates_and_refresh(
    problem: &CompiledProblem,
    model_lifecycle: &ModelLifecycle,
    scientific: MajorCycleCompletion,
    mut minor: MinorCycleOutcome,
    inspected: &InspectedImages,
    normal_storage: NormalStoragePlan,
    fft_threads: usize,
    context: &RunContext,
) -> Result<MajorCycleCompletion, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let cells = nx * ny;
    let pols = inspected.polarizations;
    let channels = inspected.channels;
    let terms = match inspected.family {
        Family::Single => 1,
        Family::Taylor { terms } => terms,
    };
    let has_updates = !minor.terms.is_empty() || !minor.dense.is_empty();
    let _refresh_charge = admit_scratch(
        context,
        "residual refresh",
        refresh_extra_bytes(inspected, has_updates, fft_threads)?,
    )?;

    let (previous_normal, base_model) = scientific.into_parts();
    let mut refreshed_residual = vec![0.0_f32; channels * terms * pols * cells];
    match inspected.family {
        Family::Single => {
            for ch in 0..channels {
                for pol in 0..pols {
                    let plane = previous_normal.read_reconstruction_plane(0, ch, pol)?;
                    let dst_idx = ch * pols + pol;
                    let dst = &mut refreshed_residual[dst_idx * cells..(dst_idx + 1) * cells];
                    match plane.residual() {
                        NormalValues::Real(values) => dst.copy_from_slice(values),
                        NormalValues::Complex(values) => {
                            for (dst_val, src_val) in dst.iter_mut().zip(values) {
                                *dst_val = src_val.re as f32;
                            }
                        }
                    }
                }
            }
        }
        Family::Taylor { .. } => {
            drop(std::mem::take(&mut minor.end_residuals));
            refresh_taylor_residual_planes(
                &previous_normal,
                [nx, ny],
                terms,
                pols,
                &minor,
                &mut refreshed_residual,
                fft_threads,
            )?;
        }
    }
    if matches!(inspected.family, Family::Single) {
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
    }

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

fn refresh_taylor_residual_planes(
    previous_normal: &casa_imaging_deconvolution::FinalNormalState,
    shape_arr: [usize; 2],
    terms: usize,
    pols: usize,
    minor: &MinorCycleOutcome,
    refreshed_residual: &mut [f32],
    fft_threads: usize,
) -> Result<(), DeconvolveError> {
    let [nx, ny] = shape_arr;
    let cells = nx * ny;
    let window = previous_normal.read_window(0..1)?;
    let moments = 2 * terms - 1;
    let has_updates = !minor.terms.is_empty() || !minor.dense.is_empty();

    let mut deltas = if has_updates {
        let mut planes = vec![vec![0.0_f64; cells]; terms * pols];
        for delta in &minor.terms {
            let cell = delta.cell();
            if cell.domain() != 0 {
                continue;
            }
            let [x, y] = cell.pixel();
            let term = cell.coefficient();
            let pol = cell.polarization();
            if term < terms && pol < pols {
                planes[term * pols + pol][x * ny + y] += delta.increment().value();
            }
        }
        for dense in &minor.dense {
            if dense.domain() != 0 {
                continue;
            }
            let term = dense.coefficient();
            let pol = dense.polarization();
            if term < terms && pol < pols {
                let dst = &mut planes[term * pols + pol];
                for (dst_val, &src_val) in dst.iter_mut().zip(dense.values()) {
                    *dst_val += src_val;
                }
            }
        }
        Some(planes)
    } else {
        None
    };

    let shape = casa_imaging_deconvolution::PlaneShape::new(nx, ny);

    for pol in 0..pols {
        let orig_r = (0..terms)
            .map(|term| {
                window
                    .coefficient_term(term, pol)
                    .map(|view| view.residual().iter().map(|c| c.re).collect::<Vec<f64>>())
                    .unwrap_or_else(|| vec![0.0_f64; cells])
            })
            .collect::<Vec<_>>();

        let updated_r = if let Some(ref mut all_deltas) = deltas {
            let pol_has_delta =
                (0..terms).any(|t| all_deltas[t * pols + pol].iter().any(|&v| v != 0.0));
            if pol_has_delta {
                let psfs = (0..moments)
                    .map(|moment| {
                        window
                            .normal_moment(moment, pol)
                            .map(|view| {
                                view.normal_approximation()
                                    .iter()
                                    .map(|c| c.re)
                                    .collect::<Vec<f64>>()
                            })
                            .unwrap_or_else(|| vec![0.0_f64; cells])
                    })
                    .collect::<Vec<_>>();
                let peak_idx = casa_imaging_deconvolution::psf_peak(&psfs[0], shape)
                    .filter(|&idx| psfs[0][idx].is_finite() && psfs[0][idx] > 0.0)
                    .ok_or_else(|| {
                        MinorCycleRunError::from(casa_imaging_deconvolution::Error::PsfPeak)
                    })?;
                let peak = [peak_idx / ny, peak_idx % ny];
                let r_refs = orig_r.iter().map(Vec::as_slice).collect::<Vec<_>>();
                let p_refs = psfs.iter().map(Vec::as_slice).collect::<Vec<_>>();
                let d_refs = (0..terms)
                    .map(|term| all_deltas[term * pols + pol].as_slice())
                    .collect::<Vec<_>>();
                casa_imaging_deconvolution::refresh_taylor_residuals(
                    shape,
                    terms,
                    peak,
                    &r_refs,
                    &p_refs,
                    &d_refs,
                    fft_threads,
                )
                .map_err(MinorCycleRunError::from)?
            } else {
                orig_r
            }
        } else {
            orig_r
        };

        for (term, values) in updated_r.into_iter().enumerate() {
            let dst_idx = term * pols + pol;
            let dst = &mut refreshed_residual[dst_idx * cells..(dst_idx + 1) * cells];
            for (dst_val, src_val) in dst.iter_mut().zip(values) {
                *dst_val = src_val as f32;
            }
        }
    }
    Ok(())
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
    published: &mut Vec<String>,
) -> Result<(), DeconvolveError> {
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
    // SIImageStore and SIImageStoreMultiTerm use the principal sum of
    // weights for new members, or the residual for standalone inputs.
    let reference = |name| product_path(&imaging.imagename, &inspected.family.names(name)[0]);
    let sumwt = reference("sumwt");
    let origin = if sumwt.is_dir() {
        sumwt
    } else {
        reference("residual")
    };
    writer.inherit_product_memory(&origin)?;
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
    #[cfg(test)]
    if super::tests::CANCEL_AFTER_STAGING.take() {
        context.cancel.cancel();
    }
    if context.cancel.is_cancelled() {
        return Err(DeconvolveError::Cancelled);
    }
    writer.publish(|image: &Path| published.push(image.to_string_lossy().into_owned()))?;
    Ok(())
}
