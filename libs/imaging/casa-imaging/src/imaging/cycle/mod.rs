// SPDX-License-Identifier: LGPL-3.0-or-later
//! The loop of major and minor cycles on the major-cycle pass.
//!
//! The initial pass grids the data and the PSF; each later pass grids the
//! residual `V − A·m` of the model the preceding minor cycle produced.
//! Imaging weights are generated once, before the initial pass, and reused
//! by every pass. The final pass also writes the model column when the run
//! asks for it.

use std::cell::OnceCell;
use std::path::Path;
use std::time::Instant;

use casa_imaging_deconvolution::{CleanStop, Controller, NormalStoragePlan, ResidualStatistics};
use casa_imaging_deconvolution::{
    ImageDomainReconstructionMaskPlans, MajorCycle, MajorCycleCompletion, ModelGeneration,
    ModelLifecycle, ModelStoragePlan, PassAppender, ReconstructionMaskSet,
};
use casa_imaging_model::{CompiledProblem, ModelDeltaTerm, UncorrectedImageMaskPolicy};
use casa_imaging_operator::{Basis, GridPrecision, ModeSet, PlaneRange, WeightingGeneration};
use casa_imaging_products::{
    AnalyticPrimaryBeam, FacetSumWeights, MinorCycleImageResponse, VisibilityProductCompletion,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BoundedSource, CHUNK_PLACEMENTS, Cancel, CubeWeightStore, MajorCyclePass,
    MeasuredRowWork, ModelPreparation, Partition, PassDomain, PassError, PassSummary, Residency,
    VisibilitySink, WaveDemand, WeightCache, WorkerTeams, model_uses_half_plane, needs_row_work,
    row_work_pass_bytes, run_major_cycle, run_row_work_pass,
};
use casa_imaging_runtime::{
    Admitted, CubeState, Demand, Diagnostics, HostResources, MinorCycleOutcome, MinorCycleSetup,
    MinorLayout, PsfCache, Reservation, ResourcePolicy, RunSummary, admit, free_memory, mask_bytes,
    prepare_bytes, prepare_bytes_for, prepare_minor_cycle_with_residual_masks, psf_cache_bytes,
    run_bytes, run_bytes_for, run_minor_cycle, run_phase,
};

use super::charts::{Chart, ChartStitch, charts};
use super::images::{pass_images, prepare_model};
use super::measurement::{
    DomainOperator, KernelAdmission, domain_operator, native_spacing_hz, selected_correlations,
};
use super::observation_source::PlaneBounds;
use super::observation_source::{BatchRoute, ObservationSource};
use super::setup::{self, MinorDemand, RefreshDemand, SetupDemand, WorkerChoice};
use super::visibility_write::{VisibilityWriteTarget, VisibilityWriter};
use super::{ImagingError, trace};
use crate::compile::StartModel;

mod clean;
mod continuation;
mod prediction;
mod separate_psf;
pub(crate) use separate_psf::{SeparatePsf, form as form_separate_psf};
mod seeding;
type BeamGrid = Option<std::sync::Arc<[casa_imaging_deconvolution::RestoringBeam]>>;
use crate::restart::ExistingProducts;
use crate::{AwCatalogDeployment, Awp2Deployment, NativeMinorCycleOutcome, PlaneRows};
pub(crate) use continuation::Forms;

/// What one native imaging run needs besides the compiled problem.
pub(crate) struct ImagingInputs<'a> {
    pub(crate) problem: &'a CompiledProblem,
    pub(crate) mvc: Option<MvcCycleSpec<'a>>,
    pub(crate) psf_cutoff: f32,
    pub(crate) psf_beams: BeamGrid,
    pub(crate) outlier_psf_beams: Vec<BeamGrid>,
    pub(crate) mask_beams: BeamGrid,
    /// The observation's batches the passes read.
    pub(crate) source: &'a BatchRoute,
    pub(crate) separate_psf: Option<SeparatePsf>,
    pub(crate) masks: ImageDomainReconstructionMaskPlans,
    /// The main domain's start model, which the initial pass seeds the
    /// model from.
    pub(crate) start_model: Option<StartModel>,
    pub(crate) outlier_models: Vec<Option<StartModel>>,
    pub(crate) outlier_products: Vec<ExistingProducts>,
    /// The PSF, sums of weights and residual an earlier run left, which the
    /// run reads where it does not form them.
    pub(crate) existing: Option<ExistingProducts>,
    /// What the run forms of its normal state (`calcpsf`, `calcres`).
    pub(crate) forms: Forms,
    pub(crate) image_response: Option<MinorCycleImageResponse>,
    /// The analytic primary beam of a run without a response, which its
    /// minor cycles measure their statistics inside.
    pub(crate) primary_beam: Option<AnalyticPrimaryBeam<'a>>,
    pub(crate) visibility_write: Option<VisibilityWriteTarget<'a>>,
    /// What the products hold on one lane, and the source's charge, which
    /// the run releases before them ([`SetupDemand::products`]).
    pub(crate) products: (u64, u64),
    pub(crate) host: HostResources,
    pub(crate) policy: ResourcePolicy,
    /// Where the run's worker teams go once its setup forms them
    /// ([`setup::fit_workers`]): the passes stream on one, the minor cycles
    /// and the products compute on the other.
    pub(crate) teams: &'a OnceCell<WorkerTeams>,
    pub(crate) cancel: Cancel,
    /// Where the paged cube state of a channel-local run lives.
    pub(crate) spill_directory: &'a Path,
    /// The AW catalog of an A-projection run.
    pub(crate) aw_catalog: Option<AwCatalogDeployment>,
    pub(crate) awp2: Option<Awp2Deployment>,
    pub(crate) backend: BackendChoice,
    /// The requested grid precision; `None` is `f64` on the CPU, `f32` on Metal.
    pub(crate) grid_precision: Option<GridPrecision>,
    pub(crate) ft_padding: Option<casa_imaging_operator::PaddingFactor>,
    pub(crate) diagnostics: Diagnostics,
}

impl ImagingInputs<'_> {
    fn kernel_deployments(&self) -> (Option<(&AwCatalogDeployment, f64)>, Option<&Awp2Deployment>) {
        // Availability restricts AW to a single MeasurementSet.
        let aw = self.aw_catalog.as_ref().map(|catalog| {
            (
                catalog,
                self.source.stores[0].plan.gridding_frequency_scale(),
            )
        });
        (aw, self.awp2.as_ref())
    }
}

/// The independently compiled Taylor view used by an MVC cleaning cycle.
#[derive(Clone, Copy)]
pub(crate) struct MvcCycleSpec<'a> {
    pub(crate) taylor_problem: &'a CompiledProblem,
    pub(crate) start: Option<&'a crate::compile::MvcStart>,
    pub(crate) expansion_reference_hz: f64,
    pub(crate) controls: casa_imaging_products::ContinuumProductControls,
    pub(crate) centres: Option<&'a casa_imaging_products::PrimaryBeamCentres>,
}

/// The final reconciliation and the record of the cycles that led to it.
pub(crate) struct ImagingOutcome {
    pub(crate) scientific: MajorCycleCompletion,
    pub(crate) mvc_taylor: Option<Admitted<crate::mvc::TaylorCompletion>>,
    pub(crate) masks: Option<ReconstructionMaskSet>,
    pub(crate) minor_cycles: Vec<NativeMinorCycleOutcome>,
    pub(crate) plane_rows: PlaneRows,
    pub(crate) final_residual_statistics: Option<ResidualStatistics>,
    pub(crate) stop: Option<CleanStop>,
    pub(crate) major_cycle_count: usize,
    pub(crate) total_minor_iterations: usize,
    pub(crate) total_actual_minor_iterations: usize,
    /// Last MEM entropy multiplier, if any step ran.
    pub(crate) mem_alpha: Option<f32>,
    pub(crate) visibility_products: Option<VisibilityProductCompletion>,
    pub(crate) planes_per_wave: Option<u32>,
    /// Each faceted domain's facets' own sums of weights, which its
    /// `.sumwt` publishes.
    pub(crate) facet_sum_weights: FacetSumWeights,
    /// The charge of the memory `scientific` holds resident, released with
    /// it.
    pub(crate) retained: Reservation,
}

/// Fixed parts of one run shared by every pass.
struct Run<'a> {
    problem: &'a CompiledProblem,
    /// One operator per chart, the pass domains.
    domains: Vec<DomainOperator>,
    /// Each pass domain's image domain and facet.
    charts: Vec<Chart>,
    /// The image domains' images from their charts.
    stitch: ChartStitch,
    source: Box<dyn BoundedSource + 'a>,
    separate_psf: Option<SeparatePsf>,
    weighting: WeightingGeneration,
    /// Per-(row, native channel) stored cube weights when `mosweight` cube
    /// weighting is active (#1085).
    cube_weights: Option<CubeWeightStore>,
    /// The charge of the weighting's density grid or stored cube weights, held
    /// with it.
    _weights: Reservation,
    teams: &'a WorkerTeams,
    cancel: Cancel,
    host: HostResources,
    policy: ResourcePolicy,
    cube: Option<CubeState>,
    /// The run's model lifecycle: its generations are paged with the cube
    /// state, or resident.
    lifecycle: ModelLifecycle,
    /// The start model the initial generation is seeded from; with one,
    /// the initial pass grids the residual of its prediction.
    start_model: Option<StartModel>,
    outlier_models: Vec<Option<StartModel>>,
    outlier_products: Vec<ExistingProducts>,
    /// The flat-noise response the start model is made physical with,
    /// after an initial pass without it has formed the weights
    /// ([`seeding`]); `None` when it is physical already.
    reseed: Option<MinorCycleImageResponse>,
    /// What the run reads in place of forming it ([`continuation`]).
    existing: Option<ExistingProducts>,
    forms: Forms,
    native_spacing_hz: f64,
    backend: BackendChoice,
    /// Whether each Metal backend logs its timing.
    metal_stage_timing: bool,
    visibility_write: Option<VisibilityWriteTarget<'a>>,
    /// What the visibility write holds, admitted with the pass that writes;
    /// zero when nothing is written.
    visibility_write_bytes: u64,
    /// Planes per wave of the most finely waved pass so far.
    planes_per_wave: Option<u32>,
    /// Each image plane's start-model flux, in `.model`'s units.
    start_model_flux: Vec<([usize; 3], f64)>,
    /// Whether the initial pass also grids the sensitivity image
    /// (`Mode::Weight`): a kernel set with weight taps on any domain.
    weight_image: bool,
    /// The charge of the memory the latest completion holds resident (its
    /// normal state and model), held while it lives.
    retained: Reservation,
    /// The imaging weights the run keeps for its samples across passes,
    /// with their charge, once a pass has admitted them ([`Run::keep_weights`]).
    kept_weights: Option<(WeightCache, Reservation)>,
    /// The first pass's gridding work by anchor row of each region-split
    /// domain, and its work in each mode when a row-work pass measured it,
    /// with their charge: passes cut their strips to equal shares of it
    /// (#736), a pass that grids the weight image with its work on the
    /// centre row ([`casa_imaging_runtime::pass::ModeWork::weighed`]).
    row_work: Option<(MeasuredRowWork, Reservation)>,
}

/// What a pass's admission planned ([`Run::admit_pass`]): the waves it
/// holds, the placements a row chunk takes (#736) and the sets of chunks its
/// owners pipeline over (#449).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PassPlan {
    residency: Residency,
    chunk_placements: usize,
    chunk_sets: usize,
}

/// One reconciled major cycle.
struct Major {
    completion: MajorCycleCompletion,
    visibility: Option<VisibilityProductCompletion>,
}

impl ImagingOutcome {
    /// The outcome of a run that has formed its first normal state `major`:
    /// its initial major cycle, unless the run read its residual rather
    /// than form it (`calcres=False`), which CASA does not count.
    fn initial(major: Major, run: &Run<'_>) -> Self {
        Self {
            scientific: major.completion,
            mvc_taylor: None,
            masks: None,
            minor_cycles: Vec::new(),
            plane_rows: PlaneRows {
                start_model_flux: run.start_model_flux.clone(),
                cycles: Vec::new(),
            },
            final_residual_statistics: None,
            stop: None,
            major_cycle_count: usize::from(run.forms.residual),
            total_minor_iterations: 0,
            total_actual_minor_iterations: 0,
            mem_alpha: None,
            visibility_products: major.visibility,
            planes_per_wave: run.planes_per_wave,
            facet_sum_weights: run.stitch.facet_sum_weights(),
            retained: Reservation::none(),
        }
    }
}

/// Run every major and minor cycle of `inputs.problem`.
///
/// The loop is tclean's: after each major cycle the controller decides from
/// the fresh residual whether cleaning is complete (`cleanComplete`);
/// otherwise a minor cycle runs under its controls and a major cycle
/// refreshes the residual. A minor cycle that cleans nothing ends the run
/// without another major cycle. Each cycle, and each minor cycle's
/// preparation (its masks and residual statistics), is a phase of
/// `summary`, so every step that can fail is inside one; `summary` also
/// takes the resolved precision, the minor-cycle totals as each cycle
/// completes and the stop reason. A cancelled run stops at the next block
/// boundary of a pass or before the next phase.
pub(crate) fn run(
    mut inputs: ImagingInputs<'_>,
    summary: &mut RunSummary,
) -> Result<ImagingOutcome, ImagingError> {
    let problem = inputs.problem;
    let mvc = inputs.mvc;
    let reconstruction = mvc.map_or(problem, |view| view.taylor_problem);
    let controls = reconstruction.reconstruction().controls();
    let cleaning = controls.max_minor_iterations() > 0;
    // MVC's cube-to-Taylor reduction has already applied the beam response.
    let minor_response = if mvc.is_some() {
        None
    } else {
        inputs.image_response
    };
    let setup = minor_setup(
        reconstruction,
        (minor_response, inputs.primary_beam),
        &inputs.masks,
        inputs.psf_cutoff,
        match mvc
            .and_then(|view| view.start)
            .and_then(|start| start.saved_psf.as_ref())
        {
            Some(saved) => saved.taylor.psf_pixel_beams(),
            None => inputs.psf_beams.clone(),
        },
        (
            inputs.mask_beams.clone(),
            std::mem::take(&mut inputs.outlier_psf_beams),
        ),
    );
    let mask_plans = inputs.masks.clone();
    let cancel = inputs.cancel.clone();
    let diagnostics = inputs.diagnostics;
    // What a minor cycle holds on a team of so many workers, from the
    // layout the first pass forms, before any image exists (#737): the masks
    // it keeps and the larger of its two halves.
    let layout = MinorLayout::planned(reconstruction);
    let iterations = Controller::new(&controls).cycle_iterations();
    let minor = |workers: usize| {
        if cleaning {
            let cached = layout.solver_cache_bytes(&setup, workers);
            let cycle_one = prepare_bytes_for(&layout, &mask_plans, &setup, true, workers).max(
                run_bytes_for(&layout, &mask_plans, &setup, iterations, 0, workers),
            );
            let later_cycle =
                cached.saturating_add(
                    prepare_bytes_for(&layout, &mask_plans, &setup, false, workers).max(
                        run_bytes_for(&layout, &mask_plans, &setup, iterations, cached, workers),
                    ),
                );
            MinorDemand {
                cycle: 2 * layout.mask_bytes(&mask_plans)
                    + layout.psf_cache_bytes()
                    + cycle_one.max(later_cycle),
                cached,
            }
        } else {
            MinorDemand::default()
        }
    };
    let refresh = refresh_demand(&inputs, cleaning.then_some((&layout, &setup, iterations)));
    // Operators, the workers, the source, the imaging weights and the paged
    // cube state. The choice of workers is recorded as it is made, so a
    // setup that then fails still reports it.
    let mut chosen = None;
    let opened = run_phase("setup", &cancel, diagnostics, summary, || {
        Run::open(inputs, (&minor, refresh), &mut chosen, false)
    });
    if let Some(workers) = chosen {
        summary.workers = workers.cores.workers;
        summary.workers_policy = workers.policy.workers;
        summary.workers_reason = workers.reason;
    }
    let mut run = opened?;
    summary.precision = run
        .domains
        .first()
        .map(|domain| domain.operator.precision());
    let major = run_phase(
        run.forms.initial_phase(),
        &cancel,
        diagnostics,
        summary,
        || {
            run.initial(
                !cleaning,
                mvc.and_then(|view| view.start)
                    .is_some_and(|start| start.projection_beams.is_some()),
            )
            .map_err(|error| run.explain_empty_taylor_pass(error))
        },
    )?;
    let mut outcome = ImagingOutcome::initial(major, &run);
    if !cleaning {
        if run.visibility_write.is_some() && outcome.visibility_products.is_none() {
            outcome = run_phase("model prediction", &cancel, diagnostics, summary, || {
                predict_final_model(&mut run, outcome)
            })?;
        }
        outcome.retained = std::mem::replace(&mut run.retained, Reservation::none());
        return Ok(outcome);
    }
    let mvc = if let Some(spec) = mvc {
        let (state, taylor) = clean::MvcState::begin(spec, outcome.scientific, &mut run)?;
        outcome.scientific = taylor;
        outcome.plane_rows.start_model_flux = std::mem::take(&mut run.start_model_flux);
        Some(state)
    } else {
        None
    };
    clean::run(
        clean::CleanInputs {
            run,
            outcome,
            mvc,
            controls,
            setup,
            mask_plans,
            cancel,
            diagnostics,
        },
        summary,
    )
}

/// What a refresh pass holds beside its wave (#763 review), or `None` for a
/// run that refreshes nothing. A cleaning run, with its minor cycle's
/// `layout`, `setup` and cycle `iterations`: every cycle before the pass
/// keeps its record, and the minor cycle's solve also holds its terms
/// (#778 review). Without cleaning,
/// a run that reseeds refreshes its initial pass ([`seeding`]), and so does
/// one that reads its PSF and forms its residual, or reads its residual and
/// writes the model ([`continuation`]).
fn refresh_demand(
    inputs: &ImagingInputs<'_>,
    cleaning: Option<(&MinorLayout, &MinorCycleSetup, usize)>,
) -> Option<RefreshDemand> {
    if let Some((layout, setup, iterations)) = cleaning {
        let controls = inputs
            .mvc
            .map_or(inputs.problem, |view| view.taylor_problem)
            .reconstruction()
            .controls();
        let dynamic = inputs.masks.automatic();
        // A refresh spends at least one iteration. A cycle that spends
        // none ends the run, so it can occur only before the last planned
        // iteration has been spent. This bounds metadata for a static mask
        // even without a limit on the number of major cycles.
        let maximum = controls.max_minor_iterations();
        let cycles = controls
            .maximum_major_cycles()
            .unwrap_or(if dynamic { 1 } else { maximum })
            .min(maximum)
            .max(1) as u64;
        let supports = if dynamic { cycles } else { 1 };
        let support = layout.record_support_bytes();
        let records = layout
            .run_record_detail_bytes(setup, iterations, maximum, cycles)
            .saturating_add(support.saturating_mul(supports));
        return Some(RefreshDemand {
            masks: 2 * layout.mask_bytes(&inputs.masks) + layout.psf_cache_bytes(),
            results: layout.result_bytes(setup, &inputs.masks, iterations),
            records,
        });
    }
    (seeding::reseed_response(inputs.start_model.as_ref(), inputs.image_response).is_some()
        || inputs
            .forms
            .refreshes_without_cleaning(inputs.visibility_write.is_some()))
    .then_some(RefreshDemand {
        masks: 0,
        results: 0,
        records: 0,
    })
}

/// Predict the final model once more to write the model column: the pass
/// that ended the run was not known to be the last when it ran, or the run
/// formed no residual with its model (CASA's `predictModel` after
/// `calcres=False` with no iterations). That run's residual stands as the
/// earlier run left it: it is read again over the one the prediction's pass
/// formed.
fn predict_final_model(
    run: &mut Run<'_>,
    mut outcome: ImagingOutcome,
) -> Result<ImagingOutcome, ImagingError> {
    if run
        .visibility_write
        .as_ref()
        .is_some_and(VisibilityWriteTarget::predicts_final_model)
    {
        let plan = prediction::admit_model(run)?;
        let corrected = if run
            .visibility_write
            .as_ref()
            .is_some_and(VisibilityWriteTarget::writes_corrected)
        {
            prediction::write_corrected(run)?
        } else {
            0
        };
        let model = prediction::write_model(run, outcome.scientific.final_model(), plan)?;
        outcome.visibility_products = Some(VisibilityProductCompletion::new(corrected + model));
        return Ok(outcome);
    }
    let mut major = run.refresh(
        outcome.scientific,
        (Vec::new(), Vec::new(), Reservation::none()),
        true,
        outcome.major_cycle_count == 0,
    )?;
    if outcome.major_cycle_count == 0 {
        let visibility = major.visibility.take();
        major = run.reread_residual(major.completion)?;
        major.visibility = visibility;
    } else {
        outcome.major_cycle_count += 1;
    }
    outcome.scientific = major.completion;
    outcome.visibility_products = major.visibility;
    Ok(outcome)
}

/// The minor cycle's view of the run: its `response` or analytic
/// `primary_beam`, and whether its residual carries the beam's support as
/// a pixel mask, as its published residual does
/// ([`UncorrectedImageMaskPolicy::PrimaryBeam`]).
fn minor_setup<'a>(
    problem: &CompiledProblem,
    (response, primary_beam): (
        Option<MinorCycleImageResponse>,
        Option<AnalyticPrimaryBeam<'a>>,
    ),
    masks: &ImageDomainReconstructionMaskPlans,
    psf_cutoff: f32,
    psf_beams: BeamGrid,
    (mask_beams, outlier_psf_beams): (
        BeamGrid,
        Vec<Option<std::sync::Arc<[casa_imaging_deconvolution::RestoringBeam]>>>,
    ),
) -> MinorCycleSetup<'a> {
    let controls = problem.reconstruction().controls();
    MinorCycleSetup {
        psf_cutoff,
        psf_beams,
        mask_beams,
        outlier_psf_beams,
        algorithm: problem.reconstruction().algorithm().clone(),
        accounting: controls.hogbom_iteration_accounting(),
        response,
        saved_weighted_residual: false,
        nsigma: controls.noise_sigma().unwrap_or(0.0),
        noise: controls.noise_estimate(),
        automask: masks.automatic(),
        primary_beam,
        residual_pixel_mask: problem.products().validity().uncorrected_mask()
            == UncorrectedImageMaskPolicy::PrimaryBeam,
        pbmask: controls.primary_beam_mask(),
        retain_end_residual: false,
        saved_primary_beam: None,
    }
}

impl ImagingInputs<'_> {
    fn seeding_bytes(&self, reseeds: bool) -> Option<u64> {
        seeding::model_bytes(self.start_model.as_ref(), &self.outlier_models, reseeds)
    }

    fn has_model_seed(&self) -> bool {
        self.start_model.is_some() || self.outlier_models.iter().any(Option::is_some)
    }
}

impl<'a> Run<'a> {
    /// The operators, worker teams, source and imaging weights of a run.
    /// The teams take the most workers, up to the policy's, whose charges
    /// fit beside the operators and the source ([`setup::fit_workers`],
    /// #737); a paged kernel set is admitted for the count chosen, and each
    /// later phase is admitted as it starts. `minor` is what a minor cycle
    /// holds on a team of so many workers and `refresh` what a refresh pass
    /// holds beside its wave. `chosen` receives the choice as it is made.
    fn open(
        inputs: ImagingInputs<'a>,
        (minor, refresh): (&dyn Fn(usize) -> MinorDemand, Option<RefreshDemand>),
        chosen: &mut Option<WorkerChoice>,
        psf_only: bool,
    ) -> Result<Self, ImagingError> {
        let problem = inputs.problem;
        let backend = inputs.backend;
        let route = inputs.source;
        let keys = route.keys();
        let (host, policy) = (inputs.host, inputs.policy);
        // The passes' workers hold the kernels: at most the policy's.
        let ceiling = policy.cores(&host);
        let admission = KernelAdmission {
            host: &host,
            policy: &policy,
            workers: ceiling.streaming_workers,
        };
        // One operator per chart: each image domain, or each facet of a
        // faceted one.
        let charts = charts(problem);
        let weight_domain = setup::weighting_domain_index(problem);
        let weight_chart = charts
            .iter()
            .position(|chart| chart.domain == weight_domain)
            .unwrap_or(0);
        let domain_scales = domain_scales(problem, route)?;
        let mut domains = open_domains(&inputs, &charts, &domain_scales, &keys, admission)?;
        let weight_image = !psf_only && domains.iter().any(|domain| domain.weight_image);
        if inputs.visibility_write.is_some() && problem.geometry().domains().len() > 1 {
            return Err(ImagingError::Unsupported {
                reason: "visibilities are written back for one image domain",
            });
        }
        let channel_local = matches!(domains[0].operator.basis(), Basis::ChannelLocal { .. });
        let planes = domains[0].operator.basis().planes();
        let pointing_ramp = domains
            .iter()
            .any(|domain| domain.operator.cf().pointing_ramp());
        let mut source: Box<dyn BoundedSource + 'a> = Box::new(ObservationSource::new(
            problem,
            route,
            planes,
            plane_bounds_for(problem, &domain_scales),
            pointing_ramp,
        ));
        let stitch = ChartStitch::new(problem, charts.clone());
        let facet_weights = stitch.reserve_weights(&host, &policy)?;
        let visibility_write_bytes = inputs
            .visibility_write
            .as_ref()
            .map(VisibilityWriteTarget::retained_bytes)
            .transpose()
            .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?
            .unwrap_or(0);
        let initial = ModeSet {
            data: !psf_only,
            psf: true,
            weight: weight_image,
        };
        let reseed = seeding::reseed_response(inputs.start_model.as_ref(), inputs.image_response);
        let demand = SetupDemand {
            problem,
            domains: &domains,
            weight_chart,
            stitch: &stitch,
            block: source.maximum_block(),
            partition_count: source.partition_count(),
            native_spacing_hz: native_spacing_hz(problem),
            backend,
            modes: initial,
            // A cube's model is paged with its state.
            model_bytes: if channel_local {
                0
            } else {
                ModelLifecycle::new(problem, ModelStoragePlan::resident(usize::MAX)?)
                    .resident_bytes()
            },
            start_model: inputs.seeding_bytes(reseed.is_some()),
            reseeds: reseed.is_some(),
            write: inputs.visibility_write.as_ref().map(|_| {
                let seeded = (inputs.has_model_seed(), reseed.is_some());
                let (modes, with_model) = write_pass(problem, inputs.forms, initial, seeded);
                (modes, with_model, visibility_write_bytes)
            }),
            spill_directory: inputs.spill_directory,
            weight_image,
            minor,
            refresh,
            kept_weights: kept_weight_bytes(
                problem,
                &domains,
                source.maximum_block().channels(),
                free_memory(&host, &policy),
            )
            .map_or(0, |(_, bytes)| bytes),
            products: inputs.products.0,
            source: inputs.products.1,
            free: free_memory(&host, &policy),
        };
        let cancel = inputs.cancel;
        let choice = setup::fit_workers(ceiling, demand.free, |cores| demand.bytes(cores))?;
        *chosen = Some(choice.clone());
        // The products run after the passes: a run whose products do not
        // fit even on one lane is refused now, not after its passes.
        drop(admit(
            &host,
            &policy,
            &Demand {
                phase: "products",
                memory: demand.products_bytes(choice.cores)?,
            },
        )?);
        if let Some(reason) = &choice.reason {
            tracing::warn!(
                "imaging on {} workers, not the resource policy's {}: {reason}",
                choice.cores.workers,
                choice.policy.workers
            );
        }
        tracing::info!(
            "workers: {} computing, {} streaming beside the source's producer",
            choice.cores.workers,
            choice.cores.streaming_workers
        );
        let formed = WorkerTeams::new(choice.cores).map_err(ImagingError::Pass)?;
        let teams = inputs.teams.get_or_init(move || formed);
        // An automatic AW cell cache takes what the chosen workers leave
        // free (#449). They include a cube's cache at its quarter, so what
        // the cells take comes back to the cube's sizing below (#719).
        let kernels: u64 = domains
            .iter()
            .map(|d| d.pending_kernel_bytes(choice.cores.streaming_workers))
            .sum();
        let plan_free = demand.free.saturating_sub(kernels);
        let unraised = demand.free.saturating_sub(demand.bytes(choice.cores)?);
        let mut spare = unraised;
        for domain in &mut domains {
            domain.admit_kernels(admission, choice.cores.streaming_workers, &mut spare)?;
        }
        let raised = unraised.saturating_sub(spare);
        let streaming = teams.streaming();
        let started = Instant::now();
        let (weighting, cube_weights, weights) = setup::weighting(
            problem,
            &domains[weight_chart],
            source.as_mut(),
            streaming,
            &cancel,
            (&host, &policy, inputs.spill_directory, plan_free),
        )?;
        tracing::info!(
            "imaging weights: {} workers, {:.2} s",
            streaming.workers(),
            started.elapsed().as_secs_f64()
        );
        // The minor cycles, the widest team, access the cube state's planes.
        let cube = channel_local
            .then(|| {
                setup::cube_state(
                    problem,
                    inputs.spill_directory,
                    (teams.compute().workers(), weight_image),
                    raised,
                    &host,
                    &policy,
                )
            })
            .transpose()?;
        let lifecycle = ModelLifecycle::new(
            problem,
            match &cube {
                Some(cube) => cube.model_storage()?,
                None => ModelStoragePlan::resident(usize::MAX)?,
            },
        );
        let run = Self {
            problem,
            domains,
            stitch,
            charts,
            source,
            separate_psf: inputs.separate_psf,
            weighting,
            cube_weights,
            _weights: weights,
            teams,
            cancel,
            host,
            policy,
            cube,
            lifecycle,
            start_model: inputs.start_model,
            outlier_models: inputs.outlier_models,
            outlier_products: inputs.outlier_products,
            reseed,
            existing: inputs.existing,
            forms: inputs.forms,
            native_spacing_hz: native_spacing_hz(problem),
            backend,
            metal_stage_timing: inputs.diagnostics.metal_stage_timing,
            visibility_write: inputs.visibility_write,
            visibility_write_bytes,
            planes_per_wave: None,
            start_model_flux: Vec::new(),
            weight_image,
            retained: facet_weights,
            kept_weights: None,
            row_work: None,
        };
        run.refuse_a_waved_write()?;
        Ok(run)
    }

    /// The pass that writes visibilities must hold every plane: a run whose
    /// write would take waves is refused as it opens, rather than after the
    /// cycles that precede it.
    fn refuse_a_waved_write(&self) -> Result<(), ImagingError> {
        if self.visibility_write.is_none() {
            return Ok(());
        }
        let (modes, with_model) = write_pass(
            self.problem,
            self.forms,
            self.initial_modes(),
            (self.has_model_seed(), self.reseed.is_some()),
        );
        // Without a minor cycle the first major cycle writes, and seeds
        // beside it.
        let seeding = if writes_initially(self.problem, self.forms) {
            self.seeding_bytes()
        } else {
            0
        };
        let plan = self.admit_pass(
            modes,
            with_model,
            self.visibility_write_bytes + seeding,
            true,
        )?;
        if plan.value.residency != Residency::All {
            return Err(ImagingError::Pass(PassError::VisibilityWriteWaves));
        }
        Ok(())
    }

    /// The major cycle after a minor cycle: the residual of the model updated
    /// by `terms`.
    fn refresh(
        &mut self,
        completion: MajorCycleCompletion,
        (terms, dense, results): (
            Vec<ModelDeltaTerm>,
            Vec<casa_imaging_deconvolution::DenseModelPlane>,
            Reservation,
        ),
        last: bool,
        first_residual_pass: bool,
    ) -> Result<Major, ImagingError> {
        // The retained charge still covers the normal state and model the
        // pass refreshes; the pass adds its scratch and the new residual,
        // and the minor cycle's charge covers its terms until the model
        // holds them.
        let (normal_state, mut model) = completion.into_parts();
        let saved_seed = self.reseed.filter(|_| {
            first_residual_pass
                && !self.forms.residual
                && self
                    .existing
                    .as_ref()
                    .is_some_and(ExistingProducts::residual_in_image_units)
        });
        let seeding = saved_seed.map_or(0, |_| self.seeding_bytes());
        let Admitted {
            value: plan,
            reservation: mut pass,
        } = self.admit_pass(
            ModeSet::DATA,
            true,
            self.write_bytes(last) + seeding,
            self.writes(last),
        )?;
        if let Some(response) = saved_seed {
            let _seeding = pass.split(seeding);
            let start = self
                .start_model
                .clone()
                .expect("a restart model to convert");
            drop(model);
            model = self.physical_generation(&start, &normal_state, response)?;
        }
        let model = self.lifecycle.prepare_final_updates(model, terms, dense)?;
        let cycle = MajorCycle::refresh(
            self.problem,
            normal_state,
            model,
            self.normal_storage(plan.residency)?,
        )?;
        let major = self.reconcile(cycle, ModeSet::DATA, true, last, plan)?;
        pass.join(results);
        self.retain(&major, pass)?;
        Ok(major)
    }

    /// What the pass holds for the visibility write: the write's bytes on
    /// the last pass, which writes.
    fn write_bytes(&self, last: bool) -> u64 {
        if self.writes(last) {
            self.visibility_write_bytes
        } else {
            0
        }
    }

    /// The separate parent prediction and corrected-data traversals run
    /// after the final tuned major cycle.
    fn writes(&self, last: bool) -> bool {
        last && self
            .visibility_write
            .as_ref()
            .is_some_and(|target| !target.predicts_final_model())
    }

    /// Admit `memory` bytes for `phase` under the run's policy.
    fn admit(&self, phase: &'static str, memory: u64) -> Result<Reservation, ImagingError> {
        Ok(admit(&self.host, &self.policy, &Demand { phase, memory })?)
    }

    /// Hand the pass's charge on to what `major` holds resident: join it to
    /// the retained charge and keep only the completion's resident bytes.
    fn retain(&mut self, major: &Major, pass: Reservation) -> Result<(), ImagingError> {
        let resident = major.completion.resident_bytes()? + self.stitch.weight_bytes();
        self.retained.join(pass);
        debug_assert!(
            resident <= self.retained.memory(),
            "the pass admitted what it hands on: {resident} bytes resident, {} charged",
            self.retained.memory()
        );
        if resident > self.retained.memory() {
            // The pass's plan undercounted what it hands on: admitted after
            // the fact, so said.
            tracing::warn!(
                resident,
                charged = self.retained.memory(),
                "a pass handed on more than it admitted"
            );
            self.retained.join(admit(
                &self.host,
                &self.policy,
                &Demand {
                    phase: "retained normal state",
                    memory: resident - self.retained.memory(),
                },
            )?);
        }
        self.retained.retain(resident);
        Ok(())
    }

    /// Run `cycle`'s pass of `modes` and finish it. The initial pass grids
    /// the data and PSF, predicting the cycle's model when `with_model` (a
    /// start model's), or the PSF alone ([`continuation`]); every refresh
    /// grids the residual of the cycle's model.
    fn reconcile(
        &mut self,
        mut cycle: MajorCycle,
        modes: ModeSet,
        with_model: bool,
        last: bool,
        plan: PassPlan,
    ) -> Result<Major, ImagingError> {
        let residency = plan.residency;
        let initial = modes.psf;
        let transform = self.problem.visibility_transform();
        let writing = self.writes(last);
        let mut writer = self
            .visibility_write
            .as_ref()
            .filter(|_| writing)
            .map(|target| target.begin(transform))
            .transpose()
            .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?;
        if let Residency::Waves { planes_per_wave } = residency {
            self.planes_per_wave = Some(
                self.planes_per_wave
                    .map_or(planes_per_wave, |planes| planes.min(planes_per_wave)),
            );
        }
        let started = Instant::now();
        let (model, state) = cycle.parts();
        let summary = self.pass(
            modes,
            with_model.then_some(model),
            plan,
            state,
            initial,
            writer.as_mut(),
        )?;
        let pass_seconds = started.elapsed().as_secs_f64();
        let visibility = writer
            .map(VisibilityWriter::complete)
            .transpose()
            .map_err(|error| ImagingError::Pass(PassError::VisibilityWrite(error)))?
            .map(VisibilityProductCompletion::new);
        let completion = cycle.finish(summary.samples, summary.blocks)?;
        tracing::info!(
            "imaging major cycle: {} samples, pass {pass_seconds:.2} s, total {:.2} s",
            summary.samples,
            started.elapsed().as_secs_f64(),
        );
        self.keep_row_work(MeasuredRowWork {
            rows: summary.row_work,
            modes: Vec::new(),
        });
        Ok(Major {
            completion,
            visibility,
        })
    }

    /// Normal storage whose paged window holds the planes of one wave of
    /// `residency`.
    fn normal_storage(&self, residency: Residency) -> Result<NormalStoragePlan, ImagingError> {
        let planes = self.domains[0].operator.basis().planes() as usize;
        Ok(match &self.cube {
            Some(cube) => cube.normal_storage(match residency {
                Residency::All => planes,
                Residency::Waves { planes_per_wave } => planes_per_wave as usize,
            })?,
            None => NormalStoragePlan::resident(planes)?,
        })
    }

    /// The modes of the initial pass ([`initial_modes`]).
    const fn initial_modes(&self) -> ModeSet {
        initial_modes(self.weight_image)
    }

    /// The waves of a pass accumulating `modes`, with a model when
    /// `with_model`, that fit the free memory beside `besides` bytes the
    /// pass also allocates (an initial model) and the faceted domains'
    /// stitched images ([`ChartStitch::pass_bytes_per_channel`]), and the reservation of
    /// all three: planned once per major cycle for the pass and its normal
    /// storage. A pass that `writes` visibilities keeps one set of chunks,
    /// since it does not pipeline its owners.
    fn admit_pass(
        &self,
        modes: ModeSet,
        with_model: bool,
        besides: u64,
        writes: bool,
    ) -> Result<Admitted<PassPlan>, ImagingError> {
        let (image_reader, stitched_bytes_per_channel) = self.pass_image_bytes(modes);
        let workers = self.teams.streaming().workers();
        let cube_wave = self.cube_weights.as_ref().map_or(0, |store| {
            store.wave_bytes(self.source.maximum_block(), workers)
        });
        let besides = besides + image_reader + cube_wave;
        let domains = pass_domains(&self.domains, workers, self.row_work(modes));
        let mut demand = WaveDemand {
            domains: &domains,
            modes,
            with_model,
            native_spacing_hz: self.native_spacing_hz,
            workers,
            backend: self.backend,
            block: self.source.maximum_block(),
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            stitched_bytes_per_channel,
        };
        let free = free_memory(&self.host, &self.policy).saturating_sub(besides);
        let residency = Residency::plan(&demand, free);
        let planes = match residency {
            Residency::All => demand.planes(),
            Residency::Waves { planes_per_wave } => planes_per_wave,
        };
        // Region owners pipeline over a second set of chunks, and share
        // larger slices more evenly; take what fits beside the waves just
        // planned (#736, #449).
        (demand.chunk_placements, demand.chunk_sets) = demand.plan_chunks(planes, free, writes);
        let reservation = admit(
            &self.host,
            &self.policy,
            &Demand {
                phase: "major-cycle pass",
                memory: demand.bytes(planes) + besides,
            },
        )?;
        Ok(Admitted {
            value: PassPlan {
                residency,
                chunk_placements: demand.chunk_placements,
                chunk_sets: demand.chunk_sets,
            },
            reservation,
        })
    }

    /// Keep the imaging weights of every sample across passes (#659) when a
    /// single-wave pass places one image domain's rows a channel at a time
    /// and the slots, four bytes per selected (row, channel), take at most a
    /// sixteenth of the free memory; charged before they are allocated.
    /// Wider runs weigh every pass.
    fn keep_weights(&self, residency: Residency) -> Option<(WeightCache, Reservation)> {
        if residency != Residency::All || self.cube_weights.is_some() {
            return None;
        }
        let (samples, bytes) = kept_weight_bytes(
            self.problem,
            &self.domains,
            self.source.maximum_block().channels(),
            free_memory(&self.host, &self.policy),
        )?;
        let charge = self.admit("kept imaging weights", bytes).ok()?;
        Some((WeightCache::new(samples), charge))
    }

    /// Measure each region-split domain's gridding work by anchor row before
    /// the first pass, over a traversal of flags and weights only
    /// ([`run_row_work_pass`]), so that the first pass cuts balanced strips
    /// too (#736). A run without several region owners measures nothing,
    /// and the pass is charged while it runs.
    fn measure_row_work(&mut self) -> Result<(), ImagingError> {
        if self.row_work.is_some() {
            return Ok(());
        }
        let team = self.teams.streaming();
        let work = {
            let domains = pass_domains(&self.domains, team.workers(), None);
            if !needs_row_work(&domains) {
                return Ok(());
            }
            let _charge = self.admit(
                "region row-work pass",
                row_work_pass_bytes(&domains, team.workers(), self.weight_image),
            )?;
            let started = Instant::now();
            let initial_modes = self.initial_modes();
            let work = run_row_work_pass(
                &domains,
                &self.weighting,
                self.source.as_mut(),
                team,
                &self.cancel,
                initial_modes,
                self.backend,
            )?;
            tracing::info!(
                "imaging region row work: measured in {:.2} s",
                started.elapsed().as_secs_f64()
            );
            work
        };
        self.keep_row_work(work);
        Ok(())
    }

    /// The kept row work ([`Self::keep_row_work`]), for a pass of `modes`.
    fn row_work(&self, modes: ModeSet) -> Option<(&MeasuredRowWork, ModeSet)> {
        self.row_work.as_ref().map(|(work, _)| (work, modes))
    }

    /// Keep the first pass's gridding work by anchor row, and the work in
    /// each mode a row-work pass measured, for the passes' strips
    /// ([`Partition::regions_balanced`]), charged before it is kept. Every
    /// pass places the same samples, so one histogram serves the run.
    /// Without a region-split domain, or without room, the later passes
    /// keep strips of equal height.
    fn keep_row_work(&mut self, row_work: MeasuredRowWork) {
        if self.row_work.is_some() || row_work.rows.iter().all(Option::is_none) {
            return;
        }
        let bytes = row_work.bytes();
        match self.admit("region row work", bytes) {
            Ok(charge) => self.row_work = Some((row_work, charge)),
            Err(_) => tracing::info!(
                "imaging region row work: no room to keep {bytes} bytes; \
                 later passes keep strips of equal height"
            ),
        }
    }

    /// One pass over every image domain, appending its images to `state`.
    fn pass(
        &mut self,
        modes: ModeSet,
        model: Option<&ModelGeneration>,
        plan: PassPlan,
        mut state: PassAppender<'_>,
        initial: bool,
        mut writer: Option<&mut VisibilityWriter<'_>>,
    ) -> Result<PassSummary, ImagingError> {
        let PassPlan {
            residency,
            chunk_placements,
            chunk_sets,
        } = plan;
        if self.kept_weights.is_none() {
            self.kept_weights = self.keep_weights(residency);
        }
        let has_w_kernels = self
            .problem
            .science()
            .measurement_equation()
            .w_projection()
            .is_some()
            || self.problem.geometry().domains().iter().any(|domain| {
                matches!(
                    domain.gridder_override(),
                    casa_imaging_model::DomainGridderOverride::WProjection(_)
                )
            });
        if self.domains.len() > 1 && has_w_kernels {
            for domain in &self.domains {
                tracing::debug!(
                    target: "casa_imaging::w_kernel_in_pass",
                    reserved_bytes = domain.retained_kernel_bytes(),
                    "W-facet kernel retained during pass"
                );
            }
        }
        let team = self.teams.streaming();
        let domains = pass_domains(&self.domains, team.workers(), self.row_work(modes));
        let charts = &self.charts;
        let saved_by_domain = |domain| match domain {
            0 => self.existing.as_ref(),
            index => self.outlier_products.get(index - 1),
        };
        let refills_saved_sums = !self.forms.psf
            && self.forms.residual
            && !self.outlier_products.is_empty()
            && state.needs_scalar_weight();
        let prepare = |chart: usize, planes: PlaneRange| {
            let generation = model.expect("the closure is installed only with a model");
            let Chart { domain, window } = charts[chart];
            let operator = &self.domains[chart].operator;
            prepare_model(
                operator,
                generation,
                (domain, window),
                planes,
                model_uses_half_plane(operator, self.backend),
                Some(team),
            )
            .map_err(|error| PassError::Model(Box::new(error)))
        };
        let pass = MajorCyclePass {
            domains: &domains,
            weighting: &self.weighting,
            modes,
            refill_scalar_sum_weight: refills_saved_sums,
            model: model.map(|_| &prepare as &ModelPreparation<'_>),
            residency,
            native_spacing_hz: self.native_spacing_hz,
            backend: self.backend,
            metal_stage_timing: self.metal_stage_timing,
            weights: self.kept_weights.as_ref().map(|(cache, _)| cache),
            cube_weights: self.cube_weights.as_ref(),
            chunk_placements,
            chunk_sets,
        };
        let predictions = writer.as_deref().map(VisibilityWriter::needs_predictions);
        let mut write = |block: &_, predictions: &[_]| match writer.as_deref_mut() {
            Some(writer) => writer.write(block, predictions),
            None => Ok(()),
        };
        let mut sink = predictions.map(|predictions| VisibilitySink {
            predictions,
            write: &mut write,
        });
        let compute_team = self.teams.compute();
        Ok(run_major_cycle(
            &pass,
            self.source.as_mut(),
            team,
            &self.cancel,
            &mut |chart, images| {
                let basis = self.domains[chart].operator.basis();
                let gridded_sum = refills_saved_sums.then(|| images.data_sumwt(0, 0, 0));
                let images = self
                    .stitch
                    .accept(
                        chart,
                        pass_images(chart, &images, initial, basis, Some(compute_team)),
                    )
                    .map_err(|error| PassError::Images(error.into()))?;
                match images {
                    Some(mut images) => {
                        let separate = SeparatePsf::for_window(
                            &mut self.separate_psf,
                            initial,
                            &mut images,
                            self.problem.geometry().spectral().output_channels(),
                        )?;
                        // A pass of the PSF alone takes the residual it does
                        // not form ([`continuation`]).
                        if !modes.data {
                            let saved = saved_by_domain(images.domain);
                            continuation::set_residual(
                                saved,
                                &mut images,
                                basis.data_terms(),
                                !self.outlier_products.is_empty(),
                            )
                            .map_err(|error| PassError::Images(Box::new(error)))?;
                        }
                        let appended = compute_team
                            .install(|| match gridded_sum {
                                Some(sum) => state.append_with_scalar_weight(images, sum),
                                None => state.append(images),
                            })
                            .map_err(|error| PassError::Images(Box::new(error)));
                        drop(separate);
                        appended
                    }
                    None => Ok(()),
                }
            },
            sink.as_mut(),
        )?)
    }
}

/// The samples and bytes of the imaging weights a run keeps across its
/// passes ([`Run::keep_weights`]): one image domain placed a channel at a
/// time, `channels` per row, whose slots take at most a sixteenth of
/// `free`; `None` when the run weighs every pass instead.
fn kept_weight_bytes(
    problem: &CompiledProblem,
    domains: &[DomainOperator],
    channels: usize,
    free: u64,
) -> Option<(usize, u64)> {
    if setup::uses_per_field_cube_weights(problem)
        || domains.len() != 1
        || !domains[0].resampler.is_direct()
    {
        return None;
    }
    let rows = problem
        .observation()
        .sources()
        .iter()
        .map(|source| source.selection().samples())
        .sum::<u64>();
    let samples = usize::try_from(rows).ok()?.checked_mul(channels)?;
    let bytes = WeightCache::bytes(samples);
    (bytes <= free / 16).then_some((samples, bytes))
}

/// Every image domain's operator, resampler and partition: planes split
/// among `workers` for a channel-local basis, grid strips otherwise, cut to
/// equal shares of an earlier pass's gridding work by anchor row when the
/// run has it (`row_work`, per domain; #736), for a pass of the modes given
/// with it: one that grids the weight image adds that work to the centre
/// row's owner ([`casa_imaging_runtime::pass::ModeWork::weighed`]).
///
/// That weighed histogram is a transient of 8 bytes per grid row for each
/// region domain, dropped once the strips are cut. It goes uncharged, like
/// the prefix sums [`Partition::regions_balanced`] builds while cutting:
/// 32 KB at 4096².
pub(super) fn pass_domains<'d>(
    domains: &'d [DomainOperator],
    workers: usize,
    row_work: Option<(&MeasuredRowWork, ModeSet)>,
) -> Vec<PassDomain<'d>> {
    domains
        .iter()
        .enumerate()
        .map(|(index, domain)| PassDomain {
            operator: &domain.operator,
            resampler: &domain.resampler,
            partition: match domain.operator.basis() {
                Basis::ChannelLocal { .. } => Partition::Planes { owners: workers },
                Basis::Constant | Basis::Taylor { .. } => {
                    match row_work.and_then(|(work, modes)| {
                        let rows = work.rows.get(index)?.as_ref()?;
                        Some((
                            rows,
                            work.modes.get(index).and_then(|w| w.weighed(rows, modes)),
                        ))
                    }) {
                        Some((rows, weighed)) => Partition::regions_balanced(
                            &domain.operator,
                            workers,
                            weighed.as_deref().unwrap_or(rows),
                        ),
                        None => Partition::regions(&domain.operator, workers),
                    }
                }
            },
        })
        .collect()
}

fn domain_scales(problem: &CompiledProblem, route: &BatchRoute) -> Result<Vec<f64>, ImagingError> {
    problem
        .geometry()
        .domains()
        .iter()
        .map(|domain| {
            route.stores[0]
                .plan
                .domain_resampler_frequency_scale(problem.geometry().domain_spectral(domain))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ImagingError::Observation(Box::new(error)))
}

fn open_domains(
    inputs: &ImagingInputs<'_>,
    charts: &[Chart],
    domain_scales: &[f64],
    keys: &super::observation_source::StoreKeys,
    admission: KernelAdmission,
) -> Result<Vec<DomainOperator>, ImagingError> {
    let correlations = selected_correlations(inputs.problem)?;
    charts
        .iter()
        .map(|chart| {
            let domain = &inputs.problem.geometry().domains()[chart.domain];
            domain_operator(
                inputs.problem,
                domain,
                chart.extent(domain)?,
                domain_scales[chart.domain],
                &correlations,
                inputs.backend,
                inputs.grid_precision,
                inputs.ft_padding,
                inputs.kernel_deployments(),
                keys,
                admission,
            )
        })
        .collect()
}

/// The next cycle's mask plans: automask evolves from the masks just used,
/// and knows whether the cycle cleaned to the global threshold.
fn next_masks(
    plans: &ImageDomainReconstructionMaskPlans,
    outcome: &MinorCycleOutcome,
    cycle: usize,
    threshold_reached: bool,
) -> Result<ImageDomainReconstructionMaskPlans, ImagingError> {
    Ok(plans.next_cycle(
        &outcome.masks,
        &outcome.auto_masks,
        cycle,
        threshold_reached,
    )?)
}

/// The modes of the initial pass: data and PSF, plus the sensitivity image
/// when a kernel set has weight taps (mosaic, AW), `weight_image`.
const fn initial_modes(weight_image: bool) -> ModeSet {
    ModeSet {
        data: true,
        psf: true,
        weight: weight_image,
    }
}

/// The modes of the pass that writes visibilities, and whether it has a
/// model: the initial pass, of modes `initial`, without cleaning, with the
/// model when it was `seeded` from a start model; a residual refresh after
/// cleaning, after the initial pass of a run that `reseeds` ([`seeding`]),
/// or after a run's PSF or residual was read ([`continuation`]).
fn write_pass(
    problem: &CompiledProblem,
    forms: Forms,
    initial: ModeSet,
    (seeded, reseeds): (bool, bool),
) -> (ModeSet, bool) {
    if writes_initially(problem, forms) && !reseeds {
        (initial, seeded)
    } else {
        (ModeSet::DATA, true)
    }
}

/// Whether the first major cycle writes visibilities: a run without
/// cleaning that forms its PSF and residual in one pass, whose write is
/// beside a start model's seeding ([`write_pass`]).
fn writes_initially(problem: &CompiledProblem, forms: Forms) -> bool {
    problem.reconstruction().controls().max_minor_iterations() == 0 && forms.psf && forms.residual
}

/// The gridding-frame frequency envelope of a plane range of a channel-local
/// basis: from the low edge of its first channel to the high edge of its
/// last.
#[cfg(test)]
pub(crate) fn plane_bounds(problem: &CompiledProblem) -> Option<PlaneBounds> {
    let scales = vec![1.0; problem.geometry().domains().len()];
    plane_bounds_for(problem, &scales)
}

fn plane_bounds_for(problem: &CompiledProblem, domain_scales: &[f64]) -> Option<PlaneBounds> {
    if !matches!(
        problem.reconstruction().basis(),
        casa_imaging_model::ReconstructionBasis::ChannelLocal { .. }
    ) {
        return None;
    }
    let grids = problem
        .geometry()
        .domains()
        .iter()
        .enumerate()
        .map(|(index, domain)| {
            let [reference_pixel, reference_frequency_hz, increment_hz] =
                problem.geometry().domain_spectral(domain).linear_grid()?;
            let scale = domain_scales.get(index).copied().unwrap_or(1.0);
            Some((
                reference_pixel,
                reference_frequency_hz * scale,
                increment_hz * scale,
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Box::new(move |planes: PlaneRange| {
        let mut min_hz = f64::INFINITY;
        let mut max_hz = f64::NEG_INFINITY;
        for &(reference_pixel, reference_frequency_hz, increment_hz) in &grids {
            let centre = |channel: u32| {
                reference_frequency_hz + (f64::from(channel) - reference_pixel) * increment_hz
            };
            let half = increment_hz.abs() / 2.0;
            let [first, last] = [centre(planes.start), centre(planes.end - 1)];
            min_hz = min_hz.min(first.min(last) - half);
            max_hz = max_hz.max(first.max(last) + half);
        }
        [min_hz, max_hz]
    }))
}
