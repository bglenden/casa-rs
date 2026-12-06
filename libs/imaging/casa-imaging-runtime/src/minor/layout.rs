// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a minor cycle holds ([`prepare_bytes`], [`run_bytes`],
//! [`mask_bytes`]), from the layout of the image state it cleans
//! ([`MinorLayout`]): a completion's normal state, or the layout a run's
//! first pass will form, from which the run chooses its workers before any
//! image exists (#737).

use casa_imaging_deconvolution::{
    Clark, CycleControls, FinalNormalState, Hogbom, ImageDomainReconstructionMaskPlans,
    MajorCycleCompletion, Multiscale, NormalBasis, PlaneShape, PlaneStatistics, PlaneStop,
    PsfSummary, Solver, Taylor,
};
use casa_imaging_model::{
    CompiledProblem, HogbomIterationAccounting, ReconstructionAlgorithm, ReconstructionBasis,
};

use super::{
    Measured, MinorCycleSetup, PlaneKey, PsfCache, RetainedPlane, Slot, Solved, TRACE, is_taylor,
    plane_keys, plane_shape,
};

/// The layout of the image state a minor cycle cleans, as its charges read
/// it: how many planes it loads and the largest, its image domains'
/// shapes, the channel and polarization planes of each, its residual and
/// PSF term counts, and whether its planes are read from a paged
/// channel-local state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MinorLayout {
    planes: usize,
    shape: PlaneShape,
    domains: Vec<[usize; 2]>,
    /// Each domain's channel and polarization planes; a Taylor family is
    /// one channel.
    channels_and_polarizations: (usize, usize),
    terms: (u64, u64),
    paged: bool,
}

impl MinorLayout {
    /// The layout of `normal`.
    #[must_use]
    pub fn of(normal: &FinalNormalState) -> Self {
        let taylor = is_taylor(normal);
        let keys = plane_keys(normal, taylor);
        Self {
            planes: keys.len(),
            shape: keys
                .iter()
                .map(|key| plane_shape(normal, *key))
                .max_by_key(|shape| shape.len())
                .unwrap_or(PlaneShape::new(0, 0)),
            domains: (0..normal.domain_count())
                .filter_map(|domain| normal.domain_shape(domain))
                .collect(),
            channels_and_polarizations: (
                if taylor { 1 } else { normal.channel_count() },
                normal.polarization_count(),
            ),
            terms: if taylor {
                (
                    normal.coefficient_term_count() as u64,
                    normal.normal_moment_count() as u64,
                )
            } else {
                (1, 1)
            },
            paged: normal.basis() == NormalBasis::ChannelLocal,
        }
    }

    /// The layout the first major cycle of `problem` forms: a Taylor family
    /// of `T` residual terms and `2T − 1` normal moments per polarization on
    /// the first image domain, or a plane per polarization, image domain and
    /// output channel, paged when there is a plane per channel.
    #[must_use]
    pub fn planned(problem: &CompiledProblem) -> Self {
        let target = problem.model_lifecycle().target();
        let domains = target
            .domains()
            .iter()
            .map(|domain| domain.pixels())
            .collect::<Vec<_>>();
        let largest = |domains: &[[usize; 2]]| {
            domains
                .iter()
                .map(|&[nx, ny]| PlaneShape::new(nx, ny))
                .max_by_key(|shape| shape.len())
                .unwrap_or(PlaneShape::new(0, 0))
        };
        let per_channel = target.polarizations() * domains.len();
        let (planes, shape, terms, paged, channels) = match problem.reconstruction().basis() {
            ReconstructionBasis::Taylor { terms } => (
                target.polarizations(),
                largest(&domains[..domains.len().min(1)]),
                (terms as u64, (2 * terms).saturating_sub(1) as u64),
                false,
                1,
            ),
            ReconstructionBasis::ChannelLocal { channels } => (
                per_channel * channels,
                largest(&domains),
                (1, 1),
                true,
                channels,
            ),
            ReconstructionBasis::Constant => (per_channel, largest(&domains), (1, 1), false, 1),
        };
        Self {
            planes,
            shape,
            domains,
            channels_and_polarizations: (channels, target.polarizations()),
            terms,
            paged,
        }
    }

    /// Heap bytes the masks a minor cycle forms from `mask_plans` keep
    /// while the cycle runs and after it: each image domain's support, one
    /// per plane its plan holds (a static mask's planes, or every channel
    /// and polarization of an automatic one).
    #[must_use]
    pub fn mask_bytes(&self, mask_plans: &ImageDomainReconstructionMaskPlans) -> u64 {
        mask_plans.mask_bytes_for(
            |domain| self.domains.get(domain).copied(),
            self.channels_and_polarizations,
        )
    }

    /// Heap bytes the record of one minor cycle keeps for the rest of the
    /// run: a copy of the primary mask's support, the first image domain's,
    /// at most `TRACE` traced components and every plane's row (the run's
    /// `record_bytes`).
    #[must_use]
    pub fn record_bytes(&self) -> u64 {
        self.record_support_bytes() + self.record_payload_bytes(TRACE as u64, 1)
    }

    /// Heap bytes of the traces and per-plane rows retained across the run,
    /// excluding mask support.
    #[must_use]
    pub fn run_record_detail_bytes(
        &self,
        setup: &MinorCycleSetup,
        iterations: usize,
        maximum: usize,
        cycles: u64,
    ) -> u64 {
        let coefficients = match setup.algorithm {
            ReconstructionAlgorithm::Dirty | ReconstructionAlgorithm::Mem => 0,
            ReconstructionAlgorithm::Mtmfs { .. } => self.terms.0,
            _ => 1,
        };
        let per_iteration = (self.planes as u64).saturating_mul(coefficients);
        let inclusive = u64::from(
            matches!(setup.algorithm, ReconstructionAlgorithm::Hogbom)
                && setup.accounting == HogbomIterationAccounting::CasaInclusive,
        );
        let per_cycle = (iterations as u64)
            .saturating_add(inclusive)
            .saturating_mul(per_iteration)
            .min(TRACE as u64);
        // Before the final cycle, the controller has charged the aggregate
        // iterations. The last cycle may spend the remainder on every plane.
        // A chunked step already exceeds the trace limit.
        let run_bound = (maximum as u64)
            .saturating_add(inclusive.saturating_mul(cycles))
            .saturating_mul(per_iteration);
        self.record_payload_bytes(per_cycle.saturating_mul(cycles).min(run_bound), cycles)
    }

    fn record_payload_bytes(&self, traces: u64, cycles: u64) -> u64 {
        let trace = traces.saturating_mul(size_of::<super::TracedComponent>() as u64);
        let rows = (self.planes as u64)
            .saturating_mul(size_of::<super::PlaneCycleRow>() as u64)
            .saturating_mul(cycles);
        trace.saturating_add(rows)
    }

    /// Heap bytes of one primary mask's support shared by the cycle records.
    #[must_use]
    pub fn record_support_bytes(&self) -> u64 {
        self.domains.first().map_or(0, |[width, height]| {
            (width * height * size_of::<bool>() + 2 * size_of::<usize>()) as u64
        })
    }

    /// Heap bytes the model terms of a minor cycle under `setup` hold, from
    /// the solve until its refresh pass takes them: [`super::result_bytes`]
    /// of every plane's update, cleaning at most `iterations`, at the most
    /// entries its solver's components can make
    /// ([`casa_imaging_deconvolution::update_entries`]). A multiscale
    /// component makes an entry for each cell of its scale, not one (#778
    /// review).
    #[must_use]
    pub fn result_bytes(&self, setup: &MinorCycleSetup, iterations: usize) -> u64 {
        if matches!(setup.algorithm, ReconstructionAlgorithm::Mem) {
            return self.planes as u64 * super::dense_result_bytes(self.shape);
        }
        let (_, _, entries) = solve_bound(self, setup, iterations, 1);
        self.planes as u64 * super::result_bytes(entries)
    }

    /// Heap bytes the prepared solver PSF products a run caches across its
    /// minor cycles hold ([`PsfCache::solver_cache_bytes`]): a single-plane
    /// Clark, multiscale, or multi-term run keeps its prepared PSF products;
    /// any other keeps none.
    #[must_use]
    pub fn solver_cache_bytes(&self, setup: &MinorCycleSetup, workers: usize) -> u64 {
        if self.planes != 1 {
            return 0;
        }
        let fft_threads = super::scale_fft_threads(self.planes, workers);
        let terms = self.terms.0 as usize;
        match &setup.algorithm {
            ReconstructionAlgorithm::Clark | ReconstructionAlgorithm::ClarkStokes => {
                Clark::new().prepared_bytes(self.shape, terms)
            }
            ReconstructionAlgorithm::Multiscale {
                scales_px,
                small_scale_bias,
            } => Multiscale::new(scales_px.clone(), *small_scale_bias)
                .with_fft_threads(fft_threads)
                .prepared_bytes(self.shape, terms),
            ReconstructionAlgorithm::Mtmfs {
                scales_px,
                small_scale_bias,
            } => Taylor::new(terms, scales_px.clone(), *small_scale_bias)
                .with_fft_threads(fft_threads)
                .prepared_bytes(self.shape, terms),
            _ => 0,
        }
    }

    /// Heap bytes one loaded plane holds at most ([`super::load`]): its
    /// residual and PSF terms (`f64`), its support and validity, its
    /// sensitivity under a response and, from a paged channel-local state,
    /// the plane's fields read as `Complex64`; or, before any of them, its
    /// validity beside the one model plane read at a time to find the valid
    /// cells. A constant or Taylor state is resident and its planes are
    /// borrowed, not read (#738).
    fn load_bytes(&self, response: bool) -> u64 {
        let terms = self.terms.0 + self.terms.1;
        let loaded = terms * size_of::<f64>() as u64
            + 2 * size_of::<bool>() as u64
            + if response { size_of::<f64>() as u64 } else { 0 }
            + if self.paged {
                terms * size_of::<num_complex::Complex64>() as u64
            } else {
                0
            };
        let validity = (size_of::<casa_imaging_model::ModelSample>() + size_of::<bool>()) as u64;
        self.shape.len() as u64 * loaded.max(validity)
    }

    /// Planes a phase of `workers` loads at once: one when a single plane
    /// spreads over the team.
    fn concurrent(&self, workers: usize) -> u64 {
        workers.min(self.planes).max(1) as u64
    }

    /// Heap bytes the PSF cache keeps once every plane's PSF is measured: a
    /// summary per plane in its B-tree, charged twice for the tree's nodes,
    /// and whether each image domain's beam keeps a pixel. It outlives
    /// each minor cycle; the run holds it with the masks.
    #[must_use]
    pub fn psf_cache_bytes(&self) -> u64 {
        (self.planes * 2 * size_of::<(PlaneKey, PsfSummary)>()
            + self.domains.len() * size_of::<bool>()) as u64
    }

    /// Heap bytes preparation records for each of its planes beside the
    /// plane's load: its key, its measurement slot, its statistics and its
    /// sidelobe, and for an `automatic` mask the slot its PSF is measured
    /// into.
    fn plane_record_bytes(automatic: bool) -> u64 {
        let measured = size_of::<PlaneKey>()
            + size_of::<(PlaneKey, Option<Measured>, Option<RetainedPlane>)>()
            + size_of::<(PlaneKey, PlaneStatistics)>()
            + size_of::<f64>();
        let automatic = if automatic {
            size_of::<(PlaneKey, Option<PsfSummary>)>()
        } else {
            0
        };
        (measured + automatic) as u64
    }
}

/// Heap bytes per pixel a plane's preparation holds for its `.pb` under
/// `setup` ([`super::pixels::beam_pixels`]): the supports it keeps, above
/// the cutoff and above a `pbmask` above zero, and, for an analytic beam,
/// the beam it forms them from, which a mask of `mask_plans` cut to the
/// primary beam also forms ([`super::pixels::plane_beam`]).
pub(super) fn beam_bytes_per_cell(
    setup: &MinorCycleSetup<'_>,
    mask_plans: &ImageDomainReconstructionMaskPlans,
) -> u64 {
    let supports = if super::pixels::reads_beam(setup) {
        1 + u64::from(setup.pbmask > 0.0)
    } else {
        0
    };
    if supports == 0 && !mask_plans.reads_primary_beam() {
        return 0;
    }
    let shared = if mask_plans.automatic()
        && setup.primary_beam.is_some()
        && setup.response.is_none()
        && super::pixels::reads_beam(setup)
    {
        // Channel supports and one polarization's validity and intersections.
        3 * size_of::<bool>() as u64
    } else {
        0
    };
    shared
        + supports * size_of::<bool>() as u64
        + if setup.primary_beam.is_some() {
            casa_imaging_products::ANALYTIC_PRIMARY_BEAM_BYTES_PER_CELL
        } else {
            0
        }
}

/// Heap bytes [`super::prepare_minor_cycle`] holds at most: the masks it
/// materializes, what it records of every plane, and on each of the planes
/// loaded at once on `workers`, the load and its measurement (the robust
/// noise's two copies under `nsigma`, the PSF fit's single-precision copies
/// for a plane not yet in `cache`, and its `.pb` support). The PSF
/// summaries it adds to `cache` are the run's ([`psf_cache_bytes`]).
#[must_use]
pub fn prepare_bytes(
    completion: &MajorCycleCompletion,
    mask_plans: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
    cache: &PsfCache,
    workers: usize,
) -> u64 {
    let normal = completion.normal_state();
    let fits = plane_keys(normal, is_taylor(normal))
        .iter()
        .any(|key| !cache.summaries.contains_key(key));
    prepare_bytes_for(&MinorLayout::of(normal), mask_plans, setup, fits, workers)
}

/// [`prepare_bytes`] for a state of `layout`, with `fits` when some plane's
/// PSF is not yet measured, as before the first minor cycle.
#[must_use]
pub fn prepare_bytes_for(
    layout: &MinorLayout,
    mask_plans: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
    fits: bool,
    workers: usize,
) -> u64 {
    let measure = layout.shape.len() as u64
        * (if setup.nsigma > 0.0 {
            2 * size_of::<f64>() as u64
        } else {
            0
        }
        .max(if fits { 2 * size_of::<f32>() as u64 } else { 0 })
            + beam_bytes_per_cell(setup, mask_plans));
    mask_plans.materialize_bytes_for(
        |domain| layout.domains.get(domain).copied(),
        layout.channels_and_polarizations,
        workers,
    ) + layout.planes as u64
        * (MinorLayout::plane_record_bytes(mask_plans.automatic())
            + if mask_plans.automatic()
                && setup.primary_beam.is_some()
                && setup.response.is_none()
                && super::pixels::reads_beam(setup)
            {
                size_of::<Option<Measured>>() as u64
            } else {
                0
            })
        + layout.concurrent(workers) * (layout.load_bytes(setup.response.is_some()) + measure)
}

/// Heap bytes the PSF cache keeps of `completion`'s planes once each is
/// measured ([`MinorLayout::psf_cache_bytes`]).
#[must_use]
pub fn psf_cache_bytes(completion: &MajorCycleCompletion) -> u64 {
    MinorLayout::of(completion.normal_state()).psf_cache_bytes()
}

/// Heap bytes the masks a minor cycle forms from `mask_plans` keep while
/// the cycle runs and after it ([`MinorLayout::mask_bytes`]).
#[must_use]
pub fn mask_bytes(
    completion: &MajorCycleCompletion,
    mask_plans: &ImageDomainReconstructionMaskPlans,
) -> u64 {
    MinorLayout::of(completion.normal_state()).mask_bytes(mask_plans)
}

/// Heap bytes [`super::run_minor_cycle`] holds at most under `controls`,
/// besides each plane's terms ([`super::result_bytes`]): on each of the
/// planes solved at once on `workers` (one when a single plane spreads over
/// the team), the load and the solve
/// ([`casa_imaging_deconvolution::solve_bytes`]), and a record of every
/// plane. Prepared solver PSF products already in `cache` are charged with
/// the cache, not here.
#[must_use]
pub fn run_bytes(
    completion: &MajorCycleCompletion,
    setup: &MinorCycleSetup,
    controls: &CycleControls,
    cache: &PsfCache,
    workers: usize,
) -> u64 {
    run_bytes_for(
        &MinorLayout::of(completion.normal_state()),
        setup,
        controls.iterations,
        cache.solver_cache_bytes(),
        workers,
    )
}

/// [`run_bytes`] for a state of `layout`, cleaning at most `iterations` per
/// plane beside `cached` bytes of prepared solver PSF products already held in
/// `PsfCache`. A lone plane's scale transforms take the team's threads and
/// own their plans (`scale_fft_threads`, #780 review).
#[must_use]
pub fn run_bytes_for(
    layout: &MinorLayout,
    setup: &MinorCycleSetup,
    iterations: usize,
    cached: u64,
    workers: usize,
) -> u64 {
    let fft_threads = super::scale_fft_threads(layout.planes, workers);
    let (cold_solve, warm_solve, _) = solve_bound(layout, setup, iterations, fft_threads);
    let solve = if layout.planes == 1 && cached > 0 {
        if cached >= layout.solver_cache_bytes(setup, workers) {
            warm_solve
        } else {
            cold_solve.saturating_sub(cached)
        }
    } else {
        cold_solve
    };
    // Every plane's slot, solved record and stop, which the cycle keeps
    // until it merges them.
    let records = layout.planes
        * (size_of::<Slot>()
            + size_of::<(
                PlaneKey,
                casa_imaging_deconvolution::PlaneStatistics,
                Solved,
            )>()
            + size_of::<PlaneStop>());
    let ordinary = layout.concurrent(workers)
        * (layout.load_bytes(setup.response.is_some()) + solve)
        + records as u64;
    let n_pol = layout.channels_and_polarizations.1;
    if matches!(setup.algorithm, ReconstructionAlgorithm::Clark) && matches!(n_pol, 2 | 4) {
        let polarized_solve = match n_pol {
            2 => casa_imaging_deconvolution::solve_bytes(
                &casa_imaging_deconvolution::ClarkPolarized::<2>::new(),
                layout.shape,
                2,
                iterations + 1,
                TRACE,
            ),
            4 => casa_imaging_deconvolution::solve_bytes(
                &casa_imaging_deconvolution::ClarkPolarized::<4>::new(),
                layout.shape,
                4,
                iterations + 1,
                TRACE,
            ),
            _ => unreachable!(),
        };
        let groups = layout.planes.div_ceil(n_pol);
        let concurrent = workers.min(groups).max(1) as u64;
        // The sorted copy and group slots persist while the team solves. Each
        // concurrent solve also holds its vector of loaded plane descriptors
        // and the vector of residual descriptors moved from those planes.
        let group_records = (layout.planes
            * size_of::<(PlaneKey, casa_imaging_deconvolution::PlaneStatistics)>()
            + groups * size_of::<super::PolarizedSlot>()) as u64;
        let group_descriptors = concurrent
            * (n_pol * (size_of::<super::PlaneData<'_>>() + size_of::<Vec<f64>>())) as u64;
        ordinary.max(
            concurrent
                * (n_pol as u64 * layout.load_bytes(setup.response.is_some()) + polarized_solve)
                + records as u64
                + group_records
                + group_descriptors,
        )
    } else {
        ordinary
    }
}

/// What `setup`'s solver holds for one plane of `layout`, cleaning at most
/// `iterations` and so placing at most one more component: `(cold, warm,
/// entries)` where `cold` is [`casa_imaging_deconvolution::solve_bytes`],
/// `warm` is [`casa_imaging_deconvolution::solve_bytes_prepared`], and
/// `entries` is [`casa_imaging_deconvolution::update_entries`].
fn solve_bound(
    layout: &MinorLayout,
    setup: &MinorCycleSetup,
    iterations: usize,
    fft_threads: usize,
) -> (u64, u64, usize) {
    fn bound<S: Solver>(solver: &S, layout: &MinorLayout, components: usize) -> (u64, u64, usize) {
        let (shape, terms) = (layout.shape, layout.terms.0 as usize);
        (
            casa_imaging_deconvolution::solve_bytes(solver, shape, terms, components, TRACE),
            casa_imaging_deconvolution::solve_bytes_prepared(
                solver, shape, terms, components, TRACE,
            ),
            casa_imaging_deconvolution::update_entries(solver, shape, terms, components),
        )
    }
    let components = iterations + 1;
    match &setup.algorithm {
        ReconstructionAlgorithm::Mem => {
            let mem = casa_imaging_deconvolution::mem_plane_bytes(layout.shape);
            (mem, mem, layout.shape.len())
        }
        ReconstructionAlgorithm::Hogbom => bound(&Hogbom::new(false), layout, components),
        ReconstructionAlgorithm::Clark | ReconstructionAlgorithm::ClarkStokes => {
            bound(&Clark::new(), layout, components)
        }
        ReconstructionAlgorithm::Multiscale {
            scales_px,
            small_scale_bias,
        } => bound(
            &Multiscale::new(scales_px.clone(), *small_scale_bias).with_fft_threads(fft_threads),
            layout,
            components,
        ),
        ReconstructionAlgorithm::Mtmfs {
            scales_px,
            small_scale_bias,
        } => bound(
            &Taylor::new(
                layout.terms.0 as usize,
                scales_px.clone(),
                *small_scale_bias,
            )
            .with_fft_threads(fft_threads),
            layout,
            components,
        ),
        _ => (0, 0, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup(algorithm: ReconstructionAlgorithm) -> MinorCycleSetup<'static> {
        MinorCycleSetup {
            psf_cutoff: 0.35,
            psf_beams: None,
            outlier_psf_beams: Vec::new(),
            mask_beams: None,
            algorithm,
            accounting: HogbomIterationAccounting::Strict,
            response: None,
            saved_weighted_residual: false,
            nsigma: 0.0,
            noise: casa_imaging_deconvolution::NoiseEstimate::Fast,
            automask: false,
            primary_beam: None,
            residual_pixel_mask: false,
            pbmask: 0.0,
        }
    }

    #[test]
    fn hogbom_trace_demand_follows_cycle_iterations() {
        let layout = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(256, 256),
            domains: vec![[256, 256]],
            channels_and_polarizations: (1, 1),
            terms: (1, 1),
            paged: false,
        };
        let mut hogbom = setup(ReconstructionAlgorithm::Hogbom);
        let trace = size_of::<super::super::TracedComponent>() as u64;
        let row = size_of::<super::super::PlaneCycleRow>() as u64;
        assert_eq!(
            layout.run_record_detail_bytes(&hogbom, 1, 1, 1),
            row + trace
        );
        hogbom.accounting = HogbomIterationAccounting::CasaInclusive;
        assert_eq!(
            layout.run_record_detail_bytes(&hogbom, 1, 1, 1),
            row + 2 * trace
        );
        assert_eq!(
            layout.run_record_detail_bytes(&hogbom, TRACE, TRACE, 1),
            row + TRACE as u64 * trace
        );
    }

    #[test]
    fn hogbom_run_trace_demand_respects_the_iteration_budget() {
        let mut layout = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(16, 16),
            domains: vec![[16, 16]],
            channels_and_polarizations: (1, 1),
            terms: (1, 1),
            paged: false,
        };
        let mut hogbom = setup(ReconstructionAlgorithm::Hogbom);
        let trace = size_of::<super::super::TracedComponent>() as u64;
        let row = size_of::<super::super::PlaneCycleRow>() as u64;
        assert_eq!(
            layout.run_record_detail_bytes(&hogbom, TRACE, 1_000_000, 1_000_000),
            (row + trace) * 1_000_000
        );

        layout.planes = 2;
        hogbom.accounting = HogbomIterationAccounting::CasaInclusive;
        assert_eq!(
            layout.run_record_detail_bytes(&hogbom, 20, 20, 10),
            20 * row + 60 * trace
        );
    }

    #[test]
    fn retained_traces_follow_the_solvers_component_layout() {
        let layout = MinorLayout {
            planes: 2,
            shape: PlaneShape::new(16, 16),
            domains: vec![[16, 16]],
            channels_and_polarizations: (1, 2),
            terms: (3, 5),
            paged: false,
        };
        let rows = 20 * size_of::<super::super::PlaneCycleRow>() as u64;
        let trace = size_of::<super::super::TracedComponent>() as u64;
        for (algorithm, traces) in [
            (ReconstructionAlgorithm::Clark, 40),
            (
                ReconstructionAlgorithm::Mtmfs {
                    scales_px: vec![0.0],
                    small_scale_bias: 0.6,
                },
                120,
            ),
            (ReconstructionAlgorithm::Mem, 0),
        ] {
            assert_eq!(
                layout.run_record_detail_bytes(&setup(algorithm), 20, 20, 10),
                rows + traces * trace
            );
        }
    }

    /// #780 review: a lone plane's scale transforms take the team's threads
    /// and own their plans, so its minor cycle charges the solver on that
    /// many threads; planes cleaned side by side transform on one thread
    /// each and charge as many one-thread solves as run at once.
    #[test]
    fn a_lone_plane_charges_its_threaded_transforms() {
        let shape = PlaneShape::new(256, 256);
        let scales = vec![0.0, 5.0];
        let taylor = setup(ReconstructionAlgorithm::Mtmfs {
            scales_px: scales.clone(),
            small_scale_bias: 0.0,
        });
        let lone = MinorLayout {
            planes: 1,
            shape,
            domains: vec![[256, 256]],
            channels_and_polarizations: (1, 1),
            terms: (2, 3),
            paged: false,
        };
        let solve = |threads| {
            casa_imaging_deconvolution::solve_bytes(
                &Taylor::new(2, scales.clone(), 0.0).with_fft_threads(threads),
                shape,
                2,
                101,
                TRACE,
            )
        };
        assert!(solve(4) > solve(1), "four threads own their plans");
        assert_eq!(
            run_bytes_for(&lone, &taylor, 100, 0, 4) - run_bytes_for(&lone, &taylor, 100, 0, 1),
            solve(4) - solve(1)
        );
        let multiscale = setup(ReconstructionAlgorithm::Multiscale {
            scales_px: scales,
            small_scale_bias: 0.6,
        });
        let side = MinorLayout {
            planes: 4,
            terms: (1, 1),
            ..lone
        };
        let records = (4
            * (size_of::<Slot>()
                + size_of::<(
                    PlaneKey,
                    casa_imaging_deconvolution::PlaneStatistics,
                    Solved,
                )>()
                + size_of::<PlaneStop>())) as u64;
        let run = |workers| run_bytes_for(&side, &multiscale, 100, 0, workers) - records;
        assert_eq!(run(4), 4 * run(1), "four one-thread solves at once");
    }
}
