// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a minor cycle holds ([`prepare_bytes`], [`run_bytes`],
//! [`mask_bytes`]), from the layout of the image state it cleans
//! ([`MinorLayout`]): a completion's normal state, or the layout a run's
//! first pass will form, from which the run chooses its workers before any
//! image exists (#737).

use casa_imaging_deconvolution::{
    Clark, CycleControls, FinalNormalState, Hogbom, ImageDomainReconstructionMaskPlans,
    MajorCycleCompletion, Multiscale, NormalBasis, PlaneShape, PlaneStatistics, PlaneStop,
    PsfSummary, Solver, Taylor, solve_bytes_in_support, solve_bytes_prepared_in_support,
    update_cells,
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
    /// of `T` residual terms and `2T − 1` normal moments per polarization and
    /// image domain, or a plane per polarization, image domain and output
    /// channel, paged when there is a plane per channel.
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
                per_channel,
                largest(&domains),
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

    /// Heap bytes the model updates of a minor cycle under `setup` and
    /// `masks` hold, from the solve until its refresh pass takes them:
    /// per cleaned plane/term, the smaller of sparse [`super::RESULT_TERM_BYTES`]
    /// entries (bounded by `iterations` and static dilated mask support) and
    /// [`super::dense_plane_bytes`], plus one shared
    /// [`super::dense_window_bytes`] when any plane may take dense encoding.
    #[must_use]
    pub fn result_bytes(
        &self,
        setup: &MinorCycleSetup,
        masks: &ImageDomainReconstructionMaskPlans,
        iterations: usize,
    ) -> u64 {
        if self.planes == 0 {
            return 0;
        }
        if matches!(setup.algorithm, ReconstructionAlgorithm::Mem) {
            return (self.planes as u64)
                .saturating_mul(super::dense_plane_bytes(self.shape))
                .saturating_add(super::dense_window_bytes(self.shape));
        }
        let per_domain_planes = self
            .channels_and_polarizations
            .0
            .saturating_mul(self.channels_and_polarizations.1);
        let use_domains = !self.domains.is_empty()
            && self.domains.len().saturating_mul(per_domain_planes) == self.planes;
        let mut total = 0_u64;
        let mut any_dense = false;
        let mut max_dense_len = 0_usize;
        if use_domains {
            for (domain, &dims) in self.domains.iter().enumerate() {
                let planes = per_domain_planes;
                let domain_shape = PlaneShape::new(dims[0], dims[1]);
                let (radius, wrap) = dilation_for_setup(setup, domain_shape, self.terms.0 as usize);
                let mask_cells = masks.domain_dilated_support_cells(domain, dims, radius, wrap);
                let cells = update_cells_for_setup(
                    setup,
                    domain_shape,
                    self.terms.0 as usize,
                    iterations + 1,
                    mask_cells,
                );
                let sparse_term = (cells as u64).saturating_mul(super::RESULT_TERM_BYTES);
                let dense_term = super::dense_plane_bytes(domain_shape);
                let per_term = if sparse_term > dense_term {
                    any_dense = true;
                    max_dense_len = max_dense_len.max(domain_shape.len());
                    dense_term
                } else {
                    sparse_term
                };
                total = total.saturating_add((planes as u64).saturating_mul(
                    super::RESULT_TRACE_BYTES.saturating_add(self.terms.0.saturating_mul(per_term)),
                ));
            }
        } else {
            let (radius, wrap) = dilation_for_setup(setup, self.shape, self.terms.0 as usize);
            let mask_cells =
                masks.domain_dilated_support_cells(0, [self.shape.nx, self.shape.ny], radius, wrap);
            let cells = update_cells_for_setup(
                setup,
                self.shape,
                self.terms.0 as usize,
                iterations + 1,
                mask_cells,
            );
            let sparse_term = (cells as u64).saturating_mul(super::RESULT_TERM_BYTES);
            let dense_term = super::dense_plane_bytes(self.shape);
            let per_term = if sparse_term > dense_term {
                any_dense = true;
                max_dense_len = self.shape.len();
                dense_term
            } else {
                sparse_term
            };
            total = (self.planes as u64).saturating_mul(
                super::RESULT_TRACE_BYTES.saturating_add(self.terms.0.saturating_mul(per_term)),
            );
        }
        if any_dense {
            total =
                total.saturating_add(super::dense_window_bytes(PlaneShape::new(max_dense_len, 1)));
        }
        total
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
    fn load_bytes_for(&self, shape: PlaneShape, response: bool) -> u64 {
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
        shape.len() as u64 * loaded.max(validity)
    }

    /// Planes a phase of `workers` loads at once: one when a single plane
    /// spreads over the team.
    fn concurrent(&self, workers: usize) -> u64 {
        workers.min(self.planes).max(1) as u64
    }

    fn use_domains(&self) -> bool {
        let per_domain_planes = self
            .channels_and_polarizations
            .0
            .saturating_mul(self.channels_and_polarizations.1);
        per_domain_planes > 0
            && !self.domains.is_empty()
            && self.domains.len().saturating_mul(per_domain_planes) == self.planes
    }

    /// Sum of the `concurrent(workers)` largest per-plane costs across domains.
    fn top_concurrent_plane_bytes(
        &self,
        workers: usize,
        per_domain: impl FnMut(usize, PlaneShape) -> u64,
    ) -> u64 {
        let per_domain_planes = self
            .channels_and_polarizations
            .0
            .saturating_mul(self.channels_and_polarizations.1);
        self.top_concurrent_domain_bytes(self.concurrent(workers), per_domain_planes, per_domain)
    }

    fn top_concurrent_domain_bytes(
        &self,
        concurrent: u64,
        per_domain_items: usize,
        mut per_domain: impl FnMut(usize, PlaneShape) -> u64,
    ) -> u64 {
        if !self.use_domains() || per_domain_items == 0 {
            return concurrent.saturating_mul(per_domain(0, self.shape));
        }
        let mut costs = self
            .domains
            .iter()
            .enumerate()
            .map(|(domain, &[nx, ny])| per_domain(domain, PlaneShape::new(nx, ny)))
            .collect::<Vec<_>>();
        costs.sort_unstable_by(|a, b| b.cmp(a));
        let mut remaining = concurrent;
        let mut total = 0_u64;
        for cost in costs {
            if remaining == 0 {
                break;
            }
            let take = remaining.min(per_domain_items as u64);
            total = total.saturating_add(take.saturating_mul(cost));
            remaining -= take;
        }
        total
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
/// for a plane not yet in `cache`, and its `.pb` support or saved `.pb`
/// read budget when `setup.saved_primary_beam` is present). The PSF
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
    let measure_per_cell = if setup.nsigma > 0.0 {
        2 * size_of::<f64>() as u64
    } else {
        0
    }
    .max(if fits { 2 * size_of::<f32>() as u64 } else { 0 })
        + beam_bytes_per_cell(setup, mask_plans);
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
        + layout.top_concurrent_plane_bytes(workers, |_domain, shape| {
            let saved_pb = if super::pixels::reads_beam(setup) || mask_plans.reads_primary_beam() {
                setup.saved_primary_beam.map_or(0, |pb| pb.reading_bytes())
            } else {
                0
            };
            layout.load_bytes_for(shape, setup.response.is_some())
                + shape.len() as u64 * measure_per_cell
                + saved_pb
        })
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
/// ([`casa_imaging_deconvolution::solve_bytes_in_support`]), and a record of
/// every plane. When `setup.retain_end_residual` is set, also includes every
/// plane's retained residual terms (`terms * shape.len() * size_of::<f64>()`
/// plus `EndResidualPlane` headers). Prepared solver PSF products already in
/// `cache` are charged with the cache, not here.
#[must_use]
pub fn run_bytes(
    completion: &MajorCycleCompletion,
    masks: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
    controls: &CycleControls,
    cache: &PsfCache,
    workers: usize,
) -> u64 {
    run_bytes_for(
        &MinorLayout::of(completion.normal_state()),
        masks,
        setup,
        controls.iterations,
        cache.solver_cache_bytes(),
        workers,
    )
}

/// [`run_bytes`] for a state of `layout`, cleaning at most `iterations` per
/// plane within `masks`, beside `cached` bytes of prepared solver PSF products
/// already held in `PsfCache`. A lone plane's scale transforms take the team's
/// threads and own their plans (`scale_fft_threads`, #780 review).
#[must_use]
pub fn run_bytes_for(
    layout: &MinorLayout,
    masks: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
    iterations: usize,
    cached: u64,
    workers: usize,
) -> u64 {
    let fft_threads = super::scale_fft_threads(layout.planes, workers);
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
    let ordinary = layout.top_concurrent_plane_bytes(workers, |domain, shape| {
        let domain_cells = support_cells_for(layout, masks, setup, domain, shape);
        let (cold_solve, warm_solve, _) = solve_bound_for(
            shape,
            layout.terms.0 as usize,
            setup,
            iterations,
            domain_cells,
            fft_threads,
        );
        let solve = if layout.planes == 1 && cached > 0 {
            if cached >= layout.solver_cache_bytes(setup, workers) {
                warm_solve
            } else {
                cold_solve.saturating_sub(cached)
            }
        } else {
            cold_solve
        };
        layout.load_bytes_for(shape, setup.response.is_some()) + solve
    }) + records as u64;
    let n_pol = layout.channels_and_polarizations.1;
    let base = if matches!(setup.algorithm, ReconstructionAlgorithm::Clark)
        && matches!(n_pol, 2 | 4)
    {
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
        let polarized = layout.top_concurrent_domain_bytes(
            concurrent,
            layout.channels_and_polarizations.0,
            |domain, shape| {
                let domain_cells = support_cells_for(layout, masks, setup, domain, shape);
                let polarized_solve = match n_pol {
                    2 => solve_bytes_in_support(
                        &casa_imaging_deconvolution::ClarkPolarized::<2>::new(),
                        shape,
                        2,
                        iterations + 1,
                        TRACE,
                        domain_cells,
                    ),
                    4 => solve_bytes_in_support(
                        &casa_imaging_deconvolution::ClarkPolarized::<4>::new(),
                        shape,
                        4,
                        iterations + 1,
                        TRACE,
                        domain_cells,
                    ),
                    _ => unreachable!(),
                };
                n_pol as u64 * layout.load_bytes_for(shape, setup.response.is_some())
                    + polarized_solve
            },
        );
        ordinary.max(polarized + records as u64 + group_records + group_descriptors)
    } else {
        ordinary
    };
    if !setup.retain_end_residual || layout.planes == 0 {
        return base;
    }
    let per_domain_planes = layout
        .channels_and_polarizations
        .0
        .saturating_mul(layout.channels_and_polarizations.1) as u64;
    let terms = layout.terms.0;
    let header = (size_of::<super::EndResidualPlane>() as u64)
        .saturating_add(terms.saturating_mul(size_of::<Vec<f64>>() as u64));
    let retained: u64 = if !layout.domains.is_empty()
        && layout
            .domains
            .len()
            .saturating_mul(per_domain_planes as usize)
            == layout.planes
    {
        layout
            .domains
            .iter()
            .map(|&[w, h]| {
                let pixels = (w as u64).saturating_mul(h as u64);
                per_domain_planes.saturating_mul(
                    header.saturating_add(
                        terms
                            .saturating_mul(pixels)
                            .saturating_mul(size_of::<f64>() as u64),
                    ),
                )
            })
            .fold(0_u64, u64::saturating_add)
    } else {
        (layout.planes as u64).saturating_mul(
            header.saturating_add(
                terms
                    .saturating_mul(layout.shape.len() as u64)
                    .saturating_mul(size_of::<f64>() as u64),
            ),
        )
    };
    base.saturating_add(retained)
}

fn dilation_for_setup(setup: &MinorCycleSetup, shape: PlaneShape, terms: usize) -> (usize, bool) {
    match &setup.algorithm {
        ReconstructionAlgorithm::Multiscale {
            scales_px,
            small_scale_bias,
        } => Multiscale::new(scales_px.clone(), *small_scale_bias).dilation_radius(shape),
        ReconstructionAlgorithm::Mtmfs {
            scales_px,
            small_scale_bias,
        } => Taylor::new(terms, scales_px.clone(), *small_scale_bias).dilation_radius(shape),
        _ => (0, false),
    }
}

fn update_cells_for_setup(
    setup: &MinorCycleSetup,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    max_cells: usize,
) -> usize {
    match &setup.algorithm {
        ReconstructionAlgorithm::Hogbom => update_cells(
            &Hogbom::new(setup.accounting == HogbomIterationAccounting::CasaInclusive),
            shape,
            components,
            max_cells,
        ),
        ReconstructionAlgorithm::Clark | ReconstructionAlgorithm::ClarkStokes => {
            update_cells(&Clark::new(), shape, components, max_cells)
        }
        ReconstructionAlgorithm::Multiscale {
            scales_px,
            small_scale_bias,
        } => update_cells(
            &Multiscale::new(scales_px.clone(), *small_scale_bias),
            shape,
            components,
            max_cells,
        ),
        ReconstructionAlgorithm::Mtmfs {
            scales_px,
            small_scale_bias,
        } => update_cells(
            &Taylor::new(terms, scales_px.clone(), *small_scale_bias),
            shape,
            components,
            max_cells,
        ),
        _ => 0,
    }
}

fn max_support_cells(
    layout: &MinorLayout,
    masks: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
) -> usize {
    if layout.domains.is_empty() {
        return layout.shape.len();
    }
    (0..layout.domains.len())
        .map(|domain| {
            let dims = layout.domains[domain];
            let shape = PlaneShape::new(dims[0], dims[1]);
            let (radius, wrap) = dilation_for_setup(setup, shape, layout.terms.0 as usize);
            masks.domain_dilated_support_cells(domain, dims, radius, wrap)
        })
        .max()
        .unwrap_or(0)
        .min(layout.shape.len())
}

fn support_cells_for(
    layout: &MinorLayout,
    masks: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup,
    domain: usize,
    shape: PlaneShape,
) -> usize {
    if !layout.use_domains() {
        return max_support_cells(layout, masks, setup);
    }
    let (radius, wrap) = dilation_for_setup(setup, shape, layout.terms.0 as usize);
    masks
        .domain_dilated_support_cells(domain, [shape.nx, shape.ny], radius, wrap)
        .min(shape.len())
}

/// What `setup`'s solver holds for one plane of `shape` and `terms`,
/// cleaning at most `iterations` within `max_cells` and so placing at most
/// one more component: `(cold, warm, cells)` where `cold` is
/// [`solve_bytes_in_support`], `warm` is [`solve_bytes_prepared_in_support`],
/// and `cells` is [`update_cells`].
fn solve_bound_for(
    shape: PlaneShape,
    terms: usize,
    setup: &MinorCycleSetup,
    iterations: usize,
    max_cells: usize,
    fft_threads: usize,
) -> (u64, u64, usize) {
    fn bound<S: Solver>(
        solver: &S,
        shape: PlaneShape,
        terms: usize,
        components: usize,
        max_cells: usize,
    ) -> (u64, u64, usize) {
        (
            solve_bytes_in_support(solver, shape, terms, components, TRACE, max_cells),
            solve_bytes_prepared_in_support(solver, shape, terms, components, TRACE, max_cells),
            update_cells(solver, shape, components, max_cells),
        )
    }
    let components = iterations + 1;
    match &setup.algorithm {
        ReconstructionAlgorithm::Mem => {
            let mem = casa_imaging_deconvolution::mem_plane_bytes(shape);
            (mem, mem, shape.len())
        }
        ReconstructionAlgorithm::Hogbom => {
            bound(&Hogbom::new(false), shape, terms, components, max_cells)
        }
        ReconstructionAlgorithm::Clark | ReconstructionAlgorithm::ClarkStokes => {
            bound(&Clark::new(), shape, terms, components, max_cells)
        }
        ReconstructionAlgorithm::Multiscale {
            scales_px,
            small_scale_bias,
        } => bound(
            &Multiscale::new(scales_px.clone(), *small_scale_bias)
                .with_fft_threads(fft_threads)
                .with_convolution_lanes(fft_threads),
            shape,
            terms,
            components,
            max_cells,
        ),
        ReconstructionAlgorithm::Mtmfs {
            scales_px,
            small_scale_bias,
        } => bound(
            &Taylor::new(terms, scales_px.clone(), *small_scale_bias)
                .with_fft_threads(fft_threads)
                .with_convolution_lanes(fft_threads),
            shape,
            terms,
            components,
            max_cells,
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
            retain_end_residual: false,
            saved_primary_beam: None,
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

    fn full_masks() -> ImageDomainReconstructionMaskPlans {
        use casa_imaging_deconvolution::ReconstructionMaskPlan;
        use casa_imaging_model::{
            DirectionCoordinateSpec, DirectionFrame, Projection, SkyDirection,
        };
        let coordinate = DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
            [1.0, 1.0],
            [-1.0e-4, 1.0e-4],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 90.0],
        );
        ImageDomainReconstructionMaskPlans::new([ReconstructionMaskPlan::FullPlane { coordinate }])
            .expect("full mask plan")
    }

    /// #780 review: a lone plane's scale transforms take the team's threads
    /// and own their plans, so its minor cycle charges the solver on that
    /// many threads; planes cleaned side by side transform on one thread
    /// each and charge as many one-thread solves as run at once.
    #[test]
    fn a_lone_plane_charges_its_threaded_transforms() {
        let shape = PlaneShape::new(256, 256);
        let scales = vec![0.0, 5.0];
        let masks = full_masks();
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
                &Taylor::new(2, scales.clone(), 0.0)
                    .with_fft_threads(threads)
                    .with_convolution_lanes(threads),
                shape,
                2,
                101,
                TRACE,
            )
        };
        assert!(solve(4) > solve(1), "four threads own their plans");
        assert_eq!(
            run_bytes_for(&lone, &masks, &taylor, 100, 0, 4)
                - run_bytes_for(&lone, &masks, &taylor, 100, 0, 1),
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
        let run = |workers| run_bytes_for(&side, &masks, &multiscale, 100, 0, workers) - records;
        assert_eq!(run(4), 4 * run(1), "four one-thread solves at once");
    }

    #[test]
    fn dense_and_masked_bounds_tighten_cube_multiscale_and_b3_mtmfs_charges() {
        use casa_imaging_deconvolution::{MaskBox, ReconstructionMaskPlan};
        use casa_imaging_model::{
            DirectionCoordinateSpec, DirectionFrame, Projection, SkyDirection,
        };
        let coordinate = DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
            [1.0, 1.0],
            [-1.0e-4, 1.0e-4],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 90.0],
        );
        let full = full_masks();

        // 1. 64-channel 1024^2 multiscale cube (scales 0, 5, 15, niter 10000):
        // previously 64 * 1024^2 * 168 B ~ 11.27 GB; now < 550 MB (dense planes + 1 MiB window).
        let cube = MinorLayout {
            planes: 64,
            shape: PlaneShape::new(1024, 1024),
            domains: vec![[1024, 1024]],
            channels_and_polarizations: (64, 1),
            terms: (1, 1),
            paged: true,
        };
        let cube_setup = setup(ReconstructionAlgorithm::Multiscale {
            scales_px: vec![0.0, 5.0, 15.0],
            small_scale_bias: 0.6,
        });
        let cube_results = cube.result_bytes(&cube_setup, &full, 10_000);
        assert!(
            cube_results < 550_000_000,
            "64-ch 1024^2 multiscale result_bytes = {cube_results} bytes"
        );

        // 2. 4096^2 MT-MFS B3 (2 terms, scales 0, 5, 12, niter 2000):
        // full plane result_bytes < 275 MB; 100x100 box < 8 MB and run_bytes drops > 270 MB.
        let b3 = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(4096, 4096),
            domains: vec![[4096, 4096]],
            channels_and_polarizations: (1, 1),
            terms: (2, 3),
            paged: false,
        };
        let b3_setup = setup(ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0, 5.0, 12.0],
            small_scale_bias: 0.6,
        });
        let b3_full_results = b3.result_bytes(&b3_setup, &full, 2_000);
        assert!(
            b3_full_results < 275_000_000,
            "B3 full result_bytes = {b3_full_results} bytes"
        );
        let boxed = ImageDomainReconstructionMaskPlans::new([ReconstructionMaskPlan::Boxes {
            coordinate,
            boxes: vec![MaskBox::new([2000, 2000], [2099, 2099]).expect("box")],
        }])
        .expect("boxed plan");
        let b3_box_results = b3.result_bytes(&b3_setup, &boxed, 2_000);
        assert!(
            b3_box_results < 8_000_000,
            "B3 100x100 box result_bytes = {b3_box_results} bytes"
        );
        let b3_full_run = run_bytes_for(&b3, &full, &b3_setup, 2_000, 0, 1);
        let b3_box_run = run_bytes_for(&b3, &boxed, &b3_setup, 2_000, 0, 1);
        assert!(
            b3_full_run - b3_box_run > 270_000_000,
            "B3 run_bytes drop = {} bytes",
            b3_full_run - b3_box_run
        );
    }

    #[test]
    fn lone_plane_concurrent_convolutions_bound_b3_and_many_scale_multiscale() {
        let full = full_masks();
        // B3: 4096^2 MT-MFS (nterms 2, scales 0, 5, 12): without per-pixel
        // TaylorState::coefficients planes, 4 convolution lanes now bound the
        // concurrent RHS spectra plus owned FFTW plans and lane overhead.
        let b3 = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(4096, 4096),
            domains: vec![[4096, 4096]],
            channels_and_polarizations: (1, 1),
            terms: (2, 3),
            paged: false,
        };
        let b3_setup = setup(ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0, 5.0, 12.0],
            small_scale_bias: 0.6,
        });
        let b3_one = run_bytes_for(&b3, &full, &b3_setup, 2_000, 0, 1);
        let b3_four = run_bytes_for(&b3, &full, &b3_setup, 2_000, 0, 4);
        let b3_delta = casa_imaging_deconvolution::solve_bytes(
            &Taylor::new(2, vec![0.0, 5.0, 12.0], 0.6)
                .with_fft_threads(4)
                .with_convolution_lanes(4),
            b3.shape,
            2,
            2_001,
            TRACE,
        ) - casa_imaging_deconvolution::solve_bytes(
            &Taylor::new(2, vec![0.0, 5.0, 12.0], 0.6),
            b3.shape,
            2,
            2_001,
            TRACE,
        );
        assert!(
            b3_four - b3_one <= b3_delta + 4 * 2048,
            "B3 4w delta {} exceeded solve delta ({b3_delta}) + overhead",
            b3_four - b3_one
        );

        // 6-scale 1024^2 Multiscale lone plane on 4 workers: run_bytes_for
        // covers the concurrent convolution spectra beyond 1-worker FFT plans.
        let ms = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(1024, 1024),
            domains: vec![[1024, 1024]],
            channels_and_polarizations: (1, 1),
            terms: (1, 1),
            paged: false,
        };
        let scales = vec![0.0, 2.0, 4.0, 8.0, 16.0, 32.0];
        let ms_setup = setup(ReconstructionAlgorithm::Multiscale {
            scales_px: scales.clone(),
            small_scale_bias: 0.6,
        });
        let ms_one = run_bytes_for(&ms, &full, &ms_setup, 500, 0, 1);
        let ms_four = run_bytes_for(&ms, &full, &ms_setup, 500, 0, 4);
        let expected_solve = casa_imaging_deconvolution::solve_bytes(
            &Multiscale::new(scales, 0.6)
                .with_fft_threads(4)
                .with_convolution_lanes(4),
            ms.shape,
            1,
            501,
            TRACE,
        );
        assert_eq!(
            ms_four - run_bytes_for(&ms, &full, &ms_setup, 500, 0, 1),
            expected_solve
                - casa_imaging_deconvolution::solve_bytes(
                    &Multiscale::new(vec![0.0, 2.0, 4.0, 8.0, 16.0, 32.0], 0.6),
                    ms.shape,
                    1,
                    501,
                    TRACE,
                )
        );
        assert!(ms_four > ms_one);
    }

    #[test]
    fn multidomain_taylor_layout_counts_all_domains() {
        use casa_imaging_deconvolution::{MaskBox, ReconstructionMaskPlan};
        use casa_imaging_model::{
            DirectionCoordinateSpec, DirectionFrame, Projection, SkyDirection,
        };
        let coordinate = DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
            [1.0, 1.0],
            [-1.0e-4, 1.0e-4],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 90.0],
        );
        let single = MinorLayout {
            planes: 1,
            shape: PlaneShape::new(32, 32),
            domains: vec![[32, 32]],
            channels_and_polarizations: (1, 1),
            terms: (2, 3),
            paged: false,
        };
        let two = MinorLayout {
            planes: 2,
            shape: PlaneShape::new(64, 64),
            domains: vec![[32, 32], [64, 64]],
            channels_and_polarizations: (1, 1),
            terms: (2, 3),
            paged: false,
        };
        let taylor = setup(ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.6,
        });
        let single_mask =
            ImageDomainReconstructionMaskPlans::new([ReconstructionMaskPlan::FullPlane {
                coordinate,
            }])
            .expect("single mask");
        let two_masks = ImageDomainReconstructionMaskPlans::new([
            ReconstructionMaskPlan::FullPlane { coordinate },
            ReconstructionMaskPlan::Boxes {
                coordinate,
                boxes: vec![MaskBox::new([10, 10], [19, 19]).expect("box")],
            },
        ])
        .expect("two masks");
        assert!(
            two.result_bytes(&taylor, &two_masks, 5)
                > single.result_bytes(&taylor, &single_mask, 5),
            "result_bytes must charge both Taylor domains"
        );
        assert!(
            run_bytes_for(&two, &two_masks, &taylor, 5, 0, 1)
                > run_bytes_for(&single, &single_mask, &taylor, 5, 0, 1)
        );
    }

    #[test]
    fn heterogeneous_domain_shapes_charge_top_concurrent_planes() {
        use casa_imaging_deconvolution::ReconstructionMaskPlan;
        use casa_imaging_model::{
            DirectionCoordinateSpec, DirectionFrame, Projection, SkyDirection,
        };
        let coordinate = DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
            [1.0, 1.0],
            [-1.0e-4, 1.0e-4],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 90.0],
        );
        let two_masks = ImageDomainReconstructionMaskPlans::new([
            ReconstructionMaskPlan::FullPlane { coordinate },
            ReconstructionMaskPlan::FullPlane { coordinate },
        ])
        .expect("two full-plane masks");
        let taylor = setup(ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0, 5.0],
            small_scale_bias: 0.6,
        });
        let layout = |domains: Vec<[usize; 2]>, channels: usize| {
            let max_edge = domains.iter().map(|d| d[0]).max().unwrap_or(0);
            MinorLayout {
                planes: domains.len() * channels,
                shape: PlaneShape::new(max_edge, max_edge),
                domains,
                channels_and_polarizations: (channels, 1),
                terms: (2, 3),
                paged: false,
            }
        };
        let small_pair = layout(vec![[256, 256], [256, 256]], 1);
        let large_pair = layout(vec![[512, 512], [512, 512]], 1);
        let het_one = layout(vec![[256, 256], [512, 512]], 1);
        let het_two = layout(vec![[256, 256], [512, 512]], 2);
        let large_quad = layout(vec![[512, 512], [512, 512]], 2);

        let prep_small = prepare_bytes_for(&small_pair, &two_masks, &taylor, true, 2);
        let prep_large = prepare_bytes_for(&large_pair, &two_masks, &taylor, true, 2);
        let prep_het_one = prepare_bytes_for(&het_one, &two_masks, &taylor, true, 2);
        assert_eq!(prep_het_one * 2, prep_small + prep_large);

        let run_small = run_bytes_for(&small_pair, &two_masks, &taylor, 5, 0, 2);
        let run_large = run_bytes_for(&large_pair, &two_masks, &taylor, 5, 0, 2);
        let run_het_one = run_bytes_for(&het_one, &two_masks, &taylor, 5, 0, 2);
        assert_eq!(run_het_one * 2, run_small + run_large);

        assert_eq!(
            run_bytes_for(&het_two, &two_masks, &taylor, 5, 0, 2),
            run_bytes_for(&large_quad, &two_masks, &taylor, 5, 0, 2),
            "2 planes per domain with 2 workers may run 2 large planes concurrently"
        );
    }
}
