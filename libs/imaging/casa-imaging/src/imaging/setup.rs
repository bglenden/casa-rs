// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a run's setup decides before its first pass: how many workers its
//! phases use (#737), its imaging weights and its paged cube state.
//!
//! The workers are the most, up to the resource policy's, whose memory fits
//! beside what the run already holds. What grows with them is charged as
//! admission then charges it:
//! - the AW kernel sets' cells per holder;
//! - the imaging-weights pass;
//! - the paged cube state's cache;
//! - the region row-work pass, and the gridding work by anchor row it
//!   keeps (#736);
//! - the first major-cycle pass at one plane per wave, on the region strips
//!   that hold the most of any it may cut from that work;
//! - a minor cycle, or a refresh pass, each beside what the run keeps then:
//!   the normal state and model, the imaging weights it kept, the masks, a
//!   cached Clark refresh, the minor cycle's terms and the record of every
//!   cycle before it. The iteration budget bounds the number of cycles.
//!   Static primary masks share one support. Automatic masks may change
//!   on every refresh (#769).
//! - the pass that writes visibilities, at every plane: the first pass of a
//!   run that does not clean, or else a refresh pass (#778 review).
//!
//! A minor cycle never overlaps the first pass: its masks are admitted, and
//! its work begins, after the pass's wave is released. So it is charged once,
//! beside what the run keeps, not on top of the pass
//! ([`StageCharges::largest`]).
//!
//! The count is chosen once, from those charges, and each phase is then
//! admitted as before. If no count fits the upper bound, one worker
//! attempts the run under the ordinary phase admission checks. The products, whose scratch grows with their lanes,
//! choose their lanes when they start, from their own demand
//! (`native::publish_products`).

use std::path::Path;

use casa_imaging_deconvolution::ImageDomainReconstructionMaskPlans;
use casa_imaging_model::{
    CompiledProblem, ReconstructionBasis, ReconstructionControls, WeightDensityScope,
    WeightingScheme,
};
use casa_imaging_operator::{BandwidthTaper, DensityCellRule, ModeSet, WeightingGeneration};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockShape, BoundedSource, CHUNK_PLACEMENTS, Cancel, CubeDensityRule,
    CubeWeightBacking, CubeWeightStore, MeasuredRowWork, MetalSvdAdmission, Partition, PassDomain,
    WaveDemand, WorkerTeam, density_pass_bytes, needs_row_work, per_field_cube_weight_pass_bytes,
    row_work_pass_bytes, run_density_pass, run_per_field_cube_weight_pass,
};
use casa_imaging_runtime::{
    CoreAllocation, CubeState, HostResources, MinorCycleSetup, MinorLayout, Reservation,
    ResourcePolicy, free_memory,
};

use super::ImagingError;
use super::charts::ChartStitch;
use super::cycle::pass_domains;
use super::measurement::{DomainOperator, density_shape};

/// The workers a run chose and, when fewer than its policy's, why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkerChoice {
    /// The allocation the run uses.
    pub(crate) cores: CoreAllocation,
    /// The policy's allocation, the most the run may use.
    pub(crate) policy: CoreAllocation,
    /// Additional bytes charged for the chosen allocation.
    pub(crate) demand_bytes: u64,
    /// Why `cores` has fewer workers than `policy`; `None` when it has as
    /// many.
    pub(crate) reason: Option<String>,
}

/// The allocation of the most workers, up to `policy`'s, whose `demand`
/// fits in `free` bytes, trying `policy`'s first and then each smaller
/// count; one worker when none fits, which admission then refuses.
pub(super) fn fit_workers<E>(
    policy: CoreAllocation,
    free: u64,
    mut demand: impl FnMut(CoreAllocation) -> Result<u64, E>,
) -> Result<WorkerChoice, E> {
    let gigabytes = |bytes: u64| format!("{:.2} GB", bytes as f64 / 1e9);
    let needed = demand(policy)?;
    let choice = |cores, demand_bytes, reason| WorkerChoice {
        demand_bytes,
        cores,
        policy,
        reason,
    };
    if needed <= free {
        return Ok(choice(policy, needed, None));
    }
    let mut last = needed;
    for workers in (1..policy.workers).rev() {
        let cores = policy.at_most(workers);
        last = demand(cores)?;
        if last <= free {
            let reason = format!(
                "{} workers need {}, {workers} fit {} free",
                policy.workers,
                gigabytes(needed),
                gigabytes(free)
            );
            return Ok(choice(cores, last, Some(reason)));
        }
    }
    let reason = format!(
        "{} workers need {} and no fewer fit {} free",
        policy.workers,
        gigabytes(needed),
        gigabytes(free)
    );
    Ok(choice(
        policy.at_most(1),
        last,
        (policy.workers > 1).then_some(reason),
    ))
}

/// Index of the image domain with strictly largest pixel area (`nx * ny`),
/// breaking ties in favor of the earliest domain (`Main`), matching CASA's
/// `SynthesisImagerVi2::weight` `itsMaxShape`/`itsMaxCoordSys`.
pub(crate) fn weighting_domain_index(problem: &CompiledProblem) -> usize {
    problem
        .geometry()
        .domains()
        .iter()
        .enumerate()
        .fold(
            (0_usize, 0_usize),
            |(best_idx, best_area), (idx, domain)| {
                let [nx, ny] = domain.shape().pixels();
                let area = nx.saturating_mul(ny);
                if area > best_area {
                    (idx, area)
                } else {
                    (best_idx, best_area)
                }
            },
        )
        .0
}

/// The charges of a run's setup and first cycles that grow with its
/// workers, from the operators and source the run has opened.
pub(super) struct SetupDemand<'r> {
    pub(super) problem: &'r CompiledProblem,
    pub(super) domains: &'r [DomainOperator],
    /// Index in `domains` of [`weighting_domain_index`]'s chart.
    pub(super) weight_chart: usize,
    pub(super) stitch: &'r ChartStitch,
    /// The source's largest block.
    pub(super) block: BlockShape,
    pub(super) partition_count: usize,
    pub(super) native_spacing_hz: f64,
    pub(super) backend: BackendChoice,
    /// The initial pass's modes.
    pub(super) modes: ModeSet,
    /// What the initial pass also holds: the model.
    pub(super) model_bytes: u64,
    /// With a start model, what seeding the model holds beside the pass
    /// that seeds it (`StartModel::seeding_bytes`, with its conversion when
    /// the run reseeds); the pass then grids its residual, with the model.
    pub(super) start_model: Option<u64>,
    /// Whether the start model is made physical with the initial pass's
    /// weights and seeds a refresh of its residual (`cycle::seeding`): the
    /// initial pass then has no model, and the refresh pass seeds.
    pub(super) reseeds: bool,
    /// Reseeding and MVC projection can allocate another cube model.
    pub(super) replaces_cube_model: bool,
    /// The modes and model of the pass that writes visibilities, and what
    /// the write holds; it holds every plane.
    pub(super) write: Option<(ModeSet, bool, u64)>,
    pub(super) spill_directory: &'r Path,
    /// Whether the cube state keeps a weight image per plane.
    pub(super) weight_image: bool,
    /// What a minor cycle holds on a team of so many workers, plus its
    /// retained prepared solver cache.
    pub(super) minor: &'r dyn Fn(usize) -> MinorDemand,
    /// What a refresh pass holds beside its own wave; `None` for a run
    /// that does not clean.
    pub(super) refresh: Option<RefreshDemand>,
    /// The imaging weights kept across passes (`<= demand_free / 4`),
    /// reserved once after weighting and promoted lazily on the first
    /// single-wave pass (`cycle::helpers::KeptWeights`).
    pub(super) kept_weights: u64,
    /// What the products hold on one lane
    /// (`PlannedContinuumGeneration::planned_demand`): they run after the
    /// passes, beside the completion they publish.
    pub(super) products: u64,
    /// The source's admitted charge, which the run releases before its
    /// products.
    pub(super) source: u64,
    /// The memory the policy leaves free before the setup's charges.
    pub(super) free: u64,
}

/// What a minor cycle holds beside the run's kept state on a given worker
/// team: its peak over a cycle and any prepared solver PSF cache retained
/// between major cycles.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct MinorDemand {
    /// Peak memory across minor-cycle preparation and solving.
    pub(super) cycle: u64,
    /// Prepared solver PSF products retained between minor cycles.
    pub(super) cached: u64,
}

/// What the run holds beside a refresh pass's own wave, from the layout
/// the first pass forms (#763 review): the minor cycle's masks, the model
/// terms the minor cycle hands the pass, and the record of every minor cycle
/// before it, which the run keeps.
pub(super) struct RefreshDemand {
    /// The latest masks and the ones an automatic mask evolves from.
    pub(super) masks: u64,
    /// The minor cycle's model terms, which its solve admits while it still
    /// holds its own charge and the refresh pass holds until the model
    /// takes them (#778 review).
    pub(super) results: u64,
    /// Upper bound on all retained record payloads for the worker fit.
    pub(super) records: u64,
    /// Payload used to check product feasibility before the first pass.
    pub(super) preflight_records: u64,
}

impl RefreshDemand {
    pub(super) fn cleaning(
        layout: &MinorLayout,
        setup: &MinorCycleSetup,
        masks: &ImageDomainReconstructionMaskPlans,
        iterations: usize,
        controls: ReconstructionControls,
    ) -> Self {
        // Each continuing cycle spends at least one iteration. A cycle
        // spending none ends the run before the budget is exhausted.
        let maximum = controls.max_minor_iterations();
        let limit = controls.maximum_major_cycles();
        let cycles = limit.unwrap_or(maximum).min(maximum).max(1) as u64;
        let dynamic = masks.automatic();
        let single_detail = layout.run_record_detail_bytes(setup, iterations, maximum, 1);
        let detail_cap = super::cycle::RECORD_DETAIL_RAM_CAP.max(single_detail);
        let payload = |count, cap: Option<u64>| {
            let supports = if dynamic { count } else { 1 };
            let detail = layout.run_record_detail_bytes(setup, iterations, maximum, count);
            let detail = cap.map_or(detail, |limit| detail.min(limit));
            detail.saturating_add(layout.record_support_bytes().saturating_mul(supports))
        };
        let records = payload(cycles, Some(detail_cap));
        // Keep the spilled bound for worker selection during cleaning, where
        // `CleanRecordSpool` caps retained detail records in RAM. Preflight
        // products with the unspilled bound because `finish_clean` restores
        // spilled detail records before publication; without an explicit
        // major-cycle limit, the threshold can end CLEAN before cycle 1.
        let preflight_records = payload(if limit.is_none() { 1 } else { cycles }, None);
        Self {
            masks: 2 * layout.mask_bytes(masks) + layout.psf_cache_bytes(),
            results: layout.result_bytes(setup, masks, iterations),
            records,
            preflight_records,
        }
    }
}

impl SetupDemand<'_> {
    /// Record the choice before product preflight can fail. Return the
    /// remaining budget for optional kernel cache expansion.
    pub(super) fn choose_workers(
        &self,
        ceiling: CoreAllocation,
        facet_bytes: u64,
        host: &HostResources,
        policy: &ResourcePolicy,
        chosen: &mut Option<WorkerChoice>,
    ) -> Result<(WorkerChoice, u64), ImagingError> {
        // The fit starts after opening the operators. Include those fixed
        // reservations on both sides to measure from the end of preparation.
        let fixed = facet_bytes
            + self
                .domains
                .iter()
                .map(DomainOperator::retained_kernel_bytes)
                .sum::<u64>();
        let budget = self.free + fixed;
        let choice = fit_workers(ceiling, budget, |cores| {
            self.bytes(cores).map(|bytes| bytes.saturating_add(fixed))
        })?;
        *chosen = Some(choice.clone());
        // The products run after the passes: a run whose products do not
        // fit even on one lane is refused now, not after its passes.
        drop(
            casa_imaging_runtime::OwnerBytes {
                products: self.products_bytes(choice.cores)?,
                ..Default::default()
            }
            .admit(host, policy, "products")?,
        );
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
        let spare = budget.saturating_sub(choice.demand_bytes);
        Ok((choice, spare))
    }

    /// The bytes the run holds at most on `cores`: the kernel sets and the
    /// cube state throughout, beside the imaging-weights pass or, after it,
    /// its density grid with the region row-work pass, and then with the
    /// work and imaging weights it keeps, the first major-cycle pass beside
    /// the model, and after it a minor cycle or a refresh pass beside the
    /// normal state and model and [`RefreshDemand`]
    /// ([`StageCharges::largest`]); or, if more, the products
    /// ([`Self::products_bytes`]).
    pub(super) fn bytes(&self, cores: CoreAllocation) -> Result<u64, ImagingError> {
        let (passes, products) = self.stages(cores, |d| d.records)?;
        Ok(passes.max(products))
    }

    /// Preflight estimate for products beside the run on `cores`, net of the
    /// source's charge, which the run releases before them: the products on
    /// one lane, the completion they publish (the normal state and model,
    /// and a cube's paged state with its cache), and the masks and
    /// minor-cycle records the run keeps. The kernel sets are released with
    /// the passes.
    pub(super) fn products_bytes(&self, cores: CoreAllocation) -> Result<u64, ImagingError> {
        Ok(self.stages(cores, |d| d.preflight_records)?.1)
    }

    fn worst_case_pass_domains(&self, streaming: usize) -> Vec<PassDomain<'_>> {
        pass_domains(self.domains, streaming, self.backend, None)
            .into_iter()
            .map(|domain| match domain.partition {
                Partition::Regions { ref regions, .. } => PassDomain {
                    partition: Partition::regions_widest(domain.operator, regions.len()),
                    ..domain
                },
                Partition::Planes { .. } => domain,
            })
            .collect()
    }

    /// Extra bytes beyond the one-plane minimum needed to keep every plane
    /// resident on `cores` (`0` for single-plane continuum / `mtmfs`).
    pub(super) fn all_planes_extra(&self, cores: CoreAllocation) -> u64 {
        let domains = self.worst_case_pass_domains(cores.streaming_workers);
        let wave = |modes: ModeSet, with_model| WaveDemand {
            domains: &domains,
            modes,
            with_model,
            native_spacing_hz: self.native_spacing_hz,
            workers: cores.streaming_workers,
            backend: self.backend,
            device: (self.backend == BackendChoice::Metal)
                .then_some(crate::default_device_driver() as _),
            block: self.block,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: self.stitch.pass_bytes_per_channel(modes.psf),
        };
        let first = wave(self.modes, self.start_model.is_some() && !self.reseeds);
        let mut extra = first
            .bytes_with_svd(first.planes(), MetalSvdAdmission::None)
            .saturating_sub(first.bytes_with_svd(1, MetalSvdAdmission::None));
        if self.refresh.is_some() {
            let refresh = wave(ModeSet::DATA, true);
            extra = extra.max(
                refresh
                    .bytes_with_svd(refresh.planes(), MetalSvdAdmission::None)
                    .saturating_sub(refresh.bytes_with_svd(1, MetalSvdAdmission::None)),
            );
        }
        extra
    }

    /// Extra bytes needed over non-SVD Metal passes to admit `svd` on `cores`
    /// (`0` on CPU or when `svd22` is ineligible).
    pub(super) fn metal_svd_extra(&self, cores: CoreAllocation, svd: MetalSvdAdmission) -> u64 {
        if self.backend != BackendChoice::Metal || svd == MetalSvdAdmission::None {
            return 0;
        }
        let domains = self.worst_case_pass_domains(cores.streaming_workers);
        let wave = |modes: ModeSet, with_model, writes_predictions| WaveDemand {
            domains: &domains,
            modes,
            with_model,
            native_spacing_hz: self.native_spacing_hz,
            workers: cores.streaming_workers,
            backend: self.backend,
            device: (self.backend == BackendChoice::Metal)
                .then_some(crate::default_device_driver() as _),
            block: self.block,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions,
            stitched_bytes_per_channel: self.stitch.pass_bytes_per_channel(modes.psf),
        };
        let delta = |demand: WaveDemand<'_>| {
            let planes = demand.planes().max(1);
            demand
                .bytes_with_svd(planes, svd)
                .saturating_sub(demand.bytes_with_svd(planes, MetalSvdAdmission::None))
        };
        let mut extra = delta(wave(
            self.modes,
            self.start_model.is_some() && !self.reseeds,
            false,
        ));
        if self.refresh.is_some() {
            extra = extra.max(delta(wave(ModeSet::DATA, true, false)));
        }
        if let Some((modes, with_model, _)) = self.write {
            extra = extra.max(delta(wave(modes, with_model, with_model)));
        }
        extra
    }

    /// Extra bytes `(GridAndModel, GridOnly)` over non-SVD Metal passes on
    /// `cores`, used to hold aside optional `BlockCache` headroom for `svd22`.
    pub(super) fn metal_svd_extras(&self, cores: CoreAllocation) -> (u64, u64) {
        (
            self.metal_svd_extra(cores, MetalSvdAdmission::GridAndModel),
            self.metal_svd_extra(cores, MetalSvdAdmission::GridOnly),
        )
    }

    /// Bytes to hold aside from optional `BlockCache` sizing so Metal `svd22`
    /// (and `FC_SVD22_MODEL` when it fits) remains admitted on 32 GB hosts
    /// while tight explicit budgets cleanly step down without failing.
    pub(super) fn hold_for_metal_svd((full, grid): (u64, u64), available: u64) -> u64 {
        if full == 0 {
            0
        } else if full <= available {
            full
        } else if grid <= available {
            grid
        } else {
            0
        }
    }

    /// [`Self::bytes`]' two parts: the setup and cycles, and the products.
    fn stages(
        &self,
        cores: CoreAllocation,
        product_records: fn(&RefreshDemand) -> u64,
    ) -> Result<(u64, u64), ImagingError> {
        let breakdown = self.breakdown(cores, product_records)?;
        Ok((breakdown.passes, breakdown.products))
    }

    /// Component breakdown of [`SetupDemand`] on `cores`, shared by worker
    /// admission and `synthesisimager.estimatememory`.
    pub(super) fn breakdown(
        &self,
        cores: CoreAllocation,
        product_records: fn(&RefreshDemand) -> u64,
    ) -> Result<StageBreakdown, ImagingError> {
        let streaming = cores.streaming_workers;
        let kernels = self
            .domains
            .iter()
            .map(|domain| domain.pending_kernel_bytes(streaming))
            .sum::<u64>();
        let (weighing, weights, cube_wave) = if let Some(plan) = per_field_cube_plan(
            self.problem,
            &self.domains[self.weight_chart],
            self.block,
            (streaming, self.partition_count),
            (self.spill_directory, self.free.saturating_sub(kernels)),
        )? {
            (plan.pass_bytes, plan.retained_bytes, plan.wave_bytes)
        } else {
            let (weighing, weights) = weights_bytes(
                self.problem,
                &self.domains[self.weight_chart],
                self.block,
                streaming,
            )?;
            (weighing, weights, 0)
        };
        let cube = if matches!(
            self.problem.reconstruction().basis(),
            ReconstructionBasis::ChannelLocal { .. }
        ) {
            cube_cache_bytes(
                self.problem,
                self.spill_directory,
                (cores.workers, self.weight_image, self.replaces_cube_model),
                self.free.saturating_sub(kernels + weights),
            )? as u64
        } else {
            0
        };
        // The first pass cuts its strips from the row work measured before
        // it; no cut holds more than the widest strips (#736).
        let domains = self.worst_case_pass_domains(streaming);
        let wstack_active = self.domains.len() == 1 && self.domains[0].wstack.is_some();
        let (measuring, measured) = if !wstack_active && needs_row_work(&domains) {
            let rows = domains
                .iter()
                .filter(|domain| domain.partition.splits_rows())
                .map(|domain| domain.operator.geometry().grid_shape()[1])
                .sum::<usize>();
            (
                row_work_pass_bytes(&domains, streaming, self.weight_image),
                MeasuredRowWork::kept_bytes(rows, domains.len()),
            )
        } else {
            (0, 0)
        };
        let wave = |modes: ModeSet, with_model| WaveDemand {
            domains: &domains,
            modes,
            with_model,
            native_spacing_hz: self.native_spacing_hz,
            workers: streaming,
            backend: self.backend,
            device: (self.backend == BackendChoice::Metal)
                .then_some(crate::default_device_driver() as _),
            block: self.block,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: self.stitch.pass_bytes_per_channel(modes.psf),
        };
        let refreshing = wave(ModeSet::DATA, true);
        // The pass that seeds holds the seeding beside its wave: the initial
        // pass, or the refresh after it when the run reseeds.
        let seeding = self.start_model.unwrap_or(0);
        let (first_seeding, refresh_seeding) = if self.reseeds {
            (0, seeding)
        } else {
            (seeding, 0)
        };
        let mut first = wave(self.modes, self.start_model.is_some() && !self.reseeds)
            .bytes_with_svd(1, MetalSvdAdmission::None)
            + first_seeding
            + cube_wave;
        let mut refresh =
            refreshing.bytes_with_svd(1, MetalSvdAdmission::None) + refresh_seeding + cube_wave;
        // A run that cleans writes on its last refresh, or on a prediction
        // after it; one that does not, on its first major cycle
        // (`write_pass`), beside the seeding (#970 review). The pass that
        // writes holds every plane (#778 review).
        if let Some((modes, with_model, written)) = self.write {
            let demand = WaveDemand {
                writes_predictions: with_model,
                ..wave(modes, with_model)
            };
            let writing = demand.bytes_with_svd(demand.planes(), MetalSvdAdmission::None)
                + written
                + cube_wave;
            let cleans = self
                .problem
                .reconstruction()
                .controls()
                .max_minor_iterations()
                > 0;
            let beside = if cleans { 0 } else { seeding };
            if self.refresh.is_some() {
                refresh = refresh.max(writing + if self.reseeds { beside } else { 0 });
            } else {
                first = first.max(writing + beside);
            }
        }
        let minor = (self.minor)(cores.workers);
        let mut normal = refreshing.resident_normal_bytes();
        if normal > 0 {
            // Coupled state keeps the domain descriptors and plane metadata
            // alongside the arrays. Channel-local state uses the cube cache.
            let operator = &self.domains[0].operator;
            for domain in self.problem.geometry().domains() {
                normal += casa_imaging_deconvolution::coupled_metadata_bytes(
                    domain.role(),
                    operator.polarization().requested().len(),
                    operator.basis().psf_terms(),
                );
            }
        }
        let stages = StageCharges {
            weighing,
            weights,
            measuring,
            kept: weights + measured + self.kept_weights,
            first_pass: first + self.model_bytes,
            minor: minor.cycle,
            after: self.refresh.as_ref().map(|demand| AfterFirstPass {
                normal,
                model: self.model_bytes,
                cached: minor.cached,
                records: demand.records,
                results: demand.results,
                refresh_pass: demand.masks + refresh,
            }),
        };
        let kept = self.refresh.as_ref().map_or(0, |demand| {
            demand.masks.saturating_add(product_records(demand))
        });
        let products_total = (cube + normal + self.model_bytes)
            .saturating_add(kept)
            .saturating_add(self.products);
        let products = products_total.saturating_sub(self.source);
        Ok(StageBreakdown {
            kernels,
            cube,
            weighing,
            weights,
            first_pass: stages.first_pass,
            passes: (kernels + cube).saturating_add(stages.largest()),
            products,
            products_total,
        })
    }
}

/// Component breakdown of a planned setup on one worker allocation.
#[derive(Clone, Copy, Debug)]
pub(super) struct StageBreakdown {
    pub(super) kernels: u64,
    pub(super) cube: u64,
    pub(super) weighing: u64,
    pub(super) weights: u64,
    pub(super) first_pass: u64,
    pub(super) passes: u64,
    pub(super) products: u64,
    pub(super) products_total: u64,
}

/// The charges of a run's sequential stages beside its kernels and cube
/// state ([`Self::largest`]).
#[derive(Clone, Copy, Debug)]
struct StageCharges {
    /// The imaging-weights pass.
    weighing: u64,
    /// The density grid the weights keep.
    weights: u64,
    /// The region row-work pass.
    measuring: u64,
    /// What the run keeps from the first pass on: the density grid, the
    /// row work and the imaging weights.
    kept: u64,
    /// The first major-cycle pass, its stitched images and the model.
    first_pass: u64,
    /// A minor cycle: its masks and the larger of its two halves (already
    /// including any solver PSF cache it creates or reuses).
    minor: u64,
    /// What follows the first pass in a run that cleans; `None` otherwise.
    after: Option<AfterFirstPass>,
}

/// What a cleaning run holds after its first pass besides
/// [`StageCharges::kept`] and either a minor cycle or a refresh pass.
#[derive(Clone, Copy, Debug)]
struct AfterFirstPass {
    /// The resident normal state.
    normal: u64,
    /// The model.
    model: u64,
    /// Prepared solver PSF products retained across minor cycles (alive during
    /// refresh passes, already included in [`StageCharges::minor`]).
    cached: u64,
    /// The records of the cycles up to the last refresh `nmajor` allows.
    records: u64,
    /// The minor cycle's model terms, which its solve and then the refresh
    /// pass hold.
    results: u64,
    /// A refresh pass, or the one that writes visibilities, with the masks.
    refresh_pass: u64,
}

impl StageCharges {
    /// The largest stage, which is what the run holds at most: the
    /// imaging-weights pass; the density grid beside the row-work pass; the
    /// first pass beside what it keeps; and after it, a minor cycle or a
    /// refresh pass beside the kept charges, the normal state and model, the
    /// records and the minor cycle's model terms (with any retained solver PSF
    /// cache charged beside a refresh pass, not double-counted onto `minor`).
    ///
    /// A minor cycle is charged once, after the first pass. It never runs
    /// during one: its masks are admitted and its work begins once the
    /// pass's wave is released. #763 charged it on top of the first pass
    /// too, which put B3 on one worker where its phases admit three.
    fn largest(&self) -> u64 {
        let after = self.after.map_or(0, |after| {
            (self.kept + after.normal + after.model + after.results)
                .saturating_add(after.records)
                .saturating_add((after.cached + after.refresh_pass).max(self.minor))
        });
        self.weighing
            .max(self.weights + self.measuring)
            .max(self.kept + self.first_pass)
            .max(after)
    }
}

/// Whether `problem` evaluates per-field cube density weights via
/// [`run_per_field_cube_weight_pass`].
pub(super) fn uses_per_field_cube_weights(problem: &CompiledProblem) -> bool {
    problem.weighting().scheme().uses_density()
        && matches!(
            problem.weighting().density_scope(),
            WeightDensityScope::PerFieldAndOutputChannel { .. }
        )
}

/// Admitted memory charges and backing choice for a field-ordered per-field
/// cube density pass (#1085).
pub(super) struct PerFieldCubePlan {
    pub(super) pass_bytes: u64,
    pub(super) retained_bytes: u64,
    pub(super) wave_bytes: u64,
    pub(super) backing: CubeWeightBacking,
    pub(super) max_entries: usize,
}

/// Plan the backing, pass peak, retained charge, and per-wave transient bytes
/// for field-ordered per-field cube density weighting when `problem` uses it.
pub(super) fn per_field_cube_plan(
    problem: &CompiledProblem,
    main: &DomainOperator,
    block: BlockShape,
    (workers, partition_count): (usize, usize),
    (spill_directory, available_bytes): (&Path, u64),
) -> Result<Option<PerFieldCubePlan>, ImagingError> {
    if !uses_per_field_cube_weights(problem) {
        return Ok(None);
    }
    let shape = density_shape(
        problem,
        &problem.geometry().domains()[weighting_domain_index(problem)],
    )?;
    if shape.rule != DensityCellRule::Cube || shape.fields.is_none() {
        return Ok(None);
    }
    let rows: u64 = problem
        .observation()
        .sources()
        .iter()
        .map(|source| source.selection().samples())
        .sum();
    let entries_u64 = rows.saturating_mul(block.channels() as u64);
    let max_entries = usize::try_from(entries_u64).unwrap_or(usize::MAX);
    let in_memory = usize::try_from(entries_u64).is_ok()
        && entries_u64.saturating_mul(4) <= available_bytes / 8
        && per_field_cube_weight_pass_bytes(
            &main.resampler,
            &shape,
            block,
            workers,
            true,
            max_entries,
            partition_count,
        )
        .0 <= available_bytes;
    let (pass_bytes, retained_bytes) = per_field_cube_weight_pass_bytes(
        &main.resampler,
        &shape,
        block,
        workers,
        in_memory,
        max_entries,
        partition_count,
    );
    let backing = if in_memory {
        CubeWeightBacking::InMemory
    } else {
        CubeWeightBacking::Spilled(spill_directory.to_path_buf())
    };
    let wave_bytes = CubeWeightStore::wave_bytes_for(!in_memory, block, workers);
    Ok(Some(PerFieldCubePlan {
        pass_bytes,
        retained_bytes,
        wave_bytes,
        backing,
        max_entries,
    }))
}

/// The imaging weights' density pass on `workers` and the density grid it
/// keeps, in bytes; none for natural and radial weighting, which grid no
/// density.
fn weights_bytes(
    problem: &CompiledProblem,
    main: &DomainOperator,
    block: BlockShape,
    workers: usize,
) -> Result<(u64, u64), ImagingError> {
    if !problem.weighting().scheme().uses_density() {
        return Ok((0, 0));
    }
    let shape = density_shape(
        problem,
        &problem.geometry().domains()[weighting_domain_index(problem)],
    )?;
    Ok((
        density_pass_bytes(&main.resampler, &shape, block, workers),
        shape.bytes(),
    ))
}

/// CASA's imaging weights for the run: the input weights (natural) or the
/// density weights of one traversal on the max-area domain's cells, which every
/// domain shares (`SynthesisImagerVi2::weight`), with the charge of the
/// density grid or stored cube weights kept across passes. The density pass
/// is admitted under the run's `(host, policy)` before it allocates.
pub(crate) fn weighting(
    problem: &CompiledProblem,
    main: &DomainOperator,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    (host, policy, spill_directory, plan_free): (&HostResources, &ResourcePolicy, &Path, u64),
    saved: Option<&crate::synthesis_imager::SavedDensity>,
) -> Result<(WeightingGeneration, Option<CubeWeightStore>, Reservation), ImagingError> {
    let contract = problem.weighting();
    let taper = contract.uv_taper();
    let scheme = contract.scheme();
    match scheme {
        WeightingScheme::Natural => {
            return Ok((
                WeightingGeneration::Natural { taper },
                None,
                Reservation::none(),
            ));
        }
        WeightingScheme::Radial => {
            return Ok((
                WeightingGeneration::Radial { taper },
                None,
                Reservation::none(),
            ));
        }
        _ => {}
    }
    let bandwidth = match scheme {
        WeightingScheme::BriggsBandwidthTaper { .. } => Some(bandwidth_taper(problem)?),
        _ => None,
    };
    let shape = density_shape(
        problem,
        &problem.geometry().domains()[weighting_domain_index(problem)],
    )?;
    if let Some(plan) = per_field_cube_plan(
        problem,
        main,
        source.maximum_block(),
        (team.workers(), source.partition_count()),
        (spill_directory, plan_free),
    )? {
        let mut weights = casa_imaging_runtime::OwnerBytes {
            visibilities: plan.pass_bytes,
            ..Default::default()
        }
        .admit(host, policy, "imaging weights")?;
        let rule = match scheme {
            WeightingScheme::Uniform => CubeDensityRule::Uniform { taper },
            WeightingScheme::Briggs { robust }
            | WeightingScheme::BriggsBandwidthTaper { robust } => CubeDensityRule::Briggs {
                robust,
                bandwidth,
                taper,
            },
            WeightingScheme::BriggsAbsolute { robust, noise_jy } => {
                CubeDensityRule::BriggsAbsolute {
                    robust,
                    noise_jy,
                    taper,
                }
            }
            WeightingScheme::Natural | WeightingScheme::Radial => {
                unreachable!("natural and radial weighting returned above")
            }
        };
        let store = run_per_field_cube_weight_pass(
            &main.operator,
            &main.resampler,
            shape,
            &rule,
            plan.backing,
            plan.max_entries,
            source,
            team,
            cancel,
        )?;
        weights.retain(plan.retained_bytes);
        return Ok((WeightingGeneration::StoredCube, Some(store), weights));
    }
    let (pass, grid) = weights_bytes(problem, main, source.maximum_block(), team.workers())?;
    let mut weights = casa_imaging_runtime::OwnerBytes {
        visibilities: pass,
        ..Default::default()
    }
    .admit(host, policy, "imaging weights")?;
    if let Some(saved) = saved {
        let generation =
            WeightingGeneration::from_saved_density(shape, &saved.pixels, saved.f2, saved.d2)?;
        weights.retain(grid);
        return Ok((generation, None, weights));
    }
    let grid_values =
        run_density_pass(&main.operator, &main.resampler, shape, source, team, cancel)?;
    let weighting = match scheme {
        WeightingScheme::BriggsAbsolute { robust, noise_jy } => {
            WeightingGeneration::absolute_density(grid_values, robust, noise_jy, taper)?
        }
        WeightingScheme::Briggs { robust } | WeightingScheme::BriggsBandwidthTaper { robust } => {
            WeightingGeneration::density_parallel(
                grid_values,
                Some(robust),
                bandwidth,
                taper,
                team.workers(),
            )?
        }
        // Natural and radial weighting returned above, with no density.
        WeightingScheme::Uniform | WeightingScheme::Natural | WeightingScheme::Radial => {
            WeightingGeneration::density(grid_values, None, None, taper)?
        }
    };
    weights.retain(grid);
    Ok((weighting, None, weights))
}

/// CASA `briggsbwtaper`'s fractional bandwidth, from the first and last
/// channels of the image's spectral axis (`SynthesisImagerVi2::weight`).
fn bandwidth_taper(problem: &CompiledProblem) -> Result<BandwidthTaper, ImagingError> {
    let spectral = problem.geometry().spectral();
    let last = spectral.output_channels().saturating_sub(1);
    let (Some(first_hz), Some(last_hz)) = (
        spectral.channel_centre_hz(0),
        spectral.channel_centre_hz(last),
    ) else {
        return Err(ImagingError::Unsupported {
            reason: "the image spectral axis has no channels",
        });
    };
    Ok(BandwidthTaper::from_frequency_range(first_hz, last_hz)?)
}

/// The cache of the paged cube state on `workers`: as large as the whole
/// cube when a quarter of `free` allows, and at least what the workers'
/// planes need. With a weight image (a mosaic cube) each plane keeps its own
/// beside the PSF.
fn cube_cache_bytes(
    problem: &CompiledProblem,
    directory: &Path,
    (workers, weight_image, replaces_model): (usize, bool, bool),
    free: u64,
) -> Result<usize, ImagingError> {
    let target = problem.model_lifecycle().target();
    let domains = target
        .domains()
        .iter()
        .map(|domain| domain.pixels())
        .collect::<Vec<_>>();
    let planes = target.coefficients() * target.polarizations();
    let (minimum, full) = CubeState::cache_limits(
        directory,
        &domains,
        planes,
        weight_image,
        workers,
        replaces_model,
    )?;
    let quarter = usize::try_from(free / 4).unwrap_or(usize::MAX);
    Ok(full.min(minimum.max(quarter)))
}

/// The paged cube state of a channel-local run, its cache admitted as
/// [`cube_cache_bytes`] sizes it from what the policy leaves free, plus the
/// `raised` bytes an automatic AW cell cache took out of the spare the run
/// planned beside this cache: the cells do not shrink the cube's quarter
/// (#719). The state holds the cache's reservation for as long as its
/// storage lives.
pub(super) fn cube_state(
    problem: &CompiledProblem,
    directory: &Path,
    (workers, weight_image, replaces_model): (usize, bool, bool),
    raised: u64,
    host: &HostResources,
    policy: &ResourcePolicy,
) -> Result<CubeState, ImagingError> {
    let cache = cube_cache_bytes(
        problem,
        directory,
        (workers, weight_image, replaces_model),
        free_memory(host, policy).saturating_add(raised),
    )?;
    let reservation = casa_imaging_runtime::OwnerBytes {
        taylor_planes: cache as u64,
        ..Default::default()
    }
    .admit(host, policy, "paged cube state")?;
    let target = problem.model_lifecycle().target();
    let domains = target
        .domains()
        .iter()
        .map(|domain| domain.pixels())
        .collect::<Vec<_>>();
    Ok(CubeState::new(
        directory,
        &domains,
        target.coefficients() * target.polarizations(),
        weight_image,
        reservation,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: CoreAllocation = CoreAllocation {
        workers: 4,
        streaming_workers: 3,
    };

    /// A demand of `per_worker` bytes for each streaming and computing
    /// worker beside 100 fixed bytes.
    fn demand(per_worker: u64) -> impl FnMut(CoreAllocation) -> Result<u64, ()> {
        move |cores: CoreAllocation| {
            Ok(100 + per_worker * (cores.workers + cores.streaming_workers) as u64)
        }
    }

    /// The policy's workers when they fit; otherwise the most that fit,
    /// with a reason naming both counts; one when none does.
    #[test]
    fn the_most_workers_whose_demand_fits_are_chosen() {
        let fits = fit_workers(POLICY, 170, demand(10)).unwrap();
        assert_eq!(fits.demand_bytes, 170);
        assert_eq!((fits.cores, fits.reason), (POLICY, None));

        let two = fit_workers(POLICY, 140, demand(10)).unwrap();
        assert_eq!(two.demand_bytes, 140);
        assert_eq!(two.cores, POLICY.at_most(2));
        assert_eq!(two.policy, POLICY);
        assert_eq!(
            two.reason.as_deref(),
            Some("4 workers need 0.00 GB, 2 fit 0.00 GB free")
        );

        let none = fit_workers(POLICY, 110, demand(10)).unwrap();
        assert_eq!(none.demand_bytes, 120);
        assert_eq!(none.cores, POLICY.at_most(1));
        assert!(none.reason.unwrap().contains("no fewer fit"));

        let one = CoreAllocation {
            workers: 1,
            streaming_workers: 1,
        };
        let alone = fit_workers(one, 0, demand(10)).unwrap();
        assert_eq!(alone.demand_bytes, 120);
        assert_eq!((alone.cores, alone.reason), (one, None));
    }

    /// The counts are tried from the policy's down, and the first that
    /// fits is taken.
    #[test]
    fn counts_are_tried_from_the_policys_down() {
        let mut tried = Vec::new();
        let choice = fit_workers(POLICY, 140, |cores: CoreAllocation| {
            tried.push(cores.workers);
            demand(10)(cores)
        })
        .unwrap();
        assert_eq!(choice.cores.workers, 2);
        assert_eq!(tried, [4, 3, 2]);
    }

    /// A minor cycle is charged once, after the first pass, beside what the
    /// run keeps then, never on top of the first pass: B3's charges on four
    /// workers (MB, rounded), whose minor cycle (3,897) is two thirds of its
    /// first pass (5,952), come to the larger stage, not their sum. B3's
    /// normal state is 4096² cells of two residual terms and three PSF
    /// moments (104 bytes a cell), its record a 4096² mask support, and its
    /// model terms those of 2,001 components of its largest scale's 729
    /// cells on each of two terms, 168 bytes an entry (#778 review); with its
    /// kernels it demands the 8.05 GB its run logs. The minor cycle and the
    /// terms each decide the stage after the first pass; a run that does not
    /// clean charges neither, and a refresh pass larger than the minor cycle
    /// is charged in its place, beside the terms.
    #[test]
    fn a_minor_cycle_is_charged_once_after_the_first_pass() {
        let after = AfterFirstPass {
            normal: 1_745,
            model: 537,
            cached: 0,
            records: 17,
            results: 490,
            refresh_pass: 2_000,
        };
        let b3 = StageCharges {
            weighing: 161,
            weights: 134,
            measuring: 0,
            kept: 176,
            first_pass: 5_952,
            minor: 3_897,
            after: Some(after),
        };
        let following = 176 + 1_745 + 537 + 17 + 490 + 3_897;
        assert!(following > 176 + 5_952, "B3's stage after the first pass");
        assert_eq!(b3.largest(), following);
        assert!(
            b3.largest() < 176 + 5_952 + 3_897,
            "not the pass and the minor cycle"
        );
        // Whatever the first pass, the minor cycle and its terms count.
        let alone = StageCharges {
            first_pass: 1,
            ..b3
        };
        assert_eq!(alone.largest(), following);
        let larger = StageCharges {
            minor: 3_997,
            ..alone
        };
        assert_eq!(larger.largest(), following + 100);
        let termless = StageCharges {
            after: Some(AfterFirstPass {
                results: 0,
                ..after
            }),
            ..alone
        };
        assert_eq!(termless.largest(), following - 490);
        let dirty = StageCharges { after: None, ..b3 };
        assert_eq!(dirty.largest(), 176 + 5_952);
        let refreshing = StageCharges {
            minor: 1,
            first_pass: 1,
            ..b3
        };
        assert_eq!(refreshing.largest(), 176 + 1_745 + 537 + 17 + 490 + 2_000);
        // A cached solver PSF cache is already part of `minor`, and stays
        // resident across a refresh pass without double-counting `minor`.
        let with_cache = StageCharges {
            after: Some(AfterFirstPass {
                cached: 800,
                ..after
            }),
            ..alone
        };
        assert_eq!(with_cache.largest(), following);
        let cache_on_refresh = StageCharges {
            minor: 2_500,
            after: Some(AfterFirstPass {
                cached: 800,
                ..after
            }),
            ..alone
        };
        assert_eq!(
            cache_on_refresh.largest(),
            176 + 1_745 + 537 + 17 + 490 + 800 + 2_000
        );
    }

    /// On a 32 GB host (`ResourcePolicy::Balanced`), `3c75 #39` (`576^2` IQUV
    /// `nterms=2`) and `#54` (`960^2` IQUV `nterms=2`) admit `svd22` +
    /// `FC_SVD22_MODEL` (actual `svd_lo + 32 MiB hi_hash + svd_model`, NOT an
    /// 8 GiB worst-case cap) alongside `WeightCache` and `BlockCache`, while
    /// tight `ResourcePolicy::Explicit` budgets step down cleanly.
    #[test]
    fn metal_svd22_admission_preserves_32gb_3c75_and_steps_down_when_tight() {
        use casa_core::Correlation;
        use casa_imaging_model::PolarizationCoordinate;
        use casa_imaging_operator::{
            Basis, GridGeometry, GridPadding, GridPrecision, ImageExtent, MeasurementOperator,
            PolarizationRouting, RowSpectrum, SpectralResampler, Spheroidal,
        };
        use casa_imaging_runtime::pass::WeightCache;

        let routing = PolarizationRouting::compile(
            &[
                Correlation::RR,
                Correlation::RL,
                Correlation::LR,
                Correlation::LL,
            ],
            &[
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesQ,
                PolarizationCoordinate::StokesU,
                PolarizationCoordinate::StokesV,
            ],
        )
        .expect("routing");
        let basis = Basis::Taylor {
            terms: 2,
            reference_hz: 1.5e9,
        };
        let resampler = SpectralResampler::direct(basis).expect("direct");
        let block = BlockShape {
            rows: 1024,
            spectrum: RowSpectrum {
                channels: 64,
                first_spacing_hz: 1.0e6,
                span_hz: 63.0e6,
            },
            correlations: 4,
            domains: 1,
        };
        // 32 GiB unified-memory M4 host under Balanced policy (75% = 24 GiB).
        let host_32gb = HostResources {
            threads: 10,
            performance_cores: 4,
            available_memory: 32_u64 << 30,
            metal: true,
        };
        let balanced_budget = ResourcePolicy::Balanced.memory(&host_32gb);
        assert_eq!(balanced_budget, 24_u64 << 30);

        for (label, side, max_expected_svd_gib) in [
            ("3c75 #39 (576^2)", 576_usize, 1_u64 << 30),
            ("3c75 #54 (960^2)", 960_usize, 3_u64 << 30),
        ] {
            let geom = GridGeometry::new(
                ImageExtent {
                    shape: [side, side],
                    increment_rad: [-1.0e-5, 1.0e-5],
                    reference_pixel: [side / 2, side / 2],
                },
                GridPadding::None,
            )
            .expect("geom");
            let cf = Spheroidal::new(&geom, &routing);
            let op = MeasurementOperator::new(
                geom,
                basis,
                routing.clone(),
                Box::new(cf),
                GridPrecision::F32,
            );
            let domains = [PassDomain {
                operator: &op,
                resampler: &resampler,
                partition: Partition::Planes { owners: 1 },
            }];
            let mk = |modes, with_model| WaveDemand {
                domains: &domains,
                modes,
                with_model,
                native_spacing_hz: 1.0e6,
                workers: 4,
                backend: BackendChoice::Metal,
                device: Some(crate::default_device_driver()),
                block,
                chunk_placements: CHUNK_PLACEMENTS,
                chunk_sets: 1,
                writes_predictions: false,
                stitched_bytes_per_channel: 0,
            };
            let mc1 = mk(ModeSet::DATA_PSF, false);
            let mc2 = mk(ModeSet::DATA, true);

            let mc1_svd = mc1.bytes_with_svd(1, MetalSvdAdmission::GridAndModel)
                - mc1.bytes_with_svd(1, MetalSvdAdmission::None);
            let mc2_grid = mc2.bytes_with_svd(1, MetalSvdAdmission::GridOnly)
                - mc2.bytes_with_svd(1, MetalSvdAdmission::None);
            let mc2_both = mc2.bytes_with_svd(1, MetalSvdAdmission::GridAndModel)
                - mc2.bytes_with_svd(1, MetalSvdAdmission::None);
            assert!(mc1_svd > 0 && mc2_grid > 0 && mc2_both > mc2_grid);
            assert!(
                mc1_svd < max_expected_svd_gib && mc2_both < max_expected_svd_gib,
                "{label}: actual svd bytes (mc1={mc1_svd}, mc2={mc2_both}) must not reserve 8 GiB cap"
            );

            // Beside a 2 GiB WeightCache + 2 GiB base/minor state, 32 GB Balanced
            // leaves > 16 GiB free, admitting GridAndModel + ample BlockCache.
            let kept_weights = WeightCache::bytes(256_000_000); // ~1 GiB
            let spare_after_base = balanced_budget
                .saturating_sub(kept_weights)
                .saturating_sub(mc1.bytes_with_svd(1, MetalSvdAdmission::None))
                .saturating_sub(mc2.bytes_with_svd(1, MetalSvdAdmission::None));
            let held_for_svd = mc1_svd.max(mc2_both);
            assert!(
                held_for_svd < spare_after_base / 4,
                "{label}: spare={spare_after_base}"
            );
            let remaining_for_cache = spare_after_base - held_for_svd;
            assert!(
                remaining_for_cache > 12_u64 << 30,
                "{label}: expected >12 GiB cache headroom on 32 GB host, got {remaining_for_cache}"
            );
            assert_eq!(
                mc1.plan_metal_svd(1, balanced_budget - kept_weights),
                MetalSvdAdmission::GridAndModel,
                "{label} MC1 must admit GridAndModel on 32 GB"
            );
            assert_eq!(
                mc2.plan_metal_svd(1, balanced_budget - kept_weights),
                MetalSvdAdmission::GridAndModel,
                "{label} MC2 must admit GridAndModel on 32 GB"
            );

            // Tight explicit budgets step down cleanly: GridAndModel -> GridOnly -> None.
            let mc2_both_total = mc2.bytes_with_svd(1, MetalSvdAdmission::GridAndModel);
            let mc2_grid_total = mc2.bytes_with_svd(1, MetalSvdAdmission::GridOnly);
            let mc2_none_total = mc2.bytes_with_svd(1, MetalSvdAdmission::None);
            assert_eq!(
                mc2.plan_metal_svd(1, mc2_both_total),
                MetalSvdAdmission::GridAndModel
            );
            assert_eq!(
                mc2.plan_metal_svd(1, mc2_both_total - 1),
                MetalSvdAdmission::GridOnly
            );
            assert_eq!(
                mc2.plan_metal_svd(1, mc2_grid_total - 1),
                MetalSvdAdmission::None
            );
            assert!(mc2_none_total < mc2_grid_total && mc2_grid_total < mc2_both_total);
        }
    }
}
