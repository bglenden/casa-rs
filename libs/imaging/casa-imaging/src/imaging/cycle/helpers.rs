// SPDX-License-Identifier: LGPL-3.0-or-later
//! Helper routines for major-cycle domain setup, masks, write scheduling,
//! and channel-local plane bounds.

use casa_imaging_deconvolution::ImageDomainReconstructionMaskPlans;
use casa_imaging_model::CompiledProblem;
use casa_imaging_operator::{Basis, ModeSet, PlaneRange};
use casa_imaging_runtime::MinorCycleOutcome;
use casa_imaging_runtime::pass::{
    BackendChoice, MeasuredRowWork, Partition, PassDomain, Residency, WeightCache,
};
use casa_imaging_runtime::{HostResources, OwnerBytes, Reservation, ResourcePolicy, free_memory};

use super::super::charts::Chart;
use super::super::measurement::{
    DomainOperator, KernelAdmission, domain_operator, selected_correlations,
};
use super::super::observation_source::{BatchRoute, PlaneBounds};
use super::super::{ImagingError, setup};
use super::{Forms, ImagingInputs};

/// Outcome of sizing the run's kept imaging weights against pre-cache memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeptWeightPlan {
    /// Admit `samples` slots (`bytes` bytes) inside `SetupDemand::kept_weights`.
    Admit { samples: usize, bytes: u64 },
    /// Do not keep weights; `bytes` is `Some` when the problem was eligible
    /// structurally but rejected for size or overflow.
    Skip {
        bytes: Option<u64>,
        limit: u64,
        reason: &'static str,
    },
}

impl KeptWeightPlan {
    pub(super) const fn admitted(&self) -> Option<(usize, u64)> {
        match *self {
            Self::Admit { samples, bytes } => Some((samples, bytes)),
            Self::Skip { .. } => None,
        }
    }
}

/// Lifecycle of the run's kept per-sample imaging weights.
///
/// # Memory counting law
///
/// 1. [`plan_kept_weights`] checks `WeightCache::bytes(samples) <= demand_free / 4`
///    **once** against pre-cache `demand_free`, and reports the bytes into
///    `SetupDemand::kept_weights` so `choose_workers` reserves them in
///    `choice.demand_bytes` before `admit_cache` sizes `BlockCache` from
///    `usable_spare`.
/// 2. Immediately after `setup::weighting` releases its density-pass transient
///    (and before `setup::cube_state` reads `free_memory`),
///    [`reserve_kept_weights`] claims the `Reservation` as [`Self::Reserved`]
///    without zeroing slots.
/// 3. On the first pass, [`resolve_kept_weights`] promotes `Reserved` to
///    `Active` under the already-held charge when `Residency::All` and no
///    `CubeWeightStore` is active—never re-checking post-cache `free_memory`.
///    Otherwise it releases the reservation immediately.
/// 4. Field order drops `cache` before `_charge`.
pub(super) enum KeptWeights {
    /// Reservation held from setup until the first pass decides residency.
    Reserved { samples: usize, charge: Reservation },
    /// Allocated cache held across passes with its reservation.
    Active {
        cache: WeightCache,
        _charge: Reservation,
    },
}

impl KeptWeights {
    pub(super) const fn cache(&self) -> Option<&WeightCache> {
        match self {
            Self::Active { cache, .. } => Some(cache),
            Self::Reserved { .. } => None,
        }
    }
}

/// Decide whether a run keeps imaging weights across passes: one image domain
/// placed directly, via nearest sampling, or through a per-channel cube density
/// grid, `channels` per row, whose slots take at most a quarter of `free`.
pub(super) fn plan_kept_weights(
    problem: &CompiledProblem,
    domains: &[DomainOperator],
    channels: usize,
    free: u64,
) -> KeptWeightPlan {
    let limit = free / 4;
    if setup::uses_per_field_cube_weights(problem) {
        return KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason: "per-field cube weights active",
        };
    }
    if domains.len() != 1 {
        return KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason: "multiple image domains",
        };
    }
    if domains[0].wstack.is_some() {
        return KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason: "W-stacking retains its own weighted sample store",
        };
    }
    let cube_density = problem.weighting().scheme().uses_density()
        && problem.weighting().casa_cube_density_padding().is_some();
    if !domains[0].resampler.is_direct() && !cube_density {
        return KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason: "resampler is neither direct nor cube-density",
        };
    }
    let rows = problem
        .observation()
        .sources()
        .iter()
        .map(|source| source.selection().samples())
        .sum::<u64>();
    let Some(samples) = usize::try_from(rows)
        .ok()
        .and_then(|rows| rows.checked_mul(channels))
    else {
        return KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason: "sample count overflow",
        };
    };
    if samples == 0 {
        return KeptWeightPlan::Skip {
            bytes: Some(0),
            limit,
            reason: "no selected samples",
        };
    }
    let bytes = WeightCache::bytes(samples);
    if bytes <= limit {
        KeptWeightPlan::Admit { samples, bytes }
    } else {
        KeptWeightPlan::Skip {
            bytes: Some(bytes),
            limit,
            reason: "exceeds 1/4 of pre-cache free memory",
        }
    }
}

/// Log the outcome of [`plan_kept_weights`].
pub(super) fn log_kept_weight_plan(plan: &KeptWeightPlan, demand_free: u64) {
    match *plan {
        KeptWeightPlan::Admit { samples, bytes } => tracing::info!(
            samples,
            bytes,
            budget_bytes = demand_free / 4,
            demand_free_bytes = demand_free,
            "kept imaging weights: planned"
        ),
        KeptWeightPlan::Skip {
            bytes: Some(bytes),
            limit,
            reason,
        } => tracing::info!(
            bytes,
            budget_bytes = limit,
            demand_free_bytes = demand_free,
            reason,
            "kept imaging weights: skipped"
        ),
        KeptWeightPlan::Skip {
            bytes: None,
            limit,
            reason,
        } => tracing::debug!(
            budget_bytes = limit,
            demand_free_bytes = demand_free,
            reason,
            "kept imaging weights: ineligible"
        ),
    }
}

/// Claim the pre-planned [`KeptWeights`] reservation right after
/// `setup::weighting` releases its density-pass transient and before
/// `setup::cube_state` sizes its cache from `free_memory`.
pub(super) fn reserve_kept_weights(
    plan: Option<(usize, u64)>,
    has_cube_weights: bool,
    host: &HostResources,
    policy: &ResourcePolicy,
    demand_free: u64,
) -> Option<KeptWeights> {
    let (samples, bytes) = plan?;
    if has_cube_weights {
        tracing::info!(
            samples,
            bytes,
            demand_free_bytes = demand_free,
            reason = "per-field cube weights active",
            "kept imaging weights: dropped"
        );
        return None;
    }
    match (OwnerBytes {
        visibilities: bytes,
        ..Default::default()
    })
    .admit(host, policy, "kept imaging weights")
    {
        Ok(charge) => {
            tracing::info!(
                samples,
                bytes,
                demand_free_bytes = demand_free,
                "kept imaging weights: reserved"
            );
            Some(KeptWeights::Reserved { samples, charge })
        }
        Err(_) => {
            tracing::info!(
                samples,
                bytes,
                demand_free_bytes = demand_free,
                free_bytes = free_memory(host, policy),
                reason = "insufficient free memory after weighting",
                "kept imaging weights: dropped"
            );
            None
        }
    }
}

/// Promote a [`KeptWeights::Reserved`] slot to [`KeptWeights::Active`] on the
/// first single-wave pass without re-checking post-cache `free_memory`, or
/// release its reservation if the pass is waved or uses a `CubeWeightStore`.
pub(super) fn resolve_kept_weights(
    slot: &mut Option<KeptWeights>,
    residency: Residency,
    has_cube_weights: bool,
) {
    if !matches!(slot, Some(KeptWeights::Reserved { .. })) {
        return;
    }
    let Some(KeptWeights::Reserved { samples, charge }) = slot.take() else {
        unreachable!("checked Reserved above");
    };
    if residency == Residency::All && !has_cube_weights {
        let bytes = WeightCache::bytes(samples);
        tracing::info!(samples, bytes, "kept imaging weights: activated");
        *slot = Some(KeptWeights::Active {
            cache: WeightCache::new(samples),
            _charge: charge,
        });
    } else {
        let reason = if has_cube_weights {
            "per-field cube weights active"
        } else {
            "multi-wave pass"
        };
        tracing::info!(
            samples,
            bytes = charge.memory(),
            reason,
            "kept imaging weights: dropped"
        );
    }
}

/// Maximum bytes `BlockCache` may admit from `usable_spare`.
///
/// # Memory counting law
///
/// `usable_spare` is derived from `budget - choice.demand_bytes` after
/// deducting pending kernel caches and `for_residency`. Because
/// `SetupDemand::kept_weights` is already included in `choice.demand_bytes`,
/// `usable_spare * 3 / 4` preserves both the full `WeightCache` reservation
/// and at least one quarter of `usable_spare` as safety margin without the
/// legacy `demand_free / 2` cap that starved tail blocks.
pub(super) const fn cache_headroom_bytes(usable_spare: u64) -> u64 {
    (usable_spare / 4) * 3 + (usable_spare % 4) * 3 / 4
}

/// Keep `cache` across the next major cycle only when its admitted charge fits
/// inside a quarter of `headroom`, fits inside `pass`, and leaves enough bytes
/// across `retained_memory + pass.memory()` to cover `resident` (#497).
pub(super) fn retain_metal_cache(
    cache: casa_imaging_runtime::pass::DevicePassCache<crate::DefaultDeviceDriver>,
    keep: bool,
    pass: &mut Reservation,
    retained_memory: u64,
    resident: u64,
    headroom: u64,
) -> Option<(
    casa_imaging_runtime::pass::DevicePassCache<crate::DefaultDeviceDriver>,
    Reservation,
)> {
    let charge = split_metal_cache_charge(
        keep,
        !cache.is_empty(),
        cache.admitted_bytes(),
        pass,
        retained_memory,
        resident,
        headroom,
    );
    match charge {
        Some(metal_charge) => Some((cache, metal_charge)),
        None => {
            drop(cache);
            None
        }
    }
}

/// Split `needed` bytes from `pass` for a reusable `MetalPassCache` only when
/// it fits inside a quarter of `headroom`, fits inside `pass`, and leaves
/// enough bytes across `retained_memory + pass.memory()` to cover `resident`
/// (#497).
pub(super) fn split_metal_cache_charge(
    keep: bool,
    non_empty: bool,
    needed: u64,
    pass: &mut Reservation,
    retained_memory: u64,
    resident: u64,
    headroom: u64,
) -> Option<Reservation> {
    let total_held = retained_memory + pass.memory();
    if keep
        && non_empty
        && needed > 0
        && needed <= headroom / 4
        && pass.memory() >= needed
        && total_held.saturating_sub(resident) >= needed
    {
        let mut metal_charge = pass.split(needed);
        metal_charge.reassign(OwnerBytes {
            workers: needed,
            ..Default::default()
        });
        Some(metal_charge)
    } else {
        None
    }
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
pub(crate) fn pass_domains<'d>(
    domains: &'d [DomainOperator],
    workers: usize,
    backend: BackendChoice,
    row_work: Option<(&MeasuredRowWork, ModeSet)>,
) -> Vec<PassDomain<'d>> {
    domains
        .iter()
        .enumerate()
        .map(|(index, domain)| PassDomain {
            operator: &domain.operator,
            resampler: &domain.resampler,
            partition: match domain.operator.basis() {
                Basis::ChannelLocal { .. } if backend == BackendChoice::Metal => {
                    // One GPU owner enables `ParallelFor` host record fill,
                    // avoids contending on the single Metal device queue, and
                    // bounds ring memory to one owner while `finish_with` still
                    // transforms planes in parallel across `workers` (#802).
                    Partition::Planes { owners: 1 }
                }
                Basis::ChannelLocal { .. } => Partition::Planes { owners: workers },
                Basis::Constant | Basis::Taylor { .. } if backend == BackendChoice::Metal => {
                    // One GPU owner avoids multiplying grid memory and
                    // contending on the single Metal device queue.
                    Partition::regions(&domain.operator, 1)
                }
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

pub(super) fn domain_scales(
    problem: &CompiledProblem,
    route: &BatchRoute,
) -> Result<Vec<f64>, ImagingError> {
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

pub(super) fn open_domains(
    inputs: &ImagingInputs<'_>,
    charts: &[Chart],
    domain_scales: &[f64],
    keys: &super::super::observation_source::StoreKeys,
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
pub(super) fn next_masks(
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
pub(super) const fn initial_modes(weight_image: bool) -> ModeSet {
    ModeSet {
        data: true,
        psf: true,
        weight: weight_image,
    }
}

/// The modes of the pass that writes visibilities, and whether it has a
/// model: the initial pass, of modes `initial`, without cleaning, with the
/// model when it was `seeded` from a start model; a residual refresh after
/// cleaning, after the initial pass of a run that `reseeds` ([`super::seeding`]),
/// or after a run's PSF or residual was read ([`super::continuation`]).
pub(super) fn write_pass(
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
pub(super) fn writes_initially(problem: &CompiledProblem, forms: Forms) -> bool {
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

pub(super) fn plane_bounds_for(
    problem: &CompiledProblem,
    domain_scales: &[f64],
) -> Option<PlaneBounds> {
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

#[cfg(test)]
mod tests {
    use super::*;

    const GB: u64 = 1_000_000_000;
    // Process-global reservation tracking is shared across parallel unit tests.
    static RESERVATION_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn kept_weights_survive_post_cache_free_drop() {
        let _guard = RESERVATION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let host = HostResources {
            threads: 8,
            performance_cores: 4,
            available_memory: 100 * GB,
            metal: true,
        };
        let policy = ResourcePolicy::Explicit {
            workers: 4,
            memory: 12 * GB,
        };
        let demand_free = free_memory(&host, &policy);
        let samples = 1024usize;
        // mg0414 #55-scale weight cache: 1.962 GB (fits demand_free / 4, exceeds / 8).
        let bytes = 1_962_000_000u64;
        assert!(bytes <= demand_free / 4);
        assert!(bytes > demand_free / 8);

        // Simulate BlockCache consuming 7.44 GB (usable_spare * 3 / 4 on 3c75 #60-like headroom).
        // Post-cache free drops far below bytes * 4 and bytes * 8.
        let _block_cache = OwnerBytes {
            visibilities: 7_440_000_000,
            ..Default::default()
        }
        .admit(&host, &policy, "simulated block cache")
        .unwrap();
        let post_cache_free = free_memory(&host, &policy);
        assert!(bytes > post_cache_free / 4);

        let mut slot =
            reserve_kept_weights(Some((samples, bytes)), false, &host, &policy, demand_free);
        assert!(matches!(slot, Some(KeptWeights::Reserved { .. })));

        // Even if remaining free drops below bytes * 4 after pass admission,
        // promoting Reserved -> Active must succeed without re-checking free_memory.
        let _pass_charge = OwnerBytes {
            scratch: 2_000_000_000,
            ..Default::default()
        }
        .admit(&host, &policy, "simulated pass")
        .unwrap();
        assert!(free_memory(&host, &policy) < bytes);

        resolve_kept_weights(&mut slot, Residency::All, false);
        assert!(slot.as_ref().and_then(KeptWeights::cache).is_some());
        // Calling resolve_kept_weights again on later major cycles must keep Active alive.
        resolve_kept_weights(&mut slot, Residency::All, false);
        assert!(slot.as_ref().and_then(KeptWeights::cache).is_some());
    }

    #[test]
    fn kept_weights_release_on_waves_or_cube_weights() {
        let _guard = RESERVATION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let host = HostResources {
            threads: 8,
            performance_cores: 4,
            available_memory: 100 * GB,
            metal: true,
        };
        let policy = ResourcePolicy::Explicit {
            workers: 4,
            memory: 10 * GB,
        };
        let free_before = free_memory(&host, &policy);
        let bytes = 1_155_000_000u64;

        let mut waved = reserve_kept_weights(Some((64, bytes)), false, &host, &policy, free_before);
        assert_eq!(free_memory(&host, &policy), free_before - bytes);
        resolve_kept_weights(&mut waved, Residency::Waves { planes_per_wave: 8 }, false);
        assert!(waved.is_none());
        assert_eq!(free_memory(&host, &policy), free_before);

        let skipped = reserve_kept_weights(Some((64, bytes)), true, &host, &policy, free_before);
        assert!(skipped.is_none());
        assert_eq!(free_memory(&host, &policy), free_before);

        let mut late_cube =
            reserve_kept_weights(Some((64, bytes)), false, &host, &policy, free_before);
        resolve_kept_weights(&mut late_cube, Residency::All, true);
        assert!(late_cube.is_none());
        assert_eq!(free_memory(&host, &policy), free_before);
    }

    #[test]
    fn cache_headroom_uses_three_quarters_of_usable_spare() {
        // 3c75 #60 numbers from #416: demand_free = 12.24 GB, usable_spare = 9.92 GB.
        let demand_free = 12_240_000_000u64;
        let usable_spare = 9_920_000_000u64;
        let headroom = cache_headroom_bytes(usable_spare);
        assert_eq!(headroom, 7_440_000_000);
        assert!(headroom > demand_free / 2);

        // Overflow-safe exact 3/4 rounding for boundary values.
        assert_eq!(cache_headroom_bytes(0), 0);
        assert_eq!(cache_headroom_bytes(3), 2);
        assert_eq!(cache_headroom_bytes(4), 3);
        assert_eq!(
            cache_headroom_bytes(u64::MAX),
            ((u64::MAX / 4) * 3) + ((u64::MAX % 4) * 3 / 4)
        );
    }

    fn synth_cube_iquv_ms(root: &std::path::Path) -> std::path::PathBuf {
        let ms = root.join("cube_iquv.ms");
        let mut antennas = casa_simulation::synthetic::tutorial_vla_a_antennas();
        antennas.truncate(10);
        let mut syn = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
            root.join("unused.fits"),
            &ms,
            antennas,
        );
        syn.telescope_name = "VLA".to_string();
        syn.duration_seconds = 120.0;
        syn.integration_seconds = 60.0;
        syn.polarization_setup = casa_simulation::synthetic::PolarizationSetup::new(
            casa_simulation::synthetic::PolarizationBasis::Circular,
            4,
        )
        .unwrap();
        syn.spectral_windows = (0..8)
            .map(|w| casa_simulation::synthetic::SpectralSetup {
                name: format!("spw-{w}"),
                start_frequency_hz: 2.5e9 + w as f64 * 128.0e6,
                channel_width_hz: 2.0e6,
                channel_count: 64,
            })
            .collect();
        let cell_rad = (3.4_f64 / 3600.0).to_radians();
        syn.model = Some(casa_simulation::synthetic::SkyModel::AnalyticComponents {
            path: None,
            schema_version: Some(1),
            name: Some("iquv".to_string()),
            components: vec![casa_simulation::synthetic::AnalyticComponent::Point {
                name: Some("p".to_string()),
                l_rad: -5.0 * cell_rad,
                m_rad: 5.0 * cell_rad,
                spectrum: casa_simulation::synthetic::AnalyticSpectrum {
                    flux_jy: 1.0,
                    spectral_index: -0.5,
                    reference_frequency_hz: Some(3.0e9),
                    line_peak_jy: 0.0,
                    line_center_fraction: 0.5,
                    line_sigma_fraction: 0.1,
                    absorption_peak_jy: 0.0,
                    absorption_center_fraction: 0.5,
                    absorption_sigma_fraction: 0.1,
                },
            }],
        });
        casa_simulation::synthetic::generate(&syn).expect("synthesise 3C75-like MS");
        ms
    }

    #[test]
    fn cube_linear_briggs_iquv_metal_uses_iquv_fast() {
        use std::sync::{Arc, Mutex};
        use tracing::Subscriber;
        use tracing::field::{Field, Visit};

        #[derive(Clone, Default)]
        struct Capture(Arc<Mutex<Vec<String>>>);

        struct LineVisit(String);
        impl Visit for LineVisit {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!(" {}={value:?}", field.name()));
            }
            fn record_u64(&mut self, field: &Field, value: u64) {
                self.0.push_str(&format!(" {}={value}", field.name()));
            }
            fn record_i64(&mut self, field: &Field, value: i64) {
                self.0.push_str(&format!(" {}={value}", field.name()));
            }
        }
        impl Subscriber for Capture {
            fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
                *meta.level() <= tracing::Level::INFO
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
                tracing::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut v = LineVisit(String::new());
                event.record(&mut v);
                if v.0.contains("placement path counts") || v.0.contains("kept imaging weights") {
                    self.0.lock().unwrap().push(v.0);
                }
            }
            fn enter(&self, _: &tracing::Id) {}
            fn exit(&self, _: &tracing::Id) {}
        }

        if !casa_imaging_metal::available() {
            return;
        }
        let _guard = RESERVATION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().expect("tempdir");
        let ms = synth_cube_iquv_ms(root.path());
        let req = crate::counting_heap::request(serde_json::json!({
            "vis": ms,
            "imagename": root.path().join("cube_iquv"),
            "imsize": 128,
            "cell": "3.4arcsec",
            "stokes": "IQUV",
            "specmode": "cube",
            "nchan": -1,
            "width": 64,
            "outframe": "LSRK",
            "interpolation": "linear",
            "gridder": "standard",
            "mosweight": true,
            "pblimit": -0.0001,
            "normtype": "flatnoise",
            "deconvolver": "multiscale",
            "scales": [0, 6],
            "nterms": 1,
            "weighting": "briggs",
            "robust": 0.5,
            "niter": 20,
            "cycleniter": 2,
            "cyclefactor": 1.0,
            "savemodel": "none",
            "calcres": true,
            "calcpsf": true,
            "backend": "gpu",
        }));
        let ctx = crate::RunContext {
            host: HostResources {
                threads: 4,
                performance_cores: 4,
                available_memory: 16 * GB,
                metal: true,
            },
            ..crate::counting_heap::context(ResourcePolicy::Explicit {
                workers: 4,
                memory: 8 * GB,
            })
        };
        let capture = Capture::default();
        let outcome = tracing::subscriber::with_default(capture.clone(), || {
            crate::execute(&req, ctx).expect("execute")
        });
        let lines = capture.0.lock().unwrap().clone();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("kept imaging weights: activated"))
                .count(),
            1,
            "expected one kept-weights activation: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .all(|line| !line.contains("kept imaging weights: dropped")),
            "kept weights must not be dropped across major cycles: {lines:?}"
        );
        let counts: Vec<&str> = lines
            .iter()
            .filter(|line| line.contains("placement path counts"))
            .map(String::as_str)
            .collect();
        assert!(
            counts.len() >= 2,
            "expected MC1 + MC2+ placement logs: {lines:?}"
        );
        for line in &counts[1..] {
            let field = |name: &str| -> u64 {
                line.split_whitespace()
                    .find_map(|tok| tok.strip_prefix(&format!("{name}=")))
                    .unwrap_or_else(|| panic!("missing {name} in {line}"))
                    .parse()
                    .unwrap()
            };
            assert!(field("iquv_fast") > 0, "expected iquv_fast > 0: {line}");
            assert!(
                field("iquv_fast_rows") > 0,
                "expected iquv_fast_rows > 0: {line}"
            );
            assert_eq!(
                field("fallback_no_stored"),
                0,
                "expected fallback_no_stored == 0: {line}"
            );
            assert_eq!(
                field("linear_fallback_rows"),
                0,
                "expected linear_fallback_rows == 0: {line}"
            );
        }
        assert!(
            outcome.major_cycle_count >= 2,
            "mc={}",
            outcome.major_cycle_count
        );
    }

    #[test]
    fn retain_metal_cache_guard_never_drops_below_resident() {
        let host = crate::detect_host().expect("host");
        let policy = ResourcePolicy::Balanced;
        let admit_bytes = |bytes: u64| {
            OwnerBytes {
                scratch: bytes,
                ..Default::default()
            }
            .admit(&host, &policy, "retain test")
            .expect("admit")
        };

        let mut retained = admit_bytes(100);
        let mut pass = admit_bytes(400);
        let resident = 350;
        let needed = 200;
        let headroom = 10_000;
        let kept = split_metal_cache_charge(
            true,
            true,
            needed,
            &mut pass,
            retained.memory(),
            resident,
            headroom,
        );
        assert!(
            kept.is_none(),
            "must drop cache instead of dipping below resident"
        );
        retained.join(pass);
        assert!(retained.memory() >= resident);
        drop(retained);

        let mut retained = admit_bytes(100);
        let mut pass = admit_bytes(400);
        let resident = 300;
        let needed = 200;
        let kept = split_metal_cache_charge(
            true,
            true,
            needed,
            &mut pass,
            retained.memory(),
            resident,
            headroom,
        )
        .expect("cache should be retained when spare covers needed");
        assert_eq!(kept.memory(), needed);
        retained.join(pass);
        assert_eq!(retained.memory(), resident);
        drop((kept, retained));

        let mut retained = admit_bytes(50);
        let mut pass = admit_bytes(200);
        let resident = 400;
        let needed = 100;
        let kept = split_metal_cache_charge(
            true,
            true,
            needed,
            &mut pass,
            retained.memory(),
            resident,
            headroom,
        );
        assert!(kept.is_none());
        retained.join(pass);
        assert_eq!(retained.memory(), 250);
        drop(retained);
    }
}
