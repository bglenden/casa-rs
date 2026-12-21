// SPDX-License-Identifier: LGPL-3.0-or-later
//! Helper routines for major-cycle domain setup, masks, write scheduling,
//! and channel-local plane bounds.

use casa_imaging_deconvolution::ImageDomainReconstructionMaskPlans;
use casa_imaging_model::CompiledProblem;
use casa_imaging_operator::{Basis, ModeSet, PlaneRange};
use casa_imaging_runtime::MinorCycleOutcome;
use casa_imaging_runtime::pass::{
    BackendChoice, MeasuredRowWork, Partition, PassDomain, WeightCache,
};

use super::super::charts::Chart;
use super::super::measurement::{
    DomainOperator, KernelAdmission, domain_operator, selected_correlations,
};
use super::super::observation_source::{BatchRoute, PlaneBounds};
use super::super::{ImagingError, setup};
use super::{Forms, ImagingInputs};

/// The samples and bytes of the imaging weights a run keeps across its
/// passes: one image domain placed directly or through a per-channel cube
/// density grid, `channels` per row, whose slots take at most an eighth of
/// `free`; `None` when the run weighs every pass instead.
pub(super) fn kept_weight_bytes(
    problem: &CompiledProblem,
    domains: &[DomainOperator],
    channels: usize,
    free: u64,
) -> Option<(usize, u64)> {
    if setup::uses_per_field_cube_weights(problem) || domains.len() != 1 {
        return None;
    }
    let cube_density = problem.weighting().scheme().uses_density()
        && problem.weighting().casa_cube_density_padding().is_some();
    if !domains[0].resampler.is_direct() && !cube_density {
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
    (bytes <= free / 8).then_some((samples, bytes))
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
