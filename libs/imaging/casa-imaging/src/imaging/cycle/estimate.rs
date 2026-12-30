// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only memory planning from the native major-cycle setup demand.

use casa_imaging_deconvolution::{ModelLifecycle, ModelStoragePlan};
use casa_imaging_operator::{Basis, ModeSet};
use casa_imaging_runtime::free_memory;
use casa_imaging_runtime::pass::BoundedSource;

use super::super::ImagingError;
use super::super::charts::{ChartStitch, charts};
use super::super::measurement::{KernelAdmission, native_spacing_hz};
use super::super::observation_source::ObservationSource;
use super::super::setup::{self, MinorDemand, SetupDemand};
use super::helpers::{domain_scales, open_domains, plan_kept_weights, plane_bounds_for};
use super::{ImagingInputs, seeding, write_pass};
use crate::synthesis_imager::MemoryEstimate;

/// Compute the planned peak RAM and component breakdown for `inputs` using
/// the same [`SetupDemand`] model that [`super::run`] uses for worker
/// admission, without allocating grids or running visibility passes.
pub(crate) fn estimate_memory(
    inputs: ImagingInputs<'_>,
    resident_bytes: u64,
    source_bytes: u64,
) -> Result<MemoryEstimate, ImagingError> {
    let problem = inputs.problem;
    let backend = inputs.backend;
    let route = inputs.source;
    let keys = route.keys();
    let (host, policy) = (inputs.host, inputs.policy);
    let ceiling = policy.cores(&host);
    let admission = KernelAdmission {
        host: &host,
        policy: &policy,
        workers: ceiling.streaming_workers,
    };
    let chart_list = charts(problem);
    let weight_domain = setup::weighting_domain_index(problem);
    let weight_chart = chart_list
        .iter()
        .position(|chart| chart.domain == weight_domain)
        .unwrap_or(0);
    let scales = domain_scales(problem, route)?;
    let domains = open_domains(&inputs, &chart_list, &scales, &keys, admission)?;
    let weight_image = domains.iter().any(|domain| domain.weight_image);
    let channel_local = matches!(domains[0].operator.basis(), Basis::ChannelLocal { .. });
    let planes = domains[0].operator.basis().planes();
    let pointing_ramp = domains
        .iter()
        .any(|domain| domain.operator.cf().pointing_ramp());
    let source = ObservationSource::new(
        problem,
        route,
        planes,
        plane_bounds_for(problem, &scales),
        pointing_ramp,
    );
    let stitch = ChartStitch::new(problem, chart_list);
    let facet_weights_bytes = stitch.weight_bytes();
    let retained_kernels: u64 = domains
        .iter()
        .map(super::super::measurement::DomainOperator::retained_kernel_bytes)
        .sum();
    let visibility_write_bytes = inputs
        .visibility_write
        .as_ref()
        .map(super::super::VisibilityWriteTarget::write_charge)
        .transpose()
        .map_err(|error| {
            ImagingError::Pass(casa_imaging_runtime::pass::PassError::VisibilityWrite(
                error,
            ))
        })?
        .map_or(0, super::super::observation_source::WriteCharge::bytes);
    let initial = ModeSet {
        data: true,
        psf: true,
        weight: weight_image,
    };
    let reseed = seeding::reseed_response(inputs.start_model.as_ref(), inputs.image_response);
    let replaces_cube_model = reseed.is_some() || inputs.mvc.is_some();
    let demand_free = free_memory(&host, &policy);
    let kept_plan = plan_kept_weights(
        problem,
        &domains,
        source.maximum_block().channels(),
        demand_free,
    );
    let kept_weights = kept_plan.admitted().map_or(0, |(_, bytes)| bytes);
    let model_bytes = if channel_local {
        0
    } else {
        ModelLifecycle::new(problem, ModelStoragePlan::resident(usize::MAX)?).resident_bytes()
    };
    let minor = |_workers: usize| MinorDemand::default();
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
        model_bytes,
        start_model: inputs.seeding_bytes(reseed.is_some()),
        reseeds: reseed.is_some(),
        replaces_cube_model,
        write: inputs.visibility_write.as_ref().map(|_| {
            let seeded = (inputs.has_model_seed(), reseed.is_some());
            let (modes, with_model) = write_pass(problem, inputs.forms, initial, seeded);
            (modes, with_model, visibility_write_bytes)
        }),
        spill_directory: inputs.spill_directory,
        weight_image,
        minor: &minor,
        refresh: None,
        kept_weights,
        products: inputs.products.0,
        source: inputs.products.1,
        free: demand_free,
    };
    let fixed = facet_weights_bytes.saturating_add(retained_kernels);
    let budget = demand.free.saturating_add(fixed);
    let choice = setup::fit_workers(ceiling, budget, |cores| {
        demand.bytes(cores).map(|bytes| bytes.saturating_add(fixed))
    })?;
    let breakdown = demand.breakdown(choice.cores, |d| d.records)?;
    let pass_stage = resident_bytes
        .saturating_add(source_bytes)
        .saturating_add(fixed)
        .saturating_add(breakdown.passes);
    let product_stage = resident_bytes.saturating_add(breakdown.products_total);
    let peak_bytes = pass_stage.max(product_stage);
    Ok(MemoryEstimate {
        measures_bytes: resident_bytes,
        source_bytes,
        facet_weights_bytes,
        kernels_bytes: retained_kernels.saturating_add(breakdown.kernels),
        weights_pass_bytes: breakdown.weighing,
        weights_retained_bytes: breakdown.weights,
        cube_cache_bytes: breakdown.cube,
        pass_bytes: breakdown.first_pass,
        products_bytes: breakdown.products_total,
        peak_bytes,
        workers: choice.cores.workers,
    })
}
