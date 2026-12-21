// SPDX-License-Identifier: LGPL-3.0-or-later
//! The shared minor/major cleaning loop.

use std::sync::Arc;

use casa_imaging_deconvolution::CycleControls;

use super::*;
use crate::NativeMinorCycleStopReason;

mod mvc;
pub(super) use mvc::MvcState;
mod record_spool;
use record_spool::CleanRecordSpool;
pub(in crate::imaging) use record_spool::RECORD_DETAIL_RAM_CAP;

pub(super) struct CleanInputs<'a> {
    pub(super) run: Run<'a>,
    pub(super) outcome: ImagingOutcome,
    pub(super) mvc: Option<MvcState<'a>>,
    pub(super) controls: casa_imaging_model::ReconstructionControls,
    pub(super) setup: MinorCycleSetup<'a>,
    pub(super) mask_plans: ImageDomainReconstructionMaskPlans,
    pub(super) cancel: Cancel,
    pub(super) diagnostics: Diagnostics,
}

pub(super) fn run(
    inputs: CleanInputs<'_>,
    summary: &mut RunSummary,
) -> Result<ImagingOutcome, ImagingError> {
    let CleanInputs {
        mut run,
        mut outcome,
        mut mvc,
        controls,
        mut setup,
        mut mask_plans,
        cancel,
        diagnostics,
    } = inputs;
    setup.saved_weighted_residual = run
        .existing
        .as_ref()
        .is_some_and(ExistingProducts::residual_in_image_units);
    let positive_cutoff = setup.residual_pixel_mask;
    let (read_after_refresh, use_formed_mask) =
        restart_mask_refresh(&run, &mut setup, mvc.is_some());
    let mut controller = Controller::new(&controls);
    let mut cache = if run.single_dish.is_some() {
        PsfCache::for_reused_single_psf()
    } else {
        psf_cache(!run.forms.psf, &outcome.scientific)
    };
    // What outlives each minor cycle until the run stops cleaning: the masks it
    // forms (the latest, and the one an automatic mask evolves from, every
    // holder sharing a generation's support), the PSF summaries it measures, and
    // the prepared solver PSF products kept in `cache` (charged separately in
    // `solver_cache_charge` and dropped before products).
    let mut held = Reservation::none();
    let mut detail_held = Reservation::none();
    let mut record_spool = CleanRecordSpool::new(run.spill_directory);
    let mut solver_cache_charge = Reservation::none();
    // tclean skips the major cycle after a minor cycle that cleans nothing,
    // updates the mask and still asks `hasConverged` for the stop it reports.
    let mut cleaned_nothing = false;
    loop {
        let ordinal = outcome.minor_cycles.len() + 1;
        let name = format!("minor-cycle preparation {ordinal}");
        // A plane preparation keeps for the solve stays charged until the
        // solve, which the minor cycle's charge then leaves out; the solve
        // drops the plane, and the charge goes with the minor cycle.
        let (prepared, kept, saved_mask_charge) =
            run_phase(name, &cancel, diagnostics, summary, || {
                if ordinal == 1 {
                    held = run.admit(
                        "reconstruction masks",
                        2 * mask_bytes(&outcome.scientific, &mask_plans)
                            + psf_cache_bytes(&outcome.scientific)
                            + std::mem::size_of_val(outcome.plane_rows.start_model_flux.as_slice())
                                as u64,
                    )?;
                }
                let mut preparing = run.admit(
                    "minor-cycle preparation",
                    prepare_bytes(
                        &outcome.scientific,
                        &mask_plans,
                        &setup,
                        &cache,
                        run.teams.compute().workers(),
                    ),
                )?;
                let refreshed = outcome.major_cycle_count > 0;
                let (saved_masks, saved_mask_charge) = read_saved_masks(
                    &run,
                    mvc.as_ref(),
                    refreshed,
                    (read_after_refresh, positive_cutoff),
                    outcome.scientific.normal_state().slab().total_channels(),
                )?;
                let prepared = prepare_minor_cycle_with_residual_masks(
                    &outcome.scientific,
                    &mask_plans,
                    &setup,
                    &mut cache,
                    run.teams.compute(),
                    saved_masks,
                    mvc.as_ref().map(MvcState::mask_beam),
                )?;
                let kept = preparing.split(prepared.retained_bytes());
                Ok::<_, ImagingError>((prepared, kept, saved_mask_charge))
            })?;
        let statistics = prepared.statistics;
        // CASA's summary uses the final initminorcycle statistics, including
        // a convergence check that stops before another minor cycle executes.
        outcome.final_residual_statistics = Some(statistics);
        if diagnostics.science_trace {
            trace::residual(outcome.major_cycle_count, &statistics);
        }
        let stop = controller.clean_complete(&statistics);
        if let Some(stop) = stop {
            tracing::info!("imaging stopped: {stop:?} (stopcode {})", stop.code());
        }
        if cleaned_nothing {
            outcome.stop = stop;
            outcome.masks = Some(ReconstructionMaskSet::Domains(prepared.masks().clone()));
            break;
        }
        if stop.is_some() {
            outcome.stop = stop;
            outcome
                .masks
                .get_or_insert_with(|| ReconstructionMaskSet::Domains(prepared.masks().clone()));
            break;
        }
        let cycle_controls = controller.cycle_controls(&statistics);
        if diagnostics.science_trace {
            trace::cycle_controls(ordinal, &cycle_controls);
        }
        let started = Instant::now();
        let name = format!("minor cycle {ordinal}");
        let (minor, next_plans) = run_phase(name, &cancel, diagnostics, summary, || {
            let cached = cache.solver_cache_bytes();
            let needed = run_bytes(
                &outcome.scientific,
                &mask_plans,
                &setup,
                &cycle_controls,
                &cache,
                run.teams.compute().workers(),
            )
            .saturating_sub(prepared.retained_bytes());
            if casa_imaging_runtime::free_memory(&run.host, &run.policy) < needed {
                run.drop_metal_cache();
            }
            let mut solving = run.admit("minor cycle", needed)?;
            let minor = run_minor_cycle(
                prepared,
                &outcome.scientific,
                &setup,
                &cycle_controls,
                &mut cache,
                run.teams.compute(),
                (&run.host, &run.policy),
            )?;
            reconcile_solver_cache(&cache, cached, &mut solver_cache_charge, &mut solving);
            let plans = next_masks(
                &mask_plans,
                &minor,
                ordinal,
                cycle_controls.threshold_reached,
            )?;
            Ok::<_, ImagingError>((minor, plans))
        })?;
        drop((kept, saved_mask_charge));
        mask_plans = next_plans;
        let global_threshold = controls
            .threshold_jy_per_beam()
            .max(statistics.nsigma_threshold);
        let cycle = record_minor_cycle(
            &run,
            &mut outcome,
            &mut controller,
            (&mut held, &mut detail_held, &mut record_spool),
            (&minor, &cycle_controls, global_threshold, started),
        )?;
        summary.minor_cycles = cycle;
        summary.minor_iterations = outcome.total_minor_iterations;
        if diagnostics.science_trace {
            trace::minor_cycle(&outcome.minor_cycles[cycle - 1]);
        }
        let last = controller.budget_spent() || controller.last_cycle(&statistics);
        if minor.summary.iterations == 0 {
            cleaned_nothing = true;
            continue;
        }
        let name = format!("major cycle {}", outcome.major_cycle_count + 1);
        let scientific = outcome.scientific;
        let major = run_phase(name, &cancel, diagnostics, summary, || {
            if let Some(state) = mvc.as_mut() {
                Ok(Major {
                    completion: state.refresh(
                        &mut run,
                        scientific,
                        (minor.terms, minor.dense, minor.results),
                        last,
                    )?,
                    visibility: None,
                })
            } else {
                run.refresh(
                    scientific,
                    (minor.terms, minor.dense, minor.results),
                    last,
                    outcome.major_cycle_count == 0,
                )
            }
        })?;
        setup.saved_weighted_residual = false;
        setup.residual_pixel_mask = use_formed_mask;
        controller.end_major_cycle();
        outcome.scientific = major.completion;
        outcome.visibility_products = major.visibility;
        outcome.major_cycle_count += 1;
    }
    drop((cache, solver_cache_charge));
    finish_clean(
        &mut run,
        outcome,
        mvc,
        (held, detail_held, record_spool),
        &cancel,
        diagnostics,
        summary,
    )
}

fn record_minor_cycle(
    run: &Run<'_>,
    outcome: &mut ImagingOutcome,
    controller: &mut Controller,
    (held, detail_held, record_spool): (&mut Reservation, &mut Reservation, &mut CleanRecordSpool),
    (minor, cycle_controls, global_threshold, started): (
        &MinorCycleOutcome,
        &CycleControls,
        f64,
        Instant,
    ),
) -> Result<usize, ImagingError> {
    let support = primary_plane(minor);
    let shared = outcome.minor_cycles.last().and_then(|prior| {
        (prior.mask_support.as_ref() == support).then(|| Arc::clone(&prior.mask_support))
    });
    let (support_bytes, detail_bytes) = record_bytes(minor, shared.is_none());
    record_spool.spill_if_needed(outcome, detail_held, detail_bytes)?;
    held.join(run.admit("minor-cycle mask record", support_bytes)?);
    detail_held.join(run.admit("minor-cycle detail record", detail_bytes)?);
    Ok(account_minor_cycle(
        outcome,
        controller,
        minor,
        cycle_controls,
        global_threshold,
        started,
        shared.unwrap_or_else(|| Arc::from(support)),
    ))
}

fn reconcile_solver_cache(
    cache: &PsfCache,
    before: u64,
    charge: &mut Reservation,
    solving: &mut Reservation,
) {
    let after = cache.solver_cache_bytes();
    if after > before {
        charge.join(solving.split(after - before));
    } else if after < before {
        drop(charge.split(before - after));
    }
}

fn finish_clean(
    run: &mut Run<'_>,
    mut outcome: ImagingOutcome,
    mvc: Option<MvcState>,
    (mut held, detail_held, record_spool): (Reservation, Reservation, CleanRecordSpool),
    cancel: &Cancel,
    diagnostics: Diagnostics,
    summary: &mut RunSummary,
) -> Result<ImagingOutcome, ImagingError> {
    summary.stop = outcome.stop;
    if let Some(state) = mvc {
        let (cube, taylor) = state.finish(outcome.scientific);
        outcome.scientific = cube;
        outcome.mvc_taylor = Some(taylor);
    }
    if run.visibility_write.is_some() && outcome.visibility_products.is_none() {
        outcome = run_phase("model prediction", cancel, diagnostics, summary, || {
            predict_final_model(run, outcome)
        })?;
    }
    if record_spool.spilled_bytes() > 0 {
        held.join(run.admit("spilled minor-cycle records", record_spool.spilled_bytes())?);
        record_spool.restore(&mut outcome)?;
    }
    outcome.planes_per_wave = run.planes_per_wave;
    outcome.retained = std::mem::replace(&mut run.retained, Reservation::none());
    outcome.retained.join(held);
    outcome.retained.join(detail_held);
    Ok(outcome)
}

fn psf_cache(image_psf: bool, scientific: &MajorCycleCompletion) -> PsfCache {
    if image_psf
        && scientific.normal_state().basis() != casa_imaging_deconvolution::NormalBasis::Taylor
    {
        PsfCache::for_reused_single_psf()
    } else {
        PsfCache::default()
    }
}

/// Measure the saved residual with its own mask at the first boundary.
fn restart_mask_refresh(run: &Run<'_>, setup: &mut MinorCycleSetup<'_>, mvc: bool) -> (bool, bool) {
    let positive_cutoff = setup.residual_pixel_mask;
    let saved = run.existing.as_ref();
    let mosaic = saved.is_some_and(ExistingProducts::reads_mosaic_residual);
    let cube = saved.is_some_and(ExistingProducts::reads_mosaic_cube_residual);
    let outliers = !run.forms.residual && !run.outlier_products.is_empty();
    if mosaic || outliers || mvc && !run.forms.residual {
        setup.residual_pixel_mask = false;
    }
    if cube {
        // Positive cutoff copies the new PB's mask when the PSF pass
        // formed it. Otherwise the controller reads a persisted mask.
        let uses_new_pb =
            positive_cutoff && saved.is_some_and(|saved| saved.mosaic_beam().is_none());
        (!uses_new_pb, uses_new_pb)
    } else {
        (
            (mosaic && positive_cutoff) || outliers,
            positive_cutoff && (!outliers || run.forms.psf),
        )
    }
}

/// CASA's pixel mask determines the peak independently of CLEAN support.
/// A positive cutoff copies a saved PB mask after a cube major cycle, or
/// to a previously unmasked residual after a continuum major cycle.
fn read_saved_masks(
    run: &Run<'_>,
    mvc: Option<&MvcState<'_>>,
    refreshed: bool,
    (keep_after_refresh, positive_cutoff): (bool, bool),
    channels: usize,
) -> Result<
    (
        Vec<Option<casa_imaging_deconvolution::Support>>,
        Reservation,
    ),
    ImagingError,
> {
    if refreshed && !keep_after_refresh {
        return Ok((Vec::new(), Reservation::none()));
    }
    let Some(main) = mvc
        .and_then(MvcState::saved_taylor)
        .or(run.existing.as_ref())
    else {
        return Ok((Vec::new(), Reservation::none()));
    };
    if main.saved_residual_mask_bytes().is_none() {
        return Ok((Vec::new(), Reservation::none()));
    }
    let count = (1 + run.outlier_products.len()) * channels;
    let mut held = run.admit(
        "saved residual mask list",
        (count * size_of::<Option<casa_imaging_deconvolution::Support>>()) as u64,
    )?;
    let mut masks = Vec::with_capacity(count);
    for (domain, saved) in std::iter::once(main)
        .chain(&run.outlier_products)
        .enumerate()
    {
        for channel in 0..channels {
            if refreshed && !positive_cutoff && !saved.custom_residual_mask() {
                masks.push(None);
                continue;
            }
            let (mask, mut charge) =
                read_saved_mask(run, saved, channel, refreshed && positive_cutoff)?;
            let pixels = mask.as_ref().map_or(0, |mask| mask.as_slice().len() as u64);
            if pixels > 0 {
                tracing::debug!(
                    target: "casa_imaging::saved_residual_mask",
                    domain,
                    admitted_bytes = charge.memory(),
                    "read the saved residual pixel mask"
                );
            }
            charge.retain(pixels);
            held.join(charge);
            masks.push(mask);
        }
    }
    Ok((masks, held))
}

fn read_saved_mask(
    run: &Run<'_>,
    saved: &ExistingProducts,
    channel: usize,
    copy_pb: bool,
) -> Result<(Option<casa_imaging_deconvolution::Support>, Reservation), ImagingError> {
    let bytes = saved.saved_residual_mask_bytes().unwrap_or(0);
    if copy_pb
        && (bytes == 0 || saved.reads_mosaic_cube_residual())
        && let Some(beam) = saved.mosaic_beam()
        && (!saved.reads_mosaic_cube_residual() || beam.has_generated_mask())
    {
        let charge = run.admit("saved PB for residual mask", beam.reading_bytes())?;
        let [nx, ny, _, _] = beam.shape();
        let pixels = beam
            .read_mask(channel, 0)
            .map_err(casa_imaging_runtime::MinorCycleRunError::from)?;
        let mask = casa_imaging_deconvolution::Support::new(
            casa_imaging_deconvolution::PlaneShape::new(nx, ny),
            pixels,
        );
        return Ok((Some(mask), charge));
    }
    if bytes == 0 {
        if copy_pb && saved.primary_beam_mask_bytes() > 0 {
            let charge = run.admit(
                "saved PB for residual mask",
                saved.primary_beam_mask_bytes(),
            )?;
            let mask = saved.primary_beam_mask().map_err(ImagingError::Existing)?;
            return Ok((mask, charge));
        }
        return Ok((None, Reservation::none()));
    }
    let charge = run.admit("saved residual mask", bytes)?;
    let mask = saved
        .residual_mask_at(channel)
        .map_err(ImagingError::Existing)?;
    Ok((mask, charge))
}

/// Fold one minor cycle into the run's totals and its controller
/// (`mergeMinorCycleSummary`), record and log it; returns its ordinal.
fn account_minor_cycle(
    outcome: &mut ImagingOutcome,
    controller: &mut Controller,
    minor: &MinorCycleOutcome,
    cycle_controls: &CycleControls,
    global_threshold: f64,
    started: Instant,
    mask_support: Arc<[bool]>,
) -> usize {
    if minor.mem_alpha.is_some() {
        outcome.mem_alpha = minor.mem_alpha;
    }
    let entering = (
        outcome.total_minor_iterations,
        outcome.total_actual_minor_iterations,
    );
    controller.record_minor_cycle(minor.summary.iterations, minor.summary.peak);
    outcome.total_minor_iterations = controller.iterations();
    outcome.total_actual_minor_iterations += minor.summary.components;
    let cycle = outcome.minor_cycles.len() + 1;
    let record = minor_cycle_record(
        cycle,
        minor,
        cycle_controls,
        global_threshold,
        entering,
        (
            outcome.total_minor_iterations,
            outcome.total_actual_minor_iterations,
        ),
        mask_support,
    );
    tracing::info!(
        "imaging minor cycle {cycle}: {} iterations ({} total), peak {:.6} -> {:.6} Jy, \
         cycle threshold {:.6} Jy, stop {:?}, {:.2} s",
        record.iterations,
        record.total_iterations,
        record.initial_peak_flux,
        record.final_peak_flux,
        record.effective_threshold,
        record.stop_reason,
        started.elapsed().as_secs_f64(),
    );
    outcome.minor_cycles.push(record);
    outcome.plane_rows.cycles.push(minor.summary.planes.clone());
    outcome.masks = Some(ReconstructionMaskSet::Domains(minor.masks.clone()));
    cycle
}

/// Bytes the run keeps for this cycle as `(mask_support_bytes, detail_bytes)`.
fn record_bytes(outcome: &MinorCycleOutcome, new_support: bool) -> (u64, u64) {
    let mask = if new_support {
        std::mem::size_of_val(primary_plane(outcome)) + 2 * size_of::<usize>()
    } else {
        0
    };
    let detail = std::mem::size_of_val(outcome.summary.trace.as_slice())
        + std::mem::size_of_val(outcome.summary.planes.as_slice());
    (mask as u64, detail as u64)
}

/// The support of the primary mask's first plane (the first channel and
/// polarization of the main image).
fn primary_plane(outcome: &MinorCycleOutcome) -> &[bool] {
    outcome
        .masks
        .primary()
        .plane(0, 0)
        .expect("every mask has a first plane")
}

/// The record of one minor cycle; `global_threshold` is the run's
/// threshold or n-sigma threshold, whichever is larger. It keeps the
/// primary mask's first plane and its automatic evidence.
fn minor_cycle_record(
    cycle: usize,
    outcome: &MinorCycleOutcome,
    controls: &CycleControls,
    global_threshold: f64,
    (iterations_entering, actual_iterations_entering): (usize, usize),
    (total_iterations, total_actual_iterations): (usize, usize),
    mask_support: Arc<[bool]>,
) -> NativeMinorCycleOutcome {
    let summary = &outcome.summary;
    NativeMinorCycleOutcome {
        cycle,
        iterations_entering,
        iterations: summary.iterations,
        total_iterations,
        actual_iterations_entering,
        actual_iterations: summary.components,
        total_actual_iterations,
        total_flux: summary.absolute_flux,
        model_flux: summary.model_flux,
        initial_peak_flux: summary.start_peak,
        final_peak_flux: summary.peak,
        noise_rms: summary.noise_rms,
        effective_threshold: controls.threshold.max(global_threshold),
        global_threshold,
        cycle_threshold: Some(controls.threshold),
        stop_reason: NativeMinorCycleStopReason::from_planes(&summary.stops),
        clark_refreshes: summary.refreshes,
        associated_replay_ordinal: cycle,
        recorded_components: summary.trace.clone(),
        mask_support,
        auto_mask: outcome.auto_masks[0]
            .as_ref()
            .map(|evidence| *evidence.primary()),
    }
}
