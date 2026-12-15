// SPDX-License-Identifier: LGPL-3.0-or-later
//! The minor-cycle driver: one plane, step by step, under the plane
//! controller (`SDAlgorithmBase::deconvolve`).

use crate::Error;
use crate::controller::{CycleControls, PlaneControl, PlaneStatistics, PlaneStop};
use crate::plane::PlaneShape;
use crate::solver::{
    Candidate, DELTA_TERM_HEADER_BYTES, Delta, MinorCycleView, Next, Solver, delta_dense_threshold,
};

/// One model term of one accepted component, for diagnostics: a multi-term
/// component gives one record per Taylor term.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Component {
    /// Storage index of the component centre.
    pub index: usize,
    /// Scale ordinal (0 for a point).
    pub scale: usize,
    /// The model term (Taylor coefficient) the flux goes to.
    pub term: usize,
    /// The term's flux after the loop gain.
    pub flux: f64,
}

/// What one plane's minor cycle did.
#[derive(Clone, Debug, PartialEq)]
pub struct PlaneOutcome {
    /// The model update, per term.
    pub delta: Delta,
    /// Iterations charged to the cycle (CASA's `iterdone`).
    pub iterations: usize,
    /// Components actually cleaned.
    pub components: usize,
    /// Sum of the absolute component fluxes over every term.
    pub absolute_flux: f64,
    /// Signed model flux the solver reports (CASA's `modelFlux`): the first
    /// Taylor term, or the sum of a joint polarization component.
    pub model_flux: f64,
    /// The peak residual on entry.
    pub start_peak: f64,
    /// The peak residual the last step reported.
    pub peak: f64,
    /// Why the plane stopped.
    pub stop: PlaneStop,
    /// The first component records, up to the requested count.
    pub trace: Vec<Component>,
    /// Exact whole-plane residual refreshes.
    pub refreshes: usize,
    /// The residual terms the last step left, which the caller measures and
    /// drops; empty when no step ran.
    pub end_residual: Vec<Vec<f64>>,
}

/// What stops a plane with no data, whose peak is zero: `checkStop` as for
/// any plane ([`run_plane`]), and the plane is skipped either way.
#[must_use]
pub fn blank_plane_stop(cycle: &CycleControls, statistics: &PlaneStatistics) -> PlaneStop {
    PlaneControl::new(cycle, statistics, 0.0)
        .stop(0.0)
        .unwrap_or(PlaneStop::ZeroMask)
}

/// Heap bytes a [`Delta`] entry costs at most: one `(index, flux)` pair in a
/// B-tree map, whose nodes are at least half full.
const DELTA_ENTRY_BYTES: u64 = 48;

/// Heap bytes [`run_plane`] holds at most for one plane of `shape` with
/// `terms` residual terms that places up to `components` components and
/// traces `trace` of them when preparing fresh PSF products: its residual
/// copy, the cycle's and the step's updates, which hold an entry for each
/// pixel a component adds flux to ([`Solver::component_cells`]) and at most
/// every pixel, the trace, and the solver's working state
/// ([`Solver::working_bytes`]).
#[must_use]
pub fn solve_bytes<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    trace: usize,
) -> u64 {
    solve_bytes_in_support(solver, shape, terms, components, trace, shape.len())
}

/// Like [`solve_bytes`], with updated pixels per term capped at `max_cells`
/// (from static mask support dilation).
#[must_use]
pub fn solve_bytes_in_support<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    trace: usize,
    max_cells: usize,
) -> u64 {
    solve_bytes_with_working(
        solver,
        shape,
        terms,
        components,
        trace,
        max_cells,
        solver.working_bytes(shape, terms),
    )
}

/// Heap bytes [`run_plane_prepared`] holds at most beyond an already-built
/// [`Solver::Prepared`] ([`Solver::working_bytes_prepared`]).
#[must_use]
pub fn solve_bytes_prepared<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    trace: usize,
) -> u64 {
    solve_bytes_prepared_in_support(solver, shape, terms, components, trace, shape.len())
}

/// Like [`solve_bytes_prepared`], with updated pixels per term capped at
/// `max_cells` (from static mask support dilation).
#[must_use]
pub fn solve_bytes_prepared_in_support<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    trace: usize,
    max_cells: usize,
) -> u64 {
    solve_bytes_with_working(
        solver,
        shape,
        terms,
        components,
        trace,
        max_cells,
        solver.working_bytes_prepared(shape, terms),
    )
}

fn solve_bytes_with_working<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
    trace: usize,
    max_cells: usize,
    working: u64,
) -> u64 {
    let cells = update_cells(solver, shape, components, max_cells);
    (terms * shape.len() * size_of::<f64>()) as u64
        + delta_pair_bytes(shape, terms, cells)
        + (trace.next_power_of_two() * size_of::<Component>()) as u64
        + working
}

/// Peak heap bytes of the cycle's and step's [`Delta`] pair (including one
/// term's sparse-to-dense promotion transient) when each term updates at most
/// `cells_per_term` pixels.
fn delta_pair_bytes(shape: PlaneShape, terms: usize, cells_per_term: usize) -> u64 {
    let headers = 2 * (terms as u64) * DELTA_TERM_HEADER_BYTES;
    if cells_per_term == 0 {
        return headers;
    }
    let plane_len = shape.len();
    if plane_len >= 36 && cells_per_term < delta_dense_threshold(plane_len) {
        headers + 2 * (terms as u64) * (cells_per_term as u64) * DELTA_ENTRY_BYTES
    } else {
        let plane = (plane_len * size_of::<f64>()) as u64;
        let promote = if plane_len >= 36 { plane } else { 0 };
        headers + (2 * (terms as u64) * plane) + promote
    }
}

/// Distinct pixels per term that `components` accepted components can touch at
/// most on `shape`, capped at `max_cells` and at `shape.len()`.
#[must_use]
pub fn update_cells<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    components: usize,
    max_cells: usize,
) -> usize {
    components
        .saturating_mul(solver.component_cells(shape))
        .min(max_cells.min(shape.len()))
}

/// Entries a [`Delta`] of `terms` terms holds at most after `components`
/// components on a plane of `shape`: for each term, an entry for each pixel
/// a component adds flux to ([`Solver::component_cells`]), and at most
/// every pixel. It bounds the model terms a plane's minor cycle forms.
#[must_use]
pub fn update_entries<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    components: usize,
) -> usize {
    terms.saturating_mul(update_cells(solver, shape, components, shape.len()))
}

/// Run one plane's minor cycle with a fresh PSF preparation.
///
/// `statistics` is the plane's own measurement before the cycle (its entry
/// peak and noise). The plane is skipped when it has no cleanable pixel or
/// its peak is already at the cycle threshold; otherwise the solver runs in
/// steps of [`CycleControls::step_iterations`] until the plane controller
/// stops it. `trace` asks for the first components.
///
/// # Errors
///
/// [`Error::NonFinite`] when a plane to clean holds a NaN or an infinity in
/// a residual or PSF term; otherwise when the solver fails.
pub fn run_plane<S: Solver>(
    solver: &S,
    view: &MinorCycleView<'_>,
    cycle: &CycleControls,
    statistics: &PlaneStatistics,
    trace: usize,
) -> Result<PlaneOutcome, Error> {
    let mut prepared = None;
    run_plane_prepared(solver, &mut prepared, view, cycle, statistics, trace)
}

/// Run one plane's minor cycle, reusing `prepared` across steps and across
/// cycles whose PSF matches ([`Solver::prepared_matches`]).
///
/// When `prepared` is `None` or does not match `view`, any stale value is
/// dropped before [`Solver::prepare`] builds a replacement so old and new
/// PSF products do not overlap in memory.
///
/// # Errors
///
/// [`Error::NonFinite`] when a plane to clean holds a NaN or an infinity in
/// a residual or PSF term; otherwise when the solver fails.
pub fn run_plane_prepared<S: Solver>(
    solver: &S,
    prepared: &mut Option<S::Prepared>,
    view: &MinorCycleView<'_>,
    cycle: &CycleControls,
    statistics: &PlaneStatistics,
    trace: usize,
) -> Result<PlaneOutcome, Error> {
    let start_peak = statistics.peak();
    let mut control = PlaneControl::new(cycle, statistics, start_peak);
    let mut outcome = PlaneOutcome {
        delta: Delta::for_plane(view.residual.len(), view.shape.len()),
        iterations: 0,
        components: 0,
        absolute_flux: 0.0,
        model_flux: 0.0,
        start_peak,
        peak: start_peak,
        stop: PlaneStop::ZeroMask,
        trace: Vec::new(),
        refreshes: 0,
        end_residual: Vec::new(),
    };
    let mut stop = control.stop(start_peak);
    if stop.is_some()
        || (view.support.is_empty()
            && !(statistics.mask_sum > 0 && solver.runs_with_empty_support()))
    {
        outcome.stop = stop.unwrap_or(PlaneStop::ZeroMask);
        return Ok(outcome);
    }
    if view
        .residual
        .iter()
        .chain(view.psf)
        .flatten()
        .any(|value| !value.is_finite())
    {
        return Err(Error::NonFinite);
    }
    let matches = prepared
        .as_ref()
        .is_some_and(|existing| solver.prepared_matches(existing, view));
    if !matches {
        *prepared = None;
        match solver.prepare(view) {
            Ok(products) => *prepared = Some(products),
            // MatrixCleaner::clean returns before the first iteration on
            // this plane. Do not inherit a previous channel's count (#2750).
            Err(Error::NegativeScalePeak) => {
                outcome.stop = PlaneStop::ZeroIterations;
                return Ok(outcome);
            }
            Err(error) => return Err(error),
        }
    }
    let prepared = prepared.as_mut().expect("prepared above");
    let mut residual = view.residual.to_vec();
    let threshold = control.step_threshold();
    let step_budget = cycle.step_iterations();
    while stop.is_none() {
        // SDAlgorithmBase::deconvolve: setPeakResidual with the previous
        // step's peak, takeOneStep, then checkStop on the new peak.
        control.observe(outcome.peak);
        let step = run_step(
            solver,
            prepared,
            view,
            &mut residual,
            step_budget,
            threshold,
            cycle.gain,
            trace,
            &mut outcome,
        )?;
        control.charge(step);
        stop = control.stop(outcome.peak);
        if stop.is_none() && step != step_budget {
            stop = Some(PlaneStop::Exited);
        }
    }
    outcome.stop = stop.expect("the step loop ends on a stop");
    outcome.end_residual = residual;
    Ok(outcome)
}

/// One solver step (`takeOneStep`): returns the iterations it charges.
#[allow(clippy::too_many_arguments)]
fn run_step<S: Solver>(
    solver: &S,
    prepared: &mut S::Prepared,
    view: &MinorCycleView<'_>,
    residual: &mut [Vec<f64>],
    budget: usize,
    threshold: f64,
    gain: f64,
    trace: usize,
    outcome: &mut PlaneOutcome,
) -> Result<usize, Error> {
    let mut state = solver.initialize(prepared, view, residual, threshold)?;
    let mut delta = Delta::for_plane(residual.len(), view.shape.len());
    let limit = budget + solver.extra_iterations();
    let mut components = 0;
    let mut charged_stop = 0;
    let mut fluxes = Vec::new();
    while components < limit {
        match solver.next(prepared, &mut state, view, residual)? {
            Next::Stop => {
                charged_stop = usize::from(solver.charges_stop());
                break;
            }
            Next::Clean(candidate) => {
                fluxes.clear();
                solver.component_fluxes(&state, candidate, gain, &mut fluxes);
                solver.accept(
                    prepared, &mut state, view, residual, candidate, gain, &mut delta,
                )?;
                let Candidate::Pixel { index, scale, .. } = candidate;
                outcome.absolute_flux += fluxes.iter().map(|flux| flux.abs()).sum::<f64>();
                outcome.model_flux += solver.reported_flux(&fluxes);
                for (term, &flux) in fluxes.iter().enumerate() {
                    if outcome.trace.len() < trace {
                        outcome.trace.push(Component {
                            index,
                            scale,
                            term,
                            flux,
                        });
                    }
                }
                components += 1;
            }
        }
    }
    let end = solver.finalize(prepared, state, view, residual, &delta)?;
    outcome.peak = end.peak;
    outcome.refreshes += end.refreshes;
    if outcome.delta.is_empty() {
        outcome.delta = delta;
    } else {
        outcome.delta.merge(&delta);
    }
    outcome.components += components;
    let charged = components.min(budget) + charged_stop;
    outcome.iterations += charged;
    Ok(charged)
}
