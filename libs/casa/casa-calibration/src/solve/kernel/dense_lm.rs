// SPDX-License-Identifier: LGPL-3.0-or-later
//! Dense-indexed Levenberg–Marquardt solver for [`SolveGraph`] receptors.
//!
//! Converts sparse antenna-ID maps once before iterating so the inner
//! chi-square, gradient/Hessian, and step-optimization loops index flat
//! `Vec`s instead of hashing `i32` / `(i32, i32)` keys on every baseline.

use std::collections::{BTreeSet, HashMap};

use num_complex::Complex64;

use super::{
    MAX_ITERATIONS, PhaseSolverTraceEvent, PhaseStepTrace, SolveGraph, SolveIteration,
    complex32_to_64, robust,
};
use crate::solve::{control::SolveControl, trace};

struct ChiEdge {
    a1: usize,
    a2: usize,
    observed: Complex64,
    weight: f64,
    weighted_sample_power: f64,
}

struct GradEdge {
    a1: usize,
    a2: usize,
    edge: Complex64,
    weight: f64,
}

struct DenseRobustSample {
    a1: usize,
    a2: usize,
    same_antenna: bool,
    fixed_power: f32,
    visibility: Complex64,
    model: f64,
    weight: f32,
}

pub(super) struct DenseReceptor {
    antenna_ids: Vec<i32>,
    in_gains: Vec<bool>,
    active: Vec<bool>,
    gains: Vec<Complex64>,
    last_gains: Vec<Complex64>,
    gradient: Vec<Complex64>,
    hessian: Vec<f64>,
    delta: Vec<Complex64>,
    fixed_chi_square: f64,
    chi_edges: Vec<ChiEdge>,
    grad_edges: Vec<GradEdge>,
    robust_samples: Vec<DenseRobustSample>,
}

impl Default for DenseReceptor {
    fn default() -> Self {
        Self {
            antenna_ids: Vec::new(),
            in_gains: Vec::new(),
            active: Vec::new(),
            gains: Vec::new(),
            last_gains: Vec::new(),
            gradient: Vec::new(),
            hessian: Vec::new(),
            delta: Vec::new(),
            fixed_chi_square: 0.0,
            chi_edges: Vec::new(),
            grad_edges: Vec::new(),
            robust_samples: Vec::new(),
        }
    }
}

impl DenseReceptor {
    fn reset_from(
        &mut self,
        graph: &SolveGraph,
        antennas: &BTreeSet<i32>,
        gains_map: &HashMap<i32, Complex64>,
        all_ids: &mut BTreeSet<i32>,
    ) {
        all_ids.clear();
        all_ids.extend(antennas.iter().copied());
        all_ids.extend(gains_map.keys().copied());
        for &(a1, a2) in graph.edges.keys().chain(graph.stats.keys()) {
            all_ids.insert(a1);
            all_ids.insert(a2);
        }
        for sample in &graph.robust_samples {
            all_ids.insert(sample.baseline.0);
            all_ids.insert(sample.baseline.1);
        }
        self.antenna_ids.clear();
        self.antenna_ids.extend(all_ids.iter().copied());
        let n = self.antenna_ids.len();
        self.in_gains.clear();
        self.in_gains.reserve(n);
        self.active.clear();
        self.active.reserve(n);
        self.gains.clear();
        self.gains.reserve(n);
        for &id in &self.antenna_ids {
            self.active.push(antennas.contains(&id));
            match gains_map.get(&id) {
                Some(&gain) => {
                    self.in_gains.push(true);
                    self.gains.push(gain);
                }
                None => {
                    self.in_gains.push(false);
                    self.gains.push(Complex64::new(1.0, 0.0));
                }
            }
        }
        self.last_gains.clear();
        self.last_gains.extend_from_slice(&self.gains);
        self.gradient.clear();
        self.gradient.resize(n, Complex64::new(0.0, 0.0));
        self.hessian.clear();
        self.hessian.resize(n, 0.0);
        self.delta.clear();
        self.delta.resize(n, Complex64::new(0.0, 0.0));
        self.load_graph(graph);
    }

    #[inline]
    fn idx(&self, antenna_id: i32) -> usize {
        self.antenna_ids
            .binary_search(&antenna_id)
            .expect("antenna id registered in dense receptor")
    }

    fn load_graph(&mut self, graph: &SolveGraph) {
        self.fixed_chi_square = graph.fixed_chi_square();
        self.chi_edges.clear();
        self.grad_edges.clear();
        self.robust_samples.clear();
        if !graph.robust_samples.is_empty() {
            self.robust_samples.reserve(graph.robust_samples.len());
            for sample in &graph.robust_samples {
                let (b0, b1) = sample.baseline;
                self.robust_samples.push(DenseRobustSample {
                    a1: self.idx(b0),
                    a2: self.idx(b1),
                    same_antenna: b0 == b1,
                    fixed_power: sample.fixed_residual_power(),
                    visibility: complex32_to_64(sample.visibility),
                    model: f64::from(sample.model),
                    weight: sample.weight,
                });
            }
        } else {
            self.chi_edges.reserve(graph.stats.len() / 2 + 1);
            for (&(antenna1, antenna2), stat) in &graph.stats {
                if antenna1 > antenna2 {
                    continue;
                }
                let weight = f64::from(graph.weight((antenna1, antenna2)));
                let observed = graph
                    .edges
                    .get(&(antenna1, antenna2))
                    .copied()
                    .map(complex32_to_64)
                    .unwrap_or_default();
                self.chi_edges.push(ChiEdge {
                    a1: self.idx(antenna1),
                    a2: self.idx(antenna2),
                    observed,
                    weight,
                    weighted_sample_power: stat.weighted_sample_power,
                });
            }
        }
        self.grad_edges.reserve(graph.edges.len() / 2 + 1);
        for (&(antenna1, antenna2), edge) in &graph.edges {
            if antenna1 > antenna2 {
                continue;
            }
            let weight = f64::from(graph.weight((antenna1, antenna2)));
            if weight <= f64::EPSILON {
                continue;
            }
            self.grad_edges.push(GradEdge {
                a1: self.idx(antenna1),
                a2: self.idx(antenna2),
                edge: complex32_to_64(*edge),
                weight,
            });
        }
    }

    fn chi_square(&self) -> f64 {
        if !self.robust_samples.is_empty() {
            let mut total = 0.0_f64;
            for sample in &self.robust_samples {
                let power = if sample.same_antenna {
                    sample.fixed_power
                } else {
                    if !self.in_gains[sample.a1] || !self.in_gains[sample.a2] {
                        continue;
                    }
                    let model = self.gains[sample.a1] * self.gains[sample.a2].conj() * sample.model;
                    (model - sample.visibility).norm_sqr() as f32
                };
                total += f64::from(sample.weight * power);
            }
            return total;
        }
        let mut total = self.fixed_chi_square;
        for edge in &self.chi_edges {
            let model = self.gains[edge.a1] * self.gains[edge.a2].conj();
            let cross = (model.conj() * edge.observed).re;
            let contribution =
                edge.weighted_sample_power - 2.0 * cross + edge.weight * model.norm_sqr();
            total += contribution.max(0.0);
        }
        total
    }

    fn compute_gradient_hessian(&mut self, robust_iteration: bool) {
        self.gradient.fill(Complex64::new(0.0, 0.0));
        self.hessian.fill(0.0);
        for edge in &self.grad_edges {
            let gain1 = self.gains[edge.a1];
            let gain2 = self.gains[edge.a2];
            let residual_sum = edge.weight * gain1 * gain2.conj() - edge.edge;
            let deriv1 = gain2.conj();
            let deriv2 = gain1;
            if self.active[edge.a1] {
                self.gradient[edge.a1] += residual_sum * deriv1.conj();
                self.hessian[edge.a1] += edge.weight * deriv1.norm_sqr();
            }
            if self.active[edge.a2] {
                self.gradient[edge.a2] += deriv2 * residual_sum.conj();
                self.hessian[edge.a2] += edge.weight * deriv2.norm_sqr();
            }
        }
        for i in 0..self.antenna_ids.len() {
            if robust_iteration && self.active[i] && self.hessian[i] <= 0.0 {
                self.active[i] = false;
            }
            self.delta[i] = if self.active[i] && self.hessian[i] > 0.0 {
                -self.gradient[i] / self.hessian[i] / 2.0
            } else {
                Complex64::new(0.0, 0.0)
            };
        }
    }

    fn to_gains_map(&self) -> HashMap<i32, Complex64> {
        self.antenna_ids
            .iter()
            .enumerate()
            .filter(|&(i, _)| self.in_gains[i])
            .map(|(i, &id)| (id, self.gains[i]))
            .collect()
    }

    fn sync_active_antennas(&self, antennas: &mut BTreeSet<i32>) {
        antennas.retain(|id| {
            self.antenna_ids
                .binary_search(id)
                .is_ok_and(|i| self.active[i])
        });
    }
}

fn chi_square_dense(receptors: &[DenseReceptor]) -> f64 {
    receptors.iter().map(DenseReceptor::chi_square).sum()
}

fn apply_step_dense(receptors: &mut [DenseReceptor], factor: f64) {
    for receptor in receptors {
        for i in 0..receptor.gains.len() {
            if receptor.in_gains[i] {
                receptor.gains[i] = receptor.last_gains[i] + factor * receptor.delta[i];
            }
        }
    }
}

fn optimize_step_dense(receptors: &mut [DenseReceptor], current_chi_square: f64) -> PhaseStepTrace {
    let mut step = 1.0_f64;
    let mut iterations = 0_usize;
    let x0 = current_chi_square;
    apply_step_dense(receptors, 1.0);
    let mut x1 = chi_square_dense(receptors);
    let expanded;

    let x2 = if x1 < x0 {
        expanded = true;
        apply_step_dense(receptors, 2.0 * step);
        let mut trial_x2 = chi_square_dense(receptors);
        while trial_x2 < x1 {
            iterations += 1;
            step *= 2.0;
            x1 = trial_x2;
            apply_step_dense(receptors, 2.0 * step);
            trial_x2 = chi_square_dense(receptors);
        }
        trial_x2
    } else {
        expanded = false;
        step *= 0.5;
        apply_step_dense(receptors, step);
        let mut trial_x2 = x1;
        x1 = chi_square_dense(receptors);
        while x1 > x0 {
            iterations += 1;
            step *= 0.5;
            trial_x2 = x1;
            apply_step_dense(receptors, step);
            x1 = chi_square_dense(receptors);
        }
        trial_x2
    };

    let denominator = x0 - 2.0 * x1 + x2;
    let opt_factor = if denominator.abs() > 0.0 {
        step * (1.5 - (x2 - x1) / denominator)
    } else {
        0.0
    };

    for receptor in receptors.iter_mut() {
        receptor.gains.copy_from_slice(&receptor.last_gains);
    }
    if opt_factor > 0.0 {
        for receptor in receptors.iter_mut() {
            for value in &mut receptor.delta {
                *value *= opt_factor;
            }
        }
    }
    PhaseStepTrace {
        x0,
        x1,
        x2,
        step,
        opt_factor,
        expanded,
        iterations,
    }
}

/// The Levenberg–Marquardt iteration of `VisCalSolver2::solve`, with its
/// step size optimisation (`optStepSize2`) and convergence test
/// (`converged`): a step counts towards convergence when chi-square has not
/// risen by more than 0.1% and changed by less than 10%, and six such steps
/// converge. `None` when [`MAX_ITERATIONS`] pass without converging.
pub(super) fn solve_lm(
    graphs: &[SolveGraph],
    antennas: &mut [BTreeSet<i32>],
    gains: Vec<HashMap<i32, Complex64>>,
    refant_id: i32,
    strategy: SolveIteration,
    control: SolveControl<'_>,
) -> Option<Vec<HashMap<i32, Complex64>>> {
    let mut receptors = Vec::new();
    let mut all_ids = BTreeSet::new();
    solve_lm_with_workspace(
        graphs,
        antennas,
        gains,
        refant_id,
        strategy,
        control,
        &mut receptors,
        &mut all_ids,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn solve_lm_with_workspace(
    graphs: &[SolveGraph],
    antennas: &mut [BTreeSet<i32>],
    gains: Vec<HashMap<i32, Complex64>>,
    refant_id: i32,
    strategy: SolveIteration,
    control: SolveControl<'_>,
    receptor_pool: &mut Vec<DenseReceptor>,
    all_ids: &mut BTreeSet<i32>,
) -> Option<Vec<HashMap<i32, Complex64>>> {
    let receptor_count = graphs.len();
    if receptor_pool.len() < receptor_count {
        receptor_pool.resize_with(receptor_count, DenseReceptor::default);
    }
    let receptors = &mut receptor_pool[..receptor_count];
    for ((receptor, graph), (ants, gains_map)) in receptors
        .iter_mut()
        .zip(graphs.iter())
        .zip(antennas.iter().zip(&gains))
    {
        receptor.reset_from(graph, ants, gains_map, all_ids);
    }
    let mut last_chi_square = f64::MAX;
    let mut convergence_count = 0_i32;
    let robust_iteration = !matches!(strategy, SolveIteration::Ordinary);

    for iteration in 0..=MAX_ITERATIONS {
        if control.is_cancelled() {
            return None;
        }
        if let SolveIteration::L1(clamp) = strategy {
            let current_maps: Vec<_> = receptors.iter().map(DenseReceptor::to_gains_map).collect();
            let weighted = robust::working_graphs(graphs, &current_maps, clamp);
            if weighted.iter().all(|graph| graph.weights.is_empty()) {
                return None;
            }
            for (receptor, graph) in receptors.iter_mut().zip(&weighted) {
                receptor.load_graph(graph);
            }
        } else if robust_iteration && graphs.iter().all(|graph| graph.weights.is_empty()) {
            return None;
        }

        let mut chi_square = chi_square_dense(receptors);
        if chi_square <= 0.0 {
            if robust_iteration {
                for (receptor, ants) in receptors.iter().zip(antennas.iter_mut()) {
                    receptor.sync_active_antennas(ants);
                }
            }
            return Some(receptors.iter().map(DenseReceptor::to_gains_map).collect());
        }
        let delta_chi_square = chi_square - last_chi_square;
        let fractional_delta = delta_chi_square / chi_square;
        if fractional_delta <= 0.001 {
            if delta_chi_square.abs() < 0.1 * chi_square {
                convergence_count += 1;
            }
            if convergence_count > 5 {
                if robust_iteration {
                    for (receptor, ants) in receptors.iter().zip(antennas.iter_mut()) {
                        receptor.sync_active_antennas(ants);
                    }
                }
                return Some(receptors.iter().map(DenseReceptor::to_gains_map).collect());
            }
        } else if delta_chi_square.abs() > 0.1 * chi_square {
            convergence_count = 0;
        } else {
            convergence_count = (convergence_count - 1).max(0);
        }

        if delta_chi_square <= 0.0 || robust_iteration {
            last_chi_square = chi_square;
        } else {
            for receptor in receptors.iter_mut() {
                receptor.gains.copy_from_slice(&receptor.last_gains);
            }
            chi_square = chi_square_dense(receptors);
        }

        for receptor in receptors.iter_mut() {
            receptor.compute_gradient_hessian(robust_iteration);
            receptor.last_gains.copy_from_slice(&receptor.gains);
        }

        let step = (!matches!(strategy, SolveIteration::L1(_)))
            .then(|| optimize_step_dense(receptors, chi_square));

        for receptor in receptors.iter_mut() {
            for i in 0..receptor.gains.len() {
                if receptor.in_gains[i] {
                    receptor.gains[i] += receptor.delta[i];
                }
            }
        }

        if control.trace_path.is_some()
            && let Some(step) = &step
        {
            emit_iteration_trace(
                receptors,
                antennas,
                control,
                iteration,
                refant_id,
                chi_square,
                last_chi_square,
                delta_chi_square,
                fractional_delta,
                convergence_count,
                step,
            );
        }
    }
    if robust_iteration {
        for (receptor, ants) in receptors.iter().zip(antennas.iter_mut()) {
            receptor.sync_active_antennas(ants);
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn emit_iteration_trace(
    receptors: &[DenseReceptor],
    antennas: &mut [BTreeSet<i32>],
    control: SolveControl<'_>,
    iteration: usize,
    refant_id: i32,
    chi_square: f64,
    last_chi_square: f64,
    delta_chi_square: f64,
    fractional_delta: f64,
    convergence_count: i32,
    step: &PhaseStepTrace,
) {
    for (receptor, ants) in receptors.iter().zip(antennas.iter_mut()) {
        receptor.sync_active_antennas(ants);
        let last_gains: HashMap<i32, Complex64> = receptor
            .antenna_ids
            .iter()
            .enumerate()
            .filter(|&(i, _)| receptor.in_gains[i])
            .map(|(i, &id)| (id, receptor.last_gains[i]))
            .collect();
        let gains = receptor.to_gains_map();
        let gradient: HashMap<i32, Complex64> = receptor
            .antenna_ids
            .iter()
            .enumerate()
            .filter(|&(i, _)| receptor.active[i])
            .map(|(i, &id)| (id, receptor.gradient[i]))
            .collect();
        let hessian: HashMap<i32, f64> = receptor
            .antenna_ids
            .iter()
            .enumerate()
            .filter(|&(i, _)| receptor.active[i])
            .map(|(i, &id)| (id, receptor.hessian[i]))
            .collect();
        let delta: HashMap<i32, Complex64> = receptor
            .antenna_ids
            .iter()
            .enumerate()
            .filter(|&(i, _)| receptor.active[i])
            .map(|(i, &id)| (id, receptor.delta[i]))
            .collect();
        trace::trace_phase_solver_iteration(
            control.trace_path,
            PhaseSolverTraceEvent {
                iteration,
                refant_id,
                chi_square,
                last_chi_square,
                delta_chi_square,
                fractional_delta,
                convergence_count,
                step,
                antenna_ids: ants,
                last_gains: &last_gains,
                gains: &gains,
                gradient: &gradient,
                hessian: &hessian,
                delta: &delta,
            },
        );
    }
}
