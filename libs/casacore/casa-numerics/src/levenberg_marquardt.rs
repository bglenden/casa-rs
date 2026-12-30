// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared Levenberg-Marquardt nonlinear least-squares solver.

use crate::{
    CasacoreLdlt, invert_symmetric_positive_definite, pseudoinvert_normal_matrix,
    solve_symmetric_ldlt_casacore_with_precision, solve_symmetric_positive_definite,
};

/// Normal-equation matrix `J^T W J`, gradient `J^T W r`, and weighted sum of squared residuals.
#[derive(Debug, Clone)]
pub struct NormalSystem {
    /// Row-major `n x n` symmetric normal matrix.
    pub curvature: Vec<f64>,
    /// Length-`n` gradient vector `J^T W (y - f(p))`.
    pub gradient: Vec<f64>,
    /// Weighted chi-squared objective `sum w_i * (y_i - f(x_i; p))^2`.
    pub cost: f64,
}

impl NormalSystem {
    /// Allocate an empty normal system for `size` free parameters.
    #[must_use]
    pub fn new(size: usize) -> Self {
        Self {
            curvature: vec![0.0; size * size],
            gradient: vec![0.0; size],
            cost: 0.0,
        }
    }

    /// Accumulate one weighted observation residual and Jacobian row into the upper/lower triangles.
    pub fn add_sample(&mut self, residual: f64, slopes: &[f64], weight: f64) {
        let size = self.gradient.len();
        self.cost += weight * residual * residual;
        for (i, &si) in slopes.iter().enumerate() {
            let weighted = weight * si;
            self.gradient[i] += weighted * residual;
            for (j, &sj) in slopes[..=i].iter().enumerate() {
                self.curvature[i * size + j] += weighted * sj;
            }
        }
    }

    /// Mirror the accumulated lower triangle into the upper triangle.
    pub fn mirror_lower_to_upper(&mut self) {
        let size = self.gradient.len();
        for i in 0..size {
            for j in 0..i {
                self.curvature[j * size + i] = self.curvature[i * size + j];
            }
        }
    }
}

/// Linear solver backend for damped normal-equation steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinearSolveBackend {
    /// Standard Cholesky factorization via `solve_symmetric_positive_definite`.
    Cholesky,
    /// Casacore `LSQFit`-ordered LDLT factorization on the upper triangle.
    CasacoreLdlt,
}

/// Strategy for updating the Levenberg-Marquardt damping factor `lambda`.
#[derive(Debug, Clone, Copy)]
pub enum DampingUpdate {
    /// Multiply by `decrease` on accepted steps and by `increase` on rejected steps.
    Factor {
        /// Multiplier on accepted steps (e.g., `0.25`).
        decrease: f64,
        /// Multiplier on rejected steps (e.g., `10.0`).
        increase: f64,
        /// Upper damping bound before halting.
        max_damping: f64,
    },
    /// Casacore `NonLinearFitLM` adaptive doubling schedule on consecutive rejections.
    Adaptive {
        /// Multiplier on accepted steps (e.g., `0.3`).
        decrease: f64,
        /// Initial multiplier on first rejection (e.g., `2.0`).
        initial_increase: f64,
        /// Maximum rejection multiplier before stopping (e.g., `1e10`).
        max_increase: f64,
    },
}

/// Configuration for [`solve_levenberg_marquardt`].
#[derive(Debug, Clone)]
pub struct LmConfig {
    /// Maximum number of iterations.
    pub max_iterations: usize,
    /// Initial damping parameter `lambda`.
    pub initial_damping: f64,
    /// Damping update policy.
    pub damping_update: DampingUpdate,
    /// Factorization backend used for each trial step.
    pub backend: LinearSolveBackend,
    /// Precision passed to `CasacoreLdlt` (0.0 matches non-SVD `LinearFit`).
    pub ldlt_precision: f64,
    /// Replacement when a damped diagonal entry is zero (e.g., `Some(1.0)` for `SpectralFit`).
    pub zero_diagonal_replacement: Option<f64>,
    /// Round trial parameter updates to `f32` precision (casacore `Float` `NonLinearFitLM`).
    pub f32_step_rounding: bool,
    /// Stop when all `|gradient[i]| <= tol`.
    pub gradient_tolerance: Option<f64>,
    /// Stop when `c_ii > 0 && |g_i| <= factor * sqrt(power * c_ii)` for `(factor, power)`.
    pub scaled_gradient_tolerance: Option<(f64, f64)>,
    /// Stop when `||step|| <= tol * (||free_params|| + tol)`.
    pub step_tolerance: Option<f64>,
    /// Stop when an accepted step satisfies `cost - next_cost <= tol * cost`.
    pub cost_rel_tolerance: Option<f64>,
    /// Stop when an accepted step satisfies `cost - next_cost < tol`.
    pub cost_abs_tolerance: Option<f64>,
    /// Stop as converged when `cost <= cost_floor`.
    pub cost_floor: f64,
    /// Require both `next_cost < cost` and a positive post-step predicted reduction
    /// matching casacore `LSQFit::solveItLoop` (`LSQFit.cc:378-381`, which evaluates
    /// `delta^T (lambda * D_new * delta + g_new)` at the candidate point).
    pub require_predicted_reduction: bool,
    /// If `Some((max_damping, rel_tol))`, converge when `damping <= max_damping` and `|next - cost| <= rel_tol * cost`.
    pub accept_stalled_relative: Option<(f64, f64)>,
    /// Perform a final undamped correction step after convergence (using `CasacoreLdlt` + pseudoinverse).
    pub final_undamped_correction: bool,
    /// Perform a final undamped Cholesky correction without failing if rank-deficient (MomentCalcBase).
    pub final_cholesky_correction: bool,
    /// Re-check `is_valid` after `final_undamped_correction`.
    pub validate_final_step: bool,
    /// When a damped step factorization fails, stop early rather than increasing damping.
    pub return_on_factor_failure: bool,
}

impl Default for LmConfig {
    fn default() -> Self {
        Self {
            max_iterations: 200,
            initial_damping: 0.001,
            damping_update: DampingUpdate::Factor {
                decrease: 0.25,
                increase: 10.0,
                max_damping: 1e12,
            },
            backend: LinearSolveBackend::Cholesky,
            ldlt_precision: 0.0,
            zero_diagonal_replacement: None,
            f32_step_rounding: false,
            gradient_tolerance: None,
            scaled_gradient_tolerance: None,
            step_tolerance: None,
            cost_rel_tolerance: Some(1e-9),
            cost_abs_tolerance: None,
            cost_floor: 0.0,
            require_predicted_reduction: false,
            accept_stalled_relative: None,
            final_undamped_correction: false,
            final_cholesky_correction: false,
            validate_final_step: false,
            return_on_factor_failure: false,
        }
    }
}

/// Output of [`solve_levenberg_marquardt`].
#[derive(Debug, Clone)]
pub struct LmOutcome {
    /// Final parameter vector (length equals `initial.len()`).
    pub parameters: Vec<f64>,
    /// Marginal standard errors (`0.0` for fixed or unestimated parameters).
    pub errors: Vec<f64>,
    /// Final objective cost.
    pub cost: f64,
    /// Number of iterations executed.
    pub iterations: usize,
    /// Whether stopping tolerances were met cleanly.
    pub converged: bool,
    /// Final normal system, if available.
    pub normal: Option<NormalSystem>,
}

/// Solve a damped normal system `(C + diag) * delta = g`.
#[must_use]
pub fn solve_damped_normal(
    curvature: &[f64],
    gradient: &[f64],
    damping: f64,
    backend: LinearSolveBackend,
    ldlt_precision: f64,
    zero_diagonal_replacement: Option<f64>,
) -> Option<Vec<f64>> {
    let mut damped = Vec::new();
    let mut step = Vec::new();
    solve_damped_normal_into(
        curvature,
        gradient,
        damping,
        backend,
        ldlt_precision,
        zero_diagonal_replacement,
        &mut damped,
        &mut step,
    )
    .then_some(step)
}

#[allow(clippy::too_many_arguments)]
fn solve_damped_normal_into(
    curvature: &[f64],
    gradient: &[f64],
    damping: f64,
    backend: LinearSolveBackend,
    ldlt_precision: f64,
    zero_diagonal_replacement: Option<f64>,
    damped: &mut Vec<f64>,
    step: &mut Vec<f64>,
) -> bool {
    let size = gradient.len();
    if size == 0
        || !damping.is_finite()
        || size.checked_mul(size) != Some(curvature.len())
        || gradient.iter().any(|v| !v.is_finite())
        || curvature.iter().any(|v| !v.is_finite())
    {
        return false;
    }
    damped.clear();
    damped.extend_from_slice(curvature);
    let stride = size + 1;
    for index in 0..size {
        let diag = &mut damped[index * stride];
        if let Some(replacement) = zero_diagonal_replacement
            && *diag == 0.0
        {
            *diag = replacement;
        } else {
            *diag *= 1.0 + damping;
        }
    }
    match backend {
        LinearSolveBackend::Cholesky => {
            let Some(solved) = solve_symmetric_positive_definite(damped, gradient) else {
                return false;
            };
            step.clear();
            step.extend_from_slice(&solved);
        }
        LinearSolveBackend::CasacoreLdlt => {
            let Some(factor) = CasacoreLdlt::factor(damped, size, ldlt_precision) else {
                return false;
            };
            step.clear();
            step.extend_from_slice(gradient);
            if factor.solve(step).is_none() {
                return false;
            }
        }
    }
    step.iter().all(|v| v.is_finite())
}

/// Fixed-size 4x4 convenience wrapper matching `solve_symmetric_ldlt_casacore_with_precision`.
#[must_use]
pub fn solve_damped_4x4_casacore(
    mut curvature: [[f64; 4]; 4],
    gradient: [f64; 4],
    damping: f64,
    precision: f64,
) -> Option<[f64; 4]> {
    for (i, row) in curvature.iter_mut().enumerate() {
        row[i] *= 1.0 + damping;
    }
    solve_symmetric_ldlt_casacore_with_precision(curvature, gradient, precision)
}

/// Compute an undamped normal-equation correction and diagonal inverse covariance using
/// `CasacoreLdlt`, falling back to the Moore-Penrose pseudoinverse when any pivot is
/// non-positive or numerically rank-deficient relative to its original diagonal.
#[must_use]
pub fn undamped_correction_and_covariance(
    curvature: impl AsRef<[f64]>,
    gradient: &[f64],
    zero_diagonal_replacement: Option<f64>,
) -> Option<(Vec<f64>, Vec<f64>)> {
    let curvature = curvature.as_ref();
    let size = gradient.len();
    if size == 0
        || curvature.len() != size.checked_mul(size)?
        || gradient.iter().any(|v| !v.is_finite())
        || curvature.iter().any(|v| !v.is_finite())
    {
        return None;
    }
    let stride = size + 1;
    let prepared: std::borrow::Cow<'_, [f64]> = match zero_diagonal_replacement {
        Some(replacement) if (0..size).any(|i| curvature[i * stride] == 0.0) => {
            let mut copy = curvature.to_vec();
            for index in 0..size {
                let diagonal = &mut copy[index * stride];
                if *diagonal == 0.0 {
                    *diagonal = replacement;
                }
            }
            std::borrow::Cow::Owned(copy)
        }
        _ => std::borrow::Cow::Borrowed(curvature),
    };
    let mut factors = prepared.to_vec();
    let rel_pivot_tol = (size as f64) * 64.0 * f64::EPSILON;
    if let Some(factor) = CasacoreLdlt::factor(&mut factors, size, 0.0) {
        let pivots_ok = (0..size).all(|i| {
            let orig = prepared[i * stride];
            let pivot = factor.diagonal(i);
            orig > 0.0 && pivot.is_finite() && pivot > orig * rel_pivot_tol
        });
        if pivots_ok {
            let mut correction = gradient.to_vec();
            if factor.solve(&mut correction).is_some() && correction.iter().all(|v| v.is_finite()) {
                let mut covariance = Vec::with_capacity(size);
                let mut column = vec![0.0; size];
                let mut cov_ok = true;
                for index in 0..size {
                    column.fill(0.0);
                    column[index] = 1.0;
                    if factor.solve(&mut column).is_none()
                        || !column[index].is_finite()
                        || column[index] < 0.0
                    {
                        cov_ok = false;
                        break;
                    }
                    covariance.push(column[index]);
                }
                if cov_ok {
                    return Some((correction, covariance));
                }
            }
        }
    }
    let inverse = pseudoinvert_normal_matrix(&prepared, size)?;
    let correction: Vec<f64> = inverse
        .chunks_exact(size)
        .map(|row| row.iter().zip(gradient).map(|(&a, &b)| a * b).sum::<f64>())
        .collect();
    let covariance: Vec<f64> = (0..size)
        .map(|index| inverse[index * stride].max(0.0))
        .collect();
    (correction.iter().all(|v| v.is_finite()) && covariance.iter().all(|v| v.is_finite()))
        .then_some((correction, covariance))
}

/// Compute marginal standard errors for `free` parameters from the un-damped curvature matrix.
#[must_use]
pub fn parameter_errors_from_curvature(
    curvature: &[f64],
    total_params: usize,
    free: &[usize],
    samples: usize,
    cost: f64,
) -> Vec<f64> {
    let mut errors = vec![0.0; total_params];
    if free.is_empty()
        || samples <= free.len()
        || !cost.is_finite()
        || cost < 0.0
        || free.iter().any(|&param| param >= total_params)
    {
        return errors;
    }
    let variance = cost / (samples - free.len()) as f64;
    let covariance = invert_symmetric_positive_definite(curvature, free.len());
    for (column, &parameter) in free.iter().enumerate() {
        errors[parameter] = covariance.as_ref().map_or(f64::NAN, |cov| {
            (cov[column * (free.len() + 1)].max(0.0) * variance).sqrt()
        });
    }
    errors
}

fn failed_outcome(parameters: Vec<f64>, cost: f64, normal: Option<NormalSystem>) -> LmOutcome {
    LmOutcome {
        errors: vec![0.0; parameters.len()],
        parameters,
        cost,
        iterations: 0,
        converged: false,
        normal,
    }
}

fn valid_normal(eq: &NormalSystem, n_free: usize) -> bool {
    eq.cost.is_finite()
        && eq.gradient.len() == n_free
        && n_free.checked_mul(n_free) == Some(eq.curvature.len())
}

/// Run Levenberg-Marquardt nonlinear least squares with configurable stopping and damping rules.
pub fn solve_levenberg_marquardt(
    initial: &[f64],
    free: &[usize],
    samples: usize,
    config: &LmConfig,
    mut eval_normal: impl FnMut(&[f64]) -> Option<NormalSystem>,
    mut is_valid: impl FnMut(&[f64]) -> bool,
) -> LmOutcome {
    let mut values = initial.to_vec();
    let n_free = free.len();
    if free.iter().any(|&idx| idx >= values.len()) {
        return failed_outcome(values, f64::NAN, None);
    }
    let Some(mut equations) = eval_normal(&values) else {
        return failed_outcome(values, f64::NAN, None);
    };
    if !valid_normal(&equations, n_free) {
        let cost = equations.cost;
        return failed_outcome(values, cost, Some(equations));
    }
    if free.is_empty() || equations.cost <= config.cost_floor {
        return finish_outcome(values, equations, free, samples, 0, true, config, is_valid);
    }

    let stride = n_free + 1;
    let mut damping = config.initial_damping;
    let mut adaptive_increase = match config.damping_update {
        DampingUpdate::Adaptive {
            initial_increase, ..
        } => initial_increase,
        DampingUpdate::Factor { .. } => 2.0,
    };
    let mut iterations = 0;
    let mut converged = false;
    let mut trial = values.clone();
    let mut damped_buf = Vec::with_capacity(equations.curvature.len());
    let mut step = Vec::with_capacity(n_free);

    while iterations < config.max_iterations {
        if let DampingUpdate::Factor { max_damping, .. } = config.damping_update
            && damping > max_damping
        {
            break;
        }
        iterations += 1;

        if let Some(tol) = config.gradient_tolerance
            && equations.gradient.iter().all(|g| g.abs() <= tol)
        {
            converged = true;
            break;
        }
        if let Some((factor, power)) = config.scaled_gradient_tolerance
            && equations.gradient.iter().enumerate().all(|(i, g)| {
                let c = equations.curvature[i * stride];
                c > 0.0 && g.abs() <= factor * (power * c).sqrt()
            })
        {
            converged = true;
            break;
        }

        if !solve_damped_normal_into(
            &equations.curvature,
            &equations.gradient,
            damping,
            config.backend,
            config.ldlt_precision,
            config.zero_diagonal_replacement,
            &mut damped_buf,
            &mut step,
        ) {
            if config.return_on_factor_failure
                || !advance_rejection(&mut damping, &mut adaptive_increase, config.damping_update)
            {
                break;
            }
            continue;
        }

        trial.copy_from_slice(&values);
        for (&idx, &delta) in free.iter().zip(&step) {
            let next = values[idx] + delta;
            trial[idx] = if config.f32_step_rounding {
                f64::from(next as f32)
            } else {
                next
            };
        }

        let step_norm = norm(&step);
        let free_norm = free
            .iter()
            .map(|&idx| values[idx] * values[idx])
            .sum::<f64>()
            .sqrt();
        let valid_trial = is_valid(&trial);
        if valid_trial
            && let Some(tol) = config.step_tolerance
            && step_norm <= tol * (free_norm + tol)
        {
            if let Some(next_eq) = eval_normal(&trial)
                && valid_normal(&next_eq, n_free)
            {
                std::mem::swap(&mut values, &mut trial);
                equations = next_eq;
                converged = true;
            }
            break;
        }

        let mut evaluated_valid_trial = false;
        if valid_trial
            && let Some(candidate) = eval_normal(&trial)
            && valid_normal(&candidate, n_free)
        {
            evaluated_valid_trial = true;
            let predicted_ok = if config.require_predicted_reduction {
                let predicted = step
                    .iter()
                    .enumerate()
                    .map(|(i, &s)| {
                        s * (damping * s * candidate.curvature[i * stride] + candidate.gradient[i])
                    })
                    .sum::<f64>();
                predicted > 0.0
            } else {
                true
            };
            if candidate.cost < equations.cost && predicted_ok {
                let prev_cost = equations.cost;
                std::mem::swap(&mut values, &mut trial);
                equations = candidate;
                let hit_floor = equations.cost <= config.cost_floor;
                let hit_rel = config
                    .cost_rel_tolerance
                    .is_some_and(|tol| prev_cost - equations.cost <= tol * prev_cost);
                let hit_abs = config
                    .cost_abs_tolerance
                    .is_some_and(|tol| prev_cost - equations.cost < tol);
                if hit_floor || hit_rel || hit_abs {
                    converged = true;
                    break;
                }
                match config.damping_update {
                    DampingUpdate::Factor { decrease, .. } => damping *= decrease,
                    DampingUpdate::Adaptive {
                        decrease,
                        initial_increase,
                        ..
                    } => {
                        damping *= decrease;
                        adaptive_increase = initial_increase;
                    }
                }
                continue;
            }
            if let Some((max_damp, rel_tol)) = config.accept_stalled_relative
                && damping <= max_damp
                && (candidate.cost - equations.cost).abs() <= rel_tol * equations.cost
            {
                converged = true;
                break;
            }
        }

        if !advance_rejection(&mut damping, &mut adaptive_increase, config.damping_update) {
            // Match casacore Adaptive NOREDUCTION stopping only when an evaluable
            // valid trial failed to reduce cost (not on invalid/non-finite trials).
            if evaluated_valid_trial
                && matches!(config.damping_update, DampingUpdate::Adaptive { .. })
                && iterations < config.max_iterations
            {
                iterations += 1;
                converged = true;
            }
            break;
        }
    }

    if matches!(config.damping_update, DampingUpdate::Adaptive { .. }) {
        converged &= iterations < config.max_iterations;
    }
    finish_outcome(
        values, equations, free, samples, iterations, converged, config, is_valid,
    )
}

fn advance_rejection(
    damping: &mut f64,
    adaptive_increase: &mut f64,
    update: DampingUpdate,
) -> bool {
    match update {
        DampingUpdate::Factor {
            increase,
            max_damping,
            ..
        } => {
            *damping *= increase;
            *damping <= max_damping
        }
        DampingUpdate::Adaptive { max_increase, .. } => {
            *damping *= *adaptive_increase;
            *adaptive_increase *= 2.0;
            *adaptive_increase <= max_increase
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_outcome(
    mut values: Vec<f64>,
    equations: NormalSystem,
    free: &[usize],
    samples: usize,
    iterations: usize,
    mut converged: bool,
    config: &LmConfig,
    mut is_valid: impl FnMut(&[f64]) -> bool,
) -> LmOutcome {
    let cost = equations.cost;
    let mut errors = vec![0.0; values.len()];
    if converged && !free.is_empty() && config.final_cholesky_correction {
        if let Some(correction) =
            solve_symmetric_positive_definite(&equations.curvature, &equations.gradient)
        {
            for (&param, step) in free.iter().zip(correction) {
                let next = values[param] + step;
                values[param] = if config.f32_step_rounding {
                    f64::from(next as f32)
                } else {
                    next
                };
            }
        }
    } else if converged && !free.is_empty() && config.final_undamped_correction {
        if samples > free.len() {
            if let Some((correction, covariance)) = undamped_correction_and_covariance(
                &equations.curvature,
                &equations.gradient,
                config.zero_diagonal_replacement,
            ) {
                let improvement: f64 = correction
                    .iter()
                    .zip(&equations.gradient)
                    .map(|(d, g)| d * g)
                    .sum();
                let rms = ((cost - improvement).max(0.0) / (samples - free.len()) as f64).sqrt();
                for ((&param, step), cov_diag) in free.iter().zip(correction).zip(covariance) {
                    let next = values[param] + step;
                    values[param] = if config.f32_step_rounding {
                        f64::from(next as f32)
                    } else {
                        next
                    };
                    errors[param] = cov_diag.max(0.0).sqrt() * rms;
                }
                if config.validate_final_step && !is_valid(&values) {
                    converged = false;
                }
            } else {
                converged = false;
            }
        } else {
            converged = false;
        }
    } else if converged && samples > free.len() && !free.is_empty() {
        errors = parameter_errors_from_curvature(
            &equations.curvature,
            values.len(),
            free,
            samples,
            cost,
        );
    }

    LmOutcome {
        parameters: values,
        errors,
        cost,
        iterations,
        converged,
        normal: Some(equations),
    }
}

fn norm(values: &[f64]) -> f64 {
    values.iter().map(|v| v * v).sum::<f64>().sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fits_exponential_decay_with_casacore_ldlt() {
        let xs = [0.0_f64, 1.0, 2.0, 3.0, 4.0];
        let ys: Vec<f64> = xs.iter().map(|&x| 2.5 * (-0.7 * x).exp()).collect();
        let config = LmConfig {
            backend: LinearSolveBackend::CasacoreLdlt,
            ldlt_precision: 1e-12,
            gradient_tolerance: Some(1e-12),
            final_undamped_correction: true,
            ..Default::default()
        };
        let outcome = solve_levenberg_marquardt(
            &[1.8, -0.4],
            &[0, 1],
            xs.len(),
            &config,
            |params| {
                let mut sys = NormalSystem::new(2);
                for (&x, &y) in xs.iter().zip(&ys) {
                    let e = (params[1] * x).exp();
                    let pred = params[0] * e;
                    sys.add_sample(y - pred, &[e, pred * x], 1.0);
                }
                sys.mirror_lower_to_upper();
                Some(sys)
            },
            |_| true,
        );
        assert!(outcome.converged);
        assert!((outcome.parameters[0] - 2.5).abs() < 1e-10);
        assert!((outcome.parameters[1] + 0.7).abs() < 1e-10);
    }

    #[test]
    fn default_config_converges_immediately_at_exact_zero_residual() {
        let xs = [0.0, 1.0, 2.0, 3.0];
        let outcome = solve_levenberg_marquardt(
            &[2.0, 3.0],
            &[0, 1],
            xs.len(),
            &LmConfig::default(),
            |params| {
                let mut sys = NormalSystem::new(2);
                for &x in &xs {
                    let y = 2.0 + 3.0 * x;
                    sys.add_sample(y - (params[0] + params[1] * x), &[1.0, x], 1.0);
                }
                sys.mirror_lower_to_upper();
                Some(sys)
            },
            |_| true,
        );
        assert!(outcome.converged);
        assert_eq!(outcome.iterations, 0);
        assert_eq!(outcome.cost, 0.0);
    }

    #[test]
    fn undamped_correction_falls_back_on_near_singular_and_rejects_overflow() {
        for eps in [1e-15_f64, -1e-15_f64] {
            let (step, cov) = undamped_correction_and_covariance(
                [1.0, 1.0, 1.0, 1.0 + eps],
                &[1e-8, -1e-8],
                None,
            )
            .unwrap();
            assert!(
                step.iter().all(|v| v.abs() < 1e-6),
                "eps={eps}: step blew up to {step:?}"
            );
            assert!(
                cov.iter().all(|v| (0.0..10.0).contains(v)),
                "eps={eps}: bad covariance {cov:?}"
            );
        }
        assert!(
            undamped_correction_and_covariance([1e-300, 0.0, 0.0, 1e-300], &[1e300, 1.0], None)
                .is_none()
        );
    }

    #[test]
    fn step_tolerance_rejects_nan_and_adaptive_rejects_all_invalid_trials() {
        let mut calls = 0usize;
        let cfg_step = LmConfig {
            max_iterations: 5,
            step_tolerance: Some(10.0),
            cost_rel_tolerance: None,
            ..Default::default()
        };
        let out_nan = solve_levenberg_marquardt(
            &[1.0],
            &[0],
            2,
            &cfg_step,
            |_| {
                calls += 1;
                Some(if calls == 1 {
                    NormalSystem {
                        curvature: vec![1.0],
                        gradient: vec![0.5],
                        cost: 1.0,
                    }
                } else {
                    NormalSystem {
                        curvature: vec![1.0],
                        gradient: vec![f64::NAN],
                        cost: f64::NAN,
                    }
                })
            },
            |_| true,
        );
        assert!(!out_nan.converged);
        assert_eq!(out_nan.parameters, [1.0]);

        let cfg_adapt = LmConfig {
            max_iterations: 50,
            damping_update: DampingUpdate::Adaptive {
                decrease: 0.3,
                initial_increase: 2.0,
                max_increase: 1e10,
            },
            cost_rel_tolerance: None,
            ..Default::default()
        };
        let out_invalid = solve_levenberg_marquardt(
            &[1.0],
            &[0],
            2,
            &cfg_adapt,
            |_| {
                Some(NormalSystem {
                    curvature: vec![1.0],
                    gradient: vec![0.5],
                    cost: 1.0,
                })
            },
            |_| false,
        );
        assert!(!out_invalid.converged);

        let out_oob = solve_levenberg_marquardt(
            &[1.0],
            &[5],
            2,
            &LmConfig::default(),
            |_| {
                Some(NormalSystem {
                    curvature: vec![1.0],
                    gradient: vec![0.1],
                    cost: 1.0,
                })
            },
            |_| true,
        );
        assert!(!out_oob.converged);
        assert_eq!(
            parameter_errors_from_curvature(&[4.0], 1, &[0], 5, -1.0),
            [0.0]
        );
    }
}
