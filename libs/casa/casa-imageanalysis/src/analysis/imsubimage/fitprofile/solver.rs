// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_numerics::levenberg_marquardt::{
    DampingUpdate, LinearSolveBackend, LmConfig, NormalSystem, parameter_errors_from_curvature,
    solve_levenberg_marquardt,
};
use casa_numerics::solve_weighted_least_squares;

use super::curve::Curve;

#[derive(Clone, Copy)]
pub(super) struct Sample {
    pub(super) x: f64,
    pub(super) y: f64,
    pub(super) weight: f64,
}

pub(super) struct Solution {
    pub(super) values: Vec<f64>,
    pub(super) errors: Vec<f64>,
    pub(super) iterations: usize,
    pub(super) converged: bool,
}

// MomentCalcBase uses casacore's Float NonLinearFitLM. Its iteration limit
// and final undamped correction affect whether low-SNR profiles are masked.
pub(super) fn solve_moment_gaussian(curve: &Curve, samples: &[Sample]) -> Option<Vec<f64>> {
    const ITERATIONS: usize = 50;
    const EPSILON: f64 = 1e-6;
    let count = curve.parameters.len();
    if samples.len() < count {
        return None;
    }
    let free: Vec<_> = (0..count).collect();
    let config = LmConfig {
        max_iterations: ITERATIONS - 1,
        initial_damping: 0.001,
        damping_update: DampingUpdate::Adaptive {
            decrease: 0.3,
            initial_increase: 2.0,
            max_increase: 1e10,
        },
        backend: LinearSolveBackend::Cholesky,
        f32_step_rounding: true,
        gradient_tolerance: Some(EPSILON),
        step_tolerance: Some(EPSILON),
        cost_rel_tolerance: None,
        require_predicted_reduction: true,
        final_cholesky_correction: true,
        return_on_factor_failure: true,
        ..Default::default()
    };
    let outcome = solve_levenberg_marquardt(
        &curve.parameters,
        &free,
        samples.len(),
        &config,
        |params| Some(normal_equations(curve, params, &free, samples)),
        |_| true,
    );
    outcome.converged.then_some(outcome.parameters)
}

pub(super) fn solve(curve: &Curve, samples: &[Sample]) -> Option<Solution> {
    solve_profile(curve, samples, false)
}

pub(super) fn solve_channel_profiles(curve: &Curve, samples: &[Sample]) -> Option<Solution> {
    solve_profile(curve, samples, true)
}

fn solve_profile(
    curve: &Curve,
    samples: &[Sample],
    allow_underdetermined: bool,
) -> Option<Solution> {
    let free: Vec<_> = curve
        .fixed
        .iter()
        .enumerate()
        .filter_map(|(index, &fixed)| (!fixed).then_some(index))
        .collect();
    let has_errors = samples.len() > free.len();
    let determined =
        samples.len() >= free.len() || (!samples.is_empty() && curve.spectral.is_some());
    if !determined && !allow_underdetermined {
        return None;
    }
    let values = curve.parameters.clone();
    let score = cost(curve, &values, samples);
    if !score.is_finite() {
        return None;
    }
    if curve.is_linear() && samples.len() >= free.len() && !free.is_empty() {
        let values = linear_solution(curve, values, &free, samples)?;
        let score = cost(curve, &values, samples);
        let errors = if has_errors {
            uncertainty(curve, &values, &free, samples, score)
        } else {
            vec![0.; values.len()]
        };
        return Some(Solution {
            values,
            errors,
            iterations: 1,
            converged: true,
        });
    }
    if !allow_underdetermined && !free.is_empty() {
        let mut solution = solve_image_profile(curve, samples, &free, values);
        if !has_errors {
            solution.errors.fill(0.0);
        }
        return Some(solution);
    }
    let power = samples
        .iter()
        .map(|row| row.weight * row.y * row.y)
        .sum::<f64>();
    let precision = 16. * f64::EPSILON * power.max(f64::MIN_POSITIVE);
    let config = LmConfig {
        max_iterations: 200,
        initial_damping: 0.001,
        damping_update: DampingUpdate::Factor {
            decrease: 0.25,
            increase: 10.0,
            max_damping: 1e12,
        },
        backend: LinearSolveBackend::Cholesky,
        scaled_gradient_tolerance: Some((128.0 * f64::EPSILON, power)),
        cost_rel_tolerance: Some(1e-9),
        cost_floor: precision,
        accept_stalled_relative: Some((0.001, 1e-9)),
        ..Default::default()
    };
    let outcome = solve_levenberg_marquardt(
        &values,
        &free,
        samples.len(),
        &config,
        |params| Some(normal_equations(curve, params, &free, samples)),
        |candidate| curve.valid_widths(candidate),
    );
    let errors = if outcome.converged && has_errors && !free.is_empty() {
        outcome.errors
    } else {
        vec![0.; outcome.parameters.len()]
    };
    Some(Solution {
        values: outcome.parameters,
        errors,
        iterations: outcome.iterations,
        converged: outcome.converged,
    })
}

fn solve_image_profile(
    curve: &Curve,
    samples: &[Sample],
    free: &[usize],
    values: Vec<f64>,
) -> Solution {
    // ImageProfileFitter uses SpectralFit's double-precision LM policy:
    // stopping on an absolute gradient or a relative parameter increment,
    // then taking one undamped correction for the final estimate.
    const EPSILON: f64 = 1e-8;
    let components = curve
        .lines
        .iter()
        .enumerate()
        .filter(|&(index, line)| {
            line.multiplet.is_none()
                || index == 0
                || line.multiplet != curve.lines[index - 1].multiplet
        })
        .count()
        + usize::from(curve.polynomial.is_some())
        + usize::from(curve.spectral.is_some());
    let maximum = 50 + 10 * components;
    // With fixed peaks, every free derivative is a shape derivative and
    // its gradient scales as intensity squared. Retain the amplitude
    // scaling correction for these fits with dim lines.
    let gradient_floor = if curve.fits_only_line_shapes() {
        let intensity = samples
            .iter()
            .fold(0_f64, |peak, sample| peak.max(sample.y.abs()));
        EPSILON * intensity.min(1.).powi(2)
    } else {
        EPSILON
    };
    let config = LmConfig {
        max_iterations: maximum,
        initial_damping: 0.001,
        damping_update: DampingUpdate::Adaptive {
            decrease: 0.3,
            initial_increase: 2.0,
            max_increase: 1e10,
        },
        backend: LinearSolveBackend::CasacoreLdlt,
        ldlt_precision: 0.0,
        zero_diagonal_replacement: Some(1.0),
        gradient_tolerance: Some(gradient_floor),
        step_tolerance: Some(EPSILON),
        cost_rel_tolerance: None,
        require_predicted_reduction: true,
        final_undamped_correction: samples.len() > free.len(),
        validate_final_step: true,
        return_on_factor_failure: true,
        ..Default::default()
    };
    let mut outcome = solve_levenberg_marquardt(
        &values,
        free,
        samples.len(),
        &config,
        |params| Some(normal_equations(curve, params, free, samples)),
        |candidate| curve.valid_widths(candidate),
    );
    if outcome.converged && !free.is_empty() {
        if samples.len() <= free.len() {
            let eq = normal_equations(curve, &outcome.parameters, free, samples);
            if let Some((correction, _)) =
                casa_numerics::levenberg_marquardt::undamped_correction_and_covariance(
                    eq.curvature,
                    &eq.gradient,
                    Some(1.0),
                )
            {
                let mut next = outcome.parameters.clone();
                for (&param, delta) in free.iter().zip(correction) {
                    next[param] += delta;
                }
                if curve.valid_widths(&next) {
                    outcome.parameters = next;
                }
            }
        } else if outcome.errors.iter().all(|&e| e == 0.0) {
            let final_cost = cost(curve, &outcome.parameters, samples);
            if final_cost > 0.0 {
                outcome.errors = uncertainty(curve, &outcome.parameters, free, samples, final_cost);
            }
        }
    }
    Solution {
        values: outcome.parameters,
        errors: outcome.errors,
        iterations: outcome.iterations,
        converged: outcome.converged,
    }
}

fn linear_solution(
    curve: &Curve,
    mut values: Vec<f64>,
    free: &[usize],
    samples: &[Sample],
) -> Option<Vec<f64>> {
    if values.len() == 1 && curve.polynomial.is_some() {
        // The normal equation for a constant is the weighted mean.
        let (sum, weight) = samples.iter().fold((0., 0.), |(sum, weight), sample| {
            (sum + sample.weight * sample.y, weight + sample.weight)
        });
        values[0] = sum / weight;
        return (weight > 0. && values[0].is_finite()).then_some(values);
    }
    let mut slopes = vec![0.; values.len()];
    let mut scale = vec![0_f64; free.len()];
    let mut rows: Vec<_> = samples
        .iter()
        .map(|sample| {
            curve.gradient(&values, sample.x, &mut slopes);
            let basis = free
                .iter()
                .zip(&mut scale)
                .map(|(&parameter, scale)| {
                    let slope = slopes[parameter];
                    *scale = scale.max(slope.abs());
                    slope
                })
                .collect::<Vec<_>>();
            let residual = sample.y - curve.fitted_value(&values, sample.x);
            (basis, residual, sample.weight)
        })
        .collect();
    if scale.iter().any(|&value| value == 0. || !value.is_finite()) {
        return None;
    }
    for (basis, _, _) in &mut rows {
        for (value, scale) in basis.iter_mut().zip(&scale) {
            *value /= scale;
        }
    }
    let solution = solve_weighted_least_squares(&rows, free.len())?;
    for ((&parameter, step), scale) in free.iter().zip(solution).zip(scale) {
        values[parameter] += step / scale;
    }
    Some(values)
}

fn uncertainty(
    curve: &Curve,
    values: &[f64],
    free: &[usize],
    samples: &[Sample],
    score: f64,
) -> Vec<f64> {
    let equations = normal_equations(curve, values, free, samples);
    parameter_errors_from_curvature(
        &equations.curvature,
        values.len(),
        free,
        samples.len(),
        score,
    )
}

fn cost(curve: &Curve, parameters: &[f64], samples: &[Sample]) -> f64 {
    samples
        .iter()
        .map(|row| row.weight * (row.y - curve.fitted_value(parameters, row.x)).powi(2))
        .sum()
}

fn normal_equations(
    curve: &Curve,
    parameters: &[f64],
    free: &[usize],
    samples: &[Sample],
) -> NormalSystem {
    let count = free.len();
    let mut system = NormalSystem::new(count);
    let mut slopes = vec![0.; parameters.len()];
    let mut free_slopes = vec![0.; count];
    for row in samples {
        let residual = row.y - curve.fitted_value(parameters, row.x);
        curve.gradient(parameters, row.x, &mut slopes);
        for (slot, &parameter) in free_slopes.iter_mut().zip(free) {
            *slot = slopes[parameter];
        }
        system.add_sample(residual, &free_slopes, row.weight);
    }
    system.mirror_lower_to_upper();
    system
}
