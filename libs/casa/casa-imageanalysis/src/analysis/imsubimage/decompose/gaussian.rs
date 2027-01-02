// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{LN_2, PI};

use casa_numerics::solve_symmetric_positive_definite;

use super::points::{Pixels, neighborhood};
use super::{ImageError, PixelSections, SubimagePlan};

pub(in crate::analysis::imsubimage) type Parameters = [f64; 9];

pub(super) struct FitOptions {
    pub(super) maximum_rms: f64,
    pub(super) retries: i64,
    pub(super) iterations: usize,
    pub(super) criterion: f64,
}

pub(super) fn estimate(pixels: &Pixels, points: &[usize]) -> Parameters {
    let mut parameters: Parameters = [0.; 9];
    if points.is_empty() {
        return parameters;
    }
    let rank = pixels.rank();
    let mut total = 0.;
    let mut first = [0.; 3];
    for &point in points {
        let value = f64::from(pixels.samples[point].value);
        parameters[0] = parameters[0].max(value);
        total += value;
        for (axis, sum) in first.iter_mut().enumerate().take(rank) {
            *sum += value * pixels.coordinate(pixels.samples[point].index, axis) as f64;
        }
    }
    if !total.is_finite() || total <= 0. {
        let point = pixels.position(points[0]);
        for axis in 0..rank {
            parameters[1 + axis] = point[axis] as f64;
            parameters[1 + rank + axis] = 1.;
        }
        return parameters;
    }
    let mean = first.map(|sum| sum / total);
    parameters[1..=rank].copy_from_slice(&mean[..rank]);
    let mut covariance = [[0.; 3]; 3];
    for &point in points {
        let value = f64::from(pixels.samples[point].value);
        let index = pixels.samples[point].index;
        let centered: [f64; 3] = std::array::from_fn(|axis| {
            if axis < rank {
                pixels.coordinate(index, axis) as f64 - mean[axis]
            } else {
                0.
            }
        });
        for i in 0..rank {
            for j in i..rank {
                covariance[i][j] += value * centered[i] * centered[j] / total;
            }
        }
    }
    let xx = covariance[0][0];
    let yy = covariance[1][1];
    let xy = covariance[0][1];
    let angle = 0.5 * (2. * xy / (xx - yy)).atan();
    let angle = if angle.is_nan() { 0. } else { angle };
    if rank == 2 {
        let width = (2.84 * yy.max(0.).sqrt()).max(1.);
        let ratio = (xx / yy).sqrt();
        parameters[3] = width;
        parameters[4] = if ratio.is_finite() && ratio > 0. {
            ratio.max(width.recip())
        } else {
            ((2.84 * xx.max(0.).sqrt()).max(1.) / width).max(width.recip())
        };
        parameters[5] = angle;
    } else {
        let zz = covariance[2][2];
        parameters[4] = (2.84 * xx.max(0.).sqrt()).max(1.);
        parameters[5] = (2.84 * yy.max(0.).sqrt()).max(1.);
        parameters[6] = (2.84 * zz.max(0.).sqrt()).max(1.);
        parameters[7] = angle;
        let phi = -0.5
            * (2. * covariance[0][2] / ((xx - zz) * angle.cos() + (yy - zz) * angle.sin())).atan();
        parameters[8] = if phi.is_nan() { 0. } else { phi };
    }
    parameters
}

pub(super) fn peak_estimates(
    pixels: &Pixels,
    group: &[usize],
    reader: &PixelSections<'_, f32>,
    plan: &SubimagePlan,
) -> Result<Vec<Parameters>, ImageError> {
    let rank = pixels.rank();
    let offsets = neighborhood(rank, 2);
    group
        .iter()
        .copied()
        .filter(|&point| {
            pixels
                .neighbors(point, &offsets)
                .all(|other| pixels.samples[other].value <= pixels.samples[point].value)
        })
        .map(|point| {
            let value = pixels.samples[point].value;
            let center = pixels.position(point);
            let mut width = [1.; 3];
            for (axis, entry) in width.iter_mut().enumerate().take(rank) {
                *entry = width_at_peak(reader, plan, &center, axis, value)?;
            }
            let mut parameters: Parameters = [0.; 9];
            parameters[0] = f64::from(value);
            for axis in 0..rank {
                parameters[axis + 1] = center[axis] as f64;
            }
            if rank == 2 {
                parameters[3] = width[1];
                parameters[4] = width[0] / width[1];
            } else {
                parameters[4..7].copy_from_slice(&width);
            }
            Ok(parameters)
        })
        .collect()
}

fn width_at_peak(
    reader: &PixelSections<'_, f32>,
    plan: &SubimagePlan,
    center: &[usize],
    axis: usize,
    peak: f32,
) -> Result<f64, ImageError> {
    let extent = plan.shape[axis];
    let source_axis = plan.kept_axes[axis];
    let rank = plan.selection.start.len();
    let unit = vec![1; rank];
    let stride = plan.selection.stride.as_deref().unwrap_or(&unit);
    let mut start = plan.selection.start.clone();
    for (&axis, &index) in plan.kept_axes.iter().zip(center) {
        start[axis] += index * stride[axis];
    }
    let mut shape = unit.clone();
    let threshold = peak * 0.25;
    let mut side = |forward: bool| {
        let limit = if forward {
            extent - 1 - center[axis]
        } else {
            center[axis]
        };
        let mut last = peak;
        let block = (128 / stride[source_axis]).max(1);
        for offset in (1..=limit).step_by(block) {
            let length = (limit + 1 - offset).min(block);
            let first = if forward {
                center[axis] + offset
            } else {
                center[axis] + 1 - offset - length
            };
            shape[source_axis] = length;
            start[source_axis] = plan.selection.start[source_axis] + first * stride[source_axis];
            let (line, mask) = reader.read(&start, &shape, stride)?;
            let values = line.as_slice_memory_order().expect("contiguous line");
            let valid = mask
                .as_ref()
                .map(|m| m.as_slice_memory_order().expect("contiguous mask"));
            for step in 0..length {
                let index = if forward { step } else { length - 1 - step };
                let value = if valid.is_none_or(|mask| mask[index]) && values[index].is_finite() {
                    values[index]
                } else {
                    0.
                };
                let distance = (offset + step) as f32;
                if value < threshold {
                    return Ok::<_, ImageError>((
                        Some(distance - (threshold - value) / (last - value)),
                        value,
                    ));
                }
                if value > last {
                    return Ok((Some(distance), value));
                }
                last = value;
            }
        }
        Ok((None, last))
    };
    let (left, _) = side(false)?;
    let (right, last) = side(true)?;
    let width = match (left, right) {
        (Some(a), Some(b)) => (a + b) / 2.,
        (Some(a), None) | (None, Some(a)) => a,
        (None, None) => (extent - 1 - center[axis]) as f32 * (peak - threshold) / (peak - last),
    };
    Ok(if width.is_finite() && width > 0. {
        f64::from(width)
    } else {
        extent as f64
    })
}

#[derive(Clone, Copy)]
struct Observation {
    position: [f64; 3],
    value: f64,
}

pub(super) fn fit(
    pixels: &Pixels,
    points: &[usize],
    mut estimates: Vec<Parameters>,
    options: &FitOptions,
) -> Vec<Parameters> {
    if estimates.is_empty() || points.is_empty() {
        return estimates;
    }
    let scale = points
        .iter()
        .map(|&point| f64::from(pixels.samples[point].value))
        .fold(0., f64::max);
    if scale == 0. || !scale.is_finite() {
        return estimates;
    }
    let rank = pixels.rank();
    let sample = points
        .iter()
        .map(|&point| {
            let index = pixels.samples[point].index;
            let position = std::array::from_fn(|i| {
                if i < rank {
                    pixels.coordinate(index, i) as f64
                } else {
                    0.
                }
            });
            Observation {
                position,
                value: f64::from(pixels.samples[point].value) / scale,
            }
        })
        .collect::<Vec<_>>();
    for component in &mut estimates {
        component[0] /= scale;
    }
    let mut solution = optimize(&sample, &estimates, rank, options, scale).unwrap_or(estimates);
    for component in &mut solution {
        component[0] *= scale;
    }
    solution
}

pub(in crate::analysis::imsubimage) enum WindowFit {
    Point,
    DefaultWidth,
    Fitted(Parameters),
}

const FIT_2D: FitOptions = FitOptions {
    maximum_rms: -1.,
    retries: 0,
    iterations: 1000,
    criterion: 0.0001,
};

pub(in crate::analysis::imsubimage) struct SkyFit {
    pub(in crate::analysis::imsubimage) gaussians: Vec<Parameters>,
    pub(in crate::analysis::imsubimage) offset: f64,
    pub(in crate::analysis::imsubimage) offset_error: f64,
}

fn sky_observation(([x, y], pixel): ([f64; 2], f32)) -> Observation {
    Observation {
        position: [x, y, 0.],
        value: f64::from(pixel),
    }
}

// Fit2D's initial guess uses absolute moments above five percent of the
// largest magnitude. Lower samples still enter the least-squares fit.
fn moment_seed(samples: impl Iterator<Item = Observation>, scale: f64) -> Option<Parameters> {
    const FACTOR: f64 = 4. * LN_2;
    let clip = f64::from((0.05 * scale) as f32);
    let mut signed_sum = 0.;
    let mut moments = [0.; 6];
    for row in samples {
        let magnitude = row.value.abs();
        if magnitude > clip {
            let [x, y, _] = row.position;
            signed_sum += row.value;
            for (sum, term) in moments.iter_mut().zip([1., x, y, x * y, x * x, y * y]) {
                *sum += magnitude * term;
            }
        }
    }
    let [sum, x, y, xy, xx, yy] = moments;
    let x = x / sum;
    let y = y / sum;
    let xy = xy / sum - x * y;
    let xx = xx / sum - x * x;
    let yy = yy / sum - y * y;
    let span = (xx - yy).hypot(2. * xy);
    let major = (FACTOR * (xx + yy + span)).sqrt();
    let minor = (FACTOR * (xx + yy - span)).sqrt();
    if minor <= 0. || !major.is_finite() || !minor.is_finite() {
        return None;
    }
    let angle = 0.5 * (2. * xy).atan2(yy - xx);
    let height = signed_sum.signum() * FACTOR * sum / (PI * major * minor);
    let major = 0.95 * major;
    let ratio = minor / major;
    if !height.is_finite() || !ratio.is_finite() || major <= 0. || ratio <= 0. {
        return None;
    }
    Some([height, x, y, major, ratio, -angle, 0., 0., 0.])
}

pub(in crate::analysis::imsubimage) fn fit_window(
    pixels: impl IntoIterator<Item = ([f64; 2], f32)>,
    peak: f64,
) -> WindowFit {
    let mut samples: Vec<_> = pixels.into_iter().map(sky_observation).collect();
    if samples.len() < 6 || !peak.is_finite() || samples.iter().any(|row| !row.value.is_finite()) {
        return WindowFit::Point;
    }
    let scale = samples.iter().map(|row| row.value.abs()).fold(0., f64::max);
    if scale <= 0. || !scale.is_finite() {
        return WindowFit::Point;
    }
    let Some(mut seed) = moment_seed(samples.iter().copied(), scale) else {
        return WindowFit::Point;
    };
    seed[0] = peak / scale;
    for row in &mut samples {
        row.value /= scale;
    }
    let Some(mut result) =
        optimize(&samples, &[seed], 2, &FIT_2D, scale).and_then(|mut fit| fit.pop())
    else {
        return WindowFit::DefaultWidth;
    };
    result[0] *= scale;
    WindowFit::Fitted(result)
}

pub(in crate::analysis::imsubimage) fn fit_sky(
    pixels: impl Iterator<Item = ([f64; 2], f32)> + Clone,
    shape: [usize; 2],
    provided: Option<(&[Parameters], &[[bool; 6]])>,
    zero_level: Option<(f64, bool)>,
) -> Option<SkyFit> {
    if zero_level.is_some_and(|(value, _)| !value.is_finite()) {
        return None;
    }
    if let Some((seeds, fixed)) = provided
        && (seeds.len() != fixed.len()
            || seeds
                .iter()
                .any(|p| !p[..6].iter().all(|v| v.is_finite()) || p[3] <= 0. || p[4] <= 0.))
    {
        return None;
    }
    let unscaled = pixels.map(sky_observation);
    let mut selected = 0;
    let mut extremum: Option<Observation> = None;
    for row in unscaled.clone() {
        if !row.value.is_finite() {
            return None;
        }
        selected += 1;
        if extremum.is_none_or(|old| (row.value.abs(), row.value) > (old.value.abs(), old.value)) {
            extremum = Some(row);
        }
    }
    let extremum = extremum?;
    let default = || {
        let [x, y, _] = extremum.position;
        let width = (shape[0].max(shape[1]) / 2).max(1) as f64;
        [extremum.value, x, y, width, 0.9, -PI / 2., 0., 0., 0.]
    };
    let scale = extremum
        .value
        .abs()
        .max(zero_level.map_or(0., |(offset, _)| offset.abs()));
    let scale = if scale > 0. { scale } else { 1. };
    if !scale.is_finite() {
        return None;
    }
    let (mut gaussians, fixed) = provided.map_or_else(
        || {
            (
                vec![moment_seed(unscaled.clone(), scale).unwrap_or_else(default)],
                None,
            )
        },
        |(seeds, fixed)| (seeds.to_vec(), Some(fixed)),
    );
    let samples = unscaled.map(|mut row| {
        row.value /= scale;
        row
    });
    for seed in &mut gaussians {
        seed[0] /= scale;
    }
    let offset = zero_level.map_or(0., |(value, _)| value / scale);
    let fit_offset = zero_level.is_some_and(|(_, fixed)| !fixed);
    let solver = Solver {
        observations: samples,
        observation_count: selected,
        variables: parameters(gaussians.len(), 2, fixed, fit_offset),
        rank: 2,
        scale,
    };
    if selected < solver.variables.len() {
        return None;
    }
    let mut fit = solver.optimize(Model { gaussians, offset }, &FIT_2D)?;
    let offset_error = if fit_offset {
        solver.offset_error(&fit) * scale
    } else {
        0.
    };
    for component in &mut fit.gaussians {
        normalize_shape(component, 2);
        component[0] *= scale;
    }
    Some(SkyFit {
        gaussians: fit.gaussians,
        offset: fit.offset * scale,
        offset_error,
    })
}

fn optimize(
    observations: &[Observation],
    seeds: &[Parameters],
    rank: usize,
    options: &FitOptions,
    scale: f64,
) -> Option<Vec<Parameters>> {
    let mut variables = parameters(seeds.len(), rank, None, false);
    if observations.len() <= seeds.len() {
        variables.retain(|parameter| {
            matches!(*parameter, Parameter::Gaussian(i, 0) if i + observations.len() >= seeds.len())
        });
    }
    let solver = Solver {
        observations: observations.iter().copied(),
        observation_count: observations.len(),
        variables,
        rank,
        scale,
    };
    solver
        .optimize(
            Model {
                gaussians: seeds.to_vec(),
                offset: 0.,
            },
            options,
        )
        .map(|mut model| {
            for component in &mut model.gaussians {
                normalize_shape(component, rank);
            }
            model.gaussians
        })
}

#[derive(Clone, Copy)]
enum Parameter {
    Gaussian(usize, usize),
    Offset,
}

fn parameters(
    count: usize,
    rank: usize,
    fixed: Option<&[[bool; 6]]>,
    fit_offset: bool,
) -> Vec<Parameter> {
    let mut parameters: Vec<_> = (0..count)
        .flat_map(|i| {
            (0..rank * 3).filter_map(move |j| {
                fixed
                    .is_none_or(|fixed| !fixed[i][j])
                    .then_some(Parameter::Gaussian(i, j))
            })
        })
        .collect();
    parameters.extend(fit_offset.then_some(Parameter::Offset));
    parameters
}

#[derive(Clone)]
struct Model {
    gaussians: Vec<Parameters>,
    offset: f64,
}

impl Model {
    fn is_valid(&self, rank: usize) -> bool {
        let widths = if rank == 2 { 3..5 } else { 4..7 };
        self.offset.is_finite()
            && self.gaussians.iter().all(|p| {
                p[..rank * 3].iter().all(|v| v.is_finite())
                    && p[widths.clone()].iter().all(|&width| width > 0.)
            })
    }

    fn value(&self, rank: usize, position: [f64; 3]) -> f64 {
        self.gaussians
            .iter()
            .map(|p| gaussian(p, rank, position))
            .sum::<f64>()
            + self.offset
    }

    fn value_and_slopes(
        &self,
        rank: usize,
        position: [f64; 3],
        variables: &[Parameter],
        slope: &mut [f64],
    ) -> f64 {
        let mut total = self.offset;
        let mut comp_grads = [[0.0_f64; 9]; 16];
        let count = self.gaussians.len();
        if count <= comp_grads.len() {
            for (i, p) in self.gaussians.iter().enumerate() {
                let (v, g) = gaussian_with_grad(p, rank, position);
                comp_grads[i] = g;
                total += v;
            }
            for (entry, &param) in slope.iter_mut().zip(variables) {
                *entry = match param {
                    Parameter::Gaussian(i, j) => comp_grads[i][j],
                    Parameter::Offset => 1.,
                };
            }
        } else {
            let mut grads = Vec::with_capacity(count);
            for p in &self.gaussians {
                let (v, g) = gaussian_with_grad(p, rank, position);
                grads.push(g);
                total += v;
            }
            for (entry, &param) in slope.iter_mut().zip(variables) {
                *entry = match param {
                    Parameter::Gaussian(i, j) => grads[i][j],
                    Parameter::Offset => 1.,
                };
            }
        }
        total
    }

    fn adjust(&mut self, changes: impl IntoIterator<Item = (Parameter, f64)>) {
        for (parameter, delta) in changes {
            match parameter {
                Parameter::Gaussian(i, j) => self.gaussians[i][j] += delta,
                Parameter::Offset => self.offset += delta,
            }
        }
    }
}

struct Solver<I> {
    observations: I,
    observation_count: usize,
    variables: Vec<Parameter>,
    rank: usize,
    scale: f64,
}

impl<I: Iterator<Item = Observation> + Clone> Solver<I> {
    fn optimize(&self, seeds: Model, options: &FitOptions) -> Option<Model> {
        if self.observation_count == 0 {
            return None;
        }
        let mut best = None;
        let mut best_cost = f64::INFINITY;
        let precision = f64::EPSILON * self.observation_count as f64;
        let retries = if options.retries < 0 {
            self.rank * seeds.gaussians.len()
        } else {
            options.retries as usize
        };
        for attempt in 0..=retries {
            let mut model = seeds.clone();
            if attempt > 0 && !model.gaussians.is_empty() {
                let count = model.gaussians.len();
                let component = (attempt - 1) % count;
                let factor = [0.8, 1.25, 0.55, 1.55][((attempt - 1) / count) % 4];
                let width_count = if self.rank == 2 { 1 } else { self.rank };
                for width in
                    &mut model.gaussians[component][self.rank + 1..self.rank + 1 + width_count]
                {
                    *width *= factor;
                }
            }
            if let Some((model, score)) = self.refine(model, options, precision)
                && score < best_cost
            {
                best_cost = score;
                best = Some(model);
            }
            if best.is_some()
                && (self.scale * (best_cost / self.observation_count as f64).sqrt()
                    <= options.maximum_rms
                    || best_cost <= precision)
            {
                break;
            }
        }
        best
    }

    fn cost(&self, model: &Model) -> f64 {
        self.observations
            .clone()
            .map(|row| (row.value - model.value(self.rank, row.position)).powi(2))
            .sum()
    }

    fn refine(
        &self,
        mut model: Model,
        options: &FitOptions,
        precision: f64,
    ) -> Option<(Model, f64)> {
        if self.observation_count == 0 || !model.is_valid(self.rank) {
            return None;
        }
        let mut score = self.cost(&model);
        if !score.is_finite() {
            return None;
        }
        if self.variables.is_empty() {
            return Some((model, score));
        }
        let mut converged = score <= precision;
        let mut damping = 1.0;
        let mut candidate = model.clone();
        let criterion = (options.criterion * 0.1).powi(2);
        let step_tol = options.criterion * 1e-2;
        let step_small = |current: &Model, step: &[f64]| -> bool {
            self.variables.iter().zip(step).all(|(&param, &delta)| {
                let value = match param {
                    Parameter::Gaussian(index, slot) => current.gaussians[index][slot],
                    Parameter::Offset => current.offset,
                };
                delta.abs() <= step_tol * value.abs().max(1.0)
            })
        };
        for _ in 0..options.iterations {
            if converged {
                break;
            }
            let linearize = |row: Observation, slope: &mut [f64]| -> f64 {
                let predicted =
                    model.value_and_slopes(self.rank, row.position, &self.variables, slope);
                row.value - predicted
            };
            let Some(step) = damped_step_fused(
                self.observations.clone(),
                self.variables.len(),
                damping,
                linearize,
            ) else {
                damping *= 10.;
                if damping > 1e12 {
                    break;
                }
                continue;
            };
            let step_ok = step_small(&model, &step);
            candidate.clone_from(&model);
            candidate.adjust(self.variables.iter().copied().zip(step));
            if !candidate.is_valid(self.rank) {
                damping *= 10.;
                if damping > 1e12 {
                    break;
                }
                continue;
            }
            let cost = self.cost(&candidate);
            if cost.is_finite() && cost < score {
                model.clone_from(&candidate);
                converged = cost <= precision
                    || ((score - cost <= criterion * score) && damping <= 1.0 && step_ok);
                score = cost;
                damping = (damping * 0.1).max(1e-15);
            } else if cost.is_finite()
                && damping < 1.0
                && (score - cost).abs() <= criterion * score
                && step_ok
            {
                converged = true;
            } else {
                damping *= 10.;
                if damping > 1e12 {
                    break;
                }
            }
        }
        if converged {
            let mut polish_damp = 1e-12;
            for _ in 0..6 {
                let linearize = |row: Observation, slope: &mut [f64]| -> f64 {
                    let predicted =
                        model.value_and_slopes(self.rank, row.position, &self.variables, slope);
                    row.value - predicted
                };
                let Some(step) = damped_step_fused(
                    self.observations.clone(),
                    self.variables.len(),
                    polish_damp,
                    linearize,
                ) else {
                    polish_damp *= 10.;
                    if polish_damp > 1e-3 {
                        break;
                    }
                    continue;
                };
                candidate.clone_from(&model);
                candidate.adjust(self.variables.iter().copied().zip(step));
                if !candidate.is_valid(self.rank) {
                    polish_damp *= 10.;
                    if polish_damp > 1e-3 {
                        break;
                    }
                    continue;
                }
                let cost = self.cost(&candidate);
                if cost.is_finite() && cost < score {
                    model.clone_from(&candidate);
                    score = cost;
                    polish_damp = (polish_damp * 0.1).max(1e-15);
                } else {
                    polish_damp *= 10.;
                    if polish_damp > 1e-3 {
                        break;
                    }
                }
            }
        }
        (converged && model.is_valid(self.rank) && score.is_finite()).then_some((model, score))
    }

    fn offset_error(&self, model: &Model) -> f64 {
        let count = self.variables.len() - 1;
        let degrees = self.observation_count.saturating_sub(self.variables.len()) as f64;
        if degrees == 0. {
            return f64::NAN;
        }
        // The offset column is one for every row. Remove its projection onto
        // the fitted Gaussian columns to obtain the Schur complement of the
        // normal matrix: n - (Jᵀ1)ᵀ (JᵀJ)⁻¹ (Jᵀ1).
        let mut precision = self.observation_count as f64;
        if count > 0 {
            let gaussian_vars = &self.variables[..count];
            let linearize = |row: Observation, slope: &mut [f64]| -> f64 {
                let _ = model.value_and_slopes(self.rank, row.position, gaussian_vars, slope);
                1.
            };
            let Some((projection, rhs)) =
                damped_step_fused_with_rhs(self.observations.clone(), count, 0., linearize)
            else {
                return f64::NAN;
            };
            precision -= rhs
                .iter()
                .zip(&projection)
                .map(|(&right, &weight)| right * weight)
                .sum::<f64>();
        }
        if !precision.is_finite() || precision <= 0. {
            return f64::NAN;
        }
        let cost = self.cost(model);
        if !cost.is_finite() {
            return f64::NAN;
        }
        (cost / degrees / precision).sqrt()
    }
}

fn normalize_shape(component: &mut Parameters, rank: usize) {
    if rank == 2 {
        if component[4] > 1. {
            component[3] *= component[4];
            component[4] = component[4].recip();
            component[5] += PI / 2.;
        }
        component[5] = component[5].rem_euclid(std::f64::consts::TAU);
    } else {
        for (angle, width) in [(7, 5), (8, 6)] {
            let position = (component[angle] + PI / 2.).rem_euclid(PI) - PI / 2.;
            component[angle] = if position.abs() > PI / 4. {
                component.swap(4, width);
                position - position.signum() * PI / 2.
            } else {
                position
            };
        }
    }
}

pub(in crate::analysis::imsubimage) fn evaluate_sky(
    parameters: &Parameters,
    position: [f64; 2],
) -> f64 {
    gaussian(parameters, 2, [position[0], position[1], 0.])
}

#[cfg(test)]
fn damped_step(
    observations: impl Iterator<Item = Observation> + Clone,
    size: usize,
    damping: f64,
    linearize: impl Fn(Observation, &mut [f64]),
    residual: impl Fn(Observation) -> f64,
) -> Option<Vec<f64>> {
    damped_step_fused(observations, size, damping, |row, slope| {
        linearize(row, slope);
        residual(row)
    })
}

fn damped_step_fused(
    observations: impl Iterator<Item = Observation> + Clone,
    size: usize,
    damping: f64,
    linearize: impl Fn(Observation, &mut [f64]) -> f64,
) -> Option<Vec<f64>> {
    damped_step_fused_with_rhs(observations, size, damping, linearize).map(|(solution, _)| solution)
}

fn damped_step_fused_with_rhs(
    observations: impl Iterator<Item = Observation> + Clone,
    size: usize,
    damping: f64,
    linearize: impl Fn(Observation, &mut [f64]) -> f64,
) -> Option<(Vec<f64>, Vec<f64>)> {
    const DENSE_LIMIT: usize = 512;
    let mut rhs = vec![0.; size];
    let mut slope = vec![0.; size];
    let mut diagonal = vec![0.; size];
    let mut gram = (size <= DENSE_LIMIT).then(|| vec![0.; size * size]);
    for row in observations.clone() {
        let residual = linearize(row, &mut slope);
        for (i, &entry) in slope.iter().enumerate() {
            rhs[i] += entry * residual;
            diagonal[i] += entry * entry;
            if let Some(gram) = &mut gram {
                for (output, &other) in gram[i * size + i + 1..(i + 1) * size]
                    .iter_mut()
                    .zip(&slope[i + 1..])
                {
                    *output += entry * other;
                }
            }
        }
    }
    let regularization = diagonal
        .iter()
        .map(|&entry| entry * damping + 1e-18)
        .collect::<Vec<_>>();
    if let Some(mut gram) = gram {
        let mut scale = vec![0.; size];
        for i in 0..size {
            let diag = diagonal[i] + regularization[i];
            if !diag.is_finite() || diag <= 0. {
                return None;
            }
            scale[i] = diag.sqrt();
        }
        let mut scaled_rhs = vec![0.; size];
        for i in 0..size {
            scaled_rhs[i] = rhs[i] / scale[i];
            gram[i * size + i] = 1.0;
            for j in i + 1..size {
                let value = gram[i * size + j] / (scale[i] * scale[j]);
                gram[i * size + j] = value;
                gram[j * size + i] = value;
            }
        }
        let mut solution = solve_symmetric_positive_definite(&gram, &scaled_rhs)?;
        for (entry, &s) in solution.iter_mut().zip(&scale) {
            *entry /= s;
            if !entry.is_finite() {
                return None;
            }
        }
        return Some((solution, rhs));
    }

    // Apply the full JᵀJ across all components, streaming the Jacobian rows
    // to keep solver storage linear for crowded islands.
    let initial_rhs = rhs.clone();
    let dot = |a: &[f64], b: &[f64]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>();
    for (entry, extra) in diagonal.iter_mut().zip(&regularization) {
        *entry += extra;
    }
    let mut direction = rhs
        .iter()
        .zip(&diagonal)
        .map(|(r, d)| r / d)
        .collect::<Vec<_>>();
    let mut rho = dot(&rhs, &direction);
    if !rho.is_finite() {
        return None;
    }
    let tolerance = rho * 1e-16;
    let mut solution = vec![0.; size];
    let mut product = vec![0.; size];
    for _ in 0..size.min(128) {
        if rho <= tolerance {
            break;
        }
        for ((out, &lambda), &step) in product.iter_mut().zip(&regularization).zip(&direction) {
            *out = lambda * step;
        }
        for row in observations.clone() {
            let _ = linearize(row, &mut slope);
            let projection = dot(&slope, &direction);
            for (entry, derivative) in product.iter_mut().zip(&slope) {
                *entry += projection * derivative;
            }
        }
        let step = rho / dot(&direction, &product);
        if !step.is_finite() || step <= 0. {
            return None;
        }
        for i in 0..size {
            solution[i] += step * direction[i];
            rhs[i] -= step * product[i];
        }
        let next: f64 = rhs.iter().zip(&diagonal).map(|(r, d)| r * r / d).sum();
        if !next.is_finite() {
            return None;
        }
        for i in 0..size {
            direction[i] = rhs[i] / diagonal[i] + (next / rho) * direction[i];
        }
        rho = next;
    }
    solution
        .iter()
        .all(|v| v.is_finite())
        .then_some((solution, initial_rhs))
}

fn gaussian(p: &Parameters, rank: usize, position: [f64; 3]) -> f64 {
    let x = position[0] - p[1];
    let y = position[1] - p[2];
    let shape = if rank == 2 {
        let (sin, cos) = p[5].sin_cos();
        let long = (-sin * x + cos * y) / p[3];
        let short = (cos * x + sin * y) / (p[3] * p[4]);
        long * long + short * short
    } else {
        let z = position[2] - p[3];
        let (st, ct) = p[7].sin_cos();
        let (sp, cp) = p[8].sin_cos();
        let first = (ct * cp * x + st * y - ct * sp * z) / p[4];
        let second = (-st * cp * x + ct * y + st * sp * z) / p[5];
        let third = (sp * x + cp * z) / p[6];
        first * first + second * second + third * third
    };
    p[0] * (-4. * LN_2 * shape).exp()
}

fn gaussian_with_grad(p: &Parameters, rank: usize, position: [f64; 3]) -> (f64, Parameters) {
    let x = position[0] - p[1];
    let y = position[1] - p[2];
    let mut grad = [0.0; 9];
    if rank == 2 {
        let (sin, cos) = p[5].sin_cos();
        let inv_w = p[3].recip();
        let inv_r = p[4].recip();
        let inv_minor = inv_w * inv_r;
        let long = (-sin * x + cos * y) * inv_w;
        let short = (cos * x + sin * y) * inv_minor;
        let shape = long * long + short * short;
        let exp_term = (-4. * LN_2 * shape).exp();
        if exp_term == 0.0 {
            return (0.0, grad);
        }
        let val = p[0] * exp_term;
        let k = 8. * LN_2 * val;
        grad[0] = exp_term;
        grad[1] = k * (-long * sin * inv_w + short * cos * inv_minor);
        grad[2] = k * (long * cos * inv_w + short * sin * inv_minor);
        grad[3] = k * shape * inv_w;
        grad[4] = k * short * short * inv_r;
        grad[5] = k * long * short * (p[4] - inv_r);
        (val, grad)
    } else {
        let z = position[2] - p[3];
        let (st, ct) = p[7].sin_cos();
        let (sp, cp) = p[8].sin_cos();
        let a = ct * cp * x + st * y - ct * sp * z;
        let b = -st * cp * x + ct * y + st * sp * z;
        let c = sp * x + cp * z;
        let inv4 = p[4].recip();
        let inv5 = p[5].recip();
        let inv6 = p[6].recip();
        let first = a * inv4;
        let second = b * inv5;
        let third = c * inv6;
        let shape = first * first + second * second + third * third;
        let exp_term = (-4. * LN_2 * shape).exp();
        if exp_term == 0.0 {
            return (0.0, grad);
        }
        let val = p[0] * exp_term;
        let k = 8. * LN_2 * val;
        grad[0] = exp_term;
        grad[1] = k * (first * ct * cp * inv4 - second * st * cp * inv5 + third * sp * inv6);
        grad[2] = k * (first * st * inv4 + second * ct * inv5);
        grad[3] = k * (-first * ct * sp * inv4 + second * st * sp * inv5 + third * cp * inv6);
        grad[4] = k * first * first * inv4;
        grad[5] = k * second * second * inv5;
        grad[6] = k * third * third * inv6;
        grad[7] = -k * (first * b * inv4 - second * a * inv5);
        grad[8] = -k
            * (first * (-ct * c) * inv4
                + second * (st * c) * inv5
                + third * (cp * x - sp * z) * inv6);
        (val, grad)
    }
}

#[cfg(test)]
mod tests {
    use super::{Observation, Parameters, damped_step, gaussian, gaussian_with_grad};

    #[test]
    fn analytic_gaussian_gradients_match_central_differences() {
        let p2: Parameters = [3.2, 12.5, -4.3, 6.4, 0.72, 1.15, 0., 0., 0.];
        let pos = [14.1, -2.8, 1.7];
        let (v2, g2) = gaussian_with_grad(&p2, 2, pos);
        assert!((v2 - gaussian(&p2, 2, pos)).abs() < 1e-15);
        for j in 0..6 {
            let h = 1e-7;
            let mut plus = p2;
            let mut minus = p2;
            plus[j] += h;
            minus[j] -= h;
            let fd = (gaussian(&plus, 2, pos) - gaussian(&minus, 2, pos)) / (2. * h);
            assert!(
                (g2[j] - fd).abs() < 1e-8,
                "2d param {j}: analytic={} fd={fd}",
                g2[j]
            );
        }

        let p3: Parameters = [2.4, 1.5, -0.8, 3.1, 4.2, 2.9, 5.1, 0.43, -0.27];
        let (v3, g3) = gaussian_with_grad(&p3, 3, pos);
        assert!((v3 - gaussian(&p3, 3, pos)).abs() < 1e-15);
        for j in 0..9 {
            let h = 1e-7;
            let mut plus = p3;
            let mut minus = p3;
            plus[j] += h;
            minus[j] -= h;
            let fd = (gaussian(&plus, 3, pos) - gaussian(&minus, 3, pos)) / (2. * h);
            assert!(
                (g3[j] - fd).abs() < 1e-8,
                "3d param {j}: analytic={} fd={fd}",
                g3[j]
            );
        }
    }

    #[test]
    fn large_fit_solves_the_coupled_damped_system() {
        const SIZE: usize = 513;
        let rows = (0..SIZE)
            .map(|i| Observation {
                position: [i as f64, 0., 0.],
                value: 1. + (i as f64).sin(),
            })
            .collect::<Vec<_>>();
        let damping = 0.01;
        let linearize = |row: Observation, slope: &mut [f64]| {
            let index = row.position[0] as usize;
            slope.fill(0.);
            slope[index] = 1.;
            slope[(index + 1) % SIZE] = 0.25;
        };
        let result = damped_step(rows.iter().copied(), SIZE, damping, linearize, |row| {
            row.value
        })
        .unwrap();
        let residual = (0..SIZE)
            .map(|i| result[i] + 0.25 * result[(i + 1) % SIZE] - rows[i].value)
            .collect::<Vec<_>>();
        for i in 0..SIZE {
            let error = residual[i]
                + 0.25 * residual[(i + SIZE - 1) % SIZE]
                + damping * (1. + 0.25_f64.powi(2)) * result[i];
            assert!(error.abs() < 5e-6, "normal equation {i}: {error}");
        }
    }

    #[test]
    fn fit_sky_recovers_offset_two_gaussian_seed() {
        let nx = 64;
        let ny = 64;
        let g0: Parameters = [1.5, 16.0, 16.0, 7.0, 0.6, 0.5, 0., 0., 0.];
        let g1: Parameters = [3.0, 44.0, 32.0, 12.0, 0.5, 1.0, 0., 0., 0.];
        let mut pixels = Vec::with_capacity(nx * ny);
        for y in 0..ny {
            for x in 0..nx {
                let pos = [x as f64, y as f64, 0.];
                let v = super::gaussian(&g0, 2, pos) + super::gaussian(&g1, 2, pos);
                pixels.push(([x as f64, y as f64], v as f32));
            }
        }
        let seeds = [
            [1.0, 16.0, 16.0, 6.0, 0.5, 0.5, 0., 0., 0.],
            [2.5, 34.0, 40.0, 14.0, 0.5, 1.0, 0., 0., 0.],
        ];
        let fixed = [[false; 6]; 2];
        let fit = super::fit_sky(pixels.into_iter(), [nx, ny], Some((&seeds, &fixed)), None)
            .expect("offset two-Gaussian fit should converge");
        assert!((fit.gaussians[1][1] - 44.0).abs() < 1e-3);
        assert!((fit.gaussians[1][2] - 32.0).abs() < 1e-3);
        assert!((fit.gaussians[0][0] - 1.5).abs() < 1e-3);
    }

    #[test]
    fn gaussian_with_grad_overflowing_shape_is_zero_not_nan() {
        let p2: Parameters = [3.0, 0.0, 0.0, 1.0, 0.5, 0.3, 0., 0., 0.];
        let (v2, g2) = gaussian_with_grad(&p2, 2, [1e200, 0.0, 0.0]);
        assert_eq!(v2, 0.0);
        assert!(g2.iter().all(|&x| x == 0.0));

        let p3: Parameters = [3.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 0.3, 0.4];
        let (v3, g3) = gaussian_with_grad(&p3, 3, [1e200, 0.0, 0.0]);
        assert_eq!(v3, 0.0);
        assert!(g3.iter().all(|&x| x == 0.0));
    }

    #[test]
    fn fit_sky_guards_non_finite_offset_and_bad_seeds_and_computes_exact_offset_error() {
        let nx = 25;
        let ny = 25;
        let truth: Parameters = [5.0, 12.0, 12.0, 6.0, 0.7, 0.4, 0., 0., 0.];
        let mut pixels = Vec::with_capacity(nx * ny);
        for y in 0..ny {
            for x in 0..nx {
                let noise = 0.05 * (((x * 17 + y * 31) % 13) as f64 - 6.0) / 6.0;
                let v = super::gaussian(&truth, 2, [x as f64, y as f64, 0.]) + 0.5 + noise;
                pixels.push(([x as f64, y as f64], v as f32));
            }
        }
        assert!(
            super::fit_sky(
                pixels.iter().copied(),
                [nx, ny],
                None,
                Some((f64::NAN, false))
            )
            .is_none()
        );
        assert!(
            super::fit_sky(
                pixels.iter().copied(),
                [nx, ny],
                None,
                Some((f64::INFINITY, false))
            )
            .is_none()
        );
        let bad_seed = [[5.0, 12.0, 12.0, 0.0, 0.7, 0.4, 0., 0., 0.]];
        assert!(
            super::fit_sky(
                pixels.iter().copied(),
                [nx, ny],
                Some((&bad_seed, &[[false; 6]])),
                None
            )
            .is_none()
        );
        assert!(
            super::fit_sky(
                pixels.iter().copied(),
                [nx, ny],
                Some((&[truth], &[])),
                None
            )
            .is_none()
        );

        let fit = super::fit_sky(pixels.iter().copied(), [nx, ny], None, Some((0.2, false)))
            .expect("Gaussian + offset should converge");
        assert!((fit.offset - 0.5).abs() < 0.02);
        assert!(fit.offset_error.is_finite() && fit.offset_error > 0.0);

        // Verify Schur-complement offset_error against direct 7x7 normal inverse.
        let mut jt_j = vec![0.0; 7 * 7];
        let mut rss = 0.0;
        let g = fit.gaussians[0];
        for ([x, y], val) in &pixels {
            let (pred, grad) = gaussian_with_grad(&g, 2, [*x, *y, 0.]);
            let r = f64::from(*val) - (pred + fit.offset);
            rss += r * r;
            let row = [grad[0], grad[1], grad[2], grad[3], grad[4], grad[5], 1.0];
            for i in 0..7 {
                for j in 0..7 {
                    jt_j[i * 7 + j] += row[i] * row[j];
                }
            }
        }
        let inv = casa_numerics::invert_symmetric_positive_definite(&jt_j, 7)
            .expect("invertible 7x7 normal matrix");
        let expected_err = (rss / (pixels.len() - 7) as f64 * inv[6 * 7 + 6]).sqrt();
        assert!(
            (fit.offset_error - expected_err).abs() < 1e-10,
            "schur={} dense={expected_err}",
            fit.offset_error
        );
    }
}
