// SPDX-License-Identifier: LGPL-3.0-or-later
//! Piecewise cubic models with continuous first and second derivatives.

use std::sync::Arc;

use super::linear_fit::{FitScratch, LinearFit, PreparedDesign};

pub(super) const INVALID_FIT_ARGUMENT: &str =
    "sakura_LSQFitCubicSplineFloat() failed -- InvalidArgument";

pub(super) struct PreparedSpline {
    channels: usize,
    pieces: usize,
    included: Vec<bool>,
    boundaries: Vec<usize>,
    knots: Vec<f64>,
    linear: LinearFit,
    design: Option<PreparedDesign>,
}

/// Choose the knots at the same quantiles of the original fit mask as
/// libsakura. Clipping does not move the knots during a refit.
fn boundaries(mask: &[bool], pieces: usize) -> Vec<usize> {
    let valid = mask
        .iter()
        .enumerate()
        .filter_map(|(channel, &included)| included.then_some(channel))
        .collect::<Vec<_>>();
    std::iter::once(0)
        .chain((1..pieces).map(|piece| {
            let index = (valid.len() as u128 * piece as u128).div_ceil(pieces as u128);
            valid[index as usize]
        }))
        .chain(std::iter::once(mask.len()))
        .collect()
}

fn build_spline(channels: usize, included: &[bool], pieces: usize, terms: usize) -> PreparedSpline {
    let boundaries = boundaries(included, pieces);
    let scale = (channels - 1) as f64;
    let knots = boundaries[1..pieces]
        .iter()
        .map(|&index| index as f64 / scale)
        .collect::<Vec<_>>();
    // The truncated-power basis ensures continuity at every internal knot.
    let mut basis = vec![0.0_f64; terms * channels];
    basis[..channels].fill(1.0);
    for channel in 0..channels {
        let x = channel as f64 / scale;
        let x2 = x * x;
        basis[channels + channel] = x;
        basis[2 * channels + channel] = x2;
        basis[3 * channels + channel] = x2 * x;
    }
    for (knot_idx, (&knot_channel, &knot)) in boundaries[1..pieces].iter().zip(&knots).enumerate() {
        let row = &mut basis[(4 + knot_idx) * channels..(5 + knot_idx) * channels];
        for (channel, slot) in row.iter_mut().enumerate().skip(knot_channel) {
            let dx = channel as f64 / scale - knot;
            if dx > 0.0 {
                *slot = dx * dx * dx;
            }
        }
    }
    let linear = LinearFit {
        basis,
        channels,
        terms,
        unit_first_term: true,
        segment_ends: boundaries[1..].to_vec(),
        failure: "sakura_LSQFitCubicSplineFloat() failed -- NG",
    };
    PreparedSpline {
        channels,
        pieces,
        included: included.to_vec(),
        boundaries,
        knots,
        linear,
        design: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fit_in_place(
    spectrum: &mut [f32],
    included: &[bool],
    pieces: usize,
    clip_sigma: f64,
    max_fits: usize,
    need_rms: bool,
    prepared: &mut Option<Arc<PreparedSpline>>,
    scratch: &mut FitScratch,
) -> Result<Option<(f32, bool, Vec<usize>)>, String> {
    let channels = spectrum.len();
    let terms = pieces.checked_add(3).ok_or("Too many spline pieces.")?;
    if terms > channels {
        return Err("sakura_CreateLSQFitContextFloat() failed -- InvalidArgument".into());
    }
    if included.iter().filter(|&&valid| valid).count() < terms {
        return Ok(None);
    }
    let cache_hit = prepared.as_ref().is_some_and(|cached| {
        cached.channels == channels && cached.pieces == pieces && cached.included == included
    });
    if !cache_hit {
        let mut fresh = build_spline(channels, included, pieces, terms);
        let outcome = fresh.linear.solve_in_place(
            spectrum,
            included,
            clip_sigma,
            max_fits,
            need_rms,
            Some(&mut fresh.design),
            scratch,
        );
        let boundaries = fresh.boundaries.clone();
        let knots = fresh.knots.clone();
        *prepared = Some(Arc::new(fresh));
        let Some((rms, clipped_used)) = outcome? else {
            return Ok(None);
        };
        let scale = (channels - 1) as f64;
        scratch.coefficients = table_coefficients(&scratch.coefficients, &knots, scale);
        return Ok(Some((rms, clipped_used, boundaries)));
    }
    let cached = prepared.as_mut().expect("cache hit");
    let outcome = if let Some(shared) = cached.design.as_ref() {
        cached.linear.solve_in_place_with_shared_design(
            spectrum, included, clip_sigma, max_fits, need_rms, shared, scratch,
        )?
    } else if let Some(inner) = Arc::get_mut(cached) {
        inner.linear.solve_in_place(
            spectrum,
            included,
            clip_sigma,
            max_fits,
            need_rms,
            Some(&mut inner.design),
            scratch,
        )?
    } else {
        let mut fresh = build_spline(channels, included, pieces, terms);
        let result = fresh.linear.solve_in_place(
            spectrum,
            included,
            clip_sigma,
            max_fits,
            need_rms,
            Some(&mut fresh.design),
            scratch,
        );
        *cached = Arc::new(fresh);
        result?
    };
    let Some((rms, clipped_used)) = outcome else {
        return Ok(None);
    };
    let scale = (channels - 1) as f64;
    scratch.coefficients = table_coefficients(&scratch.coefficients, &cached.knots, scale);
    Ok(Some((rms, clipped_used, cached.boundaries.clone())))
}

fn table_coefficients(solution: &[f64], knots: &[f64], scale: f64) -> Vec<f64> {
    let mut terms = [solution[0], solution[1], solution[2], solution[3]];
    let mut coefficients = Vec::with_capacity((knots.len() + 1) * terms.len());
    let units = [1., scale, scale * scale, scale.powi(3)];
    coefficients.extend(
        terms
            .into_iter()
            .zip(units)
            .map(|(value, unit)| value / unit),
    );
    for (&knot, &delta) in knots.iter().zip(&solution[4..]) {
        terms[0] -= delta * knot.powi(3);
        terms[1] += 3. * delta * knot * knot;
        terms[2] -= 3. * delta * knot;
        terms[3] += delta;
        coefficients.extend(
            terms
                .into_iter()
                .zip(units)
                .map(|(value, unit)| value / unit),
        );
    }
    coefficients
}

pub(super) fn subtract(
    spectrum: &mut [f32],
    coefficients: &[f64],
    boundaries: &[usize],
) -> Result<(), String> {
    if boundaries.first() != Some(&0)
        || boundaries.last() != Some(&spectrum.len())
        || boundaries.windows(2).any(|pair| pair[0] >= pair[1])
        || coefficients.len() != 4 * boundaries.len().saturating_sub(1)
    {
        return Err("Invalid boundaries or coefficients in cubic-spline baseline table.".into());
    }
    for (pair, terms) in boundaries.windows(2).zip(coefficients.as_chunks::<4>().0) {
        for (channel, sample) in spectrum[pair[0]..pair[1]].iter_mut().enumerate() {
            let x = (channel + pair[0]) as f64;
            let baseline = terms.iter().rev().fold(0., |value, term| value * x + term);
            *sample -= baseline as f32;
        }
    }
    Ok(())
}
