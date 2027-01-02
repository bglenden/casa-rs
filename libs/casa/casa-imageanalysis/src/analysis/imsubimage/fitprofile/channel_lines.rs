// SPDX-License-Identifier: LGPL-3.0-or-later

use super::curve::Curve;
use super::models::{LineEstimate, LineKind, ProfileModels};
use super::solver::{Sample, solve_channel_profiles};

/// A spectral line model evaluated in channel coordinates.
#[derive(Debug, Clone, Copy)]
pub enum ChannelLineShape {
    /// Gaussian amplitude, center, and full width at half maximum.
    Gaussian,
    /// Lorentzian amplitude, center, and full width at half maximum.
    Lorentzian,
}

/// Fitted spectral components in the same order as the initial estimates.
pub struct ChannelLineFit {
    /// Amplitude, center and full width at half maximum for each line.
    pub parameters: Vec<[f64; 3]>,
    /// Standard errors for each fitted parameter.
    pub errors: Vec<[f64; 3]>,
    /// The nonlinear solver reached its convergence threshold.
    pub converged: bool,
}

/// Fit a sum of line profiles on the unmasked channels of a spectrum.
pub fn fit_channel_lines(
    spectrum: &[f32],
    mask: &[bool],
    shape: ChannelLineShape,
    estimates: &[[f64; 3]],
) -> Option<ChannelLineFit> {
    if spectrum.len() != mask.len() || estimates.is_empty() {
        return None;
    }
    let kind = match shape {
        ChannelLineShape::Gaussian => LineKind::Gaussian,
        ChannelLineShape::Lorentzian => LineKind::Lorentzian,
    };
    let lines = estimates
        .iter()
        .map(|&values| LineEstimate {
            kind,
            values,
            fixed: [false; 3],
        })
        .collect::<Vec<_>>();
    let curve = Curve::new(&ProfileModels::default(), &lines, None);
    let samples = spectrum
        .iter()
        .zip(mask)
        .enumerate()
        .filter_map(|(channel, (&value, &include))| {
            (include && value.is_finite()).then_some(Sample {
                x: channel as f64,
                y: f64::from(value),
                weight: 1.,
            })
        })
        .collect::<Vec<_>>();
    let fit = solve_channel_profiles(&curve, &samples);
    Some(fit.map_or_else(
        || ChannelLineFit {
            parameters: vec![[f64::NAN; 3]; estimates.len()],
            errors: vec![[f64::NAN; 3]; estimates.len()],
            converged: false,
        },
        |fit| {
            ChannelLineFit {
                parameters: fit
                    .values
                    .as_chunks::<3>()
                    .0
                    .iter()
                    .map(|&[amp, center, width]| [amp, center, width.abs()])
                    .collect(),
                errors: fit.errors.as_chunks::<3>().0.to_vec(),
                converged: fit.converged,
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::f64::consts::LN_2;

    use super::*;

    #[test]
    fn fit_channel_lines_handles_non_finite_negative_fwhm_zero_width_and_empty_mask() {
        let mut spectrum: Vec<f32> = (0..31)
            .map(|ch| {
                let z = (ch as f64 - 15.0) / 4.0;
                (5.0 * (-4.0 * LN_2 * z * z).exp()) as f32
            })
            .collect();
        spectrum[3] = f32::NAN;
        spectrum[27] = f32::INFINITY;
        let mask = vec![true; spectrum.len()];

        let fit = fit_channel_lines(
            &spectrum,
            &mask,
            ChannelLineShape::Gaussian,
            &[[4.5, 14.5, -3.5]],
        )
        .expect("valid input lengths");
        assert!(fit.converged);
        let [amp, center, width] = fit.parameters[0];
        assert!((amp - 5.0).abs() < 1e-4, "amp={amp}");
        assert!((center - 15.0).abs() < 1e-4, "center={center}");
        assert!(width > 0.0 && (width - 4.0).abs() < 1e-4, "width={width}");

        let zero_w = fit_channel_lines(
            &spectrum,
            &mask,
            ChannelLineShape::Gaussian,
            &[[5.0, 15.5, 0.0]],
        )
        .expect("zero-width returns non-converged fit");
        assert!(!zero_w.converged);
        assert!(zero_w.parameters[0].iter().all(|v| v.is_nan()));

        let all_masked = fit_channel_lines(
            &spectrum,
            &vec![false; spectrum.len()],
            ChannelLineShape::Gaussian,
            &[[5.0, 15.0, 4.0]],
        )
        .expect("empty mask returns non-converged fit");
        assert!(!all_masked.converged);
        assert!(all_masked.parameters[0].iter().all(|v| v.is_nan()));
    }
}
