// SPDX-License-Identifier: LGPL-3.0-or-later
//! A transfer field's spectral fit across its windows, as CASA's
//! `fluxscale` reports it (`SolvableVisJones::fluxscale`, #931).
//!
//! CASA fits a polynomial in `log10(f / f0)` to `log10 S`, where `f0`
//! is the windows' geometric mean frequency. Retain the default order-one
//! arithmetic, and use the shared weighted solver for other degrees.

/// One window's flux density for the fit.
#[derive(Debug, Clone, Copy)]
pub(super) struct WindowFlux {
    /// The window's solution frequency, CASA's `freq`.
    pub(super) frequency_hz: f64,
    pub(super) flux_density_jy: f64,
    pub(super) flux_density_error_jy: f64,
}

/// A field's fit, as CASA's return reports it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SpectralFit {
    /// `fitRefFreq`, `f0`.
    pub(super) ref_frequency_hz: f64,
    /// `fitFluxd`, `10^a0`.
    pub(super) fluxd: f64,
    /// `fitFluxdErr`.
    pub(super) fluxd_err: f64,
    /// `spidx`, `[a0, a1]`.
    pub(super) spidx: Vec<f64>,
    /// `spidxerr`.
    pub(super) spidx_err: Vec<f64>,
    /// `covarMat`, empty when nothing was fitted.
    pub(super) covariance: Vec<Vec<f64>>,
}

/// The fit of `windows`' flux densities, as CASA makes it:
///
/// - No window leaves CASA's zeros, and one is its own flux density at its
///   frequency, with no fit.
/// - More are fitted by least squares in `log10 S` against `log10 f` less
///   its mean, each window weighted by `(S / σ)²`; a window with no error
///   carries no weight, as casacore's `GenericL2Fit` skips a zero sigma.
/// - `covarMat` is the inverse of the normal matrix, and the coefficients'
///   errors are the roots of its diagonal scaled by `sqrt(χ² / (n - 2))`,
///   which is zero when the fit has no degree of freedom; the flux
///   density's error is `ln 10 · 10^a0 · σ(a0)`.
/// - Windows that cannot determine both coefficients (fewer than two with
///   an error, or one frequency) give NaN coefficients rather than a fit.
///
/// Probed against CASA 6.7.6.14 with one, two and three windows.
pub(super) fn spectral_fit(windows: &[WindowFlux]) -> SpectralFit {
    let unfitted = |ref_frequency_hz, fluxd| SpectralFit {
        ref_frequency_hz,
        fluxd,
        fluxd_err: 0.0,
        spidx: vec![0.0; 2],
        spidx_err: vec![0.0; 2],
        covariance: Vec::new(),
    };
    match windows {
        [] => unfitted(0.0, 0.0),
        [window] => unfitted(window.frequency_hz, window.flux_density_jy),
        _ => fit(windows),
    }
}

/// Upper bound on requested log-frequency polynomial degree to prevent OOM allocations.
pub(super) const MAX_FITORDER: i32 = 64;

pub(super) fn effective_order(requested: i32, windows: usize) -> usize {
    let requested = if requested < 0 { 1 } else { requested as usize };
    requested.min(windows.saturating_sub(1))
}

pub(super) fn spectral_fit_order(windows: &[WindowFlux], requested: i32) -> SpectralFit {
    let requested = if requested < 0 {
        tracing::warn!(
            requested,
            "negative fitorder: using fitorder=1, as CASA advertises"
        );
        1
    } else {
        (requested.min(MAX_FITORDER)) as usize
    };
    if requested == 1 {
        return spectral_fit(windows);
    }
    let order = effective_order(requested as i32, windows.len());
    if windows.len() > 1 && order < requested {
        tracing::warn!(
            requested,
            order,
            "reducing underdetermined spectral fit degree"
        );
    }
    let mut result = match windows {
        [] => spectral_fit(windows),
        [window] => SpectralFit {
            ref_frequency_hz: window.frequency_hz,
            fluxd: window.flux_density_jy,
            fluxd_err: 0.,
            spidx: Vec::new(),
            spidx_err: Vec::new(),
            covariance: Vec::new(),
        },
        _ => polynomial_fit(windows, order),
    };
    result.spidx.resize(requested + 1, 0.);
    result.spidx_err.resize(requested + 1, 0.);
    result
}

fn mean_log_frequency(windows: &[WindowFlux]) -> Option<f64> {
    if windows.is_empty()
        || windows
            .iter()
            .any(|window| !(window.frequency_hz.is_finite() && window.frequency_hz > 0.0))
    {
        return None;
    }
    let mean = windows
        .iter()
        .map(|window| window.frequency_hz.log10())
        .sum::<f64>()
        / windows.len() as f64;
    mean.is_finite().then_some(mean)
}

fn valid_weighted_point(window: &WindowFlux) -> Option<(f64, f64)> {
    if !(window.frequency_hz.is_finite()
        && window.frequency_hz > 0.0
        && window.flux_density_jy.is_finite()
        && window.flux_density_jy > 0.0
        && window.flux_density_error_jy.is_finite()
        && window.flux_density_error_jy > 0.0)
    {
        return None;
    }
    let sigma = window.flux_density_error_jy / window.flux_density_jy;
    let weight = 1.0 / (sigma * sigma);
    (sigma.is_finite() && sigma > 0.0 && weight.is_finite() && weight > 0.0)
        .then(|| (window.flux_density_jy.log10(), weight))
}

fn nan_fit(ref_frequency_hz: f64, size: usize) -> SpectralFit {
    SpectralFit {
        ref_frequency_hz,
        fluxd: f64::NAN,
        fluxd_err: 0.0,
        spidx: vec![f64::NAN; size],
        spidx_err: vec![f64::NAN; size],
        covariance: vec![vec![f64::NAN; size]; size],
    }
}

fn distinct_frequency_count(points: &[(Vec<f64>, f64, f64)], order: usize) -> usize {
    if order == 0 {
        return usize::from(!points.is_empty());
    }
    let mut xs = points.iter().map(|point| point.0[1]).collect::<Vec<_>>();
    xs.sort_by(f64::total_cmp);
    xs.dedup();
    xs.len()
}

fn invert_normal_matrix(normal: &[f64], size: usize, column_norms: Option<&[f64]>) -> Vec<f64> {
    let Some(norms) = column_norms else {
        return casa_numerics::invert_symmetric_positive_definite(normal, size)
            .unwrap_or_else(|| vec![f64::NAN; size * size]);
    };
    let mut scaled = vec![0.0; size * size];
    for i in 0..size {
        for j in 0..size {
            scaled[i * size + j] = normal[i * size + j] / (norms[i] * norms[j]);
        }
    }
    let Some(mut inverse) = casa_numerics::invert_symmetric_positive_definite(&scaled, size) else {
        return vec![f64::NAN; size * size];
    };
    for i in 0..size {
        for j in 0..size {
            inverse[i * size + j] /= norms[i] * norms[j];
        }
    }
    if inverse.iter().all(|value| value.is_finite()) {
        inverse
    } else {
        vec![f64::NAN; size * size]
    }
}

fn polynomial_fit(windows: &[WindowFlux], order: usize) -> SpectralFit {
    let size = order + 1;
    let Some(mean_log_frequency) = mean_log_frequency(windows) else {
        return nan_fit(0.0, size);
    };
    let mut points = windows
        .iter()
        .filter_map(|window| {
            let (y, weight) = valid_weighted_point(window)?;
            let x = window.frequency_hz.log10() - mean_log_frequency;
            let mut basis = vec![1.; size];
            for index in 1..size {
                basis[index] = basis[index - 1] * x;
            }
            Some((basis, y, weight))
        })
        .collect::<Vec<_>>();
    let mut normal = vec![0.; size * size];
    for (basis, _, weight) in &points {
        for i in 0..size {
            for j in 0..size {
                normal[i * size + j] += weight * basis[i] * basis[j];
            }
        }
    }
    // The SVD's absolute cutoff can discard a determined high power on
    // a narrow band. Normalize the weighted columns for both the solve
    // and Cholesky covariance inversion while preserving the original
    // minimum-norm convention when repeated frequencies are underdetermined.
    let normalize = order > 1
        && distinct_frequency_count(&points, order) >= size
        && (0..size).all(|i| normal[i * size + i].is_finite() && normal[i * size + i] > 0.);
    let column_norms = normalize.then(|| {
        (0..size)
            .map(|i| normal[i * size + i].sqrt())
            .collect::<Vec<_>>()
    });
    if let Some(norms) = &column_norms {
        for (i, &norm) in norms.iter().enumerate() {
            for (basis, _, _) in &mut points {
                basis[i] /= norm;
            }
        }
    }
    let mut coefficients = casa_numerics::solve_weighted_least_squares(&points, size)
        .unwrap_or_else(|| vec![f64::NAN; size]);
    let covariance = invert_normal_matrix(&normal, size, column_norms.as_deref());
    let chi_square = points
        .iter()
        .map(|(basis, y, weight)| {
            let prediction = basis
                .iter()
                .zip(&coefficients)
                .map(|(x, a)| x * a)
                .sum::<f64>();
            weight * (y - prediction).powi(2)
        })
        .sum::<f64>();
    let free = points.len().saturating_sub(size);
    let unit_error = if free > 0 {
        (chi_square / free as f64).sqrt()
    } else {
        0.
    };
    let errors = (0..size)
        .map(|index| covariance[index * size + index].sqrt() * unit_error)
        .collect::<Vec<_>>();
    if let Some(norms) = &column_norms {
        for (coefficient, &norm) in coefficients.iter_mut().zip(norms) {
            *coefficient /= norm;
        }
    }
    let fluxd = 10_f64.powf(coefficients[0]);
    SpectralFit {
        ref_frequency_hz: 10_f64.powf(mean_log_frequency),
        fluxd,
        fluxd_err: if errors[0] > 0. {
            std::f64::consts::LN_10 * fluxd * errors[0]
        } else {
            0.
        },
        spidx: coefficients,
        spidx_err: errors,
        covariance: covariance.chunks(size).map(<[f64]>::to_vec).collect(),
    }
}

fn fit(windows: &[WindowFlux]) -> SpectralFit {
    let Some(mean_log_frequency) = mean_log_frequency(windows) else {
        return nan_fit(0.0, 2);
    };
    let ref_frequency_hz = 10.0_f64.powf(mean_log_frequency);
    // `(x, y, weight)` of each window with a valid positive error.
    let points = windows
        .iter()
        .filter_map(|window| {
            let (y, weight) = valid_weighted_point(window)?;
            Some((window.frequency_hz.log10() - mean_log_frequency, y, weight))
        })
        .collect::<Vec<_>>();
    let has_distinct_x = points.len() >= 2 && points.iter().any(|point| point.0 != points[0].0);
    let max_weight = points.iter().map(|point| point.2).fold(0.0_f64, f64::max);
    if !has_distinct_x || !(max_weight.is_finite() && max_weight > 0.0) {
        return nan_fit(ref_frequency_hz, 2);
    }
    // Scale weights by `max_weight` and center `x` at the weighted mean so the
    // determinant `sum_u * s_xx` cannot cancel spuriously or overflow `f64`.
    let mut sum_u = 0.0;
    let mut sum_ux = 0.0;
    let mut sum_uy = 0.0;
    for &(x, y, weight) in &points {
        let u = weight / max_weight;
        sum_u += u;
        sum_ux += u * x;
        sum_uy += u * y;
    }
    let x_bar = sum_ux / sum_u;
    let y_bar = sum_uy / sum_u;
    let mut s_xx = 0.0;
    let mut s_xy = 0.0;
    for &(x, y, weight) in &points {
        let u = weight / max_weight;
        let dx = x - x_bar;
        s_xx += u * dx * dx;
        s_xy += u * dx * (y - y_bar);
    }
    if !(s_xx.is_finite() && s_xx > 0.0) {
        return nan_fit(ref_frequency_hz, 2);
    }
    let a1 = s_xy / s_xx;
    let a0 = y_bar - a1 * x_bar;
    let c00_norm = 1.0 / sum_u + (x_bar * x_bar) / s_xx;
    let c01_norm = -x_bar / s_xx;
    let c11_norm = 1.0 / s_xx;
    let covariance = [
        [c00_norm / max_weight, c01_norm / max_weight],
        [c01_norm / max_weight, c11_norm / max_weight],
    ];
    if ![a0, a1, covariance[0][0], covariance[0][1], covariance[1][1]]
        .iter()
        .all(|v| v.is_finite())
    {
        return nan_fit(ref_frequency_hz, 2);
    }
    let chi_square_norm = points
        .iter()
        .map(|&(x, y, weight)| (weight / max_weight) * (y - a0 - a1 * x).powi(2))
        .sum::<f64>();
    let free = points.len().saturating_sub(2);
    let unit_error_norm = if free > 0 {
        (chi_square_norm / free as f64).sqrt()
    } else {
        0.0
    };
    let spidx_err = vec![
        c00_norm.sqrt() * unit_error_norm,
        c11_norm.sqrt() * unit_error_norm,
    ];
    let fluxd = 10.0_f64.powf(a0);
    SpectralFit {
        ref_frequency_hz,
        fluxd,
        fluxd_err: if spidx_err[0] > 0.0 {
            std::f64::consts::LN_10 * fluxd * spidx_err[0]
        } else {
            0.0
        },
        spidx: vec![a0, a1],
        spidx_err,
        covariance: covariance.map(Vec::from).to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn narrow_windows_retain_the_highest_determined_power() {
        // A fit in log10(f/100 GHz) with a 16 MHz step. Although the
        // fourth power is tiny, its contribution to log10(S) is not.
        let step = 7e-5;
        let windows = [-2., -1., 0., 1., 2.].map(|u: f64| {
            let flux = 10_f64.powf(0.3 - 0.02 * u + 0.005 * u.powi(4));
            WindowFlux {
                frequency_hz: 1e11 * 10_f64.powf(step * u),
                flux_density_jy: flux,
                flux_density_error_jy: flux * (0.05 + 0.01 * u),
            }
        });
        let fit = spectral_fit_order(&windows, 4);
        close(fit.fluxd, 10_f64.powf(0.3));
        close(fit.spidx[4] * step.powi(4), 0.005);
        assert_eq!(fit.spidx_err, [0.; 5]);
    }

    #[test]
    fn narrow_fit_reports_the_cubic_error_in_log_frequency_units() {
        // This fourth difference is orthogonal to every cubic at u=-2..2.
        // It adds residual power 70 * 0.001^2 with one degree of freedom.
        let step = 1e-5;
        let windows = std::array::from_fn::<_, 5, _>(|i| {
            let u = i as f64 - 2.;
            let residual = 0.001 * [1., -4., 6., -4., 1.][i];
            let flux = 10_f64.powf(0.3 + 0.004 * u.powi(3) + residual);
            WindowFlux {
                frequency_hz: 1e11 * 10_f64.powf(step * u),
                flux_density_jy: flux,
                flux_density_error_jy: 0.1 * flux,
            }
        });
        let fit = spectral_fit_order(&windows, 3);
        close(fit.spidx[3] * step.powi(3), 0.004);
        // The cubic diagonal of the inverse unweighted normal matrix is 10/144.
        close(
            fit.spidx_err[3] * step.powi(3),
            0.001 * (700_f64 / 144.).sqrt(),
        );
    }

    #[test]
    fn arbitrary_degrees_match_casa_polynomial_and_covariance() {
        let windows = [
            WindowFlux {
                frequency_hz: 100_003_500_000.,
                flux_density_jy: 1.014_581_621_096_799,
                flux_density_error_jy: 0.037_674_965_469_373_33,
            },
            WindowFlux {
                frequency_hz: 110_003_500_000.,
                flux_density_jy: 1.625_712_369_547_564,
                flux_density_error_jy: 0.060_974_668_343_850_31,
            },
            WindowFlux {
                frequency_hz: 125_003_500_000.,
                flux_density_jy: 3.518_518_820_391_956_4,
                flux_density_error_jy: 0.114_365_520_945_259_77,
            },
        ];
        let constant = spectral_fit_order(&windows, 0);
        close(constant.fluxd, 1.913_940_282_294_492_4);
        close(constant.fluxd_err, 0.713_361_317_227_738_9);
        close_all(&constant.spidx, &[0.281_928_383_036_135_4]);
        close_all(&constant.spidx_err, &[0.161_869_670_930_293_28]);
        close(constant.covariance[0][0], 0.000_419_708_825_242_374_8);
        let quadratic = spectral_fit_order(&windows, 2);
        close(quadratic.fluxd, 1.724_973_681_147_680_6);
        close_all(
            &quadratic.spidx,
            &[
                0.236_782_473_195_072_76,
                5.519_995_877_479_235,
                11.280_651_701_679_295,
            ],
        );
        close_all(
            &quadratic.covariance.concat(),
            &[
                0.001_468_159_866_913_015_5,
                0.004_285_502_858_496_359,
                -0.636_580_329_174_632_6,
                0.004_285_502_858_496_359,
                0.282_270_217_556_632_2,
                -3.350_620_330_868_181_5,
                -0.636_580_329_174_632_6,
                -3.350_620_330_868_181_5,
                388.624_633_701_836_73,
            ],
        );
        // CASA's normal-equation residual rounds to a tiny nonzero error here.
        assert!((quadratic.fluxd_err - 3.628_481_652_284_325_4e-8).abs() < 1e-7);
        assert_eq!(spectral_fit_order(&windows[..1], 0).spidx, [0.]);
        assert_eq!(spectral_fit_order(&windows, -1), spectral_fit(&windows));
    }

    /// The transfer field's windows of a probe of CASA 6.7.6.14's
    /// `fluxscale`: three windows near 100, 110 and 125 GHz, with gains
    /// scaled and scattered per window.
    const PROBED: [WindowFlux; 3] = [
        WindowFlux {
            frequency_hz: 100_001_500_000.0,
            flux_density_jy: 1.045_320_397_120_710_6,
            flux_density_error_jy: 0.054_365_109_761_127_99,
        },
        WindowFlux {
            frequency_hz: 110_001_500_000.0,
            flux_density_jy: 1.122_375_623_567_635,
            flux_density_error_jy: 0.081_670_004_800_788_65,
        },
        WindowFlux {
            frequency_hz: 125_001_499_999.999_98,
            flux_density_jy: 1.613_920_162_074_12,
            flux_density_error_jy: 0.085_489_668_157_345_38,
        },
    ];

    fn close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() <= 1e-9 * expected.abs().max(1e-12),
            "{actual} != {expected}"
        );
    }

    fn close_all(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len(), "{actual:?} {expected:?}");
        for (actual, expected) in actual.iter().zip(expected) {
            close(*actual, *expected);
        }
    }

    #[test]
    fn three_windows_fit_as_casa_fits_them() {
        let fit = spectral_fit(&PROBED);
        close(fit.ref_frequency_hz, 111_200_510_769.443_45);
        close(fit.fluxd, 1.255_230_360_151_499_6);
        close(fit.fluxd_err, 0.058_019_457_193_453_13);
        close_all(
            &fit.spidx,
            &[0.098_723_434_950_143_38, 1.973_384_878_322_450_4],
        );
        close_all(
            &fit.spidx_err,
            &[0.020_074_028_562_452_405, 0.464_351_874_576_059_9],
        );
        close_all(
            &fit.covariance.concat(),
            &[
                0.001_092_951_377_683_117_8,
                -0.000_112_026_048_727_069_51,
                -0.000_112_026_048_727_069_51,
                0.584_825_327_350_395_4,
            ],
        );
    }

    #[test]
    fn two_windows_fit_exactly_with_no_error() {
        let fit = spectral_fit(&PROBED[..2]);
        close(fit.ref_frequency_hz, 104_882_386_520.568_91);
        close(fit.fluxd, 1.083_163_022_146_862_9);
        close_all(
            &fit.spidx,
            &[0.034_693_825_314_768_37, 0.746_248_833_448_791_8],
        );
        assert_eq!((fit.fluxd_err, fit.spidx_err.clone()), (0.0, vec![0.0; 2]));
        close_all(
            &fit.covariance.concat(),
            &[
                0.001_999_907_579_316_794,
                0.031_285_552_152_303_58,
                0.031_285_552_152_303_58,
                4.669_121_168_297_186_5,
            ],
        );
    }

    #[test]
    fn one_window_is_its_own_flux_density_and_none_stays_zero() {
        let fit = spectral_fit(&PROBED[..1]);
        assert_eq!(
            (fit.ref_frequency_hz, fit.fluxd, fit.fluxd_err),
            (100_001_500_000.0, 1.045_320_397_120_710_6, 0.0)
        );
        assert_eq!((fit.spidx, fit.spidx_err), (vec![0.0; 2], vec![0.0; 2]));
        assert!(fit.covariance.is_empty());
        assert_eq!(spectral_fit(&[]).fluxd, 0.0);
    }

    #[test]
    fn windows_that_cannot_determine_a_fit_give_nan() {
        // Two windows at one frequency fix no spectral index.
        let same = [PROBED[0], PROBED[0]];
        let fit = spectral_fit(&same);
        assert!(fit.spidx.iter().all(|value| value.is_nan()), "{fit:?}");
        assert!(fit.fluxd.is_nan(), "{fit:?}");
    }

    #[test]
    fn singular_repeated_frequencies_with_zero_error_window_return_nan() {
        // Window 0 has zero error (excluded from fit) yet shifts mean_log_frequency away
        // from 120 GHz; naive n00*n11 - n01^2 cancels to a tiny positive value (~5.7e-14).
        let windows = [
            WindowFlux {
                frequency_hz: 100.0e9,
                flux_density_jy: 1.0,
                flux_density_error_jy: 0.0,
            },
            WindowFlux {
                frequency_hz: 120.0e9,
                flux_density_jy: 1.3,
                flux_density_error_jy: 0.07,
            },
            WindowFlux {
                frequency_hz: 120.0e9,
                flux_density_jy: 1.9,
                flux_density_error_jy: 0.11,
            },
        ];
        let fit = spectral_fit(&windows);
        assert!(fit.fluxd.is_nan(), "{fit:?}");
        assert!(fit.spidx.iter().all(|v| v.is_nan()), "{fit:?}");
        assert!(
            fit.covariance.iter().flatten().all(|v| v.is_nan()),
            "{fit:?}"
        );
    }

    #[test]
    fn extreme_small_sigma_avoids_determinant_overflow() {
        let windows = [
            WindowFlux {
                frequency_hz: 100.0e9,
                flux_density_jy: 1.0,
                flux_density_error_jy: 1.0e-80,
            },
            WindowFlux {
                frequency_hz: 200.0e9,
                flux_density_jy: 4.0,
                flux_density_error_jy: 4.0e-80,
            },
        ];
        let fit = spectral_fit(&windows);
        close(fit.fluxd, 2.0);
        close(fit.spidx[1], 2.0);
        assert_eq!(fit.spidx_err, [0.0, 0.0]);
        assert!(fit.covariance.iter().flatten().all(|v| v.is_finite()));
    }

    #[test]
    fn non_finite_and_non_positive_inputs_do_not_poison_fit() {
        let with_bad_errors = [
            PROBED[0],
            PROBED[1],
            WindowFlux {
                frequency_hz: 125.0e9,
                flux_density_jy: 2.0,
                flux_density_error_jy: f64::NAN,
            },
            WindowFlux {
                frequency_hz: 130.0e9,
                flux_density_jy: 2.5,
                flux_density_error_jy: -0.1,
            },
            WindowFlux {
                frequency_hz: 135.0e9,
                flux_density_jy: 3.0,
                flux_density_error_jy: f64::INFINITY,
            },
        ];
        let fit = spectral_fit(&with_bad_errors);
        assert!(fit.fluxd.is_finite() && fit.fluxd > 0.0, "{fit:?}");
        assert!(fit.spidx.iter().all(|v| v.is_finite()), "{fit:?}");
        assert_eq!(fit.spidx_err, [0.0, 0.0]);

        let bad_freq = [
            WindowFlux {
                frequency_hz: 0.0,
                flux_density_jy: 1.0,
                flux_density_error_jy: 0.1,
            },
            PROBED[0],
        ];
        for order in [0, 1, 2] {
            let fit = spectral_fit_order(&bad_freq, order);
            assert!(fit.fluxd.is_nan(), "order={order}: {fit:?}");
            assert!(fit.spidx[0].is_nan(), "order={order}: {fit:?}");
        }
    }

    #[test]
    fn narrow_band_equilibrated_covariance_works_on_unsorted_windows() {
        let step = 1e-6;
        // Pass unsorted frequencies to verify distinct-frequency counting is order-independent.
        let windows = [2., -2., 0., -1., 1.].map(|u: f64| {
            let flux = 10_f64.powf(0.3 - 0.02 * u + 0.005 * u.powi(4));
            WindowFlux {
                frequency_hz: 1e11 * 10_f64.powf(step * u),
                flux_density_jy: flux,
                flux_density_error_jy: flux * 0.05,
            }
        });
        let fit = spectral_fit_order(&windows, 4);
        close(fit.fluxd, 10_f64.powf(0.3));
        assert!(
            (fit.spidx[4] * step.powi(4) - 0.005).abs() < 1e-8,
            "{}",
            fit.spidx[4] * step.powi(4)
        );
        assert!(
            fit.covariance.iter().flatten().all(|v| v.is_finite()),
            "{:?}",
            fit.covariance
        );
        for (i, row) in fit.covariance.iter().enumerate() {
            assert!(row[i] > 0.0, "diag[{i}]={}", row[i]);
        }
    }

    #[test]
    fn huge_fitorder_is_clamped_without_oom() {
        let fit = spectral_fit_order(&PROBED, i32::MAX);
        assert_eq!(fit.spidx.len(), (MAX_FITORDER + 1) as usize);
        assert_eq!(fit.spidx_err.len(), (MAX_FITORDER + 1) as usize);
    }
}
