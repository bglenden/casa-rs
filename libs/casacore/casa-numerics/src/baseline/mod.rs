// SPDX-License-Identifier: LGPL-3.0-or-later
//! One-dimensional baseline basis functions, sigma-clipped linear least squares,
//! and MAD spectral line finding shared by single-dish and image baseline subtraction.

pub mod basis;
pub mod clipped_fit;
pub mod line_finder;

pub use basis::{
    FftThreshold, PolynomialFamily, WaveSelection, chebyshev_conditioned_x, evaluate_chebyshev,
    evaluate_monomial, interpolate_masked_spectrum, merge_fft_waves, polynomial_basis_matrix,
    polynomial_basis_row, quantile_spline_boundaries, resolve_base_waves,
    select_fft_peaks_from_amplitudes, sinusoid_basis_matrix, sinusoid_basis_row, sinusoid_terms,
    spline_piece_coefficients, subtract_piecewise_cubic, subtract_polynomial, subtract_sinusoid,
    truncated_power_basis_matrix, uniform_spline_boundaries, validate_sinusoid_context,
};
pub use clipped_fit::{
    ClippedFitResult, LinearBasisModel, PolynomialBaselineModel, PreparedPolynomialCache,
};
pub use line_finder::MadLineFinder;
