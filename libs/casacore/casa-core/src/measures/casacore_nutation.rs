// SPDX-License-Identifier: LGPL-3.0-or-later
//! Casacore `Nutation::STANDARD` (IAU 1980) series: the equation of the
//! equinoxes and the true obliquity.

const ARCSEC_RAD: f64 = std::f64::consts::PI / (180.0 * 3600.0);
const MJD_J2000: f64 = 51_544.5;
const JD_CENTURY_DAYS: f64 = 36_525.0;

/// Evaluate the equation of equinoxes used by casacore's standard nutation
/// model at the supplied epoch (MJD).
pub(crate) fn standard_equation_of_equinoxes_rad(mjd: f64) -> f64 {
    let (nutation_longitude, true_obliquity) = standard_nutation_rad(mjd);
    nutation_longitude * true_obliquity.cos()
}

/// The true obliquity of the ecliptic of casacore's standard nutation model
/// at the supplied epoch (MJD): its mean obliquity plus the nutation in
/// obliquity, the angle `MeasMath::applyTECLIPtoJTRUE` rotates by.
pub(crate) fn standard_true_obliquity_rad(mjd: f64) -> f64 {
    standard_nutation_rad(mjd).1
}

/// The nutation in longitude Δψ and the true obliquity ε0 + Δε, in radians.
fn standard_nutation_rad(mjd: f64) -> (f64, f64) {
    let t = (mjd - MJD_J2000) / JD_CENTURY_DAYS;
    let fundamental = FUNDAMENTAL_ARGUMENTS
        .map(|coeff| (coeff[0] + t * (coeff[1] + t * (coeff[2] + t * coeff[3]))) * ARCSEC_RAD);
    let mut longitude = 0.0;
    let mut obliquity = 0.0;
    let mut td_idx = 0;
    for (index, args) in MULTIPLIER_ARGUMENTS.iter().enumerate() {
        let phase = args
            .iter()
            .zip(fundamental[1..].iter())
            .map(|(arg, value)| f64::from(*arg) * *value)
            .sum::<f64>();
        let (sin_phase, cos_phase) = phase.sin_cos();
        let mut longitude_coeff =
            f64::from(MULTIPLIER_COEFFICIENTS[index][0]) * ARCSEC_RAD * 1.0e-4;
        let mut obliquity_coeff =
            f64::from(MULTIPLIER_COEFFICIENTS[index][1]) * ARCSEC_RAD * 1.0e-4;
        if let Some(time_coeff) = TIME_DEPENDENT_COEFFICIENTS.get(td_idx)
            && time_coeff[0] as usize == index
        {
            longitude_coeff =
                (time_coeff[1] as f64 * 1.0e-4 + t * time_coeff[2] as f64 * 1.0e-5) * ARCSEC_RAD;
            obliquity_coeff =
                (time_coeff[3] as f64 * 1.0e-4 + t * time_coeff[4] as f64 * 1.0e-5) * ARCSEC_RAD;
            td_idx += 1;
        }
        longitude += longitude_coeff * sin_phase;
        obliquity += obliquity_coeff * cos_phase;
    }

    // casacore keeps these as the Euler angles -Δψ and -(ε0 + Δε).
    (longitude, fundamental[0] + obliquity)
}

const FUNDAMENTAL_ARGUMENTS: [[f64; 4]; 6] = [
    [84_381.448, -46.8150, -0.0059, 0.001813],
    [485_866.733, 1_717_915_922.633, 31.310, 0.064],
    [1_287_099.804, 129_596_581.224, -0.577, -0.012],
    [335_778.877, 1_739_527_263.137, -13.257, 0.011],
    [1_072_261.307, 1_602_961_601.328, -6.891, 0.019],
    [450_160.280, -6_962_890.539, 7.455, 0.008],
];

const TIME_DEPENDENT_COEFFICIENTS: [[i64; 5]; 15] = [
    [0, -171996, -1742, 92025, 89],
    [1, 2062, 2, -895, 5],
    [8, -13187, -16, 5736, -31],
    [9, 1426, -34, 54, -1],
    [10, -517, 12, 224, -6],
    [11, 217, -5, -95, 3],
    [12, 129, 1, -70, 0],
    [15, 17, -1, 0, 0],
    [17, -16, 1, 7, 0],
    [30, -2274, -2, 977, -5],
    [31, 712, 1, -7, 0],
    [32, -386, -4, 200, 0],
    [33, -301, 0, 129, -1],
    [37, 63, 1, -33, 0],
    [38, -58, -1, 32, 0],
];

const MULTIPLIER_ARGUMENTS: [[i8; 5]; 106] = [
    [0, 0, 0, 0, 1],
    [0, 0, 0, 0, 2],
    [-2, 0, 2, 0, 1],
    [2, 0, -2, 0, 0],
    [-2, 0, 2, 0, 2],
    [1, -1, 0, -1, 0],
    [0, -2, 2, -2, 1],
    [2, 0, -2, 0, 1],
    [0, 0, 2, -2, 2],
    [0, 1, 0, 0, 0],
    [0, 1, 2, -2, 2],
    [0, -1, 2, -2, 2],
    [0, 0, 2, -2, 1],
    [2, 0, 0, -2, 0],
    [0, 0, 2, -2, 0],
    [0, 2, 0, 0, 0],
    [0, 1, 0, 0, 1],
    [0, 2, 2, -2, 2],
    [0, -1, 0, 0, 1],
    [-2, 0, 0, 2, 1],
    [0, -1, 2, -2, 1],
    [2, 0, 0, -2, 1],
    [0, 1, 2, -2, 1],
    [1, 0, 0, -1, 0],
    [2, 1, 0, -2, 0],
    [0, 0, -2, 2, 1],
    [0, 1, -2, 2, 0],
    [0, 1, 0, 0, 2],
    [-1, 0, 0, 1, 1],
    [0, 1, 2, -2, 0],
    [0, 0, 2, 0, 2],
    [1, 0, 0, 0, 0],
    [0, 0, 2, 0, 1],
    [1, 0, 2, 0, 2],
    [1, 0, 0, -2, 0],
    [-1, 0, 2, 0, 2],
    [0, 0, 0, 2, 0],
    [1, 0, 0, 0, 1],
    [-1, 0, 0, 0, 1],
    [-1, 0, 2, 2, 2],
    [1, 0, 2, 0, 1],
    [0, 0, 2, 2, 2],
    [2, 0, 0, 0, 0],
    [1, 0, 2, -2, 2],
    [2, 0, 2, 0, 2],
    [0, 0, 2, 0, 0],
    [-1, 0, 2, 0, 1],
    [-1, 0, 0, 2, 1],
    [1, 0, 0, -2, 1],
    [-1, 0, 2, 2, 1],
    [1, 1, 0, -2, 0],
    [0, 1, 2, 0, 2],
    [0, -1, 2, 0, 2],
    [1, 0, 2, 2, 2],
    [1, 0, 0, 2, 0],
    [2, 0, 2, -2, 2],
    [0, 0, 0, 2, 1],
    [0, 0, 2, 2, 1],
    [1, 0, 2, -2, 1],
    [0, 0, 0, -2, 1],
    [1, -1, 0, 0, 0],
    [2, 0, 2, 0, 1],
    [0, 1, 0, -2, 0],
    [1, 0, -2, 0, 0],
    [0, 0, 0, 1, 0],
    [1, 1, 0, 0, 0],
    [1, 0, 2, 0, 0],
    [1, -1, 2, 0, 2],
    [-1, -1, 2, 2, 2],
    [-2, 0, 0, 0, 1],
    [3, 0, 2, 0, 2],
    [0, -1, 2, 2, 2],
    [1, 1, 2, 0, 2],
    [-1, 0, 2, -2, 1],
    [2, 0, 0, 0, 1],
    [1, 0, 0, 0, 2],
    [3, 0, 0, 0, 0],
    [0, 0, 2, 1, 2],
    [-1, 0, 0, 0, 2],
    [1, 0, 0, -4, 0],
    [-2, 0, 2, 2, 2],
    [-1, 0, 2, 4, 2],
    [2, 0, 0, -4, 0],
    [1, 1, 2, -2, 2],
    [1, 0, 2, 2, 1],
    [-2, 0, 2, 4, 2],
    [-1, 0, 4, 0, 2],
    [1, -1, 0, -2, 0],
    [2, 0, 2, -2, 1],
    [2, 0, 2, 2, 2],
    [1, 0, 0, 2, 1],
    [0, 0, 4, -2, 2],
    [3, 0, 2, -2, 2],
    [1, 0, 2, -2, 0],
    [0, 1, 2, 0, 1],
    [-1, -1, 0, 2, 1],
    [0, 0, -2, 0, 1],
    [0, 0, 2, -1, 2],
    [0, 1, 0, 2, 0],
    [1, 0, -2, -2, 0],
    [0, -1, 2, 0, 1],
    [1, 1, 0, -2, 1],
    [1, 0, -2, 2, 0],
    [2, 0, 0, 2, 0],
    [0, 0, 2, 4, 2],
    [0, 1, 0, 1, 0],
];

const MULTIPLIER_COEFFICIENTS: [[i32; 2]; 106] = [
    [0, 0],
    [0, 0],
    [46, -24],
    [11, 0],
    [-3, 1],
    [-3, 0],
    [-2, 1],
    [1, 0],
    [0, 0],
    [0, 0],
    [0, 0],
    [0, 0],
    [0, 0],
    [48, 1],
    [-22, 0],
    [0, 0],
    [-15, 9],
    [0, 0],
    [-12, 6],
    [-6, 3],
    [-5, 3],
    [4, -2],
    [4, -2],
    [-4, 0],
    [1, 0],
    [1, 0],
    [-1, 0],
    [1, 0],
    [1, 0],
    [-1, 0],
    [0, 0],
    [0, 0],
    [0, 0],
    [0, 0],
    [-158, -1],
    [123, -53],
    [63, -2],
    [0, 0],
    [0, 0],
    [-59, 26],
    [-51, 27],
    [-38, 16],
    [29, -1],
    [29, -12],
    [-31, 13],
    [26, -1],
    [21, -10],
    [16, -8],
    [-13, 7],
    [-10, 5],
    [-7, 0],
    [7, -3],
    [-7, 3],
    [-8, 3],
    [6, 0],
    [6, -3],
    [-6, 3],
    [-7, 3],
    [6, -3],
    [-5, 3],
    [5, 0],
    [-5, 3],
    [-4, 0],
    [4, 0],
    [-4, 0],
    [-3, 0],
    [3, 0],
    [-3, 1],
    [-3, 1],
    [-2, 1],
    [-3, 1],
    [-3, 1],
    [2, -1],
    [-2, 1],
    [2, -1],
    [-2, 1],
    [2, 0],
    [2, -1],
    [1, -1],
    [-1, 0],
    [1, -1],
    [-2, 1],
    [-1, 0],
    [1, -1],
    [-1, 1],
    [-1, 1],
    [1, 0],
    [1, 0],
    [1, -1],
    [-1, 0],
    [-1, 0],
    [1, 0],
    [1, 0],
    [-1, 0],
    [1, 0],
    [1, 0],
    [-1, 0],
    [-1, 0],
    [-1, 0],
    [-1, 0],
    [-1, 0],
    [-1, 0],
    [-1, 0],
    [1, 0],
    [-1, 0],
    [1, 0],
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vlass_epoch_matches_casacore_equation_of_equinoxes() {
        let value = standard_equation_of_equinoxes_rad(54_793.831_869_245_37);
        assert!(
            (value - 0.000_049_311_094_065_197_63).abs() < 1.0e-15,
            "value={value:.17e}"
        );
    }

    #[test]
    fn standard_true_obliquity_matches_sofa_iau1980_at_j2000_and_modern_epoch() {
        // At J2000 (t = 0), casacore's -0.0059 T^2 typo vanishes, so true
        // obliquity matches SOFA's IAU 1980 (obl80 + nut80.1) to ~1e-12 rad.
        const MJD_OFFSET: f64 = 2_400_000.5;
        let eps_j2000 = standard_true_obliquity_rad(MJD_J2000);
        let (_, deps_sofa) = sofars::pnp::nut80(MJD_OFFSET, MJD_J2000);
        let expected_j2000 = sofars::pnp::obl80(MJD_OFFSET, MJD_J2000) + deps_sofa;
        assert!(
            (eps_j2000 - expected_j2000).abs() < 1.0e-11,
            "j2000 eps={eps_j2000} sofa={expected_j2000}"
        );
        // At MJD 59000 (~2020), t ≈ 0.204, casacore's T^2 term differs by ~1e-9 rad.
        let mjd = 59_000.0;
        let eps_2020 = standard_true_obliquity_rad(mjd);
        let (_, deps_2020) = sofars::pnp::nut80(MJD_OFFSET, mjd);
        let expected_2020 = sofars::pnp::obl80(MJD_OFFSET, mjd) + deps_2020;
        assert!(
            (eps_2020 - expected_2020).abs() < 2.0e-9,
            "2020 eps={eps_2020} sofa={expected_2020}"
        );
    }
}
