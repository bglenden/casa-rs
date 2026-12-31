// SPDX-License-Identifier: LGPL-3.0-or-later

//! Unit-consistent algebra for two-dimensional elliptical Gaussians.
//!
//! Axes may use any common angular unit. Position angles use radians in the
//! CASA convention: east from north, modulo pi.

use std::{error::Error, fmt};

/// One elliptical Gaussian described by full-width-at-half-maximum axes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EllipticalGaussian {
    /// Major-axis FWHM in a caller-chosen angular unit.
    pub major: f64,
    /// Minor-axis FWHM in the same unit as [`Self::major`].
    pub minor: f64,
    /// CASA position angle, east from north, in radians.
    pub position_angle: f64,
}

impl EllipticalGaussian {
    /// Construct one numerical Gaussian descriptor.
    #[must_use]
    pub const fn new(major: f64, minor: f64, position_angle: f64) -> Self {
        Self {
            major,
            minor,
            position_angle,
        }
    }

    /// Return the Gaussian area in squared axis units.
    #[must_use]
    pub fn area(self) -> f64 {
        std::f64::consts::PI / (4.0 * 2.0_f64.ln()) * self.major * self.minor
    }
}

/// Failure of elliptical-Gaussian enclosure or deconvolution algebra.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EllipticalGaussianError {
    /// No usable Gaussian was supplied.
    EmptySet,
    /// A Gaussian had non-finite, non-positive, or inverted axes.
    InvalidGaussian,
    /// The requested target cannot be produced by convolving the source.
    TargetSmallerThanSource,
    /// The bounded common-beam search could not verify an enclosure.
    NoEnclosure,
}

impl fmt::Display for EllipticalGaussianError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptySet => "elliptical Gaussian set is empty",
            Self::InvalidGaussian => {
                "elliptical Gaussian requires finite positive major >= minor axes"
            }
            Self::NoEnclosure => "could not establish a common beam enclosing every plane",
            Self::TargetSmallerThanSource => "target Gaussian is smaller than the source Gaussian",
        })
    }
}

impl Error for EllipticalGaussianError {}

/// Wrap a CASA beam position angle into `(-pi/2, pi/2]`.
#[must_use]
pub fn normalize_position_angle(angle: f64) -> f64 {
    // GaussianBeam::_unwrap returns an already canonical angle unchanged.
    if angle > -std::f64::consts::FRAC_PI_2 && angle <= std::f64::consts::FRAC_PI_2 {
        return angle;
    }
    let mut wrapped = normalize_angle_pi(angle);
    if wrapped <= -std::f64::consts::FRAC_PI_2 {
        wrapped += std::f64::consts::PI;
    } else if wrapped > std::f64::consts::FRAC_PI_2 {
        wrapped -= std::f64::consts::PI;
    }
    wrapped
}

/// Compute a common enclosing Gaussian, exact for a shared pair of axes.
///
/// This is the numerical core of `CasaImageBeamSet::getCommonBeam()`.
/// `radians_per_axis_unit` converts each FWHM axis to radians; the returned
/// axes use the caller's unit. For general orientations CASA works in
/// arcseconds and tests it in radians.
///
/// # Errors
///
/// Returns [`EllipticalGaussianError::EmptySet`] for no beams and
/// [`EllipticalGaussianError::InvalidGaussian`] for invalid beam parameters
/// or a non-finite or non-positive axis-unit conversion. Returns
/// [`EllipticalGaussianError::NoEnclosure`] if the search stalls, exceeds
/// its bounds or fails the final covariance check.
pub fn common_enclosing_gaussian(
    gaussians: &[EllipticalGaussian],
    radians_per_axis_unit: f64,
) -> Result<EllipticalGaussian, EllipticalGaussianError> {
    if gaussians.is_empty() {
        return Err(EllipticalGaussianError::EmptySet);
    }
    if !radians_per_axis_unit.is_finite()
        || radians_per_axis_unit <= 0.0
        || gaussians.iter().any(|gaussian| !valid(*gaussian))
    {
        return Err(EllipticalGaussianError::InvalidGaussian);
    }
    if gaussians.iter().all(|gaussian| *gaussian == gaussians[0]) {
        return Ok(gaussians[0]);
    }
    let common = match shared_axes(gaussians) {
        Some(beam) => beam,
        None => {
            let mut converted;
            let radians = if radians_per_axis_unit == 1.0 {
                gaussians
            } else {
                converted = gaussians.to_vec();
                for beam in &mut converted {
                    beam.major *= radians_per_axis_unit;
                    beam.minor *= radians_per_axis_unit;
                    if !valid(*beam) {
                        return Err(EllipticalGaussianError::NoEnclosure);
                    }
                }
                &converted
            };
            let mut beam = common_enclosing_iterative(radians)?;
            if radians_per_axis_unit != 1.0 {
                beam.major /= radians_per_axis_unit;
                beam.minor /= radians_per_axis_unit;
            }
            beam
        }
    };
    // Verify every original against the published beam, including the
    // original maximum replaced during the general search.
    if valid(common) && covers_covariances(common, gaussians) {
        Ok(common)
    } else {
        Err(EllipticalGaussianError::NoEnclosure)
    }
}

// On shared axes each width maximum is necessary and the two together
// suffice. CASA's perpendicular pair shortcut can miss a third plane (#3377).
fn shared_axes(beams: &[EllipticalGaussian]) -> Option<EllipticalGaussian> {
    use std::f64::consts::{FRAC_PI_2, PI};
    // Only allow rounding in converting and wrapping position angles.
    const ROUNDING: f64 = 16.0 * f64::EPSILON;
    let mut reference = None;
    let (mut along, mut across) = (0.0_f64, 0.0_f64);
    for beam in beams {
        let (mut a, mut b) = (beam.major, beam.minor);
        if a != b {
            let pa = normalize_position_angle(beam.position_angle);
            let angle = (pa - *reference.get_or_insert(pa)).abs();
            if (angle - FRAC_PI_2).abs() <= ROUNDING {
                std::mem::swap(&mut a, &mut b);
            } else if angle > ROUNDING && PI - angle > ROUNDING {
                return None;
            }
        }
        along = along.max(a);
        across = across.max(b);
    }
    let pa = reference.unwrap_or(0.0);
    Some(if along == across {
        EllipticalGaussian::new(along, across, 0.0)
    } else if along > across {
        EllipticalGaussian::new(along, across, pa)
    } else {
        EllipticalGaussian::new(across, along, normalize_position_angle(pa + FRAC_PI_2))
    })
}

// In the target frame, divide FWHMs by the target major axis. The two
// ordered eigenvalue margins must be nonnegative. Their product minus
// the rotation term is det(target - source + rounding * I).
fn covers_covariances(target: EllipticalGaussian, sources: &[EllipticalGaussian]) -> bool {
    const ROUNDING: f64 = 64.0 * f64::EPSILON;
    let r = (target.minor / target.major).powi(2);
    let pa = normalize_position_angle(target.position_angle);
    // Adjacent identical planes have the same covariance certificate.
    sources.chunk_by(|a, b| a == b).all(|run| {
        let source = run[0];
        if source.major <= target.minor || source == target {
            return true;
        }
        let a = (source.major / target.major).powi(2);
        let b = (source.minor / target.major).powi(2);
        let x = 1.0 - a + ROUNDING;
        let y = r - b + ROUNDING;
        if x < 0.0 || y < 0.0 {
            return false;
        }
        let angle = normalize_position_angle(source.position_angle) - pa;
        x * y >= (1.0 - r) * (a - b) * angle.sin().powi(2)
    })
}

/// Compute the Gaussian that convolves `source` into `target`.
///
/// Returns `Ok(None)` when target and source are effectively identical.
///
/// # Errors
///
/// Returns [`EllipticalGaussianError::TargetSmallerThanSource`] when the
/// covariance difference is not positive semidefinite.
pub fn deconvolving_gaussian(
    target: EllipticalGaussian,
    source: EllipticalGaussian,
) -> Result<Option<EllipticalGaussian>, EllipticalGaussianError> {
    // Harmonized with covers_covariances' 64 * EPSILON certificate (with
    // headroom for unit round trips) while remaining scale-invariant from
    // sub-arcsecond/VLBI radians to arbitrary angular units.
    const ROUNDING: f64 = 128.0 * f64::EPSILON;

    if !valid(target) || !valid(source) {
        return Err(EllipticalGaussianError::InvalidGaussian);
    }
    let scale = target.major.max(source.major);
    let (t_maj, t_min) = (target.major / scale, target.minor / scale);
    let (s_maj, s_min) = (source.major / scale, source.minor / scale);
    let target_pa = normalize_position_angle(target.position_angle);
    let source_pa = normalize_position_angle(source.position_angle);
    let (sin, cos) = (source_pa - target_pa).sin_cos();
    let sin2 = sin * sin;

    let p = (t_maj - s_maj) * (t_maj + s_maj);
    let q = (t_min - s_min) * (t_min + s_min);
    let d_target = (t_maj - t_min) * (t_maj + t_min);
    let d_source = (s_maj - s_min) * (s_maj + s_min);

    let delta_uu = p + d_source * sin2;
    let delta_vv = q - d_source * sin2;
    let off2 = -2.0 * d_source * sin * cos;

    let half_trace = 0.5 * (p + q);
    let discriminant = 0.5 * (delta_uu - delta_vv).hypot(off2);
    let det = p * q - d_target * d_source * sin2;
    let (lambda_major, lambda_minor) = if half_trace > 0.0 {
        let major = half_trace + discriminant;
        (major, (det / major).min(major))
    } else if half_trace < 0.0 {
        let minor = half_trace - discriminant;
        (det / minor, minor)
    } else {
        (discriminant, -discriminant)
    };

    if lambda_minor < -ROUNDING || lambda_major < -ROUNDING {
        return Err(EllipticalGaussianError::TargetSmallerThanSource);
    }
    if lambda_major <= ROUNDING {
        return Ok(None);
    }

    // Only a circular difference has no preferred axis.
    let angle_tolerance = 8.0 * f64::EPSILON * lambda_major;
    let position_angle = if (0.5 * off2).abs() <= angle_tolerance
        && (delta_uu - delta_vv).abs() <= angle_tolerance
    {
        0.0
    } else {
        normalize_position_angle(target_pa + 0.5 * off2.atan2(delta_uu - delta_vv))
    };
    let major = scale * lambda_major.clamp(0.0, 1.0).sqrt();
    let minor = (scale * lambda_minor.clamp(0.0, 1.0).sqrt()).min(major);
    Ok(Some(EllipticalGaussian::new(major, minor, position_angle)))
}

fn valid(gaussian: EllipticalGaussian) -> bool {
    gaussian.major.is_finite()
        && gaussian.minor.is_finite()
        && gaussian.position_angle.is_finite()
        && gaussian.major > 0.0
        && gaussian.minor > 0.0
        && gaussian.major >= gaussian.minor
}

/// `ImageBeamSet` keeps the first beam when two have the same area.
fn largest_area(gaussians: &[EllipticalGaussian]) -> Option<(usize, &EllipticalGaussian)> {
    gaussians
        .iter()
        .enumerate()
        .max_by(|(left_index, lhs), (right_index, rhs)| {
            lhs.area()
                .total_cmp(&rhs.area())
                .then_with(|| right_index.cmp(left_index))
        })
}

fn common_enclosing_iterative(
    gaussians: &[EllipticalGaussian],
) -> Result<EllipticalGaussian, EllipticalGaussianError> {
    // Each replacement must strictly increase the maximum area, so the
    // same slot stays largest. Keep its replacement in a scalar.
    let (max_index, &largest) = largest_area(gaussians).ok_or(EllipticalGaussianError::EmptySet)?;
    let mut max_gaussian = largest;
    // CASA skips copies of the maximum. After an update both operands
    // have passed the exact pair test against this particular maximum.
    let mut checked_pair = [max_gaussian; 2];
    for remaining in (0..gaussians.len()).rev() {
        let encloses = enclosure_test(max_gaussian);
        let problem = gaussians
            .iter()
            .copied()
            .enumerate()
            .rfind(|&(index, beam)| {
                index != max_index && !checked_pair.contains(&beam) && !encloses(beam)
            })
            .map(|(_, beam)| beam);
        let Some(problem) = problem else {
            return Ok(max_gaussian);
        };

        if remaining == 0 {
            break;
        }
        let relative_angle = normalize_position_angle(problem.position_angle)
            - normalize_position_angle(max_gaussian.position_angle);
        if (normalize_angle_pi(relative_angle).abs() - std::f64::consts::FRAC_PI_2).abs() <= 1.0e-12
        {
            let max_has_major = max_gaussian.major >= problem.major;
            return Ok(EllipticalGaussian::new(
                if max_has_major {
                    max_gaussian.major
                } else {
                    problem.major
                },
                if max_has_major {
                    problem.major
                } else {
                    max_gaussian.major
                },
                normalize_position_angle(if max_has_major {
                    max_gaussian.position_angle
                } else {
                    problem.position_angle
                }),
            ));
        }

        let wrapped_angle = normalize_position_angle(relative_angle);
        let enclosing = match enclose_pair(max_gaussian, problem, relative_angle) {
            Ok(enclosing) => enclosing,
            Err(_) if wrapped_angle != relative_angle => {
                enclose_pair(max_gaussian, problem, wrapped_angle)?
            }
            Err(error) => return Err(error),
        };

        if !valid(enclosing) || enclosing.area() <= max_gaussian.area() {
            break;
        }
        checked_pair = [max_gaussian, problem];
        max_gaussian = enclosing;
    }
    Err(EllipticalGaussianError::NoEnclosure)
}

fn enclose_pair(
    max_gaussian: EllipticalGaussian,
    problem: EllipticalGaussian,
    relative_angle: f64,
) -> Result<EllipticalGaussian, EllipticalGaussianError> {
    // CASA constructs the enclosing ellipse in arcseconds before its
    // Gaussian deconvolution checks convert those axes back to radians.
    let arcseconds_per_radian = 180.0 * 3_600.0 / std::f64::consts::PI;
    let radians_per_arcsecond = std::f64::consts::PI / (180.0 * 3_600.0);
    // Quantum::getValue divides by the ratio of destination and source
    // unit factors. Multiplying by the reciprocal can round differently
    // at an enclosure boundary and change the next beam chosen.
    let max_major = max_gaussian.major / radians_per_arcsecond;
    let max_minor = max_gaussian.minor / radians_per_arcsecond;
    let equal_area_axis = (max_major * max_minor).sqrt();
    let x_scale = equal_area_axis / max_major;
    let y_scale = equal_area_axis / max_minor;
    let (problem_major, _, problem_angle) = transform_ellipse_by_scaling(
        problem.major / radians_per_arcsecond,
        problem.minor / radians_per_arcsecond,
        relative_angle,
        x_scale,
        y_scale,
    );
    let (mut major, mut minor, common_angle) = transform_ellipse_by_scaling(
        problem_major,
        equal_area_axis,
        problem_angle,
        1.0 / x_scale,
        1.0 / y_scale,
    );
    let position_angle = common_angle + normalize_position_angle(max_gaussian.position_angle);
    // Growth cannot repair a degenerate construction.
    if !(major.is_finite() && minor.is_finite() && position_angle.is_finite())
        || major <= 0.0
        || minor <= 0.0
    {
        return Err(EllipticalGaussianError::NoEnclosure);
    }
    let gaussian = |major, minor| {
        EllipticalGaussian::new(
            major / arcseconds_per_radian,
            minor / arcseconds_per_radian,
            normalize_position_angle(position_angle),
        )
    };
    let mut enclosing = gaussian(major, minor);
    // The analytical pair needs at most rounding correction. Limit
    // CASA's 0.1% expansion to avoid unbounded growth on a failed solve.
    let mut growth_left = 8;
    loop {
        let covers = enclosure_test(enclosing);
        if covers(max_gaussian) && covers(problem) {
            return Ok(enclosing);
        }
        if growth_left == 0 || !valid(enclosing) {
            return Err(EllipticalGaussianError::NoEnclosure);
        }
        growth_left -= 1;
        major *= 1.001;
        minor *= 1.001;
        enclosing = gaussian(major, minor);
    }
}

fn normalize_angle_pi(angle: f64) -> f64 {
    let mut wrapped = angle.rem_euclid(2.0 * std::f64::consts::PI);
    if wrapped > std::f64::consts::PI {
        wrapped -= 2.0 * std::f64::consts::PI;
    }
    wrapped
}

// Keep CASA's subtraction order at near-tangent boundaries. Only the
// target terms are invariant over the search for a failing plane.
fn enclosure_test(enclosing: EllipticalGaussian) -> impl Fn(EllipticalGaussian) -> bool {
    let theta_source = normalize_position_angle(enclosing.position_angle);
    let xx = (enclosing.major * theta_source.cos()).powi(2)
        + (enclosing.minor * theta_source.sin()).powi(2);
    let yy = (enclosing.major * theta_source.sin()).powi(2)
        + (enclosing.minor * theta_source.cos()).powi(2);
    let xy = (enclosing.minor * enclosing.minor - enclosing.major * enclosing.major)
        * theta_source.sin()
        * theta_source.cos();
    move |other| {
        let theta_beam = normalize_position_angle(other.position_angle);
        let alpha = xx
            - (other.major * theta_beam.cos()).powi(2)
            - (other.minor * theta_beam.sin()).powi(2);
        let beta = yy
            - (other.major * theta_beam.sin()).powi(2)
            - (other.minor * theta_beam.cos()).powi(2);
        let gamma = 2.0
            * (xy
                - (other.minor * other.minor - other.major * other.major)
                    * theta_beam.sin()
                    * theta_beam.cos());
        let sum = alpha + beta;
        let difference = ((alpha - beta).powi(2) + gamma.powi(2)).sqrt();
        alpha >= 0.0 && beta >= 0.0 && sum >= difference
    }
}

/// Return the symmetric FWHM-squared covariance form in image x/y axes.
///
/// The common Gaussian-to-standard-deviation factor is deliberately omitted:
/// it cancels in enclosure and deconvolution and preserves CASA arithmetic.
#[must_use]
pub fn gaussian_covariance(gaussian: EllipticalGaussian) -> [[f64; 2]; 2] {
    let (sin, cos) = normalize_position_angle(gaussian.position_angle).sin_cos();
    let major2 = gaussian.major * gaussian.major;
    let minor2 = gaussian.minor * gaussian.minor;
    let off = sin * cos * (minor2 - major2);
    let off = if off == 0.0 { 0.0 } else { off };
    [
        [sin * sin * major2 + cos * cos * minor2, off],
        [off, cos * cos * major2 + sin * sin * minor2],
    ]
}

fn transform_ellipse_by_scaling(
    major: f64,
    minor: f64,
    position_angle: f64,
    x_scale: f64,
    y_scale: f64,
) -> (f64, f64, f64) {
    let cos = position_angle.cos();
    let sin = position_angle.sin();
    let cos2 = cos * cos;
    let sin2 = sin * sin;
    let major2 = major * major;
    let minor2 = minor * minor;
    let a = cos2 / major2 + sin2 / minor2;
    let b = -2.0 * cos * sin * (1.0 / major2 - 1.0 / minor2);
    let c = sin2 / major2 + cos2 / minor2;
    let x_scale2 = x_scale * x_scale;
    let y_scale2 = y_scale * y_scale;
    let r = a / x_scale2;
    let s = b * b / (4.0 * x_scale2 * y_scale2);
    let t = c / y_scale2;
    let difference = r - t;
    let discriminant = difference * difference + 4.0 * s;
    let signed = discriminant.sqrt() * difference.abs();
    let j1 = (signed + discriminant) / discriminant / 2.0;
    let j2 = (-signed + discriminant) / discriminant / 2.0;
    let d1 = 2.0 * j1 - 1.0;
    let d2 = 2.0 * j2 - 1.0;
    let k1 = (j1 * r + j1 * t - t) / d1;
    let k2 = (j2 * r + j2 * t - t) / d2;
    let axis1 = (1.0 / k1).sqrt();
    let axis2 = (1.0 / k2).sqrt();

    // CASA's quadratic formula divides 0/0 when r == t (e.g. a 45 deg beam
    // scaled by a circle) or discriminant == 0 (exact circle), and cancels
    // severely when |2*j - 1| is tiny. Fall back to exact eigen-decomposition.
    if !(discriminant.is_finite() && discriminant > 0.0)
        || d1.abs() <= 1.0e-8
        || d2.abs() <= 1.0e-8
        || !(axis1.is_finite() && axis2.is_finite() && axis1 > 0.0 && axis2 > 0.0)
    {
        return transform_ellipse_by_scaling_eigen(major, minor, position_angle, x_scale, y_scale);
    }

    // CASA's `_transformEllipseByScaling` takes the ellipse for a circle
    // only when its axes are exactly equal, whatever their unit. (Its circle
    // has the reciprocal of the axis, `sqrt(k1)`, against its evident intent;
    // the circle has the axis.)
    if axis1 == axis2 {
        return (axis1, axis1, 0.0);
    }
    if axis1 > axis2 {
        (
            axis1,
            axis2,
            if position_angle >= 0.0 {
                j1.sqrt().acos()
            } else {
                -j1.sqrt().acos()
            },
        )
    } else {
        (
            axis2,
            axis1,
            if position_angle >= 0.0 {
                j2.sqrt().acos()
            } else {
                -j2.sqrt().acos()
            },
        )
    }
}

fn transform_ellipse_by_scaling_eigen(
    major: f64,
    minor: f64,
    position_angle: f64,
    x_scale: f64,
    y_scale: f64,
) -> (f64, f64, f64) {
    if !(major.is_finite()
        && minor.is_finite()
        && position_angle.is_finite()
        && x_scale.is_finite()
        && y_scale.is_finite())
        || major <= 0.0
        || minor <= 0.0
        || x_scale <= 0.0
        || y_scale <= 0.0
    {
        return (f64::NAN, f64::NAN, f64::NAN);
    }
    let axis_scale = major.max(minor);
    let scale = x_scale.max(y_scale);
    let (m, n) = (major / axis_scale, minor / axis_scale);
    let (sx, sy) = (x_scale / scale, y_scale / scale);
    let (sin, cos) = position_angle.sin_cos();
    let (m2, n2) = (m * m, n * n);
    let cxx = (m2 * cos * cos + n2 * sin * sin) * sx * sx;
    let cyy = (m2 * sin * sin + n2 * cos * cos) * sy * sy;
    let cxy = (m2 - n2) * cos * sin * sx * sy;
    let half_trace = 0.5 * (cxx + cyy);
    let discriminant = 0.5 * (cxx - cyy).hypot(2.0 * cxy);
    let lambda_major = half_trace + discriminant;
    let det_sqrt = m * n * sx * sy;
    let lambda_minor = if lambda_major > 0.0 {
        (det_sqrt * det_sqrt / lambda_major).min(lambda_major)
    } else {
        0.0
    };
    let factor = axis_scale * scale;
    let axis1 = factor * lambda_major.sqrt();
    let axis2 = (factor * lambda_minor.sqrt()).min(axis1);
    if axis1 == axis2 {
        return (axis1, axis1, 0.0);
    }
    (
        axis1,
        axis2,
        normalize_position_angle(0.5 * (2.0 * cxy).atan2(cxx - cyy)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_general_search_cannot_return_a_partial_envelope() {
        // The oblique fourth beam fits inside A. The perpendicular pair A,C
        // gives 9 by 8, which excludes the long axis of B.
        let beams = [
            EllipticalGaussian::new(8.0, 6.0, 0.0),
            EllipticalGaussian::new(12.0, 3.0, 0.0),
            EllipticalGaussian::new(9.0, 4.0, std::f64::consts::FRAC_PI_2),
            EllipticalGaussian::new(4.0, 2.0, 0.37),
        ];
        assert_eq!(
            common_enclosing_gaussian(&beams, std::f64::consts::PI / 648000.0),
            Err(EllipticalGaussianError::NoEnclosure)
        );
    }

    #[test]
    fn resolving_position_angles_does_not_snap_nearby_beams_to_shared_axes() {
        let a = EllipticalGaussian::new(12.0, 3.0, 0.0);
        for angle in [1.0e-10, std::f64::consts::FRAC_PI_2 + 1.0e-10] {
            let b = EllipticalGaussian::new(9.0, 8.0, angle);
            assert_eq!(shared_axes(&[a, b]), None);
        }
    }

    /// The widths of the three beams along the two common axes are
    /// (8,6), (12,3), (4,9). Each width maximum is necessary, and together
    /// they enclose every input. Check the actual covariance after rotation.
    #[test]
    fn shared_axes_enclose_all_planes_in_any_channel_order() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        for rotation in [0.0_f64, 20.0, 89.5, -72.0] {
            for unit in [arcsec, 1.0] {
                let scale = arcsec / unit;
                let beam = |a: f64, b: f64, offset: f64| {
                    EllipticalGaussian::new(a * scale, b * scale, (rotation + offset).to_radians())
                };
                let a = beam(8.0, 6.0, 0.0);
                let b = beam(12.0, 3.0, 0.0);
                let c = beam(9.0, 4.0, 90.0);
                for planes in [
                    [a, b, c],
                    [a, c, b],
                    [b, a, c],
                    [b, c, a],
                    [c, a, b],
                    [c, b, a],
                ] {
                    let result = common_enclosing_gaussian(&planes, unit).unwrap();
                    assert_eq!((result.major, result.minor), (12.0 * scale, 9.0 * scale));
                    assert!((result.position_angle - rotation.to_radians()).sin().abs() < 1.0e-14);
                    let target = gaussian_covariance(result);
                    for plane in planes {
                        let input = gaussian_covariance(plane);
                        let xx = target[0][0] - input[0][0];
                        let yy = target[1][1] - input[1][1];
                        let xy = target[0][1] - input[0][1];
                        let minimum = (xx + yy - (xx - yy).hypot(2.0 * xy)) / 2.0;
                        assert!(
                            minimum >= -1.0e-10 * scale * scale,
                            "{result:?} excludes {plane:?}"
                        );
                    }
                }
                let duplicate = common_enclosing_gaussian(&[a, a, b, c, c], unit).unwrap();
                assert_eq!(duplicate, beam(12.0, 9.0, 0.0));
                let aligned = common_enclosing_gaussian(&[b, beam(9.0, 8.0, 0.0)], unit).unwrap();
                assert_eq!(aligned, beam(12.0, 8.0, 0.0));
                let circle = common_enclosing_gaussian(&[b, beam(12.0, 3.0, 90.0)], unit).unwrap();
                assert_eq!(circle, EllipticalGaussian::new(b.major, b.major, 0.0));
            }
        }
    }

    /// Casacore's `minMax` keeps the first maximum, even when the equal-area
    /// beams differ in shape and can produce different enclosing ellipses.
    #[test]
    fn the_first_equal_area_beam_is_the_maximum() {
        let beams = [
            EllipticalGaussian::new(4.0, 2.0, 0.0),
            EllipticalGaussian::new(8.0, 1.0, 0.0),
        ];
        assert_eq!(largest_area(&beams).map(|(index, _)| index), Some(0));
    }

    /// GaussianBeam::_unwrap leaves an angle inside its canonical interval
    /// unchanged, avoiding a lossy round trip through a full turn.
    #[test]
    fn canonical_position_angles_are_left_unchanged() {
        let angle = -0.349_065_850_398_865_9;
        assert_eq!(normalize_position_angle(angle), angle);
    }

    #[test]
    fn common_envelope_reuses_one_working_set_for_many_planes() {
        let pair = [
            EllipticalGaussian::new(7.0, 4.0, 35_f64.to_radians()),
            EllipticalGaussian::new(6.0, 5.0, -20_f64.to_radians()),
        ];
        let expected = common_enclosing_gaussian(&pair, 1.0).unwrap();
        let repeated = pair.into_iter().cycle().take(16_384).collect::<Vec<_>>();
        assert_eq!(common_enclosing_gaussian(&repeated, 1.0).unwrap(), expected);
    }

    /// CASA 6.7.6.14 `image.commonbeam()` for a 10-channel, two-Stokes
    /// image with a blank PSF replaced by the image's largest beam. CASA's
    /// beam matrix visits channels first within each polarization.
    #[test]
    fn common_envelope_matches_casas_multistokes_beam_matrix() {
        let values = [
            (
                0.000_659_920_363_505_466_7,
                0.000_277_714_375_479_345_24,
                -1.006_629_886_598_266_8,
            ),
            (
                0.000_489_199_949_523_298_2,
                0.000_332_711_701_991_262_23,
                0.534_970_100_282_602_5,
            ),
            (
                0.000_575_668_982_898_358_4,
                0.000_251_585_111_889_876_9,
                0.498_537_038_391_696_7,
            ),
            (
                0.000_445_553_375_482_662,
                0.000_232_902_929_545_132_06,
                0.677_320_743_101_792_8,
            ),
        ];
        let beams = values.map(|(major, minor, pa)| EllipticalGaussian::new(major, minor, pa));
        let mut channel_major = vec![beams[0], beams[1], beams[2], beams[3]];
        channel_major.extend([beams[3]; 16]);
        let matrix = (0..2)
            .flat_map(|pol| (0..10).map(move |channel| channel * 2 + pol))
            .map(|index| channel_major[index])
            .collect::<Vec<_>>();
        let common = common_enclosing_gaussian(&matrix, 1.0).expect("a common beam");
        let arcsec = std::f64::consts::PI / (180.0 * 3_600.0);
        assert!(
            (common.major / arcsec - 137.588_692_242_4).abs() < 1.0e-4,
            "{common:?}"
        );
        assert!(
            (common.minor / arcsec - 118.268_296_464_4).abs() < 1.0e-4,
            "{common:?}"
        );
        assert!(
            (common.position_angle.to_degrees() + 49.863_390_056_5).abs() < 1.0e-4,
            "{common:?}"
        );
    }

    /// The caller's axis-unit conversion must describe a finite positive
    /// angular unit, even when a single beam needs no enclosure work.
    #[test]
    fn a_common_beam_requires_a_valid_axis_unit() {
        let beam = [EllipticalGaussian::new(2.0, 1.0, 0.0)];
        for unit in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert_eq!(
                common_enclosing_gaussian(&beam, unit),
                Err(EllipticalGaussianError::InvalidGaussian)
            );
        }
    }

    /// CASA's arcsecond intermediate changes the selected enclosing beam by
    /// more than the beam-width tolerance for this four-ellipse case.
    #[test]
    fn common_envelope_uses_casas_arcsecond_construction() {
        // CASA 6.7.6.14 on both macOS arm64 and Linux x86_64.
        let beams = [
            EllipticalGaussian::new(
                0.0005809635837183702,
                0.00020457213860555773,
                -0.5057805957649828,
            ),
            EllipticalGaussian::new(
                0.0005138004240856247,
                0.0004535695954251352,
                -1.2346990816943277,
            ),
            EllipticalGaussian::new(
                0.0006020567778759575,
                0.00036222932439029874,
                0.06148508161977695,
            ),
            EllipticalGaussian::new(
                0.0005470056526564798,
                0.0002815481172101375,
                -1.4136485087299806,
            ),
        ];
        let actual = common_enclosing_gaussian(&beams, 1.0).expect("common beam");
        let expected = [
            0.000_605_180_207_818_001,
            0.000_542_898_009_337_946_4,
            -0.132_838_294_776_703_72,
        ];
        assert!(
            (actual.major / expected[0] - 1.0).abs() < 1.0e-5,
            "{actual:?}"
        );
        assert!(
            (actual.minor / expected[1] - 1.0).abs() < 1.0e-5,
            "{actual:?}"
        );
        assert!(
            (actual.position_angle - expected[2]).abs() < 1.0e-5,
            "{actual:?}"
        );
        let arcsec = std::f64::consts::PI / (180.0 * 3_600.0);
        let arcsecond_beams = beams.map(|beam| {
            EllipticalGaussian::new(
                beam.major / arcsec,
                beam.minor / arcsec,
                beam.position_angle,
            )
        });
        let converted = common_enclosing_gaussian(&arcsecond_beams, arcsec).unwrap();
        assert!(
            (converted.major * arcsec / expected[0] - 1.0).abs() < 1.0e-5,
            "{converted:?}"
        );
        assert!(
            (converted.minor * arcsec / expected[1] - 1.0).abs() < 1.0e-5,
            "{converted:?}"
        );
        assert!(
            (converted.position_angle - expected[2]).abs() < 1.0e-5,
            "{converted:?}"
        );
    }

    /// Quantum::getValue divides by the unit ratio; the reciprocal's
    /// rounding selects a different problem ellipse for this CASA case.
    #[test]
    fn common_envelope_converts_units_as_casacore_quantities_do() {
        let beams = [
            EllipticalGaussian::new(
                0.0007727863731880232,
                0.00033200693569560637,
                -0.812140157042141,
            ),
            EllipticalGaussian::new(
                0.00039255666117823994,
                0.00033608794032501815,
                0.31051603323814825,
            ),
            EllipticalGaussian::new(
                0.0005881801911219445,
                0.00048705032806029247,
                1.0510436721238698,
            ),
            EllipticalGaussian::new(
                0.0007703389977759783,
                0.00033883616355163894,
                0.6120396306758029,
            ),
        ];
        // CASA 6.7.6.14, macOS arm64 and Linux x86_64.
        let expected = [
            0.000_787_216_897_466_756_1,
            0.000_763_692_822_239_434_6,
            0.039_569_785_610_749_42,
        ];
        let actual = common_enclosing_gaussian(&beams, 1.0).expect("common beam");
        assert!(
            (actual.major / expected[0] - 1.0).abs() < 1e-5,
            "{actual:?}"
        );
        assert!(
            (actual.minor / expected[1] - 1.0).abs() < 1e-5,
            "{actual:?}"
        );
        assert!(
            (actual.position_angle - expected[2]).abs() < 1e-5,
            "{actual:?}"
        );
    }

    #[test]
    fn common_envelope_matches_the_casa_two_beam_reference() {
        let arcsec = std::f64::consts::PI / (180.0 * 3_600.0);
        let beams = [
            EllipticalGaussian::new(7.0 * arcsec, 4.0 * arcsec, 35_f64.to_radians()),
            EllipticalGaussian::new(6.0 * arcsec, 5.0 * arcsec, -20_f64.to_radians()),
        ];
        let common = common_enclosing_gaussian(&beams, 1.0).expect("common beam");
        // CASA 6.7.6.14 `image.commonbeam()` on this exact two-plane set.
        assert!(
            (common.major / arcsec - 7.116_149_425_836_256).abs() < 1.0e-6,
            "computed common beam: {common:?}"
        );
        assert!(
            (common.minor / arcsec - 5.640_938_804_984_346).abs() < 1.0e-6,
            "computed common beam: {common:?}"
        );
        assert!(
            (common.position_angle.to_degrees() - 23.593_728_922_728_804).abs() < 1.0e-6,
            "computed common beam: {common:?}"
        );
    }

    /// A beam equal to the largest is passed over, as CASA passes it over:
    /// two Stokes planes' equal 0.09 by 0.05 arcsec beams (radians) failed
    /// the enclosure test by rounding, and enclosing the largest with its
    /// own copy gave no ellipse.
    #[test]
    fn a_copy_of_the_largest_beam_is_passed_over() {
        let largest = EllipticalGaussian::new(
            4.471_597_567_379_012e-7,
            2.275_313_022_046_005_3e-7,
            -0.006_651_467_446_095_271,
        );
        let smaller = EllipticalGaussian::new(
            4.459_097_676_174_015e-7,
            2.269_180_481_074_049_3e-7,
            -0.006_636_139_185_516_454,
        );
        assert_eq!(
            common_enclosing_gaussian(&[largest, largest, smaller, smaller], 1.0),
            Ok(largest)
        );
    }

    /// A scaled ellipse that is nearly, not exactly, a circle keeps its
    /// axes: an absolute tolerance of 1e-12 took sub-arcsecond beams in
    /// radians (a few 1e-7) within 1e-5 of circular for a circle of the
    /// reciprocal axis, about 3e6, from which the common beam grew a
    /// non-finite ellipse for ever.
    #[test]
    fn a_nearly_circular_scaled_ellipse_keeps_its_scale() {
        let (major, minor): (f64, f64) = (4.471_597_567_379_012e-7, 2.275_313_022_046_005e-7);
        // Scale it to a circle of the equal-area axis, then stretch x by a
        // part in a million.
        let equal = (major * minor).sqrt();
        let (x_scale, y_scale) = (equal / major * (1.0 + 1.0e-6), equal / minor);
        let (axis1, axis2, _) = transform_ellipse_by_scaling(major, minor, 0.0, x_scale, y_scale);
        assert!(
            (axis1 / equal - 1.0).abs() < 1.0e-5 && (axis2 / equal - 1.0).abs() < 1.0e-5,
            "{axis1:e}, {axis2:e} for a circle of {equal:e}"
        );
    }

    /// The common beam of a block of a cube's I and V beams, about 0.09 by
    /// 0.05 arcsec (radians), is found, and is the set's beam in arcseconds,
    /// the unit CASA's `getCommonBeam` works in, within one step of the
    /// 0.1% growth by which that algorithm encloses a pair (rounding in
    /// either unit can take one more). It once grew a non-finite ellipse for
    /// ever; it runs on a thread here so that a regression fails rather than
    /// hangs.
    #[test]
    fn the_common_beam_of_sub_arcsecond_beams_is_found_whatever_the_unit() {
        let beams = [
            (
                4.471_597_567_379_012e-7,
                2.275_313_022_046_005e-7,
                -0.006_651_467_446_095_271,
            ),
            (
                4.459_097_676_174_015e-7,
                2.269_180_481_074_049e-7,
                -0.006_636_139_185_516_454,
            ),
            (
                4.446_663_714_896_679e-7,
                2.263_097_828_255_912e-7,
                -0.006_620_643_437_072_206,
            ),
            (
                4.434_288_632_217_844e-7,
                2.257_043_733_320_881e-7,
                -0.006_610_111_467_198_782,
            ),
            (
                4.422_028_486_204_345e-7,
                2.251_034_414_326_026e-7,
                -0.006_595_494_249_825_071,
            ),
            (
                4.409_816_641_795_604e-7,
                2.245_055_063_480_108e-7,
                -0.006_582_559_193_186_771,
            ),
            (
                4.397_669_669_615_152e-7,
                2.239_118_549_458_848e-7,
                -0.006_568_831_950_153_904,
            ),
            (
                4.385_620_358_343_588e-7,
                2.233_217_644_649_855e-7,
                -0.006_560_902_283_978_464,
            ),
            (
                4.373_624_989_740_112e-7,
                2.227_353_759_318_961e-7,
                -0.006_543_279_647_702_705,
            ),
            (
                4.361_700_839_561_17e-7,
                2.221_524_072_934_501e-7,
                -0.006_530_641_075_795_137,
            ),
            (
                4.349_845_439_841_554e-7,
                2.215_731_582_311_37e-7,
                -0.006_516_701_091_964_254,
            ),
            (
                4.338_077_476_603_544e-7,
                2.209_976_992_582_482e-7,
                -0.006_506_659_622_268_164,
            ),
            (
                4.324_544_213_109_895e-7,
                2.204_539_888_949_102e-7,
                -0.006_672_069_493_840_556,
            ),
            (
                4.312_872_853_081_4e-7,
                2.198_860_748_442_245e-7,
                -0.006_660_263_679_922_289,
            ),
            (
                4.298_355_576_603_232e-7,
                2.193_680_489_473_581e-7,
                -0.006_413_735_586_021_764,
            ),
        ];
        let arcsec = std::f64::consts::PI / (180.0 * 3_600.0);
        let set = move |unit: f64| {
            beams
                .iter()
                .flat_map(|&(major, minor, angle)| {
                    // Each beam twice, as Stokes I and V share it.
                    [EllipticalGaussian::new(major / unit, minor / unit, angle); 2]
                })
                .collect::<Vec<_>>()
        };
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let found = (
                common_enclosing_gaussian(&set(1.0), 1.0),
                common_enclosing_gaussian(&set(arcsec), arcsec),
            );
            sender.send(found).expect("the test waits");
        });
        let (radians, arcseconds) = receiver
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the common beam is found");
        let radians = radians.expect("a common beam in radians");
        let arcseconds = arcseconds.expect("a common beam in arcseconds");
        let step = 1.001_f64 * (1.0 + 1.0e-9) - 1.0;
        assert!(
            (radians.major / arcsec / arcseconds.major - 1.0).abs() <= step
                && (radians.minor / arcsec / arcseconds.minor - 1.0).abs() <= step
                && (radians.position_angle - arcseconds.position_angle).abs() < 1.0e-9,
            "{radians:?} in radians, {arcseconds:?} in arcseconds"
        );
        for beam in set(1.0) {
            assert!(
                beam == radians || enclosure_test(radians)(beam),
                "{radians:?} encloses {beam:?}"
            );
        }
    }

    #[test]
    fn covariance_deconvolution_round_trips_an_axis_aligned_pair() {
        let source = EllipticalGaussian::new(4.0e-6, 2.0e-6, 0.0);
        let target = EllipticalGaussian::new(5.0e-6, 3.0e-6, 0.0);
        let smoothing = deconvolving_gaussian(target, source)
            .expect("deconvolution")
            .expect("nonzero smoothing beam");
        assert!((smoothing.major.hypot(source.major) - target.major).abs() < 1.0e-15);
        assert!((smoothing.minor.hypot(source.minor) - target.minor).abs() < 1.0e-15);
    }

    #[test]
    fn thin_smoothing_preserves_covariance_at_microarcsecond_scales() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        for cell in [arcsec, 1.0e-5 * arcsec] {
            for degrees in [0.0_f64, 37.0, 90.0] {
                let pa = degrees.to_radians();
                let source = EllipticalGaussian::new(12.0 * cell, 3.0 * cell, pa);
                for minor in [3.0, 3.00001] {
                    let target = EllipticalGaussian::new(15.0 * cell, minor * cell, pa);
                    let smoothing = deconvolving_gaussian(target, source).unwrap().unwrap();
                    let [s, k, t] = [source, smoothing, target].map(gaussian_covariance);
                    for i in 0..2 {
                        for j in 0..2 {
                            let error = s[i][j] + k[i][j] - t[i][j];
                            assert!(error.abs() <= 1.0e-12 * cell * cell);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn deconvolving_gaussian_is_scale_invariant_and_rejects_smaller_subarcsecond_targets() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        let alma_source = EllipticalGaussian::new(0.09 * arcsec, 0.05 * arcsec, 0.2);
        let smaller = EllipticalGaussian::new(0.04 * arcsec, 0.02 * arcsec, 0.2);
        let crossed = EllipticalGaussian::new(0.20 * arcsec, 0.02 * arcsec, 0.2);
        assert_eq!(
            deconvolving_gaussian(smaller, alma_source),
            Err(EllipticalGaussianError::TargetSmallerThanSource)
        );
        assert_eq!(
            deconvolving_gaussian(crossed, alma_source),
            Err(EllipticalGaussianError::TargetSmallerThanSource)
        );

        // Extreme scales from 1e-250 through 1e+250 must neither underflow nor overflow to NaN.
        for scale in [1.0e-250, 1.0e-13, 1.0, 1.0e3, 1.0e250] {
            let src = EllipticalGaussian::new(4.0 * scale, 2.0 * scale, 0.3);
            let tgt = EllipticalGaussian::new(5.0 * scale, 3.0 * scale, 0.3);
            let k = deconvolving_gaussian(tgt, src)
                .expect("valid deconvolution")
                .expect("distinct beams");
            assert!((k.major / scale - 3.0).abs() < 1.0e-13, "{scale:e}: {k:?}");
            assert!(
                (k.minor / scale - 5.0_f64.sqrt()).abs() < 1.0e-13,
                "{scale:e}: {k:?}"
            );
            assert!((k.position_angle - 0.3).abs() < 1.0e-13, "{scale:e}: {k:?}");
            assert_eq!(
                deconvolving_gaussian(
                    EllipticalGaussian::new(4.0 * scale, 2.0 * scale, 0.3 + std::f64::consts::PI),
                    src,
                ),
                Ok(None)
            );
        }

        // Nearly circular difference avoids trace^2/4 - det cancellation.
        let near_circ_src = EllipticalGaussian::new(1.0, 1.0, 0.0);
        let near_circ_tgt =
            EllipticalGaussian::new((2.0 + 1.0e-9_f64).sqrt(), 2.0_f64.sqrt(), 0.37);
        let k = deconvolving_gaussian(near_circ_tgt, near_circ_src)
            .expect("valid")
            .expect("nonzero");
        assert!((k.major - (1.0 + 1.0e-9_f64).sqrt()).abs() < 1.0e-14);
        assert!((k.minor - 1.0).abs() < 1.0e-14);
        assert!((k.position_angle - 0.37).abs() < 1.0e-6);

        // Circular difference takes canonical PA = 0.0, not +pi/2.
        let circ = deconvolving_gaussian(
            EllipticalGaussian::new(5.0, 5.0, 0.4),
            EllipticalGaussian::new(3.0, 3.0, -0.2),
        )
        .expect("valid")
        .expect("nonzero");
        assert!((circ.major - 4.0).abs() < 1.0e-14);
        assert!((circ.minor - 4.0).abs() < 1.0e-14);
        assert_eq!(circ.position_angle, 0.0);

        for invalid in [
            EllipticalGaussian::new(0.0, 1.0, 0.0),
            EllipticalGaussian::new(1.0, 2.0, 0.0),
            EllipticalGaussian::new(f64::NAN, 1.0, 0.0),
            EllipticalGaussian::new(f64::INFINITY, 1.0, 0.0),
            EllipticalGaussian::new(2.0, 1.0, f64::NAN),
        ] {
            assert_eq!(
                deconvolving_gaussian(invalid, near_circ_src),
                Err(EllipticalGaussianError::InvalidGaussian)
            );
            assert_eq!(
                deconvolving_gaussian(near_circ_src, invalid),
                Err(EllipticalGaussianError::InvalidGaussian)
            );
        }
    }

    #[test]
    fn common_enclosing_handles_r_equals_t_exact_circle_and_branch_cut_pairs() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        // 45 deg (and 45 deg + 1e-16) against a circular largest beam hits r == t in CASA's formula.
        for offset in [0.0, 1.0e-16, 1.0e-12] {
            let beams = [
                EllipticalGaussian::new(10.0 * arcsec, 10.0 * arcsec, 0.0),
                EllipticalGaussian::new(
                    12.0 * arcsec,
                    6.0 * arcsec,
                    std::f64::consts::FRAC_PI_4 + offset,
                ),
                EllipticalGaussian::new(4.0 * arcsec, 2.0 * arcsec, 10.0_f64.to_radians()),
            ];
            let common = common_enclosing_gaussian(&beams, 1.0).expect("encloses 45 deg beam");
            assert!((common.major / arcsec - 12.0).abs() < 0.02, "{common:?}");
            assert!((common.minor / arcsec - 10.0).abs() < 0.02, "{common:?}");
            for beam in beams {
                assert!(deconvolving_gaussian(common, beam).is_ok());
            }
        }

        // Exact circle scaling (r == t, s == 0) must return finite equal axes, not NaN.
        let (a1, a2, ang) = transform_ellipse_by_scaling(
            12.0,
            6.0,
            0.0,
            std::f64::consts::FRAC_1_SQRT_2,
            std::f64::consts::SQRT_2,
        );
        let expected = 72.0_f64.sqrt();
        assert!((a1 - expected).abs() < 1.0e-12 && (a2 - expected).abs() < 1.0e-12);
        assert!(ang.is_finite());

        // Pairs straddling the +/-90 deg branch cut must succeed with rotational invariance.
        for deg in [60.0_f64, 70.0, 85.0] {
            for sign in [1.0_f64, -1.0] {
                let pair = [
                    EllipticalGaussian::new(
                        10.0 * arcsec,
                        5.0 * arcsec,
                        (-sign * deg).to_radians(),
                    ),
                    EllipticalGaussian::new(12.0 * arcsec, 3.0 * arcsec, (sign * deg).to_radians()),
                ];
                let rotated = pair.map(|beam| {
                    EllipticalGaussian::new(
                        beam.major,
                        beam.minor,
                        normalize_position_angle(beam.position_angle + 20.0_f64.to_radians()),
                    )
                });
                let common = common_enclosing_gaussian(&pair, 1.0).expect("encloses across +/-90");
                let rot_common = common_enclosing_gaussian(&rotated, 1.0).expect("rotated pair");
                assert!(
                    (common.major / rot_common.major - 1.0).abs() < 2.0e-3
                        && (common.minor / rot_common.minor - 1.0).abs() < 2.0e-3,
                    "deg={deg}, sign={sign}: {common:?} vs {rot_common:?}"
                );
                for beam in pair {
                    assert!(deconvolving_gaussian(common, beam).is_ok());
                }
            }
        }
    }

    #[test]
    fn gaussian_covariance_is_exact_at_zero_position_angle() {
        let cov = gaussian_covariance(EllipticalGaussian::new(1.0e10, 1.0e-6, 0.0));
        assert_eq!(cov[0][0], 1.0e-12);
        assert_eq!(cov[0][1].to_bits(), 0.0_f64.to_bits());
        assert_eq!(cov[1][0].to_bits(), 0.0_f64.to_bits());
        assert_eq!(cov[1][1], 1.0e20);
    }
}
