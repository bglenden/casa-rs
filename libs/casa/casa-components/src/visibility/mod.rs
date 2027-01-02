// SPDX-License-Identifier: LGPL-3.0-or-later
//! A component's visibility, as CASA's `SkyCompRep::visibility` forms it
//! (`components/ComponentModels`): the flux in Stokes, scaled by the spectral
//! model at the frequency, converted to the data's polarisation basis, and
//! scaled by the shape's visibility at the baseline.
//!
//! The baseline is in metres and already rotated to the component's
//! reference direction, with CASA's sign: `SimpleComponentFTMachine::get`
//! negates u and v before it rotates them. The frequency is the data's,
//! taken in the frame of the spectral model's reference frequency, as CASA
//! takes it ("the frequency is expected to be in the frame of the
//! component").
//!
//! What casa-rs does not evaluate is refused rather than approximated:
//! - a tabular spectrum whose reference frequency is in another frame than
//!   its tabulation, which CASA converts through a frame casa-rs would have
//!   to build, and a table of fewer than two points, which CASA's linear
//!   interpolation reads out of bounds;
//! - a flux unit that is not a flux density (`Jy.km/s`, `K.rad2`), which
//!   CASA's `convertUnit(Unit("Jy"))` cannot convert either.

use casa_core::quanta::{Quantity, Unit};
use num_complex::Complex64;

use crate::component_type::Polarisation;
use crate::error::ComponentError;
use crate::shape::{ComponentShape, Ellipse, ShapeKind};
use crate::spectrum::{SpectralKind, SpectralModel, TabularSpectrum};
use crate::{Flux, SkyComponent};

mod limb_darkening;
use limb_darkening::LimbDarkening;

/// The speed of light, m/s (casacore `C::c`).
const SPEED_OF_LIGHT_M_PER_S: f64 = 299_792_458.0;

impl Flux {
    /// Whether the flux is physical in CASA's Stokes convention.
    ///
    /// CASA requires imaginary Stokes values to be within 1e-13 of zero and
    /// squared Stokes I to be at least the sum of squared Q, U, and V. It does
    /// not reject a negative I on its own. Non-finite Stokes values are
    /// unphysical, and magnitudes are scaled before squaring so extreme values
    /// do not overflow or underflow.
    #[must_use]
    pub fn is_physical(&self) -> bool {
        let [i, q, u, v] = to_stokes(*self.values(), self.polarisation());
        if ![i, q, u, v]
            .iter()
            .all(|value| value.re.is_finite() && value.im.abs() <= 1e-13)
        {
            return false;
        }
        let scale = i.re.abs().max(q.re.abs()).max(u.re.abs()).max(v.re.abs());
        if scale == 0.0 {
            return true;
        }
        let (si, sq, su, sv) = (i.re / scale, q.re / scale, u.re / scale, v.re / scale);
        si * si >= sq * sq + su * su + sv * sv
    }

    /// The flux as real Stokes I, Q, U and V in Jy: `convertUnit("Jy")`, then
    /// `FluxRep::value(Vector<Double>&)`, which converts to Stokes and keeps
    /// the real parts.
    ///
    /// # Errors
    ///
    /// [`ComponentError::FluxUnit`] when the unit is not a flux density.
    pub fn stokes_jy_values(&self) -> Result<[f64; 4], ComponentError> {
        let jy = Unit::new("Jy").expect("Jy is a unit");
        let scale = Quantity::with_unit(1.0, self.unit().clone())
            .get_value_in(&jy)
            .map_err(|_| ComponentError::FluxUnit(self.unit().name().to_string()))?;
        let stokes = to_stokes(*self.values(), self.polarisation());
        Ok(stokes.map(|value| value.re * scale))
    }
}

/// `values` in `from`'s representation, as complex Stokes I, Q, U and V
/// (`Flux::linearToStokes`, `Flux::circularToStokes`).
pub(crate) fn to_stokes(values: [Complex64; 4], from: Polarisation) -> [Complex64; 4] {
    let [a, b, c, d] = values;
    match from {
        Polarisation::Stokes => values,
        Polarisation::Circular => [
            (a + d) / 2.0,
            (b + c) / 2.0,
            Complex64::new((b.im - c.im) / 2.0, (c.re - b.re) / 2.0),
            (a - d) / 2.0,
        ],
        Polarisation::Linear => [
            (a + d) / 2.0,
            (a - d) / 2.0,
            (b + c) / 2.0,
            Complex64::new((b.im - c.im) / 2.0, (c.re - b.re) / 2.0),
        ],
    }
}

/// Real Stokes I, Q, U and V in `basis`'s order (`Flux::stokesToCircular`,
/// `Flux::stokesToLinear`): RR = I + V, RL = Q + iU, LR = Q − iU, LL = I − V,
/// or XX = I + Q, XY = U + iV, YX = U − iV, YY = I − Q.
#[must_use]
pub fn stokes_in(basis: Polarisation, iquv: [f64; 4]) -> [Complex64; 4] {
    let [i, q, u, v] = iquv;
    match basis {
        Polarisation::Stokes => iquv.map(|value| Complex64::new(value, 0.0)),
        Polarisation::Circular => [
            Complex64::new(i + v, 0.0),
            Complex64::new(q, u),
            Complex64::new(q, -u),
            Complex64::new(i - v, 0.0),
        ],
        Polarisation::Linear => [
            Complex64::new(i + q, 0.0),
            Complex64::new(u, v),
            Complex64::new(u, -v),
            Complex64::new(i - q, 0.0),
        ],
    }
}

impl SpectralModel {
    /// The Stokes flux at `frequency_hz` of a component whose flux at the
    /// reference frequency is `iquv`: CASA's matrix `sampleStokes`, which
    /// `SkyCompRep::visibility` uses.
    /// - Constant: `iquv` unchanged.
    /// - Spectral index: I scales as `(ν/ν₀)^α₀`, Q and U as
    ///   `(ν/ν₀)^(α₀+α₁)` and V as `(ν/ν₀)^(α₀+α₃)`, then Q and U rotate by
    ///   twice `α₂ c² (ν₀² − ν²)/(ν² ν₀²)` (a rotation measure). A single
    ///   index is `[α, 0, 0, 0]`: CASA's matrix sampler has no branch for it
    ///   and reads the missing indices out of bounds (`docs/CASA (C++)
    ///   bugs.md`), which for an unpolarised component multiplies zeros.
    /// - Power-log-polynomial: I scales as `x^(c₀ + c₁ ln x + c₂ ln²x + …)`
    ///   with `x = ν/ν₀`; Q, U and V are unchanged.
    /// - Tabular: the tabulated Stokes values, interpolated linearly in
    ///   frequency and extrapolated from the end points
    ///   (`InterpolateArray1D::linear`); the component's own flux does not
    ///   enter.
    ///
    /// # Errors
    ///
    /// [`ComponentError::Spectrum`] for a tabular spectrum casa-rs does not
    /// evaluate (see the module documentation), repeated or non-finite
    /// frequencies in the tabulation, or a non-positive or non-finite
    /// reference/query frequency for a spectral index or power-log polynomial.
    pub fn sample_stokes(
        &self,
        frequency_hz: f64,
        iquv: [f64; 4],
    ) -> Result<[f64; 4], ComponentError> {
        let nu0 = self.reference_frequency().hz();
        let positive = |spectrum: &'static str, hz: f64, label: &str| {
            if hz.is_finite() && hz > 0.0 {
                Ok(hz)
            } else {
                Err(ComponentError::Spectrum {
                    spectrum,
                    reason: format!("the {label} {hz} Hz must be finite and positive"),
                })
            }
        };
        Ok(match self.kind() {
            SpectralKind::Constant => iquv,
            SpectralKind::SpectralIndex(index) => {
                let nu0 = positive("spectral index", nu0, "reference frequency")?;
                let nu = positive("spectral index", frequency_hz, "frequency")?;
                let [a0, a1, a2, a3] =
                    index
                        .stokes_indices()
                        .unwrap_or([index.index(), 0.0, 0.0, 0.0]);
                let ratio = nu / nu0;
                let [i, q, u, v] = iquv;
                let (mut q, mut u) = (q * ratio.powf(a0 + a1), u * ratio.powf(a0 + a1));
                if a2 != 0.0 {
                    let lambda = SPEED_OF_LIGHT_M_PER_S / nu;
                    let lambda0 = SPEED_OF_LIGHT_M_PER_S / nu0;
                    let two_alpha = 2.0 * a2 * (lambda - lambda0) * (lambda + lambda0);
                    let (sin, cos) = two_alpha.sin_cos();
                    (q, u) = (cos * q - sin * u, sin * q + cos * u);
                }
                [i * ratio.powf(a0), q, u, v * ratio.powf(a0 + a3)]
            }
            SpectralKind::PowerLogPolynomial(polynomial) => {
                let nu0 = positive("power-log-polynomial", nu0, "reference frequency")?;
                let nu = positive("power-log-polynomial", frequency_hz, "frequency")?;
                let x = nu / nu0;
                let log_x = x.ln();
                let exponent = polynomial
                    .coefficients()
                    .iter()
                    .rev()
                    .fold(0.0, |acc, &coefficient| acc * log_x + coefficient);
                let [i, q, u, v] = iquv;
                [i * x.powf(exponent), q, u, v]
            }
            SpectralKind::Tabular(table) => {
                tabular_stokes(table, self.reference_frequency().refer(), frequency_hz)?
            }
        })
    }
}

/// `table`'s Stokes values at `frequency_hz` (see
/// [`SpectralModel::sample_stokes`]).
fn tabular_stokes(
    table: &TabularSpectrum,
    reference_frame: casa_core::measures::frequency::FrequencyRef,
    frequency_hz: f64,
) -> Result<[f64; 4], ComponentError> {
    let refused = |reason: String| ComponentError::Spectrum {
        spectrum: "tabular",
        reason,
    };
    if !frequency_hz.is_finite() {
        return Err(refused(format!(
            "the frequency {frequency_hz} Hz must be finite"
        )));
    }
    if table.frame() != reference_frame {
        return Err(refused(format!(
            "a reference frequency in {reference_frame:?} and a tabulation in {:?}: casa-rs \
             does not convert the data's frequencies between them",
            table.frame()
        )));
    }
    let frequencies = table.frequencies_hz();
    if frequencies.len() < 2 {
        return Err(refused(format!(
            "{} tabulated frequencies; linear interpolation needs two",
            frequencies.len()
        )));
    }
    if frequencies.iter().any(|frequency| !frequency.is_finite()) {
        return Err(refused("tabulated frequencies must be finite".into()));
    }
    // `binarySearchBrackets`, which takes the tabulation in either order,
    // then the bracketing pair, or the end pair.
    let ascending = frequencies[0] <= frequencies[frequencies.len() - 1];
    let upper = frequencies
        .partition_point(|frequency| {
            if ascending {
                *frequency < frequency_hz
            } else {
                *frequency > frequency_hz
            }
        })
        .clamp(1, frequencies.len() - 1);
    let (x1, x2) = (frequencies[upper - 1], frequencies[upper]);
    // InterpolateArray1D::linear checks nearAbs only on the selected pair.
    let spacing = x2 - x1;
    if !spacing.is_finite() || spacing.abs() <= NEAR_ABS {
        return Err(refused(
            "Interpolate1D::operator() data has repeated x values".into(),
        ));
    }
    let fraction = (frequency_hz - x1) / spacing;
    let (y1, y2) = (table.stokes_flux()[upper - 1], table.stokes_flux()[upper]);
    Ok(std::array::from_fn(|stokes| {
        y1[stokes] + fraction * (y2[stokes] - y1[stokes])
    }))
}

impl ComponentShape {
    /// The shape's visibility at `uvw_m` and `frequency_hz` (`visibility`
    /// of `PointShape`, `GaussianShape`, `DiskShape` and
    /// `LimbDarkenedDiskShape`), real.
    ///
    /// # Errors
    ///
    /// [`ComponentError::Visibility`] if the Fourier transform cannot be
    /// evaluated. A shape alone uses the default limb-darkening exponent;
    /// [`SkyComponent::transform`] includes its optional parameters.
    pub fn visibility_scale(
        &self,
        uvw_m: [f64; 3],
        frequency_hz: f64,
    ) -> Result<f64, ComponentError> {
        self.transform()?
            .at_baseline(uvw_m)
            .at_frequency(frequency_hz)
    }

    /// The shape's Fourier transform, prepared from its axes for evaluation
    /// at many baselines and frequencies, as `GaussianShape::updateFT` caches
    /// the Gaussian's.
    ///
    /// # Errors
    ///
    /// [`ComponentError::Visibility`] for invalid limb-darkening parameters.
    pub fn transform(&self) -> Result<ShapeTransform, ComponentError> {
        self.transform_with_limb_darkening(crate::DEFAULT_LIMB_DARKENING_EXPONENT)
    }

    fn transform_with_limb_darkening(
        &self,
        exponent: f64,
    ) -> Result<ShapeTransform, ComponentError> {
        Ok(ShapeTransform(match self.kind() {
            ShapeKind::Point => Transform::Point,
            ShapeKind::Gaussian { axes, .. } => Transform::gaussian(axes),
            ShapeKind::Disk { axes, .. } | ShapeKind::LimbDarkenedDisk { axes, .. } => {
                Transform::Disk {
                    rotation: (axes.position_angle().abs() > NEAR_ABS)
                        .then(|| axes.position_angle().sin_cos()),
                    minor_axis: axes.minor_axis(),
                    major_axis: axes.major_axis(),
                    limb: matches!(self.kind(), ShapeKind::LimbDarkenedDisk { .. })
                        .then(|| LimbDarkening::new(exponent))
                        .transpose()?,
                }
            }
        }))
    }
}

/// A shape's Fourier transform ([`ComponentShape::transform`]), holding no
/// heap. [`Self::at_baseline`] does the work that depends on the baseline,
/// so a baseline's channels each evaluate a function of frequency alone.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ShapeTransform(Transform);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Transform {
    Point,
    /// `GaussianShape`'s cached transform: casacore's `Gaussian2D` of unit
    /// height evaluated at `(x, y) = (−u, v) ν/c` (`Gaussian2D::eval`), as
    /// `exp(−(x′² + y′²))`. Its rotated and scaled coordinates are rows of
    /// coefficients on `(u, v)`, so that `x′ = (ν/c) (x_row · (u, v))` and
    /// likewise `y′`.
    Gaussian {
        x_row: [f64; 2],
        y_row: [f64; 2],
    },
    /// `DiskShape::visibility`: the baseline rotated by the position angle
    /// when it is not near zero, and scaled by the axes.
    Disk {
        rotation: Option<(f64, f64)>,
        minor_axis: f64,
        major_axis: f64,
        limb: Option<LimbDarkening>,
    },
}

impl Transform {
    /// The Gaussian of `axes`: widths `4 ln 2/(π · minor)` and `4 ln 2/(π ·
    /// major)` and the shape's position angle plus π/2
    /// (`GaussianShape::updateFT`).
    fn gaussian(axes: &Ellipse) -> Self {
        let factor = 4.0 * std::f64::consts::LN_2 / std::f64::consts::PI;
        // `setWidth`: the larger width is the major one, held as the y
        // width, and the ratio is x over y; `setPA` keeps the angle when y is
        // the larger width, as here.
        let y_width = factor / axes.minor_axis();
        let ratio = (factor / axes.major_axis()) / y_width;
        let angle = axes.position_angle() + std::f64::consts::FRAC_PI_2;
        let (sin, cos) = angle.sin_cos();
        let fwhm_to_sigma = 1.0 / 16.0_f64.ln().sqrt();
        // x′ = (cos x + sin y)/σx and y′ = (−sin x + cos y)/σy, with x = −u
        // and y = v.
        let (x_sigma, y_sigma) = (y_width * ratio * fwhm_to_sigma, y_width * fwhm_to_sigma);
        Self::Gaussian {
            x_row: [-cos / x_sigma, sin / x_sigma],
            y_row: [sin / y_sigma, cos / y_sigma],
        }
    }
}

impl ShapeTransform {
    /// The transform at `uvw_m` (rotated to the shape's reference direction,
    /// CASA's sign), as a function of frequency.
    #[must_use]
    pub fn at_baseline(&self, uvw_m: [f64; 3]) -> BaselineTransform {
        let [u, v, _] = uvw_m;
        let wavenumber_squared = 1.0 / (SPEED_OF_LIGHT_M_PER_S * SPEED_OF_LIGHT_M_PER_S);
        BaselineTransform(match self.0 {
            Transform::Point => AtBaseline::One,
            Transform::Gaussian { x_row, y_row } => {
                let x = x_row[0] * u + x_row[1] * v;
                let y = y_row[0] * u + y_row[1] * v;
                AtBaseline::Gaussian((x * x + y * y) * wavenumber_squared)
            }
            // CASA tests u + v, which also vanishes on resolved baselines
            // with opposite coordinates. Only the origin has zero spacing.
            Transform::Disk { .. } if near_zero(u) && near_zero(v) => AtBaseline::One,
            Transform::Disk {
                rotation,
                minor_axis,
                major_axis,
                limb,
            } => {
                let (u, v) =
                    rotation.map_or((u, v), |(sin, cos)| (u * cos - v * sin, u * sin + v * cos));
                AtBaseline::Disk {
                    per_hz: (u * minor_axis).hypot(v * major_axis) * std::f64::consts::PI
                        / SPEED_OF_LIGHT_M_PER_S,
                    limb,
                }
            }
        })
    }
}

/// A shape's transform at one baseline ([`ShapeTransform::at_baseline`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BaselineTransform(AtBaseline);

#[derive(Debug, Clone, Copy, PartialEq)]
enum AtBaseline {
    One,
    /// `exp(−g ν²)`.
    Gaussian(f64),
    /// A uniform or limb-darkened disk at `r = R ν`.
    Disk {
        per_hz: f64,
        limb: Option<LimbDarkening>,
    },
}

impl BaselineTransform {
    /// The shape's visibility at `frequency_hz`, real.
    ///
    /// # Errors
    ///
    /// [`ComponentError::Visibility`] when the baseline or frequency is not
    /// finite, the disk Fourier radius is negative, or a real-order Bessel
    /// evaluation fails or cannot be normalized without losing its result.
    pub fn at_frequency(&self, frequency_hz: f64) -> Result<f64, ComponentError> {
        Ok(match self.0 {
            AtBaseline::One => 1.0,
            AtBaseline::Gaussian(per_hz_squared) => {
                if !per_hz_squared.is_finite() || !frequency_hz.is_finite() {
                    return Err(ComponentError::Visibility {
                        shape: "Gaussian",
                        reason: "the baseline and frequency must be finite".into(),
                    });
                }
                if per_hz_squared == 0.0 {
                    1.0
                } else {
                    (-per_hz_squared * frequency_hz * frequency_hz).exp()
                }
            }
            AtBaseline::Disk { per_hz, limb } => {
                let r = per_hz * frequency_hz;
                match limb {
                    Some(limb) => limb.at_radius(r)?,
                    None => {
                        if !r.is_finite() || r < 0.0 {
                            return Err(ComponentError::Visibility {
                                shape: "disk",
                                reason: "the Fourier radius must be finite and nonnegative".into(),
                            });
                        }
                        if r <= 1.0e-8 {
                            1.0 - r * r / 8.0
                        } else {
                            2.0 * libm::j1(r) / r
                        }
                    }
                }
            }
        })
    }
}

/// casacore's default `nearAbs` tolerance.
const NEAR_ABS: f64 = 1.0e-13;

/// casacore `near(x, 0.0)` with its default 1e-13: relative to zero, only
/// values within `DBL_MIN` of it.
fn near_zero(x: f64) -> bool {
    x.abs() <= (1.0 + 1.0e-13) * f64::MIN_POSITIVE
}

impl SkyComponent {
    /// Prepare this component's shape transform, including its optional
    /// limb-darkening exponent rounded to CASA's stored single precision.
    ///
    /// # Errors
    ///
    /// [`ComponentError::Visibility`] for invalid limb-darkening parameters.
    pub fn transform(&self) -> Result<ShapeTransform, ComponentError> {
        self.shape().transform_with_limb_darkening(
            self.limb_darkening_exponent()
                .unwrap_or(crate::DEFAULT_LIMB_DARKENING_EXPONENT),
        )
    }

    /// The component's visibility at `uvw_m` (rotated to its reference
    /// direction, CASA's sign) and `frequency_hz`, in `basis`'s order
    /// (`SkyCompRep::visibility`): the Stokes flux in Jy sampled by the
    /// spectral model, converted to `basis`, times the shape's visibility.
    ///
    /// # Errors
    ///
    /// The flux unit, spectral model or shape casa-rs does not evaluate.
    pub fn visibility(
        &self,
        uvw_m: [f64; 3],
        frequency_hz: f64,
        basis: Polarisation,
    ) -> Result<[Complex64; 4], ComponentError> {
        let flux = self.flux_in(frequency_hz, basis)?;
        let scale = self
            .transform()?
            .at_baseline(uvw_m)
            .at_frequency(frequency_hz)?;
        Ok(flux.map(|value| value * scale))
    }

    /// The component's flux at `frequency_hz` in `basis`'s order, in Jy: the
    /// part of [`Self::visibility`] that does not depend on the baseline.
    ///
    /// # Errors
    ///
    /// The flux unit or spectral model casa-rs does not evaluate.
    pub fn flux_in(
        &self,
        frequency_hz: f64,
        basis: Polarisation,
    ) -> Result<[Complex64; 4], ComponentError> {
        let iquv = self.flux().stokes_jy_values()?;
        let sampled = self.spectrum().sample_stokes(frequency_hz, iquv)?;
        Ok(stokes_in(basis, sampled))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod review_tests {
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};

    use super::*;
    use crate::{PowerLogPolynomial, SpectralIndex};

    const ARCSEC: f64 = std::f64::consts::PI / 180.0 / 3600.0;

    fn dir() -> MDirection {
        MDirection::from_angles(1.0, -0.4, DirectionRef::J2000)
    }

    #[test]
    fn is_physical_rejects_non_finite_and_extreme_unphysical_stokes() {
        assert!(!Flux::stokes_jy(f64::NAN, 0.0, 0.0, 0.0).is_physical());
        assert!(!Flux::stokes_jy(1.0, f64::NAN, 0.0, 0.0).is_physical());
        assert!(!Flux::stokes_jy(f64::INFINITY, 0.0, 0.0, 0.0).is_physical());
        assert!(!Flux::stokes_jy(f64::NEG_INFINITY, 0.0, 0.0, 0.0).is_physical());
        // Extreme magnitudes where squaring overflows or underflows:
        assert!(!Flux::stokes_jy(1.0e200, 1.0e200, 1.0e200, 0.0).is_physical());
        assert!(Flux::stokes_jy(2.0e200, 1.0e200, 1.0e200, 0.0).is_physical());
        assert!(!Flux::stokes_jy(1.0e-200, 1.0e-200, 1.0e-200, 0.0).is_physical());
        assert!(Flux::stokes_jy(2.0e-200, 1.0e-200, 1.0e-200, 0.0).is_physical());
        assert!(Flux::stokes_jy(0.0, 0.0, 0.0, 0.0).is_physical());
    }

    #[test]
    fn disk_and_gaussian_visibilities_handle_zero_subnormal_and_non_finite_limits() {
        let axes = Ellipse::new(3.0 * ARCSEC, 1.5 * ARCSEC, 0.4).unwrap();
        let disk = ComponentShape::new(
            dir(),
            ShapeKind::Disk {
                axes,
                errors: Default::default(),
            },
        )
        .unwrap();
        // Zero frequency on a non-zero baseline must give the zero-spacing limit 1.0.
        assert_eq!(disk.visibility_scale([100.0, 25.0, 0.0], 0.0).unwrap(), 1.0);
        // Tiny baseline above MIN_POSITIVE whose r underflows to 0.0 must also give 1.0.
        assert_eq!(
            disk.visibility_scale([1.0e-305, 0.0, 0.0], 1.0).unwrap(),
            1.0
        );
        // Small radius matches Maclaurin series 1 - r^2/8 cleanly.
        let r_small = 1.0e-10;
        let u_small =
            r_small * SPEED_OF_LIGHT_M_PER_S / (std::f64::consts::PI * 1.5 * ARCSEC * 1.0e9);
        let circular = ComponentShape::new(
            dir(),
            ShapeKind::Disk {
                axes: Ellipse::new(1.5 * ARCSEC, 1.5 * ARCSEC, 0.0).unwrap(),
                errors: Default::default(),
            },
        )
        .unwrap();
        let small = circular
            .visibility_scale([u_small, 0.0, 0.0], 1.0e9)
            .unwrap();
        assert!((small - (1.0 - r_small * r_small / 8.0)).abs() < 1e-15);
        // Negative frequency or non-finite baseline/frequency returns Visibility error.
        assert!(disk.visibility_scale([100.0, 0.0, 0.0], -1.0e9).is_err());
        assert!(disk.visibility_scale([f64::NAN, 0.0, 0.0], 1.0e9).is_err());
        assert!(
            disk.visibility_scale([100.0, 0.0, 0.0], f64::INFINITY)
                .is_err()
        );

        let gaussian = ComponentShape::new(
            dir(),
            ShapeKind::Gaussian {
                axes,
                errors: Default::default(),
            },
        )
        .unwrap();
        assert_eq!(
            gaussian.visibility_scale([0.0, 0.0, 0.0], 1.0e200).unwrap(),
            1.0
        );
        assert!(
            gaussian
                .visibility_scale([f64::NAN, 0.0, 0.0], 1.0e9)
                .is_err()
        );
        assert!(
            gaussian
                .visibility_scale([100.0, 0.0, 0.0], f64::INFINITY)
                .is_err()
        );
    }

    #[test]
    fn oblique_pa_agrees_across_gaussian_disk_and_limb_darkened_disk() {
        let pa = 30.0_f64.to_radians();
        let (major, minor) = (4.0 * ARCSEC, 1.0 * ARCSEC);
        let axes = Ellipse::new(major, minor, pa).unwrap();
        let (sin_pa, cos_pa) = pa.sin_cos();
        let freq = 230.0e9;
        let baseline = 40.0;
        // Baseline aligned with the sky major axis (PA = 30 deg: u = b sin pa, v = b cos pa)
        // is MORE resolved (lower visibility) than baseline aligned with minor axis.
        let along_major = [baseline * sin_pa, baseline * cos_pa, 0.0];
        let along_minor = [baseline * cos_pa, -baseline * sin_pa, 0.0];

        let gaussian = ComponentShape::new(
            dir(),
            ShapeKind::Gaussian {
                axes,
                errors: Default::default(),
            },
        )
        .unwrap();
        let g_maj = gaussian.visibility_scale(along_major, freq).unwrap();
        let g_min = gaussian.visibility_scale(along_minor, freq).unwrap();
        assert!(g_maj < g_min, "Gaussian PA=30: maj={g_maj} min={g_min}");
        let wavelength = SPEED_OF_LIGHT_M_PER_S / freq;
        let g_maj_expected = (-(std::f64::consts::PI.powi(2) / (4.0 * std::f64::consts::LN_2))
            * (major * baseline / wavelength).powi(2))
        .exp();
        assert!((g_maj - g_maj_expected).abs() < 1e-13);

        let disk = ComponentShape::new(
            dir(),
            ShapeKind::Disk {
                axes,
                errors: Default::default(),
            },
        )
        .unwrap();
        let ldisk = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::new(
                dir(),
                ShapeKind::LimbDarkenedDisk {
                    axes,
                    errors: Default::default(),
                },
            )
            .unwrap(),
            SpectralModel::constant(MFrequency::new(freq, FrequencyRef::LSRK)),
        )
        .with_optional_parameters(vec![0.0]);
        let d_maj = disk.visibility_scale(along_major, freq).unwrap();
        let d_min = disk.visibility_scale(along_minor, freq).unwrap();
        let l_maj = ldisk
            .visibility(along_major, freq, Polarisation::Stokes)
            .unwrap()[0]
            .re;
        let l_min = ldisk
            .visibility(along_minor, freq, Polarisation::Stokes)
            .unwrap()[0]
            .re;
        assert!(d_maj < d_min, "Disk PA=30: maj={d_maj} min={d_min}");
        assert!((d_maj - l_maj).abs() < 1e-13);
        assert!((d_min - l_min).abs() < 1e-13);
    }

    #[test]
    fn sample_stokes_rejects_non_positive_and_non_finite_frequencies() {
        let iquv = [2.0, 0.2, 0.1, 0.05];
        for kind in [
            SpectralKind::SpectralIndex(SpectralIndex::new(-0.7)),
            SpectralKind::PowerLogPolynomial(PowerLogPolynomial::new(vec![-0.5, 0.2, -0.1, 0.05])),
        ] {
            for bad_nu0 in [0.0, -1.0e9, f64::NAN, f64::INFINITY] {
                let model =
                    SpectralModel::new(MFrequency::new(bad_nu0, FrequencyRef::LSRK), kind.clone());
                assert!(model.sample_stokes(1.4e9, iquv).is_err(), "nu0={bad_nu0}");
            }
            let model = SpectralModel::new(MFrequency::new(1.4e9, FrequencyRef::LSRK), kind);
            for bad_nu in [0.0, -1.0e9, f64::NAN, f64::INFINITY] {
                assert!(model.sample_stokes(bad_nu, iquv).is_err(), "nu={bad_nu}");
            }
        }
        // Degree-4 PLP Horner check.
        let plp = SpectralModel::new(
            MFrequency::new(100.0e9, FrequencyRef::LSRK),
            SpectralKind::PowerLogPolynomial(PowerLogPolynomial::new(vec![-0.5, 0.2, -0.1, 0.04])),
        );
        let x = 1.25_f64;
        let ln_x = x.ln();
        let expected_i = 2.0 * x.powf(-0.5 + 0.2 * ln_x - 0.1 * ln_x.powi(2) + 0.04 * ln_x.powi(3));
        let sampled = plp.sample_stokes(125.0e9, iquv).unwrap();
        assert!((sampled[0] - expected_i).abs() < 1e-13);

        // Tabular non-finite query frequency must error.
        let tab = SpectralModel::new(
            MFrequency::new(1.4e9, FrequencyRef::LSRK),
            SpectralKind::Tabular(
                TabularSpectrum::new(
                    FrequencyRef::LSRK,
                    vec![1.0e9, 2.0e9],
                    vec![[1.0; 4], [2.0; 4]],
                )
                .unwrap(),
            ),
        );
        assert!(tab.sample_stokes(f64::NAN, iquv).is_err());
        assert!(tab.sample_stokes(f64::INFINITY, iquv).is_err());
    }
}
