// SPDX-License-Identifier: LGPL-3.0-or-later
//! Point component and flux record for CASA's manual `setjy` standard.

use casa_components::{
    ComponentShape, Flux, SkyComponent, SpectralIndex, SpectralKind, SpectralModel, TabularSpectrum,
};
use casa_core::measures::direction::MDirection;
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_ms::MsResult;

use super::invalid;

pub mod image;
pub mod solar2010;
pub mod solar2012;
pub mod standards;

/// A manual point-source Stokes flux model with optional spectral and polarization dependence.
pub struct ManualFlux {
    flux_jy: [f64; 4],
    reference: MFrequency,
    spectral_index: Vec<f64>,
    fraction: Vec<f64>,
    angle: Vec<f64>,
    rotation_measure: f64,
    tabulate: bool,
}

impl ManualFlux {
    /// Constructs a user-specified Stokes and spectral model. Flux density is in janskys and the
    /// reference frequency carries its own measure frame.
    pub fn new(
        flux_jy: [f64; 4],
        reference: MFrequency,
        spectral_index: Vec<f64>,
        mut fraction: Vec<f64>,
        mut angle: Vec<f64>,
        rotation_measure: f64,
    ) -> MsResult<Self> {
        let [i, q, u, _] = flux_jy;
        if !flux_jy
            .iter()
            .chain(&spectral_index)
            .chain(&fraction)
            .chain(&angle)
            .all(|v| v.is_finite())
            || !reference.hz().is_finite()
            || reference.hz() <= 0.
            || !rotation_measure.is_finite()
            || i < 0.
        {
            return Err(invalid("invalid manual flux or spectral coefficients"));
        }
        let tabulate = spectral_index.len() > 1 || fraction.len() > 1 || angle.len() > 1;
        // Explicit Q and U define the reference linear fraction and angle.
        // The higher coefficients are retained when both lists are present.
        if q != 0. || u != 0. {
            if fraction.is_empty() || angle.is_empty() {
                fraction.resize(1, 0.);
                angle.resize(1, 0.);
            }
            // Zero I with explicit Q/U yields CASA's undefined linear fraction.
            fraction[0] = q.hypot(u) / i;
            angle[0] = 0.5 * u.atan2(q);
        }
        Ok(Self {
            flux_jy,
            reference,
            spectral_index,
            fraction,
            angle,
            rotation_measure,
            tabulate,
        })
    }

    /// Form the point model and the flux at the first reported frequency in
    /// the spectral window. The caller chooses the channel list or median.
    pub fn component(
        &self,
        direction: MDirection,
        frequencies: &[MFrequency],
        frame: &MeasFrame,
    ) -> MsResult<(SkyComponent, [f64; 4])> {
        let first = frequencies
            .first()
            .ok_or_else(|| invalid("empty setjy spectral window"))?;
        if self.tabulate {
            let stokes_flux = frequencies
                .iter()
                .map(|frequency| self.at_frequency(frequency, frame))
                .collect::<MsResult<Vec<_>>>()?;
            return sampled_point(direction, frequencies, stokes_flux);
        }
        let first_flux = self.at_frequency(first, frame)?;
        let alpha = self.spectral_index.first().copied().unwrap_or_default();
        let kind = SpectralKind::SpectralIndex(SpectralIndex::new(alpha).with_stokes_indices([
            alpha,
            0.,
            self.rotation_measure,
            0.,
        ]));
        let defined_polarization = self.flux_jy[1..].iter().any(|&flux| flux != 0.)
            || (!self.fraction.is_empty() && !self.angle.is_empty());
        let (flux, model) = if defined_polarization {
            (first_flux, SpectralModel::new(first.clone(), kind))
        } else {
            (
                self.flux_jy,
                SpectralModel::new(self.reference.clone(), kind),
            )
        };
        let [i, q, u, v] = flux;
        Ok((
            SkyComponent::new(
                Flux::stokes_jy(i, q, u, v),
                ComponentShape::point(direction),
                model,
            ),
            first_flux,
        ))
    }

    /// Returns the reference Stokes I flux density in janskys.
    pub fn intensity_jy(&self) -> f64 {
        self.flux_jy[0]
    }

    /// Reports whether the result should expose a spectral index to the caller.
    pub fn reports_spectral_index(&self) -> bool {
        self.spectral_index
            .first()
            .is_some_and(|&index| index != 0.0)
    }

    /// Reports whether the spectral index varies intensity with frequency.
    pub fn has_spectral_dependence(&self) -> bool {
        self.spectral_index.iter().any(|&index| index != 0.0)
    }

    /// Evaluates Stokes I in janskys at a measured frequency, converting frames using the supplied
    /// observing context.
    pub fn intensity_at(&self, frequency: &MFrequency, frame: &MeasFrame) -> MsResult<f64> {
        let i = self.intensity_jy();
        let scale = self.intensity_scale(frequency, frame)?;
        if i == 0. {
            return Ok(0.);
        }
        let intensity = i * scale;
        if !intensity.is_finite() {
            return Err(invalid("manual setjy flux overflowed finite precision"));
        }
        Ok(intensity)
    }

    fn intensity_scale(&self, frequency: &MFrequency, frame: &MeasFrame) -> MsResult<f64> {
        let f = frequency.hz();
        let f0 = self.reference.hz();
        if !f.is_finite() || f <= 0. {
            return Err(invalid("manual setjy needs positive finite frequencies"));
        }
        if self.spectral_index.len() > 1 {
            let logarithm = (f / f0).log10();
            Ok(10_f64.powf(logarithm * polynomial(&self.spectral_index, logarithm)))
        } else {
            let alpha = self.spectral_index.first().copied().unwrap_or_default();
            let converted = frequency
                .convert_to(self.reference.refer(), frame)
                .map_err(invalid)?;
            let converted_hz = converted.hz();
            if !converted_hz.is_finite() || converted_hz <= 0. {
                return Err(invalid("manual setjy needs positive finite frequencies"));
            }
            Ok((converted_hz / f0).powf(alpha))
        }
    }

    fn at_frequency(&self, frequency: &MFrequency, frame: &MeasFrame) -> MsResult<[f64; 4]> {
        const C_METRES_PER_SECOND: f64 = 299_792_458.;
        let [i, q, u, v] = self.flux_jy;
        let f = frequency.hz();
        let f0 = self.reference.hz();
        let scale = self.intensity_scale(frequency, frame)?;
        let i_at_f = if i == 0. { 0. } else { i * scale };
        if !i_at_f.is_finite() {
            return Err(invalid("manual setjy flux overflowed finite precision"));
        }
        let linear_model = !self.fraction.is_empty() && !self.angle.is_empty();
        let (q_at_f, u_at_f) = if !linear_model {
            (q, u)
        } else {
            let offset = (f - f0) / f0;
            let linear = i_at_f * polynomial(&self.fraction, offset);
            let faraday = if self.rotation_measure == 0. {
                0.
            } else {
                let lambda2 =
                    (C_METRES_PER_SECOND / f).powi(2) - (C_METRES_PER_SECOND / f0).powi(2);
                self.rotation_measure * lambda2
            };
            let phi = 2. * (polynomial(&self.angle, offset) + faraday);
            if !phi.is_finite() {
                return Err(invalid(
                    "manual setjy polarization angle overflowed finite precision",
                ));
            }
            // Preserve CASA's NaN Q/U when zero Stokes I accompanies explicit Q/U.
            let intentional_zero_i_nan = i == 0. && (q != 0. || u != 0.);
            if !linear.is_finite() && !intentional_zero_i_nan {
                return Err(invalid(
                    "manual setjy polarized flux overflowed finite precision",
                ));
            }
            let (sin, cos) = phi.sin_cos();
            (linear * cos, linear * sin)
        };
        let v_at_f = if i != 0. {
            let scaled = v * scale;
            if !scaled.is_finite() {
                return Err(invalid("manual setjy Stokes V overflowed finite precision"));
            }
            scaled
        } else if linear_model {
            0.
        } else {
            v
        };
        Ok([i_at_f, q_at_f, u_at_f, v_at_f])
    }
}

/// Builds a point component at the supplied sky direction with flux density sampled at the
/// specified frequencies.
pub fn sampled_point(
    direction: MDirection,
    frequencies: &[MFrequency],
    stokes: Vec<[f64; 4]>,
) -> MsResult<(SkyComponent, [f64; 4])> {
    sampled_shape(ComponentShape::point(direction), frequencies, stokes)
}

pub(crate) fn sampled_shape(
    shape: ComponentShape,
    frequencies: &[MFrequency],
    stokes: Vec<[f64; 4]>,
) -> MsResult<(SkyComponent, [f64; 4])> {
    let first = frequencies
        .first()
        .ok_or_else(|| invalid("empty setjy spectral window"))?;
    if stokes.len() != frequencies.len() {
        return Err(invalid(format!(
            "setjy frequency count ({}) does not match flux count ({})",
            frequencies.len(),
            stokes.len()
        )));
    }
    if frequencies
        .iter()
        .any(|frequency| !frequency.hz().is_finite() || frequency.hz() <= 0.)
    {
        return Err(invalid("setjy requires positive finite frequencies"));
    }
    let first_flux = stokes[0];
    let model = if frequencies.len() == 1 {
        // CASA changes only the reference value of a ConstantSpectrum.
        SpectralModel::new(
            MFrequency::new(first.hz(), FrequencyRef::LSRK),
            SpectralKind::Constant,
        )
    } else {
        let spectrum = TabularSpectrum::new(
            first.refer(),
            frequencies.iter().map(MFrequency::hz).collect(),
            stokes,
        )
        .map_err(invalid)?;
        SpectralModel::new(first.clone(), SpectralKind::Tabular(spectrum))
    };
    let [i, q, u, v] = first_flux;
    let component = SkyComponent::new(Flux::stokes_jy(i, q, u, v), shape, model);
    Ok((component, first_flux))
}

fn polynomial(coefficients: &[f64], x: f64) -> f64 {
    coefficients
        .iter()
        .rev()
        .fold(0., |value, &coefficient| value * x + coefficient)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::DirectionRef;

    fn j2000_origin() -> MDirection {
        MDirection::from_angles(0., 0., DirectionRef::J2000)
    }

    #[test]
    fn manual_flux_rejects_invalid_inputs_and_frequencies() {
        let ref_freq = MFrequency::new(1.4e9, FrequencyRef::LSRK);
        assert!(
            ManualFlux::new(
                [-1., 0., 0., 0.],
                ref_freq.clone(),
                vec![],
                vec![],
                vec![],
                0.
            )
            .is_err()
        );
        assert!(
            ManualFlux::new(
                [1., 0., 0., 0.],
                MFrequency::new(0., FrequencyRef::LSRK),
                vec![],
                vec![],
                vec![],
                0.
            )
            .is_err()
        );
        assert!(
            ManualFlux::new(
                [1., 0., 0., 0.],
                ref_freq.clone(),
                vec![f64::NAN],
                vec![],
                vec![],
                0.
            )
            .is_err()
        );
        assert!(
            ManualFlux::new(
                [1., 0., 0., 0.],
                ref_freq.clone(),
                vec![],
                vec![],
                vec![],
                f64::INFINITY
            )
            .is_err()
        );

        let flux = ManualFlux::new(
            [2., 0.1, 0.2, 0.05],
            ref_freq,
            vec![-0.7, 0.1],
            vec![0.1, 0.02],
            vec![0.3, 0.04],
            15.,
        )
        .unwrap();
        let frame = MeasFrame::new();
        for bad in [0., -1e9, f64::NAN, f64::INFINITY] {
            let freq = MFrequency::new(bad, FrequencyRef::LSRK);
            assert!(
                flux.intensity_at(&freq, &frame).is_err(),
                "intensity_at({bad})"
            );
            assert!(
                flux.component(j2000_origin(), &[freq], &frame).is_err(),
                "component({bad})"
            );
        }
    }

    #[test]
    fn manual_flux_handles_extreme_scale_tiny_v_and_zero_rm_without_nan() {
        let frame = MeasFrame::new();
        // Tiny Stokes I and V must scale cleanly without intermediate v * i_at_f underflow.
        let tiny = ManualFlux::new(
            [1e-300, 0., 0., 1e-300],
            MFrequency::new(1e9, FrequencyRef::LSRK),
            vec![0.],
            vec![],
            vec![],
            0.,
        )
        .unwrap();
        let (_, stokes) = tiny
            .component(
                j2000_origin(),
                &[MFrequency::new(2e9, FrequencyRef::LSRK)],
                &frame,
            )
            .unwrap();
        assert_eq!(stokes, [1e-300, 0., 0., 1e-300]);

        // Zero rotation measure must not multiply 0.0 by overflowing (c / f)^2 at ultra-low frequency.
        let zero_rm = ManualFlux::new(
            [10., 0., 0., 0.],
            MFrequency::new(1e9, FrequencyRef::LSRK),
            vec![0.],
            vec![0.1],
            vec![0.25],
            0.,
        )
        .unwrap();
        let (_, stokes) = zero_rm
            .component(
                j2000_origin(),
                &[MFrequency::new(1e-200, FrequencyRef::LSRK)],
                &frame,
            )
            .unwrap();
        assert!(stokes.iter().all(|v| v.is_finite()));
        assert!((stokes[1] - 0.5_f64.cos()).abs() < 1e-12);
        assert!((stokes[2] - 0.5_f64.sin()).abs() < 1e-12);

        // Extreme spectral overflow returns an error instead of silent +Inf.
        let huge = ManualFlux::new(
            [10., 0., 0., 0.],
            MFrequency::new(1e9, FrequencyRef::LSRK),
            vec![500.],
            vec![],
            vec![],
            0.,
        )
        .unwrap();
        assert!(
            huge.intensity_at(&MFrequency::new(1e11, FrequencyRef::LSRK), &frame)
                .is_err()
        );
    }

    #[test]
    fn manual_flux_preserves_casa_zero_i_and_partial_polarization_parity() {
        let frame = MeasFrame::new();
        let ref_freq = MFrequency::new(1.4e9, FrequencyRef::LSRK);
        // Zero Stokes I with explicit Q/U produces CASA's [0, NaN, NaN, 0].
        let zero_qu = ManualFlux::new(
            [0., 0.1, 0.2, 0.],
            ref_freq.clone(),
            vec![-0.7, 0.1],
            vec![],
            vec![],
            0.,
        )
        .unwrap();
        let (_, stokes) = zero_qu
            .component(j2000_origin(), std::slice::from_ref(&ref_freq), &frame)
            .unwrap();
        assert_eq!(stokes[0], 0.);
        assert!(stokes[1].is_nan() && stokes[2].is_nan());
        assert_eq!(stokes[3], 0.);

        // Explicit Q/U with only polindex (empty polangle) drops higher polindex terms (CASA 6.7.7-19 parity).
        let partial = ManualFlux::new(
            [10., 1., 0., 0.],
            ref_freq.clone(),
            vec![0.],
            vec![0.05, 0.2],
            vec![],
            0.,
        )
        .unwrap();
        let freqs = [ref_freq, MFrequency::new(1.6e9, FrequencyRef::LSRK)];
        let (comp, _) = partial.component(j2000_origin(), &freqs, &frame).unwrap();
        let SpectralKind::Tabular(tab) = comp.spectrum().kind() else {
            panic!("expected tabular spectrum");
        };
        assert!((tab.stokes_flux()[1][1] - 1.0).abs() < 1e-12);
        assert!(tab.stokes_flux()[1][2].abs() < 1e-12);
    }

    #[test]
    fn sampled_point_rejects_empty_mismatched_and_nonpositive_inputs() {
        let dir = j2000_origin();
        let f1 = MFrequency::new(1.4e9, FrequencyRef::LSRK);
        assert!(sampled_point(dir.clone(), &[], vec![]).is_err());
        assert!(sampled_point(dir.clone(), std::slice::from_ref(&f1), vec![]).is_err());
        assert!(
            sampled_point(
                dir.clone(),
                std::slice::from_ref(&f1),
                vec![[1., 0., 0., 0.], [2., 0., 0., 0.]]
            )
            .is_err()
        );
        assert!(
            sampled_point(
                dir.clone(),
                &[MFrequency::new(0., FrequencyRef::LSRK)],
                vec![[1., 0., 0., 0.]]
            )
            .is_err()
        );
        assert!(
            sampled_point(
                dir,
                &[MFrequency::new(f64::NAN, FrequencyRef::LSRK)],
                vec![[1., 0., 0., 0.]]
            )
            .is_err()
        );
    }
}
