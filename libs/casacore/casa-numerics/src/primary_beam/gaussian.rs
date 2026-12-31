// SPDX-License-Identifier: LGPL-3.0-or-later
//! PBMath1DGauss::fillPBArray, preserving CASA's Float voltage samples.

#[derive(Clone)]
pub(super) struct GaussianVoltageTable {
    maximum_radius: f64,
    values: Box<[f32]>,
}

impl GaussianVoltageTable {
    pub(super) fn new(half_width: f64, maximum_radius: f64, is_voltage: bool) -> Self {
        if !half_width.is_finite()
            || half_width <= 0.
            || !maximum_radius.is_finite()
            || maximum_radius <= 0.
        {
            return Self {
                maximum_radius,
                values: vec![0.; 10000].into_boxed_slice(),
            };
        }
        let factor = (1. / std::f64::consts::LN_2).sqrt() * half_width;
        let factor_squared = factor * factor;
        let inverse_increment = 9999. / maximum_radius;
        let inverse_increment_squared = inverse_increment * inverse_increment;
        let use_direct = factor_squared.is_finite()
            && factor_squared > 0.
            && inverse_increment_squared.is_finite()
            && inverse_increment_squared > 0.;
        let values = (0..10000)
            .map(|index| {
                let index = f64::from(index);
                let exponent = if use_direct {
                    -(index * index / inverse_increment_squared / factor_squared)
                } else {
                    let ratio = (index / 9999.) * (maximum_radius / factor);
                    -(ratio * ratio)
                };
                let value = exponent.exp();
                (if is_voltage { value } else { value.sqrt() }) as f32
            })
            .collect();
        Self {
            maximum_radius,
            values,
        }
    }

    pub(super) fn maximum_radius(&self) -> f64 {
        self.maximum_radius
    }

    pub(super) fn evaluate(&self, radius: f64) -> f32 {
        if !self.maximum_radius.is_finite()
            || self.maximum_radius <= 0.
            || !radius.is_finite()
            || !(0. ..=self.maximum_radius).contains(&radius)
        {
            return 0.;
        }
        let scaled = radius * 9999.;
        let position = if scaled.is_finite() {
            scaled / self.maximum_radius
        } else {
            radius / self.maximum_radius * 9999.
        };
        let index = position.floor().clamp(0., 9999.) as usize;
        self.values[index]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gaussian_hwhm_matches_half_power_or_half_voltage() {
        let power_beam = GaussianVoltageTable::new(50.0, 100.0, false);
        assert_eq!(power_beam.evaluate(0.0), 1.0);
        let v_half = power_beam.evaluate(50.0);
        assert!(
            (v_half * v_half - 0.5).abs() < 1.0e-3,
            "power at HWHM: {}",
            v_half * v_half
        );

        let voltage_beam = GaussianVoltageTable::new(50.0, 100.0, true);
        let v_half_vp = voltage_beam.evaluate(50.0);
        assert!(
            (v_half_vp - 0.5).abs() < 1.0e-3,
            "voltage at HWHM: {v_half_vp}"
        );
    }

    #[test]
    fn gaussian_handles_invalid_and_extreme_well_scaled_parameters() {
        for (hw, max_r) in [
            (0.0, 100.0),
            (-10.0, 100.0),
            (f64::NAN, 100.0),
            (f64::INFINITY, 100.0),
            (10.0, 0.0),
            (10.0, -5.0),
            (10.0, f64::NAN),
            (10.0, f64::INFINITY),
        ] {
            let table = GaussianVoltageTable::new(hw, max_r, false);
            for r in [0.0, 1.0, 50.0, f64::NAN] {
                assert_eq!(table.evaluate(r), 0.0, "({hw}, {max_r}) at {r}");
            }
        }

        // Well-scaled extreme parameters where factor^2 / inv_inc^2 overflow/underflow.
        for scale in [1.0e-160, 1.0e160] {
            let table = GaussianVoltageTable::new(scale, 2.0 * scale, false);
            assert_eq!(table.evaluate(0.0), 1.0);
            let p = table.evaluate(scale).powi(2);
            assert!((p - 0.5).abs() < 1.0e-3, "scale={scale:e}, power={p}");
        }
    }
}
