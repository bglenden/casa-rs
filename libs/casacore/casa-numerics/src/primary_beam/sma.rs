// SPDX-License-Identifier: LGPL-3.0-or-later
//! PBMath's SMA beam: Float sphfn(3, 6, r), then PBMath1DNumeric sinc sampling.

use super::BeamPattern;

pub(super) const MAXIMUM_RADIUS: f64 = (52.3 / 2. * 3. / 1.1117) / 60. * 224.;

pub(super) fn pattern() -> BeamPattern {
    let samples: [f32; 31] = std::array::from_fn(|k| spheroid((k as f32 / 10.) / 3.));
    BeamPattern::numeric(MAXIMUM_RADIUS, &samples, false).expect("finite CASA SMA profile")
}

/// MathFunc2.cc's width-six, alpha-one fit, including its Float rounding
/// and convolution taper. The gridding correction uses the untapered fit.
fn spheroid(radius: f32) -> f32 {
    if radius >= 1. {
        return 0.;
    }
    let (p, q, end): ([f32; 5], [f32; 2], f32) = if radius <= 0.75 {
        (
            [0.08203343, -0.3644705, 0.627866, -0.5335581, 0.2312756],
            [0.8212018, 0.2078043],
            0.5625,
        )
    } else {
        (
            [0.004028559, -0.03697768, 0.1021332, -0.1201436, 0.06412774],
            [0.9599102, 0.2918724],
            1.,
        )
    };
    let squared = radius * radius;
    let x = squared - end;
    let numerator = p[0] + x * (p[1] + x * (p[2] + x * (p[3] + x * p[4])));
    let denominator = 1. + x * (q[0] + x * q[1]);
    (1. - squared) * (numerator / denominator)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sma_pattern_matches_hwhm_and_direct_cosine_series_bit_for_bit() {
        let beam = pattern();
        let at_224 = beam.at_frequency(224.0e9);
        assert_eq!(at_224.power(0.0), 1.0);
        // 52.3" FWHM at 224 GHz => HWHM = 26.15" = (26.15 / 60) * 224 arcmin*GHz.
        let hwhm = (52.3 / 2.0 / 60.0) * 224.0;
        let half = at_224.power(hwhm);
        assert!((half - 0.5).abs() < 2.0e-3, "power at HWHM: {half}");
        assert_eq!(at_224.power(MAXIMUM_RADIUS + 1.0), 0.0);

        // Verify bit-for-bit equality against the original standalone length-60 transform.
        let samples: [f32; 31] = std::array::from_fn(|k| spheroid((k as f32 / 10.) / 3.));
        let coeffs: [f64; 31] = std::array::from_fn(|k| {
            let end = if k % 2 == 0 {
                samples[30]
            } else {
                -samples[30]
            };
            let interior: f64 = (1..30)
                .map(|i| {
                    f64::from(samples[i]) * (std::f64::consts::TAU * (k * i) as f64 / 60.).cos()
                })
                .sum();
            f64::from((f64::from(samples[0] + end) + 2. * interior) as f32)
        });
        let eval = |idx: usize| {
            (coeffs[0]
                + 2. * (1..31)
                    .map(|k| coeffs[k] * (std::f64::consts::PI * (k * idx) as f64 / 10000.).cos())
                    .sum::<f64>()) as f32
        };
        let centre = eval(0);
        for idx in [0, 1, 137, 2500, 5000, 9999] {
            let radius = f64::from(idx as u32) * MAXIMUM_RADIUS / 9999.0;
            let expected = (eval(idx) / centre).max(0.0).sqrt();
            assert_eq!(
                at_224.voltage(radius).to_bits(),
                expected.to_bits(),
                "idx {idx}"
            );
        }
    }
}
