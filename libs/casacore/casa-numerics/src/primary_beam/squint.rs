// SPDX-License-Identifier: LGPL-3.0-or-later
//! PBMath's VLA feed offsets and BeamSquint::getPointingDirection.
use super::{PrimaryBeam, VlaBand};

impl PrimaryBeam {
    /// CASA's VLA pointing displacement in RA/Dec tangent angles, radians.
    /// `reference_hz` selects the VLA band; the channel scales its offset.
    /// `parallactic_rad` includes the feed angle, and `right` chooses RR
    /// rather than LL. The returned shift uses MVDirection's true-angle
    /// convention. Patterns without active squint return zero.
    #[must_use]
    pub fn squint_displacement_rad(
        self,
        reference_hz: f64,
        channel_hz: f64,
        parallactic_rad: f64,
        right: bool,
    ) -> [f64; 2] {
        if !self.squints()
            || !channel_hz.is_finite()
            || channel_hz <= 0.
            || !parallactic_rad.is_finite()
        {
            return [0.; 2];
        }
        let degrees: f64 = match VlaBand::of(reference_hz) {
            Some(VlaBand::L) => -135.,
            Some(VlaBand::C) => 25.,
            Some(VlaBand::X) => 82.,
            Some(VlaBand::U) => -25.,
            Some(VlaBand::K) => -6.,
            Some(VlaBand::Q) => 0.,
            _ => return [0.; 2],
        };
        let angle = f64::from(degrees.to_radians() as f32);
        let magnitude = f64::from(1.21_f32) * std::f64::consts::PI / (180. * 60.);
        let scale = f64::from((-1e9 / channel_hz) as f32) * if right { 1. } else { -1. };
        if !scale.is_finite() {
            return [0.; 2];
        }
        let (sx, sy) = (
            scale * magnitude * angle.cos(),
            scale * magnitude * angle.sin(),
        );
        rotate_squint([sx, sy], parallactic_rad)
    }

    /// Convert a stored beam squint at `reference_hz` into the true-angle
    /// sky displacement for this channel and circular receptor.
    #[must_use]
    pub fn stored_squint_displacement_rad(
        offset_rad: [f64; 2],
        reference_hz: f64,
        channel_hz: f64,
        parallactic_rad: f64,
        right: bool,
    ) -> [f64; 2] {
        if offset_rad == [0.; 2]
            || !offset_rad[0].is_finite()
            || !offset_rad[1].is_finite()
            || !reference_hz.is_finite()
            || reference_hz <= 0.
            || !channel_hz.is_finite()
            || channel_hz <= 0.
            || !parallactic_rad.is_finite()
        {
            return [0.; 2];
        }
        let scale = f64::from((-reference_hz / channel_hz) as f32) * if right { 1. } else { -1. };
        if !scale.is_finite() {
            return [0.; 2];
        }
        rotate_squint(offset_rad.map(|value| value * scale), parallactic_rad)
    }
}

fn rotate_squint([sx, sy]: [f64; 2], parallactic_rad: f64) -> [f64; 2] {
    let (sin, cos) = (-parallactic_rad).sin_cos();
    [-(sx * cos + sy * sin), -sx * sin + sy * cos]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vla_squint_opposes_rr_and_ll_preserves_norm_and_scales_inversely() {
        let rr = PrimaryBeam::VLA.squint_displacement_rad(1.4e9, 1.4e9, 0.7, true);
        let ll = PrimaryBeam::VLA.squint_displacement_rad(1.4e9, 1.4e9, 0.7, false);
        assert_eq!(rr[0], -ll[0]);
        assert_eq!(rr[1], -ll[1]);
        let expected_norm = f64::from(1.21_f32) * std::f64::consts::PI / (180. * 60.)
            * f64::from((1.0e9 / 1.4e9) as f32);
        let norm = rr[0].hypot(rr[1]);
        assert!(
            (norm - expected_norm).abs() < 1.0e-12,
            "{norm} vs {expected_norm}"
        );

        // Rotation by PA preserves exact magnitude; Q band at PA=0 points along +RA for LL.
        let q_rr = PrimaryBeam::VLA.squint_displacement_rad(45.0e9, 45.0e9, 0.0, true);
        let q_ll = PrimaryBeam::VLA.squint_displacement_rad(45.0e9, 45.0e9, 0.0, false);
        assert!(q_rr[0] > 0.0 && q_rr[1] == 0.0);
        assert_eq!(q_ll[0], -q_rr[0]);

        // Unsquinted patterns and unsquinted VLA bands return zero.
        assert_eq!(
            PrimaryBeam::Evla.squint_displacement_rad(1.4e9, 1.4e9, 0.3, true),
            [0.0; 2]
        );
        assert_eq!(
            PrimaryBeam::VLA.squint_displacement_rad(0.3e9, 0.3e9, 0.3, true),
            [0.0; 2]
        );
    }

    #[test]
    fn invalid_squint_inputs_return_zero_without_nan_or_inf() {
        for channel in [0.0, -1.4e9, f64::NAN, f64::INFINITY, 1.0e-35] {
            assert_eq!(
                PrimaryBeam::VLA.squint_displacement_rad(45.0e9, channel, 0.0, true),
                [0.0; 2],
                "Q-band channel={channel}"
            );
            assert_eq!(
                PrimaryBeam::stored_squint_displacement_rad([0.0, 0.0], 1.0e9, channel, 0.0, true),
                [0.0; 2]
            );
            assert_eq!(
                PrimaryBeam::stored_squint_displacement_rad(
                    [1e-4, 2e-4],
                    1.0e9,
                    channel,
                    0.5,
                    true
                ),
                [0.0; 2]
            );
        }
        assert_eq!(
            PrimaryBeam::VLA.squint_displacement_rad(1.4e9, 1.4e9, f64::NAN, true),
            [0.0; 2]
        );
        assert_eq!(
            PrimaryBeam::stored_squint_displacement_rad([1e-4, 0.0], -1.0e9, 1.0e9, 0.0, true),
            [0.0; 2]
        );
        assert_eq!(
            PrimaryBeam::stored_squint_displacement_rad([f64::NAN, 0.0], 1.0e9, 1.0e9, 0.0, true),
            [0.0; 2]
        );
    }
}
