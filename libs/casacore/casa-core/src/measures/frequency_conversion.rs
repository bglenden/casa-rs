// SPDX-License-Identifier: LGPL-3.0-or-later
//! An [`MFrequency`] conversion prepared once for many frequencies.

use std::borrow::Cow;

use super::MeasFrame;
use super::direction::DirectionRef;
use super::error::MeasureError;
use super::frequency::{FrequencyRef, MFrequency, find_freq_path};

/// The most hops a route between two frequency frames takes.
const MOST_HOPS: usize = FrequencyRef::ALL.len() - 1;

/// A conversion of frequencies from one frame to another, prepared once:
/// the factor of each hop of the route between the frames, evaluated in
/// that hop's frame, so converting a frequency costs one multiplication a
/// hop. A hop's factor is the hop applied to 1 Hz, which every hop's
/// Doppler shift scales linearly.
///
/// The route is the one [`MFrequency::convert_to`] takes. A conversion
/// between two frames can carry a different context for each (a source
/// direction and epoch, and the output's own velocity or position): each
/// hop is evaluated in the source frame, except `LSRK → REST`,
/// `BARY → LSRK`, `BARY → LSRD`, `LSRD → GALACTO`, `BARY → LGROUP`,
/// `BARY → CMB`, `BARY → GEO` and `GEO → TOPO`, which are evaluated in the
/// target frame.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PreparedFrequencyConversion {
    factors: [f64; MOST_HOPS],
    hops: usize,
}

impl PreparedFrequencyConversion {
    /// The conversion from `source` to `target`, the hops evaluated in
    /// `source_frame` or `target_frame` as the type states. Equal frames
    /// convert unchanged and need neither.
    ///
    /// # Errors
    ///
    /// [`MeasureError::MissingFrameData`] when a frame the route needs is
    /// absent; the hop's own error when a frame lacks what it needs.
    pub fn new(
        source: FrequencyRef,
        target: FrequencyRef,
        source_frame: Option<&MeasFrame>,
        target_frame: Option<&MeasFrame>,
    ) -> Result<Self, MeasureError> {
        if source == target {
            return Ok(Self {
                factors: [1.; MOST_HOPS],
                hops: 0,
            });
        }
        let source_frame = source_frame.ok_or(MeasureError::MissingFrameData {
            what: "source frame of a cross-frame frequency conversion",
        })?;
        let target_frame = target_frame.ok_or(MeasureError::MissingFrameData {
            what: "target frame of a cross-frame frequency conversion",
        })?;
        Self::with_hops(source, &find_freq_path(source, target)?, |from, to| {
            let frame = if uses_target_frame(from, to) {
                target_frame
            } else {
                source_frame
            };
            MFrequency::new(1., from)
                .convert_to(to, frame)
                .map(|measure| measure.hz())
        })
    }

    /// Prepare a conversion between explicit casacore measure references.
    ///
    /// Each hop uses the epoch, position, direction, and radial velocity of
    /// the preferred reference in casacore's `MCFrequency` rules, falling back
    /// to the other reference when a component is absent. Distinct reference
    /// frames go through the default LSRK reference even if the shorter
    /// direct route would produce the same result for one frame.
    ///
    /// # Errors
    ///
    /// Returns a Measure error if either reference lacks the context the route
    /// requires, or if a hop cannot convert the selected frequencies.
    pub fn from_measure_references(
        source: FrequencyRef,
        target: FrequencyRef,
        input: &MeasFrame,
        output: &MeasFrame,
    ) -> Result<Self, MeasureError> {
        use FrequencyRef::*;
        let mut route = find_freq_path(source, LSRK)?;
        route.extend(find_freq_path(LSRK, target)?);
        Self::with_hops(source, &route, |from, to| {
            let frame = if std::ptr::eq(input, output) {
                Cow::Borrowed(input)
            } else {
                match (from, to) {
                    (GEO, BARY) | (TOPO, GEO) => {
                        let base = merge_fallback(input, output);
                        if output.direction().is_some() {
                            let refer = if from == TOPO {
                                DirectionRef::APP
                            } else {
                                DirectionRef::J2000
                            };
                            let direction_frame = merge_fallback(output, input);
                            let direction = direction_frame.direction_in(
                                refer,
                                "output direction of a cross-frame frequency conversion",
                            )?;
                            Cow::Owned(base.into_owned().with_direction(direction))
                        } else {
                            base
                        }
                    }
                    (LSRD | LSRK | LGROUP | CMB, BARY)
                    | (GALACTO, LSRD)
                    | (BARY, GEO)
                    | (GEO, TOPO) => merge_fallback(output, input),
                    _ => merge_fallback(input, output),
                }
            };
            MFrequency::new(1., from)
                .convert_to(to, frame.as_ref())
                .map(|measure| measure.hz())
        })
    }

    fn with_hops(
        source: FrequencyRef,
        path: &[FrequencyRef],
        hop: impl Fn(FrequencyRef, FrequencyRef) -> Result<f64, MeasureError>,
    ) -> Result<Self, MeasureError> {
        let mut factors = [1.; MOST_HOPS];
        let mut current = source;
        for (index, next) in path.iter().copied().enumerate() {
            factors[index] = hop(current, next)?;
            current = next;
        }
        Ok(Self {
            factors,
            hops: path.len(),
        })
    }

    /// `frequency_hz` converted.
    #[must_use]
    pub fn convert_hz(&self, frequency_hz: f64) -> f64 {
        self.factors[..self.hops]
            .iter()
            .fold(frequency_hz, |converted, factor| converted * factor)
    }
}

/// Prefer components from `primary` and fall back to `fallback` when absent,
/// matching casacore `MCFrequency::Ref::frame*(preferred, fallback)`.
fn merge_fallback<'a>(primary: &'a MeasFrame, fallback: &MeasFrame) -> Cow<'a, MeasFrame> {
    let missing_epoch = primary.epoch().is_none() && fallback.epoch().is_some();
    let missing_position = primary.position().is_none() && fallback.position().is_some();
    let missing_direction = primary.direction().is_none() && fallback.direction().is_some();
    let missing_rv = primary.radial_velocity().is_none() && fallback.radial_velocity().is_some();
    let missing_dut1 = primary.dut1_seconds().is_none() && fallback.dut1_seconds().is_some();
    let missing_measures = primary.measures().is_none() && fallback.measures().is_some();
    if !(missing_epoch
        || missing_position
        || missing_direction
        || missing_rv
        || missing_dut1
        || missing_measures)
    {
        return Cow::Borrowed(primary);
    }
    let merged = if missing_measures || (missing_direction && primary.measures().is_none()) {
        let mut base = fallback.clone().with_iau_model(primary.iau_model());
        if let Some(epoch) = primary.epoch() {
            base = base.with_epoch(epoch.clone());
        }
        if let Some(position) = primary.position() {
            base = base.with_position(position.clone());
            base.setjy_default_observer = primary.setjy_default_observer;
        }
        if !missing_direction && let Some(direction) = primary.direction() {
            base = base.with_direction(direction.clone());
        }
        if let Some(rv) = primary.radial_velocity() {
            base = base.with_radial_velocity(rv.clone());
        }
        if let Some(dut1) = primary.dut1_seconds() {
            base = base.with_dut1(dut1);
        }
        base
    } else {
        let mut base = primary.clone();
        if missing_epoch && let Some(epoch) = fallback.epoch() {
            base = base.with_epoch(epoch.clone());
        }
        if missing_position && let Some(position) = fallback.position() {
            base = base.with_position(position.clone());
            base.setjy_default_observer = fallback.setjy_default_observer;
        }
        if missing_direction && let Some(direction) = fallback.direction() {
            base = base.with_direction(direction.clone());
        }
        if missing_rv && let Some(rv) = fallback.radial_velocity() {
            base = base.with_radial_velocity(rv.clone());
        }
        if missing_dut1 && let Some(dut1) = fallback.dut1_seconds() {
            base = base.with_dut1(dut1);
        }
        base
    };
    Cow::Owned(merged)
}

/// Whether the hop from `from` to `to` is evaluated in the target frame.
const fn uses_target_frame(from: FrequencyRef, to: FrequencyRef) -> bool {
    matches!(
        (from, to),
        (FrequencyRef::LSRK, FrequencyRef::REST)
            | (FrequencyRef::BARY, FrequencyRef::LSRK)
            | (FrequencyRef::BARY, FrequencyRef::LSRD)
            | (FrequencyRef::LSRD, FrequencyRef::GALACTO)
            | (FrequencyRef::BARY, FrequencyRef::LGROUP)
            | (FrequencyRef::BARY, FrequencyRef::CMB)
            | (FrequencyRef::BARY, FrequencyRef::GEO)
            | (FrequencyRef::GEO, FrequencyRef::TOPO)
    )
}

#[cfg(test)]
mod tests {
    use super::PreparedFrequencyConversion;
    use crate::measures::MeasFrame;
    use crate::measures::error::MeasureError;
    use crate::measures::frequency::FrequencyRef;

    /// Equal frames need no frame; different ones need both.
    #[test]
    fn a_cross_frame_conversion_needs_both_frames() {
        let same =
            PreparedFrequencyConversion::new(FrequencyRef::LSRK, FrequencyRef::LSRK, None, None)
                .expect("equal frames");
        assert_eq!(same.convert_hz(6.667_582_296e9), 6.667_582_296e9);
        for (source, target) in [
            (None, Some(MeasFrame::new())),
            (Some(MeasFrame::new()), None),
        ] {
            let missing = PreparedFrequencyConversion::new(
                FrequencyRef::TOPO,
                FrequencyRef::LSRK,
                source.as_ref(),
                target.as_ref(),
            );
            assert!(matches!(
                missing,
                Err(MeasureError::MissingFrameData { .. })
            ));
        }
    }

    #[test]
    fn from_measure_references_falls_back_across_sparse_frames_and_matches_scalar() {
        use crate::measures::direction::{DirectionRef, MDirection};
        use crate::measures::epoch::{EpochRef, MEpoch};
        use crate::measures::frequency::MFrequency;
        use crate::measures::position::MPosition;
        use crate::measures::provider::test_measures;

        let dir = MDirection::from_angles(1.5, 0.35, DirectionRef::J2000);
        let pos = MPosition::new_itrf(-1_601_185.365, -5_041_977.547, 3_554_875.870);
        let epoch = MEpoch::from_mjd(59_000.25, EpochRef::UTC);
        let full = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch.clone())
            .with_position(pos.clone())
            .with_direction(dir.clone());

        // Same-frame pointer fast path matches scalar MFrequency::convert_to.
        let same = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            &full,
            &full,
        )
        .unwrap();
        let scalar = MFrequency::new(1.42e9, FrequencyRef::TOPO)
            .convert_to(FrequencyRef::LSRK, &full)
            .unwrap();
        assert!((same.convert_hz(1.42e9) - scalar.hz()).abs() < 1e-6);

        // Direction only on input, epoch+position only on output: casacore
        // fallback must resolve both halves instead of failing with MissingFrameData.
        let input_only_dir = MeasFrame::new()
            .with_measures(test_measures())
            .with_direction(dir);
        let output_only_site = MeasFrame::new().with_epoch(epoch).with_position(pos);
        let sparse = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            &input_only_dir,
            &output_only_site,
        )
        .unwrap();
        assert!((sparse.convert_hz(1.42e9) - scalar.hz()).abs() < 1e-6);

        // Undefined cross-frame conversion is rejected.
        assert!(matches!(
            PreparedFrequencyConversion::from_measure_references(
                FrequencyRef::Undefined,
                FrequencyRef::LSRK,
                &full,
                &full,
            ),
            Err(MeasureError::NotYetImplemented { .. })
        ));
    }

    #[test]
    fn from_measure_references_preserves_output_ephemeris_parallax() {
        use crate::measures::direction::{DirectionRef, MDirection};
        use crate::measures::epoch::{EpochRef, MEpoch};
        use crate::measures::position::MPosition;
        use crate::measures::provider::test_measures;

        let pos = MPosition::new_itrf(-1_601_185.365, -5_041_977.547, 3_554_875.870);
        let epoch_in = MEpoch::from_mjd(59_000.25, EpochRef::UTC);
        let epoch_out = MEpoch::from_mjd(59_000.30, EpochRef::UTC);
        // Moon-like range where TOPO parallax shifts APP direction by ~1 degree,
        // creating an observable diurnal Doppler difference on TOPO -> GEO.
        let dir_topo = MDirection::from_angles(1.2, 0.2, DirectionRef::TOPO);
        let input = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch_in)
            .with_position(pos.clone())
            .with_direction(dir_topo.clone());
        let output_infinity = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch_out.clone())
            .with_position(pos.clone())
            .with_direction(dir_topo.clone());
        let output_near = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch_out)
            .with_position(pos)
            .with_ephemeris_direction(dir_topo, 384_400_000.0);

        let f_inf = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            &input,
            &output_infinity,
        )
        .unwrap()
        .convert_hz(100.0e9);
        let f_near = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            &input,
            &output_near,
        )
        .unwrap()
        .convert_hz(100.0e9);
        assert!(
            (f_near - f_inf).abs() > 1.0,
            "expected observable parallax Doppler shift at 100 GHz: f_near={f_near}, f_inf={f_inf}"
        );
    }

    #[test]
    fn from_measure_references_preserves_primary_measures_when_direction_comes_from_fallback() {
        use crate::measures::direction::{DirectionRef, MDirection};
        use crate::measures::epoch::{EpochRef, MEpoch};
        use crate::measures::frequency::MFrequency;
        use crate::measures::position::MPosition;
        use crate::measures::provider::test_measures;

        let dir = MDirection::from_angles(1.5, 0.35, DirectionRef::J2000);
        let pos = MPosition::new_itrf(-1_601_185.365, -5_041_977.547, 3_554_875.870);
        let epoch = MEpoch::from_mjd(59_000.25, EpochRef::UTC);

        // `input` owns the MeasuresProvider (TAI-UTC + EOP dUT1) plus site/epoch
        // but no direction; `output` supplies only the direction without a provider.
        let input_with_provider = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch.clone())
            .with_position(pos.clone());
        let output_only_dir = MeasFrame::new().with_direction(dir.clone());
        let full = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(epoch)
            .with_position(pos)
            .with_direction(dir);

        let converted = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            &input_with_provider,
            &output_only_dir,
        )
        .expect("primary MeasuresProvider must be preserved when fallback supplies direction");
        let expected = MFrequency::new(1.42e9, FrequencyRef::TOPO)
            .convert_to(FrequencyRef::LSRK, &full)
            .unwrap();
        assert!((converted.convert_hz(1.42e9) - expected.hz()).abs() < 1e-6);

        // Reverse direction (LSRK -> TOPO): `output` owns MeasuresProvider + site/epoch
        // without direction; `input` supplies only direction without a provider.
        let reverse = PreparedFrequencyConversion::from_measure_references(
            FrequencyRef::LSRK,
            FrequencyRef::TOPO,
            &output_only_dir,
            &input_with_provider,
        )
        .expect("output MeasuresProvider must be preserved on LSRK -> TOPO");
        let expected_rev = MFrequency::new(1.42e9, FrequencyRef::LSRK)
            .convert_to(FrequencyRef::TOPO, &full)
            .unwrap();
        assert!((reverse.convert_hz(1.42e9) - expected_rev.hz()).abs() < 1e-6);
    }
}
