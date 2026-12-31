// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::{
    MeasFrame, direction_from_record, epoch_from_record, position_from_record,
};
use casa_core::{RecordValue, ScalarValue, Value};

use crate::tabular::{has_reversed_pixel_interval, interpolate_samples as interpolate};
use crate::{CoordinateError, TabularCoordinate};

use super::{SpectralConversion, SpectralCoordinate, parse_frequency_ref_name};

/// Native spectral representation stored in casacore's `nativeType` field.
/// Internally the coordinate continues to map pixels to frequency.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum SpectralNativeType {
    /// Frequency (`FREQ`).
    Frequency = 0,
    /// Radio velocity (`VRAD`).
    RadioVelocity = 1,
    /// Optical velocity (`VOPT`).
    OpticalVelocity = 2,
    /// Relativistic velocity relative to the speed of light (`BETA`).
    Beta = 3,
    /// Vacuum wavelength (`WAVE`).
    Wavelength = 4,
    /// Air wavelength (`AWAV`).
    AirWavelength = 5,
}

impl SpectralNativeType {
    pub(super) fn from_code(code: i32) -> Self {
        match code {
            1 => Self::RadioVelocity,
            2 => Self::OpticalVelocity,
            3 => Self::Beta,
            4 => Self::Wavelength,
            5 => Self::AirWavelength,
            _ => Self::Frequency,
        }
    }
}

pub(super) fn parse_conversion(
    rec: &RecordValue,
) -> Result<Option<SpectralConversion>, CoordinateError> {
    let Some(Value::Record(conversion)) = rec.get("conversion") else {
        return Ok(None);
    };
    let Some(Value::Record(position_rec)) = conversion.get("position") else {
        return Ok(None);
    };
    // The conversion record must retain its original position and origin.
    // MeasFrame alone can only serialize the resolved absolute site.
    if position_rec.get("offset").is_some() {
        return Err(CoordinateError::InvalidRecord(
            "spectral conversion position with a reference offset is unsupported (#3195)".into(),
        ));
    }
    let position = position_from_record(position_rec).map_err(|err| {
        CoordinateError::InvalidRecord(format!("invalid spectral conversion position: {err}"))
    })?;
    let Some(Value::Scalar(ScalarValue::String(system))) = conversion.get("system") else {
        return Ok(None);
    };
    // An undefined conversion frame is a declaration, not a physical conversion.
    if system.eq_ignore_ascii_case("Undefined") {
        return Ok(None);
    }
    let Some(target) = parse_frequency_ref_name(system) else {
        return Ok(None);
    };
    let (Some(Value::Record(direction_rec)), Some(Value::Record(epoch_rec))) =
        (conversion.get("direction"), conversion.get("epoch"))
    else {
        return Ok(None);
    };
    let direction = direction_from_record(direction_rec).map_err(|err| {
        CoordinateError::InvalidRecord(format!("invalid spectral conversion direction: {err}"))
    })?;
    let Ok(epoch) = epoch_from_record(epoch_rec) else {
        return Ok(None);
    };
    Ok(Some(SpectralConversion {
        frequency_ref: target,
        frame: MeasFrame::new()
            .with_direction(direction)
            .with_position(position)
            .with_epoch(epoch),
    }))
}

/// Casacore evaluates a validated table at its original pixels before
/// replacing those pixels by channel numbers.
pub(super) fn rebuild_channel_grid(
    pixels: &mut [f64],
    worlds: &mut [f64],
) -> Result<(), CoordinateError> {
    let reversed = has_reversed_pixel_interval(pixels);
    if reversed {
        // Only the first three knots can depend on the exceptional first
        // interval. The lower-middle search can visit index 0 only with an
        // exclusive upper bound <= 2. For a later knot i, the sorted tail
        // keeps that bound >= i until the search finds the knot itself.
        let mut prefix = [0.0; 3];
        for (value, &pixel) in prefix.iter_mut().zip(pixels.iter()) {
            *value = interpolate(pixels, worlds, pixel)?;
        }
        worlds[..3].copy_from_slice(&prefix);
    }
    for (index, pixel) in pixels.iter_mut().enumerate() {
        *pixel = index as f64;
    }
    if reversed {
        // Check the changed intervals and the new overall direction. The
        // unchanged, strictly ordered tail needs only its two endpoints.
        if let [a, b, c, d, .., last] = *worlds {
            TabularCoordinate::validate_samples(
                &[0., 1., 2., 3., pixels[pixels.len() - 1]],
                &[a, b, c, d, last],
            )?;
        } else {
            TabularCoordinate::validate_samples(pixels, worlds)?;
        }
    }
    Ok(())
}

impl SpectralCoordinate {
    /// Rebuild a sampled frequency axis at zero-based integral pixel positions.
    /// Frequencies and the rest frequency are in Hz.
    ///
    /// # Errors
    /// Returns an error if the table is empty, nonfinite, or unusable.
    pub fn from_channel_frequencies(
        frame: FrequencyRef,
        frequencies: Vec<f64>,
        rest_frequency: f64,
    ) -> Result<Self, CoordinateError> {
        if !rest_frequency.is_finite() || rest_frequency < 0.0 {
            return Err(CoordinateError::InvalidRecord(
                "invalid spectral rest frequency".into(),
            ));
        }
        let mut pixels = Vec::new();
        pixels.try_reserve_exact(frequencies.len()).map_err(|_| {
            CoordinateError::InvalidRecord("cannot allocate the spectral channel positions".into())
        })?;
        pixels.extend((0..frequencies.len()).map(|channel| channel as f64));
        TabularCoordinate::validate_samples(&pixels, &frequencies)?;
        let first = frequencies[0];
        let last = frequencies.len() - 1;
        let increment = (frequencies[last] - first) / last.max(1) as f64;
        Self::from_tabular(
            frame,
            pixels,
            frequencies,
            first,
            increment,
            0.0,
            rest_frequency,
        )
    }

    /// Relabel the native frequency frame without changing its samples.
    /// A native frame change resets the now-incompatible display conversion.
    pub fn with_frequency_reference(mut self, frame: FrequencyRef) -> Self {
        let declared = if self.undefined_frame {
            FrequencyRef::Undefined
        } else {
            self.frequency_ref
        };
        if frame != declared {
            self.undefined_frame = frame == FrequencyRef::Undefined;
            self.frequency_ref = if self.undefined_frame {
                FrequencyRef::TOPO
            } else {
                frame
            };
            self.conversion = None;
        }
        self
    }

    /// Change the active rest frequency while retaining the other entries.
    /// `frequency` is in the coordinate's stored frequency unit.
    ///
    /// # Errors
    /// Returns an error for a nonfinite or negative rest frequency.
    pub fn with_replaced_rest_frequency(mut self, frequency: f64) -> Result<Self, CoordinateError> {
        if !frequency.is_finite() || frequency < 0.0 {
            return Err(CoordinateError::InvalidRecord(
                "invalid spectral rest frequency".into(),
            ));
        }
        self.rest_frequencies[self.rest_frequency_index] = frequency;
        Ok(self)
    }

    /// Set the rest-frequency list and select its active entry by index.
    /// The list uses the coordinate's stored frequency unit.
    ///
    /// # Errors
    /// Returns an error for an absent index or a negative or nonfinite entry.
    pub fn with_selected_rest_frequencies(
        mut self,
        frequencies: Vec<f64>,
        active: usize,
    ) -> Result<Self, CoordinateError> {
        if active >= frequencies.len() {
            return Err(CoordinateError::InvalidRecord(
                "Failed AlwaysAssert which<restfreqs_p.nelements()".into(),
            ));
        }
        if frequencies
            .iter()
            .any(|value| !value.is_finite() || *value < 0.0)
        {
            return Err(CoordinateError::InvalidRecord(
                "Rest frequencies must be non-negative and finite".into(),
            ));
        }
        self.rest_frequency_index = active;
        self.rest_frequencies = frequencies;
        Ok(self)
    }

    /// Set the serialized spectral representation without changing frequency samples.
    pub fn with_native_type(mut self, native_type: SpectralNativeType) -> Self {
        self.native_type = native_type;
        self
    }

    pub(super) fn convert_native_to_world(&self, native: f64) -> Result<f64, CoordinateError> {
        let Some(conversion) = &self.conversion else {
            return Ok(native);
        };
        let native_hz = self.value_in_hz(native)?;
        let converted_hz = MFrequency::new(native_hz, self.frequency_ref)
            .convert_to(conversion.frequency_ref, &conversion.frame)
            .map(|frequency| frequency.hz())
            .map_err(|err| {
                CoordinateError::ConversionFailed(format!(
                    "spectral frame conversion {} -> {} failed: {err}",
                    self.frequency_ref, conversion.frequency_ref
                ))
            })?;
        self.value_from_hz(converted_hz)
    }

    pub(super) fn convert_world_to_native(&self, world: f64) -> Result<f64, CoordinateError> {
        let Some(conversion) = &self.conversion else {
            return Ok(world);
        };
        let world_hz = self.value_in_hz(world)?;
        let converted_hz = MFrequency::new(world_hz, conversion.frequency_ref)
            .convert_to(self.frequency_ref, &conversion.frame)
            .map(|frequency| frequency.hz())
            .map_err(|err| {
                CoordinateError::ConversionFailed(format!(
                    "spectral frame conversion {} -> {} failed: {err}",
                    conversion.frequency_ref, self.frequency_ref
                ))
            })?;
        self.value_from_hz(converted_hz)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coordinate, TabularEdit};
    use casa_core::ArrayValue;
    use casa_core::measures::MPosition;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::epoch::{EpochRef, MEpoch};

    #[test]
    fn single_channel_reference_edits_keep_a_constant_and_reject_overflow() {
        let mut axis =
            SpectralCoordinate::from_channel_frequencies(FrequencyRef::LSRK, vec![1450e6], 1420e6)
                .unwrap();
        axis.edit_live_reference(TabularEdit::ReferencePixel(1.))
            .unwrap();
        axis.edit_live_reference(TabularEdit::Increment(-12e6))
            .unwrap();
        axis = axis
            .with_linear_transform(-2.)
            .unwrap()
            .with_reference_frequency_hz(1420e6)
            .unwrap();
        assert_eq!(axis.to_world(&[-8.]).unwrap(), vec![1396e6]);
        assert_eq!(axis.to_pixel(&[1420e6]).unwrap(), vec![0.]);
        let before = axis.to_record();
        for edit in [
            TabularEdit::ReferencePixel(f64::MAX),
            TabularEdit::Increment(f64::NAN),
            TabularEdit::ReferenceValue(f64::INFINITY),
        ] {
            assert!(axis.edit_live_reference(edit).is_err());
            assert_eq!(axis.to_record(), before);
        }
        assert!(axis.clone().with_linear_transform(f64::MAX).is_err());
        assert!(axis.clone().with_linear_transform(f64::NAN).is_err());
        let restored = SpectralCoordinate::from_record(&before).unwrap();
        assert_eq!(restored.reference_pixel(), vec![0.]);
        assert_eq!(restored.increment(), vec![0.]);
        assert_eq!(restored.to_world(&[9.]).unwrap(), vec![1396e6]);
        axis.edit_live_reference(TabularEdit::Increment(0.))
            .unwrap();
        assert_eq!(axis.to_world(&[9.]).unwrap(), vec![1420e6]);
    }

    #[test]
    fn reversed_grid_matches_evaluating_every_knot_and_validating_every_channel() {
        for count in 3..=65 {
            for sign in [-1.0, 1.0] {
                for first in [0.25, 0.5 * (count - 2) as f64, (count - 2) as f64 - 0.25] {
                    let mut pixels = vec![sign * first];
                    pixels.extend((0..count - 1).map(|index| sign * index as f64));
                    let mut worlds: Vec<_> =
                        (0..count).map(|index| (index * index) as f64).collect();
                    let expected: Vec<_> = pixels
                        .iter()
                        .map(|&pixel| interpolate(&pixels, &worlds, pixel).unwrap())
                        .collect();
                    let channels: Vec<_> = (0..count).map(|index| index as f64).collect();
                    let valid = TabularCoordinate::validate_samples(&channels, &expected).is_ok();
                    assert_eq!(
                        rebuild_channel_grid(&mut pixels, &mut worlds).is_ok(),
                        valid
                    );
                    assert_eq!(pixels, channels);
                    assert_eq!(worlds, expected);
                }
            }
        }
    }

    #[test]
    fn spectral_conversions_reject_non_finite_and_support_tiny_linear_increments() {
        let linear = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1.0e6, 0.0, 1.42e9);
        assert!(linear.to_world(&[f64::NAN]).is_err());
        assert!(linear.to_world(&[f64::INFINITY]).is_err());
        assert!(linear.to_pixel(&[f64::NAN]).is_err());
        assert!(linear.to_pixel(&[f64::INFINITY]).is_err());

        let nan_step = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, f64::NAN, 0.0, 1.42e9);
        assert!(nan_step.to_pixel(&[1.4e9]).is_err());
        let inf_step =
            SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, f64::INFINITY, 0.0, 1.42e9);
        assert!(inf_step.to_pixel(&[1.4e9]).is_err());

        let tiny = SpectralCoordinate::new(FrequencyRef::LSRK, 0.0, 1.0e-301, 0.0, 0.0);
        assert!((tiny.to_pixel(&[5.0e-302]).unwrap()[0] - 0.5).abs() < 1e-12);

        let single =
            SpectralCoordinate::from_channel_frequencies(FrequencyRef::LSRK, vec![1.4e9], 1.4e9)
                .unwrap();
        assert!(single.to_world(&[f64::NAN]).is_err());
        assert!(single.to_pixel(&[f64::NAN]).is_err());
    }

    #[test]
    fn fits_linearized_axis_divides_by_tabular_pixel_spacing() {
        let spaced = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![0.0, 2.0, 5.0],
            vec![1.400e9, 1.402e9, 1.405e9],
            1.400e9,
            1.0e6,
            0.0,
            1.42e9,
        )
        .unwrap();
        assert_eq!(
            spaced.fits_linearized_axis_hz().unwrap(),
            (0.0, 1.400e9, 1.0e6)
        );

        let descending = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![3.0, 1.0, 0.0],
            vec![1.403e9, 1.401e9, 1.400e9],
            1.403e9,
            1.0e6,
            3.0,
            1.42e9,
        )
        .unwrap();
        assert_eq!(
            descending.fits_linearized_axis_hz().unwrap(),
            (3.0, 1.403e9, 1.0e6)
        );
    }

    #[test]
    fn spectral_record_handles_legacy_lsr_conversion_legacy_linear_units_and_non_finite() {
        let frame = MeasFrame::new()
            .with_direction(MDirection::from_angles(1.0, 0.5, DirectionRef::J2000))
            .with_position(MPosition::new_wgs84(-2.12, 0.71, 1021.0))
            .with_epoch(MEpoch::from_mjd(58_000.0, EpochRef::UTC));
        let mut record = SpectralCoordinate::new(FrequencyRef::BARY, 1.4e9, 1.0e6, 0.0, 1.42e9)
            .with_conversion(FrequencyRef::LSRK, frame)
            .to_record();
        if let Some(Value::Record(conv)) = record.get_mut("conversion") {
            conv.upsert("system", Value::Scalar(ScalarValue::String("LSR".into())));
        }
        let restored = SpectralCoordinate::from_record(&record).unwrap();
        assert_eq!(
            restored.conversion_frequency_ref(),
            Some(FrequencyRef::LSRK)
        );

        // Non-finite linear WCS fields must be rejected.
        let mut bad_linear =
            SpectralCoordinate::new(FrequencyRef::LSRK, f64::NAN, 1.0e6, 0.0, 1.42e9).to_record();
        assert!(SpectralCoordinate::from_record(&bad_linear).is_err());
        bad_linear = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, f64::INFINITY, 0.0, 1.42e9)
            .to_record();
        assert!(SpectralCoordinate::from_record(&bad_linear).is_err());

        // Legacy linear tabular record with tabular.units=["Hz"] and rec.unit="MHz" scales to MHz.
        let mut legacy = RecordValue::default();
        legacy.upsert("system", Value::Scalar(ScalarValue::String("LSRK".into())));
        legacy.upsert("restfreq", Value::Scalar(ScalarValue::Float64(1420.0)));
        legacy.upsert("unit", Value::Scalar(ScalarValue::String("MHz".into())));
        let mut tabular = RecordValue::default();
        tabular.upsert("crval", Value::Array(ArrayValue::from_f64_vec(vec![1.4e9])));
        tabular.upsert("cdelt", Value::Array(ArrayValue::from_f64_vec(vec![1.0e6])));
        tabular.upsert("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0])));
        tabular.upsert(
            "units",
            Value::Array(ArrayValue::from_string_vec(vec!["Hz".into()])),
        );
        tabular.upsert(
            "pixelvalues",
            Value::Array(ArrayValue::from_f64_vec(vec![])),
        );
        tabular.upsert(
            "worldvalues",
            Value::Array(ArrayValue::from_f64_vec(vec![])),
        );
        legacy.upsert("tabular", Value::Record(tabular));
        let legacy_coord = SpectralCoordinate::from_record(&legacy).unwrap();
        assert_eq!(legacy_coord.reference_value(), vec![1400.0]);
        assert_eq!(legacy_coord.increment(), vec![1.0]);
        assert_eq!(legacy_coord.world_frequency_hz(1.0).unwrap(), 1.401e9);

        // Tabular record with overflowing offset (huge crpix) must fail cleanly.
        let mut overflow_tab = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![1.0e308, 1.0e308 + 1.0e300],
            vec![1.4e9, 1.5e9],
            1.4e9,
            1.0e8,
            1.0e308,
            1.42e9,
        )
        .unwrap()
        .to_record();
        assert!(SpectralCoordinate::from_record(&overflow_tab).is_err());

        // with_live_reference rejects invalid stored unit and non-monotone samples.
        let bad_unit = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1.0e6, 0.0, 1.42e9)
            .with_unit("bogus");
        let tab_rec = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1.4e9, 1.5e9],
            1.42e9,
        )
        .unwrap()
        .to_record();
        assert!(bad_unit.with_live_reference(&tab_rec).is_err());
        if let Some(Value::Record(t)) = overflow_tab.get_mut("tabular") {
            t.upsert(
                "pixelvalues",
                Value::Array(ArrayValue::from_f64_vec(vec![0.0, 2.0, 1.0, 3.0])),
            );
            t.upsert(
                "worldvalues",
                Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0, 4.0])),
            );
        }
        let valid_coord =
            SpectralCoordinate::from_channel_frequencies(FrequencyRef::LSRK, vec![1.0, 2.0], 1.0)
                .unwrap();
        assert!(valid_coord.with_live_reference(&overflow_tab).is_err());
    }

    #[test]
    fn live_tabular_edit_validates_scaled_samples_under_linear_transform() {
        let mut axis = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1.0e9, 1.0e9 + 1.0, 1.0e9 + 2.0],
            1.0e9,
        )
        .unwrap()
        .with_linear_transform(1.0e300)
        .unwrap();
        assert!(
            axis.edit_live_reference(TabularEdit::Increment(1.0e20))
                .is_err()
        );
    }
}
