// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::frequency::FrequencyRef;

use crate::tabular::{has_reversed_pixel_interval, interpolate_samples as interpolate};
use crate::{CoordinateError, TabularCoordinate};

use super::SpectralCoordinate;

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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_channel_reference_edits_keep_a_constant_and_reject_overflow() {
        use crate::{Coordinate, TabularEdit};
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
}
