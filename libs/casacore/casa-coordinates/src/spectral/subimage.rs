// SPDX-License-Identifier: LGPL-3.0-or-later
//! Rebuilding sampled spectral axes for coordinate and image sections.

use casa_core::{ArrayValue, RecordValue, Value};

use crate::CoordinateError;
use crate::tabular::scaled_world;

use super::{
    SpectralCoordinate, SpectralMapping, frequency_unit_scale, get_optional_vec_string, interpolate,
};
use crate::TabularCoordinate;

impl SpectralCoordinate {
    /// Check that a channel interval can be represented by its two end
    /// frequencies without extrapolating beyond a spectral lookup table.
    ///
    /// # Errors
    /// Returns an error for missing samples, nonmonotone grids, or a
    /// frequency step too small to distinguish adjacent channel centres.
    pub fn validate_channel_interval(
        &self,
        first: usize,
        last: usize,
    ) -> Result<(), CoordinateError> {
        let invalid = |reason: &str| CoordinateError::InvalidRecord(reason.to_owned());
        if first > last {
            return Err(invalid("Reversed pixel interval"));
        }
        if let SpectralMapping::Tabular {
            pixel_values,
            world_values,
            ..
        } = &self.mapping
        {
            let monotone = |v: &[f64]| {
                !v.is_empty()
                    && v.iter().all(|x| x.is_finite())
                    && (v.windows(2).all(|p| p[0] < p[1]) || v.windows(2).all(|p| p[0] > p[1]))
            };
            if !monotone(pixel_values)
                || !monotone(world_values)
                || pixel_values.len() != world_values.len()
            {
                return Err(invalid("Expected strictly monotone spectral samples"));
            }
            let a = pixel_values[0];
            let b = pixel_values[pixel_values.len() - 1];
            if a.min(b) > first as f64 || a.max(b) < last as f64 {
                return Err(invalid("Channel interval exceeds spectral lookup table"));
            }
        }
        let a = self.world_frequency_hz(first as f64)?;
        let b = self.world_frequency_hz(last as f64)?;
        if !a.is_finite()
            || !b.is_finite()
            || (first != last
                && (a == b
                    || a == self.world_frequency_hz(first as f64 + 1.)?
                    || b == self.world_frequency_hz(last as f64 - 1.)?))
        {
            return Err(invalid("Invalid spectral channel spacing"));
        }
        Ok(())
    }

    /// Resample a nonlinear spectral axis for a coordinate subimage.
    ///
    /// Origins and source channel indices use casacore's single-precision
    /// pixel arithmetic. The new table is in the native frame and in Hz.
    /// Linear axes retain their WCS and return `None`.
    ///
    /// # Errors
    /// Returns an error for an invalid shape, allocation, or conversion.
    pub fn subimage_samples(
        &self,
        origin: f32,
        length: Option<i32>,
    ) -> Result<Option<Self>, CoordinateError> {
        let SpectralMapping::Tabular {
            pixel_values,
            world_values,
            crval,
            ..
        } = &self.mapping
        else {
            return Ok(None);
        };
        if !origin.is_finite() {
            return Err(CoordinateError::InvalidRecord(
                "spectral subimage origin must be finite".into(),
            ));
        }
        let length = length.map_or(world_values.len() as i64, i64::from);
        if length <= 0 {
            return Err(CoordinateError::InvalidRecord(
                "TabularCoordinate::TabularCoordinate - illegal table (length 0 or n(pixelvalues) != n(worldvalues)".into(),
            ));
        }
        if length > (1_i64 << f32::MANTISSA_DIGITS) + 1 {
            return Err(CoordinateError::InvalidRecord(
                "spectral subimage pixel indices are indistinguishable at single precision".into(),
            ));
        }
        let count = length as usize;
        if count > 1 {
            let last_pixel = origin + (count - 1) as f32;
            let prev_pixel = origin + (count - 2) as f32;
            if !last_pixel.is_finite() || origin + 1.0_f32 == origin || last_pixel == prev_pixel {
                return Err(CoordinateError::InvalidRecord(
                    "spectral subimage pixel indices are indistinguishable at single precision"
                        .into(),
                ));
            }
        }
        let mut worlds = Vec::new();
        worlds.try_reserve_exact(count).map_err(|_| {
            CoordinateError::InvalidRecord("cannot allocate the spectral subimage samples".into())
        })?;
        for channel in 0..count {
            let pixel = f64::from(origin + channel as f32);
            let world = interpolate(pixel_values, world_values, pixel)?;
            let frequency = self.value_in_hz(scaled_world(world, *crval, self.linear_transform))?;
            worlds.push(frequency);
        }
        let rest_frequencies_hz = self
            .rest_frequencies
            .iter()
            .map(|&rest| self.value_in_hz(rest))
            .collect::<Result<Vec<_>, _>>()?;
        let mut result = Self::from_channel_frequencies(
            self.frequency_ref,
            worlds,
            rest_frequencies_hz[self.rest_frequency_index],
        )?;
        result.rest_frequencies = rest_frequencies_hz;
        result.rest_frequency_index = self.rest_frequency_index;
        result.velocity_convention = self.velocity_convention;
        result.name.clone_from(&self.name);
        result.conversion = self.conversion.clone();
        result.undefined_frame = self.undefined_frame;
        result.native_type = self.native_type;
        Ok(Some(result))
    }

    /// Rebuild a tabular spectral record for a unit-stride image section.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored coordinate or lookup table is invalid.
    pub fn subimage_tabular_record(
        record: &mut RecordValue,
        start: usize,
        length: usize,
    ) -> Result<bool, CoordinateError> {
        Self::subimage_tabular_record_with_stride(record, start, length, 1)
    }

    /// Rebuild a tabular spectral record for a strided image section.
    ///
    /// # Errors
    /// Returns an error if the lookup table or section is invalid.
    pub fn subimage_tabular_record_with_stride(
        record: &mut RecordValue,
        start: usize,
        length: usize,
        stride: usize,
    ) -> Result<bool, CoordinateError> {
        let Some(Value::Record(table)) = record.get("tabular") else {
            return Ok(false);
        };
        if length == 0 || stride == 0 {
            return Err(CoordinateError::InvalidRecord(
                "tabular spectral image section needs a positive length and stride".into(),
            ));
        }
        let table_unit = get_optional_vec_string(table, "units")
            .and_then(|units| units.into_iter().next())
            .unwrap_or_else(|| "Hz".into());
        let coordinate = Self::from_record(record)?;
        let SpectralMapping::Tabular {
            pixel_values,
            world_values,
            ..
        } = &coordinate.mapping
        else {
            return Ok(false);
        };
        let factor = coordinate
            .unit_scale_hz
            .ok_or_else(|| CoordinateError::InvalidRecord("invalid spectral unit".into()))?
            / frequency_unit_scale(&table_unit).ok_or_else(|| {
                CoordinateError::InvalidRecord("invalid tabular spectral unit".into())
            })?;
        let count = if world_values.len() == 1 { 1 } else { length };
        let mut pixels = Vec::new();
        let mut values = Vec::new();
        pixels.try_reserve_exact(count).map_err(|_| {
            CoordinateError::InvalidRecord("cannot allocate the spectral subimage pixels".into())
        })?;
        values.try_reserve_exact(count).map_err(|_| {
            CoordinateError::InvalidRecord("cannot allocate the spectral subimage samples".into())
        })?;
        for pixel in 0..count {
            let source = pixel
                .checked_mul(stride)
                .and_then(|offset| start.checked_add(offset))
                .ok_or_else(|| {
                    CoordinateError::InvalidRecord("spectral image section overflows".into())
                })?;
            // Restoring the record numbers the samples from channel zero.
            // Only channels beyond the table need extrapolation.
            let world = match world_values.get(source) {
                Some(&value) => value,
                None => interpolate(pixel_values, world_values, source as f64)?,
            };
            pixels.push(pixel as f64);
            values.push(world * factor);
        }
        TabularCoordinate::validate_samples(&pixels, &values)?;
        let increment = (values[count - 1] - values[0]) / (count - 1).max(1) as f64;
        if !increment.is_finite() {
            return Err(CoordinateError::InvalidRecord(
                "spectral subimage increment is non-finite".into(),
            ));
        }
        let Some(Value::Record(table)) = record.get_mut("tabular") else {
            unreachable!()
        };
        table.upsert(
            "crval",
            Value::Array(ArrayValue::from_f64_vec(vec![values[0]])),
        );
        table.upsert(
            "cdelt",
            Value::Array(ArrayValue::from_f64_vec(vec![increment])),
        );
        table.upsert("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0])));
        if table.get("pc").is_some() {
            table.upsert(
                "pc",
                Value::Array(ArrayValue::Float64(
                    ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[1, 1]), vec![1.0])
                        .expect("1x1 spectral tabular PC matrix"),
                )),
            );
        }
        table.upsert(
            "pixelvalues",
            Value::Array(ArrayValue::from_f64_vec(pixels)),
        );
        table.upsert(
            "worldvalues",
            Value::Array(ArrayValue::from_f64_vec(values)),
        );
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Coordinate;
    use casa_core::measures::doppler::DopplerRef;
    use casa_core::measures::frequency::FrequencyRef;

    #[test]
    fn subimage_samples_preserves_rest_list_velocity_convention_and_name() {
        let axis = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1.40e9, 1.41e9, 1.43e9, 1.46e9],
            1.42e9,
        )
        .unwrap()
        .with_unit("MHz")
        .with_name("SkyFrequency")
        .with_velocity_convention(DopplerRef::Z)
        .with_selected_rest_frequencies(vec![1400.0, 1420.4, 1665.4], 1)
        .unwrap();

        let sub = axis.subimage_samples(0.5, Some(2)).unwrap().unwrap();
        assert_eq!(sub.axis_names(), vec!["SkyFrequency"]);
        assert_eq!(sub.velocity_convention(), DopplerRef::Z);
        assert_eq!(sub.rest_frequencies(), &[1.40e9, 1.4204e9, 1.6654e9]);
        assert_eq!(sub.rest_frequency(), 1.4204e9);
        assert_eq!(sub.axis_units(), vec!["Hz"]);
    }

    #[test]
    fn subimage_samples_rejects_non_finite_and_colliding_f32_origins() {
        let single =
            SpectralCoordinate::from_channel_frequencies(FrequencyRef::LSRK, vec![1.4e9], 1.4e9)
                .unwrap();
        assert!(single.subimage_samples(f32::NAN, Some(1)).is_err());
        assert!(single.subimage_samples(f32::INFINITY, Some(1)).is_err());

        let multi = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1.4e9, 1.5e9, 1.6e9],
            1.4e9,
        )
        .unwrap();
        assert!(multi.subimage_samples(1.0e8_f32, Some(4)).is_err());
    }

    #[test]
    fn subimage_tabular_record_validates_strided_table_and_resets_pc() {
        // Reversed first interval [11, 9, 11, 13] is valid in casacore,
        // but striding by 2 picks [11, 11] which has zero span and must fail
        // without corrupting the record.
        let mut record = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![11.0, 9.0, 11.0, 13.0],
            10.0,
        )
        .unwrap()
        .to_record();
        let before = record.clone();
        assert!(
            SpectralCoordinate::subimage_tabular_record_with_stride(&mut record, 0, 2, 2).is_err()
        );
        assert_eq!(record, before);

        // Valid stride resets stale tabular PC to 1.0 and preserves round-trip.
        let mut valid = SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1.40e9, 1.41e9, 1.43e9, 1.46e9],
            1.42e9,
        )
        .unwrap()
        .with_linear_transform(2.0)
        .unwrap()
        .to_record();
        assert!(
            SpectralCoordinate::subimage_tabular_record_with_stride(&mut valid, 1, 2, 2).unwrap()
        );
        let restored = SpectralCoordinate::from_record(&valid).unwrap();
        assert_eq!(restored.world_frequency_hz(0.0).unwrap(), 1.42e9);
        assert_eq!(restored.world_frequency_hz(1.0).unwrap(), 1.52e9);
        if let Some(Value::Record(table)) = valid.get("tabular") {
            let pc = crate::record_utils::get_optional_vec_f64(table, "pc").unwrap();
            assert_eq!(pc, vec![1.0]);
        } else {
            panic!("expected tabular subrecord");
        }
    }
}
