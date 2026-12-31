// SPDX-License-Identifier: LGPL-3.0-or-later
//! One-axis spectral (frequency/velocity) coordinate.
//!
//! [`SpectralCoordinate`] implements a one-axis spectral coordinate in a
//! specified reference frame. It supports both the simple linear WCS form and
//! the tabulated lookup-table form used by C++ `SpectralCoordinate`.

use std::str::FromStr;

mod channel_samples;
mod subimage;

pub use channel_samples::SpectralNativeType;

use casa_core::measures::direction_to_record;
use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::epoch_to_record;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::{MeasFrame, position_to_record};
use casa_core::quanta::Unit;
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};

use crate::coordinate::{Coordinate, CoordinateType};
use crate::error::CoordinateError;
use crate::record_utils::{
    get_optional_f64, get_optional_i32, get_optional_string, get_optional_vec_f64,
    get_optional_vec_string, get_required_f64, get_required_vec_f64,
};
use crate::tabular::{
    TabularCoordinate, TabularEdit, edit_table, interpolate_samples as interpolate,
    inverse_sampled_axis, sample_reference, scaled_world, validate_live_edit,
    validate_transform_samples,
};

#[derive(Debug, Clone)]
enum SpectralMapping {
    Linear {
        crval: f64,
        cdelt: f64,
        crpix: f64,
    },
    Tabular {
        pixel_values: Vec<f64>,
        world_values: Vec<f64>,
        crval: f64,
        cdelt: f64,
        crpix: f64,
    },
}

/// Index of casacore's nearest listed rest frequency (first on ties).
pub(crate) fn closest_rest_frequency(values: &[f64], target: f64) -> Option<usize> {
    values
        .iter()
        .copied()
        .enumerate()
        .min_by(|(_, a), (_, b)| (a - target).abs().total_cmp(&(b - target).abs()))
        .map(|(index, _)| index)
}

pub(super) fn frequency_unit_scale(unit: &str) -> Option<f64> {
    if unit == "Hz" {
        return Some(1.0);
    }
    let unit = Unit::new(unit).ok()?;
    let hz = Unit::new("Hz").ok()?;
    let scale = unit.val().factor / hz.val().factor;
    (unit.conformant(&hz) && scale.is_normal() && scale > 0.0).then_some(scale)
}

#[derive(Debug, Clone)]
pub(super) struct SpectralConversion {
    pub(super) frequency_ref: FrequencyRef,
    pub(super) frame: MeasFrame,
}

/// A one-axis spectral coordinate with linear or tabulated pixel-to-world mapping.
///
/// Stores the frequency reference frame, a rest frequency for velocity
/// conversions, axis metadata, and either the standard FITS WCS linear
/// parameters or an explicit spectral lookup table. This corresponds to C++
/// `SpectralCoordinate`, including its tabulated non-linear form.
///
/// Corresponds to C++ `SpectralCoordinate`.
#[derive(Debug, Clone)]
pub struct SpectralCoordinate {
    /// The velocity reference frame (LSRK, BARY, TOPO, etc.).
    frequency_ref: FrequencyRef,
    /// Whether the record declares no frame: C++ `MFrequency::Undefined`,
    /// which CASA writes for a `specmode='cubedata'` image. Its frequencies
    /// are the data's as observed, and arithmetic treats them as `frequency_ref`.
    undefined_frame: bool,
    /// Optional CASA conversion-layer state for world-coordinate display.
    conversion: Option<SpectralConversion>,
    /// The active entry in the rest-frequency list.
    rest_frequency_index: usize,
    /// Every rest frequency the coordinate lists, the active one among them
    /// (C++ `restFrequencies()`).
    rest_frequencies: Vec<f64>,
    /// Doppler convention used by this coordinate when expressing velocities.
    velocity_convention: DopplerRef,
    /// Preferred spectral representation written to CASA coordinate records.
    native_type: SpectralNativeType,
    /// Pixel-to-world mapping state.
    mapping: SpectralMapping,
    /// Native WCS (or live sampled) linear transform.
    linear_transform: f64,
    /// The world axis name.
    name: String,
    /// The world axis unit string.
    unit: String,
    /// The stored unit's scale to Hz, if it is a supported frequency unit.
    unit_scale_hz: Option<f64>,
}

impl SpectralCoordinate {
    /// Creates a new spectral coordinate.
    ///
    /// - `frequency_ref`: the velocity reference frame.
    /// - `crval`: reference frequency in Hz.
    /// - `cdelt`: frequency increment per pixel in Hz.
    /// - `crpix`: reference pixel position.
    /// - `rest_frequency`: the rest frequency in Hz (for velocity conversions).
    pub fn new(
        frequency_ref: FrequencyRef,
        crval: f64,
        cdelt: f64,
        crpix: f64,
        rest_frequency: f64,
    ) -> Self {
        Self {
            frequency_ref,
            undefined_frame: frequency_ref == FrequencyRef::Undefined,
            conversion: None,
            rest_frequency_index: 0,
            rest_frequencies: vec![rest_frequency],
            velocity_convention: DopplerRef::RADIO,
            native_type: SpectralNativeType::Frequency,
            mapping: SpectralMapping::Linear {
                crval,
                cdelt,
                crpix,
            },
            linear_transform: 1.0,
            name: "Frequency".into(),
            unit: "Hz".into(),
            unit_scale_hz: Some(1.0),
        }
    }

    /// Creates a tabulated spectral coordinate from explicit lookup tables.
    ///
    /// This mirrors the non-linear record form used by C++
    /// `SpectralCoordinate` when a `tabular` sub-record contains
    /// `pixelvalues/worldvalues`.
    pub fn from_tabular(
        frequency_ref: FrequencyRef,
        pixel_values: Vec<f64>,
        world_values: Vec<f64>,
        crval: f64,
        cdelt: f64,
        crpix: f64,
        rest_frequency: f64,
    ) -> Result<Self, CoordinateError> {
        if pixel_values.len() != world_values.len() || pixel_values.is_empty() {
            return Err(CoordinateError::InvalidRecord(
                "tabular spectral coordinates require matching pixel/world tables with at least one entry"
                    .into(),
            ));
        }
        Ok(Self {
            frequency_ref,
            undefined_frame: frequency_ref == FrequencyRef::Undefined,
            conversion: None,
            rest_frequency_index: 0,
            rest_frequencies: vec![rest_frequency],
            velocity_convention: DopplerRef::RADIO,
            native_type: SpectralNativeType::Frequency,
            mapping: SpectralMapping::Tabular {
                pixel_values,
                world_values,
                crval,
                cdelt,
                crpix,
            },
            linear_transform: 1.0,
            name: "Frequency".into(),
            unit: "Hz".into(),
            unit_scale_hz: Some(1.0),
        })
    }

    /// Sets the world axis unit string. Returns `self` for chaining.
    pub fn with_unit(mut self, unit: impl Into<String>) -> Self {
        let unit = unit.into();
        self.unit_scale_hz = frequency_unit_scale(&unit);
        self.unit = unit;
        self
    }

    /// Convert a value in the coordinate's stored frequency unit to Hz.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored unit is not a supported frequency unit.
    pub fn value_in_hz(&self, value: f64) -> Result<f64, CoordinateError> {
        let scale = self.unit_scale_hz.ok_or_else(|| {
            CoordinateError::InvalidRecord(format!(
                "invalid spectral frequency unit {:?}",
                self.unit
            ))
        })?;
        Ok(value * scale)
    }

    /// Convert a frequency in Hz to the coordinate's stored unit.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored unit is not a supported frequency unit.
    pub fn value_from_hz(&self, value: f64) -> Result<f64, CoordinateError> {
        let scale = self.unit_scale_hz.ok_or_else(|| {
            CoordinateError::InvalidRecord(format!(
                "invalid spectral frequency unit {:?}",
                self.unit
            ))
        })?;
        Ok(value / scale)
    }

    /// Return the active rest frequency in Hz.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored unit is not a supported frequency unit.
    pub fn rest_frequency_hz(&self) -> Result<f64, CoordinateError> {
        self.value_in_hz(self.rest_frequency())
    }

    /// Return the world-frame frequency at a pixel, in Hz.
    ///
    /// # Errors
    ///
    /// Returns an error if the unit or pixel-to-world conversion is invalid.
    pub fn world_frequency_hz(&self, pixel: f64) -> Result<f64, CoordinateError> {
        self.value_in_hz(self.world_at_pixel(pixel)?)
    }

    pub(crate) fn world_at_pixel(&self, pixel: f64) -> Result<f64, CoordinateError> {
        if !pixel.is_finite() {
            return Err(CoordinateError::ConversionFailed(
                "non-finite spectral pixel".into(),
            ));
        }
        let world = match &self.mapping {
            SpectralMapping::Linear {
                crval,
                cdelt,
                crpix,
            } => crval + cdelt * self.linear_transform * (pixel - crpix),
            SpectralMapping::Tabular {
                pixel_values,
                world_values,
                crval,
                ..
            } => {
                let world = interpolate(pixel_values, world_values, pixel)?;
                scaled_world(world, *crval, self.linear_transform)
            }
        };
        let converted = self.convert_native_to_world(world)?;
        if !converted.is_finite() {
            return Err(CoordinateError::ConversionFailed(
                "non-finite spectral world coordinate".into(),
            ));
        }
        Ok(converted)
    }

    pub(crate) fn pixel_at_world(&self, world: f64) -> Result<f64, CoordinateError> {
        if !world.is_finite() {
            return Err(CoordinateError::ConversionFailed(
                "non-finite spectral world coordinate".into(),
            ));
        }
        let native_world = self.convert_world_to_native(world)?;
        let pixel = match &self.mapping {
            SpectralMapping::Linear {
                crval,
                cdelt,
                crpix,
            } => {
                let increment = cdelt * self.linear_transform;
                if !increment.is_finite() || increment == 0.0 {
                    return Err(CoordinateError::ConversionFailed(
                        "zero spectral increment".into(),
                    ));
                }
                crpix + (native_world - crval) / increment
            }
            SpectralMapping::Tabular {
                pixel_values,
                world_values,
                crval,
                ..
            } => inverse_sampled_axis(
                pixel_values,
                world_values,
                *crval,
                self.linear_transform,
                native_world,
            )?,
        };
        if !pixel.is_finite() {
            return Err(CoordinateError::ConversionFailed(
                "non-finite spectral pixel".into(),
            ));
        }
        Ok(pixel)
    }

    /// Return the spectral increment in the world frame, expressed in Hz.
    ///
    /// # Errors
    ///
    /// Returns an error if the unit or reference-frame conversion is invalid.
    pub fn world_increment_hz(&self) -> Result<f64, CoordinateError> {
        self.value_in_hz(self.convert_native_to_world(self.increment()[0])?)
    }

    /// Linear FITS frequency axis `(reference pixel, reference Hz, increment Hz)`.
    ///
    /// Casacore represents a non-linear table in FITS by the line through
    /// its first two sampled frequencies, anchored at the first pixel.
    ///
    /// # Errors
    ///
    /// Returns an error if the unit or pixel-to-world conversion is invalid.
    pub fn fits_linearized_axis_hz(&self) -> Result<(f64, f64, f64), CoordinateError> {
        if let SpectralMapping::Tabular { pixel_values, .. } = &self.mapping {
            let first = self.world_frequency_hz(pixel_values[0])?;
            let increment = match pixel_values.get(1) {
                Some(&pixel) => {
                    let dp = pixel - pixel_values[0];
                    if !dp.is_finite() || dp == 0.0 {
                        return Err(CoordinateError::ConversionFailed(
                            "zero tabular pixel step".into(),
                        ));
                    }
                    let slope = (self.world_frequency_hz(pixel)? - first) / dp;
                    if !slope.is_finite() {
                        return Err(CoordinateError::ConversionFailed(
                            "non-finite spectral increment".into(),
                        ));
                    }
                    slope
                }
                None => 0.0,
            };
            Ok((pixel_values[0], first, increment))
        } else {
            let pixel = self.reference_pixel()[0];
            Ok((
                pixel,
                self.world_frequency_hz(pixel)?,
                self.world_increment_hz()?,
            ))
        }
    }

    /// Apply a tabular coordinate edit and canonicalize the resulting table
    /// as casacore does when it saves and restores a spectral coordinate.
    pub(crate) fn edit_tabular(&mut self, edit: TabularEdit) -> Result<f64, CoordinateError> {
        self.apply_table_edit(edit, false)
    }

    /// Edit the live tabular reference parameters without normalizing them.
    ///
    /// # Errors
    /// Returns an error if the axis has no samples or the edit is invalid.
    pub fn edit_live_reference(&mut self, edit: TabularEdit) -> Result<(), CoordinateError> {
        if let SpectralMapping::Tabular {
            pixel_values,
            world_values,
            crval,
            cdelt,
            crpix,
        } = &mut self.mapping
            && let ([sample], [world]) = (pixel_values.as_slice(), world_values.as_mut_slice())
        {
            // A one-channel corrector always selects the sole pixel. There
            // is no interval to rescale, and a zero increment is valid.
            let next = edit.apply([*crval, *cdelt, *crpix]);
            let [value, increment, pixel] = next;
            let constant = value + increment * (*sample - pixel);
            if !value.is_finite()
                || !increment.is_finite()
                || !pixel.is_finite()
                || !constant.is_finite()
                || !scaled_world(constant, value, self.linear_transform).is_finite()
            {
                return Err(CoordinateError::InvalidRecord(
                    "invalid single-channel spectral reference".into(),
                ));
            }
            [*crval, *cdelt, *crpix] = next;
            *world = constant;
            return Ok(());
        }
        validate_live_edit(edit)?;
        self.apply_table_edit(edit, true).map(|_| ())
    }

    /// Change the frequency reference value and translate any sampled grid
    /// by the same amount. Increments and native channel offsets are retained.
    ///
    /// # Errors
    /// Returns an error if the frequency or resulting sampled grid is invalid.
    pub fn with_reference_frequency_hz(mut self, frequency: f64) -> Result<Self, CoordinateError> {
        let value = self.value_from_hz(frequency)?;
        let edit = TabularEdit::ReferenceValue(value);
        match &mut self.mapping {
            SpectralMapping::Linear { crval, .. } => {
                validate_live_edit(edit)?;
                *crval = value;
            }
            SpectralMapping::Tabular { .. } => self.edit_live_reference(edit)?,
        }
        Ok(self)
    }

    fn apply_table_edit(&mut self, edit: TabularEdit, live: bool) -> Result<f64, CoordinateError> {
        let SpectralMapping::Tabular {
            pixel_values,
            world_values,
            crval,
            cdelt,
            crpix,
        } = &mut self.mapping
        else {
            return Err(CoordinateError::InvalidRecord(
                "spectral coordinate is not tabular".into(),
            ));
        };
        let updated = edit_table(pixel_values, world_values, *crval, *cdelt, *crpix, edit)?;
        let next = if live {
            edit.apply([*crval, *cdelt, *crpix])
        } else {
            [updated.values[0], updated.increment, pixel_values[0]]
        };
        if self.linear_transform != 1.0 {
            validate_transform_samples(&updated.values, next[0], self.linear_transform)?;
        }
        [*crval, *cdelt, *crpix] = next;
        *world_values = updated.values;
        Ok(updated.old)
    }

    /// Return the pixel for a world-frame frequency expressed in Hz.
    ///
    /// # Errors
    ///
    /// Returns an error if the unit or world-to-pixel conversion is invalid.
    pub fn pixel_at_frequency_hz(&self, frequency_hz: f64) -> Result<f64, CoordinateError> {
        self.pixel_at_world(self.value_from_hz(frequency_hz)?)
    }

    /// Sets the CASA conversion-layer frame used for displayed world coordinates.
    pub fn with_conversion(mut self, frequency_ref: FrequencyRef, frame: MeasFrame) -> Self {
        self.conversion = Some(SpectralConversion {
            frequency_ref,
            frame,
        });
        self
    }

    /// Use the stored intrinsic frequency mapping without frame conversion.
    pub fn without_conversion(mut self) -> Self {
        self.conversion = None;
        self
    }

    /// Declares no frame for the axis, as CASA's `MFrequency::Undefined`
    /// does for a `specmode='cubedata'` image: the record's `system` reads
    /// `"Undefined"`, while frequencies keep meaning those of
    /// [`Self::frequency_ref`]. Returns `self` for chaining.
    pub fn with_undefined_frame(mut self) -> Self {
        self.undefined_frame = true;
        self
    }

    /// Whether the axis declares no frame (C++ `MFrequency::Undefined`); see
    /// [`Self::with_undefined_frame`].
    pub fn has_undefined_frame(&self) -> bool {
        self.undefined_frame
    }

    /// Sets the world axis name. Returns `self` for chaining.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Returns the velocity reference frame.
    pub fn frequency_ref(&self) -> FrequencyRef {
        self.frequency_ref
    }

    /// Whether the native pixel-to-frequency mapping uses FITS linear parameters.
    ///
    /// Returns `false` for an explicit spectral lookup table, even when its
    /// reference value, pixel and increment equal those of a linear coordinate.
    /// This describes the native mapping before optional reference-frame conversion.
    pub fn has_linear_mapping(&self) -> bool {
        matches!(self.mapping, SpectralMapping::Linear { .. })
    }

    /// The native one-axis linear transform multiplier.
    pub fn linear_transform(&self) -> f64 {
        self.linear_transform
    }

    /// Set the linear transform applied to the frequency offset from the reference.
    ///
    /// # Errors
    /// Returns an error for a nonfinite transform or a singular linear WCS.
    pub fn with_linear_transform(mut self, transform: f64) -> Result<Self, CoordinateError> {
        if let SpectralMapping::Tabular {
            world_values,
            crval,
            ..
        } = &self.mapping
        {
            if let [world] = world_values.as_slice() {
                if !transform.is_finite() || !scaled_world(*world, *crval, transform).is_finite() {
                    return Err(CoordinateError::InvalidRecord(
                        "invalid single-channel spectral transform".into(),
                    ));
                }
            } else {
                validate_transform_samples(world_values, *crval, transform)?;
            }
        } else if !transform.is_finite() || transform == 0.0 {
            return Err(CoordinateError::InvalidRecord(
                "wcs wcsset_error: Linear transformation matrix is singular".into(),
            ));
        }
        self.linear_transform = transform;
        Ok(self)
    }

    /// Read the live reference and unscaled samples from an in-memory record.
    /// Public record restoration normalizes the tabulated mapping.
    ///
    /// # Errors
    /// Returns an error for missing reference parameters or invalid samples.
    pub fn with_live_reference(mut self, record: &RecordValue) -> Result<Self, CoordinateError> {
        let Some(Value::Record(table)) = record.get("tabular") else {
            return Err(CoordinateError::InvalidRecord(
                "missing spectral table".into(),
            ));
        };
        let [crval, cdelt, crpix] = sample_reference(table)?;
        let pixels = get_required_vec_f64(table, "pixelvalues")?;
        let mut worlds = get_required_vec_f64(table, "worldvalues")?;
        let unit = get_optional_vec_string(table, "units")
            .and_then(|units| units.into_iter().next())
            .unwrap_or_else(|| "Hz".into());
        let to_hz = frequency_unit_scale(&unit).ok_or_else(|| {
            CoordinateError::InvalidRecord(format!("invalid tabular spectral unit {unit:?}"))
        })?;
        let self_hz = self.unit_scale_hz.ok_or_else(|| {
            CoordinateError::InvalidRecord(format!(
                "invalid spectral frequency unit {:?}",
                self.unit
            ))
        })?;
        let scale = to_hz / self_hz;
        for world in &mut worlds {
            *world *= scale;
        }
        TabularCoordinate::validate_samples(&pixels, &worlds)?;
        self.mapping = Self::from_tabular(
            self.frequency_ref,
            pixels,
            worlds,
            crval * scale,
            cdelt * scale,
            crpix,
            self.rest_frequency(),
        )?
        .mapping;
        Ok(self)
    }

    /// Returns the CASA conversion-layer frequency frame, if configured.
    pub fn conversion_frequency_ref(&self) -> Option<FrequencyRef> {
        self.conversion
            .as_ref()
            .map(|conversion| conversion.frequency_ref)
    }

    /// Returns the measures frame of the CASA conversion layer (its epoch,
    /// position and direction), if configured.
    pub fn conversion_frame(&self) -> Option<&MeasFrame> {
        self.conversion.as_ref().map(|conversion| &conversion.frame)
    }

    /// Returns the world-coordinate frame presented by pixel/world conversion.
    pub fn world_frequency_ref(&self) -> FrequencyRef {
        self.conversion_frequency_ref()
            .unwrap_or(self.frequency_ref)
    }

    /// Returns the active rest frequency. New coordinates take this value in
    /// Hz; a coordinate restored from a CASA record retains its stored world
    /// unit, which may differ from Hz (#977).
    pub fn rest_frequency(&self) -> f64 {
        self.rest_frequencies[self.rest_frequency_index]
    }

    /// Sets the rest frequencies the coordinate lists, the first active,
    /// as C++ `setRestFrequencies(frequencies, 0)` does. An empty list
    /// leaves the coordinate as it is. Returns `self` for chaining.
    pub fn with_rest_frequencies(mut self, frequencies: Vec<f64>) -> Self {
        if !frequencies.is_empty() {
            self.rest_frequency_index = 0;
            self.rest_frequencies = frequencies;
        }
        self
    }

    /// Returns every listed rest frequency in the same unit as
    /// [`Self::rest_frequency`] (C++ `restFrequencies()`).
    pub fn rest_frequencies(&self) -> &[f64] {
        &self.rest_frequencies
    }

    /// The Doppler convention used when expressing the spectral grid as velocity.
    pub fn velocity_convention(&self) -> DopplerRef {
        self.velocity_convention
    }

    /// Set the Doppler convention without changing the frequency grid or rest frequency.
    pub fn with_velocity_convention(mut self, convention: DopplerRef) -> Self {
        self.velocity_convention = convention;
        self
    }

    /// Reconstructs a spectral coordinate from a serialized record.
    pub fn from_record(rec: &RecordValue) -> Result<Self, CoordinateError> {
        let undefined_frame;
        let frequency_ref = if let Some(name) =
            get_optional_string(rec, "frequency_ref").or_else(|| get_optional_string(rec, "system"))
        {
            undefined_frame = name.eq_ignore_ascii_case("Undefined");
            parse_frequency_ref_name(&name).ok_or_else(|| {
                CoordinateError::InvalidRecord(format!("invalid spectral frequency_ref: {name}"))
            })?
        } else if let Some(code) = get_optional_i32(rec, "frequency_ref") {
            undefined_frame = code == FrequencyRef::Undefined.casacore_code();
            FrequencyRef::from_casacore_code(code).ok_or_else(|| {
                CoordinateError::InvalidRecord(format!(
                    "invalid spectral frequency_ref code {code}"
                ))
            })?
        } else {
            return Err(CoordinateError::InvalidRecord(
                "missing or invalid frequency_ref".into(),
            ));
        };

        let mut parameter_record = rec;
        let mut lookup_tables = None;
        if let Some(Value::Record(wcs)) = rec.get("wcs") {
            parameter_record = wcs;
        } else if let Some(Value::Record(tabular)) = rec.get("tabular") {
            let pixelvalues = get_optional_vec_f64(tabular, "pixelvalues").unwrap_or_default();
            let worldvalues = get_optional_vec_f64(tabular, "worldvalues").unwrap_or_default();
            if !pixelvalues.is_empty() || !worldvalues.is_empty() {
                lookup_tables = Some((pixelvalues, worldvalues));
            }
            parameter_record = tabular;
        }

        let mut crval = get_required_vec_f64(parameter_record, "crval")?;
        let mut cdelt = get_required_vec_f64(parameter_record, "cdelt")?;
        let mut crpix = get_required_vec_f64(parameter_record, "crpix")?;
        if crval.len() != 1 || cdelt.len() != 1 || crpix.len() != 1 {
            return Err(CoordinateError::InvalidRecord(
                "spectral coordinate expects single-valued crval/cdelt/crpix".into(),
            ));
        }

        let rest_frequency = get_required_f64(rec, "restfreq")?;
        if !rest_frequency.is_finite() || rest_frequency < 0.0 {
            return Err(CoordinateError::InvalidRecord(
                "invalid rest frequency".into(),
            ));
        }
        let axis_unit = get_optional_string(rec, "unit").or_else(|| {
            get_optional_vec_string(parameter_record, "units")
                .and_then(|units| units.into_iter().next())
        });
        let mut coord = if let Some((mut pixel_values, mut world_values)) = lookup_tables {
            // Casacore's nested tabular coordinate is in Hz, while the
            // surrounding spectral coordinate may display another unit.
            let table_unit = get_optional_vec_string(parameter_record, "units")
                .and_then(|units| units.into_iter().next())
                .unwrap_or_else(|| "Hz".into());
            let from = frequency_unit_scale(&table_unit).ok_or_else(|| {
                CoordinateError::InvalidRecord(format!(
                    "invalid tabular spectral unit {table_unit:?}"
                ))
            })?;
            let to = frequency_unit_scale(axis_unit.as_deref().unwrap_or("Hz"))
                .ok_or_else(|| CoordinateError::InvalidRecord("invalid spectral unit".into()))?;
            let factor = from / to;
            if factor != 1.0 {
                for value in &mut world_values {
                    *value *= factor;
                }
            }
            // Validate the stored pixel grid before replacing it with channel numbers.
            TabularCoordinate::validate_samples(&pixel_values, &world_values)?;
            crval[0] = world_values[0];
            crpix[0] = pixel_values[0];
            channel_samples::rebuild_channel_grid(&mut pixel_values, &mut world_values)?;
            // The channel grid sets the increment. Casacore then restores
            // the original table's reference pixel and world value.
            let last = world_values.len() - 1;
            cdelt[0] = (world_values[last] - world_values[0]) / last.max(1) as f64;
            let offset = (world_values[0] - crval[0]) + cdelt[0] * crpix[0];
            if !offset.is_finite() {
                return Err(CoordinateError::InvalidRecord(
                    "spectral tabular offset is non-finite".into(),
                ));
            }
            if offset != 0.0 {
                for world in &mut world_values {
                    *world -= offset;
                }
                if world_values.iter().any(|value| !value.is_finite()) {
                    return Err(CoordinateError::InvalidRecord(
                        "spectral tabular samples are non-finite".into(),
                    ));
                }
            }
            Self::from_tabular(
                frequency_ref,
                pixel_values,
                world_values,
                crval[0],
                cdelt[0],
                crpix[0],
                rest_frequency,
            )?
        } else {
            if rec.get("wcs").is_none() && rec.get("tabular").is_some() {
                let table_unit = get_optional_vec_string(parameter_record, "units")
                    .and_then(|units| units.into_iter().next())
                    .unwrap_or_else(|| "Hz".into());
                if let (Some(from), Some(to)) = (
                    frequency_unit_scale(&table_unit),
                    frequency_unit_scale(axis_unit.as_deref().unwrap_or("Hz")),
                ) {
                    let factor = from / to;
                    if factor != 1.0 {
                        crval[0] *= factor;
                        cdelt[0] *= factor;
                    }
                }
            }
            if !crval[0].is_finite() || !cdelt[0].is_finite() || !crpix[0].is_finite() {
                return Err(CoordinateError::InvalidRecord(
                    "spectral coordinate crval/cdelt/crpix must be finite".into(),
                ));
            }
            let mut result = Self::new(frequency_ref, crval[0], cdelt[0], crpix[0], rest_frequency);
            if let Some(Value::Record(wcs)) = rec.get("wcs")
                && let Some(pc) = get_optional_f64(wcs, "pc")
            {
                result = result.with_linear_transform(pc)?;
            }
            result
        };
        if let Some(convention) = get_optional_i32(rec, "velType")
            .or_else(|| get_optional_i32(rec, "prefVelType"))
            .and_then(DopplerRef::from_casacore_code)
        {
            coord = coord.with_velocity_convention(convention);
        }
        if let Some(name) = get_optional_string(rec, "name").or_else(|| {
            get_optional_vec_string(parameter_record, "axes")
                .and_then(|names| names.into_iter().next())
        }) {
            coord = coord.with_name(name);
        }
        if let Some(unit) = axis_unit {
            coord = coord.with_unit(unit);
        }
        if let Some(conversion) = channel_samples::parse_conversion(rec)? {
            coord = coord.with_conversion(conversion.frequency_ref, conversion.frame);
        }
        coord.undefined_frame = undefined_frame;
        if let Some(code) = get_optional_i32(rec, "nativeType") {
            coord.native_type = SpectralNativeType::from_code(code);
        }
        // C++ `restoreRestFrequencies` clamps the optional list and selects
        // the listed frequency nearest the saved `restfreq` selector.
        if let Some(field) = rec.get("restfreqs") {
            if matches!(field, Value::Array(array) if array.shape().len() != 1) {
                return Err(CoordinateError::InvalidRecord(
                    "invalid rest frequency list".into(),
                ));
            }
            let list = get_optional_vec_f64(rec, "restfreqs").ok_or_else(|| {
                CoordinateError::InvalidRecord("invalid rest frequency list".into())
            })?;
            if list.is_empty() || list.iter().any(|value| !value.is_finite()) {
                return Err(CoordinateError::InvalidRecord(
                    "invalid rest frequency list".into(),
                ));
            }
            coord.rest_frequencies = list.into_iter().map(|value| value.max(0.0)).collect();
            if let Some(index) = closest_rest_frequency(&coord.rest_frequencies, rest_frequency) {
                coord.rest_frequency_index = index;
            }
        }
        Ok(coord)
    }
}

pub(super) fn parse_frequency_ref_name(name: &str) -> Option<FrequencyRef> {
    if name == "LSR" {
        // Older casacore image records used LSR for the kinematic frame.
        Some(FrequencyRef::LSRK)
    } else if name.eq_ignore_ascii_case("Undefined") {
        // CASA `specmode='cubedata'` serializes a valid native-frequency
        // axis with `system="Undefined"`; retain its established handling.
        Some(FrequencyRef::TOPO)
    } else {
        FrequencyRef::from_str(name).ok()
    }
}

impl Coordinate for SpectralCoordinate {
    fn coordinate_type(&self) -> CoordinateType {
        CoordinateType::Spectral
    }

    fn n_pixel_axes(&self) -> usize {
        1
    }

    fn n_world_axes(&self) -> usize {
        1
    }

    fn to_world(&self, pixel: &[f64]) -> Result<Vec<f64>, CoordinateError> {
        if pixel.len() != 1 {
            return Err(CoordinateError::DimensionMismatch {
                expected: 1,
                got: pixel.len(),
            });
        }
        Ok(vec![self.world_at_pixel(pixel[0])?])
    }

    fn to_pixel(&self, world: &[f64]) -> Result<Vec<f64>, CoordinateError> {
        if world.len() != 1 {
            return Err(CoordinateError::DimensionMismatch {
                expected: 1,
                got: world.len(),
            });
        }
        Ok(vec![self.pixel_at_world(world[0])?])
    }

    fn reference_value(&self) -> Vec<f64> {
        vec![match &self.mapping {
            SpectralMapping::Linear { crval, .. } | SpectralMapping::Tabular { crval, .. } => {
                *crval
            }
        }]
    }

    fn reference_pixel(&self) -> Vec<f64> {
        vec![match &self.mapping {
            SpectralMapping::Linear { crpix, .. } | SpectralMapping::Tabular { crpix, .. } => {
                *crpix
            }
        }]
    }

    fn increment(&self) -> Vec<f64> {
        vec![match &self.mapping {
            SpectralMapping::Linear { cdelt, .. } | SpectralMapping::Tabular { cdelt, .. } => {
                *cdelt
            }
        }]
    }

    fn axis_names(&self) -> Vec<String> {
        vec![self.name.clone()]
    }

    fn axis_units(&self) -> Vec<String> {
        vec![self.unit.clone()]
    }
}

impl SpectralCoordinate {
    /// The record's `system`: the frame, or `"Undefined"` for an axis that
    /// declares none.
    fn system_name(&self) -> &'static str {
        if self.undefined_frame {
            "Undefined"
        } else {
            self.frequency_ref.as_str()
        }
    }

    pub(crate) fn to_record(&self) -> RecordValue {
        let mut rec = RecordValue::default();
        rec.upsert("version", Value::Scalar(ScalarValue::Int32(2)));
        rec.upsert(
            "system",
            Value::Scalar(ScalarValue::String(self.system_name().into())),
        );
        rec.upsert(
            "restfreq",
            Value::Scalar(ScalarValue::Float64(self.rest_frequency())),
        );
        rec.upsert(
            "restfreqs",
            Value::Array(ArrayValue::from_f64_vec(self.rest_frequencies.clone())),
        );
        rec.upsert(
            "velType",
            Value::Scalar(ScalarValue::Int32(self.velocity_convention.casacore_code())),
        );
        rec.upsert(
            "nativeType",
            Value::Scalar(ScalarValue::Int32(self.native_type as i32)),
        );
        rec.upsert("velUnit", Value::Scalar(ScalarValue::String("km/s".into())));
        rec.upsert("waveUnit", Value::Scalar(ScalarValue::String("mm".into())));
        rec.upsert(
            "formatUnit",
            Value::Scalar(ScalarValue::String(String::new())),
        );
        rec.upsert(
            "unit",
            Value::Scalar(ScalarValue::String(self.unit.clone())),
        );
        rec.upsert(
            "name",
            Value::Scalar(ScalarValue::String(self.name.clone())),
        );

        match &self.mapping {
            SpectralMapping::Linear {
                crval,
                cdelt,
                crpix,
            } => {
                let mut wcs = RecordValue::default();
                wcs.upsert("crval", Value::Scalar(ScalarValue::Float64(*crval)));
                wcs.upsert("crpix", Value::Scalar(ScalarValue::Float64(*crpix)));
                wcs.upsert("cdelt", Value::Scalar(ScalarValue::Float64(*cdelt)));
                wcs.upsert(
                    "pc",
                    Value::Scalar(ScalarValue::Float64(self.linear_transform)),
                );
                wcs.upsert("ctype", Value::Scalar(ScalarValue::String("FREQ".into())));
                rec.upsert("wcs", Value::Record(wcs));
            }
            SpectralMapping::Tabular {
                pixel_values,
                world_values,
                crval,
                cdelt,
                crpix,
            } => {
                let to_hz = self.unit_scale_hz.unwrap_or(1.0);
                let mut tabular = RecordValue::default();
                tabular.upsert(
                    "crval",
                    Value::Array(ArrayValue::from_f64_vec(vec![*crval * to_hz])),
                );
                tabular.upsert(
                    "cdelt",
                    Value::Array(ArrayValue::from_f64_vec(vec![*cdelt * to_hz])),
                );
                tabular.upsert(
                    "crpix",
                    Value::Array(ArrayValue::from_f64_vec(vec![*crpix])),
                );
                tabular.upsert(
                    "pc",
                    Value::Array(ArrayValue::Float64(
                        ndarray::ArrayD::from_shape_vec(
                            ndarray::IxDyn(&[1, 1]),
                            vec![self.linear_transform],
                        )
                        .expect("1x1 spectral tabular PC matrix"),
                    )),
                );
                tabular.upsert(
                    "axes",
                    Value::Array(ArrayValue::from_string_vec(vec!["Frequency".into()])),
                );
                tabular.upsert(
                    "units",
                    Value::Array(ArrayValue::from_string_vec(vec!["Hz".into()])),
                );
                tabular.upsert(
                    "pixelvalues",
                    Value::Array(ArrayValue::from_f64_vec(pixel_values.clone())),
                );
                tabular.upsert(
                    "worldvalues",
                    Value::Array(ArrayValue::from_f64_vec(
                        world_values
                            .iter()
                            .map(|value| {
                                let world = scaled_world(*value, *crval, self.linear_transform);
                                world * to_hz
                            })
                            .collect(),
                    )),
                );
                rec.upsert("tabular", Value::Record(tabular));
            }
        }

        if let Some(conversion) = &self.conversion
            && let (Some(direction), Some(position), Some(epoch)) = (
                conversion.frame.direction(),
                conversion.frame.position(),
                conversion.frame.epoch(),
            )
        {
            let mut conversion_record = RecordValue::default();
            conversion_record.upsert(
                "system",
                Value::Scalar(ScalarValue::String(
                    conversion.frequency_ref.as_str().into(),
                )),
            );
            conversion_record.upsert("direction", Value::Record(direction_to_record(direction)));
            conversion_record.upsert("position", Value::Record(position_to_record(position)));
            conversion_record.upsert("epoch", Value::Record(epoch_to_record(epoch)));
            rec.upsert("conversion", Value::Record(conversion_record));
        }

        rec
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::MPosition;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::epoch::{EpochRef, MEpoch};
    use casa_core::measures::frequency::MFrequency;

    fn conversion_frame() -> MeasFrame {
        MeasFrame::new()
            .with_direction(MDirection::from_angles(1.0, 0.5, DirectionRef::J2000))
            .with_position(MPosition::new_wgs84(
                -2.1200320498502676,
                0.7123949192959743,
                1021.0,
            ))
            .with_epoch(MEpoch::from_mjd(50_919.14846423176, EpochRef::UTC))
    }

    #[test]
    fn reference_pixel_gives_crval() {
        let coord = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42040575e9);
        let world = coord.to_world(&[0.0]).unwrap();
        assert!((world[0] - 1.4e9).abs() < 1.0);
    }

    #[test]
    fn linear_mapping() {
        let coord = SpectralCoordinate::new(FrequencyRef::TOPO, 1.0e9, 1e6, 100.0, 0.0);
        // 10 channels above reference
        let world = coord.to_world(&[110.0]).unwrap();
        assert!((world[0] - 1.01e9).abs() < 1.0);
    }

    #[test]
    fn singleton_tabular_subimage_writes_the_casa_fits_frequency() {
        let coordinate = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![0.0, 1.0, 2.0, 3.0],
            vec![1.4e9, 1.401e9, 1.4025e9, 1.4043e9],
            1.4e9,
            1e6,
            0.0,
            0.0,
        )
        .unwrap();
        let mut record = coordinate.to_record();
        assert!(SpectralCoordinate::subimage_tabular_record(&mut record, 2, 1).unwrap());
        let cropped = SpectralCoordinate::from_record(&record).unwrap();
        assert_eq!(
            cropped.fits_linearized_axis_hz().unwrap(),
            (0.0, 1.4025e9, 0.0)
        );
    }

    #[test]
    fn roundtrip() {
        let coord = SpectralCoordinate::new(FrequencyRef::BARY, 1.42e9, -500e3, 512.0, 1.42e9);
        let pixel = [600.0];
        let world = coord.to_world(&pixel).unwrap();
        let back = coord.to_pixel(&world).unwrap();
        assert!((back[0] - pixel[0]).abs() < 1e-10);
    }

    #[test]
    fn dimension_mismatch() {
        let coord = SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 0.0);
        assert!(coord.to_world(&[1.0, 2.0]).is_err());
        assert!(coord.to_pixel(&[]).is_err());
    }

    #[test]
    fn trait_methods() {
        let coord = SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 1.42e9);
        assert_eq!(coord.coordinate_type(), CoordinateType::Spectral);
        assert_eq!(coord.n_pixel_axes(), 1);
        assert_eq!(coord.n_world_axes(), 1);
        assert_eq!(coord.axis_names(), vec!["Frequency"]);
        assert_eq!(coord.axis_units(), vec!["Hz"]);
        assert_eq!(coord.frequency_ref(), FrequencyRef::LSRK);
        assert!((coord.rest_frequency() - 1.42e9).abs() < 1.0);
    }

    #[test]
    fn with_unit() {
        let coord =
            SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 0.0).with_unit("GHz");
        assert_eq!(coord.axis_units(), vec!["GHz"]);
    }

    #[test]
    fn with_name() {
        let coord =
            SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 0.0).with_name("Velocity");
        assert_eq!(coord.axis_names(), vec!["Velocity"]);
    }

    /// C++ `setRestFrequencies(list, 0)` makes the first active, and the
    /// record keeps the list (`restfreqs`) beside it (`restfreq`).
    #[test]
    fn rest_frequency_lists_keep_the_first_active_through_the_record() {
        let coord = SpectralCoordinate::new(FrequencyRef::BARY, 1e9, 1e6, 0.0, 1.0e9)
            .with_rest_frequencies(vec![1.42e9, 1.6e9, 1.7e9]);
        assert_eq!(coord.rest_frequency(), 1.42e9);
        assert_eq!(coord.rest_frequencies(), [1.42e9, 1.6e9, 1.7e9]);
        let record = coord.to_record();
        let restored = SpectralCoordinate::from_record(&record).expect("restored");
        assert_eq!(restored.rest_frequency(), 1.42e9);
        assert_eq!(restored.rest_frequencies(), [1.42e9, 1.6e9, 1.7e9]);
        let single = SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 1.42e9);
        assert_eq!(single.rest_frequencies(), [1.42e9]);
        assert_eq!(
            single
                .clone()
                .with_rest_frequencies(Vec::new())
                .rest_frequencies(),
            [1.42e9]
        );
    }

    #[test]
    fn with_conversion_changes_world_frame() {
        let coord = SpectralCoordinate::new(FrequencyRef::LSRD, 1.15022e11, 6.25005e6, 0.0, 1.0)
            .with_conversion(FrequencyRef::LSRK, conversion_frame());
        assert_eq!(coord.frequency_ref(), FrequencyRef::LSRD);
        assert_eq!(coord.conversion_frequency_ref(), Some(FrequencyRef::LSRK));
        assert_eq!(coord.world_frequency_ref(), FrequencyRef::LSRK);
    }

    #[test]
    fn undefined_conversion_record_preserves_native_pixel_world_mapping() {
        let coordinate = SpectralCoordinate::new(FrequencyRef::TOPO, 1.4e9, 1000.0, 1.0, 1.4e9)
            .with_conversion(FrequencyRef::Undefined, conversion_frame());
        let restored = SpectralCoordinate::from_record(&coordinate.to_record()).unwrap();
        assert_eq!(restored.conversion_frequency_ref(), None);
        let world = restored.to_world(&[2.0]).unwrap();
        assert_eq!(world, vec![1_400_001_000.0]);
        assert_eq!(restored.to_pixel(&world).unwrap(), vec![2.0]);
    }

    #[test]
    fn to_record_has_fields() {
        let coord = SpectralCoordinate::new(FrequencyRef::LSRK, 1e9, 1e6, 0.0, 1.42e9);
        let rec = coord.to_record();
        assert!(rec.get("system").is_some());
        assert!(rec.get("restfreq").is_some());
        assert!(rec.get("wcs").is_some());
    }

    #[test]
    fn record_roundtrip() {
        let coord =
            SpectralCoordinate::new(FrequencyRef::BARY, 1.42e9, -5.0e5, 256.0, 1.42040575e9)
                .with_unit("GHz");
        let restored = SpectralCoordinate::from_record(&coord.to_record()).unwrap();

        assert_eq!(restored.frequency_ref(), FrequencyRef::BARY);
        assert_eq!(restored.reference_value(), vec![1.42e9]);
        assert_eq!(restored.reference_pixel(), vec![256.0]);
        assert_eq!(restored.increment(), vec![-5.0e5]);
        assert!((restored.rest_frequency() - 1.42040575e9).abs() < 1.0);
        assert_eq!(restored.axis_units(), vec!["GHz"]);
    }

    #[test]
    fn tabular_record_roundtrip() {
        let coord = SpectralCoordinate::from_tabular(
            FrequencyRef::TOPO,
            vec![0.0, 1.0, 3.0, 4.0],
            vec![1.41e9, 1.4105e9, 1.412e9, 1.413e9],
            1.41e9,
            5.0e5,
            0.0,
            1.42040575e9,
        )
        .unwrap()
        .with_name("Frequency")
        .with_unit("Hz");

        let world = coord.to_world(&[2.0]).unwrap();
        assert!((world[0] - 1.41125e9).abs() < 1.0);
        let back = coord.to_pixel(&world).unwrap();
        assert!((back[0] - 2.0).abs() < 1e-10);

        let restored = SpectralCoordinate::from_record(&coord.to_record()).unwrap();
        assert_eq!(restored.frequency_ref(), FrequencyRef::TOPO);
        assert_eq!(restored.axis_names(), vec!["Frequency"]);
        assert_eq!(restored.axis_units(), vec!["Hz"]);
        assert_eq!(restored.reference_value(), vec![1.41e9]);
        assert_eq!(restored.reference_pixel(), vec![0.0]);
        // Casacore rebuilds spectral tables on consecutive channels.
        assert_eq!(restored.increment(), vec![1.0e6]);
        let restored_world = restored.to_world(&[2.0]).unwrap();
        assert!((restored_world[0] - 1.412e9).abs() < 1.0);
    }

    #[test]
    fn conversion_record_roundtrip_applies_measure_frame_conversion() {
        let frame = conversion_frame();
        let coord =
            SpectralCoordinate::new(FrequencyRef::LSRD, 1.15022e11, 6.25005e6, 0.0, 1.152712e11)
                .with_conversion(FrequencyRef::LSRK, frame.clone());

        let native = 1.15022e11 + 2.0 * 6.25005e6;
        let expected = MFrequency::new(native, FrequencyRef::LSRD)
            .convert_to(FrequencyRef::LSRK, &frame)
            .unwrap()
            .hz();

        let world = coord.to_world(&[2.0]).unwrap();
        assert!((world[0] - expected).abs() < 1.0);

        let back = coord.to_pixel(&world).unwrap();
        assert!((back[0] - 2.0).abs() < 1e-10);

        let restored = SpectralCoordinate::from_record(&coord.to_record()).unwrap();
        assert_eq!(restored.frequency_ref(), FrequencyRef::LSRD);
        assert_eq!(
            restored.conversion_frequency_ref(),
            Some(FrequencyRef::LSRK)
        );
        let restored_world = restored.to_world(&[2.0]).unwrap();
        assert!((restored_world[0] - expected).abs() < 1.0);
    }

    #[test]
    fn from_record_parses_casa_style_tabular_lookup_tables() {
        let tabular = RecordValue::new(vec![
            casa_core::RecordField::new(
                "crval",
                Value::Array(ArrayValue::from_f64_vec(vec![1.41e9])),
            ),
            casa_core::RecordField::new("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0]))),
            casa_core::RecordField::new(
                "cdelt",
                Value::Array(ArrayValue::from_f64_vec(vec![5.0e5])),
            ),
            casa_core::RecordField::new(
                "axes",
                Value::Array(ArrayValue::from_string_vec(vec!["Frequency".into()])),
            ),
            casa_core::RecordField::new(
                "units",
                Value::Array(ArrayValue::from_string_vec(vec!["Hz".into()])),
            ),
            casa_core::RecordField::new(
                "pixelvalues",
                Value::Array(ArrayValue::from_f64_vec(vec![0.0, 1.0, 3.0, 4.0])),
            ),
            casa_core::RecordField::new(
                "worldvalues",
                Value::Array(ArrayValue::from_f64_vec(vec![
                    1.41e9, 1.4105e9, 1.412e9, 1.413e9,
                ])),
            ),
        ]);
        let record = RecordValue::new(vec![
            casa_core::RecordField::new(
                "system",
                Value::Scalar(ScalarValue::String("TOPO".into())),
            ),
            casa_core::RecordField::new(
                "restfreq",
                Value::Scalar(ScalarValue::Float64(1.42040575e9)),
            ),
            casa_core::RecordField::new("tabular", Value::Record(tabular)),
        ]);

        let coord = SpectralCoordinate::from_record(&record).unwrap();
        assert_eq!(coord.frequency_ref(), FrequencyRef::TOPO);
        assert_eq!(coord.axis_names(), vec!["Frequency"]);
        assert_eq!(coord.axis_units(), vec!["Hz"]);
        assert_eq!(coord.reference_value(), vec![1.41e9]);
        assert_eq!(coord.reference_pixel(), vec![0.0]);
        assert_eq!(coord.increment(), vec![1.0e6]);
        let world = coord.to_world(&[2.0]).unwrap();
        assert!((world[0] - 1.412e9).abs() < 1.0);
        let pixel = coord.to_pixel(&[1.412e9]).unwrap();
        assert!((pixel[0] - 2.0).abs() < 1e-10);
    }

    #[test]
    fn restored_spectral_samples_follow_logical_order_and_need_distinct_endpoints() {
        let restore = |mut worlds: ndarray::Array1<f64>| {
            let mut record = SpectralCoordinate::from_channel_frequencies(
                FrequencyRef::LSRK,
                vec![1420e6, 1442e6, 1450e6],
                1420e6,
            )
            .unwrap()
            .to_record();
            let Some(Value::Record(table)) = record.get_mut("tabular") else {
                panic!("expected a spectral table");
            };
            worlds.invert_axis(ndarray::Axis(0));
            table.upsert(
                "worldvalues",
                Value::Array(ArrayValue::Float64(worlds.into_dyn())),
            );
            SpectralCoordinate::from_record(&record)
        };
        let axis = restore(ndarray::array![1420e6, 1442e6, 1450e6]).unwrap();
        assert_eq!(axis.world_frequency_hz(0.5).unwrap(), 1446e6);
        assert!(matches!(
            restore(ndarray::array![1450e6, 1442e6, 1450e6]),
            Err(CoordinateError::InvalidRecord(_))
        ));
    }

    #[test]
    fn spectral_restore_uses_evaluated_samples_before_resetting_the_reference() {
        let axis = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![2.0, 0.0, 5.0],
            vec![1410e6, 1420e6, 1430e6],
            1410e6,
            20e6 / 3.0,
            2.0,
            1420e6,
        )
        .unwrap();
        let restored = SpectralCoordinate::from_record(&axis.to_record()).unwrap();
        // Pixel 2 evaluates on [0, 5] at 1424 MHz, giving a 3 MHz
        // increment over two channels before restoring the reference.
        assert_eq!(restored.increment(), [3e6]);
        assert_eq!(restored.reference_pixel(), [2.0]);
        assert_eq!(restored.reference_value(), [1410e6]);
        assert_eq!(restored.world_frequency_hz(0.5).unwrap(), 1402e6);
    }

    #[test]
    fn one_entry_casa_tabular_coordinate_round_trips_as_constant() {
        let axis = SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            vec![2.0],
            vec![1.25e9],
            1.25e9,
            0.0,
            2.0,
            1.4e9,
        )
        .unwrap();
        let read = SpectralCoordinate::from_record(&axis.to_record()).unwrap();
        assert_eq!(read.reference_pixel(), [2.0]);
        assert_eq!(read.increment(), [0.0]);
        assert_eq!(read.to_world(&[-7.0]).unwrap(), [1.25e9]);
        assert_eq!(read.to_pixel(&[1.4e9]).unwrap(), [0.0]);
    }

    #[test]
    fn restores_legacy_casa_lsr_system_as_lsrk() {
        let axis = SpectralCoordinate::new(FrequencyRef::LSRK, 1.415e9, 1.0e6, 2.0, 1.42e9);
        let mut record = axis.to_record();
        record.upsert("system", Value::Scalar(ScalarValue::String("LSR".into())));

        let restored = SpectralCoordinate::from_record(&record).unwrap();
        assert_eq!(restored.frequency_ref(), FrequencyRef::LSRK);
        assert_eq!(restored.to_world(&[3.0]).unwrap(), [1.416e9]);
        assert_eq!(restored.to_record(), axis.to_record());
    }

    #[test]
    fn from_record_accepts_casa_cubedata_undefined_system() {
        let wcs = RecordValue::new(vec![
            casa_core::RecordField::new(
                "crval",
                Value::Array(ArrayValue::from_f64_vec(vec![6.66740920955153e9])),
            ),
            casa_core::RecordField::new("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0]))),
            casa_core::RecordField::new(
                "cdelt",
                Value::Array(ArrayValue::from_f64_vec(vec![976.5625])),
            ),
            casa_core::RecordField::new(
                "ctype",
                Value::Array(ArrayValue::from_string_vec(vec!["FREQ".into()])),
            ),
        ]);
        let record = RecordValue::new(vec![
            casa_core::RecordField::new(
                "system",
                Value::Scalar(ScalarValue::String("Undefined".into())),
            ),
            casa_core::RecordField::new(
                "restfreq",
                Value::Scalar(ScalarValue::Float64(6.668518e9)),
            ),
            casa_core::RecordField::new(
                "name",
                Value::Scalar(ScalarValue::String("Frequency".into())),
            ),
            casa_core::RecordField::new("unit", Value::Scalar(ScalarValue::String("Hz".into()))),
            casa_core::RecordField::new("wcs", Value::Record(wcs)),
        ]);

        let coord = SpectralCoordinate::from_record(&record).unwrap();
        assert_eq!(coord.frequency_ref(), FrequencyRef::TOPO);
        assert_eq!(coord.axis_names(), vec!["Frequency"]);
        // The axis keeps declaring no frame when written back.
        assert!(coord.has_undefined_frame());
        assert!(matches!(
            coord.to_record().get("system"),
            Some(Value::Scalar(ScalarValue::String(system))) if system == "Undefined"
        ));
        let mut numeric = record.clone();
        numeric.remove("system");
        numeric.upsert("frequency_ref", Value::Scalar(ScalarValue::Int32(64)));
        let numeric = SpectralCoordinate::from_record(&numeric).unwrap();
        assert_eq!(numeric.frequency_ref(), FrequencyRef::Undefined);
        assert!(numeric.has_undefined_frame());
        assert!(matches!(
            numeric.to_record().get("system"),
            Some(Value::Scalar(ScalarValue::String(system))) if system == "Undefined"
        ));
        let explicit = SpectralCoordinate::new(FrequencyRef::Undefined, 1.0e9, 1.0e6, 0.0, 0.0);
        assert!(explicit.has_undefined_frame());
        let tabulated = SpectralCoordinate::from_tabular(
            FrequencyRef::Undefined,
            vec![0.0, 1.0],
            vec![1.0e9, 1.1e9],
            1.0e9,
            1.0e6,
            0.0,
            0.0,
        )
        .unwrap();
        assert!(tabulated.has_undefined_frame());
        let declared = SpectralCoordinate::new(FrequencyRef::TOPO, 1.0e9, 1.0e6, 0.0, 0.0);
        assert!(!declared.has_undefined_frame());
        assert!(matches!(
            declared.with_undefined_frame().to_record().get("system"),
            Some(Value::Scalar(ScalarValue::String(system))) if system == "Undefined"
        ));
    }
}
