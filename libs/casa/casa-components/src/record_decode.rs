// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read the embedded component records used by CASA's virtual sky model.

use std::borrow::Cow;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::{direction_from_record, frequency_from_record, frequency_to_record};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use num_complex::Complex64;

use crate::component::SkyComponent;
use crate::component_type::{Polarisation, ShapeType, SpectralType};
use crate::error::ComponentError;
use crate::flux::Flux;
use crate::list::ComponentList;
use crate::shape::{ComponentShape, DirectionError};
use crate::spectrum::{FREQUENCY_DIM, SpectralKind, SpectralModel};

impl ComponentList {
    /// Decode the `nelements` and `componentN` records written by CASA's
    /// `ComponentList::toRecord` and stored in virtual models.
    ///
    /// # Errors
    /// Missing fields or component values that CASA's model cannot represent.
    pub fn from_record(record: &RecordValue) -> Result<Self, ComponentError> {
        Self::decode_record(record, component)
    }

    /// Decode a supplied component list using the defaults of CASA `cl.fromrecord`.
    ///
    /// # Errors
    /// A supplied component field is malformed or cannot be represented.
    pub fn from_import_record(record: &RecordValue) -> Result<Self, ComponentError> {
        let reference =
            MDirection::from_angles(0., std::f64::consts::FRAC_PI_2, DirectionRef::J2000);
        let default = SkyComponent::new(
            Flux::stokes_jy(1., 0., 0., 0.),
            ComponentShape::point(reference),
            SpectralModel::new(
                MFrequency::new(1e9, FrequencyRef::LSRK),
                SpectralKind::Constant,
            ),
        )
        .to_record()?;
        Self::decode_record(record, |input| import_component(input, &default))
    }

    fn decode_record(
        record: &RecordValue,
        decode: impl Fn(&RecordValue) -> Result<SkyComponent, ComponentError>,
    ) -> Result<Self, ComponentError> {
        let count = match record.get("nelements") {
            Some(Value::Scalar(ScalarValue::Int32(count))) => usize::try_from(*count).ok(),
            Some(Value::Scalar(ScalarValue::Int64(count))) => usize::try_from(*count).ok(),
            Some(Value::Scalar(ScalarValue::UInt32(count))) => usize::try_from(*count).ok(),
            _ => None,
        }
        .ok_or_else(|| invalid("nelements"))?;
        let mut list = Self::new();
        for index in 0..count {
            list.push(decode(subrecord(record, &format!("component{index}"))?)?);
        }
        Ok(list)
    }
}

fn import_component(
    input: &RecordValue,
    default: &RecordValue,
) -> Result<SkyComponent, ComponentError> {
    let mut record = input.clone();
    for name in ["flux", "shape", "spectrum"] {
        if record.get(name).is_none() {
            record.upsert(
                name,
                default.get(name).expect("default component field").clone(),
            );
        }
    }
    let Some(Value::Record(flux)) = record.get_mut("flux") else {
        return Err(invalid("flux"));
    };
    let basis = match flux.get("polarisation") {
        Some(_) => Polarisation::parse_casa(string(flux, "polarisation")?)?,
        None => {
            flux.upsert(
                "polarisation",
                Value::Scalar(ScalarValue::String("Stokes".into())),
            );
            Polarisation::Stokes
        }
    };
    let flux_value = flux.get("value").ok_or_else(|| invalid("flux.value"))?;
    let scalar = match flux_value {
        Value::Array(ArrayValue::Float64(values)) if values.len() == 1 => {
            values.iter().next().copied()
        }
        Value::Array(ArrayValue::Float32(values)) if values.len() == 1 => {
            values.iter().next().map(|&v| f64::from(v))
        }
        Value::Array(ArrayValue::Int32(values)) if values.len() == 1 => {
            values.iter().next().map(|&v| f64::from(v))
        }
        _ => number(flux, "value").ok(),
    };
    if basis == Polarisation::Stokes
        && let Some(intensity) = scalar
    {
        flux.upsert(
            "value",
            Value::Array(ArrayValue::from_f64_vec(vec![intensity, 0., 0., 0.])),
        );
    }
    if let Some(error) = flux.get("error") {
        let valid_type = matches!(error, Value::Array(ArrayValue::Complex64(_)))
            || (basis == Polarisation::Stokes
                && matches!(error, Value::Array(ArrayValue::Float64(_))));
        if !valid_type || complex_values(Some(error)).is_none() {
            return Err(invalid("flux.error"));
        }
    }
    let Some(Value::Record(shape)) = record.get_mut("shape") else {
        return Err(invalid("shape"));
    };
    if shape.get("direction").is_none() {
        shape.upsert(
            "direction",
            subrecord(default, "shape")?
                .get("direction")
                .expect("default direction")
                .clone(),
        );
    }
    let Some(Value::Record(spectrum)) = record.get_mut("spectrum") else {
        return Err(invalid("spectrum"));
    };
    if spectrum.get("frequency").is_none() {
        spectrum.upsert(
            "frequency",
            subrecord(default, "spectrum")?
                .get("frequency")
                .expect("default frequency")
                .clone(),
        );
    }
    component(&record)
}

impl SkyComponent {
    /// Decode a complete CASA component record, including its flux basis,
    /// shape and direction errors, spectrum, label and optional parameters.
    ///
    /// This reads the records produced by [`Self::to_record`]. Tool-specific
    /// defaults and diagnostics belong to the calling tool.
    ///
    /// # Errors
    /// Missing fields or values the component model cannot represent.
    pub fn from_record(record: &RecordValue) -> Result<Self, ComponentError> {
        component(record)
    }
}

fn component(record: &RecordValue) -> Result<SkyComponent, ComponentError> {
    let flux = subrecord(record, "flux")?;
    let values = complex_values(flux.get("value")).ok_or_else(|| invalid("flux.value"))?;
    let basis = Polarisation::parse_casa(string(flux, "polarisation")?)?;
    let mut flux_model = Flux::new(values, string(flux, "unit")?, basis)?;
    if let Some(error) = flux.get("error") {
        let errors = complex_values(Some(error)).ok_or_else(|| invalid("flux.error"))?;
        flux_model.set_errors(errors);
    }
    let mut component = SkyComponent::new(
        flux_model,
        shape(subrecord(record, "shape")?)?,
        spectrum(subrecord(record, "spectrum")?)?,
    );
    if record.get("label").is_some() {
        component = component.with_label(string(record, "label")?);
    }
    if let Some(parameters) = record.get("optionalParameters") {
        let Value::Array(ArrayValue::Float64(parameters)) = parameters else {
            return Err(invalid("optionalParameters"));
        };
        component = component.with_optional_parameters(parameters.iter().copied().collect());
    }
    Ok(component)
}

fn shape(record: &RecordValue) -> Result<ComponentShape, ComponentError> {
    let shape_type = ShapeType::parse_casa(string(record, "type")?)?;
    let direction_record = subrecord(record, "direction")?;
    let direction =
        direction_from_record(direction_record).map_err(|error| invalid(error.to_string()))?;
    let radians = Unit::new("rad").expect("rad is a unit");
    let angle = |name| {
        quantity(subrecord(record, name)?)?
            .get_value_in(&radians)
            .map_err(|error| invalid(error.to_string()))
    };
    let error_angle = |name| {
        let value = angle(name)?;
        if !value.is_finite() || value < 0.0 {
            return Err(invalid(name));
        }
        Ok(value)
    };
    let mut shape = if shape_type == ShapeType::Point {
        ComponentShape::point(direction)
    } else {
        let axes = [
            angle("majoraxis")?,
            angle("minoraxis")?,
            angle("positionangle")?,
        ];
        let names = ["majoraxiserror", "minoraxiserror", "positionangleerror"];
        let errors = names.map(|name| {
            if record.get(name).is_some() {
                error_angle(name)
            } else {
                Ok(0.0)
            }
        });
        let [major, minor, position] = errors;
        ComponentShape::from_parameters(
            shape_type,
            direction,
            &axes,
            Some(&[major?, minor?, position?]),
        )?
    };
    if direction_record.get("error").is_some() {
        let error = subrecord(direction_record, "error")?;
        shape.set_direction_error(DirectionError::new(
            quantity(subrecord(error, "latitude")?)?,
            quantity(subrecord(error, "longitude")?)?,
        )?);
    }
    Ok(shape)
}

fn spectrum(record: &RecordValue) -> Result<SpectralModel, ComponentError> {
    let frequency_record = subrecord(record, "frequency")?;
    let mut frequency =
        frequency_from_record(frequency_record).map_err(|error| invalid(error.to_string()))?;
    let spectral_type = SpectralType::parse_casa(string(record, "type")?)?;
    let (prepared, tabular_frequency) =
        validate_and_prepare_spectral_record(spectral_type, record, frequency_record)?;
    let mut kind = SpectralKind::casa_default(spectral_type);
    crate::table::apply_spectral_record(&mut kind, &prepared)?;
    if let Some(tabular_frequency) = tabular_frequency {
        frequency = tabular_frequency;
    }
    let mut model = SpectralModel::new(frequency, kind);
    let unit = string(subrecord(frequency_record, "m0")?, "unit")?;
    let unit = Unit::new(unit).map_err(|error| invalid(error.to_string()))?;
    if unit.val().dim == FREQUENCY_DIM {
        model.set_frequency_unit(unit)?;
    }
    Ok(model)
}

/// Strictly validate required and optional spectral record fields before
/// applying them, and coerce `Int64`/`UInt32` scalars to `Float64` when needed
/// so `table::apply_spectral_record` never silently falls back to defaults.
fn validate_and_prepare_spectral_record<'a>(
    spectral_type: SpectralType,
    record: &'a RecordValue,
    frequency_record: &RecordValue,
) -> Result<(Cow<'a, RecordValue>, Option<MFrequency>), ComponentError> {
    let mut owned: Option<RecordValue> = None;
    let mut set_field = |name: &str, value: Value| {
        owned
            .get_or_insert_with(|| record.clone())
            .upsert(name, value);
    };
    if spectral_type != SpectralType::Constant && needs_measure_coercion(frequency_record) {
        set_field(
            "frequency",
            Value::Scalar(ScalarValue::String("current".into())),
        );
    }
    let tabular_frequency = match spectral_type {
        SpectralType::Constant => None,
        SpectralType::SpectralIndex => {
            let index = number(record, "index")?;
            if is_wide_int(record.get("index")) {
                set_field("index", Value::Scalar(ScalarValue::Float64(index)));
            }
            if let Some(stokes) = record.get("stokesindex")
                && !matches!(real_array_len(stokes), Some(1 | 4))
            {
                return Err(invalid("stokesindex"));
            }
            if record.get("error").is_some() {
                let error = number(record, "error")?;
                if is_wide_int(record.get("error")) {
                    set_field("error", Value::Scalar(ScalarValue::Float64(error)));
                }
            }
            None
        }
        SpectralType::PowerLogPolynomial => {
            let len = record
                .get("coeffs")
                .and_then(real_array_len)
                .ok_or_else(|| invalid("coeffs"))?;
            if let Some(error) = record.get("error")
                && real_array_len(error) != Some(len)
            {
                return Err(invalid("error"));
            }
            None
        }
        SpectralType::Tabular => {
            let freq_ref = subrecord(record, "freqRef")?;
            let frame = frequency_from_record(freq_ref)
                .map_err(|error| invalid(error.to_string()))?
                .refer();
            if needs_measure_coercion(freq_ref) {
                set_field(
                    "freqRef",
                    Value::Record(frequency_to_record(&MFrequency::new(0.0, frame))),
                );
            }
            for required in ["tabFreqVal", "ival"] {
                if record.get(required).and_then(real_array_len).is_none() {
                    return Err(invalid(required));
                }
            }
            for optional in ["qval", "uval", "vval"] {
                if let Some(column) = record.get(optional)
                    && real_array_len(column).is_none()
                {
                    return Err(invalid(optional));
                }
            }
            let hz = finite_number(record, "referenceFreq")?;
            for bound in ["minFreq", "maxFreq"] {
                let value = finite_number(record, bound)?;
                if is_wide_int(record.get(bound)) {
                    set_field(bound, Value::Scalar(ScalarValue::Float64(value)));
                }
            }
            Some(MFrequency::new(hz, frame))
        }
    };
    Ok((
        owned.map_or(Cow::Borrowed(record), Cow::Owned),
        tabular_frequency,
    ))
}

fn is_wide_int(value: Option<&Value>) -> bool {
    matches!(
        value,
        Some(Value::Scalar(
            ScalarValue::Int64(_) | ScalarValue::UInt32(_)
        ))
    )
}

fn needs_measure_coercion(measure: &RecordValue) -> bool {
    if measure.get("offset").is_some() {
        return true;
    }
    let m0_value = match measure.get("m0") {
        Some(Value::Record(m0)) => m0.get("value"),
        _ => None,
    };
    !matches!(
        m0_value,
        Some(Value::Scalar(
            ScalarValue::Float64(_) | ScalarValue::Float32(_) | ScalarValue::Int32(_)
        ))
    )
}

fn real_array_len(value: &Value) -> Option<usize> {
    match value {
        Value::Array(ArrayValue::Float64(values)) => Some(values.len()),
        Value::Array(ArrayValue::Float32(values)) => Some(values.len()),
        Value::Array(ArrayValue::Int32(values)) => Some(values.len()),
        _ => None,
    }
}

fn subrecord<'a>(record: &'a RecordValue, name: &str) -> Result<&'a RecordValue, ComponentError> {
    match record.get(name) {
        Some(Value::Record(value)) => Ok(value),
        _ => Err(invalid(name)),
    }
}

fn string<'a>(record: &'a RecordValue, name: &str) -> Result<&'a str, ComponentError> {
    match record.get(name) {
        Some(Value::Scalar(ScalarValue::String(value))) => Ok(value),
        _ => Err(invalid(name)),
    }
}

fn number(record: &RecordValue, name: &str) -> Result<f64, ComponentError> {
    match record.get(name) {
        Some(Value::Scalar(ScalarValue::Float64(value))) => Ok(*value),
        Some(Value::Scalar(ScalarValue::Float32(value))) => Ok(f64::from(*value)),
        Some(Value::Scalar(ScalarValue::Int32(value))) => Ok(f64::from(*value)),
        Some(Value::Scalar(ScalarValue::Int64(value))) => Ok(*value as f64),
        Some(Value::Scalar(ScalarValue::UInt32(value))) => Ok(f64::from(*value)),
        _ => Err(invalid(name)),
    }
}

fn finite_number(record: &RecordValue, name: &str) -> Result<f64, ComponentError> {
    let value = number(record, name)?;
    if !value.is_finite() {
        return Err(invalid(name));
    }
    Ok(value)
}

fn quantity(record: &RecordValue) -> Result<Quantity, ComponentError> {
    Quantity::new(number(record, "value")?, string(record, "unit")?)
        .map_err(|error| invalid(error.to_string()))
}

fn collect_four(mut iter: impl Iterator<Item = Complex64>) -> [Complex64; 4] {
    std::array::from_fn(|_| iter.next().expect("4 values"))
}

fn complex_values(value: Option<&Value>) -> Option<[Complex64; 4]> {
    match value? {
        Value::Array(ArrayValue::Float64(values)) if values.len() == 4 => {
            Some(collect_four(values.iter().map(|&v| Complex64::new(v, 0.0))))
        }
        Value::Array(ArrayValue::Float32(values)) if values.len() == 4 => Some(collect_four(
            values.iter().map(|&v| Complex64::new(f64::from(v), 0.0)),
        )),
        Value::Array(ArrayValue::Complex64(values)) if values.len() == 4 => {
            Some(collect_four(values.iter().copied()))
        }
        Value::Array(ArrayValue::Complex32(values)) if values.len() == 4 => Some(collect_four(
            values
                .iter()
                .map(|v| Complex64::new(f64::from(v.re), f64::from(v.im))),
        )),
        _ => None,
    }
}

fn invalid(field: impl Into<String>) -> ComponentError {
    ComponentError::Record(field.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Ellipse, EllipseErrors, PowerLogPolynomial, ShapeKind, SpectralIndex, TabularSpectrum,
    };
    use casa_core::RecordField;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};

    #[test]
    fn component_record_frequency_honors_its_unit() {
        let mut model = SpectralModel::new(
            MFrequency::new(1.5e9, FrequencyRef::LSRK),
            SpectralKind::Constant,
        );
        model.set_frequency_unit(Unit::new("GHz").unwrap()).unwrap();
        let original = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000)),
            model,
        );
        let decoded = SkyComponent::from_record(&original.to_record().unwrap()).unwrap();
        assert_eq!(decoded.spectrum().reference_frequency().hz(), 1.5e9);
    }

    #[test]
    fn resolves_component_record_offsets_like_casa_6_7_6_14() {
        let component = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(MDirection::from_angles(
                10_f64.to_radians(),
                20_f64.to_radians(),
                DirectionRef::J2000,
            )),
            SpectralModel::new(
                MFrequency::new(1.4e9, FrequencyRef::LSRK),
                SpectralKind::Constant,
            ),
        );
        let mut record = component.to_record().unwrap();
        let Value::Record(shape) = record.get_mut("shape").unwrap() else {
            unreachable!()
        };
        let Value::Record(direction) = shape.get_mut("direction").unwrap() else {
            unreachable!()
        };
        direction.push(RecordField::new(
            "offset",
            Value::Record(casa_core::measures::direction_to_record(
                &MDirection::from_angles(
                    1_f64.to_radians(),
                    2_f64.to_radians(),
                    DirectionRef::J2000,
                ),
            )),
        ));
        let Value::Record(spectrum) = record.get_mut("spectrum").unwrap() else {
            unreachable!()
        };
        let Value::Record(frequency) = spectrum.get_mut("frequency").unwrap() else {
            unreachable!()
        };
        frequency.push(RecordField::new(
            "offset",
            Value::Record(casa_core::measures::frequency_to_record(&MFrequency::new(
                1e9,
                FrequencyRef::LSRK,
            ))),
        ));
        let decoded = SkyComponent::from_record(&record).unwrap();
        // Independent CASA cl.add(record), rename/done/open values, preserved
        // in the Python componentlist offset fixture.
        let (longitude, latitude) = decoded.shape().reference_direction().as_angles();
        assert!((longitude - 0.093_570_138_597_165_76).abs() < 1e-15);
        assert!((latitude - 0.192_564_780_043_098_24).abs() < 1e-15);
        assert_eq!(decoded.spectrum().reference_frequency().hz(), 2.4e9);
    }

    #[test]
    fn rejects_malformed_optional_and_shape_error_fields() {
        let base = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::new(
                MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
                ShapeKind::Gaussian {
                    axes: Ellipse::new(2.0e-4, 1.0e-4, 0.1).unwrap(),
                    errors: EllipseErrors::default(),
                },
            )
            .unwrap(),
            SpectralModel::constant(MFrequency::new(1.4e9, FrequencyRef::LSRK)),
        )
        .to_record()
        .unwrap();

        // Malformed flux.error
        let mut bad = base.clone();
        if let Some(Value::Record(flux)) = bad.get_mut("flux") {
            flux.upsert("error", Value::Scalar(ScalarValue::String("bad".into())));
        }
        assert!(SkyComponent::from_record(&bad).is_err());

        // Malformed label
        let mut bad = base.clone();
        bad.upsert("label", Value::Scalar(ScalarValue::Int32(7)));
        assert!(SkyComponent::from_record(&bad).is_err());

        // Malformed optionalParameters
        let mut bad = base.clone();
        bad.upsert(
            "optionalParameters",
            Value::Scalar(ScalarValue::String("bad".into())),
        );
        assert!(SkyComponent::from_record(&bad).is_err());

        // Malformed direction.error (non-record)
        let mut bad = base.clone();
        if let Some(Value::Record(shape)) = bad.get_mut("shape")
            && let Some(Value::Record(dir)) = shape.get_mut("direction")
        {
            dir.upsert("error", Value::Scalar(ScalarValue::Int32(3)));
        }
        assert!(SkyComponent::from_record(&bad).is_err());

        // Negative or non-finite shape axis error
        for bad_err in [-1.0e-5, f64::NAN, f64::INFINITY] {
            let mut bad = base.clone();
            if let Some(Value::Record(shape)) = bad.get_mut("shape")
                && let Some(Value::Record(err)) = shape.get_mut("majoraxiserror")
            {
                err.upsert("value", Value::Scalar(ScalarValue::Float64(bad_err)));
            }
            assert!(SkyComponent::from_record(&bad).is_err(), "err={bad_err}");
        }
    }

    #[test]
    fn rejects_missing_or_malformed_spectral_fields_and_preserves_int64_frequencies() {
        let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        // SpectralIndex missing index, bad error, wrong stokesindex length
        let si_rec = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(dir.clone()),
            SpectralModel::new(
                MFrequency::new(3.0e9, FrequencyRef::LSRK),
                SpectralKind::SpectralIndex(SpectralIndex::new(-0.7)),
            ),
        )
        .to_record()
        .unwrap();

        let mut missing_index = si_rec.clone();
        if let Some(Value::Record(spec)) = missing_index.get_mut("spectrum") {
            spec.remove("index");
        }
        assert!(SkyComponent::from_record(&missing_index).is_err());

        let mut bad_stokes = si_rec.clone();
        if let Some(Value::Record(spec)) = bad_stokes.get_mut("spectrum") {
            spec.upsert(
                "stokesindex",
                Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0])),
            );
        }
        assert!(SkyComponent::from_record(&bad_stokes).is_err());

        let mut bad_err = si_rec.clone();
        if let Some(Value::Record(spec)) = bad_err.get_mut("spectrum") {
            spec.upsert("error", Value::Scalar(ScalarValue::String("bad".into())));
        }
        assert!(SkyComponent::from_record(&bad_err).is_err());

        // Int64 frequency > i32::MAX (e.g. 3 GHz in Hz from JSON) must NOT drop index!
        let mut int64_freq = si_rec.clone();
        if let Some(Value::Record(spec)) = int64_freq.get_mut("spectrum")
            && let Some(Value::Record(freq)) = spec.get_mut("frequency")
            && let Some(Value::Record(m0)) = freq.get_mut("m0")
        {
            m0.upsert("unit", Value::Scalar(ScalarValue::String("Hz".into())));
            m0.upsert("value", Value::Scalar(ScalarValue::Int64(3_000_000_000)));
        }
        let decoded = SkyComponent::from_record(&int64_freq).unwrap();
        assert_eq!(decoded.spectrum().reference_frequency().hz(), 3.0e9);
        assert_eq!(decoded.spectrum().parameters(), vec![-0.7]);

        // PowerLogPolynomial missing coeffs and mismatched error length
        let plp_rec = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(dir.clone()),
            SpectralModel::new(
                MFrequency::new(1.4e9, FrequencyRef::LSRK),
                SpectralKind::PowerLogPolynomial(PowerLogPolynomial::new(vec![-0.5, 0.1])),
            ),
        )
        .to_record()
        .unwrap();
        let mut no_coeffs = plp_rec.clone();
        if let Some(Value::Record(spec)) = no_coeffs.get_mut("spectrum") {
            spec.remove("coeffs");
        }
        assert!(SkyComponent::from_record(&no_coeffs).is_err());

        let mut bad_plp_err = plp_rec;
        if let Some(Value::Record(spec)) = bad_plp_err.get_mut("spectrum") {
            spec.upsert("error", Value::Array(ArrayValue::from_f64_vec(vec![0.1])));
        }
        assert!(SkyComponent::from_record(&bad_plp_err).is_err());

        // Tabular missing tabFreqVal / malformed qval / non-finite referenceFreq
        let tab_rec = SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(dir),
            SpectralModel::new(
                MFrequency::new(1.4e9, FrequencyRef::LSRK),
                SpectralKind::Tabular(
                    TabularSpectrum::new(
                        FrequencyRef::LSRK,
                        vec![1.0e9, 2.0e9],
                        vec![[1.0, 0.0, 0.0, 0.0], [2.0, 0.0, 0.0, 0.0]],
                    )
                    .unwrap(),
                ),
            ),
        )
        .to_record()
        .unwrap();
        let mut no_freqs = tab_rec.clone();
        if let Some(Value::Record(spec)) = no_freqs.get_mut("spectrum") {
            spec.remove("tabFreqVal");
        }
        assert!(SkyComponent::from_record(&no_freqs).is_err());

        let mut bad_qval = tab_rec.clone();
        if let Some(Value::Record(spec)) = bad_qval.get_mut("spectrum") {
            spec.upsert("qval", Value::Scalar(ScalarValue::String("bad".into())));
        }
        assert!(SkyComponent::from_record(&bad_qval).is_err());

        let mut nan_ref = tab_rec;
        if let Some(Value::Record(spec)) = nan_ref.get_mut("spectrum") {
            spec.upsert(
                "referenceFreq",
                Value::Scalar(ScalarValue::Float64(f64::NAN)),
            );
        }
        assert!(SkyComponent::from_record(&nan_ref).is_err());
    }
}
