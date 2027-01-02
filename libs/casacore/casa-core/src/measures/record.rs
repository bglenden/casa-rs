// SPDX-License-Identifier: LGPL-3.0-or-later
//! Record serialization for measures, compatible with C++ `MeasureHolder`.
//!
//! C++ casacore stores measures in `TableRecord` values with a specific field
//! layout. This module provides `to_record` / `from_record` functions that
//! produce and consume [`RecordValue`] in the same format, ensuring
//! interoperability with C++ tables.
//!
//! A scalar spectral measure has string fields `type` and `refer` and one
//! quantity record `m0` with a numeric `value` and a string `unit`. An empty
//! unit denotes a dimensionless Doppler value. It cannot be omitted.
//!
//! ## MEpoch record format
//!
//! ```text
//! type:  "epoch"
//! refer: "UTC"          (EpochRef::as_str())
//! m0:    { value: <f64>, unit: "d" }
//! ```
//!
//! ## MPosition record format
//!
//! ```text
//! type:  "position"
//! refer: "ITRF"
//! m0:    { value: <lon_rad>, unit: "rad" }
//! m1:    { value: <lat_rad>, unit: "rad" }
//! m2:    { value: <radius_m>, unit: "m" }
//! ```
//!
//! WGS84 records use geodetic longitude, latitude and height. The reader
//! also accepts a leading length or three Cartesian components.

use std::cell::Cell;

use crate::quanta::registry::{UnitState, global_registry};
use crate::quanta::{Quantity, Unit, UnitVal};
use crate::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};

use super::direction::{DirectionRef, MDirection};
use super::doppler::MDoppler;
use super::epoch::{EpochRef, MEpoch, MjdHighPrec};
use super::error::MeasureError;
use super::frequency::{C_M_PER_S, MFrequency};
use super::position::{MPosition, PositionComponents, PositionRef};
use super::radial_velocity::MRadialVelocity;

/// Creates a quantity-like sub-record `{ value: <v>, unit: <u> }`.
fn quantity_record(value: f64, unit: &str) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("value", Value::Scalar(ScalarValue::Float64(value))),
        RecordField::new("unit", Value::Scalar(ScalarValue::String(unit.to_owned()))),
    ])
}

/// Extracts an f64 from a quantity sub-record.
fn extract_quantity_value(rec: &RecordValue) -> Result<f64, MeasureError> {
    match rec.get("value") {
        Some(Value::Scalar(ScalarValue::Float64(v))) => Ok(*v),
        Some(Value::Scalar(ScalarValue::Float32(v))) => Ok(f64::from(*v)),
        Some(Value::Scalar(ScalarValue::Int64(v))) => Ok(*v as f64),
        Some(Value::Scalar(ScalarValue::Int32(v))) => Ok(f64::from(*v)),
        Some(Value::Scalar(ScalarValue::Int16(v))) => Ok(f64::from(*v)),
        Some(Value::Scalar(ScalarValue::UInt32(v))) => Ok(f64::from(*v)),
        Some(Value::Scalar(ScalarValue::UInt16(v))) => Ok(f64::from(*v)),
        Some(Value::Scalar(ScalarValue::UInt8(v))) => Ok(f64::from(*v)),
        _ => Err(MeasureError::InvalidRecord {
            reason: "quantity sub-record missing 'value' field".to_owned(),
        }),
    }
}

/// Extracts a string field from a record.
fn extract_string<'a>(rec: &'a RecordValue, field: &str) -> Result<&'a str, MeasureError> {
    match rec.get(field) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s),
        _ => Err(MeasureError::InvalidRecord {
            reason: format!("missing or non-string field '{field}'"),
        }),
    }
}

/// Extracts a sub-record from a record field.
fn extract_sub_record<'a>(
    rec: &'a RecordValue,
    field: &str,
) -> Result<&'a RecordValue, MeasureError> {
    match rec.get(field) {
        Some(Value::Record(r)) => Ok(r),
        _ => Err(MeasureError::InvalidRecord {
            reason: format!("missing or non-record field '{field}'"),
        }),
    }
}

// ---------------------------------------------------------------------------
// MEpoch
// ---------------------------------------------------------------------------

/// Serializes an [`MEpoch`] to a [`RecordValue`] compatible with C++ `MeasureHolder`.
pub fn epoch_to_record(epoch: &MEpoch) -> RecordValue {
    let code = epoch.refer().casacore_name();
    let refer = if epoch.is_razing() {
        format!("R_{code}")
    } else {
        code.into()
    };
    let mut record = RecordValue::new(vec![
        RecordField::new(
            "type",
            Value::Scalar(ScalarValue::String("epoch".to_owned())),
        ),
        RecordField::new("refer", Value::Scalar(ScalarValue::String(refer))),
        RecordField::new(
            "m0",
            Value::Record(quantity_record(epoch.value().as_mjd(), "d")),
        ),
    ]);
    if let Some(offset) = epoch.offset() {
        record.push(RecordField::new(
            "offset",
            Value::Record(epoch_to_record(offset)),
        ));
    }
    record
}

/// Deserializes an [`MEpoch`] from a [`RecordValue`] in C++ `MeasureHolder` format.
pub fn epoch_from_record(rec: &RecordValue) -> Result<MEpoch, MeasureError> {
    read_epoch_record(rec, 0)
}

/// Guard against cyclic or excessively nested measure offset chains.
const MAX_OFFSET_DEPTH: usize = 128;

fn read_epoch_record(rec: &RecordValue, depth: usize) -> Result<MEpoch, MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "epoch offsets are too deeply nested".into(),
        });
    }
    let type_str = extract_string(rec, "type")?;
    if !type_str.eq_ignore_ascii_case("epoch") {
        return Err(MeasureError::InvalidRecord {
            reason: format!("expected type 'epoch', got '{type_str}'"),
        });
    }

    let refer_str = extract_string(rec, "refer")?;
    let base = refer_str
        .strip_prefix("R_")
        .or_else(|| refer_str.strip_prefix("r_"));
    let refer: EpochRef = base.unwrap_or(refer_str).parse()?;

    let epoch = MEpoch::new(epoch_record_value(rec)?, refer).with_razing(base.is_some());
    match rec.get("offset") {
        Some(Value::Record(offset)) => Ok(epoch.with_offset(read_epoch_record(offset, depth + 1)?)),
        Some(_) => Err(MeasureError::InvalidRecord {
            reason: "epoch offset must be a measure record".into(),
        }),
        None => Ok(epoch),
    }
}

fn epoch_record_value(rec: &RecordValue) -> Result<MjdHighPrec, MeasureError> {
    let mut length = None;
    let mut day = 0.0;
    let mut fraction = 0.0;
    for key in ["m0", "m1", "m2"] {
        let Some(Value::Record(component)) = rec.get(key) else {
            break;
        };
        let (value, count) = match component.get("value") {
            Some(Value::Array(ArrayValue::Float64(array))) => (array.first().copied(), array.len()),
            Some(Value::Array(ArrayValue::Float32(array))) => {
                (array.first().copied().map(f64::from), array.len())
            }
            _ => (Some(extract_quantity_value(component)?), 1),
        };
        if length.is_some_and(|previous| previous != count) {
            return Err(MeasureError::InvalidRecord {
                reason: format!("Illegal number of values in MeasureHolder {key}"),
            });
        }
        length = Some(count);
        let value = value.ok_or_else(|| MeasureError::InvalidRecord {
            reason: format!("empty epoch quantity {key}"),
        })?;
        let unit = match component.get("unit") {
            Some(_) => extract_string(component, "unit")?,
            None => "d",
        };
        let quantity = Quantity::new(value, unit).map_err(|error| MeasureError::InvalidRecord {
            reason: error.to_string(),
        })?;
        let days = MEpoch::from_quantity(&quantity, EpochRef::UTC)?.value();
        day += days.day();
        fraction += days.frac();
    }
    Ok(MjdHighPrec::new(day, fraction))
}

// ---------------------------------------------------------------------------
// MPosition
// ---------------------------------------------------------------------------

fn position_record_fields(refer: PositionRef, [v0, v1, v2]: [f64; 3]) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new(
            "type",
            Value::Scalar(ScalarValue::String("position".to_owned())),
        ),
        RecordField::new(
            "refer",
            Value::Scalar(ScalarValue::String(refer.as_str().to_owned())),
        ),
        RecordField::new("m0", Value::Record(quantity_record(v0, "rad"))),
        RecordField::new("m1", Value::Record(quantity_record(v1, "rad"))),
        RecordField::new("m2", Value::Record(quantity_record(v2, "m"))),
    ])
}

fn position_node_to_record(refer: PositionRef, components: PositionComponents) -> RecordValue {
    match (refer, components) {
        (PositionRef::ITRF, PositionComponents::Cartesian([x, y, z])) => {
            position_to_record(&MPosition::new_itrf(x, y, z))
        }
        (PositionRef::WGS84, PositionComponents::Cartesian(xyz)) => {
            position_to_record(&MPosition::from_wgs84_vector(xyz))
        }
        (_, PositionComponents::Spherical(values)) => position_record_fields(refer, values),
    }
}

/// Serializes an [`MPosition`] to a [`RecordValue`] compatible with C++ `MeasureHolder`.
///
/// C++ `MVPosition::getRecordValue()` always stores positions in geocentric
/// spherical form (lon, lat, radius) for ITRF. For WGS84, we store the
/// geodetic coordinates (lon, lat, height) as-is.
pub fn position_to_record(pos: &MPosition) -> RecordValue {
    let values = match pos.refer() {
        PositionRef::ITRF => pos.as_spherical().into(),
        PositionRef::WGS84 => pos.values(),
    };
    position_record_fields(pos.refer(), values)
}

/// Deserializes an [`MPosition`] from a [`RecordValue`] in C++ `MeasureHolder` format.
///
/// Three lengths are Cartesian components. Two angles and a length, in
/// either order, are spherical coordinates in the declared frame. Nested
/// `offset` origins are resolved from the innermost reference outward,
/// converted into the parent reference as an `MVPosition` vector, and added
/// as 3D Cartesian vectors, matching casacore's `MeasConvert`. Keep the
/// returned record from [`position_from_record_preserving_offset`] when
/// serializing relative records.
pub fn position_from_record(rec: &RecordValue) -> Result<MPosition, MeasureError> {
    position_from_record_inner(rec, false).map(|(position, _)| position)
}

/// Deserializes an [`MPosition`] and, when `rec` carries an `offset`, returns
/// a canonicalized copy of `rec` preserving every level's reference frame,
/// components (in `rad`, `rad`, `m`), and nested `offset`.
///
/// Returns `None` for the retained record on ordinary absolute records so the
/// common path performs no extra allocation.
pub fn position_from_record_preserving_offset(
    rec: &RecordValue,
) -> Result<(MPosition, Option<RecordValue>), MeasureError> {
    position_from_record_inner(rec, true)
}

fn position_from_record_inner(
    rec: &RecordValue,
    keep_record: bool,
) -> Result<(MPosition, Option<RecordValue>), MeasureError> {
    use PositionComponents::{Cartesian, Spherical};

    if rec.get("offset").is_some() {
        let (refer, vector, record) = resolve_position_record(rec, 0, keep_record)?;
        let position = match refer {
            PositionRef::ITRF => MPosition::new_itrf(vector[0], vector[1], vector[2]),
            PositionRef::WGS84 => MPosition::from_wgs84_vector(vector),
        };
        return Ok((position, record));
    }
    let (refer, components) = position_components(rec)?;
    let position = match (refer, components) {
        (PositionRef::ITRF, Cartesian([x, y, z])) => MPosition::new_itrf(x, y, z),
        (PositionRef::ITRF, Spherical([lon, lat, radius])) => {
            let [x, y, z] = spherical_vector(lon, lat, radius);
            MPosition::new_itrf(x, y, z)
        }
        (PositionRef::WGS84, Spherical([lon, lat, height])) => {
            // The native representation stores the signed height directly.
            MPosition::new_wgs84(lon, lat, height)
        }
        (PositionRef::WGS84, Cartesian(vector)) => MPosition::from_wgs84_vector(vector),
    };
    Ok((position, None))
}

fn spherical_vector(lon: f64, lat: f64, scale: f64) -> [f64; 3] {
    let (sin_lat, cos_lat) = lat.sin_cos();
    let (sin_lon, cos_lon) = lon.sin_cos();
    [
        scale * cos_lat * cos_lon,
        scale * cos_lat * sin_lon,
        scale * sin_lat,
    ]
}

fn convert_position_vector(
    from: PositionRef,
    vector: [f64; 3],
    to: PositionRef,
) -> Result<[f64; 3], MeasureError> {
    match (from, to) {
        (PositionRef::WGS84, PositionRef::ITRF) => {
            Ok(MPosition::from_wgs84_vector(vector).as_itrf())
        }
        (PositionRef::ITRF, PositionRef::WGS84) => {
            let [lon, lat, height] = MPosition::new_itrf(vector[0], vector[1], vector[2])
                .convert_to(PositionRef::WGS84)?
                .values();
            Ok(spherical_vector(
                lon,
                lat,
                super::position::encode_position_length(height),
            ))
        }
        _ => Ok(vector),
    }
}

// Keep the common absolute path free of a separate tuple return and call.
#[inline(always)]
fn position_components(
    rec: &RecordValue,
) -> Result<(PositionRef, PositionComponents), MeasureError> {
    let type_str = extract_string(rec, "type")?;
    if !type_str.eq_ignore_ascii_case("position") {
        return Err(MeasureError::InvalidRecord {
            reason: format!("expected type 'position', got '{type_str}'"),
        });
    }

    let refer = extract_string(rec, "refer")?.parse()?;
    let component = |key| scalar_quantity(extract_sub_record(rec, key)?);
    let values = [component("m0")?, component("m1")?, component("m2")?];
    let components = PositionComponents::from_quantities(&values).ok_or_else(|| {
        MeasureError::InvalidRecord {
            reason: "expected three lengths, or a length before or after two angles".into(),
        }
    })?;
    Ok((refer, components))
}

// Match MeasConvert.tcc + MCPosition.cc + MVPosition.cc: resolve the origin
// recursively in its own frame, convert that MVPosition vector into the
// parent's frame, and sum the raw 3D Cartesian vectors.
fn resolve_position_record(
    rec: &RecordValue,
    depth: usize,
    keep_record: bool,
) -> Result<(PositionRef, [f64; 3], Option<RecordValue>), MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "position offsets are too deeply nested".into(),
        });
    }
    let (refer, components) = position_components(rec)?;
    let mut vector = match components {
        PositionComponents::Cartesian(xyz) => xyz,
        PositionComponents::Spherical([lon, lat, length]) => {
            spherical_vector(lon, lat, super::position::encode_position_length(length))
        }
    };
    let mut record = keep_record.then(|| position_node_to_record(refer, components));
    match rec.get("offset") {
        None => Ok((refer, vector, record)),
        Some(Value::Record(origin)) => {
            let (origin_ref, origin_vec, origin_record) =
                resolve_position_record(origin, depth + 1, keep_record)?;
            let origin_in_refer = if origin_ref == refer {
                origin_vec
            } else {
                convert_position_vector(origin_ref, origin_vec, refer)?
            };
            for (component, delta) in vector.iter_mut().zip(origin_in_refer) {
                *component += delta;
            }
            if let (Some(record), Some(origin_record)) = (&mut record, origin_record) {
                record.push(RecordField::new("offset", Value::Record(origin_record)));
            }
            Ok((refer, vector, record))
        }
        Some(_) => Err(MeasureError::InvalidRecord {
            reason: "position offset must be a record".into(),
        }),
    }
}

// ---------------------------------------------------------------------------
// MDirection
// ---------------------------------------------------------------------------

/// Serializes an [`MDirection`] to a [`RecordValue`] compatible with C++ `MeasureHolder`.
///
/// Format: `{ type: "direction", refer: "J2000", m0: { value: lon_rad, unit: "rad" }, m1: { value: lat_rad, unit: "rad" } }`
pub fn direction_to_record(dir: &MDirection) -> RecordValue {
    let (lon, lat) = dir.as_angles();
    RecordValue::new(vec![
        RecordField::new(
            "type",
            Value::Scalar(ScalarValue::String("direction".to_owned())),
        ),
        RecordField::new(
            "refer",
            Value::Scalar(ScalarValue::String(dir.refer().as_str().to_owned())),
        ),
        RecordField::new("m0", Value::Record(quantity_record(lon, "rad"))),
        RecordField::new("m1", Value::Record(quantity_record(lat, "rad"))),
    ])
}

/// Read two angles or three dimensionless direction cosines, then recursively
/// add any offset in the parent frame. Frame-dependent offset conversions
/// return an error here because no frame is available.
pub fn direction_from_record(rec: &RecordValue) -> Result<MDirection, MeasureError> {
    read_direction_record(rec, 0)
}

fn read_direction_record(rec: &RecordValue, depth: usize) -> Result<MDirection, MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "direction offsets are too deeply nested".into(),
        });
    }
    let type_str = extract_string(rec, "type")?;
    if !type_str.eq_ignore_ascii_case("direction") {
        return Err(MeasureError::InvalidRecord {
            reason: format!("expected type 'direction', got '{type_str}'"),
        });
    }

    let refer_str = extract_string(rec, "refer")?;
    let refer: DirectionRef = refer_str.parse()?;

    let direction = direction_components(rec, refer)?;
    if let Some(offset) = rec.get("offset") {
        let Value::Record(offset) = offset else {
            return Err(MeasureError::InvalidRecord {
                reason: "direction offset must be a record".into(),
            });
        };
        let offset = read_direction_record(offset, depth + 1)?
            .convert_to(refer, &super::MeasFrame::new())?;
        let a = direction.cosines();
        let b = offset.cosines();
        // MVDirection::adjust() maps a zero-norm sum (exact antipodes) to [0, 0, 1].
        let mut sum = std::array::from_fn(|i| a[i] + b[i]);
        if sum.iter().all(|v| v * v == 0.0) {
            sum[2] = 1.0;
        }
        return Ok(MDirection::from_cosines(sum, refer));
    }
    Ok(direction)
}

fn direction_components(
    rec: &RecordValue,
    refer: DirectionRef,
) -> Result<MDirection, MeasureError> {
    let x = scalar_quantity(extract_sub_record(rec, "m0")?)?;
    let y = scalar_quantity(extract_sub_record(rec, "m1")?)?;
    let z = match rec.get("m2") {
        Some(Value::Record(component)) => Some(scalar_quantity(component)?),
        _ => None,
    };
    if let Some(z) = &z
        && [&x, &y, z]
            .iter()
            .all(|q| q.unit().val().dim.is_dimensionless())
    {
        // MVDirection::putValue uses raw components. Its adjust() sets z
        // to one for a zero norm, including underflow of the squared norm.
        let mut xyz = [x.value(), y.value(), z.value()];
        if xyz.iter().all(|v| v * v == 0.0) {
            xyz[2] = 1.0;
        }
        return Ok(MDirection::from_cosines(xyz, refer));
    }

    // A third angle is checked but does not affect longitude or latitude.
    let rad = Unit::new("rad").expect("rad");
    let angle = |q: &Quantity| {
        q.get_value_in(&rad)
            .map_err(|error| MeasureError::InvalidRecord {
                reason: error.to_string(),
            })
    };
    if let Some(z) = z {
        angle(&z)?;
    }
    Ok(MDirection::from_angles(angle(&x)?, angle(&y)?, refer))
}

// ---------------------------------------------------------------------------
// Scalar spectral measures
// ---------------------------------------------------------------------------

fn spectral_record(kind: &str, refer: &str, value: f64, unit: &str) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("type", ScalarValue::String(kind.to_owned()).into()),
        RecordField::new("refer", ScalarValue::String(refer.to_owned()).into()),
        RecordField::new("m0", quantity_record(value, unit).into()),
    ])
}

fn spectral_m0<'a, R: std::str::FromStr<Err = MeasureError>>(
    rec: &'a RecordValue,
    kind: &str,
) -> Result<(R, &'a RecordValue), MeasureError> {
    let actual = extract_string(rec, "type")?;
    if !actual.eq_ignore_ascii_case(kind) {
        return Err(MeasureError::InvalidRecord {
            reason: format!("expected type '{kind}', got '{actual}'"),
        });
    }
    let refer = extract_string(rec, "refer")?.parse()?;
    let m0 = extract_sub_record(rec, "m0")?;
    // MeasureHolder reads consecutive quantity records. These measures take one.
    if matches!(rec.get("m1"), Some(Value::Record(_))) {
        return Err(MeasureError::InvalidRecord {
            reason: format!("{kind} takes only one quantity"),
        });
    }
    Ok((refer, m0))
}

/// Serializes an [`MFrequency`] in Hz in C++ `MeasureHolder` format.
pub fn frequency_to_record(freq: &MFrequency) -> RecordValue {
    spectral_record("frequency", freq.refer().as_str(), freq.hz(), "Hz")
}

/// Deserialize a frequency-like quantity and recursively add any offset in
/// its parent frame. Conversions requiring an unavailable frame return an error.
pub fn frequency_from_record(rec: &RecordValue) -> Result<MFrequency, MeasureError> {
    read_frequency_record(rec, 0)
}

fn read_frequency_record(rec: &RecordValue, depth: usize) -> Result<MFrequency, MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "frequency offsets are too deeply nested".into(),
        });
    }
    let (refer, m0) = spectral_m0(rec, "frequency")?;
    let quantity = scalar_quantity(m0)?;
    let mut hz = crate::quanta::casacore::frequency_hz(&quantity).ok_or_else(|| {
        MeasureError::InvalidRecord {
            reason: "frequency quantity has incompatible units".into(),
        }
    })?;
    if let Some(offset) = rec.get("offset") {
        let Value::Record(offset) = offset else {
            return Err(MeasureError::InvalidRecord {
                reason: "frequency offset must be a record".into(),
            });
        };
        hz += read_frequency_record(offset, depth + 1)?
            .convert_to(refer, &super::MeasFrame::new())?
            .hz();
    }
    Ok(MFrequency::new(hz, refer))
}

// Repeated velocity records otherwise lock the unit cache for every scalar.
// Keep two fixed-size entries per thread. User and FITS definitions can
// change the meaning of a unit, so match the registry state before reuse.
fn velocity_unit(name: &str) -> Result<UnitVal, MeasureError> {
    thread_local! {
        static MS: Cell<Option<(UnitState, UnitVal)>> = const { Cell::new(None) };
        static KMS: Cell<Option<(UnitState, UnitVal)>> = const { Cell::new(None) };
    }
    let parse = || {
        Unit::new(name)
            .map(|unit| *unit.val())
            .map_err(|error| MeasureError::InvalidRecord {
                reason: error.to_string(),
            })
    };
    let slot = match name {
        "m/s" => &MS,
        "km/s" => &KMS,
        _ => return parse(),
    };
    let state = global_registry().unit_state();
    if let Some((previous, unit)) = slot.get()
        && previous == state
    {
        return Ok(unit);
    }
    let unit = parse()?;
    slot.set(Some((state, unit)));
    Ok(unit)
}

fn velocity_value(m0: &RecordValue, doppler: bool) -> Result<f64, MeasureError> {
    let value = extract_quantity_value(m0)?;
    let name = extract_string(m0, "unit")?;
    if doppler && name.is_empty() {
        return Ok(value);
    }
    let unit = velocity_unit(name)?;
    if doppler && unit.dim.is_dimensionless() {
        return Ok(value * unit.factor);
    }
    if !unit.conformant(&(UnitVal::LENGTH / UnitVal::TIME)) {
        return Err(MeasureError::InvalidRecord {
            reason: format!("expected velocity, got unit '{name}'"),
        });
    }
    let scale = unit.factor;
    Ok(value * if doppler { scale / C_M_PER_S } else { scale })
}

/// Serializes an [`MDoppler`] as a dimensionless value in its own convention.
pub fn doppler_to_record(doppler: &MDoppler) -> RecordValue {
    spectral_record("doppler", doppler.refer().as_str(), doppler.value(), "")
}

/// Reads a dimensionless Doppler value or a velocity in the given convention,
/// recursively converting and adding any `offset` in the parent convention.
/// C++ `MVDoppler::makeD` scales velocity units by the speed of light.
pub fn doppler_from_record(rec: &RecordValue) -> Result<MDoppler, MeasureError> {
    read_doppler_record(rec, 0)
}

fn read_doppler_record(rec: &RecordValue, depth: usize) -> Result<MDoppler, MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "doppler offsets are too deeply nested".into(),
        });
    }
    let (refer, m0) = spectral_m0(rec, "doppler")?;
    let mut value = velocity_value(m0, true)?;
    if let Some(offset) = rec.get("offset") {
        let Value::Record(offset) = offset else {
            return Err(MeasureError::InvalidRecord {
                reason: "doppler offset must be a record".into(),
            });
        };
        let offset = read_doppler_record(offset, depth + 1)?;
        value += if offset.refer() == refer {
            offset.value()
        } else {
            offset.convert_to(refer, &super::MeasFrame::new())?.value()
        };
    }
    Ok(MDoppler::new(value, refer))
}

/// Serializes an [`MRadialVelocity`] in m/s in C++ `MeasureHolder` format.
pub fn radial_velocity_to_record(rv: &MRadialVelocity) -> RecordValue {
    spectral_record("radialvelocity", rv.refer().as_str(), rv.ms(), "m/s")
}

/// Reads a radial velocity in any velocity unit, converting to m/s and
/// recursively adding any same-frame `offset` linearly (matching casacore's
/// `MeasConvert`). Cross-frame offsets return
/// [`MeasureError::MissingFrameData`] because no frame is available; use
/// [`radial_velocity_from_record_in_frame`] when context is supplied.
pub fn radial_velocity_from_record(rec: &RecordValue) -> Result<MRadialVelocity, MeasureError> {
    read_radial_velocity_record(rec, None, 0)
}

/// Reads a radial velocity like [`radial_velocity_from_record`], converting
/// cross-frame `offset` records using `frame`. Fails with
/// [`MeasureError::MissingFrameData`] if `frame` lacks a required direction,
/// epoch or position.
pub fn radial_velocity_from_record_in_frame(
    rec: &RecordValue,
    frame: &super::MeasFrame,
) -> Result<MRadialVelocity, MeasureError> {
    read_radial_velocity_record(rec, Some(frame), 0)
}

fn read_radial_velocity_record(
    rec: &RecordValue,
    frame: Option<&super::MeasFrame>,
    depth: usize,
) -> Result<MRadialVelocity, MeasureError> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MeasureError::InvalidRecord {
            reason: "radialvelocity offsets are too deeply nested".into(),
        });
    }
    let (refer, m0) = spectral_m0(rec, "radialvelocity")?;
    let mut ms = velocity_value(m0, false)?;
    if let Some(offset) = rec.get("offset") {
        let Value::Record(offset) = offset else {
            return Err(MeasureError::InvalidRecord {
                reason: "radialvelocity offset must be a record".into(),
            });
        };
        let offset = read_radial_velocity_record(offset, frame, depth + 1)?;
        ms += if offset.refer() == refer {
            offset.ms()
        } else {
            let empty;
            let context = match frame {
                Some(frame) => frame,
                None => {
                    empty = super::MeasFrame::new();
                    &empty
                }
            };
            offset.convert_to(refer, context)?.ms()
        };
    }
    Ok(MRadialVelocity::new(ms, refer))
}

fn scalar_quantity(record: &RecordValue) -> Result<Quantity, MeasureError> {
    Quantity::new(
        extract_quantity_value(record)?,
        extract_string(record, "unit")?,
    )
    .map_err(|error| MeasureError::InvalidRecord {
        reason: error.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direction_record_converts_literal_degrees_and_offsets() {
        let literal = |lon, lat| {
            RecordValue::new(vec![
                RecordField::new(
                    "type",
                    Value::Scalar(ScalarValue::String("direction".into())),
                ),
                RecordField::new("refer", Value::Scalar(ScalarValue::String("J2000".into()))),
                RecordField::new("m0", Value::Record(quantity_record(lon, "deg"))),
                RecordField::new("m1", Value::Record(quantity_record(lat, "deg"))),
            ])
        };
        let mut record = literal(10.0, 20.0);
        let direction = direction_from_record(&record).unwrap();
        assert!((direction.longitude_rad() - 10_f64.to_radians()).abs() < 1e-14);
        assert!((direction.latitude_rad() - 20_f64.to_radians()).abs() < 1e-14);
        record.push(RecordField::new("offset", Value::Record(literal(1.0, 2.0))));
        let direction = direction_from_record(&record).unwrap();
        // CASA 6.7.6.14: normalize the sum of the two unit vectors.
        assert!((direction.longitude_rad() - 0.09357013859716576).abs() < 1e-14);
        assert!((direction.latitude_rad() - 0.19256478004309824).abs() < 1e-14);
    }

    #[test]
    fn direction_record_normalizes_raw_cosines_before_offsets() {
        let mut record = RecordValue::new(vec![
            RecordField::new("type", ScalarValue::String("direction".into()).into()),
            RecordField::new("refer", ScalarValue::String("J2000".into()).into()),
            RecordField::new("m0", quantity_record(3.0, "%").into()),
            RecordField::new("m1", quantity_record(4.0, "").into()),
            RecordField::new("m2", quantity_record(0.0, "").into()),
        ]);
        // MVDirection uses the unscaled numbers even with a percent unit.
        let direction = direction_from_record(&record).unwrap();
        assert_eq!(direction.cosines(), [0.6, 0.8, 0.0]);
        record.upsert("m0", quantity_record(1e-200, "").into());
        record.upsert("m1", quantity_record(0.0, "").into());
        assert_eq!(direction_from_record(&record).unwrap().cosines()[2], 1.0);
        record.upsert("m0", quantity_record(0.0, "").into());
        assert_eq!(
            direction_from_record(&record).unwrap().cosines(),
            [0.0, 0.0, 1.0]
        );
        record.upsert("offset", direction_to_record(&direction).into());
        let shifted = direction_from_record(&record).unwrap();
        assert!((shifted.latitude_rad() - std::f64::consts::FRAC_PI_4).abs() < 1e-14);
    }

    #[test]
    fn direction_record_validates_the_third_quantity() {
        let direction = MDirection::from_angles(0.4, 0.2, DirectionRef::J2000);
        let mut record = direction_to_record(&direction);
        record.upsert("m2", quantity_record(1.0, "").into());
        assert!(direction_from_record(&record).is_err());
        record.upsert("m2", quantity_record(1.0, "deg").into());
        assert!((direction_from_record(&record).unwrap().latitude_rad() - 0.2).abs() < 1e-14);
    }

    #[test]
    fn epoch_record_roundtrip() {
        let epoch = MEpoch::from_mjd(51544.5, EpochRef::UTC);
        let rec = epoch_to_record(&epoch);
        let decoded = epoch_from_record(&rec).unwrap();

        assert_eq!(decoded.refer(), EpochRef::UTC);
        assert!((decoded.value().as_mjd() - 51544.5).abs() < 1e-12);
    }

    #[test]
    fn epoch_record_field_names() {
        let epoch = MEpoch::from_mjd(51544.5, EpochRef::TAI);
        let rec = epoch_to_record(&epoch);

        assert_eq!(
            rec.get("type"),
            Some(&Value::Scalar(ScalarValue::String("epoch".to_owned())))
        );
        assert_eq!(
            rec.get("refer"),
            Some(&Value::Scalar(ScalarValue::String("TAI".to_owned())))
        );
        assert!(rec.get("m0").is_some());
    }

    #[test]
    fn epoch_record_keeps_the_reference_and_offset() {
        let offset = MEpoch::from_mjd(60_000.25, EpochRef::TT);
        let epoch = MEpoch::from_mjd(0.125, EpochRef::TT).with_offset(offset);
        let record = epoch_to_record(&epoch);
        let restored = epoch_from_record(&record).unwrap();
        let absolute = restored
            .convert_to(EpochRef::TT, &crate::measures::MeasFrame::new())
            .unwrap();
        assert_eq!(absolute.value(), MjdHighPrec::new(60_000.0, 0.375));
        assert_eq!(
            record.get("refer"),
            Some(&Value::Scalar(ScalarValue::String("TDT".into())))
        );
        let razed = epoch_to_record(&epoch.with_razing(true));
        let restored = epoch_from_record(&razed).unwrap();
        assert!(restored.is_razing());
        assert!(restored.offset().is_some());
    }

    #[test]
    fn position_record_normalizes_height_units() {
        let mut rec = position_to_record(&MPosition::new_wgs84(0.1, 0.3, 0.));
        rec.upsert("m2", super::quantity_record(2., "km").into());
        assert_eq!(position_from_record(&rec).unwrap().values()[2], 2000.);
        rec.upsert("m2", super::quantity_record(2., "s").into());
        assert!(position_from_record(&rec).is_err());
    }

    #[test]
    fn position_record_distinguishes_lengths_and_angles() {
        let mut rec = position_to_record(&MPosition::new_itrf(0.0, 0.0, 0.0));
        let mut set = |values: [(f64, &str); 3]| {
            for (key, (value, unit)) in ["m0", "m1", "m2"].into_iter().zip(values) {
                rec.upsert(key, super::quantity_record(value, unit).into());
            }
            position_from_record(&rec)
        };
        let cartesian = set([(3.5, "km"), (-42., "m"), (120., "cm")]).unwrap();
        assert_eq!(cartesian.values(), [3500., -42., 1.2]);
        let spherical = set([(6.4, "Mm"), (90., "deg"), (0., "rad")]).unwrap();
        assert!(spherical.values()[0].abs() < 1e-8);
        assert_eq!(spherical.values()[1..], [6_400_000., 0.]);
        assert!(set([(1., "m"), (2., "m"), (3., "deg")]).is_err());
        assert!(set([(1., "rad"), (2., "m"), (3., "deg")]).is_err());
    }

    #[test]
    fn position_record_adds_an_itrf_origin_as_a_vector() {
        let mut rec = position_to_record(&MPosition::new_itrf(6_371_000., 0., 0.));
        let offset = position_to_record(&MPosition::new_itrf(0., 1000., 0.));
        rec.upsert("offset", Value::Record(offset));
        assert_eq!(
            position_from_record(&rec).unwrap().values(),
            [6_371_000., 1000., 0.]
        );
        // CASA 6.7.6.14: WGS84(0, 0, -89 m) -> ITRF(6378048, 0, 0), summed with 6371000 m.
        let geodetic = position_to_record(&MPosition::new_wgs84(0., 0., -89.));
        rec.upsert("offset", Value::Record(geodetic));
        let (resolved, retained) = position_from_record_preserving_offset(&rec).unwrap();
        assert_eq!(resolved.refer(), PositionRef::ITRF);
        let [x, y, z] = resolved.values();
        assert!((x - 12_749_048.).abs() < 1e-6, "x={x}");
        assert_eq!([y, z], [0., 0.]);
        assert!(retained.unwrap().get("offset").is_some());
    }

    #[test]
    fn position_record_roundtrip() {
        let pos = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
        let rec = position_to_record(&pos);
        let decoded = position_from_record(&rec).unwrap();

        assert_eq!(decoded.refer(), PositionRef::ITRF);
        let orig = pos.values();
        let dec = decoded.values();
        for i in 0..3 {
            assert!(
                (orig[i] - dec[i]).abs() < 1e-8,
                "coordinate {i}: {:.9} vs {:.9}",
                orig[i],
                dec[i]
            );
        }
    }

    #[test]
    fn position_record_field_names() {
        let pos = MPosition::new_itrf(1.0, 2.0, 3.0);
        let rec = position_to_record(&pos);

        assert_eq!(
            rec.get("type"),
            Some(&Value::Scalar(ScalarValue::String("position".to_owned())))
        );
        assert_eq!(
            rec.get("refer"),
            Some(&Value::Scalar(ScalarValue::String("ITRF".to_owned())))
        );
        assert!(rec.get("m0").is_some());
        assert!(rec.get("m1").is_some());
        assert!(rec.get("m2").is_some());
    }

    #[test]
    fn invalid_record_type() {
        let rec = RecordValue::new(vec![RecordField::new(
            "type",
            Value::Scalar(ScalarValue::String("direction".to_owned())),
        )]);
        assert!(epoch_from_record(&rec).is_err());
    }

    #[test]
    fn direction_and_frequency_records_reject_excessive_offset_depth() {
        use crate::measures::frequency::FrequencyRef;

        let mut dir = direction_to_record(&MDirection::from_angles(0.1, 0.2, DirectionRef::J2000));
        let mut freq = frequency_to_record(&MFrequency::new(1.0e9, FrequencyRef::LSRK));
        for _ in 0..130 {
            let mut next_dir =
                direction_to_record(&MDirection::from_angles(0.1, 0.2, DirectionRef::J2000));
            next_dir.push(RecordField::new("offset", Value::Record(dir)));
            dir = next_dir;

            let mut next_freq = frequency_to_record(&MFrequency::new(1.0e9, FrequencyRef::LSRK));
            next_freq.push(RecordField::new("offset", Value::Record(freq)));
            freq = next_freq;
        }
        assert!(matches!(
            direction_from_record(&dir),
            Err(MeasureError::InvalidRecord { .. })
        ));
        assert!(matches!(
            frequency_from_record(&freq),
            Err(MeasureError::InvalidRecord { .. })
        ));
    }

    #[test]
    fn direction_and_position_records_accept_case_insensitive_types_and_integer_scalars() {
        let dir_rec = RecordValue::new(vec![
            RecordField::new("type", ScalarValue::String("Direction".into()).into()),
            RecordField::new("refer", ScalarValue::String("AZELNE".into()).into()),
            RecordField::new(
                "m0",
                RecordValue::new(vec![
                    RecordField::new("value", ScalarValue::Int64(90).into()),
                    RecordField::new("unit", ScalarValue::String("deg".into()).into()),
                ])
                .into(),
            ),
            RecordField::new(
                "m1",
                RecordValue::new(vec![
                    RecordField::new("value", ScalarValue::UInt16(45).into()),
                    RecordField::new("unit", ScalarValue::String("deg".into()).into()),
                ])
                .into(),
            ),
        ]);
        let dir = direction_from_record(&dir_rec).unwrap();
        assert_eq!(dir.refer(), DirectionRef::AZEL);
        assert!((dir.longitude_rad() - std::f64::consts::FRAC_PI_2).abs() < 1e-14);
        assert!((dir.latitude_rad() - std::f64::consts::FRAC_PI_4).abs() < 1e-14);

        let pos_rec = RecordValue::new(vec![
            RecordField::new("type", ScalarValue::String("Position".into()).into()),
            RecordField::new("refer", ScalarValue::String("ITRF".into()).into()),
            RecordField::new(
                "m0",
                RecordValue::new(vec![
                    RecordField::new("value", ScalarValue::UInt32(6_371_000).into()),
                    RecordField::new("unit", ScalarValue::String("m".into()).into()),
                ])
                .into(),
            ),
            RecordField::new(
                "m1",
                RecordValue::new(vec![
                    RecordField::new("value", ScalarValue::Int16(0).into()),
                    RecordField::new("unit", ScalarValue::String("m".into()).into()),
                ])
                .into(),
            ),
            RecordField::new(
                "m2",
                RecordValue::new(vec![
                    RecordField::new("value", ScalarValue::UInt8(0).into()),
                    RecordField::new("unit", ScalarValue::String("m".into()).into()),
                ])
                .into(),
            ),
        ]);
        let pos = position_from_record(&pos_rec).unwrap();
        assert_eq!(pos.values(), [6_371_000.0, 0.0, 0.0]);
    }

    #[test]
    fn direction_record_antipodal_offset_adjusts_to_north_pole() {
        // CASA 6.7.7-19 me.measure: [1,0,0] + [-1,0,0] adjusts to [0,0,1] (lat = pi/2).
        let cos_rec = |x: f64| {
            RecordValue::new(vec![
                RecordField::new("type", ScalarValue::String("direction".into()).into()),
                RecordField::new("refer", ScalarValue::String("J2000".into()).into()),
                RecordField::new("m0", quantity_record(x, "").into()),
                RecordField::new("m1", quantity_record(0.0, "").into()),
                RecordField::new("m2", quantity_record(0.0, "").into()),
            ])
        };
        let mut rec = cos_rec(1.0);
        rec.push(RecordField::new("offset", Value::Record(cos_rec(-1.0))));
        let resolved = direction_from_record(&rec).unwrap();
        assert_eq!(resolved.cosines(), [0.0, 0.0, 1.0]);
    }
}
