// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation information container.
//!
//! [`ObsInfo`] stores metadata about the observation: telescope name, observer
//! name, observation date, and telescope position. It is serialised to/from
//! a casacore-compatible record for storage in measurement set metadata.
//!
//! Corresponds to C++ `ObsInfo`.

use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::position::{
    MPosition, PositionRef, decode_position_length, encode_position_length,
};
use casa_core::measures::{
    epoch_from_record, epoch_to_record, position_from_record, position_to_record,
};
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};

use crate::error::CoordinateError;

/// Observation metadata: telescope, observer, date, and position.
///
/// This struct mirrors the C++ `ObsInfo` class and is typically stored as
/// part of a [`CoordinateSystem`](crate::CoordinateSystem) record.
///
/// All fields are optional except `telescope` and `observer`, which default
/// to empty strings.
#[derive(Debug, Clone)]
pub struct ObsInfo {
    /// The telescope name (e.g. "ALMA", "VLA").
    pub telescope: String,
    /// The observer name.
    pub observer: String,
    /// The observation date/time.
    pub date: Option<MEpoch>,
    /// The telescope position.
    pub telescope_position: Option<MPosition>,
    /// The pointing center as `[longitude_rad, latitude_rad]`.
    ///
    /// This mirrors C++ `ObsInfo`, which stores a raw `MVDirection` value
    /// record rather than a full `MDirection` measure record.
    pub pointing_center_rad: [f64; 2],
    /// Whether the pointing center still carries its initial placeholder value.
    pub pointing_center_initial: bool,
}

impl Default for ObsInfo {
    fn default() -> Self {
        Self {
            telescope: String::new(),
            observer: String::new(),
            date: None,
            telescope_position: None,
            pointing_center_rad: [0.0, 0.0],
            pointing_center_initial: true,
        }
    }
}

impl ObsInfo {
    /// Creates a new `ObsInfo` with the given telescope name.
    pub fn new(telescope: impl Into<String>) -> Self {
        Self {
            telescope: telescope.into(),
            ..Default::default()
        }
    }

    /// Sets the observer name. Returns `self` for chaining.
    pub fn with_observer(mut self, observer: impl Into<String>) -> Self {
        self.observer = observer.into();
        self
    }

    /// Sets the observation date. Returns `self` for chaining.
    pub fn with_date(mut self, date: MEpoch) -> Self {
        self.date = Some(date);
        self
    }

    /// Sets the telescope position. Returns `self` for chaining.
    pub fn with_telescope_position(mut self, position: MPosition) -> Self {
        self.telescope_position = Some(position);
        self
    }

    /// Sets the pointing center in radians. Returns `self` for chaining.
    pub fn with_pointing_center(mut self, longitude_rad: f64, latitude_rad: f64) -> Self {
        self.pointing_center_rad = [longitude_rad, latitude_rad];
        self.pointing_center_initial = false;
        self
    }

    /// Serializes this observation info to a casacore-compatible record.
    ///
    /// The record contains string fields `telescope` and `observer`,
    /// `pointingcenter` (a sub-record with `value` and `initial`), and
    /// optionally `obsdate` (an `MEpoch` measure sub-record) and
    /// `telescopeposition` (an `MPosition` measure sub-record).
    pub fn to_record(&self) -> RecordValue {
        let mut rec = RecordValue::default();

        rec.upsert(
            "telescope",
            Value::Scalar(ScalarValue::String(self.telescope.clone())),
        );
        rec.upsert(
            "observer",
            Value::Scalar(ScalarValue::String(self.observer.clone())),
        );
        if let Some(ref epoch) = self.date {
            rec.upsert("obsdate", Value::Record(epoch_to_record(epoch)));
        }
        if let Some(ref pos) = self.telescope_position {
            rec.upsert("telescopeposition", Value::Record(position_to_record(pos)));
        }
        let pointing_center_rec = RecordValue::new(vec![
            RecordField::new(
                "value",
                Value::Array(ArrayValue::from_f64_vec(self.pointing_center_rad.to_vec())),
            ),
            RecordField::new(
                "initial",
                Value::Scalar(ScalarValue::Bool(self.pointing_center_initial)),
            ),
        ]);
        rec.upsert("pointingcenter", Value::Record(pointing_center_rec));

        rec
    }

    /// Deserializes observation info, restoring absolute telescope positions in ITRF.
    pub fn from_record(rec: &RecordValue) -> Result<Self, CoordinateError> {
        let telescope = optional_string_field(rec, "telescope")?;
        let observer = optional_string_field(rec, "observer")?;
        let date = match rec.get("obsdate").or_else(|| rec.get("date")) {
            Some(Value::Scalar(ScalarValue::Float64(mjd))) => {
                if !mjd.is_finite() {
                    return Err(CoordinateError::InvalidRecord(
                        "observation date must be finite".into(),
                    ));
                }
                Some(MEpoch::from_mjd(*mjd, EpochRef::UTC))
            }
            Some(Value::Record(epoch_rec)) => {
                let epoch = epoch_from_record(epoch_rec).map_err(|err| {
                    CoordinateError::InvalidRecord(format!("invalid observation date: {err}"))
                })?;
                if !epoch.value().as_mjd().is_finite() {
                    return Err(CoordinateError::InvalidRecord(
                        "observation date must be finite".into(),
                    ));
                }
                Some(epoch)
            }
            Some(_) => {
                return Err(CoordinateError::InvalidRecord(
                    "invalid observation date".into(),
                ));
            }
            None => None,
        };
        let telescope_position = match rec.get("telescopeposition") {
            Some(Value::Record(position)) => Some(telescope_position_from_record(position)?),
            Some(_) => {
                return Err(CoordinateError::InvalidRecord(
                    "telescopeposition must be a record".into(),
                ));
            }
            None => None,
        };
        let (pointing_center_rad, pointing_center_initial) = match rec.get("pointingcenter") {
            Some(Value::Record(pointing_center_rec)) => {
                let values = match pointing_center_rec.get("value") {
                    Some(Value::Array(ArrayValue::Float64(values))) => {
                        values.iter().copied().collect::<Vec<_>>()
                    }
                    Some(Value::Array(ArrayValue::Float32(values))) => {
                        values.iter().map(|value| f64::from(*value)).collect()
                    }
                    _ => {
                        return Err(CoordinateError::InvalidRecord(
                            "field pointingcenter does not contain subfield 'value'".into(),
                        ));
                    }
                };
                if values.len() != 2 {
                    return Err(CoordinateError::InvalidRecord(
                        "pointingcenter.value must contain exactly two angles".into(),
                    ));
                }
                if !values[0].is_finite() || !values[1].is_finite() {
                    return Err(CoordinateError::InvalidRecord(
                        "pointingcenter.value must contain finite angles".into(),
                    ));
                }
                let initial = match pointing_center_rec.get("initial") {
                    Some(Value::Scalar(ScalarValue::Bool(value))) => *value,
                    _ => {
                        return Err(CoordinateError::InvalidRecord(
                            "field pointingcenter does not contain subfield 'initial'".into(),
                        ));
                    }
                };
                ([values[0], values[1]], initial)
            }
            Some(_) => {
                return Err(CoordinateError::InvalidRecord(
                    "pointingcenter must be a record".into(),
                ));
            }
            None => ([0.0, 0.0], true),
        };

        Ok(Self {
            telescope,
            observer,
            date,
            telescope_position,
            pointing_center_rad,
            pointing_center_initial,
        })
    }
}

fn optional_string_field(rec: &RecordValue, field: &str) -> Result<String, CoordinateError> {
    match rec.get(field) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s.clone()),
        Some(_) => Err(CoordinateError::InvalidRecord(format!(
            "{field} must be a string"
        ))),
        None => Ok(String::new()),
    }
}

// ObsInfo::setTelescopePosition stores an absolute, geocentric site.
fn telescope_position_from_record(rec: &RecordValue) -> Result<MPosition, CoordinateError> {
    if rec.get("refer").is_none() && rec.get("offset").is_none() {
        // Legacy records contain bare ITRF coordinates in metres.
        let component = |key| match rec.get(key) {
            Some(Value::Scalar(ScalarValue::Float64(v))) if v.is_finite() => Ok(*v),
            Some(Value::Scalar(ScalarValue::Float64(_))) => Err(CoordinateError::InvalidRecord(
                format!("non-finite {key} in telescopeposition"),
            )),
            _ => Err(CoordinateError::InvalidRecord(format!(
                "missing {key} in telescopeposition"
            ))),
        };
        return Ok(MPosition::new_itrf(
            component("m0")?,
            component("m1")?,
            component("m2")?,
        ));
    }
    let position = position_from_record(rec).map_err(|err| {
        CoordinateError::InvalidRecord(format!("invalid telescopeposition measure: {err}"))
    })?;
    if position.values().iter().any(|value| !value.is_finite()) {
        return Err(CoordinateError::InvalidRecord(
            "non-finite telescopeposition coordinates".into(),
        ));
    }
    if position.refer() == PositionRef::ITRF {
        return Ok(position);
    }
    // MCPosition reads height through MVPosition's reserved length band.
    // Keep that rounding out of standalone geodetic records.
    let [lon, lat, height] = position.values();
    let height = decode_position_length(encode_position_length(height));
    let [x, y, z] = MPosition::new_wgs84(lon, lat, height).as_itrf();
    if !x.is_finite() || !y.is_finite() || !z.is_finite() {
        return Err(CoordinateError::InvalidRecord(
            "non-finite telescopeposition coordinates".into(),
        ));
    }
    Ok(MPosition::new_itrf(x, y, z))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::epoch::EpochRef;

    #[test]
    fn default_obs_info() {
        let info = ObsInfo::default();
        assert!(info.telescope.is_empty());
        assert!(info.observer.is_empty());
        assert!(info.date.is_none());
        assert!(info.telescope_position.is_none());
        assert_eq!(info.pointing_center_rad, [0.0, 0.0]);
        assert!(info.pointing_center_initial);
    }

    #[test]
    fn builder_pattern() {
        let info = ObsInfo::new("ALMA")
            .with_observer("John Doe")
            .with_date(MEpoch::from_mjd(59000.0, EpochRef::UTC))
            .with_pointing_center(1.0, 0.5);
        assert_eq!(info.telescope, "ALMA");
        assert_eq!(info.observer, "John Doe");
        assert!(info.date.is_some());
        assert_eq!(info.pointing_center_rad, [1.0, 0.5]);
        assert!(!info.pointing_center_initial);
    }

    #[test]
    fn record_roundtrip() {
        let info = ObsInfo::new("VLA").with_observer("Jane Smith");
        let rec = info.to_record();
        let restored = ObsInfo::from_record(&rec).unwrap();
        assert_eq!(restored.telescope, "VLA");
        assert_eq!(restored.observer, "Jane Smith");
    }

    #[test]
    fn record_with_date_roundtrip() {
        let info = ObsInfo::new("ALMA").with_date(MEpoch::from_mjd(59000.5, EpochRef::UTC));
        let rec = info.to_record();
        let restored = ObsInfo::from_record(&rec).unwrap();
        assert!(restored.date.is_some());
        let mjd = restored.date.unwrap().value().as_mjd();
        assert!((mjd - 59000.5).abs() < 1e-10);
    }

    #[test]
    fn record_with_position_roundtrip() {
        let pos = MPosition::new_itrf(2225142.18, -5440307.37, -2481029.85);
        let info = ObsInfo::new("ALMA").with_telescope_position(pos);
        let rec = info.to_record();
        let restored = ObsInfo::from_record(&rec).unwrap();
        assert!(restored.telescope_position.is_some());
        let itrf = restored.telescope_position.unwrap().as_itrf();
        assert!((itrf[0] - 2225142.18).abs() < 1e-6);
    }

    #[test]
    fn restores_geodetic_and_legacy_telescope_positions_in_itrf() {
        let site = MPosition::new_wgs84(0.0, 0.0, 123.0);
        let mut rec = ObsInfo::new("Test")
            .with_telescope_position(site)
            .to_record();
        let restored = ObsInfo::from_record(&rec)
            .unwrap()
            .telescope_position
            .unwrap();
        assert_eq!(restored.refer(), PositionRef::ITRF);
        assert_eq!(restored.values(), [6_378_260., 0., 0.]);

        let mut relative = position_to_record(&MPosition::new_itrf(1.0, 2.0, 3.0));
        relative.upsert("offset", Value::Record(position_to_record(&restored)));
        rec.upsert("telescopeposition", Value::Record(relative));
        let absolute = ObsInfo::from_record(&rec).unwrap();
        let actual = absolute.telescope_position.unwrap().values();
        for (value, expected) in actual.into_iter().zip([6_378_261., 2., 3.]) {
            assert!((value - expected).abs() < 1e-8);
        }

        let mut legacy = RecordValue::default();
        legacy.upsert("m0", Value::Scalar(ScalarValue::Float64(-1.)));
        legacy.upsert("m1", Value::Scalar(ScalarValue::Float64(2.)));
        rec.upsert("telescopeposition", Value::Record(legacy.clone()));
        assert!(ObsInfo::from_record(&rec).is_err());
        legacy.upsert("m2", Value::Scalar(ScalarValue::Float64(3.)));
        rec.upsert("telescopeposition", Value::Record(legacy));
        let restored = ObsInfo::from_record(&rec)
            .unwrap()
            .telescope_position
            .unwrap();
        assert_eq!(restored.refer(), PositionRef::ITRF);
        assert_eq!(restored.values(), [-1., 2., 3.]);
    }

    #[test]
    fn restores_wgs84_and_cross_reference_offsets_and_rejects_invalid() {
        let mut relative = position_to_record(&MPosition::new_wgs84(0.0, 0.0, 30.0));
        relative.upsert(
            "offset",
            Value::Record(position_to_record(&MPosition::new_wgs84(0.0, 0.0, 100.0))),
        );
        let mut rec = ObsInfo::new("Test").to_record();
        rec.upsert("telescopeposition", Value::Record(relative));
        let restored = ObsInfo::from_record(&rec)
            .unwrap()
            .telescope_position
            .unwrap();
        assert_eq!(restored.refer(), PositionRef::ITRF);
        assert_eq!(restored.values(), [6_378_267.0, 0.0, 0.0]);

        let mut nested = position_to_record(&MPosition::new_wgs84(0.0, 0.0, 30.0));
        let mut middle = position_to_record(&MPosition::new_itrf(100.0, 0.0, 0.0));
        middle.upsert(
            "offset",
            Value::Record(position_to_record(&MPosition::new_wgs84(0.0, 0.0, -50.0))),
        );
        nested.upsert("offset", Value::Record(middle));
        rec.upsert("telescopeposition", Value::Record(nested));
        let nested_restored = ObsInfo::from_record(&rec)
            .unwrap()
            .telescope_position
            .unwrap();
        assert!((nested_restored.values()[0] - 6_378_217.0).abs() < 1e-5);
        assert!(nested_restored.values()[1].abs() < 1e-5);
        assert!(nested_restored.values()[2].abs() < 1e-5);

        let mut bad = position_to_record(&MPosition::new_itrf(6_371_000.0, 0.0, 0.0));
        bad.upsert("offset", Value::Scalar(ScalarValue::String("bad".into())));
        rec.upsert("telescopeposition", Value::Record(bad));
        assert!(ObsInfo::from_record(&rec).is_err());
    }

    #[test]
    fn record_with_pointing_center_roundtrip() {
        let info = ObsInfo::new("ALMA").with_pointing_center(4.02298, 0.08843);
        let rec = info.to_record();
        let restored = ObsInfo::from_record(&rec).unwrap();
        assert_eq!(restored.pointing_center_rad, [4.02298, 0.08843]);
        assert!(!restored.pointing_center_initial);
    }

    #[test]
    fn from_record_parses_casa_style_pointing_center() {
        let mut pointing_center = RecordValue::default();
        pointing_center.upsert(
            "value",
            Value::Array(ArrayValue::from_f64_vec(vec![4.02298, 0.08843])),
        );
        pointing_center.upsert("initial", Value::Scalar(ScalarValue::Bool(false)));

        let rec = RecordValue::new(vec![RecordField::new(
            "pointingcenter",
            Value::Record(pointing_center),
        )]);
        let info = ObsInfo::from_record(&rec).unwrap();
        assert_eq!(info.pointing_center_rad, [4.02298, 0.08843]);
        assert!(!info.pointing_center_initial);
    }

    #[test]
    fn to_record_contains_fields() {
        let info = ObsInfo::new("MeerKAT");
        let rec = info.to_record();
        assert!(rec.get("telescope").is_some());
        assert!(rec.get("observer").is_some());
        assert!(rec.get("pointingcenter").is_some());
    }

    #[test]
    fn from_empty_record() {
        let rec = RecordValue::default();
        let info = ObsInfo::from_record(&rec).unwrap();
        assert!(info.telescope.is_empty());
        assert_eq!(info.pointing_center_rad, [0.0, 0.0]);
        assert!(info.pointing_center_initial);
    }

    #[test]
    fn from_record_rejects_non_finite_and_wrong_typed_fields_and_prefers_obsdate() {
        // Canonical obsdate takes precedence over legacy date.
        let mut both = ObsInfo::new("ALMA")
            .with_date(MEpoch::from_mjd(60000.0, EpochRef::UTC))
            .to_record();
        both.upsert("date", Value::Scalar(ScalarValue::Float64(50000.0)));
        let restored = ObsInfo::from_record(&both).unwrap();
        assert!((restored.date.unwrap().value().as_mjd() - 60000.0).abs() < 1e-10);

        // Non-finite legacy date, pointingcenter, and legacy telescopeposition are rejected.
        let mut nan_date = RecordValue::default();
        nan_date.upsert("date", Value::Scalar(ScalarValue::Float64(f64::NAN)));
        assert!(ObsInfo::from_record(&nan_date).is_err());

        let mut bad_pc = RecordValue::default();
        bad_pc.upsert(
            "pointingcenter",
            Value::Record(RecordValue::new(vec![
                RecordField::new(
                    "value",
                    Value::Array(ArrayValue::from_f64_vec(vec![f64::INFINITY, 0.0])),
                ),
                RecordField::new("initial", Value::Scalar(ScalarValue::Bool(false))),
            ])),
        );
        assert!(ObsInfo::from_record(&bad_pc).is_err());

        let mut nan_pos = RecordValue::default();
        let mut legacy = RecordValue::default();
        legacy.upsert("m0", Value::Scalar(ScalarValue::Float64(f64::NAN)));
        legacy.upsert("m1", Value::Scalar(ScalarValue::Float64(0.0)));
        legacy.upsert("m2", Value::Scalar(ScalarValue::Float64(0.0)));
        nan_pos.upsert("telescopeposition", Value::Record(legacy));
        assert!(ObsInfo::from_record(&nan_pos).is_err());

        // Wrong-typed fields are rejected rather than silently ignored.
        for field in [
            "telescope",
            "observer",
            "obsdate",
            "telescopeposition",
            "pointingcenter",
        ] {
            let mut rec = RecordValue::default();
            rec.upsert(field, Value::Scalar(ScalarValue::Bool(true)));
            assert!(
                ObsInfo::from_record(&rec).is_err(),
                "expected error for wrong-typed {field}"
            );
        }
    }
}
