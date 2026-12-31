// SPDX-License-Identifier: LGPL-3.0-or-later
//! Record restoration tests split from `spectral/mod.rs` (#3195).

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::{MPosition, MeasFrame, direction_to_record, position_to_record};
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};

use super::SpectralCoordinate;
use crate::Coordinate;

#[test]
fn from_record_accepts_casa_cubedata_undefined_system() {
    let wcs = RecordValue::new(vec![
        RecordField::new(
            "crval",
            Value::Array(ArrayValue::from_f64_vec(vec![6.66740920955153e9])),
        ),
        RecordField::new("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0]))),
        RecordField::new(
            "cdelt",
            Value::Array(ArrayValue::from_f64_vec(vec![976.5625])),
        ),
        RecordField::new(
            "ctype",
            Value::Array(ArrayValue::from_string_vec(vec!["FREQ".into()])),
        ),
    ]);
    let record = RecordValue::new(vec![
        RecordField::new(
            "system",
            Value::Scalar(ScalarValue::String("Undefined".into())),
        ),
        RecordField::new("restfreq", Value::Scalar(ScalarValue::Float64(6.668518e9))),
        RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("Frequency".into())),
        ),
        RecordField::new("unit", Value::Scalar(ScalarValue::String("Hz".into()))),
        RecordField::new("wcs", Value::Record(wcs)),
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

#[test]
fn conversion_position_offset_is_preserved_and_resolved() {
    let frame = MeasFrame::new()
        .with_direction(MDirection::from_angles(1.0, 0.5, DirectionRef::J2000))
        .with_position(MPosition::new_wgs84(
            -2.1200320498502676,
            0.7123949192959743,
            1021.0,
        ))
        .with_epoch(MEpoch::from_mjd(59_000.5, EpochRef::UTC));
    let coord = SpectralCoordinate::new(FrequencyRef::TOPO, 1.4e9, 1.0e6, 0.0, 1.42e9)
        .with_conversion(FrequencyRef::LSRD, frame);
    let mut record = coord.to_record();
    let mut site = position_to_record(&MPosition::new_itrf(6_371_000.0, 0.0, 0.0));
    site.upsert(
        "offset",
        Value::Record(position_to_record(&MPosition::new_itrf(0.0, 1_000.0, 0.0))),
    );
    let Value::Record(conversion) = record.get_mut("conversion").unwrap() else {
        panic!("missing conversion record");
    };
    conversion.upsert("position", Value::Record(site.clone()));

    let restored = SpectralCoordinate::from_record(&record).unwrap();
    let restored_record = restored.to_record();
    let Value::Record(restored_conversion) = restored_record.get("conversion").unwrap() else {
        panic!("missing restored conversion record");
    };
    assert_eq!(
        restored_conversion.get("position"),
        Some(&Value::Record(site))
    );
    assert_eq!(
        restored
            .conversion_frame()
            .unwrap()
            .position()
            .unwrap()
            .values(),
        [6_371_000.0, 1_000.0, 0.0]
    );

    #[derive(Debug)]
    struct FixedLeapProvider;
    impl casa_core::measures::MeasuresProvider for FixedLeapProvider {
        fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
            Ok(37.0)
        }
    }
    let provider = std::sync::Arc::new(FixedLeapProvider);
    let topo_to_lsrd = |coord: &SpectralCoordinate| {
        let frame = coord
            .conversion_frame()
            .unwrap()
            .clone()
            .with_eop(provider.clone())
            .with_dut1(0.0);
        casa_core::measures::frequency::MFrequency::new(1.401e9, FrequencyRef::TOPO)
            .convert_to(FrequencyRef::LSRD, &frame)
            .unwrap()
            .hz()
    };

    let second = SpectralCoordinate::from_record(&restored_record).unwrap();
    assert_eq!(topo_to_lsrd(&second), topo_to_lsrd(&restored));
    assert_eq!(
        second.to_record().get("conversion"),
        restored_record.get("conversion")
    );

    let mut absolute_record = record.clone();
    let Value::Record(abs_conv) = absolute_record.get_mut("conversion").unwrap() else {
        unreachable!();
    };
    abs_conv.upsert(
        "position",
        Value::Record(position_to_record(&MPosition::new_itrf(
            6_371_000.0,
            1_000.0,
            0.0,
        ))),
    );
    let absolute = SpectralCoordinate::from_record(&absolute_record).unwrap();
    assert_eq!(topo_to_lsrd(&restored), topo_to_lsrd(&absolute));

    let Value::Record(bad_conv) = record.get_mut("conversion").unwrap() else {
        unreachable!();
    };
    let mut bad_site = position_to_record(&MPosition::new_itrf(6_371_000.0, 0.0, 0.0));
    bad_site.upsert(
        "offset",
        Value::Record(direction_to_record(&MDirection::from_angles(
            0.0,
            0.0,
            DirectionRef::J2000,
        ))),
    );
    bad_conv.upsert("position", Value::Record(bad_site));
    assert!(SpectralCoordinate::from_record(&record).is_err());
}
