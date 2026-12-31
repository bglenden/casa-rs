// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for measure record offset handling (#3054, #3195).

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::{
    MeasFrame, MeasureError, PositionRef, doppler_from_record, position_from_record,
    position_from_record_preserving_offset, radial_velocity_from_record,
    radial_velocity_from_record_in_frame,
};
use casa_core::{RecordField, RecordValue, ScalarValue, Value};

fn close(a: f64, b: f64, tol: f64) -> bool {
    (a - b).abs() < tol
}

fn spectral_record(kind: &str, refer: &str, value: f64, unit: &str) -> RecordValue {
    let text = |s: &str| Value::Scalar(ScalarValue::String(s.into()));
    let quantity = RecordValue::new(vec![
        RecordField::new("value", ScalarValue::Float64(value).into()),
        RecordField::new("unit", text(unit)),
    ]);
    RecordValue::new(vec![
        RecordField::new("type", text(kind)),
        RecordField::new("refer", text(refer)),
        RecordField::new("m0", quantity.into()),
    ])
}

fn with_offset(mut base: RecordValue, offset: Value) -> RecordValue {
    base.upsert("offset", offset);
    base
}

fn position_record(refer: &str, values: [(f64, &str); 3]) -> RecordValue {
    let text = |s: &str| Value::Scalar(ScalarValue::String(s.into()));
    let qty = |(v, u): (f64, &str)| {
        RecordValue::new(vec![
            RecordField::new("value", ScalarValue::Float64(v).into()),
            RecordField::new("unit", text(u)),
        ])
    };
    RecordValue::new(vec![
        RecordField::new("type", text("position")),
        RecordField::new("refer", text(refer)),
        RecordField::new("m0", qty(values[0]).into()),
        RecordField::new("m1", qty(values[1]).into()),
        RecordField::new("m2", qty(values[2]).into()),
    ])
}

#[test]
fn radial_velocity_record_resolves_same_frame_and_requires_frame_across_frames() {
    let rv = |v: f64, u: &str, r: &str| spectral_record("radialvelocity", r, v, u);
    // CASA 6.7.6.14: 12500 + (3000 + 500) = 16000 m/s.
    let nested = with_offset(
        rv(12_500.0, "m/s", "LSRK"),
        with_offset(rv(3_000.0, "m/s", "LSRK"), rv(500.0, "m/s", "LSRK").into()).into(),
    );
    let resolved = radial_velocity_from_record(&nested).unwrap();
    assert_eq!(resolved.refer().as_str(), "LSRK");
    assert_eq!(resolved.ms(), 16_000.0);

    let mixed = with_offset(
        rv(12.5, "km/s", "LSRK"),
        with_offset(
            rv(3_000.0, "m/s", "LSRK"),
            rv(50_000.0, "cm/s", "LSRK").into(),
        )
        .into(),
    );
    assert_eq!(radial_velocity_from_record(&mixed).unwrap().ms(), 16_000.0);

    // CASA 6.7.6.14 adds radial-velocity offsets linearly, not relativistically.
    let large = with_offset(rv(1.0e8, "m/s", "LSRK"), rv(1.0e8, "m/s", "LSRK").into());
    assert_eq!(radial_velocity_from_record(&large).unwrap().ms(), 2.0e8);

    // Cross-frame offsets must not invent a frame.
    let cross = with_offset(
        rv(12_500.0, "m/s", "LSRK"),
        rv(3_000.0, "m/s", "BARY").into(),
    );
    assert!(matches!(
        radial_velocity_from_record(&cross),
        Err(MeasureError::MissingFrameData { .. })
    ));
    let nested_cross = with_offset(
        rv(12_500.0, "m/s", "LSRK"),
        with_offset(rv(3_000.0, "m/s", "LSRK"), rv(500.0, "m/s", "BARY").into()).into(),
    );
    assert!(matches!(
        radial_velocity_from_record(&nested_cross),
        Err(MeasureError::MissingFrameData { .. })
    ));

    // CASA 6.7.6.14 with J2000 (0, 0) direction: 15790.041999968147 m/s.
    let frame =
        MeasFrame::new().with_direction(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));
    let resolved_cross = radial_velocity_from_record_in_frame(&cross, &frame).unwrap();
    assert!((resolved_cross.ms() - 15_790.041_999_968_147).abs() < 1e-6);

    // Invalid offset kinds and excessive nesting fail cleanly.
    let non_record = with_offset(
        rv(1.0, "m/s", "LSRK"),
        ScalarValue::String("bad".into()).into(),
    );
    assert!(matches!(
        radial_velocity_from_record(&non_record),
        Err(MeasureError::InvalidRecord { .. })
    ));
    let wrong_type = with_offset(
        rv(1.0, "m/s", "LSRK"),
        spectral_record("doppler", "RADIO", 0.1, "").into(),
    );
    assert!(matches!(
        radial_velocity_from_record(&wrong_type),
        Err(MeasureError::InvalidRecord { .. })
    ));
    let mut deep = rv(0.0, "m/s", "LSRK");
    for _ in 0..130 {
        deep = with_offset(rv(0.0, "m/s", "LSRK"), deep.into());
    }
    assert!(matches!(
        radial_velocity_from_record(&deep),
        Err(MeasureError::InvalidRecord { .. })
    ));
}

#[test]
fn doppler_record_resolves_nested_and_cross_convention_offsets() {
    let dop = |v: f64, u: &str, r: &str| spectral_record("doppler", r, v, u);
    const C_M_PER_S: f64 = 299_792_458.0;
    // CASA 6.7.6.14 me.measure(...) outputs (m/s divided by c).
    let cases = [
        (
            with_offset(
                dop(0.1, "", "RADIO"),
                with_offset(dop(0.05, "", "RADIO"), dop(0.02, "", "RADIO").into()).into(),
            ),
            DopplerRef::RADIO,
            50_964_717.860_000_01 / C_M_PER_S,
        ),
        (
            with_offset(
                dop(12.5, "km/s", "RADIO"),
                dop(3_000.0, "m/s", "RADIO").into(),
            ),
            DopplerRef::RADIO,
            15_500.0 / C_M_PER_S,
        ),
        (
            with_offset(dop(0.1, "", "Z"), dop(0.2, "", "Z").into()),
            DopplerRef::Z,
            89_937_737.4 / C_M_PER_S,
        ),
        (
            with_offset(dop(0.1, "", "RADIO"), dop(0.2, "", "Z").into()),
            DopplerRef::RADIO,
            79_944_655.466_666_65 / C_M_PER_S,
        ),
        (
            with_offset(dop(0.2, "", "Z"), dop(0.1, "", "RADIO").into()),
            DopplerRef::Z,
            93_268_764.711_111_13 / C_M_PER_S,
        ),
        (
            with_offset(dop(0.9, "", "RATIO"), dop(0.5, "", "RATIO").into()),
            DopplerRef::RATIO,
            419_709_441.2 / C_M_PER_S,
        ),
        (
            with_offset(dop(1.2, "", "GAMMA"), dop(1.1, "", "GAMMA").into()),
            DopplerRef::GAMMA,
            689_522_653.4 / C_M_PER_S,
        ),
        (
            with_offset(dop(0.1, "", "BETA"), dop(0.2, "", "RADIO").into()),
            DopplerRef::BETA,
            95_787_346.336_585_36 / C_M_PER_S,
        ),
    ];
    for (record, expected_ref, expected_val) in cases {
        let decoded = doppler_from_record(&record).unwrap();
        assert_eq!(decoded.refer(), expected_ref);
        assert!(
            close(decoded.value(), expected_val, 1e-12),
            "{expected_ref}: got {}, expected {expected_val}",
            decoded.value()
        );
    }

    let three_level = with_offset(
        dop(0.1, "", "RADIO"),
        with_offset(dop(0.2, "", "Z"), dop(0.8, "", "RATIO").into()).into(),
    );
    let expected_three = 0.1 + (1.0 - 1.0 / (1.0 + 0.2 + (1.0 / 0.8 - 1.0)));
    assert!(close(
        doppler_from_record(&three_level).unwrap().value(),
        expected_three,
        1e-14
    ));

    let wrong_type = with_offset(
        dop(0.1, "", "RADIO"),
        spectral_record("radialvelocity", "LSRK", 100.0, "m/s").into(),
    );
    assert!(matches!(
        doppler_from_record(&wrong_type),
        Err(MeasureError::InvalidRecord { .. })
    ));
    let non_record = with_offset(
        dop(0.1, "", "RADIO"),
        ScalarValue::String("bad".into()).into(),
    );
    assert!(matches!(
        doppler_from_record(&non_record),
        Err(MeasureError::InvalidRecord { .. })
    ));
    let mut deep = dop(0.0, "", "RADIO");
    for _ in 0..130 {
        deep = with_offset(dop(0.0, "", "RADIO"), deep.into());
    }
    assert!(matches!(
        doppler_from_record(&deep),
        Err(MeasureError::InvalidRecord { .. })
    ));
}

#[test]
fn position_record_resolves_wgs84_nested_and_cross_reference_offsets() {
    let abs = position_record("ITRF", [(6_371.0, "km"), (0.0, "m"), (0.0, "m")]);
    let (abs_pos, abs_retained) = position_from_record_preserving_offset(&abs).unwrap();
    assert_eq!(abs_pos.refer(), PositionRef::ITRF);
    assert_eq!(abs_pos.values(), [6_371_000.0, 0.0, 0.0]);
    assert!(abs_retained.is_none());

    let sph = |r, lon, lat, h| position_record(r, [(lon, "deg"), (lat, "deg"), (h, "m")]);
    let cart = |r, x, y, z| position_record(r, [(x, "m"), (y, "m"), (z, "m")]);
    // Expected ITRF triples from CASA 6.7.6.14 me.measure(pos, "ITRF").
    let cases = [
        (
            "sph_itrf_6371_1000",
            with_offset(
                sph("ITRF", 0.0, 0.0, 6_371_000.0),
                sph("ITRF", 90.0, 0.0, 1_000.0).into(),
            ),
            [6_371_000.0, 1_000.0, 0.0],
        ),
        (
            "cart_itrf_6371_1000",
            with_offset(
                position_record("ITRF", [(6_371.0, "km"), (0.0, "m"), (0.0, "m")]),
                position_record("ITRF", [(0.0, "m"), (1.0, "km"), (0.0, "cm")]).into(),
            ),
            [6_371_000.0, 1_000.0, 0.0],
        ),
        (
            "wgs_wgs_eq_pos",
            with_offset(
                sph("WGS84", 0.0, 0.0, 30.0),
                sph("WGS84", 0.0, 0.0, 100.0).into(),
            ),
            [6_378_267.0, 0.0, 0.0],
        ),
        (
            "wgs_wgs_eq_neg1",
            with_offset(
                sph("WGS84", 0.0, 0.0, -89.0),
                sph("WGS84", 0.0, 0.0, -100.0).into(),
            ),
            [6_379_624.137_981, 0.0, 0.0],
        ),
        (
            "wgs_wgs_eq_neg2",
            with_offset(
                sph("WGS84", 0.0, 0.0, 100.0),
                sph("WGS84", 0.0, 0.0, -150.0).into(),
            ),
            [6_378_980.568_985, 0.0, 0.0],
        ),
        (
            "wgs_wgs_eq_90",
            with_offset(
                sph("WGS84", 0.0, 0.0, 30.0),
                sph("WGS84", 90.0, 0.0, 100.0).into(),
            ),
            [1_832_774.180_802, 6_109_247.269_342, 0.0],
        ),
        (
            "wgs_wgs_non_eq",
            with_offset(
                sph("WGS84", 10.0, 40.0, 1_800.0),
                sph("WGS84", 12.0, 35.0, 200.0).into(),
            ),
            [4_851_503.579_705, 874_004.003_055, 4_036_753.707_568],
        ),
        (
            "wgs_wgs_non_eq_neg",
            with_offset(
                sph("WGS84", 10.0, 40.0, -89.0),
                sph("WGS84", 12.0, 35.0, -120.0).into(),
            ),
            [4_973_631.978_512, 969_794.855_813, 3_862_839.256_844],
        ),
        (
            "wgs_itrf_non_eq",
            with_offset(
                sph("WGS84", 10.0, 40.0, 1_800.0),
                cart("ITRF", 100.0, 200.0, 300.0).into(),
            ),
            [3_701_404.830_809, 661_207.058_139, 5_137_624.323_451],
        ),
        (
            "itrf_wgs_eq",
            with_offset(
                sph("ITRF", 0.0, 0.0, 6_371_000.0),
                sph("WGS84", 0.0, 0.0, 100.0).into(),
            ),
            [12_749_237.0, 0.0, 0.0],
        ),
        (
            "itrf_wgs_eq_neg",
            with_offset(
                sph("ITRF", 0.0, 0.0, 6_371_000.0),
                sph("WGS84", 0.0, 0.0, -89.0).into(),
            ),
            [12_749_048.0, 0.0, 0.0],
        ),
        (
            "itrf_wgs_non_eq",
            with_offset(
                cart("ITRF", 6_371_000.0, 0.0, 0.0),
                sph("WGS84", 10.0, 40.0, 1_800.0).into(),
            ),
            [11_190_734.309_485, 849_849.198_609, 4_079_142.589_898],
        ),
        (
            "nested_itrf_wgs_itrf",
            with_offset(
                cart("ITRF", 1_000.0, 0.0, 0.0),
                with_offset(
                    sph("WGS84", 0.0, 0.0, 30.0),
                    cart("ITRF", 0.0, 100.0, 0.0).into(),
                )
                .into(),
            ),
            [258_373.209_416, 6_373_686.212_235, 0.0],
        ),
        (
            "nested_wgs_itrf_wgs",
            with_offset(
                sph("WGS84", 0.0, 0.0, 30.0),
                with_offset(
                    cart("ITRF", 100.0, 0.0, 0.0),
                    sph("WGS84", 0.0, 0.0, -50.0).into(),
                )
                .into(),
            ),
            [6_378_217.0, 0.0, 0.0],
        ),
        (
            "wgs_cart_wgs_cart",
            with_offset(
                cart("WGS84", 100.0, 0.0, 0.0),
                cart("WGS84", 0.0, 200.0, 0.0).into(),
            ),
            [2_852_489.580_361, 5_704_979.160_723, 0.0],
        ),
        (
            "wgs_wgs_zero",
            with_offset(
                sph("WGS84", 0.0, 0.0, 0.0),
                sph("WGS84", 0.0, 0.0, 0.0).into(),
            ),
            [6_378_137.000_002, 0.0, 0.0],
        ),
    ];
    for (label, record, expected) in cases {
        let (resolved, retained) = position_from_record_preserving_offset(&record).unwrap();
        let actual = resolved.as_itrf();
        let retained = retained.unwrap();
        assert!(retained.get("offset").is_some(), "{label}");
        let (second, _) = position_from_record_preserving_offset(&retained).unwrap();
        let second_itrf = second.as_itrf();
        for i in 0..3 {
            assert!(
                (actual[i] - expected[i]).abs() < 1e-5,
                "{label}[{i}]: got {}, expected {}",
                actual[i],
                expected[i]
            );
            assert!(
                (second_itrf[i] - actual[i]).abs() < 1e-5,
                "{label} second[{i}]: got {}, first {}",
                second_itrf[i],
                actual[i]
            );
        }
    }

    // Invalid offset kinds and malformed components are rejected.
    let invalid_offsets: [Value; 5] = [
        ScalarValue::String("bad".into()).into(),
        RecordValue::new(vec![
            RecordField::new("type", ScalarValue::String("direction".into()).into()),
            RecordField::new("refer", ScalarValue::String("J2000".into()).into()),
        ])
        .into(),
        {
            let mut missing_m2 = cart("ITRF", 0.0, 0.0, 0.0);
            missing_m2.remove("m2");
            missing_m2.into()
        },
        position_record("ITRF", [(0.0, "m"), (0.0, "m"), (1.0, "s")]).into(),
        sph("GALACTIC", 0.0, 0.0, 10.0).into(),
    ];
    for offset in invalid_offsets {
        let bad = with_offset(cart("ITRF", 6_371_000.0, 0.0, 0.0), offset);
        assert!(position_from_record(&bad).is_err());
    }
    let mut deep = cart("ITRF", 0.0, 0.0, 0.0);
    for _ in 0..130 {
        deep = with_offset(cart("ITRF", 0.0, 0.0, 0.0), deep.into());
    }
    assert!(matches!(
        position_from_record(&deep),
        Err(MeasureError::InvalidRecord { .. })
    ));
}
