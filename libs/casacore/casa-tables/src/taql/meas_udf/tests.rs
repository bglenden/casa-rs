// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use std::f64::consts::{FRAC_PI_2, TAU};

fn s(val: &str) -> ExprValue {
    ExprValue::String(val.to_string())
}

fn f(val: f64) -> ExprValue {
    ExprValue::Float(val)
}

fn q(val: f64, unit: &str) -> ExprValue {
    ExprValue::Quantity(Quantity::new(val, unit).unwrap())
}

#[track_caller]
fn call(name: &str, args: &[ExprValue]) -> ExprValue {
    call_meas_function(name, args).unwrap_or_else(|err| panic!("{name}({args:?}): {err}"))
}

#[track_caller]
fn float(name: &str, value: &ExprValue) -> f64 {
    match value {
        ExprValue::Float(v) => *v,
        other => panic!("{name}: expected Float, got {other:?}"),
    }
}

#[track_caller]
fn scalar(name: &str, args: &[ExprValue]) -> f64 {
    float(name, &call(name, args))
}

#[track_caller]
fn vector<const N: usize>(name: &str, args: &[ExprValue]) -> [f64; N] {
    let result = call(name, args);
    let ExprValue::Array(arr) = result else {
        panic!("{name}: expected array, got {result:?}");
    };
    assert_eq!(arr.shape, [N], "{name}");
    assert_eq!(arr.data.len(), N, "{name}");
    std::array::from_fn(|i| float(name, &arr.data[i]))
}

#[track_caller]
fn check_vector<const N: usize>(
    name: &str,
    args: &[ExprValue],
    expected: [f64; N],
    tolerance: f64,
) {
    let actual = vector::<N>(name, args);
    for i in 0..N {
        assert!(
            (actual[i] - expected[i]).abs() < tolerance,
            "{name}[{i}]: got {actual:?}, expected {expected:?}"
        );
    }
}

#[test]
fn epoch_utc_to_tai_and_back() {
    // UTC at J2000 is 32 seconds behind TAI.
    let args = [s("TAI"), f(51544.5), s("UTC")];
    for args in [&args[..2], &args[..]] {
        let offset = (scalar("meas.epoch", args) - 51544.5) * SECONDS_PER_DAY;
        assert!((offset - 32.0).abs() < 0.01, "{args:?}: {offset} s");
    }
    let tai = 51544.5 + 32.0 / SECONDS_PER_DAY;
    let utc = scalar("meas.epoch", &[s("UTC"), f(tai), s("TAI")]);
    assert!((utc - 51544.5).abs() < 1e-10);
}

#[test]
fn last_and_lst_return_local_sidereal_seconds() {
    let lon = 6.60417_f64.to_radians();
    let lat = 52.8_f64.to_radians();
    let frame = MeasFrame::new()
        .with_measures(Arc::new(TestMeasuresProvider))
        .with_position(MPosition::new_wgs84(lon, lat, 10.0));
    let expected = MEpoch::from_mjd(50217.625, EpochRef::UTC)
        .convert_to(EpochRef::LAST, &frame)
        .unwrap()
        .value()
        .frac()
        * SECONDS_PER_DAY;
    let args = [f(50217.625), f(lon), f(lat), f(10.0), s("WGS84")];
    for name in ["meas.last", "meas.lst"] {
        assert!((scalar(name, &args) - expected).abs() < 1e-6, "{name}");
    }
}

#[test]
fn direction_aliases_match_casacore_reference_angles() {
    // casacore 3.7.1 MDirection::Convert, with longitude in [0, 2π).
    let origin = [f(0.0), f(0.0)];
    let gal = [1.6814072420, -1.0504894137];
    for name in ["meas.dir", "meas.direction"] {
        check_vector(
            name,
            &[s("GALACTIC"), f(0.0), f(0.0), s("J2000")],
            gal,
            1e-9,
        );
    }
    check_vector("meas.galactic", &origin, gal, 1e-9);
    check_vector("meas.b1950", &origin, [6.2720025400, -0.0048581147], 1e-9);
    check_vector(
        "meas.j2000",
        &[f(0.0), f(0.0), s("GALACTIC")],
        [4.6496417828, -0.5050314937],
        1e-9,
    );

    let args = [f(1.0), f(0.5)];
    for name in ["meas.ecl", "meas.ecliptic"] {
        check_vector(name, &args, [1.0709343147, 0.1466467569], 1e-9);
    }
    check_vector("meas.gal", &args, [2.8572383250, -0.3459306606], 1e-9);
    for name in ["meas.sgal", "meas.supergal", "meas.supergalactic"] {
        check_vector(name, &args, [5.9507649928, -0.4691939825], 1e-9);
    }
}

#[test]
fn dircos_returns_unit_vector() {
    let (lon, lat) = (1.0_f64, 0.5_f64);
    let args = [s("J2000"), f(lon), f(lat), s("J2000")];
    let expected = [lon.cos() * lat.cos(), lon.sin() * lat.cos(), lat.sin()];
    for name in ["meas.dircos", "meas.directioncosine"] {
        check_vector(name, &args, expected, 1e-12);
    }
}

fn vla_at_j2000() -> MeasFrame {
    MeasFrame::new()
        .with_measures(Arc::new(TestMeasuresProvider))
        .with_epoch(MEpoch::from_mjd(51544.5, EpochRef::UTC))
        .with_position(
            MPosition::new_wgs84(-1.878_283_2, 0.595_370_3, 2124.0)
                .convert_to(PositionRef::ITRF)
                .unwrap(),
        )
}

#[test]
fn direction_shortcuts_use_the_requested_frame() {
    let frame = vla_at_j2000();
    let [x, y, z] = frame.position().unwrap().values();
    let (lon, lat) = (0.185_948_8, 0.722_777_4);
    let args = [f(lon), f(lat), s("J2000"), f(51544.5), f(x), f(y), f(z)];
    let direction = MDirection::from_angles(lon, lat, DirectionRef::J2000);
    for (name, target) in [
        ("meas.app", DirectionRef::APP),
        ("meas.apparent", DirectionRef::APP),
        ("meas.hadec", DirectionRef::HADEC),
        ("meas.azel", DirectionRef::AZEL),
        ("meas.itrfd", DirectionRef::ITRF),
        ("meas.itrfdir", DirectionRef::ITRF),
        ("meas.itrfdirection", DirectionRef::ITRF),
    ] {
        let (lon, lat) = direction.convert_to(target, &frame).unwrap().as_angles();
        check_vector(name, &args, [lon, lat], 1e-12);
    }
}

#[test]
fn dir_roundtrip_j2000_galactic() {
    let [lon, lat] = vector("meas.dir", &[s("GALACTIC"), f(1.0), f(0.5), s("J2000")]);
    check_vector(
        "meas.dir",
        &[s("J2000"), f(lon), f(lat), s("GALACTIC")],
        [1.0, 0.5],
        1e-10,
    );
}

fn help(args: &[ExprValue]) -> String {
    match call("meas.help", args) {
        ExprValue::String(text) => text,
        other => panic!("expected String, got {other:?}"),
    }
}

#[test]
fn help_without_topic_lists_sections() {
    let text = help(&[]);
    assert!(text.contains("Position conversion functions:"));
    assert!(text.contains("Frequency conversion functions:"));
    assert!(text.contains("Doppler conversion functions:"));
    assert!(text.contains("MEAS.RISET"));
    assert!(text.contains(MEAS_HELP_URL));
}

#[test]
fn help_frequency_topic_includes_rest_and_shift_aliases() {
    let text = help(&[s("freq")]);
    assert!(text.contains("MEAS.FREQ"));
    assert!(text.contains("MEAS.REST"));
    assert!(text.contains("MEAS.SHIFTFREQ"));
    assert!(text.contains("Known frequency types:"));
}

#[test]
fn help_earthmag_topic_mentions_quantity_support() {
    let text = help(&[s("em")]);
    assert!(text.contains("MEAS.EM"));
    assert!(text.contains("MEAS.IGRF"));
    assert!(text.contains("Known EarthMagnetic types:"));
    assert!(text.contains("angle, angle, length scalars"));
    assert!(text.contains("1 'km/s'"));
}

#[test]
fn help_unknown_topic_reports_error_text() {
    let text = help(&[s("bogus")]);
    assert!(text.contains("bogus is an unknown meas subtype"));
    assert!(!text.contains(MEAS_HELP_URL));
}

#[test]
fn named_direction_sources_work_in_shortcuts() {
    let casa = [6.123_487_680_622_104, 1.026_515_399_560_464_8];
    check_vector("meas.j2000", &[s("CasA")], casa, 1e-12);
    check_vector("meas.direction", &[s("J2000"), s("CasA")], casa, 1e-12);
    check_vector("meas.azel", &[s("ZENITH")], [0.0, FRAC_PI_2], 1e-12);
    check_vector(
        "meas.dircos",
        &[s("AZEL"), s("ZENITH")],
        [0.0, 0.0, 1.0],
        1e-12,
    );
}

#[test]
fn circumpolar_source_is_visible_the_whole_day() {
    for name in ["meas.riset", "meas.riseset"] {
        let result = call(name, &[s("CasA"), f(55418.55), s("WSRT")]);
        let ExprValue::Array(arr) = result else {
            panic!("{name}: expected DateTime pair, got {result:?}");
        };
        assert_eq!(arr.shape, [2], "{name}");
        assert!(
            matches!(
                arr.data.as_slice(),
                [ExprValue::DateTime(55418.0), ExprValue::DateTime(55419.0)]
            ),
            "{name}: {:?}",
            arr.data
        );
    }
}

#[test]
fn earthmag_xyz_and_length_use_the_converted_field() {
    let frame = vla_at_j2000();
    let [px, py, pz] = frame.position().unwrap().values();
    let [x, y, z] = [
        -8.460_923_183_69e-9,
        -8.036_417_537_78e-10,
        5.269_434_391_97e-9,
    ];
    let args = [
        s("APP"),
        f(x),
        f(y),
        f(z),
        s("B1950"),
        f(51544.5),
        f(px),
        f(py),
        f(pz),
    ];
    let expected = MEarthMagnetic::from_xyz_nt(x, y, z, EarthMagneticRef::B1950)
        .convert_to(EarthMagneticRef::APP, &frame)
        .unwrap();
    for name in ["meas.em", "meas.emxyz", "meas.earthmagnetic"] {
        check_vector(name, &args, expected.xyz_nt(), 1e-18);
    }
    let length = scalar("meas.emlen", &args);
    assert!(length > 0.0 && (length - expected.length_nt()).abs() < 1e-18);
}

#[test]
fn earthmag_angle_quantity_scalars_round_trip() {
    let args = [q(0.3, "rad"), q(-0.2, "rad"), q(5.0e4, "nT")];
    for name in ["meas.emang", "meas.emangles"] {
        check_vector(name, &args, [0.3, -0.2], 1e-12);
    }
    for name in ["meas.emlen", "meas.emlength"] {
        assert!((scalar(name, &args) - 5.0e4).abs() < 1e-9, "{name}");
    }
}

#[test]
fn igrf_at_zenith_reports_distinct_field_components() {
    // Independently supply the TestMeasuresProvider VLA position as Cartesian metres.
    let position = MPosition::new_itrf(-1_601_185.0, -5_041_977.0, 3_554_875.0);
    let longitude = position.as_spherical().0;
    let frame = vla_at_j2000().with_position(position);
    let zenith = MDirection::from_angles(0.0, FRAC_PI_2, DirectionRef::AZEL);
    let sample = calculate_igrf(0.0, &zenith, &frame).unwrap();
    let [x, y, z] = sample.field.xyz_nt();
    let args = [
        f(0.0),
        f(0.0),
        f(FRAC_PI_2),
        s("AZEL"),
        f(51544.5),
        s("VLA"),
    ];
    for name in ["meas.igrf", "meas.igrfxyz"] {
        check_vector(name, &args, [x, y, z], 1e-8);
    }
    let angles = [y.atan2(x).rem_euclid(TAU), z.atan2(x.hypot(y))];
    for name in ["meas.igrfang", "meas.igrfangles"] {
        check_vector(name, &args, angles, 1e-12);
    }
    for name in ["meas.igrflen", "meas.igrflength"] {
        assert!(
            (scalar(name, &args) - x.hypot(y).hypot(z)).abs() < 1e-8,
            "{name}"
        );
    }
    assert!((scalar("meas.igrflos", &args) - sample.los_field_nt).abs() < 1e-8);
    assert!((scalar("meas.igrflong", &args) - longitude).abs() < 1e-12);
}

#[test]
fn wgs_extractors_match_casacore_geodetic_position() {
    // casacore 3.7.1 MPosition::Convert, in radians and metres.
    let args = [
        s("WGS84"),
        f(-1601185.0),
        f(-5041977.0),
        f(3554876.0),
        s("ITRF"),
    ];
    let expected = [-1.8782942236759, 0.594787570535321, 2114.43975738415];
    check_vector("meas.pos", &args, expected, 1e-6);
    let [lon, lat, height] = vector("meas.pos", &args);
    let xyz = &args[1..];
    for name in ["meas.wgsll", "meas.wgslonlat"] {
        check_vector(name, xyz, [lon, lat], 1e-12);
    }
    for name in ["meas.wgsh", "meas.wgsheight"] {
        assert!((scalar(name, xyz) - height).abs() < 1e-6, "{name}");
    }
    assert_eq!(vector("meas.wgsllh", xyz), [lon, lat, height]);
}

#[test]
fn pos_wgs84_to_itrf_roundtrip() {
    let args = [s("ITRF"), f(-1.879), f(0.595), f(2100.0), s("WGS84")];
    let expected = [-1604509.88681492, -5040113.0647732, 3555986.43345452];
    for name in ["meas.pos", "meas.position"] {
        check_vector(name, &args, expected, 1e-6);
    }
    let [x, y, z] = vector("meas.pos", &args);
    let [lon, lat, height] = vector("meas.pos", &[s("WGS84"), f(x), f(y), f(z), s("ITRF")]);
    assert!((lon + 1.879).abs() < 1e-8);
    assert!((lat - 0.595).abs() < 1e-8);
    assert!((height - 2100.0).abs() < 1.0);
}

#[test]
fn itrf_extractors_match_spherical_record_components() {
    let [x, y, z] = MPosition::new_wgs84(-1.879, 0.595, 2100.0).as_itrf();
    let args = [f(x), f(y), f(z), s("ITRF")];
    let lon = y.atan2(x);
    let lat = z.atan2(x.hypot(y));
    let radius = x.hypot(y).hypot(z);
    check_vector("meas.itrfxyz", &args, [x, y, z], 1e-12);
    for name in ["meas.itrfll", "meas.itrflonlat"] {
        check_vector(name, &args, [lon, lat], 1e-12);
    }
    for name in ["meas.itrfh", "meas.itrfheight"] {
        assert!((scalar(name, &args) - radius).abs() < 1e-6, "{name}");
    }
    let [a, b, r] = vector("meas.itrfllh", &args);
    assert!((a - lon).abs() < 1e-12);
    assert!((b - lat).abs() < 1e-12);
    assert!((r - radius).abs() < 1e-6);
}

#[test]
fn wgsxyz_alias_matches_casacore_raw_value_convention() {
    let (lon, lat, height) = (-1.879_f64, 0.595_f64, 2100.0);
    let expected = [
        lon.cos() * lat.cos() * height,
        lon.sin() * lat.cos() * height,
        lat.sin() * height,
    ];
    let args = [f(lon), f(lat), f(height), s("WGS84")];
    for name in ["meas.wgsxyz", "meas.wgs"] {
        check_vector(name, &args, expected, 1e-12);
    }
}

#[test]
fn doppler_radio_to_z() {
    for name in ["meas.doppler", "meas.redshift"] {
        for (radio, z) in [(0.0, 0.0), (0.5, 1.0)] {
            let args = [s("Z"), f(radio), s("RADIO")];
            for args in [&args[..2], &args[..]] {
                assert!((scalar(name, args) - z).abs() < 1e-10, "{name} {args:?}");
            }
        }
        assert!(
            (scalar(name, &[s("RATIO"), f(0.3)]) - 0.7).abs() < 1e-15,
            "{name}"
        );
        assert!(
            (scalar(name, &[s("RATIO"), f(0.3), s("RADIO")]) - 0.7).abs() < 1e-15,
            "{name}"
        );
        assert!(
            scalar(name, &[s("Z"), ExprValue::Int(0)]).abs() < 1e-15,
            "{name}"
        );
    }
}

#[test]
fn doppler_from_signed_velocity() {
    // C++ TaQL uses relativistic beta for a velocity quantity.
    for name in ["meas.doppler", "meas.redshift"] {
        let ratio = scalar(name, &[s("RATIO"), q(50.0, "km/s")]);
        assert!(
            (ratio - 0.999_833_231_858_207_3).abs() < 1e-14,
            "{name}: {ratio}"
        );
        let beta = scalar(name, &[s("BETA"), q(-50_000.0, "m/s"), s("BARY")]);
        assert!(
            (beta + 0.000_166_782_047_599_076_02).abs() < 1e-15,
            "{name}: {beta}"
        );
    }
}

#[test]
fn doppler_from_observed_and_rest_frequencies() {
    for name in ["meas.doppler", "meas.redshift"] {
        for args in [
            vec![s("BETA"), q(1420.0, "MHz"), q(1.5, "GHz")],
            vec![s("BETA"), q(1420.0, "MHz"), s("LSRK"), q(1500.0, "MHz")],
        ] {
            let beta = scalar(name, &args);
            assert!(
                (beta - 0.054_753_422_088_880_58).abs() < 1e-14,
                "{name} {args:?}: {beta}"
            );
        }
        for rest in [f(1.42e9), ExprValue::Int(1_420_000_000)] {
            let z = scalar(name, &[s("Z"), q(1.5, "GHz"), s("LSRK"), rest]);
            assert!((z + 0.053_333_333_333_333_34).abs() < 1e-14, "{name}: {z}");
        }
    }
}

#[test]
fn doppler_allows_frequency_arity_before_row_evaluation() {
    use crate::taql::functions::validate_function_call;
    use crate::taql::{RecordExpressionType, Statement, parse, validate_record_expression};
    use crate::{ColumnSchema, Table, TableSchema};
    use casa_core::PrimitiveType;

    let schema =
        TableSchema::new(vec![ColumnSchema::scalar("freq", PrimitiveType::Float64)]).unwrap();
    let empty = Table::with_schema(schema);

    for name in ["meas.doppler", "meas.redshift"] {
        assert!(matches!(
            validate_function_call(name, 1),
            Err(TaqlError::ArgumentCount { .. })
        ));
        for arity in 2..=4 {
            validate_function_call(name, arity).unwrap();
        }
        assert!(matches!(
            validate_function_call(name, 5),
            Err(TaqlError::ArgumentCount { .. })
        ));

        for query in [
            format!("SELECT * WHERE {name}('RATIO', freq) < 1.0"),
            format!("SELECT * WHERE {name}('BETA', freq, 'LSRK', 1500MHz) < 1.0"),
        ] {
            let Statement::Select(select) = parse(&query).unwrap() else {
                panic!("expected Select for {query}");
            };
            let predicate = select.where_clause.as_ref().unwrap();
            assert!(
                matches!(
                    validate_record_expression(predicate, &empty),
                    Ok(RecordExpressionType::PossibleRowPredicate)
                ),
                "{query}"
            );
        }
        for query in [
            format!("SELECT * WHERE {name}('RATIO') < 1.0"),
            format!("SELECT * WHERE {name}('BETA', freq, 'LSRK', 1500MHz, 1) < 1.0"),
        ] {
            let Statement::Select(select) = parse(&query).unwrap() else {
                panic!("expected Select for {query}");
            };
            let predicate = select.where_clause.as_ref().unwrap();
            assert!(
                matches!(
                    validate_record_expression(predicate, &empty),
                    Err(TaqlError::ArgumentCount { .. })
                ),
                "{query}"
            );
        }
    }
}

#[test]
fn doppler_calc_handles_overloads_and_rejections_on_empty_table() {
    use crate::taql::{Statement, evaluate_calc, parse};
    use crate::{ColumnSchema, Table, TableSchema};
    use casa_core::PrimitiveType;
    use std::path::Path;

    let schema =
        TableSchema::new(vec![ColumnSchema::scalar("freq", PrimitiveType::Float64)]).unwrap();
    let empty = Table::with_schema(schema);
    let open = Some((Path::new("empty"), &empty));

    for name in ["meas.doppler", "meas.redshift"] {
        for (expr, expected) in [
            (
                format!("CALC {name}('RATIO', 50 'km/s') FROM empty"),
                0.999_833_231_858_207_3,
            ),
            (
                format!("CALC {name}('BETA', 1420MHz, 'LSRK', 1500MHz) FROM empty"),
                0.054_753_422_088_880_58,
            ),
            (format!("CALC {name}('RATIO', 0.3) FROM empty"), 0.7),
        ] {
            let Statement::Calc(calc) = parse(&expr).unwrap() else {
                panic!("expected Calc for {expr}");
            };
            let output = evaluate_calc(&calc, open).unwrap();
            assert_eq!(output.values.len(), 1, "{expr}");
            assert!(
                (float(name, &output.values[0]) - expected).abs() < 1e-14,
                "{expr}: {:?}",
                output.values[0]
            );
        }
        for expr in [
            format!("CALC {name}('BETA', false) FROM empty"),
            format!("CALC {name}('RATIO', 1420MHz, 'BAD', 1500MHz) FROM empty"),
        ] {
            let Statement::Calc(calc) = parse(&expr).unwrap() else {
                panic!("expected Calc for {expr}");
            };
            assert!(
                matches!(evaluate_calc(&calc, open), Err(TaqlError::TypeError { .. })),
                "{expr}"
            );
        }
        let expr = format!("CALC {name}('RATIO', 1420MHz, 'LSRK', 1500MHz, 1) FROM empty");
        let Statement::Calc(calc) = parse(&expr).unwrap() else {
            panic!("expected Calc for {expr}");
        };
        assert!(
            matches!(
                evaluate_calc(&calc, open),
                Err(TaqlError::ArgumentCount { .. })
            ),
            "{expr}"
        );
    }
}

#[test]
fn doppler_rejects_mismatched_quantity_inputs() {
    for name in ["meas.doppler", "meas.redshift"] {
        for args in [
            vec![s("Z"), q(1.0, "GHz")],
            vec![s("Z"), q(1.0, "km/s"), s("BARY"), f(1.4e9)],
        ] {
            assert!(
                matches!(
                    call_meas_function(name, &args),
                    Err(TaqlError::ArgumentCount { .. })
                ),
                "{name} {args:?}"
            );
        }
        for args in [
            vec![s("Z"), q(1.0, "GHz"), ExprValue::Bool(true)],
            vec![s("Z"), q(1.0, "GHz"), q(1.0, "km/s")],
            vec![s("Z"), q(1.0, "GHz"), q(21.0, "cm")],
            vec![s("Z"), q(1.0, "GHz"), s("BAD"), f(1.4e9)],
            vec![s("Z"), q(1.0, "GHz"), s("LSRK"), ExprValue::Bool(false)],
            vec![s("Z"), q(1.0, "km/s"), s("RADIO")],
            vec![s("Z"), q(1.0, "km/s"), s("BAD")],
            vec![s("BETA"), ExprValue::Bool(false)],
            vec![s("BETA"), ExprValue::Bool(true)],
            vec![s("BETA"), ExprValue::Bool(false), s("RADIO")],
            vec![s("RATIO"), ExprValue::DateTime(51544.5)],
            vec![s("RATIO"), q(0.3, "m/m")],
            vec![s("RATIO"), q(30.0, "%")],
            vec![s("RATIO"), f(0.3), s("BAD")],
            vec![s("RATIO"), f(0.3), s("LSRK")],
            vec![s("BAD"), f(0.3)],
        ] {
            assert!(
                matches!(
                    call_meas_function(name, &args),
                    Err(TaqlError::TypeError { .. })
                ),
                "{name} {args:?}"
            );
        }
    }
}

#[test]
fn same_frame_preserves_frequency_and_velocity() {
    for name in ["meas.freq", "meas.frequency"] {
        let hz = scalar(name, &[s("LSRK"), f(1.4e9), s("LSRK")]);
        assert!((hz - 1.4e9).abs() < 1.0, "{name}: {hz}");
    }
    for name in ["meas.radvel", "meas.radialvelocity"] {
        for speed in [0.0, 1000.0] {
            let actual = scalar(name, &[s("LSRK"), f(speed), s("LSRK")]);
            assert!((actual - speed).abs() < 0.01, "{name}: {actual}");
        }
    }
}

#[test]
fn freq_rest_with_radvel_matches_rest_helper() {
    let args = [
        s("REST"),
        f(1.4e9),
        s("LSRK"),
        f(50_000.0),
        s("LSRK"),
        f(1.0),
        f(0.5),
    ];
    let rest = scalar("meas.rest", &args[1..]);
    let via_freq = scalar("meas.freq", &args);
    assert!((rest - via_freq).abs() < 1e-6);
    assert!(rest > 1.4e9);
}

#[test]
fn rest_and_shift_with_doppler_radio() {
    let args = [f(2.0e8), s("LSRK"), f(0.5)];
    for name in ["meas.rest", "meas.restfreq", "meas.restfrequency"] {
        assert!((scalar(name, &args) - 4.0e8).abs() < 1e-3, "{name}");
    }
    for name in ["meas.shift", "meas.shiftfreq", "meas.shiftfrequency"] {
        assert!((scalar(name, &args) - 1.0e8).abs() < 1e-3, "{name}");
    }
}

#[test]
fn null_propagation() {
    let result = call_meas_function("meas.epoch", &[s("TAI"), ExprValue::Null]).unwrap();
    assert!(result.is_null());

    let result = call_meas_function("meas.dir", &[s("GALACTIC"), ExprValue::Null, f(0.0)]).unwrap();
    assert!(result.is_null());
}

// ── Error cases ──────────────────────────────────────────────────

#[test]
fn wrong_arity() {
    let err = call_meas_function("meas.epoch", &[s("TAI")]);
    assert!(matches!(err, Err(TaqlError::ArgumentCount { .. })));
}

#[test]
fn invalid_ref_string() {
    let err = call_meas_function("meas.epoch", &[s("BOGUS"), f(51544.5)]);
    assert!(matches!(err, Err(TaqlError::TypeError { .. })));
}

#[test]
fn unknown_meas_function() {
    let err = call_meas_function("meas.nonexistent", &[]);
    assert!(matches!(err, Err(TaqlError::UnknownFunction { .. })));
}
