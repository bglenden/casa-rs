// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for the measures module.

use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::doppler::{DopplerRef, MDoppler};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::{
    EpochRef, MEpoch, MPosition, MeasFrame, MeasureError, MeasuresProvider, MjdHighPrec,
    PositionRef, direction_from_record, direction_to_record, doppler_from_record,
    doppler_to_record, epoch_from_record, epoch_to_record, frequency_from_record,
    frequency_to_record, position_from_record, position_to_record,
};
use casa_core::{RecordField, RecordValue, ScalarValue, Value};

const SECONDS_PER_DAY: f64 = 86_400.0;

// J2000.0 epoch: 2000 January 1.5 TT = MJD 51544.5
const J2000_MJD: f64 = 51544.5;

#[derive(Debug)]
struct FixedLeapSeconds;

impl MeasuresProvider for FixedLeapSeconds {
    fn eop_values(&self, _utc_mjd: f64) -> Result<Option<casa_core::measures::EopValues>, String> {
        Ok(Some(casa_core::measures::EopValues {
            dut1_seconds: 0.0,
            x_arcsec: 0.0,
            y_arcsec: 0.0,
            dx_mas: 0.0,
            dy_mas: 0.0,
            is_predicted: false,
        }))
    }

    fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
        Ok(32.0)
    }

    fn utc_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, String> {
        Ok(tai_mjd - 32.0 / SECONDS_PER_DAY)
    }
}

fn test_measures() -> Arc<dyn MeasuresProvider> {
    Arc::new(FixedLeapSeconds)
}

fn close(a: f64, b: f64, tol: f64) -> bool {
    (a - b).abs() < tol
}

// ==========================================================================
// MjdHighPrec
// ==========================================================================

#[test]
fn mjd_normalization_negative_frac() {
    let m = MjdHighPrec::new(51545.0, -0.3);
    assert!(close(m.day(), 51544.0, 1e-15));
    assert!(close(m.frac(), 0.7, 1e-15));
    assert_eq!(MjdHighPrec::from_mjd(-1e-17), MjdHighPrec::new(0.0, 0.0));
}

#[test]
fn mjd_precision_better_than_single_f64() {
    // Two dates 0.1 microsecond apart — hard to distinguish in a single f64
    // for large MJDs, but the (day, frac) representation keeps them separate.
    let a = MjdHighPrec::new(99999.0, 0.5);
    let b = MjdHighPrec::new(99999.0, 0.5 + 1e-12); // ~0.086 μs
    let diff_days = b - a;
    assert!(close(diff_days, 1e-12, 1e-15), "diff = {diff_days}");
}

// ==========================================================================
// EpochRef parsing
// ==========================================================================

#[test]
fn epoch_ref_all_12_roundtrip() {
    for r in EpochRef::ALL {
        let parsed: EpochRef = r.as_str().parse().unwrap();
        assert_eq!(parsed, r);
    }
}

#[test]
fn epoch_ref_synonyms() {
    assert_eq!("IAT".parse::<EpochRef>().unwrap(), EpochRef::TAI);
    assert_eq!("TDT".parse::<EpochRef>().unwrap(), EpochRef::TT);
    assert_eq!("ET".parse::<EpochRef>().unwrap(), EpochRef::TT);
    assert_eq!("UT".parse::<EpochRef>().unwrap(), EpochRef::UT1);
    assert_eq!("GMST".parse::<EpochRef>().unwrap(), EpochRef::GMST1);
}

#[test]
fn epoch_ref_case_insensitive() {
    assert_eq!("utc".parse::<EpochRef>().unwrap(), EpochRef::UTC);
    assert_eq!("Tai".parse::<EpochRef>().unwrap(), EpochRef::TAI);
}

// ==========================================================================
// Epoch conversions
// ==========================================================================

#[test]
fn utc_to_tai_j2000() {
    // At J2000.0, TAI−UTC = 32 seconds (leap seconds accumulated by 1999-01-01).
    let utc = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new().with_measures(test_measures());
    let tai = utc.convert_to(EpochRef::TAI, &frame).unwrap();

    let diff_s = (tai.value().as_mjd() - utc.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        close(diff_s, 32.0, 0.01),
        "TAI−UTC = {diff_s}s, expected 32s"
    );
}

#[test]
fn tai_to_tt() {
    // TT = TAI + 32.184s
    let tai = MEpoch::from_mjd(J2000_MJD, EpochRef::TAI);
    let frame = MeasFrame::new();
    let tt = tai.convert_to(EpochRef::TT, &frame).unwrap();

    let diff_s = (tt.value().as_mjd() - tai.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        close(diff_s, 32.184, 0.001),
        "TT−TAI = {diff_s}s, expected 32.184s"
    );
}

#[test]
fn tai_tt_preserve_submicrosecond_intervals() {
    let frame = MeasFrame::new();
    let a = MjdHighPrec::new(60_000.0, 0.5);
    let b = MjdHighPrec::new(60_000.0, 0.5 + 1e-12);
    for (source, target) in [(EpochRef::TAI, EpochRef::TT), (EpochRef::TT, EpochRef::TAI)] {
        let convert = |value| {
            MEpoch::new(value, source)
                .convert_to(target, &frame)
                .unwrap()
                .value()
        };
        assert!(
            close(convert(b) - convert(a), 1e-12, 1e-15),
            "{source} to {target}"
        );
    }
}

#[test]
fn tt_razing_uses_the_converted_tai_day() {
    // The stored f64 is about 106 ns short of TAI midnight. CASA 6.7.6.14
    // returns day 59999 for this R_TDT input and 60000 for its next neighbor.
    let tt = 60_000.000_372_5_f64;
    for (input, expected) in [(tt, 59_999.0), (tt.next_up(), 60_000.0)] {
        let tai = MEpoch::from_mjd(input, EpochRef::TT)
            .with_razing(true)
            .convert_to(EpochRef::TAI, &MeasFrame::new())
            .unwrap();
        assert_eq!(tai.value().as_mjd(), expected);
    }
}

#[test]
fn tt_to_tai_normalizes_a_fraction_rounded_to_one() {
    // The last representable TT fraction before TAI midnight leaves a
    // negative remainder so small that adding one day rounds to exactly 1.
    let fraction = (32.184 / SECONDS_PER_DAY).next_down();
    let tt = MEpoch::new(MjdHighPrec::new(60_000.0, fraction), EpochRef::TT);
    let tai = tt.convert_to(EpochRef::TAI, &MeasFrame::new()).unwrap();
    assert_eq!(tai.value(), MjdHighPrec::new(60_000.0, 0.0));
}

#[test]
fn utc_to_tt_chained() {
    // UTC → TAI → TT: total offset = 32 + 32.184 = 64.184s
    let utc = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new().with_measures(test_measures());
    let tt = utc.convert_to(EpochRef::TT, &frame).unwrap();

    let diff_s = (tt.value().as_mjd() - utc.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        close(diff_s, 64.184, 0.01),
        "TT−UTC = {diff_s}s, expected 64.184s"
    );
}

#[test]
fn tt_to_tdb_small_periodic() {
    // TDB−TT is a small periodic term, maximum ~1.7ms.
    let tt = MEpoch::from_mjd(J2000_MJD, EpochRef::TT);
    let frame = MeasFrame::new();
    let tdb = tt.convert_to(EpochRef::TDB, &frame).unwrap();

    let diff_s = (tdb.value().as_mjd() - tt.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        diff_s.abs() < 0.002,
        "TDB−TT = {diff_s}s, expected |diff| < 2ms"
    );
}

#[test]
fn tt_to_tcg() {
    // TCG runs faster than TT by the rate LG = 6.969290134e-10.
    // Over time since J2000, TCG−TT accumulates.
    let tt = MEpoch::from_mjd(J2000_MJD, EpochRef::TT);
    let frame = MeasFrame::new();
    let tcg = tt.convert_to(EpochRef::TCG, &frame).unwrap();

    // At J2000, the difference should be very small (sub-second).
    let diff_s = (tcg.value().as_mjd() - tt.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        diff_s.abs() < 1.0,
        "TCG−TT at J2000 = {diff_s}s, expected < 1s"
    );
}

#[test]
fn tdb_to_tcb() {
    let tdb = MEpoch::from_mjd(J2000_MJD, EpochRef::TDB);
    let frame = MeasFrame::new();
    let tcb = tdb.convert_to(EpochRef::TCB, &frame).unwrap();

    // TCB runs faster than TDB. At J2000, there's an accumulated difference.
    let diff_s = (tcb.value().as_mjd() - tdb.value().as_mjd()) * SECONDS_PER_DAY;
    // The difference depends on epoch — just check it's reasonable.
    assert!(diff_s.abs() < 100.0, "TCB−TDB at J2000 = {diff_s}s");
}

#[test]
fn roundtrip_utc_tai_tt_tdb_and_back() {
    let utc = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new().with_measures(test_measures());

    let tai = utc.convert_to(EpochRef::TAI, &frame).unwrap();
    let tt = tai.convert_to(EpochRef::TT, &frame).unwrap();
    let tdb = tt.convert_to(EpochRef::TDB, &frame).unwrap();
    let tt2 = tdb.convert_to(EpochRef::TT, &frame).unwrap();
    let tai2 = tt2.convert_to(EpochRef::TAI, &frame).unwrap();
    let utc2 = tai2.convert_to(EpochRef::UTC, &frame).unwrap();

    let diff_s = (utc2.value().as_mjd() - utc.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        diff_s.abs() < 1e-6,
        "Roundtrip error = {diff_s}s, expected < 1μs"
    );
}

#[test]
fn ut1_to_utc_with_dut1() {
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let dut1 = 0.3; // UT1−UTC = +0.3s (example value)
    let frame = MeasFrame::new().with_dut1(dut1);

    let utc = ut1.convert_to(EpochRef::UTC, &frame).unwrap();
    let diff_s = (ut1.value().as_mjd() - utc.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(
        close(diff_s, dut1, 1e-3),
        "UT1−UTC = {diff_s}s, expected {dut1}s"
    );
}

#[test]
fn utc_to_ut1_inverse() {
    let utc = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let dut1 = -0.15;
    let frame = MeasFrame::new().with_dut1(dut1);

    let ut1 = utc.convert_to(EpochRef::UT1, &frame).unwrap();
    let utc2 = ut1.convert_to(EpochRef::UTC, &frame).unwrap();

    let diff_s = (utc2.value().as_mjd() - utc.value().as_mjd()) * SECONDS_PER_DAY;
    assert!(diff_s.abs() < 1e-12, "UTC roundtrip error = {diff_s}s");
}

#[test]
fn ut1_without_dut1_is_error() {
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let frame = MeasFrame::new(); // no dUT1 set
    let result = ut1.convert_to(EpochRef::UTC, &frame);
    assert!(matches!(result, Err(MeasureError::MissingFrameData { .. })));
}

#[test]
fn ut1_to_gmst1() {
    // UT1 → GMST1 needs no frame data: casacore's IAU 1982 GMST of UT1.
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let gmst = ut1.convert_to(EpochRef::GMST1, &MeasFrame::new()).unwrap();
    // casacore counts sidereal days: UT1 51544.5 is GMST1 58257.779 (#850).
    assert_eq!(gmst.value().day(), 58_257.0);
    let expected_frac = 0.5 + 24_110.548_41 / SECONDS_PER_DAY;
    assert!(
        (gmst.value().frac() - expected_frac).abs() < 1e-15,
        "GMST frac = {}",
        gmst.value().frac()
    );
}

#[test]
fn gmst1_to_lmst_with_position() {
    let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let frame = MeasFrame::new()
        .with_dut1(0.3)
        .with_position(vla.clone())
        .with_measures(test_measures());

    let gmst = ut1.convert_to(EpochRef::GMST1, &frame).unwrap();
    let lmst = gmst.convert_to(EpochRef::LMST, &frame).unwrap();

    // LMST = GMST + longitude/(2π)
    let lon_turns = vla.longitude_rad() / (2.0 * std::f64::consts::PI);
    let expected_frac = gmst.value().frac() + lon_turns;
    // Normalize to [0, 1)
    let expected_frac = expected_frac - expected_frac.floor();
    let actual_frac = lmst.value().frac();
    let actual_frac = actual_frac - actual_frac.floor();

    assert!(
        close(actual_frac, expected_frac, 1e-10),
        "LMST frac = {actual_frac}, expected {expected_frac}"
    );
}

#[test]
fn tt_to_local_mean_sidereal_time_and_back() {
    // At J2000 UT1, TT leads by 32 s (TAI−UTC) plus 32.184 s minus dUT1.
    // East longitude carries the sidereal epoch into the next day.
    let frame = MeasFrame::new()
        .with_measures(test_measures())
        .with_dut1(0.25)
        .with_position(MPosition::new_itrf(0.0, 6_378_137.0, 0.0));
    let tt = MEpoch::from_mjd(J2000_MJD + (64.184 - 0.25) / SECONDS_PER_DAY, EpochRef::TT);
    let local = tt.convert_to(EpochRef::LMST, &frame).unwrap();
    let expected = MjdHighPrec::new(58_258.0, (24_110.548_41 - 21_600.0) / SECONDS_PER_DAY);
    assert!((local.value() - expected).abs() * SECONDS_PER_DAY < 2e-6);
    let back = local.convert_to(EpochRef::TT, &frame).unwrap();
    assert!((back.value() - tt.value()).abs() * SECONDS_PER_DAY < 2e-6);
}

#[test]
fn ut1_to_gast() {
    let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let frame = MeasFrame::new()
        .with_dut1(0.3)
        .with_position(vla)
        .with_measures(test_measures());

    let gast = ut1.convert_to(EpochRef::GAST, &frame).unwrap();
    // GAST should be a fractional-day value — check it's in [0, 1)
    assert!(
        gast.value().frac() >= 0.0 && gast.value().frac() < 1.0,
        "GAST frac = {}",
        gast.value().frac()
    );
    // GAST should differ from GMST by the equation of equinoxes (~seconds)
    let gmst = ut1.convert_to(EpochRef::GMST1, &frame).unwrap();
    let diff_s = (gast.value().frac() - gmst.value().frac()).abs() * SECONDS_PER_DAY;
    assert!(
        diff_s < 2.0,
        "GAST-GMST = {diff_s}s, expected < 2s (equation of equinoxes)"
    );
}

#[test]
fn gast_to_last_with_position() {
    let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let frame = MeasFrame::new().with_dut1(0.3).with_position(vla.clone());

    let gast = ut1.convert_to(EpochRef::GAST, &frame).unwrap();
    let last = gast.convert_to(EpochRef::LAST, &frame).unwrap();

    // LAST = GAST + longitude/(2π)
    let lon_turns = vla.longitude_rad() / (2.0 * std::f64::consts::PI);
    let expected_frac = gast.value().frac() + lon_turns;
    let expected_frac = expected_frac - expected_frac.floor();
    let actual_frac = last.value().frac();
    let actual_frac = actual_frac - actual_frac.floor();

    assert!(
        close(actual_frac, expected_frac, 1e-10),
        "LAST frac = {actual_frac}, expected {expected_frac}"
    );
}

#[test]
fn gmst1_to_ut1_roundtrip() {
    let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let ut1 = MEpoch::from_mjd(J2000_MJD, EpochRef::UT1);
    let frame = MeasFrame::new()
        .with_dut1(0.3)
        .with_position(vla)
        .with_measures(test_measures());

    let gmst = ut1.convert_to(EpochRef::GMST1, &frame).unwrap();
    let ut1_back = gmst.convert_to(EpochRef::UT1, &frame).unwrap();

    let diff_s = (ut1_back.value().as_mjd() - ut1.value().as_mjd()).abs() * SECONDS_PER_DAY;
    assert!(
        diff_s < 1e-3,
        "GMST1→UT1 roundtrip error = {diff_s}s, expected < 1ms"
    );
}

#[test]
fn identity_conversion() {
    let utc = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new();
    let utc2 = utc.convert_to(EpochRef::UTC, &frame).unwrap();
    assert!((utc2.value().as_mjd() - utc.value().as_mjd()).abs() < 1e-15);
}

// ==========================================================================
// Position conversions
// ==========================================================================

#[test]
fn itrf_to_wgs84_vla() {
    // VLA site coordinates
    let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let wgs = vla.convert_to(PositionRef::WGS84).unwrap();

    // Expected: roughly lon=-107.6°, lat=34.1°
    let lon_deg = wgs.values()[0].to_degrees();
    let lat_deg = wgs.values()[1].to_degrees();

    assert!(
        close(lon_deg, -107.6, 0.2),
        "lon = {lon_deg}°, expected ~-107.6°"
    );
    assert!(
        close(lat_deg, 34.1, 0.2),
        "lat = {lat_deg}°, expected ~34.1°"
    );
}

#[test]
fn wgs84_to_itrf_roundtrip() {
    let wgs = MPosition::new_wgs84(-107.6_f64.to_radians(), 34.1_f64.to_radians(), 2124.0);
    let itrf = wgs.convert_to(PositionRef::ITRF).unwrap();
    let wgs2 = itrf.convert_to(PositionRef::WGS84).unwrap();

    let tolerances = [1e-10, 1e-10, 1e-4];
    for (i, tolerance) in tolerances.iter().enumerate() {
        assert!(
            (wgs2.values()[i] - wgs.values()[i]).abs() < *tolerance,
            "coord {i}: {} vs {}",
            wgs2.values()[i],
            wgs.values()[i]
        );
    }
}

#[test]
fn equator_prime_meridian() {
    // Point on the equator at prime meridian, sea level
    let wgs = MPosition::new_wgs84(0.0, 0.0, 0.0);
    let itrf = wgs.convert_to(PositionRef::ITRF).unwrap();

    // x should be approximately Earth's equatorial radius (~6378137 m)
    // y and z should be ~0
    assert!(
        close(itrf.values()[0], 6_378_137.0, 1.0),
        "x = {}",
        itrf.values()[0]
    );
    assert!(itrf.values()[1].abs() < 1.0, "y = {}", itrf.values()[1]);
    assert!(itrf.values()[2].abs() < 1.0, "z = {}", itrf.values()[2]);
}

#[test]
fn north_pole() {
    let wgs = MPosition::new_wgs84(0.0, std::f64::consts::FRAC_PI_2, 0.0);
    let itrf = wgs.convert_to(PositionRef::ITRF).unwrap();

    // x, y should be ~0; z should be approximately Earth's polar radius (~6356752 m)
    assert!(itrf.values()[0].abs() < 1.0, "x = {}", itrf.values()[0]);
    assert!(itrf.values()[1].abs() < 1.0, "y = {}", itrf.values()[1]);
    assert!(
        close(itrf.values()[2], 6_356_752.0, 2.0),
        "z = {}",
        itrf.values()[2]
    );
}

#[test]
fn itrf_height_near_the_polar_axis() {
    // Half a metre off the axis still exercises a nonzero horizontal component.
    let xyz = [0.5, 0.0, -6_359_587.314_245_179];
    let (_, _, expected) = sofars::coords::gc2gd(1, xyz).unwrap();
    let position = MPosition::new_itrf(xyz[0], xyz[1], xyz[2]);
    let height = position.convert_to(PositionRef::WGS84).unwrap().values()[2];
    assert!(close(height, expected, 1e-6), "{height} m vs {expected} m");
}

// ==========================================================================
// Record serialization
// ==========================================================================

#[test]
fn epoch_record_roundtrip() {
    for ref_type in [EpochRef::UTC, EpochRef::TAI, EpochRef::TT, EpochRef::TDB] {
        let epoch = MEpoch::from_mjd(J2000_MJD, ref_type);
        let rec = epoch_to_record(&epoch);
        let decoded = epoch_from_record(&rec).unwrap();

        assert_eq!(decoded.refer(), ref_type);
        assert!(
            close(decoded.value().as_mjd(), J2000_MJD, 1e-12),
            "MJD roundtrip failed for {ref_type}"
        );
    }
}

#[test]
fn position_record_roundtrip_itrf() {
    let pos = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
    let rec = position_to_record(&pos);
    let decoded = position_from_record(&rec).unwrap();

    assert_eq!(decoded.refer(), PositionRef::ITRF);
    let orig = pos.values();
    let dec = decoded.values();
    for i in 0..3 {
        assert!(
            close(orig[i], dec[i], 1e-8),
            "ITRF coord {i}: {:.9} vs {:.9}",
            orig[i],
            dec[i]
        );
    }
}

#[test]
fn position_record_roundtrip_wgs84() {
    for height in [-89.0, 0.0, 743.56899, 2124.0] {
        let pos = MPosition::new_wgs84(-107.6_f64.to_radians(), 34.1_f64.to_radians(), height);
        let decoded = position_from_record(&position_to_record(&pos)).unwrap();
        assert_eq!(decoded.refer(), PositionRef::WGS84);
        assert_eq!(decoded.values(), pos.values());
    }
}

#[test]
fn epoch_record_cpp_compatible_field_names() {
    let epoch = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let rec = epoch_to_record(&epoch);

    // Verify expected field names match C++ MeasureHolder format
    assert!(rec.get("type").is_some(), "missing 'type' field");
    assert!(rec.get("refer").is_some(), "missing 'refer' field");
    assert!(rec.get("m0").is_some(), "missing 'm0' field");
}

#[test]
fn position_record_cpp_compatible_field_names() {
    let pos = MPosition::new_itrf(1.0, 2.0, 3.0);
    let rec = position_to_record(&pos);

    assert!(rec.get("type").is_some());
    assert!(rec.get("refer").is_some());
    assert!(rec.get("m0").is_some());
    assert!(rec.get("m1").is_some());
    assert!(rec.get("m2").is_some());
}

// ==========================================================================
// MEpoch from_quantity
// ==========================================================================

#[test]
fn epoch_from_quantity() {
    let q = casa_core::quanta::Quantity::new(J2000_MJD, "d").unwrap();
    let epoch = MEpoch::from_quantity(&q, EpochRef::UTC).unwrap();
    assert!(close(epoch.value().as_mjd(), J2000_MJD, 1e-12));
}

#[test]
fn epoch_from_quantity_wrong_units() {
    let q = casa_core::quanta::Quantity::new(1.0, "m").unwrap();
    let result = MEpoch::from_quantity(&q, EpochRef::UTC);
    assert!(matches!(
        result,
        Err(MeasureError::NonConformantUnit { .. })
    ));
}

// ==========================================================================
// Helper: angular separation between two unit-vector directions
// ==========================================================================

fn angular_sep(a: &[f64; 3], b: &[f64; 3]) -> f64 {
    let dot = a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
    dot.clamp(-1.0, 1.0).acos()
}

// ==========================================================================
// MDoppler conversions
// ==========================================================================

#[test]
fn doppler_radio_to_ratio() {
    // RADIO(0.5) means v/c = 0.5, so ratio = 1 - 0.5 = 0.5
    let d = MDoppler::new(0.5, DopplerRef::RADIO);
    let frame = MeasFrame::new();
    let ratio = d.convert_to(DopplerRef::RATIO, &frame).unwrap();
    assert!(close(ratio.value(), 0.5, 1e-12), "got {}", ratio.value());
}

#[test]
fn doppler_z_to_ratio() {
    // Z(1.0) → ratio = 1/(1+z) = 0.5
    let d = MDoppler::new(1.0, DopplerRef::Z);
    let frame = MeasFrame::new();
    let ratio = d.convert_to(DopplerRef::RATIO, &frame).unwrap();
    assert!(close(ratio.value(), 0.5, 1e-12), "got {}", ratio.value());
}

#[test]
fn doppler_beta_to_ratio() {
    // BETA(0.6) → ratio = √((1-0.6)/(1+0.6)) = √(0.4/1.6) = √0.25 = 0.5
    let d = MDoppler::new(0.6, DopplerRef::BETA);
    let frame = MeasFrame::new();
    let ratio = d.convert_to(DopplerRef::RATIO, &frame).unwrap();
    let expected = ((1.0_f64 - 0.6) / (1.0 + 0.6)).sqrt();
    assert!(
        close(ratio.value(), expected, 1e-12),
        "got {}, expected {}",
        ratio.value(),
        expected
    );
}

#[test]
fn doppler_gamma_to_ratio() {
    // GAMMA(2.0) → β = √(1 - 1/γ²) = √(1 - 0.25) = √0.75
    // ratio = √((1-β)/(1+β))
    let gamma = 2.0_f64;
    let beta = (1.0 - 1.0 / (gamma * gamma)).sqrt();
    let expected_ratio = ((1.0 - beta) / (1.0 + beta)).sqrt();

    let d = MDoppler::new(gamma, DopplerRef::GAMMA);
    let frame = MeasFrame::new();
    let ratio = d.convert_to(DopplerRef::RATIO, &frame).unwrap();
    assert!(
        close(ratio.value(), expected_ratio, 1e-12),
        "got {}, expected {}",
        ratio.value(),
        expected_ratio
    );
}

#[test]
fn doppler_radio_z_roundtrip() {
    let d = MDoppler::new(0.3, DopplerRef::RADIO);
    let frame = MeasFrame::new();
    let z = d.convert_to(DopplerRef::Z, &frame).unwrap();
    let back = z.convert_to(DopplerRef::RADIO, &frame).unwrap();
    assert!(
        close(back.value(), 0.3, 1e-12),
        "roundtrip: got {}, expected 0.3",
        back.value()
    );
}

#[test]
fn doppler_all_through_ratio_roundtrip() {
    let frame = MeasFrame::new();
    let test_values = [
        (DopplerRef::RADIO, 0.3),
        (DopplerRef::Z, 0.5),
        (DopplerRef::BETA, 0.4),
        (DopplerRef::GAMMA, 1.5),
    ];
    for (ref_type, val) in test_values {
        let d = MDoppler::new(val, ref_type);
        let ratio = d.convert_to(DopplerRef::RATIO, &frame).unwrap();
        let back = ratio.convert_to(ref_type, &frame).unwrap();
        assert!(
            close(back.value(), val, 1e-12),
            "{ref_type}: roundtrip {val} → {} → {}",
            ratio.value(),
            back.value()
        );
    }
}

#[test]
fn doppler_identity() {
    let d = MDoppler::new(0.42, DopplerRef::RADIO);
    let frame = MeasFrame::new();
    let same = d.convert_to(DopplerRef::RADIO, &frame).unwrap();
    assert!(
        close(same.value(), 0.42, 1e-15),
        "identity: got {}",
        same.value()
    );
}

#[test]
fn doppler_record_roundtrip() {
    let frame = MeasFrame::new();
    for (ref_type, val) in [(DopplerRef::RADIO, 0.3), (DopplerRef::Z, 1.0)] {
        let d = MDoppler::new(val, ref_type);
        let rec = doppler_to_record(&d);
        let decoded = doppler_from_record(&rec).unwrap();
        assert_eq!(decoded.refer(), ref_type);
        assert!(
            close(decoded.value(), val, 1e-12),
            "{ref_type}: {val} roundtrip got {}",
            decoded.value()
        );
        let _ = d.convert_to(DopplerRef::RATIO, &frame).unwrap(); // smoke test
    }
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

#[test]
fn spectral_record_doppler_from_casa() {
    // CASA 6.7.6.14 me.doppler("RADIO", "12.5km/s") and me.tofrequency
    // with a rest frequency of 1420 MHz.
    let radio = spectral_record("doppler", "RADIO", 12_500., "m/s");
    let decoded = doppler_from_record(&radio).unwrap();
    assert!(close(
        decoded.shift_frequency_hz(1.42e9),
        1_419_940_792.373_102_2,
        1e-6
    ));

    let relativistic = spectral_record("doppler", "TRUE", -12.5, "km/s");
    let decoded = doppler_from_record(&relativistic).unwrap();
    assert_eq!(decoded.refer(), DopplerRef::BETA);
    assert!(close(decoded.value(), -12_500. / 299_792_458., 1e-18));

    let optical = spectral_record("doppler", "OPTICAL", 25., "%");
    let decoded = doppler_from_record(&optical).unwrap();
    assert_eq!(decoded.refer(), DopplerRef::Z);
    assert_eq!(decoded.value(), 0.25);
}

#[test]
fn spectral_record_radial_velocity_in_meters_per_second() {
    for (value, unit, expected) in [(-12.5, "km/s", -12_500.), (3., "cm/s", 0.03)] {
        let rv = spectral_record("radialvelocity", "BARY", value, unit);
        let decoded = casa_core::measures::radial_velocity_from_record(&rv).unwrap();
        assert_eq!(decoded.ms(), expected);
        assert_eq!(decoded.refer().as_str(), "BARY");
    }
}

#[test]
fn spectral_record_requires_a_compatible_unit_even_at_zero() {
    let mut doppler = spectral_record("doppler", "RADIO", 0., "");
    assert_eq!(doppler_from_record(&doppler).unwrap().value(), 0.);
    let Value::Record(m0) = doppler.get_mut("m0").unwrap() else {
        unreachable!()
    };
    m0.remove("unit");
    assert!(matches!(
        doppler_from_record(&doppler),
        Err(MeasureError::InvalidRecord { .. })
    ));

    let wrong = spectral_record("doppler", "RADIO", 0., "Hz");
    assert!(doppler_from_record(&wrong).is_err());
    let unitless = spectral_record("radialvelocity", "LSRK", 0., "");
    assert!(casa_core::measures::radial_velocity_from_record(&unitless).is_err());
}

#[test]
fn spectral_record_has_one_quantity() {
    let mut frequency = spectral_record("FREQUENCY", "LSRK", 1.5, "GHz");
    assert_eq!(frequency_from_record(&frequency).unwrap().hz(), 1.5e9);
    frequency.upsert("m1", frequency.get("m0").unwrap().clone());
    assert!(matches!(
        frequency_from_record(&frequency),
        Err(MeasureError::InvalidRecord { .. })
    ));
}

// ==========================================================================
// MDirection conversions
// ==========================================================================

#[test]
fn direction_j2000_to_galactic() {
    // Galactic center (l=0, b=0) in J2000 ≈ RA 266.4°, Dec -28.9°
    let gc = MDirection::from_angles(0.0, 0.0, DirectionRef::GALACTIC);
    let frame = MeasFrame::new();
    let j2000 = gc.convert_to(DirectionRef::J2000, &frame).unwrap();

    let (ra, dec) = j2000.as_angles();
    let ra_deg = ra.to_degrees().rem_euclid(360.0);
    let dec_deg = dec.to_degrees();

    assert!(
        close(ra_deg, 266.4, 1.0),
        "RA = {ra_deg}°, expected ~266.4°"
    );
    assert!(
        close(dec_deg, -28.9, 1.0),
        "Dec = {dec_deg}°, expected ~-28.9°"
    );
}

#[test]
fn direction_galactic_roundtrip() {
    let dir = MDirection::from_angles(1.23, 0.45, DirectionRef::J2000);
    let frame = MeasFrame::new();
    let gal = dir.convert_to(DirectionRef::GALACTIC, &frame).unwrap();
    let back = gal.convert_to(DirectionRef::J2000, &frame).unwrap();

    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-13,
        "J2000→GAL→J2000 angular sep = {sep} rad, expected < 1e-13"
    );
}

#[test]
fn direction_icrs_j2000_close() {
    // ICRS and J2000 differ by < 20 mas (frame tie rotation ~17 mas)
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new();
    let icrs = dir.convert_to(DirectionRef::ICRS, &frame).unwrap();

    let sep = angular_sep(&dir.cosines(), &icrs.cosines());
    let sep_mas = sep.to_degrees() * 3_600_000.0;
    assert!(
        sep_mas < 20.0,
        "J2000 vs ICRS = {sep_mas} mas, expected < 20 mas"
    );
}

#[test]
fn direction_supergal_roundtrip() {
    let dir = MDirection::from_angles(0.5, 0.3, DirectionRef::GALACTIC);
    let frame = MeasFrame::new();
    let sg = dir.convert_to(DirectionRef::SUPERGAL, &frame).unwrap();
    let back = sg.convert_to(DirectionRef::GALACTIC, &frame).unwrap();

    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-7,
        "GAL→SUPERGAL→GAL angular sep = {sep} rad, expected < 1e-7"
    );
}

#[test]
fn direction_azel_azelsw_flip() {
    use std::f64::consts::PI;
    // AZEL(az, el) → AZELSW should have az+π (modulo 2π)
    let az = 1.0;
    let el = 0.5;
    let dir = MDirection::from_angles(az, el, DirectionRef::AZEL);
    let frame = MeasFrame::new();
    let sw = dir.convert_to(DirectionRef::AZELSW, &frame).unwrap();

    let (sw_az, sw_el) = sw.as_angles();
    let expected_az = (az + PI).rem_euclid(2.0 * PI);
    let actual_az = sw_az.rem_euclid(2.0 * PI);

    assert!(
        close(actual_az, expected_az, 1e-12),
        "AZELSW az = {actual_az}, expected {expected_az}"
    );
    assert!(
        close(sw_el, el, 1e-12),
        "AZELSW el = {sw_el}, expected {el}"
    );
}

#[test]
fn direction_j2000_jmean_needs_epoch() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new(); // no epoch
    let result = dir.convert_to(DirectionRef::JMEAN, &frame);
    assert!(
        matches!(result, Err(MeasureError::MissingFrameData { .. })),
        "expected MissingFrameData, got {result:?}"
    );
}

#[test]
fn frame_rotation_resolves_ut1_offsets_and_razes_local_sidereal_time() {
    let ut1 = |day| MEpoch::from_mjd(day, EpochRef::UT1);
    let frame = MeasFrame::new()
        .with_measures(test_measures())
        .with_position(MPosition::new_itrf(0., 6_371_200., 0.))
        .with_epoch(ut1(59032.));
    let source = MDirection::from_angles(0., 0., DirectionRef::TOPO);
    let hour_angle = |f: &MeasFrame| {
        source
            .convert_to(DirectionRef::HADEC, f)
            .unwrap()
            .as_angles()
            .0
    };
    let original = hour_angle(&frame);
    let frame = frame.with_epoch(ut1(59031.75).with_offset(ut1(0.25)));
    assert_eq!(hour_angle(&frame), original);

    let frame = frame.with_epoch(ut1(59032.25));
    let change = sofars::vm::anpm(hour_angle(&frame) - original);
    assert!(close(change, std::f64::consts::FRAC_PI_2, 0.005));
    // A whole LAST day yields zero hour angle for this source with no polar
    // motion, even though the site is at 90 degrees east.
    let frame = frame.with_epoch(ut1(59032.25).with_razing(true));
    assert!(hour_angle(&frame).abs() < 1e-14);
}

#[test]
fn frame_precession_resolves_tt_offsets_before_razing() {
    let tt = |day| MEpoch::from_mjd(day, EpochRef::TT);
    let source = MDirection::from_angles(1.2, 0.4, DirectionRef::J2000);
    let mean = |f: &MeasFrame| source.convert_to(DirectionRef::JMEAN, f).unwrap().cosines();
    let frame = MeasFrame::new().with_epoch(tt(59032.));
    let original = mean(&frame);
    let frame = frame.with_epoch(tt(58849.).with_offset(tt(183.)));
    assert_eq!(mean(&frame), original);

    let shifted = tt(59031.75).with_offset(tt(0.5));
    let frame = frame.with_epoch(shifted.clone());
    assert!(angular_sep(&mean(&frame), &original) > 1e-7);
    let frame = frame.with_epoch(shifted.with_razing(true));
    assert_eq!(mean(&frame), original);
}

#[test]
fn direction_jmean_jtrue_roundtrip() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let epoch = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new()
        .with_epoch(epoch)
        .with_measures(test_measures());

    let jmean = dir.convert_to(DirectionRef::JMEAN, &frame).unwrap();
    let jtrue = jmean.convert_to(DirectionRef::JTRUE, &frame).unwrap();
    let back = jtrue
        .convert_to(DirectionRef::JMEAN, &frame)
        .unwrap()
        .convert_to(DirectionRef::J2000, &frame)
        .unwrap();

    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-10,
        "J2000→JMEAN→JTRUE→JMEAN→J2000 angular sep = {sep} rad, expected < 1e-10"
    );
}

#[test]
fn direction_ecliptic_roundtrip() {
    let dir = MDirection::from_angles(2.0, -0.3, DirectionRef::J2000);
    let epoch = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    let frame = MeasFrame::new().with_epoch(epoch);

    let ecl = dir.convert_to(DirectionRef::ECLIPTIC, &frame).unwrap();
    let back = ecl.convert_to(DirectionRef::J2000, &frame).unwrap();

    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-6,
        "J2000→ECLIPTIC→J2000 angular sep = {sep} rad, expected < 1e-6"
    );
}

#[test]
fn direction_record_roundtrip() {
    let dir = MDirection::from_angles(1.5, -0.2, DirectionRef::J2000);
    let rec = direction_to_record(&dir);
    let decoded = direction_from_record(&rec).unwrap();

    assert_eq!(decoded.refer(), DirectionRef::J2000);
    let sep = angular_sep(&dir.cosines(), &decoded.cosines());
    assert!(
        sep < 1e-12,
        "direction record roundtrip angular sep = {sep} rad"
    );
}

// ==========================================================================
// MFrequency conversions
// ==========================================================================

fn assert_geocentric_hz(frame: &MeasFrame, expected: f64) {
    let actual = MFrequency::new(100e9, FrequencyRef::BARY)
        .convert_to(FrequencyRef::GEO, frame)
        .unwrap()
        .hz();
    assert!(
        close(actual, expected, 1e-3),
        "{actual} Hz vs {expected} Hz"
    );
}

#[test]
fn changing_frame_epoch_refreshes_motion_but_keeps_the_resolved_j2000_direction() {
    // CASA 6.7.6-14, BARY to GEO at 100 GHz. Resetting the epoch changes
    // Earth's velocity. Setting the JMEAN direction again also reprojects it.
    let source = MDirection::from_angles(1.2, 0.4, DirectionRef::JMEAN);
    let frame = MeasFrame::new()
        .with_epoch(MEpoch::from_mjd(58849., EpochRef::TT))
        .with_direction(source.clone());
    assert_geocentric_hz(&frame, 99_995_008_467.281_74);

    let frame = frame.with_epoch(MEpoch::from_mjd(59032., EpochRef::TT));
    assert_geocentric_hz(&frame, 100_004_887_720.333_56);
    let frame = frame.with_direction(source);
    assert_geocentric_hz(&frame, 100_004_888_752.639_31);
}

#[test]
fn changing_only_the_frame_epoch_origin_updates_frequency() {
    let tdb = |mjd| MEpoch::from_mjd(mjd, EpochRef::TDB);
    let epoch = |origin| tdb(58849.).with_offset(tdb(0.).with_offset(tdb(origin)));
    let frame = MeasFrame::new()
        .with_direction(MDirection::from_angles(0., 0., DirectionRef::J2000))
        .with_epoch(epoch(0.));
    // CASA 6.7.6-14 at TDB MJDs 58849 and 59032.
    assert_geocentric_hz(&frame, 99_990_039_139.379_82);
    let frame = frame.with_epoch(epoch(183.));
    assert_geocentric_hz(&frame, 100_009_606_618.346_39);
}

#[test]
fn frequency_lsrk_bary_shift() {
    // LSRK → BARY for a known direction; shift should be < 1 MHz at 1.42 GHz
    let freq = MFrequency::new(1.42e9, FrequencyRef::LSRK);
    let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let bary = freq.convert_to(FrequencyRef::BARY, &frame).unwrap();
    let shift = (bary.hz() - freq.hz()).abs();
    assert!(
        shift < 1e6,
        "LSRK→BARY shift = {shift} Hz, expected < 1 MHz"
    );
}

#[test]
fn frequency_bary_lgroup() {
    // BARY → LGROUP: max shift from local group motion (~308 km/s)
    let freq = MFrequency::new(1.42e9, FrequencyRef::BARY);
    let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let lgroup = freq.convert_to(FrequencyRef::LGROUP, &frame).unwrap();
    // 308 km/s → fractional shift ~1e-3, so max ~1.5 MHz at 1.42 GHz
    let shift = (lgroup.hz() - freq.hz()).abs();
    assert!(
        shift < 2e6,
        "BARY→LGROUP shift = {shift} Hz, expected < 2 MHz"
    );
}

#[test]
fn frequency_bary_cmb() {
    // BARY → CMB: CMB dipole ~369.5 km/s
    let freq = MFrequency::new(1.42e9, FrequencyRef::BARY);
    let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let cmb = freq.convert_to(FrequencyRef::CMB, &frame).unwrap();
    // Max fractional shift ~1.2e-3
    let shift = (cmb.hz() - freq.hz()).abs();
    assert!(shift < 2e6, "BARY→CMB shift = {shift} Hz, expected < 2 MHz");
}

#[test]
fn frequency_identity() {
    let freq = MFrequency::new(1.42e9, FrequencyRef::LSRK);
    let frame = MeasFrame::new();
    let same = freq.convert_to(FrequencyRef::LSRK, &frame).unwrap();
    assert!(
        close(same.hz(), 1.42e9, 1e-6),
        "identity: got {}",
        same.hz()
    );
}

#[test]
fn frequency_lsrk_bary_roundtrip() {
    let freq = MFrequency::new(1.42e9, FrequencyRef::LSRK);
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let bary = freq.convert_to(FrequencyRef::BARY, &frame).unwrap();
    let back = bary.convert_to(FrequencyRef::LSRK, &frame).unwrap();

    let diff = (back.hz() - freq.hz()).abs();
    assert!(
        diff < 1.0,
        "LSRK→BARY→LSRK roundtrip error = {diff} Hz, expected < 1 Hz"
    );
}

#[test]
fn frequency_rest_needs_radial_velocity() {
    let freq = MFrequency::new(1.42e9, FrequencyRef::REST);
    let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let result = freq.convert_to(FrequencyRef::LSRK, &frame);
    assert!(
        matches!(result, Err(MeasureError::MissingFrameData { .. })),
        "expected MissingFrameData, got {result:?}"
    );
}

#[test]
fn frequency_rest_to_lsrk_with_rv() {
    use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
    let rv = MRadialVelocity::new(1_000_000.0, RadialVelocityRef::LSRK); // 1000 km/s
    let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let frame = MeasFrame::new()
        .with_direction(dir)
        .with_radial_velocity(rv);

    let f_rest = MFrequency::new(1.42e9, FrequencyRef::REST);
    let f_lsrk = f_rest.convert_to(FrequencyRef::LSRK, &frame).unwrap();
    // Receding source → observed frequency lower
    assert!(f_lsrk.hz() < f_rest.hz());

    // Roundtrip
    let back = f_lsrk.convert_to(FrequencyRef::REST, &frame).unwrap();
    assert!(
        (back.hz() - f_rest.hz()).abs() < 1.0,
        "REST roundtrip: {} vs {}",
        back.hz(),
        f_rest.hz()
    );
}

#[test]
fn frequency_record_roundtrip() {
    let freq = MFrequency::new(1.42e9, FrequencyRef::LSRK);
    let rec = frequency_to_record(&freq);
    let decoded = frequency_from_record(&rec).unwrap();

    assert_eq!(decoded.refer(), FrequencyRef::LSRK);
    assert!(
        close(decoded.hz(), 1.42e9, 1e-6),
        "frequency record roundtrip: got {} Hz",
        decoded.hz()
    );
}

// ==========================================================================
// MRadialVelocity conversions
// ==========================================================================

#[test]
fn radial_velocity_lsrk_to_bary() {
    use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
    let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK);
    let dir = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let bary = rv.convert_to(RadialVelocityRef::BARY, &frame).unwrap();
    // LSRK→BARY shift should be < 20 km/s
    assert!(
        (bary.ms() - rv.ms()).abs() < 25_000.0,
        "shift = {} m/s",
        bary.ms() - rv.ms()
    );
}

#[test]
fn radial_velocity_roundtrip() {
    use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
    let rv = MRadialVelocity::new(50_000.0, RadialVelocityRef::LSRK);
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new().with_direction(dir);

    let bary = rv.convert_to(RadialVelocityRef::BARY, &frame).unwrap();
    let back = bary.convert_to(RadialVelocityRef::LSRK, &frame).unwrap();
    assert!(
        (back.ms() - rv.ms()).abs() < 0.01,
        "roundtrip error: {} m/s",
        (back.ms() - rv.ms()).abs()
    );
}

#[test]
fn radial_velocity_record_roundtrip() {
    use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
    let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK);
    let rec = casa_core::measures::radial_velocity_to_record(&rv);
    let decoded = casa_core::measures::radial_velocity_from_record(&rec).unwrap();
    assert_eq!(decoded.refer(), RadialVelocityRef::LSRK);
    assert!(close(decoded.ms(), 100_000.0, 1e-6));
}

// ==========================================================================
// B1950 direction
// ==========================================================================

#[test]
fn direction_b1950_roundtrip() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new();
    let b1950 = dir.convert_to(DirectionRef::B1950, &frame).unwrap();
    let back = b1950.convert_to(DirectionRef::J2000, &frame).unwrap();
    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-6,
        "B1950 roundtrip angular sep = {sep} rad, expected < 1e-6"
    );
}

/// A NaN or zero direction converted to B1950 ends with a NaN direction, as
/// casacore's iteration ends on a NaN residual (#864 review: the iteration
/// ran forever).
#[test]
fn a_nonfinite_direction_converts_to_b1950_without_hanging() {
    let frame = MeasFrame::new();
    for dir in [
        MDirection::from_angles(f64::NAN, 0.5, DirectionRef::J2000),
        MDirection::from_cosines([0.0; 3], DirectionRef::J2000),
    ] {
        let b1950 = dir
            .convert_to(DirectionRef::B1950, &frame)
            .expect("converted");
        assert!(
            b1950.cosines().iter().all(|c| c.is_nan()),
            "{:?}",
            b1950.cosines()
        );
    }
}

/// With a frame epoch but no Earth-orientation data, the B1950 epoch term
/// takes dUT1 as 0, as casacore's `MeasTable::dUT1` does, instead of
/// failing.
#[test]
fn b1950_epoch_term_takes_dut1_as_zero_without_earth_orientation_data() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let epoch = MEpoch::from_mjd(61_181.25, EpochRef::UTC);
    let without_data = MeasFrame::new().with_epoch(epoch.clone());
    let zero_dut1 = MeasFrame::new().with_epoch(epoch).with_dut1(0.0);
    let no_epoch = MeasFrame::new();

    let fallback = dir.convert_to(DirectionRef::B1950, &without_data).unwrap();
    let explicit = dir.convert_to(DirectionRef::B1950, &zero_dut1).unwrap();
    let default_epoch = dir.convert_to(DirectionRef::B1950, &no_epoch).unwrap();
    assert_eq!(fallback.cosines(), explicit.cosines());
    // The epoch term of 2026 moves the direction by about 0.1″, so the
    // fallback did use the frame epoch.
    let moved = angular_sep(&fallback.cosines(), &default_epoch.cosines());
    assert!(moved > 1e-7, "epoch term moved the direction {moved} rad");

    let back = fallback
        .convert_to(DirectionRef::J2000, &without_data)
        .unwrap();
    let residual = (0..3)
        .map(|k| (back.cosines()[k] - dir.cosines()[k]).abs())
        .fold(0.0, f64::max);
    assert!(residual < 1e-11, "B1950 round trip residual {residual}");
}

// ==========================================================================
// ITRF direction
// ==========================================================================

#[test]
fn direction_j2000_to_itrf_needs_epoch() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let frame = MeasFrame::new();
    let result = dir.convert_to(DirectionRef::ITRF, &frame);
    assert!(matches!(result, Err(MeasureError::MissingFrameData { .. })));
}

#[test]
fn direction_j2000_itrf_roundtrip() {
    let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
    let epoch = MEpoch::from_mjd(J2000_MJD, EpochRef::UTC);
    // ITRF conversion routes through HADEC, which needs observer position
    let obs = MPosition::new_wgs84(-1.878_283_2, 0.595_370_3, 2124.0);
    let frame = MeasFrame::new()
        .with_epoch(epoch)
        .with_position(obs)
        .with_dut1(0.3)
        .with_measures(test_measures());
    let itrf = dir.convert_to(DirectionRef::ITRF, &frame).unwrap();
    let back = itrf.convert_to(DirectionRef::J2000, &frame).unwrap();
    let sep = angular_sep(&dir.cosines(), &back.cosines());
    assert!(
        sep < 1e-10,
        "ITRF roundtrip angular sep = {sep} rad, expected < 1e-10"
    );
}
