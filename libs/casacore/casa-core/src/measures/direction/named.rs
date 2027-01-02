// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::measures::PositionRef;

#[derive(Debug, Clone)]
pub(super) enum NamedDirectionKind {
    Fixed(MDirection),
    SolarSystem(SolarSystemBody),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SolarSystemBody {
    Mercury,
    Venus,
    Mars,
    Jupiter,
    Saturn,
    Uranus,
    Neptune,
    Pluto,
    Sun,
    Moon,
}

#[derive(Debug, Clone)]
pub(super) struct ParsedNamedDirection {
    pub(super) kind: NamedDirectionKind,
    pub(super) rise_set_horizon_rad: f64,
}

pub(super) fn parse_named_direction(
    source_name: &str,
    frame: &MeasFrame,
) -> Result<ParsedNamedDirection, MeasureError> {
    let original = source_name.trim();
    let upper = original.to_ascii_uppercase();
    if upper.is_empty() {
        return Err(MeasureError::UnknownSourceName {
            input: source_name.to_string(),
        });
    }

    if upper == "ZENITH" {
        return Ok(ParsedNamedDirection {
            kind: NamedDirectionKind::Fixed(MDirection::from_angles(
                0.0,
                std::f64::consts::FRAC_PI_2,
                DirectionRef::AZEL,
            )),
            rise_set_horizon_rad: 0.0,
        });
    }

    if let Some(parsed) = parse_solar_system_name(original, &upper)? {
        return Ok(parsed);
    }

    let runtime_source = match frame.measures() {
        Some(provider) => provider
            .source(original)
            .map_err(|reason| MeasureError::ModelError {
                model: "Sources",
                reason,
            })?,
        None => None,
    };
    if let Some(entry) = runtime_source {
        let refer = DirectionRef::from_str(&entry.reference).map_err(|_| {
            MeasureError::InvalidSourceName {
                input: source_name.to_string(),
                reason: format!(
                    "unsupported direction type {:?} in ephemerides/Sources",
                    entry.reference
                ),
            }
        })?;
        return Ok(ParsedNamedDirection {
            kind: NamedDirectionKind::Fixed(MDirection::from_angles(
                entry.longitude_rad,
                entry.latitude_rad,
                refer,
            )),
            rise_set_horizon_rad: 0.0,
        });
    }

    let fixed = match upper.as_str() {
        "CASA" => Some((6.123_487_680_622_104, 1.026_515_399_560_464_8)),
        "CYGA" => Some((5.233_686_575_770_755, 0.710_940_958_218_079_1)),
        "TAUA" => Some((1.459_674_849_373_091_3, 0.384_225_023_359_212_94)),
        "VIRA" => Some((3.276_086_511_413_598, 0.216_265_895_335_673_78)),
        "HERA" => Some((4.411_908_733_038_216, 0.087_135_562_905_816_9)),
        "HYDA" => Some((2.435_146_6, -0.211_107_06)),
        "PERA" => Some((0.871_803_63, 0.724_515_80)),
        _ => None,
    };

    if let Some((lon_rad, lat_rad)) = fixed {
        return Ok(ParsedNamedDirection {
            kind: NamedDirectionKind::Fixed(MDirection::from_angles(
                lon_rad,
                lat_rad,
                DirectionRef::J2000,
            )),
            rise_set_horizon_rad: 0.0,
        });
    }

    Err(MeasureError::UnknownSourceName {
        input: source_name.to_string(),
    })
}

/// Pluto, which casacore names but no model here resolves.
pub(super) fn pluto_unmodelled() -> MeasureError {
    MeasureError::NotYetImplemented {
        route: "moving source name PLUTO".to_string(),
    }
}

pub(super) fn parse_solar_system_name(
    original: &str,
    upper: &str,
) -> Result<Option<ParsedNamedDirection>, MeasureError> {
    const DEG_TO_RAD: f64 = std::f64::consts::PI / 180.0;

    let parse_horizon = |input: &str, ext: &str, is_sun: bool| -> Result<f64, MeasureError> {
        let value_deg = match ext {
            "" => -0.833,
            "-C" => 0.0,
            "-U" => -0.25,
            "-L" => 0.25,
            "-CR" => -0.583,
            "-UR" => -0.833,
            "-LR" => -0.333,
            "-CT" if is_sun => -6.0,
            "-NT" if is_sun => -12.0,
            "-AT" if is_sun => -15.0,
            "-ST" if is_sun => -18.0,
            _ => {
                let reason = if is_sun {
                    "use -C, -U, -L, -CR, -UR, -LR, -CT, -NT, -AT, or -ST"
                } else {
                    "use -C, -U, -L, -CR, -UR, or -LR"
                };
                return Err(MeasureError::InvalidSourceName {
                    input: input.to_string(),
                    reason: reason.to_string(),
                });
            }
        };
        Ok(value_deg * DEG_TO_RAD)
    };

    macro_rules! simple_body {
        ($name:literal, $body:expr) => {
            if upper == $name {
                return Ok(Some(ParsedNamedDirection {
                    kind: NamedDirectionKind::SolarSystem($body),
                    rise_set_horizon_rad: 0.0,
                }));
            }
        };
    }

    if let Some(ext) = upper.strip_prefix("SUN") {
        return Ok(Some(ParsedNamedDirection {
            kind: NamedDirectionKind::SolarSystem(SolarSystemBody::Sun),
            rise_set_horizon_rad: parse_horizon(original, ext, true)?,
        }));
    }
    if let Some(ext) = upper.strip_prefix("MOON") {
        return Ok(Some(ParsedNamedDirection {
            kind: NamedDirectionKind::SolarSystem(SolarSystemBody::Moon),
            rise_set_horizon_rad: parse_horizon(original, ext, false)?,
        }));
    }

    simple_body!("MERCURY", SolarSystemBody::Mercury);
    simple_body!("VENUS", SolarSystemBody::Venus);
    simple_body!("MARS", SolarSystemBody::Mars);
    simple_body!("JUPITER", SolarSystemBody::Jupiter);
    simple_body!("SATURN", SolarSystemBody::Saturn);
    simple_body!("URANUS", SolarSystemBody::Uranus);
    simple_body!("NEPTUNE", SolarSystemBody::Neptune);
    simple_body!("PLUTO", SolarSystemBody::Pluto);

    Ok(None)
}

pub(super) fn default_rise_set_horizon_rad(kind: &NamedDirectionKind) -> f64 {
    match kind {
        NamedDirectionKind::Fixed(_) => 0.0,
        NamedDirectionKind::SolarSystem(SolarSystemBody::Sun)
        | NamedDirectionKind::SolarSystem(SolarSystemBody::Moon) => -0.833_f64.to_radians(),
        NamedDirectionKind::SolarSystem(_) => 0.0,
    }
}

/// IAU 2012 exact astronomical unit in metres.
const AU_M: f64 = 149_597_870_700.0;

pub(super) fn resolve_named_direction(
    parsed: &ParsedNamedDirection,
    frame: &MeasFrame,
) -> Result<MDirection, MeasureError> {
    resolve_named_direction_with_distance(parsed, frame).map(|(direction, _)| direction)
}

pub(super) fn resolve_named_direction_with_distance(
    parsed: &ParsedNamedDirection,
    frame: &MeasFrame,
) -> Result<(MDirection, f64), MeasureError> {
    match &parsed.kind {
        NamedDirectionKind::Fixed(direction) => Ok((direction.clone(), 0.0)),
        NamedDirectionKind::SolarSystem(body) => {
            resolve_solar_system_body_with_distance(*body, frame)
        }
    }
}

pub(super) fn resolve_solar_system_body_with_distance(
    body: SolarSystemBody,
    frame: &MeasFrame,
) -> Result<(MDirection, f64), MeasureError> {
    let epoch = frame.epoch().ok_or(MeasureError::MissingFrameData {
        what: "epoch (for moving source name)",
    })?;
    let tt = epoch.convert_to(EpochRef::TT, frame)?;
    let (tt1, tt2) = tt.value().as_jd_pair();
    if !tt1.is_finite() || !tt2.is_finite() {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: "moving source epoch is not finite".into(),
        });
    }
    let direction = match body {
        SolarSystemBody::Sun => {
            let (earth_helio, _) =
                sofars::eph::epv00(tt1, tt2).ok_or(MeasureError::SofarsError { code: -1 })?;
            [-earth_helio[0][0], -earth_helio[0][1], -earth_helio[0][2]]
        }
        SolarSystemBody::Moon => {
            let moon = sofars::eph::moon98(tt1, tt2);
            moon[0]
        }
        SolarSystemBody::Mercury
        | SolarSystemBody::Venus
        | SolarSystemBody::Mars
        | SolarSystemBody::Jupiter
        | SolarSystemBody::Saturn
        | SolarSystemBody::Uranus
        | SolarSystemBody::Neptune => {
            let planet_index = match body {
                SolarSystemBody::Mercury => 1,
                SolarSystemBody::Venus => 2,
                SolarSystemBody::Mars => 4,
                SolarSystemBody::Jupiter => 5,
                SolarSystemBody::Saturn => 6,
                SolarSystemBody::Uranus => 7,
                SolarSystemBody::Neptune => 8,
                _ => unreachable!(),
            };
            let (planet, status) = sofars::eph::plan94(tt1, tt2, planet_index)
                .map_err(|code| MeasureError::SofarsError { code })?;
            if status == 2 {
                return Err(MeasureError::SofarsError { code: status });
            }
            let (earth_helio, _) =
                sofars::eph::epv00(tt1, tt2).ok_or(MeasureError::SofarsError { code: -1 })?;
            [
                planet[0][0] - earth_helio[0][0],
                planet[0][1] - earth_helio[0][1],
                planet[0][2] - earth_helio[0][2],
            ]
        }
        SolarSystemBody::Pluto => return Err(pluto_unmodelled()),
    };

    let distance_au = direction[0].hypot(direction[1]).hypot(direction[2]);
    if !distance_au.is_finite() || distance_au <= 0.0 {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: "moving source has non-finite or zero geocentric distance".into(),
        });
    }
    Ok((
        MDirection::from_cosines(direction, DirectionRef::ICRS),
        distance_au * AU_M,
    ))
}

type RiseSetResolver<'a> = dyn Fn(&MeasFrame) -> Result<(MDirection, f64), MeasureError> + 'a;

pub(super) fn calc_rise_set(
    resolver: &RiseSetResolver<'_>,
    horizon_rad: f64,
    frame: &MeasFrame,
) -> Result<RiseSetTimes, MeasureError> {
    let position = frame.position().ok_or(MeasureError::MissingFrameData {
        what: "position (for rise/set)",
    })?;
    let epoch_utc = frame
        .epoch()
        .ok_or(MeasureError::MissingFrameData {
            what: "epoch (for rise/set)",
        })?
        .convert_to(EpochRef::UTC, frame)?;
    let start = (epoch_utc.value().as_mjd() + 1.0e-6).floor();
    // DirectionEngine::calcRiseSet reads the latitude in the supplied
    // position reference, so only an ITRF position uses geocentric latitude.
    let latitude = match position.refer() {
        PositionRef::ITRF => position.geocentric_latitude_rad(),
        PositionRef::WGS84 => position.latitude_rad(),
    };
    if !start.is_finite() || !latitude.is_finite() || !horizon_rad.is_finite() {
        return Err(MeasureError::ModelError {
            model: "rise_set",
            reason: "non-finite epoch, latitude, or horizon in rise/set calculation".into(),
        });
    }
    let sentinel = |above_below: i32| {
        if above_below > 0 {
            Some(RiseSetTimes {
                rise_mjd: start + 1.0,
                set_mjd: start,
            })
        } else if above_below < 0 {
            Some(RiseSetTimes {
                rise_mjd: start,
                set_mjd: start + 1.0,
            })
        } else {
            None
        }
    };

    let mut rise = 0.0;
    let mut set = 0.0;
    let above_below = fill_rise_set(
        start + 0.5,
        latitude,
        horizon_rad,
        start,
        frame,
        resolver,
        Some(&mut rise),
        Some(&mut set),
    )?;
    if let Some(times) = sentinel(above_below) {
        return Ok(times);
    }

    if rise < start {
        rise += 1.0 - 236.0 / 86_400.0;
    }
    if set < start {
        set += 1.0 - 236.0 / 86_400.0;
    }
    if set < rise {
        set += 1.0;
    }

    for _ in 0..2 {
        let rise_status = fill_rise_set(
            rise,
            latitude,
            horizon_rad,
            start,
            frame,
            resolver,
            Some(&mut rise),
            None,
        )?;
        if let Some(times) = sentinel(rise_status) {
            return Ok(times);
        }
        if rise < start {
            rise += 1.0 - 236.0 / 86_400.0;
        }

        let set_status = fill_rise_set(
            set,
            latitude,
            horizon_rad,
            start,
            frame,
            resolver,
            None,
            Some(&mut set),
        )?;
        if let Some(times) = sentinel(set_status) {
            return Ok(times);
        }
        if set < start {
            set += 1.0 - 236.0 / 86_400.0;
        }
        if set < rise {
            set += 1.0;
        }
    }

    Ok(RiseSetTimes {
        rise_mjd: rise,
        set_mjd: set,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fill_rise_set(
    trial_epoch_mjd: f64,
    latitude_rad: f64,
    horizon_rad: f64,
    start_day_mjd: f64,
    base_frame: &MeasFrame,
    resolver: &RiseSetResolver<'_>,
    rise_out: Option<&mut f64>,
    set_out: Option<&mut f64>,
) -> Result<i32, MeasureError> {
    let trial_frame = base_frame
        .clone()
        .with_epoch(MEpoch::from_mjd(trial_epoch_mjd, EpochRef::UTC));
    let (direction, distance_m) = resolver(&trial_frame)?;
    let hadec = direction.convert_with_parallax(DirectionRef::HADEC, &trial_frame, distance_m)?;
    let dec = hadec.latitude_rad();
    if !dec.is_finite() {
        return Err(MeasureError::ModelError {
            model: "rise_set",
            reason: "non-finite declination in rise/set calculation".into(),
        });
    }
    let num = horizon_rad.sin() - dec.sin() * latitude_rad.sin();
    let den = dec.cos() * latitude_rad.cos();
    if !num.is_finite() || !den.is_finite() {
        return Err(MeasureError::ModelError {
            model: "rise_set",
            reason: "non-finite rise/set geometry".into(),
        });
    }
    if den.abs() <= 1.0e-15 {
        return Ok(if num <= 0.0 { -1 } else { 1 });
    }
    let ct = num / den;
    if ct >= 1.0 {
        return Ok(1);
    }
    if ct <= -1.0 {
        return Ok(-1);
    }

    let ct = ct.acos();
    let app = direction.convert_with_parallax(DirectionRef::APP, &trial_frame, distance_m)?;
    let norm_ra = sofars::vm::anp(app.longitude_rad());

    if let Some(rise) = rise_out {
        *rise = last_angle_to_utc_mjd(start_day_mjd, norm_ra - ct, &trial_frame)?;
    }
    if let Some(set) = set_out {
        *set = last_angle_to_utc_mjd(start_day_mjd, norm_ra + ct, &trial_frame)?;
    }
    Ok(0)
}

/// The UTC of a local apparent sidereal time on the sidereal day that starts
/// the UTC day `start_day_mjd`, as casacore's `DirectionEngine::fillRiseSet`
/// offsets it: the start of the day converted to LAST and razed to whole
/// sidereal days.
pub(super) fn last_angle_to_utc_mjd(
    start_day_mjd: f64,
    last_angle_rad: f64,
    frame: &MeasFrame,
) -> Result<f64, MeasureError> {
    let sidereal_day = MEpoch::from_mjd(start_day_mjd, EpochRef::UTC)
        .convert_to(EpochRef::LAST, frame)?
        .value()
        .day();
    let last = MjdHighPrec::new(sidereal_day, last_angle_rad / std::f64::consts::TAU);
    Ok(MEpoch::new(last, EpochRef::LAST)
        .convert_to(EpochRef::UTC, frame)?
        .value()
        .as_mjd())
}

#[cfg(test)]
mod named_tests {
    use super::*;
    use crate::measures::position::MPosition;
    use crate::measures::provider::{EopValues, MeasuresProvider, test_measures};
    use std::f64::consts::{FRAC_PI_2, TAU};

    #[derive(Debug)]
    struct Casa55418Provider;
    impl MeasuresProvider for Casa55418Provider {
        fn eop_values(&self, _utc_mjd: f64) -> Result<Option<EopValues>, String> {
            Ok(Some(EopValues {
                dut1_seconds: -0.047_671_09,
                x_arcsec: 0.159_954_1,
                y_arcsec: 0.455_962_25,
                dx_mas: 0.0,
                dy_mas: 0.0,
                is_predicted: false,
            }))
        }
        fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
            Ok(34.0)
        }
        fn utc_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, String> {
            Ok(tai_mjd - 34.0 / 86_400.0)
        }
    }

    fn wsrt_55418_frame() -> MeasFrame {
        MeasFrame::new()
            .with_measures(std::sync::Arc::new(Casa55418Provider))
            .with_epoch(MEpoch::from_mjd(55_418.55, EpochRef::UTC))
            .with_position(MPosition::new_itrf(3_826_577.0, 461_022.0, 5_064_892.0))
    }

    #[test]
    fn moon_conversion_applies_topocentric_parallax_matching_casa_677() {
        let frame = wsrt_55418_frame();
        let moon = MDirection::from_angles(0.0, 0.0, DirectionRef::MOON);
        let app = moon.convert_to(DirectionRef::APP, &frame).unwrap();
        let topo = moon.convert_to(DirectionRef::TOPO, &frame).unwrap();
        let azel = moon.convert_to(DirectionRef::AZEL, &frame).unwrap();

        // Physical topocentric parallax shifts the Moon by ~0.73 deg (~2630 arcsec = 0.012752 rad)
        // at WSRT perigee MJD 55418.55. (CASA 6.7.7-19 gives 0.012597 rad — 32 arcsec smaller —
        // because it adds EMB rather than Earth to DE200's geocentric Moon vector, inflating
        // distance by 1 + 1/(1 + EMRAT) ≈ 1.01215.)
        let parallax_rad = sofars::vm::sepp(&app.cosines(), &topo.cosines());
        assert!(
            (parallax_rad - 0.012_752).abs() < 5.0e-5,
            "expected ~0.012752 rad lunar parallax, got {parallax_rad} rad"
        );

        // CASA 6.7.7-19 me.measure(me.direction('MOON'), 'TOPO'/'AZEL') at WSRT MJD 55418.55.
        // Agrees within ~38 arcsec (~1.9e-4 rad: ~32 arcsec from CASA's 1/(1+EMRAT) distance bug
        // plus SOFA moon98 vs DE200), vs ~2600 arcsec (~0.0126 rad) without parallax.
        let casa_topo =
            MDirection::from_angles(2.525_954_433_2, 0.167_617_561_4, DirectionRef::TOPO);
        let casa_azel =
            MDirection::from_angles(-2.675_942_844_7, 0.771_393_247_9, DirectionRef::AZEL);
        let topo_err = sofars::vm::sepp(&topo.cosines(), &casa_topo.cosines());
        let azel_err = sofars::vm::sepp(&azel.cosines(), &casa_azel.cosines());
        assert!(
            topo_err < 2.5e-4,
            "MOON->TOPO differed from CASA 6.7.7-19 by {topo_err} rad"
        );
        assert!(
            azel_err < 2.5e-4,
            "MOON->AZEL differed from CASA 6.7.7-19 by {azel_err} rad"
        );

        // CASA 6.7.7-19 TaQL meas.riseset('MOON', 55418.55d, WSRT) = [55418.186765, 55418.790120].
        let rs_moon = rise_set_times_from_name("MOON", &frame).unwrap();
        assert!(
            (rs_moon.rise_mjd - 55_418.186_765).abs() * 86_400.0 < 30.0,
            "moon rise = {}",
            rs_moon.rise_mjd
        );
        assert!(
            (rs_moon.set_mjd - 55_418.790_120).abs() * 86_400.0 < 30.0,
            "moon set = {}",
            rs_moon.set_mjd
        );
    }

    #[test]
    fn moon_rejects_non_finite_epoch_and_parallax_validates_distance() {
        let nan_frame = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(f64::NAN, EpochRef::TT));
        assert!(matches!(
            MDirection::from_source_name("MOON", &nan_frame),
            Err(MeasureError::ModelError { .. })
        ));

        let frame = wsrt_55418_frame();
        let src = MDirection::from_angles(1.0, 0.5, DirectionRef::APP);
        for bad_distance in [f64::NAN, f64::INFINITY, -100.0] {
            assert!(matches!(
                src.convert_with_parallax(DirectionRef::TOPO, &frame, bad_distance),
                Err(MeasureError::ModelError { .. })
            ));
        }

        // Exact observer-at-target cancellation produces a degenerate zero shifted vector.
        let ctx = ConvCtx::new();
        let last = get_last(&frame, &ctx).unwrap();
        let lat = get_geocentric_latitude(&frame).unwrap();
        let radius = get_geocentric_radius(&frame).unwrap();
        let zenith = MDirection::from_angles(last, lat, DirectionRef::APP);
        assert!(matches!(
            zenith.convert_with_parallax(DirectionRef::TOPO, &frame, radius),
            Err(MeasureError::ModelError { .. })
        ));
    }

    #[test]
    fn rise_set_handles_poles_and_rejects_non_finite_inputs() {
        let pole_frame = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(55_418.55, EpochRef::UTC))
            .with_position(MPosition::new_itrf(0.0, 0.0, 6_356_752.0));

        // Equatorial source viewed from North Pole stays on horizon -> always-above sentinel [start, start+1].
        let eq = MDirection::from_angles(0.0, 0.0, DirectionRef::APP);
        let rs_eq = eq.rise_set_times(&pole_frame).unwrap();
        assert_eq!([rs_eq.rise_mjd, rs_eq.set_mjd], [55_418.0, 55_419.0]);

        // Southern source from North Pole never rises -> [start+1, start].
        let south = MDirection::from_angles(0.0, (-10.0_f64).to_radians(), DirectionRef::APP);
        let rs_south = south.rise_set_times(&pole_frame).unwrap();
        assert_eq!([rs_south.rise_mjd, rs_south.set_mjd], [55_419.0, 55_418.0]);

        // North celestial pole from mid-latitude stays always above without 0/0 NaN.
        let ncp = MDirection::from_angles(0.0, FRAC_PI_2, DirectionRef::APP);
        let wsrt = wsrt_55418_frame();
        let rs_ncp = ncp.rise_set_times(&wsrt).unwrap();
        assert_eq!([rs_ncp.rise_mjd, rs_ncp.set_mjd], [55_418.0, 55_419.0]);

        // Non-finite epoch or direction returns ModelError instead of silent NaN.
        let bad_epoch_frame = wsrt
            .clone()
            .with_epoch(MEpoch::from_mjd(f64::NAN, EpochRef::UTC));
        assert!(matches!(
            eq.rise_set_times(&bad_epoch_frame),
            Err(MeasureError::ModelError { .. })
        ));
        let bad_dir = MDirection::from_angles(f64::NAN, 0.0, DirectionRef::APP);
        assert!(matches!(
            bad_dir.rise_set_times(&wsrt),
            Err(MeasureError::ModelError { .. })
        ));
    }

    #[test]
    fn direction_aliases_angle_bounds_and_large_cosine_normalization() {
        assert_eq!(
            "AZELNE".parse::<DirectionRef>().unwrap(),
            DirectionRef::AZEL
        );
        assert_eq!(
            "AZELNEGEO".parse::<DirectionRef>().unwrap(),
            DirectionRef::AZELGEO
        );

        let wrapped = MDirection::from_angles(TAU, -0.5, DirectionRef::J2000);
        let (lon, _) = wrapped.as_angles();
        assert!((0.0..TAU).contains(&lon), "lon = {lon}");
        assert!(lon == 0.0 && lon.is_sign_positive());

        let huge = MDirection::from_cosines([1.0e200, 0.0, 0.0], DirectionRef::J2000);
        assert_eq!(huge.cosines(), [1.0, 0.0, 0.0]);
        let tiny = MDirection::from_cosines([1.0e-200, 0.0, 0.0], DirectionRef::J2000);
        assert_eq!(tiny.cosines(), [1.0, 0.0, 0.0]);
    }
}
