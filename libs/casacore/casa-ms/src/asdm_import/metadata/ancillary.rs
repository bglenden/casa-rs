// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::catalogue::fixed_direction;
use super::xml::{Interval, Row, lookup, table};
use super::{ArchiveMetadata, Joins, ProcessorKind, Result, invalid, row, unsupported};
use crate::subtable_rows::{b, complex_array, f, f32_array, f64_array, i, s, string_array};
use casa_core::{ScalarValue, Value};
use num_complex::Complex32;

fn strings(values: &[String]) -> Value {
    string_array(
        &values.iter().map(String::as_str).collect::<Vec<_>>(),
        vec![values.len()],
    )
}
fn transpose<T: Copy>(values: &[T], n: usize, m: usize) -> Vec<T> {
    let mut out = Vec::with_capacity(values.len());
    for b in 0..m {
        for a in 0..n {
            out.push(values[a * m + b]);
        }
    }
    out
}

fn checked_i32(r: &Row, key: &str, value: usize) -> Result<i32> {
    i32::try_from(value).map_err(|_| r.err(key, "out of i32 range"))
}

type ReceiverBands = BTreeMap<(usize, i32), Vec<(Interval, String)>>;
fn feeds(root: &Path, ranges: &[(i64, i64)], j: &Joins, out: &mut ArchiveMetadata) -> Result<()> {
    let mut receivers = ReceiverBands::new();
    for r in table(root, "Receiver")?.rows {
        receivers
            .entry((
                r.id("spectralWindowId", "SpectralWindow")?,
                r.num("receiverId")?,
            ))
            .or_default()
            .push((r.interval()?, r.get("frequencyBand")?.into()));
    }
    let mut available = BTreeSet::new();
    for r in table(root, "Feed")?.rows {
        let time = r.interval()?;
        if !time.selected(ranges) {
            continue;
        }
        let n = r.num::<usize>("numReceptor")?;
        if n != 2 {
            return Err(unsupported("FEED receptor count other than two"));
        }
        let sw = r.id("spectralWindowId", "SpectralWindow")?;
        let window = *lookup(&j.windows, "SpectralWindow", sw)?;
        let antenna = *lookup(&j.antennas, "Antenna", r.id("antennaId", "Antenna")?)?;
        let feed = r.num::<i32>("feedId")?;
        available.insert((antenna, feed, window));
        let pols = r.arr::<String>("polarizationTypes", &[n])?;
        let angles = r.arr::<f64>("receptorAngle", &[n])?;
        let beams = transpose(&r.arr::<f64>("beamOffset", &[n, 2])?, n, 2);
        let complex = r
            .array::<f32>("polResponse", &[n, n], 2)?
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| Complex32::new(c[0], c[1]))
            .collect::<Vec<_>>();
        if angles.iter().chain(&beams).any(|v| !v.is_finite())
            || complex
                .iter()
                .any(|c| !c.re.is_finite() || !c.im.is_finite())
        {
            return Err(invalid("non-finite FEED geometry or polarization response"));
        }
        let position = if r.opt("position").is_some() {
            r.point("position", &[3])?
        } else {
            [0.0; 3]
        };
        let mut bands = Vec::new();
        let (a, btime) = time.bounds();
        for k in r.arr::<i32>("receiverId", &[n])? {
            let band = receivers
                .get(&(sw, k))
                .and_then(|rs| {
                    rs.iter().find(|(t, _)| {
                        let (c, d) = t.bounds();
                        a.max(c) < btime.min(d)
                    })
                })
                .map_or("UNSPECIFIED", |r| r.1.as_str());
            bands.push(band);
        }
        out.push(
            "FEED",
            row([
                ("ANTENNA_ID", i(antenna as i32)),
                ("FEED_ID", i(feed)),
                ("SPECTRAL_WINDOW_ID", i(window as i32)),
                ("TIME", f(time.time())),
                ("INTERVAL", f(time.seconds())),
                ("NUM_RECEPTORS", i(n as i32)),
                ("BEAM_ID", i(-1)),
                ("BEAM_OFFSET", f64_array(&beams, vec![2, n])),
                ("POLARIZATION_TYPE", strings(&pols)),
                (
                    "POL_RESPONSE",
                    complex_array(&transpose(&complex, n, n), vec![n, n]),
                ),
                ("POSITION", f64_array(&position, vec![3])),
                ("RECEPTOR_ANGLE", f64_array(&angles, vec![n])),
                ("FOCUS_LENGTH", f(0.0)),
                (
                    "SDM_RECEIVER_GENERATION",
                    i(r.optional("receiverGeneration")?.unwrap_or(-1)),
                ),
                ("SDM_FREQUENCY_BAND", string_array(&bands, vec![n])),
            ]),
        )?;
    }
    for main in &out.main {
        if main.processor_kind == ProcessorKind::Radiometer {
            continue;
        }
        for (&ant, &feed) in main.antennas.iter().zip(&main.feeds) {
            for &dd in &main.descriptions {
                if !available.contains(&(ant, feed, out.descriptions[dd].window)) {
                    return Err(invalid(
                        "configured feed missing from selected FEED catalogue",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn sources(root: &Path, ranges: &[(i64, i64)], j: &Joins, out: &mut ArchiveMetadata) -> Result<()> {
    for r in table(root, "Source")?.rows {
        let time = r.interval()?;
        if !time.selected(ranges) {
            continue;
        }
        if r.opt("directionCode").unwrap_or("J2000") != "J2000" {
            return Err(unsupported("non-J2000 SOURCE direction"));
        }
        let sw = *lookup(
            &j.windows,
            "SpectralWindow",
            r.id("spectralWindowId", "SpectralWindow")?,
        )?;
        let dir = fixed_direction(r.point("direction", &[2])?);
        let motion = r.point::<2>("properMotion", &[2])?;
        let lines = r.optional::<usize>("numLines")?.unwrap_or(0);
        let num_lines = checked_i32(&r, "numLines", lines)?;
        let mut values = vec![
            ("SOURCE_ID", i(r.num("sourceId")?)),
            ("TIME", f(time.time())),
            ("INTERVAL", f(time.seconds())),
            ("SPECTRAL_WINDOW_ID", i(sw as i32)),
            ("NUM_LINES", i(num_lines)),
            ("NAME", s(r.get("sourceName")?)),
            (
                "CALIBRATION_GROUP",
                i(r.optional("calibrationGroup")?.unwrap_or(0)),
            ),
            ("CODE", s(r.get("code")?)),
            ("DIRECTION", f64_array(&dir, vec![2])),
            ("PROPER_MOTION", f64_array(&motion, vec![2])),
        ];
        if let Some(_position) = r.opt("position") {
            values.push((
                "POSITION",
                f64_array(&r.point::<3>("position", &[3])?, vec![3]),
            ));
        }
        if lines > 0 {
            if r.opt("transition").is_some() {
                values.push(("TRANSITION", strings(&r.arr("transition", &[lines])?)));
            }
            for (raw, ms) in [("restFrequency", "REST_FREQUENCY"), ("sysVel", "SYSVEL")] {
                if r.opt(raw).is_some() {
                    let vals = r.arr::<f64>(raw, &[lines])?;
                    if vals.iter().any(|v| !v.is_finite()) {
                        return Err(r.err(raw, "non-finite spectral value"));
                    }
                    values.push((ms, f64_array(&vals, vec![lines])));
                }
            }
        }
        out.push("SOURCE", row(values))?;
    }
    Ok(())
}
pub(super) fn caldevices(
    rows: Vec<Row>,
    ranges: &[(i64, i64)],
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    for r in rows {
        let time = r.interval()?;
        if !time.selected(ranges) {
            continue;
        }
        let antenna = *lookup(&j.antennas, "Antenna", r.id("antennaId", "Antenna")?)?;
        let sw = *lookup(
            &j.windows,
            "SpectralWindow",
            r.id("spectralWindowId", "SpectralWindow")?,
        )?;
        let loads = r.num::<usize>("numCalload")?;
        let n = r.optional::<usize>("numReceptor")?.unwrap_or(0);
        let num_loads = checked_i32(&r, "numCalload", loads)?;
        let num_receptors = checked_i32(&r, "numReceptor", n)?;
        let mut values = vec![
            ("ANTENNA_ID", i(antenna as i32)),
            ("FEED_ID", i(r.num("feedId")?)),
            ("SPECTRAL_WINDOW_ID", i(sw as i32)),
            ("TIME", f(time.time())),
            ("INTERVAL", f(time.seconds())),
            ("NUM_CAL_LOAD", i(num_loads)),
            ("CAL_LOAD_NAMES", strings(&r.arr("calLoadNames", &[loads])?)),
            ("NUM_RECEPTOR", i(num_receptors)),
        ];
        for (raw, ms) in [("calEff", "CAL_EFF"), ("coupledNoiseCal", "NOISE_CAL")] {
            if r.opt(raw).is_some() {
                let vals = transpose(&r.arr::<f32>(raw, &[n, loads])?, n, loads);
                values.push((ms, f32_array(&vals, vec![loads, n])));
            }
        }
        if r.opt("coupledNoiseCal").is_none() && r.opt("noiseCal").is_some() {
            if n != 2 {
                return Err(unsupported("noiseCal replication requires two receptors"));
            }
            let vals = r
                .arr::<f32>("noiseCal", &[loads])?
                .into_iter()
                .flat_map(|v| [v, v])
                .collect::<Vec<_>>();
            values.push(("NOISE_CAL", f32_array(&vals, vec![loads, n])));
        }
        if r.opt("temperatureLoad").is_some() {
            values.push((
                "TEMPERATURE_LOAD",
                f64_array(
                    &r.arr::<f32>("temperatureLoad", &[loads])?
                        .into_iter()
                        .map(f64::from)
                        .collect::<Vec<_>>(),
                    vec![loads],
                ),
            ));
        }
        out.push("CALDEVICE", row(values))?;
    }
    Ok(())
}
fn weather(
    root: &Path,
    ranges: &[(i64, i64)],
    stations: &BTreeMap<usize, Row>,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    for r in table(root, "Weather")?.rows {
        let time = r.interval()?;
        if !time.selected(ranges) {
            continue;
        }
        let station = r.id("stationId", "Station")?;
        let station_i32 = checked_i32(&r, "stationId", station)?;
        let xyz = lookup(stations, "Station", station)?.point::<3>("position", &[3])?;
        let mut values = vec![
            ("ANTENNA_ID", i(-1)),
            ("TIME", f(time.time())),
            ("INTERVAL", f(time.seconds())),
            ("NS_WX_STATION_ID", i(station_i32)),
            ("NS_WX_STATION_POSITION", f64_array(&xyz, vec![3])),
        ];
        for (raw, ms, flag) in [
            ("pressure", "PRESSURE", "PRESSURE_FLAG"),
            ("relHumidity", "REL_HUMIDITY", "REL_HUMIDITY_FLAG"),
            ("temperature", "TEMPERATURE", "TEMPERATURE_FLAG"),
            ("dewPoint", "DEW_POINT", "DEW_POINT_FLAG"),
            ("windDirection", "WIND_DIRECTION", "WIND_DIRECTION_FLAG"),
            ("windSpeed", "WIND_SPEED", "WIND_SPEED_FLAG"),
        ] {
            let v = r.optional::<f32>(raw)?;
            let unit = if raw == "pressure" { 100.0 } else { 1.0 };
            values.push((
                ms,
                Value::Scalar(ScalarValue::Float32(v.unwrap_or(0.0) / unit)),
            ));
            values.push((flag, b(v.is_none())));
        }
        out.push("WEATHER", row(values))?;
    }
    Ok(())
}
pub(super) fn syscals(
    rows: Vec<Row>,
    ranges: &[(i64, i64)],
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    for r in rows {
        let time = r.interval()?;
        if !time.selected(ranges) {
            continue;
        }
        let antenna = *lookup(&j.antennas, "Antenna", r.id("antennaId", "Antenna")?)?;
        let sw = *lookup(
            &j.windows,
            "SpectralWindow",
            r.id("spectralWindowId", "SpectralWindow")?,
        )?;
        let num_receptor = r.num::<usize>("numReceptor")?;
        let num_chan = r.num::<usize>("numChan")?;
        let mut values = vec![
            ("ANTENNA_ID", i(antenna as i32)),
            ("FEED_ID", i(r.num("feedId")?)),
            ("SPECTRAL_WINDOW_ID", i(sw as i32)),
            ("TIME", f(time.time())),
            ("INTERVAL", f(time.seconds())),
        ];
        // ASDM SysCal arrays serialize in [numReceptor, numChan] C-order;
        // casacore Matrix(numReceptor, numChan) indexes (receptor, chan) directly.
        let mut staged_bytes = 0usize;
        for (raw_spec, ms_spec, raw_flag, ms_flag) in [
            ("tcalSpectrum", "TCAL_SPECTRUM", "tcalFlag", "TCAL_FLAG"),
            ("trxSpectrum", "TRX_SPECTRUM", "trxFlag", "TRX_FLAG"),
            ("tskySpectrum", "TSKY_SPECTRUM", "tskyFlag", "TSKY_FLAG"),
            ("tsysSpectrum", "TSYS_SPECTRUM", "tsysFlag", "TSYS_FLAG"),
            ("tantSpectrum", "TANT_SPECTRUM", "tantFlag", "TANT_FLAG"),
            (
                "tantTsysSpectrum",
                "TANT_TSYS_SPECTRUM",
                "tantTsysFlag",
                "TANT_TSYS_FLAG",
            ),
        ] {
            if let Some(raw_text) = r.opt(raw_spec) {
                let samples = num_receptor
                    .checked_mul(num_chan)
                    .ok_or_else(|| invalid("SYSCAL spectrum shape overflow"))?;
                let bytes = samples
                    .checked_mul(size_of::<f32>())
                    .ok_or_else(|| invalid("SYSCAL spectrum shape overflow"))?;
                if samples <= raw_text.trim().len().saturating_add(1) / 2 {
                    let peak = bytes
                        .checked_mul(2)
                        .and_then(|tmp| staged_bytes.checked_add(tmp))
                        .ok_or_else(|| invalid("SYSCAL spectrum shape overflow"))?;
                    out.admit(peak)?;
                }
                let spectrum = r.arr::<f32>(raw_spec, &[num_receptor, num_chan])?;
                values.push((ms_spec, f32_array(&spectrum, vec![num_receptor, num_chan])));
                staged_bytes = staged_bytes.saturating_add(bytes);
                if let Some(flag) = r.optional_flag(raw_flag)? {
                    values.push((ms_flag, b(flag)));
                }
            }
        }
        out.push("SYSCAL", row(values))?;
    }
    Ok(())
}

pub(super) fn read(
    root: &Path,
    ranges: &[(i64, i64)],
    stations: &BTreeMap<usize, Row>,
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    feeds(root, ranges, j, out)?;
    sources(root, ranges, j, out)?;
    weather(root, ranges, stations, out)
}

pub(crate) fn ancillary_table(
    name: &str,
    rows: Vec<casa_core::RecordValue>,
) -> Result<casa_tables::Table> {
    use casa_core::PrimitiveType::{Float32, Float64, Int32, String as Text};
    use casa_tables::{ColumnSchema as C, Table, TableSchema};
    let mut columns = vec![
        C::scalar("ANTENNA_ID", Int32),
        C::scalar("FEED_ID", Int32),
        C::scalar("SPECTRAL_WINDOW_ID", Int32),
        C::scalar("TIME", Float64),
        C::scalar("INTERVAL", Float64),
    ];
    match name {
        "CALDEVICE" => columns.extend([
            C::scalar("NUM_CAL_LOAD", Int32),
            C::array_variable("CAL_LOAD_NAMES", Text, Some(1)),
            C::scalar("NUM_RECEPTOR", Int32),
            C::array_variable("NOISE_CAL", Float32, Some(2)),
            C::array_variable("CAL_EFF", Float32, Some(2)),
            C::array_variable("TEMPERATURE_LOAD", Float64, Some(1)),
        ]),
        "SYSPOWER" => columns.extend(
            ["SWITCHED_DIFF", "SWITCHED_SUM", "REQUANTIZER_GAIN"]
                .map(|n| C::array_variable(n, Float32, Some(1))),
        ),
        _ => return Err(invalid(format!("unknown auxiliary table {name}"))),
    }
    let mut result =
        Table::with_schema(TableSchema::new(columns).map_err(|e| invalid(e.to_string()))?);
    for record in rows {
        result.add_row(record).map_err(|e| invalid(e.to_string()))?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asdm_import::metadata::MetadataError;
    use std::fs;

    #[test]
    fn sources_reject_i32_overflow_num_lines_and_parse_quoted_transitions() {
        let tmp = tempfile::tempdir().unwrap();
        let joins = Joins {
            windows: BTreeMap::from([(0, 0)]),
            ..Default::default()
        };
        fs::write(
            tmp.path().join("Source.xml"),
            "<SourceTable><row><sourceId>0</sourceId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
             <timeInterval>150 100</timeInterval><sourceName>S</sourceName><code>C</code>\
             <direction>1 2 0 0</direction><properMotion>1 2 0 0</properMotion>\
             <numLines>2147483648</numLines></row></SourceTable>",
        )
        .unwrap();
        let mut out = ArchiveMetadata {
            limit: usize::MAX,
            ..Default::default()
        };
        assert!(sources(tmp.path(), &[(100, 200)], &joins, &mut out).is_err());

        fs::write(
            tmp.path().join("Source.xml"),
            "<SourceTable><row><sourceId>0</sourceId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
             <timeInterval>150 100</timeInterval><sourceName>S</sourceName><code>C</code>\
             <direction>1 2 0 0</direction><properMotion>1 2 0 0</properMotion>\
             <numLines>1</numLines><transition>1 1 \"CO J=1-0\"</transition>\
             <restFrequency>1 1 115.27e9</restFrequency></row></SourceTable>",
        )
        .unwrap();
        sources(tmp.path(), &[(100, 200)], &joins, &mut out).unwrap();
        let row = &out.tables["SOURCE"][0];
        let Some(Value::Array(casa_core::ArrayValue::String(tr))) = row.get("TRANSITION") else {
            panic!("missing TRANSITION");
        };
        assert_eq!(tr[[0]], "CO J=1-0");
    }

    #[test]
    fn syscals_accept_numeric_flags_and_enforce_cumulative_staging_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let joins = Joins {
            antennas: BTreeMap::from([(0, 0)]),
            windows: BTreeMap::from([(0, 0)]),
            ..Default::default()
        };
        fs::write(
            tmp.path().join("SysCal.xml"),
            "<SysCalTable><row><antennaId>Antenna_0</antennaId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
             <feedId>0</feedId><timeInterval>150 100</timeInterval><numReceptor>2</numReceptor><numChan>4</numChan>\
             <tcalFlag>1</tcalFlag><tcalSpectrum>2 2 4 1 2 3 4 5 6 7 8</tcalSpectrum>\
             <tsysFlag>0</tsysFlag><tsysSpectrum>2 2 4 1 2 3 4 5 6 7 8</tsysSpectrum>\
             </row></SysCalTable>",
        )
        .unwrap();
        let rows = table(tmp.path(), "SysCal").unwrap().rows;
        // Budget allows one spectrum (2*32=64 bytes) but rejects cumulative staging of both (32 + 64 = 96 > 80).
        let mut tight = ArchiveMetadata {
            limit: 80,
            ..Default::default()
        };
        assert!(matches!(
            syscals(rows, &[(100, 200)], &joins, &mut tight),
            Err(MetadataError::Budget { .. })
        ));

        let rows = table(tmp.path(), "SysCal").unwrap().rows;
        let mut ok = ArchiveMetadata {
            limit: usize::MAX,
            ..Default::default()
        };
        syscals(rows, &[(100, 200)], &joins, &mut ok).unwrap();
        assert_eq!(
            ok.tables["SYSCAL"][0].get("TCAL_FLAG"),
            Some(&Value::Scalar(ScalarValue::Bool(true)))
        );
        assert_eq!(
            ok.tables["SYSCAL"][0].get("TSYS_FLAG"),
            Some(&Value::Scalar(ScalarValue::Bool(false)))
        );
    }
}
