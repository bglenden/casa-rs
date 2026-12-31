// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::xml::{Row, keyed, lookup};
use super::{
    Antenna, ArchiveMetadata, Description, Field, Joins, Polarization, Result, Window, invalid,
    row, unsupported,
};
use crate::subtable_rows::{b, f, f64_array, i, i32_array, s, string_array};

pub(super) fn antennas(
    root: &Path,
    stations: &BTreeMap<usize, Row>,
    out: &mut ArchiveMetadata,
    j: &mut Joins,
) -> Result<()> {
    for (id, r) in keyed(root, "Antenna", "antennaId")? {
        let station = lookup(stations, "Station", r.id("stationId", "Station")?)?;
        let position = station.point("position", &[3])?;
        let [x, y, z] = position;
        let (slon, clon) = y.atan2(x).sin_cos();
        let (slat, clat) = z.atan2(x.hypot(y)).sin_cos();
        let [east, north, up] = r.point("position", &[3])?;
        let radial = up * clat - north * slat;
        let emitted = [
            x - east * slon + radial * clon,
            y + east * clon + radial * slon,
            z + north * clat + up * slat,
        ];
        if !emitted.iter().all(|v| v.is_finite()) {
            return Err(r.err("position", "non-finite ITRF position"));
        }
        let diameter = r.num::<f64>("dishDiameter")?;
        if !diameter.is_finite() || diameter < 0.0 {
            return Err(r.err("dishDiameter", "invalid dish diameter"));
        }
        let offset = r.point::<3>("offset", &[3])?;
        let name = r.get("name")?.replace('&', "#");
        if r.get("antennaType")? != "GROUND_BASED" {
            return Err(unsupported("space/tracking antenna"));
        }
        out.push(
            "ANTENNA",
            row([
                ("NAME", s(&name)),
                ("STATION", s(station.get("name")?)),
                ("TYPE", s("GROUND-BASED")),
                ("MOUNT", s("ALT-AZ")),
                ("DISH_DIAMETER", f(diameter)),
                ("POSITION", f64_array(&emitted, vec![3])),
                ("OFFSET", f64_array(&offset, vec![3])),
                ("FLAG_ROW", b(false)),
            ]),
        )?;
        j.antennas.insert(id, out.antennas.len());
        out.antennas.push(Antenna {
            name,
            station_position: position,
        });
    }
    Ok(())
}

pub(super) fn fixed_direction(mut point: [f64; 2]) -> [f64; 2] {
    point[0] = point[0].sin().atan2(point[0].cos());
    point
}
pub(super) fn fields(root: &Path, out: &mut ArchiveMetadata, j: &mut Joins) -> Result<()> {
    for (id, r) in keyed(root, "Field", "fieldId")? {
        if r.opt("ephemerisId").is_some()
            || r.num::<usize>("numPoly")? != 1
            || r.opt("directionCode").unwrap_or("J2000") != "J2000"
        {
            return Err(unsupported("non-fixed or non-J2000 FIELD catalogue"));
        }
        let phase = fixed_direction(r.point("phaseDir", &[1, 2])?);
        let delay = fixed_direction(r.point("delayDir", &[1, 2])?);
        let reference = fixed_direction(r.point("referenceDir", &[1, 2])?);
        out.push(
            "FIELD",
            row([
                ("NAME", s(r.get("fieldName")?)),
                ("CODE", s(r.opt("code").unwrap_or(""))),
                ("NUM_POLY", i(0)),
                ("FLAG_ROW", b(false)),
                ("SOURCE_ID", i(r.optional("sourceId")?.unwrap_or(0))),
                (
                    "TIME",
                    f(r.optional::<i64>("time")?.unwrap_or(0) as f64 / 1e9),
                ),
                ("PHASE_DIR", f64_array(&phase, vec![2, 1])),
                ("DELAY_DIR", f64_array(&delay, vec![2, 1])),
                ("REFERENCE_DIR", f64_array(&reference, vec![2, 1])),
                ("EPHEMERIS_ID", i(-1)),
            ]),
        )?;
        j.fields.insert(id, out.fields.len());
        out.fields.push(Field { phase_dir: phase });
    }
    Ok(())
}

fn channels(r: &Row, key: &str, n: usize) -> Result<Vec<f64>> {
    let arr = format!("{key}Array");
    if r.opt(&arr).is_some() {
        return r.arr(&arr, &[n]);
    }
    Ok(vec![r.num(key)?; n])
}
fn enum_index(value: &str, options: &[&str]) -> Result<i32> {
    options
        .iter()
        .position(|&x| x == value)
        .map(|i| i as i32)
        .ok_or_else(|| unsupported(value))
}
fn window(r: &Row, j: &Joins, out: &mut ArchiveMetadata) -> Result<()> {
    let n = r.num::<usize>("numChan")?;
    if !(1..=1_048_576).contains(&n) {
        return Err(unsupported(
            "spectral channel count outside the import bound",
        ));
    }
    // Four numerical columns, two retained typed axes and their row-construction copies.
    out.admit(n.saturating_mul(10 * size_of::<f64>()))?;
    let frequencies = if r.opt("chanFreqArray").is_some() {
        r.arr("chanFreqArray", &[n])?
    } else {
        let start = r.num::<f64>("chanFreqStart")?;
        let step = r.num::<f64>("chanFreqStep")?;
        (0..n).map(|k| start + (k as f64) * step).collect()
    };
    let mut width = channels(r, "chanWidth", n)?;
    if frequencies[n - 1] < frequencies[0] {
        for w in &mut width {
            *w = -*w;
        }
    }
    let effective_bw = channels(r, "effectiveBw", n)?;
    let resolution = channels(r, "resolution", n)?;
    let ref_freq = r.num::<f64>("refFreq")?;
    let tot_bw = r.num::<f64>("totBandwidth")?;
    if frequencies
        .iter()
        .chain(&width)
        .chain(&effective_bw)
        .chain(&resolution)
        .chain([&ref_freq, &tot_bw])
        .any(|x| !x.is_finite())
        || effective_bw.iter().any(|x| *x <= 0.0)
    {
        return Err(invalid(
            "invalid spectral coordinate or effective bandwidth",
        ));
    }
    let baseband = r.get("basebandName")?;
    let bbc = enum_index(
        baseband,
        &[
            "NOBB",
            "BB_1",
            "BB_2",
            "BB_3",
            "BB_4",
            "BB_5",
            "BB_6",
            "BB_7",
            "BB_8",
            "BB_ALL",
            "A1C1_3BIT",
            "A2C2_3BIT",
            "AC_8BIT",
            "B1D1_3BIT",
            "B2D2_3BIT",
            "BD_8BIT",
            "BB_LSB",
            "BB_USB",
        ],
    )?;
    let frame = enum_index(
        r.opt("measFreqRef").unwrap_or("TOPO"),
        &[
            "REST", "LSRK", "LSRD", "BARY", "GEO", "TOPO", "GALACTO", "LGROUP", "CMB",
        ],
    )?;
    let net = enum_index(r.get("netSideband")?, &["NOSB", "LSB", "USB", "DSB"])?;
    let name = r.opt("name").unwrap_or("");
    let mut values = vec![
        ("NAME", s(name)),
        ("NUM_CHAN", i(n as i32)),
        ("REF_FREQUENCY", f(ref_freq)),
        ("CHAN_FREQ", f64_array(&frequencies, vec![n])),
        ("CHAN_WIDTH", f64_array(&width, vec![n])),
        ("EFFECTIVE_BW", f64_array(&effective_bw, vec![n])),
        ("RESOLUTION", f64_array(&resolution, vec![n])),
        ("TOTAL_BANDWIDTH", f(tot_bw)),
        ("MEAS_FREQ_REF", i(frame)),
        ("NET_SIDEBAND", i(net)),
        ("BBC_NO", i(bbc)),
        ("FLAG_ROW", b(false)),
        ("IF_CONV_CHAIN", i(0)),
        ("FREQ_GROUP", i(r.optional("freqGroup")?.unwrap_or(0))),
        ("FREQ_GROUP_NAME", s(r.opt("freqGroupName").unwrap_or(""))),
        ("SDM_WINDOW_FUNCTION", s(r.get("windowFunction")?)),
        ("SDM_NUM_BIN", i(r.optional("numBin")?.unwrap_or(1))),
        (
            "SDM_CORR_BIT",
            s(r.opt("correlationBit").unwrap_or("UNKNOWN")),
        ),
    ];
    if let Some(v) = r.optional_flag("quantization")? {
        values.push(("SDM_QUANTIZATION", b(v)));
    }
    if r.opt("assocSpectralWindowId").is_some() {
        let ids = r
            .tags("assocSpectralWindowId", "SpectralWindow")?
            .iter()
            .map(|k| Ok(*lookup(&j.windows, "SpectralWindow", *k)? as i32))
            .collect::<Result<Vec<_>>>()?;
        let kinds = r.vec::<String>("assocNature")?;
        if ids.len() != kinds.len() {
            return Err(invalid("spectral-window association shape"));
        }
        values.push(("ASSOC_SPW_ID", i32_array(&ids, vec![ids.len()])));
        // CASA SConverter::toVectorS leaves its allocated strings empty.
        values.push((
            "ASSOC_NATURE",
            string_array(&vec![""; kinds.len()], vec![kinds.len()]),
        ));
    }
    out.push("SPECTRAL_WINDOW", row(values))?;
    out.windows.push(Window {
        name: name.into(),
        baseband: baseband.into(),
        frequencies,
        effective_bw,
    });
    Ok(())
}

fn polarization(r: &Row, out: &mut ArchiveMetadata) -> Result<usize> {
    let count = r.num::<usize>("numCorr")?;
    let raw = r.arr::<String>("corrType", &[count])?;
    let pairs = r.arr::<String>("corrProduct", &[count, 2])?;
    for (product, receptors) in raw.iter().zip(pairs.as_chunks::<2>().0.iter()) {
        if receptors.concat() != *product {
            return Err(invalid(
                "polarization receptor products disagree with corrType",
            ));
        }
    }
    let expanded = match raw
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["RR", "RL", "LL"] => vec!["RR".into(), "RL".into(), "LR".into(), "LL".into()],
        ["XX", "XY", "YY"] => vec!["XX".into(), "XY".into(), "YX".into(), "YY".into()],
        ["XX"] | ["YY"] | ["RR"] | ["LL"] => raw,
        _ if count == 2 || count == 4 => raw,
        _ => return Err(unsupported("polarization sequence")),
    };
    if expanded.iter().collect::<BTreeSet<_>>().len() != expanded.len() {
        return Err(invalid("duplicate polarization product"));
    }
    let value = Polarization { products: expanded };
    if let Some(index) = out.polarizations.iter().position(|p| p == &value) {
        return Ok(index);
    }
    let n = value.products.len();
    let mut stokes = Vec::new();
    let mut pairs = vec![0; 2 * n];
    for (idx, p) in value.products.iter().enumerate() {
        let code = enum_index(p, &["RR", "RL", "LR", "LL", "XX", "XY", "YX", "YY"])? + 5;
        stokes.push(code);
        pairs[idx] = ((code - 5) % 4) / 2;
        pairs[n + idx] = (code - 5) % 2;
    }
    out.push(
        "POLARIZATION",
        row([
            ("NUM_CORR", i(n as i32)),
            ("CORR_TYPE", i32_array(&stokes, vec![n])),
            ("CORR_PRODUCT", i32_array(&pairs, vec![2, n])),
            ("FLAG_ROW", b(false)),
        ]),
    )?;
    let index = out.polarizations.len();
    out.polarizations.push(value);
    Ok(index)
}

pub(super) fn spectra(root: &Path, out: &mut ArchiveMetadata, j: &mut Joins) -> Result<()> {
    let dd = keyed(root, "DataDescription", "dataDescriptionId")?;
    let used = dd
        .values()
        .map(|r| r.id("spectralWindowId", "SpectralWindow"))
        .collect::<Result<BTreeSet<_>>>()?;
    let spws = keyed(root, "SpectralWindow", "spectralWindowId")?;
    let mut order: Vec<_> = spws.into_iter().collect();
    order.sort_by_key(|(k, _)| (!used.contains(k), *k));
    j.windows = order
        .iter()
        .enumerate()
        .map(|(new, (old, _))| (*old, new))
        .collect();
    for (_, r) in order {
        window(&r, j, out)?;
    }
    let mut pol = BTreeMap::new();
    for (id, r) in keyed(root, "Polarization", "polarizationId")? {
        pol.insert(id, polarization(&r, out)?);
    }
    for (id, r) in dd {
        let d = Description {
            window: *lookup(
                &j.windows,
                "SpectralWindow",
                r.id("spectralWindowId", "SpectralWindow")?,
            )?,
            polarization: *lookup(&pol, "Polarization", r.id("polOrHoloId", "Polarization")?)?,
        };
        let idx = if let Some(idx) = out.descriptions.iter().position(|p| *p == d) {
            idx
        } else {
            out.push(
                "DATA_DESCRIPTION",
                row([
                    ("SPECTRAL_WINDOW_ID", i(d.window as i32)),
                    ("POLARIZATION_ID", i(d.polarization as i32)),
                    ("FLAG_ROW", b(false)),
                ]),
            )?;
            out.descriptions.push(d);
            out.descriptions.len() - 1
        };
        j.descriptions.insert(id, idx);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn rejects_invalid_dish_diameter_non_finite_spw_scalars_and_duplicate_pols() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("Station.xml"),
            "<StationTable><row><stationId>Station_0</stationId><name>P0</name>\
             <position>1 3 1 0 0</position></row></StationTable>",
        )
        .unwrap();
        let stations = keyed(tmp.path(), "Station", "stationId").unwrap();
        for bad in ["-1.0", "NaN", "inf"] {
            fs::write(
                tmp.path().join("Antenna.xml"),
                format!(
                    "<AntennaTable><row><antennaId>Antenna_0</antennaId>\
                     <stationId>Station_0</stationId><name>A0</name>\
                     <position>1 3 0 0 0</position><offset>1 3 0 0 0</offset>\
                     <antennaType>GROUND_BASED</antennaType><dishDiameter>{bad}</dishDiameter>\
                     </row></AntennaTable>"
                ),
            )
            .unwrap();
            let mut out = ArchiveMetadata {
                limit: usize::MAX,
                ..Default::default()
            };
            assert!(antennas(tmp.path(), &stations, &mut out, &mut Joins::default()).is_err());
        }

        fs::write(
            tmp.path().join("DataDescription.xml"),
            "<DataDescriptionTable><row><dataDescriptionId>DataDescription_0</dataDescriptionId>\
             <polOrHoloId>Polarization_0</polOrHoloId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
             </row></DataDescriptionTable>",
        )
        .unwrap();
        fs::write(
            tmp.path().join("SpectralWindow.xml"),
            "<SpectralWindowTable><row><spectralWindowId>SpectralWindow_0</spectralWindowId>\
             <numChan>1</numChan><chanFreqStart>100</chanFreqStart><chanFreqStep>1</chanFreqStep>\
             <chanWidth>1</chanWidth><effectiveBw>1</effectiveBw><resolution>1</resolution>\
             <refFreq>NaN</refFreq><totBandwidth>1</totBandwidth><basebandName>NOBB</basebandName>\
             <netSideband>USB</netSideband><windowFunction>UNIFORM</windowFunction>\
             <quantization>1</quantization></row></SpectralWindowTable>",
        )
        .unwrap();
        fs::write(
            tmp.path().join("Polarization.xml"),
            "<PolarizationTable><row><polarizationId>Polarization_0</polarizationId>\
             <numCorr>2</numCorr><corrType>1 2 XX XX</corrType><corrProduct>2 2 2 X X X X</corrProduct>\
             </row></PolarizationTable>",
        )
        .unwrap();
        let mut out = ArchiveMetadata {
            limit: usize::MAX,
            ..Default::default()
        };
        assert!(spectra(tmp.path(), &mut out, &mut Joins::default()).is_err());

        // Fix refFreq; duplicate XX XX must still fail while numeric quantization=1 parses.
        let spw_ok = fs::read_to_string(tmp.path().join("SpectralWindow.xml"))
            .unwrap()
            .replace("NaN", "100");
        fs::write(tmp.path().join("SpectralWindow.xml"), spw_ok).unwrap();
        let mut out = ArchiveMetadata {
            limit: usize::MAX,
            ..Default::default()
        };
        let err = spectra(tmp.path(), &mut out, &mut Joins::default()).unwrap_err();
        assert!(err.to_string().contains("duplicate polarization"), "{err}");
    }
}
