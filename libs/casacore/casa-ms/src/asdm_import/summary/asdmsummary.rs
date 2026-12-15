// SPDX-License-Identifier: LGPL-3.0-or-later
//! Format ASDM metadata identically to CASA's `sdm.summarystr()` (`asdmsummary`).

use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::Path;

use crate::{MsError, MsResult};

use super::{
    XmlRow, format_asdm_ns_iso, parse_asdm_1d_tokens, read_optional_xml_table, read_xml_table,
};

/// Produce the exact multi-line `asdmsummary` (`sdm.summarystr()`) report for `asdm_dir`.
///
/// # Errors
/// Returns an error if `asdm_dir` does not exist or lacks required ASDM XML tables.
pub fn asdm_summary(asdm_dir: &Path) -> MsResult<Vec<String>> {
    if !asdm_dir.is_dir() {
        return Err(MsError::InvalidInput(format!(
            "ASDM path does not exist or is not a directory: {}",
            asdm_dir.display()
        )));
    }
    let _asdm = read_xml_table(asdm_dir, "ASDM")?;
    let exec_blocks = read_xml_table(asdm_dir, "ExecBlock")?;
    let antennas = read_xml_table(asdm_dir, "Antenna")?;
    let stations = read_xml_table(asdm_dir, "Station")?;
    let scans = read_xml_table(asdm_dir, "Scan")?;
    let subscans = read_optional_xml_table(asdm_dir, "Subscan")?;
    let main_rows = read_xml_table(asdm_dir, "Main")?;
    let configs = read_xml_table(asdm_dir, "ConfigDescription")?;
    let data_descs = read_xml_table(asdm_dir, "DataDescription")?;
    let spws = read_xml_table(asdm_dir, "SpectralWindow")?;
    let pols = read_xml_table(asdm_dir, "Polarization")?;

    let ctx = SummaryContext {
        antenna_map: index_rows(&antennas, "antennaId", "Antenna")?,
        station_map: index_rows(&stations, "stationId", "Station")?,
        config_map: index_rows(&configs, "configDescriptionId", "ConfigDescription")?,
        dd_map: index_rows(&data_descs, "dataDescriptionId", "DataDescription")?,
        spw_map: index_rows(&spws, "spectralWindowId", "SpectralWindow")?,
        pol_map: index_rows(&pols, "polarizationId", "Polarization")?,
        scans: &scans,
        subscans: &subscans,
        main_rows: &main_rows,
    };

    let mut lines = Vec::new();
    let banner =
        "========================================================================================";
    lines.push(banner.to_string());
    lines.push(format!("ASDM dataset :{}", asdm_dir.display()));
    lines.push(banner.to_string());

    for eb in &exec_blocks {
        append_exec_block(&ctx, eb, &mut lines)?;
    }

    Ok(lines)
}

struct SummaryContext<'a> {
    antenna_map: BTreeMap<String, &'a XmlRow>,
    station_map: BTreeMap<String, &'a XmlRow>,
    config_map: BTreeMap<String, &'a XmlRow>,
    dd_map: BTreeMap<String, &'a XmlRow>,
    spw_map: BTreeMap<String, &'a XmlRow>,
    pol_map: BTreeMap<String, &'a XmlRow>,
    scans: &'a [XmlRow],
    subscans: &'a [XmlRow],
    main_rows: &'a [XmlRow],
}

fn append_exec_block(
    ctx: &SummaryContext<'_>,
    eb: &XmlRow,
    lines: &mut Vec<String>,
) -> MsResult<()> {
    let eb_id = eb.get("execBlockId", "ExecBlock")?.trim();
    let telescope = eb.opt("telescopeName").unwrap_or("").trim();
    let config_name = eb.opt("configName").unwrap_or("").trim();
    let observer = eb.opt("observerName").unwrap_or("").trim();
    let start_ns = eb.parse_i64("startTime", "ExecBlock")?;
    let end_ns = eb.parse_i64("endTime", "ExecBlock")?;
    let aborted = eb
        .opt("aborted")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));

    lines.push(String::new());
    lines.push(format!("Exec Block : {eb_id}"));
    lines.push(format!("Telescope : {telescope}"));
    lines.push(format!("Configuration name : {config_name}"));
    lines.push(format!("Observer name : {observer}"));
    lines.push(format!(
        "The exec block started on {} and ended on {}",
        format_asdm_ns_iso(start_ns),
        format_asdm_ns_iso(end_ns)
    ));
    if aborted {
        lines.push("It was aborted.".to_string());
    }

    let eb_antennas = eb
        .opt("antennaId")
        .map(parse_asdm_1d_tokens)
        .unwrap_or_default();
    lines.push(String::new());
    lines.push(format!(
        "{} antennas have been used in this exec block.",
        eb_antennas.len()
    ));
    lines.push(
        "        Id     Name         Make Station    Diameter         X              Y             Z"
            .to_string(),
    );
    for ant_id in &eb_antennas {
        let Some(ant) = ctx.antenna_map.get(ant_id.as_str()) else {
            continue;
        };
        let ant_name = ant.opt("name").unwrap_or("").trim();
        let make = ant.opt("antennaMake").unwrap_or("UNDEFINED").trim();
        let make = if make.is_empty() { "UNDEFINED" } else { make };
        let diam = ant.parse_f64("dishDiameter", "Antenna").unwrap_or(0.0);
        let station_id = ant.opt("stationId").unwrap_or("").trim();
        let (station_name, xyz) = match ctx.station_map.get(station_id) {
            Some(st) => (
                st.opt("name").unwrap_or("").trim(),
                parse_xyz(st.opt("position").unwrap_or("")),
            ),
            None => ("", parse_xyz(ant.opt("position").unwrap_or(""))),
        };
        lines.push(format!(
            "     {ant_id:>9}  {ant_name:<4}{make:>13}{station_name:>6}{:>10}{:>15}{:>15}{:>15}",
            cpp_real_10(diam),
            cpp_real_10(xyz[0]),
            cpp_real_10(xyz[1]),
            cpp_real_10(xyz[2]),
        ));
    }

    let mut eb_scans: Vec<&XmlRow> = ctx
        .scans
        .iter()
        .filter(|s| s.opt("execBlockId").map(str::trim) == Some(eb_id))
        .collect();
    eb_scans.sort_by_key(|s| s.parse_i32("scanNumber", "Scan").unwrap_or(0));

    lines.push(String::new());
    lines.push(format!(
        "Number of scans in this exec Block : {}",
        eb_scans.len()
    ));

    for scan in eb_scans {
        append_scan_lines(ctx, eb_id, scan, lines)?;
    }
    Ok(())
}

fn append_scan_lines(
    ctx: &SummaryContext<'_>,
    eb_id: &str,
    scan: &XmlRow,
    lines: &mut Vec<String>,
) -> MsResult<()> {
    let scan_num = scan.parse_i32("scanNumber", "Scan")?;
    let s_start = format_asdm_ns_iso(scan.parse_i64("startTime", "Scan")?);
    let s_end = format_asdm_ns_iso(scan.parse_i64("endTime", "Scan")?);
    let intents = scan
        .opt("scanIntent")
        .map(parse_asdm_1d_tokens)
        .unwrap_or_default();
    let fields = scan
        .opt("fieldName")
        .map(parse_asdm_1d_tokens)
        .unwrap_or_default();
    let source = scan.opt("sourceName").unwrap_or("").trim();

    lines.push(String::new());
    lines.push(format!("scan #{scan_num} from {s_start} to {s_end}"));
    if !intents.is_empty() {
        lines.push(format!("\tIntents : {}", intents.join(",")));
    }
    if !fields.is_empty() {
        lines.push(format!("\tFields : {}", fields.join(",")));
    }
    if !source.is_empty() {
        lines.push(format!("\tSources : {source}"));
    }

    let mut matching_subscans: Vec<&XmlRow> = ctx
        .subscans
        .iter()
        .filter(|sub| {
            sub.opt("execBlockId").map(str::trim) == Some(eb_id)
                && sub.parse_i32("scanNumber", "Subscan").ok() == Some(scan_num)
        })
        .collect();
    matching_subscans.sort_by_key(|sub| sub.parse_i32("subscanNumber", "Subscan").unwrap_or(0));

    for sub in matching_subscans {
        let sub_num = sub.parse_i32("subscanNumber", "Subscan")?;
        let sub_start = format_asdm_ns_iso(sub.parse_i64("startTime", "Subscan")?);
        let sub_end = format_asdm_ns_iso(sub.parse_i64("endTime", "Subscan")?);
        let sub_intent = sub.opt("subscanIntent").unwrap_or("").trim();
        let n_int = sub
            .parse_i32("numberIntegration", "Subscan")
            .or_else(|_| sub.parse_i32("numIntegration", "Subscan"))
            .unwrap_or(0);
        let sub_ints = sub
            .opt("numberSubintegration")
            .or_else(|| sub.opt("numSubintegration"))
            .map(parse_asdm_1d_tokens)
            .unwrap_or_default();

        lines.push(format!(
            "\tSubscan #{sub_num} from {sub_start} to {sub_end}"
        ));
        lines.push(format!("\t\tIntent : {sub_intent}"));
        lines.push(format!("\t\tNumber of integrations : {n_int}"));
        if !sub_ints.is_empty() && sub_ints.iter().any(|v| v != "0") {
            lines.push(format!(
                "\t\tNumber of subintegrations per integration : {}",
                sub_ints.join(",")
            ));
        }

        let matching_mains = ctx.main_rows.iter().filter(|m| {
            m.opt("execBlockId").map(str::trim) == Some(eb_id)
                && m.parse_i32("scanNumber", "Main").ok() == Some(scan_num)
                && m.parse_i32("subscanNumber", "Main").ok() == Some(sub_num)
        });
        for main_row in matching_mains {
            append_main_lines(ctx, main_row, lines);
        }
    }
    Ok(())
}

fn append_main_lines(ctx: &SummaryContext<'_>, main_row: &XmlRow, lines: &mut Vec<String>) {
    let uid = main_row
        .opt("dataUID")
        .or_else(|| main_row.opt("dataOid"))
        .and_then(|s| s.split_ascii_whitespace().next())
        .unwrap_or("");
    let m_int = main_row
        .parse_i32("numIntegration", "Main")
        .or_else(|_| main_row.parse_i32("numberIntegration", "Main"))
        .unwrap_or(0);
    let time_sampling = main_row.opt("timeSampling").unwrap_or("").trim();
    let cfg_id = main_row.opt("configDescriptionId").unwrap_or("").trim();
    let cfg = ctx.config_map.get(cfg_id);
    let corr_mode = cfg
        .and_then(|c| c.opt("correlationMode"))
        .unwrap_or("")
        .trim();
    let spec_type = cfg.and_then(|c| c.opt("spectralType")).unwrap_or("").trim();
    let atm_corr = cfg
        .and_then(|c| c.opt("atmPhaseCorrection"))
        .map(parse_asdm_1d_tokens)
        .unwrap_or_default()
        .join(" ");

    lines.push(String::new());
    lines.push(format!("\t\t Binary data in {uid}"));
    lines.push(format!("\t\t Number of integrations : {m_int}"));
    lines.push(format!("\t\t Time sampling : {time_sampling}"));
    lines.push(format!("\t\t Correlation Mode : {corr_mode}"));
    lines.push(format!("\t\t Spectral resolution type : {spec_type}"));
    lines.push(format!("\t\t Atmospheric phase correction : {atm_corr}"));

    let dd_ids = cfg
        .and_then(|c| c.opt("dataDescriptionId"))
        .map(parse_asdm_1d_tokens)
        .unwrap_or_default();
    for dd_id in dd_ids {
        let Some(dd) = ctx.dd_map.get(dd_id.as_str()) else {
            continue;
        };
        let spw_id = dd.opt("spectralWindowId").unwrap_or("").trim();
        let pol_id = dd.opt("polOrHoloId").unwrap_or("").trim();
        let (num_chan, frame, first_chan, chan_width) = match ctx.spw_map.get(spw_id) {
            Some(spw) => {
                let n = spw.parse_i32("numChan", "SpectralWindow").unwrap_or(0);
                let f = spw.opt("measFreqRef").unwrap_or("TOPO").trim();
                let f = if f.is_empty() { "TOPO" } else { f };
                (n, f, first_channel_hz(spw), channel_width_hz(spw))
            }
            None => (0, "TOPO", 0.0, 0.0),
        };
        let corr = ctx
            .pol_map
            .get(pol_id)
            .and_then(|p| p.opt("corrType"))
            .map(parse_asdm_1d_tokens)
            .unwrap_or_default()
            .join(",");
        lines.push(format!(
            "\t\t {spw_id} : numChan = {num_chan}, frame = {frame}, firstChan = {}, chandWidth = {} x {pol_id} : corr = {corr}",
            cpp_real_10(first_chan),
            cpp_real_10(chan_width),
        ));
    }
}

fn index_rows<'a>(
    rows: &'a [XmlRow],
    key: &str,
    table: &str,
) -> MsResult<BTreeMap<String, &'a XmlRow>> {
    let mut map = BTreeMap::new();
    for row in rows {
        let id = row.get(key, table)?.trim().to_string();
        map.insert(id, row);
    }
    Ok(map)
}

fn parse_xyz(raw: &str) -> [f64; 3] {
    let vals: Vec<f64> = parse_asdm_1d_tokens(raw)
        .into_iter()
        .filter_map(|s| s.parse::<f64>().ok())
        .collect();
    [
        vals.first().copied().unwrap_or(0.0),
        vals.get(1).copied().unwrap_or(0.0),
        vals.get(2).copied().unwrap_or(0.0),
    ]
}

fn first_channel_hz(spw: &XmlRow) -> f64 {
    if let Some(raw) = spw.opt("chanFreqStart")
        && let Ok(val) = raw.trim().parse::<f64>()
    {
        return val;
    }
    if let Some(raw) = spw.opt("chanFreqArray")
        && let Some(first) = parse_asdm_1d_tokens(raw).first()
        && let Ok(val) = first.parse::<f64>()
    {
        return val;
    }
    spw.opt("refFreq")
        .and_then(|s| s.trim().parse::<f64>().ok())
        .unwrap_or(0.0)
}

fn channel_width_hz(spw: &XmlRow) -> f64 {
    if let Some(raw) = spw.opt("chanWidth")
        && let Ok(val) = raw.trim().parse::<f64>()
    {
        return val;
    }
    if let Some(raw) = spw.opt("chanWidthArray")
        && let Some(first) = parse_asdm_1d_tokens(raw).first()
        && let Ok(val) = first.parse::<f64>()
    {
        return val;
    }
    0.0
}

/// Format an `f64` using C++ `std::ostream` `setprecision(10)` defaultfloat rules.
fn cpp_real_10(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if !value.is_finite() {
        return value.to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let scientific = format!("{value:.9e}");
    let (significand, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("exponent");
    if !(-4..10).contains(&exponent) {
        let mut out = String::new();
        let trimmed = trim_decimal(significand);
        let _ = write!(out, "{trimmed}e{exponent:+03}");
        out
    } else {
        let decimals = (9 - exponent).max(0) as usize;
        trim_decimal(&format!("{value:.decimals$}")).to_string()
    }
}

fn trim_decimal(text: &str) -> &str {
    text.split_once('.')
        .map_or(text, |_| text.trim_end_matches('0').trim_end_matches('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asdm_summary_matches_casa_676_reference_outputs() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../target/casatestdata/sdm");
        let bench = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../target/wave2-benchmarks/asdm_samples");
        for (dataset, expected_file) in [
            ("uid___X5f_X18951_X1", "uid___X5f_X18951_X1.txt"),
            (
                "X_osro_013.55979.93803716435",
                "X_osro_013.55979.93803716435.txt",
            ),
        ] {
            let sdm = root.join(dataset);
            let ref_path = bench.join(expected_file);
            if !sdm.join("ASDM.xml").is_file() || !ref_path.is_file() {
                continue;
            }
            let actual = asdm_summary(&sdm).unwrap();
            let expected: Vec<String> = std::fs::read_to_string(&ref_path)
                .unwrap()
                .lines()
                .map(ToOwned::to_owned)
                .collect();
            assert_eq!(
                actual.len(),
                expected.len(),
                "line count mismatch for {dataset}"
            );
            for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
                if i == 1 {
                    // Line 1 contains the local filesystem path.
                    assert!(a.starts_with("ASDM dataset :"));
                    continue;
                }
                assert_eq!(a, e, "{dataset} mismatch at line {}", i + 1);
            }
        }
    }

    #[test]
    fn asdm_summary_reads_schema_v3_num_integration_tags() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path();
        std::fs::write(d.join("ASDM.xml"), "<ASDM/>").unwrap();
        std::fs::write(
            d.join("ExecBlock.xml"),
            "<ExecBlockTable><row><execBlockId>EB_0</execBlockId><telescopeName>ALMA</telescopeName><configName>A</configName><observerName>x</observerName><startTime>4890409557871000000</startTime><endTime>4890413355836000000</endTime><antennaId>1 0</antennaId></row></ExecBlockTable>",
        )
        .unwrap();
        std::fs::write(d.join("Antenna.xml"), "<AntennaTable/>").unwrap();
        std::fs::write(d.join("Station.xml"), "<StationTable/>").unwrap();
        std::fs::write(
            d.join("Scan.xml"),
            "<ScanTable><row><execBlockId>EB_0</execBlockId><scanNumber>1</scanNumber><startTime>4890409708882000000</startTime><endTime>4890409791571000000</endTime></row></ScanTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("Subscan.xml"),
            "<SubscanTable><row><execBlockId>EB_0</execBlockId><scanNumber>1</scanNumber><subscanNumber>1</subscanNumber><startTime>4890409733520000000</startTime><endTime>4890409743600000000</endTime><subscanIntent>ON_SOURCE</subscanIntent><numIntegration>5</numIntegration><numSubintegration>1 5 2 2 2 2 2</numSubintegration></row></SubscanTable>",
        )
        .unwrap();
        for t in [
            "Main",
            "ConfigDescription",
            "DataDescription",
            "SpectralWindow",
            "Polarization",
        ] {
            std::fs::write(d.join(format!("{t}.xml")), format!("<{t}Table/>")).unwrap();
        }
        let lines = asdm_summary(d).unwrap();
        assert!(
            lines
                .iter()
                .any(|l| l.contains("Number of integrations : 5"))
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("Number of subintegrations per integration : 2,2,2,2,2"))
        );
    }
}
