// SPDX-License-Identifier: LGPL-3.0-or-later
//! Scan/spectral/field/antenna summary for ASDM (`listsdm`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::measures::position::{MPosition, PositionRef};
use casa_core::quanta::format::{ANGLE, TIME, YMD, format_angle, format_time};

use crate::{MsError, MsResult};

use super::{
    channel_width_hz, first_channel_hz, index_rows, parse_asdm_1d_tokens, parse_tag_index,
    parse_xyz, read_optional_xml_table, read_xml_table,
};

/// One scan entry returned in the `listsdm` dictionary (`scandict[scan_num]`).
#[derive(Debug, Clone, PartialEq)]
pub struct SdmScanEntry {
    /// Start timestamp in CASA YMD format (`YYYY/MM/DD/HH:MM:SS.ss`).
    pub start: String,
    /// End timestamp in CASA YMD format (`YYYY/MM/DD/HH:MM:SS.ss`).
    pub end: String,
    /// Timerange string (`start~end`).
    pub timerange: String,
    /// Source name.
    pub source: String,
    /// Space-joined scan intents.
    pub intent: String,
    /// Number of subscans.
    pub nsubs: i32,
    /// Field ID (`-1` if unresolved).
    pub field: i32,
    /// List of SPW ID lists per matching Main row.
    pub spws: Vec<Vec<i32>>,
    /// List of channel counts per matching Main row.
    pub nchan: Vec<Vec<i32>>,
    /// List of reference frequencies (Hz) per matching Main row.
    pub reffreq: Vec<Vec<f64>>,
    /// List of channel widths (Hz) per matching Main row.
    pub chanwidth: Vec<Vec<f64>>,
    /// List of baseband names per matching Main row.
    pub baseband: Vec<Vec<String>>,
}

/// Spectral window entry formatted by `listsdm`.
#[derive(Debug, Clone, PartialEq)]
pub struct SdmSpectralWindowInfo {
    /// Numeric SPW index.
    pub spw_id: i32,
    /// Number of channels.
    pub num_chan: i32,
    /// Channel 0 frequency in Hz.
    pub chan0_hz: f64,
    /// Channel width in Hz.
    pub chan_width_hz: f64,
    /// Total bandwidth in Hz.
    pub tot_bandwidth_hz: f64,
    /// Baseband name.
    pub baseband: String,
}

/// Field entry formatted by `listsdm`.
#[derive(Debug, Clone, PartialEq)]
pub struct SdmFieldInfo {
    /// Numeric field ID.
    pub field_id: i32,
    /// Field code.
    pub code: String,
    /// Field name.
    pub name: String,
    /// Formatted RA (`HH:MM:SS.ss`).
    pub ra: String,
    /// Formatted Dec (`+DDD.MM.SS.sss`).
    pub dec: String,
    /// Source ID.
    pub source_id: i32,
}

/// Antenna entry formatted by `listsdm`.
#[derive(Debug, Clone, PartialEq)]
pub struct SdmAntennaInfo {
    /// Numeric antenna ID.
    pub antenna_id: i32,
    /// Antenna name.
    pub name: String,
    /// Station pad name.
    pub station: String,
    /// Dish diameter in metres.
    pub dish_diameter_m: f64,
    /// Formatted WGS84 latitude.
    pub latitude: String,
    /// Formatted WGS84 longitude.
    pub longitude: String,
}

/// Complete `listsdm` output: scan dictionary plus formatted log lines.
#[derive(Debug, Clone)]
pub struct SdmListing {
    /// Scan dictionary keyed by `scanNumber` (`1..`).
    pub scans: BTreeMap<i32, SdmScanEntry>,
    /// Spectral window metadata rows.
    pub spectral_windows: Vec<SdmSpectralWindowInfo>,
    /// Field metadata rows.
    pub fields: Vec<SdmFieldInfo>,
    /// Antenna metadata rows.
    pub antennas: Vec<SdmAntennaInfo>,
    /// Formatted log lines matching CASA `listsdm`.
    pub log_lines: Vec<String>,
}

/// Summarize an ASDM directory for `listsdm`.
///
/// # Errors
/// Returns an error if `sdm_dir` or required XML files (such as `Scan.xml`) do not exist
/// or contain invalid XML/numbers.
pub fn list_sdm(sdm_dir: &Path) -> MsResult<SdmListing> {
    if !sdm_dir.is_dir() {
        return Err(MsError::InvalidInput(format!(
            "SDM directory does not exist: {}",
            sdm_dir.display()
        )));
    }
    let scan_rows = read_xml_table(sdm_dir, "Scan")?;
    let main_rows = read_xml_table(sdm_dir, "Main")?;
    let config_rows = read_xml_table(sdm_dir, "ConfigDescription")?;
    let dd_rows = read_xml_table(sdm_dir, "DataDescription")?;
    let spw_rows = read_xml_table(sdm_dir, "SpectralWindow")?;
    let field_rows = read_xml_table(sdm_dir, "Field")?;
    let ant_rows = read_xml_table(sdm_dir, "Antenna")?;
    let station_rows = read_xml_table(sdm_dir, "Station")?;
    let exec_rows = read_optional_xml_table(sdm_dir, "ExecBlock")?;

    let config_to_dds = read_config_dd_map(&config_rows)?;
    let dd_to_spw = read_dd_spw_map(&dd_rows)?;
    let spws_by_id = read_spws_by_id(&spw_rows)?;
    let fields = read_sdm_fields(&field_rows)?;
    let antennas = read_sdm_antennas(&ant_rows, &station_rows)?;

    let mut log_lines = format_exec_block_header(sdm_dir, exec_rows.first());
    log_lines.push("Scan listing:".to_string());
    log_lines.push(
        "  Timerange (UTC)           Scan FldID  FieldName       SpwIDs         Intent(s)"
            .to_string(),
    );

    let scans = build_sdm_scans(
        &scan_rows,
        &main_rows,
        &config_to_dds,
        &dd_to_spw,
        &spws_by_id,
        &mut log_lines,
    )?;

    let spectral_windows: Vec<SdmSpectralWindowInfo> = spws_by_id.into_values().collect();
    append_summary_tables(&spectral_windows, &fields, &antennas, &mut log_lines);

    Ok(SdmListing {
        scans,
        spectral_windows,
        fields,
        antennas,
        log_lines,
    })
}

fn read_config_dd_map(config_rows: &[super::XmlRow]) -> MsResult<BTreeMap<String, Vec<String>>> {
    let mut map = BTreeMap::new();
    for row in config_rows {
        let id = row
            .get("configDescriptionId", "ConfigDescription")?
            .trim()
            .to_string();
        let dds = row
            .opt("dataDescriptionId")
            .map(parse_asdm_1d_tokens)
            .unwrap_or_default();
        map.insert(id, dds);
    }
    Ok(map)
}

fn read_dd_spw_map(dd_rows: &[super::XmlRow]) -> MsResult<BTreeMap<String, i32>> {
    let mut map = BTreeMap::new();
    for row in dd_rows {
        let id = row
            .get("dataDescriptionId", "DataDescription")?
            .trim()
            .to_string();
        let spw_tag = row.get("spectralWindowId", "DataDescription")?.trim();
        let spw_id = parse_tag_index(spw_tag).ok_or_else(|| {
            MsError::InvalidInput(format!(
                "invalid DataDescription.spectralWindowId {spw_tag}"
            ))
        })?;
        map.insert(id, spw_id);
    }
    Ok(map)
}

fn read_spws_by_id(spw_rows: &[super::XmlRow]) -> MsResult<BTreeMap<i32, SdmSpectralWindowInfo>> {
    let mut map = BTreeMap::new();
    for row in spw_rows {
        let tag = row.get("spectralWindowId", "SpectralWindow")?.trim();
        let spw_id = parse_tag_index(tag).ok_or_else(|| {
            MsError::InvalidInput(format!("invalid SpectralWindow.spectralWindowId {tag}"))
        })?;
        let num_chan = row.parse_i32("numChan", "SpectralWindow")?;
        let ref_freq = row.parse_f64("refFreq", "SpectralWindow")?;
        let tot_bw = row.parse_f64("totBandwidth", "SpectralWindow")?;
        let chan0 = first_channel_hz(row, Some(ref_freq));
        let chan_width = channel_width_hz(row);
        let baseband = row.opt("basebandName").unwrap_or("").trim().to_string();
        map.insert(
            spw_id,
            SdmSpectralWindowInfo {
                spw_id,
                num_chan,
                chan0_hz: chan0,
                chan_width_hz: chan_width,
                tot_bandwidth_hz: tot_bw,
                baseband,
            },
        );
    }
    Ok(map)
}

fn read_sdm_fields(field_rows: &[super::XmlRow]) -> MsResult<Vec<SdmFieldInfo>> {
    let mut fields = Vec::with_capacity(field_rows.len());
    for row in field_rows {
        let tag = row.get("fieldId", "Field")?.trim();
        let field_id = parse_tag_index(tag).unwrap_or(0);
        let name = row.opt("fieldName").unwrap_or("").trim().to_string();
        let code = row.opt("code").unwrap_or("").trim().to_string();
        let source_id = row
            .opt("sourceId")
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0);
        let dir_tokens = row
            .opt("referenceDir")
            .filter(|s| !s.trim().is_empty())
            .or_else(|| row.opt("phaseDir"))
            .map(parse_dir_values)
            .unwrap_or([0.0, 0.0]);
        fields.push(SdmFieldInfo {
            field_id,
            code,
            name,
            ra: format_angle(dir_tokens[0], TIME, 6),
            dec: format_angle(dir_tokens[1], ANGLE, 7),
            source_id,
        });
    }
    Ok(fields)
}

fn read_sdm_antennas(
    ant_rows: &[super::XmlRow],
    station_rows: &[super::XmlRow],
) -> MsResult<Vec<SdmAntennaInfo>> {
    let station_map = index_rows(station_rows, "stationId", "Station")?;
    let mut antennas = Vec::with_capacity(ant_rows.len());
    for row in ant_rows {
        let tag = row.get("antennaId", "Antenna")?.trim();
        let antenna_id = parse_tag_index(tag).unwrap_or(0);
        let name = row.opt("name").unwrap_or("").trim().to_string();
        let diam = row.parse_f64("dishDiameter", "Antenna").unwrap_or(0.0);
        let st_id = row.opt("stationId").unwrap_or("").trim();
        let (st_name, xyz) = match station_map.get(st_id) {
            Some(st) => (
                st.opt("name").unwrap_or("").trim().to_string(),
                parse_xyz(st.opt("position").unwrap_or("")),
            ),
            None => (String::new(), [0.0, 0.0, 0.0]),
        };
        let (lat_rad, lon_rad) = if xyz == [0.0, 0.0, 0.0] {
            (0.0, 0.0)
        } else {
            let pos = MPosition::new_itrf(xyz[0], xyz[1], xyz[2]);
            match pos.convert_to(PositionRef::WGS84) {
                Ok(wgs) => {
                    let [lon, lat, _] = wgs.values();
                    (lat, lon)
                }
                Err(_) => (0.0, 0.0),
            }
        };
        antennas.push(SdmAntennaInfo {
            antenna_id,
            name,
            station: st_name,
            dish_diameter_m: diam,
            latitude: format_angle(lat_rad, ANGLE, 5),
            longitude: format_angle(lon_rad, ANGLE, 5),
        });
    }
    Ok(antennas)
}

fn format_exec_block_header(sdm_dir: &Path, eb: Option<&super::XmlRow>) -> Vec<String> {
    let mut log_lines = Vec::new();
    if let Some(eb) = eb {
        let s_ns = eb.parse_i64("startTime", "ExecBlock").unwrap_or(0);
        let e_ns = eb.parse_i64("endTime", "ExecBlock").unwrap_or(0);
        let obs_start = format_mjd_ymd(s_ns, 8);
        let obs_end = format_mjd_ymd(e_ns, 8);
        let int_s = (i128::from(e_ns) - i128::from(s_ns)) as f64 * 1.0e-9;
        let telescope = eb.opt("telescopeName").unwrap_or("").trim();
        let config = eb.opt("configName").unwrap_or("").trim();
        let observer = eb.opt("observerName").unwrap_or("").trim();
        let nant = eb.opt("numAntenna").unwrap_or("0").trim();
        log_lines.push(
            "================================================================================"
                .to_string(),
        );
        log_lines.push(format!("   SDM File: {}", sdm_dir.display()));
        log_lines.push(
            "================================================================================"
                .to_string(),
        );
        log_lines.push(format!("   Observed from {obs_start} to {obs_end} (UTC)"));
        log_lines.push(format!(
            "   Total integration time = {int_s:.2} seconds ({:.2} hours)",
            int_s / 3600.0
        ));
        log_lines.push(format!(
            "   Observer: {observer}  Telescope: {telescope} ({config} config, {nant} antennas)"
        ));
        log_lines.push(" ".to_string());
    }
    log_lines
}

fn build_sdm_scans(
    scan_rows: &[super::XmlRow],
    main_rows: &[super::XmlRow],
    config_to_dds: &BTreeMap<String, Vec<String>>,
    dd_to_spw: &BTreeMap<String, i32>,
    spws_by_id: &BTreeMap<i32, SdmSpectralWindowInfo>,
    log_lines: &mut Vec<String>,
) -> MsResult<BTreeMap<i32, SdmScanEntry>> {
    let mut mains_by_scan: BTreeMap<i32, Vec<&super::XmlRow>> = BTreeMap::new();
    for mrow in main_rows {
        if let Ok(scan_num) = mrow.parse_i32("scanNumber", "Main") {
            mains_by_scan.entry(scan_num).or_default().push(mrow);
        }
    }

    let mut scans = BTreeMap::new();
    for srow in scan_rows {
        let scan_num = srow.parse_i32("scanNumber", "Scan")?;
        let nsubs = srow
            .opt("numSubscan")
            .or_else(|| srow.opt("numSubScan"))
            .and_then(|v| v.trim().parse::<i32>().ok())
            .unwrap_or(0);
        let intent = srow
            .opt("scanIntent")
            .map(parse_asdm_1d_tokens)
            .unwrap_or_default()
            .join(" ");
        let start_ns = srow.parse_i64("startTime", "Scan")?;
        let end_ns = srow.parse_i64("endTime", "Scan")?;
        let start = format_mjd_ymd(start_ns, 8);
        let end = format_mjd_ymd(end_ns, 8);
        let start_hms = start.rsplit_once('/').map_or(start.as_str(), |(_, t)| t);
        let end_hms = end.rsplit_once('/').map_or(end.as_str(), |(_, t)| t);
        let timerange = format!("{start}~{end}");
        let source = srow.opt("sourceName").unwrap_or("").trim().to_string();

        let mut field_id = -1;
        let mut spws_list = Vec::new();
        let mut nchan_list = Vec::new();
        let mut reffreq_list = Vec::new();
        let mut chanwidth_list = Vec::new();
        let mut baseband_list = Vec::new();
        let mut unique_spws = BTreeSet::new();

        for &mrow in mains_by_scan
            .get(&scan_num)
            .map(Vec::as_slice)
            .unwrap_or(&[])
        {
            if field_id == -1
                && let Some(ftag) = mrow.opt("fieldId")
                && let Some(fid) = parse_tag_index(ftag)
            {
                field_id = fid;
            }
            let cfg_id = mrow.opt("configDescriptionId").unwrap_or("").trim();
            let dd_ids = config_to_dds.get(cfg_id).map(Vec::as_slice).unwrap_or(&[]);
            let mut row_spws = Vec::new();
            let mut row_nchan = Vec::new();
            let mut row_reffreq = Vec::new();
            let mut row_cw = Vec::new();
            let mut row_bb = Vec::new();
            for dd in dd_ids {
                if let Some(&spw_id) = dd_to_spw.get(dd)
                    && let Some(spw) = spws_by_id.get(&spw_id)
                {
                    row_spws.push(spw_id);
                    row_nchan.push(spw.num_chan);
                    row_reffreq.push(spw.chan0_hz);
                    row_cw.push(spw.chan_width_hz);
                    row_bb.push(spw.baseband.clone());
                    unique_spws.insert(spw_id);
                }
            }
            spws_list.push(row_spws);
            nchan_list.push(row_nchan);
            reffreq_list.push(row_reffreq);
            chanwidth_list.push(row_cw);
            baseband_list.push(row_bb);
        }

        let spw_display: Vec<i32> = unique_spws.into_iter().collect();
        log_lines.push(format!(
            "  {start_hms} - {end_hms}  {scan_num:>3}   {field_id:>3}  {source:<15} {spw_display:?}  {intent}"
        ));

        scans.insert(
            scan_num,
            SdmScanEntry {
                start,
                end,
                timerange,
                source,
                intent,
                nsubs,
                field: field_id,
                spws: spws_list,
                nchan: nchan_list,
                reffreq: reffreq_list,
                chanwidth: chanwidth_list,
                baseband: baseband_list,
            },
        );
    }
    Ok(scans)
}

fn append_summary_tables(
    spectral_windows: &[SdmSpectralWindowInfo],
    fields: &[SdmFieldInfo],
    antennas: &[SdmAntennaInfo],
    log_lines: &mut Vec<String>,
) {
    log_lines.push(" ".to_string());
    log_lines.push("Spectral window information:".to_string());
    log_lines.push("  SpwID  #Chans  Ch0(MHz)  ChWidth(kHz) TotBW(MHz)  Baseband".to_string());
    for spw in spectral_windows {
        log_lines.push(format!(
            "  {:<6} {:<7} {:<9.1} {:<12.1} {:<11.1} {:<8}",
            spw.spw_id,
            spw.num_chan,
            spw.chan0_hz / 1.0e6,
            spw.chan_width_hz / 1.0e3,
            spw.tot_bandwidth_hz / 1.0e6,
            spw.baseband,
        ));
    }

    log_lines.push(" ".to_string());
    log_lines.push("Field information:".to_string());
    log_lines
        .push("  FldID  Code   Name             RA            Dec             SrcID".to_string());
    for fld in fields {
        log_lines.push(format!(
            "  {:<6} {:<6} {:<16} {:<13} {:<14} {:<5}",
            fld.field_id, fld.code, fld.name, fld.ra, fld.dec, fld.source_id
        ));
    }

    log_lines.push(" ".to_string());
    log_lines.push(format!("Antennas ({}):", antennas.len()));
    log_lines.push("  ID    Name   Station   Diam.(m)  Lat.          Long.".to_string());
    for ant in antennas {
        log_lines.push(format!(
            "  {:<5} {:<6} {:<9} {:<9.1} {:<13} {:<13}",
            ant.antenna_id, ant.name, ant.station, ant.dish_diameter_m, ant.latitude, ant.longitude
        ));
    }
}

fn format_mjd_ymd(ns: i64, prec: u32) -> String {
    let mjd_days = ns as f64 * 1.0e-9 / 86_400.0;
    format_time(mjd_days, YMD, prec)
}

fn parse_dir_values(raw: &str) -> [f64; 2] {
    let vals: Vec<f64> = parse_asdm_1d_tokens(raw)
        .into_iter()
        .filter_map(|s| s.parse::<f64>().ok().filter(|v| v.is_finite()))
        .collect();
    [
        vals.first().copied().unwrap_or(0.0),
        vals.get(1).copied().unwrap_or(0.0),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listsdm_handles_extreme_exec_block_times_empty_ref_dir_and_grouping() {
        let tmp = tempfile::tempdir().unwrap();
        let d = tmp.path();
        std::fs::write(
            d.join("ExecBlock.xml"),
            format!(
                "<ExecBlockTable><row><startTime>{}</startTime><endTime>{}</endTime><telescopeName>ALMA</telescopeName><configName>C</configName><observerName>obs</observerName><numAntenna>1</numAntenna></row></ExecBlockTable>",
                i64::MIN,
                i64::MAX
            ),
        )
        .unwrap();
        std::fs::write(
            d.join("Scan.xml"),
            "<ScanTable><row><scanNumber>1</scanNumber><numSubscan>1</numSubscan><scanIntent>1 1 OBSERVE_TARGET</scanIntent><startTime>4890409708882000000</startTime><endTime>4890409791571000000</endTime><sourceName>SRC1</sourceName></row></ScanTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("Main.xml"),
            "<MainTable><row><scanNumber>1</scanNumber><fieldId>Field_0</fieldId><configDescriptionId>ConfigDescription_0</configDescriptionId></row></MainTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("ConfigDescription.xml"),
            "<ConfigDescriptionTable><row><configDescriptionId>ConfigDescription_0</configDescriptionId><dataDescriptionId>1 1 DataDescription_0</dataDescriptionId></row></ConfigDescriptionTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("DataDescription.xml"),
            "<DataDescriptionTable><row><dataDescriptionId>DataDescription_0</dataDescriptionId><spectralWindowId>SpectralWindow_0</spectralWindowId></row></DataDescriptionTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("SpectralWindow.xml"),
            "<SpectralWindowTable><row><spectralWindowId>SpectralWindow_0</spectralWindowId><numChan>64</numChan><refFreq>1e9</refFreq><totBandwidth>64e6</totBandwidth><chanWidth>1e6</chanWidth><basebandName>BB_1</basebandName></row></SpectralWindowTable>",
        )
        .unwrap();
        std::fs::write(
            d.join("Field.xml"),
            "<FieldTable><row><fieldId>Field_0</fieldId><fieldName>SRC1</fieldName><referenceDir/><phaseDir>2 1 2 1.0 -0.5</phaseDir></row></FieldTable>",
        )
        .unwrap();
        std::fs::write(d.join("Antenna.xml"), "<AntennaTable/>").unwrap();
        std::fs::write(d.join("Station.xml"), "<StationTable/>").unwrap();

        let listing = list_sdm(d).unwrap();
        assert_eq!(listing.scans[&1].field, 0);
        assert_eq!(listing.scans[&1].spws, vec![vec![0]]);
        assert_eq!(listing.fields.len(), 1);
        assert_ne!(listing.fields[0].ra, "00:00:00");
        assert!(listing.fields[0].dec.starts_with('-'));
        assert!(
            listing
                .log_lines
                .iter()
                .any(|l| l.contains("Total integration time ="))
        );
    }

    #[test]
    fn listsdm_matches_tosr0001_metadata_and_refuses_missing_scan() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(list_sdm(tmp.path()).is_err());

        let sdm = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../target/casatestdata/sdm/TOSR0001_sb1308595_1.55294.83601028935");
        if !sdm.join("Scan.xml").is_file() {
            return;
        }
        let listing = list_sdm(&sdm).unwrap();
        assert!(listing.scans.contains_key(&1));
        assert!(listing.scans.contains_key(&2));
        let s1 = &listing.scans[&1];
        assert_eq!(s1.field, 0);
        assert_eq!(s1.source, "J1800+7828");
        assert_eq!(s1.intent, "CALIBRATE_BANDPASS CALIBRATE_PHASE");
        assert_eq!(s1.spws, vec![vec![0, 2]]);
        assert_eq!(s1.nchan, vec![vec![64, 64]]);
        let log = listing.log_lines.join("\n");
        assert!(log.contains("Scan listing:"));
        assert!(log.contains("Baseband"));
        assert!(log.contains("Observed from"));
    }
}
