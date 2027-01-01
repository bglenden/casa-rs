// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only ASDM XML summaries (`asdmsummary` and `listsdm`) supporting v1/v2/v3 schemas.

mod asdmsummary;
mod listsdm;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::Path;

use quick_xml::Reader;
use quick_xml::events::Event;

use crate::{MsError, MsResult};

pub use asdmsummary::asdm_summary;
pub use listsdm::{
    SdmAntennaInfo, SdmFieldInfo, SdmListing, SdmScanEntry, SdmSpectralWindowInfo, list_sdm,
};

#[derive(Debug, Default)]
pub(super) struct XmlRow {
    fields: BTreeMap<String, String>,
}

impl XmlRow {
    pub(super) fn opt(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(String::as_str)
    }

    pub(super) fn get(&self, key: &str, table: &str) -> MsResult<&str> {
        self.opt(key)
            .ok_or_else(|| MsError::InvalidInput(format!("{table}.{key} missing")))
    }

    pub(super) fn parse_i32(&self, key: &str, table: &str) -> MsResult<i32> {
        self.get(key, table)?
            .trim()
            .parse::<i32>()
            .map_err(|_| MsError::InvalidInput(format!("invalid integer in {table}.{key}")))
    }

    pub(super) fn parse_i64(&self, key: &str, table: &str) -> MsResult<i64> {
        self.get(key, table)?
            .trim()
            .parse::<i64>()
            .map_err(|_| MsError::InvalidInput(format!("invalid integer in {table}.{key}")))
    }

    pub(super) fn parse_f64(&self, key: &str, table: &str) -> MsResult<f64> {
        self.get(key, table)?
            .trim()
            .parse::<f64>()
            .map_err(|_| MsError::InvalidInput(format!("invalid float in {table}.{key}")))
    }
}

pub(super) fn read_xml_table(root: &Path, name: &str) -> MsResult<Vec<XmlRow>> {
    let xml_path = root.join(format!("{name}.xml"));
    let file = File::open(&xml_path).map_err(|error| {
        MsError::InvalidInput(format!("cannot open {}: {error}", xml_path.display()))
    })?;
    read_xml_table_from_file(file, name)
}

pub(super) fn read_optional_xml_table(root: &Path, name: &str) -> MsResult<Vec<XmlRow>> {
    let xml_path = root.join(format!("{name}.xml"));
    let file = match File::open(&xml_path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(MsError::InvalidInput(format!(
                "cannot open {}: {error}",
                xml_path.display()
            )));
        }
    };
    read_xml_table_from_file(file, name)
}

fn read_xml_table_from_file(file: File, name: &str) -> MsResult<Vec<XmlRow>> {
    let meta = file
        .metadata()
        .map_err(|error| MsError::InvalidInput(format!("cannot stat {name}.xml: {error}")))?;
    if !meta.is_file() {
        return Err(MsError::InvalidInput(format!(
            "{name}.xml is not a regular file"
        )));
    }
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
    let mut skip_buf = Vec::new();
    let row_tag = if name == "ASDM" { "Table" } else { "row" };
    let root_tag = if name == "ASDM" {
        "ASDM".to_string()
    } else {
        format!("{name}Table")
    };
    let mut rows = Vec::new();
    let mut opened = false;
    let mut closed = false;
    let mut row: Option<XmlRow> = None;

    loop {
        buffer.clear();
        match reader
            .read_event_into(&mut buffer)
            .map_err(|error| MsError::InvalidInput(format!("{name}.xml XML error: {error}")))?
        {
            Event::Start(e) if !opened => {
                if e.local_name().as_ref() != root_tag {
                    return Err(MsError::InvalidInput(format!(
                        "{name}.xml expected root element {root_tag}"
                    )));
                }
                opened = true;
            }
            Event::Empty(e) if !opened => {
                if e.local_name().as_ref() != root_tag {
                    return Err(MsError::InvalidInput(format!(
                        "{name}.xml expected root element {root_tag}"
                    )));
                }
                opened = true;
                closed = true;
            }
            Event::Start(e)
                if opened && !closed && row.is_none() && e.local_name().as_ref() == row_tag =>
            {
                row = Some(XmlRow::default());
            }
            Event::Empty(e)
                if opened && !closed && row.is_none() && e.local_name().as_ref() == row_tag =>
            {
                rows.push(XmlRow::default());
            }
            Event::Start(e) if row.is_some() => {
                let key = e.local_name().into_inner().to_owned();
                let text = crate::asdm_table::read_field(&mut reader, &mut buffer)
                    .map_err(|error| MsError::InvalidInput(format!("{name}.xml: {error}")))?;
                row.as_mut()
                    .expect("row is open")
                    .fields
                    .insert(key, text.trim().to_string());
            }
            Event::Empty(e) if row.is_some() => {
                let key = e.local_name().into_inner().to_owned();
                row.as_mut()
                    .expect("row is open")
                    .fields
                    .insert(key, String::new());
            }
            Event::Start(e) if opened && !closed => {
                let tag_name = e.name().into_inner().to_owned();
                skip_buf.clear();
                reader
                    .read_to_end_into(quick_xml::name::QName(&tag_name), &mut skip_buf)
                    .map_err(|error| MsError::InvalidInput(format!("{name}.xml: {error}")))?;
            }
            Event::Empty(_) if opened && !closed => {}
            Event::End(e) if !closed && e.local_name().as_ref() == row_tag => {
                rows.push(row.take().ok_or_else(|| {
                    MsError::InvalidInput(format!("{name}.xml unexpected </{row_tag}>"))
                })?);
            }
            Event::End(e) if !closed && row.is_none() && e.local_name().as_ref() == root_tag => {
                closed = true;
            }
            Event::Eof if closed => return Ok(rows),
            Event::Eof => {
                return Err(MsError::InvalidInput(format!("truncated {name}.xml")));
            }
            Event::DocType(_) => {
                return Err(MsError::InvalidInput(format!(
                    "{name}.xml DTD is not supported"
                )));
            }
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) => {}
            Event::Text(text) if text.as_ref().trim_ascii().is_empty() => {}
            Event::Start(_)
            | Event::End(_)
            | Event::Empty(_)
            | Event::Text(_)
            | Event::CData(_)
            | Event::GeneralRef(_) => {
                return Err(MsError::InvalidInput(format!(
                    "unexpected XML content in {name}.xml"
                )));
            }
        }
    }
}

/// Index XML rows by trimmed string key column.
pub(super) fn index_rows<'a>(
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

/// Parse an ASDM space-delimited array (`"<ndim> <dim0> ... v0 v1 ..."`), returning the items.
pub(super) fn parse_asdm_1d_tokens(raw: &str) -> Vec<String> {
    let tokens = split_asdm_tokens(raw);
    let Some(first) = tokens.first() else {
        return Vec::new();
    };
    let Ok(rank) = first.parse::<usize>() else {
        return tokens;
    };
    let Some(offset) = rank.checked_add(1) else {
        return Vec::new();
    };
    if offset > tokens.len() {
        return Vec::new();
    }
    let count = (rank > 0)
        .then(|| {
            tokens[1..offset]
                .iter()
                .try_fold(1usize, |acc, s| acc.checked_mul(s.parse::<usize>().ok()?))
        })
        .flatten();
    let rest = &tokens[offset..];
    if let Some(n) = count
        && n <= rest.len()
    {
        rest[..n].to_vec()
    } else {
        rest.to_vec()
    }
}

/// Parse up to 3 finite Cartesian coordinates from an ASDM numeric array.
pub(super) fn parse_xyz(raw: &str) -> [f64; 3] {
    let vals: Vec<f64> = parse_asdm_1d_tokens(raw)
        .into_iter()
        .filter_map(|s| s.parse::<f64>().ok().filter(|v| v.is_finite()))
        .collect();
    [
        vals.first().copied().unwrap_or(0.0),
        vals.get(1).copied().unwrap_or(0.0),
        vals.get(2).copied().unwrap_or(0.0),
    ]
}

/// Extract channel-0 frequency in Hz from a `SpectralWindow` row, falling back
/// to `fallback_ref_freq` (or `refFreq` when `None`).
pub(super) fn first_channel_hz(spw: &XmlRow, fallback_ref_freq: Option<f64>) -> f64 {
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
    fallback_ref_freq.unwrap_or_else(|| {
        spw.opt("refFreq")
            .and_then(|s| s.trim().parse::<f64>().ok())
            .unwrap_or(0.0)
    })
}

/// Extract channel width in Hz from a `SpectralWindow` row.
pub(super) fn channel_width_hz(spw: &XmlRow) -> f64 {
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

/// Tokenize an ASDM field preserving quoted items (stripping surrounding `"`).
pub(super) fn split_asdm_tokens(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = raw.trim().chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        if ch == '"' {
            chars.next();
            let mut item = String::new();
            for c in chars.by_ref() {
                if c == '"' {
                    break;
                }
                item.push(c);
            }
            out.push(item);
        } else {
            let mut item = String::new();
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() {
                    break;
                }
                item.push(c);
                chars.next();
            }
            out.push(item);
        }
    }
    out
}

/// Extract numeric suffix from ASDM tag like `"SpectralWindow_12"` -> `Some(12)`.
pub(super) fn parse_tag_index(tag: &str) -> Option<i32> {
    tag.trim().rsplit_once('_')?.1.parse::<i32>().ok()
}

/// Convert ASDM integer nanoseconds since MJD 0 (1858-11-17T00:00:00) to ISO-8601 UTC `YYYY-MM-DDTHH:MM:SS.nnnnnnnnn`.
pub(super) fn format_asdm_ns_iso(ns: i64) -> String {
    const NS_PER_DAY: i128 = 86_400_000_000_000;
    const NS_PER_SEC: i128 = 1_000_000_000;
    let total = i128::from(ns);
    let mjd_days = total.div_euclid(NS_PER_DAY) as i64;
    let day_ns = total.rem_euclid(NS_PER_DAY);
    let sec_of_day = (day_ns / NS_PER_SEC) as u32;
    let frac_ns = (day_ns % NS_PER_SEC) as u32;
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;
    let (year, month, day) = mjd_to_ymd(mjd_days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{frac_ns:09}")
}

/// Civil calendar date from integer MJD (Howard Hinnant's civil-from-days shifted from MJD 0 = 1858-11-17).
fn mjd_to_ymd(mjd: i64) -> (i64, u32, u32) {
    // Unix epoch 1970-01-01 is MJD 40587, and civil_from_days(0) = 1970-01-01.
    let z = mjd - 40_587 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_asdm_1d_tokens_handles_overflow_rank_multidim_and_single_tokens() {
        assert_eq!(
            parse_asdm_1d_tokens(&format!("{} 1", usize::MAX)),
            Vec::<String>::new()
        );
        assert_eq!(
            parse_asdm_1d_tokens("2 1 2 0.5 -0.3"),
            vec!["0.5".to_string(), "-0.3".to_string()]
        );
        assert_eq!(
            parse_asdm_1d_tokens("1 2 \"a b\" c"),
            vec!["a b".to_string(), "c".to_string()]
        );
        assert_eq!(
            parse_asdm_1d_tokens("OBSERVE_TARGET"),
            vec!["OBSERVE_TARGET".to_string()]
        );
        assert_eq!(parse_asdm_1d_tokens("1 0"), Vec::<String>::new());
        assert_eq!(
            parse_asdm_1d_tokens("0 a b"),
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(parse_xyz("1 3 NaN inf 42.0"), [42.0, 0.0, 0.0]);
    }

    #[test]
    fn read_xml_table_rejects_dtd_trailing_content_and_directories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Scan.xml"),
            "<!DOCTYPE ScanTable><ScanTable/>",
        )
        .unwrap();
        assert!(read_xml_table(dir.path(), "Scan").is_err());

        std::fs::write(dir.path().join("Scan.xml"), "<ScanTable/><extra/>").unwrap();
        assert!(read_xml_table(dir.path(), "Scan").is_err());

        std::fs::write(dir.path().join("Scan.xml"), "<ScanTable></ScanTable>junk").unwrap();
        assert!(read_xml_table(dir.path(), "Scan").is_err());

        std::fs::write(dir.path().join("Scan.xml"), "<ScanTable/>").unwrap();
        assert!(read_xml_table(dir.path(), "Scan").unwrap().is_empty());

        assert!(
            read_optional_xml_table(dir.path(), "Subscan")
                .unwrap()
                .is_empty()
        );
        std::fs::create_dir(dir.path().join("Subscan.xml")).unwrap();
        assert!(read_optional_xml_table(dir.path(), "Subscan").is_err());
    }

    #[test]
    fn format_asdm_ns_iso_handles_epoch_and_extreme_i64() {
        assert_eq!(format_asdm_ns_iso(0), "1858-11-17T00:00:00.000000000");
        assert!(!format_asdm_ns_iso(i64::MIN).is_empty());
        assert!(!format_asdm_ns_iso(i64::MAX).is_empty());
    }
}
