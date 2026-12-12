// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only ASDM XML summaries (`asdmsummary` and `listsdm`) supporting v1/v2/v3 schemas.

mod asdmsummary;
mod listsdm;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufReader;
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
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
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
                return Ok(Vec::new());
            }
            Event::Start(e) if row.is_none() && e.local_name().as_ref() == row_tag && !closed => {
                row = Some(XmlRow::default());
            }
            Event::Empty(e) if row.is_none() && e.local_name().as_ref() == row_tag && !closed => {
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
            Event::Start(e) if !closed => {
                let tag_name = e.name().into_inner().to_owned();
                reader
                    .read_to_end_into(quick_xml::name::QName(&tag_name), &mut Vec::new())
                    .map_err(|error| MsError::InvalidInput(format!("{name}.xml: {error}")))?;
            }
            Event::End(e) if e.local_name().as_ref() == row_tag => {
                rows.push(row.take().ok_or_else(|| {
                    MsError::InvalidInput(format!("{name}.xml unexpected </{row_tag}>"))
                })?);
            }
            Event::End(e) if e.local_name().as_ref() == root_tag => {
                closed = true;
            }
            Event::Eof if closed => return Ok(rows),
            Event::Eof => {
                return Err(MsError::InvalidInput(format!("truncated {name}.xml")));
            }
            _ => {}
        }
    }
}

pub(super) fn read_optional_xml_table(root: &Path, name: &str) -> MsResult<Vec<XmlRow>> {
    if !root.join(format!("{name}.xml")).is_file() {
        return Ok(Vec::new());
    }
    read_xml_table(root, name)
}

/// Parse an ASDM space-delimited 1-D array (`"<ndim> <len> v0 v1 ..."`), returning the items.
pub(super) fn parse_asdm_1d_tokens(raw: &str) -> Vec<String> {
    let tokens = split_asdm_tokens(raw);
    if tokens.len() < 2 {
        return Vec::new();
    }
    let Ok(rank) = tokens[0].parse::<usize>() else {
        return tokens;
    };
    let offset = 1 + rank;
    if offset > tokens.len() {
        return Vec::new();
    }
    let count = tokens.get(1).and_then(|s| s.parse::<usize>().ok());
    let rest = &tokens[offset..];
    if let Some(n) = count
        && n <= rest.len()
    {
        rest[..n].to_vec()
    } else {
        rest.to_vec()
    }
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
