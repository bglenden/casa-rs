// SPDX-License-Identifier: LGPL-3.0-or-later
//! The ASDM table serialization used by POINTING and SYSPOWER is separate
//! from BDF. Validate its ordered attributes before consuming any binary row.
use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use super::xml::{Interval, lookup, tag_id};
use super::{ArchiveMetadata, ImportOptions, Joins, Result, invalid, row, unsupported};
use crate::subtable_rows::{b, f, f32_array, f64_array, i, s};

const POINTING: &[&str] = &[
    "antennaId",
    "timeInterval",
    "numSample",
    "encoder",
    "pointingTracking",
    "usePolynomials",
    "timeOrigin",
    "numTerm",
    "pointingDirection",
    "target",
    "offset",
    "pointingModelId",
    "overTheTop",
    "sourceOffset",
    "sourceOffsetReferenceCode",
    "sourceOffsetEquinox",
    "sampledTimeInterval",
    "atmosphericCorrection",
];
const POWER: &[&str] = &[
    "antennaId",
    "spectralWindowId",
    "feedId",
    "timeInterval",
    "numReceptor",
    "switchedPowerDifference",
    "switchedPowerSum",
    "requantizerGain",
];
const HEADER_LIMIT: usize = 64 * 1024;

fn try_vec<T>(len: usize) -> Result<Vec<T>> {
    let mut v = Vec::new();
    v.try_reserve_exact(len)
        .map_err(|_| invalid("binary metadata allocation exceeds available memory"))?;
    Ok(v)
}

fn try_vec_zeroed(len: usize) -> Result<Vec<u8>> {
    let mut v = try_vec::<u8>(len)?;
    v.resize(len, 0);
    Ok(v)
}

struct BinaryTable {
    input: BufReader<File>,
    file_len: u64,
    bytes_read: u64,
    little: bool,
    boundary: String,
    rows: usize,
}
impl BinaryTable {
    fn open(path: &Path, name: &str, expected: &[&str], declared: usize) -> Result<Self> {
        let file = File::open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(invalid(format!("{name}.bin is not a regular file")));
        }
        let file_len = meta.len();
        let mut input = BufReader::with_capacity(256 * 1024, file);
        let (boundary, xml, bytes_read) = read_mime_parts(&mut input)?;
        let little = layout(&xml, name, expected)?;
        let mut this = Self {
            input,
            file_len,
            bytes_read,
            little,
            boundary,
            rows: declared,
        };
        for expected_type in [format!("{name}Table"), "ASDM".into()] {
            let _uid = this.text()?;
            let _encrypted = this.text()?;
            if this.text()? != expected_type {
                return Err(invalid("binary table entity type mismatch"));
            }
            let _schema = this.text()?;
            let _document = this.text()?;
        }
        let count = this.i32()?;
        if count != -1 && usize::try_from(count).ok() != Some(declared) {
            return Err(invalid(format!(
                "{name} manifest/binary row count mismatch"
            )));
        }
        Ok(this)
    }
    fn remaining_file_bytes(&self) -> u64 {
        self.file_len.saturating_sub(self.bytes_read)
    }
    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut b = [0; N];
        self.input.read_exact(&mut b)?;
        self.bytes_read = self.bytes_read.saturating_add(N as u64);
        Ok(b)
    }
    fn i32(&mut self) -> Result<i32> {
        let b = self.bytes()?;
        Ok(if self.little {
            i32::from_le_bytes(b)
        } else {
            i32::from_be_bytes(b)
        })
    }
    fn i64(&mut self) -> Result<i64> {
        let b = self.bytes()?;
        Ok(if self.little {
            i64::from_le_bytes(b)
        } else {
            i64::from_be_bytes(b)
        })
    }
    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.i64()? as u64))
    }
    fn bool(&mut self) -> Result<bool> {
        match self.bytes()? {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(invalid("invalid binary boolean")),
        }
    }
    fn count(&mut self) -> Result<usize> {
        self.i32()?
            .try_into()
            .map_err(|_| invalid("negative binary extent"))
    }
    fn check_file_bytes(&self, n: usize, elem: usize) -> Result<usize> {
        let bytes = n
            .checked_mul(elem)
            .ok_or_else(|| invalid("binary metadata extent overflow"))?;
        let wire = u64::try_from(bytes).map_err(|_| invalid("binary metadata extent overflow"))?;
        if wire > self.remaining_file_bytes() {
            return Err(invalid("binary metadata exceeds remaining file bytes"));
        }
        Ok(bytes)
    }
    fn text(&mut self) -> Result<String> {
        let n = self.count()?;
        if n > HEADER_LIMIT || (n as u64) > self.remaining_file_bytes() {
            return Err(invalid("binary string exceeds header or file limit"));
        }
        let mut b = try_vec_zeroed(n)?;
        self.input.read_exact(&mut b)?;
        self.bytes_read = self.bytes_read.saturating_add(n as u64);
        String::from_utf8(b).map_err(|_| invalid("invalid binary string"))
    }
    fn interval(&mut self) -> Result<Interval> {
        let mid = self.i64()?;
        let duration = self.i64()?;
        if duration <= 0 {
            return Err(invalid("invalid binary time interval"));
        }
        Ok(Interval { mid, duration })
    }
    fn skip(&mut self, n: usize) -> Result<()> {
        let n_u64 = u64::try_from(n).map_err(|_| invalid("binary table offset overflow"))?;
        if n_u64 > self.remaining_file_bytes() {
            return Err(invalid("binary metadata exceeds remaining file bytes"));
        }
        self.input.seek_relative(
            i64::try_from(n).map_err(|_| invalid("binary table offset overflow"))?,
        )?;
        self.bytes_read = self.bytes_read.saturating_add(n_u64);
        Ok(())
    }
    fn angles(&mut self, n: usize, keep: bool) -> Result<Vec<[f64; 2]>> {
        if self.count()? != n || self.count()? != 2 {
            return Err(invalid("inconsistent binary pointing direction shape"));
        }
        let bytes = self.check_file_bytes(n, 16)?;
        if !keep {
            self.skip(bytes)?;
            return Ok(vec![]);
        }
        let mut out = try_vec(n)?;
        for _ in 0..n {
            out.push([self.f64()?, self.f64()?]);
        }
        Ok(out)
    }
    fn finish(mut self) -> Result<()> {
        let mut rest = Vec::new();
        self.input
            .by_ref()
            .take((HEADER_LIMIT + 1) as u64)
            .read_to_end(&mut rest)?;
        let ending = format!("{}--", self.boundary);
        if rest.len() > HEADER_LIMIT || rest.trim_ascii() != ending.as_bytes() {
            return Err(invalid(
                "binary table row count or closing boundary mismatch",
            ));
        }
        Ok(())
    }
}

fn read_mime_line(
    input: &mut BufReader<File>,
    remain: &mut usize,
    bytes_read: &mut u64,
) -> Result<String> {
    if *remain == 0 {
        return Err(invalid("missing binary-table MIME payload"));
    }
    let mut raw = Vec::new();
    let n = input
        .by_ref()
        .take(*remain as u64)
        .read_until(b'\n', &mut raw)?;
    if n == 0 || raw.last() != Some(&b'\n') {
        return Err(invalid("truncated or oversized binary-table MIME header"));
    }
    *remain -= n;
    *bytes_read = bytes_read.saturating_add(n as u64);
    raw.pop();
    if raw.last() == Some(&b'\r') {
        raw.pop();
    }
    String::from_utf8(raw).map_err(|_| invalid("invalid ASDM MIME header"))
}

fn read_mime_headers(
    input: &mut BufReader<File>,
    remain: &mut usize,
    bytes_read: &mut u64,
) -> Result<(BTreeMap<String, String>, Option<String>)> {
    let mut headers = BTreeMap::new();
    loop {
        let line = read_mime_line(input, remain, bytes_read)?;
        if line.is_empty() {
            return Ok((headers, None));
        }
        if line.starts_with("--") {
            return Ok((headers, Some(line)));
        }
        let (key, value) = line
            .split_once(':')
            .ok_or_else(|| invalid("malformed binary table MIME header"))?;
        headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
}

fn read_part1_headers(
    input: &mut BufReader<File>,
    remain: &mut usize,
    bytes_read: &mut u64,
) -> Result<(BTreeMap<String, String>, Option<String>)> {
    let mut headers = BTreeMap::new();
    loop {
        let line = read_mime_line(input, remain, bytes_read)?;
        if line.is_empty() {
            return Ok((headers, None));
        }
        if line.trim_start().starts_with('<') {
            return Ok((headers, Some(line)));
        }
        if line.starts_with("--") {
            return Err(invalid("missing binary table XML descriptor"));
        }
        let (key, value) = line
            .split_once(':')
            .ok_or_else(|| invalid("malformed binary table MIME header"))?;
        headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
}

fn extract_declared_boundary(headers: &BTreeMap<String, String>) -> Result<Option<String>> {
    let Some(ct) = headers.get("content-type") else {
        return Ok(None);
    };
    let Some(raw) = ct
        .split(';')
        .skip(1)
        .filter_map(|part| part.split_once('='))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("boundary"))
        .map(|(_, v)| v.trim())
    else {
        return Ok(None);
    };
    let unquoted = if let Some(rest) = raw.strip_prefix('"') {
        rest.strip_suffix('"')
            .ok_or_else(|| invalid("malformed MIME boundary"))?
    } else if let Some(rest) = raw.strip_prefix('\'') {
        rest.strip_suffix('\'')
            .ok_or_else(|| invalid("malformed MIME boundary"))?
    } else {
        raw
    };
    if unquoted.is_empty() || unquoted.bytes().any(|b| b.is_ascii_control()) {
        return Err(invalid("invalid MIME boundary"));
    }
    Ok(Some(format!("--{unquoted}")))
}

fn check_transfer_encoding(headers: &BTreeMap<String, String>) -> Result<()> {
    if let Some(enc) = headers.get("content-transfer-encoding")
        && !matches!(enc.to_ascii_lowercase().as_str(), "8bit" | "binary")
    {
        return Err(unsupported("binary table MIME transfer encoding"));
    }
    Ok(())
}

fn read_mime_parts(input: &mut BufReader<File>) -> Result<(String, String, u64)> {
    let mut remain = HEADER_LIMIT;
    let mut bytes_read = 0u64;
    let (outer_headers, pending) = read_mime_headers(input, &mut remain, &mut bytes_read)?;
    let declared = extract_declared_boundary(&outer_headers)?;
    let boundary = match pending {
        Some(line) => line.trim().to_owned(),
        None => read_mime_line(input, &mut remain, &mut bytes_read)?
            .trim()
            .to_owned(),
    };
    if !boundary.starts_with("--")
        || boundary.len() <= 2
        || boundary.bytes().any(|b| b.is_ascii_control())
    {
        return Err(invalid("missing MIME boundary"));
    }
    if let Some(expected) = declared
        && boundary != expected
    {
        return Err(invalid("MIME boundary mismatch"));
    }
    let (xml_headers, first_xml) = read_part1_headers(input, &mut remain, &mut bytes_read)?;
    check_transfer_encoding(&xml_headers)?;
    let mut xml = String::new();
    if let Some(first) = first_xml {
        xml.push_str(&first);
        xml.push('\n');
    }
    loop {
        let line = read_mime_line(input, &mut remain, &mut bytes_read)?;
        if line.trim() == boundary {
            break;
        }
        xml.push_str(&line);
        xml.push('\n');
    }
    let (bin_headers, bin_pending) = read_mime_headers(input, &mut remain, &mut bytes_read)?;
    if bin_pending.is_some() {
        return Err(invalid("malformed binary table part"));
    }
    if !bin_headers
        .get("content-id")
        .is_some_and(|id| id.eq_ignore_ascii_case("<content.bin>"))
    {
        return Err(invalid("missing binary-table MIME payload"));
    }
    check_transfer_encoding(&bin_headers)?;
    Ok((boundary, xml, bytes_read))
}

fn parse_bulk_store_ref(e: &BytesStart<'_>, order: &mut Option<String>) -> Result<()> {
    for a in e.attributes() {
        let a = a.map_err(|e| invalid(e.to_string()))?;
        if a.key.local_name().as_ref() == "byteOrder" {
            *order = Some(a.normalized_value(XmlVersion::Implicit1_0)?.into_owned());
        }
    }
    Ok(())
}

fn layout(header: &str, name: &str, expected: &[&str]) -> Result<bool> {
    let mut r = Reader::from_str(header);
    let mut depth = 0usize;
    let mut in_attrs = false;
    let mut fields = Vec::new();
    let mut seen_attrs = BTreeSet::new();
    let mut order = None;
    let root = format!("{name}Table");
    let mut valid = false;
    loop {
        match r.read_event()? {
            Event::Start(e) => {
                let local = e.local_name().into_inner().to_owned();
                if depth == 0 && local == root {
                    valid = true;
                } else if in_attrs && depth == 2 {
                    if !seen_attrs.insert(local.clone()) {
                        return Err(invalid(format!(
                            "duplicate binary table attribute {name}.{local}"
                        )));
                    }
                    fields.push(local);
                } else if depth == 1 && local == "Attributes" {
                    in_attrs = true;
                } else if local == "startTimeDurationInBin" {
                    return Err(unsupported(format!("{name} startTimeDurationInBin")));
                } else if local == "BulkStoreRef" {
                    parse_bulk_store_ref(&e, &mut order)?;
                }
                depth += 1;
            }
            Event::Empty(e) => {
                let local = e.local_name().into_inner().to_owned();
                if in_attrs && depth == 2 {
                    if !seen_attrs.insert(local.clone()) {
                        return Err(invalid(format!(
                            "duplicate binary table attribute {name}.{local}"
                        )));
                    }
                    fields.push(local);
                } else if local == "startTimeDurationInBin" {
                    return Err(unsupported(format!("{name} startTimeDurationInBin")));
                } else if local == "BulkStoreRef" {
                    parse_bulk_store_ref(&e, &mut order)?;
                }
            }
            Event::End(e) => {
                depth = depth.saturating_sub(1);
                if depth == 1 && e.local_name().as_ref() == "Attributes" {
                    in_attrs = false;
                }
            }
            Event::DocType(_) => return Err(unsupported("XML DTD")),
            Event::Eof => break,
            _ => {}
        }
    }
    if !valid || fields != expected {
        return Err(unsupported(format!("{name} binary attribute layout")));
    }
    match order.as_deref() {
        Some("Big_Endian") => Ok(false),
        Some("Little_Endian") => Ok(true),
        _ => Err(unsupported("binary table byte order")),
    }
}

fn point_direction([az, el]: [f64; 2], [da, de]: [f64; 2]) -> [f64; 2] {
    // Resolve the offset unit vector in the target's local tangent frame.
    let (sa, ca) = az.sin_cos();
    let (se, ce) = el.sin_cos();
    let (sd, cd) = da.sin_cos();
    let (su, cu) = de.sin_cos();
    let radial = cd * cu * ce - su * se;
    let tangential = sd * cu;
    let x = radial * ca - tangential * sa;
    let y = radial * sa + tangential * ca;
    let z = cd * cu * se + su * ce;
    [y.atan2(x), z.atan2(x.hypot(y))]
}

fn pointing(
    input: &mut BinaryTable,
    ranges: &[(i64, i64)],
    last: &mut BTreeMap<usize, f64>,
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    let raw = tag_id(&input.text()?, "Antenna")?;
    let antenna = *lookup(&j.antennas, "Antenna", raw)?;
    let time = input.interval()?;
    let selected = time.selected(ranges);
    let n = input.count()?;
    if n == 0 {
        return Err(invalid("empty pointing sample array"));
    }
    // Every pointing row unconditionally encodes four [n, 2] angle arrays.
    input.check_file_bytes(n, 4 * 16)?;
    let previous_limit = out.limit;
    if selected {
        // Encoder, target and offset are two-angle vectors; optional sampled intervals retain one Interval each.
        let scratch = n
            .checked_mul(3 * size_of::<[f64; 2]>() + size_of::<Interval>())
            .ok_or_else(|| invalid("binary metadata extent overflow"))?;
        out.admit(scratch)?;
        out.limit -= scratch;
    }
    let result = pointing_body(input, antenna, time, selected, n, last, out);
    out.limit = previous_limit;
    result
}

fn pointing_body(
    input: &mut BinaryTable,
    antenna: usize,
    time: Interval,
    selected: bool,
    n: usize,
    last: &mut BTreeMap<usize, f64>,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    let encoder = input.angles(n, selected)?;
    let tracking = input.bool()?;
    let polynomial = input.bool()?;
    let _origin = input.i64()?;
    let terms = input.i32()?;
    if polynomial || terms != 1 {
        return Err(unsupported("polynomial POINTING directions"));
    }
    input.angles(n, false)?;
    let target = input.angles(n, selected)?;
    let offset = input.angles(n, selected)?;
    let _model = input.i32()?;
    let top = if input.bool()? { input.bool()? } else { false };
    if input.bool()? {
        input.angles(n, false)?;
    }
    if input.bool()? {
        input.text()?;
    }
    if input.bool()? {
        input.i64()?;
    }
    let mut samples = Vec::new();
    if input.bool()? {
        if input.count()? != n {
            return Err(invalid("sampledTimeInterval count mismatch"));
        }
        let bytes = input.check_file_bytes(n, 16)?;
        if selected {
            samples = try_vec(n)?;
            for _ in 0..n {
                samples.push(input.interval()?);
            }
        } else {
            input.skip(bytes)?;
        }
    }
    if input.bool()? {
        input.angles(n, false)?;
    }
    if !selected {
        return Ok(());
    }
    let dt = time.seconds() / n as f64;
    let first = time.bounds().0 as f64 / 1e9 + dt / 2.0;
    let compare = |k: usize| {
        samples
            .get(k)
            .map_or(first + k as f64 * dt, |t| t.bounds().0 as f64 / 1e9)
    };
    let skip = last
        .insert(antenna, compare(n - 1))
        .is_some_and(|previous| {
            (compare(0) - previous).abs() <= 1e-13 * compare(0).abs().max(previous.abs())
        });
    for k in usize::from(skip)..n {
        let (mid, interval) = samples
            .get(k)
            .map_or((first + k as f64 * dt, dt), |t| (t.time(), t.seconds()));
        let direction = point_direction(target[k], offset[k]);
        out.push(
            "POINTING",
            row([
                ("ANTENNA_ID", i(antenna as i32)),
                ("TIME", f(mid)),
                ("INTERVAL", f(interval)),
                ("TIME_ORIGIN", f(0.0)),
                ("NUM_POLY", i(0)),
                ("TRACKING", b(tracking)),
                ("NAME", s("")),
                ("DIRECTION", f64_array(&direction, vec![2, 1])),
                ("TARGET", f64_array(&target[k], vec![2, 1])),
                ("POINTING_OFFSET", f64_array(&offset[k], vec![2, 1])),
                ("ENCODER", f64_array(&encoder[k], vec![2])),
                ("OVER_THE_TOP", b(top)),
                ("ON_SOURCE", b(false)),
            ]),
        )?;
    }
    Ok(())
}

fn power(
    input: &mut BinaryTable,
    ranges: &[(i64, i64)],
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    let ant = tag_id(&input.text()?, "Antenna")?;
    let spw = tag_id(&input.text()?, "SpectralWindow")?;
    let feed = input.i32()?;
    let time = input.interval()?;
    let n = input.count()?;
    let selected = time.selected(ranges);
    let mut cols = vec![
        (
            "ANTENNA_ID",
            i(*lookup(&j.antennas, "Antenna", ant)? as i32),
        ),
        ("FEED_ID", i(feed)),
        (
            "SPECTRAL_WINDOW_ID",
            i(*lookup(&j.windows, "SpectralWindow", spw)? as i32),
        ),
        ("TIME", f(time.time())),
        ("INTERVAL", f(time.seconds())),
    ];
    let mut staged_bytes = 0usize;
    for ms in ["SWITCHED_DIFF", "SWITCHED_SUM", "REQUANTIZER_GAIN"] {
        if input.bool()? {
            if input.count()? != n {
                return Err(invalid("system power receptor array count mismatch"));
            }
            let bytes = input.check_file_bytes(n, size_of::<f32>())?;
            if selected {
                let peak = bytes
                    .checked_mul(2)
                    .and_then(|tmp| staged_bytes.checked_add(tmp))
                    .ok_or_else(|| invalid("binary metadata extent overflow"))?;
                out.admit(peak)?;
                let mut v = try_vec(n)?;
                for _ in 0..n {
                    v.push(f32::from_bits(input.i32()? as u32));
                }
                cols.push((ms, f32_array(&v, vec![n])));
                staged_bytes = staged_bytes.saturating_add(bytes);
            } else {
                input.skip(bytes)?;
            }
        }
    }
    if selected {
        out.push("SYSPOWER", row(cols))?;
    }
    Ok(())
}
pub(super) fn read(
    root: &Path,
    ranges: &[(i64, i64)],
    counts: &BTreeMap<String, usize>,
    j: &Joins,
    out: &mut ArchiveMetadata,
    opts: &ImportOptions,
) -> Result<()> {
    for (name, enabled, fields) in [
        ("Pointing", opts.process_pointing, POINTING),
        ("SysPower", opts.process_syspower, POWER),
    ] {
        let declared = counts.get(name).copied().unwrap_or_default();
        if !enabled || declared == 0 {
            continue;
        }
        let path = root.join(format!("{name}.bin"));
        if !path.is_file() {
            return Err(unsupported(format!("expected binary {name} metadata")));
        }
        let mut input = BinaryTable::open(&path, name, fields, declared)?;
        let mut last = BTreeMap::new();
        for _ in 0..input.rows {
            if name == "Pointing" {
                pointing(&mut input, ranges, &mut last, j, out)?;
            } else {
                power(&mut input, ranges, j, out)?;
            }
        }
        input.finish()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asdm_import::metadata::MetadataError;
    use crate::asdm_import::{ImportOptions, OutputFormat};
    use std::fs;

    fn push_le_str(buf: &mut Vec<u8>, text: &str) {
        buf.extend_from_slice(&(text.len() as i32).to_le_bytes());
        buf.extend_from_slice(text.as_bytes());
    }

    fn build_binary_file(
        name: &str,
        attrs_xml: &str,
        bin_headers: &str,
        nrows: i32,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(
            format!(
                "MIME-Version: 1.0\nContent-Type: Multipart/Related; boundary=\"B\"\n\n\
                 --B\nContent-Type: text/xml\n\n\
                 <{name}Table><Attributes>{attrs_xml}</Attributes>\
                 <BulkStoreRef byteOrder=\"Little_Endian\"></BulkStoreRef></{name}Table>\n\
                 --B\n{bin_headers}"
            )
            .as_bytes(),
        );
        for kind in [format!("{name}Table"), "ASDM".to_owned()] {
            push_le_str(&mut buf, "uid://t");
            push_le_str(&mut buf, "0");
            push_le_str(&mut buf, &kind);
            push_le_str(&mut buf, "3");
            push_le_str(&mut buf, "");
        }
        buf.extend_from_slice(&nrows.to_le_bytes());
        buf.extend_from_slice(payload);
        buf.extend_from_slice(b"\n--B--\n");
        buf
    }

    fn attrs_xml(fields: &[&str], non_self_closing_first: bool) -> String {
        fields
            .iter()
            .enumerate()
            .map(|(idx, f)| {
                if idx == 0 && non_self_closing_first {
                    format!("<{f}></{f}>")
                } else {
                    format!("<{f}/>")
                }
            })
            .collect()
    }

    fn opts_for(root: &Path, pointing: bool, syspower: bool, memory_bytes: usize) -> ImportOptions {
        ImportOptions {
            input: root.to_path_buf(),
            output: root.join("out.ms"),
            format: OutputFormat::Msv2,
            scans: String::new(),
            process_flags: false,
            apply_flags: false,
            process_pointing: pointing,
            process_caldevice: false,
            process_syspower: syspower,
            asis: String::new(),
            bdfflags: false,
            flag_backup: false,
            flag_time_buffer_s: 0.0,
            memory_bytes,
        }
    }

    #[test]
    fn syspower_rejects_oom_bomb_and_enforces_budget_and_reordered_headers() {
        let tmp = tempfile::tempdir().unwrap();
        let joins = Joins {
            antennas: BTreeMap::from([(1, 0)]),
            windows: BTreeMap::from([(2, 0)]),
            ..Default::default()
        };
        let counts = BTreeMap::from([("SysPower".to_owned(), 1)]);
        let headers = "Content-ID: <content.bin>\nContent-Type: binary/octet-stream\nContent-Transfer-Encoding: binary\n\n";

        // OOM bomb: tiny file claiming 100M receptors must fail remaining_file_bytes before allocating.
        let mut bomb = Vec::new();
        push_le_str(&mut bomb, "Antenna_1");
        push_le_str(&mut bomb, "SpectralWindow_2");
        bomb.extend_from_slice(&0_i32.to_le_bytes());
        bomb.extend_from_slice(&150_i64.to_le_bytes());
        bomb.extend_from_slice(&100_i64.to_le_bytes());
        bomb.extend_from_slice(&100_000_000_i32.to_le_bytes());
        bomb.push(1);
        bomb.extend_from_slice(&100_000_000_i32.to_le_bytes());
        fs::write(
            tmp.path().join("SysPower.bin"),
            build_binary_file("SysPower", &attrs_xml(POWER, true), headers, 1, &bomb),
        )
        .unwrap();
        let mut out = ArchiveMetadata {
            limit: 1 << 30,
            ..Default::default()
        };
        let err = read(
            tmp.path(),
            &[(100, 200)],
            &counts,
            &joins,
            &mut out,
            &opts_for(tmp.path(), false, true, 1 << 30),
        )
        .unwrap_err();
        assert!(
            matches!(err, MetadataError::Invalid(ref m) if m.contains("remaining file bytes")),
            "{err}"
        );

        // Valid row with reordered headers, no <?xml decl, and non-self-closing <antennaId>/<BulkStoreRef> succeeds;
        // tight budget returns MetadataError::Budget instead of Invalid.
        let mut valid = Vec::new();
        push_le_str(&mut valid, "Antenna_1");
        push_le_str(&mut valid, "SpectralWindow_2");
        valid.extend_from_slice(&0_i32.to_le_bytes());
        valid.extend_from_slice(&150_i64.to_le_bytes());
        valid.extend_from_slice(&100_i64.to_le_bytes());
        valid.extend_from_slice(&4_i32.to_le_bytes());
        for _ in 0..3 {
            valid.push(1);
            valid.extend_from_slice(&4_i32.to_le_bytes());
            for v in [1.0_f32, 2.0, 3.0, 4.0] {
                valid.extend_from_slice(&(v.to_bits() as i32).to_le_bytes());
            }
        }
        fs::write(
            tmp.path().join("SysPower.bin"),
            build_binary_file("SysPower", &attrs_xml(POWER, true), headers, -1, &valid),
        )
        .unwrap();
        let mut tight = ArchiveMetadata {
            limit: 24,
            ..Default::default()
        };
        assert!(matches!(
            read(
                tmp.path(),
                &[(100, 200)],
                &counts,
                &joins,
                &mut tight,
                &opts_for(tmp.path(), false, true, 24),
            ),
            Err(MetadataError::Budget { .. })
        ));
        let mut ok = ArchiveMetadata {
            limit: 1 << 20,
            ..Default::default()
        };
        read(
            tmp.path(),
            &[(100, 200)],
            &counts,
            &joins,
            &mut ok,
            &opts_for(tmp.path(), false, true, 1 << 20),
        )
        .unwrap();
        assert_eq!(ok.tables["SYSPOWER"].len(), 1);
    }

    #[test]
    fn layout_and_mime_reject_doctype_start_duration_duplicates_and_base64() {
        let p_attrs = attrs_xml(POINTING, false);
        assert!(
            layout(
                &format!(
                    "<!DOCTYPE x><PointingTable><Attributes>{p_attrs}</Attributes>\
                     <BulkStoreRef byteOrder=\"Little_Endian\"/></PointingTable>"
                ),
                "Pointing",
                POINTING,
            )
            .is_err()
        );
        assert!(matches!(
            layout(
                &format!(
                    "<PointingTable><startTimeDurationInBin/><Attributes>{p_attrs}</Attributes>\
                     <BulkStoreRef byteOrder=\"Little_Endian\"/></PointingTable>"
                ),
                "Pointing",
                POINTING,
            ),
            Err(MetadataError::Unsupported(_))
        ));
        assert!(
            layout(
                "<SysPowerTable><Attributes><antennaId/><antennaId/></Attributes>\
                 <BulkStoreRef byteOrder=\"Little_Endian\"/></SysPowerTable>",
                "SysPower",
                POWER,
            )
            .is_err()
        );

        let tmp = tempfile::tempdir().unwrap();
        let bad_headers = "Content-ID: <content.bin>\nContent-Transfer-Encoding: base64\n\n";
        let path = tmp.path().join("SysPower.bin");
        fs::write(
            &path,
            build_binary_file("SysPower", &attrs_xml(POWER, false), bad_headers, 0, &[]),
        )
        .unwrap();
        assert!(matches!(
            BinaryTable::open(&path, "SysPower", POWER, 0),
            Err(MetadataError::Unsupported(_))
        ));
    }

    #[test]
    fn pointing_keeps_first_sample_at_zero_and_restores_limit_on_error() {
        let tmp = tempfile::tempdir().unwrap();
        let joins = Joins {
            antennas: BTreeMap::from([(0, 0)]),
            ..Default::default()
        };
        let counts = BTreeMap::from([("Pointing".to_owned(), 1)]);
        let headers = "Content-ID: <content.bin>\n\n";

        // Single sample whose start time is 0.0 (mid=50, duration=100, sampledTimeInterval=[0, 100]).
        let mut row = Vec::new();
        push_le_str(&mut row, "Antenna_0");
        row.extend_from_slice(&50_i64.to_le_bytes());
        row.extend_from_slice(&100_i64.to_le_bytes());
        row.extend_from_slice(&1_i32.to_le_bytes()); // numSample = 1
        let push_angles = |buf: &mut Vec<u8>| {
            buf.extend_from_slice(&1_i32.to_le_bytes());
            buf.extend_from_slice(&2_i32.to_le_bytes());
            buf.extend_from_slice(&0.1_f64.to_bits().to_le_bytes());
            buf.extend_from_slice(&0.2_f64.to_bits().to_le_bytes());
        };
        push_angles(&mut row); // encoder
        row.push(1); // tracking
        row.push(0); // usePolynomials
        row.extend_from_slice(&0_i64.to_le_bytes()); // timeOrigin
        row.extend_from_slice(&1_i32.to_le_bytes()); // numTerm
        push_angles(&mut row); // pointingDirection
        push_angles(&mut row); // target
        push_angles(&mut row); // offset
        row.extend_from_slice(&0_i32.to_le_bytes()); // pointingModelId
        row.push(0); // overTheTop absent
        row.push(0); // sourceOffset absent
        row.push(0); // sourceOffsetReferenceCode absent
        row.push(0); // sourceOffsetEquinox absent
        row.push(1); // sampledTimeInterval present
        row.extend_from_slice(&1_i32.to_le_bytes());
        row.extend_from_slice(&50_i64.to_le_bytes()); // mid=50, dur=100 -> start=0.0
        row.extend_from_slice(&100_i64.to_le_bytes());
        row.push(0); // atmosphericCorrection absent

        fs::write(
            tmp.path().join("Pointing.bin"),
            build_binary_file("Pointing", &attrs_xml(POINTING, true), headers, 1, &row),
        )
        .unwrap();
        let mut out = ArchiveMetadata {
            limit: 1 << 20,
            ..Default::default()
        };
        read(
            tmp.path(),
            &[(0, 200)],
            &counts,
            &joins,
            &mut out,
            &opts_for(tmp.path(), true, false, 1 << 20),
        )
        .unwrap();
        assert_eq!(out.tables["POINTING"].len(), 1);

        // Truncated pointing row after reserving scratch must still restore out.limit on error.
        let mut truncated = row[..row.len() - 40].to_vec();
        truncated.resize(row.len() - 10, 0);
        fs::write(
            tmp.path().join("Pointing.bin"),
            build_binary_file(
                "Pointing",
                &attrs_xml(POINTING, false),
                headers,
                1,
                &truncated,
            ),
        )
        .unwrap();
        let mut err_out = ArchiveMetadata {
            limit: 4096,
            ..Default::default()
        };
        assert!(
            read(
                tmp.path(),
                &[(0, 200)],
                &counts,
                &joins,
                &mut err_out,
                &opts_for(tmp.path(), true, false, 4096),
            )
            .is_err()
        );
        assert_eq!(err_out.limit, 4096);
    }
}
