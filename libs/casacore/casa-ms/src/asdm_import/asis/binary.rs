// SPDX-License-Identifier: LGPL-3.0-or-later
//! MIME + endian binary ASDM table reader for `importasdm(asis=...)` (e.g.,
//! `CalAtmosphere.bin`, `Pointing.bin`, `SysPower.bin`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::mem::size_of;
use std::path::Path;

use casa_core::{ArrayValue, RecordField, ScalarValue, Value};
use casa_tables::Table;
use ndarray::{ArrayD, IxDyn};
use quick_xml::{Reader, XmlVersion, events::Event};

use super::{
    Budget, FieldSpec, TableSpec, WireKind, complete_row, format_entity_ref, interval_to_seconds,
    try_vec,
};
use crate::asdm_import::{Result, invalid, storage, unsupported};

const HEADER_LIMIT: usize = 64 * 1024;

struct BinaryLayout {
    little: bool,
    start_duration: bool,
    attributes: Vec<String>,
}

struct Stream<'a> {
    input: BufReader<File>,
    file_len: u64,
    bytes_read: u64,
    little: bool,
    boundary: String,
    budget: &'a mut Budget,
}

impl<'a> Stream<'a> {
    fn open(
        path: &Path,
        table_name: &str,
        budget: &'a mut Budget,
    ) -> Result<(Self, BinaryLayout, Option<usize>)> {
        let file = File::open(path).map_err(storage)?;
        let meta = file.metadata().map_err(storage)?;
        if !meta.is_file() {
            return Err(invalid(format!(
                "binary ASDM table {} is not a regular file",
                path.display()
            )));
        }
        let file_len = meta.len();
        let mut input = BufReader::with_capacity(256 * 1024, file);
        let (boundary, xml, bytes_read) = read_mime_parts(path, &mut input)?;
        let layout = parse_layout(&xml, table_name)?;
        let mut this = Self {
            input,
            file_len,
            bytes_read,
            little: layout.little,
            boundary,
            budget,
        };
        for expected_type in [format!("{table_name}Table"), "ASDM".to_owned()] {
            let _uid = this.header_text()?;
            let _encrypted = this.header_text()?;
            if this.header_text()? != expected_type {
                return Err(invalid(format!("binary {table_name} entity type mismatch")));
            }
            let _schema = this.header_text()?;
            let _document = this.header_text()?;
        }
        let raw_count = this.i32()?;
        let nrows = if raw_count == -1 {
            None
        } else {
            Some(
                usize::try_from(raw_count)
                    .map_err(|_| invalid("negative binary ASDM row count"))?,
            )
        };
        Ok((this, layout, nrows))
    }

    fn remaining_file_bytes(&self) -> u64 {
        self.file_len.saturating_sub(self.bytes_read)
    }

    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut buf = [0u8; N];
        self.input.read_exact(&mut buf).map_err(storage)?;
        self.bytes_read = self.bytes_read.saturating_add(N as u64);
        Ok(buf)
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

    fn f32(&mut self) -> Result<f32> {
        Ok(f32::from_bits(self.i32()? as u32))
    }

    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.i64()? as u64))
    }

    fn bool(&mut self) -> Result<bool> {
        match self.bytes()? {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(invalid("invalid binary ASDM boolean")),
        }
    }

    fn count(&mut self) -> Result<usize> {
        self.i32()?
            .try_into()
            .map_err(|_| invalid("negative binary ASDM extent"))
    }

    fn check_file_and_budget(
        &mut self,
        count: usize,
        min_wire_bytes: usize,
        mem_elem_bytes: usize,
    ) -> Result<()> {
        let min_wire = count
            .checked_mul(min_wire_bytes)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| invalid("binary ASDM array size overflows"))?;
        if min_wire > self.remaining_file_bytes() {
            return Err(invalid("binary ASDM array exceeds remaining file bytes"));
        }
        self.budget.charge_mul(count, mem_elem_bytes)
    }

    fn header_text(&mut self) -> Result<String> {
        let n = self.count()?;
        if n > HEADER_LIMIT || (n as u64) > self.remaining_file_bytes() {
            return Err(invalid("binary ASDM string exceeds header or file limit"));
        }
        let mut buf = try_vec_zeroed(n)?;
        self.input.read_exact(&mut buf).map_err(storage)?;
        self.bytes_read = self.bytes_read.saturating_add(n as u64);
        String::from_utf8(buf).map_err(|_| invalid("invalid UTF-8 in binary ASDM string"))
    }

    fn text(&mut self) -> Result<String> {
        let n = self.count()?;
        if n > HEADER_LIMIT || (n as u64) > self.remaining_file_bytes() {
            return Err(invalid("binary ASDM string exceeds header or file limit"));
        }
        self.budget.charge(n)?;
        let mut buf = try_vec_zeroed(n)?;
        self.input.read_exact(&mut buf).map_err(storage)?;
        self.bytes_read = self.bytes_read.saturating_add(n as u64);
        String::from_utf8(buf).map_err(|_| invalid("invalid UTF-8 in binary ASDM string"))
    }

    fn entity_ref(&mut self) -> Result<String> {
        let entity_id = self.header_text()?;
        let part_id = self.header_text()?;
        let entity_type_name = self.header_text()?;
        let instance_version = self.header_text()?;
        let formatted =
            format_entity_ref(&entity_id, &part_id, &entity_type_name, &instance_version);
        self.budget.charge(formatted.capacity())?;
        Ok(formatted)
    }

    /// For streamed binary tables (`numRows == -1`), detect and consume the
    /// closing MIME boundary once all rows have been decoded.
    fn try_consume_closing_boundary(&mut self) -> Result<bool> {
        let ending = format!("{}--", self.boundary);
        let rem = self.remaining_file_bytes();
        if rem > (ending.len() + 16) as u64 {
            return Ok(false);
        }
        let mut tail = try_vec_zeroed(rem as usize)?;
        self.input.read_exact(&mut tail).map_err(storage)?;
        if tail.trim_ascii() == ending.as_bytes() {
            self.bytes_read = self.bytes_read.saturating_add(rem);
            return Ok(true);
        }
        self.input.seek_relative(-(rem as i64)).map_err(storage)?;
        Ok(false)
    }

    fn finish(mut self) -> Result<()> {
        let mut rest = Vec::new();
        self.input
            .by_ref()
            .take((HEADER_LIMIT + 1) as u64)
            .read_to_end(&mut rest)
            .map_err(storage)?;
        let ending = format!("{}--", self.boundary);
        if rest.trim_ascii() != ending.as_bytes() {
            return Err(invalid(
                "binary ASDM table row count or closing boundary mismatch",
            ));
        }
        Ok(())
    }
}

fn try_vec_zeroed(len: usize) -> Result<Vec<u8>> {
    let mut v = try_vec::<u8>(len)?;
    v.resize(len, 0);
    Ok(v)
}

fn read_mime_line(
    input: &mut BufReader<File>,
    remain: &mut usize,
    bytes_read: &mut u64,
) -> Result<String> {
    if *remain == 0 {
        return Err(invalid("binary ASDM MIME header exceeds limit"));
    }
    let mut raw = Vec::new();
    let n = input
        .by_ref()
        .take(*remain as u64)
        .read_until(b'\n', &mut raw)
        .map_err(storage)?;
    if n == 0 || raw.last() != Some(&b'\n') {
        return Err(invalid("truncated or oversized binary ASDM MIME header"));
    }
    *remain -= n;
    *bytes_read = bytes_read.saturating_add(n as u64);
    raw.pop();
    if raw.last() == Some(&b'\r') {
        raw.pop();
    }
    String::from_utf8(raw).map_err(|_| invalid("invalid UTF-8 in binary ASDM MIME header"))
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
            .ok_or_else(|| invalid("malformed binary ASDM MIME header"))?;
        headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
}

fn extract_declared_boundary(headers: &BTreeMap<String, String>) -> Option<String> {
    let ct = headers.get("content-type")?;
    let raw = ct
        .split(';')
        .skip(1)
        .filter_map(|part| part.split_once('='))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("boundary"))
        .map(|(_, v)| v.trim())?;
    let unquoted = if let Some(rest) = raw.strip_prefix('"') {
        rest.strip_suffix('"')?
    } else if let Some(rest) = raw.strip_prefix('\'') {
        rest.strip_suffix('\'')?
    } else {
        raw
    };
    if unquoted.is_empty() || unquoted.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    Some(format!("--{unquoted}"))
}

fn check_transfer_encoding(headers: &BTreeMap<String, String>) -> Result<()> {
    if let Some(enc) = headers.get("content-transfer-encoding")
        && !matches!(enc.to_ascii_lowercase().as_str(), "8bit" | "binary")
    {
        return Err(unsupported("binary ASDM MIME transfer encoding"));
    }
    Ok(())
}

fn read_mime_parts(path: &Path, input: &mut BufReader<File>) -> Result<(String, String, u64)> {
    let mut remain = HEADER_LIMIT;
    let mut bytes_read = 0u64;
    let (outer_headers, pending) = read_mime_headers(input, &mut remain, &mut bytes_read)?;
    let declared = extract_declared_boundary(&outer_headers);
    let boundary = match pending {
        Some(line) => line.trim().to_owned(),
        None => read_mime_line(input, &mut remain, &mut bytes_read)?
            .trim()
            .to_owned(),
    };
    if !boundary.starts_with("--") || boundary.len() <= 2 {
        return Err(invalid(format!(
            "missing binary ASDM MIME boundary in {}",
            path.display()
        )));
    }
    if let Some(expected) = declared
        && boundary != expected
    {
        return Err(invalid("binary ASDM MIME boundary mismatch"));
    }
    // Part 1: XML descriptor
    let (xml_headers, xml_pending) = read_mime_headers(input, &mut remain, &mut bytes_read)?;
    if xml_pending.is_some() {
        return Err(invalid("missing binary ASDM XML descriptor"));
    }
    check_transfer_encoding(&xml_headers)?;
    let mut xml = String::new();
    loop {
        let line = read_mime_line(input, &mut remain, &mut bytes_read)?;
        if line.trim() == boundary {
            break;
        }
        xml.push_str(&line);
        xml.push('\n');
    }
    // Part 2: binary payload headers (in any order)
    let (bin_headers, bin_pending) = read_mime_headers(input, &mut remain, &mut bytes_read)?;
    if bin_pending.is_some() {
        return Err(invalid("malformed binary ASDM table MIME part"));
    }
    if !bin_headers
        .get("content-id")
        .is_some_and(|id| id.eq_ignore_ascii_case("<content.bin>"))
    {
        return Err(invalid(format!(
            "missing binary-table MIME payload in {}",
            path.display()
        )));
    }
    check_transfer_encoding(&bin_headers)?;
    Ok((boundary, xml, bytes_read))
}

fn parse_layout(xml: &str, name: &str) -> Result<BinaryLayout> {
    let mut reader = Reader::from_str(xml);
    let mut depth = 0usize;
    let mut in_attrs = false;
    let mut attributes = Vec::new();
    let mut seen_attrs = BTreeSet::new();
    let mut order = None;
    let mut start_duration = false;
    let root = format!("{name}Table");
    let mut valid = false;
    loop {
        match reader.read_event().map_err(storage)? {
            Event::Start(e) => {
                let local = e.local_name().into_inner().to_owned();
                if depth == 0 && local == root {
                    valid = true;
                } else if in_attrs && depth == 2 {
                    if !seen_attrs.insert(local.clone()) {
                        return Err(invalid(format!(
                            "duplicate binary ASDM attribute {name}.{local}"
                        )));
                    }
                    attributes.push(local);
                } else if depth == 1 && local == "Attributes" {
                    in_attrs = true;
                } else if local == "startTimeDurationInBin" {
                    start_duration = true;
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
                            "duplicate binary ASDM attribute {name}.{local}"
                        )));
                    }
                    attributes.push(local);
                } else if local == "startTimeDurationInBin" {
                    start_duration = true;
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
            Event::DocType(_) => {
                return Err(invalid("XML DTD is not supported in binary ASDM tables"));
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !valid || attributes.is_empty() {
        return Err(unsupported("malformed binary ASDM table descriptor"));
    }
    let little = match order.as_deref() {
        Some("Big_Endian") => false,
        Some("Little_Endian") => true,
        _ => return Err(unsupported("binary ASDM table byte order")),
    };
    Ok(BinaryLayout {
        little,
        start_duration,
        attributes,
    })
}

fn parse_bulk_store_ref(
    e: &quick_xml::events::BytesStart<'_>,
    order: &mut Option<String>,
) -> Result<()> {
    for a in e.attributes() {
        let a = a.map_err(storage)?;
        if a.key.local_name().as_ref() == "byteOrder" {
            *order = Some(
                a.normalized_value(XmlVersion::Implicit1_0)
                    .map_err(storage)?
                    .into_owned(),
            );
        }
    }
    Ok(())
}

pub(super) fn read_binary_table(
    path: &Path,
    spec: &TableSpec<'_>,
    budget: &mut Budget,
) -> Result<Table> {
    let (mut stream, layout, nrows) = Stream::open(path, spec.name, budget)?;
    let ordered: Vec<(usize, &FieldSpec<'_>)> = layout
        .attributes
        .iter()
        .map(|attr| {
            spec.fields
                .iter()
                .enumerate()
                .find(|(_, field)| field.name == attr)
                .ok_or_else(|| {
                    invalid(format!(
                        "unknown binary ASDM attribute {}.{}",
                        spec.name, attr
                    ))
                })
        })
        .collect::<Result<_>>()?;
    let row_overhead = spec.row_overhead();
    let mut table = spec.empty_table()?;
    let mut seen = vec![false; spec.fields.len()];
    match nrows {
        Some(nrows) => {
            for _ in 0..nrows {
                decode_binary_row(
                    &mut stream,
                    spec,
                    &ordered,
                    layout.start_duration,
                    row_overhead,
                    &mut seen,
                    &mut table,
                )?;
            }
            stream.finish()?;
        }
        None => {
            while !stream.try_consume_closing_boundary()? {
                decode_binary_row(
                    &mut stream,
                    spec,
                    &ordered,
                    layout.start_duration,
                    row_overhead,
                    &mut seen,
                    &mut table,
                )?;
            }
        }
    }
    Ok(table)
}

fn decode_binary_row(
    stream: &mut Stream<'_>,
    spec: &TableSpec<'_>,
    ordered: &[(usize, &FieldSpec<'_>)],
    start_duration: bool,
    row_overhead: usize,
    seen: &mut [bool],
    table: &mut Table,
) -> Result<()> {
    stream.budget.charge(row_overhead)?;
    seen.fill(false);
    let mut values = Vec::with_capacity(ordered.len());
    for &(idx, field) in ordered {
        if field.optional && !stream.bool()? {
            continue;
        }
        if let Some(value) = decode_binary_field(stream, field, start_duration)? {
            values.push(RecordField::new(field.name, value));
            seen[idx] = true;
        }
    }
    table
        .add_row(complete_row(&spec.fields, values, seen))
        .map_err(storage)
}

fn decode_binary_field(
    stream: &mut Stream<'_>,
    field: &FieldSpec<'_>,
    start_duration: bool,
) -> Result<Option<Value>> {
    if field.wire == WireKind::TimeInterval && field.asdm_rank == 0 {
        let first = stream.i64()?;
        let dur = stream.i64()?;
        let pair = interval_to_seconds(first, dur, start_duration);
        stream.budget.charge(16)?;
        let arr = ArrayD::from_shape_vec(IxDyn(&[2]), pair.to_vec()).map_err(storage)?;
        return Ok(Some(Value::Array(ArrayValue::Float64(arr))));
    }
    if field.asdm_rank == 0 {
        use ScalarValue as S;
        let scalar = match field.wire {
            WireKind::String => S::String(stream.text()?),
            WireKind::EntityRef => S::String(stream.entity_ref()?),
            WireKind::Bool => S::Bool(stream.bool()?),
            WireKind::Int32 => S::Int32(stream.i32()?),
            WireKind::Int64AsInt32 => S::Int32(stream.i64()? as i32),
            WireKind::Float32 => S::Float32(stream.f32()?),
            WireKind::Float64 => S::Float64(stream.f64()?),
            WireKind::TimeNs => S::Float64(stream.i64()? as f64 / 1e9),
            WireKind::ComplexAsString => {
                let re = stream.f64()?;
                let im = stream.f64()?;
                let formatted = format!("{re} {im}");
                stream.budget.charge(formatted.capacity())?;
                S::String(formatted)
            }
            WireKind::TimeInterval => unreachable!(),
        };
        return Ok(Some(Value::Scalar(scalar)));
    }
    decode_binary_array(stream, field, start_duration)
}

fn decode_binary_array(
    stream: &mut Stream<'_>,
    field: &FieldSpec<'_>,
    start_duration: bool,
) -> Result<Option<Value>> {
    let rank = usize::from(field.asdm_rank);
    let mut shape = Vec::with_capacity(rank + usize::from(field.wire == WireKind::TimeInterval));
    let mut count = 1usize;
    for _ in 0..rank {
        let dim = stream.count()?;
        count = count
            .checked_mul(dim)
            .ok_or_else(|| invalid(format!("binary ASDM {} shape overflow", field.name)))?;
        shape.push(dim);
    }
    if count == 0 {
        return Ok(None);
    }
    let array = match field.wire {
        WireKind::String => {
            stream.check_file_and_budget(count, 4, size_of::<String>())?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.text()?);
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::EntityRef => {
            stream.check_file_and_budget(count, 16, size_of::<String>())?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.entity_ref()?);
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Bool => {
            stream.check_file_and_budget(count, 1, 1)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.bool()?);
            }
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int32 => {
            stream.check_file_and_budget(count, 4, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.i32()?);
            }
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int64AsInt32 => {
            stream.check_file_and_budget(count, 8, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.i64()? as i32);
            }
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float32 => {
            stream.check_file_and_budget(count, 4, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.f32()?);
            }
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float64 => {
            stream.check_file_and_budget(count, 8, 8)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.f64()?);
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeNs => {
            stream.check_file_and_budget(count, 8, 8)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(stream.i64()? as f64 / 1e9);
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeInterval => {
            stream.check_file_and_budget(count, 16, 16)?;
            shape.push(2);
            let mut vals = try_vec(count * 2)?;
            for _ in 0..count {
                let first = stream.i64()?;
                let dur = stream.i64()?;
                vals.extend_from_slice(&interval_to_seconds(first, dur, start_duration));
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::ComplexAsString => {
            stream.check_file_and_budget(count, 16, size_of::<String>())?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                let re = stream.f64()?;
                let im = stream.f64()?;
                let formatted = format!("{re} {im}");
                stream.budget.charge(formatted.capacity())?;
                vals.push(formatted);
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
    };
    Ok(Some(Value::Array(array)))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::asdm_import::asis::select_tables;
    use casa_observation::ObservationError;

    fn push_be_str(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(&(s.len() as i32).to_be_bytes());
        buf.extend_from_slice(s.as_bytes());
    }

    fn build_station_bin(nrows: i32, reordered_headers: bool, payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();
        let bin_headers = if reordered_headers {
            "Content-ID: <content.bin>\nContent-Type: binary/octet-stream\nContent-Transfer-Encoding: binary\n\n"
        } else {
            "Content-Type: binary/octet-stream\nContent-ID: <content.bin>\n\n"
        };
        buf.extend_from_slice(
            format!(
                "MIME-Version: 1.0\nContent-Type: Multipart/Related; boundary='B'\n\n\
                 --B\nContent-Type: text/xml\n\n\
                 <StationTable><BulkStoreRef byteOrder='Big_Endian'></BulkStoreRef>\
                 <Attributes><stationId></stationId><name/><position/><type/></Attributes></StationTable>\n\
                 --B\n{bin_headers}"
            )
            .as_bytes(),
        );
        for kind in ["StationTable", "ASDM"] {
            push_be_str(&mut buf, "uid://t");
            push_be_str(&mut buf, "na");
            push_be_str(&mut buf, kind);
            push_be_str(&mut buf, "1");
            push_be_str(&mut buf, "1");
        }
        buf.extend_from_slice(&nrows.to_be_bytes());
        buf.extend_from_slice(payload);
        buf.extend_from_slice(b"\n--B--\n");
        buf
    }

    #[test]
    fn streamed_minus_one_rows_reordered_headers_and_non_empty_xml_tags_decode() {
        let dir = tempfile::tempdir().unwrap();
        let spec = select_tables("Station").unwrap().pop().unwrap();
        let mut row_bytes = Vec::new();
        for (id, name) in [("Station_0", "A0"), ("Station_1", "A1")] {
            push_be_str(&mut row_bytes, id);
            push_be_str(&mut row_bytes, name);
            row_bytes.extend_from_slice(&3_i32.to_be_bytes());
            for v in [1.0_f64, 2.0, 3.0] {
                row_bytes.extend_from_slice(&v.to_be_bytes());
            }
            push_be_str(&mut row_bytes, "ANTENNA_PAD");
        }
        let path = dir.path().join("Station.bin");
        fs::write(&path, build_station_bin(-1, true, &row_bytes)).unwrap();
        let mut budget = Budget::new(1 << 20);
        let tab = read_binary_table(&path, &spec, &mut budget).unwrap();
        assert_eq!(tab.row_count(), 2);

        // Zero-row streamed table with numRows == -1 also succeeds.
        fs::write(&path, build_station_bin(-1, true, &[])).unwrap();
        let mut budget = Budget::new(1 << 20);
        let empty = read_binary_table(&path, &spec, &mut budget).unwrap();
        assert_eq!(empty.row_count(), 0);
    }

    #[test]
    fn binary_oom_bomb_budget_limit_and_duplicate_or_doctype_headers_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let spec = select_tables("Station").unwrap().pop().unwrap();
        let path = dir.path().join("Station.bin");

        // OOM bomb: tiny file declaring 100M f64s must fail before allocating even with 1 GiB budget.
        let mut bomb = Vec::new();
        push_be_str(&mut bomb, "Station_0");
        push_be_str(&mut bomb, "A0");
        bomb.extend_from_slice(&100_000_000_i32.to_be_bytes());
        fs::write(&path, build_station_bin(1, false, &bomb)).unwrap();
        let mut big_budget = Budget::new(1 << 30);
        let err = read_binary_table(&path, &spec, &mut big_budget).unwrap_err();
        assert!(err.to_string().contains("remaining file bytes"), "{err}");

        // Cumulative tight budget fails with OverBudget.
        let mut row = Vec::new();
        push_be_str(&mut row, "Station_0");
        push_be_str(&mut row, "A0");
        row.extend_from_slice(&3_i32.to_be_bytes());
        for v in [1.0_f64, 2.0, 3.0] {
            row.extend_from_slice(&v.to_be_bytes());
        }
        push_be_str(&mut row, "ANTENNA_PAD");
        fs::write(&path, build_station_bin(1, false, &row)).unwrap();
        let mut tiny_budget = Budget::new(16);
        assert!(matches!(
            read_binary_table(&path, &spec, &mut tiny_budget),
            Err(ObservationError::OverBudget { .. })
        ));

        // Duplicate attribute and DocType in XML layout are rejected.
        assert!(
            parse_layout(
                "<StationTable><BulkStoreRef byteOrder='Big_Endian'/><Attributes><name/><name/></Attributes></StationTable>",
                "Station",
            )
            .is_err()
        );
        assert!(
            parse_layout(
                "<!DOCTYPE x><StationTable><BulkStoreRef byteOrder='Big_Endian'/><Attributes><name/></Attributes></StationTable>",
                "Station",
            )
            .is_err()
        );
    }
}
