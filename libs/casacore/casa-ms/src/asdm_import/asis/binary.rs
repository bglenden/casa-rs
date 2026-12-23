// SPDX-License-Identifier: LGPL-3.0-or-later
//! MIME + endian binary ASDM table reader for `importasdm(asis=...)` (e.g.,
//! `CalAtmosphere.bin`, `Pointing.bin`, `SysPower.bin`).

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use casa_core::{ArrayValue, RecordField, ScalarValue, Value};
use casa_tables::Table;
use ndarray::{ArrayD, IxDyn};
use quick_xml::{Reader, XmlVersion, events::Event};

use super::{FieldSpec, TableSpec, WireKind, complete_row, format_entity_ref, interval_to_seconds};
use crate::asdm_import::{Result, invalid, storage, unsupported};

const HEADER_LIMIT: usize = 64 * 1024;

struct BinaryLayout {
    little: bool,
    start_duration: bool,
    attributes: Vec<String>,
}

struct Stream {
    input: BufReader<File>,
    little: bool,
    boundary: String,
    limit: usize,
}

impl Stream {
    fn open(path: &Path, table_name: &str, budget: usize) -> Result<(Self, BinaryLayout, usize)> {
        let mut input = BufReader::with_capacity(256 * 1024, File::open(path).map_err(storage)?);
        let mut header = Vec::new();
        loop {
            let start = header.len();
            let remain = HEADER_LIMIT - start;
            if remain == 0
                || input
                    .by_ref()
                    .take(remain as u64)
                    .read_until(b'\n', &mut header)
                    .map_err(storage)?
                    == 0
            {
                return Err(invalid(format!(
                    "missing binary-table MIME payload in {}",
                    path.display()
                )));
            }
            if header[start..]
                .trim_ascii()
                .eq_ignore_ascii_case(b"Content-ID: <content.bin>")
            {
                break;
            }
        }
        let mut blank = Vec::new();
        if input
            .by_ref()
            .take(3)
            .read_until(b'\n', &mut blank)
            .map_err(storage)?
            == 0
            || !blank.trim_ascii().is_empty()
        {
            return Err(invalid("malformed binary ASDM table MIME part"));
        }
        let header =
            std::str::from_utf8(&header).map_err(|_| invalid("invalid ASDM binary MIME header"))?;
        let boundary = header
            .lines()
            .find(|line| line.starts_with("--"))
            .ok_or_else(|| invalid("missing binary ASDM MIME boundary"))?
            .trim()
            .to_owned();
        let xml = header
            .split_once("<?xml")
            .and_then(|(_, tail)| tail.split_once(&boundary))
            .ok_or_else(|| invalid("missing binary ASDM XML descriptor"))?
            .0;
        let layout = parse_layout(&format!("<?xml{xml}"), table_name)?;
        let mut this = Self {
            input,
            little: layout.little,
            boundary,
            limit: budget,
        };
        for expected_type in [format!("{table_name}Table"), "ASDM".to_owned()] {
            let _uid = this.text()?;
            let _encrypted = this.text()?;
            if this.text()? != expected_type {
                return Err(invalid(format!("binary {table_name} entity type mismatch")));
            }
            let _schema = this.text()?;
            let _document = this.text()?;
        }
        let count = this.count()?;
        Ok((this, layout, count))
    }

    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut buf = [0u8; N];
        self.input.read_exact(&mut buf).map_err(storage)?;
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

    fn check_bytes(&self, count: usize, elem_bytes: usize) -> Result<()> {
        count
            .checked_mul(elem_bytes)
            .filter(|&bytes| bytes <= self.limit)
            .ok_or_else(|| invalid("binary ASDM array exceeds byte budget"))?;
        Ok(())
    }

    fn text(&mut self) -> Result<String> {
        let n = self.count()?;
        if n > HEADER_LIMIT {
            return Err(invalid("binary ASDM string exceeds header limit"));
        }
        let mut buf = vec![0u8; n];
        self.input.read_exact(&mut buf).map_err(storage)?;
        String::from_utf8(buf).map_err(|_| invalid("invalid UTF-8 in binary ASDM string"))
    }

    fn entity_ref(&mut self) -> Result<String> {
        let entity_id = self.text()?;
        let part_id = self.text()?;
        let entity_type_name = self.text()?;
        let instance_version = self.text()?;
        Ok(format_entity_ref(
            &entity_id,
            &part_id,
            &entity_type_name,
            &instance_version,
        ))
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

fn parse_layout(xml: &str, name: &str) -> Result<BinaryLayout> {
    let mut reader = Reader::from_str(xml);
    let mut in_attrs = false;
    let mut attributes = Vec::new();
    let mut order = None;
    let mut start_duration = false;
    let root = format!("{name}Table");
    let mut valid = false;
    loop {
        match reader.read_event().map_err(storage)? {
            Event::Start(e) if e.local_name().as_ref() == root => valid = true,
            Event::Start(e) if e.local_name().as_ref() == "Attributes" => in_attrs = true,
            Event::End(e) if e.local_name().as_ref() == "Attributes" => in_attrs = false,
            Event::Empty(e) if in_attrs => {
                attributes.push(e.local_name().into_inner().to_owned());
            }
            Event::Start(e) | Event::Empty(e)
                if e.local_name().as_ref() == "startTimeDurationInBin" =>
            {
                start_duration = true;
            }
            Event::Empty(e) if e.local_name().as_ref() == "BulkStoreRef" => {
                for a in e.attributes() {
                    let a = a.map_err(storage)?;
                    if a.key.local_name().as_ref() == "byteOrder" {
                        order = Some(
                            a.normalized_value(XmlVersion::Implicit1_0)
                                .map_err(storage)?
                                .into_owned(),
                        );
                    }
                }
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

pub(super) fn read_binary_table(path: &Path, spec: &TableSpec<'_>, budget: usize) -> Result<Table> {
    let (mut stream, layout, nrows) = Stream::open(path, spec.name, budget)?;
    let ordered: Vec<&FieldSpec<'_>> = layout
        .attributes
        .iter()
        .map(|attr| {
            spec.fields
                .iter()
                .find(|field| field.name == attr)
                .ok_or_else(|| {
                    invalid(format!(
                        "unknown binary ASDM attribute {}.{}",
                        spec.name, attr
                    ))
                })
        })
        .collect::<Result<_>>()?;
    let mut table = spec.empty_table()?;
    for _ in 0..nrows {
        let mut values = Vec::with_capacity(ordered.len());
        for &field in &ordered {
            if field.optional && !stream.bool()? {
                continue;
            }
            if let Some(value) = decode_binary_field(&mut stream, field, layout.start_duration)? {
                values.push(RecordField::new(field.name, value));
            }
        }
        table
            .add_row(complete_row(&spec.fields, values))
            .map_err(storage)?;
    }
    stream.finish()?;
    Ok(table)
}

fn decode_binary_field(
    stream: &mut Stream,
    field: &FieldSpec<'_>,
    start_duration: bool,
) -> Result<Option<Value>> {
    if field.wire == WireKind::TimeInterval && field.asdm_rank == 0 {
        let first = stream.i64()?;
        let dur = stream.i64()?;
        let pair = interval_to_seconds(first, dur, start_duration);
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
                S::String(format!("{re} {im}"))
            }
            WireKind::TimeInterval => unreachable!(),
        };
        return Ok(Some(Value::Scalar(scalar)));
    }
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
            stream.check_bytes(count, size_of::<String>())?;
            let vals = (0..count)
                .map(|_| stream.text())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::EntityRef => {
            stream.check_bytes(count, size_of::<String>())?;
            let vals = (0..count)
                .map(|_| stream.entity_ref())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Bool => {
            stream.check_bytes(count, 1)?;
            let vals = (0..count)
                .map(|_| stream.bool())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int32 => {
            stream.check_bytes(count, 4)?;
            let vals = (0..count)
                .map(|_| stream.i32())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int64AsInt32 => {
            stream.check_bytes(count, 8)?;
            let vals = (0..count)
                .map(|_| Ok(stream.i64()? as i32))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float32 => {
            stream.check_bytes(count, 4)?;
            let vals = (0..count)
                .map(|_| stream.f32())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float64 => {
            stream.check_bytes(count, 8)?;
            let vals = (0..count)
                .map(|_| stream.f64())
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeNs => {
            stream.check_bytes(count, 8)?;
            let vals = (0..count)
                .map(|_| Ok(stream.i64()? as f64 / 1e9))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeInterval => {
            stream.check_bytes(count, 16)?;
            shape.push(2);
            let mut vals = Vec::with_capacity(count * 2);
            for _ in 0..count {
                let first = stream.i64()?;
                let dur = stream.i64()?;
                vals.extend_from_slice(&interval_to_seconds(first, dur, start_duration));
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::ComplexAsString => {
            stream.check_bytes(count, 16)?;
            let mut vals = Vec::with_capacity(count);
            for _ in 0..count {
                let re = stream.f64()?;
                let im = stream.f64()?;
                vals.push(format!("{re} {im}"));
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
    };
    Ok(Some(Value::Array(array)))
}
