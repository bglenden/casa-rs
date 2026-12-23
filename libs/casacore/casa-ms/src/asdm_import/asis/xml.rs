// SPDX-License-Identifier: LGPL-3.0-or-later
//! XML verbatim reader for `importasdm(asis=...)` matching `ASDMTables.cc`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::str::FromStr;

use casa_core::{ArrayValue, RecordField, ScalarValue, Value};
use casa_tables::Table;
use ndarray::{ArrayD, IxDyn};
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::{FieldSpec, TableSpec, WireKind, complete_row, format_entity_ref, interval_to_seconds};
use crate::asdm_import::{Result, invalid, storage};

pub(super) fn read_xml_table(path: &Path, spec: &TableSpec<'_>) -> Result<Table> {
    let file = File::open(path).map_err(storage)?;
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
    let root_tag = format!("{}Table", spec.name);
    let mut table = spec.empty_table()?;
    let mut opened = false;
    let mut closed = false;
    let mut start_duration = false;
    loop {
        buffer.clear();
        match reader.read_event_into(&mut buffer).map_err(storage)? {
            Event::Start(tag) if !opened => {
                if tag.local_name().as_ref() != root_tag {
                    return Err(invalid(format!(
                        "expected {root_tag} in {}",
                        path.display()
                    )));
                }
                opened = true;
            }
            Event::Empty(tag) if !opened => {
                if tag.local_name().as_ref() != root_tag {
                    return Err(invalid(format!(
                        "expected {root_tag} in {}",
                        path.display()
                    )));
                }
                return Ok(table);
            }
            Event::Start(tag) | Event::Empty(tag)
                if tag.local_name().as_ref() == "startTimeDurationInXML" =>
            {
                start_duration = true;
            }
            Event::Start(tag) if tag.local_name().as_ref() == "row" && !closed => {
                let row = parse_row(&mut reader, &spec.fields, start_duration, &mut buffer)?;
                table.add_row(row).map_err(storage)?;
            }
            Event::Empty(tag) if tag.local_name().as_ref() == "row" && !closed => {
                table
                    .add_row(complete_row(&spec.fields, Vec::new()))
                    .map_err(storage)?;
            }
            Event::Start(tag) if !closed => {
                let name = tag.name().into_inner().to_owned();
                reader
                    .read_to_end_into(quick_xml::name::QName(&name), &mut Vec::new())
                    .map_err(storage)?;
            }
            Event::End(tag) if tag.local_name().as_ref() == root_tag => closed = true,
            Event::Eof if closed => return Ok(table),
            Event::Eof => {
                return Err(invalid(format!("truncated ASDM XML {}", path.display())));
            }
            Event::DocType(_) => return Err(invalid("XML DTD is not supported in ASDM tables")),
            _ => {}
        }
    }
}

fn parse_row(
    reader: &mut Reader<impl BufRead>,
    fields: &[FieldSpec<'_>],
    start_duration: bool,
    buffer: &mut Vec<u8>,
) -> Result<casa_core::RecordValue> {
    let mut values = Vec::new();
    loop {
        buffer.clear();
        match reader.read_event_into(buffer).map_err(storage)? {
            Event::Start(tag) => {
                let name = tag.local_name().into_inner().to_owned();
                if let Some(field) = fields.iter().find(|f| f.name == name) {
                    let text = read_field_text(reader, buffer)?;
                    if let Some(value) = decode_xml_field(field, &text, start_duration)? {
                        values.push(RecordField::new(field.name, value));
                    }
                } else {
                    let raw = tag.name().into_inner().to_owned();
                    reader
                        .read_to_end_into(quick_xml::name::QName(&raw), &mut Vec::new())
                        .map_err(storage)?;
                }
            }
            Event::Empty(tag) => {
                let name = tag.local_name().into_inner().to_owned();
                if let Some(field) = fields.iter().find(|f| f.name == name)
                    && !field.is_array()
                    && matches!(field.wire, WireKind::String | WireKind::EntityRef)
                {
                    values.push(RecordField::new(
                        field.name,
                        Value::Scalar(ScalarValue::String(String::new())),
                    ));
                }
            }
            Event::End(_) => return Ok(complete_row(fields, values)),
            Event::Eof => return Err(invalid("unclosed ASDM XML row")),
            Event::DocType(_) => return Err(invalid("XML DTD is not supported in ASDM tables")),
            _ => {}
        }
    }
}

fn read_field_text(reader: &mut Reader<impl BufRead>, buffer: &mut Vec<u8>) -> Result<String> {
    let mut value = String::new();
    loop {
        buffer.clear();
        match reader.read_event_into(buffer).map_err(storage)? {
            Event::Text(text) => value.push_str(&text.xml_content(XmlVersion::Implicit1_0)),
            Event::CData(text) => value.push_str(&text.xml_content(XmlVersion::Implicit1_0)),
            Event::GeneralRef(reference) => decode_entity(&reference, &mut value)?,
            Event::Start(tag) | Event::Empty(tag) if tag.local_name().as_ref() == "EntityRef" => {
                value.push_str(&parse_entity_ref(&tag)?);
            }
            Event::End(tag) if tag.local_name().as_ref() == "EntityRef" => {}
            Event::End(_) => return Ok(value),
            Event::Comment(_) => {}
            _ => return Err(invalid("unexpected nested XML element in ASDM field")),
        }
    }
}

fn decode_entity(reference: &BytesRef<'_>, out: &mut String) -> Result<()> {
    if let Some(ch) = reference.resolve_char_ref().map_err(storage)? {
        out.push(ch);
    } else {
        let name = reference.as_ref();
        out.push_str(
            quick_xml::escape::resolve_xml_entity(name)
                .ok_or_else(|| invalid(format!("unknown XML entity &{name};")))?,
        );
    }
    Ok(())
}

fn parse_entity_ref(tag: &BytesStart<'_>) -> Result<String> {
    let mut entity_id = String::new();
    let mut part_id = String::new();
    let mut entity_type_name = String::new();
    let mut document_version = String::new();
    for attr in tag.attributes() {
        let attr = attr.map_err(storage)?;
        let val = attr
            .normalized_value(XmlVersion::Implicit1_0)
            .map_err(storage)?;
        match attr.key.local_name().as_ref() {
            "entityId" => entity_id = val.into_owned(),
            "partId" => part_id = val.into_owned(),
            "entityTypeName" => entity_type_name = val.into_owned(),
            "documentVersion" | "instanceVersion" => document_version = val.into_owned(),
            _ => {}
        }
    }
    Ok(format_entity_ref(
        &entity_id,
        &part_id,
        &entity_type_name,
        &document_version,
    ))
}

fn decode_xml_field(
    field: &FieldSpec<'_>,
    text: &str,
    start_duration: bool,
) -> Result<Option<Value>> {
    let text = text.trim();
    if field.wire == WireKind::TimeInterval && field.asdm_rank == 0 {
        let mut tokens = Tokens(text);
        let first = parse_num::<i64>(field.name, tokens.next()?)?;
        let dur = parse_num::<i64>(field.name, tokens.next()?)?;
        let pair = interval_to_seconds(first, dur, start_duration);
        let arr = ArrayD::from_shape_vec(IxDyn(&[2]), pair.to_vec()).map_err(storage)?;
        return Ok(Some(Value::Array(ArrayValue::Float64(arr))));
    }
    if field.asdm_rank == 0 {
        use ScalarValue as S;
        let scalar = match field.wire {
            WireKind::String | WireKind::EntityRef => S::String(text.to_owned()),
            WireKind::Bool => S::Bool(parse_bool(field.name, text)?),
            WireKind::Int32 => S::Int32(parse_num(field.name, text)?),
            WireKind::Int64AsInt32 => S::Int32(parse_num::<i64>(field.name, text)? as i32),
            WireKind::Float32 => S::Float32(parse_num(field.name, text)?),
            WireKind::Float64 => S::Float64(parse_num(field.name, text)?),
            WireKind::TimeNs => S::Float64(parse_num::<i64>(field.name, text)? as f64 / 1e9),
            WireKind::ComplexAsString => {
                let mut tokens = Tokens(text);
                let re: f64 = parse_num(field.name, tokens.next()?)?;
                let im: f64 = parse_num(field.name, tokens.next()?)?;
                S::String(format!("{re} {im}"))
            }
            WireKind::TimeInterval => unreachable!(),
        };
        return Ok(Some(Value::Scalar(scalar)));
    }
    decode_xml_array(field, text, start_duration)
}

fn decode_xml_array(
    field: &FieldSpec<'_>,
    text: &str,
    start_duration: bool,
) -> Result<Option<Value>> {
    let mut tokens = Tokens(text);
    let rank: usize = parse_num(field.name, tokens.next()?)?;
    if rank != usize::from(field.asdm_rank) {
        return Err(invalid(format!(
            "asis field {} rank {rank}, expected {}",
            field.name, field.asdm_rank
        )));
    }
    let mut shape = Vec::with_capacity(rank + usize::from(field.wire == WireKind::TimeInterval));
    let mut count = 1usize;
    for _ in 0..rank {
        let dim: usize = parse_num(field.name, tokens.next()?)?;
        count = count
            .checked_mul(dim)
            .ok_or_else(|| invalid(format!("asis field {} shape overflow", field.name)))?;
        shape.push(dim);
    }
    if count == 0 {
        return Ok(None);
    }
    let array = match field.wire {
        WireKind::String | WireKind::EntityRef => {
            let vals = (0..count)
                .map(|_| Ok(tokens.next()?.to_owned()))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Bool => {
            let vals = (0..count)
                .map(|_| parse_bool(field.name, tokens.next()?))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int32 => {
            let vals = (0..count)
                .map(|_| parse_num::<i32>(field.name, tokens.next()?))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int64AsInt32 => {
            let vals = (0..count)
                .map(|_| Ok(parse_num::<i64>(field.name, tokens.next()?)? as i32))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float32 => {
            let vals = (0..count)
                .map(|_| parse_num::<f32>(field.name, tokens.next()?))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float64 => {
            let vals = (0..count)
                .map(|_| parse_num::<f64>(field.name, tokens.next()?))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeNs => {
            let vals = (0..count)
                .map(|_| Ok(parse_num::<i64>(field.name, tokens.next()?)? as f64 / 1e9))
                .collect::<Result<Vec<_>>>()?;
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeInterval => {
            shape.push(2);
            let mut vals = Vec::with_capacity(count * 2);
            for _ in 0..count {
                let first = parse_num::<i64>(field.name, tokens.next()?)?;
                let dur = parse_num::<i64>(field.name, tokens.next()?)?;
                vals.extend_from_slice(&interval_to_seconds(first, dur, start_duration));
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::ComplexAsString => {
            let mut vals = Vec::with_capacity(count);
            for _ in 0..count {
                let re: f64 = parse_num(field.name, tokens.next()?)?;
                let im: f64 = parse_num(field.name, tokens.next()?)?;
                vals.push(format!("{re} {im}"));
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
    };
    if !tokens.0.trim().is_empty() {
        return Err(invalid(format!(
            "asis field {} has trailing array elements",
            field.name
        )));
    }
    Ok(Some(Value::Array(array)))
}

fn parse_num<T: FromStr>(name: &str, token: &str) -> Result<T> {
    token
        .parse()
        .map_err(|_| invalid(format!("asis field {name}: invalid value {token:?}")))
}

fn parse_bool(name: &str, token: &str) -> Result<bool> {
    match token {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(invalid(format!(
            "asis field {name}: invalid boolean {token:?}"
        ))),
    }
}

struct Tokens<'a>(&'a str);

impl<'a> Tokens<'a> {
    fn next(&mut self) -> Result<&'a str> {
        let rest = self.0.trim_start();
        if let Some(quoted) = rest.strip_prefix('"') {
            let (token, remainder) = quoted
                .split_once('"')
                .ok_or_else(|| invalid("unclosed quoted string in ASDM XML array"))?;
            self.0 = remainder;
            return Ok(token);
        }
        if rest.is_empty() {
            return Err(invalid("missing element in ASDM XML array"));
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let (token, remainder) = rest.split_at(end);
        self.0 = remainder;
        Ok(token)
    }
}
