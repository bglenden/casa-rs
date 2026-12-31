// SPDX-License-Identifier: LGPL-3.0-or-later
//! XML verbatim reader for `importasdm(asis=...)` matching `ASDMTables.cc`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::mem::size_of;
use std::path::Path;
use std::str::FromStr;

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::Table;
use ndarray::{ArrayD, IxDyn};
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::{
    Budget, FieldSpec, TableSpec, WireKind, complete_row, format_entity_ref, interval_to_seconds,
    try_vec,
};
use crate::asdm_import::{Result, invalid, storage};

pub(super) fn read_xml_table(
    path: &Path,
    spec: &TableSpec<'_>,
    budget: &mut Budget,
) -> Result<Table> {
    let file = File::open(path).map_err(storage)?;
    if !file.metadata().map_err(storage)?.is_file() {
        return Err(invalid(format!(
            "XML ASDM table {} is not a regular file",
            path.display()
        )));
    }
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
    let mut skip_buf = Vec::new();
    let mut seen = vec![false; spec.fields.len()];
    let row_overhead = spec.row_overhead();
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
                closed = true;
                opened = true;
            }
            Event::Start(_) | Event::Empty(_) | Event::CData(_) | Event::GeneralRef(_)
                if closed =>
            {
                return Err(invalid(format!(
                    "unexpected trailing XML content in {}",
                    path.display()
                )));
            }
            Event::Text(text)
                if closed && !text.xml_content(XmlVersion::Implicit1_0).trim().is_empty() =>
            {
                return Err(invalid(format!(
                    "unexpected trailing XML text in {}",
                    path.display()
                )));
            }
            Event::Start(tag) | Event::Empty(tag)
                if tag.local_name().as_ref() == "startTimeDurationInXML" =>
            {
                start_duration = true;
            }
            Event::Start(tag) if tag.local_name().as_ref() == "row" => {
                budget.charge(row_overhead)?;
                let row = parse_row(
                    &mut reader,
                    &spec.fields,
                    start_duration,
                    budget,
                    &mut buffer,
                    &mut skip_buf,
                    &mut seen,
                )?;
                table.add_row(row).map_err(storage)?;
            }
            Event::Empty(tag) if tag.local_name().as_ref() == "row" => {
                budget.charge(row_overhead)?;
                seen.fill(false);
                table
                    .add_row(complete_row(&spec.fields, Vec::new(), &seen))
                    .map_err(storage)?;
            }
            Event::Start(tag) => {
                let name = tag.name().into_inner().to_owned();
                skip_buf.clear();
                reader
                    .read_to_end_into(quick_xml::name::QName(&name), &mut skip_buf)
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
    budget: &mut Budget,
    buffer: &mut Vec<u8>,
    skip_buf: &mut Vec<u8>,
    seen: &mut [bool],
) -> Result<RecordValue> {
    seen.fill(false);
    let mut values = Vec::new();
    loop {
        buffer.clear();
        match reader.read_event_into(buffer).map_err(storage)? {
            Event::Start(tag) => {
                let name = tag.local_name().into_inner().to_owned();
                if let Some((idx, field)) = fields.iter().enumerate().find(|(_, f)| f.name == name)
                {
                    if seen[idx] {
                        return Err(invalid(format!("duplicate ASDM XML field {}", field.name)));
                    }
                    seen[idx] = true;
                    let text = read_field_text(reader, buffer, budget)?;
                    if let Some(value) = decode_xml_field(field, &text, start_duration, budget)? {
                        values.push(RecordField::new(field.name, value));
                    }
                } else {
                    let raw = tag.name().into_inner().to_owned();
                    skip_buf.clear();
                    reader
                        .read_to_end_into(quick_xml::name::QName(&raw), skip_buf)
                        .map_err(storage)?;
                }
            }
            Event::Empty(tag) => {
                let name = tag.local_name().into_inner().to_owned();
                if let Some((idx, field)) = fields.iter().enumerate().find(|(_, f)| f.name == name)
                {
                    if seen[idx] {
                        return Err(invalid(format!("duplicate ASDM XML field {}", field.name)));
                    }
                    seen[idx] = true;
                    if !field.is_array()
                        && matches!(field.wire, WireKind::String | WireKind::EntityRef)
                    {
                        values.push(RecordField::new(
                            field.name,
                            Value::Scalar(ScalarValue::String(String::new())),
                        ));
                    }
                }
            }
            Event::End(_) => return Ok(complete_row(fields, values, seen)),
            Event::Eof => return Err(invalid("unclosed ASDM XML row")),
            Event::DocType(_) => return Err(invalid("XML DTD is not supported in ASDM tables")),
            _ => {}
        }
    }
}

fn read_field_text(
    reader: &mut Reader<impl BufRead>,
    buffer: &mut Vec<u8>,
    budget: &mut Budget,
) -> Result<String> {
    let limit = budget.remaining();
    let mut value = String::new();
    loop {
        buffer.clear();
        match reader.read_event_into(buffer).map_err(storage)? {
            Event::Text(text) => push_bounded(
                &mut value,
                &text.xml_content(XmlVersion::Implicit1_0),
                limit,
                budget,
            )?,
            Event::CData(text) => push_bounded(
                &mut value,
                &text.xml_content(XmlVersion::Implicit1_0),
                limit,
                budget,
            )?,
            Event::GeneralRef(reference) => {
                decode_entity(&reference, &mut value)?;
                if value.len() > limit {
                    budget.charge(value.len())?;
                }
            }
            Event::Start(tag) | Event::Empty(tag) if tag.local_name().as_ref() == "EntityRef" => {
                push_bounded(&mut value, &parse_entity_ref(&tag)?, limit, budget)?;
            }
            Event::End(tag) if tag.local_name().as_ref() == "EntityRef" => {}
            Event::End(_) => return Ok(value),
            Event::Comment(_) => {}
            _ => return Err(invalid("unexpected nested XML element in ASDM field")),
        }
    }
}

fn push_bounded(out: &mut String, chunk: &str, limit: usize, budget: &mut Budget) -> Result<()> {
    let next = out.len().saturating_add(chunk.len());
    if next > limit {
        budget.charge(next)?;
    }
    out.push_str(chunk);
    Ok(())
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

fn ensure_no_trailing(tokens: &Tokens<'_>, name: &str) -> Result<()> {
    if !tokens.0.trim().is_empty() {
        return Err(invalid(format!("asis field {name} has trailing elements")));
    }
    Ok(())
}

fn decode_xml_field(
    field: &FieldSpec<'_>,
    text: &str,
    start_duration: bool,
    budget: &mut Budget,
) -> Result<Option<Value>> {
    let text = text.trim();
    if field.wire == WireKind::TimeInterval && field.asdm_rank == 0 {
        let mut tokens = Tokens(text);
        let first = parse_num::<i64>(field.name, tokens.next()?)?;
        let dur = parse_num::<i64>(field.name, tokens.next()?)?;
        ensure_no_trailing(&tokens, field.name)?;
        budget.charge(16)?;
        let pair = interval_to_seconds(first, dur, start_duration);
        let arr = ArrayD::from_shape_vec(IxDyn(&[2]), pair.to_vec()).map_err(storage)?;
        return Ok(Some(Value::Array(ArrayValue::Float64(arr))));
    }
    if field.asdm_rank == 0 {
        use ScalarValue as S;
        let scalar = match field.wire {
            WireKind::String | WireKind::EntityRef => {
                budget.charge(text.len())?;
                S::String(text.to_owned())
            }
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
                ensure_no_trailing(&tokens, field.name)?;
                let formatted = format!("{re} {im}");
                budget.charge(formatted.capacity())?;
                S::String(formatted)
            }
            WireKind::TimeInterval => unreachable!(),
        };
        return Ok(Some(Value::Scalar(scalar)));
    }
    decode_xml_array(field, text, start_duration, budget)
}

fn decode_xml_array(
    field: &FieldSpec<'_>,
    text: &str,
    start_duration: bool,
    budget: &mut Budget,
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
        ensure_no_trailing(&tokens, field.name)?;
        return Ok(None);
    }
    let tokens_per_elem = match field.wire {
        WireKind::TimeInterval | WireKind::ComplexAsString => 2,
        _ => 1,
    };
    let tokens_needed = count
        .checked_mul(tokens_per_elem)
        .ok_or_else(|| invalid(format!("asis field {} shape overflow", field.name)))?;
    let max_tokens = tokens.0.trim().len().saturating_add(1) / 2;
    if tokens_needed > max_tokens {
        return Err(invalid("missing element in ASDM XML array"));
    }
    let array = match field.wire {
        WireKind::String | WireKind::EntityRef => {
            budget.charge_mul(count, size_of::<String>())?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                let s = tokens.next()?.to_owned();
                budget.charge(s.capacity())?;
                vals.push(s);
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Bool => {
            budget.charge_mul(count, 1)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_bool(field.name, tokens.next()?)?);
            }
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int32 => {
            budget.charge_mul(count, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_num::<i32>(field.name, tokens.next()?)?);
            }
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Int64AsInt32 => {
            budget.charge_mul(count, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_num::<i64>(field.name, tokens.next()?)? as i32);
            }
            ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float32 => {
            budget.charge_mul(count, 4)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_num::<f32>(field.name, tokens.next()?)?);
            }
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::Float64 => {
            budget.charge_mul(count, 8)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_num::<f64>(field.name, tokens.next()?)?);
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeNs => {
            budget.charge_mul(count, 8)?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                vals.push(parse_num::<i64>(field.name, tokens.next()?)? as f64 / 1e9);
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::TimeInterval => {
            budget.charge_mul(count, 16)?;
            shape.push(2);
            let mut vals = try_vec(tokens_needed)?;
            for _ in 0..count {
                let first = parse_num::<i64>(field.name, tokens.next()?)?;
                let dur = parse_num::<i64>(field.name, tokens.next()?)?;
                vals.extend_from_slice(&interval_to_seconds(first, dur, start_duration));
            }
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
        WireKind::ComplexAsString => {
            budget.charge_mul(count, size_of::<String>())?;
            let mut vals = try_vec(count)?;
            for _ in 0..count {
                let re: f64 = parse_num(field.name, tokens.next()?)?;
                let im: f64 = parse_num(field.name, tokens.next()?)?;
                let formatted = format!("{re} {im}");
                budget.charge(formatted.capacity())?;
                vals.push(formatted);
            }
            ArrayValue::String(ArrayD::from_shape_vec(IxDyn(&shape), vals).map_err(storage)?)
        }
    };
    ensure_no_trailing(&tokens, field.name)?;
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

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::asdm_import::asis::select_tables;
    use casa_observation::ObservationError;

    #[test]
    fn xml_array_oom_bomb_and_time_interval_overflow_are_rejected_without_allocation() {
        let f64_field = FieldSpec {
            name: "chanFreq",
            wire: WireKind::Float64,
            asdm_rank: 1,
            optional: false,
        };
        let mut budget = Budget::new(1 << 30);
        let err =
            decode_xml_array(&f64_field, "1 1000000000000 1.0", false, &mut budget).unwrap_err();
        assert!(err.to_string().contains("missing element"), "{err}");

        let interval_field = FieldSpec {
            name: "sampledTimeInterval",
            wire: WireKind::TimeInterval,
            asdm_rank: 1,
            optional: true,
        };
        let err = decode_xml_array(
            &interval_field,
            "1 9223372036854775808 0 0",
            false,
            &mut budget,
        )
        .unwrap_err();
        assert!(err.to_string().contains("shape overflow"), "{err}");
    }

    #[test]
    fn rejects_duplicate_fields_trailing_tokens_trailing_elements_and_budget_exceeded() {
        let dir = tempfile::tempdir().unwrap();
        let spec = select_tables("Receiver").unwrap().pop().unwrap();
        let path = dir.path().join("Receiver.xml");

        // Duplicate field inside row
        fs::write(
            &path,
            "<ReceiverTable><row><name>A</name><name>B</name></row></ReceiverTable>",
        )
        .unwrap();
        assert!(read_xml_table(&path, &spec, &mut Budget::new(1 << 20)).is_err());

        // Trailing token on scalar TimeInterval
        fs::write(
            &path,
            "<ReceiverTable><row><timeInterval>100 200 300</timeInterval></row></ReceiverTable>",
        )
        .unwrap();
        assert!(read_xml_table(&path, &spec, &mut Budget::new(1 << 20)).is_err());

        // Trailing token on empty count==0 array
        fs::write(
            &path,
            "<ReceiverTable><row><freqLO>1 0 999.0</freqLO></row></ReceiverTable>",
        )
        .unwrap();
        assert!(read_xml_table(&path, &spec, &mut Budget::new(1 << 20)).is_err());

        // Trailing element after root close
        fs::write(&path, "<ReceiverTable/><junk/>").unwrap();
        assert!(read_xml_table(&path, &spec, &mut Budget::new(1 << 20)).is_err());

        // Budget enforcement on XML table
        fs::write(
            &path,
            "<ReceiverTable><row><name>WVR</name></row></ReceiverTable>",
        )
        .unwrap();
        assert!(matches!(
            read_xml_table(&path, &spec, &mut Budget::new(16)),
            Err(ObservationError::OverBudget { .. })
        ));
    }
}
