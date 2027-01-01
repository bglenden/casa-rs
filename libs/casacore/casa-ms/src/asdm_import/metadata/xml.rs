// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::Path;
use std::str::FromStr;

use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::{MetadataError, Result, invalid, unsupported};

pub(super) struct XmlTable {
    pub rows: Vec<Row>,
    pub version: Option<String>,
}

fn schema_version(e: &BytesStart<'_>) -> Result<Option<String>> {
    let mut version = None;
    for attr in e.attributes() {
        let attr = attr.map_err(|e| invalid(e.to_string()))?;
        if attr.key.local_name().as_ref() == "schemaVersion" {
            version = Some(attr.normalized_value(XmlVersion::Implicit1_0)?.into_owned());
        }
    }
    Ok(version)
}

pub(super) fn table(root: &Path, name: &str) -> Result<XmlTable> {
    let file = File::open(root.join(format!("{name}.xml")))?;
    if !file.metadata()?.is_file() {
        return Err(invalid(format!("{name}.xml is not a regular file")));
    }
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
    let mut skip_buf = Vec::new();
    let tag = if name == "ASDM" { "Table" } else { "row" };
    let root_tag = if name == "ASDM" {
        name.to_string()
    } else {
        format!("{name}Table")
    };
    let mut rows = Vec::new();
    let mut version = None;
    let mut opened = false;
    let mut closed = false;
    let mut row: Option<Row> = None;
    loop {
        buffer.clear();
        match reader.read_event_into(&mut buffer)? {
            Event::Start(e) if !opened => {
                if e.local_name().as_ref() != root_tag {
                    return Err(invalid(format!("expected {root_tag}")));
                }
                version = schema_version(&e)?;
                opened = true;
            }
            Event::Empty(e) if !opened => {
                if e.local_name().as_ref() != root_tag {
                    return Err(invalid(format!("expected {root_tag}")));
                }
                version = schema_version(&e)?;
                opened = true;
                closed = true;
            }
            Event::Start(e) | Event::Empty(e)
                if opened
                    && !closed
                    && row.is_none()
                    && matches!(
                        e.local_name().as_ref(),
                        "BulkStoreRef" | "startTimeDurationInXML" | "startTimeDurationInBin"
                    ) =>
            {
                return Err(unsupported(format!("{name} {}", e.local_name().as_ref())));
            }
            Event::Start(e)
                if opened && !closed && row.is_none() && e.local_name().as_ref() == tag =>
            {
                row = Some(Row {
                    table: name.to_string(),
                    fields: BTreeMap::new(),
                });
            }
            Event::Empty(e)
                if opened && !closed && row.is_none() && e.local_name().as_ref() == tag =>
            {
                rows.push(Row {
                    table: name.to_string(),
                    fields: BTreeMap::new(),
                });
            }
            Event::Start(e) if row.is_some() => {
                let key = e.local_name().into_inner().to_owned();
                let text = crate::asdm_table::read_field(&mut reader, &mut buffer)?;
                row.as_mut().unwrap().insert(key, text.trim().to_string())?;
            }
            Event::Empty(e) if row.is_some() => {
                row.as_mut()
                    .unwrap()
                    .insert(e.local_name().into_inner().to_owned(), String::new())?;
            }
            Event::Start(e) if opened && !closed => {
                let key = e.name().into_inner().to_owned();
                skip_buf.clear();
                reader.read_to_end_into(quick_xml::name::QName(&key), &mut skip_buf)?;
            }
            Event::Empty(_) if opened && !closed => {}
            Event::End(e) if !closed && e.local_name().as_ref() == tag => {
                rows.push(row.take().ok_or_else(|| invalid("unexpected row end"))?)
            }
            Event::End(e) if !closed && row.is_none() && e.local_name().as_ref() == root_tag => {
                closed = true
            }
            Event::Eof if closed => return Ok(XmlTable { rows, version }),
            Event::Eof => return Err(invalid(format!("truncated {name} XML"))),
            Event::DocType(_) => return Err(unsupported("XML DTD")),
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) => {}
            Event::Text(text) if text.as_ref().trim_ascii().is_empty() => {}
            Event::Start(_)
            | Event::End(_)
            | Event::Empty(_)
            | Event::Text(_)
            | Event::CData(_)
            | Event::GeneralRef(_) => {
                return Err(invalid(format!("unexpected element in {name}")));
            }
        }
    }
}

/// Older manifests can omit a supplemental table, including a present Flag.xml.
pub(super) fn supplemental_rows(
    root: &Path,
    name: &str,
    expected: Option<usize>,
) -> Result<Vec<Row>> {
    let rows = match table(root, name) {
        Ok(table) => table.rows,
        Err(MetadataError::Io(error)) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error),
    };
    if let Some(expected) = expected
        && rows.len() != expected
    {
        return Err(invalid(format!(
            "{name}.xml contains {} rows, ASDM.xml declares {expected}",
            rows.len()
        )));
    }
    Ok(rows)
}

struct Tokens<'a>(&'a str);

impl<'a> Tokens<'a> {
    fn next_word(&mut self) -> Option<&'a str> {
        let rest = self.0.trim_start();
        if rest.is_empty() {
            self.0 = rest;
            return None;
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let (token, remainder) = rest.split_at(end);
        self.0 = remainder;
        Some(token)
    }

    fn next_element(&mut self) -> std::result::Result<Option<&'a str>, &'static str> {
        let rest = self.0.trim_start();
        if rest.is_empty() {
            self.0 = rest;
            return Ok(None);
        }
        if let Some(quoted) = rest.strip_prefix('"') {
            let (token, remainder) = quoted
                .split_once('"')
                .ok_or("unclosed quoted array element")?;
            if !remainder.is_empty() && !remainder.starts_with(char::is_whitespace) {
                return Err("unexpected character after closing quote");
            }
            self.0 = remainder;
            return Ok(Some(token));
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let (token, remainder) = rest.split_at(end);
        self.0 = remainder;
        Ok(Some(token))
    }

    fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

#[derive(Debug)]
pub(super) struct Row {
    pub table: String,
    fields: BTreeMap<String, String>,
}
impl Row {
    fn insert(&mut self, key: String, text: String) -> Result<()> {
        if self.fields.insert(key.clone(), text).is_some() {
            return Err(self.err(&key, "duplicate"));
        }
        Ok(())
    }
    pub fn err(&self, key: &str, why: &str) -> MetadataError {
        invalid(format!("{}.{}: {why}", self.table, key))
    }
    pub fn get(&self, key: &str) -> Result<&str> {
        self.opt(key).ok_or_else(|| self.err(key, "missing"))
    }
    pub fn opt(&self, key: &str) -> Option<&str> {
        self.fields.get(key).map(String::as_str)
    }
    pub fn entity(&self, key: &str) -> Result<&str> {
        self.get(key)?
            .split_ascii_whitespace()
            .next()
            .ok_or_else(|| self.err(key, "empty EntityRef"))
    }
    pub fn num<T: FromStr>(&self, key: &str) -> Result<T> {
        self.get(key)?
            .parse()
            .map_err(|_| self.err(key, "invalid scalar"))
    }
    pub fn optional<T: FromStr>(&self, key: &str) -> Result<Option<T>> {
        self.opt(key).map(|_| self.num(key)).transpose()
    }
    pub fn flag(&self, key: &str) -> Result<bool> {
        match self.get(key)? {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(self.err(key, "invalid boolean")),
        }
    }
    pub fn optional_flag(&self, key: &str) -> Result<Option<bool>> {
        self.opt(key).map(|_| self.flag(key)).transpose()
    }
    pub fn id(&self, key: &str, kind: &str) -> Result<usize> {
        tag_id(self.get(key)?, kind)
    }
    pub fn arr<T: FromStr>(&self, key: &str, shape: &[usize]) -> Result<Vec<T>> {
        self.array(key, shape, 1)
    }
    pub fn array<T: FromStr>(&self, key: &str, shape: &[usize], lanes: usize) -> Result<Vec<T>> {
        let mut tokens = Tokens(self.get(key)?);
        let mut dim = || {
            tokens
                .next_word()
                .and_then(|x| x.parse::<usize>().ok())
                .ok_or_else(|| self.err(key, "invalid dimensions"))
        };
        if dim()? != shape.len() {
            return Err(self.err(key, "unexpected rank"));
        }
        let mut count = lanes;
        for &required in shape {
            let extent = dim()?;
            if required != usize::MAX && extent != required {
                return Err(self.err(key, "unexpected shape"));
            }
            count = count
                .checked_mul(extent)
                .ok_or_else(|| self.err(key, "shape overflow"))?;
        }
        let max_elements = tokens.0.trim().len().saturating_add(1) / 2;
        if count > max_elements {
            return Err(self.err(key, "wrong element count"));
        }
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let token = tokens
                .next_element()
                .map_err(|why| self.err(key, why))?
                .ok_or_else(|| self.err(key, "wrong element count"))?;
            values.push(
                token
                    .parse()
                    .map_err(|_| self.err(key, "invalid array element"))?,
            );
        }
        if !tokens.is_empty() {
            return Err(self.err(key, "wrong element count"));
        }
        Ok(values)
    }
    pub fn vec<T: FromStr>(&self, key: &str) -> Result<Vec<T>> {
        self.arr(key, &[usize::MAX])
    }
    pub fn tags(&self, key: &str, kind: &str) -> Result<Vec<usize>> {
        self.vec::<String>(key)?
            .iter()
            .map(|word| tag_id(word, kind))
            .collect()
    }
    pub fn point<const N: usize>(&self, key: &str, shape: &[usize]) -> Result<[f64; N]> {
        let point: [f64; N] = self
            .arr(key, shape)?
            .try_into()
            .map_err(|_| self.err(key, "wrong point size"))?;
        if !point.iter().all(|x| x.is_finite()) {
            return Err(self.err(key, "non-finite coordinate"));
        }
        Ok(point)
    }
    pub fn interval(&self) -> Result<Interval> {
        let mut words = self.get("timeInterval")?.split_ascii_whitespace();
        let parse = |raw: Option<&str>| -> Result<i64> {
            let token =
                raw.ok_or_else(|| self.err("timeInterval", "expected midpoint and duration"))?;
            token
                .parse()
                .map_err(|_| self.err("timeInterval", "invalid nanoseconds"))
        };
        let mid = parse(words.next())?;
        let duration = parse(words.next())?;
        if words.next().is_some() || duration < 0 {
            return Err(self.err("timeInterval", "expected midpoint and duration"));
        }
        Ok(Interval { mid, duration })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Interval {
    pub mid: i64,
    pub duration: i64,
}
impl Interval {
    pub fn bounds(self) -> (i128, i128) {
        let start = i128::from(self.mid) - i128::from(self.duration / 2);
        (start, start + i128::from(self.duration))
    }
    pub fn selected(self, scans: &[(i64, i64)]) -> bool {
        let (a, b) = self.bounds();
        scans
            .iter()
            .any(|&(c, d)| a.max(i128::from(c)) < b.min(i128::from(d)))
    }
    pub fn time(self) -> f64 {
        self.bounds().0 as f64 / 1e9 + self.seconds() / 2.0
    }
    pub fn seconds(self) -> f64 {
        self.duration as f64 / 1e9
    }
}
pub(super) fn tag_id(tag: &str, kind: &str) -> Result<usize> {
    tag.strip_prefix(kind)
        .and_then(|x| x.strip_prefix('_'))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid(format!("invalid {kind} reference {tag}")))
}
pub(super) fn keyed(root: &Path, kind: &str, key: &str) -> Result<BTreeMap<usize, Row>> {
    let mut result = BTreeMap::new();
    for row in table(root, kind)?.rows {
        let id = row.id(key, kind)?;
        if result.insert(id, row).is_some() {
            return Err(invalid(format!("duplicate {kind}_{id}")));
        }
    }
    Ok(result)
}
pub(super) fn lookup<'a, T>(rows: &'a BTreeMap<usize, T>, kind: &str, id: usize) -> Result<&'a T> {
    rows.get(&id)
        .ok_or_else(|| invalid(format!("unresolved {kind}_{id}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn array_decodes_quoted_strings_and_rejects_malformed_quotes_or_oom_dims() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("Source.xml"),
            "<SourceTable><row>\
             <transition>1 3 \"CO J=1-0\" \"\" HCN</transition>\
             <glued>1 1 \"CO\"extra</glued>\
             <unclosed>1 1 \"CO</unclosed>\
             <huge>1 1000000000 1.0</huge>\
             <b1>1</b1><b0>0</b0><bt>true</bt><bf>false</bf><bbad>yes</bbad>\
             </row></SourceTable>",
        )
        .unwrap();
        let row = &table(tmp.path(), "Source").unwrap().rows[0];
        assert_eq!(
            row.arr::<String>("transition", &[3]).unwrap(),
            vec!["CO J=1-0", "", "HCN"]
        );
        assert!(row.arr::<String>("glued", &[1]).is_err());
        assert!(row.arr::<String>("unclosed", &[1]).is_err());
        assert!(row.arr::<f64>("huge", &[1_000_000_000]).is_err());
        assert!(row.flag("b1").unwrap());
        assert!(!row.flag("b0").unwrap());
        assert!(row.flag("bt").unwrap());
        assert!(!row.flag("bf").unwrap());
        assert!(row.flag("bbad").is_err());
    }

    #[test]
    fn xml_table_handles_self_closing_roots_and_rejects_trailing_content() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("Flag.xml"),
            "<FlagTable schemaVersion=\"3\"/>",
        )
        .unwrap();
        let empty = table(tmp.path(), "Flag").unwrap();
        assert!(empty.rows.is_empty());
        assert_eq!(empty.version.as_deref(), Some("3"));

        fs::write(tmp.path().join("Flag.xml"), "<FlagTable><row/></FlagTable>").unwrap();
        assert_eq!(table(tmp.path(), "Flag").unwrap().rows.len(), 1);

        fs::write(
            tmp.path().join("Flag.xml"),
            "<FlagTable></FlagTable><extra/>",
        )
        .unwrap();
        assert!(table(tmp.path(), "Flag").is_err());

        fs::write(
            tmp.path().join("Flag.xml"),
            "<FlagTable></FlagTable>trailing",
        )
        .unwrap();
        assert!(table(tmp.path(), "Flag").is_err());

        fs::write(tmp.path().join("Flag.xml"), "<BulkStoreRef/>").unwrap();
        assert!(matches!(
            table(tmp.path(), "Flag"),
            Err(MetadataError::Invalid(_))
        ));
    }
}
