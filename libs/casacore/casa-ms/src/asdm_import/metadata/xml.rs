// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::Path;
use std::str::FromStr;

use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};

use super::{MetadataError, Result, invalid, unsupported};

pub(super) struct XmlTable {
    pub rows: Vec<Row>,
    pub version: Option<String>,
}

pub(super) fn table(root: &Path, name: &str) -> Result<XmlTable> {
    let file = File::open(root.join(format!("{name}.xml")))?;
    let mut reader = Reader::from_reader(BufReader::new(file));
    let mut buffer = Vec::new();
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
                for attr in e.attributes() {
                    let attr = attr.map_err(|e| invalid(e.to_string()))?;
                    if attr.key.local_name().as_ref() == "schemaVersion" {
                        version =
                            Some(attr.normalized_value(XmlVersion::Implicit1_0)?.into_owned());
                    }
                }
                opened = true;
            }
            Event::Start(e) | Event::Empty(e)
                if row.is_none()
                    && matches!(
                        e.local_name().as_ref(),
                        "BulkStoreRef" | "startTimeDurationInXML" | "startTimeDurationInBin"
                    ) =>
            {
                return Err(unsupported(format!("{name} {}", e.local_name().as_ref())));
            }
            Event::Start(e) if row.is_none() && e.local_name().as_ref() == tag && !closed => {
                row = Some(Row {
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
            Event::Start(e) if !closed => {
                let key = e.name().into_inner().to_owned();
                reader.read_to_end_into(quick_xml::name::QName(&key), &mut Vec::new())?;
            }
            Event::End(e) if e.local_name().as_ref() == tag => {
                rows.push(row.take().ok_or_else(|| invalid("unexpected row end"))?)
            }
            Event::End(e) if e.local_name().as_ref() == root_tag => closed = true,
            Event::Eof if closed => return Ok(XmlTable { rows, version }),
            Event::Eof => return Err(invalid(format!("truncated {name} XML"))),
            Event::DocType(_) => return Err(unsupported("XML DTD")),
            Event::Start(_) | Event::End(_) => {
                return Err(invalid(format!("unexpected element in {name}")));
            }
            _ => {}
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
    pub fn id(&self, key: &str, kind: &str) -> Result<usize> {
        tag_id(self.get(key)?, kind)
    }
    pub fn arr<T: FromStr>(&self, key: &str, shape: &[usize]) -> Result<Vec<T>> {
        self.array(key, shape, 1)
    }
    pub fn array<T: FromStr>(&self, key: &str, shape: &[usize], lanes: usize) -> Result<Vec<T>> {
        let mut words = self.get(key)?.split_ascii_whitespace();
        let mut dim = || {
            words
                .next()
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
        let values: Vec<T> = words
            .map(|w| {
                w.parse()
                    .map_err(|_| self.err(key, "invalid array element"))
            })
            .collect::<Result<_>>()?;
        if values.len() != count {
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
        let intervals = self
            .get("timeInterval")?
            .split_ascii_whitespace()
            .map(str::parse::<i64>)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| self.err("timeInterval", "invalid nanoseconds"))?;
        match intervals.as_slice() {
            [mid, duration] if *duration >= 0 => Ok(Interval {
                mid: *mid,
                duration: *duration,
            }),
            _ => Err(self.err("timeInterval", "expected midpoint and duration")),
        }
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
