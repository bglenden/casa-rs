// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

use super::xml::{Node, root};
use super::{
    BdfEncoding, BdfError, BdfHeader, BdfIntegration, Extent, Result, add, invalid, mul,
    unsupported,
};

// The admitted XML describes dimensions and locations, never embedded visibility data.
const MAX_HEADER_BYTES: usize = 1024 * 1024;

struct Mime {
    file: BufReader<File>,
    end: u64,
}

/// A multipart container. Delimiters are recognized only between MIME parts.
struct Boundary {
    next: String,
    close: String,
}

type Headers = BTreeMap<String, String>;

impl Boundary {
    fn from_headers(headers: &Headers, mime_type: &str) -> Result<Self> {
        let mut fields = field(headers, "content-type")?.split(';').map(str::trim);
        if fields.next() != Some(mime_type) {
            return Err(invalid(format!("expected {mime_type}")));
        }
        let name = fields
            .filter_map(|f| f.split_once('='))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("boundary"))
            .map(|(_, v)| v.trim().trim_matches('"'))
            .filter(|s| !s.is_empty() && s.len() <= 70 && s.is_ascii())
            .ok_or_else(|| invalid("missing or invalid MIME boundary"))?;
        Ok(Self {
            next: format!("--{name}"),
            close: format!("--{name}--"),
        })
    }
}

fn field<'a>(headers: &'a Headers, name: &str) -> Result<&'a str> {
    headers
        .get(name)
        .map(String::as_str)
        .ok_or_else(|| invalid(format!("missing MIME header {name}")))
}

impl Mime {
    fn line(&mut self, limit: usize) -> Result<String> {
        let mut line = Vec::new();
        (&mut self.file)
            .take(limit as u64 + 1)
            .read_until(b'\n', &mut line)?;
        if line.len() > limit || line.last() != Some(&b'\n') {
            return Err(invalid("oversized or truncated MIME line"));
        }
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        String::from_utf8(line).map_err(invalid)
    }

    fn headers(&mut self) -> Result<(Headers, Option<String>)> {
        let mut headers = Headers::new();
        let mut remaining = MAX_HEADER_BYTES;
        loop {
            let line = self.line(remaining)?;
            remaining = remaining.saturating_sub(line.len() + 1);
            if line.is_empty() {
                return Ok((headers, None));
            }
            // The ALMA nested multipart omits the blank header terminator.
            if line.starts_with("--") {
                return Ok((headers, Some(line)));
            }
            let (key, value) = line
                .split_once(':')
                .ok_or_else(|| invalid("invalid MIME header"))?;
            if headers
                .insert(key.trim().to_ascii_lowercase(), value.trim().to_owned())
                .is_some()
            {
                return Err(invalid(format!("duplicate MIME header {key}")));
            }
        }
    }

    fn begin_container(&mut self, media: &str) -> Result<Boundary> {
        let (headers, pending) = self.headers()?;
        let boundary = Boundary::from_headers(&headers, media)?;
        let first = match pending {
            Some(line) => line,
            None => self.line(1024)?,
        };
        if first != boundary.next {
            return Err(invalid("missing initial MIME delimiter"));
        }
        Ok(boundary)
    }

    fn part(&mut self, media: &str) -> Result<String> {
        let (headers, pending) = self.headers()?;
        if pending.is_some()
            || field(&headers, "content-type")?
                .split(';')
                .next()
                .map(str::trim)
                != Some(media)
        {
            return Err(invalid(format!("expected {media} MIME part")));
        }
        if let Some(encoding) = headers.get("content-transfer-encoding")
            && !matches!(encoding.to_ascii_lowercase().as_str(), "8bit" | "binary")
        {
            return Err(unsupported(format!("MIME transfer encoding {encoding}")));
        }
        Ok(field(&headers, "content-location")?.to_owned())
    }

    fn xml(&mut self, boundary: &Boundary, doc: &str) -> Result<(String, Node)> {
        let location = self.part("text/xml")?;
        let mut bytes = Vec::new();
        loop {
            let remaining = MAX_HEADER_BYTES.saturating_sub(bytes.len());
            let line = self.line(remaining)?;
            if line == boundary.next {
                break;
            }
            bytes.extend(line.as_bytes());
            bytes.push(b'\n');
        }
        Ok((location, root(&bytes, doc)?))
    }

    fn extent(&mut self, bytes: usize) -> Result<Extent> {
        let start = self.file.stream_position()?;
        let end = start
            .checked_add(bytes as u64)
            .filter(|&n| n <= self.end)
            .ok_or_else(|| invalid("attachment extends past end of BDF"))?;
        self.file.seek(SeekFrom::Start(end))?;
        if !self.line(2)?.is_empty() {
            return Err(invalid("binary extent does not end at the MIME separator"));
        }
        Ok(Extent { start, bytes })
    }

    fn integration(&mut self, header: &BdfHeader) -> Result<BdfIntegration> {
        let boundary = self.begin_container("multipart/related")?;
        let (location, subset) = self.xml(&boundary, "sdmDataSubsetHeader")?;
        let path = subset.attr("projectPath")?;
        let mut ids = path
            .strip_prefix(&header.project_path)
            .and_then(|s| s.strip_suffix('/'))
            .ok_or_else(|| invalid("subset project path"))?
            .split('/');
        let integration = subset_id(ids.next().unwrap_or_default())?;
        let subintegration = ids.next().map(subset_id).transpose()?.unwrap_or(0);
        if ids.next().is_some()
            || location != format!("{path}desc.xml")
            || subset.child("dataStruct")?.attr("ref")? != header.id
        {
            return Err(invalid(
                "subset descriptor location or main-header association",
            ));
        }
        let times = subset.child("schedulePeriodTime")?;
        let time_ns = times.child("time")?.text.trim().parse().map_err(invalid)?;
        let interval_ns = times
            .child("interval")?
            .text
            .trim()
            .parse()
            .map_err(invalid)?;
        if interval_ns <= 0 {
            return Err(invalid("non-positive schedule interval"));
        }
        let encoding = match subset.child("crossData")?.attr("type")? {
            "INT16_TYPE" => BdfEncoding::CrossShort,
            "INT32_TYPE" => BdfEncoding::CrossInt,
            "FLOAT32_TYPE" => BdfEncoding::CrossFloat,
            other => return Err(unsupported(format!("crossData encoding {other}"))),
        };
        subset.child("autoData")?;
        let mut pending = BTreeMap::new();
        for node in &subset.children {
            if matches!(node.name.as_str(), "schedulePeriodTime" | "dataStruct") {
                continue;
            }
            let size = header.part_size(&node.name)?;
            let width = match node.name.as_str() {
                "crossData" => encoding.unit_bytes() / 2,
                "autoData" | "flags" => 4,
                "actualTimes" | "actualDurations" => 8,
                other => return Err(unsupported(other)),
            };
            let href = node.attr("href")?;
            if href != format!("{path}{}.bin", node.name)
                || pending
                    .insert(href, (&node.name, mul(size, width)?))
                    .is_some()
            {
                return Err(invalid("duplicate or incorrectly bound subset attachment"));
            }
        }
        let mut cross = None;
        let mut auto = None;
        loop {
            let name = self.part("application/octet-stream")?;
            let (kind, bytes) = pending
                .remove(name.as_str())
                .ok_or_else(|| invalid(format!("unreferenced MIME attachment {name}")))?;
            let extent = self.extent(bytes)?;
            match kind.as_str() {
                "crossData" => cross = Some(extent),
                "autoData" => auto = Some(extent),
                // CASA's eager profile with bdfflags=false reads the schedule
                // time/interval and ignores the optional per-bin attachment values.
                _ => {}
            }
            let line = self.line(1024)?;
            if line == boundary.close {
                break;
            }
            if line != boundary.next {
                return Err(invalid("invalid binary attachment delimiter"));
            }
        }
        if !pending.is_empty() {
            return Err(invalid("missing subset attachments"));
        }
        let auto = auto.ok_or_else(|| invalid("missing autoData.bin"))?;
        let cross = cross.ok_or_else(|| invalid("missing crossData.bin"))?;
        let payload_bytes = add(auto.bytes, cross.bytes)?;
        Ok(BdfIntegration {
            subset: (integration, subintegration),
            time_ns,
            interval_ns,
            encoding,
            payload_bytes,
            auto,
            cross,
        })
    }
}

fn subset_id(value: &str) -> Result<u32> {
    let id = value.parse().map_err(invalid)?;
    if id == 0 {
        return Err(invalid("zero integration or subintegration identifier"));
    }
    Ok(id)
}

pub(super) fn index(
    file: File,
    end: u64,
    base_bytes: usize,
    budget: usize,
) -> Result<(BdfHeader, Vec<BdfIntegration>)> {
    let mut r = Mime {
        file: BufReader::new(file),
        end,
    };
    let outer = r.begin_container("multipart/mixed")?;
    let (location, root) = r.xml(&outer, "sdmDataHeader")?;
    if location != "sdmDataHeader.xml" {
        return Err(invalid("unexpected main-header location"));
    }
    let header = BdfHeader::parse(root)?;
    let mut integrations = Vec::new();
    let base = add(add(base_bytes, header.heap_bytes())?, header.max_cell_bytes)?;
    let mut largest_raw = 0;
    loop {
        let entry = r.integration(&header)?;
        largest_raw = largest_raw.max(entry.payload_bytes);
        let fixed = add(base, largest_raw)?;
        let count = add(integrations.len(), 1)?;
        let required = add(
            fixed,
            mul(
                count.max(integrations.capacity()),
                size_of::<BdfIntegration>(),
            )?,
        )?;
        if required > budget {
            return Err(BdfError::Budget { required, budget });
        }
        if count > integrations.capacity() {
            let max_count = (budget - fixed) / size_of::<BdfIntegration>();
            let grow_to = count
                .max(integrations.capacity().saturating_mul(2))
                .min(max_count);
            integrations
                .try_reserve_exact(grow_to - integrations.len())
                .map_err(invalid)?;
        }
        integrations.push(entry);
        let line = r.line(1024)?;
        if line == outer.close {
            break;
        }
        if line != outer.next {
            return Err(invalid("invalid integration delimiter"));
        }
    }
    validate_subset_ids(&mut integrations)?;
    if r.file.stream_position()? != end {
        return Err(invalid("unexpected bytes after closing MIME boundary"));
    }
    Ok((header, integrations))
}

fn validate_subset_ids(integrations: &mut [BdfIntegration]) -> Result<()> {
    if integrations.is_sorted_by_key(|entry| entry.subset) {
        return reject_adjacent_duplicates(integrations);
    }
    // Preserve the attachment order for valid archives that list subsets
    // out of identifier order. Both sorts use the already admitted index.
    integrations.sort_unstable_by_key(|entry| entry.subset);
    reject_adjacent_duplicates(integrations)?;
    integrations.sort_unstable_by_key(|entry| entry.auto.start.min(entry.cross.start));
    Ok(())
}

fn reject_adjacent_duplicates(integrations: &[BdfIntegration]) -> Result<()> {
    if integrations
        .windows(2)
        .any(|pair| pair[0].subset == pair[1].subset)
    {
        return Err(invalid("duplicate BDF integration or subintegration"));
    }
    Ok(())
}
