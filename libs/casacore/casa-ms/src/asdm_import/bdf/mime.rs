// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

use super::xml::{Node, root};
use super::{
    BdfEncoding, BdfError, BdfHeader, BdfIntegration, Extent, Result, add, invalid, mul,
    unsupported,
};
use crate::asdm_import::metadata::{CorrelationMode, ProcessorKind};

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
        if !fields
            .next()
            .is_some_and(|media| media.eq_ignore_ascii_case(mime_type))
        {
            return Err(invalid(format!("expected {mime_type}")));
        }
        let name = fields
            .filter_map(|f| f.split_once('='))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("boundary"))
            .map(|(_, v)| v.trim().trim_matches('"').trim_matches('\''))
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

    fn part_any(&mut self, allowed: &[&str]) -> Result<String> {
        let (headers, pending) = self.headers()?;
        let media = field(&headers, "content-type")?
            .split(';')
            .next()
            .map(str::trim);
        if pending.is_some()
            || !media.is_some_and(|m| allowed.iter().any(|a| m.eq_ignore_ascii_case(a)))
        {
            return Err(invalid(format!(
                "expected {} MIME part",
                allowed.join(" or ")
            )));
        }
        if let Some(encoding) = headers.get("content-transfer-encoding")
            && !matches!(encoding.to_ascii_lowercase().as_str(), "8bit" | "binary")
        {
            return Err(unsupported(format!("MIME transfer encoding {encoding}")));
        }
        Ok(field(&headers, "content-location")?.to_owned())
    }

    fn xml(&mut self, boundary: &Boundary, doc: &str) -> Result<(String, Node)> {
        let location = self.part_any(&["text/xml"])?;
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

    fn read_subset_parts(
        &mut self,
        boundary: &Boundary,
        header: &BdfHeader,
        subset: &Node,
        path: &str,
        encoding: BdfEncoding,
    ) -> Result<(Option<Extent>, Option<Extent>, Option<Extent>)> {
        let mut pending = BTreeMap::new();
        for node in &subset.children {
            if matches!(node.name.as_str(), "schedulePeriodTime" | "dataStruct") {
                continue;
            }
            // ALMA packed WVR subsets list an unreferenced actualDurations tag
            // absent from <dataStruct> and the MIME payload; skip it like SDMBinData.
            let size = match header.part_size(&node.name) {
                Ok(size) => size,
                Err(_)
                    if header.processor_kind == ProcessorKind::Radiometer
                        && node.name == "actualDurations" =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            let width = match node.name.as_str() {
                "crossData" => encoding.unit_bytes() / 2,
                "autoData" | "flags" => 4,
                "actualTimes" | "actualDurations" => 8,
                other => return Err(unsupported(other)),
            };
            let normalized_href = node.attr("href")?.replace("//", "/");
            if normalized_href != format!("{path}{}.bin", node.name)
                || pending
                    .insert(normalized_href, (node.name.as_str(), mul(size, width)?))
                    .is_some()
            {
                return Err(invalid("duplicate or incorrectly bound subset attachment"));
            }
        }
        let mut cross = None;
        let mut auto = None;
        let mut flags = None;
        loop {
            let name = self.part_any(&["application/octet-stream", "binary/octet-stream"])?;
            let normalized = name.replace("//", "/");
            let (kind, bytes) = pending
                .remove(normalized.as_str())
                .ok_or_else(|| invalid(format!("unreferenced MIME attachment {name}")))?;
            let extent = self.extent(bytes)?;
            match kind {
                "crossData" => cross = Some(extent),
                "autoData" => auto = Some(extent),
                "flags" => flags = Some(extent),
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
        Ok((cross, auto, flags))
    }

    fn integration(&mut self, header: &BdfHeader, read_flags: bool) -> Result<BdfIntegration> {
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
        let expected_ref = header.id.as_deref().unwrap_or("true");
        if ids.next().is_some()
            || location != format!("{path}desc.xml")
            || subset.child("dataStruct")?.attr("ref")? != expected_ref
        {
            return Err(invalid(
                "subset descriptor location or main-header association",
            ));
        }
        let (time_ns, interval_ns) = parse_schedule_time(&subset)?;
        let encoding = match header.correlation_mode {
            CorrelationMode::CrossAndAuto => match subset.child("crossData")?.attr("type")? {
                "INT16_TYPE" => BdfEncoding::CrossShort,
                "INT32_TYPE" => BdfEncoding::CrossInt,
                "FLOAT32_TYPE" => BdfEncoding::CrossFloat,
                other => return Err(unsupported(format!("crossData encoding {other}"))),
            },
            CorrelationMode::AutoOnly => BdfEncoding::Auto,
        };
        subset.child("autoData")?;
        let (cross, auto, flags) =
            self.read_subset_parts(&boundary, header, &subset, path, encoding)?;
        let auto = auto.ok_or_else(|| invalid("missing autoData.bin"))?;
        if header.correlation_mode == CorrelationMode::CrossAndAuto && cross.is_none() {
            return Err(invalid("missing crossData.bin"));
        }
        let mut payload_bytes = add(auto.bytes, cross.map_or(0, |e| e.bytes))?;
        if read_flags && let Some(flag_ext) = flags {
            payload_bytes = add(payload_bytes, flag_ext.bytes)?;
        }
        Ok(BdfIntegration {
            subset: (integration, subintegration),
            time_ns,
            interval_ns,
            encoding,
            payload_bytes,
            auto,
            cross,
            flags,
        })
    }

    fn packed_integrations(
        &mut self,
        header: &BdfHeader,
        num_time: usize,
        read_flags: bool,
    ) -> Result<Vec<BdfIntegration>> {
        let boundary = self.begin_container("multipart/related")?;
        let (location, subset) = self.xml(&boundary, "sdmDataSubsetHeader")?;
        let path = subset.attr("projectPath")?;
        let expected_ref = header.id.as_deref().unwrap_or("true");
        if path != header.project_path
            || location != format!("{path}desc.xml")
            || subset.child("dataStruct")?.attr("ref")? != expected_ref
        {
            return Err(invalid(
                "packed subset descriptor location or main-header association",
            ));
        }
        let (time_ns, obs_duration_ns) = parse_schedule_time(&subset)?;
        let delta_ns = obs_duration_ns / num_time as i64;
        if delta_ns <= 0 {
            return Err(invalid("non-positive packed integration interval"));
        }
        let start_ns = time_ns - obs_duration_ns / 2 + delta_ns / 2;
        subset.child("autoData")?;
        let (cross, auto, flags) =
            self.read_subset_parts(&boundary, header, &subset, path, BdfEncoding::Auto)?;
        if cross.is_some() {
            return Err(invalid("unexpected crossData.bin in packed RADIOMETER BDF"));
        }
        let auto = auto.ok_or_else(|| invalid("missing autoData.bin"))?;
        if !auto.bytes.is_multiple_of(num_time) {
            return Err(invalid("packed autoData size not divisible by numTime"));
        }
        let auto_step = auto.bytes / num_time;
        let flag_step = match flags {
            Some(flag_ext) => {
                if !flag_ext.bytes.is_multiple_of(num_time) {
                    return Err(invalid("packed flags size not divisible by numTime"));
                }
                Some((flag_ext.start, flag_ext.bytes / num_time))
            }
            None => None,
        };
        let mut out = Vec::with_capacity(num_time);
        for t in 0..num_time {
            let auto_slice = Extent {
                start: auto.start + (t * auto_step) as u64,
                bytes: auto_step,
            };
            let flag_slice = flag_step.map(|(base, step)| Extent {
                start: base + (t * step) as u64,
                bytes: step,
            });
            let mut payload_bytes = auto_slice.bytes;
            if read_flags && let Some(flag_ext) = flag_slice {
                payload_bytes = add(payload_bytes, flag_ext.bytes)?;
            }
            out.push(BdfIntegration {
                subset: (t as u32 + 1, 0),
                time_ns: start_ns + t as i64 * delta_ns,
                interval_ns: delta_ns,
                encoding: BdfEncoding::Auto,
                payload_bytes,
                auto: auto_slice,
                cross: None,
                flags: flag_slice,
            });
        }
        Ok(out)
    }
}

fn parse_schedule_time(subset: &Node) -> Result<(i64, i64)> {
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
    Ok((time_ns, interval_ns))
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
    read_flags: bool,
) -> Result<(BdfHeader, Vec<BdfIntegration>)> {
    let mut r = Mime {
        file: BufReader::new(file),
        end,
    };
    let outer = r.begin_container("multipart/mixed")?;
    let (location, root) = r.xml(&outer, "sdmDataHeader")?;
    let header = BdfHeader::parse(root)?;
    let expected_radiometer_loc = format!("{}desc.xml", header.project_path);
    if location != "sdmDataHeader.xml"
        && !(header.processor_kind == ProcessorKind::Radiometer
            && location == expected_radiometer_loc)
    {
        return Err(invalid("unexpected main-header location"));
    }
    let base = add(add(base_bytes, header.heap_bytes())?, header.max_cell_bytes)?;
    let mut integrations = if let Some(num_time) = header.packed_times {
        let entries = r.packed_integrations(&header, num_time, read_flags)?;
        let largest_raw = entries.iter().map(|e| e.payload_bytes).max().unwrap_or(0);
        let required = add(
            add(base, largest_raw)?,
            mul(entries.capacity(), size_of::<BdfIntegration>())?,
        )?;
        if required > budget {
            return Err(BdfError::Budget { required, budget });
        }
        let line = r.line(1024)?;
        if line != outer.close {
            return Err(invalid("packed BDF must contain a single data subset"));
        }
        entries
    } else {
        let mut entries = Vec::new();
        let mut largest_raw = 0;
        loop {
            let entry = r.integration(&header, read_flags)?;
            largest_raw = largest_raw.max(entry.payload_bytes);
            let fixed = add(base, largest_raw)?;
            let count = add(entries.len(), 1)?;
            let required = add(
                fixed,
                mul(count.max(entries.capacity()), size_of::<BdfIntegration>())?,
            )?;
            if required > budget {
                return Err(BdfError::Budget { required, budget });
            }
            if count > entries.capacity() {
                let max_count = (budget - fixed) / size_of::<BdfIntegration>();
                let grow_to = count
                    .max(entries.capacity().saturating_mul(2))
                    .min(max_count);
                entries
                    .try_reserve_exact(grow_to - entries.len())
                    .map_err(invalid)?;
            }
            entries.push(entry);
            let line = r.line(1024)?;
            if line == outer.close {
                break;
            }
            if line != outer.next {
                return Err(invalid("invalid integration delimiter"));
            }
        }
        entries
    };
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
    integrations.sort_unstable_by_key(|entry| {
        entry
            .auto
            .start
            .min(entry.cross.map_or(u64::MAX, |e| e.start))
    });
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
