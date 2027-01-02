// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parse ALMA/EVLA SDM `Flag.xml`, `Antenna.xml`, and `SpectralWindow.xml` into [`FlagCmdEntry`].

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;

use casa_core::quanta::format::{YMD, format_time};

use super::{FlagCmdEntry, FlagCmdParam};
use crate::flagging::FlaggingError;

/// Maximum XML file size admitted by [`parse_flag_xml`] (64 MiB).
const MAX_XML_BYTES: u64 = 64 * 1024 * 1024;
/// Maximum XML element nesting depth admitted by [`parse_flag_xml`].
const MAX_XML_DEPTH: usize = 64;

/// Parse online flags from SDM XML files under `sdm_dir`.
pub fn parse_flag_xml(
    sdm_dir: &Path,
    tbuff: [f64; 2],
    ants: &[String],
    reasons: &[String],
) -> Result<Vec<FlagCmdEntry>, FlaggingError> {
    if !tbuff[0].is_finite() || !tbuff[1].is_finite() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "tbuff values must be finite, got {tbuff:?}"
        )));
    }

    let flag_xml_path = sdm_dir.join("Flag.xml");
    let ant_xml_path = sdm_dir.join("Antenna.xml");
    let spw_xml_path = sdm_dir.join("SpectralWindow.xml");

    let flag_xml = read_bounded_xml(&flag_xml_path)?;
    let ant_xml = read_bounded_xml(&ant_xml_path)?;

    let mut ant_map = HashMap::new();
    for row in parse_xml_rows(&ant_xml, &ant_xml_path)? {
        if let (Some(id), Some(name)) = (row.get("antennaId"), row.get("name")) {
            ant_map.insert(id.trim().to_owned(), name.trim().to_owned());
        }
    }

    let mut spw_map = HashMap::new();
    let mut wvr_nominal = false;
    let has_spw_xml = spw_xml_path.is_file();
    if has_spw_xml {
        let spw_xml = read_bounded_xml(&spw_xml_path)?;
        for row in parse_xml_rows(&spw_xml, &spw_xml_path)? {
            if let Some(id) = row.get("spectralWindowId") {
                let name = row.get("name").map_or("", String::as_str).trim().to_owned();
                if name == "WVR#NOMINAL" {
                    wvr_nominal = true;
                }
                spw_map.insert(id.trim().to_owned(), name);
            }
        }
    }

    let mut entries = Vec::new();
    for (idx, row) in parse_xml_rows(&flag_xml, &flag_xml_path)?
        .into_iter()
        .enumerate()
    {
        let entry = build_flag_xml_entry(
            idx,
            &row,
            &ant_map,
            &spw_map,
            has_spw_xml,
            wvr_nominal,
            tbuff,
            ants,
            reasons,
            &spw_xml_path,
        )?;
        if let Some(entry) = entry {
            entries.push(entry);
        }
    }
    Ok(entries)
}

#[allow(clippy::too_many_arguments)]
fn build_flag_xml_entry(
    idx: usize,
    row: &HashMap<String, String>,
    ant_map: &HashMap<String, String>,
    spw_map: &HashMap<String, String>,
    has_spw_xml: bool,
    wvr_nominal: bool,
    tbuff: [f64; 2],
    ants: &[String],
    reasons: &[String],
    spw_xml_path: &Path,
) -> Result<Option<FlagCmdEntry>, FlaggingError> {
    let flag_id = row
        .get("flagId")
        .map_or("", String::as_str)
        .trim()
        .to_owned();
    let ant_name = parse_xml_antenna(row, ant_map, idx)?;

    let start_ns = parse_xml_time_ns(row, "startTime", idx)?;
    let end_ns = parse_xml_time_ns(row, "endTime", idx)?;
    let start_s = (start_ns as f64) * 1.0e-9 - tbuff[0];
    let end_s = (end_ns as f64) * 1.0e-9 + tbuff[1];
    if !start_s.is_finite() || !end_s.is_finite() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: non-finite timestamp after tbuff"
        )));
    }
    let timerange = format!(
        "{}~{}",
        format_time(start_s / 86_400.0, YMD, 9),
        format_time(end_s / 86_400.0, YMD, 9)
    );
    let time = 0.5 * (start_s + end_s);
    let interval = end_s - start_s;

    let reason = normalize_xml_reason(row.get("reason").map_or("", String::as_str));

    if !ants.is_empty() && !ant_matches(&ant_name, ants) {
        return Ok(None);
    }
    if !reasons.is_empty() && !reasons.iter().any(|r| r == &reason) {
        return Ok(None);
    }

    let spw_string = parse_xml_spws(row, spw_map, has_spw_xml, wvr_nominal, idx, spw_xml_path)?;
    let pol_string = parse_xml_pols(row, idx)?;
    let corr_string = translate_pol_string(&pol_string);

    validate_no_command_control_chars(&ant_name, "antenna", idx)?;
    validate_no_command_control_chars(&spw_string, "spw", idx)?;

    let mut parts = vec![
        format!("antenna={}", quote_cmd_value(&ant_name)),
        format!("timerange='{timerange}'"),
    ];
    let mut params = BTreeMap::new();
    params.insert("antenna".to_owned(), FlagCmdParam::String(ant_name.clone()));
    params.insert(
        "timerange".to_owned(),
        FlagCmdParam::String(timerange.clone()),
    );
    if !spw_string.is_empty() {
        parts.push(format!("spw={}", quote_cmd_value(&spw_string)));
        params.insert("spw".to_owned(), FlagCmdParam::String(spw_string));
    }
    if !corr_string.is_empty() {
        parts.push(format!("correlation='{corr_string}'"));
        params.insert("correlation".to_owned(), FlagCmdParam::String(corr_string));
    }

    Ok(Some(FlagCmdEntry {
        row_index: idx,
        id: flag_id,
        mode: "online".to_owned(),
        antenna: ant_name,
        timerange,
        time,
        interval,
        cmd_type: "FLAG".to_owned(),
        reason,
        level: 0,
        severity: 0,
        applied: false,
        command: parts.join(" "),
        params,
    }))
}

fn parse_xml_antenna(
    row: &HashMap<String, String>,
    ant_map: &HashMap<String, String>,
    idx: usize,
) -> Result<String, FlaggingError> {
    let ant_raw = row.get("antennaId").ok_or_else(|| {
        FlaggingError::InvalidFlagCmd(format!("Flag.xml row {idx}: missing <antennaId>"))
    })?;
    if let Some(nant_str) = row.get("numAntenna") {
        let nant = parse_xml_count(nant_str, "numAntenna", idx)?;
        if nant == 0 {
            return Ok(String::new());
        }
        let tokens = checked_sdm_array_tokens(ant_raw, nant, "antennaId", idx)?;
        if nant == 1 {
            let aid = tokens[0];
            let resolved = ant_map.get(aid).map(String::as_str).unwrap_or(aid);
            Ok(format!("{resolved}&&*"))
        } else {
            Ok(tokens
                .iter()
                .map(|aid| ant_map.get(*aid).map(String::as_str).unwrap_or(*aid))
                .collect::<Vec<_>>()
                .join(","))
        }
    } else {
        let aid = ant_raw.trim();
        if aid.is_empty() {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Flag.xml row {idx}: empty <antennaId>"
            )));
        }
        Ok(ant_map.get(aid).cloned().unwrap_or_else(|| aid.to_owned()))
    }
}

fn parse_xml_spws(
    row: &HashMap<String, String>,
    spw_map: &HashMap<String, String>,
    has_spw_xml: bool,
    wvr_nominal: bool,
    idx: usize,
    spw_xml_path: &Path,
) -> Result<String, FlaggingError> {
    let Some(nspw_str) = row.get("numSpectralWindow") else {
        return Ok(String::new());
    };
    let nspw = parse_xml_count(nspw_str, "numSpectralWindow", idx)?;
    if nspw == 0 {
        return Ok(String::new());
    }
    if !has_spw_xml {
        return Err(FlaggingError::MutateFlags {
            path: spw_xml_path.display().to_string(),
            reason: format!(
                "Cannot open {} required by numSpectralWindow={nspw} at Flag.xml row {idx}",
                spw_xml_path.display()
            ),
        });
    }
    let spw_raw = row.get("spectralWindowId").ok_or_else(|| {
        FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: numSpectralWindow={nspw} without <spectralWindowId>"
        ))
    })?;
    let tokens = checked_sdm_array_tokens(spw_raw, nspw, "spectralWindowId", idx)?;
    let mut spw_names = Vec::with_capacity(tokens.len());
    for spid in tokens {
        if let Some(name) = spw_map.get(spid)
            && !(wvr_nominal && name.contains("WVR#Antenna"))
        {
            spw_names.push(format!("\"{name}\""));
        }
    }
    Ok(spw_names.join(","))
}

fn parse_xml_pols(row: &HashMap<String, String>, idx: usize) -> Result<String, FlaggingError> {
    let Some(npol_str) = row.get("numPolarizationType") else {
        return Ok(String::new());
    };
    let npol = parse_xml_count(npol_str, "numPolarizationType", idx)?;
    if npol == 0 {
        return Ok(String::new());
    }
    let pol_raw = row.get("polarizationType").ok_or_else(|| {
        FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: numPolarizationType={npol} without <polarizationType>"
        ))
    })?;
    let tokens = checked_sdm_array_tokens(pol_raw, npol, "polarizationType", idx)?;
    Ok(tokens.join(","))
}

fn parse_xml_count(raw: &str, tag: &str, idx: usize) -> Result<usize, FlaggingError> {
    raw.trim().parse::<usize>().map_err(|_| {
        FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: invalid <{tag}> count {:?}",
            raw.trim()
        ))
    })
}

fn checked_sdm_array_tokens<'a>(
    raw: &'a str,
    count: usize,
    tag: &str,
    idx: usize,
) -> Result<Vec<&'a str>, FlaggingError> {
    let needed = count.checked_add(2).ok_or_else(|| {
        FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: <{tag}> count {count} overflows"
        ))
    })?;
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    if tokens.len() < needed {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: <{tag}> has {} tokens, expected at least {needed}",
            tokens.len()
        )));
    }
    Ok(tokens[2..needed].to_vec())
}

fn parse_xml_time_ns(
    row: &HashMap<String, String>,
    tag: &str,
    idx: usize,
) -> Result<i64, FlaggingError> {
    let raw = row.get(tag).ok_or_else(|| {
        FlaggingError::InvalidFlagCmd(format!("Flag.xml row {idx}: missing <{tag}>"))
    })?;
    raw.trim().parse::<i64>().map_err(|_| {
        FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: invalid <{tag}> timestamp {:?}",
            raw.trim()
        ))
    })
}

fn normalize_xml_reason(raw: &str) -> String {
    raw.trim()
        .chars()
        .map(|ch| if ch.is_ascii_whitespace() { '_' } else { ch })
        .collect()
}

fn validate_no_command_control_chars(
    value: &str,
    field: &str,
    idx: usize,
) -> Result<(), FlaggingError> {
    if value.chars().any(|c| c == '\n' || c == '\r' || c == '\0') {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Flag.xml row {idx}: control character in {field} value"
        )));
    }
    Ok(())
}

fn quote_cmd_value(value: &str) -> String {
    if value.contains('\'') {
        let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
        format!("'{escaped}'")
    } else {
        format!("'{value}'")
    }
}

fn ant_matches(ant_name: &str, filter: &[String]) -> bool {
    let clean = ant_name.trim_end_matches("&&*");
    clean
        .split(',')
        .any(|token| filter.iter().any(|f| f.trim() == token.trim()))
}

fn translate_pol_string(pol: &str) -> String {
    if pol.is_empty() {
        return String::new();
    }
    let mut has_r = false;
    let mut has_l = false;
    let mut has_x = false;
    let mut has_y = false;
    for tok in pol.split(',').map(str::trim) {
        match tok {
            "R" | "RR" => has_r = true,
            "L" | "LL" => has_l = true,
            "RL" | "LR" => {
                has_r = true;
                has_l = true;
            }
            "X" | "XX" => has_x = true,
            "Y" | "YY" => has_y = true,
            "XY" | "YX" => {
                has_x = true;
                has_y = true;
            }
            _ => {}
        }
    }
    if has_r {
        if has_l {
            "RR,RL,LR,LL".to_owned()
        } else {
            "RR,RL,LR".to_owned()
        }
    } else if has_l {
        "LL,LR,RL".to_owned()
    } else if has_x {
        if has_y {
            "XX,XY,YX,YY".to_owned()
        } else {
            "XX,XY,YX".to_owned()
        }
    } else if has_y {
        "YY,YX,XY".to_owned()
    } else {
        String::new()
    }
}

fn read_bounded_xml(path: &Path) -> Result<String, FlaggingError> {
    let meta = fs::metadata(path).map_err(|e| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("Cannot open {}: {e}", path.display()),
    })?;
    if meta.len() > MAX_XML_BYTES {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "XML file {} is {} bytes, exceeding the {MAX_XML_BYTES}-byte limit",
            path.display(),
            meta.len()
        )));
    }
    fs::read_to_string(path).map_err(|e| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("Cannot open {}: {e}", path.display()),
    })
}

/// Strict, zero-dependency, bounded XML scanner extracting `<row>` records.
///
/// Enforces balanced tags, maximum nesting depth, comments/CDATA handling,
/// entity decoding, and rejects `<!DOCTYPE` / `<!ENTITY` declarations.
fn parse_xml_rows(xml: &str, path: &Path) -> Result<Vec<HashMap<String, String>>, FlaggingError> {
    let mut parser = XmlRowParser::new(path);
    parser.parse(xml)?;
    Ok(parser.rows)
}

struct XmlRowParser<'p> {
    path: &'p Path,
    rows: Vec<HashMap<String, String>>,
    stack: Vec<String>,
    row_depth: Option<usize>,
    current_row: Option<HashMap<String, String>>,
    current_field: Option<(String, String)>,
    saw_root: bool,
}

impl<'p> XmlRowParser<'p> {
    fn new(path: &'p Path) -> Self {
        Self {
            path,
            rows: Vec::new(),
            stack: Vec::new(),
            row_depth: None,
            current_row: None,
            current_field: None,
            saw_root: false,
        }
    }

    fn fail(&self, msg: &str) -> FlaggingError {
        FlaggingError::InvalidFlagCmd(format!("Malformed XML in {}: {msg}", self.path.display()))
    }

    fn parse(&mut self, xml: &str) -> Result<(), FlaggingError> {
        let mut pos = 0usize;
        while pos < xml.len() {
            let Some(rel_lt) = xml[pos..].find('<') else {
                let trailing = &xml[pos..];
                if self.current_field.is_some() {
                    return Err(self.fail("unexpected EOF inside element"));
                }
                if !trailing.trim().is_empty() && self.stack.is_empty() {
                    return Err(self.fail("unexpected text outside root element"));
                }
                break;
            };
            let text = &xml[pos..pos + rel_lt];
            if let Some((_, ref mut buf)) = self.current_field {
                buf.push_str(&decode_xml_entities(text, self.path)?);
            } else if self.stack.is_empty() && !text.trim().is_empty() {
                return Err(self.fail("unexpected text outside root element"));
            }
            pos += rel_lt;
            pos += self.consume_markup(&xml[pos..])?;
        }
        if !self.stack.is_empty() {
            return Err(self.fail(&format!(
                "unclosed XML element <{}>",
                self.stack.last().map_or("", String::as_str)
            )));
        }
        if !self.saw_root {
            return Err(self.fail("empty XML document"));
        }
        Ok(())
    }

    fn consume_markup(&mut self, rest: &str) -> Result<usize, FlaggingError> {
        if let Some(after) = rest.strip_prefix("<!--") {
            let end = after
                .find("-->")
                .ok_or_else(|| self.fail("unclosed XML comment"))?;
            return Ok(4 + end + 3);
        }
        if let Some(after) = rest.strip_prefix("<![CDATA[") {
            let end = after
                .find("]]>")
                .ok_or_else(|| self.fail("unclosed CDATA section"))?;
            if let Some((_, ref mut buf)) = self.current_field {
                buf.push_str(&after[..end]);
            }
            return Ok(9 + end + 3);
        }
        if let Some(after) = rest.strip_prefix("<?") {
            let end = after
                .find("?>")
                .ok_or_else(|| self.fail("unclosed XML processing instruction"))?;
            return Ok(2 + end + 2);
        }
        if rest.starts_with("<!") {
            return Err(self.fail("XML DOCTYPE/ENTITY declarations are not allowed"));
        }
        let tag_end = find_tag_end(rest).ok_or_else(|| self.fail("unclosed XML tag"))?;
        let tag_inner = &rest[1..tag_end];
        if let Some(close_raw) = tag_inner.strip_prefix('/') {
            self.handle_close_tag(close_raw.trim())?;
        } else {
            self.handle_open_tag(tag_inner)?;
        }
        Ok(tag_end + 1)
    }

    fn handle_close_tag(&mut self, close_name: &str) -> Result<(), FlaggingError> {
        let expected = self
            .stack
            .pop()
            .ok_or_else(|| self.fail(&format!("unexpected closing tag </{close_name}>")))?;
        if expected != close_name {
            return Err(self.fail(&format!(
                "mismatched closing tag </{close_name}>, expected </{expected}>"
            )));
        }
        let depth_after = self.stack.len();
        if let Some(rd) = self.row_depth {
            if depth_after == rd + 1
                && let Some((fname, val)) = self.current_field.take()
                && let Some(row) = self.current_row.as_mut()
            {
                row.insert(fname, val);
            } else if depth_after == rd
                && close_name == "row"
                && let Some(row) = self.current_row.take()
            {
                self.row_depth = None;
                self.rows.push(row);
            }
        }
        Ok(())
    }

    fn handle_open_tag(&mut self, tag_inner: &str) -> Result<(), FlaggingError> {
        let (self_closing, body) = match tag_inner.strip_suffix('/') {
            Some(b) => (true, b.trim()),
            None => (false, tag_inner.trim()),
        };
        let tag_name = extract_tag_name(body).ok_or_else(|| self.fail("invalid XML tag name"))?;
        if self.stack.is_empty() {
            if self.saw_root {
                return Err(self.fail("multiple root XML elements"));
            }
            self.saw_root = true;
        }
        if self_closing {
            if let Some(rd) = self.row_depth {
                if self.stack.len() == rd + 1
                    && let Some(row) = self.current_row.as_mut()
                {
                    row.insert(tag_name.to_owned(), String::new());
                }
            } else if tag_name == "row" {
                self.rows.push(HashMap::new());
            }
            return Ok(());
        }
        if self.stack.len() >= MAX_XML_DEPTH {
            return Err(self.fail(&format!(
                "XML nesting depth exceeds limit ({MAX_XML_DEPTH})"
            )));
        }
        if tag_name == "row" && self.row_depth.is_none() {
            self.row_depth = Some(self.stack.len());
            self.current_row = Some(HashMap::new());
        } else if self.row_depth.is_some_and(|rd| self.stack.len() == rd + 1)
            && self.current_field.is_none()
        {
            self.current_field = Some((tag_name.to_owned(), String::new()));
        }
        self.stack.push(tag_name.to_owned());
        Ok(())
    }
}

fn find_tag_end(rest: &str) -> Option<usize> {
    let mut quote: Option<u8> = None;
    for (i, b) in rest.bytes().enumerate().skip(1) {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if b == b'\'' || b == b'"' => quote = Some(b),
            None if b == b'>' => return Some(i),
            None if b == b'<' => return None,
            None => {}
        }
    }
    None
}

fn extract_tag_name(body: &str) -> Option<&str> {
    let name = body.split_whitespace().next()?;
    if name.is_empty() {
        return None;
    }
    let mut chars = name.chars();
    let first = chars.next()?;
    if !(first.is_ascii_alphabetic() || first == '_' || first == ':') {
        return None;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':')) {
        return None;
    }
    Some(name)
}

fn decode_xml_entities(text: &str, path: &Path) -> Result<String, FlaggingError> {
    if !text.contains('&') {
        return Ok(text.to_owned());
    }
    let fail = |entity: &str| {
        FlaggingError::InvalidFlagCmd(format!(
            "Malformed XML in {}: invalid entity &{entity};",
            path.display()
        ))
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let Some(semi) = after.find(';') else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Malformed XML in {}: unterminated entity reference",
                path.display()
            )));
        };
        let entity = &after[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                let code = u32::from_str_radix(&entity[2..], 16).map_err(|_| fail(entity))?;
                let ch = char::from_u32(code).ok_or_else(|| fail(entity))?;
                out.push(ch);
            }
            _ if entity.starts_with('#') => {
                let code = entity[1..].parse::<u32>().map_err(|_| fail(entity))?;
                let ch = char::from_u32(code).ok_or_else(|| fail(entity))?;
                out.push(ch);
            }
            _ => return Err(fail(entity)),
        }
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn write_basic_antenna_xml(dir: &Path) {
        fs::write(
            dir.join("Antenna.xml"),
            r#"<?xml version="1.0"?><AntennaTable><row><antennaId>Antenna_0</antennaId><name>EA01</name></row></AntennaTable>"#,
        )
        .unwrap();
    }

    #[test]
    fn xml_rejects_doctype_entity_and_excessive_nesting() {
        let dir = tempdir().unwrap();
        write_basic_antenna_xml(dir.path());
        fs::write(
            dir.path().join("Flag.xml"),
            r#"<!DOCTYPE foo [<!ENTITY xxe "boom">]><FlagTable></FlagTable>"#,
        )
        .unwrap();
        let err = parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).unwrap_err();
        assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");

        let open: String = (0..70).map(|_| "<a>").collect();
        let close: String = (0..70).map(|_| "</a>").collect();
        fs::write(dir.path().join("Flag.xml"), format!("{open}{close}")).unwrap();
        let err = parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).unwrap_err();
        assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");
    }

    #[test]
    fn xml_rejects_huge_num_antenna_dos_and_truncated_arrays() {
        let dir = tempdir().unwrap();
        write_basic_antenna_xml(dir.path());
        fs::write(
            dir.path().join("Flag.xml"),
            format!(
                r#"<FlagTable><row><flagId>F0</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>{}</numAntenna><startTime>5097600000000000000</startTime><endTime>5097600001000000000</endTime><reason>R</reason></row></FlagTable>"#,
                usize::MAX
            ),
        )
        .unwrap();
        let err = parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).unwrap_err();
        assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");
    }

    #[test]
    fn xml_ignores_commented_rows_decodes_entities_and_handles_attributes() {
        let dir = tempdir().unwrap();
        write_basic_antenna_xml(dir.path());
        fs::write(
            dir.path().join("Flag.xml"),
            r#"<FlagTable xmlns="http://example.invalid">
                <!-- <row><flagId>F_COMMENT</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>1</numAntenna><startTime>5097600000000000000</startTime><endTime>5097600001000000000</endTime><reason>IGNORED</reason></row> -->
                <row id="1"><flagId>F1</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>1</numAntenna><startTime>5097600000000000000</startTime><endTime>5097600001000000000</endTime><reason>A &amp; B</reason></row>
            </FlagTable>"#,
        )
        .unwrap();
        let entries = parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "F1");
        assert_eq!(entries[0].reason, "A_&_B");
    }

    #[test]
    fn xml_requires_spw_xml_when_num_spw_positive_and_valid_timestamps() {
        let dir = tempdir().unwrap();
        write_basic_antenna_xml(dir.path());
        fs::write(
            dir.path().join("Flag.xml"),
            r#"<FlagTable><row><flagId>F0</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>1</numAntenna><startTime>5097600000000000000</startTime><endTime>5097600001000000000</endTime><numSpectralWindow>1</numSpectralWindow><spectralWindowId>1 1 SpectralWindow_0</spectralWindowId><reason>R</reason></row></FlagTable>"#,
        )
        .unwrap();
        assert!(parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).is_err());

        fs::write(
            dir.path().join("Flag.xml"),
            r#"<FlagTable><row><flagId>F0</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>1</numAntenna><startTime>NaN</startTime><endTime>5097600001000000000</endTime><reason>R</reason></row></FlagTable>"#,
        )
        .unwrap();
        assert!(parse_flag_xml(dir.path(), [0.0, 0.0], &[], &[]).is_err());
    }
}
