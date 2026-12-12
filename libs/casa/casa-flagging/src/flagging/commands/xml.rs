// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parse ALMA/EVLA SDM `Flag.xml`, `Antenna.xml`, and `SpectralWindow.xml` into [`FlagCmdEntry`].

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;

use casa_core::quanta::format::{YMD, format_time};

use super::{FlagCmdEntry, FlagCmdParam};
use crate::flagging::FlaggingError;

/// Parse online flags from SDM XML files under `sdm_dir`.
pub fn parse_flag_xml(
    sdm_dir: &Path,
    tbuff: [f64; 2],
    ants: &[String],
    reasons: &[String],
) -> Result<Vec<FlagCmdEntry>, FlaggingError> {
    let flag_xml_path = sdm_dir.join("Flag.xml");
    let ant_xml_path = sdm_dir.join("Antenna.xml");
    let spw_xml_path = sdm_dir.join("SpectralWindow.xml");

    let flag_xml = fs::read_to_string(&flag_xml_path).map_err(|e| FlaggingError::MutateFlags {
        path: flag_xml_path.display().to_string(),
        reason: format!("Cannot open {}: {e}", flag_xml_path.display()),
    })?;
    let ant_xml = fs::read_to_string(&ant_xml_path).map_err(|e| FlaggingError::MutateFlags {
        path: ant_xml_path.display().to_string(),
        reason: format!("Cannot open {}: {e}", ant_xml_path.display()),
    })?;

    let mut ant_map = HashMap::new();
    for row in extract_xml_rows(&ant_xml) {
        if let (Some(id), Some(name)) = (xml_tag(row, "antennaId"), xml_tag(row, "name")) {
            ant_map.insert(id.trim().to_owned(), name.trim().to_owned());
        }
    }

    let mut spw_map = HashMap::new();
    let mut wvr_nominal = false;
    if spw_xml_path.is_file() {
        let spw_xml =
            fs::read_to_string(&spw_xml_path).map_err(|e| FlaggingError::MutateFlags {
                path: spw_xml_path.display().to_string(),
                reason: format!("Cannot open {}: {e}", spw_xml_path.display()),
            })?;
        for row in extract_xml_rows(&spw_xml) {
            if let Some(id) = xml_tag(row, "spectralWindowId") {
                let name = xml_tag(row, "name").unwrap_or_default().trim().to_owned();
                if name == "WVR#NOMINAL" {
                    wvr_nominal = true;
                }
                spw_map.insert(id.trim().to_owned(), name);
            }
        }
    }

    let mut entries = Vec::new();
    for (idx, row) in extract_xml_rows(&flag_xml).into_iter().enumerate() {
        let flag_id = xml_tag(row, "flagId").unwrap_or_default().trim().to_owned();
        let ant_raw = xml_tag(row, "antennaId").unwrap_or_default();
        let ant_tokens: Vec<&str> = ant_raw.split_whitespace().collect();
        let ant_name = if let Some(nant_str) = xml_tag(row, "numAntenna") {
            let nant = nant_str.trim().parse::<usize>().unwrap_or(0);
            if nant == 1 {
                let aid = ant_tokens.get(2).copied().unwrap_or("");
                let resolved = ant_map.get(aid).map(String::as_str).unwrap_or(aid);
                format!("{resolved}&&*")
            } else if nant > 1 {
                (0..nant)
                    .filter_map(|i| ant_tokens.get(2 + i))
                    .map(|aid| ant_map.get(*aid).map(String::as_str).unwrap_or(aid))
                    .collect::<Vec<_>>()
                    .join(",")
            } else {
                String::new()
            }
        } else {
            let aid = ant_raw.trim();
            ant_map.get(aid).cloned().unwrap_or_else(|| aid.to_owned())
        };

        let start_ns = xml_tag(row, "startTime")
            .and_then(|s| s.trim().parse::<f64>().ok())
            .unwrap_or(0.0);
        let end_ns = xml_tag(row, "endTime")
            .and_then(|s| s.trim().parse::<f64>().ok())
            .unwrap_or(0.0);
        let start_s = start_ns * 1.0e-9 - tbuff[0];
        let end_s = end_ns * 1.0e-9 + tbuff[1];
        let timerange = format!(
            "{}~{}",
            format_time(start_s / 86_400.0, YMD, 9),
            format_time(end_s / 86_400.0, YMD, 9)
        );
        let time = 0.5 * (start_s + end_s);
        let interval = end_s - start_s;

        let reason = xml_tag(row, "reason")
            .unwrap_or_default()
            .trim()
            .replace(' ', "_");

        if !ants.is_empty() && !ant_matches(&ant_name, ants) {
            continue;
        }
        if !reasons.is_empty() && !reasons.iter().any(|r| r == &reason) {
            continue;
        }

        let mut spw_names = Vec::new();
        if let Some(nspw_str) = xml_tag(row, "numSpectralWindow") {
            let nspw = nspw_str.trim().parse::<usize>().unwrap_or(0);
            if nspw > 0
                && let Some(spw_raw) = xml_tag(row, "spectralWindowId")
            {
                let tokens: Vec<&str> = spw_raw.split_whitespace().collect();
                for i in 0..nspw {
                    if let Some(&spid) = tokens.get(2 + i)
                        && let Some(name) = spw_map.get(spid)
                        && !(wvr_nominal && name.contains("WVR#Antenna"))
                    {
                        spw_names.push(format!("\"{name}\""));
                    }
                }
            }
        }
        let spw_string = spw_names.join(",");

        let mut pol_string = String::new();
        if let Some(npol_str) = xml_tag(row, "numPolarizationType") {
            let npol = npol_str.trim().parse::<usize>().unwrap_or(0);
            if npol > 0
                && let Some(pol_raw) = xml_tag(row, "polarizationType")
            {
                let tokens: Vec<&str> = pol_raw.split_whitespace().collect();
                pol_string = (0..npol)
                    .filter_map(|i| tokens.get(2 + i).copied())
                    .collect::<Vec<_>>()
                    .join(",");
            }
        }
        let corr_string = translate_pol_string(&pol_string);

        let mut parts = vec![
            format!("antenna='{ant_name}'"),
            format!("timerange='{timerange}'"),
        ];
        let mut params = BTreeMap::new();
        params.insert("antenna".to_owned(), FlagCmdParam::String(ant_name.clone()));
        params.insert(
            "timerange".to_owned(),
            FlagCmdParam::String(timerange.clone()),
        );
        if !spw_string.is_empty() {
            parts.push(format!("spw='{spw_string}'"));
            params.insert("spw".to_owned(), FlagCmdParam::String(spw_string));
        }
        if !corr_string.is_empty() {
            parts.push(format!("correlation='{corr_string}'"));
            params.insert("correlation".to_owned(), FlagCmdParam::String(corr_string));
        }

        entries.push(FlagCmdEntry {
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
        });
    }
    Ok(entries)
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
    if pol.contains('R') {
        if pol.contains('L') {
            "RR,RL,LR,LL".to_owned()
        } else {
            "RR,RL,LR".to_owned()
        }
    } else if pol.contains('L') {
        "LL,LR,RL".to_owned()
    } else if pol.contains('X') {
        if pol.contains('Y') {
            "XX,XY,YX,YY".to_owned()
        } else {
            "XX,XY,YX".to_owned()
        }
    } else if pol.contains('Y') {
        "YY,YX,XY".to_owned()
    } else {
        String::new()
    }
}

fn extract_xml_rows(xml: &str) -> Vec<&str> {
    let mut rows = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<row>") {
        let after = &rest[start + "<row>".len()..];
        let Some(end) = after.find("</row>") else {
            break;
        };
        rows.push(&after[..end]);
        rest = &after[end + "</row>".len()..];
    }
    rows
}

fn xml_tag<'a>(row: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = row.find(&open)? + open.len();
    let end = row[start..].find(&close)? + start;
    Some(&row[start..end])
}
