// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parse CASA flag command lists/files and build [`FlagDataRequest`]s.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use casa_core::cancellation::Cancellation;
use casa_core::quanta::format::{TIME, YMD, format_time};
use casa_core::quanta::{Quantity, Unit};
use casa_ms::MsSelection;

use super::{FlagCmdEntry, FlagCmdListInput, FlagCmdParam};
use crate::flagging::{
    FlagDataAction, FlagDataColumn, FlagDataMode, FlagDataRequest, FlaggingError, QuackMode,
    ShadowAntenna, TfcropFit, TfcropOptions, TfcropWindowStats,
};

/// Parse a file, list of files, or list of command strings into [`FlagCmdEntry`] records.
pub fn parse_flag_cmd_list(
    input: &FlagCmdListInput,
    ms_start_mjd_s: f64,
    ms_end_mjd_s: f64,
    reasons: &[String],
    tbuff: [f64; 2],
) -> Result<Vec<FlagCmdEntry>, FlaggingError> {
    let lines = match input {
        FlagCmdListInput::Empty => Vec::new(),
        FlagCmdListInput::File(path) => {
            if path.as_os_str().is_empty() {
                Vec::new()
            } else {
                read_file_lines(path)?
            }
        }
        FlagCmdListInput::Items(items) => {
            if items.is_empty() {
                Vec::new()
            } else if Path::new(&items[0]).is_file() {
                let mut all = Vec::new();
                for item in items {
                    all.extend(read_file_lines(Path::new(item))?);
                }
                all
            } else {
                items.clone()
            }
        }
    };

    let mut entries = Vec::new();
    for (idx, raw) in lines.into_iter().enumerate() {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut entry = parse_single_command_line(idx, trimmed, ms_start_mjd_s, ms_end_mjd_s)?;
        if tbuff[0] != 0.0 || tbuff[1] != 0.0 {
            pad_entry_timerange(&mut entry, tbuff)?;
        }
        if !reasons.is_empty() && !reasons.iter().any(|r| r == &entry.reason) {
            continue;
        }
        entries.push(entry);
    }
    Ok(entries)
}

pub(super) fn parse_single_command_line(
    index: usize,
    line: &str,
    ms_start_mjd_s: f64,
    ms_end_mjd_s: f64,
) -> Result<FlagCmdEntry, FlaggingError> {
    let tokens = split_key_value_tokens(line);
    let mut reason = String::new();
    let mut applied = false;
    let mut level = 0i32;
    let mut severity = 0i32;
    let mut time = 0.5 * (ms_start_mjd_s + ms_end_mjd_s);
    let mut interval = ms_end_mjd_s - ms_start_mjd_s;
    let mut cmd_type = "FLAG".to_owned();
    let mut id = index.to_string();
    let mut mode = String::new();
    let mut antenna = String::new();
    let mut timerange = String::new();
    let mut command_tokens = Vec::new();
    let mut params = BTreeMap::new();

    for token in tokens {
        if token.starts_with('#') {
            break;
        }
        let Some((key_raw, val_raw)) = token.split_once('=') else {
            tracing::warn!("Not a key=val pair in flag command: {token}");
            break;
        };
        let key = key_raw.trim().to_owned();
        let val_trimmed = val_raw.trim();
        let parsed = parse_param_value(&key, val_trimmed)?;
        match key.as_str() {
            "reason" => {
                if let FlagCmdParam::String(s) = &parsed {
                    reason = s.clone();
                }
            }
            "applied" => {
                if let FlagCmdParam::Bool(b) = &parsed {
                    applied = *b;
                }
            }
            "level" => {
                if let FlagCmdParam::Int(v) = &parsed {
                    level = *v as i32;
                }
            }
            "severity" => {
                if let FlagCmdParam::Int(v) = &parsed {
                    severity = *v as i32;
                }
            }
            "time" => {
                if let FlagCmdParam::Float(v) = &parsed {
                    time = *v;
                } else if let FlagCmdParam::Int(v) = &parsed {
                    time = *v as f64;
                }
            }
            "interval" => {
                if let FlagCmdParam::Float(v) = &parsed {
                    interval = *v;
                } else if let FlagCmdParam::Int(v) = &parsed {
                    interval = *v as f64;
                }
            }
            _ => {
                if key == "id"
                    && let FlagCmdParam::String(s) = &parsed
                {
                    id = s.clone();
                } else if key == "mode"
                    && let FlagCmdParam::String(s) = &parsed
                {
                    mode = if s == "manualflag" {
                        "manual".to_owned()
                    } else {
                        s.clone()
                    };
                } else if key == "antenna"
                    && let FlagCmdParam::String(s) = &parsed
                {
                    antenna = s.clone();
                } else if key == "timerange"
                    && let FlagCmdParam::String(s) = &parsed
                {
                    timerange = s.clone();
                    if let Ok((mid, span)) = parse_timerange_midpoint_span(s, ms_start_mjd_s) {
                        time = mid;
                        interval = span;
                    }
                } else if key == "unflag" && matches!(parsed, FlagCmdParam::Bool(true)) {
                    cmd_type = "UNFLAG".to_owned();
                }
                command_tokens.push(format!("{key}={val_trimmed}"));
                params.insert(key, parsed);
            }
        }
    }

    Ok(FlagCmdEntry {
        row_index: index,
        id,
        mode,
        antenna,
        timerange,
        time,
        interval,
        cmd_type,
        reason,
        level,
        severity,
        applied,
        command: command_tokens.join(" "),
        params,
    })
}

pub(super) fn parse_command_assignments(
    command: &str,
) -> Result<BTreeMap<String, FlagCmdParam>, FlaggingError> {
    let mut params = BTreeMap::new();
    for token in split_key_value_tokens(command) {
        if token.starts_with('#') {
            break;
        }
        let Some((key_raw, val_raw)) = token.split_once('=') else {
            continue;
        };
        let key = key_raw.trim().to_owned();
        let parsed = parse_param_value(&key, val_raw.trim())?;
        params.insert(key, parsed);
    }
    Ok(params)
}

/// Convert a [`FlagCmdEntry`] into a [`FlagDataRequest`] ready for `flagdata_ms_program`
/// or `calibration::run_program`.
pub fn build_flag_data_request(
    entry: &FlagCmdEntry,
    action: FlagDataAction,
    is_cal: bool,
    table_columns: &[String],
    cancellation: Option<Cancellation>,
) -> Result<FlagDataRequest, FlaggingError> {
    let mut req = FlagDataRequest {
        cancellation,
        casa_row_selection: true,
        action,
        ..FlagDataRequest::default()
    };

    let mode_str = match entry.params.get("mode") {
        Some(FlagCmdParam::String(m)) => m.as_str(),
        _ => entry.mode.as_str(),
    };
    req.mode = match mode_str {
        "" | "manual" | "manualflag" | "online" => FlagDataMode::Manual,
        "clip" => FlagDataMode::Clip,
        "quack" => FlagDataMode::Quack,
        "elevation" => FlagDataMode::Elevation,
        "shadow" => FlagDataMode::Shadow,
        "antint" => FlagDataMode::Antint,
        "tfcrop" => FlagDataMode::Tfcrop,
        "rflag" => FlagDataMode::Rflag,
        "extend" => FlagDataMode::Extend,
        "summary" | "display" => FlagDataMode::Summary,
        other => {
            return Err(FlaggingError::MutateFlags {
                path: String::new(),
                reason: format!("Unsupported flagcmd mode {other:?}"),
            });
        }
    };

    let get_str = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let get_bool = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::Bool(b)) => Some(*b),
        _ => None,
    };

    req.spw = get_str("spw");
    req.correlation = get_str("correlation");
    let obs = match entry.params.get("observation") {
        Some(FlagCmdParam::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(FlagCmdParam::Int(i)) => Some(i.to_string()),
        _ => None,
    };
    req.selection = MsSelection {
        field: get_str("field"),
        spw: req.spw.clone(),
        antenna: get_str("antenna"),
        uvrange: get_str("uvrange"),
        timerange: get_str("timerange"),
        correlation: None,
        scan: get_str("scan"),
        intent: get_str("intent"),
        array: get_str("array"),
        observation: obs,
        feed: get_str("feed"),
        selectdata: true,
        ..Default::default()
    };

    if let Some(autocorr) = get_bool("autocorr") {
        req.autocorr = autocorr;
    }

    req.data_column = match get_str("datacolumn") {
        Some(col) => parse_data_column(&col, req.mode, is_cal, table_columns)?,
        None => {
            if is_cal {
                if table_columns.iter().any(|c| c == "CPARAM") {
                    FlagDataColumn::Cparam
                } else {
                    FlagDataColumn::Fparam
                }
            } else if table_columns.iter().any(|c| c == "DATA") {
                FlagDataColumn::Data
            } else {
                FlagDataColumn::FloatData
            }
        }
    };

    populate_mode_specific_params(entry, &mut req);
    Ok(req)
}

fn populate_mode_specific_params(entry: &FlagCmdEntry, req: &mut FlagDataRequest) {
    let get_str = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    let get_bool = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::Bool(b)) => Some(*b),
        _ => None,
    };
    let get_f64 = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::Float(v)) => Some(*v),
        Some(FlagCmdParam::Int(v)) => Some(*v as f64),
        _ => None,
    };
    let get_i64 = |k: &str| match entry.params.get(k) {
        Some(FlagCmdParam::Int(v)) => Some(*v),
        Some(FlagCmdParam::Float(v)) => Some(*v as i64),
        _ => None,
    };

    // Clip parameters
    if let Some(FlagCmdParam::Floats(bounds)) = entry.params.get("clipminmax")
        && bounds.len() == 2
    {
        req.clipminmax = Some([bounds[0], bounds[1]]);
    }
    if let Some(outside) = get_bool("clipoutside") {
        req.clipoutside = Some(outside);
    }
    if let Some(zeros) = get_bool("clipzeros") {
        req.clipzeros = zeros;
    }
    if let Some(true) = get_bool("channelavg") {
        let bin = get_i64("chanbin").unwrap_or(1).max(0) as u32;
        req.clip_channel_bins = Some(vec![bin]);
    }
    if let Some(true) = get_bool("timeavg") {
        req.clip_time_bin = get_str("timebin");
    }

    // Quack parameters
    if let Some(interval) = get_f64("quackinterval") {
        req.quackinterval = interval;
    }
    if let Some(mode_s) = get_str("quackmode") {
        req.quackmode = match mode_s.as_str() {
            "beg" => QuackMode::Beg,
            "endb" => QuackMode::BeforeEnd,
            "end" => QuackMode::End,
            "tail" => QuackMode::Tail,
            _ => QuackMode::Disabled,
        };
    }
    if let Some(inc) = get_bool("quackincrement") {
        req.quackincrement = inc;
    }

    // Elevation & shadow & antint
    if let Some(lo) = get_f64("lowerlimit") {
        req.elevation_limits_deg[0] = lo;
    }
    if let Some(hi) = get_f64("upperlimit") {
        req.elevation_limits_deg[1] = hi;
    }
    if let Some(tol) = get_f64("tolerance") {
        req.shadow.tolerance_m = tol;
    }
    if let Some(FlagCmdParam::Antennas(ants)) = entry.params.get("addantenna") {
        req.shadow.additional = ants.clone();
    }
    if let Some(ref_ant) = get_str("antint_ref_antenna") {
        req.antint.reference_antenna = ref_ant;
    }
    if let Some(frac) = get_f64("minchanfrac") {
        req.antint.min_channel_fraction = frac;
    }
    if let Some(verbose) = get_bool("verbose") {
        req.antint.verbose = verbose;
    }

    // Shared timing / extension / tfcrop / rflag
    if let Some(ntime) = get_f64("ntime")
        && ntime > 0.0
    {
        req.time_chunk = Some(ntime);
    }
    if let Some(combinescans) = get_bool("combinescans") {
        req.combinescans = combinescans;
    }
    if let Some(extend) = get_bool("extendflags") {
        req.extendflags = extend;
    }
    if let Some(v) = get_bool("extendpols") {
        req.extendpols = v;
    }
    if let Some(v) = get_bool("growaround") {
        req.growaround = v;
    }
    if let Some(v) = get_bool("flagneartime") {
        req.flagneartime = v;
    }
    if let Some(v) = get_bool("flagnearfreq") {
        req.flagnearfreq = v;
    }
    if let Some(v) = get_f64("growtime") {
        req.growtime = v;
    }
    if let Some(v) = get_f64("growfreq") {
        req.growfreq = v;
    }

    if req.mode == FlagDataMode::Tfcrop {
        if let Some(v) = get_f64("timecutoff") {
            req.timecutoff = v;
        }
        if let Some(v) = get_f64("freqcutoff") {
            req.freqcutoff = v;
        }
        let mut tfcrop = TfcropOptions::default();
        if let Some(s) = get_str("timefit") {
            tfcrop.time_fit = match s.as_str() {
                "line" => TfcropFit::Line,
                _ => TfcropFit::Poly,
            };
        }
        if let Some(s) = get_str("freqfit") {
            tfcrop.frequency_fit = match s.as_str() {
                "line" => TfcropFit::Line,
                _ => TfcropFit::Poly,
            };
        }
        if let Some(m) = get_i64("maxnpieces") {
            tfcrop.max_pieces = m.max(1) as usize;
        }
        if let Some(h) = get_i64("halfwin") {
            tfcrop.half_window = h.max(1) as usize;
        }
        if let Some(s) = get_str("usewindowstats") {
            tfcrop.window_stats = match s.as_str() {
                "none" => TfcropWindowStats::None,
                "sum" => TfcropWindowStats::Sum,
                "std" => TfcropWindowStats::Std,
                "both" => TfcropWindowStats::Both,
                _ => TfcropWindowStats::None,
            };
        }
        req.tfcrop = Some(tfcrop);
    }

    if req.mode == FlagDataMode::Rflag {
        if let Some(v) = get_f64("timedevscale") {
            req.timedevscale = v;
        }
        if let Some(v) = get_f64("freqdevscale") {
            req.freqdevscale = v;
        }
        if let Some(v) = get_f64("spectralmax") {
            req.spectralmax = v;
        }
        if let Some(v) = get_f64("spectralmin") {
            req.spectralmin = v;
        }
        if let Some(w) = get_i64("winsize") {
            req.rflag_window = Some(w.max(1) as usize);
        }
        apply_rflag_threshold_param(
            entry.params.get("timedev"),
            &mut req.timedev,
            &mut req.timedev_by_field_spw,
        );
        apply_rflag_threshold_param(
            entry.params.get("freqdev"),
            &mut req.freqdev,
            &mut req.freqdev_by_field_spw,
        );
    }
}

fn apply_rflag_threshold_param(
    param: Option<&FlagCmdParam>,
    scalar: &mut Option<f64>,
    map: &mut BTreeMap<(i32, i32), f64>,
) {
    match param {
        Some(FlagCmdParam::Float(v)) => *scalar = Some(*v),
        Some(FlagCmdParam::Int(v)) => *scalar = Some(*v as f64),
        Some(FlagCmdParam::DevTriples(triples)) => {
            for &[fid, spw, val] in triples {
                map.insert((fid as i32, spw as i32), val);
            }
        }
        _ => {}
    }
}

fn parse_data_column(
    text: &str,
    mode: FlagDataMode,
    is_cal: bool,
    table_columns: &[String],
) -> Result<FlagDataColumn, FlaggingError> {
    let col = match text.trim().to_ascii_uppercase().as_str() {
        "" | "DATA" => {
            if is_cal {
                if table_columns.iter().any(|c| c == "CPARAM") {
                    FlagDataColumn::Cparam
                } else {
                    FlagDataColumn::Fparam
                }
            } else {
                FlagDataColumn::Data
            }
        }
        "CORRECTED" | "CORRECTED_DATA" => FlagDataColumn::CorrectedData,
        "MODEL" | "MODEL_DATA" => FlagDataColumn::ModelData,
        "FLOAT_DATA" => FlagDataColumn::FloatData,
        "RESIDUAL" => FlagDataColumn::Residual,
        "RESIDUAL_DATA" => FlagDataColumn::ResidualData,
        "WEIGHT" => FlagDataColumn::Weight,
        "WEIGHT_SPECTRUM" => FlagDataColumn::WeightSpectrum,
        "CPARAM" => FlagDataColumn::Cparam,
        "FPARAM" => FlagDataColumn::Fparam,
        "PARAMERR" => FlagDataColumn::ParamErr,
        "SNR" => FlagDataColumn::Snr,
        other => {
            return Err(FlaggingError::MutateFlags {
                path: String::new(),
                reason: format!("Unsupported datacolumn {other:?} in mode {mode:?}"),
            });
        }
    };
    Ok(col)
}

fn read_file_lines(path: &Path) -> Result<Vec<String>, FlaggingError> {
    let content = fs::read_to_string(path).map_err(|error| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("Error reading the input list: {error}"),
    })?;
    Ok(content.lines().map(str::to_owned).collect())
}

fn split_key_value_tokens(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut bracket_depth = 0usize;
    let mut brace_depth = 0usize;

    for ch in line.chars() {
        match quote {
            Some(q) => {
                current.push(ch);
                if ch == q {
                    quote = None;
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    current.push(ch);
                }
                '[' => {
                    bracket_depth += 1;
                    current.push(ch);
                }
                ']' => {
                    bracket_depth = bracket_depth.saturating_sub(1);
                    current.push(ch);
                }
                '{' => {
                    brace_depth += 1;
                    current.push(ch);
                }
                '}' => {
                    brace_depth = brace_depth.saturating_sub(1);
                    current.push(ch);
                }
                c if c.is_whitespace() && bracket_depth == 0 && brace_depth == 0 => {
                    if !current.is_empty() {
                        tokens.push(std::mem::take(&mut current));
                    }
                }
                _ => current.push(ch),
            },
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn parse_param_value(key: &str, raw: &str) -> Result<FlagCmdParam, FlaggingError> {
    let unquoted = strip_matching_quotes(raw);
    if key == "addantenna" {
        if unquoted.starts_with('{') {
            return Ok(FlagCmdParam::Antennas(parse_antenna_dict(unquoted)));
        }
        if !unquoted.is_empty() && Path::new(unquoted).is_file() {
            return Ok(FlagCmdParam::Antennas(parse_antenna_file(Path::new(
                unquoted,
            ))?));
        }
        return Ok(FlagCmdParam::String(unquoted.to_owned()));
    }
    if matches!(key, "timedev" | "freqdev") {
        if unquoted.starts_with('[') {
            if let Ok(triples) = parse_dev_triples(unquoted) {
                return Ok(FlagCmdParam::DevTriples(triples));
            }
        } else if !unquoted.is_empty() && Path::new(unquoted).is_file() {
            let triples = parse_dev_file(Path::new(unquoted), key)?;
            return Ok(FlagCmdParam::DevTriples(triples));
        }
    }
    if unquoted.eq_ignore_ascii_case("true") && !is_string_only_key(key) {
        return Ok(FlagCmdParam::Bool(true));
    }
    if unquoted.eq_ignore_ascii_case("false") && !is_string_only_key(key) {
        return Ok(FlagCmdParam::Bool(false));
    }
    if raw.starts_with('[') && raw.ends_with(']') {
        let inner = &raw[1..raw.len() - 1];
        let mut floats = Vec::new();
        for part in inner.split(',') {
            let t = part.trim();
            if !t.is_empty()
                && let Ok(v) = t.parse::<f64>()
            {
                floats.push(v);
            }
        }
        return Ok(FlagCmdParam::Floats(floats));
    }
    if !is_string_only_key(key) && !raw.starts_with('\'') && !raw.starts_with('"') {
        if let Ok(v) = unquoted.parse::<i64>() {
            return Ok(FlagCmdParam::Int(v));
        }
        if let Ok(v) = unquoted.parse::<f64>() {
            return Ok(FlagCmdParam::Float(v));
        }
    }
    Ok(FlagCmdParam::String(unquoted.to_owned()))
}

fn is_string_only_key(key: &str) -> bool {
    matches!(
        key,
        "field"
            | "spw"
            | "antenna"
            | "uvrange"
            | "timerange"
            | "correlation"
            | "scan"
            | "intent"
            | "array"
            | "observation"
            | "feed"
            | "reason"
            | "id"
            | "mode"
            | "datacolumn"
            | "quackmode"
            | "antint_ref_antenna"
            | "timebin"
            | "timefit"
            | "freqfit"
            | "usewindowstats"
    )
}

fn strip_matching_quotes(s: &str) -> &str {
    let bytes = s.as_bytes();
    if bytes.len() >= 2
        && ((bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'')
            || (bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"'))
    {
        &s[1..s.len() - 1]
    } else if s.starts_with('\'') || s.starts_with('"') {
        &s[1..]
    } else {
        s
    }
}

fn parse_dev_triples(raw: &str) -> Result<Vec<[f64; 3]>, FlaggingError> {
    let val: serde_json::Value =
        serde_json::from_str(&raw.replace('\'', "\"")).map_err(|e| FlaggingError::MutateFlags {
            path: String::new(),
            reason: format!("parse rflag thresholds {raw}: {e}"),
        })?;
    extract_dev_triples(&val)
}

fn parse_dev_file(path: &Path, key: &str) -> Result<Vec<[f64; 3]>, FlaggingError> {
    let text = fs::read_to_string(path).map_err(|e| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("read {key} file: {e}"),
    })?;
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let json_str = trimmed.replace('\'', "\"");
        if let Ok(serde_json::Value::Object(map)) =
            serde_json::from_str::<serde_json::Value>(&json_str)
            && let Some(val) = map.get(key)
        {
            out.extend(extract_dev_triples(val)?);
        }
    }
    Ok(out)
}

fn extract_dev_triples(val: &serde_json::Value) -> Result<Vec<[f64; 3]>, FlaggingError> {
    let Some(arr) = val.as_array() else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for item in arr {
        if let Some(triple) = item.as_array()
            && triple.len() == 3
            && let (Some(a), Some(b), Some(c)) =
                (triple[0].as_f64(), triple[1].as_f64(), triple[2].as_f64())
        {
            out.push([a, b, c]);
        }
    }
    Ok(out)
}

fn parse_antenna_file(path: &Path) -> Result<Vec<ShadowAntenna>, FlaggingError> {
    let content = fs::read_to_string(path).map_err(|e| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("read addantenna file: {e}"),
    })?;
    let mut ants = Vec::new();
    let mut diameter = None;
    let mut position = None;
    for line in content.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let Some((k, v)) = t.split_once('=') else {
            continue;
        };
        let k = k.trim();
        let v = v.trim();
        if k == "name" {
            if let (Some(d), Some(p)) = (diameter.take(), position.take()) {
                ants.push(ShadowAntenna {
                    position_m: p,
                    diameter_m: d,
                });
            }
        } else if k == "diameter" {
            diameter = v.parse::<f64>().ok();
        } else if k == "position"
            && let Ok(serde_json::Value::Array(arr)) = serde_json::from_str(v)
            && arr.len() == 3
            && let (Some(x), Some(y), Some(z)) = (arr[0].as_f64(), arr[1].as_f64(), arr[2].as_f64())
        {
            position = Some([x, y, z]);
        }
    }
    if let (Some(d), Some(p)) = (diameter, position) {
        ants.push(ShadowAntenna {
            position_m: p,
            diameter_m: d,
        });
    }
    Ok(ants)
}

fn parse_antenna_dict(raw: &str) -> Vec<ShadowAntenna> {
    let json_str = raw.replace('\'', "\"");
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(&json_str)
    else {
        return Vec::new();
    };
    let mut ants = Vec::new();
    for val in map.values() {
        if let Some(obj) = val.as_object()
            && let Some(d) = obj.get("diameter").and_then(serde_json::Value::as_f64)
            && let Some(pos) = obj.get("position").and_then(serde_json::Value::as_array)
            && pos.len() == 3
            && let (Some(x), Some(y), Some(z)) = (pos[0].as_f64(), pos[1].as_f64(), pos[2].as_f64())
        {
            ants.push(ShadowAntenna {
                position_m: [x, y, z],
                diameter_m: d,
            });
        }
    }
    ants
}

fn parse_timerange_midpoint_span(
    range: &str,
    ms_start_mjd_s: f64,
) -> Result<(f64, f64), FlaggingError> {
    let (start_str, mut end_str) = match range.split_once('~') {
        Some((s, e)) => (s.trim(), e.trim()),
        None => (range.trim(), range.trim()),
    };
    if end_str.is_empty() {
        end_str = start_str;
    }
    let ms_day = (ms_start_mjd_s / 86_400.0).floor() * 86_400.0;
    let to_s = |text: &str| -> Result<f64, FlaggingError> {
        let q = Quantity::read(text).map_err(|_| FlaggingError::MutateFlags {
            path: String::new(),
            reason: format!("invalid timerange quantity {text:?}"),
        })?;
        let sec = Unit::new("s").expect("s");
        let deg = Unit::new("deg").expect("deg");
        let v = q
            .get_value_in(&sec)
            .or_else(|_| q.get_value_in(&deg).map(|d| d * 240.0))
            .map_err(|_| FlaggingError::MutateFlags {
                path: String::new(),
                reason: format!("invalid timerange unit {text:?}"),
            })?;
        Ok(if v < 1.0e6 { ms_day + v } else { v })
    };
    let s = to_s(start_str)?;
    let e = to_s(end_str)?;
    Ok((0.5 * (s + e), (e - s).abs()))
}

fn pad_entry_timerange(
    entry: &mut FlagCmdEntry,
    [before, after]: [f64; 2],
) -> Result<(), FlaggingError> {
    if entry.timerange.is_empty() {
        return Ok(());
    }
    let Some((start, end)) = entry.timerange.split_once('~') else {
        return Ok(());
    };
    let sec = Unit::new("s").expect("s");
    let deg = Unit::new("deg").expect("deg");
    let shift = |text: &str, delta: f64| -> Result<String, FlaggingError> {
        let q = Quantity::read(text.trim()).map_err(|_| FlaggingError::MutateFlags {
            path: String::new(),
            reason: format!("invalid timerange {text:?}"),
        })?;
        let v = q
            .get_value_in(&sec)
            .or_else(|_| q.get_value_in(&deg).map(|d| d * 240.0))
            .map_err(|_| FlaggingError::MutateFlags {
                path: String::new(),
                reason: format!("invalid timerange unit {text:?}"),
            })?;
        let days = (v + delta) / 86_400.0;
        let fmt = if text.bytes().filter(|&b| b == b'/').count() == 3 {
            YMD
        } else {
            TIME
        };
        Ok(format_time(days, fmt, 9))
    };
    let padded = format!("{}~{}", shift(start, -before)?, shift(end, after)?);
    entry.timerange = padded.clone();
    entry.time += 0.5 * (after - before);
    entry.interval += before + after;
    entry
        .params
        .insert("timerange".to_owned(), FlagCmdParam::String(padded.clone()));
    if let Some(pos) = entry.command.find("timerange=") {
        let before_part = &entry.command[..pos];
        let rest = &entry.command[pos + "timerange=".len()..];
        let tail = match rest.strip_prefix('\'') {
            Some(after_q) => after_q.split_once('\'').map(|(_, r)| r).unwrap_or(""),
            None => rest.split_once(' ').map(|(_, r)| r).unwrap_or(""),
        };
        entry.command = format!("{before_part}timerange='{padded}'{tail}");
    }
    Ok(())
}
