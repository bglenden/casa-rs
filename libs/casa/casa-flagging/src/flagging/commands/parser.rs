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
    ShadowAntenna, TfcropFit, TfcropOptions, TfcropPasses, TfcropWindowStats,
};

/// Parse a file, list of files, or list of command strings into [`FlagCmdEntry`] records.
pub fn parse_flag_cmd_list(
    input: &FlagCmdListInput,
    ms_start_mjd_s: f64,
    ms_end_mjd_s: f64,
    reasons: &[String],
    tbuff: [f64; 2],
) -> Result<Vec<FlagCmdEntry>, FlaggingError> {
    if !tbuff[0].is_finite() || !tbuff[1].is_finite() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "tbuff values must be finite, got {tbuff:?}"
        )));
    }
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
        if raw.contains('\n') || raw.contains('\r') || raw.contains('\0') {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Flag command line {idx} contains embedded newline or NUL control character"
            )));
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut entry = parse_single_command_line(idx, trimmed, ms_start_mjd_s, ms_end_mjd_s)?;
        if tbuff[0] != 0.0 || tbuff[1] != 0.0 {
            pad_entry_timerange(&mut entry, tbuff, ms_start_mjd_s)?;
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
    if line.contains('\n') || line.contains('\r') || line.contains('\0') {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Flag command line {index} contains embedded control character"
        )));
    }
    let tokens = split_key_value_tokens(line)?;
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
    let mut command_tokens: Vec<(String, String)> = Vec::new();
    let mut params = BTreeMap::new();

    for token in tokens {
        if token.starts_with('#') {
            break;
        }
        let Some((key_raw, val_raw)) = token.split_once('=') else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Not a key=val pair in flag command: {token:?}"
            )));
        };
        let key = key_raw.trim().to_owned();
        if key.is_empty() {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Empty parameter key in flag command token: {token:?}"
            )));
        }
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
                    level = i32::try_from(*v).map_err(|_| {
                        FlaggingError::InvalidFlagCmd(format!("level={v} overflows i32"))
                    })?;
                }
            }
            "severity" => {
                if let FlagCmdParam::Int(v) = &parsed {
                    severity = i32::try_from(*v).map_err(|_| {
                        FlaggingError::InvalidFlagCmd(format!("severity={v} overflows i32"))
                    })?;
                }
            }
            "time" => {
                time = param_as_finite_f64(&parsed, "time")?;
            }
            "interval" => {
                interval = param_as_finite_f64(&parsed, "interval")?;
            }
            _ => {
                if key == "id" {
                    match &parsed {
                        FlagCmdParam::String(s) => id = s.clone(),
                        FlagCmdParam::Int(v) => id = v.to_string(),
                        _ => {}
                    }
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
                } else if key == "unflag"
                    && let FlagCmdParam::Bool(u) = parsed
                {
                    cmd_type = if u { "UNFLAG" } else { "FLAG" }.to_owned();
                }
                let formatted = format!("{key}={val_trimmed}");
                if let Some(existing) = command_tokens.iter_mut().find(|(k, _)| k == &key) {
                    existing.1 = formatted;
                } else {
                    command_tokens.push((key.clone(), formatted));
                }
                params.insert(key, parsed);
            }
        }
    }

    let command = command_tokens
        .into_iter()
        .map(|(_, tok)| tok)
        .collect::<Vec<_>>()
        .join(" ");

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
        command,
        params,
    })
}

pub(super) fn parse_command_assignments(
    command: &str,
) -> Result<BTreeMap<String, FlagCmdParam>, FlaggingError> {
    let mut params = BTreeMap::new();
    for token in split_key_value_tokens(command)? {
        if token.starts_with('#') {
            break;
        }
        let Some((key_raw, val_raw)) = token.split_once('=') else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Not a key=val pair in flag command: {token:?}"
            )));
        };
        let key = key_raw.trim().to_owned();
        if key.is_empty() {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Empty parameter key in flag command token: {token:?}"
            )));
        }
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
    for key in entry.params.keys() {
        if !is_known_flagcmd_key(key) {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Unknown flagcmd parameter {key:?}"
            )));
        }
    }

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

    populate_mode_specific_params(entry, &mut req)?;
    Ok(req)
}

fn populate_mode_specific_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    populate_clip_and_geometric_params(entry, req)?;
    populate_timing_and_extend_params(entry, req)?;
    if req.mode == FlagDataMode::Tfcrop {
        populate_tfcrop_params(entry, req)?;
    }
    if req.mode == FlagDataMode::Rflag {
        populate_rflag_params(entry, req)?;
    }
    if req.mode == FlagDataMode::Summary {
        populate_summary_params(entry, req)?;
    }
    Ok(())
}

fn populate_clip_and_geometric_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    if let Some(param) = entry.params.get("clipminmax") {
        match param {
            FlagCmdParam::Floats(bounds) if bounds.is_empty() => {}
            FlagCmdParam::Floats(bounds)
                if bounds.len() == 2 && bounds[0].is_finite() && bounds[1].is_finite() =>
            {
                req.clipminmax = Some([bounds[0], bounds[1]]);
            }
            _ => {
                return Err(FlaggingError::InvalidFlagCmd(
                    "clipminmax must be an empty list or two finite numbers".to_owned(),
                ));
            }
        }
    }
    if let Some(outside) = get_bool_param(entry, "clipoutside") {
        req.clipoutside = Some(outside);
    }
    if let Some(zeros) = get_bool_param(entry, "clipzeros") {
        req.clipzeros = zeros;
    }
    if let Some(true) = get_bool_param(entry, "channelavg") {
        req.clip_channel_bins = Some(parse_chanbin_param(entry.params.get("chanbin"))?);
    }
    if let Some(true) = get_bool_param(entry, "timeavg") {
        req.clip_time_bin = get_str_param(entry, "timebin");
    }

    if let Some(interval) = get_f64_param(entry, "quackinterval")? {
        req.quackinterval = interval;
    }
    if let Some(mode_s) = get_str_param(entry, "quackmode") {
        req.quackmode = match mode_s.as_str() {
            "beg" => QuackMode::Beg,
            "endb" => QuackMode::End,
            "end" => QuackMode::BeforeEnd,
            "tail" => QuackMode::Tail,
            _ => QuackMode::Disabled,
        };
    }
    if let Some(inc) = get_bool_param(entry, "quackincrement") {
        req.quackincrement = inc;
    }

    if let Some(lo) = get_f64_param(entry, "lowerlimit")? {
        req.elevation_limits_deg[0] = lo;
    }
    if let Some(hi) = get_f64_param(entry, "upperlimit")? {
        req.elevation_limits_deg[1] = hi;
    }
    if let Some(tol) = get_f64_param(entry, "tolerance")? {
        req.shadow.tolerance_m = tol;
    }
    if let Some(FlagCmdParam::Antennas(ants)) = entry.params.get("addantenna") {
        req.shadow.additional = ants.clone();
    }
    if let Some(ref_ant) = get_str_param(entry, "antint_ref_antenna") {
        req.antint.reference_antenna = ref_ant;
    }
    if let Some(frac) = get_f64_param(entry, "minchanfrac")? {
        req.antint.min_channel_fraction = frac;
    }
    if let Some(verbose) = get_bool_param(entry, "verbose") {
        req.antint.verbose = verbose;
    }
    Ok(())
}

fn populate_timing_and_extend_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    if let Some(ntime_param) = entry.params.get("ntime") {
        req.time_chunk = parse_ntime_param(ntime_param)?;
    }
    if let Some(combinescans) = get_bool_param(entry, "combinescans") {
        req.combinescans = combinescans;
    }
    if req.mode == FlagDataMode::Extend {
        // CASA flagdata/flagcmd defaults for mode='extend'.
        req.extendpols = true;
        req.growtime = 50.0;
        req.growfreq = 50.0;
    }
    if let Some(extend) = get_bool_param(entry, "extendflags") {
        req.extendflags = extend;
    }
    if let Some(v) = get_bool_param(entry, "extendpols") {
        req.extendpols = v;
    }
    if let Some(v) = get_bool_param(entry, "growaround") {
        req.growaround = v;
    }
    if let Some(v) = get_bool_param(entry, "flagneartime") {
        req.flagneartime = v;
    }
    if let Some(v) = get_bool_param(entry, "flagnearfreq") {
        req.flagnearfreq = v;
    }
    if let Some(v) = get_f64_param(entry, "growtime")? {
        req.growtime = v;
    }
    if let Some(v) = get_f64_param(entry, "growfreq")? {
        req.growfreq = v;
    }
    Ok(())
}

fn populate_tfcrop_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    if let Some(v) = get_f64_param(entry, "timecutoff")? {
        req.timecutoff = v;
    }
    if let Some(v) = get_f64_param(entry, "freqcutoff")? {
        req.freqcutoff = v;
    }
    let mut tfcrop = TfcropOptions::default();
    if let Some(s) = get_str_param(entry, "timefit") {
        tfcrop.time_fit = match s.as_str() {
            "line" => TfcropFit::Line,
            _ => TfcropFit::Poly,
        };
    }
    if let Some(s) = get_str_param(entry, "freqfit") {
        tfcrop.frequency_fit = match s.as_str() {
            "line" => TfcropFit::Line,
            _ => TfcropFit::Poly,
        };
    }
    if let Some(s) = get_str_param(entry, "flagdimension") {
        tfcrop.passes = match s.as_str() {
            "freq" => TfcropPasses::Frequency,
            "time" => TfcropPasses::Time,
            "freqtime" => TfcropPasses::FrequencyThenTime,
            "timefreq" => TfcropPasses::TimeThenFrequency,
            other => {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Unsupported tfcrop flagdimension {other:?}"
                )));
            }
        };
    }
    if let Some(m) = get_i64_param(entry, "maxnpieces")? {
        tfcrop.max_pieces = usize::try_from(m).unwrap_or(0);
    }
    if let Some(h) = get_i64_param(entry, "halfwin")? {
        tfcrop.half_window = usize::try_from(h).unwrap_or(0);
    }
    if let Some(s) = get_str_param(entry, "usewindowstats") {
        tfcrop.window_stats = match s.as_str() {
            "none" => TfcropWindowStats::None,
            "sum" => TfcropWindowStats::Sum,
            "std" => TfcropWindowStats::Std,
            "both" => TfcropWindowStats::Both,
            _ => TfcropWindowStats::None,
        };
    }
    req.tfcrop = Some(tfcrop);
    Ok(())
}

fn populate_rflag_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    if let Some(v) = get_f64_param(entry, "timedevscale")? {
        req.timedevscale = v;
    }
    if let Some(v) = get_f64_param(entry, "freqdevscale")? {
        req.freqdevscale = v;
    }
    if let Some(v) = get_f64_param(entry, "spectralmax")? {
        req.spectralmax = v;
    }
    if let Some(v) = get_f64_param(entry, "spectralmin")? {
        req.spectralmin = v;
    }
    if let Some(w) = get_i64_param(entry, "winsize")? {
        if w <= 0 {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "winsize must be positive, got {w}"
            )));
        }
        let win = usize::try_from(w)
            .map_err(|_| FlaggingError::InvalidFlagCmd(format!("winsize={w} overflows usize")))?;
        req.rflag_window = Some(win);
    }
    apply_rflag_threshold_param(
        "timedev",
        entry.params.get("timedev"),
        &mut req.timedev,
        &mut req.timedev_by_field_spw,
    )?;
    apply_rflag_threshold_param(
        "freqdev",
        entry.params.get("freqdev"),
        &mut req.freqdev,
        &mut req.freqdev_by_field_spw,
    )?;
    Ok(())
}

fn populate_summary_params(
    entry: &FlagCmdEntry,
    req: &mut FlagDataRequest,
) -> Result<(), FlaggingError> {
    if let Some(v) = get_bool_param(entry, "spwchan") {
        req.summary_options.spwchan = v;
    }
    if let Some(v) = get_bool_param(entry, "spwcorr") {
        req.summary_options.spwcorr = v;
    }
    if let Some(v) = get_bool_param(entry, "basecnt") {
        req.summary_options.basecnt = v;
    }
    if let Some(v) = get_bool_param(entry, "fieldcnt") {
        req.summary_options.fieldcnt = v;
    }
    if let Some(v) = get_f64_param(entry, "minrel")? {
        req.summary_options.minrel = v;
    }
    if let Some(v) = get_f64_param(entry, "maxrel")? {
        req.summary_options.maxrel = v;
    }
    if let Some(v) = get_i64_param(entry, "minabs")? {
        req.summary_options.minabs = v;
    }
    if let Some(v) = get_i64_param(entry, "maxabs")? {
        req.summary_options.maxabs = v;
    }
    Ok(())
}

fn apply_rflag_threshold_param(
    key: &str,
    param: Option<&FlagCmdParam>,
    scalar: &mut Option<f64>,
    map: &mut BTreeMap<(i32, i32), f64>,
) -> Result<(), FlaggingError> {
    match param {
        None => Ok(()),
        Some(FlagCmdParam::Float(v)) if v.is_finite() => {
            *scalar = Some(*v);
            Ok(())
        }
        Some(FlagCmdParam::Int(v)) => {
            *scalar = Some(*v as f64);
            Ok(())
        }
        Some(FlagCmdParam::DevTriples(triples)) => {
            for &[fid, spw, val] in triples {
                let fid_i = checked_f64_to_i32(fid, key)?;
                let spw_i = checked_f64_to_i32(spw, key)?;
                if !val.is_finite() {
                    return Err(FlaggingError::InvalidFlagCmd(format!(
                        "{key} threshold must be finite"
                    )));
                }
                map.insert((fid_i, spw_i), val);
            }
            Ok(())
        }
        Some(FlagCmdParam::String(s)) if s.is_empty() => Ok(()),
        Some(FlagCmdParam::Floats(v)) if v.is_empty() => Ok(()),
        Some(_) => Err(FlaggingError::InvalidFlagCmd(format!(
            "Invalid {key} parameter value"
        ))),
    }
}

fn parse_ntime_param(param: &FlagCmdParam) -> Result<Option<f64>, FlaggingError> {
    match param {
        FlagCmdParam::Float(v) => {
            if !v.is_finite() || *v <= 0.0 {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Parameter ntime must be finite and > 0, got {v}"
                )));
            }
            Ok(Some(*v))
        }
        FlagCmdParam::Int(v) => {
            if *v <= 0 {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Parameter ntime must be > 0, got {v}"
                )));
            }
            Ok(Some(*v as f64))
        }
        FlagCmdParam::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("scan") {
                return Ok(None);
            }
            let q = Quantity::read(trimmed).map_err(|_| {
                FlaggingError::InvalidFlagCmd(format!("Invalid ntime quantity {trimmed:?}"))
            })?;
            let sec = Unit::new("s").expect("s");
            let val = if q.unit().name().is_empty() {
                q.value()
            } else {
                q.get_value_in(&sec).map_err(|_| {
                    FlaggingError::InvalidFlagCmd(format!("Invalid ntime unit in {trimmed:?}"))
                })?
            };
            if !val.is_finite() || val <= 0.0 {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Parameter ntime must be finite and > 0, got {trimmed:?}"
                )));
            }
            Ok(Some(val))
        }
        _ => Err(FlaggingError::InvalidFlagCmd(
            "Invalid ntime parameter type".to_owned(),
        )),
    }
}

fn parse_chanbin_param(param: Option<&FlagCmdParam>) -> Result<Vec<u32>, FlaggingError> {
    let Some(param) = param else {
        return Ok(vec![1]);
    };
    match param {
        FlagCmdParam::Int(v) => {
            let bin = u32::try_from(*v).map_err(|_| {
                FlaggingError::InvalidFlagCmd(format!("chanbin={v} out of u32 range"))
            })?;
            Ok(vec![bin])
        }
        FlagCmdParam::Floats(vals) if !vals.is_empty() => {
            let mut out = Vec::with_capacity(vals.len());
            for &v in vals {
                let i = checked_f64_to_i64(v, "chanbin")?;
                let bin = u32::try_from(i).map_err(|_| {
                    FlaggingError::InvalidFlagCmd(format!("chanbin={v} out of u32 range"))
                })?;
                out.push(bin);
            }
            Ok(out)
        }
        _ => Err(FlaggingError::InvalidFlagCmd(
            "chanbin must be a non-negative integer or list of integers".to_owned(),
        )),
    }
}

fn get_str_param(entry: &FlagCmdEntry, key: &str) -> Option<String> {
    match entry.params.get(key) {
        Some(FlagCmdParam::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

fn get_bool_param(entry: &FlagCmdEntry, key: &str) -> Option<bool> {
    match entry.params.get(key) {
        Some(FlagCmdParam::Bool(b)) => Some(*b),
        _ => None,
    }
}

fn get_f64_param(entry: &FlagCmdEntry, key: &str) -> Result<Option<f64>, FlaggingError> {
    match entry.params.get(key) {
        None => Ok(None),
        Some(param) => Ok(Some(param_as_finite_f64(param, key)?)),
    }
}

fn get_i64_param(entry: &FlagCmdEntry, key: &str) -> Result<Option<i64>, FlaggingError> {
    match entry.params.get(key) {
        None => Ok(None),
        Some(FlagCmdParam::Int(v)) => Ok(Some(*v)),
        Some(FlagCmdParam::Float(v)) => Ok(Some(checked_f64_to_i64(*v, key)?)),
        Some(_) => Err(FlaggingError::InvalidFlagCmd(format!(
            "Parameter {key} must be an integer"
        ))),
    }
}

fn param_as_finite_f64(param: &FlagCmdParam, key: &str) -> Result<f64, FlaggingError> {
    let v = match param {
        FlagCmdParam::Float(v) => *v,
        FlagCmdParam::Int(v) => *v as f64,
        _ => {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Parameter {key} must be numeric"
            )));
        }
    };
    if !v.is_finite() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Parameter {key} must be finite"
        )));
    }
    Ok(v)
}

fn checked_f64_to_i64(v: f64, key: &str) -> Result<i64, FlaggingError> {
    if !v.is_finite() || v.fract() != 0.0 || v < (i64::MIN as f64) || v >= (i64::MAX as f64) {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Parameter {key}={v} must be an exact integer"
        )));
    }
    Ok(v as i64)
}

fn checked_f64_to_i32(v: f64, key: &str) -> Result<i32, FlaggingError> {
    if !v.is_finite() || v.fract() != 0.0 || v < f64::from(i32::MIN) || v > f64::from(i32::MAX) {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Parameter {key} index {v} must be a finite i32"
        )));
    }
    Ok(v as i32)
}

fn is_known_flagcmd_key(key: &str) -> bool {
    const KEYS: &str = "action addantenna agentname antenna antint_ref_antenna applied array \
        autocorr basecnt chanbin channelavg clipminmax clipoutside clipzeros cmdreason \
        combinescans correlation datacolumn display expr extendflags extendpols feed field \
        fieldcnt flagbackup flagdimension flagnearfreq flagneartime freqcutoff freqdev \
        freqdevscale freqfit growaround growfreq growtime halfwin id inpfile intent interval \
        level lowerlimit maxabs maxnpieces maxrel minabs minchanfrac minrel mode msselect name \
        ntime observation outfile quackincrement quackinterval quackmode reason savepars scan \
        severity spectralmax spectralmin spw spwchan spwcorr tbuff time timeavg timebin \
        timecutoff timedev timedevscale timefit timerange tolerance unflag upperlimit \
        usewindowstats uvrange verbose vis winsize writeflags";
    !key.is_empty() && KEYS.split_ascii_whitespace().any(|k| k == key)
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

fn split_key_value_tokens(line: &str) -> Result<Vec<String>, FlaggingError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut bracket_depth = 0usize;
    let mut brace_depth = 0usize;

    for ch in line.chars() {
        match quote {
            Some(q) => {
                current.push(ch);
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == q {
                    quote = None;
                }
            }
            None => match ch {
                '#' if bracket_depth == 0 && brace_depth == 0 && current.is_empty() => {
                    break;
                }
                '\'' | '"' => {
                    quote = Some(ch);
                    current.push(ch);
                }
                '[' => {
                    bracket_depth += 1;
                    current.push(ch);
                }
                ']' => {
                    if bracket_depth == 0 {
                        return Err(FlaggingError::InvalidFlagCmd(format!(
                            "Unmatched ']' in flag command: {line:?}"
                        )));
                    }
                    bracket_depth -= 1;
                    current.push(ch);
                }
                '{' => {
                    brace_depth += 1;
                    current.push(ch);
                }
                '}' => {
                    if brace_depth == 0 {
                        return Err(FlaggingError::InvalidFlagCmd(format!(
                            "Unmatched '}}' in flag command: {line:?}"
                        )));
                    }
                    brace_depth -= 1;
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
    if quote.is_some() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Unclosed quote in flag command: {line:?}"
        )));
    }
    if bracket_depth != 0 || brace_depth != 0 {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Unclosed bracket or brace in flag command: {line:?}"
        )));
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

fn parse_param_value(key: &str, raw: &str) -> Result<FlagCmdParam, FlaggingError> {
    let was_quoted = (raw.starts_with('\'') && raw.ends_with('\'') && raw.len() >= 2)
        || (raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2);
    let unquoted = unquote_param_value(raw);
    if key == "addantenna" {
        if unquoted.starts_with('{') {
            return Ok(FlagCmdParam::Antennas(parse_antenna_dict(&unquoted)?));
        }
        if !unquoted.is_empty() {
            return Ok(FlagCmdParam::Antennas(parse_antenna_file(Path::new(
                &unquoted,
            ))?));
        }
        return Ok(FlagCmdParam::String(String::new()));
    }
    if matches!(key, "timedev" | "freqdev") {
        if unquoted.starts_with('[') {
            return Ok(FlagCmdParam::DevTriples(parse_dev_triples(&unquoted)?));
        }
        if let Ok(v) = unquoted.parse::<f64>() {
            if !v.is_finite() {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Non-finite float {raw:?} for {key}"
                )));
            }
            return Ok(FlagCmdParam::Float(v));
        }
        if !unquoted.is_empty()
            && !unquoted.eq_ignore_ascii_case("true")
            && !unquoted.eq_ignore_ascii_case("false")
        {
            return Ok(FlagCmdParam::DevTriples(parse_dev_file(
                Path::new(&unquoted),
                key,
            )?));
        }
    }
    if !was_quoted && !is_string_only_key(key) {
        if unquoted.eq_ignore_ascii_case("true") {
            return Ok(FlagCmdParam::Bool(true));
        }
        if unquoted.eq_ignore_ascii_case("false") {
            return Ok(FlagCmdParam::Bool(false));
        }
    }
    if raw.starts_with('[') && raw.ends_with(']') {
        let inner = raw[1..raw.len() - 1].trim();
        let mut floats = Vec::new();
        if !inner.is_empty() {
            for part in inner.split(',') {
                let t = part.trim();
                let v = t.parse::<f64>().map_err(|_| {
                    FlaggingError::InvalidFlagCmd(format!(
                        "Invalid numeric list item {t:?} for {key}"
                    ))
                })?;
                if !v.is_finite() {
                    return Err(FlaggingError::InvalidFlagCmd(format!(
                        "Non-finite list item {t:?} for {key}"
                    )));
                }
                floats.push(v);
            }
        }
        return Ok(FlagCmdParam::Floats(floats));
    }
    if !is_string_only_key(key) && !was_quoted {
        if let Ok(v) = unquoted.parse::<i64>() {
            return Ok(FlagCmdParam::Int(v));
        }
        if let Ok(v) = unquoted.parse::<f64>() {
            if !v.is_finite() {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "Non-finite float {raw:?} for {key}"
                )));
            }
            return Ok(FlagCmdParam::Float(v));
        }
    }
    Ok(FlagCmdParam::String(unquoted))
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
            | "flagdimension"
            | "usewindowstats"
            | "name"
            | "expr"
    )
}

fn unquote_param_value(s: &str) -> String {
    let bytes = s.as_bytes();
    let quote = if bytes.len() >= 2
        && ((bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'')
            || (bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"'))
    {
        bytes[0] as char
    } else {
        return s.to_owned();
    };
    let inner = &s[1..s.len() - 1];
    if !inner.contains('\\') {
        return inner.to_owned();
    }
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some(next) if next == quote || next == '\\' => out.push(next),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_dev_triples(raw: &str) -> Result<Vec<[f64; 3]>, FlaggingError> {
    let val: serde_json::Value = serde_json::from_str(&raw.replace('\'', "\""))
        .map_err(|e| FlaggingError::InvalidFlagCmd(format!("parse rflag thresholds {raw}: {e}")))?;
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
        let parsed: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| {
            FlaggingError::InvalidFlagCmd(format!("parse {key} file {}: {e}", path.display()))
        })?;
        if let Some(val) = parsed.as_object().and_then(|map| map.get(key)) {
            out.extend(extract_dev_triples(val)?);
        }
    }
    Ok(out)
}

fn extract_dev_triples(val: &serde_json::Value) -> Result<Vec<[f64; 3]>, FlaggingError> {
    let Some(arr) = val.as_array() else {
        return Err(FlaggingError::InvalidFlagCmd(
            "rflag threshold table must be a JSON array of [field, spw, value] triples".to_owned(),
        ));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(triple) = item.as_array() else {
            return Err(FlaggingError::InvalidFlagCmd(
                "rflag threshold entry must be a 3-element array".to_owned(),
            ));
        };
        if triple.len() != 3 {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "rflag threshold entry has {} elements, expected 3",
                triple.len()
            )));
        }
        let (Some(a), Some(b), Some(c)) =
            (triple[0].as_f64(), triple[1].as_f64(), triple[2].as_f64())
        else {
            return Err(FlaggingError::InvalidFlagCmd(
                "rflag threshold triple values must be numeric".to_owned(),
            ));
        };
        if !a.is_finite() || !b.is_finite() || !c.is_finite() {
            return Err(FlaggingError::InvalidFlagCmd(
                "rflag threshold triple values must be finite".to_owned(),
            ));
        }
        out.push([a, b, c]);
    }
    Ok(out)
}

fn parse_antenna_file(path: &Path) -> Result<Vec<ShadowAntenna>, FlaggingError> {
    let content = fs::read_to_string(path).map_err(|e| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("read addantenna file: {e}"),
    })?;
    let mut ants = Vec::new();
    let mut diameter: Option<f64> = None;
    let mut position: Option<[f64; 3]> = None;
    for line in content.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let Some((k, v)) = t.split_once('=') else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "Invalid addantenna line in {}: {t:?}",
                path.display()
            )));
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
            let d = v.parse::<f64>().map_err(|_| {
                FlaggingError::InvalidFlagCmd(format!("Invalid addantenna diameter {v:?}"))
            })?;
            if !d.is_finite() || d <= 0.0 {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "addantenna diameter must be finite and > 0, got {d}"
                )));
            }
            diameter = Some(d);
        } else if k == "position" {
            let arr: Vec<f64> = serde_json::from_str(v).map_err(|e| {
                FlaggingError::InvalidFlagCmd(format!("Invalid addantenna position {v:?}: {e}"))
            })?;
            if arr.len() != 3 || !arr.iter().all(|x| x.is_finite()) {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "addantenna position must have 3 finite coordinates, got {v:?}"
                )));
            }
            position = Some([arr[0], arr[1], arr[2]]);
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

fn parse_antenna_dict(raw: &str) -> Result<Vec<ShadowAntenna>, FlaggingError> {
    let json_str = raw.replace('\'', "\"");
    let serde_json::Value::Object(map) = serde_json::from_str::<serde_json::Value>(&json_str)
        .map_err(|e| {
            FlaggingError::InvalidFlagCmd(format!("Invalid addantenna dict {raw:?}: {e}"))
        })?
    else {
        return Err(FlaggingError::InvalidFlagCmd(
            "addantenna dict must be a JSON object".to_owned(),
        ));
    };
    let mut ants = Vec::with_capacity(map.len());
    for (name, val) in &map {
        let Some(obj) = val.as_object() else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} must be an object"
            )));
        };
        let Some(d) = obj.get("diameter").and_then(serde_json::Value::as_f64) else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} missing numeric diameter"
            )));
        };
        if !d.is_finite() || d <= 0.0 {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} diameter must be finite and > 0"
            )));
        }
        let Some(pos) = obj.get("position").and_then(serde_json::Value::as_array) else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} missing position array"
            )));
        };
        if pos.len() != 3 {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} position must have 3 coordinates"
            )));
        }
        let (Some(x), Some(y), Some(z)) = (pos[0].as_f64(), pos[1].as_f64(), pos[2].as_f64())
        else {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} position coordinates must be numeric"
            )));
        };
        if !x.is_finite() || !y.is_finite() || !z.is_finite() {
            return Err(FlaggingError::InvalidFlagCmd(format!(
                "addantenna entry {name:?} position coordinates must be finite"
            )));
        }
        ants.push(ShadowAntenna {
            position_m: [x, y, z],
            diameter_m: d,
        });
    }
    Ok(ants)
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
    ms_start_mjd_s: f64,
) -> Result<(), FlaggingError> {
    if entry.timerange.is_empty() {
        return Ok(());
    }
    let Some((start, end)) = entry.timerange.split_once('~') else {
        return Ok(());
    };
    let sec = Unit::new("s").expect("s");
    let deg = Unit::new("deg").expect("deg");
    let ms_day = (ms_start_mjd_s / 86_400.0).floor() * 86_400.0;
    let shift = |text: &str, delta: f64| -> Result<(String, f64), FlaggingError> {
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
        let shifted = v + delta;
        let days = shifted / 86_400.0;
        let fmt = if text.bytes().filter(|&b| b == b'/').count() == 3 {
            YMD
        } else {
            TIME
        };
        let mjd_s = if shifted < 1.0e6 {
            ms_day + shifted
        } else {
            shifted
        };
        Ok((format_time(days, fmt, 9), mjd_s))
    };
    let (padded_start, s_mjd) = shift(start, -before)?;
    let (padded_end, e_mjd) = shift(end, after)?;
    let padded = format!("{padded_start}~{padded_end}");
    entry.timerange = padded.clone();
    entry.time = 0.5 * (s_mjd + e_mjd);
    entry.interval = (e_mjd - s_mjd).abs();
    entry
        .params
        .insert("timerange".to_owned(), FlagCmdParam::String(padded.clone()));
    if let Ok(tokens) = split_key_value_tokens(&entry.command) {
        let rewritten: Vec<String> = tokens
            .into_iter()
            .map(|tok| match tok.split_once('=') {
                Some((k, _)) if k.trim() == "timerange" => format!("timerange='{padded}'"),
                _ => tok,
            })
            .collect();
        entry.command = rewritten.join(" ");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_maps_quackmode_end_and_endb_to_casa_semantics() {
        let e_endb = parse_single_command_line(
            0,
            "mode='quack' quackmode='endb' quackinterval=5.0",
            0.0,
            0.0,
        )
        .unwrap();
        let r_endb =
            build_flag_data_request(&e_endb, FlagDataAction::Flag, false, &[], None).unwrap();
        assert_eq!(r_endb.quackmode, QuackMode::End);

        let e_end = parse_single_command_line(
            0,
            "mode='quack' quackmode='end' quackinterval=5.0",
            0.0,
            0.0,
        )
        .unwrap();
        let r_end =
            build_flag_data_request(&e_end, FlagDataAction::Flag, false, &[], None).unwrap();
        assert_eq!(r_end.quackmode, QuackMode::BeforeEnd);
    }

    #[test]
    fn parser_sets_extend_defaults_tfcrop_flagdimension_and_ntime_units() {
        let e_ext = parse_single_command_line(0, "mode='extend'", 0.0, 0.0).unwrap();
        let r_ext =
            build_flag_data_request(&e_ext, FlagDataAction::Flag, false, &[], None).unwrap();
        assert!(r_ext.extendpols);
        assert_eq!(r_ext.growtime, 50.0);
        assert_eq!(r_ext.growfreq, 50.0);

        let e_tf = parse_single_command_line(
            0,
            "mode='tfcrop' flagdimension='freq' ntime='2min'",
            0.0,
            0.0,
        )
        .unwrap();
        let r_tf = build_flag_data_request(&e_tf, FlagDataAction::Flag, false, &[], None).unwrap();
        assert!(matches!(
            r_tf.tfcrop.unwrap().passes,
            TfcropPasses::Frequency
        ));
        assert_eq!(r_tf.time_chunk, Some(120.0));
    }

    #[test]
    fn parser_handles_escapes_duplicates_rejects_unclosed_unknown_and_injection() {
        let entry = parse_single_command_line(
            0,
            r#"spw='0' spw='1' reason='don\'t flag' unflag=True unflag=False"#,
            0.0,
            0.0,
        )
        .unwrap();
        assert_eq!(entry.reason, "don't flag");
        assert_eq!(entry.cmd_type, "FLAG");
        assert_eq!(entry.command, "spw='1' unflag=False");

        assert!(parse_single_command_line(0, "spw='unclosed", 0.0, 0.0).is_err());
        assert!(parse_single_command_line(0, "clipminmax=[0, 1", 0.0, 0.0).is_err());
        assert!(parse_single_command_line(0, "spw='0'\nscan='2'", 0.0, 0.0).is_err());
        assert!(parse_single_command_line(0, "spw='0' straytoken", 0.0, 0.0).is_err());

        let typo = parse_single_command_line(0, "antena='EA01'", 0.0, 0.0).unwrap();
        let err =
            build_flag_data_request(&typo, FlagDataAction::Flag, false, &[], None).unwrap_err();
        assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");
    }

    #[test]
    fn parser_pads_double_quoted_timerange_without_corrupting_other_keys() {
        let entries = parse_flag_cmd_list(
            &FlagCmdListInput::Items(vec![
                r#"id='timerange=keep' timerange="2020/05/31/00:00:10~2020/05/31/00:00:20""#
                    .to_owned(),
            ]),
            5097600000.0,
            5097600100.0,
            &[],
            [2.0, 3.0],
        )
        .unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].command.contains("id='timerange=keep'"));
        assert!((entries[0].interval - 15.0).abs() < 1e-6);
    }
}
