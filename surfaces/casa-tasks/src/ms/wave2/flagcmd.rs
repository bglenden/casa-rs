// SPDX-License-Identifier: LGPL-3.0-or-later
//! `flagcmd` - CASA FLAG_CMD flagging commands task.

use std::path::PathBuf;

use casa_contracts::{CasaEntry, CasaKey, CasaValue, ParameterValue};
use casa_flagging::{
    FlagCmdAction, FlagCmdInputMode, FlagCmdListInput, FlagCmdOptions, FlagCmdOutcome, flag_cmd,
};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, ms_wave2_front_end, ms_wave2_success, param_value_to_string, wave2_cancel,
    wave2_string_list,
};

/// The front end of the `flagcmd` binary.
pub fn flagcmd_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("flagcmd", &["flagcmd"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let inpmode_str = task.required_text("inpmode")?;
    let inpmode = match inpmode_str.trim().to_ascii_lowercase().as_str() {
        "table" => FlagCmdInputMode::Table,
        "list" => FlagCmdInputMode::List,
        "xml" => FlagCmdInputMode::Xml,
        other => {
            return Err(TaskFailure::validation(format!("unallowed value {other}")).at("inpmode"));
        }
    };
    let action_str = task.required_text("action")?;
    let action = match action_str.trim().to_ascii_lowercase().as_str() {
        "apply" => FlagCmdAction::Apply,
        "unapply" => FlagCmdAction::Unapply,
        "list" => FlagCmdAction::List,
        "clear" => FlagCmdAction::Clear,
        "plot" => FlagCmdAction::Plot,
        "extract" => FlagCmdAction::Extract,
        other => {
            return Err(TaskFailure::validation(format!("unallowed value {other}")).at("action"));
        }
    };

    let (inpfile_path, inpfile_list) = parse_inpfile(task, &inpmode)?;
    let tablerows = parse_usize_list(task, "tablerows")?;
    let rowlist = parse_usize_list(task, "rowlist")?;
    let reasons = wave2_string_list(task, "reason")?;
    let tbuff = parse_tbuff(task)?;
    let ants = wave2_string_list(task, "ants")?
        .into_iter()
        .flat_map(|s| {
            s.split(',')
                .map(str::trim)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|s| !s.is_empty())
        .collect();
    let plotfile = task
        .text("plotfile")?
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let outfile = task
        .text("outfile")?
        .filter(|s| !s.trim().is_empty())
        .map(|s| task.io_path(&s));

    let outcome = flag_cmd(&FlagCmdOptions {
        vis: vis.clone(),
        inpmode,
        inpfile_path,
        inpfile_list,
        tablerows,
        reasons,
        useapplied: task.flag("useapplied")?,
        tbuff,
        ants,
        action,
        flagbackup: task.flag("flagbackup")?,
        clearall: task.flag("clearall")?,
        rowlist,
        plotfile,
        savepars: task.flag("savepars")?,
        outfile,
        overwrite: task.flag("overwrite")?,
        cancellation: wave2_cancel(task),
    })
    .map_err(|err| TaskFailure::execution(err.to_string()))?;

    let mut plot_details: Option<serde_json::Value> = None;
    let value = match outcome {
        FlagCmdOutcome::Done { .. } => CasaValue::None,
        FlagCmdOutcome::Plot(plot) => {
            let plotfiles: Vec<String> = plot
                .plotfiles
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
            let entries_json: Vec<serde_json::Value> = plot
                .entries
                .iter()
                .map(|entry| {
                    serde_json::json!({
                        "antenna": entry.antenna,
                        "time": entry.time,
                        "interval": entry.interval,
                        "reason": entry.reason,
                    })
                })
                .collect();
            plot_details = Some(serde_json::json!({
                "plotfiles": plotfiles,
                "ms_start_mjd_s": plot.ms_start_mjd_s,
                "ms_end_mjd_s": plot.ms_end_mjd_s,
                "antennas": plot.antennas,
                "entries": entries_json,
            }));
            CasaValue::dict([(
                "plotfiles",
                CasaValue::List {
                    items: plotfiles.into_iter().map(CasaValue::string).collect(),
                },
            )])
        }
        FlagCmdOutcome::Extracted(entries) => {
            let dict_entries = entries
                .into_iter()
                .map(|entry| CasaEntry {
                    key: CasaKey::Int(entry.row_index as i64),
                    value: CasaValue::dict([
                        ("id", CasaValue::string(entry.id)),
                        ("mode", CasaValue::string(entry.mode)),
                        ("antenna", CasaValue::string(entry.antenna)),
                        ("timerange", CasaValue::string(entry.timerange)),
                        ("time", CasaValue::float(entry.time)),
                        ("interval", CasaValue::float(entry.interval)),
                        ("type", CasaValue::string(entry.cmd_type)),
                        ("reason", CasaValue::string(entry.reason)),
                        (
                            "level",
                            CasaValue::Int {
                                value: i64::from(entry.level),
                            },
                        ),
                        (
                            "severity",
                            CasaValue::Int {
                                value: i64::from(entry.severity),
                            },
                        ),
                        (
                            "applied",
                            CasaValue::Bool {
                                value: entry.applied,
                            },
                        ),
                        ("command", CasaValue::string(entry.command)),
                    ]),
                })
                .collect();
            CasaValue::Dict {
                entries: dict_entries,
            }
        }
    };
    let mut payload = serde_json::json!({ "vis": vis.display().to_string(), "action": action_str });
    if let (Some(map), Some(plot)) = (payload.as_object_mut(), plot_details) {
        map.insert("plot".to_string(), plot);
    }
    ms_wave2_success(value, MsWave2TaskResult::Flagcmd, payload)
}

fn parse_inpfile(
    task: &TaskInvocation<'_>,
    inpmode: &FlagCmdInputMode,
) -> Result<(Option<PathBuf>, FlagCmdListInput), TaskFailure> {
    let Some(val) = task.value("inpfile") else {
        return Ok((None, FlagCmdListInput::Empty));
    };
    match inpmode {
        FlagCmdInputMode::Table | FlagCmdInputMode::Xml => {
            let text = param_value_to_string("inpfile", val)?;
            let path = (!text.trim().is_empty()).then(|| task.io_path(text));
            Ok((path, FlagCmdListInput::Empty))
        }
        FlagCmdInputMode::List => match val {
            ParameterValue::String(s) if s.trim().is_empty() => Ok((None, FlagCmdListInput::Empty)),
            ParameterValue::String(s) => Ok((None, FlagCmdListInput::File(task.io_path(s)))),
            ParameterValue::EmptyArray { .. } => Ok((None, FlagCmdListInput::Empty)),
            ParameterValue::Array(items) if items.is_empty() => Ok((None, FlagCmdListInput::Empty)),
            ParameterValue::Array(items) => {
                let strings: Vec<String> = items
                    .iter()
                    .map(|item| param_value_to_string("inpfile", item))
                    .collect::<Result<Vec<_>, _>>()?;
                if let Some(first) = strings.first()
                    && task.io_path(first).is_file()
                {
                    let resolved = strings
                        .into_iter()
                        .map(|s| task.io_path(&s).to_string_lossy().into_owned())
                        .collect();
                    return Ok((None, FlagCmdListInput::Items(resolved)));
                }
                Ok((None, FlagCmdListInput::Items(strings)))
            }
            other => {
                let text = param_value_to_string("inpfile", other)?;
                if text.trim().is_empty() {
                    Ok((None, FlagCmdListInput::Empty))
                } else {
                    Ok((None, FlagCmdListInput::File(task.io_path(text))))
                }
            }
        },
    }
}

fn parse_usize_list(task: &TaskInvocation<'_>, name: &str) -> Result<Vec<usize>, TaskFailure> {
    let Some(val) = task.value(name) else {
        return Ok(Vec::new());
    };
    fn one(name: &str, v: &ParameterValue) -> Result<Option<usize>, TaskFailure> {
        match v {
            ParameterValue::Integer(i) => usize::try_from(*i).map(Some).map_err(|_| {
                TaskFailure::validation(format!("{name} must be nonnegative")).at(name)
            }),
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => one(name, inner),
            ParameterValue::EmptyArray { .. } => Ok(None),
            other => Err(TaskFailure::validation(format!(
                "parameter {name:?} expected integer(s), got {other:?}"
            ))
            .at(name)),
        }
    }
    match val {
        ParameterValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                if let Some(n) = one(name, item)? {
                    out.push(n);
                }
            }
            Ok(out)
        }
        other => Ok(one(name, other)?.into_iter().collect()),
    }
}

fn parse_tbuff(task: &TaskInvocation<'_>) -> Result<[f64; 2], TaskFailure> {
    let Some(val) = task.value("tbuff") else {
        return Ok([0.0, 0.0]);
    };
    fn one(v: &ParameterValue) -> Result<f64, TaskFailure> {
        match v {
            ParameterValue::Float(f) => Ok(*f),
            ParameterValue::Integer(i) => Ok(*i as f64),
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => one(inner),
            other => Err(TaskFailure::validation(format!("invalid tbuff {other:?}")).at("tbuff")),
        }
    }
    match val {
        ParameterValue::Array(items) if items.is_empty() => Ok([0.0, 0.0]),
        ParameterValue::Array(items) if items.len() == 1 => {
            let t = one(&items[0])?;
            Ok([t, t])
        }
        ParameterValue::Array(items) if items.len() == 2 => Ok([one(&items[0])?, one(&items[1])?]),
        ParameterValue::Array(_) => {
            Err(TaskFailure::validation("tbuff accepts 1 or 2 floats").at("tbuff"))
        }
        ParameterValue::EmptyArray { .. } => Ok([0.0, 0.0]),
        other => {
            let t = one(other)?;
            Ok([t, t])
        }
    }
}
