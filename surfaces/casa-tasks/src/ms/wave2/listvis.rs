// SPDX-License-Identifier: LGPL-3.0-or-later
//! `listvis` - CASA MeasurementSet visibility listing task.

use std::path::PathBuf;

use casa_contracts::CasaValue;
use casa_mstransform::tool_lister::{ListVisOptions, list_vis};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_ms_err, ms_wave2_front_end, ms_wave2_success, wave2_param_text,
};

/// The front end of the `listvis` binary.
pub fn listvis_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("listvis", &["listvis"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let pagerows = i32::try_from(task.integer("pagerows")?)
        .map_err(|_| TaskFailure::validation("pagerows out of range").at("pagerows"))?;
    let listfile: Option<PathBuf> = task
        .text("listfile")?
        .filter(|s| !s.trim().is_empty())
        .map(|s| task.io_path(&s));

    let options = ListVisOptions {
        options: task.required_text("options")?,
        data_column: task.required_text("datacolumn")?,
        field: wave2_param_text(task, "field")?,
        spw: wave2_param_text(task, "spw")?,
        select_data: task.flag("selectdata")?,
        antenna: wave2_param_text(task, "antenna")?,
        timerange: wave2_param_text(task, "timerange")?,
        correlation: wave2_param_text(task, "correlation")?,
        scan: wave2_param_text(task, "scan")?,
        feed: wave2_param_text(task, "feed")?,
        array: wave2_param_text(task, "array")?,
        observation: wave2_param_text(task, "observation")?,
        uvrange: wave2_param_text(task, "uvrange")?,
        average: task.text("average")?.unwrap_or_default(),
        show_flags: task.flag("showflags")?,
        page_rows: pagerows,
    };

    if let Some(path) = listfile.as_deref() {
        list_vis(&vis, &options, Some(path), None).map_err(map_ms_err)?;
        let success = ms_wave2_success(
            CasaValue::None,
            MsWave2TaskResult::Listvis,
            serde_json::json!({
                "vis": vis.display().to_string(),
                "listfile": path.display().to_string(),
            }),
        )?;
        Ok(success)
    } else {
        let mut buf = Vec::new();
        list_vis(&vis, &options, None, Some((&mut buf, None))).map_err(map_ms_err)?;
        let text = String::from_utf8_lossy(&buf).into_owned();
        let success = ms_wave2_success(
            CasaValue::None,
            MsWave2TaskResult::Listvis,
            serde_json::json!({ "vis": vis.display().to_string() }),
        )?;
        if text.is_empty() {
            Ok(success)
        } else {
            Ok(success.with_output_line(text.trim_end_matches('\n')))
        }
    }
}
