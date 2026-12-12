// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task adapter for `sdpolaverage`.

use std::path::Path;

use casa_contracts::CasaValue;
use casa_singledish::{SingleDishPolAverage, polarization_average};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::{single_dish_task_front_end, single_dish_task_history};

/// The front end of the `sdpolaverage` binary.
pub fn sdpolaverage_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    single_dish_task_front_end("sdpolaverage", run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let infile = task.input_path("infile")?;
    if infile.as_os_str().is_empty() {
        return Err(TaskFailure::validation(
            "the infile parameter must be a path that exists ('' does not exist)",
        )
        .at("infile"));
    }
    let datacolumn = task
        .text("datacolumn")?
        .unwrap_or_else(|| "data".to_owned());
    let antenna = task.text("antenna")?.unwrap_or_default();
    let field = task.text("field")?.unwrap_or_default();
    let spw = task.text("spw")?.unwrap_or_default();
    let timerange = task.text("timerange")?.unwrap_or_default();
    let scan = task.text("scan")?.unwrap_or_default();
    let intent = task.text("intent")?.unwrap_or_default();
    let polaverage = task.text("polaverage")?.unwrap_or_default();
    let outfile = task.file_text("outfile")?.unwrap_or_default();

    let report = polarization_average(&SingleDishPolAverage {
        infile: &infile,
        datacolumn: &datacolumn,
        antenna: &antenna,
        field: &field,
        spw: &spw,
        timerange: &timerange,
        scan: &scan,
        intent: &intent,
        polaverage: &polaverage,
        outfile: Path::new(&outfile),
        history: Some(single_dish_task_history(task)),
    })
    .map_err(TaskFailure::execution)?;

    TaskSuccess::new(
        CasaValue::None,
        &serde_json::json!({
            "outfile": report.output_ms,
            "row_count": report.row_count,
        }),
    )
}
