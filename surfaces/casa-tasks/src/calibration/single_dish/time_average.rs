// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task adapter for `sdtimeaverage`.

use std::path::Path;

use casa_contracts::CasaValue;
use casa_singledish::{SingleDishTimeAverage, time_average};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::{single_dish_task_front_end, single_dish_task_history};

/// The front end of the `sdtimeaverage` binary.
pub fn sdtimeaverage_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    single_dish_task_front_end("sdtimeaverage", run)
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
        .unwrap_or_else(|| "float_data".to_owned());
    let field = task.text("field")?.unwrap_or_default();
    let spw = task.text("spw")?.unwrap_or_default();
    let timerange = task.text("timerange")?.unwrap_or_default();
    let scan = task.text("scan")?.unwrap_or_default();
    let antenna = task.text("antenna")?.unwrap_or_default();
    let timebin = task.text("timebin")?.unwrap_or_else(|| "all".to_owned());
    let timespan = task.text("timespan")?.unwrap_or_else(|| "scan".to_owned());
    let outfile = task.file_text("outfile")?.unwrap_or_default();

    let report = time_average(&SingleDishTimeAverage {
        infile: &infile,
        datacolumn: &datacolumn,
        field: &field,
        spw: &spw,
        timerange: &timerange,
        scan: &scan,
        antenna: &antenna,
        timebin: &timebin,
        timespan: &timespan,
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
