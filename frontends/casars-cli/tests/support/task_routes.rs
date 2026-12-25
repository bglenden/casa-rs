// SPDX-License-Identifier: LGPL-3.0-or-later

#[path = "json_run.rs"]
mod task_process;
use std::path::Path;
use std::process::Command;

use casa_contracts::{ParameterValue, TaskReply};
use serde_json::Value;

pub fn json_run(binary: &str, surface: &str, values: Value, workspace: &Path) -> TaskReply {
    task_process::run(&mut Command::new(binary), workspace, surface, values).1
}

/// Exercise both routes for a read-only task. Check the result tag independently
/// because both routes could be wired to the same wrong handler.
pub fn read_both(binary: &str, surface: &str, values: Value, workspace: &Path) -> [Value; 2] {
    let Some(ParameterValue::Table(parameters)) = ParameterValue::from_plain_json(&values) else {
        panic!("expected task parameters: {values}");
    };
    let cli = json_run(binary, surface, values, workspace);
    let (native, _) = casa_tasks::run_task_in_process(
        surface,
        parameters,
        &Default::default(),
        &Default::default(),
        workspace,
        &Default::default(),
    );
    [cli, native].map(|reply| {
        assert_eq!(reply.surface(), surface);
        let TaskReply::Succeeded { value, result, .. } = reply else {
            panic!("{surface}: {reply:?}");
        };
        assert_eq!(result["kind"], surface);
        value.to_plain_json()
    })
}
