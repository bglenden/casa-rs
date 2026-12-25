// SPDX-License-Identifier: LGPL-3.0-or-later
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use casa_contracts::TaskReply;
use serde_json::{Value, json};

/// Callers select the binary, optional subcommand and environment.
pub fn run(
    command: &mut Command,
    workspace: &Path,
    surface: &str,
    values: Value,
) -> (Output, TaskReply) {
    let mut child = command
        .args(["--json-run", "-"])
        .current_dir(workspace)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("start {command:?}: {error}"));
    let request = json!({"surface": surface, "values": values}).to_string();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(request.as_bytes())
        .unwrap();
    let output = child.wait_with_output().expect("run task binary");
    let reply: TaskReply = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{surface}: {error}\n{output:?}"));
    assert_eq!(reply.surface(), surface);
    assert_eq!(
        output.status.code(),
        Some(reply.exit_code()),
        "{surface}: {output:?}"
    );
    (output, reply)
}
