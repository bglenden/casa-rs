// SPDX-License-Identifier: LGPL-3.0-or-later
//! `flagmanager` CLI shell.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::ms::flagmanager::task_front_end();
    casars_cli::logging::run_binary(&front_end)
}
