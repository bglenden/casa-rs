// SPDX-License-Identifier: LGPL-3.0-or-later
//! `simobserve` — CASA's simobserve, natively, on the shared task front end.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::simulation::task_front_end();
    casars_cli::logging::run_binary(&front_end)
}
