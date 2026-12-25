// SPDX-License-Identifier: LGPL-3.0-or-later
//! `predictcomp` — native calibrator component and visibility prediction task.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::simulation::predictcomp_front_end();
    casars_cli::logging::run_binary(&front_end)
}
