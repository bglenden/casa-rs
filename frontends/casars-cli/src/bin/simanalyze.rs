// SPDX-License-Identifier: LGPL-3.0-or-later
//! `simanalyze` — native imaging and analysis of simulation projects.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::simulation::simanalyze_front_end();
    casars_cli::logging::run_binary(&front_end)
}
