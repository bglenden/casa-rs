// SPDX-License-Identifier: LGPL-3.0-or-later
//! `sdfixscan` CLI shell.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::calibration::single_dish::sdfixscan_front_end();
    casars_cli::logging::run_binary(&front_end)
}
