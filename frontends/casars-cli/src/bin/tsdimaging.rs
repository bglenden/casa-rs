// SPDX-License-Identifier: LGPL-3.0-or-later
//! `tsdimaging` — CASA's total-power imaging task CLI shell.

use std::process::ExitCode;

fn main() -> ExitCode {
    if let Err(error) = casars_cli::interrupt::install() {
        eprintln!("tsdimaging: install interrupt handler: {error}");
        return ExitCode::FAILURE;
    }
    let front_end = casa_tasks::imaging::single_dish::tsdimaging_front_end_with_cancel(
        casars_cli::interrupt::token().clone(),
    );
    casars_cli::logging::run_binary(&front_end)
}
