// SPDX-License-Identifier: LGPL-3.0-or-later
//! `apparentsens` — CASA's apparent point-source sensitivity task CLI shell.

use std::process::ExitCode;

fn main() -> ExitCode {
    if let Err(error) = casars_cli::interrupt::install() {
        eprintln!("apparentsens: install interrupt handler: {error}");
        return ExitCode::FAILURE;
    }
    let front_end = casa_tasks::imaging::apparentsens::apparentsens_front_end_with_cancel(
        casars_cli::interrupt::token().clone(),
    );
    casars_cli::logging::run_binary(&front_end)
}
