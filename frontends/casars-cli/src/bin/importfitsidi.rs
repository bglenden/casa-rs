// SPDX-License-Identifier: LGPL-3.0-or-later
//! `importfitsidi` CLI shell.

use std::process::ExitCode;

fn main() -> Result<ExitCode, String> {
    let front_end = casa_tasks::ms::ms_wave2_front_end("importfitsidi")?;
    Ok(casars_cli::logging::run_binary(&front_end))
}
