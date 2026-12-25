// SPDX-License-Identifier: LGPL-3.0-or-later
//! `conjugatevis` CLI shell.

use std::process::ExitCode;

fn main() -> Result<ExitCode, String> {
    let front_end = casa_tasks::ms::ms_wave2_front_end("conjugatevis")?;
    Ok(casars_cli::logging::run_binary(&front_end))
}
