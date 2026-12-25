// SPDX-License-Identifier: LGPL-3.0-or-later
//! `importfits` CLI shell.

use std::process::ExitCode;

fn main() -> Result<ExitCode, String> {
    let front_end = casa_tasks::images::image_task_front_end("importfits")?;
    Ok(casars_cli::logging::run_binary(&front_end))
}
