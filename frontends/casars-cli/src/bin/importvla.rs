// SPDX-License-Identifier: LGPL-3.0-or-later
//! `importvla` — disk-based VLA archive import CLI shell.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::vla::task_front_end();
    casars_cli::logging::run_binary(&front_end)
}
