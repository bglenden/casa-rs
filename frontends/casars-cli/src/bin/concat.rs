// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native CASA simulation-scoped MeasurementSet concatenation.

use std::process::ExitCode;

fn main() -> ExitCode {
    let front_end = casa_tasks::ms::concat::concat_front_end();
    casars_cli::logging::run_binary(&front_end)
}
