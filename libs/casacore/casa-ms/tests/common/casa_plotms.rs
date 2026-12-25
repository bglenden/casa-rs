// SPDX-License-Identifier: LGPL-3.0-or-later
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::OnceLock;

use casa_test_support::{CasaPython, casatestdata_path, discover_casa_python};

/// The opt-in PlotMS suite uses one interpreter for all exports and flag edits.
pub fn casa_python() -> Option<&'static CasaPython> {
    static PYTHON: OnceLock<Option<CasaPython>> = OnceLock::new();
    PYTHON.get_or_init(discover_casa_python).as_ref()
}

/// Resolve the shared `ngc5921.ms` MeasurementSet fixture.
pub fn ngc5921_ms_path() -> Option<PathBuf> {
    casatestdata_path("measurementset/vla/ngc5921.ms").filter(|path| path.exists())
}

/// Return a human-readable skip reason for CASA parity tests.
pub fn skip_reason(require_plotms: bool) -> String {
    let python = casa_python();
    match (python, ngc5921_ms_path()) {
        (None, _) => {
            "CASA parity skipped: no CASA-capable python found via CASA_RS_CASA_PYTHON, CASA_PYTHON, python3, or python".to_string()
        }
        (Some(python), _) if require_plotms && !python.plotms_available => {
            format!(
                "CASA parity skipped: {} can import casatasks but does not expose plotms",
                python.program.display()
            )
        }
        (_, None) => {
            "CASA parity skipped: missing ngc5921.ms under CASA_RS_TESTDATA_ROOT, ../casatestdata".to_string()
        }
        _ => "CASA parity skipped".to_string(),
    }
}
