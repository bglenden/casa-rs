// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

pub(super) fn prepare(path: &Path) {
    crate::existing_ms::prepare(
        path,
        &[
            "DATA",
            "MODEL_DATA",
            "CORRECTED_DATA",
            "FLAG",
            "FLAG_ROW",
            "WEIGHT",
            "SIGMA",
        ],
    );
}
