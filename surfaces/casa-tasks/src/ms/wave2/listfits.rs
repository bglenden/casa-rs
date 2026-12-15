// SPDX-License-Identifier: LGPL-3.0-or-later
//! `listfits` - CASA FITS HDU and header listing task.

use std::ffi::CString;

use casa_contracts::CasaValue;
use casa_images::fits_table::listing::{FitsListingMessage, list_fits};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, ms_wave2_front_end, ms_wave2_success};

/// The front end of the `listfits` binary.
pub fn listfits_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("listfits", &["listfits"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let fitsfile = task.input_path("fitsfile")?;
    if !fitsfile.is_file() {
        return Err(TaskFailure::execution(format!(
            "FITS file {} does not exist",
            fitsfile.display()
        ))
        .at("fitsfile"));
    }
    let raw = fitsfile.to_string_lossy();
    let c_path = CString::new(raw.as_bytes()).map_err(|_| {
        TaskFailure::validation("fitsfile contains an interior NUL byte").at("fitsfile")
    })?;
    let messages = list_fits(&c_path);
    let mut lines = Vec::new();
    for message in messages {
        match message {
            FitsListingMessage::Info(text) => {
                tracing::info!("{text}");
                lines.push(text);
            }
            FitsListingMessage::Debug(text) => tracing::debug!("{text}"),
            FitsListingMessage::Warning(text) => {
                tracing::warn!("{text}");
                lines.push(text);
            }
            FitsListingMessage::Error(text) => {
                return Err(TaskFailure::execution(text).at("fitsfile"));
            }
        }
    }
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Listfits,
        serde_json::json!({ "fitsfile": raw.as_ref(), "lines": lines.len() }),
    )
}
