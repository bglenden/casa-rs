// SPDX-License-Identifier: LGPL-3.0-or-later
//! `importfitsidi` - CASA FITS-IDI to MeasurementSet import task.

use casa_contracts::CasaValue;
use casa_mstransform::fits_idi::{ImportFitsIdiOptions, import_fits_idi};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, map_ms_err, ms_wave2_success, wave2_task_history};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let fits_idi_files = task.input_paths("fitsidifile")?;
    let vis_raw = task.required_text("vis")?;
    if vis_raw.trim().is_empty() {
        return Err(TaskFailure::execution("vis must name the output MeasurementSet").at("vis"));
    }
    let output_ms = task.io_path(&vis_raw);
    let report = import_fits_idi(&ImportFitsIdiOptions {
        fits_idi_files,
        output_ms,
        const_obs_id: task.flag("constobsid")?,
        scan_reindex_gap_s: task.number("scanreindexgap_s")?,
        spec_frame: task.text("specframe")?.unwrap_or_default(),
        coord_frame: task.text("coordframe")?.unwrap_or_default(),
        history: Some(wave2_task_history(task)),
    })
    .map_err(map_ms_err)?;
    for diag in &report.diagnostics {
        tracing::info!("{diag}");
    }
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Importfitsidi,
        serde_json::json!({ "vis": report.output_ms.display().to_string() }),
    )
}
