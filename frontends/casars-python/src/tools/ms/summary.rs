// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::PathBuf;

use casa_contracts::CasaValue;

use casa_ms::MeasurementSetSummary;
#[cfg(unix)]
use casa_ms::observation_io::PlainSummaryError;
use casa_ms::subtables::MetadataDirection;
use casa_tasks::ms::listobs::{existing_report, summary_record, write_report};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::attachment::AttachmentState;
#[cfg(unix)]
use super::attachment::{msv4_error, unsupported_msv4};
use super::selection_indices::selection_text;
use super::{PyMsTool, runtime_error, strict_bool};
use crate::convert::reply_value::reply_value;
use crate::tools::{LogLine, emit};

#[pymethods]
impl PyMsTool {
    #[pyo3(signature = (verbose = false, listfile = None, listunfl = false, cachesize = 50.0, overwrite = false, wantreturn = true), text_signature = "($self, verbose=False, listfile='', listunfl=False, cachesize=50.0, overwrite=False, wantreturn=True)")]
    fn summary(
        slf: &Bound<'_, Self>,
        #[pyo3(from_py_with = strict_bool)] verbose: bool,
        #[pyo3(from_py_with = listfile_argument)] listfile: Option<PathBuf>,
        #[pyo3(from_py_with = strict_bool)] listunfl: bool,
        cachesize: f64,
        #[pyo3(from_py_with = strict_bool)] overwrite: bool,
        #[pyo3(from_py_with = strict_bool)] wantreturn: bool,
    ) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let tool = slf.get();
        let listfile = listfile.filter(|file| !file.as_os_str().is_empty());
        let result = py.detach(|| {
            let state = tool.attached.lock_state()?;
            let attachment = match &*state {
                AttachmentState::Native(None) => return Ok(None),
                AttachmentState::Native(Some(attachment)) => attachment,
                #[cfg(unix)]
                AttachmentState::Msv4 { name, reader, .. } => {
                    if verbose || listfile.is_some() || listunfl || cachesize != 50.0 || overwrite {
                        return Err(unsupported_msv4(
                            "ms.summary with nondefault report options",
                        ));
                    }
                    let (mut summary, directions) =
                        reader.tool_summary().map_err(|error| match error {
                            PlainSummaryError::Observation(error) => msv4_error(error),
                            error => runtime_error(error),
                        })?;
                    summary.measurement_set.path = Some(name.display().to_string());
                    return Ok(Some(render_summary(&summary, directions, wantreturn)));
                }
            };
            if let Some(path) = listfile.as_deref()
                && !overwrite
                && path.exists()
            {
                return Err(runtime_error(existing_report(path)));
            }
            let link = attachment.working_metadata_link();
            let (snapshot, rows) = link.source_and_rows().map_err(runtime_error)?;
            let ms = &snapshot.ms;
            let (mut summary, directions) = MeasurementSetSummary::from_tool_view(
                ms,
                rows.as_deref(),
                verbose,
                listunfl,
                cachesize,
                &attachment.visibility.time_measures,
            )
            .map_err(runtime_error)?;
            summary.measurement_set.path = Some(attachment.name.display().to_string());
            let (record, report) = render_summary(&summary, directions, wantreturn);
            link.verify_directory().map_err(runtime_error)?;
            if let Some(path) = listfile.as_deref() {
                write_report(path, overwrite, &report).map_err(runtime_error)?;
            }
            Ok(Some((record, report)))
        })?;
        let Some((record, report)) = result else {
            return reply_value(
                py,
                &CasaValue::Dict {
                    entries: Vec::new(),
                },
            );
        };
        let line = if let Some(path) = listfile.as_deref() {
            LogLine::info(format!("Writing output to file: {}", path.display()))
        } else {
            LogLine::info(report)
        };
        emit(py, "casars.tools.ms", &[line])?;
        reply_value(py, &record)
    }
}

fn render_summary(
    summary: &MeasurementSetSummary,
    directions: Vec<MetadataDirection>,
    wantreturn: bool,
) -> (CasaValue, String) {
    let record = if wantreturn {
        summary_record(summary, directions)
    } else {
        CasaValue::Dict {
            entries: Vec::new(),
        }
    };
    (record, summary.render_tool_text())
}

fn listfile_argument(value: &Bound<'_, PyAny>) -> PyResult<Option<PathBuf>> {
    #[cfg(unix)]
    if let Ok(bytes) = value.cast::<PyBytes>() {
        use std::os::unix::ffi::OsStringExt;
        let path = std::ffi::OsString::from_vec(bytes.as_bytes().to_vec());
        return Ok(Some(path.into()));
    }
    selection_text(value, "listfile").map(|path| Some(path.into()))
}
