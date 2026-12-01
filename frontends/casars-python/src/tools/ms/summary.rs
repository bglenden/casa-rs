// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use casa_ms::observation_io::PlainSummaryError;
use casa_ms::subtables::MetadataDirection;
use casa_ms::{MeasurementSetScanSummary, MeasurementSetSummary};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::attachment::AttachmentState;
#[cfg(unix)]
use super::attachment::{msv4_error, unsupported_msv4};
use super::selection_indices::selection_text;
use super::{PyMsTool, runtime_error, strict_bool};
use crate::convert::value::CasaValue;
use crate::tools::msmetadata::direction_record;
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
                return Err(existing_report(path));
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
                write_report(path, overwrite, &report)?;
            }
            Ok(Some((record, report)))
        })?;
        let Some((record, report)) = result else {
            return CasaValue::empty_record().into_python(py);
        };
        let line = if let Some(path) = listfile.as_deref() {
            LogLine::info(format!("Writing output to file: {}", path.display()))
        } else {
            LogLine::info(report)
        };
        emit(py, "casars.tools.ms", &[line])?;
        record.into_python(py)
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
        CasaValue::empty_record()
    };
    (record, summary.render_tool_text())
}

fn write_report(path: &Path, overwrite: bool, report: &str) -> PyResult<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(overwrite)
        .truncate(overwrite)
        .create_new(!overwrite)
        .open(path)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists && !overwrite {
                existing_report(path)
            } else {
                runtime_error(format!("cannot write {}: {error}", path.display()))
            }
        })?;
    file.write_all(report.as_bytes()).map_err(runtime_error)
}

fn existing_report(path: &Path) -> PyErr {
    runtime_error(format!(
        "File: {} already exists; delete it, choose another name, or set overwrite=true.",
        path.display()
    ))
}

fn summary_record(
    summary: &MeasurementSetSummary,
    directions: Vec<MetadataDirection>,
) -> CasaValue {
    let info = &summary.measurement_set;
    let Some((begin, end)) = info.start_mjd_seconds.zip(info.end_mjd_seconds) else {
        return CasaValue::empty_record();
    };
    let mut record = vec![
        (
            "numrecords".to_string(),
            CasaValue::Int(info.row_count as i64),
        ),
        ("IntegrationTime".to_string(), CasaValue::Float(end - begin)),
        ("BeginTime".to_string(), CasaValue::Float(begin / 86_400.0)),
        ("EndTime".to_string(), CasaValue::Float(end / 86_400.0)),
        (
            "timeref".to_string(),
            CasaValue::Text(info.time_reference.clone().unwrap_or_default()),
        ),
        (
            "nfields".to_string(),
            CasaValue::Int(info.field_count as i64),
        ),
    ];
    for (field, direction) in summary.fields.iter().zip(directions) {
        record.push((
            format!("field_{}", field.field_id),
            CasaValue::record([
                ("name", CasaValue::Text(mark_long_field_name(&field.name))),
                ("code", CasaValue::Text(field.code.clone())),
                ("direction", direction_record(direction)),
            ]),
        ));
    }

    let mut scans = BTreeMap::<i32, BTreeMap<usize, CasaValue>>::new();
    let mut previous = None;
    let mut subset = 0;
    for scan in summary.scans.iter().take(10_000) {
        let key = (scan.observation_id, scan.array_id, scan.scan_number);
        subset = if previous == Some(key) { subset + 1 } else { 0 };
        previous = Some(key);
        scans
            .entry(scan.scan_number)
            .or_default()
            .insert(subset, scan_record(scan, summary.options.verbose));
    }
    record.extend(scans.into_iter().map(|(scan, fields)| {
        let subs = fields
            .into_iter()
            .map(|(index, value)| (index.to_string(), value));
        (format!("scan_{scan}"), CasaValue::record(subs))
    }));
    CasaValue::record(record)
}

fn scan_record(scan: &MeasurementSetScanSummary, verbose: bool) -> CasaValue {
    CasaValue::record([
        (
            "BeginTime",
            CasaValue::Float(scan.start_mjd_seconds / 86_400.0),
        ),
        ("EndTime", CasaValue::Float(scan.end_mjd_seconds / 86_400.0)),
        ("scanId", CasaValue::Int(scan.scan_number.into())),
        ("FieldId", CasaValue::Int(scan.field_id.into())),
        (
            "FieldName",
            CasaValue::Text(if verbose {
                mark_long_field_name(&scan.field_name)
            } else {
                scan.field_name.clone()
            }),
        ),
        (
            "StateId",
            CasaValue::Int(i64::from(scan.state_ids.first().copied().unwrap_or(-1))),
        ),
        ("nRow", CasaValue::Int(scan.row_count as i64)),
        (
            "IntegrationTime",
            CasaValue::Float(scan.mean_interval_seconds),
        ),
        (
            "SpwIds",
            CasaValue::Ints {
                shape: vec![scan.spectral_window_ids.len()],
                values: scan
                    .spectral_window_ids
                    .iter()
                    .copied()
                    .map(i64::from)
                    .collect(),
            },
        ),
    ])
}

fn mark_long_field_name(name: &str) -> String {
    let Some((suffix, _)) = name.char_indices().nth(20) else {
        return name.into();
    };
    let (marker, _) = name[..suffix]
        .char_indices()
        .next_back()
        .expect("at least twenty characters");
    format!("{}*{}", &name[..marker], &name[suffix..])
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
