// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's task and MS-tool projection of the shared MeasurementSet summary.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::Path;

use casa_contracts::{CasaValue, ParameterValue};
use casa_ms::observation_io::is_msv4_store;
#[cfg(unix)]
use casa_ms::observation_io::{Msv4SummarySource, PlainSummaryError};
use casa_ms::subtables::MetadataDirection;
use casa_ms::{ListObsOptions, MeasurementSet, MeasurementSetScanSummary, MeasurementSetSummary};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::msexplore::task_contract::MsExploreRunTaskResult;

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let options = summary_options(task)?;
    let listfile = task
        .text("listfile")?
        .filter(|value| !value.is_empty())
        .map(|path| task.io_path(path));
    let overwrite = task.flag("overwrite")?;
    if let Some(path) = &listfile
        && !overwrite
        && path.exists()
    {
        return Err(TaskFailure::execution(existing_report(path)).at("listfile"));
    }

    let (summary, directions) = read_summary(&vis, &options)?;
    let report = summary.render_tool_text();
    let value = summary_record(&summary, directions);
    let result = MsExploreRunTaskResult {
        summary,
        summary_output_path: listfile,
        flag_edit_preview: None,
        flag_edit_output_path: None,
        plot_export: None,
    };
    let success = TaskSuccess::new(value, &result)?;
    if let Some(path) = &result.summary_output_path {
        write_report(path, overwrite, &report)
            .map_err(|error| TaskFailure::execution(error).at("listfile"))?;
        let note = format!("Writing output to file: {}", path.display());
        if task.native_options().is_some() {
            Ok(success.with_output_line(note))
        } else {
            Ok(success.with_note(note).with_text(String::new()))
        }
    } else if task.native_options().is_some() {
        Ok(success.with_output_line(report))
    } else {
        Ok(success.with_text(report))
    }
}

fn read_summary(
    path: &Path,
    options: &ListObsOptions,
) -> Result<(MeasurementSetSummary, Vec<MetadataDirection>), TaskFailure> {
    if is_msv4_store(path) {
        #[cfg(unix)]
        return Msv4SummarySource::open(path)
            .map_err(PlainSummaryError::from)
            .and_then(|reader| reader.casa_summary(options))
            .map_err(|error| match error {
                PlainSummaryError::Selector { parameter, reason } => {
                    TaskFailure::validation(reason).at(parameter)
                }
                error => TaskFailure::execution(error.to_string()),
            });
        #[cfg(not(unix))]
        return Err(TaskFailure::execution(
            "MSv4 summaries require a Unix build",
        ));
    }
    let ms = MeasurementSet::open(path)
        .map_err(|error| TaskFailure::execution(error.to_string()).at("vis"))?;
    MeasurementSetSummary::from_casa_task(&ms, options)
        .map_err(|error| TaskFailure::execution(error.to_string()))
}

fn summary_options(task: &TaskInvocation<'_>) -> Result<ListObsOptions, TaskFailure> {
    let selectdata = task.flag("selectdata")?;
    let mut options = ListObsOptions {
        selectdata,
        verbose: task.flag("verbose")?,
        listunfl: task.flag("listunfl")?,
        cachesize_mb: Some(task.number("cachesize")? as f32),
        ..ListObsOptions::default()
    };
    if !selectdata {
        return Ok(options);
    }
    if selection(task, "feed")?.is_some() {
        return Err(TaskFailure::validation("feed selection is unavailable in listobs").at("feed"));
    }
    options.spw = selection(task, "spw")?;
    options.field = selection(task, "field")?;
    options.antenna = selection(task, "antenna")?;
    options.uvrange = selection(task, "uvrange")?;
    options.timerange = selection(task, "timerange")?;
    options.correlation = selection(task, "correlation")?;
    options.scan = selection(task, "scan")?;
    options.intent = selection(task, "intent")?;
    options.array = selection(task, "array")?;
    options.observation = match task.value("observation") {
        Some(ParameterValue::Integer(id)) => Some(id.to_string()),
        _ => selection(task, "observation")?,
    };
    Ok(options)
}

fn selection(task: &TaskInvocation<'_>, name: &str) -> Result<Option<String>, TaskFailure> {
    if let Some(ParameterValue::Array(values)) = task.value(name) {
        return if values.is_empty() {
            Ok(None)
        } else {
            Err(TaskFailure::validation(format!(
                "listobs {name} needs a scalar CASA selection expression"
            ))
            .at(name))
        };
    }
    Ok(task.text(name)?.filter(|value| !value.is_empty()))
}

/// Write the CASA-style text listing, refusing to replace an existing path
/// unless requested. Creation without replacement is atomic.
///
/// # Errors
/// The destination already exists with overwrite disabled or cannot be written.
pub fn write_report(path: &Path, overwrite: bool, report: &str) -> Result<(), String> {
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
                format!("cannot write {}: {error}", path.display())
            }
        })?;
    file.write_all(report.as_bytes())
        .map_err(|error| error.to_string())
}

/// CASA's message when a listing would replace an existing file.
pub fn existing_report(path: &Path) -> String {
    format!(
        "File: {} already exists; delete it, choose another name, or set overwrite=true.",
        path.display()
    )
}

/// Project a CASA summary into its Python record shape. Field directions
/// retain their measures and spectral-window IDs retain NumPy's int64 dtype.
pub fn summary_record(
    summary: &MeasurementSetSummary,
    directions: Vec<MetadataDirection>,
) -> CasaValue {
    let info = &summary.measurement_set;
    let Some((begin, end)) = info.start_mjd_seconds.zip(info.end_mjd_seconds) else {
        return empty_record();
    };
    let mut record = vec![
        ("numrecords".to_string(), int(info.row_count as i64)),
        ("IntegrationTime".to_string(), CasaValue::float(end - begin)),
        ("BeginTime".to_string(), CasaValue::float(begin / 86_400.0)),
        ("EndTime".to_string(), CasaValue::float(end / 86_400.0)),
        (
            "timeref".to_string(),
            CasaValue::string(info.time_reference.clone().unwrap_or_default()),
        ),
        ("nfields".to_string(), int(info.field_count as i64)),
    ];
    for (field, direction) in summary.fields.iter().zip(directions) {
        record.push((
            format!("field_{}", field.field_id),
            sorted_record([
                ("name", CasaValue::string(mark_long_field_name(&field.name))),
                ("code", CasaValue::string(field.code.clone())),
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
        (format!("scan_{scan}"), sorted_record(subs))
    }));
    sorted_record(record)
}

fn scan_record(scan: &MeasurementSetScanSummary, verbose: bool) -> CasaValue {
    sorted_record([
        (
            "BeginTime",
            CasaValue::float(scan.start_mjd_seconds / 86_400.0),
        ),
        ("EndTime", CasaValue::float(scan.end_mjd_seconds / 86_400.0)),
        ("scanId", int(scan.scan_number.into())),
        ("FieldId", int(scan.field_id.into())),
        (
            "FieldName",
            CasaValue::string(if verbose {
                mark_long_field_name(&scan.field_name)
            } else {
                scan.field_name.clone()
            }),
        ),
        (
            "StateId",
            int(i64::from(scan.state_ids.first().copied().unwrap_or(-1))),
        ),
        ("nRow", int(scan.row_count as i64)),
        (
            "IntegrationTime",
            CasaValue::float(scan.mean_interval_seconds),
        ),
        (
            "SpwIds",
            CasaValue::int64_vector(scan.spectral_window_ids.iter().copied().map(i64::from)),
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

fn direction_record(measure: MetadataDirection) -> CasaValue {
    let [x, y, z] = measure.direction.cosines();
    let longitude = if x != 0.0 || y != 0.0 {
        y.atan2(x)
    } else {
        0.0
    };
    let length = (x * x + y * y + z * z).sqrt();
    let latitude = (z / if length == 0.0 { 1.0 } else { length }).asin();
    let angle = |value| {
        CasaValue::dict([
            ("unit", CasaValue::string("rad")),
            ("value", CasaValue::float(value)),
        ])
    };
    let mut fields = vec![
        ("m0", angle(longitude)),
        ("m1", angle(latitude)),
        (
            "refer",
            CasaValue::string(measure.direction.refer().as_str()),
        ),
        ("type", CasaValue::string("direction")),
    ];
    if let Some(offset) = measure.offset {
        fields.push(("offset", direction_record(*offset)));
    }
    sorted_record(fields)
}

fn empty_record() -> CasaValue {
    CasaValue::Dict {
        entries: Vec::new(),
    }
}

fn int(value: i64) -> CasaValue {
    CasaValue::Int { value }
}

fn sorted_record<K: Into<String>>(fields: impl IntoIterator<Item = (K, CasaValue)>) -> CasaValue {
    let mut fields = fields
        .into_iter()
        .map(|(key, value)| (key.into(), value))
        .collect::<Vec<_>>();
    fields.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    CasaValue::dict(fields)
}
