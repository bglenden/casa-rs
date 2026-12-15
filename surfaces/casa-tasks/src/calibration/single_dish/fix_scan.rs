// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task adapter for `sdfixscan`.

use std::path::{Path, PathBuf};

use casa_contracts::{CasaValue, ParameterValue};
use casa_singledish::{FixScanMode, FixScanPressedOut, FixScanSize, SingleDishFixScan, fix_scan};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::single_dish_task_front_end;

/// The front end of the `sdfixscan` binary.
pub fn sdfixscan_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    single_dish_task_front_end("sdfixscan", run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let infile_paths = parse_infiles(task)?;
    let infiles: Vec<&Path> = infile_paths.iter().map(PathBuf::as_path).collect();
    let mode_name = task.required_text("mode")?;
    let direction = parse_f64_list(task, "direction")?;
    let tmax = task.number("tmax")?;
    let tmin = task.number("tmin")?;
    let outfile_raw = task.text("outfile")?.unwrap_or_default();
    let outfile = if outfile_raw.trim().is_empty() {
        task.io_path("sdfixscan.out.im")
    } else {
        task.io_path(&outfile_raw)
    };
    let overwrite = task.flag("overwrite")?;

    let mode = match mode_name.as_str() {
        "fft_mask" => FixScanMode::BasketWeaving {
            maskwidth: parse_f64_list(task, "maskwidth")?,
        },
        "model" => {
            let numpoly_raw = task.integer("numpoly")?;
            let numpoly = usize::try_from(numpoly_raw).map_err(|_| {
                TaskFailure::execution("numpoly must be non-negative").at("numpoly")
            })?;
            FixScanMode::PressedOut(FixScanPressedOut {
                numpoly,
                beamsize: FixScanSize::Numeric(task.number("beamsize")?),
                smoothsize: parse_smoothsize(task)?,
            })
        }
        other => {
            return Err(TaskFailure::validation(format!("unallowed value {other}")).at("mode"));
        }
    };

    let report = fix_scan(&SingleDishFixScan {
        infiles: &infiles,
        mode,
        direction: &direction,
        tmax,
        tmin,
        outfile: &outfile,
        overwrite,
    })
    .map_err(TaskFailure::execution)?;

    TaskSuccess::new(
        CasaValue::None,
        &serde_json::json!({
            "outfile": report.outfile,
            "shape": report.shape,
        }),
    )
}

fn parse_infiles(task: &TaskInvocation<'_>) -> Result<Vec<PathBuf>, TaskFailure> {
    fn from_val(
        task: &TaskInvocation<'_>,
        value: &ParameterValue,
    ) -> Result<Vec<PathBuf>, TaskFailure> {
        match value {
            ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => from_val(task, inner),
            ParameterValue::String(s) => Ok(vec![if s.is_empty() {
                PathBuf::new()
            } else {
                task.io_path(s)
            }]),
            ParameterValue::Array(items) => items
                .iter()
                .map(|item| match unwrap_scalar(item) {
                    ParameterValue::String(s) => Ok(if s.is_empty() {
                        PathBuf::new()
                    } else {
                        task.io_path(s)
                    }),
                    other => Err(TaskFailure::validation(format!(
                        "infiles entries must be image path strings, got {other:?}"
                    ))
                    .at("infiles")),
                })
                .collect(),
            other => Err(TaskFailure::validation(format!(
                "infiles must be a path or list of paths, got {other:?}"
            ))
            .at("infiles")),
        }
    }
    match task.value("infiles") {
        None => Ok(Vec::new()),
        Some(value) => from_val(task, value),
    }
}

fn parse_smoothsize(task: &TaskInvocation<'_>) -> Result<FixScanSize, TaskFailure> {
    let Some(value) = task.value("smoothsize") else {
        return Ok(FixScanSize::Numeric(2.0));
    };
    match unwrap_scalar(value) {
        ParameterValue::Float(v) => Ok(FixScanSize::Numeric(*v)),
        ParameterValue::Integer(v) => Ok(FixScanSize::Numeric(*v as f64)),
        ParameterValue::String(s) => Ok(FixScanSize::Quantity(s.clone())),
        other => Err(TaskFailure::validation(format!(
            "smoothsize must be a number or angular quantity string, got {other:?}"
        ))
        .at("smoothsize")),
    }
}

fn parse_f64_list(task: &TaskInvocation<'_>, name: &str) -> Result<Vec<f64>, TaskFailure> {
    fn one(name: &str, value: &ParameterValue) -> Result<f64, TaskFailure> {
        match unwrap_scalar(value) {
            ParameterValue::Float(v) => Ok(*v),
            ParameterValue::Integer(v) => Ok(*v as f64),
            other => Err(TaskFailure::execution(format!(
                "Invalid {name} element: expected number, got {other:?}"
            ))
            .at(name)),
        }
    }
    let Some(value) = task.value(name) else {
        return Ok(Vec::new());
    };
    match unwrap_scalar(value) {
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        ParameterValue::Array(items) => items.iter().map(|item| one(name, item)).collect(),
        ParameterValue::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            let inner = trimmed
                .strip_prefix('[')
                .and_then(|rest| rest.strip_suffix(']'))
                .unwrap_or(trimmed);
            if inner.trim().is_empty() {
                return Ok(Vec::new());
            }
            inner
                .split(',')
                .map(|part| {
                    part.trim().parse::<f64>().map_err(|_| {
                        TaskFailure::execution(format!("Invalid {name} value: {text:?}")).at(name)
                    })
                })
                .collect()
        }
        other => Ok(vec![one(name, other)?]),
    }
}

fn unwrap_scalar(mut value: &ParameterValue) -> &ParameterValue {
    loop {
        match value {
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => {
                value = inner;
            }
            other => return other,
        }
    }
}
