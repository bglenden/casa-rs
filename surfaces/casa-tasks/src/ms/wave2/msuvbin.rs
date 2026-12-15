// SPDX-License-Identifier: LGPL-3.0-or-later
//! `msuvbin` - CASA UV-plane visibility gridding task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_mstransform::{MsUvBinMode, MsUvBinOptions, msuvbin};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_front_end, ms_wave2_success, param_value_to_string,
    wave2_cancel, wave2_i32_list, wave2_param_text, wave2_task_history,
};

/// The front end of the `msuvbin` binary.
pub fn msuvbin_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("msuvbin", &["msuvbin"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let input_ms = task.input_path("vis")?;
    let out_raw = task.text("outputvis")?.unwrap_or_default();
    let output_ms = if out_raw.is_empty() {
        Default::default()
    } else {
        task.io_path(&out_raw)
    };
    let imsize_raw = wave2_i32_list(task, "imsize")?;
    let imsize = match imsize_raw.as_slice() {
        [] => [100usize, 100usize],
        [n] if *n > 0 => [*n as usize, *n as usize],
        [nx, ny] if *nx > 0 && *ny > 0 => [*nx as usize, *ny as usize],
        _ => {
            return Err(
                TaskFailure::validation("imsize must be 1 or 2 positive ints").at("imsize"),
            );
        }
    };
    let cell = parse_cell(task.value("cell"))?;
    let ncorr = usize::try_from(task.integer("ncorr")?)
        .map_err(|_| TaskFailure::validation("ncorr must be positive").at("ncorr"))?;
    let nchan = usize::try_from(task.integer("nchan")?)
        .map_err(|_| TaskFailure::validation("nchan must be positive").at("nchan"))?;
    let mode_str = task.required_text("mode")?;
    let mode = match mode_str.trim().to_ascii_lowercase().as_str() {
        "bin" => MsUvBinMode::Bin,
        "write_flags_back" => MsUvBinMode::WriteFlagsBack,
        other => {
            return Err(TaskFailure::validation(format!("unallowed value {other}")).at("mode"));
        }
    };
    let flagbackup = task.flag("flagbackup")?;
    if mode == MsUvBinMode::WriteFlagsBack && flagbackup && output_ms.exists() {
        let input = casa_ms::MeasurementSet::open(&input_ms)
            .map_err(|err| TaskFailure::execution(err.to_string()).at("vis"))?;
        let _ = casa_flagging::save_next_casa_flag_backup(&input, "msuvbin")
            .map_err(|err| TaskFailure::execution(err.to_string()))?;
    }
    let report = msuvbin(&MsUvBinOptions {
        input_ms,
        output_ms,
        field: wave2_param_text(task, "field")?,
        spw: wave2_param_text(task, "spw")?,
        taql: task.text("taql")?.unwrap_or_default(),
        phasecenter: wave2_param_text(task, "phasecenter")?,
        imsize,
        cell,
        ncorr,
        nchan,
        start: wave2_param_text(task, "start")?,
        width: wave2_param_text(task, "width")?,
        wproject: task.flag("wproject")?,
        memfrac: task.number("memfrac")?,
        mode,
        flagbackup,
        history: Some(wave2_task_history(task)),
        cancel: wave2_cancel(task),
    })
    .map_err(map_mt_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Msuvbin,
        serde_json::json!({
            "outputvis": report.output_ms.display().to_string(),
            "imsize": report.imsize,
            "nchan": report.nchan,
            "ncorr": report.ncorr,
            "processed_rows": report.processed_rows,
            "affected_cells": report.affected_cells,
        }),
    )
}

fn parse_cell(value: Option<&ParameterValue>) -> Result<[String; 2], TaskFailure> {
    let Some(val) = value else {
        return Ok(["1arcsec".to_owned(), "1arcsec".to_owned()]);
    };
    fn one(v: &ParameterValue) -> Result<String, TaskFailure> {
        match v {
            ParameterValue::Float(f) => Ok(format!("{f}arcsec")),
            ParameterValue::Integer(i) => Ok(format!("{i}arcsec")),
            ParameterValue::String(s) => Ok(s.clone()),
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => one(inner),
            other => param_value_to_string("cell", other),
        }
    }
    match val {
        ParameterValue::EmptyArray { .. } => Ok(["1arcsec".to_owned(), "1arcsec".to_owned()]),
        ParameterValue::Array(items) if items.is_empty() => {
            Ok(["1arcsec".to_owned(), "1arcsec".to_owned()])
        }
        ParameterValue::Array(items) if items.len() == 1 => {
            let c = one(&items[0])?;
            Ok([c.clone(), c])
        }
        ParameterValue::Array(items) if items.len() >= 2 => Ok([one(&items[0])?, one(&items[1])?]),
        other => {
            let c = one(other)?;
            Ok([c.clone(), c])
        }
    }
}
