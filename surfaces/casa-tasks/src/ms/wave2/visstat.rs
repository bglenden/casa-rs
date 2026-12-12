// SPDX-License-Identifier: LGPL-3.0-or-later
//! `visstat` - CASA visibility statistics task.

#[cfg(not(feature = "calibration"))]
use std::collections::BTreeMap;

use casa_core::Value;
#[cfg(not(feature = "calibration"))]
use casa_ms::{MeasurementSet, ResolvedMsSelectionRow};
use casa_mstransform::tool_statistics::{VisStatOptions, visstat};
#[cfg(not(feature = "calibration"))]
use casa_mstransform::{PreparedTransformInputView, TransformInputColumns, TransformInputView};
#[cfg(not(feature = "calibration"))]
use casa_tables::{Table, TableError};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, casacore_to_casa_checked, map_ms_err, ms_wave2_front_end, ms_wave2_success,
    wave2_param_text,
};

#[cfg(not(feature = "calibration"))]
#[derive(Debug)]
struct NoOpModelInput;

#[cfg(not(feature = "calibration"))]
#[derive(Debug)]
struct NoOpPrepared;

#[cfg(not(feature = "calibration"))]
impl PreparedTransformInputView for NoOpPrepared {
    fn read(
        &self,
        _input: &Table,
        _rows: &[usize],
        _columns: &[&str],
    ) -> Result<TransformInputColumns, TableError> {
        Ok(BTreeMap::new())
    }
}

#[cfg(not(feature = "calibration"))]
impl TransformInputView for NoOpModelInput {
    fn prepare<'a>(
        &self,
        _input: &'a MeasurementSet,
        _rows: &[ResolvedMsSelectionRow],
        _channels: &BTreeMap<i32, &[usize]>,
    ) -> Result<Box<dyn PreparedTransformInputView + 'a>, TableError> {
        Ok(Box::new(NoOpPrepared))
    }

    fn additional_bytes_per_sample(&self) -> usize {
        0
    }

    fn provides(&self, _input: &MeasurementSet, _column: &str) -> bool {
        false
    }
}

/// The front end of the `visstat` binary.
pub fn visstat_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("visstat", &["visstat"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let options = VisStatOptions {
        axis: task.required_text("axis")?,
        data_column: task.required_text("datacolumn")?,
        use_flags: task.flag("useflags")?,
        spw: wave2_param_text(task, "spw")?,
        field: wave2_param_text(task, "field")?,
        select_data: task.flag("selectdata")?,
        antenna: wave2_param_text(task, "antenna")?,
        uvrange: wave2_param_text(task, "uvrange")?,
        timerange: wave2_param_text(task, "timerange")?,
        correlation: wave2_param_text(task, "correlation")?,
        scan: wave2_param_text(task, "scan")?,
        array: wave2_param_text(task, "array")?,
        observation: wave2_param_text(task, "observation")?,
        time_average: task.flag("timeaverage")?,
        time_bin: task.required_text("timebin")?,
        time_span: wave2_param_text(task, "timespan")?,
        max_uvw_distance: task.number("maxuvwdistance")?,
        taql: task.text("taql")?.unwrap_or_default(),
        intent: wave2_param_text(task, "intent")?,
        reporting_axes: task.required_text("reportingaxes")?,
        do_quantiles: task.flag("doquantiles")?,
    };
    #[cfg(feature = "calibration")]
    let record = {
        let model_input = casa_calibration::models::visibility_model_input();
        visstat(&vis, &options, &model_input).map_err(map_ms_err)?
    };
    #[cfg(not(feature = "calibration"))]
    let record = visstat(&vis, &options, &NoOpModelInput).map_err(map_ms_err)?;

    let value = casacore_to_casa_checked(&Value::Record(record))?;
    ms_wave2_success(
        value,
        MsWave2TaskResult::Visstat,
        serde_json::json!({ "vis": vis.display().to_string() }),
    )
}
