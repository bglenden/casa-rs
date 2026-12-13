// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish calibration task adapters (`sdcal`, `sdgaincal`, `sdsmooth`, `sdatmcor`, `sdfit`, `sdbaseline`, `sdtimeaverage`, `sdpolaverage`, `sdfixscan`).

mod application;
pub(crate) mod atmosphere;
pub(crate) mod baseline;
pub(crate) mod fix_scan;
pub(crate) mod gain;
mod gain_options;
pub(crate) mod line_fit;
pub(crate) mod polarization_average;
mod smooth;
#[cfg(test)]
mod tests;
pub(crate) mod time_average;

use std::path::{Path, PathBuf};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};
use casa_calibration::sd_solver::{edges, lock_solve_output, position_switch};
use casa_calibration::{
    gencal::{GencalRequest, GencalType, gencal_with_output_mode},
    output::CalibrationOutputMode,
    solve::resolve_casa_calibration_selection,
};
use casa_contracts::{CasaValue, DefaultSpec, ParameterValue};
use casa_ms::{MeasurementSet, MsError, MsSelection, MsSelectionError, ResolvedMsSelection};
use casa_mstransform::TransformTaskHistory;

pub use fix_scan::sdfixscan_front_end;
pub use polarization_average::sdpolaverage_front_end;
pub use time_average::sdtimeaverage_front_end;

pub(crate) fn single_dish_task_front_end<F>(program: &str, execute: F) -> TaskFrontEnd<F>
where
    F: Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>,
{
    TaskFrontEnd::new_with_deferred_schema(
        program,
        crate::calibration::calibration_task_schema_bundle(),
        std::slice::from_ref(&program),
        execute,
    )
    .expect("the calibration contract carries every single-dish surface")
}

pub(crate) fn single_dish_task_history(task: &TaskInvocation<'_>) -> TransformTaskHistory {
    let mut bindings = task
        .session()
        .bundle()
        .surface
        .bindings()
        .iter()
        .collect::<Vec<_>>();
    bindings.sort_by_key(|binding| binding.order);
    let parameters = bindings
        .into_iter()
        .filter_map(|binding| {
            let value = task
                .session()
                .states()
                .get(&binding.name)
                .and_then(|state| state.value.as_ref())
                .or(match &binding.default {
                    DefaultSpec::Literal { value } => Some(value),
                    DefaultSpec::Conditional { fallback, .. } => Some(fallback),
                    DefaultSpec::Required => None,
                })?;
            Some((binding.name.clone(), single_dish_history_repr(value)))
        })
        .collect();
    TransformTaskHistory {
        task: task.surface().to_string(),
        parameters,
    }
}

fn single_dish_history_repr(value: &ParameterValue) -> String {
    match value {
        ParameterValue::Bool(flag) => if *flag { "True" } else { "False" }.to_owned(),
        ParameterValue::Integer(num) => num.to_string(),
        ParameterValue::Float(num) => num.to_string(),
        ParameterValue::Complex([re, im]) => format!("({}+{}j)", re.0, im.0),
        ParameterValue::String(text) => format!("{text:?}"),
        ParameterValue::EmptyArray { .. } => "[]".to_owned(),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            single_dish_history_repr(inner)
        }
        ParameterValue::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(single_dish_history_repr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ParameterValue::Table(fields) => format!(
            "{{{}}}",
            fields
                .iter()
                .map(|(k, v)| format!("{k:?}: {}", single_dish_history_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

pub(crate) fn run_sdsmooth(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    smooth::run(task)
}

pub(crate) fn sdcal(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let mode = task.required_text("calmode")?;
    let generates_table = matches!(mode.as_str(), "ps" | "tsys" | "otfraster" | "otf");
    let infile = task.input_path("infile")?;
    let msv4 = casa_ms::observation_io::is_msv4_store(&infile);
    if msv4 && (mode != "ps" || !cfg!(unix)) {
        return Err(crate::calibration::cli::refuse_msv4(
            "infile",
            "MSv4 sdcal supports unselected position-switch solves only. Use MSv2 for this mode (#2600)",
        ));
    }
    let outfile = task.file_text("outfile")?.unwrap_or_default();
    let overwrite = task.flag("overwrite")?;
    let selection = MsSelection {
        selectdata: true,
        field: selector(task, "field")?,
        spw: selector(task, "spw")?,
        scan: selector(task, "scan")?,
        intent: if matches!(mode.as_str(), "ps" | "otf" | "otfraster") {
            selector(task, "intent")?
        } else {
            None
        },
        ..MsSelection::default()
    };
    if mode == "tsys" && (selection.scan.is_some() || selection.spw.is_some()) {
        tracing::warn!("Scan and Spw input must be empty in calmode='tsys'.");
        return TaskSuccess::new(CasaValue::None, &serde_json::Value::Null);
    }
    let input = if msv4 {
        casa_singledish::SingleDishSession::validate_input(&infile)
            .map_err(|error| TaskFailure::validation(error).at("infile"))?;
        if selection.field.is_some()
            || selection.spw.is_some()
            || selection.scan.is_some()
            || selection.intent.is_some()
        {
            return Err(crate::calibration::cli::refuse_msv4(
                "infile",
                "MSv4 sdcal position-switch solves require the full dataset (#2600)",
            ));
        }
        None
    } else {
        let ms = MeasurementSet::open(&infile)
            .map_err(|error| TaskFailure::execution(error.to_string()).at("infile"))?;
        let selected = resolve_selection(&ms, &selection)?;
        Some((ms, selected))
    };
    if !outfile.is_empty() && Path::new(&outfile).exists() && !overwrite {
        return Err(TaskFailure::execution(format!(
            "overwrite is False and output file exists: {outfile}"
        ))
        .at("outfile"));
    }
    if matches!(
        mode.as_str(),
        "apply"
            | "ps,apply"
            | "tsys,apply"
            | "ps,tsys,apply"
            | "otfraster,apply"
            | "otfraster,tsys,apply"
            | "otf,apply"
            | "otf,tsys,apply"
    ) {
        let (ms, selected) = input.expect("MSv2 application");
        return application::run(task, &mode, ms, selection, selected);
    }
    if outfile.is_empty() && generates_table {
        return Err(TaskFailure::execution("Output file name must be specified.").at("outfile"));
    }
    let output_path = Path::new(&outfile);
    if generates_table
        && casa_calibration::paths::overlap(&infile, output_path)
            .map_err(|error| TaskFailure::execution(error.to_string()))?
    {
        return Err(TaskFailure::execution(
            "The MeasurementSet and output calibration table overlap.",
        )
        .at("outfile"));
    }
    let output_mode = if overwrite {
        CalibrationOutputMode::Replace
    } else {
        CalibrationOutputMode::Create
    };
    let _output_locks = if overwrite && generates_table {
        lock_solve_output(output_path, output_mode)
            .map_err(|error| TaskFailure::execution(error.to_string()).at("outfile"))?
    } else {
        Vec::new()
    };
    let count = if let Some((ms, selected)) = input {
        match mode.as_str() {
            "ps" => generate_position_switch(task, &ms, selected, output_path, output_mode)?,
            "otfraster" | "otf" => generate_edges(task, &ms, selected, output_path, output_mode)?,
            "tsys" => tsys(infile, PathBuf::from(&outfile), output_mode)?,
            _ => {
                return Err(TaskFailure::validation(format!(
                    "sdcal mode {mode:?} is pending in #1530"
                ))
                .at("calmode"));
            }
        }
    } else {
        #[cfg(unix)]
        {
            check_fraction(task)?;
            casa_calibration::sd_solver::position_switch_observation::generate(
                &infile,
                output_path,
                output_mode,
            )
            .map_err(|reason| TaskFailure::execution(reason).at("infile"))?
        }
        #[cfg(not(unix))]
        unreachable!()
    };
    TaskSuccess::new(
        CasaValue::None,
        &serde_json::json!({
            "caltable": outfile,
            "row_count": count,
        }),
    )
}

fn resolve_selection(
    ms: &MeasurementSet,
    selection: &MsSelection,
) -> Result<ResolvedMsSelection, TaskFailure> {
    resolve_casa_calibration_selection(ms, selection).map_err(|error| {
        if let MsSelectionError::Domain(MsError::VersionError(reason)) = &error
            && let Some(intent) = reason
                .strip_prefix("intent selector ")
                .and_then(|value| value.strip_suffix(" did not match any STATE rows"))
        {
            return TaskFailure::execution(format!(
                "Error in data selection specification: State Expression: No match found for {intent}\nState Expression: Partial or no match for State ID list []"
            ));
        }
        TaskFailure::execution(format!("Error in data selection specification: {error}"))
    })
}

fn generate_position_switch(
    task: &TaskInvocation<'_>,
    ms: &MeasurementSet,
    selected: ResolvedMsSelection,
    output: &Path,
    mode: CalibrationOutputMode,
) -> Result<usize, TaskFailure> {
    check_fraction(task)?;
    let rows = selected.row_indices().collect::<Vec<_>>();
    position_switch::generate(ms, &rows, output, mode).map_err(|error| {
        tracing::error!(%error, "Single-dish sky solve failed");
        TaskFailure::execution("Error in Calibrater::solve.")
    })
}

fn generate_edges(
    task: &TaskInvocation<'_>,
    ms: &MeasurementSet,
    selected: ResolvedMsSelection,
    output: &Path,
    mode: CalibrationOutputMode,
) -> Result<usize, TaskFailure> {
    let fraction = check_fraction(task)?;
    let selection = if task.required_text("calmode")?.starts_with("otfraster") {
        edges::Selection::Raster {
            fraction,
            noff: task.integer("noff")?,
        }
    } else {
        edges::Selection::Otf { fraction }
    };
    let rows = selected.row_indices().collect::<Vec<_>>();
    edges::generate(ms, &rows, output, mode, selection).map_err(|error| {
        tracing::error!(%error, "Single-dish map sky solve failed");
        TaskFailure::execution("Error in Calibrater::solve.")
    })
}

pub(crate) fn selector(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<Option<String>, TaskFailure> {
    task.text(key)
        .map(|selector| selector.filter(|text| !text.is_empty()))
}

fn tsys(
    infile: PathBuf,
    outfile: PathBuf,
    mode: CalibrationOutputMode,
) -> Result<usize, TaskFailure> {
    let request = GencalRequest {
        measurement_set: infile,
        output_table: outfile,
        caltype: GencalType::Tsys,
        antenna: String::new(),
        spw: String::new(),
        parameter: Vec::new(),
        gaincurve_table: None,
    };
    gencal_with_output_mode(&request, "", None, None, true, mode, Default::default())
        .map(|report| report.row_count)
        .map_err(|error| TaskFailure::execution(error.to_string()))
}

fn check_fraction(task: &TaskInvocation<'_>) -> Result<f64, TaskFailure> {
    let fraction = match task.value("fraction") {
        Some(ParameterValue::String(text)) if text.trim().is_empty() => 0.1,
        Some(ParameterValue::String(text)) => {
            // CASA uses the '%' position in the stripped string to index the
            // original argument, so leading whitespace affects that slice.
            let (value, scale) = if let Some(index) = text.trim().chars().position(|ch| ch == '%') {
                let limit = text
                    .char_indices()
                    .nth(index)
                    .map_or(text.len(), |(offset, _)| offset);
                (&text[..limit], 0.01)
            } else {
                (text.as_str(), 1.)
            };
            value.trim().parse::<f64>().map_err(|_| {
                let text = casa_contracts::python_repr(&ParameterValue::String(value.into()));
                invalid_fraction(&format!("could not convert string to float: {text}"))
            })? * scale
        }
        Some(ParameterValue::Float(value)) => *value,
        Some(ParameterValue::Integer(value)) => *value as f64,
        Some(ParameterValue::Bool(value)) => u8::from(*value) as f64,
        Some(ParameterValue::Array(_)) => {
            return Err(invalid_fraction(
                "float() argument must be a string or a real number, not 'list'",
            ));
        }
        Some(ParameterValue::Table(_)) => {
            return Err(invalid_fraction(
                "float() argument must be a string or a real number, not 'dict'",
            ));
        }
        _ => return Err(TaskFailure::validation("Invalid fraction value.").at("fraction")),
    };
    if task.integer("noff")? <= 0 && fraction >= 0.5 {
        return Err(
            TaskFailure::validation("Too many edge points. fraction must be < 0.5.").at("fraction"),
        );
    }
    Ok(fraction)
}

fn invalid_fraction(reason: &str) -> TaskFailure {
    TaskFailure::execution(format!(
        "Invalid fraction value (original error message: \"{reason}\")"
    ))
    .at("fraction")
}
