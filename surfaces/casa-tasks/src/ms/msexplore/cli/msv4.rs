// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-backed MSv4 execution for `msexplore` and `plotms`.

use std::path::Path;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};
use casa_contracts::CasaValue;
use casa_ms::observation_io::{OpenOptions, PlainSummaryError, open, summarize_plain};
use casa_ms::{ListObsOptions, MeasurementSetSummaryOutputFormat, MsSelection};
use casa_plot_data::msexplore::{
    MsAxis, MsExploreSpec, MsExportFormat, build_observation_msexplore_output,
    build_observation_msexplore_payload, export_msexplore_plot, reference_midnight,
};

use super::super::plotms_figure::{self, AxisPresentation};
use super::super::plotms_text::{self, ExportAxes, MetadataSource};
use super::super::task_contract::{
    MSV4_PROFILE, MsExploreRunTaskResult, open_error_message, write_output,
};
use super::{CliOptions, RunOutcome, build_explore_spec, plotms_options};

fn plain_summary_failure(ms_path: &Path, error: PlainSummaryError) -> TaskFailure {
    match error {
        PlainSummaryError::Open(error) => {
            TaskFailure::execution(open_error_message(ms_path, error))
        }
        PlainSummaryError::Observation(
            casa_ms::observation_io::ObservationError::Unsupported { .. }
            | casa_ms::observation_io::ObservationError::InvalidRequest { .. },
        ) => TaskFailure::validation(error.to_string()).at("vis"),
        PlainSummaryError::Selector { parameter, reason } => {
            TaskFailure::validation(reason).at(parameter)
        }
        error => TaskFailure::execution(error.to_string()),
    }
}

pub(super) fn run_plain_summary(
    options: &CliOptions,
    summary_options: &casa_ms::ListObsOptions,
) -> Result<RunOutcome, TaskFailure> {
    let summary = summarize_plain(&options.ms_path, summary_options)
        .map_err(|error| plain_summary_failure(&options.ms_path, error))?;
    let mut result = MsExploreRunTaskResult::plain(summary);
    let mut text = result
        .summary
        .render(options.summary_format)
        .map_err(|error| TaskFailure::execution(error.to_string()))?;
    if let Some(path) = &options.summary_output {
        write_output(path, options.overwrite, &text).map_err(TaskFailure::execution)?;
        result.summary_output_path = Some(path.clone());
        text.clear();
    }
    Ok(RunOutcome {
        result,
        text,
        note: None,
    })
}

pub(super) fn dispatch_explore(
    options: &CliOptions,
    summary_options: &casa_ms::ListObsOptions,
    has_flag_edit: bool,
) -> Result<RunOutcome, TaskFailure> {
    if has_flag_edit {
        return Err(TaskFailure::validation(MSV4_PROFILE).at("vis"));
    }
    if options.plot_output.is_none()
        && !super::super::task_contract::shared_summary_selection(
            &options.selection,
            summary_options,
        )
    {
        return Err(TaskFailure::validation(
            "MSv4 plain summary supports only field, scan, timerange and spw selection",
        )
        .at("vis"));
    }
    let explore_spec = options
        .plot_output
        .is_some()
        .then(|| build_explore_spec(options, false, false))
        .transpose()
        .map_err(TaskFailure::validation)?;
    run_msv4_explore(options, summary_options, explore_spec.as_ref())
}

pub(super) fn run_msv4_explore(
    options: &CliOptions,
    summary_options: &ListObsOptions,
    explore_spec: Option<&MsExploreSpec>,
) -> Result<RunOutcome, TaskFailure> {
    let failed = TaskFailure::execution;
    let header_only_summary = options.plot_output.is_some()
        && options.summary_output.is_none()
        && !super::super::task_contract::shared_summary_selection(
            &options.selection,
            summary_options,
        );
    let effective_summary_options;
    let summary_arg = if header_only_summary {
        effective_summary_options = ListObsOptions {
            verbose: summary_options.verbose,
            ..ListObsOptions::default()
        };
        &effective_summary_options
    } else {
        summary_options
    };
    let summary = summarize_plain(&options.ms_path, summary_arg)
        .map_err(|error| plain_summary_failure(&options.ms_path, error))?;
    let summary_text = summary
        .render(options.summary_format)
        .map_err(|error| failed(error.to_string()))?;
    let mut text = String::new();
    match options.summary_output.as_deref() {
        Some(path) => write_output(path, options.overwrite, &summary_text).map_err(failed)?,
        None => text = summary_text,
    }
    let plot_export = if let (Some(spec), Some(path)) =
        (explore_spec, options.plot_output.as_deref())
    {
        let obs = open(&options.ms_path, &OpenOptions::default())
            .map_err(|e| failed(format!("open MSv4 {}: {e}", options.ms_path.display())))?;
        let payload =
            build_observation_msexplore_payload(obs.as_ref(), spec, true, Some(&summary), false)
                .map_err(|e| TaskFailure::validation(e).at("vis"))?;
        export_msexplore_plot(&payload, path).map_err(failed)?;
        Some(super::super::task_contract::MsExplorePlotArtifact {
            output_path: path.to_path_buf(),
            format: MsExportFormat::Txt,
        })
    } else {
        None
    };
    let note = if options.plot_output.is_none() && options.summary_output.is_none() {
        if options.summary_format == MeasurementSetSummaryOutputFormat::Json {
            None
        } else {
            Some(text.clone())
        }
    } else {
        None
    };
    Ok(RunOutcome {
        result: MsExploreRunTaskResult {
            summary,
            summary_output_path: options.summary_output.clone(),
            flag_edit_preview: None,
            flag_edit_output_path: None,
            plot_export,
        },
        text,
        note,
    })
}

pub(super) struct Msv4VisibilityPlotConfig<'a> {
    pub(super) array_payload: Option<&'a Path>,
    pub(super) static_grid: Option<casa_plot_data::plot_document::PlotLayout>,
    pub(super) is_text: bool,
    pub(super) has_calibration: bool,
    pub(super) has_atmosphere: bool,
    pub(super) has_phasecenter: bool,
}

pub(super) fn run_msv4_visibility_plot(
    task: &TaskInvocation<'_>,
    mut options: CliOptions,
    config: Msv4VisibilityPlotConfig<'_>,
) -> Result<TaskSuccess, TaskFailure> {
    let Msv4VisibilityPlotConfig {
        array_payload,
        static_grid,
        is_text,
        has_calibration,
        has_atmosphere,
        has_phasecenter,
    } = config;
    if has_calibration {
        return Err(TaskFailure::validation(
            "PlotMS on-the-fly calibration requires an MSv2 MeasurementSet (#1055)",
        )
        .at("vis"));
    }
    if has_atmosphere {
        return Err(TaskFailure::validation(
            "PlotMS showatm/showtsky atmosphere overlay requires an MSv2 MeasurementSet (#1055)",
        )
        .at("vis"));
    }
    if has_phasecenter {
        return Err(TaskFailure::validation(
            "PlotMS phasecenter transform on MSv4 is unavailable (#1055)",
        )
        .at("vis"));
    }
    if !options.additional_ordinates.is_empty() {
        return Err(TaskFailure::validation(
            "PlotMS multi-ordinate y-lists on MSv4 are unavailable (#1055)",
        )
        .at("vis"));
    }
    if !options.selection.selectdata {
        options.selection = MsSelection::default();
    }
    let show = task.flag("showgui")?;
    let output = options.plot_output.as_deref();
    let text_file = output.filter(|_| is_text);
    let figure_file = output.filter(|_| !is_text);
    let mut plots = Vec::new();
    if output.is_some() || show {
        let spec = build_explore_spec(&options, false, true).map_err(TaskFailure::validation)?;
        let primary_column = spec.plots[0].data_column;
        if options
            .x_data_column
            .is_some_and(|col| col != primary_column)
            || options
                .secondary_y_data_column
                .is_some_and(|col| col != primary_column)
            || options
                .weight_axis_columns
                .iter()
                .any(|&col| col.is_some_and(|c| c != primary_column))
        {
            return Err(TaskFailure::validation(
                "PlotMS distinct x/secondary/weight data columns on MSv4 are unavailable (#1055)",
            )
            .at("vis"));
        }
        let obs = open(&options.ms_path, &OpenOptions::default()).map_err(|error| {
            TaskFailure::execution(format!("open MSv4 {}: {error}", options.ms_path.display()))
        })?;
        let include_flagged = plotms_options::raw_symbol_visibility(task).flagged;
        let built = build_observation_msexplore_output(
            obs.as_ref(),
            &spec,
            true,
            None,
            include_flagged,
            text_file.is_some(),
        )
        .map_err(|error| TaskFailure::validation(error).at("vis"))?;
        let plot = &spec.plots[0];
        let clock_reference = if (show || figure_file.is_some())
            && (plot.x_axis == MsAxis::Time || plot.y_axes.contains(&MsAxis::Time))
        {
            reference_midnight(built.min_time_mjd_s.into_iter())
        } else {
            None
        };
        if show || figure_file.is_some() {
            let arrays = array_payload.ok_or_else(|| {
                TaskFailure::validation("use casars.tasks.plotms for rendered figures")
            })?;
            let frame = plotms_figure::reporting_frame_catalogue(obs.catalogue(), plot);
            plots = plotms_figure::prepare(
                task,
                &built.payload,
                arrays,
                figure_file,
                show,
                &[],
                AxisPresentation {
                    spectra: &[],
                    columns: options.figure_axis_columns(
                        options.plotms_axis_columns(),
                        false,
                        None,
                    ),
                    spec: plot,
                    clock_reference,
                    frequency_frame: frame,
                },
            )?;
            if let Some(layout) = static_grid {
                plots[0].document.layout = Some(layout);
            }
        }
        if let Some(path) = text_file {
            plotms_text::write_export(
                task,
                MetadataSource::Observation(&built.rows),
                &built.payload,
                path,
                &[],
                &[],
                ExportAxes {
                    ordinates: &spec.plots[0].y_axes,
                    channel_major: true,
                },
            )?;
        }
    } else {
        let _spec = build_explore_spec(&options, false, true).map_err(TaskFailure::validation)?;
        let _obs = open(&options.ms_path, &OpenOptions::default()).map_err(|error| {
            TaskFailure::execution(format!("open MSv4 {}: {error}", options.ms_path.display()))
        })?;
    }
    let _ = MSV4_PROFILE;
    TaskSuccess::new(
        CasaValue::None,
        &serde_json::json!({"text_file": text_file, "plots": plots}),
    )
}
