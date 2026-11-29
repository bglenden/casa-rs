// SPDX-License-Identifier: LGPL-3.0-or-later
//! CLI admission for shared UV text export.

use casa_ms::ListObsOptions;
use casa_ms::observation_io::UvCoverageSource;

use super::{
    CliOptions, MeasurementSet, MeasurementSetSummary, MsExploreSpec, MsPlotPreset, Path,
    RunOutcome, TaskFailure, build_explore_spec,
};
use crate::ms::msexplore::task_contract::export_whole_window_uv;

pub(super) fn output(options: &CliOptions, msexplore: bool) -> Option<&Path> {
    options.plot_output.as_deref().filter(|_| {
        msexplore
            && options.preset == Some(MsPlotPreset::UvCoverage)
            && options.page_spec.is_none()
            && options.summary_output.is_none()
            && options.flag_output.is_none()
            && options.flag_action.is_none()
    })
}

pub(super) fn msv4(
    options: &CliOptions,
    summary_options: &ListObsOptions,
    path: &Path,
) -> Result<Option<RunOutcome>, TaskFailure> {
    let spec = build_explore_spec(options, false, false).map_err(TaskFailure::validation)?;
    export(
        &spec,
        path,
        UvCoverageSource::Msv4 {
            path: &options.ms_path,
            options: summary_options,
        },
    )
}

pub(super) fn native(
    spec: &MsExploreSpec,
    path: &Path,
    ms: &MeasurementSet,
    summary: &MeasurementSetSummary,
) -> Result<Option<RunOutcome>, TaskFailure> {
    export(spec, path, UvCoverageSource::Native { ms, summary })
}

fn export(
    spec: &MsExploreSpec,
    path: &Path,
    source: UvCoverageSource<'_>,
) -> Result<Option<RunOutcome>, TaskFailure> {
    export_whole_window_uv(spec, path, source).map(|result| {
        result.map(|(result, text)| RunOutcome {
            result,
            text,
            note: None,
        })
    })
}
