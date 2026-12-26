// SPDX-License-Identifier: LGPL-3.0-or-later
//! Canonical `msexplore` task request/result contracts shared by CLI and UIs.

use std::fs;
use std::path::{Path, PathBuf};

use crate::provider;
use casa_contracts::{ProviderProtocolDescriptor, TaskProviderContract};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(unix)]
use casa_ms::observation_io::UvCoverageSource;
use casa_ms::observation_io::{PlainSummaryError, is_msv4_store, summarize_plain};
use casa_ms::{ListObsOptions, ListObsSummary, MeasurementSet, MsSelection};
use casa_plot_data::msexplore::{
    MsExploreSpec, MsExportFormat, MsFlagEditPreview, MsFlagEditSpec, build_msexplore_payload,
    export_msexplore_plot, preview_msexplore_flag_edit_for_request,
};
#[cfg(unix)]
use casa_plot_data::msexplore::{build_observation_uv_coverage, uses_observation_uv_coverage};

#[cfg(unix)]
use crate::TaskFailure;

/// Stable protocol name advertised by `msexplore --protocol-info`.
pub const MSEXPLORE_TASK_PROTOCOL_NAME: &str = "casa_msexplore_task";
/// Stable protocol version advertised by `msexplore --protocol-info`.
///
/// Version 2 (#833) drops the raster `width`/`height` from plot export
/// requests and artifacts; `txt` is the only export format.
pub const MSEXPLORE_TASK_PROTOCOL_VERSION: u32 = 2;

/// Build the current shared `msexplore` protocol descriptor.
pub fn msexplore_protocol_descriptor() -> ProviderProtocolDescriptor {
    provider::protocol(
        MSEXPLORE_TASK_PROTOCOL_NAME,
        MSEXPLORE_TASK_PROTOCOL_VERSION,
    )
}

/// Optional staged flag edit performed as part of one `msexplore` task request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MsExploreFlagEditRequest {
    /// Staged flag edit specification.
    pub edit: MsFlagEditSpec,
    /// Apply the edit to disk instead of only previewing it.
    #[serde(default)]
    pub apply: bool,
    /// Optional preview-output path written as JSON.
    pub output_path: Option<PathBuf>,
}

/// Optional plot export performed as part of one `msexplore` task request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsExplorePlotExportRequest {
    /// Destination path for the exported plot.
    pub output_path: PathBuf,
    /// Export format (the text point manifest, `txt`).
    pub format: MsExportFormat,
}

/// One end-to-end `msexplore` task request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MsExploreRunTaskRequest {
    /// Canonical `msexplore` plot/summary request.
    pub spec: MsExploreSpec,
    /// Optional summary-output path written in the requested summary format.
    pub summary_output_path: Option<PathBuf>,
    /// Permit replacement of existing output artifacts.
    #[serde(default)]
    pub overwrite_outputs: bool,
    /// Optional staged flag edit request.
    pub flag_edit: Option<MsExploreFlagEditRequest>,
    /// Optional plot export request.
    pub plot_export: Option<MsExplorePlotExportRequest>,
}

impl MsExploreRunTaskRequest {
    /// Execute the request and return structured output metadata.
    /// Run the request. Everything a refusal can find is checked before the
    /// first write, as on the command line (#931): the outputs and the plot
    /// first, then the flag edit, made in memory and saved after the requested
    /// outputs are written.
    pub fn execute(&self) -> Result<MsExploreRunTaskResult, String> {
        check_explore_outputs(
            self.summary_output_path.as_deref(),
            self.flag_edit
                .as_ref()
                .and_then(|edit| edit.output_path.as_deref()),
            self.plot_export
                .as_ref()
                .map(|plot| plot.output_path.as_path()),
            self.flag_edit.is_some(),
            self.overwrite_outputs,
            "pass overwrite_outputs=true to replace it",
        )?;
        if self.flag_edit.is_some() || self.plot_export.is_some() {
            self.spec.validate()?;
        }
        let options = self.spec.selection.to_summary_options();
        if shared_summary_selection(&self.spec.selection, &options)
            && self.spec.plots.is_empty()
            && self.flag_edit.is_none()
            && self.plot_export.is_none()
        {
            let summary =
                summarize_plain(&self.spec.ms_path, &options).map_err(|error| match error {
                    PlainSummaryError::Open(error) => open_error_message(&self.spec.ms_path, error),
                    error => error.to_string(),
                })?;
            let mut result = MsExploreRunTaskResult::plain(summary);
            if let Some(path) = &self.summary_output_path {
                let rendered = result
                    .summary
                    .render(self.spec.summary_format)
                    .map_err(|error| error.to_string())?;
                write_output(path, self.overwrite_outputs, &rendered)?;
                result.summary_output_path = Some(path.clone());
            }
            return Ok(result);
        }
        #[cfg(unix)]
        let uv_output = self
            .plot_export
            .as_ref()
            .filter(|_| self.flag_edit.is_none() && self.summary_output_path.is_none());
        if is_msv4_store(&self.spec.ms_path) {
            #[cfg(unix)]
            if let Some(plot) = uv_output
                && let Some((result, _)) = export_whole_window_uv(
                    &self.spec,
                    &plot.output_path,
                    UvCoverageSource::Msv4 {
                        path: &self.spec.ms_path,
                        options: &options,
                    },
                )
                .map_err(|error| error.message)?
            {
                return Ok(result);
            }
            if self.flag_edit.is_some() {
                return Err(MSV4_PROFILE.into());
            }
            #[cfg(unix)]
            {
                return execute_msv4_explore(self, &options);
            }
            #[cfg(not(unix))]
            return Err(MSV4_PROFILE.into());
        }
        let mut ms = MeasurementSet::open(&self.spec.ms_path)
            .map_err(|error| open_error_message(&self.spec.ms_path, error))?;

        let summary = ListObsSummary::from_ms_with_options(&ms, &options)
            .map_err(|error| error.to_string())?;
        #[cfg(unix)]
        if let Some(plot) = uv_output
            && let Some((result, _)) = export_whole_window_uv(
                &self.spec,
                &plot.output_path,
                UvCoverageSource::Native {
                    ms: &ms,
                    summary: &summary,
                },
            )
            .map_err(|error| error.message)?
        {
            return Ok(result);
        }
        let flag_edit_preview = match &self.flag_edit {
            Some(flag_edit) if flag_edit.apply => Some(
                casa_plot_data::msexplore::apply_msexplore_flag_edit_for_request(
                    &mut ms,
                    &self.spec,
                    &flag_edit.edit,
                )?,
            ),
            Some(flag_edit) => Some(preview_msexplore_flag_edit_for_request(
                &ms,
                &self.spec,
                &flag_edit.edit,
            )?),
            None => None,
        };
        if let Some(path) = self.summary_output_path.as_deref() {
            let rendered = summary
                .render(self.spec.summary_format)
                .map_err(|error| error.to_string())?;
            write_output(path, self.overwrite_outputs, &rendered)?;
        }
        if let (Some(edit), Some(preview)) = (&self.flag_edit, &flag_edit_preview)
            && let Some(path) = edit.output_path.as_deref()
        {
            let json = serde_json::to_string_pretty(preview)
                .map_err(|error| format!("serialize flag preview: {error}"))?;
            write_output(path, self.overwrite_outputs, &json)?;
        }

        let plot_export = if let Some(plot_export) = &self.plot_export {
            let payload = build_msexplore_payload(&ms, &self.spec)?;
            match plot_export.format {
                MsExportFormat::Txt => export_msexplore_plot(&payload, &plot_export.output_path)?,
            }
            Some(MsExplorePlotArtifact {
                output_path: plot_export.output_path.clone(),
                format: plot_export.format,
            })
        } else {
            None
        };

        if self.flag_edit.as_ref().is_some_and(|edit| edit.apply) {
            ms.save().map_err(|error| error.to_string())?;
        }
        Ok(MsExploreRunTaskResult {
            summary,
            summary_output_path: self.summary_output_path.clone(),
            flag_edit_preview,
            flag_edit_output_path: self
                .flag_edit
                .as_ref()
                .and_then(|flag_edit| flag_edit.output_path.clone()),
            plot_export,
        })
    }
}

pub(super) const MSV4_PROFILE: &str = "msexplore supports MSv4 plain summaries, whole-window UV coverage, and observation-backed visibility/metadata scatter plots (flag editing requires MSv2)";

#[cfg(unix)]
fn execute_msv4_explore(
    request: &MsExploreRunTaskRequest,
    options: &ListObsOptions,
) -> Result<MsExploreRunTaskResult, String> {
    use casa_ms::observation_io::{OpenOptions, open};
    use casa_plot_data::msexplore::build_observation_msexplore_payload;

    let header_only_summary = request.plot_export.is_some()
        && request.summary_output_path.is_none()
        && !shared_summary_selection(&request.spec.selection, options);
    let effective_options;
    let summary_arg = if header_only_summary {
        effective_options = ListObsOptions {
            verbose: options.verbose,
            ..ListObsOptions::default()
        };
        &effective_options
    } else {
        options
    };
    let summary =
        summarize_plain(&request.spec.ms_path, summary_arg).map_err(|error| match error {
            PlainSummaryError::Open(error) => open_error_message(&request.spec.ms_path, error),
            error => error.to_string(),
        })?;
    if let Some(path) = request.summary_output_path.as_deref() {
        let rendered = summary
            .render(request.spec.summary_format)
            .map_err(|error| error.to_string())?;
        write_output(path, request.overwrite_outputs, &rendered)?;
    }
    let plot_export = if let Some(plot_export) = &request.plot_export {
        let obs = open(&request.spec.ms_path, &OpenOptions::default())
            .map_err(|error| format!("open MSv4 {}: {error}", request.spec.ms_path.display()))?;
        let payload = build_observation_msexplore_payload(
            obs.as_ref(),
            &request.spec,
            true,
            Some(&summary),
            false,
        )?;
        match plot_export.format {
            MsExportFormat::Txt => export_msexplore_plot(&payload, &plot_export.output_path)?,
        }
        Some(MsExplorePlotArtifact {
            output_path: plot_export.output_path.clone(),
            format: plot_export.format,
        })
    } else {
        None
    };
    Ok(MsExploreRunTaskResult {
        summary,
        summary_output_path: request.summary_output_path.clone(),
        flag_edit_preview: None,
        flag_edit_output_path: None,
        plot_export,
    })
}

#[cfg(unix)]
pub(super) fn export_whole_window_uv(
    spec: &MsExploreSpec,
    path: &Path,
    source: UvCoverageSource<'_>,
) -> Result<Option<(MsExploreRunTaskResult, String)>, TaskFailure> {
    use casa_ms::observation_io::ObservationError;

    if !uses_observation_uv_coverage(spec) {
        return Ok(None);
    }
    let msv4 = matches!(source, UvCoverageSource::Msv4 { .. });
    let product = build_observation_uv_coverage(spec, source).map_err(|error| match error {
        PlainSummaryError::Open(error) => {
            TaskFailure::execution(open_error_message(&spec.ms_path, error))
        }
        PlainSummaryError::Selector { parameter, reason } => {
            TaskFailure::validation(reason).at(parameter)
        }
        PlainSummaryError::Observation(
            ObservationError::Unsupported { .. } | ObservationError::InvalidRequest { .. },
        ) if msv4 => TaskFailure::validation(error.to_string()).at("vis"),
        error => TaskFailure::execution(error.to_string()),
    })?;
    let Some((summary, payload)) = product else {
        return Ok(None);
    };
    let text = summary
        .render(spec.summary_format)
        .map_err(|error| TaskFailure::execution(error.to_string()))?;
    export_msexplore_plot(&payload, path).map_err(TaskFailure::execution)?;
    let mut result = MsExploreRunTaskResult::plain(summary.into_owned());
    result.plot_export = Some(MsExplorePlotArtifact {
        output_path: path.to_path_buf(),
        format: MsExportFormat::Txt,
    });
    Ok(Some((result, text)))
}

/// Selectors the shared summary can interpret without a native plot, flag
/// edit or arbitrary row-selection route. The summary options do not carry
/// DATA_DESC_ID or STATE_ID even when the request sets them.
pub(super) fn shared_summary_selection(selection: &MsSelection, options: &ListObsOptions) -> bool {
    selection.data_description.is_none()
        && selection.state.is_none()
        && options.supports_plain_summary_selection()
}

/// Metadata for one plot artifact written by `msexplore`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsExplorePlotArtifact {
    /// Destination path for the exported plot.
    pub output_path: PathBuf,
    /// Export format (the text point manifest, `txt`).
    pub format: MsExportFormat,
}

/// Structured result for one `msexplore` task execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MsExploreRunTaskResult {
    /// Structured MeasurementSet summary.
    pub summary: ListObsSummary,
    /// Summary artifact path when one was written.
    pub summary_output_path: Option<PathBuf>,
    /// Structured staged-flag preview when requested.
    pub flag_edit_preview: Option<MsFlagEditPreview>,
    /// Flag-preview artifact path when one was written.
    pub flag_edit_output_path: Option<PathBuf>,
    /// Plot artifact metadata when a plot was exported.
    pub plot_export: Option<MsExplorePlotArtifact>,
}

impl MsExploreRunTaskResult {
    pub(super) fn plain(summary: ListObsSummary) -> Self {
        Self {
            summary,
            summary_output_path: None,
            flag_edit_preview: None,
            flag_edit_output_path: None,
            plot_export: None,
        }
    }
}

pub(super) fn open_error_message(path: &Path, error: impl std::fmt::Display) -> String {
    if path.is_dir() {
        format!(
            "msexplore currently supports MeasurementSets only; failed to open {} as an MS: {error}",
            path.display()
        )
    } else {
        format!("open MeasurementSet {}: {error}", path.display())
    }
}

/// Canonical `msexplore` task request envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "request", rename_all = "snake_case")]
pub enum MsExploreTaskRequest {
    /// Execute one `msexplore` request.
    Run(MsExploreRunTaskRequest),
}

impl MsExploreTaskRequest {
    /// Execute the request and return the canonical task result envelope.
    pub fn execute(&self) -> Result<MsExploreTaskResult, String> {
        match self {
            Self::Run(request) => Ok(MsExploreTaskResult::Run(request.execute()?)),
        }
    }
}

/// Canonical `msexplore` task result envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "result", rename_all = "snake_case")]
pub enum MsExploreTaskResult {
    /// Completed end-to-end `msexplore` run.
    Run(MsExploreRunTaskResult),
}

/// Build the current `msexplore` schema bundle with the shared envelope.
pub fn msexplore_task_schema_bundle() -> TaskProviderContract {
    provider::one_shot::<MsExploreTaskRequest, MsExploreTaskResult>(
        msexplore_protocol_descriptor(),
        &["msexplore", "plotms", "listobs"],
    )
}

/// Resolve file aliases before applying an edit. A destination that does
/// not exist yet is identified by its parent directory and file name.
pub(super) fn check_explore_outputs(
    summary: Option<&Path>,
    preview: Option<&Path>,
    plot: Option<&Path>,
    editing: bool,
    overwrite: bool,
    hint: &str,
) -> Result<(), String> {
    let outputs = [
        ("summary output", summary),
        ("flag output", preview),
        ("plot output", plot),
    ];
    refuse_unwritable_outputs(&outputs, overwrite, hint)?;
    if !editing {
        return Ok(());
    }
    let mut seen: [Option<(PathBuf, Option<fs::Metadata>)>; 3] = [None, None, None];
    for (index, (role, path)) in outputs.into_iter().enumerate() {
        let Some(path) = path else { continue };
        let (resolved, metadata) = edit_destination(path)
            .map_err(|error| format!("cannot write {role} {}: {error}", path.display()))?;
        for (prior, entry) in seen[..index].iter().enumerate() {
            let Some((other, _info)) = entry else {
                continue;
            };
            let alias = *other == resolved;
            #[cfg(unix)]
            let alias = alias
                || _info.as_ref().zip(metadata.as_ref()).is_some_and(|(a, b)| {
                    use std::os::unix::fs::MetadataExt;
                    a.dev() == b.dev() && a.ino() == b.ino()
                });
            if alias {
                return Err(format!(
                    "the {} and the {role} both name {}; give each its own file",
                    outputs[prior].0,
                    path.display()
                ));
            }
        }
        seen[index] = Some((resolved, metadata));
    }
    Ok(())
}

fn edit_destination(path: &Path) -> std::io::Result<(PathBuf, Option<fs::Metadata>)> {
    match path.symlink_metadata() {
        Ok(entry) => {
            let file = if entry.is_symlink() {
                path.metadata()?
            } else {
                entry
            };
            if !file.is_file() || file.permissions().readonly() {
                return Err(std::io::Error::other("expected a writable regular file"));
            }
            Ok((path.canonicalize()?, Some(file)))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some(name) = path.file_name() else {
                return Err(error);
            };
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let directory = parent.metadata()?;
            if !directory.is_dir() || directory.permissions().readonly() {
                return Err(std::io::Error::other(
                    "expected a writable parent directory",
                ));
            }
            Ok((parent.canonicalize()?.join(name), None))
        }
        Err(error) => Err(error),
    }
}

/// Refuse a run, before it writes or flags anything, whose named outputs
/// (by role) cannot all be written: two that name one file, or one that
/// already exists unless `overwrite`. A refused run then changes nothing;
/// CASA's `plotms` refuses an existing `plotfile` the same way (#931).
pub(crate) fn refuse_unwritable_outputs(
    outputs: &[(&str, Option<&Path>)],
    overwrite: bool,
    hint: &str,
) -> Result<(), String> {
    let named = outputs
        .iter()
        .filter_map(|(role, path)| Some((*role, (*path)?)))
        .collect::<Vec<_>>();
    let resolved = |path: &Path| std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    for (index, (role, path)) in named.iter().enumerate() {
        if let Some((earlier, _)) = named[..index]
            .iter()
            .find(|(_, earlier)| resolved(earlier) == resolved(path))
        {
            return Err(format!(
                "the {earlier} and the {role} both name {}; give each its own file",
                path.display()
            ));
        }
    }
    if overwrite {
        return Ok(());
    }
    match named.iter().find(|(_, path)| path.exists()) {
        Some((_, path)) => Err(format!(
            "refusing to overwrite existing output {}; {hint}",
            path.display()
        )),
        None => Ok(()),
    }
}

pub(super) fn write_output(path: &Path, overwrite: bool, text: &str) -> Result<(), String> {
    if path.exists() && !overwrite {
        return Err(format!(
            "refusing to overwrite existing output {}; pass overwrite_outputs=true to replace it",
            path.display()
        ));
    }
    fs::write(path, text).map_err(|error| format!("write output {}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use casa_contracts::ProviderSurfaceKind;
    use tempfile::tempdir;

    use super::{
        MSEXPLORE_TASK_PROTOCOL_NAME, MSEXPLORE_TASK_PROTOCOL_VERSION, MsExploreRunTaskRequest,
        MsExploreTaskRequest, msexplore_protocol_descriptor, msexplore_task_schema_bundle,
        write_output,
    };
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::msexplore::{MsExploreSpec, MsPageExportRange, MsPlotPreset, MsPlotSpec};

    fn test_spec(ms_path: &str) -> MsExploreSpec {
        MsExploreSpec {
            ms_path: ms_path.into(),
            summary_format: MeasurementSetSummaryOutputFormat::Text,
            selection: MsSelection::default(),
            header_items: Vec::new(),
            page_title: None,
            exprange: MsPageExportRange::Current,
            max_plot_points: 100,
            plots: vec![MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime)],
        }
    }

    #[test]
    fn schema_bundle_uses_current_protocol_and_projection() {
        let bundle = msexplore_task_schema_bundle();
        bundle.validate().expect("shared provider envelope");
        assert_eq!(bundle.protocol.protocol_name, MSEXPLORE_TASK_PROTOCOL_NAME);
        assert_eq!(
            bundle.protocol.protocol_version,
            MSEXPLORE_TASK_PROTOCOL_VERSION
        );
        assert_eq!(bundle.protocol.surface_kind, ProviderSurfaceKind::Task);
        assert_eq!(bundle.semantic.operations.len(), 1);
        assert_eq!(bundle.semantic.operations[0].request_kind, "run");
        assert!(bundle.components.contains_key("MsExploreRunTaskRequest"));
        let expected = ["msexplore", "plotms", "listobs"];
        assert_eq!(
            bundle
                .parameter_surfaces
                .iter()
                .map(|surface| surface.surface.id())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(
            bundle
                .parameter_surfaces
                .iter()
                .all(|surface| surface.validate().is_ok())
        );
        assert_eq!(
            serde_json::to_value(&bundle).unwrap()["parameter_surfaces"]
                .as_array()
                .unwrap()
                .len(),
            expected.len()
        );
    }

    #[test]
    fn protocol_info_matches_public_constants() {
        let info = msexplore_protocol_descriptor();
        assert_eq!(info.protocol_name, MSEXPLORE_TASK_PROTOCOL_NAME);
        assert_eq!(info.protocol_version, MSEXPLORE_TASK_PROTOCOL_VERSION);
        assert_eq!(MSEXPLORE_TASK_PROTOCOL_VERSION, 2);
        assert_eq!(info.surface_kind, ProviderSurfaceKind::Task);
    }

    #[test]
    fn request_and_result_envelopes_round_trip_with_stable_kind_tags() {
        let request = MsExploreTaskRequest::Run(MsExploreRunTaskRequest {
            spec: test_spec("example.ms"),
            summary_output_path: None,
            overwrite_outputs: true,
            flag_edit: None,
            plot_export: None,
        });
        let request_json = serde_json::to_string_pretty(&request).expect("serialize request");
        assert!(request_json.contains("\"kind\": \"run\""));
        assert!(request_json.contains("\"ms_path\": \"example.ms\""));
        assert_eq!(
            serde_json::from_str::<MsExploreTaskRequest>(&request_json).expect("parse request"),
            request
        );
    }

    #[test]
    fn write_output_refuses_existing_files_unless_overwrite_is_enabled() {
        let dir = tempdir().expect("tempdir");
        let output = dir.path().join("summary.txt");
        write_output(&output, false, "first").expect("first write");
        let error = write_output(&output, false, "second").expect_err("overwrite guard");
        assert!(error.contains("refusing to overwrite existing output"));
        assert_eq!(
            std::fs::read_to_string(&output).expect("read output"),
            "first"
        );

        write_output(&output, true, "second").expect("overwrite");
        assert_eq!(
            std::fs::read_to_string(&output).expect("read output"),
            "second"
        );
    }
}
