// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::{Path, PathBuf};

use casa_contracts::{
    DefaultSpec, ManagedResultDecoder, ParameterValue, RunProductDescriptor, RunProductKind,
    RunProductRole, RunProductSource, SurfaceContractBundle,
};
use serde::Deserialize;
use thiserror::Error;

/// A declared product from a successfully completed task.
///
/// Dataset metadata is intentionally absent. A domain probe is the only valid
/// source of that metadata, and consumers retain this reference with a
/// diagnostic when probing fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunProductReference {
    pub id: String,
    pub role: RunProductRole,
    pub resource_kind: RunProductKind,
    pub label: String,
    pub path: PathBuf,
    pub exists: bool,
    pub preview_path: Option<PathBuf>,
    pub preview_exists: bool,
    pub diagnostic: Option<String>,
}

/// Rust-decoded successful task completion projected to application surfaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCompletion {
    pub surface_id: String,
    pub summary: String,
    pub products: Vec<RunProductReference>,
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TaskCompletionError {
    #[error("unknown managed result for {surface:?}: {detail}")]
    MalformedResult { surface: String, detail: String },
    #[error("surface {surface:?} declares decoded products without a managed decoder")]
    MissingDecoder { surface: String },
    #[error("surface {surface:?} is missing required product value {parameter:?}")]
    MissingProductValue { surface: String, parameter: String },
}

/// Decode a successful provider result and project only contract-declared products.
///
/// The caller supplies resolved parameter strings because several providers
/// report success without repeating their output path in the result. The
/// last value for each exact parameter name wins. Unmanaged surfaces ignore
/// the result.
pub fn decode_task_completion(
    bundle: &SurfaceContractBundle,
    result: &serde_json::Value,
    workspace: &Path,
    values: &[(String, String)],
) -> Result<TaskCompletion, TaskCompletionError> {
    let surface = &bundle.surface;
    let execution = surface.execution();
    let decoder = execution
        .managed_output
        .as_ref()
        .map(|managed| managed.decoder);
    let decoded = decode_result(surface.id(), decoder, result).map_err(|error| {
        TaskCompletionError::MalformedResult {
            surface: surface.id().to_owned(),
            detail: error.to_string(),
        }
    })?;
    let mut products = Vec::new();
    for descriptor in execution.products.descriptors() {
        match &descriptor.source {
            RunProductSource::Parameter { parameter } => {
                let value = values
                    .iter()
                    .rfind(|(name, _)| name == parameter)
                    .map(|(_, value)| value.trim())
                    .filter(|value| !value.is_empty() && *value != "none")
                    .or_else(|| {
                        if surface.id() != "immath" || parameter != "outfile" {
                            return None;
                        }
                        let binding = surface
                            .bindings()
                            .iter()
                            .find(|entry| entry.name == *parameter)?;
                        match &binding.default {
                            DefaultSpec::Literal {
                                value: ParameterValue::String(default),
                            } if !default.is_empty() => Some(default.as_str()),
                            _ => None,
                        }
                    });
                let Some(value) = value else {
                    if descriptor.optional {
                        continue;
                    }
                    return Err(TaskCompletionError::MissingProductValue {
                        surface: surface.id().to_string(),
                        parameter: parameter.clone(),
                    });
                };
                products.push(product_from_parameter(descriptor, value, workspace));
            }
            RunProductSource::DecodedArtifacts => {
                let Some(artifacts) = &decoded.artifacts else {
                    return Err(TaskCompletionError::MissingDecoder {
                        surface: surface.id().to_string(),
                    });
                };
                products.extend(artifacts.iter().map(|artifact| {
                    product_from_artifact(surface.id(), descriptor, artifact, workspace)
                }));
            }
        }
    }
    Ok(TaskCompletion {
        surface_id: surface.id().to_string(),
        summary: decoded.summary,
        products,
        diagnostics: decoded.diagnostics,
    })
}

fn product_from_parameter(
    descriptor: &RunProductDescriptor,
    value: &str,
    workspace: &Path,
) -> RunProductReference {
    let path = workspace.join(value);
    let exists = path.exists();
    RunProductReference {
        id: descriptor.id.clone(),
        role: descriptor.role,
        resource_kind: descriptor.resource_kind,
        label: path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&descriptor.id)
            .to_string(),
        exists,
        preview_path: None,
        preview_exists: false,
        diagnostic: (!exists).then(|| {
            format!(
                "declared product {} does not exist after successful completion",
                path.display()
            )
        }),
        path,
    }
}

/// A product a managed result names; its own resource kind, when it gives
/// one, over the descriptor's.
fn product_from_artifact(
    surface: &str,
    descriptor: &RunProductDescriptor,
    artifact: &ArtifactWire,
    workspace: &Path,
) -> RunProductReference {
    let path = workspace.join(&artifact.path);
    let exists = (artifact.exists || artifact.render_pending) && path.exists();
    RunProductReference {
        id: format!("{}:{}", descriptor.id, artifact.kind),
        role: descriptor.role,
        resource_kind: artifact.resource_kind.unwrap_or(descriptor.resource_kind),
        label: artifact.label.clone(),
        exists,
        preview_path: None,
        preview_exists: false,
        diagnostic: (!exists).then(|| {
            format!(
                "{surface} declared product {} but an exact path check did not find it",
                path.display()
            )
        }),
        path,
    }
}

struct DecodedResult {
    summary: String,
    diagnostics: Vec<String>,
    // None means the decoder cannot supply artifacts. An empty list is valid.
    artifacts: Option<Vec<ArtifactWire>>,
}

fn decode_result(
    surface: &str,
    decoder: Option<ManagedResultDecoder>,
    result: &serde_json::Value,
) -> serde_json::Result<DecodedResult> {
    use ManagedResultDecoder::*;

    let mut diagnostics = Vec::new();
    let (summary, artifacts) = match decoder {
        None => (format!("{surface} completed"), None),
        Some(CalibrationReportV1) => {
            let output = CalibrationResultWire::deserialize(result)?;
            (format!("Calibration result: {}", output.kind), None)
        }
        Some(ImagerRunV1) => {
            let ImagerOutputWire { run, artifacts } = ImagerOutputWire::deserialize(result)?;
            diagnostics = run.warnings;
            let summary = format!(
                "{} gridded samples, {} major cycles, {} minor iterations",
                run.gridded_samples, run.major_cycles, run.minor_iterations
            );
            (summary, Some(artifacts))
        }
        Some(ImmomentsRunV1) => {
            let artifacts = MomentsOutputWire::deserialize(result)?.artifacts();
            (
                format!("{} moment images", artifacts.len()),
                Some(artifacts),
            )
        }
        Some(PlotmsRunV1) => {
            let artifacts = PlotmsOutputWire::deserialize(result)?.artifacts();
            ("plotms completed".into(), Some(artifacts))
        }
        Some(PredictcompRunV1) => {
            let output = PredictcompOutputWire::deserialize(result)?;
            ("predictcomp completed".into(), Some(output.artifacts))
        }
        Some(SimobserveRunV1) => {
            let SimobserveOutputWire { run, artifacts } =
                SimobserveOutputWire::deserialize(result)?;
            diagnostics = run.warnings;
            (
                format!("{} products of {}", artifacts.len(), run.stem),
                Some(artifacts),
            )
        }
    };
    Ok(DecodedResult {
        summary,
        diagnostics,
        artifacts,
    })
}

#[derive(Deserialize)]
struct PredictcompOutputWire {
    artifacts: Vec<ArtifactWire>,
}

#[derive(Deserialize)]
struct MomentsOutputWire {
    result: MomentProductsWire,
}

#[derive(Deserialize)]
struct MomentProductsWire {
    products: Vec<MomentProductWire>,
}

#[derive(Deserialize)]
struct MomentProductWire {
    moment: i32,
    outfile: String,
}

impl MomentsOutputWire {
    fn artifacts(self) -> Vec<ArtifactWire> {
        self.result
            .products
            .into_iter()
            .map(|product| ArtifactWire {
                kind: product.moment.to_string(),
                label: format!("Moment {}", product.moment),
                path: product.outfile,
                exists: true,
                render_pending: false,
                resource_kind: Some(RunProductKind::CasaImage),
            })
            .collect()
    }
}

#[derive(Deserialize)]
struct CalibrationResultWire {
    kind: String,
}

#[derive(Deserialize)]
struct ImagerOutputWire {
    run: ImagerRunWire,
    artifacts: Vec<ArtifactWire>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct PlotmsOutputWire {
    text_file: Option<String>,
    plot_export: Option<PlotmsTextExport>,
    plots: Vec<PlotmsFigure>,
}

impl PlotmsOutputWire {
    fn artifacts(self) -> Vec<ArtifactWire> {
        let text = self
            .text_file
            .or_else(|| self.plot_export.map(|export| export.output_path));
        text.into_iter()
            .map(|path| (path, false))
            .chain(
                self.plots
                    .into_iter()
                    .filter_map(|plot| plot.output_file.map(|path| (path, true))),
            )
            .enumerate()
            .map(|(index, (path, render_pending))| ArtifactWire {
                kind: (index + 1).to_string(),
                label: Path::new(&path)
                    .file_name()
                    .map_or_else(|| path.clone(), |name| name.to_string_lossy().into_owned()),
                path,
                exists: !render_pending,
                render_pending,
                resource_kind: Some(RunProductKind::File),
            })
            .collect()
    }
}

#[derive(Deserialize)]
struct PlotmsTextExport {
    output_path: String,
}

#[derive(Deserialize)]
struct PlotmsFigure {
    output_file: Option<String>,
}

#[derive(Deserialize)]
struct SimobserveOutputWire {
    run: SimobserveRunWire,
    artifacts: Vec<ArtifactWire>,
}

#[derive(Deserialize)]
struct SimobserveRunWire {
    stem: String,
    #[serde(default)]
    warnings: Vec<String>,
}

#[derive(Deserialize)]
struct ImagerRunWire {
    #[serde(default)]
    warnings: Vec<String>,
    gridded_samples: u64,
    major_cycles: u64,
    minor_iterations: u64,
}

/// One product a managed result names.
#[derive(Deserialize)]
struct ArtifactWire {
    kind: String,
    label: String,
    path: String,
    exists: bool,
    /// A native producer prepared the figure; the calling host renders it
    /// before decoding completion. Never count it as present without the file.
    #[serde(default)]
    render_pending: bool,
    /// Its kind when it differs from the descriptor's (simobserve writes
    /// images, tables and files beside its MeasurementSets).
    #[serde(default)]
    resource_kind: Option<RunProductKind>,
}

#[cfg(test)]
mod tests {
    use std::fs;

    use casa_contracts::builtin_surface_bundle;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn imager_result_is_typed_and_missing_products_remain_references() {
        let root = tempdir().unwrap();
        let image = root.path().join("target.image");
        fs::create_dir(&image).unwrap();
        let result = serde_json::json!({
            "request": {},
            "run": {
                "warnings": ["science warning"],
                "gridded_samples": 42,
                "major_cycles": 2,
                "minor_iterations": 3
            },
            "artifacts": [
                {
                    "kind": "image",
                    "label": "Image",
                    "path": "target.image",
                    "exists": true
                },
                {
                    "kind": "model",
                    "label": "Model",
                    "path": root.path().join("missing.model"),
                    "exists": true
                }
            ]
        });
        let completion = decode_task_completion(
            &builtin_surface_bundle("tclean").unwrap(),
            &result,
            root.path(),
            &[],
        )
        .unwrap();
        assert_eq!(
            completion.summary,
            "42 gridded samples, 2 major cycles, 3 minor iterations"
        );
        assert_eq!(completion.products.len(), 2);
        assert!(completion.products[0].exists);
        assert_eq!(
            completion.products[1].path,
            root.path().join("missing.model")
        );
        assert!(!completion.products[1].exists);
        assert!(completion.products[1].diagnostic.is_some());
        assert_eq!(completion.diagnostics, ["science warning"]);
    }

    #[test]
    fn display_only_plotms_has_a_valid_empty_artifact_list() {
        let completion = decode_task_completion(
            &builtin_surface_bundle("plotms").unwrap(),
            &serde_json::json!({"plots":[{"output_file":null}]}),
            Path::new("."),
            &[],
        )
        .unwrap();
        assert_eq!(completion.summary, "plotms completed");
        assert!(completion.products.is_empty());
    }

    #[test]
    fn simobserve_products_keep_their_own_kinds() {
        let root = tempdir().unwrap();
        fs::create_dir_all(root.path().join("p/p.alma.out01.ms")).unwrap();
        fs::write(root.path().join("p/p.alma.out01.ptg.txt"), "").unwrap();
        let result = serde_json::json!({
            "request": {},
            "run": {"stem": "p.alma.out01", "elapsed_ns": 1},
            "artifacts": [
                {"kind": "ms", "label": "MeasurementSet", "path": "p/p.alma.out01.ms",
                 "exists": true, "resource_kind": "measurement_set"},
                {"kind": "ptg.txt", "label": "Pointings", "path": "p/p.alma.out01.ptg.txt",
                 "exists": true, "resource_kind": "file"}
            ]
        });
        let completion = decode_task_completion(
            &builtin_surface_bundle("simobserve").unwrap(),
            &result,
            root.path(),
            &[],
        )
        .unwrap();
        assert_eq!(completion.summary, "2 products of p.alma.out01");
        let kinds: Vec<_> = completion
            .products
            .iter()
            .map(|product| (product.resource_kind, product.exists))
            .collect();
        assert_eq!(
            kinds,
            [
                (RunProductKind::MeasurementSet, true),
                (RunProductKind::File, true)
            ]
        );
    }

    #[test]
    fn a_prepared_renderer_product_exists_only_after_the_host_writes_it() {
        let root = tempdir().unwrap();
        let result = serde_json::json!({
            "request": {}, "run": {"stem": "p", "elapsed_ns": 1},
            "artifacts": [{"kind":"skymodel.png","label":"Model","path":"p.png",
                "exists":false,"render_pending":true,"resource_kind":"file"}]
        });
        let decode = || {
            decode_task_completion(
                &builtin_surface_bundle("simobserve").unwrap(),
                &result,
                root.path(),
                &[],
            )
            .unwrap()
        };
        assert!(!decode().products[0].exists);
        fs::write(root.path().join("p.png"), b"rendered").unwrap();
        assert!(decode().products[0].exists);
        fs::remove_file(root.path().join("p.png")).unwrap();
        assert!(!decode().products[0].exists);
    }

    #[test]
    fn malformed_managed_result_is_not_silently_discarded() {
        let error = decode_task_completion(
            &builtin_surface_bundle("tclean").unwrap(),
            &serde_json::json!({"artifacts": []}),
            Path::new("."),
            &[],
        )
        .unwrap_err();
        assert!(
            matches!(error, TaskCompletionError::MalformedResult { surface, detail }
            if surface == "tclean" && detail.contains("missing field `run`"))
        );
    }

    #[test]
    fn exact_parameter_binding_replaces_arbitrary_result_key_search() {
        let root = tempdir().unwrap();
        let fits = root.path().join("target.fits");
        fs::write(&fits, b"fits").unwrap();
        let completion = decode_task_completion(
            &builtin_surface_bundle("exportfits").unwrap(),
            &serde_json::json!("arbitrary human output"),
            root.path(),
            &[
                ("fitsimage".into(), "superseded.fits".into()),
                ("fitsimage".into(), "target.fits".into()),
            ],
        )
        .unwrap();
        assert_eq!(completion.products.len(), 1);
        assert_eq!(completion.products[0].path, fits);
        assert!(completion.products[0].exists);
    }

    #[test]
    fn absent_optional_product_parameter_does_not_fabricate_a_product() {
        let completion = decode_task_completion(
            &builtin_surface_bundle("gaincal").unwrap(),
            &serde_json::json!({"kind":"solve_gain","report":{}}),
            Path::new("."),
            &[("output".into(), "none".into())],
        )
        .unwrap();

        assert!(completion.products.is_empty());
    }

    #[test]
    fn msexplore_stdout_is_left_in_the_format_the_user_chose() {
        let root = tempdir().unwrap();
        fs::write(root.path().join("preview.json"), b"{}").unwrap();
        for stdout in ["MeasurementSet Name: target.ms\n", ""] {
            let completion = decode_task_completion(
                &builtin_surface_bundle("msexplore").unwrap(),
                &serde_json::json!(stdout),
                root.path(),
                &[("flag_output".into(), "preview.json".into())],
            )
            .unwrap();

            assert_eq!(completion.summary, "msexplore completed");
            assert_eq!(completion.products.len(), 1);
            assert_eq!(completion.products[0].resource_kind, RunProductKind::File);
            assert!(completion.products[0].exists);
        }
    }

    #[test]
    fn immath_empty_outfile_resolves_default_product_path() {
        let root = tempdir().unwrap();
        let default_out = root.path().join("immath_results.im");
        fs::create_dir(&default_out).unwrap();
        let completion = decode_task_completion(
            &builtin_surface_bundle("immath").unwrap(),
            &serde_json::Value::Null,
            root.path(),
            &[("outfile".into(), String::new())],
        )
        .unwrap();

        assert_eq!(completion.products.len(), 1);
        assert_eq!(completion.products[0].path, default_out);
        assert!(completion.products[0].exists);
    }
}
