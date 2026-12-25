// SPDX-License-Identifier: LGPL-3.0-or-later
//! Product projection, plot validation and table reservations for Python tasks.

use std::path::{Path, PathBuf};

use casa_contracts::{RunProductKind, RunProductRole, builtin_surface_bundle};
use casa_tasks::{TaskOutputValue, decode_task_completion};
use pyo3::prelude::*;
use serde::Serialize;

/// One product a completed task declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ProductView {
    pub(crate) id: String,
    pub(crate) role: &'static str,
    pub(crate) resource_kind: &'static str,
    pub(crate) label: String,
    pub(crate) path: String,
    pub(crate) exists: bool,
    pub(crate) preview_path: Option<String>,
    pub(crate) preview_exists: bool,
    pub(crate) diagnostic: Option<String>,
}

/// A successful task's summary, products and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CompletionView {
    pub(crate) surface_id: String,
    pub(crate) summary: String,
    pub(crate) products: Vec<ProductView>,
    pub(crate) diagnostics: Vec<String>,
}

/// Decode one successful provider result into its contract-declared
/// products. `values` are the task's parameters as display text.
pub(crate) fn completion(
    surface_id: &str,
    stdout: &str,
    workspace: &Path,
    values: Vec<(String, String)>,
) -> Result<CompletionView, String> {
    let bundle = builtin_surface_bundle(surface_id)?;
    let values = values
        .into_iter()
        .map(|(name, value)| TaskOutputValue { name, value })
        .collect::<Vec<_>>();
    let completion = decode_task_completion(&bundle, stdout, workspace, &values)
        .map_err(|error| error.to_string())?;
    let products = completion
        .products
        .into_iter()
        .map(|product| ProductView {
            id: product.id,
            role: match product.role {
                RunProductRole::Primary => "PRIMARY",
                RunProductRole::Auxiliary => "AUXILIARY",
                RunProductRole::Preview => "PREVIEW",
            },
            resource_kind: match product.resource_kind {
                RunProductKind::MeasurementSet => "MEASUREMENT_SET",
                RunProductKind::CasaImage => "CASA_IMAGE",
                RunProductKind::CasaTable => "CASA_TABLE",
                RunProductKind::FitsImage => "FITS_IMAGE",
                RunProductKind::File => "FILE",
            },
            label: product.label,
            path: product.path.to_string_lossy().into_owned(),
            exists: product.exists,
            preview_path: product
                .preview_path
                .map(|path| path.to_string_lossy().into_owned()),
            preview_exists: product.preview_exists,
            diagnostic: product.diagnostic,
        })
        .collect();
    Ok(CompletionView {
        surface_id: completion.surface_id,
        summary: completion.summary,
        products,
        diagnostics: completion.diagnostics,
    })
}

/// Yield caller-owned automatic locks and keep local threads from taking
/// data locks until the clearcal provider returns.
#[pyfunction]
pub(crate) fn prepare_task_table_write(py: Python<'_>, path: PathBuf) -> PyResult<TaskTableWrite> {
    #[cfg(unix)]
    {
        let reservations = py.detach(|| {
            let targets = clearcal_lock_targets(&path)?;
            Ok::<_, PyErr>(crate::tools::table::prepare_provider_write(&targets)?.into())
        })?;
        Ok(TaskTableWrite {
            reservations: Some(reservations),
        })
    }
    #[cfg(not(unix))]
    {
        let _ = (py, path);
        Ok(TaskTableWrite {})
    }
}

#[pyclass]
pub(crate) struct TaskTableWrite {
    #[cfg(unix)]
    pub(crate) reservations: Option<std::sync::Arc<[casa_tables::DelegatedTableWrite]>>,
}

#[pymethods]
impl TaskTableWrite {
    fn release(&mut self, py: Python<'_>) {
        #[cfg(unix)]
        {
            let reservations = std::mem::take(&mut self.reservations);
            py.detach(|| drop(reservations));
        }
        #[cfg(not(unix))]
        let _ = py;
    }
}

#[cfg(unix)]
fn clearcal_lock_targets(path: &Path) -> PyResult<Vec<PathBuf>> {
    use casa_tables::{Table, TableInfo};
    use pyo3::exceptions::PyRuntimeError;

    let concatenated = std::fs::read_to_string(path.join("table.info"))
        .is_ok_and(|text| TableInfo::parse(&text).sub_type == "CONCATENATED");
    let partitions = if concatenated {
        Table::concatenated_source_paths(path)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?
            .unwrap_or_default()
    } else {
        vec![path.to_path_buf()]
    };
    let mut targets = std::collections::BTreeSet::new();
    for table in std::iter::once(path.to_path_buf()).chain(
        partitions
            .iter()
            .flat_map(|part| [part.clone(), part.join("HISTORY"), part.join("SOURCE")]),
    ) {
        if table.join("table.dat").is_file() {
            targets.insert(table.canonicalize().map_err(|error| {
                PyRuntimeError::new_err(format!("{}: {error}", table.display()))
            })?);
        }
    }
    Ok(targets.into_iter().collect())
}

#[cfg(test)]
pub(crate) fn decode_plot_documents(
    surface_id: &str,
    result: serde_json::Value,
    payload_bytes: u64,
) -> Result<Vec<casa_plot_data::plot_document::PlotFigure>, String> {
    decode_plot_documents_ref(surface_id, &result, payload_bytes)
}

pub(crate) fn decode_plot_documents_ref(
    surface_id: &str,
    result: &serde_json::Value,
    payload_bytes: u64,
) -> Result<Vec<casa_plot_data::plot_document::PlotFigure>, String> {
    use serde::Deserialize;

    #[derive(serde::Deserialize)]
    struct PlotReply {
        #[serde(default)]
        plots: Vec<casa_plot_data::plot_document::PlotFigure>,
        #[serde(default)]
        artifacts: Vec<casa_tasks::simulation::SimobserveArtifact>,
    }
    let reply =
        PlotReply::deserialize(result).map_err(|e| format!("{surface_id} plot reply: {e}"))?;
    for plot in &reply.plots {
        plot.document
            .validate_payload(payload_bytes)
            .map_err(|e| e.to_string())?;
        if surface_id != "plotms"
            && let Some(path) = &plot.output_file
            && reply
                .artifacts
                .iter()
                .filter(|a| {
                    a.render_pending
                        && a.resource_kind == RunProductKind::File
                        && Path::new(&a.path) == path
                })
                .count()
                != 1
        {
            return Err("a simulation figure needs one declared pending file product".into());
        }
    }
    for artifact in reply.artifacts.iter().filter(|a| a.render_pending) {
        let figures = reply
            .plots
            .iter()
            .filter(|plot| plot.output_file.as_deref() == Some(Path::new(&artifact.path)))
            .count();
        if artifact.resource_kind != RunProductKind::File || figures != 1 {
            return Err("a pending plot artifact needs exactly one matching figure".into());
        }
    }
    Ok(reply.plots)
}

#[derive(FromPyObject)]
#[pyo3(from_item_all)]
pub(crate) struct OverlaySlotInput {
    plot_index: usize,
    cell: [u32; 2],
    result: Py<crate::native_tasks::NativeTaskResult>,
    payload_path: PathBuf,
    fixed_x: Option<(f64, f64)>,
    fixed_y: Option<(f64, f64)>,
    explicit_title: bool,
    explicit_xlabel: bool,
    explicit_ylabel: bool,
}

struct PreparedOverlaySlot {
    plot_index: usize,
    cell: [u32; 2],
    document: casa_plot_data::PlotDocument,
    payload_path: PathBuf,
    fixed_range: casa_plot_data::OverlayAxisRange,
    explicit_title: bool,
    explicit_xlabel: bool,
    explicit_ylabel: bool,
}

fn overlay_py_error(error: casa_plot_data::PlotOverlayError) -> PyErr {
    use casa_plot_data::PlotOverlayError;
    use pyo3::exceptions::{PyRuntimeError, PyValueError};

    match error {
        PlotOverlayError::Payload(_) | PlotOverlayError::EmptyOverlay => {
            PyRuntimeError::new_err(error.to_string())
        }
        _ => PyValueError::new_err(error.to_string()),
    }
}

/// Merge multiple native PlotMS slot figures and binary payloads into one
/// validated overlay figure backed by `merged_payload`.
#[pyfunction]
pub(crate) fn compose_plotms_overlay<'py>(
    py: Python<'py>,
    slots: Vec<OverlaySlotInput>,
    grid: [u32; 2],
    merged_payload: PathBuf,
    output_file: Option<PathBuf>,
    show: bool,
) -> PyResult<Bound<'py, PyAny>> {
    use casa_contracts::TaskReply;
    use casa_plot_data::{
        OverlayAxisRange, OverlayDocumentSlot, PlotFigure, PlotOverlayError, append_payload_file,
        compose_overlay_document, rebase_binary_arrays,
    };
    use pyo3::exceptions::{PyRuntimeError, PyValueError};

    let mut prepared = Vec::with_capacity(slots.len());
    for slot in slots {
        let payload_bytes = std::fs::metadata(&slot.payload_path)
            .map_err(|error| PyRuntimeError::new_err(format!("stat PlotMS payload: {error}")))?
            .len();
        let borrowed = slot.result.borrow(py);
        let figures = match borrowed.reply() {
            TaskReply::Succeeded {
                surface, result, ..
            } => decode_plot_documents_ref(surface, result, payload_bytes)
                .map_err(PyRuntimeError::new_err)?,
            TaskReply::Failed { message, .. } => {
                return Err(PyRuntimeError::new_err(message.clone()));
            }
        };
        if figures.is_empty() {
            return Err(PyValueError::new_err(format!(
                "PlotMS overlay slot {} produced no figure",
                slot.plot_index
            )));
        }
        if figures.len() > 1 {
            return Err(overlay_py_error(PlotOverlayError::MultiPanelSlot {
                plot_index: slot.plot_index,
                panels: figures.len(),
            }));
        }
        let document = figures
            .into_iter()
            .next()
            .expect("checked non-empty")
            .document;
        prepared.push(PreparedOverlaySlot {
            plot_index: slot.plot_index,
            cell: slot.cell,
            document,
            payload_path: slot.payload_path,
            fixed_range: OverlayAxisRange {
                x: slot.fixed_x,
                y: slot.fixed_y,
            },
            explicit_title: slot.explicit_title,
            explicit_xlabel: slot.explicit_xlabel,
            explicit_ylabel: slot.explicit_ylabel,
        });
    }

    let figures = py.detach(move || -> PyResult<Vec<PlotFigure>> {
        prepared.sort_by_key(|slot| slot.plot_index);
        std::fs::File::create(&merged_payload).map_err(|error| {
            PyRuntimeError::new_err(format!("create merged PlotMS payload: {error}"))
        })?;
        let mut total_bytes = 0u64;
        for slot in &mut prepared {
            let (offset, bytes) = append_payload_file(&merged_payload, &slot.payload_path)
                .map_err(|error| {
                    PyRuntimeError::new_err(format!("append PlotMS payload: {error}"))
                })?;
            total_bytes = bytes;
            rebase_binary_arrays(&mut slot.document, offset).map_err(overlay_py_error)?;
            if slot.payload_path != merged_payload {
                let _ = std::fs::remove_file(&slot.payload_path);
            }
        }
        let overlay_slots: Vec<OverlayDocumentSlot<'_>> = prepared
            .iter()
            .map(|slot| OverlayDocumentSlot {
                plot_index: slot.plot_index,
                cell: slot.cell,
                document: &slot.document,
                fixed_range: slot.fixed_range,
                explicit_title: slot.explicit_title,
                explicit_xlabel: slot.explicit_xlabel,
                explicit_ylabel: slot.explicit_ylabel,
            })
            .collect();
        let composed = compose_overlay_document(&overlay_slots, grid).map_err(overlay_py_error)?;
        composed
            .validate_payload(total_bytes)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
        Ok(vec![PlotFigure {
            output_file,
            show,
            document: composed,
        }])
    })?;

    crate::parameters::to_python(py, &figures)
}

#[cfg(test)]
#[path = "tasks_tests.rs"]
mod tests;
