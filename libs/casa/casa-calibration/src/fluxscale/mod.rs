// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA `fluxscale`: reference/transfer gain ratios, calibration-row selections,
//! flux-density estimates and polynomial spectral fits. Full and incremental
//! calibration products preserve CASA/casacore interchange.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::observation_io::{FieldNamespace, ObservationError, with_field_namespace};
use casa_tables::{Table, TableError, TableOptions};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::constants::COL_CPARAM;
use crate::summary::CalibrationTableError;

mod cell;
use cell::GainCell;
mod fit;
mod full_output;
pub mod history;
mod incremental;
mod input;
mod listing;
mod selection;
mod stats;

/// Request for a CASA flux-scale transfer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FluxScaleRequest {
    /// Selection and MeasurementSet metadata used by the CASA task surface.
    #[serde(flatten)]
    pub options: FluxScaleOptions,
    /// Input gain table produced by `gaincal`.
    pub input_table: PathBuf,
    /// Output flux-scaled gain table.
    pub output_table: PathBuf,
    /// Reference fields in CASA FIELD selection grammar.
    pub reference_fields: Vec<String>,
    /// Transfer field selectors. Empty means all solved non-reference fields.
    pub transfer_fields: Vec<String>,
    /// Optional spectral-window remapping from transfer SPW id to reference SPW id.
    pub refspwmap: Vec<i32>,
    /// Optional fractional threshold around the median gain amplitude.
    pub gainthreshold: Option<f64>,
    /// Emit only multiplicative correction factors instead of a fully scaled table.
    pub incremental: bool,
    /// Append compatible solutions to an existing flux table.
    #[serde(default)]
    pub append: bool,
}

/// Optional metadata and solution selections for flux-scale estimation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct FluxScaleOptions {
    /// CASA resolves reference/transfer field names against this MeasurementSet.
    /// Native table-only callers may use the gain table's FIELD metadata.
    pub measurement_set: Option<PathBuf>,
    /// CASA antenna/baseline expression on the calibration table.
    pub antenna: String,
    /// CASA time expression on calibration solution times.
    pub timerange: String,
    /// CASA scan expression on calibration solution scan numbers.
    pub scan: String,
    /// Polynomial degree in log-frequency/log-flux space (CASA default 1).
    pub fitorder: i32,
    /// Optional text report, overwritten for each successful invocation.
    pub listfile: Option<PathBuf>,
    /// CASA 6.7.6's display hooks are empty; this requests the same no-plot behavior.
    pub display: bool,
}

impl Default for FluxScaleOptions {
    fn default() -> Self {
        Self {
            measurement_set: None,
            antenna: String::new(),
            timerange: String::new(),
            scan: String::new(),
            fitorder: 1,
            listfile: None,
            display: false,
        }
    }
}

/// Per-SPW flux result for one transfer field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FluxScaleSpwResult {
    /// Flux density vector in CASA-style Stokes order.
    pub fluxd: [f64; 4],
    /// Flux-density errors in CASA-style Stokes order.
    pub fluxd_err: [f64; 4],
    /// Number of matched antenna/polarization mean gain ratios.
    pub num_sol: [f64; 4],
}

/// Per-field `fluxscale` result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FluxScaleFieldResult {
    /// Transfer-field name from the FIELD subtable.
    pub field_name: String,
    /// Per-SPW transfer flux results keyed by SPW id.
    pub spw_results: BTreeMap<i32, FluxScaleSpwResult>,
    /// The fit's reference frequency in Hz, the windows' geometric mean
    /// frequency, or the one window's frequency.
    pub fit_ref_frequency_hz: f64,
    /// Fitted Stokes-I flux density at the reference frequency, or the one
    /// window's flux density.
    pub fit_fluxd: f64,
    /// Fitted Stokes-I flux-density uncertainty.
    pub fit_fluxd_err: f64,
    /// The fit's coefficients, `log10 S = spidx[0] + spidx[1] log10(f / f0)`,
    /// as CASA's `fitorder=1` fits them; zero for one window.
    pub spidx: Vec<f64>,
    /// The coefficients' uncertainties.
    pub spidx_err: Vec<f64>,
    /// The fit's covariance matrix, empty for one window.
    pub covar_mat: Vec<Vec<f64>>,
}

/// Machine-readable `fluxscale` report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FluxScaleReport {
    /// Output table path.
    pub output_table: PathBuf,
    /// Sorted transfer SPW ids represented in the report.
    pub spw_ids: Vec<i32>,
    /// SPW names aligned with [`Self::spw_ids`].
    pub spw_names: Vec<String>,
    /// Reference frequencies aligned with [`Self::spw_ids`].
    pub frequencies_hz: Vec<f64>,
    /// Transfer-field results keyed by FIELD_ID.
    pub fields: BTreeMap<i32, FluxScaleFieldResult>,
}

/// Errors returned by flux-scale estimation and persistence.
#[derive(Debug, Error)]
pub enum FluxScaleError {
    /// Staging or publishing the complete scientific product failed.
    #[error(transparent)]
    CalibrationTable(#[from] crate::table::CalibrationTableWriteError),
    /// Opening or resolving the observation field namespace failed.
    #[error(transparent)]
    Observation(#[from] Box<ObservationError>),
    /// Opening or validating the input caltable failed.
    #[error("failed to summarize input calibration table: {source}")]
    SummarizeInput {
        /// Underlying summary error.
        #[source]
        source: CalibrationTableError,
    },

    /// The input table is outside the first supported `fluxscale` surface.
    #[error("unsupported input calibration table {path}: {reason}")]
    UnsupportedInput {
        /// Input path.
        path: String,
        /// Error context.
        reason: String,
    },

    /// The request did not specify any reference fields.
    #[error("fluxscale requires at least one reference field selector")]
    MissingReferenceFields,

    /// A field selector did not match any field rows.
    #[error("field selector {selector:?} did not match any FIELD rows")]
    UnresolvedFieldSelector {
        /// Original selector.
        selector: String,
    },

    /// The transfer field selection produced no solved non-reference fields.
    #[error("fluxscale transfer field selection produced no solved non-reference fields")]
    EmptyTransferSelection,

    /// No usable gain samples were found for a required `(field, spw)` pair.
    #[error("no usable gain samples for field={field_id} spw={spw_id}")]
    MissingGainSamples {
        /// Field id.
        field_id: i32,
        /// SPW id.
        spw_id: i32,
    },

    /// The input gain amplitudes did not permit a stable scale factor.
    #[error("unstable fluxscale factor for field={field_id} spw={spw_id}")]
    UnstableScaleFactor {
        /// Field id.
        field_id: i32,
        /// SPW id.
        spw_id: i32,
    },

    /// An output path operation failed.
    #[error("failed to prepare output path {path}: {reason}")]
    PrepareOutput {
        /// Output path.
        path: String,
        /// Error context.
        reason: String,
    },

    /// Writing direct calibrater provenance to the attached MS failed.
    #[error("failed to update fluxscale HISTORY: {0}")]
    History(String),

    /// Copying the caltable tree failed.
    #[error("failed to copy calibration table {source_path} -> {destination_path}: {reason}")]
    CopyTableTree {
        /// Source path.
        source_path: String,
        /// Destination path.
        destination_path: String,
        /// Error context.
        reason: String,
    },

    /// Opening or mutating the copied output table failed.
    #[error("failed to mutate output calibration table {path}: {source}")]
    MutateOutput {
        /// Output path.
        path: String,
        /// Underlying table error.
        #[source]
        source: Box<TableError>,
    },
}

#[derive(Debug, Clone)]
struct GainSampleRow {
    row_index: usize,
    field_id: i32,
    spw_id: i32,
    antenna_id: i32,
    antenna2_id: i32,
    time_seconds: f64,
    interval_seconds: f64,
    scan_number: i32,
    gains: GainCell<Complex32>,
    flags: GainCell<bool>,
}

#[derive(Debug, Clone)]
struct FieldInfo {
    name: String,
    code: Option<String>,
    flagged: bool,
}

#[derive(Debug, Clone)]
struct SpwInfo {
    name: String,
    ref_frequency_hz: f64,
}

#[derive(Debug, Clone, Copy)]
struct FluxScaleEstimate {
    flux_density_jy: f64,
    flux_density_error_jy: f64,
    correction_factor: f32,
    num_sol: usize,
}

/// Estimate transfer flux densities and write the corresponding gain corrections.
pub fn fluxscale(request: &FluxScaleRequest) -> Result<FluxScaleReport, FluxScaleError> {
    fluxscale_with_output_mode(
        request,
        if request.append {
            crate::output::CalibrationOutputMode::Append
        } else {
            crate::output::CalibrationOutputMode::Create
        },
    )
}

pub(crate) fn fluxscale_tool(
    request: &FluxScaleRequest,
    dataset: &Path,
) -> Result<FluxScaleReport, String> {
    if request.output_table.as_os_str().is_empty() {
        return Err("output fluxscaled caltable name must be specified!".into());
    }
    if request.output_table.exists() && !request.append {
        return Err(format!(
            "output caltable name, {} exists. Please specify a different caltable name",
            request.output_table.display()
        ));
    }
    if request.reference_fields.is_empty() {
        return Err("A reference field must be specified!".into());
    }
    let failure = |error: FluxScaleError| {
        tracing::error!(%error, "Direct fluxscale failed");
        "Error in Calibrater::fluxscale.".to_owned()
    };
    let ms = casa_ms::MeasurementSet::open(dataset).map_err(|error| {
        failure(FluxScaleError::UnsupportedInput {
            path: dataset.display().to_string(),
            reason: error.to_string(),
        })
    })?;
    let subtable = |id| {
        ms.subtable(id).ok_or_else(|| {
            failure(FluxScaleError::UnsupportedInput {
                path: dataset.display().to_string(),
                reason: format!("MeasurementSet has no {id:?} table"),
            })
        })
    };
    if let Some(path) = &request.options.listfile {
        let linked = ms
            .subtable_ids()
            .into_iter()
            .filter_map(|id| ms.subtable(id).and_then(Table::path));
        listing::validate_products(path, linked).map_err(failure)?;
    }
    let info = read_field_info(subtable(casa_ms::SubtableId::Field)?).map_err(failure)?;
    let reference = resolve_field_selectors(&request.reference_fields, &info)
        .map_err(|error| tool_field_error(error, &request.reference_fields))?;
    let transfer = (!request.transfer_fields.is_empty())
        .then(|| resolve_field_selectors(&request.transfer_fields, &info))
        .transpose()
        .map_err(|error| tool_field_error(error, &request.transfer_fields))?;
    let history = subtable(casa_ms::SubtableId::History)?
        .path()
        .ok_or_else(|| failure(FluxScaleError::History("no on-disk HISTORY table".into())))?;
    let windows = subtable(casa_ms::SubtableId::SpectralWindow)?;
    let spw_names = (0..windows.row_count())
        .map(|row| get_string(windows, row, "NAME"))
        .collect::<Result<Vec<_>, _>>()
        .map_err(failure)?;
    let mode = if request.append {
        crate::output::CalibrationOutputMode::Append
    } else {
        crate::output::CalibrationOutputMode::Create
    };
    let fields = FluxScaleFields {
        info,
        reference,
        transfer,
    };
    let mut report =
        fluxscale_with_fields(request, mode, Some((fields, history))).map_err(failure)?;
    report.spw_names = report
        .spw_ids
        .iter()
        .enumerate()
        .map(|(index, &spw_id)| {
            usize::try_from(spw_id)
                .ok()
                .and_then(|row| spw_names.get(row).cloned())
                .or_else(|| report.spw_names.get(index).cloned())
                .unwrap_or_default()
        })
        .collect();
    Ok(report)
}

fn tool_field_error(error: FluxScaleError, selectors: &[String]) -> String {
    let FluxScaleError::UnsupportedInput { reason, .. } = &error else {
        return error.to_string();
    };
    let selector = selectors.join(",");
    if let Some((_, text)) = reason.split_once("field selector name ")
        && let Some(quoted) = text.strip_suffix(" did not match any FIELD rows")
    {
        let name = quoted.trim_matches('"');
        let position = selector
            .find(name)
            .map_or(selector.len(), |start| start + name.len());
        return format!(
            "Field Expression: No match found for name {quoted}\n(near char. {position} in string {selector:?})"
        );
    }
    format!("Field Expression: {reason}")
}

/// Transfers the flux scale from reference fields to transfer fields and writes solutions using the
/// specified publication policy.
pub fn fluxscale_with_output_mode(
    request: &FluxScaleRequest,
    mode: crate::output::CalibrationOutputMode,
) -> Result<FluxScaleReport, FluxScaleError> {
    fluxscale_with_fields(request, mode, None)
}

struct FluxScaleFields {
    info: Vec<FieldInfo>,
    reference: BTreeSet<i32>,
    transfer: Option<BTreeSet<i32>>,
}

struct ResolvedNamespace {
    fields: FluxScaleFields,
    rows: Option<Vec<GainSampleRow>>,
    incremental_ms: Option<casa_ms::MeasurementSet>,
}

fn fluxscale_with_fields(
    request: &FluxScaleRequest,
    mode: crate::output::CalibrationOutputMode,
    tool: Option<(FluxScaleFields, &Path)>,
) -> Result<FluxScaleReport, FluxScaleError> {
    let input_phase = crate::timing::Phase::start("fluxscale_read");
    validate_request(request)?;
    let input = Table::open(TableOptions::new(&request.input_table)).map_err(|error| {
        FluxScaleError::UnsupportedInput {
            path: request.input_table.display().to_string(),
            reason: error.to_string(),
        }
    })?;
    let history_path = tool.as_ref().map(|(_, history)| *history);
    let ResolvedNamespace {
        fields:
            FluxScaleFields {
                info: field_info,
                reference: reference_field_ids,
                transfer: transfer_selection,
            },
        rows: preloaded_rows,
        incremental_ms,
    } = if let Some((fields, _)) = tool {
        ResolvedNamespace {
            fields,
            rows: None,
            incremental_ms: None,
        }
    } else if let Some(vis) = &request.options.measurement_set {
        with_field_namespace(vis, |namespace| {
            resolve_namespace_fields(namespace, vis, &input, request)
        })
        .map_err(|error| FluxScaleError::Observation(Box::new(error)))??
    } else {
        let info = load_field_info(&input, &request.input_table)?;
        let reference = resolve_field_selectors(&request.reference_fields, &info)?;
        let transfer = (!request.transfer_fields.is_empty())
            .then(|| resolve_field_selectors(&request.transfer_fields, &info))
            .transpose()?;
        ResolvedNamespace {
            fields: FluxScaleFields {
                info,
                reference,
                transfer,
            },
            rows: None,
            incremental_ms: None,
        }
    };
    let info = input.info();
    let calibration_table = info.table_type == crate::constants::TABLE_INFO_TYPE;
    if let Some(path) = history_path
        && calibration_table
    {
        history::record_tool_type(path, request, &info.sub_type)?;
        if !matches!(info.sub_type.as_str(), "G Jones" | "T Jones") {
            return Err(FluxScaleError::UnsupportedInput {
                path: request.input_table.display().to_string(),
                reason: format!("Type {} not supported in fluxscale", info.sub_type),
            });
        }
    }
    // The CLI batches successful task HISTORY. Preserve its initial entry on
    // error as well. The direct tool writes each entry at its CASA phase.
    let result = (|| {
        if preloaded_rows.is_none() {
            validate_input_table(&input, &request.input_table)?;
        }
        let spw_info = load_spw_info(&input, &request.input_table)?;
        let rows = match preloaded_rows {
            Some(rows) => rows,
            None => input::read(&input, &request.input_table)?,
        };
        let transfer_field_ids =
            resolve_transfer_fields(transfer_selection.as_ref(), &reference_field_ids, &rows)?;
        let selected_fields = reference_field_ids
            .union(&transfer_field_ids)
            .copied()
            .collect();
        let masks = selection::sample_masks(
            &input,
            &request.input_table,
            &rows,
            &request.options,
            &selected_fields,
        )?;

        drop(input_phase);
        let compute_phase = crate::timing::Phase::start("fluxscale_estimate");
        let estimates = stats::derive_selected_estimates(
            &rows,
            &reference_field_ids,
            &transfer_field_ids,
            request.gainthreshold,
            &request.refspwmap,
            &masks,
        )?;

        drop(compute_phase);
        let stage = || {
            let _phase = crate::timing::Phase::start("fluxscale_write");
            stage_scaled_output(
                request,
                &input,
                &rows,
                &estimates,
                mode,
                &masks,
                incremental_ms.as_ref(),
            )
        };
        let staged = if history_path.is_none() {
            Some(stage()?)
        } else {
            None
        };
        let report = build_report(
            request,
            &transfer_field_ids,
            &field_info,
            &spw_info,
            &estimates,
            &rows,
            &masks,
        );
        if let Some(path) = &request.options.listfile {
            listing::write(path, request, &report)?;
        }
        if request.options.display {
            tracing::debug!("CASA fluxscale display hooks do not produce a plot");
        }
        if let Some(staged) = staged {
            staged.commit()?;
        } else if let Some(path) = history_path {
            history::record_tool_output(path, request)?;
            if let Some(parent) = request.output_table.parent()
                && !parent.as_os_str().is_empty()
                && !parent.is_dir()
            {
                return Err(FluxScaleError::PrepareOutput {
                    path: request.output_table.display().to_string(),
                    reason: "output directory does not exist".into(),
                });
            }
            stage()?.commit()?;
        }
        Ok(report)
    })();
    if history_path.is_none() && result.is_err() && calibration_table {
        history::record_failure(request, &info.sub_type);
    }
    result
}

fn resolve_namespace_fields(
    namespace: FieldNamespace<'_>,
    vis: &Path,
    input: &Table,
    request: &FluxScaleRequest,
) -> Result<ResolvedNamespace, FluxScaleError> {
    match namespace {
        FieldNamespace::Msv2(selection) => {
            let field_table =
                selection
                    .field_subtable()
                    .ok_or_else(|| FluxScaleError::UnsupportedInput {
                        path: vis.display().to_string(),
                        reason: "MeasurementSet has no Field table".to_owned(),
                    })?;
            let info = read_field_info(field_table)?;
            let reference = resolve_field_selectors(&request.reference_fields, &info)?;
            let transfer = (!request.transfer_fields.is_empty())
                .then(|| resolve_field_selectors(&request.transfer_fields, &info))
                .transpose()?;
            Ok(ResolvedNamespace {
                fields: FluxScaleFields {
                    info,
                    reference,
                    transfer,
                },
                rows: None,
                incremental_ms: None,
            })
        }
        FieldNamespace::Msv4(selection) => {
            let wrap = |error| FluxScaleError::Observation(Box::new(error));
            let reference_selector = request.reference_fields.join(",");
            if reference_selector.trim().is_empty() {
                return Err(FluxScaleError::UnresolvedFieldSelector {
                    selector: reference_selector,
                });
            }
            let reference = selection
                .select(&request.input_table, &reference_selector)
                .map_err(wrap)?
                .into_iter()
                .collect::<BTreeSet<_>>();
            let transfer_selector = request.transfer_fields.join(",");
            let transfer = (!transfer_selector.trim().is_empty())
                .then(|| {
                    selection
                        .select(&request.input_table, &transfer_selector)
                        .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
                })
                .transpose()
                .map_err(wrap)?;
            let info = load_field_info(input, &request.input_table)?;
            validate_input_table(input, &request.input_table)?;
            let rows = input::read(input, &request.input_table)?;
            if transfer.is_none() {
                let transfer_ids = resolve_transfer_fields(None, &reference, &rows)?;
                let ids: Vec<_> = transfer_ids.iter().copied().collect();
                selection
                    .bind_ids(&request.input_table, &ids)
                    .map_err(wrap)?;
            }
            let incremental_ms = if request.incremental {
                let ms = casa_ms::observation_io::calibration_subtables(vis).map_err(wrap)?;
                incremental::validate_msv4_identities(&ms, input, &request.input_table, &rows)?;
                Some(ms)
            } else {
                None
            };
            Ok(ResolvedNamespace {
                fields: FluxScaleFields {
                    info,
                    reference,
                    transfer,
                },
                rows: Some(rows),
                incremental_ms,
            })
        }
    }
}

fn validate_request(request: &FluxScaleRequest) -> Result<(), FluxScaleError> {
    if request.output_table.as_os_str().is_empty() {
        return Err(FluxScaleError::PrepareOutput {
            path: String::new(),
            reason: "output_table must not be empty".to_string(),
        });
    }
    if request.reference_fields.is_empty() {
        return Err(FluxScaleError::MissingReferenceFields);
    }
    if let Some(threshold) = request.gainthreshold
        && !threshold.is_finite()
    {
        return Err(FluxScaleError::UnsupportedInput {
            path: request.input_table.display().to_string(),
            reason: format!("gainthreshold must be finite, got {threshold}"),
        });
    }
    if request.options.fitorder > fit::MAX_FITORDER {
        return Err(FluxScaleError::UnsupportedInput {
            path: request.input_table.display().to_string(),
            reason: format!(
                "fitorder {} exceeds maximum supported polynomial degree {}",
                request.options.fitorder,
                fit::MAX_FITORDER
            ),
        });
    }
    listing::validate(request)?;
    Ok(())
}

pub(super) fn resolve_subtable_path(table: &Table, root: &Path, name: &str) -> PathBuf {
    let owner = crate::paths::subtable_owner(table, root).unwrap_or_else(|_| root.to_path_buf());
    let reference = match table.keywords().get(name) {
        Some(Value::TableRef(value) | Value::Scalar(ScalarValue::String(value))) => Some(value),
        _ => None,
    };
    reference
        .map(|value| casa_tables::add_directory(value, &owner))
        .filter(|path| path.exists())
        .unwrap_or_else(|| root.join(name))
}

pub(super) fn linked_subtable_paths(root: &Path) -> Vec<PathBuf> {
    let Ok(table) = Table::open_metadata_only(TableOptions::new(root)) else {
        return Vec::new();
    };
    let owner = crate::paths::subtable_owner(&table, root).unwrap_or_else(|_| root.to_path_buf());
    table
        .keywords()
        .fields()
        .iter()
        .filter_map(|field| match &field.value {
            Value::TableRef(link) => Some(casa_tables::add_directory(link, &owner)),
            _ => None,
        })
        .filter(|path| path.exists())
        .collect()
}

pub(super) fn set_subtable_keywords(table: &mut Table, stage: &Path) {
    for name in crate::constants::STANDARD_SUBTABLE_KEYWORDS {
        table.keywords_mut().upsert(
            *name,
            Value::table_ref(casa_tables::strip_directory(&stage.join(name), stage)),
        );
    }
}

pub(super) fn save_clean_subtable(table: &Table, path: &Path) -> Result<(), FluxScaleError> {
    if path.exists() {
        std::fs::remove_dir_all(path)
            .map_err(|e| crate::output_merge::invalid(path, e.to_string()))?;
    }
    table
        .save(TableOptions::new(path))
        .map_err(|e| crate::output_merge::invalid(path, e.to_string()))?;
    Ok(())
}

fn validate_input_table(table: &Table, path: &Path) -> Result<(), FluxScaleError> {
    let keyword = |name| match table.keywords().get(name) {
        Some(Value::Scalar(ScalarValue::String(value))) => Some(value.as_str()),
        _ => None,
    };
    if table.info().table_type != crate::constants::TABLE_INFO_TYPE {
        return Err(FluxScaleError::UnsupportedInput {
            path: path.display().to_string(),
            reason: format!("table.info type is {:?}", table.info().table_type),
        });
    }
    if keyword("ParType") == Some("Float")
        || !table
            .schema()
            .is_some_and(|schema| schema.contains_column(COL_CPARAM))
    {
        return Err(FluxScaleError::UnsupportedInput {
            path: path.display().to_string(),
            reason: "fluxscale currently supports only complex CPARAM tables".to_string(),
        });
    }
    match keyword("VisCal") {
        Some("G Jones") | Some("T Jones") => Ok(()),
        other => Err(FluxScaleError::UnsupportedInput {
            path: path.display().to_string(),
            reason: format!("expected VisCal to be G Jones or T Jones, found {other:?}"),
        }),
    }
}

fn load_field_info(input: &Table, root: &Path) -> Result<Vec<FieldInfo>, FluxScaleError> {
    let path = resolve_subtable_path(input, root, "FIELD");
    let table =
        Table::open(TableOptions::new(&path)).map_err(|source| FluxScaleError::MutateOutput {
            path: path.display().to_string(),
            source: Box::new(source),
        })?;
    read_field_info(&table)
}

fn read_field_info(table: &Table) -> Result<Vec<FieldInfo>, FluxScaleError> {
    let mut out = Vec::with_capacity(table.row_count());
    for row in 0..table.row_count() {
        let name = get_string(table, row, "NAME")?;
        let code = get_string(table, row, "CODE").ok();
        let flagged = matches!(
            table
                .cell_accessor(row, "FLAG_ROW")
                .and_then(|cell| cell.value()),
            Ok(Some(Value::Scalar(ScalarValue::Bool(true))))
        );
        out.push(FieldInfo {
            name,
            code,
            flagged,
        });
    }
    Ok(out)
}

fn load_spw_info(input: &Table, root: &Path) -> Result<HashMap<i32, SpwInfo>, FluxScaleError> {
    let path = resolve_subtable_path(input, root, "SPECTRAL_WINDOW");
    let table =
        Table::open(TableOptions::new(&path)).map_err(|source| FluxScaleError::MutateOutput {
            path: path.display().to_string(),
            source: Box::new(source),
        })?;
    let mut out = HashMap::new();
    for row in 0..table.row_count() {
        let ref_frequency_hz = get_ref_frequency(&table, row)?;
        let name = get_string(&table, row, "NAME").unwrap_or_default();
        out.insert(
            row as i32,
            SpwInfo {
                name,
                ref_frequency_hz,
            },
        );
    }
    Ok(out)
}

fn resolve_field_selectors(
    selectors: &[String],
    field_info: &[FieldInfo],
) -> Result<BTreeSet<i32>, FluxScaleError> {
    let fields = field_info
        .iter()
        .map(|info| casa_ms::selection::FieldSelectorRow {
            name: &info.name,
            code: info.code.as_deref(),
            flagged: info.flagged,
        })
        .collect::<Vec<_>>();
    casa_ms::selection::resolve_field_selector_rows(&fields, &selectors.join(","))
        .map(|ids| ids.into_iter().collect())
        .map_err(|error| FluxScaleError::UnsupportedInput {
            path: "reference/transfer".into(),
            reason: error.to_string(),
        })
}

fn resolve_transfer_fields(
    selection: Option<&BTreeSet<i32>>,
    reference_field_ids: &BTreeSet<i32>,
    rows: &[GainSampleRow],
) -> Result<BTreeSet<i32>, FluxScaleError> {
    let solved_fields = rows.iter().map(|row| row.field_id).collect::<BTreeSet<_>>();
    let mut transfer = if let Some(selection) = selection {
        selection.clone()
    } else {
        solved_fields
            .difference(reference_field_ids)
            .copied()
            .collect::<BTreeSet<_>>()
    };
    transfer.retain(|field_id| {
        !reference_field_ids.contains(field_id) && solved_fields.contains(field_id)
    });
    if transfer.is_empty() {
        return Err(FluxScaleError::EmptyTransferSelection);
    }
    Ok(transfer)
}

fn stage_scaled_output(
    request: &FluxScaleRequest,
    input: &Table,
    rows: &[GainSampleRow],
    estimates: &HashMap<(i32, i32), FluxScaleEstimate>,
    mode: crate::output::CalibrationOutputMode,
    masks: &selection::SampleMasks,
    incremental_ms: Option<&casa_ms::MeasurementSet>,
) -> Result<crate::output::CalibrationOutput, FluxScaleError> {
    let input_root = &request.input_table;
    let output_root = &request.output_table;
    let incremental = request.incremental;
    if crate::paths::overlap(input_root, output_root).map_err(|e| {
        FluxScaleError::PrepareOutput {
            path: output_root.display().to_string(),
            reason: e.to_string(),
        }
    })? {
        return Err(FluxScaleError::PrepareOutput {
            path: output_root.display().to_string(),
            reason: "input_table and output_table must differ".to_string(),
        });
    }
    if let Some(vis) = &request.options.measurement_set
        && crate::paths::overlap(vis, output_root).map_err(|e| FluxScaleError::PrepareOutput {
            path: output_root.display().to_string(),
            reason: e.to_string(),
        })?
    {
        return Err(FluxScaleError::PrepareOutput {
            path: output_root.display().to_string(),
            reason: "measurement_set and output_table must differ".to_string(),
        });
    }
    if mode == crate::output::CalibrationOutputMode::Create && output_root.exists() {
        return Err(FluxScaleError::PrepareOutput {
            path: output_root.display().to_string(),
            reason: "fluxtable exists; please specify a different name or append=True".to_string(),
        });
    }
    let target = crate::output::CalibrationOutput::prepare(output_root, mode)?;
    crate::output_merge::preserve_subtables(input_root, &target.staging)?;
    let sorted = !incremental
        && mode != crate::output::CalibrationOutputMode::Append
        && full_output::ordered(rows);
    if sorted && full_output::save(input, input_root, &target.staging, rows, estimates)? {
        mark_output_windows(&target.staging, rows, false)?;
        return Ok(target);
    }
    let mut table = if incremental {
        empty_output(input)
    } else {
        input
            .to_memory()
            .map_err(|source| FluxScaleError::MutateOutput {
                path: output_root.display().to_string(),
                source: Box::new(source),
            })?
    };
    set_subtable_keywords(&mut table, &target.staging);
    if incremental {
        let metadata = request
            .options
            .measurement_set
            .as_deref()
            .unwrap_or(input_root);
        if let Some(vis) = &request.options.measurement_set {
            table.keywords_mut().upsert(
                "MSName",
                Value::Scalar(ScalarValue::String(
                    vis.file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned(),
                )),
            );
        }
        if let Some(ms) = incremental_ms {
            incremental::copy_metadata_from_ms(ms, &target.staging)?;
        } else {
            incremental::copy_metadata(metadata, &target.staging)?;
        }
        incremental::populate(&mut table, &target.staging, rows, estimates, masks)?;
    } else {
        for row in rows {
            let Some(estimate) = estimates.get(&(row.field_id, row.spw_id)) else {
                continue;
            };
            let scaled = row.gains.mapv(|value| value * estimate.correction_factor);
            table
                .cell_accessor_mut(row.row_index, COL_CPARAM)
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Complex32(scaled))))
                .map_err(|source| FluxScaleError::MutateOutput {
                    path: output_root.display().to_string(),
                    source: Box::new(source),
                })?;
        }
    }
    mark_output_windows(&target.staging, rows, incremental)?;
    if mode == crate::output::CalibrationOutputMode::Append && output_root.exists() {
        let spw = crate::output_merge::merge_spw(output_root, &target.staging)?;
        let mut old = crate::output_merge::open(output_root)?;
        crate::output_merge::append(&mut old, &table, output_root)?;
        crate::output_merge::preserve_subtables(output_root, &target.staging)?;
        save_clean_subtable(&spw, &target.staging.join("SPECTRAL_WINDOW"))?;
        set_subtable_keywords(&mut old, &target.staging);
        table = old;
    }
    if sorted {
        table
            .save(
                TableOptions::new(&target.staging)
                    .with_data_manager(casa_tables::DataManagerKind::StandardStMan),
            )
            .map_err(|error| crate::output_merge::invalid(output_root, error.to_string()))?;
    } else {
        crate::output_merge::save_sorted(&mut table, &target.staging)?;
    }
    Ok(target)
}

fn empty_output(input: &Table) -> Table {
    let mut table =
        Table::with_schema_memory(input.schema().expect("validated gain schema").clone());
    table.set_info(input.info().clone());
    *table.keywords_mut() = input.keywords().clone();
    for column in input.schema().expect("validated gain schema").columns() {
        if let Some(keywords) = input.column_keywords(column.name()) {
            table.set_column_keywords(column.name(), keywords.clone());
        }
    }
    table
}

fn mark_output_windows(
    stage: &Path,
    rows: &[GainSampleRow],
    incremental: bool,
) -> Result<(), FluxScaleError> {
    let path = stage.join("SPECTRAL_WINDOW");
    let failed = |error: TableError| crate::output_merge::invalid(&path, error.to_string());
    let mut table = Table::open(TableOptions::new(&path)).map_err(failed)?;
    let used = rows.iter().map(|row| row.spw_id).collect::<BTreeSet<_>>();
    for index in 0..table.row_count() {
        let spw_id = i32::try_from(index)
            .map_err(|_| crate::output_merge::invalid(&path, "SPW index exceeds i32::MAX"))?;
        table
            .cell_accessor_mut(index, "FLAG_ROW")
            .and_then(|mut cell| {
                cell.set(Value::Scalar(ScalarValue::Bool(
                    !incremental && !used.contains(&spw_id),
                )))
            })
            .map_err(failed)?;
    }
    table.save(TableOptions::new(&path)).map_err(failed)?;
    Ok(())
}

fn build_report(
    request: &FluxScaleRequest,
    transfer_field_ids: &BTreeSet<i32>,
    field_info: &[FieldInfo],
    spw_info: &HashMap<i32, SpwInfo>,
    estimates: &HashMap<(i32, i32), FluxScaleEstimate>,
    rows: &[GainSampleRow],
    masks: &selection::SampleMasks,
) -> FluxScaleReport {
    let mut fields = BTreeMap::new();
    let mut spw_ids = BTreeSet::new();

    for field_id in transfer_field_ids {
        // The public CASA result omits a transfer field with no successful
        // window, while retaining its unscaled rows in the output product.
        if !estimates.keys().any(|(field, _)| field == field_id) {
            continue;
        }
        let mut spw_results = BTreeMap::new();
        let mut windows = Vec::new();
        for &spw_id in spw_info.keys() {
            spw_ids.insert(spw_id);
            let Some(estimate) = estimates.get(&(*field_id, spw_id)) else {
                spw_results.insert(
                    spw_id,
                    FluxScaleSpwResult {
                        fluxd: [-1.; 4],
                        fluxd_err: [-1.; 4],
                        num_sol: [-1.; 4],
                    },
                );
                continue;
            };
            spw_results.insert(
                spw_id,
                FluxScaleSpwResult {
                    fluxd: [estimate.flux_density_jy, 0.0, 0.0, 0.0],
                    fluxd_err: [estimate.flux_density_error_jy, 0.0, 0.0, 0.0],
                    num_sol: [estimate.num_sol as f64, 0.0, 0.0, 0.0],
                },
            );
            windows.push(fit::WindowFlux {
                frequency_hz: spw_info
                    .get(&spw_id)
                    .map(|info| info.ref_frequency_hz)
                    .unwrap_or(0.0),
                flux_density_jy: estimate.flux_density_jy,
                flux_density_error_jy: estimate.flux_density_error_jy,
            });
        }
        windows.sort_by(|a, b| a.frequency_hz.total_cmp(&b.frequency_hz));
        let fit = fit::spectral_fit_order(&windows, request.options.fitorder);

        fields.insert(
            *field_id,
            FluxScaleFieldResult {
                field_name: usize::try_from(*field_id)
                    .ok()
                    .and_then(|id| field_info.get(id))
                    .map(|info| info.name.clone())
                    .unwrap_or_default(),
                spw_results,
                fit_ref_frequency_hz: fit.ref_frequency_hz,
                fit_fluxd: fit.fluxd,
                fit_fluxd_err: fit.fluxd_err,
                spidx: fit.spidx,
                spidx_err: fit.spidx_err,
                covar_mat: fit.covariance,
            },
        );
    }

    let sorted_spw_ids = spw_ids.into_iter().collect::<Vec<_>>();
    let spw_names = sorted_spw_ids
        .iter()
        .map(|spw_id| {
            spw_info
                .get(spw_id)
                .map(|info| info.name.clone())
                .unwrap_or_default()
        })
        .collect();
    let frequencies_hz = sorted_spw_ids
        .iter()
        .map(|spw_id| {
            if !rows
                .iter()
                .zip(&masks.logical)
                .any(|(row, selected)| *selected && row.spw_id == *spw_id)
            {
                return -1.;
            }
            spw_info
                .get(spw_id)
                .map(|info| info.ref_frequency_hz)
                .unwrap_or(0.0)
        })
        .collect();

    FluxScaleReport {
        output_table: request.output_table.clone(),
        spw_ids: sorted_spw_ids,
        spw_names,
        frequencies_hz,
        fields,
    }
}

fn get_string(table: &Table, row: usize, column: &str) -> Result<String, FluxScaleError> {
    match table
        .cell_accessor(row, column)
        .and_then(|cell| cell.value())
        .map_err(|source| FluxScaleError::MutateOutput {
            path: column.to_string(),
            source: Box::new(source),
        })? {
        Some(Value::Scalar(ScalarValue::String(value))) => Ok(value.clone()),
        Some(other) => Err(FluxScaleError::UnsupportedInput {
            path: column.to_string(),
            reason: format!("expected String in {column}, found {:?}", other.kind()),
        }),
        None => Err(FluxScaleError::UnsupportedInput {
            path: column.to_string(),
            reason: format!("missing required column {column}"),
        }),
    }
}

fn get_ref_frequency(table: &Table, row: usize) -> Result<f64, FluxScaleError> {
    // CASA's solution frequency, `solFreq`, is the window's middle channel.
    if let Ok(ArrayValue::Float64(values)) = table
        .cell_accessor(row, "CHAN_FREQ")
        .and_then(|cell| cell.array())
        && !values.is_empty()
    {
        return Ok(values.iter().copied().nth(values.len() / 2).unwrap_or(0.0));
    }
    match table
        .cell_accessor(row, "REF_FREQUENCY")
        .and_then(|cell| cell.value())
        .map_err(|source| FluxScaleError::MutateOutput {
            path: "REF_FREQUENCY".to_string(),
            source: Box::new(source),
        })? {
        Some(Value::Scalar(ScalarValue::Float64(value))) => Ok(*value),
        Some(Value::Array(ArrayValue::Float64(values))) if values.len() == 1 => {
            Ok(values.iter().copied().next().unwrap_or(0.0))
        }
        Some(_) | None => Ok(0.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordValue};
    use casa_tables::{ColumnSchema, TableInfo, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    fn make_minimal_gain_caltable(path: &Path) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("FIELD_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("SPECTRAL_WINDOW_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("ANTENNA1", PrimitiveType::Int32),
            ColumnSchema::scalar("ANTENNA2", PrimitiveType::Int32),
            ColumnSchema::scalar("INTERVAL", PrimitiveType::Float64),
            ColumnSchema::scalar("SCAN_NUMBER", PrimitiveType::Int32),
            ColumnSchema::array_variable("CPARAM", PrimitiveType::Complex32, None),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, None),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        table.set_info(TableInfo {
            table_type: crate::constants::TABLE_INFO_TYPE.to_string(),
            sub_type: "G Jones".to_string(),
            readme: vec![],
        });
        table.keywords_mut().upsert(
            "VisCal",
            Value::Scalar(ScalarValue::String("G Jones".into())),
        );
        table.keywords_mut().upsert(
            "ParType",
            Value::Scalar(ScalarValue::String("Complex".into())),
        );
        table.keywords_mut().upsert(
            "MSName",
            Value::Scalar(ScalarValue::String("test.ms".into())),
        );
        for (field, time, amp) in [(0, 10.0, 1.0_f32), (1, 20.0, 2.0_f32)] {
            let mut row = RecordValue::new(Vec::new());
            for (c, v) in [
                ("FIELD_ID", field),
                ("SPECTRAL_WINDOW_ID", 0),
                ("ANTENNA1", 0),
                ("ANTENNA2", -1),
                ("SCAN_NUMBER", 1),
            ] {
                row.upsert(c, Value::Scalar(ScalarValue::Int32(v)));
            }
            row.upsert("TIME", Value::Scalar(ScalarValue::Float64(time)));
            row.upsert("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0)));
            row.upsert(
                "CPARAM",
                Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                    IxDyn(&[2, 1]),
                    Complex32::new(amp, 0.0),
                ))),
            );
            row.upsert(
                "FLAG",
                Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[2, 1]), false))),
            );
            table.add_row(row).unwrap();
        }
        set_subtable_keywords(&mut table, path);
        table.save(TableOptions::new(path)).unwrap();

        let field_schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("FLAG_ROW", PrimitiveType::Bool),
        ])
        .unwrap();
        let mut field = Table::with_schema_memory(field_schema);
        for name in ["REF0", "TARGET0"] {
            let mut row = RecordValue::new(Vec::new());
            row.upsert("NAME", Value::Scalar(ScalarValue::String(name.into())));
            row.upsert("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false)));
            field.add_row(row).unwrap();
        }
        field.save(TableOptions::new(path.join("FIELD"))).unwrap();

        let spw_schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("NUM_CHAN", PrimitiveType::Int32),
            ColumnSchema::scalar("REF_FREQUENCY", PrimitiveType::Float64),
            ColumnSchema::scalar("TOTAL_BANDWIDTH", PrimitiveType::Float64),
            ColumnSchema::scalar("MEAS_FREQ_REF", PrimitiveType::Int32),
            ColumnSchema::scalar("NET_SIDEBAND", PrimitiveType::Int32),
            ColumnSchema::scalar("IF_CONV_CHAIN", PrimitiveType::Int32),
            ColumnSchema::scalar("FREQ_GROUP", PrimitiveType::Int32),
            ColumnSchema::scalar("FREQ_GROUP_NAME", PrimitiveType::String),
            ColumnSchema::scalar("FLAG_ROW", PrimitiveType::Bool),
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("CHAN_WIDTH", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("RESOLUTION", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("EFFECTIVE_BW", PrimitiveType::Float64, None),
        ])
        .unwrap();
        let mut spw = Table::with_schema_memory(spw_schema);
        let mut row = RecordValue::new(Vec::new());
        row.upsert("NAME", Value::Scalar(ScalarValue::String("SPW0".into())));
        row.upsert("NUM_CHAN", Value::Scalar(ScalarValue::Int32(1)));
        row.upsert(
            "REF_FREQUENCY",
            Value::Scalar(ScalarValue::Float64(100.0e9)),
        );
        row.upsert(
            "TOTAL_BANDWIDTH",
            Value::Scalar(ScalarValue::Float64(1.0e6)),
        );
        for c in [
            "MEAS_FREQ_REF",
            "NET_SIDEBAND",
            "IF_CONV_CHAIN",
            "FREQ_GROUP",
        ] {
            row.upsert(c, Value::Scalar(ScalarValue::Int32(0)));
        }
        row.upsert(
            "FREQ_GROUP_NAME",
            Value::Scalar(ScalarValue::String(String::new())),
        );
        row.upsert("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false)));
        row.upsert(
            "CHAN_FREQ",
            Value::Array(ArrayValue::from_f64_vec(vec![100.0e9])),
        );
        for c in ["CHAN_WIDTH", "RESOLUTION", "EFFECTIVE_BW"] {
            row.upsert(c, Value::Array(ArrayValue::from_f64_vec(vec![1.0e6])));
        }
        spw.add_row(row).unwrap();
        spw.save(TableOptions::new(path.join("SPECTRAL_WINDOW")))
            .unwrap();

        let simple =
            TableSchema::new(vec![ColumnSchema::scalar("NAME", PrimitiveType::String)]).unwrap();
        for sub in ["ANTENNA", "OBSERVATION", "HISTORY"] {
            Table::with_schema_memory(simple.clone())
                .save(TableOptions::new(path.join(sub)))
                .unwrap();
        }
    }

    #[test]
    fn validate_request_rejects_empty_output_non_finite_threshold_and_excessive_fitorder() {
        let base = FluxScaleRequest {
            options: FluxScaleOptions::default(),
            input_table: PathBuf::from("in.gcal"),
            output_table: PathBuf::from("out.gcal"),
            reference_fields: vec!["REF0".into()],
            transfer_fields: Vec::new(),
            refspwmap: Vec::new(),
            gainthreshold: None,
            incremental: false,
            append: false,
        };
        let mut empty_out = base.clone();
        empty_out.output_table = PathBuf::new();
        assert!(matches!(
            validate_request(&empty_out),
            Err(FluxScaleError::PrepareOutput { .. })
        ));
        for bad_threshold in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut req = base.clone();
            req.gainthreshold = Some(bad_threshold);
            assert!(matches!(
                validate_request(&req),
                Err(FluxScaleError::UnsupportedInput { .. })
            ));
        }
        let mut huge_order = base;
        huge_order.options.fitorder = fit::MAX_FITORDER + 1;
        assert!(matches!(
            validate_request(&huge_order),
            Err(FluxScaleError::UnsupportedInput { .. })
        ));
    }

    #[test]
    fn listfile_write_failure_leaves_output_uncreated_and_unappended() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.gcal");
        make_minimal_gain_caltable(&input);
        let bad_listfile = dir.path().join("listfile-is-a-dir");
        std::fs::create_dir(&bad_listfile).unwrap();

        let output = dir.path().join("out.gcal");
        let mut req = FluxScaleRequest {
            options: FluxScaleOptions {
                listfile: Some(bad_listfile.clone()),
                ..Default::default()
            },
            input_table: input.clone(),
            output_table: output.clone(),
            reference_fields: vec!["REF0".into()],
            transfer_fields: vec!["TARGET0".into()],
            refspwmap: Vec::new(),
            gainthreshold: None,
            incremental: false,
            append: false,
        };
        assert!(matches!(
            fluxscale(&req),
            Err(FluxScaleError::PrepareOutput { .. })
        ));
        assert!(!output.exists(), "failed listfile must not publish output");

        // Now succeed without listfile, then fail under append=True with unwritable listfile.
        req.options.listfile = None;
        fluxscale(&req).unwrap();
        let initial_rows = Table::open(TableOptions::new(&output)).unwrap().row_count();
        req.append = true;
        req.options.listfile = Some(bad_listfile);
        assert!(matches!(
            fluxscale(&req),
            Err(FluxScaleError::PrepareOutput { .. })
        ));
        assert_eq!(
            Table::open(TableOptions::new(&output)).unwrap().row_count(),
            initial_rows,
            "failed listfile under append=True must not duplicate rows"
        );
    }

    #[test]
    fn ref_frequency_falls_back_when_chan_freq_is_undefined() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("REF_FREQUENCY", PrimitiveType::Float64),
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, None),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        let mut row = RecordValue::new(Vec::new());
        row.upsert("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(86.0e9)));
        table.add_row(row).unwrap();
        assert_eq!(get_ref_frequency(&table, 0).unwrap(), 86.0e9);
    }

    #[test]
    fn output_overlapping_measurement_set_is_refused_and_linked_subtables_resolve() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.gcal");
        make_minimal_gain_caltable(&input);

        // Relocate FIELD and SPECTRAL_WINDOW outside input and link via TableRef keywords.
        let ext_field = dir.path().join("ext_FIELD");
        let ext_spw = dir.path().join("ext_SPW");
        std::fs::rename(input.join("FIELD"), &ext_field).unwrap();
        std::fs::rename(input.join("SPECTRAL_WINDOW"), &ext_spw).unwrap();
        let mut t = Table::open(TableOptions::new(&input)).unwrap();
        t.keywords_mut()
            .upsert("FIELD", Value::table_ref(ext_field.display().to_string()));
        t.keywords_mut().upsert(
            "SPECTRAL_WINDOW",
            Value::table_ref(ext_spw.display().to_string()),
        );
        t.save_metadata_only(TableOptions::new(&input)).unwrap();
        let opened = Table::open(TableOptions::new(&input)).unwrap();
        assert_eq!(load_field_info(&opened, &input).unwrap().len(), 2);
        assert_eq!(load_spw_info(&opened, &input).unwrap().len(), 1);

        // Output overlapping measurement_set must fail before touching measurement_set.
        let ms_dir = dir.path().join("obs.ms");
        std::fs::create_dir_all(&ms_dir).unwrap();
        let req = FluxScaleRequest {
            options: FluxScaleOptions {
                measurement_set: Some(ms_dir.clone()),
                ..Default::default()
            },
            input_table: input,
            output_table: ms_dir.join("nested.gcal"),
            reference_fields: vec!["REF0".into()],
            transfer_fields: vec!["TARGET0".into()],
            refspwmap: Vec::new(),
            gainthreshold: None,
            incremental: false,
            append: false,
        };
        let err = stage_scaled_output(
            &req,
            &opened,
            &[],
            &HashMap::new(),
            crate::output::CalibrationOutputMode::Create,
            &selection::SampleMasks::all(0),
            None,
        )
        .unwrap_err();
        assert!(matches!(err, FluxScaleError::PrepareOutput { .. }));
    }
}
