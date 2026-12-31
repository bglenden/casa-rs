// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `phaseshift` task implementation over [`mstransform_task`]
//! and [`apply_phase_shift_to_ms`].

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use casa_core::cancellation::Cancellation;
use casa_ms::MeasurementSet;
use casa_ms::observation_io::creation::Stage;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::selection::MsSelection;

use super::{FieldShiftSpec, PhaseShiftParams, apply_phase_shift_to_ms, apply_phase_shift_with_ms};
use crate::transform::task_history::{TransformTaskHistory, append_task_history};
use crate::transform::{
    MsTransformError, MsTransformReport, MsTransformRequest, MsTransformTaskOptions,
    TransformDataColumn, mstransform_task, multi_ms,
};

/// Target phase center(s) for [`phase_shift`].
#[derive(Debug, Clone)]
pub enum PhaseCenterTarget {
    /// Single phase center applied to all selected fields.
    Single(String),
    /// Per-field phase centers keyed by `FIELD_ID`.
    PerField(BTreeMap<i32, String>),
}

/// Options matching CASA 6.7.6.14 `phaseshift`.
#[derive(Debug, Clone)]
pub struct PhaseShiftOptions {
    /// Input MeasurementSet or Multi-MS path.
    pub input_ms: PathBuf,
    /// Output MeasurementSet or Multi-MS path (must not already exist).
    pub output_ms: PathBuf,
    /// Preserve Multi-MS structure when input is an MMS.
    pub keep_mms: bool,
    /// Field selection.
    pub field: String,
    /// Spectral window / channel selection.
    pub spw: String,
    /// Scan selection.
    pub scan: String,
    /// Observing intent selection.
    pub intent: String,
    /// Sub-array selection.
    pub array: String,
    /// Observation ID selection.
    pub observation: String,
    /// Data column(s) (`all`, `data`, `corrected`, `model`, `data,model,corrected`, etc.).
    pub data_column: String,
    /// Target phase center specification.
    pub phase_center: PhaseCenterTarget,
    /// Optional HISTORY entry to append to `output_ms`.
    pub history: Option<TransformTaskHistory>,
    /// Optional cooperative cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for PhaseShiftOptions {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: PathBuf::new(),
            keep_mms: true,
            field: String::new(),
            spw: String::new(),
            scan: String::new(),
            intent: String::new(),
            array: String::new(),
            observation: String::new(),
            data_column: "all".to_owned(),
            phase_center: PhaseCenterTarget::Single(String::new()),
            history: None,
            cancel: None,
        }
    }
}

/// Shift the phase tracking center(s), `MAIN.UVW`, and complex visibilities of
/// `options.input_ms`, writing the result atomically to `options.output_ms`.
///
/// Mirrors CASA 6.7.6.14's `phaseshift` task:
/// - `reindex = False` (field and SPW IDs are preserved in output).
/// - `FIELD.PHASE_DIR` preserves each field's reference frame while shifting coordinates.
/// - `MAIN.UVW` and selected complex visibility columns are rotated via `UVWMachine`.
///
/// # Errors
/// Returns an error if `phase_center` is empty or malformed, references unknown
/// field IDs, `output_ms` exists, or transforming/writing fails.
pub fn phase_shift(options: &PhaseShiftOptions) -> Result<MsTransformReport, MsTransformError> {
    if options.output_ms.as_os_str().is_empty() {
        return Err(MsTransformError::PrepareOutput {
            path: String::new(),
            reason: "parameter outputvis: a name is required for the output MS".into(),
        });
    }
    if options.output_ms.symlink_metadata().is_ok() {
        return Err(MsTransformError::OutputExists {
            path: options.output_ms.display().to_string(),
        });
    }

    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    let num_fields = input
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        .row_count();
    let selected_fields: Vec<i32> = if options.field.trim().is_empty() {
        (0..num_fields as i32).collect()
    } else {
        input
            .resolve_field_selector(&options.field)
            .map_err(|e| MsTransformError::SelectRows {
                path: options.input_ms.display().to_string(),
                source: e,
            })?
    };

    let targets = build_field_targets(&options.phase_center, &selected_fields, num_fields)?;
    let data_column = parse_phaseshift_data_column(&options.data_column)?;
    drop(input);

    if let Some(parent) = options
        .output_ms
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: error.to_string(),
        })?;
    }

    let stage = Stage::reserve(&options.output_ms, "casa-rs-phaseshift").map_err(|error| {
        MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: error.to_string(),
        }
    })?;

    let non_empty = |s: &str| (!s.trim().is_empty()).then(|| s.to_owned());
    let request = MsTransformRequest {
        input_ms: options.input_ms.clone(),
        output_ms: stage.path().to_path_buf(),
        spw: options.spw.clone(),
        width: 1,
        data_column,
        selection: MsSelection {
            field: non_empty(&options.field),
            spw: non_empty(&options.spw),
            scan: non_empty(&options.scan),
            intent: non_empty(&options.intent),
            array: non_empty(&options.array),
            observation: non_empty(&options.observation),
            ..Default::default()
        },
        keep_flags: true,
    };
    let task_options = MsTransformTaskOptions {
        cancel: options.cancel.clone(),
        preserve_ids: true,
        corrected_or_data: true,
        keep_mms: Some(options.keep_mms),
        recompute_flag_row: true,
        ..Default::default()
    };

    let vis_cols = [
        OptionalMainColumn::Data.name().to_owned(),
        OptionalMainColumn::CorrectedData.name().to_owned(),
        OptionalMainColumn::ModelData.name().to_owned(),
    ];

    let result = (|| -> Result<MsTransformReport, MsTransformError> {
        let mut report = mstransform_task(&request, &task_options)?;
        if let Some(members) = multi_ms::members(stage.path())? {
            let mut field_roots: Vec<PathBuf> = Vec::new();
            let mut seen_field_dirs = std::collections::BTreeSet::new();
            let mut record_field_root = |ms_root: &std::path::Path| {
                let field_dir = ms_root.join("FIELD");
                if field_dir.is_dir()
                    && let Ok(canon) = fs::canonicalize(&field_dir)
                    && seen_field_dirs.insert(canon)
                {
                    field_roots.push(ms_root.to_path_buf());
                }
            };
            record_field_root(stage.path());
            for member in &members {
                record_field_root(member);
                let ms = MeasurementSet::open(member).map_err(|source| {
                    MsTransformError::OpenMeasurementSet {
                        path: member.display().to_string(),
                        source,
                    }
                })?;
                apply_phase_shift_with_ms(
                    ms,
                    member,
                    PhaseShiftParams {
                        field_targets: &targets,
                        target_uvw_ref: None,
                        target_vis_cols: &vis_cols,
                        all_fields_selected: false,
                        convention: super::PhaseShiftConvention::PhaseShiftingTvi,
                        cancel: options.cancel.as_ref(),
                        update_field: false,
                    },
                )?;
            }
            for root in &field_roots {
                super::update_field_subtable(root, &targets, false)?;
            }
        } else {
            apply_phase_shift_to_ms(
                stage.path(),
                &targets,
                None,
                &vis_cols,
                false,
                super::PhaseShiftConvention::PhaseShiftingTvi,
                options.cancel.as_ref(),
            )?;
        }
        if let Some(history) = &options.history {
            append_task_history(stage.path(), history)?;
        }
        stage
            .publish_new(&options.output_ms)
            .map_err(|error| MsTransformError::PrepareOutput {
                path: options.output_ms.display().to_string(),
                reason: error.to_string(),
            })?;
        report.output_ms = options.output_ms.clone();
        Ok(report)
    })();

    stage.remove();
    result
}

fn build_field_targets(
    phase_center: &PhaseCenterTarget,
    selected_fields: &[i32],
    num_fields: usize,
) -> Result<BTreeMap<i32, FieldShiftSpec>, MsTransformError> {
    let mut map = BTreeMap::new();
    match phase_center {
        PhaseCenterTarget::Single(center) => {
            if center.trim().is_empty() {
                return Err(MsTransformError::Spectrum(
                    "phasecenter parameter must be specified".into(),
                ));
            }
            let (dir, parsed_angles) = super::parse_direction_with_angles(center)?;
            for &fid in selected_fields {
                map.insert(
                    fid,
                    FieldShiftSpec {
                        target_direction: dir.clone(),
                        parsed_angles,
                        override_ref: None,
                    },
                );
            }
        }
        PhaseCenterTarget::PerField(dict) => {
            if dict.is_empty() {
                return Err(MsTransformError::Spectrum(
                    "phasecenter parameter must be specified".into(),
                ));
            }
            for (&fid, center) in dict {
                if fid < 0 || fid as usize >= num_fields {
                    return Err(MsTransformError::Spectrum(format!(
                        "Phasecenter dict contains unknown field IDs (field {fid}, max {})",
                        num_fields.saturating_sub(1)
                    )));
                }
                let (dir, parsed_angles) = super::parse_direction_with_angles(center)?;
                map.insert(
                    fid,
                    FieldShiftSpec {
                        target_direction: dir,
                        parsed_angles,
                        override_ref: None,
                    },
                );
            }
        }
    }
    Ok(map)
}

fn parse_phaseshift_data_column(text: &str) -> Result<TransformDataColumn, MsTransformError> {
    match text.trim().to_ascii_uppercase().as_str() {
        "" | "ALL" => Ok(TransformDataColumn::All),
        "DATA" => Ok(TransformDataColumn::Data),
        "CORRECTED" | "CORRECTED_DATA" => Ok(TransformDataColumn::CorrectedData),
        "MODEL" | "MODEL_DATA" => Ok(TransformDataColumn::ModelData),
        "DATA,MODEL,CORRECTED" => Ok(TransformDataColumn::DataModelCorrected),
        "FLOAT_DATA" => Ok(TransformDataColumn::FloatData),
        "FLOAT_DATA,DATA" => Ok(TransformDataColumn::FloatDataAndData),
        "LAG_DATA" => Ok(TransformDataColumn::LagData),
        "LAG_DATA,DATA" => Ok(TransformDataColumn::LagDataAndData),
        other => Err(MsTransformError::Spectrum(format!(
            "Unsupported datacolumn {other:?} for phaseshift"
        ))),
    }
}
