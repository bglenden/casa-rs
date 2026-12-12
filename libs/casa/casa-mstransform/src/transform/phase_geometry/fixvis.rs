// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `fixvis` task implementation over [`recalculate_ms_uvw`] and
//! [`apply_phase_shift_to_ms`].

use std::collections::BTreeMap;
use std::f64::consts::FRAC_PI_2;
use std::fs;
use std::path::{Path, PathBuf};

use casa_core::cancellation::Cancellation;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::quanta::{Quantity, Unit};
use casa_ms::MeasurementSet;
use casa_ms::derived::engine::{
    RecalculateUvwOptions, raw_field_phase_direction, recalculate_ms_uvw,
};
use casa_ms::observation_io::creation::Stage;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_tables::publication::{
    check_write_access, copy_locked_table_tree, exchange_directories,
    lock_table_tree_for_replacement, rename_without_replacing,
};
use casa_tables::{Table, TableOptions};

use super::{
    FieldShiftSpec, apply_phase_shift_to_ms, parse_direction_string, read_field_ref_frames,
};
use crate::transform::MsTransformError;
use crate::transform::task_history::{TransformTaskHistory, append_task_history};

/// Options matching CASA 6.7.6.14 `fixvis`.
#[derive(Debug, Clone)]
pub struct FixVisOptions {
    /// Input MeasurementSet path.
    pub input_ms: PathBuf,
    /// Output MeasurementSet path (`None` or empty mutates `input_ms` in place).
    pub output_ms: Option<PathBuf>,
    /// Field selection (`""` or `"*"` selects all fields).
    pub field: String,
    /// Target direction reference frame (`""` preserves input / J2000 for varref).
    pub refcode: String,
    /// Rotate existing `UVW` coordinates (`true`) or recompute from antenna positions (`false`).
    pub reuse: bool,
    /// New phase center (`"FRAME RA DEC"` or 2-token `"dRA dDEC"` offset; empty = UVW-only).
    pub phasecenter: String,
    /// Near-field refocusing distance quantities (empty, 1 broadcast value, or 1 per selected field).
    pub distances: Vec<String>,
    /// Visibility column(s) to phase-shift (`"all"` or comma-separated `DATA,CORRECTED,MODEL`).
    pub data_column: String,
    /// Optional HISTORY entry to append to output MS.
    pub history: Option<TransformTaskHistory>,
    /// Optional cooperative cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for FixVisOptions {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: None,
            field: String::new(),
            refcode: String::new(),
            reuse: true,
            phasecenter: String::new(),
            distances: Vec::new(),
            data_column: "all".to_owned(),
            history: None,
            cancel: None,
        }
    }
}

/// Recalculate UVW coordinates and/or shift phase tracking center on `options.input_ms`,
/// writing either in-place or to `options.output_ms` (overwriting any existing output).
///
/// # Errors
/// Returns an error if `input_ms` cannot be opened, `refcode`/`distances`/`phasecenter`/
/// `data_column` are invalid, or writing/publishing fails.
pub fn fix_vis(options: &FixVisOptions) -> Result<PathBuf, MsTransformError> {
    let destination = match &options.output_ms {
        Some(path) if !path.as_os_str().is_empty() => path.clone(),
        _ => options.input_ms.clone(),
    };

    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    let input_canonical =
        options
            .input_ms
            .canonicalize()
            .map_err(|error| MsTransformError::PrepareOutput {
                path: options.input_ms.display().to_string(),
                reason: error.to_string(),
            })?;
    let in_place = options
        .output_ms
        .as_ref()
        .is_none_or(|path| path.as_os_str().is_empty())
        || destination
            .canonicalize()
            .ok()
            .is_some_and(|dest_canonical| dest_canonical == input_canonical);

    let field_table = input
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let num_fields = field_table.row_count();
    let field_selector = if options.field.trim().is_empty() {
        "*"
    } else {
        options.field.as_str()
    };
    let selected_fields =
        input
            .resolve_field_selector(field_selector)
            .map_err(|e| MsTransformError::SelectRows {
                path: options.input_ms.display().to_string(),
                source: e,
            })?;

    if selected_fields.is_empty() {
        tracing::warn!("Field selection returned zero results.");
        drop(input);
        if !in_place {
            copy_if_different(&input_canonical, &destination)?;
        }
        return Ok(destination);
    }

    validate_distances(&options.distances, selected_fields.len())?;

    let (field_frames, is_var_ref) = read_field_ref_frames(&input)?;
    let requested_ref = if options.refcode.trim().is_empty() {
        if is_var_ref {
            DirectionRef::J2000
        } else {
            field_frames.first().copied().unwrap_or(DirectionRef::J2000)
        }
    } else {
        options
            .refcode
            .trim()
            .parse::<DirectionRef>()
            .map_err(|_| {
                MsTransformError::Spectrum(format!("Invalid refcode {}", options.refcode))
            })?
    };

    let all_fields_selected = selected_fields.len() == num_fields;
    let vis_cols = resolve_fixvis_columns(&input, &options.data_column)?;
    let shift_targets = build_shift_targets(
        &input,
        options.phasecenter.trim(),
        &selected_fields,
        &field_frames,
        is_var_ref,
        num_fields,
        all_fields_selected,
    )?;

    if in_place {
        fix_vis_in_place(
            input,
            options,
            &selected_fields,
            requested_ref,
            &vis_cols,
            all_fields_selected,
            shift_targets.as_ref(),
        )?;
        return Ok(destination);
    }

    drop(input);
    fix_vis_staged(
        &input_canonical,
        &destination,
        options,
        selected_fields,
        requested_ref,
        &vis_cols,
        all_fields_selected,
        shift_targets.as_ref(),
    )?;
    Ok(destination)
}

fn build_shift_targets(
    input: &MeasurementSet,
    phasecenter_trimmed: &str,
    selected_fields: &[i32],
    field_frames: &[DirectionRef],
    is_var_ref: bool,
    num_fields: usize,
    all_fields_selected: bool,
) -> Result<Option<BTreeMap<i32, FieldShiftSpec>>, MsTransformError> {
    if phasecenter_trimmed.is_empty() {
        return Ok(None);
    }
    let two_tokens = phasecenter_trimmed.split_whitespace().count() == 2;
    let mut map = BTreeMap::new();
    for &fid in selected_fields {
        let old_dir = if two_tokens {
            raw_field_phase_direction(input, fid as usize)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        } else {
            MDirection::from_angles(0.0, 0.0, field_frames[fid as usize])
        };
        let (new_dir, new_ref) = parse_fixvis_phasecenter(
            phasecenter_trimmed,
            &old_dir,
            field_frames[fid as usize],
            is_var_ref,
            num_fields,
            all_fields_selected,
        )?;
        map.insert(
            fid,
            FieldShiftSpec {
                target_direction: new_dir,
                parsed_angles: None,
                override_ref: Some(new_ref),
            },
        );
    }
    Ok(Some(map))
}

fn fix_vis_in_place(
    input: MeasurementSet,
    options: &FixVisOptions,
    selected_fields: &[i32],
    requested_ref: DirectionRef,
    vis_cols: &[String],
    all_fields_selected: bool,
    shift_targets: Option<&BTreeMap<i32, FieldShiftSpec>>,
) -> Result<(), MsTransformError> {
    check_write_access(&options.input_ms).map_err(|error| MsTransformError::PrepareOutput {
        path: options.input_ms.display().to_string(),
        reason: error.to_string(),
    })?;
    if let Some(targets) = shift_targets {
        if requested_ref != DirectionRef::J2000 {
            tracing::warn!(
                "When changing phase center, can only write new UVW coordinates in J2000."
            );
        }
        super::apply_phase_shift_with_ms(
            input,
            &options.input_ms,
            super::PhaseShiftParams {
                field_targets: targets,
                target_uvw_ref: Some(DirectionRef::J2000),
                target_vis_cols: vis_cols,
                all_fields_selected,
                convention: super::PhaseShiftConvention::FixVis,
                cancel: options.cancel.as_ref(),
                update_field: true,
            },
        )?;
    } else {
        drop(input);
        recalculate_ms_uvw(
            &options.input_ms,
            &RecalculateUvwOptions {
                fields: Some(selected_fields.to_vec()),
                target_ref: Some(requested_ref),
                reuse: options.reuse,
                update_field_directions: true,
                ..Default::default()
            },
        )
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    }
    if let Some(history) = &options.history {
        append_task_history(&options.input_ms, history)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fix_vis_staged(
    input_canonical: &Path,
    destination: &Path,
    options: &FixVisOptions,
    selected_fields: Vec<i32>,
    requested_ref: DirectionRef,
    vis_cols: &[String],
    all_fields_selected: bool,
    shift_targets: Option<&BTreeMap<i32, FieldShiftSpec>>,
) -> Result<(), MsTransformError> {
    if destination.symlink_metadata().is_ok() {
        check_replacement_target(destination)?;
    }
    if let Some(parent) = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| MsTransformError::PrepareOutput {
            path: destination.display().to_string(),
            reason: error.to_string(),
        })?;
    }

    let stage = Stage::reserve(destination, "casa-rs-fixvis").map_err(|error| {
        MsTransformError::PrepareOutput {
            path: destination.display().to_string(),
            reason: error.to_string(),
        }
    })?;

    let result = (|| -> Result<(), MsTransformError> {
        copy_locked_table_tree(input_canonical, stage.path()).map_err(|error| {
            MsTransformError::PrepareOutput {
                path: stage.path().display().to_string(),
                reason: error.to_string(),
            }
        })?;

        if let Some(targets) = shift_targets {
            if requested_ref != DirectionRef::J2000 {
                tracing::warn!(
                    "When changing phase center, can only write new UVW coordinates in J2000."
                );
            }
            apply_phase_shift_to_ms(
                stage.path(),
                targets,
                Some(DirectionRef::J2000),
                vis_cols,
                all_fields_selected,
                super::PhaseShiftConvention::FixVis,
                options.cancel.as_ref(),
            )?;
        } else {
            recalculate_ms_uvw(
                stage.path(),
                &RecalculateUvwOptions {
                    fields: Some(selected_fields),
                    target_ref: Some(requested_ref),
                    reuse: options.reuse,
                    update_field_directions: true,
                    ..Default::default()
                },
            )
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        }

        if let Some(history) = &options.history {
            append_task_history(stage.path(), history)?;
        }
        publish_replace(&stage, destination)?;
        Ok(())
    })();

    stage.remove();
    result
}

fn copy_if_different(input_canonical: &Path, destination: &Path) -> Result<(), MsTransformError> {
    if destination.symlink_metadata().is_ok() {
        check_replacement_target(destination)?;
    }
    if let Some(parent) = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|e| MsTransformError::PrepareOutput {
            path: destination.display().to_string(),
            reason: e.to_string(),
        })?;
    }
    let stage = Stage::reserve(destination, "casa-rs-fixvis").map_err(|e| {
        MsTransformError::PrepareOutput {
            path: destination.display().to_string(),
            reason: e.to_string(),
        }
    })?;
    let res = (|| {
        copy_locked_table_tree(input_canonical, stage.path()).map_err(|e| {
            MsTransformError::PrepareOutput {
                path: stage.path().display().to_string(),
                reason: e.to_string(),
            }
        })?;
        publish_replace(&stage, destination)
    })();
    stage.remove();
    res
}

fn validate_distances(
    distances: &[String],
    num_selected: usize,
) -> Result<Vec<f64>, MsTransformError> {
    if distances.is_empty() {
        return Ok(Vec::new());
    }
    let metre = Unit::new("m").expect("known metre unit");
    let parse_length = |text: &str| -> Result<f64, MsTransformError> {
        let q = Quantity::read(text.trim()).map_err(|_| {
            MsTransformError::Spectrum(
                "Parameter distances needs to contain quanta with units of length.".into(),
            )
        })?;
        q.get_value_in(&metre).map_err(|_| {
            MsTransformError::Spectrum(
                "Parameter distances needs to contain quanta with units of length.".into(),
            )
        })
    };
    if distances.len() == 1 {
        let val = parse_length(&distances[0])?;
        return Ok(vec![val; num_selected]);
    }
    if distances.len() != num_selected {
        return Err(MsTransformError::Spectrum(format!(
            "You selected {num_selected} fields but gave {} distances,",
            distances.len()
        )));
    }
    distances.iter().map(|s| parse_length(s)).collect()
}

fn resolve_fixvis_columns(
    input: &MeasurementSet,
    data_column: &str,
) -> Result<Vec<String>, MsTransformError> {
    let trimmed = data_column.trim();
    let schema = input.main_table().schema();
    let has_col = |name: &str| schema.is_some_and(|s| s.contains_column(name));
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("all") {
        let cols = [
            OptionalMainColumn::Data.name(),
            OptionalMainColumn::CorrectedData.name(),
            OptionalMainColumn::ModelData.name(),
        ]
        .into_iter()
        .filter(|name| has_col(name))
        .map(str::to_owned)
        .collect();
        return Ok(cols);
    }
    let mut cols = Vec::new();
    for raw in trimmed.split(',') {
        let col = raw.trim();
        let physical = match col.to_ascii_lowercase().as_str() {
            "data" | "observed" => OptionalMainColumn::Data.name(),
            "corrected" | "corrected_data" => OptionalMainColumn::CorrectedData.name(),
            "model" | "model_data" => OptionalMainColumn::ModelData.name(),
            _ => {
                return Err(MsTransformError::Spectrum(format!(
                    "Invalid datacolumn: \"{col}\""
                )));
            }
        };
        if !has_col(physical) {
            return Err(MsTransformError::Spectrum(format!(
                "Datacolumn {col} not present"
            )));
        }
        if !cols.iter().any(|existing| existing == physical) {
            cols.push(physical.to_owned());
        }
    }
    Ok(cols)
}

fn parse_fixvis_phasecenter(
    phasecenter: &str,
    old_dir: &MDirection,
    old_ref: DirectionRef,
    is_var_ref: bool,
    num_fields: usize,
    all_fields_selected: bool,
) -> Result<(MDirection, DirectionRef), MsTransformError> {
    let parts: Vec<&str> = phasecenter.split_whitespace().collect();
    match parts.len() {
        2 => {
            let (old_ra, old_dec) = old_dir.as_angles();
            let rad = Unit::new("rad").expect("radian");
            let sec = Unit::new("s").expect("second");
            let dec_q = Quantity::read(parts[1]).map_err(|_| {
                MsTransformError::Spectrum(
                    "Invalid phasecenter parameter. DEC offset must be an angle.".into(),
                )
            })?;
            let dec_off = dec_q.get_value_in(&rad).map_err(|_| {
                MsTransformError::Spectrum(
                    "Invalid phasecenter parameter. DEC offset must be an angle.".into(),
                )
            })?;
            let new_dec = old_dec + dec_off;

            let ra_str = parts[0];
            let ra_q = Quantity::read(ra_str).map_err(|_| {
                MsTransformError::Spectrum(
                    "Invalid phasecenter parameter. RA offset must be an angle or a time.".into(),
                )
            })?;
            let is_hms = (ra_str.contains('h') && ra_str.contains('m') && ra_str.contains('s'))
                || ra_str.matches(':').count() == 2;
            let ra_off = if let Ok(angle_rad) = ra_q.get_value_in(&rad) {
                if is_hms {
                    angle_rad
                } else {
                    let cos_dec = new_dec.cos();
                    if cos_dec == 0.0 || (new_dec.abs() - FRAC_PI_2).abs() < 1e-15 {
                        0.0
                    } else {
                        angle_rad / cos_dec
                    }
                }
            } else if let Ok(time_s) = ra_q.get_value_in(&sec) {
                time_s * (std::f64::consts::PI / 43_200.0)
            } else {
                return Err(MsTransformError::Spectrum(
                    "Invalid phasecenter parameter. RA offset must be an angle or a time.".into(),
                ));
            };
            let new_ra = old_ra + ra_off;
            Ok((MDirection::from_angles(new_ra, new_dec, old_ref), old_ref))
        }
        3 => {
            let dir = parse_direction_string(phasecenter)?;
            let new_ref = dir.refer();
            if !is_var_ref && new_ref != old_ref && num_fields > 1 && !all_fields_selected {
                return Err(MsTransformError::Spectrum(format!(
                    "You have not selected all {num_fields} fields and PHASE_DIR is not a variable reference column.\n Please use split or provide phase dir in {old_ref}."
                )));
            }
            Ok((dir, new_ref))
        }
        _ => Err(MsTransformError::Spectrum(format!(
            "Incorrectly formatted parameter 'phasecenter': {phasecenter}"
        ))),
    }
}

fn check_replacement_target(output: &Path) -> Result<(), MsTransformError> {
    let meta = output
        .symlink_metadata()
        .map_err(|error| MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: error.to_string(),
        })?;
    if !meta.is_dir() || !output.join("table.dat").is_file() {
        return Err(MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: "fixvis overwrite requires an existing MeasurementSet directory".into(),
        });
    }
    check_write_access(output).map_err(|error| MsTransformError::PrepareOutput {
        path: output.display().to_string(),
        reason: error.to_string(),
    })?;
    Table::open(TableOptions::new(output)).map_err(|error| {
        MsTransformError::MutateMeasurementSet {
            path: output.display().to_string(),
            source: Box::new(error),
        }
    })?;
    Ok(())
}

fn publish_replace(stage: &Stage, destination: &Path) -> Result<(), MsTransformError> {
    let publish_err = |error: std::io::Error| MsTransformError::PrepareOutput {
        path: destination.display().to_string(),
        reason: error.to_string(),
    };
    match rename_without_replacing(stage.path(), destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let _guards = lock_table_tree_for_replacement(destination).map_err(|err| {
                MsTransformError::PrepareOutput {
                    path: destination.display().to_string(),
                    reason: err.to_string(),
                }
            })?;
            exchange_directories(stage.path(), destination).map_err(publish_err)
        }
        Err(error) => Err(publish_err(error)),
    }
}
