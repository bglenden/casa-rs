// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared MeasurementSet UVW recalculation for `fixplanets`, `fixvis`, and `phaseshift`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use casa_core::measures::MeasuresProvider;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frame::MeasFrame;
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_tables::{Table, TableOptions, TableWriteLock};
use ndarray::{ArrayD, IxDyn};

use super::uvw::{IntegrationUvwProjection, UvwFrameRotation};
use super::{MsCalEngine, detect_epoch_reference, ensure_finite_time, resolve_direction_reference};
use crate::selection::columns::{load_f64_column, load_i32_column, load_uvw_column};
use crate::subtables::{FieldDirectionPolynomial, SubTable};
use crate::write_session::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
    MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
    MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
    MeasurementSetWriteSession,
};
use crate::{MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget, SubtableId};

const FIELD_DIRECTION_COLUMNS: [&str; 3] = ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"];

/// Options controlling bounded in-place UVW recalculation on an MSv2 table.
#[derive(Debug, Clone, Default)]
pub struct RecalculateUvwOptions {
    /// Selected `FIELD_ID` values. `None` or empty updates every field.
    pub fields: Option<Vec<i32>>,
    /// Target reference frame for the output `UVW` coordinates. `None` keeps
    /// `J2000` for variable-reference `FIELD.PHASE_DIR` or the fixed frame otherwise.
    pub target_ref: Option<DirectionRef>,
    /// Rotate existing `MAIN.UVW` vectors (`true`) instead of recomputing from
    /// `ANTENNA.POSITION` (`false`).
    pub reuse: bool,
    /// Convert `FIELD` direction columns (`PHASE_DIR`, `DELAY_DIR`, `REFERENCE_DIR`)
    /// when changing reference frame (as `calcuvw`/`fixvis` does; `fixplanets` keeps `false`).
    pub update_field_directions: bool,
    /// Optional per-field direction overrides evaluated instead of `FIELD.PHASE_DIR`.
    pub field_direction_overrides: BTreeMap<usize, MDirection>,
}

/// Recalculate `MAIN.UVW` in place on `ms_path` using [`MsCalEngine`] and bounded
/// batch mutations, returning the number of rows updated.
///
/// # Errors
/// Returns an error if the MS cannot be locked, a requested reference frame or
/// field selection is invalid, or reading/writing MAIN fails.
pub fn recalculate_ms_uvw(ms_path: &Path, options: &RecalculateUvwOptions) -> MsResult<usize> {
    let mut lock = TableWriteLock::acquire_to_reread(ms_path, 0)?;
    let updated = recalculate_ms_uvw_holding(ms_path, options, &mut lock);
    let released = lock.release();
    let count = updated?;
    released?;
    Ok(count)
}

/// Recalculate `MAIN.UVW` in place on `ms_path` under an already-held MAIN write lock.
///
/// # Errors
/// Returns an error if the lock does not match MAIN, a reference frame or field
/// selection is invalid, or reading/writing MAIN fails.
pub fn recalculate_ms_uvw_holding(
    ms_path: &Path,
    options: &RecalculateUvwOptions,
    lock: &mut TableWriteLock,
) -> MsResult<usize> {
    let mut ms = MeasurementSet::open_under_write_lock(ms_path, lock)?;
    let num_fields = ms.field()?.row_count();
    let selected_fields: BTreeSet<i32> = match options.fields.as_deref() {
        None | Some([]) => (0..num_fields as i32).collect(),
        Some(ids) => ids.iter().copied().collect(),
    };
    if selected_fields.is_empty() {
        return Ok(0);
    }
    for &fid in &selected_fields {
        let index = usize::try_from(fid)
            .map_err(|_| MsError::InvalidInput(format!("negative FIELD_ID {fid}")))?;
        if index >= num_fields {
            return Err(MsError::InvalidIndex {
                index,
                max: num_fields,
                context: "field_id".to_string(),
            });
        }
    }
    let all_fields_selected = selected_fields.len() == num_fields;

    let (target_ref, current_uvw_ref) =
        resolve_target_and_uvw_ref(&ms, options, all_fields_selected)?;
    let mut shared_measures: Option<Arc<dyn MeasuresProvider>> = None;
    if options.update_field_directions {
        update_field_direction_frame(
            &ms,
            &selected_fields,
            all_fields_selected,
            target_ref,
            &mut shared_measures,
        )?;
        ms = MeasurementSet::open_under_write_lock(ms_path, lock)?;
    }

    let total_rows = ms.row_count();
    if total_rows == 0 {
        if all_fields_selected && current_uvw_ref != target_ref {
            update_uvw_measinfo_ref(ms_path, lock, target_ref)?;
        }
        return Ok(0);
    }

    let measures = match shared_measures {
        Some(measures) => measures,
        None => crate::open_measures_runtime()?,
    };
    let engine = MsCalEngine::for_calibration_with_measures(&ms, measures)?;
    let polynomials = read_field_polynomials(&ms, &engine)?;
    let bytes_per_row = 3 * size_of::<i32>() + 4 * size_of::<f64>();
    let read_plan = MsSelectionIoBudget::from_system_memory(1, bytes_per_row, None)
        .and_then(|budget| MsReadPlan::new(total_rows, budget))
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let block_rows = read_plan.rows_per_block.clamp(1, 32_768);

    let mut updated_rows = 0usize;
    let mut proj_cache: Option<(u64, usize, IntegrationUvwProjection)> = None;
    let mut rot_cache: Option<(u64, usize, UvwFrameRotation)> = None;

    for start in (0..total_rows).step_by(block_rows) {
        let end = start.saturating_add(block_rows).min(total_rows);
        let block_indices: Vec<usize> = (start..end).collect();
        let main = ms.main_table();
        let field_ids = load_i32_column(main, "FIELD_ID", &block_indices)?;
        let times = load_f64_column(main, "TIME", &block_indices)?;
        let ant1s = load_i32_column(main, "ANTENNA1", &block_indices)?;
        let ant2s = load_i32_column(main, "ANTENNA2", &block_indices)?;

        let mut target_rows = Vec::new();
        let mut target_positions = Vec::new();
        for (pos, &fid) in field_ids.iter().enumerate() {
            if all_fields_selected || selected_fields.contains(&fid) {
                target_rows.push(block_indices[pos]);
                target_positions.push(pos);
            }
        }
        if target_rows.is_empty() {
            continue;
        }

        let existing_uvw = if options.reuse {
            Some(load_uvw_column(main, &target_rows)?)
        } else {
            None
        };

        let mut new_uvws = Vec::with_capacity(target_rows.len());
        for (idx, &pos) in target_positions.iter().enumerate() {
            let time_s = times[pos];
            ensure_finite_time(time_s)?;
            let fid = usize::try_from(field_ids[pos]).map_err(|_| {
                MsError::InvalidInput(format!("negative FIELD_ID {}", field_ids[pos]))
            })?;
            let time_bits = if time_s == 0.0 {
                0.0_f64.to_bits()
            } else {
                time_s.to_bits()
            };
            let uvw = if let Some(existing) = &existing_uvw {
                let need_rebuild = !matches!(
                    &rot_cache,
                    Some((cached_t, cached_f, _)) if *cached_t == time_bits && *cached_f == fid
                );
                if need_rebuild {
                    let dir = resolve_row_direction(&engine, &polynomials, options, fid, time_s)?;
                    let rot =
                        engine.uvw_frame_rotation(time_s, &dir, current_uvw_ref, target_ref)?;
                    rot_cache = Some((time_bits, fid, rot));
                }
                rot_cache
                    .as_ref()
                    .expect("populated rotation cache")
                    .2
                    .apply(existing[idx])
            } else {
                let ant1 = usize::try_from(ant1s[pos]).map_err(|_| {
                    MsError::InvalidInput(format!("negative ANTENNA1 {}", ant1s[pos]))
                })?;
                let ant2 = usize::try_from(ant2s[pos]).map_err(|_| {
                    MsError::InvalidInput(format!("negative ANTENNA2 {}", ant2s[pos]))
                })?;
                let need_rebuild = !matches!(
                    &proj_cache,
                    Some((cached_t, cached_f, _)) if *cached_t == time_bits && *cached_f == fid
                );
                if need_rebuild {
                    let dir = resolve_row_direction(&engine, &polynomials, options, fid, time_s)?;
                    let proj = engine
                        .integration_uvw_projection_for_direction(time_s, &dir, target_ref)?;
                    proj_cache = Some((time_bits, fid, proj));
                }
                proj_cache
                    .as_ref()
                    .expect("populated projection cache")
                    .2
                    .baseline_uvw(ant1, ant2)?
            };
            let cell = ArrayD::from_shape_vec(IxDyn(&[3]), uvw.to_vec())
                .map_err(|error| MsError::InvalidInput(error.to_string()))?;
            new_uvws.push(ArrayValue::Float64(cell));
        }

        let batch_len = target_rows.len();
        let write_plan = MeasurementSetWritePlan::selected_row_mutation(
            target_rows.clone(),
            vec![MeasurementSetWriteColumnPlan {
                name: "UVW".to_string(),
                bytes_per_row: 3 * size_of::<f64>(),
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources::from_system_memory(1)
                .map_err(|error| MsError::InvalidInput(error.to_string()))?,
        )
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;

        MeasurementSetWriteSession::mutate_selected_rows_with_lock(
            &mut ms,
            write_plan,
            lock,
            |session, measurement_set| {
                session.write_mutation_batch(
                    measurement_set,
                    MeasurementSetMutationBatch {
                        row_indices: target_rows,
                        columns: vec![MeasurementSetMutationColumnBatch {
                            name: "UVW".to_string(),
                            values: MeasurementSetMutationColumnValues::Arrays(new_uvws),
                        }],
                    },
                )
            },
        )
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;

        updated_rows += batch_len;
    }

    if all_fields_selected && current_uvw_ref != target_ref {
        update_uvw_measinfo_ref(ms_path, lock, target_ref)?;
    }
    Ok(updated_rows)
}

fn resolve_target_and_uvw_ref(
    ms: &MeasurementSet,
    options: &RecalculateUvwOptions,
    all_fields_selected: bool,
) -> MsResult<(DirectionRef, DirectionRef)> {
    let field = ms.field()?;
    let field_table = field.table();
    let meas = TableMeasDesc::reconstruct(field_table, "PHASE_DIR");
    let is_var_ref = matches!(
        meas.as_ref().map(TableMeasDesc::ref_desc),
        Some(MeasRefDesc::VariableInt { .. } | MeasRefDesc::VariableString { .. })
    );
    let default_target = match meas.as_ref().map(TableMeasDesc::ref_desc) {
        Some(MeasRefDesc::Fixed { refer }) => refer.parse::<DirectionRef>()?,
        _ => DirectionRef::J2000,
    };
    let target_ref = options.target_ref.unwrap_or(default_target);
    let current_uvw_ref = resolve_direction_reference(ms.main_table(), "MAIN", "UVW", 0)
        .unwrap_or(DirectionRef::J2000);
    if options.update_field_directions
        && !is_var_ref
        && !all_fields_selected
        && target_ref != default_target
    {
        return Err(MsError::InvalidInput(
            "The reference frame must either be changed for all fields or not at all".to_string(),
        ));
    }
    Ok((target_ref, current_uvw_ref))
}

enum FieldColumnRefPlan {
    Fixed(DirectionRef),
    VariableInt {
        ref_column: String,
        tab_ref_types: Vec<String>,
        tab_ref_codes: Vec<i32>,
    },
    VariableString {
        ref_column: String,
    },
    ImplicitJ2000,
}

fn inspect_field_column_plans(
    field_table: &Table,
    all_fields_selected: bool,
    target_ref: DirectionRef,
) -> MsResult<Vec<(&'static str, FieldColumnRefPlan)>> {
    let mut plans = Vec::new();
    for col in FIELD_DIRECTION_COLUMNS {
        if !field_table
            .schema()
            .is_some_and(|schema| schema.contains_column(col))
        {
            continue;
        }
        let plan = match TableMeasDesc::reconstruct(field_table, col).map(|d| d.ref_desc().clone())
        {
            Some(MeasRefDesc::Fixed { refer }) => {
                let parsed = refer.parse::<DirectionRef>()?;
                if !all_fields_selected && parsed != target_ref {
                    return Err(MsError::InvalidInput(
                        "The reference frame must either be changed for all fields or not at all"
                            .to_string(),
                    ));
                }
                FieldColumnRefPlan::Fixed(parsed)
            }
            Some(MeasRefDesc::VariableInt {
                ref_column,
                tab_ref_types,
                tab_ref_codes,
            }) => FieldColumnRefPlan::VariableInt {
                ref_column,
                tab_ref_types,
                tab_ref_codes,
            },
            Some(MeasRefDesc::VariableString { ref_column }) => {
                FieldColumnRefPlan::VariableString { ref_column }
            }
            None => FieldColumnRefPlan::ImplicitJ2000,
        };
        plans.push((col, plan));
    }
    Ok(plans)
}

fn ensure_var_int_code(
    field_table: &mut Table,
    col: &str,
    tab_ref_types: &mut Vec<String>,
    tab_ref_codes: &mut Vec<i32>,
    target_ref: DirectionRef,
    keywords_changed: &mut bool,
) -> MsResult<i32> {
    if let Some(pos) = tab_ref_types
        .iter()
        .position(|name| name.eq_ignore_ascii_case(target_ref.as_str()))
        && let Some(&code) = tab_ref_codes.get(pos)
    {
        return Ok(code);
    }
    let code = if !tab_ref_codes.contains(&target_ref.casacore_code()) {
        target_ref.casacore_code()
    } else {
        tab_ref_codes
            .iter()
            .copied()
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| MsError::InvalidInput("TabRefCodes overflow".to_string()))?
    };
    tab_ref_types.push(target_ref.as_str().to_string());
    tab_ref_codes.push(code);
    if let Some(mut keywords) = field_table.column_keywords(col).cloned()
        && let Some(Value::Record(mut record)) = keywords.get("MEASINFO").cloned()
    {
        let types_arr =
            ArrayD::from_shape_vec(IxDyn(&[tab_ref_types.len()]), tab_ref_types.clone())
                .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let codes_arr =
            ArrayD::from_shape_vec(IxDyn(&[tab_ref_codes.len()]), tab_ref_codes.clone())
                .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        record.upsert("TabRefTypes", Value::Array(ArrayValue::String(types_arr)));
        record.upsert("TabRefCodes", Value::Array(ArrayValue::Int32(codes_arr)));
        keywords.upsert("MEASINFO", Value::Record(record));
        field_table.set_column_keywords(col, keywords);
        *keywords_changed = true;
    }
    Ok(code)
}

fn update_field_direction_frame(
    ms: &MeasurementSet,
    selected_fields: &BTreeSet<i32>,
    all_fields_selected: bool,
    target_ref: DirectionRef,
    shared_measures: &mut Option<Arc<dyn MeasuresProvider>>,
) -> MsResult<()> {
    let field_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Field)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("FIELD".into()))?;
    let mut lock = TableWriteLock::acquire_to_reread(&field_path, 0)?;
    let mut field_table = lock.open_table(TableOptions::new(&field_path))?;
    let mut plans = inspect_field_column_plans(&field_table, all_fields_selected, target_ref)?;
    if plans.iter().all(|(_, plan)| {
        matches!(plan, FieldColumnRefPlan::Fixed(refer) if *refer == target_ref)
            || matches!(plan, FieldColumnRefPlan::ImplicitJ2000 if target_ref == DirectionRef::J2000)
    }) {
        lock.release()?;
        return Ok(());
    }

    let measures = match shared_measures {
        Some(existing) => Arc::clone(existing),
        None => {
            let opened = crate::open_measures_runtime()?;
            *shared_measures = Some(Arc::clone(&opened));
            opened
        }
    };
    let engine = MsCalEngine::for_calibration_with_measures(ms, Arc::clone(&measures))?;
    let field_time_ref = detect_epoch_reference(&field_table, "TIME", EpochRef::UTC);
    let field_rows = field_table.row_count();
    let mut modified_rows = Vec::new();
    let mut touched_cols: BTreeSet<String> = BTreeSet::new();
    let mut keywords_changed = false;

    for row in 0..field_rows {
        if !all_fields_selected && !selected_fields.contains(&(row as i32)) {
            continue;
        }
        let time_s = match field_table.cell_accessor(row, "TIME")?.scalar()? {
            ScalarValue::Float64(v) => *v,
            _ => 0.0,
        };
        ensure_finite_time(time_s)?;
        let field_epoch = MEpoch::from_mjd_seconds(time_s, field_time_ref);
        let row_moves = engine.field_moves(row);
        let mut row_modified = false;

        for (col, plan) in &mut plans {
            let cur_ref = resolve_direction_reference(&field_table, "FIELD", col, row)?;
            if cur_ref == target_ref {
                continue;
            }
            let ArrayValue::Float64(mut arr) =
                field_table.cell_accessor(row, col)?.array()?.clone()
            else {
                continue;
            };
            let shape = arr.shape();
            if shape.len() != 2 || shape[0] != 2 || shape[1] == 0 {
                continue;
            }
            let has_nonzero_poly =
                (1..shape[1]).any(|term| arr[[0, term]] != 0.0 || arr[[1, term]] != 0.0);
            if has_nonzero_poly {
                return Err(MsError::InvalidInput(format!(
                    "cannot convert non-zero FIELD.{col} polynomial terms across reference frames (row {row})"
                )));
            }
            if row_moves {
                if arr[[0, 0]] != 0.0 || arr[[1, 0]] != 0.0 {
                    return Err(MsError::InvalidInput(format!(
                        "cannot convert non-zero ephemeris offset in FIELD.{col} row {row} across reference frames"
                    )));
                }
            } else {
                let dir = MDirection::from_angles(arr[[0, 0]], arr[[1, 0]], cur_ref);
                let frame = MeasFrame::new()
                    .with_epoch(field_epoch.clone())
                    .with_position(engine.observatory_position().clone())
                    .with_measures(Arc::clone(&measures));
                let converted = dir.convert_to(target_ref, &frame)?;
                let (lon, lat) = converted.as_angles();
                arr[[0, 0]] = lon;
                arr[[1, 0]] = lat;
                field_table
                    .cell_accessor_mut(row, col)?
                    .set(Value::Array(ArrayValue::Float64(arr)))?;
                touched_cols.insert((*col).to_string());
                row_modified = true;
            }
            match plan {
                FieldColumnRefPlan::VariableInt {
                    ref_column,
                    tab_ref_types,
                    tab_ref_codes,
                } => {
                    let code = ensure_var_int_code(
                        &mut field_table,
                        col,
                        tab_ref_types,
                        tab_ref_codes,
                        target_ref,
                        &mut keywords_changed,
                    )?;
                    field_table
                        .cell_accessor_mut(row, ref_column)?
                        .set(Value::Scalar(ScalarValue::Int32(code)))?;
                    touched_cols.insert(ref_column.clone());
                    row_modified = true;
                }
                FieldColumnRefPlan::VariableString { ref_column } => {
                    field_table
                        .cell_accessor_mut(row, ref_column)?
                        .set(Value::Scalar(ScalarValue::String(
                            target_ref.as_str().to_string(),
                        )))?;
                    touched_cols.insert(ref_column.clone());
                    row_modified = true;
                }
                FieldColumnRefPlan::Fixed(_) | FieldColumnRefPlan::ImplicitJ2000 => {}
            }
        }
        if row_modified {
            modified_rows.push(row);
        }
    }

    if all_fields_selected {
        for (col, plan) in &plans {
            if let FieldColumnRefPlan::Fixed(refer) = plan
                && *refer != target_ref
                && let Some(mut keywords) = field_table.column_keywords(col).cloned()
                && let Some(Value::Record(mut record)) = keywords.get("MEASINFO").cloned()
            {
                record.upsert(
                    "Ref",
                    Value::Scalar(ScalarValue::String(target_ref.as_str().into())),
                );
                keywords.upsert("MEASINFO", Value::Record(record));
                field_table.set_column_keywords(*col, keywords);
                keywords_changed = true;
            }
        }
    }

    if keywords_changed {
        lock.record_write();
        field_table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(crate::ms::measurement_set_table_options(&field_path))?;
    } else if !modified_rows.is_empty() {
        let cols: Vec<&str> = touched_cols.iter().map(String::as_str).collect();
        lock.record_write();
        field_table
            .prepare_patch()?
            .using_write_lock(Some(&lock))
            .save_selected_rows(&cols, &modified_rows)?;
    }
    lock.release()?;
    Ok(())
}

fn update_uvw_measinfo_ref(
    ms_path: &Path,
    lock: &mut TableWriteLock,
    target_ref: DirectionRef,
) -> MsResult<()> {
    let mut main = lock.open_table(TableOptions::new(ms_path))?;
    let Some(mut keywords) = main.column_keywords("UVW").cloned() else {
        return Ok(());
    };
    let Some(Value::Record(mut record)) = keywords.get("MEASINFO").cloned() else {
        return Ok(());
    };
    record.upsert(
        "Ref",
        Value::Scalar(ScalarValue::String(target_ref.as_str().into())),
    );
    keywords.upsert("MEASINFO", Value::Record(record));
    main.set_column_keywords("UVW", keywords);
    lock.record_write();
    main.save_metadata_with_write_lock(crate::ms::measurement_set_table_options(ms_path), lock)?;
    Ok(())
}

fn read_field_polynomials(
    ms: &MeasurementSet,
    engine: &MsCalEngine,
) -> MsResult<Vec<Option<FieldDirectionPolynomial>>> {
    let field = ms.field()?;
    (0..field.row_count())
        .map(|row| {
            if engine.field_moves(row) {
                Ok(None)
            } else {
                field.phase_direction_polynomial(row)
            }
        })
        .collect()
}

fn resolve_row_direction(
    engine: &MsCalEngine,
    polynomials: &[Option<FieldDirectionPolynomial>],
    options: &RecalculateUvwOptions,
    field_id: usize,
    time_mjd_sec: f64,
) -> MsResult<MDirection> {
    if let Some(dir) = options.field_direction_overrides.get(&field_id) {
        return Ok(dir.clone());
    }
    if engine.field_moves(field_id) {
        return engine.observation_direction_j2000(time_mjd_sec, field_id);
    }
    if let Some(Some(poly)) = polynomials.get(field_id) {
        return Ok(poly.at_seconds(time_mjd_sec).direction);
    }
    engine.field_raw_direction(field_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema;
    use crate::test_helpers::{default_value, default_value_for_def};
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_measures::table_measures::MeasureType;
    use casa_tables::ColumnSchema;
    use ndarray::ShapeBuilder;

    fn create_test_ms_on_disk(dir: &Path, uvw_ref: &str, add_main_row: bool) -> std::path::PathBuf {
        let ms_path = dir.join("recalc.ms");
        let mut ms = MeasurementSet::create(&ms_path, MeasurementSetBuilder::new()).unwrap();
        {
            let mut ant = ms.antenna_mut().unwrap();
            ant.add_antenna(
                "VLA01",
                "N01",
                "GROUND-BASED",
                "ALT-AZ",
                [-1_601_185.4, -5_041_977.5, 3_554_875.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
            ant.add_antenna(
                "VLA02",
                "N02",
                "GROUND-BASED",
                "ALT-AZ",
                [-1_601_085.4, -5_041_827.5, 3_554_925.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        }
        {
            let phase_dir = ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), vec![0.5, 0.8]).unwrap(),
            );
            let fields: Vec<RecordField> = schema::field::REQUIRED_COLUMNS
                .iter()
                .map(|c| match c.name {
                    "NAME" => {
                        RecordField::new(c.name, Value::Scalar(ScalarValue::String("F0".into())))
                    }
                    "TIME" => RecordField::new(
                        c.name,
                        Value::Scalar(ScalarValue::Float64(59_000.5 * 86_400.0)),
                    ),
                    "PHASE_DIR" | "DELAY_DIR" | "REFERENCE_DIR" => {
                        RecordField::new(c.name, Value::Array(phase_dir.clone()))
                    }
                    _ => RecordField::new(c.name, default_value_for_def(c)),
                })
                .collect();
            ms.subtable_mut(SubtableId::Field)
                .unwrap()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        if add_main_row {
            let schema = ms.main_table().schema().unwrap().clone();
            let row_fields: Vec<RecordField> = schema
                .columns()
                .iter()
                .map(|col| match col.name() {
                    "TIME" => RecordField::new(
                        "TIME",
                        Value::Scalar(ScalarValue::Float64(59_000.5 * 86_400.0)),
                    ),
                    "FIELD_ID" => {
                        RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "ANTENNA1" => {
                        RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "ANTENNA2" => {
                        RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(1)))
                    }
                    name => RecordField::new(name, default_value(name)),
                })
                .collect();
            ms.main_table_mut()
                .add_row(RecordValue::new(row_fields))
                .unwrap();
        }
        let mut uvw_kw = ms.main_table().column_keywords("UVW").cloned().unwrap();
        if let Some(Value::Record(mut meas)) = uvw_kw.get("MEASINFO").cloned() {
            meas.upsert("Ref", Value::Scalar(ScalarValue::String(uvw_ref.into())));
            uvw_kw.upsert("MEASINFO", Value::Record(meas));
            ms.main_table_mut().set_column_keywords("UVW", uvw_kw);
        }
        ms.save().unwrap();
        ms_path
    }

    #[test]
    fn recalculate_updates_itrf_uvw_measinfo_and_rotates_non_j2000_reuse() {
        let Ok(_) = crate::open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = create_test_ms_on_disk(tmp.path(), "ITRF", true);

        // Fresh MS starts with UVW MEASINFO.Ref = ITRF; recalculating to J2000 must update Ref.
        let updated = recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::J2000),
                reuse: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(updated, 1);
        let ms_j2000 = MeasurementSet::open(&ms_path).unwrap();
        assert_eq!(
            resolve_direction_reference(ms_j2000.main_table(), "MAIN", "UVW", 0).unwrap(),
            DirectionRef::J2000
        );
        let uvw_j2000 = load_uvw_column(ms_j2000.main_table(), &[0]).unwrap()[0];
        drop(ms_j2000);

        // Recompute directly in GALACTIC, then reuse-rotate GALACTIC -> J2000.
        recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::GALACTIC),
                reuse: false,
                ..Default::default()
            },
        )
        .unwrap();
        let ms_gal = MeasurementSet::open(&ms_path).unwrap();
        assert_eq!(
            resolve_direction_reference(ms_gal.main_table(), "MAIN", "UVW", 0).unwrap(),
            DirectionRef::GALACTIC
        );
        let uvw_gal = load_uvw_column(ms_gal.main_table(), &[0]).unwrap()[0];
        assert!(
            (uvw_gal[0] - uvw_j2000[0]).abs() > 1.0,
            "GALACTIC and J2000 UVWs must differ materially"
        );
        drop(ms_gal);

        recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::J2000),
                reuse: true,
                ..Default::default()
            },
        )
        .unwrap();
        let reopened = MeasurementSet::open(&ms_path).unwrap();
        assert_eq!(
            resolve_direction_reference(reopened.main_table(), "MAIN", "UVW", 0).unwrap(),
            DirectionRef::J2000
        );
        let roundtrip = load_uvw_column(reopened.main_table(), &[0]).unwrap()[0];
        for axis in 0..3 {
            assert!(
                (roundtrip[axis] - uvw_j2000[axis]).abs() < 1e-6,
                "axis {axis}: roundtrip={} expected={}",
                roundtrip[axis],
                uvw_j2000[axis]
            );
        }
    }

    #[test]
    fn recalculate_rejects_negative_field_id_and_updates_empty_main_uvw_ref() {
        let Ok(_) = crate::open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = create_test_ms_on_disk(tmp.path(), "ITRF", false);

        let err = recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                fields: Some(vec![-1]),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, MsError::InvalidInput(_)), "got {err:?}");

        let updated = recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::GALACTIC),
                update_field_directions: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(updated, 0);
        let reopened = MeasurementSet::open(&ms_path).unwrap();
        assert_eq!(
            resolve_direction_reference(reopened.main_table(), "MAIN", "UVW", 0).unwrap(),
            DirectionRef::GALACTIC
        );
        assert_eq!(
            resolve_direction_reference(reopened.field().unwrap().table(), "FIELD", "PHASE_DIR", 0)
                .unwrap(),
            DirectionRef::GALACTIC
        );
    }

    #[test]
    fn update_field_direction_frame_handles_variable_string_missing_var_int_and_nonzero_poly() {
        let Ok(_) = crate::open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = create_test_ms_on_disk(tmp.path(), "J2000", false);

        // Configure PHASE_DIR with VariableString and DELAY_DIR with restricted VariableInt.
        {
            let mut ms = MeasurementSet::open(&ms_path).unwrap();
            let field = ms.subtable_mut(SubtableId::Field).unwrap();
            field
                .add_column(
                    ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::String),
                    Some(Value::Scalar(ScalarValue::String("J2000".into()))),
                )
                .unwrap();
            TableMeasDesc::new_variable_string("PHASE_DIR", MeasureType::Direction, "PhaseDir_Ref")
                .write(field)
                .unwrap();
            field
                .add_column(
                    ColumnSchema::scalar("DelayDir_Ref", PrimitiveType::Int32),
                    Some(Value::Scalar(ScalarValue::Int32(0))),
                )
                .unwrap();
            TableMeasDesc::new_variable_int(
                "DELAY_DIR",
                MeasureType::Direction,
                "DelayDir_Ref",
                vec!["J2000".into()],
                vec![0],
            )
            .unwrap()
            .write(field)
            .unwrap();
            ms.save().unwrap();
        }

        recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::GALACTIC),
                update_field_directions: true,
                ..Default::default()
            },
        )
        .unwrap();
        let reopened = MeasurementSet::open(&ms_path).unwrap();
        let ftab = reopened.field().unwrap();
        assert_eq!(
            resolve_direction_reference(ftab.table(), "FIELD", "PHASE_DIR", 0).unwrap(),
            DirectionRef::GALACTIC
        );
        assert_eq!(
            resolve_direction_reference(ftab.table(), "FIELD", "DELAY_DIR", 0).unwrap(),
            DirectionRef::GALACTIC
        );
        drop(reopened);

        // Non-zero higher-order polynomial terms must be refused rather than silently corrupted.
        {
            let mut ms = MeasurementSet::open(&ms_path).unwrap();
            let mut field = ms.field_mut().unwrap();
            field.set_i32(0, "NUM_POLY", 1).unwrap();
            let poly = ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![0.5, 0.8, 1e-6, -2e-6]).unwrap(),
            );
            field.set_array(0, "PHASE_DIR", poly).unwrap();
            ms.save().unwrap();
        }
        let err = recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::J2000),
                update_field_directions: true,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, MsError::InvalidInput(_)), "got {err:?}");
    }

    #[test]
    fn update_field_direction_frame_uses_field_time_reference_not_main_time_reference() {
        use super::super::raw_field_phase_direction;
        use casa_core::measures::position::MPosition;
        let Ok(measures) = crate::open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = create_test_ms_on_disk(tmp.path(), "J2000", false);
        let field_time_s = 59_000.5 * 86_400.0;
        let az = 1.2_f64;
        let el = 0.7_f64;
        {
            let mut ms = MeasurementSet::open(&ms_path).unwrap();
            TableMeasDesc::new_fixed("TIME", MeasureType::Epoch, "TAI")
                .write(ms.main_table_mut())
                .unwrap();
            let field = ms.subtable_mut(SubtableId::Field).unwrap();
            TableMeasDesc::new_fixed("TIME", MeasureType::Epoch, "UTC")
                .write(field)
                .unwrap();
            TableMeasDesc::new_fixed("PHASE_DIR", MeasureType::Direction, "AZEL")
                .write(field)
                .unwrap();
            let azel_arr = ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), vec![az, el]).unwrap(),
            );
            field
                .cell_accessor_mut(0, "PHASE_DIR")
                .unwrap()
                .set(Value::Array(azel_arr))
                .unwrap();
            ms.save().unwrap();
        }

        recalculate_ms_uvw(
            &ms_path,
            &RecalculateUvwOptions {
                target_ref: Some(DirectionRef::J2000),
                update_field_directions: true,
                ..Default::default()
            },
        )
        .unwrap();

        let reopened = MeasurementSet::open(&ms_path).unwrap();
        let stored = raw_field_phase_direction(&reopened, 0).unwrap();
        assert_eq!(stored.refer(), DirectionRef::J2000);
        let obs = MPosition::new_itrf(-1_601_185.4, -5_041_977.5, 3_554_875.9);
        let expected_utc = MDirection::from_angles(az, el, DirectionRef::AZEL)
            .convert_to(
                DirectionRef::J2000,
                &MeasFrame::new()
                    .with_epoch(MEpoch::from_mjd_seconds(field_time_s, EpochRef::UTC))
                    .with_position(obs.clone())
                    .with_measures(Arc::clone(&measures)),
            )
            .unwrap();
        let wrong_tai = MDirection::from_angles(az, el, DirectionRef::AZEL)
            .convert_to(
                DirectionRef::J2000,
                &MeasFrame::new()
                    .with_epoch(MEpoch::from_mjd_seconds(field_time_s, EpochRef::TAI))
                    .with_position(obs)
                    .with_measures(measures),
            )
            .unwrap();
        let (ra_got, dec_got) = stored.as_angles();
        let (ra_utc, dec_utc) = expected_utc.as_angles();
        let (ra_tai, _) = wrong_tai.as_angles();
        assert!((ra_got - ra_utc).abs() < 1e-11 && (dec_got - dec_utc).abs() < 1e-11);
        assert!(
            (ra_got - ra_tai).abs() > 1e-3,
            "must match UTC FIELD.TIME rather than TAI MAIN.TIME"
        );
    }
}
