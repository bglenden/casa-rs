// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared MeasurementSet UVW recalculation for `fixplanets`, `fixvis`, and `phaseshift`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_tables::{TableOptions, TableWriteLock};
use ndarray::{ArrayD, IxDyn};

use super::uvw::{IntegrationUvwProjection, UvwFrameRotation};
use super::{MsCalEngine, resolve_direction_reference};
use crate::selection::columns::{load_f64_column, load_i32_column, load_uvw_column};
use crate::subtables::{FieldDirectionPolynomial, SubTable};
use crate::write_session::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
    MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
    MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
    MeasurementSetWriteSession,
};
use crate::{MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget, SubtableId};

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
        if fid < 0 || fid as usize >= num_fields {
            return Err(MsError::InvalidIndex {
                index: fid.max(0) as usize,
                max: num_fields,
                context: "field_id".to_string(),
            });
        }
    }
    let all_fields_selected = selected_fields.len() == num_fields;

    let (target_ref, current_uvw_ref) =
        resolve_target_and_uvw_ref(&ms, options, all_fields_selected)?;
    if options.update_field_directions {
        update_field_direction_frame(
            ms_path,
            &ms,
            &selected_fields,
            all_fields_selected,
            target_ref,
        )?;
        ms = MeasurementSet::open_under_write_lock(ms_path, lock)?;
    }

    let total_rows = ms.row_count();
    if total_rows == 0 {
        return Ok(0);
    }

    let engine = MsCalEngine::for_calibration(&ms)?;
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
            let fid = usize::try_from(field_ids[pos]).map_err(|_| {
                MsError::InvalidInput(format!("negative FIELD_ID {}", field_ids[pos]))
            })?;
            let time_bits = time_s.to_bits();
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
                    let proj =
                        if let Some(override_dir) = options.field_direction_overrides.get(&fid) {
                            engine.integration_uvw_projection_for_direction(
                                time_s,
                                override_dir,
                                target_ref,
                            )?
                        } else if let Some(Some(poly)) = polynomials.get(fid) {
                            let evaluated = poly.at_seconds(time_s);
                            engine.integration_uvw_projection_for_direction(
                                time_s,
                                &evaluated.direction,
                                target_ref,
                            )?
                        } else {
                            engine.integration_uvw_projection(time_s, fid, target_ref)?
                        };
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

fn update_field_direction_frame(
    ms_path: &Path,
    ms: &MeasurementSet,
    selected_fields: &BTreeSet<i32>,
    all_fields_selected: bool,
    target_ref: DirectionRef,
) -> MsResult<()> {
    let field_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Field)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("FIELD".into()))?;
    let mut lock = TableWriteLock::acquire_to_reread(&field_path, 0)?;
    let mut field_table = lock.open_table(TableOptions::new(&field_path))?;
    let meas = TableMeasDesc::reconstruct(&field_table, "PHASE_DIR");
    let current_fixed = match meas.as_ref().map(TableMeasDesc::ref_desc) {
        Some(MeasRefDesc::Fixed { refer }) => Some(refer.parse::<DirectionRef>()?),
        _ => None,
    };
    if current_fixed == Some(target_ref) {
        lock.release()?;
        return Ok(());
    }
    let engine = MsCalEngine::for_calibration(ms)?;
    let field_rows = field_table.row_count();
    let mut modified_rows = Vec::new();
    for row in 0..field_rows {
        if !all_fields_selected && !selected_fields.contains(&(row as i32)) {
            continue;
        }
        let time_s = match field_table.cell_accessor(row, "TIME")?.scalar()? {
            ScalarValue::Float64(v) => *v,
            _ => 0.0,
        };
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            if !field_table
                .schema()
                .is_some_and(|schema| schema.contains_column(col))
            {
                continue;
            }
            let cur_ref = resolve_direction_reference(&field_table, "FIELD", col, row)?;
            if cur_ref == target_ref {
                continue;
            }
            let ArrayValue::Float64(mut arr) =
                field_table.cell_accessor(row, col)?.array()?.clone()
            else {
                continue;
            };
            let shape = arr.shape().to_vec();
            if shape.len() != 2 || shape[0] != 2 || shape[1] == 0 {
                continue;
            }
            let dir = MDirection::from_angles(arr[[0, 0]], arr[[1, 0]], cur_ref);
            let converted = engine.convert_direction(time_s, &dir, target_ref)?;
            let (lon, lat) = converted.as_angles();
            arr[[0, 0]] = lon;
            arr[[1, 0]] = lat;
            field_table
                .cell_accessor_mut(row, col)?
                .set(Value::Array(ArrayValue::Float64(arr)))?;
            if let Some(MeasRefDesc::VariableInt {
                ref_column,
                tab_ref_types,
                tab_ref_codes,
            }) = TableMeasDesc::reconstruct(&field_table, col).map(|d| d.ref_desc().clone())
                && let Some(pos) = tab_ref_types
                    .iter()
                    .position(|name| name == target_ref.as_str())
                && let Some(&code) = tab_ref_codes.get(pos)
            {
                field_table
                    .cell_accessor_mut(row, &ref_column)?
                    .set(Value::Scalar(ScalarValue::Int32(code)))?;
            }
        }
        modified_rows.push(row);
    }

    if current_fixed.is_some() && all_fields_selected {
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            if let Some(mut keywords) = field_table.column_keywords(col).cloned()
                && let Some(Value::Record(mut record)) = keywords.get("MEASINFO").cloned()
            {
                record.upsert(
                    "Ref",
                    Value::Scalar(ScalarValue::String(target_ref.as_str().into())),
                );
                keywords.upsert("MEASINFO", Value::Record(record));
                field_table.set_column_keywords(col, keywords);
            }
        }
        lock.record_write();
        field_table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(crate::ms::measurement_set_table_options(&field_path))?;
    } else if !modified_rows.is_empty() {
        let mut cols = vec!["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"];
        let mut var_cols = Vec::new();
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            if let Some(MeasRefDesc::VariableInt { ref_column, .. }) =
                TableMeasDesc::reconstruct(&field_table, col).map(|d| d.ref_desc().clone())
            {
                var_cols.push(ref_column);
            }
        }
        for c in &var_cols {
            cols.push(c.as_str());
        }
        lock.record_write();
        field_table
            .prepare_patch()?
            .using_write_lock(Some(&lock))
            .save_selected_rows(&cols, &modified_rows)?;
    }
    let _ = ms_path;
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
