// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared visibility phase-center shifting and UVW geometry routines
//! for [`phaseshift`] and [`fixvis`].

use std::collections::BTreeMap;
use std::f64::consts::{PI, TAU};
use std::path::Path;

use casa_core::cancellation::Cancellation;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::{ArrayValue, Complex32, Complex64, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_ms::derived::engine::{MsCalEngine, UvwRotation, raw_field_phase_direction};
use casa_ms::derived::parse_phase_direction;
use casa_ms::subtables::{FieldDirectionPolynomial, SubTable};
use casa_ms::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, MsError, SubtableId,
    VisibilityWriteDestination, maximum_visibility_cell_elements, open_staged_subtable_for_write,
};
use casa_tables::{Table, TableOptions};
use ndarray::{ArrayD, Ix2, IxDyn, s};

use super::{MsTransformError, data_description_spw_map, scalar_f64, scalar_i32};

pub mod fixvis;
pub mod phaseshift;

pub use fixvis::{FixVisOptions, fix_vis};
pub use phaseshift::{PhaseCenterTarget, PhaseShiftOptions, phase_shift};

const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PhaseShiftConvention {
    /// `PhaseShiftingTVI` (`phaseshift`): wraps `UVWMachine(source, target)` with
    /// negated `(U, V)` baseline signs and `-2*pi * path_m / c`.
    PhaseShiftingTvi,
    /// `FixVis::rotateUVW` (`fixvis`): drives `UVWMachine(target, source)` directly
    /// on `(U, V, W)` with `+2*pi * path_m / c`.
    FixVis,
}

#[derive(Debug, Clone)]
pub(super) struct FieldShiftSpec {
    pub(super) target_direction: MDirection,
    /// Raw parsed `(lon, lat)` radians before Cartesian conversion, preserved
    /// when no cross-frame transformation is required (`test_keepsMMS` 1-ULP parity).
    pub(super) parsed_angles: Option<(f64, f64)>,
    /// When `Some(new_ref)`, update the field's reference code (used by `fixvis`).
    /// When `None`, convert `target_direction` into the field's existing reference frame (used by `phaseshift`).
    pub(super) override_ref: Option<DirectionRef>,
}

/// Shift `FIELD.PHASE_DIR`, `MAIN.UVW`, and the requested complex visibility columns
/// (`target_vis_cols`) in place on the MeasurementSet at `ms_path`.
pub(super) fn apply_phase_shift_to_ms(
    ms_path: &Path,
    field_targets: &BTreeMap<i32, FieldShiftSpec>,
    target_uvw_ref: Option<DirectionRef>,
    target_vis_cols: &[String],
    all_fields_selected: bool,
    convention: PhaseShiftConvention,
    cancel: Option<&Cancellation>,
) -> Result<usize, MsTransformError> {
    if field_targets.is_empty() {
        return Ok(0);
    }

    let old_directions = read_old_field_directions(ms_path)?;
    update_field_subtable(ms_path, field_targets, all_fields_selected)?;

    let mut ms =
        MeasurementSet::open(ms_path).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: ms_path.display().to_string(),
            source,
        })?;
    let total_rows = ms.row_count();
    if total_rows == 0 {
        return Ok(0);
    }

    let main_uvw_ref = resolve_uvw_ref(&ms)?;
    let uvw_ref = target_uvw_ref.unwrap_or(main_uvw_ref);
    let ddid_to_spw = data_description_spw_map(&ms)?;
    let spw_freqs = read_spw_frequencies(&ms)?;
    let engine =
        MsCalEngine::for_calibration(&ms).map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let polynomials = read_field_polynomials(&ms, &engine)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    let main = ms.main_table();
    let row_fields = read_i32_col(main, "FIELD_ID", ms_path)?;
    let row_times = read_f64_col(main, "TIME", ms_path)?;
    let row_ddids = read_i32_col(main, "DATA_DESC_ID", ms_path)?;

    let target_rows: Vec<usize> = (0..total_rows)
        .filter(|&row| field_targets.contains_key(&row_fields[row]))
        .collect();
    if target_rows.is_empty() {
        return Ok(0);
    }

    let present_vis_cols: Vec<String> = target_vis_cols
        .iter()
        .filter(|name| {
            ms.main_table()
                .schema()
                .is_some_and(|schema| schema.contains_column(name))
        })
        .cloned()
        .collect();

    let elements = maximum_visibility_cell_elements(&ms).map_err(|e| write_err(ms_path, e))?;
    let destinations: Vec<VisibilityWriteDestination<'_>> = present_vis_cols
        .iter()
        .map(|name| VisibilityWriteDestination::new(ms.main_table(), name))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| write_err(ms_path, e))?;

    let mut col_plans: Vec<MeasurementSetWriteColumnPlan> = vec![MeasurementSetWriteColumnPlan {
        name: "UVW".to_owned(),
        bytes_per_row: 3 * size_of::<f64>(),
        mode: MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    }];
    for dest in &destinations {
        col_plans.extend(dest.plans(elements, false));
    }

    let resources =
        MeasurementSetWriteResources::from_system_memory(1).map_err(|e| write_err(ms_path, e))?;
    let plan =
        MeasurementSetWritePlan::selected_row_mutation(target_rows.clone(), col_plans, resources)
            .map_err(|e| write_err(ms_path, e))?;

    let mut rot_cache: Option<(u64, i32, MDirection, MDirection, UvwRotation)> = None;
    let shifted_count = target_rows.len();

    MeasurementSetWriteSession::mutate_selected_rows(
        &mut ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                if cancel.is_some_and(Cancellation::is_cancelled) {
                    return Err(MsError::Interrupted);
                }
                let rows = session.next_mutation_rows().map_err(as_ms_err)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let table = ms.main_table();
                let mut uvw_cells = read_array_cells(table, "UVW", &rows, ms_path)
                    .map_err(as_ms_err)?;
                let mut vis_columns: Vec<Vec<ArrayValue>> = Vec::with_capacity(destinations.len());
                for dest in &destinations {
                    vis_columns.push(
                        read_array_cells(table, dest.name(), &rows, ms_path)
                            .map_err(as_ms_err)?,
                    );
                }

                for (slot, &row) in rows.iter().enumerate() {
                    let field_id = row_fields[row];
                    let time_s = row_times[row];
                    let ddid = row_ddids[row];
                    let spw_id = ddid_to_spw.get(&ddid).copied().unwrap_or(ddid);
                    let freqs = spw_freqs.get(&spw_id).map(Vec::as_slice).unwrap_or(&[]);

                    let time_bits = time_s.to_bits();
                    let need_rot = !matches!(
                        &rot_cache,
                        Some((cached_t, cached_f, ..)) if *cached_t == time_bits && *cached_f == field_id
                    );
                    if need_rot {
                        let fid_usize = usize::try_from(field_id).map_err(|_| {
                            MsError::InvalidInput(format!("negative FIELD_ID {field_id}"))
                        })?;
                        let old_dir = if let Some(Some(poly)) = polynomials.get(fid_usize) {
                            poly.at_seconds(time_s).direction
                        } else if let Some(ephem) = engine.ephemeris_phase_direction(fid_usize, time_s)? {
                            ephem
                        } else {
                            old_directions
                                .get(fid_usize)
                                .cloned()
                                .ok_or_else(|| MsError::InvalidInput(format!("missing FIELD {field_id}")))?
                        };
                        let new_dir = &field_targets[&field_id].target_direction;
                        let old_in_uvw = engine.convert_direction(time_s, &old_dir, uvw_ref)?;
                        let new_in_uvw = engine.convert_direction(time_s, new_dir, uvw_ref)?;
                        let rot = match convention {
                            PhaseShiftConvention::PhaseShiftingTvi => {
                                UvwRotation::new(&old_in_uvw, &new_in_uvw)
                            }
                            PhaseShiftConvention::FixVis => {
                                UvwRotation::new(&new_in_uvw, &old_in_uvw)
                            }
                        };
                        rot_cache = Some((time_bits, field_id, old_dir, new_dir.clone(), rot));
                    }
                    let (_, _, old_dir, _, rot) = rot_cache.as_ref().expect("populated rotation");

                    let old_uvw = extract_uvw(&uvw_cells[slot])?;
                    let (new_uvw, factor_scale) = match convention {
                        PhaseShiftConvention::PhaseShiftingTvi => {
                            let ([ru, rv, rw], path_m) =
                                rot.apply([-old_uvw[0], -old_uvw[1], old_uvw[2]]);
                            ([-ru, -rv, rw], -TAU * path_m / SPEED_OF_LIGHT_M_S)
                        }
                        PhaseShiftConvention::FixVis => {
                            let uvw_in_target = if main_uvw_ref == uvw_ref {
                                old_uvw
                            } else {
                                engine
                                    .uvw_frame_rotation(time_s, old_dir, main_uvw_ref, uvw_ref)?
                                    .apply(old_uvw)
                            };
                            let (rotated, path_m) = rot.apply(uvw_in_target);
                            (rotated, -TAU * path_m / SPEED_OF_LIGHT_M_S)
                        }
                    };
                    uvw_cells[slot] = ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), new_uvw.to_vec())
                            .map_err(|e| MsError::InvalidInput(e.to_string()))?,
                    );

                    if factor_scale != 0.0 && !freqs.is_empty() {
                        for col_cells in &mut vis_columns {
                            shift_visibility_cell(&mut col_cells[slot], freqs, factor_scale)?;
                        }
                    }
                }

                let mut columns: Vec<MeasurementSetMutationColumnBatch> =
                    vec![MeasurementSetMutationColumnBatch {
                        name: "UVW".to_owned(),
                        values: MeasurementSetMutationColumnValues::Arrays(uvw_cells),
                    }];
                for (dest, col_cells) in destinations.iter().zip(vis_columns) {
                    columns.extend(dest.batch(table, &rows, col_cells, None)?);
                }
                session
                    .write_mutation_batch(ms, MeasurementSetMutationBatch { row_indices: rows, columns })
                    .map_err(as_ms_err)?;
            }
            Ok(())
        },
    )
    .map_err(|e| write_err(ms_path, e))?;

    if main_uvw_ref != uvw_ref && all_fields_selected {
        update_uvw_measinfo_ref(ms_path, uvw_ref)?;
    }

    Ok(shifted_count)
}

pub(super) fn read_field_ref_frames(
    ms: &MeasurementSet,
) -> Result<(Vec<DirectionRef>, bool), MsTransformError> {
    let field = ms
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let field_table = field.table();
    let nrows = field.row_count();
    let meas = TableMeasDesc::reconstruct(field_table, "PHASE_DIR");
    match meas.as_ref().map(TableMeasDesc::ref_desc) {
        Some(MeasRefDesc::Fixed { refer }) => {
            let parsed = refer
                .parse::<DirectionRef>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            Ok((vec![parsed; nrows], false))
        }
        Some(MeasRefDesc::VariableInt {
            ref_column,
            tab_ref_types,
            tab_ref_codes,
        }) => {
            let codes = read_i32_col(field_table, ref_column, ms.path().unwrap_or(Path::new("")))?;
            let mut frames = Vec::with_capacity(nrows);
            for code in codes {
                let idx = tab_ref_codes
                    .iter()
                    .position(|&c| c == code)
                    .ok_or_else(|| {
                        MsTransformError::Spectrum(format!(
                            "Invalid refcode in FIELD column {ref_column}: {code}"
                        ))
                    })?;
                let parsed = tab_ref_types[idx]
                    .parse::<DirectionRef>()
                    .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
                frames.push(parsed);
            }
            Ok((frames, true))
        }
        _ => Ok((vec![DirectionRef::J2000; nrows], false)),
    }
}

pub(super) fn parse_direction_string(text: &str) -> Result<MDirection, MsTransformError> {
    parse_phase_direction(text.trim()).ok_or_else(|| {
        MsTransformError::Spectrum(format!(
            "measures.direction() failed for phasecenter string: {text}"
        ))
    })
}

pub(super) fn parse_direction_with_angles(
    text: &str,
) -> Result<(MDirection, Option<(f64, f64)>), MsTransformError> {
    let dir = parse_direction_string(text)?;
    let parts: Vec<&str> = text.split_whitespace().collect();
    let rad = casa_core::quanta::Unit::new("rad").expect("rad");
    let angles = match parts.as_slice() {
        [lon, lat] | [_, lon, lat] => {
            let l = casa_core::quanta::Quantity::read(lon)
                .ok()
                .and_then(|q| q.get_value_in(&rad).ok());
            let b = casa_core::quanta::Quantity::read(lat)
                .ok()
                .and_then(|q| q.get_value_in(&rad).ok());
            l.zip(b)
        }
        _ => None,
    };
    Ok((dir, angles))
}

fn read_old_field_directions(ms_path: &Path) -> Result<Vec<MDirection>, MsTransformError> {
    let ms =
        MeasurementSet::open(ms_path).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: ms_path.display().to_string(),
            source,
        })?;
    let field = ms
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let count = field.row_count();
    (0..count)
        .map(|fid| {
            raw_field_phase_direction(&ms, fid)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))
        })
        .collect()
}

pub(super) fn update_field_subtable(
    ms_path: &Path,
    targets: &BTreeMap<i32, FieldShiftSpec>,
    all_fields_selected: bool,
) -> Result<(), MsTransformError> {
    let ms =
        MeasurementSet::open(ms_path).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: ms_path.display().to_string(),
            source,
        })?;
    let (field_frames, is_var_ref) = read_field_ref_frames(&ms)?;
    let engine =
        MsCalEngine::for_calibration(&ms).map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let field = ms
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let num_fields = field.row_count();
    let old_ra_values: Vec<f64> = (0..num_fields)
        .map(|fid| {
            raw_field_phase_direction(&ms, fid)
                .map(|d| d.as_angles().0)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))
        })
        .collect::<Result<_, _>>()?;
    let field_times: Vec<f64> = (0..num_fields)
        .map(|fid| {
            field
                .time(fid)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))
        })
        .collect::<Result<_, _>>()?;
    drop(ms);

    let field_path = ms_path.join(SubtableId::Field.name());
    let mut field_table = open_staged_subtable_for_write(&field_path)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let all_field_rows: Vec<usize> = (0..num_fields).collect();
    let mut pcol = field_table
        .column_accessor("PHASE_DIR")
        .and_then(|c| c.array_cells_owned(&all_field_rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    let mut new_var_codes: Option<Vec<i32>> = if is_var_ref {
        Some(read_i32_col(&field_table, "PhaseDir_Ref", &field_path)?)
    } else {
        None
    };
    let mut fixed_new_ref: Option<DirectionRef> = None;

    let kwds_measinfo = field_table
        .column_keywords("PHASE_DIR")
        .and_then(|k| k.get("MEASINFO"))
        .and_then(|v| match v {
            Value::Record(r) => Some(r.clone()),
            _ => None,
        });

    for (&fid, spec) in targets {
        let idx = usize::try_from(fid)
            .map_err(|_| MsTransformError::Spectrum(format!("invalid field ID {fid}")))?;
        if idx >= num_fields {
            return Err(MsTransformError::Spectrum(format!(
                "field ID {fid} out of range (max {})",
                num_fields.saturating_sub(1)
            )));
        }
        let target_frame = spec.override_ref.unwrap_or(field_frames[idx]);
        let (mut ra, dec) = if target_frame == spec.target_direction.refer()
            && let Some(raw) = spec.parsed_angles
        {
            if spec.override_ref.is_none() {
                let [x, y, _] = spec.target_direction.cosines();
                (y.atan2(x), raw.1)
            } else {
                raw
            }
        } else {
            let converted = engine
                .convert_direction(field_times[idx], &spec.target_direction, target_frame)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            let (ra_anp, dec) = converted.as_angles();
            if spec.override_ref.is_none() {
                let [x, y, _] = converted.cosines();
                (y.atan2(x), dec)
            } else {
                (ra_anp, dec)
            }
        };
        if spec.override_ref.is_some() {
            if old_ra_values[idx] >= PI {
                while ra < 0.0 {
                    ra += TAU;
                }
            }
        } else {
            while ra > PI {
                ra -= TAU;
            }
            while ra <= -PI {
                ra += TAU;
            }
        }
        let Some(Some(ArrayValue::Float64(arr))) = pcol.get_mut(idx) else {
            return Err(MsTransformError::Spectrum(format!(
                "missing PHASE_DIR cell for field {fid}"
            )));
        };
        let mut view = arr
            .view_mut()
            .into_dimensionality::<Ix2>()
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        view[[0, 0]] = ra;
        view[[1, 0]] = dec;

        if let Some(new_ref) = spec.override_ref {
            if is_var_ref {
                if let (Some(codes), Some(measinfo)) =
                    (new_var_codes.as_mut(), kwds_measinfo.as_ref())
                {
                    let tab_types = extract_string_array(measinfo.get("TabRefTypes"))?;
                    let tab_codes = extract_int_array(measinfo.get("TabRefCodes"))?;
                    let ref_name = format!("{new_ref}");
                    let pos = tab_types
                        .iter()
                        .position(|t| t == &ref_name)
                        .ok_or_else(|| {
                            MsTransformError::Spectrum(format!(
                                "Reference frame {ref_name} not present in variable TabRefTypes"
                            ))
                        })?;
                    codes[idx] = tab_codes[pos];
                }
            } else if all_fields_selected {
                fixed_new_ref = Some(new_ref);
            }
        }
    }

    {
        let mut writer = field_table
            .row_accessor_mut()
            .prepare(&["PHASE_DIR"])
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let slot = writer.column_index("PHASE_DIR").expect("PHASE_DIR");
        for &fid in targets.keys() {
            let idx = fid as usize;
            if let Some(cell) = pcol[idx].take() {
                writer
                    .seek(idx)
                    .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
                writer
                    .set_value_at(slot, Value::Array(cell))
                    .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            }
        }
        writer
            .flush()
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    }
    field_table
        .prepare_write()
        .save_selected_columns(&["PHASE_DIR"])
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    if let Some(codes) = new_var_codes {
        let mut writer = field_table
            .row_accessor_mut()
            .prepare(&["PhaseDir_Ref"])
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let slot = writer.column_index("PhaseDir_Ref").expect("PhaseDir_Ref");
        for (idx, code) in codes.into_iter().enumerate() {
            writer
                .seek(idx)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            writer
                .set_value_at(slot, Value::Scalar(ScalarValue::Int32(code)))
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        }
        writer
            .flush()
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        field_table
            .prepare_write()
            .save_selected_columns(&["PhaseDir_Ref"])
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    } else if let Some(new_ref) = fixed_new_ref
        && let Some(mut kwds) = field_table.column_keywords("PHASE_DIR").cloned()
        && let Some(Value::Record(mut measinfo)) = kwds.get("MEASINFO").cloned()
    {
        measinfo.upsert(
            "Ref",
            Value::Scalar(ScalarValue::String(format!("{new_ref}"))),
        );
        kwds.upsert("MEASINFO", Value::Record(measinfo));
        field_table.set_column_keywords("PHASE_DIR", kwds);
        field_table
            .save_metadata_only(TableOptions::new(&field_path))
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    }
    Ok(())
}

fn update_uvw_measinfo_ref(ms_path: &Path, uvw_ref: DirectionRef) -> Result<(), MsTransformError> {
    let mut main = open_staged_subtable_for_write(ms_path)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    if let Some(mut kwds) = main.column_keywords("UVW").cloned()
        && let Some(Value::Record(mut measinfo)) = kwds.get("MEASINFO").cloned()
    {
        measinfo.upsert(
            "Ref",
            Value::Scalar(ScalarValue::String(format!("{uvw_ref}"))),
        );
        kwds.upsert("MEASINFO", Value::Record(measinfo));
        main.set_column_keywords("UVW", kwds);
        main.save_metadata_only(TableOptions::new(ms_path))
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    }
    Ok(())
}

fn shift_visibility_cell(
    cell: &mut ArrayValue,
    freqs_hz: &[f64],
    factor_scale: f64,
) -> Result<(), MsError> {
    match cell {
        ArrayValue::Complex32(arr) => {
            let mut view = arr
                .view_mut()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsError::InvalidInput(e.to_string()))?;
            let n_chan = view.ncols();
            if freqs_hz.len() != n_chan {
                return Err(MsError::InvalidInput(format!(
                    "SPW channel count {} disagrees with visibility channels {n_chan}",
                    freqs_hz.len()
                )));
            }
            for (chan, &freq_hz) in freqs_hz.iter().enumerate() {
                let (sin_p, cos_p) = (factor_scale * freq_hz).sin_cos();
                let rot = Complex32::new(cos_p as f32, sin_p as f32);
                let mut col = view.slice_mut(s![.., chan]);
                for val in col.iter_mut() {
                    *val *= rot;
                }
            }
            Ok(())
        }
        ArrayValue::Complex64(arr) => {
            let mut view = arr
                .view_mut()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsError::InvalidInput(e.to_string()))?;
            let n_chan = view.ncols();
            if freqs_hz.len() != n_chan {
                return Err(MsError::InvalidInput(format!(
                    "SPW channel count {} disagrees with visibility channels {n_chan}",
                    freqs_hz.len()
                )));
            }
            for (chan, &freq_hz) in freqs_hz.iter().enumerate() {
                let (sin_p, cos_p) = (factor_scale * freq_hz).sin_cos();
                let rot = Complex64::new(cos_p, sin_p);
                let mut col = view.slice_mut(s![.., chan]);
                for val in col.iter_mut() {
                    *val *= rot;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn extract_uvw(cell: &ArrayValue) -> Result<[f64; 3], MsError> {
    match cell {
        ArrayValue::Float64(arr) => {
            let slice = arr
                .as_slice()
                .filter(|s| s.len() == 3)
                .ok_or_else(|| MsError::InvalidInput("UVW cell must have 3 elements".into()))?;
            Ok([slice[0], slice[1], slice[2]])
        }
        _ => Err(MsError::InvalidInput("UVW must be Float64".into())),
    }
}

fn resolve_uvw_ref(ms: &MeasurementSet) -> Result<DirectionRef, MsTransformError> {
    let meas = TableMeasDesc::reconstruct(ms.main_table(), "UVW");
    match meas.as_ref().map(TableMeasDesc::ref_desc) {
        Some(MeasRefDesc::Fixed { refer }) => refer
            .parse::<DirectionRef>()
            .map_err(|e| MsTransformError::Spectrum(e.to_string())),
        _ => Ok(DirectionRef::J2000),
    }
}

fn read_spw_frequencies(ms: &MeasurementSet) -> Result<BTreeMap<i32, Vec<f64>>, MsTransformError> {
    let spw = ms
        .spectral_window()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut map = BTreeMap::new();
    for id in 0..spw.row_count() {
        let freqs = spw
            .chan_freq(id)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        map.insert(id as i32, freqs);
    }
    Ok(map)
}

fn read_field_polynomials(
    ms: &MeasurementSet,
    _engine: &MsCalEngine,
) -> Result<Vec<Option<FieldDirectionPolynomial>>, MsError> {
    let field = ms.field()?;
    let count = field.row_count();
    let mut polys = Vec::with_capacity(count);
    for fid in 0..count {
        polys.push(field.phase_direction_polynomial(fid)?);
    }
    Ok(polys)
}

fn extract_string_array(value: Option<&Value>) -> Result<Vec<String>, MsTransformError> {
    match value {
        Some(Value::Array(ArrayValue::String(arr))) => Ok(arr.iter().cloned().collect()),
        _ => Err(MsTransformError::Spectrum(
            "missing TabRefTypes string array in FIELD.PHASE_DIR MEASINFO".into(),
        )),
    }
}

fn extract_int_array(value: Option<&Value>) -> Result<Vec<i32>, MsTransformError> {
    match value {
        Some(Value::Array(ArrayValue::Int32(arr))) => Ok(arr.iter().copied().collect()),
        _ => Err(MsTransformError::Spectrum(
            "missing TabRefCodes int array in FIELD.PHASE_DIR MEASINFO".into(),
        )),
    }
}

fn read_i32_col(table: &Table, name: &str, path: &Path) -> Result<Vec<i32>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|col| col.scalar_cells_owned())
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: Box::new(source),
        })?
        .into_iter()
        .enumerate()
        .map(|(row, value)| scalar_i32(value.as_ref(), name, row))
        .collect()
}

fn read_f64_col(table: &Table, name: &str, path: &Path) -> Result<Vec<f64>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|col| col.scalar_cells_owned())
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: Box::new(source),
        })?
        .into_iter()
        .enumerate()
        .map(|(row, value)| scalar_f64(value.as_ref(), name, row))
        .collect()
}

fn read_array_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
    path: &Path,
) -> Result<Vec<ArrayValue>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|col| col.array_cells_owned_uncached(rows))
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: Box::new(source),
        })?
        .into_iter()
        .enumerate()
        .map(|(slot, value)| {
            value.ok_or_else(|| {
                MsTransformError::Spectrum(format!("missing {name} array at row {}", rows[slot]))
            })
        })
        .collect()
}

fn write_err(path: &Path, error: impl std::fmt::Display) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}

fn as_ms_err(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}
