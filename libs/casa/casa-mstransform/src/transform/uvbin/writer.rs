// SPDX-License-Identifier: LGPL-3.0-or-later
//! Create or additively update UV-binned MeasurementSets and `MSUVBIN` keywords.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::observation_io::creation::{Stage, msv2_array_columns, msv2_main_plan};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::{
    MeasurementSet, MeasurementSetBuilder, MeasurementSetColumnStorage,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteResources, MeasurementSetWriteSession,
    MsError, SubtableId, VisibilityWriteDestination, maximum_visibility_cell_elements,
    open_staged_subtable_for_write,
};
use casa_tables::{ColumnOverrides, Table, TableOptions};
use ndarray::{ArrayD, Ix2, IxDyn};

use super::grid::GridAccum;
use super::{GridSpec, MsUvBinOptions};
use crate::transform::MsTransformError;
use crate::transform::task_history::append_task_history;

pub(super) fn create_binned_ms(
    input: &MeasurementSet,
    options: &MsUvBinOptions,
    spec: &GridSpec,
    accum: &GridAccum,
) -> Result<(), MsTransformError> {
    if let Some(parent) = options
        .output_ms
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|e| MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: e.to_string(),
        })?;
    }
    let stage = Stage::reserve(&options.output_ms, "casa-rs-msuvbin").map_err(|e| {
        MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: e.to_string(),
        }
    })?;

    let result = (|| -> Result<(), MsTransformError> {
        let total_rows = spec.nx * spec.ny;
        let builder = MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::WeightSpectrum)
            .with_main_column(OptionalMainColumn::SigmaSpectrum);
        let shapes = BTreeMap::from([((spec.ncorr, spec.nchan), total_rows)]);
        let telescope = input
            .observation()
            .ok()
            .and_then(|obs| {
                obs.table()
                    .column_accessor("TELESCOPE_NAME")
                    .and_then(|col| col.scalar_cells_owned_for_rows(&[0]))
                    .ok()
            })
            .and_then(|cells| match cells.into_iter().next().flatten() {
                Some(ScalarValue::String(name)) if !name.is_empty() => Some(name),
                _ => None,
            })
            .unwrap_or_else(|| "UNKNOWN".to_owned());
        let arrays = msv2_array_columns(
            &shapes,
            &["DATA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"],
            &telescope,
            1,
        )
        .map_err(|e| write_err(stage.path(), e))?;
        let resources = MeasurementSetWriteResources::from_system_memory(1)
            .map_err(|e| write_err(stage.path(), e))?;
        let plan = msv2_main_plan(total_rows, arrays, resources)
            .map_err(|e| write_err(stage.path(), e))?;

        let mut overrides = ColumnOverrides::for_row_count(total_rows);
        for column in plan
            .columns()
            .iter()
            .filter(|c| c.storage_manager != MeasurementSetColumnStorage::Standard)
        {
            overrides.insert_deferred(&column.name);
        }

        let mut out_ms = MeasurementSet::create_staged(stage.path(), builder)
            .map_err(|e| write_err(stage.path(), e))?;
        let mut session = MeasurementSetWriteSession::start(stage.path(), plan.clone())
            .map_err(|e| write_err(stage.path(), e))?;

        let t_mid = if accum.min_time.is_finite() && accum.max_time.is_finite() {
            0.5 * (accum.min_time + accum.max_time)
        } else {
            0.0
        };
        let shape = [spec.ncorr, spec.nchan];
        let samples = spec.ncorr * spec.nchan;
        let mut data_buf = vec![Complex32::ZERO; samples];
        let mut flag_buf = vec![false; samples];
        let mut w_spec_buf = vec![0.0_f32; samples];
        let mut s_spec_buf = vec![0.0_f32; samples];
        let mut w_row_buf = vec![0.0_f32; spec.ncorr];
        let mut s_row_buf = vec![0.0_f32; spec.ncorr];

        for iv in 0..spec.ny {
            for iu in 0..spec.nx {
                let row = iv * spec.nx + iu;
                let mut row_all_flagged = true;
                for p in 0..spec.ncorr {
                    let mut p_w_sum = 0.0_f64;
                    let mut p_count = 0usize;
                    for c in 0..spec.nchan {
                        let cell_idx = accum.idx(row, p, c, spec.ncorr, spec.nchan);
                        let w_sum = accum.weight_sum[cell_idx];
                        let casa_idx = c * spec.ncorr + p;
                        if w_sum > 0.0 {
                            let val = accum.data_sum[cell_idx] / w_sum;
                            data_buf[casa_idx] = Complex32::new(val.re as f32, val.im as f32);
                            flag_buf[casa_idx] = false;
                            w_spec_buf[casa_idx] = w_sum as f32;
                            s_spec_buf[casa_idx] = (1.0 / w_sum.sqrt()) as f32;
                            row_all_flagged = false;
                            p_w_sum += w_sum;
                            p_count += 1;
                        } else {
                            data_buf[casa_idx] = Complex32::ZERO;
                            flag_buf[casa_idx] = true;
                            w_spec_buf[casa_idx] = 0.0;
                            s_spec_buf[casa_idx] = 0.0;
                        }
                    }
                    let mean_w = if p_count > 0 {
                        (p_w_sum / p_count as f64) as f32
                    } else {
                        0.0
                    };
                    w_row_buf[p] = mean_w;
                    s_row_buf[p] = if mean_w > 0.0 {
                        1.0 / mean_w.sqrt()
                    } else {
                        0.0
                    };
                }

                let w_coord = accum.w_first[row].unwrap_or(-666.0);
                let uvw = spec.row_uvw(iu, iv, w_coord);

                session
                    .push_complex32_row("DATA", &shape, &data_buf)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_f32_row("WEIGHT_SPECTRUM", &shape, &w_spec_buf)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_f32_row("SIGMA_SPECTRUM", &shape, &s_spec_buf)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_bool_row("FLAG", &shape, &flag_buf)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_undefined_row("FLAG_CATEGORY")
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_f64_row("UVW", &[3], &uvw)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_f32_row("WEIGHT", &[spec.ncorr], &w_row_buf)
                    .map_err(|e| write_err(stage.path(), e))?;
                session
                    .push_f32_row("SIGMA", &[spec.ncorr], &s_row_buf)
                    .map_err(|e| write_err(stage.path(), e))?;

                for (name, value) in [
                    ("ANTENNA1", ScalarValue::Int32(0)),
                    ("ANTENNA2", ScalarValue::Int32(0)),
                    ("ARRAY_ID", ScalarValue::Int32(0)),
                    ("DATA_DESC_ID", ScalarValue::Int32(0)),
                    ("EXPOSURE", ScalarValue::Float64(0.0)),
                    ("FEED1", ScalarValue::Int32(0)),
                    ("FEED2", ScalarValue::Int32(0)),
                    ("FIELD_ID", ScalarValue::Int32(0)),
                    ("FLAG_ROW", ScalarValue::Bool(row_all_flagged)),
                    ("INTERVAL", ScalarValue::Float64(0.0)),
                    ("OBSERVATION_ID", ScalarValue::Int32(0)),
                    ("PROCESSOR_ID", ScalarValue::Int32(0)),
                    ("SCAN_NUMBER", ScalarValue::Int32(1)),
                    ("STATE_ID", ScalarValue::Int32(0)),
                    ("TIME", ScalarValue::Float64(t_mid)),
                    ("TIME_CENTROID", ScalarValue::Float64(t_mid)),
                ] {
                    session
                        .push_scalar_row(name, Some(value))
                        .map_err(|e| write_err(stage.path(), e))?;
                }
            }
        }

        session
            .save_and_finish(&mut out_ms, &overrides)
            .map_err(|e| write_err(stage.path(), e))?;
        drop(out_ms);

        populate_binned_subtables(input, stage.path(), spec, &telescope, t_mid)?;
        write_msuvbin_keyword(stage.path(), spec, accum, &telescope, t_mid)?;
        if let Some(history) = &options.history {
            append_task_history(stage.path(), history)?;
        }
        stage
            .publish_new(&options.output_ms)
            .map_err(|e| write_err(&options.output_ms, e))?;
        Ok(())
    })();

    stage.remove();
    result
}

pub(super) fn update_existing_binned_ms(
    options: &MsUvBinOptions,
    spec: &GridSpec,
    accum: &GridAccum,
) -> Result<(), MsTransformError> {
    let mut ms = MeasurementSet::open(&options.output_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.output_ms.display().to_string(),
            source,
        }
    })?;
    let total_rows = ms.row_count();
    let expected = spec.nx * spec.ny;
    if total_rows != expected {
        return Err(MsTransformError::Spectrum(format!(
            "Existing binned MS has {total_rows} rows, expected {expected}"
        )));
    }
    let elements =
        maximum_visibility_cell_elements(&ms).map_err(|e| write_err(&options.output_ms, e))?;
    let data_dest = VisibilityWriteDestination::new(ms.main_table(), "DATA")
        .map_err(|e| write_err(&options.output_ms, e))?;
    let flag_dest = VisibilityWriteDestination::new(ms.main_table(), "FLAG")
        .map_err(|e| write_err(&options.output_ms, e))?;
    let w_dest = VisibilityWriteDestination::new(ms.main_table(), "WEIGHT_SPECTRUM")
        .map_err(|e| write_err(&options.output_ms, e))?;
    let mut col_plans = data_dest.plans(elements, false);
    col_plans.extend(flag_dest.plans(elements, false));
    col_plans.extend(w_dest.plans(elements, false));
    col_plans.push(casa_ms::MeasurementSetWriteColumnPlan {
        name: "UVW".to_owned(),
        bytes_per_row: 3 * size_of::<f64>(),
        mode: casa_ms::MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    });
    col_plans.push(casa_ms::MeasurementSetWriteColumnPlan {
        name: "FLAG_ROW".to_owned(),
        bytes_per_row: size_of::<bool>(),
        mode: casa_ms::MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    });
    let resources = MeasurementSetWriteResources::from_system_memory(1)
        .map_err(|e| write_err(&options.output_ms, e))?;
    let plan = casa_ms::MeasurementSetWritePlan::selected_row_mutation(
        (0..total_rows).collect(),
        col_plans,
        resources,
    )
    .map_err(|e| write_err(&options.output_ms, e))?;

    MeasurementSetWriteSession::mutate_selected_rows(
        &mut ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                let rows = session.next_mutation_rows().map_err(as_ms)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let table = ms.main_table();
                let mut data_cells = read_arrays(table, "DATA", &rows)?;
                let mut flag_cells = read_arrays(table, "FLAG", &rows)?;
                let mut w_cells = read_arrays(table, "WEIGHT_SPECTRUM", &rows)?;
                let mut uvw_cells = read_arrays(table, "UVW", &rows)?;
                let mut flag_row_vals = Vec::with_capacity(rows.len());

                for (slot, &row) in rows.iter().enumerate() {
                    let (
                        ArrayValue::Complex32(d_arr),
                        ArrayValue::Bool(f_arr),
                        ArrayValue::Float32(w_arr),
                    ) = (
                        &mut data_cells[slot],
                        &mut flag_cells[slot],
                        &mut w_cells[slot],
                    )
                    else {
                        flag_row_vals.push(ScalarValue::Bool(true));
                        continue;
                    };
                    let mut dv = d_arr
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .map_err(as_ms)?;
                    let mut fv = f_arr
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .map_err(as_ms)?;
                    let mut wv = w_arr
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .map_err(as_ms)?;

                    let mut old_w_tot = 0.0_f64;
                    for p in 0..spec.ncorr {
                        for c in 0..spec.nchan {
                            old_w_tot += f64::from(wv[[p, c]]);
                        }
                    }

                    for p in 0..spec.ncorr {
                        for c in 0..spec.nchan {
                            let idx = accum.idx(row, p, c, spec.ncorr, spec.nchan);
                            let add_w = accum.weight_sum[idx];
                            if add_w <= 0.0 {
                                continue;
                            }
                            let old_w = f64::from(wv[[p, c]]);
                            let tot_w = old_w + add_w;
                            let old_d = dv[[p, c]];
                            let old_sum = casa_core::Complex64::new(
                                f64::from(old_d.re) * old_w,
                                f64::from(old_d.im) * old_w,
                            );
                            let new_val = (old_sum + accum.data_sum[idx]) / tot_w;
                            dv[[p, c]] = Complex32::new(new_val.re as f32, new_val.im as f32);
                            wv[[p, c]] = tot_w as f32;
                            fv[[p, c]] = false;
                        }
                    }

                    if old_w_tot <= 0.0
                        && let Some(new_w) = accum.w_first[row]
                    {
                        let iu = row % spec.nx;
                        let iv = row / spec.nx;
                        let uvw = spec.row_uvw(iu, iv, new_w);
                        uvw_cells[slot] = ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[3]), uvw.to_vec()).map_err(as_ms)?,
                        );
                    }
                    flag_row_vals.push(ScalarValue::Bool(fv.iter().all(|&f| f)));
                }

                let mut columns = data_dest.batch(table, &rows, data_cells, None)?;
                columns.extend(flag_dest.batch(table, &rows, flag_cells, None)?);
                columns.extend(w_dest.batch(table, &rows, w_cells, None)?);
                columns.push(MeasurementSetMutationColumnBatch {
                    name: "UVW".to_owned(),
                    values: MeasurementSetMutationColumnValues::Arrays(uvw_cells),
                });
                columns.push(MeasurementSetMutationColumnBatch {
                    name: "FLAG_ROW".to_owned(),
                    values: MeasurementSetMutationColumnValues::Scalars(flag_row_vals),
                });
                session
                    .write_mutation_batch(
                        ms,
                        MeasurementSetMutationBatch {
                            row_indices: rows,
                            columns,
                        },
                    )
                    .map_err(as_ms)?;
            }
            Ok(())
        },
    )
    .map_err(|e| write_err(&options.output_ms, e))?;

    if let Some(history) = &options.history {
        append_task_history(&options.output_ms, history)?;
    }
    Ok(())
}

fn populate_binned_subtables(
    input: &MeasurementSet,
    out_path: &Path,
    spec: &GridSpec,
    telescope: &str,
    t_mid: f64,
) -> Result<(), MsTransformError> {
    let freqs: Vec<f64> = (0..spec.nchan)
        .map(|k| spec.fstart_hz + (k as f64 + 0.5) * spec.fstep_hz)
        .collect();
    let widths = vec![spec.fstep_hz; spec.nchan];
    {
        let mut spw =
            open_staged_subtable_for_write(&out_path.join(SubtableId::SpectralWindow.name()))
                .map_err(|e| write_err(out_path, e))?;
        let row = RecordValue::new(vec![
            RecordField::new(
                "NUM_CHAN",
                Value::Scalar(ScalarValue::Int32(spec.nchan as i32)),
            ),
            RecordField::new(
                "NAME",
                Value::Scalar(ScalarValue::String("UVGRID".to_owned())),
            ),
            RecordField::new(
                "REF_FREQUENCY",
                Value::Scalar(ScalarValue::Float64(freqs[0])),
            ),
            RecordField::new(
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[spec.nchan]), freqs).unwrap(),
                )),
            ),
            RecordField::new(
                "CHAN_WIDTH",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[spec.nchan]), widths.clone()).unwrap(),
                )),
            ),
            RecordField::new(
                "EFFECTIVE_BW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[spec.nchan]), widths.clone()).unwrap(),
                )),
            ),
            RecordField::new(
                "RESOLUTION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[spec.nchan]), widths).unwrap(),
                )),
            ),
            RecordField::new(
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(
                    spec.fstep_hz.abs() * spec.nchan as f64,
                )),
            ),
            RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        spw.append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    {
        let mut pol =
            open_staged_subtable_for_write(&out_path.join(SubtableId::Polarization.name()))
                .map_err(|e| write_err(out_path, e))?;
        let prod: Vec<i32> = (0..spec.ncorr).flat_map(|_| [0, 0]).collect();
        let row = RecordValue::new(vec![
            RecordField::new(
                "NUM_CORR",
                Value::Scalar(ScalarValue::Int32(spec.ncorr as i32)),
            ),
            RecordField::new(
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[spec.ncorr]), spec.corr_types.clone()).unwrap(),
                )),
            ),
            RecordField::new(
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2, spec.ncorr]), prod).unwrap(),
                )),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        pol.append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    {
        let mut ddi =
            open_staged_subtable_for_write(&out_path.join(SubtableId::DataDescription.name()))
                .map_err(|e| write_err(out_path, e))?;
        let row = RecordValue::new(vec![
            RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        ddi.append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    {
        let (ra, dec) = spec.phasecenter.as_angles();
        let dir_cell = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![ra, dec]).unwrap();
        let mut field = open_staged_subtable_for_write(&out_path.join(SubtableId::Field.name()))
            .map_err(|e| write_err(out_path, e))?;
        let field_name = input
            .field()
            .ok()
            .and_then(|f| f.name(0).ok())
            .unwrap_or_else(|| "UVGRID".to_owned());
        let row = RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String(field_name))),
            RecordField::new("CODE", Value::Scalar(ScalarValue::String(String::new()))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(t_mid))),
            RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "DELAY_DIR",
                Value::Array(ArrayValue::Float64(dir_cell.clone())),
            ),
            RecordField::new(
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(dir_cell.clone())),
            ),
            RecordField::new("REFERENCE_DIR", Value::Array(ArrayValue::Float64(dir_cell))),
            RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        field
            .append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    {
        let mut obs =
            open_staged_subtable_for_write(&out_path.join(SubtableId::Observation.name()))
                .map_err(|e| write_err(out_path, e))?;
        let row = RecordValue::new(vec![
            RecordField::new(
                "TELESCOPE_NAME",
                Value::Scalar(ScalarValue::String(telescope.to_owned())),
            ),
            RecordField::new(
                "TIME_RANGE",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![t_mid, t_mid]).unwrap(),
                )),
            ),
            RecordField::new(
                "OBSERVER",
                Value::Scalar(ScalarValue::String("UNKNOWN".into())),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        obs.append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    {
        let mut ant = open_staged_subtable_for_write(&out_path.join(SubtableId::Antenna.name()))
            .map_err(|e| write_err(out_path, e))?;
        let pos_cell = ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0_f64, 0.0, 0.0]).unwrap();
        let off_cell = ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0_f64, 0.0, 0.0]).unwrap();
        let row = RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("UVBIN0".into()))),
            RecordField::new(
                "STATION",
                Value::Scalar(ScalarValue::String("UVBIN".into())),
            ),
            RecordField::new(
                "TYPE",
                Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
            ),
            RecordField::new("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
            RecordField::new("POSITION", Value::Array(ArrayValue::Float64(pos_cell))),
            RecordField::new("OFFSET", Value::Array(ArrayValue::Float64(off_cell))),
            RecordField::new("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(25.0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        ant.append_records_in_place(&[row])
            .map_err(|e| write_err(out_path, e))?;
    }

    Ok(())
}

fn write_msuvbin_keyword(
    ms_path: &Path,
    spec: &GridSpec,
    accum: &GridAccum,
    telescope: &str,
    t_mid: f64,
) -> Result<(), MsTransformError> {
    let (ra, dec) = spec.phasecenter.as_angles();
    let dir_sys = format!("{}", spec.phasecenter.refer());
    let direction0 = RecordValue::new(vec![
        RecordField::new(
            "axes",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(
                    IxDyn(&[2]),
                    vec!["Right Ascension".to_owned(), "Declination".to_owned()],
                )
                .unwrap(),
            )),
        ),
        RecordField::new(
            "cdelt",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![spec.cellx_rad, spec.celly_rad]).unwrap(),
            )),
        ),
        RecordField::new(
            "crpix",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(
                    IxDyn(&[2]),
                    vec![(spec.nx / 2) as f64, (spec.ny / 2) as f64],
                )
                .unwrap(),
            )),
        ),
        RecordField::new(
            "crval",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![ra, dec]).unwrap(),
            )),
        ),
        RecordField::new(
            "projection",
            Value::Scalar(ScalarValue::String("SIN".into())),
        ),
        RecordField::new("system", Value::Scalar(ScalarValue::String(dir_sys))),
    ]);

    let wcs = RecordValue::new(vec![
        RecordField::new("cdelt", Value::Scalar(ScalarValue::Float64(spec.fstep_hz))),
        RecordField::new("crpix", Value::Scalar(ScalarValue::Float64(0.0))),
        RecordField::new(
            "crval",
            Value::Scalar(ScalarValue::Float64(spec.fstart_hz + 0.5 * spec.fstep_hz)),
        ),
        RecordField::new("ctype", Value::Scalar(ScalarValue::String("FREQ".into()))),
        RecordField::new("pc", Value::Scalar(ScalarValue::Float64(1.0))),
    ]);
    let spectral2 = RecordValue::new(vec![
        RecordField::new("system", Value::Scalar(ScalarValue::String("LSRK".into()))),
        RecordField::new("unit", Value::Scalar(ScalarValue::String("Hz".into()))),
        RecordField::new("wcs", Value::Record(wcs)),
    ]);
    let stokes1 = RecordValue::new(vec![RecordField::new(
        "stokes",
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[spec.ncorr]), spec.stokes_names.clone()).unwrap(),
        )),
    )]);
    let csys = RecordValue::new(vec![
        RecordField::new("direction0", Value::Record(direction0)),
        RecordField::new("stokes1", Value::Record(stokes1)),
        RecordField::new("spectral2", Value::Record(spectral2)),
        RecordField::new(
            "telescope",
            Value::Scalar(ScalarValue::String(telescope.to_owned())),
        ),
        RecordField::new(
            "obsdate_mjd",
            Value::Scalar(ScalarValue::Float64(t_mid / 86_400.0)),
        ),
    ]);
    let msuvbin_kw = RecordValue::new(vec![
        RecordField::new("csys", Value::Record(csys)),
        RecordField::new("nx", Value::Scalar(ScalarValue::Int32(spec.nx as i32))),
        RecordField::new("ny", Value::Scalar(ScalarValue::Int32(spec.ny as i32))),
        RecordField::new("npol", Value::Scalar(ScalarValue::Int32(spec.ncorr as i32))),
        RecordField::new(
            "nchan",
            Value::Scalar(ScalarValue::Int32(spec.nchan as i32)),
        ),
        RecordField::new(
            "numvis",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[spec.ncorr, spec.nchan]), accum.num_vis.clone())
                    .unwrap(),
            )),
        ),
        RecordField::new(
            "sumweight",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[spec.ncorr, spec.nchan]), accum.sum_weight.clone())
                    .unwrap(),
            )),
        ),
    ]);

    let mut main = open_staged_subtable_for_write(ms_path).map_err(|e| write_err(ms_path, e))?;
    main.keywords_mut()
        .upsert("MSUVBIN", Value::Record(msuvbin_kw));
    main.save_metadata_only(TableOptions::new(ms_path))
        .map_err(|e| write_err(ms_path, e))?;
    Ok(())
}

fn read_arrays(table: &Table, name: &str, rows: &[usize]) -> Result<Vec<ArrayValue>, MsError> {
    table
        .column_accessor(name)
        .and_then(|c| c.array_cells_owned_uncached(rows))
        .map_err(|e| MsError::InvalidInput(e.to_string()))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            v.ok_or_else(|| MsError::InvalidInput(format!("missing {name} at row {}", rows[i])))
        })
        .collect()
}

fn write_err(path: &Path, error: impl std::fmt::Display) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}

fn as_ms(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}
