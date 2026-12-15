// SPDX-License-Identifier: LGPL-3.0-or-later
//! UV grid accumulation (`bin`) and flag propagation (`write_flags_back`).

use std::collections::BTreeMap;

use casa_core::cancellation::Cancellation;
use casa_core::{ArrayValue, Complex64, ScalarValue};
use casa_ms::derived::engine::UvwRotation;
use casa_ms::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch, MeasurementSetWriteColumnPlan,
    MeasurementSetWritePlan, MeasurementSetWriteResources, MeasurementSetWriteSession, MsError,
    VisibilityWriteDestination, maximum_visibility_cell_elements,
};
use casa_tables::Table;
use ndarray::{ArrayD, ArrayView2, Ix2};

use super::writer::{create_binned_ms, update_existing_binned_ms};
use super::{GridSpec, MsUvBinOptions, MsUvBinReport};
use crate::transform::{MsTransformError, scalar_bool, scalar_f64, scalar_i32};

pub(super) struct GridAccum {
    pub(super) data_sum: Vec<Complex64>,
    pub(super) weight_sum: Vec<f64>,
    pub(super) w_first: Vec<Option<f64>>,
    pub(super) num_vis: Vec<f64>,
    pub(super) sum_weight: Vec<f64>,
    pub(super) min_time: f64,
    pub(super) max_time: f64,
}

impl GridAccum {
    fn new(nx: usize, ny: usize, ncorr: usize, nchan: usize) -> Self {
        let cells = nx * ny;
        let samples = cells * ncorr * nchan;
        Self {
            data_sum: vec![Complex64::ZERO; samples],
            weight_sum: vec![0.0; samples],
            w_first: vec![None; cells],
            num_vis: vec![0.0; ncorr * nchan],
            sum_weight: vec![0.0; ncorr * nchan],
            min_time: f64::INFINITY,
            max_time: f64::NEG_INFINITY,
        }
    }

    #[inline]
    pub(super) fn idx(
        &self,
        row: usize,
        pol: usize,
        chan: usize,
        ncorr: usize,
        nchan: usize,
    ) -> usize {
        (row * ncorr + pol) * nchan + chan
    }
}

fn mapped_channels_with_frac_bw(
    spec: &GridSpec,
    freqs: &[f64],
    chan_mask: Option<&Vec<bool>>,
) -> (Vec<(usize, usize, f64)>, f64) {
    let mut mapped = Vec::new();
    let mut frac_bw = 0.0_f64;
    for (in_ch, &freq_hz) in freqs.iter().enumerate() {
        if chan_mask.is_some_and(|m| !m.get(in_ch).copied().unwrap_or(false)) {
            continue;
        }
        let Some(out_ch) = spec.map_chan(freq_hz) else {
            continue;
        };
        let out_freq = spec.chan_center_hz(out_ch);
        if out_freq != 0.0 {
            frac_bw = frac_bw.max((freq_hz - out_freq).abs() / out_freq.abs());
        }
        mapped.push((in_ch, out_ch, freq_hz));
    }
    (mapped, frac_bw)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_binning(
    options: &MsUvBinOptions,
    spec: &GridSpec,
    selected_rows: &[usize],
    ddid_to_spw: &BTreeMap<i32, i32>,
    ddid_to_pol: &BTreeMap<i32, i32>,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
    spw_chans: &BTreeMap<i32, Vec<bool>>,
    pol_corr_types: &BTreeMap<i32, Vec<i32>>,
    field_rotations: &BTreeMap<i32, Option<UvwRotation>>,
    freq_converter: &mut super::LsrkFreqConverter,
) -> Result<MsUvBinReport, MsTransformError> {
    let mut accum = GridAccum::new(spec.nx, spec.ny, spec.ncorr, spec.nchan);
    let f_ref = spec.f_ref_hz();

    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    let main = input.main_table();
    let schema = main.schema();
    let has_weight_spectrum = schema.is_some_and(|s| s.contains_column("WEIGHT_SPECTRUM"));
    let data_col = if schema.is_some_and(|s| s.contains_column("DATA")) {
        "DATA"
    } else if schema.is_some_and(|s| s.contains_column("FLOAT_DATA")) {
        "FLOAT_DATA"
    } else {
        return Err(MsTransformError::MissingDataColumn {
            path: options.input_ms.display().to_string(),
            column: "DATA".to_owned(),
        });
    };

    for chunk in selected_rows.chunks(4096) {
        if options
            .cancel
            .as_ref()
            .is_some_and(Cancellation::is_cancelled)
        {
            return Err(MsTransformError::Interrupted);
        }
        let times = read_f64_cells(main, "TIME", chunk)?;
        let fields = read_i32_cells(main, "FIELD_ID", chunk)?;
        let ddids = read_i32_cells(main, "DATA_DESC_ID", chunk)?;
        let flag_rows = read_bool_cells(main, "FLAG_ROW", chunk)?;
        let uvws = read_array_cells(main, "UVW", chunk)?;
        let vis_cells = read_array_cells(main, data_col, chunk)?;
        let flag_cells = read_array_cells(main, "FLAG", chunk)?;
        let weight_cells = read_array_cells(main, "WEIGHT", chunk)?;
        let weight_spec_cells = has_weight_spectrum
            .then(|| read_optional_array_cells(main, "WEIGHT_SPECTRUM", chunk))
            .transpose()?;

        for slot in 0..chunk.len() {
            if flag_rows[slot] {
                continue;
            }
            let t = times[slot];
            accum.min_time = accum.min_time.min(t);
            accum.max_time = accum.max_time.max(t);

            let fid = fields[slot];
            let ddid = ddids[slot];
            let spw_id = ddid_to_spw.get(&ddid).copied().unwrap_or(ddid);
            let pol_id = ddid_to_pol.get(&ddid).copied().unwrap_or(0);
            let Some((raw_freqs, _)) = spw_freqs.get(&spw_id) else {
                continue;
            };
            let freqs = freq_converter.lsrk_channels(t, fid, spw_id, raw_freqs)?;
            let chan_mask = spw_chans.get(&spw_id);
            let (mapped_chans, frac_bw) = mapped_channels_with_frac_bw(spec, &freqs, chan_mask);
            if mapped_chans.is_empty() {
                continue;
            }
            let use_per_chan = frac_bw > 0.05;
            let in_corrs = pol_corr_types
                .get(&pol_id)
                .map(Vec::as_slice)
                .unwrap_or(&[5, 8]);
            let pol_map = map_correlations(spec.ncorr, in_corrs);

            let mut uvw = extract_uvw(&uvws[slot])?;
            let mut path_m = 0.0;
            if let Some(Some(rot)) = field_rotations.get(&fid) {
                let ([ru, rv, rw], p) = rot.apply([-uvw[0], -uvw[1], uvw[2]]);
                uvw = [-ru, -rv, rw];
                path_m = p;
            }
            let ref_uv = if use_per_chan {
                None
            } else {
                let Some(uv) = spec.map_uv_at_freq(uvw[0], uvw[1], f_ref) else {
                    continue;
                };
                Some(uv)
            };

            let ArrayValue::Bool(flag_arr) = &flag_cells[slot] else {
                continue;
            };
            let flag_view = flag_arr
                .view()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            let ArrayValue::Float32(weight_arr) = &weight_cells[slot] else {
                continue;
            };
            let w_spec =
                extract_weight_spectrum(weight_spec_cells.as_deref(), slot, flag_view.dim());
            let ctx = BinRowContext {
                spec,
                mapped_chans: &mapped_chans,
                pol_map: &pol_map,
                uvw,
                ref_uv,
                path_m,
                flag_view,
                weight_arr,
                w_spec,
            };
            accumulate_vis_cell(&mut accum, &ctx, &vis_cells[slot])?;
        }
    }

    let affected_cells = accum.weight_sum.iter().filter(|&&w| w > 0.0).count();
    if options.output_ms.exists() {
        update_existing_binned_ms(options, spec, &accum)?;
    } else {
        create_binned_ms(&input, options, spec, &accum)?;
    }

    Ok(MsUvBinReport {
        output_ms: options.output_ms.clone(),
        imsize: [spec.nx, spec.ny],
        nchan: spec.nchan,
        ncorr: spec.ncorr,
        processed_rows: selected_rows.len(),
        affected_cells,
    })
}

struct BinRowContext<'a> {
    spec: &'a GridSpec,
    mapped_chans: &'a [(usize, usize, f64)],
    pol_map: &'a [(usize, usize)],
    uvw: [f64; 3],
    ref_uv: Option<(usize, usize)>,
    path_m: f64,
    flag_view: ArrayView2<'a, bool>,
    weight_arr: &'a ArrayD<f32>,
    w_spec: Option<ArrayView2<'a, f32>>,
}

fn extract_weight_spectrum<'a>(
    weight_spec_cells: Option<&'a [Option<ArrayValue>]>,
    slot: usize,
    expected_dim: (usize, usize),
) -> Option<ArrayView2<'a, f32>> {
    weight_spec_cells.and_then(|cells| match cells[slot].as_ref() {
        Some(ArrayValue::Float32(arr)) => arr
            .view()
            .into_dimensionality::<Ix2>()
            .ok()
            .filter(|v| v.dim() == expected_dim),
        _ => None,
    })
}

fn accumulate_vis_cell(
    accum: &mut GridAccum,
    ctx: &BinRowContext<'_>,
    vis_cell: &ArrayValue,
) -> Result<(), MsTransformError> {
    let spec = ctx.spec;
    match vis_cell {
        ArrayValue::Complex32(vis_arr) => {
            let vis_view = vis_arr
                .view()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            for &(in_ch, out_ch, freq_hz) in ctx.mapped_chans {
                let Some((iu, iv)) = ctx
                    .ref_uv
                    .or_else(|| spec.map_uv_at_freq(ctx.uvw[0], ctx.uvw[1], freq_hz))
                else {
                    continue;
                };
                let out_row = iv * spec.nx + iu;
                if accum.w_first[out_row].is_none() {
                    accum.w_first[out_row] = Some(ctx.uvw[2]);
                }
                let phase_rot = if ctx.path_m != 0.0 {
                    let angle =
                        -std::f64::consts::TAU * ctx.path_m / super::SPEED_OF_LIGHT_M_S * freq_hz;
                    let (s, c) = angle.sin_cos();
                    Complex64::new(c, s)
                } else {
                    Complex64::new(1.0, 0.0)
                };
                for &(in_corr, out_pol) in ctx.pol_map {
                    if ctx.flag_view[[in_corr, in_ch]] {
                        continue;
                    }
                    let w = f64::from(match ctx.w_spec {
                        Some(ref ws) => ws[[in_corr, in_ch]],
                        None => ctx.weight_arr.get([in_corr]).copied().unwrap_or(1.0),
                    });
                    if !w.is_finite() || w <= 0.0 {
                        continue;
                    }
                    let raw = vis_view[[in_corr, in_ch]];
                    let v = Complex64::new(f64::from(raw.re), f64::from(raw.im)) * phase_rot;
                    let cell_idx = accum.idx(out_row, out_pol, out_ch, spec.ncorr, spec.nchan);
                    accum.data_sum[cell_idx] += v * w;
                    accum.weight_sum[cell_idx] += w;
                    let stat_idx = out_pol * spec.nchan + out_ch;
                    accum.num_vis[stat_idx] += 1.0;
                    accum.sum_weight[stat_idx] += w;
                }
            }
        }
        ArrayValue::Float32(vis_arr) => {
            let vis_view = vis_arr
                .view()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            for &(in_ch, out_ch, freq_hz) in ctx.mapped_chans {
                let Some((iu, iv)) = ctx
                    .ref_uv
                    .or_else(|| spec.map_uv_at_freq(ctx.uvw[0], ctx.uvw[1], freq_hz))
                else {
                    continue;
                };
                let out_row = iv * spec.nx + iu;
                if accum.w_first[out_row].is_none() {
                    accum.w_first[out_row] = Some(ctx.uvw[2]);
                }
                for &(in_corr, out_pol) in ctx.pol_map {
                    if ctx.flag_view[[in_corr, in_ch]] {
                        continue;
                    }
                    let w = f64::from(match ctx.w_spec {
                        Some(ref ws) => ws[[in_corr, in_ch]],
                        None => ctx.weight_arr.get([in_corr]).copied().unwrap_or(1.0),
                    });
                    if !w.is_finite() || w <= 0.0 {
                        continue;
                    }
                    let v = Complex64::new(f64::from(vis_view[[in_corr, in_ch]]), 0.0);
                    let cell_idx = accum.idx(out_row, out_pol, out_ch, spec.ncorr, spec.nchan);
                    accum.data_sum[cell_idx] += v * w;
                    accum.weight_sum[cell_idx] += w;
                    let stat_idx = out_pol * spec.nchan + out_ch;
                    accum.num_vis[stat_idx] += 1.0;
                    accum.sum_weight[stat_idx] += w;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_write_flags_back(
    options: &MsUvBinOptions,
    spec: &GridSpec,
    selected_rows: &[usize],
    ddid_to_spw: &BTreeMap<i32, i32>,
    ddid_to_pol: &BTreeMap<i32, i32>,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
    spw_chans: &BTreeMap<i32, Vec<bool>>,
    pol_corr_types: &BTreeMap<i32, Vec<i32>>,
    field_rotations: &BTreeMap<i32, Option<UvwRotation>>,
    freq_converter: &mut super::LsrkFreqConverter,
) -> Result<MsUvBinReport, MsTransformError> {
    // Read grid FLAG column from output_ms.
    let grid_flags = {
        let grid_ms = MeasurementSet::open(&options.output_ms).map_err(|source| {
            MsTransformError::OpenMeasurementSet {
                path: options.output_ms.display().to_string(),
                source,
            }
        })?;
        let grid_rows = grid_ms.row_count();
        let expected_rows = spec.nx * spec.ny;
        if grid_rows != expected_rows {
            return Err(MsTransformError::Spectrum(format!(
                "Expected {expected_rows} rows in binned MS, found {grid_rows}"
            )));
        }
        let col = grid_ms
            .main_table()
            .column_accessor("FLAG")
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let mut flat = vec![false; expected_rows * spec.ncorr * spec.nchan];
        for start in (0..expected_rows).step_by(4096) {
            let rows: Vec<usize> = (start..(start + 4096).min(expected_rows)).collect();
            let cells = col
                .array_cells_owned_uncached(&rows)
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            for (slot, &r) in rows.iter().enumerate() {
                if let Some(ArrayValue::Bool(arr)) = &cells[slot] {
                    let view = arr
                        .view()
                        .into_dimensionality::<Ix2>()
                        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
                    for p in 0..spec.ncorr {
                        for c in 0..spec.nchan {
                            flat[(r * spec.ncorr + p) * spec.nchan + c] = view[[p, c]];
                        }
                    }
                }
            }
        }
        flat
    };

    let mut input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    let elements = maximum_visibility_cell_elements(&input)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let flag_dest = VisibilityWriteDestination::new(input.main_table(), "FLAG")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut col_plans = flag_dest.plans(elements, false);
    col_plans.push(MeasurementSetWriteColumnPlan {
        name: "FLAG_ROW".to_owned(),
        bytes_per_row: size_of::<bool>(),
        mode: MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    });
    let resources = MeasurementSetWriteResources::from_system_memory(1)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        selected_rows.to_vec(),
        col_plans,
        resources,
    )
    .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    let mut flagged_samples = 0usize;
    MeasurementSetWriteSession::mutate_selected_rows(
        &mut input,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                if options
                    .cancel
                    .as_ref()
                    .is_some_and(Cancellation::is_cancelled)
                {
                    return Err(MsError::Interrupted);
                }
                let rows = session.next_mutation_rows().map_err(as_ms)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let table = ms.main_table();
                let times = read_f64_cells(table, "TIME", &rows).map_err(as_ms)?;
                let fields = read_i32_cells(table, "FIELD_ID", &rows).map_err(as_ms)?;
                let ddids = read_i32_cells(table, "DATA_DESC_ID", &rows).map_err(as_ms)?;
                let uvws = read_array_cells(table, "UVW", &rows).map_err(as_ms)?;
                let mut flag_cells = read_array_cells(table, "FLAG", &rows).map_err(as_ms)?;
                let mut flag_row_vals = Vec::with_capacity(rows.len());

                for slot in 0..rows.len() {
                    let t = times[slot];
                    let fid = fields[slot];
                    let ddid = ddids[slot];
                    let spw_id = ddid_to_spw.get(&ddid).copied().unwrap_or(ddid);
                    let pol_id = ddid_to_pol.get(&ddid).copied().unwrap_or(0);
                    let raw_freqs = spw_freqs
                        .get(&spw_id)
                        .map(|v| v.0.as_slice())
                        .unwrap_or(&[]);
                    let freqs = freq_converter
                        .lsrk_channels(t, fid, spw_id, raw_freqs)
                        .map_err(as_ms)?;
                    let in_corrs = pol_corr_types
                        .get(&pol_id)
                        .map(Vec::as_slice)
                        .unwrap_or(&[5, 8]);
                    let pol_map = map_correlations(spec.ncorr, in_corrs);

                    let mut uvw = extract_uvw(&uvws[slot]).map_err(as_ms)?;
                    if let Some(Some(rot)) = field_rotations.get(&fid) {
                        let ([ru, rv, rw], _) = rot.apply([-uvw[0], -uvw[1], uvw[2]]);
                        uvw = [-ru, -rv, rw];
                    }
                    let ArrayValue::Bool(ref mut flag_arr) = flag_cells[slot] else {
                        flag_row_vals.push(ScalarValue::Bool(false));
                        continue;
                    };
                    let mut view = flag_arr
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .map_err(|e| MsError::InvalidInput(e.to_string()))?;

                    let chan_mask = spw_chans.get(&spw_id);
                    let (mapped_chans, frac_bw) =
                        mapped_channels_with_frac_bw(spec, &freqs, chan_mask);
                    if !mapped_chans.is_empty() {
                        let ref_uv = if frac_bw > 0.05 {
                            None
                        } else {
                            spec.map_uv_at_freq(uvw[0], uvw[1], spec.f_ref_hz())
                        };
                        for &(in_ch, out_ch, freq_hz) in &mapped_chans {
                            let Some((iu, iv)) =
                                ref_uv.or_else(|| spec.map_uv_at_freq(uvw[0], uvw[1], freq_hz))
                            else {
                                continue;
                            };
                            let grid_row = iv * spec.nx + iu;
                            for &(in_corr, out_pol) in &pol_map {
                                let grid_idx =
                                    (grid_row * spec.ncorr + out_pol) * spec.nchan + out_ch;
                                if grid_flags[grid_idx] && !view[[in_corr, in_ch]] {
                                    view[[in_corr, in_ch]] = true;
                                    flagged_samples += 1;
                                }
                            }
                        }
                    }
                    let all_flagged = view.iter().all(|&f| f);
                    flag_row_vals.push(ScalarValue::Bool(all_flagged));
                }

                let mut columns = flag_dest.batch(table, &rows, flag_cells, None)?;
                columns.push(MeasurementSetMutationColumnBatch {
                    name: "FLAG_ROW".to_owned(),
                    values: casa_ms::MeasurementSetMutationColumnValues::Scalars(flag_row_vals),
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
    .map_err(|e| MsTransformError::WriteMeasurementSet {
        path: options.input_ms.display().to_string(),
        reason: e.to_string(),
    })?;

    Ok(MsUvBinReport {
        output_ms: options.output_ms.clone(),
        imsize: [spec.nx, spec.ny],
        nchan: spec.nchan,
        ncorr: spec.ncorr,
        processed_rows: selected_rows.len(),
        affected_cells: flagged_samples,
    })
}

fn map_correlations(ncorr: usize, in_corrs: &[i32]) -> Vec<(usize, usize)> {
    match ncorr {
        1 => {
            let mut out = Vec::new();
            for (idx, &code) in in_corrs.iter().enumerate() {
                if matches!(code, 1 | 5 | 8 | 9 | 12) {
                    out.push((idx, 0));
                }
            }
            if out.is_empty() && !in_corrs.is_empty() {
                out.push((0, 0));
            }
            out
        }
        2 => {
            let mut out = Vec::new();
            let mut next_pol = 0usize;
            for (idx, &code) in in_corrs.iter().enumerate() {
                if matches!(code, 5 | 8 | 9 | 12) && next_pol < 2 {
                    out.push((idx, next_pol));
                    next_pol += 1;
                }
            }
            if out.is_empty() {
                for idx in 0..in_corrs.len().min(2) {
                    out.push((idx, idx));
                }
            }
            out
        }
        _ => (0..in_corrs.len().min(4)).map(|idx| (idx, idx)).collect(),
    }
}

fn extract_uvw(cell: &ArrayValue) -> Result<[f64; 3], MsTransformError> {
    match cell {
        ArrayValue::Float64(arr) => {
            let s = arr
                .as_slice()
                .filter(|s| s.len() == 3)
                .ok_or_else(|| MsTransformError::Spectrum("UVW must have 3 elements".into()))?;
            Ok([s[0], s[1], s[2]])
        }
        _ => Err(MsTransformError::Spectrum("UVW must be Float64".into())),
    }
}

fn read_i32_cells(table: &Table, name: &str, rows: &[usize]) -> Result<Vec<i32>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|c| c.scalar_cells_owned_for_rows(rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| scalar_i32(v.as_ref(), name, rows[i]))
        .collect()
}

fn read_f64_cells(table: &Table, name: &str, rows: &[usize]) -> Result<Vec<f64>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|c| c.scalar_cells_owned_for_rows(rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| scalar_f64(v.as_ref(), name, rows[i]))
        .collect()
}

fn read_bool_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
) -> Result<Vec<bool>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|c| c.scalar_cells_owned_for_rows(rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| scalar_bool(v.as_ref(), name, rows[i]))
        .collect()
}

fn read_optional_array_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
) -> Result<Vec<Option<ArrayValue>>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|c| c.array_cells_owned_uncached(rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))
}

fn read_array_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
) -> Result<Vec<ArrayValue>, MsTransformError> {
    read_optional_array_cells(table, name, rows)?
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            v.ok_or_else(|| {
                MsTransformError::Spectrum(format!("missing {name} at row {}", rows[i]))
            })
        })
        .collect()
}

fn as_ms(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}
