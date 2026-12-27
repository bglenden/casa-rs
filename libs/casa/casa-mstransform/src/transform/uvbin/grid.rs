// SPDX-License-Identifier: LGPL-3.0-or-later
//! UV grid accumulation (`bin`) and flag propagation (`write_flags_back`).

use std::collections::BTreeMap;

use casa_core::cancellation::Cancellation;
use casa_core::{ArrayValue, Complex64, ScalarValue};
use casa_ms::derived::engine::UvwRotation;
use casa_ms::{
    MeasurementSet, MeasurementSetMutationBatch, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, MsError, VisibilityWriteDestination,
    maximum_visibility_cell_elements,
};
use casa_tables::Table;
use ndarray::{ArrayD, ArrayView2, Ix2};

use super::writer::{create_binned_ms, update_existing_binned_ms};
use super::{GridSpec, MsUvBinOptions, MsUvBinReport};
use crate::transform::{
    MsTransformError, as_ms_err, scalar_bool, scalar_f64, scalar_i32, write_err,
};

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
    mapped: &mut Vec<(usize, usize, f64)>,
) -> f64 {
    mapped.clear();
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
    frac_bw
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
        let times = read_scalars(main, "TIME", chunk, scalar_f64)?;
        let fields = read_scalars(main, "FIELD_ID", chunk, scalar_i32)?;
        let ddids = read_scalars(main, "DATA_DESC_ID", chunk, scalar_i32)?;
        let flag_rows = read_scalars(main, "FLAG_ROW", chunk, scalar_bool)?;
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
            let mut mapped_chans = Vec::new();
            let frac_bw = mapped_channels_with_frac_bw(spec, &freqs, chan_mask, &mut mapped_chans);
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

// A sparse selection can require very few pixels of a large grid. Keep
// only its unflagged destinations until the grid read has succeeded.
struct GridHit {
    input_row: usize,
    corr: usize,
    channel: usize,
    grid_sample: usize,
}

fn grid_read_limits(spec: &GridSpec, count: usize) -> Result<(usize, usize), MsTransformError> {
    if spec.nx.checked_mul(spec.ny) != Some(count) {
        return Err(MsTransformError::Spectrum(format!(
            "Expected {} × {} rows in binned MS, found {count}",
            spec.nx, spec.ny
        )));
    }
    let mask_bytes = count
        .checked_mul(spec.ncorr)
        .and_then(|n| n.checked_mul(spec.nchan))
        .filter(|&n| n <= isize::MAX as usize)
        .ok_or_else(|| MsTransformError::Spectrum("Grid dimensions overflow".into()))?;
    let samples = spec.ncorr * spec.nchan;
    // Read at most 1 MiB of weights at once (or one wider spectrum).
    // A small selection on a large grid can collect only the pixels it
    // touches. Bound pending destinations to the smaller of 1 MiB and
    // the full mask. Defer only when reads precede the first write.
    let block_rows = ((1 << 18) / samples).clamp(1, 4096);
    let hit_limit = mask_bytes.min(1 << 20) / size_of::<GridHit>();
    Ok((block_rows, hit_limit))
}

fn visit_grid_samples(
    spec: &GridSpec,
    uvw: [f64; 3],
    channels: &[(usize, usize, f64)],
    frac_bw: f64,
    pol_map: &[(usize, usize)],
    mut visit: impl FnMut(usize, usize, usize),
) {
    if channels.is_empty() {
        return;
    }
    let mut apply = |u: usize, v: usize, in_ch: usize, out_ch: usize| {
        let start = ((v * spec.nx + u) * spec.nchan + out_ch) * spec.ncorr;
        for &(in_corr, out_pol) in pol_map {
            visit(in_corr, in_ch, start + out_pol);
        }
    };
    if frac_bw > 0.05 {
        for &(in_ch, out_ch, freq) in channels {
            if let Some((u, v)) = spec.map_uv_at_freq(uvw[0], uvw[1], freq) {
                apply(u, v, in_ch, out_ch);
            }
        }
    } else if let Some((u, v)) = spec.map_uv_at_freq(uvw[0], uvw[1], spec.f_ref_hz()) {
        for &(in_ch, out_ch, _) in channels {
            apply(u, v, in_ch, out_ch);
        }
    }
}

// Retain at most one block of masks. Draining a new group of input hits
// need not reread the same spectra when baselines revisit those pixels.
#[derive(Default)]
struct GridMaskBlock {
    pixels: std::collections::HashMap<usize, usize>,
    mask: Vec<bool>,
}

impl GridMaskBlock {
    fn apply(
        &mut self,
        grid: &MeasurementSet,
        spec: &GridSpec,
        block_rows: usize,
        hits: &[GridHit],
        cells: &mut [ArrayValue],
    ) -> Result<usize, MsTransformError> {
        let samples = spec.ncorr * spec.nchan;
        let mut count = 0;
        let mut update = |flags: &[bool], run: &[GridHit]| {
            for hit in run {
                if flags[hit.grid_sample % samples] {
                    let ArrayValue::Bool(input) = &mut cells[hit.input_row] else {
                        unreachable!("only boolean FLAG cells contribute");
                    };
                    input[[hit.corr, hit.channel]] = true;
                    count += 1;
                }
            }
        };
        let mut runs = hits.chunk_by(|a, b| a.grid_sample / samples == b.grid_sample / samples);
        let mut pending = Vec::new();
        let mut rows = Vec::new();
        loop {
            pending.clear();
            for run in runs.by_ref() {
                let pixel = run[0].grid_sample / samples;
                if let Some(&start) = self.pixels.get(&pixel) {
                    update(&self.mask[start..], run);
                } else {
                    pending.push((pixel, run));
                    if pending.len() == block_rows {
                        break;
                    }
                }
            }
            if pending.is_empty() {
                break;
            }
            // Only cache misses remain. Map duplicate requests to one
            // row in the next block without changing any input index.
            self.pixels.clear();
            rows.clear();
            for (pixel, _) in &mut pending {
                *pixel = *self.pixels.entry(*pixel).or_insert_with(|| {
                    rows.push(*pixel);
                    (rows.len() - 1) * samples
                });
            }
            self.mask = read_mask_rows(grid, spec, &mut rows)?;
            for &(start, run) in &pending {
                update(&self.mask[start..], run);
            }
        }
        Ok(count)
    }
}

fn read_grid_mask(
    grid: MeasurementSet,
    spec: &GridSpec,
    block_rows: usize,
) -> Result<Vec<bool>, MsTransformError> {
    let count = grid.row_count();
    let mut rows = Vec::with_capacity(block_rows.min(count));
    let mut flat = Vec::new();
    for start in (0..count).step_by(block_rows) {
        rows.clear();
        rows.extend(start..(start + block_rows).min(count));
        let mask = read_mask_rows(&grid, spec, &mut rows)?;
        if count <= block_rows {
            return Ok(mask);
        }
        if start == 0 {
            flat.reserve_exact(count * spec.ncorr * spec.nchan);
        }
        flat.extend_from_slice(&mask);
    }
    Ok(flat)
}

fn read_mask_rows(
    grid_ms: &MeasurementSet,
    spec: &GridSpec,
    rows: &mut Vec<usize>,
) -> Result<Vec<bool>, MsTransformError> {
    let table = grid_ms.main_table();
    let col = table
        .column_accessor("FLAG")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let samples = spec.ncorr * spec.nchan;
    let mut mask = if let Some(ArrayValue::Bool(flags)) = col
        .packed_2d_cells_uncached(rows)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
    {
        if flags.shape() != [spec.ncorr, spec.nchan, rows.len()] {
            return Err(MsTransformError::Spectrum("Invalid grid FLAG shape".into()));
        }
        flags.into_raw_vec_and_offset().0
    } else {
        let mut mask = vec![false; rows.len() * samples];
        for (cell, dest) in read_optional_array_cells(table, "FLAG", rows)?
            .iter()
            .zip(mask.chunks_exact_mut(samples))
        {
            if let Some(ArrayValue::Bool(arr)) = cell {
                if arr.shape() != [spec.ncorr, spec.nchan] {
                    return Err(MsTransformError::Spectrum("Invalid grid FLAG shape".into()));
                }
                for (flag, &value) in dest.iter_mut().zip(arr.t().iter()) {
                    *flag = value;
                }
            }
        }
        mask
    };
    if !table
        .schema()
        .is_some_and(|s| s.contains_column("WEIGHT_SPECTRUM"))
    {
        return Ok(mask);
    }
    // MSUVBin::locateFlagFromGrid also flags exactly zero grid
    // weights. Fully flagged rows never need the spectrum read.
    let mut flags = mask.chunks_exact(samples);
    rows.retain(|_| {
        flags
            .next()
            .expect("one mask per grid row")
            .contains(&false)
    });
    if rows.is_empty() {
        return Ok(mask);
    }
    let col = table
        .column_accessor("WEIGHT_SPECTRUM")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let clear_rows = mask
        .chunks_exact_mut(samples)
        .filter(|row| row.contains(&false));
    if let Some(ArrayValue::Float32(weights)) = col
        .packed_2d_cells_uncached(rows)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
    {
        if weights.shape() != [spec.ncorr, spec.nchan, rows.len()] {
            return Err(MsTransformError::Spectrum(
                "Invalid grid WEIGHT_SPECTRUM shape".into(),
            ));
        }
        let packed = weights
            .as_slice_memory_order()
            .expect("packed spectrum is contiguous");
        for (flags, values) in clear_rows.zip(packed.chunks_exact(samples)) {
            for (flag, &weight) in flags.iter_mut().zip(values) {
                *flag |= weight == 0.0;
            }
        }
    } else {
        let weights = read_array_cells(table, "WEIGHT_SPECTRUM", rows)?;
        for (flags, cell) in clear_rows.zip(&weights) {
            let ArrayValue::Float32(w) = cell else {
                return Err(MsTransformError::Spectrum(
                    "WEIGHT_SPECTRUM must be Float32".into(),
                ));
            };
            if w.shape() != [spec.ncorr, spec.nchan] {
                return Err(MsTransformError::Spectrum(
                    "Invalid grid WEIGHT_SPECTRUM shape".into(),
                ));
            }
            for (flag, &weight) in flags.iter_mut().zip(w.t().iter()) {
                *flag |= weight == 0.0;
            }
        }
    }
    Ok(mask)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_write_flags_back(
    mut input: MeasurementSet,
    grid: MeasurementSet,
    options: &MsUvBinOptions,
    spec: &GridSpec,
    selected_rows: Vec<usize>,
    ddid_to_spw: &BTreeMap<i32, i32>,
    ddid_to_pol: &BTreeMap<i32, i32>,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
    spw_chans: &BTreeMap<i32, Vec<bool>>,
    pol_corr_types: &BTreeMap<i32, Vec<i32>>,
    field_rotations: &BTreeMap<i32, Option<UvwRotation>>,
    freq_converter: &mut super::LsrkFreqConverter,
) -> Result<MsUvBinReport, MsTransformError> {
    let processed_rows = selected_rows.len();
    let elements = maximum_visibility_cell_elements(&input)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let flag_dest = VisibilityWriteDestination::new(input.main_table(), "FLAG")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    // MSUVBin::locateFlagFromGrid skips flagged rows and writes only FLAG.
    // A row flag is independent of whether all its cells are flagged.
    let col_plans = flag_dest.plans(elements, false);
    let resources = MeasurementSetWriteResources::from_system_memory(1)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(selected_rows, col_plans, resources)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    let count = grid.row_count();
    let (block_rows, hit_limit) = grid_read_limits(spec, count)?;
    let (grid, mask, mut hits) = if plan.batch_rows() >= processed_rows
        && count > block_rows
        && processed_rows <= count
        && elements <= hit_limit
    {
        let capacity = processed_rows.saturating_mul(elements).min(hit_limit);
        (Some(grid), Vec::new(), Vec::with_capacity(capacity))
    } else {
        (None, read_grid_mask(grid, spec, block_rows)?, Vec::new())
    };
    let mut last_block = GridMaskBlock::default();
    let mut flagged_samples = 0usize;
    MeasurementSetWriteSession::mutate_selected_rows(
        &mut input,
        plan,
        None,
        as_ms_err,
        |session, ms| {
            use casa_tables::{
                RequiredScalarColumnDestination as Destination,
                RequiredScalarColumnValuesMut as Values,
            };
            let (mut fields, mut ddids, mut flag_rows) = (Vec::new(), Vec::new(), Vec::new());
            let by_pol: BTreeMap<_, _> = pol_corr_types
                .iter()
                .map(|(&id, types)| (id, (types.len(), map_correlations(spec.ncorr, types))))
                .collect();
            let default_pol = (2, map_correlations(spec.ncorr, &[5, 8]));
            let mut pol_map = Vec::new();
            let mut channels = Vec::new();
            let mut uvws = Vec::new();
            let virtual_columns = ms.main_table().schema().is_some_and(|s| {
                s.columns()
                    .iter()
                    .any(|c| ms.main_table().is_virtual_column(c.name()))
            });
            loop {
                if options
                    .cancel
                    .as_ref()
                    .is_some_and(Cancellation::is_cancelled)
                {
                    return Err(MsError::Interrupted);
                }
                let rows = session.next_mutation_rows().map_err(as_ms_err)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let table = ms.main_table();
                let times = read_scalars(table, "TIME", &rows, scalar_f64).map_err(as_ms_err)?;
                table
                    .required_scalar_columns_for_rows_into(
                        &rows,
                        &mut [
                            Destination::new("FIELD_ID", Values::Int32(&mut fields)),
                            Destination::new("DATA_DESC_ID", Values::Int32(&mut ddids)),
                            Destination::new("FLAG_ROW", Values::Bool(&mut flag_rows)),
                        ],
                    )
                    .map_err(as_ms_err)?;
                // Keep UVW packed while reading per-row WEIGHT cells, which
                // can have different correlation counts in a single batch.
                if virtual_columns {
                    uvws.clear();
                    for cell in read_array_cells(table, "UVW", &rows).map_err(as_ms_err)? {
                        uvws.extend(extract_uvw(&cell).map_err(as_ms_err)?);
                    }
                } else {
                    let shape = table
                        .column_accessor("UVW")
                        .and_then(|c| {
                            c.fill_array_cells_1d_typed_uncached(
                                &rows,
                                casa_tables::SelectedArray1DCellsMut::Float64(&mut uvws),
                            )
                        })
                        .map_err(as_ms_err)?;
                    if shape.axis0_count != 3 {
                        return Err(as_ms_err("UVW must have 3 elements"));
                    }
                }
                let weight_cells = read_array_cells(table, "WEIGHT", &rows).map_err(as_ms_err)?;
                let mut flag_cells = read_array_cells(table, "FLAG", &rows).map_err(as_ms_err)?;

                for slot in 0..rows.len() {
                    if let Some(grid) = &grid
                        && hits.len() + elements > hit_limit
                    {
                        flagged_samples += last_block
                            .apply(grid, spec, block_rows, &hits, &mut flag_cells)
                            .map_err(as_ms_err)?;
                        hits.clear();
                    }
                    if flag_rows[slot] {
                        continue;
                    }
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
                        .map_err(as_ms_err)?;
                    let ArrayValue::Float32(weights) = &weight_cells[slot] else {
                        return Err(as_ms_err("WEIGHT must be Float32"));
                    };
                    let (ncorr, mapped) = by_pol.get(&pol_id).unwrap_or(&default_pol);
                    if weights.shape() != [*ncorr] {
                        return Err(as_ms_err("WEIGHT must have one value per correlation"));
                    }
                    // Use per-correlation WEIGHT even when a spectrum is present.
                    pol_map.clear();
                    pol_map.extend(mapped.iter().copied().filter(|&(i, _)| weights[i] > 0.0));
                    if pol_map.is_empty() {
                        continue;
                    }

                    let mut uvw = [uvws[3 * slot], uvws[3 * slot + 1], uvws[3 * slot + 2]];
                    if let Some(Some(rot)) = field_rotations.get(&fid) {
                        let ([ru, rv, rw], _) = rot.apply([-uvw[0], -uvw[1], uvw[2]]);
                        uvw = [-ru, -rv, rw];
                    }
                    let ArrayValue::Bool(ref mut flag_arr) = flag_cells[slot] else {
                        continue;
                    };
                    let mut view = flag_arr
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .map_err(as_ms_err)?;

                    let frac_bw = mapped_channels_with_frac_bw(
                        spec,
                        &freqs,
                        spw_chans.get(&spw_id),
                        &mut channels,
                    );
                    if grid.is_some() {
                        let record = |corr, channel, grid_sample| {
                            if !view[[corr, channel]] {
                                hits.push(GridHit {
                                    input_row: slot,
                                    corr,
                                    channel,
                                    grid_sample,
                                });
                            }
                        };
                        visit_grid_samples(spec, uvw, &channels, frac_bw, &pol_map, record);
                    } else {
                        let update = |corr, channel, grid_sample| {
                            if mask[grid_sample] && !view[[corr, channel]] {
                                view[[corr, channel]] = true;
                                flagged_samples += 1;
                            }
                        };
                        visit_grid_samples(spec, uvw, &channels, frac_bw, &pol_map, update);
                    }
                }
                if let Some(grid) = &grid {
                    flagged_samples += last_block
                        .apply(grid, spec, block_rows, &hits, &mut flag_cells)
                        .map_err(as_ms_err)?;
                }
                let columns = flag_dest.batch(table, &rows, flag_cells, None)?;
                session
                    .write_mutation_batch(
                        ms,
                        MeasurementSetMutationBatch {
                            row_indices: rows,
                            columns,
                        },
                    )
                    .map_err(as_ms_err)?;
            }
            Ok(())
        },
    )
    .map_err(|e| write_err(&options.input_ms, e))?;

    Ok(MsUvBinReport {
        output_ms: options.output_ms.clone(),
        imsize: [spec.nx, spec.ny],
        nchan: spec.nchan,
        ncorr: spec.ncorr,
        processed_rows,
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

fn read_scalars<T>(
    table: &Table,
    name: &str,
    rows: &[usize],
    decode: impl Fn(Option<&ScalarValue>, &str, usize) -> Result<T, MsTransformError>,
) -> Result<Vec<T>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|c| c.scalar_cells_owned_for_rows(rows))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| decode(v.as_ref(), name, rows[i]))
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
