// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parallel packed-strip kernels for direct gather, unaveraged noise spectra,
//! and Hanning smoothing matching the fallback row path bit-for-bit.

use std::ops::{Add, AddAssign, Div, Mul};

use rayon::prelude::*;

use super::channel_average::{WeightKind, sigma_from_weight, weight_from_sigma};

pub(super) const PARALLEL_ROWS: usize = 64;
/// Minimum rows before considering parallel Hanning dispatch (aligned with `PARALLEL_ROWS`).
pub(super) const HANNING_PARALLEL_ROWS: usize = 64;
/// Minimum output elements per strip before fanning out to Rayon workers so
/// narrow strips avoid thread-wakeup/scheduling overhead.
const HANNING_PARALLEL_MIN_ELEMENTS: usize = 16_384;
/// Target output elements per Rayon chunk so workers receive coarse,
/// cache-friendly row strips rather than fine per-row tasks.
const HANNING_CHUNK_TARGET_ELEMENTS: usize = 65_536;
const HANNING_COEFFS: [f32; 3] = [0.25, 0.5, 0.25];

#[inline]
fn bins_are_contiguous_unit(bins: &[Vec<usize>], span_start: usize) -> bool {
    bins.iter()
        .enumerate()
        .all(|(out_c, bin)| bin[0] == span_start + out_c)
}

#[inline]
fn hanning_chunk_rows(n: usize, out_row_len: usize) -> Option<usize> {
    let total = n.saturating_mul(out_row_len);
    if n < HANNING_PARALLEL_ROWS || total < HANNING_PARALLEL_MIN_ELEMENTS {
        return None;
    }
    let chunk_rows = (HANNING_CHUNK_TARGET_ELEMENTS / out_row_len.max(1)).clamp(4, 128);
    Some(chunk_rows.min(n))
}

#[derive(Clone, Copy)]
pub(super) struct StripDims {
    pub(super) n: usize,
    pub(super) span_start: usize,
    pub(super) span_len: usize,
    pub(super) in_corr: usize,
    pub(super) out_corr: usize,
}

#[derive(Clone, Copy)]
pub(super) enum HanningNoiseSource {
    CalibratedAndObserved,
    CalibratedOnly,
    ObservedOnly,
    Unit,
}

pub(super) fn gather_2d_strip<T>(
    input: &[T],
    output: &mut Vec<T>,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
    zero: T,
) where
    T: Copy + Send + Sync,
{
    let out_chans = bins.len();
    let out_corr = dims.out_corr;
    let in_corr = dims.in_corr;
    let in_row_len = dims.span_len * in_corr;
    let out_row_len = out_chans * out_corr;
    output.resize(dims.n * out_row_len, zero);
    let contiguous_unit = bins_are_contiguous_unit(bins, dims.span_start);
    let run_row = |in_row: &[T], out_row: &mut [T]| match (contiguous_unit, corr_axes) {
        (true, None) => {
            out_row.copy_from_slice(&in_row[..out_row_len]);
        }
        (true, Some(&[a])) => {
            for (dst, src) in out_row.iter_mut().zip(in_row.chunks_exact(in_corr)) {
                *dst = src[a];
            }
        }
        (true, Some(&[a, b])) => {
            for (dst, src) in out_row
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .zip(in_row.chunks_exact(in_corr))
            {
                dst[0] = src[a];
                dst[1] = src[b];
            }
        }
        (true, Some(&[a, b, c, d])) => {
            for (dst, src) in out_row
                .as_chunks_mut::<4>()
                .0
                .iter_mut()
                .zip(in_row.chunks_exact(in_corr))
            {
                dst[0] = src[a];
                dst[1] = src[b];
                dst[2] = src[c];
                dst[3] = src[d];
            }
        }
        (true, Some(axes)) => {
            for (dst, src) in out_row
                .chunks_exact_mut(out_corr)
                .zip(in_row.chunks_exact(in_corr))
            {
                for (c, &in_c) in axes.iter().enumerate() {
                    dst[c] = src[in_c];
                }
            }
        }
        (false, Some(&[a])) => {
            for (out_c, bin) in bins.iter().enumerate() {
                out_row[out_c] = in_row[(bin[0] - dims.span_start) * in_corr + a];
            }
        }
        (false, Some(&[a, b])) => {
            for (out_c, bin) in bins.iter().enumerate() {
                let src_base = (bin[0] - dims.span_start) * in_corr;
                let dst_base = out_c * 2;
                out_row[dst_base] = in_row[src_base + a];
                out_row[dst_base + 1] = in_row[src_base + b];
            }
        }
        (false, Some(axes)) => {
            for (out_c, bin) in bins.iter().enumerate() {
                let src_base = (bin[0] - dims.span_start) * in_corr;
                let dst_base = out_c * out_corr;
                for (c, &in_c) in axes.iter().enumerate() {
                    out_row[dst_base + c] = in_row[src_base + in_c];
                }
            }
        }
        (false, None) => {
            for (out_c, bin) in bins.iter().enumerate() {
                let src = (bin[0] - dims.span_start) * in_corr;
                let dst = out_c * out_corr;
                out_row[dst..dst + out_corr].copy_from_slice(&in_row[src..src + out_corr]);
            }
        }
    };
    if let Some(chunk_rows) = hanning_chunk_rows(dims.n, out_row_len) {
        input
            .par_chunks(chunk_rows * in_row_len)
            .zip(output.par_chunks_mut(chunk_rows * out_row_len))
            .for_each(|(in_chunk, out_chunk)| {
                for (in_row, out_row) in in_chunk
                    .chunks_exact(in_row_len)
                    .zip(out_chunk.chunks_exact_mut(out_row_len))
                {
                    run_row(in_row, out_row);
                }
            });
    } else {
        input
            .chunks_exact(in_row_len)
            .zip(output.chunks_exact_mut(out_row_len))
            .for_each(|(in_row, out_row)| run_row(in_row, out_row));
    }
}

pub(super) fn gather_1d_strip<T: Copy>(
    input: &[T],
    output: &mut Vec<T>,
    corr_axes: &[usize],
    n: usize,
    in_corr: usize,
    zero: T,
) {
    let out_corr = corr_axes.len();
    output.resize(n * out_corr, zero);
    match *corr_axes {
        [a] => {
            for (in_row, out_row) in input.chunks_exact(in_corr).zip(output.iter_mut()) {
                *out_row = in_row[a];
            }
        }
        [a, b] => {
            for (in_row, out_row) in input
                .chunks_exact(in_corr)
                .zip(output.as_chunks_mut::<2>().0.iter_mut())
            {
                out_row[0] = in_row[a];
                out_row[1] = in_row[b];
            }
        }
        [a, b, c, d] => {
            for (in_row, out_row) in input
                .chunks_exact(in_corr)
                .zip(output.as_chunks_mut::<4>().0.iter_mut())
            {
                out_row[0] = in_row[a];
                out_row[1] = in_row[b];
                out_row[2] = in_row[c];
                out_row[3] = in_row[d];
            }
        }
        _ => {
            for (in_row, out_row) in input
                .chunks_exact(in_corr)
                .zip(output.chunks_exact_mut(out_corr))
            {
                for (c, &in_c) in corr_axes.iter().enumerate() {
                    out_row[c] = in_row[in_c];
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_unaveraged_spectra(
    scalar_weight: &[f32],
    scalar_sigma: &[f32],
    in_weight_spec: Option<&[f32]>,
    in_sigma_spec: Option<&[f32]>,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
    corrected_becomes_data: bool,
    out_weight_spec: &mut Vec<f32>,
    out_sigma_spec: &mut Vec<f32>,
) {
    let out_chans = bins.len();
    let out_corr = dims.out_corr;
    let out_row_len = out_chans * out_corr;
    out_weight_spec.resize(dims.n * out_row_len, 0.0);
    out_sigma_spec.resize(dims.n * out_row_len, 0.0);
    let in_row_len = dims.span_len * dims.in_corr;
    let run_row = |(row, (w_out, s_out)): (usize, (&mut [f32], &mut [f32]))| {
        let sw_row = &scalar_weight[row * out_corr..(row + 1) * out_corr];
        let ss_row = &scalar_sigma[row * out_corr..(row + 1) * out_corr];
        let ws_in = in_weight_spec.map(|buf| &buf[row * in_row_len..(row + 1) * in_row_len]);
        let si_in = in_sigma_spec.map(|buf| &buf[row * in_row_len..(row + 1) * in_row_len]);
        for (out_c, bin) in bins.iter().enumerate() {
            let chan = bin[0] - dims.span_start;
            let dst = out_c * out_corr;
            let src = chan * dims.in_corr;
            for c in 0..out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                let w = ws_in.map_or(sw_row[c], |buf| buf[src + in_c]);
                let s = if corrected_becomes_data {
                    sigma_from_weight(w)
                } else {
                    si_in.map_or(ss_row[c], |buf| buf[src + in_c])
                };
                w_out[dst + c] = w;
                s_out[dst + c] = s;
            }
        }
    };
    if dims.n >= PARALLEL_ROWS {
        out_weight_spec
            .par_chunks_exact_mut(out_row_len)
            .zip(out_sigma_spec.par_chunks_exact_mut(out_row_len))
            .enumerate()
            .for_each(run_row);
    } else {
        out_weight_spec
            .chunks_exact_mut(out_row_len)
            .zip(out_sigma_spec.chunks_exact_mut(out_row_len))
            .enumerate()
            .for_each(run_row);
    }
}

pub(super) fn hanning_smooth_strip<T>(
    input: &[T],
    output: &mut Vec<T>,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
    zero: T,
) where
    T: Copy + Default + Add<Output = T> + Mul<f32, Output = T> + Send + Sync,
{
    let out_chans = bins.len();
    let out_corr = dims.out_corr;
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * out_corr;
    output.resize(dims.n * out_row_len, zero);
    let contiguous_unit = corr_axes.is_none() && bins_are_contiguous_unit(bins, dims.span_start);
    let run_row = |in_row: &[T], out_row: &mut [T]| {
        if out_chans < 3 {
            if contiguous_unit {
                out_row.copy_from_slice(&in_row[..out_row_len]);
                return;
            }
            for (out_c, bin) in bins.iter().enumerate() {
                let src = (bin[0] - dims.span_start) * dims.in_corr;
                let dst = out_c * out_corr;
                for c in 0..out_corr {
                    let in_c = corr_axes.map_or(c, |axes| axes[c]);
                    out_row[dst + c] = in_row[src + in_c];
                }
            }
            return;
        }
        if contiguous_unit {
            let last_dst = (out_chans - 1) * out_corr;
            out_row[..out_corr].copy_from_slice(&in_row[..out_corr]);
            out_row[last_dst..out_row_len].copy_from_slice(&in_row[last_dst..out_row_len]);
            for out_c in 1..out_chans - 1 {
                let dst = out_c * out_corr;
                let left = &in_row[dst - out_corr..dst];
                let center = &in_row[dst..dst + out_corr];
                let right = &in_row[dst + out_corr..dst + 2 * out_corr];
                let out = &mut out_row[dst..dst + out_corr];
                for c in 0..out_corr {
                    out[c] = left[c] * HANNING_COEFFS[0]
                        + center[c] * HANNING_COEFFS[1]
                        + right[c] * HANNING_COEFFS[2];
                }
            }
            return;
        }
        let first_src = (bins[0][0] - dims.span_start) * dims.in_corr;
        let last_src = (bins[out_chans - 1][0] - dims.span_start) * dims.in_corr;
        let last_dst = (out_chans - 1) * out_corr;
        for c in 0..out_corr {
            let in_c = corr_axes.map_or(c, |axes| axes[c]);
            out_row[c] = in_row[first_src + in_c];
            out_row[last_dst + c] = in_row[last_src + in_c];
        }
        for out_c in 1..out_chans - 1 {
            let l_src = (bins[out_c - 1][0] - dims.span_start) * dims.in_corr;
            let c_src = (bins[out_c][0] - dims.span_start) * dims.in_corr;
            let r_src = (bins[out_c + 1][0] - dims.span_start) * dims.in_corr;
            let dst = out_c * out_corr;
            for c in 0..out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                out_row[dst + c] = in_row[l_src + in_c] * HANNING_COEFFS[0]
                    + in_row[c_src + in_c] * HANNING_COEFFS[1]
                    + in_row[r_src + in_c] * HANNING_COEFFS[2];
            }
        }
    };
    if let Some(chunk_rows) = hanning_chunk_rows(dims.n, out_row_len) {
        input
            .par_chunks(chunk_rows * in_row_len)
            .zip(output.par_chunks_mut(chunk_rows * out_row_len))
            .for_each(|(in_chunk, out_chunk)| {
                for (in_row, out_row) in in_chunk
                    .chunks_exact(in_row_len)
                    .zip(out_chunk.chunks_exact_mut(out_row_len))
                {
                    run_row(in_row, out_row);
                }
            });
    } else {
        for (in_row, out_row) in input
            .chunks_exact(in_row_len)
            .zip(output.chunks_exact_mut(out_row_len))
        {
            run_row(in_row, out_row);
        }
    }
}

pub(super) fn hanning_flag_strip(
    flag_in: &[bool],
    flag_out: &mut Vec<bool>,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
) {
    let out_chans = bins.len();
    let out_corr = dims.out_corr;
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * out_corr;
    flag_out.resize(dims.n * out_row_len, false);
    let contiguous_unit = corr_axes.is_none() && bins_are_contiguous_unit(bins, dims.span_start);
    let run_row = |in_row: &[bool], out_row: &mut [bool]| {
        if out_chans == 0 {
            return;
        }
        if out_chans < 3 {
            // Matches hanning::flag: apply_interior returns early, then edges are set true.
            out_row[..out_corr].fill(true);
            out_row[(out_chans - 1) * out_corr..out_row_len].fill(true);
            return;
        }
        out_row[..out_corr].fill(true);
        out_row[(out_chans - 1) * out_corr..out_row_len].fill(true);
        if contiguous_unit {
            let end = (out_chans - 1) * out_corr;
            let left = &in_row[..end - out_corr];
            let center = &in_row[out_corr..end];
            let right = &in_row[2 * out_corr..end + out_corr];
            let out = &mut out_row[out_corr..end];
            for i in 0..out.len() {
                out[i] = left[i] || center[i] || right[i];
            }
            return;
        }
        for out_c in 1..out_chans - 1 {
            let l_src = (bins[out_c - 1][0] - dims.span_start) * dims.in_corr;
            let c_src = (bins[out_c][0] - dims.span_start) * dims.in_corr;
            let r_src = (bins[out_c + 1][0] - dims.span_start) * dims.in_corr;
            let dst = out_c * out_corr;
            for c in 0..out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                out_row[dst + c] =
                    in_row[l_src + in_c] || in_row[c_src + in_c] || in_row[r_src + in_c];
            }
        }
    };
    if let Some(chunk_rows) = hanning_chunk_rows(dims.n, out_row_len) {
        flag_in
            .par_chunks(chunk_rows * in_row_len)
            .zip(flag_out.par_chunks_mut(chunk_rows * out_row_len))
            .for_each(|(in_chunk, out_chunk)| {
                for (in_row, out_row) in in_chunk
                    .chunks_exact(in_row_len)
                    .zip(out_chunk.chunks_exact_mut(out_row_len))
                {
                    run_row(in_row, out_row);
                }
            });
    } else {
        for (in_row, out_row) in flag_in
            .chunks_exact(in_row_len)
            .zip(flag_out.chunks_exact_mut(out_row_len))
        {
            run_row(in_row, out_row);
        }
    }
}

pub(super) struct HanningNoiseInputs<'a> {
    pub(super) scalar_weight: &'a [f32],
    pub(super) scalar_sigma: &'a [f32],
    pub(super) weight_spec: Option<&'a [f32]>,
    pub(super) sigma_spec: Option<&'a [f32]>,
    pub(super) flags: &'a [bool],
    pub(super) bins: &'a [Vec<usize>],
    pub(super) corr_axes: Option<&'a [usize]>,
    pub(super) dims: StripDims,
    pub(super) source: HanningNoiseSource,
}

pub(super) struct HanningNoiseOutputs<'a> {
    pub(super) weight: &'a mut Vec<f32>,
    pub(super) sigma: &'a mut Vec<f32>,
    pub(super) weight_spec: Option<&'a mut Vec<f32>>,
    pub(super) sigma_spec: Option<&'a mut Vec<f32>>,
}

/// Filter calibrated weight and observed sigma per row matching `hanning::statistics` bit-for-bit.
pub(super) fn hanning_filter_noise_strip(
    inputs: &HanningNoiseInputs<'_>,
    outputs: &mut HanningNoiseOutputs<'_>,
) {
    let out_chans = inputs.bins.len();
    let out_corr = inputs.dims.out_corr;
    let out_row_len = out_chans * out_corr;
    let n = inputs.dims.n;
    outputs.weight.resize(n * out_corr, 0.0);
    outputs.sigma.resize(n * out_corr, 0.0);
    let need_ws = outputs.weight_spec.is_some();
    let need_ss = outputs.sigma_spec.is_some();
    if let Some(ws) = outputs.weight_spec.as_deref_mut() {
        ws.resize(n * out_row_len, 0.0);
    }
    if let Some(ss) = outputs.sigma_spec.as_deref_mut() {
        ss.resize(n * out_row_len, 0.0);
    }

    let contiguous_unit = bins_are_contiguous_unit(inputs.bins, inputs.dims.span_start);
    let scalar_uniform = inputs.weight_spec.is_none()
        && inputs.sigma_spec.is_none()
        && contiguous_unit
        && !matches!(inputs.source, HanningNoiseSource::CalibratedAndObserved);
    let run_row = |row: usize,
                   w_s: &mut [f32],
                   s_s: &mut [f32],
                   ws: Option<&mut [f32]>,
                   ss: Option<&mut [f32]>| {
        if scalar_uniform {
            filter_row_scalar_uniform(inputs, row, w_s, s_s, ws, ss);
        } else {
            filter_row_pair(inputs, row, contiguous_unit, w_s, s_s, ws, ss);
        }
    };
    let parallel_elements = if need_ws || need_ss {
        out_row_len
    } else {
        out_corr
    };
    if let Some(chunk_rows) = hanning_chunk_rows(n, parallel_elements) {
        let ws_opt = outputs.weight_spec.as_deref_mut();
        let ss_opt = outputs.sigma_spec.as_deref_mut();
        match (ws_opt, ss_opt) {
            (Some(ws_all), Some(ss_all)) => {
                outputs
                    .weight
                    .par_chunks_mut(chunk_rows * out_corr)
                    .zip(outputs.sigma.par_chunks_mut(chunk_rows * out_corr))
                    .zip(ws_all.par_chunks_mut(chunk_rows * out_row_len))
                    .zip(ss_all.par_chunks_mut(chunk_rows * out_row_len))
                    .enumerate()
                    .for_each(|(chunk_idx, (((w_chunk, s_chunk), ws_chunk), ss_chunk))| {
                        let base_row = chunk_idx * chunk_rows;
                        for (offset, (((w_s, s_s), ws), ss)) in w_chunk
                            .chunks_exact_mut(out_corr)
                            .zip(s_chunk.chunks_exact_mut(out_corr))
                            .zip(ws_chunk.chunks_exact_mut(out_row_len))
                            .zip(ss_chunk.chunks_exact_mut(out_row_len))
                            .enumerate()
                        {
                            run_row(base_row + offset, w_s, s_s, Some(ws), Some(ss));
                        }
                    });
            }
            (Some(ws_all), None) => {
                outputs
                    .weight
                    .par_chunks_mut(chunk_rows * out_corr)
                    .zip(outputs.sigma.par_chunks_mut(chunk_rows * out_corr))
                    .zip(ws_all.par_chunks_mut(chunk_rows * out_row_len))
                    .enumerate()
                    .for_each(|(chunk_idx, ((w_chunk, s_chunk), ws_chunk))| {
                        let base_row = chunk_idx * chunk_rows;
                        for (offset, ((w_s, s_s), ws)) in w_chunk
                            .chunks_exact_mut(out_corr)
                            .zip(s_chunk.chunks_exact_mut(out_corr))
                            .zip(ws_chunk.chunks_exact_mut(out_row_len))
                            .enumerate()
                        {
                            run_row(base_row + offset, w_s, s_s, Some(ws), None);
                        }
                    });
            }
            (None, Some(ss_all)) => {
                outputs
                    .weight
                    .par_chunks_mut(chunk_rows * out_corr)
                    .zip(outputs.sigma.par_chunks_mut(chunk_rows * out_corr))
                    .zip(ss_all.par_chunks_mut(chunk_rows * out_row_len))
                    .enumerate()
                    .for_each(|(chunk_idx, ((w_chunk, s_chunk), ss_chunk))| {
                        let base_row = chunk_idx * chunk_rows;
                        for (offset, ((w_s, s_s), ss)) in w_chunk
                            .chunks_exact_mut(out_corr)
                            .zip(s_chunk.chunks_exact_mut(out_corr))
                            .zip(ss_chunk.chunks_exact_mut(out_row_len))
                            .enumerate()
                        {
                            run_row(base_row + offset, w_s, s_s, None, Some(ss));
                        }
                    });
            }
            (None, None) => {
                outputs
                    .weight
                    .par_chunks_mut(chunk_rows * out_corr)
                    .zip(outputs.sigma.par_chunks_mut(chunk_rows * out_corr))
                    .enumerate()
                    .for_each(|(chunk_idx, (w_chunk, s_chunk))| {
                        let base_row = chunk_idx * chunk_rows;
                        for (offset, (w_s, s_s)) in w_chunk
                            .chunks_exact_mut(out_corr)
                            .zip(s_chunk.chunks_exact_mut(out_corr))
                            .enumerate()
                        {
                            run_row(base_row + offset, w_s, s_s, None, None);
                        }
                    });
            }
        }
    } else {
        let mut ws_opt = outputs.weight_spec.as_deref_mut();
        let mut ss_opt = outputs.sigma_spec.as_deref_mut();
        for (row, (w_s, s_s)) in outputs
            .weight
            .chunks_exact_mut(out_corr)
            .zip(outputs.sigma.chunks_exact_mut(out_corr))
            .enumerate()
        {
            let ws = ws_opt
                .as_deref_mut()
                .map(|buf| &mut buf[row * out_row_len..(row + 1) * out_row_len]);
            let ss = ss_opt
                .as_deref_mut()
                .map(|buf| &mut buf[row * out_row_len..(row + 1) * out_row_len]);
            run_row(row, w_s, s_s, ws, ss);
        }
    }
}

/// Bit-exact fast path when every channel in a row shares one weight/sigma
/// (no `WEIGHT_SPECTRUM` or `SIGMA_SPECTRUM`, contiguous unit bins, single
/// noise source). Hoists the triplet division out of the channel loop.
fn filter_row_scalar_uniform(
    inputs: &HanningNoiseInputs<'_>,
    row: usize,
    out_w_scalar: &mut [f32],
    out_s_scalar: &mut [f32],
    mut out_w_spec: Option<&mut [f32]>,
    mut out_s_spec: Option<&mut [f32]>,
) {
    let dims = inputs.dims;
    let out_chans = inputs.bins.len();
    let out_corr = dims.out_corr;
    if out_chans == 0 {
        out_w_scalar.fill(0.0);
        out_s_scalar.fill(0.0);
        return;
    }
    let in_corr = dims.in_corr;
    let in_row_len = dims.span_len * in_corr;
    let flag_row = &inputs.flags[row * in_row_len..(row + 1) * in_row_len];
    let sw_row = &inputs.scalar_weight[row * out_corr..(row + 1) * out_corr];
    let ss_row = &inputs.scalar_sigma[row * out_corr..(row + 1) * out_corr];
    for c in 0..out_corr {
        let in_c = inputs.corr_axes.map_or(c, |axes| axes[c]);
        let w = match inputs.source {
            HanningNoiseSource::CalibratedOnly => sw_row[c],
            HanningNoiseSource::ObservedOnly => weight_from_sigma(ss_row[c]),
            HanningNoiseSource::Unit => 1.0,
            HanningNoiseSource::CalibratedAndObserved => unreachable!("guarded by scalar_uniform"),
        };
        let edge_s = sigma_from_weight(w);
        let (w_nonpos, interior_w) = filter_triplet([w, w, w], [false, false, false]);
        let interior_s = sigma_from_weight(interior_w);
        let (mut w_sum, mut w_usum, mut w_ucnt) = (0.0_f32, 0.0_f32, 0_usize);
        let (mut s_sum, mut s_usum, mut s_ucnt) = (0.0_f32, 0.0_f32, 0_usize);
        if let Some(ws) = out_w_spec.as_deref_mut() {
            ws[c] = w;
        }
        if let Some(ss) = out_s_spec.as_deref_mut() {
            ss[c] = edge_s;
        }
        w_sum += w;
        s_sum += edge_s;
        if out_chans > 1 {
            let mut fl = flag_row[in_c];
            let mut fc = flag_row[in_corr + in_c];
            let has_spec = out_w_spec.is_some() || out_s_spec.is_some();
            if has_spec {
                for ch in 1..(out_chans - 1) {
                    let fn_flag = flag_row[(ch + 1) * in_corr + in_c];
                    let dst = ch * out_corr + c;
                    if let Some(ws) = out_w_spec.as_deref_mut() {
                        ws[dst] = interior_w;
                    }
                    if let Some(ss) = out_s_spec.as_deref_mut() {
                        ss[dst] = interior_s;
                    }
                    w_sum += interior_w;
                    s_sum += interior_s;
                    if !(w_nonpos || fl || fc || fn_flag) {
                        w_usum += interior_w;
                        w_ucnt += 1;
                        s_usum += interior_s;
                        s_ucnt += 1;
                    }
                    fl = fc;
                    fc = fn_flag;
                }
            } else {
                // No spectral outputs requested: avoid per-channel writes and
                // accumulate the exact unflagged interior count in order.
                for ch in 1..(out_chans - 1) {
                    let fn_flag = flag_row[(ch + 1) * in_corr + in_c];
                    w_sum += interior_w;
                    s_sum += interior_s;
                    if !(w_nonpos || fl || fc || fn_flag) {
                        w_usum += interior_w;
                        w_ucnt += 1;
                        s_usum += interior_s;
                        s_ucnt += 1;
                    }
                    fl = fc;
                    fc = fn_flag;
                }
            }
            let last = (out_chans - 1) * out_corr + c;
            if let Some(ws) = out_w_spec.as_deref_mut() {
                ws[last] = w;
            }
            if let Some(ss) = out_s_spec.as_deref_mut() {
                ss[last] = edge_s;
            }
            w_sum += w;
            s_sum += edge_s;
        }
        out_w_scalar[c] = if w_ucnt == 0 {
            w_sum / out_chans as f32
        } else {
            w_usum / w_ucnt as f32
        };
        out_s_scalar[c] = if s_ucnt == 0 {
            s_sum / out_chans as f32
        } else {
            s_usum / s_ucnt as f32
        };
    }
}

fn filter_row_pair(
    inputs: &HanningNoiseInputs<'_>,
    row: usize,
    contiguous_unit: bool,
    out_w_scalar: &mut [f32],
    out_s_scalar: &mut [f32],
    mut out_w_spec: Option<&mut [f32]>,
    mut out_s_spec: Option<&mut [f32]>,
) {
    let dims = inputs.dims;
    let out_chans = inputs.bins.len();
    let out_corr = dims.out_corr;
    if out_chans == 0 {
        out_w_scalar.fill(0.0);
        out_s_scalar.fill(0.0);
        return;
    }
    let in_row_len = dims.span_len * dims.in_corr;
    let flag_row = &inputs.flags[row * in_row_len..(row + 1) * in_row_len];
    let sw_row = &inputs.scalar_weight[row * out_corr..(row + 1) * out_corr];
    let ss_row = &inputs.scalar_sigma[row * out_corr..(row + 1) * out_corr];
    let ws_in = inputs
        .weight_spec
        .map(|buf| &buf[row * in_row_len..(row + 1) * in_row_len]);
    let si_in = inputs
        .sigma_spec
        .map(|buf| &buf[row * in_row_len..(row + 1) * in_row_len]);
    let paired = matches!(inputs.source, HanningNoiseSource::CalibratedAndObserved);

    let sample_pair = |chan_idx: usize, c: usize, in_c: usize| -> (f32, f32, bool) {
        let chan = if contiguous_unit {
            chan_idx
        } else {
            inputs.bins[chan_idx][0] - dims.span_start
        };
        let off = chan * dims.in_corr + in_c;
        let flagged = flag_row[off];
        let cal = || ws_in.map_or(sw_row[c], |buf| buf[off]);
        let obs = || weight_from_sigma(si_in.map_or(ss_row[c], |buf| buf[off]));
        let (w, o) = match inputs.source {
            HanningNoiseSource::CalibratedAndObserved => (cal(), obs()),
            HanningNoiseSource::CalibratedOnly => {
                let v = cal();
                (v, v)
            }
            HanningNoiseSource::ObservedOnly => {
                let v = obs();
                (v, v)
            }
            HanningNoiseSource::Unit => (1.0, 1.0),
        };
        (w, o, flagged)
    };

    for c in 0..out_corr {
        let in_c = inputs.corr_axes.map_or(c, |axes| axes[c]);
        let (mut w_sum, mut w_usum, mut w_ucnt) = (0.0_f32, 0.0_f32, 0_usize);
        let (mut s_sum, mut s_usum, mut s_ucnt) = (0.0_f32, 0.0_f32, 0_usize);
        let (mut wl, mut ol) = (0.0_f32, 0.0_f32);
        let (mut wc, mut oc, mut fc) = sample_pair(0, c, in_c);
        let mut fl = false;
        for ch in 0..out_chans {
            let (mut w_out, mut o_out) = (wc, oc);
            let (wn, on, fn_flag) = if ch + 1 < out_chans {
                sample_pair(ch + 1, c, in_c)
            } else {
                (0.0, 0.0, false)
            };
            let s_out = if ch > 0 && ch + 1 < out_chans {
                let (wf, w_var) = filter_triplet([wl, wc, wn], [fl, fc, fn_flag]);
                let (of, o_var) = if paired {
                    filter_triplet([ol, oc, on], [fl, fc, fn_flag])
                } else {
                    (wf, w_var)
                };
                w_out = w_var;
                o_out = o_var;
                let s_out = sigma_from_weight(o_out);
                if !wf {
                    w_usum += w_out;
                    w_ucnt += 1;
                }
                if !of {
                    s_usum += s_out;
                    s_ucnt += 1;
                }
                s_out
            } else {
                sigma_from_weight(o_out)
            };
            let dst = ch * out_corr + c;
            if let Some(ws) = out_w_spec.as_deref_mut() {
                ws[dst] = w_out;
            }
            if let Some(ss) = out_s_spec.as_deref_mut() {
                ss[dst] = s_out;
            }
            w_sum += w_out;
            s_sum += s_out;
            wl = wc;
            ol = oc;
            fl = fc;
            wc = wn;
            oc = on;
            fc = fn_flag;
        }
        out_w_scalar[c] = if w_ucnt == 0 {
            w_sum / out_chans as f32
        } else {
            w_usum / w_ucnt as f32
        };
        out_s_scalar[c] = if s_ucnt == 0 {
            s_sum / out_chans as f32
        } else {
            s_usum / s_ucnt as f32
        };
    }
}

#[inline]
fn filter_triplet(inputs: [f32; 3], masks: [bool; 3]) -> (bool, f32) {
    let mut variance = 0.0_f32;
    let mut flagged = false;
    for ((weight, coeff), mask) in inputs.into_iter().zip(HANNING_COEFFS).zip(masks) {
        if weight <= f32::MIN_POSITIVE {
            flagged = true;
        } else {
            variance += coeff * coeff / weight;
        }
        flagged |= mask;
    }
    let output = if variance > f32::MIN_POSITIVE {
        variance.recip()
    } else {
        variance
    };
    (flagged, output)
}

pub(super) fn average_task_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    (flags, bins, corr_axes): (&[bool], &[Vec<usize>], Option<&[usize]>),
    (bin_flagged, bin_weights): (&[bool], &[[f32; 3]]),
    (weight_in, sigma_in): (&[f32], &[f32]),
    dims: StripDims,
    kind: WeightKind,
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T> + Send + Sync,
{
    let out_chans = bins.len();
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * dims.out_corr;
    let bin_row_len = dims.out_corr * out_chans;
    output.resize(dims.n * out_row_len, T::default());
    let run_row = |(row, out_row): (usize, &mut [T])| {
        let in_row = &input[row * in_row_len..(row + 1) * in_row_len];
        let f_row = &flags[row * in_row_len..(row + 1) * in_row_len];
        let bf_row = &bin_flagged[row * bin_row_len..(row + 1) * bin_row_len];
        let bw_row = &bin_weights[row * bin_row_len..(row + 1) * bin_row_len];
        for c in 0..dims.out_corr {
            let in_c = corr_axes.map_or(c, |axes| axes[c]);
            let scalar_w = match kind {
                WeightKind::Observed => weight_from_sigma(sigma_in[row * dims.in_corr + in_c]),
                WeightKind::Calibrated => weight_in[row * dims.in_corr + in_c],
                WeightKind::Unit => 1.0,
            };
            for (out_c, bin) in bins.iter().enumerate() {
                let row_bin_offset = c * out_chans + out_c;
                let flagged = bf_row[row_bin_offset];
                let normalization = bw_row[row_bin_offset][kind as usize];
                let out_idx = out_c * dims.out_corr + c;
                if normalization > 0.0 {
                    let mut sum = T::default();
                    for &chan in bin {
                        let in_idx = (chan - dims.span_start) * dims.in_corr + in_c;
                        if f_row[in_idx] == flagged {
                            sum += in_row[in_idx] * scalar_w;
                        }
                    }
                    out_row[out_idx] = sum / normalization;
                } else {
                    out_row[out_idx] = T::default();
                }
            }
        }
    };
    if dims.n >= PARALLEL_ROWS {
        output
            .par_chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    } else {
        output
            .chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    }
}

pub(super) fn average_legacy_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    flags: &[bool],
    totals: &[f64],
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T> + Send + Sync,
{
    let out_chans = bins.len();
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * dims.out_corr;
    output.resize(dims.n * out_row_len, T::default());
    let run_row = |(row, out_row): (usize, &mut [T])| {
        let in_row = &input[row * in_row_len..(row + 1) * in_row_len];
        let f_row = &flags[row * in_row_len..(row + 1) * in_row_len];
        let tot_row = &totals[row * out_row_len..(row + 1) * out_row_len];
        for (out_c, bin) in bins.iter().enumerate() {
            for c in 0..dims.out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                let out_idx = out_c * dims.out_corr + c;
                let total = tot_row[out_idx];
                if total <= 0.0 {
                    out_row[out_idx] = T::default();
                    continue;
                }
                let mut sum = T::default();
                for &chan in bin {
                    let in_idx = (chan - dims.span_start) * dims.in_corr + in_c;
                    if !f_row[in_idx] {
                        sum += in_row[in_idx] * 1.0_f32;
                    }
                }
                out_row[out_idx] = sum / (total as f32);
            }
        }
    };
    if dims.n >= PARALLEL_ROWS {
        output
            .par_chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    } else {
        output
            .chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    }
}

#[cfg(test)]
mod tests {
    use casa_core::ArrayValue;
    use casa_ms::schema::main_table::OptionalMainColumn;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};
    use num_complex::Complex32;

    use super::*;
    use crate::transform::channel_average::SpectrumCells;
    use crate::transform::hanning;
    use crate::transform::visibility_columns::{VisibilityColumns, VisibilityCopy};

    #[test]
    fn fast_hanning_matches_fallback_bit_for_bit() {
        for (n, nchan) in [(40_usize, 8_usize), (72_usize, 64_usize)] {
            check_hanning_case(n, nchan);
        }
    }

    fn check_hanning_case(n: usize, nchan: usize) {
        let in_corr = 4_usize;
        let bins: Vec<Vec<usize>> = (0..nchan).map(|c| vec![c]).collect();

        let vis_in: Vec<Complex32> = (0..n * nchan * in_corr)
            .map(|i| Complex32::new((i as f32) * 0.125 - 2.0, ((i * 7) % 19) as f32 * 0.25))
            .collect();
        let flag_in: Vec<bool> = (0..n * nchan * in_corr)
            .map(|i| i % 11 == 0 || i % 29 == 3)
            .collect();
        let weight_in: Vec<f32> = (0..n * in_corr)
            .map(|i| {
                if i % 9 == 0 {
                    0.0
                } else {
                    1.0 + (i % 5) as f32 * 0.5
                }
            })
            .collect();
        let sigma_in: Vec<f32> = (0..n * in_corr)
            .map(|i| {
                if i % 7 == 0 {
                    0.0
                } else {
                    0.5 + (i % 4) as f32 * 0.25
                }
            })
            .collect();
        let weight_spec_in: Vec<f32> = (0..n * nchan * in_corr)
            .map(|i| {
                if i % 13 == 0 {
                    0.0
                } else {
                    0.25 + (i % 6) as f32 * 0.5
                }
            })
            .collect();
        let sigma_spec_in: Vec<f32> = (0..n * nchan * in_corr)
            .map(|i| {
                if i % 17 == 0 {
                    0.0
                } else {
                    0.4 + (i % 5) as f32 * 0.3
                }
            })
            .collect();

        let cases = [
            (
                vec![OptionalMainColumn::Data],
                HanningNoiseSource::ObservedOnly,
                false,
                None,
            ),
            (
                vec![OptionalMainColumn::CorrectedData],
                HanningNoiseSource::CalibratedOnly,
                true,
                None,
            ),
            (
                vec![OptionalMainColumn::Data, OptionalMainColumn::CorrectedData],
                HanningNoiseSource::CalibratedAndObserved,
                true,
                Some(&[0_usize, 3][..]),
            ),
            (
                vec![OptionalMainColumn::ModelData],
                HanningNoiseSource::Unit,
                false,
                Some(&[1_usize, 2][..]),
            ),
        ];

        for (cols, source, with_spectra, corr_axes) in cases {
            let out_corr = corr_axes.map_or(in_corr, <[usize]>::len);
            let dims = StripDims {
                n,
                span_start: 0,
                span_len: nchan,
                in_corr,
                out_corr,
            };
            let sw_sel = if let Some(axes) = corr_axes {
                let mut out = Vec::new();
                gather_1d_strip(&weight_in, &mut out, axes, n, in_corr, 0.0);
                out
            } else {
                weight_in.clone()
            };
            let ss_sel = if let Some(axes) = corr_axes {
                let mut out = Vec::new();
                gather_1d_strip(&sigma_in, &mut out, axes, n, in_corr, 0.0);
                out
            } else {
                sigma_in.clone()
            };
            let (mut w_out, mut s_out, mut ws_out, mut ss_out) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            hanning_filter_noise_strip(
                &HanningNoiseInputs {
                    scalar_weight: &sw_sel,
                    scalar_sigma: &ss_sel,
                    weight_spec: with_spectra.then_some(weight_spec_in.as_slice()),
                    sigma_spec: with_spectra.then_some(sigma_spec_in.as_slice()),
                    flags: &flag_in,
                    bins: &bins,
                    corr_axes,
                    dims,
                    source,
                },
                &mut HanningNoiseOutputs {
                    weight: &mut w_out,
                    sigma: &mut s_out,
                    weight_spec: Some(&mut ws_out),
                    sigma_spec: Some(&mut ss_out),
                },
            );
            let (mut w_scalar_only, mut s_scalar_only) = (Vec::new(), Vec::new());
            hanning_filter_noise_strip(
                &HanningNoiseInputs {
                    scalar_weight: &sw_sel,
                    scalar_sigma: &ss_sel,
                    weight_spec: with_spectra.then_some(weight_spec_in.as_slice()),
                    sigma_spec: with_spectra.then_some(sigma_spec_in.as_slice()),
                    flags: &flag_in,
                    bins: &bins,
                    corr_axes,
                    dims,
                    source,
                },
                &mut HanningNoiseOutputs {
                    weight: &mut w_scalar_only,
                    sigma: &mut s_scalar_only,
                    weight_spec: None,
                    sigma_spec: None,
                },
            );
            assert_eq!(w_scalar_only.len(), w_out.len());
            assert_eq!(s_scalar_only.len(), s_out.len());
            for (got, exp) in w_scalar_only.iter().zip(&w_out) {
                assert_eq!(got.to_bits(), exp.to_bits());
            }
            for (got, exp) in s_scalar_only.iter().zip(&s_out) {
                assert_eq!(got.to_bits(), exp.to_bits());
            }
            let mut vis_out = Vec::new();
            hanning_smooth_strip(
                &vis_in,
                &mut vis_out,
                &bins,
                corr_axes,
                dims,
                Complex32::default(),
            );
            let mut flag_out = Vec::new();
            hanning_flag_strip(&flag_in, &mut flag_out, &bins, corr_axes, dims);

            let visibility = VisibilityColumns::from_copies(
                cols.into_iter()
                    .map(|c| VisibilityCopy {
                        source: c,
                        output: c,
                    })
                    .collect(),
            );
            assert_rows_match_hanning_ref(
                &vis_in,
                &flag_in,
                (&weight_spec_in, &sigma_spec_in),
                (&sw_sel, &ss_sel),
                (&w_out, &s_out, &ws_out, &ss_out),
                (&vis_out, &flag_out),
                (&bins, corr_axes, dims, with_spectra, &visibility),
            );
        }
    }

    type RowHanningInputs<'a> = (&'a [f32], &'a [f32]);
    type RowHanningOutputs<'a> = (&'a [f32], &'a [f32], &'a [f32], &'a [f32]);
    type RowHanningSpec<'a> = (
        &'a [Vec<usize>],
        Option<&'a [usize]>,
        StripDims,
        bool,
        &'a VisibilityColumns,
    );

    fn assert_rows_match_hanning_ref(
        vis_in: &[Complex32],
        flag_in: &[bool],
        (weight_spec_in, sigma_spec_in): RowHanningInputs<'_>,
        (sw_sel, ss_sel): RowHanningInputs<'_>,
        (w_out, s_out, ws_out, ss_out): RowHanningOutputs<'_>,
        (vis_out, flag_out): (&[Complex32], &[bool]),
        (bins, corr_axes, dims, with_spectra, visibility): RowHanningSpec<'_>,
    ) {
        let (n, in_corr, out_corr, nchan) = (dims.n, dims.in_corr, dims.out_corr, bins.len());
        let in_row_len = nchan * in_corr;
        let out_row_len = nchan * out_corr;
        for r in 0..n {
            let mut row_v = Vec::with_capacity(out_row_len);
            let mut row_f = Vec::with_capacity(out_row_len);
            let mut row_ws = Vec::with_capacity(out_row_len);
            let mut row_ss = Vec::with_capacity(out_row_len);
            for ch in 0..nchan {
                for c in 0..out_corr {
                    let ic = corr_axes.map_or(c, |a| a[c]);
                    let idx = r * in_row_len + ch * in_corr + ic;
                    row_v.push(vis_in[idx]);
                    row_f.push(flag_in[idx]);
                    row_ws.push(weight_spec_in[idx]);
                    row_ss.push(sigma_spec_in[idx]);
                }
            }
            let shape = IxDyn(&[out_corr, nchan]).f();
            let mut ref_v =
                ArrayValue::Complex32(ArrayD::from_shape_vec(shape.clone(), row_v).unwrap());
            let mut ref_f = ArrayValue::Bool(ArrayD::from_shape_vec(shape.clone(), row_f).unwrap());
            let ref_sw = ArrayValue::Float32(
                ArrayD::from_shape_vec(
                    IxDyn(&[out_corr]),
                    sw_sel[r * out_corr..(r + 1) * out_corr].to_vec(),
                )
                .unwrap(),
            );
            let ref_ss = ArrayValue::Float32(
                ArrayD::from_shape_vec(
                    IxDyn(&[out_corr]),
                    ss_sel[r * out_corr..(r + 1) * out_corr].to_vec(),
                )
                .unwrap(),
            );
            let ref_ws_cell = with_spectra.then(|| {
                ArrayValue::Float32(ArrayD::from_shape_vec(shape.clone(), row_ws).unwrap())
            });
            let ref_ss_cell = with_spectra.then(|| {
                ArrayValue::Float32(ArrayD::from_shape_vec(shape.clone(), row_ss).unwrap())
            });
            let stats = hanning::statistics(
                &(ref_sw, ref_ss),
                SpectrumCells {
                    weight: ref_ws_cell.as_ref(),
                    sigma: ref_ss_cell.as_ref(),
                },
                &ref_f,
                bins,
                None,
                visibility,
                false,
            )
            .unwrap();
            hanning::flag(&mut ref_f);
            hanning::smooth(&mut ref_v, &[out_corr, nchan]).unwrap();

            let got_w = &w_out[r * out_corr..(r + 1) * out_corr];
            let got_s = &s_out[r * out_corr..(r + 1) * out_corr];
            let got_ws = &ws_out[r * out_row_len..(r + 1) * out_row_len];
            let got_ss = &ss_out[r * out_row_len..(r + 1) * out_row_len];
            let got_v = &vis_out[r * out_row_len..(r + 1) * out_row_len];
            let got_f = &flag_out[r * out_row_len..(r + 1) * out_row_len];

            let ArrayValue::Float32(rw) = stats.weight else {
                panic!()
            };
            let ArrayValue::Float32(rs) = stats.sigma else {
                panic!()
            };
            let ArrayValue::Float32(rws) = stats.weight_spectrum else {
                panic!()
            };
            let ArrayValue::Float32(rss) = stats.sigma_spectrum else {
                panic!()
            };
            let ArrayValue::Complex32(rv) = ref_v else {
                panic!()
            };
            let ArrayValue::Bool(rf) = ref_f else {
                panic!()
            };

            for c in 0..out_corr {
                assert_eq!(got_w[c].to_bits(), rw[[c]].to_bits());
                assert_eq!(got_s[c].to_bits(), rs[[c]].to_bits());
            }
            for ch in 0..nchan {
                for c in 0..out_corr {
                    let idx = ch * out_corr + c;
                    assert_eq!(got_ws[idx].to_bits(), rws[[c, ch]].to_bits());
                    assert_eq!(got_ss[idx].to_bits(), rss[[c, ch]].to_bits());
                    assert_eq!(got_v[idx].re.to_bits(), rv[[c, ch]].re.to_bits());
                    assert_eq!(got_v[idx].im.to_bits(), rv[[c, ch]].im.to_bits());
                    assert_eq!(got_f[idx], rf[[c, ch]]);
                }
            }
        }
    }

    #[test]
    fn fast_gather_and_unaveraged_spectra_match_fallback_bit_for_bit() {
        let n = 72_usize; // Exercises rayon parallel path (>= 64).
        let in_corr = 4_usize;
        let span_len = 6_usize;
        let bins = vec![vec![1_usize], vec![3], vec![5]];
        let corr_axes = [0_usize, 3];
        let out_corr = corr_axes.len();
        let dims = StripDims {
            n,
            span_start: 1,
            span_len,
            in_corr,
            out_corr,
        };
        let vis_in: Vec<Complex32> = (0..n * span_len * in_corr)
            .map(|i| Complex32::new(i as f32 * 0.25, -(i as f32) * 0.125))
            .collect();
        let sw_in: Vec<f32> = (0..n * in_corr).map(|i| 1.0 + i as f32 * 0.5).collect();
        let ss_in: Vec<f32> = (0..n * in_corr).map(|i| 0.5 + i as f32 * 0.25).collect();
        let ws_in: Vec<f32> = (0..n * span_len * in_corr)
            .map(|i| {
                if i % 11 == 0 {
                    0.0
                } else {
                    2.0 + i as f32 * 0.1
                }
            })
            .collect();

        let (mut vis_out, mut sw_out, mut ss_out, mut ws_out, mut ss_spec_out) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        gather_2d_strip(
            &vis_in,
            &mut vis_out,
            &bins,
            Some(&corr_axes),
            dims,
            Complex32::default(),
        );
        gather_1d_strip(&sw_in, &mut sw_out, &corr_axes, n, in_corr, 0.0);
        gather_1d_strip(&ss_in, &mut ss_out, &corr_axes, n, in_corr, 0.0);
        build_unaveraged_spectra(
            &sw_out,
            &ss_out,
            Some(&ws_in),
            None,
            &bins,
            Some(&corr_axes),
            dims,
            true,
            &mut ws_out,
            &mut ss_spec_out,
        );
        let out_chans = bins.len();
        for r in 0..n {
            for (oc, bin) in bins.iter().enumerate() {
                for (c, &ic) in corr_axes.iter().enumerate() {
                    let src = (r * span_len + (bin[0] - dims.span_start)) * in_corr + ic;
                    let dst = (r * out_chans + oc) * out_corr + c;
                    assert_eq!(vis_out[dst].re.to_bits(), vis_in[src].re.to_bits());
                    assert_eq!(vis_out[dst].im.to_bits(), vis_in[src].im.to_bits());
                    assert_eq!(ws_out[dst].to_bits(), ws_in[src].to_bits());
                    assert_eq!(
                        ss_spec_out[dst].to_bits(),
                        sigma_from_weight(ws_in[src]).to_bits()
                    );
                }
            }
        }
    }

    #[test]
    fn gather_2d_strip_specializes_contiguous_corr_subsets() {
        let n = 80_usize;
        let span_len = 8_usize;
        let in_corr = 4_usize;
        let bins: Vec<Vec<usize>> = (0..span_len).map(|c| vec![c]).collect();
        let input: Vec<u32> = (0..(n * span_len * in_corr) as u32).collect();
        let cases: [&[usize]; 4] = [&[2], &[0, 3], &[3, 1, 2, 0], &[0, 1, 2]];
        for axes in cases {
            let dims = StripDims {
                n,
                span_start: 0,
                span_len,
                in_corr,
                out_corr: axes.len(),
            };
            let mut out = Vec::new();
            gather_2d_strip(&input, &mut out, &bins, Some(axes), dims, 0);
            for r in 0..n {
                for ch in 0..span_len {
                    for (oc, &ic) in axes.iter().enumerate() {
                        let got = out[(r * span_len + ch) * axes.len() + oc];
                        let exp = input[(r * span_len + ch) * in_corr + ic];
                        assert_eq!(got, exp, "axes={axes:?} r={r} ch={ch} oc={oc}");
                    }
                }
            }
            let mut scalar_out = Vec::new();
            let sw: Vec<u32> = (0..(n * in_corr) as u32).collect();
            gather_1d_strip(&sw, &mut scalar_out, axes, n, in_corr, 0);
            for r in 0..n {
                for (oc, &ic) in axes.iter().enumerate() {
                    assert_eq!(scalar_out[r * axes.len() + oc], sw[r * in_corr + ic]);
                }
            }
        }
    }
}
