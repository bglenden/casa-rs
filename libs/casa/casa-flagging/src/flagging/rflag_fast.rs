// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fast rectangular stored-correlation kernels and parallel histogram helpers for RFlag.

use std::collections::BTreeMap;

use super::correlation::ClipProjection;
use super::rflag::{
    ChannelHistogram, RFlagHistograms, RFlagSpectralStats, RFlagThresholds, RflagContext,
    rflag_clamped_deviation, rflag_time_window_at, rflag_time_windows,
};
use super::tfcrop::{TfcropFitMasks, median_in_place};
use super::{FieldSpwKey, Sample};

/// Rectangular `[n_rows][n_corr][n_chan]` layout descriptor for a baseline's `Sample` slice.
pub(super) struct RectSampleGrid {
    pub(super) n_rows: usize,
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    pub(super) corr_ids: Vec<usize>,
}

impl RectSampleGrid {
    pub(super) fn detect(group: &[Sample]) -> Option<Self> {
        let first = group.first()?;
        let n_chan = group
            .iter()
            .take_while(|s| s.row == first.row && s.corr == first.corr)
            .count();
        if n_chan == 0 {
            return None;
        }
        let row_len = group.iter().take_while(|s| s.row == first.row).count();
        if row_len == 0 || !row_len.is_multiple_of(n_chan) {
            return None;
        }
        let n_corr = row_len / n_chan;
        if !group.len().is_multiple_of(row_len) {
            return None;
        }
        let n_rows = group.len() / row_len;
        let first_row = &group[..row_len];
        let mut corr_ids = Vec::with_capacity(n_corr);
        for c in 0..n_corr {
            let cid = first_row[c * n_chan].corr;
            if c > 0 && cid <= corr_ids[c - 1] {
                return None;
            }
            corr_ids.push(cid);
        }
        for k in 1..n_chan {
            if first_row[k].chan <= first_row[k - 1].chan {
                return None;
            }
        }
        for t in 0..n_rows {
            let row_slice = &group[t * row_len..(t + 1) * row_len];
            let expected_row = row_slice[0].row;
            for (c, &cid) in corr_ids.iter().enumerate() {
                for k in 0..n_chan {
                    let s = &row_slice[c * n_chan + k];
                    if s.row != expected_row || s.corr != cid || s.chan != first_row[k].chan {
                        return None;
                    }
                }
            }
        }
        Some(Self {
            n_rows,
            n_corr,
            n_chan,
            corr_ids,
        })
    }

    #[inline]
    pub(super) fn corr_slot(&self, corr: usize) -> Option<usize> {
        self.corr_ids.binary_search(&corr).ok()
    }
}

/// Fast rectangular stored-correlation histogram accumulation (returns `false` to fall back).
pub(super) fn accumulate_rect_stored_histograms(
    group: &[Sample],
    projections: &[ClipProjection],
    histograms: &mut RFlagHistograms,
    window_size: usize,
    context: RflagContext<'_>,
) -> bool {
    if !context.model_roundoff.is_empty() {
        return false;
    }
    let Some(grid) = RectSampleGrid::detect(group) else {
        return false;
    };
    let mut corr_slots = Vec::with_capacity(projections.len());
    for &proj in projections {
        let ClipProjection::Stored(corr) = proj else {
            return false;
        };
        let Some(slot) = grid.corr_slot(corr) else {
            continue;
        };
        corr_slots.push(slot);
    }
    if corr_slots.is_empty() {
        return true;
    }

    let first = &group[0];
    let key: FieldSpwKey = (first.field, first.spw);
    let time_hist = histograms
        .time
        .entry(key)
        .or_insert_with(|| ChannelHistogram::new(grid.n_chan));
    let mut real_buf = Vec::with_capacity(grid.n_chan);
    let mut imag_buf = Vec::with_capacity(grid.n_chan);

    for &c_slot in &corr_slots {
        for k in 0..grid.n_chan {
            for (start, stop) in rflag_time_windows(grid.n_rows, window_size) {
                if let Some(value) = rflag_time_std_strided(
                    group,
                    grid.n_corr,
                    grid.n_chan,
                    c_slot,
                    k,
                    start,
                    stop,
                    context.casa_arithmetic,
                ) {
                    time_hist.add(k, value);
                }
            }
        }
    }

    let freq_hist = histograms
        .freq
        .entry(key)
        .or_insert_with(|| ChannelHistogram::new(grid.n_chan));
    for &c_slot in &corr_slots {
        for t in 0..grid.n_rows {
            let row_slice = row_corr_slice(group, grid.n_corr, grid.n_chan, t, c_slot);
            let stats = spectral_stats_reuse(
                row_slice,
                context.casa_arithmetic,
                &mut real_buf,
                &mut imag_buf,
            );
            for (k, sample) in row_slice.iter().enumerate() {
                if sample.flag {
                    continue;
                }
                if stats.sum_weight_real > 0.0 {
                    freq_hist.add(k, (sample.real - stats.average_real).abs());
                }
                if stats.sum_weight_imag > 0.0 {
                    freq_hist.add(k, (sample.imag - stats.average_imag).abs());
                }
            }
        }
    }
    true
}

/// Fast rectangular stored-correlation flagging (returns `false` to fall back).
#[allow(clippy::too_many_arguments)]
pub(super) fn flag_rect_stored_group(
    group: &[Sample],
    projections: &[ClipProjection],
    thresholds: &RFlagThresholds,
    casa_arithmetic: bool,
    check_existing: bool,
    window_size: usize,
    spectral_min: f64,
    spectral_max: f64,
    base_offset: usize,
    masks: &mut TfcropFitMasks<'_>,
) -> bool {
    let Some(grid) = RectSampleGrid::detect(group) else {
        return false;
    };
    let mut corr_slots = Vec::with_capacity(projections.len());
    for &proj in projections {
        let ClipProjection::Stored(corr) = proj else {
            return false;
        };
        if let Some(slot) = grid.corr_slot(corr) {
            corr_slots.push(slot);
        }
    }
    if corr_slots.is_empty() {
        return true;
    }

    let first = &group[0];
    let key = (first.field, first.spw);
    let timedev = thresholds
        .timedev
        .get(&key)
        .copied()
        .unwrap_or(f64::INFINITY);
    let freqdev = thresholds
        .freqdev
        .get(&key)
        .copied()
        .unwrap_or(f64::INFINITY);
    let do_time = timedev >= 0.0 || !casa_arithmetic;
    let do_freq = freqdev >= 0.0 || !casa_arithmetic;

    let mut real_buf = Vec::with_capacity(grid.n_chan);
    let mut imag_buf = Vec::with_capacity(grid.n_chan);
    let row_stride = grid.n_corr * grid.n_chan;

    for timestep in 0..grid.n_rows {
        if do_time
            && let Some((start, stop)) = rflag_time_window_at(grid.n_rows, window_size, timestep)
        {
            for &c_slot in &corr_slots {
                for k in 0..grid.n_chan {
                    if rflag_time_std_strided(
                        group,
                        grid.n_corr,
                        grid.n_chan,
                        c_slot,
                        k,
                        start,
                        stop,
                        casa_arithmetic,
                    )
                    .is_some_and(|dev| dev > timedev)
                    {
                        for t in start..=stop {
                            let sample = &group[t * row_stride + c_slot * grid.n_chan + k];
                            let idx = sample.index - base_offset;
                            if !((check_existing && sample.flag) || masks.modified[idx]) {
                                masks.time_flags[idx] = true;
                                masks.modified[idx] = true;
                            }
                        }
                    }
                }
            }
        }
        if do_freq {
            for &c_slot in &corr_slots {
                let row_slice = row_corr_slice(group, grid.n_corr, grid.n_chan, timestep, c_slot);
                let stats =
                    spectral_stats_reuse(row_slice, casa_arithmetic, &mut real_buf, &mut imag_buf);
                let flag_all = stats.std_real > spectral_max
                    || stats.std_imag > spectral_max
                    || stats.std_real < spectral_min
                    || stats.std_imag < spectral_min;
                for sample in row_slice {
                    let idx = sample.index - base_offset;
                    if (check_existing && sample.flag) || masks.modified[idx] {
                        continue;
                    }
                    let dev_real =
                        rflag_clamped_deviation((sample.real - stats.average_real).abs(), 0.0);
                    let dev_imag =
                        rflag_clamped_deviation((sample.imag - stats.average_imag).abs(), 0.0);
                    if flag_all || dev_real > freqdev || dev_imag > freqdev {
                        masks.freq_flags[idx] = true;
                        masks.modified[idx] = true;
                    }
                }
            }
        }
    }
    true
}

#[inline]
fn row_corr_slice(
    group: &[Sample],
    n_corr: usize,
    n_chan: usize,
    timestep: usize,
    c_slot: usize,
) -> &[Sample] {
    let start = (timestep * n_corr + c_slot) * n_chan;
    &group[start..start + n_chan]
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn rflag_time_std_strided(
    group: &[Sample],
    n_corr: usize,
    n_chan: usize,
    c_slot: usize,
    chan: usize,
    start: usize,
    stop: usize,
    casa_arithmetic: bool,
) -> Option<f64> {
    let stride = n_corr * n_chan;
    let base = c_slot * n_chan + chan;
    let mut count = 0usize;
    let mut sum_real = 0.0f64;
    let mut sum_imag = 0.0f64;
    let mut sumsq_real = 0.0f64;
    let mut sumsq_imag = 0.0f64;
    for t in start..=stop {
        let sample = &group[t * stride + base];
        if sample.flag {
            continue;
        }
        count += 1;
        if casa_arithmetic {
            let r = sample.real as f32;
            let im = sample.imag as f32;
            sum_real += f64::from(r);
            sum_imag += f64::from(im);
            sumsq_real += f64::from(r * r);
            sumsq_imag += f64::from(im * im);
        } else {
            sum_real += sample.real;
            sum_imag += sample.imag;
            sumsq_real += sample.real * sample.real;
            sumsq_imag += sample.imag * sample.imag;
        }
    }
    if count == 0 {
        return (!casa_arithmetic).then_some(0.0);
    }
    let sum_weight = count as f64;
    let avg_real = sum_real / sum_weight;
    let avg_imag = sum_imag / sum_weight;
    let var_real = sumsq_real / sum_weight - avg_real * avg_real;
    let var_imag = sumsq_imag / sum_weight - avg_imag * avg_imag;
    Some((var_real.max(0.0) + var_imag.max(0.0)).sqrt())
}

pub(super) fn spectral_stats_reuse(
    samples: &[Sample],
    casa_arithmetic: bool,
    real_values: &mut Vec<f64>,
    imag_values: &mut Vec<f64>,
) -> RFlagSpectralStats {
    real_values.clear();
    imag_values.clear();
    for sample in samples {
        if sample.flag {
            continue;
        }
        real_values.push(sample.real);
        imag_values.push(sample.imag);
    }
    if real_values.is_empty() {
        return RFlagSpectralStats::default();
    }
    let average_real = median_in_place(real_values);
    let average_imag = median_in_place(imag_values);
    for value in real_values.iter_mut() {
        let delta = *value - average_real;
        *value = if casa_arithmetic { delta } else { delta.abs() };
    }
    for value in imag_values.iter_mut() {
        let delta = *value - average_imag;
        *value = if casa_arithmetic { delta } else { delta.abs() };
    }
    let std_real = 1.4826 * median_in_place(real_values);
    let std_imag = 1.4826 * median_in_place(imag_values);
    let weight = real_values.len() as f64;
    RFlagSpectralStats {
        average_real,
        average_imag,
        std_real,
        std_imag,
        sum_weight_real: weight,
        sum_weight_imag: weight,
    }
}

/// Deterministically merge per-baseline `RFlagHistograms` into `target`.
pub(super) fn merge_rflag_histograms(target: &mut RFlagHistograms, part: RFlagHistograms) {
    merge_channel_hist_map(&mut target.time, part.time);
    merge_channel_hist_map(&mut target.freq, part.freq);
}

fn merge_channel_hist_map(
    target: &mut BTreeMap<FieldSpwKey, ChannelHistogram>,
    part: BTreeMap<FieldSpwKey, ChannelHistogram>,
) {
    for (key, hist) in part {
        match target.get_mut(&key) {
            Some(acc) => {
                if acc.sum.len() < hist.sum.len() {
                    acc.sum.resize(hist.sum.len(), 0.0);
                    acc.counts.resize(hist.counts.len(), 0.0);
                }
                for (dst, src) in acc.sum.iter_mut().zip(&hist.sum) {
                    *dst += src;
                }
                for (dst, src) in acc.counts.iter_mut().zip(&hist.counts) {
                    *dst += src;
                }
            }
            None => {
                target.insert(key, hist);
            }
        }
    }
}
