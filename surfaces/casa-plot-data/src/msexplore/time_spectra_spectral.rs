// SPDX-License-Identifier: LGPL-3.0-or-later
//! Channel-bin accumulation, spectral-frame conversion caching, and buffer
//! epoch tracking for streamed PlotMS figures.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;

use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::frequency_conversion::PreparedFrequencyConversion;
use casa_core::{Complex32, Complex64};
use casa_ms::columns::frequency_columns::ChanFreqColumn;
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::selection::spw_expr::ChannelRange;
use casa_ms::{MeasurementSet, SubTable};
use casa_mstransform::{PlotTimeGroups, sigma_from_weight, weight_from_sigma};

use super::plotms_ordinates::{
    TimeProjection, VisibilityTimeBounds, channel_visibility_mean, has_unflagged_input,
};
use super::plotms_time_baselines::Integration;
use super::spectral::{mean_bin_frequency_hz, parse_frequency_frame, parse_velocity_definition};
use super::time_spectra_columns::DerivedOp;
use super::{
    ChannelBin, MsAxis, MsColorAxis, MsPlotSpec, PlotMsInput, VisibilityColumnProjection,
    parse_rest_frequency_hz, selected_f64_values, selected_i32_values,
    velocity_ms_from_frequency_hz,
};

const SPEED_OF_LIGHT_KM_S: f64 = 299_792_458.0 / 1000.0;
const MAX_FRAME_CACHE_ENTRIES: usize = 65_536;
pub(super) const DENSE_BUCKET_LIMIT: usize = 1_048_576;
pub(super) const DIRECT_SINGLE_ACC_BYTES: usize = 128 * 1024 * 1024;
pub(super) const DIRECT_BUCKETED_ACC_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_BATCH_SLOTS: usize = 1_048_576;

pub(super) fn batch_slot_budget(use_time_channel: bool, use_direct_single: bool) -> usize {
    if !use_time_channel && use_direct_single {
        (DIRECT_SINGLE_ACC_BYTES / size_of::<TimeSum32>()).max(1)
    } else {
        DEFAULT_BATCH_SLOTS
    }
}

/// Single-operand float32 time accumulator matching `Option<TimeProjection>`
/// with `projection == None` in half the memory (16 B vs 32 B per cell).
#[derive(Clone, Copy, Default)]
pub(super) struct TimeSum32 {
    sum: Complex32,
    weight: f32,
    present: bool,
}

impl TimeSum32 {
    #[inline]
    pub(super) fn push(&mut self, value: Complex32, weight: f32) {
        let ws = value * weight;
        if self.present {
            self.sum += ws;
            self.weight += weight;
        } else {
            self.sum = ws;
            self.weight = weight;
            self.present = true;
        }
    }

    #[inline]
    pub(super) fn project(self, axis: MsAxis) -> Option<f64> {
        if !self.present {
            return None;
        }
        // AveragingTvi2 keeps the accumulated value for a nonpositive weight.
        let mean = if self.weight > 0.0 {
            self.sum / self.weight
        } else {
            self.sum
        };
        Some(VisibilityColumnProjection::vector_axis_value(
            axis,
            Complex64::new(f64::from(mean.re), f64::from(mean.im)),
        ))
    }
}

#[derive(Clone, Copy)]
pub(super) struct TimeBounds {
    min: f64,
    max: f64,
    non_finite: bool,
}

impl Default for TimeBounds {
    fn default() -> Self {
        Self {
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            non_finite: false,
        }
    }
}

impl TimeBounds {
    #[inline]
    pub(super) fn observe(&mut self, t: f64) {
        if t.is_finite() {
            if t < self.min {
                self.min = t;
            }
            if t > self.max {
                self.max = t;
            }
        } else {
            self.non_finite = true;
        }
    }

    pub(super) fn is_unbounded(self, avgtime: f64) -> bool {
        if avgtime.is_infinite() && avgtime.is_sign_positive() {
            return true;
        }
        avgtime.is_finite()
            && avgtime > 0.0
            && !self.non_finite
            && self.min.is_finite()
            && self.max.is_finite()
            && (self.max - self.min + super::AVG_TIME_BUCKET_EPSILON_SECONDS) < avgtime
    }
}

/// Dense range tracker for `(window, field?, scan?, antenna1, antenna2)` scopes.
#[derive(Clone, Copy)]
pub(super) struct ScopeDims {
    active: [bool; 5],
    bounds: [(i32, i32); 5],
}

impl ScopeDims {
    pub(super) fn new(use_field: bool, use_scan: bool, use_baseline: bool) -> Self {
        Self {
            active: [true, use_field, use_scan, use_baseline, use_baseline],
            bounds: [(i32::MAX, i32::MIN); 5],
        }
    }

    #[inline]
    pub(super) fn observe(&mut self, w: i32, f: i32, s: i32, a1: i32, a2: i32) {
        let vals = [w, f, s, a1, a2];
        for (i, &val) in vals.iter().enumerate() {
            if self.active[i] {
                self.bounds[i].0 = self.bounds[i].0.min(val);
                self.bounds[i].1 = self.bounds[i].1.max(val);
            }
        }
    }

    pub(super) fn layout(&self) -> Option<ScopeLayout> {
        let mut mins = [0i32; 5];
        let mut spans = [1usize; 5];
        let mut domain = 1usize;
        for i in 0..5 {
            if self.active[i] {
                let (lo, hi) = self.bounds[i];
                if lo > hi {
                    return None;
                }
                mins[i] = lo;
                spans[i] = usize::try_from((i64::from(hi) - i64::from(lo)).checked_add(1)?).ok()?;
                domain = domain.checked_mul(spans[i])?;
            }
        }
        Some(ScopeLayout {
            active: self.active,
            mins,
            spans,
            domain,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct ScopeLayout {
    active: [bool; 5],
    mins: [i32; 5],
    spans: [usize; 5],
    pub(super) domain: usize,
}

impl ScopeLayout {
    #[inline]
    pub(super) fn encode(&self, w: i32, f: i32, s: i32, a1: i32, a2: i32) -> usize {
        let vals = [w, f, s, a1, a2];
        let mut idx = 0usize;
        for (i, &val) in vals.iter().enumerate() {
            let v = if self.active[i] {
                (i64::from(val) - i64::from(self.mins[i])) as usize
            } else {
                0
            };
            idx = idx * self.spans[i] + v;
        }
        idx
    }

    #[inline]
    pub(super) fn decode(&self, mut idx: usize) -> (i32, i32, i32, i32, i32) {
        let a2i = idx % self.spans[4];
        idx /= self.spans[4];
        let a1i = idx % self.spans[3];
        idx /= self.spans[3];
        let si = idx % self.spans[2];
        idx /= self.spans[2];
        let fi = idx % self.spans[1];
        idx /= self.spans[1];
        let coord = |i: usize, off: usize| {
            if self.active[i] {
                (i64::from(self.mins[i]) + off as i64) as i32
            } else {
                0
            }
        };
        (
            coord(0, idx),
            coord(1, fi),
            coord(2, si),
            coord(3, a1i),
            coord(4, a2i),
        )
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn push_direct_single_identity_row(
    dst: &mut [TimeSum32],
    d_row: &[Complex32],
    f_row: &[bool],
    n_corr: usize,
    n_chan: usize,
    kind: casa_mstransform::WeightKind,
    w_row: Option<&[f32]>,
    s_row: Option<&[f32]>,
    cal: &[f32],
    obs: &[f32],
) -> bool {
    use casa_mstransform::WeightKind;
    let mut contributed = false;
    match (kind, w_row, s_row) {
        (WeightKind::Unit, _, _) => {
            for idx in 0..n_corr * n_chan {
                if !f_row[idx] {
                    contributed = true;
                    dst[idx].push(d_row[idx], 1.0);
                }
            }
        }
        (WeightKind::Calibrated, Some(ws), _) => {
            for idx in 0..n_corr * n_chan {
                if !f_row[idx] {
                    contributed = true;
                    dst[idx].push(d_row[idx], ws[idx]);
                }
            }
        }
        (WeightKind::Calibrated, None, _) => {
            for chan in 0..n_chan {
                let base = chan * n_corr;
                for (corr, &w) in cal.iter().enumerate().take(n_corr) {
                    let idx = base + corr;
                    if !f_row[idx] {
                        contributed = true;
                        dst[idx].push(d_row[idx], w);
                    }
                }
            }
        }
        (WeightKind::Observed, _, Some(ss)) => {
            for idx in 0..n_corr * n_chan {
                if !f_row[idx] {
                    contributed = true;
                    dst[idx].push(d_row[idx], weight_from_sigma(ss[idx]));
                }
            }
        }
        (WeightKind::Observed, _, None) => {
            for chan in 0..n_chan {
                let base = chan * n_corr;
                for (corr, &w) in obs.iter().enumerate().take(n_corr) {
                    let idx = base + corr;
                    if !f_row[idx] {
                        contributed = true;
                        dst[idx].push(d_row[idx], w);
                    }
                }
            }
        }
    }
    contributed
}

pub(super) fn push_weighted_identity_row(
    dst: &mut [WeightedSum],
    d_row: &[Complex32],
    f_row: &[bool],
    n_corr: usize,
    n_chan: usize,
    w_row: Option<&[f32]>,
    cal: &[f32],
) -> bool {
    let mut contributed = false;
    if let Some(ws) = w_row {
        for idx in 0..n_corr * n_chan {
            if f_row[idx] {
                continue;
            }
            contributed = true;
            let v = d_row[idx];
            if v.re.is_finite() && v.im.is_finite() {
                dst[idx].push(
                    Complex64::new(f64::from(v.re), f64::from(v.im)),
                    f64::from(ws[idx]),
                );
            }
        }
    } else {
        for chan in 0..n_chan {
            let base = chan * n_corr;
            for (corr, &w) in cal.iter().enumerate().take(n_corr) {
                let idx = base + corr;
                if f_row[idx] {
                    continue;
                }
                contributed = true;
                let v = d_row[idx];
                if v.re.is_finite() && v.im.is_finite() {
                    dst[idx].push(
                        Complex64::new(f64::from(v.re), f64::from(v.im)),
                        f64::from(w),
                    );
                }
            }
        }
    }
    contributed
}

/// Parsed spectral configuration shared across one streamed figure.
pub(super) struct SpectralConfig {
    pub(super) x_axis: MsAxis,
    pub(super) target_ref: Option<FrequencyRef>,
    pub(super) rest_freq_hz: Option<f64>,
    pub(super) doppler_ref: Option<DopplerRef>,
    pub(super) need_freq: bool,
    pub(super) need_freq_transform: bool,
}

impl SpectralConfig {
    pub(super) fn new(plot: &MsPlotSpec) -> Result<Self, String> {
        let target_ref = parse_frequency_frame(plot.transforms.freqframe.as_deref())?;
        let rest_freq_hz = plot
            .transforms
            .restfreq
            .as_deref()
            .map(parse_rest_frequency_hz)
            .transpose()
            .map_err(|e| e.to_string())?;
        let doppler_ref = (plot.x_axis == MsAxis::Velocity)
            .then(|| parse_velocity_definition(&plot.transforms.veldef))
            .transpose()?;
        let need_freq = matches!(
            plot.x_axis,
            MsAxis::Frequency | MsAxis::Velocity | MsAxis::UvWave
        );
        let need_freq_transform =
            target_ref.is_some() && matches!(plot.x_axis, MsAxis::Frequency | MsAxis::Velocity);
        Ok(Self {
            x_axis: plot.x_axis,
            target_ref,
            rest_freq_hz,
            doppler_ref,
            need_freq,
            need_freq_transform,
        })
    }
}

/// Precomputed channel-bin layout and source frequencies for one DDID shape.
pub(super) struct ChannelShape {
    pub(super) bins: Vec<ChannelBin>,
    pub(super) bin_channels: Vec<usize>,
    pub(super) bin_offsets: Vec<usize>,
    pub(super) bin_freq_hz: Vec<f64>,
    pub(super) freq_source_ref: Option<FrequencyRef>,
    pub(super) has_dropped_channels: bool,
}

impl ChannelShape {
    pub(super) fn build(
        bins: Vec<ChannelBin>,
        nchan: usize,
        selected_ranges: Option<&[ChannelRange]>,
        window: i32,
        freq_col: Option<&ChanFreqColumn<'_>>,
        use_time_plot_ref: bool,
    ) -> Result<Self, String> {
        let mut bin_channels = Vec::new();
        let mut bin_offsets = Vec::with_capacity(bins.len() + 1);
        bin_offsets.push(0);
        for bin in &bins {
            bin_channels.extend(bin.channels());
            bin_offsets.push(bin_channels.len());
        }
        let selected_count = selected_input_channel_count(nchan, selected_ranges);
        let has_dropped_channels = bin_channels.len() < selected_count;

        let (bin_freq_hz, freq_source_ref) = if let Some(column) = freq_col {
            let spw_idx = window as usize;
            let source_freqs = column.get_frequencies(spw_idx).map_err(|e| e.to_string())?;
            if source_freqs.len() != nchan {
                return Err(format!(
                    "SPECTRAL_WINDOW row {window} reported {} channel frequencies for {} data channels",
                    source_freqs.len(),
                    nchan
                ));
            }
            let source_ref = if use_time_plot_ref {
                column
                    .frequency_reference(spw_idx)
                    .map_err(|e| e.to_string())?
            } else {
                match source_freqs.first() {
                    Some(f) => f.refer(),
                    None => column
                        .frequency_reference(spw_idx)
                        .map_err(|e| e.to_string())?,
                }
            };
            let freqs_hz = source_freqs.iter().map(MFrequency::hz).collect::<Vec<_>>();
            let bin_freq_hz = bins
                .iter()
                .map(|bin| {
                    mean_bin_frequency_hz(&freqs_hz, bin)
                        .ok_or_else(|| "Missing selected channel frequency for PlotMS".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            (bin_freq_hz, Some(source_ref))
        } else {
            (Vec::new(), None)
        };

        Ok(Self {
            bins,
            bin_channels,
            bin_offsets,
            bin_freq_hz,
            freq_source_ref,
            has_dropped_channels,
        })
    }

    #[inline]
    pub(super) fn bin_channel_slice(&self, bin_idx: usize) -> &[usize] {
        &self.bin_channels[self.bin_offsets[bin_idx]..self.bin_offsets[bin_idx + 1]]
    }

    #[inline]
    pub(super) fn total_bin_channels(&self) -> usize {
        self.bin_channels.len()
    }

    #[inline]
    pub(super) fn rest_bin_index(&self) -> usize {
        self.bins.len() / 2
    }
}

fn selected_input_channel_count(nchan: usize, ranges: Option<&[ChannelRange]>) -> usize {
    let Some(ranges) = ranges else {
        return nchan;
    };
    if ranges.len() == 1 {
        let r = &ranges[0];
        let (Ok(start), Ok(stop)) = (usize::try_from(r.start), usize::try_from(r.stop)) else {
            return 0;
        };
        let end = stop.saturating_add(1).min(nchan);
        return if start < end {
            (end - start).div_ceil(r.step.max(1) as usize)
        } else {
            0
        };
    }
    ranges
        .iter()
        .filter_map(ChannelRange::channels)
        .flatten()
        .filter(|&c| c < nchan)
        .collect::<BTreeSet<_>>()
        .len()
}

pub(super) fn packed_has_unflagged_input(
    f_slice: &[bool],
    r_base: usize,
    n_corr: usize,
    n_chan: usize,
    correlations: &[usize],
    ranges: Option<&[ChannelRange]>,
) -> bool {
    correlations.iter().any(|&corr| {
        let unflagged = |chan: usize| !f_slice[r_base + chan * n_corr + corr];
        match ranges {
            Some(ranges) => ranges
                .iter()
                .filter_map(ChannelRange::channels)
                .flatten()
                .filter(|&c| c < n_chan)
                .any(unflagged),
            None => (0..n_chan).any(unflagged),
        }
    })
}

pub(super) fn fallback_has_unflagged_input(
    flags: &ndarray::ArrayView2<'_, bool>,
    correlations: &[usize],
    corr_labels: &[String],
    ranges: Option<&[ChannelRange]>,
) -> bool {
    let pairs = correlations
        .iter()
        .copied()
        .zip(corr_labels.iter().cloned())
        .collect::<Vec<_>>();
    has_unflagged_input(flags, &pairs, ranges)
}

#[derive(Clone, Copy)]
pub(super) struct CachedConversion {
    pub(super) conv: PreparedFrequencyConversion,
    pub(super) delta: f64,
}

/// Bounded cache of multiplicative spectral frame conversions keyed by
/// `(source_ref, field_id, time_bits)`.
pub(super) struct FrameConversionCache {
    target_ref: Option<FrequencyRef>,
    engine: Option<MsCalEngine>,
    cache: HashMap<(FrequencyRef, usize, u64), CachedConversion>,
}

impl FrameConversionCache {
    pub(super) fn new(target_ref: Option<FrequencyRef>) -> Self {
        Self {
            target_ref,
            engine: None,
            cache: HashMap::new(),
        }
    }

    pub(super) fn needs_conversion(&self, source_ref: Option<FrequencyRef>) -> bool {
        match (source_ref, self.target_ref) {
            (Some(src), Some(dst)) => src != dst,
            _ => false,
        }
    }

    pub(super) fn get(
        &mut self,
        ms: &MeasurementSet,
        source_ref: FrequencyRef,
        field_id: i32,
        time: f64,
    ) -> Result<Option<CachedConversion>, String> {
        let Some(target_ref) = self.target_ref else {
            return Ok(None);
        };
        if source_ref == target_ref {
            return Ok(None);
        }
        let field = usize::try_from(field_id)
            .map_err(|_| format!("invalid FIELD_ID {field_id} for spectral transform"))?;
        let key = (source_ref, field, time.to_bits());
        if let Some(&cached) = self.cache.get(&key) {
            return Ok(Some(cached));
        }
        let engine = match &self.engine {
            Some(engine) => engine,
            None => {
                let opened = MsCalEngine::for_calibration(ms).map_err(|e| e.to_string())?;
                self.engine.insert(opened)
            }
        };
        let frame = engine
            .spectral_frame_observatory(time, field)
            .map_err(|e| format!("build spectral frame for field {field}: {e}"))?;
        let conv =
            PreparedFrequencyConversion::new(source_ref, target_ref, Some(&frame), Some(&frame))
                .map_err(|e| {
                    format!("prepare frequency conversion from {source_ref} to {target_ref}: {e}")
                })?;
        let cached = CachedConversion {
            conv,
            delta: conv.convert_hz(1.0) - 1.0,
        };
        if self.cache.len() >= MAX_FRAME_CACHE_ENTRIES {
            self.cache.clear();
        }
        self.cache.insert(key, cached);
        Ok(Some(cached))
    }
}

/// Per-group accumulator for bucketed `Frequency` / `Velocity` x-coordinates
/// when frame conversion varies across rows in a bucket.
pub(super) enum GroupSpectralAcc {
    None,
    Delta {
        sum: Vec<f64>,
        count: Vec<usize>,
    },
    PerBin {
        sum: Vec<f64>,
        count: Vec<usize>,
        n_bins: usize,
        doppler_ref: DopplerRef,
        rest_freq_hz: Option<f64>,
    },
}

impl GroupSpectralAcc {
    pub(super) fn new(
        spectral: &SpectralConfig,
        bucketed: bool,
        needs_conversion: bool,
        groups: usize,
        n_bins: usize,
    ) -> Self {
        if !bucketed || !needs_conversion {
            return Self::None;
        }
        match spectral.x_axis {
            MsAxis::Frequency => Self::Delta {
                sum: vec![0.0; groups],
                count: vec![0; groups],
            },
            MsAxis::Velocity => {
                let doppler_ref = spectral.doppler_ref.expect("velocity requires veldef");
                if doppler_ref == DopplerRef::RADIO && spectral.rest_freq_hz.is_some() {
                    Self::Delta {
                        sum: vec![0.0; groups],
                        count: vec![0; groups],
                    }
                } else {
                    Self::PerBin {
                        sum: vec![0.0; groups * n_bins],
                        count: vec![0; groups],
                        n_bins,
                        doppler_ref,
                        rest_freq_hz: spectral.rest_freq_hz,
                    }
                }
            }
            _ => Self::None,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        !matches!(self, Self::None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn observe_row(
        &mut self,
        ms: &MeasurementSet,
        cache: &mut FrameConversionCache,
        source_ref: FrequencyRef,
        bin_freqs: &[f64],
        group: usize,
        field_id: i32,
        time: f64,
    ) -> Result<(), String> {
        match self {
            Self::None => Ok(()),
            Self::Delta { sum, count } => {
                let delta = cache
                    .get(ms, source_ref, field_id, time)?
                    .map_or(0.0, |c| c.delta);
                sum[group] += delta;
                count[group] += 1;
                Ok(())
            }
            Self::PerBin {
                sum,
                count,
                n_bins,
                doppler_ref,
                rest_freq_hz,
            } => {
                let conv = cache.get(ms, source_ref, field_id, time)?;
                let convert = |hz: f64| conv.map_or(hz, |c| c.conv.convert_hz(hz));
                let rest_hz =
                    rest_freq_hz.unwrap_or_else(|| convert(bin_freqs[bin_freqs.len() / 2]));
                let base = group * *n_bins;
                for (ci, &src_hz) in bin_freqs.iter().enumerate() {
                    let freq_hz = convert(src_hz);
                    sum[base + ci] += velocity_ms_from_frequency_hz(freq_hz, rest_hz, *doppler_ref)
                        .map_err(|e| e.to_string())?
                        / 1000.0;
                }
                count[group] += 1;
                Ok(())
            }
        }
    }

    pub(super) fn coords(
        &self,
        spectral: &SpectralConfig,
        group: usize,
        bin_idx: usize,
        src_hz: f64,
    ) -> Result<Option<(f64, f64)>, String> {
        match self {
            Self::None => Ok(None),
            Self::Delta { sum, count } => {
                let n = count[group];
                let mean_delta = if n > 0 { sum[group] / n as f64 } else { 0.0 };
                match spectral.x_axis {
                    MsAxis::Frequency => {
                        let hz = src_hz + src_hz * mean_delta;
                        Ok(Some((hz, hz / 1e9)))
                    }
                    MsAxis::Velocity => {
                        let rest = spectral
                            .rest_freq_hz
                            .expect("delta velocity requires explicit restfreq");
                        let ratio = src_hz / rest;
                        let vel_km_s = ((1.0 - ratio) - ratio * mean_delta) * SPEED_OF_LIGHT_KM_S;
                        Ok(Some((vel_km_s, vel_km_s)))
                    }
                    _ => unreachable!("delta accumulator only used for Frequency or Velocity"),
                }
            }
            Self::PerBin {
                sum, count, n_bins, ..
            } => {
                let n = count[group];
                let vel_km_s = if n > 0 {
                    sum[group * *n_bins + bin_idx] / n as f64
                } else {
                    0.0
                };
                Ok(Some((vel_km_s, vel_km_s)))
            }
        }
    }
}

/// Computes static (no frame conversion) or single-epoch converted coordinates
/// for `Frequency` and `Velocity`.
#[allow(clippy::too_many_arguments)]
pub(super) fn spectral_x_coords(
    spectral: &SpectralConfig,
    shape: &ChannelShape,
    bin_idx: usize,
    conv: Option<CachedConversion>,
) -> Result<(f64, f64), String> {
    let convert = |hz: f64| conv.map_or(hz, |c| c.conv.convert_hz(hz));
    let freq_hz = convert(shape.bin_freq_hz[bin_idx]);
    match spectral.x_axis {
        MsAxis::Frequency => Ok((freq_hz, freq_hz / 1e9)),
        MsAxis::Velocity => {
            let doppler_ref = spectral.doppler_ref.expect("velocity requires veldef");
            let rest_hz = spectral
                .rest_freq_hz
                .unwrap_or_else(|| convert(shape.bin_freq_hz[shape.rest_bin_index()]));
            let vel_km_s = velocity_ms_from_frequency_hz(freq_hz, rest_hz, doppler_ref)
                .map_err(|e| e.to_string())?
                / 1000.0;
            Ok((vel_km_s, vel_km_s))
        }
        _ => unreachable!("spectral_x_coords expects Frequency or Velocity"),
    }
}

/// Tracks `VisibilityTimeBounds` for each `buffer.start` group when
/// `time_reporting_axes` needs the buffer anchor epoch.
pub(super) struct BufferTimeTracker<'a> {
    buffers: &'a [Range<usize>],
    bounds: HashMap<usize, VisibilityTimeBounds>,
}

impl<'a> BufferTimeTracker<'a> {
    pub(super) fn new(bins: &'a PlotTimeGroups) -> Self {
        Self {
            buffers: bins.buffers(),
            bounds: HashMap::new(),
        }
    }

    #[inline]
    pub(super) fn is_buffer_start(&self, time_group: usize) -> bool {
        self.buffers
            .binary_search_by_key(&time_group, |r| r.start)
            .is_ok()
    }

    pub(super) fn buffer_start_of(&self, time_group: usize) -> Option<usize> {
        let idx = self.buffers.partition_point(|r| r.end <= time_group);
        self.buffers
            .get(idx)
            .filter(|r| r.contains(&time_group))
            .map(|r| r.start)
    }

    pub(super) fn observe(&mut self, time_group: usize, time: f64, interval: f64, unflagged: bool) {
        let integration = Integration { time, interval };
        self.bounds
            .entry(time_group)
            .or_insert_with(|| VisibilityTimeBounds::new(integration))
            .observe(integration, unflagged);
    }

    pub(super) fn buffer_time(&self, time_group: usize, fallback_time: f64) -> f64 {
        self.buffer_start_of(time_group)
            .and_then(|start| self.bounds.get(&start))
            .map_or(fallback_time, |bounds| bounds.buffer_integration().time)
    }
}

/// Flat per-(group, flat_channel, corr) accumulator mirroring
/// `plotms_ordinates::TimeChannelProjection`.
#[derive(Clone, Copy, Default)]
pub(super) struct TimeChannelSlot {
    pub(super) weighted_sum_0: Complex32,
    pub(super) total_weight_0: f32,
    pub(super) weighted_sum_1: Complex32,
    pub(super) total_weight_1: f32,
    pub(super) primary_weight: f32,
    pub(super) present: bool,
}

impl TimeChannelSlot {
    #[inline]
    pub(super) fn push(
        &mut self,
        data: Complex32,
        w_data: f32,
        model: Complex32,
        w_model: f32,
        primary_weight: f32,
    ) {
        let ws0 = data * w_data;
        let ws1 = model * w_model;
        if self.present {
            self.weighted_sum_0 += ws0;
            self.total_weight_0 += w_data;
            self.weighted_sum_1 += ws1;
            self.total_weight_1 += w_model;
            self.primary_weight += primary_weight;
        } else {
            self.weighted_sum_0 = ws0;
            self.total_weight_0 = w_data;
            self.weighted_sum_1 = ws1;
            self.total_weight_1 = w_model;
            self.primary_weight = primary_weight;
            self.present = true;
        }
    }

    #[inline]
    fn time_mean(self, operand: usize) -> Complex32 {
        let (sum, weight) = if operand == 0 {
            (self.weighted_sum_0, self.total_weight_0)
        } else {
            (self.weighted_sum_1, self.total_weight_1)
        };
        // AveragingTvi2 keeps the accumulated value for a nonpositive weight.
        if weight > 0.0 { sum / weight } else { sum }
    }
}

#[inline]
fn channel_weight_after_time(weight: f32, observed: bool) -> f32 {
    if observed {
        weight_from_sigma(sigma_from_weight(weight))
    } else {
        weight
    }
}

#[inline]
fn has_channel_weight(weight: f32) -> bool {
    weight != 0.0 && !weight.is_nan()
}

pub(super) fn project_time_single_slot(
    slot: TimeChannelSlot,
    projection: Option<VisibilityColumnProjection>,
    axis: MsAxis,
) -> Option<f64> {
    if !slot.present {
        return None;
    }
    let tp =
        TimeProjection::from_operands(projection, slot.time_mean(0), 1.0, slot.time_mean(1), 1.0);
    tp.project(axis)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn project_time_channel_bin(
    bin_slots: &[TimeChannelSlot],
    corr_idx: usize,
    n_sel_corr: usize,
    bin_len: usize,
    projection: Option<VisibilityColumnProjection>,
    observed_operands: [bool; 2],
    primary_is_observed: bool,
    equal_channel_means: bool,
    axis: MsAxis,
) -> Option<f64> {
    let mut sums = [Complex32::default(); 2];
    let mut totals = [0.0_f32; 2];
    let mut visibility_weight = 0.0_f32;
    let mut any_present = false;
    for k in 0..bin_len {
        let slot = bin_slots[k * n_sel_corr + corr_idx];
        if !slot.present {
            continue;
        }
        any_present = true;
        visibility_weight += channel_weight_after_time(slot.primary_weight, primary_is_observed);
        let raw_weights = [slot.total_weight_0, slot.total_weight_1];
        for (operand, sum) in sums.iter_mut().enumerate() {
            let weight = if equal_channel_means {
                1.0
            } else {
                channel_weight_after_time(raw_weights[operand], observed_operands[operand])
            };
            *sum += slot.time_mean(operand) * weight;
            totals[operand] += weight;
        }
    }
    if !any_present || !has_channel_weight(visibility_weight) {
        return None;
    }
    let means: [Complex64; 2] = std::array::from_fn(|operand| {
        channel_visibility_mean(sums[operand], totals[operand], true)
    });
    match projection {
        Some(proj) => proj.axis_value(axis, means, true),
        None => Some(VisibilityColumnProjection::vector_axis_value(
            axis, means[0],
        )),
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct WeightedSum {
    count: usize,
    weight_sum: f64,
    weighted_sum: Complex64,
    unweighted_sum: Complex64,
}

impl WeightedSum {
    pub(super) fn push(&mut self, value: Complex64, weight: f64) {
        self.count += 1;
        self.weight_sum += weight;
        self.weighted_sum += value * weight;
        self.unweighted_sum += value;
    }

    pub(super) fn vector_mean(self) -> Option<Complex64> {
        if self.count == 0 {
            return None;
        }
        Some(if self.weight_sum > 0.0 {
            self.weighted_sum / self.weight_sum
        } else {
            Complex64::new(0.0, 0.0)
        })
    }

    pub(super) fn project(self, axis: MsAxis, zero_invalid_weight: bool) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        if zero_invalid_weight && (self.weight_sum <= 0.0 || self.weight_sum.is_nan()) {
            return Some(0.0);
        }
        let average = if self.weight_sum <= 0.0 {
            self.unweighted_sum / self.count as f64
        } else {
            self.weighted_sum / self.weight_sum
        };
        match axis {
            MsAxis::Amplitude => Some(average.norm()),
            MsAxis::Phase => Some(average.arg().to_degrees()),
            MsAxis::Real => Some(average.re),
            MsAxis::Imaginary => Some(average.im),
            _ => None,
        }
    }
}

pub(super) struct BatchSumsConfig {
    pub(super) use_time_channel: bool,
    pub(super) use_time_projection: bool,
    pub(super) projection: Option<VisibilityColumnProjection>,
    pub(super) observed_operands: [bool; 2],
    pub(super) primary_is_observed: bool,
    pub(super) equal_channel_means: bool,
}

pub(super) enum BatchSums {
    DirectSingle(Vec<TimeSum32>),
    Direct(Vec<Option<TimeProjection>>),
    TimeChannel {
        slots: Vec<TimeChannelSlot>,
        total_bin_channels: usize,
        n_sel_corr: usize,
        projection: Option<VisibilityColumnProjection>,
        observed_operands: [bool; 2],
        primary_is_observed: bool,
        equal_channel_means: bool,
    },
    Weighted(Vec<WeightedSum>),
}

pub(super) struct MetaColumns {
    pub(super) fields: Option<Vec<i32>>,
    pub(super) scans: Option<Vec<i32>>,
    pub(super) ant1: Option<Vec<i32>>,
    pub(super) ant2: Option<Vec<i32>>,
    pub(super) observations: Option<Vec<i32>>,
    pub(super) times: Option<Vec<f64>>,
    pub(super) intervals: Option<Vec<f64>>,
}

impl MetaColumns {
    pub(super) fn load(
        ms: &MeasurementSet,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
        spectral: &SpectralConfig,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let rows = input.row_order;
        let bucketed = input.time_bins.is_none();
        let need_buffer_times = !bucketed && spectral.need_freq_transform;
        let inf_avgtime = plot
            .averaging
            .avgtime
            .is_some_and(|t| t.is_infinite() && t.is_sign_positive());
        let need_field = (bucketed && !plot.averaging.avgfield)
            || plot.averaging.avgbaseline
            || plot.color_by == MsColorAxis::Field
            || spectral.need_freq_transform;
        let need_scan = (bucketed && !plot.averaging.avgscan)
            || plot.averaging.avgbaseline
            || plot.color_by == MsColorAxis::Scan;
        let need_ant1 = matches!(plot.color_by, MsColorAxis::Antenna1 | MsColorAxis::Baseline);
        let need_ant2 = matches!(plot.color_by, MsColorAxis::Antenna2 | MsColorAxis::Baseline);
        let need_baseline = plot.averaging.avgbaseline && !bucketed;
        let need_time = (bucketed && (!inf_avgtime || spectral.need_freq_transform))
            || need_baseline
            || need_buffer_times;
        let need_intervals = need_baseline || need_buffer_times;
        Ok(Self {
            fields: need_field
                .then(|| selected_i32_values(table, "FIELD_ID", rows))
                .transpose()?,
            scans: need_scan
                .then(|| selected_i32_values(table, "SCAN_NUMBER", rows))
                .transpose()?,
            ant1: need_ant1
                .then(|| selected_i32_values(table, "ANTENNA1", rows))
                .transpose()?,
            ant2: need_ant2
                .then(|| selected_i32_values(table, "ANTENNA2", rows))
                .transpose()?,
            observations: need_baseline
                .then(|| selected_i32_values(table, "OBSERVATION_ID", rows))
                .transpose()?,
            times: need_time
                .then(|| selected_f64_values(table, "TIME", rows))
                .transpose()?,
            intervals: need_intervals
                .then(|| selected_f64_values(table, "INTERVAL", rows))
                .transpose()?,
        })
    }
}

pub(super) fn has_uniform_frequency_frame_ids(
    ms: &MeasurementSet,
    windows_iter: impl IntoIterator<Item = i32>,
) -> bool {
    let Ok(windows) = ms.spectral_window() else {
        return false;
    };
    let freq_col = ChanFreqColumn::new(windows.table());
    let mut reference = None;
    for window in windows_iter {
        let Ok(frame) = freq_col.frequency_reference(window as usize) else {
            return false;
        };
        match reference {
            None => reference = Some(frame),
            Some(prev) if prev != frame => return false,
            Some(_) => {}
        }
    }
    true
}

impl BatchSums {
    pub(super) fn new(
        cfg: BatchSumsConfig,
        shape: &ChannelShape,
        n_sel_corr: usize,
        groups: usize,
    ) -> Self {
        if cfg.use_time_channel {
            let total_bin_channels = shape.total_bin_channels();
            Self::TimeChannel {
                slots: vec![TimeChannelSlot::default(); groups * total_bin_channels * n_sel_corr],
                total_bin_channels,
                n_sel_corr,
                projection: cfg.projection,
                observed_operands: cfg.observed_operands,
                primary_is_observed: cfg.primary_is_observed,
                equal_channel_means: cfg.equal_channel_means,
            }
        } else if cfg.use_time_projection && cfg.projection.is_none() {
            Self::DirectSingle(vec![
                TimeSum32::default();
                groups * shape.bins.len() * n_sel_corr
            ])
        } else if cfg.use_time_projection {
            Self::Direct(vec![None; groups * shape.bins.len() * n_sel_corr])
        } else {
            Self::Weighted(vec![
                WeightedSum::default();
                groups * shape.bins.len() * n_sel_corr
            ])
        }
    }

    pub(super) fn direct_single_mut(&mut self) -> Option<&mut [TimeSum32]> {
        match self {
            Self::DirectSingle(slots) => Some(slots.as_mut_slice()),
            _ => None,
        }
    }

    pub(super) fn direct_mut(&mut self) -> Option<&mut [Option<TimeProjection>]> {
        match self {
            Self::Direct(slots) => Some(slots.as_mut_slice()),
            _ => None,
        }
    }

    pub(super) fn weighted_mut(&mut self) -> Option<&mut [WeightedSum]> {
        match self {
            Self::Weighted(slots) => Some(slots.as_mut_slice()),
            _ => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_cell(
        &mut self,
        group: usize,
        flat_ch: usize,
        bin_idx: usize,
        corr_idx: usize,
        n_bins: usize,
        n_sel_corr: usize,
        obs: Complex64,
        w_data: f32,
        model: Option<Complex64>,
        w_model: f32,
        primary_weight: f32,
        derived: Option<DerivedOp>,
        use_operands: bool,
        unit_data: bool,
    ) {
        match self {
            Self::TimeChannel {
                slots,
                total_bin_channels,
                n_sel_corr: sc,
                ..
            } => {
                let (obs32, m32) = if use_operands {
                    let m = model.expect("derived time-channel cell has model");
                    (
                        Complex32::new(obs.re as f32, obs.im as f32),
                        Complex32::new(m.re as f32, m.im as f32),
                    )
                } else {
                    let sample = match derived {
                        Some(op) => {
                            op.combine_pre_average(obs, model.expect("derived cell has model"))
                        }
                        None => obs,
                    };
                    (
                        Complex32::new(sample.re as f32, sample.im as f32),
                        Complex32::default(),
                    )
                };
                let idx = (group * *total_bin_channels + flat_ch) * *sc + corr_idx;
                slots[idx].push(obs32, w_data, m32, w_model, primary_weight);
            }
            Self::DirectSingle(sums) => {
                let sample = match derived {
                    Some(op) => op.combine_pre_average(obs, model.expect("derived cell has model")),
                    None => obs,
                };
                let offset = (group * n_bins + bin_idx) * n_sel_corr + corr_idx;
                sums[offset].push(Complex32::new(sample.re as f32, sample.im as f32), w_data);
            }
            Self::Direct(sums) => {
                let offset = (group * n_bins + bin_idx) * n_sel_corr + corr_idx;
                let obs32 = Complex32::new(obs.re as f32, obs.im as f32);
                let s = if use_operands {
                    let op = derived.expect("use_operands requires DerivedOp");
                    let m = model.expect("derived cell has model");
                    TimeProjection::from_operands(
                        Some(op.to_projection()),
                        obs32,
                        w_data,
                        Complex32::new(m.re as f32, m.im as f32),
                        w_model,
                    )
                } else {
                    let sample = match derived {
                        Some(op) => {
                            op.combine_pre_average(obs, model.expect("derived cell has model"))
                        }
                        None => obs,
                    };
                    TimeProjection::from_sample(
                        Complex32::new(sample.re as f32, sample.im as f32),
                        w_data,
                    )
                };
                match &mut sums[offset] {
                    Some(total) => total.accumulate(s),
                    None => sums[offset] = Some(s),
                }
            }
            Self::Weighted(sums) => {
                let sample = match derived {
                    Some(op) => op.combine_pre_average(obs, model.expect("derived cell has model")),
                    None => obs,
                };
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    return;
                }
                let offset = (group * n_bins + bin_idx) * n_sel_corr + corr_idx;
                let w = if unit_data { 1.0 } else { f64::from(w_data) };
                sums[offset].push(sample, w);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn project(
        &self,
        shape: &ChannelShape,
        n_sel_corr: usize,
        group: usize,
        bin_idx: usize,
        corr_idx: usize,
        axis: MsAxis,
        zero_invalid_weight: bool,
    ) -> Option<f64> {
        let offset = (group * shape.bins.len() + bin_idx) * n_sel_corr + corr_idx;
        match self {
            Self::DirectSingle(sums) => sums[offset].project(axis),
            Self::Direct(sums) => sums[offset].as_ref().and_then(|s| s.project(axis)),
            Self::Weighted(sums) => sums[offset].project(axis, zero_invalid_weight),
            Self::TimeChannel {
                slots,
                total_bin_channels,
                n_sel_corr,
                projection,
                observed_operands,
                primary_is_observed,
                equal_channel_means,
            } => {
                let start = shape.bin_offsets[bin_idx];
                let end = shape.bin_offsets[bin_idx + 1];
                let bin_len = end - start;
                let base = (group * *total_bin_channels + start) * *n_sel_corr;
                if shape.bins[bin_idx].averaged {
                    project_time_channel_bin(
                        &slots[base..base + bin_len * *n_sel_corr],
                        corr_idx,
                        *n_sel_corr,
                        bin_len,
                        *projection,
                        *observed_operands,
                        *primary_is_observed,
                        *equal_channel_means,
                        axis,
                    )
                } else {
                    project_time_single_slot(slots[base + corr_idx], *projection, axis)
                }
            }
        }
    }
}

pub(super) struct BucketCols<'a> {
    pub(super) ids: &'a [i32],
    pub(super) flags: &'a [bool],
    pub(super) ant1: &'a [i32],
    pub(super) ant2: &'a [i32],
    pub(super) fields: Option<&'a [i32]>,
    pub(super) scans: Option<&'a [i32]>,
    pub(super) times: Option<&'a [f64]>,
}

impl BucketCols<'_> {
    #[inline]
    pub(super) fn field(&self, slot: usize) -> i32 {
        self.fields.map_or(0, |v| v[slot])
    }

    #[inline]
    pub(super) fn scan(&self, slot: usize) -> i32 {
        self.scans.map_or(0, |v| v[slot])
    }

    pub(super) fn for_each_valid(
        &self,
        dd_info: &[Option<(i32, usize)>],
        mut f: impl FnMut(usize, usize, i32),
    ) {
        for (slot, &id) in self.ids.iter().enumerate() {
            if !self.flags[slot]
                && id >= 0
                && let Some(&(w, _)) = dd_info.get(id as usize).and_then(Option::as_ref)
            {
                f(slot, id as usize, w);
            }
        }
    }
}

pub(super) fn eligible(ms: &MeasurementSet, plot: &MsPlotSpec, input: &PlotMsInput<'_>) -> bool {
    let derived = DerivedOp::from_column(plot.data_column);
    let avgchannel_gt1 = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let has_freqframe = plot
        .transforms
        .freqframe
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty());
    let x_ok_for_freqframe =
        !has_freqframe || matches!(plot.x_axis, MsAxis::Frequency | MsAxis::Velocity);
    let common = plot.averaging.avgtime.is_some()
        && input.phasecenter.is_none()
        && input.pointing.is_none()
        && (!input.extended_derived || (derived.is_some() && input.time_bins.is_some()))
        && input.additional_ordinates.is_empty()
        && input.secondary_y_data_column.is_none()
        && !input.prefer_float_data
        && input.raw_symbols.is_none_or(|s| s.unflagged && !s.flagged)
        && plot.y_axes.len() == 1
        && matches!(
            plot.y_axis(),
            MsAxis::Amplitude | MsAxis::Phase | MsAxis::Real | MsAxis::Imaginary
        )
        && super::time_spectra_columns::is_streamable_column(ms, plot.data_column, input)
        && plot
            .iteration
            .iteraxis
            .is_none_or(|a| a == super::MsIterationAxis::SpectralWindow)
        && !plot.averaging.scalar
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && x_ok_for_freqframe
        && !(input.time_bins.is_none() && avgchannel_gt1 && derived.is_some());
    if !common {
        return false;
    }
    if plot.averaging.avgbaseline {
        let spans = plot.averaging.avgscan || plot.averaging.avgfield;
        let mode_ok = input.time_bins.is_some() || (spans && derived.is_none());
        return !input.extended_derived
            && mode_ok
            && !avgchannel_gt1
            && !has_freqframe
            && matches!(plot.x_axis, MsAxis::Channel | MsAxis::Frequency)
            && matches!(
                plot.color_by,
                MsColorAxis::None | MsColorAxis::Correlation | MsColorAxis::SpectralWindow
            );
    }
    let color_ok = match plot.color_by {
        MsColorAxis::None
        | MsColorAxis::Correlation
        | MsColorAxis::SpectralWindow
        | MsColorAxis::Antenna1
        | MsColorAxis::Antenna2
        | MsColorAxis::Baseline => true,
        MsColorAxis::Field => !plot.averaging.avgfield,
        MsColorAxis::Scan => !plot.averaging.avgscan,
        _ => false,
    };
    if !color_ok {
        return false;
    }
    if input.time_bins.is_some() {
        matches!(
            plot.x_axis,
            MsAxis::Channel
                | MsAxis::Frequency
                | MsAxis::Velocity
                | MsAxis::UvWave
                | MsAxis::UvDistance
        )
    } else {
        matches!(
            plot.x_axis,
            MsAxis::Channel | MsAxis::Frequency | MsAxis::Velocity
        )
    }
}

pub(super) fn for_each_meta_chunk(
    table: &casa_tables::Table,
    rows: &[usize],
    chunk_rows: usize,
    mut f: impl FnMut(usize, &[usize], &[i32], &[bool], &[i32], &[i32]) -> Result<(), String>,
) -> Result<(), String> {
    for (ci, chunk) in rows.chunks(chunk_rows).enumerate() {
        let ids = selected_i32_values(table, "DATA_DESC_ID", chunk)?;
        let flags = super::selected_bool_values(table, "FLAG_ROW", chunk)?;
        let ant1 = selected_i32_values(table, "ANTENNA1", chunk)?;
        let ant2 = selected_i32_values(table, "ANTENNA2", chunk)?;
        f(ci * chunk_rows, chunk, &ids, &flags, &ant1, &ant2)?;
    }
    Ok(())
}

pub(super) fn order_groups_by_panel(group_count: &[u32], group_panel: &[i32]) -> Vec<usize> {
    let mut panel_ids: Vec<i32> = group_count
        .iter()
        .zip(group_panel)
        .filter_map(|(&cnt, &p)| (cnt > 0).then_some(p))
        .collect();
    panel_ids.sort_unstable();
    panel_ids.dedup();
    let pos = |p: i32| panel_ids.binary_search(&p).expect("present");
    let mut counts = vec![0usize; panel_ids.len()];
    for (&cnt, &panel) in group_count.iter().zip(group_panel) {
        if cnt > 0 {
            counts[pos(panel)] += 1;
        }
    }
    let mut cursor = vec![0usize; panel_ids.len()];
    let mut total = 0usize;
    for (dst, &c) in cursor.iter_mut().zip(&counts) {
        *dst = total;
        total += c;
    }
    let mut ordered = vec![0usize; total];
    for (g, (&cnt, &panel)) in group_count.iter().zip(group_panel).enumerate() {
        if cnt > 0 {
            let pi = pos(panel);
            ordered[cursor[pi]] = g;
            cursor[pi] += 1;
        }
    }
    ordered
}
