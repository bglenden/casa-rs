// SPDX-License-Identifier: LGPL-3.0-or-later
//! File-backed PlotMS figure streaming. Keeps the time planner, baseline
//! averaging, UVW weighting, and complex averaging arithmetic shared with
//! table export while holding bounded memory independent of MS size.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use casa_core::{ArrayValue, Complex64};
use casa_ms::MeasurementSet;
use casa_ms::SubTable;
use casa_ms::columns::frequency_columns::ChanFreqColumn;
use casa_mstransform::{PlotTimeGroups, TimeUvwAverage, WeightKind};
use ndarray::Ix2;

use super::plotms_columns;
use super::plotms_ordinates::TimeProjection;
use super::plotms_time_baselines::{Integration, TimeBaselineRow, TimeBaselineStatistics};
use super::time_spectra_columns::{
    BlockColumns, BlockVis, DerivedOp, FallbackReader, PackedVis, RowWeightBufs, STREAM_BLOCK_ROWS,
    SeriesSink, is_streamable_column, physical_data_column, read_block_uvw,
};
use super::{
    ChannelBin, FloatGrid, MsAxis, MsColorAxis, MsExploreSpec, MsIterationAxis, MsPlotPayload,
    MsPlotSpec, MsScatterPanelPayload, MsScatterSeries, PlotMsInput, VisibilityColumnProjection,
    apply_page_header_lines, iteration_group, metres_to_wavelengths, parse_correlation_selector,
    plot_channel_bins_for_window, plotms_page_headers, scatter_metadata, select_correlation_slots,
    selected_bool_values, selected_f64_values, selected_i32_values, spectral_layout,
    time_average_bucket, uvw_metres_coordinate, visibility_group,
};
use crate::{PlotLayerData, PlotPayloadWriter};

/// Figure layout and optional file-backed coordinates prepared together.
pub struct PlotMsFigureData {
    /// The complete inline payload or, for file-backed spectra, only the
    /// extrema used by the normal axis and panel layout calculations.
    pub layout: MsPlotPayload,
    /// Midnight reference for clock labels, when needed.
    pub clock_reference: Option<i64>,
    /// Per-panel, per-series binary point views, or empty for inline data.
    pub spectra: Vec<Vec<PlotLayerData>>,
}

impl PlotMsFigureData {
    /// Use the inline coordinates in the supplied payload.
    pub fn inline(layout: MsPlotPayload, clock_reference: Option<i64>) -> Self {
        Self {
            layout,
            clock_reference,
            spectra: Vec::new(),
        }
    }
}

fn eligible(ms: &MeasurementSet, plot: &MsPlotSpec, input: &PlotMsInput<'_>) -> bool {
    let derived = DerivedOp::from_column(plot.data_column);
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
        && is_streamable_column(ms, plot.data_column, input)
        && plot
            .iteration
            .iteraxis
            .is_none_or(|a| a == MsIterationAxis::SpectralWindow)
        && plot.averaging.avgchannel.is_none_or(|width| width <= 1)
        && !plot.averaging.scalar
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && plot.transforms.freqframe.is_none();
    if !common {
        return false;
    }
    if plot.averaging.avgbaseline {
        return !input.extended_derived
            && input.time_bins.is_some()
            && matches!(plot.x_axis, MsAxis::Channel | MsAxis::Frequency)
            && matches!(
                plot.color_by,
                MsColorAxis::None | MsColorAxis::Correlation | MsColorAxis::SpectralWindow
            )
            && !plot.averaging.avgscan
            && !plot.averaging.avgfield;
    }
    let color_ok = match plot.color_by {
        MsColorAxis::None | MsColorAxis::Correlation | MsColorAxis::SpectralWindow => true,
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
            MsAxis::Channel | MsAxis::Frequency | MsAxis::UvWave | MsAxis::UvDistance
        )
    } else {
        !plot.averaging.avgscan
            && !plot.averaging.avgfield
            && matches!(plot.x_axis, MsAxis::Channel | MsAxis::Frequency)
    }
}

struct Shape {
    window: i32,
    nchan: usize,
    ncorr: usize,
    channels: Vec<usize>,
    bins: Vec<ChannelBin>,
    chan_freq_hz: Vec<f64>,
    correlations: Vec<usize>,
    corr_labels: Vec<String>,
}

impl Shape {
    fn len(&self) -> usize {
        self.channels.len() * self.correlations.len()
    }
}

struct Batch {
    description: usize,
    range: std::ops::Range<usize>,
    groups: usize,
    group_first_slots: Vec<usize>,
}

struct Plan {
    shapes: HashMap<usize, Shape>,
    panels: BTreeMap<i32, Vec<Batch>>,
    slots: Vec<(usize, usize)>,
}

struct MetaColumns {
    fields: Option<Vec<i32>>,
    scans: Option<Vec<i32>>,
    observations: Option<Vec<i32>>,
    times: Option<Vec<f64>>,
    intervals: Option<Vec<f64>>,
}

impl MetaColumns {
    fn load(
        ms: &MeasurementSet,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let rows = input.row_order;
        let bucketed = input.time_bins.is_none();
        let need_field =
            bucketed || plot.averaging.avgbaseline || plot.color_by == MsColorAxis::Field;
        let need_scan =
            bucketed || plot.averaging.avgbaseline || plot.color_by == MsColorAxis::Scan;
        let need_baseline = plot.averaging.avgbaseline;
        let need_time = bucketed || need_baseline;
        Ok(Self {
            fields: need_field
                .then(|| selected_i32_values(table, "FIELD_ID", rows))
                .transpose()?,
            scans: need_scan
                .then(|| selected_i32_values(table, "SCAN_NUMBER", rows))
                .transpose()?,
            observations: need_baseline
                .then(|| selected_i32_values(table, "OBSERVATION_ID", rows))
                .transpose()?,
            times: need_time
                .then(|| selected_f64_values(table, "TIME", rows))
                .transpose()?,
            intervals: need_baseline
                .then(|| selected_f64_values(table, "INTERVAL", rows))
                .transpose()?,
        })
    }
}

struct ShapeLoader<'a> {
    dd: casa_ms::subtables::data_description::MsDataDescription<'a>,
    spw: casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    pol: casa_ms::subtables::polarization::MsPolarization<'a>,
    descriptions: scatter_metadata::Descriptions,
    cache: HashMap<(i32, usize), Vec<ChannelBin>>,
    selected: Option<Vec<i32>>,
    need_freq: bool,
}

impl<'a> ShapeLoader<'a> {
    fn new(ms: &'a MeasurementSet, spec: &MsExploreSpec) -> Result<Self, String> {
        let plot = &spec.plots[0];
        let selected = spec
            .selection
            .correlation
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .map(parse_correlation_selector)
            .transpose()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            dd: ms.data_description().map_err(|e| e.to_string())?,
            spw: ms.spectral_window().map_err(|e| e.to_string())?,
            pol: ms.polarization().map_err(|e| e.to_string())?,
            descriptions: scatter_metadata::Descriptions::default(),
            cache: HashMap::new(),
            selected,
            need_freq: matches!(plot.x_axis, MsAxis::Frequency | MsAxis::UvWave),
        })
    }

    fn load<'s>(
        &mut self,
        shapes: &'s mut HashMap<usize, Shape>,
        d: usize,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
    ) -> Result<Option<&'s Shape>, String> {
        if d >= self.dd.row_count() {
            return Ok(None);
        }
        let shape = match shapes.entry(d) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let window = self.descriptions.window(&self.dd, d)?;
                let nchan = self
                    .spw
                    .num_chan(window as usize)
                    .map_err(|e| e.to_string())? as usize;
                let types = self.descriptions.correlations(&self.dd, &self.pol, d)?;
                let ncorr = types.len();
                let corr_pairs = select_correlation_slots(ncorr, types, self.selected.as_deref());
                let correlations = corr_pairs.iter().map(|(i, _)| *i).collect();
                let corr_labels = corr_pairs.into_iter().map(|(_, l)| l).collect();
                let chan_bins = plot_channel_bins_for_window(
                    nchan,
                    plot,
                    window,
                    Some(input),
                    &mut self.cache,
                )?;
                let channels = chan_bins.iter().map(|bin| bin.start).collect();
                let chan_freq_hz = if self.need_freq {
                    self.spw
                        .chan_freq(window as usize)
                        .map_err(|e| e.to_string())?
                } else {
                    Vec::new()
                };
                e.insert(Shape {
                    window,
                    nchan,
                    ncorr,
                    channels,
                    bins: chan_bins.to_vec(),
                    chan_freq_hz,
                    correlations,
                    corr_labels,
                })
            }
        };
        Ok((shape.len() > 0).then_some(&*shape))
    }
}

impl Plan {
    fn pack<K: Ord>(
        shapes: HashMap<usize, Shape>,
        groups: BTreeMap<K, (usize, Vec<usize>)>,
        panel_of: impl Fn(&K) -> i32,
        row_count: usize,
    ) -> Self {
        let mut plan = Self {
            shapes,
            panels: BTreeMap::new(),
            slots: Vec::with_capacity(row_count),
        };
        for (key, (d, rows)) in groups {
            let panel = panel_of(&key);
            let capacity = (1_048_576 / plan.shapes[&d].len()).max(1);
            let batches = plan.panels.entry(panel).or_default();
            if batches
                .last()
                .is_none_or(|b| b.description != d || b.groups >= capacity)
            {
                let start = plan.slots.len();
                batches.push(Batch {
                    description: d,
                    range: start..start,
                    groups: 0,
                    group_first_slots: Vec::new(),
                });
            }
            let batch = batches.last_mut().expect("nonempty batch list");
            let first_slot = rows[0];
            plan.slots
                .extend(rows.into_iter().map(|slot| (slot, batch.groups)));
            batch.range.end = plan.slots.len();
            batch.group_first_slots.push(first_slot);
            batch.groups += 1;
        }
        for b in plan.panels.values_mut().flatten() {
            plan.slots[b.range.clone()].sort_unstable_by_key(|&(slot, _)| slot);
        }
        plan
    }

    fn new_binned(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        bins: &PlotTimeGroups,
    ) -> Result<Self, String> {
        let plot = &spec.plots[0];
        let mut loader = ShapeLoader::new(ms, spec)?;
        let mut shapes = HashMap::new();
        let mut groups = BTreeMap::new();
        let ids = selected_i32_values(ms.main_table(), "DATA_DESC_ID", input.row_order)?;
        for (slot, id) in ids.into_iter().enumerate() {
            if id < 0 {
                continue;
            }
            let d = id as usize;
            let Some(shape) = loader.load(&mut shapes, d, plot, input)? else {
                continue;
            };
            let panel = plot.iteration.iteraxis.map_or(0, |_| shape.window);
            groups
                .entry((panel, bins.group(slot)))
                .or_insert_with(|| (d, Vec::new()))
                .1
                .push(slot);
        }
        Ok(Self::pack(
            shapes,
            groups,
            |&(panel, _)| panel,
            input.row_order.len(),
        ))
    }

    fn new_bucketed(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        meta: &MetaColumns,
    ) -> Result<Option<Self>, String> {
        let plot = &spec.plots[0];
        let avgtime = plot.averaging.avgtime.expect("checked by eligible");
        let table = ms.main_table();
        let rows = input.row_order;
        let ids = selected_i32_values(table, "DATA_DESC_ID", rows)?;
        let flag_rows = selected_bool_values(table, "FLAG_ROW", rows)?;
        let ant1 = selected_i32_values(table, "ANTENNA1", rows)?;
        let ant2 = selected_i32_values(table, "ANTENNA2", rows)?;
        let fields = meta.fields.as_deref().expect("fields loaded");
        let scans = meta.scans.as_deref().expect("scans loaded");
        let times = meta.times.as_deref().expect("times loaded");
        let mut loader = ShapeLoader::new(ms, spec)?;
        let mut shapes = HashMap::new();
        let mut origins: HashMap<(i32, i32, i32, i32, i32), f64> = HashMap::new();
        let mut row_keys = Vec::with_capacity(rows.len());

        for (slot, &id) in ids.iter().enumerate() {
            if flag_rows[slot] || id < 0 {
                continue;
            }
            let d = id as usize;
            let Some(shape) = loader.load(&mut shapes, d, plot, input)? else {
                continue;
            };
            let scope = (
                fields[slot],
                scans[slot],
                shape.window,
                ant1[slot],
                ant2[slot],
            );
            let t = times[slot];
            origins
                .entry(scope)
                .and_modify(|origin| {
                    if t < *origin {
                        *origin = t;
                    }
                })
                .or_insert(t);
            let panel = plot.iteration.iteraxis.map_or(0, |_| shape.window);
            row_keys.push((slot, d, panel, scope, t));
        }

        type BucketKey = (i32, i32, i32, i32, i32, i32, i64);
        let mut groups: BTreeMap<BucketKey, (usize, Vec<usize>)> = BTreeMap::new();
        for (slot, d, panel, scope, t) in row_keys {
            let (field_id, scan_num, window, a1, a2) = scope;
            let bucket = time_average_bucket(t, origins[&scope], avgtime);
            let key = (panel, window, field_id, scan_num, a1, a2, bucket);
            let entry = groups.entry(key).or_insert_with(|| (d, Vec::new()));
            if entry.0 != d {
                return Ok(None);
            }
            entry.1.push(slot);
        }
        Ok(Some(Self::pack(
            shapes,
            groups,
            |&(panel, ..)| panel,
            rows.len(),
        )))
    }
}

fn has_uniform_frequency_frame(ms: &MeasurementSet, shapes: &HashMap<usize, Shape>) -> bool {
    let Ok(windows) = ms.spectral_window() else {
        return false;
    };
    let freq_col = ChanFreqColumn::new(windows.table());
    let mut reference = None;
    for shape in shapes.values() {
        let Ok(frame) = freq_col.frequency_reference(shape.window as usize) else {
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

#[derive(Clone, Copy, Default)]
struct WeightedSum {
    count: usize,
    weight_sum: f64,
    weighted_sum: Complex64,
    unweighted_sum: Complex64,
}

impl WeightedSum {
    fn push(&mut self, value: Complex64, weight: f64) {
        self.count += 1;
        self.weight_sum += weight;
        self.weighted_sum += value * weight;
        self.unweighted_sum += value;
    }

    fn vector_mean(self) -> Option<Complex64> {
        if self.count == 0 {
            return None;
        }
        Some(if self.weight_sum > 0.0 {
            self.weighted_sum / self.weight_sum
        } else {
            Complex64::new(0.0, 0.0)
        })
    }

    fn project(self, axis: MsAxis, zero_invalid_weight: bool) -> Option<f64> {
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

enum BatchSums {
    Direct(Vec<Option<TimeProjection>>),
    Weighted(Vec<WeightedSum>),
}

impl BatchSums {
    fn new(direct: bool, len: usize) -> Self {
        if direct {
            Self::Direct(vec![None; len])
        } else {
            Self::Weighted(vec![WeightedSum::default(); len])
        }
    }

    fn push_sample(&mut self, offset: usize, sample: Complex64, weight: f32, unit: bool) {
        match self {
            Self::Direct(sums) => {
                let s = TimeProjection::from_sample(
                    casa_core::Complex32::new(sample.re as f32, sample.im as f32),
                    weight,
                );
                match &mut sums[offset] {
                    Some(total) => total.accumulate(s),
                    None => sums[offset] = Some(s),
                }
            }
            Self::Weighted(sums) => {
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    return;
                }
                let w = if unit { 1.0 } else { f64::from(weight) };
                sums[offset].push(sample, w);
            }
        }
    }

    fn push_operands(
        &mut self,
        offset: usize,
        projection: VisibilityColumnProjection,
        data: casa_core::Complex32,
        w_data: f32,
        model: casa_core::Complex32,
        w_model: f32,
    ) {
        let Self::Direct(sums) = self else {
            unreachable!("extended derived averaging always uses Direct TimeProjection");
        };
        let s = TimeProjection::from_operands(Some(projection), data, w_data, model, w_model);
        match &mut sums[offset] {
            Some(total) => total.accumulate(s),
            None => sums[offset] = Some(s),
        }
    }

    fn project(&self, offset: usize, axis: MsAxis, zero_invalid_weight: bool) -> Option<f64> {
        match self {
            Self::Direct(sums) => sums[offset].as_ref().and_then(|s| s.project(axis)),
            Self::Weighted(sums) => sums[offset].project(axis, zero_invalid_weight),
        }
    }
}

struct StreamCtx<'a> {
    ms: &'a MeasurementSet,
    plot: &'a MsPlotSpec,
    input: &'a PlotMsInput<'a>,
    bins: Option<&'a PlotTimeGroups>,
    meta: &'a MetaColumns,
    field: &'a casa_ms::subtables::field::MsField<'a>,
    windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    block_cols: BlockColumns,
    derived: Option<DerivedOp>,
    extended_derived: bool,
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    use_time_projection: bool,
    zero_invalid_weight: bool,
    row_kind: WeightKind,
}

impl StreamCtx<'_> {
    fn x_coords(&self, shape: &Shape, chan: usize, uvw: Option<[f64; 3]>) -> (f64, f64) {
        match self.plot.x_axis {
            MsAxis::Channel => {
                let c = chan as f64;
                (c, c)
            }
            MsAxis::Frequency => {
                let hz = shape.chan_freq_hz[chan];
                (hz, hz / 1e9)
            }
            MsAxis::UvDistance => {
                let m = uvw_metres_coordinate(MsAxis::UvDistance, uvw.expect("uvw present"));
                (m, m)
            }
            MsAxis::UvWave => {
                let m = uvw_metres_coordinate(MsAxis::UvWave, uvw.expect("uvw present"));
                let w = metres_to_wavelengths(m, shape.chan_freq_hz[chan]);
                (w, w)
            }
            _ => unreachable!("checked by eligible"),
        }
    }

    fn series_id(&self, shape: &Shape, first_slot: usize, corr_idx: usize) -> (String, String) {
        if self.plot.color_by == MsColorAxis::None {
            return ("all".into(), "All data".into());
        }
        let f_id = self.meta.fields.as_ref().map_or(0, |v| v[first_slot]);
        let s_id = self.meta.scans.as_ref().map_or(0, |v| v[first_slot]);
        let corr_label = shape.corr_labels.get(corr_idx).map(String::as_str);
        visibility_group(
            self.plot.color_by,
            f_id,
            self.field,
            shape.window,
            self.windows,
            s_id,
            0,
            0,
            corr_label,
            None,
        )
    }

    fn uvw_weight(&self, shape: &Shape, row_w: &RowWeightBufs) -> f64 {
        shape
            .correlations
            .iter()
            .map(|&c| f64::from(row_w.scalar_weight(self.row_kind, c)))
            .sum()
    }

    fn uvw_weight_slice(&self, shape: &Shape, row_w: &[f32]) -> f64 {
        shape
            .correlations
            .iter()
            .map(|&c| match self.row_kind {
                WeightKind::Unit => 1.0,
                _ => f64::from(row_w[c]),
            })
            .sum()
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_packed_block(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[(usize, usize)],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut RowWeightBufs,
    sums: &mut BatchSums,
    uvws: &mut Option<Vec<TimeUvwAverage>>,
) -> Result<usize, String> {
    let width = shape.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let m_slice = vis.model.as_ref().and_then(|m| m.as_slice_memory_order());
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let (n_corr, n_chan) = (vis.n_corr, vis.n_chan);
    let row_stride = n_corr * n_chan;
    let mut rows_out = 0usize;
    for (r_idx, &(_, group)) in chunk.iter().enumerate() {
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        let g_base = group * width;
        let mut contributed = false;
        for (ci, &chan) in shape.channels.iter().enumerate() {
            let c_base = g_base + ci * n_sel_corr;
            for (ki, &corr) in shape.correlations.iter().enumerate() {
                let idx = r_base + chan * n_corr + corr;
                if f_slice[idx] {
                    continue;
                }
                contributed = true;
                let w_data = row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr);
                if ctx.extended_derived {
                    let op = ctx.derived.expect("extended_derived requires DerivedOp");
                    let m = m_slice.expect("derived packed block has model")[idx];
                    let w_model =
                        row_w.sample_weight(ctx.model_weight_kind, w_spec, s_spec, idx, corr);
                    sums.push_operands(
                        c_base + ki,
                        op.to_projection(),
                        d_slice[idx],
                        w_data,
                        m,
                        w_model,
                    );
                } else {
                    let v = d_slice[idx];
                    let obs64 = Complex64::new(f64::from(v.re), f64::from(v.im));
                    let sample = match ctx.derived {
                        Some(op) => {
                            let m = m_slice.expect("derived packed block has model")[idx];
                            op.combine_pre_average(
                                obs64,
                                Complex64::new(f64::from(m.re), f64::from(m.im)),
                            )
                        }
                        None => obs64,
                    };
                    sums.push_sample(c_base + ki, sample, w_data, unit_data);
                }
            }
        }
        rows_out += 1;
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            let _ = u_avg[group].add(bu[r_idx], !contributed, ctx.uvw_weight(shape, row_w));
        }
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn accumulate_fallback_block(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[(usize, usize)],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut Vec<f32>,
    sums: &mut BatchSums,
    uvws: &mut Option<Vec<TimeUvwAverage>>,
) -> Result<usize, String> {
    let width = shape.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let mut rows_out = 0usize;
    for (r_idx, &(_, group)) in chunk.iter().enumerate() {
        let flag_cell = fb.flags.get(r_idx)?;
        let ArrayValue::Bool(f_arr) = &*flag_cell else {
            return Err("PlotMS requires Boolean flags".into());
        };
        let f_view = f_arr
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires 2D flags")?;
        let d_grid = fb.row_data(r_idx)?;
        let m_grid = fb.row_model(r_idx)?;
        let data_w = fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan)?;
        let model_w = if ctx.extended_derived {
            if ctx.model_weight_kind == ctx.data_weight_kind {
                None
            } else {
                fb.row_weights(r_idx, ctx.model_weight_kind, shape.ncorr, shape.nchan)?
            }
        } else {
            None
        };
        let g_base = group * width;
        let mut contributed = false;
        for (ci, &chan) in shape.channels.iter().enumerate() {
            let c_base = g_base + ci * n_sel_corr;
            for (ki, &corr) in shape.correlations.iter().enumerate() {
                if f_view[[corr, chan]] {
                    continue;
                }
                contributed = true;
                let cell_idx = corr * d_grid.chan_count + chan;
                let w_data = data_w
                    .as_ref()
                    .map_or(1.0_f32, |g| g.values[cell_idx] as f32);
                let obs64 = d_grid.values[cell_idx];
                if ctx.extended_derived {
                    let op = ctx.derived.expect("extended_derived requires DerivedOp");
                    let m64 = m_grid.as_ref().expect("derived fallback has model").values[cell_idx];
                    let w_model = if ctx.model_weight_kind == ctx.data_weight_kind {
                        w_data
                    } else {
                        model_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                    };
                    sums.push_operands(
                        c_base + ki,
                        op.to_projection(),
                        casa_core::Complex32::new(obs64.re as f32, obs64.im as f32),
                        w_data,
                        casa_core::Complex32::new(m64.re as f32, m64.im as f32),
                        w_model,
                    );
                } else {
                    let sample = match ctx.derived {
                        Some(op) => {
                            let m64 = m_grid.as_ref().expect("derived fallback has model").values
                                [cell_idx];
                            op.combine_pre_average(obs64, m64)
                        }
                        None => obs64,
                    };
                    sums.push_sample(c_base + ki, sample, w_data, unit_data);
                }
            }
        }
        rows_out += 1;
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            fb.row_scalar_weights(r_idx, ctx.row_kind, shape.ncorr, row_w)?;
            let _ = u_avg[group].add(bu[r_idx], !contributed, ctx.uvw_weight_slice(shape, row_w));
        }
    }
    Ok(rows_out)
}

fn flush_direct_batch(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    batch: &Batch,
    sums: &BatchSums,
    uvws: Option<&[TimeUvwAverage]>,
    sink: &mut SeriesSink<'_>,
) -> Result<(), String> {
    let width = shape.len();
    let n_sel_corr = shape.correlations.len();
    let axis = ctx.plot.y_axis();
    for g in 0..batch.groups {
        let uvw = uvws.map(|u| u[g].mean());
        let first_slot = batch.group_first_slots[g];
        let g_base = g * width;
        for (ci, &chan) in shape.channels.iter().enumerate() {
            let (x_raw, x_scaled) = ctx.x_coords(shape, chan, uvw);
            let c_base = g_base + ci * n_sel_corr;
            for ki in 0..n_sel_corr {
                let Some(value) = sums.project(c_base + ki, axis, ctx.zero_invalid_weight) else {
                    continue;
                };
                let (key, label) = ctx.series_id(shape, first_slot, ki);
                sink.write_point(&key, &label, &key, x_raw, x_scaled, value)?;
            }
        }
    }
    Ok(())
}

fn accumulate_direct_batch(
    ctx: &StreamCtx<'_>,
    plan: &Plan,
    batch: &Batch,
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let shape = &plan.shapes[&batch.description];
    let need_uvw = matches!(ctx.plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let mut sums = BatchSums::new(ctx.use_time_projection, batch.groups * shape.len());
    let mut uvws = need_uvw.then(|| {
        (0..batch.groups)
            .map(|_| TimeUvwAverage::default())
            .collect::<Vec<_>>()
    });
    let mut row_w = RowWeightBufs::default();
    let mut fb_w = Vec::with_capacity(shape.ncorr);
    let mut rows_out = 0usize;
    let slice = &plan.slots[batch.range.clone()];
    let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);

    for chunk in slice.chunks(STREAM_BLOCK_ROWS) {
        block_rows.clear();
        block_rows.extend(chunk.iter().map(|&(slot, _)| ctx.input.row_order[slot]));
        let block_uvw = need_uvw
            .then(|| read_block_uvw(ctx.ms, &block_rows))
            .transpose()?;
        let vis = BlockVis::read(
            ctx.ms,
            ctx.block_cols,
            &block_rows,
            shape.ncorr,
            shape.nchan,
        )?;
        rows_out += match vis {
            BlockVis::Packed(packed) => accumulate_packed_block(
                ctx,
                shape,
                chunk,
                &packed,
                block_uvw.as_deref(),
                &mut row_w,
                &mut sums,
                &mut uvws,
            )?,
            BlockVis::Fallback { rows } => accumulate_fallback_block(
                ctx,
                shape,
                chunk,
                &rows,
                block_uvw.as_deref(),
                &mut fb_w,
                &mut sums,
                &mut uvws,
            )?,
        };
    }

    flush_direct_batch(ctx, shape, batch, &sums, uvws.as_deref(), sink)?;
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn observe_baseline_packed(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    shape: &Shape,
    desc: usize,
    chunk: &[(usize, usize)],
    vis: &PackedVis,
    row_w: &mut RowWeightBufs,
    grid_buf: &mut FloatGrid,
    stats: &mut TimeBaselineStatistics,
    per_group_sums: &mut HashMap<usize, (usize, Vec<WeightedSum>)>,
) -> Result<usize, String> {
    let fields = ctx.meta.fields.as_ref().expect("fields loaded");
    let scans = ctx.meta.scans.as_ref().expect("scans loaded");
    let obs = ctx.meta.observations.as_ref().expect("obs loaded");
    let times = ctx.meta.times.as_ref().expect("times loaded");
    let intervals = ctx.meta.intervals.as_ref().expect("intervals loaded");
    let width = shape.len();
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let m_slice = vis.model.as_ref().and_then(|m| m.as_slice_memory_order());
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let (n_corr, n_chan) = (vis.n_corr, vis.n_chan);
    let row_stride = n_corr * n_chan;
    let mut rows_out = 0usize;

    for (r_idx, &(slot, _)) in chunk.iter().enumerate() {
        let time_group = bins.group(slot);
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        for c in 0..n_corr {
            let row_dst = &mut grid_buf.values[c * n_chan..(c + 1) * n_chan];
            for (k, dst) in row_dst.iter_mut().enumerate() {
                let idx = r_base + k * n_corr + c;
                *dst = f64::from(row_w.sample_weight(ctx.row_kind, w_spec, s_spec, idx, c));
            }
        }
        let entry = per_group_sums
            .entry(time_group)
            .or_insert_with(|| (desc, vec![WeightedSum::default(); width]));
        let mut contributed = false;
        for (&chan, cells) in shape
            .channels
            .iter()
            .zip(entry.1.chunks_exact_mut(shape.correlations.len()))
        {
            for (&corr, cell) in shape.correlations.iter().zip(cells) {
                let idx = r_base + chan * n_corr + corr;
                if f_slice[idx] {
                    continue;
                }
                contributed = true;
                let v = d_slice[idx];
                let obs64 = Complex64::new(f64::from(v.re), f64::from(v.im));
                let sample = match ctx.derived {
                    Some(op) => {
                        let m = m_slice.expect("derived packed block has model")[idx];
                        op.combine_pre_average(
                            obs64,
                            Complex64::new(f64::from(m.re), f64::from(m.im)),
                        )
                    }
                    None => obs64,
                };
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    continue;
                }
                let w =
                    f64::from(row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr));
                cell.push(sample, w);
            }
        }
        let f_arr = vis
            .flags
            .index_axis(ndarray::Axis(2), r_idx)
            .into_dimensionality::<Ix2>()
            .expect("2D flag slice");
        stats.observe(TimeBaselineRow {
            time_group,
            partition: [obs[slot], scans[slot], fields[slot], shape.window],
            integration: Integration {
                time: times[slot],
                interval: intervals[slot],
            },
            first_correlation: Some(shape.correlations[0]),
            visibility_shape: None,
            bins: &shape.bins,
            flags: &f_arr,
            weights: (ctx.row_kind != WeightKind::Unit).then_some(grid_buf),
            has_unflagged_visibility: contributed,
        });
        rows_out += 1;
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn observe_baseline_fallback(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    shape: &Shape,
    desc: usize,
    chunk: &[(usize, usize)],
    rows: &[usize],
    stats: &mut TimeBaselineStatistics,
    per_group_sums: &mut HashMap<usize, (usize, Vec<WeightedSum>)>,
) -> Result<usize, String> {
    let fields = ctx.meta.fields.as_ref().expect("fields loaded");
    let scans = ctx.meta.scans.as_ref().expect("scans loaded");
    let obs = ctx.meta.observations.as_ref().expect("obs loaded");
    let times = ctx.meta.times.as_ref().expect("times loaded");
    let intervals = ctx.meta.intervals.as_ref().expect("intervals loaded");
    let width = shape.len();
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let mut rows_out = 0usize;

    for (r_idx, &(slot, _)) in chunk.iter().enumerate() {
        let time_group = bins.group(slot);
        let flag_cell = fb.flags.get(r_idx)?;
        let ArrayValue::Bool(f_arr) = &*flag_cell else {
            return Err("PlotMS requires Boolean flags".into());
        };
        let f_view = f_arr
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires 2D flags")?;
        let d_grid = fb.row_data(r_idx)?;
        let m_grid = fb.row_model(r_idx)?;
        let data_w = fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan)?;
        let row_w = if ctx.row_kind == ctx.data_weight_kind {
            None
        } else {
            fb.row_weights(r_idx, ctx.row_kind, shape.ncorr, shape.nchan)?
        };
        let entry = per_group_sums
            .entry(time_group)
            .or_insert_with(|| (desc, vec![WeightedSum::default(); width]));
        let mut contributed = false;
        for (&chan, cells) in shape
            .channels
            .iter()
            .zip(entry.1.chunks_exact_mut(shape.correlations.len()))
        {
            for (&corr, cell) in shape.correlations.iter().zip(cells) {
                if f_view[[corr, chan]] {
                    continue;
                }
                contributed = true;
                let cell_idx = corr * d_grid.chan_count + chan;
                let obs64 = d_grid.values[cell_idx];
                let sample = match ctx.derived {
                    Some(op) => {
                        let m64 =
                            m_grid.as_ref().expect("derived fallback has model").values[cell_idx];
                        op.combine_pre_average(obs64, m64)
                    }
                    None => obs64,
                };
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    continue;
                }
                let w = data_w.as_ref().map_or(1.0, |g| g.values[cell_idx]);
                cell.push(sample, w);
            }
        }
        let stats_weights = if ctx.row_kind == ctx.data_weight_kind {
            data_w.as_ref()
        } else {
            row_w.as_ref()
        };
        stats.observe(TimeBaselineRow {
            time_group,
            partition: [obs[slot], scans[slot], fields[slot], shape.window],
            integration: Integration {
                time: times[slot],
                interval: intervals[slot],
            },
            first_correlation: Some(shape.correlations[0]),
            visibility_shape: None,
            bins: &shape.bins,
            flags: &f_view,
            weights: stats_weights,
            has_unflagged_visibility: contributed,
        });
        rows_out += 1;
    }
    Ok(rows_out)
}

fn stream_baseline_averaged_window(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    plan: &Plan,
    batches: &[&Batch],
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let mut stats = TimeBaselineStatistics::default();
    let mut per_group_sums: HashMap<usize, (usize, Vec<WeightedSum>)> = HashMap::new();
    let mut rows_out = 0usize;
    let mut row_w = RowWeightBufs::default();
    let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);

    for batch in batches {
        let shape = &plan.shapes[&batch.description];
        let slice = &plan.slots[batch.range.clone()];
        let mut grid_buf = FloatGrid {
            corr_count: shape.ncorr,
            chan_count: shape.nchan,
            values: vec![0.0; shape.ncorr * shape.nchan],
        };
        for chunk in slice.chunks(STREAM_BLOCK_ROWS) {
            block_rows.clear();
            block_rows.extend(chunk.iter().map(|&(slot, _)| ctx.input.row_order[slot]));
            let vis = BlockVis::read(
                ctx.ms,
                ctx.block_cols,
                &block_rows,
                shape.ncorr,
                shape.nchan,
            )?;
            rows_out += match vis {
                BlockVis::Packed(packed) => observe_baseline_packed(
                    ctx,
                    bins,
                    shape,
                    batch.description,
                    chunk,
                    &packed,
                    &mut row_w,
                    &mut grid_buf,
                    &mut stats,
                    &mut per_group_sums,
                )?,
                BlockVis::Fallback { rows } => observe_baseline_fallback(
                    ctx,
                    bins,
                    shape,
                    batch.description,
                    chunk,
                    &rows,
                    &mut stats,
                    &mut per_group_sums,
                )?,
            };
        }
    }

    let tb_plan = stats.plan(bins, ctx.input.row_order, &ctx.plot.averaging)?;
    let mut combined: BTreeMap<(usize, usize), (usize, Vec<WeightedSum>)> = BTreeMap::new();
    for (time_group, (desc, sums)) in per_group_sums {
        let Some((out_group, weight)) = tb_plan.output_group_and_weight(time_group) else {
            continue;
        };
        let shape = &plan.shapes[&desc];
        let entry = combined
            .entry((out_group, desc))
            .or_insert_with(|| (desc, vec![WeightedSum::default(); shape.len()]));
        for (dst, src) in entry.1.iter_mut().zip(sums) {
            if let Some(mean) = src.vector_mean() {
                dst.push(mean, weight);
            }
        }
    }
    let axis = ctx.plot.y_axis();
    for (_, (desc, sums)) in combined {
        let shape = &plan.shapes[&desc];
        for (&chan, cells) in shape
            .channels
            .iter()
            .zip(sums.chunks_exact(shape.correlations.len()))
        {
            let (x_raw, x_scaled) = ctx.x_coords(shape, chan, None);
            for (ci, acc) in cells.iter().enumerate() {
                let Some(value) = acc.project(axis, true) else {
                    continue;
                };
                let (key, label) = ctx.series_id(shape, 0, ci);
                sink.write_point(&key, &label, &key, x_raw, x_scaled, value)?;
            }
        }
    }
    Ok(rows_out)
}

fn stream_baseline_averaged_panel(
    ctx: &StreamCtx<'_>,
    plan: &Plan,
    batches: &[Batch],
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let bins = ctx.bins.expect("avgbaseline requires time_bins");
    let mut by_window: BTreeMap<i32, Vec<&Batch>> = BTreeMap::new();
    for batch in batches {
        let window = plan.shapes[&batch.description].window;
        by_window.entry(window).or_default().push(batch);
    }
    let mut rows_out = 0usize;
    for window_batches in by_window.values() {
        rows_out += stream_baseline_averaged_window(ctx, bins, plan, window_batches, sink)?;
    }
    Ok(rows_out)
}

pub(super) fn stream(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    arrays: &Path,
) -> Result<Option<PlotMsFigureData>, String> {
    let [plot] = spec.plots.as_slice() else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX || !eligible(ms, plot, input) {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let meta = MetaColumns::load(ms, plot, input)?;
    let plan = match input.time_bins {
        Some(bins) => Plan::new_binned(ms, spec, input, bins)?,
        None => match Plan::new_bucketed(ms, spec, input, &meta)? {
            Some(plan) => plan,
            None => return Ok(None),
        },
    };
    if plot.x_axis == MsAxis::UvWave && !has_uniform_frequency_frame(ms, &plan.shapes) {
        return Ok(None);
    }
    let derived = DerivedOp::from_column(plot.data_column);
    let direct_time_projection = input.time_bins.is_some()
        && !plot.averaging.avgbaseline
        && !input.extended_derived
        && (plotms_columns::uses_averaged_geometry_coordinates(plot)
            || plotms_columns::uses_direct_vector_time_projection(
                plot,
                input.x_data_column,
                input.prefer_float_data,
            ));
    let use_time_projection = input.extended_derived || direct_time_projection;
    let (data_weight_kind, model_weight_kind, row_kind) = if input.time_bins.is_some() {
        let kinds = plotms_columns::weight_kinds(ms, plot, input);
        let model_kind = if input.extended_derived {
            kinds.model.unwrap_or(WeightKind::Unit)
        } else {
            WeightKind::Unit
        };
        (kinds.axes[1], model_kind, kinds.row_weight)
    } else {
        (
            WeightKind::Calibrated,
            WeightKind::Unit,
            WeightKind::Calibrated,
        )
    };
    let data_col = physical_data_column(ms, plot.data_column);
    let model_col = derived.map(|_| "MODEL_DATA");
    let block_cols = BlockColumns::new(
        ms,
        data_col,
        model_col,
        &[data_weight_kind, model_weight_kind, row_kind],
        true,
    );
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let ctx = StreamCtx {
        ms,
        plot,
        input,
        bins: input.time_bins,
        meta: &meta,
        field: &field,
        windows: &windows,
        block_cols,
        derived,
        extended_derived: input.extended_derived,
        data_weight_kind,
        model_weight_kind,
        use_time_projection,
        zero_invalid_weight: input.time_bins.is_some(),
        row_kind,
    };
    let multi = plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let mut panels = Vec::new();
    let mut spectra = Vec::new();
    let (mut total_rows, mut total_points) = (0usize, 0usize);

    for (&id, batches) in &plan.panels {
        let mut sink = SeriesSink::new(&mut writer, multi);
        let panel_rows = if plot.averaging.avgbaseline {
            stream_baseline_averaged_panel(&ctx, &plan, batches, &mut sink)?
        } else {
            let mut r = 0usize;
            for b in batches {
                r += accumulate_direct_batch(&ctx, &plan, b, &mut sink)?;
            }
            r
        };
        let finalized = sink.finish()?;
        if finalized.is_empty() {
            continue;
        }
        let panel_points: usize = finalized.iter().map(|s| s.points).sum();
        let mut panel_layers = Vec::with_capacity(finalized.len());
        let mut panel_series = Vec::with_capacity(finalized.len());
        for s in finalized {
            panel_layers.push(s.layer);
            panel_series.push(MsScatterSeries {
                label: s.label,
                color_group: s.color_group,
                y_axis: plot.y_axis(),
                y_index: 0,
                points: s.bounds.to_vec(),
                provenance: vec![],
                plotms_metadata: vec![],
                plotms_averaged_ids: None,
                plotms_reporting_frequencies_hz: vec![],
            });
        }
        let (key, label, _) =
            iteration_group(plot.iteration.iteraxis, 0, &field, id, &windows, 0, None);
        total_rows += panel_rows;
        total_points += panel_points;
        spectra.push(panel_layers);
        panels.push(MsScatterPanelPayload {
            key,
            summary: format!(
                "{label}. Rows={panel_rows} Points={panel_points} Data column={}",
                plot.data_column
            ),
            label,
            series: panel_series,
        });
    }
    writer.finish().map_err(|e| e.to_string())?;
    let mut layout = spectral_layout(plot, input, panels, total_rows, total_points)?;
    apply_page_header_lines(&mut layout, plotms_page_headers::lines(ms, spec, input));
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference: None,
        spectra,
    }))
}
