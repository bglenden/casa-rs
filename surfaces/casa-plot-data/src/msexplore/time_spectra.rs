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
use super::plotms_time_baselines::{Integration, TimeBaselineRow, TimeBaselineStatistics};
use super::time_spectra_columns::{
    BlockColumns, BlockVis, DerivedOp, FallbackReader, PackedVis, RowWeightBufs, STREAM_BLOCK_ROWS,
    SeriesSink, is_streamable_column, physical_data_column, read_block_uvw,
};
use super::time_spectra_spectral::{
    BatchSums, BatchSumsConfig, BufferTimeTracker, CachedConversion, ChannelShape,
    FrameConversionCache, GroupSpectralAcc, MetaColumns, SpectralConfig, WeightedSum,
    fallback_has_unflagged_input, has_uniform_frequency_frame_ids, packed_has_unflagged_input,
    spectral_x_coords,
};
use super::{
    FloatGrid, MsAxis, MsColorAxis, MsExploreSpec, MsIterationAxis, MsPlotPayload, MsPlotSpec,
    MsScatterPanelPayload, MsScatterSeries, PlotMsInput, apply_page_header_lines, iteration_group,
    metres_to_wavelengths, parse_correlation_selector, plot_channel_bins_for_window,
    plotms_page_headers, scatter_metadata, select_correlation_slots, selected_bool_values,
    selected_i32_values, spectral_layout, time_average_bucket, uvw_metres_coordinate,
    visibility_group,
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
        && is_streamable_column(ms, plot.data_column, input)
        && plot
            .iteration
            .iteraxis
            .is_none_or(|a| a == MsIterationAxis::SpectralWindow)
        && !plot.averaging.scalar
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && x_ok_for_freqframe
        && !(input.time_bins.is_none() && avgchannel_gt1 && derived.is_some());
    if !common {
        return false;
    }
    if plot.averaging.avgbaseline {
        return !input.extended_derived
            && input.time_bins.is_some()
            && !avgchannel_gt1
            && !has_freqframe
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

struct Shape {
    window: i32,
    nchan: usize,
    ncorr: usize,
    spectral: ChannelShape,
    correlations: Vec<usize>,
    corr_labels: Vec<String>,
}

impl Shape {
    fn len(&self) -> usize {
        self.spectral.bins.len() * self.correlations.len()
    }

    fn time_channel_len(&self) -> usize {
        self.spectral.total_bin_channels() * self.correlations.len()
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

struct ShapeLoader<'a> {
    dd: casa_ms::subtables::data_description::MsDataDescription<'a>,
    spw: casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    pol: casa_ms::subtables::polarization::MsPolarization<'a>,
    descriptions: scatter_metadata::Descriptions,
    cache: HashMap<(i32, usize), Vec<super::ChannelBin>>,
    selected: Option<Vec<i32>>,
    need_freq: bool,
    use_time_plot_ref: bool,
}

impl<'a> ShapeLoader<'a> {
    fn new(
        ms: &'a MeasurementSet,
        spec: &MsExploreSpec,
        need_freq: bool,
        use_time_plot_ref: bool,
    ) -> Result<Self, String> {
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
            need_freq,
            use_time_plot_ref,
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
                let freq_col = self
                    .need_freq
                    .then(|| ChanFreqColumn::new(self.spw.table()));
                let spectral = ChannelShape::build(
                    chan_bins.to_vec(),
                    nchan,
                    input.channels.get(&window).map(Vec::as_slice),
                    window,
                    freq_col.as_ref(),
                    self.use_time_plot_ref,
                )?;
                e.insert(Shape {
                    window,
                    nchan,
                    ncorr,
                    spectral,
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
        use_time_channel: bool,
    ) -> Self {
        let mut plan = Self {
            shapes,
            panels: BTreeMap::new(),
            slots: Vec::with_capacity(row_count),
        };
        for (key, (d, rows)) in groups {
            let panel = panel_of(&key);
            let shape = &plan.shapes[&d];
            let slot_width = if use_time_channel {
                shape.time_channel_len()
            } else {
                shape.len()
            };
            let capacity = (1_048_576 / slot_width.max(1)).max(1);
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
        need_freq: bool,
        need_buffer_times: bool,
        use_time_channel: bool,
    ) -> Result<Option<Self>, String> {
        let plot = &spec.plots[0];
        let mut loader = ShapeLoader::new(ms, spec, need_freq, true)?;
        let mut shapes = HashMap::new();
        let mut groups = BTreeMap::new();
        let mut buffer_panels = need_buffer_times.then(HashMap::<usize, i32>::new);
        let buffers = bins.buffers();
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
            let group = bins.group(slot);
            if let Some(panels) = buffer_panels.as_mut() {
                let idx = buffers.partition_point(|r| r.end <= group);
                if let Some(range) = buffers.get(idx).filter(|r| r.contains(&group)) {
                    let prev = *panels.entry(range.start).or_insert(panel);
                    if prev != panel {
                        return Ok(None);
                    }
                }
            }
            groups
                .entry((panel, group))
                .or_insert_with(|| (d, Vec::new()))
                .1
                .push(slot);
        }
        Ok(Some(Self::pack(
            shapes,
            groups,
            |&(panel, _)| panel,
            input.row_order.len(),
            use_time_channel,
        )))
    }

    fn new_bucketed(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        meta: &MetaColumns,
        need_freq: bool,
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
        let mut loader = ShapeLoader::new(ms, spec, need_freq, false)?;
        let mut shapes = HashMap::new();
        type ScopeKey = (Option<i32>, Option<i32>, i32, i32, i32);
        let mut origins: HashMap<ScopeKey, f64> = HashMap::new();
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
                (!plot.averaging.avgfield).then_some(fields[slot]),
                (!plot.averaging.avgscan).then_some(scans[slot]),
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

        type BucketKey = (i32, i32, Option<i32>, Option<i32>, i32, i32, i64);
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
            false,
        )))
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
    spectral: &'a SpectralConfig,
    derived: Option<DerivedOp>,
    use_operands: bool,
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    primary_weight_kind: WeightKind,
    equal_channel_means: bool,
    use_time_projection: bool,
    use_time_channel: bool,
    zero_invalid_weight: bool,
    row_kind: WeightKind,
}

impl StreamCtx<'_> {
    fn x_coords(
        &self,
        shape: &Shape,
        bin_idx: usize,
        uvw: Option<[f64; 3]>,
        conv: Option<CachedConversion>,
    ) -> Result<(f64, f64), String> {
        match self.plot.x_axis {
            MsAxis::Channel => {
                let c = shape.spectral.bins[bin_idx].display_channel() as f64;
                Ok((c, c))
            }
            MsAxis::Frequency | MsAxis::Velocity => {
                spectral_x_coords(self.spectral, &shape.spectral, bin_idx, conv)
            }
            MsAxis::UvDistance => {
                let m = uvw_metres_coordinate(MsAxis::UvDistance, uvw.expect("uvw present"));
                Ok((m, m))
            }
            MsAxis::UvWave => {
                let m = uvw_metres_coordinate(MsAxis::UvWave, uvw.expect("uvw present"));
                let w = metres_to_wavelengths(m, shape.spectral.bin_freq_hz[bin_idx]);
                Ok((w, w))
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

    fn batches_cfg(&self) -> BatchSumsConfig {
        BatchSumsConfig {
            use_time_channel: self.use_time_channel,
            use_time_projection: self.use_time_projection,
            projection: self
                .derived
                .filter(|_| self.use_operands)
                .map(DerivedOp::to_projection),
            observed_operands: [
                self.data_weight_kind == WeightKind::Observed,
                self.use_operands && self.model_weight_kind == WeightKind::Observed,
            ],
            primary_is_observed: self.primary_weight_kind == WeightKind::Observed,
            equal_channel_means: self.equal_channel_means,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn observe_post_row(
        &self,
        shape: &Shape,
        slot: usize,
        group: usize,
        contributed: bool,
        need_uvw: bool,
        exact_unflagged: impl FnOnce() -> bool,
        frame_cache: &mut FrameConversionCache,
        spec_acc: &mut GroupSpectralAcc,
        buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
    ) -> Result<bool, String> {
        if spec_acc.is_active() {
            spec_acc.observe_row(
                self.ms,
                frame_cache,
                shape.spectral.freq_source_ref.expect("source ref"),
                &shape.spectral.bin_freq_hz,
                group,
                self.meta.fields.as_deref().expect("fields")[slot],
                self.meta.times.as_deref().expect("times")[slot],
            )?;
        }
        let is_buf_start = buffer_tracker
            .as_ref()
            .is_some_and(|t| t.is_buffer_start(self.bins.expect("bins").group(slot)));
        let unflagged = if shape.spectral.has_dropped_channels && (need_uvw || is_buf_start) {
            exact_unflagged()
        } else {
            contributed
        };
        if let (Some(tracker), true) = (buffer_tracker.as_mut(), is_buf_start) {
            tracker.observe(
                self.bins.expect("bins").group(slot),
                self.meta.times.as_deref().expect("times")[slot],
                self.meta.intervals.as_deref().expect("intervals")[slot],
                unflagged,
            );
        }
        Ok(unflagged)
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
    frame_cache: &mut FrameConversionCache,
    spec_acc: &mut GroupSpectralAcc,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
) -> Result<usize, String> {
    let n_bins = shape.spectral.bins.len();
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
    let ranges = ctx.input.channels.get(&shape.window).map(Vec::as_slice);
    let mut rows_out = 0usize;
    for (r_idx, &(slot, group)) in chunk.iter().enumerate() {
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        let mut contributed = false;
        for ci in 0..n_bins {
            let flat_start = shape.spectral.bin_offsets[ci];
            let bin_chans = shape.spectral.bin_channel_slice(ci);
            for (local_k, &chan) in bin_chans.iter().enumerate() {
                for (ki, &corr) in shape.correlations.iter().enumerate() {
                    let idx = r_base + chan * n_corr + corr;
                    if f_slice[idx] {
                        continue;
                    }
                    contributed = true;
                    let w_data =
                        row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr);
                    let model = ctx.derived.map(|_| {
                        let m = m_slice.expect("derived packed block has model")[idx];
                        Complex64::new(f64::from(m.re), f64::from(m.im))
                    });
                    let w_model = if ctx.use_operands {
                        row_w.sample_weight(ctx.model_weight_kind, w_spec, s_spec, idx, corr)
                    } else {
                        0.0
                    };
                    let pw = if ctx.use_time_channel {
                        row_w.sample_weight(ctx.primary_weight_kind, w_spec, s_spec, idx, corr)
                    } else {
                        0.0
                    };
                    let v = d_slice[idx];
                    sums.record_cell(
                        group,
                        flat_start + local_k,
                        ci,
                        ki,
                        n_bins,
                        n_sel_corr,
                        Complex64::new(f64::from(v.re), f64::from(v.im)),
                        w_data,
                        model,
                        w_model,
                        pw,
                        ctx.derived,
                        ctx.use_operands,
                        unit_data,
                    );
                }
            }
        }
        let unflagged = ctx.observe_post_row(
            shape,
            slot,
            group,
            contributed,
            uvws.is_some(),
            || {
                packed_has_unflagged_input(
                    f_slice,
                    r_base,
                    n_corr,
                    n_chan,
                    &shape.correlations,
                    ranges,
                )
            },
            frame_cache,
            spec_acc,
            buffer_tracker,
        )?;
        if !(ctx.bins.is_some() && ctx.spectral.need_freq_transform) || contributed {
            rows_out += 1;
        }
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            let _ = u_avg[group].add(bu[r_idx], !unflagged, ctx.uvw_weight(shape, row_w));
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
    frame_cache: &mut FrameConversionCache,
    spec_acc: &mut GroupSpectralAcc,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
) -> Result<usize, String> {
    let n_bins = shape.spectral.bins.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let ranges = ctx.input.channels.get(&shape.window).map(Vec::as_slice);
    let mut rows_out = 0usize;
    for (r_idx, &(slot, group)) in chunk.iter().enumerate() {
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
        let model_w = if ctx.use_operands && ctx.model_weight_kind != ctx.data_weight_kind {
            fb.row_weights(r_idx, ctx.model_weight_kind, shape.ncorr, shape.nchan)?
        } else {
            None
        };
        let primary_w = if ctx.use_time_channel
            && ctx.primary_weight_kind != ctx.data_weight_kind
            && ctx.primary_weight_kind != ctx.model_weight_kind
        {
            fb.row_weights(r_idx, ctx.primary_weight_kind, shape.ncorr, shape.nchan)?
        } else {
            None
        };
        let mut contributed = false;
        for ci in 0..n_bins {
            let flat_start = shape.spectral.bin_offsets[ci];
            let bin_chans = shape.spectral.bin_channel_slice(ci);
            for (local_k, &chan) in bin_chans.iter().enumerate() {
                for (ki, &corr) in shape.correlations.iter().enumerate() {
                    if f_view[[corr, chan]] {
                        continue;
                    }
                    contributed = true;
                    let cell_idx = corr * d_grid.chan_count + chan;
                    let w_data = data_w
                        .as_ref()
                        .map_or(1.0_f32, |g| g.values[cell_idx] as f32);
                    let model = ctx.derived.map(|_| {
                        m_grid.as_ref().expect("derived fallback has model").values[cell_idx]
                    });
                    let w_model = if !ctx.use_operands {
                        0.0
                    } else if ctx.model_weight_kind == ctx.data_weight_kind {
                        w_data
                    } else {
                        model_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                    };
                    let pw = if !ctx.use_time_channel {
                        0.0
                    } else if ctx.primary_weight_kind == ctx.data_weight_kind {
                        w_data
                    } else if ctx.primary_weight_kind == ctx.model_weight_kind {
                        w_model
                    } else {
                        primary_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                    };
                    sums.record_cell(
                        group,
                        flat_start + local_k,
                        ci,
                        ki,
                        n_bins,
                        n_sel_corr,
                        d_grid.values[cell_idx],
                        w_data,
                        model,
                        w_model,
                        pw,
                        ctx.derived,
                        ctx.use_operands,
                        unit_data,
                    );
                }
            }
        }
        let unflagged = ctx.observe_post_row(
            shape,
            slot,
            group,
            contributed,
            uvws.is_some(),
            || {
                fallback_has_unflagged_input(
                    &f_view,
                    &shape.correlations,
                    &shape.corr_labels,
                    ranges,
                )
            },
            frame_cache,
            spec_acc,
            buffer_tracker,
        )?;
        if !(ctx.bins.is_some() && ctx.spectral.need_freq_transform) || contributed {
            rows_out += 1;
        }
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            fb.row_scalar_weights(r_idx, ctx.row_kind, shape.ncorr, row_w)?;
            let _ = u_avg[group].add(bu[r_idx], !unflagged, ctx.uvw_weight_slice(shape, row_w));
        }
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn flush_direct_batch(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    batch: &Batch,
    sums: &BatchSums,
    uvws: Option<&[TimeUvwAverage]>,
    frame_cache: &mut FrameConversionCache,
    spec_acc: &GroupSpectralAcc,
    buffer_tracker: Option<&BufferTimeTracker<'_>>,
    sink: &mut SeriesSink<'_>,
) -> Result<(), String> {
    let n_sel_corr = shape.correlations.len();
    let axis = ctx.plot.y_axis();
    for g in 0..batch.groups {
        let uvw = uvws.map(|u| u[g].mean());
        let first_slot = batch.group_first_slots[g];
        let conv = if !spec_acc.is_active() && ctx.spectral.need_freq_transform {
            if let (Some(tracker), Some(bins), Some(src_ref)) =
                (buffer_tracker, ctx.bins, shape.spectral.freq_source_ref)
            {
                let fallback = ctx.meta.times.as_deref().expect("times")[first_slot];
                let buffer_time = tracker.buffer_time(bins.group(first_slot), fallback);
                let field_id = ctx.meta.fields.as_deref().expect("fields")[first_slot];
                frame_cache.get(ctx.ms, src_ref, field_id, buffer_time)?
            } else {
                None
            }
        } else {
            None
        };
        for ci in 0..shape.spectral.bins.len() {
            let (x_raw, x_scaled) = if let Some(coords) = spec_acc.coords(
                ctx.spectral,
                g,
                ci,
                shape.spectral.bin_freq_hz.get(ci).copied().unwrap_or(0.0),
            )? {
                coords
            } else {
                ctx.x_coords(shape, ci, uvw, conv)?
            };
            for ki in 0..n_sel_corr {
                let Some(value) = sums.project(
                    &shape.spectral,
                    n_sel_corr,
                    g,
                    ci,
                    ki,
                    axis,
                    ctx.zero_invalid_weight,
                ) else {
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
    frame_cache: &mut FrameConversionCache,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let shape = &plan.shapes[&batch.description];
    let need_uvw = matches!(ctx.plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let mut sums = BatchSums::new(
        ctx.batches_cfg(),
        &shape.spectral,
        shape.correlations.len(),
        batch.groups,
    );
    let mut spec_acc = GroupSpectralAcc::new(
        ctx.spectral,
        ctx.bins.is_none(),
        frame_cache.needs_conversion(shape.spectral.freq_source_ref),
        batch.groups,
        shape.spectral.bins.len(),
    );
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
                frame_cache,
                &mut spec_acc,
                buffer_tracker,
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
                frame_cache,
                &mut spec_acc,
                buffer_tracker,
            )?,
        };
    }

    flush_direct_batch(
        ctx,
        shape,
        batch,
        &sums,
        uvws.as_deref(),
        frame_cache,
        &spec_acc,
        buffer_tracker.as_ref(),
        sink,
    )?;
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
            .spectral
            .bin_channels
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
            bins: &shape.spectral.bins,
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
            .spectral
            .bin_channels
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
            bins: &shape.spectral.bins,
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
        for (ci, cells) in sums.chunks_exact(shape.correlations.len()).enumerate() {
            let (x_raw, x_scaled) = ctx.x_coords(shape, ci, None, None)?;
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
    let spectral = SpectralConfig::new(plot)?;
    let derived = DerivedOp::from_column(plot.data_column);
    let avgchannel_gt1 = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let direct_time_projection = input.time_bins.is_some()
        && !plot.averaging.avgbaseline
        && !input.extended_derived
        && (plotms_columns::uses_averaged_geometry_coordinates(plot)
            || plotms_columns::uses_spectral_reporting_time_grid(plot)
            || plotms_columns::uses_direct_vector_time_projection(
                plot,
                input.x_data_column,
                input.prefer_float_data,
            ));
    let use_time_projection = input.extended_derived || direct_time_projection;
    let use_time_channel = use_time_projection && avgchannel_gt1;
    let need_buffer_times = input.time_bins.is_some() && spectral.need_freq_transform;
    let meta = MetaColumns::load(ms, plot, input, &spectral)?;
    let plan = match input.time_bins {
        Some(bins) => match Plan::new_binned(
            ms,
            spec,
            input,
            bins,
            spectral.need_freq,
            need_buffer_times,
            use_time_channel,
        )? {
            Some(plan) => plan,
            None => return Ok(None),
        },
        None => match Plan::new_bucketed(ms, spec, input, &meta, spectral.need_freq)? {
            Some(plan) => plan,
            None => return Ok(None),
        },
    };
    if plot.x_axis == MsAxis::UvWave
        && !has_uniform_frequency_frame_ids(ms, plan.shapes.values().map(|s| s.window))
    {
        return Ok(None);
    }
    let use_operands = input.extended_derived;
    let (data_weight_kind, model_weight_kind, primary_weight_kind, row_kind, equal_channel_means) =
        if input.time_bins.is_some() {
            let kinds = plotms_columns::weight_kinds(ms, plot, input);
            let model_kind = if use_operands {
                kinds.model.unwrap_or(WeightKind::Unit)
            } else {
                WeightKind::Unit
            };
            let equal_means = avgchannel_gt1 && kinds.row_weight == WeightKind::Unit;
            (
                kinds.axes[1],
                model_kind,
                kinds.primary,
                kinds.row_weight,
                equal_means,
            )
        } else {
            (
                WeightKind::Calibrated,
                WeightKind::Unit,
                WeightKind::Calibrated,
                WeightKind::Calibrated,
                false,
            )
        };
    let data_col = physical_data_column(ms, plot.data_column);
    let model_col = derived.map(|_| "MODEL_DATA");
    let block_cols = BlockColumns::new(
        ms,
        data_col,
        model_col,
        &[
            data_weight_kind,
            model_weight_kind,
            primary_weight_kind,
            row_kind,
        ],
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
        spectral: &spectral,
        derived,
        use_operands,
        data_weight_kind,
        model_weight_kind,
        primary_weight_kind,
        equal_channel_means,
        use_time_projection,
        use_time_channel,
        zero_invalid_weight: input.time_bins.is_some(),
        row_kind,
    };
    let mut frame_cache = FrameConversionCache::new(spectral.target_ref);
    let mut buffer_tracker =
        need_buffer_times.then(|| BufferTimeTracker::new(input.time_bins.expect("bins")));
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
                r += accumulate_direct_batch(
                    &ctx,
                    &plan,
                    b,
                    &mut frame_cache,
                    &mut buffer_tracker,
                    &mut sink,
                )?;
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
