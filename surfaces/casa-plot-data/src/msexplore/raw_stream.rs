// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming file-backed PlotMS figure builder for unaveraged and
//! channel-averaged-only visibility plots. Reuses `time_spectra_columns` block
//! reading and bounded-memory series sinks without retaining per-point vectors.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::MeasurementSet;
use casa_mstransform::WeightKind;
use ndarray::Ix2;

use super::plotms_columns;
use super::plotms_ordinates::channel_visibility_mean;
use super::raw_output::RawScatterOutput;
use super::spectral::mean_bin_frequency_hz;
use super::time_spectra::PlotMsFigureData;
use super::time_spectra_columns::{
    BlockColumns, BlockVis, DerivedOp, FallbackReader, PackedVis, RowWeightBufs, STREAM_BLOCK_ROWS,
    SeriesSink, is_streamable_column, physical_data_column, read_block_uvw,
};
use super::{
    ChannelBin, MsAxis, MsColorAxis, MsExploreSpec, MsIterationAxis, MsPlotPreset, MsPlotSpec,
    MsScatterPanelPayload, MsScatterSeries, PlotMsInput, VisibilityColumnProjection,
    WeightSpectrumColumn, apply_page_header_lines, iteration_group, metres_to_wavelengths,
    parse_correlation_selector, plot_channel_bins_for_window, plotms_page_headers,
    scatter_metadata, select_correlation_slots, selected_bool_values, selected_f64_values,
    selected_i32_values, uvw_metres_coordinate, visibility_group,
};
use crate::PlotPayloadWriter;

fn eligible(ms: &MeasurementSet, plot: &MsPlotSpec, input: &PlotMsInput<'_>) -> bool {
    plot.averaging.avgtime.is_none()
        && input.rows.is_none()
        && !plot.averaging.avgbaseline
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && !plot.averaging.avgscan
        && !plot.averaging.avgfield
        && !plot.averaging.scalar
        && input.phasecenter.is_none()
        && input.pointing.is_none()
        && !input.extended_derived
        && input.additional_ordinates.is_empty()
        && input.secondary_y_data_column.is_none()
        && !input.prefer_float_data
        && input.raw_symbols.is_none_or(|s| s.unflagged && !s.flagged)
        && plot.y_axes.len() == 1
        && matches!(
            plot.y_axis(),
            MsAxis::Amplitude | MsAxis::Phase | MsAxis::Real | MsAxis::Imaginary
        )
        && matches!(
            plot.x_axis,
            MsAxis::Time
                | MsAxis::Channel
                | MsAxis::Frequency
                | MsAxis::UvWave
                | MsAxis::UvDistance
        )
        && is_streamable_column(ms, plot.data_column, input)
        && matches!(
            plot.color_by,
            MsColorAxis::None
                | MsColorAxis::Correlation
                | MsColorAxis::SpectralWindow
                | MsColorAxis::Field
                | MsColorAxis::Scan
        )
        && plot
            .iteration
            .iteraxis
            .is_none_or(|a| a == MsIterationAxis::SpectralWindow)
        && plot.transforms.freqframe.is_none()
}

struct Shape {
    window: i32,
    nchan: usize,
    ncorr: usize,
    bins: Vec<ChannelBin>,
    bin_x: Vec<(f64, f64)>,
    bin_freq_hz: Vec<f64>,
    correlations: Vec<usize>,
    corr_labels: Vec<String>,
}

struct MetaCols {
    times: Option<Vec<f64>>,
    fields: Option<Vec<i32>>,
    scans: Option<Vec<i32>>,
}

impl MetaCols {
    fn load(
        ms: &MeasurementSet,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let rows = input.row_order;
        let times = (plot.x_axis == MsAxis::Time)
            .then(|| selected_f64_values(table, "TIME", rows))
            .transpose()?;
        let fields = (plot.color_by == MsColorAxis::Field)
            .then(|| selected_i32_values(table, "FIELD_ID", rows))
            .transpose()?;
        let scans = (plot.color_by == MsColorAxis::Scan)
            .then(|| selected_i32_values(table, "SCAN_NUMBER", rows))
            .transpose()?;
        Ok(Self {
            times,
            fields,
            scans,
        })
    }
}

struct StreamCtx<'a> {
    ms: &'a MeasurementSet,
    plot: &'a MsPlotSpec,
    input: &'a PlotMsInput<'a>,
    meta: &'a MetaCols,
    field: &'a casa_ms::subtables::field::MsField<'a>,
    windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    block_cols: BlockColumns,
    derived: Option<DerivedOp>,
    avg_channel: bool,
    channel_derived: bool,
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    primary_weight_kind: WeightKind,
}

impl StreamCtx<'_> {
    fn x_coords(
        &self,
        shape: &Shape,
        bin_idx: usize,
        slot: usize,
        uvw: Option<[f64; 3]>,
    ) -> (f64, f64) {
        match self.plot.x_axis {
            MsAxis::Time => {
                let t = self.meta.times.as_ref().expect("times loaded")[slot];
                (t, t)
            }
            MsAxis::Channel | MsAxis::Frequency => shape.bin_x[bin_idx],
            MsAxis::UvDistance => {
                let m = uvw_metres_coordinate(MsAxis::UvDistance, uvw.expect("uvw present"));
                (m, m)
            }
            MsAxis::UvWave => {
                let m = uvw_metres_coordinate(MsAxis::UvWave, uvw.expect("uvw present"));
                let w = metres_to_wavelengths(m, shape.bin_freq_hz[bin_idx]);
                (w, w)
            }
            _ => unreachable!("checked by eligible"),
        }
    }

    fn series_id(&self, shape: &Shape, slot: usize, corr_idx: usize) -> (String, String) {
        if self.plot.color_by == MsColorAxis::None {
            return ("all".into(), "All data".into());
        }
        let f_id = self.meta.fields.as_ref().map_or(0, |v| v[slot]);
        let s_id = self.meta.scans.as_ref().map_or(0, |v| v[slot]);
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
}

#[derive(Clone, Copy)]
struct Run {
    desc: usize,
    start: usize,
    end: usize,
}

type RunPlan = (HashMap<usize, Shape>, BTreeMap<i32, Vec<Run>>, Vec<usize>);

fn build_shapes_and_runs(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
    skip_flag_rows: bool,
) -> Result<RunPlan, String> {
    let dd = ms.data_description().map_err(|e| e.to_string())?;
    let spw = ms.spectral_window().map_err(|e| e.to_string())?;
    let pol = ms.polarization().map_err(|e| e.to_string())?;
    let selected_corr = spec
        .selection
        .correlation
        .as_deref()
        .filter(|v| !v.trim().is_empty())
        .map(parse_correlation_selector)
        .transpose()
        .map_err(|e| e.to_string())?;
    let need_freq = matches!(plot.x_axis, MsAxis::Frequency | MsAxis::UvWave);
    let mut descriptions = scatter_metadata::Descriptions::default();
    let mut bin_cache = HashMap::new();
    let mut shapes = HashMap::new();

    let table = ms.main_table();
    let ddids = selected_i32_values(table, "DATA_DESC_ID", input.row_order)?;
    let flag_rows = skip_flag_rows
        .then(|| selected_bool_values(table, "FLAG_ROW", input.row_order))
        .transpose()?;

    let mut panel_slots: BTreeMap<i32, Vec<(usize, usize)>> = BTreeMap::new();
    for (slot, ddid) in ddids.into_iter().enumerate() {
        if flag_rows.as_ref().is_some_and(|flags| flags[slot]) {
            continue;
        }
        if ddid < 0 || (ddid as usize) >= dd.row_count() {
            continue;
        }
        let d = ddid as usize;
        let shape = match shapes.entry(d) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let window = descriptions.window(&dd, d)?;
                let nchan = spw.num_chan(window as usize).map_err(|e| e.to_string())? as usize;
                let types = descriptions.correlations(&dd, &pol, d)?;
                let ncorr = types.len();
                let corr_pairs = select_correlation_slots(ncorr, types, selected_corr.as_deref());
                let correlations = corr_pairs.iter().map(|(i, _)| *i).collect();
                let corr_labels = corr_pairs.into_iter().map(|(_, l)| l).collect();
                let bins =
                    plot_channel_bins_for_window(nchan, plot, window, Some(input), &mut bin_cache)?
                        .to_vec();
                let chan_freq_hz = if need_freq {
                    spw.chan_freq(window as usize).map_err(|e| e.to_string())?
                } else {
                    Vec::new()
                };
                let mut bin_x = Vec::with_capacity(bins.len());
                let mut bin_freq_hz = Vec::with_capacity(bins.len());
                for bin in &bins {
                    let freq = match plot.x_axis {
                        MsAxis::Frequency => {
                            mean_bin_frequency_hz(&chan_freq_hz, bin).unwrap_or(0.0)
                        }
                        MsAxis::UvWave => chan_freq_hz.get(bin.start).copied().unwrap_or(0.0),
                        _ => 0.0,
                    };
                    bin_freq_hz.push(freq);
                    let x = match plot.x_axis {
                        MsAxis::Channel => {
                            let c = bin.display_channel() as f64;
                            (c, c)
                        }
                        MsAxis::Frequency => (freq, freq / 1e9),
                        _ => (0.0, 0.0),
                    };
                    bin_x.push(x);
                }
                e.insert(Shape {
                    window,
                    nchan,
                    ncorr,
                    bins,
                    bin_x,
                    bin_freq_hz,
                    correlations,
                    corr_labels,
                })
            }
        };
        if shape.correlations.is_empty() || shape.bins.is_empty() {
            continue;
        }
        let panel = plot.iteration.iteraxis.map_or(0, |_| shape.window);
        panel_slots.entry(panel).or_default().push((slot, d));
    }

    let mut slots = Vec::with_capacity(input.row_order.len());
    let mut panels: BTreeMap<i32, Vec<Run>> = BTreeMap::new();
    for (panel, entries) in panel_slots {
        let mut runs: Vec<Run> = Vec::new();
        for (slot, d) in entries {
            let pos = slots.len();
            slots.push(slot);
            if let Some(last) = runs.last_mut().filter(|r| r.desc == d) {
                last.end = pos + 1;
            } else {
                runs.push(Run {
                    desc: d,
                    start: pos,
                    end: pos + 1,
                });
            }
        }
        panels.insert(panel, runs);
    }
    Ok((shapes, panels, slots))
}

#[inline]
fn project_complex(axis: MsAxis, value: Complex64) -> f64 {
    match axis {
        MsAxis::Amplitude => value.norm(),
        MsAxis::Phase => value.arg().to_degrees(),
        MsAxis::Real => value.re,
        MsAxis::Imaginary => value.im,
        _ => unreachable!("checked by eligible"),
    }
}

#[inline]
fn project_unaveraged_y(
    axis: MsAxis,
    derived: Option<DerivedOp>,
    obs: Complex64,
    model: Option<Complex64>,
) -> Option<f64> {
    match derived {
        None => (obs.re.is_finite() && obs.im.is_finite()).then(|| project_complex(axis, obs)),
        Some(DerivedOp::VectorResidual) => {
            let diff = obs - model.expect("derived residual has model");
            (diff.re.is_finite() && diff.im.is_finite()).then(|| project_complex(axis, diff))
        }
        Some(DerivedOp::VectorRatio) => {
            if !obs.re.is_finite() || !obs.im.is_finite() {
                return None;
            }
            VisibilityColumnProjection::VectorRatio.axis_value(
                axis,
                [obs, model.expect("derived ratio has model")],
                false,
            )
        }
    }
}

fn emit_run_packed(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut RowWeightBufs,
    sink: &mut SeriesSink<'_>,
) -> Result<(usize, usize), String> {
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
    let axis = ctx.plot.y_axis();
    let data_weighted = ctx.data_weight_kind != WeightKind::Unit;
    let model_weighted = ctx.model_weight_kind != WeightKind::Unit;
    let check_primary = ctx.primary_weight_kind != WeightKind::Unit;
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    for (r_idx, &slot) in slots.iter().enumerate() {
        let r_base = r_idx * row_stride;
        let uvw = block_uvw.map(|u| u[r_idx]);
        if ctx.avg_channel && (data_weighted || model_weighted || check_primary) {
            row_w.load(vis, r_idx)?;
        }
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let (key, label) = ctx.series_id(shape, slot, ki);
            for (bi, bin) in shape.bins.iter().enumerate() {
                let y_value = if !ctx.avg_channel {
                    let chan = bin.start;
                    let idx = r_base + chan * n_corr + corr;
                    if f_slice[idx] {
                        continue;
                    }
                    let v = d_slice[idx];
                    let obs64 = Complex64::new(f64::from(v.re), f64::from(v.im));
                    let mod64 = m_slice.map(|m| {
                        let mv = m[idx];
                        Complex64::new(f64::from(mv.re), f64::from(mv.im))
                    });
                    let Some(y) = project_unaveraged_y(axis, ctx.derived, obs64, mod64) else {
                        continue;
                    };
                    y
                } else if let Some(op) = ctx.derived {
                    let m_data = m_slice.expect("derived packed block has model");
                    let mut sum_obs = Complex32::new(0.0, 0.0);
                    let mut sum_mod = Complex32::new(0.0, 0.0);
                    let mut w_obs_sum = 0.0_f32;
                    let mut w_mod_sum = 0.0_f32;
                    let mut w_prim_sum = 0.0_f64;
                    let mut count = 0_usize;
                    for chan in bin.channels() {
                        if chan >= n_chan {
                            continue;
                        }
                        let idx = r_base + chan * n_corr + corr;
                        if f_slice[idx] {
                            continue;
                        }
                        let w_obs =
                            row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr);
                        let w_mod =
                            row_w.sample_weight(ctx.model_weight_kind, w_spec, s_spec, idx, corr);
                        let w_prim =
                            row_w.sample_weight(ctx.primary_weight_kind, w_spec, s_spec, idx, corr);
                        sum_obs += d_slice[idx] * w_obs;
                        w_obs_sum += w_obs;
                        sum_mod += m_data[idx] * w_mod;
                        w_mod_sum += w_mod;
                        w_prim_sum += f64::from(w_prim);
                        count += 1;
                    }
                    if count == 0 || (check_primary && w_prim_sum <= 0.0) {
                        continue;
                    }
                    let mean_obs = channel_visibility_mean(
                        sum_obs,
                        if data_weighted {
                            w_obs_sum
                        } else {
                            count as f32
                        },
                        data_weighted,
                    );
                    let mean_mod = channel_visibility_mean(
                        sum_mod,
                        if model_weighted {
                            w_mod_sum
                        } else {
                            count as f32
                        },
                        model_weighted,
                    );
                    let Some(y) = op
                        .to_projection()
                        .axis_value(axis, [mean_obs, mean_mod], true)
                    else {
                        continue;
                    };
                    y
                } else {
                    let mut sum32 = Complex32::new(0.0, 0.0);
                    let mut sum64 = Complex64::new(0.0, 0.0);
                    let mut unweighted64 = Complex64::new(0.0, 0.0);
                    let mut w_sum32 = 0.0_f32;
                    let mut w_sum64 = 0.0_f64;
                    let mut count = 0_usize;
                    for chan in bin.channels() {
                        if chan >= n_chan {
                            continue;
                        }
                        let idx = r_base + chan * n_corr + corr;
                        if f_slice[idx] {
                            continue;
                        }
                        let v = d_slice[idx];
                        let w32 =
                            row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr);
                        let v64 = Complex64::new(f64::from(v.re), f64::from(v.im));
                        let w64 = f64::from(w32);
                        if ctx.channel_derived {
                            sum32 += v * w32;
                            w_sum32 += w32;
                        } else {
                            sum64 += v64 * w64;
                            unweighted64 += v64;
                        }
                        w_sum64 += w64;
                        count += 1;
                    }
                    if count == 0 || (data_weighted && w_sum64 <= 0.0) {
                        continue;
                    }
                    let sample = if ctx.channel_derived {
                        let norm = if data_weighted { w_sum32 } else { count as f32 };
                        channel_visibility_mean(sum32, norm, data_weighted)
                    } else if data_weighted && w_sum64 > 0.0 {
                        sum64 / w_sum64
                    } else {
                        unweighted64 / count as f64
                    };
                    project_complex(axis, sample)
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw);
                sink.write_point(&key, &label, &key, x_raw, x_scaled, y_value)?;
                contributed = true;
                points_out += 1;
            }
        }
        if contributed {
            rows_out += 1;
        }
    }
    Ok((rows_out, points_out))
}

fn emit_run_fallback(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    sink: &mut SeriesSink<'_>,
) -> Result<(usize, usize), String> {
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let axis = ctx.plot.y_axis();
    let data_weighted = ctx.data_weight_kind != WeightKind::Unit;
    let model_weighted = ctx.model_weight_kind != WeightKind::Unit;
    let check_primary = ctx.primary_weight_kind != WeightKind::Unit;
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    for (r_idx, &slot) in slots.iter().enumerate() {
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
        let data_w = ctx
            .avg_channel
            .then(|| fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let model_w = (ctx.avg_channel && ctx.model_weight_kind != ctx.data_weight_kind)
            .then(|| fb.row_weights(r_idx, ctx.model_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let prim_w = (ctx.avg_channel
            && ctx.primary_weight_kind != ctx.data_weight_kind
            && ctx.primary_weight_kind != ctx.model_weight_kind)
            .then(|| fb.row_weights(r_idx, ctx.primary_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let uvw = block_uvw.map(|u| u[r_idx]);
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let (key, label) = ctx.series_id(shape, slot, ki);
            for (bi, bin) in shape.bins.iter().enumerate() {
                let y_value = if !ctx.avg_channel {
                    let chan = bin.start;
                    if f_view[[corr, chan]] {
                        continue;
                    }
                    let cell_idx = corr * d_grid.chan_count + chan;
                    let obs64 = d_grid.values[cell_idx];
                    let mod64 = m_grid.as_ref().map(|m| m.values[cell_idx]);
                    let Some(y) = project_unaveraged_y(axis, ctx.derived, obs64, mod64) else {
                        continue;
                    };
                    y
                } else if let Some(op) = ctx.derived {
                    let m_vals = &m_grid.as_ref().expect("derived fallback has model").values;
                    let mut sum_obs = Complex32::new(0.0, 0.0);
                    let mut sum_mod = Complex32::new(0.0, 0.0);
                    let mut w_obs_sum = 0.0_f32;
                    let mut w_mod_sum = 0.0_f32;
                    let mut w_prim_sum = 0.0_f64;
                    let mut count = 0_usize;
                    for chan in bin.channels() {
                        if chan >= shape.nchan || f_view[[corr, chan]] {
                            continue;
                        }
                        let cell_idx = corr * d_grid.chan_count + chan;
                        let w_obs = data_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32);
                        let w_mod = if ctx.model_weight_kind == ctx.data_weight_kind {
                            w_obs
                        } else {
                            model_w
                                .as_ref()
                                .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                        };
                        let w_prim = if ctx.primary_weight_kind == ctx.data_weight_kind {
                            f64::from(w_obs)
                        } else if ctx.primary_weight_kind == ctx.model_weight_kind {
                            f64::from(w_mod)
                        } else {
                            prim_w.as_ref().map_or(1.0, |g| g.values[cell_idx])
                        };
                        let obs64 = d_grid.values[cell_idx];
                        let mod64 = m_vals[cell_idx];
                        sum_obs += Complex32::new(obs64.re as f32, obs64.im as f32) * w_obs;
                        w_obs_sum += w_obs;
                        sum_mod += Complex32::new(mod64.re as f32, mod64.im as f32) * w_mod;
                        w_mod_sum += w_mod;
                        w_prim_sum += w_prim;
                        count += 1;
                    }
                    if count == 0 || (check_primary && w_prim_sum <= 0.0) {
                        continue;
                    }
                    let mean_obs = channel_visibility_mean(
                        sum_obs,
                        if data_weighted {
                            w_obs_sum
                        } else {
                            count as f32
                        },
                        data_weighted,
                    );
                    let mean_mod = channel_visibility_mean(
                        sum_mod,
                        if model_weighted {
                            w_mod_sum
                        } else {
                            count as f32
                        },
                        model_weighted,
                    );
                    let Some(y) = op
                        .to_projection()
                        .axis_value(axis, [mean_obs, mean_mod], true)
                    else {
                        continue;
                    };
                    y
                } else {
                    let mut sum32 = Complex32::new(0.0, 0.0);
                    let mut sum64 = Complex64::new(0.0, 0.0);
                    let mut unweighted64 = Complex64::new(0.0, 0.0);
                    let mut w_sum32 = 0.0_f32;
                    let mut w_sum64 = 0.0_f64;
                    let mut count = 0_usize;
                    for chan in bin.channels() {
                        if chan >= shape.nchan || f_view[[corr, chan]] {
                            continue;
                        }
                        let cell_idx = corr * d_grid.chan_count + chan;
                        let v64 = d_grid.values[cell_idx];
                        let w64 = data_w.as_ref().map_or(1.0, |g| g.values[cell_idx]);
                        let w32 = w64 as f32;
                        if ctx.channel_derived {
                            sum32 += Complex32::new(v64.re as f32, v64.im as f32) * w32;
                            w_sum32 += w32;
                        } else {
                            sum64 += v64 * w64;
                            unweighted64 += v64;
                        }
                        w_sum64 += w64;
                        count += 1;
                    }
                    if count == 0 || (data_weighted && w_sum64 <= 0.0) {
                        continue;
                    }
                    let sample = if ctx.channel_derived {
                        let norm = if data_weighted { w_sum32 } else { count as f32 };
                        channel_visibility_mean(sum32, norm, data_weighted)
                    } else if data_weighted && w_sum64 > 0.0 {
                        sum64 / w_sum64
                    } else {
                        unweighted64 / count as f64
                    };
                    project_complex(axis, sample)
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw);
                sink.write_point(&key, &label, &key, x_raw, x_scaled, y_value)?;
                contributed = true;
                points_out += 1;
            }
        }
        if contributed {
            rows_out += 1;
        }
    }
    Ok((rows_out, points_out))
}

fn stream_run(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    run_slots: &[usize],
    row_w: &mut RowWeightBufs,
    block_rows: &mut Vec<usize>,
    sink: &mut SeriesSink<'_>,
) -> Result<(usize, usize), String> {
    let need_uvw = matches!(ctx.plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    for chunk in run_slots.chunks(STREAM_BLOCK_ROWS) {
        block_rows.clear();
        block_rows.extend(chunk.iter().map(|&slot| ctx.input.row_order[slot]));
        let block_uvw = need_uvw
            .then(|| read_block_uvw(ctx.ms, block_rows))
            .transpose()?;
        let (r, p) =
            match BlockVis::read(ctx.ms, ctx.block_cols, block_rows, shape.ncorr, shape.nchan)? {
                BlockVis::Packed(packed) => emit_run_packed(
                    ctx,
                    shape,
                    chunk,
                    &packed,
                    block_uvw.as_deref(),
                    row_w,
                    sink,
                )?,
                BlockVis::Fallback { rows } => {
                    emit_run_fallback(ctx, shape, chunk, &rows, block_uvw.as_deref(), sink)?
                }
            };
        rows_out += r;
        points_out += p;
    }
    Ok((rows_out, points_out))
}

pub(super) fn stream(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    arrays: &Path,
    clock_reference: Option<i64>,
) -> Result<Option<PlotMsFigureData>, String> {
    let [plot] = spec.plots.as_slice() else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX || !eligible(ms, plot, input) {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let avg_channel = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let derived = DerivedOp::from_column(plot.data_column);
    let channel_derived = plotms_columns::uses_channel_derived(plot, input.x_data_column);
    let skip_flag_rows = !avg_channel
        && plot.iteration.iteraxis.is_none()
        && input.raw_symbols.is_none()
        && plot.x_axis != MsAxis::UvWave;
    let first_selected_row = input.row_order.first().copied();
    let stored_spectrum = if avg_channel {
        first_selected_row
            .filter(|_| WeightSpectrumColumn::new(ms.main_table()).is_ok())
            .map(|row| ms.main_table().is_cell_defined(row, "WEIGHT_SPECTRUM"))
            .transpose()
            .map_err(|e| e.to_string())?
            .unwrap_or(false)
    } else {
        false
    };
    let kinds =
        (avg_channel && stored_spectrum).then(|| plotms_columns::weight_kinds(ms, plot, input));
    let data_weight_kind = kinds.map_or(WeightKind::Unit, |k| k.axes[1]);
    let model_weight_kind = kinds.and_then(|k| k.model).unwrap_or(WeightKind::Unit);
    let primary_weight_kind = kinds.map_or(WeightKind::Unit, |k| k.primary);
    let data_col = physical_data_column(ms, plot.data_column);
    let model_col = derived.map(|_| "MODEL_DATA");
    let block_cols = BlockColumns::new(
        ms,
        data_col,
        model_col,
        &[data_weight_kind, model_weight_kind, primary_weight_kind],
        avg_channel && stored_spectrum,
    );
    let meta = MetaCols::load(ms, plot, input)?;
    let (shapes, panels, slots) = build_shapes_and_runs(ms, spec, plot, input, skip_flag_rows)?;
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let ctx = StreamCtx {
        ms,
        plot,
        input,
        meta: &meta,
        field: &field,
        windows: &windows,
        block_cols,
        derived,
        avg_channel,
        channel_derived,
        data_weight_kind,
        model_weight_kind,
        primary_weight_kind,
    };

    let multi = plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let mut out_panels = Vec::new();
    let mut spectra = Vec::new();
    let (mut total_rows, mut total_points) = (0usize, 0usize);
    let mut row_w = RowWeightBufs::default();
    let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);

    for (&panel_id, runs) in &panels {
        let mut sink = SeriesSink::new(&mut writer, multi);
        let (mut panel_rows, mut panel_points) = (0usize, 0usize);
        for run in runs {
            let shape = &shapes[&run.desc];
            let (r, p) = stream_run(
                &ctx,
                shape,
                &slots[run.start..run.end],
                &mut row_w,
                &mut block_rows,
                &mut sink,
            )?;
            panel_rows += r;
            panel_points += p;
        }
        let finalized = sink.finish()?;
        if finalized.is_empty() {
            continue;
        }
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
        let (key, label, _) = iteration_group(
            plot.iteration.iteraxis,
            0,
            &field,
            panel_id,
            &windows,
            0,
            None,
        );
        total_rows += panel_rows;
        total_points += panel_points;
        spectra.push(panel_layers);
        out_panels.push(MsScatterPanelPayload {
            key,
            summary: format!(
                "{label}. Rows={panel_rows} Points={panel_points} Data column={}",
                plot.data_column
            ),
            label,
            series: panel_series,
        });
    }
    if total_points == 0 {
        return Err(format!(
            "{} produced no unflagged visibility points for the current selection",
            plot.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot")
        ));
    }
    writer.finish().map_err(|e| e.to_string())?;
    let mut layout = RawScatterOutput {
        spec: plot,
        metadata_axes: false,
        pointing: None,
        project_plotms_columns: true,
        x_column: input.x_data_column.unwrap_or(plot.data_column),
        secondary_column: plot.data_column,
        paged_iteration: true,
        contributing_rows: total_rows,
        contributing_points: total_points,
        row_sampling_summary: String::new(),
    }
    .finish(out_panels)?;
    apply_page_header_lines(&mut layout, plotms_page_headers::lines(ms, spec, input));
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference,
        spectra,
    }))
}
