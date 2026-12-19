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
    BlockColumns, BlockVis, FallbackReader, PackedVis, STREAM_BLOCK_ROWS, SeriesSink,
    extract_weight_slice, physical_data_column, read_block_uvw, spectrum_column_name,
};
use super::{
    ChannelBin, MsAxis, MsColorAxis, MsDataColumn, MsExploreSpec, MsIterationAxis, MsPlotPreset,
    MsPlotSpec, MsScatterPanelPayload, MsScatterSeries, PlotMsInput, WeightSpectrumColumn,
    apply_page_header_lines, iteration_group, metres_to_wavelengths, parse_correlation_selector,
    plot_channel_bins_for_window, plotms_page_headers, scatter_metadata, select_correlation_slots,
    selected_bool_values, selected_f64_values, selected_i32_values, uvw_metres_coordinate,
    visibility_group,
};
use crate::PlotPayloadWriter;

fn eligible(plot: &MsPlotSpec, input: &PlotMsInput<'_>) -> bool {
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
        && matches!(
            plot.data_column,
            MsDataColumn::Data | MsDataColumn::Corrected
        )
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
    data_col: &'static str,
    block_cols: Option<BlockColumns>,
    avg_channel: bool,
    channel_derived: bool,
    observed: bool,
    weighted_channel_avg: bool,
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

fn emit_run_packed(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut Vec<f32>,
    sink: &mut SeriesSink<'_>,
) -> Result<(usize, usize), String> {
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let s_slice = vis
        .spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let (n_corr, n_chan, observed) = (vis.n_corr, vis.n_chan, vis.observed);
    let row_stride = n_corr * n_chan;
    let axis = ctx.plot.y_axis();
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    for (r_idx, &slot) in slots.iter().enumerate() {
        let r_base = r_idx * row_stride;
        let uvw = block_uvw.map(|u| u[r_idx]);
        if ctx.weighted_channel_avg {
            extract_weight_slice(vis.scalar_weights[r_idx].as_ref(), n_corr, observed, row_w)?;
        }
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let (key, label) = ctx.series_id(shape, slot, ki);
            for (bi, bin) in shape.bins.iter().enumerate() {
                let sample = if !ctx.avg_channel {
                    let chan = bin.start;
                    let idx = r_base + chan * n_corr + corr;
                    if f_slice[idx] {
                        continue;
                    }
                    let v = d_slice[idx];
                    Complex64::new(f64::from(v.re), f64::from(v.im))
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
                        let w32 = if ctx.weighted_channel_avg {
                            s_slice.map_or(row_w[corr], |spec| {
                                let raw = spec[idx];
                                if observed {
                                    casa_mstransform::weight_from_sigma(raw)
                                } else {
                                    raw
                                }
                            })
                        } else {
                            1.0
                        };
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
                    if count == 0 || (ctx.weighted_channel_avg && w_sum64 <= 0.0) {
                        continue;
                    }
                    if ctx.channel_derived {
                        let norm = if ctx.weighted_channel_avg {
                            w_sum32
                        } else {
                            count as f32
                        };
                        channel_visibility_mean(sum32, norm, ctx.weighted_channel_avg)
                    } else if ctx.weighted_channel_avg && w_sum64 > 0.0 {
                        sum64 / w_sum64
                    } else {
                        unweighted64 / count as f64
                    }
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw);
                sink.write_point(
                    &key,
                    &label,
                    &key,
                    x_raw,
                    x_scaled,
                    project_complex(axis, sample),
                )?;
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
    let fb = FallbackReader::new(ctx.ms, ctx.data_col, rows, ctx.input, ctx.observed)?;
    let axis = ctx.plot.y_axis();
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
        let data_cell = fb.data.get(r_idx)?;
        let ArrayValue::Complex32(d_arr) = &*data_cell else {
            return Err("PlotMS requires Complex32 visibilities".into());
        };
        let d_view = d_arr
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires 2D visibilities")?;
        let weights = ctx
            .weighted_channel_avg
            .then(|| fb.row_weights(r_idx, shape.ncorr, shape.nchan))
            .transpose()?;
        let uvw = block_uvw.map(|u| u[r_idx]);
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let (key, label) = ctx.series_id(shape, slot, ki);
            for (bi, bin) in shape.bins.iter().enumerate() {
                let sample = if !ctx.avg_channel {
                    let chan = bin.start;
                    if f_view[[corr, chan]] {
                        continue;
                    }
                    let v = d_view[[corr, chan]];
                    Complex64::new(f64::from(v.re), f64::from(v.im))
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
                        let v = d_view[[corr, chan]];
                        let w64 = weights
                            .as_ref()
                            .map_or(1.0, |g| g.values[corr * g.chan_count + chan]);
                        let w32 = w64 as f32;
                        let v64 = Complex64::new(f64::from(v.re), f64::from(v.im));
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
                    if count == 0 || (ctx.weighted_channel_avg && w_sum64 <= 0.0) {
                        continue;
                    }
                    if ctx.channel_derived {
                        let norm = if ctx.weighted_channel_avg {
                            w_sum32
                        } else {
                            count as f32
                        };
                        channel_visibility_mean(sum32, norm, ctx.weighted_channel_avg)
                    } else if ctx.weighted_channel_avg && w_sum64 > 0.0 {
                        sum64 / w_sum64
                    } else {
                        unweighted64 / count as f64
                    }
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw);
                sink.write_point(
                    &key,
                    &label,
                    &key,
                    x_raw,
                    x_scaled,
                    project_complex(axis, sample),
                )?;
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
    row_w: &mut Vec<f32>,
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
        let (r, p) = match ctx.block_cols {
            Some(cols) => match BlockVis::read(ctx.ms, cols, block_rows, shape.ncorr, shape.nchan)?
            {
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
            },
            None => emit_run_packed_unweighted(
                ctx,
                shape,
                chunk,
                block_rows,
                block_uvw.as_deref(),
                sink,
            )?,
        };
        rows_out += r;
        points_out += p;
    }
    Ok((rows_out, points_out))
}

fn emit_run_packed_unweighted(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[usize],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    sink: &mut SeriesSink<'_>,
) -> Result<(usize, usize), String> {
    let table = ctx.ms.main_table();
    let data_arr = table
        .column_accessor(ctx.data_col)
        .and_then(|c| c.packed_2d_cells_uncached(rows))
        .map_err(|e| e.to_string())?;
    let flag_arr = table
        .column_accessor("FLAG")
        .and_then(|c| c.packed_2d_cells_uncached(rows))
        .map_err(|e| e.to_string())?;
    let expected_shape = [shape.ncorr, shape.nchan, rows.len()];
    let expected_strides = [
        1isize,
        shape.ncorr as isize,
        (shape.ncorr * shape.nchan) as isize,
    ];
    if let (Some(ArrayValue::Complex32(data)), Some(ArrayValue::Bool(flags))) = (data_arr, flag_arr)
        && data.shape() == expected_shape
        && flags.shape() == expected_shape
        && data.strides() == expected_strides
        && flags.strides() == expected_strides
        && data.as_slice_memory_order().is_some()
        && flags.as_slice_memory_order().is_some()
    {
        let vis = PackedVis {
            data,
            flags,
            spectrum: None,
            scalar_weights: Vec::new(),
            n_corr: shape.ncorr,
            n_chan: shape.nchan,
            observed: false,
        };
        let mut empty_w = Vec::new();
        return emit_run_packed(ctx, shape, chunk, &vis, block_uvw, &mut empty_w, sink);
    }
    emit_run_fallback(ctx, shape, chunk, rows, block_uvw, sink)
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
    if spec.max_plot_points != usize::MAX || !eligible(plot, input) {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let avg_channel = plot.averaging.avgchannel.is_some_and(|w| w > 1);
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
    let primary_kind = (avg_channel && stored_spectrum)
        .then(|| plotms_columns::weight_kinds(ms, plot, input).primary);
    let weighted_channel_avg = primary_kind.is_some_and(|k| k != WeightKind::Unit);
    let observed = primary_kind == Some(WeightKind::Observed);
    let data_col = physical_data_column(ms, plot.data_column);
    let block_cols = weighted_channel_avg.then(|| BlockColumns {
        data: data_col,
        weight: if observed { "SIGMA" } else { "WEIGHT" },
        spectrum: spectrum_column_name(ms, observed),
        observed,
    });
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
        data_col,
        block_cols,
        avg_channel,
        channel_derived,
        observed,
        weighted_channel_avg,
    };

    let multi = plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let mut out_panels = Vec::new();
    let mut spectra = Vec::new();
    let (mut total_rows, mut total_points) = (0usize, 0usize);
    let mut row_w = Vec::new();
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
