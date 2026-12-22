// SPDX-License-Identifier: LGPL-3.0-or-later
//! Eligibility, metadata caching, run planning, and block readers for
//! `raw_stream`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::MeasurementSet;
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::subtables::MsAntenna;
use casa_ms::subtables::field::MsField;
use casa_ms::subtables::spectral_window::MsSpectralWindow;
use casa_mstransform::WeightKind;
use casa_tables::Table;
use ndarray::ArrayD;

use super::plotms_iteration;
use super::plotms_ordinates::channel_visibility_mean;
use super::plotms_row_axes;
use super::spectral::mean_bin_frequency_hz;
use super::time_spectra_columns::{
    BlockColumns, DerivedOp, Packed1D, RowWeightBufs, is_streamable_column,
};
use super::{
    ChannelBin, MsAxis, MsColorAxis, MsExploreSpec, MsIterationAxis, MsPlotSpec, PlotMsInput,
    VisibilityColumnProjection, iteration_group, parse_correlation_selector,
    plot_channel_bins_for_window, scatter_metadata, select_correlation_slots, selected_bool_values,
    selected_i32_values, visibility_group,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RawMode {
    Visibility,
    WeightSigma,
    UvPlane { per_channel: bool },
    MetadataBuffer { per_channel: bool },
}

pub(super) fn classify(
    ms: &MeasurementSet,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
) -> Option<RawMode> {
    let common = plot.averaging.avgtime.is_none()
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
        && plot.transforms.freqframe.is_none()
        && plot.y_axes.len() == 1;
    if !common {
        return None;
    }
    let avg_channel = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let x = plot.x_axis;
    let y = plot.y_axis();
    let iter = plot.iteration.iteraxis;
    let iter_ok = iter.is_none_or(|a| {
        matches!(
            a,
            MsIterationAxis::SpectralWindow
                | MsIterationAxis::Baseline
                | MsIterationAxis::Field
                | MsIterationAxis::Scan
                | MsIterationAxis::Correlation
        )
    });
    if !iter_ok {
        return None;
    }
    if x.is_uv_plane_axis() && y.is_uv_plane_axis() {
        if plot.color_by == MsColorAxis::Correlation || iter == Some(MsIterationAxis::Correlation) {
            return None;
        }
        return Some(RawMode::UvPlane {
            per_channel: x.uses_wavelengths() || y.uses_wavelengths(),
        });
    }
    let is_meta_pair = matches!(
        (x, y),
        (MsAxis::Time, MsAxis::Field | MsAxis::Elevation)
            | (MsAxis::Elevation, MsAxis::Time)
            | (MsAxis::Channel, MsAxis::Field | MsAxis::Elevation)
    );
    if is_meta_pair {
        let meta_iter_ok = if x == MsAxis::Channel {
            iter.is_none()
        } else {
            iter.is_none_or(|a| a == MsIterationAxis::Scan)
        };
        if avg_channel
            || !meta_iter_ok
            || plot.color_by == MsColorAxis::Correlation
            || iter == Some(MsIterationAxis::Correlation)
        {
            return None;
        }
        return Some(RawMode::MetadataBuffer {
            per_channel: x == MsAxis::Channel,
        });
    }
    let x_ok = matches!(
        x,
        MsAxis::Time
            | MsAxis::Channel
            | MsAxis::Frequency
            | MsAxis::UvWave
            | MsAxis::UvDistance
            | MsAxis::U
            | MsAxis::V
            | MsAxis::UWave
            | MsAxis::VWave
    );
    if !x_ok {
        return None;
    }
    if matches!(y, MsAxis::Weight | MsAxis::Sigma) {
        return (!avg_channel).then_some(RawMode::WeightSigma);
    }
    let y_vis = matches!(
        y,
        MsAxis::Amplitude | MsAxis::Phase | MsAxis::Real | MsAxis::Imaginary
    );
    if y_vis && is_streamable_column(ms, plot.data_column, input) {
        return Some(RawMode::Visibility);
    }
    None
}

pub(super) struct Shape {
    pub(super) window: i32,
    pub(super) nchan: usize,
    pub(super) ncorr: usize,
    pub(super) bins: Vec<ChannelBin>,
    pub(super) bin_x: Vec<(f64, f64)>,
    pub(super) bin_freq_hz: Vec<f64>,
    pub(super) correlations: Vec<usize>,
    pub(super) corr_codes: Vec<i32>,
    pub(super) corr_labels: Vec<String>,
    pub(super) spw_series: Option<(String, String)>,
    pub(super) corr_series: Vec<(String, String)>,
    pub(super) chan_series: Vec<(String, String)>,
}

pub(super) struct MetaCols {
    pub(super) times: Option<Vec<f64>>,
    pub(super) fields: Option<Vec<i32>>,
    pub(super) scans: Option<Vec<i32>>,
    pub(super) ant1: Option<Vec<i32>>,
    pub(super) ant2: Option<Vec<i32>>,
    pub(super) buffer_starts: Vec<bool>,
}

impl MetaCols {
    pub(super) fn load(
        table: &Table,
        plot: &MsPlotSpec,
        rows: &[usize],
        mode: RawMode,
        buffer_starts: Vec<bool>,
    ) -> Result<Self, String> {
        let iter = plot.iteration.iteraxis;
        let need_time = matches!(MsAxis::Time, x if x == plot.x_axis || x == plot.y_axis())
            || matches!(MsAxis::Elevation, x if x == plot.x_axis || x == plot.y_axis());
        let need_field = plot.color_by == MsColorAxis::Field
            || iter == Some(MsIterationAxis::Field)
            || matches!(mode, RawMode::MetadataBuffer { .. });
        let need_scan = plot.color_by == MsColorAxis::Scan || iter == Some(MsIterationAxis::Scan);
        let need_ant1 = matches!(plot.color_by, MsColorAxis::Antenna1 | MsColorAxis::Baseline)
            || iter == Some(MsIterationAxis::Baseline);
        let need_ant2 = matches!(plot.color_by, MsColorAxis::Antenna2 | MsColorAxis::Baseline)
            || iter == Some(MsIterationAxis::Baseline);
        Ok(Self {
            times: need_time
                .then(|| super::selected_f64_values(table, "TIME", rows))
                .transpose()?,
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
            buffer_starts,
        })
    }
}

/// Zero-per-row-allocation cache for series keys and labels.
pub(super) struct SeriesCache {
    fields: HashMap<i32, (String, String)>,
    scans: HashMap<i32, (String, String)>,
    ant1: HashMap<i32, (String, String)>,
    ant2: HashMap<i32, (String, String)>,
    baselines: HashMap<(i32, i32), (String, String)>,
    all: (String, String),
}

impl Default for SeriesCache {
    fn default() -> Self {
        Self {
            fields: HashMap::new(),
            scans: HashMap::new(),
            ant1: HashMap::new(),
            ant2: HashMap::new(),
            baselines: HashMap::new(),
            all: ("all".to_string(), "All data".to_string()),
        }
    }
}

impl SeriesCache {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn get<'a>(
        &'a mut self,
        color_by: MsColorAxis,
        shape: &'a Shape,
        meta: &MetaCols,
        field: &MsField<'_>,
        windows: &MsSpectralWindow<'_>,
        slot: usize,
        corr_idx: usize,
        bin_idx: usize,
    ) -> (&'a str, &'a str) {
        let pair = match color_by {
            MsColorAxis::None => &self.all,
            MsColorAxis::SpectralWindow => shape.spw_series.as_ref().expect("precomputed spw"),
            MsColorAxis::Correlation => &shape.corr_series[corr_idx],
            MsColorAxis::Channel => &shape.chan_series[bin_idx],
            MsColorAxis::Field => {
                let id = meta.fields.as_ref().expect("fields")[slot];
                self.fields.entry(id).or_insert_with(|| {
                    visibility_group(color_by, id, field, 0, windows, 0, 0, 0, None, None)
                })
            }
            MsColorAxis::Scan => {
                let id = meta.scans.as_ref().expect("scans")[slot];
                self.scans.entry(id).or_insert_with(|| {
                    visibility_group(color_by, 0, field, 0, windows, id, 0, 0, None, None)
                })
            }
            MsColorAxis::Antenna1 => {
                let a1 = meta.ant1.as_ref().expect("ant1")[slot];
                self.ant1.entry(a1).or_insert_with(|| {
                    visibility_group(color_by, 0, field, 0, windows, 0, a1, 0, None, None)
                })
            }
            MsColorAxis::Antenna2 => {
                let a2 = meta.ant2.as_ref().expect("ant2")[slot];
                self.ant2.entry(a2).or_insert_with(|| {
                    visibility_group(color_by, 0, field, 0, windows, 0, 0, a2, None, None)
                })
            }
            MsColorAxis::Baseline => {
                let a1 = meta.ant1.as_ref().expect("ant1")[slot];
                let a2 = meta.ant2.as_ref().expect("ant2")[slot];
                self.baselines.entry((a1, a2)).or_insert_with(|| {
                    visibility_group(color_by, 0, field, 0, windows, 0, a1, a2, None, None)
                })
            }
        };
        (pair.0.as_str(), pair.1.as_str())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum PanelKey {
    Id(i32),
    Baseline(i32, i32),
    Corr(i32, usize),
}

impl PanelKey {
    pub(super) fn label(
        self,
        iteraxis: Option<MsIterationAxis>,
        field: &MsField<'_>,
        windows: &MsSpectralWindow<'_>,
        antenna: Option<&MsAntenna<'_>>,
        corr_labels: &HashMap<i32, String>,
    ) -> Result<(String, String), String> {
        Ok(match self {
            Self::Baseline(a1, a2) => {
                plotms_iteration::baseline_panel_label(antenna.expect("antenna subtable"), a1, a2)?
            }
            Self::Corr(code, _) => {
                let label = corr_labels.get(&code).map(String::as_str).unwrap_or("corr");
                let (k, l, _) = iteration_group(
                    Some(MsIterationAxis::Correlation),
                    0,
                    field,
                    0,
                    windows,
                    0,
                    Some((label, code)),
                );
                (k, l)
            }
            Self::Id(id) => {
                let (k, l, _) = iteration_group(iteraxis, id, field, id, windows, id, None);
                (k, l)
            }
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Run {
    pub(super) desc: usize,
    pub(super) start: usize,
    pub(super) end: usize,
}

pub(super) struct RawStreamPlan {
    pub(super) shapes: HashMap<usize, Shape>,
    pub(super) panels: BTreeMap<PanelKey, Vec<Run>>,
    pub(super) baseline_panels: BTreeSet<PanelKey>,
    pub(super) slots: Vec<usize>,
    pub(super) corr_labels: HashMap<i32, String>,
}

pub(super) fn build_shapes_and_runs(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
    meta: &MetaCols,
    mode: RawMode,
    skip_flag_rows: bool,
) -> Result<RawStreamPlan, String> {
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
    let need_freq =
        plot.x_axis.uses_spectral_coordinates() || plot.y_axis().uses_spectral_coordinates();
    let mut descriptions = scatter_metadata::Descriptions::default();
    let mut bin_cache = HashMap::new();
    let mut shapes = HashMap::new();
    let mut corr_code_labels = HashMap::new();

    let table = ms.main_table();
    let ddids = selected_i32_values(table, "DATA_DESC_ID", input.row_order)?;
    let flag_rows = skip_flag_rows
        .then(|| selected_bool_values(table, "FLAG_ROW", input.row_order))
        .transpose()?;
    let mut panel_slots: BTreeMap<PanelKey, Vec<(usize, usize)>> = BTreeMap::new();
    let mut baseline_panels: BTreeSet<PanelKey> = BTreeSet::new();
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
            std::collections::hash_map::Entry::Vacant(e) => e.insert(build_shape(
                &dd,
                &spw,
                &pol,
                plot,
                input,
                &mut descriptions,
                &mut bin_cache,
                selected_corr.as_deref(),
                need_freq,
                d,
            )?),
        };
        if shape.correlations.is_empty() || shape.bins.is_empty() {
            continue;
        }
        if plot.iteration.iteraxis == Some(MsIterationAxis::Correlation) {
            for (&code, label) in shape.corr_codes.iter().zip(&shape.corr_labels) {
                corr_code_labels
                    .entry(code)
                    .or_insert_with(|| label.clone());
            }
        }
        if plot.iteration.iteraxis == Some(MsIterationAxis::Baseline) {
            baseline_panels.insert(PanelKey::Baseline(
                meta.ant1.as_ref().expect("ant1")[slot],
                meta.ant2.as_ref().expect("ant2")[slot],
            ));
        }
        let panel_key = match plot.iteration.iteraxis {
            None | Some(MsIterationAxis::Correlation | MsIterationAxis::Baseline) => {
                PanelKey::Id(0)
            }
            Some(MsIterationAxis::SpectralWindow) => PanelKey::Id(shape.window),
            Some(MsIterationAxis::Field) => {
                PanelKey::Id(meta.fields.as_ref().expect("fields")[slot])
            }
            Some(MsIterationAxis::Scan) => PanelKey::Id(meta.scans.as_ref().expect("scans")[slot]),
            _ => unreachable!("checked by classify"),
        };
        panel_slots.entry(panel_key).or_default().push((slot, d));
    }

    let mut slots = Vec::with_capacity(input.row_order.len());
    let mut panels: BTreeMap<PanelKey, Vec<Run>> = BTreeMap::new();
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
    let _ = mode;
    Ok(RawStreamPlan {
        shapes,
        panels,
        baseline_panels,
        slots,
        corr_labels: corr_code_labels,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_shape(
    dd: &casa_ms::subtables::data_description::MsDataDescription<'_>,
    spw: &MsSpectralWindow<'_>,
    pol: &casa_ms::subtables::polarization::MsPolarization<'_>,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
    descriptions: &mut scatter_metadata::Descriptions,
    bin_cache: &mut HashMap<(i32, usize), Vec<ChannelBin>>,
    selected_corr: Option<&[i32]>,
    need_freq: bool,
    d: usize,
) -> Result<Shape, String> {
    let window = descriptions.window(dd, d)?;
    let nchan = spw.num_chan(window as usize).map_err(|e| e.to_string())? as usize;
    let types = descriptions.correlations(dd, pol, d)?;
    let ncorr = types.len();
    let corr_pairs = select_correlation_slots(ncorr, types, selected_corr);
    let correlations: Vec<usize> = corr_pairs.iter().map(|(i, _)| *i).collect();
    let corr_codes: Vec<i32> = correlations
        .iter()
        .map(|&i| types.get(i).copied().unwrap_or_default())
        .collect();
    let corr_labels: Vec<String> = corr_pairs.into_iter().map(|(_, l)| l).collect();
    let bins = plot_channel_bins_for_window(nchan, plot, window, Some(input), bin_cache)?.to_vec();
    let chan_freq_hz = if need_freq {
        spw.chan_freq(window as usize).map_err(|e| e.to_string())?
    } else {
        Vec::new()
    };
    let mut bin_x = Vec::with_capacity(bins.len());
    let mut bin_freq_hz = Vec::with_capacity(bins.len());
    for bin in &bins {
        let freq = match plot.x_axis {
            MsAxis::Frequency => mean_bin_frequency_hz(&chan_freq_hz, bin).unwrap_or(0.0),
            x if x.uses_wavelengths() => chan_freq_hz.get(bin.start).copied().unwrap_or(0.0),
            _ if plot.y_axis().uses_wavelengths() => {
                chan_freq_hz.get(bin.start).copied().unwrap_or(0.0)
            }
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
    let spw_series = (plot.color_by == MsColorAxis::SpectralWindow).then(|| {
        let name = if window >= 0 && (window as usize) < spw.row_count() {
            spw.name(window as usize)
                .unwrap_or_else(|_| format!("SPW {window}"))
        } else {
            format!("SPW {window}")
        };
        (format!("spw-{window}"), name)
    });
    let corr_series = if plot.color_by == MsColorAxis::Correlation {
        corr_labels
            .iter()
            .map(|l| (format!("corr-{l}"), l.clone()))
            .collect()
    } else {
        Vec::new()
    };
    let chan_series = if plot.color_by == MsColorAxis::Channel {
        bins.iter()
            .map(|b| {
                let c = b.display_channel();
                (format!("channel-{c}"), format!("Channel {c}"))
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(Shape {
        window,
        nchan,
        ncorr,
        bins,
        bin_x,
        bin_freq_hz,
        correlations,
        corr_codes,
        corr_labels,
        spw_series,
        corr_series,
        chan_series,
    })
}

pub(super) struct MetaBlock {
    pub(super) flags: Option<ArrayD<bool>>,
    pub(super) weight_or_sigma: Option<Packed1D>,
}

impl MetaBlock {
    pub(super) fn read(
        ms: &MeasurementSet,
        rows: &[usize],
        n_corr: usize,
        n_chan: usize,
        need_flags: bool,
        weight_col: Option<&'static str>,
    ) -> Result<Option<Self>, String> {
        let table = ms.main_table();
        let flags = if need_flags {
            let expected_shape = [n_corr, n_chan, rows.len()];
            let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
            let flag_arr = table
                .column_accessor("FLAG")
                .and_then(|c| c.packed_2d_cells_uncached(rows))
                .map_err(|e| e.to_string())?;
            match flag_arr {
                Some(ArrayValue::Bool(f))
                    if f.shape() == expected_shape
                        && f.strides() == expected_strides
                        && f.as_slice_memory_order().is_some() =>
                {
                    Some(f)
                }
                _ => return Ok(None),
            }
        } else {
            None
        };
        let weight_or_sigma = weight_col
            .map(|col| Packed1D::read(table, col, rows))
            .transpose()?;
        Ok(Some(Self {
            flags,
            weight_or_sigma,
        }))
    }
}

pub(super) fn prepare_elevation_engine(
    ms: &MeasurementSet,
    plot: &MsPlotSpec,
) -> Result<Option<(MsCalEngine, casa_core::measures::MPosition)>, String> {
    if plot.x_axis != MsAxis::Elevation && plot.y_axis() != MsAxis::Elevation {
        return Ok(None);
    }
    let engine = MsCalEngine::for_calibration(ms).map_err(|e| e.to_string())?;
    let pos = plotms_row_axes::mean_antenna_position(ms)?;
    Ok(Some((engine, pos)))
}

pub(super) fn block_columns(
    ms: &MeasurementSet,
    plot: &MsPlotSpec,
    avg_channel: bool,
    stored_spectrum: bool,
    derived: Option<super::time_spectra_columns::DerivedOp>,
    kinds: Option<super::plotms_columns::PlotMsWeightKinds>,
) -> BlockColumns {
    let data_weight_kind = kinds.map_or(casa_mstransform::WeightKind::Unit, |k| k.axes[1]);
    let model_weight_kind = kinds
        .and_then(|k| k.model)
        .unwrap_or(casa_mstransform::WeightKind::Unit);
    let primary_weight_kind = kinds.map_or(casa_mstransform::WeightKind::Unit, |k| k.primary);
    let data_col = super::time_spectra_columns::physical_data_column(ms, plot.data_column);
    let model_col = derived.map(|_| "MODEL_DATA");
    BlockColumns::new(
        ms,
        data_col,
        model_col,
        &[data_weight_kind, model_weight_kind, primary_weight_kind],
        avg_channel && stored_spectrum,
    )
}

#[inline]
pub(super) fn project_complex(axis: MsAxis, value: Complex64) -> f64 {
    match axis {
        MsAxis::Amplitude => value.norm(),
        MsAxis::Phase => value.arg().to_degrees(),
        MsAxis::Real => value.re,
        MsAxis::Imaginary => value.im,
        _ => unreachable!("checked by classify"),
    }
}

#[inline]
pub(super) fn project_unaveraged_y(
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

#[allow(clippy::too_many_arguments)]
pub(super) fn avg_derived_packed(
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    primary_weight_kind: WeightKind,
    op: DerivedOp,
    axis: MsAxis,
    bin: &ChannelBin,
    n_chan: usize,
    n_corr: usize,
    r_base: usize,
    corr: usize,
    d_slice: &[Complex32],
    m_data: &[Complex32],
    f_slice: &[bool],
    w_spec: Option<&[f32]>,
    s_spec: Option<&[f32]>,
    row_w: &RowWeightBufs,
) -> Option<f64> {
    let data_weighted = data_weight_kind != WeightKind::Unit;
    let model_weighted = model_weight_kind != WeightKind::Unit;
    let check_primary = primary_weight_kind != WeightKind::Unit;
    let (mut sum_obs, mut sum_mod) = (Complex32::new(0.0, 0.0), Complex32::new(0.0, 0.0));
    let (mut w_obs_sum, mut w_mod_sum, mut w_prim_sum) = (0.0_f32, 0.0_f32, 0.0_f64);
    let mut count = 0_usize;
    for chan in bin.channels() {
        if chan >= n_chan {
            continue;
        }
        let idx = r_base + chan * n_corr + corr;
        if f_slice[idx] {
            continue;
        }
        let w_obs = row_w.sample_weight(data_weight_kind, w_spec, s_spec, idx, corr);
        let w_mod = row_w.sample_weight(model_weight_kind, w_spec, s_spec, idx, corr);
        let w_prim = row_w.sample_weight(primary_weight_kind, w_spec, s_spec, idx, corr);
        sum_obs += d_slice[idx] * w_obs;
        w_obs_sum += w_obs;
        sum_mod += m_data[idx] * w_mod;
        w_mod_sum += w_mod;
        w_prim_sum += f64::from(w_prim);
        count += 1;
    }
    if count == 0 || (check_primary && w_prim_sum <= 0.0) {
        return None;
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
    op.to_projection()
        .axis_value(axis, [mean_obs, mean_mod], true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn avg_single_packed(
    data_weight_kind: WeightKind,
    channel_derived: bool,
    axis: MsAxis,
    bin: &ChannelBin,
    n_chan: usize,
    n_corr: usize,
    r_base: usize,
    corr: usize,
    d_slice: &[Complex32],
    f_slice: &[bool],
    w_spec: Option<&[f32]>,
    s_spec: Option<&[f32]>,
    row_w: &RowWeightBufs,
) -> Option<f64> {
    let data_weighted = data_weight_kind != WeightKind::Unit;
    let mut sum32 = Complex32::new(0.0, 0.0);
    let (mut sum64, mut unweighted64) = (Complex64::new(0.0, 0.0), Complex64::new(0.0, 0.0));
    let (mut w_sum32, mut w_sum64, mut count) = (0.0_f32, 0.0_f64, 0_usize);
    for chan in bin.channels() {
        if chan >= n_chan {
            continue;
        }
        let idx = r_base + chan * n_corr + corr;
        if f_slice[idx] {
            continue;
        }
        let v = d_slice[idx];
        let w32 = row_w.sample_weight(data_weight_kind, w_spec, s_spec, idx, corr);
        let v64 = Complex64::new(f64::from(v.re), f64::from(v.im));
        let w64 = f64::from(w32);
        if channel_derived {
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
        return None;
    }
    let sample = if channel_derived {
        let norm = if data_weighted { w_sum32 } else { count as f32 };
        channel_visibility_mean(sum32, norm, data_weighted)
    } else if data_weighted && w_sum64 > 0.0 {
        sum64 / w_sum64
    } else {
        unweighted64 / count as f64
    };
    project_complex(axis, sample).into()
}

#[inline]
pub(super) fn uv_any_clear(
    f_slice: &[bool],
    r_base: usize,
    n_corr: usize,
    n_chan: usize,
    correlations: &[usize],
    bin: Option<&ChannelBin>,
) -> bool {
    let all_corrs =
        correlations.len() == n_corr && correlations.iter().enumerate().all(|(i, &c)| i == c);
    match (bin, all_corrs) {
        (None, true) => {
            let row = &f_slice[r_base..r_base + n_chan * n_corr];
            row.iter().any(|&f| !f)
        }
        (Some(bin), true) if bin.stride == 1 => {
            let end = bin.end.min(n_chan);
            let start = bin.start.min(end);
            f_slice[r_base + start * n_corr..r_base + end * n_corr]
                .iter()
                .any(|&f| !f)
        }
        (Some(bin), _) => bin.channels().any(|ch| {
            ch < n_chan
                && correlations
                    .iter()
                    .any(|&c| !f_slice[r_base + ch * n_corr + c])
        }),
        (None, false) => (0..n_chan).any(|ch| {
            let ch_base = r_base + ch * n_corr;
            correlations.iter().any(|&c| !f_slice[ch_base + c])
        }),
    }
}

/// Precomputed per-row UVW coordinates hoisted outside `(corr, bin)` inner loops.
#[derive(Clone, Copy)]
pub(super) struct RowUvw {
    pub(super) raw_m: f64,
    pub(super) div_c: f64,
}

impl RowUvw {
    const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;

    #[inline]
    pub(super) fn from_axis(axis: MsAxis, uvw: Option<[f64; 3]>) -> Option<Self> {
        if !axis.uses_uvw() {
            return None;
        }
        let raw_m = super::uvw_metres_coordinate(axis, uvw?);
        Some(Self {
            raw_m,
            div_c: raw_m / Self::SPEED_OF_LIGHT_M_S,
        })
    }

    #[inline]
    pub(super) fn coord(self, axis: MsAxis, freq_hz: f64) -> (f64, f64) {
        let v = if axis.uses_wavelengths() {
            self.div_c * freq_hz
        } else {
            self.raw_m
        };
        (v, v)
    }
}

pub(super) type MultiSeriesChunk =
    BTreeMap<String, (String, Vec<u8>, Option<[(f64, f64); 2]>, usize)>;

#[inline]
pub(super) fn push_multi_chunk_point(
    map: &mut MultiSeriesChunk,
    key: &str,
    label: &str,
    x_raw: f64,
    x_scaled: f64,
    y: f64,
) {
    let entry = map
        .entry(key.to_string())
        .or_insert_with(|| (label.to_string(), Vec::new(), None, 0));
    entry.1.extend_from_slice(&x_scaled.to_le_bytes());
    entry.1.extend_from_slice(&y.to_le_bytes());
    super::time_spectra_io::update_bounds(&mut entry.2, x_raw, y);
    entry.3 += 1;
}

/// Parallel projection of a packed UV-plane block into single- or multi-series
/// pre-serialized chunks, hoisted with per-row `RowUvw` coordinates.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_uv_plane_parallel_impl(
    plot: &MsPlotSpec,
    meta: &MetaCols,
    field: &MsField<'_>,
    windows: &MsSpectralWindow<'_>,
    shape: &Shape,
    slots: &[usize],
    f_slice: &[bool],
    block_uvw: Option<&[[f64; 3]]>,
    per_channel: bool,
    coord_fn: impl Fn(MsAxis, &Shape, usize, usize, Option<[f64; 3]>) -> (f64, f64) + Sync,
    sink: &mut super::time_spectra_columns::SeriesSink<'_>,
) -> Result<(usize, usize), String> {
    use rayon::prelude::*;
    let (n_corr, n_chan) = (shape.ncorr, shape.nchan);
    let row_stride = n_corr * n_chan;
    let n_bins = if per_channel { shape.bins.len() } else { 1 };
    let multi = plot.color_by != MsColorAxis::None;
    let (x_axis, y_axis) = (plot.x_axis, plot.y_axis());
    let sub_chunks: Vec<(&[usize], usize)> = slots
        .chunks(256)
        .enumerate()
        .map(|(i, s)| (s, i * 256))
        .collect();
    if !multi {
        let projected: Vec<_> = sub_chunks
            .par_iter()
            .map(|&(sub_slots, start_r)| {
                let mut bytes = Vec::with_capacity(sub_slots.len() * n_bins.min(16) * 16);
                let mut bounds = None;
                let (mut r_out, mut p_out) = (0usize, 0usize);
                for (offset, &slot) in sub_slots.iter().enumerate() {
                    let r_idx = start_r + offset;
                    let r_base = r_idx * row_stride;
                    let uvw = block_uvw.map(|u| u[r_idx]);
                    let rx = RowUvw::from_axis(x_axis, uvw);
                    let ry = RowUvw::from_axis(y_axis, uvw);
                    let mut contributed = false;
                    for bi in 0..n_bins {
                        if !uv_any_clear(
                            f_slice,
                            r_base,
                            n_corr,
                            n_chan,
                            &shape.correlations,
                            per_channel.then_some(&shape.bins[bi]),
                        ) {
                            continue;
                        }
                        let freq = shape.bin_freq_hz[bi];
                        let (x_raw, x_scaled) = match rx {
                            Some(r) => r.coord(x_axis, freq),
                            None => coord_fn(x_axis, shape, bi, slot, uvw),
                        };
                        let (_, y_value) = match ry {
                            Some(r) => r.coord(y_axis, freq),
                            None => coord_fn(y_axis, shape, bi, slot, uvw),
                        };
                        bytes.extend_from_slice(&x_scaled.to_le_bytes());
                        bytes.extend_from_slice(&y_value.to_le_bytes());
                        super::time_spectra_io::update_bounds(&mut bounds, x_raw, y_value);
                        contributed = true;
                        p_out += 1;
                    }
                    if contributed {
                        r_out += 1;
                    }
                }
                (bytes, bounds, r_out, p_out)
            })
            .collect();
        let (mut rows_out, mut points_out) = (0usize, 0usize);
        for (bytes, bounds, r, p) in projected {
            sink.write_bytes_with_bounds(&bytes, bounds, p)?;
            rows_out += r;
            points_out += p;
        }
        return Ok((rows_out, points_out));
    }
    let projected: Vec<_> = sub_chunks
        .par_iter()
        .map(|&(sub_slots, start_r)| {
            let mut series = MultiSeriesChunk::new();
            let mut cache = SeriesCache::default();
            let (mut r_out, mut p_out) = (0usize, 0usize);
            for (offset, &slot) in sub_slots.iter().enumerate() {
                let r_idx = start_r + offset;
                let r_base = r_idx * row_stride;
                let uvw = block_uvw.map(|u| u[r_idx]);
                let rx = RowUvw::from_axis(x_axis, uvw);
                let ry = RowUvw::from_axis(y_axis, uvw);
                let mut contributed = false;
                for bi in 0..n_bins {
                    if !uv_any_clear(
                        f_slice,
                        r_base,
                        n_corr,
                        n_chan,
                        &shape.correlations,
                        per_channel.then_some(&shape.bins[bi]),
                    ) {
                        continue;
                    }
                    let freq = shape.bin_freq_hz[bi];
                    let (x_raw, x_scaled) = match rx {
                        Some(r) => r.coord(x_axis, freq),
                        None => coord_fn(x_axis, shape, bi, slot, uvw),
                    };
                    let (_, y_value) = match ry {
                        Some(r) => r.coord(y_axis, freq),
                        None => coord_fn(y_axis, shape, bi, slot, uvw),
                    };
                    let (k, l) = cache.get(plot.color_by, shape, meta, field, windows, slot, 0, bi);
                    push_multi_chunk_point(&mut series, k, l, x_raw, x_scaled, y_value);
                    contributed = true;
                    p_out += 1;
                }
                if contributed {
                    r_out += 1;
                }
            }
            (series, r_out, p_out)
        })
        .collect();
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    for (series, r, p) in projected {
        for (key, (label, bytes, bounds, pts)) in series {
            sink.write_series_bytes_with_bounds(&key, &label, &bytes, bounds, pts)?;
        }
        rows_out += r;
        points_out += p;
    }
    Ok((rows_out, points_out))
}

pub(super) fn split_series(
    finalized: Vec<super::time_spectra_columns::SeriesStats>,
    y_axis: MsAxis,
) -> (Vec<crate::PlotLayerData>, Vec<super::MsScatterSeries>) {
    let mut panel_layers = Vec::with_capacity(finalized.len());
    let mut panel_series = Vec::with_capacity(finalized.len());
    for s in finalized {
        panel_layers.push(s.layer);
        panel_series.push(super::MsScatterSeries {
            label: s.label,
            color_group: s.color_group,
            y_axis,
            y_index: 0,
            points: s.bounds.to_vec(),
            provenance: vec![],
            plotms_metadata: vec![],
            plotms_averaged_ids: None,
            plotms_reporting_frequencies_hz: vec![],
        });
    }
    (panel_layers, panel_series)
}
