// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared [`Observation`]-backed `msexplore` and `plotms` scatter builder.
//!
//! Reads MeasurementSet v2 and MSv4 stores uniformly through [`Observation`],
//! [`Catalogue`], and [`ObservationSelection`], handling channel binning,
//! time/baseline/spw averaging, grouping (`color_by`), iteration (`iteraxis`),
//! multi-plot pages, stacked amplitude/phase pages, and explicit refusals for
//! MSv2-only axes or transforms.

mod average;
mod helpers;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use casa_core::measures::MjdHighPrec;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::{Complex32, Complex64};
use casa_ms::observation_io::creation::default_memory_bytes;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::summarize_plain;
use casa_ms::{ListObsOptions, ListObsSummary, parse_rest_frequency_hz};
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldId, FieldSelection, Grouping,
    Observation, OrderedBaseline, PartitionEntry, PartitionId, ReadEvent, Roles, SourceWindow,
    TimeSelection, VisibilityBatch, WeightRequest,
};

use self::average::{
    AvgAccumulator, AvgBucketKey, accumulate_averaged_sample, flush_averaged_buckets,
};
use self::helpers::{
    AxisEvalInput, PanelAccum, PointRecord, SampleIds, eval_observation_axis,
    finalize_scatter_payload, make_series_id, panels_for_sample, series_group_for,
};
use super::spectral::parse_velocity_definition;
use super::{
    ChannelBin, MsAxis, MsColorAxis, MsDataColumn, MsExploreSpec, MsIterationAxis, MsPlotPayload,
    MsPlotPreset, MsPlotSpec, MsScatterPageItemPayload, MsScatterPagePayload,
    MsScatterPlotMsMetadata, MsScatterPlotPayload, MsScatterPointRef, PointBudget,
    apply_page_header_lines, compact_payload_to_budget, resolve_page_header_lines_from_summary,
    uses_extended_averaging, validate_page_overplots,
};
use crate::plot::{ListObsPlotKind, ListObsPlotSpec, build_listobs_plot_payload_from_summary};

const DEFAULT_REST_FREQ_HZ: f64 = 1.420_405_751_786e9;
const BATCH_BYTES_CAP: usize = 128 * 1024 * 1024;

/// Row-level display metadata retained for MSv4 `plotms` TXT export.
#[derive(Debug, Clone)]
pub struct ObservationPlotRowMeta {
    /// CASACORE/MSv4 scan number (0 when unnamed).
    pub scan: i32,
    /// Zero-based catalogue field index.
    pub field_id: i32,
    /// Catalogue field name.
    pub field_name: String,
    /// Spectral window index.
    pub spw_id: i32,
    /// First antenna index.
    pub ant1: i32,
    /// Second antenna index.
    pub ant2: i32,
    /// First antenna name.
    pub ant1_name: String,
    /// Second antenna name.
    pub ant2_name: String,
    /// Timestamp in MJD seconds.
    pub time_mjd_s: f64,
    /// Observing session ID.
    pub obs_id: i32,
    /// Primary intent string (empty when none).
    pub intent: String,
    /// Delivered correlation product labels.
    pub corr_names: Arc<[String]>,
    /// Native channel centre frequencies in Hz.
    pub channel_frequencies_hz: Arc<[f64]>,
    /// Spectral reference frame.
    pub freq_frame: FrequencyRef,
    /// Reference frequency in Hz.
    pub ref_frequency_hz: f64,
    /// Baseline UVW in metres.
    pub uvw_m: [f64; 3],
    /// Whether the sample had an active row flag.
    pub flag_row: bool,
}

/// Output from [`build_observation_msexplore_output`].
#[derive(Debug, Clone)]
pub struct ObservationPlotOutput {
    /// Typed plot payload ready for rendering or manifest export.
    pub payload: MsPlotPayload,
    /// Optional per-sample metadata indexed by [`MsScatterPointRef::row`].
    pub rows: Vec<ObservationPlotRowMeta>,
    /// Earliest selected integration timestamp (MJD seconds) across emitted points.
    pub min_time_mjd_s: Option<f64>,
}

/// Builds a plot payload from an opened [`Observation`].
pub fn build_observation_msexplore_payload(
    observation: &dyn Observation,
    spec: &MsExploreSpec,
    allow_decimation: bool,
    plain_summary: Option<&ListObsSummary>,
    include_flagged: bool,
) -> Result<MsPlotPayload, String> {
    build_observation_msexplore_output(
        observation,
        spec,
        allow_decimation,
        plain_summary,
        include_flagged,
        false,
    )
    .map(|output| output.payload)
}

/// Builds a plot payload plus optional per-sample export metadata from an [`Observation`].
pub fn build_observation_msexplore_output(
    observation: &dyn Observation,
    spec: &MsExploreSpec,
    allow_decimation: bool,
    plain_summary: Option<&ListObsSummary>,
    include_flagged: bool,
    collect_rows: bool,
) -> Result<ObservationPlotOutput, String> {
    spec.validate()?;
    let needs_summary = !spec.header_items.is_empty()
        || spec.plots.iter().any(|plot| {
            plot.preset
                .and_then(MsPlotPreset::lowers_to_listobs_metadata)
                .is_some_and(|kind| kind != ListObsPlotKind::UvCoverage)
        });
    let summary_holder = if needs_summary && plain_summary.is_none() {
        Some(load_observation_summary(
            spec,
            &spec.selection.to_summary_options(),
        )?)
    } else {
        None
    };
    let summary_ref = plain_summary.or(summary_holder.as_ref());
    let header_lines = summary_ref
        .map(|summary| resolve_page_header_lines_from_summary(spec, summary))
        .unwrap_or_default();

    let spw_selector = spec.selection.spw.as_deref().unwrap_or("");
    let resolved_selection =
        ObservationSelection::resolve(observation, spw_selector, &spec.selection)
            .map_err(|error| error.to_string())?;
    let mut point_budget = PointBudget::limited(spec.max_plot_points, allow_decimation);
    let mut rows = Vec::new();
    let mut opts = BuildOptions {
        point_budget: &mut point_budget,
        include_flagged,
        collect_rows,
        rows: &mut rows,
        min_time_mjd_s: None,
    };

    let mut payload = if spec.plots.len() == 1 {
        build_single_plot(
            observation,
            &spec.plots[0],
            &resolved_selection,
            summary_ref,
            &mut opts,
        )?
    } else {
        build_multi_plot_page(
            observation,
            spec,
            &resolved_selection,
            summary_ref,
            &mut opts,
        )?
    };

    apply_page_header_lines(&mut payload, header_lines);
    let payload = if allow_decimation {
        compact_payload_to_budget(payload, opts.point_budget)?
    } else if opts.point_budget.rendered_points > spec.max_plot_points {
        return Err(format!(
            "{} would render more than {}; narrow the selection, add averaging, or raise --max-points",
            spec.plots[0]
                .preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot"),
            spec.max_plot_points
        ));
    } else {
        payload
    };

    let min_time_mjd_s = opts.min_time_mjd_s;
    Ok(ObservationPlotOutput {
        payload,
        rows,
        min_time_mjd_s,
    })
}

struct BuildOptions<'a> {
    point_budget: &'a mut PointBudget,
    include_flagged: bool,
    collect_rows: bool,
    rows: &'a mut Vec<ObservationPlotRowMeta>,
    min_time_mjd_s: Option<f64>,
}

fn load_observation_summary(
    spec: &MsExploreSpec,
    options: &ListObsOptions,
) -> Result<ListObsSummary, String> {
    summarize_plain(&spec.ms_path, options).map_err(|error| error.to_string())
}

fn build_multi_plot_page(
    observation: &dyn Observation,
    spec: &MsExploreSpec,
    selection: &ObservationSelection,
    summary: Option<&ListObsSummary>,
    opts: &mut BuildOptions<'_>,
) -> Result<MsPlotPayload, String> {
    let gridrows = spec.plots[0].layout.gridrows;
    let gridcols = spec.plots[0].layout.gridcols;
    let mut items = Vec::with_capacity(spec.plots.len());
    for plot in &spec.plots {
        let child = build_single_plot(observation, plot, selection, summary, opts)?;
        let scatter = match child {
            MsPlotPayload::Scatter(payload) => payload,
            MsPlotPayload::ListObs(_) => {
                return Err(
                    "msexplore multi-plot pages currently support raw-visibility scatter plots only"
                        .to_string(),
                );
            }
            MsPlotPayload::ScatterGrid(_) => {
                return Err(
                    "msexplore multi-plot pages do not yet support iterated child grids"
                        .to_string(),
                );
            }
            MsPlotPayload::ScatterPage(_) => {
                return Err(
                    "msexplore multi-plot pages do not yet support nested page payloads"
                        .to_string(),
                );
            }
        };
        items.push(MsScatterPageItemPayload {
            plotindex: plot.layout.plotindex,
            rowindex: plot.layout.rowindex,
            colindex: plot.layout.colindex,
            plot: scatter,
        });
    }
    items.sort_by_key(|item| item.plotindex);
    validate_page_overplots(&items)?;
    let title = spec
        .page_title
        .clone()
        .unwrap_or_else(|| "MeasurementSet Multi-Plot Page".to_string());
    let occupied_cells = items
        .iter()
        .map(|item| (item.rowindex, item.colindex))
        .collect::<BTreeSet<_>>()
        .len();
    Ok(MsPlotPayload::ScatterPage(MsScatterPagePayload {
        title,
        exprange: spec.exprange,
        gridrows,
        gridcols,
        header_lines: Vec::new(),
        items,
        summary: format!(
            "MeasurementSet multi-plot page. Plots={} Occupied cells={} Grid={}x{} Exprange={}",
            spec.plots.len(),
            occupied_cells,
            gridrows,
            gridcols,
            spec.exprange
        ),
    }))
}

fn build_single_plot(
    observation: &dyn Observation,
    plot: &MsPlotSpec,
    selection: &ObservationSelection,
    summary: Option<&ListObsSummary>,
    opts: &mut BuildOptions<'_>,
) -> Result<MsPlotPayload, String> {
    if plot.preset == Some(MsPlotPreset::AmplitudePhaseVsTimeStacked) {
        return build_stacked_page(observation, plot, selection, opts);
    }
    if let Some(kind) = plot
        .preset
        .and_then(MsPlotPreset::lowers_to_listobs_metadata)
        && kind != ListObsPlotKind::UvCoverage
    {
        let summary = summary.ok_or_else(|| {
            "internal error: missing ListObsSummary for metadata preset".to_string()
        })?;
        return build_listobs_plot_payload_from_summary(summary, &ListObsPlotSpec::new(kind))
            .map(MsPlotPayload::ListObs);
    }
    build_scatter_plot_inner(observation, plot, selection, opts)
}

fn build_stacked_page(
    observation: &dyn Observation,
    plot: &MsPlotSpec,
    selection: &ObservationSelection,
    opts: &mut BuildOptions<'_>,
) -> Result<MsPlotPayload, String> {
    if plot.iteration.iteraxis.is_some() {
        return Err(
            "msexplore stacked paired presets do not yet support nested iteraxis pages".to_string(),
        );
    }
    if plot.secondary_y_axis().is_some() {
        return Err(
            "msexplore stacked paired presets already define their subplot pairing".to_string(),
        );
    }
    if plot.layout.gridrows != 1
        || plot.layout.gridcols != 1
        || plot.layout.rowindex != 0
        || plot.layout.colindex != 0
        || plot.layout.plotindex != 0
    {
        return Err(
            "msexplore stacked paired presets currently manage their own fixed two-row page layout"
                .to_string(),
        );
    }
    let page_title = plot.style.title.clone().unwrap_or_else(|| {
        MsPlotPreset::AmplitudePhaseVsTimeStacked
            .display_name()
            .to_string()
    });
    let amplitude = build_stacked_child(
        observation,
        selection,
        plot,
        MsPlotPreset::AmplitudeVsTime,
        MsAxis::Amplitude,
        "Amplitude vs Time",
        opts,
    )?;
    let phase = build_stacked_child(
        observation,
        selection,
        plot,
        MsPlotPreset::PhaseVsTime,
        MsAxis::Phase,
        "Phase vs Time",
        opts,
    )?;
    Ok(MsPlotPayload::ScatterPage(MsScatterPagePayload {
        title: page_title,
        exprange: super::MsPageExportRange::Current,
        gridrows: 2,
        gridcols: 1,
        header_lines: Vec::new(),
        summary: format!(
            "{}. Plots=2 Data column={}",
            MsPlotPreset::AmplitudePhaseVsTimeStacked.display_name(),
            plot.data_column
        ),
        items: vec![
            MsScatterPageItemPayload {
                plotindex: 0,
                rowindex: 0,
                colindex: 0,
                plot: amplitude,
            },
            MsScatterPageItemPayload {
                plotindex: 1,
                rowindex: 1,
                colindex: 0,
                plot: phase,
            },
        ],
    }))
}

fn build_stacked_child(
    observation: &dyn Observation,
    selection: &ObservationSelection,
    parent: &MsPlotSpec,
    preset: MsPlotPreset,
    y_axis: MsAxis,
    title: &str,
    opts: &mut BuildOptions<'_>,
) -> Result<MsScatterPlotPayload, String> {
    let mut child = MsPlotSpec::from_preset(preset);
    child.data_column = parent.data_column;
    child.color_by = parent.color_by;
    child.averaging = parent.averaging.clone();
    child.transforms = parent.transforms.clone();
    child.style = parent.style.clone();
    child.style.title = Some(title.to_string());
    child.style.ylabel = None;
    child.y_axes = vec![y_axis];
    match build_scatter_plot_inner(observation, &child, selection, opts)? {
        MsPlotPayload::Scatter(payload) => Ok(payload),
        _ => Err("internal error: stacked subplot lowered to a non-scatter payload".to_string()),
    }
}

fn validate_observation_plot(plot: &MsPlotSpec) -> Result<(), String> {
    if plot.flag_edit.is_some() {
        return Err("msexplore staged flag editing requires an MSv2 store (#1055)".to_string());
    }
    if plot.transforms.freqframe.is_some() {
        return Err(
            "freqframe spectral transforms are not yet implemented for MSv4 observations (#1055)"
                .to_string(),
        );
    }
    if plot.transforms.phasecenter.is_some()
        || plot.transforms.xframe.is_some()
        || plot.transforms.xinterp.is_some()
        || plot.transforms.yframe.is_some()
        || plot.transforms.yinterp.is_some()
    {
        return Err(
            "msexplore transform frame/interpolation controls are unsupported on MSv4 observations"
                .to_string(),
        );
    }
    for axis in std::iter::once(plot.x_axis).chain(plot.y_axes.iter().copied()) {
        check_observation_axis(axis)?;
    }
    Ok(())
}

fn check_observation_axis(axis: MsAxis) -> Result<(), String> {
    match axis {
        MsAxis::Sigma | MsAxis::SigmaSpectrum => Err(format!(
            "Axis {} requires SIGMA/SIGMA_SPECTRUM which MSv4 stores do not carry",
            axis.display_name()
        )),
        MsAxis::Row | MsAxis::Feed1 | MsAxis::Feed2 | MsAxis::Intent => Err(format!(
            "Axis {} is an MSv2 row/feed/state identifier unavailable on MSv4 observations",
            axis.display_name()
        )),
        MsAxis::Azimuth
        | MsAxis::Elevation
        | MsAxis::HourAngle
        | MsAxis::ParallacticAngle
        | MsAxis::Antenna
        | MsAxis::AntennaAzimuth
        | MsAxis::AntennaElevation
        | MsAxis::AntennaParallacticAngle
        | MsAxis::RadialVelocity
        | MsAxis::EphemerisDistance
        | MsAxis::AntRa
        | MsAxis::AntDec => Err(format!(
            "Axis {} is not yet implemented for MSv4 observations (#1055)",
            axis.display_name()
        )),
        _ => Ok(()),
    }
}

fn data_group_pair(column: MsDataColumn) -> (&'static str, Option<&'static str>) {
    match column {
        MsDataColumn::Data | MsDataColumn::Float => ("base", None),
        MsDataColumn::Corrected => ("corrected", None),
        MsDataColumn::Model => ("model", None),
        MsDataColumn::DataMinusModel
        | MsDataColumn::DataMinusModelScalar
        | MsDataColumn::DataDivModel
        | MsDataColumn::DataDivModelScalar => ("base", Some("model")),
        MsDataColumn::CorrectedMinusModel
        | MsDataColumn::CorrectedMinusModelScalar
        | MsDataColumn::CorrectedDivModel
        | MsDataColumn::CorrectedDivModelScalar => ("corrected", Some("model")),
    }
}

fn combine_column_value(
    column: MsDataColumn,
    primary: Complex64,
    model: Option<Complex64>,
) -> Option<Complex64> {
    match column {
        MsDataColumn::Data
        | MsDataColumn::Float
        | MsDataColumn::Corrected
        | MsDataColumn::Model => Some(primary),
        MsDataColumn::DataMinusModel | MsDataColumn::CorrectedMinusModel => {
            Some(primary - model.unwrap_or_default())
        }
        MsDataColumn::DataMinusModelScalar | MsDataColumn::CorrectedMinusModelScalar => Some(
            Complex64::new(primary.norm() - model.unwrap_or_default().norm(), 0.0),
        ),
        MsDataColumn::DataDivModel | MsDataColumn::CorrectedDivModel => {
            let denom = model.unwrap_or_default();
            (denom.norm_sqr() > 0.0).then_some(primary / denom)
        }
        MsDataColumn::DataDivModelScalar | MsDataColumn::CorrectedDivModelScalar => {
            let denom = model.unwrap_or_default().norm();
            (denom > 0.0).then_some(Complex64::new(primary.norm() / denom, 0.0))
        }
    }
}

fn required_roles(plot: &MsPlotSpec, uv_selected: bool) -> Roles {
    let needs_values = plot.x_axis.is_visibility_math()
        || plot.y_axes.iter().copied().any(MsAxis::is_visibility_math);
    let needs_weights = needs_values
        || plot.x_axis.is_weight_axis()
        || plot.y_axes.iter().copied().any(MsAxis::is_weight_axis);
    let needs_uvw =
        uv_selected || plot.x_axis.uses_uvw() || plot.y_axes.iter().copied().any(MsAxis::uses_uvw);
    let needs_interval = plot.x_axis == MsAxis::Interval || plot.y_axes.contains(&MsAxis::Interval);
    Roles {
        values: needs_values,
        flags: true,
        weights: needs_weights,
        uvw: needs_uvw,
        time_centroid: false,
        interval: needs_interval,
        exposure: false,
        scan: true,
    }
}

fn partition_channel_bins(
    selected_channels: &[usize],
    plot: &MsPlotSpec,
) -> Result<Vec<ChannelBin>, String> {
    if selected_channels.is_empty() {
        return Ok(Vec::new());
    }
    let needs_channel_bins = plot.x_axis.uses_channel_bins()
        || plot.y_axes.iter().copied().any(MsAxis::uses_channel_bins)
        || plot.color_by == MsColorAxis::Channel;
    if !needs_channel_bins {
        let first = selected_channels[0];
        let last = selected_channels[selected_channels.len() - 1];
        let shared: Arc<[usize]> = Arc::from(selected_channels);
        return Ok(vec![ChannelBin {
            start: first,
            end: last + 1,
            stride: 1,
            ordinal: 0,
            averaged: selected_channels.len() > 1,
            selection: Some(shared),
            selection_width: selected_channels.len(),
        }]);
    }
    let width = plot.averaging.avgchannel.unwrap_or(1);
    if width == 0 {
        return Err("avgchannel must be a positive integer".to_string());
    }
    let width = width.min(selected_channels.len());
    let shared: Arc<[usize]> = Arc::from(selected_channels);
    Ok((0..selected_channels.len() / width)
        .map(|ordinal| {
            let first = selected_channels[ordinal * width];
            let last = selected_channels[ordinal * width + width - 1];
            ChannelBin {
                start: first,
                end: last + 1,
                stride: 1,
                ordinal,
                averaged: width > 1,
                selection: Some(Arc::clone(&shared)),
                selection_width: width,
            }
        })
        .collect())
}

fn resolve_partition_rest_freq_hz(
    catalogue: &Catalogue,
    partition: &PartitionEntry,
    restfreq_spec: Option<&str>,
) -> Result<f64, String> {
    if let Some(raw) = restfreq_spec
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return parse_rest_frequency_hz(raw).map_err(|error| error.to_string());
    }
    for source in &catalogue.sources {
        if let Some(record) = source.records.iter().find(|record| {
            matches!(record.window, SourceWindow::Window(w) if w == partition.window)
                || matches!(record.window, SourceWindow::All)
        }) && let Some(hz) = record
            .rest_frequencies
            .as_deref()
            .and_then(|freqs| freqs.first())
            .map(MFrequency::hz)
        {
            return Ok(hz);
        }
    }
    Ok(catalogue
        .windows
        .get(partition.window.0 as usize)
        .and_then(|win| win.reference_frequency.as_ref().map(|freq| freq.hz()))
        .filter(|hz| hz.is_finite() && *hz > 0.0)
        .unwrap_or(DEFAULT_REST_FREQ_HZ))
}

struct ScatterContext<'a> {
    plot: &'a MsPlotSpec,
    catalogue: &'a Catalogue,
    selection: &'a ObservationSelection,
    doppler_ref: casa_core::measures::doppler::DopplerRef,
    correlation_required: bool,
    multi_y: bool,
    include_flagged: bool,
    collect_rows: bool,
    roles: Roles,
    point_budget: &'a mut PointBudget,
    panels: BTreeMap<String, PanelAccum>,
    panel_order: Vec<String>,
    time_slots: HashMap<u64, usize>,
    row_meta: &'a mut Vec<ObservationPlotRowMeta>,
    avg_origin_time_s: Option<f64>,
    avg_buckets: BTreeMap<AvgBucketKey, AvgAccumulator>,
    min_time_mjd_s: Option<f64>,
    contributing_rows: usize,
    contributing_points: usize,
}

fn build_scatter_plot_inner(
    observation: &dyn Observation,
    plot: &MsPlotSpec,
    selection: &ObservationSelection,
    opts: &mut BuildOptions<'_>,
) -> Result<MsPlotPayload, String> {
    validate_observation_plot(plot)?;
    let catalogue = observation.catalogue();
    let (primary_group, model_group) = data_group_pair(plot.data_column);
    let partitions: Vec<PartitionId> = selection.channels_by_partition.keys().copied().collect();
    if partitions.is_empty() {
        return Err("MeasurementSet selection matched zero partitions".to_string());
    }
    for &pid in &partitions {
        let entry = catalogue.partition(pid);
        if entry.data_group(primary_group).is_none() {
            return Err(format!(
                "PlotMS/msexplore requested column {} (data group {primary_group:?}), which is absent on the observation store",
                plot.data_column
            ));
        }
        if let Some(model) = model_group
            && entry.data_group(model).is_none()
        {
            return Err(format!(
                "PlotMS/msexplore requested column {} requiring model data (data group {model:?}), which is absent on the observation store",
                plot.data_column
            ));
        }
    }

    let roles = required_roles(plot, selection.uv_intervals.is_some());
    let doppler_ref = parse_velocity_definition(&plot.transforms.veldef)?;
    let batch_bytes = default_memory_bytes()
        .unwrap_or(BATCH_BYTES_CAP)
        .min(BATCH_BYTES_CAP);
    let correlation_required = plot.x_axis.uses_correlation_slots()
        || plot
            .y_axes
            .iter()
            .copied()
            .any(MsAxis::uses_correlation_slots)
        || matches!(plot.color_by, MsColorAxis::Correlation)
        || matches!(plot.iteration.iteraxis, Some(MsIterationAxis::Correlation));

    let mut ctx = ScatterContext {
        plot,
        catalogue,
        selection,
        doppler_ref,
        correlation_required,
        multi_y: plot.y_axes.len() > 1,
        include_flagged: opts.include_flagged,
        collect_rows: opts.collect_rows,
        roles,
        point_budget: opts.point_budget,
        panels: BTreeMap::new(),
        panel_order: Vec::new(),
        time_slots: HashMap::new(),
        row_meta: opts.rows,
        avg_origin_time_s: None,
        avg_buckets: BTreeMap::new(),
        min_time_mjd_s: None,
        contributing_rows: 0,
        contributing_points: 0,
    };

    for pid in partitions {
        process_partition(
            observation,
            pid,
            primary_group,
            model_group,
            batch_bytes,
            &mut ctx,
        )?;
    }
    if uses_extended_averaging(plot) {
        flush_averaged_buckets(&mut ctx)?;
    }
    if let Some(min_time) = ctx.min_time_mjd_s {
        opts.min_time_mjd_s = Some(
            opts.min_time_mjd_s
                .map_or(min_time, |prev| prev.min(min_time)),
        );
    }
    if ctx.contributing_points == 0 {
        return Err(format!(
            "{} produced no unflagged visibility points for the current selection",
            plot.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot")
        ));
    }

    finalize_scatter_payload(
        plot,
        ctx.panels,
        ctx.panel_order,
        ctx.contributing_rows,
        ctx.contributing_points,
    )
}

pub(super) type ModelSampleKey = (u64, u32, u32);

struct PartitionModelLookup {
    chan_start: usize,
    ncorr: usize,
    cells: HashMap<ModelSampleKey, Vec<Complex32>>,
}

fn load_partition_model_lookup(
    observation: &dyn Observation,
    pid: PartitionId,
    model_group: &str,
    batch_bytes: usize,
    selection: &ObservationSelection,
    selected_channels: &[usize],
    selected_baselines: &[usize],
) -> Result<PartitionModelLookup, String> {
    let entry = observation.catalogue().partition(pid);
    let catalogue = observation.catalogue();
    let chan_start = *selected_channels.first().unwrap_or(&0);
    let chan_end = selected_channels
        .last()
        .map_or(0, |&last| last.saturating_add(1));
    let filter_scans = selection.scan_ranges.is_some() || selection.intents.is_some();
    let fields = match &selection.fields {
        Some(ids) => FieldSelection::Only(ids.iter().copied().collect()),
        None => FieldSelection::All,
    };
    let request = AccessRequest {
        partitions: vec![pid],
        data_group: model_group.to_string(),
        roles: Roles {
            values: true,
            flags: false,
            weights: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: filter_scans,
        },
        weights: WeightRequest::Stored,
        channels: chan_start..chan_end,
        times: TimeSelection::All,
        fields,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    };
    let mut traversal = observation.bind_read(&request).map_err(|e| e.to_string())?;
    let mut buffers = BatchBuffers::default();
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let ncorr = entry.correlations.len();
    let mut cells = HashMap::new();
    let mut retained_bytes = 0usize;
    let budget_bytes = batch_bytes.max(16 * 1024 * 1024);
    while let Some(event) = traversal.next(&mut buffers).map_err(|e| e.to_string())? {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let Some(values) = batch.group.values else {
            continue;
        };
        let per_time = batch.samples_per_time();
        for t in 0..batch.times() {
            let time_s = batch.time.seconds_since(t, mjd_zero);
            if !selection.time_selected(time_s) || !selection.field_selected(batch.field[t]) {
                continue;
            }
            match batch.scan.map(|s| s[t]) {
                Some(sid) => {
                    if !selection.scan_selected(catalogue, sid)
                        || !selection.scan_intent_selected(catalogue, pid, sid)
                    {
                        continue;
                    }
                }
                None if filter_scans => continue,
                None => {}
            }
            for &b in selected_baselines {
                let s = t * per_time + b;
                let bl = batch.baselines[b];
                let row_cells: Vec<Complex32> = values
                    .slice(ndarray::s![s, .., ..])
                    .iter()
                    .copied()
                    .collect();
                retained_bytes += row_cells.len() * std::mem::size_of::<Complex32>() + 64;
                if retained_bytes > budget_bytes {
                    return Err(format!(
                        "PlotMS/msexplore partition model lookup exceeded memory budget ({} bytes)",
                        budget_bytes
                    ));
                }
                cells.insert((time_s.to_bits(), bl.antenna1.0, bl.antenna2.0), row_cells);
            }
        }
    }
    Ok(PartitionModelLookup {
        chan_start,
        ncorr,
        cells,
    })
}

fn process_partition(
    observation: &dyn Observation,
    pid: PartitionId,
    primary_group: &str,
    model_group: Option<&str>,
    batch_bytes: usize,
    ctx: &mut ScatterContext<'_>,
) -> Result<(), String> {
    let entry = ctx.catalogue.partition(pid);
    let selected_channels = &ctx.selection.channels_by_partition[&pid];
    let bins = partition_channel_bins(selected_channels, ctx.plot)?;
    let selected_baselines = ctx.selection.baseline_indices(pid);
    let corr_slots: Vec<usize> = match ctx.selection.correlation_indices(pid) {
        Some(indices) => indices.to_vec(),
        None => (0..entry.correlations.len()).collect(),
    };
    if bins.is_empty() || selected_baselines.is_empty() || corr_slots.is_empty() {
        return Ok(());
    }
    let rest_freq_hz = resolve_partition_rest_freq_hz(
        ctx.catalogue,
        entry,
        ctx.plot.transforms.restfreq.as_deref(),
    )?;
    let model_lookup = model_group
        .map(|name| {
            load_partition_model_lookup(
                observation,
                pid,
                name,
                batch_bytes,
                ctx.selection,
                selected_channels,
                selected_baselines,
            )
        })
        .transpose()?;

    let nchan = entry.frequencies_hz.len();
    let request = AccessRequest {
        partitions: vec![pid],
        data_group: primary_group.to_string(),
        roles: ctx.roles,
        weights: WeightRequest::Stored,
        channels: 0..nchan,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    };
    let mut traversal = observation.bind_read(&request).map_err(|e| e.to_string())?;
    let mut buffers = BatchBuffers::default();
    while let Some(event) = traversal.next(&mut buffers).map_err(|e| e.to_string())? {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let params = PartitionRunParams {
            partition: entry,
            bins: &bins,
            selected_baselines,
            corr_slots: &corr_slots,
            rest_freq_hz,
            model_lookup: model_lookup.as_ref(),
        };
        process_batch(&batch, &params, ctx)?;
    }
    Ok(())
}

struct PartitionRunParams<'a> {
    partition: &'a PartitionEntry,
    bins: &'a [ChannelBin],
    selected_baselines: &'a [usize],
    corr_slots: &'a [usize],
    rest_freq_hz: f64,
    model_lookup: Option<&'a PartitionModelLookup>,
}

struct SampleEmitContext<'a> {
    sample: usize,
    row_ref: usize,
    time_mjd_s: f64,
    interval: Option<f64>,
    uvw_m: [f64; 3],
    field_id: FieldId,
    scan_num: i32,
    baseline: OrderedBaseline,
    flag_row: bool,
    rest_freq_hz: f64,
    model_chan_start: usize,
    model_ncorr: usize,
    model_cells: Option<&'a Vec<Complex32>>,
}

fn process_batch(
    batch: &VisibilityBatch<'_>,
    params: &PartitionRunParams<'_>,
    ctx: &mut ScatterContext<'_>,
) -> Result<(), String> {
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let per_time = batch.samples_per_time();
    let validity = batch.validity();
    let freq_slice = batch.frequency.hz();
    let ref_freq_hz = freq_slice.first().copied().unwrap_or(0.0);
    let ref_frame = batch.frequency.reference();
    let intent_str = params.partition.intents.join(",");
    let corr_names: Arc<[String]> = if ctx.collect_rows {
        Arc::from(
            batch
                .correlations
                .iter()
                .map(|c| c.label().to_string())
                .collect::<Vec<_>>(),
        )
    } else {
        Arc::from([])
    };
    let channel_freqs_arc: Arc<[f64]> = if ctx.collect_rows {
        Arc::from(freq_slice.to_vec())
    } else {
        Arc::from([])
    };

    for t in 0..batch.times() {
        let time_mjd_s = batch.time.seconds_since(t, mjd_zero);
        if !ctx.selection.time_selected(time_mjd_s) {
            continue;
        }
        let field_id = batch.field[t];
        if !ctx.selection.field_selected(field_id) {
            continue;
        }
        let scan_id = batch.scan.map(|s| s[t]);
        match scan_id {
            Some(sid) => {
                if !ctx.selection.scan_selected(ctx.catalogue, sid)
                    || !ctx
                        .selection
                        .scan_intent_selected(ctx.catalogue, batch.partition, sid)
                {
                    continue;
                }
            }
            None if ctx.selection.scan_ranges.is_some() || ctx.selection.intents.is_some() => {
                continue;
            }
            None => {}
        }
        let scan_num = scan_id
            .and_then(|sid| ctx.catalogue.scans[sid.0 as usize].number)
            .unwrap_or(0);

        for &b in params.selected_baselines {
            let s = t * per_time + b;
            let bl = batch.baselines[b];
            let uvw_m = batch
                .group
                .uvw
                .map_or([0.0, 0.0, 0.0], |uvw| uvw.metres_at(s));
            if ctx.roles.uvw
                && ((ctx.selection.uv_intervals.is_some() && batch.group.uvw.is_none())
                    || !uvw_m.iter().all(|v| v.is_finite())
                    || !ctx
                        .selection
                        .uv_selected(batch.partition, uvw_m[0], uvw_m[1]))
            {
                continue;
            }
            let model_cells = params.model_lookup.and_then(|lookup| {
                lookup
                    .cells
                    .get(&(time_mjd_s.to_bits(), bl.antenna1.0, bl.antenna2.0))
            });
            let (flag_row, has_any_cell) = sample_presence(
                batch,
                &validity,
                s,
                params.bins,
                params.corr_slots,
                ctx.include_flagged,
            );
            if !has_any_cell {
                continue;
            }
            ctx.min_time_mjd_s = Some(
                ctx.min_time_mjd_s
                    .map_or(time_mjd_s, |prev| prev.min(time_mjd_s)),
            );
            let row_ref = if ctx.collect_rows {
                let idx = ctx.row_meta.len();
                let field_name = ctx
                    .catalogue
                    .fields
                    .get(field_id.0 as usize)
                    .map_or_else(|| format!("Field {}", field_id.0), |f| f.name.clone());
                ctx.row_meta.push(ObservationPlotRowMeta {
                    scan: scan_num,
                    field_id: field_id.0 as i32,
                    field_name,
                    spw_id: params.partition.window.0 as i32,
                    ant1: bl.antenna1.0 as i32,
                    ant2: bl.antenna2.0 as i32,
                    ant1_name: ctx.catalogue.antennas[bl.antenna1.0 as usize].name.clone(),
                    ant2_name: ctx.catalogue.antennas[bl.antenna2.0 as usize].name.clone(),
                    time_mjd_s,
                    obs_id: params.partition.observation.0 as i32,
                    intent: intent_str.clone(),
                    corr_names: Arc::clone(&corr_names),
                    channel_frequencies_hz: Arc::clone(&channel_freqs_arc),
                    freq_frame: ref_frame,
                    ref_frequency_hz: ref_freq_hz,
                    uvw_m,
                    flag_row,
                });
                idx
            } else {
                ctx.contributing_rows
            };
            ctx.contributing_rows += 1;

            let emit_ctx = SampleEmitContext {
                sample: s,
                row_ref,
                time_mjd_s,
                interval: batch.interval_s(s),
                uvw_m,
                field_id,
                scan_num,
                baseline: bl,
                flag_row,
                rest_freq_hz: params.rest_freq_hz,
                model_chan_start: params.model_lookup.map_or(0, |lookup| lookup.chan_start),
                model_ncorr: params.model_lookup.map_or(0, |lookup| lookup.ncorr),
                model_cells,
            };
            if uses_extended_averaging(ctx.plot) {
                accumulate_averaged_sample(
                    batch,
                    params.partition,
                    params.bins,
                    params.corr_slots,
                    &emit_ctx,
                    ctx,
                );
            } else {
                emit_sample_points(
                    batch,
                    params.partition,
                    params.bins,
                    params.corr_slots,
                    &emit_ctx,
                    ctx,
                )?;
            }
        }
    }
    Ok(())
}

fn sample_presence(
    batch: &VisibilityBatch<'_>,
    validity: &casa_observation::Validity<'_>,
    sample: usize,
    bins: &[ChannelBin],
    corr_slots: &[usize],
    include_flagged: bool,
) -> (bool, bool) {
    let mut any_usable = false;
    let mut all_flagged = true;
    for bin in bins {
        for ch in bin.channels() {
            for &corr in corr_slots {
                let flagged = batch.group.flags.is_some_and(|f| f[[sample, ch, corr]]);
                let finite_vals = batch
                    .group
                    .values
                    .is_none_or(|v| v[[sample, ch, corr]].is_finite());
                let finite_weights = batch
                    .group
                    .weights
                    .is_none_or(|w| w[[sample, ch, corr]].is_finite());
                let is_padding = flagged && !(finite_vals && finite_weights);
                if !flagged {
                    all_flagged = false;
                }
                if include_flagged {
                    if !is_padding && finite_vals && finite_weights {
                        any_usable = true;
                    }
                } else if !validity.excluded(sample, ch, corr) {
                    any_usable = true;
                }
            }
        }
    }
    (all_flagged, any_usable)
}

fn emit_sample_points(
    batch: &VisibilityBatch<'_>,
    partition: &PartitionEntry,
    bins: &[ChannelBin],
    corr_slots: &[usize],
    info: &SampleEmitContext<'_>,
    ctx: &mut ScatterContext<'_>,
) -> Result<(), String> {
    let validity = batch.validity();
    let freqs = batch.frequency.hz();
    let effective_corrs: &[usize] = if ctx.correlation_required {
        corr_slots
    } else {
        &corr_slots[..1]
    };

    for &corr_slot in effective_corrs {
        let corr_label = batch.correlations[corr_slot].label();
        let mut ids = SampleIds {
            catalogue: ctx.catalogue,
            partition,
            field_id: info.field_id,
            scan_num: info.scan_num,
            baseline: info.baseline,
            time_mjd_s: info.time_mjd_s,
            corr: ctx.correlation_required.then_some((corr_label, corr_slot)),
            channel: None,
        };
        let panels = panels_for_sample(ctx.plot.iteration.iteraxis, &ids, &mut ctx.time_slots);
        let iter_corrs: &[usize] = if ctx.correlation_required {
            std::slice::from_ref(&corr_slot)
        } else {
            corr_slots
        };

        for bin in bins {
            ids.channel = Some(bin.display_channel());
            let series_group = series_group_for(ctx.plot.color_by, &ids);
            let mut bin_vals = Vec::new();
            let mut bin_weights = Vec::new();
            let mut bin_flags = Vec::new();
            let mut bin_wspec = Vec::new();
            let (mut freq_sum, mut freq_n) = (0.0, 0usize);

            for ch in bin.channels() {
                if let Some(f) = freqs.get(ch) {
                    freq_sum += *f;
                    freq_n += 1;
                }
                for &c in iter_corrs {
                    let flagged = batch.group.flags.is_some_and(|f| f[[info.sample, ch, c]]);
                    let finite_v = batch
                        .group
                        .values
                        .is_none_or(|v| v[[info.sample, ch, c]].is_finite());
                    let finite_w = batch
                        .group
                        .weights
                        .is_none_or(|w| w[[info.sample, ch, c]].is_finite());
                    if ctx.include_flagged {
                        if (flagged && !(finite_v && finite_w)) || !finite_v || !finite_w {
                            continue;
                        }
                    } else if validity.excluded(info.sample, ch, c) {
                        continue;
                    }
                    bin_flags.push(flagged);
                    let weight = batch
                        .group
                        .weights
                        .map_or(1.0, |w| f64::from(w[[info.sample, ch, c]]));
                    bin_wspec.push(weight);
                    if let Some(vals) = batch.group.values {
                        let p = Complex64::new(
                            f64::from(vals[[info.sample, ch, c]].re),
                            f64::from(vals[[info.sample, ch, c]].im),
                        );
                        let m = info.model_cells.and_then(|cells| {
                            ch.checked_sub(info.model_chan_start).and_then(|rel_ch| {
                                cells
                                    .get(rel_ch * info.model_ncorr + c)
                                    .map(|z| Complex64::new(f64::from(z.re), f64::from(z.im)))
                            })
                        });
                        if let Some(combined) = combine_column_value(ctx.plot.data_column, p, m) {
                            bin_vals.push(combined);
                            bin_weights.push(weight);
                        }
                    }
                }
            }
            if bin_flags.is_empty() {
                continue;
            }
            let mean_weight = if bin_wspec.is_empty() {
                1.0
            } else {
                bin_wspec.iter().sum::<f64>() / bin_wspec.len() as f64
            };
            let eval_ctx = AxisEvalInput {
                values: &bin_vals,
                weights: &bin_weights,
                weight_spectrum: &bin_wspec,
                flag_any: bin_flags.iter().any(|&f| f),
                flag_row: info.flag_row,
                mean_weight,
                time_mjd_s: info.time_mjd_s,
                interval: info.interval,
                uvw_m: info.uvw_m,
                display_channel: bin.display_channel(),
                mean_freq_hz: (freq_n > 0).then_some(freq_sum / freq_n as f64),
                rest_freq_hz: info.rest_freq_hz,
                doppler_ref: ctx.doppler_ref,
                scalar_average: ctx.plot.averaging.scalar,
                scan_num: info.scan_num,
                field_id: info.field_id.0,
                spw_id: partition.window.0,
                corr_slot,
                ant1: info.baseline.antenna1.0,
                ant2: info.baseline.antenna2.0,
                obs_id: partition.observation.0,
            };
            let Some(x_val) = eval_observation_axis(ctx.plot.x_axis, &eval_ctx)? else {
                continue;
            };
            for (y_index, &y_axis) in ctx.plot.y_axes.iter().enumerate() {
                let Some(y_val) = eval_observation_axis(y_axis, &eval_ctx)? else {
                    continue;
                };
                if !x_val.is_finite() || !y_val.is_finite() {
                    continue;
                }
                let (series_key, series_label) = make_series_id(y_axis, ctx.multi_y, &series_group);
                for panel_id in panels.iter().flatten() {
                    if !ctx.panels.contains_key(&panel_id.key) {
                        ctx.panel_order.push(panel_id.key.clone());
                    }
                    let panel =
                        ctx.panels
                            .entry(panel_id.key.clone())
                            .or_insert_with(|| PanelAccum {
                                label: panel_id.label.clone(),
                                rank: panel_id.rank,
                                series: BTreeMap::new(),
                                rows: 0,
                                points: 0,
                            });
                    panel.rows += 1;
                    panel.record_point(
                        PointRecord {
                            y_index,
                            y_axis,
                            series_key: &series_key,
                            color_group: &series_group.key,
                            series_label: &series_label,
                            xy: (x_val, y_val),
                            provenance: MsScatterPointRef {
                                row: info.row_ref,
                                corr: corr_slot,
                                chan_start: bin.start,
                                chan_end: bin.end,
                            },
                            meta: MsScatterPlotMsMetadata {
                                channel: bin.display_channel(),
                                average_time: None,
                                averaging_group: None,
                            },
                        },
                        ctx.point_budget,
                    )?;
                    ctx.contributing_points += 1;
                }
            }
        }
    }
    Ok(())
}
