// SPDX-License-Identifier: LGPL-3.0-or-later

use super::averaged_scatter_types::*;
use super::*;

struct ScatterPlan<'a> {
    symbols: Option<RawSymbolVisibility>,
    show_flagged: bool,
    row_numbers: Vec<usize>,
    needs_visibility_grid: bool,
    needs_spectral_coordinates: bool,
    requested_freqframe: Option<FrequencyRef>,
    visibility_columns: plotms_ordinates::VisibilityColumns<'a>,
    time_bins: Option<&'a PlotTimeGroups>,
    phase_shift: Option<plotms_phasecenter::PhaseCenterShift<'a>>,
    averaged_row_numbers: Option<&'a [usize]>,
    extended_derived: bool,
    weighted_time_uvw: bool,
    mixed_uvw: bool,
    metadata_uvw: bool,
    collapsed_uv: bool,
    uv_channels: bool,
    time_geometry: bool,
    time_reporting_axes: bool,
    average_statistics: bool,
    spw_average: bool,
    time_spw: bool,
    spw_antenna: bool,
    spw_baseline: bool,
    scalar_average: bool,
    antenna_average: bool,
    time_antenna: bool,
    scalar_antenna_time: bool,
    scalar_spw_time: bool,
    scalar_intervals: bool,
    scalar_visibility: bool,
    collapse_baselines: bool,
    retain_empty_ordinate_list: bool,
    time_baselines: bool,
    channel_baselines: bool,
    scalar_operands: bool,
    scalar_channels: bool,
    antenna_channels: bool,
    unbinned_antenna: bool,
    antenna_cube_flags: bool,
    spw_channels: bool,
    time_antenna_channels: bool,
    vector_span_models: bool,
    direct_time_projection: bool,
    average_operands: bool,
    channel_first: bool,
    time_weight_kinds: Option<plotms_columns::PlotMsWeightKinds>,
    channel_first_kinds: Option<plotms_columns::PlotMsWeightKinds>,
    combined_vector_average: bool,
    model_channels_equally: bool,
    average_model_channels_equally: bool,
    visibility_weight_kinds: Option<plotms_columns::PlotMsWeightKinds>,
    needs_observed_weights: bool,
    needs_calibrated_weights: bool,
    axis_weight_kinds: [WeightKind; 3],
    additional_weight_kinds: Vec<WeightKind>,
}

struct ScatterColumns<'a> {
    selected_flags: SelectedArrayColumn<'a>,
    selected_weights: SelectedArrayColumn<'a>,
    selected_sigmas: SelectedArrayColumn<'a>,
    selected_flag_rows: Vec<bool>,
    selected_intervals: Vec<f64>,
    selected_data_desc_ids: Vec<i32>,
    selected_field_ids: Vec<i32>,
    selected_scan_numbers: Vec<i32>,
    selected_observations: Option<Vec<i32>>,
    selected_antenna1: Vec<i32>,
    selected_antenna2: Vec<i32>,
    selected_times: Vec<f64>,
    selected_uvw: Option<Vec<[f64; 3]>>,
    derived_engine: Option<MsCalEngine>,
    field: casa_ms::subtables::field::MsField<'a>,
    spectral_window: casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    polarization: MsPolarization<'a>,
    data_description: MsDataDescription<'a>,
    descriptions: scatter_metadata::Descriptions,
    spans_scan_or_field: bool,
    averaged_antenna_color: Option<MsColorAxis>,
    input_color: MsColorAxis,
    scalar_spans: Option<plotms_ordinates::ScalarSpanPlan>,
    chan_freq: Option<ChanFreqColumn<'a>>,
}

struct ScatterScopeConfig<'a> {
    requested_corr_codes: Option<Vec<i32>>,
    iteraxis: Option<MsIterationAxis>,
    iterated_ordinate_list: bool,
    paged_iteration: bool,
    include_row_flagged_points: bool,
    use_spectral_weights: bool,
    needs_weight_spectrum: bool,
    needs_sigma_spectrum: bool,
    selected_weight_spectrum: Option<SelectedArrayColumn<'a>>,
    propagate_channel_weights: bool,
    channel_weight_mask: plotms_columns::ChannelWeightMask,
    selected_sigma_spectrum: Option<SelectedArrayColumn<'a>>,
    use_shared_time_scope_midpoint: bool,
    scopes: scatter_metadata::Scopes,
    time_wavelengths: bool,
}

pub(super) struct AveragedScatterSetup<'a> {
    pub(super) context: AveragedScatterContext<'a>,
    pub(super) descriptions: scatter_metadata::Descriptions,
    pub(super) state: AveragedScatterState,
}

fn plan_scatter<'a>(
    ms: &'a MeasurementSet,
    selection: &MsSelection,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
) -> Result<ScatterPlan<'a>, String> {
    let symbols = calibration.and_then(|input| input.raw_symbols);
    let show_flagged = symbols.is_some_and(|symbols| symbols.flagged);
    let listobs_options = selection.to_summary_options();
    let row_numbers = match calibration {
        Some(calibration) => calibration.row_order.to_vec(),
        None => resolve_selected_rows_with_msselect(ms, selection, &listobs_options)?,
    };

    let needs_visibility_grid = spec.x_axis.is_visibility_math()
        || spec.y_axes.iter().copied().any(MsAxis::is_visibility_math);
    let needs_spectral_coordinates = spec.x_axis.uses_spectral_coordinates()
        || spec
            .y_axes
            .iter()
            .copied()
            .any(MsAxis::uses_spectral_coordinates);
    let requested_freqframe = parse_frequency_frame(spec.transforms.freqframe.as_deref())?;
    let visibility_columns =
        plotms_ordinates::VisibilityColumns::prepare(ms, spec, &row_numbers, calibration)?;
    let time_bins = calibration.and_then(|input| input.time_bins);
    let phase_shift = calibration
        .and_then(|input| input.phasecenter.as_ref())
        .map(|target| plotms_phasecenter::PhaseCenterShift::new(ms, target));
    let averaged_row_numbers = time_bins.and_then(PlotTimeGroups::row_numbers);
    let extended_derived = calibration.is_some_and(|input| input.extended_derived);
    let weighted_time_uvw = time_bins.is_some()
        && (phase_shift.is_some()
            || plotms_columns::uses_weighted_time_uvw(spec)
            || plotms_columns::uses_weighted_spw_time_u(spec));
    let collapse_slots =
        weighted_time_uvw && spec.iteration.iteraxis != Some(MsIterationAxis::Correlation);
    let mixed_uvw = collapse_slots && plotms_columns::mixed_time_uvw(spec);
    let metadata_uvw = weighted_time_uvw && spec.has_uvw_coordinate_axes();
    let collapsed_uv = collapse_slots && metadata_uvw && spec.y_axes.len() == 1;
    let uv_channels =
        collapsed_uv && (spec.x_axis.uses_wavelengths() || spec.y_axis().uses_wavelengths());
    let time_geometry =
        time_bins.is_some() && plotms_columns::uses_averaged_geometry_coordinates(spec);
    let time_reporting_axes =
        time_bins.is_some() && plotms_columns::uses_spectral_reporting_time_grid(spec);
    let uncalibrated = calibration.is_some_and(|input| input.rows.is_none());
    let average_statistics =
        uncalibrated && time_bins.is_some() && plotms_columns::uses_time_statistics(spec);
    let spw_average = uncalibrated && plotms_columns::uses_spectral_window_average(spec);
    let time_spw = spw_average && time_bins.is_some();
    let spw_antenna = spw_average && spec.averaging.avgantenna;
    let spw_baseline = spw_average && spec.averaging.avgbaseline;
    let scalar_average = uncalibrated && plotms_columns::uses_scalar_visibility_average(spec);
    let antenna_average = uncalibrated && plotms_columns::uses_antenna_visibility_average(spec);
    let time_antenna = antenna_average && time_bins.is_some();
    let scalar_antenna_time =
        antenna_average && spec.averaging.scalar && spec.averaging.avgtime.is_some();
    let scalar_spw_time = spw_average && spec.averaging.scalar && spec.averaging.avgtime.is_some();
    let scalar_intervals = scalar_average || scalar_antenna_time || scalar_spw_time;
    let scalar_visibility =
        scalar_average || ((antenna_average || spw_average) && spec.averaging.scalar);
    let collapse_baselines = (plotms_columns::uses_vector_baseline_average(spec)
        || (scalar_average && spec.averaging.avgbaseline)
        || spw_baseline)
        && uncalibrated;
    let retain_empty_ordinate_list = uncalibrated
        && spec.y_axes.len() > 2
        && (collapse_baselines
            || antenna_average
            || ((spec.averaging.avgscan || spec.averaging.avgfield)
                && (time_bins.is_some() || scalar_average)
                && !spw_average));
    let time_baselines = collapse_baselines && time_bins.is_some();
    let average_channels = spec.averaging.avgchannel.is_some_and(|width| width > 1);
    let channel_baselines = collapse_baselines && average_channels && !time_baselines;
    let scalar_operands =
        scalar_average || scalar_spw_time || (extended_derived && scalar_antenna_time);
    let scalar_channels = scalar_operands && average_channels;
    let antenna_channels = antenna_average && average_channels && !time_antenna;
    let unbinned_antenna =
        (antenna_average && spec.averaging.avgtime.is_none() && !average_channels) || spw_antenna;
    // The unbinned antenna reducer uses the selected visibility cube flags.
    let antenna_cube_flags = unbinned_antenna && (spec.y_axes.len() > 2 || symbols.is_some());
    let spw_channels = spw_average && average_channels && !time_spw;
    let time_antenna_channels = time_antenna && average_channels;
    let vector_span_models = !spw_average
        && (spec.averaging.avgscan || spec.averaging.avgfield)
        && time_bins.is_some_and(|groups| groups.phase_reference_slots().is_some())
        && calibration.is_some_and(|input| input.models.is_some());
    let direct_time_projection = uncalibrated
        && time_bins.is_some()
        && !extended_derived
        && (phase_shift.is_some()
            || vector_span_models
            || averaged_row_numbers.is_some()
            || time_geometry
            || time_reporting_axes
            || average_statistics
            || plotms_columns::uses_direct_vector_time_projection(
                spec,
                calibration.and_then(|input| input.x_data_column),
                calibration.is_some_and(|input| input.prefer_float_data),
            ));
    let average_operands = extended_derived
        || scalar_channels
        || scalar_spw_time
        || time_antenna
        || time_spw
        || direct_time_projection;
    let channel_first = channel_baselines || scalar_channels || antenna_channels || spw_channels;
    let time_weight_kinds = calibration
        .filter(|_| time_bins.is_some())
        .map(|input| plotms_columns::weight_kinds(ms, spec, input));
    let channel_first_kinds = calibration
        .filter(|_| channel_first)
        .map(|input| plotms_columns::weight_kinds(ms, spec, input));
    let combined_vector_average = time_weight_kinds.is_some() && average_channels;
    // A model-only request gives each surviving channel equal weight after
    // the iterator has normalized that channel's time samples.
    let model_channels_equally = combined_vector_average
        && time_weight_kinds.is_some_and(|kinds| kinds.row_weight == WeightKind::Unit);
    let average_model_channels_equally = time_baselines && model_channels_equally;
    let visibility_weight_kinds = time_weight_kinds.or(channel_first_kinds);
    let additional_ordinates = calibration.map_or(&[][..], |input| input.additional_ordinates);
    let needs_weight_kind = |kind| {
        if time_spw {
            return time_weight_kinds
                .is_some_and(|kinds| kinds.primary == kind || kinds.row_weight == kind);
        }
        visibility_weight_kinds
            .is_some_and(|kinds| kinds.uses_for_ordinates(kind, additional_ordinates))
            || (average_statistics
                && time_weight_kinds
                    .is_some_and(|kinds| kinds.row_weight == kind || kinds.row_sigma == kind))
            || channel_first_kinds.is_some_and(|kinds| kinds.row_weight == kind)
            || ((time_baselines || time_antenna || time_spw)
                && time_weight_kinds.is_some_and(|kinds| kinds.row_weight == kind))
    };
    let needs_observed_weights = needs_weight_kind(WeightKind::Observed);
    let needs_calibrated_weights = needs_weight_kind(WeightKind::Calibrated);
    let axis_weight_kinds =
        visibility_weight_kinds.map_or([WeightKind::Calibrated; 3], |kinds| kinds.axes);
    let additional_weight_kinds = additional_ordinates
        .iter()
        .map(|&(_, column)| {
            visibility_weight_kinds.map_or(WeightKind::Calibrated, |kinds| kinds.for_column(column))
        })
        .collect::<Vec<_>>();
    Ok(ScatterPlan {
        symbols,
        show_flagged,
        row_numbers,
        needs_visibility_grid,
        needs_spectral_coordinates,
        requested_freqframe,
        visibility_columns,
        time_bins,
        phase_shift,
        averaged_row_numbers,
        extended_derived,
        weighted_time_uvw,
        mixed_uvw,
        metadata_uvw,
        collapsed_uv,
        uv_channels,
        time_geometry,
        time_reporting_axes,
        average_statistics,
        spw_average,
        time_spw,
        spw_antenna,
        spw_baseline,
        scalar_average,
        antenna_average,
        time_antenna,
        scalar_antenna_time,
        scalar_spw_time,
        scalar_intervals,
        scalar_visibility,
        collapse_baselines,
        retain_empty_ordinate_list,
        time_baselines,
        channel_baselines,
        scalar_operands,
        scalar_channels,
        antenna_channels,
        unbinned_antenna,
        antenna_cube_flags,
        spw_channels,
        time_antenna_channels,
        vector_span_models,
        direct_time_projection,
        average_operands,
        channel_first,
        time_weight_kinds,
        channel_first_kinds,
        combined_vector_average,
        model_channels_equally,
        average_model_channels_equally,
        visibility_weight_kinds,
        needs_observed_weights,
        needs_calibrated_weights,
        axis_weight_kinds,
        additional_weight_kinds,
    })
}

fn load_columns<'a>(
    ms: &'a MeasurementSet,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
    plan: &ScatterPlan<'a>,
) -> Result<ScatterColumns<'a>, String> {
    let row_numbers = &plan.row_numbers;
    let selected_flags =
        SelectedArrayColumn::load_for_plot(ms.main_table(), "FLAG", row_numbers, calibration)?;
    let selected_weights =
        SelectedArrayColumn::load_for_plot(ms.main_table(), "WEIGHT", row_numbers, calibration)?;
    let selected_sigmas = SelectedArrayColumn::load(ms.main_table(), "SIGMA", row_numbers)?;
    let selected_flag_rows = selected_bool_values(ms.main_table(), "FLAG_ROW", row_numbers)?;
    let selected_intervals = selected_f64_values(ms.main_table(), "INTERVAL", row_numbers)?;
    let selected_data_desc_ids = selected_i32_values(ms.main_table(), "DATA_DESC_ID", row_numbers)?;
    let selected_field_ids = selected_i32_values(ms.main_table(), "FIELD_ID", row_numbers)?;
    let selected_scan_numbers = selected_i32_values(ms.main_table(), "SCAN_NUMBER", row_numbers)?;
    let selected_observations = (plan.collapse_baselines
        || plan.scalar_average
        || plan.antenna_average
        || plan.spw_average)
        .then(|| selected_i32_values(ms.main_table(), "OBSERVATION_ID", row_numbers))
        .transpose()?;
    let selected_antenna1 = selected_i32_values(ms.main_table(), "ANTENNA1", row_numbers)?;
    let selected_antenna2 = selected_i32_values(ms.main_table(), "ANTENNA2", row_numbers)?;
    let selected_times = selected_f64_values(ms.main_table(), "TIME", row_numbers)?;
    let selected_uvw = (plan.phase_shift.is_some()
        || spec.x_axis.uses_uvw()
        || spec.y_axes.iter().copied().any(MsAxis::uses_uvw))
    .then(|| selected_uvw_values(ms.main_table(), "UVW", row_numbers))
    .transpose()?;
    let derived_engine = if spec.x_axis.uses_derived_geometry()
        || spec
            .y_axes
            .iter()
            .copied()
            .any(MsAxis::uses_derived_geometry)
        || (plan.needs_spectral_coordinates && plan.requested_freqframe.is_some())
    {
        Some(MsCalEngine::for_calibration(ms).map_err(|error| error.to_string())?)
    } else {
        None
    };
    let field = ms.field().map_err(|error| error.to_string())?;
    let spectral_window = ms.spectral_window().map_err(|error| error.to_string())?;
    let polarization = ms.polarization().map_err(|error| error.to_string())?;
    let data_description = ms.data_description().map_err(|error| error.to_string())?;
    let descriptions = scatter_metadata::Descriptions::default();
    let spans_scan_or_field = spec.averaging.avgscan || spec.averaging.avgfield;
    let averaged_antenna_color = plotms_averaged_colors::axis(spec).filter(|_| plan.time_antenna);
    let input_color = if averaged_antenna_color.is_some() {
        MsColorAxis::None
    } else {
        spec.color_by
    };
    let scalar_spans = (plan.scalar_intervals && spans_scan_or_field)
        .then(|| {
            plotms_ordinates::ScalarSpanPlan::new(
                plotms_ordinates::ScalarSpanColumns {
                    observations: selected_observations
                        .as_deref()
                        .expect("scalar observations"),
                    scans: &selected_scan_numbers,
                    fields: &selected_field_ids,
                    descriptions: &selected_data_desc_ids,
                    times: &selected_times,
                },
                &data_description,
                &spec.averaging,
            )
        })
        .transpose()?;
    let chan_freq = if plan.needs_spectral_coordinates || plan.spw_average {
        Some(ChanFreqColumn::new(
            ms.subtable(casa_ms::SubtableId::SpectralWindow)
                .expect("spectral window accessor validated"),
        ))
    } else {
        None
    };
    Ok(ScatterColumns {
        selected_flags,
        selected_weights,
        selected_sigmas,
        selected_flag_rows,
        selected_intervals,
        selected_data_desc_ids,
        selected_field_ids,
        selected_scan_numbers,
        selected_observations,
        selected_antenna1,
        selected_antenna2,
        selected_times,
        selected_uvw,
        derived_engine,
        field,
        spectral_window,
        polarization,
        data_description,
        descriptions,
        spans_scan_or_field,
        averaged_antenna_color,
        input_color,
        scalar_spans,
        chan_freq,
    })
}

fn resolve_scope_config<'a>(
    ms: &'a MeasurementSet,
    selection: &MsSelection,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
    plan: &ScatterPlan<'a>,
    columns: &mut ScatterColumns<'a>,
) -> Result<ScatterScopeConfig<'a>, String> {
    let requested_corr_codes = selection
        .correlation
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(parse_correlation_selector)
        .transpose()
        .map_err(|error| error.to_string())?;

    let iteraxis = spec.iteration.iteraxis;
    let iterated_ordinate_list = iterates_plotms_ordinates(spec, calibration);
    let paged_iteration = iterated_ordinate_list
        || (plan.spw_average
            && iteraxis.is_some_and(|axis| {
                axis == MsIterationAxis::SpectralWindow || axis.supports_averaged_ordinates()
            }));
    let include_row_flagged_points =
        spec.x_axis.uses_flag_rows() || spec.y_axes.iter().copied().any(MsAxis::uses_flag_rows);
    let use_spectral_weights = calibration.is_some()
        && (plan.needs_visibility_grid || plan.average_statistics)
        && (!plan.scalar_average || plan.scalar_channels)
        && (!plan.spw_average || plan.spw_channels || plan.time_spw || plan.spw_antenna)
        && (!plan.time_spw || plan.needs_calibrated_weights)
        && (!plan.collapse_baselines || plan.channel_baselines || plan.time_baselines);
    let needs_weight_spectrum = matches!(spec.x_axis, MsAxis::WeightSpectrum)
        || spec
            .y_axes
            .iter()
            .copied()
            .any(|axis| matches!(axis, MsAxis::WeightSpectrum));
    let needs_sigma_spectrum = matches!(spec.x_axis, MsAxis::SigmaSpectrum)
        || spec
            .y_axes
            .iter()
            .copied()
            .any(|axis| matches!(axis, MsAxis::SigmaSpectrum));
    let selected_weight_spectrum = if needs_weight_spectrum || use_spectral_weights {
        selected_plot_weight_spectrum(ms, &plan.row_numbers, calibration)?
    } else {
        None
    };
    // Without a stored weight spectrum, the transform averages each complex
    // channel bin uniformly while still forming the output row weight.
    let propagate_channel_weights = plan.channel_first
        && selected_weight_spectrum
            .as_ref()
            .and_then(|column| {
                // Spectrum availability is established before iterator sorting.
                let (slot, _) = plan
                    .row_numbers
                    .iter()
                    .enumerate()
                    .min_by_key(|&(_, row)| row)?;
                column.find(slot)
            })
            .is_some();
    let channel_weight_mask = if !propagate_channel_weights {
        plotms_columns::ChannelWeightMask::FlagsOnly
    } else if plan.scalar_channels || plan.antenna_channels {
        plotms_columns::ChannelWeightMask::Nonzero
    } else {
        plotms_columns::ChannelWeightMask::Positive
    };
    let selected_sigma_spectrum = if needs_sigma_spectrum || plan.needs_observed_weights {
        SigmaSpectrumColumn::new(ms.main_table())
            .ok()
            .map(|_| {
                SelectedArrayColumn::load(ms.main_table(), "SIGMA_SPECTRUM", &plan.row_numbers)
            })
            .transpose()?
    } else {
        None
    };
    let use_shared_time_scope_midpoint = plan.time_bins.is_none()
        && spec.averaging.avgtime.is_some()
        && (spec.averaging.avgfield || spec.averaging.avgscan || spec.averaging.avgspw);

    let scopes = scatter_metadata::TimeRows {
        flag_rows: &columns.selected_flag_rows,
        data_desc_ids: &columns.selected_data_desc_ids,
        field_ids: &columns.selected_field_ids,
        scan_numbers: &columns.selected_scan_numbers,
        antenna1: &columns.selected_antenna1,
        antenna2: &columns.selected_antenna2,
        times: &columns.selected_times,
        include_flagged: include_row_flagged_points,
        shared: use_shared_time_scope_midpoint,
    }
    .scopes(
        spec,
        &columns.data_description,
        &mut columns.descriptions,
        spec.averaging.avgtime.is_some() && plan.time_bins.is_none() && !plan.scalar_intervals,
    )?;

    let time_wavelengths = plan.time_geometry
        && std::iter::once(spec.x_axis)
            .chain(spec.y_axes.iter().copied())
            .any(MsAxis::uses_wavelengths);
    Ok(ScatterScopeConfig {
        requested_corr_codes,
        iteraxis,
        iterated_ordinate_list,
        paged_iteration,
        include_row_flagged_points,
        use_spectral_weights,
        needs_weight_spectrum,
        needs_sigma_spectrum,
        selected_weight_spectrum,
        propagate_channel_weights,
        channel_weight_mask,
        selected_sigma_spectrum,
        use_shared_time_scope_midpoint,
        scopes,
        time_wavelengths,
    })
}

fn initialize_state(
    plan: &ScatterPlan<'_>,
    scope: &ScatterScopeConfig<'_>,
) -> AveragedScatterState {
    let time_uvws = plan
        .weighted_time_uvw
        .then(HashMap::<(usize, i32, i32), TimeUvwAverage>::new);
    let time_statistics = plan
        .average_statistics
        .then(plotms_columns::TimeStatistics::default);
    let time_spectra = (scope.time_wavelengths || plan.time_reporting_axes)
        .then(HashMap::<i32, TimePlotSpectrum>::new);
    let antenna_correlation_counts =
        (plan.time_antenna || plan.scalar_antenna_time).then(HashMap::new);
    let spw_groups = plan
        .spw_average
        .then(plotms_spw::SpectralAverageGroups::default);
    let time_baseline_stats = (plan.time_baselines || plan.time_antenna || plan.time_spw)
        .then(plotms_time_baselines::TimeBaselineStatistics::default);
    AveragedScatterState {
        uv_selections: HashMap::new(),
        clear_uv_channels: std::collections::HashSet::new(),
        panel_order: Vec::new(),
        panels: std::collections::BTreeMap::new(),
        contributing_rows: std::collections::BTreeSet::new(),
        visibility_grids: Vec::new(),
        bin_buffers: plan.visibility_columns.buffers(),
        time_bounds: HashMap::new(),
        time_uvws,
        time_statistics,
        time_spectra,
        baseline_groups: plotms_ordinates::BaselineIntegrationGroups::default(),
        scalar_time_bounds: HashMap::new(),
        averaged_rows: std::collections::BTreeSet::new(),
        scalar_shapes: plotms_ordinates::VisibilityAverageShapes::default(),
        antenna_correlation_counts,
        antenna_correlation_conflict: None,
        spw_groups,
        time_baseline_stats,
        channel_buffer_first: None,
    }
}

pub(super) fn build_averaged_scatter_setup<'a>(
    ms: &'a MeasurementSet,
    selection: &MsSelection,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
) -> Result<AveragedScatterSetup<'a>, String> {
    let plan = plan_scatter(ms, selection, spec, calibration)?;
    let mut columns = load_columns(ms, spec, calibration, &plan)?;
    let scope = resolve_scope_config(ms, selection, spec, calibration, &plan, &mut columns)?;
    let state = initialize_state(&plan, &scope);
    let time_reporting_frame = time_reporting_frame(
        scope.time_wavelengths,
        plan.requested_freqframe,
        &plan.row_numbers,
        plan.time_bins,
        &columns.selected_data_desc_ids,
        &columns.data_description,
        columns.chan_freq.as_ref(),
    )?;
    Ok(AveragedScatterSetup {
        context: AveragedScatterContext {
            ms,
            spec,
            calibration,
            symbols: plan.symbols,
            show_flagged: plan.show_flagged,
            row_numbers: plan.row_numbers,
            needs_spectral_coordinates: plan.needs_spectral_coordinates,
            requested_freqframe: plan.requested_freqframe,
            visibility_columns: plan.visibility_columns,
            time_bins: plan.time_bins,
            phase_shift: plan.phase_shift,
            averaged_row_numbers: plan.averaged_row_numbers,
            extended_derived: plan.extended_derived,
            weighted_time_uvw: plan.weighted_time_uvw,
            mixed_uvw: plan.mixed_uvw,
            metadata_uvw: plan.metadata_uvw,
            collapsed_uv: plan.collapsed_uv,
            uv_channels: plan.uv_channels,
            time_reporting_axes: plan.time_reporting_axes,
            average_statistics: plan.average_statistics,
            spw_average: plan.spw_average,
            time_spw: plan.time_spw,
            spw_antenna: plan.spw_antenna,
            spw_baseline: plan.spw_baseline,
            scalar_average: plan.scalar_average,
            antenna_average: plan.antenna_average,
            time_antenna: plan.time_antenna,
            scalar_antenna_time: plan.scalar_antenna_time,
            scalar_spw_time: plan.scalar_spw_time,
            scalar_intervals: plan.scalar_intervals,
            scalar_visibility: plan.scalar_visibility,
            collapse_baselines: plan.collapse_baselines,
            retain_empty_ordinate_list: plan.retain_empty_ordinate_list,
            time_baselines: plan.time_baselines,
            channel_baselines: plan.channel_baselines,
            scalar_operands: plan.scalar_operands,
            scalar_channels: plan.scalar_channels,
            antenna_channels: plan.antenna_channels,
            unbinned_antenna: plan.unbinned_antenna,
            antenna_cube_flags: plan.antenna_cube_flags,
            spw_channels: plan.spw_channels,
            time_antenna_channels: plan.time_antenna_channels,
            vector_span_models: plan.vector_span_models,
            direct_time_projection: plan.direct_time_projection,
            average_operands: plan.average_operands,
            channel_first: plan.channel_first,
            time_weight_kinds: plan.time_weight_kinds,
            channel_first_kinds: plan.channel_first_kinds,
            combined_vector_average: plan.combined_vector_average,
            model_channels_equally: plan.model_channels_equally,
            average_model_channels_equally: plan.average_model_channels_equally,
            visibility_weight_kinds: plan.visibility_weight_kinds,
            needs_observed_weights: plan.needs_observed_weights,
            needs_calibrated_weights: plan.needs_calibrated_weights,
            axis_weight_kinds: plan.axis_weight_kinds,
            additional_weight_kinds: plan.additional_weight_kinds,
            selected_flags: columns.selected_flags,
            selected_weights: columns.selected_weights,
            selected_sigmas: columns.selected_sigmas,
            selected_flag_rows: columns.selected_flag_rows,
            selected_intervals: columns.selected_intervals,
            selected_data_desc_ids: columns.selected_data_desc_ids,
            selected_field_ids: columns.selected_field_ids,
            selected_scan_numbers: columns.selected_scan_numbers,
            selected_observations: columns.selected_observations,
            selected_antenna1: columns.selected_antenna1,
            selected_antenna2: columns.selected_antenna2,
            selected_times: columns.selected_times,
            selected_uvw: columns.selected_uvw,
            derived_engine: columns.derived_engine,
            field: columns.field,
            spectral_window: columns.spectral_window,
            polarization: columns.polarization,
            data_description: columns.data_description,
            spans_scan_or_field: columns.spans_scan_or_field,
            averaged_antenna_color: columns.averaged_antenna_color,
            input_color: columns.input_color,
            scalar_spans: columns.scalar_spans,
            chan_freq: columns.chan_freq,
            requested_corr_codes: scope.requested_corr_codes,
            iteraxis: scope.iteraxis,
            iterated_ordinate_list: scope.iterated_ordinate_list,
            paged_iteration: scope.paged_iteration,
            include_row_flagged_points: scope.include_row_flagged_points,
            use_spectral_weights: scope.use_spectral_weights,
            needs_weight_spectrum: scope.needs_weight_spectrum,
            needs_sigma_spectrum: scope.needs_sigma_spectrum,
            selected_weight_spectrum: scope.selected_weight_spectrum,
            propagate_channel_weights: scope.propagate_channel_weights,
            channel_weight_mask: scope.channel_weight_mask,
            selected_sigma_spectrum: scope.selected_sigma_spectrum,
            use_shared_time_scope_midpoint: scope.use_shared_time_scope_midpoint,
            scopes: scope.scopes,
            time_reporting_frame,
            time_wavelengths: scope.time_wavelengths,
        },
        descriptions: columns.descriptions,
        state,
    })
}
