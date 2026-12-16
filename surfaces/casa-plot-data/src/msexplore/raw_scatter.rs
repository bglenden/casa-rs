// SPDX-License-Identifier: LGPL-3.0-or-later

use super::raw_scatter_run::run_raw_scatter;
use super::raw_scatter_types::*;
use super::*;

pub(super) struct RawSelection<'a> {
    pub(super) pointing: Option<&'a plotms_pointing::PointingAxes>,
    pub(super) raw_symbols: Option<RawSymbolVisibility>,
    pub(super) show_flagged: bool,
    pub(super) uv_weight: bool,
    pub(super) axes: raw_axes::Axes,
    pub(super) use_ordinate_masks: bool,
    pub(super) ordered_feed_selection: bool,
    pub(super) phase_shift: Option<plotms_phasecenter::PhaseCenterShift<'a>>,
    pub(super) channel_derived: bool,
    pub(super) needs_visibility_grid: bool,
    pub(super) channel_only_visibility: bool,
    pub(super) row_iteration: Option<MsIterationAxis>,
    pub(super) paged_iteration: bool,
    pub(super) calibrated_ordinate_list: bool,
    pub(super) ordered_axes: bool,
    pub(super) use_iterator_order: bool,
    pub(super) row_numbers: Vec<usize>,
    pub(super) buffer_starts: Vec<bool>,
    pub(super) phase_reference_rows: Vec<usize>,
    pub(super) selected_row_count: usize,
    pub(super) first_selected_row: Option<usize>,
    pub(super) uses_row_numbers: bool,
    pub(super) selection_order: Option<Vec<usize>>,
    pub(super) needs_interval: bool,
}

pub(super) struct RawColumns<'a> {
    pub(super) field: casa_ms::subtables::field::MsField<'a>,
    pub(super) spectral_window: casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    pub(super) polarization: MsPolarization<'a>,
    pub(super) data_description: MsDataDescription<'a>,
    pub(super) descriptions: std::cell::RefCell<scatter_metadata::Descriptions>,
    pub(super) requested_corr_codes: Option<Vec<i32>>,
    pub(super) row_numbers: Vec<usize>,
    pub(super) row_sampling_summary: String,
    pub(super) visibility_columns: plotms_ordinates::VisibilityColumns<'a>,
    pub(super) selected_flags: Option<SelectedArrayColumn<'a>>,
    pub(super) selected_flag_rows: Vec<bool>,
    pub(super) selected_data_desc_ids: Vec<i32>,
    pub(super) selected_field_ids: Vec<i32>,
    pub(super) selected_scan_numbers: Vec<i32>,
    pub(super) selected_antenna1: Vec<i32>,
    pub(super) selected_antenna2: Vec<i32>,
    pub(super) row_axes: Option<plotms_row_axes::RowAxes>,
    pub(super) selected_times: Vec<f64>,
    pub(super) pointing_coordinates: Option<plotms_pointing::PointingCoordinates<'a>>,
    pub(super) selected_intervals: Vec<f64>,
    pub(super) selected_uvw: Vec<[f64; 3]>,
    pub(super) derived_engine: Option<MsCalEngine>,
    pub(super) buffer_geometry_axis: Option<MsAxis>,
    pub(super) mean_antenna_position: Option<casa_core::measures::MPosition>,
    pub(super) antenna_axes: Option<plotms_row_axes::AntennaAxes>,
    pub(super) geometry_dedup_required: bool,
    pub(super) needs_weight_values: bool,
    pub(super) needs_sigma_values: bool,
}

struct RawSelectionInput<'a> {
    ms: &'a MeasurementSet,
    selection: &'a MsSelection,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
    pointing: Option<&'a plotms_pointing::PointingAxes>,
    raw_symbols: Option<RawSymbolVisibility>,
    show_flagged: bool,
    uv_weight: bool,
    axes: raw_axes::Axes,
}

pub(super) fn build_generic_visibility_scatter<'a>(
    ms: &'a MeasurementSet,
    selection: &'a MsSelection,
    spec: &'a MsPlotSpec,
    point_budget: &'a mut PointBudget,
    calibration: Option<&'a PlotMsInput<'a>>,
) -> Result<MsPlotPayload, String> {
    let pointing = calibration.and_then(|input| input.pointing);
    let raw_symbols = calibration.and_then(|input| input.raw_symbols);
    let show_flagged = raw_symbols.is_some_and(|symbols| symbols.flagged);
    let uv_weight = spec.y_axes.len() == 1 && spec.x_axis.is_uv_weight_pair(spec.y_axis());
    let axes = raw_axes::Axes::resolve(spec, calibration)?;
    let timing_enabled = VisibilityScatterTiming::enabled();
    let scatter_started = Instant::now();
    let mut checkpoint_started = Instant::now();
    let scatter_timing = VisibilityScatterTiming::default();
    if uses_extended_averaging(spec) {
        return build_generic_visibility_scatter_with_averaging(
            ms,
            selection,
            spec,
            point_budget,
            calibration,
        );
    }
    let selected = resolve_raw_selection(
        RawSelectionInput {
            ms,
            selection,
            spec,
            calibration,
            pointing,
            raw_symbols,
            show_flagged,
            uv_weight,
            axes,
        },
        timing_enabled,
        &mut checkpoint_started,
    )?;
    let columns = load_raw_columns(
        ms,
        selection,
        spec,
        point_budget,
        calibration,
        &selected,
        timing_enabled,
        &mut checkpoint_started,
    )?;
    run_raw_scatter(RawScatterInput {
        ms,
        spec,
        point_budget,
        calibration,
        timing_enabled,
        scatter_started,
        scatter_timing,
        checkpoint_started,
        selected,
        columns,
    })
}

fn resolve_raw_selection<'a>(
    input: RawSelectionInput<'a>,
    timing_enabled: bool,
    checkpoint_started: &mut Instant,
) -> Result<RawSelection<'a>, String> {
    let RawSelectionInput {
        ms,
        selection,
        spec,
        calibration,
        pointing,
        raw_symbols,
        show_flagged,
        uv_weight,
        axes,
    } = input;
    let raw_axes::Axes {
        needs_row_axes,
        array_horizontal,
        correlation_metadata_panels,
        antenna_horizontal,
        ephemeris_ordinate,
        coordinate_mask,
        metadata_pair,
    } = axes;
    let listobs_options = selection.to_summary_options();
    let row_numbers = match calibration {
        Some(calibration) => calibration.row_order.to_vec(),
        None => resolve_selected_rows_with_msselect(ms, selection, &listobs_options)?,
    };
    let first_selected_row = row_numbers.first().copied();
    let uses_row_numbers = spec.x_axis == MsAxis::Row || spec.y_axes.contains(&MsAxis::Row);
    let selection_order = uses_row_numbers.then(|| row_numbers.clone());
    let needs_interval = spec.x_axis == MsAxis::Interval || spec.y_axes.contains(&MsAxis::Interval);
    let use_ordinate_masks = spec.y_axes.len() > 2
        && calibration.is_some_and(|input| input.rows.is_none())
        && spec.iteration.iteraxis.is_none()
        && spec.averaging.avgchannel.is_none_or(|width| width <= 1)
        && plotms_columns::uses_channel_ordinate_masks(spec.x_axis, spec.y_axes.iter().copied());
    let ordered_feed_selection = selection
        .feed
        .as_deref()
        .is_some_and(|feed| !feed.is_empty())
        && spec.averaging.avgchannel.is_none_or(|width| width <= 1);
    let phase_shift = calibration
        .and_then(|input| input.phasecenter.as_ref())
        .map(|target| plotms_phasecenter::PhaseCenterShift::new(ms, target));
    let channel_derived = calibration.is_some_and(|input| {
        input.rows.is_none() && plotms_columns::uses_channel_derived(spec, input.x_data_column)
    });
    let plot_axes = || std::iter::once(spec.x_axis).chain(spec.y_axes.iter().copied());
    let needs_visibility_grid = plot_axes().any(MsAxis::is_visibility_math);
    let channel_only_visibility = needs_visibility_grid
        && calibration.is_some_and(|input| input.rows.is_none())
        && spec.averaging.avgchannel.is_some_and(|width| width > 1)
        && !uses_extended_averaging(spec);
    let iterated_ordinate_list = iterates_plotms_ordinates(spec, calibration);
    let row_iteration = spec.iteration.iteraxis.filter(|axis| axis.groups_by_row());
    let paged_iteration = iterated_ordinate_list
        || calibration.is_some_and(|input| input.rows.is_none())
            && spec.iteration.iteraxis.is_some();
    let calibrated_ordinate_list = calibration
        .is_some_and(|input| input.rows.is_some() && input.secondary_y_data_column.is_some());
    // PlotMSIndexer advances correlation fastest inside each channel.
    // A single corrected ordinate must use the same order as a list (#215).
    let calibrated_channels = spec.x_axis == MsAxis::Channel
        && spec.data_column == MsDataColumn::Corrected
        && spec.averaging.avgchannel.is_none_or(|width| width <= 1)
        && calibration.is_some_and(|input| input.rows.is_some());
    let order_visibility_series =
        iterated_ordinate_list || calibrated_ordinate_list || calibrated_channels;
    let ordered_axes = needs_row_axes
        || array_horizontal
        || antenna_horizontal
        || ephemeris_ordinate
        || coordinate_mask.is_some()
        || pointing.is_some()
        || raw_symbols.is_some()
        || paged_iteration
        || phase_shift.is_some()
        || row_iteration.is_some()
        || channel_derived
        || channel_only_visibility
        || order_visibility_series;
    let use_iterator_order = ordered_axes
        || calibration.is_some()
            && (ordered_feed_selection
                || use_ordinate_masks
                || uv_weight
                || spec.x_axis.is_interval_or_wavelength()
                || spec.y_axes.contains(&MsAxis::UvDistance)
                || spec
                    .y_axes
                    .iter()
                    .copied()
                    .any(MsAxis::is_interval_or_wavelength));
    let (row_numbers, buffer_starts, phase_reference_rows) = if use_iterator_order {
        let descriptions = selected_i32_values(ms.main_table(), "DATA_DESC_ID", &row_numbers)?;
        let ordered = casa_mstransform::selected_plotms_integration_order(
            ms,
            row_numbers.into_iter().zip(descriptions),
            false,
            phase_shift.is_some(),
        )
        .map_err(|error| error.to_string())?;
        (
            ordered.rows,
            ordered.starts_visibility_buffer,
            ordered.phase_reference_rows,
        )
    } else {
        (row_numbers, Vec::new(), Vec::new())
    };
    let selected_row_count = row_numbers.len();
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("resolve_selected_rows", checkpoint_started);
    }
    Ok(RawSelection {
        pointing,
        raw_symbols,
        show_flagged,
        uv_weight,
        axes: raw_axes::Axes {
            needs_row_axes,
            array_horizontal,
            correlation_metadata_panels,
            antenna_horizontal,
            ephemeris_ordinate,
            coordinate_mask,
            metadata_pair,
        },
        use_ordinate_masks,
        ordered_feed_selection,
        phase_shift,
        channel_derived,
        needs_visibility_grid,
        channel_only_visibility,
        row_iteration,
        paged_iteration,
        calibrated_ordinate_list,
        ordered_axes,
        use_iterator_order,
        row_numbers,
        buffer_starts,
        phase_reference_rows,
        selected_row_count,
        first_selected_row,
        uses_row_numbers,
        selection_order,
        needs_interval,
    })
}

#[allow(clippy::too_many_arguments)]
fn load_raw_columns<'a>(
    ms: &'a MeasurementSet,
    selection: &'a MsSelection,
    spec: &'a MsPlotSpec,
    point_budget: &PointBudget,
    calibration: Option<&'a PlotMsInput<'a>>,
    selected: &RawSelection<'a>,
    timing_enabled: bool,
    checkpoint_started: &mut Instant,
) -> Result<RawColumns<'a>, String> {
    let RawSelection {
        pointing,
        raw_symbols: _,
        show_flagged: _,
        uv_weight,
        axes,
        use_ordinate_masks,
        ordered_feed_selection: _,
        phase_shift,
        channel_derived: _,
        needs_visibility_grid,
        channel_only_visibility: _,
        row_iteration: _,
        paged_iteration: _,
        calibrated_ordinate_list: _,
        ordered_axes: _,
        use_iterator_order,
        row_numbers,
        buffer_starts,
        phase_reference_rows: _,
        selected_row_count,
        first_selected_row: _,
        uses_row_numbers,
        selection_order,
        needs_interval,
    } = selected;
    let axes = *axes;
    let raw_axes::Axes {
        needs_row_axes,
        array_horizontal: _,
        correlation_metadata_panels: _,
        antenna_horizontal: _,
        ephemeris_ordinate: _,
        coordinate_mask: _,
        metadata_pair,
    } = axes;
    let pointing = *pointing;
    let uv_weight = *uv_weight;
    let needs_visibility_grid = *needs_visibility_grid;
    let use_iterator_order = *use_iterator_order;
    let row_numbers = row_numbers.clone();
    let buffer_starts = buffer_starts.clone();
    let selected_row_count = *selected_row_count;
    let uses_row_numbers = *uses_row_numbers;
    let selection_order = selection_order.clone();
    let needs_interval = *needs_interval;
    let RawPlotColumnNeeds {
        needs_spectral_coordinates,
        needs_flag_grid,
        needs_weight_values,
        needs_sigma_values,
        needs_uvw_values,
    } = raw_plot_column_needs(
        spec,
        phase_shift.is_some(),
        needs_visibility_grid,
        uv_weight,
        metadata_pair,
    );
    let requested_freqframe = parse_frequency_frame(spec.transforms.freqframe.as_deref())?;
    let field = ms.field().map_err(|error| error.to_string())?;
    let spectral_window = ms.spectral_window().map_err(|error| error.to_string())?;
    if uses_row_numbers && requested_freqframe.is_some() {
        return Err("PlotMS Row coordinates with a reporting frame are pending (#1032)".into());
    }
    let polarization = ms.polarization().map_err(|error| error.to_string())?;
    let data_description = ms.data_description().map_err(|error| error.to_string())?;
    let descriptions = scatter_metadata::Descriptions::default();
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("open_metadata_subtables", checkpoint_started);
    }

    let requested_corr_codes = selection
        .correlation
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(parse_correlation_selector)
        .transpose()
        .map_err(|error| error.to_string())?;

    let row_numbers = if use_iterator_order {
        // PlotMS exports the full selected iterator with its original buffer starts.
        row_numbers
    } else {
        predecimate_visibility_rows(
            ms,
            row_numbers,
            spec,
            point_budget,
            VisibilityPredecimationContext {
                data_description: &data_description,
                spectral_window: &spectral_window,
                polarization: &polarization,
                requested_corr_codes: requested_corr_codes.as_deref(),
            },
        )?
    };
    let sampled_row_count = row_numbers.len();
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("predecimate_rows", checkpoint_started);
    }
    let row_sampling_summary = if sampled_row_count < selected_row_count {
        format!(" Sampled rows={sampled_row_count}/{selected_row_count}.")
    } else {
        String::new()
    };

    let visibility_columns =
        plotms_ordinates::VisibilityColumns::prepare(ms, spec, &row_numbers, calibration)?;
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("load_visibility_data", checkpoint_started);
    }
    let selected_flags = if needs_flag_grid {
        Some(SelectedArrayColumn::load_for_plot(
            ms.main_table(),
            "FLAG",
            &row_numbers,
            calibration,
        )?)
    } else {
        None
    };
    let selected_flag_rows = selected_bool_values(ms.main_table(), "FLAG_ROW", &row_numbers)?;
    let selected_data_desc_ids =
        selected_i32_values(ms.main_table(), "DATA_DESC_ID", &row_numbers)?;
    let selected_field_ids = selected_i32_values(ms.main_table(), "FIELD_ID", &row_numbers)?;
    let selected_scan_numbers = selected_i32_values(ms.main_table(), "SCAN_NUMBER", &row_numbers)?;
    let selected_antenna1 = selected_i32_values(ms.main_table(), "ANTENNA1", &row_numbers)?;
    let selected_antenna2 = selected_i32_values(ms.main_table(), "ANTENNA2", &row_numbers)?;
    let aux = load_raw_aux_columns(
        ms,
        spec,
        pointing,
        &row_numbers,
        &buffer_starts,
        selection_order.as_deref(),
        needs_row_axes,
        needs_interval,
        needs_uvw_values,
        phase_shift.is_some(),
        &selected_antenna1,
        &selected_antenna2,
    )?;
    let RawAuxColumns {
        row_axes,
        pointing_coordinates,
        selected_intervals,
        selected_uvw,
    } = aux;
    let selected_times = selected_f64_values(ms.main_table(), "TIME", &row_numbers)?;
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("load_aux_columns", checkpoint_started);
    }
    let raw_axes::Geometry {
        derived_engine,
        buffer_geometry_axis,
        mean_antenna_position,
        antenna_axes,
        geometry_dedup_required,
    } = prepare_raw_geometry(
        ms,
        spec,
        axes,
        field.row_count(),
        needs_spectral_coordinates && requested_freqframe.is_some(),
        *use_ordinate_masks,
    )?;
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("prepare_context", checkpoint_started);
    }
    Ok(RawColumns {
        field,
        spectral_window,
        polarization,
        data_description,
        descriptions: std::cell::RefCell::new(descriptions),
        requested_corr_codes,
        row_numbers,
        row_sampling_summary,
        visibility_columns,
        selected_flags,
        selected_flag_rows,
        selected_data_desc_ids,
        selected_field_ids,
        selected_scan_numbers,
        selected_antenna1,
        selected_antenna2,
        row_axes,
        selected_times,
        pointing_coordinates,
        selected_intervals,
        selected_uvw,
        derived_engine,
        buffer_geometry_axis,
        mean_antenna_position,
        antenna_axes,
        geometry_dedup_required,
        needs_weight_values,
        needs_sigma_values,
    })
}

#[allow(clippy::too_many_arguments)]
fn load_raw_aux_columns<'a>(
    ms: &'a MeasurementSet,
    spec: &'a MsPlotSpec,
    pointing: Option<&'a plotms_pointing::PointingAxes>,
    row_numbers: &[usize],
    buffer_starts: &[bool],
    selection_order: Option<&[usize]>,
    needs_row_axes: bool,
    needs_interval: bool,
    needs_uvw_values: bool,
    has_phase_shift: bool,
    selected_antenna1: &[i32],
    selected_antenna2: &[i32],
) -> Result<RawAuxColumns<'a>, String> {
    let row_axes = needs_row_axes
        .then(|| {
            plotms_row_axes::RowAxes::read(
                ms,
                spec,
                row_numbers,
                selection_order,
                buffer_starts,
                [selected_antenna1, selected_antenna2],
            )
        })
        .transpose()?;
    let pointing_coordinates = pointing
        .map(|axes| plotms_pointing::PointingCoordinates::read(ms, axes, selected_antenna1))
        .transpose()?;
    let selected_intervals = if needs_interval {
        let mut intervals = selected_f64_values(ms.main_table(), "INTERVAL", row_numbers)?;
        let mut first_interval = 0.0;
        for (interval, &start) in intervals.iter_mut().zip(buffer_starts) {
            if start {
                first_interval = *interval;
            }
            *interval = first_interval;
        }
        intervals
    } else {
        Vec::new()
    };
    let selected_uvw = if needs_uvw_values || has_phase_shift {
        selected_uvw_values(ms.main_table(), "UVW", row_numbers)?
    } else {
        Vec::new()
    };
    Ok(RawAuxColumns {
        row_axes,
        pointing_coordinates,
        selected_intervals,
        selected_uvw,
    })
}

fn prepare_raw_geometry(
    ms: &MeasurementSet,
    spec: &MsPlotSpec,
    axes: raw_axes::Axes,
    field_count: usize,
    frequency_conversion: bool,
    use_ordinate_masks: bool,
) -> Result<raw_axes::Geometry, String> {
    axes.geometry(
        ms,
        spec,
        field_count,
        frequency_conversion,
        use_ordinate_masks,
    )
}

fn raw_plot_column_needs(
    spec: &MsPlotSpec,
    has_phase_shift: bool,
    needs_visibility_grid: bool,
    uv_weight: bool,
    metadata_pair: Option<plotms_ordinates::PointDimensions>,
) -> RawPlotColumnNeeds {
    let plot_axes = || std::iter::once(spec.x_axis).chain(spec.y_axes.iter().copied());
    let needs_spectral_coordinates = (has_phase_shift && spec.transforms.freqframe.is_some())
        || plot_axes().any(MsAxis::uses_spectral_coordinates);
    let needs_flag_grid = needs_visibility_grid
        || uv_weight
        || metadata_pair.is_some()
        || spec.x_axis == MsAxis::Flag
        || spec.y_axes.iter().any(|axis| {
            matches!(
                axis,
                MsAxis::Flag | MsAxis::WeightSpectrum | MsAxis::SigmaSpectrum
            )
        });
    let needs_weight_values = plot_axes().any(|axis| {
        matches!(
            axis,
            MsAxis::Weight | MsAxis::WeightSpectrum | MsAxis::WeightedAmplitude
        )
    });
    let needs_sigma_values =
        plot_axes().any(|axis| matches!(axis, MsAxis::Sigma | MsAxis::SigmaSpectrum));
    let needs_uvw_values = plot_axes().any(MsAxis::uses_uvw);
    RawPlotColumnNeeds {
        needs_spectral_coordinates,
        needs_flag_grid,
        needs_weight_values,
        needs_sigma_values,
        needs_uvw_values,
    }
}
