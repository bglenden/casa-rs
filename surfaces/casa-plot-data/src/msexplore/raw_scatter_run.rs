// SPDX-License-Identifier: LGPL-3.0-or-later

use super::raw_scatter_types::*;
use super::*;

pub(super) fn run_raw_scatter<'a>(input: RawScatterInput<'a>) -> Result<MsPlotPayload, String> {
    let RawScatterInput {
        ms,
        spec,
        point_budget,
        calibration,
        timing_enabled,
        scatter_started,
        scatter_timing,
        mut checkpoint_started,
        mut selected,
        columns,
    } = input;
    let phase_shift = selected.phase_shift.take();
    let weights = load_raw_weight_columns(
        ms,
        spec,
        calibration,
        &selected,
        &columns,
        timing_enabled,
        &mut checkpoint_started,
    )?;
    let phase_shift_ref = None::<&plotms_phasecenter::PhaseCenterShift<'_>>;
    let _ = phase_shift_ref;
    let plot_axes = || std::iter::once(spec.x_axis).chain(spec.y_axes.iter().copied());
    let needs_spectral_coordinates = (phase_shift.is_some() && spec.transforms.freqframe.is_some())
        || plot_axes().any(MsAxis::uses_spectral_coordinates);
    let chan_freq = if needs_spectral_coordinates {
        Some(ChanFreqColumn::new(columns.spectral_window.table()))
    } else {
        None
    };
    let config = RawScatterConfig {
        ms,
        spec,
        calibration,
        timing_enabled,
        scatter_started,
        selected: &selected,
        columns: &columns,
        weights: &weights,
        chan_freq: chan_freq.as_ref(),
    };
    let metadata_pair = config.selected.axes.metadata_pair;
    let mut state = RawScatterState {
        visibility_grids: Vec::new(),
        bin_buffers: config.columns.visibility_columns.buffers(),
        ordinate_points: (config.selected.use_ordinate_masks || metadata_pair.is_some())
            .then(plotms_ordinates::CollapsedPointMask::default),
        projected_flags: Vec::new(),
        buffer_geometry_value: None,
        ephemeris: plotms_row_axes::BufferEphemeris::default(),
        phase_reference_time: 0.0,
        buffer_start: 0,
        contributing_points: 0,
        geometry_samples_seen: std::collections::BTreeSet::new(),
        pointing_values: Vec::new(),
        phase_shift,
        scatter_timing,
        point_budget,
    };
    let mut panels = RawScatterPanels {
        panels: RawPanels::default(),
        contributing_rows: 0,
    };
    let mut selected_channel_bins = HashMap::new();
    let ordinary_rows = if config.selected.axes.antenna_horizontal {
        0
    } else {
        config.columns.row_numbers.len()
    };
    let antenna_visits = config
        .columns
        .antenna_axes
        .as_ref()
        .map(|axes| axes.visits(&config.selected.buffer_starts));
    let visits = antenna_visits
        .into_iter()
        .flatten()
        .chain((0..ordinary_rows).map(|row_slot| (row_slot, None)));
    for (visit_index, (row_slot, antenna_visit)) in visits.enumerate() {
        visit_raw_row(
            &config,
            &mut state,
            &mut panels,
            &mut selected_channel_bins,
            visit_index,
            row_slot,
            antenna_visit,
        )?;
    }
    finish_raw_scatter(&config, state, panels, &mut checkpoint_started)
}

fn load_raw_weight_columns<'a>(
    ms: &'a MeasurementSet,
    spec: &'a MsPlotSpec,
    calibration: Option<&'a PlotMsInput<'a>>,
    selected: &RawSelection<'a>,
    columns: &RawColumns<'a>,
    timing_enabled: bool,
    checkpoint_started: &mut Instant,
) -> Result<RawWeightColumns<'a>, String> {
    let RawSelection {
        channel_derived,
        needs_visibility_grid,
        channel_only_visibility,
        calibrated_ordinate_list,
        first_selected_row,
        ..
    } = selected;
    let channel_derived = *channel_derived;
    let needs_visibility_grid = *needs_visibility_grid;
    let channel_only_visibility = *channel_only_visibility;
    let calibrated_ordinate_list = *calibrated_ordinate_list;
    let first_selected_row = *first_selected_row;
    let row_numbers = &columns.row_numbers;
    let needs_weight_values = columns.needs_weight_values;
    let needs_sigma_values = columns.needs_sigma_values;
    let use_spectral_weights = calibration.is_some()
        && needs_visibility_grid
        && spec.averaging.avgchannel.is_some_and(|width| width > 1);
    let project_plotms_columns = calibration
        .is_some_and(|input| input.rows.is_none() || input.secondary_y_data_column.is_some());
    let statistics_kinds = calibration
        .filter(|_| {
            project_plotms_columns
                && use_spectral_weights
                && (needs_weight_values || needs_sigma_values)
        })
        .map(|input| plotms_columns::weight_kinds(ms, spec, input));
    // PlotMS applies scalar averaging only with the extended averaging path.
    let scalar_average = spec.averaging.scalar && !project_plotms_columns;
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
        selected_plot_weight_spectrum(ms, row_numbers, calibration)?
    } else {
        None
    };
    // CASA checks the first row of the selected table before sorting its iterator.
    let spectrum_probe_slot = if channel_derived || channel_only_visibility {
        row_numbers
            .iter()
            .position(|&row| Some(row) == first_selected_row)
    } else {
        Some(0)
    };
    // The transform chooses the channel kernel from the stored spectrum even
    // when calibration supplies separate transient weights for that kernel.
    let stored_spectrum = if calibrated_ordinate_list && use_spectral_weights {
        first_selected_row
            .filter(|_| WeightSpectrumColumn::new(ms.main_table()).is_ok())
            .map(|row| ms.main_table().is_cell_defined(row, "WEIGHT_SPECTRUM"))
            .transpose()
            .map_err(|error| error.to_string())?
            .unwrap_or(false)
    } else {
        selected_weight_spectrum
            .as_ref()
            .zip(spectrum_probe_slot)
            .and_then(|(column, slot)| column.find(slot))
            .is_some()
    };
    let channel_weight_kinds = calibration
        .filter(|_| project_plotms_columns && use_spectral_weights && stored_spectrum)
        .map(|input| {
            statistics_kinds.unwrap_or_else(|| plotms_columns::weight_kinds(ms, spec, input))
        });
    let additional_ordinates = calibration.map_or(&[][..], |input| input.additional_ordinates);
    let channel_uses_weight = |kind| {
        channel_weight_kinds
            .is_some_and(|kinds| kinds.uses_for_ordinates(kind, additional_ordinates))
    };
    let statistics_use = |kind| {
        statistics_kinds.is_some_and(|kinds| kinds.row_weight == kind || kinds.row_sigma == kind)
    };
    let needs_observed_weights =
        channel_uses_weight(WeightKind::Observed) || statistics_use(WeightKind::Observed);
    let needs_calibrated_weights =
        channel_uses_weight(WeightKind::Calibrated) || statistics_use(WeightKind::Calibrated);
    let selected_weights = if needs_weight_values || needs_calibrated_weights {
        Some(SelectedArrayColumn::load_for_plot(
            ms.main_table(),
            "WEIGHT",
            row_numbers,
            calibration,
        )?)
    } else {
        None
    };
    let selected_sigmas = if needs_sigma_values || needs_observed_weights {
        Some(SelectedArrayColumn::load(
            ms.main_table(),
            "SIGMA",
            row_numbers,
        )?)
    } else {
        None
    };
    let selected_sigma_spectrum = if needs_sigma_spectrum || needs_observed_weights {
        SigmaSpectrumColumn::new(ms.main_table())
            .ok()
            .map(|_| SelectedArrayColumn::load(ms.main_table(), "SIGMA_SPECTRUM", row_numbers))
            .transpose()?
    } else {
        None
    };
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("load_optional_spectra", checkpoint_started);
    }
    Ok(RawWeightColumns {
        use_spectral_weights,
        project_plotms_columns,
        statistics_kinds,
        scalar_average,
        needs_weight_spectrum,
        needs_sigma_spectrum,
        selected_weight_spectrum,
        channel_weight_kinds,
        needs_observed_weights,
        needs_calibrated_weights,
        selected_weights,
        selected_sigmas,
        selected_sigma_spectrum,
    })
}

fn visit_raw_row<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: &mut RawScatterState<'a>,
    panels: &mut RawScatterPanels,
    selected_channel_bins: &mut HashMap<(i32, usize), Vec<ChannelBin>>,
    visit_index: usize,
    row_slot: usize,
    antenna_visit: Option<plotms_row_axes::AntennaVisit>,
) -> Result<(), String> {
    let RawScatterConfig {
        ms,
        spec,
        calibration,
        timing_enabled,
        selected,
        columns,
        weights,
        ..
    } = config;
    let use_iterator_order = selected.use_iterator_order;
    let buffer_starts = &selected.buffer_starts;
    let phase_reference_rows = &selected.phase_reference_rows;
    let row_numbers = &columns.row_numbers;
    let selected_times = &columns.selected_times;
    let selected_flag_rows = &columns.selected_flag_rows;
    let selected_data_desc_ids = &columns.selected_data_desc_ids;
    let selected_field_ids = &columns.selected_field_ids;
    let selected_uvw = &columns.selected_uvw;
    let data_description = &columns.data_description;
    let descriptions = &columns.descriptions;
    let polarization = &columns.polarization;
    let visibility_columns = &columns.visibility_columns;
    let spectral_window = &columns.spectral_window;
    let include_row_flagged_points =
        spec.x_axis.uses_flag_rows() || spec.y_axes.iter().copied().any(MsAxis::uses_flag_rows);
    let statistics_kinds = weights.statistics_kinds;
    let project_plotms_columns = weights.project_plotms_columns;
    let use_spectral_weights = weights.use_spectral_weights;
    let channel_weight_kinds = weights.channel_weight_kinds;
    let needs_weight_spectrum = weights.needs_weight_spectrum;
    let needs_calibrated_weights = weights.needs_calibrated_weights;
    let needs_sigma_spectrum = weights.needs_sigma_spectrum;
    let needs_observed_weights = weights.needs_observed_weights;
    let selected_weights = &weights.selected_weights;
    let selected_sigmas = &weights.selected_sigmas;
    let selected_sigma_spectrum = &weights.selected_sigma_spectrum;
    let selected_weight_spectrum = &weights.selected_weight_spectrum;
    let additional_ordinates = calibration.map_or(&[][..], |input| input.additional_ordinates);
    let RawScatterState {
        visibility_grids,
        buffer_start,
        phase_reference_time,
        ordinate_points,
        scatter_timing,
        phase_shift,
        ..
    } = state;
    let phase_shift = &mut *phase_shift;
    if buffer_starts.get(row_slot) == Some(&true) {
        *buffer_start = row_slot;
    }
    // The visibility iterator uses the first selected epoch of a chunk
    // for a polynomial FIELD direction throughout that chunk.
    if phase_reference_rows.get(row_slot) == row_numbers.get(row_slot) {
        *phase_reference_time = selected_times[row_slot];
    }
    if let Some(mask) = &mut *ordinate_points {
        mask.begin_row(row_slot, buffer_starts[row_slot]);
    }
    let flag_row_value = selected_flag_rows[row_slot];
    // PlotMS iterator coordinates and channel averages use the cube mask.
    if flag_row_value
        && !include_row_flagged_points
        && !use_iterator_order
        && statistics_kinds.is_none()
    {
        return Ok(());
    }

    let ddid = selected_data_desc_ids[row_slot];
    if ddid < 0 || (ddid as usize) >= data_description.row_count() {
        return Ok(());
    }
    let ddid = ddid as usize;
    let spw_id = descriptions.borrow_mut().window(data_description, ddid)?;
    let corr_types = descriptions
        .borrow_mut()
        .correlations(data_description, polarization, ddid)?
        .to_vec();

    let row_grid_started = timing_enabled.then(Instant::now);
    visibility_columns.read_row(row_slot, project_plotms_columns, visibility_grids)?;
    if let Some(started) = row_grid_started {
        scatter_timing.row_grid += started.elapsed();
    }
    let expected_corr_count = corr_types.len();
    let spw_row = usize::try_from(spw_id)
        .map_err(|_| format!("invalid DATA_DESCRIPTION SPECTRAL_WINDOW_ID {spw_id}"))?;
    let expected_chan_count = spectral_window
        .num_chan(spw_row)
        .map_err(|error| error.to_string())
        .and_then(|count| {
            usize::try_from(count).map_err(|_| format!("invalid SPECTRAL_WINDOW NUM_CHAN {count}"))
        })?;
    let (corr_count, chan_count) = visibility_grids
        .first()
        .map(|grid| (grid.corr_count, grid.chan_count))
        .unwrap_or((expected_corr_count, expected_chan_count));
    let field_id_value = selected_field_ids[row_slot];
    let row_uvw_value = if let Some(shift) = phase_shift.as_mut() {
        shift.apply(
            ms,
            field_id_value,
            spw_row,
            *phase_reference_time,
            selected_uvw[row_slot],
            visibility_grids,
        )?
    } else {
        selected_uvw.get(row_slot).copied().unwrap_or([0.0; 3])
    };
    let row_arrays_started = timing_enabled.then(Instant::now);
    let weight_values = selected_weights
        .as_ref()
        .map(|column| float_axis_values(&*column.get(row_slot)?, corr_count, "WEIGHT"))
        .transpose()?
        .unwrap_or_else(|| vec![0.0; corr_count]);
    let sigma_values = selected_sigmas
        .as_ref()
        .map(|column| float_axis_values(&*column.get(row_slot)?, corr_count, "SIGMA"))
        .transpose()?
        .unwrap_or_else(|| vec![0.0; corr_count]);
    let weight_spectrum_cell = match selected_weight_spectrum {
        Some(column) if project_plotms_columns => column.find(row_slot),
        Some(column) => Some(column.get(row_slot)?),
        None => None,
    };
    let weight_spectrum_grid = weight_spectrum_cell
        .map(|cell| float_grid_from_array(&cell, "WEIGHT_SPECTRUM"))
        .transpose()?
        .or_else(|| {
            (needs_weight_spectrum || needs_calibrated_weights)
                .then(|| scalar_values_to_grid(&weight_values, chan_count))
        });
    let sigma_spectrum_cell = match selected_sigma_spectrum {
        Some(column) if calibration.is_none() => Some(column.get(row_slot)?),
        Some(column) => column.find(row_slot),
        None => None,
    };
    let sigma_spectrum_grid = sigma_spectrum_cell
        .map(|cell| float_grid_from_array(&cell, "SIGMA_SPECTRUM"))
        .transpose()?
        .or_else(|| {
            (needs_sigma_spectrum || needs_observed_weights)
                .then(|| scalar_values_to_grid(&sigma_values, chan_count))
        });
    let observed_weights = sigma_spectrum_grid
        .as_ref()
        .filter(|_| needs_observed_weights)
        .map(plotms_columns::inverse_variance);
    let _ = (
        channel_weight_kinds,
        use_spectral_weights,
        additional_ordinates,
    );
    for (column_name, grid) in [
        ("WEIGHT_SPECTRUM", weight_spectrum_grid.as_ref()),
        ("SIGMA_SPECTRUM", sigma_spectrum_grid.as_ref()),
    ] {
        if let Some(grid) = grid
            && (grid.corr_count != corr_count || grid.chan_count != chan_count)
        {
            return Err(format!(
                "{column_name} shape [{}, {}] does not match data shape [{corr_count}, {chan_count}]",
                grid.corr_count, grid.chan_count
            ));
        }
    }
    if let Some(started) = row_arrays_started {
        scatter_timing.row_arrays += started.elapsed();
    }
    let visit = RawVisit {
        visit_index,
        row_slot,
        antenna_visit,
        flag_row_value,
        spw_id,
        corr_types,
        corr_count,
        chan_count,
        field_id_value,
        row_uvw_value,
        weight_values,
        sigma_values,
        weight_spectrum_grid,
        sigma_spectrum_grid,
        observed_weights,
    };
    if let Some(row) = build_raw_row(config, state, selected_channel_bins, visit)? {
        visit_row_correlations(config, state, panels, &row)?;
    }
    Ok(())
}

fn build_raw_row<'a, 's, 'k>(
    config: &'s RawScatterConfig<'a, 's>,
    state: &mut RawScatterState<'a>,
    selected_channel_bins: &'k mut HashMap<(i32, usize), Vec<ChannelBin>>,
    visit: RawVisit,
) -> Result<Option<RawRow<'s, 'k>>, String> {
    let RawScatterConfig {
        ms: _,
        spec,
        calibration,
        selected,
        columns,
        weights,
        chan_freq,
        ..
    } = config;
    let metadata_pair = selected.axes.metadata_pair;
    let antenna_horizontal = selected.axes.antenna_horizontal;
    let use_ordinate_masks = selected.use_ordinate_masks;
    let show_flagged = selected.show_flagged;
    let requested_corr_codes = columns.requested_corr_codes.as_deref();
    let selected_flags = &columns.selected_flags;
    let selected_scan_numbers = &columns.selected_scan_numbers;
    let selected_antenna1 = &columns.selected_antenna1;
    let selected_times = &columns.selected_times;
    let selected_intervals = &columns.selected_intervals;
    let pointing_coordinates = &columns.pointing_coordinates;
    let derived_engine = &columns.derived_engine;
    let buffer_geometry_axis = columns.buffer_geometry_axis;
    let mean_antenna_position = &columns.mean_antenna_position;
    let antenna_axes = &columns.antenna_axes;
    let selected_field_ids = &columns.selected_field_ids;
    let buffer_starts = &selected.buffer_starts;
    let row_slot = visit.row_slot;
    let antenna_visit = visit.antenna_visit;
    let corr_count = visit.corr_count;
    let chan_count = visit.chan_count;
    let corr_types = &visit.corr_types;
    let spw_id = visit.spw_id;
    let field_id_value = visit.field_id_value;
    let row_uvw_value = visit.row_uvw_value;
    let iteraxis = spec.iteration.iteraxis;
    let RawScatterState {
        ordinate_points: _,
        projected_flags,
        buffer_geometry_value,
        ephemeris,
        pointing_values,
        ..
    } = state;
    let selected_correlations =
        select_correlation_slots(corr_count, corr_types, requested_corr_codes);
    if selected_correlations.is_empty() {
        return Ok(None);
    }
    let correlation_required = metadata_pair.is_some()
        || antenna_horizontal
        || spec.x_axis.uses_correlation_slots()
        || spec
            .y_axes
            .iter()
            .copied()
            .any(MsAxis::uses_correlation_slots)
        || matches!(spec.color_by, MsColorAxis::Correlation)
        || matches!(iteraxis, Some(MsIterationAxis::Correlation));
    let selected_correlations = if correlation_required {
        selected_correlations
    } else {
        vec![selected_correlations[0].clone()]
    };

    let channel_bins = if metadata_pair.is_some()
        && calibration.is_none_or(|input| !input.channels.contains_key(&spw_id))
    {
        Cow::Owned(channel_bins(chan_count, None)?)
    } else {
        plot_channel_bins_for_window(
            chan_count,
            spec,
            spw_id,
            *calibration,
            selected_channel_bins,
        )?
    };
    if show_flagged
        && let Some(dimensions) = metadata_pair
        && (dimensions.baseline || buffer_starts[row_slot])
    {
        let next_row = row_slot + 1;
        let end = if dimensions.baseline {
            next_row
        } else {
            buffer_starts[next_row..]
                .iter()
                .position(|&start| start)
                .map_or(buffer_starts.len(), |offset| next_row + offset)
        };
        let column = selected_flags.as_ref().expect("metadata plots load flags");
        let flags =
            (row_slot..end).map(|slot| visibility_flags(column, slot, [corr_count, chan_count]));
        plotms_ordinates::metadata_symbol_flags(
            projected_flags,
            dimensions,
            flags,
            &channel_bins,
            &selected_correlations,
        )?;
    }

    let scan_number_value = selected_scan_numbers[row_slot];
    let flag_plane = selected_flags
        .as_ref()
        .map(|column| visibility_flags(column, row_slot, [corr_count, chan_count]))
        .transpose()?;
    let antenna1_value = selected_antenna1[row_slot];
    let row_time_value = selected_times[row_slot];
    if let Some(coordinates) = pointing_coordinates {
        coordinates.values(antenna1_value, row_time_value, pointing_values)?;
    }
    let row_coordinates = RowCoordinates {
        time: row_time_value,
        interval: selected_intervals.get(row_slot).copied(),
        uvw: row_uvw_value,
        observatory_geometry: use_ordinate_masks,
    };
    let ephemeris_ordinate = selected.axes.ephemeris_ordinate;
    if (buffer_geometry_axis.is_some() || ephemeris_ordinate) && buffer_starts[row_slot] {
        if let Some(axis) = buffer_geometry_axis {
            *buffer_geometry_value = Some(plotms_row_axes::array_horizontal_value(
                derived_engine.as_ref().expect("buffer geometry engine"),
                axis,
                row_time_value,
                field_id_value,
                mean_antenna_position.clone().expect("array mean position"),
            )?);
        }
        if ephemeris_ordinate {
            *ephemeris = plotms_row_axes::BufferEphemeris::read(
                derived_engine.as_ref().expect("ephemeris engine"),
                &spec.y_axes,
                row_time_value,
                field_id_value,
            )?;
        }
    }
    let antenna_geometry = antenna_axes
        .as_ref()
        .zip(antenna_visit)
        .map(|(axes, visit)| {
            axes.value(
                derived_engine
                    .as_ref()
                    .expect("antenna horizontal geometry engine"),
                visit.antenna,
                selected_times[visit.buffer_start],
                selected_field_ids[visit.buffer_start],
                spw_id,
            )
        })
        .transpose()?;
    let spectral_context = resolve_spectral_context(
        spec,
        spw_id,
        chan_count,
        (field_id_value, row_time_value),
        *chan_freq,
        derived_engine.as_ref(),
        calibration.and_then(|_| channel_bins.get(channel_bins.len() / 2)),
    )?;
    let _ = weights;
    Ok(Some(RawRow {
        visit,
        selected_correlations,
        channel_bins,
        flag_plane,
        scan_number_value,
        antenna1_value,
        row_time_value,
        row_coordinates,
        antenna_geometry,
        spectral_context,
    }))
}

fn raw_group(
    config: &RawScatterConfig<'_, '_>,
    row: &RawRow<'_, '_>,
    slot: usize,
    correlation: Option<&str>,
    channel: Option<usize>,
) -> (String, String) {
    let columns = config.columns;
    visibility_group(
        config.spec.color_by,
        row.visit.field_id_value,
        &columns.field,
        row.visit.spw_id,
        &columns.spectral_window,
        row.scan_number_value,
        columns.selected_antenna1[slot],
        columns.selected_antenna2[slot],
        correlation,
        channel,
    )
}

fn visit_row_correlations<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: &mut RawScatterState<'a>,
    panels: &mut RawScatterPanels,
    row: &RawRow<'_, '_>,
) -> Result<(), String> {
    let RawScatterConfig {
        spec,
        timing_enabled,
        columns,
        weights,
        ..
    } = config;
    let timing_enabled = *timing_enabled;
    let show_flagged = config.selected.show_flagged;
    let flag_row_value = row.visit.flag_row_value;
    let row_slot = row.visit.row_slot;
    let visit_index = row.visit.visit_index;
    let antenna_visit = row.visit.antenna_visit;
    let field_id_value = row.visit.field_id_value;
    let spw_id = row.visit.spw_id;
    let scan_number_value = row.scan_number_value;
    let selected_correlations = &row.selected_correlations;
    let channel_bins = &row.channel_bins;
    let flags = row.flag_plane.as_ref().map(|plane| plane.view());
    let weight_values = &row.visit.weight_values;
    let sigma_values = &row.visit.sigma_values;
    let weight_spectrum_grid = &row.visit.weight_spectrum_grid;
    let observed_weights = &row.visit.observed_weights;
    let statistics_kinds = weights.statistics_kinds;
    let channel_weight_kinds = weights.channel_weight_kinds;
    let use_spectral_weights = weights.use_spectral_weights;
    let project_plotms_columns = weights.project_plotms_columns;
    let additional_ordinates = config
        .calibration
        .map_or(&[][..], |input| input.additional_ordinates);
    let statistic_grid = |kind| match kind {
        WeightKind::Observed => observed_weights.as_ref(),
        WeightKind::Calibrated => weight_spectrum_grid.as_ref(),
        WeightKind::Unit => None,
    };
    let weight_grid = |kind| match kind {
        WeightKind::Calibrated
            if !use_spectral_weights
                || (project_plotms_columns && channel_weight_kinds.is_none()) =>
        {
            None
        }
        _ => statistic_grid(kind),
    };
    let axis_weights = channel_weight_kinds
        .map_or([WeightKind::Calibrated; 3], |kinds| kinds.axes)
        .map(weight_grid);
    let additional_weights = additional_ordinates.iter().map(|&(_, column)| {
        channel_weight_kinds.and_then(|kinds| weight_grid(kinds.for_column(column)))
    });
    let column_weights = columns
        .visibility_columns
        .column_weights(axis_weights.into_iter().chain(additional_weights));
    let model_weights = channel_weight_kinds
        .and_then(|kinds| kinds.model)
        .and_then(weight_grid);
    let primary_weight_grid = channel_weight_kinds.and_then(|kinds| weight_grid(kinds.primary));

    let mut row_contributed = false;
    let mut row_panels = std::collections::BTreeSet::<String>::new();
    let correlation_visits = if config.selected.axes.antenna_horizontal {
        1
    } else {
        selected_correlations.len()
    };
    let RawScatterPanels {
        panels,
        contributing_rows,
    } = panels;
    for (correlation_slot, (corr_index, corr_label)) in selected_correlations[..correlation_visits]
        .iter()
        .enumerate()
    {
        let grouping_started = timing_enabled.then(Instant::now);
        let statistics = statistics_kinds.map(|kinds| {
            plotms_columns::ChannelStatistics::from_bins(
                *corr_index,
                channel_bins,
                flags.as_ref().expect("channel statistics load flags"),
                statistic_grid(kinds.row_weight),
                statistic_grid(kinds.row_sigma),
            )
        });
        let row_weight = statistics
            .as_ref()
            .map_or(weight_values[*corr_index], |statistics| statistics.weight);
        let row_sigma = statistics
            .as_ref()
            .map_or(sigma_values[*corr_index], |statistics| statistics.sigma);
        let (group_key, group_label) = raw_group(config, row, row_slot, Some(corr_label), None);
        let (panel_key, panel_label, iteration_rank) = iteration_group(
            spec.iteration.iteraxis,
            field_id_value,
            &columns.field,
            spw_id,
            &columns.spectral_window,
            scan_number_value,
            Some((
                corr_label,
                row.visit
                    .corr_types
                    .get(*corr_index)
                    .copied()
                    .unwrap_or_default(),
            )),
        );
        let panel = panels.panel(&panel_key, panel_label, iteration_rank);
        let initial_points = panel.contributing_points;
        let series_identity = spec
            .y_axes
            .iter()
            .copied()
            .enumerate()
            .map(|(y_index, y_axis)| {
                let (series_key, series_label, color_group) = columns
                    .visibility_columns
                    .series_identity(spec, y_index, &group_key, &group_label);
                (y_index, y_axis, series_key, series_label, color_group)
            })
            .collect::<Vec<_>>();
        if let Some(started) = grouping_started {
            state.scatter_timing.grouping += started.elapsed();
        }
        let correlation = RawCorrelation {
            correlation_slot,
            corr_index: *corr_index,
            corr_label: corr_label.as_str(),
            statistics,
            row_weight,
            row_sigma,
            panel_key: &panel_key,
            series_identity: &series_identity,
            column_weights: &column_weights,
            model_weights,
            primary_weight_grid,
        };
        row_contributed |= visit_correlation(
            config,
            state,
            row,
            panel,
            &correlation,
            flags,
            timing_enabled,
        )?;
        if panel.contributing_points > initial_points {
            row_panels.insert(panel_key);
        }
        let _ = (show_flagged, flag_row_value, visit_index, antenna_visit);
    }
    if antenna_visit.is_none_or(|visit| visit.first_for_row) {
        panels.count_row(row_panels);
        if row_contributed {
            *contributing_rows += 1;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn visit_correlation<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: &mut RawScatterState<'a>,
    row: &RawRow<'_, '_>,
    panel: &mut ScatterPanelAccumulator,
    correlation: &RawCorrelation<'_>,
    flags: Option<ndarray::ArrayView2<'_, bool>>,
    timing_enabled: bool,
) -> Result<bool, String> {
    let weights = config.weights;
    let column_weights = correlation.column_weights;
    let model_weights = correlation.model_weights;
    let primary_weight_grid = correlation.primary_weight_grid;
    let statistics = &correlation.statistics;
    let corr_index = correlation.corr_index;
    let channel_bins = &row.channel_bins;
    let channel_weight_kinds = weights.channel_weight_kinds;
    let show_flagged = config.selected.show_flagged;
    let raw_symbols = config.selected.raw_symbols;
    let uv_weight = config.selected.uv_weight;
    let metadata_pair = config.selected.axes.metadata_pair;
    let channel_derived = config.selected.channel_derived;
    let mut flag_samples = Vec::<bool>::new();
    let mut weight_spectrum_samples = Vec::<f64>::new();
    let mut sigma_spectrum_samples = Vec::<f64>::new();
    let mut row_contributed = false;
    for (bin_index, bin) in channel_bins.iter().enumerate() {
        if let Some(flags) = flags.as_ref() {
            collect_bin_flags_into(flags, corr_index, bin, &mut flag_samples);
        } else {
            flag_samples.clear();
        }
        let fully_flagged = || flag_samples.iter().all(|flag| *flag);
        let transformed_channel_weights = channel_weight_kinds.is_some() && bin.averaged;
        let zero_primary_weight = transformed_channel_weights
            && primary_weight_grid
                .zip(flags.as_ref())
                .is_some_and(|(weights, flags)| {
                    !plotms_columns::bin_has_weight(weights, corr_index, bin, flags)
                });
        let displayed_flagged = show_flagged
            && if let Some(dimensions) = metadata_pair.filter(|_| !state.projected_flags.is_empty())
            {
                state.projected_flags[if dimensions.channel { bin.ordinal } else { 0 }]
            } else {
                fully_flagged() || zero_primary_weight
            };
        if !displayed_flagged
            && (zero_primary_weight
                || (uv_weight && fully_flagged())
                || raw_symbols.is_some_and(|symbols| !symbols.unflagged))
        {
            continue;
        }
        let bin_collect_started = timing_enabled.then(Instant::now);
        for (index, (grid, buffer)) in state
            .visibility_grids
            .iter()
            .zip(&mut state.bin_buffers)
            .enumerate()
        {
            let flags = flags.as_ref().expect("visibility data loads flags");
            let weights = column_weights.get(index).copied().flatten();
            if bin.averaged && (channel_derived || displayed_flagged) {
                buffer.collect_channel_average(
                    grid,
                    flags,
                    [weights, model_weights],
                    corr_index,
                    bin,
                    displayed_flagged && fully_flagged(),
                );
            } else {
                let mask = if displayed_flagged {
                    plotms_ordinates::BinSampleMask::IncludeFlagged
                } else {
                    plotms_ordinates::BinSampleMask::Clear
                };
                buffer.collect(grid, flags, weights, corr_index, bin, mask);
            }
        }
        if let Some(statistics) = statistics {
            weight_spectrum_samples.clear();
            sigma_spectrum_samples.clear();
            if let Some((weight, sigma)) = statistics.spectrum(bin_index) {
                weight_spectrum_samples.push(weight);
                sigma_spectrum_samples.push(sigma);
            }
        } else {
            for (grid, samples) in [
                (
                    &row.visit.weight_spectrum_grid,
                    &mut weight_spectrum_samples,
                ),
                (&row.visit.sigma_spectrum_grid, &mut sigma_spectrum_samples),
            ] {
                if let Some(grid) = grid {
                    let flags = flags.as_ref().expect("spectrum loads matching flag grid");
                    collect_bin_float_samples_into(grid, flags, corr_index, bin, samples);
                } else {
                    samples.clear();
                }
            }
        }
        if let Some(started) = bin_collect_started {
            state.scatter_timing.bin_collect += started.elapsed();
        }
        let evaluation = RawBinEvaluation {
            bin,
            flag_samples: &flag_samples,
            weight_spectrum_samples: &weight_spectrum_samples,
            sigma_spectrum_samples: &sigma_spectrum_samples,
            displayed_flagged,
            transformed_channel_weights,
        };
        let contributed = emit_raw_bin_points(
            config,
            state,
            row,
            panel,
            correlation,
            &evaluation,
            timing_enabled,
        )?;
        row_contributed |= contributed;
    }
    Ok(row_contributed)
}

#[allow(clippy::too_many_arguments)]
fn raw_axis_value(
    config: &RawScatterConfig<'_, '_>,
    row: &RawRow<'_, '_>,
    correlation: &RawCorrelation<'_>,
    evaluation: &RawBinEvaluation<'_>,
    ephemeris: &plotms_row_axes::BufferEphemeris,
    buffer_geometry_value: Option<f64>,
    pointing_values: &[[Option<f64>; 2]],
    visibility_grids: &[ComplexGrid],
    bin_buffers: &[plotms_ordinates::BinBuffer],
    axis_slot: usize,
    axis: MsAxis,
) -> Result<Option<f64>, String> {
    let spec = config.spec;
    let columns = config.columns;
    let weights = config.weights;
    let selected = config.selected;
    let antenna_horizontal = selected.axes.antenna_horizontal;
    let buffer_geometry_axis = columns.buffer_geometry_axis;
    let derived_engine = &columns.derived_engine;
    let row_axes = &columns.row_axes;
    let visibility_columns = &columns.visibility_columns;
    let bin = evaluation.bin;
    if antenna_horizontal && axis == spec.y_axis() {
        return Ok(row.antenna_geometry);
    }
    if let Some(value) = ephemeris
        .get(axis)
        .or_else(|| buffer_geometry_value.filter(|_| buffer_geometry_axis == Some(axis)))
    {
        return Ok(Some(value));
    }
    if let Some(values) = pointing_values.get(axis_slot.saturating_sub(1))
        && let Some(value) = values[axis_slot.min(1)]
    {
        return Ok(Some(value));
    }
    if let Some(axes) = row_axes
        && let Some(value) = axes.value(axis, row.visit.row_slot)
    {
        return Ok(Some(value));
    }
    let visibility = visibility_columns.samples(
        axis_slot,
        visibility_grids,
        bin_buffers,
        evaluation.transformed_channel_weights,
    );
    compute_axis_value(
        axis,
        visibility,
        evaluation.flag_samples,
        evaluation.weight_spectrum_samples,
        evaluation.sigma_spectrum_samples,
        row.visit.flag_row_value,
        correlation.row_weight,
        correlation.row_sigma,
        row.visit.field_id_value,
        row.antenna1_value,
        weights.scalar_average,
        bin,
        row.spectral_context.as_ref(),
        row.row_coordinates,
        derived_engine.as_ref(),
    )
}

#[allow(clippy::too_many_arguments)]
fn emit_raw_bin_points<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: &mut RawScatterState<'a>,
    row: &RawRow<'_, '_>,
    panel: &mut ScatterPanelAccumulator,
    correlation: &RawCorrelation<'_>,
    evaluation: &RawBinEvaluation<'_>,
    timing_enabled: bool,
) -> Result<bool, String> {
    let spec = config.spec;
    let axis_started = timing_enabled.then(Instant::now);
    let x_value = {
        let RawScatterState {
            visibility_grids,
            bin_buffers,
            buffer_geometry_value,
            ephemeris,
            pointing_values,
            ..
        } = state;
        raw_axis_value(
            config,
            row,
            correlation,
            evaluation,
            ephemeris,
            *buffer_geometry_value,
            pointing_values,
            visibility_grids,
            bin_buffers,
            0,
            spec.x_axis,
        )?
    };
    let Some(x_value) = x_value else {
        return Ok(false);
    };
    let mut row_contributed = false;
    for entry in correlation.series_identity {
        row_contributed |= emit_raw_point_for_axis(
            config,
            state,
            row,
            panel,
            correlation,
            evaluation,
            x_value,
            entry,
        )?;
    }
    if let Some(started) = axis_started {
        state.scatter_timing.axis_compute += started.elapsed();
    }
    Ok(row_contributed)
}

#[allow(clippy::too_many_arguments)]
fn emit_raw_point_for_axis<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: &mut RawScatterState<'a>,
    row: &RawRow<'_, '_>,
    panel: &mut ScatterPanelAccumulator,
    correlation: &RawCorrelation<'_>,
    evaluation: &RawBinEvaluation<'_>,
    x_value: f64,
    entry: &(usize, MsAxis, String, String, String),
) -> Result<bool, String> {
    let RawScatterConfig {
        spec,
        calibration,
        selected,
        columns,
        ..
    } = config;
    let calibration = *calibration;
    let timing_enabled = config.timing_enabled;
    let show_flagged = selected.show_flagged;
    let antenna_horizontal = selected.axes.antenna_horizontal;
    let correlation_metadata_panels = selected.axes.correlation_metadata_panels;
    let metadata_pair = selected.axes.metadata_pair;
    let use_iterator_order = selected.use_iterator_order;
    let geometry_dedup_required = columns.geometry_dedup_required;
    let project_row_weight = use_iterator_order && spec.row_weight_by_distance();
    let flagged_series = (show_flagged && spec.color_by == MsColorAxis::None)
        .then(|| ("flagged".into(), "Flagged".into(), "flagged".into()));
    let visit_index = row.visit.visit_index;
    let row_slot = row.visit.row_slot;
    let antenna_visit = row.visit.antenna_visit;
    let field_id_value = row.visit.field_id_value;
    let selected_correlations = &row.selected_correlations;
    let channel_bins = &row.channel_bins;
    let row_time_value = row.row_time_value;
    let reporting_spectrum = row
        .spectral_context
        .as_ref()
        .filter(|_| calibration.is_some() && spec.transforms.freqframe.is_some());
    let correlation_slot = correlation.correlation_slot;
    let corr_index = correlation.corr_index;
    let corr_label = correlation.corr_label;
    let panel_key = correlation.panel_key;
    let bin = evaluation.bin;
    let flag_samples = evaluation.flag_samples;
    let displayed_flagged = evaluation.displayed_flagged;
    let fully_flagged = || flag_samples.iter().all(|flag| *flag);
    let (y_index, y_axis, _, _, _) = entry;
    let RawScatterState {
        visibility_grids,
        bin_buffers,
        ordinate_points,
        projected_flags,
        buffer_geometry_value,
        ephemeris,
        geometry_samples_seen,
        pointing_values,
        scatter_timing,
        contributing_points,
        point_budget,
        buffer_start,
        ..
    } = state;
    let (point_row_slot, point_correlation, point_bin) = if !y_axis.is_visibility_math()
        && let Some(mask) = ordinate_points.as_mut()
    {
        if projected_flags.is_empty() && fully_flagged() {
            return Ok(false);
        }
        let dimensions = metadata_pair.unwrap_or_else(|| plotms_ordinates::PointDimensions {
            channel: true,
            baseline: !y_axis.uses_derived_geometry(),
        });
        let mask_ordinate = if correlation_metadata_panels {
            correlation_slot * spec.y_axes.len() + y_index
        } else {
            *y_index
        };
        let Some(point) = mask.project_sample(
            mask_ordinate,
            row_slot,
            bin.ordinal,
            dimensions,
            [channel_bins.len(), selected_correlations.len()],
        ) else {
            return Ok(false);
        };
        (
            point.row,
            if correlation_metadata_panels {
                corr_index
            } else {
                selected_correlations[point.correlation].0
            },
            &channel_bins[point.channel],
        )
    } else if let Some(visit) = antenna_visit {
        let flat = visit.antenna * channel_bins.len() + bin.ordinal;
        let correlation = selected_correlations[flat % selected_correlations.len()].0;
        (row_slot, correlation, bin)
    } else {
        (row_slot, corr_index, bin)
    };
    let projected = project_row_weight.then(|| point_bin.row_coordinate(row_slot - *buffer_start));
    let point_bin = projected.as_ref().unwrap_or(point_bin);
    let Some(y_value) = raw_axis_value(
        config,
        row,
        correlation,
        evaluation,
        ephemeris,
        *buffer_geometry_value,
        pointing_values,
        visibility_grids,
        bin_buffers,
        y_index + 1,
        *y_axis,
    )?
    else {
        return Ok(false);
    };
    let (series_key, series_label, color_group) = raw_point_series(
        config,
        row,
        point_row_slot,
        point_correlation,
        corr_index,
        corr_label,
        displayed_flagged,
        flagged_series.as_ref(),
        point_bin,
        entry,
    );
    if geometry_dedup_required
        && !geometry_samples_seen.insert((
            panel_key.to_string(),
            series_key.clone(),
            y_axis.as_str(),
            row_time_value.to_bits(),
            field_id_value,
        ))
    {
        return Ok(false);
    }
    let series = if let Some(series) = panel.series.get_mut(&series_key) {
        series
    } else {
        panel
            .series
            .entry(series_key.clone())
            .or_insert_with(|| MsScatterSeries {
                label: series_label.clone(),
                color_group: color_group.clone(),
                y_axis: *y_axis,
                y_index: *y_index,
                points: Vec::new(),
                provenance: Vec::new(),
                plotms_metadata: Vec::new(),
                plotms_reporting_frequencies_hz: Vec::new(),
                plotms_averaged_ids: None,
            })
    };
    let push_started = timing_enabled.then(Instant::now);
    let x = pointing_values.get(*y_index).and_then(|pair| pair[0]);
    series.points.push((x.unwrap_or(x_value), y_value));
    if let Some(spectrum) = reporting_spectrum {
        series.plotms_reporting_frequencies_hz.push(
            spectrum
                .mean_frequency_hz(point_bin)
                .ok_or("PlotMS reporting frequency is missing the selected channel")?,
        );
    }
    series.provenance.push(MsScatterPointRef {
        row: columns.row_numbers[point_row_slot],
        corr: point_correlation,
        chan_start: point_bin.start,
        chan_end: point_bin.end,
    });
    if use_iterator_order || (calibration.is_some() && spec.averaging.avgchannel.is_some()) {
        series.plotms_metadata.push(MsScatterPlotMsMetadata {
            channel: point_bin.display_channel(),
            average_time: None,
            averaging_group: use_iterator_order.then_some(if antenna_horizontal {
                visit_index
            } else {
                point_row_slot
            }),
        });
    }
    if let Some(started) = push_started {
        scatter_timing.point_push += started.elapsed();
    }
    point_budget.record_points(
        1,
        spec.preset
            .map(MsPlotPreset::display_name)
            .unwrap_or("Requested plot"),
    )?;
    panel.contributing_points += 1;
    *contributing_points += 1;
    let _ = columns;
    Ok(true)
}

fn finish_raw_scatter<'a>(
    config: &RawScatterConfig<'a, '_>,
    state: RawScatterState<'a>,
    panels: RawScatterPanels,
    checkpoint_started: &mut Instant,
) -> Result<MsPlotPayload, String> {
    let RawScatterConfig {
        spec,
        timing_enabled,
        scatter_started,
        selected,
        columns,
        ..
    } = config;
    let timing_enabled = *timing_enabled;
    let scatter_started = *scatter_started;
    let pointing = selected.pointing;
    let raw_symbols = selected.raw_symbols;
    let ordered_axes = selected.ordered_axes;
    let ordered_feed_selection = selected.ordered_feed_selection;
    let row_iteration = selected.row_iteration;
    let paged_iteration = selected.paged_iteration;
    let selected_row_count = selected.selected_row_count;
    let project_plotms_columns = config.weights.project_plotms_columns;
    let visibility_columns = &columns.visibility_columns;
    let row_numbers = &columns.row_numbers;
    let selected_antenna1 = &columns.selected_antenna1;
    let selected_antenna2 = &columns.selected_antenna2;
    let selected_times = &columns.selected_times;
    let row_sampling_summary = columns.row_sampling_summary.clone();
    let metadata_pair = selected.axes.metadata_pair;
    let coordinate_mask = selected.axes.coordinate_mask;
    let antenna_horizontal = selected.axes.antenna_horizontal;
    let RawScatterState {
        scatter_timing,
        contributing_points,
        point_budget,
        ..
    } = state;
    let mut contributing_points = contributing_points;
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("expand_rows", checkpoint_started);
    }
    if contributing_points == 0
        && (selected_row_count == 0 || raw_symbols.is_none() && coordinate_mask.is_none())
    {
        return Err(format!(
            "{} produced no unflagged visibility points for the current selection",
            spec.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot")
        ));
    }
    let order_series = ordered_axes || ordered_feed_selection || spec.y_axes.len() > 2;
    let contributing_rows = panels.contributing_rows;
    let mut panels = panels.panels.pack(
        spec.data_column,
        paged_iteration,
        config.calibration.is_none() && row_iteration.is_none(),
        order_series,
    );
    if let Some(axis) = row_iteration {
        let series = panels.pop().map_or_else(Vec::new, |panel| panel.series);
        panels = plotms_iteration::partition(
            config.ms,
            axis,
            row_numbers,
            [selected_antenna1, selected_antenna2],
            selected_times,
            series,
            point_budget,
        )?;
        contributing_points = panels
            .iter()
            .flat_map(|panel| &panel.series)
            .map(|series| series.points.len())
            .sum();
    }
    if timing_enabled {
        VisibilityScatterTiming::checkpoint("sort_and_pack_series", checkpoint_started);
        scatter_timing.report(
            spec.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("MeasurementSet plot"),
            contributing_rows,
            contributing_points,
            scatter_started,
        );
    }
    RawScatterOutput {
        spec,
        metadata_axes: metadata_pair.is_some() || antenna_horizontal,
        pointing,
        project_plotms_columns,
        x_column: config
            .calibration
            .and_then(|input| input.x_data_column)
            .unwrap_or(spec.data_column),
        secondary_column: spec
            .secondary_y_axis()
            .and_then(|_| visibility_columns.column(1))
            .unwrap_or(spec.data_column),
        paged_iteration,
        contributing_rows,
        contributing_points,
        row_sampling_summary,
    }
    .finish(panels)
}
#[allow(clippy::too_many_arguments)]
fn raw_point_series(
    config: &RawScatterConfig<'_, '_>,
    row: &RawRow<'_, '_>,
    point_row_slot: usize,
    point_correlation: usize,
    corr_index: usize,
    corr_label: &str,
    displayed_flagged: bool,
    flagged_series: Option<&(String, String, String)>,
    point_bin: &ChannelBin,
    entry: &(usize, MsAxis, String, String, String),
) -> (String, String, String) {
    let (y_index, _, default_key, default_label, default_color) = entry;
    let spec = config.spec;
    let visibility_columns = &config.columns.visibility_columns;
    let row_slot = row.visit.row_slot;
    let projected_series = ((point_row_slot, point_correlation) != (row_slot, corr_index)
        && matches!(
            spec.color_by,
            MsColorAxis::Antenna1
                | MsColorAxis::Antenna2
                | MsColorAxis::Baseline
                | MsColorAxis::Correlation
        ))
    .then(|| {
        let correlation = row
            .selected_correlations
            .iter()
            .find(|(slot, _)| *slot == point_correlation)
            .map(|(_, label)| label.as_str());
        let (key, label) = raw_group(
            config,
            row,
            point_row_slot,
            correlation,
            Some(point_bin.display_channel()),
        );
        visibility_columns.series_identity(spec, *y_index, &key, &label)
    });
    let channel_series = (spec.color_by == MsColorAxis::Channel).then(|| {
        let (key, label) = raw_group(
            config,
            row,
            point_row_slot,
            Some(corr_label),
            Some(point_bin.display_channel()),
        );
        visibility_columns.series_identity(spec, *y_index, &key, &label)
    });
    let display_series = flagged_series
        .filter(|_| displayed_flagged)
        .or(projected_series.as_ref())
        .or(channel_series.as_ref());
    display_series.cloned().unwrap_or_else(|| {
        (
            default_key.clone(),
            default_label.clone(),
            default_color.clone(),
        )
    })
}
