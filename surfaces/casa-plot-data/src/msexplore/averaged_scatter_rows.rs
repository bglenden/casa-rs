// SPDX-License-Identifier: LGPL-3.0-or-later

use super::averaged_scatter_bins::process_bin;
use super::averaged_scatter_types::*;
use super::*;

pub(super) struct RowPrelude {
    pub(super) row_slot: usize,
    pub(super) row: usize,
    pub(super) flag_row_value: bool,
    pub(super) skip_flagged_row: bool,
    pub(super) ddid: usize,
    pub(super) spw_id: i32,
    pub(super) field_id_value: i32,
    pub(super) scan_number_value: i32,
    pub(super) row_time_value: f64,
    pub(super) row_interval_value: f64,
    pub(super) starts_buffer: bool,
    pub(super) scalar_span_group: Option<usize>,
    pub(super) antenna_group: Option<usize>,
}

pub(super) struct RowWeights {
    pub(super) corr_count: usize,
    pub(super) chan_count: usize,
    pub(super) weight_values: Vec<f64>,
    pub(super) sigma_values: Vec<f64>,
    pub(super) weight_spectrum_grid: Option<FloatGrid>,
    pub(super) sigma_spectrum_grid: Option<FloatGrid>,
    pub(super) observed_weights: Option<FloatGrid>,
}

impl RowWeights {
    pub(super) fn weight_grid(
        &self,
        ctx: &AveragedScatterContext<'_>,
        kind: WeightKind,
    ) -> Option<&FloatGrid> {
        match kind {
            WeightKind::Observed => self.observed_weights.as_ref(),
            WeightKind::Calibrated if ctx.use_spectral_weights => {
                self.weight_spectrum_grid.as_ref()
            }
            _ => None,
        }
    }

    pub(super) fn axis_weight(
        &self,
        ctx: &AveragedScatterContext<'_>,
        axis: usize,
    ) -> Option<&FloatGrid> {
        if ctx.channel_first && !ctx.propagate_channel_weights {
            None
        } else {
            self.weight_grid(ctx, ctx.axis_weight_kind(axis))
        }
    }
}

pub(super) struct RowWeightProjection<'r> {
    pub(super) column_weights: Vec<Option<&'r FloatGrid>>,
    pub(super) time_model_kind: Option<WeightKind>,
    pub(super) time_model_weight: Option<&'r FloatGrid>,
    pub(super) primary_weight_grid: Option<&'r FloatGrid>,
    pub(super) time_channel_primary: Option<(&'r FloatGrid, WeightKind)>,
    pub(super) time_antenna_spectrum: Option<Option<&'r FloatGrid>>,
    pub(super) channel_mask_grid: Option<&'r FloatGrid>,
    pub(super) antenna_channel_spectrum: Option<&'r FloatGrid>,
}

impl<'r> RowWeightProjection<'r> {
    pub(super) fn new(ctx: &AveragedScatterContext<'_>, weights: &'r RowWeights) -> Self {
        let weight_grid = |kind| weights.weight_grid(ctx, kind);
        let axis_weight = |axis| weights.axis_weight(ctx, axis);
        let column_weights = ctx
            .visibility_columns
            .column_weights((0..=ctx.spec.y_axes.len()).map(axis_weight));
        let time_model_kind = ctx.visibility_weight_kinds.and_then(|kinds| kinds.model);
        let time_model_weight = time_model_kind.and_then(weight_grid);
        let primary_time_weight_kind = ctx
            .time_weight_kinds
            .filter(|_| ctx.combined_vector_average)
            .map(|kinds| {
                if ctx.time_baselines || ctx.time_antenna || ctx.time_spw {
                    kinds.row_weight
                } else {
                    kinds.primary
                }
            });
        let primary_weight_grid = primary_time_weight_kind.and_then(weight_grid);
        let time_channel_primary = primary_weight_grid
            .zip(primary_time_weight_kind)
            .filter(|_| {
                ctx.extended_derived
                    || ctx.time_antenna_channels
                    || ctx.time_spw
                    || ctx.direct_time_projection
            });
        let time_antenna_spectrum = ctx
            .time_weight_kinds
            .filter(|_| ctx.time_antenna)
            .map(|kinds| weight_grid(kinds.row_weight));
        // The baseline reducer sees the mask after the last visibility cube
        // transform. Mixed stored columns use the calibrated mask here.
        let channel_mask_grid = ctx
            .channel_first_kinds
            .filter(|_| ctx.propagate_channel_weights)
            .and_then(|kinds| weight_grid(kinds.row_weight));
        let antenna_channel_spectrum = ctx
            .channel_first_kinds
            .filter(|_| ctx.antenna_channels)
            .and_then(|kinds| weight_grid(kinds.row_weight));
        Self {
            column_weights,
            time_model_kind,
            time_model_weight,
            primary_weight_grid,
            time_channel_primary,
            time_antenna_spectrum,
            channel_mask_grid,
            antenna_channel_spectrum,
        }
    }
}

struct LoadedRow<'k> {
    selected_correlations: Vec<(usize, String)>,
    channel_bins: Cow<'k, [ChannelBin]>,
}

struct GroupedRow {
    antenna1_value: i32,
    antenna2_value: i32,
    row_uvw_value: [f64; 3],
    time_group: Option<usize>,
    group: Option<usize>,
    representative_row: usize,
    representative_field: i32,
    representative_scan: i32,
}

struct RowComputed {
    shared_time_scope_value: Option<f64>,
    spectral_context: Option<SpectralContext>,
    panel_spw: i32,
    baseline_tokens: [Option<AveragingBaselineToken>; 2],
    shared_baseline_weight: Option<f64>,
}

pub(super) struct RowProcessor<'r, 'k> {
    pub(super) prelude: RowPrelude,
    pub(super) corr_types: &'r [i32],
    pub(super) selected_correlations: Vec<(usize, String)>,
    pub(super) channel_bins: Cow<'k, [ChannelBin]>,
    pub(super) antenna1_value: i32,
    pub(super) antenna2_value: i32,
    pub(super) row_uvw_value: [f64; 3],
    pub(super) time_group: Option<usize>,
    pub(super) group: Option<usize>,
    pub(super) representative_row: usize,
    pub(super) representative_field: i32,
    pub(super) representative_scan: i32,
    pub(super) shared_time_scope_value: Option<f64>,
    pub(super) spectral_context: Option<SpectralContext>,
    pub(super) panel_spw: i32,
    pub(super) baseline_tokens: [Option<AveragingBaselineToken>; 2],
    pub(super) shared_baseline_weight: Option<f64>,
}

fn prepare_row(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    descriptions: &mut scatter_metadata::Descriptions,
    row_slot: usize,
    row: usize,
) -> Result<Option<RowPrelude>, String> {
    let spec = ctx.spec;
    let calibration = ctx.calibration;
    let selected_flag_rows = &ctx.selected_flag_rows;
    let selected_data_desc_ids = &ctx.selected_data_desc_ids;
    let selected_field_ids = &ctx.selected_field_ids;
    let selected_scan_numbers = &ctx.selected_scan_numbers;
    let selected_times = &ctx.selected_times;
    let selected_intervals = &ctx.selected_intervals;
    let include_row_flagged_points = ctx.include_row_flagged_points;
    let time_bins = ctx.time_bins;
    let collapse_baselines = ctx.collapse_baselines;
    let antenna_cube_flags = ctx.antenna_cube_flags;
    let spw_average = ctx.spw_average;
    let scalar_intervals = ctx.scalar_intervals;
    let antenna_average = ctx.antenna_average;
    let data_description = &ctx.data_description;
    let scalar_spans = ctx.scalar_spans.as_ref();
    let selected_observations = ctx.selected_observations.as_ref();
    let time_antenna = ctx.time_antenna;
    let antenna_channels = ctx.antenna_channels;
    let scalar_antenna_time = ctx.scalar_antenna_time;
    let AveragedScatterState {
        baseline_groups,
        scalar_time_bounds,
        channel_buffer_first,
        ..
    } = state;

    if (ctx.scalar_channels || antenna_channels)
        && calibration.is_some_and(|input| input.starts_visibility_buffer[row_slot])
    {
        *channel_buffer_first = Some(row_slot);
    }
    let flag_row_value = selected_flag_rows[row_slot];
    let skip_flagged_row = flag_row_value
        && !include_row_flagged_points
        && time_bins.is_none()
        && !collapse_baselines
        && !antenna_cube_flags
        && !spw_average
        && !scalar_intervals;
    if skip_flagged_row && !antenna_average {
        return Ok(None);
    }

    let ddid = selected_data_desc_ids[row_slot];
    if ddid < 0 || (ddid as usize) >= data_description.row_count() {
        return Ok(None);
    }
    let ddid = ddid as usize;
    let spw_id = descriptions.window(data_description, ddid)?;
    let field_id_value = selected_field_ids[row_slot];
    let scan_number_value = selected_scan_numbers[row_slot];
    let row_time_value = selected_times[row_slot];
    let row_interval_value = selected_intervals[row_slot];
    let starts_buffer = scalar_intervals
        && calibration.is_some_and(|input| input.starts_visibility_buffer[row_slot]);
    let scalar_span_group = scalar_spans.and_then(|spans| spans.group(row_slot));
    // The iterator counts a flagged integration before applying the plot mask.
    // It can separate two visible buffers that have the same timestamp.
    let antenna_group = selected_observations
        .filter(|_| antenna_average && !time_antenna)
        .map(|observations| {
            scalar_span_group.unwrap_or_else(|| {
                baseline_groups.observe(
                    [
                        observations[row_slot],
                        scan_number_value,
                        field_id_value,
                        spw_id,
                    ],
                    row_time_value,
                    spec.averaging.avgtime.unwrap_or(0.0),
                )
            })
        });
    if scalar_antenna_time
        && starts_buffer
        && let Some(group) = antenna_group
    {
        record_scalar_interval(
            scalar_time_bounds,
            group,
            row_time_value,
            row_interval_value,
        );
    }
    if skip_flagged_row && !antenna_channels {
        return Ok(None);
    }
    Ok(Some(RowPrelude {
        row_slot,
        row,
        flag_row_value,
        skip_flagged_row,
        ddid,
        spw_id,
        field_id_value,
        scan_number_value,
        row_time_value,
        row_interval_value,
        starts_buffer,
        scalar_span_group,
        antenna_group,
    }))
}

fn load_row_weights(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    prelude: &RowPrelude,
    flags: &ndarray::ArrayView2<'_, bool>,
) -> Result<RowWeights, String> {
    let row_slot = prelude.row_slot;
    let visibility_columns = &ctx.visibility_columns;
    let selected_weights = &ctx.selected_weights;
    let selected_sigmas = &ctx.selected_sigmas;
    let time_bins = ctx.time_bins;
    let selected_weight_spectrum = ctx.selected_weight_spectrum.as_ref();
    let selected_sigma_spectrum = ctx.selected_sigma_spectrum.as_ref();
    let calibration = ctx.calibration;
    let needs_weight_spectrum = ctx.needs_weight_spectrum;
    let needs_calibrated_weights = ctx.needs_calibrated_weights;
    let needs_sigma_spectrum = ctx.needs_sigma_spectrum;
    let needs_observed_weights = ctx.needs_observed_weights;
    let AveragedScatterState {
        visibility_grids,
        channel_buffer_first,
        ..
    } = state;

    visibility_columns.read_row(row_slot, ctx.extended_derived, visibility_grids)?;
    let (corr_count, chan_count) = visibility_grids
        .first()
        .map(|grid| (grid.corr_count, grid.chan_count))
        .unwrap_or((flags.nrows(), flags.ncols()));
    if flags.shape() != [corr_count, chan_count] {
        return Err(format!(
            "visibility flag shape {:?} does not match data shape [{}, {}]",
            flags.shape(),
            corr_count,
            chan_count
        ));
    }
    let weight_values = float_axis_values(&*selected_weights.get(row_slot)?, corr_count, "WEIGHT")?;
    let sigma_values = float_axis_values(&*selected_sigmas.get(row_slot)?, corr_count, "SIGMA")?;
    let buffer_first = time_bins
        .and_then(|plan| plan.input_buffer_first_slot(row_slot))
        .or(*channel_buffer_first);
    let weight_spectrum_grid = selected_weight_spectrum
        .map(|column| column.spectrum_in_buffer(row_slot, buffer_first))
        .transpose()?
        .flatten()
        .map(|cell| float_grid_from_array(&cell, "WEIGHT_SPECTRUM"))
        .transpose()?
        .or_else(|| {
            (needs_weight_spectrum || needs_calibrated_weights)
                .then(|| scalar_values_to_grid(&weight_values, chan_count))
        });
    let sigma_spectrum_grid = selected_sigma_spectrum
        .map(|column| {
            if calibration.is_none() {
                column.get(row_slot).map(Some)
            } else {
                column.spectrum_in_buffer(row_slot, buffer_first)
            }
        })
        .transpose()?
        .flatten()
        .map(|cell| float_grid_from_array(&cell, "SIGMA_SPECTRUM"))
        .transpose()?
        .or_else(|| {
            (needs_sigma_spectrum || needs_observed_weights)
                .then(|| scalar_values_to_grid(&sigma_values, chan_count))
        });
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
    let observed_weights = sigma_spectrum_grid
        .as_ref()
        .filter(|_| needs_observed_weights)
        .map(plotms_columns::inverse_variance);
    Ok(RowWeights {
        corr_count,
        chan_count,
        weight_values,
        sigma_values,
        weight_spectrum_grid,
        sigma_spectrum_grid,
        observed_weights,
    })
}

fn resolve_correlations_and_bins<'k>(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    selected_channel_bins: &'k mut HashMap<(i32, usize), Vec<ChannelBin>>,
    prelude: &RowPrelude,
    row_weights: &RowWeights,
    corr_types: &[i32],
) -> Result<Option<LoadedRow<'k>>, String> {
    let spec = ctx.spec;
    let iteraxis = ctx.iteraxis;
    let selected_correlations = select_correlation_slots(
        row_weights.corr_count,
        corr_types,
        ctx.requested_corr_codes.as_deref(),
    );
    if selected_correlations.is_empty() {
        return Ok(None);
    }
    let correlation_required = ctx.collapsed_uv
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

    // The antenna-time cache requires a consistent selected polarization
    // shape in each spectral window, including across separate time bins.
    if let Some(counts) = &mut state.antenna_correlation_counts {
        let actual = selected_correlations.len();
        let expected = *counts.entry(prelude.spw_id).or_insert(actual);
        if expected != actual {
            state
                .antenna_correlation_conflict
                .get_or_insert((prelude.spw_id, expected, actual));
        }
    }

    let channel_bins = plot_channel_bins_for_window(
        row_weights.chan_count,
        spec,
        prelude.spw_id,
        ctx.calibration,
        selected_channel_bins,
    )?;
    Ok(Some(LoadedRow {
        selected_correlations,
        channel_bins,
    }))
}

fn resolve_row_groups(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    prelude: &RowPrelude,
    loaded: &LoadedRow<'_>,
    weights: &RowWeights,
    flags: &ndarray::ArrayView2<'_, bool>,
) -> Result<GroupedRow, String> {
    let spec = ctx.spec;
    let time_bins = ctx.time_bins;
    let scalar_spans = &ctx.scalar_spans;
    let selected_field_ids = &ctx.selected_field_ids;
    let selected_scan_numbers = &ctx.selected_scan_numbers;
    let selected_observations = ctx.selected_observations.as_ref();
    let selected_antenna1 = &ctx.selected_antenna1;
    let selected_antenna2 = &ctx.selected_antenna2;
    let selected_uvw = &ctx.selected_uvw;
    let row_numbers = &ctx.row_numbers;
    let chan_freq = ctx.chan_freq.as_ref();
    let spw_antenna = ctx.spw_antenna;
    let spw_average = ctx.spw_average;
    let scalar_average = ctx.scalar_average;
    let scalar_spw_time = ctx.scalar_spw_time;
    let antenna_average = ctx.antenna_average;
    let collapse_baselines = ctx.collapse_baselines;
    let mixed_uvw = ctx.mixed_uvw;
    let collapsed_uv = ctx.collapsed_uv;
    let scalar_intervals = ctx.scalar_intervals;
    let vector_span_models = ctx.vector_span_models;
    let selected_correlations = &loaded.selected_correlations;
    let channel_bins = &loaded.channel_bins;
    let row_slot = prelude.row_slot;
    let ddid = prelude.ddid;
    let spw_id = prelude.spw_id;
    let field_id_value = prelude.field_id_value;
    let scan_number_value = prelude.scan_number_value;
    let row_time_value = prelude.row_time_value;
    let row_interval_value = prelude.row_interval_value;
    let starts_buffer = prelude.starts_buffer;

    let antenna1_value = selected_antenna1[row_slot];
    let antenna2_value = selected_antenna2[row_slot];
    let row_uvw_value = selected_uvw
        .as_ref()
        .map_or([0.0; 3], |values| values[row_slot]);
    let (time_group, representative_slot) = time_bins.map_or((None, row_slot), |bins| {
        let group = bins.group(row_slot);
        (Some(group), bins.first_row_slot(group))
    });
    let group = time_group
        .or(prelude.antenna_group)
        .or(prelude.scalar_span_group)
        .or_else(|| {
            selected_observations.map(|observations| {
                state.baseline_groups.observe(
                    [
                        observations[row_slot],
                        scan_number_value,
                        field_id_value,
                        if spw_average { 0 } else { spw_id },
                    ],
                    row_time_value,
                    spec.averaging
                        .avgtime
                        .filter(|_| scalar_average || scalar_spw_time)
                        .unwrap_or(0.0),
                )
            })
        });
    if let Some(group) = group
        && (scalar_intervals || spw_average)
    {
        state.scalar_shapes.check_shape(
            if spw_average {
                "spectral window averaging"
            } else {
                "scalar time averaging"
            },
            group,
            selected_correlations.len(),
            channel_bins.len(),
        )?;
        if let Some(spw_groups) = state.spw_groups.as_mut() {
            spw_groups.observe(
                group,
                spw_id,
                weights.chan_count,
                channel_bins,
                chan_freq.expect("SPW averaging frequencies"),
                starts_buffer,
            )?;
        }
    }
    if collapsed_uv || mixed_uvw {
        state.uv_selections.entry(ddid).or_insert_with(|| {
            let correlations = selected_correlations
                .iter()
                .map(|(slot, _)| *slot)
                .collect::<Vec<_>>();
            (correlations, channel_bins.to_vec())
        });
    }
    let representative_row = row_numbers[representative_slot];
    let metadata_slot = if vector_span_models {
        time_bins
            .and_then(|groups| groups.input_buffer_first_slot(representative_slot))
            .unwrap_or(representative_slot)
    } else {
        representative_slot
    };
    let span_metadata =
        group.and_then(|group| scalar_spans.as_ref().map(|spans| spans.metadata(group)));
    let representative_field =
        span_metadata.map_or(selected_field_ids[metadata_slot], |metadata| metadata.field);
    let representative_scan = span_metadata
        .map_or(selected_scan_numbers[metadata_slot], |metadata| {
            metadata.scan
        });
    if let Some(group) = time_group {
        observe_time_group(
            ctx,
            state,
            prelude,
            loaded,
            weights,
            flags,
            group,
            antenna1_value,
            antenna2_value,
            row_uvw_value,
            representative_field,
            representative_scan,
        )?;
    }
    let AveragedScatterState {
        averaged_rows,
        scalar_time_bounds,
        ..
    } = state;
    if let Some(group) = group.filter(|_| scalar_average || spw_average) {
        if !spw_antenna {
            let (antenna1, antenna2) = if collapse_baselines {
                (-1, -1)
            } else {
                (antenna1_value, antenna2_value)
            };
            averaged_rows.insert((group, antenna1, antenna2));
        }
        // The scalar reducer uses the first row's interval for each buffer.
        if starts_buffer {
            record_scalar_interval(
                scalar_time_bounds,
                group,
                row_time_value,
                row_interval_value,
            );
        }
    }
    if (antenna_average || spw_antenna)
        && let Some(group) = group
    {
        averaged_rows.extend([(group, antenna1_value, -1), (group, antenna2_value, -1)]);
    }
    Ok(GroupedRow {
        antenna1_value,
        antenna2_value,
        row_uvw_value,
        time_group,
        group,
        representative_row,
        representative_field,
        representative_scan,
    })
}

#[allow(clippy::too_many_arguments)]
fn observe_time_group(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    prelude: &RowPrelude,
    loaded: &LoadedRow<'_>,
    weights: &RowWeights,
    flags: &ndarray::ArrayView2<'_, bool>,
    group: usize,
    antenna1_value: i32,
    antenna2_value: i32,
    row_uvw_value: [f64; 3],
    representative_field: i32,
    representative_scan: i32,
) -> Result<(), String> {
    let calibration = ctx.calibration;
    let uv_channels = ctx.uv_channels;
    let time_weight_kinds = ctx.time_weight_kinds;
    let metadata_uvw = ctx.metadata_uvw;
    let time_baselines = ctx.time_baselines;
    let time_spw = ctx.time_spw;
    let time_antenna = ctx.time_antenna;
    let selected_observations = ctx.selected_observations.as_ref();
    let selected_intervals = &ctx.selected_intervals;
    let selected_correlations = &loaded.selected_correlations;
    let channel_bins = &loaded.channel_bins;
    let row_slot = prelude.row_slot;
    let spw_id = prelude.spw_id;
    let row_time_value = prelude.row_time_value;
    let row_interval_value = prelude.row_interval_value;
    let AveragedScatterState {
        clear_uv_channels,
        time_statistics,
        time_uvws,
        time_baseline_stats,
        time_bounds,
        ..
    } = state;
    // Time averaging sees selected input channels, including any
    // incomplete bin that channel averaging will subsequently drop.
    let ranges = calibration.and_then(|input| input.channels.get(&spw_id));
    let unflagged = plotms_ordinates::has_unflagged_input(
        flags,
        selected_correlations,
        ranges.map(Vec::as_slice),
    );
    if uv_channels {
        for bin in channel_bins.iter() {
            if bin.channels().any(|channel| {
                selected_correlations
                    .iter()
                    .any(|&(corr, _)| !flags[(corr, channel)])
            }) {
                clear_uv_channels.insert((group, bin.ordinal));
            }
        }
    }
    if let (Some(statistics), Some(kinds)) = (time_statistics.as_mut(), time_weight_kinds) {
        let spectra = [
            weights.weight_grid(ctx, kinds.row_weight),
            weights.weight_grid(ctx, kinds.row_sigma),
        ];
        for &(corr, _) in selected_correlations {
            statistics.observe(group, corr, channel_bins, flags, spectra);
        }
    }
    if let (Some(time_uvws), Some(kinds)) = (time_uvws.as_mut(), time_weight_kinds) {
        let weight = if metadata_uvw {
            // PlotMS requests no visibility column for coordinate-only
            // pairs, so each unmasked input integration contributes once.
            1.0
        } else {
            selected_correlations
                .iter()
                .map(|(corr, _)| match kinds.row_weight {
                    WeightKind::Calibrated => weights.weight_values[*corr],
                    WeightKind::Observed => f64::from(casa_mstransform::weight_from_sigma(
                        weights.sigma_values[*corr] as f32,
                    )),
                    WeightKind::Unit => 1.0,
                })
                .sum()
        };
        let _ = time_uvws
            .entry((group, antenna1_value, antenna2_value))
            .or_default()
            .add(row_uvw_value, !unflagged, weight);
    }
    if let (Some(statistics), Some(observations), Some(kinds)) = (
        time_baseline_stats.as_mut(),
        selected_observations,
        time_weight_kinds,
    ) {
        statistics.observe(plotms_time_baselines::TimeBaselineRow {
            time_group: group,
            partition: [
                observations[row_slot],
                representative_scan,
                representative_field,
                spw_id,
            ],
            integration: plotms_time_baselines::Integration {
                time: row_time_value,
                interval: selected_intervals[row_slot],
            },
            first_correlation: (time_baselines || time_spw).then_some(selected_correlations[0].0),
            visibility_shape: (time_antenna || time_spw)
                .then_some((selected_correlations.len(), channel_bins.len())),
            bins: channel_bins,
            flags,
            weights: weights.weight_grid(ctx, kinds.row_weight),
            has_unflagged_visibility: unflagged,
        });
    } else {
        let integration = plotms_time_baselines::Integration {
            time: row_time_value,
            interval: row_interval_value,
        };
        time_bounds
            .entry(group)
            .or_insert_with(|| plotms_ordinates::VisibilityTimeBounds::new(integration))
            .observe(integration, unflagged);
    }
    Ok(())
}

fn resolve_row_computed(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    prelude: &RowPrelude,
    loaded: &LoadedRow<'_>,
    weights: &RowWeights,
    grouped: &GroupedRow,
    flags: &ndarray::ArrayView2<'_, bool>,
) -> Result<RowComputed, String> {
    let spec = ctx.spec;
    let calibration = ctx.calibration;
    let chan_freq = ctx.chan_freq.as_ref();
    let derived_engine = ctx.derived_engine.as_ref();
    let scopes = &ctx.scopes;
    let selected_data_desc_ids = &ctx.selected_data_desc_ids;
    let use_shared_time_scope_midpoint = ctx.use_shared_time_scope_midpoint;
    let needs_spectral_coordinates = ctx.needs_spectral_coordinates;
    let spw_average = ctx.spw_average;
    let iteraxis = ctx.iteraxis;
    let time_antenna = ctx.time_antenna;
    let collapse_baselines = ctx.collapse_baselines;
    let time_baselines = ctx.time_baselines;
    let scalar_average = ctx.scalar_average;
    let time_spw = ctx.time_spw;
    let spw_antenna = ctx.spw_antenna;
    let spw_channels = ctx.spw_channels;
    let scalar_channels = ctx.scalar_channels;
    let channel_first_kinds = ctx.channel_first_kinds;
    let channel_weight_mask = ctx.channel_weight_mask;
    let selected_correlations = &loaded.selected_correlations;
    let channel_bins = &loaded.channel_bins;
    let row_slot = prelude.row_slot;
    let spw_id = prelude.spw_id;
    let field_id_value = prelude.field_id_value;
    let scan_number_value = prelude.scan_number_value;
    let row_time_value = prelude.row_time_value;
    let group = grouped.group;
    let AveragedScatterState {
        time_spectra,
        spw_groups,
        ..
    } = state;

    let shared_time_scope_value = if use_shared_time_scope_midpoint {
        let shared_scope =
            build_shared_time_average_scope_key(field_id_value, scan_number_value, spw_id, spec);
        scopes
            .bounds
            .get(&shared_scope)
            .map(|(min_time, max_time)| min_time + (max_time - min_time) / 2.0)
    } else {
        None
    };
    let load_spectrum = || {
        resolve_spectral_context(
            spec,
            spw_id,
            weights.chan_count,
            (field_id_value, row_time_value),
            chan_freq,
            derived_engine,
            calibration.and_then(|_| channel_bins.get(channel_bins.len() / 2)),
        )
    };
    let spectral_context = if let Some(spectra) = time_spectra.as_mut() {
        use std::collections::hash_map::Entry;
        let spectrum = match spectra.entry(selected_data_desc_ids[row_slot]) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let column = chan_freq.expect("time spectral axes use channel frequencies");
                entry.insert(TimePlotSpectrum::read(column, spw_id, channel_bins)?)
            }
        };
        if spectrum.source_channels != weights.chan_count {
            return Err(format!(
                "SPECTRAL_WINDOW row {spw_id} reported {} channel frequencies for {} data channels",
                spectrum.source_channels, weights.chan_count,
            ));
        }
        None
    } else if spw_average || !needs_spectral_coordinates {
        None
    } else {
        load_spectrum()?
    };

    let panel_spw = if iteraxis == Some(MsIterationAxis::SpectralWindow) {
        group
            .and_then(|group| spw_groups.as_ref()?.output_window(group))
            .unwrap_or(spw_id)
    } else {
        spw_id
    };
    let baseline_tokens = if time_antenna {
        [
            Some(AveragingBaselineToken::Baseline(
                grouped.antenna1_value,
                grouped.antenna2_value,
            )),
            None,
        ]
    } else {
        averaging_baseline_tokens(grouped.antenna1_value, grouped.antenna2_value, spec)
    };
    let shared_baseline_weight = ((collapse_baselines && !time_baselines)
        || scalar_average
        || (spw_average && !time_spw && !spw_antenna))
        .then(|| {
            // The channel transform leaves the output row weight unset
            // when only FLOAT_DATA is requested. The SPW reducer weights
            // those windows equally. A DATA request fills its usual weights.
            if (spw_channels || scalar_channels) && spec.data_column == MsDataColumn::Float {
                return 1.0;
            }
            let correlation = selected_correlations[0].0;
            let weight = channel_first_kinds.map_or(weights.weight_values[correlation], |kinds| {
                plotms_columns::channel_averaged_row_weight(
                    weights.weight_grid(ctx, kinds.row_weight),
                    correlation,
                    channel_bins,
                    flags,
                    channel_weight_mask,
                )
            });
            plotms_columns::baseline_weight(weight)
        });
    Ok(RowComputed {
        shared_time_scope_value,
        spectral_context,
        panel_spw,
        baseline_tokens,
        shared_baseline_weight,
    })
}

fn process_correlations(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    row: &RowProcessor<'_, '_>,
    weights: &RowWeights,
    projection: &RowWeightProjection<'_>,
    flags: &ndarray::ArrayView2<'_, bool>,
) -> Result<(), String> {
    let collapsed_uv = ctx.collapsed_uv;
    let visible_correlations = if collapsed_uv {
        &row.selected_correlations[..1]
    } else {
        &row.selected_correlations
    };
    let AveragedScatterState {
        visibility_grids,
        bin_buffers,
        spw_groups,
        panels,
        panel_order,
        contributing_rows,
        ..
    } = state;
    for (selected_slot, (corr_index, corr_label)) in visible_correlations.iter().enumerate() {
        process_correlation(
            ctx,
            row,
            weights,
            projection,
            flags,
            visibility_grids,
            bin_buffers,
            spw_groups,
            panels,
            panel_order,
            contributing_rows,
            selected_slot,
            *corr_index,
            corr_label,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn process_correlation(
    ctx: &AveragedScatterContext<'_>,
    row: &RowProcessor<'_, '_>,
    weights: &RowWeights,
    projection: &RowWeightProjection<'_>,
    flags: &ndarray::ArrayView2<'_, bool>,
    visibility_grids: &[ComplexGrid],
    bin_buffers: &mut [plotms_ordinates::BinBuffer],
    spw_groups: &mut Option<plotms_spw::SpectralAverageGroups>,
    panels: &mut BTreeMap<String, AveragedPanelAccumulator>,
    panel_order: &mut Vec<String>,
    contributing_rows: &mut std::collections::BTreeSet<usize>,
    selected_slot: usize,
    corr_index: usize,
    corr_label: &str,
) -> Result<(), String> {
    let iteraxis = ctx.iteraxis;
    let field = &ctx.field;
    let spectral_window = &ctx.spectral_window;
    let collapsed_uv = ctx.collapsed_uv;
    let uv_channels = ctx.uv_channels;
    let time_weight_kinds = ctx.time_weight_kinds;
    let antenna_average = ctx.antenna_average;
    let spw_antenna = ctx.spw_antenna;
    let scalar_channels = ctx.scalar_channels;
    let antenna_channels = ctx.antenna_channels;
    let spw_channels = ctx.spw_channels;
    let retain_empty_ordinate_list = ctx.retain_empty_ordinate_list;
    let iterated_ordinate_list = ctx.iterated_ordinate_list;
    let extended_derived = ctx.extended_derived;
    let scalar_antenna_time = ctx.scalar_antenna_time;
    let average_operands = ctx.average_operands;
    let channel_weight_mask = ctx.channel_weight_mask;
    let channel_bins = &row.channel_bins;
    let corr_types = row.corr_types;
    let group = row.group;
    let representative_field = row.representative_field;
    let representative_scan = row.representative_scan;
    let antenna1_value = row.antenna1_value;
    let antenna2_value = row.antenna2_value;

    let (corr_label, code) = plotms_spw::iteration_correlation(
        spw_groups.as_mut(),
        iteraxis,
        group,
        selected_slot,
        corr_label,
        corr_types.get(corr_index).copied().unwrap_or_default(),
    );
    let (panel_key, panel_label, iteration_rank) = iteration_group(
        iteraxis,
        representative_field,
        field,
        row.panel_spw,
        spectral_window,
        representative_scan,
        Some((corr_label, code)),
    );
    // Entirely skipped correlations must not create a panel. The
    // first retained bin opens it for both endpoints and all channels.
    let mut current_panel = std::cell::LazyCell::new(|| {
        panels.entry(panel_key.clone()).or_insert_with(|| {
            panel_order.push(panel_key);
            AveragedPanelAccumulator {
                label: panel_label,
                iteration_rank,
                ..Default::default()
            }
        })
    });
    let mut panel_used = false;
    let row_weight = weights.weight_values[corr_index];
    let row_sigma = weights.sigma_values[corr_index];
    let mut flag_samples = Vec::<bool>::new();
    let mut weight_spectrum_samples = Vec::<f64>::new();
    let mut sigma_spectrum_samples = Vec::<f64>::new();
    let scalar_weight = row
        .shared_baseline_weight
        .unwrap_or_else(|| time_weight_kinds.map_or(row_weight, |_| 1.0));
    for (endpoint, baseline_token) in row.baseline_tokens.iter().flatten().enumerate() {
        // For a per-antenna average the second end contributes a
        // conjugate, including when both ends are the same antenna.
        let conjugate = matches!(baseline_token, AveragingBaselineToken::Antenna(_))
            && endpoint == 1
            && (antenna_average || spw_antenna || antenna1_value != antenna2_value);
        let bin_count = if collapsed_uv && !uv_channels {
            1
        } else {
            channel_bins.len()
        };
        for bin in channel_bins.iter().take(bin_count) {
            let antenna_weight = antenna_channels.then(|| {
                if row.prelude.skip_flagged_row {
                    (true, 0.0)
                } else {
                    plotms_columns::channel_bin_weight(
                        projection.antenna_channel_spectrum,
                        corr_index,
                        bin,
                        flags,
                        channel_weight_mask,
                    )
                }
            });
            let channel_masked = antenna_weight.map_or_else(
                || {
                    projection.channel_mask_grid.is_some_and(|grid| {
                        if scalar_channels {
                            plotms_columns::channel_bin_weight(
                                Some(grid),
                                corr_index,
                                bin,
                                flags,
                                channel_weight_mask,
                            )
                            .0
                        } else {
                            !plotms_columns::bin_has_weight(grid, corr_index, bin, flags)
                        }
                    })
                },
                |(masked, _)| masked,
            );
            if channel_masked
                && !(scalar_channels
                    || antenna_channels
                    || spw_channels
                    || retain_empty_ordinate_list
                    || iterated_ordinate_list)
            {
                continue;
            }
            let panel = std::cell::LazyCell::force_mut(&mut current_panel);
            if channel_masked {
                // Keep the panel when the channel transform
                // masks every bin in the selection.
                continue;
            }
            let scalar_weight = if extended_derived && scalar_antenna_time && !scalar_channels {
                let weight = weights
                    .weight_spectrum_grid
                    .as_ref()
                    .map_or(scalar_weight, |grid| {
                        grid.values[corr_index * grid.chan_count + bin.start]
                    });
                plotms_columns::baseline_weight(weight)
            } else {
                antenna_weight.map_or(scalar_weight, |(_, weight)| {
                    plotms_columns::baseline_weight(f64::from(weight))
                })
            };
            // Later channel and antenna reductions use the sums of
            // weights from the vector time transform.
            let primary_weight = projection
                .primary_weight_grid
                .filter(|_| !average_operands)
                .map(|grid| plotms_columns::bin_weight(grid, corr_index, bin, flags))
                .or_else(|| {
                    let (flagged, weight) = plotms_columns::channel_bin_weight(
                        projection.time_antenna_spectrum.filter(|_| !bin.averaged)?,
                        corr_index,
                        bin,
                        flags,
                        plotms_columns::ChannelWeightMask::FlagsOnly,
                    );
                    Some(if flagged { 0.0 } else { f64::from(weight) })
                });
            let series_used = process_bin(
                ctx,
                row,
                weights,
                projection,
                flags,
                visibility_grids,
                bin_buffers,
                panel,
                selected_slot,
                corr_index,
                corr_label,
                bin,
                baseline_token,
                conjugate,
                scalar_weight,
                primary_weight,
                &mut flag_samples,
                &mut weight_spectrum_samples,
                &mut sigma_spectrum_samples,
                row_weight,
                row_sigma,
            )?;
            if series_used {
                panel_used = true;
            }
        }
    }
    if panel_used {
        std::cell::LazyCell::force_mut(&mut current_panel)
            .contributing_rows
            .insert(row.prelude.row);
        contributing_rows.insert(row.prelude.row);
    }
    Ok(())
}

fn process_row(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    descriptions: &mut scatter_metadata::Descriptions,
    selected_channel_bins: &mut HashMap<(i32, usize), Vec<ChannelBin>>,
    row_slot: usize,
    row: usize,
) -> Result<(), String> {
    let Some(prelude) = prepare_row(ctx, state, descriptions, row_slot, row)? else {
        return Ok(());
    };
    let corr_types =
        descriptions.correlations(&ctx.data_description, &ctx.polarization, prelude.ddid)?;
    let flag_cell = ctx.selected_flags.get(row_slot)?;
    let flags = match &*flag_cell {
        ArrayValue::Bool(values) => values.view().into_dimensionality::<Ix2>().map_err(|_| {
            "msexplore expects FLAG cells with shape [num_corr, num_chan]".to_string()
        })?,
        other => {
            return Err(format!(
                "msexplore requires BOOL flag cells, found {:?}",
                other.primitive_type()
            ));
        }
    };
    let weights = load_row_weights(ctx, state, &prelude, &flags)?;
    let projection = RowWeightProjection::new(ctx, &weights);
    let Some(loaded) = resolve_correlations_and_bins(
        ctx,
        state,
        selected_channel_bins,
        &prelude,
        &weights,
        corr_types,
    )?
    else {
        return Ok(());
    };
    let grouped = resolve_row_groups(ctx, state, &prelude, &loaded, &weights, &flags)?;
    let computed = resolve_row_computed(ctx, state, &prelude, &loaded, &weights, &grouped, &flags)?;
    let row_processor = RowProcessor {
        prelude,
        corr_types,
        selected_correlations: loaded.selected_correlations,
        channel_bins: loaded.channel_bins,
        antenna1_value: grouped.antenna1_value,
        antenna2_value: grouped.antenna2_value,
        row_uvw_value: grouped.row_uvw_value,
        time_group: grouped.time_group,
        group: grouped.group,
        representative_row: grouped.representative_row,
        representative_field: grouped.representative_field,
        representative_scan: grouped.representative_scan,
        shared_time_scope_value: computed.shared_time_scope_value,
        spectral_context: computed.spectral_context,
        panel_spw: computed.panel_spw,
        baseline_tokens: computed.baseline_tokens,
        shared_baseline_weight: computed.shared_baseline_weight,
    };
    process_correlations(ctx, state, &row_processor, &weights, &projection, &flags)
}

pub(super) fn run_averaged_rows(
    ctx: &AveragedScatterContext<'_>,
    state: &mut AveragedScatterState,
    descriptions: &mut scatter_metadata::Descriptions,
) -> Result<(), String> {
    let mut selected_channel_bins = HashMap::new();
    for (row_slot, row) in ctx.row_numbers.iter().copied().enumerate() {
        process_row(
            ctx,
            state,
            descriptions,
            &mut selected_channel_bins,
            row_slot,
            row,
        )?;
    }
    Ok(())
}
