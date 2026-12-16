// SPDX-License-Identifier: LGPL-3.0-or-later

use super::averaged_scatter_rows::*;
use super::averaged_scatter_types::*;
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn process_bin(
    ctx: &AveragedScatterContext<'_>,
    row: &RowProcessor<'_, '_>,
    weights: &RowWeights,
    projection: &RowWeightProjection<'_>,
    flags: &ndarray::ArrayView2<'_, bool>,
    visibility_grids: &[ComplexGrid],
    bin_buffers: &mut [plotms_ordinates::BinBuffer],
    panel: &mut AveragedPanelAccumulator,
    selected_slot: usize,
    corr_index: usize,
    corr_label: &str,
    bin: &ChannelBin,
    baseline_token: &AveragingBaselineToken,
    conjugate: bool,
    scalar_weight: f64,
    primary_weight: Option<f64>,
    flag_samples: &mut Vec<bool>,
    weight_spectrum_samples: &mut Vec<f64>,
    sigma_spectrum_samples: &mut Vec<f64>,
    row_weight: f64,
    row_sigma: f64,
) -> Result<bool, String> {
    let spec = ctx.spec;
    let visibility_columns = &ctx.visibility_columns;
    let show_flagged = ctx.show_flagged;
    let average_operands = ctx.average_operands;
    let antenna_channels = ctx.antenna_channels;
    let channel_baselines = ctx.channel_baselines;
    let spw_channels = ctx.spw_channels;
    let collapsed_uv = ctx.collapsed_uv;
    let uv_channels = ctx.uv_channels;
    let time_bins = ctx.time_bins;
    let input_color = ctx.input_color;
    let selected_correlations = &row.selected_correlations;
    let channel_bins = &row.channel_bins;
    let group = row.group;
    let field_id_value = row.prelude.field_id_value;
    let scan_number_value = row.prelude.scan_number_value;
    let spw_id = row.prelude.spw_id;
    let row_time_value = row.prelude.row_time_value;
    let representative_field = row.representative_field;
    let representative_scan = row.representative_scan;
    let antenna1_value = row.antenna1_value;
    let antenna2_value = row.antenna2_value;
    let scalar_intervals = ctx.scalar_intervals;
    let time_antenna = ctx.time_antenna;
    let spw_average = ctx.spw_average;

    let flagged_sample = show_flagged && flags[(corr_index, bin.start)];
    for (index, (grid, buffer)) in visibility_grids
        .iter()
        .zip(bin_buffers.iter_mut())
        .enumerate()
        .filter(|_| !average_operands)
    {
        let spectrum = projection.column_weights.get(index).copied().flatten();
        if antenna_channels {
            buffer.collect_channel_average(grid, flags, [spectrum, None], corr_index, bin, false);
        } else {
            let mask = if flagged_sample {
                plotms_ordinates::BinSampleMask::FlaggedAverage
            } else {
                plotms_ordinates::BinSampleMask::Clear
            };
            buffer.collect(grid, flags, spectrum, corr_index, bin, mask);
            if channel_baselines || spw_channels {
                buffer.normalize_vector_average();
            }
        }
    }
    let buffers: &[plotms_ordinates::BinBuffer] = bin_buffers;
    let x_samples = visibility_columns.samples(0, visibility_grids, buffers, false);
    collect_bin_flags_into(flags, corr_index, bin, flag_samples);
    if let Some(grid) = weights.weight_spectrum_grid.as_ref() {
        collect_bin_float_samples_into(grid, flags, corr_index, bin, weight_spectrum_samples);
    } else {
        weight_spectrum_samples.clear();
    }
    if let Some(grid) = weights.sigma_spectrum_grid.as_ref() {
        collect_bin_float_samples_into(grid, flags, corr_index, bin, sigma_spectrum_samples);
    } else {
        sigma_spectrum_samples.clear();
    }
    let bin_count = if collapsed_uv && !uv_channels {
        1
    } else {
        channel_bins.len()
    };
    let color_correlation = if collapsed_uv && input_color == MsColorAxis::Correlation {
        let index = plotms_row_axes::averaged_uvw_cache_index(
            time_bins.expect("collapsed UV uses time groups"),
            group.expect("collapsed UV uses an averaged group"),
            bin_count,
            if uv_channels { bin.ordinal } else { 0 },
        );
        &selected_correlations[index % selected_correlations.len()].1
    } else {
        corr_label
    };
    let (group_key, group_label) = visibility_group(
        input_color,
        representative_field,
        &ctx.field,
        spw_id,
        &ctx.spectral_window,
        representative_scan,
        antenna1_value,
        antenna2_value,
        Some(color_correlation),
        Some(bin.display_channel()),
    );
    let point_key = build_averaging_point_key(
        AveragingPointKeyInputs {
            field_id: field_id_value,
            scan_number: scan_number_value,
            spw_id,
            baseline: baseline_token.clone(),
            // The reducer sees the selected cube. Raw slots can
            // differ between data descriptions in the same bin.
            corr_index: if scalar_intervals || time_antenna || spw_average {
                selected_slot
            } else {
                corr_index
            },
            row_time_value,
            group,
            bin,
            pair_selected_channels: spw_average,
        },
        spec,
        &ctx.scopes.origins,
    );
    let panel_used = accumulate_bin_y_axes(
        ctx,
        row,
        weights,
        projection,
        flags,
        visibility_grids,
        buffers,
        panel,
        corr_index,
        bin,
        conjugate,
        scalar_weight,
        primary_weight,
        x_samples,
        flagged_sample,
        flag_samples,
        weight_spectrum_samples,
        sigma_spectrum_samples,
        row_weight,
        row_sigma,
        &group_key,
        &group_label,
        &point_key,
    )?;
    Ok(panel_used)
}

#[allow(clippy::too_many_arguments)]
fn accumulate_bin_y_axes(
    ctx: &AveragedScatterContext<'_>,
    row: &RowProcessor<'_, '_>,
    weights: &RowWeights,
    projection: &RowWeightProjection<'_>,
    flags: &ndarray::ArrayView2<'_, bool>,
    visibility_grids: &[ComplexGrid],
    buffers: &[plotms_ordinates::BinBuffer],
    panel: &mut AveragedPanelAccumulator,
    corr_index: usize,
    bin: &ChannelBin,
    conjugate: bool,
    scalar_weight: f64,
    primary_weight: Option<f64>,
    x_samples: VisibilityBinSamples<'_>,
    flagged_sample: bool,
    flag_samples: &[bool],
    weight_spectrum_samples: &[f64],
    sigma_spectrum_samples: &[f64],
    row_weight: f64,
    row_sigma: f64,
    group_key: &str,
    group_label: &str,
    point_key: &AveragingPointKey,
) -> Result<bool, String> {
    let spec = ctx.spec;
    let visibility_columns = &ctx.visibility_columns;
    let show_flagged = ctx.show_flagged;
    let mixed_uvw = ctx.mixed_uvw;
    let time_antenna = ctx.time_antenna;
    let row_time_value = row.prelude.row_time_value;
    let mut panel_used = false;
    for (y_index, y_axis) in spec.y_axes.iter().copied().enumerate() {
        let (series_key, series_label, color_group) =
            visibility_columns.series_identity(spec, y_index, group_key, group_label);
        let series = panel
            .series
            .entry(series_key)
            .or_insert_with(|| AveragedSeriesAccumulator {
                label: series_label,
                color_group,
                y_axis,
                y_index,
                ..Default::default()
            });
        let key = point_key.for_ordinate(mixed_uvw && y_axis.uses_uvw_metres());
        let accumulator = series.points.entry(key).or_default();
        if show_flagged && !accumulator.accept_visibility_sample(flagged_sample) {
            continue;
        }
        if let Some(weight) = primary_weight {
            let sum = accumulator.combined_primary_weight.get_or_insert(0.0);
            if time_antenna {
                *sum = f64::from(*sum as f32 + weight as f32);
            } else {
                *sum += weight;
            }
        }
        if accumulator.representative.is_none() {
            accumulator.display_channel = bin.display_channel();
            accumulator.representative = Some(MsScatterPointRef {
                row: row.representative_row,
                corr: corr_index,
                chan_start: bin.start,
                chan_end: bin.end,
            });
        }
        let y_samples = visibility_columns.samples(y_index + 1, visibility_grids, buffers, false);
        let mut series_used = !x_samples.values.is_empty() || !y_samples.values.is_empty();
        series_used |= update_visibility_accumulator(
            ctx,
            weights,
            projection,
            flags,
            visibility_grids,
            accumulator,
            bin,
            corr_index,
            y_index,
            x_samples,
            y_samples,
            scalar_weight,
            conjugate,
            flagged_sample,
        );
        if ctx.calibration.is_some()
            && spec.averaging.avgtime.is_some()
            && row.time_group.is_none()
            && !ctx.scalar_intervals
        {
            push_numeric_axis_sample(
                accumulator,
                MsAxis::Time,
                row.shared_time_scope_value.unwrap_or(row_time_value),
            );
            push_time_interval_sample(accumulator, row.prelude.row_interval_value);
        }
        series_used |= apply_axis_samples(
            ctx,
            row,
            accumulator,
            spec.x_axis,
            true,
            flag_samples,
            weight_spectrum_samples,
            sigma_spectrum_samples,
            row_weight,
            row_sigma,
            bin,
        )?;
        series_used |= apply_axis_samples(
            ctx,
            row,
            accumulator,
            y_axis,
            false,
            flag_samples,
            weight_spectrum_samples,
            sigma_spectrum_samples,
            row_weight,
            row_sigma,
            bin,
        )?;
        if series_used {
            panel_used = true;
        }
    }
    Ok(panel_used)
}

#[allow(clippy::too_many_arguments)]
fn update_visibility_accumulator(
    ctx: &AveragedScatterContext<'_>,
    weights: &RowWeights,
    projection: &RowWeightProjection<'_>,
    flags: &ndarray::ArrayView2<'_, bool>,
    visibility_grids: &[ComplexGrid],
    accumulator: &mut AveragedPointAccumulator,
    bin: &ChannelBin,
    corr_index: usize,
    y_index: usize,
    x_samples: VisibilityBinSamples<'_>,
    y_samples: VisibilityBinSamples<'_>,
    scalar_weight: f64,
    conjugate: bool,
    flagged_sample: bool,
) -> bool {
    let visibility_columns = &ctx.visibility_columns;
    let preserve_float_sign =
        |axis| visibility_columns.column_on_axis(axis) == Some(MsDataColumn::Float);
    let mut series_used = !x_samples.values.is_empty() || !y_samples.values.is_empty();
    if ctx.average_operands {
        for (axis, average) in [
            (0, &mut accumulator.x_visibility),
            (y_index + 1, &mut accumulator.y_visibility),
        ] {
            if let Some(grid) = visibility_columns.grid(axis, visibility_grids) {
                series_used |= if ctx.scalar_operands {
                    average.add_scalar_sample(
                        grid,
                        flags,
                        plotms_ordinates::ScalarTimeSample {
                            row_weight: scalar_weight,
                            channel_spectra: ctx.scalar_channels.then_some([
                                weights.axis_weight(ctx, axis),
                                projection
                                    .time_model_weight
                                    .filter(|_| ctx.propagate_channel_weights),
                            ]),
                            conjugate,
                            preserve_float_sign: preserve_float_sign(axis),
                        },
                        corr_index,
                        bin,
                    )
                } else {
                    average.add_vector_time_samples(
                        grid,
                        flags,
                        plotms_ordinates::VectorTimeWeights {
                            spectra: [weights.axis_weight(ctx, axis), projection.time_model_weight],
                            observed_operands: [
                                ctx.axis_weight_kind(axis) == WeightKind::Observed,
                                projection.time_model_kind == Some(WeightKind::Observed),
                            ],
                            primary: projection.time_channel_primary,
                            equal_channel_means: (ctx.time_antenna_channels
                                || ctx.time_spw
                                || ctx.direct_time_projection)
                                && ctx.model_channels_equally,
                        },
                        corr_index,
                        bin,
                        flagged_sample,
                    )
                };
            }
        }
    } else if ctx.scalar_visibility {
        accumulator.x_visibility.add_scalar(
            x_samples,
            scalar_weight,
            conjugate,
            preserve_float_sign(0),
        );
        accumulator.y_visibility.add_scalar(
            y_samples,
            scalar_weight,
            conjugate,
            preserve_float_sign(y_index + 1),
        );
    } else if ctx.average_model_channels_equally {
        for (axis, average) in [
            (0, &mut accumulator.x_visibility),
            (y_index + 1, &mut accumulator.y_visibility),
        ] {
            if let Some(grid) = visibility_columns.grid(axis, visibility_grids) {
                average.add_channel_time_row(grid, flags, corr_index, bin);
            }
        }
    } else {
        accumulator
            .x_visibility
            .add(x_samples, scalar_weight, conjugate, ctx.unbinned_antenna);
        accumulator
            .y_visibility
            .add(y_samples, scalar_weight, conjugate, ctx.unbinned_antenna);
    }
    series_used
}

#[allow(clippy::too_many_arguments)]
fn apply_axis_samples(
    ctx: &AveragedScatterContext<'_>,
    row: &RowProcessor<'_, '_>,
    accumulator: &mut AveragedPointAccumulator,
    axis: MsAxis,
    is_x_axis: bool,
    flag_samples: &[bool],
    weight_spectrum_samples: &[f64],
    sigma_spectrum_samples: &[f64],
    row_weight: f64,
    row_sigma: f64,
    bin: &ChannelBin,
) -> Result<bool, String> {
    let spec = ctx.spec;
    let calibration = ctx.calibration;
    let averaged_row_numbers = ctx.averaged_row_numbers;
    let weighted_time_uvw = ctx.weighted_time_uvw;
    let average_statistics = ctx.average_statistics;
    let spw_average = ctx.spw_average;
    let derived_engine = ctx.derived_engine.as_ref();
    let row_time_value = row.prelude.row_time_value;
    let row_interval_value = row.prelude.row_interval_value;
    let flag_row_value = row.prelude.flag_row_value;
    let field_id_value = row.prelude.field_id_value;
    let antenna1_value = row.antenna1_value;
    let row_uvw_value = row.row_uvw_value;
    let shared_time_scope_value = row.shared_time_scope_value;
    let spectral_context = row.spectral_context.as_ref();
    let compute_axis_sample = |accumulator: &mut AveragedPointAccumulator| -> Result<bool, String> {
        if let Some(value) = compute_axis_value(
            axis,
            VisibilityBinSamples::default(),
            flag_samples,
            weight_spectrum_samples,
            sigma_spectrum_samples,
            flag_row_value,
            row_weight,
            row_sigma,
            field_id_value,
            antenna1_value,
            spec.averaging.scalar,
            bin,
            spectral_context,
            RowCoordinates {
                time: row_time_value,
                interval: None,
                uvw: row_uvw_value,
                observatory_geometry: false,
            },
            derived_engine,
        )? {
            let value = if axis == MsAxis::Time {
                shared_time_scope_value.unwrap_or(value)
            } else {
                value
            };
            push_numeric_axis_sample(accumulator, axis, value);
            if axis == MsAxis::Time {
                push_time_interval_sample(accumulator, row_interval_value);
            }
            Ok(true)
        } else {
            Ok(false)
        }
    };
    let series_used = if is_x_axis {
        match axis {
            MsAxis::Row if averaged_row_numbers.is_some() => true,
            MsAxis::Time if calibration.is_some() && spec.averaging.avgtime.is_some() => true,
            MsAxis::Flag => {
                accumulator.has_flag_samples = true;
                accumulator.any_flag_sample |= flag_samples.iter().any(|flag| *flag);
                true
            }
            MsAxis::FlagRow => {
                accumulator.has_flag_row_samples = true;
                accumulator.any_flag_row |= flag_row_value;
                true
            }
            axis if (weighted_time_uvw && axis.uses_uvw())
                || axis == MsAxis::Interval
                || (average_statistics && axis.is_weight_axis()) =>
            {
                true
            }
            MsAxis::Channel | MsAxis::Frequency if spw_average => true,
            axis if !axis.is_visibility_math() => compute_axis_sample(accumulator)?,
            _ => false,
        }
    } else {
        match axis {
            MsAxis::Time if calibration.is_some() && spec.averaging.avgtime.is_some() => true,
            MsAxis::Flag => {
                accumulator.has_flag_samples = true;
                accumulator.any_flag_sample |= flag_samples.iter().any(|flag| *flag);
                true
            }
            MsAxis::FlagRow => {
                accumulator.has_flag_row_samples = true;
                accumulator.any_flag_row |= flag_row_value;
                true
            }
            axis if (weighted_time_uvw && axis.uses_uvw())
                || axis == MsAxis::Interval
                || (average_statistics && axis.is_weight_axis()) =>
            {
                true
            }
            axis if !axis.is_visibility_math() => compute_axis_sample(accumulator)?,
            _ => false,
        }
    };
    Ok(series_used)
}
