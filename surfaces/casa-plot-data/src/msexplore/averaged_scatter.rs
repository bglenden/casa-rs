// SPDX-License-Identifier: LGPL-3.0-or-later

use super::averaged_scatter_rows::run_averaged_rows;
use super::averaged_scatter_setup::*;
use super::averaged_scatter_types::*;
use super::*;

pub(super) fn build_generic_visibility_scatter_with_averaging(
    ms: &MeasurementSet,
    selection: &MsSelection,
    spec: &MsPlotSpec,
    point_budget: &mut PointBudget,
    calibration: Option<&PlotMsInput<'_>>,
) -> Result<MsPlotPayload, String> {
    let setup = build_averaged_scatter_setup(ms, selection, spec, calibration)?;
    let AveragedScatterSetup {
        context,
        mut descriptions,
        mut state,
    } = setup;
    run_averaged_rows(&context, &mut state, &mut descriptions)?;
    finish_averaged_scatter(context, state, point_budget)
}

fn finish_averaged_scatter(
    ctx: AveragedScatterContext<'_>,
    state: AveragedScatterState,
    point_budget: &mut PointBudget,
) -> Result<MsPlotPayload, String> {
    let retain_empty_panel = ctx.average_operands
        || ctx.symbols.is_some()
        || ctx.spw_average
        || ctx.antenna_channels
        || ctx.scalar_antenna_time
        || ctx.retain_empty_ordinate_list
        || ctx.iterated_ordinate_list
        || (ctx.scalar_average
            && ctx.spec.secondary_y_axis().is_some()
            && ctx.iteraxis.is_none()
            && plotms_columns::uses_ordinary_time_visibility(ctx.spec))
        || (ctx.scalar_average && ctx.collapse_baselines)
        || (ctx.combined_vector_average && !ctx.collapse_baselines && ctx.iteraxis.is_none());
    AveragedScatterOutput {
        inputs: AveragedProjectionInputs {
            ms: ctx.ms,
            spec: ctx.spec,
            calibration: ctx.calibration,
            time_bins: ctx.time_bins,
            phase_shift: ctx.phase_shift,
            averaged_row_numbers: ctx.averaged_row_numbers,
            data_description: ctx.data_description,
            selected_data_desc_ids: &ctx.selected_data_desc_ids,
            selected_field_ids: &ctx.selected_field_ids,
            selected_times: &ctx.selected_times,
            derived_engine: ctx.derived_engine,
            requested_freqframe: ctx.requested_freqframe,
            time_reporting_frame: ctx.time_reporting_frame,
            time_bounds: state.time_bounds,
            scalar_time_bounds: state.scalar_time_bounds,
            time_spectra: state.time_spectra,
            uv_selections: state.uv_selections,
            clear_uv_channels: state.clear_uv_channels,
            average_statistics: ctx.average_statistics,
            collapsed_uv: ctx.collapsed_uv || ctx.mixed_uvw,
            uv_channels: ctx.uv_channels,
            scalar_intervals: ctx.scalar_intervals,
            scalar_visibility: ctx.scalar_visibility,
            weighted_time_uvw: ctx.weighted_time_uvw,
            time_wavelengths: ctx.time_wavelengths,
            time_reporting_axes: ctx.time_reporting_axes,
        },
        row_numbers: &ctx.row_numbers,
        visibility_columns: &ctx.visibility_columns,
        selected_scan_numbers: &ctx.selected_scan_numbers,
        field: ctx.field,
        scalar_spans: ctx.scalar_spans,
        averaged_antenna_color: ctx.averaged_antenna_color,
        antenna_correlation_conflict: state.antenna_correlation_conflict,
        time_baseline_stats: state.time_baseline_stats,
        spw_groups: state.spw_groups,
        averaged_rows: state.averaged_rows,
        time_uvws: state.time_uvws,
        time_statistics: state.time_statistics,
        panel_order: state.panel_order,
        panels: state.panels,
        contributing_rows: state.contributing_rows,
        symbols: ctx.symbols,
        iteraxis: ctx.iteraxis,
        extended_derived: ctx.extended_derived,
        direct_time_projection: ctx.direct_time_projection,
        time_antenna: ctx.time_antenna,
        time_spw: ctx.time_spw,
        spw_antenna: ctx.spw_antenna,
        spw_baseline: ctx.spw_baseline,
        scalar_average: ctx.scalar_average,
        spw_average: ctx.spw_average,
        antenna_average: ctx.antenna_average,
        spans_scan_or_field: ctx.spans_scan_or_field,
        vector_span_models: ctx.vector_span_models,
        paged_iteration: ctx.paged_iteration,
        show_flagged: ctx.show_flagged,
        retain_empty_panel,
        sort_series: ctx.time_weight_kinds.is_some()
            || ctx.collapse_baselines
            || ctx.scalar_average
            || ctx.antenna_average
            || ctx.spw_average,
        combined_vector_average: ctx.combined_vector_average,
    }
    .build(point_budget)
}
