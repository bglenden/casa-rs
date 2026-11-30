// SPDX-License-Identifier: LGPL-3.0-or-later
//! Allocations owned by each retained Multi-MS member report.

use std::mem::size_of;

use casa_ms::MsSelection;

use crate::callib::{CallibraryContextMap, CallibraryOptions};
use crate::execute::ApplyExecutionReport;
use crate::model::CalibrationTableSummary;
use crate::plan::{
    ApplyCalibrationTablePlan, ApplyChannelSelection, ApplyPlan, GainFieldSelector,
    SpectralWindowPlan,
};

pub(super) fn retained_plan_bytes(plan: &ApplyPlan) -> usize {
    let channel_bytes = plan.channel_selections.values().map(|channels| {
        // Allow for the map node, spare key/value slots and child links.
        let node =
            16 * (size_of::<i32>() + size_of::<ApplyChannelSelection>() + size_of::<usize>());
        sum([
            node,
            vec_bytes(&channels.indices),
            vec_bytes(&channels.frequencies_hz),
        ])
    });
    sum([
        size_of::<ApplyExecutionReport>(),
        plan.measurement_set_path
            .as_ref()
            .map_or(0, |path| path.capacity()),
        vec_bytes(&plan.selected_rows),
        vec_bytes(&plan.selected_field_ids),
        vec_bytes(&plan.selected_data_desc_ids),
        vec_bytes(&plan.selected_data_spw_ids),
        sum(channel_bytes),
        spectral_windows(&plan.measurement_set_spectral_windows),
        vec_bytes(&plan.calibration_tables),
        sum(plan.calibration_tables.iter().map(calibration_table)),
    ])
}

fn calibration_table(table: &ApplyCalibrationTablePlan) -> usize {
    let spec = &table.spec;
    let applicable = table.applicable_row_indices.as_ref().map_or(0, vec_bytes);
    let resolved = table
        .resolved_gainfields
        .iter()
        .map(|field| sum([gainfield(&field.selector), string(&field.field_name)]));
    let nearest = table.resolved_nearest_gainfields.iter().map(|field| {
        sum([
            string(&field.measurement_set_field_name),
            string(&field.calibration_field_name),
        ])
    });
    sum([
        spec.path.capacity(),
        vec_bytes(&spec.apply_to.field_ids),
        vec_bytes(&spec.apply_to.spectral_window_ids),
        vec_bytes(&spec.apply_to.observation_ids),
        spec.callibrary.as_ref().map_or(0, callibrary),
        spec.gainfield.as_ref().map_or(0, gainfield),
        vec_bytes(&spec.spwmap),
        applicable,
        vec_bytes(&table.unavailable_row_indices),
        summary(&table.summary),
        vec_bytes(&table.resolved_gainfields),
        sum(resolved),
        vec_bytes(&table.resolved_nearest_gainfields),
        sum(nearest),
        vec_bytes(&table.spw_mapping),
        spectral_windows(&table.calibration_spectral_windows),
    ])
}

fn callibrary(library: &CallibraryOptions) -> usize {
    let MsSelection {
        selectdata: _,
        field,
        spw,
        timerange,
        uvrange,
        antenna,
        scan,
        correlation,
        array,
        observation,
        intent,
        feed,
        data_description,
        state,
        msselect,
    } = &library.selection;
    let selection = [
        field,
        spw,
        timerange,
        uvrange,
        antenna,
        scan,
        correlation,
        array,
        observation,
        intent,
        feed,
        data_description,
        state,
        msselect,
    ];
    let context_map = |map: &CallibraryContextMap| match map {
        CallibraryContextMap::Indices(ids) => vec_bytes(ids),
        CallibraryContextMap::All | CallibraryContextMap::SelfMap => 0,
    };
    sum([
        library.table_name.capacity(),
        library
            .interpolation
            .as_ref()
            .map_or(0, |(time, frequency)| {
                time.capacity().saturating_add(frequency.capacity())
            }),
        sum(selection.into_iter().map(string)),
        vec_bytes(&library.field_map),
        context_map(&library.observation_map),
        context_map(&library.scan_map),
        vec_bytes(&library.antenna_map),
        library.reach.capacity(),
    ])
}

fn summary(summary: &CalibrationTableSummary) -> usize {
    let keywords = &summary.keywords;
    let column = &summary.parameter_column;
    let subtables = summary.subtables.iter().map(|table| {
        sum([
            table.name.capacity(),
            string(&table.stored_reference),
            table
                .resolved_path
                .as_ref()
                .map_or(0, |path| path.capacity()),
            string(&table.open_error),
        ])
    });
    sum([
        summary.path.capacity(),
        summary.table_type.capacity(),
        summary.table_subtype.capacity(),
        vec_bytes(&summary.columns),
        sum(summary.columns.iter().map(String::capacity)),
        string(&keywords.par_type),
        string(&keywords.vis_cal),
        string(&keywords.ms_name),
        string(&keywords.pol_basis),
        string(&keywords.casa_version),
        vec_bytes(&summary.subtables),
        sum(subtables),
        string(&column.parameter_column),
        string(&column.parameter_primitive_type),
        column.first_cell_shape.as_ref().map_or(0, vec_bytes),
        vec_bytes(&summary.field_ids),
        vec_bytes(&summary.spectral_window_ids),
        vec_bytes(&summary.antenna1_ids),
        vec_bytes(&summary.antenna2_ids),
        vec_bytes(&summary.observation_ids),
        vec_bytes(&summary.issues),
        sum(summary.issues.iter().map(|issue| {
            issue
                .code
                .capacity()
                .saturating_add(issue.message.capacity())
        })),
    ])
}

fn spectral_windows(windows: &Vec<SpectralWindowPlan>) -> usize {
    sum([
        vec_bytes(windows),
        sum(windows
            .iter()
            .map(|window| vec_bytes(&window.channel_frequencies_hz))),
    ])
}

fn gainfield(selector: &GainFieldSelector) -> usize {
    match selector {
        GainFieldSelector::Expression(expression) => expression.capacity(),
        GainFieldSelector::FieldId(_) | GainFieldSelector::Nearest => 0,
    }
}

fn string(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::capacity)
}

fn vec_bytes<T>(values: &Vec<T>) -> usize {
    values.capacity().saturating_mul(size_of::<T>())
}

fn sum(values: impl IntoIterator<Item = usize>) -> usize {
    values.into_iter().fold(0, usize::saturating_add)
}
