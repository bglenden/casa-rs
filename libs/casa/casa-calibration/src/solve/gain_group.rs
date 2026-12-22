// SPDX-License-Identifier: LGPL-3.0-or-later
//! Solve and report one closed gain interval.

use std::collections::BTreeSet;

use super::control::SolveControl;
use super::kernel::solve_group;
use super::{GainSolveError, GainSolveRequest, grouping, kernel};
use crate::solve_stats::{AntennaSolution, IntervalStages, OwnedIntervalStages, SolveStatsBuilder};

#[cfg(test)]
pub(crate) fn solve_closed_group(
    group: &grouping::SolveAccumulator,
    available_antennas: &BTreeSet<i32>,
    request: &GainSolveRequest,
    refant_id: i32,
    correlation_dependent_flags: bool,
) -> Option<Vec<kernel::SolutionRow>> {
    solve_closed_group_with_control(
        group,
        available_antennas,
        request,
        refant_id,
        correlation_dependent_flags,
        SolveControl::default(),
    )
}

/// Solve one finalized interval. Depends only on `group`, so intervals may
/// be solved in any order or in parallel.
pub(super) fn solve_closed_group_with_control(
    group: &grouping::SolveAccumulator,
    available_antennas: &BTreeSet<i32>,
    request: &GainSolveRequest,
    refant_id: i32,
    correlation_dependent_flags: bool,
    control: SolveControl<'_>,
) -> Option<Vec<kernel::SolutionRow>> {
    solve_group(
        group,
        available_antennas,
        request.gain_type,
        request.solve_mode,
        request.min_snr,
        kernel::SolveGraphOptions {
            refant_id,
            min_baselines_per_antenna: request.min_baselines_per_antenna,
            group_seed: None,
            correlation_dependent_flags,
            independent_input_flags: request.correlation_dependent_flags,
            defer_reference: true,
            robustness: request.robustness.enabled().then_some(&request.robustness),
            control,
        },
    )
}

/// Solve and record one finalized interval as it closes (streaming readers).
pub(super) fn solve_group_with_stats(
    group: grouping::SolveAccumulator,
    available_antennas: &BTreeSet<i32>,
    request: &GainSolveRequest,
    refant_id: i32,
    correlation_dependent_flags: bool,
    stats: &mut SolveStatsBuilder,
    control: SolveControl<'_>,
) -> Result<Option<Vec<kernel::SolutionRow>>, GainSolveError> {
    control.check()?;
    let rows = solve_closed_group_with_control(
        &group,
        available_antennas,
        request,
        refant_id,
        correlation_dependent_flags,
        control,
    );
    control.check()?;
    record_group_stages(
        &IntervalStages::of(&group, request.min_baselines_per_antenna),
        rows.as_deref(),
        stats,
    );
    Ok(rows)
}

/// Finalize and solve closed intervals using [`SolveControl::map_groups`],
/// dropping each accumulator as soon as its statistics and rows are ready.
#[allow(clippy::too_many_arguments)]
pub(super) fn solve_closed_groups(
    open_groups: Vec<(
        (grouping::SolveBaseKey, grouping::SolveBucketKey),
        grouping::SolveAccumulator,
    )>,
    available_antennas: &BTreeSet<i32>,
    request: &GainSolveRequest,
    refant_id: i32,
    correlation_dependent_flags: bool,
    stats: &mut SolveStatsBuilder,
    control: SolveControl<'_>,
) -> Result<Vec<kernel::SolutionRow>, GainSolveError> {
    let solved = control.map_groups(
        open_groups,
        || (),
        |(), ((base_key, bucket_key), mut group)| {
            group.finalize(
                request.solve_mode,
                request.robustness.enabled(),
                false,
                control,
            )?;
            super::trace::trace_group(control.trace_path, &base_key, &bucket_key, &group, request);
            let stages = OwnedIntervalStages::of(&group, request.min_baselines_per_antenna);
            let rows = solve_closed_group_with_control(
                &group,
                available_antennas,
                request,
                refant_id,
                correlation_dependent_flags,
                control,
            );
            control.check()?;
            if let Some(rows) = &rows {
                super::trace::trace_solution_rows(
                    control.trace_path,
                    &base_key,
                    &bucket_key,
                    rows,
                    request,
                    refant_id,
                );
            }
            Ok::<_, GainSolveError>((stages, rows))
        },
    )?;
    let mut solution_rows = Vec::new();
    for (stages, rows) in solved {
        record_group_stages(&stages.as_ref(), rows.as_deref(), stats);
        solution_rows.extend(rows.into_iter().flatten());
    }
    Ok(solution_rows)
}

fn record_group_stages(
    stages: &IntervalStages<'_>,
    rows: Option<&[kernel::SolutionRow]>,
    stats: &mut SolveStatsBuilder,
) {
    stats.interval(stages);
    let Some(rows) = rows else { return };
    stats.record_success(stages.spw_id, true);
    stats.solutions(
        stages.spw_id,
        rows.iter().map(|row| AntennaSolution {
            antenna_id: row.antenna_id,
            passed: row.flags.iter().map(|flagged| !flagged).collect(),
        }),
    );
}

#[cfg(test)]
pub(crate) fn solve_gain(
    ms: &casa_ms::MeasurementSet,
    request: &GainSolveRequest,
    mode: crate::output::CalibrationOutputMode,
    activity: Option<&mut crate::solve_stats::ToolSolveActivity>,
    legacy_iterator: bool,
) -> Result<super::GainSolveReport, GainSolveError> {
    super::solve_gain_with_control(
        ms,
        request,
        mode,
        activity,
        legacy_iterator,
        SolveControl::default(),
    )
}
