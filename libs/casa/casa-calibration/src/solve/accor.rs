// SPDX-License-Identifier: LGPL-3.0-or-later
//! Normalize sampler amplitudes from antenna autocorrelation spectra.

use std::collections::{BTreeMap, BTreeSet};

use casa_core::Complex32;
use casa_ms::MeasurementSet;

use super::control::SolveControl;
use super::grouping::{
    PriorCalibrationMode, SolveAccumulator, SolveGroupOptions, SolveInputRows,
    build_solve_groups_with_control, correlation_types_for_ddid,
};
use super::kernel::SolutionRow;
use super::writer::write_new_style_gain_caltable;
use super::{
    GainSolveError, GainSolveMode, GainSolveReport, GainSolveRequest, GainType, RefAntSelector,
    SolvedGains,
};
use crate::solve_stats::{IntervalStages, SolveStatsBuilder, ToolSolveActivity};
use crate::{
    output::CalibrationOutputMode, session::prepare_calibration_solve_with_control,
    solve::SelectedData,
};

pub(crate) fn solve(
    ms: &MeasurementSet,
    request: &GainSolveRequest,
    mode: CalibrationOutputMode,
    activity: Option<&mut ToolSolveActivity>,
    legacy_iterator: bool,
    invalid_mode: bool,
    control: SolveControl<'_>,
) -> Result<GainSolveReport, GainSolveError> {
    super::validate_solve_interval(request.solve_interval)?;
    let direct = activity.is_some();
    let mut selection = request.selection.clone();
    if !direct {
        selection.msselect = Some(match selection.msselect {
            Some(expression) => format!("({expression}) && ANTENNA1==ANTENNA2"),
            None => "ANTENNA1==ANTENNA2".into(),
        });
    }
    let input = crate::timing::Phase::start("accor_select_read");
    let context = prepare_calibration_solve_with_control(
        ms,
        &selection,
        if direct {
            &request.refant
        } else {
            &RefAntSelector::Unspecified
        },
        &request.prior_calibration_tables,
        request.parang,
        true,
        (
            PriorCalibrationMode::Accor {
                share_input_flags: !request.correlation_dependent_flags,
            },
            control,
        ),
    )?;
    let groups = build_solve_groups_with_control(
        ms,
        &context.rows,
        context.preapplied_rows.as_ref(),
        &BTreeMap::new(),
        SolveGroupOptions {
            input_rows: match (direct, legacy_iterator) {
                (true, true) => SolveInputRows::LegacyAccor,
                (true, false) => SolveInputRows::AccorTool,
                (false, _) => SolveInputRows::Autocorrelations,
            },
            gain_type: GainType::G,
            model_source: request.model_source,
            point_stokes: request.smodel,
            rotate_model: false,
            solve_interval: request.solve_interval,
            combine: request.combine,
            preaverage_max_span: direct
                .then(|| super::preaverage_span(request.solve_interval, request.preaverage_seconds))
                .flatten(),
            correlation_dependent_flags: request.correlation_dependent_flags,
            robust_seed: false,
            legacy_g_receptors: false,
            channelized: false,
            polynomial_bandpass: false,
        },
        control,
    )?;
    drop(input);
    let fitting = crate::timing::Phase::start("accor_fit");
    let mut solved = SolvedGains {
        rows: Vec::new(),
        refant_id: context.refant_id,
        attempted_spw_ids: BTreeSet::new(),
        channel_selections: context
            .rows
            .iter()
            .filter_map(|row| {
                row.channel_selection
                    .as_ref()
                    .map(|channels| (row.data_spw_id, channels.clone()))
            })
            .collect(),
        selected_data: if direct {
            context.selected_data.clone()
        } else {
            SelectedData::of_autocorrelations(ms, &context.rows)?
        },
        solve_stats: Default::default(),
    };
    let mut stats = if direct {
        Some(SolveStatsBuilder::new(
            2,
            super::spectral_window_ids(ms)?,
            &context.available_antennas,
        ))
    } else {
        None
    };
    let solve_mode = if direct {
        request.solve_mode
    } else {
        GainSolveMode::AmplitudePhase
    };
    for group in groups.into_values() {
        control.check()?;
        if let Some(stats) = &mut stats {
            stats.interval(&IntervalStages::of(&group, 0));
            if !group.gather_attempted() {
                continue;
            }
            if legacy_iterator {
                return Err(GainSolveError::AccorNeedsModernIterator);
            }
        }
        let rows = solve_group(ms, &group, &context.available_antennas, solve_mode, control)?;
        if !rows.is_empty() {
            solved.attempted_spw_ids.insert(group.spw_id);
            solved.rows.extend(rows);
            if let Some(stats) = &mut stats {
                stats.record_success(group.spw_id, true);
            }
        }
    }
    if let Some(mut stats) = stats {
        if invalid_mode && !solved.rows.is_empty() {
            return Err(GainSolveError::AccorInvalidSolveMode);
        }
        super::apply_requested_reference(
            ms,
            &mut solved.rows,
            &request.refant,
            &context,
            &super::LegacyRefantSlots::new(),
        )?;
        if solve_mode != GainSolveMode::AmplitudePhase {
            for row in &mut solved.rows {
                for (gain, &flagged) in row.gains.iter_mut().zip(&row.flags) {
                    if flagged || gain.re == 0. {
                        *gain = Complex32::new(1., 0.);
                    }
                }
            }
        }
        if solve_mode != GainSolveMode::Phase && request.normalize_average_amplitude {
            super::normalize_gain_solution_amplitudes(&mut solved.rows, request.normalization_type);
        }
        super::tally_references(&solved.rows, &mut stats);
        stats.track_activity(activity);
        solved.solve_stats = stats.finish();
    }
    drop(fitting);
    let request = GainSolveRequest {
        gain_type: GainType::G,
        ..request.clone()
    };
    write_new_style_gain_caltable(ms, &request, &solved, (mode, control), "Accor Jones")
}

fn solve_group(
    ms: &MeasurementSet,
    group: &SolveAccumulator,
    antennas: &BTreeSet<i32>,
    mode: GainSolveMode,
    control: SolveControl<'_>,
) -> Result<Vec<SolutionRow>, GainSolveError> {
    // CASA collapses each input buffer before fitting only the first one.
    let Some(first) = group.first_input_buffer() else {
        return Ok(Vec::new());
    };
    let correlation_count = correlation_types_for_ddid(ms, first.1)?.len();
    let origin = group.min_time;
    let (mut offset, mut total) = (0., 0.);
    #[cfg_attr(
        not(feature = "solve-test-hooks"),
        allow(
            clippy::unused_enumerate_index,
            reason = "spectrum indices identify opt-in checkpoints"
        )
    )]
    for (_index, spectrum) in group.delay_spectra().enumerate() {
        control.check()?;
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::AccorSpectrumStarted(
            _index,
        ));
        let weight = spectrum
            .channels()
            .map(|(sum, weight)| {
                if mode == GainSolveMode::Phase && weight > 0. {
                    let amplitude = (sum / weight).norm();
                    if amplitude > 0. {
                        return f64::from(weight * amplitude.powi(2));
                    }
                }
                f64::from(weight)
            })
            .sum::<f64>();
        offset += weight * (spectrum.time_seconds - origin);
        total += weight;
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::AccorSpectrumFinished(
            _index,
        ));
    }
    if !group.attempted && !group.gather_attempted() {
        return Ok(Vec::new());
    }
    let time = if total > 0. {
        origin + offset / total
    } else {
        group.aggregate_time()
    };
    let mut gains = BTreeMap::<i32, [Option<f32>; 2]>::new();
    for spectrum in group.delay_spectra().filter(|spectrum| {
        spectrum.parallel_hand
            && spectrum.antennas.0 == spectrum.antennas.1
            && group.in_first_input_buffer(spectrum.buffer)
    }) {
        control.check()?;
        let Some((sum, weight)) = spectrum.channels().next() else {
            continue;
        };
        if weight > 0. {
            let amplitude = (sum / weight).norm();
            if amplitude.is_finite() && amplitude > 0. {
                gains.entry(spectrum.antennas.0).or_default()[spectrum.receptor] =
                    Some(if mode == GainSolveMode::Phase {
                        1.
                    } else {
                        amplitude.sqrt()
                    });
            }
        }
    }
    antennas
        .iter()
        .map(|&antenna| {
            control.check()?;
            let [first, last] = gains.get(&antenna).copied().unwrap_or_default();
            let second = match correlation_count {
                2 | 4 => last,
                _ => first,
            };
            let second_value = if correlation_count == 1 {
                0.
            } else {
                second.unwrap_or(1.)
            };
            let values = [first.unwrap_or(1.), second_value];
            Ok(SolutionRow {
                time_seconds: time,
                field_id: group.field_id,
                spw_id: group.spw_id,
                antenna_id: antenna,
                scan_number: group.scan_number(),
                observation_id: group.observation_id,
                refant_id: -1,
                gains: values.map(|value| Complex32::new(value, 0.)).to_vec(),
                flags: vec![first.is_none(), second.is_none()],
                param_errors: vec![0.; 2],
                snrs: vec![0.; 2],
                weights: Vec::new(),
            })
        })
        .collect()
}

#[cfg(unix)]
pub(crate) fn solve_msv4(
    path: &std::path::Path,
    request: &GainSolveRequest,
    mode: CalibrationOutputMode,
    control: SolveControl<'_>,
) -> Result<GainSolveReport, GainSolveError> {
    use super::grouping::{all_antenna_ids, resolve_refants};
    use super::observation_gain::{admit_msv2, read_groups_filtered};
    use super::observation_selection::GainObservationSelection;
    use casa_ms::observation_io::with_calibration_observation;
    use casa_observation::ObservationError;

    super::validate_solve_interval(request.solve_interval)?;
    if !matches!(
        request.solve_interval,
        super::GainSolveInterval::Seconds(s) if s.is_finite() && s > 0.0
    ) || !request.prior_calibration_tables.is_empty()
        || request.parang
        || request.combine != super::GainSolveCombine::default()
        || request.correlation_dependent_flags
    {
        return Err(ObservationError::Unsupported {
            what: "MSv4 accor only supports time-interval autocorrelation solves without priors, combine, or parang",
        }
        .into());
    }

    with_calibration_observation(path, admit_msv2, |input| {
        control.check()?;
        if request.model_source == super::GainSolveModelSource::FromMeasurementSet
            && input
                .observation
                .catalogue()
                .partitions
                .iter()
                .any(|partition| partition.data_group("model").is_some())
        {
            return Err(ObservationError::Unsupported {
                what: "MSv4 accor when a model data group is present (#1055)",
            }
            .into());
        }
        let selection = GainObservationSelection::resolve_msv4_field_scan_spw(
            &input,
            &request.selection,
            "MSv4 accor only supports field, scan, and whole-window spw selection",
        )?;
        let refant_id = resolve_refants(input.subtables, &request.refant)?
            .into_iter()
            .next()
            .unwrap_or(-1);
        let available_antennas = all_antenna_ids(input.subtables)?;
        let mut solved = SolvedGains {
            rows: Vec::new(),
            refant_id,
            attempted_spw_ids: BTreeSet::new(),
            channel_selections: BTreeMap::new(),
            selected_data: SelectedData::default(),
            solve_stats: Default::default(),
        };
        let options = SolveGroupOptions {
            input_rows: super::grouping::SolveInputRows::Autocorrelations,
            gain_type: GainType::G,
            model_source: request.model_source,
            point_stokes: request.smodel,
            rotate_model: false,
            solve_interval: request.solve_interval,
            combine: request.combine,
            preaverage_max_span: None,
            correlation_dependent_flags: false,
            robust_seed: false,
            legacy_g_receptors: false,
            channelized: false,
            polynomial_bandpass: false,
        };
        let batch_bytes = input.available_bytes / 2;
        let selected = read_groups_filtered(
            &input,
            batch_bytes,
            options,
            false,
            true,
            &selection,
            control,
            |group| -> Result<(), GainSolveError> {
                control.check()?;
                let rows = solve_group(
                    input.subtables,
                    &group,
                    &available_antennas,
                    GainSolveMode::AmplitudePhase,
                    control,
                )?;
                if !rows.is_empty() {
                    solved.attempted_spw_ids.insert(group.spw_id);
                    solved.rows.extend(rows);
                }
                Ok(())
            },
        )?;
        if selected.is_empty() {
            return Err(GainSolveError::EmptySelection);
        }
        solved.selected_data = selected.finish(input.subtables)?;
        let write_request = GainSolveRequest {
            gain_type: GainType::G,
            ..request.clone()
        };
        write_new_style_gain_caltable(
            input.subtables,
            &write_request,
            &solved,
            (mode, control),
            "Accor Jones",
        )
    })?
}
