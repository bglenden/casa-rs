// SPDX-License-Identifier: LGPL-3.0-or-later
//! Time-binned point-source bandpass through observation batches.

use std::collections::BTreeMap;
use std::path::Path;

use casa_ms::MeasurementSet;
use casa_ms::observation_io::{CalibrationObservation, is_msv4_store, with_bandpass_observation};
use casa_observation::ObservationError;

use crate::output::CalibrationOutputMode;
use crate::solve::control::SolveControl;
use crate::solve::grouping::{SolveGroupOptions, SolveInputRows, all_antenna_ids, resolve_refants};
use crate::solve::observation_gain::{
    admit_msv2, read_groups, supports_point_source_bins, unrepresented_layout,
};
use crate::solve::observation_selection::GainObservationSelection;

use crate::solve::{GainSolveCombine, GainSolveError, GainType, RefAntSelector};
use crate::solve_stats::SolveStats;

use super::{
    BandpassIntervals, BandpassSolveCombine, BandpassSolveControls, BandpassSolveError,
    BandpassSolveReport, BandpassSolveRequest, BandpassType, empty_report,
    validate_bandpass_request, validate_output_not_overlapping_ms, write_bandpass_caltable,
};

pub(crate) fn supports(request: &BandpassSolveRequest, mode: CalibrationOutputMode) -> bool {
    request.band_type == BandpassType::B
        && mode != CalibrationOutputMode::Append
        && request.combine == BandpassSolveCombine::default()
        && request.frequency_interval.is_none()
        && !request.parang
        && !request.correlation_dependent_flags
        && !request.normalize_average_amplitude
        && request.prior_calibration_tables.is_empty()
        && request.cuts.is_some_and(|cuts| cuts.fill_gaps == 0)
        && supports_point_source_bins(
            &request.selection,
            request.solve_interval,
            request.model_source,
            request.smodel,
        )
}

pub(crate) fn solve(
    path: &Path,
    request: &BandpassSolveRequest,
    mode: CalibrationOutputMode,
    controls: BandpassSolveControls,
    control: SolveControl<'_>,
) -> Result<Option<BandpassSolveReport>, BandpassSolveError> {
    validate_bandpass_request(request)?;
    validate_output_not_overlapping_ms(path, &request.output_table)?;
    let is_msv4 = is_msv4_store(path);
    // Keep MSv2 scan solves on their existing iterator and grouping rules.
    if !is_msv4 && request.solve_interval == crate::solve::GainSolveInterval::Infinite {
        return Ok(None);
    }
    let opening = crate::timing::Phase::start("bandpass_observation_open");
    let read = with_bandpass_observation(path, admit_bandpass_msv2, |input| {
        drop(opening);
        control.check()?;
        if !is_msv4
            && input
                .observation
                .catalogue()
                .fields
                .iter()
                .any(|field| field.ephemeris.is_some())
        {
            return Ok(None);
        }
        let Some(selection) =
            GainObservationSelection::resolve_for_store(&input, &request.selection, is_msv4)
                .map_err(BandpassSolveError::from)?
        else {
            return Ok(None);
        };
        let budget = input
            .available_bytes
            .saturating_sub(selection.retained_bytes());
        if let Some(what) = unrepresented_layout(
            input.observation.catalogue(),
            input.partitions,
            budget,
            &selection,
        )
        .map_err(GainSolveError::from)?
        {
            return if is_msv4 {
                Err(GainSolveError::from(ObservationError::Unsupported { what }).into())
            } else {
                Ok(None)
            };
        }
        solve_open(
            path, request, mode, controls, &input, &selection, budget, control,
        )
        .map(Some)
    });
    match read {
        Ok(Err(BandpassSolveError::SharedSolve(
            GainSolveError::ResolveRefAnt { .. } | GainSolveError::EmptySelection,
        ))) if !is_msv4 => Ok(None),
        Ok(outcome) => outcome,
        Err(ObservationError::Unsupported { .. } | ObservationError::InvalidStore { .. })
            if !is_msv4 =>
        {
            Ok(None)
        }
        Err(error) => Err(GainSolveError::from(error).into()),
    }
}

fn admit_bandpass_msv2(ms: &MeasurementSet) -> Result<(), ObservationError> {
    if ms.main_table().schema().is_some_and(|schema| {
        !schema.contains_column("DATA") && schema.contains_column("FLOAT_DATA")
    }) {
        return Err(ObservationError::Unsupported {
            what: "FLOAT_DATA-only MSv2 bandpass through the observation solve",
        });
    }
    admit_msv2(ms)
}

#[allow(clippy::too_many_arguments)]
fn solve_open(
    path: &Path,
    request: &BandpassSolveRequest,
    mode: CalibrationOutputMode,
    controls: BandpassSolveControls,
    input: &CalibrationObservation<'_>,
    filter: &GainObservationSelection,
    batch_bytes: usize,
    control: SolveControl<'_>,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    validate_bandpass_request(request)?;
    let ms = input.subtables;
    let (refants, skip) = match resolve_refants(ms, &request.refant) {
        Ok(refants) => (refants, false),
        Err(GainSolveError::ResolveRefAnt { .. })
            if input.is_msv4 && matches!(request.refant, RefAntSelector::Expression { .. }) =>
        {
            (Vec::new(), true)
        }
        Err(error) => return Err(error.into()),
    };
    let mut refants = refants.into_iter();
    let refant_id = refants.next().unwrap_or(-1);
    let antennas = all_antenna_ids(ms)?;
    let mut solver = BandpassIntervals::new(ms, request, controls, &antennas, refant_id, false)?;
    let options = group_options(request, controls);
    let selection = read_groups(
        input,
        batch_bytes,
        options,
        input.is_msv4,
        filter,
        control,
        |group| {
            if skip {
                Ok(())
            } else {
                solver.solve(group, control)
            }
        },
    )?;
    control.check()?;
    if selection.is_empty() {
        if input.is_msv4 && filter.has_any() {
            let full_selection = read_groups(
                input,
                batch_bytes,
                options,
                true,
                &GainObservationSelection::default(),
                control,
                |_| Ok::<(), BandpassSolveError>(()),
            )?;
            return Ok(BandpassSolveReport {
                selection_failed: true,
                ..empty_report(
                    request,
                    -1,
                    full_selection.finish(ms)?,
                    SolveStats::default(),
                )
            });
        }
        return Err(GainSolveError::EmptySelection.into());
    }
    let selected_data = selection.finish(ms)?;
    if skip {
        return Ok(empty_report(
            request,
            -1,
            selected_data,
            SolveStats::default(),
        ));
    }
    if solver.rows.is_empty() {
        return Ok(empty_report(
            request,
            refant_id,
            selected_data,
            solver.stats.finish(),
        ));
    }
    solver.finish_channelized(ms, refants.collect())?;
    // Admission selects every channel and keeps each window separate. The
    // writer uses the observation namespace's full spectral-window grid.
    let report = write_bandpass_caltable(
        (ms, Some(path)),
        request,
        refant_id,
        &solver.rows,
        &BTreeMap::new(),
        &[],
        (mode, control),
    )?;
    Ok(BandpassSolveReport {
        selected_data,
        solve_stats: solver.stats.finish(),
        ..report
    })
}

fn group_options(
    request: &BandpassSolveRequest,
    controls: BandpassSolveControls,
) -> SolveGroupOptions {
    SolveGroupOptions {
        input_rows: SolveInputRows::Interferometry,
        gain_type: GainType::G,
        model_source: request.model_source,
        point_stokes: request.smodel,
        rotate_model: false,
        solve_interval: request.solve_interval,
        combine: GainSolveCombine::default(),
        legacy_g_receptors: false,
        channelized: true,
        polynomial_bandpass: false,
        preaverage_max_span: crate::solve::preaverage_span(
            request.solve_interval,
            controls.preaverage_seconds,
        ),
        robust_seed: false,
        correlation_dependent_flags: false,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use casa_core::{ArrayValue, Value};
    use casa_tables::{Table, TableOptions};

    use crate::bandpass::BandpassSolveCuts;
    use crate::solve::observation_gain::tests::{one_integration_bytes, trial_ms};
    use crate::solve::{GainSolveInterval, GainSolveModelSource};

    use super::*;

    pub(crate) fn point_source_request(output_table: std::path::PathBuf) -> BandpassSolveRequest {
        BandpassSolveRequest {
            selection: Default::default(),
            output_table,
            refant: RefAntSelector::Expression {
                selection: "0".to_owned(),
                strict: false,
            },
            prior_calibration_tables: vec![],
            parang: false,
            combine: BandpassSolveCombine::default(),
            band_type: BandpassType::B,
            normalize_average_amplitude: false,
            amplitude_degree: 3,
            phase_degree: 3,
            model_source: GainSolveModelSource::PointSource,
            solve_interval: GainSolveInterval::Seconds(60.0),
            frequency_interval: None,
            correlation_dependent_flags: false,
            smodel: [1.0, 0.0, 0.0, 0.0],
            cuts: Some(BandpassSolveCuts {
                min_baselines_per_antenna: 2,
                ..BandpassSolveCuts::CASA_DEFAULTS
            }),
        }
    }

    #[cfg(feature = "solve-test-hooks")]
    #[test]
    #[ignore = "requires the independent interleaved-window XRADIO fixture"]
    fn measure_msv4_bandpass_aggregation() {
        use std::cell::RefCell;
        use std::rc::Rc;
        use std::time::Instant;

        use crate::solve_test_hooks::{Checkpoint, with_observer};
        use serde_json::json;

        let path = std::path::PathBuf::from(std::env::var_os("CASA_RS_AGGREGATE_INPUT").unwrap());
        let output =
            std::path::PathBuf::from(std::env::var_os("CASA_RS_AGGREGATE_OUTPUT").unwrap());
        let batch = std::env::var("CASA_RS_AGGREGATE_BATCH").unwrap();
        assert!(batch == "small" || batch == "large");
        let trace = std::env::var_os("CASA_RS_AGGREGATE_TRACE").is_some();
        assert!(is_msv4_store(&path));
        let mut request = point_source_request(output);
        if let Ok(snr) = std::env::var("CASA_RS_AGGREGATE_MIN_SNR") {
            request.cuts.as_mut().unwrap().min_snr = snr.parse().unwrap();
        }
        let events = Rc::new(RefCell::new(Vec::with_capacity(4)));
        let measured = Rc::clone(&events);
        if trace {
            eprintln!("bandpass_aggregation_solve_begin");
        }
        let start = Instant::now();
        let report = with_observer(
            move |event| {
                match event {
                    Checkpoint::ObservationReadStarted(partition, ..) => {
                        if trace {
                            eprintln!("bandpass_aggregation_begin {partition}");
                        }
                    }
                    Checkpoint::ObservationReadFinished(partition, _) => {
                        if trace {
                            eprintln!("bandpass_aggregation_end {partition}");
                        }
                    }
                    _ => return,
                }
                measured.borrow_mut().push(event);
            },
            batch == "small",
            || {
                solve(
                    &path,
                    &request,
                    CalibrationOutputMode::Create,
                    BandpassSolveControls::default(),
                    SolveControl::default(),
                )
                .expect("channelized observation solve")
                .expect("shared observation route")
            },
        );
        let seconds = start.elapsed().as_secs_f64();
        if trace {
            eprintln!("bandpass_aggregation_solve_end");
        }
        assert_eq!(report.solution_row_count, 20);
        assert_eq!(report.spectral_window_ids.len(), 2);
        let parts = events.borrow();
        assert_eq!(parts.len(), 4);
        let counters = parts.as_chunks::<2>().0.iter().map(|pair| {
            let [Checkpoint::ObservationReadStarted(partition, budget, batch_cap),
                 Checkpoint::ObservationReadFinished(finished, io)] = pair else {
                panic!("unexpected observation checkpoints: {pair:?}");
            };
            assert_eq!(partition, finished);
            assert_eq!(io.batches, if batch == "small" { 12 } else { 1 });
            json!({
                "partition": partition, "admitted_bytes": budget, "batch_cap": batch_cap,
                "batches": io.batches, "variable_reads": io.read_calls,
                "modeled_decode_units": io.decode_units, "delivered_bytes": io.delivered_bytes,
                "adapter_copied_elements": io.copied_elements, "buffer_growths": io.buffer_growths,
            })
        }).collect::<Vec<_>>();
        println!(
            "bandpass_aggregation {}",
            json!({
                "batch": batch, "solve_seconds": seconds, "partitions": counters, "report": report,
            })
        );
    }

    #[test]
    fn bandpass_keeps_channelized_bins_across_read_fragments() {
        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");
        let mut request = point_source_request(root.path().join("whole.cal"));
        with_bandpass_observation(&path, admit_bandpass_msv2, |input| {
            let controls = BandpassSolveControls::default();
            let mode = CalibrationOutputMode::Create;
            let all = GainObservationSelection::default();
            let whole = solve_open(
                &path,
                &request,
                mode,
                controls,
                &input,
                &all,
                input.available_bytes,
                Default::default(),
            )
            .unwrap();
            request.output_table = root.path().join("split.cal");
            let split = solve_open(
                &path,
                &request,
                mode,
                controls,
                &input,
                &all,
                one_integration_bytes(&input),
                Default::default(),
            )
            .unwrap();
            assert_eq!(whole.selected_data, split.selected_data);
            assert_eq!(whole.solve_stats, split.solve_stats);
            assert_eq!(whole.solution_row_count, 10);
            assert_eq!(whole.channel_count, 8);
            let whole = Table::open(TableOptions::new(whole.output_table)).unwrap();
            let split = Table::open(TableOptions::new(split.output_table)).unwrap();
            for (whole, split) in whole.rows().unwrap().iter().zip(split.rows().unwrap()) {
                for column in [
                    "TIME",
                    "FIELD_ID",
                    "SPECTRAL_WINDOW_ID",
                    "ANTENNA1",
                    "ANTENNA2",
                    "INTERVAL",
                    "SCAN_NUMBER",
                    "OBSERVATION_ID",
                    "FLAG",
                ] {
                    assert_eq!(whole.get(column), split.get(column), "{column}");
                }
                for column in ["CPARAM", "PARAMERR", "SNR"] {
                    let (squared_difference, squared_reference): (f64, f64) =
                        match (whole.get(column), split.get(column)) {
                            (
                                Some(Value::Array(ArrayValue::Complex32(a))),
                                Some(Value::Array(ArrayValue::Complex32(b))),
                            ) => a
                                .iter()
                                .zip(b)
                                .map(|(x, y)| {
                                    (f64::from((*x - *y).norm_sqr()), f64::from(x.norm_sqr()))
                                })
                                .fold((0., 0.), |(d, r), (x, y)| (d + x, r + y)),
                            (
                                Some(Value::Array(ArrayValue::Float32(a))),
                                Some(Value::Array(ArrayValue::Float32(b))),
                            ) => a
                                .iter()
                                .zip(b)
                                .map(|(&x, &y)| {
                                    ((f64::from(x) - f64::from(y)).powi(2), f64::from(x).powi(2))
                                })
                                .fold((0., 0.), |(d, r), (x, y)| (d + x, r + y)),
                            _ => panic!("missing {column} array"),
                        };
                    assert!(squared_difference <= squared_reference * 1e-12, "{column}");
                }
            }
        })
        .unwrap();
    }

    #[test]
    fn bandpass_selects_field_scan_and_spw_across_fragments_and_skips_missing_refant() {
        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");
        let whole_cal = root.path().join("whole.cal");
        let split_cal = root.path().join("split.cal");
        let mut request = point_source_request(whole_cal.clone());
        request.selection.field = Some("trial*".to_owned());
        request.selection.scan = Some("1".to_owned());
        request.selection.spw = Some("0:0~7".to_owned());

        let direct = solve(
            &path,
            &request,
            CalibrationOutputMode::Create,
            BandpassSolveControls::default(),
            SolveControl::default(),
        )
        .unwrap()
        .expect("admitted on shared observation path");
        assert_eq!(direct.solution_row_count, 10);
        assert_eq!(direct.spectral_window_ids, vec![0]);

        with_bandpass_observation(&path, admit_bandpass_msv2, |input| {
            let filter = GainObservationSelection::resolve(&input, &request.selection).unwrap();
            request.output_table = split_cal.clone();
            let split = solve_open(
                &path,
                &request,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                &input,
                &filter,
                one_integration_bytes(&input) + 512,
                Default::default(),
            )
            .unwrap();
            assert_eq!(direct.selected_data, split.selected_data);
            assert_eq!(direct.solve_stats, split.solve_stats);
            assert_eq!(split.solution_row_count, 10);

            let mut missing_scan = request.clone();
            missing_scan.output_table = root.path().join("empty.cal");
            missing_scan.selection.scan = Some("99".to_owned());
            assert!(matches!(
                GainObservationSelection::resolve(&input, &missing_scan.selection),
                Err(GainSolveError::ObservationSelector {
                    parameter: "scan",
                    ..
                })
            ));
            assert!(
                GainObservationSelection::resolve_for_store(&input, &missing_scan.selection, false)
                    .unwrap()
                    .is_none()
            );

            // Missing refant on MSv4 returns selected_data without writing a table.
            let mut missing_refant = request.clone();
            missing_refant.output_table = root.path().join("skipped.cal");
            missing_refant.refant = RefAntSelector::Expression {
                selection: "MISSING".to_owned(),
                strict: false,
            };
            let msv4_input = CalibrationObservation {
                observation: input.observation,
                subtables: input.subtables,
                partitions: input.partitions,
                is_msv4: true,
                available_bytes: input.available_bytes,
            };
            let report = solve_open(
                &path,
                &missing_refant,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                &msv4_input,
                &filter,
                input.available_bytes,
                Default::default(),
            )
            .unwrap();
            assert_eq!(report.solution_row_count, 0);
            assert_eq!(report.selected_data, direct.selected_data);
            assert!(!missing_refant.output_table.exists());
        })
        .unwrap();
    }

    #[test]
    fn bandpass_subsets_multi_spw_across_fragments_and_skips_disjoint_intersection() {
        use casa_core::{ScalarValue, Value};

        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");
        {
            let sub = path.join("FIELD");
            let mut tbl = Table::open(TableOptions::new(&sub)).unwrap();
            let row = tbl.rows().unwrap()[0].clone();
            tbl.add_row(row).unwrap();
            tbl.cell_accessor_mut(1, "NAME")
                .and_then(|mut c| c.set(Value::Scalar(ScalarValue::String("second-field".into()))))
                .unwrap();
            tbl.save(TableOptions::new(&sub)).unwrap();
        }
        {
            let sub = path.join("SPECTRAL_WINDOW");
            let mut tbl = Table::open(TableOptions::new(&sub)).unwrap();
            let row = tbl.rows().unwrap()[0].clone();
            tbl.add_row(row).unwrap();
            tbl.cell_accessor_mut(1, "NAME")
                .and_then(|mut c| c.set(Value::Scalar(ScalarValue::String("high_band".into()))))
                .unwrap();
            tbl.save(TableOptions::new(&sub)).unwrap();
        }
        {
            let sub = path.join("DATA_DESCRIPTION");
            let mut tbl = Table::open(TableOptions::new(&sub)).unwrap();
            let row = tbl.rows().unwrap()[0].clone();
            tbl.add_row(row).unwrap();
            tbl.cell_accessor_mut(1, "SPECTRAL_WINDOW_ID")
                .and_then(|mut c| c.set(Value::Scalar(ScalarValue::Int32(1))))
                .unwrap();
            tbl.save(TableOptions::new(&sub)).unwrap();
        }
        {
            let mut tbl = Table::open(TableOptions::new(&path)).unwrap();
            let rows = tbl.rows().unwrap().len();
            let per_time = rows / 12;
            for r in 0..rows {
                let pos = (r / per_time) % 4;
                let (field, scan, ddid) = ([0, 1, 0, 1][pos], [1, 2, 1, 2][pos], [0, 0, 1, 1][pos]);
                for (col, val) in [
                    ("FIELD_ID", field),
                    ("SCAN_NUMBER", scan),
                    ("DATA_DESC_ID", ddid),
                ] {
                    tbl.cell_accessor_mut(r, col)
                        .and_then(|mut c| c.set(Value::Scalar(ScalarValue::Int32(val))))
                        .unwrap();
                }
            }
            tbl.save(TableOptions::new(&path)).unwrap();
        }

        let mut request = point_source_request(root.path().join("subset.cal"));
        request.solve_interval = GainSolveInterval::Seconds(15.0);
        request.selection.field = Some("trial*".to_owned());
        request.selection.scan = Some("1".to_owned());
        request.selection.spw = Some("high_band".to_owned());

        let direct = solve(
            &path,
            &request,
            CalibrationOutputMode::Create,
            BandpassSolveControls::default(),
            SolveControl::default(),
        )
        .unwrap()
        .expect("admitted on shared observation path");
        assert_eq!(direct.solution_row_count, 15);
        assert_eq!(direct.field_ids, vec![0]);
        assert_eq!(direct.spectral_window_ids, vec![1]);
        assert_eq!(direct.selected_data.fields, vec![0]);
        assert_eq!(direct.selected_data.scans, vec![1]);
        assert_eq!(direct.selected_data.spectral_windows, vec![1]);

        with_bandpass_observation(&path, admit_bandpass_msv2, |input| {
            let filter = GainObservationSelection::resolve(&input, &request.selection).unwrap();
            request.output_table = root.path().join("split.cal");
            let split = solve_open(
                &path,
                &request,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                &input,
                &filter,
                one_integration_bytes(&input) + 512,
                Default::default(),
            )
            .unwrap();
            assert_eq!(split.solution_row_count, 15);
            assert_eq!(split.selected_data, direct.selected_data);
            assert_eq!(split.solve_stats, direct.solve_stats);

            let mut disjoint = request.clone();
            disjoint.output_table = root.path().join("disjoint.cal");
            disjoint.selection.field = Some("trial*".to_owned());
            disjoint.selection.scan = Some("2".to_owned());
            disjoint.selection.spw = None;
            let disjoint_filter =
                GainObservationSelection::resolve(&input, &disjoint.selection).unwrap();
            let msv4_input = CalibrationObservation {
                observation: input.observation,
                subtables: input.subtables,
                partitions: input.partitions,
                is_msv4: true,
                available_bytes: input.available_bytes,
            };
            let skipped = solve_open(
                &path,
                &disjoint,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                &msv4_input,
                &disjoint_filter,
                input.available_bytes,
                Default::default(),
            )
            .unwrap();
            assert!(skipped.selection_failed);
            assert_eq!(skipped.solution_row_count, 0);
            assert_eq!(skipped.selected_data.fields, vec![0, 1]);
            assert_eq!(skipped.selected_data.spectral_windows, vec![0, 1]);
            assert!(!disjoint.output_table.exists());
        })
        .unwrap();
    }

    #[test]
    fn observation_solve_fails_fast_on_invalid_request_and_ms_overlap() {
        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");

        let empty_out = point_source_request(std::path::PathBuf::new());
        assert!(matches!(
            solve(
                &path,
                &empty_out,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                SolveControl::default(),
            ),
            Err(BandpassSolveError::PrepareOutput { .. })
        ));

        let overlapping = point_source_request(path.clone());
        assert!(matches!(
            solve(
                &path,
                &overlapping,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                SolveControl::default(),
            ),
            Err(BandpassSolveError::PrepareOutput { .. })
        ));

        let mut nan_snr = point_source_request(root.path().join("out.cal"));
        nan_snr.cuts.as_mut().unwrap().min_snr = f32::NAN;
        assert!(matches!(
            solve(
                &path,
                &nan_snr,
                CalibrationOutputMode::Create,
                BandpassSolveControls::default(),
                SolveControl::default(),
            ),
            Err(BandpassSolveError::UnsupportedConfiguration { .. })
        ));
    }
}
