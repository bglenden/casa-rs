// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's flag-only modes preserve data/weights; public tasks write provenance.

use crate::common;

use casa_calibration::apply::{
    ApplyCalibrationTableSpec, ApplyMode, ApplyPlanRequest, execute_apply_from_path,
};
use casa_core::{ArrayValue, Complex32, Value};
use casa_ms::{MeasurementSet, MsSelection};
use ndarray::{ArrayD, IxDyn};

#[test]
fn empty_selection_is_an_error_in_every_mode_with_casa_column_setup() {
    for mode in [
        ApplyMode::CalFlag,
        ApplyMode::CalFlagStrict,
        ApplyMode::CalOnly,
        ApplyMode::FlagOnly,
        ApplyMode::FlagOnlyStrict,
        ApplyMode::Trial,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = common::create_apply_fixture_ms(dir.path(), false);
        let rows = [0, 1].map(
            |antenna_id| common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id,
                gains: vec![Complex32::new(2., 0.); 2],
                flags: vec![false; 2],
            },
        );
        let gain = common::synthetic_tables::create_apply_gain_caltable(
            &dir.path().join("gain.gcal"),
            &["TARGET0"],
            &rows,
        );
        let error = execute_apply_from_path(
            &path,
            &ApplyPlanRequest {
                selection: MsSelection {
                    scan: Some("999".into()),
                    ..MsSelection::new()
                },
                apply_mode: mode,
                parang: false,
                calibration_tables: vec![ApplyCalibrationTableSpec::new(gain)],
            },
        )
        .expect_err("Calibrater::selectvis rejects zero rows before correction");
        assert!(error.to_string().contains("selection produced no rows"));
        let ms = MeasurementSet::open(&path).unwrap();
        let writes_data = matches!(
            mode,
            ApplyMode::CalFlag | ApplyMode::CalFlagStrict | ApplyMode::CalOnly
        );
        assert_eq!(
            ms.main_table()
                .schema()
                .unwrap()
                .contains_column("CORRECTED_DATA"),
            writes_data
        );
        if writes_data {
            for row in 0..ms.row_count() {
                let cell = |column| {
                    ms.main_table()
                        .cell_accessor(row, column)
                        .unwrap()
                        .array()
                        .unwrap()
                };
                assert_eq!(cell("CORRECTED_DATA"), cell("DATA"));
            }
        }
    }
}

#[test]
fn flag_only_modes_preserve_corrected_columns_and_weights() {
    // CASA task_applycal.makecorr and Calibrater::correct2 write only FLAG for
    // FLAGONLY modes. A flagged antenna is identity; its valid partner is 2.
    for mode in [
        ApplyMode::CalFlagStrict,
        ApplyMode::FlagOnly,
        ApplyMode::FlagOnlyStrict,
    ] {
        for existing in [false, true] {
            for spectral in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path =
                    common::create_apply_fixture_ms_with_options(dir.path(), existing, spectral);
                let mut ms = MeasurementSet::open(&path).unwrap();
                let ArrayValue::Complex32(input) = ms
                    .main_table()
                    .cell_accessor(0, "DATA")
                    .unwrap()
                    .array()
                    .unwrap()
                else {
                    panic!("DATA")
                };
                let input = input.clone();
                let previous = input.mapv(|value| value * Complex32::new(7., 2.));
                let put = |ms: &mut MeasurementSet, name: &str, value| {
                    ms.main_table_mut()
                        .cell_accessor_mut(0, name)
                        .unwrap()
                        .set(Value::Array(value))
                        .unwrap();
                };
                if existing {
                    put(
                        &mut ms,
                        "CORRECTED_DATA",
                        ArrayValue::Complex32(previous.clone()),
                    );
                }
                put(&mut ms, "WEIGHT", ArrayValue::from_f32_vec(vec![3.; 2]));
                put(&mut ms, "SIGMA", ArrayValue::from_f32_vec(vec![2.; 2]));
                if spectral {
                    put(
                        &mut ms,
                        "WEIGHT_SPECTRUM",
                        ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 2]), 99.)),
                    );
                }
                ms.save().unwrap();
                drop(ms);
                let rows =
                    [0, 1].map(
                        |antenna| common::synthetic_tables::SyntheticGainSolutionRow {
                            time_seconds: 100.,
                            field_id: 0,
                            spectral_window_id: 0,
                            antenna_id: antenna,
                            gains: vec![Complex32::new(2., 0.); 2],
                            flags: vec![antenna == 0; 2],
                        },
                    );
                let gain = common::synthetic_tables::create_apply_gain_caltable(
                    &dir.path().join("gain.gcal"),
                    &["TARGET0"],
                    &rows,
                );
                let mut spec = ApplyCalibrationTableSpec::new(gain);
                spec.calwt = true;
                execute_apply_from_path(
                    &path,
                    &ApplyPlanRequest {
                        selection: MsSelection::new().spw_selector("0:0").unwrap(),
                        apply_mode: mode,
                        parang: false,
                        calibration_tables: vec![spec],
                    },
                )
                .unwrap();
                let ms = MeasurementSet::open(&path).unwrap();
                let column = |name| {
                    ms.main_table()
                        .cell_accessor(0, name)
                        .unwrap()
                        .array()
                        .unwrap()
                };
                assert_eq!(column("DATA"), &ArrayValue::Complex32(input.clone()));
                assert_eq!(column("SIGMA"), &ArrayValue::from_f32_vec(vec![2.; 2]));
                assert_eq!(
                    column("WEIGHT"),
                    &ArrayValue::from_f32_vec(vec![
                        if mode == ApplyMode::CalFlagStrict {
                            1.
                        } else {
                            3.
                        };
                        2
                    ])
                );
                let ArrayValue::Bool(flags) = column("FLAG") else {
                    panic!("FLAG")
                };
                for corr in 0..2 {
                    assert!(flags[[corr, 0]]);
                    assert!(!flags[[corr, 1]]);
                }
                if existing || mode == ApplyMode::CalFlagStrict {
                    let ArrayValue::Complex32(corrected) = column("CORRECTED_DATA") else {
                        panic!("CORRECTED_DATA")
                    };
                    for corr in 0..2 {
                        assert_eq!(
                            corrected[[corr, 0]],
                            if mode == ApplyMode::CalFlagStrict {
                                input[[corr, 0]] / 2.
                            } else {
                                previous[[corr, 0]]
                            }
                        );
                        assert_eq!(
                            corrected[[corr, 1]],
                            if existing {
                                previous[[corr, 1]]
                            } else {
                                input[[corr, 1]]
                            }
                        );
                    }
                } else {
                    assert!(
                        !ms.main_table()
                            .schema()
                            .unwrap()
                            .contains_column("CORRECTED_DATA")
                    );
                }
                if spectral {
                    let ArrayValue::Float32(weights) = column("WEIGHT_SPECTRUM") else {
                        panic!("WEIGHT_SPECTRUM")
                    };
                    for corr in 0..2 {
                        assert_eq!(
                            weights[[corr, 0]],
                            if mode == ApplyMode::CalFlagStrict {
                                1.
                            } else {
                                99.
                            }
                        );
                        assert_eq!(weights[[corr, 1]], 99.);
                    }
                }
            }
        }
    }
}

#[test]
fn unavailable_windows_preserve_data_weights_and_only_strict_modes_flag() {
    // Calibrater::correct2 skips unavailable windows, or flags the selected
    // cube in STRICT mode. Neither case applies data or weight corrections.
    for bpoly in [false, true] {
        for mode in [
            ApplyMode::CalFlag,
            ApplyMode::CalOnly,
            ApplyMode::CalFlagStrict,
            ApplyMode::FlagOnly,
            ApplyMode::FlagOnlyStrict,
            ApplyMode::Trial,
        ] {
            for existing in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = common::create_apply_fixture_ms_with_options(dir.path(), existing, true);
                let mut ms = MeasurementSet::open(&path).unwrap();
                let ArrayValue::Complex32(data) = ms
                    .main_table()
                    .cell_accessor(1, "DATA")
                    .unwrap()
                    .array()
                    .unwrap()
                else {
                    panic!("DATA")
                };
                let input = data.clone();
                let previous = input.mapv(|value| value * Complex32::new(7., 2.));
                for (name, value) in [
                    ("WEIGHT", ArrayValue::from_f32_vec(vec![3.; 2])),
                    ("SIGMA", ArrayValue::from_f32_vec(vec![2.; 2])),
                    (
                        "WEIGHT_SPECTRUM",
                        ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 2]), 99.)),
                    ),
                ] {
                    ms.main_table_mut()
                        .cell_accessor_mut(1, name)
                        .unwrap()
                        .set(Value::Array(value))
                        .unwrap();
                }
                if existing {
                    ms.main_table_mut()
                        .cell_accessor_mut(1, "CORRECTED_DATA")
                        .unwrap()
                        .set(Value::Array(ArrayValue::Complex32(previous.clone())))
                        .unwrap();
                }
                ms.save().unwrap();
                drop(ms);
                let rows =
                    [0, 1].map(
                        |antenna| common::synthetic_tables::SyntheticGainSolutionRow {
                            time_seconds: 100.,
                            field_id: 0,
                            spectral_window_id: 0,
                            antenna_id: antenna,
                            gains: vec![Complex32::new(2., 0.); 2],
                            flags: vec![false; 2],
                        },
                    );
                let gain = if bpoly {
                    let rows =
                        [0, 1].map(
                            |antenna| common::synthetic_tables::SyntheticBPolySolutionRow {
                                time_seconds: 100.,
                                field_id: 0,
                                spectral_window_id: 0,
                                antenna_id: antenna,
                                scale_factor: Complex32::new(2., 0.),
                                valid_domain_hz: [1.0e9, 1.2e9],
                                amp_coefficients: vec![vec![0.]; 2],
                                phase_coefficients: vec![vec![0.]; 2],
                                phase_units: "rad",
                            },
                        );
                    common::synthetic_tables::create_apply_bpoly_caltable(
                        &dir.path().join("gain.bpoly"),
                        &rows,
                    )
                } else {
                    common::synthetic_tables::create_apply_gain_caltable(
                        &dir.path().join("gain.gcal"),
                        &["TARGET0"],
                        &rows,
                    )
                };
                let mut spec = ApplyCalibrationTableSpec::new(gain);
                spec.calwt = true;
                execute_apply_from_path(
                    &path,
                    &ApplyPlanRequest {
                        selection: MsSelection::new().spw_selector("1:0").unwrap(),
                        apply_mode: mode,
                        parang: false,
                        calibration_tables: vec![spec],
                    },
                )
                .unwrap();
                let ms = MeasurementSet::open(&path).unwrap();
                let column = |row, name| {
                    ms.main_table()
                        .cell_accessor(row, name)
                        .unwrap()
                        .array()
                        .unwrap()
                };
                assert_eq!(column(1, "DATA"), &ArrayValue::Complex32(input.clone()));
                assert_eq!(column(1, "WEIGHT"), &ArrayValue::from_f32_vec(vec![3.; 2]));
                assert_eq!(column(1, "SIGMA"), &ArrayValue::from_f32_vec(vec![2.; 2]));
                assert_eq!(
                    column(1, "WEIGHT_SPECTRUM"),
                    &ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 2]), 99.))
                );
                let has_corrected = ms
                    .main_table()
                    .schema()
                    .unwrap()
                    .contains_column("CORRECTED_DATA");
                let creates = matches!(
                    mode,
                    ApplyMode::CalFlag | ApplyMode::CalOnly | ApplyMode::CalFlagStrict
                );
                assert_eq!(has_corrected, existing || creates);
                if has_corrected {
                    assert_eq!(
                        column(1, "CORRECTED_DATA"),
                        &ArrayValue::Complex32(if existing { previous } else { input })
                    );
                    if !existing {
                        assert_eq!(column(0, "CORRECTED_DATA"), column(0, "DATA"));
                    }
                }
                let ArrayValue::Bool(flags) = column(1, "FLAG") else {
                    panic!("FLAG")
                };
                for corr in 0..2 {
                    assert_eq!(
                        flags[[corr, 0]],
                        matches!(mode, ApplyMode::CalFlagStrict | ApplyMode::FlagOnlyStrict)
                    );
                    assert!(!flags[[corr, 1]]);
                }
                let ArrayValue::Bool(untouched) = column(0, "FLAG") else {
                    panic!("FLAG")
                };
                assert!(untouched.iter().all(|flag| !flag));
            }
        }
    }
}

#[test]
fn staged_tier2_single_pass_unavailable_passthrough_preserves_data_and_weights_and_flags_strict() {
    for calwt in [false, true] {
        for mode in [ApplyMode::CalFlag, ApplyMode::CalFlagStrict] {
            let dir = tempfile::tempdir().unwrap();
            let path = common::create_apply_fixture_ms_with_options(dir.path(), false, true);
            let mut ms = MeasurementSet::open(&path).unwrap();
            let ArrayValue::Complex32(data0) = ms
                .main_table()
                .cell_accessor(0, "DATA")
                .unwrap()
                .array()
                .unwrap()
                .clone()
            else {
                panic!("DATA row 0");
            };
            let ArrayValue::Complex32(data1) = ms
                .main_table()
                .cell_accessor(1, "DATA")
                .unwrap()
                .array()
                .unwrap()
                .clone()
            else {
                panic!("DATA row 1");
            };
            for (name, value) in [
                ("WEIGHT", ArrayValue::from_f32_vec(vec![3.0; 2])),
                ("SIGMA", ArrayValue::from_f32_vec(vec![2.0; 2])),
                (
                    "WEIGHT_SPECTRUM",
                    ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 2]), 99.0)),
                ),
            ] {
                ms.main_table_mut()
                    .cell_accessor_mut(1, name)
                    .unwrap()
                    .set(Value::Array(value))
                    .unwrap();
            }
            ms.save().unwrap();
            drop(ms);

            // Calibration table only covers SPW 0, so row 1 (SPW 1) is unavailable.
            let rows = [0, 1].map(
                |antenna| common::synthetic_tables::SyntheticGainSolutionRow {
                    time_seconds: 100.0,
                    field_id: 0,
                    spectral_window_id: 0,
                    antenna_id: antenna,
                    gains: vec![Complex32::new(2.0, 0.0); 2],
                    flags: vec![false; 2],
                },
            );
            let gain = common::synthetic_tables::create_apply_gain_caltable(
                &dir.path().join("gain.gcal"),
                &["TARGET0"],
                &rows,
            );
            let mut spec = ApplyCalibrationTableSpec::new(gain);
            spec.calwt = calwt;

            let report = execute_apply_from_path(
                &path,
                &ApplyPlanRequest {
                    selection: MsSelection::new(),
                    apply_mode: mode,
                    parang: false,
                    calibration_tables: vec![spec],
                },
            )
            .unwrap();

            assert!(report.created_corrected_data_column);
            let strict = mode == ApplyMode::CalFlagStrict;
            assert_eq!(report.updated_row_count, if strict { 2 } else { 1 });
            assert_eq!(report.flagged_row_count, usize::from(strict));
            assert_eq!(report.flagged_sample_count, if strict { 4 } else { 0 });

            // Zero private staging directories left behind.
            for entry in std::fs::read_dir(&path).unwrap() {
                let name = entry.unwrap().file_name().to_string_lossy().into_owned();
                assert!(
                    !name.starts_with(".casa-rs-staged-tsm"),
                    "unexpected leftover staging entry {name}"
                );
            }

            let reopened = MeasurementSet::open(&path).unwrap();
            let col = |row, name| {
                reopened
                    .main_table()
                    .cell_accessor(row, name)
                    .unwrap()
                    .array()
                    .unwrap()
                    .clone()
            };
            // Row 0 (available): calibrated by g_i * conj(g_j) = 4.0.
            let expected0 = data0.mapv(|v| v / Complex32::new(4.0, 0.0));
            assert_eq!(col(0, "CORRECTED_DATA"), ArrayValue::Complex32(expected0));
            // Row 1 (unavailable): exact DATA passthrough and preserved WEIGHT/WEIGHT_SPECTRUM.
            assert_eq!(col(1, "CORRECTED_DATA"), ArrayValue::Complex32(data1));
            assert_eq!(col(1, "WEIGHT"), ArrayValue::from_f32_vec(vec![3.0; 2]));
            assert_eq!(
                col(1, "WEIGHT_SPECTRUM"),
                ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 2]), 99.0))
            );
            let ArrayValue::Bool(f0) = col(0, "FLAG") else {
                panic!("FLAG row 0");
            };
            assert!(f0.iter().all(|&f| !f));
            let ArrayValue::Bool(f1) = col(1, "FLAG") else {
                panic!("FLAG row 1");
            };
            assert!(f1.iter().all(|&f| f == strict));
        }
    }
}

fn create_tiled_multibatch_apply_ms(
    dir: &std::path::Path,
    name: &str,
    batch_rows: usize,
    batch_flagged: &[bool],
) -> (std::path::PathBuf, Vec<Complex32>) {
    use casa_core::ScalarValue;
    use casa_ms::schema::SubtableId;
    use casa_ms::schema::main_table::OptionalMainColumn;
    use casa_ms::{
        MeasurementSetBuilder, MeasurementSetCreateTarget, MeasurementSetWritePlan,
        MeasurementSetWriteResources, MeasurementSetWriteSession, VisibilityColumns,
    };
    use casa_tables::ColumnOverrides;

    let row_count = batch_flagged.len() * batch_rows;
    let template_dir = dir.join(format!("{name}_template"));
    std::fs::create_dir_all(&template_dir).unwrap();
    let template_path = common::create_apply_fixture_ms(&template_dir, false);
    let template = MeasurementSet::open(&template_path).unwrap();

    let ms_path = dir.join(name);
    let plan = MeasurementSetWritePlan::visibility_creation(
        row_count,
        2,
        2,
        "VLA",
        MeasurementSetWriteResources {
            available_bytes: 64 * 1024 * 1024,
            maximum_live_batches: 2,
            tiled_column_buffer_bytes: 4096,
        },
    )
    .unwrap();
    let target = MeasurementSetCreateTarget::prepare(&ms_path, false).unwrap();
    let mut ms = MeasurementSet::create(
        target.staging_path(),
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .unwrap();
    for subtable_id in [
        SubtableId::Field,
        SubtableId::Polarization,
        SubtableId::SpectralWindow,
        SubtableId::DataDescription,
        SubtableId::Observation,
    ] {
        let src = template.subtable(subtable_id).unwrap();
        let src_rows = src.row_accessor();
        let dst = ms.subtable_mut(subtable_id).unwrap();
        for row_idx in 0..src.row_count() {
            dst.add_row(src_rows.row(row_idx).unwrap().clone()).unwrap();
        }
    }

    std::fs::create_dir_all(target.staging_path()).unwrap();
    let mut session =
        MeasurementSetWriteSession::start(target.staging_path(), plan.clone()).unwrap();
    for (column, value) in [
        ("ANTENNA1", ScalarValue::Int32(0)),
        ("ANTENNA2", ScalarValue::Int32(1)),
        ("ARRAY_ID", ScalarValue::Int32(0)),
        ("DATA_DESC_ID", ScalarValue::Int32(0)),
        ("EXPOSURE", ScalarValue::Float64(10.0)),
        ("FEED1", ScalarValue::Int32(0)),
        ("FEED2", ScalarValue::Int32(0)),
        ("FIELD_ID", ScalarValue::Int32(0)),
        ("FLAG_ROW", ScalarValue::Bool(false)),
        ("INTERVAL", ScalarValue::Float64(10.0)),
        ("OBSERVATION_ID", ScalarValue::Int32(0)),
        ("PROCESSOR_ID", ScalarValue::Int32(0)),
        ("SCAN_NUMBER", ScalarValue::Int32(1)),
        ("STATE_ID", ScalarValue::Int32(0)),
    ] {
        let id = session.scalar_column(column).unwrap();
        session
            .push_repeated_scalar(id, Some(value), row_count)
            .unwrap();
    }
    let time_col = session.scalar_column("TIME").unwrap();
    let centroid_col = session.scalar_column("TIME_CENTROID").unwrap();
    for &flagged in batch_flagged {
        let time = if flagged { 200.0 } else { 100.0 };
        session
            .push_repeated_scalar(time_col, Some(ScalarValue::Float64(time)), batch_rows)
            .unwrap();
        session
            .push_repeated_scalar(centroid_col, Some(ScalarValue::Float64(time)), batch_rows)
            .unwrap();
    }

    let mut all_data = Vec::with_capacity(row_count * 4);
    for r in 0..row_count {
        for k in 0..4 {
            all_data.push(Complex32::new(
                1.0 + ((r + k) % 97) as f32,
                0.25 * (k as f32 + 1.0),
            ));
        }
    }
    let write_batch = plan.batch_rows().max(1);
    for chunk_start in (0..row_count).step_by(write_batch) {
        let len = (row_count - chunk_start).min(write_batch);
        session
            .send_visibility_columns(VisibilityColumns {
                data: all_data[chunk_start * 4..(chunk_start + len) * 4].to_vec(),
                flag_row: vec![false; len],
                uvw: vec![[0.0; 3]; len],
                ..VisibilityColumns::default()
            })
            .unwrap();
    }
    let mut overrides = ColumnOverrides::for_row_count(row_count);
    for column in ["DATA", "FLAG", "FLAG_CATEGORY", "UVW", "WEIGHT", "SIGMA"] {
        overrides.insert_deferred(column);
    }
    session.save_and_finish(&mut ms, &overrides).unwrap();
    target.commit().unwrap();
    (ms_path, all_data)
}

#[test]
fn staged_tier2_multibatch_with_unchanged_and_changed_flag_batches_matches_exact_parity() {
    use casa_calibration::apply::ApplyInterpolationMode;

    // Reproduces the P0 Tier 2 write-plan row mismatch where staged_corrected
    // removes CORRECTED_DATA from the spool plan, leaving FLAG-only batches
    // whose leading, middle, or trailing chunks are Unchanged while other
    // chunks spill newly flagged samples.
    const STREAM_BATCH: usize = 4_096;

    // t=100s: unflagged gain = 2+0i on both antennas (FLAG = Unchanged, corr = DATA / 4).
    // t=200s: antenna 0 flagged, antenna 1 gain = 3+0i (FLAG = all true, corr = DATA / 3).
    let cal_rows = [
        (100.0, 0, Complex32::new(2.0, 0.0), false),
        (100.0, 1, Complex32::new(2.0, 0.0), false),
        (200.0, 0, Complex32::new(3.0, 0.0), true),
        (200.0, 1, Complex32::new(3.0, 0.0), false),
    ]
    .map(|(time_seconds, antenna_id, gain, flagged)| {
        common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id,
            gains: vec![gain; 2],
            flags: vec![flagged; 2],
        }
    });

    // Pattern 0: leading Unchanged, changed, middle Unchanged, changed, trailing Unchanged.
    // Pattern 1: first batch changed, middle Unchanged, later changed, trailing Unchanged.
    // Pattern 2: all batches Unchanged.
    let patterns: &[(&str, &[bool])] = &[
        (
            "leading_unchanged.ms",
            &[false, false, true, false, true, false],
        ),
        (
            "first_changed_middle_unchanged.ms",
            &[true, false, true, false],
        ),
        ("all_unchanged.ms", &[false, false, false]),
    ];

    let dir = tempfile::tempdir().unwrap();
    let gain = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("gain.gcal"),
        &["TARGET0"],
        &cal_rows,
    );

    for &(name, batch_flagged) in patterns {
        let (ms_path, orig_data) =
            create_tiled_multibatch_apply_ms(dir.path(), name, STREAM_BATCH, batch_flagged);
        let row_count = batch_flagged.len() * STREAM_BATCH;

        let mut spec = ApplyCalibrationTableSpec::new(gain.clone());
        spec.calwt = false;
        spec.interp = ApplyInterpolationMode::Nearest;
        let report = execute_apply_from_path(
            &ms_path,
            &ApplyPlanRequest {
                selection: MsSelection::new(),
                apply_mode: ApplyMode::CalFlag,
                parang: false,
                calibration_tables: vec![spec],
            },
        )
        .unwrap_or_else(|err| panic!("{name}: applycal failed: {err}"));

        assert!(report.created_corrected_data_column, "{name}");
        let flagged_batches = batch_flagged.iter().filter(|&&f| f).count();
        assert_eq!(
            report.flagged_row_count,
            flagged_batches * STREAM_BATCH,
            "{name}"
        );
        assert_eq!(
            report.flagged_sample_count,
            flagged_batches * STREAM_BATCH * 4,
            "{name}"
        );

        // Confirm zero leftover private Tier 2 staging directories.
        for entry in std::fs::read_dir(&ms_path).unwrap() {
            let entry_name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !entry_name.starts_with(".casa-rs-staged-tsm"),
                "{name}: leftover staging dir {entry_name}"
            );
        }

        let reopened = MeasurementSet::open(&ms_path).unwrap();
        assert!(
            reopened
                .main_table()
                .data_manager_info()
                .iter()
                .any(|dm| dm.dm_type == "TiledShapeStMan"
                    && dm.columns.iter().any(|c| c == "CORRECTED_DATA")),
            "{name}: expected TiledShapeStMan for CORRECTED_DATA"
        );

        let all_rows: Vec<usize> = (0..row_count).collect();
        let ArrayValue::Complex32(got_corr) = reopened
            .main_table()
            .column_accessor("CORRECTED_DATA")
            .unwrap()
            .packed_2d_cells_uncached(&all_rows)
            .unwrap()
            .unwrap()
        else {
            panic!("{name}: expected Complex32 CORRECTED_DATA");
        };
        let got_corr_slice = got_corr.as_slice_memory_order().unwrap();
        assert_eq!(got_corr_slice.len(), orig_data.len(), "{name}");

        let ArrayValue::Bool(got_flags) = reopened
            .main_table()
            .column_accessor("FLAG")
            .unwrap()
            .packed_2d_cells_uncached(&all_rows)
            .unwrap()
            .unwrap()
        else {
            panic!("{name}: expected Bool FLAG");
        };
        let got_flags_slice = got_flags.as_slice_memory_order().unwrap();
        assert_eq!(got_flags_slice.len(), orig_data.len(), "{name}");

        for (batch_idx, &flagged) in batch_flagged.iter().enumerate() {
            let expected_divisor = if flagged { 3.0f32 } else { 4.0f32 };
            for local in 0..STREAM_BATCH {
                let row = batch_idx * STREAM_BATCH + local;
                for k in 0..4 {
                    let idx = row * 4 + k;
                    assert_eq!(
                        got_flags_slice[idx], flagged,
                        "{name}: FLAG mismatch at batch {batch_idx} row {row} sample {k}"
                    );
                    let expected = orig_data[idx] / Complex32::new(expected_divisor, 0.0);
                    let diff = (got_corr_slice[idx] - expected).norm();
                    assert!(
                        diff <= 1e-5,
                        "{name}: CORRECTED_DATA mismatch at batch {batch_idx} row {row} sample {k}: got {:?}, expected {:?}",
                        got_corr_slice[idx],
                        expected
                    );
                }
            }
        }
    }
}
