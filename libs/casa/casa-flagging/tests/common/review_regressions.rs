// SPDX-License-Identifier: LGPL-3.0-or-later
//! Targeted `#1055` PR 2 Batch 2 review regression tests (`B1, B5, B6, S1, S2`).

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_flagging::observation::{
    FlaggingRunPolicy, run_observation_flagdata_with_policy, run_observation_program,
};
use casa_flagging::{
    AntennaIntegrationOptions, FlagDataColumn, FlagDataMode, FlagDataRequest, FlagSummaryOptions,
    FlaggingError, ShadowAntenna, ShadowOptions, calculate_flagdata_path, flagdata_path,
};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::selection::MsSelection;
use casa_ms::{MeasurementSet, MeasurementSetBuilder};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

use super::common::{TIME_BASE_SECONDS, add_main_row, make_subtable_row};
use super::observation_memory_gate::{convert_to_msv4, snapshot_all_flags};

fn copy_ms_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_ms_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn add_basic_antenna(ms: &mut MeasurementSet, name: &str, pos: [f64; 3], diam: f64) {
    let row = make_subtable_row(
        schema::antenna::REQUIRED_COLUMNS,
        &[
            ("NAME", Value::Scalar(ScalarValue::String(name.into()))),
            ("STATION", Value::Scalar(ScalarValue::String("ST0".into()))),
            (
                "TYPE",
                Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
            ),
            ("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
            (
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], pos.to_vec()).unwrap(),
                )),
            ),
            (
                "OFFSET",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![0.0, 0.0, 0.0]).unwrap(),
                )),
            ),
            ("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(diam))),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Antenna)
        .unwrap()
        .add_row(row)
        .unwrap();
}

fn populate_std_subtables(ms: &mut MeasurementSet, n_chan: usize, n_corr: usize, n_fields: usize) {
    let spw_freqs: Vec<f64> = (0..n_chan).map(|c| 1.4e9 + c as f64 * 1e6).collect();
    let spw_widths = vec![1e6; n_chan];
    let spw_row = make_subtable_row(
        schema::spectral_window::REQUIRED_COLUMNS,
        &[
            ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(n_chan as i32))),
            ("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
            (
                "REF_FREQUENCY",
                Value::Scalar(ScalarValue::Float64(spw_freqs[0])),
            ),
            (
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![n_chan], spw_freqs).unwrap(),
                )),
            ),
            (
                "CHAN_WIDTH",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![n_chan], spw_widths.clone()).unwrap(),
                )),
            ),
            ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(1))),
            (
                "EFFECTIVE_BW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![n_chan], spw_widths.clone()).unwrap(),
                )),
            ),
            (
                "RESOLUTION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![n_chan], spw_widths).unwrap(),
                )),
            ),
            (
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(n_chan as f64 * 1e6)),
            ),
            ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(0))),
            ("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
            ("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
            (
                "FREQ_GROUP_NAME",
                Value::Scalar(ScalarValue::String("".into())),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::SpectralWindow)
        .unwrap()
        .add_row(spw_row)
        .unwrap();

    let corr_types: Vec<i32> = if n_corr == 1 {
        vec![9]
    } else if n_corr == 2 {
        vec![9, 12]
    } else {
        vec![9, 10, 11, 12]
    };
    let corr_prod = vec![0i32; 2 * n_corr];
    let pol_row = make_subtable_row(
        schema::polarization::REQUIRED_COLUMNS,
        &[
            ("NUM_CORR", Value::Scalar(ScalarValue::Int32(n_corr as i32))),
            (
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(vec![n_corr], corr_types).unwrap(),
                )),
            ),
            (
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2, n_corr]).f(), corr_prod).unwrap(),
                )),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(pol_row)
        .unwrap();

    let dd_row = make_subtable_row(
        schema::data_description::REQUIRED_COLUMNS,
        &[
            ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
            ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(dd_row)
        .unwrap();

    populate_field_obs_state_subtables(ms, n_fields);
}

fn populate_field_obs_state_subtables(ms: &mut MeasurementSet, n_fields: usize) {
    for f in 0..n_fields {
        let dir = vec![0.5 + f as f64 * 0.2, 0.3];
        let f_row = make_subtable_row(
            schema::field::REQUIRED_COLUMNS,
            &[
                (
                    "NAME",
                    Value::Scalar(ScalarValue::String(format!("FLD{f}"))),
                ),
                ("CODE", Value::Scalar(ScalarValue::String("".into()))),
                (
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(TIME_BASE_SECONDS)),
                ),
                ("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "DELAY_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir.clone()).unwrap(),
                    )),
                ),
                (
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir.clone()).unwrap(),
                    )),
                ),
                (
                    "REFERENCE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir).unwrap(),
                    )),
                ),
                ("SOURCE_ID", Value::Scalar(ScalarValue::Int32(-1))),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::Field)
            .unwrap()
            .add_row(f_row)
            .unwrap();
    }

    let obs_row = make_subtable_row(
        schema::observation::REQUIRED_COLUMNS,
        &[
            (
                "TELESCOPE_NAME",
                Value::Scalar(ScalarValue::String("VLA".into())),
            ),
            (
                "TIME_RANGE",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(
                        vec![2],
                        vec![TIME_BASE_SECONDS - 10.0, TIME_BASE_SECONDS + 5000.0],
                    )
                    .unwrap(),
                )),
            ),
            ("OBSERVER", Value::Scalar(ScalarValue::String("TST".into()))),
            (
                "LOG",
                Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                )),
            ),
            (
                "SCHEDULE_TYPE",
                Value::Scalar(ScalarValue::String("".into())),
            ),
            (
                "SCHEDULE",
                Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                )),
            ),
            ("PROJECT", Value::Scalar(ScalarValue::String("P".into()))),
            (
                "RELEASE_DATE",
                Value::Scalar(ScalarValue::Float64(TIME_BASE_SECONDS)),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Observation)
        .unwrap()
        .add_row(obs_row)
        .unwrap();

    let state_row = make_subtable_row(
        schema::state::REQUIRED_COLUMNS,
        &[
            ("SIG", Value::Scalar(ScalarValue::Bool(true))),
            ("REF", Value::Scalar(ScalarValue::Bool(false))),
            ("CAL", Value::Scalar(ScalarValue::Float64(0.0))),
            ("LOAD", Value::Scalar(ScalarValue::Float64(0.0))),
            ("SUB_SCAN", Value::Scalar(ScalarValue::Int32(0))),
            (
                "OBS_MODE",
                Value::Scalar(ScalarValue::String("OBSERVE_TARGET#ON_SOURCE".into())),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::State)
        .unwrap()
        .add_row(state_row)
        .unwrap();
}

fn create_residual_ms(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    let mut ms = MeasurementSet::create(
        &path,
        MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::CorrectedData)
            .with_main_column(OptionalMainColumn::ModelData),
    )
    .unwrap();
    for i in 0..3 {
        add_basic_antenna(
            &mut ms,
            &format!("ANT{i}"),
            [1_600_000.0 + i as f64 * 120.0, -5_042_000.0, 3_554_000.0],
            25.0,
        );
    }
    let n_ch = 8;
    let n_corr = 2;
    populate_std_subtables(&mut ms, n_ch, n_corr, 1);

    let baselines = [(0i32, 1i32), (0, 2), (1, 2)];
    for t in 0..10usize {
        let time = TIME_BASE_SECONDS + t as f64 * 10.0;
        let scan = if t < 5 { 1 } else { 2 };
        for &(a1, a2) in &baselines {
            let mut data = vec![Complex32::new(10.0, 0.0); n_corr * n_ch];
            let mut corr = vec![Complex32::new(20.0, 0.0); n_corr * n_ch];
            let model = vec![Complex32::new(19.0, 0.0); n_corr * n_ch];
            // Data-Model is -9 (large magnitude!), Corrected-Model is +1 (quiet except spike at t=2,ch=4).
            if t == 2 && a1 == 0 && a2 == 1 {
                corr[4 * n_corr] = Complex32::new(75.0, 0.0);
                data[4 * n_corr] = Complex32::new(19.0, 0.0); // residual_data = 0 here, large elsewhere
            }
            add_main_row(
                &mut ms,
                &[
                    ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
                    ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
                    ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                    ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
                    ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                    ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                    (
                        "UVW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![100.0, 20.0, 0.0]).unwrap(),
                        )),
                    ),
                    (
                        "DATA",
                        Value::Array(ArrayValue::Complex32(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), data).unwrap(),
                        )),
                    ),
                    (
                        "CORRECTED_DATA",
                        Value::Array(ArrayValue::Complex32(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), corr).unwrap(),
                        )),
                    ),
                    (
                        "MODEL_DATA",
                        Value::Array(ArrayValue::Complex32(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), model).unwrap(),
                        )),
                    ),
                    (
                        "WEIGHT",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0; n_corr]).unwrap(),
                        )),
                    ),
                    (
                        "SIGMA",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0; n_corr]).unwrap(),
                        )),
                    ),
                    (
                        "FLAG",
                        Value::Array(ArrayValue::Bool(
                            ArrayD::from_shape_vec(
                                IxDyn(&[n_corr, n_ch]).f(),
                                vec![false; n_corr * n_ch],
                            )
                            .unwrap(),
                        )),
                    ),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
        }
    }
    ms.save().unwrap();
    path
}

#[test]
fn b1_residual_and_residual_data_multibatch_parity_across_clip_tfcrop_rflag() {
    let temp = tempdir().unwrap();
    let base = create_residual_ms(temp.path(), "res_base.ms");

    let cases = [
        FlagDataRequest {
            mode: FlagDataMode::Clip,
            casa_row_selection: true,
            data_column: FlagDataColumn::Residual,
            clipminmax: Some([0.0, 5.0]),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Clip,
            casa_row_selection: true,
            data_column: FlagDataColumn::ResidualData,
            clipminmax: Some([0.0, 5.0]),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            casa_row_selection: true,
            data_column: FlagDataColumn::Residual,
            timecutoff: 3.0,
            freqcutoff: 3.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            data_column: FlagDataColumn::ResidualData,
            timedevscale: 3.0,
            freqdevscale: 3.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    ];

    for (idx, req) in cases.iter().enumerate() {
        let p_tiny = temp.path().join(format!("tiny_{idx}.ms"));
        let p_huge = temp.path().join(format!("huge_{idx}.ms"));
        let p_leg = temp.path().join(format!("leg_{idx}.ms"));
        copy_ms_dir(&base, &p_tiny);
        copy_ms_dir(&base, &p_huge);
        copy_ms_dir(&base, &p_leg);

        let r_tiny = run_observation_flagdata_with_policy(
            &p_tiny,
            req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 32 << 20,
                batch_bytes: 1,
            },
        )
        .expect("tiny batch");
        let r_huge = run_observation_flagdata_with_policy(
            &p_huge,
            req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 32 << 20,
                batch_bytes: 64 << 20,
            },
        )
        .expect("huge batch");
        let r_leg = flagdata_path(&p_leg, req).expect("legacy");
        assert_eq!(r_tiny.report.flagged_samples, r_leg.flagged_samples);
        assert_eq!(r_huge.report.flagged_samples, r_leg.flagged_samples);
        assert_eq!(snapshot_all_flags(&p_tiny), snapshot_all_flags(&p_leg));
        assert_eq!(snapshot_all_flags(&p_huge), snapshot_all_flags(&p_leg));
    }
}

#[test]
fn b5_antint_parity_excludes_autocorr_and_matches_legacy_on_msv2_and_msv4() {
    let temp = tempdir().unwrap();
    let v2 = temp.path().join("antint.ms");
    let mut ms = MeasurementSet::create(
        &v2,
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .unwrap();
    for i in 0..3 {
        add_basic_antenna(
            &mut ms,
            &format!("ANT{i}"),
            [1_600_000.0 + i as f64 * 100.0, -5_042_000.0, 3_554_000.0],
            25.0,
        );
    }
    let (n_ch, n_corr) = (8, 2);
    populate_std_subtables(&mut ms, n_ch, n_corr, 1);

    let pairs = [(0i32, 0i32), (0, 1), (0, 2), (1, 1), (1, 2)];
    for t in 0..3usize {
        let time = TIME_BASE_SECONDS + t as f64 * 10.0;
        for &(a1, a2) in &pairs {
            let mut flags = vec![false; n_corr * n_ch];
            if t == 0 && a1 == 0 && a2 == 0 {
                flags.fill(true); // autocorr flagged only: must NOT trigger ANT0 cross-partners!
            }
            if t == 1 && ((a1 == 0 && a2 == 1) || (a1 == 0 && a2 == 2)) {
                // 5/8 channels = 0.625 > 0.5 on corr 0 of 0-1 and corr 1 of 0-2 -> OR corrs!
                for ch in 0..5 {
                    let c = if a2 == 1 { 0 } else { 1 };
                    flags[ch * n_corr + c] = true;
                }
            }
            if t == 2 && a1 == 0 && a2 == 1 {
                flags.fill(true); // only 1 partner flagged (< antenna_count - 1 = 2) -> must NOT fire!
            }
            add_main_row(
                &mut ms,
                &[
                    ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
                    ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
                    ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                    ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                    ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                    ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                    (
                        "UVW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![40.0, 10.0, 0.0]).unwrap(),
                        )),
                    ),
                    (
                        "DATA",
                        Value::Array(ArrayValue::Complex32(
                            ArrayD::from_shape_vec(
                                IxDyn(&[n_corr, n_ch]).f(),
                                vec![Complex32::new(1.0, 0.0); n_corr * n_ch],
                            )
                            .unwrap(),
                        )),
                    ),
                    (
                        "WEIGHT",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0; n_corr]).unwrap(),
                        )),
                    ),
                    (
                        "SIGMA",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0; n_corr]).unwrap(),
                        )),
                    ),
                    (
                        "FLAG",
                        Value::Array(ArrayValue::Bool(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), flags).unwrap(),
                        )),
                    ),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
        }
    }
    ms.save().unwrap();

    let v4 = convert_to_msv4(&v2, &temp.path().join("antint.ps.zarr"));
    let v2_obs = temp.path().join("antint_obs.ms");
    let v2_leg = temp.path().join("antint_leg.ms");
    copy_ms_dir(&v2, &v2_obs);
    copy_ms_dir(&v2, &v2_leg);

    let req = FlagDataRequest {
        mode: FlagDataMode::Antint,
        antint: AntennaIntegrationOptions {
            reference_antenna: "ANT0".into(),
            min_channel_fraction: 0.5,
            verbose: false,
        },
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let mut req_v4 = req.clone();
    req_v4.antint.reference_antenna = "ANT0_ST0".into();

    let r_obs = run_observation_flagdata_with_policy(
        &v2_obs,
        &req,
        true,
        FlaggingRunPolicy {
            budget_bytes: 32 << 20,
            batch_bytes: 1,
        },
    )
    .unwrap();
    let r_v4 = run_observation_flagdata_with_policy(
        &v4,
        &req_v4,
        true,
        FlaggingRunPolicy {
            budget_bytes: 32 << 20,
            batch_bytes: 1,
        },
    )
    .unwrap();
    let r_leg = flagdata_path(&v2_leg, &req).unwrap();

    assert_eq!(r_obs.report.changed_samples, r_leg.changed_samples);
    assert_eq!(r_v4.report.changed_samples, r_leg.changed_samples);
    assert!(r_obs.report.changed_samples > 0);
    assert_eq!(snapshot_all_flags(&v2_obs), snapshot_all_flags(&v2_leg));
}

#[test]
fn b5_extend_cross_batch_lookahead_and_field_boundary_isolation() {
    let temp = tempdir().unwrap();
    let base = temp.path().join("ext_field.ms");
    let mut ms = MeasurementSet::create(
        &base,
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .unwrap();
    for i in 0..2 {
        add_basic_antenna(
            &mut ms,
            &format!("ANT{i}"),
            [1_600_000.0 + i as f64 * 100.0, -5_042_000.0, 3_554_000.0],
            25.0,
        );
    }
    let (n_ch, n_corr) = (4, 1);
    populate_std_subtables(&mut ms, n_ch, n_corr, 2);
    for t in 0..6usize {
        let time = TIME_BASE_SECONDS + t as f64 * 10.0;
        let field = if t < 3 { 0 } else { 1 };
        let mut flags = vec![false; n_corr * n_ch];
        if t == 2 {
            flags[1] = true; // Must grow backward to t=1 (same field), NOT forward to t=3 (field 1)!
        }
        add_main_row(
            &mut ms,
            &[
                ("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                ("ANTENNA2", Value::Scalar(ScalarValue::Int32(1))),
                ("FIELD_ID", Value::Scalar(ScalarValue::Int32(field))),
                ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![50.0, 10.0, 0.0]).unwrap(),
                    )),
                ),
                (
                    "DATA",
                    Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(
                            IxDyn(&[n_corr, n_ch]).f(),
                            vec![Complex32::new(1.0, 0.0); n_corr * n_ch],
                        )
                        .unwrap(),
                    )),
                ),
                (
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                    )),
                ),
                (
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                    )),
                ),
                (
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), flags).unwrap(),
                    )),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
    }
    ms.save().unwrap();

    let p_tiny = temp.path().join("ext_tiny.ms");
    let p_leg = temp.path().join("ext_leg.ms");
    copy_ms_dir(&base, &p_tiny);
    copy_ms_dir(&base, &p_leg);

    let req = FlagDataRequest {
        mode: FlagDataMode::Extend,
        combinescans: true,
        extendpols: false,
        flagneartime: true,
        flagnearfreq: false,
        growaround: false,
        growtime: 0.0,
        growfreq: 0.0,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let r_tiny = run_observation_flagdata_with_policy(
        &p_tiny,
        &req,
        true,
        FlaggingRunPolicy {
            budget_bytes: 32 << 20,
            batch_bytes: 1,
        },
    )
    .unwrap();
    let r_leg = flagdata_path(&p_leg, &req).unwrap();
    assert_eq!(r_tiny.report.flagged_samples, 2); // t=1 and t=2 only
    assert_eq!(r_tiny.report.flagged_samples, r_leg.flagged_samples);
    assert_eq!(snapshot_all_flags(&p_tiny), snapshot_all_flags(&p_leg));
}

#[test]
fn b5_b6_rflag_ordering_recurring_growtime_calculate_and_avg_refusal() {
    let temp = tempdir().unwrap();
    let base = temp.path().join("rflag_reg.ms");
    let mut ms = MeasurementSet::create(
        &base,
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .unwrap();
    for i in 0..3 {
        add_basic_antenna(
            &mut ms,
            &format!("ANT{i}"),
            [1_600_000.0 + i as f64 * 100.0, -5_042_000.0, 3_554_000.0],
            25.0,
        );
    }
    let (n_ch, n_corr) = (8, 1);
    populate_std_subtables(&mut ms, n_ch, n_corr, 1);
    // Recurring scan pattern: scan 1 (t=0..4, high time spikes -> >50% flagged -> growtime),
    // scan 2 (t=4..8, quiet), scan 1 again (t=8..12, quiet -> MUST NOT inherit chunk 0 growtime).
    let baselines = [(0i32, 1i32), (0, 2), (1, 2)];
    for t in 0..12usize {
        let time = TIME_BASE_SECONDS + t as f64 * 10.0;
        let scan = match t {
            0..=3 => 1,
            4..=7 => 2,
            _ => 1,
        };
        for &(a1, a2) in &baselines {
            let mut vis = vec![Complex32::new(1.0, 0.0); n_corr * n_ch];
            if scan == 1 && t < 4 && (t == 1 || t == 2) {
                for v in vis.iter_mut().take(6) {
                    *v = Complex32::new(150.0, 0.0);
                }
            }
            add_main_row(
                &mut ms,
                &[
                    ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
                    ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
                    ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                    ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
                    ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                    ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                    (
                        "UVW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![50.0, 10.0, 0.0]).unwrap(),
                        )),
                    ),
                    (
                        "DATA",
                        Value::Array(ArrayValue::Complex32(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), vis).unwrap(),
                        )),
                    ),
                    (
                        "WEIGHT",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                        )),
                    ),
                    (
                        "SIGMA",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                        )),
                    ),
                    (
                        "FLAG",
                        Value::Array(ArrayValue::Bool(
                            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), vec![false; n_ch])
                                .unwrap(),
                        )),
                    ),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
        }
    }
    ms.save().unwrap();

    // Fixed scalar timedev/freqdev in action='calculate' leaves threshold report vectors empty.
    let calc_fixed = FlagDataRequest {
        mode: FlagDataMode::Rflag,
        timedev: Some(5.0),
        freqdev: Some(5.0),
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let obs_calc = run_observation_flagdata_with_policy(
        &base,
        &calc_fixed,
        false,
        FlaggingRunPolicy::default(),
    )
    .unwrap();
    let leg_calc = calculate_flagdata_path(&base, &calc_fixed).unwrap();
    assert_eq!(
        obs_calc.report.rflag_report.as_ref().unwrap().timedev.len(),
        leg_calc.rflag_report.as_ref().unwrap().timedev.len()
    );
    assert!(
        obs_calc
            .report
            .rflag_report
            .as_ref()
            .unwrap()
            .timedev
            .is_empty()
    );

    // Pre-averaging refusal on RFlag.
    for bad in [
        FlagDataRequest {
            mode: FlagDataMode::Rflag,
            clip_channel_bins: Some(vec![2]),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Rflag,
            clip_time_bin: Some("20s".into()),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    ] {
        assert!(matches!(
            run_observation_flagdata_with_policy(&base, &bad, true, FlaggingRunPolicy::default()),
            Err(FlaggingError::ObservationUnsupported { .. })
        ));
    }

    // Apply parity with extendflags=true on recurring scan 1.
    let p_obs = temp.path().join("rflag_obs.ms");
    let p_leg = temp.path().join("rflag_leg.ms");
    copy_ms_dir(&base, &p_obs);
    copy_ms_dir(&base, &p_leg);
    let apply_req = FlagDataRequest {
        mode: FlagDataMode::Rflag,
        casa_row_selection: true,
        timedevscale: 3.0,
        freqdevscale: 3.0,
        extendflags: true,
        extension_enabled: true,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let r_obs = run_observation_flagdata_with_policy(
        &p_obs,
        &apply_req,
        true,
        FlaggingRunPolicy {
            budget_bytes: 32 << 20,
            batch_bytes: 1,
        },
    )
    .unwrap();
    let r_leg = flagdata_path(&p_leg, &apply_req).unwrap();
    assert_eq!(r_obs.report.flagged_samples, r_leg.flagged_samples);
    assert_eq!(snapshot_all_flags(&p_obs), snapshot_all_flags(&p_leg));
}

fn create_misc_regression_ms(root: &Path, name: &str, nan_ch0: bool) -> PathBuf {
    let ms_path = root.join(name);
    let mut ms = MeasurementSet::create(
        &ms_path,
        MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::WeightSpectrum),
    )
    .unwrap();
    // Measured ANT0 and ANT1 separated by 500m (no mutual shadow), while extra unmeasured
    // antenna at offset 1m shadows ANT0 completely.
    add_basic_antenna(
        &mut ms,
        "ANT0",
        [1_600_000.0, -5_042_000.0, 3_554_000.0],
        25.0,
    );
    add_basic_antenna(
        &mut ms,
        "ANT1",
        [1_600_500.0, -5_042_000.0, 3_554_000.0],
        25.0,
    );
    let (n_ch, n_corr) = (4, 1);
    populate_std_subtables(&mut ms, n_ch, n_corr, 2);

    for t in 0..4usize {
        let time = TIME_BASE_SECONDS + t as f64 * 10.0;
        let field = if t < 2 { 0 } else { 1 };
        let uv_x = if field == 0 { 10.0 } else { 150.0 };
        let mut vis = vec![Complex32::new(1.0, 0.0); n_corr * n_ch];
        vis[2] = Complex32::new(90.0, 0.0);
        // Channel 0 has NaN weight when nan_ch0 is true, channels 1..4 are finite -> row MUST NOT be dropped!
        let ws = if nan_ch0 {
            vec![f32::NAN, 1.0, 1.0, 1.0]
        } else {
            vec![1.0, 1.0, 1.0, 1.0]
        };
        let mut flags = vec![false; n_corr * n_ch];
        if field == 1 {
            flags[1] = true;
            flags[3] = true;
        }
        add_main_row(
            &mut ms,
            &[
                ("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                ("ANTENNA2", Value::Scalar(ScalarValue::Int32(1))),
                ("FIELD_ID", Value::Scalar(ScalarValue::Int32(field))),
                ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![uv_x, 0.0, 0.0]).unwrap(),
                    )),
                ),
                (
                    "DATA",
                    Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), vis).unwrap(),
                    )),
                ),
                (
                    "WEIGHT_SPECTRUM",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), ws).unwrap(),
                    )),
                ),
                (
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                    )),
                ),
                (
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], vec![1.0]).unwrap(),
                    )),
                ),
                (
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_ch]).f(), flags).unwrap(),
                    )),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
    }
    ms.save().unwrap();
    ms_path
}

#[test]
fn clip_uses_single_precision_bounds_on_both_stores() {
    use casa_flagging::observation::run_observation_flagdata;

    // Each row contains [1, 1, 90, 1]. The lower bound of the first
    // range rounds to 1 and the upper bound of the second rounds to 90.
    // Both agents should add exactly the flag on channel 2 of each row.
    for (limits, outside) in [([1.00000001, 50.0], true), ([50.0, 89.999999], false)] {
        let temp = tempdir().unwrap();
        let v2 = create_misc_regression_ms(temp.path(), "clip.ms", false);
        let v4 = convert_to_msv4(&v2, &temp.path().join("clip.ps.zarr"));
        let request = FlagDataRequest {
            mode: FlagDataMode::Clip,
            data_column: FlagDataColumn::Data,
            clipminmax: Some(limits),
            clipoutside: Some(outside),
            flagbackup: false,
            ..Default::default()
        };
        let mut expected = snapshot_all_flags(&v2);
        assert_eq!(expected.len(), 16);
        for row in expected.as_chunks_mut::<4>().0 {
            row[2] = true;
        }
        let legacy = flagdata_path(&v2, &request).unwrap();
        let observed = run_observation_flagdata(&v4, &request, true).unwrap();
        for (path, report) in [(&v2, legacy), (&v4, observed)] {
            assert_eq!(report.changed_samples, 4, "limits {limits:?} on {path:?}");
            assert_eq!(snapshot_all_flags(path), expected);
        }
    }
}

#[test]
fn b5_b6_shadow_addantenna_and_nan_ch0_and_summary_and_list_and_budget_order() {
    let temp = tempdir().unwrap();
    let ms_path = create_misc_regression_ms(temp.path(), "misc_reg.ms", true);

    // 1. Summary uvrange selected_rows + fieldcnt filter.
    let mut sum_sel = MsSelection::new();
    sum_sel.uvrange = Some("50~300m".into());
    let sum_req = FlagDataRequest {
        mode: FlagDataMode::Summary,
        selection: sum_sel,
        summary_options: FlagSummaryOptions {
            fieldcnt: true,
            minrel: 0.4,
            maxrel: 1.0,
            ..FlagSummaryOptions::default()
        },
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let obs_sum = run_observation_flagdata_with_policy(
        &ms_path,
        &sum_req,
        false,
        FlaggingRunPolicy::default(),
    )
    .unwrap();
    let leg_sum = flagdata_path(&ms_path, &sum_req).unwrap();
    assert_eq!(obs_sum.report.selected_rows, 2);
    assert_eq!(obs_sum.report.selected_rows, leg_sum.selected_rows);
    let by_field = obs_sum.report.summary.unwrap().by_field.unwrap();
    assert_eq!(by_field.len(), 1);
    assert!(by_field.contains_key("FLD1"));

    // 2. List preflight atomicity: invalid second command refuses without mutating flags.
    let before = snapshot_all_flags(&ms_path);
    let valid_clip = FlagDataRequest {
        mode: FlagDataMode::Clip,
        clipminmax: Some([0.0, 10.0]),
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let mut bad_sel = MsSelection::new();
    bad_sel.msselect = Some("ANTENNA1==0".into());
    let invalid_list_second = FlagDataRequest {
        mode: FlagDataMode::Summary,
        selection: bad_sel,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    assert!(matches!(
        run_observation_program(&ms_path, &[valid_clip.clone(), invalid_list_second], true),
        Err(FlaggingError::ObservationUnsupported {
            parameter: "msselect",
            ..
        })
    ));
    assert_eq!(before, snapshot_all_flags(&ms_path));

    // 3. Over-budget refusal must reject before calling open_update (even when table is read-only).
    let flag_file = ms_path.join("table.dat");
    let orig_perm = std::fs::metadata(&flag_file).unwrap().permissions();
    let mut ro = orig_perm.clone();
    ro.set_mode(0o444);
    std::fs::set_permissions(&flag_file, ro).unwrap();
    let budget_err = run_observation_flagdata_with_policy(
        &ms_path,
        &valid_clip,
        true,
        FlaggingRunPolicy {
            budget_bytes: 16,
            batch_bytes: 16,
        },
    );
    std::fs::set_permissions(&flag_file, orig_perm).unwrap();
    assert!(matches!(
        budget_err,
        Err(FlaggingError::ObservationOverBudget { .. })
    ));

    // 4. Channel-0 NaN weight does not drop row for Clip/Rflag/Tfcrop/Extend.
    let p_ch0_obs = temp.path().join("ch0_obs.ms");
    let p_ch0_leg = temp.path().join("ch0_leg.ms");
    copy_ms_dir(&ms_path, &p_ch0_obs);
    copy_ms_dir(&ms_path, &p_ch0_leg);
    let r_ch0_obs = run_observation_flagdata_with_policy(
        &p_ch0_obs,
        &valid_clip,
        true,
        FlaggingRunPolicy::default(),
    )
    .unwrap();
    let r_ch0_leg = flagdata_path(&p_ch0_leg, &valid_clip).unwrap();
    assert_eq!(r_ch0_obs.report.selected_rows, 4);
    assert_eq!(r_ch0_obs.report.changed_samples, r_ch0_leg.changed_samples);
    assert_eq!(
        snapshot_all_flags(&p_ch0_obs),
        snapshot_all_flags(&p_ch0_leg)
    );

    // 5. Shadow with addantenna shadows ANT0 identically to legacy flagdata_path.
    let sh_base = create_misc_regression_ms(temp.path(), "shadow_reg.ms", false);
    let p_sh_obs = temp.path().join("sh_obs.ms");
    let p_sh_leg = temp.path().join("sh_leg.ms");
    copy_ms_dir(&sh_base, &p_sh_obs);
    copy_ms_dir(&sh_base, &p_sh_leg);
    let sh_req = FlagDataRequest {
        mode: FlagDataMode::Shadow,
        shadow: ShadowOptions {
            tolerance_m: 0.0,
            additional: vec![ShadowAntenna {
                position_m: [1_600_001.0, -5_042_000.0, 3_554_000.0],
                diameter_m: 30.0,
            }],
            enabled: true,
        },
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let r_sh_obs = run_observation_flagdata_with_policy(
        &p_sh_obs,
        &sh_req,
        true,
        FlaggingRunPolicy::default(),
    )
    .unwrap();
    let r_sh_leg = flagdata_path(&p_sh_leg, &sh_req).unwrap();
    assert!(r_sh_obs.report.changed_samples > 0);
    assert_eq!(r_sh_obs.report.changed_samples, r_sh_leg.changed_samples);
    assert_eq!(snapshot_all_flags(&p_sh_obs), snapshot_all_flags(&p_sh_leg));
}
