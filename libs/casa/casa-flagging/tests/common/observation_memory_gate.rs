// SPDX-License-Identifier: LGPL-3.0-or-later
//! `#1055` Flagging Memory Gate and fragment-boundary invariance tests.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_flagging::observation::{
    FlaggingRunPolicy, MutationOrder, run_observation_flagdata_with_policy,
};
use casa_flagging::{
    AntennaIntegrationOptions, FlagDataAction, FlagDataMode, FlagDataRequest, FlaggingError,
    ShadowOptions, flagdata_path,
};
use casa_ms::observation_io::{
    Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions, OpenOptions, open,
};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::{MeasurementSet, MeasurementSetBuilder};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, PartitionId,
    ReadEvent, Roles, TimeSelection, WeightRequest,
};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

use super::common::{TIME_BASE_SECONDS, add_main_row, make_subtable_row};

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

const N_CORR: usize = 4;

pub(super) fn create_multi_spw_ms(
    root: &Path,
    name: &str,
    n_spw: usize,
    n_times: usize,
    n_chan: usize,
    omit_bl02_at_t0: bool,
) -> PathBuf {
    create_multi_spw_scan_ms(
        root,
        name,
        n_spw,
        2,
        (n_times / 2).max(1),
        n_chan,
        omit_bl02_at_t0,
    )
}

pub(super) fn create_multi_spw_scan_ms(
    root: &Path,
    name: &str,
    n_spw: usize,
    n_scans: usize,
    times_per_scan: usize,
    n_chan: usize,
    omit_bl02_at_t0: bool,
) -> PathBuf {
    let ms_path = root.join(name);
    let n_times = n_scans * times_per_scan;
    let mut ms = MeasurementSet::create(
        &ms_path,
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .expect("create multi-spw MS");

    let antenna_names = ["ANT0", "ANT1", "ANT2"];
    for (idx, ant_name) in antenna_names.iter().enumerate() {
        let row = make_subtable_row(
            schema::antenna::REQUIRED_COLUMNS,
            &[
                (
                    "NAME",
                    Value::Scalar(ScalarValue::String((*ant_name).into())),
                ),
                ("STATION", Value::Scalar(ScalarValue::String("ST0".into()))),
                (
                    "TYPE",
                    Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
                ),
                ("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
                (
                    "POSITION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(
                            vec![3],
                            vec![
                                1_600_000.0 + idx as f64 * 120.0,
                                -5_042_000.0 + idx as f64 * 40.0,
                                3_554_000.0,
                            ],
                        )
                        .unwrap(),
                    )),
                ),
                (
                    "OFFSET",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![0.0, 0.0, 0.0]).unwrap(),
                    )),
                ),
                ("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(25.0))),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::Antenna)
            .unwrap()
            .add_row(row)
            .unwrap();
    }

    let field_row = make_subtable_row(
        schema::field::REQUIRED_COLUMNS,
        &[
            ("NAME", Value::Scalar(ScalarValue::String("SRC0".into()))),
            ("CODE", Value::Scalar(ScalarValue::String("".into()))),
            (
                "TIME",
                Value::Scalar(ScalarValue::Float64(TIME_BASE_SECONDS)),
            ),
            ("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
            (
                "DELAY_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.5, 0.4]).unwrap(),
                )),
            ),
            (
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.5, 0.4]).unwrap(),
                )),
            ),
            (
                "REFERENCE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.5, 0.4]).unwrap(),
                )),
            ),
            ("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Field)
        .unwrap()
        .add_row(field_row)
        .unwrap();

    let pol_row = make_subtable_row(
        schema::polarization::REQUIRED_COLUMNS,
        &[
            ("NUM_CORR", Value::Scalar(ScalarValue::Int32(N_CORR as i32))),
            (
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(vec![N_CORR], vec![5, 6, 7, 8]).unwrap(),
                )),
            ),
            (
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(vec![2, N_CORR], vec![0, 0, 1, 1, 0, 1, 0, 1]).unwrap(),
                )),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(pol_row)
        .unwrap();

    let obs_row = make_subtable_row(
        schema::observation::REQUIRED_COLUMNS,
        &[
            (
                "TELESCOPE_NAME",
                Value::Scalar(ScalarValue::String("EVLA".into())),
            ),
            (
                "TIME_RANGE",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(
                        vec![2],
                        vec![TIME_BASE_SECONDS, TIME_BASE_SECONDS + n_times as f64 * 10.0],
                    )
                    .unwrap(),
                )),
            ),
            (
                "OBSERVER",
                Value::Scalar(ScalarValue::String("test".into())),
            ),
            (
                "SCHEDULE_TYPE",
                Value::Scalar(ScalarValue::String("".into())),
            ),
            ("PROJECT", Value::Scalar(ScalarValue::String("".into()))),
            ("RELEASE_DATE", Value::Scalar(ScalarValue::Float64(0.0))),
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

    populate_multi_spw_rows(
        &mut ms,
        n_spw,
        n_scans,
        times_per_scan,
        n_chan,
        omit_bl02_at_t0,
    );
    ms.save().expect("save multi-spw MS");
    ms_path
}

fn populate_multi_spw_rows(
    ms: &mut MeasurementSet,
    n_spw: usize,
    n_scans: usize,
    times_per_scan: usize,
    n_chan: usize,
    omit_bl02_at_t0: bool,
) {
    for spw in 0..n_spw {
        let freqs: Vec<f64> = (0..n_chan)
            .map(|ch| 1.4e9 + spw as f64 * 64e6 + ch as f64 * 1e6)
            .collect();
        let widths = vec![1e6; n_chan];
        let spw_row = make_subtable_row(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(n_chan as i32))),
                (
                    "NAME",
                    Value::Scalar(ScalarValue::String(format!("SPW{spw}"))),
                ),
                (
                    "REF_FREQUENCY",
                    Value::Scalar(ScalarValue::Float64(freqs[0])),
                ),
                (
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], freqs).unwrap(),
                    )),
                ),
                (
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                    )),
                ),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(1))),
                (
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                    )),
                ),
                (
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths).unwrap(),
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

        let dd_row = make_subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                (
                    "SPECTRAL_WINDOW_ID",
                    Value::Scalar(ScalarValue::Int32(spw as i32)),
                ),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(dd_row)
            .unwrap();
    }

    let baselines = [(0usize, 1usize), (0, 2), (1, 2)];
    let n_times = n_scans * times_per_scan;
    for spw in 0..n_spw {
        for t in 0..n_times {
            let time = TIME_BASE_SECONDS + t as f64 * 10.0;
            let scan = (t / times_per_scan) as i32 + 1;
            for (bl_idx, &(a1, a2)) in baselines.iter().enumerate() {
                if omit_bl02_at_t0 && t == 0 && a1 == 0 && a2 == 2 {
                    continue;
                }
                let mut vis = vec![Complex32::new(1.0, 0.0); N_CORR * n_chan];
                let mut flags = vec![false; N_CORR * n_chan];
                for ch in 0..n_chan {
                    for corr in 0..N_CORR {
                        let base_re = 1.0 + 0.05 * ((t + ch) as f32).sin();
                        let base_im = 0.02 * ((bl_idx + ch) as f32).cos();
                        let spike = (t == 2 && ch == n_chan / 2)
                            || (t == n_times / 2 + 1 && ch == (n_chan / 3).max(1));
                        let re = if spike { 80.0 } else { base_re };
                        vis[corr + ch * N_CORR] = Complex32::new(re, base_im);
                        if t == 1 && ch == 1 && corr == 0 {
                            flags[corr + ch * N_CORR] = true;
                        }
                    }
                }
                add_main_row(
                    ms,
                    &[
                        ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1 as i32))),
                        ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2 as i32))),
                        ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                        (
                            "DATA_DESC_ID",
                            Value::Scalar(ScalarValue::Int32(spw as i32)),
                        ),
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
                                ArrayD::from_shape_vec(
                                    vec![3],
                                    vec![30.0 + bl_idx as f64 * 15.0, 20.0 + t as f64, 5.0],
                                )
                                .unwrap(),
                            )),
                        ),
                        (
                            "DATA",
                            Value::Array(ArrayValue::Complex32(
                                ArrayD::from_shape_vec(IxDyn(&[N_CORR, n_chan]).f(), vis).unwrap(),
                            )),
                        ),
                        (
                            "WEIGHT",
                            Value::Array(ArrayValue::Float32(
                                ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                            )),
                        ),
                        (
                            "SIGMA",
                            Value::Array(ArrayValue::Float32(
                                ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                            )),
                        ),
                        (
                            "FLAG",
                            Value::Array(ArrayValue::Bool(
                                ArrayD::from_shape_vec(IxDyn(&[N_CORR, n_chan]).f(), flags)
                                    .unwrap(),
                            )),
                        ),
                        ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                    ],
                );
            }
        }
    }
}

pub(super) fn convert_to_msv4(msv2_path: &Path, msv4_path: &Path) -> PathBuf {
    let obs = open(msv2_path, &OpenOptions::default()).expect("open msv2");
    let mut catalogue = obs.catalogue().as_ref().clone();
    for antenna in &mut catalogue.antennas {
        antenna.name = format!("{}_{}", antenna.name, antenna.station);
    }
    for (idx, field) in catalogue.fields.iter_mut().enumerate() {
        field.name = format!("{}_{idx}", field.name);
    }
    let set = Msv4ProcessingSetWriter::create(msv4_path).expect("create ps.zarr");
    for p_idx in 0..catalogue.partitions.len() {
        let options = Msv4StorageOptions {
            dataset_name: format!("obs_{p_idx}"),
            creator: "casa-rs".into(),
            creation_date: "2026-11-30T00:00:00+00:00".into(),
            chunks: [4, 4, 8, 4],
            codec: Msv4Codec::BloscLz4,
        };
        let pid = PartitionId(p_idx as u32);
        let grid = obs.grid(pid, "base").expect("grid");
        let n_ch = catalogue.partition(pid).frequencies_hz.len();
        let mut writer = set
            .dataset(&catalogue, pid, &["base"], &grid, &options)
            .expect("declare partition");
        let access = AccessRequest {
            partitions: vec![pid],
            data_group: "base".into(),
            roles: Roles::ALL,
            channels: 0..n_ch,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            weights: WeightRequest::Stored,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let mut trav = obs.bind_read(&access).expect("bind");
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).expect("next") {
            writer.write_batch(&batch).expect("write batch");
        }
        writer.finish().expect("finish partition");
    }
    set.finish().expect("finish ps.zarr")
}

pub(super) fn snapshot_all_flags(path: &Path) -> Vec<bool> {
    let obs = open(path, &OpenOptions::default()).expect("open obs");
    let cat = obs.catalogue();
    let mut out = Vec::new();
    for p_idx in 0..cat.partitions.len() {
        let pid = PartitionId(p_idx as u32);
        let n_ch = cat.partition(pid).frequencies_hz.len();
        let req = AccessRequest {
            partitions: vec![pid],
            data_group: "base".into(),
            roles: Roles::PAYLOAD,
            channels: 0..n_ch,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            weights: WeightRequest::Stored,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let mut trav = obs.bind_read(&req).expect("bind");
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).expect("read") {
            if let Some(flags) = batch.group.flags {
                out.extend(flags.iter().copied());
            }
        }
    }
    out
}

fn request_for(mode: FlagDataMode) -> FlagDataRequest {
    match mode {
        FlagDataMode::Clip => FlagDataRequest {
            mode,
            clipminmax: Some([0.0, 20.0]),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Tfcrop => FlagDataRequest {
            mode,
            timecutoff: 3.0,
            freqcutoff: 3.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Rflag => FlagDataRequest {
            mode,
            timedevscale: 3.0,
            freqdevscale: 3.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Extend => FlagDataRequest {
            mode,
            extendpols: true,
            flagneartime: true,
            flagnearfreq: true,
            growaround: true,
            growtime: 25.0,
            growfreq: 25.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Summary => FlagDataRequest {
            mode,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Shadow => FlagDataRequest {
            mode,
            shadow: ShadowOptions {
                tolerance_m: 10.0,
                additional: Vec::new(),
                enabled: true,
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Elevation => FlagDataRequest {
            mode,
            elevation_limits_deg: [15.0, 90.0],
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Antint => FlagDataRequest {
            mode,
            antint: AntennaIntegrationOptions {
                reference_antenna: "ANT0".into(),
                min_channel_fraction: 0.5,
                verbose: false,
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataMode::Quack => FlagDataRequest {
            mode,
            quackinterval: 10.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        _ => unreachable!(),
    }
}

#[test]
fn sweep1_peak_memory_is_flat_in_group_count_on_msv2_and_msv4() {
    let temp = tempdir().expect("tempdir");
    let ns = [2usize, 8, 32];
    let policy = FlaggingRunPolicy {
        budget_bytes: 32 << 20,
        batch_bytes: 4096,
    };

    for &mode in &[
        FlagDataMode::Clip,
        FlagDataMode::Tfcrop,
        FlagDataMode::Rflag,
        FlagDataMode::Extend,
    ] {
        let mut v2_peaks = Vec::new();
        let mut v4_peaks = Vec::new();
        for &n in &ns {
            let v2_src = create_multi_spw_ms(
                temp.path(),
                &format!("sweep1_v2_{mode:?}_{n}.ms"),
                n,
                8,
                16,
                false,
            );
            let v4_src = convert_to_msv4(
                &v2_src,
                &temp.path().join(format!("sweep1_v4_{mode:?}_{n}.ps.zarr")),
            );
            let req = request_for(mode);
            let r2 = run_observation_flagdata_with_policy(&v2_src, &req, true, policy)
                .expect("msv2 sweep1");
            let r4 = run_observation_flagdata_with_policy(&v4_src, &req, true, policy)
                .expect("msv4 sweep1");
            assert!(r2.peak_total_bytes > 0);
            assert!(r4.peak_total_bytes > 0);
            match mode {
                FlagDataMode::Clip => {
                    assert_eq!(r2.plan.mutation_order, MutationOrder::DirectStream);
                    assert_eq!(r2.plan.passes, 1);
                }
                FlagDataMode::Tfcrop => {
                    assert_eq!(r2.plan.mutation_order, MutationOrder::StatisticsThenPatch);
                    assert_eq!(r2.plan.passes, 1);
                }
                _ => {
                    assert_eq!(r2.plan.mutation_order, MutationOrder::StatisticsThenPatch);
                    assert_eq!(r2.plan.passes, 2);
                }
            }
            v2_peaks.push((r2.peak_total_bytes, r2.peak_memory));
            v4_peaks.push((r4.peak_total_bytes, r4.peak_memory));
        }

        for (label, peaks) in [("msv2", &v2_peaks), ("msv4", &v4_peaks)] {
            let (p2, b2) = peaks[0];
            let (p32, b32) = peaks[2];
            assert!(
                p32 <= (p2 * 2).max(p2 + 8192),
                "{label} {mode:?} total peak grew with N=2->32: p2={p2}, p32={p32}"
            );
            assert!(
                b32.payload_and_fit_windows_bytes
                    <= (b2.payload_and_fit_windows_bytes * 2)
                        .max(b2.payload_and_fit_windows_bytes + 4096),
                "{label} {mode:?} payload bucket grew: {b2:?} -> {b32:?}"
            );
            assert!(
                b32.masks_and_halos_bytes
                    <= (b2.masks_and_halos_bytes * 2).max(b2.masks_and_halos_bytes + 4096),
                "{label} {mode:?} masks/halos bucket grew: {b2:?} -> {b32:?}"
            );
            assert!(
                b32.aggregate_state_bytes
                    <= (b2.aggregate_state_bytes * 2).max(b2.aggregate_state_bytes + 4096),
                "{label} {mode:?} aggregate bucket grew: {b2:?} -> {b32:?}"
            );
            assert!(
                b32.queued_updates_bytes
                    <= (b2.queued_updates_bytes * 2).max(b2.queued_updates_bytes + 4096),
                "{label} {mode:?} queued bucket grew: {b2:?} -> {b32:?}"
            );
        }
    }
}

#[test]
fn sweep2_over_budget_refuses_before_writing_flags() {
    let temp = tempdir().expect("tempdir");
    let v2_path = create_multi_spw_ms(temp.path(), "sweep2.ms", 1, 8, 64, false);
    let v4_path = convert_to_msv4(&v2_path, &temp.path().join("sweep2.ps.zarr"));

    for store in [&v2_path, &v4_path] {
        let before = snapshot_all_flags(store);
        for &mode in &[
            FlagDataMode::Clip,
            FlagDataMode::Tfcrop,
            FlagDataMode::Rflag,
            FlagDataMode::Extend,
        ] {
            let tight = FlaggingRunPolicy {
                budget_bytes: 256,
                batch_bytes: 128,
            };
            let err = run_observation_flagdata_with_policy(store, &request_for(mode), true, tight)
                .expect_err("tight budget must refuse");
            match err {
                FlaggingError::ObservationOverBudget {
                    required, budget, ..
                } => assert!(required > budget),
                other => panic!("expected ObservationOverBudget for {mode:?}, got {other:?}"),
            }
            let after = snapshot_all_flags(store);
            assert_eq!(
                before, after,
                "OverBudget must not mutate flags for {mode:?}"
            );
        }
    }
}

#[test]
fn fragment_boundary_invariance_matches_across_batch_sizes_and_legacy_msv2() {
    let temp = tempdir().expect("tempdir");
    let base_v2 = create_multi_spw_ms(temp.path(), "frag_base.ms", 2, 10, 16, false);
    let base_v4 = convert_to_msv4(&base_v2, &temp.path().join("frag_base.ps.zarr"));

    for &mode in &[
        FlagDataMode::Tfcrop,
        FlagDataMode::Rflag,
        FlagDataMode::Extend,
    ] {
        let req = request_for(mode);

        let v2_tiny = temp.path().join(format!("v2_tiny_{mode:?}.ms"));
        let v2_huge = temp.path().join(format!("v2_huge_{mode:?}.ms"));
        let v2_leg = temp.path().join(format!("v2_leg_{mode:?}.ms"));
        copy_dir_recursive(&base_v2, &v2_tiny).unwrap();
        copy_dir_recursive(&base_v2, &v2_huge).unwrap();
        copy_dir_recursive(&base_v2, &v2_leg).unwrap();

        let r_tiny = run_observation_flagdata_with_policy(
            &v2_tiny,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 64 << 20,
                batch_bytes: 1,
            },
        )
        .expect("v2 tiny");
        let r_huge = run_observation_flagdata_with_policy(
            &v2_huge,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 64 << 20,
                batch_bytes: 64 << 20,
            },
        )
        .expect("v2 huge");
        assert_eq!(r_tiny.report.flagged_samples, r_huge.report.flagged_samples);
        assert_eq!(r_tiny.report.changed_samples, r_huge.report.changed_samples);
        assert_eq!(
            snapshot_all_flags(&v2_tiny),
            snapshot_all_flags(&v2_huge),
            "MSv2 {mode:?} flags differed across batch_bytes=1 vs 64MiB"
        );

        let r_leg = flagdata_path(&v2_leg, &req).expect("legacy flagdata_path");
        assert_eq!(
            r_huge.report.flagged_samples, r_leg.flagged_samples,
            "MSv2 {mode:?} flagged count differed from legacy"
        );
        assert_eq!(
            snapshot_all_flags(&v2_huge),
            snapshot_all_flags(&v2_leg),
            "MSv2 {mode:?} flags differed from legacy flagdata_path"
        );

        let v4_tiny = temp.path().join(format!("v4_tiny_{mode:?}.ps.zarr"));
        let v4_huge = temp.path().join(format!("v4_huge_{mode:?}.ps.zarr"));
        copy_dir_recursive(&base_v4, &v4_tiny).unwrap();
        copy_dir_recursive(&base_v4, &v4_huge).unwrap();

        let r4_tiny = run_observation_flagdata_with_policy(
            &v4_tiny,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 64 << 20,
                batch_bytes: 1,
            },
        )
        .expect("v4 tiny");
        let r4_huge = run_observation_flagdata_with_policy(
            &v4_huge,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 64 << 20,
                batch_bytes: 64 << 20,
            },
        )
        .expect("v4 huge");
        assert_eq!(
            r4_tiny.report.flagged_samples,
            r4_huge.report.flagged_samples
        );
        assert_eq!(
            r4_tiny.report.changed_samples,
            r4_huge.report.changed_samples
        );
        assert_eq!(
            snapshot_all_flags(&v4_tiny),
            snapshot_all_flags(&v4_huge),
            "MSv4 {mode:?} flags differed across batch_bytes=1 vs 64MiB"
        );
    }
}

#[test]
fn manual_unflag_on_msv4_preserves_nan_weight_padding_cells() {
    let temp = tempdir().expect("tempdir");
    let v2_path = create_multi_spw_ms(temp.path(), "sparse.ms", 1, 6, 8, true);
    let v4_path = convert_to_msv4(&v2_path, &temp.path().join("sparse.ps.zarr"));

    let unflag_req = FlagDataRequest {
        mode: FlagDataMode::Manual,
        action: FlagDataAction::Unflag,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let report = run_observation_flagdata_with_policy(
        &v4_path,
        &unflag_req,
        true,
        FlaggingRunPolicy::default(),
    )
    .expect("manual unflag on sparse MSv4");
    assert!(report.report.total_samples > 0);

    let obs = open(&v4_path, &OpenOptions::default()).expect("reopen msv4");
    let req = AccessRequest {
        partitions: vec![PartitionId(0)],
        data_group: "base".into(),
        roles: Roles::PAYLOAD,
        channels: 0..8,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let mut trav = obs.bind_read(&req).expect("bind");
    let mut bufs = BatchBuffers::default();
    let mut saw_padding = false;
    while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).expect("read") {
        let weights = batch.group.weights.expect("weights");
        let flags = batch.group.flags.expect("flags");
        for (&w, &f) in weights.iter().zip(flags.iter()) {
            if !w.is_finite() {
                saw_padding = true;
                assert!(f, "padding cell must stay flagged after unflag");
            } else {
                assert!(!f, "valid cell should be unflagged");
            }
        }
    }
    assert!(saw_padding, "fixture must contain NaN-weight padding cells");
}

#[test]
fn sweep3_peak_memory_is_flat_in_time_chunk_count_on_msv2_and_msv4() {
    let temp = tempdir().expect("tempdir");
    let ns = [2usize, 8, 32];
    let policy = FlaggingRunPolicy {
        budget_bytes: 32 << 20,
        batch_bytes: 1024,
    };

    for &mode in &[
        FlagDataMode::Clip,
        FlagDataMode::Tfcrop,
        FlagDataMode::Rflag,
        FlagDataMode::Summary,
        FlagDataMode::Shadow,
        FlagDataMode::Elevation,
        FlagDataMode::Antint,
        FlagDataMode::Quack,
        FlagDataMode::Extend,
    ] {
        let mut req = request_for(mode);
        if mode == FlagDataMode::Extend {
            // Two-pass growtime holds O(N_chunks) per-chunk tallies across passes; test 3-slice +
            // spatial growth with growtime=0 here to assert O(1) scan-count memory on MSv2 & MSv4.
            req.growtime = 0.0;
        }
        let mut v2_peaks = Vec::new();
        let mut v4_peaks = Vec::new();
        for &n_scans in &ns {
            let v2_src = create_multi_spw_scan_ms(
                temp.path(),
                &format!("sweep3_v2_{mode:?}_{n_scans}.ms"),
                1,
                n_scans,
                4,
                16,
                false,
            );
            let v4_src = convert_to_msv4(
                &v2_src,
                &temp
                    .path()
                    .join(format!("sweep3_v4_{mode:?}_{n_scans}.ps.zarr")),
            );
            let write = mode != FlagDataMode::Summary;
            let r2 = run_observation_flagdata_with_policy(&v2_src, &req, write, policy)
                .expect("msv2 sweep3");
            let mut req_v4 = req.clone();
            if mode == FlagDataMode::Antint {
                req_v4.antint.reference_antenna = "ANT0_ST0".into();
            }
            let r4 = run_observation_flagdata_with_policy(&v4_src, &req_v4, write, policy)
                .expect("msv4 sweep3");
            v2_peaks.push((r2.peak_total_bytes, r2.peak_memory));
            v4_peaks.push((r4.peak_total_bytes, r4.peak_memory));
        }

        for (label, peaks) in [("msv2", &v2_peaks), ("msv4", &v4_peaks)] {
            let (p2, b2) = peaks[0];
            let (p32, b32) = peaks[2];
            assert!(
                p32 <= (p2 * 2).max(p2 + 8192),
                "{label} {mode:?} sweep3 peak grew with n_scans=2->32: p2={p2}, p32={p32}"
            );
            assert!(
                b32.payload_and_fit_windows_bytes
                    <= (b2.payload_and_fit_windows_bytes * 2)
                        .max(b2.payload_and_fit_windows_bytes + 4096),
                "{label} {mode:?} sweep3 payload bucket grew: {b2:?} -> {b32:?}"
            );
            assert!(
                b32.masks_and_halos_bytes
                    <= (b2.masks_and_halos_bytes * 2).max(b2.masks_and_halos_bytes + 4096),
                "{label} {mode:?} sweep3 masks/halos bucket grew: {b2:?} -> {b32:?}"
            );
            assert!(
                b32.queued_updates_bytes
                    <= (b2.queued_updates_bytes * 2).max(b2.queued_updates_bytes + 4096),
                "{label} {mode:?} sweep3 queued bucket grew: {b2:?} -> {b32:?}"
            );
        }
    }
}
