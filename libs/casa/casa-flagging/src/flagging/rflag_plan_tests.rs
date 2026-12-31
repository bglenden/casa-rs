// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regressions for mixed MSv2 `flagdata` lists containing `rflag` (#2975).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use tempfile::TempDir;

use super::program::flagdata_ms_program;
use super::{FlagDataAction, FlagDataMode, FlagDataRequest};

const CASA_BASE_TIMEDEV: f64 = 0.041_315_926_277_124_895;
const CASA_BASE_FREQDEV: f64 = 0.014_708_785_269_804_858;
const CASA_CH3_TIMEDEV: f64 = 0.041_448_778_199_557_75;
const CASA_CH3_FREQDEV: f64 = 0.014_102_335_703_852_628;

fn extract_ms_trial(tmp: &Path, name: &str, preset_chan3: bool) -> PathBuf {
    let dir = tmp.join(name);
    fs::create_dir_all(&dir).unwrap();
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
    let status = Command::new("tar")
        .args(["-xzf"])
        .arg(&archive)
        .arg("-C")
        .arg(&dir)
        .status()
        .expect("run tar");
    assert!(status.success(), "tar extract failed");
    let ms_path = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "ms"))
        .expect("extracted ms_trial.ms");
    let mut ms = MeasurementSet::open(&ms_path).unwrap();
    for row in 0..ms.row_count() {
        let mut flag = match ms
            .main_table()
            .cell_accessor(row, "FLAG")
            .unwrap()
            .value()
            .unwrap()
        {
            Some(Value::Array(ArrayValue::Bool(arr))) => arr.clone(),
            other => panic!("unexpected FLAG cell: {other:?}"),
        };
        flag.fill(false);
        if preset_chan3 {
            let n_corr = flag.shape()[0];
            for corr in 0..n_corr {
                flag[[corr, 3]] = true;
            }
        }
        ms.main_table_mut()
            .cell_accessor_mut(row, "FLAG")
            .unwrap()
            .set(Value::Array(ArrayValue::Bool(flag)))
            .unwrap();
        ms.main_table_mut()
            .cell_accessor_mut(row, "FLAG_ROW")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Bool(false)))
            .unwrap();
    }
    ms.save().unwrap();
    ms_path
}

fn dir_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    files
}

fn flag_counts(ms_path: &Path) -> (usize, usize, usize, Vec<bool>) {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let mut total = 0usize;
    let mut ch3 = 0usize;
    let mut flag_row_true = 0usize;
    let mut flat = Vec::new();
    for row in 0..ms.row_count() {
        let arr = match ms
            .main_table()
            .cell_accessor(row, "FLAG")
            .unwrap()
            .value()
            .unwrap()
        {
            Some(Value::Array(ArrayValue::Bool(arr))) => arr,
            other => panic!("unexpected FLAG cell: {other:?}"),
        };
        for c in 0..arr.shape()[0] {
            for k in 0..arr.shape()[1] {
                let v = arr[[c, k]];
                flat.push(v);
                total += usize::from(v);
                if k == 3 && v {
                    ch3 += 1;
                }
            }
        }
        if matches!(
            ms.main_table()
                .cell_accessor(row, "FLAG_ROW")
                .unwrap()
                .value()
                .unwrap(),
            Some(Value::Scalar(ScalarValue::Bool(true)))
        ) {
            flag_row_true += 1;
        }
    }
    (total, ch3, flag_row_true, flat)
}

fn read_vis_weights(ms_path: &Path) -> (Vec<u8>, Vec<u8>) {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let mut data_bytes = Vec::new();
    let mut weight_bytes = Vec::new();
    for row in 0..ms.row_count() {
        if let Some(Value::Array(ArrayValue::Complex32(arr))) = ms
            .main_table()
            .cell_accessor(row, "DATA")
            .unwrap()
            .value()
            .unwrap()
        {
            for v in arr {
                data_bytes.extend_from_slice(&v.re.to_le_bytes());
                data_bytes.extend_from_slice(&v.im.to_le_bytes());
            }
        }
        if let Some(Value::Array(ArrayValue::Float32(arr))) = ms
            .main_table()
            .cell_accessor(row, "WEIGHT")
            .unwrap()
            .value()
            .unwrap()
        {
            for v in arr {
                weight_bytes.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
    (data_bytes, weight_bytes)
}

fn manual_ch3(action: FlagDataAction) -> FlagDataRequest {
    FlagDataRequest {
        mode: FlagDataMode::Manual,
        action,
        casa_row_selection: true,
        spw: Some("0:3".into()),
        selection: MsSelection {
            spw: Some("0:3".into()),
            ..MsSelection::default()
        },
        flagbackup: false,
        ..FlagDataRequest::default()
    }
}

fn rflag_req(extendflags: bool) -> FlagDataRequest {
    FlagDataRequest {
        mode: FlagDataMode::Rflag,
        casa_row_selection: true,
        rflag_window: Some(3),
        extendflags,
        flagbackup: false,
        ..FlagDataRequest::default()
    }
}

fn summary_req() -> FlagDataRequest {
    FlagDataRequest {
        mode: FlagDataMode::Summary,
        casa_row_selection: true,
        flagbackup: false,
        ..FlagDataRequest::default()
    }
}

fn assert_rflag_pair(report: &super::FlagDataReport, expected_t: f64, expected_f: f64) {
    let r = report.rflag_report.as_ref().expect("rflag_report");
    assert_eq!(r.timedev.len(), 1);
    assert_eq!(r.freqdev.len(), 1);
    assert!(
        (r.timedev[0][2] - expected_t).abs() < 1e-12,
        "timedev {} != {}",
        r.timedev[0][2],
        expected_t
    );
    assert!(
        (r.freqdev[0][2] - expected_f).abs() < 1e-12,
        "freqdev {} != {}",
        r.freqdev[0][2],
        expected_f
    );
}

#[test]
fn mixed_calculate_matches_casa_and_preserves_summary_and_disk_bytes() {
    let tmp = TempDir::new().unwrap();
    let ms_clean = extract_ms_trial(tmp.path(), "clean_calc", false);
    let snap_clean = dir_snapshot(&ms_clean);

    let solo = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[rflag_req(false)],
        false,
        false,
        None,
    )
    .unwrap();
    assert_rflag_pair(
        solo[0].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );

    let man_rflag = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[manual_ch3(FlagDataAction::Flag), rflag_req(false)],
        false,
        true,
        None,
    )
    .unwrap();
    assert_rflag_pair(
        man_rflag[1].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );

    let rflag_man = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[rflag_req(false), manual_ch3(FlagDataAction::Flag)],
        false,
        true,
        None,
    )
    .unwrap();
    assert_rflag_pair(
        rflag_man[0].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );

    let man_sum_rflag = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[
            manual_ch3(FlagDataAction::Flag),
            summary_req(),
            rflag_req(false),
        ],
        false,
        true,
        None,
    )
    .unwrap();
    let sum = man_sum_rflag[1].as_ref().unwrap().summary.as_ref().unwrap();
    assert_eq!((sum.overall.flagged, sum.overall.total), (480, 3840));
    assert_rflag_pair(
        man_sum_rflag[2].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );

    let rflag_man_rflag = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[
            rflag_req(false),
            manual_ch3(FlagDataAction::Flag),
            rflag_req(false),
        ],
        false,
        true,
        None,
    )
    .unwrap();
    assert_rflag_pair(
        rflag_man_rflag[0].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );
    assert_rflag_pair(
        rflag_man_rflag[2].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );

    let clip_req = FlagDataRequest {
        mode: FlagDataMode::Clip,
        casa_row_selection: true,
        clipminmax: Some([0.0, 0.05]),
        clipoutside: Some(true),
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let clip_sum_rflag = flagdata_ms_program(
        MeasurementSet::open(&ms_clean).unwrap(),
        &[clip_req, summary_req(), rflag_req(false)],
        false,
        true,
        None,
    )
    .unwrap();
    let csum = clip_sum_rflag[1]
        .as_ref()
        .unwrap()
        .summary
        .as_ref()
        .unwrap();
    assert_eq!((csum.overall.flagged, csum.overall.total), (3000, 3840));
    assert_rflag_pair(
        clip_sum_rflag[2].as_ref().unwrap(),
        CASA_BASE_TIMEDEV,
        CASA_BASE_FREQDEV,
    );
    assert_eq!(dir_snapshot(&ms_clean), snap_clean);

    let ms_ch3 = extract_ms_trial(tmp.path(), "ch3_calc", true);
    let snap_ch3 = dir_snapshot(&ms_ch3);
    let unflag_sum_rflag = flagdata_ms_program(
        MeasurementSet::open(&ms_ch3).unwrap(),
        &[
            manual_ch3(FlagDataAction::Unflag),
            summary_req(),
            rflag_req(false),
        ],
        false,
        true,
        None,
    )
    .unwrap();
    let usum = unflag_sum_rflag[1]
        .as_ref()
        .unwrap()
        .summary
        .as_ref()
        .unwrap();
    assert_eq!((usum.overall.flagged, usum.overall.total), (0, 3840));
    assert_rflag_pair(
        unflag_sum_rflag[2].as_ref().unwrap(),
        CASA_CH3_TIMEDEV,
        CASA_CH3_FREQDEV,
    );
    assert_eq!(dir_snapshot(&ms_ch3), snap_ch3);
}

#[test]
fn mixed_apply_and_replay_match_casa_counts_and_keep_columns_unchanged() {
    let tmp = TempDir::new().unwrap();
    let run_case = |name: &str, preset: bool, reqs: Vec<FlagDataRequest>| {
        let ms_path = extract_ms_trial(tmp.path(), name, preset);
        let vw_before = read_vis_weights(&ms_path);
        flagdata_ms_program(
            MeasurementSet::open(&ms_path).unwrap(),
            &reqs,
            true,
            true,
            None,
        )
        .unwrap();
        assert_eq!(read_vis_weights(&ms_path), vw_before);
        flag_counts(&ms_path)
    };

    let (man_rf, _, man_rf_fr, man_rf_bits) = run_case(
        "app_man_rf_noext",
        false,
        vec![manual_ch3(FlagDataAction::Flag), rflag_req(false)],
    );
    assert_eq!((man_rf, man_rf_fr), (764, 0));

    let (rf_man, _, rf_man_fr, rf_man_bits) = run_case(
        "app_rf_man_noext",
        false,
        vec![rflag_req(false), manual_ch3(FlagDataAction::Flag)],
    );
    assert_eq!((rf_man, rf_man_fr), (764, 0));
    assert_eq!(man_rf_bits, rf_man_bits);

    let (man_rf_ext, _, fr, _) = run_case(
        "app_man_rf_ext",
        false,
        vec![manual_ch3(FlagDataAction::Flag), rflag_req(true)],
    );
    assert_eq!((man_rf_ext, fr), (1280, 0));

    let (unf_rf, unf_rf_ch3, fr, _) = run_case(
        "app_unf_rf_noext",
        true,
        vec![manual_ch3(FlagDataAction::Unflag), rflag_req(false)],
    );
    assert_eq!((unf_rf, unf_rf_ch3, fr), (289, 0, 0));

    let (unf_rf_ext, _, fr, _) = run_case(
        "app_unf_rf_ext",
        true,
        vec![manual_ch3(FlagDataAction::Unflag), rflag_req(true)],
    );
    assert_eq!((unf_rf_ext, fr), (928, 0));

    let (rf_unf_ext, _, fr, _) = run_case(
        "app_rf_unf_ext",
        true,
        vec![rflag_req(true), manual_ch3(FlagDataAction::Unflag)],
    );
    assert_eq!((rf_unf_ext, fr), (816, 0));

    // CASA FlagAgentRFlag checks getModifiedFlags (not getOriginalFlags) when writing:
    // tiny freqdev re-flags channel 3 after unflag, while tiny timedev leaves SumWeight == 0.
    let mut tiny_freq = rflag_req(false);
    tiny_freq.timedev_by_field_spw.insert((0, 0), 100.0);
    tiny_freq.freqdev_by_field_spw.insert((0, 0), 0.0001);
    let (tf_total, tf_ch3, _, _) = run_case(
        "app_unf_tiny_freq",
        true,
        vec![manual_ch3(FlagDataAction::Unflag), tiny_freq],
    );
    assert_eq!((tf_total, tf_ch3), (3767, 480));

    let mut tiny_time = rflag_req(false);
    tiny_time.timedev_by_field_spw.insert((0, 0), 0.0001);
    tiny_time.freqdev_by_field_spw.insert((0, 0), 100.0);
    let (tt_total, tt_ch3, _, _) = run_case(
        "app_unf_tiny_time",
        true,
        vec![manual_ch3(FlagDataAction::Unflag), tiny_time],
    );
    assert_eq!((tt_total, tt_ch3), (3360, 0));

    // Replay calculate thresholds into both mixed apply and standalone solo apply.
    let mut replay = rflag_req(false);
    replay
        .timedev_by_field_spw
        .insert((0, 0), CASA_BASE_TIMEDEV);
    replay
        .freqdev_by_field_spw
        .insert((0, 0), CASA_BASE_FREQDEV);
    let (rep_mix, _, _, rep_mix_bits) = run_case(
        "app_replay_mix",
        false,
        vec![manual_ch3(FlagDataAction::Flag), replay.clone()],
    );
    let (rep_solo, _, _, mut rep_solo_bits) = run_case("app_replay_solo", false, vec![replay]);
    assert_eq!((rep_mix, rep_solo), (764, 320));
    for row in 0..120 {
        for corr in 0..4 {
            rep_solo_bits[(row * 4 + corr) * 8 + 3] = true;
        }
    }
    assert_eq!(rep_mix_bits, rep_solo_bits);
}

#[test]
fn pre_mutated_in_memory_ms_uses_caller_input_flags_not_disk() {
    let tmp = TempDir::new().unwrap();
    let ms_path = extract_ms_trial(tmp.path(), "in_mem_rflag", false);
    let snap = dir_snapshot(&ms_path);
    let mut ms = MeasurementSet::open(&ms_path).unwrap();
    // Mutate channel 3 in-memory without saving to disk; RFlag must see the caller's input view.
    for row in 0..ms.row_count() {
        let mut flag = match ms
            .main_table()
            .cell_accessor(row, "FLAG")
            .unwrap()
            .value()
            .unwrap()
        {
            Some(Value::Array(ArrayValue::Bool(arr))) => arr.clone(),
            other => panic!("unexpected FLAG cell: {other:?}"),
        };
        for corr in 0..flag.shape()[0] {
            flag[[corr, 3]] = true;
        }
        ms.main_table_mut()
            .cell_accessor_mut(row, "FLAG")
            .unwrap()
            .set(Value::Array(ArrayValue::Bool(flag)))
            .unwrap();
    }
    let reports = flagdata_ms_program(
        ms,
        &[
            manual_ch3(FlagDataAction::Unflag),
            summary_req(),
            rflag_req(false),
        ],
        false,
        true,
        None,
    )
    .unwrap();
    let sum = reports[1].as_ref().unwrap().summary.as_ref().unwrap();
    assert_eq!((sum.overall.flagged, sum.overall.total), (0, 3840));
    assert_rflag_pair(
        reports[2].as_ref().unwrap(),
        CASA_CH3_TIMEDEV,
        CASA_CH3_FREQDEV,
    );
    assert_eq!(dir_snapshot(&ms_path), snap);
}
