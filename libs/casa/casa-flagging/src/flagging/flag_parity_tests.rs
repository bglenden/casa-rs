// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parity tests for direct `BoolGrid` persistence, C/F packing, TFCrop zero-fill,
//! multi-command `list` mode summary caching, and packed `summary` reads.

use std::path::Path;

use casa_core::ArrayValue;
use casa_ms::MeasurementSet;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::TempDir;

use super::clip_columns::ClipColumns;
use super::correlation::{RflagCorrelations, TfcropCorrelations};
use super::rflag_stream::stream_rflag_batches_impl;
use super::tfcrop::{TfcropFit, TfcropPasses};
use super::tfcrop_stream::stream_tfcrop_batches_impl;
use super::tile_scan_tests::{build_fixture_ms, copy_dir_recursive, read_all_flags};
use super::{FlagDataColumn, FlagDataMode, FlagDataRequest, TfcropOptions};

#[test]
fn direct_bool_grid_persist_matches_staged_write_for_rflag_tfcrop_and_extend() {
    let tmp = TempDir::new().unwrap();
    let base = build_fixture_ms(tmp.path(), "base_direct.ms", true);
    let rows: Vec<usize> = {
        let ms = MeasurementSet::open(&base).unwrap();
        (0..ms.row_count()).collect()
    };

    // 1. rflag with direct_persist = true vs false
    let rflag_staged = tmp.path().join("rflag_staged.ms");
    let rflag_direct = tmp.path().join("rflag_direct.ms");
    copy_dir_recursive(&base, &rflag_staged);
    copy_dir_recursive(&base, &rflag_direct);
    let rflag_req = FlagDataRequest {
        mode: FlagDataMode::Rflag,
        casa_row_selection: true,
        rflag_window: Some(7),
        timedevscale: 3.0,
        freqdevscale: 3.0,
        extendflags: true,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let run_rflag = |path: &Path, direct: bool| {
        let mut ms = MeasurementSet::open(path).unwrap();
        let corrs = RflagCorrelations::read(&ms, None, FlagDataColumn::Data).unwrap();
        let mut cols = ClipColumns::bind(ms.main_table(), FlagDataColumn::Data, false, None)
            .unwrap()
            .unwrap();
        let changes = stream_rflag_batches_impl(
            &mut ms,
            &rows,
            None,
            &rflag_req,
            false,
            Some(&mut cols),
            Some(&corrs),
            true,
            None,
            None,
            true,
            direct,
        )
        .unwrap();
        if !direct {
            ms.save().unwrap();
        }
        assert_eq!(changes.already_persisted, direct);
        changes
    };
    let rs = run_rflag(&rflag_staged, false);
    let rd = run_rflag(&rflag_direct, true);
    assert_eq!(rd.changed_samples, rs.changed_samples);
    assert_eq!(rd.summary, rs.summary);
    assert_eq!(read_all_flags(&rflag_direct), read_all_flags(&rflag_staged));

    // 2. tfcrop with direct_persist = true vs false
    let tfcrop_staged = tmp.path().join("tfcrop_staged.ms");
    let tfcrop_direct = tmp.path().join("tfcrop_direct.ms");
    copy_dir_recursive(&base, &tfcrop_staged);
    copy_dir_recursive(&base, &tfcrop_direct);
    let tf_opts = TfcropOptions {
        max_pieces: 5,
        frequency_fit: TfcropFit::Poly,
        time_fit: TfcropFit::Line,
        passes: TfcropPasses::FrequencyThenTime,
        ..TfcropOptions::default()
    };
    let tf_req = FlagDataRequest {
        mode: FlagDataMode::Tfcrop,
        casa_row_selection: true,
        tfcrop: Some(tf_opts),
        extendflags: true,
        flagbackup: false,
        ..FlagDataRequest::default()
    };
    let run_tf = |path: &Path, direct: bool| {
        let mut ms = MeasurementSet::open(path).unwrap();
        let corrs = TfcropCorrelations::read(&ms, None, FlagDataColumn::Data).unwrap();
        let mut cols = ClipColumns::bind(ms.main_table(), FlagDataColumn::Data, false, None)
            .unwrap()
            .unwrap();
        let changes = stream_tfcrop_batches_impl(
            &mut ms,
            &rows,
            None,
            &tf_req,
            Some(&mut cols),
            Some(&corrs),
            Some(tf_opts),
            None,
            None,
            true,
            direct,
        )
        .unwrap();
        if !direct {
            ms.save().unwrap();
        }
        assert_eq!(changes.already_persisted, direct);
        changes
    };
    let ts = run_tf(&tfcrop_staged, false);
    let td = run_tf(&tfcrop_direct, true);
    assert_eq!(td.changed_samples, ts.changed_samples);
    assert_eq!(td.summary, ts.summary);
    assert_eq!(
        read_all_flags(&tfcrop_direct),
        read_all_flags(&tfcrop_staged)
    );

    // 3. extend with direct_persist = true (both casa_row_selection = true and false)
    for casa_sel in [true, false] {
        let ext_staged = tmp.path().join(format!("ext_staged_{casa_sel}.ms"));
        let ext_direct = tmp.path().join(format!("ext_direct_{casa_sel}.ms"));
        copy_dir_recursive(&rflag_direct, &ext_staged);
        copy_dir_recursive(&rflag_direct, &ext_direct);
        let ext_req = FlagDataRequest {
            mode: FlagDataMode::Extend,
            casa_row_selection: casa_sel,
            growtime: 20.0,
            growfreq: 20.0,
            extendpols: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let run_ext = |path: &Path, direct: bool| {
            let mut ms = MeasurementSet::open(path).unwrap();
            let p = path.display().to_string();
            let changes = super::extend_tile_scan::try_apply_extend_tile_scan_impl(
                &mut ms,
                &rows,
                None,
                None,
                &ext_req,
                &p,
                usize::MAX,
                direct,
            )
            .unwrap()
            .expect("extend tile scan");
            if !direct {
                ms.save().unwrap();
            }
            assert_eq!(changes.already_persisted, direct);
            changes
        };
        let es = run_ext(&ext_staged, false);
        let ed = run_ext(&ext_direct, true);
        assert_eq!(ed.changed_samples, es.changed_samples);
        assert_eq!(ed.summary, es.summary);
        let on_disk = {
            let ms = MeasurementSet::open(&ext_direct).unwrap();
            super::summarize_flags(&ms, &rows, None).unwrap()
        };
        assert_eq!(ed.summary, Some(on_disk));
        assert_eq!(read_all_flags(&ext_direct), read_all_flags(&ext_staged));
    }
}

#[test]
fn pack_flag_batch_transposes_c_order_and_matches_fortran_order() {
    let n_corr = 4usize;
    let n_chan = 6usize;
    let c_data: Vec<bool> = (0..n_corr * n_chan)
        .map(|i| i % 3 == 0 || i == 17)
        .collect();
    let c_arr = ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]), c_data.clone()).unwrap();
    let mut f_data = vec![false; n_corr * n_chan];
    for c in 0..n_corr {
        for k in 0..n_chan {
            f_data[k * n_corr + c] = c_data[c * n_chan + k];
        }
    }
    let f_arr = ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), f_data.clone()).unwrap();
    let packed = super::pack_flag_batch(vec![ArrayValue::Bool(c_arr), ArrayValue::Bool(f_arr)]);
    let casa_ms::MeasurementSetMutationColumnValues::BoolGrid { cell_shape, values } = packed
    else {
        panic!("expected BoolGrid for mixed C/F 2D arrays");
    };
    assert_eq!(cell_shape, [n_corr, n_chan]);
    assert_eq!(&values[..n_corr * n_chan], f_data.as_slice());
    assert_eq!(&values[n_corr * n_chan..], f_data.as_slice());
}

#[test]
fn tfcrop_zero_fill_matches_reference_in_place_recurrence() {
    let ref_zero_fill = |data: &[f32]| {
        let mut tdata = data.to_vec();
        for i in 0..tdata.len() {
            if tdata[i] != 0.0 {
                continue;
            }
            if i == 0 {
                if let Some((idx, _)) = tdata.iter().enumerate().skip(1).find(|(_, v)| **v != 0.0) {
                    tdata[i] = tdata[idx];
                }
            } else {
                let left = (0..=i).rev().find(|&idx| tdata[idx] != 0.0);
                let right = (i + 1..tdata.len()).find(|&idx| tdata[idx] != 0.0);
                match (left, right) {
                    (Some(l), Some(r)) => tdata[i] = (tdata[l] + tdata[r]) / 2.0,
                    (Some(l), None) => tdata[i] = tdata[l],
                    (None, Some(r)) => tdata[i] = tdata[r],
                    (None, None) => {}
                }
            }
        }
        tdata
    };
    for case in [
        vec![0.0, 0.0, 4.0, 0.0, 0.0, 10.0, 0.0, 0.0],
        vec![3.0, 0.0, -3.0, 0.0, 0.0, 8.0],
        vec![0.0, 0.0, 0.0],
        vec![1.0, 2.0, 3.0],
    ] {
        let mut f1 = vec![false; case.len()];
        let mut f2 = vec![false; case.len()];
        let filled = ref_zero_fill(&case);
        let fast = super::tfcrop_fit_piecewise_poly(&case, &mut f1, 5, 4, true);
        let reference = super::tfcrop_fit_piecewise_poly(&filled, &mut f2, 5, 4, true);
        assert_eq!(f1, f2);
        for (a, b) in fast.iter().zip(&reference) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }
}

#[test]
fn list_mode_and_summary_packed_match_exact_counts() {
    let tmp = TempDir::new().unwrap();
    let ms_path = build_fixture_ms(tmp.path(), "list_summary.ms", false);
    let requests = vec![
        FlagDataRequest {
            mode: FlagDataMode::Manual,
            casa_row_selection: true,
            selection: casa_ms::selection::MsSelection {
                spw: Some("0".into()),
                ..Default::default()
            },
            spw: Some("0:0~3".into()),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Manual,
            casa_row_selection: true,
            selection: casa_ms::selection::MsSelection {
                scan: Some("1".into()),
                ..Default::default()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Extend,
            casa_row_selection: true,
            growtime: 50.0,
            growfreq: 50.0,
            extendpols: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
        FlagDataRequest {
            mode: FlagDataMode::Summary,
            casa_row_selection: true,
            summary_options: super::FlagSummaryOptions {
                spwchan: true,
                spwcorr: true,
                basecnt: true,
                fieldcnt: true,
                ..Default::default()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    ];
    let ms = MeasurementSet::open(&ms_path).unwrap();
    let reports = super::flagdata_ms_program(ms, &requests, true, true, None).unwrap();
    assert_eq!(reports.len(), 4);
    let sum_rep = reports[3].as_ref().unwrap();
    assert!(sum_rep.summary.is_some());
    assert_eq!(
        sum_rep.flagged_samples,
        sum_rep.summary.as_ref().unwrap().overall.flagged as usize
    );
    let reopened = MeasurementSet::open(&ms_path).unwrap();
    let rows: Vec<usize> = (0..reopened.row_count()).collect();
    let exact = super::summarize_flags(&reopened, &rows, None).unwrap();
    assert_eq!(sum_rep.flagged_samples, exact.flagged_samples);
    assert_eq!(sum_rep.total_samples, exact.total_samples);
    let ext_rep = reports[2].as_ref().unwrap();
    assert_eq!(ext_rep.flagged_samples, exact.flagged_samples);
    assert_eq!(ext_rep.total_samples, exact.total_samples);

    // Exercise the uniform-shape packed summary path (SPW 0 only) and compare
    // directly against the uncached cell-array path.
    let spw0_rows: Vec<usize> = (0..reopened.row_count())
        .filter(|&r| {
            matches!(
                reopened
                    .main_table()
                    .column_accessor("DATA_DESC_ID")
                    .unwrap()
                    .scalar_cell(r)
                    .unwrap(),
                casa_core::ScalarValue::Int32(0)
            )
        })
        .collect();
    let opts = super::FlagSummaryOptions {
        spwchan: true,
        spwcorr: true,
        basecnt: true,
        fieldcnt: true,
        ..Default::default()
    };
    let packed_rep = super::summary::report(&reopened, &spw0_rows, None, None, opts, None).unwrap();
    let spw0_exact = super::summarize_flags(&reopened, &spw0_rows, None).unwrap();
    assert_eq!(packed_rep.flagged_samples, spw0_exact.flagged_samples);
    assert_eq!(packed_rep.total_samples, spw0_exact.total_samples);
    assert_eq!(
        packed_rep.summary.as_ref().unwrap().overall.flagged as usize,
        spw0_exact.flagged_samples
    );
}

#[test]
fn whole_row_manual_direct_and_coalesced_match_staged_writes() {
    let tmp = TempDir::new().unwrap();
    let base = build_fixture_ms(tmp.path(), "base_manual.ms", true);
    let rows: Vec<usize> = {
        let ms = MeasurementSet::open(&base).unwrap();
        (0..ms.row_count()).collect()
    };
    let half = rows.len() / 2;
    let first = rows[..half].to_vec();
    let overlap = rows[half / 2..].to_vec();
    let read_flag_rows = |path: &Path| -> Vec<bool> {
        let ms = MeasurementSet::open(path).unwrap();
        super::load_bool_cells(
            ms.main_table(),
            &rows,
            "FLAG_ROW",
            &path.display().to_string(),
        )
        .unwrap()
    };

    // Single whole-row manual flag + unflag: direct BoolGrid vs staged.
    for (flag_val, policy) in [
        (true, super::SelectedFlagRowPolicy::AllSelectedRows),
        (true, super::SelectedFlagRowPolicy::ChangedSamples),
        (true, super::SelectedFlagRowPolicy::Preserve),
        (false, super::SelectedFlagRowPolicy::AllSelectedRows),
    ] {
        let staged = tmp.path().join("man_staged.ms");
        let direct = tmp.path().join("man_direct.ms");
        if staged.exists() {
            std::fs::remove_dir_all(&staged).unwrap();
        }
        if direct.exists() {
            std::fs::remove_dir_all(&direct).unwrap();
        }
        copy_dir_recursive(&base, &staged);
        copy_dir_recursive(&base, &direct);
        let run = |path: &Path, use_direct: bool| {
            let mut ms = MeasurementSet::open(path).unwrap();
            let cs = super::set_selected_flags_with_summary(
                &mut ms, &overlap, None, None, flag_val, policy, true, use_direct, None,
            )
            .unwrap();
            if !use_direct {
                ms.save().unwrap();
            }
            assert_eq!(cs.already_persisted, use_direct);
            cs
        };
        let cs_s = run(&staged, false);
        let cs_d = run(&direct, true);
        assert_eq!(cs_d.changed_samples, cs_s.changed_samples);
        assert_eq!(cs_d.changed_rows, cs_s.changed_rows);
        assert_eq!(cs_d.changed_flag_row_rows, cs_s.changed_flag_row_rows);
        assert_eq!(cs_d.summary, cs_s.summary);
        assert_eq!(read_all_flags(&direct), read_all_flags(&staged));
        assert_eq!(read_flag_rows(&direct), read_flag_rows(&staged));
    }

    // Coalesced overlapping flag/unflag/flag sequence: direct vs staged vs sequential.
    let seq_ref = tmp.path().join("seq_ref.ms");
    let seq_staged = tmp.path().join("seq_staged.ms");
    let seq_direct = tmp.path().join("seq_direct.ms");
    copy_dir_recursive(&base, &seq_ref);
    copy_dir_recursive(&base, &seq_staged);
    copy_dir_recursive(&base, &seq_direct);
    let cmds = [
        super::write_flags::WholeRowManualCmd {
            rows: &first,
            flag: true,
            row_policy: super::SelectedFlagRowPolicy::AllSelectedRows,
            want_summary: true,
        },
        super::write_flags::WholeRowManualCmd {
            rows: &overlap,
            flag: false,
            row_policy: super::SelectedFlagRowPolicy::AllSelectedRows,
            want_summary: true,
        },
        super::write_flags::WholeRowManualCmd {
            rows: &first,
            flag: true,
            row_policy: super::SelectedFlagRowPolicy::AllSelectedRows,
            want_summary: true,
        },
    ];
    let mut ref_ms = MeasurementSet::open(&seq_ref).unwrap();
    let mut ref_res = Vec::new();
    for cmd in &cmds {
        ref_res.push(
            super::set_selected_flags_with_summary(
                &mut ref_ms,
                cmd.rows,
                None,
                None,
                cmd.flag,
                cmd.row_policy,
                cmd.want_summary,
                false,
                None,
            )
            .unwrap(),
        );
    }
    ref_ms.save().unwrap();
    drop(ref_ms);

    let mut st_ms = MeasurementSet::open(&seq_staged).unwrap();
    let st_res =
        super::write_flags::apply_whole_row_manual_sequence(&mut st_ms, &cmds, false, None)
            .unwrap()
            .expect("packed manual sequence");
    st_ms.save().unwrap();
    drop(st_ms);

    let mut dr_ms = MeasurementSet::open(&seq_direct).unwrap();
    let dr_res = super::write_flags::apply_whole_row_manual_sequence(&mut dr_ms, &cmds, true, None)
        .unwrap()
        .expect("packed manual sequence");
    drop(dr_ms);

    for ((r, s), d) in ref_res.iter().zip(&st_res).zip(&dr_res) {
        assert_eq!(s.changed_samples, r.changed_samples);
        assert_eq!(d.changed_samples, r.changed_samples);
        assert_eq!(s.changed_rows, r.changed_rows);
        assert_eq!(d.changed_rows, r.changed_rows);
        assert_eq!(s.changed_flag_row_rows, r.changed_flag_row_rows);
        assert_eq!(d.changed_flag_row_rows, r.changed_flag_row_rows);
        assert_eq!(s.summary, r.summary);
        assert_eq!(d.summary, r.summary);
    }
    assert_eq!(read_all_flags(&seq_staged), read_all_flags(&seq_ref));
    assert_eq!(read_all_flags(&seq_direct), read_all_flags(&seq_ref));
    assert_eq!(read_flag_rows(&seq_staged), read_flag_rows(&seq_ref));
    assert_eq!(read_flag_rows(&seq_direct), read_flag_rows(&seq_ref));
}
