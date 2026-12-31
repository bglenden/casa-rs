// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests verifying `phaseshift` recomputes `FLAG_ROW` from output
//! `FLAG` cells across fixed-shape, channel-selected, variable-shape, and
//! fallback transform paths (`#2959`).

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use casa_mstransform::{
    MsTransformRequest, MsTransformTaskOptions, PhaseCenterTarget, PhaseShiftOptions,
    TransformDataColumn, mstransform_task, phase_shift,
};
use flate2::read::GzDecoder;
use ndarray::{ArrayD, IxDyn, ShapeBuilder, s};
use tar::Archive;
use tempfile::tempdir;

fn unpack_fixture(dir: &Path, archive_rel: &str, ms_name: &str) -> PathBuf {
    let archive_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures")
        .join(archive_rel);
    let file = File::open(&archive_path).expect("open fixture archive");
    let mut archive = Archive::new(GzDecoder::new(file));
    archive.unpack(dir).expect("unpack fixture archive");
    dir.join(ms_name)
}

fn flag_cell(ms: &MeasurementSet, row: usize) -> &ArrayD<bool> {
    let ArrayValue::Bool(arr) = ms
        .main_table()
        .row_accessor()
        .array_cell(row, "FLAG")
        .expect("FLAG cell")
    else {
        panic!("expected bool FLAG array at row {row}");
    };
    arr
}

fn read_flag_rows(ms: &MeasurementSet) -> Vec<bool> {
    let col = ms.flag_row_column();
    (0..ms.row_count())
        .map(|row| col.get(row).expect("FLAG_ROW cell"))
        .collect()
}

fn assert_all_flag_rows_match_flag(ms: &MeasurementSet) {
    let flag_rows = read_flag_rows(ms);
    for (row, &flag_row) in flag_rows.iter().enumerate() {
        let cell = flag_cell(ms, row);
        assert_eq!(
            flag_row,
            cell.iter().all(|&flagged| flagged),
            "row {row} FLAG_ROW disagrees with FLAG.all()"
        );
    }
}

fn seed_six_row_pattern(ms_path: &Path) {
    let mut ms = MeasurementSet::open(ms_path).expect("open MS for seeding");
    let counts = [0usize, 32, 32, 4, 4, 0];
    let in_bits = [false, false, true, false, true, true];
    let mut rows = ms.main_table_mut().row_accessor_mut();
    for (row, (count, flag_row)) in counts.into_iter().zip(in_bits).enumerate() {
        let mut cell = ArrayD::from_elem(IxDyn(&[4, 8]).f(), false);
        let mut set = 0usize;
        for val in cell.iter_mut() {
            if set < count {
                *val = true;
                set += 1;
            }
        }
        rows.set_cell(row, "FLAG", Value::Array(ArrayValue::Bool(cell)))
            .expect("set FLAG");
        rows.set_cell(row, "FLAG_ROW", Value::Scalar(ScalarValue::Bool(flag_row)))
            .expect("set FLAG_ROW");
    }
    ms.save().expect("save seeded MS");
}

fn single_phasecenter() -> PhaseCenterTarget {
    let mut map = BTreeMap::new();
    map.insert(0, "J2000 19h53m50 40d06m00".to_owned());
    PhaseCenterTarget::PerField(map)
}

#[test]
fn phaseshift_syncs_flag_row_on_ms_trial_and_preserves_mstransform_default() {
    let tmp = tempdir().expect("tempdir");
    let input = unpack_fixture(tmp.path(), "ms_trial/ms_trial.ms.tgz", "ms_trial.ms");
    let in_ms = MeasurementSet::open(&input).expect("open input ms_trial");
    assert!(flag_cell(&in_ms, 50).iter().all(|&f| f));
    assert!(!in_ms.flag_row_column().get(50).expect("row 50 FLAG_ROW"));
    let input_flags: Vec<ArrayD<bool>> = (0..in_ms.row_count())
        .map(|row| flag_cell(&in_ms, row).clone())
        .collect();
    drop(in_ms);

    let out_trial = tmp.path().join("shifted_trial.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: input.clone(),
        output_ms: out_trial.clone(),
        data_column: "data".to_owned(),
        phase_center: single_phasecenter(),
        ..Default::default()
    })
    .expect("phaseshift ms_trial");
    let out_ms = MeasurementSet::open(&out_trial).expect("open shifted_trial");
    assert_eq!(out_ms.row_count(), input_flags.len());
    assert!(flag_cell(&out_ms, 50).iter().all(|&f| f));
    assert!(
        out_ms
            .flag_row_column()
            .get(50)
            .expect("out row 50 FLAG_ROW")
    );
    for (row, expected) in input_flags.iter().enumerate() {
        assert_eq!(
            flag_cell(&out_ms, row),
            expected,
            "FLAG changed at row {row}"
        );
    }
    assert_all_flag_rows_match_flag(&out_ms);
    drop(out_ms);

    seed_six_row_pattern(&input);
    let seeded_in = MeasurementSet::open(&input).expect("open seeded input");
    let seeded_flags: Vec<ArrayD<bool>> = (0..seeded_in.row_count())
        .map(|row| flag_cell(&seeded_in, row).clone())
        .collect();
    drop(seeded_in);

    let out_seeded = tmp.path().join("shifted_seeded.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: input.clone(),
        output_ms: out_seeded.clone(),
        data_column: "data".to_owned(),
        phase_center: single_phasecenter(),
        ..Default::default()
    })
    .expect("phaseshift seeded");
    let out_ms = MeasurementSet::open(&out_seeded).expect("open shifted_seeded");
    assert_eq!(
        &read_flag_rows(&out_ms)[..6],
        &[false, true, true, false, false, false]
    );
    for (row, expected) in seeded_flags.iter().enumerate() {
        assert_eq!(
            flag_cell(&out_ms, row),
            expected,
            "FLAG changed at row {row}"
        );
    }
    assert_all_flag_rows_match_flag(&out_ms);
    drop(out_ms);

    // CASA 6.7.6.14 mstransform/split preserve stale input FLAG_ROW bits.
    let out_mst = tmp.path().join("mstransform_seeded.ms");
    mstransform_task(
        &MsTransformRequest {
            input_ms: input,
            output_ms: out_mst.clone(),
            spw: String::new(),
            width: 1,
            data_column: TransformDataColumn::Data,
            selection: MsSelection::default(),
            keep_flags: true,
        },
        &MsTransformTaskOptions {
            preserve_ids: true,
            corrected_or_data: true,
            ..Default::default()
        },
    )
    .expect("mstransform seeded");
    let mst_ms = MeasurementSet::open(&out_mst).expect("open mstransform_seeded");
    assert_eq!(
        &read_flag_rows(&mst_ms)[..6],
        &[false, false, true, false, true, true]
    );
}

#[test]
fn phaseshift_syncs_flag_row_on_consistent_and_channel_selected_input() {
    let tmp = tempdir().expect("tempdir");
    let input = unpack_fixture(tmp.path(), "ms_trial/ms_trial.ms.tgz", "ms_trial.ms");

    // Make all rows consistent with FLAG.all() first.
    {
        let mut ms = MeasurementSet::open(&input).expect("open input");
        let consistent: Vec<bool> = (0..ms.row_count())
            .map(|row| flag_cell(&ms, row).iter().all(|&f| f))
            .collect();
        let mut rows = ms.main_table_mut().row_accessor_mut();
        for (row, flag_row) in consistent.into_iter().enumerate() {
            rows.set_cell(row, "FLAG_ROW", Value::Scalar(ScalarValue::Bool(flag_row)))
                .expect("set FLAG_ROW");
        }
        ms.save().expect("save consistent MS");
    }
    let out_consistent = tmp.path().join("shifted_consistent.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: input.clone(),
        output_ms: out_consistent.clone(),
        data_column: "data".to_owned(),
        phase_center: single_phasecenter(),
        ..Default::default()
    })
    .expect("phaseshift consistent");
    let consistent_ms = MeasurementSet::open(&out_consistent).expect("open consistent output");
    assert_all_flag_rows_match_flag(&consistent_ms);
    drop(consistent_ms);

    // Seed 4 rows where selected channels 0..4 disagree with unselected 4..8.
    {
        let mut ms = MeasurementSet::open(&input).expect("open input for channel cut");
        let mut rows = ms.main_table_mut().row_accessor_mut();
        let specs = [
            (0usize, false, false, false),
            (1, true, false, false),
            (2, false, false, true),
            (3, false, true, true),
        ];
        for (row, all_low, all_high, flag_row) in specs {
            let mut cell = ArrayD::from_elem(IxDyn(&[4, 8]).f(), false);
            if all_low {
                cell.slice_mut(s![.., 0..4]).fill(true);
            }
            if all_high {
                cell.slice_mut(s![.., 4..8]).fill(true);
            }
            if row == 2 {
                cell[[0, 0]] = true;
            }
            rows.set_cell(row, "FLAG", Value::Array(ArrayValue::Bool(cell)))
                .expect("set FLAG");
            rows.set_cell(row, "FLAG_ROW", Value::Scalar(ScalarValue::Bool(flag_row)))
                .expect("set FLAG_ROW");
        }
        ms.save().expect("save channel-cut MS");
    }
    let out_cut = tmp.path().join("shifted_ch.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: input,
        output_ms: out_cut.clone(),
        spw: "0:0~3".to_owned(),
        data_column: "data".to_owned(),
        phase_center: single_phasecenter(),
        ..Default::default()
    })
    .expect("phaseshift channel selection");
    let cut_ms = MeasurementSet::open(&out_cut).expect("open channel-cut output");
    assert_eq!(flag_cell(&cut_ms, 0).shape(), &[4, 4]);
    assert_eq!(&read_flag_rows(&cut_ms)[..4], &[false, true, false, false]);
    assert_all_flag_rows_match_flag(&cut_ms);
}

#[test]
fn phaseshift_syncs_flag_row_on_variable_shape_and_fallback_path() {
    let tmp = tempdir().expect("tempdir");
    let multi = unpack_fixture(
        tmp.path(),
        "mssel_test_small_multifield_spw.ms.tgz",
        "mssel_test_small_multifield_spw.ms",
    );

    let row_key = |ms: &MeasurementSet, row: usize| {
        let rows = ms.main_table().row_accessor();
        let (
            &ScalarValue::Float64(time),
            &ScalarValue::Int32(ant1),
            &ScalarValue::Int32(ant2),
            &ScalarValue::Int32(ddid),
            &ScalarValue::Int32(field),
            &ScalarValue::Int32(scan),
            &ScalarValue::Int32(state),
            &ScalarValue::Int32(obs),
            &ScalarValue::Int32(array),
        ) = (
            rows.scalar_cell(row, "TIME").expect("TIME"),
            rows.scalar_cell(row, "ANTENNA1").expect("ANTENNA1"),
            rows.scalar_cell(row, "ANTENNA2").expect("ANTENNA2"),
            rows.scalar_cell(row, "DATA_DESC_ID").expect("DATA_DESC_ID"),
            rows.scalar_cell(row, "FIELD_ID").expect("FIELD_ID"),
            rows.scalar_cell(row, "SCAN_NUMBER").expect("SCAN_NUMBER"),
            rows.scalar_cell(row, "STATE_ID").expect("STATE_ID"),
            rows.scalar_cell(row, "OBSERVATION_ID")
                .expect("OBSERVATION_ID"),
            rows.scalar_cell(row, "ARRAY_ID").expect("ARRAY_ID"),
        )
        else {
            panic!("unexpected scalar types at row {row}");
        };
        (
            time.to_bits(),
            ant1,
            ant2,
            ddid,
            field,
            scan,
            state,
            obs,
            array,
        )
    };

    let mut row_keys: BTreeMap<_, (ArrayD<bool>, bool)> = BTreeMap::new();
    {
        let mut ms = MeasurementSet::open(&multi).expect("open multi-shape MS");
        let dd_spw: Vec<i32> = {
            let dd = ms.data_description().expect("DATA_DESCRIPTION");
            (0..dd.row_count())
                .map(|r| dd.spectral_window_id(r).expect("SPW id"))
                .collect()
        };
        let mut counts = BTreeMap::new();
        let mut spw2_candidates = Vec::new();
        for r in 0..ms.row_count() {
            let key = row_key(&ms, r);
            *counts.entry(key).or_insert(0usize) += 1;
            let &ScalarValue::Int32(ddid) = ms
                .main_table()
                .row_accessor()
                .scalar_cell(r, "DATA_DESC_ID")
                .expect("DATA_DESC_ID")
            else {
                panic!("expected Int32 DATA_DESC_ID");
            };
            if dd_spw[ddid as usize] == 2 {
                spw2_candidates.push((r, key));
            }
        }
        let spw2_rows: Vec<usize> = spw2_candidates
            .into_iter()
            .filter_map(|(r, key)| (counts[&key] == 1).then_some(r))
            .take(6)
            .collect();
        assert_eq!(spw2_rows.len(), 6, "expected 6 unique-key SPW 2 rows");

        let patterns = [
            ("none", false, false),
            ("sub_all", false, true),
            ("sub_all", true, true),
            ("sub_one", false, false),
            ("sub_one", true, false),
            ("rest_only", true, false),
        ];
        for (&row, (pat, in_bit, expected)) in spw2_rows.iter().zip(patterns) {
            assert_eq!(flag_cell(&ms, row).shape(), &[1, 64]);
            let key = row_key(&ms, row);
            let mut cell = ArrayD::from_elem(IxDyn(&[1, 64]).f(), false);
            match pat {
                "sub_all" => cell.slice_mut(s![.., 0..4]).fill(true),
                "sub_one" => cell[[0, 0]] = true,
                "rest_only" => cell.slice_mut(s![.., 4..64]).fill(true),
                _ => {}
            }
            let expected_slice = cell.slice(s![.., 0..4]).to_owned().into_dyn();
            row_keys.insert(key, (expected_slice, expected));
            let mut rows = ms.main_table_mut().row_accessor_mut();
            rows.set_cell(row, "FLAG", Value::Array(ArrayValue::Bool(cell)))
                .expect("set FLAG");
            rows.set_cell(row, "FLAG_ROW", Value::Scalar(ScalarValue::Bool(in_bit)))
                .expect("set FLAG_ROW");
        }
        ms.save().expect("save seeded multi-shape MS");
    }

    let out_ch = tmp.path().join("shifted_multi_ch.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: multi.clone(),
        output_ms: out_ch.clone(),
        spw: "2:0~3".to_owned(),
        data_column: "data".to_owned(),
        phase_center: PhaseCenterTarget::Single("J2000 19h53m50 40d06m00".to_owned()),
        ..Default::default()
    })
    .expect("phaseshift multi-shape channel cut");
    let out_ms = MeasurementSet::open(&out_ch).expect("open multi-shape channel-cut output");
    assert_eq!(out_ms.row_count(), 2430);
    assert_eq!(flag_cell(&out_ms, 0).shape(), &[1, 4]);
    assert_all_flag_rows_match_flag(&out_ms);
    let mut matched = 0usize;
    let fr_col = out_ms.flag_row_column();
    for row in 0..out_ms.row_count() {
        let key = row_key(&out_ms, row);
        if let Some((expected_flag, expected_row_flag)) = row_keys.get(&key) {
            assert_eq!(flag_cell(&out_ms, row), expected_flag, "FLAG key {key:?}");
            assert_eq!(
                fr_col.get(row).expect("FLAG_ROW"),
                *expected_row_flag,
                "FLAG_ROW key {key:?}"
            );
            matched += 1;
        }
    }
    assert_eq!(matched, 6);
    drop(out_ms);

    let out_full = tmp.path().join("shifted_multi_full.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: multi,
        output_ms: out_full.clone(),
        spw: "2".to_owned(),
        data_column: "data".to_owned(),
        phase_center: PhaseCenterTarget::Single("J2000 19h53m50 40d06m00".to_owned()),
        ..Default::default()
    })
    .expect("phaseshift multi-shape full spw");
    let full_ms = MeasurementSet::open(&out_full).expect("open multi-shape full output");
    assert_eq!(full_ms.row_count(), 2430);
    assert_all_flag_rows_match_flag(&full_ms);
    drop(full_ms);

    // Defining FLAG_CATEGORY forces FastArrayPath rejection and exercises the
    // fallback row path in staged/batches.rs.
    let fallback_dir = tempdir().expect("fallback tempdir");
    let fallback_in = unpack_fixture(
        fallback_dir.path(),
        "ms_trial/ms_trial.ms.tgz",
        "ms_trial.ms",
    );
    seed_six_row_pattern(&fallback_in);
    {
        let mut ms = MeasurementSet::open(&fallback_in).expect("open fallback input");
        let cat = ArrayD::from_elem(IxDyn(&[4, 8, 1]).f(), false);
        ms.main_table_mut()
            .row_accessor_mut()
            .set_cell(0, "FLAG_CATEGORY", Value::Array(ArrayValue::Bool(cat)))
            .expect("define FLAG_CATEGORY on row 0");
        ms.save().expect("save fallback input");
    }
    let fallback_out = fallback_dir.path().join("shifted_fallback.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: fallback_in,
        output_ms: fallback_out.clone(),
        data_column: "data".to_owned(),
        phase_center: single_phasecenter(),
        ..Default::default()
    })
    .expect("phaseshift fallback");
    let fb_ms = MeasurementSet::open(&fallback_out).expect("open fallback output");
    assert_eq!(
        &read_flag_rows(&fb_ms)[..6],
        &[false, true, true, false, false, false]
    );
    assert_all_flag_rows_match_flag(&fb_ms);
}
