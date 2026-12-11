// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming preserved MSv2, multi-input MSv4, and mixed POINTING creation
//! (#950): preserves all 9 columns without holding row records in memory.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::observation_io::Msv2Observation;
use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
};
use casa_ms::{MeasurementSet, SubtableId};
use casa_observation::{
    Observation, ObservationError, PartitionId, PointingDirection, PointingRequest,
};
use ndarray::ArrayD;

use super::super::writer;
use super::{fixture, options, others};

fn dir_array(terms: usize, v0: f64, v1: f64) -> Value {
    let mut data = vec![0.0; 2 * terms];
    data[0] = v0;
    data[terms] = v1;
    for t in 1..terms {
        data[t] = 1e-4 * (t as f64);
        data[terms + t] = -1e-4 * (t as f64);
    }
    Value::Array(ArrayValue::Float64(
        ArrayD::from_shape_vec(vec![2, terms], data).expect("2xN array"),
    ))
}

fn pointing_row(
    antenna_id: i32,
    [time, interval, time_origin]: [f64; 3],
    name: &str,
    num_poly: i32,
    (direction, target): (Value, Option<Value>),
    tracking: bool,
) -> RecordValue {
    let mut fields = vec![
        RecordField::new("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(antenna_id))),
        RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
        RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(interval))),
        RecordField::new("NAME", Value::Scalar(ScalarValue::String(name.to_string()))),
        RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(num_poly))),
        RecordField::new(
            "TIME_ORIGIN",
            Value::Scalar(ScalarValue::Float64(time_origin)),
        ),
        RecordField::new("DIRECTION", direction),
        RecordField::new("TRACKING", Value::Scalar(ScalarValue::Bool(tracking))),
    ];
    if let Some(target) = target {
        fields.push(RecordField::new("TARGET", target));
    }
    RecordValue::new(fields)
}

fn trim_main_to_rows(ms: &mut MeasurementSet, keep: std::ops::Range<usize>) {
    let main = ms.main_table_mut();
    let drop_rows: Vec<usize> = (0..main.row_count())
        .filter(|row| !keep.contains(row))
        .collect();
    main.remove_rows(&drop_rows).expect("trim main");
}

fn write_msv4_with_pointing(msv2_path: &Path, zarr_path: &Path) -> PathBuf {
    let observation = Msv2Observation::open(msv2_path).expect("open msv2");
    let entry = observation.catalogue().partition(PartitionId(0));
    let mut antennas: Vec<_> = entry
        .baselines
        .iter()
        .flat_map(|b| [b.antenna1, b.antenna2])
        .collect();
    antennas.sort_unstable();
    antennas.dedup();
    let grid = observation
        .grid(PartitionId(0), &entry.data_groups[0].name)
        .expect("grid");
    let series = observation
        .pointing(&PointingRequest {
            partition: PartitionId(0),
            direction: PointingDirection::Beam,
            antennas,
            times: f64::MIN..=f64::MAX,
            budget_bytes: usize::MAX,
        })
        .expect("read msv2 pointing");
    let (set, mut writer) = writer::create(zarr_path, &observation, false);
    writer::write_all(&mut writer, &observation, grid.times_s.len().max(1));
    writer
        .write_pointing(observation.catalogue(), &series)
        .expect("write pointing_xds");
    writer::publish(set, writer).expect("publish zarr")
}

#[test]
fn preserved_msv2_pointing_streams_all_columns_and_refuses_unknown_antenna() {
    let root = tempfile::tempdir().expect("root");
    let first = fixture(&root.path().join("first"), "ms_trial.ms");
    let second = fixture(&root.path().join("second"), "ms_trial.ms");
    let long_name = "n".repeat(40_000);
    let poly3_dir = dir_array(3, 0.25, -0.5);
    let poly3_tgt = dir_array(3, 0.30, -0.45);
    let all_ant_dir = dir_array(1, 0.75, 0.15);

    {
        let mut ms = MeasurementSet::open(&first).expect("first");
        trim_main_to_rows(&mut ms, 0..1);
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        let existing: Vec<usize> = (0..pointing.row_count()).collect();
        pointing.remove_rows(&existing).expect("clear first");
        pointing
            .add_row(pointing_row(
                0,
                [5.0e9, 10.0, 5.0e9 - 5.0],
                &long_name,
                2,
                (poly3_dir.clone(), Some(poly3_tgt.clone())),
                false,
            ))
            .expect("row 0");
        pointing
            .add_row(pointing_row(
                -1,
                [5.0e9 + 10.0, 15.0, 5.0e9],
                "ALL",
                0,
                (all_ant_dir.clone(), None),
                true,
            ))
            .expect("row 1");
        ms.save().expect("save first");
    }

    let sec_dir0 = dir_array(1, 1.1, -0.2);
    let sec_tgt0 = dir_array(1, 1.2, -0.1);
    let sec_dir1 = dir_array(1, 1.3, 0.4);
    let sec_tgt1 = dir_array(1, 1.4, 0.5);
    {
        let mut ms = MeasurementSet::open(&second).expect("second");
        // Keep row 10 (different timestamp from first's row 0).
        trim_main_to_rows(&mut ms, 10..11);
        // Swap antennas 0 and 1 in `second` so combined output maps second's 0->1, 1->0.
        {
            let mut antennas = ms
                .subtable_mut(SubtableId::Antenna)
                .expect("ANTENNA")
                .row_accessor_mut();
            let a0 = antennas.row(0).expect("a0").clone();
            let a1 = antennas.row(1).expect("a1").clone();
            *antennas.row_mut(0).expect("a0 mut") = a1;
            *antennas.row_mut(1).expect("a1 mut") = a0;
        }
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        let existing: Vec<usize> = (0..pointing.row_count()).collect();
        pointing.remove_rows(&existing).expect("clear second");
        pointing
            .add_row(pointing_row(
                0,
                [5.0e9 + 20.0, 5.0, 5.0e9 + 20.0],
                "SEC0",
                0,
                (sec_dir0.clone(), Some(sec_tgt0.clone())),
                true,
            ))
            .expect("sec 0");
        pointing
            .add_row(pointing_row(
                1,
                [5.0e9 + 20.0, 5.0, 5.0e9 + 20.0],
                "SEC1",
                0,
                (sec_dir1.clone(), Some(sec_tgt1.clone())),
                false,
            ))
            .expect("sec 1");
        ms.save().expect("save second");
    }

    let out = root.path().join("combined.ms");
    let opts = CreationOptions {
        accept: LossKind::ALL.to_vec(),
        padding: PaddingRows::Omitted,
        ..options()
    };
    CreationPlan::new(
        &[CreationInput::new(&first), CreationInput::new(&second)],
        &opts,
        Destination::New(out.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("create combined");

    let ms = MeasurementSet::open(&out).expect("reopen out");
    let table = ms.subtable(SubtableId::Pointing).expect("POINTING");
    assert_eq!(table.row_count(), 4);
    let rows = table.row_accessor();
    let r0 = rows.row(0).expect("r0");
    assert_eq!(
        r0.get("ANTENNA_ID"),
        Some(&Value::Scalar(ScalarValue::Int32(0)))
    );
    assert_eq!(
        r0.get("NAME"),
        Some(&Value::Scalar(ScalarValue::String(long_name)))
    );
    assert_eq!(
        r0.get("NUM_POLY"),
        Some(&Value::Scalar(ScalarValue::Int32(2)))
    );
    assert_eq!(r0.get("DIRECTION"), Some(&poly3_dir));
    assert_eq!(r0.get("TARGET"), Some(&poly3_tgt));
    assert_eq!(
        r0.get("TRACKING"),
        Some(&Value::Scalar(ScalarValue::Bool(false)))
    );
    assert_eq!(
        r0.get("INTERVAL"),
        Some(&Value::Scalar(ScalarValue::Float64(10.0)))
    );
    assert_eq!(
        r0.get("TIME_ORIGIN"),
        Some(&Value::Scalar(ScalarValue::Float64(5.0e9 - 5.0)))
    );

    let r1 = rows.row(1).expect("r1");
    assert_eq!(
        r1.get("ANTENNA_ID"),
        Some(&Value::Scalar(ScalarValue::Int32(-1)))
    );
    assert_eq!(r1.get("DIRECTION"), Some(&all_ant_dir));
    assert!(!table.is_cell_defined(1, "TARGET").expect("target def"));

    let r2 = rows.row(2).expect("r2");
    assert_eq!(
        r2.get("ANTENNA_ID"),
        Some(&Value::Scalar(ScalarValue::Int32(1)))
    );
    assert_eq!(r2.get("DIRECTION"), Some(&sec_dir0));
    assert_eq!(r2.get("TARGET"), Some(&sec_tgt0));

    let r3 = rows.row(3).expect("r3");
    assert_eq!(
        r3.get("ANTENNA_ID"),
        Some(&Value::Scalar(ScalarValue::Int32(0)))
    );
    assert_eq!(r3.get("DIRECTION"), Some(&sec_dir1));
    assert_eq!(r3.get("TARGET"), Some(&sec_tgt1));
    assert_eq!(
        r3.get("TRACKING"),
        Some(&Value::Scalar(ScalarValue::Bool(false)))
    );
    drop(ms);

    // Mutate second input to reference an unknown antenna in POINTING; failure
    // must propagate cleanly without publishing or leaving stage dirs behind.
    {
        let mut ms = MeasurementSet::open(&second).expect("second bad");
        ms.subtable_mut(SubtableId::Pointing)
            .expect("POINTING")
            .row_accessor_mut()
            .set_cell(0, "ANTENNA_ID", Value::Scalar(ScalarValue::Int32(999)))
            .expect("bad antenna");
        ms.save().expect("save bad");
    }
    let bad_dest = root.path().join("bad.ms");
    let err = CreationPlan::new(
        &[CreationInput::new(&first), CreationInput::new(&second)],
        &opts,
        Destination::New(bad_dest.clone()),
    )
    .and_then(CreationPlan::write)
    .expect_err("unknown antenna refused");
    assert!(
        matches!(&err, ObservationError::InvalidRequest { reason } if reason.contains("unknown antenna")),
        "unexpected error: {err:?}"
    );
    assert!(!bad_dest.exists());
    assert_eq!(
        others(root.path(), &["first", "second", "combined.ms"]),
        Vec::<String>::new()
    );
}

#[test]
fn multi_input_msv4_and_mixed_pointing_stream_to_msv2() {
    let root = tempfile::tempdir().expect("root");
    let early = fixture(&root.path().join("early_v2"), "ms_trial.ms");
    let late = fixture(&root.path().join("late_v2"), "ms_trial.ms");
    {
        let mut ms = MeasurementSet::open(&early).expect("early");
        trim_main_to_rows(&mut ms, 0..60);
        ms.save().expect("save early");
    }
    {
        let mut ms = MeasurementSet::open(&late).expect("late");
        trim_main_to_rows(&mut ms, 60..120);
        // Give late's POINTING distinct values so multi-input order & preservation are clear.
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        let existing: Vec<usize> = (0..pointing.row_count()).collect();
        pointing
            .remove_rows(&existing)
            .expect("clear late pointing");
        for ant in 0..5 {
            let t = 5.0e9 + f64::from(ant);
            let dir = dir_array(1, 0.2 + 0.01 * f64::from(ant), -0.3);
            pointing
                .add_row(pointing_row(
                    ant,
                    [t, 2.0, t],
                    "",
                    0,
                    (dir.clone(), Some(dir)),
                    true,
                ))
                .expect("add late pointing");
        }
        ms.save().expect("save late");
    }

    let zarr_early = write_msv4_with_pointing(&early, &root.path().join("early.ps.zarr"));
    let zarr_late = write_msv4_with_pointing(&late, &root.path().join("late.ps.zarr"));
    let opts = CreationOptions {
        accept: LossKind::ALL.to_vec(),
        padding: PaddingRows::Omitted,
        ..options()
    };

    let read_pointing_rows = |path: &Path| {
        let ms = MeasurementSet::open(path).expect("reopen");
        ms.subtable(SubtableId::Pointing)
            .expect("POINTING")
            .rows()
            .expect("rows")
            .to_vec()
    };

    // Baseline single-MSv4 conversions.
    let single_early = root.path().join("single_early.ms");
    let single_late = root.path().join("single_late.ms");
    CreationPlan::new(
        &[CreationInput::new(&zarr_early)],
        &opts,
        Destination::New(single_early.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("single early");
    CreationPlan::new(
        &[CreationInput::new(&zarr_late)],
        &opts,
        Destination::New(single_late.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("single late");
    let rows_early = read_pointing_rows(&single_early);
    let rows_late = read_pointing_rows(&single_late);
    assert!(!rows_early.is_empty());
    assert_eq!(rows_late.len(), 5);

    // Two MSv4 inputs -> generated_only_overrides across multiple segments.
    // MSv4 inputs do not state `flagged`, so merge appends the second input's 5
    // antennas at offset 5 and remaps its POINTING ANTENNA_IDs accordingly.
    let multi_msv4_path = root.path().join("multi_msv4.ms");
    let multi_plan = CreationPlan::new(
        &[
            CreationInput::new(&zarr_early),
            CreationInput::new(&zarr_late),
        ],
        &opts,
        Destination::New(multi_msv4_path.clone()),
    )
    .expect("multi plan");
    assert_eq!(multi_plan.output().antennas.len(), 10);
    multi_plan.write().expect("multi msv4");
    let multi_rows = read_pointing_rows(&multi_msv4_path);
    assert_eq!(multi_rows.len(), rows_early.len() + rows_late.len());
    let check_columns = [
        "TIME",
        "INTERVAL",
        "NAME",
        "NUM_POLY",
        "TIME_ORIGIN",
        "DIRECTION",
        "TARGET",
        "TRACKING",
    ];
    for (idx, (actual, expected)) in multi_rows
        .iter()
        .zip(rows_early.iter().chain(rows_late.iter()))
        .enumerate()
    {
        let antenna_offset = if idx < rows_early.len() { 0 } else { 5 };
        let Some(Value::Scalar(ScalarValue::Int32(expected_ant))) = expected.get("ANTENNA_ID")
        else {
            panic!("expected ANTENNA_ID");
        };
        assert_eq!(
            actual.get("ANTENNA_ID"),
            Some(&Value::Scalar(ScalarValue::Int32(
                expected_ant + antenna_offset
            ))),
            "multi-MSv4 POINTING row {idx} column ANTENNA_ID"
        );
        for col in check_columns {
            assert_eq!(
                actual.get(col),
                expected.get(col),
                "multi-MSv4 POINTING row {idx} column {col}"
            );
        }
    }

    // Mixed preserved MSv2 + MSv4 -> streamed_overrides across both segment kinds.
    // Give `single_early`'s preserved POINTING distinct INTERVAL/NAME to verify
    // preserved MSv2 values alongside gathered MSv4 rows (`INTERVAL = 0`, `NAME = ""`).
    {
        let mut ms = MeasurementSet::open(&single_early).expect("reopen single_early");
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        let rows = pointing.row_count();
        for row in 0..rows {
            pointing
                .row_accessor_mut()
                .set_cell(row, "INTERVAL", Value::Scalar(ScalarValue::Float64(7.5)))
                .expect("set interval");
            pointing
                .row_accessor_mut()
                .set_cell(
                    row,
                    "NAME",
                    Value::Scalar(ScalarValue::String("MIXED_V2".to_string())),
                )
                .expect("set name");
        }
        ms.save().expect("save single_early");
    }
    let expected_v2_rows = read_pointing_rows(&single_early);
    let mixed_path = root.path().join("mixed.ms");
    let mixed_plan = CreationPlan::new(
        &[
            CreationInput::new(&single_early),
            CreationInput::new(&zarr_late),
        ],
        &opts,
        Destination::New(mixed_path.clone()),
    )
    .expect("mixed plan");
    assert_eq!(mixed_plan.output().antennas.len(), 5);
    mixed_plan.write().expect("mixed");
    let mixed_rows = read_pointing_rows(&mixed_path);
    assert_eq!(
        mixed_rows.len(),
        expected_v2_rows.len() + rows_late.len(),
        "preserved MSv2 + gathered MSv4 pointing row count"
    );
    for (idx, (actual, expected)) in mixed_rows
        .iter()
        .zip(expected_v2_rows.iter().chain(rows_late.iter()))
        .enumerate()
    {
        assert_eq!(
            actual.get("ANTENNA_ID"),
            expected.get("ANTENNA_ID"),
            "mixed POINTING row {idx} column ANTENNA_ID"
        );
        for col in check_columns {
            assert_eq!(
                actual.get(col),
                expected.get(col),
                "mixed POINTING row {idx} column {col}"
            );
        }
    }
}
