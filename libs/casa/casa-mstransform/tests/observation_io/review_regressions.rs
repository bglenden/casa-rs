// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for PR 2 `#1055` code-review findings in `casa-mstransform`.

use std::path::Path;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::observation_io::{Msv4Observation, OpenOptions, open};
use casa_ms::selection::MsSelection;
use casa_mstransform::concat::{ConcatRequest, concat};
use casa_mstransform::{
    ContinuumFitOptions, MsTransformRequest, MsTransformTaskOptions, TimeAverageOptions,
    TransformDataColumn, TransformOutputFormat, mstransform_task,
};
use casa_tables::{RowRange, Table, TableOptions};

use super::fixture;

fn base_transform_request(input: &Path, output: &Path) -> MsTransformRequest {
    MsTransformRequest {
        input_ms: input.to_path_buf(),
        output_ms: output.to_path_buf(),
        selection: MsSelection::default(),
        spw: String::new(),
        data_column: TransformDataColumn::Data,
        keep_flags: true,
        width: 1,
    }
}

#[test]
fn concat_msv4_distinguishes_same_scan_number_with_different_intents() {
    let root = tempfile::tempdir().expect("root");
    let first = fixture(root.path(), "ms_trial.ms");
    let second_dir = root.path().join("second");
    std::fs::create_dir_all(&second_dir).expect("mkdir");
    let second = fixture(&second_dir, "ms_trial.ms");

    {
        let mut s1 = Table::open(TableOptions::new(first.join("STATE"))).expect("state 1");
        s1.fill_column_range(
            "OBS_MODE",
            RowRange::new(0, 1),
            Value::Scalar(ScalarValue::String("OBSERVE_TARGET".to_string())),
        )
        .expect("set intent 1");
        s1.save(TableOptions::new(first.join("STATE")))
            .expect("save 1");
        let mut ms1 = MeasurementSet::open(&first).expect("ms1");
        let n1 = ms1.main_table().row_count();
        ms1.main_table_mut()
            .fill_column_range(
                "STATE_ID",
                RowRange::new(0, n1),
                Value::Scalar(ScalarValue::Int32(0)),
            )
            .expect("set state_id 1");
        ms1.save().expect("save ms1");
    }
    {
        let mut s2 = Table::open(TableOptions::new(second.join("STATE"))).expect("state 2");
        s2.fill_column_range(
            "OBS_MODE",
            RowRange::new(0, 1),
            Value::Scalar(ScalarValue::String("CALIBRATE_FLUX".to_string())),
        )
        .expect("set intent 2");
        s2.save(TableOptions::new(second.join("STATE")))
            .expect("save 2");

        let mut ms2 = MeasurementSet::open(&second).expect("ms2");
        let n = ms2.main_table().row_count();
        ms2.main_table_mut()
            .fill_column_range(
                "STATE_ID",
                RowRange::new(0, n),
                Value::Scalar(ScalarValue::Int32(0)),
            )
            .expect("set state_id 2");
        for r in 0..n {
            let t = match ms2
                .main_table()
                .cell_accessor(r, "TIME")
                .expect("t")
                .scalar()
                .expect("scalar")
            {
                ScalarValue::Float64(x) => x + 3600.0,
                _ => panic!("TIME float64"),
            };
            let main = ms2.main_table_mut();
            main.fill_column_range(
                "TIME",
                RowRange::new(r, r + 1),
                Value::Scalar(ScalarValue::Float64(t)),
            )
            .expect("set t");
            main.fill_column_range(
                "TIME_CENTROID",
                RowRange::new(r, r + 1),
                Value::Scalar(ScalarValue::Float64(t)),
            )
            .expect("set tc");
        }
        ms2.save().expect("save second");
    }

    let out = root.path().join("concat_intents.ps.zarr");
    let req = ConcatRequest {
        vis: vec![first, second],
        concatvis: out.clone(),
        freqtol: serde_json::json!(""),
        dirtol: serde_json::json!(""),
        respectname: false,
        timesort: false,
        copypointing: false,
        visweightscale: vec![],
        forcesingleephemfield: serde_json::json!(""),
        outformat: "msv4".to_string(),
    };
    let report = concat(&req).expect("concat distinct intents into msv4");
    assert_eq!(report.rows, 240);
    let obs = Msv4Observation::open(&out).expect("reopen concat msv4");
    assert_eq!(obs.catalogue().partitions.len(), 2);
    assert_eq!(
        obs.catalogue().partitions[0].intents,
        vec!["OBSERVE_TARGET".to_string()]
    );
    assert_eq!(
        obs.catalogue().partitions[1].intents,
        vec!["CALIBRATE_FLUX".to_string()]
    );
    assert!(
        obs.catalogue().scans[0]
            .intents
            .contains(&"OBSERVE_TARGET".to_string())
    );
    assert!(
        obs.catalogue().scans[0]
            .intents
            .contains(&"CALIBRATE_FLUX".to_string())
    );

    // A scan summary includes both modes, but an intent-selected split
    // must keep only the acquisitions from the matching partition.
    let selected = root.path().join("target.ps.zarr");
    let mut request = base_transform_request(&out, &selected);
    request.selection.intent = Some("OBSERVE_TARGET".into());
    let options = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        ..Default::default()
    };
    let report = mstransform_task(&request, &options).unwrap();
    assert_eq!(report.row_count, 120);
    let split = Msv4Observation::open(&selected).unwrap();
    assert_eq!(split.catalogue().partitions.len(), 1);
    assert_eq!(split.catalogue().partitions[0].intents, ["OBSERVE_TARGET"]);
}

/// The writer carries one flag, weight and UVW array per dataset. A
/// second visibility group may only use that same set of variables.
#[test]
fn concat_msv4_keeps_the_input_groups_role_bindings() {
    use std::fs;

    for (group, role) in [
        ("corrected", None),
        ("corrected", Some("flag")),
        ("model", Some("weight")),
        ("corrected", Some("uvw")),
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = fixture(root.path(), "ms_trial.ps.zarr");
        let dataset = source.join("ms_trial_0");
        let extra = fixture(&root.path().join("extra"), "ms_trial.ps.zarr").join("ms_trial_0");
        let visibility = format!("VISIBILITY_{}", group.to_uppercase());
        fs::rename(extra.join("VISIBILITY"), dataset.join(&visibility)).unwrap();
        for path in [&source, &dataset] {
            let header = path.join("zarr.json");
            let mut doc: serde_json::Value =
                serde_json::from_slice(&fs::read(&header).unwrap()).unwrap();
            doc.as_object_mut().unwrap().remove("consolidated_metadata");
            if path == &dataset {
                let groups = &mut doc["attributes"]["data_groups"];
                let mut added = groups["base"].clone();
                added["correlated_data"] = visibility.clone().into();
                if let Some(role) = role {
                    let variable = role.to_uppercase();
                    let separate = format!("{variable}_{}", group.to_uppercase());
                    fs::rename(extra.join(variable), dataset.join(&separate)).unwrap();
                    added[role] = separate.into();
                }
                groups[group] = added;
            }
            fs::write(header, doc.to_string()).unwrap();
        }

        let output = root.path().join("combined.ps.zarr");
        let request = serde_json::from_value(serde_json::json!({
            "vis": [source], "concatvis": output, "outformat": "msv4",
            "freqtol": "", "dirtol": "", "respectname": false, "timesort": false,
            "copypointing": false, "visweightscale": [], "forcesingleephemfield": "",
        }))
        .unwrap();
        if let Some(role) = role {
            let error = concat(&request).expect_err(role);
            assert!(
                matches!(error, casa_observation::ObservationError::Unsupported { what }
                if what.contains("do not share")),
                "{error}"
            );
            assert!(!output.exists());
        } else {
            concat(&request).expect("shared roles");
            let out = Msv4Observation::open(&output).unwrap();
            assert!(out.catalogue().partitions[0].data_group(group).is_some());
        }
    }
}

/// CASA 6.7.6.14 split on ms_trial.ms keeps the full window's reference
/// but uses the lower endpoint centre for a selected or averaged band.
#[test]
fn msv4_split_reference_frequency_sets_the_wavelength_selection() {
    let root = tempfile::tempdir().unwrap();
    let input = fixture(root.path(), "ms_trial.ps.zarr");
    let options = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        ..Default::default()
    };
    for (name, spw, width, expected_hz) in [
        ("copy", "0:0~7", 1, 44_512_000_000.0),
        ("crop", "0:1~6", 1, 44_128_000_000.0),
        ("bin", "0:1~6", 2, 44_192_000_000.0),
    ] {
        let output = root.path().join(format!("{name}.ps.zarr"));
        let mut request = base_transform_request(&input, &output);
        request.spw = spw.into();
        request.width = width;
        mstransform_task(&request, &options).unwrap();
        let obs = Msv4Observation::open(&output).unwrap();
        let reference = obs.catalogue().windows[0]
            .reference_frequency
            .as_ref()
            .unwrap();
        assert_eq!(reference.hz(), expected_hz, "{name}");
    }

    // The original reference would admit only two of these twelve rows.
    let mut selection = base_transform_request(
        &root.path().join("bin.ps.zarr"),
        &root.path().join("selected.ms"),
    );
    selection.selection.uvrange = Some("<145klambda".into());
    let report = mstransform_task(&selection, &MsTransformTaskOptions::default()).unwrap();
    assert_eq!(report.row_count, 12);
}

#[test]
fn mstransform_observation_preserves_zero_weight_visibility_and_flagged_zero_weight() {
    let root = tempfile::tempdir().expect("root");
    let ms_path = fixture(root.path(), "ms_trial.ms");
    {
        let mut ms = MeasurementSet::open(&ms_path).expect("open");
        let zeros_w = Value::Array(ArrayValue::Float32(ndarray::ArrayD::zeros(ndarray::IxDyn(
            &[4],
        ))));
        let all_true = Value::Array(ArrayValue::Bool(ndarray::ArrayD::from_elem(
            ndarray::IxDyn(&[4, 8]),
            true,
        )));
        let main = ms.main_table_mut();
        main.fill_column_range("WEIGHT", RowRange::new(0, 2), zeros_w)
            .expect("w01");
        main.fill_column_range("FLAG", RowRange::new(1, 2), all_true)
            .expect("f1");
        ms.save().expect("save");
    }
    let orig_data = {
        let ms = MeasurementSet::open(&ms_path).expect("open");
        let ArrayValue::Complex32(arr) = ms
            .main_table()
            .cell_accessor(0, "DATA")
            .expect("cell")
            .array()
            .expect("arr")
        else {
            panic!("DATA");
        };
        arr[[0, 0]]
    };
    assert_ne!(orig_data.norm(), 0.0);

    // Stage through MSv4 so the return to MSv2 runs through transform/observation.
    let v4 = root.path().join("zero_w.ps.zarr");
    let req_v4 = base_transform_request(&ms_path, &v4);
    mstransform_task(
        &req_v4,
        &MsTransformTaskOptions {
            output_format: TransformOutputFormat::Msv4,
            ..MsTransformTaskOptions::default()
        },
    )
    .expect("transform to msv4");

    let out = root.path().join("zero_w_back.ms");
    let req_back = base_transform_request(&v4, &out);
    mstransform_task(
        &req_back,
        &MsTransformTaskOptions {
            output_format: TransformOutputFormat::Msv2,
            ..MsTransformTaskOptions::default()
        },
    )
    .expect("transform back to msv2");

    let out_ms = MeasurementSet::open(&out).expect("open out");
    let ArrayValue::Complex32(d0) = out_ms
        .main_table()
        .cell_accessor(0, "DATA")
        .expect("cell")
        .array()
        .expect("arr")
    else {
        panic!("DATA");
    };
    let ArrayValue::Float32(w1) = out_ms
        .main_table()
        .cell_accessor(1, "WEIGHT")
        .expect("cell")
        .array()
        .expect("arr")
    else {
        panic!("WEIGHT");
    };
    assert!((d0[[0, 0]] - orig_data).norm() < 1e-6);
    assert_eq!(w1[[0]], 0.0);
}

#[test]
fn mstransform_observation_flushes_early_dropout_and_updates_window_metadata() {
    let root = tempfile::tempdir().expect("root");
    let ms_path = fixture(root.path(), "ms_trial.ms");
    {
        let mut ms = MeasurementSet::open(&ms_path).expect("open");
        let rows = ms.main_table().row_count();
        let all_true = Value::Array(ArrayValue::Bool(ndarray::ArrayD::from_elem(
            ndarray::IxDyn(&[4, 8]),
            true,
        )));
        for r in 10..rows {
            let a1 = match ms
                .main_table()
                .cell_accessor(r, "ANTENNA1")
                .expect("cell")
                .scalar()
                .expect("s")
            {
                ScalarValue::Int32(x) => *x,
                _ => panic!("i32"),
            };
            let a2 = match ms
                .main_table()
                .cell_accessor(r, "ANTENNA2")
                .expect("cell")
                .scalar()
                .expect("s")
            {
                ScalarValue::Int32(x) => *x,
                _ => panic!("i32"),
            };
            if a1 == 0 && a2 == 1 {
                ms.main_table_mut()
                    .fill_column_range("FLAG", RowRange::new(r, r + 1), all_true.clone())
                    .expect("flag");
                ms.main_table_mut()
                    .fill_column_range(
                        "FLAG_ROW",
                        RowRange::new(r, r + 1),
                        Value::Scalar(ScalarValue::Bool(true)),
                    )
                    .expect("fr");
            }
        }
        ms.save().expect("save");
    }

    let out = root.path().join("dropout.ps.zarr");
    let mut req = base_transform_request(&ms_path, &out);
    req.keep_flags = false;
    req.spw = "0:2~5".to_string();
    req.width = 2;
    let opts = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        time_averaging: Some(TimeAverageOptions {
            interval_seconds: 20.0,
            span_scans: false,
            span_states: false,
            span_fields: false,
            max_uvw_distance: 0.0,
        }),
        ..MsTransformTaskOptions::default()
    };
    mstransform_task(&req, &opts).expect("transform with early dropout");
    // CASA 6.7.6 emits the lone first integration of baseline 0-1
    // before the six pairs on each of the other nine baselines.
    let samples = super::trial::acquisitions(&out, casa_observation::PartitionId(0), "base");
    assert_eq!(samples.len(), 55);
    let start = f64::from_bits(samples.first_key_value().unwrap().0.0);
    let mut times = samples.keys().map(|key| f64::from_bits(key.0) - start);
    assert_eq!(times.next(), Some(0.));
    for offset in [5., 25., 45., 65., 85., 105.] {
        for _ in 0..9 {
            assert_eq!(times.next(), Some(offset));
        }
    }

    let obs = open(&out, &OpenOptions::default()).expect("open");
    let cat = obs.catalogue();
    assert_eq!(cat.windows.len(), 1);
    let win = &cat.windows[0];
    let entry = cat.partition(cat.partition_ids()[0]);
    assert_eq!(entry.frequencies_hz.len(), 2);
    let expected_bw: f64 = entry.channel_widths_hz.iter().map(|w| w.abs()).sum();
    if let Some(total_bw) = win.total_bandwidth_hz {
        assert!((total_bw - expected_bw).abs() < 1e-3);
    }
    if let Some(ebw) = &win.effective_bandwidths_hz {
        assert_eq!(ebw.len(), 2);
    }
}

#[test]
fn msv4_channel_stride_keeps_the_sampled_frequencies_and_widths() {
    let root = tempfile::tempdir().unwrap();
    let input = fixture(root.path(), "ms_trial.ps.zarr");
    let output = root.path().join("stride.ps.zarr");
    let mut request = base_transform_request(&input, &output);
    request.spw = "0:0~7^2".into();
    let options = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        ..Default::default()
    };
    mstransform_task(&request, &options).unwrap();

    // The visibility samples are 256 MHz apart, each still 128 MHz wide.
    let obs = Msv4Observation::open(&output).unwrap();
    let id = casa_observation::PartitionId(0);
    let band = obs.catalogue().partition(id);
    assert_eq!(
        band.frequencies_hz,
        [
            44_000_000_000.,
            44_256_000_000.,
            44_512_000_000.,
            44_768_000_000.
        ]
    );
    assert_eq!(band.channel_widths_hz, [128_000_000.; 4]);

    let source = super::trial::acquisitions(&input, id, "base");
    let selected = super::trial::acquisitions(&output, id, "base");
    assert_eq!(selected.len(), 120);
    let n = band.correlations.len();
    for (key, row) in selected {
        let original = &source[&key];
        for (out, channel) in [0, 2, 4, 6].into_iter().enumerate() {
            let from = channel * n..(channel + 1) * n;
            let to = out * n..(out + 1) * n;
            assert_eq!(row.values[to.clone()], original.values[from.clone()]);
            assert_eq!(row.flags[to], original.flags[from]);
        }
    }
}

#[test]
fn mstransform_observation_fitspw_none_leaves_visibilities_untouched() {
    let root = tempfile::tempdir().expect("root");
    let ms_path = fixture(root.path(), "ms_trial.ms");
    let orig_d0 = {
        let ms = MeasurementSet::open(&ms_path).expect("open");
        let ArrayValue::Complex32(arr) = ms
            .main_table()
            .cell_accessor(0, "DATA")
            .expect("cell")
            .array()
            .expect("arr")
        else {
            panic!("DATA");
        };
        arr[[0, 3]]
    };

    let out = root.path().join("fitspw_none.ps.zarr");
    let req = base_transform_request(&ms_path, &out);
    let opts = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        continuum: Some(ContinuumFitOptions {
            fit_spw: "NONE".to_string(),
            order: 1,
            want_continuum: true,
            reweight: false,
            iterations: 1,
            threads: 1,
        }),
        ..MsTransformTaskOptions::default()
    };
    mstransform_task(&req, &opts).expect("fitspw=NONE");

    let out_ms = root.path().join("fitspw_none_back.ms");
    let back_req = base_transform_request(&out, &out_ms);
    mstransform_task(
        &back_req,
        &MsTransformTaskOptions {
            output_format: TransformOutputFormat::Msv2,
            ..MsTransformTaskOptions::default()
        },
    )
    .expect("read back");
    let ms_out = MeasurementSet::open(&out_ms).expect("open out");
    let ArrayValue::Complex32(d0) = ms_out
        .main_table()
        .cell_accessor(0, "DATA")
        .expect("cell")
        .array()
        .expect("arr")
    else {
        panic!("DATA");
    };
    assert!((d0[[0, 3]] - orig_d0).norm() < 1e-6);
}

#[test]
fn keepflags_false_selects_whole_rows_before_projecting_channels() {
    use super::trial::acquisitions;
    use casa_observation::PartitionId;

    let root = tempfile::tempdir().unwrap();
    let input = fixture(root.path(), "ms_trial.ms");
    let mut ms = MeasurementSet::open(&input).unwrap();
    let main = ms.main_table_mut();
    // Twelve integrations of ten baselines. Only the projected channels
    // are flagged at the first time. One baseline at the second time and
    // all baselines at the last two times are excluded before projection.
    let flags = |selected: bool, other: bool| {
        Value::Array(ArrayValue::Bool(
            ndarray::Array::from_shape_fn((4, 8), |(_, ch)| {
                if (2..6).contains(&ch) {
                    selected
                } else {
                    other
                }
            })
            .into_dyn(),
        ))
    };
    for (start, end, value) in [
        (0, 10, flags(true, false)),
        (10, 11, flags(true, true)),
        (11, 100, flags(false, false)),
        (100, 110, flags(true, true)),
        (110, 120, flags(false, false)),
    ] {
        main.fill_column_range("FLAG", RowRange::new(start, end), value)
            .unwrap();
    }
    for (start, end, flag) in [(0, 110, false), (110, 120, true)] {
        main.fill_column_range(
            "FLAG_ROW",
            RowRange::new(start, end),
            Value::Scalar(ScalarValue::Bool(flag)),
        )
        .unwrap();
    }
    ms.save().unwrap();
    drop(ms);

    for (name, interval, frame, count, flagged) in [
        ("direct", None, false, 99, 10),
        ("short", Some(1.), false, 99, 10),
        ("average", Some(20.), false, 50, 1),
        ("frame", None, true, 99, 10),
    ] {
        let out = root.path().join(format!("{name}.ps.zarr"));
        let mut req = base_transform_request(&input, &out);
        req.keep_flags = false;
        req.spw = "0:2~5".into();
        let opts = MsTransformTaskOptions {
            output_format: TransformOutputFormat::Msv4,
            time_averaging: interval.map(|interval_seconds| TimeAverageOptions {
                interval_seconds,
                span_scans: false,
                span_states: false,
                span_fields: false,
                max_uvw_distance: 0.,
            }),
            regrid: frame.then(|| casa_mstransform::MsRegridOptions {
                mode: "channel".into(),
                nchan: 4,
                start: "0".into(),
                width: "1".into(),
                nspw: 1,
                interpolation: "linear".into(),
                phasecenter: String::new(),
                restfreq: String::new(),
                outframe: "BARY".into(),
                veltype: "radio".into(),
                preaverage: true,
            }),
            ..Default::default()
        };
        let report = mstransform_task(&req, &opts).unwrap();
        let samples = acquisitions(&out, PartitionId(0), "base");
        let all_flags = samples
            .values()
            .filter(|s| s.flags.iter().all(|&f| f))
            .count();
        assert_eq!((samples.len(), all_flags), (count, flagged), "{name}");
        if interval == Some(20.) {
            // CASA 6.7.6: one baseline has no partner at 10 s. The other
            // nine have a 5 s midpoint but only the second row has weight.
            let start = f64::from_bits(samples.first_key_value().unwrap().0.0);
            let mut paired = samples
                .iter()
                .filter(|((t, _, _), _)| f64::from_bits(*t) == start + 5.);
            assert_eq!(paired.clone().count(), 9);
            assert!(paired.all(|(_, sample)| sample.centroid == start + 10.));
        } else {
            assert_eq!(report.row_count, 100);
        }
    }
}

#[test]
fn averaged_bins_respect_uvw_scan_and_missing_integrations() {
    let root = tempfile::tempdir().unwrap();
    let input = fixture(root.path(), "ms_trial.ms");
    let mut ms = MeasurementSet::open(&input).unwrap();
    let main = ms.main_table_mut();
    let start = match main.cell_accessor(0, "TIME").unwrap().scalar().unwrap() {
        ScalarValue::Float64(t) => *t,
        _ => panic!("TIME"),
    };
    // One metre of displacement per ten seconds. Baseline 0-1
    // drops the middle acquisition in two otherwise complete bins.
    for t in 0..12 {
        let uvw = ndarray::arr1(&[t as f64, 0., 0.]).into_dyn();
        main.fill_column_range(
            "UVW",
            RowRange::new(t * 10, (t + 1) * 10),
            Value::Array(ArrayValue::Float64(uvw)),
        )
        .unwrap();
    }
    for column in ["WEIGHT", "SIGMA"] {
        let ones = ndarray::Array::ones(4).into_dyn();
        main.fill_column_range(
            column,
            RowRange::new(0, 120),
            Value::Array(ArrayValue::Float32(ones)),
        )
        .unwrap();
    }
    main.fill_column_range(
        "SCAN_NUMBER",
        RowRange::new(50, 120),
        Value::Scalar(ScalarValue::Int32(2)),
    )
    .unwrap();
    for (row, end, flagged) in [(0, 120, false), (10, 11, true), (60, 61, true)] {
        let flags = ndarray::Array::from_elem((4, 8), flagged).into_dyn();
        main.fill_column_range(
            "FLAG",
            RowRange::new(row, end),
            Value::Array(ArrayValue::Bool(flags)),
        )
        .unwrap();
    }
    ms.save().unwrap();
    drop(ms);

    let out = root.path().join("uvw.ps.zarr");
    let mut req = base_transform_request(&input, &out);
    req.keep_flags = false;
    let opts = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        time_averaging: Some(TimeAverageOptions {
            interval_seconds: 100.,
            span_scans: false,
            span_states: false,
            span_fields: false,
            max_uvw_distance: 2.,
        }),
        ..Default::default()
    };
    mstransform_task(&req, &opts).unwrap();
    // CASA 6.7.6 includes the exact 2 m boundary. The scan change
    // after the fifth integration shortens the second bin.
    let samples = super::trial::acquisitions(&out, casa_observation::PartitionId(0), "base");
    assert_eq!(samples.len(), 50);
    for (elapsed, exposure) in [(10., 30.), (35., 20.), (60., 30.), (90., 30.), (110., 10.)] {
        let rows = samples
            .iter()
            .filter(|((t, _, _), _)| f64::from_bits(*t) == start + elapsed);
        assert_eq!(rows.clone().count(), 10);
        for ((_, a, b), sample) in rows {
            let missing = a == "W08" && b == "W16" && (elapsed == 10. || elapsed == 60.);
            assert_eq!(sample.uvw, [elapsed / 10., 0., 0.]);
            assert_eq!(sample.centroid, start + elapsed);
            assert_eq!(
                sample.exposure,
                if missing { exposure - 10. } else { exposure }
            );
        }
    }
}

#[test]
fn averaged_grid_spans_integrations_not_the_requested_bin_width() {
    use super::trial::acquisitions;
    use casa_observation::PartitionId;

    let root = tempfile::tempdir().unwrap();
    let input = fixture(root.path(), "ms_trial.ms");
    // Twelve ten-second integrations on ten baselines, with a 40 s gap
    // between the two scans. CASA 6.7.6 includes the gap in INTERVAL
    // when spanning scans, but never counts it as exposure.
    let start = 4_895_231_290.;
    let mut ms = MeasurementSet::open(&input).unwrap();
    let main = ms.main_table_mut();
    main.fill_column_range(
        "FLAG",
        RowRange::new(0, 120),
        Value::Array(ArrayValue::Bool(
            ndarray::Array::from_elem((4, 8), false).into_dyn(),
        )),
    )
    .unwrap();
    main.fill_column_range(
        "FLAG_ROW",
        RowRange::new(0, 120),
        Value::Scalar(ScalarValue::Bool(false)),
    )
    .unwrap();
    for i in 0..12 {
        let time = start + (10 * i) as f64 + if i >= 6 { 40. } else { 0. };
        for (column, value) in [
            ("TIME", ScalarValue::Float64(time)),
            ("TIME_CENTROID", ScalarValue::Float64(time)),
            (
                "SCAN_NUMBER",
                ScalarValue::Int32(if i >= 6 { 2 } else { 1 }),
            ),
        ] {
            main.fill_column_range(
                column,
                RowRange::new(i * 10, i * 10 + 10),
                Value::Scalar(value),
            )
            .unwrap();
        }
    }
    ms.save().unwrap();

    for (name, width, span_scans, interval, exposure, times) in [
        ("all", f64::MAX, true, 160., 120., &[75.][..]),
        ("scans", f64::MAX, false, 60., 60., &[25., 125.]),
        ("rounded", 25., false, 30., 30., &[10., 40., 110., 140.]),
        ("full", 60., false, 60., 60., &[25., 125.]),
        ("partial", 90., false, 60., 60., &[25., 125.]),
        ("edges", f64::MAX, true, 150., 100., &[70.]),
    ] {
        if name == "edges" {
            for row in [0, 110] {
                ms.main_table_mut()
                    .fill_column_range(
                        "FLAG",
                        RowRange::new(row, row + 10),
                        Value::Array(ArrayValue::Bool(
                            ndarray::Array::from_elem((4, 8), true).into_dyn(),
                        )),
                    )
                    .unwrap();
            }
            ms.save().unwrap();
        }
        let output = root.path().join(format!("{name}.ps.zarr"));
        let opts = MsTransformTaskOptions {
            output_format: TransformOutputFormat::Msv4,
            time_averaging: Some(TimeAverageOptions {
                interval_seconds: width,
                span_scans,
                span_states: false,
                span_fields: false,
                max_uvw_distance: 0.,
            }),
            ..Default::default()
        };
        mstransform_task(&base_transform_request(&input, &output), &opts).unwrap();
        let samples = acquisitions(&output, PartitionId(0), "base");
        assert_eq!(samples.len(), times.len() * 10, "{name}");
        for ((time, _, _), sample) in samples {
            assert!(times.contains(&(f64::from_bits(time) - start)), "{name}");
            assert_eq!(
                (sample.interval, sample.exposure),
                (interval, exposure),
                "{name}"
            );
        }
    }
}
