// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical MAIN row order parity for MSv2 creation with `PaddingRows::Omitted`
//! (#2766): interleaved scans, fields, states, and heterogeneous spectral
//! windows, autocorrelations, out-of-time-order rows, and reversed donor
//! baselines preserve exact input physical row order as CASA `concat(timesort=False)` does.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
};
use casa_ms::{MeasurementSet, SubtableId};
use casa_simulation::synthetic::{
    Field, ObservationRequest, PolarizationBasis, PolarizationSetup, SpectralSetup,
    generate_unflagged, tutorial_vla_a_antennas,
};
use ndarray::{ArrayD, IxDyn};
use num_complex::Complex32;

use super::{int, options, set, text};

/// Build a valid 3-antenna, 2-field, 2-SPW (6 ch and 3 ch), 4-correlation MSv2
/// whose MAIN rows are explicitly arranged with:
/// - interleaved spectral windows (different cell shapes),
/// - interleaved fields and scans,
/// - interleaved states (`OBS_MODE` 0 and 1, so distinct partitions),
/// - autocorrelations placed before cross-correlations,
/// - an out-of-time-order integration block,
/// - distinct per-row complex `DATA`, `FLAG`, `FLAG_ROW`, `UVW`, `WEIGHT`, `SIGMA`.
fn build_interleaved_ms(
    path: &Path,
    start_offset_s: f64,
    reverse_antennas: bool,
    project: &str,
    row_tag_base: f32,
) -> PathBuf {
    let mut antennas = tutorial_vla_a_antennas()[..3].to_vec();
    if reverse_antennas {
        antennas.reverse();
    }
    let mut req = ObservationRequest::vla_ppdisk(path.with_extension("fits"), path, antennas);
    req.project = project.to_string();
    req.start_time_mjd_seconds += start_offset_s;
    req.duration_seconds = 30.0;
    req.integration_seconds = 10.0;
    req.predict_model = false;
    req.allow_below_elevation_limit = true;
    req.polarization_setup = PolarizationSetup::new(PolarizationBasis::Linear, 4).expect("pol");
    req.fields = vec![
        Field {
            name: "Alpha".into(),
            phase_center_rad: req.phase_center_rad,
        },
        Field {
            name: "Beta".into(),
            phase_center_rad: [
                req.phase_center_rad[0] + 0.02,
                req.phase_center_rad[1] - 0.01,
            ],
        },
    ];
    req.spectral_windows = vec![
        SpectralSetup {
            name: "SPW_WIDE".into(),
            start_frequency_hz: 100.0e9,
            channel_width_hz: 1.0e6,
            channel_count: 6,
        },
        SpectralSetup {
            name: "SPW_NARROW".into(),
            start_frequency_hz: 105.0e9,
            channel_width_hz: 2.0e6,
            channel_count: 3,
        },
    ];
    generate_unflagged(&req).expect("generate base ms");

    // Reorder and enrich MAIN rows with autocorrelations, two STATE OBS_MODEs,
    // interleaved fields/scans/SPWs, and non-monotonic TIME blocks.
    let mut ms = MeasurementSet::open(path).expect("open ms");
    let state = ms.subtable_mut(SubtableId::State).expect("STATE");
    let state_template = state.row_accessor().row(0).expect("state 0").clone();
    set(state, 0, &[("OBS_MODE", text("OBSERVE_TARGET#ON_SOURCE"))]);
    state.add_row(state_template).expect("state 1");
    set(state, 1, &[("OBS_MODE", text("CALIBRATE_PHASE#ON_SOURCE"))]);

    let main = ms.main_table_mut();
    let template_spw0 = main.row_accessor().row(0).expect("spw0 row").clone();
    let spw1_idx = (0..main.row_count())
        .find(|&r| main.row_accessor().row(r).unwrap().get("DATA_DESC_ID") == Some(&int(1)))
        .expect("spw1 row");
    let template_spw1 = main.row_accessor().row(spw1_idx).expect("spw1 row").clone();
    let all_rows: Vec<usize> = (0..main.row_count()).collect();
    main.remove_rows(&all_rows).expect("clear main");

    // 3 time steps with intentionally out-of-order physical sequence: t=20s, t=0s, t=10s.
    // Within each step, interleave SPW 1 (3ch) and SPW 0 (6ch), place autocorrelations
    // before cross-correlations, and vary FIELD_ID, SCAN_NUMBER, STATE_ID.
    let t0 = req.start_time_mjd_seconds;
    let schedule: [(f64, i32, i32, i32); 3] =
        [(t0 + 20.0, 1, 2, 1), (t0, 0, 1, 0), (t0 + 10.0, 0, 3, 0)];
    let baselines: [(i32, i32); 5] = [(0, 0), (1, 1), (0, 1), (0, 2), (1, 2)];
    let mut row_idx = 0usize;
    for &(time, field_id, scan_number, state_id) in &schedule {
        for &(a1, a2) in &baselines {
            for &ddi in &[1i32, 0i32] {
                let template = if ddi == 0 {
                    template_spw0.clone()
                } else {
                    template_spw1.clone()
                };
                main.add_row(template).expect("add row");
                let nchan = if ddi == 0 { 6 } else { 3 };
                let tag = row_tag_base + row_idx as f32;
                let data = ArrayD::from_shape_fn(IxDyn(&[4, nchan]), |at| {
                    Complex32::new(
                        tag * 10.0 + at[0] as f32 + 0.1 * at[1] as f32,
                        1.0 + 2.0 * at[0] as f32 + 0.25 * at[1] as f32,
                    )
                });
                let flag = ArrayD::from_shape_fn(IxDyn(&[4, nchan]), |at| {
                    (row_idx + at[0] + at[1]).is_multiple_of(5)
                });
                let uvw = ArrayD::from_shape_vec(
                    IxDyn(&[3]),
                    vec![
                        10.0 + row_idx as f64,
                        -20.0 - row_idx as f64,
                        30.0 + 0.5 * row_idx as f64,
                    ],
                )
                .expect("uvw");
                let weight = ArrayD::from_shape_vec(
                    IxDyn(&[4]),
                    vec![
                        1.0 + row_idx as f32 * 0.1,
                        2.0 + row_idx as f32 * 0.1,
                        3.0 + row_idx as f32 * 0.1,
                        4.0 + row_idx as f32 * 0.1,
                    ],
                )
                .expect("weight");
                let sigma =
                    ArrayD::from_shape_vec(IxDyn(&[4]), vec![0.5, 0.4, 0.3, 0.2]).expect("sigma");
                set(
                    main,
                    row_idx,
                    &[
                        ("ANTENNA1", int(a1)),
                        ("ANTENNA2", int(a2)),
                        ("DATA_DESC_ID", int(ddi)),
                        ("FIELD_ID", int(field_id)),
                        ("SCAN_NUMBER", int(scan_number)),
                        ("STATE_ID", int(state_id)),
                        ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                        (
                            "TIME_CENTROID",
                            Value::Scalar(ScalarValue::Float64(time + 0.125)),
                        ),
                        ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                        ("EXPOSURE", Value::Scalar(ScalarValue::Float64(9.5))),
                        (
                            "FLAG_ROW",
                            Value::Scalar(ScalarValue::Bool(row_idx.is_multiple_of(7))),
                        ),
                        ("DATA", Value::Array(ArrayValue::Complex32(data))),
                        ("FLAG", Value::Array(ArrayValue::Bool(flag))),
                        ("UVW", Value::Array(ArrayValue::Float64(uvw))),
                        ("WEIGHT", Value::Array(ArrayValue::Float32(weight))),
                        ("SIGMA", Value::Array(ArrayValue::Float32(sigma))),
                    ],
                );
                row_idx += 1;
            }
        }
    }
    ms.save().expect("save interleaved ms");
    path.to_path_buf()
}

#[test]
fn physical_row_order_preserved_across_interleaved_partitions_autocorrs_and_reversed_baselines() {
    let root = tempfile::tempdir().expect("root");
    let first = build_interleaved_ms(&root.path().join("first.ms"), 0.0, false, "proj-A", 1.0);
    let second = build_interleaved_ms(&root.path().join("second.ms"), 600.0, true, "proj-B", 100.0);
    let output = root.path().join("combined.ms");
    let opts = CreationOptions {
        copy_pointing: false,
        data_groups: Some(vec!["base".into(), "model".into()]),
        accept: LossKind::ALL.to_vec(),
        padding: PaddingRows::Omitted,
        ..options()
    };
    let inputs = [
        CreationInput {
            path: first.clone(),
            weight_scale: 0.25,
        },
        CreationInput {
            path: second.clone(),
            weight_scale: 4.0,
        },
    ];
    let report = CreationPlan::new(&inputs, &opts, Destination::New(output.clone()))
        .and_then(CreationPlan::write)
        .expect("create combined ms");

    let ms0 = MeasurementSet::open_retained_read(&first).expect("first");
    let ms1 = MeasurementSet::open_retained_read(&second).expect("second");
    let out = MeasurementSet::open_retained_read(&output).expect("output");
    let n0 = ms0.row_count();
    let n1 = ms1.row_count();
    assert_eq!(report.rows, n0 + n1);
    assert_eq!(out.row_count(), n0 + n1);

    let main0 = ms0.main_table().row_accessor();
    let main1 = ms1.main_table().row_accessor();
    let main_out = out.main_table().row_accessor();

    // First input: exact physical row order 0..n0, original antenna order preserved,
    // weights scaled by 0.25, sigma scaled by 2.0.
    for r in 0..n0 {
        let src = main0.row(r).expect("src0");
        let dst = main_out.row(r).expect("dst0");
        for col in [
            "ANTENNA1",
            "ANTENNA2",
            "DATA_DESC_ID",
            "FIELD_ID",
            "SCAN_NUMBER",
            "STATE_ID",
            "TIME",
            "TIME_CENTROID",
            "INTERVAL",
            "EXPOSURE",
            "FLAG_ROW",
            "UVW",
            "FLAG",
            "DATA",
        ] {
            assert_eq!(dst.get(col), src.get(col), "input 0 row {r} col {col}");
        }
        assert_eq!(dst.get("OBSERVATION_ID"), Some(&int(0)));
        let Some(Value::Array(ArrayValue::Float32(sw))) = src.get("WEIGHT") else {
            panic!("weight");
        };
        let Some(Value::Array(ArrayValue::Float32(dw))) = dst.get("WEIGHT") else {
            panic!("weight");
        };
        assert_eq!(dw, &(sw * 0.25_f32), "input 0 row {r} WEIGHT");
        let Some(Value::Array(ArrayValue::Float32(ss))) = src.get("SIGMA") else {
            panic!("sigma");
        };
        let Some(Value::Array(ArrayValue::Float32(ds))) = dst.get("SIGMA") else {
            panic!("sigma");
        };
        assert_eq!(ds, &(ss * 2.0_f32), "input 0 row {r} SIGMA");
    }

    // Second input: exact physical row order n0..n0+n1.
    // Antennas were reversed ([2, 1, 0]), so:
    // - autocorrelations (a1 == a2) stay unreversed (2 - a1, 2 - a1),
    // - cross-correlations (a1 < a2) map to (2 - a1 > 2 - a2), so they swap to
    //   (2 - a2, 2 - a1), negate UVW, swap cross-hands [0, 2, 1, 3], and conjugate DATA.
    // Scan numbers offset by max_scan(input0) + 1 - min_scan(input1) = 3 + 1 - 1 = 3.
    let swap = [0usize, 2, 1, 3];
    for r in 0..n1 {
        let src = main1.row(r).expect("src1");
        let dst = main_out.row(n0 + r).expect("dst1");
        let Some(Value::Scalar(ScalarValue::Int32(sa1))) = src.get("ANTENNA1") else {
            panic!();
        };
        let Some(Value::Scalar(ScalarValue::Int32(sa2))) = src.get("ANTENNA2") else {
            panic!();
        };
        let ma1 = 2 - *sa1;
        let ma2 = 2 - *sa2;
        let reversed = ma1 > ma2;
        let (ea1, ea2) = if reversed { (ma2, ma1) } else { (ma1, ma2) };
        assert_eq!(dst.get("ANTENNA1"), Some(&int(ea1)), "input 1 row {r}");
        assert_eq!(dst.get("ANTENNA2"), Some(&int(ea2)), "input 1 row {r}");
        assert_eq!(dst.get("OBSERVATION_ID"), Some(&int(1)));

        let Some(Value::Scalar(ScalarValue::Int32(scan))) = src.get("SCAN_NUMBER") else {
            panic!();
        };
        assert_eq!(
            dst.get("SCAN_NUMBER"),
            Some(&int(scan + 3)),
            "input 1 row {r} SCAN_NUMBER"
        );
        for col in [
            "DATA_DESC_ID",
            "FIELD_ID",
            "STATE_ID",
            "TIME",
            "TIME_CENTROID",
            "INTERVAL",
            "EXPOSURE",
            "FLAG_ROW",
        ] {
            assert_eq!(dst.get(col), src.get(col), "input 1 row {r} col {col}");
        }

        let Some(Value::Array(ArrayValue::Float64(suvw))) = src.get("UVW") else {
            panic!();
        };
        let Some(Value::Array(ArrayValue::Float64(duvw))) = dst.get("UVW") else {
            panic!();
        };
        let expected_uvw = if reversed { -suvw } else { suvw.clone() };
        assert_eq!(duvw, &expected_uvw, "input 1 row {r} UVW");

        let Some(Value::Array(ArrayValue::Complex32(sdata))) = src.get("DATA") else {
            panic!();
        };
        let Some(Value::Array(ArrayValue::Complex32(ddata))) = dst.get("DATA") else {
            panic!();
        };
        let expected_data = if reversed {
            ArrayD::from_shape_fn(sdata.raw_dim(), |at| sdata[[swap[at[0]], at[1]]].conj())
        } else {
            sdata.clone()
        };
        assert_eq!(ddata, &expected_data, "input 1 row {r} DATA");

        let Some(Value::Array(ArrayValue::Bool(sflag))) = src.get("FLAG") else {
            panic!();
        };
        let Some(Value::Array(ArrayValue::Bool(dflag))) = dst.get("FLAG") else {
            panic!();
        };
        let expected_flag = if reversed {
            ArrayD::from_shape_fn(sflag.raw_dim(), |at| sflag[[swap[at[0]], at[1]]])
        } else {
            sflag.clone()
        };
        assert_eq!(dflag, &expected_flag, "input 1 row {r} FLAG");

        let Some(Value::Array(ArrayValue::Float32(sw))) = src.get("WEIGHT") else {
            panic!();
        };
        let Some(Value::Array(ArrayValue::Float32(dw))) = dst.get("WEIGHT") else {
            panic!();
        };
        let expected_w = ArrayD::from_shape_fn(IxDyn(&[4]), |at| {
            let idx = if reversed { swap[at[0]] } else { at[0] };
            sw[[idx]] * 4.0_f32
        });
        assert_eq!(dw, &expected_w, "input 1 row {r} WEIGHT");

        let Some(Value::Array(ArrayValue::Float32(ss))) = src.get("SIGMA") else {
            panic!();
        };
        let Some(Value::Array(ArrayValue::Float32(ds))) = dst.get("SIGMA") else {
            panic!();
        };
        let expected_s = ArrayD::from_shape_fn(IxDyn(&[4]), |at| {
            let idx = if reversed { swap[at[0]] } else { at[0] };
            ss[[idx]] * 0.5_f32
        });
        assert_eq!(ds, &expected_s, "input 1 row {r} SIGMA");

        // Verify synthesized MODEL_DATA matches the row's shape (6ch or 3ch) and initial model.
        let Some(Value::Array(ArrayValue::Complex32(dmod))) = dst.get("MODEL_DATA") else {
            panic!("MODEL_DATA");
        };
        assert_eq!(dmod.shape(), ddata.shape());
        for (at, &val) in dmod.indexed_iter() {
            let expected = if at[0] == 0 || at[0] == 3 {
                Complex32::new(1.0, 0.0)
            } else {
                Complex32::new(0.0, 0.0)
            };
            assert_eq!(val, expected, "input 1 row {r} MODEL_DATA {at:?}");
        }
    }
}

/// Without a synthesized model, creation can gather several cell shapes at
/// once. Each spectrum must return to its physical row after that grouping.
#[test]
fn interleaved_spectra_follow_their_rows_and_reversed_cross_hands() {
    use casa_ms::{OptionalMainColumn, build_table_schema};

    if !casa_measures::MeasuresRuntime::discover_candidates()
        .unwrap()
        .iter()
        .any(|candidate| candidate.complete)
    {
        eprintln!("skipping: no complete measures runtime for the synthetic inputs");
        return;
    }

    let root = tempfile::tempdir().expect("root");
    let first = build_interleaved_ms(&root.path().join("first.ms"), 0.0, false, "proj-A", 1.0);
    let second = build_interleaved_ms(&root.path().join("second.ms"), 600.0, true, "proj-B", 100.0);
    let mut donor = MeasurementSet::open(&second).expect("donor");
    let main = donor.main_table_mut();
    let rows = main.row_count();
    assert_eq!(rows, 30);
    for (column, base) in [
        (OptionalMainColumn::WeightSpectrum, 1.0),
        (OptionalMainColumn::SigmaSpectrum, 5000.0),
    ] {
        let schema = build_table_schema(&[*column.column_def()]).unwrap();
        main.add_column(schema.column(column.name()).unwrap().clone(), None)
            .unwrap();
        for r in 0..rows {
            let shape = main.row_accessor().array_cell(r, "DATA").unwrap().shape();
            let values = ArrayD::from_shape_fn(IxDyn(shape), |at| {
                base + (100 * r + 10 * at[0] + at[1]) as f32
            });
            main.row_accessor_mut()
                .set_cell(r, column.name(), Value::Array(ArrayValue::Float32(values)))
                .unwrap();
        }
    }
    donor.save().expect("save spectra");
    drop(donor);

    let output = root.path().join("combined.ms");
    let inputs = [
        CreationInput::new(first),
        CreationInput {
            path: second,
            weight_scale: 4.,
        },
    ];
    let opts = CreationOptions {
        data_groups: Some(vec!["base".into()]),
        padding: PaddingRows::Omitted,
        accept: LossKind::ALL.to_vec(),
        ..options()
    };
    CreationPlan::new(&inputs, &opts, Destination::New(output.clone()))
        .and_then(CreationPlan::write)
        .expect("combine");
    let ms = MeasurementSet::open_retained_read(output).expect("reopen");
    let main = ms.main_table();
    assert_eq!(main.row_count(), 2 * rows);
    for r in 0..rows {
        // The first two baselines per integration are autocorrelations.
        let hands = if r % 10 < 4 {
            [0, 1, 2, 3]
        } else {
            [0, 2, 1, 3]
        };
        for (name, offset, scale) in [("WEIGHT_SPECTRUM", 1., 4.), ("SIGMA_SPECTRUM", 5000., 0.5)] {
            assert!(!main.is_cell_defined(r, name).unwrap());
            let ArrayValue::Float32(values) =
                main.row_accessor().array_cell(rows + r, name).unwrap()
            else {
                panic!("{name}");
            };
            assert_eq!(values.shape(), &[4, if r % 2 == 0 { 3 } else { 6 }]);
            for (at, &value) in values.indexed_iter() {
                let tag = 100 * r + 10 * hands[at[0]] + at[1];
                assert_eq!(
                    value,
                    (offset + tag as f32) * scale,
                    "row {r} {name} {at:?}"
                );
            }
        }
    }
}
