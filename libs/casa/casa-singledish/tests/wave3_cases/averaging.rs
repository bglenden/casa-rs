// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for `time_average` (`sdtimeaverage`) and `polarization_average` (`sdpolaverage`).

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, Correlation, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::{ColumnDef, ColumnKind, MeasurementSet, MeasurementSetBuilder};
use casa_mstransform::TransformTaskHistory;
use casa_singledish::{
    SingleDishPolAverage, SingleDishTimeAverage, polarization_average, time_average,
};
use casa_tables::{Table, TableOptions};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

const TIME_BASE_S: f64 = 59_000.0 * 86_400.0;
const NUM_CHAN: usize = 8;

#[derive(Clone)]
struct RowSpec {
    antenna1: i32,
    antenna2: i32,
    field_id: i32,
    ddid: i32,
    scan: i32,
    state_id: i32,
    time_offset_s: f64,
    interval_s: f64,
    exposure_s: f64,
    weights: Vec<f32>,
    sigmas: Vec<f32>,
    flag_row: bool,
    flagged_cells: Vec<(usize, usize)>,
    float_scale: f32,
    complex_offset: f32,
}

struct FixtureSpec {
    telescope: &'static str,
    columns: Vec<OptionalMainColumn>,
    corr_types: Vec<i32>,
    with_flag_cmd: bool,
    with_weight_spectrum: bool,
    rows: Vec<RowSpec>,
}

fn build_sd_ms(root: &Path, name: &str, spec: &FixtureSpec) -> PathBuf {
    let ms_path = root.join(name);
    let mut builder = MeasurementSetBuilder::new();
    for &col in &spec.columns {
        builder = builder.with_main_column(col);
    }
    if spec.with_weight_spectrum {
        builder = builder.with_main_column(OptionalMainColumn::WeightSpectrum);
    }
    let mut ms = MeasurementSet::create(&ms_path, builder).expect("create MS");
    populate_subtables(&mut ms, spec);

    let schema = ms.main_table().schema().unwrap().clone();
    let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
        .iter()
        .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
        .collect();
    let ncorr = spec.corr_types.len();

    for r in &spec.rows {
        let mut flags =
            ArrayD::from_shape_vec(IxDyn(&[ncorr, NUM_CHAN]).f(), vec![false; ncorr * NUM_CHAN])
                .unwrap();
        for &(c, ch) in &r.flagged_cells {
            flags[[c, ch]] = true;
        }
        let float_data = ArrayD::from_shape_fn(IxDyn(&[ncorr, NUM_CHAN]).f(), |idx| {
            let (c, ch) = (idx[0], idx[1]);
            r.float_scale * ((c + 1) as f32 * 10.0 + ch as f32)
        });
        let data = ArrayD::from_shape_fn(IxDyn(&[ncorr, NUM_CHAN]).f(), |idx| {
            let (c, ch) = (idx[0], idx[1]);
            Complex32::new(
                r.float_scale * ((c + 1) as f32 * 10.0 + ch as f32) + r.complex_offset,
                (c + 1) as f32 - 0.5 * ch as f32,
            )
        });
        let corrected = data.mapv(|v| v * 2.0);
        let weight_spec = ArrayD::from_shape_fn(IxDyn(&[ncorr, NUM_CHAN]).f(), |idx| {
            r.weights[idx[0]] * (1.0 + 0.1 * idx[1] as f32)
        });

        let mut overrides: Vec<(&str, Value)> = vec![
            ("ANTENNA1", Value::Scalar(ScalarValue::Int32(r.antenna1))),
            ("ANTENNA2", Value::Scalar(ScalarValue::Int32(r.antenna2))),
            ("FIELD_ID", Value::Scalar(ScalarValue::Int32(r.field_id))),
            ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(r.ddid))),
            ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(r.scan))),
            ("STATE_ID", Value::Scalar(ScalarValue::Int32(r.state_id))),
            (
                "TIME",
                Value::Scalar(ScalarValue::Float64(TIME_BASE_S + r.time_offset_s)),
            ),
            (
                "TIME_CENTROID",
                Value::Scalar(ScalarValue::Float64(TIME_BASE_S + r.time_offset_s)),
            ),
            (
                "INTERVAL",
                Value::Scalar(ScalarValue::Float64(r.interval_s)),
            ),
            (
                "EXPOSURE",
                Value::Scalar(ScalarValue::Float64(r.exposure_s)),
            ),
            (
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![0.0, 0.0, 0.0]).unwrap(),
                )),
            ),
            (
                "WEIGHT",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![ncorr], r.weights.clone()).unwrap(),
                )),
            ),
            (
                "SIGMA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![ncorr], r.sigmas.clone()).unwrap(),
                )),
            ),
            ("FLAG", Value::Array(ArrayValue::Bool(flags))),
            (
                "FLAG_CATEGORY",
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(
                        IxDyn(&[ncorr, NUM_CHAN, 1]).f(),
                        vec![false; ncorr * NUM_CHAN],
                    )
                    .unwrap(),
                )),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(r.flag_row))),
        ];
        if spec.columns.contains(&OptionalMainColumn::FloatData) {
            overrides.push(("FLOAT_DATA", Value::Array(ArrayValue::Float32(float_data))));
        }
        if spec.columns.contains(&OptionalMainColumn::Data) {
            overrides.push(("DATA", Value::Array(ArrayValue::Complex32(data.clone()))));
        }
        if spec.columns.contains(&OptionalMainColumn::CorrectedData) {
            overrides.push((
                "CORRECTED_DATA",
                Value::Array(ArrayValue::Complex32(corrected)),
            ));
        }
        if spec.with_weight_spectrum {
            overrides.push((
                "WEIGHT_SPECTRUM",
                Value::Array(ArrayValue::Float32(weight_spec)),
            ));
        }

        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| {
                if let Some((_, v)) = overrides.iter().find(|(n, _)| *n == col.name()) {
                    RecordField::new(col.name(), v.clone())
                } else if let Some(c) = all_cols.iter().find(|c| c.name == col.name()) {
                    RecordField::new(col.name(), default_value(c))
                } else {
                    RecordField::new(col.name(), Value::Scalar(ScalarValue::Int32(0)))
                }
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }

    if spec.with_flag_cmd {
        let fc = ms.subtable_mut(SubtableId::FlagCmd).unwrap();
        let row = subtable_row(
            schema::flag_cmd::REQUIRED_COLUMNS,
            &[
                ("TIME", Value::Scalar(ScalarValue::Float64(TIME_BASE_S))),
                ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                ("TYPE", Value::Scalar(ScalarValue::String("FLAG".into()))),
                (
                    "REASON",
                    Value::Scalar(ScalarValue::String("BANDPASS".into())),
                ),
                ("LEVEL", Value::Scalar(ScalarValue::Int32(0))),
                ("SEVERITY", Value::Scalar(ScalarValue::Int32(0))),
                ("APPLIED", Value::Scalar(ScalarValue::Bool(true))),
                (
                    "COMMAND",
                    Value::Scalar(ScalarValue::String("mode='manual' spw='0:2~5'".into())),
                ),
            ],
        );
        fc.add_row(row).unwrap();
    }
    ms.save().expect("save MS");
    ms_path
}

fn populate_subtables(ms: &mut MeasurementSet, spec: &FixtureSpec) {
    {
        let mut ant = ms.antenna_mut().unwrap();
        for (name, x) in [("ANT0", 0.0), ("ANT1", 100.0)] {
            ant.add_antenna(
                name,
                "STA",
                "GROUND-BASED",
                "ALT-AZ",
                [x, 0.0, 0.0],
                [0.0; 3],
                12.0,
            )
            .unwrap();
        }
    }
    {
        let obs = ms.subtable_mut(SubtableId::Observation).unwrap();
        let row = subtable_row(
            schema::observation::REQUIRED_COLUMNS,
            &[(
                "TELESCOPE_NAME",
                Value::Scalar(ScalarValue::String(spec.telescope.to_string())),
            )],
        );
        obs.add_row(row).unwrap();
    }
    {
        let field = ms.subtable_mut(SubtableId::Field).unwrap();
        for (idx, name) in ["FIELD0", "FIELD1"].into_iter().enumerate() {
            let dir =
                ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![1.0, 0.5]).unwrap());
            let row = subtable_row(
                schema::field::REQUIRED_COLUMNS,
                &[
                    ("NAME", Value::Scalar(ScalarValue::String(name.to_string()))),
                    ("CODE", Value::Scalar(ScalarValue::String("T".into()))),
                    ("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                    ("DELAY_DIR", Value::Array(dir.clone())),
                    ("PHASE_DIR", Value::Array(dir.clone())),
                    ("REFERENCE_DIR", Value::Array(dir)),
                    ("SOURCE_ID", Value::Scalar(ScalarValue::Int32(idx as i32))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(TIME_BASE_S))),
                ],
            );
            field.add_row(row).unwrap();
        }
    }
    {
        let state = ms.subtable_mut(SubtableId::State).unwrap();
        for (sub_scan, (mode, sig, r#ref)) in [
            ("OBSERVE_TARGET#ON_SOURCE", true, false),
            ("OBSERVE_TARGET#OFF_SOURCE", false, true),
        ]
        .into_iter()
        .enumerate()
        {
            let row = subtable_row(
                schema::state::REQUIRED_COLUMNS,
                &[
                    ("SIG", Value::Scalar(ScalarValue::Bool(sig))),
                    ("REF", Value::Scalar(ScalarValue::Bool(r#ref))),
                    (
                        "SUB_SCAN",
                        Value::Scalar(ScalarValue::Int32(sub_scan as i32)),
                    ),
                    ("OBS_MODE", Value::Scalar(ScalarValue::String(mode.into()))),
                ],
            );
            state.add_row(row).unwrap();
        }
    }
    {
        let pol = ms.subtable_mut(SubtableId::Polarization).unwrap();
        let ncorr = spec.corr_types.len();
        let row = subtable_row(
            schema::polarization::REQUIRED_COLUMNS,
            &[
                ("NUM_CORR", Value::Scalar(ScalarValue::Int32(ncorr as i32))),
                (
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![ncorr], spec.corr_types.clone()).unwrap(),
                    )),
                ),
                (
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, ncorr]).f()))),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        pol.add_row(row).unwrap();
    }
    {
        let spw = ms.subtable_mut(SubtableId::SpectralWindow).unwrap();
        let freqs: Vec<f64> = (0..NUM_CHAN).map(|i| 1.0e9 + i as f64 * 1.0e6).collect();
        let widths = vec![1.0e6; NUM_CHAN];
        let arr = |v: &[f64]| {
            ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap())
        };
        let row = subtable_row(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                (
                    "NUM_CHAN",
                    Value::Scalar(ScalarValue::Int32(NUM_CHAN as i32)),
                ),
                ("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                ("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                (
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(NUM_CHAN as f64 * 1.0e6)),
                ),
                ("CHAN_FREQ", Value::Array(arr(&freqs))),
                ("CHAN_WIDTH", Value::Array(arr(&widths))),
                ("EFFECTIVE_BW", Value::Array(arr(&widths))),
                ("RESOLUTION", Value::Array(arr(&widths))),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
            ],
        );
        spw.add_row(row).unwrap();
    }
    {
        let dd = ms.subtable_mut(SubtableId::DataDescription).unwrap();
        let row = subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            ],
        );
        dd.add_row(row).unwrap();
    }
}

fn subtable_row(defs: &[ColumnDef], overrides: &[(&str, Value)]) -> RecordValue {
    let fields: Vec<RecordField> = defs
        .iter()
        .map(|c| {
            if let Some((_, v)) = overrides.iter().find(|(n, _)| *n == c.name) {
                RecordField::new(c.name, v.clone())
            } else {
                RecordField::new(c.name, default_value(c))
            }
        })
        .collect();
    RecordValue::new(fields)
}

fn default_value(c: &ColumnDef) -> Value {
    match c.column_kind {
        ColumnKind::Scalar => match c.data_type {
            casa_core::PrimitiveType::Int32 => Value::Scalar(ScalarValue::Int32(0)),
            casa_core::PrimitiveType::Float64 => Value::Scalar(ScalarValue::Float64(0.0)),
            casa_core::PrimitiveType::Bool => Value::Scalar(ScalarValue::Bool(false)),
            casa_core::PrimitiveType::String => Value::Scalar(ScalarValue::String(String::new())),
            _ => Value::Scalar(ScalarValue::Float64(0.0)),
        },
        ColumnKind::FixedArray { shape } => {
            let total: usize = shape.iter().product();
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(shape.to_vec(), vec![0.0; total]).unwrap(),
            ))
        }
        ColumnKind::VariableArray { ndim } => {
            let shape = vec![1; ndim];
            let total: usize = shape.iter().product();
            match c.data_type {
                casa_core::PrimitiveType::Bool => Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(shape, vec![false; total]).unwrap(),
                )),
                casa_core::PrimitiveType::Float32 => Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(shape, vec![0.0; total]).unwrap(),
                )),
                casa_core::PrimitiveType::Complex32 => Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape, vec![Complex32::new(0.0, 0.0); total]).unwrap(),
                )),
                casa_core::PrimitiveType::Int32 => Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(shape, vec![0; total]).unwrap(),
                )),
                casa_core::PrimitiveType::String => Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(shape, vec![String::new(); total]).unwrap(),
                )),
                _ => Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(shape, vec![0.0; total]).unwrap(),
                )),
            }
        }
    }
}

fn default_row(time_offset_s: f64, scan: i32, state_id: i32, float_scale: f32) -> RowSpec {
    RowSpec {
        antenna1: 0,
        antenna2: 0,
        field_id: 0,
        ddid: 0,
        scan,
        state_id,
        time_offset_s,
        interval_s: 1.0,
        exposure_s: 1.0,
        weights: vec![1.0, 1.0],
        sigmas: vec![1.0, 1.0],
        flag_row: false,
        flagged_cells: Vec::new(),
        float_scale,
        complex_offset: 0.0,
    }
}

fn time_avg_req<'a>(infile: &'a Path, outfile: &'a Path) -> SingleDishTimeAverage<'a> {
    SingleDishTimeAverage {
        infile,
        datacolumn: "float_data",
        field: "",
        spw: "",
        timerange: "",
        scan: "",
        antenna: "",
        timebin: "all",
        timespan: "scan",
        outfile,
        history: None,
    }
}

fn pol_avg_req<'a>(infile: &'a Path, outfile: &'a Path) -> SingleDishPolAverage<'a> {
    SingleDishPolAverage {
        infile,
        datacolumn: "data",
        antenna: "",
        field: "",
        spw: "",
        timerange: "",
        scan: "",
        intent: "",
        polaverage: "",
        outfile,
        history: None,
    }
}

#[test]
fn sdtimeaverage_validates_paths_and_timebin() {
    let dir = tempdir().unwrap();
    let ms = build_sd_ms(
        dir.path(),
        "in.ms",
        &FixtureSpec {
            telescope: "NRO",
            columns: vec![OptionalMainColumn::FloatData],
            corr_types: vec![
                Correlation::XX.casacore_code(),
                Correlation::YY.casacore_code(),
            ],
            with_flag_cmd: false,
            with_weight_spectrum: false,
            rows: vec![default_row(0.0, 1, 0, 1.0)],
        },
    );
    let existing = dir.path().join("existing.ms");
    MeasurementSet::create(&existing, MeasurementSetBuilder::new()).unwrap();

    assert!(
        time_average(&time_avg_req(
            &dir.path().join("missing.ms"),
            &dir.path().join("o.ms")
        ))
        .is_err()
    );
    assert!(time_average(&time_avg_req(&ms, Path::new(""))).is_err());
    assert!(time_average(&time_avg_req(&ms, &existing)).is_err());
    assert!(time_average(&time_avg_req(&ms, &ms)).is_err());

    for bad in ["-1", "-5s", "Alles"] {
        let out = dir.path().join(format!("bad_{bad}.ms"));
        let err = time_average(&SingleDishTimeAverage {
            timebin: bad,
            ..time_avg_req(&ms, &out)
        })
        .unwrap_err();
        assert!(!err.is_empty());
        assert!(!out.exists());
    }
}

#[test]
fn sdtimeaverage_timebin_zero_all_and_timespan_modes() {
    let dir = tempdir().unwrap();
    let rows = vec![
        default_row(0.0, 1, 0, 1.0),
        default_row(1.0, 1, 1, 3.0),
        default_row(2.0, 2, 0, 5.0),
        default_row(3.0, 2, 1, 7.0),
    ];
    let ms = build_sd_ms(
        dir.path(),
        "span.ms",
        &FixtureSpec {
            telescope: "NRO",
            columns: vec![OptionalMainColumn::FloatData],
            corr_types: vec![
                Correlation::XX.casacore_code(),
                Correlation::YY.casacore_code(),
            ],
            with_flag_cmd: true,
            with_weight_spectrum: false,
            rows,
        },
    );

    // timebin="0": no averaging
    let out_zero = dir.path().join("out_zero.ms");
    let rep_zero = time_average(&SingleDishTimeAverage {
        timebin: "0",
        ..time_avg_req(&ms, &out_zero)
    })
    .unwrap();
    assert_eq!(rep_zero.row_count, 4);

    // timespan="" -> separate per (scan, state) => 4 rows
    let out_none = dir.path().join("out_none.ms");
    let rep_none = time_average(&SingleDishTimeAverage {
        timebin: "all",
        timespan: "",
        ..time_avg_req(&ms, &out_none)
    })
    .unwrap();
    assert_eq!(rep_none.row_count, 4);

    // timespan="scan" -> average across scans, keep state separate => 2 rows
    let out_scan = dir.path().join("out_scan.ms");
    let rep_scan = time_average(&SingleDishTimeAverage {
        timebin: "",
        timespan: "scan",
        ..time_avg_req(&ms, &out_scan)
    })
    .unwrap();
    assert_eq!(rep_scan.row_count, 2);

    // timespan="state" -> average across states, keep scan separate => 2 rows
    let out_state = dir.path().join("out_state.ms");
    let rep_state = time_average(&SingleDishTimeAverage {
        timebin: "all",
        timespan: "state",
        ..time_avg_req(&ms, &out_state)
    })
    .unwrap();
    assert_eq!(rep_state.row_count, 2);

    // timespan="scan,state" -> average everything into 1 row with weight=4, sigma=0.5, mean scale=4.0
    let out_both = dir.path().join("out_both.ms");
    let rep_both = time_average(&SingleDishTimeAverage {
        timebin: "aLL",
        timespan: "scan,state",
        spw: "0:1~6",
        history: Some(TransformTaskHistory {
            task: "sdtimeaverage".into(),
            parameters: vec![("timebin".into(), "'aLL'".into())],
        }),
        ..time_avg_req(&ms, &out_both)
    })
    .unwrap();
    assert_eq!(rep_both.row_count, 1);

    let out_ms = MeasurementSet::open(&out_both).unwrap();
    let wt = out_ms
        .main_table()
        .column_accessor("WEIGHT")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Float32(wt) = wt[0].as_ref().unwrap() else {
        panic!("WEIGHT");
    };
    assert!((wt[[0]] - 4.0).abs() < 1e-5);
    let sig = out_ms
        .main_table()
        .column_accessor("SIGMA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Float32(sig) = sig[0].as_ref().unwrap() else {
        panic!("SIGMA");
    };
    assert!((sig[[0]] - 0.5).abs() < 1e-5);
    let fd = out_ms
        .main_table()
        .column_accessor("FLOAT_DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Float32(fd) = fd[0].as_ref().unwrap() else {
        panic!("FLOAT_DATA");
    };
    assert_eq!(fd.shape(), &[2, 6]);
    // selected ch 1..=6 -> ch 1 has base 11.0, mean scale = (1+3+5+7)/4 = 4.0 -> 44.0
    assert!((fd[[0, 0]] - 44.0).abs() < 1e-4);

    // Verify FLAG_CMD updated and HISTORY appended
    let fc = Table::open(TableOptions::new(out_both.join("FLAG_CMD"))).unwrap();
    let cmds = fc
        .column_accessor("COMMAND")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert!(matches!(
        &cmds[0],
        Some(ScalarValue::String(cmd)) if cmd.contains("spw='0:1~4'")
    ));
    let hist = Table::open(TableOptions::new(out_both.join("HISTORY"))).unwrap();
    assert!(hist.row_count() >= 3);
}

#[test]
fn sdtimeaverage_column_fallback_antenna_autocorr_and_alma_heuristic() {
    let dir = tempdir().unwrap();
    let mut r0 = default_row(0.0, 1, 0, 2.0);
    let mut r1 = default_row(10.0, 1, 1, 4.0);
    let mut r_cross = default_row(5.0, 1, 0, 100.0);
    r_cross.antenna2 = 1;
    let mut r_ant1 = default_row(0.0, 1, 0, 10.0);
    r_ant1.antenna1 = 1;
    r_ant1.antenna2 = 1;
    r0.interval_s = 1.0;
    r1.interval_s = 1.0;

    let alma_data_only = build_sd_ms(
        dir.path(),
        "alma_data.ms",
        &FixtureSpec {
            telescope: "ALMA",
            columns: vec![OptionalMainColumn::Data],
            corr_types: vec![
                Correlation::XX.casacore_code(),
                Correlation::YY.casacore_code(),
            ],
            with_flag_cmd: false,
            with_weight_spectrum: false,
            rows: vec![r0, r1, r_cross, r_ant1],
        },
    );

    // Default datacolumn="float_data" falls back to DATA; antenna="ANT0" expands to "ANT0&&&" (excludes cross & ANT1);
    // ALMA + timebin="100s" (> 30s) + timespan="scan" automatically spans states => 1 averaged row!
    let out_alma = dir.path().join("out_alma.ms");
    let rep = time_average(&SingleDishTimeAverage {
        antenna: "ANT0",
        timebin: "100s",
        timespan: "scan",
        ..time_avg_req(&alma_data_only, &out_alma)
    })
    .unwrap();
    assert_eq!(rep.row_count, 1);
    assert_eq!(rep.source_column, "DATA");

    // Reverse fallback: datacolumn="data" on FLOAT_DATA-only MS falls back to FLOAT_DATA.
    let float_only = build_sd_ms(
        dir.path(),
        "nro_float.ms",
        &FixtureSpec {
            telescope: "NRO",
            columns: vec![OptionalMainColumn::FloatData],
            corr_types: vec![Correlation::XX.casacore_code()],
            with_flag_cmd: false,
            with_weight_spectrum: false,
            rows: vec![RowSpec {
                weights: vec![1.0],
                sigmas: vec![1.0],
                ..default_row(0.0, 1, 0, 1.0)
            }],
        },
    );
    let out_float = dir.path().join("out_float.ms");
    let rep_float = time_average(&SingleDishTimeAverage {
        datacolumn: "data",
        ..time_avg_req(&float_only, &out_float)
    })
    .unwrap();
    assert_eq!(rep_float.source_column, "FLOAT_DATA");
    assert_eq!(rep_float.output_column, "FLOAT_DATA");
}

#[test]
fn sdpolaverage_stokes_and_geometric_cover_flags_weights_and_columns() {
    let dir = tempdir().unwrap();
    let mut row0 = default_row(0.0, 1, 0, 1.0);
    row0.weights = vec![2.0, 8.0];
    row0.sigmas = vec![(2.0_f32).sqrt().recip(), (8.0_f32).sqrt().recip()];
    row0.flagged_cells = vec![(0, 1), (0, 2), (1, 2)];
    let mut row1 = default_row(5.0, 1, 0, 3.0);
    row1.flag_row = true;

    let ms = build_sd_ms(
        dir.path(),
        "pol2.ms",
        &FixtureSpec {
            telescope: "ALMA",
            columns: vec![
                OptionalMainColumn::Data,
                OptionalMainColumn::FloatData,
                OptionalMainColumn::CorrectedData,
            ],
            corr_types: vec![
                Correlation::XX.casacore_code(),
                Correlation::YY.casacore_code(),
            ],
            with_flag_cmd: false,
            with_weight_spectrum: false,
            rows: vec![row0.clone(), row1.clone()],
        },
    );

    // Mode "" passthrough
    let out_none = dir.path().join("pol_none.ms");
    let rep_none = polarization_average(&SingleDishPolAverage {
        datacolumn: "float_data",
        ..pol_avg_req(&ms, &out_none)
    })
    .unwrap();
    assert_eq!(rep_none.row_count, 2);

    // Mode "stokes" on CORRECTED_DATA -> DATA, check flags, weights, sigmas, POLARIZATION_ID=Stokes I
    let out_stokes = dir.path().join("pol_stokes.ms");
    let rep_stokes = polarization_average(&SingleDishPolAverage {
        datacolumn: "corrected",
        polaverage: "stokes",
        history: Some(TransformTaskHistory {
            task: "sdpolaverage".into(),
            parameters: vec![("polaverage".into(), "'stokes'".into())],
        }),
        ..pol_avg_req(&ms, &out_stokes)
    })
    .unwrap();
    assert_eq!(rep_stokes.row_count, 2);
    assert_eq!(rep_stokes.output_column, "DATA");

    let stokes_ms = MeasurementSet::open(&out_stokes).unwrap();
    let d_cells = stokes_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&[0, 1])
        .unwrap();
    let f_cells = stokes_ms
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned(&[0, 1])
        .unwrap();
    let w_cells = stokes_ms
        .main_table()
        .column_accessor("WEIGHT")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let s_cells = stokes_ms
        .main_table()
        .column_accessor("SIGMA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();

    let ArrayValue::Complex32(d0) = d_cells[0].as_ref().unwrap() else {
        panic!("DATA");
    };
    let ArrayValue::Bool(f0) = f_cells[0].as_ref().unwrap() else {
        panic!("FLAG");
    };
    assert_eq!(d0.shape(), &[1, NUM_CHAN]);
    // CORRECTED = 2 * DATA: ch 0 -> XX=20+2j, YY=40+4j -> mean = 30+3j
    assert!((d0[[0, 0]].re - 30.0).abs() < 1e-4);
    assert!((d0[[0, 0]].im - 3.0).abs() < 1e-4);
    // ch 1: XX flagged -> YY only = 2 * (20+1) + 2*(2-0.5)j = 42 + 3j
    assert!(!f0[[0, 1]]);
    assert!((d0[[0, 1]].re - 42.0).abs() < 1e-4);
    // ch 2: both flagged -> flagged, 0
    assert!(f0[[0, 2]]);
    assert_eq!(d0[[0, 2]], Complex32::new(0.0, 0.0));
    // row 1 had flag_row = true -> kept with all channels flagged
    let ArrayValue::Bool(f1) = f_cells[1].as_ref().unwrap() else {
        panic!("FLAG1");
    };
    assert!(f1.iter().all(|&flag| flag));

    let ArrayValue::Float32(w0) = w_cells[0].as_ref().unwrap() else {
        panic!("WEIGHT");
    };
    let ArrayValue::Float32(s0) = s_cells[0].as_ref().unwrap() else {
        panic!("SIGMA");
    };
    assert!((w0[[0]] - 6.4).abs() < 1e-5);
    assert!((s0[[0]] - (6.4_f32).sqrt().recip()).abs() < 1e-5);

    // Check Stokes I polarization metadata
    let ddid = stokes_ms
        .main_table()
        .column_accessor("DATA_DESC_ID")
        .unwrap()
        .scalar_cells_owned_for_rows(&[0])
        .unwrap();
    let ScalarValue::Int32(ddid0) = ddid[0].as_ref().unwrap() else {
        panic!("DDID");
    };
    let pol_id = stokes_ms
        .data_description()
        .unwrap()
        .polarization_id(*ddid0 as usize)
        .unwrap();
    let corr_type = stokes_ms
        .polarization()
        .unwrap()
        .corr_type(pol_id as usize)
        .unwrap();
    assert_eq!(corr_type, vec![Correlation::I.casacore_code()]);

    // Mode "geometric" on FLOAT_DATA -> scalar weight 2 + 8 = 10, weighted average (2*10 + 8*20)/10 = 18
    let out_geom = dir.path().join("pol_geom.ms");
    polarization_average(&SingleDishPolAverage {
        datacolumn: "float_data",
        polaverage: "geometric",
        ..pol_avg_req(&ms, &out_geom)
    })
    .unwrap();
    let geom_ms = MeasurementSet::open(&out_geom).unwrap();
    let fd = geom_ms
        .main_table()
        .column_accessor("FLOAT_DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Float32(fd0) = fd[0].as_ref().unwrap() else {
        panic!("FLOAT_DATA");
    };
    assert!((fd0[[0, 0]] - 18.0).abs() < 1e-4);
    let gw = geom_ms
        .main_table()
        .column_accessor("WEIGHT")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Float32(gw0) = gw[0].as_ref().unwrap() else {
        panic!("WEIGHT");
    };
    assert!((gw0[[0]] - 10.0).abs() < 1e-5);
}

#[test]
fn sdpolaverage_handles_four_correlations_single_correlation_and_validation() {
    let dir = tempdir().unwrap();
    let row4 = RowSpec {
        weights: vec![1.0, 2.0, 3.0, 4.0],
        sigmas: vec![1.0, 0.707, 0.577, 0.5],
        ..default_row(0.0, 1, 0, 1.0)
    };
    let ms4 = build_sd_ms(
        dir.path(),
        "pol4.ms",
        &FixtureSpec {
            telescope: "ALMA",
            columns: vec![OptionalMainColumn::Data],
            corr_types: vec![
                Correlation::XX.casacore_code(),
                Correlation::XY.casacore_code(),
                Correlation::YX.casacore_code(),
                Correlation::YY.casacore_code(),
            ],
            with_flag_cmd: false,
            with_weight_spectrum: true,
            rows: vec![row4],
        },
    );

    let out4 = dir.path().join("out4.ms");
    polarization_average(&SingleDishPolAverage {
        datacolumn: "data",
        polaverage: "geometric",
        ..pol_avg_req(&ms4, &out4)
    })
    .unwrap();
    let out4_ms = MeasurementSet::open(&out4).unwrap();
    let d = out4_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let ArrayValue::Complex32(d0) = d[0].as_ref().unwrap() else {
        panic!("DATA");
    };
    assert_eq!(d0.shape(), &[1, NUM_CHAN]);
    // XX (corr 0): 10+1j with w=1; YY (corr 3): 40+4j with w=4 -> weighted mean = (10+160)/5 = 34 + 3.4j
    assert!((d0[[0, 0]].re - 34.0).abs() < 1e-4);
    assert!((d0[[0, 0]].im - 3.4).abs() < 1e-4);

    // 1-correlation MS passthrough
    let row1 = RowSpec {
        weights: vec![1.0],
        sigmas: vec![1.0],
        ..default_row(0.0, 1, 0, 1.0)
    };
    let ms1 = build_sd_ms(
        dir.path(),
        "pol1.ms",
        &FixtureSpec {
            telescope: "NRO",
            columns: vec![OptionalMainColumn::Data],
            corr_types: vec![Correlation::I.casacore_code()],
            with_flag_cmd: false,
            with_weight_spectrum: false,
            rows: vec![row1],
        },
    );
    let out1 = dir.path().join("out1.ms");
    let rep1 = polarization_average(&SingleDishPolAverage {
        polaverage: "stokes",
        ..pol_avg_req(&ms1, &out1)
    })
    .unwrap();
    assert_eq!(rep1.row_count, 1);

    // Invalid mode fails
    assert!(
        polarization_average(&SingleDishPolAverage {
            polaverage: "bogus",
            ..pol_avg_req(&ms4, &dir.path().join("bad.ms"))
        })
        .is_err()
    );
}
