// SPDX-License-Identifier: LGPL-3.0-or-later
//! End-to-end and parity tests for single-dish `sdcal` optimizations (#2853):
//! streamed `FLOAT_DATA -> CORRECTED_DATA`, batched `position_switch`, and
//! packed pipelined `FLOAT_DATA` + `SDSKY_PS` + `B TSYS` apply.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_calibration::apply::{
    ApplyCalibrationTableSpec, ApplyInterpolationMode, ApplyMode, ApplyPlanRequest,
    execute_single_dish_apply,
};
use casa_calibration::model_columns::reset_scratch_columns;
use casa_calibration::output::CalibrationOutputMode;
use casa_calibration::sd_solver::position_switch;
use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::schema::SubtableId;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::{MeasurementSet, MeasurementSetBuilder, MsSelection};
use casa_tables::{
    ColumnSchema, DataManagerKind, Table, TableInfo, TableOptions, TableSchema, TableWriteLock,
};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::TempDir;

struct SdSpwSpec {
    n_corr: usize,
    n_chan: usize,
    corr_types: Vec<i32>,
    ref_freq_hz: f64,
    chan_width_hz: f64,
}

struct SdRowSpec {
    ddid: i32,
    ant1: i32,
    ant2: i32,
    state_id: i32,
    scan: i32,
    time: f64,
    exposure: f64,
    float_data: Vec<f32>,
    flags: Vec<bool>,
    flag_row: bool,
    sigma: Vec<f32>,
    sigma_spectrum: Option<Vec<f32>>,
}

fn create_float_data_ms(
    root: &Path,
    name: &str,
    spws: &[SdSpwSpec],
    rows: &[SdRowSpec],
    tiled: bool,
    with_weight_spectrum: bool,
    with_sigma_spectrum: bool,
) -> PathBuf {
    let ms_path = root.join(name);
    let mut builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::FloatData);
    if with_weight_spectrum {
        builder = builder.with_main_column(OptionalMainColumn::WeightSpectrum);
    }
    if with_sigma_spectrum {
        builder = builder.with_main_column(OptionalMainColumn::SigmaSpectrum);
    }
    let mut ms = MeasurementSet::create(&ms_path, builder).expect("create FLOAT_DATA MS");

    // Populate subtables: OBSERVATION, ANTENNA, FIELD, STATE, SPECTRAL_WINDOW, POLARIZATION, DATA_DESCRIPTION.
    populate_subtables(&mut ms, spws);
    let mut float_kw = RecordValue::default();
    float_kw.upsert("UNIT", Value::Scalar(ScalarValue::String("K".into())));
    ms.main_table_mut()
        .set_column_keywords("FLOAT_DATA", float_kw);

    let schema = ms.main_table().schema().expect("main schema").clone();
    for spec in rows {
        let spw = &spws[spec.ddid as usize];
        let shape = [spw.n_corr, spw.n_chan];
        let row = RecordValue::new(
            schema
                .columns()
                .iter()
                .map(|col| match col.name() {
                    "ANTENNA1" => {
                        RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(spec.ant1)))
                    }
                    "ANTENNA2" => {
                        RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(spec.ant2)))
                    }
                    "ARRAY_ID" => {
                        RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "DATA_DESC_ID" => RecordField::new(
                        "DATA_DESC_ID",
                        Value::Scalar(ScalarValue::Int32(spec.ddid)),
                    ),
                    "EXPOSURE" => RecordField::new(
                        "EXPOSURE",
                        Value::Scalar(ScalarValue::Float64(spec.exposure)),
                    ),
                    "FEED1" => RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                    "FEED2" => RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                    "FIELD_ID" => {
                        RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "FLAG" => RecordField::new(
                        "FLAG",
                        Value::Array(ArrayValue::Bool(
                            ArrayD::from_shape_vec(IxDyn(&shape).f(), spec.flags.clone()).unwrap(),
                        )),
                    ),
                    "FLAG_ROW" => RecordField::new(
                        "FLAG_ROW",
                        Value::Scalar(ScalarValue::Bool(spec.flag_row)),
                    ),
                    "FLOAT_DATA" => RecordField::new(
                        "FLOAT_DATA",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(IxDyn(&shape).f(), spec.float_data.clone())
                                .unwrap(),
                        )),
                    ),
                    "INTERVAL" => RecordField::new(
                        "INTERVAL",
                        Value::Scalar(ScalarValue::Float64(spec.exposure)),
                    ),
                    "OBSERVATION_ID" => {
                        RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "PROCESSOR_ID" => {
                        RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0)))
                    }
                    "SCAN_NUMBER" => RecordField::new(
                        "SCAN_NUMBER",
                        Value::Scalar(ScalarValue::Int32(spec.scan)),
                    ),
                    "SIGMA" => RecordField::new(
                        "SIGMA",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![spw.n_corr], spec.sigma.clone()).unwrap(),
                        )),
                    ),
                    "SIGMA_SPECTRUM" => {
                        let vals = spec
                            .sigma_spectrum
                            .clone()
                            .unwrap_or_else(|| vec![1.0; spw.n_corr * spw.n_chan]);
                        RecordField::new(
                            "SIGMA_SPECTRUM",
                            Value::Array(ArrayValue::Float32(
                                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals).unwrap(),
                            )),
                        )
                    }
                    "STATE_ID" => RecordField::new(
                        "STATE_ID",
                        Value::Scalar(ScalarValue::Int32(spec.state_id)),
                    ),
                    "TIME" => {
                        RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(spec.time)))
                    }
                    "TIME_CENTROID" => RecordField::new(
                        "TIME_CENTROID",
                        Value::Scalar(ScalarValue::Float64(spec.time)),
                    ),
                    "UVW" => RecordField::new(
                        "UVW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![0.0; 3]).unwrap(),
                        )),
                    ),
                    "WEIGHT" => RecordField::new(
                        "WEIGHT",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![spw.n_corr], vec![1.0; spw.n_corr])
                                .unwrap(),
                        )),
                    ),
                    "WEIGHT_SPECTRUM" => RecordField::new(
                        "WEIGHT_SPECTRUM",
                        Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(
                                IxDyn(&shape).f(),
                                vec![1.0; spw.n_corr * spw.n_chan],
                            )
                            .unwrap(),
                        )),
                    ),
                    other => RecordField::new(other, default_column_value(col)),
                })
                .collect(),
        );
        ms.main_table_mut().add_row(row).expect("add MAIN row");
    }
    ms.save().expect("save MS");
    if !tiled {
        ms.main_table_mut()
            .save(TableOptions::new(&ms_path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save StandardStMan MAIN");
    }
    ms_path
}

fn default_column_value(col: &ColumnSchema) -> Value {
    use casa_core::PrimitiveType;
    use casa_tables::{ArrayShapeContract, ColumnType};
    match col.column_type() {
        ColumnType::Array(contract) => {
            let shape = match contract {
                ArrayShapeContract::Fixed { shape } => shape.clone(),
                ArrayShapeContract::Variable { ndim } => vec![0; ndim.unwrap_or(1)],
            };
            let len: usize = shape.iter().product();
            Value::Array(match col.data_type() {
                Some(PrimitiveType::Bool) => ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![false; len]).unwrap(),
                ),
                Some(PrimitiveType::Int32) => ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![0; len]).unwrap(),
                ),
                Some(PrimitiveType::Float32) => ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![0.0; len]).unwrap(),
                ),
                Some(PrimitiveType::Float64) => ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![0.0; len]).unwrap(),
                ),
                Some(PrimitiveType::String) => ArrayValue::String(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![String::new(); len]).unwrap(),
                ),
                _ => ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), vec![0.0; len]).unwrap(),
                ),
            })
        }
        ColumnType::Scalar | ColumnType::Record => Value::Scalar(match col.data_type() {
            Some(PrimitiveType::Bool) => ScalarValue::Bool(false),
            Some(PrimitiveType::Int32) => ScalarValue::Int32(0),
            Some(PrimitiveType::Float32) => ScalarValue::Float32(0.0),
            Some(PrimitiveType::Float64) => ScalarValue::Float64(0.0),
            Some(PrimitiveType::String) => ScalarValue::String(String::new()),
            _ => ScalarValue::Int32(0),
        }),
    }
}

fn populate_subtables(ms: &mut MeasurementSet, spws: &[SdSpwSpec]) {
    // OBSERVATION (ALMA telescope so WVR 4-chan filter is tested!)
    add_subtable_row(ms, SubtableId::Observation, |col| match col.name() {
        "TELESCOPE_NAME" => Value::Scalar(ScalarValue::String("ALMA".into())),
        "TIME_RANGE" => Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2], vec![0.0, 10_000.0]).unwrap(),
        )),
        _ => default_column_value(col),
    });
    // ANTENNA: 2 antennas
    for ant in 0..2 {
        add_subtable_row(ms, SubtableId::Antenna, |col| match col.name() {
            "NAME" => Value::Scalar(ScalarValue::String(format!("PM0{}", ant + 1))),
            "POSITION" => Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(
                    vec![3],
                    vec![2225000.0 + ant as f64 * 50.0, -5440000.0, -2481000.0],
                )
                .unwrap(),
            )),
            "DISH_DIAMETER" => Value::Scalar(ScalarValue::Float64(12.0)),
            _ => default_column_value(col),
        });
    }
    // FIELD
    add_subtable_row(ms, SubtableId::Field, |col| match col.name() {
        "NAME" => Value::Scalar(ScalarValue::String("M100".into())),
        "DELAY_DIR" | "PHASE_DIR" | "REFERENCE_DIR" => Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), vec![0.0, 0.0]).unwrap(),
        )),
        _ => default_column_value(col),
    });
    // STATE: 0 = ON_SOURCE, 1 = OFF_SOURCE
    for mode in ["OBSERVE_TARGET#ON_SOURCE", "OBSERVE_TARGET#OFF_SOURCE"] {
        add_subtable_row(ms, SubtableId::State, |col| match col.name() {
            "OBS_MODE" => Value::Scalar(ScalarValue::String(mode.into())),
            _ => default_column_value(col),
        });
    }
    // SPECTRAL_WINDOW, POLARIZATION, DATA_DESCRIPTION
    for (id, spec) in spws.iter().enumerate() {
        let freqs: Vec<f64> = (0..spec.n_chan)
            .map(|c| spec.ref_freq_hz + c as f64 * spec.chan_width_hz)
            .collect();
        let widths = vec![spec.chan_width_hz; spec.n_chan];
        add_subtable_row(ms, SubtableId::SpectralWindow, |col| match col.name() {
            "NUM_CHAN" => Value::Scalar(ScalarValue::Int32(spec.n_chan as i32)),
            "NAME" => Value::Scalar(ScalarValue::String(format!("SPW{id}"))),
            "REF_FREQUENCY" => Value::Scalar(ScalarValue::Float64(spec.ref_freq_hz)),
            "CHAN_FREQ" => Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![spec.n_chan], freqs.clone()).unwrap(),
            )),
            "CHAN_WIDTH" | "EFFECTIVE_BW" | "RESOLUTION" => Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![spec.n_chan], widths.clone()).unwrap(),
            )),
            "TOTAL_BANDWIDTH" => Value::Scalar(ScalarValue::Float64(
                spec.chan_width_hz * spec.n_chan as f64,
            )),
            _ => default_column_value(col),
        });
        add_subtable_row(ms, SubtableId::Polarization, |col| match col.name() {
            "NUM_CORR" => Value::Scalar(ScalarValue::Int32(spec.n_corr as i32)),
            "CORR_TYPE" => Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![spec.n_corr], spec.corr_types.clone()).unwrap(),
            )),
            "CORR_PRODUCT" => Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(
                    IxDyn(&[2, spec.n_corr]).f(),
                    spec.corr_types
                        .iter()
                        .flat_map(|&c| if c == 9 { [0, 0] } else { [1, 1] })
                        .collect(),
                )
                .unwrap(),
            )),
            _ => default_column_value(col),
        });
        add_subtable_row(ms, SubtableId::DataDescription, |col| match col.name() {
            "SPECTRAL_WINDOW_ID" => Value::Scalar(ScalarValue::Int32(id as i32)),
            "POLARIZATION_ID" => Value::Scalar(ScalarValue::Int32(id as i32)),
            _ => default_column_value(col),
        });
    }
}

fn add_subtable_row(
    ms: &mut MeasurementSet,
    id: SubtableId,
    mut value_for: impl FnMut(&ColumnSchema) -> Value,
) {
    let table = ms.subtable_mut(id).expect("subtable");
    let schema = table.schema().expect("subtable schema").clone();
    let row = RecordValue::new(
        schema
            .columns()
            .iter()
            .map(|col| RecordField::new(col.name(), value_for(col)))
            .collect(),
    );
    table.add_row(row).expect("add subtable row");
}

type TsysCalEntry = (i32, i32, f64, Vec<f32>, Vec<bool>);

fn create_tsys_caltable(ms_path: &Path, dest: &Path, spws: &[SdSpwSpec], entries: &[TsysCalEntry]) {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("TIME", casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar("FIELD_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("SPECTRAL_WINDOW_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA1", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA2", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("INTERVAL", casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar("SCAN_NUMBER", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("OBSERVATION_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::array_variable("FPARAM", casa_core::PrimitiveType::Float32, Some(2)),
        ColumnSchema::array_variable("PARAMERR", casa_core::PrimitiveType::Float32, Some(2)),
        ColumnSchema::array_variable("FLAG", casa_core::PrimitiveType::Bool, Some(2)),
        ColumnSchema::array_variable("SNR", casa_core::PrimitiveType::Float32, Some(2)),
        ColumnSchema::array_variable("WEIGHT", casa_core::PrimitiveType::Float32, Some(2)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table.set_info(TableInfo {
        table_type: "Calibration".into(),
        sub_type: "B TSYS".into(),
        readme: Vec::new(),
    });
    table.keywords_mut().upsert(
        "ParType",
        Value::Scalar(ScalarValue::String("Float".into())),
    );
    table.keywords_mut().upsert(
        "VisCal",
        Value::Scalar(ScalarValue::String("B TSYS".into())),
    );
    table.keywords_mut().upsert(
        "MSName",
        Value::Scalar(ScalarValue::String(ms_path.display().to_string())),
    );
    table
        .keywords_mut()
        .upsert("PolBasis", Value::Scalar(ScalarValue::String("L".into())));
    table.keywords_mut().upsert(
        "CASA_Version",
        Value::Scalar(ScalarValue::String("6.7.6".into())),
    );
    for sub in [
        "OBSERVATION",
        "ANTENNA",
        "FIELD",
        "SPECTRAL_WINDOW",
        "HISTORY",
    ] {
        table
            .keywords_mut()
            .upsert(sub, Value::table_ref(format!("././{sub}")));
    }
    for (ant, spw_id, time, fparam, flags) in entries {
        let n_chan = spws[*spw_id as usize].n_chan;
        let shape = IxDyn(&[2, n_chan]).f();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(*time))),
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "SPECTRAL_WINDOW_ID",
                    Value::Scalar(ScalarValue::Int32(*spw_id)),
                ),
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(*ant))),
                RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(-1))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(0.0))),
                RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FPARAM",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(shape.clone(), fparam.clone()).unwrap(),
                    )),
                ),
                RecordField::new(
                    "PARAMERR",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(shape.clone(), 0.1))),
                ),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(shape.clone(), flags.clone()).unwrap(),
                    )),
                ),
                RecordField::new(
                    "SNR",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(shape.clone(), 10.0))),
                ),
                RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(shape, 1.0))),
                ),
            ]))
            .unwrap();
    }
    table
        .save(TableOptions::new(dest).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    for (id, name) in [
        (SubtableId::Observation, "OBSERVATION"),
        (SubtableId::Antenna, "ANTENNA"),
        (SubtableId::Field, "FIELD"),
        (SubtableId::SpectralWindow, "SPECTRAL_WINDOW"),
    ] {
        let sub = ms.subtable(id).unwrap();
        sub.save(TableOptions::new(dest.join(name))).unwrap();
    }
    Table::with_schema(TableSchema::new(vec![]).unwrap())
        .save(TableOptions::new(dest.join("HISTORY")))
        .unwrap();
}

#[test]
fn streamed_initial_corrected_from_mixed_shape_float_data_ms() {
    let dir = TempDir::new().unwrap();
    let spws = vec![
        SdSpwSpec {
            n_corr: 2,
            n_chan: 16,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.15e11,
            chan_width_hz: 1e6,
        },
        SdSpwSpec {
            n_corr: 2,
            n_chan: 4,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.83e11,
            chan_width_hz: 2e6,
        },
        SdSpwSpec {
            n_corr: 1,
            n_chan: 24,
            corr_types: vec![9],
            ref_freq_hz: 1.10e11,
            chan_width_hz: 5e5,
        },
    ];
    let mut rows = Vec::new();
    // Interleave all 3 shapes so both mixed-shape and multi-cube streaming are exercised.
    for step in 0..30 {
        let ddid = step % 3;
        let spw = &spws[ddid as usize];
        let elems = spw.n_corr * spw.n_chan;
        let float_data: Vec<f32> = (0..elems)
            .map(|k| 10.0 + step as f32 * 0.25 + k as f32 * 0.125)
            .collect();
        rows.push(SdRowSpec {
            ddid,
            ant1: step % 2,
            ant2: step % 2,
            state_id: 0,
            scan: 1,
            time: 100.0 + step as f64,
            exposure: 2.0,
            float_data,
            flags: vec![false; elems],
            flag_row: false,
            sigma: vec![1.0; spw.n_corr],
            sigma_spectrum: None,
        });
    }
    let ms_path = create_float_data_ms(
        dir.path(),
        "mixed_float.ms",
        &spws,
        &rows,
        true,
        false,
        false,
    );
    let lock = TableWriteLock::acquire_to_reread(&ms_path, 0).unwrap();
    let mut ms = MeasurementSet::open(&ms_path).unwrap();
    let lock = reset_scratch_columns(&mut ms, &MsSelection::default(), true, lock).unwrap();
    lock.release().unwrap();
    drop(ms);

    let reopened = MeasurementSet::open(&ms_path).unwrap();
    let main = reopened.main_table();
    assert!(
        main.data_manager_info()
            .iter()
            .any(|dm| dm.dm_type == "TiledShapeStMan" && dm.columns == ["CORRECTED_DATA"]),
        "CORRECTED_DATA must use TiledShapeStMan"
    );
    assert!(
        main.data_manager_info()
            .iter()
            .any(|dm| dm.dm_type == "TiledShapeStMan" && dm.columns == ["MODEL_DATA"]),
        "MODEL_DATA must use TiledShapeStMan"
    );
    assert_eq!(
        main.column_keywords("CORRECTED_DATA")
            .and_then(|kw| kw.get("UNIT")),
        Some(&Value::Scalar(ScalarValue::String("K".into()))),
        "CORRECTED_DATA must preserve FLOAT_DATA column keywords"
    );

    let corr_col = main.column_accessor("CORRECTED_DATA").unwrap();
    for (row_idx, spec) in rows.iter().enumerate() {
        let spw = &spws[spec.ddid as usize];
        let ArrayValue::Complex32(got) = corr_col.array_cell(row_idx).unwrap() else {
            panic!("expected Complex32 CORRECTED_DATA at row {row_idx}");
        };
        assert_eq!(got.shape(), &[spw.n_corr, spw.n_chan]);
        for ch in 0..spw.n_chan {
            for c in 0..spw.n_corr {
                let expected = Complex32::new(spec.float_data[ch * spw.n_corr + c], 0.0);
                let actual = got[[c, ch]];
                assert_eq!(actual.re.to_bits(), expected.re.to_bits());
                assert_eq!(actual.im.to_bits(), expected.im.to_bits());
            }
        }
    }
}

#[test]
fn batched_position_switch_mixed_shape_float_data_and_flags_parity() {
    let dir = TempDir::new().unwrap();
    let spws = vec![
        // SPW 0: byte-aligned [2, 16] -> 32 bits (exercises FlagReadMode::Packed)
        SdSpwSpec {
            n_corr: 2,
            n_chan: 16,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.15e11,
            chan_width_hz: 1e6,
        },
        // SPW 1: non-byte-aligned [2, 5] -> 10 bits (exercises FlagReadMode::Bool)
        SdSpwSpec {
            n_corr: 2,
            n_chan: 5,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.12e11,
            chan_width_hz: 2e6,
        },
        // SPW 2: single-pol byte-aligned [1, 16] (exercises 1->2 receptor promotion)
        SdSpwSpec {
            n_corr: 1,
            n_chan: 16,
            corr_types: vec![9],
            ref_freq_hz: 1.10e11,
            chan_width_hz: 5e5,
        },
        // SPW 3: ALMA 4-channel WVR (must be skipped!)
        SdSpwSpec {
            n_corr: 2,
            n_chan: 4,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.83e11,
            chan_width_hz: 1e9,
        },
    ];
    let mut rows = Vec::new();
    // Mix ON, OFF, cross-antenna, WVR, fully-flagged OFF, and partially-flagged OFF rows interleaved.
    let make_row = |ddid: i32,
                    ant1: i32,
                    ant2: i32,
                    state_id: i32,
                    time: f64,
                    exposure: f64,
                    base: f32,
                    flag_mode: u8| {
        let spw = &spws[ddid as usize];
        let elems = spw.n_corr * spw.n_chan;
        let float_data = (0..elems).map(|k| base + k as f32 * 0.5).collect();
        let flags = match flag_mode {
            0 | 3 => vec![false; elems],
            1 => (0..elems).map(|k| k % 3 == 0).collect(),
            _ => vec![true; elems],
        };
        SdRowSpec {
            ddid,
            ant1,
            ant2,
            state_id,
            scan: 1,
            time,
            exposure,
            float_data,
            flags,
            flag_row: flag_mode == 3,
            sigma: vec![1.0; spw.n_corr],
            sigma_spectrum: None,
        }
    };
    rows.push(make_row(0, 0, 0, 1, 100.0, 2.0, 10.0, 0));
    rows.push(make_row(1, 0, 0, 1, 100.0, 3.0, 20.0, 1));
    rows.push(make_row(3, 0, 0, 1, 100.0, 2.0, 99.0, 0)); // WVR skipped
    rows.push(make_row(0, 0, 1, 1, 101.0, 2.0, 77.0, 0)); // cross-corr skipped
    rows.push(make_row(2, 0, 0, 1, 101.0, 4.0, 30.0, 0));
    rows.push(make_row(0, 0, 0, 1, 104.0, 6.0, 18.0, 1));
    rows.push(make_row(0, 0, 0, 1, 108.0, 5.0, 50.0, 2)); // fully flagged OFF (excluded from UnflaggedCells timestamp!)
    rows.push(make_row(1, 0, 0, 1, 104.0, 1.0, 28.0, 0));
    rows.push(make_row(2, 0, 0, 1, 105.0, 2.0, 42.0, 1));
    // Row flags alone must exclude the outliers for packed and unpacked cells.
    rows.push(make_row(0, 0, 0, 1, 109.0, 3.0, 10_000.0, 3));
    rows.push(make_row(1, 0, 0, 1, 109.0, 3.0, 10_000.0, 3));
    rows.push(make_row(0, 0, 0, 0, 110.0, 2.0, 15.0, 0)); // ON row

    let tiled_path =
        create_float_data_ms(dir.path(), "ps_tiled.ms", &spws, &rows, true, false, false);
    let std_path = create_float_data_ms(dir.path(), "ps_std.ms", &spws, &rows, false, false, false);
    let tiled_out = dir.path().join("ps_tiled.cal");
    let std_out = dir.path().join("ps_std.cal");

    let all_rows: Vec<usize> = (0..rows.len()).collect();
    let ms_tiled = MeasurementSet::open(&tiled_path).unwrap();
    assert!(
        ms_tiled
            .main_table()
            .data_manager_info()
            .iter()
            .any(|dm| dm.dm_type == "TiledShapeStMan"
                && dm.columns.iter().any(|c| c == "FLOAT_DATA")),
        "expected TiledShapeStMan for FLOAT_DATA"
    );
    let n_tiled = position_switch::generate(
        &ms_tiled,
        &all_rows,
        &tiled_out,
        CalibrationOutputMode::Create,
    )
    .unwrap();
    let n_std = position_switch::generate(
        &MeasurementSet::open(&std_path).unwrap(),
        &all_rows,
        &std_out,
        CalibrationOutputMode::Create,
    )
    .unwrap();
    assert_eq!(n_tiled, 3);
    assert_eq!(n_std, 3);

    assert_position_switch_solutions(&tiled_out, &std_out, &spws, &rows);
}

fn assert_position_switch_solutions(
    tiled_out: &Path,
    std_out: &Path,
    spws: &[SdSpwSpec],
    rows: &[SdRowSpec],
) {
    // Compute exact independent reference per SPW and compare both tiled and StandardStMan outputs.
    let mut expected = BTreeMap::<usize, (Vec<f32>, Vec<f32>, f64, f64, usize)>::new();
    for spec in rows {
        if spec.ant1 != spec.ant2 || spec.state_id != 1 || spec.ddid == 3 || spec.flag_row {
            continue;
        }
        let spw_id = spec.ddid as usize;
        let spw = &spws[spw_id];
        let elems = spw.n_corr * spw.n_chan;
        let entry = expected
            .entry(spw_id)
            .or_insert_with(|| (vec![0.0; elems], vec![0.0; elems], 0.0, 0.0, 0));
        let mut usable = false;
        let w = spec.exposure as f32;
        for k in 0..elems {
            if !spec.flags[k] {
                entry.0[k] += w * spec.float_data[k];
                entry.1[k] += w;
                usable = true;
            }
        }
        if usable {
            entry.2 += spec.time;
            entry.3 += spec.exposure;
            entry.4 += 1;
        }
    }
    let t_tiled = Table::open(TableOptions::new(tiled_out)).unwrap();
    let t_std = Table::open(TableOptions::new(std_out)).unwrap();
    assert_eq!(t_tiled.row_count(), 3);
    assert_eq!(t_std.row_count(), 3);
    for row_idx in 0..3 {
        // Bit-for-bit agreement between tiled (Packed/Bool) and StandardStMan fallback!
        for col in ["TIME", "INTERVAL", "SPECTRAL_WINDOW_ID", "ANTENNA1"] {
            assert_eq!(
                t_tiled
                    .cell_accessor(row_idx, col)
                    .unwrap()
                    .scalar()
                    .unwrap(),
                t_std.cell_accessor(row_idx, col).unwrap().scalar().unwrap(),
                "scalar mismatch in {col} row {row_idx}"
            );
        }
        let ArrayValue::Float32(fp_tiled) = t_tiled
            .cell_accessor(row_idx, "FPARAM")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("FPARAM must be Float32");
        };
        let ArrayValue::Float32(fp_std) = t_std
            .cell_accessor(row_idx, "FPARAM")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("FPARAM must be Float32");
        };
        assert_eq!(fp_tiled.shape(), fp_std.shape());
        for (a, b) in fp_tiled.iter().zip(fp_std.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        let ArrayValue::Bool(fl_tiled) = t_tiled
            .cell_accessor(row_idx, "FLAG")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("FLAG must be Bool");
        };
        let ArrayValue::Bool(fl_std) = t_std
            .cell_accessor(row_idx, "FLAG")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("FLAG must be Bool");
        };
        assert_eq!(fl_tiled, fl_std);
        let &ScalarValue::Int32(id) = t_tiled
            .cell_accessor(row_idx, "SPECTRAL_WINDOW_ID")
            .unwrap()
            .scalar()
            .unwrap()
        else {
            panic!("SPECTRAL_WINDOW_ID must be Int32");
        };
        let spw = &spws[id as usize];
        let (signal, weights, time, interval, count) = &expected[&(id as usize)];
        for (col, value) in [("TIME", time / *count as f64), ("INTERVAL", *interval)] {
            assert_eq!(
                t_tiled
                    .cell_accessor(row_idx, col)
                    .unwrap()
                    .scalar()
                    .unwrap(),
                &ScalarValue::Float64(value)
            );
        }
        for k in 0..weights.len() {
            let index = [k % spw.n_corr, k / spw.n_corr];
            assert_eq!(fl_tiled[index], weights[k] == 0.);
            if weights[k] != 0. {
                assert_eq!(fp_tiled[index], signal[k] / weights[k]);
            }
        }
        // The promoted second receptor has no samples.
        if id == 2 {
            for ch in 0..16 {
                assert_eq!(fp_tiled[[1, ch]], 0.0);
                assert!(fl_tiled[[1, ch]]);
                assert!(!fl_tiled[[0, ch]]);
            }
        }
    }
    assert_eq!(expected.len(), 3);
}

#[test]
fn end_to_end_single_dish_apply_float_data_ps_and_tsys_parity() {
    let dir = TempDir::new().unwrap();
    let spws = vec![SdSpwSpec {
        n_corr: 2,
        n_chan: 16,
        corr_types: vec![9, 12],
        ref_freq_hz: 1.15e11,
        chan_width_hz: 1e6,
    }];
    let elems = 2 * 16;
    let mut rows = Vec::new();
    // 80 rows (>= 64 triggers Rayon parallel path in pipelined_apply!): 8 OFF + 72 ON rows.
    for i in 0..80 {
        let is_off = i < 8;
        let ant = i % 2;
        let float_data: Vec<f32> = (0..elems)
            .map(|k| {
                if is_off {
                    10.0 + ant as f32 * 2.0 + (k / 2) as f32 * 0.25
                } else {
                    15.0 + ant as f32 * 3.0 + (i as f32) * 0.05 + (k as f32) * 0.2
                }
            })
            .collect();
        let mut flags = vec![false; elems];
        if !is_off && i % 10 == 0 {
            flags[4] = true;
        }
        rows.push(SdRowSpec {
            ddid: 0,
            ant1: ant,
            ant2: ant,
            state_id: i32::from(is_off),
            scan: 1,
            time: 100.0 + i as f64,
            exposure: if is_off { 4.0 } else { 1.0 },
            float_data,
            flags,
            flag_row: false,
            sigma: vec![0.5, 0.25],
            sigma_spectrum: Some((0..elems).map(|k| 0.5 + (k % 4) as f32 * 0.1).collect()),
        });
    }

    for (tag, with_ws, with_sigma_ws) in [
        ("scalar_weight", false, false),
        ("expanded_ws", true, false),
        ("sigma_ws", true, true),
    ] {
        let ms_path = create_float_data_ms(
            dir.path(),
            &format!("sdcal_{tag}.ms"),
            &spws,
            &rows,
            true,
            with_ws,
            with_sigma_ws,
        );
        let sky_path = dir.path().join(format!("sky_{tag}.cal"));
        let tsys_path = dir.path().join(format!("tsys_{tag}.cal"));
        let all_rows: Vec<usize> = (0..rows.len()).collect();
        position_switch::generate(
            &MeasurementSet::open(&ms_path).unwrap(),
            &all_rows,
            &sky_path,
            CalibrationOutputMode::Create,
        )
        .unwrap();

        let tsys_ant = |base: f32| {
            let mut fparam = Vec::with_capacity(elems);
            let mut flags = Vec::with_capacity(elems);
            for ch in 0..16 {
                for r in 0..2 {
                    let (val, fl) = match (ch, r) {
                        (3, 0) => (0.0, false),       // non-positive -> flagged
                        (7, 1) => (base + 5.0, true), // explicitly flagged
                        _ => (base + 10.0 * r as f32 + ch as f32, false),
                    };
                    fparam.push(val);
                    flags.push(fl);
                }
            }
            (fparam, flags)
        };
        let (tsys0_v, tsys0_f) = tsys_ant(100.0);
        let (tsys1_v, tsys1_f) = tsys_ant(140.0);
        create_tsys_caltable(
            &ms_path,
            &tsys_path,
            &spws,
            &[
                (0, 0, 100.0, tsys0_v.clone(), tsys0_f.clone()),
                (1, 0, 100.0, tsys1_v.clone(), tsys1_f.clone()),
            ],
        );

        let interp = ApplyInterpolationMode::parse_casa("nearest,nearestflag").unwrap();
        let mut sky_spec = ApplyCalibrationTableSpec::new(sky_path);
        sky_spec.calwt = true;
        sky_spec.interp = interp;
        let mut tsys_spec = ApplyCalibrationTableSpec::new(tsys_path);
        tsys_spec.calwt = true;
        tsys_spec.interp = interp;
        let report = execute_single_dish_apply(
            &ms_path,
            &ApplyPlanRequest {
                selection: MsSelection::default(),
                apply_mode: ApplyMode::CalFlag,
                parang: false,
                calibration_tables: vec![sky_spec, tsys_spec],
            },
        )
        .unwrap();
        assert!(report.created_corrected_data_column, "{tag}");
        assert_eq!(report.updated_row_count, rows.len(), "{tag}");
        verify_sdcal_apply_outputs(
            &ms_path,
            tag,
            with_ws,
            with_sigma_ws,
            &rows,
            (&tsys0_v, &tsys0_f),
            (&tsys1_v, &tsys1_f),
        );
    }
}

fn verify_sdcal_apply_outputs(
    ms_path: &Path,
    tag: &str,
    with_ws: bool,
    with_sigma_ws: bool,
    rows: &[SdRowSpec],
    (tsys0_v, tsys0_f): (&[f32], &[bool]),
    (tsys1_v, tsys1_f): (&[f32], &[bool]),
) {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let main = ms.main_table();
    let corr_col = main.column_accessor("CORRECTED_DATA").unwrap();
    let flag_col = main.column_accessor("FLAG").unwrap();
    let weight_col = main.column_accessor("WEIGHT").unwrap();
    let ws_col = with_ws.then(|| main.column_accessor("WEIGHT_SPECTRUM").unwrap());

    for (r_idx, spec) in rows.iter().enumerate() {
        let (tsys_v, tsys_f) = if spec.ant1 == 0 {
            (tsys0_v, tsys0_f)
        } else {
            (tsys1_v, tsys1_f)
        };
        let ArrayValue::Complex32(got_corr) = corr_col.array_cell(r_idx).unwrap() else {
            panic!();
        };
        let ArrayValue::Bool(got_flag) = flag_col.array_cell(r_idx).unwrap() else {
            panic!();
        };
        let ArrayValue::Float32(got_w) = weight_col.array_cell(r_idx).unwrap() else {
            panic!();
        };
        let got_ws = ws_col.as_ref().map(|c| {
            let ArrayValue::Float32(ws) = c.array_cell(r_idx).unwrap() else {
                panic!();
            };
            ws
        });
        let sky_wf = (16.0 / (spec.exposure + 16.0)) as f32;
        let mut expected_ws = vec![vec![0.0_f32; 16]; 2];
        for ch in 0..16 {
            let off = 10.0 + spec.ant1 as f32 * 2.0 + ch as f32 * 0.25;
            for c in 0..2 {
                let k = ch * 2 + c;
                let after_sky = (spec.float_data[k] - off) / off;
                let tv = tsys_v[k];
                let tf = tsys_f[k] || tv <= 0.0;
                let expected_re = if tf { after_sky } else { after_sky * tv };
                let actual = got_corr[[c, ch]];
                assert!(
                    (actual.re - expected_re).abs() <= 1e-5 * expected_re.abs().max(1.0)
                        && actual.im.abs() <= 1e-6,
                    "{tag} row {r_idx} corr {c} ch {ch}: got {actual:?}, expected {expected_re}"
                );
                assert_eq!(got_flag[[c, ch]], spec.flags[k] || tf);
                if let Some(ws) = got_ws.as_ref() {
                    let base_w = if with_sigma_ws {
                        let s = spec.sigma_spectrum.as_ref().unwrap()[k];
                        1.0 / (s * s)
                    } else {
                        let s = spec.sigma[c];
                        1.0 / (s * s)
                    };
                    let tsys_w = if tf { 0.0 } else { 1.0 / (tv * tv) };
                    let exp_ws = base_w * sky_wf * tsys_w;
                    expected_ws[c][ch] = exp_ws;
                    assert!(
                        (ws[[c, ch]] - exp_ws).abs() <= 1e-5 * exp_ws.abs().max(1.0),
                        "{tag} WS row {r_idx} corr {c} ch {ch}: got {} expected {exp_ws}",
                        ws[[c, ch]]
                    );
                }
            }
        }
        for c in 0..2 {
            let exp_w = if with_ws {
                let mut v = expected_ws[c].clone();
                v.sort_by(f32::total_cmp);
                v[(v.len() - 1) / 2]
            } else {
                let base_w = 1.0 / (spec.sigma[c] * spec.sigma[c]);
                let (mut sum, mut cnt) = (0.0_f64, 0_u32);
                for ch in 0..16 {
                    let k = ch * 2 + c;
                    if !tsys_f[k] && tsys_v[k] > 0.0 {
                        sum += f64::from(tsys_v[k]);
                        cnt += 1;
                    }
                }
                let inv_mean = (f64::from(cnt) / sum) as f32;
                base_w * sky_wf * inv_mean * inv_mean
            };
            assert!(
                (got_w[[c]] - exp_w).abs() <= 1e-5 * exp_w.abs().max(1.0),
                "{tag} WEIGHT row {r_idx} corr {c}: got {} expected {exp_w}",
                got_w[[c]]
            );
        }
    }
}

#[test]
fn end_to_end_mixed_shape_single_dish_apply_float_data_parity() {
    let dir = TempDir::new().unwrap();
    let spws = vec![
        SdSpwSpec {
            n_corr: 2,
            n_chan: 16,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.15e11,
            chan_width_hz: 1e6,
        },
        SdSpwSpec {
            n_corr: 2,
            n_chan: 8,
            corr_types: vec![9, 12],
            ref_freq_hz: 1.12e11,
            chan_width_hz: 2e6,
        },
        SdSpwSpec {
            n_corr: 1,
            n_chan: 16,
            corr_types: vec![12], // sole YY exercises bandpass::receptors -> (0, 0)
            ref_freq_hz: 1.10e11,
            chan_width_hz: 1e6,
        },
    ];
    let mut rows = Vec::new();
    for i in 0..72 {
        let ddid = i % 3;
        let spw = &spws[ddid as usize];
        let elems = spw.n_corr * spw.n_chan;
        let is_off = i < 12;
        let float_data = (0..elems)
            .map(|k| {
                let ch = k / spw.n_corr;
                if is_off {
                    8.0 + ddid as f32 + ch as f32 * 0.25
                } else {
                    14.0 + ddid as f32 * 2.0 + (i as f32) * 0.05 + k as f32 * 0.1
                }
            })
            .collect();
        rows.push(SdRowSpec {
            ddid,
            ant1: 0,
            ant2: 0,
            state_id: i32::from(is_off),
            scan: 1,
            time: 200.0 + i as f64,
            exposure: if is_off { 4.0 } else { 1.0 },
            float_data,
            flags: vec![false; elems],
            flag_row: false,
            sigma: vec![0.5; spw.n_corr],
            sigma_spectrum: None,
        });
    }
    let ms_path = create_float_data_ms(
        dir.path(),
        "sdcal_mixed.ms",
        &spws,
        &rows,
        true,
        false,
        false,
    );
    let sky_path = dir.path().join("sky_mixed.cal");
    let tsys_path = dir.path().join("tsys_mixed.cal");
    let all_rows: Vec<usize> = (0..rows.len()).collect();
    position_switch::generate(
        &MeasurementSet::open(&ms_path).unwrap(),
        &all_rows,
        &sky_path,
        CalibrationOutputMode::Create,
    )
    .unwrap();
    let tsys_entries: Vec<_> = (0..3_i32)
        .map(|spw_id| {
            let n_chan = spws[spw_id as usize].n_chan;
            let fparam = (0..2 * n_chan)
                .map(|k| 100.0 + spw_id as f32 * 20.0 + (k % 2) as f32 * 15.0 + (k / 2) as f32)
                .collect();
            (0_i32, spw_id, 200.0, fparam, vec![false; 2 * n_chan])
        })
        .collect();
    create_tsys_caltable(&ms_path, &tsys_path, &spws, &tsys_entries);

    let interp = ApplyInterpolationMode::parse_casa("nearest,nearestflag").unwrap();
    let mut sky_spec = ApplyCalibrationTableSpec::new(sky_path);
    sky_spec.calwt = true;
    sky_spec.interp = interp;
    let mut tsys_spec = ApplyCalibrationTableSpec::new(tsys_path);
    tsys_spec.calwt = true;
    tsys_spec.interp = interp;
    let report = execute_single_dish_apply(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::default(),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![sky_spec, tsys_spec],
        },
    )
    .unwrap();
    assert!(report.created_corrected_data_column);
    assert_eq!(report.updated_row_count, rows.len());

    let ms = MeasurementSet::open(&ms_path).unwrap();
    let main = ms.main_table();
    let corr_col = main.column_accessor("CORRECTED_DATA").unwrap();
    let weight_col = main.column_accessor("WEIGHT").unwrap();
    for (r_idx, spec) in rows.iter().enumerate() {
        let spw_id = spec.ddid as usize;
        let spw = &spws[spw_id];
        let ArrayValue::Complex32(got_corr) = corr_col.array_cell(r_idx).unwrap() else {
            panic!();
        };
        let ArrayValue::Float32(got_w) = weight_col.array_cell(r_idx).unwrap() else {
            panic!();
        };
        assert_eq!(got_corr.shape(), &[spw.n_corr, spw.n_chan]);
        let sky_wf = (16.0 / (spec.exposure + 16.0)) as f32;
        for ch in 0..spw.n_chan {
            let off = 8.0 + spw_id as f32 + ch as f32 * 0.25;
            for c in 0..spw.n_corr {
                let k = ch * spw.n_corr + c;
                let tsys_rec = if spw.n_corr == 1 { 0 } else { c };
                let tv = 100.0 + spw_id as f32 * 20.0 + tsys_rec as f32 * 15.0 + ch as f32;
                let expected_re = ((spec.float_data[k] - off) / off) * tv;
                let actual = got_corr[[c, ch]];
                assert!(
                    (actual.re - expected_re).abs() <= 1e-5 * expected_re.abs().max(1.0)
                        && actual.im.abs() <= 1e-6,
                    "mixed row {r_idx} spw {spw_id} corr {c} ch {ch}: got {actual:?} expected {expected_re}"
                );
            }
        }
        for c in 0..spw.n_corr {
            let tsys_rec = if spw.n_corr == 1 { 0 } else { c };
            let mean_tsys = (0..spw.n_chan)
                .map(|ch| {
                    f64::from(100.0 + spw_id as f32 * 20.0 + tsys_rec as f32 * 15.0 + ch as f32)
                })
                .sum::<f64>()
                / spw.n_chan as f64;
            let inv_mean = (1.0 / mean_tsys) as f32;
            let exp_w = (1.0 / (spec.sigma[c] * spec.sigma[c])) * sky_wf * inv_mean * inv_mean;
            assert!(
                (got_w[[c]] - exp_w).abs() <= 1e-5 * exp_w.abs().max(1.0),
                "mixed WEIGHT row {r_idx} spw {spw_id} corr {c}: got {} expected {exp_w}",
                got_w[[c]]
            );
        }
    }
}
