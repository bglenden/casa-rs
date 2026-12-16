// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::path::Path;

use casa_contracts::{ParameterValue, TaskReply};
use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::{ColumnDef, ColumnKind, MeasurementSet, MeasurementSetBuilder};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

use crate::{NativeTaskOptions, run_task_in_process};

fn default_value(c: &ColumnDef) -> Value {
    match c.column_kind {
        ColumnKind::Scalar => match c.data_type {
            PrimitiveType::Int32 => Value::Scalar(ScalarValue::Int32(0)),
            PrimitiveType::Float64 => Value::Scalar(ScalarValue::Float64(0.0)),
            PrimitiveType::Bool => Value::Scalar(ScalarValue::Bool(false)),
            PrimitiveType::String => Value::Scalar(ScalarValue::String(String::new())),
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
                PrimitiveType::Bool => Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(shape, vec![false; total]).unwrap(),
                )),
                PrimitiveType::Float32 => Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(shape, vec![0.0; total]).unwrap(),
                )),
                PrimitiveType::Complex32 => Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape, vec![Complex32::new(0.0, 0.0); total]).unwrap(),
                )),
                PrimitiveType::Int32 => Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(shape, vec![0; total]).unwrap(),
                )),
                PrimitiveType::String => Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(shape, vec![String::new(); total]).unwrap(),
                )),
                _ => Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(shape, vec![0.0; total]).unwrap(),
                )),
            }
        }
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

fn populate_sd_subtables(ms: &mut MeasurementSet) {
    ms.antenna_mut()
        .unwrap()
        .add_antenna(
            "ANT0",
            "STA",
            "GROUND-BASED",
            "ALT-AZ",
            [0.0; 3],
            [0.0; 3],
            12.0,
        )
        .unwrap();
    ms.subtable_mut(SubtableId::Observation)
        .unwrap()
        .add_row(subtable_row(
            schema::observation::REQUIRED_COLUMNS,
            &[(
                "TELESCOPE_NAME",
                Value::Scalar(ScalarValue::String("ALMA".into())),
            )],
        ))
        .unwrap();

    let dir = ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![1.0, 0.5]).unwrap());
    ms.subtable_mut(SubtableId::Field)
        .unwrap()
        .add_row(subtable_row(
            schema::field::REQUIRED_COLUMNS,
            &[
                ("NAME", Value::Scalar(ScalarValue::String("FIELD0".into()))),
                ("DELAY_DIR", Value::Array(dir.clone())),
                ("PHASE_DIR", Value::Array(dir.clone())),
                ("REFERENCE_DIR", Value::Array(dir)),
            ],
        ))
        .unwrap();

    let freqs: Vec<f64> = (0..4).map(|i| 1.0e11 + i as f64 * 1.0e6).collect();
    let widths = vec![1.0e6; 4];
    let arr =
        |v: &[f64]| ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap());
    ms.subtable_mut(SubtableId::SpectralWindow)
        .unwrap()
        .add_row(subtable_row(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4))),
                ("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                ("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e11))),
                (
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(4.0e6)),
                ),
                ("CHAN_FREQ", Value::Array(arr(&freqs))),
                ("CHAN_WIDTH", Value::Array(arr(&widths))),
                ("EFFECTIVE_BW", Value::Array(arr(&widths))),
                ("RESOLUTION", Value::Array(arr(&widths))),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
            ],
        ))
        .unwrap();

    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(subtable_row(
            schema::polarization::REQUIRED_COLUMNS,
            &[
                ("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                (
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![2], vec![5, 8]).unwrap(),
                    )),
                ),
                (
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 2]).f()))),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        ))
        .unwrap();

    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            ],
        ))
        .unwrap();
}

fn build_mixed_sd_ms(ms_path: &Path) {
    let builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
    let mut ms = MeasurementSet::create(ms_path, builder).expect("create MS");
    populate_sd_subtables(&mut ms);
    ms.antenna_mut()
        .unwrap()
        .add_antenna(
            "ANT1",
            "STA1",
            "GROUND-BASED",
            "ALT-AZ",
            [100.0, 0.0, 0.0],
            [0.0; 3],
            12.0,
        )
        .unwrap();
    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(subtable_row(
            schema::polarization::REQUIRED_COLUMNS,
            &[
                ("NUM_CORR", Value::Scalar(ScalarValue::Int32(4))),
                (
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![4], vec![9, 10, 11, 12]).unwrap(),
                    )),
                ),
                (
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 4]).f()))),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        ))
        .unwrap();
    let freqs8: Vec<f64> = (0..8).map(|i| 1.15e11 + i as f64 * 1.0e6).collect();
    let widths8 = vec![1.0e6; 8];
    let arr8 =
        |v: &[f64]| ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap());
    ms.subtable_mut(SubtableId::SpectralWindow)
        .unwrap()
        .add_row(subtable_row(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(8))),
                ("NAME", Value::Scalar(ScalarValue::String("SPW1".into()))),
                (
                    "REF_FREQUENCY",
                    Value::Scalar(ScalarValue::Float64(1.15e11)),
                ),
                (
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(8.0e6)),
                ),
                ("CHAN_FREQ", Value::Array(arr8(&freqs8))),
                ("CHAN_WIDTH", Value::Array(arr8(&widths8))),
                ("EFFECTIVE_BW", Value::Array(arr8(&widths8))),
                ("RESOLUTION", Value::Array(arr8(&widths8))),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
            ],
        ))
        .unwrap();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(1))),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            ],
        ))
        .unwrap();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(1))),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(1))),
            ],
        ))
        .unwrap();
    let states = ms.subtable_mut(SubtableId::State).unwrap();
    states
        .add_row(subtable_row(
            schema::state::REQUIRED_COLUMNS,
            &[
                (
                    "OBS_MODE",
                    Value::Scalar(ScalarValue::String("OBSERVE_TARGET#OFF_SOURCE".into())),
                ),
                ("SIG", Value::Scalar(ScalarValue::Bool(true))),
                ("REF", Value::Scalar(ScalarValue::Bool(true))),
            ],
        ))
        .unwrap();
    states
        .add_row(subtable_row(
            schema::state::REQUIRED_COLUMNS,
            &[
                (
                    "OBS_MODE",
                    Value::Scalar(ScalarValue::String("OBSERVE_TARGET#ON_SOURCE".into())),
                ),
                ("SIG", Value::Scalar(ScalarValue::Bool(true))),
                ("REF", Value::Scalar(ScalarValue::Bool(false))),
            ],
        ))
        .unwrap();

    let schema = ms.main_table().schema().unwrap().clone();
    let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
        .iter()
        .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
        .collect();
    let mut push_row = |a1: i32, a2: i32, f1: i32, f2: i32, dd: i32, state: i32, t: f64, val| {
        let ncorr = if dd == 1 { 2 } else { 4 };
        let data = ArrayD::from_elem(IxDyn(&[ncorr, 8]).f(), val);
        let flags = ArrayD::from_elem(IxDyn(&[ncorr, 8]).f(), false);
        let flag_cat = ArrayD::from_elem(IxDyn(&[ncorr, 8, 1]).f(), false);
        let wt = ArrayD::from_shape_vec(vec![ncorr], vec![1.0_f32; ncorr]).unwrap();
        let sigma = ArrayD::from_shape_vec(vec![ncorr], vec![1.0_f32; ncorr]).unwrap();
        let overrides: [(&str, Value); 16] = [
            ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
            ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
            ("FEED1", Value::Scalar(ScalarValue::Int32(f1))),
            ("FEED2", Value::Scalar(ScalarValue::Int32(f2))),
            ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
            ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(dd))),
            ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
            ("STATE_ID", Value::Scalar(ScalarValue::Int32(state))),
            (
                "TIME",
                Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0 + t)),
            ),
            (
                "TIME_CENTROID",
                Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0 + t)),
            ),
            ("INTERVAL", Value::Scalar(ScalarValue::Float64(1.0))),
            ("EXPOSURE", Value::Scalar(ScalarValue::Float64(1.0))),
            (
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![0.0; 3]).unwrap(),
                )),
            ),
            ("WEIGHT", Value::Array(ArrayValue::Float32(wt))),
            ("SIGMA", Value::Array(ArrayValue::Float32(sigma))),
            ("DATA", Value::Array(ArrayValue::Complex32(data))),
        ];
        let fields = schema
            .columns()
            .iter()
            .map(|col| {
                if let Some((_, v)) = overrides.iter().find(|(n, _)| *n == col.name()) {
                    RecordField::new(col.name(), v.clone())
                } else if col.name() == "FLAG" {
                    RecordField::new(col.name(), Value::Array(ArrayValue::Bool(flags.clone())))
                } else if col.name() == "FLAG_CATEGORY" {
                    RecordField::new(col.name(), Value::Array(ArrayValue::Bool(flag_cat.clone())))
                } else if col.name() == "FLAG_ROW" {
                    RecordField::new(col.name(), Value::Scalar(ScalarValue::Bool(false)))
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
    };

    // Row 0..1: OFF integration for ANT0 & ANT1 (autocorr, dd=1 -> spw 1, 2 pol, 8 chan)
    push_row(0, 0, 0, 0, 1, 0, 0.0, Complex32::new(2.0, 0.0));
    push_row(1, 1, 0, 0, 1, 0, 0.0, Complex32::new(4.0, 0.0));
    // Row 2: ON integration for ANT0 autocorr -> (5 - 2) / 2 = 1.5
    push_row(0, 0, 0, 0, 1, 1, 10.0, Complex32::new(5.0, 0.0));
    // Row 3: 2-pol cross-corr (ANT0, ANT1) -> matches CASA (7+1j - 2)/2 = 2.5 + 0.5j
    push_row(0, 1, 0, 0, 1, 1, 10.0, Complex32::new(7.0, 1.0));
    // Row 4: cross-feed row (feed1=0, feed2=1)
    push_row(0, 0, 0, 1, 1, 1, 10.0, Complex32::new(7.0, 1.0));
    // Row 5: 4-pol cross-corr row (dd=2 -> spw 1, 4 pol) -> skipped safely without error/OOB
    push_row(0, 1, 0, 0, 2, 1, 10.0, Complex32::new(3.0, -1.0));
    ms.save().unwrap();
}

#[test]
fn sdcal_ps_apply_handles_mixed_autocorr_crosscorr_and_crossfeed_rows() {
    let dir = tempdir().unwrap();
    let ms_path = dir.path().join("mixed_sd.ms");
    build_mixed_sd_ms(&ms_path);

    let (reply, _) = run_task_in_process(
        "sdcal",
        BTreeMap::from([
            (
                "infile".into(),
                ParameterValue::String("mixed_sd.ms".into()),
            ),
            ("calmode".into(), ParameterValue::String("ps,apply".into())),
            ("spw".into(), ParameterValue::String("1".into())),
        ]),
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");

    let calibrated = MeasurementSet::open(&ms_path).unwrap();
    let corr_col = calibrated
        .main_table()
        .column_accessor("CORRECTED_DATA")
        .unwrap();
    let cells = corr_col.array_cells_owned(&[2, 3, 4, 5]).unwrap();
    let cell = |idx: usize| {
        let ArrayValue::Complex32(arr) = cells[idx].as_ref().unwrap() else {
            panic!("expected Complex32");
        };
        arr[[0, 0]]
    };
    assert!((cell(0) - Complex32::new(1.5, 0.0)).norm() < 1e-6);
    assert!((cell(1) - Complex32::new(2.5, 0.5)).norm() < 1e-6);
    assert!((cell(2) - Complex32::new(2.5, 0.5)).norm() < 1e-6);
    assert_eq!(
        cells[3].as_ref().unwrap().shape(),
        &[4, 8],
        "expected 4-pol cross-corr row preserved"
    );
    assert!((cell(3) - Complex32::new(3.0, -1.0)).norm() < 1e-6);
}
