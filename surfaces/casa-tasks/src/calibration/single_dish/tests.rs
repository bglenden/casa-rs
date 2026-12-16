// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use casa_contracts::{CasaValue, ParameterValue, TaskReply};
use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::{ColumnDef, ColumnKind, MeasurementSet, MeasurementSetBuilder};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

use super::{sdfixscan_front_end, sdpolaverage_front_end, sdtimeaverage_front_end};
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

fn add_sd_row(
    ms: &mut MeasurementSet,
    schema: &casa_tables::TableSchema,
    all_cols: &[&ColumnDef],
    row: (i32, f64, f32, f32),
) {
    let (scan, time_offset, p0, p1) = row;
    let mut float_data = ArrayD::from_elem(IxDyn(&[2, 4]).f(), 0.0_f32);
    for ch in 0..4 {
        float_data[[0, ch]] = p0;
        float_data[[1, ch]] = p1;
    }
    let flags = ArrayD::from_elem(IxDyn(&[2, 4]).f(), false);
    let flag_cat = ArrayD::from_elem(IxDyn(&[2, 4, 1]).f(), false);
    let overrides: [(&str, Value); 14] = [
        ("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
        ("ANTENNA2", Value::Scalar(ScalarValue::Int32(0))),
        ("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
        ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
        ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
        ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
        (
            "TIME",
            Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0 + time_offset)),
        ),
        (
            "TIME_CENTROID",
            Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0 + time_offset)),
        ),
        ("INTERVAL", Value::Scalar(ScalarValue::Float64(1.0))),
        ("EXPOSURE", Value::Scalar(ScalarValue::Float64(1.0))),
        (
            "UVW",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![3], vec![0.0; 3]).unwrap(),
            )),
        ),
        (
            "WEIGHT",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![2], vec![1.0, 1.0]).unwrap(),
            )),
        ),
        (
            "SIGMA",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![2], vec![1.0, 1.0]).unwrap(),
            )),
        ),
        ("FLOAT_DATA", Value::Array(ArrayValue::Float32(float_data))),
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
}

fn build_sd_fixture_ms(root: &Path, name: &str, rows: &[(i32, f64, f32, f32)]) -> PathBuf {
    let ms_path = root.join(name);
    let builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::FloatData);
    let mut ms = MeasurementSet::create(&ms_path, builder).expect("create MS");
    populate_sd_subtables(&mut ms);

    let schema = ms.main_table().schema().unwrap().clone();
    let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
        .iter()
        .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
        .collect();
    for &row in rows {
        add_sd_row(&mut ms, &schema, &all_cols, row);
    }
    ms.save().unwrap();
    ms_path
}

fn write_fits_2d(path: &Path, nx: usize, ny: usize, pixel_fn: impl Fn(usize, usize) -> f32) {
    let cards = [
        "SIMPLE  =                    T / conforms to FITS standard",
        "BITPIX  =                  -32 / IEEE single precision floating point",
        "NAXIS   =                    2 / number of data axes",
        &format!("NAXIS1  = {nx:>20} / length of data axis 1"),
        &format!("NAXIS2  = {ny:>20} / length of data axis 2"),
        "CTYPE1  = 'RA---SIN'           / Right ascension projection",
        "CRVAL1  =                180.0 / Reference RA deg",
        "CRPIX1  =                  8.5 / Reference pixel X",
        "CDELT1  =               -0.001 / Pixel step RA deg",
        "CTYPE2  = 'DEC--SIN'           / Declination projection",
        "CRVAL2  =                  0.0 / Reference Dec deg",
        "CRPIX2  =                  8.5 / Reference pixel Y",
        "CDELT2  =                0.001 / Pixel step Dec deg",
        "BUNIT   = 'K       '           / Brightness unit",
        "END",
    ];
    let mut header = Vec::with_capacity(2880);
    for card in cards {
        let padded = format!("{card:<80}");
        header.extend_from_slice(&padded.as_bytes()[..80]);
    }
    header.resize(2880, b' ');
    let mut data = Vec::with_capacity(nx * ny * 4);
    for iy in 0..ny {
        for ix in 0..nx {
            data.extend_from_slice(&pixel_fn(ix, iy).to_be_bytes());
        }
    }
    while data.len() % 2880 != 0 {
        data.push(0);
    }
    let mut bytes = header;
    bytes.extend_from_slice(&data);
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn sdtimeaverage_and_sdpolaverage_in_process_and_front_end() {
    let dir = tempdir().unwrap();
    let _ = build_sd_fixture_ms(
        dir.path(),
        "input.ms",
        &[(1, 0.0, 2.0, 6.0), (2, 1.0, 4.0, 8.0)],
    );

    let values = BTreeMap::from([
        ("infile".into(), ParameterValue::String("input.ms".into())),
        (
            "datacolumn".into(),
            ParameterValue::String("float_data".into()),
        ),
        ("antenna".into(), ParameterValue::String("ANT0".into())),
        ("timebin".into(), ParameterValue::String("all".into())),
        ("timespan".into(), ParameterValue::String("scan".into())),
        ("outfile".into(), ParameterValue::String("tavg.ms".into())),
    ]);
    let (reply, _) = run_task_in_process(
        "sdtimeaverage",
        values,
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(matches!(
        reply,
        TaskReply::Succeeded {
            value: CasaValue::None,
            ..
        }
    ));
    let tavg = MeasurementSet::open(dir.path().join("tavg.ms")).unwrap();
    assert_eq!(tavg.row_count(), 1);
    let col = tavg.main_table().column_accessor("FLOAT_DATA").unwrap();
    let cell = col.array_cells_owned(&[0]).unwrap().remove(0).unwrap();
    let ArrayValue::Float32(arr) = cell else {
        panic!("expected Float32 FLOAT_DATA");
    };
    assert!((arr[[0, 0]] - 3.0).abs() < 1e-5);
    assert!((arr[[1, 0]] - 7.0).abs() < 1e-5);

    let pol_values = BTreeMap::from([
        ("infile".into(), ParameterValue::String("tavg.ms".into())),
        (
            "datacolumn".into(),
            ParameterValue::String("float_data".into()),
        ),
        ("polaverage".into(), ParameterValue::String("stokes".into())),
        ("outfile".into(), ParameterValue::String("pavg.ms".into())),
    ]);
    let (pol_reply, _) = run_task_in_process(
        "sdpolaverage",
        pol_values,
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(matches!(
        pol_reply,
        TaskReply::Succeeded {
            value: CasaValue::None,
            ..
        }
    ));
    let pavg = MeasurementSet::open(dir.path().join("pavg.ms")).unwrap();
    assert_eq!(pavg.row_count(), 1);
    let pavg_pol_id = pavg.data_description().unwrap().polarization_id(0).unwrap() as usize;
    assert_eq!(
        pavg.polarization().unwrap().corr_type(pavg_pol_id).unwrap(),
        vec![1]
    );
    let pavg_col = pavg.main_table().column_accessor("FLOAT_DATA").unwrap();
    let pavg_cell = pavg_col.array_cells_owned(&[0]).unwrap().remove(0).unwrap();
    let ArrayValue::Float32(pavg_arr) = pavg_cell else {
        panic!("expected Float32 FLOAT_DATA");
    };
    assert_eq!(pavg_arr.shape(), &[1, 4]);
    assert!((pavg_arr[[0, 0]] - 5.0).abs() < 1e-5);
    let hist = pavg.subtable(SubtableId::History).unwrap();
    assert!(hist.row_count() > 0);

    assert_eq!(
        sdtimeaverage_front_end()
            .dispatch(&[OsString::from("--help")])
            .code,
        0
    );
    assert_eq!(
        sdpolaverage_front_end()
            .dispatch(&[OsString::from("--help")])
            .code,
        0
    );
}

#[test]
fn sdfixscan_basket_weaving_and_defaults() {
    let dir = tempdir().unwrap();
    write_fits_2d(&dir.path().join("scan_x.fits"), 16, 16, |ix, iy| {
        let dx = ix as f32 - 8.0;
        let dy = iy as f32 - 8.0;
        (-(dx * dx + dy * dy) / 8.0).exp() + 0.1 * (iy as f32 - 8.0)
    });
    write_fits_2d(&dir.path().join("scan_y.fits"), 16, 16, |ix, iy| {
        let dx = ix as f32 - 8.0;
        let dy = iy as f32 - 8.0;
        (-(dx * dx + dy * dy) / 8.0).exp() + 0.1 * (ix as f32 - 8.0)
    });

    let bw_values = BTreeMap::from([
        (
            "infiles".into(),
            ParameterValue::Array(vec![
                ParameterValue::String("scan_x.fits".into()),
                ParameterValue::String("scan_y.fits".into()),
            ]),
        ),
        ("mode".into(), ParameterValue::String("fft_mask".into())),
        (
            "direction".into(),
            ParameterValue::Array(vec![
                ParameterValue::Float(0.0),
                ParameterValue::Float(90.0),
            ]),
        ),
        ("maskwidth".into(), ParameterValue::Float(10.0)),
    ]);
    let (bw_reply, _) = run_task_in_process(
        "sdfixscan",
        bw_values,
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(
        matches!(
            bw_reply,
            TaskReply::Succeeded {
                value: CasaValue::None,
                ..
            }
        ),
        "unexpected bw reply: {bw_reply:?}"
    );
    assert!(dir.path().join("sdfixscan.out.im").is_dir());

    let (defaults_reply, _) = run_task_in_process(
        "sdfixscan",
        BTreeMap::new(),
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    match defaults_reply {
        TaskReply::Failed { message, .. } => {
            assert!(
                message.contains("infiles should be a list of input images for Basket-Weaving."),
                "{message}"
            );
        }
        other => panic!("expected defaults failure, got {other:?}"),
    }
}

#[test]
fn sdfixscan_pressed_out_overwrite_and_front_end() {
    let dir = tempdir().unwrap();
    write_fits_2d(&dir.path().join("scan_x.fits"), 16, 16, |ix, iy| {
        let dx = ix as f32 - 8.0;
        let dy = iy as f32 - 8.0;
        (-(dx * dx + dy * dy) / 8.0).exp() + 0.1 * (iy as f32 - 8.0)
    });

    let po_values = BTreeMap::from([
        (
            "infiles".into(),
            ParameterValue::String("scan_x.fits".into()),
        ),
        ("mode".into(), ParameterValue::String("model".into())),
        ("numpoly".into(), ParameterValue::Integer(0)),
        ("beamsize".into(), ParameterValue::Float(10.0)),
        (
            "smoothsize".into(),
            ParameterValue::String("20arcsec".into()),
        ),
        ("direction".into(), ParameterValue::Float(0.0)),
        (
            "outfile".into(),
            ParameterValue::String("pressed.im".into()),
        ),
        ("overwrite".into(), ParameterValue::Bool(false)),
    ]);
    let (po_reply, _) = run_task_in_process(
        "sdfixscan",
        po_values.clone(),
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(
        matches!(
            po_reply,
            TaskReply::Succeeded {
                value: CasaValue::None,
                ..
            }
        ),
        "unexpected po reply: {po_reply:?}"
    );
    assert!(dir.path().join("pressed.im").is_dir());

    let (overwrite_refusal, _) = run_task_in_process(
        "sdfixscan",
        po_values,
        &BTreeMap::new(),
        &BTreeMap::new(),
        dir.path(),
        &NativeTaskOptions::default(),
    );
    assert!(matches!(overwrite_refusal, TaskReply::Failed { .. }));

    assert_eq!(
        sdfixscan_front_end()
            .dispatch(&[OsString::from("--help")])
            .code,
        0
    );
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
