// SPDX-License-Identifier: LGPL-3.0-or-later

#[path = "../../../libs/casa/casa-calibration/tests/common/mod.rs"]
mod common;

#[cfg(feature = "slow-tests")]
use std::fs;
use std::path::{Path, PathBuf};
#[cfg(feature = "slow-tests")]
use std::process::Command;

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MsSelection;
use casa_plot_data::calibration::plots::{
    CalibrationPlotPreset, CalibrationPlotRequest, build_calibration_plot_payload,
};
use casa_plot_data::msexplore::{MsAxis, MsPlotPayload};
use casa_tables::{ColumnSchema, Table, TableInfo, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

#[test]
fn gain_phase_plot_builds_time_scatter_from_caltable() {
    let dir = tempdir().expect("tempdir");
    let table_path = common::create_minimal_complex_caltable(&dir.path().join("phase.gcal"));

    let payload = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: None,
            calibration_table_path: Some(table_path),
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::GainPhaseVsTime,
    )
    .expect("build gain-phase payload");

    let MsPlotPayload::Scatter(scatter) = payload else {
        panic!("expected scatter payload");
    };
    assert_eq!(scatter.x_axis, MsAxis::Time);
    assert_eq!(scatter.y_axis, MsAxis::Phase);
    assert!(!scatter.series.is_empty());
    assert_eq!(scatter.series[0].points.len(), 1);
}

#[test]
fn corrected_frequency_plot_uses_corrected_data_column() {
    let dir = tempdir().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), true);

    let payload = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: Some(ms_path),
            calibration_table_path: None,
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::CorrectedAmplitudeVsFrequency,
    )
    .expect("build corrected-data payload");

    let MsPlotPayload::Scatter(scatter) = payload else {
        panic!("expected scatter payload");
    };
    assert_eq!(scatter.x_axis, MsAxis::Frequency);
    assert_eq!(scatter.y_axis, MsAxis::Amplitude);
    assert!(!scatter.series.is_empty());
}

#[test]
fn corrected_plot_requires_corrected_data_column() {
    let dir = tempdir().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);

    let error = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: Some(ms_path),
            calibration_table_path: None,
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::CorrectedAmplitudeVsTime,
    )
    .expect_err("missing corrected data should fail");

    assert!(
        error
            .to_string()
            .contains("does not contain CORRECTED_DATA")
    );
}

#[test]
fn bandpass_frequency_plot_reads_channelized_cparam() {
    let dir = tempdir().expect("tempdir");
    let table_path = create_bandpass_fixture_caltable(&dir.path().join("test.bcal"));

    let payload = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: None,
            calibration_table_path: Some(table_path),
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::BandpassAmplitudeVsFrequency,
    )
    .expect("build bandpass payload");

    let MsPlotPayload::Scatter(scatter) = payload else {
        panic!("expected scatter payload");
    };
    assert_eq!(scatter.x_axis, MsAxis::Frequency);
    assert_eq!(scatter.y_axis, MsAxis::Amplitude);
    assert_eq!(scatter.series.len(), 4);
    assert_eq!(scatter.series[0].points.len(), 3);
}

#[cfg(feature = "slow-tests")]
#[test]
fn casa_generated_gain_and_bandpass_tables_build_plot_payloads() {
    let dir = tempdir().expect("tempdir");
    let (phase_gcal, _t_gcal, bandpass) = match generate_casa_exemplars(dir.path()) {
        Ok(paths) => paths,
        Err(reason) => {
            eprintln!("{reason}");
            return;
        }
    };

    let gain_payload = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: None,
            calibration_table_path: Some(phase_gcal),
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::GainPhaseVsTime,
    )
    .expect("build CASA gain plot");
    let bandpass_payload = build_calibration_plot_payload(
        &CalibrationPlotRequest {
            measurement_set_path: None,
            calibration_table_path: Some(bandpass),
            selection: MsSelection::default(),
        },
        CalibrationPlotPreset::BandpassAmplitudeVsFrequency,
    )
    .expect("build CASA bandpass plot");

    let MsPlotPayload::Scatter(gain) = gain_payload else {
        panic!("expected scatter payload");
    };
    let MsPlotPayload::Scatter(bp) = bandpass_payload else {
        panic!("expected scatter payload");
    };
    assert_eq!(gain.y_axis, MsAxis::Phase);
    assert_eq!(bp.x_axis, MsAxis::Frequency);
    assert!(!gain.series.is_empty());
    assert!(!bp.series.is_empty());
}

fn create_bandpass_fixture_caltable(root: &Path) -> PathBuf {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("TIME", casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar("FIELD_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("SPECTRAL_WINDOW_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA1", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA2", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("INTERVAL", casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar("SCAN_NUMBER", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("OBSERVATION_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("ARRAY_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("TIME_EXTRA_PREC", casa_core::PrimitiveType::Float64),
        ColumnSchema::array_variable("CPARAM", casa_core::PrimitiveType::Complex32, Some(2)),
        ColumnSchema::array_variable("FLAG", casa_core::PrimitiveType::Bool, Some(2)),
    ])
    .expect("valid schema");
    let mut table = Table::with_schema(schema);
    table.set_info(TableInfo {
        table_type: "Calibration".to_string(),
        sub_type: "B Jones".to_string(),
        readme: Vec::new(),
    });
    for (key, value) in [
        ("ParType", "Complex"),
        ("VisCal", "B Jones"),
        ("MSName", "synthetic.ms"),
        ("PolBasis", "unknown"),
        ("CASA_Version", "test"),
    ] {
        table
            .keywords_mut()
            .upsert(key, Value::Scalar(ScalarValue::String(value.to_string())));
    }
    for name in [
        "OBSERVATION",
        "ANTENNA",
        "FIELD",
        "SPECTRAL_WINDOW",
        "HISTORY",
    ] {
        table
            .keywords_mut()
            .upsert(name, Value::table_ref(format!("././{name}")));
    }
    for antenna in [0, 1] {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(10.0))),
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(antenna))),
                RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(-1))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(60.0))),
                RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("TIME_EXTRA_PREC", Value::Scalar(ScalarValue::Float64(0.0))),
                RecordField::new(
                    "CPARAM",
                    Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(
                            IxDyn(&[2, 3]).f(),
                            vec![
                                Complex32 { re: 1.0, im: 0.0 },
                                Complex32 { re: 0.8, im: 0.1 },
                                Complex32 { re: 0.9, im: -0.1 },
                                Complex32 { re: 1.0, im: 0.0 },
                                Complex32 { re: 0.85, im: 0.05 },
                                Complex32 {
                                    re: 0.95,
                                    im: -0.05,
                                },
                            ],
                        )
                        .expect("shape"),
                    )),
                ),
                RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(
                            IxDyn(&[2, 3]).f(),
                            vec![false, false, false, false, false, false],
                        )
                        .expect("shape"),
                    )),
                ),
            ]))
            .expect("row insert");
    }
    table
        .save(TableOptions::new(root))
        .expect("save bandpass table");

    save_empty_subtable(&root.join("OBSERVATION"));
    save_empty_subtable(&root.join("ANTENNA"));
    save_field_subtable(&root.join("FIELD"));
    save_spectral_window_subtable(&root.join("SPECTRAL_WINDOW"));
    save_empty_subtable(&root.join("HISTORY"));
    root.to_path_buf()
}

fn save_empty_subtable(path: &Path) {
    Table::with_schema(TableSchema::new(vec![]).expect("empty schema"))
        .save(TableOptions::new(path))
        .expect("save empty subtable");
}

fn save_field_subtable(path: &Path) {
    let schema = TableSchema::new(vec![ColumnSchema::scalar(
        "NAME",
        casa_core::PrimitiveType::String,
    )])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "NAME",
            Value::Scalar(ScalarValue::String("field0".to_string())),
        )]))
        .expect("row");
    table.save(TableOptions::new(path)).expect("save field");
}

fn save_spectral_window_subtable(path: &Path) {
    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("CHAN_FREQ", casa_core::PrimitiveType::Float64, Some(1)),
        ColumnSchema::scalar("NUM_CHAN", casa_core::PrimitiveType::Int32),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[3]).f(), vec![1.0e9, 1.1e9, 1.2e9])
                        .expect("shape"),
                )),
            ),
            RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(3))),
        ]))
        .expect("row");
    table.save(TableOptions::new(path)).expect("save spw");
}

#[cfg(feature = "slow-tests")]
fn generate_casa_exemplars(output_dir: &Path) -> Result<(PathBuf, PathBuf, PathBuf), String> {
    let Some(python) = casa_test_support::discover_casa_python() else {
        return Err("CASA calibration exemplars skipped: no CASA-capable python found via CASA_RS_CASA_PYTHON, CASA_PYTHON, python3, or python".into());
    };
    let Some(source_ms) = casa_test_support::casatestdata_path("measurementset/vla/ngc5921.ms")
        .filter(|path| path.exists())
    else {
        return Err("CASA calibration exemplars skipped: missing ngc5921.ms under CASA_RS_TESTDATA_ROOT or ../casatestdata".into());
    };
    let ms_path = output_dir.join("ngc5921.ms");
    copy_measurement_set(&source_ms, &ms_path)?;
    let script = r#"
import os
from casatasks import bandpass, gaincal

vis = os.environ["CASA_RS_CAL_MS"]
out = os.environ["CASA_RS_CAL_OUT"]
phase = os.path.join(out, "phase.gcal")
tsolve = os.path.join(out, "t.gcal")
bp = os.path.join(out, "b.bcal")

gaincal(
    vis=vis,
    caltable=phase,
    field="0",
    spw="0",
    solint="inf",
    refant="VA15",
    calmode="p",
    minsnr=0.0,
)
gaincal(
    vis=vis,
    caltable=tsolve,
    field="0",
    spw="0",
    solint="inf",
    refant="VA15",
    calmode="p",
    gaintype="T",
    minsnr=0.0,
)
bandpass(
    vis=vis,
    caltable=bp,
    field="0",
    spw="0",
    solint="inf",
    refant="VA15",
    bandtype="B",
    gaintable=[phase],
    minsnr=0.0,
)
"#;
    let output = Command::new(&python.program)
        .current_dir(output_dir)
        .env("CASA_RS_CAL_MS", &ms_path)
        .env("CASA_RS_CAL_OUT", output_dir)
        .arg("-c")
        .arg(script)
        .output()
        .map_err(|error| format!("spawn {}: {error}", python.program.display()))?;
    if !output.status.success() {
        return Err(format!(
            "CASA exemplar generation failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok((
        output_dir.join("phase.gcal"),
        output_dir.join("t.gcal"),
        output_dir.join("b.bcal"),
    ))
}

#[cfg(feature = "slow-tests")]
fn copy_measurement_set(source: &Path, destination: &Path) -> Result<(), String> {
    if source.is_dir() {
        fs::create_dir_all(destination).map_err(|error| {
            format!(
                "create destination directory {}: {error}",
                destination.display()
            )
        })?;
        for entry in fs::read_dir(source).map_err(|error| {
            format!(
                "read MeasurementSet directory {}: {error}",
                source.display()
            )
        })? {
            let entry = entry.map_err(|error| format!("read directory entry: {error}"))?;
            copy_measurement_set(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }
    fs::copy(source, destination).map_err(|error| {
        format!(
            "copy MeasurementSet file {} -> {}: {error}",
            source.display(),
            destination.display()
        )
    })?;
    Ok(())
}
