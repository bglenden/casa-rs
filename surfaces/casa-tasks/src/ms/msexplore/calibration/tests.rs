// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit and integration tests for PlotMS calibration table axes and colorization.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_contracts::{ParameterValue, TaskFailureKind, TaskReply};
use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_tables::{ColumnSchema, Table, TableInfo, TableOptions, TableSchema};
use ndarray::{Array1, Array2};

use super::axis::baseline_index;
use super::{Axis, default_axes, legacy, samples::axis_supports_subtype};
use crate::{NativeTaskOptions, run_task_in_process};

fn scalar(name: &str, value: ScalarValue) -> RecordField {
    RecordField::new(name, Value::Scalar(value))
}

fn array(name: &str, value: ArrayValue) -> RecordField {
    RecordField::new(name, Value::Array(value))
}

struct CalRow {
    time: f64,
    scan: i32,
    field: i32,
    ant1: i32,
    ant2: i32,
    values: [f32; 2],
}

fn write_caltable(
    dir: &Path,
    name: &str,
    subtype: &str,
    real_params: bool,
    n_ants: usize,
    rows: &[CalRow],
) -> PathBuf {
    let path = dir.join(name);
    let mut main_cols = vec![
        ColumnSchema::scalar("TIME", PrimitiveType::Float64),
        ColumnSchema::scalar("INTERVAL", PrimitiveType::Float64),
        ColumnSchema::scalar("SCAN_NUMBER", PrimitiveType::Int32),
        ColumnSchema::scalar("FIELD_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("SPECTRAL_WINDOW_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA1", PrimitiveType::Int32),
        ColumnSchema::scalar("ANTENNA2", PrimitiveType::Int32),
        ColumnSchema::scalar("FEED1", PrimitiveType::Int32),
        ColumnSchema::scalar("OBSERVATION_ID", PrimitiveType::Int32),
        ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
        ColumnSchema::array_variable("SNR", PrimitiveType::Float32, Some(2)),
    ];
    if real_params {
        main_cols.push(ColumnSchema::array_variable(
            "FPARAM",
            PrimitiveType::Float32,
            Some(2),
        ));
    } else {
        main_cols.push(ColumnSchema::array_variable(
            "CPARAM",
            PrimitiveType::Complex32,
            Some(2),
        ));
    }

    let mut main = Table::with_schema(TableSchema::new(main_cols).expect("main schema"));
    main.set_info(TableInfo {
        table_type: "Calibration".into(),
        sub_type: subtype.into(),
        ..TableInfo::default()
    });
    main.keywords_mut()
        .push(scalar("VisCal", ScalarValue::String(subtype.to_owned())));

    for row in rows {
        let mut fields = vec![
            scalar("TIME", ScalarValue::Float64(row.time)),
            scalar("INTERVAL", ScalarValue::Float64(10.0)),
            scalar("SCAN_NUMBER", ScalarValue::Int32(row.scan)),
            scalar("FIELD_ID", ScalarValue::Int32(row.field)),
            scalar("SPECTRAL_WINDOW_ID", ScalarValue::Int32(0)),
            scalar("ANTENNA1", ScalarValue::Int32(row.ant1)),
            scalar("ANTENNA2", ScalarValue::Int32(row.ant2)),
            scalar("FEED1", ScalarValue::Int32(0)),
            scalar("OBSERVATION_ID", ScalarValue::Int32(0)),
            array(
                "FLAG",
                ArrayValue::Bool(Array2::from_elem((2, 1), false).into_dyn()),
            ),
            array(
                "SNR",
                ArrayValue::Float32(Array2::from_elem((2, 1), 10.0_f32).into_dyn()),
            ),
        ];
        if real_params {
            let params = Array2::from_shape_vec((2, 1), row.values.to_vec()).unwrap();
            fields.push(array("FPARAM", ArrayValue::Float32(params.into_dyn())));
        } else {
            let params = Array2::from_shape_vec(
                (2, 1),
                row.values
                    .iter()
                    .map(|&v| Complex32::new(v, 0.25 * v))
                    .collect(),
            )
            .unwrap();
            fields.push(array("CPARAM", ArrayValue::Complex32(params.into_dyn())));
        }
        main.add_row(RecordValue::new(fields)).expect("add row");
    }

    let ant_path = path.join("ANTENNA");
    let field_path = path.join("FIELD");
    let spw_path = path.join("SPECTRAL_WINDOW");
    let obs_path = path.join("OBSERVATION");
    for (key, sub) in [
        ("ANTENNA", "ANTENNA"),
        ("FIELD", "FIELD"),
        ("SPECTRAL_WINDOW", "SPECTRAL_WINDOW"),
        ("OBSERVATION", "OBSERVATION"),
    ] {
        main.keywords_mut()
            .push(RecordField::new(key, Value::TableRef(sub.into())));
    }
    main.save(TableOptions::new(&path)).expect("save main");

    let mut ant = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("STATION", PrimitiveType::String),
            ColumnSchema::array_variable("POSITION", PrimitiveType::Float64, Some(1)),
        ])
        .unwrap(),
    );
    for idx in 0..n_ants {
        ant.add_row(RecordValue::new(vec![
            scalar("NAME", ScalarValue::String(format!("ea{:02}", idx + 1))),
            scalar("STATION", ScalarValue::String(format!("W{idx}"))),
            array(
                "POSITION",
                ArrayValue::Float64(
                    Array1::from_vec(vec![idx as f64 * 100.0, 0.0, 0.0]).into_dyn(),
                ),
            ),
        ]))
        .unwrap();
    }
    ant.save(TableOptions::new(&ant_path)).expect("save ant");

    let mut field = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("CODE", PrimitiveType::String),
            ColumnSchema::scalar("FLAG_ROW", PrimitiveType::Bool),
        ])
        .unwrap(),
    );
    field
        .add_row(RecordValue::new(vec![
            scalar("NAME", ScalarValue::String("J1331+3030".into())),
            scalar("CODE", ScalarValue::String("K".into())),
            scalar("FLAG_ROW", ScalarValue::Bool(false)),
        ]))
        .unwrap();
    field
        .save(TableOptions::new(&field_path))
        .expect("save field");

    let mut spw = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("REF_FREQUENCY", PrimitiveType::Float64),
            ColumnSchema::scalar("TOTAL_BANDWIDTH", PrimitiveType::Float64),
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("CHAN_WIDTH", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("FLAG_ROW", PrimitiveType::Bool),
        ])
        .unwrap(),
    );
    spw.add_row(RecordValue::new(vec![
        scalar("NAME", ScalarValue::String("SPW0".into())),
        scalar("REF_FREQUENCY", ScalarValue::Float64(4.599e9)),
        scalar("TOTAL_BANDWIDTH", ScalarValue::Float64(128e6)),
        array(
            "CHAN_FREQ",
            ArrayValue::Float64(Array1::from_vec(vec![4.599e9]).into_dyn()),
        ),
        array(
            "CHAN_WIDTH",
            ArrayValue::Float64(Array1::from_vec(vec![2e6]).into_dyn()),
        ),
        scalar("FLAG_ROW", ScalarValue::Bool(false)),
    ]))
    .unwrap();
    spw.save(TableOptions::new(&spw_path)).expect("save spw");

    let mut obs = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("TELESCOPE_NAME", PrimitiveType::String),
            ColumnSchema::scalar("OBSERVER", PrimitiveType::String),
            ColumnSchema::scalar("PROJECT", PrimitiveType::String),
        ])
        .unwrap(),
    );
    obs.add_row(RecordValue::new(vec![
        scalar("TELESCOPE_NAME", ScalarValue::String("EVLA".into())),
        scalar("OBSERVER", ScalarValue::String("test".into())),
        scalar("PROJECT", ScalarValue::String("vla_3c391".into())),
    ]))
    .unwrap();
    obs.save(TableOptions::new(&obs_path)).expect("save obs");

    path
}

fn run_plotms(
    workspace: &Path,
    params: BTreeMap<String, ParameterValue>,
    payload: Option<PathBuf>,
) -> (TaskReply, serde_json::Value) {
    if let Some(path) = &payload {
        std::fs::File::create(path).expect("create payload file");
    }
    let options = NativeTaskOptions {
        plot_payload: payload,
        ..NativeTaskOptions::default()
    };
    let (reply, _) = run_task_in_process(
        "plotms",
        params,
        &BTreeMap::new(),
        &BTreeMap::new(),
        workspace,
        &options,
    );
    let report = match &reply {
        TaskReply::Succeeded { result, .. } => result.clone(),
        TaskReply::Failed { .. } => serde_json::Value::Null,
    };
    (reply, report)
}

#[test]
fn delay_axis_supports_all_k_delay_subtypes_and_fringe() {
    for subtype in [
        "K Jones",
        "Kcross Jones",
        "KMBD Jones",
        "K WVR",
        "Fringe Jones",
    ] {
        assert!(
            axis_supports_subtype(Axis::Delay, subtype, true),
            "{subtype} should support delay with FPARAM"
        );
    }
    assert!(!axis_supports_subtype(Axis::Delay, "KAntPos Jones", true));
    assert!(!axis_supports_subtype(Axis::Delay, "G Jones", true));
    assert!(!axis_supports_subtype(Axis::Delay, "Kcross Jones", false));
    assert!(axis_supports_subtype(
        Axis::AntennaPosition,
        "KAntPos Jones",
        true
    ));
    assert_eq!(
        default_axes("Kcross Jones"),
        [Axis::Antenna1, Axis::Amplitude]
    );
    assert_eq!(
        default_axes("KMBD Jones"),
        [Axis::Antenna1, Axis::Amplitude]
    );
}

#[test]
fn baseline_axis_parses_labels_and_matches_casa_calcache_formula() {
    assert_eq!(Axis::parse("baseline"), Ok(Axis::Baseline));
    assert_eq!(Axis::parse("Baseline"), Ok(Axis::Baseline));
    assert_eq!(Axis::Baseline.label(), "Baseline");
    assert_eq!(Axis::Baseline.unit(), "");
    assert!(legacy::check_spline_axes([Axis::Baseline]).is_err());

    // Antenna-based caltables with ANTENNA2 == -1 (e.g. K Jones, KAntPos, B TSYS):
    for ant in 0..5 {
        assert_eq!(baseline_index([ant, -1], 5, false, true), ant);
    }

    // Antenna-based caltables with reference antenna ANTENNA2 == 2 (n_ants == 5):
    assert_eq!(
        [0, 1, 2, 3, 4].map(|a1| baseline_index([a1, 2], 5, false, false)),
        [2, 7, 11, 14, 16]
    );

    // Baseline-based Mueller table (n_ants == 5):
    assert_eq!(
        [
            [0, 0],
            [0, 1],
            [0, 4],
            [1, 1],
            [1, 2],
            [2, 2],
            [2, 4],
            [3, 3],
            [3, 4],
            [4, 4]
        ]
        .map(|pair| baseline_index(pair, 5, false, false)),
        [0, 1, 4, 6, 7, 11, 13, 15, 16, 18]
    );

    // Baseline averaging collapses every baseline to 0:
    assert_eq!(baseline_index([-1, -1], 5, true, true), 0);
    assert_eq!(baseline_index([3, 4], 5, true, false), 0);

    // Mixed chunk where not all ANTENNA2 == -1 clamps negative IDs to n_ants:
    assert_eq!(baseline_index([0, -1], 5, false, false), 5);
}

#[test]
fn k0_delay_table_supports_coloraxis_baseline_and_numeric_layer_order() {
    let dir = tempfile::tempdir().unwrap();
    let rows: Vec<CalRow> = (0..12)
        .map(|ant| CalRow {
            time: 5_084_545_960.0,
            scan: 1,
            field: 0,
            ant1: ant,
            ant2: -1,
            values: [ant as f32 * 0.5 - 2.0, ant as f32 * 0.5 - 1.5],
        })
        .collect();
    let table = write_caltable(dir.path(), "3c391_test.K0", "K Jones", true, 12, &rows);
    let payload = dir.path().join("payload.bin");

    let (reply, report) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("antenna1".into())),
            ("yaxis".into(), ParameterValue::String("delay".into())),
            (
                "coloraxis".into(),
                ParameterValue::String("baseline".into()),
            ),
            ("showgui".into(), ParameterValue::Bool(false)),
            ("overwrite".into(), ParameterValue::Bool(true)),
        ]),
        Some(payload),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let layers = report["plots"][0]["document"]["layers"]
        .as_array()
        .expect("plot layers");
    let labels: Vec<&str> = layers
        .iter()
        .map(|layer| layer["title"].as_str().unwrap())
        .collect();
    let groups: Vec<&str> = layers
        .iter()
        .map(|layer| layer["color_group"].as_str().unwrap())
        .collect();
    let expected: Vec<String> = (0..12).map(|ant| format!("Baseline {ant}")).collect();
    assert_eq!(labels, expected);
    assert_eq!(groups, expected);
    assert!(
        layers
            .iter()
            .all(|layer| layer["source_sample_count"].as_u64() == Some(2))
    );

    // Verify xaxis='baseline' text export on the same K0 table:
    let txt = dir.path().join("k0_baseline.txt");
    let (reply, _) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("baseline".into())),
            ("yaxis".into(), ParameterValue::String("delay".into())),
            (
                "plotfile".into(),
                ParameterValue::String(txt.display().to_string()),
            ),
            ("expformat".into(), ParameterValue::String("txt".into())),
            ("showgui".into(), ParameterValue::Bool(false)),
            ("overwrite".into(), ParameterValue::Bool(true)),
        ]),
        None,
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let content = std::fs::read_to_string(&txt).unwrap();
    assert!(content.contains("# Baseline Delay"));
    let xs: Vec<i32> = content
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.split_whitespace().next().unwrap().parse().unwrap())
        .collect();
    let expected_xs: Vec<i32> = (0..12).flat_map(|ant| [ant, ant]).collect();
    assert_eq!(xs, expected_xs);
}

#[test]
fn g_refant_mueller_and_averaging_coloraxis_baseline_match_casa() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Antenna-based G Jones with refant ANTENNA2 = 2 across 5 antennas:
    let g_rows: Vec<CalRow> = (0..5)
        .map(|ant| CalRow {
            time: 5_084_545_960.0,
            scan: 1,
            field: 0,
            ant1: ant,
            ant2: 2,
            values: [1.0 + ant as f32 * 0.1, 1.0 + ant as f32 * 0.1],
        })
        .collect();
    let g_table = write_caltable(dir.path(), "gain.G", "G Jones", false, 5, &g_rows);
    let (reply, report) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(g_table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("time".into())),
            ("yaxis".into(), ParameterValue::String("amp".into())),
            (
                "coloraxis".into(),
                ParameterValue::String("baseline".into()),
            ),
            ("showgui".into(), ParameterValue::Bool(false)),
        ]),
        Some(dir.path().join("g_payload.bin")),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let g_labels: Vec<&str> = report["plots"][0]["document"]["layers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|layer| layer["color_group"].as_str().unwrap())
        .collect();
    assert_eq!(
        g_labels,
        vec![
            "Baseline 2",
            "Baseline 7",
            "Baseline 11",
            "Baseline 14",
            "Baseline 16",
        ]
    );

    // 2. avgbaseline=True collapses all baselines to Baseline 0:
    let (reply, report) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(g_table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("time".into())),
            ("yaxis".into(), ParameterValue::String("amp".into())),
            ("averagedata".into(), ParameterValue::Bool(true)),
            ("avgbaseline".into(), ParameterValue::Bool(true)),
            (
                "coloraxis".into(),
                ParameterValue::String("baseline".into()),
            ),
            ("showgui".into(), ParameterValue::Bool(false)),
        ]),
        Some(dir.path().join("avgbl_payload.bin")),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let avgbl_labels: Vec<&str> = report["plots"][0]["document"]["layers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|layer| layer["color_group"].as_str().unwrap())
        .collect();
    assert_eq!(avgbl_labels, vec!["Baseline 0"]);

    // 3. avgantenna=True produces per-antenna baseline indices 0..5:
    let (reply, report) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(g_table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("time".into())),
            ("yaxis".into(), ParameterValue::String("amp".into())),
            ("averagedata".into(), ParameterValue::Bool(true)),
            ("avgantenna".into(), ParameterValue::Bool(true)),
            (
                "coloraxis".into(),
                ParameterValue::String("baseline".into()),
            ),
            ("showgui".into(), ParameterValue::Bool(false)),
        ]),
        Some(dir.path().join("avgant_payload.bin")),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let avgant_labels: Vec<&str> = report["plots"][0]["document"]["layers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|layer| layer["color_group"].as_str().unwrap())
        .collect();
    assert_eq!(
        avgant_labels,
        vec![
            "Baseline 0",
            "Baseline 1",
            "Baseline 2",
            "Baseline 3",
            "Baseline 4",
        ]
    );

    // 4. Baseline-based M Mueller table:
    let m_rows: Vec<CalRow> = [(0, 1), (0, 2), (1, 2), (2, 3), (3, 4)]
        .into_iter()
        .enumerate()
        .map(|(i, (ant1, ant2))| CalRow {
            time: 5_084_545_960.0,
            scan: 1,
            field: 0,
            ant1,
            ant2,
            values: [1.5 + i as f32 * 0.1, 1.5 + i as f32 * 0.1],
        })
        .collect();
    let m_table = write_caltable(dir.path(), "blcal.M", "M Mueller", false, 5, &m_rows);
    let (reply, report) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(m_table.display().to_string()),
            ),
            ("xaxis".into(), ParameterValue::String("time".into())),
            ("yaxis".into(), ParameterValue::String("amp".into())),
            (
                "coloraxis".into(),
                ParameterValue::String("baseline".into()),
            ),
            ("showgui".into(), ParameterValue::Bool(false)),
        ]),
        Some(dir.path().join("m_payload.bin")),
    );
    assert!(matches!(reply, TaskReply::Succeeded { .. }), "{reply:?}");
    let m_labels: Vec<&str> = report["plots"][0]["document"]["layers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|layer| layer["color_group"].as_str().unwrap())
        .collect();
    assert_eq!(
        m_labels,
        vec![
            "Baseline 1",
            "Baseline 2",
            "Baseline 7",
            "Baseline 12",
            "Baseline 16",
        ]
    );

    // 5. Unknown coloraxis is still refused cleanly with validation error before writing output:
    let bad_txt = dir.path().join("should_not_exist.txt");
    let (reply, _) = run_plotms(
        dir.path(),
        BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(g_table.display().to_string()),
            ),
            ("coloraxis".into(), ParameterValue::String("bogus".into())),
            (
                "plotfile".into(),
                ParameterValue::String(bad_txt.display().to_string()),
            ),
            ("expformat".into(), ParameterValue::String("txt".into())),
            ("showgui".into(), ParameterValue::Bool(false)),
        ]),
        None,
    );
    assert!(matches!(
        reply,
        TaskReply::Failed {
            kind: TaskFailureKind::Validation,
            ..
        }
    ));
    assert!(!bad_txt.exists());
}
