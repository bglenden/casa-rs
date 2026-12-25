// SPDX-License-Identifier: LGPL-3.0-or-later
//! Relational ASDM merge, deduplication, cycle, polymorphic, and unbacked-table
//! integration tests (#2765).

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::observation_io::creation::Destination;
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn};

use super::{edited, floats, int, plan_of, text};

pub(super) fn bool_v(v: bool) -> Value {
    Value::Scalar(ScalarValue::Bool(v))
}

pub(super) fn float64(v: f64) -> Value {
    Value::Scalar(ScalarValue::Float64(v))
}

pub(super) fn str_arr(values: &[&str]) -> Value {
    let owned: Vec<String> = values.iter().map(|s| (*s).to_owned()).collect();
    Value::Array(ArrayValue::String(
        ArrayD::from_shape_vec(IxDyn(&[owned.len()]), owned).unwrap(),
    ))
}

pub(super) fn int_arr(values: &[i32]) -> Value {
    Value::Array(ArrayValue::Int32(
        ArrayD::from_shape_vec(IxDyn(&[values.len()]), values.to_vec()).unwrap(),
    ))
}

pub(super) fn attach_table(
    ms: &mut MeasurementSet,
    name: &str,
    cols: Vec<ColumnSchema>,
    rows: Vec<RecordValue>,
) {
    let mut table = Table::with_schema(TableSchema::new(cols).unwrap());
    for row in rows {
        table.add_row(row).unwrap();
    }
    table
        .save(TableOptions::new(ms.path().unwrap().join(name)))
        .unwrap();
    ms.main_table_mut()
        .keywords_mut()
        .upsert(name, Value::table_ref(format!("././{name}")));
}

pub(super) fn row(fields: Vec<(&str, Value)>) -> RecordValue {
    RecordValue::new(
        fields
            .into_iter()
            .map(|(k, v)| RecordField::new(k, v))
            .collect(),
    )
}

pub(super) fn open_sub(ms_path: &Path, name: &str) -> Table {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let link = ms
        .main_table()
        .keywords()
        .get(name)
        .unwrap_or_else(|| panic!("missing MAIN keyword {name}"))
        .as_table_ref()
        .unwrap();
    assert_eq!(link, format!("././{name}"));
    Table::open(TableOptions::new(casa_tables::add_directory(link, ms_path))).unwrap()
}

pub(super) fn str_col(table: &Table, r: usize, col: &str) -> String {
    match table.row_accessor().row(r).unwrap().get(col) {
        Some(Value::Scalar(ScalarValue::String(s))) => s.clone(),
        other => panic!("{col} row {r}: expected string, got {other:?}"),
    }
}

pub(super) fn i32_col(table: &Table, r: usize, col: &str) -> i32 {
    match table.row_accessor().row(r).unwrap().get(col) {
        Some(Value::Scalar(ScalarValue::Int32(v))) => *v,
        other => panic!("{col} row {r}: expected i32, got {other:?}"),
    }
}

pub(super) fn str_arr_col(table: &Table, r: usize, col: &str) -> Vec<String> {
    match table.row_accessor().row(r).unwrap().get(col) {
        Some(Value::Array(ArrayValue::String(a))) => a.iter().cloned().collect(),
        other => panic!("{col} row {r}: expected string array, got {other:?}"),
    }
}

pub(super) fn i32_arr_col(table: &Table, r: usize, col: &str) -> Vec<i32> {
    match table.row_accessor().row(r).unwrap().get(col) {
        Some(Value::Array(ArrayValue::Int32(a))) => a.iter().copied().collect(),
        other => panic!("{col} row {r}: expected i32 array, got {other:?}"),
    }
}

pub(super) fn record<'a>(parent: &'a RecordValue, name: &str) -> &'a RecordValue {
    let Some(Value::Record(child)) = parent.get(name) else {
        panic!("missing record {name}");
    };
    child
}

pub(super) fn run_merge(inputs: &[&Path], dest: Destination) -> Result<(), String> {
    let plan = plan_of(inputs, dest).map_err(|e| e.to_string())?;
    assert!(
        !plan.losses().iter().any(|l| l.to_string().contains("ASDM")),
        "unexpected ASDM loss: {:?}",
        plan.losses()
    );
    plan.write().map_err(|e| e.to_string())?;
    Ok(())
}

fn populate_core_entities(ms: &mut MeasurementSet, tag_label: &str, freq_hz: f64) {
    attach_table(
        ms,
        "ASDM_STATION",
        vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![
            row(vec![
                ("stationId", text("Station_0")),
                ("name", text(&format!("PAD_{tag_label}_0"))),
            ]),
            row(vec![
                ("stationId", text("Station_1")),
                ("name", text(&format!("PAD_{tag_label}_1"))),
            ]),
        ],
    );
    attach_table(
        ms,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![
            row(vec![
                ("antennaId", text("Antenna_0")),
                ("stationId", text("Station_0")),
                ("name", text(&format!("ANT_{tag_label}_0"))),
            ]),
            row(vec![
                ("antennaId", text("Antenna_1")),
                ("stationId", text("Station_1")),
                ("name", text(&format!("ANT_{tag_label}_1"))),
            ]),
        ],
    );
    attach_table(
        ms,
        "ASDM_SPECTRALWINDOW",
        vec![
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("refFreq", PrimitiveType::Float64),
        ],
        vec![row(vec![
            ("spectralWindowId", text("SpectralWindow_0")),
            ("refFreq", float64(freq_hz)),
        ])],
    );
    attach_table(
        ms,
        "ASDM_POLARIZATION",
        vec![
            ColumnSchema::scalar("polarizationId", PrimitiveType::String),
            ColumnSchema::scalar("numCorr", PrimitiveType::Int32),
        ],
        vec![row(vec![
            ("polarizationId", text("Polarization_0")),
            ("numCorr", int(2)),
        ])],
    );
    attach_table(
        ms,
        "ASDM_DATADESCRIPTION",
        vec![
            ColumnSchema::scalar("dataDescriptionId", PrimitiveType::String),
            ColumnSchema::scalar("polOrHoloId", PrimitiveType::String),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("dataDescriptionId", text("DataDescription_0")),
            ("polOrHoloId", text("Polarization_0")),
            ("spectralWindowId", text("SpectralWindow_0")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_CORRELATORMODE",
        vec![
            ColumnSchema::scalar("correlatorModeId", PrimitiveType::String),
            ColumnSchema::scalar("correlatorName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("correlatorModeId", text("CorrelatorMode_0")),
            ("correlatorName", text(&format!("CORR_{tag_label}"))),
        ])],
    );
    attach_table(
        ms,
        "ASDM_PROCESSOR",
        vec![
            ColumnSchema::scalar("processorId", PrimitiveType::String),
            ColumnSchema::scalar("modeId", PrimitiveType::String),
            ColumnSchema::scalar("processorType", PrimitiveType::String),
        ],
        vec![row(vec![
            ("processorId", text("Processor_0")),
            ("modeId", text("CorrelatorMode_0")),
            ("processorType", text("CORRELATOR")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_SWITCHCYCLE",
        vec![
            ColumnSchema::scalar("switchCycleId", PrimitiveType::String),
            ColumnSchema::scalar("numStep", PrimitiveType::Int32),
        ],
        vec![row(vec![
            ("switchCycleId", text("SwitchCycle_0")),
            ("numStep", int(if tag_label == "A" { 1 } else { 2 })),
        ])],
    );
    attach_table(
        ms,
        "ASDM_SBSUMMARY",
        vec![
            ColumnSchema::scalar("sBSummaryId", PrimitiveType::String),
            ColumnSchema::scalar("frequency", PrimitiveType::Float64),
        ],
        vec![row(vec![
            ("sBSummaryId", text("SBSummary_0")),
            ("frequency", float64(freq_hz)),
        ])],
    );
}

fn populate_obs_tables(ms: &mut MeasurementSet, tag_label: &str, epoch_s: f64) {
    attach_table(
        ms,
        "ASDM_EXECBLOCK",
        vec![
            ColumnSchema::scalar("execBlockId", PrimitiveType::String),
            ColumnSchema::array_variable("antennaId", PrimitiveType::String, Some(1)),
            ColumnSchema::scalar("sBSummaryId", PrimitiveType::String),
            ColumnSchema::scalar("configName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("execBlockId", text("ExecBlock_0")),
            ("antennaId", str_arr(&["Antenna_1", "Antenna_0"])),
            ("sBSummaryId", text("SBSummary_0")),
            ("configName", text(tag_label)),
        ])],
    );
    attach_table(
        ms,
        "ASDM_STATE",
        vec![
            ColumnSchema::scalar("stateId", PrimitiveType::String),
            ColumnSchema::scalar("calDeviceName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("stateId", text("State_0")),
            ("calDeviceName", text(&format!("LOAD_{tag_label}"))),
        ])],
    );
    attach_table(
        ms,
        "ASDM_FIELD",
        vec![
            ColumnSchema::scalar("fieldId", PrimitiveType::String),
            ColumnSchema::scalar("fieldName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("fieldId", text("Field_0")),
            ("fieldName", text(&format!("SRC_{tag_label}"))),
        ])],
    );
    attach_table(
        ms,
        "ASDM_RECEIVER",
        vec![
            ColumnSchema::scalar("receiverId", PrimitiveType::Int32),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("receiverId", int(0)),
            ("spectralWindowId", text("SpectralWindow_0")),
            ("timeInterval", floats(&[epoch_s, 3600.0], vec![2])),
            ("name", text(&format!("RX_{tag_label}"))),
        ])],
    );
    attach_table(
        ms,
        "ASDM_FEED",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("feedId", PrimitiveType::Int32),
            ColumnSchema::array_variable("receiverId", PrimitiveType::Int32, Some(1)),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("spectralWindowId", text("SpectralWindow_0")),
            ("timeInterval", floats(&[epoch_s, 3600.0], vec![2])),
            ("feedId", int(0)),
            ("receiverId", int_arr(&[0])),
        ])],
    );
    attach_table(
        ms,
        "ASDM_CONFIGDESCRIPTION",
        vec![
            ColumnSchema::scalar("configDescriptionId", PrimitiveType::String),
            ColumnSchema::array_variable("antennaId", PrimitiveType::String, Some(1)),
            ColumnSchema::array_variable("dataDescriptionId", PrimitiveType::String, Some(1)),
            ColumnSchema::array_variable("switchCycleId", PrimitiveType::String, Some(1)),
            ColumnSchema::scalar("processorId", PrimitiveType::String),
            ColumnSchema::array_variable("feedId", PrimitiveType::Int32, Some(1)),
        ],
        vec![row(vec![
            ("configDescriptionId", text("ConfigDescription_0")),
            ("antennaId", str_arr(&["Antenna_0", "Antenna_1"])),
            ("dataDescriptionId", str_arr(&["DataDescription_0"])),
            ("switchCycleId", str_arr(&["SwitchCycle_0"])),
            ("processorId", text("Processor_0")),
            ("feedId", int_arr(&[0, 0])),
        ])],
    );
    attach_table(
        ms,
        "ASDM_MAIN",
        vec![
            ColumnSchema::scalar("time", PrimitiveType::Float64),
            ColumnSchema::scalar("configDescriptionId", PrimitiveType::String),
            ColumnSchema::scalar("fieldId", PrimitiveType::String),
            ColumnSchema::scalar("execBlockId", PrimitiveType::String),
            ColumnSchema::array_variable("stateId", PrimitiveType::String, Some(1)),
        ],
        vec![row(vec![
            ("time", float64(epoch_s)),
            ("configDescriptionId", text("ConfigDescription_0")),
            ("fieldId", text("Field_0")),
            ("execBlockId", text("ExecBlock_0")),
            ("stateId", str_arr(&["State_0"])),
        ])],
    );
    attach_table(
        ms,
        "ASDM_SCAN",
        vec![
            ColumnSchema::scalar("execBlockId", PrimitiveType::String),
            ColumnSchema::scalar("scanNumber", PrimitiveType::Int32),
            ColumnSchema::scalar("sourceName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("execBlockId", text("ExecBlock_0")),
            ("scanNumber", int(1)),
            ("sourceName", text(&format!("SRC_{tag_label}"))),
        ])],
    );
}

fn verify_full_graph_main_and_scans(
    out: &Path,
    eb_label: &BTreeMap<String, String>,
    dd_spw: &BTreeMap<String, String>,
    spw_freqs: &BTreeMap<String, f64>,
    feed_spw: &BTreeMap<i32, String>,
) {
    let cfgs = open_sub(out, "ASDM_CONFIGDESCRIPTION");
    assert_eq!(cfgs.row_count(), 2);
    let procs = open_sub(out, "ASDM_PROCESSOR");
    let modes = open_sub(out, "ASDM_CORRELATORMODE");
    let mode_name: BTreeMap<String, String> = (0..modes.row_count())
        .map(|r| {
            (
                str_col(&modes, r, "correlatorModeId"),
                str_col(&modes, r, "correlatorName"),
            )
        })
        .collect();
    let proc_mode: BTreeMap<String, String> = (0..procs.row_count())
        .map(|r| {
            (
                str_col(&procs, r, "processorId"),
                str_col(&procs, r, "modeId"),
            )
        })
        .collect();
    let main_asdm = open_sub(out, "ASDM_MAIN");
    assert_eq!(main_asdm.row_count(), 2);
    let fields = open_sub(out, "ASDM_FIELD");
    let field_names: BTreeMap<String, String> = (0..fields.row_count())
        .map(|r| {
            (
                str_col(&fields, r, "fieldId"),
                str_col(&fields, r, "fieldName"),
            )
        })
        .collect();
    let states = open_sub(out, "ASDM_STATE");
    let state_loads: BTreeMap<String, String> = (0..states.row_count())
        .map(|r| {
            (
                str_col(&states, r, "stateId"),
                str_col(&states, r, "calDeviceName"),
            )
        })
        .collect();

    for r in 0..main_asdm.row_count() {
        let ebid = str_col(&main_asdm, r, "execBlockId");
        let label = &eb_label[&ebid];
        assert_eq!(
            field_names[&str_col(&main_asdm, r, "fieldId")],
            format!("SRC_{label}")
        );
        let st_ids = str_arr_col(&main_asdm, r, "stateId");
        assert_eq!(state_loads[&st_ids[0]], format!("LOAD_{label}"));
        let cfg_id = str_col(&main_asdm, r, "configDescriptionId");
        let cfg_row = (0..cfgs.row_count())
            .find(|&cr| str_col(&cfgs, cr, "configDescriptionId") == cfg_id)
            .unwrap();
        let pid = str_col(&cfgs, cfg_row, "processorId");
        assert_eq!(mode_name[&proc_mode[&pid]], format!("CORR_{label}"));
        let spw_id = &dd_spw[&str_arr_col(&cfgs, cfg_row, "dataDescriptionId")[0]];
        assert_eq!(spw_freqs[spw_id], if label == "A" { 8.0e9 } else { 9.0e9 });
        assert_eq!(&feed_spw[&i32_arr_col(&cfgs, cfg_row, "feedId")[0]], spw_id);
    }

    let scans = open_sub(out, "ASDM_SCAN");
    assert_eq!(scans.row_count(), 2);
    for r in 0..scans.row_count() {
        let ebid = str_col(&scans, r, "execBlockId");
        assert_eq!(
            str_col(&scans, r, "sourceName"),
            format!("SRC_{}", eb_label[&ebid])
        );
    }
}

#[test]
fn colliding_tags_and_array_refs_remap_consistently() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "a", 0..60, |ms| {
        populate_core_entities(ms, "A", 8.0e9);
        populate_obs_tables(ms, "A", 4.9e9);
    });
    let second = edited(root.path(), "b", 60..120, |ms| {
        populate_core_entities(ms, "B", 9.0e9);
        populate_obs_tables(ms, "B", 5.0e9);
    });
    let out = root.path().join("merged.ms");
    run_merge(&[&first, &second], Destination::New(out.clone())).unwrap();

    let ms = MeasurementSet::open(&out).unwrap();
    for field in ms.main_table().keywords().fields() {
        assert!(!field.name.starts_with("CASA_RS_INPUT_"));
    }

    let stations = open_sub(&out, "ASDM_STATION");
    assert_eq!(stations.row_count(), 4);
    let station_names: BTreeMap<String, String> = (0..stations.row_count())
        .map(|r| {
            (
                str_col(&stations, r, "stationId"),
                str_col(&stations, r, "name"),
            )
        })
        .collect();

    let antennas = open_sub(&out, "ASDM_ANTENNA");
    assert_eq!(antennas.row_count(), 4);
    let mut antenna_names = BTreeMap::new();
    for r in 0..antennas.row_count() {
        let aid = str_col(&antennas, r, "antennaId");
        let sid = str_col(&antennas, r, "stationId");
        let aname = str_col(&antennas, r, "name");
        assert_eq!(
            aname.strip_prefix("ANT_").unwrap(),
            station_names[&sid].strip_prefix("PAD_").unwrap()
        );
        antenna_names.insert(aid, aname);
    }

    let pols = open_sub(&out, "ASDM_POLARIZATION");
    assert_eq!(pols.row_count(), 1);
    let pol_id = str_col(&pols, 0, "polarizationId");

    let spws = open_sub(&out, "ASDM_SPECTRALWINDOW");
    assert_eq!(spws.row_count(), 2);
    let spw_freqs: BTreeMap<String, f64> = (0..spws.row_count())
        .map(|r| {
            let Value::Scalar(ScalarValue::Float64(f)) = spws
                .row_accessor()
                .row(r)
                .unwrap()
                .get("refFreq")
                .unwrap()
                .clone()
            else {
                panic!()
            };
            (str_col(&spws, r, "spectralWindowId"), f)
        })
        .collect();

    let dds = open_sub(&out, "ASDM_DATADESCRIPTION");
    assert_eq!(dds.row_count(), 2);
    let dd_spw: BTreeMap<String, String> = (0..dds.row_count())
        .map(|r| {
            assert_eq!(str_col(&dds, r, "polOrHoloId"), pol_id);
            (
                str_col(&dds, r, "dataDescriptionId"),
                str_col(&dds, r, "spectralWindowId"),
            )
        })
        .collect();

    let ebs = open_sub(&out, "ASDM_EXECBLOCK");
    assert_eq!(ebs.row_count(), 2);
    let mut eb_label = BTreeMap::new();
    for r in 0..ebs.row_count() {
        let ebid = str_col(&ebs, r, "execBlockId");
        let label = str_col(&ebs, r, "configName");
        let ants = str_arr_col(&ebs, r, "antennaId");
        assert_eq!(
            ants.iter()
                .map(|a| antenna_names[a].as_str())
                .collect::<Vec<_>>(),
            vec![format!("ANT_{label}_1"), format!("ANT_{label}_0")]
        );
        eb_label.insert(ebid, label);
    }

    let receivers = open_sub(&out, "ASDM_RECEIVER");
    let rx_map: BTreeMap<i32, (String, String)> = (0..receivers.row_count())
        .map(|r| {
            (
                i32_col(&receivers, r, "receiverId"),
                (
                    str_col(&receivers, r, "name"),
                    str_col(&receivers, r, "spectralWindowId"),
                ),
            )
        })
        .collect();
    let feeds = open_sub(&out, "ASDM_FEED");
    let mut feed_spw = BTreeMap::new();
    for r in 0..feeds.row_count() {
        let fid = i32_col(&feeds, r, "feedId");
        let aid = str_col(&feeds, r, "antennaId");
        let spwid = str_col(&feeds, r, "spectralWindowId");
        let (rx_name, rx_spw) = &rx_map[&i32_arr_col(&feeds, r, "receiverId")[0]];
        assert_eq!(rx_spw, &spwid);
        assert_eq!(
            antenna_names[&aid],
            format!("ANT_{}_0", rx_name.strip_prefix("RX_").unwrap())
        );
        feed_spw.insert(fid, spwid);
    }

    verify_full_graph_main_and_scans(&out, &eb_label, &dd_spw, &spw_freqs, &feed_spw);

    let prov_rows = open_sub(&out, "CASA_RS_ASDM_PROVENANCE_ROWS");
    assert_eq!(prov_rows.row_count(), 38);
    let dedup_tables: Vec<String> = (0..prov_rows.row_count())
        .filter(|&r| {
            prov_rows.row_accessor().row(r).unwrap().get("DEDUPLICATED") == Some(&bool_v(true))
        })
        .map(|r| str_col(&prov_rows, r, "TABLE_NAME"))
        .collect();
    assert_eq!(dedup_tables, vec!["ASDM_POLARIZATION"]);
}

fn attach_shared_cycle_input(ms: &mut MeasurementSet, swapped: bool) {
    let (s0, s1) = if swapped {
        ("A02", "A01")
    } else {
        ("A01", "A02")
    };
    let (a0, a1) = if swapped {
        ("DV02", "DV01")
    } else {
        ("DV01", "DV02")
    };
    let (w0, w1) = if swapped {
        ("LSB", "USB")
    } else {
        ("USB", "LSB")
    };
    let (src_id, dop_id, src_spw) = if swapped {
        (7, 4, "SpectralWindow_1")
    } else {
        (0, 0, "SpectralWindow_0")
    };
    attach_table(
        ms,
        "ASDM_STATION",
        vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![
            row(vec![("stationId", text("Station_0")), ("name", text(s0))]),
            row(vec![("stationId", text("Station_1")), ("name", text(s1))]),
        ],
    );
    let mut ant_rows = vec![
        row(vec![
            ("antennaId", text("Antenna_0")),
            ("stationId", text("Station_0")),
            ("name", text(a0)),
        ]),
        row(vec![
            ("antennaId", text("Antenna_1")),
            ("stationId", text("Station_1")),
            ("name", text(a1)),
        ]),
    ];
    if swapped {
        ant_rows.push(row(vec![
            ("antennaId", text("Antenna_2")),
            ("stationId", text("Station_0")),
            ("name", text("DV03")),
        ]));
    }
    attach_table(
        ms,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        ant_rows,
    );
    attach_table(
        ms,
        "ASDM_SPECTRALWINDOW",
        vec![
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
            ColumnSchema::scalar("imageSpectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
        ],
        vec![
            row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text(w0)),
                ("imageSpectralWindowId", text("SpectralWindow_1")),
                ("dopplerId", int(dop_id)),
            ]),
            row(vec![
                ("spectralWindowId", text("SpectralWindow_1")),
                ("name", text(w1)),
                ("imageSpectralWindowId", text("SpectralWindow_0")),
                ("dopplerId", int(dop_id)),
            ]),
        ],
    );
    attach_table(
        ms,
        "ASDM_SOURCE",
        vec![
            ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("sourceName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("sourceId", int(src_id)),
            ("timeInterval", floats(&[5.0e9, 100.0], vec![2])),
            ("spectralWindowId", text(src_spw)),
            ("sourceName", text("M100")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_DOPPLER",
        vec![
            ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
            ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
            ColumnSchema::scalar("velDef", PrimitiveType::String),
        ],
        vec![row(vec![
            ("dopplerId", int(dop_id)),
            ("sourceId", int(src_id)),
            ("velDef", text("RADIO")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_OBSERVATION",
        vec![ColumnSchema::scalar("observationId", PrimitiveType::String)],
        vec![row(vec![("observationId", text("Observation_0"))])],
    );
    let mut flag_rows = vec![row(vec![
        ("flagId", text("Flag_0")),
        (
            "antennaId",
            str_arr(&[if swapped { "Antenna_1" } else { "Antenna_0" }]),
        ),
        ("reason", text("RFI")),
    ])];
    if swapped {
        flag_rows.push(row(vec![
            ("flagId", text("Flag_1")),
            ("antennaId", str_arr(&["Antenna_2"])),
            ("pairedAntennaId", str_arr(&["Antenna_0"])),
            ("reason", text("SHADOW")),
        ]));
    }
    attach_table(
        ms,
        "ASDM_FLAG",
        vec![
            ColumnSchema::scalar("flagId", PrimitiveType::String),
            ColumnSchema::array_variable("antennaId", PrimitiveType::String, Some(1)),
            ColumnSchema::array_variable("pairedAntennaId", PrimitiveType::String, Some(1)),
            ColumnSchema::scalar("reason", PrimitiveType::String),
        ],
        flag_rows,
    );
}

#[test]
fn genuinely_shared_entities_deduplicate_including_swapped_ids_and_cycles() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "one", 0..60, |ms| {
        attach_shared_cycle_input(ms, false)
    });
    let second = edited(root.path(), "two", 60..120, |ms| {
        attach_shared_cycle_input(ms, true)
    });
    let out = root.path().join("shared.ms");
    run_merge(&[&first, &second], Destination::New(out.clone())).unwrap();

    assert_eq!(open_sub(&out, "ASDM_STATION").row_count(), 2);
    let ants = open_sub(&out, "ASDM_ANTENNA");
    assert_eq!(ants.row_count(), 3);
    assert_eq!(str_col(&ants, 2, "name"), "DV03");
    assert_eq!(str_col(&ants, 2, "stationId"), "Station_1");

    let spws = open_sub(&out, "ASDM_SPECTRALWINDOW");
    assert_eq!(spws.row_count(), 2);
    assert_eq!(str_col(&spws, 0, "name"), "USB");
    assert_eq!(
        str_col(&spws, 0, "imageSpectralWindowId"),
        "SpectralWindow_1"
    );
    assert_eq!(str_col(&spws, 1, "name"), "LSB");
    assert_eq!(
        str_col(&spws, 1, "imageSpectralWindowId"),
        "SpectralWindow_0"
    );
    assert_eq!(open_sub(&out, "ASDM_SOURCE").row_count(), 1);
    assert_eq!(open_sub(&out, "ASDM_DOPPLER").row_count(), 1);

    let obs = open_sub(&out, "ASDM_OBSERVATION");
    assert_eq!(obs.row_count(), 2);
    assert_eq!(str_col(&obs, 0, "observationId"), "Observation_0");
    assert_eq!(str_col(&obs, 1, "observationId"), "Observation_1");

    let flags = open_sub(&out, "ASDM_FLAG");
    assert_eq!(flags.row_count(), 2);
    assert!(
        flags
            .row_accessor()
            .row(0)
            .unwrap()
            .get("pairedAntennaId")
            .is_none()
    );
    assert_eq!(str_arr_col(&flags, 1, "antennaId"), vec!["Antenna_2"]);
    assert_eq!(str_arr_col(&flags, 1, "pairedAntennaId"), vec!["Antenna_1"]);
}

fn attach_poly_input(ms: &mut MeasurementSet, holo: bool) {
    if !holo {
        attach_table(
            ms,
            "ASDM_POLARIZATION",
            vec![
                ColumnSchema::scalar("polarizationId", PrimitiveType::String),
                ColumnSchema::scalar("numCorr", PrimitiveType::Int32),
            ],
            vec![row(vec![
                ("polarizationId", text("Polarization_0")),
                ("numCorr", int(4)),
            ])],
        );
        attach_table(
            ms,
            "ASDM_CORRELATORMODE",
            vec![
                ColumnSchema::scalar("correlatorModeId", PrimitiveType::String),
                ColumnSchema::scalar("correlatorName", PrimitiveType::String),
            ],
            vec![row(vec![
                ("correlatorModeId", text("CorrelatorMode_0")),
                ("correlatorName", text("BLC")),
            ])],
        );
    } else {
        attach_table(
            ms,
            "ASDM_HOLOGRAPHY",
            vec![
                ColumnSchema::scalar("holographyId", PrimitiveType::String),
                ColumnSchema::scalar("numCorr", PrimitiveType::Int32),
            ],
            vec![row(vec![
                ("holographyId", text("Holography_0")),
                ("numCorr", int(2)),
            ])],
        );
        attach_table(
            ms,
            "ASDM_SQUARELAWDETECTOR",
            vec![
                ColumnSchema::scalar("squareLawDetectorId", PrimitiveType::String),
                ColumnSchema::scalar("bandType", PrimitiveType::String),
            ],
            vec![row(vec![
                ("squareLawDetectorId", text("SquareLawDetector_0")),
                ("bandType", text("TOTAL_POWER")),
            ])],
        );
    }
    attach_table(
        ms,
        "ASDM_SPECTRALWINDOW",
        vec![
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("spectralWindowId", text("SpectralWindow_0")),
            ("name", text(if holo { "SPW_B" } else { "SPW_A" })),
        ])],
    );
    attach_table(
        ms,
        "ASDM_DATADESCRIPTION",
        vec![
            ColumnSchema::scalar("dataDescriptionId", PrimitiveType::String),
            ColumnSchema::scalar("polOrHoloId", PrimitiveType::String),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("pulsarId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("dataDescriptionId", text("DataDescription_0")),
            (
                "polOrHoloId",
                text(if holo {
                    "Holography_0"
                } else {
                    "Polarization_0"
                }),
            ),
            ("spectralWindowId", text("SpectralWindow_0")),
            ("pulsarId", text(if holo { "null_0" } else { "" })),
        ])],
    );
    attach_table(
        ms,
        "ASDM_PROCESSOR",
        vec![
            ColumnSchema::scalar("processorId", PrimitiveType::String),
            ColumnSchema::scalar("modeId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("processorId", text("Processor_0")),
            (
                "modeId",
                text(if holo {
                    "SquareLawDetector_0"
                } else {
                    "CorrelatorMode_0"
                }),
            ),
        ])],
    );
    let ephem_rows = if holo {
        vec![]
    } else {
        vec![row(vec![
            ("ephemerisId", int(0)),
            ("timeInterval", floats(&[5.0e9, 60.0], vec![2])),
            ("origin", text("JPL_NEPTUNE")),
        ])]
    };
    attach_table(
        ms,
        "ASDM_EPHEMERIS",
        vec![
            ColumnSchema::scalar("ephemerisId", PrimitiveType::Int32),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("origin", PrimitiveType::String),
        ],
        ephem_rows,
    );
    attach_table(
        ms,
        "ASDM_FIELD",
        vec![
            ColumnSchema::scalar("fieldId", PrimitiveType::String),
            ColumnSchema::scalar("fieldName", PrimitiveType::String),
            ColumnSchema::scalar("assocFieldId", PrimitiveType::String),
            ColumnSchema::scalar("ephemerisId", PrimitiveType::Int32),
        ],
        vec![row(vec![
            ("fieldId", text("Field_0")),
            ("fieldName", text(if holo { "3C286" } else { "Neptune" })),
            ("assocFieldId", text(if holo { "" } else { "null_0" })),
            ("ephemerisId", int(0)),
        ])],
    );
}

#[test]
fn polymorphic_tags_and_optional_sentinels_preserve_semantics() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "one", 0..60, |ms| attach_poly_input(ms, false));
    let second = edited(root.path(), "two", 60..120, |ms| {
        attach_poly_input(ms, true)
    });
    let out = root.path().join("poly.ms");
    run_merge(&[&first, &second], Destination::New(out.clone())).unwrap();

    let dds = open_sub(&out, "ASDM_DATADESCRIPTION");
    assert_eq!(dds.row_count(), 2);
    assert_eq!(str_col(&dds, 0, "polOrHoloId"), "Polarization_0");
    assert_eq!(str_col(&dds, 0, "pulsarId"), "");
    assert_eq!(str_col(&dds, 1, "polOrHoloId"), "Holography_0");
    assert_eq!(str_col(&dds, 1, "pulsarId"), "null_0");

    let procs = open_sub(&out, "ASDM_PROCESSOR");
    assert_eq!(procs.row_count(), 2);
    assert_eq!(str_col(&procs, 0, "modeId"), "CorrelatorMode_0");
    assert_eq!(str_col(&procs, 1, "modeId"), "SquareLawDetector_0");

    let ephem = open_sub(&out, "ASDM_EPHEMERIS");
    assert_eq!(ephem.row_count(), 1);
    assert_eq!(i32_col(&ephem, 0, "ephemerisId"), 1);

    let fields = open_sub(&out, "ASDM_FIELD");
    assert_eq!(fields.row_count(), 2);
    assert_eq!(str_col(&fields, 0, "fieldName"), "Neptune");
    assert_eq!(i32_col(&fields, 0, "ephemerisId"), 1);
    assert_eq!(str_col(&fields, 0, "assocFieldId"), "null_0");
    assert_eq!(str_col(&fields, 1, "fieldName"), "3C286");
    assert_eq!(i32_col(&fields, 1, "ephemerisId"), 0);
    assert_eq!(str_col(&fields, 1, "assocFieldId"), "");
}

fn attach_unbacked_partial(ms: &mut MeasurementSet, epoch: f64, with_calatm_and_flag: bool) {
    attach_table(
        ms,
        "ASDM_RECEIVER",
        vec![
            ColumnSchema::scalar("receiverId", PrimitiveType::Int32),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![
            row(vec![
                ("receiverId", int(0)),
                ("spectralWindowId", text("SpectralWindow_0")),
                ("timeInterval", floats(&[epoch, 604800.0], vec![2])),
                ("name", text("10GHz")),
            ]),
            row(vec![
                ("receiverId", int(0)),
                ("spectralWindowId", text("SpectralWindow_1")),
                ("timeInterval", floats(&[epoch, 604800.0], vec![2])),
                ("name", text("10GHz")),
            ]),
        ],
    );
    attach_table(
        ms,
        "ASDM_SOURCE",
        vec![
            ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
            ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
            ColumnSchema::scalar("sourceName", PrimitiveType::String),
        ],
        vec![row(vec![
            ("sourceId", int(0)),
            ("timeInterval", floats(&[epoch, 100.0], vec![2])),
            ("spectralWindowId", text("SpectralWindow_1")),
            ("sourceName", text("W49A")),
        ])],
    );
    let atm_rows = if with_calatm_and_flag {
        vec![row(vec![
            ("antennaName", text("CM01")),
            ("receiverBand", text("ALMA_RB_03")),
            ("basebandName", text("BB_1")),
            ("calDataId", text("CalData_0")),
            ("calReductionId", text("CalReduction_0")),
        ])]
    } else {
        vec![]
    };
    attach_table(
        ms,
        "ASDM_CALATMOSPHERE",
        vec![
            ColumnSchema::scalar("antennaName", PrimitiveType::String),
            ColumnSchema::scalar("receiverBand", PrimitiveType::String),
            ColumnSchema::scalar("basebandName", PrimitiveType::String),
            ColumnSchema::scalar("calDataId", PrimitiveType::String),
            ColumnSchema::scalar("calReductionId", PrimitiveType::String),
        ],
        atm_rows,
    );
    attach_table(
        ms,
        "ASDM_CALWVR",
        vec![
            ColumnSchema::scalar("antennaName", PrimitiveType::String),
            ColumnSchema::scalar("calDataId", PrimitiveType::String),
            ColumnSchema::scalar("calReductionId", PrimitiveType::String),
        ],
        vec![row(vec![
            (
                "antennaName",
                text(if with_calatm_and_flag { "CM01" } else { "DV01" }),
            ),
            ("calDataId", text("CalData_0")),
            ("calReductionId", text("CalReduction_0")),
        ])],
    );
    if with_calatm_and_flag {
        attach_table(
            ms,
            "ASDM_FLAGCMD",
            vec![
                ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
                ColumnSchema::scalar("command", PrimitiveType::String),
            ],
            vec![row(vec![
                ("timeInterval", floats(&[epoch, 10.0], vec![2])),
                ("command", text("mode='manual'")),
            ])],
        );
    }
}

#[test]
fn unbacked_optional_parent_tables_keep_intra_input_joins_without_fabrication() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "w49a_a", 0..60, |ms| {
        attach_unbacked_partial(ms, 4.93e9, false);
    });
    let second = edited(root.path(), "w49a_b", 60..120, |ms| {
        attach_unbacked_partial(ms, 4.94e9, true);
    });
    let out = root.path().join("partial.ms");
    run_merge(&[&first, &second], Destination::New(out.clone())).unwrap();

    let ms = MeasurementSet::open(&out).unwrap();
    let kws = ms.main_table().keywords();
    assert!(kws.get("ASDM_SPECTRALWINDOW").is_none());
    assert!(kws.get("ASDM_CALDATA").is_none());
    assert!(kws.get("ASDM_CALREDUCTION").is_none());
    assert_eq!(open_sub(&out, "ASDM_FLAGCMD").row_count(), 1);

    let rx = open_sub(&out, "ASDM_RECEIVER");
    assert_eq!(rx.row_count(), 4);
    assert_eq!(i32_col(&rx, 0, "receiverId"), 0);
    assert_eq!(i32_col(&rx, 2, "receiverId"), 1);
    let src = open_sub(&out, "ASDM_SOURCE");
    assert_eq!(src.row_count(), 2);
    assert_eq!(
        str_col(&src, 0, "spectralWindowId"),
        str_col(&rx, 1, "spectralWindowId")
    );
    assert_eq!(
        str_col(&src, 1, "spectralWindowId"),
        str_col(&rx, 3, "spectralWindowId")
    );
    assert_ne!(
        str_col(&src, 0, "spectralWindowId"),
        str_col(&src, 1, "spectralWindowId")
    );

    let atm = open_sub(&out, "ASDM_CALATMOSPHERE");
    let wvr = open_sub(&out, "ASDM_CALWVR");
    assert_eq!(atm.row_count(), 1);
    assert_eq!(wvr.row_count(), 2);
    assert_eq!(str_col(&atm, 0, "calDataId"), str_col(&wvr, 1, "calDataId"));
    assert_eq!(
        str_col(&atm, 0, "calReductionId"),
        str_col(&wvr, 1, "calReductionId")
    );
    assert_ne!(str_col(&wvr, 0, "calDataId"), str_col(&wvr, 1, "calDataId"));
    assert_ne!(
        str_col(&wvr, 0, "calReductionId"),
        str_col(&wvr, 1, "calReductionId")
    );
}
