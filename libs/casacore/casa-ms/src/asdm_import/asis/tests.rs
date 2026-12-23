// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs;

use casa_core::{ArrayValue, ScalarValue, Value};

use super::*;

#[test]
fn wildcard_selection_matches_name2table_catalogue() {
    let all = select_tables("*").unwrap();
    assert_eq!(all.len(), 71);

    let tutorial = select_tables("Antenna Station Receiver Source CalAtmosphere CalWVR").unwrap();
    let names: Vec<&str> = tutorial.iter().map(|t| t.name).collect();
    assert_eq!(
        names,
        [
            "Antenna",
            "CalAtmosphere",
            "CalWVR",
            "Receiver",
            "Source",
            "Station"
        ]
    );

    let cals = select_tables("Cal*").unwrap();
    assert!(cals.iter().all(|t| t.name.starts_with("Cal")));
    assert!(cals.iter().any(|t| t.name == "CalAtmosphere"));
    assert!(cals.iter().any(|t| t.name == "CalWVR"));

    assert!(select_tables("   ").unwrap().is_empty());
    assert!(select_tables("NoSuchTable").unwrap().is_empty());
}

#[test]
fn xml_verbatim_tables_decode_times_intervals_arrays_and_optional_defaults() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("Receiver.xml"),
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ReceiverTable schemaVersion="3">
  <row>
    <receiverId>0</receiverId>
    <timeInterval>7067170104648387903 4312403864412775807</timeInterval>
    <name>WVR</name>
    <numLO>1</numLO>
    <frequencyBand>UNSPECIFIED</frequencyBand>
    <freqLO>1 1 9.7953075E10</freqLO>
    <receiverSideband>NOSB</receiverSideband>
    <sidebandLO>1 1 DSB</sidebandLO>
    <spectralWindowId>SpectralWindow_0</spectralWindowId>
  </row>
</ReceiverTable>"#,
    )
    .unwrap();
    fs::write(
        dir.path().join("CalWVR.xml"),
        r#"<?xml version="1.0" encoding="UTF-8"?>
<CalWVRTable schemaVersion="3">
  <row>
    <startValidTime>4910968254517000000</startValidTime>
    <endValidTime>4910971991915000000</endValidTime>
    <wvrMethod>ATM_MODEL</wvrMethod>
    <antennaName>DA61</antennaName>
    <numInputAntennas>1</numInputAntennas>
    <inputAntennaNames>1 1 "DA61"</inputAntennaNames>
    <numChan>2</numChan>
    <chanFreq>1 2 1.8455E11 1.8655E11</chanFreq>
    <chanWidth>1 2 1.5E9 2.5E9</chanWidth>
    <refTemp>2 1 2 240.0 156.0</refTemp>
    <numPoly>1</numPoly>
    <pathCoeff>3 1 2 1 6.75E-5 1.3125E-4</pathCoeff>
    <polyFreqLimits>1 2 8.4E10 1.16E11</polyFreqLimits>
    <wetPath>1 1 0.016</wetPath>
    <dryPath>1 1 1.804</dryPath>
    <water>0.00175</water>
    <calDataId>CalData_0</calDataId>
    <calReductionId>CalReduction_0</calReductionId>
  </row>
</CalWVRTable>"#,
    )
    .unwrap();

    let tables = read_asis_tables(dir.path(), "Receiver CalWVR Station", 1 << 20).unwrap();
    assert_eq!(tables.len(), 3);
    let (rname, rtab) = tables.iter().find(|(n, _)| n == "ASDM_RECEIVER").unwrap();
    assert_eq!(rname, "ASDM_RECEIVER");
    assert_eq!(rtab.row_count(), 1);
    let Value::Array(ArrayValue::Float64(ti)) = rtab
        .cell_accessor(0, "timeInterval")
        .unwrap()
        .value()
        .unwrap()
        .unwrap()
    else {
        panic!("expected Float64 array for timeInterval");
    };
    assert_eq!(ti.shape(), &[2]);
    assert!((ti[[0]] - 4_910_968_172.442).abs() < 1e-6);
    assert!((ti[[1]] - 4_312_403_864.412_776).abs() < 1e-6);

    let (_, wtab) = tables.iter().find(|(n, _)| n == "ASDM_CALWVR").unwrap();
    assert_eq!(wtab.row_count(), 1);
    assert_eq!(
        wtab.cell_accessor(0, "startValidTime")
            .unwrap()
            .value()
            .unwrap(),
        Some(&Value::Scalar(ScalarValue::Float64(4_910_968_254.517)))
    );
    assert_eq!(
        wtab.cell_accessor(0, "tauBaseline")
            .unwrap()
            .value()
            .unwrap(),
        Some(&Value::Scalar(ScalarValue::Float32(0.0)))
    );
    let Value::Array(ArrayValue::Float32(pc)) = wtab
        .cell_accessor(0, "pathCoeff")
        .unwrap()
        .value()
        .unwrap()
        .unwrap()
    else {
        panic!("expected Float32 3D array for pathCoeff");
    };
    assert_eq!(pc.shape(), &[1, 2, 1]);
    assert_eq!(pc[[0, 1, 0]], 1.3125e-4_f32);

    // Absent table still produces an empty table with full schema.
    let (_, stab) = tables.iter().find(|(n, _)| n == "ASDM_STATION").unwrap();
    assert_eq!(stab.row_count(), 0);
    assert!(stab.schema().unwrap().contains_column("stationId"));
}

#[test]
fn binary_calatmosphere_decodes_big_endian_optional_fields() {
    let dir = tempfile::tempdir().unwrap();
    let boundary = "--MIME_boundary";
    let attrs = [
        "antennaName",
        "receiverBand",
        "basebandName",
        "calDataId",
        "calReductionId",
        "startValidTime",
        "endValidTime",
        "numFreq",
        "numLoad",
        "numReceptor",
        "forwardEffSpectrum",
        "frequencyRange",
        "groundPressure",
        "groundRelHumidity",
        "frequencySpectrum",
        "groundTemperature",
        "polarizationTypes",
        "powerSkySpectrum",
        "powerLoadSpectrum",
        "syscalType",
        "tAtmSpectrum",
        "tRecSpectrum",
        "tSysSpectrum",
        "tauSpectrum",
        "tAtm",
        "tRec",
        "tSys",
        "tau",
        "water",
        "waterError",
        "alphaSpectrum",
        "forwardEfficiency",
        "forwardEfficiencyError",
        "sbGain",
        "sbGainError",
        "sbGainSpectrum",
    ];
    let attr_xml: String = attrs.iter().map(|a| format!("<{a}/>\n")).collect();
    let mut buf = Vec::new();
    buf.extend_from_slice(
        format!(
            "MIME-Version: 1.0\nContent-Type: Multipart/Related; boundary='MIME_boundary'\n\n\
             {boundary}\nContent-Type: text/xml\n\n<?xml version='1.0'?>\n\
             <CalAtmosphereTable><BulkStoreRef byteOrder='Big_Endian'/>\
             <Attributes>\n{attr_xml}</Attributes></CalAtmosphereTable>\n\
             {boundary}\nContent-Type: binary/octet-stream\nContent-ID: <content.bin>\n\n"
        )
        .as_bytes(),
    );
    let push_s = |b: &mut Vec<u8>, s: &str| {
        b.extend_from_slice(&(s.len() as i32).to_be_bytes());
        b.extend_from_slice(s.as_bytes());
    };
    for kind in ["CalAtmosphereTable", "ASDM"] {
        push_s(&mut buf, "uid://test");
        push_s(&mut buf, "na");
        push_s(&mut buf, kind);
        push_s(&mut buf, "1");
        push_s(&mut buf, "1");
    }
    buf.extend_from_slice(&1_i32.to_be_bytes()); // 1 row
    push_s(&mut buf, "DA61");
    push_s(&mut buf, "ALMA_RB_03");
    push_s(&mut buf, "BB_1");
    push_s(&mut buf, "CalData_3");
    push_s(&mut buf, "CalReduction_3");
    buf.extend_from_slice(&4_910_968_515_929_000_000_i64.to_be_bytes());
    buf.extend_from_slice(&4_913_646_931_152_000_000_i64.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes()); // numFreq
    buf.extend_from_slice(&1_i32.to_be_bytes()); // numLoad
    buf.extend_from_slice(&2_i32.to_be_bytes()); // numReceptor
    // forwardEffSpectrum [2, 1] f32
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&0.95_f32.to_be_bytes());
    buf.extend_from_slice(&0.96_f32.to_be_bytes());
    // frequencyRange [2] f64
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1.0e11_f64.to_be_bytes());
    buf.extend_from_slice(&1.01e11_f64.to_be_bytes());
    // groundPressure, groundRelHumidity
    buf.extend_from_slice(&55290.0_f64.to_be_bytes());
    buf.extend_from_slice(&38.5_f64.to_be_bytes());
    // frequencySpectrum [1] f64
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&1.005e11_f64.to_be_bytes());
    // groundTemperature
    buf.extend_from_slice(&267.0_f64.to_be_bytes());
    // polarizationTypes [2] String
    buf.extend_from_slice(&2_i32.to_be_bytes());
    push_s(&mut buf, "X");
    push_s(&mut buf, "Y");
    // powerSkySpectrum [2, 1] f32
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&1.0_f32.to_be_bytes());
    buf.extend_from_slice(&2.0_f32.to_be_bytes());
    // powerLoadSpectrum [1, 2, 1] f32
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&3.0_f32.to_be_bytes());
    buf.extend_from_slice(&4.0_f32.to_be_bytes());
    // syscalType
    push_s(&mut buf, "SIDEBAND_RATIO");
    // tAtmSpectrum, tRecSpectrum, tSysSpectrum [2, 1] f64
    for base in [250.0_f64, 40.0, 65.0] {
        buf.extend_from_slice(&2_i32.to_be_bytes());
        buf.extend_from_slice(&1_i32.to_be_bytes());
        buf.extend_from_slice(&base.to_be_bytes());
        buf.extend_from_slice(&(base + 1.0).to_be_bytes());
    }
    // tauSpectrum [2, 1] f32
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&0.05_f32.to_be_bytes());
    buf.extend_from_slice(&0.06_f32.to_be_bytes());
    // tAtm, tRec, tSys [2] f64
    for base in [250.0_f64, 40.0, 65.0] {
        buf.extend_from_slice(&2_i32.to_be_bytes());
        buf.extend_from_slice(&base.to_be_bytes());
        buf.extend_from_slice(&(base + 1.0).to_be_bytes());
    }
    // tau [2] f32
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&0.05_f32.to_be_bytes());
    buf.extend_from_slice(&0.06_f32.to_be_bytes());
    // water, waterError [2] f64
    for v in [0.00165_f64, 0.0001] {
        buf.extend_from_slice(&2_i32.to_be_bytes());
        buf.extend_from_slice(&v.to_be_bytes());
        buf.extend_from_slice(&v.to_be_bytes());
    }
    // Optional: alphaSpectrum=false, forwardEfficiency=false, forwardEfficiencyError=false,
    // sbGain=true [2] f32, sbGainError=false, sbGainSpectrum=true [2, 1] f32
    buf.extend_from_slice(&[0, 0, 0, 1]);
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&0.98_f32.to_be_bytes());
    buf.extend_from_slice(&0.99_f32.to_be_bytes());
    buf.push(0); // sbGainError=false
    buf.push(1); // sbGainSpectrum=true
    buf.extend_from_slice(&2_i32.to_be_bytes());
    buf.extend_from_slice(&1_i32.to_be_bytes());
    buf.extend_from_slice(&0.98_f32.to_be_bytes());
    buf.extend_from_slice(&0.99_f32.to_be_bytes());
    buf.extend_from_slice(format!("\n{boundary}--\n").as_bytes());
    fs::write(dir.path().join("CalAtmosphere.bin"), buf).unwrap();

    let tables = read_asis_tables(dir.path(), "CalAtmosphere", 1 << 20).unwrap();
    assert_eq!(tables.len(), 1);
    let (name, tab) = &tables[0];
    assert_eq!(name, "ASDM_CALATMOSPHERE");
    assert_eq!(tab.row_count(), 1);
    assert_eq!(
        tab.cell_accessor(0, "groundPressure")
            .unwrap()
            .value()
            .unwrap(),
        Some(&Value::Scalar(ScalarValue::Float64(55290.0)))
    );
    assert!(
        tab.cell_accessor(0, "alphaSpectrum")
            .unwrap()
            .value()
            .unwrap()
            .is_none()
    );
    let Value::Array(ArrayValue::Float64(water)) = tab
        .cell_accessor(0, "water")
        .unwrap()
        .value()
        .unwrap()
        .unwrap()
    else {
        panic!("expected water array");
    };
    assert_eq!(water.shape(), &[2]);
    assert!((water[[0]] - 0.00165).abs() < 1e-12);
}
