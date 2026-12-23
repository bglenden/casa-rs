// SPDX-License-Identifier: LGPL-3.0-or-later
use super::{ArchiveMetadata, Joins, MetadataError, catalogue, selection, xml};
use casa_core::{ScalarValue, Value};
use std::collections::BTreeMap;
use std::fs;

#[test]
fn antenna_join_rotates_local_enu_and_keeps_the_station_for_uvw() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(tmp.path().join("Station.xml"),"<StationTable><row><stationId>Station_17</stationId><name>east pad</name><position>1 3 0 4 0</position></row></StationTable>").unwrap();
    fs::write(tmp.path().join("Antenna.xml"),"<AntennaTable><row><antennaId>Antenna_9</antennaId><stationId>Station_17</stationId><name>dish</name><position>1 3 2 3 5</position><offset>1 3 0 0 0</offset><antennaType>GROUND_BASED</antennaType><dishDiameter>7</dishDiameter></row></AntennaTable>").unwrap();
    let pads = xml::keyed(tmp.path(), "Station", "stationId").unwrap();
    let mut out = ArchiveMetadata {
        limit: usize::MAX,
        ..Default::default()
    };
    let mut j = Joins::default();
    catalogue::antennas(tmp.path(), &pads, &mut out, &mut j).unwrap();
    assert_eq!(j.antennas.get(&9), Some(&0));
    assert_eq!(out.antennas[0].station_position, [0., 4., 0.]);
    let values = &out.tables["ANTENNA"][0];
    let Some(Value::Array(casa_core::ArrayValue::Float64(p))) = values.get("POSITION") else {
        panic!("expected measured ITRF vector")
    };
    for (v, wanted) in p.iter().zip([-2., 9., 3.]) {
        assert!((v - wanted).abs() < 1e-14);
    }
    assert!(out.retained_bytes() > 0);
    assert!(matches!(
        catalogue::antennas(tmp.path(), &BTreeMap::new(), &mut out, &mut j),
        Err(MetadataError::Invalid(_))
    ));
}
#[test]
fn online_commands_preserve_physical_nanoseconds_and_resolve_sparse_tags() {
    let tmp = tempfile::tempdir().unwrap();
    let flag = "<FlagTable><row><flagId>Flag_101</flagId><startTime>4891191758655999488</startTime><endTime>4891191759055999488</endTime><numAntenna>1</numAntenna><antennaId>1 1 Antenna_11</antennaId><spectralWindowId>1 1 SpectralWindow_16</spectralWindowId><reason>off &amp; on</reason></row></FlagTable>";
    fs::write(tmp.path().join("Flag.xml"), flag).unwrap();
    let mut out = ArchiveMetadata::default();
    let j = Joins {
        antennas: BTreeMap::from([(11, 0)]),
        windows: BTreeMap::from([(16, 7)]),
        ..Default::default()
    };
    let rows = xml::supplemental_rows(tmp.path(), "Flag", None).unwrap();
    selection::flags(rows, &mut out, &j).unwrap();
    let f = &out.flags[0];
    assert_eq!(
        (f.start_ns, f.end_ns),
        (4891191758655999488, 4891191759055999488)
    );
    assert_eq!((&f.antennas, &f.windows), (&vec![0], &vec![7]));
    assert_eq!(f.reason, "off & on");
    fs::write(
        tmp.path().join("Flag.xml"),
        flag.replace("1 1 Antenna", "1 99 Antenna"),
    )
    .unwrap();
    let malformed = xml::supplemental_rows(tmp.path(), "Flag", Some(1)).unwrap();
    assert!(selection::flags(malformed, &mut out, &j).is_err());
}
#[test]
fn catalogues_charge_the_actual_cells_before_retaining_them() {
    let mut out = ArchiveMetadata {
        limit: 1,
        ..Default::default()
    };
    let val = super::row([(
        "DATA",
        Value::Scalar(ScalarValue::String("nonempty".into())),
    )]);
    assert!(matches!(
        out.push("SOURCE", val),
        Err(MetadataError::Budget { .. })
    ));
    assert!(out.tables.is_empty());
}
#[test]
fn interval_selection_keeps_sub_microsecond_boundary_overlap() {
    let span = [(4836666656000000000, 4836666676000000000)];
    assert!(
        xml::Interval {
            mid: 4836666676999999488,
            duration: 2000000000
        }
        .selected(&span)
    );
    assert!(
        !xml::Interval {
            mid: 4836666677000000000,
            duration: 2000000000
        }
        .selected(&span)
    );
}

#[test]
fn legacy_packed_polarization_joins_the_full_product_window_in_the_emitted_catalogue() {
    let tmp = tempfile::tempdir().unwrap();
    let tree = |kind, rows: String| {
        fs::write(
            tmp.path().join(format!("{kind}.xml")),
            format!("<{kind}Table>{rows}</{kind}Table>"),
        )
        .unwrap()
    };
    let spw = |id, step| {
        format!(
            "<row><spectralWindowId>SpectralWindow_{id}</spectralWindowId><numChan>2</numChan><chanFreqStart>100</chanFreqStart><chanFreqStep>{step}</chanFreqStep><chanWidth>2</chanWidth><effectiveBw>1.5</effectiveBw><resolution>2</resolution><refFreq>100</refFreq><totBandwidth>4</totBandwidth><basebandName>AC_8BIT</basebandName><netSideband>LSB</netSideband><windowFunction>UNIFORM</windowFunction></row>"
        )
    };
    tree("SpectralWindow", format!("{}{}", spw(3, -2), spw(8, 2)));
    let pol = |id, count, types, pairs| {
        format!(
            "<row><polarizationId>Polarization_{id}</polarizationId><numCorr>{count}</numCorr><corrType>1 {count} {types}</corrType><corrProduct>2 {count} 2 {pairs}</corrProduct></row>"
        )
    };
    tree(
        "Polarization",
        format!(
            "{}{}",
            pol(9, 4, "RR RL LR LL", "R R R L L R L L"),
            pol(7, 3, "RR RL LL", "R R R L L L")
        ),
    );
    let dd = |id, pol| {
        format!(
            "<row><dataDescriptionId>DataDescription_{id}</dataDescriptionId><polOrHoloId>Polarization_{pol}</polOrHoloId><spectralWindowId>SpectralWindow_8</spectralWindowId></row>"
        )
    };
    tree("DataDescription", format!("{}{}", dd(11, 9), dd(5, 7)));
    let mut out = ArchiveMetadata {
        limit: usize::MAX,
        ..Default::default()
    };
    let mut j = Joins::default();
    catalogue::spectra(tmp.path(), &mut out, &mut j).unwrap();
    assert_eq!(j.windows, BTreeMap::from([(3, 1), (8, 0)]));
    assert_eq!(j.descriptions, BTreeMap::from([(5, 0), (11, 0)]));
    assert_eq!(out.polarizations[0].products, ["RR", "RL", "LR", "LL"]);
    assert_eq!(out.windows[0].frequencies, [100., 102.]);
    assert_eq!(out.windows[1].frequencies, [100., 98.]);
    let widths = out.tables["SPECTRAL_WINDOW"]
        .iter()
        .map(|r| {
            let Some(Value::Array(casa_core::ArrayValue::Float64(w))) = r.get("CHAN_WIDTH") else {
                panic!("missing measured channel widths")
            };
            w[[0]]
        })
        .collect::<Vec<_>>();
    assert_eq!(widths, [2., -2.]);
}

#[test]
fn syspower_binary_keeps_selected_scans_and_excludes_out_of_scan_rows() {
    use super::binary;
    use crate::asdm_import::{ImportOptions, OutputFormat};

    let tmp = tempfile::tempdir().unwrap();
    let boundary = "--MIME_boundary";
    let mut payload = Vec::new();
    payload.extend_from_slice(
        format!(
            "{boundary}\nContent-Type: text/xml\n<?xml version=\"1.0\"?>\
             <SysPowerTable><Attributes>\
             <antennaId/><spectralWindowId/><feedId/><timeInterval/><numReceptor/>\
             <switchedPowerDifference/><switchedPowerSum/><requantizerGain/>\
             </Attributes><BulkStoreRef byteOrder=\"Little_Endian\"/></SysPowerTable>\n\
             {boundary}\nContent-ID: <content.bin>\n\n"
        )
        .as_bytes(),
    );
    let push_str = |buf: &mut Vec<u8>, text: &str| {
        buf.extend_from_slice(&(text.len() as i32).to_le_bytes());
        buf.extend_from_slice(text.as_bytes());
    };
    for kind in ["SysPowerTable", "ASDM"] {
        push_str(&mut payload, "uid://test");
        push_str(&mut payload, "0");
        push_str(&mut payload, kind);
        push_str(&mut payload, "3");
        push_str(&mut payload, "");
    }
    payload.extend_from_slice(&(3_i32).to_le_bytes());
    let mut push_syspower_row = |mid: i64, diff: f32, sum: f32, gain: f32| {
        push_str(&mut payload, "Antenna_1");
        push_str(&mut payload, "SpectralWindow_2");
        payload.extend_from_slice(&0_i32.to_le_bytes()); // feedId
        payload.extend_from_slice(&mid.to_le_bytes()); // timeInterval mid
        payload.extend_from_slice(&100_i64.to_le_bytes()); // timeInterval duration
        payload.extend_from_slice(&1_i32.to_le_bytes()); // numReceptor
        for val in [diff, sum, gain] {
            payload.push(1);
            payload.extend_from_slice(&1_i32.to_le_bytes());
            payload.extend_from_slice(&(val.to_bits() as i32).to_le_bytes());
        }
    };
    push_syspower_row(150, 1.0, 2.0, 3.0); // intersects scan [100, 300)
    push_syspower_row(500, 9.0, 9.0, 9.0); // outside scan [100, 300) -> excluded
    push_syspower_row(250, 4.0, 5.0, 6.0); // intersects scan [100, 300)
    payload.extend_from_slice(format!("\n{boundary}--\n").as_bytes());
    fs::write(tmp.path().join("SysPower.bin"), payload).unwrap();

    let joins = Joins {
        antennas: BTreeMap::from([(1, 0)]),
        windows: BTreeMap::from([(2, 0)]),
        ..Default::default()
    };
    let counts = BTreeMap::from([("SysPower".to_owned(), 3_usize)]);
    let mut out = ArchiveMetadata {
        limit: usize::MAX,
        ..Default::default()
    };
    let opts = ImportOptions {
        input: tmp.path().to_path_buf(),
        output: tmp.path().join("out.ms"),
        format: OutputFormat::Msv2,
        scans: String::new(),
        process_flags: false,
        apply_flags: false,
        process_pointing: false,
        process_caldevice: false,
        process_syspower: true,
        asis: String::new(),
        bdfflags: false,
        flag_backup: false,
        flag_time_buffer_s: 0.0,
        memory_bytes: usize::MAX,
    };
    binary::read(tmp.path(), &[(100, 300)], &counts, &joins, &mut out, &opts).unwrap();
    let rows = &out.tables["SYSPOWER"];
    assert_eq!(rows.len(), 2);
    let times = rows
        .iter()
        .map(|row| match row.get("TIME") {
            Some(Value::Scalar(ScalarValue::Float64(t))) => *t,
            other => panic!("unexpected TIME cell: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(times, vec![150e-9, 250e-9]);
}

#[test]
fn single_polarization_and_syscal_spectra_match_casa_layout() {
    let tmp = tempfile::tempdir().unwrap();
    fs::write(
        tmp.path().join("SpectralWindow.xml"),
        "<SpectralWindowTable><row><spectralWindowId>SpectralWindow_0</spectralWindowId>\
         <numChan>2</numChan><chanFreqStart>100</chanFreqStart><chanFreqStep>1</chanFreqStep>\
         <chanWidth>1</chanWidth><effectiveBw>1</effectiveBw><resolution>1</resolution>\
         <refFreq>100</refFreq><totBandwidth>2</totBandwidth><basebandName>NOBB</basebandName>\
         <netSideband>DSB</netSideband><windowFunction>UNIFORM</windowFunction></row></SpectralWindowTable>",
    )
    .unwrap();
    fs::write(
        tmp.path().join("Polarization.xml"),
        "<PolarizationTable><row><polarizationId>Polarization_0</polarizationId>\
         <numCorr>1</numCorr><corrType>1 1 XX</corrType><corrProduct>2 1 2 X X</corrProduct>\
         </row></PolarizationTable>",
    )
    .unwrap();
    fs::write(
        tmp.path().join("DataDescription.xml"),
        "<DataDescriptionTable><row><dataDescriptionId>DataDescription_0</dataDescriptionId>\
         <polOrHoloId>Polarization_0</polOrHoloId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
         </row></DataDescriptionTable>",
    )
    .unwrap();
    fs::write(
        tmp.path().join("SysCal.xml"),
        "<SysCalTable><row><antennaId>Antenna_0</antennaId><spectralWindowId>SpectralWindow_0</spectralWindowId>\
         <feedId>0</feedId><timeInterval>1500000000 1000000000</timeInterval>\
         <numReceptor>2</numReceptor><numChan>2</numChan>\
         <tsysFlag>true</tsysFlag><tsysSpectrum>2 2 2 60.0 61.0 50.0 51.0</tsysSpectrum>\
         </row></SysCalTable>",
    )
    .unwrap();
    let mut out = ArchiveMetadata {
        limit: usize::MAX,
        ..Default::default()
    };
    let mut joins = Joins {
        antennas: BTreeMap::from([(0, 0)]),
        ..Default::default()
    };
    catalogue::spectra(tmp.path(), &mut out, &mut joins).unwrap();
    assert_eq!(out.polarizations[0].products, ["XX"]);
    let syscal_rows = xml::supplemental_rows(tmp.path(), "SysCal", Some(1)).unwrap();
    super::ancillary::syscals(
        syscal_rows,
        &[(1_000_000_000, 2_000_000_000)],
        &joins,
        &mut out,
    )
    .unwrap();
    let rows = &out.tables["SYSCAL"];
    assert_eq!(rows.len(), 1);
    let Some(Value::Array(casa_core::ArrayValue::Float32(tsys))) = rows[0].get("TSYS_SPECTRUM")
    else {
        panic!("missing TSYS_SPECTRUM");
    };
    assert_eq!(tsys.shape(), &[2, 2]);
    assert_eq!(tsys[[0, 0]], 60.0);
    assert_eq!(tsys[[0, 1]], 61.0);
    assert_eq!(tsys[[1, 0]], 50.0);
    assert_eq!(tsys[[1, 1]], 51.0);
    assert_eq!(
        rows[0].get("TSYS_FLAG"),
        Some(&Value::Scalar(ScalarValue::Bool(true)))
    );
}
