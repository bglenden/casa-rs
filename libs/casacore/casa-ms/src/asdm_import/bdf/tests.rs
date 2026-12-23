// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use std::io::Write;
use tempfile::NamedTempFile;

fn append(s: &mut Vec<u8>, text: &str) {
    s.extend_from_slice(text.as_bytes());
}

fn synthetic(integrations: usize) -> Vec<u8> {
    synthetic_subsets(1..=integrations)
}

fn synthetic_subsets(ids: impl IntoIterator<Item = usize>) -> Vec<u8> {
    let mut s = Vec::new();
    append(
        &mut s,
        "MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=outer\r\n\r\n--outer\r\nContent-Type: text/xml\r\nContent-Location: sdmDataHeader.xml\r\n\r\n",
    );
    append(
        &mut s,
        r#"<sdmDataHeader byteOrder="Big_Endian" projectPath="0/1/1/" mainHeaderId="main">
        <dataOID href="uid://synthetic"/><dimensionality axes="TIM">1</dimensionality>
        <numAntenna>4</numAntenna><correlationMode>CROSS_AND_AUTO</correlationMode><processorType>CORRELATOR</processorType>
        <dataStruct type="CrossAndAutoData" apc="AP_UNCORRECTED">"#,
    );
    for band in ["A", "B"] {
        append(
            &mut s,
            &format!(
                r#"<baseband name="{band}"><spectralWindow sw="1" swbb="{band}" sdPolProducts="RR RL LL" crossPolProducts="RR RL LR LL" numSpectralPoint="2" numBin="1" scaleFactor="2"/></baseband>"#
            ),
        );
    }
    append(
        &mut s,
        r#"<crossData size="192" axes="BAL BAB SPW BIN SPP STO"/><autoData size="64" axes="ANT BAB SPW BIN SPP STO" normalized="false"/></dataStruct></sdmDataHeader>"#,
    );
    for (position, id) in ids.into_iter().enumerate() {
        let t = position + 1;
        let path = format!("0/1/1/{id}/");
        append(
            &mut s,
            &format!(
                "\r\n--outer\r\nContent-Type: multipart/related; boundary=\"inner\"\r\n--inner\r\nContent-Type: text/xml\r\nContent-Location: {path}desc.xml\r\nX-pad: ***\r\n\r\n"
            ),
        );
        append(
            &mut s,
            &format!(
                r#"<sdmDataSubsetHeader projectPath="{path}"><schedulePeriodTime><time>{t}</time><interval>2</interval></schedulePeriodTime><dataStruct ref="main"/><crossData href="{path}crossData.bin" type="INT16_TYPE"/><autoData href="{path}autoData.bin"/></sdmDataSubsetHeader>"#
            ),
        );
        // Arbitrary physical part order. Large offsets distinguish baselines, windows,
        // channels and every real/imaginary component at the same time.
        append(
            &mut s,
            &format!(
                "\r\n--inner\r\nContent-Type: application/octet-stream\r\nContent-Location: {path}autoData.bin\r\nX-pad: ****\r\n\r\n"
            ),
        );
        for n in 0..64 {
            s.extend_from_slice(&(n as f32 + 0.25).to_be_bytes());
        }
        append(
            &mut s,
            &format!(
                "\r\n--inner\r\nContent-Type: application/octet-stream\r\nContent-Location: {path}crossData.bin\r\n\r\n"
            ),
        );
        for n in -96i16..96 {
            s.extend_from_slice(&n.to_be_bytes());
        }
        append(&mut s, "\r\n--inner--");
    }
    append(&mut s, "\r\n--outer--\r\n");
    s
}

fn file(bytes: &[u8]) -> NamedTempFile {
    let mut f = NamedTempFile::new().unwrap();
    f.write_all(bytes).unwrap();
    f
}

#[test]
fn physical_cells_match_analytic_two_window_layout_and_conjugate_only_packed_hand() {
    let input = file(&synthetic(3));
    let plan = BdfPlan::open(input.path(), 8192, false).unwrap();
    assert_eq!(plan.header.uid, "uid://synthetic");
    assert_eq!(plan.header.antennas, 4);
    assert_eq!((plan.header.scan, plan.header.subscan), (1, 1));
    assert_eq!(plan.header.windows[1].baseband_index, 1);
    assert_eq!(plan.header.windows[0].sw, plan.header.windows[1].sw);
    assert_eq!(plan.integrations.len(), 3);
    let dump = &plan.integrations[2];
    assert_eq!(
        (dump.time_ns, dump.interval_ns, dump.payload_bytes),
        (3, 2, 640)
    );
    assert_eq!(dump.encoding, BdfEncoding::CrossShort);
    let mut reader = plan.replay().unwrap();
    let batch = reader.read(2).unwrap();
    let mut v = Vec::new();
    batch.cell_into(1, 0, 3, &mut v).unwrap(); // physical baseline 3; logical baseline 2.
    assert_eq!(
        v,
        (0..8)
            .map(|i| Complex32::new(8. + i as f32, 8.5 + i as f32))
            .collect::<Vec<_>>()
    );
    batch.cell_into(1, 2, 2, &mut v).unwrap();
    assert_eq!(
        &v[4..],
        &[
            Complex32::new(44.25, 0.),
            Complex32::new(45.25, 46.25),
            Complex32::new(45.25, -46.25),
            Complex32::new(47.25, 0.)
        ]
    );
    assert!(batch.cell_into(1, 3, 0, &mut v).is_err());
    assert!(batch.cell_into(1, 0, 4, &mut v).is_err());
    let mut same = Vec::new();
    reader
        .read(0)
        .unwrap()
        .cell_into(1, 2, 2, &mut same)
        .unwrap();
    assert_eq!(v, same);
}

#[test]
fn integration_budget_is_independent_of_scan_length_but_index_grows() {
    let short = file(&synthetic(1));
    let long = file(&synthetic(40));
    let p = BdfPlan::open(short.path(), 8192, false).unwrap();
    let q = BdfPlan::open(long.path(), 8192, false).unwrap();
    let exact_one = p.index_bytes() + p.payload_high_water_bytes();
    assert!(BdfPlan::open(short.path(), exact_one, false).is_ok());
    assert!(
        matches!(BdfPlan::open(short.path(), exact_one-1, false), Err(BdfError::Budget {required,..}) if required == exact_one)
    );
    assert!(matches!(
        BdfPlan::open(long.path(), exact_one, false),
        Err(BdfError::Budget { .. })
    ));
    assert!(q.index_bytes() > p.index_bytes());
    assert_eq!(p.payload_high_water_bytes(), 704);
    assert_eq!(q.payload_high_water_bytes(), 704);
    let mut replay = q.replay().unwrap();
    for i in 0..40 {
        assert_eq!(replay.read(i).unwrap().bytes.len(), 640);
        assert_eq!(replay.bytes.capacity(), 640);
    }
}

fn replace(bytes: &mut Vec<u8>, old: &str, new: &str) {
    let i = bytes
        .windows(old.len())
        .position(|w| w == old.as_bytes())
        .unwrap();
    bytes.splice(i..i + old.len(), new.bytes());
}

#[test]
fn repeated_subset_is_rejected_without_reordering_valid_payloads() {
    let duplicate = file(&synthetic_subsets([1, 3, 1]));
    assert!(matches!(
        BdfPlan::open(duplicate.path(), 8192, false),
        Err(BdfError::Malformed(reason)) if reason.contains("duplicate BDF integration")
    ));

    let distinct = file(&synthetic_subsets([3, 1, 2]));
    let plan = BdfPlan::open(distinct.path(), 8192, false).unwrap();
    let order = plan
        .integrations
        .iter()
        .map(|entry| (entry.subset.0, entry.time_ns))
        .collect::<Vec<_>>();
    assert_eq!(order, [(3, 1), (1, 2), (2, 3)]);
}

#[test]
fn malformed_headers_extents_late_truncation_and_changed_replay_are_refused() {
    for (from, to) in [
        ("size=\"192\"", "size=\"196\""),
        ("swbb=\"A\"", "swbb=\"B\""),
        ("ref=\"main\"", "ref=\"other\""),
        ("0/1/1/3/crossData.bin", "0/1/1/1/crossData.bin"),
    ] {
        let mut buf = synthetic(3);
        replace(&mut buf, from, to);
        let f = file(&buf);
        assert!(matches!(
            BdfPlan::open(f.path(), 4096, false),
            Err(BdfError::Malformed(_))
        ));
    }
    let mut buf = synthetic(3);
    replace(&mut buf, "BAL BAB SPW BIN SPP STO", "BAL SPP BAB STO");
    assert!(matches!(
        BdfPlan::open(file(&buf).path(), 4096, false),
        Err(BdfError::Unsupported(_))
    ));
    let f = file(&synthetic(2));
    let p = BdfPlan::open(f.path(), 4096, false).unwrap();
    let mut reader = p.replay().unwrap();
    f.as_file()
        .set_len(f.as_file().metadata().unwrap().len() - 80)
        .unwrap();
    assert!(matches!(p.replay(), Err(BdfError::Replay(_))));
    assert!(matches!(reader.read(1), Err(BdfError::Replay(_))));
    assert!(BdfPlan::open(f.path(), 4096, false).is_err());
}

#[test]
#[ignore = "set CASARS_IMPORTASDM_FIXTURES to the public unittest/importasdm directory"]
fn raw_alma_evla_cells_match_independent_struct_unpack_and_casa_physical_keys() {
    let dir = PathBuf::from(std::env::var_os("CASARS_IMPORTASDM_FIXTURES").unwrap());
    let alma = dir.join("uid___A002_X72bc38_X000/ASDMBinary");
    let full = BdfPlan::open(&alma.join("uid___A002_X72bc38_X49a"), 4 << 20, false).unwrap();
    let single = BdfPlan::open(&alma.join("uid___A002_X72bc38_X499"), 4 << 20, false).unwrap();
    assert_eq!(
        (
            single.header.windows[0].channels,
            full.header.windows[0].channels
        ),
        (1, 124)
    );
    assert_eq!(single.integrations[0].time_ns, full.integrations[0].time_ns);
    let mut v = Vec::new();
    full.replay()
        .unwrap()
        .read(8)
        .unwrap()
        .cell_into(1, 2, 7, &mut v)
        .unwrap();
    // CASA row 1603, independently unpacked signed i16 lanes in BB_2.
    let scale = 119058.808998;
    assert_eq!(
        &v[22..24],
        &[
            Complex32::new((18. / scale) as f32, (-12. / scale) as f32),
            Complex32::new((17. / scale) as f32, (18. / scale) as f32)
        ]
    );
    let evla = dir.join("X_osro_013.55979.93803716435/ASDMBinary/uid____evla_bdf_1329949850188");
    let p = BdfPlan::open(&evla, 4 << 20, false).unwrap();
    assert_eq!((p.integrations.len(), p.header.antennas), (20, 24));
    assert_eq!(p.header.windows[1].baseband, "BD_8BIT");
    let mut reader = p.replay().unwrap();
    let batch = reader.read(10).unwrap();
    // CASA row 9357. The two recorded off-diagonal hands are independent.
    batch.cell_into(1, 5, 18, &mut v).unwrap();
    assert_eq!(
        &v[44..48],
        &[
            Complex32::new(-0.02069614, -0.4892341),
            Complex32::new(-0.0016499395, 0.038992934),
            Complex32::new(0.043555584, -0.039581552),
            Complex32::new(0.36885557, -0.29967365)
        ]
    );
    batch.cell_into(0, 0, 0, &mut v).unwrap();
    assert_eq!(
        &v[44..48],
        &[
            Complex32::new(4.3463783, 0.),
            Complex32::new(0.21149446, 0.270421),
            Complex32::new(0.21149446, -0.270421),
            Complex32::new(6.631684, 0.)
        ]
    );
}

#[test]
fn auto_only_packed_radiometer_and_bdf_flags_decode_exact_casa_predicate() {
    // 1. Verify CASA BdFlagger.inc uncorrected predicate:
    // bit 1 (WVR_APC = 2) ignored, 3 (WVR_APC | INTEGRATION_FULLY_BLANKED) ignored,
    // all other bits (0x1, 0x4, 0x10, 0x80, 0x8000_0000) flagged.
    assert!(!eval_bdf_flag(0));
    assert!(eval_bdf_flag(1));
    assert!(!eval_bdf_flag(2));
    assert!(!eval_bdf_flag(3));
    assert!(eval_bdf_flag(4));
    assert!(eval_bdf_flag(0x84));
    assert!(eval_bdf_flag(0x8000_0000));

    // 2. Synthetic packed ALMA WVR RADIOMETER BDF (2 times, 2 antennas, 4 channels,
    // capitalized Multipart/Related, binary/octet-stream, dummy actualDurations, // in href).
    let mut s = Vec::new();
    append(
        &mut s,
        "MIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=\"outer\"; type=\"text/xml\"\n\n\
         --outer\nContent-Type: text/xml; charset=\"UTF-8\"\nContent-Location: 1/1/1/desc.xml\n\n\
         <sdmDataHeader byteOrder=\"Little_Endian\" projectPath=\"1/1/1/\">\
         <dataOID href=\"uid://wvr\"/><numTime>2</numTime><numAntenna>2</numAntenna>\
         <correlationMode>AUTO_ONLY</correlationMode><processorType>RADIOMETER</processorType>\
         <dataStruct type=\"true\"><baseband name=\"NOBB\">\
         <spectralWindow sw=\"1\" swbb=\"NOBB\" sdPolProducts=\"I\" numSpectralPoint=\"4\" numBin=\"1\"/>\
         </baseband><flags size=\"4\" axes=\"TIM ANT\"/>\
         <autoData size=\"16\" axes=\"TIM ANT SPP\" normalized=\"true\"/>\
         </dataStruct></sdmDataHeader>\n\
         --outer\nContent-Type: Multipart/Related; boundary=\"inner\"; type=\"text/xml\"\n\
         --inner\nContent-Type: text/xml\nContent-Location: 1/1/1/desc.xml\n\n\
         <sdmDataSubsetHeader type=\"BinaryAutoData\" projectPath=\"1/1/1/\">\
         <schedulePeriodTime><time>1000</time><interval>200</interval></schedulePeriodTime>\
         <dataStruct ref=\"true\"/>\
         <flags href=\"1/1/1//flags.bin\"/>\
         <actualDurations href=\"1/1/1//actualDurations.bin\"/>\
         <autoData href=\"1/1/1//autoData.bin\"/></sdmDataSubsetHeader>\n\
         --inner\nContent-Type: binary/octet-stream\nContent-Location: 1/1/1/flags.bin\n\n",
    );
    // t=0: ant0=1 (flagged), ant1=3 (ignored); t=1: ant0=2 (ignored), ant1=4 (flagged)
    for w in [1u32, 3, 2, 4] {
        s.extend_from_slice(&w.to_le_bytes());
    }
    append(
        &mut s,
        "\n--inner\nContent-Type: binary/octet-stream\nContent-Location: 1/1/1/autoData.bin\n\n",
    );
    for idx in 0..16 {
        s.extend_from_slice(&(100.0 + idx as f32).to_le_bytes());
    }
    append(&mut s, "\n--inner--\n--outer--\n");
    let f = file(&s);
    let plan = BdfPlan::open(f.path(), 8192, true).unwrap();
    assert_eq!(plan.integrations.len(), 2);
    assert_eq!(
        (
            plan.integrations[0].time_ns,
            plan.integrations[0].interval_ns
        ),
        (950, 100)
    );
    assert_eq!(
        (
            plan.integrations[1].time_ns,
            plan.integrations[1].interval_ns
        ),
        (1050, 100)
    );
    let mut reader = plan.replay().unwrap();
    let b0 = reader.read(0).unwrap();
    assert_eq!(b0.bdf_flag_mask(0, 0, 0).unwrap(), 1);
    assert_eq!(b0.bdf_flag_mask(0, 1, 1).unwrap(), 0);
    let mut cell = Vec::new();
    b0.cell_into(0, 1, 1, &mut cell).unwrap();
    assert_eq!(
        cell,
        [104.0, 105.0, 106.0, 107.0]
            .map(|v| Complex32::new(v, 0.0))
            .to_vec()
    );
    let b1 = reader.read(1).unwrap();
    assert_eq!(b1.bdf_flag_mask(0, 0, 0).unwrap(), 0);
    assert_eq!(b1.bdf_flag_mask(0, 1, 1).unwrap(), 1);
}
