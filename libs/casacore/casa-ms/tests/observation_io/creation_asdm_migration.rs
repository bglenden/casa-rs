// SPDX-License-Identifier: LGPL-3.0-or-later
//! Legacy ASDM schema variants, v1-to-v2 migration, repeated merge provenance
//! composition, and atomic failure-rejection tests (#2765).

use std::collections::BTreeSet;

use casa_core::{PrimitiveType, RecordValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::observation_io::creation::Destination;
use casa_tables::ColumnSchema;

use super::asdm::{
    attach_table, float64, i32_col, open_sub, record, row, run_merge, str_arr, str_arr_col, str_col,
};
use super::{edited, int, text};

fn attach_legacy_schema(ms: &mut MeasurementSet, label: &str) {
    attach_table(
        ms,
        "ASDM_ALMACORRELATORMODE",
        vec![
            ColumnSchema::scalar("AlmaCorrelatorModeId", PrimitiveType::String),
            ColumnSchema::scalar("windowFunction", PrimitiveType::String),
        ],
        vec![row(vec![
            ("AlmaCorrelatorModeId", text("AlmaCorrelatorMode_0")),
            ("windowFunction", text(label)),
        ])],
    );
    attach_table(
        ms,
        "ASDM_PROCESSOR",
        vec![
            ColumnSchema::scalar("processorId", PrimitiveType::String),
            ColumnSchema::scalar("almaCorrelatorModeId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("processorId", text("Processor_0")),
            ("almaCorrelatorModeId", text("AlmaCorrelatorMode_0")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_SBSUMMARY",
        vec![
            ColumnSchema::scalar("sbId", PrimitiveType::String),
            ColumnSchema::scalar("projectId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("sbId", text("SBSummary_0")),
            ("projectId", text(&format!("PRJ_{label}"))),
        ])],
    );
    attach_table(
        ms,
        "ASDM_EXECBLOCK",
        vec![
            ColumnSchema::scalar("execBlockId", PrimitiveType::String),
            ColumnSchema::scalar("projectId", PrimitiveType::String),
            ColumnSchema::scalar("sBSummaryId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("execBlockId", text("ExecBlock_0")),
            ("projectId", text(&format!("PRJ_{label}"))),
            ("sBSummaryId", text("SBSummary_0")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_HISTORY",
        vec![
            ColumnSchema::scalar("ExecBlockId", PrimitiveType::String),
            ColumnSchema::scalar("objectId", PrimitiveType::String),
            ColumnSchema::scalar("message", PrimitiveType::String),
        ],
        vec![row(vec![
            ("ExecBlockId", text("ExecBlock_0")),
            ("objectId", text("obj")),
            ("message", text(label)),
        ])],
    );
    attach_table(
        ms,
        "ASDM_EPHEMERIS",
        vec![ColumnSchema::scalar("ephemerisId", PrimitiveType::String)],
        vec![row(vec![("ephemerisId", text("Ephemeris_0"))])],
    );
    attach_table(
        ms,
        "ASDM_FIELD",
        vec![
            ColumnSchema::scalar("fieldId", PrimitiveType::String),
            ColumnSchema::scalar("fieldName", PrimitiveType::String),
            ColumnSchema::array_variable("assocFieldId", PrimitiveType::String, Some(1)),
            ColumnSchema::scalar("ephemerisId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("fieldId", text("Field_0")),
            ("fieldName", text(label)),
            ("assocFieldId", str_arr(&["Field_0"])),
            ("ephemerisId", text("Ephemeris_0")),
        ])],
    );
}

#[test]
fn legacy_fromasdm_schema_variants_remap_cleanly() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "leg1", 0..60, |ms| {
        attach_legacy_schema(ms, "HANNING");
    });
    let second = edited(root.path(), "leg2", 60..120, |ms| {
        attach_legacy_schema(ms, "UNIFORM");
    });
    let out = root.path().join("legacy.ms");
    run_merge(&[&first, &second], Destination::New(out.clone())).unwrap();

    assert_eq!(open_sub(&out, "ASDM_ALMACORRELATORMODE").row_count(), 2);
    let procs = open_sub(&out, "ASDM_PROCESSOR");
    assert_eq!(
        str_col(&procs, 1, "almaCorrelatorModeId"),
        "AlmaCorrelatorMode_1"
    );
    let hist = open_sub(&out, "ASDM_HISTORY");
    assert_eq!(str_col(&hist, 0, "ExecBlockId"), "ExecBlock_0");
    assert_eq!(str_col(&hist, 1, "ExecBlockId"), "ExecBlock_1");
    let fields = open_sub(&out, "ASDM_FIELD");
    assert_eq!(str_arr_col(&fields, 1, "assocFieldId"), vec!["Field_1"]);
    assert_eq!(str_col(&fields, 1, "ephemerisId"), "Ephemeris_1");
}

fn attach_legacy_separated_v1(ms: &mut MeasurementSet) {
    attach_table(
        ms,
        "ASDM_STATION",
        vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("stationId", text("Station_0")),
            ("name", text("PAD1")),
        ])],
    );
    attach_table(
        ms,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("stationId", text("Station_0")),
            ("name", text("DV01")),
        ])],
    );
    attach_table(
        ms,
        "CASA_RS_INPUT_2_ASDM_STATION",
        vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("stationId", text("Station_0")),
            ("name", text("PAD2")),
        ])],
    );
    attach_table(
        ms,
        "CASA_RS_INPUT_2_ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("stationId", text("Station_0")),
            ("name", text("DV02")),
        ])],
    );
    let mut prov = RecordValue::default();
    for (key, ms_name, st_kw, ant_kw) in [
        ("INPUT_1", "orig_one.ms", "ASDM_STATION", "ASDM_ANTENNA"),
        (
            "INPUT_2",
            "orig_two.ms",
            "CASA_RS_INPUT_2_ASDM_STATION",
            "CASA_RS_INPUT_2_ASDM_ANTENNA",
        ),
    ] {
        let mut obs = RecordValue::default();
        obs.upsert("OBSERVATION_0", int(0));
        let mut tables = RecordValue::default();
        tables.upsert("ASDM_STATION", text(st_kw));
        tables.upsert("ASDM_ANTENNA", text(ant_kw));
        let mut entry = RecordValue::default();
        entry.upsert("MS", text(ms_name));
        entry.upsert("OBSERVATIONS", Value::Record(obs));
        entry.upsert("TABLES", Value::Record(tables));
        prov.upsert(key, Value::Record(entry));
    }
    ms.main_table_mut()
        .keywords_mut()
        .upsert("CASA_RS_ASDM_PROVENANCE", Value::Record(prov));
}

#[test]
fn migrates_legacy_1_1_separated_inputs_and_composes_repeated_merges() {
    let root = tempfile::tempdir().unwrap();
    let separated = edited(root.path(), "sep", 0..60, attach_legacy_separated_v1);
    let third = edited(root.path(), "three", 60..120, |ms| {
        attach_table(
            ms,
            "ASDM_STATION",
            vec![
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("stationId", text("Station_0")),
                ("name", text("PAD2")),
            ])],
        );
        attach_table(
            ms,
            "ASDM_ANTENNA",
            vec![
                ColumnSchema::scalar("antennaId", PrimitiveType::String),
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("antennaId", text("Antenna_0")),
                ("stationId", text("Station_0")),
                ("name", text("DV03")),
            ])],
        );
    });

    let migrated = root.path().join("migrated.ms");
    run_merge(&[&separated], Destination::New(migrated.clone())).unwrap();
    let m_ms = MeasurementSet::open(&migrated).unwrap();
    assert!(
        m_ms.main_table()
            .keywords()
            .get("CASA_RS_INPUT_2_ASDM_ANTENNA")
            .is_none()
    );
    let m_ant = open_sub(&migrated, "ASDM_ANTENNA");
    assert_eq!(m_ant.row_count(), 2);
    assert_eq!(str_col(&m_ant, 0, "stationId"), "Station_0");
    assert_eq!(str_col(&m_ant, 1, "stationId"), "Station_1");

    let merged_from_v1 = root.path().join("from_v1.ms");
    run_merge(
        &[&separated, &third],
        Destination::New(merged_from_v1.clone()),
    )
    .unwrap();
    let merged_from_v2 = root.path().join("from_v2.ms");
    run_merge(
        &[&migrated, &third],
        Destination::New(merged_from_v2.clone()),
    )
    .unwrap();

    for out in [&merged_from_v1, &merged_from_v2] {
        assert_eq!(open_sub(out, "ASDM_STATION").row_count(), 2);
        let ants = open_sub(out, "ASDM_ANTENNA");
        assert_eq!(ants.row_count(), 3);
        assert_eq!(str_col(&ants, 0, "stationId"), "Station_0");
        assert_eq!(str_col(&ants, 1, "stationId"), "Station_1");
        assert_eq!(str_col(&ants, 2, "stationId"), "Station_1");

        let ms = MeasurementSet::open(out).unwrap();
        let prov = record(ms.main_table().keywords(), "CASA_RS_ASDM_PROVENANCE");
        let inputs = record(prov, "INPUTS");
        assert_eq!(inputs.fields().len(), 3);
        assert_eq!(
            record(inputs, "INPUT_1").get("MS"),
            Some(&text("orig_one.ms"))
        );
        assert_eq!(
            record(inputs, "INPUT_2").get("MS"),
            Some(&text("orig_two.ms"))
        );
        assert_eq!(
            record(inputs, "INPUT_3").get("MS"),
            Some(&text("ms_trial.ms"))
        );

        let prov_rows = open_sub(out, "CASA_RS_ASDM_PROVENANCE_ROWS");
        assert_eq!(prov_rows.row_count(), 6);
        let seen_inputs: BTreeSet<i32> = (0..prov_rows.row_count())
            .map(|r| i32_col(&prov_rows, r, "INPUT_INDEX"))
            .collect();
        assert_eq!(seen_inputs, BTreeSet::from([1, 2, 3]));
    }
}

type RejectionCase = (
    &'static str,
    &'static str,
    fn(&mut MeasurementSet, &mut MeasurementSet),
);

fn case_unresolved_tag(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    for (ms, sid) in [(a, "Station_0"), (b, "Station_99")] {
        attach_table(
            ms,
            "ASDM_STATION",
            vec![
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("stationId", text("Station_0")),
                ("name", text("P0")),
            ])],
        );
        attach_table(
            ms,
            "ASDM_ANTENNA",
            vec![
                ColumnSchema::scalar("antennaId", PrimitiveType::String),
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("antennaId", text("Antenna_0")),
                ("stationId", text(sid)),
                ("name", text("DV01")),
            ])],
        );
    }
}

fn case_asymmetric_parent(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    attach_table(
        a,
        "ASDM_STATION",
        vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("stationId", text("Station_0")),
            ("name", text("P0")),
        ])],
    );
    for ms in [a, b] {
        attach_table(
            ms,
            "ASDM_ANTENNA",
            vec![
                ColumnSchema::scalar("antennaId", PrimitiveType::String),
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("antennaId", text("Antenna_0")),
                ("stationId", text("Station_0")),
                ("name", text("DV01")),
            ])],
        );
    }
}

fn case_wrong_tag_type(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    for (ms, pol) in [(a, "Polarization_0"), (b, "Antenna_0")] {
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
                ("polOrHoloId", text(pol)),
                ("spectralWindowId", text("SpectralWindow_0")),
            ])],
        );
    }
}

fn case_duplicate_pk(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    attach_table(
        a,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![
            row(vec![
                ("antennaId", text("Antenna_0")),
                ("name", text("DV01")),
            ]),
            row(vec![
                ("antennaId", text("Antenna_0")),
                ("name", text("DV02")),
            ]),
        ],
    );
    attach_table(
        b,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("name", text("DV03")),
        ])],
    );
}

fn case_composite_pk_conflict(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    for (ms, src) in [(a, "3C286"), (b, "M100")] {
        attach_table(
            ms,
            "ASDM_EXECBLOCK",
            vec![
                ColumnSchema::scalar("execBlockId", PrimitiveType::String),
                ColumnSchema::scalar("configName", PrimitiveType::String),
            ],
            vec![row(vec![
                ("execBlockId", text("ExecBlock_0")),
                ("configName", text("SAME_EB")),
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
                ("sourceName", text(src)),
            ])],
        );
    }
}

fn case_unsupported_table(a: &mut MeasurementSet, _b: &mut MeasurementSet) {
    attach_table(
        a,
        "ASDM_CUSTOM",
        vec![ColumnSchema::scalar("customId", PrimitiveType::String)],
        vec![row(vec![("customId", text("Custom_0"))])],
    );
}

fn case_unsupported_id_column(a: &mut MeasurementSet, _b: &mut MeasurementSet) {
    attach_table(
        a,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("customTagId", PrimitiveType::String),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("customTagId", text("X_0")),
        ])],
    );
}

fn case_incompatible_schema(a: &mut MeasurementSet, b: &mut MeasurementSet) {
    attach_table(
        a,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("name", text("DV01")),
        ])],
    );
    attach_table(
        b,
        "ASDM_ANTENNA",
        vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("dishDiameter", PrimitiveType::Float64),
        ],
        vec![row(vec![
            ("antennaId", text("Antenna_0")),
            ("dishDiameter", float64(12.0)),
        ])],
    );
}

fn case_orphan_separated(a: &mut MeasurementSet, _b: &mut MeasurementSet) {
    attach_table(
        a,
        "CASA_RS_INPUT_2_ASDM_ANTENNA",
        vec![ColumnSchema::scalar("antennaId", PrimitiveType::String)],
        vec![row(vec![("antennaId", text("Antenna_0"))])],
    );
}

#[test]
fn rejects_invalid_and_ambiguous_asdm_inputs_atomically() {
    let cases: &[RejectionCase] = &[
        (
            "unresolved_tag",
            "unresolved ASDM reference Station_99",
            case_unresolved_tag,
        ),
        (
            "asymmetric_missing_parent",
            "unresolved ASDM reference Station_0",
            case_asymmetric_parent,
        ),
        (
            "wrong_tag_type",
            "invalid ASDM tag type",
            case_wrong_tag_type,
        ),
        (
            "duplicate_pk_in_input",
            "duplicate ASDM_ANTENNA primary identifier Antenna_0",
            case_duplicate_pk,
        ),
        (
            "ambiguous_composite_pk_conflict",
            "conflicting composite primary key in ASDM_SCAN",
            case_composite_pk_conflict,
        ),
        (
            "unsupported_asdm_table",
            "unsupported ASDM table ASDM_CUSTOM",
            case_unsupported_table,
        ),
        (
            "unsupported_id_column",
            "unsupported identifier column ASDM_ANTENNA.customTagId",
            case_unsupported_id_column,
        ),
        (
            "incompatible_schema",
            "incompatible ASDM_ANTENNA subtable schemas",
            case_incompatible_schema,
        ),
        (
            "orphan_separated_keyword",
            "malformed ASDM provenance",
            case_orphan_separated,
        ),
    ];

    for &(label, expected, setup) in cases {
        let root = tempfile::tempdir().unwrap();
        let first = edited(root.path(), "a", 0..60, |_| {});
        let second = edited(root.path(), "b", 60..120, |_| {});
        {
            let mut ms_a = MeasurementSet::open(&first).unwrap();
            let mut ms_b = MeasurementSet::open(&second).unwrap();
            setup(&mut ms_a, &mut ms_b);
            ms_a.main_table().save_keywords_atomically(&first).unwrap();
            ms_b.main_table().save_keywords_atomically(&second).unwrap();
        }
        let out = root.path().join("out.ms");
        let err = run_merge(&[&first, &second], Destination::New(out.clone())).unwrap_err();
        assert!(
            err.contains(expected),
            "case {label}: expected {expected:?}, got {err:?}"
        );
        assert!(!out.exists(), "case {label}: partial output published!");

        let before = std::fs::read(first.join("table.dat")).unwrap();
        let err = run_merge(&[&first, &second], Destination::Replace(first.clone())).unwrap_err();
        assert!(
            err.contains(expected),
            "case {label} (replace): expected {expected:?}, got {err:?}"
        );
        assert_eq!(
            std::fs::read(first.join("table.dat")).unwrap(),
            before,
            "case {label}: replace target mutated on failure!"
        );
    }
}
