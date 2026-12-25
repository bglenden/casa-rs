// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ancillary MSv2 records survive the streaming writer (#177, #168).
use super::{edited, int, plan_of, text};
use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
use casa_ms::observation_io::creation::Destination;
use casa_ms::{MeasurementSet, SubtableId};
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
use std::path::Path;

fn attach(ms: &mut MeasurementSet, antenna: i32, tag: &str) {
    ms.subtable_mut(SubtableId::Field)
        .unwrap()
        .add_column(
            ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::Int32),
            Some(int(0)),
        )
        .unwrap();
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ANTENNA_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("SPECTRAL_WINDOW_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("FEED_ID", PrimitiveType::Int32),
        ColumnSchema::array_variable("SWITCHED_DIFF", PrimitiveType::Float64, Some(1)),
    ])
    .unwrap();
    let mut power = Table::with_schema(schema);
    power.set_column_keywords(
        "FEED_ID",
        RecordValue::new(vec![RecordField::new("NOTE", text(tag))]),
    );
    power
        .add_row(RecordValue::new(vec![
            RecordField::new("ANTENNA_ID", int(antenna)),
            RecordField::new("SPECTRAL_WINDOW_ID", int(0)),
            RecordField::new("FEED_ID", int(0)),
            RecordField::new("SWITCHED_DIFF", super::floats(&[1.0, 2.0], vec![2])),
        ]))
        .unwrap();
    power
        .save(TableOptions::new(ms.path().unwrap().join("SYSPOWER")))
        .unwrap();
    ms.main_table_mut()
        .keywords_mut()
        .upsert("SYSPOWER", Value::table_ref("././SYSPOWER"));
}

fn combine(root: &Path, id: i32, tag: &str) -> Result<(), String> {
    let first = edited(root, "first", 60..120, |ms| attach(ms, 0, "feed"));
    let second = edited(root, "second", 0..60, |ms| attach(ms, id, tag));
    let plan = plan_of(&[&first, &second], Destination::New(root.join("out.ms")))
        .map_err(|e| e.to_string())?;
    assert!(
        !plan
            .losses()
            .iter()
            .any(|v| v.to_string().contains("SYSPOWER"))
    );
    plan.write().map_err(|e| e.to_string())?;
    Ok(())
}

#[test]
fn keeps_both_inputs_and_their_metadata() {
    let root = tempfile::tempdir().unwrap();
    combine(root.path(), 1, "feed").unwrap();
    let path = root.path().join("out.ms");
    let ms = MeasurementSet::open(&path).unwrap();
    let fields = ms.subtable(SubtableId::Field).unwrap();
    assert_eq!(
        fields.row_accessor().row(0).unwrap().get("PhaseDir_Ref"),
        Some(&int(0))
    );
    let link = ms
        .main_table()
        .keywords()
        .get("SYSPOWER")
        .unwrap()
        .as_table_ref()
        .unwrap();
    assert_eq!(link, "././SYSPOWER");
    let power = Table::open(TableOptions::new(casa_tables::add_directory(link, &path))).unwrap();
    assert_eq!(power.row_count(), 2);
    assert_eq!(
        power.column_keywords("FEED_ID").unwrap().get("NOTE"),
        Some(&text("feed"))
    );
    for row in 0..2 {
        assert_eq!(
            power.row_accessor().row(row).unwrap().get("SWITCHED_DIFF"),
            Some(&super::floats(&[1.0, 2.0], vec![2]))
        );
        assert_eq!(
            power.row_accessor().row(row).unwrap().get("ANTENNA_ID"),
            Some(&int(row as i32))
        );
    }
}

#[test]
fn rejects_unmapped_ids_and_conflicting_metadata_without_publication() {
    for (id, tag, expected) in [
        (999, "feed", "unmapped ANTENNA_ID"),
        (0, "other", "incompatible SYSPOWER"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let error = combine(root.path(), id, tag).unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert!(!root.path().join("out.ms").exists());
    }
}

fn raw_antenna(ms: &mut MeasurementSet, name: &str) {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("antennaId", PrimitiveType::String),
        ColumnSchema::scalar("name", PrimitiveType::String),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new("antennaId", text("Antenna_0")),
            RecordField::new("name", text(name)),
        ]))
        .unwrap();
    table
        .save(TableOptions::new(ms.path().unwrap().join("ASDM_ANTENNA")))
        .unwrap();
    ms.main_table_mut()
        .keywords_mut()
        .upsert("ASDM_ANTENNA", Value::table_ref("././ASDM_ANTENNA"));
}

fn record<'a>(parent: &'a RecordValue, name: &str) -> &'a RecordValue {
    let Some(Value::Record(child)) = parent.get(name) else {
        panic!("missing {name}")
    };
    child
}

#[test]
fn raw_asdm_tags_remap_and_provenance_survives_relocation() {
    let root = tempfile::tempdir().unwrap();
    let inputs = root.path().join("inputs");
    let first = edited(&inputs, "one", 60..120, |ms| raw_antenna(ms, "DV01"));
    let second = edited(&inputs, "two", 0..60, |ms| raw_antenna(ms, "DV07"));
    let out = root.path().join("out.ms");
    let plan = plan_of(&[&first, &second], Destination::New(out.clone())).unwrap();
    assert!(!plan.losses().iter().any(|v| v.to_string().contains("ASDM")));
    plan.write().unwrap();
    std::fs::rename(inputs, root.path().join("hidden")).unwrap();
    let moved = root.path().join("moved.ms");
    std::fs::rename(out, &moved).unwrap();
    let ms = MeasurementSet::open(&moved).unwrap();
    let main = ms.main_table().keywords();
    assert!(main.get("CASA_RS_INPUT_2_ASDM_ANTENNA").is_none());
    let provenance = record(main, "CASA_RS_ASDM_PROVENANCE");
    assert_eq!(provenance.get("VERSION"), Some(&int(2)));
    assert_eq!(provenance.get("MODE"), Some(&text("merged")));
    assert_eq!(
        provenance.get("ROW_MAP_TABLE"),
        Some(&text("CASA_RS_ASDM_PROVENANCE_ROWS"))
    );
    let prov_inputs = record(provenance, "INPUTS");
    for key in ["INPUT_1", "INPUT_2"] {
        let entry = record(prov_inputs, key);
        assert_eq!(entry.get("MS"), Some(&text("ms_trial.ms")));
        assert_eq!(
            record(entry, "TABLES").get("ASDM_ANTENNA"),
            Some(&text("ASDM_ANTENNA"))
        );
        assert_eq!(
            record(entry, "OBSERVATIONS").get("OBSERVATION_0"),
            Some(&int(0))
        );
    }
    let link = main.get("ASDM_ANTENNA").unwrap().as_table_ref().unwrap();
    assert_eq!(link, "././ASDM_ANTENNA");
    let table = Table::open(TableOptions::new(casa_tables::add_directory(link, &moved))).unwrap();
    assert_eq!(table.row_count(), 2);
    assert_eq!(
        table.row_accessor().row(0).unwrap().get("antennaId"),
        Some(&text("Antenna_0"))
    );
    assert_eq!(
        table.row_accessor().row(0).unwrap().get("name"),
        Some(&text("DV01"))
    );
    assert_eq!(
        table.row_accessor().row(1).unwrap().get("antennaId"),
        Some(&text("Antenna_1"))
    );
    assert_eq!(
        table.row_accessor().row(1).unwrap().get("name"),
        Some(&text("DV07"))
    );
    let rows_link = main
        .get("CASA_RS_ASDM_PROVENANCE_ROWS")
        .unwrap()
        .as_table_ref()
        .unwrap();
    assert_eq!(rows_link, "././CASA_RS_ASDM_PROVENANCE_ROWS");
    let prov_rows = Table::open(TableOptions::new(casa_tables::add_directory(
        rows_link, &moved,
    )))
    .unwrap();
    assert_eq!(prov_rows.row_count(), 2);
    assert_eq!(
        prov_rows.row_accessor().row(0).unwrap().get("OUTPUT_ID"),
        Some(&text("Antenna_0"))
    );
    assert_eq!(
        prov_rows.row_accessor().row(1).unwrap().get("OUTPUT_ID"),
        Some(&text("Antenna_1"))
    );
}

#[test]
fn raw_asdm_foreign_link_cannot_publish_a_partial_ms() {
    let root = tempfile::tempdir().unwrap();
    let first = edited(root.path(), "one", 60..120, |ms| raw_antenna(ms, "DV01"));
    let second = edited(root.path(), "two", 0..60, |ms| {
        ms.main_table_mut()
            .keywords_mut()
            .upsert("ASDM_ANTENNA", Value::table_ref("././FIELD"));
    });
    let out = root.path().join("out.ms");
    let error = match plan_of(&[&first, &second], Destination::New(out.clone())) {
        Ok(plan) => plan.write().unwrap_err().to_string(),
        Err(err) => err.to_string(),
    };
    assert!(error.contains("non-local ASDM"), "{error}");
    assert!(!out.exists());
}
