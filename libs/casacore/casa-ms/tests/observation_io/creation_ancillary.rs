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
