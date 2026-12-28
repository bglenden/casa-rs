// SPDX-License-Identifier: LGPL-3.0-or-later
//! Structural changes made in place on disk (`table/structure.rs`).
//!
//! A column is renamed or removed in `table.dat` alone, and the files of a
//! storage manager that goes away are deleted; every other storage manager
//! file stays as it is and no row is loaded. These laws hold the changes to
//! that, on a table of three managers (as a MeasurementSet is): `id` in a
//! `StandardStMan`, `flag` and `tag` in a `StManAipsIO`, `data` tiled.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

use super::{table_array, unique_test_dir};
use crate::schema::{ColumnSchema, TableSchema};
use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
use crate::table::{ColumnBinding, DataManagerKind, Table, TableError, TableOptions};

const ROWS: usize = 3;

#[test]
fn streamed_column_publication_cleans_new_manager_files_on_failure() {
    use crate::storage::row_changes::FAIL_AFTER_UPDATES;
    use crate::streamed_tiled::{
        StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType, StreamingTiledShapeWriter,
    };

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("table");
    let options = TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan);
    let schema = TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
    let mut original = Table::with_schema(schema);
    original
        .add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(7)),
        )]))
        .unwrap();
    original.save(options.clone()).unwrap();
    let mut opened = Table::open(options.clone()).unwrap();
    opened
        .add_column(
            ColumnSchema::array_variable("model", PrimitiveType::Complex32, Some(2)),
            None,
        )
        .unwrap();
    let before = std::fs::read(path.join("table.dat")).unwrap();
    let values = [casa_core::Complex32::new(4., -2.)];
    let big_endian = opened
        .stored_endian_format()
        .unwrap()
        .unwrap()
        .is_big_endian();
    let stream = || {
        let mut writer = StreamingTiledShapeWriter::create(
            root.path().join("new-manager"),
            StreamedTiledShapeValueType::Complex32,
            vec![StreamedTiledShapeCubeLayout::new(
                vec![1, 1],
                1,
                vec![1, 1, 1],
            )],
            1 << 20,
            big_endian,
        )
        .unwrap();
        writer.push_complex32_row(&[1, 1], &values).unwrap();
        writer.finish().unwrap()
    };
    let staged = stream();
    FAIL_AFTER_UPDATES.set(Some(2));
    let result = opened
        .prepare_patch()
        .and_then(|mut patch| patch.add_streamed_tiled_shape_column("model", staged));
    FAIL_AFTER_UPDATES.set(None);
    assert!(result.unwrap_err().to_string().contains("injected failure"));
    assert_eq!(std::fs::read(path.join("table.dat")).unwrap(), before);
    assert!(!path.join("table.f1").exists());
    assert!(!path.join("table.f1_TSM0").exists());

    let staged = stream();
    opened
        .prepare_patch()
        .expect("row-stable patch")
        .add_streamed_tiled_shape_column("model", staged)
        .unwrap();
    let table = Table::open(options).unwrap();
    let Some(Value::Array(ArrayValue::Complex32(actual))) = table.cell(0, "model").unwrap() else {
        panic!("a published model cell");
    };
    assert_eq!(actual[[0, 0]], values[0]);
}

/// A table of three managers on disk, and its directory.
fn layered_table(prefix: &str) -> PathBuf {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("id", PrimitiveType::Int32),
        ColumnSchema::scalar("flag", PrimitiveType::Bool),
        ColumnSchema::scalar("tag", PrimitiveType::Int32),
        ColumnSchema::array_fixed("data", PrimitiveType::Float32, vec![2, 3]),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for row in 0..ROWS {
        let cube: Vec<f32> = (0..6).map(|cell| (row * 10 + cell) as f32).collect();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(row as i32 + 1))),
                RecordField::new("flag", Value::Scalar(ScalarValue::Bool(row % 2 == 0))),
                RecordField::new("tag", Value::Scalar(ScalarValue::Int32(100 + row as i32))),
                RecordField::new(
                    "data",
                    Value::Array(ArrayValue::Float32(
                        ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[2, 3]), cube)
                            .expect("2x3 cell"),
                    )),
                ),
            ]))
            .expect("push row");
    }
    let root = unique_test_dir(prefix);
    std::fs::create_dir_all(&root).expect("create test dir");
    let bindings = HashMap::from([
        (
            "id".to_string(),
            ColumnBinding {
                data_manager: DataManagerKind::StandardStMan,
                tile_shape: None,
            },
        ),
        (
            "data".to_string(),
            ColumnBinding {
                data_manager: DataManagerKind::TiledColumnStMan,
                tile_shape: None,
            },
        ),
    ]);
    table
        .save_with_bindings(
            TableOptions::new(&root).with_data_manager(DataManagerKind::StManAipsIO),
            &bindings,
        )
        .expect("save with bindings");
    root
}

/// The bytes of every file of the table directory, the lock file apart.
fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(root)
        .expect("list the table")
        .map(|entry| entry.expect("entry"))
        .filter(|entry| entry.path().is_file() && entry.file_name() != "table.lock")
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read(entry.path()).expect("read a file"),
            )
        })
        .collect()
}

/// The names of the files that differ between `before` and `after`,
/// including one that is gone or new.
fn changed(before: &BTreeMap<String, Vec<u8>>, after: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    before
        .keys()
        .chain(after.keys())
        .filter(|name| before.get(*name) != after.get(*name))
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn open(root: &Path) -> Table {
    Table::open(TableOptions::new(root)).expect("open")
}

fn ids(table: &Table, column: &str) -> Vec<i32> {
    (0..ROWS)
        .map(|row| {
            match table
                .column_accessor(column)
                .and_then(|c| c.scalar_cell(row))
            {
                Ok(ScalarValue::Int32(value)) => *value,
                other => panic!("an Int32 cell, got {other:?}"),
            }
        })
        .collect()
}

fn cube(table: &Table, column: &str, row: usize) -> Vec<f32> {
    match table_array(table, row, column).expect("cube") {
        ArrayValue::Float32(array) => array.iter().copied().collect(),
        other => panic!("a Float32 array, got {other:?}"),
    }
}

fn hypercolumn_data(root: &Path) -> Vec<String> {
    let TableDatResult::Plain(dat) =
        read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE)).expect("table.dat")
    else {
        panic!("a plain table");
    };
    let mut names = Vec::new();
    for field in dat.table_desc.private_keywords.fields() {
        if let Value::Record(definition) = &field.value
            && let Some(Value::Array(ArrayValue::String(data))) = definition.get("data")
        {
            names.extend(data.iter().cloned());
        }
    }
    names
}

#[test]
fn a_column_renamed_in_place_changes_table_dat_alone_and_loads_no_row() {
    let root = layered_table("rename_in_place");
    let before = files(&root);
    let mut table = open(&root);

    table
        .rename_column_in_place("id", "number")
        .expect("rename a standard column");
    table
        .rename_column_in_place("data", "cube")
        .expect("rename a tiled column");
    table
        .rename_column_in_place("flag", "on")
        .expect("rename a column of a shared manager");

    assert_eq!(changed(&before, &files(&root)), ["table.dat"]);
    assert!(
        !table.inner.has_loaded_rows(),
        "a rename must not load the table"
    );
    assert!(table.schema().expect("schema").column("id").is_none());
    for table in [&table, &open(&root)] {
        assert_eq!(ids(table, "number"), [1, 2, 3]);
        assert_eq!(ids(table, "tag"), [100, 101, 102]);
        assert_eq!(cube(table, "cube", 2), [20.0, 21.0, 22.0, 23.0, 24.0, 25.0]);
        assert!(table.column_accessor("id").is_err());
    }
    let names: Vec<_> = hypercolumn_data(&root);
    assert!(!names.contains(&"data".to_string()), "{names:?}");
    assert!(names.is_empty() || names == ["cube"], "{names:?}");
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn a_column_renamed_twice_keeps_the_name_its_manager_knows_it_by() {
    let root = layered_table("rename_twice");
    let mut table = open(&root);
    table
        .rename_column_in_place("id", "first")
        .expect("first rename");
    table
        .rename_column_in_place("first", "second")
        .expect("second rename");
    let reopened = open(&root);
    assert_eq!(ids(&reopened, "second"), [1, 2, 3]);
    let TableDatResult::Plain(dat) =
        read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE)).expect("table.dat")
    else {
        panic!("a plain table");
    };
    assert_eq!(
        dat.names_on_file,
        HashMap::from([("second".to_string(), "id".to_string())])
    );

    // Back to the name it was created with: nothing left to remember.
    table
        .rename_column_in_place("second", "id")
        .expect("rename back");
    let TableDatResult::Plain(dat) =
        read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE)).expect("table.dat")
    else {
        panic!("a plain table");
    };
    assert!(dat.names_on_file.is_empty(), "{:?}", dat.names_on_file);
    assert_eq!(ids(&open(&root), "id"), [1, 2, 3]);
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn a_column_rename_can_reuse_a_name_from_another_manager() {
    let root = layered_table("rename_swap");
    let before = files(&root);
    let mut table = open(&root);

    // Both columns are Int32, so a stale binding could return plausible values.
    table.rename_column_in_place("id", "pending").unwrap();
    table.rename_column_in_place("tag", "id").unwrap();
    let intermediate = files(&root);
    assert!(table.rename_column_in_place("pending", "id").is_err());
    assert!(changed(&intermediate, &files(&root)).is_empty());
    table.rename_column_in_place("pending", "tag").unwrap();

    assert_eq!(changed(&before, &files(&root)), ["table.dat"]);
    for table in [&table, &open(&root)] {
        assert_eq!(ids(table, "tag"), [1, 2, 3]);
        assert_eq!(ids(table, "id"), [100, 101, 102]);
        let standard = table
            .data_manager_info()
            .iter()
            .find(|manager| manager.dm_type == "StandardStMan")
            .expect("standard manager");
        assert_eq!(standard.columns, ["tag"]);
    }
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn the_names_of_renamed_columns_are_charged_to_the_retained_metadata() {
    let root = layered_table("rename_accounting");
    let mut table = open(&root);
    let plain = table.inner.cached_control_metadata_heap_bytes();
    let long = "a_very_long_column_name_".repeat(100);
    table
        .rename_column_in_place("id", &long)
        .expect("rename to a long name");
    let renamed = table.inner.cached_control_metadata_heap_bytes();
    // The name is held three times: in the description, the column set and
    // the map that remembers what the file calls the column (the old name is
    // only a few characters, and the first two were already charged).
    assert!(
        renamed >= plain + 3 * long.len(),
        "{plain} bytes before the rename, {renamed} after a rename to {} characters",
        long.len()
    );
    let retained = table
        .retained_read_metadata_bytes()
        .expect("modelled metadata");
    assert!(retained >= renamed);
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

/// A tiled manager is named by the header of its file, the NAME it was bound
/// with, and not by the group its column's description declares (CASA makes
/// such a table with `dminfo`: `getcoldesc` and `getdminfo` say the NAME).
#[test]
fn a_tiled_manager_is_named_by_its_header_not_by_the_declared_group() {
    let root = layered_table("tiled_name");
    let tiled_name = |root: &Path| {
        open(root)
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns == ["data"])
            .expect("the tiled manager")
            .name
            .clone()
    };
    let bound_with = tiled_name(&root);
    // The description now declares another group, as CASA lets it.
    let control = root.join(crate::storage::TABLE_CONTROL_FILE);
    let TableDatResult::Plain(mut dat) = read_table_dat_dispatch(&control).expect("table.dat")
    else {
        panic!("a plain table");
    };
    for column in &mut dat.table_desc.columns {
        if column.col_name == "data" {
            column.data_manager_group = "declared".to_string();
        }
    }
    crate::storage::table_control::write_table_dat(&control, &dat).expect("write table.dat");
    assert_ne!(bound_with, "declared");
    assert_eq!(tiled_name(&root), bound_with);
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

/// A `StManAipsIO` manager with a name of its own (casacore writes the one it
/// was bound with in the header of its file; casa-rs writes it empty) is not
/// a layout a full save keeps, so it is not offered one.
#[test]
fn a_stman_aipsio_manager_with_a_name_of_its_own_is_not_rewritten_in_full() {
    let schema =
        TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).expect("schema");
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(7)),
        )]))
        .expect("push row");
    let root = unique_test_dir("named_stman");
    std::fs::create_dir_all(&root).expect("create test dir");
    table
        .save(
            TableOptions::new(&root)
                .with_data_manager(DataManagerKind::StManAipsIO)
                .with_endian_format(crate::table::EndianFormat::BigEndian),
        )
        .expect("save");
    assert!(
        open(&root)
            .single_stman_aipsio_options()
            .expect("options")
            .is_some()
    );
    assert_eq!(open(&root).data_manager_info()[0].name, "");

    // The header object: magic, its length, the type string "StManAipsIO"
    // (a length of 11 and the characters), the version, then the manager's
    // name, empty. Give it one: "mine".
    let file = root.join("table.f0");
    let bytes = std::fs::read(&file).expect("read the manager file");
    let length = u32::from_be_bytes(bytes[4..8].try_into().expect("length"));
    let name_at = 8 + 4 + 11 + 4;
    assert_eq!(bytes[name_at..name_at + 4], [0, 0, 0, 0], "an empty name");
    let mut named = bytes[..4].to_vec();
    named.extend((length + 4).to_be_bytes());
    named.extend(&bytes[8..name_at]);
    named.extend(4_u32.to_be_bytes());
    named.extend(b"mine");
    named.extend(&bytes[name_at + 4..]);
    std::fs::write(&file, named).expect("write the named manager file");

    let reopened = open(&root);
    assert_eq!(reopened.data_manager_info()[0].name, "mine");
    assert_eq!(
        reopened
            .column_accessor("id")
            .and_then(|column| column.scalar_cell(0))
            .expect("the table still reads"),
        &ScalarValue::Int32(7)
    );
    assert!(
        reopened
            .single_stman_aipsio_options()
            .expect("options")
            .is_none()
    );
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn a_refused_rename_leaves_the_disk_as_it_was() {
    let root = layered_table("rename_refused");
    let before = files(&root);
    let mut table = open(&root);
    assert!(matches!(
        table.rename_column_in_place("nosuch", "x"),
        Err(TableError::SchemaColumnUnknown { .. })
    ));
    assert!(table.rename_column_in_place("id", "flag").is_err());
    assert!(changed(&before, &files(&root)).is_empty());
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn removing_the_columns_of_whole_managers_in_place_deletes_their_files_only() {
    let root = layered_table("remove_in_place");
    let before = files(&root);
    let mut table = open(&root);
    let tiled = table
        .data_manager_info()
        .iter()
        .find(|manager| manager.columns == ["data"])
        .expect("the tiled manager")
        .seq_nr;
    let standard = table
        .data_manager_info()
        .iter()
        .find(|manager| manager.columns == ["id"])
        .expect("the standard manager")
        .seq_nr;

    table
        .remove_columns_in_place(&["data", "id"])
        .expect("remove two whole managers");

    let after = files(&root);
    let touched = changed(&before, &after);
    for name in &touched {
        assert!(
            name == "table.dat"
                || name.starts_with(&format!("table.f{tiled}"))
                || name.starts_with(&format!("table.f{standard}")),
            "{name} changed"
        );
        if name != "table.dat" {
            assert!(!after.contains_key(name), "{name} should be gone");
        }
    }
    assert!(touched.len() > 1, "{touched:?}");
    assert!(
        !table.inner.has_loaded_rows(),
        "a removal must not load the table"
    );
    for table in [&table, &open(&root)] {
        assert_eq!(table.schema().expect("schema").columns().len(), 2);
        assert_eq!(ids(table, "tag"), [100, 101, 102]);
    }
    assert!(
        hypercolumn_data(&root).is_empty(),
        "{:?}",
        hypercolumn_data(&root)
    );
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn a_column_whose_manager_keeps_others_cannot_be_removed_in_place() {
    let root = layered_table("remove_shared");
    let before = files(&root);
    let mut table = open(&root);
    // `flag` and `tag` share one StManAipsIO file; removing only `flag`
    // would leave `tag` without a manager that holds it alone.
    let refusal = table.remove_columns_in_place(&["flag"]);
    assert!(
        matches!(refusal, Err(TableError::Storage(_))),
        "{refusal:?}"
    );
    assert!(table.remove_columns_in_place(&["nosuch"]).is_err());
    assert!(changed(&before, &files(&root)).is_empty());
    assert_eq!(ids(&open(&root), "tag"), [100, 101, 102]);

    // Both together are the whole manager.
    table
        .remove_columns_in_place(&["flag", "tag"])
        .expect("remove a whole manager");
    assert_eq!(open(&root).schema().expect("schema").columns().len(), 2);
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[test]
fn an_id_column_of_a_tiled_manager_cannot_be_renamed_in_place_but_a_data_column_can() {
    // `multi/big`: two data columns `a` and `b` and the id column `id` in one
    // TiledDataStMan. The id's name is also held in the manager's hypercube
    // values, which an edit of `table.dat` leaves behind.
    let root = unique_test_dir("rename_tiled_id");
    std::fs::create_dir_all(&root).expect("create test dir");
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/tiled_data_stman/multi/big");
    for file in ["table.dat", "table.f0", "table.f0_TSM0", "table.info"] {
        std::fs::copy(fixture.join(file), root.join(file)).expect("copy fixture file");
    }
    let before = files(&root);
    let mut table = open(&root);
    let expected: Vec<Vec<f32>> = (0..table.row_count())
        .map(|row| cube(&table, "a", row))
        .collect();

    let refusal = table.rename_column_in_place("id", "iz");
    assert!(
        matches!(refusal, Err(TableError::Storage(_))),
        "{refusal:?}"
    );
    assert!(changed(&before, &files(&root)).is_empty());
    assert!(open(&root).column_accessor("id").is_ok());

    table
        .rename_column_in_place("a", "aa")
        .expect("rename a data column");
    assert_eq!(changed(&before, &files(&root)), ["table.dat"]);
    for table in [&table, &open(&root)] {
        for (row, want) in expected.iter().enumerate() {
            assert_eq!(&cube(table, "aa", row), want, "row {row}");
        }
        assert!(table.column_accessor("id").is_ok());
    }
    std::fs::remove_dir_all(&root).expect("cleanup test dir");
}

#[cfg(unix)]
mod locked {
    //! The in-place edits and a full save under the locks a table can be opened
    //! with (Astra's review of #1036, findings 1, 2 and 7).

    use super::*;
    use crate::lock::{LockMode, LockOptions, LockType};

    fn locked(root: &Path, mode: LockMode) -> Table {
        Table::open_with_lock(TableOptions::new(root), LockOptions::new(mode)).expect("open")
    }

    /// A table of one `StManAipsIO` group of three rows.
    fn small_table(prefix: &str) -> PathBuf {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("tag", PrimitiveType::Int32),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        for row in 0..3 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(row + 1))),
                    RecordField::new("tag", Value::Scalar(ScalarValue::Int32(100 + row))),
                ]))
                .expect("push row");
        }
        let root = unique_test_dir(prefix);
        std::fs::create_dir_all(&root).expect("create test dir");
        table
            .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StManAipsIO))
            .expect("save");
        // One lock period that writes, so that `table.lock` publishes the
        // three rows, as a table that has been written under a lock does.
        let mut writer = locked(&root, LockMode::AutoLocking);
        assert!(writer.lock(LockType::Write, 1).expect("lock"));
        writer
            .save_metadata_only(TableOptions::new(&root))
            .expect("metadata save");
        writer.unlock().expect("unlock");
        assert_eq!(crate::Table::rows_on_disk(&root).expect("rows"), 3);
        root
    }

    fn rows_in_table_dat(root: &Path) -> (u64, u64) {
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE))
                .expect("table.dat")
        else {
            panic!("a plain table");
        };
        (dat.nrrow, dat.column_set.nrrow)
    }

    /// A full save that removes rows, under the write lock a user or a
    /// permanent handle keeps, publishes the rows it left, so that no later
    /// write of the lock period raises `table.dat` back to the old count
    /// (casacore refuses a `table.dat` that counts rows its manager lacks).
    #[test]
    fn rows_removed_by_a_full_save_stay_removed_for_every_later_write_of_the_lock_period() {
        for mode in [LockMode::UserLocking, LockMode::PermanentLocking] {
            let root = small_table(&format!("shrink_{mode:?}"));
            let mut table = locked(&root, mode);
            if mode == LockMode::UserLocking {
                assert!(table.lock(LockType::Write, 1).expect("lock"));
            }
            table.remove_rows(&[2]).expect("remove the last row");
            table
                .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StManAipsIO))
                .expect("full save");
            assert_eq!(rows_in_table_dat(&root), (2, 2), "{mode:?}");

            // A metadata-only save, as a keyword write makes.
            table
                .save_metadata_only(TableOptions::new(&root))
                .expect("metadata save");
            assert_eq!(rows_in_table_dat(&root), (2, 2), "{mode:?}: metadata save");
            // A reload.
            table.resync().expect("resync");
            assert_eq!(table.row_count(), 2, "{mode:?}: resync");
            // An in-place edit, which admits only a handle whose rows are the
            // disk's.
            table
                .rename_column_in_place("tag", "label")
                .expect("rename after a shrink");
            assert_eq!(rows_in_table_dat(&root), (2, 2), "{mode:?}: rename");
            assert_eq!(table.row_count(), 2);

            if mode == LockMode::UserLocking {
                table.unlock().expect("unlock");
            }
            drop(table);
            let reader = open(&root);
            assert_eq!(reader.row_count(), 2, "{mode:?}");
            assert_eq!(
                rows_in_table_dat(&root),
                (2, 2),
                "{mode:?}: after the release"
            );
            assert_eq!(ids_of(&reader, "label"), [100, 101], "{mode:?}");
            std::fs::remove_dir_all(&root).expect("cleanup test dir");
        }
    }

    fn ids_of(table: &Table, column: &str) -> Vec<i32> {
        (0..table.row_count())
            .map(|row| {
                match table
                    .column_accessor(column)
                    .and_then(|c| c.scalar_cell(row))
                {
                    Ok(ScalarValue::Int32(value)) => *value,
                    other => panic!("an Int32 cell, got {other:?}"),
                }
            })
            .collect()
    }

    /// A refused edit changes no file whatever the lock, and leaves the handle
    /// as clean as it found it: releasing the lock must not write the
    /// MeasurementSet-like table in full, as `StManAipsIO`.
    #[test]
    fn a_refused_edit_leaves_a_locked_handle_clean_and_the_disk_as_it_was() {
        for mode in [
            LockMode::AutoLocking,
            LockMode::UserLocking,
            LockMode::PermanentLocking,
        ] {
            let root = layered_table(&format!("refused_{mode:?}"));
            let before = files(&root);
            let mut table = locked(&root, mode);
            if mode == LockMode::UserLocking {
                assert!(table.lock(LockType::Write, 1).expect("lock"));
            }
            assert!(table.rename_column_in_place("nosuch", "x").is_err());
            assert!(table.rename_column_in_place("id", "flag").is_err());
            assert!(table.remove_columns_in_place(&["flag"]).is_err());
            assert!(table.remove_columns_in_place(&["nosuch"]).is_err());
            assert!(!table.holds_unflushed_changes(), "{mode:?}");
            assert!(!table.inner.has_loaded_rows(), "{mode:?}");
            if mode == LockMode::UserLocking {
                table.unlock().expect("unlock");
            }
            drop(table);
            let after = files(&root);
            assert!(
                changed(&before, &after).is_empty(),
                "{mode:?}: {:?}",
                changed(&before, &after)
            );
            std::fs::remove_dir_all(&root).expect("cleanup test dir");
        }
    }

    /// Changes the handle held before a refused edit are still its own to
    /// write: the refusal clears only what it counted itself.
    #[test]
    fn a_refused_edit_keeps_the_changes_the_handle_already_held() {
        let root = layered_table("refused_dirty");
        let mut table = locked(&root, LockMode::UserLocking);
        assert!(table.lock(LockType::Write, 1).expect("lock"));
        table
            .keywords_mut()
            .push(RecordField::new("k", Value::Scalar(ScalarValue::Int32(1))));
        assert!(table.holds_unflushed_changes());
        assert!(table.rename_column_in_place("nosuch", "x").is_err());
        assert!(
            table.holds_unflushed_changes(),
            "the earlier change was lost"
        );
        std::fs::remove_dir_all(&root).ok();
    }

    /// A failure after `table.dat` was written (a manager file that cannot be
    /// deleted) leaves the handle reloaded from what the disk now holds and
    /// clean, so that the release writes nothing in full.
    #[test]
    fn a_failure_after_the_write_leaves_the_handle_what_the_disk_holds_and_clean() {
        for mode in [LockMode::AutoLocking, LockMode::PermanentLocking] {
            let root = layered_table(&format!("failed_after_{mode:?}"));
            let mut table = locked(&root, mode);
            let tiled = table
                .data_manager_info()
                .iter()
                .find(|manager| manager.columns == ["data"])
                .expect("the tiled manager")
                .seq_nr;
            // A directory among the tiled manager's files: `remove_file` fails.
            std::fs::create_dir(root.join(format!("table.f{tiled}_TSM9"))).expect("plant");
            let failure = table.remove_columns_in_place(&["data"]);
            assert!(failure.is_err(), "{mode:?}");
            assert!(!table.holds_unflushed_changes(), "{mode:?}");
            // The disk has the column gone; so has the handle.
            assert!(
                open(&root)
                    .schema()
                    .expect("schema")
                    .column("data")
                    .is_none()
            );
            assert!(table.schema().expect("schema").column("data").is_none());
            let after_failure = files(&root);
            drop(table);
            assert!(
                changed(&after_failure, &files(&root)).is_empty(),
                "{mode:?}: the release rewrote {:?}",
                changed(&after_failure, &files(&root))
            );
            std::fs::remove_dir_all(&root).expect("cleanup test dir");
        }
    }

    /// A handle that takes a lock after another process renamed a column sees
    /// the storage managers as they now are, not as they were.
    #[test]
    fn a_lock_taken_after_another_handle_renamed_a_column_sees_the_new_managers() {
        let root = layered_table("lock_reload_managers");
        let mut reader = locked(&root, LockMode::UserLocking);
        assert!(
            reader
                .data_manager_info()
                .iter()
                .any(|manager| manager.columns == ["id"])
        );
        let mut writer = locked(&root, LockMode::AutoLocking);
        writer
            .rename_column_in_place("id", "identifier")
            .expect("rename");
        drop(writer);

        assert!(reader.lock(LockType::Read, 1).expect("lock"));
        let managers: Vec<_> = reader
            .data_manager_info()
            .iter()
            .flat_map(|manager| manager.columns.clone())
            .collect();
        assert!(managers.contains(&"identifier".to_string()), "{managers:?}");
        assert!(!managers.contains(&"id".to_string()), "{managers:?}");
        reader.unlock().expect("unlock");
        std::fs::remove_dir_all(&root).expect("cleanup test dir");
    }

    #[test]
    fn removing_a_column_from_shared_stman_aipsio_preserves_surviving_cells_and_reloads_readers() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("drop_me", PrimitiveType::Float64),
            ColumnSchema::array_fixed("fixed", PrimitiveType::Float32, vec![2]),
            ColumnSchema::array_variable("vary", PrimitiveType::Int32, None),
            ColumnSchema::record("meta"),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(10))),
                RecordField::new("drop_me", Value::Scalar(ScalarValue::Float64(1.5))),
                RecordField::new(
                    "fixed",
                    Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0])),
                ),
                RecordField::new("vary", Value::Array(ArrayValue::from_i32_vec(vec![7, 8]))),
                RecordField::new(
                    "meta",
                    Value::Record(RecordValue::new(vec![RecordField::new(
                        "k",
                        Value::Scalar(ScalarValue::String("a".to_string())),
                    )])),
                ),
            ]))
            .expect("row 0");
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(20))),
                RecordField::new("drop_me", Value::Scalar(ScalarValue::Float64(2.5))),
                RecordField::new(
                    "fixed",
                    Value::Array(ArrayValue::from_f32_vec(vec![3.0, 4.0])),
                ),
                RecordField::new(
                    "meta",
                    Value::Record(RecordValue::new(vec![RecordField::new(
                        "k",
                        Value::Scalar(ScalarValue::String("b".to_string())),
                    )])),
                ),
            ]))
            .expect("row 1 with undefined vary");

        let root = unique_test_dir("remove_shared_stman_aipsio");
        std::fs::create_dir_all(&root).expect("create test dir");
        let options = TableOptions::new(&root)
            .with_data_manager(DataManagerKind::StManAipsIO)
            .with_data_manager_group("SharedGroup")
            .with_endian_format(crate::EndianFormat::LittleEndian);
        table.save(options).expect("save");
        // Populate a non-empty StManAipsIO manager header name to verify name preservation
        // alongside little-endian `table.dat` / big-endian `StManAipsIO` interop.
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE))
                .expect("read table.dat")
        else {
            panic!("expected plain table.dat");
        };
        let saved_rows: Vec<_> = (0..table.row_count())
            .map(|row| table.row(row).expect("saved row").to_owned())
            .collect();
        crate::storage::stman_aipsio::write_named_stman_file(
            &root.join("table.f0"),
            0,
            &dat.table_desc.columns,
            &saved_rows,
            casa_aipsio::ByteOrder::BigEndian,
            "CustomAipsMan",
        )
        .expect("write named StManAipsIO file");

        let mut reader = locked(&root, LockMode::UserLocking);
        assert!(reader.lock(LockType::Read, 1).expect("read lock"));
        let initial_name = reader.data_manager_info()[0].name.clone();
        assert_eq!(initial_name, "CustomAipsMan");
        assert!(
            reader.data_manager_info()[0]
                .columns
                .contains(&"drop_me".to_string())
        );
        reader.unlock().expect("unlock so writer can proceed");

        let mut writer = locked(&root, LockMode::AutoLocking);
        writer
            .remove_columns_preserving_managers(&["drop_me"])
            .expect("remove shared StManAipsIO column");
        drop(writer);

        assert!(reader.lock(LockType::Read, 1).expect("resync read lock"));
        assert_eq!(reader.data_manager_info().len(), 1);
        assert_eq!(reader.data_manager_info()[0].dm_type, "StManAipsIO");
        assert_eq!(reader.data_manager_info()[0].seq_nr, 0);
        assert_eq!(reader.data_manager_info()[0].name, initial_name);
        assert_eq!(
            reader.data_manager_info()[0].columns,
            vec!["id", "fixed", "vary", "meta"]
        );
        assert_eq!(
            reader
                .column_accessor("id")
                .unwrap()
                .scalar_cells_owned_for_rows(&[0, 1])
                .unwrap(),
            vec![Some(ScalarValue::Int32(10)), Some(ScalarValue::Int32(20)),]
        );
        assert_eq!(
            reader
                .column_accessor("fixed")
                .unwrap()
                .array_cells_owned_uncached(&[0, 1])
                .unwrap(),
            vec![
                Some(ArrayValue::from_f32_vec(vec![1.0, 2.0])),
                Some(ArrayValue::from_f32_vec(vec![3.0, 4.0])),
            ]
        );
        assert_eq!(
            reader
                .column_accessor("vary")
                .unwrap()
                .array_cells_owned_uncached(&[0, 1])
                .unwrap(),
            vec![Some(ArrayValue::from_i32_vec(vec![7, 8])), None]
        );
        assert_eq!(
            reader
                .column_accessor("meta")
                .unwrap()
                .record_cell(1)
                .unwrap()
                .get("k"),
            Some(&Value::Scalar(ScalarValue::String("b".to_string())))
        );
        reader.unlock().expect("unlock");
        let reopened = open(&root);
        assert_eq!(reopened.data_manager_info()[0].name, "CustomAipsMan");
        assert_eq!(reopened.data_manager_info()[0].seq_nr, 0);
        assert!(root.join("table.f0i").exists());
        drop(reopened);

        // Removing all remaining indirect/record columns removes stale `table.f0i`
        // while keeping surviving scalar columns readable at `seq_nr == 0`.
        let mut writer = locked(&root, LockMode::AutoLocking);
        writer
            .remove_columns_preserving_managers(&["fixed", "vary", "meta"])
            .expect("remove remaining indirect StManAipsIO columns");
        drop(writer);
        assert!(!root.join("table.f0i").exists());
        assert!(
            reader
                .lock(LockType::Read, 1)
                .expect("resync after indirect removal")
        );
        assert_eq!(reader.data_manager_info()[0].seq_nr, 0);
        assert_eq!(reader.data_manager_info()[0].name, "CustomAipsMan");
        assert_eq!(reader.data_manager_info()[0].columns, vec!["id"]);
        assert_eq!(
            reader
                .column_accessor("id")
                .unwrap()
                .scalar_cells_owned_for_rows(&[0, 1])
                .unwrap(),
            vec![Some(ScalarValue::Int32(10)), Some(ScalarValue::Int32(20))]
        );
        reader.unlock().expect("unlock");
        std::fs::remove_dir_all(&root).expect("cleanup test dir");
    }

    #[test]
    fn removing_columns_from_shared_standard_stman_preserves_seq_bucket_and_cleans_indirect_file() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("drop_me", PrimitiveType::Float64),
            ColumnSchema::array_variable("vary", PrimitiveType::Int32, None),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(11))),
                RecordField::new("drop_me", Value::Scalar(ScalarValue::Float64(1.5))),
                RecordField::new("vary", Value::Array(ArrayValue::from_i32_vec(vec![3, 4]))),
            ]))
            .expect("row 0");
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(22))),
                RecordField::new("drop_me", Value::Scalar(ScalarValue::Float64(2.5))),
                RecordField::new("vary", Value::Array(ArrayValue::from_i32_vec(vec![5]))),
            ]))
            .expect("row 1");

        let root = unique_test_dir("remove_shared_standard_stman");
        std::fs::create_dir_all(&root).expect("create test dir");
        table
            .save(
                TableOptions::new(&root)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_data_manager_group("CustomSsm"),
            )
            .expect("save");
        let initial_spec = open(&root)
            .data_manager_spec(0)
            .expect("spec")
            .expect("ssm");
        assert!(root.join("table.f0i").exists());

        let mut writer = locked(&root, LockMode::AutoLocking);
        writer
            .remove_columns_preserving_managers(&["drop_me"])
            .expect("remove scalar column from StandardStMan");
        assert_eq!(writer.data_manager_info()[0].seq_nr, 0);
        assert_eq!(writer.data_manager_info()[0].name, "CustomSsm");
        assert_eq!(
            writer.data_manager_spec(0).expect("spec").expect("ssm"),
            initial_spec
        );
        assert!(root.join("table.f0i").exists());
        assert_eq!(
            writer
                .column_accessor("vary")
                .unwrap()
                .array_cells_owned_uncached(&[0, 1])
                .unwrap(),
            vec![
                Some(ArrayValue::from_i32_vec(vec![3, 4])),
                Some(ArrayValue::from_i32_vec(vec![5])),
            ]
        );

        writer
            .remove_columns_preserving_managers(&["vary"])
            .expect("remove indirect column from StandardStMan");
        drop(writer);
        assert!(!root.join("table.f0i").exists());
        let reopened = open(&root);
        assert_eq!(reopened.data_manager_info()[0].seq_nr, 0);
        assert_eq!(reopened.data_manager_info()[0].name, "CustomSsm");
        assert_eq!(reopened.data_manager_info()[0].columns, vec!["id"]);
        assert_eq!(
            reopened.data_manager_spec(0).expect("spec").expect("ssm"),
            initial_spec
        );
        assert!(reopened.single_rewrite_options().expect("opts").is_some());
        assert_eq!(
            reopened
                .column_accessor("id")
                .unwrap()
                .scalar_cells_owned_for_rows(&[0, 1])
                .unwrap(),
            vec![Some(ScalarValue::Int32(11)), Some(ScalarValue::Int32(22))]
        );
        std::fs::remove_dir_all(&root).expect("cleanup test dir");
    }

    #[test]
    fn failed_manager_replacement_rolls_back_files_and_keeps_handle_state_and_lock_counter() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("vary", PrimitiveType::Int32, None),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(7))),
                RecordField::new("vary", Value::Array(ArrayValue::from_i32_vec(vec![9, 10]))),
            ]))
            .expect("row 0");
        let root = unique_test_dir("rollback_manager_replacement");
        std::fs::create_dir_all(&root).expect("create test dir");
        table
            .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save");

        let modify_counter = || {
            crate::lock::LockFile::create_or_open(&root, false, 1.0, false)
                .expect("lock file")
                .read_sync_data()
                .expect("sync")
                .map_or(0, |sync| sync.modify_counter)
        };

        // Case 1: clean handle — failed apply() + successful restore() leaves disk
        // intact and does not mark `unpublished_write`, so unlock() does not bump `modify_counter`.
        let mut clean = locked(&root, LockMode::UserLocking);
        assert!(clean.lock(LockType::Write, 1).expect("write lock"));
        let dat_before = std::fs::read(root.join("table.dat")).expect("dat");
        let f0_before = std::fs::read(root.join("table.f0")).expect("f0");
        let f0i_before = std::fs::read(root.join("table.f0i")).expect("f0i");
        let counter_before = modify_counter();

        crate::storage::row_changes::FAIL_AFTER_UPDATES.set(Some(1));
        let failure = clean.remove_columns_preserving_managers(&["vary"]);
        crate::storage::row_changes::FAIL_AFTER_UPDATES.set(None);
        assert!(failure.is_err());

        assert_eq!(
            std::fs::read(root.join("table.dat")).expect("dat"),
            dat_before
        );
        assert_eq!(std::fs::read(root.join("table.f0")).expect("f0"), f0_before);
        assert_eq!(
            std::fs::read(root.join("table.f0i")).expect("f0i"),
            f0i_before
        );
        assert!(!clean.holds_unflushed_changes());
        assert_eq!(modify_counter(), counter_before);
        clean.unlock().expect("unlock clean");
        assert_eq!(modify_counter(), counter_before);
        drop(clean);

        // Case 2: dirty handle — failed apply() + restore() keeps pre-existing unsaved edits.
        let mut dirty = locked(&root, LockMode::UserLocking);
        assert!(dirty.lock(LockType::Write, 1).expect("write lock"));
        dirty
            .keywords_mut()
            .push(RecordField::new("k", Value::Scalar(ScalarValue::Int32(42))));
        assert!(dirty.holds_unflushed_changes());

        crate::storage::row_changes::FAIL_AFTER_UPDATES.set(Some(1));
        let failure = dirty.remove_columns_preserving_managers(&["vary"]);
        crate::storage::row_changes::FAIL_AFTER_UPDATES.set(None);
        assert!(failure.is_err());

        assert_eq!(
            std::fs::read(root.join("table.dat")).expect("dat"),
            dat_before
        );
        assert_eq!(std::fs::read(root.join("table.f0")).expect("f0"), f0_before);
        assert_eq!(
            std::fs::read(root.join("table.f0i")).expect("f0i"),
            f0i_before
        );
        assert!(dirty.holds_unflushed_changes());

        dirty.unlock().expect("unlock dirty");
        drop(dirty);
        std::fs::remove_dir_all(&root).expect("cleanup test dir");
    }
}
