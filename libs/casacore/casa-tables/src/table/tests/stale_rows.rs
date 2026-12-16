// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writes to a table whose `table.dat` trails its published rows (#880).
//!
//! casacore publishes added rows in `table.lock`'s sync data and rewrites
//! `table.dat` only at its next full write, at the latest when it closes the
//! table. CASA 6.7.6's simulator aborts that close after a mosaic predict,
//! leaving `table.dat` with fewer rows than its storage managers hold.
//! casa-rs opens such a table with the published rows. casacore refuses the table ("TiledStMan::headerFileGet: mismatch in
//! #row") once `table.dat`, or the sync data, gives a count its storage
//! managers do not hold. These laws hold every write to that standard:
//! - a partial save brings `table.dat` up to the rows on disk;
//! - a partial save refuses a handle whose rows were added or removed and
//!   not saved, and leaves the disk as it was;
//! - a metadata-only save repairs the count from the disk, whatever the
//!   handle holds in memory;
//! - a write lock that saw no rewrite of `table.dat` keeps the rows it
//!   found published, while a full save that removes rows publishes fewer.

use std::path::Path;

use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};

use super::table_array;
use crate::lock::{LockFile, SyncData, TableWriteLock};
use crate::schema::{ColumnSchema, TableSchema};
use crate::storage::table_control::{
    TableDatContents, TableDatResult, read_table_dat_dispatch, write_ref_table_dat, write_table_dat,
};
use crate::table::{DataManagerKind, Table, TableError, TableOptions};
use crate::{LockMode, LockOptions, LockType};

/// The rows the aborted process persisted in the storage managers and
/// published, and the rows its stale `table.dat` still gives.
const ROWS: u64 = 4;
const STALE_ROWS: u64 = 1;

fn cell(value: f32) -> Value {
    Value::Array(ArrayValue::Complex32(
        ndarray::ArrayD::from_shape_vec(vec![2, 2], vec![Complex32::new(value, 0.0); 4])
            .expect("2x2 cell"),
    ))
}

fn row(value: f32) -> RecordValue {
    RecordValue::new(vec![RecordField::new("DATA", cell(value))])
}

fn table_dat(root: &Path) -> TableDatContents {
    match read_table_dat_dispatch(&root.join(crate::storage::TABLE_CONTROL_FILE))
        .expect("read table.dat")
    {
        TableDatResult::Plain(contents) => contents,
        _ => panic!("a plain table"),
    }
}

/// `table.dat`'s two row counts, the Table header's and the ColumnSet's.
fn table_dat_rows(root: &Path) -> (u64, u64) {
    let contents = table_dat(root);
    (contents.nrrow, contents.column_set.nrrow)
}

fn published_rows(root: &Path) -> u64 {
    let lock = LockFile::create_or_open(root, false, 5.0, false).expect("table.lock");
    lock.read_sync_data()
        .expect("read sync")
        .expect("sync data")
        .nrrow
}

/// A `TiledShapeStMan` table at `root` left as CASA's simulator leaves an
/// MS: its storage managers hold [`ROWS`] rows and its sync data publishes
/// them, while `table.dat` gives [`STALE_ROWS`] in both counts.
fn stale_table(root: &Path) {
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "DATA",
        PrimitiveType::Complex32,
        Some(2),
    )])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for value in 0..ROWS {
        table.add_row(row(value as f32)).expect("append a row");
    }
    table
        .save(TableOptions::new(root).with_data_manager(DataManagerKind::TiledShapeStMan))
        .expect("save the tiled table");
    leave_stale_descriptor(root);
}

fn leave_stale_descriptor(root: &Path) {
    let mut stale = table_dat(root);
    let managers = stale.column_set.data_managers.len();
    let columns = u32::try_from(stale.table_desc.columns.len()).expect("column count");
    stale.nrrow = STALE_ROWS;
    stale.column_set.nrrow = STALE_ROWS;
    write_table_dat(&root.join(crate::storage::TABLE_CONTROL_FILE), &stale)
        .expect("write the stale table.dat");
    let lock = LockFile::create_or_open(root, false, 5.0, false).expect("table.lock");
    let mut sync = lock
        .read_sync_data()
        .expect("read sync")
        .unwrap_or_else(SyncData::new);
    sync.record_write(ROWS, columns, true, &vec![true; managers]);
    lock.write_sync_data(&sync).expect("publish the rows");
}

#[test]
fn encoded_append_uses_the_published_rows_of_both_tables() {
    let scratch = tempfile::tempdir().unwrap();
    let target = scratch.path().join("target");
    let donor = scratch.path().join("donor");
    stale_table(&target);
    stale_table(&donor);
    let mut guard = TableWriteLock::acquire_to_reread(&target, 1).unwrap();
    let writer = Table::open(TableOptions::new(&target)).unwrap();
    let reader = Table::open(TableOptions::new(&donor)).unwrap();
    let encoded = writer
        .plan_encoded_array_append(&reader, &["DATA"])
        .unwrap();
    assert_eq!(encoded.columns().collect::<Vec<_>>(), ["DATA"]);
    let records = vec![RecordValue::default(); reader.row_count()];
    let mut append = writer
        .prepare_record_append_with_options(
            &records,
            crate::RecordAppendOptions {
                encoded_arrays: Some(&encoded),
                ..Default::default()
            },
            &mut guard,
        )
        .unwrap();
    append.publish().unwrap();
    append.synchronize().unwrap();
    let reopened = Table::open(TableOptions::new(&target)).unwrap();
    assert_eq!(table_dat_rows(&target), (2 * ROWS, 2 * ROWS));
    assert_eq!(published_rows(&target), 2 * ROWS);
    for index in 0..reopened.row_count() {
        assert_eq!(
            table_array(&reopened, index, "DATA").unwrap(),
            table_array(&reader, index % reader.row_count(), "DATA").unwrap()
        );
    }
    assert_eq!(table_dat_rows(&donor), (STALE_ROWS, STALE_ROWS));
}

#[test]
fn zero_sync_rows_fall_back_to_the_outer_table_header() {
    let scratch = tempfile::tempdir().expect("scratch");
    let root = scratch.path().join("table.tab");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "DATA",
        PrimitiveType::Complex32,
        Some(2),
    )])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    table.add_row(row(0.0)).expect("append first row");
    table.add_row(row(1.0)).expect("append second row");
    let options = TableOptions::new(&root).with_data_manager(DataManagerKind::TiledShapeStMan);
    table.save(options.clone()).expect("save two rows");
    let mut stale = table_dat(&root);
    stale.column_set.nrrow = 4;
    write_table_dat(&root.join(crate::storage::TABLE_CONTROL_FILE), &stale)
        .expect("write a stale ColumnSet count");
    let lock = LockFile::create_or_open(&root, false, 5.0, false).expect("table.lock");
    let mut sync = SyncData::new();
    sync.record_write(0, 1, true, &[true]);
    lock.write_sync_data(&sync).expect("publish zero");
    drop(lock);

    assert_eq!(table_dat_rows(&root), (2, 4));
    assert_eq!(published_rows(&root), 0);
    let table = Table::open(options.clone()).expect("open from the Table header");
    assert_eq!(table.row_count(), 2);
    assert_eq!(table.rows().expect("materialize the rows").len(), 2);
    table.save_metadata_only(options).expect("save metadata");
    assert_eq!(table_dat_rows(&root), (2, 2));
}

#[test]
fn reference_reads_rows_published_beyond_its_parent_descriptor() {
    let scratch = tempfile::tempdir().expect("scratch");
    let parent = scratch.path().join("parent.tab");
    let reference = scratch.path().join("reference.tab");
    stale_table(&parent);

    let main = Table::open(TableOptions::new(&parent)).expect("open parent");
    assert_eq!(main.row_count(), ROWS as usize);
    main.select_rows(&[3, 1])
        .expect("select published rows")
        .save(TableOptions::new(&reference))
        .expect("save reference");
    drop(main);

    let parent_files = ["table.dat", "table.lock"].map(|name| parent.join(name));
    let before = parent_files
        .each_ref()
        .map(|file| std::fs::read(file).unwrap());
    let view = Table::open(TableOptions::new(&reference)).expect("open saved reference");
    assert_eq!(view.row_count(), 2);
    for (index, expected) in [3.0, 1.0].into_iter().enumerate() {
        let ArrayValue::Complex32(values) = table_array(&view, index, "DATA").unwrap() else {
            panic!("read the complex array");
        };
        assert!(
            values
                .iter()
                .all(|value| *value == Complex32::new(expected, 0.0))
        );
    }
    assert_eq!(view.rows().expect("materialize reference rows").len(), 2);
    drop(view);
    assert_eq!(
        parent_files
            .each_ref()
            .map(|file| std::fs::read(file).unwrap()),
        before
    );
    assert_eq!(table_dat_rows(&parent), (STALE_ROWS, STALE_ROWS));
    assert_eq!(published_rows(&parent), ROWS);

    let malformed = scratch.path().join("malformed.tab");
    std::fs::create_dir(&malformed).expect("malformed reference directory");
    let control = crate::storage::TABLE_CONTROL_FILE;
    let TableDatResult::Ref(mut reference_data) =
        read_table_dat_dispatch(&reference.join(control)).expect("reference descriptor")
    else {
        panic!("saved reference descriptor");
    };
    reference_data.row_map[0] = ROWS;
    write_ref_table_dat(&malformed.join(control), &reference_data).expect("save invalid row index");
    assert!(matches!(
        Table::open(TableOptions::new(&malformed)),
        Err(TableError::Storage(message)) if message.contains("beyond its parent (4 rows)")
    ));

    let lock = LockFile::create_or_open(&parent, false, 5.0, false).expect("table.lock");
    let mut sync = lock.read_sync_data().unwrap().unwrap();
    sync.nrrow = ROWS - 1;
    lock.write_sync_data(&sync)
        .expect("publish a shorter parent");
    drop(lock);
    assert!(matches!(
        Table::open(TableOptions::new(&reference)),
        Err(TableError::Storage(message)) if message.contains("beyond its parent (3 rows)")
    ));
}

#[test]
fn reference_whole_column_fallbacks_read_the_published_parent_rows() {
    let scratch = tempfile::tempdir().expect("scratch");
    let backing = scratch.path().join("backing.tab");
    let parent = scratch.path().join("parent.tab");
    let reference = scratch.path().join("reference.tab");
    let scalar = ColumnSchema::scalar("VALUE", PrimitiveType::Int32);
    let mut source = Table::with_schema(TableSchema::new(vec![scalar.clone()]).unwrap());
    let mut main = Table::with_schema(
        TableSchema::new(vec![
            scalar,
            ColumnSchema::array_variable("LABEL", PrimitiveType::String, Some(1)),
        ])
        .unwrap(),
    );
    for index in 0..ROWS {
        let stored = ScalarValue::Int32(40 + index as i32);
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "VALUE",
                Value::Scalar(stored),
            )]))
            .expect("append backing row");
        let label = ArrayValue::String(ndarray::arr1(&[format!("row {index}")]).into_dyn());
        main.add_row(RecordValue::new(vec![
            RecordField::new("VALUE", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("LABEL", Value::Array(label)),
        ]))
        .expect("append parent row");
    }
    source
        .save(TableOptions::new(&backing))
        .expect("save backing table");
    main.bind_forward_column("VALUE", &backing)
        .expect("bind virtual scalar");
    main.save(TableOptions::new(&parent).with_data_manager(DataManagerKind::StandardStMan))
        .expect("save parent");
    drop(main);
    leave_stale_descriptor(&parent);
    let main = Table::open(TableOptions::new(&parent)).expect("open parent");
    main.select_rows(&[3])
        .expect("select a published row")
        .save(TableOptions::new(&reference))
        .expect("save reference");
    let view = Table::open(TableOptions::new(&reference)).expect("open saved reference");
    let expected_scalar = ScalarValue::Int32(43);
    let expected_array = ArrayValue::String(ndarray::arr1(&["row 3".into()]).into_dyn());
    let selected = (
        view.column_accessor("VALUE")
            .expect("virtual scalar")
            .scalar_cells_owned_for_rows(&[0]),
        table_array(&view, 0, "LABEL").cloned(),
    );
    assert!(
        matches!(&selected, (Ok(scalar), Ok(array))
            if scalar.as_slice() == [Some(expected_scalar.clone())] && array == &expected_array),
        "selected whole-column fallbacks returned {selected:?}",
    );
    let rows = view.rows().expect("materialize published row");
    assert_eq!(rows[0].get("VALUE"), Some(&Value::Scalar(expected_scalar)));
    assert_eq!(rows[0].get("LABEL"), Some(&Value::Array(expected_array)));
}

/// An unsaved change to the rows of an open table.
#[derive(Debug, Clone, Copy)]
enum Reshape {
    Append,
    Removal,
    RemovalThenAppend,
}

const RESHAPES: [Reshape; 3] = [
    Reshape::Append,
    Reshape::Removal,
    Reshape::RemovalThenAppend,
];

fn reshape(table: &mut Table, how: Reshape) {
    match how {
        Reshape::Append => table.add_row(row(9.0)).expect("append"),
        Reshape::Removal => table.remove_rows(&[3]).expect("remove row 3"),
        Reshape::RemovalThenAppend => {
            table.remove_rows(&[0]).expect("remove row 0");
            table.add_row(row(9.0)).expect("append");
        }
    }
}

/// The partial in-place saves: of selected rows, and of the two column
/// installations.
#[derive(Debug, Clone, Copy)]
enum PartialSave {
    SelectedRows,
    TiledColumnClone,
    TiledShapeColumn,
}

const PARTIAL_SAVES: [PartialSave; 3] = [
    PartialSave::SelectedRows,
    PartialSave::TiledColumnClone,
    PartialSave::TiledShapeColumn,
];

/// Run `how` on `table`, setting row 2 of DATA first for a selected-row
/// save and adding the installed column to the schema for an installation.
fn partial_save(table: &mut Table, how: PartialSave) -> Result<(), TableError> {
    let array_column =
        |name: &str| ColumnSchema::array_variable(name, PrimitiveType::Complex32, Some(2));
    match how {
        PartialSave::SelectedRows => {
            {
                let mut prepared = table.row_accessor_mut().prepare(&["DATA"])?;
                prepared.seek(2)?;
                prepared.set_value_at(0, cell(20.0))?;
            }
            table.prepare_write().save_selected_rows(&["DATA"], &[2])
        }
        PartialSave::TiledColumnClone => {
            table.add_column(array_column("MODEL"), None)?;
            table
                .prepare_write()
                .add_tiled_column_clone("DATA", "MODEL", "TiledModel")
        }
        PartialSave::TiledShapeColumn => {
            table.add_column(array_column("CORRECTED"), None)?;
            table
                .prepare_write()
                .add_tiled_shape_column("CORRECTED", &[], None)
        }
    }
}

/// Each partial save on the stale table, under casacore's write lock, brings
/// `table.dat` up to the rows on disk and publishes them, and the rows read
/// back. A selected-row save once wrote the stale count back (#880).
#[test]
fn a_partial_save_keeps_the_rows_a_stale_table_dat_lacks() {
    for how in PARTIAL_SAVES {
        let directory = tempfile::tempdir().expect("tempdir");
        let root = directory.path();
        stale_table(root);
        let mut write_lock = TableWriteLock::acquire(root, 1).expect("casacore's write lock");
        let mut table = write_lock
            .open_table(TableOptions::new(root))
            .expect("open the stale table under its write lock");
        assert_eq!(table.row_count() as u64, ROWS, "the published rows");
        write_lock.record_write();
        partial_save(&mut table, how).unwrap_or_else(|error| panic!("{how:?}: {error}"));
        write_lock.release().expect("publish the write");

        assert_eq!(table_dat_rows(root), (ROWS, ROWS), "{how:?}");
        assert_eq!(published_rows(root), ROWS, "{how:?}");
        let reopened = Table::open(TableOptions::new(root)).expect("reopen");
        assert_eq!(reopened.row_count() as u64, ROWS, "{how:?}");
        if matches!(how, PartialSave::SelectedRows) {
            let ArrayValue::Complex32(values) = table_array(&reopened, 2, "DATA").unwrap() else {
                panic!("DATA is complex")
            };
            assert_eq!(values[[0, 0]], Complex32::new(20.0, 0.0));
        }
    }
}

/// A partial save refuses a handle with unsaved row additions or removals,
/// a removal followed by an append among them, whose count matches the disk
/// while its rows do not, and writes nothing. The write lock, which recorded
/// a write before the refusal, then keeps the published rows: the save once
/// raised `table.dat` to this handle's count, rows that were never written.
#[test]
fn a_partial_save_refuses_unsaved_row_changes() {
    for how in PARTIAL_SAVES {
        for change in RESHAPES {
            let directory = tempfile::tempdir().expect("tempdir");
            let root = directory.path();
            stale_table(root);
            let mut write_lock = TableWriteLock::acquire(root, 1).expect("casacore's write lock");
            let mut table = write_lock
                .open_table(TableOptions::new(root))
                .expect("open the stale table under its write lock");
            reshape(&mut table, change);
            write_lock.record_write();
            let refused = partial_save(&mut table, how)
                .expect_err(&format!("{how:?} after {change:?} must be refused"));
            assert!(
                refused.to_string().contains("rows were added or removed"),
                "{how:?} after {change:?}: {refused}"
            );
            write_lock.release().expect("publish the write");

            assert_eq!(
                table_dat_rows(root),
                (STALE_ROWS, STALE_ROWS),
                "{how:?} after {change:?} left table.dat as it was"
            );
            assert_eq!(published_rows(root), ROWS, "{how:?} after {change:?}");
            let reopened = Table::open(TableOptions::new(root)).expect("reopen");
            assert_eq!(
                reopened.row_count() as u64,
                ROWS,
                "{how:?} after {change:?}"
            );
        }
    }
}

/// A full save to the table's own directory makes its rows the disk's
/// again, so a partial save after it is admitted.
#[test]
fn a_partial_save_after_a_full_save_is_admitted() {
    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path();
    stale_table(root);
    let mut table = Table::open(TableOptions::new(root)).expect("open the stale table");
    reshape(&mut table, Reshape::Append);
    table
        .save(TableOptions::new(root).with_data_manager(DataManagerKind::TiledShapeStMan))
        .expect("save the whole table");
    partial_save(&mut table, PartialSave::SelectedRows).expect("save row 2 in place");
    assert_eq!(table_dat_rows(root), (ROWS + 1, ROWS + 1));
}

/// A metadata-only save writes no rows, so it is never refused: it brings
/// `table.dat` up to the rows the sync data publishes, never to the count
/// of a handle holding unsaved rows, which it once wrote.
#[test]
fn a_metadata_only_save_repairs_the_rows_from_the_disk() {
    for change in RESHAPES {
        let directory = tempfile::tempdir().expect("tempdir");
        let root = directory.path();
        stale_table(root);
        let mut table = Table::open(TableOptions::new(root)).expect("open the stale table");
        reshape(&mut table, change);
        table.keywords_mut().upsert(
            "REPAIRED",
            Value::Scalar(casa_core::ScalarValue::Bool(true)),
        );
        let mut write_lock = TableWriteLock::acquire(root, 1).expect("casacore's write lock");
        write_lock.record_write();
        table
            .save_metadata_with_write_lock(TableOptions::new(root), &write_lock)
            .expect("save the keywords");
        write_lock.release().expect("publish the write");

        assert_eq!(table_dat_rows(root), (ROWS, ROWS), "after {change:?}");
        assert_eq!(published_rows(root), ROWS, "after {change:?}");
        let reopened = Table::open(TableOptions::new(root)).expect("reopen");
        assert_eq!(reopened.row_count() as u64, ROWS, "after {change:?}");
        assert!(reopened.keywords().get("REPAIRED").is_some());
    }
}

/// A write lock released with a write recorded but `table.dat` untouched,
/// as by an empty or abandoned mutation session, keeps the rows published
/// before; it once published the stale file's count.
#[test]
fn a_write_lock_that_rewrote_nothing_keeps_the_published_rows() {
    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path();
    stale_table(root);
    let mut write_lock = TableWriteLock::acquire(root, 1).expect("casacore's write lock");
    write_lock.record_write();
    write_lock.release().expect("publish the write");
    assert_eq!(table_dat_rows(root), (STALE_ROWS, STALE_ROWS));
    assert_eq!(published_rows(root), ROWS);
    let reopened = Table::open(TableOptions::new(root)).expect("reopen");
    assert_eq!(reopened.row_count() as u64, ROWS);
}

/// A full save that removes rows under the write lock rewrites `table.dat`,
/// and its fewer rows are published: keeping the rows published before
/// applies only when the file's bytes are unchanged.
#[test]
fn a_full_save_that_removes_rows_publishes_fewer() {
    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path();
    stale_table(root);
    let mut table = Table::open(TableOptions::new(root)).expect("open the stale table");
    table.remove_rows(&[0, 1]).expect("remove two rows");
    let write_lock = TableWriteLock::acquire(root, 1).expect("casacore's write lock");
    table
        .save_with_write_lock(
            TableOptions::new(root).with_data_manager(DataManagerKind::TiledShapeStMan),
            Some(&write_lock),
        )
        .expect("save the whole table");
    write_lock.release().expect("publish the write");
    assert_eq!(table_dat_rows(root), (ROWS - 2, ROWS - 2));
    assert_eq!(published_rows(root), ROWS - 2);
    let reopened = Table::open(TableOptions::new(root)).expect("reopen");
    assert_eq!(reopened.row_count() as u64, ROWS - 2);
}

/// A handle's own write lock keeps the published rows when its saves fail
/// before they rewrite `table.dat`: here every data file is a directory, so
/// the partial save fails, and so does the save the handle makes when it is
/// dropped with its change unsaved, before it publishes. The publication
/// once announced the stale file's count.
#[test]
fn a_locked_handle_whose_saves_fail_keeps_the_published_rows() {
    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path();
    stale_table(root);
    let mut table = Table::open_with_lock(
        TableOptions::new(root),
        LockOptions::new(LockMode::UserLocking),
    )
    .expect("open the stale table with locking");
    assert!(table.lock(LockType::Write, 1).expect("lock"));
    assert_eq!(table.row_count() as u64, ROWS);
    for entry in std::fs::read_dir(root).expect("list the table") {
        let path = entry.expect("table entry").path();
        let is_data_file = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("table.f"));
        if is_data_file && path.is_file() {
            std::fs::remove_file(&path).expect("remove a data file");
            std::fs::create_dir(&path).expect("replace it with a directory");
        }
    }
    assert!(
        partial_save(&mut table, PartialSave::SelectedRows).is_err(),
        "the save must fail"
    );
    drop(table);
    assert_eq!(published_rows(root), ROWS);
}
