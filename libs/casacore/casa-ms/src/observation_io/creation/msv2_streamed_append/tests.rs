// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs;
use std::io;
use std::os::unix::fs::symlink;

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, TableSchema};

use super::*;

#[test]
fn new_append_stages_cannot_overlap_inputs_or_replace_an_existing_destination() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("original");
    let donor = root.path().join("donor");
    let existing = root.path().join("existing");
    for (path, marker) in [(&old, "old"), (&donor, "donor"), (&existing, "keep")] {
        fs::create_dir(path).unwrap();
        fs::write(path.join("sentinel"), marker).unwrap();
    }
    let existing_alias = root.path().join("existing-alias");
    symlink(&existing, &existing_alias).unwrap();
    let alias = root.path().join("alias");
    symlink(&old, &alias).unwrap();
    let donor_alias = root.path().join("donor-alias");
    symlink(&donor, &donor_alias).unwrap();
    let old_child = old.join("stage");
    let donor_child = donor.join("stage");
    let aliased_old_child = alias.join("stage");
    let aliased_donor_child = donor_alias.join("stage");
    let reserve = |_: &'static str, _: usize| -> Result<(), ObservationError> {
        panic!("an unsafe destination must fail before opening the copy")
    };

    for (result, reason) in [
        (copy_tree(&old, &existing), "destination already exists"),
        (
            copy_tree(&old, &existing_alias),
            "destination already exists",
        ),
        (copy_tree(&old, &old_child), "lies inside input directory"),
        (
            copy_tree(&old, &aliased_old_child),
            "lies inside input directory",
        ),
        (
            merge(&old, &donor, &existing, reserve),
            "destination already exists",
        ),
        (
            merge(&old, &donor, &old_child, reserve),
            "lies inside input directory",
        ),
        (
            merge(&old, &donor, &donor_child, reserve),
            "lies inside input directory",
        ),
        (
            merge(&old, &donor_alias, &aliased_donor_child, reserve),
            "lies inside input directory",
        ),
    ] {
        assert!(result.unwrap_err().to_string().contains(reason), "{reason}");
    }
    for (path, marker) in [(&old, "old"), (&donor, "donor"), (&existing, "keep")] {
        assert_eq!(fs::read_to_string(path.join("sentinel")).unwrap(), marker);
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }
}

#[test]
fn private_copy_follows_directory_links_only_when_they_do_not_alias_the_stage_or_cycle() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let linked = root.path().join("linked");
    fs::create_dir(&source).unwrap();
    fs::create_dir(&linked).unwrap();
    fs::write(linked.join("sentinel"), b"original").unwrap();
    fs::write(linked.join("table.lock"), b"lock").unwrap();
    symlink(&linked, source.join("directory-link")).unwrap();
    symlink(linked.join("sentinel"), source.join("file-link")).unwrap();

    let nested = linked.join("nested-stage");
    let error = copy_tree(&source, &nested).unwrap_err();
    assert!(error.to_string().contains("lies inside input directory"));
    assert!(!nested.exists());

    let target = root.path().join("safe-stage");
    copy_tree(&source, &target).unwrap();
    assert_eq!(
        fs::read(target.join("directory-link/sentinel")).unwrap(),
        b"original"
    );
    assert_eq!(fs::read(target.join("file-link")).unwrap(), b"original");
    assert!(!target.join("directory-link/table.lock").exists());
    assert!(linked.join("table.lock").is_file());

    symlink(&source, linked.join("cycle")).unwrap();
    let cyclic = root.path().join("cycle-stage");
    assert!(
        copy_tree(&source, &cyclic)
            .unwrap_err()
            .to_string()
            .contains("directory cycle")
    );
    assert!(!cyclic.exists());
    assert_eq!(fs::read(linked.join("sentinel")).unwrap(), b"original");
}

#[test]
fn scratch_initialization_refuses_its_cell_bytes_when_only_the_base_copy_fits() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("private.ms");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("KEY", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "KEY",
            Value::Scalar(ScalarValue::Int32(7)),
        )]))
        .unwrap();
    table.save(TableOptions::new(&path)).unwrap();
    let control = path.join("table.dat");
    let before = fs::read(&control).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = requests.clone();
    let refused = initialize_scratch(&path, [true, true], &[2, 3], move |phase, bytes| {
        observed.lock().unwrap().push((phase, bytes));
        if phase == "copying existing simulated observations" {
            Ok(())
        } else {
            Err(ObservationError::Storage(Box::new(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "only the base copy fits",
            ))))
        }
    })
    .unwrap_err();
    let ObservationError::Storage(error) = refused else {
        panic!("expected the caller's typed refusal");
    };
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::OutOfMemory
    );
    let calls = requests.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].1 > 0);
    assert_eq!(
        calls[1],
        ("initializing appended simulator scratch columns", 48)
    );
    assert_eq!(fs::read(&control).unwrap(), before);

    for (shape, reason) in [
        ([i32::MAX as usize, i32::MAX as usize], "size overflows"),
        ([i32::MAX as usize + 1, 1], "dimensions exceed"),
    ] {
        let refused = initialize_scratch(&path, [true, false], &shape, |_, _| -> Result<(), _> {
            panic!("an invalid shape must be refused before admission");
        })
        .unwrap_err();
        assert!(refused.to_string().contains(reason));
    }
    assert_eq!(fs::read(&control).unwrap(), before);
}
