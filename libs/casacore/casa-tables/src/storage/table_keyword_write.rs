// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use casa_core::RecordValue;

use super::table_control::{TableDatResult, read_table_dat_dispatch, serialize_table_dat};
use super::{StorageError, TABLE_CONTROL_FILE};
use crate::publication::check_write_access;
use crate::table_path::stored_table_dat_keywords;

const STAGED_PREFIX: &str = "table.dat_tmp.";
const STAGED_RANDOM_LEN: usize = 12;

fn verify_private_regular_control(path: &Path) -> Result<Metadata, StorageError> {
    let metadata = path.symlink_metadata()?;
    if !metadata.is_file() {
        return Err(StorageError::FormatMismatch(
            "atomic keyword save needs a regular table.dat".into(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

        if metadata.nlink() != 1 {
            return Err(StorageError::FormatMismatch(
                "atomic keyword save refuses hard-linked table.dat".into(),
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let opened = file.metadata()?;
        if !opened.is_file()
            || opened.nlink() != 1
            || opened.dev() != metadata.dev()
            || opened.ino() != metadata.ino()
        {
            return Err(StorageError::FormatMismatch(
                "table.dat changed during atomic keyword save".into(),
            ));
        }
    }
    check_write_access(path)?;
    Ok(metadata)
}

fn verify_same_private_control(path: &Path, expected: &Metadata) -> Result<(), StorageError> {
    let current = path.symlink_metadata()?;
    let same = current.is_file();
    #[cfg(unix)]
    let same = {
        use std::os::unix::fs::MetadataExt;
        same && current.nlink() == 1
            && current.dev() == expected.dev()
            && current.ino() == expected.ino()
    };
    #[cfg(not(unix))]
    let _ = expected;
    if !same {
        return Err(StorageError::FormatMismatch(
            "table.dat changed during atomic keyword save".into(),
        ));
    }
    Ok(())
}

pub(crate) fn save_keywords(
    table: &Path,
    keywords: &RecordValue,
    sync: fn(&File) -> io::Result<()>,
) -> Result<(), StorageError> {
    let path = table.join(TABLE_CONTROL_FILE);
    let metadata = verify_private_regular_control(&path)?;
    let TableDatResult::Plain(mut contents) = read_table_dat_dispatch(&path)? else {
        return Err(StorageError::FormatMismatch(
            "atomic keyword save is only supported for PlainTable storage".into(),
        ));
    };
    let rows = contents.effective_row_count(table, None);
    contents.set_row_count(rows);
    contents.table_desc.table_keywords = keywords.clone();
    let bytes = serialize_table_dat(&stored_table_dat_keywords(&contents, table))?;
    let mut staged = tempfile::Builder::new()
        .prefix(STAGED_PREFIX)
        .rand_bytes(STAGED_RANDOM_LEN)
        .tempfile_in(table)?;
    staged.write_all(&bytes)?;
    staged.as_file().set_permissions(metadata.permissions())?;
    sync(staged.as_file())?;
    verify_same_private_control(&path, &metadata)?;
    staged.persist(&path).map_err(|error| error.error)?;
    crate::bump_write_epoch();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnSchema, Table, TableOptions, TableSchema};
    use casa_core::{PrimitiveType, RecordField, ScalarValue, Value};

    fn write_plain_table(dir: &Path) {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        table.save(TableOptions::new(dir)).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn save_keywords_rejects_symlink_and_hardlink_table_dat() {
        let dir = tempfile::tempdir().unwrap();
        let linked = dir.path().join("hardlinked.tbl");
        write_plain_table(&linked);
        let alias = dir.path().join("alias.dat");
        std::fs::hard_link(linked.join(TABLE_CONTROL_FILE), &alias).unwrap();
        let mut kw = RecordValue::default();
        kw.upsert("K", Value::Scalar(ScalarValue::Int32(9)));
        let err = save_keywords(&linked, &kw, File::sync_all).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        let sym = dir.path().join("symlinked.tbl");
        write_plain_table(&sym);
        let backing = dir.path().join("backing.dat");
        std::fs::rename(sym.join(TABLE_CONTROL_FILE), &backing).unwrap();
        std::os::unix::fs::symlink(&backing, sym.join(TABLE_CONTROL_FILE)).unwrap();
        let err = save_keywords(&sym, &kw, File::sync_all).unwrap_err();
        assert!(
            matches!(err, StorageError::FormatMismatch(msg) if msg.contains("regular table.dat"))
        );
    }

    #[test]
    fn save_keywords_bumps_write_epoch_and_persists_keywords() {
        let dir = tempfile::tempdir().unwrap();
        let table_dir = dir.path().join("plain.tbl");
        write_plain_table(&table_dir);
        let mut kw = RecordValue::default();
        kw.upsert("TAG", Value::Scalar(ScalarValue::Int32(42)));
        let before = crate::write_epoch();
        save_keywords(&table_dir, &kw, File::sync_all).unwrap();
        assert!(crate::write_epoch() > before);
        let reopened = Table::open_metadata_only(TableOptions::new(&table_dir)).unwrap();
        assert_eq!(
            reopened.keywords().get("TAG"),
            Some(&Value::Scalar(ScalarValue::Int32(42)))
        );
    }
}
