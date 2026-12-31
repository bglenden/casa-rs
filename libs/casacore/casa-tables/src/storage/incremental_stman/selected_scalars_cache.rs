// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cache selected ISM scalars across repeated reads of several members.

use std::cell::RefCell;
use std::collections::VecDeque;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use casa_core::ScalarValue;

use super::{CasacoreDataType, ColumnDescContents, DataFile, StorageError};

// A small saved selection can span several multi-MS members. Retain those
// selections together so reading one member no longer evicts the previous
// member's scalars. A large selection keeps the same single entry as before.
const ISM_SELECTED_SCALAR_CACHE_BYTES: usize = 512 * 1024;
const ISM_SELECTED_SCALAR_CACHE_ENTRIES: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ColumnSchemaKey {
    name: String,
    data_type: CasacoreDataType,
    primitive_type: Option<casa_core::PrimitiveType>,
    is_array: bool,
    omits_implicit_zero: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Key {
    file_path: PathBuf,
    #[cfg(unix)]
    file_identity: (u64, u64),
    #[cfg(unix)]
    file_changed: (i64, i64),
    file_len: u64,
    file_modified: Option<SystemTime>,
    selected_rows: Vec<usize>,
    columns: Vec<ColumnSchemaKey>,
    preserve_defaults: bool,
}

#[derive(Debug, Clone)]
struct Entry {
    key: Key,
    values_by_column: Vec<Vec<Option<ScalarValue>>>,
    bytes: usize,
}

thread_local! {
    static ISM_SELECTED_SCALAR_ROWS_CACHE: RefCell<VecDeque<Entry>> =
        const { RefCell::new(VecDeque::new()) };
}

pub(super) fn key(
    file_path: &Path,
    col_descs: &[&ColumnDescContents],
    selected_rows: &[usize],
    preserve_defaults: bool,
) -> Result<Key, StorageError> {
    let metadata = DataFile::metadata(file_path)?;
    Ok(Key {
        file_path: file_path.to_path_buf(),
        #[cfg(unix)]
        file_identity: (metadata.dev(), metadata.ino()),
        #[cfg(unix)]
        file_changed: (metadata.ctime(), metadata.ctime_nsec()),
        file_len: metadata.len(),
        file_modified: metadata.modified().ok(),
        selected_rows: selected_rows.to_vec(),
        preserve_defaults,
        columns: col_descs
            .iter()
            .map(|col_desc| ColumnSchemaKey {
                name: col_desc.col_name.clone(),
                data_type: col_desc.data_type,
                primitive_type: col_desc.primitive_type,
                is_array: col_desc.is_array,
                omits_implicit_zero: col_desc.option & 2 != 0
                    && col_desc.scalar_default.explicit().is_none(),
            })
            .collect(),
    })
}

pub(super) fn get(
    key: &Key,
    target_col_idx: usize,
    expected_len: usize,
) -> Option<Vec<Option<ScalarValue>>> {
    ISM_SELECTED_SCALAR_ROWS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let index = cache.iter().position(|entry| &entry.key == key)?;
        if index != 0 {
            let entry = cache.remove(index).expect("cached key was found");
            cache.push_front(entry);
        }
        let values = cache.front()?.values_by_column.get(target_col_idx)?;
        (values.len() == expected_len).then(|| values.clone())
    })
}

pub(super) fn insert(key: Key, values_by_column: Vec<Vec<Option<ScalarValue>>>) {
    let value_bytes = values_by_column
        .capacity()
        .saturating_mul(size_of::<Vec<Option<ScalarValue>>>())
        .saturating_add(values_by_column.iter().fold(0usize, |acc, column| {
            let col_bytes = column
                .capacity()
                .saturating_mul(size_of::<Option<ScalarValue>>())
                .saturating_add(column.iter().fold(0usize, |s, value| match value {
                    Some(ScalarValue::String(text)) => s.saturating_add(text.capacity()),
                    _ => s,
                }));
            acc.saturating_add(col_bytes)
        }));
    let key_bytes = key
        .file_path
        .capacity()
        .saturating_add(
            key.selected_rows
                .capacity()
                .saturating_mul(size_of::<usize>()),
        )
        .saturating_add(
            key.columns
                .capacity()
                .saturating_mul(size_of::<ColumnSchemaKey>()),
        )
        .saturating_add(
            key.columns
                .iter()
                .fold(0usize, |acc, col| acc.saturating_add(col.name.capacity())),
        );
    let bytes = value_bytes.saturating_add(key_bytes);
    ISM_SELECTED_SCALAR_ROWS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(existing) = cache.iter().position(|entry| entry.key == key) {
            cache.remove(existing);
        }
        let mut retained: usize = cache
            .iter()
            .fold(0usize, |acc, entry| acc.saturating_add(entry.bytes));
        while cache.len() >= ISM_SELECTED_SCALAR_CACHE_ENTRIES
            || retained.saturating_add(bytes) > ISM_SELECTED_SCALAR_CACHE_BYTES
        {
            let Some(removed) = cache.pop_back() else {
                break;
            };
            retained = retained.saturating_sub(removed.bytes);
        }
        cache.push_front(Entry {
            key,
            values_by_column,
            bytes,
        });
    });
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordValue};
    use std::fs::{File, FileTimes};
    use std::io::Write;

    #[test]
    fn rereads_a_cached_member_after_a_timestamp_preserving_update() {
        let root = tempfile::tempdir().unwrap();
        let first = root.path().join("first");
        let second = root.path().join("second");
        std::fs::write(&first, [1]).unwrap();
        std::fs::write(&second, [2]).unwrap();
        let cache_key = |path: &Path| key(path, &[], &[0], false).unwrap();
        let saved_first = cache_key(&first);
        let saved_second = cache_key(&second);
        insert(saved_first.clone(), vec![vec![Some(ScalarValue::Int32(1))]]);
        insert(
            saved_second.clone(),
            vec![vec![Some(ScalarValue::Int32(2))]],
        );
        assert_eq!(
            get(&saved_first, 0, 1),
            Some(vec![Some(ScalarValue::Int32(1))])
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
        let mut file = File::options().write(true).open(&first).unwrap();
        file.write_all(&[3]).unwrap();
        file.set_times(FileTimes::new().set_modified(saved_first.file_modified.unwrap()))
            .unwrap();
        let current_first = cache_key(&first);
        assert_eq!(saved_first.file_modified, current_first.file_modified);
        assert_eq!(saved_first.file_len, current_first.file_len);
        assert!(get(&current_first, 0, 1).is_none());
        assert_eq!(
            get(&cache_key(&second), 0, 1),
            Some(vec![Some(ScalarValue::Int32(2))])
        );
    }

    #[test]
    fn distinguishes_column_omission_metadata_and_deduplicates_inserts() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("schema.f0");
        std::fs::write(&path, [1, 2, 3, 4]).unwrap();

        let base = ColumnDescContents {
            class_name: "ScalarColumnDesc<Int>".into(),
            col_name: "A".into(),
            comment: String::new(),
            data_manager_type: "IncrementalStMan".into(),
            data_manager_group: "ISM".into(),
            data_type: CasacoreDataType::TpInt,
            option: 0,
            nrdim: 0,
            shape: vec![],
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(PrimitiveType::Int32),
        };
        let mut undef = base.clone();
        undef.option = 2;

        let k_base = key(&path, &[&base], &[0], false).unwrap();
        let k_undef = key(&path, &[&undef], &[0], false).unwrap();
        assert_ne!(k_base, k_undef);

        insert(k_base.clone(), vec![vec![Some(ScalarValue::Int32(0))]]);
        assert!(get(&k_undef, 0, 1).is_none());

        // Re-inserting under the same key replaces instead of duplicating.
        insert(k_base.clone(), vec![vec![Some(ScalarValue::Int32(9))]]);
        assert_eq!(get(&k_base, 0, 1), Some(vec![Some(ScalarValue::Int32(9))]));
        ISM_SELECTED_SCALAR_ROWS_CACHE.with(|cache| {
            let matches = cache.borrow().iter().filter(|e| e.key == k_base).count();
            assert_eq!(matches, 1);
        });
    }
}
