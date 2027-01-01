// SPDX-License-Identifier: LGPL-3.0-or-later
//! Route bounded column projections to the physical backing tables.

use super::table_control::ConcatTableDatContents;
use super::*;

impl CompositeStorage {
    pub(super) fn load_concat_metadata_with_visited(
        &self,
        path: &Path,
        concat: &ConcatTableDatContents,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let Some((first, parts)) = concat.table_paths.split_first() else {
            return self.load_concat_table_with_visited(path, concat, visited);
        };
        let first_path = add_directory_for_link(first, path);
        let mut output = self.load_metadata_only_with_visited(&first_path, None, visited)?;
        rebase_table_keywords(&mut output.keywords, &first_path, path);
        for keywords in output.column_keywords.values_mut() {
            rebase_table_keywords(keywords, &first_path, path);
        }
        for part in parts {
            let part = self.load_metadata_only_with_visited(
                &add_directory_for_link(part, path),
                None,
                visited,
            )?;
            merge_member_schema(&mut output.schema, part.schema)?;
            output.row_count = output
                .row_count
                .checked_add(part.row_count)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "concat table row count overflows usize".to_string(),
                    )
                })?;
        }
        output.table_info = load_table_info(path);
        output.private_keywords = RecordValue::default();
        output.virtual_columns.clear();
        output.virtual_bindings.clear();
        output.dm_info.clear();
        output.retained_read_metadata = None;
        Ok(output)
    }

    pub(super) fn load_concat_rows<T>(
        &self,
        path: &Path,
        concat: &ConcatTableDatContents,
        selected: &[usize],
        mut read: impl FnMut(&Path, &[usize]) -> Result<Vec<Option<T>>, StorageError>,
    ) -> Result<Vec<Option<T>>, StorageError> {
        let mut members = concat.table_paths.iter();
        self.load_member_rows(
            selected,
            || {
                let Some(member) = members.next() else {
                    return Ok(None);
                };
                let path = add_directory_for_link(member, path);
                let count = self.load_metadata_only(&path)?.row_count;
                Ok(Some((path, count)))
            },
            |path, rows| read(&path, rows),
        )
    }

    /// Consume members only up to the last requested row. The source may
    /// traverse nested concatenations without building a flat table list.
    pub(super) fn load_member_rows<T, M>(
        &self,
        selected: &[usize],
        mut next: impl FnMut() -> Result<Option<(M, usize)>, StorageError>,
        mut read: impl FnMut(M, &[usize]) -> Result<Vec<Option<T>>, StorageError>,
    ) -> Result<Vec<Option<T>>, StorageError> {
        // Group the caller's slots by physical table while retaining their
        // original order and duplicates in the returned block.
        let mut order = selected.iter().copied().enumerate().collect::<Vec<_>>();
        order.sort_unstable_by_key(|&(_, row)| row);
        let mut pending = order.as_slice();
        let mut values = (0..selected.len()).map(|_| None).collect::<Vec<_>>();
        let mut offset = 0usize;
        while !pending.is_empty() {
            let Some((member, length)) = next()? else {
                break;
            };
            let row_end = offset.checked_add(length).ok_or_else(|| {
                StorageError::FormatMismatch("concat table row count overflows usize".to_string())
            })?;
            let count = pending.partition_point(|&(_, row)| row < row_end);
            if count > 0 {
                let local = pending[..count]
                    .iter()
                    .map(|&(_, row)| row - offset)
                    .collect::<Vec<_>>();
                let loaded = read(member, &local)?;
                if loaded.len() != count {
                    return Err(StorageError::FormatMismatch(format!(
                        "concat member returned {} rows, expected {count}",
                        loaded.len()
                    )));
                }
                for ((slot, _), value) in pending[..count].iter().copied().zip(loaded) {
                    values[slot] = value;
                }
                pending = &pending[count..];
            }
            offset = row_end;
        }
        Ok(values)
    }
}

pub(super) fn merge_member_schema(
    combined: &mut Option<crate::TableSchema>,
    member: Option<crate::TableSchema>,
) -> Result<(), StorageError> {
    if let (Some(combined), Some(member)) = (combined, member)
        && combined.merge_concatenation(&member)
    {
        return Ok(());
    }
    Err(StorageError::Schema(
        "incompatible concatenated table columns".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_member_rows_preserves_order_duplicates_and_oob_slots() {
        let mut members = [(0usize, 2usize), (1, 3), (2, 10)].into_iter();
        let mut visited = Vec::new();
        let out = CompositeStorage
            .load_member_rows(
                &[4, 1, 4, 0, 99],
                || Ok(members.next()),
                |id, local| {
                    visited.push((id, local.to_vec()));
                    Ok(local.iter().map(|&r| Some(id * 100 + r)).collect())
                },
            )
            .unwrap();
        assert_eq!(out, vec![Some(102), Some(1), Some(102), Some(0), None]);
        assert_eq!(visited, vec![(0, vec![0, 1]), (1, vec![2, 2])]);
    }

    #[test]
    fn load_member_rows_rejects_short_or_overlong_member_results_and_overflow() {
        let mut members = [(0usize, 3usize)].into_iter();
        let err = CompositeStorage
            .load_member_rows::<usize, _>(&[0, 2], || Ok(members.next()), |_, _| Ok(vec![Some(1)]))
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)));

        let mut members = [(0usize, 3usize)].into_iter();
        let err = CompositeStorage
            .load_member_rows::<usize, _>(
                &[0],
                || Ok(members.next()),
                |_, _| Ok(vec![Some(1), Some(2)]),
            )
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)));

        let mut overflow = [(0usize, usize::MAX), (1, 1)].into_iter();
        let err = CompositeStorage
            .load_member_rows::<usize, _>(
                &[usize::MAX],
                || Ok(overflow.next()),
                |_, local| Ok(vec![None; local.len()]),
            )
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)));
    }
}
