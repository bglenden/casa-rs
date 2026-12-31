// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stage whole Int32 columns using the existing fixed-width bucket layout.

use std::fs;

use super::*;
use crate::storage::table_control::DataManagerEntry;

pub(in crate::storage) fn replace_int32_columns(
    original: &Path,
    target: &Path,
    manager: &DataManagerEntry,
    selected: &[(usize, &[i32])],
    rows: u64,
) -> Result<bool, StorageError> {
    if rows == 0 || selected.is_empty() {
        return Ok(false);
    }

    let mut input = File::open(original)?;
    let file_len = input.data_len()?;
    let header = parse_ssm_header(&mut input)?;
    let bucket_bytes = header.bucket_size as usize;
    let dm_info = parse_ssm_dm_blob(&manager.data)?;
    let indices = parse_ssm_indices(&mut input, &header)?;
    let mut edits = BTreeMap::<u32, Vec<(usize, &[i32])>>::new();
    for (column, values) in selected {
        if values.len() as u64 != rows {
            return Err(invalid(
                "StandardStMan Int32 replacement row count mismatch",
            ));
        }
        let (&offset, index) = dm_info
            .column_offsets
            .get(*column)
            .zip(dm_info.col_index_map.get(*column))
            .and_then(|(offset, &index)| Some((offset, indices.get(index as usize)?)))
            .ok_or_else(|| invalid("missing StandardStMan column layout"))?;
        let offset = offset as usize;
        let mut seen_buckets = HashSet::new();
        let mut start = 0;
        for (&last, &bucket) in index
            .last_row
            .iter()
            .zip(&index.bucket_number)
            .take(index.n_used as usize)
        {
            if !seen_buckets.insert(bucket) {
                return Err(invalid("duplicate StandardStMan data bucket in index"));
            }
            let bucket_end = SSM_HEADER_SIZE
                + u64::from(bucket) * u64::from(header.bucket_size)
                + u64::from(header.bucket_size);
            if bucket_end > file_len {
                return Err(invalid("StandardStMan data bucket out of file range"));
            }
            let end = last
                .checked_add(1)
                .and_then(|end| usize::try_from(end).ok());
            let chunk = end
                .and_then(|end| values.get(start..end))
                .filter(|chunk| !chunk.is_empty())
                .ok_or_else(|| invalid("invalid StandardStMan data bucket rows"))?;
            if offset
                .checked_add(std::mem::size_of_val(chunk))
                .is_none_or(|col_end| col_end > bucket_bytes)
            {
                return Err(invalid("StandardStMan column exceeds its data bucket"));
            }
            edits.entry(bucket).or_default().push((offset, chunk));
            start += chunk.len();
        }
        if start as u64 != rows {
            return Err(invalid("StandardStMan index does not cover the table"));
        }
    }

    if original != target {
        fs::copy(original, target)?;
    }
    let mut output = OpenOptions::new().write(true).open(target)?;
    let mut buckets = ReadBuckets::new(input)?;
    let mut bytes = Vec::new();
    for (bucket, edits) in edits {
        bytes.clear();
        bytes.extend_from_slice(buckets.read(&header, bucket)?);
        for (offset, values) in edits {
            let end = offset
                .checked_add(std::mem::size_of_val(values))
                .ok_or_else(|| invalid("StandardStMan column exceeds its data bucket"))?;
            let target = bytes
                .get_mut(offset..end)
                .ok_or_else(|| invalid("StandardStMan column exceeds its data bucket"))?;
            for (slot, &value) in target.as_chunks_mut::<4>().0.iter_mut().zip(values) {
                if header.big_endian {
                    slot.copy_from_slice(&value.to_be_bytes());
                } else {
                    slot.copy_from_slice(&value.to_le_bytes());
                }
            }
        }
        output.seek(SeekFrom::Start(bucket_offset(
            bucket as usize,
            bucket_bytes,
        )))?;
        output.write_all(&bytes)?;
    }
    Ok(true)
}

fn invalid(message: &str) -> StorageError {
    StorageError::FormatMismatch(message.into())
}
