// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stage whole scalar column replacements (fixed-width and variable-length
//! strings) directly into an existing `StandardStMan` file without decoding
//! untouched columns or touching any indirect array file (`table.fNi`).

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use super::*;
use crate::storage::table_control::DataManagerEntry;

const STRING_HEADER_BYTES: usize = 16;
const STRING_SPLIT_FREE_BYTES: usize = 50;

/// Stage replacements for one or more scalar columns in `StandardStMan` by
/// patching the existing data and string buckets directly.
///
/// Returns `Ok(false)` when any replaced column is non-scalar or when the
/// existing file layout cannot be patched in place, allowing the caller to
/// fall back to a full manager rewrite. When no data or string buckets change,
/// returns `Ok(true)` without creating `staged` (matching `StagedEdit`'s
/// directory-scan publish contract).
pub(in crate::storage) fn stage_scalar_replacement(
    original: &Path,
    staged: &Path,
    manager: &DataManagerEntry,
    columns: &[ColumnDescContents],
    replacements: &BTreeMap<String, Vec<Option<Value>>>,
    rows: u64,
) -> Result<bool, StorageError> {
    if rows == 0 {
        return Ok(false);
    }
    let mut selected: Vec<(usize, &ColumnDescContents, &[Option<Value>])> = Vec::new();
    for (index, column) in columns.iter().enumerate() {
        let Some(values) = replacements.get(&column.col_name) else {
            continue;
        };
        if column.is_array
            || column.is_record()
            || (!is_supported_ssm_fixed_scalar(column.data_type)
                && column.data_type != CasacoreDataType::TpString)
        {
            return Ok(false);
        }
        selected.push((index, column, values.as_slice()));
    }
    if selected.is_empty() {
        return Ok(false);
    }

    let mut input = File::open(original)?;
    let header = parse_ssm_header(&mut input)?;
    let bucket_bytes = header.bucket_size as usize;
    let expected_order = if header.big_endian {
        ByteOrder::BigEndian
    } else {
        ByteOrder::LittleEndian
    };
    if header.io_order != expected_order
        || bucket_bytes <= STRING_HEADER_BYTES
        || i32::try_from(bucket_bytes - STRING_HEADER_BYTES).is_err()
    {
        return Ok(false);
    }
    let dm_info = parse_ssm_dm_blob(&manager.data)?;
    let indices = parse_ssm_indices(&mut input, &header)?;
    if dm_info.column_offsets.len() < columns.len() || dm_info.col_index_map.len() < columns.len() {
        return Ok(false);
    }

    let edits = plan_bucket_edits(&selected, &dm_info, &indices, rows)?;
    let Some(edits) = edits else {
        return Ok(false);
    };
    let Some(non_string_buckets) = collect_non_string_buckets(&mut input, &header, &indices)?
    else {
        return Ok(false);
    };

    let mut buckets = ReadBuckets::new(input)?;
    let mut strings = StringBucketEditor::new(&header, non_string_buckets)?;
    let mut dirty_data_buckets: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut original_buf = Vec::new();
    let mut bucket_buf = Vec::new();

    for (bucket_nr, col_edits) in edits {
        original_buf.clear();
        original_buf.extend_from_slice(buckets.read(&header, bucket_nr)?);
        bucket_buf.clear();
        bucket_buf.extend_from_slice(&original_buf);
        let mut dirty = false;
        for edit in col_edits {
            let (col_idx, col_desc, all_values) = selected[edit.selected_idx];
            let col_offset = dm_info.column_offsets[col_idx] as usize;
            let chunk = &all_values[edit.start_row..edit.end_row];
            let applied = apply_column_chunk(
                &mut bucket_buf,
                col_offset,
                col_desc,
                chunk,
                &header,
                &mut buckets,
                &mut strings,
            )?;
            let Some(changed) = applied else {
                return Ok(false);
            };
            dirty |= changed;
        }
        if dirty && bucket_buf != original_buf {
            dirty_data_buckets.push((bucket_nr, std::mem::take(&mut bucket_buf)));
        }
    }

    if dirty_data_buckets.is_empty() && !strings.has_dirty() {
        return Ok(true);
    }

    if original != staged {
        fs::copy(original, staged)?;
    }
    let mut output = OpenOptions::new().read(true).write(true).open(staged)?;
    for (bucket_nr, bucket_buf) in dirty_data_buckets {
        output.seek(SeekFrom::Start(bucket_offset(
            bucket_nr as usize,
            bucket_bytes,
        )))?;
        output.write_all(&bucket_buf)?;
    }

    strings.flush(&mut output, &header)?;
    Ok(true)
}

fn collect_non_string_buckets(
    file: &mut File,
    header: &SsmHeader,
    indices: &[SsmIndex],
) -> Result<Option<HashSet<u32>>, StorageError> {
    let mut reserved = HashSet::new();
    for index in indices {
        for &bucket in index.bucket_number.iter().take(index.n_used as usize) {
            reserved.insert(bucket);
        }
    }
    if header.nr_indices > 0 && header.first_idx_bucket >= 0 {
        let (_, stride, count) = index::index_bucket_layout(header, file.data_len()?)?;
        let mut remaining = u64::from(header.index_length);
        let mut cur = header.first_idx_bucket as u32;
        for _ in 0..count {
            if !reserved.insert(cur) {
                return Ok(None);
            }
            if remaining <= stride {
                break;
            }
            remaining -= stride;
            let mut next_bytes = [0u8; 4];
            read_bucket_range(file, header, cur, 4, &mut next_bytes)?;
            let Ok(next) = u32::try_from(i32::from_be_bytes(next_bytes)) else {
                return Ok(None);
            };
            cur = next;
        }
    }
    Ok(Some(reserved))
}

struct BucketColumnEdit {
    selected_idx: usize,
    start_row: usize,
    end_row: usize,
}

fn plan_bucket_edits(
    selected: &[(usize, &ColumnDescContents, &[Option<Value>])],
    dm_info: &SsmDmInfo,
    indices: &[SsmIndex],
    rows: u64,
) -> Result<Option<BTreeMap<u32, Vec<BucketColumnEdit>>>, StorageError> {
    let mut edits: BTreeMap<u32, Vec<BucketColumnEdit>> = BTreeMap::new();
    for (selected_idx, &(col_idx, _, values)) in selected.iter().enumerate() {
        if values.len() as u64 != rows {
            return Ok(None);
        }
        let Some(index) = dm_info
            .col_index_map
            .get(col_idx)
            .and_then(|&nr| indices.get(nr as usize))
        else {
            return Ok(None);
        };
        let mut seen_buckets = HashSet::new();
        let mut start = 0usize;
        for (&last, &bucket) in index
            .last_row
            .iter()
            .zip(&index.bucket_number)
            .take(index.n_used as usize)
        {
            if !seen_buckets.insert(bucket) {
                return Ok(None);
            }
            let Some(end) = last.checked_add(1).and_then(|e| usize::try_from(e).ok()) else {
                return Ok(None);
            };
            if end <= start || end > values.len() {
                return Ok(None);
            }
            edits.entry(bucket).or_default().push(BucketColumnEdit {
                selected_idx,
                start_row: start,
                end_row: end,
            });
            start = end;
        }
        if start as u64 != rows {
            return Ok(None);
        }
    }
    Ok(Some(edits))
}

fn apply_column_chunk(
    bucket: &mut [u8],
    col_offset: usize,
    col_desc: &ColumnDescContents,
    values: &[Option<Value>],
    header: &SsmHeader,
    reader: &mut ReadBuckets<File>,
    strings: &mut StringBucketEditor,
) -> Result<Option<bool>, StorageError> {
    if is_ssm_variable_string(col_desc) {
        let mut dirty = false;
        for (row_in_bucket, value) in values.iter().enumerate() {
            let text = match value {
                Some(Value::Scalar(ScalarValue::String(s))) => s.as_str(),
                None => "",
                _ => return Ok(None),
            };
            let Some(ref_offset) = row_in_bucket
                .checked_mul(12)
                .and_then(|off| col_offset.checked_add(off))
            else {
                return Ok(None);
            };
            let Some(changed) = patch_variable_string_cell(
                bucket,
                ref_offset,
                text.as_bytes(),
                header,
                reader,
                strings,
            )?
            else {
                return Ok(None);
            };
            dirty |= changed;
        }
        return Ok(Some(dirty));
    }

    if is_ssm_fixed_string(col_desc) {
        let width = col_desc.max_length as usize;
        for (row_in_bucket, value) in values.iter().enumerate() {
            let text = match value {
                Some(Value::Scalar(ScalarValue::String(s))) => s.as_str(),
                None => "",
                _ => return Ok(None),
            };
            let Some(start) = row_in_bucket
                .checked_mul(width)
                .and_then(|off| col_offset.checked_add(off))
            else {
                return Ok(None);
            };
            let Some(end) = start.checked_add(width) else {
                return Ok(None);
            };
            let Some(slot) = bucket.get_mut(start..end) else {
                return Ok(None);
            };
            let bytes = text.as_bytes();
            if bytes.len() > width {
                return Err(StorageError::FormatMismatch(format!(
                    "SSM fixed-length string column '{}' value of {} bytes exceeds max_length {width}",
                    col_desc.col_name,
                    bytes.len()
                )));
            }
            slot[..bytes.len()].copy_from_slice(bytes);
            slot[bytes.len()..].fill(0);
        }
        return Ok(Some(true));
    }

    for (row_in_bucket, value) in values.iter().enumerate() {
        write_cell_to_bucket(
            bucket,
            col_offset,
            row_in_bucket,
            col_desc,
            col_desc.data_type,
            1,
            value.as_ref(),
            &mut no_string_buckets,
            header.nr_buckets as usize,
            header.big_endian,
        )?;
    }
    Ok(Some(true))
}

fn patch_variable_string_cell(
    bucket: &mut [u8],
    ref_offset: usize,
    new_bytes: &[u8],
    header: &SsmHeader,
    reader: &mut ReadBuckets<File>,
    strings: &mut StringBucketEditor,
) -> Result<Option<bool>, StorageError> {
    let Some(ref_end) = ref_offset.checked_add(12) else {
        return Ok(None);
    };
    let Some(slot) = bucket.get_mut(ref_offset..ref_end) else {
        return Ok(None);
    };
    let Ok(new_len_i32) = i32::try_from(new_bytes.len()) else {
        return Ok(None);
    };
    let old_bucket = read_i32(&slot[0..4], header.big_endian);
    let old_offset = read_i32(&slot[4..8], header.big_endian);
    let old_len = read_i32(&slot[8..12], header.big_endian);
    if old_len < 0 {
        return Ok(None);
    }

    if old_len <= 8 {
        if new_bytes.len() == old_len as usize && &slot[..new_bytes.len()] == new_bytes {
            return Ok(Some(false));
        }
    } else if new_bytes.len() == old_len as usize {
        let Some(same) = strings.matches_bytes(
            old_bucket,
            old_offset,
            old_len as usize,
            new_bytes,
            header,
            reader,
        )?
        else {
            return Ok(None);
        };
        if same {
            return Ok(Some(false));
        }
    }

    if new_bytes.len() <= 8 {
        if old_len > 8
            && !strings.remove(old_bucket, old_offset, old_len as usize, header, reader)?
        {
            return Ok(None);
        }
        slot[..8].fill(0);
        slot[..new_bytes.len()].copy_from_slice(new_bytes);
        write_i32(&mut slot[8..12], new_len_i32, header.big_endian);
        return Ok(Some(true));
    }

    if old_len > 8 && new_bytes.len() <= old_len as usize {
        if !strings.replace_in_place(
            old_bucket,
            old_offset,
            old_len as usize,
            new_bytes,
            header,
            reader,
        )? {
            return Ok(None);
        }
        write_i32(&mut slot[8..12], new_len_i32, header.big_endian);
        return Ok(Some(true));
    }

    if old_len > 8 && !strings.remove(old_bucket, old_offset, old_len as usize, header, reader)? {
        return Ok(None);
    }
    let Some((new_bucket, new_offset)) = strings.append(new_bytes, header, reader)? else {
        return Ok(None);
    };
    write_i32(&mut slot[0..4], new_bucket, header.big_endian);
    write_i32(&mut slot[4..8], new_offset, header.big_endian);
    write_i32(&mut slot[8..12], new_len_i32, header.big_endian);
    Ok(Some(true))
}

struct StringBucketEditor {
    bucket_size: usize,
    capacity: usize,
    orig_nr_buckets: u32,
    nr_buckets: u32,
    last_string_bucket: i32,
    header_changed: bool,
    non_string_buckets: HashSet<u32>,
    buckets: BTreeMap<u32, (Vec<u8>, bool)>,
}

impl StringBucketEditor {
    fn new(header: &SsmHeader, non_string_buckets: HashSet<u32>) -> Result<Self, StorageError> {
        let bucket_size = header.bucket_size as usize;
        Ok(Self {
            bucket_size,
            capacity: bucket_size - STRING_HEADER_BYTES,
            orig_nr_buckets: header.nr_buckets,
            nr_buckets: header.nr_buckets,
            last_string_bucket: header.last_string_bucket,
            header_changed: false,
            non_string_buckets,
            buckets: BTreeMap::new(),
        })
    }

    fn load_bucket_checked(
        &mut self,
        bucket_nr: i32,
        limit: u32,
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<Option<u32>, StorageError> {
        let Ok(nr) = u32::try_from(bucket_nr) else {
            return Ok(None);
        };
        if nr >= limit || self.non_string_buckets.contains(&nr) {
            return Ok(None);
        }
        if !self.buckets.contains_key(&nr) {
            if nr >= self.orig_nr_buckets {
                return Ok(None);
            }
            let raw = reader.read(header, nr)?.to_vec();
            let used = read_i32_be(&raw[4..8]);
            let deleted = read_i32_be(&raw[8..12]);
            if used < 0
                || deleted < 0
                || (used as usize) > self.capacity
                || (deleted as usize) > self.capacity
            {
                return Ok(None);
            }
            self.buckets.insert(nr, (raw, false));
        }
        Ok(Some(nr))
    }

    fn load_existing_bucket(
        &mut self,
        bucket_nr: i32,
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<Option<u32>, StorageError> {
        self.load_bucket_checked(bucket_nr, self.orig_nr_buckets, header, reader)
    }

    fn load_open_bucket(
        &mut self,
        bucket_nr: i32,
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<Option<u32>, StorageError> {
        self.load_bucket_checked(bucket_nr, self.nr_buckets, header, reader)
    }

    fn matches_bytes(
        &mut self,
        mut bucket_nr: i32,
        offset: i32,
        mut remaining: usize,
        target: &[u8],
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<Option<bool>, StorageError> {
        if offset < 0 {
            return Ok(None);
        }
        let mut cursor = 0usize;
        let mut cur_offset = offset as usize;
        let mut visited: Option<HashSet<u32>> = None;
        while remaining > 0 {
            let Some(nr) = self.load_existing_bucket(bucket_nr, header, reader)? else {
                return Ok(None);
            };
            if let Some(seen) = visited.as_mut()
                && !seen.insert(nr)
            {
                return Ok(None);
            }
            let (raw, _) = &self.buckets[&nr];
            let used = read_i32_be(&raw[4..8]) as usize;
            if cur_offset >= used {
                return Ok(None);
            }
            let take = remaining.min(used - cur_offset);
            let data_start = STRING_HEADER_BYTES + cur_offset;
            if raw[data_start..data_start + take] != target[cursor..cursor + take] {
                return Ok(Some(false));
            }
            cursor += take;
            remaining -= take;
            if remaining > 0 {
                if used != self.capacity {
                    return Ok(None);
                }
                if visited.is_none() {
                    let mut seen = HashSet::new();
                    seen.insert(nr);
                    visited = Some(seen);
                }
                bucket_nr = read_i32_be(&raw[12..16]);
                cur_offset = 0;
            }
        }
        Ok(Some(true))
    }

    fn remove(
        &mut self,
        mut bucket_nr: i32,
        offset: i32,
        mut remaining: usize,
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<bool, StorageError> {
        if offset < 0 {
            return Ok(false);
        }
        let mut cur_offset = offset as usize;
        let mut visited: Option<HashSet<u32>> = None;
        while remaining > 0 {
            let Some(nr) = self.load_existing_bucket(bucket_nr, header, reader)? else {
                return Ok(false);
            };
            if let Some(seen) = visited.as_mut()
                && !seen.insert(nr)
            {
                return Ok(false);
            }
            let capacity = self.capacity;
            let (raw, dirty) = self.buckets.get_mut(&nr).expect("loaded bucket");
            let mut used = read_i32_be(&raw[4..8]) as usize;
            if cur_offset >= used {
                return Ok(false);
            }
            let mut deleted = read_i32_be(&raw[8..12]) as usize;
            let next = read_i32_be(&raw[12..16]);
            let take = remaining.min(used - cur_offset);
            if remaining > take && used != capacity {
                return Ok(false);
            }
            deleted = deleted.saturating_add(take).min(capacity);
            if cur_offset + take == used {
                used = cur_offset;
            }
            write_i32_be(&mut raw[4..8], used as i32);
            write_i32_be(&mut raw[8..12], deleted as i32);
            remaining -= take;
            if remaining > 0 {
                if visited.is_none() {
                    let mut seen = HashSet::new();
                    seen.insert(nr);
                    visited = Some(seen);
                }
                write_i32_be(&mut raw[12..16], -1);
                bucket_nr = next;
                cur_offset = 0;
            }
            *dirty = true;
        }
        Ok(true)
    }

    fn replace_in_place(
        &mut self,
        mut bucket_nr: i32,
        offset: i32,
        old_len: usize,
        new_bytes: &[u8],
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<bool, StorageError> {
        if offset < 0 {
            return Ok(false);
        }
        let mut cur_offset = offset as usize;
        let mut rest = new_bytes;
        let mut visited: Option<HashSet<u32>> = None;
        while !rest.is_empty() {
            let Some(nr) = self.load_existing_bucket(bucket_nr, header, reader)? else {
                return Ok(false);
            };
            if let Some(seen) = visited.as_mut()
                && !seen.insert(nr)
            {
                return Ok(false);
            }
            let capacity = self.capacity;
            let (raw, dirty) = self.buckets.get_mut(&nr).expect("loaded bucket");
            let used = read_i32_be(&raw[4..8]) as usize;
            if cur_offset >= used {
                return Ok(false);
            }
            let take = rest.len().min(used - cur_offset);
            if rest.len() > take && used != capacity {
                return Ok(false);
            }
            let data_start = STRING_HEADER_BYTES + cur_offset;
            raw[data_start..data_start + take].copy_from_slice(&rest[..take]);
            *dirty = true;
            rest = &rest[take..];
            cur_offset += take;
            if !rest.is_empty() {
                if visited.is_none() {
                    let mut seen = HashSet::new();
                    seen.insert(nr);
                    visited = Some(seen);
                }
                bucket_nr = read_i32_be(&raw[12..16]);
                cur_offset = 0;
            }
        }
        if old_len > new_bytes.len() {
            let leftover = old_len - new_bytes.len();
            if cur_offset == self.capacity {
                let Some(nr) = self.load_existing_bucket(bucket_nr, header, reader)? else {
                    return Ok(false);
                };
                let (raw, dirty) = self.buckets.get_mut(&nr).expect("loaded bucket");
                let next = read_i32_be(&raw[12..16]);
                write_i32_be(&mut raw[12..16], -1);
                *dirty = true;
                return self.remove(next, 0, leftover, header, reader);
            }
            return self.remove(bucket_nr, cur_offset as i32, leftover, header, reader);
        }
        Ok(true)
    }

    fn alloc_bucket(&mut self, link_from: Option<u32>) -> Option<u32> {
        let nr = self.nr_buckets;
        let nr_i32 = i32::try_from(nr).ok()?;
        self.nr_buckets = nr.checked_add(1)?;
        if let Some(prev) = link_from {
            let (raw, dirty) = self.buckets.get_mut(&prev)?;
            write_i32_be(&mut raw[12..16], nr_i32);
            *dirty = true;
        }
        let mut raw = vec![0u8; self.bucket_size];
        write_i32_be(&mut raw[8..12], self.capacity as i32);
        write_i32_be(&mut raw[12..16], -1);
        self.buckets.insert(nr, (raw, true));
        self.last_string_bucket = nr_i32;
        self.header_changed = true;
        Some(nr)
    }

    fn append(
        &mut self,
        data: &[u8],
        header: &SsmHeader,
        reader: &mut ReadBuckets<File>,
    ) -> Result<Option<(i32, i32)>, StorageError> {
        let mut cur_nr = if self.last_string_bucket >= 0 {
            match self.load_open_bucket(self.last_string_bucket, header, reader)? {
                Some(nr) => {
                    let (raw, _) = &self.buckets[&nr];
                    let used = read_i32_be(&raw[4..8]) as usize;
                    let next = read_i32_be(&raw[12..16]);
                    let free = self.capacity - used;
                    if next != -1 || (data.len() > free && free < STRING_SPLIT_FREE_BYTES) {
                        match self.alloc_bucket(None) {
                            Some(new_nr) => new_nr,
                            None => return Ok(None),
                        }
                    } else {
                        nr
                    }
                }
                None => return Ok(None),
            }
        } else {
            match self.alloc_bucket(None) {
                Some(new_nr) => new_nr,
                None => return Ok(None),
            }
        };

        let start_bucket = cur_nr as i32;
        let start_offset = read_i32_be(&self.buckets[&cur_nr].0[4..8]);
        let mut rest = data;
        while !rest.is_empty() {
            let capacity = self.capacity;
            let (raw, dirty) = self.buckets.get_mut(&cur_nr).expect("open string bucket");
            let used = read_i32_be(&raw[4..8]) as usize;
            let deleted = read_i32_be(&raw[8..12]) as usize;
            let take = rest.len().min(capacity - used);
            let data_start = STRING_HEADER_BYTES + used;
            raw[data_start..data_start + take].copy_from_slice(&rest[..take]);
            write_i32_be(&mut raw[4..8], (used + take) as i32);
            write_i32_be(&mut raw[8..12], deleted.saturating_sub(take) as i32);
            *dirty = true;
            rest = &rest[take..];
            if !rest.is_empty() {
                let Some(next_nr) = self.alloc_bucket(Some(cur_nr)) else {
                    return Ok(None);
                };
                cur_nr = next_nr;
            }
        }
        Ok(Some((start_bucket, start_offset)))
    }

    fn has_dirty(&self) -> bool {
        self.header_changed || self.buckets.values().any(|(_, dirty)| *dirty)
    }

    fn flush(&self, output: &mut File, header: &SsmHeader) -> Result<(), StorageError> {
        for (&bucket_nr, (raw, dirty)) in &self.buckets {
            if *dirty {
                output.seek(SeekFrom::Start(bucket_offset(
                    bucket_nr as usize,
                    self.bucket_size,
                )))?;
                output.write_all(raw)?;
            }
        }
        if self.header_changed {
            let revised = serialize_ssm_header(
                header.bucket_size,
                self.nr_buckets,
                header.nr_free_buckets,
                header.first_free_bucket,
                header.nr_idx_buckets,
                header.first_idx_bucket,
                header.idx_bucket_offset,
                self.last_string_bucket,
                header.index_length,
                header.nr_indices,
                header.pers_cache_size,
                header.big_endian,
            )?;
            output.seek(SeekFrom::Start(0))?;
            output.write_all(&revised)?;
        }
        Ok(())
    }
}

fn read_i32(bytes: &[u8], big_endian: bool) -> i32 {
    let arr = [bytes[0], bytes[1], bytes[2], bytes[3]];
    if big_endian {
        i32::from_be_bytes(arr)
    } else {
        i32::from_le_bytes(arr)
    }
}

fn write_i32(bytes: &mut [u8], value: i32, big_endian: bool) {
    if big_endian {
        write_i32_be(bytes, value);
    } else {
        write_i32_le(bytes, value);
    }
}
