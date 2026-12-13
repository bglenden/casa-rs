// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_core::{ArrayValue, PrimitiveType};

/// Patch independent direct vector cells without rebuilding unrelated columns.
/// A compressed run may cover unselected rows. Fall back before writing any
/// bucket if even one target would require splitting a run.
pub(crate) fn patch_vectors(
    path: &Path,
    columns: &[ColumnDescContents],
    column: usize,
    updates: &[(usize, Option<&ArrayValue>)],
    big_endian: bool,
) -> Result<bool, StorageError> {
    let desc = &columns[column];
    if !desc.is_array
        || desc.option & 1 == 0
        || desc.nrdim != 1
        || desc.shape.len() != 1
        || desc.shape[0] <= 0
        || desc.require_primitive_type()? != PrimitiveType::Float64
        || updates.is_empty()
        || !updates.windows(2).all(|pair| pair[0].0 < pair[1].0)
    {
        return Ok(false);
    }
    let width = desc.shape[0] as usize;
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let header = parse_ism_header(&mut file)?;
    if header.big_endian != big_endian {
        return Err(StorageError::FormatMismatch(
            "ISM vector byte order mismatch".into(),
        ));
    }
    let index = parse_ism_index(&mut file, &header)?;
    let mut staged = Vec::new();
    let mut remaining = updates;
    while let Some(&(row, _)) = remaining.first() {
        let end = index.rows.partition_point(|&start| start <= row as u64);
        if end == 0 || end >= index.rows.len() || end > index.bucket_nrs.len() {
            return Ok(false);
        }
        let start = index.rows[end - 1] as usize;
        let limit = index.rows[end] as usize;
        let nr = index.bucket_nrs[end - 1];
        let mut raw = read_ism_bucket(&mut file, &header, nr)?;
        let bucket = parse_ism_bucket(&raw, columns.len(), big_endian)?;
        let Some(entries) = bucket.col_indices.get(column) else {
            return Ok(false);
        };
        let count = remaining.partition_point(|&(r, _)| r < limit);
        for &(r, cell) in &remaining[..count] {
            let Some(ArrayValue::Float64(values)) = cell else {
                return Ok(false);
            };
            if values.shape() != [width] {
                return Ok(false);
            }
            let Ok(relative) = u32::try_from(r - start) else {
                return Ok(false);
            };
            let slot = get_interval(entries, relative);
            if entries.row_nrs.get(slot) != Some(&relative)
                || entries
                    .row_nrs
                    .get(slot + 1)
                    .map_or(limit - start, |&v| v as usize)
                    != r - start + 1
            {
                return Ok(false);
            }
            let offset = entries.offsets[slot] as usize;
            if offset + width * 8 > bucket.data.len() {
                return Ok(false);
            }
            for (chunk, value) in raw[4 + offset..4 + offset + width * 8]
                .as_chunks_mut::<8>()
                .0
                .iter_mut()
                .zip(values)
            {
                let bytes = if big_endian {
                    value.to_be_bytes()
                } else {
                    value.to_le_bytes()
                };
                chunk.copy_from_slice(&bytes);
            }
        }
        staged.push((nr, raw));
        remaining = &remaining[count..];
    }
    for (nr, raw) in staged {
        let offset = ISM_HEADER_SIZE + u64::from(nr) * u64::from(header.bucket_size);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&raw)?;
    }
    Ok(true)
}
