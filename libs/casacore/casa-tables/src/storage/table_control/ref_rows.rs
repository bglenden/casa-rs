// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded, block-grouped random reads over saved `RefTable` row maps.

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;

use casa_aipsio::AipsIo;

use super::decode_records::{SelectedRefRows, read_ref_table_fields};
use super::{RefTableDatContents, StorageError, read_table_header};

/// Descriptor block size in bytes (measured optimum across ordered and shuffled dense reads).
const REF_BLOCK_BYTES: usize = 32 * 1024;
/// Maximum number of direct block counters before switching to occupied-only hashing.
const MAX_DIRECT_BLOCKS: usize = 4096;
/// Stack window size in bytes for the zero-heap sparse path.
const SPARSE_WINDOW_BYTES: usize = 512;
/// Stack header probe size avoiding an 8 KiB `BufReader` allocation on normal descriptors.
const STACK_HEADER_BYTES: usize = 2048;
/// Row-count threshold using the zero-heap sparse stack window.
const SPARSE_ROW_LIMIT: usize = 64;

/// Result of reading a single descriptor header while walking a reference chain.
pub(crate) enum RefChainStep {
    /// Saved `RefTable` whose selected row map entries were resolved in place.
    Ref { parent_relative_path: String },
    /// Plain root table with its header row count.
    Plain { nrrow: u64 },
    /// Concatenated root table with its header row count.
    Concat { nrrow: u64 },
}

#[derive(Clone, Copy)]
struct GroupedSlot {
    slot: u32,
    offset: u16,
}

enum RowTarget<'a> {
    InPlace(&'a mut [u64]),
    OutOfPlace {
        input: &'a [usize],
        output: &'a mut [Option<usize>],
    },
}

impl RowTarget<'_> {
    fn len(&self) -> usize {
        match self {
            Self::InPlace(rows) => rows.len(),
            Self::OutOfPlace { input, .. } => input.len(),
        }
    }

    fn strict(&self) -> bool {
        matches!(self, Self::InPlace(_))
    }

    fn input_row(&self, slot: usize) -> u64 {
        match self {
            Self::InPlace(rows) => rows[slot],
            Self::OutOfPlace { input, .. } => input[slot] as u64,
        }
    }

    fn store(&mut self, slot: usize, mapped: u64) -> Result<(), StorageError> {
        match self {
            Self::InPlace(rows) => {
                rows[slot] = mapped;
                Ok(())
            }
            Self::OutOfPlace { output, .. } => {
                let index = usize::try_from(mapped).map_err(|_| {
                    StorageError::FormatMismatch("reference parent row does not fit usize".into())
                })?;
                output[slot] = Some(index);
                Ok(())
            }
        }
    }
}

struct RowMapView<'a> {
    file: &'a File,
    start: u64,
    count: u64,
    wide: bool,
}

impl RowMapView<'_> {
    fn width(&self) -> usize {
        if self.wide { 8 } else { 4 }
    }

    fn block_shift(&self) -> u32 {
        if self.wide { 12 } else { 13 }
    }

    fn block_entries(&self) -> usize {
        if self.wide {
            REF_BLOCK_BYTES / 8
        } else {
            REF_BLOCK_BYTES / 4
        }
    }

    fn read_exact_at(&self, entry_offset: u64, dst: &mut [u8]) -> Result<(), StorageError> {
        let byte_offset = entry_offset
            .checked_mul(self.width() as u64)
            .and_then(|rel| self.start.checked_add(rel))
            .ok_or_else(|| {
                StorageError::FormatMismatch("reference row map offset overflow".into())
            })?;
        read_file_exact_at(self.file, byte_offset, dst)
    }

    fn decode(&self, buf: &[u8], byte_offset: usize) -> u64 {
        decode_ref_row(&buf[byte_offset..], self.wide)
    }

    fn read_single(&self, row: u64) -> Result<u64, StorageError> {
        let mut raw = [0u8; 8];
        let width = self.width();
        self.read_exact_at(row, &mut raw[..width])?;
        Ok(self.decode(&raw, 0))
    }
}

#[cfg(unix)]
fn read_file_exact_at(file: &File, offset: u64, dst: &mut [u8]) -> Result<(), StorageError> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(dst, offset)?;
    Ok(())
}

#[cfg(not(unix))]
fn read_file_exact_at(file: &File, offset: u64, dst: &mut [u8]) -> Result<(), StorageError> {
    use std::io::{Read, Seek, SeekFrom};
    let mut reader = file;
    reader.seek(SeekFrom::Start(offset))?;
    reader.read_exact(dst)?;
    Ok(())
}

/// RefTable descriptors are always encoded in canonical big-endian AipsIO order;
/// the `Table` header endian flag describes the backing data-manager files only.
fn decode_ref_row(bytes: &[u8], wide: bool) -> u64 {
    if wide {
        let raw: [u8; 8] = bytes[..8].try_into().expect("8-byte entry");
        u64::from_be_bytes(raw)
    } else {
        let raw: [u8; 4] = bytes[..4].try_into().expect("4-byte entry");
        u64::from(u32::from_be_bytes(raw))
    }
}

fn open_ref_row_map(
    io: &mut AipsIo,
    file_bytes: u64,
    nrrow: u64,
    big_endian: bool,
) -> Result<(RefTableDatContents, u64, u64, bool), StorageError> {
    let (reference, count, wide) = read_ref_table_fields(io, nrrow, big_endian)?;
    let width = if wide { 8u64 } else { 4u64 };
    let map_bytes = count
        .checked_mul(width)
        .ok_or_else(|| StorageError::FormatMismatch("reference row map length overflow".into()))?;
    let start = io.getpos()?;
    if start
        .checked_add(map_bytes)
        .is_none_or(|end| end > file_bytes)
    {
        return Err(StorageError::FormatMismatch(
            "truncated reference row map".into(),
        ));
    }
    if let Some(remaining) = io.remaining_object_bytes()?
        && u64::from(remaining) != map_bytes
    {
        return Err(StorageError::FormatMismatch(
            "reference row map size mismatch".into(),
        ));
    }
    Ok((reference, start, count, wide))
}

enum ParsedDescriptor {
    Plain {
        nrrow: u64,
    },
    Concat {
        nrrow: u64,
    },
    Ref {
        reference: RefTableDatContents,
        start: u64,
        count: u64,
        wide: bool,
    },
}

fn parse_descriptor_io(io: &mut AipsIo, file_bytes: u64) -> Result<ParsedDescriptor, StorageError> {
    let (_, nrrow, big_endian, kind) = read_table_header(io)?;
    match kind.as_str() {
        "PlainTable" => Ok(ParsedDescriptor::Plain { nrrow }),
        "ConcatTable" => Ok(ParsedDescriptor::Concat { nrrow }),
        "RefTable" => {
            let (reference, start, count, wide) =
                open_ref_row_map(io, file_bytes, nrrow, big_endian)?;
            Ok(ParsedDescriptor::Ref {
                reference,
                start,
                count,
                wide,
            })
        }
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported table type: {other}"
        ))),
    }
}

struct StackHeader {
    buf: [u8; STACK_HEADER_BYTES],
    len: usize,
    pos: usize,
}

impl std::io::Read for StackHeader {
    fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        let avail = &self.buf[self.pos..self.len];
        let n = avail.len().min(dst.len());
        dst[..n].copy_from_slice(&avail[..n]);
        self.pos += n;
        Ok(n)
    }
}

impl std::io::Write for StackHeader {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "stack header buffer is read-only",
        ))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl std::io::Seek for StackHeader {
    fn seek(&mut self, from: std::io::SeekFrom) -> std::io::Result<u64> {
        let next = match from {
            std::io::SeekFrom::Start(offset) => i128::from(offset),
            std::io::SeekFrom::Current(offset) => self.pos as i128 + i128::from(offset),
            std::io::SeekFrom::End(offset) => self.len as i128 + i128::from(offset),
        };
        if next < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid seek to a negative position",
            ));
        }
        self.pos = usize::try_from(next).unwrap_or(self.len);
        Ok(self.pos as u64)
    }
}

fn parse_descriptor(file: &File, file_bytes: u64) -> Result<ParsedDescriptor, StorageError> {
    let probe_len = usize::try_from(file_bytes.min(STACK_HEADER_BYTES as u64)).unwrap_or(0);
    let mut header = StackHeader {
        buf: [0u8; STACK_HEADER_BYTES],
        len: probe_len,
        pos: 0,
    };
    read_file_exact_at(file, 0, &mut header.buf[..probe_len])?;
    let mut io = AipsIo::new_read_only(header);
    match parse_descriptor_io(&mut io, file_bytes) {
        Ok(parsed) => Ok(parsed),
        Err(_) if file_bytes > STACK_HEADER_BYTES as u64 => {
            let mut io = AipsIo::new_read_only(file.try_clone()?);
            parse_descriptor_io(&mut io, file_bytes)
        }
        Err(err) => Err(err),
    }
}

fn oob_row(row: u64) -> StorageError {
    StorageError::FormatMismatch(format!("reference row {row} is out of bounds"))
}

/// Read a saved reference's selected row numbers without loading the whole
/// row map. An out-of-range row has no parent, as with an indexed forward.
pub(crate) fn read_selected_ref_rows(
    path: &Path,
    column: &str,
    rows: &[usize],
) -> Result<Option<SelectedRefRows>, StorageError> {
    let file = File::open(path)?;
    let file_bytes = file.metadata()?.len();
    let ParsedDescriptor::Ref {
        reference,
        start,
        count,
        wide,
    } = parse_descriptor(&file, file_bytes)?
    else {
        return Err(StorageError::FormatMismatch(
            "expected a saved reference table".into(),
        ));
    };
    if !reference.column_names.iter().any(|name| name == column) {
        return Ok(None);
    }
    let mut selected = vec![None; rows.len()];
    let view = RowMapView {
        file: &file,
        start,
        count,
        wide,
    };
    let mut target = RowTarget::OutOfPlace {
        input: rows,
        output: &mut selected,
    };
    resolve_rows(&view, &mut target)?;
    let parent_column = reference.parent_column(column).to_owned();
    Ok(Some(SelectedRefRows {
        parent_relative_path: reference.parent_relative_path,
        parent_column,
        rows: selected,
    }))
}

/// Read one descriptor along a reference chain, mapping `rows` in place and
/// translating `columns` in place when the descriptor is a `RefTable`.
///
/// Headers up to 2 KiB are parsed from a stack buffer, avoiding an 8 KiB
/// `BufReader` allocation and keeping sparse calls near the baseline heap.
pub(crate) fn read_ref_chain_step(
    path: &Path,
    rows: &mut [u64],
    columns: &mut [String],
) -> Result<RefChainStep, StorageError> {
    let file = File::open(path)?;
    let file_bytes = file.metadata()?.len();
    match parse_descriptor(&file, file_bytes)? {
        ParsedDescriptor::Plain { nrrow } => Ok(RefChainStep::Plain { nrrow }),
        ParsedDescriptor::Concat { nrrow } => Ok(RefChainStep::Concat { nrrow }),
        ParsedDescriptor::Ref {
            reference,
            start,
            count,
            wide,
        } => {
            for col in columns.iter_mut() {
                if !reference.column_names.iter().any(|name| name == col) {
                    return Err(StorageError::Schema(format!(
                        "RefTable references missing column {col}"
                    )));
                }
                let parent = reference.parent_column(col);
                if parent != col {
                    *col = parent.to_owned();
                }
            }
            if !rows.is_empty() {
                let view = RowMapView {
                    file: &file,
                    start,
                    count,
                    wide,
                };
                let mut target = RowTarget::InPlace(rows);
                resolve_rows(&view, &mut target)?;
            }
            Ok(RefChainStep::Ref {
                parent_relative_path: reference.parent_relative_path,
            })
        }
    }
}

/// Output of the initial `RefTable` hop when resolving a reference chain.
pub(crate) struct FirstRefChainStep {
    pub(crate) parent_relative_path: String,
    pub(crate) rows: Vec<u64>,
    pub(crate) columns: Vec<String>,
}

/// Like [`read_ref_chain_step`], but lazily initializes `rows` and `columns`
/// only when `path` is actually a `RefTable` (avoiding allocations on plain tables).
pub(crate) fn read_first_ref_chain_step(
    path: &Path,
    rows: &[usize],
    columns: &[String],
) -> Result<Option<FirstRefChainStep>, StorageError> {
    let file = File::open(path)?;
    let file_bytes = file.metadata()?.len();
    let ParsedDescriptor::Ref {
        reference,
        start,
        count,
        wide,
    } = parse_descriptor(&file, file_bytes)?
    else {
        return Ok(None);
    };
    let mut mapped_columns = Vec::with_capacity(columns.len());
    for col in columns {
        if !reference.column_names.iter().any(|name| name == col) {
            return Err(StorageError::Schema(format!(
                "RefTable references missing column {col}"
            )));
        }
        mapped_columns.push(reference.parent_column(col).to_owned());
    }
    let mut mapped_rows: Vec<u64> = rows.iter().map(|&r| r as u64).collect();
    if !mapped_rows.is_empty() {
        let view = RowMapView {
            file: &file,
            start,
            count,
            wide,
        };
        let mut target = RowTarget::InPlace(&mut mapped_rows);
        resolve_rows(&view, &mut target)?;
    }
    Ok(Some(FirstRefChainStep {
        parent_relative_path: reference.parent_relative_path,
        rows: mapped_rows,
        columns: mapped_columns,
    }))
}

fn resolve_rows(view: &RowMapView<'_>, target: &mut RowTarget<'_>) -> Result<(), StorageError> {
    let len = target.len();
    if len == 0 {
        return Ok(());
    }
    if len <= SPARSE_ROW_LIMIT {
        return resolve_sparse_stack(view, target);
    }

    let mut min_row = u64::MAX;
    let mut max_row = 0u64;
    let mut prev = 0u64;
    let mut has_prev = false;
    let mut non_decreasing = true;
    let mut in_bounds = 0usize;
    let strict = target.strict();
    for slot in 0..len {
        let row = target.input_row(slot);
        if row >= view.count {
            if strict {
                return Err(oob_row(row));
            }
            continue;
        }
        in_bounds += 1;
        if row < min_row {
            min_row = row;
        }
        if row > max_row {
            max_row = row;
        }
        if has_prev && row < prev {
            non_decreasing = false;
        }
        prev = row;
        has_prev = true;
    }
    if in_bounds == 0 {
        return Ok(());
    }
    if non_decreasing {
        return resolve_ordered(view, target, max_row);
    }

    let shift = view.block_shift();
    let min_block = min_row >> shift;
    let max_block = max_row >> shift;
    let span_blocks = usize::try_from(max_block - min_block + 1).ok();
    let direct_limit = len.clamp(64, MAX_DIRECT_BLOCKS);
    if let Some(span_blocks) = span_blocks
        && span_blocks <= direct_limit
        && u32::try_from(len).is_ok()
    {
        resolve_grouped_direct(view, target, min_block, span_blocks, in_bounds)
    } else if u32::try_from(len).is_ok() {
        resolve_grouped_sparse(view, target, in_bounds)
    } else {
        resolve_sparse_stack(view, target)
    }
}

fn resolve_sparse_stack(
    view: &RowMapView<'_>,
    target: &mut RowTarget<'_>,
) -> Result<(), StorageError> {
    let width = view.width();
    let window_cap = (SPARSE_WINDOW_BYTES / width) as u64;
    let window_mask = !(window_cap - 1);
    let mut window = [0u8; SPARSE_WINDOW_BYTES];
    let mut win_start = 0u64;
    let mut win_end = 0u64;
    let strict = target.strict();

    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row >= view.count {
            if strict {
                return Err(oob_row(row));
            }
            continue;
        }
        if row < win_start || row >= win_end {
            let start = row & window_mask;
            let end = view.count.min(start + window_cap);
            let bytes = (end - start) as usize * width;
            view.read_exact_at(start, &mut window[..bytes])?;
            win_start = start;
            win_end = end;
        }
        let mapped = view.decode(&window, (row - win_start) as usize * width);
        target.store(slot, mapped)?;
    }
    Ok(())
}

fn resolve_ordered(
    view: &RowMapView<'_>,
    target: &mut RowTarget<'_>,
    max_row: u64,
) -> Result<(), StorageError> {
    let width = view.width();
    let cap = view.block_entries() as u64;
    let mut buf = Vec::new();
    let mut buf_start = 0u64;
    let mut buf_end = 0u64;
    let limit = max_row + 1;

    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row >= view.count {
            continue;
        }
        if row < buf_start || row >= buf_end {
            let end = limit.min(row.saturating_add(cap));
            let bytes = (end - row) as usize * width;
            if buf.len() < bytes {
                buf.resize(bytes, 0);
            }
            view.read_exact_at(row, &mut buf[..bytes])?;
            buf_start = row;
            buf_end = end;
        }
        let mapped = view.decode(&buf, (row - buf_start) as usize * width);
        target.store(slot, mapped)?;
    }
    Ok(())
}

fn resolve_grouped_direct(
    view: &RowMapView<'_>,
    target: &mut RowTarget<'_>,
    min_block: u64,
    span_blocks: usize,
    in_bounds: usize,
) -> Result<(), StorageError> {
    let shift = view.block_shift();
    let mask = (view.block_entries() - 1) as u64;
    let mut counts = vec![0usize; span_blocks];
    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row < view.count {
            counts[((row >> shift) - min_block) as usize] += 1;
        }
    }

    let mut offsets = vec![0usize; span_blocks + 1];
    let mut acc = 0usize;
    for (b, &cnt) in counts.iter().enumerate() {
        offsets[b] = acc;
        acc += cnt;
    }
    offsets[span_blocks] = acc;
    let mut write = counts;
    write.copy_from_slice(&offsets[..span_blocks]);

    let mut grouped = vec![GroupedSlot { slot: 0, offset: 0 }; in_bounds];
    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row < view.count {
            let b = ((row >> shift) - min_block) as usize;
            let pos = write[b];
            write[b] = pos + 1;
            grouped[pos] = GroupedSlot {
                slot: slot as u32,
                offset: (row & mask) as u16,
            };
        }
    }

    let mut buf = Vec::new();
    let block_entries = view.block_entries() as u64;
    for b in 0..span_blocks {
        let slice = &grouped[offsets[b]..offsets[b + 1]];
        if slice.is_empty() {
            continue;
        }
        read_block_slice(
            view,
            (min_block + b as u64) * block_entries,
            slice,
            target,
            &mut buf,
        )?;
    }
    Ok(())
}

fn resolve_grouped_sparse(
    view: &RowMapView<'_>,
    target: &mut RowTarget<'_>,
    in_bounds: usize,
) -> Result<(), StorageError> {
    let shift = view.block_shift();
    let mask = (view.block_entries() - 1) as u64;
    let mut map: HashMap<u64, usize> = HashMap::new();
    let mut block_counts: Vec<(u64, usize)> = Vec::new();
    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row < view.count {
            let block = row >> shift;
            if let Some(&idx) = map.get(&block) {
                block_counts[idx].1 += 1;
            } else {
                let idx = block_counts.len();
                map.insert(block, idx);
                block_counts.push((block, 1));
            }
        }
    }
    // Sort only unique occupied block IDs so reads proceed monotonically.
    block_counts.sort_unstable_by_key(|&(block, _)| block);
    let mut offsets = Vec::with_capacity(block_counts.len() + 1);
    let mut acc = 0usize;
    for (idx, &(block, cnt)) in block_counts.iter().enumerate() {
        map.insert(block, idx);
        offsets.push(acc);
        acc += cnt;
    }
    offsets.push(acc);
    let mut write = offsets[..block_counts.len()].to_vec();

    let mut grouped = vec![GroupedSlot { slot: 0, offset: 0 }; in_bounds];
    for slot in 0..target.len() {
        let row = target.input_row(slot);
        if row < view.count {
            let idx = map[&(row >> shift)];
            let pos = write[idx];
            write[idx] = pos + 1;
            grouped[pos] = GroupedSlot {
                slot: slot as u32,
                offset: (row & mask) as u16,
            };
        }
    }

    let mut buf = Vec::new();
    let block_entries = view.block_entries() as u64;
    for (idx, &(block, _)) in block_counts.iter().enumerate() {
        let slice = &grouped[offsets[idx]..offsets[idx + 1]];
        read_block_slice(view, block * block_entries, slice, target, &mut buf)?;
    }
    Ok(())
}

fn read_block_slice(
    view: &RowMapView<'_>,
    block_start: u64,
    slice: &[GroupedSlot],
    target: &mut RowTarget<'_>,
    buf: &mut Vec<u8>,
) -> Result<(), StorageError> {
    if slice.len() == 1 {
        let entry = slice[0];
        let mapped = view.read_single(block_start + u64::from(entry.offset))?;
        return target.store(entry.slot as usize, mapped);
    }
    let mut min_off = u16::MAX;
    let mut max_off = 0u16;
    for &entry in slice {
        if entry.offset < min_off {
            min_off = entry.offset;
        }
        if entry.offset > max_off {
            max_off = entry.offset;
        }
    }
    let width = view.width();
    let bytes = (usize::from(max_off) - usize::from(min_off) + 1) * width;
    if buf.len() < bytes {
        buf.resize(bytes, 0);
    }
    view.read_exact_at(block_start + u64::from(min_off), &mut buf[..bytes])?;
    let data = &buf[..bytes];
    let min_off_usize = usize::from(min_off);

    match (target, view.wide) {
        (RowTarget::InPlace(rows), false) => {
            for &entry in slice {
                let off = (usize::from(entry.offset) - min_off_usize) * 4;
                let raw: [u8; 4] = data[off..off + 4].try_into().expect("4-byte entry");
                rows[entry.slot as usize] = u64::from(u32::from_be_bytes(raw));
            }
        }
        (RowTarget::InPlace(rows), true) => {
            for &entry in slice {
                let off = (usize::from(entry.offset) - min_off_usize) * 8;
                let raw: [u8; 8] = data[off..off + 8].try_into().expect("8-byte entry");
                rows[entry.slot as usize] = u64::from_be_bytes(raw);
            }
        }
        (out @ RowTarget::OutOfPlace { .. }, _) => {
            for &entry in slice {
                let off = (usize::from(entry.offset) - min_off_usize) * width;
                let mapped = view.decode(data, off);
                out.store(entry.slot as usize, mapped)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn issue_3056_grouped_sparse_matches_ground_truth_and_handles_oob() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        let count = 20_000u64;
        let expected: Vec<u64> = (0..count).map(|i| (i * 13 + 7) % count).collect();
        let mut bytes = Vec::with_capacity(count as usize * 4);
        for &v in &expected {
            bytes.extend_from_slice(&(v as u32).to_be_bytes());
        }
        tmp.write_all(&bytes).unwrap();
        let file = tmp.reopen().unwrap();
        let view = RowMapView {
            file: &file,
            start: 0,
            count,
            wide: false,
        };

        let input: Vec<usize> = vec![
            19_999, 0, 5_000, 12_345, 5_001, 4_096, 4_095, 19_998, 0, 8_192, 16_384, 1,
        ];
        let mut in_place: Vec<u64> = input.iter().map(|&r| r as u64).collect();
        let in_bounds = in_place.len();
        resolve_grouped_sparse(&view, &mut RowTarget::InPlace(&mut in_place), in_bounds).unwrap();
        assert_eq!(
            in_place,
            input.iter().map(|&r| expected[r]).collect::<Vec<_>>()
        );

        let mut opt_input = input.clone();
        opt_input.push(count as usize + 10);
        let mut out = vec![None; opt_input.len()];
        resolve_grouped_sparse(
            &view,
            &mut RowTarget::OutOfPlace {
                input: &opt_input,
                output: &mut out,
            },
            input.len(),
        )
        .unwrap();
        for (i, &r) in input.iter().enumerate() {
            assert_eq!(out[i], Some(expected[r] as usize));
        }
        assert_eq!(out[input.len()], None);
    }
}
