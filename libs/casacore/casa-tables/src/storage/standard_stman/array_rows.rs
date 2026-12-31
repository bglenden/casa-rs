// SPDX-License-Identifier: LGPL-3.0-or-later
//! Selected SSM array payloads and metadata share column and bucket registration.
use std::borrow::Cow;

use casa_core::RecordValue;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::retained::{RetainedScalarLayout, SelectedScalarLayout};
use super::*;

pub(super) trait ReadCell {
    type Cell: Clone;
    const SHAPE_ONLY: bool = false;
    fn indirect(
        &mut self,
        reader: Option<&mut StManArrayFileReader>,
        offset: i64,
        data_type: CasacoreDataType,
        desc: &ColumnDescContents,
        position: (usize, usize),
    ) -> Result<Option<Self::Cell>, StorageError>;
    fn direct(
        desc: &ColumnDescContents,
        value: ArrayValue,
    ) -> Result<Option<Self::Cell>, StorageError>;
}

struct Values;
impl ReadCell for Values {
    type Cell = ArrayValue;
    fn indirect(
        &mut self,
        reader: Option<&mut StManArrayFileReader>,
        offset: i64,
        data_type: CasacoreDataType,
        desc: &ColumnDescContents,
        (row, _slot): (usize, usize),
    ) -> Result<Option<Self::Cell>, StorageError> {
        read_ssm_indirect_cell(reader, offset, data_type, desc, row)
    }
    fn direct(
        _desc: &ColumnDescContents,
        value: ArrayValue,
    ) -> Result<Option<Self::Cell>, StorageError> {
        Ok(Some(value))
    }
}

struct Shapes;
impl ReadCell for Shapes {
    type Cell = Vec<usize>;
    const SHAPE_ONLY: bool = true;
    fn indirect(
        &mut self,
        reader: Option<&mut StManArrayFileReader>,
        offset: i64,
        _data_type: CasacoreDataType,
        desc: &ColumnDescContents,
        (row, _slot): (usize, usize),
    ) -> Result<Option<Self::Cell>, StorageError> {
        match reader {
            Some(reader) => reader.read_shape_in_scan(offset),
            None if offset == 0 => Ok(None),
            None => Err(StorageError::FormatMismatch(format!(
                "SSM array column '{}' row {row} has an offset without an array file",
                desc.col_name
            ))),
        }
    }
    fn direct(
        desc: &ColumnDescContents,
        _value: ArrayValue,
    ) -> Result<Option<Self::Cell>, StorageError> {
        checked_ssm_fixed_shape(&desc.shape).map(Some)
    }
}

struct Records;
impl ReadCell for Records {
    type Cell = RecordValue;

    fn indirect(
        &mut self,
        reader: Option<&mut StManArrayFileReader>,
        offset: i64,
        data_type: CasacoreDataType,
        desc: &ColumnDescContents,
        (row, _slot): (usize, usize),
    ) -> Result<Option<Self::Cell>, StorageError> {
        read_ssm_indirect_cell(reader, offset, data_type, desc, row)?
            .map(|array| decode_ssm_record(array, desc, row))
            .transpose()
    }

    fn direct(
        desc: &ColumnDescContents,
        _value: ArrayValue,
    ) -> Result<Option<Self::Cell>, StorageError> {
        Err(StorageError::FormatMismatch(format!(
            "SSM record column '{}' requires indirect storage",
            desc.col_name
        )))
    }
}

pub(in crate::storage) fn read_ssm_record_column_rows(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedScalarLayout>,
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
) -> Result<Option<Vec<Option<RecordValue>>>, StorageError> {
    if !col_descs
        .get(target_col_idx)
        .is_some_and(|desc| desc.is_record())
    {
        return Ok(None);
    }
    read(
        file_path,
        dm_blob,
        retained,
        col_descs,
        target_col_idx,
        selected_rows,
        &mut Records,
    )
}

struct MatchingValues<'a>(&'a [usize]);

impl ReadCell for MatchingValues<'_> {
    type Cell = ArrayValue;

    fn indirect(
        &mut self,
        reader: Option<&mut StManArrayFileReader>,
        offset: i64,
        data_type: CasacoreDataType,
        desc: &ColumnDescContents,
        position: (usize, usize),
    ) -> Result<Option<Self::Cell>, StorageError> {
        let Some(reader) = reader else {
            return Values.indirect(None, offset, data_type, desc, position);
        };
        reader
            .read_array_at_with_shape(offset, data_type, self.0)
            .map_err(|error| {
                StorageError::FormatMismatch(format!(
                    "SSM column '{}' row {}: {error}",
                    desc.col_name, position.0
                ))
            })
    }

    fn direct(
        _desc: &ColumnDescContents,
        value: ArrayValue,
    ) -> Result<Option<Self::Cell>, StorageError> {
        Ok(Some(value))
    }
}

pub(crate) fn read_ssm_array_rows_with_shape(
    file_path: &Path,
    dm_blob: &[u8],
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
    expected: &[usize],
) -> Result<Option<Vec<Option<ArrayValue>>>, StorageError> {
    let desc = col_descs.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch("SSM array column binding is missing".into())
    })?;
    if !desc.is_array || is_ssm_variable_string(desc) {
        return Ok(None);
    }
    if !is_ssm_array_file_indirect(desc) {
        let shape = checked_ssm_fixed_shape(&desc.shape)?;
        if shape.as_slice() != expected {
            return Err(StorageError::FormatMismatch(format!(
                "SSM column '{}' has shape {:?}, expected {expected:?}",
                desc.col_name, desc.shape
            )));
        }
    }
    read(
        file_path,
        dm_blob,
        None,
        col_descs,
        target_col_idx,
        selected_rows,
        &mut MatchingValues(expected),
    )
}

/// Index decoding and bucket/read-ahead allocations of a selected array
/// read. Cell payloads and request slots are charged separately.
pub(crate) fn selected_array_workspace_bytes(
    path: &Path,
    dm_bytes: usize,
) -> Result<usize, StorageError> {
    let header = parse_ssm_header(&mut DataFile::open(path)?)?;
    // The encoded index and the decoded arrays overlap, and older 32-bit
    // indices may hold both their original counters and the widened copy.
    let index = 4usize
        .saturating_mul(header.index_length as usize)
        .saturating_add((header.nr_indices as usize).saturating_mul(size_of::<SsmIndex>()));
    let buckets = 3usize.saturating_mul(header.bucket_size as usize);
    Ok(index
        .saturating_add(buckets)
        .saturating_add(4usize.saturating_mul(dm_bytes))
        .saturating_add(64 << 10))
}

pub(in crate::storage) fn read_ssm_array_column_rows(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedScalarLayout>,
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
) -> Result<Option<Vec<Option<ArrayValue>>>, StorageError> {
    if let Some(desc) = col_descs.get(target_col_idx)
        && desc.is_array
        && is_ssm_variable_string(desc)
    {
        return read_string_array_rows(
            file_path,
            dm_blob,
            retained,
            desc,
            target_col_idx,
            selected_rows,
        )
        .map(Some);
    }
    read(
        file_path,
        dm_blob,
        retained,
        col_descs,
        target_col_idx,
        selected_rows,
        &mut Values,
    )
}

fn read_string_array_rows(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedScalarLayout>,
    desc: &ColumnDescContents,
    column_idx: usize,
    selected_rows: &[usize],
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    if selected_rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut file = DataFile::open(file_path)?;
    let parsed;
    let SelectedScalarLayout {
        header,
        dm_info,
        indices,
    } = match retained.and_then(|layout| layout.for_file(&file)) {
        Some(layout) => layout,
        None => {
            parsed = SelectedScalarLayout::read(&mut file, dm_blob)?;
            &parsed
        }
    };
    let (offset, index_nr) = selected_binding(dm_info, desc, column_idx)?;
    let index = selected_index(indices, index_nr, desc)?;
    let mut requests: Vec<_> = selected_rows.iter().copied().enumerate().collect();
    requests.sort_unstable_by_key(|&(_, row)| row);
    let mut values = vec![None; selected_rows.len()];
    let mut buckets = LastBucket::default();
    let mut start = 0;
    while start < requests.len() {
        let first_row = requests[start].1;
        let (_, _, bucket_last_row) = index.find_bucket(first_row as u64).ok_or_else(|| {
            StorageError::FormatMismatch(format!("SSM index has no bucket for row {first_row}"))
        })?;
        let end =
            start + requests[start..].partition_point(|&(_, row)| row as u64 <= bucket_last_row);
        let selected = &requests[start..end];
        let rows = (selected[selected.len() - 1].1 - first_row)
            .checked_add(1)
            .ok_or_else(|| StorageError::FormatMismatch("SSM row span overflow".into()))?;
        let ColumnRawData::Int32(locators) = read_column_from_buckets(
            &mut file,
            header,
            index,
            offset,
            CasacoreDataType::TpInt,
            0,
            3,
            first_row,
            rows,
        )?
        else {
            unreachable!("SSM string locators contain three Int32 values");
        };
        for &(slot, row) in selected {
            let base = (row - first_row) * 3;
            let [bucket, offset, length] = locators[base..base + 3]
                .try_into()
                .expect("three SSM string references");
            values[slot] = match read_ssm_string_array_value(
                &mut file,
                header,
                &mut buckets,
                bucket,
                offset,
                length,
                (!desc.shape.is_empty()).then_some(desc.shape.as_slice()),
            ).map_err(|error| StorageError::FormatMismatch(format!(
                "SSM string array column '{}' row {row} locator ({bucket}, {offset}, {length}): {error}",
                desc.col_name,
            )))? {
                Some(Value::Array(array)) => Some(array),
                None => None,
                Some(_) => unreachable!("SSM string-array reader returns an array"),
            };
        }
        start = end;
    }
    Ok(values)
}

pub(crate) fn read_ssm_array_column_shapes(
    file_path: &Path,
    dm_blob: &[u8],
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
) -> Result<Option<Vec<Option<Vec<usize>>>>, StorageError> {
    let Some(desc) = col_descs.get(target_col_idx) else {
        return Err(StorageError::FormatMismatch(
            "SSM shape column index is out of range".to_string(),
        ));
    };
    if !desc.is_array {
        return Ok(None);
    }
    // Direct fixed-shape arrays are always defined and need no payload read.
    if !desc.shape.is_empty() && !is_ssm_array_file_indirect(desc) {
        let shape = checked_ssm_fixed_shape(&desc.shape)?;
        return Ok(Some(vec![Some(shape); selected_rows.len()]));
    }
    read(
        file_path,
        dm_blob,
        None,
        col_descs,
        target_col_idx,
        selected_rows,
        &mut Shapes,
    )
}

pub(super) fn read<R: ReadCell>(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedScalarLayout>,
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
    cells: &mut R,
) -> Result<Option<Vec<Option<R::Cell>>>, StorageError> {
    if selected_rows.is_empty() {
        return Ok(Some(Vec::new()));
    }

    if target_col_idx >= col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "SSM array column index {target_col_idx} is out of range"
        )));
    }
    let col_desc = col_descs[target_col_idx];
    if (!col_desc.is_array && !col_desc.is_record()) || is_ssm_variable_string(col_desc) {
        return Ok(None);
    }

    let mut file = DataFile::open(file_path)?;
    let retained_layout = retained.and_then(|layout| layout.for_file(&file));
    let header_owned;
    let dm_info_owned;
    let (header, dm_info) = match retained_layout {
        Some(layout) => (&layout.header, &layout.dm_info),
        None => {
            header_owned = parse_ssm_header(&mut file)?;
            dm_info_owned = parse_ssm_dm_blob(dm_blob)?;
            (&header_owned, &dm_info_owned)
        }
    };

    let (column_offset, index_nr) = selected_binding(dm_info, col_desc, target_col_idx)?;
    let indirect = is_ssm_indirect(col_desc);
    if retained_layout.is_none()
        && let [row] = selected_rows
        && indirect
        && R::SHAPE_ONLY
    {
        let (mut file, bucket, first) =
            index::single_row_bucket(file, header, index_nr, *row as u64)?;
        let position = indirect_offset_position(header, column_offset, col_desc, *row, first)?;
        let offset = read_indirect_offset(&mut file, header, bucket, position)?;
        let mut reader = open_indirect_array(file_path, header)?;
        let data_type =
            CasacoreDataType::from_primitive_type(col_desc.require_primitive_type()?, false);
        let shape = cells.indirect(reader.as_mut(), offset, data_type, col_desc, (*row, 0))?;
        return Ok(Some(vec![shape]));
    }
    let indices_owned;
    let indices = match retained_layout {
        Some(layout) => &layout.indices,
        None => {
            indices_owned = parse_ssm_indices(&mut file, header)?;
            &indices_owned
        }
    };
    let index = selected_index(indices, index_nr, col_desc)?;
    let nrelem = if indirect {
        1
    } else if col_desc.nrdim > 0 && !col_desc.shape.is_empty() {
        checked_ssm_element_count(&col_desc.shape)?
    } else {
        return Ok(None);
    };
    // Decode only selected rows. Read-ahead retains at most 32 KiB of encoded
    // source bytes plus one bucket, independently of gaps in the selection.
    let mut requests = selected_rows
        .iter()
        .copied()
        .enumerate()
        .map(|(slot, row)| (row, slot))
        .collect::<Vec<_>>();
    requests.sort_unstable();
    if indirect {
        let indirect = IndirectColumn {
            header,
            index,
            desc: col_desc,
            column_offset,
            array_file: open_indirect_array(file_path, header)?,
            data_type: if col_desc.is_record() {
                CasacoreDataType::TpUChar
            } else {
                CasacoreDataType::from_primitive_type(col_desc.require_primitive_type()?, false)
            },
        };
        return indirect.read(file, &requests, cells).map(Some);
    }
    // A packed Bool bucket can expand to eight times its size. Keep it
    // packed until we can decode each requested row into its final array.
    let bool_shape = if col_desc.data_type == CasacoreDataType::TpBool {
        Some(checked_ssm_fixed_shape(&col_desc.shape)?)
    } else {
        None
    };
    let mut packed = Vec::new();
    let mut values = vec![None; selected_rows.len()];
    let mut start = 0;
    while start < requests.len() {
        let first_row = requests[start].0;
        let (bucket_nr, bucket_first_row, bucket_last_row) =
            index.find_bucket(first_row as u64).ok_or_else(|| {
                StorageError::FormatMismatch(format!("SSM index has no bucket for row {first_row}"))
            })?;
        let end =
            start + requests[start..].partition_point(|(row, _)| *row as u64 <= bucket_last_row);
        let group = &requests[start..end];
        let nrrow = (group[group.len() - 1].0 - first_row)
            .checked_add(1)
            .ok_or_else(|| StorageError::FormatMismatch("SSM row span overflow".into()))?;
        if let Some(shape) = &bool_shape {
            let first = usize::try_from(bucket_first_row)
                .ok()
                .and_then(|start| first_row.checked_sub(start))
                .ok_or_else(|| {
                    StorageError::FormatMismatch("SSM bool row outside bucket".into())
                })?;
            let bits = bucket_bool_bits(header, column_offset, first, nrrow, nrelem)?;
            let byte = bits.start / 8;
            packed.resize(bits.end.div_ceil(8) - byte, 0);
            read_bucket_range(
                &mut file,
                header,
                bucket_nr,
                column_offset + byte,
                &mut packed,
            )?;
            for &(row, slot) in group {
                let offset = bits.start % 8 + (row - first_row) * nrelem;
                let flags = read_bool_bits(&packed, offset, nrelem);
                let array = ArrayD::from_shape_vec(IxDyn(shape).f(), flags)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                values[slot] = R::direct(col_desc, ArrayValue::Bool(array))?;
            }
        } else {
            let raw = read_column_from_buckets(
                &mut file,
                header,
                index,
                column_offset,
                col_desc.data_type,
                col_desc.max_length,
                nrelem,
                first_row,
                nrrow,
            )?;
            for &(row, slot) in group {
                let value = extract_row_value(&raw, col_desc, row - first_row, nrrow)?;
                let Value::Array(array) = value else {
                    return Err(StorageError::FormatMismatch(format!(
                        "SSM direct array column '{}' row {row} expected array value, found {:?}",
                        col_desc.col_name,
                        value.kind()
                    )));
                };
                values[slot] = R::direct(col_desc, array)?;
            }
        }
        start = end;
    }
    Ok(Some(values))
}

fn selected_binding(
    info: &SsmDmInfo,
    desc: &ColumnDescContents,
    col_idx: usize,
) -> Result<(usize, usize), StorageError> {
    let Some((&offset, &index_nr)) = info
        .column_offsets
        .get(col_idx)
        .zip(info.col_index_map.get(col_idx))
    else {
        return Err(StorageError::FormatMismatch(format!(
            "SSM column '{}' missing dm blob metadata",
            desc.col_name,
        )));
    };
    Ok((offset as usize, index_nr as usize))
}

fn selected_index<'a>(
    indices: &'a [SsmIndex],
    index_nr: usize,
    desc: &ColumnDescContents,
) -> Result<&'a SsmIndex, StorageError> {
    indices.get(index_nr).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "SSM column '{}' references index {index_nr} but only {} indices exist",
            desc.col_name,
            indices.len()
        ))
    })
}

fn open_indirect_array(
    file: &Path,
    header: &SsmHeader,
) -> Result<Option<StManArrayFileReader>, StorageError> {
    let array_path = indirect_array_path(file);
    DataFile::is_file(&array_path)
        .then(|| StManArrayFileReader::open(&array_path, header.big_endian))
        .transpose()
}

/// Source for a surviving indirect array column. The structural edit holds
/// the manager stable until the replacement has been staged.
pub(crate) struct IndirectRewriteReader<'a> {
    file: DataFile,
    buckets: LastBucket,
    layout: Cow<'a, SelectedScalarLayout>,
    array_file: Option<StManArrayFileReader>,
    desc: &'a ColumnDescContents,
    data_type: CasacoreDataType,
    column_offset: usize,
    index_nr: usize,
}

impl<'a> IndirectRewriteReader<'a> {
    pub(crate) fn open(
        path: &Path,
        dat: &'a crate::storage::table_control::TableDatContents,
        manager: &crate::storage::table_control::DataManagerEntry,
        desc: &'a ColumnDescContents,
    ) -> Result<Option<Self>, StorageError> {
        if !is_ssm_array_file_indirect(desc)
            || desc.data_type == CasacoreDataType::TpString
            || desc.is_record()
        {
            return Ok(None);
        }
        // Look up the original manager slot. Removing an earlier column can shift it.
        let Some(slot) = dat
            .column_set
            .columns
            .iter()
            .filter(|c| c.dm_seq_nr == manager.seq_nr)
            .position(|c| c.original_name == desc.col_name)
        else {
            return Ok(None);
        };
        let mut file = DataFile::open(path)?;
        let layout = match dat
            .standard
            .get(manager.seq_nr)
            .and_then(|r| r.for_file(&file))
        {
            Some(layout) => Cow::Borrowed(layout),
            None => Cow::Owned(SelectedScalarLayout::read(&mut file, &manager.data)?),
        };
        let (column_offset, index_nr) = selected_binding(&layout.dm_info, desc, slot)?;
        Ok(Some(Self {
            file,
            buckets: LastBucket::default(),
            array_file: open_indirect_array(path, &layout.header)?,
            data_type: CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false),
            layout,
            desc,
            column_offset,
            index_nr,
        }))
    }

    pub(crate) fn read(&mut self, row: usize) -> Result<Option<Value>, StorageError> {
        let header = &self.layout.header;
        let index = selected_index(&self.layout.indices, self.index_nr, self.desc)?;
        let (bucket_nr, first, _) = index.find_bucket(row as u64).ok_or_else(|| {
            StorageError::FormatMismatch(format!("SSM index has no bucket for row {row}"))
        })?;
        let position = indirect_offset_position(header, self.column_offset, self.desc, row, first)?;
        let bucket = self.buckets.read(&mut self.file, header, bucket_nr)?;
        let bytes = bucket[position..position + 8]
            .try_into()
            .expect("checked eight-byte offset");
        let offset = decode_offset(header, bytes);
        Ok(read_ssm_indirect_cell(
            self.array_file.as_mut(),
            offset,
            self.data_type,
            self.desc,
            row,
        )?
        .map(Value::Array))
    }
}

fn read_indirect_offset(
    file: &mut DataFile,
    header: &SsmHeader,
    bucket: u32,
    position: usize,
) -> Result<i64, StorageError> {
    let mut bytes = [0; 8];
    read_bucket_range(file, header, bucket, position, &mut bytes)?;
    Ok(decode_offset(header, bytes))
}

fn indirect_offset_position(
    header: &SsmHeader,
    column_offset: usize,
    desc: &ColumnDescContents,
    row: usize,
    bucket_start: u64,
) -> Result<usize, StorageError> {
    usize::try_from(bucket_start)
        .ok()
        .and_then(|start| row.checked_sub(start))
        .and_then(|relative| relative.checked_mul(8))
        .and_then(|at| column_offset.checked_add(at))
        .filter(|&at| {
            at.checked_add(8)
                .is_some_and(|end| end <= header.bucket_size as usize)
        })
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "SSM indirect column {} row {row} offset outside bucket",
                desc.col_name
            ))
        })
}

fn decode_offset(header: &SsmHeader, bytes: [u8; 8]) -> i64 {
    if header.big_endian {
        i64::from_be_bytes(bytes)
    } else {
        i64::from_le_bytes(bytes)
    }
}

struct IndirectColumn<'a> {
    header: &'a SsmHeader,
    index: &'a SsmIndex,
    desc: &'a ColumnDescContents,
    column_offset: usize,
    array_file: Option<StManArrayFileReader>,
    data_type: CasacoreDataType,
}

impl IndirectColumn<'_> {
    fn read<R: ReadCell>(
        mut self,
        file: DataFile,
        requests: &[(usize, usize)],
        cells: &mut R,
    ) -> Result<Vec<Option<R::Cell>>, StorageError> {
        let mut buckets = ReadBuckets::new(file)?;
        let mut values = vec![None; requests.len()];
        let mut start = 0;
        while start < requests.len() {
            let first_row = requests[start].0;
            let (number, bucket_start, bucket_end) =
                self.index.find_bucket(first_row as u64).ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "SSM index has no bucket for row {first_row}"
                    ))
                })?;
            let end =
                start + requests[start..].partition_point(|(row, _)| *row as u64 <= bucket_end);
            let bucket = buckets.read(self.header, number)?;
            for &(row, slot) in &requests[start..end] {
                let at = indirect_offset_position(
                    self.header,
                    self.column_offset,
                    self.desc,
                    row,
                    bucket_start,
                )?;
                let bytes = bucket[at..at + 8]
                    .try_into()
                    .expect("checked eight-byte offset");
                let offset = decode_offset(self.header, bytes);
                values[slot] = cells.indirect(
                    self.array_file.as_mut(),
                    offset,
                    self.data_type,
                    self.desc,
                    (row, slot),
                )?;
            }
            start = end;
        }
        Ok(values)
    }
}
