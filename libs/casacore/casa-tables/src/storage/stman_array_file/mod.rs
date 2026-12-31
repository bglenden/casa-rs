// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared reader/writer for the `StManArrayFile` binary format.
//!
//! `StManAipsIO`, `StandardStMan` and `IncrementalStMan` use this format for
//! indirect arrays. The file sits alongside the main data file with an
//! `i` suffix (e.g. `table.f0i`).
//!
//! ## On-disk layout
//!
//! | Offset | Field              | Bytes |
//! |--------|--------------------|-------|
//! |  0     | `version: u32`     | 4     |
//! |  4     | `file_length: i64` | 8     |
//! | 12     | alignment padding  | 0 or 4 |
//!
//! Each array record starts at an **8-byte aligned** offset and contains:
//!
//! ```text
//! [if version > 0]  ref_count : u32
//! ndim              : u32
//! shape[0..ndim]    : i32 × ndim
//! data              : canonical-encoded flat array (Fortran order)
//! ```
//!
//! Booleans are bit-packed (1 bit per element, LSB-first).
//! Strings use an indirection layer: the data area stores `u32` file offsets;
//! each offset points to `u32(length) + raw chars` elsewhere in the file.
//!
//! ## C++ reference
//!
//! - `casacore::StManArrayFile`  (`StArrayFile.h / StArrayFile.cc`)
//! - `casacore::StIndArray`      (`StIndArray.h / StIndArray.cc`)

use std::borrow::Cow;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use casa_core::{ArrayValue, Value};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

mod typed;
pub(crate) use typed::CanonicalArrayElement;

use super::StorageError;
use super::canonical::is_fortran_contiguous;
use super::data_file::DataFile;
use super::data_type::CasacoreDataType;

// ---------------------------------------------------------------------------
// Byte-order helpers (local to this module)
// ---------------------------------------------------------------------------

/// Byte order for canonical encoding in the array file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArrayFileByteOrder {
    Big,
    Little,
}

macro_rules! endian_read {
    ($name:ident, $ty:ty) => {
        fn $name(
            f: &mut (impl Read + ?Sized),
            bo: ArrayFileByteOrder,
        ) -> Result<$ty, StorageError> {
            let mut buf = [0u8; size_of::<$ty>()];
            f.read_exact(&mut buf)?;
            Ok(match bo {
                ArrayFileByteOrder::Big => <$ty>::from_be_bytes(buf),
                ArrayFileByteOrder::Little => <$ty>::from_le_bytes(buf),
            })
        }
    };
}

macro_rules! endian_write {
    ($name:ident, $ty:ty) => {
        fn $name(
            f: &mut (impl Write + ?Sized),
            val: $ty,
            bo: ArrayFileByteOrder,
        ) -> Result<(), StorageError> {
            let bytes = match bo {
                ArrayFileByteOrder::Big => val.to_be_bytes(),
                ArrayFileByteOrder::Little => val.to_le_bytes(),
            };
            f.write_all(&bytes)?;
            Ok(())
        }
    };
}

endian_read!(read_u32, u32);
endian_read!(read_i32, i32);
endian_read!(read_i64, i64);
endian_read!(read_f32, f32);
endian_read!(read_f64, f64);

endian_write!(write_i16, i16);
endian_write!(write_u16, u16);
endian_write!(write_u32, u32);
endian_write!(write_i32, i32);
endian_write!(write_i64, i64);
endian_write!(write_f32, f32);
endian_write!(write_f64, f64);

/// Read the version, logical file length and actual cursor position.
fn read_header(
    file: &mut impl Read,
    bo: ArrayFileByteOrder,
) -> Result<(u32, i64, u64), StorageError> {
    let version = read_u32(file, bo)?;
    let length = read_i64(file, bo)?;
    if length < 16 {
        return Err(StorageError::FormatMismatch(format!(
            "invalid StManArrayFile header length {length}"
        )));
    }
    // Older casacore files without records can end after the length field.
    // StManArrayFile::resync still reports 16 as the first append offset.
    let pos = if length == 16 {
        12
    } else {
        file.read_exact(&mut [0; 4])?;
        16
    };
    Ok((version, length, pos))
}

// ---------------------------------------------------------------------------
// Exact canonical payload sizing and fallible allocation helpers
// ---------------------------------------------------------------------------

/// Compute the exact canonical payload size in bytes for `count` elements.
/// Rejects unsupported types even when `count == 0`.
fn checked_payload_bytes(dt: CasacoreDataType, count: usize) -> Result<u64, StorageError> {
    let count_u64 = count as u64;
    let width: u64 = match dt {
        CasacoreDataType::TpBool => return Ok(count.div_ceil(8) as u64),
        CasacoreDataType::TpUChar => 1,
        CasacoreDataType::TpShort | CasacoreDataType::TpUShort => 2,
        CasacoreDataType::TpInt
        | CasacoreDataType::TpUInt
        | CasacoreDataType::TpFloat
        | CasacoreDataType::TpString => 4,
        CasacoreDataType::TpDouble | CasacoreDataType::TpInt64 | CasacoreDataType::TpComplex => 8,
        CasacoreDataType::TpDComplex => 16,
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported array file data type: {dt:?}"
            )));
        }
    };
    count_u64.checked_mul(width).ok_or_else(|| {
        StorageError::FormatMismatch("indirect array payload size overflows u64".into())
    })
}

fn try_alloc_vec<T>(count: usize, what: &str) -> Result<Vec<T>, StorageError> {
    let mut vals = Vec::new();
    vals.try_reserve_exact(count)
        .map_err(|err| StorageError::FormatMismatch(format!("cannot allocate {what}: {err}")))?;
    Ok(vals)
}

fn read_typed_vec<T, const N: usize>(
    file: &mut (impl Read + ?Sized),
    bo: ArrayFileByteOrder,
    count: usize,
    decode: impl Fn([u8; N], ArrayFileByteOrder) -> T,
) -> Result<Vec<T>, StorageError> {
    let mut vals = try_alloc_vec(count, "indirect array payload")?;
    const CHUNK_BYTES: usize = 4096;
    let chunk_elems = (CHUNK_BYTES / N).max(1);
    let mut buf = [0u8; CHUNK_BYTES];
    let mut remaining = count;
    while remaining > 0 {
        let take = remaining.min(chunk_elems);
        let slice = &mut buf[..take * N];
        file.read_exact(slice)?;
        for &bytes in slice.as_chunks::<N>().0 {
            vals.push(decode(bytes, bo));
        }
        remaining -= take;
    }
    Ok(vals)
}

fn shaped_array<T>(shape: &[usize], vals: Vec<T>) -> Result<ArrayD<T>, StorageError> {
    ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
        .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// Reader for the `StManArrayFile` binary format.
///
/// Corresponds to C++ `casacore::StManArrayFile` in read mode.
pub(crate) struct StManArrayFileReader {
    file: BufReader<DataFile>,
    bo: ArrayFileByteOrder,
    version: u32,
    /// Tracked logical position to avoid unnecessary seeks.
    pos: u64,
}

/// The shape casacore stores for an array cell of shape `shape`. A
/// 0-dimensional casa-types array holds one element, which casacore's
/// 0-dimensional shape, the empty `IPosition`, cannot: casacore reads such
/// a shape as no elements (#923). It is stored as `[1]`, so its element
/// survives.
pub(super) fn stored_shape(shape: &[usize]) -> Vec<usize> {
    stored_shape_ref(shape).to_vec()
}

pub(super) fn stored_shape_ref(shape: &[usize]) -> &[usize] {
    if shape.is_empty() { &[1] } else { shape }
}

impl StManArrayFileReader {
    /// Open an existing array file.
    pub(crate) fn open(path: &Path, big_endian: bool) -> Result<Self, StorageError> {
        let mut file = BufReader::new(DataFile::open(path)?);
        let bo = if big_endian {
            ArrayFileByteOrder::Big
        } else {
            ArrayFileByteOrder::Little
        };

        let (version, _file_length, pos) = read_header(&mut file, bo)?;
        Ok(Self {
            file,
            bo,
            version,
            pos,
        })
    }

    pub(super) fn check_readable_span(
        &self,
        end: u64,
        bytes: u64,
        what: &str,
    ) -> Result<(), StorageError> {
        if bytes > 4096 {
            let file_len = self.file.get_ref().len()?;
            if end > file_len {
                return Err(StorageError::FormatMismatch(format!(
                    "{what} ({bytes} bytes ending at {end}) exceeds file length {file_len}"
                )));
            }
        }
        Ok(())
    }

    /// A scan can skip interleaved columns or revisit a shared record.
    /// Leave distant seeks and unknown positions to the header reader.
    fn seek_nearby_record(&mut self, offset: i64) -> Result<(), StorageError> {
        if offset > 0
            && let Ok(position) = i64::try_from(self.pos)
            && position != offset
            && position.abs_diff(offset) <= self.file.capacity() as u64
        {
            self.pos = u64::MAX;
            self.file.seek_relative(offset - position)?;
            self.pos = offset as u64;
        }
        Ok(())
    }

    pub(super) fn read_shape_in_scan(
        &mut self,
        offset: i64,
    ) -> Result<Option<Vec<usize>>, StorageError> {
        self.seek_nearby_record(offset)?;
        self.read_shape_at(offset)
    }

    /// Read only an indirect cell's shape, without reading its payload.
    ///
    /// This is `StManArrayFile::getShape`: offset zero is undefined; a
    /// stored zero-dimensional empty array has the canonical shape `[0]`.
    pub(crate) fn read_shape_at(
        &mut self,
        offset: i64,
    ) -> Result<Option<Vec<usize>>, StorageError> {
        let mut shape = Vec::new();
        self.read_shape_into(offset, &mut shape)
            .map(|defined| defined.then_some(shape))
    }

    /// Read shape metadata into a reusable buffer. False denotes undefined.
    pub(crate) fn read_shape_into(
        &mut self,
        offset: i64,
        shape: &mut Vec<usize>,
    ) -> Result<bool, StorageError> {
        self.read_shape_into_with_rank(offset, shape, None)
    }

    fn read_shape_into_with_rank(
        &mut self,
        offset: i64,
        shape: &mut Vec<usize>,
        expected_rank: Option<usize>,
    ) -> Result<bool, StorageError> {
        shape.clear();
        if offset == 0 {
            return Ok(false);
        }
        let target = u64::try_from(offset).map_err(|_| {
            StorageError::FormatMismatch("negative indirect array offset".to_string())
        })?;
        // Any failed seek/header read leaves the physical cursor uncertain.
        let previous = std::mem::replace(&mut self.pos, u64::MAX);
        if previous != target {
            if let Some(gap) = target.checked_sub(previous).filter(|gap| *gap < 8) {
                // Aligned records commonly leave only a few padding bytes.
                // Preserve the buffered payload rather than seeking the file.
                self.file.seek_relative(gap as i64)?;
            } else {
                self.file.seek(SeekFrom::Start(target))?;
            }
        }
        if self.version > 0 {
            let _ref_count = read_u32(&mut self.file, self.bo)?;
        }
        let ndim = read_u32(&mut self.file, self.bo)? as usize;
        if let Some(expected) = expected_rank
            && ndim.max(1) != expected
        {
            return Err(StorageError::FormatMismatch(format!(
                "indirect array rank {ndim}, expected {expected}"
            )));
        }
        let header_prefix = if self.version > 0 { 8u64 } else { 4u64 };
        let dims_bytes = (ndim as u64).checked_mul(4).ok_or_else(|| {
            StorageError::FormatMismatch("indirect array shape size overflow".to_string())
        })?;
        let data_pos = target
            .checked_add(header_prefix)
            .and_then(|pos| pos.checked_add(dims_bytes))
            .ok_or_else(|| {
                StorageError::FormatMismatch("indirect array header offset overflow".to_string())
            })?;
        if ndim > 64 {
            let file_len = self.file.get_ref().len()?;
            if data_pos > file_len {
                return Err(StorageError::FormatMismatch(format!(
                    "indirect array rank {ndim} exceeds file length {file_len}"
                )));
            }
        }
        shape.try_reserve_exact(ndim).map_err(|err| {
            StorageError::FormatMismatch(format!("cannot allocate indirect array shape: {err}"))
        })?;
        for _ in 0..ndim {
            let dimension = read_i32(&mut self.file, self.bo)?;
            shape.push(usize::try_from(dimension).map_err(|_| {
                StorageError::FormatMismatch("negative indirect array dimension".to_string())
            })?);
        }
        self.pos = data_pos;
        if ndim == 0 {
            shape.push(0);
        }
        Ok(true)
    }

    /// Read an array at the given file offset; zero is undefined.
    pub(crate) fn read_array_at(
        &mut self,
        offset: i64,
        dt: CasacoreDataType,
    ) -> Result<Option<Value>, StorageError> {
        let Some(shape) = self.read_shape_at(offset)? else {
            return Ok(None);
        };
        self.read_array_data(dt, &shape).map(Some)
    }

    pub(crate) fn read_array_at_with_shape(
        &mut self,
        offset: i64,
        dt: CasacoreDataType,
        expected: &[usize],
    ) -> Result<Option<ArrayValue>, StorageError> {
        let mut shape = Vec::new();
        if !self.read_shape_into_with_rank(offset, &mut shape, Some(expected.len()))? {
            return Ok(None);
        }
        if shape != expected {
            return Err(StorageError::FormatMismatch(format!(
                "indirect array shape {shape:?}, expected {expected:?}"
            )));
        }
        let Value::Array(array) = self.read_array_data(dt, &shape)? else {
            unreachable!("indirect array data decodes to an array");
        };
        Ok(Some(array))
    }

    fn read_array_data(
        &mut self,
        dt: CasacoreDataType,
        shape: &[usize],
    ) -> Result<Value, StorageError> {
        let count = shape.iter().try_fold(1usize, |size, &dimension| {
            size.checked_mul(dimension).ok_or_else(|| {
                StorageError::FormatMismatch("indirect array shape overflows usize".to_string())
            })
        })?;
        // Validate data type and exact byte size before the empty fast path.
        let payload_bytes = checked_payload_bytes(dt, count)?;
        if count == 0 {
            return Ok(make_empty_array(dt, shape));
        }
        // Typed reads can fail after consuming part of a cell, including
        // strings that seek internally. Restore knowledge only on success.
        let data_position = std::mem::replace(&mut self.pos, u64::MAX);
        let mut end = data_position.checked_add(payload_bytes).ok_or_else(|| {
            StorageError::FormatMismatch("indirect array payload offset overflow".to_string())
        })?;
        self.check_readable_span(end, payload_bytes, "indirect array payload")?;
        let bo = self.bo;
        macro_rules! read_prim {
            ($ty:ty) => {
                shaped_array(
                    shape,
                    read_typed_vec(&mut self.file, bo, count, |b, o| match o {
                        ArrayFileByteOrder::Big => <$ty>::from_be_bytes(b),
                        ArrayFileByteOrder::Little => <$ty>::from_le_bytes(b),
                    })?,
                )?
            };
        }
        let value = match dt {
            CasacoreDataType::TpBool => {
                let byte_count = count.div_ceil(8);
                let mut buf = try_alloc_vec(byte_count, "indirect bool buffer")?;
                buf.resize(byte_count, 0);
                self.file.read_exact(&mut buf)?;
                let mut vals = try_alloc_vec(count, "indirect bool array")?;
                for i in 0..count {
                    vals.push((buf[i / 8] >> (i % 8)) & 1 != 0);
                }
                ArrayValue::Bool(shaped_array(shape, vals)?)
            }
            CasacoreDataType::TpUChar => {
                let mut vals = try_alloc_vec(count, "indirect u8 array")?;
                vals.resize(count, 0);
                self.file.read_exact(&mut vals)?;
                ArrayValue::UInt8(shaped_array(shape, vals)?)
            }
            CasacoreDataType::TpShort => ArrayValue::Int16(read_prim!(i16)),
            CasacoreDataType::TpUShort => ArrayValue::UInt16(read_prim!(u16)),
            CasacoreDataType::TpInt => ArrayValue::Int32(read_prim!(i32)),
            CasacoreDataType::TpUInt => ArrayValue::UInt32(read_prim!(u32)),
            CasacoreDataType::TpInt64 => ArrayValue::Int64(read_prim!(i64)),
            CasacoreDataType::TpFloat => ArrayValue::Float32(read_prim!(f32)),
            CasacoreDataType::TpDouble => ArrayValue::Float64(read_prim!(f64)),
            CasacoreDataType::TpComplex => ArrayValue::Complex32(shaped_array(
                shape,
                read_typed_vec(&mut self.file, bo, count, |b: [u8; 8], o| {
                    let (a, c) = ([b[0], b[1], b[2], b[3]], [b[4], b[5], b[6], b[7]]);
                    match o {
                        ArrayFileByteOrder::Big => {
                            casa_core::Complex32::new(f32::from_be_bytes(a), f32::from_be_bytes(c))
                        }
                        ArrayFileByteOrder::Little => {
                            casa_core::Complex32::new(f32::from_le_bytes(a), f32::from_le_bytes(c))
                        }
                    }
                })?,
            )?),
            CasacoreDataType::TpDComplex => ArrayValue::Complex64(shaped_array(
                shape,
                read_typed_vec(&mut self.file, bo, count, |b: [u8; 16], o| {
                    let a: [u8; 8] = b[..8].try_into().expect("re bytes");
                    let c: [u8; 8] = b[8..].try_into().expect("im bytes");
                    match o {
                        ArrayFileByteOrder::Big => {
                            casa_core::Complex64::new(f64::from_be_bytes(a), f64::from_be_bytes(c))
                        }
                        ArrayFileByteOrder::Little => {
                            casa_core::Complex64::new(f64::from_le_bytes(a), f64::from_le_bytes(c))
                        }
                    }
                })?,
            )?),
            CasacoreDataType::TpString => {
                // Read u32 file offsets, then resolve each to a string.
                let offsets = read_typed_vec(&mut self.file, bo, count, |b, o| match o {
                    ArrayFileByteOrder::Big => u32::from_be_bytes(b),
                    ArrayFileByteOrder::Little => u32::from_le_bytes(b),
                })?;
                // The first body often follows the offsets. Later offsets
                // can revisit a body or skip ahead in the same read buffer.
                let mut cursor = i64::try_from(end).map_err(|_| {
                    StorageError::FormatMismatch("string offset table exceeds i64 position".into())
                })?;
                let mut strings = try_alloc_vec(count, "indirect string array")?;
                for &off in &offsets {
                    if off == 0 {
                        strings.push(String::new());
                    } else {
                        let target = i64::from(off);
                        if target != cursor {
                            self.file.seek_relative(target - cursor)?;
                        }
                        let len = read_u32(&mut self.file, bo)?;
                        let body_end = target
                            .checked_add(4)
                            .and_then(|pos| pos.checked_add(i64::from(len)))
                            .ok_or_else(|| {
                                StorageError::FormatMismatch("string body offset overflow".into())
                            })?;
                        self.check_readable_span(
                            body_end as u64,
                            u64::from(len),
                            "indirect array string",
                        )?;
                        let mut buf = try_alloc_vec(len as usize, "indirect array string")?;
                        buf.resize(len as usize, 0);
                        self.file.read_exact(&mut buf)?;
                        cursor = body_end;
                        strings.push(String::from_utf8(buf).map_err(|e| {
                            StorageError::FormatMismatch(format!("invalid UTF-8: {e}"))
                        })?);
                    }
                }
                end = cursor as u64;
                ArrayValue::String(shaped_array(shape, strings)?)
            }
            _ => {
                return Err(StorageError::FormatMismatch(format!(
                    "unsupported array file data type: {dt:?}"
                )));
            }
        };
        self.pos = end;
        Ok(Value::Array(value))
    }
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Writer for the `StManArrayFile` binary format.
///
/// Corresponds to C++ `casacore::StManArrayFile` in write mode.
pub(crate) struct StManArrayFileWriter {
    file: BufWriter<File>,
    bo: ArrayFileByteOrder,
    version: u32,
    file_length: i64,
    /// Logical EOF when the cursor follows the last complete record.
    /// Header rewrites and incomplete writes invalidate it.
    sequential_end: Option<i64>,
}

impl StManArrayFileWriter {
    /// Create a new array file with a 16-byte header.
    ///
    /// `version`: 0 = no refcount, 1 = with refcount.
    pub(crate) fn create(
        path: &Path,
        big_endian: bool,
        version: u32,
    ) -> Result<Self, StorageError> {
        let mut file = BufWriter::new(File::create(path)?);
        let bo = if big_endian {
            ArrayFileByteOrder::Big
        } else {
            ArrayFileByteOrder::Little
        };

        let file_length: i64 = 16;
        write_u32(&mut file, version, bo)?;
        write_i64(&mut file, file_length, bo)?;
        write_i32(&mut file, 0, bo)?; // padding

        Ok(Self {
            file,
            bo,
            version,
            file_length,
            sequential_end: Some(file_length),
        })
    }

    /// Open an existing array file and append new array records.
    pub(crate) fn open_append(path: &Path, big_endian: bool) -> Result<Self, StorageError> {
        let bo = if big_endian {
            ArrayFileByteOrder::Big
        } else {
            ArrayFileByteOrder::Little
        };
        let mut raw = OpenOptions::new().read(true).write(true).open(path)?;
        let (version, file_length, _) = read_header(&mut raw, bo)?;
        raw.seek(SeekFrom::Start(file_length as u64))?;
        Ok(Self {
            file: BufWriter::new(raw),
            bo,
            version,
            file_length,
            sequential_end: Some(file_length),
        })
    }

    /// Write an array and return the file offset where it was written.
    ///
    /// The caller stores this offset in the metadata (AipsIO extents or SSM
    /// bucket data). The array data is written in Fortran (column-major) order.
    pub(crate) fn write_array(
        &mut self,
        value: &Value,
        dt: CasacoreDataType,
    ) -> Result<i64, StorageError> {
        let Value::Array(value) = value else {
            return Err(StorageError::FormatMismatch(
                "write_array expects Value::Array".to_string(),
            ));
        };
        self.write_array_value(value, dt)
    }

    pub(super) fn write_array_value(
        &mut self,
        value: &ArrayValue,
        dt: CasacoreDataType,
    ) -> Result<i64, StorageError> {
        validate_array_write_type(value, dt)?;
        let shape = stored_shape_ref(value.shape());
        let total = shape.iter().try_fold(1usize, |count, &dim| {
            count
                .checked_mul(dim)
                .ok_or_else(|| StorageError::FormatMismatch("array shape overflows usize".into()))
        })?;
        let ndim = u32::try_from(shape.len()).map_err(|_| {
            StorageError::FormatMismatch("indirect array rank exceeds u32".to_string())
        })?;
        for &dim in shape {
            i32::try_from(dim).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "indirect array dimension {dim} exceeds i32::MAX"
                ))
            })?;
        }
        let data_bytes = i64::try_from(checked_payload_bytes(dt, total)?).map_err(|_| {
            StorageError::FormatMismatch("indirect array payload size exceeds i64".into())
        })?;
        let header_bytes = i64::from(if self.version > 0 { 8u32 } else { 4u32 })
            .checked_add(i64::from(ndim) * 4)
            .ok_or_else(|| {
                StorageError::FormatMismatch("indirect array header size overflow".into())
            })?;
        // Align to 8 bytes with checked arithmetic before touching disk state.
        let offset = self
            .file_length
            .checked_add(7)
            .map(|n| n / 8 * 8)
            .ok_or_else(|| StorageError::FormatMismatch("array file length overflow".into()))?;
        let payload_end = offset
            .checked_add(header_bytes)
            .and_then(|pos| pos.checked_add(data_bytes))
            .ok_or_else(|| StorageError::FormatMismatch("array file length overflow".into()))?;
        if let ArrayValue::String(arr) = value {
            validate_string_offsets(arr, payload_end)?;
        }

        let padding = self
            .sequential_end
            .take()
            .and_then(|end| offset.checked_sub(end))
            .filter(|padding| (0..8).contains(padding));
        if let Some(padding) = padding {
            self.file.write_all(&[0; 7][..padding as usize])?;
        } else {
            self.file.seek(SeekFrom::Start(offset as u64))?;
        }

        if self.version > 0 {
            write_u32(&mut self.file, 1, self.bo)?; // refCount = 1
        }
        write_u32(&mut self.file, ndim, self.bo)?;
        for &dim in shape {
            write_i32(&mut self.file, dim as i32, self.bo)?;
        }

        self.file_length = payload_end;
        self.write_typed_data(value, dt)?;
        self.sequential_end = Some(self.file_length);

        Ok(offset)
    }

    fn write_typed_data(
        &mut self,
        value: &ArrayValue,
        dt: CasacoreDataType,
    ) -> Result<(), StorageError> {
        macro_rules! write_prim {
            ($arr:expr, $write:ident) => {
                for &v in fortran_flat_iter($arr).iter() {
                    $write(&mut self.file, v, self.bo)?;
                }
            };
        }
        match (value, dt) {
            (ArrayValue::Bool(arr), CasacoreDataType::TpBool) => {
                let flat = fortran_flat_iter(arr);
                let byte_count = flat.len().div_ceil(8);
                let mut buf = vec![0u8; byte_count];
                for (i, &val) in flat.iter().enumerate() {
                    if val {
                        buf[i / 8] |= 1 << (i % 8);
                    }
                }
                self.file.write_all(&buf)?;
            }
            (ArrayValue::UInt8(arr), CasacoreDataType::TpUChar) => {
                self.file.write_all(&fortran_flat_iter(arr))?;
            }
            (ArrayValue::Int16(arr), CasacoreDataType::TpShort) => write_prim!(arr, write_i16),
            (ArrayValue::UInt16(arr), CasacoreDataType::TpUShort) => write_prim!(arr, write_u16),
            (ArrayValue::Int32(arr), CasacoreDataType::TpInt) => write_prim!(arr, write_i32),
            (ArrayValue::UInt32(arr), CasacoreDataType::TpUInt) => write_prim!(arr, write_u32),
            (ArrayValue::Int64(arr), CasacoreDataType::TpInt64) => write_prim!(arr, write_i64),
            (ArrayValue::Float32(arr), CasacoreDataType::TpFloat) => write_prim!(arr, write_f32),
            (ArrayValue::Float64(arr), CasacoreDataType::TpDouble) => write_prim!(arr, write_f64),
            (ArrayValue::Complex32(arr), CasacoreDataType::TpComplex) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_f32(&mut self.file, v.re, self.bo)?;
                    write_f32(&mut self.file, v.im, self.bo)?;
                }
            }
            (ArrayValue::Complex64(arr), CasacoreDataType::TpDComplex) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_f64(&mut self.file, v.re, self.bo)?;
                    write_f64(&mut self.file, v.im, self.bo)?;
                }
            }
            (ArrayValue::String(arr), CasacoreDataType::TpString) => {
                // An all-zero offset table has no bodies or ordering cost.
                if arr.iter().all(String::is_empty) {
                    for _ in 0..arr.len() {
                        write_u32(&mut self.file, 0, self.bo)?;
                    }
                    return Ok(());
                }
                // Pre-validate every offset and length before writing any bytes.
                validate_string_offsets(arr, self.file_length)?;
                // The offset table is already included in file_length. In
                // column order, each body starts just after its predecessor.
                let strings = arr.view().reversed_axes();
                for text in &strings {
                    let offset = if text.is_empty() {
                        0
                    } else {
                        let offset = self.file_length as u32;
                        self.file_length += 4 + text.len() as i64;
                        offset
                    };
                    write_u32(&mut self.file, offset, self.bo)?;
                }
                for text in &strings {
                    if !text.is_empty() {
                        write_u32(&mut self.file, text.len() as u32, self.bo)?;
                        self.file.write_all(text.as_bytes())?;
                    }
                }
            }
            _ => {
                return Err(StorageError::FormatMismatch(format!(
                    "type mismatch in array file write: {dt:?}"
                )));
            }
        }
        Ok(())
    }

    fn flush_header(&mut self) -> Result<(), StorageError> {
        self.sequential_end = None;
        self.file.seek(SeekFrom::Start(0))?;
        write_u32(&mut self.file, self.version, self.bo)?;
        write_i64(&mut self.file, self.file_length, self.bo)?;
        Ok(())
    }

    /// Flush the file header and buffered data to disk.
    ///
    /// Must be called after all arrays have been written.
    pub(crate) fn finish(&mut self) -> Result<(), StorageError> {
        self.sequential_end = None;
        self.flush_header()?;
        self.file.flush()?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn validate_array_write_type(value: &ArrayValue, dt: CasacoreDataType) -> Result<(), StorageError> {
    let ok = matches!(
        (value, dt),
        (ArrayValue::Bool(_), CasacoreDataType::TpBool)
            | (ArrayValue::UInt8(_), CasacoreDataType::TpUChar)
            | (ArrayValue::Int16(_), CasacoreDataType::TpShort)
            | (ArrayValue::UInt16(_), CasacoreDataType::TpUShort)
            | (ArrayValue::Int32(_), CasacoreDataType::TpInt)
            | (ArrayValue::UInt32(_), CasacoreDataType::TpUInt)
            | (ArrayValue::Int64(_), CasacoreDataType::TpInt64)
            | (ArrayValue::Float32(_), CasacoreDataType::TpFloat)
            | (ArrayValue::Float64(_), CasacoreDataType::TpDouble)
            | (ArrayValue::Complex32(_), CasacoreDataType::TpComplex)
            | (ArrayValue::Complex64(_), CasacoreDataType::TpDComplex)
            | (ArrayValue::String(_), CasacoreDataType::TpString)
    );
    if !ok {
        return Err(StorageError::FormatMismatch(format!(
            "type mismatch in array file write: {dt:?}"
        )));
    }
    Ok(())
}

fn validate_string_offsets(arr: &ArrayD<String>, mut file_length: i64) -> Result<(), StorageError> {
    for text in &arr.view().reversed_axes() {
        if !text.is_empty() {
            u32::try_from(file_length).map_err(|_| {
                StorageError::FormatMismatch("array string offset exceeds u32".into())
            })?;
            let len = u32::try_from(text.len()).map_err(|_| {
                StorageError::FormatMismatch("array string length exceeds u32".into())
            })?;
            file_length += 4 + i64::from(len);
        }
    }
    Ok(())
}

/// Create an empty array Value for the given data type and shape.
pub(crate) fn make_empty_array(dt: CasacoreDataType, shape: &[usize]) -> Value {
    let s = IxDyn(shape);
    let av = match dt {
        CasacoreDataType::TpBool => ArrayValue::Bool(ArrayD::default(s)),
        CasacoreDataType::TpUChar => ArrayValue::UInt8(ArrayD::default(s)),
        CasacoreDataType::TpShort => ArrayValue::Int16(ArrayD::default(s)),
        CasacoreDataType::TpUShort => ArrayValue::UInt16(ArrayD::default(s)),
        CasacoreDataType::TpInt => ArrayValue::Int32(ArrayD::default(s)),
        CasacoreDataType::TpUInt => ArrayValue::UInt32(ArrayD::default(s)),
        CasacoreDataType::TpInt64 => ArrayValue::Int64(ArrayD::default(s)),
        CasacoreDataType::TpFloat => ArrayValue::Float32(ArrayD::default(s)),
        CasacoreDataType::TpDouble => ArrayValue::Float64(ArrayD::default(s)),
        CasacoreDataType::TpComplex => {
            ArrayValue::Complex32(ArrayD::from_elem(s, casa_core::Complex32::new(0.0, 0.0)))
        }
        CasacoreDataType::TpDComplex => {
            ArrayValue::Complex64(ArrayD::from_elem(s, casa_core::Complex64::new(0.0, 0.0)))
        }
        CasacoreDataType::TpString => ArrayValue::String(ArrayD::from_elem(s, String::new())),
        _ => ArrayValue::Float32(ArrayD::default(s)),
    };
    Value::Array(av)
}

/// Borrow contiguous Fortran data; otherwise pack in column-major order.
fn fortran_flat_iter<T: Clone>(arr: &ArrayD<T>) -> Cow<'_, [T]> {
    if arr.is_empty() {
        return Cow::Borrowed(&[]);
    }
    // Contiguous Fortran-order values need no temporary allocation.
    if is_fortran_contiguous(arr.shape(), arr.strides())
        && let Some(slice) = arr.as_slice_memory_order()
    {
        return Cow::Borrowed(slice);
    }
    // Fallback: manual iteration for non-contiguous or C-order arrays.
    let shape = arr.shape();
    let total: usize = shape.iter().product();
    let ndim = shape.len();
    let mut result = Vec::with_capacity(total);
    let mut indices = vec![0usize; ndim];

    for _ in 0..total {
        result.push(arr[IxDyn(&indices)].clone());
        for d in 0..ndim {
            indices[d] += 1;
            if indices[d] < shape[d] {
                break;
            }
            indices[d] = 0;
        }
    }
    Cow::Owned(result)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reversed_array_axes_are_written_in_logical_fortran_order() {
        use ndarray::{Axis, ShapeBuilder};

        let mut matrix =
            ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1, 2, 3, 4, 5, 6]).unwrap();
        matrix.invert_axis(Axis(1));
        assert_eq!(fortran_flat_iter(&matrix).as_ref(), [5, 6, 3, 4, 1, 2]);

        let mut vector = ArrayD::from_shape_vec(IxDyn(&[3]), vec![1, 2, 3]).unwrap();
        vector.invert_axis(Axis(0));
        assert_eq!(fortran_flat_iter(&vector).as_ref(), [3, 2, 1]);
    }

    use ndarray::array;
    use tempfile::TempDir;

    #[test]
    fn shape_read_does_not_read_a_missing_payload() {
        for big_endian in [false, true] {
            for version in [0, 1] {
                let directory = TempDir::new().unwrap();
                let path = directory.path().join("shape.arr");
                let mut writer = StManArrayFileWriter::create(&path, big_endian, version).unwrap();
                let value = Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                    IxDyn(&[2, 4096]).f(),
                    1.0,
                )));
                let offset = writer
                    .write_array(&value, CasacoreDataType::TpFloat)
                    .unwrap();
                writer.finish().unwrap();
                // Retain the full header, deliberately omit the numerical payload.
                let header = if version > 0 { 4 } else { 0 } + 4 + 2 * 4;
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_len(offset as u64 + header)
                    .unwrap();
                let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
                assert_eq!(reader.read_shape_at(0).unwrap(), None);
                assert_eq!(reader.read_shape_at(offset).unwrap(), Some(vec![2, 4096]));
                assert!(
                    reader
                        .read_array_at(offset, CasacoreDataType::TpFloat)
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn round_trip_float32_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        // Write.
        let arr = ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0])
            .unwrap();
        let val = Value::Array(ArrayValue::Float32(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpFloat).unwrap();
            writer.finish().unwrap();
            off
        };

        // Read.
        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpFloat)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Float32(read_arr)) => {
                assert_eq!(read_arr, arr);
            }
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_bool_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(IxDyn(&[3]).f(), vec![true, false, true]).unwrap();
        let val = Value::Array(ArrayValue::Bool(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 0).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpBool).unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpBool)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Bool(read_arr)) => {
                assert_eq!(read_arr, arr);
            }
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_string_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(
            IxDyn(&[2]).f(),
            vec!["hello".to_string(), "world".to_string()],
        )
        .unwrap();
        let val = Value::Array(ArrayValue::String(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer
                .write_array(&val, CasacoreDataType::TpString)
                .unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpString)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::String(read_arr)) => {
                assert_eq!(read_arr, arr);
            }
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_complex32_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(
            IxDyn(&[2]).f(),
            vec![
                casa_core::Complex32::new(1.0, 2.0),
                casa_core::Complex32::new(3.0, 4.0),
            ],
        )
        .unwrap();
        let val = Value::Array(ArrayValue::Complex32(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer
                .write_array(&val, CasacoreDataType::TpComplex)
                .unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpComplex)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Complex32(read_arr)) => {
                assert_eq!(read_arr, arr);
            }
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn multiple_arrays_in_one_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr1 = Value::Array(ArrayValue::Int32(array![1i32, 2, 3].into_dyn()));
        let arr2 = Value::Array(ArrayValue::Int32(array![10i32, 20].into_dyn()));

        let (off1, off2) = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let o1 = writer.write_array(&arr1, CasacoreDataType::TpInt).unwrap();
            let o2 = writer.write_array(&arr2, CasacoreDataType::TpInt).unwrap();
            writer.finish().unwrap();
            (o1, o2)
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();

        let r1 = reader
            .read_array_at(off1, CasacoreDataType::TpInt)
            .unwrap()
            .unwrap();
        let r2 = reader
            .read_array_at(off2, CasacoreDataType::TpInt)
            .unwrap()
            .unwrap();

        assert_eq!(r1, arr1);
        assert_eq!(r2, arr2);
    }

    #[test]
    fn offset_zero_returns_none() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            writer.finish().unwrap();
        }

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        assert!(
            reader
                .read_array_at(0, CasacoreDataType::TpFloat)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn round_trip_int32_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(IxDyn(&[4]), vec![10i32, -20, 30, -40]).unwrap();
        let val = Value::Array(ArrayValue::Int32(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpInt).unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpInt)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Int32(read_arr)) => assert_eq!(read_arr, arr),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_int16_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(IxDyn(&[3]), vec![100i16, -200, 300]).unwrap();
        let val = Value::Array(ArrayValue::Int16(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 0).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpShort).unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpShort)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Int16(read_arr)) => assert_eq!(read_arr, arr),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_int64_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(IxDyn(&[2]), vec![i64::MAX, i64::MIN]).unwrap();
        let val = Value::Array(ArrayValue::Int64(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpInt64).unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpInt64)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Int64(read_arr)) => assert_eq!(read_arr, arr),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_u8_array() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(IxDyn(&[3]), vec![0u8, 128, 255]).unwrap();
        let val = Value::Array(ArrayValue::UInt8(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 0).unwrap();
            let off = writer.write_array(&val, CasacoreDataType::TpUChar).unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpUChar)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::UInt8(read_arr)) => assert_eq!(read_arr, arr),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn round_trip_complex64_array() {
        use casa_core::Complex64;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = ArrayD::from_shape_vec(
            IxDyn(&[2]),
            vec![Complex64::new(1.0, -2.0), Complex64::new(3.0, -4.5)],
        )
        .unwrap();
        let val = Value::Array(ArrayValue::Complex64(arr.clone()));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer
                .write_array(&val, CasacoreDataType::TpDComplex)
                .unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpDComplex)
            .unwrap()
            .unwrap();

        match result {
            Value::Array(ArrayValue::Complex64(read_arr)) => assert_eq!(read_arr, arr),
            _ => panic!("unexpected type"),
        }
    }

    #[test]
    fn little_endian_round_trip() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");

        let arr = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
        ));

        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, false, 1).unwrap();
            let off = writer
                .write_array(&arr, CasacoreDataType::TpDouble)
                .unwrap();
            writer.finish().unwrap();
            off
        };

        let mut reader = StManArrayFileReader::open(&path, false).unwrap();
        let result = reader
            .read_array_at(offset, CasacoreDataType::TpDouble)
            .unwrap()
            .unwrap();

        assert_eq!(result, arr);
    }

    /// A 0-dimensional shape is casacore's empty `IPosition`, an array of
    /// no elements (`alma/multiobs.ms`'s SOURCE `REST_FREQUENCY`, #923):
    /// read as `[0]`. casacore writes it as its reference count and a
    /// dimension count of 0, with no extents and no data; the cell here is
    /// an empty `[0]` written by casa-rs with that count patched to 0, so
    /// its extent is left over and must not be read.
    #[test]
    fn a_zero_dimensional_cell_holds_no_elements() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");
        let empty = Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[0]), 0.0)));
        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer
                .write_array(&empty, CasacoreDataType::TpDouble)
                .unwrap();
            writer.finish().unwrap();
            off
        };
        {
            // After the version-1 reference count, the dimension count.
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(offset as u64 + 4)).unwrap();
            file.write_all(&0u32.to_be_bytes()).unwrap();
        }
        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        match reader
            .read_array_at(offset, CasacoreDataType::TpDouble)
            .unwrap()
        {
            Some(Value::Array(ArrayValue::Float64(read))) => assert_eq!(read.shape(), [0]),
            other => panic!("an empty array, not {other:?}"),
        }
    }

    /// A 0-dimensional casa-types array holds one element, which casacore's
    /// empty shape cannot: it is written as `[1]` and read back with its
    /// element.
    #[test]
    fn a_zero_dimensional_array_is_written_with_its_element() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.arr");
        let zero_dim = Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.0)));
        let offset = {
            let mut writer = StManArrayFileWriter::create(&path, true, 1).unwrap();
            let off = writer
                .write_array(&zero_dim, CasacoreDataType::TpDouble)
                .unwrap();
            writer.finish().unwrap();
            off
        };
        let mut reader = StManArrayFileReader::open(&path, true).unwrap();
        match reader
            .read_array_at(offset, CasacoreDataType::TpDouble)
            .unwrap()
        {
            Some(Value::Array(ArrayValue::Float64(read))) => {
                assert_eq!(read.shape(), [1]);
                assert_eq!(read[[0]], 7.0);
            }
            other => panic!("a one-element array, not {other:?}"),
        }
    }

    #[test]
    fn rejects_corrupt_header_length_below_16() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("bad_hdr.arr");
        for length in [-1i64, 0, 12, 15] {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&1u32.to_le_bytes());
            bytes.extend_from_slice(&length.to_le_bytes());
            bytes.extend_from_slice(&0i32.to_le_bytes());
            std::fs::write(&path, &bytes).unwrap();
            assert!(matches!(
                StManArrayFileReader::open(&path, false),
                Err(StorageError::FormatMismatch(_))
            ));
            assert!(matches!(
                StManArrayFileWriter::open_append(&path, false),
                Err(StorageError::FormatMismatch(_))
            ));
        }
    }

    #[test]
    fn rejects_oom_bomb_ndim_shape_and_string_len_without_allocating() {
        let dir = TempDir::new().unwrap();
        // 1) ndim = u32::MAX on a 24-byte file.
        let p_ndim = dir.path().join("ndim.arr");
        let mut raw = Vec::new();
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.extend_from_slice(&24i64.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&1u32.to_le_bytes()); // ref_count
        raw.extend_from_slice(&u32::MAX.to_le_bytes()); // ndim
        std::fs::write(&p_ndim, &raw).unwrap();
        let mut r = StManArrayFileReader::open(&p_ndim, false).unwrap();
        assert!(matches!(
            r.read_shape_at(16),
            Err(StorageError::FormatMismatch(_))
        ));

        // 2) shape = [100_000, 100_000] on a 32-byte file.
        let p_shape = dir.path().join("shape.arr");
        let mut raw = Vec::new();
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.extend_from_slice(&32i64.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.extend_from_slice(&2u32.to_le_bytes());
        raw.extend_from_slice(&100_000i32.to_le_bytes());
        raw.extend_from_slice(&100_000i32.to_le_bytes());
        std::fs::write(&p_shape, &raw).unwrap();
        let mut r = StManArrayFileReader::open(&p_shape, false).unwrap();
        assert!(matches!(
            r.read_array_at(16, CasacoreDataType::TpDouble),
            Err(StorageError::FormatMismatch(_))
        ));

        // 3) TpString body length = u32::MAX on a 40-byte file.
        let p_str = dir.path().join("str.arr");
        let mut raw = Vec::new();
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&40i64.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(&1u32.to_le_bytes()); // ndim = 1
        raw.extend_from_slice(&1i32.to_le_bytes()); // shape = [1]
        raw.extend_from_slice(&28u32.to_le_bytes()); // string body offset = 28
        raw.extend_from_slice(&u32::MAX.to_le_bytes()); // bogus string len
        std::fs::write(&p_str, &raw).unwrap();
        let mut r = StManArrayFileReader::open(&p_str, false).unwrap();
        assert!(matches!(
            r.read_array_at(16, CasacoreDataType::TpString),
            Err(StorageError::FormatMismatch(_))
        ));
    }

    #[test]
    fn empty_array_rejects_unsupported_dt_and_failed_write_preserves_file_state() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("state.arr");
        let empty = Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[0]), 0.0)));
        let valid = Value::Array(ArrayValue::from_i32_vec(vec![7, 8]));
        let mut writer = StManArrayFileWriter::create(&path, false, 1).unwrap();
        let off_empty = writer
            .write_array(&empty, CasacoreDataType::TpDouble)
            .unwrap();
        let before_len = writer.file_length;
        // Type mismatch must fail without mutating file_length or writing header.
        assert!(matches!(
            writer.write_array(&valid, CasacoreDataType::TpDouble),
            Err(StorageError::FormatMismatch(_))
        ));
        assert_eq!(writer.file_length, before_len);
        let off_valid = writer.write_array(&valid, CasacoreDataType::TpInt).unwrap();
        writer.finish().unwrap();
        drop(writer);

        let mut reader = StManArrayFileReader::open(&path, false).unwrap();
        assert!(matches!(
            reader.read_array_at(off_empty, CasacoreDataType::TpRecord),
            Err(StorageError::FormatMismatch(_))
        ));
        assert_eq!(
            reader
                .read_array_at(off_valid, CasacoreDataType::TpInt)
                .unwrap(),
            Some(valid)
        );
    }
}

#[cfg(test)]
mod buffer_tests;
