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

fn read_u32(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<u32, StorageError> {
    let mut buf = [0u8; 4];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => u32::from_be_bytes(buf),
        ArrayFileByteOrder::Little => u32::from_le_bytes(buf),
    })
}

fn read_i32(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<i32, StorageError> {
    let mut buf = [0u8; 4];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => i32::from_be_bytes(buf),
        ArrayFileByteOrder::Little => i32::from_le_bytes(buf),
    })
}

fn read_i64(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<i64, StorageError> {
    let mut buf = [0u8; 8];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => i64::from_be_bytes(buf),
        ArrayFileByteOrder::Little => i64::from_le_bytes(buf),
    })
}

/// Read the version, logical file length and actual cursor position.
fn read_header(
    file: &mut impl Read,
    bo: ArrayFileByteOrder,
) -> Result<(u32, i64, u64), StorageError> {
    let version = read_u32(file, bo)?;
    let length = read_i64(file, bo)?;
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

fn write_u32(
    f: &mut (impl Write + ?Sized),
    val: u32,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn write_i32(
    f: &mut (impl Write + ?Sized),
    val: i32,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn write_i64(
    f: &mut (impl Write + ?Sized),
    val: i64,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn write_f32(
    f: &mut (impl Write + ?Sized),
    val: f32,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn write_f64(
    f: &mut (impl Write + ?Sized),
    val: f64,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn read_f32(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<f32, StorageError> {
    let mut buf = [0u8; 4];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => f32::from_be_bytes(buf),
        ArrayFileByteOrder::Little => f32::from_le_bytes(buf),
    })
}

fn read_f64(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<f64, StorageError> {
    let mut buf = [0u8; 8];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => f64::from_be_bytes(buf),
        ArrayFileByteOrder::Little => f64::from_le_bytes(buf),
    })
}

fn read_i16(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<i16, StorageError> {
    let mut buf = [0u8; 2];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => i16::from_be_bytes(buf),
        ArrayFileByteOrder::Little => i16::from_le_bytes(buf),
    })
}

fn read_u16(f: &mut (impl Read + ?Sized), bo: ArrayFileByteOrder) -> Result<u16, StorageError> {
    let mut buf = [0u8; 2];
    f.read_exact(&mut buf)?;
    Ok(match bo {
        ArrayFileByteOrder::Big => u16::from_be_bytes(buf),
        ArrayFileByteOrder::Little => u16::from_le_bytes(buf),
    })
}

fn write_i16(
    f: &mut (impl Write + ?Sized),
    val: i16,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

fn write_u16(
    f: &mut (impl Write + ?Sized),
    val: u16,
    bo: ArrayFileByteOrder,
) -> Result<(), StorageError> {
    let bytes = match bo {
        ArrayFileByteOrder::Big => val.to_be_bytes(),
        ArrayFileByteOrder::Little => val.to_le_bytes(),
    };
    f.write_all(&bytes)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Canonical element size for the array file (bytes per element)
// ---------------------------------------------------------------------------

/// Returns the canonical byte size per element for the given data type.
/// For Bool returns 0 (bit-packed). For String returns 4 (u32 offset).
fn canonical_elem_bytes(dt: CasacoreDataType) -> f64 {
    match dt {
        CasacoreDataType::TpBool => 0.125, // 1 bit
        CasacoreDataType::TpUChar | CasacoreDataType::TpChar => 1.0,
        CasacoreDataType::TpShort | CasacoreDataType::TpUShort => 2.0,
        CasacoreDataType::TpInt | CasacoreDataType::TpUInt | CasacoreDataType::TpFloat => 4.0,
        CasacoreDataType::TpDouble | CasacoreDataType::TpInt64 | CasacoreDataType::TpComplex => 8.0,
        CasacoreDataType::TpDComplex => 16.0,
        CasacoreDataType::TpString => 4.0, // u32 file offset per string
        _ => 0.0,
    }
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
    #[allow(dead_code)]
    file_length: i64,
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

        let (version, file_length, pos) = read_header(&mut file, bo)?;
        Ok(Self {
            file,
            bo,
            version,
            file_length,
            pos,
        })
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
        shape.reserve_exact(ndim);
        for _ in 0..ndim {
            let dimension = read_i32(&mut self.file, self.bo)?;
            shape.push(usize::try_from(dimension).map_err(|_| {
                StorageError::FormatMismatch("negative indirect array dimension".to_string())
            })?);
        }
        self.pos = target + if self.version > 0 { 4 } else { 0 } + 4 + ndim as u64 * 4;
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
        if count == 0 {
            return Ok(make_empty_array(dt, shape));
        }
        // Typed reads can fail after consuming part of a cell, including
        // strings that seek internally. Restore knowledge only on success.
        let data_position = std::mem::replace(&mut self.pos, u64::MAX);
        let mut end = data_position + (count as f64 * canonical_elem_bytes(dt) + 0.95) as u64;
        let value = match dt {
            CasacoreDataType::TpBool => {
                let byte_count = count.div_ceil(8);
                let mut buf = vec![0u8; byte_count];
                self.file.read_exact(&mut buf)?;
                let mut vals = Vec::with_capacity(count);
                for i in 0..count {
                    let byte_idx = i / 8;
                    let bit_idx = i % 8;
                    vals.push((buf[byte_idx] >> bit_idx) & 1 != 0);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Bool(arr)
            }
            CasacoreDataType::TpUChar => {
                let mut vals = vec![0u8; count];
                self.file.read_exact(&mut vals)?;
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::UInt8(arr)
            }
            CasacoreDataType::TpShort => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_i16(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Int16(arr)
            }
            CasacoreDataType::TpUShort => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_u16(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::UInt16(arr)
            }
            CasacoreDataType::TpInt => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_i32(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Int32(arr)
            }
            CasacoreDataType::TpUInt => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_u32(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::UInt32(arr)
            }
            CasacoreDataType::TpInt64 => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_i64(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Int64(arr)
            }
            CasacoreDataType::TpFloat => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_f32(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Float32(arr)
            }
            CasacoreDataType::TpDouble => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    vals.push(read_f64(&mut self.file, self.bo)?);
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Float64(arr)
            }
            CasacoreDataType::TpComplex => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    let re = read_f32(&mut self.file, self.bo)?;
                    let im = read_f32(&mut self.file, self.bo)?;
                    vals.push(casa_core::Complex32::new(re, im));
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Complex32(arr)
            }
            CasacoreDataType::TpDComplex => {
                let mut vals = Vec::with_capacity(count);
                for _ in 0..count {
                    let re = read_f64(&mut self.file, self.bo)?;
                    let im = read_f64(&mut self.file, self.bo)?;
                    vals.push(casa_core::Complex64::new(re, im));
                }
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::Complex64(arr)
            }
            CasacoreDataType::TpString => {
                // Read u32 file offsets, then resolve each to a string.
                let mut offsets = Vec::with_capacity(count);
                for _ in 0..count {
                    offsets.push(read_u32(&mut self.file, self.bo)?);
                }
                // The first body often follows the offsets. Later offsets
                // can revisit a body or skip ahead in the same read buffer.
                let mut cursor = i64::try_from(end).map_err(|_| {
                    StorageError::FormatMismatch("string offset table exceeds i64 position".into())
                })?;
                let mut strings = Vec::with_capacity(count);
                for &off in &offsets {
                    if off == 0 {
                        strings.push(String::new());
                    } else {
                        let target = i64::from(off);
                        if target != cursor {
                            self.file.seek_relative(target - cursor)?;
                        }
                        let len = read_u32(&mut self.file, self.bo)?;
                        let mut buf = vec![0u8; len as usize];
                        self.file.read_exact(&mut buf)?;
                        cursor = target + 4 + i64::from(len);
                        strings.push(String::from_utf8(buf).map_err(|e| {
                            StorageError::FormatMismatch(format!("invalid UTF-8: {e}"))
                        })?);
                    }
                }
                end = cursor as u64;
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), strings)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?;
                ArrayValue::String(arr)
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
        let shape = stored_shape_ref(value.shape());
        let total: usize = shape.iter().product();

        // Align to 8 bytes.
        self.file_length = (self.file_length + 7) / 8 * 8;
        let offset = self.file_length;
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

        // Write refcount for version > 0.
        let mut header_bytes: i64 = 0;
        if self.version > 0 {
            write_u32(&mut self.file, 1, self.bo)?; // refCount = 1
            header_bytes += 4;
        }

        // Write ndim + shape.
        let ndim = shape.len() as u32;
        write_u32(&mut self.file, ndim, self.bo)?;
        header_bytes += 4;
        for &dim in shape {
            write_i32(&mut self.file, dim as i32, self.bo)?;
            header_bytes += 4;
        }

        // Calculate data size and reserve space.
        let elem_bytes = canonical_elem_bytes(dt);
        let data_bytes = (total as f64 * elem_bytes + 0.95) as i64;
        self.file_length = offset + header_bytes + data_bytes;

        self.write_typed_data(value, dt)?;
        self.sequential_end = Some(self.file_length);

        Ok(offset)
    }

    fn write_typed_data(
        &mut self,
        value: &ArrayValue,
        dt: CasacoreDataType,
    ) -> Result<(), StorageError> {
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
                let flat = fortran_flat_iter(arr);
                self.file.write_all(&flat)?;
            }
            (ArrayValue::Int16(arr), CasacoreDataType::TpShort) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_i16(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::UInt16(arr), CasacoreDataType::TpUShort) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_u16(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::Int32(arr), CasacoreDataType::TpInt) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_i32(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::UInt32(arr), CasacoreDataType::TpUInt) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_u32(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::Int64(arr), CasacoreDataType::TpInt64) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_i64(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::Float32(arr), CasacoreDataType::TpFloat) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_f32(&mut self.file, v, self.bo)?;
                }
            }
            (ArrayValue::Float64(arr), CasacoreDataType::TpDouble) => {
                for &v in fortran_flat_iter(arr).iter() {
                    write_f64(&mut self.file, v, self.bo)?;
                }
            }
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
                // The offset table is already included in file_length. In
                // column order, each body starts just after its predecessor.
                let strings = arr.view().reversed_axes();
                for text in &strings {
                    let offset = if text.is_empty() {
                        0
                    } else {
                        let offset = u32::try_from(self.file_length).map_err(|_| {
                            StorageError::FormatMismatch("array string offset exceeds u32".into())
                        })?;
                        let len = u32::try_from(text.len()).map_err(|_| {
                            StorageError::FormatMismatch("array string length exceeds u32".into())
                        })?;
                        self.file_length += 4 + i64::from(len);
                        offset
                    };
                    write_u32(&mut self.file, offset, self.bo)?;
                }
                for text in &strings {
                    if !text.is_empty() {
                        // The offset pass checked every nonempty byte length.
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
}

#[cfg(test)]
mod buffer_tests;
