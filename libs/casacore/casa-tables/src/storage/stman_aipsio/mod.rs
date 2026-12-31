// SPDX-License-Identifier: LGPL-3.0-or-later

mod array_shapes;
use array_shapes::parse_indirect_offsets_layout;
pub(crate) use array_shapes::{
    read_stman_array_column_rows, read_stman_array_column_shapes, read_stman_array_rows_with_shape,
};

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use casa_aipsio::{AipsIo, AipsOpenOption, ByteOrder};
use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::StorageError;
use super::data_type::CasacoreDataType;
use super::stman_array_file::{StManArrayFileReader, StManArrayFileWriter};
use super::table_control::{self, ColumnDescContents};

// ---------------------------------------------------------------------------
// Parsed column data from table.f<N>
// ---------------------------------------------------------------------------

/// Parsed data from a StManAipsIO data file (`table.fN`).
#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct StManAipsIOFile {
    pub name: String,
    pub seq_nr: u32,
    pub uniq_nr: u32,
    pub nrrow: u32,
    pub ncol: u32,
    pub data_types: Vec<CasacoreDataType>,
    pub columns: Vec<StManColumnData>,
}

/// Column data from StManAipsIO — either flat (scalar/fixed-shape) or
/// indirect (variable-shape, per-row).
#[derive(Debug)]
pub(crate) enum StManColumnData {
    /// Scalar or fixed-shape array column: flat column-major data.
    Flat(ColumnRawData),
    /// Variable-shape (indirect) array column: per-row `Option<Value>`.
    /// `None` entries represent undefined cells (file offset = 0).
    Indirect(Vec<Option<Value>>),
}

/// Raw column data in column-major order (one entry per row for scalars,
/// or flattened arrays for fixed-shape array columns).
#[derive(Debug, Clone)]
pub(crate) enum ColumnRawData {
    Bool(Vec<bool>),
    UInt8(Vec<u8>),
    Int16(Vec<i16>),
    UInt16(Vec<u16>),
    Int32(Vec<i32>),
    UInt32(Vec<u32>),
    Int64(Vec<i64>),
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    Complex32(Vec<casa_core::Complex32>),
    Complex64(Vec<casa_core::Complex64>),
    String(Vec<String>),
}

impl ColumnRawData {
    fn len(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::UInt8(v) => v.len(),
            Self::Int16(v) => v.len(),
            Self::UInt16(v) => v.len(),
            Self::Int32(v) => v.len(),
            Self::UInt32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float32(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Complex32(v) => v.len(),
            Self::Complex64(v) => v.len(),
            Self::String(v) => v.len(),
        }
    }
}

#[derive(Debug, Clone)]
struct ExtentLayout {
    row_start: usize,
    row_count: usize,
    values_start: u64,
    row_width_bytes: usize,
}

#[derive(Debug, Clone)]
struct BitExtentLayout {
    row_start: usize,
    row_count: usize,
    values_start: u64,
}

#[derive(Debug, Clone)]
enum SparseColumnLayout {
    ScalarBoolPacked {
        extents: Vec<BitExtentLayout>,
    },
    ScalarFixed {
        data_type: CasacoreDataType,
        extents: Vec<ExtentLayout>,
    },
    DirectArrayFixed {
        data_type: CasacoreDataType,
        extents: Vec<ExtentLayout>,
    },
    IndirectArrayOffsets {
        data_type: CasacoreDataType,
        extents: Vec<ExtentLayout>,
    },
}

#[derive(Debug, Clone)]
struct ObjectHeader {
    type_name: String,
    version: u32,
    object_end: u64,
}

// ---------------------------------------------------------------------------
// Read path
// ---------------------------------------------------------------------------

/// Column shape info needed to correctly decode array columns in StManAipsIO.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct StManColumnInfo {
    pub is_array: bool,
    /// Number of elements per row (product of shape dimensions). 0 for scalars.
    pub nrelem: usize,
}

/// The manager's name (`DataManager::dataManagerName()`), from the header of
/// its file; `None` when the file is missing, does not parse, or is of the
/// version before the header held a name. The file is read in whichever byte
/// order its header parses in.
pub(crate) fn name_from_file(path: &Path) -> Option<String> {
    [ByteOrder::BigEndian, ByteOrder::LittleEndian]
        .into_iter()
        .find_map(|byte_order| {
            let mut io = AipsIo::open_with_order(path, AipsOpenOption::Old, byte_order).ok()?;
            let version = io.getstart("StManAipsIO").ok()?;
            if version < 2 {
                return None;
            }
            io.get_string().ok()
        })
}

mod sparse;
mod write;

pub(crate) use sparse::read_stman_scalar_column;
pub(crate) use sparse::read_stman_scalar_column_rows;
pub(crate) use sparse::save_stman_file_rows_in_place;
use sparse::*;
pub(crate) use write::write_named_stman_file;
use write::*;

pub(crate) fn read_stman_file(
    path: &Path,
    col_info: &[StManColumnInfo],
    byte_order: ByteOrder,
) -> Result<StManAipsIOFile, StorageError> {
    let mut io = AipsIo::open_with_order(path, AipsOpenOption::Old, byte_order)?;

    let version = io.getstart("StManAipsIO")?;

    let name = if version >= 2 {
        io.get_string()?
    } else {
        String::new()
    };

    let seq_nr = io.get_u32()?;
    let uniq_nr = io.get_u32()?;
    let nrrow = io.get_u32()?;
    let ncol = io.get_u32()?;
    let ncol_usize = ncol as usize;
    if ncol_usize > col_info.len() {
        return Err(StorageError::FormatMismatch(format!(
            "StManAipsIO file declares {ncol} columns, exceeding {} column descriptors",
            col_info.len()
        )));
    }
    require_remaining_bytes(&io, ncol_usize, size_of::<i32>(), "StManAipsIO data types")?;

    let mut data_types = Vec::with_capacity(ncol_usize);
    for _ in 0..ncol_usize {
        let dt_i32 = io.get_i32()?;
        let dt = CasacoreDataType::from_i32(dt_i32).ok_or_else(|| {
            StorageError::FormatMismatch(format!("unknown StManAipsIO column data type: {dt_i32}"))
        })?;
        data_types.push(dt);
    }

    let mut columns = Vec::with_capacity(ncol_usize);
    let big_endian = byte_order == ByteOrder::BigEndian;
    for (i, dt) in data_types.iter().enumerate() {
        let info = col_info.get(i).ok_or_else(|| {
            StorageError::FormatMismatch(format!("missing column info for StManAipsIO col {i}"))
        })?;

        let next_type = io.get_next_type()?;
        let col_data = match next_type.as_str() {
            "StManColumnIndArrayAipsIO" => {
                read_stman_indirect_column(&mut io, *dt, nrrow, path, big_endian)?
            }
            "StManColumnArrayAipsIO" => {
                StManColumnData::Flat(read_stman_array_column(&mut io, *dt, nrrow, info.nrelem)?)
            }
            "StManColumnAipsIO" => {
                if *dt == CasacoreDataType::TpRecord {
                    read_stman_record_column(&mut io, nrrow)?
                } else {
                    StManColumnData::Flat(read_stman_column(&mut io, *dt, nrrow)?)
                }
            }
            other => {
                return Err(StorageError::FormatMismatch(format!(
                    "unexpected StManAipsIO column type: {other}"
                )));
            }
        };
        columns.push(col_data);
    }

    io.getend()?;
    io.close()?;

    Ok(StManAipsIOFile {
        name,
        seq_nr,
        uniq_nr,
        nrrow,
        ncol,
        data_types,
        columns,
    })
}

fn require_remaining_bytes(
    io: &AipsIo,
    count: usize,
    bytes_per_item: usize,
    context: &str,
) -> Result<(), StorageError> {
    let needed = count
        .checked_mul(bytes_per_item)
        .ok_or_else(|| StorageError::FormatMismatch(format!("{context}: byte length overflow")))?;
    if io
        .remaining_object_bytes()?
        .is_some_and(|remaining| needed > remaining as usize)
    {
        return Err(StorageError::FormatMismatch(format!(
            "{context}: required {needed} bytes exceed remaining AipsIO object"
        )));
    }
    Ok(())
}

fn check_column_nrval(
    column_kind: &str,
    nrval: u32,
    expected_nrrow: u32,
) -> Result<(), StorageError> {
    if nrval != expected_nrrow {
        return Err(StorageError::FormatMismatch(format!(
            "{column_kind}: row count {nrval} does not match manager row count {expected_nrrow}"
        )));
    }
    Ok(())
}

fn checked_shape(raw: &[i32]) -> Result<(Vec<usize>, usize), StorageError> {
    let mut shape = Vec::with_capacity(raw.len());
    let mut product = 1usize;
    for &dim in raw {
        let extent = usize::try_from(dim).map_err(|_| {
            StorageError::FormatMismatch(format!("negative StManAipsIO array dimension: {dim}"))
        })?;
        product = product.checked_mul(extent).ok_or_else(|| {
            StorageError::FormatMismatch("StManAipsIO array shape product overflow".to_string())
        })?;
        shape.push(extent);
    }
    Ok((shape, product))
}

fn checked_shape_product(shape: &[usize]) -> Result<usize, StorageError> {
    shape.iter().try_fold(1usize, |acc, &dim| {
        acc.checked_mul(dim).ok_or_else(|| {
            StorageError::FormatMismatch("StManAipsIO array shape product overflow".to_string())
        })
    })
}

fn read_stman_column(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    expected_nrrow: u32,
) -> Result<ColumnRawData, StorageError> {
    let _version = io.getstart("StManColumnAipsIO")?;
    let nrval = io.get_u32()?;
    check_column_nrval("StManColumnAipsIO", nrval, expected_nrrow)?;

    let data = if nrval > 0 {
        // C++ StManColumnAipsIO organises data into extent blocks:
        // u32(extent_count) + ios.put(extent_count, data) (count prefix + typed data).
        read_extent_data(io, dt, nrval)?
    } else {
        empty_column_data(dt)?
    };

    io.getend()?;
    Ok(data)
}

/// Read a record column from StManColumnAipsIO.
///
/// C++ `StManColumnAipsIO::getData` for `TpRecord` reads individual
/// `TableRecord` objects (no count prefix, unlike typed columns). Each
/// extent contains `extent_count` serialized `Record` objects.
///
/// Corresponds to C++ `ScalarRecordColumnData` with `StManColumnAipsIO`.
fn read_stman_record_column(
    io: &mut AipsIo,
    expected_nrrow: u32,
) -> Result<StManColumnData, StorageError> {
    let _version = io.getstart("StManColumnAipsIO")?;
    let nrval = io.get_u32()?;
    check_column_nrval("StManColumnAipsIO(TpRecord)", nrval, expected_nrrow)?;
    // Each serialized TableRecord takes at least an AipsIO object header.
    require_remaining_bytes(io, nrval as usize, 1, "StManColumnAipsIO(TpRecord)")?;

    let mut records = Vec::with_capacity((nrval as usize).min(4096));
    if nrval > 0 {
        let mut nrd = 0u32;
        while nrd < nrval {
            let mut extent_count = io.get_u32()?;
            if extent_count == 0 {
                extent_count = nrval - nrd;
            }
            if extent_count > nrval - nrd {
                return Err(StorageError::FormatMismatch(format!(
                    "StManColumnAipsIO(TpRecord): extent overrun ({extent_count}+{nrd} > {nrval})"
                )));
            }
            for _ in 0..extent_count {
                let record = table_control::read_record(io)?;
                records.push(Some(Value::Record(record)));
            }
            nrd += extent_count;
        }
    }

    io.getend()?;
    Ok(StManColumnData::Indirect(records))
}

/// Read an array column wrapped in StManColumnArrayAipsIO > StManColumnAipsIO.
fn read_stman_array_column(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    expected_nrrow: u32,
    nrelem: usize,
) -> Result<ColumnRawData, StorageError> {
    let _arr_version = io.getstart("StManColumnArrayAipsIO")?;

    let _inner_version = io.getstart("StManColumnAipsIO")?;
    let nrval = io.get_u32()?;
    check_column_nrval("StManColumnArrayAipsIO", nrval, expected_nrrow)?;

    let data = if nrval > 0 {
        read_array_extent_data(io, dt, nrval, nrelem)?
    } else {
        empty_column_data(dt)?
    };

    io.getend()?; // StManColumnAipsIO
    io.getend()?; // StManColumnArrayAipsIO
    Ok(data)
}

/// Maximum indirect array file offset encoded as a narrow 4-byte `u32` (2 GiB).
const MAX_NARROW_INDIRECT_OFFSET: i64 = 1i64 << 31;
/// Marker value for file offsets > 2 GiB in indirect AipsIO columns.
const LARGE_OFFSET_MARKER: u32 = 2u32 * 1024 * 1024 * 1024 + 1;
const AIPSIO_TOP_LEVEL_MAGIC: u32 = 0xbebebebe;

/// Read a variable-shape (indirect) array column.
///
/// Corresponds to C++ `StManColumnIndArrayAipsIO::getFile`.
/// The AipsIO stream contains:
/// ```text
/// StManColumnIndArrayAipsIO v2 {
///     dtype: i32,
///     seqnr: i32,
///     StManColumnAipsIO {
///         nrval,
///         extents containing file offsets (not data)
///     }
/// }
/// ```
fn read_stman_indirect_column(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    expected_nrrow: u32,
    data_path: &Path,
    big_endian: bool,
) -> Result<StManColumnData, StorageError> {
    let ind_version = io.getstart("StManColumnIndArrayAipsIO")?;
    let _dtype_compat = io.get_i32()?; // backward-compat dtype
    let seqnr = io.get_i32()?;

    let _inner_version = io.getstart("StManColumnAipsIO")?;
    let nrval = io.get_u32()?;
    check_column_nrval("StManColumnIndArrayAipsIO", nrval, expected_nrrow)?;
    require_remaining_bytes(
        io,
        nrval as usize,
        size_of::<u32>(),
        "StManColumnIndArrayAipsIO offsets",
    )?;

    let mut offsets: Vec<i64> = Vec::with_capacity((nrval as usize).min(65_536));
    if nrval > 0 {
        let mut nrd: u32 = 0;
        while nrd < nrval {
            let mut extent_count = io.get_u32()?;
            if extent_count == 0 {
                extent_count = nrval - nrd;
            }
            if extent_count > nrval - nrd {
                return Err(StorageError::FormatMismatch(format!(
                    "StManColumnIndArrayAipsIO: extent overrun ({extent_count}+{nrd} > {nrval})"
                )));
            }
            // C++ StManColumnIndArrayAipsIO::getData reads raw u32 offsets (no count prefix),
            // or LARGE_OFFSET_MARKER followed by an i64 for offsets > 2 GiB.
            read_indirect_extent_offsets_into(io, extent_count as usize, &mut offsets)?;
            nrd += extent_count;
        }
    }

    io.getend()?; // StManColumnAipsIO
    io.getend()?; // StManColumnIndArrayAipsIO

    // Version >= 2 shares data_path + "i"; version <= 1 uses data_path + "i" + seqnr.
    let array_file_path = if ind_version >= 2 {
        indirect_array_file_path(data_path)
    } else {
        let mut p = indirect_array_file_path(data_path).into_os_string();
        p.push(seqnr.to_string());
        PathBuf::from(p)
    };

    // Casacore creates .fNi lazily on first array write, so empty or all-undefined
    // columns may have no array file on disk.
    let mut reader: Option<StManArrayFileReader> = None;
    let mut values = Vec::with_capacity(offsets.len());
    for &offset in &offsets {
        if offset == 0 {
            values.push(None);
        } else {
            let active = match reader.as_mut() {
                Some(active) => active,
                None => {
                    reader = Some(StManArrayFileReader::open(&array_file_path, big_endian)?);
                    reader.as_mut().expect("array file just opened")
                }
            };
            values.push(active.read_array_at(offset, dt)?);
        }
    }

    Ok(StManColumnData::Indirect(values))
}

/// Read file offsets from an indirect column extent directly into `offsets`.
///
/// C++ `StManColumnIndArrayAipsIO::getData` reads individual `ios >> uInt` per
/// row (no count prefix). For offsets > 2GB a marker u32 is followed by an i64.
fn read_indirect_extent_offsets_into(
    io: &mut AipsIo,
    count: usize,
    offsets: &mut Vec<i64>,
) -> Result<(), StorageError> {
    require_remaining_bytes(
        io,
        count,
        size_of::<u32>(),
        "StManColumnIndArrayAipsIO extent offsets",
    )?;
    for _ in 0..count {
        let off = io.get_u32()?;
        if off == LARGE_OFFSET_MARKER {
            let big = io.get_i64()?;
            if big < 0 {
                return Err(StorageError::FormatMismatch(format!(
                    "negative indirect array offset {big}"
                )));
            }
            offsets.push(big);
        } else {
            offsets.push(i64::from(off));
        }
    }
    Ok(())
}

/// Read array column data organized in extent blocks.
/// Each extent has: u32(extent_count) + u32(total_elements) + per-row raw data.
fn read_array_extent_data(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    nrval: u32,
    nrelem: usize,
) -> Result<ColumnRawData, StorageError> {
    let mut nrd: u32 = 0;
    let mut result = empty_column_data(dt)?;

    while nrd < nrval {
        let mut extent_count = io.get_u32()?;
        if extent_count == 0 {
            extent_count = nrval - nrd;
        }
        if extent_count > nrval - nrd {
            return Err(StorageError::FormatMismatch(format!(
                "StManColumnArrayAipsIO: extent overrun ({extent_count}+{nrd} > {nrval})"
            )));
        }

        let total_elements = io.get_u32()?;
        let expected_elements = (extent_count as usize).checked_mul(nrelem).ok_or_else(|| {
            StorageError::FormatMismatch(
                "StManColumnArrayAipsIO: extent element count overflow".to_string(),
            )
        })?;
        if u32::try_from(expected_elements).ok() != Some(total_elements) {
            return Err(StorageError::FormatMismatch(format!(
                "StManColumnArrayAipsIO: extent total_elements {total_elements} != {extent_count} * {nrelem}"
            )));
        }

        let extent =
            read_raw_typed_values(io, dt, extent_count as usize, nrelem, extent_count == nrval)?;
        append_column_data(&mut result, extent)?;
        nrd += extent_count;
    }

    Ok(result)
}

/// Read typed values without a count prefix (used for array column data).
fn read_raw_typed_values(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    rows: usize,
    elements: usize,
    single_extent: bool,
) -> Result<ColumnRawData, StorageError> {
    let count = rows.checked_mul(elements).ok_or_else(|| {
        StorageError::FormatMismatch("StManColumnArrayAipsIO: element count overflow".to_string())
    })?;

    macro_rules! read_fixed {
        ($variant:ident, $init:expr, $width:expr, $get_into:ident, $ctx:literal) => {{
            require_remaining_bytes(io, count, $width, $ctx)?;
            let mut v = vec![$init; count];
            io.$get_into(&mut v)?;
            Ok(ColumnRawData::$variant(v))
        }};
    }

    match dt {
        CasacoreDataType::TpBool => {
            // C++ packs each row separately. Older Rust writers made one
            // continuous bitstream in a single extent. Recover that layout
            // only when the object length distinguishes it unambiguously.
            let compact = count.div_ceil(8);
            let per_row_total = rows.checked_mul(elements.div_ceil(8)).ok_or_else(|| {
                StorageError::FormatMismatch(
                    "StManColumnArrayAipsIO: bool byte length overflow".to_string(),
                )
            })?;
            let legacy = single_extent
                && compact < per_row_total
                && io
                    .remaining_object_bytes()?
                    .is_some_and(|n| n as usize == compact);
            let packed_bytes = if elements.is_multiple_of(8) || legacy {
                compact
            } else {
                per_row_total
            };
            require_remaining_bytes(io, packed_bytes, 1, "StManColumnArrayAipsIO(TpBool)")?;
            let mut v = vec![false; count];
            if elements.is_multiple_of(8) || legacy {
                io.get_bool_into(&mut v)?;
            } else {
                for row in v.chunks_exact_mut(elements) {
                    io.get_bool_into(row)?;
                }
            }
            Ok(ColumnRawData::Bool(v))
        }
        CasacoreDataType::TpUChar => {
            read_fixed!(
                UInt8,
                0u8,
                1,
                get_u8_into,
                "StManColumnArrayAipsIO(TpUChar)"
            )
        }
        CasacoreDataType::TpShort => {
            read_fixed!(
                Int16,
                0i16,
                2,
                get_i16_into,
                "StManColumnArrayAipsIO(TpShort)"
            )
        }
        CasacoreDataType::TpUShort => {
            read_fixed!(
                UInt16,
                0u16,
                2,
                get_u16_into,
                "StManColumnArrayAipsIO(TpUShort)"
            )
        }
        CasacoreDataType::TpInt => {
            read_fixed!(
                Int32,
                0i32,
                4,
                get_i32_into,
                "StManColumnArrayAipsIO(TpInt)"
            )
        }
        CasacoreDataType::TpUInt => {
            read_fixed!(
                UInt32,
                0u32,
                4,
                get_u32_into,
                "StManColumnArrayAipsIO(TpUInt)"
            )
        }
        CasacoreDataType::TpFloat => {
            read_fixed!(
                Float32,
                0f32,
                4,
                get_f32_into,
                "StManColumnArrayAipsIO(TpFloat)"
            )
        }
        CasacoreDataType::TpDouble => {
            read_fixed!(
                Float64,
                0f64,
                8,
                get_f64_into,
                "StManColumnArrayAipsIO(TpDouble)"
            )
        }
        CasacoreDataType::TpComplex => read_fixed!(
            Complex32,
            casa_core::Complex32::new(0.0, 0.0),
            8,
            get_complex32_into,
            "StManColumnArrayAipsIO(TpComplex)"
        ),
        CasacoreDataType::TpDComplex => read_fixed!(
            Complex64,
            casa_core::Complex64::new(0.0, 0.0),
            16,
            get_complex64_into,
            "StManColumnArrayAipsIO(TpDComplex)"
        ),
        CasacoreDataType::TpString => {
            require_remaining_bytes(
                io,
                count,
                size_of::<u32>(),
                "StManColumnArrayAipsIO(TpString)",
            )?;
            let mut v = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                v.push(io.get_string()?);
            }
            Ok(ColumnRawData::String(v))
        }
        CasacoreDataType::TpInt64 => {
            read_fixed!(
                Int64,
                0i64,
                8,
                get_i64_into,
                "StManColumnArrayAipsIO(TpInt64)"
            )
        }
        _ => Err(StorageError::FormatMismatch(format!(
            "unsupported StManAipsIO array column type: {dt:?}"
        ))),
    }
}

/// Read column data organized in extent blocks as written by C++ StManColumnAipsIO.
/// Format per extent: u32(extent_count) + getnew(count_prefix + typed_data).
fn read_extent_data(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    nrval: u32,
) -> Result<ColumnRawData, StorageError> {
    let mut nrd: u32 = 0;
    let mut result = empty_column_data(dt)?;

    while nrd < nrval {
        let mut extent_count = io.get_u32()?;
        if extent_count == 0 {
            extent_count = nrval - nrd;
        }
        if extent_count > nrval - nrd {
            return Err(StorageError::FormatMismatch(format!(
                "StManColumnAipsIO: extent overrun ({extent_count}+{nrd} > {nrval})"
            )));
        }

        // getnew reads the count prefix (written by ios.put) + typed data
        let extent = read_typed_extent(io, dt)?;
        if extent.len() != extent_count as usize {
            return Err(StorageError::FormatMismatch(format!(
                "StManColumnAipsIO: extent payload length {} != extent count {extent_count}",
                extent.len()
            )));
        }
        append_column_data(&mut result, extent)?;
        nrd += extent_count;
    }

    Ok(result)
}

/// Read a single extent's typed data via getnew (reads count prefix + data).
fn read_typed_extent(io: &mut AipsIo, dt: CasacoreDataType) -> Result<ColumnRawData, StorageError> {
    match dt {
        CasacoreDataType::TpBool => Ok(ColumnRawData::Bool(io.getnew_bool()?)),
        CasacoreDataType::TpUChar => Ok(ColumnRawData::UInt8(io.getnew_u8()?)),
        CasacoreDataType::TpShort => Ok(ColumnRawData::Int16(io.getnew_i16()?)),
        CasacoreDataType::TpUShort => Ok(ColumnRawData::UInt16(io.getnew_u16()?)),
        CasacoreDataType::TpInt => Ok(ColumnRawData::Int32(io.getnew_i32()?)),
        CasacoreDataType::TpUInt => Ok(ColumnRawData::UInt32(io.getnew_u32()?)),
        CasacoreDataType::TpFloat => Ok(ColumnRawData::Float32(io.getnew_f32()?)),
        CasacoreDataType::TpDouble => Ok(ColumnRawData::Float64(io.getnew_f64()?)),
        CasacoreDataType::TpComplex => Ok(ColumnRawData::Complex32(io.getnew_complex32()?)),
        CasacoreDataType::TpDComplex => Ok(ColumnRawData::Complex64(io.getnew_complex64()?)),
        CasacoreDataType::TpString => Ok(ColumnRawData::String(io.getnew_string()?)),
        CasacoreDataType::TpInt64 => Ok(ColumnRawData::Int64(io.getnew_i64()?)),
        _ => Err(StorageError::FormatMismatch(format!(
            "unsupported StManAipsIO column type: {dt:?}"
        ))),
    }
}

/// Append extent data to the accumulated column data.
fn append_column_data(
    target: &mut ColumnRawData,
    source: ColumnRawData,
) -> Result<(), StorageError> {
    match (target, source) {
        (ColumnRawData::Bool(t), ColumnRawData::Bool(s)) => t.extend(s),
        (ColumnRawData::UInt8(t), ColumnRawData::UInt8(s)) => t.extend(s),
        (ColumnRawData::Int16(t), ColumnRawData::Int16(s)) => t.extend(s),
        (ColumnRawData::UInt16(t), ColumnRawData::UInt16(s)) => t.extend(s),
        (ColumnRawData::Int32(t), ColumnRawData::Int32(s)) => t.extend(s),
        (ColumnRawData::UInt32(t), ColumnRawData::UInt32(s)) => t.extend(s),
        (ColumnRawData::Int64(t), ColumnRawData::Int64(s)) => t.extend(s),
        (ColumnRawData::Float32(t), ColumnRawData::Float32(s)) => t.extend(s),
        (ColumnRawData::Float64(t), ColumnRawData::Float64(s)) => t.extend(s),
        (ColumnRawData::Complex32(t), ColumnRawData::Complex32(s)) => t.extend(s),
        (ColumnRawData::Complex64(t), ColumnRawData::Complex64(s)) => t.extend(s),
        (ColumnRawData::String(t), ColumnRawData::String(s)) => t.extend(s),
        _ => {
            return Err(StorageError::FormatMismatch(
                "StManAipsIO column extent data type mismatch".to_string(),
            ));
        }
    }
    Ok(())
}

fn empty_column_data(dt: CasacoreDataType) -> Result<ColumnRawData, StorageError> {
    match dt {
        CasacoreDataType::TpBool => Ok(ColumnRawData::Bool(vec![])),
        CasacoreDataType::TpUChar => Ok(ColumnRawData::UInt8(vec![])),
        CasacoreDataType::TpShort => Ok(ColumnRawData::Int16(vec![])),
        CasacoreDataType::TpUShort => Ok(ColumnRawData::UInt16(vec![])),
        CasacoreDataType::TpInt => Ok(ColumnRawData::Int32(vec![])),
        CasacoreDataType::TpUInt => Ok(ColumnRawData::UInt32(vec![])),
        CasacoreDataType::TpFloat => Ok(ColumnRawData::Float32(vec![])),
        CasacoreDataType::TpDouble => Ok(ColumnRawData::Float64(vec![])),
        CasacoreDataType::TpComplex => Ok(ColumnRawData::Complex32(vec![])),
        CasacoreDataType::TpDComplex => Ok(ColumnRawData::Complex64(vec![])),
        CasacoreDataType::TpString => Ok(ColumnRawData::String(vec![])),
        CasacoreDataType::TpInt64 => Ok(ColumnRawData::Int64(vec![])),
        _ => Err(StorageError::FormatMismatch(format!(
            "unsupported StManAipsIO column type: {dt:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Sparse patch path
// ---------------------------------------------------------------------------

fn indirect_array_file_path(path: &Path) -> PathBuf {
    let mut array_path = path.as_os_str().to_os_string();
    array_path.push("i");
    PathBuf::from(array_path)
}

fn read_be_u32(file: &mut std::fs::File) -> Result<u32, StorageError> {
    let mut bytes = [0u8; 4];
    file.read_exact(&mut bytes)?;
    Ok(u32::from_be_bytes(bytes))
}

fn read_be_i32(file: &mut std::fs::File) -> Result<i32, StorageError> {
    let mut bytes = [0u8; 4];
    file.read_exact(&mut bytes)?;
    Ok(i32::from_be_bytes(bytes))
}

fn read_be_string(file: &mut std::fs::File, max_end: u64) -> Result<String, StorageError> {
    let length = read_be_u32(file)?;
    let pos = file.stream_position()?;
    let end = pos
        .checked_add(u64::from(length))
        .ok_or_else(|| StorageError::FormatMismatch("AipsIO string length overflow".to_string()))?;
    if end > max_end {
        return Err(StorageError::FormatMismatch(format!(
            "AipsIO string length {length} exceeds enclosing object boundary"
        )));
    }
    let len_usize = length as usize;
    let mut bytes = Vec::with_capacity(len_usize.min(4096));
    let read = file.take(u64::from(length)).read_to_end(&mut bytes)?;
    if read != len_usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated AipsIO string",
        )
        .into());
    }
    String::from_utf8(bytes).map_err(|error| {
        StorageError::FormatMismatch(format!("invalid UTF-8 in AipsIO string: {error}"))
    })
}

// ---------------------------------------------------------------------------
// Column-major -> row-major conversion
// ---------------------------------------------------------------------------

/// Extract the Value for a single row from column-major raw data.
/// For scalar columns: one value per row.
/// For fixed-shape array columns: product(shape) values per row, in Fortran order.
pub(crate) fn extract_row_value(
    raw: &ColumnRawData,
    col_desc: &ColumnDescContents,
    row: usize,
    nrrow: usize,
) -> Result<Value, StorageError> {
    if col_desc.is_array && col_desc.nrdim > 0 && !col_desc.shape.is_empty() {
        extract_fixed_array_value(raw, col_desc, row, nrrow)
    } else {
        extract_scalar_value(raw, row)
    }
}

fn extract_scalar_value(raw: &ColumnRawData, row: usize) -> Result<Value, StorageError> {
    let oob = || {
        StorageError::FormatMismatch(format!("scalar row {row} out of range (len {})", raw.len()))
    };
    let scalar = match raw {
        ColumnRawData::Bool(v) => ScalarValue::Bool(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::UInt8(v) => ScalarValue::UInt8(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Int16(v) => ScalarValue::Int16(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::UInt16(v) => ScalarValue::UInt16(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Int32(v) => ScalarValue::Int32(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::UInt32(v) => ScalarValue::UInt32(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Int64(v) => ScalarValue::Int64(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Float32(v) => ScalarValue::Float32(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Float64(v) => ScalarValue::Float64(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Complex32(v) => ScalarValue::Complex32(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::Complex64(v) => ScalarValue::Complex64(*v.get(row).ok_or_else(oob)?),
        ColumnRawData::String(v) => ScalarValue::String(v.get(row).ok_or_else(oob)?.clone()),
    };
    Ok(Value::Scalar(scalar))
}

fn slice_to_fortran_array<T: Clone>(
    values: &[T],
    offset: usize,
    end: usize,
    shape: &[usize],
) -> Result<ArrayD<T>, StorageError> {
    let slice = values.get(offset..end).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "fixed array slice {offset}..{end} out of range (len {})",
            values.len()
        ))
    })?;
    ArrayD::from_shape_vec(IxDyn(shape).f(), slice.to_vec())
        .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))
}

fn extract_fixed_array_value(
    raw: &ColumnRawData,
    col_desc: &ColumnDescContents,
    row: usize,
    _nrrow: usize,
) -> Result<Value, StorageError> {
    let (shape, elements_per_row) = checked_shape(&col_desc.shape)?;
    let offset = row.checked_mul(elements_per_row).ok_or_else(|| {
        StorageError::FormatMismatch("fixed array row offset overflow".to_string())
    })?;
    let end = offset.checked_add(elements_per_row).ok_or_else(|| {
        StorageError::FormatMismatch("fixed array row end offset overflow".to_string())
    })?;

    // Data is in Fortran (column-major) order. Create array with Fortran layout.
    let array_value = match raw {
        ColumnRawData::Bool(v) => ArrayValue::Bool(slice_to_fortran_array(v, offset, end, &shape)?),
        ColumnRawData::UInt8(v) => {
            ArrayValue::UInt8(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::UInt16(v) => {
            ArrayValue::UInt16(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Int16(v) => {
            ArrayValue::Int16(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::UInt32(v) => {
            ArrayValue::UInt32(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Int32(v) => {
            ArrayValue::Int32(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Int64(v) => {
            ArrayValue::Int64(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Float32(v) => {
            ArrayValue::Float32(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Float64(v) => {
            ArrayValue::Float64(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Complex32(v) => {
            ArrayValue::Complex32(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::Complex64(v) => {
            ArrayValue::Complex64(slice_to_fortran_array(v, offset, end, &shape)?)
        }
        ColumnRawData::String(v) => {
            ArrayValue::String(slice_to_fortran_array(v, offset, end, &shape)?)
        }
    };

    Ok(Value::Array(array_value))
}

// ---------------------------------------------------------------------------
// Write path
// ---------------------------------------------------------------------------

/// Write a StManAipsIO data file holding `columns` of `rows`.
///
/// `seq_nr` is the manager's sequence number in `table.dat`: casacore's
/// `StManAipsIO::open` refuses a file whose sequence number or column count
/// differs from the table's, so a StManAipsIO beside other managers must
/// carry its own number (#698).
pub(crate) fn write_stman_file(
    path: &Path,
    seq_nr: u32,
    columns: &[ColumnDescContents],
    rows: &[casa_core::RecordValue],
    byte_order: ByteOrder,
) -> Result<(), StorageError> {
    write_named_stman_file(path, seq_nr, columns, rows, byte_order, "")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ScalarDefault;

    fn test_col_desc(
        name: &str,
        data_type: CasacoreDataType,
        primitive_type: Option<PrimitiveType>,
        is_array: bool,
        option: i32,
        shape: Vec<i32>,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "StManAipsIO".to_string(),
            data_manager_group: "StandardStMan".to_string(),
            data_type,
            option,
            nrdim: shape.len() as i32,
            shape,
            max_length: 0,
            scalar_default: ScalarDefault::default(),
            keywords: RecordValue::default(),
            is_array,
            primitive_type,
        }
    }

    #[test]
    fn read_stman_file_rejects_oversized_ncol_before_allocating() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.f0");
        let mut io = AipsIo::open(&path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        io.put_u32(0).unwrap();
        io.put_u32(0).unwrap();
        io.put_u32(0).unwrap();
        io.put_u32(u32::MAX).unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let err = read_stman_file(&path, &[], ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn read_stman_file_rejects_nrval_mismatch_and_u32_extent_overrun() {
        let dir = tempfile::tempdir().unwrap();

        // Case 1: per-column nrval != header nrrow
        let path1 = dir.path().join("nrval_mismatch.f0");
        let mut io = AipsIo::open(&path1, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 3, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpInt as i32).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(1).unwrap();
        io.put_u32(1).unwrap();
        io.put_i32_slice(&[7], true).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let info = [StManColumnInfo {
            is_array: false,
            nrelem: 0,
        }];
        let err = read_stman_file(&path1, &info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Case 2: extent_count = u32::MAX after nrd = 1 must not wrap u32 addition
        let path2 = dir.path().join("u32_overrun.f0");
        let mut io = AipsIo::open(&path2, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 2, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpInt as i32).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(2).unwrap();
        io.put_u32(1).unwrap();
        io.put_i32_slice(&[11], true).unwrap();
        io.put_u32(u32::MAX).unwrap();
        io.put_i32_slice(&[22], true).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let err = read_stman_file(&path2, &info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn read_stman_file_rejects_mismatched_getnew_and_total_elements_and_direct_oom() {
        let dir = tempfile::tempdir().unwrap();

        // Case 1: scalar extent_count = 3 but getnew prefix = 2
        let path1 = dir.path().join("short_getnew.f0");
        let mut io = AipsIo::open(&path1, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 3, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpInt as i32).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(3).unwrap();
        io.put_u32(3).unwrap();
        io.put_i32_slice(&[1, 2], true).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let scalar_info = [StManColumnInfo {
            is_array: false,
            nrelem: 0,
        }];
        let err = read_stman_file(&path1, &scalar_info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Case 2: direct array total_elements != extent_count * nrelem
        let path2 = dir.path().join("bad_total_elements.f0");
        let mut io = AipsIo::open(&path2, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 2, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnArrayAipsIO", 2).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(2).unwrap();
        io.put_u32(2).unwrap();
        io.put_u32(99).unwrap(); // expected 2 * 2 = 4
        io.put_f32_slice(&[1.0, 2.0, 3.0, 4.0], false).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let arr_info = [StManColumnInfo {
            is_array: true,
            nrelem: 2,
        }];
        let err = read_stman_file(&path2, &arr_info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Case 3: direct array claims huge payload in tiny object (must reject before allocating)
        let path3 = dir.path().join("direct_oom.f0");
        let mut io = AipsIo::open(&path3, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 1_000_000, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpDouble as i32).unwrap();
        io.putstart("StManColumnArrayAipsIO", 2).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(1_000_000).unwrap();
        io.put_u32(1_000_000).unwrap();
        io.put_u32(2_000_000_000).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let huge_info = [StManColumnInfo {
            is_array: true,
            nrelem: 2_000,
        }];
        let err = read_stman_file(&path3, &huge_info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Case 4: empty column with unsupported type must fail instead of returning Int32([])
        let path4 = dir.path().join("unsupported_empty.f0");
        let mut io = AipsIo::open(&path4, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 0, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpTable as i32).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(0).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let err = read_stman_file(&path4, &scalar_info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn read_stman_indirect_empty_and_all_undefined_succeeds_without_fni_and_rejects_negative_offset()
     {
        let dir = tempfile::tempdir().unwrap();

        // All-undefined indirect column with NO table.f0i file on disk (casacore lazy creation).
        let path = dir.path().join("all_undef.f0");
        let mut io = AipsIo::open(&path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 3, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnIndArrayAipsIO", 2).unwrap();
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.put_i32(0).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(3).unwrap();
        io.put_u32(3).unwrap();
        for _ in 0..3 {
            io.put_u32(0).unwrap();
        }
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        assert!(!indirect_array_file_path(&path).exists());
        let info = [StManColumnInfo {
            is_array: true,
            nrelem: 0,
        }];
        let parsed = read_stman_file(&path, &info, ByteOrder::BigEndian).unwrap();
        match &parsed.columns[0] {
            StManColumnData::Indirect(rows) => assert_eq!(rows, &[None, None, None]),
            other => panic!("expected Indirect column, got {other:?}"),
        }

        // Negative i64 after LARGE_OFFSET_MARKER must be rejected immediately.
        let neg_path = dir.path().join("neg_off.f0");
        let mut io = AipsIo::open(&neg_path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 1, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnIndArrayAipsIO", 2).unwrap();
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.put_i32(0).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(1).unwrap();
        io.put_u32(1).unwrap();
        io.put_u32(LARGE_OFFSET_MARKER).unwrap();
        io.put_i64(-16).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let err = read_stman_file(&neg_path, &info, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn extract_row_value_rejects_oob_and_invalid_shapes_without_panicking() {
        let scalar_desc = test_col_desc(
            "S",
            CasacoreDataType::TpInt,
            Some(PrimitiveType::Int32),
            false,
            0,
            vec![],
        );
        let err =
            extract_row_value(&ColumnRawData::Int32(vec![10]), &scalar_desc, 1, 2).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        let neg_shape = test_col_desc(
            "A",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            1,
            vec![-2, 3],
        );
        let err =
            extract_row_value(&ColumnRawData::Float32(vec![0.0; 6]), &neg_shape, 0, 1).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        let oob_arr = test_col_desc(
            "A",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            1,
            vec![2, 2],
        );
        let err =
            extract_row_value(&ColumnRawData::Float32(vec![1.0; 3]), &oob_arr, 0, 1).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }
}
