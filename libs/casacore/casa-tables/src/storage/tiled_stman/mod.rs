// SPDX-License-Identifier: LGPL-3.0-or-later
//! Tiled storage managers: `TiledColumnStMan`, `TiledShapeStMan`, `TiledCellStMan`.
//!
//! These store multi-dimensional array data in rectangular tiles within
//! hypercubes. Each tile contains data for all bound columns, interleaved.
//!
//! # On-disk format
//!
//! Metadata is stored in the DM's header file (`table.fN`) as AipsIO
//! (always big-endian framing). Tile data lives in separate `table.fN_TSM0`,
//! `table.fN_TSM1`, ... files using raw bytes in the table's byte order.
//!
//! # C++ equivalents
//!
//! `TiledColumnStMan`, `TiledShapeStMan`, `TiledCellStMan`, `TiledStMan`,
//! `TSMCube`, `TSMFile`.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read as IoRead, Seek, SeekFrom, Write as IoWrite};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use casa_aipsio::{AipsIo, AipsOpenOption};
use casa_core::{
    ArrayValue, Complex32, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use crate::table::{
    SelectedArray1D, SelectedArray1DCells, SelectedArray1DCellsMut, SelectedArray1DShape,
    SelectedArray2D, SelectedArray2DCells, SelectedArray2DCellsMut, SelectedArray2DShape,
};

/// Maximum number of dimensions supported by stack-allocated arrays in
/// tile iteration loops.  casacore images are at most 5-D.
const MAX_NDIM: usize = 8;
const DEFAULT_TABLE_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Default explicit I/O buffer capacity for one sequential tiled-column writer.
pub const STREAMING_TILED_COLUMN_BUFFER_BYTES: usize = 8 * 1024 * 1024;
const STREAMING_TILED_READ_AHEAD_BYTES: usize = 16 * 1024 * 1024;

#[cfg(test)]
thread_local! {
    static STREAMED_READ_COUNTS: std::cell::Cell<(usize, usize)> = const {
        std::cell::Cell::new((0, 0))
    };
}

#[derive(Clone, Debug, Default)]
struct CountingWriteStats {
    write_calls: usize,
    bytes_written: usize,
    max_write_bytes: usize,
    flush_calls: usize,
}

struct CountingFile {
    file: File,
    stats: CountingWriteStats,
}

impl CountingFile {
    fn create(path: &Path) -> std::io::Result<Self> {
        Ok(Self {
            file: File::create(path)?,
            stats: CountingWriteStats::default(),
        })
    }

    fn stats(&self) -> CountingWriteStats {
        self.stats.clone()
    }
}

impl IoWrite for CountingFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.file.write(buf)?;
        self.stats.write_calls = self.stats.write_calls.saturating_add(1);
        self.stats.bytes_written = self.stats.bytes_written.saturating_add(written);
        self.stats.max_write_bytes = self.stats.max_write_bytes.max(written);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stats.flush_calls = self.stats.flush_calls.saturating_add(1);
        self.file.flush()
    }
}

/// The `tracing` target of the streamed tiled-write events (`debug`).
const STREAMED_TILED_TRACE: &str = "casa_tables::streamed_tiled_write";
/// The `tracing` target of the typed selected-row read profile (`debug`).
const TYPED_2D_READ_PROFILE: &str = "casa_tables::typed_2d_read_profile";

/// Whether the logging configuration takes the streamed tiled-write events.
fn trace_streamed_tiled_writes() -> bool {
    tracing::enabled!(target: STREAMED_TILED_TRACE, tracing::Level::DEBUG)
}

/// Whether the logging configuration takes the typed read profile; when it
/// does not, the reads take no clock.
fn typed_2d_read_profile_enabled() -> bool {
    tracing::enabled!(target: TYPED_2D_READ_PROFILE, tracing::Level::DEBUG)
}

fn duration_ms_f64(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

mod assemble_tiles;
mod clone_filled;
mod columns;
mod file_cache;
mod file_io;
mod header;
mod read_session;
mod save_columns;
mod shared_cache;
mod slice_patch;
mod sparse_rows;
mod streamed_complex;
mod streamed_primitive;
mod streamed_shape;
mod tile_bytes;
mod typed_1d;
mod typed_2d;
mod typed_array;
mod typed_patch;

use assemble_tiles::*;
pub use clone_filled::TiledComplex32Fill;
pub(crate) use clone_filled::clone_tiled_manager_complex32_filled;
pub(crate) use columns::collect_tiled_scalar_columns;
pub(crate) use columns::load_tiled_column_rows;
pub(crate) use columns::load_tiled_columns;
use columns::*;
pub(crate) use file_cache::TiledFileIO;
pub use file_cache::TiledFileIoStats;
use file_cache::*;
pub(crate) use header::TiledReadMetadata;
pub(crate) use header::name_from_file;
pub(crate) use header::tiled_2d_channel_tile_width;
pub(crate) use header::tiled_bucket_bytes;
pub(crate) use header::tiled_tile_shape;
use header::*;
pub use read_session::TileReadSession;
use read_session::*;
pub(crate) use save_columns::SingleColumnTiledSaveOptions;
pub(crate) use save_columns::save_empty_tiled_shape_column;
pub(crate) use save_columns::save_tiled_columns;
pub(crate) use save_columns::save_tiled_single_column_values;
#[cfg(test)]
pub(crate) use shared_cache::reset_table_cache_budget_for_tests;
pub use shared_cache::set_table_cache_budget_bytes;
#[cfg(test)]
pub(crate) use shared_cache::shared_tile_cache_entry_count;
pub use shared_cache::table_cache_budget_bytes;
use shared_cache::*;
pub(crate) use shared_cache::{
    advance_table_cache_write_generation, evict_shared_tile_cache_for_table,
    invalidate_shared_tile_cache_for_manager, invalidate_shared_tile_cache_for_table,
};
pub use slice_patch::TiledComplex32WindowPatch;
pub(crate) use slice_patch::{
    PreparedTiledComplex32RowsPatch, StagedTiledComplex32Files, can_clone_tiled_bool_manager,
    clone_tiled_bool_manager_to_dir, prepare_tiled_column_complex32_rows,
    prepare_tiled_column_complex32_window, tiled_2d_shape_histogram,
};
pub(crate) use sparse_rows::save_tiled_columns_sparse_rows_in_place;
pub(crate) use sparse_rows::save_tiled_single_column_rows_in_place;
use sparse_rows::*;
pub use streamed_complex::StreamedTiledShapeComplex32Column;
pub use streamed_complex::StreamingTiledShapeComplex32Writer;
pub use streamed_complex::install_streamed_tiled_shape_complex32_column;
pub use streamed_primitive::StreamedTiledPrimitiveColumn;
pub use streamed_primitive::StreamedTiledPrimitiveType;
pub use streamed_primitive::StreamingTiledPrimitiveWriter;
pub use streamed_primitive::install_streamed_tiled_column_primitive_column;
pub use streamed_primitive::install_streamed_tiled_shape_primitive_column;
use streamed_primitive::*;
pub use streamed_shape::StreamedTiledShapeColumn;
pub use streamed_shape::StreamedTiledShapeCubeLayout;
pub use streamed_shape::StreamedTiledShapeValueType;
pub use streamed_shape::StreamingTiledShapeWriter;
pub use streamed_shape::install_streamed_tiled_column;
pub use streamed_shape::install_streamed_tiled_shape_column;
use streamed_shape::*;
use tile_bytes::*;
pub(crate) use typed_1d::fill_tiled_column_rows_1d_typed_with_session;
pub(crate) use typed_1d::load_tiled_column_rows_1d_typed;
use typed_1d::*;
pub use typed_2d::RowChannelSliceMut;
pub(crate) use typed_2d::fill_tiled_column_rows_2d_channel_range_slice_with_session;
pub(crate) use typed_2d::fill_tiled_column_rows_2d_channel_range_typed_with_session;
pub(crate) use typed_2d::load_tiled_column_rows_2d_channel_range_typed;
use typed_2d::*;
pub use typed_array::DEFAULT_TILED_ARRAY_CACHE_BYTES;
pub use typed_array::TiledArrayStorage;
pub use typed_array::TiledArrayStorageLayout;
use typed_array::*;
pub(crate) use typed_patch::MAX_COALESCED_RUN_BYTES;
pub use typed_patch::TiledPatchFileCache;
pub(crate) use typed_patch::{
    PreparedTiledBoolRowsPatch, PreparedTiledFloat32RowsPatch, PreparedTiledFloat32Vec1DRowsPatch,
    prepare_tiled_column_bool_rows, prepare_tiled_column_float32_rows,
    prepare_tiled_column_float32_vec1d_rows,
};

/// Pixel types supported by the generic tile I/O path.
///
/// Implemented for `bool`, `u8`, `i16`, `u16`, `i32`, `u32`, `i64`, `f32`,
/// `f64`, `Complex32`, and `Complex64`.
/// `ELEM_SIZE` is the unpacked in-memory element size used by the tile cache
/// (1 byte for `bool`, which is bit-packed at 1 bit per pixel on disk);
/// `SWAP_SIZE` is the component size for byte-swapping (1 for bool/u8, 2 for
/// i16/u16, 4 for i32/u32/f32/Complex32, 8 for i64/f64/Complex64).
pub trait TilePixel: Copy + Default + 'static {
    /// Number of bytes occupied by one unpacked element in the tile cache.
    const ELEM_SIZE: usize;
    /// Number of bytes in each independently byte-swapped component.
    const SWAP_SIZE: usize;
    /// casacore primitive type tag associated with this Rust element type.
    const STORAGE_TYPE: PrimitiveType;
}
impl TilePixel for bool {
    const ELEM_SIZE: usize = 1;
    const SWAP_SIZE: usize = 1;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Bool;
}
impl TilePixel for u8 {
    const ELEM_SIZE: usize = 1;
    const SWAP_SIZE: usize = 1;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::UInt8;
}
impl TilePixel for i16 {
    const ELEM_SIZE: usize = 2;
    const SWAP_SIZE: usize = 2;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Int16;
}
impl TilePixel for u16 {
    const ELEM_SIZE: usize = 2;
    const SWAP_SIZE: usize = 2;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::UInt16;
}
impl TilePixel for i32 {
    const ELEM_SIZE: usize = 4;
    const SWAP_SIZE: usize = 4;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Int32;
}
impl TilePixel for u32 {
    const ELEM_SIZE: usize = 4;
    const SWAP_SIZE: usize = 4;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::UInt32;
}
impl TilePixel for i64 {
    const ELEM_SIZE: usize = 8;
    const SWAP_SIZE: usize = 8;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Int64;
}
impl TilePixel for f32 {
    const ELEM_SIZE: usize = 4;
    const SWAP_SIZE: usize = 4;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Float32;
}
impl TilePixel for f64 {
    const ELEM_SIZE: usize = 8;
    const SWAP_SIZE: usize = 8;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Float64;
}
impl TilePixel for Complex32 {
    const ELEM_SIZE: usize = 8;
    const SWAP_SIZE: usize = 4;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Complex32;
}
impl TilePixel for Complex64 {
    const ELEM_SIZE: usize = 16;
    const SWAP_SIZE: usize = 8;
    const STORAGE_TYPE: PrimitiveType = PrimitiveType::Complex64;
}

use super::canonical::*;
use super::data_file::DataFile;
use super::data_type::CasacoreDataType;
use super::table_control::{
    ColumnDescContents, DataManagerEntry, PlainColumnEntry, TableDescContents, read_iposition,
    read_record, write_iposition, write_record,
};
use super::{StorageError, StorageProfiler, TileLayoutPlanner};

pub(super) mod append;
mod band_writer;
#[cfg(test)]
mod casacore_tiled_data_tests;
#[cfg(test)]
mod casacore_tiled_order_tests;
mod selected_cells;
use selected_cells::load_selected_rows_from_touched_cubes_with_session;
pub(crate) use selected_cells::{batch_read_buffer_bytes, cell_read_buffer_bytes};
mod selected_tiles;
use selected_tiles::{SelectedTiles, copy_pixels};
mod coord_columns;
mod metadata_shapes;
mod packed_bool;
pub(crate) mod packed_update;
pub(crate) mod shape_append;
mod shape_cube;
mod spec;
#[cfg(test)]
mod split_axis0_tests;
mod strided_slice;
pub(crate) use metadata_shapes::Packed2DSelection;
use shape_cube::{DirectShapeCubeWriter, ShapeCubeWorkingSet};
pub(crate) use spec::tiled_spec;
mod tile_columns;
use tile_columns::{
    TileColumns, TiledColumnRole, bound_tile_layout, column_target, rows_reached, tile_columns,
    tile_target, writer_tile_order,
};
mod undefined_column;
pub use undefined_column::install_undefined_tiled_shape_column;

/// Construct the path to a TSM data file.
fn tsm_data_path(table_path: &Path, dm_seq_nr: u32, file_seq_nr: u32) -> std::path::PathBuf {
    table_path.join(format!("table.f{dm_seq_nr}_TSM{file_seq_nr}"))
}

#[cfg(target_os = "macos")]
fn clone_or_copy_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let src_c = CString::new(src.as_os_str().as_bytes())
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    let dst_c = CString::new(dst.as_os_str().as_bytes())
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    // SAFETY: `src_c` and `dst_c` are valid NUL-terminated C strings.
    if unsafe { libc::clonefile(src_c.as_ptr(), dst_c.as_ptr(), 0) } == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::EXDEV | libc::ENOTSUP | libc::EOPNOTSUPP | libc::EINVAL | libc::EEXIST) => {
            std::fs::copy(src, dst).map(|_| ())
        }
        _ => Err(err),
    }
}

#[cfg(not(target_os = "macos"))]
fn clone_or_copy_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::copy(src, dst).map(|_| ())
}

struct CreatedCloneFiles(Vec<PathBuf>);

impl CreatedCloneFiles {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn record(&mut self, path: PathBuf) {
        self.0.push(path);
    }

    fn defuse(&mut self) {
        self.0.clear();
    }
}

impl Drop for CreatedCloneFiles {
    fn drop(&mut self) {
        for path in self.0.drain(..) {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[derive(Clone, Copy)]
enum TiledCloneMode {
    CopyPayload,
    SparseZero,
}

fn clone_tiled_manager_impl(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    target_dm_name: &str,
    mode: TiledCloneMode,
    caller_name: &str,
) -> Result<(), StorageError> {
    if source_dm_seq_nr == target_dm_seq_nr {
        return Err(StorageError::FormatMismatch(format!(
            "cannot clone tiled data manager {source_dm_seq_nr} onto itself"
        )));
    }
    let source_header_path = table_path.join(format!("table.f{source_dm_seq_nr}"));
    let target_header_path = table_path.join(format!("table.f{target_dm_seq_nr}"));
    let (variant, mut header) = read_tiled_header(&source_header_path)?;

    if header.col_data_types.len() != 1 {
        return Err(StorageError::UnsupportedDataManager(format!(
            "tiled data manager {source_dm_seq_nr} has {} columns; {caller_name} supports single-column managers",
            header.col_data_types.len()
        )));
    }

    let mut seen_file_seqs = HashSet::with_capacity(header.files.len());
    for file_info in header.files.iter().flatten() {
        if !seen_file_seqs.insert(file_info.seq_nr) {
            return Err(StorageError::FormatMismatch(format!(
                "tiled data manager {source_dm_seq_nr} lists duplicate TSM file sequence {}",
                file_info.seq_nr
            )));
        }
        if file_info.length < 0 {
            return Err(StorageError::FormatMismatch(format!(
                "tiled data manager {source_dm_seq_nr} has negative TSM file length {}",
                file_info.length
            )));
        }
    }

    header.seq_nr = target_dm_seq_nr;
    header.hypercolumn_name = target_dm_name.to_string();
    let header_bytes = serialize_tiled_header(&variant, &header)?;

    let mut created = CreatedCloneFiles::new();
    // Atomically reserve the target header path before creating payload files so
    // an existing manager header is never overwritten or deleted on rollback.
    let mut header_file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&target_header_path)?;
    created.record(target_header_path);

    for file_info in header.files.iter().flatten() {
        let source_data_path = tsm_data_path(table_path, source_dm_seq_nr, file_info.seq_nr);
        let target_data_path = tsm_data_path(table_path, target_dm_seq_nr, file_info.seq_nr);
        match mode {
            TiledCloneMode::CopyPayload => {
                if target_data_path.try_exists()? {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        format!(
                            "target TSM file already exists: {}",
                            target_data_path.display()
                        ),
                    )
                    .into());
                }
                created.record(target_data_path.clone());
                clone_or_copy_file(&source_data_path, &target_data_path)?;
            }
            TiledCloneMode::SparseZero => {
                let source_len = std::fs::metadata(&source_data_path)?.len();
                let header_len = u64::try_from(file_info.length).map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "negative TSMFile length: {}",
                        file_info.length
                    ))
                })?;
                let target_len = source_len.max(header_len);
                let file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&target_data_path)?;
                created.record(target_data_path);
                file.set_len(target_len)?;
            }
        }
    }

    header_file.write_all(&header_bytes)?;
    header_file.flush()?;
    created.defuse();
    invalidate_shared_tile_cache_for_table(table_path);
    Ok(())
}

static NEXT_STAGED_SAVE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// RAII staging area for a tiled manager's `.tsm` payload files and `table.fN`
/// header. Files are written to unique temp files inside `table_path` and
/// removed automatically on error; `publish` renames `.tsm` files first and
/// `table.fN` last, then invalidates the manager's shared tile cache.
pub(super) struct StagedManagerFiles<'a> {
    table_path: &'a Path,
    dm_seq_nr: u32,
    temp_paths: Vec<PathBuf>,
    staged_payloads: Vec<(PathBuf, PathBuf)>,
}

impl<'a> StagedManagerFiles<'a> {
    pub(super) fn new(table_path: &'a Path, dm_seq_nr: u32) -> Self {
        Self {
            table_path,
            dm_seq_nr,
            temp_paths: Vec::new(),
            staged_payloads: Vec::new(),
        }
    }

    pub(super) fn alloc_temp_path(&mut self, tag: &str) -> Result<PathBuf, StorageError> {
        let pid = std::process::id();
        for _ in 0..1024 {
            let id = NEXT_STAGED_SAVE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let candidate = self
                .table_path
                .join(format!(".table.f{}.{tag}.tmp.{pid}.{id}", self.dm_seq_nr));
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&candidate)
            {
                Ok(_) => {
                    self.temp_paths.push(candidate.clone());
                    return Ok(candidate);
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err.into()),
            }
        }
        Err(StorageError::FormatMismatch(format!(
            "cannot allocate unique temporary file in {}",
            self.table_path.display()
        )))
    }

    fn write_temp_bytes(&mut self, tag: &str, bytes: &[u8]) -> Result<PathBuf, StorageError> {
        let temp_path = self.alloc_temp_path(tag)?;
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&temp_path)?;
        file.write_all(bytes)?;
        file.flush()?;
        Ok(temp_path)
    }

    pub(super) fn stage_tsm_bytes(
        &mut self,
        file_seq_nr: u32,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        let temp_path = self.write_temp_bytes(&format!("tsm{file_seq_nr}"), bytes)?;
        let final_path = tsm_data_path(self.table_path, self.dm_seq_nr, file_seq_nr);
        self.staged_payloads.push((temp_path, final_path));
        Ok(())
    }

    pub(super) fn register_tsm_temp(&mut self, file_seq_nr: u32, temp_path: PathBuf) {
        let final_path = tsm_data_path(self.table_path, self.dm_seq_nr, file_seq_nr);
        self.staged_payloads.push((temp_path, final_path));
    }

    pub(super) fn publish(mut self, header_bytes: &[u8]) -> Result<(), StorageError> {
        let header_temp = self.write_temp_bytes("hdr", header_bytes)?;
        let header_final = self.table_path.join(format!("table.f{}", self.dm_seq_nr));
        let staged_payloads = std::mem::take(&mut self.staged_payloads);
        for (temp_path, final_path) in staged_payloads {
            std::fs::rename(&temp_path, &final_path)?;
            if let Some(pos) = self.temp_paths.iter().position(|p| p == &temp_path) {
                self.temp_paths.swap_remove(pos);
            }
        }
        std::fs::rename(&header_temp, &header_final)?;
        if let Some(pos) = self.temp_paths.iter().position(|p| p == &header_temp) {
            self.temp_paths.swap_remove(pos);
        }
        invalidate_shared_tile_cache_for_manager(self.table_path, self.dm_seq_nr);
        Ok(())
    }
}

impl Drop for StagedManagerFiles<'_> {
    fn drop(&mut self) {
        for path in self.temp_paths.drain(..) {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(super) fn try_zeroed_vec(len: usize, what: &str) -> Result<Vec<u8>, StorageError> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).map_err(|_| {
        StorageError::FormatMismatch(format!("cannot allocate {len} bytes for {what}"))
    })?;
    out.resize(len, 0);
    Ok(out)
}

pub(super) fn validate_default_tile_shape_i32(
    tile_shape: &[usize],
) -> Result<Vec<i32>, StorageError> {
    tile_shape
        .iter()
        .map(|&extent| {
            if extent == 0 {
                return Err(StorageError::FormatMismatch(format!(
                    "default tile shape {tile_shape:?} must have positive extents"
                )));
            }
            i32::try_from(extent).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "default tile extent {extent} exceeds casacore i32 limit"
                ))
            })
        })
        .collect()
}

pub(super) fn checked_nrdim_plus_one(nrdim: i32, col_name: &str) -> Result<u32, StorageError> {
    nrdim
        .checked_add(1)
        .and_then(|dim| u32::try_from(dim).ok())
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "tiled column '{col_name}' dimensionality {nrdim} overflows header nrdim"
            ))
        })
}

/// Assemble column-major per-column cube payloads into interleaved casacore
/// tile buckets, reusing a single scratch tile buffer across all tiles.
pub(super) fn assemble_cube_tiles(
    col_cube_data: &[Vec<u8>],
    col_data_types: &[CasacoreDataType],
    col_offsets: &[usize],
    bucket_size: usize,
    cube_shape: &[usize],
    tile_shape: &[usize],
) -> Result<(Vec<u8>, usize, usize), StorageError> {
    if cube_shape.len() != tile_shape.len() || tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "invalid tile shape {tile_shape:?} for cube shape {cube_shape:?}"
        )));
    }
    if col_cube_data.len() != col_data_types.len() || col_offsets.len() != col_data_types.len() {
        return Err(StorageError::FormatMismatch(
            "tile assembly column counts disagree".into(),
        ));
    }
    let tiles_per_dim: Vec<usize> = cube_shape
        .iter()
        .zip(tile_shape.iter())
        .map(|(&cs, &ts)| cs.div_ceil(ts))
        .collect();
    let nr_tiles = checked_storage_product(&tiles_per_dim, "tile count")?;
    let nrpixels = checked_storage_product(tile_shape, "tile pixels")?;
    let total_bytes = nr_tiles
        .checked_mul(bucket_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled payload byte size overflow".into()))?;
    let mut tsm_data = try_zeroed_vec(total_bytes, "tiled cube payload")?;
    if nr_tiles == 0 {
        return Ok((tsm_data, nr_tiles, nrpixels));
    }

    let mut max_unpacked = 0usize;
    let mut col_specs = Vec::with_capacity(col_data_types.len());
    for &dt in col_data_types {
        let elem_size = tile_element_size(dt);
        if elem_size == 0 {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported tiled column element type: {dt:?}"
            )));
        }
        let unpacked_bytes = nrpixels.checked_mul(elem_size).ok_or_else(|| {
            StorageError::FormatMismatch("unpacked tile scratch size overflow".into())
        })?;
        let stored_bytes = match dt {
            CasacoreDataType::TpBool => nrpixels.div_ceil(8),
            _ => unpacked_bytes,
        };
        max_unpacked = max_unpacked.max(unpacked_bytes);
        col_specs.push((dt, elem_size, unpacked_bytes, stored_bytes));
    }
    let mut tile_col = try_zeroed_vec(max_unpacked, "tile scratch buffer")?;
    let ndim = cube_shape.len();
    let mut cube_start = vec![0usize; ndim];
    let mut actual_extent = vec![0usize; ndim];

    for tile_idx in 0..nr_tiles {
        let tile_pos = linear_to_nd(tile_idx, &tiles_per_dim);
        for d in 0..ndim {
            cube_start[d] = tile_pos[d] * tile_shape[d];
            actual_extent[d] = std::cmp::min(tile_shape[d], cube_shape[d] - cube_start[d]);
        }
        let tile_base = tile_idx
            .checked_mul(bucket_size)
            .ok_or_else(|| StorageError::FormatMismatch("tile bucket offset overflow".into()))?;
        for (col_idx, &(dt, elem_size, unpacked_bytes, stored_bytes)) in
            col_specs.iter().enumerate()
        {
            let scratch = &mut tile_col[..unpacked_bytes];
            scratch.fill(0);
            copy_cube_to_tile(
                &col_cube_data[col_idx],
                cube_shape,
                scratch,
                tile_shape,
                &cube_start,
                &actual_extent,
                elem_size,
            );
            let dst_start = tile_base.checked_add(col_offsets[col_idx]).ok_or_else(|| {
                StorageError::FormatMismatch("tile column offset overflow".into())
            })?;
            let dst_end = dst_start
                .checked_add(stored_bytes)
                .ok_or_else(|| StorageError::FormatMismatch("tile column end overflow".into()))?;
            if dst_end > tsm_data.len() {
                return Err(StorageError::FormatMismatch(format!(
                    "tile slice {dst_start}..{dst_end} exceeds payload length {}",
                    tsm_data.len()
                )));
            }
            write_tile_storage(&mut tsm_data[dst_start..dst_end], dt, scratch, nrpixels);
        }
    }
    Ok((tsm_data, nr_tiles, nrpixels))
}

/// Clone an existing tiled storage manager's header and payload files to a new
/// data-manager sequence number.
///
/// This mirrors the storage-side part of casacore `TableCopy::cloneColumn*`
/// for the common single-column tiled MeasurementSet data-column case. The
/// caller is responsible for updating `table.dat` to bind the new column to
/// `target_dm_seq_nr`.
pub(crate) fn clone_tiled_manager_files(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    target_dm_name: &str,
) -> Result<(), StorageError> {
    clone_tiled_manager_impl(
        table_path,
        source_dm_seq_nr,
        target_dm_seq_nr,
        target_dm_name,
        TiledCloneMode::CopyPayload,
        "clone_tiled_manager_files",
    )
}

/// Clone an existing single-column tiled manager's header and create same-sized
/// sparse `.tsm` payload files without copying the source payload bytes.
///
/// Intended for full-column overwrites where the caller defers publishing the
/// new column in `table.dat` until every row has been written and deletes the
/// staged files on failure.
pub(crate) fn clone_tiled_manager_sparse(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    target_dm_name: &str,
) -> Result<(), StorageError> {
    clone_tiled_manager_impl(
        table_path,
        source_dm_seq_nr,
        target_dm_seq_nr,
        target_dm_name,
        TiledCloneMode::SparseZero,
        "clone_tiled_manager_sparse",
    )
}

mod sparse_write_bytes;

fn checked_storage_product(values: &[usize], what: &str) -> Result<usize, StorageError> {
    values.iter().try_fold(1usize, |product, &value| {
        product.checked_mul(value).ok_or_else(|| {
            StorageError::FormatMismatch(format!("{what} overflow while planning tiled storage"))
        })
    })
}

impl Drop for TiledFileIO {
    fn drop(&mut self) {
        // Best-effort flush on drop.
        let _ = self.flush();
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod read_safety_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod write_safety_tests;

#[cfg(test)]
mod clone_or_copy_tests {
    use super::*;

    #[test]
    fn clone_or_copy_handles_fresh_and_existing_destinations() {
        let dir = tempfile::tempdir().expect("tempdir");
        let src = dir.path().join("src.bin");
        let dst = dir.path().join("dst.bin");
        let payload = vec![0x5a_u8; 4096];
        std::fs::write(&src, &payload).expect("write src");

        clone_or_copy_file(&src, &dst).expect("fresh clone or copy");
        assert_eq!(std::fs::read(&dst).expect("read dst"), payload);

        let updated = vec![0xa5_u8; 4096];
        std::fs::write(&src, &updated).expect("rewrite src");
        clone_or_copy_file(&src, &dst).expect("overwrite existing dst");
        assert_eq!(std::fs::read(&dst).expect("read overwritten dst"), updated);
    }

    fn write_single_col_source_manager(dir: &Path, seq: u32, files: &[u32]) {
        let hdr = TiledStManHeader {
            big_endian: false,
            seq_nr: seq,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 2,
            files: files
                .iter()
                .map(|&fseq| {
                    Some(TsmFileInfo {
                        seq_nr: fseq,
                        length: 16,
                    })
                })
                .collect(),
            cubes: vec![TsmCubeInfo {
                values: RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 2],
                tile_shape: vec![2, 2],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        };
        let variant = TiledVariant::Column {
            default_tile_shape: vec![2, 2],
        };
        write_tiled_header(&dir.join(format!("table.f{seq}")), &variant, &hdr).expect("write hdr");
    }

    #[test]
    fn clone_tiled_manager_rejects_self_and_existing_targets_and_rolls_back_on_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_single_col_source_manager(dir.path(), 0, &[0]);
        let src_tsm = tsm_data_path(dir.path(), 0, 0);
        let original = vec![0x42u8; 16];
        std::fs::write(&src_tsm, &original).expect("write src tsm");

        // Self-clobber must error without truncating source TSM file.
        assert!(clone_tiled_manager_files(dir.path(), 0, 0, "COPY").is_err());
        assert!(clone_tiled_manager_sparse(dir.path(), 0, 0, "SPARSE").is_err());
        assert_eq!(std::fs::read(&src_tsm).expect("src intact"), original);

        // Existing target header must not be clobbered or deleted on failure.
        let existing_hdr = dir.path().join("table.f1");
        std::fs::write(&existing_hdr, b"keep-me").expect("write existing hdr");
        assert!(clone_tiled_manager_files(dir.path(), 0, 1, "COPY").is_err());
        assert!(clone_tiled_manager_sparse(dir.path(), 0, 1, "SPARSE").is_err());
        assert_eq!(std::fs::read(&existing_hdr).expect("hdr kept"), b"keep-me");
        assert!(!tsm_data_path(dir.path(), 1, 0).exists());

        // Existing target TSM file must not be clobbered or deleted on failure.
        let existing_tsm = tsm_data_path(dir.path(), 2, 0);
        std::fs::write(&existing_tsm, b"keep-tsm").expect("write existing tsm");
        assert!(clone_tiled_manager_files(dir.path(), 0, 2, "COPY").is_err());
        assert!(clone_tiled_manager_sparse(dir.path(), 0, 2, "SPARSE").is_err());
        assert_eq!(std::fs::read(&existing_tsm).expect("tsm kept"), b"keep-tsm");
        assert!(!dir.path().join("table.f2").exists());

        // Mid-copy error (second source TSM missing) must roll back header and first copied TSM.
        write_single_col_source_manager(dir.path(), 3, &[0, 1]);
        std::fs::write(tsm_data_path(dir.path(), 3, 0), &original).expect("write tsm0");
        assert!(clone_tiled_manager_files(dir.path(), 3, 4, "COPY").is_err());
        assert!(!dir.path().join("table.f4").exists());
        assert!(!tsm_data_path(dir.path(), 4, 0).exists());
        assert!(clone_tiled_manager_sparse(dir.path(), 3, 4, "SPARSE").is_err());
        assert!(!dir.path().join("table.f4").exists());
        assert!(!tsm_data_path(dir.path(), 4, 0).exists());
    }
}

#[cfg(test)]
mod save_columns_tests {
    use super::save_columns::{
        Hypercolumn, save_single_column_tiled_column_stman, save_tiled_cell_stman,
        save_tiled_column_stman, save_tiled_shape_stman,
    };
    use super::*;
    use ndarray::ArrayD;

    fn col_desc(
        name: &str,
        dm: &str,
        pt: PrimitiveType,
        nrdim: i32,
        shape: Vec<i32>,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.into(),
            comment: String::new(),
            data_manager_type: dm.into(),
            data_manager_group: name.into(),
            data_type: CasacoreDataType::from_primitive_type(pt, false),
            option: 0,
            nrdim,
            shape,
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(pt),
        }
    }

    fn f32_arr(shape: &[usize], vals: Vec<f32>) -> Value {
        Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(shape).f(), vals).unwrap(),
        ))
    }

    fn i32_arr(shape: &[usize], vals: Vec<i32>) -> Value {
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(shape).f(), vals).unwrap(),
        ))
    }

    #[test]
    fn save_empty_and_zero_tile_shape_validations_leave_no_files_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let good = col_desc("DATA", "TiledShapeStMan", PrimitiveType::Float32, 2, vec![]);
        let str_col = col_desc("STR", "TiledShapeStMan", PrimitiveType::String, 1, vec![]);
        let over = col_desc(
            "DATA",
            "TiledShapeStMan",
            PrimitiveType::Float32,
            i32::MAX,
            vec![],
        );

        for res in [
            save_empty_tiled_shape_column(dir.path(), 0, &good, 2, false, Some(&[2, 0, 1]), "DATA"),
            save_empty_tiled_shape_column(
                dir.path(),
                0,
                &good,
                2,
                false,
                Some(&[2, (i32::MAX as usize) + 1, 1]),
                "DATA",
            ),
            save_empty_tiled_shape_column(dir.path(), 0, &str_col, 2, false, None, "STR"),
            save_empty_tiled_shape_column(dir.path(), 0, &over, 2, false, None, "DATA"),
        ] {
            assert!(res.is_err());
        }
        assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    }

    #[test]
    fn tiled_writers_reject_bad_types_transposes_and_errors_atomically_without_leaks() {
        let dir = tempfile::tempdir().unwrap();
        let hyper = Hypercolumn {
            name: "GRP",
            private_keywords: &RecordValue::default(),
        };
        let hdr_path = dir.path().join("table.f0");
        let tsm0_path = tsm_data_path(dir.path(), 0, 0);
        std::fs::write(&hdr_path, b"existing-header").unwrap();
        std::fs::write(&tsm0_path, b"existing-tsm0").unwrap();

        let neg = col_desc(
            "A",
            "TiledColumnStMan",
            PrimitiveType::Float32,
            2,
            vec![-2, 3],
        );
        assert!(
            save_single_column_tiled_column_stman(dir.path(), 0, &neg, &[], false, None, "A")
                .is_err()
        );

        let col_a = col_desc(
            "A",
            "TiledColumnStMan",
            PrimitiveType::Float32,
            2,
            vec![2, 3],
        );
        let col_b = col_desc(
            "B",
            "TiledColumnStMan",
            PrimitiveType::Float32,
            2,
            vec![2, 3],
        );
        let wrong_dt = i32_arr(&[2, 3], vec![1, 2, 3, 4, 5, 6]);
        let transposed = f32_arr(&[3, 2], vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        for bad in [&wrong_dt, &transposed] {
            assert!(
                save_single_column_tiled_column_stman(
                    dir.path(),
                    0,
                    &col_a,
                    &[Some(bad)],
                    false,
                    None,
                    "A",
                )
                .is_err()
            );
        }
        let bad_col_row = RecordValue::new(vec![
            RecordField::new("A", f32_arr(&[2, 3], vec![1.0; 6])),
            RecordField::new("B", transposed.clone()),
        ]);
        assert!(
            save_tiled_column_stman(
                dir.path(),
                0,
                &[col_a, col_b],
                &[bad_col_row],
                false,
                None,
                hyper,
            )
            .is_err()
        );

        let s_a = col_desc("A", "TiledShapeStMan", PrimitiveType::Float32, 2, vec![]);
        let s_b = col_desc("B", "TiledShapeStMan", PrimitiveType::Float32, 2, vec![]);
        let row0_ok = RecordValue::new(vec![
            RecordField::new("A", f32_arr(&[2, 3], vec![1.0; 6])),
            RecordField::new("B", f32_arr(&[2, 3], vec![2.0; 6])),
        ]);
        let row1_bad_dt = RecordValue::new(vec![
            RecordField::new("A", f32_arr(&[3, 2], vec![3.0; 6])),
            RecordField::new("B", wrong_dt),
        ]);
        assert!(
            save_tiled_shape_stman(
                dir.path(),
                0,
                &[s_a, s_b],
                &[row0_ok, row1_bad_dt],
                false,
                None,
                hyper,
            )
            .is_err()
        );

        let c_a = col_desc("A", "TiledCellStMan", PrimitiveType::Float32, 2, vec![]);
        let c_b = col_desc("B", "TiledCellStMan", PrimitiveType::Float32, 2, vec![]);
        for bad_b in [Value::Scalar(ScalarValue::Float32(1.0)), transposed] {
            let row = RecordValue::new(vec![
                RecordField::new("A", f32_arr(&[2, 3], vec![1.0; 6])),
                RecordField::new("B", bad_b),
            ]);
            assert!(
                save_tiled_cell_stman(
                    dir.path(),
                    0,
                    &[c_a.clone(), c_b.clone()],
                    &[row],
                    false,
                    None,
                    hyper,
                )
                .is_err()
            );
        }

        assert_eq!(std::fs::read(&hdr_path).unwrap(), b"existing-header");
        assert_eq!(std::fs::read(&tsm0_path).unwrap(), b"existing-tsm0");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn multi_column_tiled_shape_and_cell_preserve_undefined_and_secondary_only_rows() {
        let dir = tempfile::tempdir().unwrap();
        let hyper = Hypercolumn {
            name: "GRP",
            private_keywords: &RecordValue::default(),
        };
        let rows = vec![
            RecordValue::default(),
            RecordValue::new(vec![RecordField::new(
                "B",
                f32_arr(&[2, 2], vec![10.0, 20.0, 30.0, 40.0]),
            )]),
            RecordValue::new(vec![
                RecordField::new("A", f32_arr(&[2, 2], vec![1.0, 2.0, 3.0, 4.0])),
                RecordField::new("B", f32_arr(&[2, 2], vec![5.0, 6.0, 7.0, 8.0])),
            ]),
        ];
        let s_a = col_desc("A", "TiledShapeStMan", PrimitiveType::Float32, 2, vec![]);
        let s_b = col_desc("B", "TiledShapeStMan", PrimitiveType::Float32, 2, vec![]);
        save_tiled_shape_stman(dir.path(), 0, &[s_a, s_b], &rows, false, None, hyper)
            .expect("multi-column TiledShapeStMan with undefined & secondary-only rows");
        let (variant, header) = read_tiled_header(&dir.path().join("table.f0")).unwrap();
        assert!(matches!(
            variant,
            TiledVariant::Shape { nr_used_row_map: 2, ref row_map, ref cube_map, .. }
                if row_map == &[0, 2] && cube_map == &[0, 1]
        ));
        assert_eq!(header.cubes.len(), 2);
        assert_eq!(header.cubes[1].cube_shape, vec![2, 2, 2]);

        let c_a = col_desc("A", "TiledCellStMan", PrimitiveType::Float32, 2, vec![]);
        let c_b = col_desc("B", "TiledCellStMan", PrimitiveType::Float32, 2, vec![]);
        save_tiled_cell_stman(dir.path(), 1, &[c_a, c_b], &rows, false, None, hyper)
            .expect("multi-column TiledCellStMan with undefined & secondary-only rows");
        let (_, cell_hdr) = read_tiled_header(&dir.path().join("table.f1")).unwrap();
        assert_eq!(cell_hdr.cubes.len(), 3);
        assert!(cell_hdr.cubes[0].cube_shape.is_empty());
        assert_eq!(cell_hdr.cubes[1].cube_shape, vec![2, 2]);
        assert_eq!(cell_hdr.cubes[2].cube_shape, vec![2, 2]);
    }
}
