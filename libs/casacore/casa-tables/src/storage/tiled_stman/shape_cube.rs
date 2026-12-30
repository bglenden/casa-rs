// SPDX-License-Identifier: LGPL-3.0-or-later
//! One hypercube of a streamed `TiledShapeStMan` column, written a row at a
//! time.
//!
//! A row fills its slot in every tile across the cell, in the band of tiles
//! that holds it along the row axis. Tiles are numbered with the row axis
//! slowest, so a band is contiguous in the cube's file. A cube whose band
//! fits the writer's budget assembles each band in memory and writes it with
//! one call when its last row arrives. Otherwise each tile row is written in
//! place as it is pushed, a Bool tile row by reading back the bytes it
//! shares with its neighbours. The cubes of a column share one tile-row
//! scratch, held by the column's writer ([`ShapeCubeWorkingSet`]).

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;
use std::time::Instant;

use super::{
    DirectShapeCubePayload, StreamedPrimitiveTilePlan, StreamedTiledShapeCubeLayout,
    StreamedTiledShapeValueType, StreamingTiledShapeWriter, checked_tile_layout, copy_cube_to_tile,
    linear_to_nd,
};
use crate::storage::StorageError;
use crate::storage::canonical::write_bool_bits_from_bytes;

struct ShapeBandJob {
    row_tile_index: usize,
    band: Vec<u8>,
    clear: bool,
}

/// Background writer that overlaps `seek + write_all + band.fill(0)` with the
/// caller filling the second band buffer.
struct ShapeBandWriter {
    filled: Option<SyncSender<ShapeBandJob>>,
    returned: Receiver<Vec<u8>>,
    thread: Option<JoinHandle<Result<(File, f64), StorageError>>>,
}

impl std::fmt::Debug for ShapeBandWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShapeBandWriter")
            .field("active", &self.thread.is_some())
            .finish()
    }
}

impl ShapeBandWriter {
    fn start(file: File, spare: Vec<u8>) -> Result<Self, StorageError> {
        let (filled, jobs) = mpsc::sync_channel::<ShapeBandJob>(1);
        let (returns, returned) = mpsc::sync_channel::<Vec<u8>>(2);
        returns
            .send(spare)
            .expect("the receiver is held, and the channel has room");
        let thread = std::thread::Builder::new()
            .name("tiled-shape-band-writer".to_string())
            .spawn(move || write_shape_bands(file, &jobs, &returns))?;
        Ok(Self {
            filled: Some(filled),
            returned,
            thread: Some(thread),
        })
    }

    fn swap(&mut self, job: ShapeBandJob) -> Result<Vec<u8>, StorageError> {
        let Some(filled) = self.filled.as_ref() else {
            return Err(StorageError::FormatMismatch(
                "shape band writer already finished or failed".into(),
            ));
        };
        let sent = filled.send(job);
        match sent.ok().and_then(|()| self.returned.recv().ok()) {
            Some(band) => Ok(band),
            None => Err(self.join().err().unwrap_or_else(|| {
                StorageError::FormatMismatch(
                    "the shape band writer stopped without an error".into(),
                )
            })),
        }
    }

    fn finish(mut self) -> Result<(File, f64), StorageError> {
        self.join()
    }

    fn join(&mut self) -> Result<(File, f64), StorageError> {
        self.filled = None;
        let Some(thread) = self.thread.take() else {
            return Err(StorageError::FormatMismatch(
                "the shape band writer was already joined".into(),
            ));
        };
        thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }
}

impl Drop for ShapeBandWriter {
    fn drop(&mut self) {
        self.filled = None;
        if let Some(thread) = self.thread.take() {
            let result = thread.join();
            if let Err(panic) = result
                && !std::thread::panicking()
            {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

fn write_shape_bands(
    mut file: File,
    jobs: &Receiver<ShapeBandJob>,
    returns: &SyncSender<Vec<u8>>,
) -> Result<(File, f64), StorageError> {
    let mut write_seconds = 0.0;
    for mut job in jobs {
        let started = Instant::now();
        file.seek(SeekFrom::Start(
            (job.row_tile_index * job.band.len()) as u64,
        ))?;
        file.write_all(&job.band)?;
        if job.clear {
            job.band.fill(0);
        }
        write_seconds += started.elapsed().as_secs_f64();
        let _ = returns.send(job.band);
    }
    Ok((file, write_seconds))
}

#[derive(Debug)]
pub(super) struct DirectShapeCubeWriter {
    pub(super) temp_data_path: PathBuf,
    file: Option<File>,
    band_writer: Option<ShapeBandWriter>,
    pub(super) cell_shape: Vec<usize>,
    pub(super) row_count: usize,
    pub(super) rows_written: usize,
    pub(super) tile_shape: Vec<usize>,
    tile_plans: Vec<StreamedPrimitiveTilePlan>,
    pub(super) non_row_tile_count: usize,
    pub(super) rows_per_tile: usize,
    tile_cell_nelem: usize,
    pub(super) bucket_size: usize,
    /// Every tile of the band being assembled; empty when the cube writes
    /// each tile row in place.
    band: Vec<u8>,
}

/// The bytes a cube works in while it writes a row.
///
/// The encoded row and a Bool tile row's packed bytes live only while the
/// row is written; the tile row is the writer's scratch, shared by every
/// cube and sized for the largest. A column holds, at once, its largest
/// encoded row, its largest tile row and its largest packed Bool tile row,
/// which may come from different cubes ([`Self::max`], [`Self::bytes`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ShapeCubeWorkingSet {
    /// One row's cell, encoded.
    pub(super) row_bytes: usize,
    /// One tile row of the cell.
    pub(super) tile_row_bytes: usize,
    /// One Bool tile row's packed bits and the byte they may share.
    pub(super) packed_bool_bytes: usize,
}

impl ShapeCubeWorkingSet {
    /// The larger of each part of `self` and `other`.
    pub(super) fn max(self, other: Self) -> Self {
        Self {
            row_bytes: self.row_bytes.max(other.row_bytes),
            tile_row_bytes: self.tile_row_bytes.max(other.tile_row_bytes),
            packed_bool_bytes: self.packed_bool_bytes.max(other.packed_bool_bytes),
        }
    }

    /// Every part, held at once.
    pub(super) fn bytes(self) -> Option<usize> {
        self.row_bytes
            .checked_add(self.tile_row_bytes)?
            .checked_add(self.packed_bool_bytes)
    }
}

/// What a cube of one layout is: the bytes it works in per row, its tiles
/// along each axis of the cube (the row axis last), and one tile's bytes.
struct Geometry {
    working_set: ShapeCubeWorkingSet,
    tiles_per_dim: Vec<usize>,
    tile_cell_nelem: usize,
    bucket_size: usize,
}

impl Geometry {
    /// The geometry of a cube of `layout`, which it checks: rows, cell
    /// extents and a tile of the cell's rank and the row axis, none empty.
    fn of(
        layout: &StreamedTiledShapeCubeLayout,
        value_type: StreamedTiledShapeValueType,
    ) -> Result<Self, StorageError> {
        if layout.row_count == 0 {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape layout {:?} has no rows",
                layout.cell_shape
            )));
        }
        if layout.cell_shape.is_empty() || layout.cell_shape.contains(&0) {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape cell dimensions must be positive: {:?}",
                layout.cell_shape
            )));
        }
        if layout.tile_shape.len() != layout.cell_shape.len() + 1 || layout.tile_shape.contains(&0)
        {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape tile rank must be cell rank + row axis; cell={:?} tile={:?}",
                layout.cell_shape, layout.tile_shape
            )));
        }
        let elem_size = value_type.elem_size();
        let overflow = |what: &str| {
            StorageError::FormatMismatch(format!("streamed TiledShape {what} overflows usize"))
        };
        let product = |extents: &[usize], what: &str| {
            extents
                .iter()
                .try_fold(1usize, |acc, &dim| acc.checked_mul(dim))
                .ok_or_else(|| overflow(what))
        };
        let cell_rank = layout.cell_shape.len();
        let cell_nelem = product(&layout.cell_shape, "cell size")?;
        let tile_cell_nelem = product(&layout.tile_shape[..cell_rank], "tile size")?;
        let row_bytes = cell_nelem
            .checked_mul(elem_size)
            .ok_or_else(|| overflow("row byte size"))?;
        let tile_row_bytes = tile_cell_nelem
            .checked_mul(elem_size)
            .ok_or_else(|| overflow("tile-row size"))?;
        let packed_bool_bytes = if value_type == StreamedTiledShapeValueType::Bool {
            tile_cell_nelem.div_ceil(8) + 1
        } else {
            0
        };
        let working_set = ShapeCubeWorkingSet {
            row_bytes,
            tile_row_bytes,
            packed_bool_bytes,
        };
        working_set.bytes().ok_or_else(|| overflow("working set"))?;
        let mut cube_shape = layout.cell_shape.clone();
        cube_shape.push(layout.row_count);
        let tiles_per_dim: Vec<usize> = cube_shape
            .iter()
            .zip(layout.tile_shape.iter())
            .map(|(&cube, &tile)| cube.div_ceil(tile))
            .collect();
        product(&tiles_per_dim, "tile count")?;
        product(&layout.tile_shape, "tile elements")?;
        let (bucket_size, _) =
            checked_tile_layout(&[value_type.casacore_type()], &layout.tile_shape)?;
        let non_row_tile_count = product(&tiles_per_dim[..cell_rank], "band tile count")?;
        non_row_tile_count
            .checked_mul(bucket_size)
            .ok_or_else(|| overflow("band byte size"))?;
        Ok(Self {
            working_set,
            tiles_per_dim,
            tile_cell_nelem,
            bucket_size,
        })
    }

    /// Tiles across the cell: one band's.
    fn non_row_tile_count(&self) -> usize {
        self.tiles_per_dim[..self.tiles_per_dim.len() - 1]
            .iter()
            .product()
    }
}

/// The row map of `runs` runs of rows: an entry of three `u32`s for each
/// run of consecutive rows in one cube.
fn row_map_bytes(runs: usize) -> usize {
    runs.saturating_mul(3 * size_of::<u32>())
}

/// The budget from which a column writer of `rows` rows, working in
/// `working` bytes, assembles its cubes' bands (`bands` bytes) in memory:
/// both, beside the largest row map the rows can need.
pub(super) fn buffered_bytes(working: usize, bands: usize, rows: usize) -> usize {
    working
        .saturating_add(bands)
        .saturating_add(row_map_bytes(rows))
}

impl StreamingTiledShapeWriter {
    /// Heap for the retained cube layouts, address plans and file paths,
    /// in addition to the row buffers and maps counted by [`Self::resident_bytes`].
    /// `path_bytes` bounds the length of a temporary cube's full path.
    pub fn layout_workspace_bytes(
        value_type: StreamedTiledShapeValueType,
        layouts: &[StreamedTiledShapeCubeLayout],
        path_bytes: usize,
    ) -> Result<usize, StorageError> {
        const SHAPE_LOOKUP_BYTES: usize = 3 * (size_of::<(Vec<usize>, usize)>() + 1);
        let mut bytes = 16usize;
        for layout in layouts {
            let geometry = Geometry::of(layout, value_type)?;
            let rank = layout.cell_shape.len();
            let tile_plan = size_of::<StreamedPrimitiveTilePlan>() + 2 * rank * size_of::<usize>();
            // Finishing allocates the output descriptors while the input cube
            // vector still owns its slots. The paths and extents move with them.
            let cube = size_of::<DirectShapeCubeWriter>()
                + size_of::<DirectShapeCubePayload>()
                + 2 * size_of::<StreamedTiledShapeCubeLayout>()
                + SHAPE_LOOKUP_BYTES
                + (5 * rank + 3) * size_of::<usize>()
                + size_of::<u32>();
            bytes = bytes
                .saturating_add(cube)
                .saturating_add(path_bytes)
                .saturating_add(geometry.non_row_tile_count().saturating_mul(tile_plan));
        }
        Ok(bytes)
    }

    /// The bytes a writer of `value_type` cells in `layouts` works in: the
    /// least budget it writes its rows in, when they come as at most `runs`
    /// runs of consecutive rows of one cell shape (undefined rows one more
    /// shape), which is its largest encoded row, tile row and packed Bool
    /// tile row beside the row map of `runs` entries; and the budget from
    /// which it assembles its bands in memory ([`buffered_bytes`]), which it
    /// then holds.
    ///
    /// # Errors
    ///
    /// A layout the writer refuses, or sizes that overflow.
    pub fn resident_bytes(
        value_type: StreamedTiledShapeValueType,
        layouts: &[StreamedTiledShapeCubeLayout],
        runs: usize,
    ) -> Result<(usize, usize), StorageError> {
        let mut working_set = ShapeCubeWorkingSet::default();
        let (mut bands, mut rows) = (0usize, 0usize);
        for layout in layouts {
            let geometry = Geometry::of(layout, value_type)?;
            working_set = working_set.max(geometry.working_set);
            let band_bytes = geometry
                .non_row_tile_count()
                .checked_mul(geometry.bucket_size)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "streamed TiledShape band byte size overflows usize".into(),
                    )
                })?;
            bands = bands.saturating_add(band_bytes);
            rows = rows.saturating_add(layout.row_count);
        }
        let working = working_set.bytes().ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape working set overflows usize".into())
        })?;
        Ok((
            working.saturating_add(row_map_bytes(runs.min(rows))),
            buffered_bytes(working, bands, rows),
        ))
    }
}

impl DirectShapeCubeWriter {
    /// Create the cube's file at `temp_data_path`, sized for every planned
    /// row, and return the writer with the bytes it works in per row.
    pub(super) fn create(
        temp_data_path: PathBuf,
        layout: StreamedTiledShapeCubeLayout,
        value_type: StreamedTiledShapeValueType,
    ) -> Result<(Self, ShapeCubeWorkingSet), StorageError> {
        let Geometry {
            working_set,
            tiles_per_dim,
            tile_cell_nelem,
            bucket_size,
        } = Geometry::of(&layout, value_type)?;
        let cell_rank = layout.cell_shape.len();
        let cell_tiles_per_dim = &tiles_per_dim[..cell_rank];
        let non_row_tile_count = cell_tiles_per_dim.iter().product::<usize>();
        let tile_plans = (0..non_row_tile_count)
            .map(|tile_index| {
                let tile_pos = linear_to_nd(tile_index, cell_tiles_per_dim);
                let cell_start: Vec<usize> = tile_pos
                    .iter()
                    .enumerate()
                    .map(|(axis, &pos)| pos * layout.tile_shape[axis])
                    .collect();
                let actual_extent: Vec<usize> = cell_start
                    .iter()
                    .enumerate()
                    .map(|(axis, &start)| {
                        std::cmp::min(layout.tile_shape[axis], layout.cell_shape[axis] - start)
                    })
                    .collect();
                StreamedPrimitiveTilePlan {
                    cell_start,
                    actual_extent,
                }
            })
            .collect();
        let file_bytes = tiles_per_dim
            .iter()
            .product::<usize>()
            .checked_mul(bucket_size)
            .ok_or_else(|| {
                StorageError::FormatMismatch("streamed TiledShape file size overflows usize".into())
            })?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&temp_data_path)?;
        if let Err(err) = file.set_len(file_bytes as u64) {
            drop(file);
            let _ = std::fs::remove_file(&temp_data_path);
            return Err(err.into());
        }
        let rows_per_tile = *layout.tile_shape.last().expect("validated tile row axis");
        let cube = Self {
            temp_data_path,
            file: Some(file),
            band_writer: None,
            cell_shape: layout.cell_shape,
            row_count: layout.row_count,
            rows_written: 0,
            tile_shape: layout.tile_shape,
            tile_plans,
            non_row_tile_count,
            rows_per_tile,
            tile_cell_nelem,
            bucket_size,
            band: Vec::new(),
        };
        Ok((cube, working_set))
    }

    /// Bytes of one band: every tile across the cell, one tile along the row
    /// axis.
    pub(super) fn band_bytes(&self) -> usize {
        self.non_row_tile_count * self.bucket_size
    }

    /// Whether this cube writes more than one band of tiles.
    pub(super) fn is_multi_band(&self) -> bool {
        self.row_count > self.rows_per_tile && self.band_bytes() > 0
    }

    /// Estimated total payload bytes for prioritizing double-buffering under tight budgets.
    pub(super) fn planned_bytes(&self) -> usize {
        self.row_count
            .div_ceil(self.rows_per_tile)
            .saturating_mul(self.band_bytes())
    }

    /// Assemble each band in memory from now on.
    pub(super) fn buffer_bands(&mut self) {
        self.band = vec![0; self.band_bytes()];
    }

    /// Enable overlapped background band writing using one spare band buffer.
    pub(super) fn enable_double_buffer(&mut self) -> Result<bool, StorageError> {
        if self.band.is_empty() || !self.is_multi_band() || self.band_writer.is_some() {
            return Ok(false);
        }
        let Some(file) = self.file.take() else {
            return Err(StorageError::FormatMismatch(
                "cube file unavailable for double-buffered band writer".into(),
            ));
        };
        let spare = vec![0; self.band.len()];
        self.band_writer = Some(ShapeBandWriter::start(file, spare)?);
        Ok(true)
    }

    /// Stop any background writer, close the cube file, and remove its temp file.
    pub(super) fn discard(mut self) -> Result<(), StorageError> {
        drop(self.band_writer.take());
        drop(self.file.take());
        std::fs::remove_file(&self.temp_data_path)?;
        Ok(())
    }

    /// Write the next row's cell, `encoded` in the cube's cell order, one
    /// tile row at a time through `tile_row`, the column's scratch of at
    /// least this cube's tile-row bytes.
    pub(super) fn write_row(
        &mut self,
        value_type: StreamedTiledShapeValueType,
        encoded: &[u8],
        tile_row: &mut [u8],
    ) -> Result<(), StorageError> {
        let elem_size = value_type.elem_size();
        let cell_rank = self.cell_shape.len();
        let row_tile_index = self.rows_written / self.rows_per_tile;
        let row_in_tile = self.rows_written % self.rows_per_tile;
        let tile_row_bytes = self.tile_cell_nelem * elem_size;
        let tile_row = &mut tile_row[..tile_row_bytes];
        for (cell_tile_index, plan) in self.tile_plans.iter().enumerate() {
            tile_row.fill(0);
            copy_cube_to_tile(
                encoded,
                &self.cell_shape,
                tile_row,
                &self.tile_shape[..cell_rank],
                &plan.cell_start,
                &plan.actual_extent,
                elem_size,
            );
            let band_offset = cell_tile_index * self.bucket_size;
            let bucket_start = row_tile_index * self.band_bytes() + band_offset;
            if value_type == StreamedTiledShapeValueType::Bool {
                let bit_offset = row_in_tile * self.tile_cell_nelem;
                let byte_offset = bit_offset / 8;
                let bit_in_byte = bit_offset % 8;
                let byte_count = (bit_in_byte + self.tile_cell_nelem).div_ceil(8);
                if self.band.is_empty() {
                    let mut packed = vec![0u8; byte_count];
                    let file = self.file.as_mut().ok_or_else(|| {
                        StorageError::FormatMismatch("in-place cube file already closed".into())
                    })?;
                    file.seek(SeekFrom::Start((bucket_start + byte_offset) as u64))?;
                    file.read_exact(&mut packed)?;
                    write_bool_bits_from_bytes(&mut packed, bit_in_byte, tile_row);
                    file.seek(SeekFrom::Start((bucket_start + byte_offset) as u64))?;
                    file.write_all(&packed)?;
                } else {
                    let start = band_offset + byte_offset;
                    write_bool_bits_from_bytes(
                        &mut self.band[start..start + byte_count],
                        bit_in_byte,
                        tile_row,
                    );
                }
            } else {
                let row_offset = row_in_tile * tile_row_bytes;
                if self.band.is_empty() {
                    let file = self.file.as_mut().ok_or_else(|| {
                        StorageError::FormatMismatch("in-place cube file already closed".into())
                    })?;
                    file.seek(SeekFrom::Start((bucket_start + row_offset) as u64))?;
                    file.write_all(tile_row)?;
                } else {
                    let start = band_offset + row_offset;
                    self.band[start..start + tile_row_bytes].copy_from_slice(tile_row);
                }
            }
        }
        self.rows_written += 1;
        if !self.band.is_empty() && self.rows_written.is_multiple_of(self.rows_per_tile) {
            self.write_band(row_tile_index)?;
        }
        Ok(())
    }

    /// Write `row_count` consecutive rows packed as `[row][cell...]` in the cube's cell order.
    pub(super) fn write_rows(
        &mut self,
        value_type: StreamedTiledShapeValueType,
        row_count: usize,
        encoded: &[u8],
        tile_row: &mut [u8],
    ) -> Result<(), StorageError> {
        if row_count == 0 {
            return Ok(());
        }
        let elem_size = value_type.elem_size();
        let row_bytes = encoded.len() / row_count;
        if !self.band.is_empty()
            && value_type != StreamedTiledShapeValueType::Bool
            && self.tile_plans.len() == 1
            && self.tile_plans[0].actual_extent == self.tile_shape[..self.cell_shape.len()]
        {
            let mut row_idx = 0usize;
            while row_idx < row_count {
                let row_tile_index = self.rows_written / self.rows_per_tile;
                let row_in_tile = self.rows_written % self.rows_per_tile;
                let chunk = (row_count - row_idx).min(self.rows_per_tile - row_in_tile);
                let dst_start = row_in_tile * row_bytes;
                let src_start = row_idx * row_bytes;
                self.band[dst_start..dst_start + chunk * row_bytes]
                    .copy_from_slice(&encoded[src_start..src_start + chunk * row_bytes]);
                self.rows_written += chunk;
                row_idx += chunk;
                if self.rows_written.is_multiple_of(self.rows_per_tile) {
                    self.write_band(row_tile_index)?;
                }
            }
            return Ok(());
        }
        if !self.band.is_empty()
            && self.cell_shape.len() == 2
            && self.cell_shape[0] == self.tile_shape[0]
            && self
                .tile_plans
                .iter()
                .all(|plan| plan.cell_start[0] == 0 && plan.actual_extent[0] == self.cell_shape[0])
        {
            self.write_rows_2d_full_corr(value_type, elem_size, row_bytes, encoded)?;
            return Ok(());
        }
        for row_slice in encoded.chunks_exact(row_bytes) {
            self.write_row(value_type, row_slice, tile_row)?;
        }
        Ok(())
    }

    fn write_rows_2d_full_corr(
        &mut self,
        value_type: StreamedTiledShapeValueType,
        elem_size: usize,
        row_bytes: usize,
        encoded: &[u8],
    ) -> Result<(), StorageError> {
        let corr = self.cell_shape[0];
        let tile_row_bytes = self.tile_cell_nelem * elem_size;
        for row_slice in encoded.chunks_exact(row_bytes) {
            let row_tile_index = self.rows_written / self.rows_per_tile;
            let row_in_tile = self.rows_written % self.rows_per_tile;
            for (cell_tile_index, plan) in self.tile_plans.iter().enumerate() {
                let src_start = plan.cell_start[1] * corr * elem_size;
                let src_len = plan.actual_extent[1] * corr * elem_size;
                let band_offset = cell_tile_index * self.bucket_size;
                if value_type == StreamedTiledShapeValueType::Bool {
                    let bit_offset = row_in_tile * self.tile_cell_nelem;
                    let byte_offset = bit_offset / 8;
                    let bit_in_byte = bit_offset % 8;
                    let byte_count = (bit_in_byte + src_len).div_ceil(8);
                    let start = band_offset + byte_offset;
                    write_bool_bits_from_bytes(
                        &mut self.band[start..start + byte_count],
                        bit_in_byte,
                        &row_slice[src_start..src_start + src_len],
                    );
                } else {
                    let start = band_offset + row_in_tile * tile_row_bytes;
                    self.band[start..start + src_len]
                        .copy_from_slice(&row_slice[src_start..src_start + src_len]);
                }
            }
            self.rows_written += 1;
            if self.rows_written.is_multiple_of(self.rows_per_tile) {
                self.write_band(row_tile_index)?;
            }
        }
        Ok(())
    }

    /// Flush the final partial band (if any), stop any background writer, and
    /// return the cube's file handle.
    pub(super) fn finish_file(&mut self) -> Result<File, StorageError> {
        if !self.band.is_empty() && !self.rows_written.is_multiple_of(self.rows_per_tile) {
            self.write_band_with_clear(self.rows_written / self.rows_per_tile, false)?;
        }
        if let Some(writer) = self.band_writer.take() {
            let (file, _async_write_seconds) = writer.finish()?;
            Ok(file)
        } else {
            self.file.take().ok_or_else(|| {
                StorageError::FormatMismatch("cube file already closed before finish".into())
            })
        }
    }

    fn write_band(&mut self, row_tile_index: usize) -> Result<(), StorageError> {
        let clear = self.rows_written < self.row_count;
        self.write_band_with_clear(row_tile_index, clear)
    }

    fn write_band_with_clear(
        &mut self,
        row_tile_index: usize,
        clear: bool,
    ) -> Result<(), StorageError> {
        if let Some(writer) = self.band_writer.as_mut() {
            let band = std::mem::take(&mut self.band);
            self.band = writer.swap(ShapeBandJob {
                row_tile_index,
                band,
                clear,
            })?;
            return Ok(());
        }
        let file = self.file.as_mut().ok_or_else(|| {
            StorageError::FormatMismatch("single-buffered cube file already closed".into())
        })?;
        file.seek(SeekFrom::Start((row_tile_index * self.band.len()) as u64))?;
        file.write_all(&self.band)?;
        if clear {
            self.band.fill(0);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use num_complex::Complex32;

    use super::super::{StreamedTiledShapeColumn, StreamingTiledShapeWriter};
    use super::*;

    #[test]
    fn copy_partial_channels_of_a_category_plane() {
        let cell: Vec<u8> = (0..30).collect();
        let mut tile = [0xff; 6];
        copy_cube_to_tile(
            &cell,
            &[2, 5, 3],
            &mut tile,
            &[2, 3, 1],
            &[0, 3, 1],
            &[2, 2, 1],
            1,
        );
        assert_eq!(tile, [16, 17, 18, 19, 0xff, 0xff]);
    }

    /// Two shapes, each tiled in two tiles across the cell; the first ends
    /// inside a band, and undefined rows fall between them.
    fn layouts() -> Vec<StreamedTiledShapeCubeLayout> {
        vec![
            StreamedTiledShapeCubeLayout::new(vec![2, 5], 9, vec![2, 3, 3]),
            StreamedTiledShapeCubeLayout::new(vec![2, 4], 5, vec![1, 4, 2]),
        ]
    }

    /// The pushes: `Some(0)` a row of the first shape, `Some(1)` of the
    /// second, `None` an undefined row.
    const ORDER: [Option<usize>; 14] = [
        Some(0),
        Some(0),
        Some(1),
        None,
        Some(0),
        Some(1),
        Some(1),
        Some(0),
        None,
        Some(0),
        Some(1),
        Some(0),
        None,
        Some(0),
    ];

    fn write(
        dir: &std::path::Path,
        name: &str,
        value_type: StreamedTiledShapeValueType,
        budget: usize,
    ) -> (StreamedTiledShapeColumn, Vec<Vec<u8>>) {
        let mut writer =
            StreamingTiledShapeWriter::create(dir.join(name), value_type, layouts(), budget, true)
                .expect("create writer");
        let shapes = [[2usize, 5], [2, 4]];
        for (row, shape) in ORDER.iter().enumerate() {
            let Some(shape) = shape else {
                writer.push_undefined_row().expect("undefined row");
                continue;
            };
            let cell = shapes[*shape];
            let samples = cell[0] * cell[1];
            if value_type == StreamedTiledShapeValueType::Bool {
                let values = (0..samples)
                    .map(|sample| (row * 7 + sample * 3) % 5 < 2)
                    .collect::<Vec<_>>();
                writer.push_bool_row(&cell, &values).expect("bool row");
            } else {
                let values = (0..samples)
                    .map(|sample| Complex32::new(row as f32, sample as f32 + 0.5))
                    .collect::<Vec<_>>();
                writer
                    .push_complex32_row(&cell, &values)
                    .expect("complex row");
            }
        }
        let column = writer.finish().expect("finish");
        let files = column
            .cubes
            .iter()
            .map(|cube| std::fs::read(&cube.temp_data_path).expect("cube file"))
            .collect();
        (column, files)
    }

    #[test]
    fn band_buffered_cubes_write_the_files_of_in_place_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        for value_type in [
            StreamedTiledShapeValueType::Complex32,
            StreamedTiledShapeValueType::Bool,
        ] {
            // A budget that holds the working set and the largest row map,
            // but not the bands, keeps every tile row in place.
            let elem = value_type.elem_size();
            let packed = if value_type == StreamedTiledShapeValueType::Bool {
                6usize.div_ceil(8) + 1
            } else {
                0
            };
            let working = 10 * elem + 6 * elem + packed;
            let in_place_budget = working + ORDER.len() * 3 * size_of::<u32>();
            let (direct, direct_files) = write(
                dir.path(),
                &format!("{value_type:?}.direct"),
                value_type,
                in_place_budget,
            );
            let (banded, banded_files) = write(
                dir.path(),
                &format!("{value_type:?}.banded"),
                value_type,
                1 << 20,
            );
            assert!(
                banded.max_resident_bytes() > direct.max_resident_bytes(),
                "{value_type:?}: the large budget buffers bands"
            );
            assert_eq!(direct_files.len(), 2);
            assert_eq!(direct_files, banded_files, "{value_type:?} cube files");
            assert_eq!(direct.row_map, banded.row_map);
            assert_eq!(direct.cube_map, banded.cube_map);
            assert_eq!(direct.pos_map, banded.pos_map);
        }
    }

    /// [`StreamingTiledShapeWriter::resident_bytes`] states the least
    /// budget a writer is created with and the budget from which it
    /// buffers its bands.
    #[test]
    fn resident_bytes_are_the_least_and_the_band_buffering_budgets() {
        let dir = tempfile::tempdir().expect("tempdir");
        for value_type in [
            StreamedTiledShapeValueType::Complex32,
            StreamedTiledShapeValueType::Bool,
        ] {
            let (working, buffered) =
                StreamingTiledShapeWriter::resident_bytes(value_type, &layouts(), 0)
                    .expect("bytes");
            let refused = StreamingTiledShapeWriter::create(
                dir.path().join(format!("{value_type:?}.less")),
                value_type,
                layouts(),
                working - 1,
                true,
            );
            assert!(refused.is_err(), "{value_type:?}: below the working set");
            let peak = |name: &str, budget| {
                write(dir.path(), name, value_type, budget)
                    .0
                    .max_resident_bytes()
            };
            let (below, at) = (
                peak(&format!("{value_type:?}.below"), buffered - 1),
                peak(&format!("{value_type:?}.at"), buffered),
            );
            assert!(below < at, "{value_type:?}: bands buffer from {buffered}");
            assert!(
                at <= buffered,
                "{value_type:?}: held {at}, beyond {buffered}"
            );
        }
    }

    /// The least budget holds the row map of the runs it is sized for:
    /// [`ORDER`]'s rows come as twelve runs of one shape, which a writer of
    /// the least budget for twelve writes and one for eleven refuses.
    #[test]
    fn the_least_budget_holds_the_row_map_of_its_runs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let value_type = StreamedTiledShapeValueType::Complex32;
        let runs = 1 + ORDER.windows(2).filter(|pair| pair[0] != pair[1]).count();
        assert_eq!(runs, 12);
        let push_all = |name: &str, budget: usize| {
            let mut writer = StreamingTiledShapeWriter::create(
                dir.path().join(name),
                value_type,
                layouts(),
                budget,
                true,
            )?;
            let shapes = [[2usize, 5], [2, 4]];
            for shape in ORDER {
                match shape {
                    Some(shape) => {
                        let cell = shapes[shape];
                        let values = vec![Complex32::new(1.0, 0.0); cell[0] * cell[1]];
                        writer.push_complex32_row(&cell, &values)?;
                    }
                    None => writer.push_undefined_row()?,
                }
            }
            writer.finish().map(|_| ())
        };
        let least = |runs| {
            StreamingTiledShapeWriter::resident_bytes(value_type, &layouts(), runs)
                .expect("bytes")
                .0
        };
        push_all("enough", least(runs)).expect("every run fits");
        assert!(push_all("short", least(runs - 1)).is_err(), "a run short");
    }

    #[test]
    fn batch_pushes_match_row_by_row_across_types_and_endians() {
        let dir = tempfile::tempdir().expect("tempdir");
        for big_endian in [false, true] {
            for value_type in [
                StreamedTiledShapeValueType::Bool,
                StreamedTiledShapeValueType::Float32,
                StreamedTiledShapeValueType::Float64,
                StreamedTiledShapeValueType::Complex32,
            ] {
                let (adjusted_layouts, schedule): (Vec<_>, &[Option<usize>]) =
                    if value_type == StreamedTiledShapeValueType::Float64 {
                        (
                            vec![StreamedTiledShapeCubeLayout::new(vec![3], 10, vec![3, 4])],
                            &[
                                Some(0),
                                Some(0),
                                Some(0),
                                None,
                                None,
                                Some(0),
                                Some(0),
                                Some(0),
                                Some(0),
                                Some(0),
                            ],
                        )
                    } else {
                        (
                            vec![
                                StreamedTiledShapeCubeLayout::new(vec![2, 6], 9, vec![2, 4, 3]),
                                StreamedTiledShapeCubeLayout::new(vec![2, 4], 5, vec![2, 4, 2]),
                            ],
                            &ORDER,
                        )
                    };
                let row_total = schedule.len();

                let run = |mode_batch: bool| {
                    let tag = format!("{value_type:?}.be_{big_endian}.batch_{mode_batch}");
                    let mut writer = StreamingTiledShapeWriter::create(
                        dir.path().join(tag),
                        value_type,
                        adjusted_layouts.clone(),
                        1 << 20,
                        big_endian,
                    )
                    .expect("create");
                    let shapes: Vec<Vec<usize>> = adjusted_layouts
                        .iter()
                        .map(|layout| layout.cell_shape.clone())
                        .collect();

                    let mut idx = 0usize;
                    while idx < row_total {
                        if mode_batch {
                            let mut end = idx + 1;
                            while end < row_total && schedule[end] == schedule[idx] {
                                end += 1;
                            }
                            let count = end - idx;
                            match schedule[idx] {
                                None => writer.push_undefined_rows(count).expect("undef batch"),
                                Some(shape_idx) => {
                                    let cell = &shapes[shape_idx];
                                    let n: usize = cell.iter().product();
                                    match value_type {
                                        StreamedTiledShapeValueType::Bool => {
                                            let vals: Vec<bool> = (idx..end)
                                                .flat_map(|r| {
                                                    (0..n).map(move |s| (r * 7 + s * 3) % 5 < 2)
                                                })
                                                .collect();
                                            writer
                                                .push_bool_rows(cell, count, &vals)
                                                .expect("bool batch");
                                        }
                                        StreamedTiledShapeValueType::Float32 => {
                                            let vals: Vec<f32> = (idx..end)
                                                .flat_map(|r| {
                                                    (0..n).map(move |s| r as f32 + s as f32 * 0.25)
                                                })
                                                .collect();
                                            writer
                                                .push_f32_rows(cell, count, &vals)
                                                .expect("f32 batch");
                                        }
                                        StreamedTiledShapeValueType::Float64 => {
                                            let vals: Vec<f64> = (idx..end)
                                                .flat_map(|r| {
                                                    (0..n).map(move |s| r as f64 - s as f64 * 0.125)
                                                })
                                                .collect();
                                            writer
                                                .push_f64_rows(cell, count, &vals)
                                                .expect("f64 batch");
                                        }
                                        StreamedTiledShapeValueType::Complex32 => {
                                            let vals: Vec<Complex32> = (idx..end)
                                                .flat_map(|r| {
                                                    (0..n).map(move |s| {
                                                        Complex32::new(r as f32, s as f32 + 0.5)
                                                    })
                                                })
                                                .collect();
                                            writer
                                                .push_complex32_rows(cell, count, &vals)
                                                .expect("c32 batch");
                                        }
                                        StreamedTiledShapeValueType::Int32 => unreachable!(),
                                    }
                                }
                            }
                            idx = end;
                        } else {
                            match schedule[idx] {
                                None => writer.push_undefined_row().expect("undef row"),
                                Some(shape_idx) => {
                                    let cell = &shapes[shape_idx];
                                    let n: usize = cell.iter().product();
                                    match value_type {
                                        StreamedTiledShapeValueType::Bool => {
                                            let vals: Vec<bool> =
                                                (0..n).map(|s| (idx * 7 + s * 3) % 5 < 2).collect();
                                            writer.push_bool_row(cell, &vals).expect("bool row");
                                        }
                                        StreamedTiledShapeValueType::Float32 => {
                                            let vals: Vec<f32> = (0..n)
                                                .map(|s| idx as f32 + s as f32 * 0.25)
                                                .collect();
                                            writer.push_f32_row(cell, &vals).expect("f32 row");
                                        }
                                        StreamedTiledShapeValueType::Float64 => {
                                            let vals: Vec<f64> = (0..n)
                                                .map(|s| idx as f64 - s as f64 * 0.125)
                                                .collect();
                                            writer.push_f64_row(cell, &vals).expect("f64 row");
                                        }
                                        StreamedTiledShapeValueType::Complex32 => {
                                            let vals: Vec<Complex32> = (0..n)
                                                .map(|s| Complex32::new(idx as f32, s as f32 + 0.5))
                                                .collect();
                                            writer
                                                .push_complex32_row(cell, &vals)
                                                .expect("c32 row");
                                        }
                                        StreamedTiledShapeValueType::Int32 => unreachable!(),
                                    }
                                }
                            }
                            idx += 1;
                        }
                    }

                    let col = writer.finish().expect("finish");
                    let files: Vec<Vec<u8>> = col
                        .cubes
                        .iter()
                        .map(|cube| std::fs::read(&cube.temp_data_path).expect("read cube"))
                        .collect();
                    (col, files)
                };

                let (row_col, row_files) = run(false);
                let (batch_col, batch_files) = run(true);
                assert_eq!(row_files, batch_files, "{value_type:?} be={big_endian}");
                assert_eq!(row_col.row_map, batch_col.row_map);
                assert_eq!(row_col.cube_map, batch_col.cube_map);
                assert_eq!(row_col.pos_map, batch_col.pos_map);
            }
        }
    }

    #[test]
    fn double_buffered_bands_match_single_buffered_and_respect_budget() {
        let dir = tempfile::tempdir().expect("tempdir");
        for value_type in [
            StreamedTiledShapeValueType::Complex32,
            StreamedTiledShapeValueType::Bool,
        ] {
            let (working, buffered) =
                StreamingTiledShapeWriter::resident_bytes(value_type, &layouts(), 0)
                    .expect("bytes");
            assert!(working < buffered);
            let (single, single_files) = write(
                dir.path(),
                &format!("{value_type:?}.single"),
                value_type,
                buffered,
            );
            let double_budget = 1 << 20;
            let (double, double_files) = write(
                dir.path(),
                &format!("{value_type:?}.double"),
                value_type,
                double_budget,
            );
            assert!(
                double.max_resident_bytes() > single.max_resident_bytes(),
                "{value_type:?}: double buffering should charge spare bands"
            );
            assert!(
                double.max_resident_bytes() <= double_budget,
                "{value_type:?}: reported {} exceeds budget {double_budget}",
                double.max_resident_bytes()
            );
            assert_eq!(single_files, double_files, "{value_type:?} cube files");
            assert_eq!(single.row_map, double.row_map);
            assert_eq!(single.cube_map, double.cube_map);
            assert_eq!(single.pos_map, double.pos_map);
        }
    }
}
