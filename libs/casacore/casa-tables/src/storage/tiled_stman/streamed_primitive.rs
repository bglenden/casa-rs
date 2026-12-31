// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[derive(Debug, Clone, Copy)]
pub(super) struct StreamedShapeCubeWrite {
    pub(super) bytes: usize,
    pub(super) assemble_seconds: f64,
    pub(super) write_seconds: f64,
}

/// Primitive element type for the streaming tiled-column writer.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum StreamedTiledPrimitiveType {
    /// `TpBool`, stored bit-packed in tiled storage.
    Bool,
    /// `TpFloat`.
    Float32,
    /// `TpDouble`.
    Float64,
}

impl StreamedTiledPrimitiveType {
    pub(super) fn casacore_type(self) -> CasacoreDataType {
        match self {
            Self::Bool => CasacoreDataType::TpBool,
            Self::Float32 => CasacoreDataType::TpFloat,
            Self::Float64 => CasacoreDataType::TpDouble,
        }
    }

    fn elem_size(self) -> usize {
        tile_element_size(self.casacore_type())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum StreamedTiledPrimitiveVariant {
    Column,
    Shape,
}

#[derive(Debug, Clone)]
pub(super) struct StreamedPrimitiveTilePlan {
    pub(super) cell_start: Vec<usize>,
    pub(super) actual_extent: Vec<usize>,
}

/// Completed payload for one streamed primitive tiled column.
#[derive(Debug, Clone)]
pub struct StreamedTiledPrimitiveColumn {
    pub(super) temp_data_path: PathBuf,
    pub(super) row_count: usize,
    pub(super) cell_shape: Vec<usize>,
    pub(super) tile_shape: Vec<usize>,
    pub(super) primitive_type: StreamedTiledPrimitiveType,
    pub(super) variant: StreamedTiledPrimitiveVariant,
    pub(super) bytes_written: usize,
    pub(super) big_endian: bool,
    pub(super) assemble_seconds: f64,
    pub(super) write_seconds: f64,
}

impl StreamedTiledPrimitiveColumn {
    /// Number of completed table rows in the streamed column.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Number of bytes written to the TSM data file.
    pub fn bytes_written(&self) -> usize {
        self.bytes_written
    }

    /// Time spent packing row cells into tile buffers.
    pub fn assemble_seconds(&self) -> f64 {
        self.assemble_seconds
    }

    /// Time spent writing tile buffers to the temporary TSM file.
    pub fn write_seconds(&self) -> f64 {
        self.write_seconds
    }
}

/// Streaming writer for one sequential primitive tiled column.
///
/// Rows must be pushed in table-row order. Row byte payloads are the unpacked
/// casacore array memory order for `cell_shape`; bool rows use one byte per
/// logical flag and are bit-packed when tile buffers are flushed.
pub struct StreamingTiledPrimitiveWriter {
    pub(super) temp_data_path: PathBuf,
    pub(super) writer: BufWriter<CountingFile>,
    pub(super) row_count: usize,
    pub(super) rows_written: usize,
    pub(super) cell_shape: Vec<usize>,
    pub(super) tile_shape: Vec<usize>,
    pub(super) tile_plans: Vec<StreamedPrimitiveTilePlan>,
    pub(super) rows_per_tile: usize,
    pub(super) bucket_size: usize,
    pub(super) tile_nelem: usize,
    pub(super) tile_buffers: Vec<Vec<u8>>,
    pub(super) primitive_type: StreamedTiledPrimitiveType,
    pub(super) variant: StreamedTiledPrimitiveVariant,
    pub(super) big_endian: bool,
    pub(super) assemble_seconds: f64,
    pub(super) write_seconds: f64,
    pub(super) bytes_written: usize,
    pub(super) logical_write_calls: usize,
    pub(super) max_logical_write_bytes: usize,
    pub(super) tile_row_blocks_flushed: usize,
    pub(super) writer_buffer_bytes: usize,
    pub(super) row_bytes: usize,
    pub(super) encoded_row: Vec<u8>,
    pub(super) bool_bucket: Vec<u8>,
}

impl StreamingTiledPrimitiveWriter {
    /// Create a sequential `TiledShapeStMan` primitive writer.
    pub fn create_shape(
        temp_data_path: impl Into<PathBuf>,
        row_count: usize,
        cell_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        primitive_type: StreamedTiledPrimitiveType,
        writer_buffer_bytes: usize,
        big_endian: bool,
    ) -> Result<Self, StorageError> {
        Self::create(
            temp_data_path,
            row_count,
            cell_shape,
            tile_shape,
            primitive_type,
            StreamedTiledPrimitiveVariant::Shape,
            writer_buffer_bytes,
            big_endian,
        )
    }

    /// Create a sequential `TiledColumnStMan` primitive writer.
    pub fn create_column(
        temp_data_path: impl Into<PathBuf>,
        row_count: usize,
        cell_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        primitive_type: StreamedTiledPrimitiveType,
        writer_buffer_bytes: usize,
        big_endian: bool,
    ) -> Result<Self, StorageError> {
        Self::create(
            temp_data_path,
            row_count,
            cell_shape,
            tile_shape,
            primitive_type,
            StreamedTiledPrimitiveVariant::Column,
            writer_buffer_bytes,
            big_endian,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn create(
        temp_data_path: impl Into<PathBuf>,
        row_count: usize,
        cell_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        primitive_type: StreamedTiledPrimitiveType,
        variant: StreamedTiledPrimitiveVariant,
        writer_buffer_bytes: usize,
        big_endian: bool,
    ) -> Result<Self, StorageError> {
        let Some(expected_rank) = cell_shape.len().checked_add(1) else {
            return Err(StorageError::FormatMismatch(
                "streamed primitive cell rank overflow".to_string(),
            ));
        };
        if tile_shape.len() != expected_rank {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive tile rank must be cell rank + row axis; cell={cell_shape:?} tile={tile_shape:?}"
            )));
        }
        if u32::try_from(expected_rank).is_err() {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive tile rank {expected_rank} exceeds u32"
            )));
        }
        if tile_shape.contains(&0) {
            return Err(StorageError::FormatMismatch(
                "streamed primitive tile dimensions must be positive".to_string(),
            ));
        }
        if cell_shape.contains(&0) && variant != StreamedTiledPrimitiveVariant::Shape {
            return Err(StorageError::FormatMismatch(
                "streamed primitive TiledColumnStMan cell dimensions must be positive".to_string(),
            ));
        }
        if cell_shape
            .iter()
            .chain(tile_shape.iter())
            .any(|&extent| i32::try_from(extent).is_err())
        {
            return Err(StorageError::FormatMismatch(
                "streamed primitive dimensions exceed casacore i32 limit".to_string(),
            ));
        }
        if variant == StreamedTiledPrimitiveVariant::Shape
            && row_count > 0
            && u32::try_from(row_count - 1).is_err()
        {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive TiledShapeStMan row count {row_count} exceeds casacore u32 row-map limit"
            )));
        }

        let mut cube_shape = cell_shape.clone();
        cube_shape.push(row_count);
        let tiles_per_dim: Vec<usize> = cube_shape
            .iter()
            .zip(tile_shape.iter())
            .map(|(&cube, &tile)| cube.div_ceil(tile))
            .collect();
        let cell_rank = cell_shape.len();
        let cell_tiles_per_dim = &tiles_per_dim[..cell_rank];
        let non_row_tile_count =
            checked_storage_product(cell_tiles_per_dim, "streamed primitive cell tile count")?;
        let elem_size = primitive_type.elem_size();
        let rows_per_tile = *tile_shape.last().expect("validated non-empty tile shape");
        let tile_plans = (0..non_row_tile_count)
            .map(|tile_index| {
                let tile_pos = linear_to_nd(tile_index, cell_tiles_per_dim);
                let cell_start: Vec<usize> = tile_pos
                    .iter()
                    .enumerate()
                    .map(|(axis, &pos)| pos * tile_shape[axis])
                    .collect();
                let actual_extent: Vec<usize> = cell_start
                    .iter()
                    .enumerate()
                    .map(|(axis, &start)| std::cmp::min(tile_shape[axis], cell_shape[axis] - start))
                    .collect();
                StreamedPrimitiveTilePlan {
                    cell_start,
                    actual_extent,
                }
            })
            .collect();

        let (bucket_size, _offsets) =
            checked_tile_layout(&[primitive_type.casacore_type()], &tile_shape)?;
        let tile_nelem = checked_storage_product(&tile_shape, "streamed primitive tile elements")?;
        let tile_buf_bytes = tile_nelem.checked_mul(elem_size).ok_or_else(|| {
            StorageError::FormatMismatch("streamed primitive tile buffer byte size overflow".into())
        })?;
        non_row_tile_count
            .checked_mul(tile_buf_bytes)
            .ok_or_else(|| {
                StorageError::FormatMismatch(
                    "streamed primitive tile band byte size overflow".into(),
                )
            })?;
        let cell_nelem = checked_storage_product(&cell_shape, "streamed primitive cell elements")?;
        let row_bytes = cell_nelem.checked_mul(elem_size).ok_or_else(|| {
            StorageError::FormatMismatch("streamed primitive row byte size overflow".into())
        })?;
        let tile_buffers = (0..non_row_tile_count)
            .map(|_| vec![0u8; tile_buf_bytes])
            .collect();

        let temp_data_path = temp_data_path.into();
        if let Some(parent) = temp_data_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let writer =
            BufWriter::with_capacity(writer_buffer_bytes, CountingFile::create(&temp_data_path)?);
        let encoded_row = vec![0u8; row_bytes];
        let bool_bucket = if primitive_type == StreamedTiledPrimitiveType::Bool {
            vec![0u8; bucket_size]
        } else {
            Vec::new()
        };

        Ok(Self {
            temp_data_path,
            writer,
            row_count,
            rows_written: 0,
            cell_shape,
            tile_shape,
            tile_plans,
            rows_per_tile,
            bucket_size,
            tile_nelem,
            tile_buffers,
            primitive_type,
            variant,
            big_endian,
            assemble_seconds: 0.0,
            write_seconds: 0.0,
            bytes_written: 0,
            logical_write_calls: 0,
            max_logical_write_bytes: 0,
            tile_row_blocks_flushed: 0,
            writer_buffer_bytes,
            row_bytes,
            encoded_row,
            bool_bucket,
        })
    }

    fn has_unpadded_single_cell_tile(&self) -> bool {
        self.tile_plans.len() == 1
            && self.tile_shape[..self.cell_shape.len()] == self.cell_shape[..]
    }

    fn ensure_primitive_type(
        &self,
        expected: StreamedTiledPrimitiveType,
        label: &str,
    ) -> Result<(), StorageError> {
        if self.primitive_type != expected {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer was not configured for {label} rows"
            )));
        }
        Ok(())
    }

    /// Append one zero-valued row. This avoids touching tile buffers that are
    /// already zero-filled.
    pub fn push_zero_row(&mut self) -> Result<(), StorageError> {
        self.advance_row_after_copy()
    }

    /// Append several zero rows with one bounded writer call.
    pub fn push_zero_rows(&mut self, row_count: usize) -> Result<(), StorageError> {
        self.ensure_additional_rows(row_count)?;
        let mut remaining = row_count;
        while remaining > 0 {
            let row_in_tile = self.rows_written % self.rows_per_tile;
            let rows = remaining.min(self.rows_per_tile - row_in_tile);
            self.rows_written += rows;
            remaining -= rows;
            if self.rows_written.is_multiple_of(self.rows_per_tile) {
                self.flush_tile_row_block()?;
            }
        }
        Ok(())
    }

    /// Append one bool row.
    pub fn push_bool_row(&mut self, values: &[bool]) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Bool, "bool")?;
        if values.len() != self.row_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive row has {} bytes, expected {}",
                values.len(),
                self.row_bytes
            )));
        }
        for (dst, &value) in self.encoded_row.iter_mut().zip(values.iter()) {
            *dst = u8::from(value);
        }
        self.push_current_encoded_row()
    }

    /// Append one bool row with every logical value set to `value`.
    pub fn push_bool_fill_row(&mut self, value: bool) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Bool, "bool")?;
        if !value {
            return self.push_zero_row();
        }
        if self.rows_written >= self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer received too many rows: expected {}",
                self.row_count
            )));
        }
        let assemble_started = Instant::now();
        let row_in_tile = self.rows_written % self.rows_per_tile;
        self.fill_row_into_tile_buffers(row_in_tile, 1);
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        self.advance_row_after_copy()
    }

    /// Append rows whose cells are each filled from the corresponding value.
    pub fn push_bool_fill_rows(&mut self, values: &[bool]) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Bool, "bool")?;
        self.ensure_additional_rows(values.len())?;
        let assemble_started = Instant::now();
        for &value in values {
            self.push_bool_fill_row_untimed(value)?;
        }
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        Ok(())
    }

    /// Append one bool-filled row repeatedly.
    pub fn push_repeated_bool_fill_row(
        &mut self,
        value: bool,
        row_count: usize,
    ) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Bool, "bool")?;
        if !value {
            return self.push_zero_rows(row_count);
        }
        self.ensure_additional_rows(row_count)?;
        let assemble_started = Instant::now();
        let mut remaining = row_count;
        while remaining > 0 {
            let row_in_tile = self.rows_written % self.rows_per_tile;
            let rows = remaining.min(self.rows_per_tile - row_in_tile);
            self.fill_rows_into_tile_buffers(row_in_tile, rows, 1);
            self.rows_written += rows;
            remaining -= rows;
            if self.rows_written.is_multiple_of(self.rows_per_tile) {
                self.flush_tile_row_block()?;
            }
        }
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        Ok(())
    }

    /// Append one float row.
    pub fn push_f32_row(&mut self, values: &[f32]) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Float32, "f32")?;
        self.encode_f32_row(values)?;
        self.push_current_encoded_row()
    }

    /// Append one f32 row repeatedly without reallocating its encoding.
    pub fn push_repeated_f32_row(
        &mut self,
        values: &[f32],
        row_count: usize,
    ) -> Result<(), StorageError> {
        self.encode_f32_row(values)?;
        let assemble_started = Instant::now();
        self.push_repeated_encoded_rows(row_count)?;
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        Ok(())
    }

    /// Append one double row.
    pub fn push_f64_row(&mut self, values: &[f64]) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Float64, "f64")?;
        self.encode_f64_row(values)?;
        self.push_current_encoded_row()
    }

    /// Append a batch of f64 rows without per-row encoding allocations.
    pub fn push_f64_rows<T: AsRef<[f64]>>(&mut self, rows: &[T]) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Float64, "f64")?;
        self.ensure_additional_rows(rows.len())?;
        let row_bytes = self.row_bytes;
        for row in rows {
            let source = row.as_ref();
            if source.len() * 8 != row_bytes {
                return Err(StorageError::FormatMismatch(format!(
                    "streamed primitive f64 row has {} values for {row_bytes} encoded bytes",
                    source.len()
                )));
            }
        }
        let assemble_started = Instant::now();
        if self.has_unpadded_single_cell_tile() {
            let native_endian = self.big_endian == cfg!(target_endian = "big");
            let mut source_start = 0usize;
            while source_start < rows.len() {
                let row_in_tile = self.rows_written % self.rows_per_tile;
                let batch_rows = (rows.len() - source_start).min(self.rows_per_tile - row_in_tile);
                for (batch_row, source) in rows[source_start..source_start + batch_rows]
                    .iter()
                    .enumerate()
                {
                    let source = source.as_ref();
                    let destination_start = (row_in_tile + batch_row) * row_bytes;
                    let destination =
                        &mut self.tile_buffers[0][destination_start..destination_start + row_bytes];
                    if native_endian {
                        destination.copy_from_slice(tile_values_as_bytes(source));
                    } else if self.big_endian {
                        for (idx, &value) in source.iter().enumerate() {
                            write_f64_be(&mut destination[idx * 8..], value);
                        }
                    } else {
                        for (idx, &value) in source.iter().enumerate() {
                            write_f64_le(&mut destination[idx * 8..], value);
                        }
                    }
                }
                self.rows_written += batch_rows;
                source_start += batch_rows;
                if self.rows_written.is_multiple_of(self.rows_per_tile) {
                    self.flush_tile_row_block()?;
                }
            }
        } else {
            for row in rows {
                self.encode_f64_row(row.as_ref())?;
                self.push_current_encoded_row()?;
            }
        }
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        Ok(())
    }

    /// Append one f64 row repeatedly without reallocating its encoding.
    pub fn push_repeated_f64_row(
        &mut self,
        values: &[f64],
        row_count: usize,
    ) -> Result<(), StorageError> {
        self.encode_f64_row(values)?;
        let assemble_started = Instant::now();
        self.push_repeated_encoded_rows(row_count)?;
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        Ok(())
    }

    fn push_bool_fill_row_untimed(&mut self, value: bool) -> Result<(), StorageError> {
        self.ensure_primitive_type(StreamedTiledPrimitiveType::Bool, "bool")?;
        if !value {
            return self.advance_row_after_copy();
        }
        if self.rows_written >= self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer received too many rows: expected {}",
                self.row_count
            )));
        }
        let row_in_tile = self.rows_written % self.rows_per_tile;
        self.fill_row_into_tile_buffers(row_in_tile, 1);
        self.advance_row_after_copy()
    }

    fn encode_f32_row(&mut self, values: &[f32]) -> Result<(), StorageError> {
        if self.primitive_type != StreamedTiledPrimitiveType::Float32
            || values.len() * 4 != self.encoded_row.len()
        {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive f32 row has {} values for {} encoded bytes",
                values.len(),
                self.encoded_row.len()
            )));
        }
        for (idx, &value) in values.iter().enumerate() {
            if self.big_endian {
                write_f32_be(&mut self.encoded_row[idx * 4..], value);
            } else {
                write_f32_le(&mut self.encoded_row[idx * 4..], value);
            }
        }
        Ok(())
    }

    fn encode_f64_row(&mut self, values: &[f64]) -> Result<(), StorageError> {
        if self.primitive_type != StreamedTiledPrimitiveType::Float64
            || values.len() * 8 != self.encoded_row.len()
        {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive f64 row has {} values for {} encoded bytes",
                values.len(),
                self.encoded_row.len()
            )));
        }
        for (idx, &value) in values.iter().enumerate() {
            if self.big_endian {
                write_f64_be(&mut self.encoded_row[idx * 8..], value);
            } else {
                write_f64_le(&mut self.encoded_row[idx * 8..], value);
            }
        }
        Ok(())
    }

    fn push_current_encoded_row(&mut self) -> Result<(), StorageError> {
        let encoded = std::mem::take(&mut self.encoded_row);
        let result = self.push_encoded_row(&encoded);
        self.encoded_row = encoded;
        result
    }

    fn push_repeated_encoded_rows(&mut self, row_count: usize) -> Result<(), StorageError> {
        self.ensure_additional_rows(row_count)?;
        if !self.has_unpadded_single_cell_tile() {
            for _ in 0..row_count {
                self.push_current_encoded_row()?;
            }
            return Ok(());
        }

        let row_bytes = self.encoded_row.len();
        let mut remaining = row_count;
        while remaining > 0 {
            let row_in_tile = self.rows_written % self.rows_per_tile;
            let rows = remaining.min(self.rows_per_tile - row_in_tile);
            let start = row_in_tile * row_bytes;
            let end = start + rows * row_bytes;
            self.tile_buffers[0][start..start + row_bytes].copy_from_slice(&self.encoded_row);
            let mut filled_rows = 1usize;
            while filled_rows < rows {
                let copy_rows = filled_rows.min(rows - filled_rows);
                self.tile_buffers[0].copy_within(
                    start..start + copy_rows * row_bytes,
                    start + filled_rows * row_bytes,
                );
                filled_rows += copy_rows;
            }
            debug_assert_eq!(end, start + rows * row_bytes);
            self.rows_written += rows;
            remaining -= rows;
            if self.rows_written.is_multiple_of(self.rows_per_tile) {
                self.flush_tile_row_block()?;
            }
        }
        Ok(())
    }

    fn ensure_additional_rows(&self, row_count: usize) -> Result<(), StorageError> {
        if row_count > self.row_count - self.rows_written {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer received too many rows: {} + {row_count}, expected {}",
                self.rows_written, self.row_count
            )));
        }
        Ok(())
    }

    fn push_encoded_row(&mut self, row_bytes: &[u8]) -> Result<(), StorageError> {
        if self.rows_written >= self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer received too many rows: expected {}",
                self.row_count
            )));
        }
        if row_bytes.len() != self.row_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive row has {} bytes, expected {}",
                row_bytes.len(),
                self.row_bytes
            )));
        }

        let assemble_started = Instant::now();
        let row_in_tile = self.rows_written % self.rows_per_tile;
        self.copy_row_into_tile_buffers(row_in_tile, row_bytes);
        self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
        self.advance_row_after_copy()
    }

    fn advance_row_after_copy(&mut self) -> Result<(), StorageError> {
        if self.rows_written >= self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer received too many rows: expected {}",
                self.row_count
            )));
        }
        let row_in_tile = self.rows_written % self.rows_per_tile;
        self.rows_written += 1;
        if row_in_tile + 1 == self.rows_per_tile {
            self.flush_tile_row_block()?;
        }
        Ok(())
    }

    fn copy_row_into_tile_buffers(&mut self, row_in_tile: usize, row_bytes: &[u8]) {
        let cell_rank = self.cell_shape.len();
        let tile_cell_shape = &self.tile_shape[..cell_rank];
        let tile_cell_nelem: usize = tile_cell_shape.iter().product();
        let elem_size = self.primitive_type.elem_size();
        let row_block_bytes = tile_cell_nelem * elem_size;

        for (tile_index, plan) in self.tile_plans.iter().enumerate() {
            let row_slice_start = row_in_tile * row_block_bytes;
            let row_slice_end = row_slice_start + row_block_bytes;
            let row_tile = &mut self.tile_buffers[tile_index][row_slice_start..row_slice_end];
            copy_cube_to_tile(
                row_bytes,
                &self.cell_shape,
                row_tile,
                tile_cell_shape,
                &plan.cell_start,
                &plan.actual_extent,
                elem_size,
            );
        }
    }

    fn fill_row_into_tile_buffers(&mut self, row_in_tile: usize, value: u8) {
        let cell_rank = self.cell_shape.len();
        let tile_cell_shape = &self.tile_shape[..cell_rank];
        let tile_cell_nelem: usize = tile_cell_shape.iter().product();
        let elem_size = self.primitive_type.elem_size();
        let row_block_bytes = tile_cell_nelem * elem_size;

        for (tile_index, plan) in self.tile_plans.iter().enumerate() {
            let row_slice_start = row_in_tile * row_block_bytes;
            let row_slice_end = row_slice_start + row_block_bytes;
            let row_tile = &mut self.tile_buffers[tile_index][row_slice_start..row_slice_end];
            fill_cube_tile_region(
                row_tile,
                tile_cell_shape,
                &plan.actual_extent,
                elem_size,
                value,
            );
        }
    }

    fn fill_rows_into_tile_buffers(&mut self, row_in_tile: usize, row_count: usize, value: u8) {
        let cell_rank = self.cell_shape.len();
        let tile_cell_shape = &self.tile_shape[..cell_rank];
        let tile_cell_nelem: usize = tile_cell_shape.iter().product();
        let elem_size = self.primitive_type.elem_size();
        let row_block_bytes = tile_cell_nelem * elem_size;
        for (tile_index, plan) in self.tile_plans.iter().enumerate() {
            let tile = &mut self.tile_buffers[tile_index];
            let start = row_in_tile * row_block_bytes;
            if plan.actual_extent.as_slice() == tile_cell_shape {
                let end = start + row_count * row_block_bytes;
                tile[start..end].fill(value);
                continue;
            }
            fill_cube_tile_region(
                &mut tile[start..start + row_block_bytes],
                tile_cell_shape,
                &plan.actual_extent,
                elem_size,
                value,
            );
            let mut filled_rows = 1usize;
            while filled_rows < row_count {
                let copy_rows = filled_rows.min(row_count - filled_rows);
                tile.copy_within(
                    start..start + copy_rows * row_block_bytes,
                    start + filled_rows * row_block_bytes,
                );
                filled_rows += copy_rows;
            }
        }
    }

    /// Finish writing and return an installable streamed-column payload.
    pub fn finish(mut self) -> Result<StreamedTiledPrimitiveColumn, StorageError> {
        if self.rows_written != self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed primitive writer finished with {} rows, expected {}",
                self.rows_written, self.row_count
            )));
        }
        if self.rows_written > 0 && !self.rows_written.is_multiple_of(self.rows_per_tile) {
            self.flush_tile_row_block()?;
        }
        let write_started = Instant::now();
        self.writer.flush()?;
        self.write_seconds += write_started.elapsed().as_secs_f64();
        if trace_streamed_tiled_writes() {
            self.trace_write_stats();
        }

        Ok(StreamedTiledPrimitiveColumn {
            temp_data_path: self.temp_data_path,
            row_count: self.row_count,
            cell_shape: self.cell_shape,
            tile_shape: self.tile_shape,
            primitive_type: self.primitive_type,
            variant: self.variant,
            bytes_written: self.bytes_written,
            big_endian: self.big_endian,
            assemble_seconds: self.assemble_seconds,
            write_seconds: self.write_seconds,
        })
    }

    fn flush_tile_row_block(&mut self) -> Result<(), StorageError> {
        let write_started = Instant::now();
        self.tile_row_blocks_flushed += 1;
        if self.primitive_type == StreamedTiledPrimitiveType::Bool {
            let bucket = &mut self.bool_bucket;
            for tile in &self.tile_buffers {
                bucket.fill(0);
                if tile.iter().all(|&value| value == 0) {
                    // Already zero-filled.
                } else if tile.iter().all(|&value| value != 0) {
                    write_bool_bits_fill(bucket, self.tile_nelem);
                } else {
                    write_tile_storage(
                        bucket,
                        self.primitive_type.casacore_type(),
                        tile,
                        self.tile_nelem,
                    );
                }
                self.writer.write_all(bucket)?;
                self.logical_write_calls += 1;
                self.max_logical_write_bytes = self.max_logical_write_bytes.max(bucket.len());
                self.bytes_written += bucket.len();
            }
        } else {
            for tile in &self.tile_buffers {
                debug_assert_eq!(tile.len(), self.bucket_size);
                self.writer.write_all(tile)?;
                self.logical_write_calls += 1;
                self.max_logical_write_bytes = self.max_logical_write_bytes.max(tile.len());
                self.bytes_written += tile.len();
            }
        }
        self.write_seconds += write_started.elapsed().as_secs_f64();

        for tile in &mut self.tile_buffers {
            tile.fill(0);
        }
        Ok(())
    }

    fn trace_write_stats(&self) {
        let stats = self.writer.get_ref().stats();
        tracing::debug!(
            target: STREAMED_TILED_TRACE,
            "casa-rs streamed tiled write column={} variant={:?} type={:?} rows={} cell_shape={:?} tile_shape={:?} row_tile={} tile_buffers={} tile_row_blocks={} logical_write_calls={} logical_max_write_bytes={} buffered_write_calls={} buffered_max_write_bytes={} buffered_flush_calls={} writer_buffer_bytes={} bytes_written={} assemble_seconds={:.6} write_seconds={:.6}",
            self.temp_data_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("<unknown>"),
            self.variant,
            self.primitive_type,
            self.rows_written,
            self.cell_shape,
            self.tile_shape,
            self.rows_per_tile,
            self.tile_buffers.len(),
            self.tile_row_blocks_flushed,
            self.logical_write_calls,
            self.max_logical_write_bytes,
            stats.write_calls,
            stats.max_write_bytes,
            stats.flush_calls,
            self.writer_buffer_bytes,
            self.bytes_written,
            self.assemble_seconds,
            self.write_seconds,
        );
    }
}

/// Install a completed streamed primitive column as a `TiledShapeStMan` data manager.
pub fn install_streamed_tiled_shape_primitive_column(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    streamed: StreamedTiledPrimitiveColumn,
) -> Result<(), StorageError> {
    if streamed.variant != StreamedTiledPrimitiveVariant::Shape {
        return Err(StorageError::FormatMismatch(
            "streamed primitive payload is not a TiledShapeStMan column".to_string(),
        ));
    }
    install_streamed_tiled_primitive_column(table_path, dm_seq_nr, dm_name, streamed)
}

/// Install a completed streamed primitive column as a `TiledColumnStMan` data manager.
pub fn install_streamed_tiled_column_primitive_column(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    streamed: StreamedTiledPrimitiveColumn,
) -> Result<(), StorageError> {
    if streamed.variant != StreamedTiledPrimitiveVariant::Column {
        return Err(StorageError::FormatMismatch(
            "streamed primitive payload is not a TiledColumnStMan column".to_string(),
        ));
    }
    install_streamed_tiled_primitive_column(table_path, dm_seq_nr, dm_name, streamed)
}

pub(super) fn install_streamed_tiled_primitive_column(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    streamed: StreamedTiledPrimitiveColumn,
) -> Result<(), StorageError> {
    let nrrow = u64::try_from(streamed.row_count).map_err(|_| {
        StorageError::FormatMismatch("streamed primitive row count exceeds u64".into())
    })?;
    let nrdim = streamed
        .cell_shape
        .len()
        .checked_add(1)
        .and_then(|rank| u32::try_from(rank).ok())
        .ok_or_else(|| {
            StorageError::FormatMismatch("streamed primitive rank exceeds u32".into())
        })?;
    let default_tile_shape = streamed
        .tile_shape
        .iter()
        .map(|&value| {
            i32::try_from(value).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "streamed primitive tile extent {value} exceeds casacore i32 limit"
                ))
            })
        })
        .collect::<Result<Vec<i32>, _>>()?;
    let file_length = i64::try_from(streamed.bytes_written).map_err(|_| {
        StorageError::FormatMismatch("streamed primitive data length exceeds i64".into())
    })?;
    let last_row_u32 = if streamed.variant == StreamedTiledPrimitiveVariant::Shape
        && streamed.row_count > 0
    {
        Some(u32::try_from(streamed.row_count - 1).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "streamed primitive TiledShapeStMan row count {} exceeds casacore u32 row-map limit",
                    streamed.row_count
                ))
            })?)
    } else {
        None
    };

    std::fs::create_dir_all(table_path)?;
    if streamed.row_count == 0 {
        if let Err(err) = std::fs::remove_file(&streamed.temp_data_path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            return Err(err.into());
        }
    } else {
        let tsm_path = tsm_data_path(table_path, dm_seq_nr, 0);
        match std::fs::rename(&streamed.temp_data_path, &tsm_path) {
            Ok(()) => {}
            Err(_) => {
                std::fs::copy(&streamed.temp_data_path, &tsm_path)?;
                std::fs::remove_file(&streamed.temp_data_path)?;
            }
        }
    }

    let mut cube_shape = streamed.cell_shape.clone();
    cube_shape.push(streamed.row_count);
    let data_type = streamed.primitive_type.casacore_type();
    let files = if streamed.row_count == 0 {
        vec![]
    } else {
        vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: file_length,
        })]
    };
    let real_cube = TsmCubeInfo {
        values: RecordValue::default(),
        extensible: true,
        cube_shape,
        tile_shape: streamed.tile_shape,
        file_seq_nr: if streamed.row_count == 0 { -1 } else { 0 },
        file_offset: 0,
    };
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));

    match streamed.variant {
        StreamedTiledPrimitiveVariant::Column => {
            let header = TiledStManHeader {
                big_endian: streamed.big_endian,
                seq_nr: dm_seq_nr,
                nrrow,
                col_data_types: vec![data_type],
                hypercolumn_name: dm_name.to_string(),
                max_cache_size: 0,
                nrdim,
                files,
                cubes: if streamed.row_count == 0 {
                    vec![]
                } else {
                    vec![real_cube]
                },
            };
            let variant = TiledVariant::Column { default_tile_shape };
            write_tiled_header(&header_path, &variant, &header)?;
        }
        StreamedTiledPrimitiveVariant::Shape => {
            let header = TiledStManHeader {
                big_endian: streamed.big_endian,
                seq_nr: dm_seq_nr,
                nrrow,
                col_data_types: vec![data_type],
                hypercolumn_name: dm_name.to_string(),
                max_cache_size: 0,
                nrdim,
                files,
                cubes: if streamed.row_count == 0 {
                    vec![TsmCubeInfo {
                        values: RecordValue::default(),
                        extensible: false,
                        cube_shape: vec![],
                        tile_shape: vec![],
                        file_seq_nr: -1,
                        file_offset: 0,
                    }]
                } else {
                    vec![
                        TsmCubeInfo {
                            values: RecordValue::default(),
                            extensible: false,
                            cube_shape: vec![],
                            tile_shape: vec![],
                            file_seq_nr: -1,
                            file_offset: 0,
                        },
                        real_cube,
                    ]
                },
            };
            let variant = TiledVariant::Shape {
                default_tile_shape,
                nr_used_row_map: if streamed.row_count == 0 { 0 } else { 1 },
                row_map: last_row_u32.into_iter().collect(),
                cube_map: if streamed.row_count == 0 {
                    vec![]
                } else {
                    vec![1]
                },
                pos_map: last_row_u32.into_iter().collect(),
            };
            write_tiled_header(&header_path, &variant, &header)?;
        }
    }

    invalidate_shared_tile_cache_for_table(table_path);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn padded_single_tile_push_f64_rows_and_repeated_rows_do_not_misalign() {
        for big_endian in [false, true] {
            let dir = tempdir().expect("tempdir");
            let table_path = dir.path().join("f64.table");
            let mut writer = StreamingTiledPrimitiveWriter::create_column(
                dir.path().join("UVW.tmp"),
                3,
                vec![3],
                vec![4, 2],
                StreamedTiledPrimitiveType::Float64,
                4096,
                big_endian,
            )
            .expect("create f64 writer");
            let rows = [[1.0_f64, 2.0, 3.0], [4.0, 5.0, 6.0], [7.0, 8.0, 9.0]];
            writer.push_f64_rows(&rows).expect("push_f64_rows");
            let streamed = writer.finish().expect("finish");
            install_streamed_tiled_column_primitive_column(&table_path, 0, "UVW", streamed)
                .expect("install");

            let (_, header) = read_tiled_header(&table_path.join("table.f0")).expect("header");
            let file_data = std::fs::read(tsm_data_path(&table_path, 0, 0)).expect("tsm");
            let (bucket_size, offsets) =
                checked_tile_layout(&header.col_data_types, &header.cubes[0].tile_shape)
                    .expect("layout");
            let raw = reconstruct_cube_column(
                &file_data,
                0,
                &header.cubes[0].cube_shape,
                &header.cubes[0].tile_shape,
                offsets[0],
                bucket_size,
                CasacoreDataType::TpDouble,
                8,
            )
            .expect("reconstruct");
            let expected: Vec<f64> = rows.into_iter().flatten().collect();
            let actual: Vec<f64> = raw
                .as_chunks::<8>()
                .0
                .iter()
                .map(|b| decode_f64_scalar(b, big_endian))
                .collect();
            assert_eq!(actual, expected);

            // Repeated 2-D f32 rows into a padded single tile [4, 3, 2] for cell [2, 3].
            let f32_path = dir.path().join("f32.table");
            let mut f32_writer = StreamingTiledPrimitiveWriter::create_shape(
                dir.path().join("WEIGHT.tmp"),
                3,
                vec![2, 3],
                vec![4, 3, 2],
                StreamedTiledPrimitiveType::Float32,
                4096,
                big_endian,
            )
            .expect("create f32 writer");
            let cell = [1.5_f32, 2.5, 3.5, 4.5, 5.5, 6.5];
            f32_writer
                .push_repeated_f32_row(&cell, 3)
                .expect("push_repeated_f32_row");
            let streamed_f32 = f32_writer.finish().expect("finish f32");
            install_streamed_tiled_shape_primitive_column(&f32_path, 0, "WEIGHT", streamed_f32)
                .expect("install f32");
            let (_, header) = read_tiled_header(&f32_path.join("table.f0")).expect("header");
            let file_data = std::fs::read(tsm_data_path(&f32_path, 0, 0)).expect("tsm");
            let (bucket_size, offsets) =
                checked_tile_layout(&header.col_data_types, &header.cubes[1].tile_shape)
                    .expect("layout");
            let raw = reconstruct_cube_column(
                &file_data,
                0,
                &header.cubes[1].cube_shape,
                &header.cubes[1].tile_shape,
                offsets[0],
                bucket_size,
                CasacoreDataType::TpFloat,
                4,
            )
            .expect("reconstruct f32");
            let actual_f32: Vec<f32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| decode_f32_scalar(b, big_endian))
                .collect();
            let expected_f32: Vec<f32> = std::iter::repeat_n(cell, 3).flatten().collect();
            assert_eq!(actual_f32, expected_f32);
        }
    }

    #[test]
    fn type_checks_partial_bool_padding_zero_row_install_and_0d_scalars() {
        let dir = tempdir().expect("tempdir");

        // Type mismatches must be rejected on all paths, including empty and fast paths.
        let mut f32_writer = StreamingTiledPrimitiveWriter::create_column(
            dir.path().join("f32_type.tmp"),
            2,
            vec![2],
            vec![2, 2],
            StreamedTiledPrimitiveType::Float32,
            4096,
            false,
        )
        .expect("create f32");
        assert!(f32_writer.push_repeated_bool_fill_row(true, 1).is_err());
        assert!(f32_writer.push_repeated_bool_fill_row(false, 1).is_err());
        assert!(f32_writer.push_bool_fill_rows(&[]).is_err());
        assert!(f32_writer.push_f64_rows(&[[1.0_f64]]).is_err());
        assert_eq!(f32_writer.rows_written, 0);

        // Mid-batch bad row length in push_f64_rows must fail without mutating rows_written.
        let mut f64_writer = StreamingTiledPrimitiveWriter::create_column(
            dir.path().join("f64_atomic.tmp"),
            2,
            vec![2],
            vec![2, 2],
            StreamedTiledPrimitiveType::Float64,
            4096,
            false,
        )
        .expect("create f64");
        assert!(
            f64_writer
                .push_f64_rows(&[vec![1.0, 2.0], vec![3.0]])
                .is_err()
        );
        assert_eq!(f64_writer.rows_written, 0);

        // Repeated bool fill matches per-row bool fill byte-for-byte on partial edge tiles.
        let repeated_path = dir.path().join("flag_rep.tmp");
        let per_row_path = dir.path().join("flag_row.tmp");
        let mut rep_writer = StreamingTiledPrimitiveWriter::create_shape(
            &repeated_path,
            3,
            vec![2, 3],
            vec![2, 2, 2],
            StreamedTiledPrimitiveType::Bool,
            4096,
            false,
        )
        .expect("rep");
        rep_writer
            .push_repeated_bool_fill_row(true, 3)
            .expect("rep fill");
        rep_writer.finish().expect("finish rep");
        let mut row_writer = StreamingTiledPrimitiveWriter::create_shape(
            &per_row_path,
            3,
            vec![2, 3],
            vec![2, 2, 2],
            StreamedTiledPrimitiveType::Bool,
            4096,
            false,
        )
        .expect("row");
        for _ in 0..3 {
            row_writer.push_bool_fill_row(true).expect("row fill");
        }
        row_writer.finish().expect("finish row");
        assert_eq!(
            std::fs::read(&repeated_path).expect("rep bytes"),
            std::fs::read(&per_row_path).expect("row bytes")
        );

        // Zero-row install leaves no orphaned TSM0 file.
        let empty_table = dir.path().join("empty.table");
        let empty_tmp = dir.path().join("empty.tmp");
        let empty_writer = StreamingTiledPrimitiveWriter::create_shape(
            &empty_tmp,
            0,
            vec![2],
            vec![2, 2],
            StreamedTiledPrimitiveType::Float32,
            4096,
            false,
        )
        .expect("empty");
        let streamed_empty = empty_writer.finish().expect("finish empty");
        install_streamed_tiled_shape_primitive_column(&empty_table, 0, "W", streamed_empty)
            .expect("install empty");
        assert!(!tsm_data_path(&empty_table, 0, 0).exists());
        assert!(!empty_tmp.exists());

        // 0-D scalar cells must preserve pushed values rather than dropping them.
        let scalar_table = dir.path().join("scalar.table");
        let mut scalar_writer = StreamingTiledPrimitiveWriter::create_column(
            dir.path().join("scalar.tmp"),
            2,
            vec![],
            vec![2],
            StreamedTiledPrimitiveType::Float32,
            4096,
            false,
        )
        .expect("scalar");
        scalar_writer.push_f32_row(&[42.5]).expect("row 0");
        scalar_writer.push_f32_row(&[-7.25]).expect("row 1");
        let streamed_scalar = scalar_writer.finish().expect("finish scalar");
        install_streamed_tiled_column_primitive_column(&scalar_table, 0, "S", streamed_scalar)
            .expect("install scalar");
        let bytes = std::fs::read(tsm_data_path(&scalar_table, 0, 0)).expect("scalar tsm");
        assert_eq!(decode_f32_scalar(&bytes[0..4], false), 42.5);
        assert_eq!(decode_f32_scalar(&bytes[4..8], false), -7.25);

        // Bounds checks reject > i32::MAX tile extents and > u32::MAX + 1 Shape rows.
        assert!(
            StreamingTiledPrimitiveWriter::create_column(
                dir.path().join("bad_i32.tmp"),
                1,
                vec![2],
                vec![(i32::MAX as usize) + 1, 1],
                StreamedTiledPrimitiveType::Float32,
                4096,
                false,
            )
            .is_err()
        );
        #[cfg(target_pointer_width = "64")]
        assert!(
            StreamingTiledPrimitiveWriter::create_shape(
                dir.path().join("bad_u32.tmp"),
                (u32::MAX as usize) + 2,
                vec![2],
                vec![2, 1],
                StreamedTiledPrimitiveType::Float32,
                4096,
                false,
            )
            .is_err()
        );
    }
}
