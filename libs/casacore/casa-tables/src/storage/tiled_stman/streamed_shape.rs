// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Element type for a bounded, heterogeneous `TiledShapeStMan` column.
///
/// This is intentionally a storage-side construction type. Table users keep
/// using row, column, and cell accessors; the type exists so higher-level
/// writers can build a canonical casacore data-manager payload without first
/// materializing every array cell.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum StreamedTiledShapeValueType {
    Bool,
    Int32,
    Float32,
    Float64,
    Complex32,
}

impl StreamedTiledShapeValueType {
    pub(super) fn casacore_type(self) -> CasacoreDataType {
        match self {
            Self::Bool => CasacoreDataType::TpBool,
            Self::Int32 => CasacoreDataType::TpInt,
            Self::Float32 => CasacoreDataType::TpFloat,
            Self::Float64 => CasacoreDataType::TpDouble,
            Self::Complex32 => CasacoreDataType::TpComplex,
        }
    }

    pub(super) fn elem_size(self) -> usize {
        tile_element_size(self.casacore_type())
    }
}

/// Predeclared layout for one distinct cell shape in a streamed shape column.
#[doc(hidden)]
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct StreamedTiledShapeCubeLayout {
    pub(super) cell_shape: Vec<usize>,
    pub(super) row_count: usize,
    pub(super) tile_shape: Vec<usize>,
}

impl StreamedTiledShapeCubeLayout {
    pub fn new(cell_shape: Vec<usize>, row_count: usize, tile_shape: Vec<usize>) -> Self {
        Self {
            cell_shape,
            row_count,
            tile_shape,
        }
    }

    pub fn cell_shape(&self) -> &[usize] {
        &self.cell_shape
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn tile_shape(&self) -> &[usize] {
        &self.tile_shape
    }
}

#[derive(Debug, Clone)]
pub(super) struct DirectShapeCubePayload {
    pub(super) temp_data_path: PathBuf,
    pub(super) cell_shape: Vec<usize>,
    pub(super) row_count: usize,
    pub(super) tile_shape: Vec<usize>,
    pub(super) bytes_written: usize,
}

/// Completed canonical heterogeneous `TiledShapeStMan` payload.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct StreamedTiledShapeColumn {
    pub(super) row_count: usize,
    pub(super) value_type: StreamedTiledShapeValueType,
    pub(super) big_endian: bool,
    pub(super) cell_rank: usize,
    pub(super) default_tile_shape: Vec<usize>,
    pub(super) cubes: Vec<DirectShapeCubePayload>,
    pub(super) row_map: Vec<u32>,
    pub(super) cube_map: Vec<u32>,
    pub(super) pos_map: Vec<u32>,
    pub(super) max_resident_bytes: usize,
    pub(super) assemble_seconds: f64,
    pub(super) write_seconds: f64,
}

impl StreamedTiledShapeColumn {
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub(crate) fn matches_descriptor(&self, desc: &ColumnDescContents) -> bool {
        desc.is_array
            && desc.shape.is_empty()
            && desc.data_type == self.value_type.casacore_type()
            && (self.cell_rank == 0 || desc.nrdim < 1 || desc.nrdim as usize == self.cell_rank)
    }

    pub fn bytes_written(&self) -> usize {
        self.cubes.iter().map(|cube| cube.bytes_written).sum()
    }

    pub fn max_resident_bytes(&self) -> usize {
        self.max_resident_bytes
    }

    pub fn shape_count(&self) -> usize {
        self.cubes.len()
    }

    pub fn assemble_seconds(&self) -> f64 {
        self.assemble_seconds
    }

    pub fn write_seconds(&self) -> f64 {
        self.write_seconds
    }
}

/// Direct, bounded writer for one heterogeneous `TiledShapeStMan` column.
///
/// The shape histogram is immutable. Every distinct shape maps to exactly one
/// extensible hypercube, matching casacore's `TiledShapeStMan` convention.
/// Each row is written once to its final tile offsets; no full-payload spool,
/// snapshot, or second assembly pass is used.
#[doc(hidden)]
#[derive(Debug)]
pub struct StreamingTiledShapeWriter {
    pub(super) value_type: StreamedTiledShapeValueType,
    pub(super) big_endian: bool,
    pub(super) cell_rank: Option<usize>,
    pub(super) default_tile_shape: Vec<usize>,
    pub(super) row_count: usize,
    pub(super) rows_written: usize,
    pub(super) shape_to_cube: HashMap<Vec<usize>, usize>,
    pub(super) cubes: Vec<DirectShapeCubeWriter>,
    /// The tile-row scratch every cube writes its rows through, sized for
    /// the largest cube's tile row.
    pub(super) tile_row: Vec<u8>,
    pub(super) row_map: Vec<u32>,
    pub(super) cube_map: Vec<u32>,
    pub(super) pos_map: Vec<u32>,
    pub(super) memory_budget_bytes: usize,
    pub(super) working_bytes: usize,
    pub(super) max_resident_bytes: usize,
    pub(super) assemble_seconds: f64,
    pub(super) write_seconds: f64,
}

fn discard_cube_writers(cubes: Vec<DirectShapeCubeWriter>) {
    for cube in cubes {
        let _ = cube.discard();
    }
}

fn fits_budget_with_extra(
    working: usize,
    extra: usize,
    row_count: usize,
    budget: usize,
) -> Option<usize> {
    let new_working = working.checked_add(extra)?;
    let map_bytes = row_count.checked_mul(3 * std::mem::size_of::<u32>())?;
    let total = new_working.checked_add(map_bytes)?;
    (total <= budget).then_some(new_working)
}

struct RowMapPlan {
    extends_last: bool,
    last_global_row: u32,
    cube: u32,
    last_position: u32,
    resident_after: usize,
}

impl Drop for StreamingTiledShapeWriter {
    fn drop(&mut self) {
        discard_cube_writers(std::mem::take(&mut self.cubes));
    }
}

impl StreamingTiledShapeWriter {
    /// Set the manager's default tile for future hypercubes. The explicit
    /// layout of each existing cube remains the one passed at creation.
    pub fn set_default_tile_shape(&mut self, default: Vec<usize>) -> Result<(), StorageError> {
        if default.len() != self.default_tile_shape.len()
            || default
                .iter()
                .any(|&extent| extent == 0 || extent > i32::MAX as usize)
        {
            return Err(StorageError::FormatMismatch(
                "streamed TiledShape default tile has an invalid rank or extent".into(),
            ));
        }
        self.default_tile_shape = default;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create(
        temp_data_path: impl Into<PathBuf>,
        value_type: StreamedTiledShapeValueType,
        layouts: Vec<StreamedTiledShapeCubeLayout>,
        memory_budget_bytes: usize,
        big_endian: bool,
    ) -> Result<Self, StorageError> {
        if memory_budget_bytes == 0 {
            return Err(StorageError::FormatMismatch(
                "streamed TiledShape memory budget must be positive".to_string(),
            ));
        }
        if layouts.len() > i32::MAX as usize {
            return Err(StorageError::FormatMismatch(
                "streamed TiledShape layout count exceeds i32::MAX".to_string(),
            ));
        }

        let temp_data_path = temp_data_path.into();
        if let Some(parent) = temp_data_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let mut shape_to_cube = HashMap::with_capacity(layouts.len());
        let mut cubes: Vec<DirectShapeCubeWriter> = Vec::with_capacity(layouts.len());
        let mut row_count = 0usize;
        let mut cell_rank = None;
        let mut default_tile_shape = Vec::new();
        let mut working_set = ShapeCubeWorkingSet::default();

        let init_result = (|| -> Result<usize, StorageError> {
            // Each layout's extents are checked as its cube is created.
            for (cube_index, layout) in layouts.into_iter().enumerate() {
                if layout
                    .cell_shape
                    .iter()
                    .chain(&layout.tile_shape)
                    .any(|&extent| extent > i32::MAX as usize)
                    || layout.row_count > i32::MAX as usize
                {
                    return Err(StorageError::FormatMismatch(
                        "streamed TiledShape layout extent or row count exceeds i32::MAX"
                            .to_string(),
                    ));
                }
                match cell_rank {
                    Some(rank) if rank != layout.cell_shape.len() => {
                        return Err(StorageError::FormatMismatch(
                            "streamed TiledShape layouts must have one cell rank".to_string(),
                        ));
                    }
                    None => cell_rank = Some(layout.cell_shape.len()),
                    _ => {}
                }
                if default_tile_shape.is_empty() {
                    default_tile_shape = layout.tile_shape.clone();
                }
                if shape_to_cube
                    .insert(layout.cell_shape.clone(), cube_index)
                    .is_some()
                {
                    return Err(StorageError::FormatMismatch(format!(
                        "streamed TiledShape has duplicate layout for shape {:?}",
                        layout.cell_shape
                    )));
                }

                row_count = row_count.checked_add(layout.row_count).ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "streamed TiledShape row count overflows usize".to_string(),
                    )
                })?;
                if row_count > u32::MAX as usize {
                    return Err(StorageError::FormatMismatch(
                        "streamed TiledShape row maps support at most u32::MAX rows".to_string(),
                    ));
                }
                let (cube, cube_working_set) = DirectShapeCubeWriter::create(
                    streamed_shape_cube_temp_path(&temp_data_path, cube_index),
                    layout,
                    value_type,
                )?;
                working_set = working_set.max(cube_working_set);
                cubes.push(cube);
            }

            // The largest encoded row, tile row and packed Bool tile row are
            // held at once, though they may belong to different cubes: the
            // tile-row scratch is shared and sized for the largest.
            let mut working_bytes = working_set.bytes().ok_or_else(|| {
                StorageError::FormatMismatch(
                    "streamed TiledShape working set overflows usize".to_string(),
                )
            })?;
            if working_bytes > memory_budget_bytes {
                return Err(StorageError::FormatMismatch(format!(
                    "streamed TiledShape working set {working_bytes} exceeds memory budget {memory_budget_bytes}"
                )));
            }
            // Each cube assembles its bands in memory when they fit the budget
            // beside the working set and the largest row map the rows can need
            // ([`Self::resident_bytes`]).
            let band_bytes = cubes
                .iter()
                .try_fold(0usize, |acc, cube| acc.checked_add(cube.band_bytes()));
            if let Some(band_bytes) = band_bytes
                && let Some(new_working) = fits_budget_with_extra(
                    working_bytes,
                    band_bytes,
                    row_count,
                    memory_budget_bytes,
                )
            {
                cubes
                    .iter_mut()
                    .for_each(DirectShapeCubeWriter::buffer_bands);
                working_bytes = new_working;
                let mut candidates: Vec<(usize, usize)> = cubes
                    .iter()
                    .enumerate()
                    .filter(|(_, cube)| cube.is_multi_band())
                    .map(|(idx, cube)| (idx, cube.planned_bytes()))
                    .collect();
                candidates.sort_by_key(|a| std::cmp::Reverse(a.1));
                for (idx, _) in candidates {
                    let spare_bytes = cubes[idx].band_bytes();
                    if let Some(next_working) = fits_budget_with_extra(
                        working_bytes,
                        spare_bytes,
                        row_count,
                        memory_budget_bytes,
                    ) && cubes[idx].enable_double_buffer()?
                    {
                        working_bytes = next_working;
                    }
                }
            }
            Ok(working_bytes)
        })();

        let working_bytes = match init_result {
            Ok(bytes) => bytes,
            Err(err) => {
                discard_cube_writers(cubes);
                return Err(err);
            }
        };

        Ok(Self {
            value_type,
            big_endian,
            cell_rank,
            default_tile_shape,
            row_count,
            rows_written: 0,
            shape_to_cube,
            cubes,
            tile_row: vec![0; working_set.tile_row_bytes],
            row_map: Vec::new(),
            cube_map: Vec::new(),
            pos_map: Vec::new(),
            memory_budget_bytes,
            working_bytes,
            max_resident_bytes: working_bytes,
            assemble_seconds: 0.0,
            write_seconds: 0.0,
        })
    }

    pub fn push_bool_row(
        &mut self,
        cell_shape: &[usize],
        values: &[bool],
    ) -> Result<(), StorageError> {
        self.push_bool_rows(cell_shape, 1, values)
    }

    /// Append `row_count` boolean cells packed `[row][cell...]` in casacore axis order.
    pub fn push_bool_rows(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        values: &[bool],
    ) -> Result<(), StorageError> {
        self.require_value_type(StreamedTiledShapeValueType::Bool)?;
        self.push_encoded_rows(cell_shape, row_count, tile_values_as_bytes(values))
    }

    pub fn push_f32_row(
        &mut self,
        cell_shape: &[usize],
        values: &[f32],
    ) -> Result<(), StorageError> {
        self.push_f32_rows(cell_shape, 1, values)
    }

    /// Append `row_count` Float32 cells packed `[row][cell...]` in casacore axis order.
    pub fn push_f32_rows(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        values: &[f32],
    ) -> Result<(), StorageError> {
        self.require_value_type(StreamedTiledShapeValueType::Float32)?;
        if self.big_endian == cfg!(target_endian = "big") {
            return self.push_encoded_rows(cell_shape, row_count, tile_values_as_bytes(values));
        }
        let big_endian = self.big_endian;
        self.push_be_chunked_rows(cell_shape, row_count, values, 4, move |dst, value| {
            if big_endian {
                write_f32_be(dst, value);
            } else {
                write_f32_le(dst, value);
            }
        })
    }

    /// Append one Int32 cell in casacore axis order.
    pub fn push_i32_row(
        &mut self,
        cell_shape: &[usize],
        values: &[i32],
    ) -> Result<(), StorageError> {
        self.require_value_type(StreamedTiledShapeValueType::Int32)?;
        if self.big_endian == cfg!(target_endian = "big") {
            return self.push_encoded_rows(cell_shape, 1, tile_values_as_bytes(values));
        }
        let big_endian = self.big_endian;
        self.push_be_chunked_rows(cell_shape, 1, values, 4, move |dst, value| {
            let bytes = if big_endian {
                value.to_be_bytes()
            } else {
                value.to_le_bytes()
            };
            dst[..4].copy_from_slice(&bytes);
        })
    }

    pub fn push_f64_row(
        &mut self,
        cell_shape: &[usize],
        values: &[f64],
    ) -> Result<(), StorageError> {
        self.push_f64_rows(cell_shape, 1, values)
    }

    /// Append `row_count` Float64 cells packed `[row][cell...]` in casacore axis order.
    pub fn push_f64_rows(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        values: &[f64],
    ) -> Result<(), StorageError> {
        self.require_value_type(StreamedTiledShapeValueType::Float64)?;
        if self.big_endian == cfg!(target_endian = "big") {
            return self.push_encoded_rows(cell_shape, row_count, tile_values_as_bytes(values));
        }
        let big_endian = self.big_endian;
        self.push_be_chunked_rows(cell_shape, row_count, values, 8, move |dst, value| {
            if big_endian {
                write_f64_be(dst, value);
            } else {
                write_f64_le(dst, value);
            }
        })
    }

    pub fn push_complex32_row(
        &mut self,
        cell_shape: &[usize],
        values: &[Complex32],
    ) -> Result<(), StorageError> {
        self.push_complex32_rows(cell_shape, 1, values)
    }

    /// Append `row_count` Complex32 cells packed `[row][cell...]` in casacore axis order.
    pub fn push_complex32_rows(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        values: &[Complex32],
    ) -> Result<(), StorageError> {
        self.require_value_type(StreamedTiledShapeValueType::Complex32)?;
        if self.big_endian == cfg!(target_endian = "big") {
            return self.push_encoded_rows(cell_shape, row_count, tile_values_as_bytes(values));
        }
        let big_endian = self.big_endian;
        self.push_be_chunked_rows(cell_shape, row_count, values, 8, move |dst, value| {
            write_complex32_component_bytes(dst, value, big_endian);
        })
    }

    /// Append an undefined variable-shape cell using casacore's dummy cube 0.
    pub fn push_undefined_row(&mut self) -> Result<(), StorageError> {
        self.push_undefined_rows(1)
    }

    /// Append `row_count` undefined variable-shape cells using casacore's dummy cube 0.
    pub fn push_undefined_rows(&mut self, row_count: usize) -> Result<(), StorageError> {
        let end = self.rows_written.checked_add(row_count).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape row count overflows usize".into())
        })?;
        if end > self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape writer received too many rows: expected {}",
                self.row_count
            )));
        }
        if row_count == 0 {
            return Ok(());
        }
        let first_global_row = u32::try_from(self.rows_written).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape row index exceeds u32::MAX".into())
        })?;
        let first_position = if self.cube_map.last() == Some(&0) {
            self.pos_map
                .last()
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "streamed TiledShape undefined row position overflows u32".into(),
                    )
                })?
        } else {
            0
        };
        let count = u32::try_from(row_count).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape row count exceeds u32::MAX".into())
        })?;
        let map_plan = self.plan_row_mapping_run(first_global_row, 0, first_position, count)?;
        self.commit_row_mapping_run(map_plan);
        self.rows_written = end;
        Ok(())
    }

    pub fn finish(mut self) -> Result<StreamedTiledShapeColumn, StorageError> {
        if self.rows_written != self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape writer finished with {} rows, expected {}",
                self.rows_written, self.row_count
            )));
        }
        let writers = std::mem::take(&mut self.cubes);
        let mut cubes: Vec<DirectShapeCubePayload> = Vec::with_capacity(writers.len());
        let mut remapped_cube_indices = vec![0u32; writers.len() + 1];
        let mut writers_iter = writers.into_iter().enumerate();

        let finalize_result = (|| -> Result<(), StorageError> {
            for (old_cube_index, mut cube) in writers_iter.by_ref() {
                if cube.rows_written > cube.row_count {
                    let err = StorageError::FormatMismatch(format!(
                        "streamed TiledShape shape {:?} finished with {} rows, capacity {}",
                        cube.cell_shape, cube.rows_written, cube.row_count
                    ));
                    let _ = cube.discard();
                    return Err(err);
                }
                if cube.rows_written == 0 {
                    cube.discard()?;
                    continue;
                }
                let row_tile_count = cube.rows_written.div_ceil(cube.rows_per_tile);
                let actual_bytes_written = row_tile_count
                    .checked_mul(cube.non_row_tile_count)
                    .and_then(|tiles| tiles.checked_mul(cube.bucket_size))
                    .ok_or_else(|| {
                        StorageError::FormatMismatch(
                            "streamed TiledShape final file size overflows usize".to_string(),
                        )
                    })?;
                let finish_cube = (|| -> Result<File, StorageError> {
                    let mut file = cube.finish_file()?;
                    file.flush()?;
                    file.set_len(actual_bytes_written as u64)?;
                    Ok(file)
                })();
                if let Err(err) = finish_cube {
                    let _ = cube.discard();
                    return Err(err);
                }
                let new_idx = u32::try_from(cubes.len() + 1).map_err(|_| {
                    StorageError::FormatMismatch(
                        "streamed TiledShape cube index exceeds u32::MAX".into(),
                    )
                })?;
                remapped_cube_indices[old_cube_index + 1] = new_idx;
                cubes.push(DirectShapeCubePayload {
                    temp_data_path: cube.temp_data_path,
                    cell_shape: cube.cell_shape,
                    row_count: cube.rows_written,
                    tile_shape: cube.tile_shape,
                    bytes_written: actual_bytes_written,
                });
            }
            Ok(())
        })();

        if let Err(err) = finalize_result {
            for (_, remaining) in writers_iter {
                let _ = remaining.discard();
            }
            for payload in cubes {
                let _ = std::fs::remove_file(&payload.temp_data_path);
            }
            return Err(err);
        }

        for cube_index in &mut self.cube_map {
            if *cube_index != 0 {
                *cube_index = remapped_cube_indices[*cube_index as usize];
                debug_assert_ne!(*cube_index, 0);
            }
        }
        if cubes.is_empty() {
            self.row_map.clear();
            self.cube_map.clear();
            self.pos_map.clear();
        }
        Ok(StreamedTiledShapeColumn {
            row_count: self.row_count,
            value_type: self.value_type,
            big_endian: self.big_endian,
            cell_rank: self.cell_rank.unwrap_or(0),
            default_tile_shape: std::mem::take(&mut self.default_tile_shape),
            cubes,
            row_map: std::mem::take(&mut self.row_map),
            cube_map: std::mem::take(&mut self.cube_map),
            pos_map: std::mem::take(&mut self.pos_map),
            max_resident_bytes: self.max_resident_bytes,
            assemble_seconds: self.assemble_seconds,
            write_seconds: self.write_seconds,
        })
    }

    fn require_value_type(
        &self,
        expected: StreamedTiledShapeValueType,
    ) -> Result<(), StorageError> {
        if self.value_type == expected {
            Ok(())
        } else {
            Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape writer is {:?}, not {:?}",
                self.value_type, expected
            )))
        }
    }

    fn validate_push_batch(
        &self,
        cell_shape: &[usize],
        row_count: usize,
        encoded_bytes: usize,
    ) -> Result<(usize, usize, Option<RowMapPlan>), StorageError> {
        let total_rows = self.rows_written.checked_add(row_count).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape row count overflows usize".into())
        })?;
        if total_rows > self.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape writer received too many rows: expected {}",
                self.row_count
            )));
        }
        let cube_index = self.shape_to_cube.get(cell_shape).copied().ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "streamed TiledShape row has undeclared shape {cell_shape:?}"
            ))
        })?;
        let cube = &self.cubes[cube_index];
        let cube_rows = cube.rows_written.checked_add(row_count).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape cube row count overflows".into())
        })?;
        if cube_rows > cube.row_count {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape received too many rows for shape {cell_shape:?}: expected {}",
                cube.row_count
            )));
        }
        let row_bytes = checked_storage_product(&cube.cell_shape, "streamed TiledShape cell")?
            .checked_mul(self.value_type.elem_size())
            .ok_or_else(|| {
                StorageError::FormatMismatch("streamed TiledShape row byte size overflows".into())
            })?;
        let expected_bytes = row_bytes.checked_mul(row_count).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape batch byte size overflows".into())
        })?;
        if encoded_bytes != expected_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape row has {encoded_bytes} bytes, expected {expected_bytes} for shape {cell_shape:?}",
            )));
        }
        if row_count == 0 {
            return Ok((cube_index, total_rows, None));
        }
        let first_global_row = u32::try_from(self.rows_written).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape row index exceeds u32::MAX".into())
        })?;
        let first_pos_in_cube = u32::try_from(cube.rows_written).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape cube row exceeds u32::MAX".into())
        })?;
        let cube_id = u32::try_from(cube_index + 1).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape cube index exceeds u32::MAX".into())
        })?;
        let count = u32::try_from(row_count).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShape batch exceeds u32::MAX".into())
        })?;
        let map_plan =
            self.plan_row_mapping_run(first_global_row, cube_id, first_pos_in_cube, count)?;
        Ok((cube_index, total_rows, map_plan))
    }

    fn push_be_chunked_rows<T: Copy>(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        values: &[T],
        elem_bytes: usize,
        mut write_elem: impl FnMut(&mut [u8], T),
    ) -> Result<(), StorageError> {
        let cell_nelem = checked_storage_product(cell_shape, "streamed TiledShape cell")?;
        let expected_elems = row_count.checked_mul(cell_nelem).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape batch size overflows usize".into())
        })?;
        if values.len() != expected_elems {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape batch has {} bytes, expected {} for {row_count} rows of shape {cell_shape:?}",
                std::mem::size_of_val(values),
                expected_elems.saturating_mul(elem_bytes),
            )));
        }
        let encoded_bytes = std::mem::size_of_val(values);
        let (cube_index, total_rows, map_plan) =
            self.validate_push_batch(cell_shape, row_count, encoded_bytes)?;
        if row_count == 0 || cell_nelem == 0 {
            return Ok(());
        }
        let row_bytes = cell_nelem.checked_mul(elem_bytes).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape row byte size overflows usize".into())
        })?;
        let chunk_rows = (65_536 / row_bytes.max(1)).clamp(1, row_count);
        let chunk_bytes = chunk_rows.checked_mul(row_bytes).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape chunk size overflows usize".into())
        })?;
        let chunk_elems = chunk_rows.checked_mul(cell_nelem).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape chunk elems overflow usize".into())
        })?;
        let mut encoded = vec![0u8; chunk_bytes];
        for rows in values.chunks(chunk_elems) {
            let rows_in_chunk = rows.len() / cell_nelem;
            let bytes = rows_in_chunk * row_bytes;
            let assemble_started = Instant::now();
            for (idx, &value) in rows.iter().enumerate() {
                write_elem(&mut encoded[idx * elem_bytes..], value);
            }
            self.assemble_seconds += assemble_started.elapsed().as_secs_f64();
            let write_started = Instant::now();
            self.cubes[cube_index].write_rows(
                self.value_type,
                rows_in_chunk,
                &encoded[..bytes],
                &mut self.tile_row,
            )?;
            self.write_seconds += write_started.elapsed().as_secs_f64();
        }
        self.rows_written = total_rows;
        self.commit_row_mapping_run(map_plan);
        Ok(())
    }

    fn push_encoded_rows(
        &mut self,
        cell_shape: &[usize],
        row_count: usize,
        encoded: &[u8],
    ) -> Result<(), StorageError> {
        let (cube_index, total_rows, map_plan) =
            self.validate_push_batch(cell_shape, row_count, encoded.len())?;
        if row_count == 0 {
            return Ok(());
        }
        let write_started = Instant::now();
        self.cubes[cube_index].write_rows(
            self.value_type,
            row_count,
            encoded,
            &mut self.tile_row,
        )?;
        self.write_seconds += write_started.elapsed().as_secs_f64();
        self.rows_written = total_rows;
        self.commit_row_mapping_run(map_plan);
        Ok(())
    }

    fn plan_row_mapping_run(
        &self,
        first_global_row: u32,
        cube: u32,
        first_position: u32,
        count: u32,
    ) -> Result<Option<RowMapPlan>, StorageError> {
        if count == 0 {
            return Ok(None);
        }
        let last_global_row = first_global_row.checked_add(count - 1).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape row_map index overflows u32".into())
        })?;
        let last_position = first_position.checked_add(count - 1).ok_or_else(|| {
            StorageError::FormatMismatch("streamed TiledShape pos_map index overflows u32".into())
        })?;
        let extends_last = self.row_map.last().is_some_and(|&last_row| {
            self.cube_map.last() == Some(&cube)
                && last_row.checked_add(1) == Some(first_global_row)
                && self
                    .pos_map
                    .last()
                    .is_some_and(|&last_pos| last_pos.checked_add(1) == Some(first_position))
        });
        let map_entries_after = self
            .row_map
            .len()
            .checked_add(usize::from(!extends_last))
            .ok_or_else(|| {
                StorageError::FormatMismatch("streamed TiledShape row-map count overflows".into())
            })?;
        let map_bytes_after = map_entries_after
            .checked_mul(3 * std::mem::size_of::<u32>())
            .ok_or_else(|| {
                StorageError::FormatMismatch(
                    "streamed TiledShape row-map size overflows usize".to_string(),
                )
            })?;
        let resident_after = self
            .working_bytes
            .checked_add(map_bytes_after)
            .ok_or_else(|| {
                StorageError::FormatMismatch(
                    "streamed TiledShape resident size overflows usize".to_string(),
                )
            })?;
        if resident_after > self.memory_budget_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "streamed TiledShape row-map working set exceeds memory budget {}",
                self.memory_budget_bytes
            )));
        }
        Ok(Some(RowMapPlan {
            extends_last,
            last_global_row,
            cube,
            last_position,
            resident_after,
        }))
    }

    fn commit_row_mapping_run(&mut self, plan: Option<RowMapPlan>) {
        let Some(plan) = plan else {
            return;
        };
        if plan.extends_last {
            *self.row_map.last_mut().expect("checked row-map entry") = plan.last_global_row;
            *self.pos_map.last_mut().expect("checked position entry") = plan.last_position;
        } else {
            self.row_map.push(plan.last_global_row);
            self.cube_map.push(plan.cube);
            self.pos_map.push(plan.last_position);
        }
        self.max_resident_bytes = self.max_resident_bytes.max(plan.resident_after);
    }
}

pub(super) fn streamed_shape_cube_temp_path(base: &Path, cube_index: usize) -> PathBuf {
    let mut path = base.as_os_str().to_os_string();
    path.push(format!(".cube{cube_index}"));
    PathBuf::from(path)
}

fn i32_tile_extents(values: &[usize], label: &str) -> Result<Vec<i32>, StorageError> {
    values
        .iter()
        .map(|&value| {
            if value == 0 {
                return Err(StorageError::FormatMismatch(format!(
                    "{label} contains zero extent"
                )));
            }
            i32::try_from(value).map_err(|_| {
                StorageError::FormatMismatch(format!("{label} extent {value} exceeds i32::MAX"))
            })
        })
        .collect()
}

fn move_cube_temp_file(src: &Path, dst: &Path) -> Result<(), StorageError> {
    match std::fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(_) => {
            if let Err(err) = std::fs::copy(src, dst) {
                let _ = std::fs::remove_file(dst);
                return Err(err.into());
            }
            std::fs::remove_file(src)?;
            Ok(())
        }
    }
}

fn checked_streamed_rank(cell_rank: usize) -> Result<u32, StorageError> {
    if cell_rank == 0 {
        return Ok(0);
    }
    cell_rank
        .checked_add(1)
        .and_then(|rank| u32::try_from(rank).ok())
        .ok_or_else(|| StorageError::FormatMismatch("streamed TiledStMan rank overflow".into()))
}

fn prepare_streamed_cube(
    table_path: &Path,
    dm_seq_nr: u32,
    file_index: usize,
    cube: DirectShapeCubePayload,
) -> Result<(TsmFileInfo, TsmCubeInfo, (PathBuf, PathBuf)), StorageError> {
    let file_seq_i32 = i32::try_from(file_index).map_err(|_| {
        StorageError::FormatMismatch("streamed TiledStMan file index overflow".into())
    })?;
    let file_seq_u32 = file_seq_i32 as u32;
    let length = i64::try_from(cube.bytes_written).map_err(|_| {
        StorageError::FormatMismatch("streamed TiledStMan file length overflow".into())
    })?;
    let mut cube_shape = cube.cell_shape;
    cube_shape.push(cube.row_count);
    let target = tsm_data_path(table_path, dm_seq_nr, file_seq_u32);
    Ok((
        TsmFileInfo {
            seq_nr: file_seq_u32,
            length,
        },
        TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape,
            tile_shape: cube.tile_shape,
            file_seq_nr: file_seq_i32,
            file_offset: 0,
        },
        (cube.temp_data_path, target),
    ))
}

fn commit_streamed_install(
    table_path: &Path,
    dm_seq_nr: u32,
    variant: &TiledVariant,
    header: &TiledStManHeader,
    moves: Vec<(PathBuf, PathBuf)>,
) -> Result<(), StorageError> {
    // Validate and serialize the header in memory before moving any temp cube files.
    let header_bytes = serialize_tiled_header(variant, header)?;
    std::fs::create_dir_all(table_path)?;
    for (src, dst) in moves {
        move_cube_temp_file(&src, &dst)?;
    }
    std::fs::write(table_path.join(format!("table.f{dm_seq_nr}")), header_bytes)?;
    invalidate_shared_tile_cache_for_table(table_path);
    Ok(())
}

/// Install a completed heterogeneous payload using casacore's canonical
/// `TiledShapeStMan` header and row-map conventions.
#[doc(hidden)]
pub fn install_streamed_tiled_shape_column(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    streamed: StreamedTiledShapeColumn,
) -> Result<(), StorageError> {
    if streamed.row_map.len() != streamed.cube_map.len()
        || streamed.row_map.len() != streamed.pos_map.len()
    {
        return Err(StorageError::FormatMismatch(
            "streamed TiledShapeStMan row-map arrays have mismatched lengths".to_string(),
        ));
    }
    let nrdim = checked_streamed_rank(streamed.cell_rank)?;
    let default_tile_shape = i32_tile_extents(
        &streamed.default_tile_shape,
        "streamed TiledShapeStMan default_tile_shape",
    )?;
    let nr_used_row_map = u32::try_from(streamed.row_map.len()).map_err(|_| {
        StorageError::FormatMismatch("streamed TiledShapeStMan row_map exceeds u32::MAX".into())
    })?;
    let mut files = Vec::with_capacity(streamed.cubes.len());
    let mut cubes = vec![TsmCubeInfo {
        values: RecordValue::default(),
        extensible: false,
        cube_shape: vec![],
        tile_shape: vec![],
        file_seq_nr: -1,
        file_offset: 0,
    }];
    let mut moves = Vec::with_capacity(streamed.cubes.len());
    for (file_index, cube) in streamed.cubes.into_iter().enumerate() {
        let (file_info, cube_info, move_pair) =
            prepare_streamed_cube(table_path, dm_seq_nr, file_index, cube)?;
        files.push(Some(file_info));
        cubes.push(cube_info);
        moves.push(move_pair);
    }
    let header = TiledStManHeader {
        big_endian: streamed.big_endian,
        seq_nr: dm_seq_nr,
        nrrow: u64::try_from(streamed.row_count).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledShapeStMan row count overflows u64".into())
        })?,
        col_data_types: vec![streamed.value_type.casacore_type()],
        hypercolumn_name: dm_name.to_string(),
        max_cache_size: 0,
        nrdim,
        files,
        cubes,
    };
    let variant = TiledVariant::Shape {
        default_tile_shape,
        nr_used_row_map,
        row_map: streamed.row_map,
        cube_map: streamed.cube_map,
        pos_map: streamed.pos_map,
    };
    commit_streamed_install(table_path, dm_seq_nr, &variant, &header, moves)
}

/// Install a completed single-shape payload using casacore's canonical
/// `TiledColumnStMan` header conventions.
///
/// The direct writer is shared with heterogeneous `TiledShapeStMan` output,
/// but a column manager has exactly one defined shape and no row map.
#[doc(hidden)]
pub fn install_streamed_tiled_column(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    mut streamed: StreamedTiledShapeColumn,
) -> Result<(), StorageError> {
    let last_row = streamed
        .row_count
        .checked_sub(1)
        .and_then(|last| u32::try_from(last).ok());
    let single_shape_valid = last_row.is_some_and(|last| {
        streamed.cell_rank > 0
            && streamed.cubes.len() == 1
            && streamed.cubes[0].row_count == streamed.row_count
            && streamed.row_map.as_slice() == [last]
            && streamed.cube_map.as_slice() == [1]
            && streamed.pos_map.as_slice() == [last]
    });
    if !single_shape_valid {
        return Err(StorageError::FormatMismatch(
            "streamed TiledColumnStMan payload must contain one defined shape for every row"
                .to_string(),
        ));
    }

    let nrdim = checked_streamed_rank(streamed.cell_rank)?;
    let default_tile_shape = i32_tile_extents(
        &streamed.default_tile_shape,
        "streamed TiledColumnStMan default_tile_shape",
    )?;
    let cube = streamed.cubes.pop().expect("validated one cube");
    let (file_info, cube_info, move_pair) = prepare_streamed_cube(table_path, dm_seq_nr, 0, cube)?;
    let header = TiledStManHeader {
        big_endian: streamed.big_endian,
        seq_nr: dm_seq_nr,
        nrrow: u64::try_from(streamed.row_count).map_err(|_| {
            StorageError::FormatMismatch("streamed TiledColumnStMan row count overflows u64".into())
        })?,
        col_data_types: vec![streamed.value_type.casacore_type()],
        hypercolumn_name: dm_name.to_string(),
        max_cache_size: 0,
        nrdim,
        files: vec![Some(file_info)],
        cubes: vec![cube_info],
    };
    let variant = TiledVariant::Column { default_tile_shape };
    commit_streamed_install(table_path, dm_seq_nr, &variant, &header, vec![move_pair])
}

#[allow(clippy::too_many_arguments)]
pub(super) fn write_single_column_shape_cube_direct_to_file(
    tsm_path: &Path,
    values: &[Option<&Value>],
    cell_shape: &[usize],
    tile_shape: &[usize],
    cell_nelem: usize,
    elem_size: usize,
    nr_tiles: usize,
    bucket_size: usize,
    col_offset: usize,
    col_data_type: CasacoreDataType,
    big_endian: bool,
    profile: bool,
) -> Result<Option<StreamedShapeCubeWrite>, StorageError> {
    if tile_shape.len() != cell_shape.len() + 1 || tile_shape[..cell_shape.len()] != *cell_shape {
        return Ok(None);
    }
    let rows_per_tile = tile_shape[cell_shape.len()];
    if rows_per_tile == 0
        || (col_data_type != CasacoreDataType::TpBool
            && col_data_type != CasacoreDataType::TpComplex)
    {
        return Ok(None);
    }

    for value in values.iter().flatten() {
        match (col_data_type, *value) {
            (CasacoreDataType::TpBool, Value::Array(ArrayValue::Bool(array))) => {
                if array.len() != cell_nelem || array.shape() != cell_shape {
                    return Ok(None);
                }
            }
            (CasacoreDataType::TpComplex, Value::Array(ArrayValue::Complex32(array))) => {
                if array.len() != cell_nelem || array.shape() != cell_shape {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
    }

    let Some(row_bytes) = cell_nelem.checked_mul(elem_size) else {
        return Ok(None);
    };
    let Ok(tile_nelem) = checked_storage_product(tile_shape, "direct shape tile") else {
        return Ok(None);
    };
    let Some(tile_storage_len) = (match col_data_type {
        CasacoreDataType::TpBool => Some(tile_nelem.div_ceil(8)),
        _ => tile_nelem.checked_mul(elem_size),
    }) else {
        return Ok(None);
    };
    let Some(tile_end) = col_offset.checked_add(tile_storage_len) else {
        return Ok(None);
    };
    let Some(total_bytes) = nr_tiles.checked_mul(bucket_size) else {
        return Ok(None);
    };
    let rows_fit_tile = match col_data_type {
        CasacoreDataType::TpBool => rows_per_tile
            .checked_mul(cell_nelem)
            .is_some_and(|bits| bits <= tile_nelem),
        _ => rows_per_tile
            .checked_mul(row_bytes)
            .and_then(|bytes| col_offset.checked_add(bytes))
            .is_some_and(|end| end <= bucket_size),
    };
    if tile_end > bucket_size || !rows_fit_tile {
        return Ok(None);
    }

    // Coalesce small complex tiles so a one-row tile need not cost a
    // system call per row. Larger tiles and packed flags go straight through.
    const BUFFER_BYTES: usize = 8 * 1024;
    let capacity = if col_data_type == CasacoreDataType::TpComplex && bucket_size < BUFFER_BYTES {
        BUFFER_BYTES.min(total_bytes)
    } else {
        0
    };
    let mut file = BufWriter::with_capacity(capacity, std::fs::File::create(tsm_path)?);
    let mut tile_data = vec![0u8; bucket_size];
    let mut assemble_seconds = 0.0;
    let mut write_seconds = 0.0;
    let write_result = (|| -> Result<(), StorageError> {
        for tile_idx in 0..nr_tiles {
            tile_data.fill(0);
            let assemble_started = profile.then(Instant::now);
            let tile_base_row = tile_idx.checked_mul(rows_per_tile).ok_or_else(|| {
                StorageError::FormatMismatch("direct shape cube row index overflows".into())
            })?;
            for row_in_tile in 0..rows_per_tile {
                let Some(pos_in_cube) = tile_base_row.checked_add(row_in_tile) else {
                    break;
                };
                let Some(value) = values.get(pos_in_cube).and_then(|value| *value) else {
                    continue;
                };
                if col_data_type == CasacoreDataType::TpBool {
                    let Value::Array(ArrayValue::Bool(array)) = value else {
                        unreachable!("preflight checked bool tiled shape values");
                    };
                    if array.iter().all(|value| !*value) {
                        continue;
                    }
                    let bools = array_memory_order_values(array);
                    write_bool_bits(
                        &mut tile_data[col_offset..tile_end],
                        row_in_tile * cell_nelem,
                        &bools,
                    );
                } else {
                    let Value::Array(ArrayValue::Complex32(array)) = value else {
                        unreachable!("preflight checked complex tiled shape values");
                    };
                    let dst_start = col_offset + row_in_tile * row_bytes;
                    let dst_end = dst_start + row_bytes;
                    encode_complex32_array_into_tile_row(
                        &mut tile_data[dst_start..dst_end],
                        array,
                        cell_shape,
                        big_endian,
                    )?;
                }
            }
            if let Some(started) = assemble_started {
                assemble_seconds += started.elapsed().as_secs_f64();
            }
            let write_started = profile.then(Instant::now);
            file.write_all(&tile_data)?;
            if tile_idx + 1 == nr_tiles {
                file.flush()?;
            }
            if let Some(started) = write_started {
                write_seconds += started.elapsed().as_secs_f64();
            }
        }
        Ok(())
    })();
    if let Err(err) = write_result {
        drop(file);
        let _ = std::fs::remove_file(tsm_path);
        return Err(err);
    }

    Ok(Some(StreamedShapeCubeWrite {
        bytes: total_bytes,
        assemble_seconds,
        write_seconds,
    }))
}

pub(super) fn encode_complex32_array_into_tile_row(
    dst: &mut [u8],
    array: &ArrayD<Complex32>,
    cell_shape: &[usize],
    big_endian: bool,
) -> Result<(), StorageError> {
    if array.shape() != cell_shape {
        return Err(StorageError::FormatMismatch(format!(
            "complex tile row shape {:?} does not match expected {cell_shape:?}",
            array.shape()
        )));
    }
    let expected_bytes = array.len().checked_mul(8).ok_or_else(|| {
        StorageError::FormatMismatch("complex tile row byte length overflows".into())
    })?;
    if dst.len() != expected_bytes {
        return Err(StorageError::FormatMismatch(
            "complex tile row has unexpected byte length".to_string(),
        ));
    }

    if big_endian == cfg!(target_endian = "big")
        && is_fortran_contiguous(array.shape(), array.strides())
        && let Some(slice) = array.as_slice_memory_order()
    {
        copy_complex32_native_bytes(dst, slice);
        return Ok(());
    }

    if let Some(slice) = array.as_slice_memory_order()
        && cell_shape.len() == 2
        && isize::try_from(cell_shape[1]).ok() == Some(array.strides()[0])
        && array.strides()[1] == 1
    {
        let n0 = cell_shape[0];
        let n1 = cell_shape[1];
        for axis1 in 0..n1 {
            for axis0 in 0..n0 {
                let value = slice[axis0 * n1 + axis1];
                let dst_offset = (axis1 * n0 + axis0) * 8;
                write_complex32_component_bytes(
                    &mut dst[dst_offset..dst_offset + 8],
                    value,
                    big_endian,
                );
            }
        }
        return Ok(());
    }

    let slice = array_memory_order_values(array);
    for (idx, &value) in slice.iter().enumerate() {
        let dst_offset = idx * 8;
        write_complex32_component_bytes(&mut dst[dst_offset..dst_offset + 8], value, big_endian);
    }
    Ok(())
}

pub(super) fn copy_complex32_native_bytes(dst: &mut [u8], values: &[Complex32]) {
    debug_assert_eq!(dst.len(), std::mem::size_of_val(values));
    // `num_complex::Complex32` is the same in-memory pair of f32 values that
    // casacore writes for native-endian complex cells. This fast path is only
    // used after the caller has already established the array's MS storage
    // order, so no logical transposition happens here.
    dst.copy_from_slice(tile_values_as_bytes(values));
}

pub(super) fn tile_values_as_bytes<T: TilePixel>(values: &[T]) -> &[u8] {
    // SAFETY: `TilePixel` is only implemented for plain primitive scalars and
    // `#[repr(C)]` Complex pairs with no uninitialized padding bytes; `u8` has
    // alignment 1 and `size_of_val(values)` matches the exact byte span.
    unsafe {
        std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), std::mem::size_of_val(values))
    }
}

pub(super) fn tile_values_as_bytes_mut<T: TilePixel>(values: &mut [T]) -> &mut [u8] {
    // SAFETY: `TilePixel` types have no padding and `u8` has alignment 1.
    // Callers using `T = bool` must only write `0u8`/`1u8` bytes (guaranteed by
    // `unpack_bool_bits`); all other `TilePixel` types accept any bit pattern.
    unsafe {
        std::slice::from_raw_parts_mut(
            values.as_mut_ptr().cast::<u8>(),
            std::mem::size_of_val(values),
        )
    }
}

pub(super) fn write_complex32_component_bytes(dst: &mut [u8], value: Complex32, big_endian: bool) {
    if big_endian {
        write_f32_be(dst, value.re);
        write_f32_be(&mut dst[4..], value.im);
    } else {
        write_f32_le(dst, value.re);
        write_f32_le(&mut dst[4..], value.im);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_default_tile_shape_rejects_zero_extent_and_cleans_temp_files_on_drop_and_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = dir.path().join("clean.tmp");
        let mut writer = StreamingTiledShapeWriter::create(
            &base,
            StreamedTiledShapeValueType::Float32,
            vec![StreamedTiledShapeCubeLayout::new(
                vec![2, 3],
                2,
                vec![2, 3, 2],
            )],
            4096,
            false,
        )
        .expect("create writer");
        assert!(streamed_shape_cube_temp_path(&base, 0).exists());
        // Direct Wave 7 handoff W7-3 DT-2: zero extent must be rejected.
        assert!(writer.set_default_tile_shape(vec![2, 0, 2]).is_err());
        assert!(writer.set_default_tile_shape(vec![0, 3, 2]).is_err());
        writer
            .set_default_tile_shape(vec![2, 3, 1])
            .expect("valid default tile");
        drop(writer);
        assert!(
            !streamed_shape_cube_temp_path(&base, 0).exists(),
            "dropping an unfinished writer must delete cube temp files"
        );

        // Mid-create failure (duplicate shape after cube 0 created) must clean up cube 0.
        let dup_base = dir.path().join("dup.tmp");
        let err = StreamingTiledShapeWriter::create(
            &dup_base,
            StreamedTiledShapeValueType::Float32,
            vec![
                StreamedTiledShapeCubeLayout::new(vec![2, 2], 1, vec![2, 2, 1]),
                StreamedTiledShapeCubeLayout::new(vec![2, 2], 1, vec![2, 2, 1]),
            ],
            4096,
            false,
        );
        assert!(err.is_err());
        assert!(!streamed_shape_cube_temp_path(&dup_base, 0).exists());
    }

    #[test]
    fn push_errors_are_atomic_for_row_map_budget_and_non_native_chunked_batches() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Budget allows working set + 1 row-map entry (12 bytes), NOT 2 entries (24 bytes).
        let layouts = vec![
            StreamedTiledShapeCubeLayout::new(vec![2], 2, vec![2, 1]),
            StreamedTiledShapeCubeLayout::new(vec![3], 2, vec![3, 1]),
        ];
        let (one_run_budget, _) = StreamingTiledShapeWriter::resident_bytes(
            StreamedTiledShapeValueType::Float32,
            &layouts,
            1,
        )
        .expect("resident_bytes");
        let mut writer = StreamingTiledShapeWriter::create(
            dir.path().join("atomic_budget.tmp"),
            StreamedTiledShapeValueType::Float32,
            layouts,
            one_run_budget,
            true,
        )
        .expect("create");
        writer.push_f32_row(&[2], &[1.0, 2.0]).expect("run 1");
        // Switching shape needs a 2nd row-map entry -> budget error must NOT advance rows_written.
        assert!(writer.push_f32_row(&[3], &[1.0, 2.0, 3.0]).is_err());
        assert_eq!(writer.rows_written, 1);
        assert_eq!(writer.cubes[1].rows_written, 0);
        // Continuing the first shape still extends run 1 cleanly.
        writer
            .push_f32_row(&[2], &[3.0, 4.0])
            .expect("extend run 1");
        assert_eq!(writer.rows_written, 2);

        // Non-native chunked batch exceeding capacity must commit 0 rows (not partial chunks)
        // and reject non-empty values when row_count == 0.
        let non_native_be = !cfg!(target_endian = "big");
        let big_cell = vec![2048];
        let mut big = StreamingTiledShapeWriter::create(
            dir.path().join("chunked.tmp"),
            StreamedTiledShapeValueType::Float64,
            vec![StreamedTiledShapeCubeLayout::new(
                big_cell.clone(),
                5,
                vec![2048, 2],
            )],
            1 << 20,
            non_native_be,
        )
        .expect("create chunked");
        assert!(big.push_f64_rows(&big_cell, 0, &[1.0]).is_err());
        let too_many = vec![1.0f64; 6 * 2048];
        assert!(big.push_f64_rows(&big_cell, 6, &too_many).is_err());
        assert_eq!(big.rows_written, 0);
        assert_eq!(big.cubes[0].rows_written, 0);
    }

    #[test]
    fn direct_bool_writer_and_complex_encoder_enforce_cell_shape() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tsm = dir.path().join("table.f0_TSM0");
        let reshaped_bool = Value::Array(ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[3, 2]).f(), vec![true; 6]).expect("bool"),
        ));
        let res = write_single_column_shape_cube_direct_to_file(
            &tsm,
            &[Some(&reshaped_bool)],
            &[2, 3],
            &[2, 3, 1],
            6,
            1,
            1,
            1,
            0,
            CasacoreDataType::TpBool,
            false,
            false,
        )
        .expect("direct bool preflight");
        assert!(
            res.is_none(),
            "mismatched TpBool shape must decline fast path"
        );
        assert!(
            !tsm.exists(),
            "declining fast path must not create tsm file"
        );

        let mismatched_c32 =
            ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![Complex32::new(1.0, 0.0); 2]).unwrap();
        let mut dst = vec![0u8; 16];
        assert!(
            encode_complex32_array_into_tile_row(&mut dst, &mismatched_c32, &[2, 1], true).is_err()
        );
    }
}
