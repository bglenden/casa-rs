// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) struct TileReadSessionFile {
    pub(super) file: DataFile,
    pub(super) file_position: u64,
}

/// Reusable file-descriptor, read-ahead, and recent-tile cache for repeated
/// typed tiled reads against a single immutable table generation.
///
/// A session keeps at most one streaming read-ahead buffer (bounded by
/// `STREAMING_TILED_READ_AHEAD_BYTES`) and one streamed-tile scratch buffer,
/// plus open handles keyed by `(dm_seq_nr, file_seq_nr)`. If reused on a
/// different table path, its cached handles and tiles are cleared first.
#[derive(Default)]
pub struct TileReadSession {
    table_path: Option<PathBuf>,
    generation: Option<TableCacheGeneration>,
    manager_ids: std::collections::HashMap<u32, u64>,
    pub(super) files: std::collections::HashMap<(u32, u32), TileReadSessionFile>,
    read_ahead_key: Option<(u32, u32)>,
    read_ahead_start: u64,
    read_ahead_len: usize,
    read_ahead: Vec<u8>,
    pub(super) streamed_tile: Vec<u8>,
    pub(super) packed_scratch: Vec<u8>,
    pub(super) recent_tiles: Vec<(SharedTileKey, Arc<[u8]>)>,
}

impl TileReadSession {
    /// Creates an empty reusable tiled read session.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Drops all cached file handles, buffers, and recent tiles.
    pub fn clear(&mut self) {
        self.table_path = None;
        self.generation = None;
        self.manager_ids.clear();
        self.files.clear();
        self.read_ahead_key = None;
        self.read_ahead_start = 0;
        self.read_ahead_len = 0;
        self.read_ahead = Vec::new();
        self.streamed_tile = Vec::new();
        self.packed_scratch = Vec::new();
        self.recent_tiles.clear();
    }

    fn bind_table(&mut self, table_path: &Path) {
        let generation_stale = self
            .generation
            .is_some_and(|generation| !generation.is_current());
        if self.table_path.as_deref() != Some(table_path) || generation_stale {
            self.manager_ids.clear();
            self.files.clear();
            self.read_ahead_key = None;
            self.read_ahead_start = 0;
            self.read_ahead_len = 0;
            self.recent_tiles.clear();
            self.table_path = Some(table_path.to_path_buf());
            self.generation = TableCacheGeneration::capture(table_path);
        }
    }

    fn manager_id(&mut self, table_path: &Path, sequence: u32) -> u64 {
        self.bind_table(table_path);
        if let Some(&id) = self.manager_ids.get(&sequence) {
            return id;
        }
        let table_path = shared_cache::tile_cache_table_path(table_path);
        let mut cache = SHARED_TILE_CACHE
            .lock()
            .expect("shared tile cache lock poisoned");
        let id = cache.manager_id(&table_path, sequence);
        self.manager_ids.insert(sequence, id);
        id
    }

    fn file(
        &mut self,
        table_path: &Path,
        dm_seq_nr: u32,
        file_seq_nr: u32,
    ) -> Result<&mut TileReadSessionFile, StorageError> {
        self.bind_table(table_path);
        match self.files.entry((dm_seq_nr, file_seq_nr)) {
            std::collections::hash_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
                let file = DataFile::open(&path).map_err(|err| {
                    StorageError::FormatMismatch(format!("cannot read {}: {err}", path.display()))
                })?;
                Ok(entry.insert(TileReadSessionFile {
                    file,
                    file_position: 0,
                }))
            }
        }
    }

    pub(super) fn packed_file(
        &mut self,
        table_path: &Path,
        dm_seq_nr: u32,
        file_seq_nr: u32,
    ) -> Result<(&mut DataFile, &mut Vec<u8>), StorageError> {
        self.file(table_path, dm_seq_nr, file_seq_nr)?;
        let session_file = self
            .files
            .get_mut(&(dm_seq_nr, file_seq_nr))
            .expect("session file opened above");
        #[cfg(not(unix))]
        {
            session_file.file_position = u64::MAX;
        }
        Ok((&mut session_file.file, &mut self.packed_scratch))
    }

    #[allow(clippy::too_many_arguments)]
    fn read_tile_streamed(
        &mut self,
        table_path: &Path,
        dm_seq_nr: u32,
        file_seq_nr: u32,
        file_pos: u64,
        dst: &mut [u8],
        file_tile_bytes: usize,
        useful_read_ahead_bytes: usize,
        dt: CasacoreDataType,
        tile_nelem: usize,
        needs_swap: bool,
        swap_size: usize,
    ) -> Result<(), StorageError> {
        self.bind_table(table_path);
        let file_key = (dm_seq_nr, file_seq_nr);
        if let std::collections::hash_map::Entry::Vacant(entry) = self.files.entry(file_key) {
            let path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
            let file = DataFile::open(&path).map_err(|err| {
                StorageError::FormatMismatch(format!("cannot read {}: {err}", path.display()))
            })?;
            entry.insert(TileReadSessionFile {
                file,
                file_position: 0,
            });
        }
        let file_end = file_pos
            .checked_add(file_tile_bytes as u64)
            .ok_or_else(|| StorageError::FormatMismatch("tile read offset overflow".to_string()))?;
        let read_ahead_end = self
            .read_ahead_start
            .saturating_add(self.read_ahead_len as u64);
        let hit = self.read_ahead_key == Some(file_key)
            && file_pos >= self.read_ahead_start
            && file_end <= read_ahead_end;
        if !hit {
            let session_file = self
                .files
                .get_mut(&file_key)
                .expect("session file inserted above");
            if session_file.file_position != file_pos {
                session_file
                    .file
                    .seek(SeekFrom::Start(file_pos))
                    .inspect_err(|_| {
                        self.read_ahead_key = None;
                        self.read_ahead_len = 0;
                        session_file.file_position = u64::MAX;
                    })?;
            }
            // Prefetch only the contiguous selected tile run. The next row
            // tile may start at a different channel or may not be selected.
            let read_ahead_bytes = STREAMING_TILED_READ_AHEAD_BYTES
                .min(useful_read_ahead_bytes)
                .max(file_tile_bytes);
            if read_ahead_bytes > self.read_ahead.capacity() {
                // The next window replaces the preceding one. Release it
                // before allocating and avoid geometric capacity growth.
                self.read_ahead = Vec::new();
                self.read_ahead.reserve_exact(read_ahead_bytes);
            }
            if self.read_ahead.len() < read_ahead_bytes {
                self.read_ahead.resize(read_ahead_bytes, 0);
            }
            let mut bytes_read = 0usize;
            while bytes_read < read_ahead_bytes {
                let read = match session_file
                    .file
                    .read(&mut self.read_ahead[bytes_read..read_ahead_bytes])
                {
                    Ok(n) => n,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        // A failed refill can overwrite the previous window and
                        // leave the file at a different offset (e.g. a MultiFile CRC error).
                        self.read_ahead_key = None;
                        self.read_ahead_len = 0;
                        session_file.file_position = u64::MAX;
                        return Err(err.into());
                    }
                };
                if read == 0 {
                    break;
                }
                #[cfg(test)]
                STREAMED_READ_COUNTS.with(|counts| {
                    let (calls, bytes) = counts.get();
                    counts.set((calls + 1, bytes + read));
                });
                bytes_read += read;
            }
            self.read_ahead_key = Some(file_key);
            self.read_ahead_start = file_pos;
            self.read_ahead_len = bytes_read;
            session_file.file_position = file_pos.saturating_add(bytes_read as u64);
            if bytes_read < file_tile_bytes {
                self.read_ahead_key = None;
                self.read_ahead_len = 0;
                return Err(StorageError::FormatMismatch(format!(
                    "short tiled read at byte {file_pos}: expected {file_tile_bytes} bytes, found {bytes_read}"
                )));
            }
        }
        let buffered_start = usize::try_from(file_pos - self.read_ahead_start)
            .map_err(|_| StorageError::FormatMismatch("tile buffer offset overflow".to_string()))?;
        let buffered = &self.read_ahead[buffered_start..buffered_start + file_tile_bytes];
        if dt != CasacoreDataType::TpBool {
            dst.copy_from_slice(buffered);
            if needs_swap {
                swap_bytes_inplace(dst, swap_size);
            }
        } else {
            debug_assert_eq!(dst.len(), tile_nelem);
            unpack_bool_bits(buffered, dst);
        }
        Ok(())
    }

    fn recent_tile(&self, key: &SharedTileKey) -> Option<Arc<[u8]>> {
        self.recent_tiles
            .iter()
            .find_map(|(recent_key, data)| (recent_key == key).then(|| Arc::clone(data)))
    }

    fn remember_tile(&mut self, key: SharedTileKey, data: Arc<[u8]>) {
        if let Some(position) = self
            .recent_tiles
            .iter()
            .position(|(recent_key, _)| recent_key == &key)
        {
            let entry = self.recent_tiles.remove(position);
            self.recent_tiles.push(entry);
            return;
        }
        if self.recent_tiles.len() >= TILE_READ_SESSION_RECENT_TILE_COUNT {
            self.recent_tiles.remove(0);
        }
        self.recent_tiles.push((key, data));
    }
}

fn checked_cube_tile_position(
    cube: &TsmCubeInfo,
    tile_index: usize,
    bucket_size: usize,
    col_offset_in_tile: usize,
) -> Result<(u32, u64), StorageError> {
    let file_seq_nr = u32::try_from(cube.file_seq_nr).map_err(|_| {
        StorageError::FormatMismatch(format!("negative tiled file_seq_nr: {}", cube.file_seq_nr))
    })?;
    let base_offset = u64::try_from(cube.file_offset).map_err(|_| {
        StorageError::FormatMismatch(format!("negative tiled file_offset: {}", cube.file_offset))
    })?;
    let tile_offset = (tile_index as u64)
        .checked_mul(bucket_size as u64)
        .and_then(|off| base_offset.checked_add(off))
        .and_then(|off| off.checked_add(col_offset_in_tile as u64))
        .ok_or_else(|| StorageError::FormatMismatch("tile file offset overflow".into()))?;
    Ok((file_seq_nr, tile_offset))
}

fn checked_tile_sizes(
    tile_shape: &[usize],
    dt: CasacoreDataType,
) -> Result<(usize, usize, usize, usize), StorageError> {
    let elem_size = tile_element_size(dt);
    if elem_size == 0 {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported tiled column element type: {dt:?}"
        )));
    }
    let tile_nelem = checked_storage_product(tile_shape, "tile elements")?;
    let tile_bytes = tile_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("unpacked tile byte size overflow".into()))?;
    let file_tile_bytes = match dt {
        CasacoreDataType::TpBool => tile_nelem.div_ceil(8),
        _ => tile_bytes,
    };
    let swap_size = match dt {
        CasacoreDataType::TpComplex => 4,
        CasacoreDataType::TpDComplex => 8,
        _ => elem_size,
    };
    Ok((tile_nelem, tile_bytes, file_tile_bytes, swap_size))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_streamed_column_tile(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    cube: &TsmCubeInfo,
    bucket_size: usize,
    col_offset_in_tile: usize,
    dt: CasacoreDataType,
    tile_index: usize,
    contiguous_tiles: usize,
    session: &mut TileReadSession,
    tile: &mut Vec<u8>,
) -> Result<(), StorageError> {
    let (tile_nelem, tile_bytes, file_tile_bytes, swap_size) =
        checked_tile_sizes(&cube.tile_shape, dt)?;
    let useful_read_ahead_bytes = read_ahead_span(contiguous_tiles, bucket_size, file_tile_bytes)
        .ok_or_else(|| {
        StorageError::FormatMismatch("selected tile run size overflow".into())
    })?;
    let needs_swap = header.big_endian != cfg!(target_endian = "big") && swap_size > 1;
    let (file_seq_nr, file_pos) =
        checked_cube_tile_position(cube, tile_index, bucket_size, col_offset_in_tile)?;
    if tile_bytes > tile.capacity() {
        *tile = Vec::new();
        tile.reserve_exact(tile_bytes);
    }
    tile.resize(tile_bytes, 0);
    session.read_tile_streamed(
        table_path,
        dm_seq_nr,
        file_seq_nr,
        file_pos,
        tile,
        file_tile_bytes,
        useful_read_ahead_bytes,
        dt,
        tile_nelem,
        needs_swap,
        swap_size,
    )
}

pub(super) fn read_ahead_span(
    tiles: usize,
    bucket_bytes: usize,
    column_tile_bytes: usize,
) -> Option<usize> {
    let additional_tiles = tiles.checked_sub(1)?;
    // A bucket can contain large tiles from other columns. Read ahead only
    // when the buffer can reach the end of a second tile of this column.
    if bucket_bytes > STREAMING_TILED_READ_AHEAD_BYTES.saturating_sub(column_tile_bytes) {
        return Some(column_tile_bytes);
    }
    let cap = STREAMING_TILED_READ_AHEAD_BYTES.max(column_tile_bytes);
    Some(
        additional_tiles
            .saturating_mul(bucket_bytes)
            .saturating_add(column_tile_bytes)
            .min(cap),
    )
}

/// The byte order of a shared tile's pixels: [`load_shared_column_tile`]
/// and [`load_streamed_column_tile`] swap a tile to the host's order as
/// they read it, so its pixels decode in that order, not the manager's.
pub(super) const SHARED_TILE_BIG_ENDIAN: bool = cfg!(target_endian = "big");

#[allow(clippy::too_many_arguments)]
pub(super) fn load_shared_column_tile(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    cube_idx: usize,
    cube: &TsmCubeInfo,
    target_col_idx: usize,
    bucket_size: usize,
    col_offset_in_tile: usize,
    dt: CasacoreDataType,
    tile_index: usize,
    session: &mut TileReadSession,
) -> Result<Arc<[u8]>, StorageError> {
    let manager_id = session.manager_id(table_path, dm_seq_nr);
    let (tile_nelem, tile_bytes, file_tile_bytes, swap_size) =
        checked_tile_sizes(&cube.tile_shape, dt)?;
    let key = SharedTileKey {
        manager_id,
        cube_idx,
        target_col_idx,
        tile_index,
        is_bool: dt == CasacoreDataType::TpBool,
        tile_nelem,
    };
    if let Some(hit) = session.recent_tile(&key) {
        return Ok(hit);
    }
    if let Some(hit) = SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned")
        .get(&key)
    {
        session.remember_tile(key, Arc::clone(&hit));
        return Ok(hit);
    }

    let needs_swap = header.big_endian != cfg!(target_endian = "big") && swap_size > 1;
    let (file_seq_nr, file_pos) =
        checked_cube_tile_position(cube, tile_index, bucket_size, col_offset_in_tile)?;
    let session_file = session.file(table_path, dm_seq_nr, file_seq_nr)?;
    let mut tile = vec![0u8; tile_bytes];
    // Mark tracked cursor unknown before seeking/reading so a mid-read error
    // cannot leave `file_position` stale for subsequent streamed reads.
    session_file.file_position = u64::MAX;
    read_tiled_file_tile(
        &mut session_file.file,
        file_pos,
        &mut tile,
        file_tile_bytes,
        dt,
        tile_nelem,
        needs_swap,
        swap_size,
    )?;
    session_file.file_position = file_pos.saturating_add(file_tile_bytes as u64);
    session.read_ahead_key = None;
    session.read_ahead_len = 0;
    let data: Arc<[u8]> = Arc::from(tile);
    let mut cache = SHARED_TILE_CACHE
        .lock()
        .expect("shared tile cache lock poisoned");
    if let Some(hit) = cache.get(&key) {
        session.remember_tile(key, Arc::clone(&hit));
        return Ok(hit);
    }
    let cached = cache.insert(key.clone(), data);
    session.remember_tile(key, Arc::clone(&cached));
    Ok(cached)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn reconstruct_cube_column_from_shared_tiles(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    cube_idx: usize,
    cube: &TsmCubeInfo,
    target_col_idx: usize,
    dt: CasacoreDataType,
    elem_size: usize,
    session: &mut TileReadSession,
) -> Result<Vec<u8>, StorageError> {
    let ndim = cube.cube_shape.len();
    if cube.tile_shape.len() != ndim || cube.tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "invalid tile shape {:?} for cube shape {:?}",
            cube.tile_shape, cube.cube_shape
        )));
    }
    if elem_size == 0 {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported tiled column element type: {dt:?}"
        )));
    }
    let (bucket_size, col_offsets) = checked_tile_layout(&header.col_data_types, &cube.tile_shape)?;
    let col_offset = *col_offsets.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "tiled column index {target_col_idx} out of bounds for {} columns",
            col_offsets.len()
        ))
    })?;
    let tiles_per_dim: Vec<usize> = (0..ndim)
        .map(|i| cube.cube_shape[i].div_ceil(cube.tile_shape[i]))
        .collect();
    let nr_tiles = checked_storage_product(&tiles_per_dim, "tile count")?;
    let cube_nelem = checked_storage_product(&cube.cube_shape, "cube elements")?;
    let result_bytes = cube_nelem.checked_mul(elem_size).ok_or_else(|| {
        StorageError::FormatMismatch("reconstructed cube byte size overflow".into())
    })?;

    if nr_tiles > 0 {
        let (_, _, file_tile_bytes, _) = checked_tile_sizes(&cube.tile_shape, dt)?;
        let (file_seq_nr, last_tile_start) =
            checked_cube_tile_position(cube, nr_tiles - 1, bucket_size, col_offset)?;
        let last_tile_end = last_tile_start
            .checked_add(file_tile_bytes as u64)
            .ok_or_else(|| StorageError::FormatMismatch("tile file end offset overflow".into()))?;
        let file_len = session
            .file(table_path, dm_seq_nr, file_seq_nr)?
            .file
            .len()?;
        if last_tile_end > file_len {
            return Err(StorageError::FormatMismatch(format!(
                "tile data out of bounds: need {last_tile_end} bytes but file has {file_len}"
            )));
        }
    }

    let mut result = vec![0u8; result_bytes];

    for tile_idx in 0..nr_tiles {
        let tile_pos = linear_to_nd(tile_idx, &tiles_per_dim);
        let cube_start: Vec<usize> = (0..ndim)
            .map(|d| tile_pos[d] * cube.tile_shape[d])
            .collect();
        let actual_extent: Vec<usize> = (0..ndim)
            .map(|d| std::cmp::min(cube.tile_shape[d], cube.cube_shape[d] - cube_start[d]))
            .collect();
        let tile = load_shared_column_tile(
            table_path,
            dm_seq_nr,
            header,
            cube_idx,
            cube,
            target_col_idx,
            bucket_size,
            col_offset,
            dt,
            tile_idx,
            session,
        )?;
        copy_tile_to_cube(
            tile.as_ref(),
            &cube.tile_shape,
            &mut result,
            &cube.cube_shape,
            &cube_start,
            &actual_extent,
            elem_size,
        );
    }

    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_tiled_cell_from_shared_tiles(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    cube_idx: usize,
    cube: &TsmCubeInfo,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    session: &mut TileReadSession,
) -> Result<Option<ArrayValue>, StorageError> {
    let raw = reconstruct_cube_column_from_shared_tiles(
        table_path,
        dm_seq_nr,
        header,
        cube_idx,
        cube,
        target_col_idx,
        dt,
        elem_size,
        session,
    )?;
    match decode_array_value(&raw, &cube.cube_shape, dt, SHARED_TILE_BIG_ENDIAN)? {
        Value::Array(array) => Ok(Some(array)),
        other => Err(StorageError::FormatMismatch(format!(
            "tiled cell row '{}' expected array value, found {:?}",
            col_desc.col_name,
            other.kind()
        ))),
    }
}
