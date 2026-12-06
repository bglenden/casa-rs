// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct seeded creation of a cloned `Complex32` tiled storage manager.

use std::collections::BTreeMap;

use super::*;

const CLONE_FILL_BUFFER_BYTES: usize = 256 * 1024;

/// Constant per-row correlation seed pattern for cloning a single-column
/// `Complex32` tiled storage manager without copying source `.tsm` files.
#[doc(hidden)]
pub enum TiledComplex32Fill<'a> {
    /// Repeat one correlation vector across all channels of every row.
    UniformCorrelations(&'a [Complex32]),
    /// Repeat `patterns[row_patterns[row] as usize]` across all channels of `row`.
    PerRowCorrelations {
        /// Distinct correlation seed patterns (axis 0 = correlation).
        patterns: &'a [Vec<Complex32>],
        /// Pattern index in `patterns` for each physical table row.
        row_patterns: &'a [u32],
    },
}

struct CreatedFiles(Vec<PathBuf>);

impl CreatedFiles {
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

impl Drop for CreatedFiles {
    fn drop(&mut self) {
        for path in self.0.drain(..) {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) fn clone_tiled_manager_complex32_filled(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    target_dm_name: &str,
    expected_row_count: usize,
    fill: TiledComplex32Fill<'_>,
) -> Result<(), StorageError> {
    let source_header_path = table_path.join(format!("table.f{source_dm_seq_nr}"));
    let target_header_path = table_path.join(format!("table.f{target_dm_seq_nr}"));
    let (variant, mut header) = read_tiled_header(&source_header_path)?;
    validate_source_header(&header, source_dm_seq_nr, expected_row_count)?;
    let encoded_patterns = encode_fill_patterns(&fill, expected_row_count, header.big_endian)?;
    let cube_row_patterns = match &fill {
        TiledComplex32Fill::UniformCorrelations(_) => None,
        TiledComplex32Fill::PerRowCorrelations { row_patterns, .. } => Some(
            build_cube_row_pattern_map(&variant, &header, expected_row_count, row_patterns)?,
        ),
    };

    let mut created = CreatedFiles::new();
    let mut writers = create_target_files(
        table_path,
        source_dm_seq_nr,
        target_dm_seq_nr,
        &header.files,
        &mut created,
    )?;
    for (cube_idx, cube) in header.cubes.iter().enumerate() {
        let row_map = cube_row_patterns
            .as_ref()
            .and_then(|all| all.get(cube_idx).and_then(Option::as_deref));
        write_filled_cube(&variant, cube, &encoded_patterns, row_map, &mut writers)?;
    }
    finalize_target_files(writers)?;

    header.seq_nr = target_dm_seq_nr;
    header.hypercolumn_name = target_dm_name.to_string();
    created.record(target_header_path.clone());
    write_tiled_header(&target_header_path, &variant, &header)?;
    created.defuse();
    invalidate_shared_tile_cache_for_table(table_path);
    Ok(())
}

fn validate_source_header(
    header: &TiledStManHeader,
    source_dm_seq_nr: u32,
    expected_row_count: usize,
) -> Result<(), StorageError> {
    if header.col_data_types.len() != 1 {
        return Err(StorageError::UnsupportedDataManager(format!(
            "tiled data manager {source_dm_seq_nr} has {} columns; clone supports single-column managers",
            header.col_data_types.len()
        )));
    }
    if header.col_data_types[0] != CasacoreDataType::TpComplex {
        return Err(StorageError::FormatMismatch(format!(
            "tiled data manager {source_dm_seq_nr} has type {:?}; Complex32 fill requires TpComplex",
            header.col_data_types[0]
        )));
    }
    if header.nrrow != expected_row_count as u64 {
        return Err(StorageError::FormatMismatch(format!(
            "tiled data manager {source_dm_seq_nr} lists {} rows but table has {expected_row_count}",
            header.nrrow
        )));
    }
    Ok(())
}

fn encode_fill_patterns(
    fill: &TiledComplex32Fill<'_>,
    expected_row_count: usize,
    big_endian: bool,
) -> Result<Vec<Box<[u8]>>, StorageError> {
    match fill {
        TiledComplex32Fill::UniformCorrelations(pattern) => {
            Ok(vec![encode_pattern_bytes(pattern, big_endian)])
        }
        TiledComplex32Fill::PerRowCorrelations {
            patterns,
            row_patterns,
        } => {
            if row_patterns.len() != expected_row_count {
                return Err(StorageError::FormatMismatch(format!(
                    "row pattern map has {} rows but table has {expected_row_count}",
                    row_patterns.len()
                )));
            }
            if let Some((row, &pattern_idx)) = row_patterns
                .iter()
                .enumerate()
                .find(|&(_, &idx)| idx as usize >= patterns.len())
            {
                return Err(StorageError::FormatMismatch(format!(
                    "row {row} references pattern {pattern_idx} outside {} patterns",
                    patterns.len()
                )));
            }
            Ok(patterns
                .iter()
                .map(|pattern| encode_pattern_bytes(pattern, big_endian))
                .collect())
        }
    }
}

fn encode_pattern_bytes(pattern: &[Complex32], big_endian: bool) -> Box<[u8]> {
    let mut bytes = vec![0u8; pattern.len() * tile_element_size(CasacoreDataType::TpComplex)];
    for (idx, &value) in pattern.iter().enumerate() {
        write_complex32_component_bytes(&mut bytes[idx * 8..], value, big_endian);
    }
    bytes.into_boxed_slice()
}

fn normalize_cube_axes<'a>(variant: &TiledVariant, cube: &'a TsmCubeInfo) -> Cow<'a, TsmCubeInfo> {
    if matches!(variant, TiledVariant::Cell { .. }) {
        Cow::Owned(cube_with_single_row_axis(cube))
    } else {
        Cow::Borrowed(cube)
    }
}

fn build_cube_row_pattern_map(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    expected_row_count: usize,
    row_patterns: &[u32],
) -> Result<Vec<Option<Vec<u32>>>, StorageError> {
    let mut map: Vec<Option<Vec<u32>>> = Vec::with_capacity(header.cubes.len());
    for cube in &header.cubes {
        if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() || cube.cube_shape.contains(&0) {
            map.push(None);
            continue;
        }
        let cube = normalize_cube_axes(variant, cube);
        if cube.cube_shape.len() != 3 {
            return Err(StorageError::FormatMismatch(format!(
                "Complex32 fill requires 2-D cells with 3-axis hypercube, got {:?}",
                cube.cube_shape
            )));
        }
        map.push(Some(vec![u32::MAX; cube.cube_shape[2]]));
    }
    match variant {
        TiledVariant::Column { .. } => {
            if let Some(Some(cube_rows)) = map.first_mut() {
                let copy_len = cube_rows.len().min(expected_row_count);
                cube_rows[..copy_len].copy_from_slice(&row_patterns[..copy_len]);
            }
        }
        TiledVariant::Cell { .. } => {
            for (cube_opt, &pattern) in map.iter_mut().zip(row_patterns).take(expected_row_count) {
                if let Some(cube_rows) = cube_opt
                    && let Some(slot) = cube_rows.first_mut()
                {
                    *slot = pattern;
                }
            }
        }
        TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } => populate_shape_cube_patterns(
            &mut map,
            *nr_used_row_map as usize,
            row_map,
            cube_map,
            pos_map,
            expected_row_count,
            row_patterns,
        )?,
        TiledVariant::Data {
            row_map,
            cube_map,
            pos_map,
            ..
        } => populate_data_cube_patterns(
            &mut map,
            row_map,
            cube_map,
            pos_map,
            expected_row_count,
            row_patterns,
        )?,
    }
    Ok(map)
}

fn populate_shape_cube_patterns(
    map: &mut [Option<Vec<u32>>],
    interval_count: usize,
    row_map: &[u32],
    cube_map: &[u32],
    pos_map: &[u32],
    expected_row_count: usize,
    row_patterns: &[u32],
) -> Result<(), StorageError> {
    if interval_count > row_map.len()
        || interval_count > cube_map.len()
        || interval_count > pos_map.len()
    {
        return Err(StorageError::FormatMismatch(
            "invalid TiledShapeStMan row-map lengths".to_string(),
        ));
    }
    for interval in 0..interval_count {
        let cube_idx = cube_map[interval] as usize;
        if cube_idx == 0 {
            continue;
        }
        let start_row = if interval == 0 {
            0
        } else {
            row_map[interval - 1] as usize + 1
        };
        let end_row = row_map[interval] as usize;
        let last_pos = pos_map[interval] as usize;
        if end_row >= expected_row_count || start_row > end_row || last_pos < end_row - start_row {
            return Err(StorageError::FormatMismatch(
                "invalid TiledShapeStMan row-map interval".to_string(),
            ));
        }
        let cube_rows = map
            .get_mut(cube_idx)
            .and_then(Option::as_mut)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "TiledShapeStMan row map references inactive cube {cube_idx}"
                ))
            })?;
        if last_pos >= cube_rows.len() {
            return Err(StorageError::FormatMismatch(format!(
                "TiledShapeStMan position {last_pos} exceeds cube rows {}",
                cube_rows.len()
            )));
        }
        let dest_start = last_pos - (end_row - start_row);
        cube_rows[dest_start..=last_pos].copy_from_slice(&row_patterns[start_row..=end_row]);
    }
    Ok(())
}

fn populate_data_cube_patterns(
    map: &mut [Option<Vec<u32>>],
    row_map: &[u64],
    cube_map: &[u32],
    pos_map: &[u32],
    expected_row_count: usize,
    row_patterns: &[u32],
) -> Result<(), StorageError> {
    if row_map.len() > cube_map.len() || row_map.len() > pos_map.len() {
        return Err(StorageError::FormatMismatch(
            "invalid TiledDataStMan row-map lengths".to_string(),
        ));
    }
    for chunk in 0..row_map.len() {
        let cube_idx = cube_map[chunk] as usize;
        let start = row_map[chunk] as usize;
        let end = if chunk + 1 < row_map.len() {
            row_map[chunk + 1] as usize
        } else {
            expected_row_count
        };
        if end > expected_row_count || start > end {
            return Err(StorageError::FormatMismatch(
                "invalid TiledDataStMan row-map chunk".to_string(),
            ));
        }
        let Some(cube_rows) = map.get_mut(cube_idx).and_then(Option::as_mut) else {
            continue;
        };
        let base_pos = pos_map[chunk] as usize;
        let available = cube_rows.len().saturating_sub(base_pos);
        let count = (end - start).min(available);
        cube_rows[base_pos..base_pos + count].copy_from_slice(&row_patterns[start..start + count]);
    }
    Ok(())
}

fn create_target_files(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    files: &[Option<TsmFileInfo>],
    created: &mut CreatedFiles,
) -> Result<BTreeMap<u32, (BufWriter<File>, u64)>, StorageError> {
    let mut writers = BTreeMap::new();
    for file_info in files.iter().flatten() {
        let source_path = tsm_data_path(table_path, source_dm_seq_nr, file_info.seq_nr);
        let source_meta_len = std::fs::metadata(&source_path)?.len();
        let header_len = u64::try_from(file_info.length).unwrap_or(0);
        let target_len = source_meta_len.max(header_len);
        let target_path = tsm_data_path(table_path, target_dm_seq_nr, file_info.seq_nr);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&target_path)?;
        created.record(target_path);
        writers.insert(
            file_info.seq_nr,
            (
                BufWriter::with_capacity(CLONE_FILL_BUFFER_BYTES, file),
                target_len,
            ),
        );
    }
    Ok(writers)
}

fn finalize_target_files(
    writers: BTreeMap<u32, (BufWriter<File>, u64)>,
) -> Result<(), StorageError> {
    for (_seq, (writer, target_len)) in writers {
        let file = writer
            .into_inner()
            .map_err(|err| StorageError::Io(err.into_error()))?;
        if file.metadata()?.len() < target_len {
            file.set_len(target_len)?;
        }
    }
    Ok(())
}

fn write_filled_cube(
    variant: &TiledVariant,
    cube: &TsmCubeInfo,
    encoded_patterns: &[Box<[u8]>],
    row_patterns: Option<&[u32]>,
    writers: &mut BTreeMap<u32, (BufWriter<File>, u64)>,
) -> Result<(), StorageError> {
    if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() || cube.cube_shape.contains(&0) {
        return Ok(());
    }
    let cube = normalize_cube_axes(variant, cube);
    if cube.cube_shape.len() != 3 || cube.tile_shape.len() != 3 || cube.tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "Complex32 clone fill requires 2-D cells with 3-axis cube {:?} and non-zero tile {:?}",
            cube.cube_shape, cube.tile_shape
        )));
    }
    let file_seq = u32::try_from(cube.file_seq_nr).map_err(|_| {
        StorageError::FormatMismatch(format!("negative TSM file index {}", cube.file_seq_nr))
    })?;
    let file_offset = u64::try_from(cube.file_offset).map_err(|_| {
        StorageError::FormatMismatch(format!("negative TSM cube offset {}", cube.file_offset))
    })?;
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    validate_cube_pattern_lengths(n_corr, encoded_patterns, row_patterns)?;
    let (writer, _) = writers.get_mut(&file_seq).ok_or_else(|| {
        StorageError::FormatMismatch(format!("missing TSM file {file_seq} in tiled header"))
    })?;
    writer.seek(SeekFrom::Start(file_offset))?;

    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape);
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let row_tiles = n_rows.div_ceil(t_row);
    let mut uniform_tile = Vec::new();
    let mut cached_uniform_pattern: Option<Option<u32>> = None;
    let mut scratch_tile = vec![0u8; bucket_size];

    for row_tile in 0..row_tiles {
        let row_start = row_tile * t_row;
        let actual_rows = t_row.min(n_rows - row_start);
        let uniform_id = match row_patterns {
            None => Some(Some(0u32)),
            Some(rows) => {
                let first = rows[row_start];
                let first_opt = (first != u32::MAX).then_some(first);
                rows[row_start..row_start + actual_rows]
                    .iter()
                    .all(|&id| id == first)
                    .then_some(first_opt)
            }
        };
        for chan_tile in 0..chan_tiles {
            let chan_start = chan_tile * t_chan;
            let actual_chans = t_chan.min(n_chan - chan_start);
            for corr_tile in 0..corr_tiles {
                let corr_start = corr_tile * t_corr;
                let actual_corrs = t_corr.min(n_corr - corr_start);
                if let Some(pattern_id) = uniform_id
                    && corr_tiles == 1
                    && actual_corrs == t_corr
                    && actual_chans == t_chan
                    && actual_rows == t_row
                {
                    if cached_uniform_pattern != Some(pattern_id) {
                        fill_uniform_tile_buffer(
                            &mut uniform_tile,
                            bucket_size,
                            pattern_id.map(|id| &*encoded_patterns[id as usize]),
                        );
                        cached_uniform_pattern = Some(pattern_id);
                    }
                    writer.write_all(&uniform_tile)?;
                    continue;
                }
                scratch_tile.fill(0);
                fill_general_tile_buffer(
                    &mut scratch_tile,
                    &[t_corr, t_chan],
                    [
                        corr_start,
                        actual_corrs,
                        actual_chans,
                        row_start,
                        actual_rows,
                    ],
                    encoded_patterns,
                    row_patterns,
                );
                writer.write_all(&scratch_tile)?;
            }
        }
    }
    Ok(())
}

fn fill_uniform_tile_buffer(tile: &mut Vec<u8>, bucket_size: usize, pattern: Option<&[u8]>) {
    tile.resize(bucket_size, 0);
    let Some(pattern) = pattern else {
        tile.fill(0);
        return;
    };
    for chunk in tile.chunks_exact_mut(pattern.len()) {
        chunk.copy_from_slice(pattern);
    }
}

fn fill_general_tile_buffer(
    tile: &mut [u8],
    tile_axes: &[usize; 2],
    bounds: [usize; 5],
    encoded_patterns: &[Box<[u8]>],
    row_patterns: Option<&[u32]>,
) {
    let [t_corr, t_chan] = *tile_axes;
    let [
        corr_start,
        actual_corrs,
        actual_chans,
        row_start,
        actual_rows,
    ] = bounds;
    let corr_byte_start = corr_start * 8;
    let corr_bytes = actual_corrs * 8;
    for local_row in 0..actual_rows {
        let pattern_id = match row_patterns {
            None => 0usize,
            Some(rows) => {
                let id = rows[row_start + local_row];
                if id == u32::MAX {
                    continue;
                }
                id as usize
            }
        };
        let pattern = &encoded_patterns[pattern_id][corr_byte_start..corr_byte_start + corr_bytes];
        for local_chan in 0..actual_chans {
            let dst = ((local_row * t_chan + local_chan) * t_corr) * 8;
            tile[dst..dst + corr_bytes].copy_from_slice(pattern);
        }
    }
}

fn validate_cube_pattern_lengths(
    n_corr: usize,
    encoded_patterns: &[Box<[u8]>],
    row_patterns: Option<&[u32]>,
) -> Result<(), StorageError> {
    let expected_bytes = n_corr * 8;
    match row_patterns {
        None => {
            if encoded_patterns[0].len() != expected_bytes {
                return Err(StorageError::FormatMismatch(format!(
                    "Complex32 seed has {} correlations but cube requires {n_corr}",
                    encoded_patterns[0].len() / 8
                )));
            }
        }
        Some(rows) => {
            let mut checked = vec![false; encoded_patterns.len()];
            for &id in rows {
                if id == u32::MAX {
                    continue;
                }
                let idx = id as usize;
                if !checked[idx] {
                    if encoded_patterns[idx].len() != expected_bytes {
                        return Err(StorageError::FormatMismatch(format!(
                            "Complex32 seed has {} correlations but cube requires {n_corr}",
                            encoded_patterns[idx].len() / 8
                        )));
                    }
                    checked[idx] = true;
                }
            }
        }
    }
    Ok(())
}
