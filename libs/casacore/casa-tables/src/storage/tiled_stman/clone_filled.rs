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

fn try_vec_fill<T: Copy>(len: usize, value: T, what: &str) -> Result<Vec<T>, StorageError> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).map_err(|_| {
        StorageError::FormatMismatch(format!("cannot allocate {len} elements for {what}"))
    })?;
    out.resize(len, value);
    Ok(out)
}

pub(crate) fn clone_tiled_manager_complex32_filled(
    table_path: &Path,
    source_dm_seq_nr: u32,
    target_dm_seq_nr: u32,
    target_dm_name: &str,
    expected_row_count: usize,
    fill: TiledComplex32Fill<'_>,
) -> Result<(), StorageError> {
    if source_dm_seq_nr == target_dm_seq_nr {
        return Err(StorageError::FormatMismatch(format!(
            "cannot clone tiled data manager {source_dm_seq_nr} onto itself"
        )));
    }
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
    // Atomically reserve the target header path before writing payload files so
    // an existing manager header is never overwritten or deleted on rollback.
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&target_header_path)?;
    created.record(target_header_path.clone());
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
    let expected_rows = u64::try_from(expected_row_count).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "table row count {expected_row_count} overflows u64"
        ))
    })?;
    if header.nrrow != expected_rows {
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
    let mut bytes = vec![0u8; std::mem::size_of_val(pattern)];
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
        map.push(Some(try_vec_fill(
            cube.cube_shape[2],
            u32::MAX,
            "clone fill cube row map",
        )?));
    }
    match variant {
        TiledVariant::Column { .. } => {
            if expected_row_count > 0 {
                let cube_rows = map.first_mut().and_then(Option::as_mut).ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "TiledColumnStMan missing active hypercube for non-empty table".to_string(),
                    )
                })?;
                if cube_rows.len() < expected_row_count {
                    return Err(StorageError::FormatMismatch(format!(
                        "TiledColumnStMan cube has {} rows but table requires {expected_row_count}",
                        cube_rows.len()
                    )));
                }
                cube_rows[..expected_row_count]
                    .copy_from_slice(&row_patterns[..expected_row_count]);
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
        let start_row = if interval == 0 {
            0
        } else {
            (row_map[interval - 1] as usize)
                .checked_add(1)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "TiledShapeStMan row-map start row overflows usize".to_string(),
                    )
                })?
        };
        let end_row = row_map[interval] as usize;
        if end_row >= expected_row_count || start_row > end_row {
            return Err(StorageError::FormatMismatch(
                "invalid TiledShapeStMan row-map interval".to_string(),
            ));
        }
        let cube_idx = cube_map[interval] as usize;
        if cube_idx == 0 {
            continue;
        }
        let last_pos = pos_map[interval] as usize;
        if last_pos < end_row - start_row {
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
        let start = usize::try_from(row_map[chunk]).map_err(|_| {
            StorageError::FormatMismatch("TiledDataStMan row-map start overflows usize".to_string())
        })?;
        let end = if chunk + 1 < row_map.len() {
            usize::try_from(row_map[chunk + 1]).map_err(|_| {
                StorageError::FormatMismatch(
                    "TiledDataStMan row-map end overflows usize".to_string(),
                )
            })?
        } else {
            expected_row_count
        };
        if end > expected_row_count || start > end {
            return Err(StorageError::FormatMismatch(
                "invalid TiledDataStMan row-map chunk".to_string(),
            ));
        }
        let count = end - start;
        if count == 0 {
            continue;
        }
        let cube_rows = map
            .get_mut(cube_idx)
            .and_then(Option::as_mut)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "TiledDataStMan row map references inactive cube {cube_idx}"
                ))
            })?;
        let base_pos = pos_map[chunk] as usize;
        let dest_end = base_pos.checked_add(count).ok_or_else(|| {
            StorageError::FormatMismatch("TiledDataStMan cube position overflows usize".to_string())
        })?;
        if dest_end > cube_rows.len() {
            return Err(StorageError::FormatMismatch(format!(
                "TiledDataStMan chunk rows {base_pos}..{dest_end} exceed cube rows {}",
                cube_rows.len()
            )));
        }
        cube_rows[base_pos..dest_end].copy_from_slice(&row_patterns[start..end]);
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
        let header_len = u64::try_from(file_info.length).map_err(|_| {
            StorageError::FormatMismatch(format!(
                "negative TSM file length {} in tiled header",
                file_info.length
            ))
        })?;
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
    let (bucket_size, _) = checked_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape)?;
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let row_tiles = n_rows.div_ceil(t_row);
    let total_tiles =
        checked_storage_product(&[corr_tiles, chan_tiles, row_tiles], "clone fill tiles")?;
    let total_bytes = u64::try_from(total_tiles)
        .ok()
        .and_then(|tiles| tiles.checked_mul(u64::try_from(bucket_size).ok()?))
        .ok_or_else(|| {
            StorageError::FormatMismatch("Complex32 clone fill byte size overflow".to_string())
        })?;
    file_offset.checked_add(total_bytes).ok_or_else(|| {
        StorageError::FormatMismatch("Complex32 clone fill file offset overflow".to_string())
    })?;
    let (writer, _) = writers.get_mut(&file_seq).ok_or_else(|| {
        StorageError::FormatMismatch(format!("missing TSM file {file_seq} in tiled header"))
    })?;
    writer.seek(SeekFrom::Start(file_offset))?;

    let mut uniform_tile = Vec::new();
    let mut cached_uniform_pattern: Option<Option<u32>> = None;
    let mut scratch_tile = try_vec_fill(bucket_size, 0u8, "clone fill scratch tile")?;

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
                        )?;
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

fn fill_uniform_tile_buffer(
    tile: &mut Vec<u8>,
    bucket_size: usize,
    pattern: Option<&[u8]>,
) -> Result<(), StorageError> {
    if tile.len() < bucket_size {
        tile.try_reserve_exact(bucket_size - tile.len())
            .map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "cannot allocate {bucket_size} bytes for clone fill uniform tile"
                ))
            })?;
    }
    tile.resize(bucket_size, 0);
    let Some(pattern) = pattern else {
        tile.fill(0);
        return Ok(());
    };
    for chunk in tile.chunks_exact_mut(pattern.len()) {
        chunk.copy_from_slice(pattern);
    }
    Ok(())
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
    let expected_bytes = n_corr.checked_mul(8).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "Complex32 correlation count {n_corr} overflows bytes"
        ))
    })?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn complex_header(
        seq_nr: u32,
        nrrow: u64,
        cubes: Vec<TsmCubeInfo>,
        files: Vec<Option<TsmFileInfo>>,
    ) -> TiledStManHeader {
        TiledStManHeader {
            big_endian: false,
            seq_nr,
            nrrow,
            col_data_types: vec![CasacoreDataType::TpComplex],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files,
            cubes,
        }
    }

    #[test]
    fn clone_filled_rejects_self_target_and_preserves_existing_target_header() {
        let dir = tempfile::tempdir().expect("tempdir");
        let empty_hdr = complex_header(0, 0, vec![], vec![]);
        let variant = TiledVariant::Shape {
            default_tile_shape: vec![2, 2, 1],
            nr_used_row_map: 0,
            row_map: vec![],
            cube_map: vec![],
            pos_map: vec![],
        };
        write_tiled_header(&dir.path().join("table.f0"), &variant, &empty_hdr).expect("write f0");

        let sentinel = b"existing-non-tiled-manager-header";
        let target_path = dir.path().join("table.f1");
        std::fs::write(&target_path, sentinel).expect("write sentinel f1");

        // Self-cloning must be rejected cleanly.
        let err = clone_tiled_manager_complex32_filled(
            dir.path(),
            0,
            0,
            "DATA",
            0,
            TiledComplex32Fill::UniformCorrelations(&[Complex32::new(1.0, 0.0); 2]),
        )
        .expect_err("self-clone must fail");
        assert!(err.to_string().contains("onto itself"), "{err}");

        // Target header already present must not be overwritten or deleted on error.
        let err = clone_tiled_manager_complex32_filled(
            dir.path(),
            0,
            1,
            "MODEL_DATA",
            0,
            TiledComplex32Fill::UniformCorrelations(&[Complex32::new(1.0, 0.0); 2]),
        )
        .expect_err("pre-existing target header must fail");
        assert!(matches!(err, StorageError::Io(_)), "{err}");
        assert_eq!(
            std::fs::read(&target_path).expect("sentinel preserved"),
            sentinel
        );
    }

    #[test]
    fn clone_filled_rejects_non_monotonic_dummy_intervals_and_data_truncation() {
        let mut map = vec![None, Some(vec![u32::MAX; 4])];
        let row_patterns = [0u32, 0, 0, 0];
        // Interval 1 is dummy cube 0 with a regressing end_row (2 -> 1 -> 3).
        let err = populate_shape_cube_patterns(
            &mut map,
            3,
            &[2, 1, 3],
            &[1, 0, 1],
            &[2, 0, 3],
            4,
            &row_patterns,
        )
        .expect_err("non-monotonic dummy interval must fail");
        assert!(err.to_string().contains("interval"), "{err}");

        // TiledDataStMan chunk exceeding cube rows must fail instead of truncating.
        let mut data_map = vec![Some(vec![u32::MAX; 2])];
        let err = populate_data_cube_patterns(&mut data_map, &[0], &[0], &[1], 3, &[0, 0, 0])
            .expect_err("data chunk overflowing cube must fail");
        assert!(err.to_string().contains("exceed cube rows"), "{err}");

        // TiledDataStMan chunk referencing an inactive cube must fail.
        let mut inactive_map = vec![None];
        let err = populate_data_cube_patterns(&mut inactive_map, &[0], &[0], &[0], 2, &[0, 0])
            .expect_err("inactive data cube must fail");
        assert!(err.to_string().contains("inactive cube"), "{err}");
    }

    #[test]
    fn clone_filled_rejects_overflowing_tile_shape_and_huge_n_corr() {
        let cube = TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![2, 2, 2],
            tile_shape: vec![1 << 22, 1 << 22, 1 << 22],
            file_seq_nr: 0,
            file_offset: 0,
        };
        let patterns = vec![encode_pattern_bytes(&[Complex32::new(1.0, 0.0); 2], false)];
        let mut writers = BTreeMap::new();
        let err = write_filled_cube(
            &TiledVariant::Column {
                default_tile_shape: vec![2, 2, 2],
            },
            &cube,
            &patterns,
            None,
            &mut writers,
        )
        .expect_err("overflowing tile shape must fail");
        assert!(err.to_string().contains("overflow"), "{err}");

        let err = validate_cube_pattern_lengths(usize::MAX, &patterns, None)
            .expect_err("overflowing n_corr*8 must fail");
        assert!(err.to_string().contains("overflow"), "{err}");
    }
}
