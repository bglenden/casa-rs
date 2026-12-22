// SPDX-License-Identifier: LGPL-3.0-or-later
//! Coalesced contiguous tile-run I/O and direct in-place full-row patchers for
//! single-column `TiledShapeStMan` and `TiledColumnStMan` `Float32` (1-D/2-D)
//! and `Bool` (2-D) columns.

use std::collections::BTreeMap;
use std::ops::Range;

use super::columns::{ShapeRowMapping, shape_row_location};
use super::slice_patch::{RowPatch, resolve_header};
use super::*;
use crate::storage::canonical::write_bool_bits_from_bytes;

/// Maximum contiguous byte span read or written in a single coalesced tile run.
pub(crate) const MAX_COALESCED_RUN_BYTES: usize = 8 * 1024 * 1024;

/// A single queued tile inside [`TileRunWriter`].
struct QueuedTile<T> {
    tile_idx: usize,
    can_skip_read: bool,
    item: T,
}

/// Persistent open `.tsm` file handles and reusable coalesced-run buffer for
/// multi-batch in-place tiled column patching.
#[doc(hidden)]
#[derive(Default)]
pub struct TiledPatchFileCache {
    table_path: Option<PathBuf>,
    files: HashMap<(u32, u32), (File, u64)>,
    run_buf: Vec<u8>,
}

impl std::fmt::Debug for TiledPatchFileCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TiledPatchFileCache")
            .field("table_path", &self.table_path)
            .field("open_files", &self.files.len())
            .field("run_buf_cap", &self.run_buf.capacity())
            .finish()
    }
}

impl TiledPatchFileCache {
    /// Create an empty cache with no open file handles.
    pub fn new() -> Self {
        Self::default()
    }

    /// Close all cached `.tsm` file handles and release the run buffer.
    pub fn clear(&mut self) {
        self.files.clear();
        self.table_path = None;
        self.run_buf = Vec::new();
    }

    /// Release the scratch run buffer while keeping open `.tsm` file handles.
    pub(crate) fn release_run_buf(&mut self) {
        self.run_buf = Vec::new();
    }

    pub(super) fn open_tsm_file(
        &mut self,
        table_path: &Path,
        dm_seq_nr: u32,
        file_seq_nr: u32,
    ) -> Result<(&mut File, &mut u64, &mut Vec<u8>), StorageError> {
        if self.table_path.as_deref() != Some(table_path) {
            self.files.clear();
            self.table_path = Some(table_path.to_path_buf());
        }
        let key = (dm_seq_nr, file_seq_nr);
        if let std::collections::hash_map::Entry::Vacant(entry) = self.files.entry(key) {
            let tsm_path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
            let file = OpenOptions::new().read(true).write(true).open(&tsm_path)?;
            let len = file.metadata()?.len();
            entry.insert((file, len));
        }
        let (file, len) = self.files.get_mut(&key).expect("just inserted");
        Ok((file, len, &mut self.run_buf))
    }
}

pub(super) fn with_tsm_file<R>(
    cache: Option<&mut TiledPatchFileCache>,
    table_path: &Path,
    dm_seq_nr: u32,
    file_seq_nr: u32,
    f: impl FnOnce(&mut File, &mut u64, &mut Vec<u8>) -> Result<R, StorageError>,
) -> Result<R, StorageError> {
    if let Some(cache) = cache {
        let (file, file_len, run_buf) = cache.open_tsm_file(table_path, dm_seq_nr, file_seq_nr)?;
        f(file, file_len, run_buf)
    } else {
        let tsm_path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
        let mut file = OpenOptions::new().read(true).write(true).open(&tsm_path)?;
        let mut file_len = file.metadata()?.len();
        let mut run_buf = Vec::new();
        f(&mut file, &mut file_len, &mut run_buf)
    }
}

enum TileRunTarget<'a> {
    Owned {
        file: File,
        run_buf: Vec<u8>,
    },
    Borrowed {
        file: &'a mut File,
        file_len: &'a mut u64,
        run_buf: &'a mut Vec<u8>,
    },
}

/// Groups consecutive touched tiles (ascending `tile_idx`, matching
/// `can_skip_read`, bounded by [`MAX_COALESCED_RUN_BYTES`]) into single
/// contiguous `seek + read_exact` / `seek + write_all` operations.
pub(super) struct TileRunWriter<'a, T> {
    target: TileRunTarget<'a>,
    file_offset: u64,
    bucket_size: usize,
    max_run_tiles: usize,
    run: Vec<QueuedTile<T>>,
}

impl<T> TileRunWriter<'static, T> {
    pub(super) fn new(
        file: File,
        file_offset: u64,
        bucket_size: usize,
        max_run_bytes: usize,
    ) -> Self {
        Self::with_target(
            TileRunTarget::Owned {
                file,
                run_buf: Vec::new(),
            },
            file_offset,
            bucket_size,
            max_run_bytes,
        )
    }
}

impl<'a, T> TileRunWriter<'a, T> {
    pub(super) fn with_borrowed(
        file: &'a mut File,
        file_len: &'a mut u64,
        run_buf: &'a mut Vec<u8>,
        file_offset: u64,
        bucket_size: usize,
        max_run_bytes: usize,
    ) -> Self {
        Self::with_target(
            TileRunTarget::Borrowed {
                file,
                file_len,
                run_buf,
            },
            file_offset,
            bucket_size,
            max_run_bytes,
        )
    }

    fn with_target(
        target: TileRunTarget<'a>,
        file_offset: u64,
        bucket_size: usize,
        max_run_bytes: usize,
    ) -> Self {
        let limit = if max_run_bytes == 0 {
            MAX_COALESCED_RUN_BYTES
        } else {
            max_run_bytes
        };
        let max_run_tiles = limit.checked_div(bucket_size).unwrap_or(1).max(1);
        Self {
            target,
            file_offset,
            bucket_size,
            max_run_tiles,
            run: Vec::with_capacity(max_run_tiles.min(128)),
        }
    }

    pub(super) fn push(
        &mut self,
        tile_idx: usize,
        can_skip_read: bool,
        item: T,
        patch: &mut impl FnMut(T, bool, &mut [u8]),
    ) -> Result<(), StorageError> {
        let can_merge = self.run.last().is_some_and(|prev| {
            tile_idx == prev.tile_idx + 1
                && can_skip_read == prev.can_skip_read
                && self.run.len() < self.max_run_tiles
        });
        if !self.run.is_empty() && !can_merge {
            self.flush(patch)?;
        }
        self.run.push(QueuedTile {
            tile_idx,
            can_skip_read,
            item,
        });
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        patch: &mut impl FnMut(T, bool, &mut [u8]),
    ) -> Result<(), StorageError> {
        if !self.run.is_empty() {
            self.flush(patch)?;
        }
        Ok(())
    }

    fn flush(&mut self, patch: &mut impl FnMut(T, bool, &mut [u8])) -> Result<(), StorageError> {
        let count = self.run.len();
        let first = &self.run[0];
        let run_start = self.file_offset + (first.tile_idx * self.bucket_size) as u64;
        let skip_read = first.can_skip_read;
        let byte_len = count * self.bucket_size;
        let (file, file_len_opt, run_buf) = match &mut self.target {
            TileRunTarget::Owned { file, run_buf } => (file, None, run_buf),
            TileRunTarget::Borrowed {
                file,
                file_len,
                run_buf,
            } => (&mut **file, Some(&mut **file_len), &mut **run_buf),
        };
        if run_buf.len() < byte_len {
            run_buf.resize(byte_len, 0);
        }
        let buf = &mut run_buf[..byte_len];
        if !skip_read {
            file.seek(SeekFrom::Start(run_start))?;
            file.read_exact(buf)?;
        }
        for (slot, queued) in self.run.drain(..).enumerate() {
            let start = slot * self.bucket_size;
            let end = start + self.bucket_size;
            patch(queued.item, skip_read, &mut buf[start..end]);
        }
        file.seek(SeekFrom::Start(run_start))?;
        file.write_all(buf)?;
        if let Some(file_len) = file_len_opt {
            let run_end = run_start + byte_len as u64;
            if run_end > *file_len {
                *file_len = run_end;
            }
        }
        Ok(())
    }
}

/// Partition `cube_patches` by row tile in ascending `row_tile_idx` order.
/// Avoids copying or sorting when `cube_patches` already has strictly
/// ascending `pos_in_cube`.
pub(super) fn partition_row_tiles(
    cube_patches: &[RowPatch],
    t_row: usize,
) -> (Vec<RowPatch>, Vec<(usize, Range<usize>)>) {
    let ordered = if cube_patches
        .windows(2)
        .all(|pair| pair[0].pos_in_cube < pair[1].pos_in_cube)
    {
        Vec::new()
    } else {
        let mut sorted = cube_patches.to_vec();
        sorted.sort_by_key(|patch| patch.pos_in_cube);
        sorted
    };
    let slice = if ordered.is_empty() {
        cube_patches
    } else {
        ordered.as_slice()
    };
    let mut groups = Vec::new();
    let mut start = 0;
    while start < slice.len() {
        let row_tile = slice[start].pos_in_cube / t_row;
        let mut end = start + 1;
        while end < slice.len() && slice[end].pos_in_cube / t_row == row_tile {
            end += 1;
        }
        groups.push((row_tile, start..end));
        start = end;
    }
    (ordered, groups)
}

#[derive(Clone, Copy)]
struct FullTileWork {
    row_tile_idx: usize,
    row_range_idx: usize,
    chan_tile: usize,
    corr_tile: usize,
}

fn check_patch_len(
    cell_elems: usize,
    rows: usize,
    actual: usize,
    label: &str,
) -> Result<(), StorageError> {
    let Some(expected) = cell_elems.checked_mul(rows) else {
        return Err(StorageError::FormatMismatch(format!(
            "tiled {label} patch size overflowed"
        )));
    };
    if actual != expected {
        return Err(StorageError::FormatMismatch(format!(
            "tiled {label} patch expected {expected} samples, got {actual}"
        )));
    }
    Ok(())
}

fn valid_target_cube_1d(cube: &TsmCubeInfo, expected_len: usize) -> bool {
    cube.file_seq_nr >= 0
        && cube.file_offset >= 0
        && cube.cube_shape.len() == 2
        && cube.tile_shape.len() == 2
        && !cube.tile_shape.contains(&0)
        && cube.cube_shape[0] == expected_len
}

type CubeRowPatches = Vec<(TsmCubeInfo, Vec<RowPatch>)>;

fn group_present_by_cube_1d(
    dm_type_name: &str,
    variant: &TiledVariant,
    header: &TiledStManHeader,
    present: impl Iterator<Item = (usize, usize)>,
    cell_len: usize,
    sample_limit: usize,
) -> Result<Option<CubeRowPatches>, StorageError> {
    let mut by_cube: BTreeMap<usize, Vec<RowPatch>> = BTreeMap::new();
    match (dm_type_name, variant) {
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let Some(cube) = header.cubes.first() else {
                return Ok(None);
            };
            if !valid_target_cube_1d(cube, cell_len) {
                return Ok(None);
            }
            let row_limit = cube.cube_shape[1];
            let mut rows = Vec::new();
            for (sample, row_idx) in present {
                if row_idx >= row_limit || sample >= sample_limit {
                    return Ok(None);
                }
                rows.push(RowPatch {
                    sample,
                    pos_in_cube: row_idx,
                });
            }
            by_cube.insert(0, rows);
        }
        (
            "TiledShapeStMan",
            TiledVariant::Shape {
                nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
                ..
            },
        ) => {
            if *nr_used_row_map == 0 {
                return Ok(None);
            }
            let mapping = ShapeRowMapping {
                nr_used_row_map: *nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
            };
            for (sample, row_idx) in present {
                if sample >= sample_limit {
                    return Ok(None);
                }
                let Some((cube_idx, pos_in_cube)) = shape_row_location(header, &mapping, row_idx)?
                else {
                    return Ok(None);
                };
                let cube = &header.cubes[cube_idx];
                if !valid_target_cube_1d(cube, cell_len) || pos_in_cube >= cube.cube_shape[1] {
                    return Ok(None);
                }
                by_cube.entry(cube_idx).or_default().push(RowPatch {
                    sample,
                    pos_in_cube,
                });
            }
        }
        _ => return Ok(None),
    }
    Ok(Some(
        by_cube
            .into_iter()
            .map(|(cube_idx, rows)| (header.cubes[cube_idx].clone(), rows))
            .collect(),
    ))
}

fn prepare_2d_patch_cubes(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    expected_dt: CasacoreDataType,
    rows: &[usize],
    cell_shape: [usize; 2],
) -> Result<Option<(bool, CubeRowPatches)>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan")
        || cell_shape[0] == 0
        || cell_shape[1] == 0
    {
        return Ok(None);
    }
    if rows.is_empty() {
        return Ok(Some((false, Vec::new())));
    }
    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    if header.col_data_types.as_slice() != [expected_dt] {
        return Ok(None);
    }
    let Some(cubes) = super::slice_patch::group_present_by_cube(
        dm_type_name,
        variant,
        header,
        rows.iter().copied().enumerate(),
        cell_shape[0],
        cell_shape[1],
        rows.len(),
    )?
    else {
        return Ok(None);
    };
    Ok(Some((header.big_endian, cubes)))
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 2-D `Float32` columns (e.g. `WEIGHT_SPECTRUM`).
pub(crate) struct PreparedTiledFloat32RowsPatch {
    table_path: PathBuf,
    dm_seq_nr: u32,
    big_endian: bool,
    cell_shape: [usize; 2],
    expected_rows: usize,
    max_run_bytes: usize,
    cubes: Vec<(TsmCubeInfo, Vec<RowPatch>)>,
}

impl PreparedTiledFloat32RowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.cubes
            .iter()
            .map(|(cube, _)| cube.tile_shape.iter().product::<usize>().saturating_mul(4))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[f32]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[f32],
        mut cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        check_patch_len(
            self.cell_shape[0] * self.cell_shape[1],
            self.expected_rows,
            values.len(),
            "Float32",
        )?;
        for (cube, cube_patches) in self.cubes {
            patch_cube_full_rows_float32(
                &self.table_path,
                self.dm_seq_nr,
                self.big_endian,
                &cube,
                &cube_patches,
                values,
                self.max_run_bytes,
                cache.as_deref_mut(),
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_tiled_column_float32_rows(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    rows: &[usize],
    cell_shape: [usize; 2],
    max_run_bytes: usize,
) -> Result<Option<PreparedTiledFloat32RowsPatch>, StorageError> {
    let Some((big_endian, cubes)) = prepare_2d_patch_cubes(
        table_path,
        dm_seq_nr,
        dm_type_name,
        read_metadata,
        CasacoreDataType::TpFloat,
        rows,
        cell_shape,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(PreparedTiledFloat32RowsPatch {
        table_path: table_path.to_path_buf(),
        dm_seq_nr,
        big_endian,
        cell_shape,
        expected_rows: rows.len(),
        max_run_bytes,
        cubes,
    }))
}

fn write_f32_elem(dst: &mut [u8], value: f32, big_endian: bool) {
    let bytes = if big_endian {
        value.to_be_bytes()
    } else {
        value.to_le_bytes()
    };
    dst[..4].copy_from_slice(&bytes);
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_full_rows_float32(
    table_path: &Path,
    dm_seq_nr: u32,
    big_endian: bool,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    values: &[f32],
    max_run_bytes: usize,
    cache: Option<&mut TiledPatchFileCache>,
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpFloat], &cube.tile_shape);
    let native_endian = big_endian == cfg!(target_endian = "big");
    let (sorted_storage, row_tiles) = partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    with_tsm_file(
        cache,
        table_path,
        dm_seq_nr,
        cube.file_seq_nr as u32,
        |file, file_len, run_buf| {
            let initial_len = *file_len;
            let mut writer = TileRunWriter::with_borrowed(
                file,
                file_len,
                run_buf,
                cube.file_offset as u64,
                bucket_size,
                max_run_bytes,
            );
            let mut apply_tile = |work: FullTileWork, _skip: bool, tile_buf: &mut [u8]| {
                let (_, ref range) = row_tiles[work.row_range_idx];
                let row_patches = &patches[range.clone()];
                let tile_ch_lo = work.chan_tile * t_chan;
                let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
                let tile_corr_lo = work.corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                let full_row_tile = super::slice_patch::is_full_row_tile(
                    n_rows,
                    work.row_tile_idx,
                    t_row,
                    row_patches,
                );
                let contiguous_samples = full_row_tile
                    && row_patches
                        .windows(2)
                        .all(|pair| pair[1].sample == pair[0].sample + 1);
                write_full_rows_tile_f32(
                    tile_buf,
                    values,
                    [n_corr, n_chan],
                    [t_corr, t_chan, t_row],
                    [tile_corr_lo, tile_corr_hi, tile_ch_lo, actual_chan],
                    row_patches,
                    contiguous_samples && actual_chan == t_chan,
                    native_endian,
                    big_endian,
                );
            };
            for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
                let row_patches = &patches[range.clone()];
                let full_row_tile =
                    super::slice_patch::is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
                for chan_tile in 0..chan_tiles {
                    let tile_ch_lo = chan_tile * t_chan;
                    let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
                    for corr_tile in 0..corr_tiles {
                        let tile_corr_lo = corr_tile * t_corr;
                        let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                        let tile_idx =
                            (row_tile_idx * chan_tiles + chan_tile) * corr_tiles + corr_tile;
                        let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                        let can_skip_read = full_row_tile
                            && tile_corr_hi - tile_corr_lo == t_corr
                            && actual_chan == t_chan
                            && initial_len.saturating_sub(tile_start) >= bucket_size as u64;
                        writer.push(
                            tile_idx,
                            can_skip_read,
                            FullTileWork {
                                row_tile_idx,
                                row_range_idx,
                                chan_tile,
                                corr_tile,
                            },
                            &mut apply_tile,
                        )?;
                    }
                }
            }
            writer.finish(&mut apply_tile)
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn write_full_rows_tile_f32(
    packed_bucket: &mut [u8],
    values: &[f32],
    [n_corr, n_chan]: [usize; 2],
    [t_corr, t_chan, t_row]: [usize; 3],
    [tile_corr_lo, tile_corr_hi, tile_ch_lo, actual_chan]: [usize; 4],
    row_patches: &[RowPatch],
    whole_tile_contiguous: bool,
    native_endian: bool,
    big_endian: bool,
) {
    if native_endian && t_corr == n_corr {
        if whole_tile_contiguous && t_chan == n_chan {
            let start = row_patches[0].sample * n_chan * n_corr;
            let count = t_row * t_chan * t_corr;
            let src_bytes = tile_values_as_bytes(&values[start..start + count]);
            packed_bucket.copy_from_slice(src_bytes);
            return;
        }
        let row_elems = actual_chan * n_corr;
        for patch in row_patches {
            let local_row = patch.pos_in_cube % t_row;
            let src_start = (patch.sample * n_chan + tile_ch_lo) * n_corr;
            let dst_start = (local_row * t_chan * t_corr) * 4;
            let src_bytes = tile_values_as_bytes(&values[src_start..src_start + row_elems]);
            packed_bucket[dst_start..dst_start + src_bytes.len()].copy_from_slice(src_bytes);
        }
        return;
    }
    let tile_ch_hi = tile_ch_lo + actual_chan;
    for patch in row_patches {
        let local_row = patch.pos_in_cube % t_row;
        for ch in tile_ch_lo..tile_ch_hi {
            let dst_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
            let src_base = (patch.sample * n_chan + ch) * n_corr;
            for corr in tile_corr_lo..tile_corr_hi {
                let off = (dst_base + (corr - tile_corr_lo)) * 4;
                write_f32_elem(
                    &mut packed_bucket[off..],
                    values[src_base + corr],
                    big_endian,
                );
            }
        }
    }
}

/// Source payload for patching whole 2-D `Bool` cells in place.
#[derive(Clone, Copy)]
enum BoolPatchSource<'a> {
    Unpacked(&'a [bool]),
    Constant(bool),
    RowConstants(&'a [bool]),
    PackedBits { row_bytes: usize, bytes: &'a [u8] },
}

impl BoolPatchSource<'_> {
    #[inline]
    fn row_value(&self, sample: usize, elem: usize) -> bool {
        match self {
            Self::Unpacked(values) => values[sample + elem],
            Self::Constant(value) => *value,
            Self::RowConstants(rows) => rows[sample],
            Self::PackedBits { .. } => unreachable!("packed source handled before element lookup"),
        }
    }
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 2-D `Bool` columns (e.g. `FLAG`).
pub(crate) struct PreparedTiledBoolRowsPatch {
    table_path: PathBuf,
    dm_seq_nr: u32,
    cell_shape: [usize; 2],
    expected_rows: usize,
    max_run_bytes: usize,
    cubes: Vec<(TsmCubeInfo, Vec<RowPatch>)>,
}

impl PreparedTiledBoolRowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.cubes
            .iter()
            .map(|(cube, _)| cube.tile_shape.iter().product::<usize>().div_ceil(8))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[bool]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[bool],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        check_patch_len(
            self.cell_shape[0] * self.cell_shape[1],
            self.expected_rows,
            values.len(),
            "Bool",
        )?;
        self.apply_source(BoolPatchSource::Unpacked(values), cache)
    }

    pub(crate) fn apply_constant(self, value: bool) -> Result<(), StorageError> {
        self.apply_constant_with_cache(value, None)
    }

    pub(crate) fn apply_constant_with_cache(
        self,
        value: bool,
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        self.apply_source(BoolPatchSource::Constant(value), cache)
    }

    pub(crate) fn apply_row_constants(self, row_values: &[bool]) -> Result<(), StorageError> {
        self.apply_row_constants_with_cache(row_values, None)
    }

    pub(crate) fn apply_row_constants_with_cache(
        self,
        row_values: &[bool],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        check_patch_len(1, self.expected_rows, row_values.len(), "BoolRowConstants")?;
        self.apply_source(BoolPatchSource::RowConstants(row_values), cache)
    }

    pub(crate) fn apply_packed_bits(
        self,
        row_bytes: usize,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        self.apply_packed_bits_with_cache(row_bytes, bytes, None)
    }

    pub(crate) fn apply_packed_bits_with_cache(
        self,
        row_bytes: usize,
        bytes: &[u8],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        let min_row_bytes = (self.cell_shape[0] * self.cell_shape[1]).div_ceil(8);
        if row_bytes != min_row_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "tiled BoolPackedBits expected row_bytes={min_row_bytes}, got {row_bytes}"
            )));
        }
        check_patch_len(row_bytes, self.expected_rows, bytes.len(), "BoolPackedBits")?;
        self.apply_source(BoolPatchSource::PackedBits { row_bytes, bytes }, cache)
    }

    fn apply_source(
        self,
        source: BoolPatchSource<'_>,
        mut cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        for (cube, cube_patches) in self.cubes {
            patch_cube_full_rows_bool(
                &self.table_path,
                self.dm_seq_nr,
                &cube,
                &cube_patches,
                source,
                self.max_run_bytes,
                cache.as_deref_mut(),
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_tiled_column_bool_rows(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    rows: &[usize],
    cell_shape: [usize; 2],
    max_run_bytes: usize,
) -> Result<Option<PreparedTiledBoolRowsPatch>, StorageError> {
    let Some((_, cubes)) = prepare_2d_patch_cubes(
        table_path,
        dm_seq_nr,
        dm_type_name,
        read_metadata,
        CasacoreDataType::TpBool,
        rows,
        cell_shape,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(PreparedTiledBoolRowsPatch {
        table_path: table_path.to_path_buf(),
        dm_seq_nr,
        cell_shape,
        expected_rows: rows.len(),
        max_run_bytes,
        cubes,
    }))
}

fn pack_bool_slice_aligned(dst: &mut [u8], src: &[bool]) {
    let (chunks, _) = src.as_chunks::<8>();
    for (byte, bits) in dst[..chunks.len()].iter_mut().zip(chunks) {
        *byte = u8::from(bits[0])
            | (u8::from(bits[1]) << 1)
            | (u8::from(bits[2]) << 2)
            | (u8::from(bits[3]) << 3)
            | (u8::from(bits[4]) << 4)
            | (u8::from(bits[5]) << 5)
            | (u8::from(bits[6]) << 6)
            | (u8::from(bits[7]) << 7);
    }
}

fn try_patch_bool_tile_packed_bytes(
    tile_buf: &mut [u8],
    source: BoolPatchSource<'_>,
    row_patches: &[RowPatch],
    skip_read: bool,
    [n_corr, t_corr, t_chan, t_row, tile_ch_lo, actual_chan]: [usize; 6],
) -> bool {
    if t_corr != n_corr {
        return false;
    }
    if let BoolPatchSource::Constant(value) = source
        && skip_read
    {
        tile_buf.fill(if value { 0xFF } else { 0x00 });
        return true;
    }
    if !(t_chan * t_corr).is_multiple_of(8) || !(actual_chan * n_corr).is_multiple_of(8) {
        return false;
    }
    let dst_row_stride = (t_chan * t_corr) / 8;
    let chunk_bytes = (actual_chan * n_corr) / 8;
    match source {
        BoolPatchSource::Constant(value) => {
            let fill = if value { 0xFF } else { 0x00 };
            for patch in row_patches {
                let dst = (patch.pos_in_cube % t_row) * dst_row_stride;
                tile_buf[dst..dst + chunk_bytes].fill(fill);
            }
            true
        }
        BoolPatchSource::RowConstants(row_values) => {
            for patch in row_patches {
                let fill = if row_values[patch.sample] { 0xFF } else { 0x00 };
                let dst = (patch.pos_in_cube % t_row) * dst_row_stride;
                tile_buf[dst..dst + chunk_bytes].fill(fill);
            }
            true
        }
        BoolPatchSource::PackedBits { row_bytes, bytes } => {
            if !(tile_ch_lo * n_corr).is_multiple_of(8) {
                return false;
            }
            let src_chan_off = (tile_ch_lo * n_corr) / 8;
            for patch in row_patches {
                let src = patch.sample * row_bytes + src_chan_off;
                let dst = (patch.pos_in_cube % t_row) * dst_row_stride;
                tile_buf[dst..dst + chunk_bytes].copy_from_slice(&bytes[src..src + chunk_bytes]);
            }
            true
        }
        BoolPatchSource::Unpacked(_) => false,
    }
}

fn patch_bool_tile_unpacked(
    tile_buf: &mut [u8],
    unpacked: &mut [u8],
    source: BoolPatchSource<'_>,
    row_patches: &[RowPatch],
    skip_read: bool,
    [
        n_corr,
        n_chan,
        t_corr,
        t_chan,
        t_row,
        tile_corr_lo,
        tile_corr_hi,
        tile_ch_lo,
        actual_chan,
    ]: [usize; 9],
) {
    if !skip_read {
        unpack_bool_bits(tile_buf, unpacked);
    }
    if t_corr == n_corr {
        let row_elems = actual_chan * n_corr;
        for patch in row_patches {
            let local_row = patch.pos_in_cube % t_row;
            let dst_start = local_row * t_chan * t_corr;
            match source {
                BoolPatchSource::Unpacked(values) => {
                    let src_start = (patch.sample * n_chan + tile_ch_lo) * n_corr;
                    for (dst, &flag) in unpacked[dst_start..dst_start + row_elems]
                        .iter_mut()
                        .zip(&values[src_start..src_start + row_elems])
                    {
                        *dst = u8::from(flag);
                    }
                }
                BoolPatchSource::Constant(value) => {
                    unpacked[dst_start..dst_start + row_elems].fill(u8::from(value));
                }
                BoolPatchSource::RowConstants(row_values) => {
                    unpacked[dst_start..dst_start + row_elems]
                        .fill(u8::from(row_values[patch.sample]));
                }
                BoolPatchSource::PackedBits { row_bytes, bytes } => {
                    let src_row = &bytes[patch.sample * row_bytes..(patch.sample + 1) * row_bytes];
                    let bit_base = tile_ch_lo * n_corr;
                    for (k, dst) in unpacked[dst_start..dst_start + row_elems]
                        .iter_mut()
                        .enumerate()
                    {
                        let bit = bit_base + k;
                        *dst = (src_row[bit >> 3] >> (bit & 7)) & 1;
                    }
                }
            }
        }
    } else {
        let tile_ch_hi = tile_ch_lo + actual_chan;
        for patch in row_patches {
            let local_row = patch.pos_in_cube % t_row;
            for ch in tile_ch_lo..tile_ch_hi {
                let dst_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
                for corr in tile_corr_lo..tile_corr_hi {
                    let val = match source {
                        BoolPatchSource::PackedBits { row_bytes, bytes } => {
                            let bit = ch * n_corr + corr;
                            let src_row =
                                &bytes[patch.sample * row_bytes..(patch.sample + 1) * row_bytes];
                            (src_row[bit >> 3] >> (bit & 7)) & 1
                        }
                        other => {
                            let elem = if matches!(other, BoolPatchSource::Unpacked(_)) {
                                (ch * n_corr) + corr
                            } else {
                                0
                            };
                            let sample = if matches!(other, BoolPatchSource::Unpacked(_)) {
                                patch.sample * n_chan * n_corr
                            } else {
                                patch.sample
                            };
                            u8::from(other.row_value(sample, elem))
                        }
                    };
                    unpacked[dst_base + (corr - tile_corr_lo)] = val;
                }
            }
        }
    }
    write_bool_bits_from_bytes(tile_buf, 0, unpacked);
}

fn patch_cube_full_rows_bool(
    table_path: &Path,
    dm_seq_nr: u32,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    source: BoolPatchSource<'_>,
    max_run_bytes: usize,
    cache: Option<&mut TiledPatchFileCache>,
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let nrpixels = t_corr * t_chan * t_row;
    let byte_aligned_tile = nrpixels.is_multiple_of(8);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpBool], &cube.tile_shape);
    let (sorted_storage, row_tiles) = partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    let mut unpacked = Vec::new();
    with_tsm_file(
        cache,
        table_path,
        dm_seq_nr,
        cube.file_seq_nr as u32,
        |file, file_len, run_buf| {
            let initial_len = *file_len;
            let mut writer = TileRunWriter::with_borrowed(
                file,
                file_len,
                run_buf,
                cube.file_offset as u64,
                bucket_size,
                max_run_bytes,
            );
            let mut apply_tile = |work: FullTileWork, skip_read: bool, tile_buf: &mut [u8]| {
                let (_, ref range) = row_tiles[work.row_range_idx];
                let row_patches = &patches[range.clone()];
                let tile_ch_lo = work.chan_tile * t_chan;
                let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
                let tile_corr_lo = work.corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                if try_patch_bool_tile_packed_bytes(
                    tile_buf,
                    source,
                    row_patches,
                    skip_read,
                    [n_corr, t_corr, t_chan, t_row, tile_ch_lo, actual_chan],
                ) {
                    return;
                }
                if let BoolPatchSource::Unpacked(values) = source {
                    let contiguous_samples = skip_read
                        && row_patches
                            .windows(2)
                            .all(|pair| pair[1].sample == pair[0].sample + 1);
                    if skip_read && contiguous_samples && t_corr == n_corr && t_chan == n_chan {
                        let start = row_patches[0].sample * n_chan * n_corr;
                        pack_bool_slice_aligned(tile_buf, &values[start..start + nrpixels]);
                        return;
                    }
                }
                if unpacked.len() != nrpixels {
                    unpacked.resize(nrpixels, 0);
                }
                patch_bool_tile_unpacked(
                    tile_buf,
                    &mut unpacked,
                    source,
                    row_patches,
                    skip_read,
                    [
                        n_corr,
                        n_chan,
                        t_corr,
                        t_chan,
                        t_row,
                        tile_corr_lo,
                        tile_corr_hi,
                        tile_ch_lo,
                        actual_chan,
                    ],
                );
            };
            for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
                let row_patches = &patches[range.clone()];
                let full_row_tile =
                    super::slice_patch::is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
                for chan_tile in 0..chan_tiles {
                    let tile_ch_lo = chan_tile * t_chan;
                    let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
                    for corr_tile in 0..corr_tiles {
                        let tile_corr_lo = corr_tile * t_corr;
                        let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                        let tile_idx =
                            (row_tile_idx * chan_tiles + chan_tile) * corr_tiles + corr_tile;
                        let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                        let can_skip_read = byte_aligned_tile
                            && full_row_tile
                            && tile_corr_hi - tile_corr_lo == t_corr
                            && actual_chan == t_chan
                            && initial_len.saturating_sub(tile_start) >= bucket_size as u64;
                        writer.push(
                            tile_idx,
                            can_skip_read,
                            FullTileWork {
                                row_tile_idx,
                                row_range_idx,
                                chan_tile,
                                corr_tile,
                            },
                            &mut apply_tile,
                        )?;
                    }
                }
            }
            writer.finish(&mut apply_tile)
        },
    )
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 1-D `Float32` columns (e.g. `WEIGHT`, `SIGMA`).
pub(crate) struct PreparedTiledFloat32Vec1DRowsPatch {
    table_path: PathBuf,
    dm_seq_nr: u32,
    big_endian: bool,
    cell_len: usize,
    expected_rows: usize,
    max_run_bytes: usize,
    cubes: Vec<(TsmCubeInfo, Vec<RowPatch>)>,
}

impl PreparedTiledFloat32Vec1DRowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.cubes
            .iter()
            .map(|(cube, _)| cube.tile_shape.iter().product::<usize>().saturating_mul(4))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[f32]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[f32],
        mut cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        check_patch_len(
            self.cell_len,
            self.expected_rows,
            values.len(),
            "Float32Vec1D",
        )?;
        for (cube, cube_patches) in self.cubes {
            patch_cube_full_rows_float32_1d(
                &self.table_path,
                self.dm_seq_nr,
                self.big_endian,
                &cube,
                &cube_patches,
                values,
                self.max_run_bytes,
                cache.as_deref_mut(),
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_tiled_column_float32_vec1d_rows(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    rows: &[usize],
    cell_len: usize,
    max_run_bytes: usize,
) -> Result<Option<PreparedTiledFloat32Vec1DRowsPatch>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan") || cell_len == 0 {
        return Ok(None);
    }
    if rows.is_empty() {
        return Ok(Some(PreparedTiledFloat32Vec1DRowsPatch {
            table_path: table_path.to_path_buf(),
            dm_seq_nr,
            big_endian: false,
            cell_len,
            expected_rows: 0,
            max_run_bytes,
            cubes: Vec::new(),
        }));
    }
    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    if header.col_data_types.as_slice() != [CasacoreDataType::TpFloat] {
        return Ok(None);
    }
    let Some(cubes) = group_present_by_cube_1d(
        dm_type_name,
        variant,
        header,
        rows.iter().copied().enumerate(),
        cell_len,
        rows.len(),
    )?
    else {
        return Ok(None);
    };
    Ok(Some(PreparedTiledFloat32Vec1DRowsPatch {
        table_path: table_path.to_path_buf(),
        dm_seq_nr,
        big_endian: header.big_endian,
        cell_len,
        expected_rows: rows.len(),
        max_run_bytes,
        cubes,
    }))
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_full_rows_float32_1d(
    table_path: &Path,
    dm_seq_nr: u32,
    big_endian: bool,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    values: &[f32],
    max_run_bytes: usize,
    cache: Option<&mut TiledPatchFileCache>,
) -> Result<(), StorageError> {
    let [n_corr, n_rows] = [cube.cube_shape[0], cube.cube_shape[1]];
    let [t_corr, t_row] = [cube.tile_shape[0], cube.tile_shape[1]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpFloat], &cube.tile_shape);
    let native_endian = big_endian == cfg!(target_endian = "big");
    let (sorted_storage, row_tiles) = partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    with_tsm_file(
        cache,
        table_path,
        dm_seq_nr,
        cube.file_seq_nr as u32,
        |file, file_len, run_buf| {
            let initial_len = *file_len;
            let mut writer = TileRunWriter::with_borrowed(
                file,
                file_len,
                run_buf,
                cube.file_offset as u64,
                bucket_size,
                max_run_bytes,
            );
            let mut apply_tile = |work: FullTileWork, _skip: bool, tile_buf: &mut [u8]| {
                let (_, ref range) = row_tiles[work.row_range_idx];
                let row_patches = &patches[range.clone()];
                let tile_corr_lo = work.corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                let full_row_tile = super::slice_patch::is_full_row_tile(
                    n_rows,
                    work.row_tile_idx,
                    t_row,
                    row_patches,
                );
                let contiguous_samples = full_row_tile
                    && row_patches
                        .windows(2)
                        .all(|pair| pair[1].sample == pair[0].sample + 1);
                if native_endian && t_corr == n_corr {
                    if contiguous_samples {
                        let start = row_patches[0].sample * n_corr;
                        let src_bytes =
                            tile_values_as_bytes(&values[start..start + t_row * t_corr]);
                        tile_buf.copy_from_slice(src_bytes);
                        return;
                    }
                    for patch in row_patches {
                        let local_row = patch.pos_in_cube % t_row;
                        let src_start = patch.sample * n_corr;
                        let dst_start = local_row * t_corr * 4;
                        let src_bytes =
                            tile_values_as_bytes(&values[src_start..src_start + n_corr]);
                        tile_buf[dst_start..dst_start + src_bytes.len()].copy_from_slice(src_bytes);
                    }
                    return;
                }
                for patch in row_patches {
                    let local_row = patch.pos_in_cube % t_row;
                    let dst_base = local_row * t_corr;
                    let src_base = patch.sample * n_corr;
                    for corr in tile_corr_lo..tile_corr_hi {
                        let off = (dst_base + (corr - tile_corr_lo)) * 4;
                        write_f32_elem(&mut tile_buf[off..], values[src_base + corr], big_endian);
                    }
                }
            };
            for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
                let row_patches = &patches[range.clone()];
                let full_row_tile =
                    super::slice_patch::is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
                for corr_tile in 0..corr_tiles {
                    let tile_corr_lo = corr_tile * t_corr;
                    let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                    let tile_idx = row_tile_idx * corr_tiles + corr_tile;
                    let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                    let can_skip_read = full_row_tile
                        && tile_corr_hi - tile_corr_lo == t_corr
                        && initial_len.saturating_sub(tile_start) >= bucket_size as u64;
                    writer.push(
                        tile_idx,
                        can_skip_read,
                        FullTileWork {
                            row_tile_idx,
                            row_range_idx,
                            chan_tile: 0,
                            corr_tile,
                        },
                        &mut apply_tile,
                    )?;
                }
            }
            writer.finish(&mut apply_tile)
        },
    )
}
