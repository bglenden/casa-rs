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

#[cfg(unix)]
type FileIdentity = (u64, u64);
#[cfg(not(unix))]
type FileIdentity = ();

fn file_identity(meta: &std::fs::Metadata) -> FileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
    }
}

fn fmt_err(msg: impl Into<String>) -> StorageError {
    StorageError::FormatMismatch(msg.into())
}

fn open_private_tsm_file(tsm_path: &Path) -> Result<(File, u64, FileIdentity), StorageError> {
    let expected = crate::publication::private_table_file_metadata(tsm_path)?;
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(tsm_path)?;
    let opened = file.metadata()?;
    let same = opened.is_file() && file_identity(&opened) == file_identity(&expected);
    #[cfg(unix)]
    let same = same && std::os::unix::fs::MetadataExt::nlink(&opened) == 1;
    if !same {
        return Err(fmt_err(format!(
            "TSM file changed or became shared during patch: {}",
            tsm_path.display()
        )));
    }
    Ok((file, opened.len(), file_identity(&opened)))
}

fn checked_tile_offset(
    file_offset: u64,
    tile_idx: usize,
    bucket: usize,
) -> Result<u64, StorageError> {
    u64::try_from(tile_idx)
        .ok()
        .and_then(|idx| idx.checked_mul(u64::try_from(bucket).ok()?))
        .and_then(|off| file_offset.checked_add(off))
        .ok_or_else(|| fmt_err("tiled patch byte offset overflowed"))
}

fn checked_u64_end(start: u64, byte_len: usize) -> Result<u64, StorageError> {
    u64::try_from(byte_len)
        .ok()
        .and_then(|len| start.checked_add(len))
        .ok_or_else(|| fmt_err("tiled patch end offset overflowed"))
}

fn checked_cube_layout(
    cube: &TsmCubeInfo,
    dt: CasacoreDataType,
) -> Result<(usize, usize), StorageError> {
    let nrpixels = checked_storage_product(&cube.tile_shape, "tile elements")?;
    let (bucket, _) = checked_tile_layout(&[dt], &cube.tile_shape)?;
    if bucket == 0 {
        return Err(fmt_err("tiled patch requires a non-zero bucket size"));
    }
    Ok((bucket, nrpixels))
}

#[derive(Clone, Copy)]
struct PatchCtx<'a> {
    table_path: &'a Path,
    dm_seq_nr: u32,
    max_run_bytes: usize,
}

struct ManagerCacheInvalidator<'a> {
    table_path: &'a Path,
    dm_seq_nr: u32,
}

impl Drop for ManagerCacheInvalidator<'_> {
    fn drop(&mut self) {
        advance_table_cache_write_generation(self.table_path);
        invalidate_shared_tile_cache_for_manager(self.table_path, self.dm_seq_nr);
    }
}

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
    files: HashMap<(u32, u32), (File, u64, FileIdentity)>,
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
        let tsm_path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
        let live_meta = crate::publication::private_table_file_metadata(&tsm_path)?;
        let live_id = file_identity(&live_meta);
        match self.files.get_mut(&key) {
            Some((_, len, cached_id)) if *cached_id == live_id => *len = live_meta.len(),
            _ => {
                self.files.insert(key, open_private_tsm_file(&tsm_path)?);
            }
        }
        let (file, len, _) = self.files.get_mut(&key).expect("just inserted");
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
        let path = tsm_data_path(table_path, dm_seq_nr, file_seq_nr);
        let (mut file, mut file_len, _) = open_private_tsm_file(&path)?;
        f(&mut file, &mut file_len, &mut Vec::new())
    }
}

enum TileRunTarget<'a> {
    Owned(File, Vec<u8>),
    Borrowed(&'a mut File, &'a mut u64, &'a mut Vec<u8>),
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
    pub(super) fn new(file: File, file_offset: u64, bucket_size: usize, max_run: usize) -> Self {
        Self::with_target(
            TileRunTarget::Owned(file, Vec::new()),
            file_offset,
            bucket_size,
            max_run,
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
        let target = TileRunTarget::Borrowed(file, file_len, run_buf);
        Self::with_target(target, file_offset, bucket_size, max_run_bytes)
    }

    fn with_target(
        target: TileRunTarget<'a>,
        file_offset: u64,
        bucket_size: usize,
        max_run: usize,
    ) -> Self {
        let limit = if max_run == 0 {
            MAX_COALESCED_RUN_BYTES
        } else {
            max_run
        };
        let max_run_tiles = limit.checked_div(bucket_size).unwrap_or(1).max(1);
        let run = Vec::with_capacity(max_run_tiles.min(128));
        Self {
            target,
            file_offset,
            bucket_size,
            max_run_tiles,
            run,
        }
    }

    pub(super) fn push(
        &mut self,
        tile_idx: usize,
        can_skip_read: bool,
        item: T,
        patch: &mut impl FnMut(T, bool, &mut [u8]),
    ) -> Result<(), StorageError> {
        if self.bucket_size == 0 {
            return Err(fmt_err("tiled patch requires a non-zero bucket size"));
        }
        let can_merge = self.run.last().is_some_and(|prev| {
            prev.tile_idx.checked_add(1) == Some(tile_idx)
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
        let run = std::mem::take(&mut self.run);
        let run_start = checked_tile_offset(self.file_offset, run[0].tile_idx, self.bucket_size)?;
        let skip_read = run[0].can_skip_read;
        let byte_len = run
            .len()
            .checked_mul(self.bucket_size)
            .ok_or_else(|| fmt_err("tiled patch coalesced run length overflowed"))?;
        let run_end = checked_u64_end(run_start, byte_len)?;
        let (file, file_len_opt, run_buf) = match &mut self.target {
            TileRunTarget::Owned(file, run_buf) => (file, None, run_buf),
            TileRunTarget::Borrowed(file, len, run_buf) => {
                (&mut **file, Some(&mut **len), &mut **run_buf)
            }
        };
        if run_buf.len() < byte_len {
            run_buf.try_reserve(byte_len - run_buf.len()).map_err(|_| {
                fmt_err(format!(
                    "tiled patch buffer of {byte_len} bytes exceeds memory"
                ))
            })?;
            run_buf.resize(byte_len, 0);
        }
        let buf = &mut run_buf[..byte_len];
        if !skip_read {
            file.seek(SeekFrom::Start(run_start))?;
            file.read_exact(buf)?;
        }
        for (slot, queued) in run.into_iter().enumerate() {
            let start = slot * self.bucket_size;
            patch(
                queued.item,
                skip_read,
                &mut buf[start..start + self.bucket_size],
            );
        }
        file.seek(SeekFrom::Start(run_start))?;
        file.write_all(buf)?;
        if let Some(file_len) = file_len_opt
            && run_end > *file_len
        {
            *file_len = run_end;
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
        .all(|p| p[0].pos_in_cube < p[1].pos_in_cube)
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
    row_range_idx: usize,
    bounds: [usize; 4],
    full_row_tile: bool,
}

#[derive(Clone, Copy)]
struct PreflightedCube {
    file_seq_nr: u32,
    file_offset: u64,
    bucket_size: usize,
    nrpixels: usize,
}

type CubeRowPatches = Vec<(TsmCubeInfo, Vec<RowPatch>)>;

struct PreparedPatchBase {
    table_path: PathBuf,
    dm_seq_nr: u32,
    expected_rows: usize,
    max_run_bytes: usize,
    cubes: CubeRowPatches,
}

impl PreparedPatchBase {
    fn max_tile_bytes(&self, dt: CasacoreDataType) -> usize {
        self.cubes
            .iter()
            .map(|(cube, _)| {
                let pixels = cube
                    .tile_shape
                    .iter()
                    .try_fold(1usize, |acc, &d| acc.checked_mul(d))
                    .unwrap_or(usize::MAX);
                match dt {
                    CasacoreDataType::TpBool => pixels.div_ceil(8),
                    _ => pixels.saturating_mul(tile_element_size(dt)),
                }
            })
            .max()
            .unwrap_or(0)
    }

    fn apply_cubes(
        self,
        dt: CasacoreDataType,
        expected_ndim: usize,
        mut cache: Option<&mut TiledPatchFileCache>,
        mut apply_cube: impl FnMut(
            PatchCtx<'_>,
            &TsmCubeInfo,
            PreflightedCube,
            &[RowPatch],
            Option<&mut TiledPatchFileCache>,
        ) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        if self.cubes.is_empty() {
            return Ok(());
        }
        let ctx = PatchCtx {
            table_path: &self.table_path,
            dm_seq_nr: self.dm_seq_nr,
            max_run_bytes: self.max_run_bytes,
        };
        let preflight =
            preflight_patch_cubes(ctx, dt, expected_ndim, &self.cubes, cache.as_deref_mut())?;
        let _invalidate = ManagerCacheInvalidator {
            table_path: &self.table_path,
            dm_seq_nr: self.dm_seq_nr,
        };
        for ((cube, cube_patches), info) in self.cubes.into_iter().zip(preflight) {
            apply_cube(ctx, &cube, info, &cube_patches, cache.as_deref_mut())?;
        }
        Ok(())
    }
}

fn check_cell_patch_len(
    cell_shape: &[usize],
    rows: usize,
    actual: usize,
    label: &str,
) -> Result<usize, StorageError> {
    let cell_elems = cell_shape
        .iter()
        .try_fold(1usize, |acc, &dim| acc.checked_mul(dim))
        .ok_or_else(|| fmt_err(format!("tiled {label} cell size overflowed")))?;
    let expected = cell_elems
        .checked_mul(rows)
        .ok_or_else(|| fmt_err(format!("tiled {label} patch size overflowed")))?;
    if actual != expected {
        return Err(fmt_err(format!(
            "tiled {label} patch expected {expected} samples, got {actual}"
        )));
    }
    Ok(cell_elems)
}

fn preflight_patch_cubes(
    ctx: PatchCtx<'_>,
    dt: CasacoreDataType,
    expected_ndim: usize,
    cubes: &[(TsmCubeInfo, Vec<RowPatch>)],
    mut cache: Option<&mut TiledPatchFileCache>,
) -> Result<Vec<PreflightedCube>, StorageError> {
    let mut verified = Vec::with_capacity(cubes.len());
    for (cube, cube_patches) in cubes {
        if cube.cube_shape.len() != expected_ndim
            || cube.tile_shape.len() != expected_ndim
            || cube.cube_shape.contains(&0)
            || cube.tile_shape.contains(&0)
        {
            return Err(fmt_err(
                "invalid tiled cube or tile shape for in-place patch",
            ));
        }
        let file_seq_nr = u32::try_from(cube.file_seq_nr)
            .map_err(|_| fmt_err(format!("negative TSM file sequence {}", cube.file_seq_nr)))?;
        let file_offset = u64::try_from(cube.file_offset)
            .map_err(|_| fmt_err(format!("negative TSM file offset {}", cube.file_offset)))?;
        let (bucket_size, nrpixels) = checked_cube_layout(cube, dt)?;
        let required_end = if let Some(max_pos) = cube_patches.iter().map(|p| p.pos_in_cube).max() {
            let n_rows = cube.cube_shape[expected_ndim - 1];
            let t_row = cube.tile_shape[expected_ndim - 1];
            if max_pos >= n_rows {
                return Err(fmt_err(format!(
                    "tiled patch row {max_pos} out of cube bounds {n_rows}"
                )));
            }
            let cell_tiles = cube.cube_shape[..expected_ndim - 1]
                .iter()
                .zip(&cube.tile_shape[..expected_ndim - 1])
                .try_fold(1usize, |acc, (&d, &t)| acc.checked_mul(d.div_ceil(t)))
                .ok_or_else(|| fmt_err("tiled patch tile grid overflowed"))?;
            let max_tile_idx = (max_pos / t_row)
                .checked_add(1)
                .and_then(|r| r.checked_mul(cell_tiles))
                .and_then(|n| n.checked_sub(1))
                .ok_or_else(|| fmt_err("tiled patch tile index overflowed"))?;
            let last_start = checked_tile_offset(file_offset, max_tile_idx, bucket_size)?;
            Some(checked_u64_end(last_start, bucket_size)?)
        } else {
            None
        };
        with_tsm_file(
            cache.as_deref_mut(),
            ctx.table_path,
            ctx.dm_seq_nr,
            file_seq_nr,
            |_, len, _| {
                if let Some(end) = required_end
                    && end > *len
                {
                    return Err(fmt_err(format!(
                        "TSM file length {} is smaller than required patch end {end}",
                        *len
                    )));
                }
                Ok(())
            },
        )?;
        verified.push(PreflightedCube {
            file_seq_nr,
            file_offset,
            bucket_size,
            nrpixels,
        });
    }
    Ok(verified)
}

#[allow(clippy::too_many_arguments)]
fn run_cube_tiles(
    ctx: PatchCtx<'_>,
    [n_corr, n_chan, n_rows]: [usize; 3],
    [t_corr, t_chan, t_row]: [usize; 3],
    preflight: PreflightedCube,
    cube_patches: &[RowPatch],
    require_byte_aligned: bool,
    cache: Option<&mut TiledPatchFileCache>,
    mut apply: impl FnMut(FullTileWork, &[RowPatch], bool, &mut [u8]),
) -> Result<(), StorageError> {
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let aligned_ok = !require_byte_aligned || preflight.nrpixels.is_multiple_of(8);
    let (sorted_storage, row_tiles) = partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    with_tsm_file(
        cache,
        ctx.table_path,
        ctx.dm_seq_nr,
        preflight.file_seq_nr,
        |file, file_len, run_buf| {
            let initial_len = *file_len;
            let mut writer = TileRunWriter::with_borrowed(
                file,
                file_len,
                run_buf,
                preflight.file_offset,
                preflight.bucket_size,
                ctx.max_run_bytes,
            );
            let mut apply_tile = |work: FullTileWork, skip: bool, tile_buf: &mut [u8]| {
                let (_, ref range) = row_tiles[work.row_range_idx];
                apply(work, &patches[range.clone()], skip, tile_buf);
            };
            for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
                let row_patches = &patches[range.clone()];
                let full_row_tile =
                    super::slice_patch::is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
                for chan_tile in 0..chan_tiles {
                    let tile_ch_lo = chan_tile * t_chan;
                    let actual_chan = tile_ch_lo.saturating_add(t_chan).min(n_chan) - tile_ch_lo;
                    for corr_tile in 0..corr_tiles {
                        let tile_corr_lo = corr_tile * t_corr;
                        let tile_corr_hi = tile_corr_lo.saturating_add(t_corr).min(n_corr);
                        let tile_idx = row_tile_idx
                            .checked_mul(chan_tiles)
                            .and_then(|b| b.checked_add(chan_tile))
                            .and_then(|b| b.checked_mul(corr_tiles))
                            .and_then(|b| b.checked_add(corr_tile))
                            .ok_or_else(|| fmt_err("tiled patch tile index overflowed"))?;
                        let tile_start = checked_tile_offset(
                            preflight.file_offset,
                            tile_idx,
                            preflight.bucket_size,
                        )?;
                        let can_skip_read = aligned_ok
                            && full_row_tile
                            && tile_corr_hi - tile_corr_lo == t_corr
                            && actual_chan == t_chan
                            && initial_len.saturating_sub(tile_start)
                                >= preflight.bucket_size as u64;
                        let work = FullTileWork {
                            row_range_idx,
                            bounds: [tile_corr_lo, tile_corr_hi, tile_ch_lo, actual_chan],
                            full_row_tile,
                        };
                        writer.push(tile_idx, can_skip_read, work, &mut apply_tile)?;
                    }
                }
            }
            writer.finish(&mut apply_tile)
        },
    )
}

fn valid_target_cube_1d(cube: &TsmCubeInfo, expected_len: usize) -> bool {
    cube.file_seq_nr >= 0
        && cube.file_offset >= 0
        && cube.cube_shape.len() == 2
        && cube.tile_shape.len() == 2
        && !cube.tile_shape.contains(&0)
        && cube.cube_shape[0] == expected_len
}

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
            let Some(cube) = header
                .cubes
                .first()
                .filter(|c| valid_target_cube_1d(c, cell_len))
            else {
                return Ok(None);
            };
            let mut rows = Vec::new();
            for (sample, row_idx) in present {
                if row_idx >= cube.cube_shape[1] || sample >= sample_limit {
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
        ) if *nr_used_row_map > 0 => {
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
            .map(|(i, rows)| (header.cubes[i].clone(), rows))
            .collect(),
    ))
}

fn prepare_patch_base(
    ctx: PatchCtx<'_>,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    expected_dt: CasacoreDataType,
    rows: &[usize],
    cell_shape: &[usize],
) -> Result<Option<(bool, PreparedPatchBase)>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan") || cell_shape.contains(&0) {
        return Ok(None);
    }
    if cell_shape
        .iter()
        .try_fold(1usize, |a, &d| a.checked_mul(d))
        .is_none()
    {
        return Err(fmt_err("tiled patch cell shape overflowed"));
    }
    let make_base = |cubes, expected_rows| PreparedPatchBase {
        table_path: ctx.table_path.to_path_buf(),
        dm_seq_nr: ctx.dm_seq_nr,
        expected_rows,
        max_run_bytes: ctx.max_run_bytes,
        cubes,
    };
    if rows.is_empty() {
        return Ok(Some((false, make_base(Vec::new(), 0))));
    }
    let mut owned_header = None;
    let (variant, header) = resolve_header(
        ctx.table_path,
        ctx.dm_seq_nr,
        read_metadata,
        &mut owned_header,
    )?;
    if header.col_data_types.as_slice() != [expected_dt] {
        return Ok(None);
    }
    let present = rows.iter().copied().enumerate();
    let cubes = match *cell_shape {
        [n_corr] => {
            group_present_by_cube_1d(dm_type_name, variant, header, present, n_corr, rows.len())?
        }
        [n_corr, n_chan] => super::slice_patch::group_present_by_cube(
            dm_type_name,
            variant,
            header,
            present,
            n_corr,
            n_chan,
            rows.len(),
        )?,
        _ => return Ok(None),
    };
    let Some(cubes) = cubes else {
        return Ok(None);
    };
    for (cube, _) in &cubes {
        checked_cube_layout(cube, expected_dt)?;
    }
    Ok(Some((header.big_endian, make_base(cubes, rows.len()))))
}

fn apply_float32_patch(
    base: PreparedPatchBase,
    big_endian: bool,
    cell_shape: &[usize],
    values: &[f32],
    label: &str,
    cache: Option<&mut TiledPatchFileCache>,
) -> Result<(), StorageError> {
    check_cell_patch_len(cell_shape, base.expected_rows, values.len(), label)?;
    let ndim = cell_shape.len() + 1;
    let native = big_endian == cfg!(target_endian = "big");
    base.apply_cubes(
        CasacoreDataType::TpFloat,
        ndim,
        cache,
        |ctx, cube, info, patches, c| {
            let (cdims, tdims) = if ndim == 2 {
                (
                    [cube.cube_shape[0], 1, cube.cube_shape[1]],
                    [cube.tile_shape[0], 1, cube.tile_shape[1]],
                )
            } else {
                (
                    [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]],
                    [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]],
                )
            };
            let [n_corr, n_chan, _] = cdims;
            let [t_corr, t_chan, t_row] = tdims;
            run_cube_tiles(
                ctx,
                cdims,
                tdims,
                info,
                patches,
                false,
                c,
                |work, rows, _, buf| {
                    let contiguous = work.full_row_tile
                        && rows.windows(2).all(|p| p[1].sample == p[0].sample + 1);
                    write_full_rows_tile_f32(
                        buf,
                        values,
                        [n_corr, n_chan],
                        [t_corr, t_chan, t_row],
                        work.bounds,
                        rows,
                        contiguous && work.bounds[3] == t_chan,
                        native,
                        big_endian,
                    );
                },
            )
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
            let src = &values[start..start + t_row * t_chan * t_corr];
            packed_bucket.copy_from_slice(tile_values_as_bytes(src));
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
    for patch in row_patches {
        let local_row = patch.pos_in_cube % t_row;
        for ch in tile_ch_lo..tile_ch_lo + actual_chan {
            let dst_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
            let src_base = (patch.sample * n_chan + ch) * n_corr;
            for corr in tile_corr_lo..tile_corr_hi {
                let off = (dst_base + (corr - tile_corr_lo)) * 4;
                let v = values[src_base + corr];
                let bytes = if big_endian {
                    v.to_be_bytes()
                } else {
                    v.to_le_bytes()
                };
                packed_bucket[off..off + 4].copy_from_slice(&bytes);
            }
        }
    }
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 2-D `Float32` columns (e.g. `WEIGHT_SPECTRUM`).
pub(crate) struct PreparedTiledFloat32RowsPatch {
    base: PreparedPatchBase,
    big_endian: bool,
    cell_shape: [usize; 2],
}

impl PreparedTiledFloat32RowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.base.max_tile_bytes(CasacoreDataType::TpFloat)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.base.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[f32]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[f32],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        apply_float32_patch(
            self.base,
            self.big_endian,
            &self.cell_shape,
            values,
            "Float32",
            cache,
        )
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
    let ctx = PatchCtx {
        table_path,
        dm_seq_nr,
        max_run_bytes,
    };
    let dt = CasacoreDataType::TpFloat;
    Ok(
        prepare_patch_base(ctx, dm_type_name, read_metadata, dt, rows, &cell_shape)?.map(
            |(big_endian, base)| PreparedTiledFloat32RowsPatch {
                base,
                big_endian,
                cell_shape,
            },
        ),
    )
}

/// Source payload for patching whole 2-D `Bool` cells in place.
#[derive(Clone, Copy)]
enum BoolPatchSource<'a> {
    Unpacked(&'a [bool]),
    Constant(bool),
    RowConstants(&'a [bool]),
    PackedBits { row_bytes: usize, bytes: &'a [u8] },
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 2-D `Bool` columns (e.g. `FLAG`).
pub(crate) struct PreparedTiledBoolRowsPatch {
    base: PreparedPatchBase,
    cell_shape: [usize; 2],
}

impl PreparedTiledBoolRowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.base.max_tile_bytes(CasacoreDataType::TpBool)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.base.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[bool]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[bool],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        check_cell_patch_len(
            &self.cell_shape,
            self.base.expected_rows,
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
        check_cell_patch_len(
            &[1],
            self.base.expected_rows,
            row_values.len(),
            "BoolRowConstants",
        )?;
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
        let cell_elems = self.cell_shape[0]
            .checked_mul(self.cell_shape[1])
            .ok_or_else(|| fmt_err("tiled BoolPackedBits cell size overflowed"))?;
        let min_row_bytes = cell_elems.div_ceil(8);
        if row_bytes != min_row_bytes {
            return Err(fmt_err(format!(
                "tiled BoolPackedBits expected row_bytes={min_row_bytes}, got {row_bytes}"
            )));
        }
        check_cell_patch_len(
            &[row_bytes],
            self.base.expected_rows,
            bytes.len(),
            "BoolPackedBits",
        )?;
        self.apply_source(BoolPatchSource::PackedBits { row_bytes, bytes }, cache)
    }

    fn apply_source(
        self,
        source: BoolPatchSource<'_>,
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        self.base.apply_cubes(
            CasacoreDataType::TpBool,
            3,
            cache,
            |ctx, cube, info, patches, c| {
                let cube_dims = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
                let tile_dims = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
                let ([n_corr, n_chan, _], [t_corr, t_chan, _]) = (cube_dims, tile_dims);
                let nrpixels = info.nrpixels;
                let mut unpacked = Vec::new();
                if t_corr != n_corr
                    || !(t_chan * t_corr).is_multiple_of(8)
                    || matches!(source, BoolPatchSource::Unpacked(_))
                {
                    unpacked.try_reserve_exact(nrpixels).map_err(|_| {
                        fmt_err(format!(
                            "tiled Bool unpack buffer of {nrpixels} bytes exceeds memory"
                        ))
                    })?;
                }
                run_cube_tiles(
                    ctx,
                    cube_dims,
                    tile_dims,
                    info,
                    patches,
                    true,
                    c,
                    |work, rows, skip, buf| {
                        let [_, _, ch_lo, actual_chan] = work.bounds;
                        if try_patch_bool_tile_packed_bytes(
                            buf,
                            source,
                            rows,
                            skip,
                            n_corr,
                            tile_dims,
                            [ch_lo, actual_chan],
                        ) {
                            return;
                        }
                        if let BoolPatchSource::Unpacked(values) = source
                            && skip
                            && t_corr == n_corr
                            && t_chan == n_chan
                            && rows.windows(2).all(|p| p[1].sample == p[0].sample + 1)
                        {
                            let start = rows[0].sample * n_chan * n_corr;
                            pack_bool_slice_aligned(buf, &values[start..start + nrpixels]);
                            return;
                        }
                        if unpacked.len() != nrpixels {
                            unpacked.resize(nrpixels, 0);
                        }
                        patch_bool_tile_unpacked(
                            buf,
                            &mut unpacked,
                            source,
                            rows,
                            skip,
                            [n_corr, n_chan],
                            tile_dims,
                            work.bounds,
                        );
                    },
                )
            },
        )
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
    let ctx = PatchCtx {
        table_path,
        dm_seq_nr,
        max_run_bytes,
    };
    let dt = CasacoreDataType::TpBool;
    Ok(
        prepare_patch_base(ctx, dm_type_name, read_metadata, dt, rows, &cell_shape)?
            .map(|(_, base)| PreparedTiledBoolRowsPatch { base, cell_shape }),
    )
}

fn pack_bool_slice_aligned(dst: &mut [u8], src: &[bool]) {
    debug_assert_eq!(src.len(), dst.len() * 8);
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
    n_corr: usize,
    [t_corr, t_chan, t_row]: [usize; 3],
    [tile_ch_lo, actual_chan]: [usize; 2],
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
        BoolPatchSource::Constant(_) | BoolPatchSource::RowConstants(_) => {
            for patch in row_patches {
                let flag = match source {
                    BoolPatchSource::Constant(v) => v,
                    BoolPatchSource::RowConstants(rows) => rows[patch.sample],
                    _ => unreachable!(),
                };
                let dst = (patch.pos_in_cube % t_row) * dst_row_stride;
                tile_buf[dst..dst + chunk_bytes].fill(if flag { 0xFF } else { 0x00 });
            }
            true
        }
        BoolPatchSource::PackedBits { row_bytes, bytes }
            if (tile_ch_lo * n_corr).is_multiple_of(8) =>
        {
            let src_chan_off = (tile_ch_lo * n_corr) / 8;
            for patch in row_patches {
                let src = patch.sample * row_bytes + src_chan_off;
                let dst = (patch.pos_in_cube % t_row) * dst_row_stride;
                tile_buf[dst..dst + chunk_bytes].copy_from_slice(&bytes[src..src + chunk_bytes]);
            }
            true
        }
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn patch_bool_tile_unpacked(
    tile_buf: &mut [u8],
    unpacked: &mut [u8],
    source: BoolPatchSource<'_>,
    row_patches: &[RowPatch],
    skip_read: bool,
    [n_corr, n_chan]: [usize; 2],
    [t_corr, t_chan, t_row]: [usize; 3],
    [tile_corr_lo, tile_corr_hi, tile_ch_lo, actual_chan]: [usize; 4],
) {
    if !skip_read {
        unpack_bool_bits(tile_buf, unpacked);
    }
    if t_corr == n_corr {
        let row_elems = actual_chan * n_corr;
        for patch in row_patches {
            let dst_start = (patch.pos_in_cube % t_row) * t_chan * t_corr;
            let dst_slice = &mut unpacked[dst_start..dst_start + row_elems];
            match source {
                BoolPatchSource::Unpacked(values) => {
                    let src = (patch.sample * n_chan + tile_ch_lo) * n_corr;
                    for (dst, &flag) in dst_slice.iter_mut().zip(&values[src..src + row_elems]) {
                        *dst = u8::from(flag);
                    }
                }
                BoolPatchSource::Constant(v) => dst_slice.fill(u8::from(v)),
                BoolPatchSource::RowConstants(rows) => dst_slice.fill(u8::from(rows[patch.sample])),
                BoolPatchSource::PackedBits { row_bytes, bytes } => {
                    let src_row = &bytes[patch.sample * row_bytes..(patch.sample + 1) * row_bytes];
                    let base = tile_ch_lo * n_corr;
                    for (k, dst) in dst_slice.iter_mut().enumerate() {
                        *dst = (src_row[(base + k) >> 3] >> ((base + k) & 7)) & 1;
                    }
                }
            }
        }
    } else {
        for patch in row_patches {
            let local_row = patch.pos_in_cube % t_row;
            for ch in tile_ch_lo..tile_ch_lo + actual_chan {
                let dst_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
                for corr in tile_corr_lo..tile_corr_hi {
                    let val = match source {
                        BoolPatchSource::PackedBits { row_bytes, bytes } => {
                            let bit = ch * n_corr + corr;
                            let row =
                                &bytes[patch.sample * row_bytes..(patch.sample + 1) * row_bytes];
                            (row[bit >> 3] >> (bit & 7)) & 1
                        }
                        BoolPatchSource::Unpacked(values) => {
                            u8::from(values[(patch.sample * n_chan + ch) * n_corr + corr])
                        }
                        BoolPatchSource::Constant(v) => u8::from(v),
                        BoolPatchSource::RowConstants(rows) => u8::from(rows[patch.sample]),
                    };
                    unpacked[dst_base + (corr - tile_corr_lo)] = val;
                }
            }
        }
    }
    write_bool_bits_from_bytes(tile_buf, 0, unpacked);
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` 1-D `Float32` columns (e.g. `WEIGHT`, `SIGMA`).
pub(crate) struct PreparedTiledFloat32Vec1DRowsPatch {
    base: PreparedPatchBase,
    big_endian: bool,
    cell_len: usize,
}

impl PreparedTiledFloat32Vec1DRowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.base.max_tile_bytes(CasacoreDataType::TpFloat)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.base.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[f32]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[f32],
        cache: Option<&mut TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        let len = [self.cell_len];
        apply_float32_patch(
            self.base,
            self.big_endian,
            &len,
            values,
            "Float32Vec1D",
            cache,
        )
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
    let ctx = PatchCtx {
        table_path,
        dm_seq_nr,
        max_run_bytes,
    };
    let dt = CasacoreDataType::TpFloat;
    Ok(
        prepare_patch_base(ctx, dm_type_name, read_metadata, dt, rows, &[cell_len])?.map(
            |(big_endian, base)| PreparedTiledFloat32Vec1DRowsPatch {
                base,
                big_endian,
                cell_len,
            },
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
    use crate::{ColumnSchema, DataManagerKind, EndianFormat, Table, TableOptions, TableSchema};

    fn make_f32_table(
        dir: &Path,
        shapes: &[[usize; 2]],
        endian: EndianFormat,
    ) -> (u32, TiledReadMetadata) {
        let col = ColumnSchema::array_variable("W", PrimitiveType::Float32, Some(2));
        let mut t = Table::with_schema(TableSchema::new(vec![col]).unwrap());
        for (i, &[nc, nch]) in shapes.iter().enumerate() {
            let a = ArrayD::from_elem(IxDyn(&[nc, nch]), (i + 1) as f32);
            let f = RecordField::new("W", Value::Array(ArrayValue::Float32(a)));
            t.add_row(RecordValue::new(vec![f])).unwrap();
        }
        let opts = TableOptions::new(dir)
            .with_data_manager(DataManagerKind::TiledShapeStMan)
            .with_endian_format(endian);
        t.save(opts).unwrap();
        let ctrl = dir.join(crate::storage::TABLE_CONTROL_FILE);
        let TableDatResult::Plain(dat) = read_table_dat_dispatch(&ctrl).unwrap() else {
            panic!()
        };
        let meta = TiledReadMetadata::open(dir, &dat.column_set.data_managers).unwrap();
        (dat.column_set.data_managers[0].seq_nr, meta)
    }

    fn cube_info(shape: Vec<usize>, file_seq_nr: i32) -> TsmCubeInfo {
        TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: shape.clone(),
            tile_shape: shape,
            file_seq_nr,
            file_offset: 0,
        }
    }

    fn rp(sample: usize, pos_in_cube: usize) -> RowPatch {
        RowPatch {
            sample,
            pos_in_cube,
        }
    }

    #[test]
    fn tile_run_writer_and_limits_guard_overflow_zero_bucket_and_usize_max() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("t.tsm");
        std::fs::write(&p, [0u8; 64]).unwrap();
        let rw = || OpenOptions::new().read(true).write(true).open(&p).unwrap();
        let mut w0 = TileRunWriter::<()>::new(rw(), 0, 0, 64);
        assert!(matches!(
            w0.push(0, true, (), &mut |_, _, _| {}),
            Err(StorageError::FormatMismatch(_))
        ));
        let mut w1 = TileRunWriter::<()>::new(rw(), u64::MAX - 4, 8, 64);
        w1.push(usize::MAX, true, (), &mut |_, _, _| {}).unwrap();
        assert!(matches!(
            w1.finish(&mut |_, _, _| {}),
            Err(StorageError::FormatMismatch(_))
        ));
        let cubes = vec![(cube_info(vec![usize::MAX, 2, 1], 0), Vec::new())];
        let base = PreparedPatchBase {
            table_path: PathBuf::new(),
            dm_seq_nr: 0,
            expected_rows: 1,
            max_run_bytes: 0,
            cubes,
        };
        assert_eq!(base.max_tile_bytes(CasacoreDataType::TpFloat), usize::MAX);
        assert!(matches!(
            check_cell_patch_len(&[usize::MAX, 2], 1, 0, "F"),
            Err(StorageError::FormatMismatch(_))
        ));
    }

    #[test]
    fn multi_cube_preflight_leaves_first_cube_untouched_when_later_cube_is_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let (seq, _) = make_f32_table(dir.path(), &[[2, 2], [2, 2]], EndianFormat::BigEndian);
        let tsm0 = tsm_data_path(dir.path(), seq, 0);
        let before0 = std::fs::read(&tsm0).unwrap();
        std::fs::write(tsm_data_path(dir.path(), seq, 1), [0u8; 4]).unwrap();
        let cubes = vec![
            (cube_info(vec![2, 2, 1], 0), vec![rp(0, 0)]),
            (cube_info(vec![2, 2, 1], 1), vec![rp(1, 0)]),
        ];
        let base = PreparedPatchBase {
            table_path: dir.path().to_path_buf(),
            dm_seq_nr: seq,
            expected_rows: 2,
            max_run_bytes: 0,
            cubes,
        };
        let patch = PreparedTiledFloat32RowsPatch {
            base,
            big_endian: true,
            cell_shape: [2, 2],
        };
        assert!(matches!(
            patch.apply_slice(&[99.0; 8]),
            Err(StorageError::FormatMismatch(_))
        ));
        assert_eq!(std::fs::read(&tsm0).unwrap(), before0);
    }

    #[cfg(unix)]
    #[test]
    fn file_cache_detects_replaced_tsm_inode_and_rejects_hardlinks() {
        let dir = tempfile::tempdir().unwrap();
        let (seq, meta) = make_f32_table(dir.path(), &[[2, 2]], EndianFormat::LittleEndian);
        let tsm = tsm_data_path(dir.path(), seq, 0);
        let mut cache = TiledPatchFileCache::new();
        let _ = cache.open_tsm_file(dir.path(), seq, 0).unwrap();
        let fresh = dir.path().join("fresh.tsm");
        std::fs::copy(&tsm, &fresh).unwrap();
        std::fs::rename(&fresh, &tsm).unwrap();
        let prep = || {
            let p = dir.path();
            prepare_tiled_column_float32_rows(p, seq, "TiledShapeStMan", &meta, &[0], [2, 2], 0)
                .unwrap()
                .unwrap()
        };
        let before_epoch = crate::write_epoch();
        prep()
            .apply_slice_with_cache(&[11.0, 12.0, 13.0, 14.0], Some(&mut cache))
            .unwrap();
        assert!(crate::write_epoch() > before_epoch);
        let tbl = Table::open(TableOptions::new(dir.path())).unwrap();
        let exp = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![11.0, 13.0, 12.0, 14.0]).unwrap();
        assert_eq!(
            tbl.cell_accessor(0, "W").unwrap().array().unwrap(),
            &ArrayValue::Float32(exp)
        );
        let alias = dir.path().join("shared.tsm");
        std::fs::hard_link(&tsm, &alias).unwrap();
        let before = std::fs::read(&alias).unwrap();
        assert!(
            prep()
                .apply_slice_with_cache(&[0.0; 4], Some(&mut cache))
                .is_err()
        );
        assert_eq!(std::fs::read(&alias).unwrap(), before);
    }
}
