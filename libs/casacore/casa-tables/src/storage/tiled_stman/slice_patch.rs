// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct in-place patching of 2-D `Complex32` frequency windows in single-column
//! `TiledShapeStMan` and `TiledColumnStMan` storage managers.

use std::collections::BTreeMap;

use ndarray::{ArrayView3, Axis};

use super::columns::{ShapeRowMapping, shape_row_location};
use super::*;

/// Parameters for a direct in-place `Complex32` window patch across selected rows.
#[doc(hidden)]
pub struct TiledComplex32WindowPatch<'a> {
    /// Pairs `(sample_index_in_values, physical_table_row)` to write.
    pub present: &'a [(usize, usize)],
    /// First target channel index inside each cell.
    pub first_channel: usize,
    /// Total channel count of every touched cell.
    pub cell_channels: usize,
    /// Total correlation count of every touched cell.
    pub cell_correlations: usize,
    /// Target correlation indices corresponding to axis 2 of `values`.
    pub products: &'a [usize],
    /// Replacement visibilities indexed by `[sample, channel - first_channel, product]`.
    pub values: ArrayView3<'a, Complex32>,
    /// Optional per-element write mask with the same shape as `values`.
    pub written: Option<ArrayView3<'a, bool>>,
}

#[derive(Clone, Copy)]
pub(super) struct RowPatch {
    pub(super) sample: usize,
    pub(super) pos_in_cube: usize,
}

struct WindowPlan<'p, 'a> {
    patch: &'p TiledComplex32WindowPatch<'a>,
    ch_start: usize,
    ch_end: usize,
    product_for_corr: &'p [Option<usize>],
    identity_products: bool,
}

pub(crate) struct PreparedTiledComplex32WindowPatch {
    table_path: PathBuf,
    dm_seq_nr: u32,
    big_endian: bool,
    ch_start: usize,
    ch_end: usize,
    product_for_corr: Vec<Option<usize>>,
    identity_products: bool,
    max_run_bytes: usize,
    cubes: Vec<(TsmCubeInfo, Vec<RowPatch>)>,
}

impl PreparedTiledComplex32WindowPatch {
    pub(crate) fn apply<'p, 'a>(
        self,
        patch: &'p TiledComplex32WindowPatch<'a>,
    ) -> Result<(), StorageError> {
        let plan = WindowPlan {
            patch,
            ch_start: self.ch_start,
            ch_end: self.ch_end,
            product_for_corr: &self.product_for_corr,
            identity_products: self.identity_products,
        };
        for (cube, cube_patches) in self.cubes {
            patch_cube_window(
                &self.table_path,
                self.dm_seq_nr,
                self.big_endian,
                &cube,
                &plan,
                &cube_patches,
                self.max_run_bytes,
            )?;
        }
        Ok(())
    }
}

/// Direct in-place full-cell row patcher for single-column `TiledShapeStMan`
/// and `TiledColumnStMan` `Complex32` columns.
pub(crate) struct PreparedTiledComplex32RowsPatch {
    table_path: PathBuf,
    dm_seq_nr: u32,
    big_endian: bool,
    cell_shape: [usize; 2],
    expected_rows: usize,
    max_run_bytes: usize,
    cubes: Vec<(TsmCubeInfo, Vec<RowPatch>)>,
}

impl PreparedTiledComplex32RowsPatch {
    pub(crate) fn max_tile_bytes(&self) -> usize {
        self.cubes
            .iter()
            .map(|(cube, _)| cube.tile_shape.iter().product::<usize>().saturating_mul(8))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn set_max_run_bytes(&mut self, bytes: usize) {
        self.max_run_bytes = bytes;
    }

    pub(crate) fn apply_slice(self, values: &[Complex32]) -> Result<(), StorageError> {
        self.apply_slice_with_cache(values, None)
    }

    pub(crate) fn apply_slice_with_cache(
        self,
        values: &[Complex32],
        mut cache: Option<&mut super::typed_patch::TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        let Some(expected_samples) = self.cell_shape[0]
            .checked_mul(self.cell_shape[1])
            .and_then(|cell| cell.checked_mul(self.expected_rows))
        else {
            return Err(StorageError::FormatMismatch(
                "tiled Complex32 patch size overflowed".to_string(),
            ));
        };
        if values.len() != expected_samples {
            return Err(StorageError::FormatMismatch(format!(
                "tiled Complex32 patch expected {expected_samples} samples, got {}",
                values.len()
            )));
        }
        for (cube, cube_patches) in self.cubes {
            patch_cube_full_rows(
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

    pub(crate) fn apply_constant(self, value: Complex32) -> Result<(), StorageError> {
        self.apply_constant_with_cache(value, None)
    }

    pub(crate) fn apply_constant_with_cache(
        self,
        value: Complex32,
        mut cache: Option<&mut super::typed_patch::TiledPatchFileCache>,
    ) -> Result<(), StorageError> {
        let mut elem_bytes = [0u8; 8];
        write_complex32_component_bytes(&mut elem_bytes, value, self.big_endian);
        for (cube, cube_patches) in self.cubes {
            patch_cube_constant(
                &self.table_path,
                self.dm_seq_nr,
                &cube,
                &cube_patches,
                elem_bytes,
                self.max_run_bytes,
                cache.as_deref_mut(),
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_tiled_column_complex32_rows(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    rows: &[usize],
    cell_shape: [usize; 2],
    max_run_bytes: usize,
) -> Result<Option<PreparedTiledComplex32RowsPatch>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan")
        || cell_shape[0] == 0
        || cell_shape[1] == 0
    {
        return Ok(None);
    }
    if rows.is_empty() {
        return Ok(Some(PreparedTiledComplex32RowsPatch {
            table_path: table_path.to_path_buf(),
            dm_seq_nr,
            big_endian: false,
            cell_shape,
            expected_rows: 0,
            max_run_bytes,
            cubes: Vec::new(),
        }));
    }
    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    if !matches!(
        header.col_data_types.as_slice(),
        [CasacoreDataType::TpComplex]
    ) {
        return Ok(None);
    }
    let Some(cubes) = group_present_by_cube(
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
    Ok(Some(PreparedTiledComplex32RowsPatch {
        table_path: table_path.to_path_buf(),
        dm_seq_nr,
        big_endian: header.big_endian,
        cell_shape,
        expected_rows: rows.len(),
        max_run_bytes,
        cubes,
    }))
}

pub(crate) fn prepare_tiled_column_complex32_window(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    patch: &TiledComplex32WindowPatch<'_>,
    max_run_bytes: usize,
) -> Result<Option<PreparedTiledComplex32WindowPatch>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan") {
        return Ok(None);
    }
    let Some((ch_start, ch_end, product_for_corr, identity_products)) =
        build_window_geometry(patch)
    else {
        return Ok(None);
    };
    if patch.present.is_empty() || ch_start == ch_end || patch.products.is_empty() {
        return Ok(Some(PreparedTiledComplex32WindowPatch {
            table_path: table_path.to_path_buf(),
            dm_seq_nr,
            big_endian: false,
            ch_start,
            ch_end,
            product_for_corr,
            identity_products,
            max_run_bytes,
            cubes: Vec::new(),
        }));
    }

    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    if !matches!(
        header.col_data_types.as_slice(),
        [CasacoreDataType::TpComplex]
    ) {
        return Ok(None);
    }
    let Some(cubes) = group_present_by_cube(
        dm_type_name,
        variant,
        header,
        patch.present.iter().copied(),
        patch.cell_correlations,
        patch.cell_channels,
        patch.values.shape()[0],
    )?
    else {
        return Ok(None);
    };
    Ok(Some(PreparedTiledComplex32WindowPatch {
        table_path: table_path.to_path_buf(),
        dm_seq_nr,
        big_endian: header.big_endian,
        ch_start,
        ch_end,
        product_for_corr,
        identity_products,
        max_run_bytes,
        cubes,
    }))
}

pub(super) fn resolve_header<'a>(
    table_path: &Path,
    dm_seq_nr: u32,
    read_metadata: &'a TiledReadMetadata,
    owned_header: &'a mut Option<(TiledVariant, TiledStManHeader)>,
) -> Result<(&'a TiledVariant, &'a TiledStManHeader), StorageError> {
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    if let Ok(read_header) = read_metadata.header(dm_seq_nr)
        && read_header.matches_file(&header_path)
    {
        return Ok((&read_header.variant, &read_header.header));
    }
    let loaded = read_tiled_header(&header_path)?;
    let (variant, header) = owned_header.insert(loaded);
    Ok((variant, header))
}

fn build_window_geometry(
    patch: &TiledComplex32WindowPatch<'_>,
) -> Option<(usize, usize, Vec<Option<usize>>, bool)> {
    let shape = patch.values.shape();
    let delivered_channels = shape[1];
    let delivered_products = shape[2];
    if delivered_products != patch.products.len() {
        return None;
    }
    if patch
        .written
        .as_ref()
        .is_some_and(|written| written.shape() != shape)
    {
        return None;
    }
    let ch_start = patch.first_channel;
    let ch_end = ch_start.checked_add(delivered_channels)?;
    if ch_end > patch.cell_channels {
        return None;
    }
    let mut product_for_corr = vec![None; patch.cell_correlations];
    for (prod_idx, &corr) in patch.products.iter().enumerate() {
        if corr >= patch.cell_correlations || product_for_corr[corr].is_some() {
            return None;
        }
        product_for_corr[corr] = Some(prod_idx);
    }
    let identity_products = patch
        .products
        .iter()
        .copied()
        .eq(0..patch.cell_correlations);
    Some((ch_start, ch_end, product_for_corr, identity_products))
}

type CubeWindowPatches = Vec<(TsmCubeInfo, Vec<RowPatch>)>;

pub(super) fn group_present_by_cube(
    dm_type_name: &str,
    variant: &TiledVariant,
    header: &TiledStManHeader,
    present: impl Iterator<Item = (usize, usize)>,
    cell_correlations: usize,
    cell_channels: usize,
    sample_limit: usize,
) -> Result<Option<CubeWindowPatches>, StorageError> {
    let mut by_cube: BTreeMap<usize, Vec<RowPatch>> = BTreeMap::new();
    match (dm_type_name, variant) {
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let Some(cube) = header.cubes.first() else {
                return Ok(None);
            };
            if !valid_target_cube(cube, cell_correlations, cell_channels) {
                return Ok(None);
            }
            let row_limit = cube.cube_shape[2];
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
                if !valid_target_cube(cube, cell_correlations, cell_channels)
                    || pos_in_cube >= cube.cube_shape[2]
                {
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

fn valid_target_cube(
    cube: &TsmCubeInfo,
    expected_correlations: usize,
    expected_channels: usize,
) -> bool {
    cube.file_seq_nr >= 0
        && cube.file_offset >= 0
        && cube.cube_shape.len() == 3
        && cube.tile_shape.len() == 3
        && !cube.tile_shape.contains(&0)
        && cube.cube_shape[0] == expected_correlations
        && cube.cube_shape[1] == expected_channels
}

fn patch_cube_window(
    table_path: &Path,
    dm_seq_nr: u32,
    big_endian: bool,
    cube: &TsmCubeInfo,
    plan: &WindowPlan<'_, '_>,
    cube_patches: &[RowPatch],
    max_run_bytes: usize,
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape);
    let (sorted_storage, row_tiles) = super::typed_patch::partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };

    let tsm_path = tsm_data_path(table_path, dm_seq_nr, cube.file_seq_nr as u32);
    let mut file = OpenOptions::new().read(true).write(true).open(&tsm_path)?;
    let mut file_len = file.metadata()?.len();
    let initial_len = file_len;
    let mut run_buf = Vec::new();
    let t_ch_start = plan.ch_start / t_chan;
    let t_ch_end = (plan.ch_end - 1) / t_chan + 1;
    let active_corr_tiles: Vec<usize> = (0..corr_tiles)
        .filter(|&corr_tile| {
            let lo = corr_tile * t_corr;
            let hi = (lo + t_corr).min(n_corr);
            (lo..hi).any(|corr| plan.product_for_corr[corr].is_some())
        })
        .collect();

    let mut writer = super::typed_patch::TileRunWriter::with_borrowed(
        &mut file,
        &mut file_len,
        &mut run_buf,
        cube.file_offset as u64,
        bucket_size,
        max_run_bytes,
    );
    let mut apply_tile = |(row_range_idx, chan_tile, corr_tile): (usize, usize, usize),
                          _skip_read: bool,
                          packed_bucket: &mut [u8]| {
        let (_, ref range) = row_tiles[row_range_idx];
        let row_patches = &patches[range.clone()];
        let tile_ch_lo = chan_tile * t_chan;
        let tile_ch_hi = (tile_ch_lo + t_chan).min(n_chan);
        let overlap_ch_lo = tile_ch_lo.max(plan.ch_start);
        let overlap_ch_hi = tile_ch_hi.min(plan.ch_end);
        let tile_corr_lo = corr_tile * t_corr;
        let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
        patch_single_tile(
            packed_bucket,
            plan,
            big_endian,
            [t_corr, t_chan, t_row],
            [
                tile_corr_lo,
                tile_corr_hi,
                tile_ch_lo,
                overlap_ch_lo,
                overlap_ch_hi,
            ],
            row_patches,
        );
    };

    for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
        let row_patches = &patches[range.clone()];
        let full_row_tile = is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
        for chan_tile in t_ch_start..t_ch_end {
            let tile_ch_lo = chan_tile * t_chan;
            let tile_ch_hi = (tile_ch_lo + t_chan).min(n_chan);
            let overlap_ch_lo = tile_ch_lo.max(plan.ch_start);
            let overlap_ch_hi = tile_ch_hi.min(plan.ch_end);
            let actual_chan_extent = tile_ch_hi - tile_ch_lo;
            for &corr_tile in &active_corr_tiles {
                let tile_corr_lo = corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                let tile_idx = (row_tile_idx * chan_tiles + chan_tile) * corr_tiles + corr_tile;
                let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                let can_skip_read = full_row_tile
                    && tile_corr_hi - tile_corr_lo == t_corr
                    && actual_chan_extent == t_chan
                    && tile_ch_lo >= plan.ch_start
                    && tile_ch_hi <= plan.ch_end
                    && initial_len.saturating_sub(tile_start) >= bucket_size as u64
                    && all_corrs_covered(plan.product_for_corr, tile_corr_lo..tile_corr_hi)
                    && tile_fully_written(
                        plan,
                        row_patches,
                        overlap_ch_lo..overlap_ch_hi,
                        tile_corr_lo..tile_corr_hi,
                    );
                writer.push(
                    tile_idx,
                    can_skip_read,
                    (row_range_idx, chan_tile, corr_tile),
                    &mut apply_tile,
                )?;
            }
        }
    }
    writer.finish(&mut apply_tile)
}

fn all_corrs_covered(product_for_corr: &[Option<usize>], corrs: std::ops::Range<usize>) -> bool {
    corrs
        .into_iter()
        .all(|corr| product_for_corr[corr].is_some())
}

fn tile_fully_written(
    plan: &WindowPlan<'_, '_>,
    row_patches: &[RowPatch],
    overlap_ch: std::ops::Range<usize>,
    tile_corrs: std::ops::Range<usize>,
) -> bool {
    let Some(written) = plan.patch.written else {
        return true;
    };
    let local_ch_start = overlap_ch.start - plan.ch_start;
    let local_ch_end = overlap_ch.end - plan.ch_start;
    let contiguous_all_corrs =
        plan.identity_products && tile_corrs == (0..plan.patch.cell_correlations);
    for patch in row_patches {
        if contiguous_all_corrs
            && let Some(row_slice) = written.index_axis(Axis(0), patch.sample).as_slice()
        {
            let span = local_ch_start * plan.patch.cell_correlations
                ..local_ch_end * plan.patch.cell_correlations;
            if row_slice[span].contains(&false) {
                return false;
            }
            continue;
        }
        for ch in local_ch_start..local_ch_end {
            for corr in tile_corrs.clone() {
                if let Some(prod) = plan.product_for_corr[corr]
                    && !written[[patch.sample, ch, prod]]
                {
                    return false;
                }
            }
        }
    }
    true
}

fn patch_single_tile(
    packed_bucket: &mut [u8],
    plan: &WindowPlan<'_, '_>,
    big_endian: bool,
    tile_shape: [usize; 3],
    bounds: [usize; 5],
    row_patches: &[RowPatch],
) {
    let [t_corr, t_chan, t_row] = tile_shape;
    let [
        tile_corr_lo,
        tile_corr_hi,
        tile_ch_lo,
        overlap_ch_lo,
        overlap_ch_hi,
    ] = bounds;
    let n_corr = plan.patch.cell_correlations;
    let native_endian = big_endian == cfg!(target_endian = "big");
    let local_ch_start = overlap_ch_lo - plan.ch_start;
    let local_ch_end = overlap_ch_hi - plan.ch_start;
    let fast_contiguous = plan.identity_products && t_corr == n_corr && native_endian;

    for patch in row_patches {
        let local_row = patch.pos_in_cube % t_row;
        if fast_contiguous
            && let Some(val_slice) = plan
                .patch
                .values
                .index_axis(Axis(0), patch.sample)
                .as_slice()
        {
            let elem_range = local_ch_start * n_corr..local_ch_end * n_corr;
            let row_fully_written = match plan.patch.written {
                None => true,
                Some(written) => written
                    .index_axis(Axis(0), patch.sample)
                    .as_slice()
                    .is_some_and(|slice| !slice[elem_range.clone()].contains(&false)),
            };
            if row_fully_written {
                let dst_start = ((local_row * t_chan + (overlap_ch_lo - tile_ch_lo)) * t_corr) * 8;
                let src_bytes = tile_values_as_bytes(&val_slice[elem_range]);
                packed_bucket[dst_start..dst_start + src_bytes.len()].copy_from_slice(src_bytes);
                continue;
            }
        }
        for ch in overlap_ch_lo..overlap_ch_hi {
            let rel_ch = ch - plan.ch_start;
            let pixel_row_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
            for corr in tile_corr_lo..tile_corr_hi {
                let Some(prod) = plan.product_for_corr[corr] else {
                    continue;
                };
                if plan
                    .patch
                    .written
                    .is_some_and(|written| !written[[patch.sample, rel_ch, prod]])
                {
                    continue;
                }
                let off = (pixel_row_base + (corr - tile_corr_lo)) * 8;
                let value = plan.patch.values[[patch.sample, rel_ch, prod]];
                write_complex32_component_bytes(&mut packed_bucket[off..], value, big_endian);
            }
        }
    }
}

pub(super) fn is_full_row_tile(
    n_rows: usize,
    row_tile_idx: usize,
    t_row: usize,
    row_patches: &[RowPatch],
) -> bool {
    n_rows - row_tile_idx * t_row >= t_row
        && row_patches.len() == t_row
        && row_patches
            .iter()
            .enumerate()
            .all(|(local, patch)| patch.pos_in_cube == row_tile_idx * t_row + local)
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_full_rows(
    table_path: &Path,
    dm_seq_nr: u32,
    big_endian: bool,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    values: &[Complex32],
    max_run_bytes: usize,
    cache: Option<&mut super::typed_patch::TiledPatchFileCache>,
) -> Result<(), StorageError> {
    super::typed_patch::with_tsm_file(
        cache,
        table_path,
        dm_seq_nr,
        cube.file_seq_nr as u32,
        |file, file_len, run_buf| {
            patch_cube_full_rows_on_file(
                file,
                file_len,
                run_buf,
                big_endian,
                cube,
                cube_patches,
                values,
                max_run_bytes,
            )
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_full_rows_on_file(
    file: &mut File,
    file_len: &mut u64,
    run_buf: &mut Vec<u8>,
    big_endian: bool,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    values: &[Complex32],
    max_run_bytes: usize,
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape);
    let initial_len = *file_len;
    let native_endian = big_endian == cfg!(target_endian = "big");
    let (sorted_storage, row_tiles) = super::typed_patch::partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    let mut writer = super::typed_patch::TileRunWriter::with_borrowed(
        file,
        file_len,
        run_buf,
        cube.file_offset as u64,
        bucket_size,
        max_run_bytes,
    );
    let mut apply_tile = |(row_range_idx, chan_tile, corr_tile): (usize, usize, usize),
                          _skip_read: bool,
                          packed_bucket: &mut [u8]| {
        let (row_tile_idx, ref range) = row_tiles[row_range_idx];
        let row_patches = &patches[range.clone()];
        let full_row_tile = is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
        let contiguous_samples = full_row_tile
            && row_patches
                .windows(2)
                .all(|pair| pair[1].sample == pair[0].sample + 1);
        let tile_ch_lo = chan_tile * t_chan;
        let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
        let tile_corr_lo = corr_tile * t_corr;
        let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
        write_full_rows_tile(
            packed_bucket,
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
        let full_row_tile = is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
        for chan_tile in 0..chan_tiles {
            let tile_ch_lo = chan_tile * t_chan;
            let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
            for corr_tile in 0..corr_tiles {
                let tile_corr_lo = corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                let tile_idx = (row_tile_idx * chan_tiles + chan_tile) * corr_tiles + corr_tile;
                let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                let can_skip_read = full_row_tile
                    && tile_corr_hi - tile_corr_lo == t_corr
                    && actual_chan == t_chan
                    && initial_len.saturating_sub(tile_start) >= bucket_size as u64;
                writer.push(
                    tile_idx,
                    can_skip_read,
                    (row_range_idx, chan_tile, corr_tile),
                    &mut apply_tile,
                )?;
            }
        }
    }
    writer.finish(&mut apply_tile)
}

#[allow(clippy::too_many_arguments)]
fn write_full_rows_tile(
    packed_bucket: &mut [u8],
    values: &[Complex32],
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
            let dst_start = (local_row * t_chan * t_corr) * 8;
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
                let off = (dst_base + (corr - tile_corr_lo)) * 8;
                write_complex32_component_bytes(
                    &mut packed_bucket[off..],
                    values[src_base + corr],
                    big_endian,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_constant(
    table_path: &Path,
    dm_seq_nr: u32,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    elem_bytes: [u8; 8],
    max_run_bytes: usize,
    cache: Option<&mut super::typed_patch::TiledPatchFileCache>,
) -> Result<(), StorageError> {
    super::typed_patch::with_tsm_file(
        cache,
        table_path,
        dm_seq_nr,
        cube.file_seq_nr as u32,
        |file, file_len, run_buf| {
            patch_cube_constant_on_file(
                file,
                file_len,
                run_buf,
                cube,
                cube_patches,
                elem_bytes,
                max_run_bytes,
            )
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn patch_cube_constant_on_file(
    file: &mut File,
    file_len: &mut u64,
    run_buf: &mut Vec<u8>,
    cube: &TsmCubeInfo,
    cube_patches: &[RowPatch],
    elem_bytes: [u8; 8],
    max_run_bytes: usize,
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape);
    let initial_len = *file_len;
    let (sorted_storage, row_tiles) = super::typed_patch::partition_row_tiles(cube_patches, t_row);
    let patches = if sorted_storage.is_empty() {
        cube_patches
    } else {
        sorted_storage.as_slice()
    };
    let mut writer = super::typed_patch::TileRunWriter::with_borrowed(
        file,
        file_len,
        run_buf,
        cube.file_offset as u64,
        bucket_size,
        max_run_bytes,
    );
    let mut apply_tile = |(row_range_idx, chan_tile, corr_tile): (usize, usize, usize),
                          can_skip_read: bool,
                          packed_bucket: &mut [u8]| {
        if can_skip_read {
            for chunk in packed_bucket.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&elem_bytes);
            }
            return;
        }
        let (_, ref range) = row_tiles[row_range_idx];
        let row_patches = &patches[range.clone()];
        let tile_ch_lo = chan_tile * t_chan;
        let tile_ch_hi = (tile_ch_lo + t_chan).min(n_chan);
        let tile_corr_lo = corr_tile * t_corr;
        let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
        for patch in row_patches {
            let local_row = patch.pos_in_cube % t_row;
            for ch in tile_ch_lo..tile_ch_hi {
                let dst_base = (local_row * t_chan + (ch - tile_ch_lo)) * t_corr;
                for corr in tile_corr_lo..tile_corr_hi {
                    let off = (dst_base + (corr - tile_corr_lo)) * 8;
                    packed_bucket[off..off + 8].copy_from_slice(&elem_bytes);
                }
            }
        }
    };

    for (row_range_idx, &(row_tile_idx, ref range)) in row_tiles.iter().enumerate() {
        let row_patches = &patches[range.clone()];
        let full_row_tile = is_full_row_tile(n_rows, row_tile_idx, t_row, row_patches);
        for chan_tile in 0..chan_tiles {
            let tile_ch_lo = chan_tile * t_chan;
            let actual_chan = (tile_ch_lo + t_chan).min(n_chan) - tile_ch_lo;
            for corr_tile in 0..corr_tiles {
                let tile_corr_lo = corr_tile * t_corr;
                let tile_corr_hi = (tile_corr_lo + t_corr).min(n_corr);
                let tile_idx = (row_tile_idx * chan_tiles + chan_tile) * corr_tiles + corr_tile;
                let tile_start = cube.file_offset as u64 + (tile_idx * bucket_size) as u64;
                let can_skip_read = full_row_tile
                    && tile_corr_hi - tile_corr_lo == t_corr
                    && actual_chan == t_chan
                    && initial_len.saturating_sub(tile_start) >= bucket_size as u64;
                writer.push(
                    tile_idx,
                    can_skip_read,
                    (row_range_idx, chan_tile, corr_tile),
                    &mut apply_tile,
                )?;
            }
        }
    }
    writer.finish(&mut apply_tile)
}

/// Lock-free private `.tsm` staging writer for newly created `Complex32`
/// single-column tiled managers (e.g. `applycal` creating `CORRECTED_DATA`).
///
/// Writes into a private `TempDir` inside the table directory so the files sit
/// on the same filesystem for O(1) atomic rename on commit while `Drop` cleans
/// up automatically on cancellation, error, or snapshot rejection.
pub(crate) struct StagedTiledComplex32Files {
    pub(crate) table_path: PathBuf,
    pub(crate) source_column: String,
    pub(crate) target_column: String,
    pub(crate) target_dm_name: String,
    pub(crate) source_dm_seq_nr: u32,
    pub(crate) dm_type_name: String,
    variant: TiledVariant,
    header: TiledStManHeader,
    stage_dir: tempfile::TempDir,
    files: HashMap<u32, (File, u64)>,
    run_buf: Vec<u8>,
    max_run_bytes: usize,
    written_rows: usize,
    expected_rows: usize,
}

impl std::fmt::Debug for StagedTiledComplex32Files {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedTiledComplex32Files")
            .field("table_path", &self.table_path)
            .field("source_column", &self.source_column)
            .field("target_column", &self.target_column)
            .field("source_dm_seq_nr", &self.source_dm_seq_nr)
            .field("written_rows", &self.written_rows)
            .field("expected_rows", &self.expected_rows)
            .finish()
    }
}

impl StagedTiledComplex32Files {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare(
        table_path: &Path,
        source_column: &str,
        target_column: &str,
        target_dm_name: &str,
        source_dm_seq_nr: u32,
        dm_type_name: &str,
        expected_rows: usize,
        max_run_bytes: usize,
    ) -> Result<Option<Self>, StorageError> {
        if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan") || expected_rows == 0 {
            return Ok(None);
        }
        let source_header_path = table_path.join(format!("table.f{source_dm_seq_nr}"));
        let (variant, header) = read_tiled_header(&source_header_path)?;
        if header.col_data_types.as_slice() != [CasacoreDataType::TpComplex]
            || header.nrrow != expected_rows as u64
            || header.files.iter().flatten().next().is_none()
        {
            return Ok(None);
        }
        let stage_dir = tempfile::Builder::new()
            .prefix(".casa-rs-staged-tsm-")
            .tempdir_in(table_path)?;
        let mut files = HashMap::new();
        for file_info in header.files.iter().flatten() {
            let source_data_path = tsm_data_path(table_path, source_dm_seq_nr, file_info.seq_nr);
            let source_len = std::fs::metadata(&source_data_path)?.len();
            let header_len = u64::try_from(file_info.length).unwrap_or(0);
            let target_len = source_len.max(header_len);
            let staged_path = stage_dir.path().join(format!("tsm_{}", file_info.seq_nr));
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&staged_path)?;
            file.set_len(target_len)?;
            files.insert(file_info.seq_nr, (file, target_len));
        }
        Ok(Some(Self {
            table_path: table_path.to_path_buf(),
            source_column: source_column.to_string(),
            target_column: target_column.to_string(),
            target_dm_name: target_dm_name.to_string(),
            source_dm_seq_nr,
            dm_type_name: dm_type_name.to_string(),
            variant,
            header,
            stage_dir,
            files,
            run_buf: Vec::new(),
            max_run_bytes,
            written_rows: 0,
            expected_rows,
        }))
    }

    pub(crate) fn write_rows(
        &mut self,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[Complex32],
    ) -> Result<bool, StorageError> {
        if rows.is_empty() {
            return Ok(true);
        }
        let Some(expected_samples) = cell_shape[0]
            .checked_mul(cell_shape[1])
            .and_then(|cell| cell.checked_mul(rows.len()))
        else {
            return Err(StorageError::FormatMismatch(
                "staged Complex32 write size overflowed".to_string(),
            ));
        };
        if values.len() != expected_samples {
            return Err(StorageError::FormatMismatch(format!(
                "staged Complex32 write expected {expected_samples} samples, got {}",
                values.len()
            )));
        }
        let Some(cubes) = group_present_by_cube(
            &self.dm_type_name,
            &self.variant,
            &self.header,
            rows.iter().copied().enumerate(),
            cell_shape[0],
            cell_shape[1],
            rows.len(),
        )?
        else {
            return Ok(false);
        };
        for (cube, cube_patches) in cubes {
            let file_seq = cube.file_seq_nr as u32;
            let Some((file, file_len)) = self.files.get_mut(&file_seq) else {
                return Ok(false);
            };
            patch_cube_full_rows_on_file(
                file,
                file_len,
                &mut self.run_buf,
                self.header.big_endian,
                &cube,
                &cube_patches,
                values,
                self.max_run_bytes,
            )?;
        }
        self.written_rows += rows.len();
        Ok(true)
    }

    pub(crate) fn write_constant(
        &mut self,
        rows: &[usize],
        cell_shape: [usize; 2],
        value: Complex32,
    ) -> Result<bool, StorageError> {
        if rows.is_empty() {
            return Ok(true);
        }
        let Some(cubes) = group_present_by_cube(
            &self.dm_type_name,
            &self.variant,
            &self.header,
            rows.iter().copied().enumerate(),
            cell_shape[0],
            cell_shape[1],
            rows.len(),
        )?
        else {
            return Ok(false);
        };
        let mut elem_bytes = [0u8; 8];
        write_complex32_component_bytes(&mut elem_bytes, value, self.header.big_endian);
        for (cube, cube_patches) in cubes {
            let file_seq = cube.file_seq_nr as u32;
            let Some((file, file_len)) = self.files.get_mut(&file_seq) else {
                return Ok(false);
            };
            patch_cube_constant_on_file(
                file,
                file_len,
                &mut self.run_buf,
                &cube,
                &cube_patches,
                elem_bytes,
                self.max_run_bytes,
            )?;
        }
        self.written_rows += rows.len();
        Ok(true)
    }

    /// Close all open `.tsm` handles, verify row coverage, write the staged
    /// header for `target_dm_seq_nr`, and return `(staged_path, final_name)` pairs.
    pub(crate) fn prepare_commit_files(
        &mut self,
        target_dm_seq_nr: u32,
    ) -> Result<Vec<(PathBuf, PathBuf)>, StorageError> {
        self.files.clear();
        if self.written_rows != self.expected_rows {
            return Err(StorageError::FormatMismatch(format!(
                "staged column \"{}\" wrote {} rows, expected {}",
                self.target_column, self.written_rows, self.expected_rows
            )));
        }
        let mut header = self.header.clone();
        header.seq_nr = target_dm_seq_nr;
        header.hypercolumn_name = self.target_dm_name.clone();
        let staged_header = self.stage_dir.path().join("header");
        write_tiled_header(&staged_header, &self.variant, &header)?;
        let mut moves = Vec::with_capacity(header.files.len() + 1);
        for file_info in header.files.iter().flatten() {
            let src = self
                .stage_dir
                .path()
                .join(format!("tsm_{}", file_info.seq_nr));
            let dst = tsm_data_path(&self.table_path, target_dm_seq_nr, file_info.seq_nr);
            moves.push((src, dst));
        }
        moves.push((
            staged_header,
            self.table_path.join(format!("table.f{target_dm_seq_nr}")),
        ));
        Ok(moves)
    }
}

pub(crate) type Tiled2dShapeHistogram = Vec<([usize; 2], usize)>;

/// Compute a 2-D cell-shape histogram in O(cubes + row-map intervals) from a
/// single-column `TiledShapeStMan` or `TiledColumnStMan` header when every row
/// in `0..expected_rows` has a defined 2-D cell.
pub(crate) fn tiled_2d_shape_histogram(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    expected_rows: usize,
) -> Result<Option<Tiled2dShapeHistogram>, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan") || expected_rows == 0 {
        return Ok(None);
    }
    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    tiled_2d_shape_histogram_from_header(dm_type_name, variant, header, expected_rows)
}

fn tiled_2d_shape_histogram_from_header(
    dm_type_name: &str,
    variant: &TiledVariant,
    header: &TiledStManHeader,
    expected_rows: usize,
) -> Result<Option<Tiled2dShapeHistogram>, StorageError> {
    if header.col_data_types.len() != 1 || header.nrrow != expected_rows as u64 {
        return Ok(None);
    }
    let mut histogram: BTreeMap<[usize; 2], usize> = BTreeMap::new();
    match (dm_type_name, variant) {
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let Some(cube) = header.cubes.first() else {
                return Ok(None);
            };
            if cube.file_seq_nr < 0
                || cube.file_offset < 0
                || cube.cube_shape.len() != 3
                || cube.tile_shape.len() != 3
                || cube.cube_shape.contains(&0)
                || cube.tile_shape.contains(&0)
                || cube.cube_shape[2] != expected_rows
            {
                return Ok(None);
            }
            histogram.insert([cube.cube_shape[0], cube.cube_shape[1]], expected_rows);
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
            let intervals = *nr_used_row_map as usize;
            if intervals == 0
                || intervals > row_map.len()
                || intervals > cube_map.len()
                || intervals > pos_map.len()
            {
                return Ok(None);
            }
            let mut next_row = 0usize;
            for idx in 0..intervals {
                let end_row = row_map[idx] as usize;
                if end_row < next_row || end_row >= expected_rows {
                    return Ok(None);
                }
                let cube_idx = cube_map[idx] as usize;
                if cube_idx == 0 || cube_idx >= header.cubes.len() {
                    return Ok(None);
                }
                let cube = &header.cubes[cube_idx];
                if cube.file_seq_nr < 0
                    || cube.file_offset < 0
                    || cube.cube_shape.len() != 3
                    || cube.tile_shape.len() != 3
                    || cube.cube_shape.contains(&0)
                    || cube.tile_shape.contains(&0)
                {
                    return Ok(None);
                }
                let count = end_row - next_row + 1;
                if (pos_map[idx] as usize) >= cube.cube_shape[2]
                    || (pos_map[idx] as usize) + 1 < count
                {
                    return Ok(None);
                }
                *histogram
                    .entry([cube.cube_shape[0], cube.cube_shape[1]])
                    .or_insert(0) += count;
                next_row = end_row + 1;
            }
            if next_row != expected_rows {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    }
    Ok(Some(histogram.into_iter().collect()))
}

pub(crate) fn can_clone_tiled_bool_manager(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    expected_rows: usize,
) -> Result<bool, StorageError> {
    if !matches!(dm_type_name, "TiledShapeStMan" | "TiledColumnStMan")
        || expected_rows == 0
        || expected_rows > u32::MAX as usize
    {
        return Ok(false);
    }
    let mut owned_header = None;
    let (variant, header) =
        resolve_header(table_path, dm_seq_nr, read_metadata, &mut owned_header)?;
    if header.col_data_types.as_slice() != [CasacoreDataType::TpBool]
        || header.files.iter().flatten().next().is_none()
    {
        return Ok(false);
    }
    Ok(
        tiled_2d_shape_histogram_from_header(dm_type_name, variant, header, expected_rows)?
            .is_some(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn clone_tiled_bool_manager_to_dir(
    source_table_path: &Path,
    source_dm_seq_nr: u32,
    source_dm_type: &str,
    read_metadata: &TiledReadMetadata,
    expected_rows: usize,
    dest_dir: &Path,
    dest_dm_seq_nr: u32,
    dest_dm_name: &str,
    dest_big_endian: bool,
) -> Result<bool, StorageError> {
    if !can_clone_tiled_bool_manager(
        source_table_path,
        source_dm_seq_nr,
        source_dm_type,
        read_metadata,
        expected_rows,
    )? {
        return Ok(false);
    }
    let mut owned_header = None;
    let (variant, header) = resolve_header(
        source_table_path,
        source_dm_seq_nr,
        read_metadata,
        &mut owned_header,
    )?;
    for file_info in header.files.iter().flatten() {
        let src = tsm_data_path(source_table_path, source_dm_seq_nr, file_info.seq_nr);
        let dst = tsm_data_path(dest_dir, dest_dm_seq_nr, file_info.seq_nr);
        clone_or_copy_file(&src, &dst)?;
    }
    let (target_variant, mut target_header) = match (source_dm_type, variant) {
        ("TiledShapeStMan", TiledVariant::Shape { .. }) => (variant.clone(), header.clone()),
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let mut cube0 = header.cubes[0].clone();
            cube0.extensible = true;
            let default_tile_shape = cube0.tile_shape.iter().map(|&d| d as i32).collect();
            let last_row = (expected_rows - 1) as u32;
            let sentinel = TsmCubeInfo {
                values: RecordValue::default(),
                extensible: false,
                cube_shape: Vec::new(),
                tile_shape: Vec::new(),
                file_seq_nr: -1,
                file_offset: 0,
            };
            let mut target_header = header.clone();
            target_header.cubes = vec![sentinel, cube0];
            (
                TiledVariant::Shape {
                    default_tile_shape,
                    nr_used_row_map: 1,
                    row_map: vec![last_row],
                    cube_map: vec![1],
                    pos_map: vec![last_row],
                },
                target_header,
            )
        }
        _ => return Ok(false),
    };
    target_header.seq_nr = dest_dm_seq_nr;
    target_header.hypercolumn_name = dest_dm_name.to_string();
    target_header.big_endian = dest_big_endian;
    write_tiled_header(
        &dest_dir.join(format!("table.f{dest_dm_seq_nr}")),
        &target_variant,
        &target_header,
    )?;
    invalidate_shared_tile_cache_for_table(dest_dir);
    Ok(true)
}
