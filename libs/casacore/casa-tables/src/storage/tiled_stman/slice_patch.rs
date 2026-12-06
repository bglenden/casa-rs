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
struct RowPatch {
    sample: usize,
    pos_in_cube: usize,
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
            )?;
        }
        Ok(())
    }
}

pub(crate) fn prepare_tiled_column_complex32_window(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    read_metadata: &TiledReadMetadata,
    patch: &TiledComplex32WindowPatch<'_>,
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
            cubes: Vec::new(),
        }));
    }

    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let owned_header;
    let (variant, header) = match read_metadata.header(dm_seq_nr) {
        Ok(read_header) if read_header.matches_file(&header_path) => {
            (&read_header.variant, &read_header.header)
        }
        _ => {
            owned_header = read_tiled_header(&header_path)?;
            (&owned_header.0, &owned_header.1)
        }
    };
    if !matches!(
        header.col_data_types.as_slice(),
        [CasacoreDataType::TpComplex]
    ) {
        return Ok(None);
    }
    let Some(cubes) = group_patches_by_cube(dm_type_name, variant, header, patch)? else {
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
        cubes,
    }))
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

fn group_patches_by_cube(
    dm_type_name: &str,
    variant: &TiledVariant,
    header: &TiledStManHeader,
    patch: &TiledComplex32WindowPatch<'_>,
) -> Result<Option<CubeWindowPatches>, StorageError> {
    let mut by_cube: BTreeMap<usize, Vec<RowPatch>> = BTreeMap::new();
    match (dm_type_name, variant) {
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let Some(cube) = header.cubes.first() else {
                return Ok(None);
            };
            if !valid_target_cube(cube, patch.cell_correlations, patch.cell_channels) {
                return Ok(None);
            }
            let row_limit = cube.cube_shape[2];
            let mut rows = Vec::with_capacity(patch.present.len());
            for &(sample, row_idx) in patch.present {
                if row_idx >= row_limit || sample >= patch.values.shape()[0] {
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
            for &(sample, row_idx) in patch.present {
                if sample >= patch.values.shape()[0] {
                    return Ok(None);
                }
                let Some((cube_idx, pos_in_cube)) = shape_row_location(header, &mapping, row_idx)?
                else {
                    return Ok(None);
                };
                let cube = &header.cubes[cube_idx];
                if !valid_target_cube(cube, patch.cell_correlations, patch.cell_channels)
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
) -> Result<(), StorageError> {
    let [n_corr, n_chan, n_rows] = [cube.cube_shape[0], cube.cube_shape[1], cube.cube_shape[2]];
    let [t_corr, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let corr_tiles = n_corr.div_ceil(t_corr);
    let chan_tiles = n_chan.div_ceil(t_chan);
    let (bucket_size, _) = compute_tile_layout(&[CasacoreDataType::TpComplex], &cube.tile_shape);

    let mut by_row_tile: BTreeMap<usize, Vec<RowPatch>> = BTreeMap::new();
    for &patch in cube_patches {
        by_row_tile
            .entry(patch.pos_in_cube / t_row)
            .or_default()
            .push(patch);
    }

    let tsm_path = tsm_data_path(table_path, dm_seq_nr, cube.file_seq_nr as u32);
    let mut file = OpenOptions::new().read(true).write(true).open(&tsm_path)?;
    let file_len = file.metadata()?.len();
    let mut packed_bucket = vec![0u8; bucket_size];
    let t_ch_start = plan.ch_start / t_chan;
    let t_ch_end = (plan.ch_end - 1) / t_chan + 1;
    let active_corr_tiles: Vec<usize> = (0..corr_tiles)
        .filter(|&corr_tile| {
            let lo = corr_tile * t_corr;
            let hi = (lo + t_corr).min(n_corr);
            (lo..hi).any(|corr| plan.product_for_corr[corr].is_some())
        })
        .collect();

    for (row_tile_idx, mut row_patches) in by_row_tile {
        row_patches.sort_by_key(|patch| patch.pos_in_cube);
        let full_row_tile = n_rows - row_tile_idx * t_row >= t_row
            && row_patches.len() == t_row
            && row_patches
                .iter()
                .enumerate()
                .all(|(local, patch)| patch.pos_in_cube == row_tile_idx * t_row + local);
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
                    && file_len.saturating_sub(tile_start) >= bucket_size as u64
                    && all_corrs_covered(plan.product_for_corr, tile_corr_lo..tile_corr_hi)
                    && tile_fully_written(
                        plan,
                        &row_patches,
                        overlap_ch_lo..overlap_ch_hi,
                        tile_corr_lo..tile_corr_hi,
                    );
                if !can_skip_read {
                    file.seek(SeekFrom::Start(tile_start))?;
                    file.read_exact(&mut packed_bucket)?;
                }
                patch_single_tile(
                    &mut packed_bucket,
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
                    &row_patches,
                );
                file.seek(SeekFrom::Start(tile_start))?;
                file.write_all(&packed_bucket)?;
            }
        }
    }
    Ok(())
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
