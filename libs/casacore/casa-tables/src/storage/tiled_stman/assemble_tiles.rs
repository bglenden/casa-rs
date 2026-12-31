// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Copy data from a cube array into a tile (reverse of `copy_tile_to_cube`).
pub(super) fn copy_cube_to_tile(
    cube_data: &[u8],
    cube_shape: &[usize],
    tile_data: &mut [u8],
    tile_shape: &[usize],
    cube_start: &[usize],
    actual_extent: &[usize],
    elem_size: usize,
) {
    let ndim = tile_shape.len();
    if ndim == 0 {
        if elem_size > 0 && !cube_data.is_empty() && !tile_data.is_empty() {
            tile_data[..elem_size].copy_from_slice(&cube_data[..elem_size]);
        }
        return;
    }

    let inner_bytes = actual_extent[0] * elem_size;
    if inner_bytes == 0 {
        return;
    }

    if ndim == 1 {
        let src_off = cube_start[0] * elem_size;
        tile_data[..inner_bytes].copy_from_slice(&cube_data[src_off..src_off + inner_bytes]);
        return;
    }
    if ndim == 2
        && cube_start[0] == 0
        && actual_extent[0] == cube_shape[0]
        && actual_extent[0] == tile_shape[0]
    {
        let start = cube_start[1] * inner_bytes;
        let len = actual_extent[1] * inner_bytes;
        tile_data[..len].copy_from_slice(&cube_data[start..start + len]);
        return;
    }
    // A single FLAG_CATEGORY plane shares the contiguous correlation and
    // channel axes of its source cell. Copy the plane as one run, including
    // when the channel tile covers only part of that axis.
    if ndim == 3
        && cube_start[0] == 0
        && actual_extent[2] == 1
        && actual_extent[0] == cube_shape[0]
        && actual_extent[0] == tile_shape[0]
    {
        let start = (cube_start[2] * cube_shape[1] + cube_start[1]) * inner_bytes;
        let len = actual_extent[1] * inner_bytes;
        tile_data[..len].copy_from_slice(&cube_data[start..start + len]);
        return;
    }

    let outer_dims = &actual_extent[1..];
    let outer_total: usize = outer_dims.iter().product();
    if outer_total == 0 {
        return;
    }
    let outer_ndim = outer_dims.len();
    let mut stack_pos = [0usize; MAX_NDIM];
    let mut stack_tile_strides = [0usize; MAX_NDIM];
    let mut stack_cube_strides = [0usize; MAX_NDIM];
    let mut heap_pos;
    let mut heap_tile_strides;
    let mut heap_cube_strides;
    let (outer_pos, tile_strides, cube_strides): (&mut [usize], &mut [usize], &mut [usize]) =
        if outer_ndim <= MAX_NDIM {
            (
                &mut stack_pos[..outer_ndim],
                &mut stack_tile_strides[..outer_ndim],
                &mut stack_cube_strides[..outer_ndim],
            )
        } else {
            heap_pos = vec![0usize; outer_ndim];
            heap_tile_strides = vec![0usize; outer_ndim];
            heap_cube_strides = vec![0usize; outer_ndim];
            (
                &mut heap_pos,
                &mut heap_tile_strides,
                &mut heap_cube_strides,
            )
        };
    fill_outer_strides(tile_shape, tile_strides);
    fill_outer_strides(cube_shape, cube_strides);

    for _ in 0..outer_total {
        let mut tile_off = 0usize;
        let mut cube_off = cube_start[0];
        for d in 0..outer_ndim {
            let p = outer_pos[d];
            tile_off += p * tile_strides[d];
            cube_off += (cube_start[d + 1] + p) * cube_strides[d];
        }

        let src_start = cube_off * elem_size;
        let dst_start = tile_off * elem_size;
        tile_data[dst_start..dst_start + inner_bytes]
            .copy_from_slice(&cube_data[src_start..src_start + inner_bytes]);

        increment_position(outer_pos, outer_dims);
    }
}

pub(super) fn fill_cube_tile_region(
    tile_data: &mut [u8],
    tile_shape: &[usize],
    actual_extent: &[usize],
    elem_size: usize,
    value: u8,
) {
    let ndim = tile_shape.len();
    if ndim == 0 {
        if elem_size > 0 && !tile_data.is_empty() {
            tile_data[..elem_size].fill(value);
        }
        return;
    }

    let inner_bytes = actual_extent[0] * elem_size;
    if inner_bytes == 0 {
        return;
    }

    if ndim == 1 {
        tile_data[..inner_bytes].fill(value);
        return;
    }
    if actual_extent == tile_shape {
        let total_bytes = tile_shape.iter().product::<usize>() * elem_size;
        tile_data[..total_bytes].fill(value);
        return;
    }
    if ndim == 2 && actual_extent[0] == tile_shape[0] {
        tile_data[..actual_extent[1] * inner_bytes].fill(value);
        return;
    }

    let outer_dims = &actual_extent[1..];
    let outer_total: usize = outer_dims.iter().product();
    if outer_total == 0 {
        return;
    }
    let outer_ndim = outer_dims.len();
    let mut stack_pos = [0usize; MAX_NDIM];
    let mut stack_tile_strides = [0usize; MAX_NDIM];
    let mut heap_pos;
    let mut heap_tile_strides;
    let (outer_pos, tile_strides): (&mut [usize], &mut [usize]) = if outer_ndim <= MAX_NDIM {
        (
            &mut stack_pos[..outer_ndim],
            &mut stack_tile_strides[..outer_ndim],
        )
    } else {
        heap_pos = vec![0usize; outer_ndim];
        heap_tile_strides = vec![0usize; outer_ndim];
        (&mut heap_pos, &mut heap_tile_strides)
    };
    fill_outer_strides(tile_shape, tile_strides);

    for _ in 0..outer_total {
        let mut tile_off = 0usize;
        for d in 0..outer_ndim {
            tile_off += outer_pos[d] * tile_strides[d];
        }

        let dst_start = tile_off * elem_size;
        tile_data[dst_start..dst_start + inner_bytes].fill(value);

        increment_position(outer_pos, outer_dims);
    }
}

fn fill_outer_strides(shape: &[usize], out: &mut [usize]) {
    let n = out.len();
    let mut stride = shape[0];
    for (d, slot) in out.iter_mut().enumerate() {
        *slot = stride;
        if d + 1 < n {
            stride *= shape[d + 1];
        }
    }
}

pub(super) fn increment_position(pos: &mut [usize], dims: &[usize]) {
    for (axis, dim) in pos.iter_mut().zip(dims.iter()) {
        *axis += 1;
        if *axis < *dim {
            break;
        }
        *axis = 0;
    }
}

fn array_shape_slice(av: &ArrayValue) -> &[usize] {
    match av {
        ArrayValue::Bool(a) => a.shape(),
        ArrayValue::UInt8(a) => a.shape(),
        ArrayValue::Int16(a) => a.shape(),
        ArrayValue::UInt16(a) => a.shape(),
        ArrayValue::Int32(a) => a.shape(),
        ArrayValue::UInt32(a) => a.shape(),
        ArrayValue::Float32(a) => a.shape(),
        ArrayValue::Float64(a) => a.shape(),
        ArrayValue::Int64(a) => a.shape(),
        ArrayValue::Complex32(a) => a.shape(),
        ArrayValue::Complex64(a) => a.shape(),
        ArrayValue::String(a) => a.shape(),
    }
}

/// Get the shape of an ArrayValue as a Vec<usize>.
pub(super) fn array_shape(av: &ArrayValue) -> Vec<usize> {
    array_shape_slice(av).to_vec()
}

pub(super) fn array_shape_equals(av: &ArrayValue, shape: &[usize]) -> bool {
    array_shape_slice(av) == shape
}

pub(super) fn same_shape_group(values: &[Option<&Value>]) -> Option<Vec<(Vec<usize>, Vec<usize>)>> {
    let (first_row, first_value) = values
        .iter()
        .enumerate()
        .find_map(|(row, value)| value.map(|value| (row, value)))?;
    let first_shape = if let Value::Array(av) = first_value {
        array_shape(av)
    } else {
        Vec::new()
    };
    let mut group_rows = Vec::with_capacity(values.len());
    group_rows.push(first_row);
    for (row, value) in values.iter().enumerate().skip(first_row + 1) {
        let Some(value) = *value else {
            continue;
        };
        let matches = if let Value::Array(av) = value {
            array_shape_equals(av, &first_shape)
        } else {
            first_shape.is_empty()
        };
        if !matches {
            return None;
        }
        group_rows.push(row);
    }
    Some(vec![(first_shape, group_rows)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_dimensional_copy_and_fill_preserve_scalar_element() {
        let src = [0x12u8, 0x34, 0x56, 0x78];
        let mut dst = [0u8; 4];
        copy_cube_to_tile(&src, &[], &mut dst, &[], &[], &[], 4);
        assert_eq!(dst, src);

        let mut filled = [0u8; 4];
        fill_cube_tile_region(&mut filled, &[], &[], 4, 0xAB);
        assert_eq!(filled, [0xAB; 4]);

        // Empty buffers remain safe no-ops.
        copy_cube_to_tile(&[], &[], &mut [], &[], &[], &[], 4);
        fill_cube_tile_region(&mut [], &[], &[], 4, 1);
    }

    #[test]
    fn copy_and_fill_handle_3d_plane_and_partial_edge_tiles() {
        let cube_shape = [2, 3, 2];
        let tile_shape = [2, 4, 2];
        let cube: Vec<u8> = (1..=12u8).collect();
        let mut tile = vec![0u8; 16];
        copy_cube_to_tile(
            &cube,
            &cube_shape,
            &mut tile,
            &tile_shape,
            &[0, 1, 1],
            &[2, 2, 1],
            1,
        );
        // Plane z=1 starts at index 6; y=1..3 -> indices 8..12.
        assert_eq!(&tile[..4], &[9, 10, 11, 12]);
        assert!(tile[4..].iter().all(|&b| b == 0));

        let mut filled = vec![0u8; 16];
        fill_cube_tile_region(&mut filled, &tile_shape, &[2, 2, 1], 1, 7);
        assert_eq!(&filled[..4], &[7, 7, 7, 7]);
        assert!(filled[4..].iter().all(|&b| b == 0));
    }
}
