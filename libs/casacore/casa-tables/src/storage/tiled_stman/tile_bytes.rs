// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Returns the unpacked element size used while reconstructing typed tile data.
pub(super) fn tile_element_size(dt: CasacoreDataType) -> usize {
    match dt {
        CasacoreDataType::TpBool | CasacoreDataType::TpUChar | CasacoreDataType::TpChar => 1,
        CasacoreDataType::TpShort | CasacoreDataType::TpUShort => 2,
        CasacoreDataType::TpInt | CasacoreDataType::TpUInt | CasacoreDataType::TpFloat => 4,
        CasacoreDataType::TpDouble | CasacoreDataType::TpInt64 | CasacoreDataType::TpComplex => 8,
        CasacoreDataType::TpDComplex => 16,
        _ => 0,
    }
}

/// Returns the number of on-disk bytes a column occupies within one tile.
pub(super) fn tile_storage_bytes(dt: CasacoreDataType, nrpixels: usize) -> usize {
    match dt {
        CasacoreDataType::TpBool => nrpixels.div_ceil(8),
        _ => nrpixels * tile_element_size(dt),
    }
}

/// Compute tile layout: per-column offsets within a tile and total bucket size.
///
/// Lays the columns out one after another in the order given. Every caller
/// passes casacore's tile order (`tile_columns`, `TiledStMan::setup`'s
/// descending-size sort) or a single column's type.
pub(super) fn compute_tile_layout(
    col_data_types: &[CasacoreDataType],
    tile_shape: &[usize],
) -> (usize, Vec<usize>) {
    let nrpixels: usize = tile_shape.iter().product();

    let mut offsets = vec![0usize; col_data_types.len()];
    let mut offset = 0usize;
    for (col, &dt) in col_data_types.iter().enumerate() {
        offsets[col] = offset;
        offset += tile_storage_bytes(dt, nrpixels);
    }

    (offset, offsets)
}

/// Checked version of [`compute_tile_layout`].
///
/// Returns `(0, vec![0; col_data_types.len()])` when `tile_shape` is empty,
/// and returns [`StorageError::FormatMismatch`] if pixel counts or byte
/// offsets overflow `usize`.
pub(super) fn checked_tile_layout(
    col_data_types: &[CasacoreDataType],
    tile_shape: &[usize],
) -> Result<(usize, Vec<usize>), StorageError> {
    if tile_shape.is_empty() {
        return Ok((0, vec![0usize; col_data_types.len()]));
    }
    let nrpixels = checked_storage_product(tile_shape, "tile elements")?;
    let mut offsets = Vec::with_capacity(col_data_types.len());
    let mut offset = 0usize;
    for &dt in col_data_types {
        offsets.push(offset);
        let col_bytes = match dt {
            CasacoreDataType::TpBool => nrpixels.div_ceil(8),
            _ => {
                let elem_size = tile_element_size(dt);
                if elem_size == 0 {
                    return Err(StorageError::FormatMismatch(format!(
                        "unsupported tiled column element type: {dt:?}"
                    )));
                }
                nrpixels.checked_mul(elem_size).ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "tile byte size overflow while planning tiled storage".into(),
                    )
                })?
            }
        };
        offset = offset.checked_add(col_bytes).ok_or_else(|| {
            StorageError::FormatMismatch(
                "tile bucket size overflow while planning tiled storage".into(),
            )
        })?;
    }
    Ok((offset, offsets))
}

const BOOL_UNPACK_LUT: [[u8; 8]; 256] = {
    let mut table = [[0u8; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = ((byte >> bit) & 1) as u8;
            bit += 1;
        }
        byte += 1;
    }
    table
};

/// Unpack LSB-first packed `TpBool` bits into `0u8`/`1u8` bytes without allocation.
pub(super) fn unpack_bool_bits(packed: &[u8], dst: &mut [u8]) {
    let full = dst.len() / 8;
    let (chunks, tail) = dst.split_at_mut(full * 8);
    for (out, &byte) in chunks
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(&packed[..full])
    {
        *out = BOOL_UNPACK_LUT[byte as usize];
    }
    if !tail.is_empty() {
        tail.copy_from_slice(&BOOL_UNPACK_LUT[packed[full] as usize][..tail.len()]);
    }
}

pub(super) fn read_tile_storage(src: &[u8], dt: CasacoreDataType, nrpixels: usize) -> Vec<u8> {
    match dt {
        CasacoreDataType::TpBool => {
            let mut dst = vec![0u8; nrpixels];
            unpack_bool_bits(src, &mut dst);
            dst
        }
        _ => src.to_vec(),
    }
}

pub(super) fn write_tile_storage(
    dst: &mut [u8],
    dt: CasacoreDataType,
    unpacked: &[u8],
    nrpixels: usize,
) {
    match dt {
        CasacoreDataType::TpBool => write_bool_bits_from_bytes(dst, 0, &unpacked[..nrpixels]),
        _ => dst.copy_from_slice(unpacked),
    }
}

pub(super) fn write_bool_bits_fill(dst: &mut [u8], nrpixels: usize) {
    let full_bytes = nrpixels / 8;
    let remaining_bits = nrpixels % 8;
    dst[..full_bytes].fill(0xff);
    if remaining_bits > 0 {
        dst[full_bytes] = (1u8 << remaining_bits) - 1;
    }
}

/// Convert a linear index to an N-dimensional position (column-major order).
pub(super) fn linear_to_nd(mut linear: usize, dims: &[usize]) -> Vec<usize> {
    let mut pos = Vec::with_capacity(dims.len());
    for &d in dims {
        pos.push(linear % d);
        linear /= d;
    }
    pos
}

/// Convert an N-dimensional position to a linear index (column-major order).
pub(super) fn nd_to_linear(pos: &[usize], dims: &[usize]) -> usize {
    let mut linear = 0;
    let mut stride = 1;
    for i in 0..dims.len() {
        linear += pos[i] * stride;
        stride *= dims[i];
    }
    linear
}

/// Copy tile data into the correct position in a reconstructed cube.
///
/// Both tile and cube use column-major (Fortran) order. Handles edge tiles
/// that extend beyond the cube boundary.
pub(super) fn copy_tile_to_cube(
    tile_data: &[u8],
    tile_shape: &[usize],
    cube_data: &mut [u8],
    cube_shape: &[usize],
    cube_start: &[usize],
    actual_extent: &[usize],
    elem_size: usize,
) {
    let ndim = tile_shape.len();
    if ndim == 0 {
        return;
    }

    // Optimize: copy contiguous runs along the innermost dimension.
    let inner_bytes = actual_extent[0] * elem_size;

    if ndim == 1 {
        let src_off = 0;
        let dst_off = cube_start[0] * elem_size;
        cube_data[dst_off..dst_off + inner_bytes]
            .copy_from_slice(&tile_data[src_off..src_off + inner_bytes]);
        return;
    }

    // Iterate over all outer-dimension positions.
    let outer_dims = &actual_extent[1..];
    let outer_total: usize = outer_dims.iter().product();
    let mut outer_pos = vec![0usize; outer_dims.len()];

    for _ in 0..outer_total {
        // Compute tile linear offset for this outer position.
        let mut tile_off = 0;
        let mut stride = tile_shape[0];
        for (d, &p) in outer_pos.iter().enumerate() {
            tile_off += p * stride;
            stride *= tile_shape[d + 1];
        }

        // Compute cube linear offset.
        let mut cube_off = cube_start[0];
        stride = cube_shape[0];
        for (d, &p) in outer_pos.iter().enumerate() {
            cube_off += (cube_start[d + 1] + p) * stride;
            stride *= cube_shape[d + 1];
        }

        let src_start = tile_off * elem_size;
        let dst_start = cube_off * elem_size;
        cube_data[dst_start..dst_start + inner_bytes]
            .copy_from_slice(&tile_data[src_start..src_start + inner_bytes]);

        increment_position(&mut outer_pos, outer_dims);
    }
}

/// Reconstruct a single column's full cube data from tiled storage.
///
/// Returns raw bytes in column-major order, in the on-disk byte order.
#[allow(clippy::too_many_arguments)]
pub(super) fn reconstruct_cube_column(
    file_data: &[u8],
    file_offset: usize,
    cube_shape: &[usize],
    tile_shape: &[usize],
    col_offset_in_tile: usize,
    bucket_size: usize,
    dt: CasacoreDataType,
    elem_size: usize,
) -> Result<Vec<u8>, StorageError> {
    let ndim = cube_shape.len();
    if tile_shape.len() != ndim || tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "invalid tile shape {tile_shape:?} for cube shape {cube_shape:?}"
        )));
    }
    if elem_size == 0 {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported tiled column element type: {dt:?}"
        )));
    }
    let nrpixels = checked_storage_product(tile_shape, "tile elements")?;
    let col_bytes_per_tile = match dt {
        CasacoreDataType::TpBool => nrpixels.div_ceil(8),
        _ => nrpixels
            .checked_mul(elem_size)
            .ok_or_else(|| StorageError::FormatMismatch("tile byte size overflow".into()))?,
    };

    let tiles_per_dim: Vec<usize> = (0..ndim)
        .map(|i| cube_shape[i].div_ceil(tile_shape[i]))
        .collect();
    let nr_tiles = checked_storage_product(&tiles_per_dim, "tile count")?;
    let cube_nelem = checked_storage_product(cube_shape, "cube elements")?;
    let result_bytes = cube_nelem.checked_mul(elem_size).ok_or_else(|| {
        StorageError::FormatMismatch("reconstructed cube byte size overflow".into())
    })?;

    if nr_tiles > 0 {
        let last_tile_end = (nr_tiles - 1)
            .checked_mul(bucket_size)
            .and_then(|off| file_offset.checked_add(off))
            .and_then(|off| off.checked_add(col_offset_in_tile))
            .and_then(|off| off.checked_add(col_bytes_per_tile))
            .ok_or_else(|| StorageError::FormatMismatch("tile data offset overflow".into()))?;
        if last_tile_end > file_data.len() {
            return Err(StorageError::FormatMismatch(format!(
                "tile data out of bounds: need {last_tile_end} bytes but file has {}",
                file_data.len()
            )));
        }
    }

    let mut result = vec![0u8; result_bytes];
    let mut bool_scratch = if dt == CasacoreDataType::TpBool {
        vec![0u8; nrpixels]
    } else {
        Vec::new()
    };

    for tile_idx in 0..nr_tiles {
        let tile_pos = linear_to_nd(tile_idx, &tiles_per_dim);

        let cube_start: Vec<usize> = (0..ndim).map(|d| tile_pos[d] * tile_shape[d]).collect();
        let actual_extent: Vec<usize> = (0..ndim)
            .map(|d| std::cmp::min(tile_shape[d], cube_shape[d] - cube_start[d]))
            .collect();

        let tile_data_start = file_offset + tile_idx * bucket_size + col_offset_in_tile;
        let tile_data_end = tile_data_start + col_bytes_per_tile;
        let raw_tile = &file_data[tile_data_start..tile_data_end];
        let tile_bytes: &[u8] = if dt == CasacoreDataType::TpBool {
            unpack_bool_bits(raw_tile, &mut bool_scratch);
            &bool_scratch
        } else {
            raw_tile
        };
        copy_tile_to_cube(
            tile_bytes,
            tile_shape,
            &mut result,
            cube_shape,
            &cube_start,
            &actual_extent,
            elem_size,
        );
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// Typed value extraction from raw bytes
// ---------------------------------------------------------------------------

/// Decode raw bytes (in the table's byte order) into a `Value::Array`.
pub(super) fn decode_array_value(
    raw: &[u8],
    shape: &[usize],
    dt: CasacoreDataType,
    big_endian: bool,
) -> Result<Value, StorageError> {
    let nelem = checked_storage_product(shape, "array elements")?;
    let elem_size = tile_element_size(dt);
    let required_bytes = nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("decoded array byte length overflow".into()))?;
    if elem_size > 0 && raw.len() < required_bytes {
        return Err(StorageError::FormatMismatch(format!(
            "tiled array buffer too short: need {required_bytes} bytes for shape {shape:?} ({dt:?}), found {}",
            raw.len()
        )));
    }
    let av = match dt {
        CasacoreDataType::TpBool => {
            let vals: Vec<bool> = raw[..nelem].iter().map(|&b| b != 0).collect();
            ArrayValue::Bool(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpUChar => {
            let vals: Vec<u8> = raw[..nelem].to_vec();
            ArrayValue::UInt8(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpShort => {
            let vals = if big_endian {
                read_i16_slice_be(raw, nelem)
            } else {
                read_i16_slice_le(raw, nelem)
            };
            ArrayValue::Int16(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpUShort => {
            let vals = if big_endian {
                read_u16_slice_be(raw, nelem)
            } else {
                read_u16_slice_le(raw, nelem)
            };
            ArrayValue::UInt16(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpInt => {
            let vals = if big_endian {
                read_i32_slice_be(raw, nelem)
            } else {
                read_i32_slice_le(raw, nelem)
            };
            ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpUInt => {
            let vals = if big_endian {
                read_u32_slice_be(raw, nelem)
            } else {
                read_u32_slice_le(raw, nelem)
            };
            ArrayValue::UInt32(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpFloat => {
            let vals = if big_endian {
                read_f32_slice_be(raw, nelem)
            } else {
                read_f32_slice_le(raw, nelem)
            };
            ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpDouble => {
            let vals = if big_endian {
                read_f64_slice_be(raw, nelem)
            } else {
                read_f64_slice_le(raw, nelem)
            };
            ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpInt64 => {
            let vals = if big_endian {
                read_i64_slice_be(raw, nelem)
            } else {
                read_i64_slice_le(raw, nelem)
            };
            ArrayValue::Int64(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpComplex => {
            // Complex = (float, float) pairs
            let vals = decode_complex32_values(raw, nelem, big_endian);
            ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpDComplex => {
            let vals = decode_complex64_values(raw, nelem, big_endian);
            ArrayValue::Complex64(
                ArrayD::from_shape_vec(IxDyn(shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        other => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported tiled array element type: {other:?}"
            )));
        }
    };
    Ok(Value::Array(av))
}

pub(super) fn decode_complex32_values(
    raw: &[u8],
    nelem: usize,
    big_endian: bool,
) -> Vec<Complex32> {
    let mut values = Vec::with_capacity(nelem);
    for chunk in raw[..nelem * 8].as_chunks::<8>().0 {
        values.push(decode_complex32_scalar(chunk, big_endian));
    }
    values
}

pub(super) fn decode_complex32_scalar(raw: &[u8], big_endian: bool) -> Complex32 {
    let re = if big_endian {
        f32::from_be_bytes(raw[0..4].try_into().expect("exact f32 bytes"))
    } else {
        f32::from_le_bytes(raw[0..4].try_into().expect("exact f32 bytes"))
    };
    let im = if big_endian {
        f32::from_be_bytes(raw[4..8].try_into().expect("exact f32 bytes"))
    } else {
        f32::from_le_bytes(raw[4..8].try_into().expect("exact f32 bytes"))
    };
    Complex32::new(re, im)
}

pub(super) fn decode_f32_scalar(raw: &[u8], big_endian: bool) -> f32 {
    if big_endian {
        f32::from_be_bytes(raw[0..4].try_into().expect("exact f32 bytes"))
    } else {
        f32::from_le_bytes(raw[0..4].try_into().expect("exact f32 bytes"))
    }
}

pub(super) fn decode_f64_scalar(raw: &[u8], big_endian: bool) -> f64 {
    if big_endian {
        f64::from_be_bytes(raw[0..8].try_into().expect("exact f64 bytes"))
    } else {
        f64::from_le_bytes(raw[0..8].try_into().expect("exact f64 bytes"))
    }
}

pub(super) fn decode_complex64_scalar(raw: &[u8], big_endian: bool) -> Complex64 {
    let re = if big_endian {
        f64::from_be_bytes(raw[0..8].try_into().expect("exact f64 bytes"))
    } else {
        f64::from_le_bytes(raw[0..8].try_into().expect("exact f64 bytes"))
    };
    let im = if big_endian {
        f64::from_be_bytes(raw[8..16].try_into().expect("exact f64 bytes"))
    } else {
        f64::from_le_bytes(raw[8..16].try_into().expect("exact f64 bytes"))
    };
    Complex64::new(re, im)
}

pub(super) fn decode_complex64_values(
    raw: &[u8],
    nelem: usize,
    big_endian: bool,
) -> Vec<Complex64> {
    let mut values = Vec::with_capacity(nelem);
    for chunk in raw[..nelem * 16].as_chunks::<16>().0 {
        values.push(decode_complex64_scalar(chunk, big_endian));
    }
    values
}

/// Encode a `Value::Array` into raw bytes in the specified byte order.
pub(super) fn encode_array_value(
    value: &Value,
    big_endian: bool,
) -> Result<(Vec<u8>, CasacoreDataType), StorageError> {
    let arr = match value {
        Value::Array(a) => a,
        _ => {
            return Err(StorageError::FormatMismatch(
                "expected array value for tiled column".to_string(),
            ));
        }
    };
    encode_tiled_array(arr, big_endian)
}

pub(super) fn encode_tiled_array(
    arr: &ArrayValue,
    big_endian: bool,
) -> Result<(Vec<u8>, CasacoreDataType), StorageError> {
    // Tile data is stored in Fortran (column-major) order. Most arrays read
    // from casacore tables already have that memory order, so use the raw
    // memory-order slice before falling back to a transposed contiguous copy.
    match arr {
        ArrayValue::Bool(a) => {
            let slice = array_memory_order_values(a);
            let data: Vec<u8> = slice.iter().map(|&b| if b { 1u8 } else { 0u8 }).collect();
            Ok((data, CasacoreDataType::TpBool))
        }
        ArrayValue::UInt8(a) => {
            let data = array_memory_order_values(a).as_ref().to_vec();
            Ok((data, CasacoreDataType::TpUChar))
        }
        ArrayValue::Int16(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 2];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_i16_be(&mut data[i * 2..], v);
                } else {
                    write_i16_le(&mut data[i * 2..], v);
                }
            }
            Ok((data, CasacoreDataType::TpShort))
        }
        ArrayValue::UInt16(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 2];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_u16_be(&mut data[i * 2..], v);
                } else {
                    write_u16_le(&mut data[i * 2..], v);
                }
            }
            Ok((data, CasacoreDataType::TpUShort))
        }
        ArrayValue::Int32(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 4];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_i32_be(&mut data[i * 4..], v);
                } else {
                    write_i32_le(&mut data[i * 4..], v);
                }
            }
            Ok((data, CasacoreDataType::TpInt))
        }
        ArrayValue::UInt32(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 4];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_u32_be(&mut data[i * 4..], v);
                } else {
                    write_u32_le(&mut data[i * 4..], v);
                }
            }
            Ok((data, CasacoreDataType::TpUInt))
        }
        ArrayValue::Float32(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 4];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_f32_be(&mut data[i * 4..], v);
                } else {
                    write_f32_le(&mut data[i * 4..], v);
                }
            }
            Ok((data, CasacoreDataType::TpFloat))
        }
        ArrayValue::Float64(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 8];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_f64_be(&mut data[i * 8..], v);
                } else {
                    write_f64_le(&mut data[i * 8..], v);
                }
            }
            Ok((data, CasacoreDataType::TpDouble))
        }
        ArrayValue::Int64(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 8];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_i64_be(&mut data[i * 8..], v);
                } else {
                    write_i64_le(&mut data[i * 8..], v);
                }
            }
            Ok((data, CasacoreDataType::TpInt64))
        }
        ArrayValue::Complex32(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 8];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_f32_be(&mut data[i * 8..], v.re);
                    write_f32_be(&mut data[i * 8 + 4..], v.im);
                } else {
                    write_f32_le(&mut data[i * 8..], v.re);
                    write_f32_le(&mut data[i * 8 + 4..], v.im);
                }
            }
            Ok((data, CasacoreDataType::TpComplex))
        }
        ArrayValue::Complex64(a) => {
            let slice = array_memory_order_values(a);
            let mut data = vec![0u8; slice.len() * 16];
            for (i, &v) in slice.iter().enumerate() {
                if big_endian {
                    write_f64_be(&mut data[i * 16..], v.re);
                    write_f64_be(&mut data[i * 16 + 8..], v.im);
                } else {
                    write_f64_le(&mut data[i * 16..], v.re);
                    write_f64_le(&mut data[i * 16 + 8..], v.im);
                }
            }
            Ok((data, CasacoreDataType::TpDComplex))
        }
        ArrayValue::String(_) => Err(StorageError::FormatMismatch(
            "string arrays not supported in tiled storage".to_string(),
        )),
    }
}

pub(super) fn array_memory_order_values<T: Clone>(array: &ArrayD<T>) -> Cow<'_, [T]> {
    if is_fortran_contiguous(array.shape(), array.strides())
        && let Some(slice) = array.as_slice_memory_order()
    {
        Cow::Borrowed(slice)
    } else {
        Cow::Owned(array.t().iter().cloned().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpack_bool_bits_matches_bit_reference() {
        for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 1023, 1024, 1025] {
            let byte_len = len.div_ceil(8);
            let packed: Vec<u8> = (0..byte_len)
                .map(|i| (i.wrapping_mul(73) ^ 0xA5) as u8)
                .collect();
            let mut actual = vec![9u8; len];
            unpack_bool_bits(&packed, &mut actual);
            let expected: Vec<u8> = (0..len)
                .map(|pixel| u8::from((packed[pixel / 8] & (1 << (pixel % 8))) != 0))
                .collect();
            assert_eq!(actual, expected, "mismatch for len={len}");
            assert_eq!(
                read_tile_storage(&packed, CasacoreDataType::TpBool, len),
                expected,
                "read_tile_storage mismatch for len={len}"
            );
        }
    }
}
