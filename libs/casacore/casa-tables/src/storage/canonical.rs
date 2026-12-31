// SPDX-License-Identifier: LGPL-3.0-or-later
//! Canonical (big-endian) byte conversion for StandardStMan bucket data.
//!
//! SSM stores scalar data directly in bucket byte arrays using canonical
//! (big-endian) byte order, not via AipsIO framing. Booleans are bit-packed.

use super::data_type::CasacoreDataType;

/// Returns the canonical storage size for one element of the given type.
///
/// Returns `(bytes, bits)`. For most types `bits == bytes * 8`.
/// For Bool, `bytes == 0, bits == 1` (bit-packed).
/// For String (variable-length), returns the 3-Int reference size (12 bytes).
pub(crate) fn canonical_element_size(dt: CasacoreDataType) -> (usize, usize) {
    match dt {
        CasacoreDataType::TpBool => (0, 1),
        CasacoreDataType::TpUChar | CasacoreDataType::TpChar => (1, 8),
        CasacoreDataType::TpShort | CasacoreDataType::TpUShort => (2, 16),
        CasacoreDataType::TpInt | CasacoreDataType::TpUInt | CasacoreDataType::TpFloat => (4, 32),
        CasacoreDataType::TpDouble | CasacoreDataType::TpInt64 | CasacoreDataType::TpComplex => {
            (8, 64)
        }
        CasacoreDataType::TpDComplex => (16, 128),
        // Variable-length string: 3 canonical Ints (bucketNr, offset, length)
        CasacoreDataType::TpString => (12, 96),
        _ => (0, 0),
    }
}

// ---------------------------------------------------------------------------
// Big-endian scalar reads
// ---------------------------------------------------------------------------

pub(crate) fn read_i16_be(src: &[u8]) -> i16 {
    i16::from_be_bytes([src[0], src[1]])
}

pub(crate) fn read_u16_be(src: &[u8]) -> u16 {
    u16::from_be_bytes([src[0], src[1]])
}

pub(crate) fn read_i32_be(src: &[u8]) -> i32 {
    i32::from_be_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_u32_be(src: &[u8]) -> u32 {
    u32::from_be_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_i64_be(src: &[u8]) -> i64 {
    i64::from_be_bytes([
        src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
    ])
}

pub(crate) fn read_f32_be(src: &[u8]) -> f32 {
    f32::from_be_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_f64_be(src: &[u8]) -> f64 {
    f64::from_be_bytes([
        src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
    ])
}

// ---------------------------------------------------------------------------
// Big-endian scalar writes
// ---------------------------------------------------------------------------

pub(crate) fn write_i16_be(dst: &mut [u8], val: i16) {
    dst[..2].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_u16_be(dst: &mut [u8], val: u16) {
    dst[..2].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_i32_be(dst: &mut [u8], val: i32) {
    dst[..4].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_u32_be(dst: &mut [u8], val: u32) {
    dst[..4].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_i64_be(dst: &mut [u8], val: i64) {
    dst[..8].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_f32_be(dst: &mut [u8], val: f32) {
    dst[..4].copy_from_slice(&val.to_be_bytes());
}

pub(crate) fn write_f64_be(dst: &mut [u8], val: f64) {
    dst[..8].copy_from_slice(&val.to_be_bytes());
}

// ---------------------------------------------------------------------------
// Little-endian scalar writes
// ---------------------------------------------------------------------------

pub(crate) fn write_i16_le(dst: &mut [u8], val: i16) {
    dst[..2].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_u16_le(dst: &mut [u8], val: u16) {
    dst[..2].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_i32_le(dst: &mut [u8], val: i32) {
    dst[..4].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_u32_le(dst: &mut [u8], val: u32) {
    dst[..4].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_i64_le(dst: &mut [u8], val: i64) {
    dst[..8].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_f32_le(dst: &mut [u8], val: f32) {
    dst[..4].copy_from_slice(&val.to_le_bytes());
}

pub(crate) fn write_f64_le(dst: &mut [u8], val: f64) {
    dst[..8].copy_from_slice(&val.to_le_bytes());
}

// ---------------------------------------------------------------------------
// Bool bit-packing
// ---------------------------------------------------------------------------

/// Unpack `count` boolean values from `src` starting at `bit_offset`.
///
/// Uses LSB-first bit order within each byte, matching C++ casacore's
/// `Conversion::bitToBool`.
pub(crate) fn read_bool_bits(src: &[u8], bit_offset: usize, count: usize) -> Vec<bool> {
    if count == 0 {
        return Vec::new();
    }
    let end_bit = bit_offset
        .checked_add(count)
        .expect("bit range overflows usize");
    assert!(
        end_bit.div_ceil(8) <= src.len(),
        "bit range [{bit_offset}..{end_bit}) exceeds source buffer of {} bytes",
        src.len()
    );
    let mut result = Vec::with_capacity(count);
    for i in 0..count {
        let bit = bit_offset + i;
        let byte_idx = bit / 8;
        let bit_idx = bit % 8;
        result.push((src[byte_idx] >> bit_idx) & 1 != 0);
    }
    result
}

/// Pack boolean values into `dst` starting at `bit_offset`.
///
/// Uses LSB-first bit order within each byte, matching C++ casacore's
/// `Conversion::boolToBit`.
pub(crate) fn write_bool_bits(dst: &mut [u8], bit_offset: usize, values: &[bool]) {
    pack_bits(dst, bit_offset, values, |value| value);
}

/// Pack boolean bytes into `dst` starting at `bit_offset`.
///
/// Non-zero input bytes are treated as `true`.
pub(crate) fn write_bool_bits_from_bytes(dst: &mut [u8], bit_offset: usize, values: &[u8]) {
    pack_bits(dst, bit_offset, values, |value| value != 0);
}

fn pack_bits<T: Copy>(dst: &mut [u8], bit_offset: usize, values: &[T], is_set: impl Fn(T) -> bool) {
    if values.is_empty() {
        return;
    }
    let end_bit = bit_offset
        .checked_add(values.len())
        .expect("bit range overflows usize");
    assert!(
        end_bit.div_ceil(8) <= dst.len(),
        "bit range [{bit_offset}..{end_bit}) exceeds destination buffer of {} bytes",
        dst.len()
    );
    // Assemble each aligned output byte once. Preserve neighboring cells
    // when a range begins or ends inside a byte.
    let (bit_offset, values) = if bit_offset.is_multiple_of(8) && values.len() >= 8 {
        let (bytes, tail) = values.as_chunks::<8>();
        let start = bit_offset / 8;
        for (byte, bits) in dst[start..start + bytes.len()].iter_mut().zip(bytes) {
            *byte = bits.iter().enumerate().fold(0, |packed, (bit, &value)| {
                packed | (u8::from(is_set(value)) << bit)
            });
        }
        (bit_offset + 8 * bytes.len(), tail)
    } else {
        (bit_offset, values)
    };
    for (i, &value) in values.iter().enumerate() {
        let bit = bit_offset + i;
        let byte_idx = bit / 8;
        let bit_idx = bit % 8;
        if is_set(value) {
            dst[byte_idx] |= 1 << bit_idx;
        } else {
            dst[byte_idx] &= !(1 << bit_idx);
        }
    }
}

// ---------------------------------------------------------------------------
// Little-endian scalar reads
// ---------------------------------------------------------------------------

pub(crate) fn read_i16_le(src: &[u8]) -> i16 {
    i16::from_le_bytes([src[0], src[1]])
}

pub(crate) fn read_u16_le(src: &[u8]) -> u16 {
    u16::from_le_bytes([src[0], src[1]])
}

pub(crate) fn read_i32_le(src: &[u8]) -> i32 {
    i32::from_le_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_u32_le(src: &[u8]) -> u32 {
    u32::from_le_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_f32_le(src: &[u8]) -> f32 {
    f32::from_le_bytes([src[0], src[1], src[2], src[3]])
}

pub(crate) fn read_i64_le(src: &[u8]) -> i64 {
    i64::from_le_bytes([
        src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
    ])
}

pub(crate) fn read_f64_le(src: &[u8]) -> f64 {
    f64::from_le_bytes([
        src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
    ])
}

// ---------------------------------------------------------------------------
// Bulk slice reads (big-endian and little-endian)
// ---------------------------------------------------------------------------

fn read_slice_chunks<T, const N: usize>(
    src: &[u8],
    count: usize,
    decode: impl Fn([u8; N]) -> T,
) -> Vec<T> {
    let byte_len = count
        .checked_mul(N)
        .expect("canonical slice byte length overflows usize");
    assert!(
        byte_len <= src.len(),
        "canonical slice requires {byte_len} bytes, source has {}",
        src.len()
    );
    src[..byte_len]
        .as_chunks::<N>()
        .0
        .iter()
        .copied()
        .map(decode)
        .collect()
}

pub(crate) fn read_i16_slice_be(src: &[u8], count: usize) -> Vec<i16> {
    read_slice_chunks(src, count, i16::from_be_bytes)
}

pub(crate) fn read_u16_slice_be(src: &[u8], count: usize) -> Vec<u16> {
    read_slice_chunks(src, count, u16::from_be_bytes)
}

pub(crate) fn read_i32_slice_be(src: &[u8], count: usize) -> Vec<i32> {
    read_slice_chunks(src, count, i32::from_be_bytes)
}

pub(crate) fn read_u32_slice_be(src: &[u8], count: usize) -> Vec<u32> {
    read_slice_chunks(src, count, u32::from_be_bytes)
}

pub(crate) fn read_i64_slice_be(src: &[u8], count: usize) -> Vec<i64> {
    read_slice_chunks(src, count, i64::from_be_bytes)
}

pub(crate) fn read_f32_slice_be(src: &[u8], count: usize) -> Vec<f32> {
    read_slice_chunks(src, count, f32::from_be_bytes)
}

pub(crate) fn read_f64_slice_be(src: &[u8], count: usize) -> Vec<f64> {
    read_slice_chunks(src, count, f64::from_be_bytes)
}

pub(crate) fn read_i16_slice_le(src: &[u8], count: usize) -> Vec<i16> {
    read_slice_chunks(src, count, i16::from_le_bytes)
}

pub(crate) fn read_u16_slice_le(src: &[u8], count: usize) -> Vec<u16> {
    read_slice_chunks(src, count, u16::from_le_bytes)
}

pub(crate) fn read_i32_slice_le(src: &[u8], count: usize) -> Vec<i32> {
    read_slice_chunks(src, count, i32::from_le_bytes)
}

pub(crate) fn read_u32_slice_le(src: &[u8], count: usize) -> Vec<u32> {
    read_slice_chunks(src, count, u32::from_le_bytes)
}

pub(crate) fn read_i64_slice_le(src: &[u8], count: usize) -> Vec<i64> {
    read_slice_chunks(src, count, i64::from_le_bytes)
}

pub(crate) fn read_f32_slice_le(src: &[u8], count: usize) -> Vec<f32> {
    read_slice_chunks(src, count, f32::from_le_bytes)
}

pub(crate) fn read_f64_slice_le(src: &[u8], count: usize) -> Vec<f64> {
    read_slice_chunks(src, count, f64::from_le_bytes)
}

/// Test whether memory order is also logical column-major order.
/// Contiguous arrays with a negative stride still need to be reordered.
pub(super) fn is_fortran_contiguous(shape: &[usize], strides: &[isize]) -> bool {
    if shape.len() != strides.len() {
        return false;
    }
    if shape.contains(&0) {
        return true;
    }
    let mut expected = 1isize;
    for (&dim, &stride) in shape.iter().zip(strides.iter()) {
        if dim > 1 && stride != expected {
            return false;
        }
        let Ok(extent) = isize::try_from(dim) else {
            return false;
        };
        let Some(next) = expected.checked_mul(extent) else {
            return false;
        };
        expected = next;
    }
    true
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_element_sizes_match_casacore() {
        assert_eq!(canonical_element_size(CasacoreDataType::TpBool), (0, 1));
        assert_eq!(canonical_element_size(CasacoreDataType::TpUChar), (1, 8));
        assert_eq!(canonical_element_size(CasacoreDataType::TpShort), (2, 16));
        assert_eq!(canonical_element_size(CasacoreDataType::TpInt), (4, 32));
        assert_eq!(canonical_element_size(CasacoreDataType::TpFloat), (4, 32));
        assert_eq!(canonical_element_size(CasacoreDataType::TpDouble), (8, 64));
        assert_eq!(canonical_element_size(CasacoreDataType::TpInt64), (8, 64));
        assert_eq!(canonical_element_size(CasacoreDataType::TpComplex), (8, 64));
        assert_eq!(
            canonical_element_size(CasacoreDataType::TpDComplex),
            (16, 128)
        );
        assert_eq!(canonical_element_size(CasacoreDataType::TpString), (12, 96));
    }

    #[test]
    fn i32_round_trip() {
        let mut buf = [0u8; 4];
        write_i32_be(&mut buf, -42);
        assert_eq!(read_i32_be(&buf), -42);
    }

    #[test]
    fn f64_round_trip() {
        let mut buf = [0u8; 8];
        write_f64_be(&mut buf, std::f64::consts::PI);
        assert_eq!(read_f64_be(&buf), std::f64::consts::PI);
    }

    #[test]
    fn bool_bit_packing_round_trip() {
        let values = vec![true, false, true, true, false, false, true, false, true];
        let byte_count = values.len().div_ceil(8);
        let mut buf = vec![0u8; byte_count];
        write_bool_bits(&mut buf, 0, &values);
        let read_back = read_bool_bits(&buf, 0, values.len());
        assert_eq!(read_back, values);
    }

    #[test]
    fn bool_bit_packing_with_offset() {
        let mut buf = vec![0u8; 2];
        let values = vec![true, false, true];
        write_bool_bits(&mut buf, 3, &values);
        let read_back = read_bool_bits(&buf, 3, 3);
        assert_eq!(read_back, values);
    }

    #[test]
    fn bool_byte_bit_packing_round_trip() {
        let values = vec![1u8, 0, 7, 0, 0, 2, 9, 0, 1];
        let byte_count = values.len().div_ceil(8);
        let mut buf = vec![0u8; byte_count];
        write_bool_bits_from_bytes(&mut buf, 0, &values);
        let read_back = read_bool_bits(&buf, 0, values.len());
        assert_eq!(
            read_back,
            values.iter().map(|value| *value != 0).collect::<Vec<_>>()
        );
    }

    #[test]
    fn aligned_bool_packing_preserves_untouched_bytes_and_bits() {
        let values = [0, 7, 0, 0, 0, 0, 0, 2, 0, 3];
        let mut buf = [0xff; 4];
        write_bool_bits_from_bytes(&mut buf, 8, &values);
        assert_eq!(buf, [0xff, 0x82, 0xfe, 0xff]);
    }

    #[test]
    fn bulk_i32_slice_read() {
        let data: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x01, // 1
            0xFF, 0xFF, 0xFF, 0xFF, // -1
            0x00, 0x00, 0x00, 0x2A, // 42
        ];
        assert_eq!(read_i32_slice_be(&data, 3), vec![1, -1, 42]);
    }

    #[test]
    fn bulk_f64_slice_read() {
        let mut data = vec![0u8; 16];
        write_f64_be(&mut data[0..8], 1.5);
        write_f64_be(&mut data[8..16], -99.5);
        assert_eq!(read_f64_slice_be(&data, 2), vec![1.5, -99.5]);
    }

    #[test]
    fn float_codecs_preserve_nan_inf_and_negative_zero_bits() {
        let f32_cases = [
            0x8000_0000_u32, // -0.0
            0x7f80_0000_u32, // +inf
            0xff80_0000_u32, // -inf
            0x7fc0_1234_u32, // quiet NaN with payload
        ];
        let mut buf4 = [0u8; 4];
        for bits in f32_cases {
            let val = f32::from_bits(bits);
            write_f32_be(&mut buf4, val);
            assert_eq!(read_f32_be(&buf4).to_bits(), bits);
            write_f32_le(&mut buf4, val);
            assert_eq!(read_f32_le(&buf4).to_bits(), bits);
        }

        let f64_cases = [
            0x8000_0000_0000_0000_u64, // -0.0
            0x7ff0_0000_0000_0000_u64, // +inf
            0xfff0_0000_0000_0000_u64, // -inf
            0x7ff8_0000_0000_5678_u64, // quiet NaN with payload
        ];
        let mut buf8 = [0u8; 8];
        for bits in f64_cases {
            let val = f64::from_bits(bits);
            write_f64_be(&mut buf8, val);
            assert_eq!(read_f64_be(&buf8).to_bits(), bits);
            write_f64_le(&mut buf8, val);
            assert_eq!(read_f64_le(&buf8).to_bits(), bits);
        }
    }

    #[test]
    fn empty_bool_and_slice_reads_accept_empty_buffers() {
        assert!(read_bool_bits(&[], 0, 0).is_empty());
        let mut empty = [];
        write_bool_bits(&mut empty, 0, &[]);
        assert!(read_i32_slice_le(&[], 0).is_empty());
    }

    #[test]
    #[should_panic(expected = "exceeds source buffer")]
    fn read_bool_bits_rejects_out_of_bounds_before_allocating() {
        let _ = read_bool_bits(&[0u8; 1], 4, 5);
    }

    #[test]
    #[should_panic(expected = "canonical slice requires")]
    fn read_slice_rejects_short_buffer_before_allocating() {
        let _ = read_i64_slice_be(&[0u8; 7], 1);
    }

    #[test]
    fn is_fortran_contiguous_handles_mismatched_empty_and_overflow_cases() {
        assert!(is_fortran_contiguous(&[2, 3, 4], &[1, 2, 6]));
        assert!(is_fortran_contiguous(&[2, 1, 3], &[1, 99, 2]));
        assert!(!is_fortran_contiguous(&[2, 3], &[3, 1]));
        assert!(!is_fortran_contiguous(&[2, 3], &[1, -2]));
        assert!(!is_fortran_contiguous(&[2, 3], &[1]));
        assert!(!is_fortran_contiguous(&[2], &[1, 2]));
        assert!(is_fortran_contiguous(&[0, 3], &[1, 0]));
        assert!(!is_fortran_contiguous(
            &[isize::MAX as usize, 2, 2],
            &[1, isize::MAX, isize::MAX]
        ));
    }
}
