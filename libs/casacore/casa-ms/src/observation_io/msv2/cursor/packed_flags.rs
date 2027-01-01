// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused 1-bit packed `FLAG` unpacking, correlation gather, `FlagsFrom::All`
//! reduction, and `FLAG_ROW` folding for [`Msv2Cursor`](super::Msv2Cursor).

use casa_observation::ObservationError;
use casa_tables::PackedBoolBits2D;

use super::invalid;

#[allow(clippy::too_many_arguments)]
pub(super) fn finalize_packed_flags(
    packed: &[u8],
    row_bytes: usize,
    present: &[usize],
    row_flags: &[bool],
    [samples, channels, stored]: [usize; 3],
    keep: Option<&[usize]>,
    flags_from_all: bool,
    delivered: usize,
    padded: bool,
    target: &mut Vec<bool>,
) -> Result<(), ObservationError> {
    let row_bits = channels
        .checked_mul(stored)
        .ok_or_else(|| invalid("packed FLAG row bit count overflow"))?;
    let min_row_bytes = row_bits.div_ceil(8);
    if row_bytes < min_row_bytes {
        return Err(invalid("packed FLAG row stride smaller than cell bits"));
    }
    let needed_packed = present
        .len()
        .checked_mul(row_bytes)
        .ok_or_else(|| invalid("packed FLAG buffer size overflow"))?;
    if packed.len() < needed_packed || row_flags.len() < present.len() {
        return Err(invalid(
            "packed FLAG or FLAG_ROW buffer shorter than present rows",
        ));
    }
    let cell = channels
        .checked_mul(delivered)
        .ok_or_else(|| invalid("FLAG cell element count overflow"))?;
    let total = samples
        .checked_mul(cell)
        .ok_or_else(|| invalid("FLAG batch element count overflow"))?;
    if present.iter().any(|&sample| sample >= samples) {
        return Err(invalid("present sample index out of bounds for FLAG batch"));
    }
    if let Some(keep) = keep {
        if keep.len() != delivered || keep.iter().any(|&prod| prod >= stored) {
            return Err(invalid("FLAG correlation keep indices out of bounds"));
        }
        target.clear();
        target.resize(total, true);
        for (i, &sample) in present.iter().enumerate() {
            if row_flags[i] {
                continue;
            }
            let src = &packed[i * row_bytes..i * row_bytes + min_row_bytes];
            let dst = &mut target[sample * cell..(sample + 1) * cell];
            if flags_from_all {
                unpack_packed_flags_any(src, stored, channels, delivered, dst);
            } else {
                unpack_packed_flags_keep(src, stored, channels, keep, dst);
            }
        }
        return Ok(());
    }
    if delivered != stored {
        return Err(invalid("delivered FLAG correlations disagree with stored"));
    }
    if !padded && present.len() != samples {
        return Err(invalid("unpadded FLAG batch has missing samples"));
    }
    if padded {
        target.clear();
        target.resize(total, true);
    } else {
        target.resize(total, false);
    }
    let full_bytes = row_bits >> 3;
    let rem_bits = row_bits & 7;
    for (i, &sample) in present.iter().enumerate() {
        let dst = &mut target[sample * cell..(sample + 1) * cell];
        if row_flags[i] {
            if !padded {
                dst.fill(true);
            }
        } else {
            let src = &packed[i * row_bytes..i * row_bytes + min_row_bytes];
            PackedBoolBits2D::unpack_bytes_into(&src[..full_bytes], &mut dst[..full_bytes * 8]);
            if rem_bits != 0 {
                let tail = src[full_bytes];
                let base = full_bytes * 8;
                for bit in 0..rem_bits {
                    dst[base + bit] = ((tail >> bit) & 1) != 0;
                }
            }
        }
    }
    Ok(())
}

/// Fused [`FlagsFrom::All`](casa_observation::FlagsFrom::All) unpack from
/// 1-bit packed `src` into `dst` (which is pre-filled with `true`).
fn unpack_packed_flags_any(
    src: &[u8],
    stored: usize,
    channels: usize,
    delivered: usize,
    dst: &mut [bool],
) {
    match stored {
        4 => {
            let full = channels / 2;
            for (bi, &byte) in src[..full].iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                let ch_base = bi * 2;
                if byte == 0x00 {
                    dst[ch_base * delivered..(ch_base + 2) * delivered].fill(false);
                } else {
                    if (byte & 0x0F) == 0 {
                        dst[ch_base * delivered..(ch_base + 1) * delivered].fill(false);
                    }
                    if (byte & 0xF0) == 0 {
                        dst[(ch_base + 1) * delivered..(ch_base + 2) * delivered].fill(false);
                    }
                }
            }
            if (channels & 1) != 0 && (src[full] & 0x0F) == 0 {
                dst[(channels - 1) * delivered..channels * delivered].fill(false);
            }
        }
        2 => {
            let full = channels / 4;
            for (bi, &byte) in src[..full].iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                let ch_base = bi * 4;
                if byte == 0x00 {
                    dst[ch_base * delivered..(ch_base + 4) * delivered].fill(false);
                } else {
                    for sub in 0..4 {
                        if (byte & (0x03 << (sub * 2))) == 0 {
                            let ch = ch_base + sub;
                            dst[ch * delivered..(ch + 1) * delivered].fill(false);
                        }
                    }
                }
            }
            let rem = channels & 3;
            if rem != 0 {
                let byte = src[full];
                let ch_base = full * 4;
                for sub in 0..rem {
                    if (byte & (0x03 << (sub * 2))) == 0 {
                        let ch = ch_base + sub;
                        dst[ch * delivered..(ch + 1) * delivered].fill(false);
                    }
                }
            }
        }
        1 => {
            let full = channels / 8;
            for (bi, &byte) in src[..full].iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                let ch_base = bi * 8;
                if byte == 0x00 {
                    dst[ch_base * delivered..(ch_base + 8) * delivered].fill(false);
                } else {
                    for sub in 0..8 {
                        if (byte & (1u8 << sub)) == 0 {
                            let ch = ch_base + sub;
                            dst[ch * delivered..(ch + 1) * delivered].fill(false);
                        }
                    }
                }
            }
            let rem = channels & 7;
            if rem != 0 {
                let byte = src[full];
                let ch_base = full * 8;
                for sub in 0..rem {
                    if (byte & (1u8 << sub)) == 0 {
                        let ch = ch_base + sub;
                        dst[ch * delivered..(ch + 1) * delivered].fill(false);
                    }
                }
            }
        }
        _ => {
            for ch in 0..channels {
                let start = ch * stored;
                let any =
                    (start..start + stored).any(|bit| ((src[bit >> 3] >> (bit & 7)) & 1) != 0);
                if !any {
                    dst[ch * delivered..(ch + 1) * delivered].fill(false);
                }
            }
        }
    }
}

/// Fused correlation-subset unpack from 1-bit packed `src` into `dst` (which is
/// pre-filled with `true`).
fn unpack_packed_flags_keep(
    src: &[u8],
    stored: usize,
    channels: usize,
    keep: &[usize],
    dst: &mut [bool],
) {
    let delivered = keep.len();
    match stored {
        4 => {
            let full = channels / 2;
            for (bi, &byte) in src[..full].iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                let ch_base = bi * 2;
                if byte == 0x00 {
                    dst[ch_base * delivered..(ch_base + 2) * delivered].fill(false);
                } else {
                    let to0 = ch_base * delivered;
                    for (k, &prod) in keep.iter().enumerate() {
                        dst[to0 + k] = ((byte >> prod) & 1) != 0;
                    }
                    let to1 = (ch_base + 1) * delivered;
                    for (k, &prod) in keep.iter().enumerate() {
                        dst[to1 + k] = ((byte >> (4 + prod)) & 1) != 0;
                    }
                }
            }
            if (channels & 1) != 0 {
                let byte = src[full];
                let to = (channels - 1) * delivered;
                for (k, &prod) in keep.iter().enumerate() {
                    dst[to + k] = ((byte >> prod) & 1) != 0;
                }
            }
        }
        2 => {
            let full = channels / 4;
            for (bi, &byte) in src[..full].iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                let ch_base = bi * 4;
                if byte == 0x00 {
                    dst[ch_base * delivered..(ch_base + 4) * delivered].fill(false);
                } else {
                    for sub in 0..4 {
                        let shift = sub * 2;
                        let to = (ch_base + sub) * delivered;
                        for (k, &prod) in keep.iter().enumerate() {
                            dst[to + k] = ((byte >> (shift + prod)) & 1) != 0;
                        }
                    }
                }
            }
            let rem = channels & 3;
            if rem != 0 {
                let byte = src[full];
                let ch_base = full * 4;
                for sub in 0..rem {
                    let shift = sub * 2;
                    let to = (ch_base + sub) * delivered;
                    for (k, &prod) in keep.iter().enumerate() {
                        dst[to + k] = ((byte >> (shift + prod)) & 1) != 0;
                    }
                }
            }
        }
        _ => {
            for ch in 0..channels {
                let bit_base = ch * stored;
                let to = ch * delivered;
                for (k, &prod) in keep.iter().enumerate() {
                    let bit = bit_base + prod;
                    dst[to + k] = ((src[bit >> 3] >> (bit & 7)) & 1) != 0;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_flags(
        packed: &[u8],
        row_bytes: usize,
        present: &[usize],
        row_flags: &[bool],
        [samples, channels, stored]: [usize; 3],
        keep: Option<&[usize]>,
        flags_from_all: bool,
    ) -> Vec<bool> {
        let delivered = keep.map_or(stored, <[usize]>::len);
        let cell = channels * delivered;
        let mut out = vec![true; samples * cell];
        for (i, &sample) in present.iter().enumerate() {
            if row_flags[i] {
                continue;
            }
            let row = &packed[i * row_bytes..(i + 1) * row_bytes];
            for ch in 0..channels {
                let bit_base = ch * stored;
                let dst = (sample * channels + ch) * delivered;
                if let Some(keep) = keep {
                    if flags_from_all {
                        let any = (0..stored).any(|p| {
                            let bit = bit_base + p;
                            ((row[bit >> 3] >> (bit & 7)) & 1) != 0
                        });
                        out[dst..dst + delivered].fill(any);
                    } else {
                        for (k, &prod) in keep.iter().enumerate() {
                            let bit = bit_base + prod;
                            out[dst + k] = ((row[bit >> 3] >> (bit & 7)) & 1) != 0;
                        }
                    }
                } else {
                    for prod in 0..stored {
                        let bit = bit_base + prod;
                        out[dst + prod] = ((row[bit >> 3] >> (bit & 7)) & 1) != 0;
                    }
                }
            }
        }
        out
    }

    #[test]
    fn packed_flags_handle_tail_bits_and_ignore_tail_padding_bits() {
        for stored in [1usize, 2, 3, 4, 5, 8] {
            for channels in [1usize, 2, 3, 4, 5, 7, 8, 9] {
                let row_bits = channels * stored;
                let row_bytes = row_bits.div_ceil(8);
                let rem_bits = row_bits & 7;
                for tail_pad_ones in [false, true] {
                    // Build 3 present rows in 5 samples (padded) and 3 in 3 (unpadded),
                    // covering all-0, all-1, and mixed bit patterns plus FLAG_ROW folding.
                    let mut packed = vec![0u8; 3 * row_bytes];
                    // Row 0: all clear logical bits, optional garbage 1s in unused tail bits.
                    // Row 1: mixed alternating pattern.
                    for b in 0..row_bytes {
                        packed[row_bytes + b] = 0b1010_0101u8.rotate_left((b % 7) as u32);
                    }
                    // Row 2: all set (also row-flagged in one case).
                    packed[2 * row_bytes..3 * row_bytes].fill(0xFF);
                    if rem_bits != 0 {
                        let pad_mask = !((1u8 << rem_bits) - 1);
                        for r in 0..3 {
                            let last = &mut packed[(r + 1) * row_bytes - 1];
                            if tail_pad_ones {
                                *last |= pad_mask;
                            } else {
                                *last &= !pad_mask;
                            }
                        }
                    }

                    let keep_one = [0usize];
                    let keep_ends = [0usize, stored - 1];
                    let mut subsets: Vec<Option<&[usize]>> = vec![None, Some(&keep_one)];
                    if stored >= 2 {
                        subsets.push(Some(&keep_ends));
                    }
                    for (samples, present, padded) in [
                        (3usize, &[0usize, 1, 2][..], false),
                        (5usize, &[0usize, 2, 4][..], true),
                    ] {
                        let row_flags = [false, true, false];
                        for &keep in &subsets {
                            let delivered = keep.map_or(stored, <[usize]>::len);
                            let flag_modes: &[bool] = if keep.is_some() {
                                &[false, true]
                            } else {
                                &[false]
                            };
                            for &flags_from_all in flag_modes {
                                let mut got = vec![true; 7];
                                finalize_packed_flags(
                                    &packed,
                                    row_bytes,
                                    present,
                                    &row_flags,
                                    [samples, channels, stored],
                                    keep,
                                    flags_from_all,
                                    delivered,
                                    padded,
                                    &mut got,
                                )
                                .expect("unpack");
                                let expected = reference_flags(
                                    &packed,
                                    row_bytes,
                                    present,
                                    &row_flags,
                                    [samples, channels, stored],
                                    keep,
                                    flags_from_all,
                                );
                                assert_eq!(
                                    got, expected,
                                    "stored={stored} channels={channels} tail_pad={tail_pad_ones} \
                                     keep={keep:?} all={flags_from_all} padded={padded}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn packed_flags_rejects_malformed_bounds_without_panicking() {
        let mut out = Vec::new();
        // row_bytes smaller than needed
        assert!(
            finalize_packed_flags(
                &[0; 1],
                0,
                &[0],
                &[false],
                [1, 2, 4],
                None,
                false,
                4,
                false,
                &mut out
            )
            .is_err()
        );
        // short packed buffer
        assert!(
            finalize_packed_flags(
                &[],
                1,
                &[0],
                &[false],
                [1, 2, 4],
                None,
                false,
                4,
                false,
                &mut out
            )
            .is_err()
        );
        // short row_flags
        assert!(
            finalize_packed_flags(
                &[0],
                1,
                &[0],
                &[],
                [1, 2, 4],
                None,
                false,
                4,
                false,
                &mut out
            )
            .is_err()
        );
        // keep product >= stored
        assert!(
            finalize_packed_flags(
                &[0],
                1,
                &[0],
                &[false],
                [1, 2, 4],
                Some(&[4]),
                false,
                1,
                false,
                &mut out,
            )
            .is_err()
        );
        // unpadded with missing samples
        assert!(
            finalize_packed_flags(
                &[0],
                1,
                &[0],
                &[false],
                [2, 2, 4],
                None,
                false,
                4,
                false,
                &mut out
            )
            .is_err()
        );
        // sample index >= samples
        assert!(
            finalize_packed_flags(
                &[0],
                1,
                &[2],
                &[false],
                [2, 2, 4],
                None,
                false,
                4,
                true,
                &mut out
            )
            .is_err()
        );
    }
}
