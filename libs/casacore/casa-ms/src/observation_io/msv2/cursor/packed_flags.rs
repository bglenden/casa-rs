// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused 1-bit packed `FLAG` unpacking, correlation gather, `FlagsFrom::All`
//! reduction, and `FLAG_ROW` folding for [`Msv2Cursor`](super::Msv2Cursor).

use casa_tables::PackedBoolBits2D;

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
) {
    let cell = channels * delivered;
    let total = samples * cell;
    if let Some(keep) = keep {
        target.clear();
        target.resize(total, true);
        for (i, &sample) in present.iter().enumerate() {
            if row_flags[i] {
                continue;
            }
            let src = &packed[i * row_bytes..(i + 1) * row_bytes];
            let dst = &mut target[sample * cell..(sample + 1) * cell];
            if flags_from_all {
                unpack_packed_flags_any(src, stored, channels, delivered, dst);
            } else {
                unpack_packed_flags_keep(src, stored, channels, keep, dst);
            }
        }
        return;
    }
    if padded {
        target.clear();
        target.resize(total, true);
    } else {
        target.resize(total, false);
    }
    for (i, &sample) in present.iter().enumerate() {
        let dst = &mut target[sample * cell..(sample + 1) * cell];
        if row_flags[i] {
            if !padded {
                dst.fill(true);
            }
        } else {
            PackedBoolBits2D::unpack_bytes_into(&packed[i * row_bytes..(i + 1) * row_bytes], dst);
        }
    }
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
            for (bi, &byte) in src.iter().enumerate() {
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
        }
        2 => {
            for (bi, &byte) in src.iter().enumerate() {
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
        }
        1 => {
            for (bi, &byte) in src.iter().enumerate() {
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
            for (bi, &byte) in src.iter().enumerate() {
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
        }
        2 => {
            for (bi, &byte) in src.iter().enumerate() {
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
