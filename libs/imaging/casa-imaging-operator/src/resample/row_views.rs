// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zero-copy `Copy` views of one native row's flags and weights
//! ([`RowFlags`], [`RowWeights`]), allowing [`super::NativeRow`] to read
//! 1-bit packed flags and compact per-row/per-pol/per-channel weights without
//! unpacking or copying.

/// Read-only view of one native row's per-sample flags (`channels × npol`,
/// correlation fastest): either unpacked booleans or LSB-first 1-bit packed
/// `u64` words starting at `bit_offset`.
#[derive(Clone, Copy, Debug)]
pub enum RowFlags<'a> {
    /// One `bool` per `(channel, correlation)` cell.
    Bool(&'a [bool]),
    /// LSB-first 1-bit packed flags in `words`, starting at `bit_offset`,
    /// covering `len` cells (`channels × npol`).
    Packed {
        /// Backing `u64` bitset words (LSB-first).
        words: &'a [u64],
        /// Starting bit index of cell 0 of this row within `words`.
        bit_offset: usize,
        /// Number of `(channel, correlation)` flag cells in this row.
        len: usize,
    },
}

impl<'a> From<&'a [bool]> for RowFlags<'a> {
    #[inline]
    fn from(flags: &'a [bool]) -> Self {
        Self::Bool(flags)
    }
}

impl RowFlags<'_> {
    /// Total number of `(channel, correlation)` flag cells in this row.
    #[inline]
    #[must_use]
    pub const fn len(self) -> usize {
        match self {
            Self::Bool(s) => s.len(),
            Self::Packed { len, .. } => len,
        }
    }

    /// Whether the row carries no flag cells.
    #[inline]
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Whether flat cell `cell` (`channel * npol + pol`) is flagged.
    #[inline]
    #[must_use]
    pub fn get(self, cell: usize) -> bool {
        match self {
            Self::Bool(s) => s[cell],
            Self::Packed {
                words, bit_offset, ..
            } => {
                let bit = bit_offset + cell;
                (words[bit >> 6] & (1u64 << (bit & 63))) != 0
            }
        }
    }

    /// Whether any correlation of `ch` is flagged, specialized on `const NPOL`.
    ///
    /// For `Packed` with `NPOL ∈ {1, 2, 4}` on naturally aligned rows, compiles
    /// to a single `(word >> shift) & ((1 << NPOL) - 1) != 0` test.
    #[inline]
    #[must_use]
    pub fn channel_flagged<const NPOL: usize>(self, ch: usize) -> bool {
        match self {
            Self::Bool(fl) => {
                let b = ch * NPOL;
                match NPOL {
                    1 => fl[b],
                    2 => fl[b] | fl[b + 1],
                    4 => (fl[b] | fl[b + 1]) | (fl[b + 2] | fl[b + 3]),
                    _ => fl[b..b + NPOL].iter().any(|&f| f),
                }
            }
            Self::Packed {
                words, bit_offset, ..
            } => {
                if NPOL == 0 {
                    return false;
                }
                let start = bit_offset + ch * NPOL;
                let wi = start >> 6;
                let shift = start & 63;
                if NPOL < 64 {
                    let mask = (1u64 << NPOL) - 1;
                    if NPOL == 1 || shift + NPOL <= 64 {
                        ((words[wi] >> shift) & mask) != 0
                    } else {
                        let lo = words[wi] >> shift;
                        let hi = words[wi + 1] << (64 - shift);
                        ((lo | hi) & mask) != 0
                    }
                } else {
                    (0..NPOL).any(|p| {
                        let bit = start + p;
                        (words[bit >> 6] & (1u64 << (bit & 63))) != 0
                    })
                }
            }
        }
    }

    /// Whether any correlation of `ch` is flagged for runtime `npol`.
    #[inline]
    #[must_use]
    pub fn channel_any_flagged(self, npol: usize, ch: usize) -> bool {
        match npol {
            1 => self.channel_flagged::<1>(ch),
            2 => self.channel_flagged::<2>(ch),
            4 => self.channel_flagged::<4>(ch),
            _ => match self {
                Self::Bool(fl) => fl[ch * npol..(ch + 1) * npol].iter().any(|&f| f),
                Self::Packed {
                    words, bit_offset, ..
                } => {
                    let start = bit_offset + ch * npol;
                    (0..npol).any(|p| {
                        let bit = start + p;
                        (words[bit >> 6] & (1u64 << (bit & 63))) != 0
                    })
                }
            },
        }
    }

    /// Bitmask with bit `pol` set when correlation `pol` of `ch` is flagged
    /// (`pol < npol.min(32)`).
    #[inline]
    #[must_use]
    pub fn channel_flag_bits(self, npol: usize, ch: usize) -> u32 {
        match self {
            Self::Bool(fl) => {
                let start = ch * npol;
                let slice = &fl[start..start + npol];
                match npol {
                    1 => u32::from(slice[0]),
                    2 => u32::from(slice[0]) | (u32::from(slice[1]) << 1),
                    4 => {
                        u32::from(slice[0])
                            | (u32::from(slice[1]) << 1)
                            | (u32::from(slice[2]) << 2)
                            | (u32::from(slice[3]) << 3)
                    }
                    _ => slice
                        .iter()
                        .take(32)
                        .enumerate()
                        .fold(0u32, |bits, (pol, &flag)| bits | (u32::from(flag) << pol)),
                }
            }
            Self::Packed {
                words, bit_offset, ..
            } => {
                let width = npol.min(32);
                if width == 0 {
                    return 0;
                }
                let start = bit_offset + ch * npol;
                let wi = start >> 6;
                let shift = start & 63;
                let mask = if width == 32 {
                    u64::from(u32::MAX)
                } else {
                    (1u64 << width) - 1
                };
                let raw = if shift + width <= 64 {
                    (words[wi] >> shift) & mask
                } else {
                    let lo = words[wi] >> shift;
                    let hi = words[wi + 1] << (64 - shift);
                    (lo | hi) & mask
                };
                raw as u32
            }
        }
    }

    /// Whether any cell in this row is flagged.
    #[inline]
    #[must_use]
    pub fn any_flagged(self) -> bool {
        match self {
            Self::Bool(fl) => fl.contains(&true),
            Self::Packed {
                words,
                bit_offset,
                len,
            } => {
                if len == 0 {
                    return false;
                }
                let mut rem = len;
                let mut wi = bit_offset >> 6;
                let shift = bit_offset & 63;
                if shift != 0 {
                    let take = (64 - shift).min(rem);
                    let mask = if take == 64 {
                        u64::MAX
                    } else {
                        ((1u64 << take) - 1) << shift
                    };
                    if (words[wi] & mask) != 0 {
                        return true;
                    }
                    rem -= take;
                    wi += 1;
                }
                while rem >= 64 {
                    if words[wi] != 0 {
                        return true;
                    }
                    wi += 1;
                    rem -= 64;
                }
                if rem > 0 {
                    let mask = (1u64 << rem) - 1;
                    if (words[wi] & mask) != 0 {
                        return true;
                    }
                }
                false
            }
        }
    }

    /// Copy the `npol` flags of `ch` into `out` (`out.len() == npol`).
    #[inline]
    pub fn copy_channel_into(self, npol: usize, ch: usize, out: &mut [bool]) {
        debug_assert_eq!(out.len(), npol);
        match self {
            Self::Bool(fl) => {
                let start = ch * npol;
                out.copy_from_slice(&fl[start..start + npol]);
            }
            Self::Packed { .. } => {
                let start = ch * npol;
                for (pol, dst) in out.iter_mut().enumerate() {
                    *dst = self.get(start + pol);
                }
            }
        }
    }

    /// Unpack every flag cell of this row into an owned `Vec<bool>`.
    #[must_use]
    pub fn to_vec(self) -> Vec<bool> {
        match self {
            Self::Bool(fl) => fl.to_vec(),
            Self::Packed { len, .. } => (0..len).map(|i| self.get(i)).collect(),
        }
    }
}

impl PartialEq for RowFlags<'_> {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (*self, *other) {
            (Self::Bool(a), Self::Bool(b)) => a == b,
            _ => (0..self.len()).all(|i| self.get(i) == other.get(i)),
        }
    }
}

impl Eq for RowFlags<'_> {}

/// Read-only view of one native row's input weights (`WEIGHT_SPECTRUM` or
/// channel-constant `WEIGHT`), supporting O(1) unpolarized channel lookup
/// without inflating compact weights per channel.
#[derive(Clone, Copy, Debug)]
pub enum RowWeights<'a> {
    /// Full `[channel][correlation]` weights (`len == channels * npol`).
    Full(&'a [f32]),
    /// One weight shared across every channel and correlation of the row.
    Uniform(f32),
    /// One weight per correlation (`len == npol`), repeated across all channels.
    PerPol(&'a [f32]),
    /// One weight per channel (`len == channels`), repeated across all correlations.
    PerChannel(&'a [f32]),
}

impl<'a> From<&'a [f32]> for RowWeights<'a> {
    #[inline]
    fn from(weights: &'a [f32]) -> Self {
        Self::Full(weights)
    }
}

impl RowWeights<'_> {
    /// Whether this weight view's backing slice length matches `(channels, npol)`.
    #[inline]
    #[must_use]
    pub const fn is_valid_for(self, channels: usize, npol: usize) -> bool {
        match self {
            Self::Full(w) => w.len() == channels * npol,
            Self::Uniform(_) => true,
            Self::PerPol(w) => w.len() == npol,
            Self::PerChannel(w) => w.len() == channels,
        }
    }

    /// Input weight at `(ch, pol)` for a row of `npol` correlations.
    #[inline]
    #[must_use]
    pub fn get(self, npol: usize, ch: usize, pol: usize) -> f32 {
        match self {
            Self::Full(w) => w[ch * npol + pol],
            Self::Uniform(w) => w,
            Self::PerPol(w) => w[pol],
            Self::PerChannel(w) => w[ch],
        }
    }

    /// CASA's unpolarized input weight `(w_first + w_last) * 0.5` of native
    /// channel `ch` (`w_0` directly for single-polarization, uniform, or
    /// per-channel weights to avoid `(w + w) * 0.5` overflow).
    #[inline]
    #[must_use]
    pub fn unpolarized_channel(self, npol: usize, ch: usize) -> f32 {
        match self {
            Self::Full(w) => {
                let b = ch * npol;
                if npol == 1 {
                    w[b]
                } else {
                    (w[b] + w[b + npol - 1]) * 0.5
                }
            }
            Self::Uniform(w) => w,
            Self::PerPol(w) => {
                if npol == 1 {
                    w[0]
                } else {
                    (w[0] + w[npol - 1]) * 0.5
                }
            }
            Self::PerChannel(w) => w[ch],
        }
    }

    /// Compile-time `NPOL` variant of [`Self::unpolarized_channel`].
    #[inline]
    #[must_use]
    pub fn unpolarized_channel_const<const NPOL: usize>(self, ch: usize) -> f32 {
        match self {
            Self::Full(w) => {
                if NPOL == 1 {
                    w[ch]
                } else {
                    let b = ch * NPOL;
                    (w[b] + w[b + NPOL - 1]) * 0.5
                }
            }
            Self::Uniform(w) => w,
            Self::PerPol(w) => {
                if NPOL == 1 {
                    w[0]
                } else {
                    (w[0] + w[NPOL - 1]) * 0.5
                }
            }
            Self::PerChannel(w) => w[ch],
        }
    }

    /// Expand this row's weights to a `[channel][correlation]` vector of length
    /// `channels * npol`.
    #[must_use]
    pub fn to_vec(self, channels: usize, npol: usize) -> Vec<f32> {
        let mut out = Vec::with_capacity(channels * npol);
        match self {
            Self::Full(w) => out.extend_from_slice(w),
            Self::Uniform(w) => out.resize(channels * npol, w),
            Self::PerPol(w) => {
                for _ in 0..channels {
                    out.extend_from_slice(w);
                }
            }
            Self::PerChannel(w) => {
                for &v in w {
                    out.resize(out.len() + npol, v);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack_test_bits(flags: &[bool], bit_offset: usize) -> Vec<u64> {
        let mut words = vec![0u64; (bit_offset + flags.len()).div_ceil(64)];
        for (i, &f) in flags.iter().enumerate() {
            if f {
                let bit = bit_offset + i;
                words[bit >> 6] |= 1u64 << (bit & 63);
            }
        }
        words
    }

    #[test]
    fn row_flags_packed_matches_bool_across_offsets_and_npol() {
        for bit_offset in [0usize, 1, 7, 61, 62, 63, 64, 65] {
            for npol in [1usize, 2, 3, 4] {
                let nch = 25;
                let len = nch * npol;
                for pattern in 0..4 {
                    let flags: Vec<bool> = (0..len)
                        .map(|i| match pattern {
                            0 => false,
                            1 => true,
                            2 => i == len - 1,
                            _ => (i * 11 + bit_offset * 3) % 7 == 0,
                        })
                        .collect();
                    let words = pack_test_bits(&flags, bit_offset);
                    let bool_v = RowFlags::Bool(&flags);
                    let pack_v = RowFlags::Packed {
                        words: &words,
                        bit_offset,
                        len,
                    };
                    assert_eq!(bool_v, pack_v);
                    assert_eq!(pack_v.any_flagged(), bool_v.any_flagged());
                    assert_eq!(pack_v.to_vec(), flags);
                    for ch in 0..nch {
                        assert_eq!(
                            pack_v.channel_any_flagged(npol, ch),
                            bool_v.channel_any_flagged(npol, ch)
                        );
                        assert_eq!(
                            pack_v.channel_flag_bits(npol, ch),
                            bool_v.channel_flag_bits(npol, ch)
                        );
                        let mut buf = vec![false; npol];
                        pack_v.copy_channel_into(npol, ch, &mut buf);
                        assert_eq!(&buf[..], &flags[ch * npol..(ch + 1) * npol]);
                    }
                }
            }
        }
    }

    #[test]
    fn row_weights_unpolarized_channel_matches_across_all_variants() {
        let full = [2.0_f32, 9.0, 9.0, 6.0, 1.0, 5.0, 5.0, 3.0];
        let w_full = RowWeights::Full(&full);
        assert_eq!(w_full.unpolarized_channel(4, 0), 4.0);
        assert_eq!(w_full.unpolarized_channel(4, 1), 2.0);
        assert_eq!(w_full.unpolarized_channel_const::<4>(0), 4.0);
        assert_eq!(w_full.unpolarized_channel_const::<4>(1), 2.0);

        let per_pol = [2.0_f32, 9.0, 9.0, 6.0];
        let w_pp = RowWeights::PerPol(&per_pol);
        assert_eq!(w_pp.unpolarized_channel(4, 0), 4.0);
        assert_eq!(w_pp.unpolarized_channel_const::<4>(7), 4.0);
        assert_eq!(w_pp.get(4, 3, 1), 9.0);

        let per_ch = [f32::MAX, 3.5];
        let w_pc = RowWeights::PerChannel(&per_ch);
        assert_eq!(w_pc.unpolarized_channel(4, 0).to_bits(), f32::MAX.to_bits());
        assert_eq!(w_pc.unpolarized_channel_const::<4>(1), 3.5);

        let w_u = RowWeights::Uniform(f32::MAX);
        assert_eq!(w_u.unpolarized_channel(1, 0).to_bits(), f32::MAX.to_bits());
        assert_eq!(
            w_u.unpolarized_channel_const::<2>(5).to_bits(),
            f32::MAX.to_bits()
        );
    }
}
