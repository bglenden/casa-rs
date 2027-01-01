// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// What a typed selected-row array read holds in memory besides its packed
/// output.
///
/// The typed selected readers ([`TableColumn::fill_array_cells_2d_channel_range_typed_uncached`],
/// [`TableColumn::fill_array_cells_1d_typed_uncached`] and their `load`
/// forms) pack a selection of rows, and for 2-D cells a channel range, into
/// flat layouts. What they hold beyond that depends on the column's data
/// manager ([`Table::selected_channel_read_footprint`],
/// [`Table::selected_cell_read_footprint`]): some managers stream the
/// selection, the others are read cell by cell. A cell-by-cell read never
/// escalates to a whole-column read, so [`WholeCells`](Self::WholeCells) is a
/// true bound a memory planner can charge per selected row with
/// [`staging_bytes_per_row`](Self::staging_bytes_per_row) and once per read
/// with [`staging_fixed_bytes`](Self::staging_fixed_bytes).
///
/// A cell-by-cell read stages only the selected rows' cells, however the
/// selection is strided: `StandardStMan` is read bucket by bucket, keeping the
/// selected rows of each, and `StManAipsIO` row by row. Two costs are outside
/// this footprint because the selection does not bound them: a reader's I/O
/// buffers, which depend on the stored layout (one `StandardStMan` bucket plus
/// 32 KiB of read-ahead; a tiled manager's recent tiles and the process-wide table cache, see
/// [`set_table_cache_budget_bytes`](crate::set_table_cache_budget_bytes)), and
/// data-manager metadata a reader parses for any read (bucket indices, tile
/// layouts), which depends on the stored table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectedReadFootprint {
    /// The data manager streams the selected rows (and channels) into the
    /// layout tile by tile, or the table is held in memory: nothing is held
    /// per selected row.
    Streamed,
    /// Each selected row's whole stored cell is read and held until the
    /// selection is packed.
    WholeCells,
}

impl SelectedReadFootprint {
    /// Bytes besides the packed output held per selected row whose stored
    /// cell has `stored_cell_bytes` bytes of values.
    ///
    /// A whole-cell read holds the cell's values and one owned cell slot per
    /// row (the slot's array header and the read's row bookkeeping).
    #[must_use]
    pub const fn staging_bytes_per_row(self, stored_cell_bytes: usize) -> Option<usize> {
        match self {
            Self::Streamed => Some(0),
            Self::WholeCells => stored_cell_bytes.checked_add(WHOLE_CELL_SLOT_BYTES),
        }
    }

    /// Bytes besides the packed output and the per-row staging held once per
    /// read of cells with `stored_cell_bytes` bytes of values: a whole-cell
    /// read decodes through a buffer of at most one cell, plus its file and
    /// decoding state.
    #[must_use]
    pub const fn staging_fixed_bytes(self, stored_cell_bytes: usize) -> Option<usize> {
        match self {
            Self::Streamed => Some(0),
            Self::WholeCells => stored_cell_bytes.checked_add(WHOLE_CELL_READ_FIXED_BYTES),
        }
    }
}

/// Owned-cell slot and row bookkeeping of one whole-cell read row: the
/// `Option<ArrayValue>` slot (array header, shape and strides inline) plus
/// the reader's per-row request and offset entries.
pub(super) const WHOLE_CELL_SLOT_BYTES: usize =
    size_of::<Option<casa_core::ArrayValue>>() + 4 * size_of::<usize>();

/// Per-read file and decoding state of a whole-cell read besides its
/// one-cell buffer.
pub(super) const WHOLE_CELL_READ_FIXED_BYTES: usize = 64 * 1024;

/// Typed selected 2-D array cells packed as `[channel][row][axis0]`.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectedArray2D<T> {
    pub(super) row_count: usize,
    pub(super) axis0_count: usize,
    pub(super) channel_count: usize,
    pub(super) values: Vec<T>,
}

impl<T> SelectedArray2D<T> {
    /// Create a packed selected-cell block.
    pub fn new(row_count: usize, axis0_count: usize, channel_count: usize, values: Vec<T>) -> Self {
        Self {
            row_count,
            axis0_count,
            channel_count,
            values,
        }
    }

    /// Number of selected rows represented by this block.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Size of axis 0 in every selected 2-D cell.
    pub fn axis0_count(&self) -> usize {
        self.axis0_count
    }

    /// Number of selected axis-1 channels represented by this block.
    pub fn channel_count(&self) -> usize {
        self.channel_count
    }

    /// Borrow packed values laid out as `[channel][row][axis0]`.
    pub fn values(&self) -> &[T] {
        &self.values
    }

    /// Consume the block and return packed values laid out as `[channel][row][axis0]`.
    pub fn into_values(self) -> Vec<T> {
        self.values
    }
}

/// Typed selected 1-D array cells packed as `[row][axis0]`.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectedArray1D<T> {
    pub(super) row_count: usize,
    pub(super) axis0_count: usize,
    pub(super) values: Vec<T>,
}

impl<T> SelectedArray1D<T> {
    /// Create a packed selected-cell block.
    pub fn new(row_count: usize, axis0_count: usize, values: Vec<T>) -> Self {
        Self {
            row_count,
            axis0_count,
            values,
        }
    }

    /// Number of selected rows represented by this block.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Size of axis 0 in every selected 1-D cell.
    pub fn axis0_count(&self) -> usize {
        self.axis0_count
    }

    /// Borrow packed values laid out as `[row][axis0]`.
    pub fn values(&self) -> &[T] {
        &self.values
    }

    /// Consume the block and return packed values laid out as `[row][axis0]`.
    pub fn into_values(self) -> Vec<T> {
        self.values
    }
}

/// Typed selected 1-D array cells for MS row-array primitive types.
#[derive(Clone, Debug, PartialEq)]
pub enum SelectedArray1DCells {
    /// Boolean cells, packed as `[row][axis0]`.
    Bool(SelectedArray1D<bool>),
    /// 32-bit float cells, packed as `[row][axis0]`.
    Float32(SelectedArray1D<f32>),
    /// 64-bit float cells, packed as `[row][axis0]`.
    Float64(SelectedArray1D<f64>),
    /// 32-bit complex cells, packed as `[row][axis0]`.
    Complex32(SelectedArray1D<Complex32>),
    /// 64-bit complex cells, packed as `[row][axis0]`.
    Complex64(SelectedArray1D<Complex64>),
}

impl SelectedArray1DCells {
    /// Primitive type represented by this block.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) => PrimitiveType::Bool,
            Self::Float32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
        }
    }

    /// Number of selected rows represented by this block.
    pub fn row_count(&self) -> usize {
        match self {
            Self::Bool(values) => values.row_count(),
            Self::Float32(values) => values.row_count(),
            Self::Float64(values) => values.row_count(),
            Self::Complex32(values) => values.row_count(),
            Self::Complex64(values) => values.row_count(),
        }
    }

    /// Size of axis 0 in every selected 1-D cell.
    pub fn axis0_count(&self) -> usize {
        match self {
            Self::Bool(values) => values.axis0_count(),
            Self::Float32(values) => values.axis0_count(),
            Self::Float64(values) => values.axis0_count(),
            Self::Complex32(values) => values.axis0_count(),
            Self::Complex64(values) => values.axis0_count(),
        }
    }
}

/// Caller-owned typed vectors for selected 1-D array-cell reads.
///
/// The storage manager resizes and fills the supplied vector directly. This
/// is the reusable-buffer counterpart to [`SelectedArray1DCells`].
#[derive(Debug)]
pub enum SelectedArray1DCellsMut<'a> {
    /// Boolean destination, packed as `[row][axis0]`.
    Bool(&'a mut Vec<bool>),
    /// 32-bit float destination, packed as `[row][axis0]`.
    Float32(&'a mut Vec<f32>),
    /// 64-bit float destination, packed as `[row][axis0]`.
    Float64(&'a mut Vec<f64>),
    /// 32-bit complex destination, packed as `[row][axis0]`.
    Complex32(&'a mut Vec<Complex32>),
    /// 64-bit complex destination, packed as `[row][axis0]`.
    Complex64(&'a mut Vec<Complex64>),
}

impl SelectedArray1DCellsMut<'_> {
    /// Primitive type accepted by this destination.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) => PrimitiveType::Bool,
            Self::Float32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
        }
    }

    pub(crate) fn reborrow(&mut self) -> SelectedArray1DCellsMut<'_> {
        match self {
            Self::Bool(values) => SelectedArray1DCellsMut::Bool(values),
            Self::Float32(values) => SelectedArray1DCellsMut::Float32(values),
            Self::Float64(values) => SelectedArray1DCellsMut::Float64(values),
            Self::Complex32(values) => SelectedArray1DCellsMut::Complex32(values),
            Self::Complex64(values) => SelectedArray1DCellsMut::Complex64(values),
        }
    }
}

/// Typed selected 2-D array cells for MS visibility-column primitive types.
#[derive(Clone, Debug, PartialEq)]
pub enum SelectedArray2DCells {
    /// Boolean cells, packed as `[channel][row][axis0]`.
    Bool(SelectedArray2D<bool>),
    /// 32-bit float cells, packed as `[channel][row][axis0]`.
    Float32(SelectedArray2D<f32>),
    /// 64-bit float cells, packed as `[channel][row][axis0]`.
    Float64(SelectedArray2D<f64>),
    /// 32-bit complex cells, packed as `[channel][row][axis0]`.
    Complex32(SelectedArray2D<Complex32>),
    /// 64-bit complex cells, packed as `[channel][row][axis0]`.
    Complex64(SelectedArray2D<Complex64>),
}

impl SelectedArray2DCells {
    /// Primitive type represented by this block.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) => PrimitiveType::Bool,
            Self::Float32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
        }
    }

    /// Number of selected rows represented by this block.
    pub fn row_count(&self) -> usize {
        match self {
            Self::Bool(values) => values.row_count(),
            Self::Float32(values) => values.row_count(),
            Self::Float64(values) => values.row_count(),
            Self::Complex32(values) => values.row_count(),
            Self::Complex64(values) => values.row_count(),
        }
    }

    /// Size of axis 0 in every selected 2-D cell.
    pub fn axis0_count(&self) -> usize {
        match self {
            Self::Bool(values) => values.axis0_count(),
            Self::Float32(values) => values.axis0_count(),
            Self::Float64(values) => values.axis0_count(),
            Self::Complex32(values) => values.axis0_count(),
            Self::Complex64(values) => values.axis0_count(),
        }
    }

    /// Number of selected axis-1 channels represented by this block.
    pub fn channel_count(&self) -> usize {
        match self {
            Self::Bool(values) => values.channel_count(),
            Self::Float32(values) => values.channel_count(),
            Self::Float64(values) => values.channel_count(),
            Self::Complex32(values) => values.channel_count(),
            Self::Complex64(values) => values.channel_count(),
        }
    }
}

/// Caller-owned typed vectors for selected 2-D array-cell reads.
///
/// The storage manager resizes and fills the supplied vector directly. This
/// is the reusable-buffer counterpart to [`SelectedArray2DCells`].
#[derive(Debug)]
pub enum SelectedArray2DCellsMut<'a> {
    /// Boolean destination, packed as `[channel][row][axis0]`.
    Bool(&'a mut Vec<bool>),
    /// 32-bit float destination, packed as `[channel][row][axis0]`.
    Float32(&'a mut Vec<f32>),
    /// 64-bit float destination, packed as `[channel][row][axis0]`.
    Float64(&'a mut Vec<f64>),
    /// 32-bit complex destination, packed as `[channel][row][axis0]`.
    Complex32(&'a mut Vec<Complex32>),
    /// 64-bit complex destination, packed as `[channel][row][axis0]`.
    Complex64(&'a mut Vec<Complex64>),
    /// Boolean destination, packed as `[row][channel][axis0]`.
    RowChannelBool(&'a mut Vec<bool>),
    /// 32-bit float destination, packed as `[row][channel][axis0]`.
    RowChannelFloat32(&'a mut Vec<f32>),
    /// 32-bit complex destination, packed as `[row][channel][axis0]`.
    RowChannelComplex32(&'a mut Vec<Complex32>),
}

impl SelectedArray2DCellsMut<'_> {
    /// Primitive type accepted by this destination.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) | Self::RowChannelBool(_) => PrimitiveType::Bool,
            Self::Float32(_) | Self::RowChannelFloat32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) | Self::RowChannelComplex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
        }
    }
}

/// Shape of one packed selected 1-D array-cell read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectedArray1DShape {
    /// Number of selected rows.
    pub row_count: usize,
    /// Size of axis 0 in every selected cell.
    pub axis0_count: usize,
}

/// Shape of one packed selected 2-D array-cell read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectedArray2DShape {
    /// Number of selected rows.
    pub row_count: usize,
    /// Size of axis 0 in every selected cell.
    pub axis0_count: usize,
    /// Number of selected axis-1 channels.
    pub channel_count: usize,
}

/// Selected uniform 2-D `Bool` cells stored directly in casacore's LSB-first
/// packed bit layout (`[axis0, channel]` per row, byte-aligned rows).
///
/// Uses 8× less memory than `ArrayD<bool>` and supports word-level popcount
/// via [`count_row_ones`](Self::count_row_ones).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedBoolBits2D {
    shape: [usize; 3],
    row_bytes: usize,
    bytes: Vec<u8>,
}

impl PackedBoolBits2D {
    /// Create a packed-bit 2-D boolean block with shape `[axis0, channel, rows]`.
    ///
    /// # Panics
    /// Panics if `shape[0] * shape[1]` overflows, `row_bytes` is smaller than
    /// `ceil(shape[0] * shape[1] / 8)`, or `bytes.len() != shape[2] * row_bytes`.
    pub fn new(shape: [usize; 3], row_bytes: usize, bytes: Vec<u8>) -> Self {
        let cell_bits = shape[0]
            .checked_mul(shape[1])
            .expect("PackedBoolBits2D cell bit count overflow");
        let min_row_bytes = cell_bits.div_ceil(8);
        assert!(
            row_bytes >= min_row_bytes,
            "row_bytes {row_bytes} is smaller than required {min_row_bytes} for shape {shape:?}"
        );
        assert_eq!(
            shape[2].checked_mul(row_bytes),
            Some(bytes.len()),
            "bytes len {} does not match {} rows * {} row_bytes",
            bytes.len(),
            shape[2],
            row_bytes
        );
        Self {
            shape,
            row_bytes,
            bytes,
        }
    }

    /// Logical array shape `[axis0, channel, row_count]`.
    pub fn shape(&self) -> [usize; 3] {
        self.shape
    }

    /// Number of selected rows.
    pub fn row_count(&self) -> usize {
        self.shape[2]
    }

    /// Size of axis 0 (correlations).
    pub fn axis0_count(&self) -> usize {
        self.shape[0]
    }

    /// Size of axis 1 (channels).
    pub fn channel_count(&self) -> usize {
        self.shape[1]
    }

    /// Packed bytes per row (at least `ceil(axis0_count * channel_count / 8)`).
    pub fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    /// Borrow all packed rows concatenated as `[row][row_bytes]`.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consume the block and return the backing packed bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Borrow the packed bytes for one selected row slot.
    ///
    /// # Panics
    /// Panics if `row_slot >= self.row_count()`.
    pub fn row(&self, row_slot: usize) -> &[u8] {
        assert!(
            row_slot < self.shape[2],
            "row_slot {row_slot} out of bounds for {} rows",
            self.shape[2]
        );
        let start = row_slot * self.row_bytes;
        &self.bytes[start..start + self.row_bytes]
    }

    /// Count set (`true`) bits in one selected row slot using word-level popcount.
    pub fn count_row_ones(&self, row_slot: usize) -> usize {
        let n_elems = self.shape[0] * self.shape[1];
        let row = self.row(row_slot);
        let full_bytes = n_elems >> 3;
        let (chunks, rem) = row[..full_bytes].as_chunks::<8>();
        let mut ones = 0usize;
        for chunk in chunks {
            ones += u64::from_ne_bytes(*chunk).count_ones() as usize;
        }
        for &byte in rem {
            ones += byte.count_ones() as usize;
        }
        let rem_bits = n_elems & 7;
        if rem_bits != 0 {
            let mask = (1u8 << rem_bits) - 1;
            ones += (row[full_bytes] & mask).count_ones() as usize;
        }
        ones
    }

    /// Return whether sample `(axis0, chan)` in `row_slot` is flagged (`true`).
    ///
    /// # Panics
    /// Panics if `row_slot >= self.row_count()`, `axis0 >= self.axis0_count()`,
    /// or `chan >= self.channel_count()`.
    #[inline]
    pub fn is_flagged(&self, row_slot: usize, axis0: usize, chan: usize) -> bool {
        assert!(
            axis0 < self.shape[0] && chan < self.shape[1],
            "index ({axis0}, {chan}) out of bounds for cell shape ({}, {})",
            self.shape[0],
            self.shape[1]
        );
        let bit = chan * self.shape[0] + axis0;
        let row = self.row(row_slot);
        ((row[bit >> 3] >> (bit & 7)) & 1) != 0
    }

    /// Return `true` if any bit in `row_slot` is clear (`false`), using
    /// `u64` word scans (`!= !0u64`) with tail masking.
    #[inline]
    pub fn any_clear_in_row(&self, row_slot: usize) -> bool {
        let total_bits = self.shape[0] * self.shape[1];
        any_clear_in_bit_range(self.row(row_slot), 0..total_bits)
    }

    /// Return `true` if any bit across all `axis0` products in `chan_range` of
    /// `row_slot` is clear (`false`), using `u64` word scans with head/tail masks.
    #[inline]
    pub fn any_clear_in_chan_range(
        &self,
        row_slot: usize,
        chan_range: std::ops::Range<usize>,
    ) -> bool {
        let end = chan_range.end.min(self.shape[1]);
        let start = chan_range.start.min(end);
        let axis0 = self.shape[0];
        any_clear_in_bit_range(self.row(row_slot), start * axis0..end * axis0)
    }

    /// Return `true` if any `axis0` product at channel `chan` in `row_slot` is
    /// flagged (`true`).
    ///
    /// # Panics
    /// Panics if `row_slot >= self.row_count()` or `chan >= self.channel_count()`.
    #[inline]
    pub fn channel_any_flagged(&self, row_slot: usize, chan: usize) -> bool {
        assert!(
            chan < self.shape[1],
            "channel {chan} out of bounds for {} channels",
            self.shape[1]
        );
        let row = self.row(row_slot);
        let axis0 = self.shape[0];
        match axis0 {
            4 => {
                let byte = row[chan >> 1];
                let mask = if (chan & 1) == 0 { 0x0F } else { 0xF0 };
                (byte & mask) != 0
            }
            2 => {
                let byte = row[chan >> 2];
                let shift = (chan & 3) * 2;
                ((byte >> shift) & 0x03) != 0
            }
            1 => ((row[chan >> 3] >> (chan & 7)) & 1) != 0,
            _ => {
                let start = chan * axis0;
                (start..start + axis0).any(|bit| ((row[bit >> 3] >> (bit & 7)) & 1) != 0)
            }
        }
    }

    /// Unpack one selected row slot into `dst` (`[axis0, channel]` in Fortran
    /// order) using a 256-entry LUT with `0x00`/`0xFF` word fast skips.
    ///
    /// # Panics
    /// Panics if `dst.len() != self.axis0_count() * self.channel_count()`.
    #[inline]
    pub fn unpack_row_into(&self, row_slot: usize, dst: &mut [bool]) {
        let n_elems = self.shape[0] * self.shape[1];
        assert_eq!(dst.len(), n_elems);
        let row = self.row(row_slot);
        let full_bytes = n_elems >> 3;
        Self::unpack_bytes_into(&row[..full_bytes], &mut dst[..full_bytes * 8]);
        let rem_bits = n_elems & 7;
        if rem_bits != 0 {
            let tail = row[full_bytes];
            let base = full_bytes * 8;
            for bit in 0..rem_bits {
                dst[base + bit] = ((tail >> bit) & 1) != 0;
            }
        }
    }

    /// Unpack whole LSB-first packed boolean bytes into `dst` using a
    /// 256-entry `[[bool; 8]; 256]` LUT with `0x00`/`0xFF` word fast skips.
    ///
    /// # Panics
    /// Panics if `dst.len() != src.len() * 8`.
    #[inline]
    pub fn unpack_bytes_into(src: &[u8], dst: &mut [bool]) {
        assert_eq!(Some(dst.len()), src.len().checked_mul(8));
        let (word_chunks, tail_bytes) = src.as_chunks::<8>();
        let mut out_off = 0usize;
        for word_bytes in word_chunks {
            let word = u64::from_ne_bytes(*word_bytes);
            if word == 0 {
                dst[out_off..out_off + 64].fill(false);
            } else if word == !0u64 {
                dst[out_off..out_off + 64].fill(true);
            } else {
                let (out_chunks, _) = dst[out_off..out_off + 64].as_chunks_mut::<8>();
                for (&byte, out) in word_bytes.iter().zip(out_chunks) {
                    *out = UNPACK_BYTE_LUT[byte as usize];
                }
            }
            out_off += 64;
        }
        let (tail_out, _) = dst[out_off..].as_chunks_mut::<8>();
        for (&byte, out) in tail_bytes.iter().zip(tail_out) {
            if byte == 0x00 {
                *out = [false; 8];
            } else if byte == 0xFF {
                *out = [true; 8];
            } else {
                *out = UNPACK_BYTE_LUT[byte as usize];
            }
        }
    }
}

const UNPACK_BYTE_LUT: [[bool; 8]; 256] = {
    let mut lut = [[false; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            lut[byte][bit] = ((byte >> bit) & 1) != 0;
            bit += 1;
        }
        byte += 1;
    }
    lut
};

#[inline]
fn any_clear_in_bit_range(row: &[u8], bits: std::ops::Range<usize>) -> bool {
    if bits.start >= bits.end {
        return false;
    }
    let start_byte = bits.start >> 3;
    let start_bit = bits.start & 7;
    let end_byte = bits.end >> 3;
    let end_bit = bits.end & 7;
    if start_byte == end_byte {
        let width = bits.end - bits.start;
        let mask = ((1u8 << width) - 1) << start_bit;
        return (row[start_byte] & mask) != mask;
    }
    let full_start = if start_bit != 0 {
        let head_mask = !((1u8 << start_bit) - 1);
        if (row[start_byte] & head_mask) != head_mask {
            return true;
        }
        start_byte + 1
    } else {
        start_byte
    };
    let (chunks, rem) = row[full_start..end_byte].as_chunks::<8>();
    for chunk in chunks {
        if u64::from_ne_bytes(*chunk) != !0u64 {
            return true;
        }
    }
    for &byte in rem {
        if byte != 0xFF {
            return true;
        }
    }
    if end_bit != 0 {
        let tail_mask = (1u8 << end_bit) - 1;
        if (row[end_byte] & tail_mask) != tail_mask {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_row_ones_ignores_tail_padding_bits_and_extra_stride_bytes() {
        // Shape [1, 5, 2]: 5 logical bits per row, padded to 2 bytes per row.
        // Row 0: logical bits = 0b00000 (0 ones), upper 3 padding bits + byte 1 all 1s.
        // Row 1: logical bits = 0b10101 (3 ones), upper 3 padding bits + byte 1 all 1s.
        let packed =
            PackedBoolBits2D::new([1, 5, 2], 2, vec![0b1110_0000, 0xFF, 0b1111_0101, 0xFF]);
        assert_eq!(packed.count_row_ones(0), 0);
        assert_eq!(packed.count_row_ones(1), 3);
        assert!(packed.any_clear_in_row(0));
        assert!(packed.any_clear_in_row(1));
        let mut unpacked = vec![true; 5];
        packed.unpack_row_into(0, &mut unpacked);
        assert_eq!(unpacked, vec![false; 5]);
        packed.unpack_row_into(1, &mut unpacked);
        assert_eq!(unpacked, vec![true, false, true, false, true]);
    }

    #[test]
    #[should_panic(expected = "row_slot 1 out of bounds")]
    fn row_bounds_checks_even_when_row_bytes_is_zero() {
        let packed = PackedBoolBits2D::new([4, 0, 1], 0, Vec::new());
        assert_eq!(packed.row(0), &[]);
        let _ = packed.row(1);
    }

    #[test]
    #[should_panic(expected = "out of bounds for cell shape")]
    fn is_flagged_rejects_out_of_bounds_axis0() {
        let packed = PackedBoolBits2D::new([4, 8, 1], 4, vec![0xFF; 4]);
        let _ = packed.is_flagged(0, 4, 0);
    }

    #[test]
    #[should_panic(expected = "channel 3 out of bounds")]
    fn channel_any_flagged_rejects_out_of_bounds_channel_in_padded_byte() {
        let packed = PackedBoolBits2D::new([4, 3, 1], 2, vec![0x00, 0xF0]);
        let _ = packed.channel_any_flagged(0, 3);
    }

    #[test]
    fn channel_any_flagged_handles_zero_axis0() {
        let packed = PackedBoolBits2D::new([0, 4, 1], 0, Vec::new());
        assert!(!packed.channel_any_flagged(0, 2));
        assert_eq!(packed.count_row_ones(0), 0);
        assert!(!packed.any_clear_in_row(0));
    }

    #[test]
    #[should_panic(expected = "row_bytes 1 is smaller than required 2")]
    fn new_rejects_undersized_row_bytes() {
        let _ = PackedBoolBits2D::new([4, 3, 1], 1, vec![0u8]);
    }

    #[test]
    fn footprint_accounting_checks_overflow() {
        assert_eq!(
            SelectedReadFootprint::Streamed.staging_bytes_per_row(usize::MAX),
            Some(0)
        );
        assert_eq!(
            SelectedReadFootprint::WholeCells.staging_bytes_per_row(usize::MAX),
            None
        );
        assert_eq!(
            SelectedReadFootprint::WholeCells.staging_fixed_bytes(usize::MAX),
            None
        );
    }
}
