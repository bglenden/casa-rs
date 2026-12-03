// SPDX-License-Identifier: LGPL-3.0-or-later
//! Numeric visibility layouts shared by the CASA AsdmStMan index and raw ASDM BDFs.

pub use casa_aipsio::ByteOrder;
use casa_core::Complex32;

/// BDF numeric representation of one visibility attachment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BdfEncoding {
    /// Signed 16-bit real, imaginary pair per cross product.
    CrossShort,
    /// Signed 32-bit real, imaginary pair per cross product.
    CrossInt,
    /// IEEE binary32 real, imaginary pair per cross product.
    CrossFloat,
    /// Packed autocorrelations with real parallel hands and complex cross hands.
    Auto,
}

impl BdfEncoding {
    /// Bytes in one complex cross product or one real autocorrelation lane.
    pub fn unit_bytes(self) -> usize {
        match self {
            Self::CrossShort | Self::Auto => 4,
            Self::CrossInt | Self::CrossFloat => 8,
        }
    }

    /// Stored units per spectral point for the declared number of products.
    /// A three-product auto contains four real lanes, including both components of XY.
    pub fn units_per_channel(self, products: usize) -> Option<usize> {
        match (self, products) {
            (Self::Auto, 3) => Some(4),
            (Self::Auto, 4) => Some(6),
            (_, 1..=4) => Some(products),
            _ => None,
        }
    }
}

/// Zero-based cross-baseline slot for distinct antenna indices with `first < second`.
/// BDF cross-baselines enumerate the higher index first, then the lower index.
pub fn physical_cross_baseline(first: u32, second: u32) -> u64 {
    let second = u64::from(second);
    second * second.saturating_sub(1) / 2 + u64::from(first)
}

/// Decode a complete spectral window of one baseline into correlation-fast MS order.
/// Cross products retain both their physical order and complex sign and are divided by
/// the window scale. For three-product autos the missing cross hand is the conjugate
/// of the stored hand. Four-product autos keep their two independent complex hands.
/// Reuses the caller's vector. Invalid dimensions, scales or incomplete channels return
/// `None`, leaving the destination untouched.
pub fn decode_cell_into(
    encoding: BdfEncoding,
    order: ByteOrder,
    products: usize,
    scale: f64,
    bytes: &[u8],
    output: &mut Vec<Complex32>,
) -> Option<()> {
    let width = encoding.units_per_channel(products)? * encoding.unit_bytes();
    if bytes.is_empty()
        || !bytes.len().is_multiple_of(width)
        || (encoding != BdfEncoding::Auto && (!scale.is_finite() || scale == 0.))
    {
        return None;
    }
    let channels = bytes.len() / width;
    let correlations = if encoding == BdfEncoding::Auto && products == 3 {
        4
    } else {
        products
    };
    output.clear();
    output.reserve_exact(channels * correlations);
    if encoding == BdfEncoding::Auto {
        decode_auto(products, bytes, order, output);
    } else {
        let scalar_bytes = encoding.unit_bytes() / 2;
        let read = |bytes: &[u8]| match encoding {
            BdfEncoding::CrossShort => f64::from(int16(bytes, order)),
            BdfEncoding::CrossInt => f64::from(int32(bytes, order)),
            BdfEncoding::CrossFloat => f64::from(float32(bytes, order)),
            BdfEncoding::Auto => unreachable!(),
        };
        output.extend(bytes.chunks_exact(2 * scalar_bytes).map(|sample| {
            let (real, imag) = sample.split_at(scalar_bytes);
            Complex32::new((read(real) / scale) as f32, (read(imag) / scale) as f32)
        }));
    }
    Some(())
}

fn decode_auto(products: usize, bytes: &[u8], order: ByteOrder, output: &mut Vec<Complex32>) {
    let real = |sample| Complex32::new(sample, 0.);
    if products <= 2 {
        output.extend(
            bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|bytes| real(float32(bytes, order))),
        );
        return;
    }
    let width = if products == 3 { 4 } else { 6 };
    for channel in bytes.chunks_exact(width * 4) {
        let get = |lane: usize| float32(&channel[lane * 4..][..4], order);
        let xy = Complex32::new(get(1), get(2));
        let yx = if products == 3 {
            xy.conj()
        } else {
            Complex32::new(get(3), get(4))
        };
        output.extend([real(get(0)), xy, yx, real(get(width - 1))]);
    }
}

fn int16(bytes: &[u8], order: ByteOrder) -> i16 {
    let bytes = bytes
        .try_into()
        .expect("short sample decoded in two-byte chunks");
    match order {
        ByteOrder::BigEndian => i16::from_be_bytes(bytes),
        ByteOrder::LittleEndian => i16::from_le_bytes(bytes),
    }
}

fn int32(bytes: &[u8], order: ByteOrder) -> i32 {
    let bytes = bytes
        .try_into()
        .expect("integer sample decoded in four-byte chunks");
    match order {
        ByteOrder::BigEndian => i32::from_be_bytes(bytes),
        ByteOrder::LittleEndian => i32::from_le_bytes(bytes),
    }
}

pub(crate) fn float32(bytes: &[u8], order: ByteOrder) -> f32 {
    f32::from_bits(int32(bytes, order) as u32)
}
