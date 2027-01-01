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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_per_channel_and_cross_baseline_bounds() {
        assert_eq!(BdfEncoding::Auto.units_per_channel(0), None);
        assert_eq!(BdfEncoding::Auto.units_per_channel(1), Some(1));
        assert_eq!(BdfEncoding::Auto.units_per_channel(2), Some(2));
        assert_eq!(BdfEncoding::Auto.units_per_channel(3), Some(4));
        assert_eq!(BdfEncoding::Auto.units_per_channel(4), Some(6));
        assert_eq!(BdfEncoding::Auto.units_per_channel(5), None);
        assert_eq!(BdfEncoding::CrossShort.units_per_channel(0), None);
        assert_eq!(BdfEncoding::CrossInt.units_per_channel(4), Some(4));
        assert_eq!(BdfEncoding::CrossFloat.units_per_channel(5), None);

        assert_eq!(physical_cross_baseline(0, 1), 0);
        assert_eq!(physical_cross_baseline(0, 2), 1);
        assert_eq!(physical_cross_baseline(1, 2), 2);
        // Must not overflow u64 even at u32::MAX.
        assert_eq!(
            physical_cross_baseline(u32::MAX - 1, u32::MAX),
            u64::from(u32::MAX) * u64::from(u32::MAX - 1) / 2 + u64::from(u32::MAX - 1)
        );
    }

    #[test]
    fn decode_cell_into_rejects_invalid_inputs_without_touching_output() {
        let sentinel = vec![Complex32::new(9.0, -3.0)];
        let mut out = sentinel.clone();

        // Empty payload, incomplete channel, unsupported product count, and invalid scales.
        assert!(
            decode_cell_into(
                BdfEncoding::CrossShort,
                ByteOrder::LittleEndian,
                1,
                1.0,
                &[],
                &mut out
            )
            .is_none()
        );
        assert!(
            decode_cell_into(
                BdfEncoding::CrossShort,
                ByteOrder::LittleEndian,
                1,
                1.0,
                &[0, 0, 0],
                &mut out
            )
            .is_none()
        );
        assert!(
            decode_cell_into(
                BdfEncoding::CrossShort,
                ByteOrder::LittleEndian,
                5,
                1.0,
                &[0; 20],
                &mut out
            )
            .is_none()
        );
        assert!(
            decode_cell_into(
                BdfEncoding::CrossShort,
                ByteOrder::LittleEndian,
                1,
                0.0,
                &[0; 4],
                &mut out
            )
            .is_none()
        );
        assert!(
            decode_cell_into(
                BdfEncoding::CrossInt,
                ByteOrder::LittleEndian,
                1,
                f64::NAN,
                &[0; 8],
                &mut out
            )
            .is_none()
        );
        assert!(
            decode_cell_into(
                BdfEncoding::CrossFloat,
                ByteOrder::BigEndian,
                1,
                f64::INFINITY,
                &[0; 8],
                &mut out
            )
            .is_none()
        );
        assert_eq!(out, sentinel);
    }

    #[test]
    fn decode_cell_into_handles_auto_3_and_4_products_and_cross_endianness() {
        let mut out = Vec::new();
        // Auto 3 products (4 lanes): [XX, Re(XY), Im(XY), YY] -> [XX, XY, conj(XY), YY].
        let mut auto3 = Vec::new();
        for f in [1.0f32, 2.0, -3.0, 4.0] {
            auto3.extend_from_slice(&f.to_be_bytes());
        }
        // Auto ignores scale (even 0.0 / NaN).
        decode_cell_into(
            BdfEncoding::Auto,
            ByteOrder::BigEndian,
            3,
            0.0,
            &auto3,
            &mut out,
        )
        .unwrap();
        assert_eq!(
            out,
            vec![
                Complex32::new(1.0, 0.0),
                Complex32::new(2.0, -3.0),
                Complex32::new(2.0, 3.0),
                Complex32::new(4.0, 0.0),
            ]
        );

        // Auto 4 products (6 lanes): [XX, Re(XY), Im(XY), Re(YX), Im(YX), YY].
        let mut auto4 = Vec::new();
        for f in [1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0] {
            auto4.extend_from_slice(&f.to_le_bytes());
        }
        decode_cell_into(
            BdfEncoding::Auto,
            ByteOrder::LittleEndian,
            4,
            f64::NAN,
            &auto4,
            &mut out,
        )
        .unwrap();
        assert_eq!(
            out,
            vec![
                Complex32::new(1.0, 0.0),
                Complex32::new(2.0, 3.0),
                Complex32::new(4.0, 5.0),
                Complex32::new(6.0, 0.0),
            ]
        );

        // CrossShort big-endian with scale 2.0.
        let mut cross = Vec::new();
        cross.extend_from_slice(&10i16.to_be_bytes());
        cross.extend_from_slice(&(-6i16).to_be_bytes());
        decode_cell_into(
            BdfEncoding::CrossShort,
            ByteOrder::BigEndian,
            1,
            2.0,
            &cross,
            &mut out,
        )
        .unwrap();
        assert_eq!(out, vec![Complex32::new(5.0, -3.0)]);
    }
}
