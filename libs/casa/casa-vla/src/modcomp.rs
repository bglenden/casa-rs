// SPDX-License-Identifier: LGPL-3.0-or-later
//! ModComp numeric decoding used by legacy VLA archive records.

/// Decode a 16-bit signed integer stored in ModComp canonical order.
pub fn decode_i16(bytes: &[u8]) -> Result<i16, String> {
    let bytes = exact(bytes, 2, "i16")?;
    Ok(i16::from_be_bytes([bytes[0], bytes[1]]))
}

/// Decode a 16-bit unsigned integer stored in ModComp canonical order.
pub fn decode_u16(bytes: &[u8]) -> Result<u16, String> {
    let bytes = exact(bytes, 2, "u16")?;
    Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
}

/// Decode a 32-bit signed integer stored in ModComp canonical order.
pub fn decode_i32(bytes: &[u8]) -> Result<i32, String> {
    let bytes = exact(bytes, 4, "i32")?;
    Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/// Decode a 32-bit unsigned integer stored in ModComp canonical order.
pub fn decode_u32(bytes: &[u8]) -> Result<u32, String> {
    let bytes = exact(bytes, 4, "u32")?;
    Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/// Decode a 32-bit ModComp floating-point value into IEEE `f32`.
///
/// Matches casacore `ModcompConversion::toLocal(float*, ...)` bit-for-bit:
/// ModComp stores negative values as full-word two's complement, uses a 9-bit
/// exponent (bias 256) and explicit-leading-bit 22-bit mantissa, truncates
/// subnormals toward zero, overflows exponents `> 384` to `±inf`, and
/// underflows exponents `< 108` to `±0.0`.
pub fn decode_f32(bytes: &[u8]) -> Result<f32, String> {
    let source = exact(bytes, 4, "f32")?;
    let raw = u32::from_be_bytes([source[0], source[1], source[2], source[3]]);
    let sign_bit = raw & 0x8000_0000;
    let mag = if sign_bit != 0 {
        raw.wrapping_neg()
    } else {
        raw
    };

    let mut mantissa = mag & 0x003f_ffff;
    if mantissa == 0 {
        return Ok(f32::from_bits(sign_bit));
    }

    let mut exponent = ((mag >> 22) & 0x1ff) as i32;
    let norm_shift = mantissa.leading_zeros() - 10;
    mantissa <<= norm_shift;
    exponent -= norm_shift as i32;

    if exponent > 384 {
        return Ok(f32::from_bits(sign_bit | 0x7f80_0000));
    }
    if exponent < 108 {
        return Ok(f32::from_bits(sign_bit));
    }
    if exponent > 130 {
        let ieee_exp = (exponent - 130) as u32;
        let frac = (mantissa << 2) & 0x007f_ffff;
        return Ok(f32::from_bits(sign_bit | (ieee_exp << 23) | frac));
    }

    let frac = if exponent == 130 {
        mantissa << 1
    } else {
        mantissa >> (129 - exponent)
    };
    Ok(f32::from_bits(sign_bit | frac))
}

/// Decode a 64-bit ModComp floating-point value into IEEE `f64`.
///
/// Matches casacore `ModcompConversion::toLocal(double*, ...)` bit-for-bit:
/// every non-zero ModComp 64-bit value (9-bit exponent, 54-bit mantissa) maps
/// to a normal IEEE `f64` (exponent range `713..=1277`), truncating the least
/// significant fractional bit toward zero.
pub fn decode_f64(bytes: &[u8]) -> Result<f64, String> {
    let source = exact(bytes, 8, "f64")?;
    let raw = u64::from_be_bytes([
        source[0], source[1], source[2], source[3], source[4], source[5], source[6], source[7],
    ]);
    let sign_bit = raw & 0x8000_0000_0000_0000;
    let mag = if sign_bit != 0 {
        raw.wrapping_neg()
    } else {
        raw
    };

    let mut mantissa = mag & 0x003f_ffff_ffff_ffff;
    if mantissa == 0 {
        return Ok(f64::from_bits(sign_bit));
    }

    let mut exponent = ((mag >> 54) & 0x1ff) as i32;
    let norm_shift = mantissa.leading_zeros() - 10;
    mantissa <<= norm_shift;
    exponent -= norm_shift as i32;

    let ieee_exp = (exponent + 766) as u64;
    let frac = (mantissa >> 1) & 0x000f_ffff_ffff_ffff;
    Ok(f64::from_bits(sign_bit | (ieee_exp << 52) | frac))
}

fn exact<'a>(bytes: &'a [u8], expected: usize, ty: &str) -> Result<&'a [u8], String> {
    if bytes.len() != expected {
        return Err(format!(
            "expected {expected} bytes for {ty} decode, got {}",
            bytes.len()
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::{decode_f32, decode_f64, decode_i16, decode_i32, decode_u16, decode_u32};

    #[test]
    fn decodes_modcomp_integer_examples() {
        assert_eq!(decode_i16(&[0x7e, 0xa5]).unwrap(), 32_421);
        assert_eq!(decode_i16(&[0xff, 0xef]).unwrap(), -17);
        assert_eq!(decode_u16(&[0xff, 0xef]).unwrap(), 65_519);
        assert_eq!(
            decode_i32(&[0x7e, 0xa5, 0x43, 0x21]).unwrap(),
            2_124_759_841
        );
        assert_eq!(decode_i32(&[0xff, 0xef, 0xab, 0xcd]).unwrap(), -1_070_131);
        assert_eq!(
            decode_u32(&[0xff, 0xef, 0xab, 0xcd]).unwrap(),
            4_293_897_165
        );
    }

    #[test]
    fn decodes_modcomp_float_examples_from_casacore() {
        let mut data = [0_u8; 4];
        data[3] = 0x01;

        for exponent_bits in [0_u16, 1, 63, 129, 130, 256, 300, 384, 511] {
            data[0] = (exponent_bits >> 2) as u8;
            let exponent = if exponent_bits > 256 {
                2_f64.powi((exponent_bits - 256) as i32)
            } else {
                1.0 / 2_f64.powi((256 - exponent_bits) as i32)
            };

            for mantissa in [0_u8, 1, 17, 31, 47, 62] {
                data[1] = ((exponent_bits & 0x0003) as u8) << 6 | mantissa;
                let expected =
                    (exponent * (f64::from(mantissa) / 64.0 + 1.0 / (256.0 * 256.0 * 64.0))) as f32;
                let result = decode_f32(&data).unwrap();
                if expected.is_infinite() {
                    assert_eq!(
                        result, expected,
                        "float mismatch for exponent={exponent_bits} mantissa={mantissa}: expected {expected:e}, got {result:e}"
                    );
                } else {
                    assert!(
                        (result - expected).abs() <= f32::from_bits(1),
                        "float mismatch for exponent={exponent_bits} mantissa={mantissa}: expected {expected:e}, got {result:e}"
                    );
                }

                let mut neg = data;
                neg[0] = !neg[0];
                neg[1] = !neg[1];
                neg[2] = !neg[2];
                neg[3] = !neg[3];
                neg[3] = neg[3].wrapping_add(1);
                let neg_result = decode_f32(&neg).unwrap();
                if expected.is_infinite() {
                    assert_eq!(
                        neg_result, -expected,
                        "negative float mismatch for exponent={exponent_bits} mantissa={mantissa}: expected {:e} got {neg_result:e}",
                        -expected
                    );
                } else {
                    assert!(
                        (neg_result + expected).abs() <= f32::from_bits(1),
                        "negative float mismatch for exponent={exponent_bits} mantissa={mantissa}: expected {:e} got {neg_result:e}",
                        -expected
                    );
                }
            }
        }
    }

    #[test]
    fn decodes_modcomp_float_signed_zero_examples() {
        let mut data = [0_u8; 8];
        for exponent_bits in [0_u16, 1, 255, 256, 511] {
            data[0] = (exponent_bits >> 2) as u8;
            data[4] = data[0] | 0x80;
            data[1] = ((exponent_bits & 0x0003) as u8) << 6;
            data[5] = data[1];

            let plus = decode_f32(&data[..4]).unwrap();
            let minus = decode_f32(&data[4..]).unwrap();
            assert_eq!(plus.to_bits(), 0.0f32.to_bits());
            assert_eq!(minus.to_bits(), (-0.0f32).to_bits());
        }
    }

    #[test]
    fn decodes_modcomp_float_unnormalized_examples_from_casacore() {
        assert_eq!(decode_f32(&[0x40, 0x10, 0x00, 0x00]).unwrap(), 0.25);
        assert_eq!(decode_f32(&[0x40, 0x08, 0x00, 0x00]).unwrap(), 0.125);
        assert_eq!(decode_f32(&[0xbf, 0xf0, 0x00, 0x00]).unwrap(), -0.25);
    }

    #[test]
    fn decodes_modcomp_float_exponent_boundaries_and_carry_cases() {
        let pack = |exp: u32, mantissa: u32| ((exp << 22) | mantissa).to_be_bytes();

        // Exponent 107 underflows to +0.0/-0.0; 108 is smallest IEEE subnormal (2^-149).
        assert_eq!(decode_f32(&pack(107, 0x20_0000)).unwrap().to_bits(), 0);
        assert_eq!(
            decode_f32(&((107_u32 << 22) | 0x20_0000).wrapping_neg().to_be_bytes())
                .unwrap()
                .to_bits(),
            0x8000_0000
        );
        assert_eq!(decode_f32(&pack(108, 0x20_0000)).unwrap().to_bits(), 1);
        assert_eq!(
            decode_f32(&pack(129, 0x20_0000)).unwrap().to_bits(),
            0x0020_0000
        );
        assert_eq!(
            decode_f32(&pack(130, 0x20_0000)).unwrap().to_bits(),
            0x0040_0000
        );
        assert_eq!(
            decode_f32(&pack(131, 0x20_0000)).unwrap().to_bits(),
            0x0080_0000
        );
        assert_eq!(
            decode_f32(&pack(384, 0x3f_ffff)).unwrap().to_bits(),
            0x7f7f_fffc
        );
        assert_eq!(decode_f32(&pack(385, 0x20_0000)).unwrap(), f32::INFINITY);
        assert_eq!(
            decode_f32(&[0x80, 0x00, 0x00, 0x01]).unwrap(),
            f32::NEG_INFINITY
        );
        // 0xffff_ffff negates with carry through all 4 bytes to exp=0, mantissa=1 -> -0.0.
        assert_eq!(
            decode_f32(&[0xff, 0xff, 0xff, 0xff]).unwrap().to_bits(),
            (-0.0_f32).to_bits()
        );
    }

    #[test]
    fn decodes_modcomp_double_examples_from_casacore() {
        let mut data = [0_u8; 8];
        data[7] = 0x02;

        for exponent_bits in [0_u16, 1, 63, 129, 130, 256, 300, 384, 511] {
            data[0] = (exponent_bits >> 2) as u8;
            let exponent = if exponent_bits > 256 {
                2_f64.powi((exponent_bits - 256) as i32)
            } else {
                1.0 / 2_f64.powi((256 - exponent_bits) as i32)
            };

            for mantissa in [0_u8, 1, 17, 31, 47, 62] {
                data[1] = ((exponent_bits & 0x0003) as u8) << 6 | mantissa;
                let expected = exponent
                    * (f64::from(mantissa) / 64.0 + 1.0 / 65_536.0 / 65_536.0 / 65_536.0 / 32.0);
                let result = decode_f64(&data).unwrap();
                assert_eq!(
                    result, expected,
                    "double mismatch for exponent={exponent_bits} mantissa={mantissa}"
                );

                let mut neg = data;
                for byte in &mut neg {
                    *byte = !*byte;
                }
                neg[7] = neg[7].wrapping_add(1);
                let neg_result = decode_f64(&neg).unwrap();
                assert_eq!(
                    neg_result, -expected,
                    "negative double mismatch for exponent={exponent_bits} mantissa={mantissa}"
                );
            }
        }
    }

    #[test]
    fn decodes_modcomp_double_unnormalized_examples_from_casacore() {
        assert_eq!(
            decode_f64(&[0x40, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]).unwrap(),
            0.25
        );
        assert_eq!(
            decode_f64(&[0x40, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]).unwrap(),
            0.125
        );
        assert_eq!(
            decode_f64(&[0xbf, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]).unwrap(),
            -0.25
        );
        // Smallest non-zero ModComp double: exp=0, mantissa=1 -> 2^-310 (normal IEEE f64).
        assert_eq!(
            decode_f64(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]).unwrap(),
            2_f64.powi(-310)
        );
        assert_eq!(
            decode_f64(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).unwrap(),
            -2_f64.powi(-310)
        );
    }

    #[test]
    fn decodes_modcomp_double_signed_zero_examples() {
        let mut data = [0_u8; 16];
        for exponent_bits in [0_u16, 1, 255, 256, 511] {
            data[0] = (exponent_bits >> 2) as u8;
            data[8] = data[0] | 0x80;
            data[1] = ((exponent_bits & 0x0003) as u8) << 6;
            data[9] = data[1];

            let plus = decode_f64(&data[..8]).unwrap();
            let minus = decode_f64(&data[8..]).unwrap();
            assert_eq!(plus.to_bits(), 0.0f64.to_bits());
            assert_eq!(minus.to_bits(), (-0.0f64).to_bits());
        }
    }

    #[test]
    fn rejects_wrong_slice_lengths_for_all_decoders() {
        assert!(decode_i16(&[0]).is_err());
        assert!(decode_u16(&[0, 1, 2]).is_err());
        assert!(decode_i32(&[0; 3]).is_err());
        assert!(decode_u32(&[0; 5]).is_err());
        assert!(decode_f32(&[0; 2]).is_err());
        assert!(decode_f64(&[0; 7]).is_err());
    }
}
