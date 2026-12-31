// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::CStr;

use casa_core::ScalarValue;
use fitsio::sys;

use super::{Reader, Result, fits_status};

pub(super) struct Card {
    pub name: String,
    pub scalar: Option<ScalarValue>,
    pub exact_int: Option<i64>,
    pub comment: String,
}

impl Card {
    pub fn is_column(&self) -> bool {
        !matches!(
            self.name.as_str(),
            "COMMENT"
                | "DATAMAX"
                | "DATAMIN"
                | "EXTLEVEL"
                | "EXTNAME"
                | "EXTVER"
                | "HISTORY"
                | "REFERENC"
        )
    }
}

pub(super) struct Header(Vec<Card>);

impl Header {
    pub fn read(fits: &mut Reader) -> Result<Self> {
        Self::visit(fits, false, |_, _| {})
    }

    pub fn visit_listing(
        fits: &mut Reader,
        visit: impl FnMut(&str, Option<&Card>),
    ) -> Result<Self> {
        Self::visit(fits, true, visit)
    }

    fn visit(
        fits: &mut Reader,
        listing: bool,
        mut visit: impl FnMut(&str, Option<&Card>),
    ) -> Result<Self> {
        let (mut count, mut more, mut status) = (0, 0, 0);
        // SAFETY: live selected HDU, with valid output pointers.
        unsafe { sys::ffghsp(fits.ptr, &mut count, &mut more, &mut status) };
        fits_status(status)?;
        let count_usize = usize::try_from(count).unwrap_or(0);
        let mut cards = Vec::with_capacity(count_usize);
        for index in 1..=count {
            let mut buf = [0; 81];
            // SAFETY: CFITSIO writes at most 80 bytes and a terminator.
            unsafe { sys::ffgrec(fits.ptr, index, buf.as_mut_ptr(), &mut status) };
            fits_status(status)?;
            // SAFETY: ffgrec NUL-terminates a successfully read card.
            let raw_bytes = unsafe { CStr::from_ptr(buf.as_ptr()) }.to_bytes();
            let raw = String::from_utf8_lossy(raw_bytes);
            let card = parse_card_bytes(raw_bytes, listing);
            visit(&raw, card.as_ref());
            if let Some(card) = card {
                cards.push(card);
            }
        }
        Ok(Self(cards))
    }

    pub fn keywords(&self) -> impl Iterator<Item = &Card> {
        self.0.iter().filter(|card| !structural_keyword(&card.name))
    }

    pub fn text(&self, name: &str) -> Option<&str> {
        match self.value(name) {
            Some(ScalarValue::String(value)) => Some(value),
            _ => None,
        }
    }

    pub fn int64(&self, name: &str) -> Option<i64> {
        self.0.iter().find(|card| card.name == name)?.exact_int
    }

    pub fn number(&self, name: &str) -> Option<f64> {
        match self.value(name) {
            Some(ScalarValue::Int32(value)) => Some(f64::from(*value)),
            Some(ScalarValue::Float32(value)) => Some(f64::from(*value)),
            Some(ScalarValue::Float64(value)) => Some(*value),
            _ => None,
        }
    }

    pub fn value(&self, name: &str) -> Option<&ScalarValue> {
        self.0
            .iter()
            .find(|card| card.name == name)?
            .scalar
            .as_ref()
    }
}

fn structural_keyword(name: &str) -> bool {
    let base = name.trim_end_matches(|ch: char| ch.is_ascii_digit());
    matches!(
        base,
        "BITPIX"
            | "GCOUNT"
            | "NAXIS"
            | "PCOUNT"
            | "TBCOL"
            | "TDIM"
            | "TDISP"
            | "TFIELDS"
            | "THEAP"
            | "TFORM"
            | "TNULL"
            | "TSCAL"
            | "TTYPE"
            | "TUNIT"
            | "TZERO"
            | "XTENSION"
    )
}

fn parse_card_bytes(card: &[u8], listing: bool) -> Option<Card> {
    let name = String::from_utf8_lossy(card.get(..8)?).trim().to_owned();
    if name.is_empty() {
        return None;
    }
    let body_raw = String::from_utf8_lossy(card.get(8..)?.strip_prefix(b"= ")?);
    let body = body_raw.trim_start();
    let (scalar, exact_int, comment) = if let Some(string) = body.strip_prefix('\'') {
        let mut out = String::new();
        let mut chars = string.char_indices().peekable();
        let mut tail = "";
        while let Some((index, ch)) = chars.next() {
            if ch == '\'' {
                if chars.next_if(|(_, ch)| *ch == '\'').is_some() {
                    out.push(ch);
                } else {
                    tail = &string[index + 1..];
                    break;
                }
            } else {
                out.push(ch);
            }
        }
        (
            Some(ScalarValue::String(out.trim_end_matches(' ').to_owned())),
            None,
            tail.split_once('/').map_or("", |(_, comment)| comment),
        )
    } else {
        let (value, comment) = body.split_once('/').unwrap_or((body, ""));
        let trimmed = value.trim();
        (
            numeric_or_bool(trimmed, listing),
            trimmed.parse::<i64>().ok(),
            comment,
        )
    };
    Some(Card {
        name,
        scalar,
        exact_int,
        comment: comment.trim_end().to_owned(),
    })
}

fn numeric_or_bool(value: &str, listing: bool) -> Option<ScalarValue> {
    match value {
        "T" => return Some(ScalarValue::Bool(true)),
        "F" => return Some(ScalarValue::Bool(false)),
        _ => {}
    }
    if let Ok(number) = value.parse::<i32>() {
        return Some(ScalarValue::Int32(number));
    }
    let mantissa = value
        .trim_start_matches(['-', '+'])
        .split(['e', 'E', 'd', 'D'])
        .next()?;
    // FITSReader keeps up to five digits in a Float. If the mantissa
    // starts with a decimal point, zeros before the first digit do not count.
    let (mantissa, float_digits) = if listing {
        (
            mantissa
                .strip_prefix('.')
                .map_or(mantissa, |fraction| fraction.trim_start_matches('0')),
            5,
        )
    } else {
        (mantissa, 7)
    };
    let double = value.contains(['D', 'd'])
        || mantissa.bytes().filter(u8::is_ascii_digit).count() > float_digits;
    let number: f64 = value.replace(['D', 'd'], "E").parse().ok()?;
    if !number.is_finite() {
        return None;
    }
    let as_f32 = number as f32;
    Some(if double || !as_f32.is_finite() {
        ScalarValue::Float64(number)
    } else {
        ScalarValue::Float32(as_f32)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn card_bytes(text: &str) -> Vec<u8> {
        let mut bytes = text.as_bytes().to_vec();
        bytes.resize(80, b' ');
        bytes
    }

    #[test]
    fn rejects_non_finite_and_blank_name_cards_and_promotes_large_floats() {
        for bad in ["NaN", "nan", "inf", "-inf", "infinity", "1E500"] {
            let raw = card_bytes(&format!("TEST    = {bad:>20}"));
            let card = parse_card_bytes(&raw, false).expect("card parsed");
            assert_eq!(card.scalar, None, "expected None scalar for {bad}");
        }
        assert!(parse_card_bytes(&card_bytes("        =                   42"), false).is_none());

        let big = parse_card_bytes(&card_bytes("BIG     =                 1E40"), false)
            .expect("big float card");
        assert_eq!(big.scalar, Some(ScalarValue::Float64(1e40)));

        let exact = parse_card_bytes(&card_bytes("BIGINT  =           5000000000"), false)
            .expect("64-bit integer card");
        assert_eq!(exact.exact_int, Some(5_000_000_000));
    }

    #[test]
    fn non_ascii_keyword_prefix_keeps_column_nine_alignment() {
        let mut raw = vec![b' '; 80];
        raw[0] = b'K';
        raw[1] = 0xFF;
        raw[8..10].copy_from_slice(b"= ");
        raw[10..12].copy_from_slice(b"42");
        let card = parse_card_bytes(&raw, false).expect("aligned card");
        assert_eq!(card.scalar, Some(ScalarValue::Int32(42)));
        assert_eq!(card.exact_int, Some(42));
    }
}
