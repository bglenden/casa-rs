// SPDX-License-Identifier: LGPL-3.0-or-later
//! Restore image history from FITS HISTORY cards as casacore does.

use std::io::{BufReader, Read};
use std::path::Path;

use casa_core::quanta::Quantity;

use crate::{
    ImageError, StoredGaussianBeam,
    image::{ImageHistoryEntry, ImageHistoryRow},
};

// ImageInfo::getRestoringBeam extracts a double with operator>>. A token
// such as "3.5E-2," or "45.0deg" ends the number before the suffix.
fn history_number(token: &str) -> Option<f64> {
    fn after_signed_digits(text: &str) -> &str {
        text.strip_prefix(['+', '-'])
            .unwrap_or(text)
            .trim_start_matches(|c: char| c.is_ascii_digit())
    }

    let mut rest = after_signed_digits(token);
    if let Some(fraction) = rest.strip_prefix('.') {
        rest = fraction.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    if let Some(exponent) = rest.strip_prefix(['e', 'E']) {
        let unsigned = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        let after = unsigned.trim_start_matches(|c: char| c.is_ascii_digit());
        if after.len() < unsigned.len() {
            rest = after;
        }
    }
    token[..token.len() - rest.len()]
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
}

pub(super) fn restoring_beam_from_history(rows: &[ImageHistoryRow]) -> Option<StoredGaussianBeam> {
    let keys = ["BMAJ", "BMIN", "BPA"];
    let line = rows
        .iter()
        .map(|row| row.entry.message.as_str())
        .find(|line| keys.iter().all(|key| line.contains(key)))?;
    let [Some(major), Some(minor), Some(pa)] = keys.map(|key| {
        let token = line
            .split_whitespace()
            .skip_while(|field| !field.contains(key))
            .nth(1)?;
        history_number(token)
    }) else {
        return None;
    };
    if minor <= 0.0 {
        return None;
    }
    // ImageInfo::getRestoringBeam retains HISTORY widths in degrees.
    StoredGaussianBeam::new(
        Quantity::new(major, "deg").ok()?,
        Quantity::new(minor, "deg").ok()?,
        Quantity::new(pa, "deg").ok()?,
    )
    .ok()
}

pub(crate) fn history_rows(path: &Path) -> Result<Vec<ImageHistoryRow>, ImageError> {
    let cards = read_cards(path)?;
    Ok(history_from_cards(&cards, false))
}

pub(super) fn history_from_cards(
    cards: &[String],
    preserve_casacore_location: bool,
) -> Vec<ImageHistoryRow> {
    let cards = cards.iter().filter_map(|card| {
        if card == "HISTORY" {
            Some(String::new())
        } else {
            card.strip_prefix("HISTORY ")
                .map(|line| line.trim_end().to_string())
        }
    });
    let mut entries = Vec::new();
    let mut group = String::new();
    let mut lines: Vec<String> = Vec::new();
    for line in cards {
        let normalized = line.trim_start();
        let mut words = normalized.split_whitespace();
        let first = words.next().unwrap_or("");
        let second = words.next().unwrap_or("");
        if first.eq_ignore_ascii_case("CASA") && second.eq_ignore_ascii_case("START") {
            append_group(&mut entries, &group, &lines, preserve_casacore_location);
            lines.clear();
            group = words.collect::<String>();
        } else if first.eq_ignore_ascii_case("CASA") && second.eq_ignore_ascii_case("END") {
            append_group(&mut entries, &group, &lines, preserve_casacore_location);
            lines.clear();
            group.clear();
        } else if let Some(continuation) = line.strip_prefix('>') {
            if let Some(previous) = lines.last_mut() {
                previous.push_str(continuation);
            } else {
                lines.push(line);
            }
        } else {
            lines.push(line);
        }
    }
    append_group(&mut entries, &group, &lines, preserve_casacore_location);
    entries
}

const MAX_FITS_HEADER_CARDS: usize = 1_048_576;

/// Reads the primary FITS header card images in file order, including HISTORY cards. An unreadable or
/// malformed header returns an image error.
pub fn read_cards(path: &Path) -> Result<Vec<String>, ImageError> {
    let mut file = BufReader::new(
        std::fs::File::open(path).map_err(|error| ImageError::Io(error.to_string()))?,
    );
    let mut cards = Vec::new();
    loop {
        let mut card = [0; 80];
        file.read_exact(&mut card)
            .map_err(|error| ImageError::Io(error.to_string()))?;
        if cards.is_empty() && !card.starts_with(b"SIMPLE") {
            return Err(ImageError::InvalidMetadata(
                "invalid FITS primary header".into(),
            ));
        }
        if &card[..8] == b"END     " {
            break;
        }
        if cards.len() >= MAX_FITS_HEADER_CARDS {
            return Err(ImageError::InvalidMetadata(
                "FITS primary header exceeds maximum card limit".into(),
            ));
        }
        cards.push(String::from_utf8_lossy(&card).into_owned());
    }
    Ok(cards)
}

fn append_group(
    entries: &mut Vec<ImageHistoryRow>,
    group: &str,
    lines: &[String],
    preserve_casacore_location: bool,
) {
    if group == "LOGTABLE" && lines.len().is_multiple_of(2) {
        for pair in lines.as_chunks::<2>().0 {
            let header = &pair[0];
            let mut fields = header.split_whitespace();
            let date = fields.next().unwrap_or("");
            let priority = fields
                .next()
                .filter(|value| !value.contains('='))
                .unwrap_or("INFO");
            let quoted = |prefix, consume_suffix| {
                header
                    .split_once(prefix)
                    .and_then(|(_, rest)| {
                        if consume_suffix {
                            rest.rsplit_once('\'')
                        } else {
                            rest.split_once('\'')
                        }
                    })
                    .map_or("", |(value, _)| value)
            };
            entries.push(ImageHistoryRow {
                entry: ImageHistoryEntry {
                    time_mjd_seconds: parse_time(date).unwrap_or(-1.0),
                    priority: priority.into(),
                    location: quoted("SRCCODE='", preserve_casacore_location).into(),
                    message: pair[1].clone(),
                },
                object_id: quoted("OBJID='", false).into(),
            });
        }
    } else if group.is_empty() || group == "LOGTABLE" {
        entries.extend(lines.iter().map(|line| {
            ImageHistoryRow::informational(ImageHistoryEntry {
                time_mjd_seconds: -1.0,
                priority: "INFO".into(),
                location: String::new(),
                message: line.clone(),
            })
        }));
    }
}

fn parse_time(value: &str) -> Option<f64> {
    let (date, clock) = value.split_once('T').unwrap_or((value, "00:00:00"));
    let mut date = date.split('-');
    let (year, month, day) = (
        date.next()?.parse().ok()?,
        date.next()?.parse().ok()?,
        date.next()?.parse().ok()?,
    );
    let mut clock = clock.split(':');
    let (hour, minute, second) = (
        clock.next()?.parse().ok()?,
        clock.next()?.parse().ok()?,
        clock.next()?.parse().ok()?,
    );
    if date.next().is_some() || clock.next().is_some() {
        return None;
    }
    casa_core::quanta::time::MvTime::from_ymd_hms_utc(year, month, day, hour, minute, second)
        .map(|time| time.as_mjd_seconds())
}

pub(super) fn read_hdu_cards(fits: &mut fitsio::FitsFile) -> Result<Vec<String>, ImageError> {
    let (mut count, mut more, mut status) = (0, 0, 0);
    // SAFETY: the fitsio file is open on the image HDU and all outputs are live.
    unsafe { fitsio::sys::ffghsp(fits.as_raw(), &mut count, &mut more, &mut status) };
    fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
    let capacity = usize::try_from(count)
        .map_err(|_| ImageError::InvalidMetadata("invalid FITS header card count".into()))?;
    let mut cards = Vec::new();
    cards
        .try_reserve_exact(capacity)
        .map_err(|_| ImageError::InvalidMetadata("FITS header is too large".into()))?;
    for index in 1..=count {
        let mut buffer = [0; 81];
        // SAFETY: CFITSIO writes one card, at most 80 bytes and a terminator.
        unsafe { fitsio::sys::ffgrec(fits.as_raw(), index, buffer.as_mut_ptr(), &mut status) };
        fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
        // SAFETY: a successful ffgrec NUL-terminates its output.
        cards.push(
            unsafe { std::ffi::CStr::from_ptr(buffer.as_ptr()) }
                .to_string_lossy()
                .into_owned(),
        );
    }
    Ok(cards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_number_stops_before_non_exponent_suffixes() {
        assert_eq!(history_number("45.0East"), Some(45.0));
        assert_eq!(history_number("1.5e+deg"), Some(1.5));
        assert_eq!(history_number("3.5E-2,"), Some(0.035));
        assert_eq!(history_number("-0.25deg"), Some(-0.25));
        assert_eq!(history_number("East"), None);
    }

    #[test]
    fn history_from_cards_keeps_trimmed_blank_history_cards_in_logtable() {
        let cards = vec![
            "HISTORY CASA START LOGTABLE".into(),
            "HISTORY 2026-01-02T03:04:05 INFO SRCCODE='src' OBJID='obj'".into(),
            "HISTORY".into(),
            "HISTORY 2026-01-02T03:04:06 WARN SRCCODE='src2' OBJID='obj2'".into(),
            "HISTORY second message".into(),
            "HISTORY CASA END LOGTABLE".into(),
        ];
        let rows = history_from_cards(&cards, false);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].entry.priority, "INFO");
        assert_eq!(rows[0].entry.message, "");
        assert!(rows[0].entry.time_mjd_seconds > 0.0);
        assert_eq!(rows[1].entry.priority, "WARN");
        assert_eq!(rows[1].entry.message, "second message");
    }

    #[test]
    fn read_cards_rejects_non_fits_files_without_scanning_payload() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("not.fits");
        std::fs::write(&path, vec![b'X'; 4096]).unwrap();
        let err = read_cards(&path).unwrap_err();
        assert!(matches!(err, ImageError::InvalidMetadata(_)));
    }

    #[test]
    fn parse_time_rejects_trailing_date_or_clock_segments() {
        assert!(parse_time("2026-01-02T03:04:05").is_some());
        assert!(parse_time("2026-01-02-99T03:04:05").is_none());
        assert!(parse_time("2026-01-02T03:04:05:06").is_none());
    }
}
