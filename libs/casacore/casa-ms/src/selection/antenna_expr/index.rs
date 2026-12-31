// SPDX-License-Identifier: LGPL-3.0-or-later
//! Name, station and pattern lookups over ANTENNA rows: a port of
//! `ms/MSSel/MSAntennaIndex.cc` and the numeric-name rules of the
//! `antidrange` actions (`MSAntennaGram.yy:336-380`).

use super::AntennaRow;
use super::regex::FullMatch;

/// The ANTENNA rows an expression resolves against; row `i` is antenna ID `i`.
pub(super) struct AntennaIndex<'r, 'a> {
    rows: &'r [AntennaRow<'a>],
}

impl<'r, 'a> AntennaIndex<'r, 'a> {
    pub(super) fn new(rows: &'r [AntennaRow<'a>]) -> Self {
        Self { rows }
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn rows(&self) -> &'r [AntennaRow<'a>] {
        self.rows
    }

    /// `matchAntennaName(const String&)` (`MSAntennaIndex.cc:126-158`): the
    /// rows whose NAME equals `name`; only when none does, the rows whose
    /// STATION equals it.
    pub(super) fn match_antenna_name(&self, name: &str) -> Vec<usize> {
        let by_name = self.rows_where(|row| row.name == name);
        if by_name.is_empty() {
            self.match_station_name(name)
        } else {
            by_name
        }
    }

    /// The first row [`match_antenna_name`](Self::match_antenna_name) finds,
    /// without collecting the rest: what the `antidrange` actions keep
    /// (`tmp[0]`, `MSAntennaGram.yy:354,375`).
    pub(super) fn first_antenna_name(&self, name: &str) -> Option<usize> {
        self.rows
            .iter()
            .position(|row| row.name == name)
            .or_else(|| self.rows.iter().position(|row| row.station == name))
    }

    /// `matchStationName(const String&)` (`MSAntennaIndex.cc:231-263`).
    pub(super) fn match_station_name(&self, station: &str) -> Vec<usize> {
        self.rows_where(|row| row.station == station)
    }

    /// `matchAntennaRegexOrPattern` (`MSAntennaIndex.cc:82-122`): a leading
    /// `^` negates; an antenna matches when its NAME matches, or else its
    /// STATION does. Unlike [`match_antenna_name`](Self::match_antenna_name)
    /// the station fallback is per row.
    pub(super) fn match_antenna_regex_or_pattern(
        &self,
        negated: bool,
        text: &str,
        is_regex: bool,
    ) -> Result<Vec<usize>, String> {
        let matcher = compile(text, is_regex)?;
        Ok(self.rows_where(|row| {
            (matcher.matches(row.name) || matcher.matches(row.station)) != negated
        }))
    }

    /// `matchStationRegexOrPattern` (`MSAntennaIndex.cc:187-227`): as the
    /// antenna form over STATION alone.
    pub(super) fn match_station_regex_or_pattern(
        &self,
        negated: bool,
        text: &str,
        is_regex: bool,
    ) -> Result<Vec<usize>, String> {
        let matcher = compile(text, is_regex)?;
        Ok(self.rows_where(|row| matcher.matches(row.station) != negated))
    }

    /// The antennas of the integer range `start~end`, as the
    /// `INT DASH INT` action builds them (`MSAntennaGram.yy:358-380`): each
    /// integer `i` names the first antenna whose NAME (else STATION) is
    /// `i` written in decimal, and otherwise is antenna ID `i`. Only IDs of
    /// existing antennas are returned, the ones `matchId` would keep.
    ///
    /// The C++ enumerates the whole range; this visits the existing IDs and
    /// the decimal names instead, so the work and memory do not grow with
    /// the range width (`0~2147483646` costs what `0~1` does).
    pub(super) fn integer_range(&self, start: i32, end: i32) -> Vec<usize> {
        let start_i64 = i64::from(start);
        let end_i64 = i64::from(end);
        let existing_start = usize::try_from(start_i64.max(0))
            .unwrap_or(usize::MAX)
            .min(self.rows.len());
        let existing_end = if end_i64 < 0 {
            0
        } else {
            usize::try_from(end_i64 + 1)
                .unwrap_or(usize::MAX)
                .min(self.rows.len())
        }
        .max(existing_start);
        let existing = existing_start..existing_end;

        // Integers outside the existing IDs reach an antenna only by name.
        // Sort and deduplicate by integer value so the emitted order matches
        // casacore's ascending `for (i = start; i <= end; ++i)` loop.
        let mut named: Vec<(i64, usize)> = Vec::new();
        for row in self.rows {
            for text in [row.name, row.station] {
                let Some(value) = canonical_integer(text) else {
                    continue;
                };
                let existing_id = usize::try_from(value).is_ok_and(|id| existing.contains(&id));
                if (start_i64..=end_i64).contains(&value)
                    && !existing_id
                    && let Some(first) = self.first_antenna_name(text)
                {
                    named.push((value, first));
                }
            }
        }
        named.sort_unstable_by_key(|&(value, _)| value);
        named.dedup_by_key(|entry| entry.0);

        let split = named.partition_point(|&(value, _)| value < existing_start as i64);
        let mut ids = Vec::with_capacity(named.len() + existing.len());
        ids.extend(named[..split].iter().map(|&(_, id)| id));
        for id in existing {
            let mut digits = DecimalBuffer::default();
            let decimal = digits.format(i64::try_from(id).unwrap_or(i64::MAX));
            ids.push(self.first_antenna_name(decimal).unwrap_or(id));
        }
        ids.extend(named[split..].iter().map(|&(_, id)| id));
        ids
    }

    fn rows_where(&self, predicate: impl Fn(&AntennaRow<'a>) -> bool) -> Vec<usize> {
        self.rows
            .iter()
            .enumerate()
            .filter(|(_, row)| predicate(row))
            .map(|(id, _)| id)
            .collect()
    }
}

fn compile(text: &str, is_regex: bool) -> Result<FullMatch, String> {
    if is_regex {
        FullMatch::compile(text)
    } else {
        FullMatch::compile_pattern(text)
    }
}

/// The integer `text` writes as `ostringstream << Int` would (no sign
/// other than `-`, no leading zeros), if it is one.
fn canonical_integer(text: &str) -> Option<i64> {
    let value = text.parse::<i64>().ok()?;
    let mut digits = DecimalBuffer::default();
    (digits.format(value) == text).then_some(value)
}

/// A stack buffer for writing an integer in decimal without allocating.
#[derive(Default)]
struct DecimalBuffer {
    bytes: [u8; 20],
}

impl DecimalBuffer {
    fn format(&mut self, value: i64) -> &str {
        let mut magnitude = value.unsigned_abs();
        let mut start = self.bytes.len();
        loop {
            start -= 1;
            self.bytes[start] = b'0' + (magnitude % 10) as u8;
            magnitude /= 10;
            if magnitude == 0 {
                break;
            }
        }
        if value < 0 {
            start -= 1;
            self.bytes[start] = b'-';
        }
        std::str::from_utf8(&self.bytes[start..]).unwrap_or_default()
    }
}

/// glibc's `atoi` on a run of decimal digits: `(int) strtol(text)`, where
/// `strtol` saturates at `LONG_MAX` (64-bit) and the conversion to `int`
/// keeps the low 32 bits. `4294967296` is therefore `0`, as in CASA.
pub(super) fn c_atoi(digits: &str) -> i32 {
    let value = digits.parse::<i64>().unwrap_or(i64::MAX);
    value as i32
}

/// glibc's `atof` on a `{FLOAT}` lexeme: `strtod` reads the longest valid
/// prefix, and a Fortran-style `D` exponent is not part of one, so `1d3`
/// is `1`.
pub(super) fn c_atof(lexeme: &str) -> f64 {
    let mantissa = lexeme
        .find(['D', 'd'])
        .map_or(lexeme, |exponent| &lexeme[..exponent]);
    mantissa.parse::<f64>().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::selection::antenna_expr::resolve_reference_antennas;

    fn ant(name: &'static str, station: &'static str) -> AntennaRow<'static> {
        AntennaRow {
            name,
            station,
            position_m: [0.0; 3],
        }
    }

    #[test]
    fn integer_range_emits_named_antennas_in_ascending_numeric_order_without_duplicates() {
        let rows = [
            ant("12", "S0"),
            ant("10", "10"),
            ant("11", "S2"),
            ant("10", "S3"),
        ];
        let index = AntennaIndex::new(&rows);
        assert_eq!(index.integer_range(10, 12), vec![1, 2, 0]);
        assert_eq!(
            resolve_reference_antennas(&rows, "10~12").unwrap(),
            vec![1, 2, 0]
        );
    }

    #[test]
    fn integer_range_orders_negative_named_antennas_before_existing_ids() {
        let rows = [ant("ea01", "S0"), ant("-1", "S1"), ant("10", "S2")];
        let index = AntennaIndex::new(&rows);
        assert_eq!(index.integer_range(-2, 10), vec![1, 0, 1, 2, 2]);
        assert_eq!(
            resolve_reference_antennas(&rows, "4294967295~10").unwrap(),
            vec![1, 0, 2]
        );
    }
}
