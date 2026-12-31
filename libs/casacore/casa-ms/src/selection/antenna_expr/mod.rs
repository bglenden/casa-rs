// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's antenna (baseline) selection expressions, ported from casacore.
//!
//! [`resolve_antenna_selector`] parses the `antenna=` text of an
//! `MSSelection` and resolves it against the ANTENNA table into a
//! [`BaselineSelection`]: for every ordered (`ANTENNA1`, `ANTENNA2`) pair of
//! a MAIN row, whether CASA would select that row. It follows casacore at
//! commit `aaf72eb7` (the casacore of CASA 6.7.6.14): the scanner
//! `ms/MSSel/MSAntennaGram.ll`, the grammar `MSAntennaGram.yy`, the
//! selection logic `MSAntennaParse.cc` and the name lookups
//! `MSAntennaIndex.cc`. Where these have quirks, CASA's behaviour is kept
//! and the quirk is noted below.
//!
//! # Expressions
//!
//! An expression is one or more *terms* separated by `;`. A term is a
//! baseline form applied to antenna lists, a baseline-regex list or a
//! baseline-length list, optionally negated by a leading `!`.
//!
//! | Form | Selects (cross = `ANTENNA1 != ANTENNA2`) | C++ |
//! |---|---|---|
//! | `L` | cross baselines with an antenna of `L` on either side | `MSAntennaGram.yy:193-201`, `MSAntennaParse.cc:123-130,84-89` |
//! | `L1&L2` | cross baselines with one side in `L1` and the other in `L2`, in either order | `.yy:168-178`, `.cc:157-176` |
//! | `L&` | cross baselines between antennas of `L` | `.yy:179-192` |
//! | `L1&&L2` | as `L1&L2`, also the autocorrelations of antennas in both lists | `.yy:202-212` |
//! | `L&&` | as `L&` plus the autocorrelations of `L` | `.yy:213-221` |
//! | `L&&&` | only the autocorrelations of `L` | `.yy:222-230`, `.cc:105-121` |
//! | `/A&B/` (a regex holding `&`) | ordered pairs whose `NAME1&NAME2` the regex matches in full; autocorrelations too | `.ll:83-86`, `.cc:250-277` |
//! | `<x`, `<=x`, `>x`, `>=x`, `a~b` with a length unit | baselines whose ITRF length lies in the interval, autocorrelations (length 0) too | `.yy:453-506`, `.cc:230-248,311-334` |
//! | `!T` | the rows `T` does not select | `.yy:165`, `.cc:91` |
//! | `T1;T2` | left to right: a plain term ORs with what precedes it, a `!` term ANDs | `.cc:92-95` |
//!
//! An antenna list `L` is a comma-separated list of:
//!
//! | Item | Antennas | C++ |
//! |---|---|---|
//! | name, e.g. `ea01` | rows whose NAME equals it; if none, rows whose STATION equals it | `.yy:293-306`, `MSAntennaIndex.cc:126-158` |
//! | integer, e.g. `5` | the first row whose NAME (else STATION) is that text, else antenna ID 5 | `.yy:336-357` |
//! | range `3~7` | each integer as above, its name written in plain decimal | `.yy:358-380` |
//! | pattern, quoted (`"ea0*"`, `'ea{01,02}'`) or bare (`ea0*`, `ea0[1-3]`) | rows whose NAME, else STATION, matches in full; a leading `^` negates | `.ll:46-63,111-116`, `MSAntennaIndex.cc:82-122`, `Regex::fromPattern` |
//! | regex `/ea0[1-3]/`, negated `^/.../` | as a pattern, the text an ECMAScript regex | `.ll:49,77-87` |
//! | `\text` | the name `text`, which may then hold any non-blank characters | `.ll:59,104-109` |
//! | `A@S`, `(A1,A2)@S`, `A@(S1,S2)`, `@S` | antennas of `A` standing at a station of `S` (exact STATION, pattern or regex) | `.yy:249-289,416-438` |
//!
//! Every name, pattern, station or ID that matches nothing is an error,
//! raised once the whole expression has been read (`reportError`,
//! `MSSelection.cc:858-864`), as are scanner and syntax errors, units that
//! are not lengths and regexes that do not compile. The empty string is no
//! constraint (`MSSelection.cc:590`); text of only blanks is a syntax error.
//!
//! # CASA quirks this port keeps
//!
//! - A purely numeric item is a NAME first: with an antenna named `"3"`,
//!   `3` selects that antenna, not ID 3; only its first such row is kept
//!   (`.yy:352-355`). A range looks up `std::ostringstream` decimal names,
//!   so `01~02` looks up `"1"` and `"2"` while a lone `01` looks up `"01"`.
//! - Integers are read with `atoi`: `4294967296` is antenna 0 (glibc keeps
//!   the low 32 bits). A range `a~b` whose length `b - a + 1` is below zero
//!   or overflows `Int` (`0~2147483647`) is an error, as the C++ `Vector`
//!   allocation fails; a range reaching past the last antenna selects the
//!   antennas that exist without complaint.
//! - `!T` also selects every autocorrelation `T` excludes: `!ea01` selects
//!   ea01's own autocorrelation, since `T` masks autocorrelations before
//!   the negation (`.cc:84-91`).
//! - `;` is not commutative: `ea01;!ea02` is (ea01 baselines) AND NOT
//!   (ea02 baselines), but `!ea02;ea01` is (NOT ea02 baselines) OR (ea01
//!   baselines).
//! - A leading `^` inside a regex or pattern is negation, not an anchor:
//!   `/^ea0[12]/` selects every antenna but ea01 and ea02.
//! - Patterns and regexes fall back to STATION per antenna; exact names fall
//!   back to STATION only when no NAME matches at all.
//! - A baseline regex is matched against the ordered string
//!   `NAME(ANTENNA1)&NAME(ANTENNA2)`, so `/ea01&ea02/` selects the rows with
//!   ANTENNA1 = ea01 and ANTENNA2 = ea02 but not the reverse; one that
//!   matches nothing selects nothing silently (`.cc:299-308`).
//! - Length forms: `<x` and `>x` move the bound by 1e-9 m; a range of plain
//!   integers with a unit (`100~200m`) is an antenna-ID range followed by a
//!   stray unit, hence a syntax error: write `100m~200m` or `100.~200.m`.
//! - Concatenated quotes keep their inner quotes (`"ea"'01'` is the
//!   pattern `ea"'01`, `.ll:69-75`).
//!
//! # Not ported
//!
//! - ECMAScript backreferences, lookahead and `\u` escapes in regexes are
//!   refused: the `regex` crate has none of them.
//! - ANTENNA `POSITION` is read as ITRF, as everywhere in casa-ms; CASA
//!   converts other reference frames with `MPosition::Convert`.
//! - Messages follow CASA's wording but not its character positions
//!   exactly.

mod grammar;
mod index;
mod lexer;
pub(in crate::selection) mod regex;
mod units;

#[cfg(test)]
mod tests;

use crate::error::{MsError, MsResult};
use crate::ms::MeasurementSet;

use self::grammar::{Abort, Report};
use self::index::AntennaIndex;

/// One ANTENNA table row as antenna selection reads it. In a slice of these,
/// row `i` is antenna ID `i`.
///
/// Cf. the NAME, STATION and POSITION columns `MSAntennaIndex` and
/// `MSAntennaParse::getBaselineLengths` read. `FLAG_ROW` plays no part:
/// casacore's checks of it are commented out (`MSAntennaIndex.cc:117`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AntennaRow<'a> {
    /// The NAME column, compared exactly (no trimming, case-sensitive).
    pub name: &'a str,
    /// The STATION column, compared exactly.
    pub station: &'a str,
    /// The stored POSITION components, ordinarily geocentric ITRF metres.
    /// CASA's baseline-length selectors use the table's values directly.
    pub position_m: [f64; 3],
}

/// An owned casacore antenna row for selection in its own table's
/// numbering. Position values retain the table's stored representation.
pub struct StoredAntennaRow {
    name: String,
    station: String,
    position: [f64; 3],
}

impl StoredAntennaRow {
    /// The metadata view used by CASA's antenna selector.
    #[must_use]
    pub fn selection_row(&self) -> AntennaRow<'_> {
        AntennaRow {
            name: &self.name,
            station: &self.station,
            position_m: self.position,
        }
    }
}

/// A resolved antenna selection: which ordered (`ANTENNA1`, `ANTENNA2`)
/// pairs of MAIN rows CASA's `MSSelection` would keep.
///
/// It holds a dense `(n + 2) × (n + 2)` table of booleans for `n` antennas.
/// The two extra entries on each side stand for antenna IDs that are not
/// ANTENNA rows: CASA's TaQL compares such an ID with no listed antenna, so
/// the answer for one depends only on whether it equals the other side.
/// An empty expression holds no table and selects everything.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BaselineSelection {
    antenna_count: usize,
    /// Row-major over `0..antenna_count + 2`; `None` when unconstrained.
    pairs: Option<Box<[bool]>>,
}

impl BaselineSelection {
    fn unconstrained(antenna_count: usize) -> Self {
        Self {
            antenna_count,
            pairs: None,
        }
    }

    /// The number of ANTENNA rows the expression was resolved against.
    pub fn antenna_count(&self) -> usize {
        self.antenna_count
    }

    /// Whether the expression was empty, so every row is selected.
    pub fn is_unconstrained(&self) -> bool {
        self.pairs.is_none()
    }

    /// Whether a MAIN row with these `ANTENNA1` and `ANTENNA2` values is
    /// selected. The order matters only for baseline-regex terms.
    ///
    /// IDs at or past [`antenna_count`](Self::antenna_count) are answered as
    /// CASA's row predicate answers them: they match no name, station,
    /// pattern or ID, so for example `!ea01` selects them and `ea01` does
    /// not.
    pub fn holds(&self, antenna1: usize, antenna2: usize) -> bool {
        let Some(pairs) = &self.pairs else {
            return true;
        };
        let count = self.antenna_count;
        let row = antenna1.min(count);
        let column = if antenna2 < count {
            antenna2
        } else if antenna2 == antenna1 {
            count
        } else {
            count + 1
        };
        pairs[row * (count + 2) + column]
    }

    /// The heap bytes this selection owns: its pair table, one byte per
    /// entry, `(n + 2)²` for `n` antennas, or nothing when unconstrained.
    pub fn allocated_bytes(&self) -> usize {
        self.pairs.as_ref().map_or(0, |pairs| size_of_val(&**pairs))
    }
}

/// Resolve CASA antenna selection `text` against `antennas`, the ANTENNA
/// table's rows in row order.
///
/// The empty string is no constraint, as `MSSelection` skips an empty
/// antenna expression. See the [module documentation](self) for the
/// expression forms and how each selects baselines.
///
/// # Errors
///
/// [`MsError::InvalidInput`], worded as CASA's
/// `MSSelectionAntennaParseError`, when the text does not scan or parse,
/// when any name, pattern, regex, station or ID in it matches no antenna,
/// when a length unit is unknown or not a distance, or when a regex does
/// not compile or uses an ECMAScript feature the port lacks.
pub fn resolve_antenna_selector(
    antennas: &[AntennaRow<'_>],
    text: &str,
) -> MsResult<BaselineSelection> {
    resolve_antenna_expression(antennas, text, true)
}

/// Resolve the two antenna lists of an MSSelection expression. A consumer
/// that selects calibration rows by antenna membership can use these lists
/// independently of the visibility-baseline predicate.
///
/// # Errors
/// The same antenna expression and lookup errors as [`resolve_antenna_selector`].
pub fn resolve_antenna_lists(
    antennas: &[AntennaRow<'_>],
    text: &str,
) -> MsResult<(Vec<i32>, Vec<i32>)> {
    use std::collections::BTreeSet;

    let mut first = BTreeSet::new();
    let mut second = BTreeSet::new();
    for clause in antenna_clauses(antennas, text, true)? {
        let signed = |id: usize| {
            if clause.negate {
                -(id as i32)
            } else {
                id as i32
            }
        };
        match clause.term {
            Term::Cross(ids) | Term::AutoOnly(ids) => {
                first.extend(ids.into_iter().map(signed));
                second.extend((0..antennas.len()).map(signed));
            }
            Term::Pair {
                first: left,
                second: right,
                ..
            } => {
                first.extend(left.into_iter().map(signed));
                second.extend(right.into_iter().map(signed));
            }
            // Ordered predicates from baseline patterns and lengths do not
            // publish named antenna indices in CASA's selection lists.
            Term::Ordered(_) => (),
        }
    }
    Ok((first.into_iter().collect(), second.into_iter().collect()))
}

#[derive(Default)]
pub(crate) struct AntennaSelectionIndices {
    pub(crate) first: Vec<i32>,
    pub(crate) second: Vec<i32>,
    pub(crate) baselines: Vec<[i32; 2]>,
}

impl MeasurementSet {
    /// Resolve a CASA baseline/antenna selector expression to its `antenna1` IDs.
    ///
    /// # Errors
    /// Returns an error if the antenna expression is invalid or names unknown antennas.
    pub fn resolve_antenna_ids(&self, text: &str) -> MsResult<Vec<i32>> {
        self.antenna_selection_indices(text)
            .map(|indices| indices.first)
    }

    pub(crate) fn antenna_selection_indices(
        &self,
        text: &str,
    ) -> MsResult<AntennaSelectionIndices> {
        use std::collections::HashSet;

        self.with_antenna_rows(|rows| {
            let mut result = AntennaSelectionIndices::default();
            let mut seen_pairs = HashSet::new();
            let mut first_ids = HashSet::new();
            let mut second_ids = HashSet::new();
            let count = rows.len();
            let mut add = |first: i32, second: i32| {
                let pair = (first.min(second), first.max(second));
                if seen_pairs.insert(pair) {
                    result.baselines.push([first, second]);
                }
            };
            for clause in antenna_clauses(rows, text, true)? {
                let signed = |id: usize| {
                    let value = id as i32;
                    if clause.negate { -value } else { value }
                };
                let (first, second, baseline_type) = match &clause.term {
                    Term::Cross(ids) => (
                        ids.iter().copied().map(signed).collect::<Vec<_>>(),
                        (0..count as i32).collect::<Vec<_>>(),
                        BaselineType::Cross,
                    ),
                    Term::AutoOnly(ids) => (
                        ids.iter().copied().map(signed).collect(),
                        (0..count as i32).collect(),
                        BaselineType::Auto,
                    ),
                    Term::Pair {
                        first,
                        second,
                        autocorrelations,
                    } => (
                        first.iter().copied().map(signed).collect(),
                        second.iter().copied().map(signed).collect(),
                        if *autocorrelations {
                            BaselineType::Both
                        } else {
                            BaselineType::Cross
                        },
                    ),
                    Term::Ordered(pairs) => {
                        for (slot, &present) in pairs.iter().enumerate() {
                            if present {
                                add((slot / count) as i32, (slot % count) as i32);
                            }
                        }
                        continue;
                    }
                };
                result
                    .first
                    .extend(first.iter().copied().filter(|&id| first_ids.insert(id)));
                result
                    .second
                    .extend(second.iter().copied().filter(|&id| second_ids.insert(id)));
                for &left in &first {
                    for &right in &second {
                        let keep = match baseline_type {
                            BaselineType::Cross => left != right,
                            BaselineType::Auto => left == right,
                            BaselineType::Both => true,
                        };
                        if keep {
                            add(left, right);
                        }
                    }
                }
            }
            Ok(result)
        })
    }
}

#[derive(Clone, Copy)]
enum BaselineType {
    Cross,
    Auto,
    Both,
}

/// Standard selectors use numeric IDs and exact names. Resolve names
/// before reporting TaQL or applying edits, including both ends of a pair.
pub(super) fn apply_standard_selector(
    ms: &MeasurementSet,
    mut selection: super::CompiledMsSelection,
    value: &str,
) -> MsResult<super::CompiledMsSelection> {
    use super::syntax::dedup_i32;
    use std::collections::BTreeMap;

    let terms = value
        .split(',')
        .map(str::trim)
        .filter(|term| !term.is_empty());
    let mut matches = BTreeMap::<&str, (bool, Vec<i32>)>::new();
    for term in terms.clone() {
        for name in term.splitn(2, "&&").map(str::trim) {
            if name.parse::<i32>().is_err() {
                matches.entry(name).or_default().0 |= name == term;
            }
        }
    }
    if !matches.is_empty() {
        let antenna = ms.antenna()?;
        for row in 0..antenna.row_count() {
            if let Some((_, ids)) = matches.get_mut(antenna.name(row)?.as_str()) {
                ids.push(row as i32);
            }
        }
        // MSAntennaIndex::matchAntennaName falls back to STATION per
        // token, only if no NAME matched anywhere in the catalogue.
        let mut missing: BTreeMap<_, _> = matches
            .iter_mut()
            .filter(|(_, (_, ids))| ids.is_empty())
            .map(|(&name, (_, ids))| (name, ids))
            .collect();
        if !missing.is_empty() {
            for row in 0..antenna.row_count() {
                if let Some(ids) = missing.get_mut(antenna.station(row)?.as_str()) {
                    ids.push(row as i32);
                }
            }
        }
        if let Some((name, _)) = matches.iter().find(|(_, (_, ids))| ids.is_empty()) {
            return Err(MsError::InvalidInput(format!(
                "Antenna Expression: No match found for token(s) {name:?}"
            )));
        }
    }
    let mut antenna_ids = Vec::new();
    for part in terms {
        if let Some((left, right)) = part.split_once("&&") {
            let names = [left.trim(), right.trim()];
            let ids = names.map(|name| name.parse::<i32>().ok());
            let [a, b] = [0, 1].map(|i| match &ids[i] {
                Some(id) => std::slice::from_ref(id),
                None => matches[names[i]].1.as_slice(),
            });
            selection.add_baseline(a, b);
        } else if let Ok(id) = part.parse::<i32>() {
            antenna_ids.push(id);
        }
    }
    for (_, (standalone, ids)) in matches {
        if standalone {
            antenna_ids.extend(ids);
        }
    }
    if !antenna_ids.is_empty() {
        selection = selection.antenna(&dedup_i32(antenna_ids));
    }
    Ok(selection)
}

fn resolve_antenna_expression(
    antennas: &[AntennaRow<'_>],
    text: &str,
    reject_unmatched: bool,
) -> MsResult<BaselineSelection> {
    if text.is_empty() {
        return Ok(BaselineSelection::unconstrained(antennas.len()));
    }
    let clauses = antenna_clauses(antennas, text, reject_unmatched)?;
    Ok(BaselineSelection {
        antenna_count: antennas.len(),
        pairs: Some(evaluate(&clauses, antennas.len(), false)),
    })
}

fn antenna_clauses(
    antennas: &[AntennaRow<'_>],
    text: &str,
    reject_unmatched: bool,
) -> MsResult<Vec<Clause>> {
    let index = AntennaIndex::new(antennas);
    let parsed = grammar::parse(&index, text)
        .map_err(|(abort, reports)| failure(text, &reports, Some(abort)))?;
    if !parsed.reports.is_empty() {
        let report = failure(text, &parsed.reports, None);
        if reject_unmatched {
            return Err(report);
        }
        tracing::warn!("{report}");
    }
    Ok(parsed.clauses)
}

impl MeasurementSet {
    /// CASA's antenna-1 list includes negative IDs from negated clauses.
    ///
    /// # Errors
    /// Returns an error if the ANTENNA subtable cannot be read or the expression
    /// fails to parse or resolve.
    pub fn signed_antenna1_indices(&self, text: &str) -> MsResult<Vec<i32>> {
        self.with_antenna_rows(|rows| {
            let mut seen = std::collections::BTreeSet::new();
            let mut indices = Vec::new();
            for clause in antenna_clauses(rows, text, true)? {
                let ids = match clause.term {
                    Term::Cross(ids) | Term::AutoOnly(ids) | Term::Pair { first: ids, .. } => ids,
                    Term::Ordered(_) => continue,
                };
                for id in ids {
                    let id = if clause.negate {
                        -(id as i32)
                    } else {
                        id as i32
                    };
                    if seen.insert(id) {
                        indices.push(id);
                    }
                }
            }
            Ok(indices)
        })
    }

    /// Antennas listed by `MSSelection` for reindexing a transformed MS.
    ///
    /// # Errors
    /// Returns an error if the ANTENNA subtable cannot be read or the expression
    /// fails to parse or resolve.
    pub fn transform_antenna_ids(&self, text: &str) -> MsResult<Vec<i32>> {
        self.with_antenna_rows(|rows| {
            let mut ids = std::collections::BTreeSet::new();
            for clause in antenna_clauses(rows, text, true)? {
                match clause.term {
                    // Single-list terms put the whole ANTENNA table in the
                    // second list (MSAntennaParse::selectAntennaIds).
                    Term::Cross(_) | Term::AutoOnly(_) => {
                        return Ok((0..rows.len() as i32).collect());
                    }
                    Term::Pair { first, second, .. } => ids.extend(
                        first
                            .into_iter()
                            .chain(second)
                            .filter(|&id| !clause.negate || id == 0)
                            .map(|id| id as i32),
                    ),
                    Term::Ordered(_) => (),
                }
            }
            Ok(ids.into_iter().collect())
        })
    }

    /// Resolve CASA antenna selection `text` against this MeasurementSet's
    /// ANTENNA table (NAME, STATION and POSITION), as
    /// [`resolve_antenna_selector`] does over rows a caller supplies.
    ///
    /// Reads only the ANTENNA subtable; MAIN is not scanned.
    ///
    /// # Errors
    ///
    /// An unreadable ANTENNA table, or any refusal of
    /// [`resolve_antenna_selector`].
    pub fn resolve_antenna_selector(&self, text: &str) -> MsResult<BaselineSelection> {
        if text.is_empty() {
            return Ok(BaselineSelection::unconstrained(
                self.antenna()?.row_count(),
            ));
        }
        self.with_antenna_rows(|rows| resolve_antenna_selector(rows, text))
    }

    // Agentflagger and the MSCAL baseline UDF retain valid clauses when
    // an antenna token does not match.
    pub(crate) fn resolve_antenna_selector_with_warnings(
        &self,
        text: &str,
    ) -> MsResult<BaselineSelection> {
        self.with_antenna_rows(|rows| resolve_antenna_expression(rows, text, false))
    }

    /// A local calibration agent selects the solution antenna for a single
    /// antenna list. A pair expression uses the resolved first antenna list.
    ///
    /// # Errors
    /// Returns an error if the ANTENNA subtable cannot be read or the expression
    /// fails to parse or resolve.
    pub fn resolve_calibration_agent_antenna_selector(
        &self,
        text: &str,
    ) -> MsResult<BaselineSelection> {
        if text.is_empty() {
            return self.resolve_antenna_selector(text);
        }
        self.with_antenna_rows(|rows| {
            let clauses = antenna_clauses(rows, text, true)?;
            Ok(BaselineSelection {
                antenna_count: rows.len(),
                pairs: Some(evaluate(&clauses, rows.len(), true)),
            })
        })
    }

    /// Resolve the ordered ANTENNA1 IDs of a CASA reference-antenna expression.
    /// CASA's calibrater uses `MSSelection::getAntenna1List`, preserving
    /// priority order and removing negative IDs from negated clauses.
    /// An empty expression specifies no reference antenna.
    ///
    /// # Errors
    /// Returns the same parse or ANTENNA subtable errors as the baseline selector.
    pub fn resolve_reference_antennas(&self, text: &str) -> MsResult<Vec<usize>> {
        self.resolve_antenna1_indices(text, false)
    }

    /// Resolve the ordered antenna indices used by `calibrater.specifycal`.
    ///
    /// # Errors
    /// Returns parse or ANTENNA errors and refuses a negative antenna index.
    /// CASA can pass that index straight to a calibration array and abort.
    pub fn resolve_specified_antennas(&self, text: &str) -> MsResult<Vec<usize>> {
        self.resolve_antenna1_indices(text, true)
    }

    fn resolve_antenna1_indices(&self, text: &str, reject_negative: bool) -> MsResult<Vec<usize>> {
        if text.is_empty() {
            return Ok(Vec::new());
        }
        self.with_antenna_rows(|rows| resolve_antenna1_indices(rows, text, reject_negative))
    }

    fn with_antenna_rows<T>(
        &self,
        resolve: impl FnOnce(&[AntennaRow<'_>]) -> MsResult<T>,
    ) -> MsResult<T> {
        let stored = self.stored_antenna_rows()?;
        let rows: Vec<_> = stored.iter().map(StoredAntennaRow::selection_row).collect();
        resolve(&rows)
    }

    pub(crate) fn stored_antenna_rows(&self) -> MsResult<Vec<StoredAntennaRow>> {
        let antenna = self.antenna()?;
        (0..antenna.row_count())
            .map(|row| {
                Ok(StoredAntennaRow {
                    name: antenna.name(row)?,
                    station: antenna.station(row)?,
                    position: antenna.position(row)?,
                })
            })
            .collect()
    }
}

/// Resolve the ordered, nonnegative first-antenna indices of a CASA
/// reference expression against antenna metadata. An empty expression
/// selects no reference. This takes the same priority order as
/// [`MeasurementSet::resolve_reference_antennas`].
///
/// # Errors
/// When the antenna expression is invalid or a token matches no antenna.
pub fn resolve_reference_antennas(antennas: &[AntennaRow<'_>], text: &str) -> MsResult<Vec<usize>> {
    resolve_antenna1_indices(antennas, text, false)
}

fn resolve_antenna1_indices(
    rows: &[AntennaRow<'_>],
    text: &str,
    reject_negative: bool,
) -> MsResult<Vec<usize>> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen = vec![false; rows.len()];
    let mut antennas = Vec::new();
    for clause in antenna_clauses(rows, text, true)? {
        let ids = match clause.term {
            Term::Cross(ids) | Term::AutoOnly(ids) | Term::Pair { first: ids, .. } => ids,
            Term::Ordered(_) => continue,
        };
        for id in ids {
            if clause.negate && id != 0 {
                if reject_negative {
                    return Err(MsError::InvalidInput(format!(
                        "antenna selector {text:?} produces a negative calibration index for antenna {id}"
                    )));
                }
                continue;
            }
            if !seen[id] {
                seen[id] = true;
                antennas.push(id);
            }
        }
    }
    Ok(antennas)
}

/// One term and whether `!` negates it.
struct Clause {
    term: Term,
    negate: bool,
}

/// The row condition of one term, over existing antenna IDs.
enum Term {
    /// `selectAntennaIds(ids, CrossOnly)`: either side in the list.
    Cross(Vec<usize>),
    /// `selectAntennaIds(first, second, type)`: one side in each list.
    Pair {
        first: Vec<usize>,
        second: Vec<usize>,
        autocorrelations: bool,
    },
    /// `selectAntennaIds(ids, AutoCorrOnly)`.
    AutoOnly(Vec<usize>),
    /// `makeBLNode`: an `n × n` row-major table of selected ordered pairs.
    Ordered(Vec<bool>),
}

/// Evaluate the terms over every (`ANTENNA1`, `ANTENNA2`) slot, as
/// `MSAntennaParse::setTEN` (`MSAntennaParse.cc:80-98`) combines them.
fn evaluate(clauses: &[Clause], count: usize, solution_antenna: bool) -> Box<[bool]> {
    let side = count + 2;
    let mut selected = vec![false; side * side].into_boxed_slice();
    for (position, clause) in clauses.iter().enumerate() {
        let condition = condition(&clause.term, count, solution_antenna);
        for antenna1 in 0..side {
            for antenna2 in 0..side {
                let value = condition(antenna1, antenna2) != clause.negate;
                let cell = &mut selected[antenna1 * side + antenna2];
                *cell = if position == 0 {
                    value
                } else if clause.negate {
                    *cell && value
                } else {
                    *cell || value
                };
            }
        }
    }
    selected
}

/// The row condition of `term` over slots `0..count + 2`; slots from
/// `count` on are IDs no list contains.
fn condition(
    term: &Term,
    count: usize,
    solution_antenna: bool,
) -> Box<dyn Fn(usize, usize) -> bool + '_> {
    let side = count + 2;
    let mask = move |ids: &[usize]| {
        let mut members = vec![false; side];
        for &id in ids {
            members[id] = true;
        }
        members
    };
    match term {
        Term::Cross(ids) => {
            let members = mask(ids);
            Box::new(move |a1, a2| {
                if solution_antenna {
                    members[a1]
                } else {
                    a1 != a2 && (members[a1] || members[a2])
                }
            })
        }
        Term::Pair {
            first,
            second,
            autocorrelations,
        } => {
            let (first, second) = (mask(first), mask(second));
            let autocorrelations = *autocorrelations;
            Box::new(move |a1, a2| {
                if solution_antenna {
                    first[a1]
                } else {
                    (autocorrelations || a1 != a2)
                        && ((first[a1] && second[a2]) || (second[a1] && first[a2]))
                }
            })
        }
        Term::AutoOnly(ids) => {
            let members = mask(ids);
            Box::new(move |a1, a2| a1 == a2 && members[a1])
        }
        Term::Ordered(table) => {
            Box::new(move |a1, a2| a1 < count && a2 < count && table[a1 * count + a2])
        }
    }
}

/// The `MsError` for a refused expression. "No match" reports win over the
/// error that stopped the parse, as `MSSelection::toTableExprNode` runs
/// the error handler before rethrowing (`MSSelection.cc:759-765`); their
/// text is `MSSelectionErrorHandler::constructMessage`
/// (`MSSelectionErrorHandler.cc:63-77`).
fn failure(text: &str, reports: &[Report], abort: Option<Abort>) -> MsError {
    let message = match (reports.first(), abort) {
        (Some(first), _) => {
            let mut message = first.message.clone();
            for report in reports {
                message.push_str(&report.token);
                message.push(' ');
            }
            message.trim_end().to_string()
        }
        (None, Some(Abort(message))) => message,
        (None, None) => String::from("Antenna Expression: no selection"),
    };
    MsError::InvalidInput(format!("antenna selection {text:?}: {message}"))
}
