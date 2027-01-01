// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv2 adapter's opening index: every MAIN row's partition and its
//! cell on that partition's time × baseline grid, built once at opening so
//! that estimates are arithmetic and every read is addressed by cell.
//!
//! Rows are partitioned the way XRADIO's converter does by default
//! (`DATA_DESC_ID` × `OBS_MODE` × `OBSERVATION_ID` × `EPHEMERIS_ID`), plus
//! the feed pair and processor, which MSv4 has no axes for, plus whatever
//! the [`PartitionScheme`] adds. A partition with more than one field or
//! scan at a time is further split by the conflicting key. Within each
//! partition, the grid is the exact times by the unique ordered baselines.
//! A cell two rows claim is refused, naming both rows. A cell no row fills
//! is padding.
//!
//! MAIN's key columns are read [`ROWS_PER_CHUNK`] rows at a time. The survey
//! gathers the axes and detects conflicts before allocating grids. If a
//! partition needs a split, the survey is repeated with the refined keys.
//! The last pass places every row in its cell. A MAIN that fits in one
//! chunk is read once.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::ops::Range;

use casa_observation::{AntennaId, FieldId, ObservationError, OrderedBaseline, ScanEntry, ScanId};
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, Table};

use super::{catalogue, invalid, table_error};
use crate::observation_io::PartitionScheme;

/// The cell of a grid no row fills.
pub(super) const NO_ROW: u32 = u32::MAX;

/// MAIN rows whose key columns are read at once while the index is built:
/// about 15 MiB of columns and row numbers.
pub(super) const ROWS_PER_CHUNK: usize = 1 << 18;

/// Bytes a chunk of key columns ([`KeyColumns`]) holds per row: a row
/// number, a time and eleven integer keys.
pub(super) const CHUNK_ROW_BYTES: usize =
    size_of::<usize>() + size_of::<f64>() + 11 * size_of::<i32>();

/// At most the bytes a node of a B-tree of `entry`-byte entries holds:
/// room for 11 entries, the 12 edges of an internal node, and its header.
const fn node_bytes(entry: usize) -> usize {
    11 * entry + 12 * size_of::<usize>() + 16
}

/// At most the bytes a B-tree holds an entry of `entry` bytes besides its
/// root ([`node_bytes`]): a node but the root holds at least 5 entries.
const fn entry_bytes(entry: usize) -> usize {
    node_bytes(entry).div_ceil(5)
}

/// The step the opening asks its grant for beyond what it needs, so that
/// a growing first pass asks it rarely.
const GRANT_STEP: usize = 1 << 20;

/// What the opening asks to hold ([`Index::build`]'s `grant`): the bytes
/// the index will hold in all, in totals that only grow.
pub(super) type OpeningGrant<'a> = dyn FnMut(usize) -> Result<(), ObservationError> + 'a;

/// Bytes a grid holds a time while its rows are placed ([`Placing`]): the
/// time, its field and its scan.
const PLACING_TIME_BYTES: usize =
    size_of::<f64>() + size_of::<Option<FieldId>>() + size_of::<Option<ScanId>>();

/// One chunk of MAIN's key columns, refilled for every chunk.
#[derive(Default)]
struct KeyColumns {
    /// The chunk's MAIN rows.
    rows: Vec<usize>,
    data_description: Vec<i32>,
    time: Vec<f64>,
    field: Vec<i32>,
    scan_number: Vec<i32>,
    state: Vec<i32>,
    observation: Vec<i32>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    feed1: Vec<i32>,
    feed2: Vec<i32>,
    processor: Vec<i32>,
    /// `ARRAY_ID`, which no partition key holds ([`ArrayIds`]).
    array: Vec<i32>,
}

impl KeyColumns {
    /// Read the key columns of MAIN rows `rows`.
    fn read(&mut self, main: &Table, rows: Range<usize>) -> Result<(), ObservationError> {
        let Self {
            rows: indices,
            data_description,
            time,
            field,
            scan_number,
            state,
            observation,
            antenna1,
            antenna2,
            feed1,
            feed2,
            processor,
            array,
        } = self;
        indices.clear();
        indices.extend(rows);
        let mut destinations = [
            RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(time),
            ),
            RequiredScalarColumnDestination::new(
                "DATA_DESC_ID",
                RequiredScalarColumnValuesMut::Int32(data_description),
            ),
            RequiredScalarColumnDestination::new(
                "FIELD_ID",
                RequiredScalarColumnValuesMut::Int32(field),
            ),
            RequiredScalarColumnDestination::new(
                "SCAN_NUMBER",
                RequiredScalarColumnValuesMut::Int32(scan_number),
            ),
            RequiredScalarColumnDestination::new(
                "STATE_ID",
                RequiredScalarColumnValuesMut::Int32(state),
            ),
            RequiredScalarColumnDestination::new(
                "OBSERVATION_ID",
                RequiredScalarColumnValuesMut::Int32(observation),
            ),
            RequiredScalarColumnDestination::new(
                "ANTENNA1",
                RequiredScalarColumnValuesMut::Int32(antenna1),
            ),
            RequiredScalarColumnDestination::new(
                "ANTENNA2",
                RequiredScalarColumnValuesMut::Int32(antenna2),
            ),
            RequiredScalarColumnDestination::new(
                "FEED1",
                RequiredScalarColumnValuesMut::Int32(feed1),
            ),
            RequiredScalarColumnDestination::new(
                "FEED2",
                RequiredScalarColumnValuesMut::Int32(feed2),
            ),
            RequiredScalarColumnDestination::new(
                "PROCESSOR_ID",
                RequiredScalarColumnValuesMut::Int32(processor),
            ),
            RequiredScalarColumnDestination::new(
                "ARRAY_ID",
                RequiredScalarColumnValuesMut::Int32(array),
            ),
        ];
        main.required_scalar_columns_for_rows_into(indices, &mut destinations)
            .map_err(table_error)?;
        let expected = indices.len();
        for (name, len) in [
            ("TIME", time.len()),
            ("DATA_DESC_ID", data_description.len()),
            ("FIELD_ID", field.len()),
            ("SCAN_NUMBER", scan_number.len()),
            ("STATE_ID", state.len()),
            ("OBSERVATION_ID", observation.len()),
            ("ANTENNA1", antenna1.len()),
            ("ANTENNA2", antenna2.len()),
            ("FEED1", feed1.len()),
            ("FEED2", feed2.len()),
            ("PROCESSOR_ID", processor.len()),
            ("ARRAY_ID", array.len()),
        ] {
            if len != expected {
                return Err(invalid(format!(
                    "MAIN {name} returned {len} values for {expected} requested rows"
                )));
            }
        }
        Ok(())
    }

    /// The baseline of chunk row `i`, MAIN row `row`.
    fn baseline(
        &self,
        i: usize,
        row: usize,
        antenna_count: usize,
    ) -> Result<OrderedBaseline, ObservationError> {
        let antenna = |column: &str, value: i32| {
            let index = usize::try_from(value)
                .map_err(|_| invalid(format!("row {row} has a negative antenna {value}")))?;
            if index >= antenna_count {
                return Err(invalid(format!(
                    "row {row} has {column} {value} outside ANTENNA"
                )));
            }
            u32::try_from(index)
                .map(AntennaId)
                .map_err(|_| invalid(format!("row {row} has {column} {value} exceeding u32")))
        };
        Ok(OrderedBaseline {
            antenna1: antenna("ANTENNA1", self.antenna1[i])?,
            antenna2: antenna("ANTENNA2", self.antenna2[i])?,
        })
    }
}

/// The original partition key of MAIN rows, shared by any adaptive subgrids.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PartitionKey<'a> {
    pub(super) data_description: i32,
    /// Borrow the mode from `STATE` until catalogue entries are admitted.
    pub(super) obs_mode: &'a str,
    pub(super) observation: i32,
    /// The rows' field's `EPHEMERIS_ID`, when the column exists.
    pub(super) ephemeris: Option<i32>,
    pub(super) feeds: [i32; 2],
    /// `FIELD_ID`, when the scheme splits by field.
    pub(super) field: Option<i32>,
    /// `SCAN_NUMBER`, when the scheme splits by scan.
    pub(super) scan: Option<i32>,
    pub(super) processor: i32,
}

impl PartitionKey<'_> {
    /// Adaptive field and scan splits always share a weight probe. With
    /// `unsplit`, also share it across the explicit splits and processors
    /// of the original extent. Both kinds of group are contiguous.
    pub(super) fn same_weight_partition(&self, other: &Self, unsplit: bool) -> bool {
        self.data_description == other.data_description
            && self.obs_mode == other.obs_mode
            && self.observation == other.observation
            && self.ephemeris == other.ephemeris
            && self.feeds == other.feeds
            && (unsplit
                || (self.field, self.scan, self.processor)
                    == (other.field, other.scan, other.processor))
    }
}

/// A row's [`PartitionKey`] with `OBS_MODE` as the mode's rank and the
/// adaptive field and scan keys last. It costs no allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::observation_io) struct RowKey {
    data_description: i32,
    obs_mode: usize,
    observation: i32,
    ephemeris: Option<i32>,
    feeds: [i32; 2],
    field: Option<i32>,
    scan: Option<i32>,
    processor: i32,
    /// Adaptive field and scan keys, after the original key. An unused
    /// component is zero for every row with that original key.
    split: [i32; 2],
}

/// Build the refined [`RowKey`] for one MAIN row's scalar keys.
#[allow(clippy::too_many_arguments)]
fn build_row_key(
    scheme: PartitionScheme,
    splits: &[(RowKey, PartitionScheme)],
    field_ephemeris: &[Option<i32>],
    state_mode: &[usize],
    no_mode: usize,
    data_description: i32,
    state: i32,
    observation: i32,
    field: i32,
    feeds: [i32; 2],
    scan_number: i32,
    processor: i32,
    row: Option<usize>,
) -> Result<(RowKey, FieldId), ObservationError> {
    let ephemeris = usize::try_from(field)
        .ok()
        .and_then(|index| field_ephemeris.get(index))
        .copied()
        .ok_or_else(|| match row {
            Some(row) => invalid(format!("row {row} has FIELD_ID {field} outside FIELD")),
            None => invalid(format!("FIELD_ID {field} outside FIELD")),
        })?;
    let field_id = u32::try_from(field)
        .map(FieldId)
        .map_err(|_| invalid(format!("FIELD_ID {field} exceeds u32")))?;
    let obs_mode = usize::try_from(state)
        .ok()
        .and_then(|index| state_mode.get(index))
        .copied()
        .unwrap_or(no_mode);
    let mut key = RowKey {
        data_description,
        obs_mode,
        observation,
        ephemeris,
        feeds,
        field: scheme.fields.then_some(field),
        scan: scheme.scans.then_some(scan_number),
        processor,
        split: [0; 2],
    };
    if !splits.is_empty()
        && let Ok(index) = splits.binary_search_by_key(&key, |&(k, _)| k)
    {
        let split = splits[index].1;
        key.split = [
            if split.fields { field } else { 0 },
            if split.scans { scan_number } else { 0 },
        ];
    }
    Ok((key, field_id))
}

/// Compact, row-count-independent classifier mapping any physical MAIN row's
/// scalar keys to the [`casa_observation::PartitionId`] assigned by
/// [`Index::build`].
#[derive(Debug, PartialEq)]
pub(in crate::observation_io) struct RowClassifier {
    scheme: PartitionScheme,
    splits: Vec<(RowKey, PartitionScheme)>,
    field_ephemeris: Vec<Option<i32>>,
    state_mode: Vec<usize>,
    no_mode: usize,
    order: Vec<RowKey>,
    partition_runs: usize,
}

impl RowClassifier {
    /// Attach the table's per-field `EPHEMERIS_ID` list (moved from opening).
    pub(super) fn set_field_ephemeris(&mut self, field_ephemeris: Vec<Option<i32>>) {
        self.field_ephemeris = field_ephemeris;
    }

    /// Exact heap bytes retained by this classifier (`O(P + fields + states)`).
    pub(super) fn held_bytes(&self) -> usize {
        self.splits
            .capacity()
            .saturating_mul(size_of::<(RowKey, PartitionScheme)>())
            .saturating_add(
                self.field_ephemeris
                    .capacity()
                    .saturating_mul(size_of::<Option<i32>>()),
            )
            .saturating_add(
                self.state_mode
                    .capacity()
                    .saturating_mul(size_of::<usize>()),
            )
            .saturating_add(self.order.capacity().saturating_mul(size_of::<RowKey>()))
    }

    /// Count of contiguous same-partition runs in physical MAIN row order.
    pub(in crate::observation_io) fn partition_runs(&self) -> usize {
        self.partition_runs
    }

    /// Classify a physical MAIN row's scalar keys into its `PartitionId`,
    /// using a 1-entry cache (`last`) for O(1) contiguous runs.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::observation_io) fn classify(
        &self,
        data_description: i32,
        state: i32,
        observation: i32,
        field: i32,
        feeds: [i32; 2],
        scan_number: i32,
        processor: i32,
        last: &mut Option<(RowKey, casa_observation::PartitionId)>,
    ) -> Result<casa_observation::PartitionId, ObservationError> {
        let (key, _) = build_row_key(
            self.scheme,
            &self.splits,
            &self.field_ephemeris,
            &self.state_mode,
            self.no_mode,
            data_description,
            state,
            observation,
            field,
            feeds,
            scan_number,
            processor,
            None,
        )?;
        if let Some((known, id)) = *last
            && known == key
        {
            return Ok(id);
        }
        let index = self
            .order
            .binary_search(&key)
            .map_err(|_| invalid("MAIN row key missing from opening partition index"))?;
        let id = casa_observation::PartitionId(
            u32::try_from(index).map_err(|_| invalid("partition index exceeds u32"))?,
        );
        *last = Some((key, id));
        Ok(id)
    }
}

/// The subtables' part of every row's key.
struct Keys<'a> {
    scheme: PartitionScheme,
    /// Additional keys by original partition key, in key order.
    splits: Vec<(RowKey, PartitionScheme)>,
    /// Each `FIELD` row's `EPHEMERIS_ID`.
    field_ephemeris: &'a [Option<i32>],
    /// The distinct `OBS_MODE`s and the empty mode, ascending.
    modes: Vec<&'a str>,
    /// Each `STATE` row's mode, by its rank in `modes`.
    state_mode: Vec<usize>,
    /// The empty mode's rank: a row's without a state.
    no_mode: usize,
}

impl<'a> Keys<'a> {
    /// Bytes of the distinct mode pointers and each state's mode rank.
    fn mode_bytes(states: usize) -> usize {
        states
            .saturating_add(1)
            .saturating_mul(size_of::<&str>())
            .saturating_add(states.saturating_mul(size_of::<usize>()))
    }

    fn new(
        scheme: PartitionScheme,
        state_modes: &'a [&'a str],
        field_ephemeris: &'a [Option<i32>],
    ) -> Self {
        let mut modes = Vec::with_capacity(state_modes.len().saturating_add(1));
        modes.extend(state_modes.iter().copied());
        modes.push("");
        modes.sort_unstable();
        modes.dedup();
        let rank = |mode: &str| modes.binary_search(&mode).expect("every mode is collected");
        let state_mode = state_modes.iter().map(|mode| rank(mode)).collect();
        let no_mode = rank("");
        Self {
            scheme,
            splits: Vec::new(),
            field_ephemeris,
            modes,
            state_mode,
            no_mode,
        }
    }

    /// The key and field of chunk row `i`, MAIN row `row`.
    fn of(
        &self,
        columns: &KeyColumns,
        i: usize,
        row: usize,
    ) -> Result<(RowKey, FieldId), ObservationError> {
        build_row_key(
            self.scheme,
            &self.splits,
            self.field_ephemeris,
            &self.state_mode,
            self.no_mode,
            columns.data_description[i],
            columns.state[i],
            columns.observation[i],
            columns.field[i],
            [columns.feed1[i], columns.feed2[i]],
            columns.scan_number[i],
            columns.processor[i],
            Some(row),
        )
    }

    fn partition_key(&self, key: RowKey) -> PartitionKey<'a> {
        PartitionKey {
            data_description: key.data_description,
            obs_mode: self.modes[key.obs_mode],
            observation: key.observation,
            ephemeris: key.ephemeris,
            feeds: key.feeds,
            field: key.field,
            scan: key.scan,
            processor: key.processor,
        }
    }
}

/// What the first pass learns of one partition.
#[derive(Default)]
struct Gathered {
    /// The first (field, scan) at each distinct `TIME`, keyed by its bits.
    times: BTreeMap<u64, [i32; 2]>,
    /// Rows at one time usually follow each other with the same keys.
    last_time: Option<(u64, [i32; 2])>,
    /// Axes with a conflict at any one time of the partition.
    split: PartitionScheme,
    baselines: BTreeSet<OrderedBaseline>,
    /// The `STATE_ID`s of its rows (#937).
    states: BTreeSet<i32>,
    /// The last row's `STATE_ID`: rows of one state usually follow each
    /// other.
    last_state: Option<i32>,
    /// The `ARRAY_ID`s of its rows.
    arrays: ArrayIds,
    rows: usize,
}

/// The `ARRAY_ID`s a partition's rows hold, as far as a consumer that
/// orders by array needs to know them: none yet, one, or several. XRADIO's
/// partition key, which the adapter follows, has no array, so one
/// partition may hold rows of several arrays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ArrayIds {
    #[default]
    None,
    One(i32),
    Several,
}

impl ArrayIds {
    fn observe(&mut self, array: i32) {
        *self = match *self {
            Self::None => Self::One(array),
            Self::One(one) if one == array => Self::One(one),
            _ => Self::Several,
        };
    }

    const fn one(self) -> Option<i32> {
        match self {
            Self::One(array) => Some(array),
            Self::None | Self::Several => None,
        }
    }
}

impl Gathered {
    /// At most the bytes a new partition's sets hold for their roots.
    const ROOTS: usize = node_bytes(size_of::<(u64, [i32; 2])>())
        + node_bytes(size_of::<OrderedBaseline>())
        + node_bytes(size_of::<i32>());

    /// Check the per-time identities even when the rows are interleaved.
    /// Return the charge for a new time.
    fn observe_time(&mut self, time: u64, ids: [i32; 2]) -> usize {
        if self.last_time == Some((time, ids)) {
            return 0;
        }
        self.last_time = Some((time, ids));
        match self.times.entry(time) {
            Entry::Vacant(slot) => {
                slot.insert(ids);
                entry_bytes(size_of::<(u64, [i32; 2])>())
            }
            Entry::Occupied(slot) => {
                self.split.fields |= slot.get()[0] != ids[0];
                self.split.scans |= slot.get()[1] != ids[1];
                0
            }
        }
    }

    /// Cell count of this partition's dense time × baseline grid, refusing
    /// dimensions whose cell array overflows address space.
    fn checked_cell_count(&self) -> Result<usize, ObservationError> {
        checked_grid_cells(self.times.len(), self.baselines.len())
    }

    /// The bytes the partition's grid holds while its rows are placed: a
    /// cell a time and baseline, each time's and baseline's tables, and its
    /// place among the grids and their keys.
    fn grid_bytes(&self) -> usize {
        let (times, baselines) = (self.times.len(), self.baselines.len());
        times
            .saturating_mul(baselines)
            .saturating_mul(size_of::<u32>())
            .saturating_add(times.saturating_mul(PLACING_TIME_BYTES))
            .saturating_add(baselines.saturating_mul(size_of::<OrderedBaseline>()))
            .saturating_add(self.states.len().saturating_mul(size_of::<i32>()))
            .saturating_add(size_of::<Placing>().saturating_add(size_of::<RowKey>()))
    }
}

fn checked_grid_cells(times: usize, baselines: usize) -> Result<usize, ObservationError> {
    times
        .checked_mul(baselines)
        .filter(|&count| {
            count
                .checked_mul(size_of::<u32>())
                .is_some_and(|bytes| bytes <= isize::MAX as usize)
        })
        .ok_or_else(|| {
            invalid(format!(
                "partition grid of {times} times × {baselines} baselines overflows cell addressing"
            ))
        })
}

fn try_vec_elem<T: Clone>(
    len: usize,
    value: T,
    what: &'static str,
) -> Result<Vec<T>, ObservationError> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(len)
        .map_err(|_| ObservationError::OverBudget {
            what,
            required: len.saturating_mul(size_of::<T>()),
            budget: 0,
        })?;
    vec.resize(len, value);
    Ok(vec)
}

/// What the first pass learns of all of MAIN.
#[derive(Default)]
struct Survey {
    partitions: BTreeMap<RowKey, Gathered>,
    /// At most the bytes its sets and maps hold: each tree's root when it
    /// is made, and [`entry_bytes`] an entry.
    bytes: usize,
    /// Each `SCAN_NUMBER`'s `STATE_ID`s.
    scan_states: BTreeMap<i32, BTreeSet<i32>>,
}

impl Survey {
    /// Gather the rows of `columns`, MAIN rows from `first`, asking
    /// `ensure` for `base` and what the survey holds after each row that
    /// added a key: at most one row's keys beyond what was granted are
    /// held before it answers.
    fn gather(
        &mut self,
        keys: &Keys<'_>,
        (columns, first, antenna_count): (&KeyColumns, usize, usize),
        base: usize,
        ensure: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<(), ObservationError> {
        const PARTITION: usize = size_of::<(RowKey, Gathered)>();
        const SCAN: usize = size_of::<(i32, BTreeSet<i32>)>();
        let mut last_scan = None;
        for i in 0..columns.time.len() {
            let row = first + i;
            let time = columns.time[i];
            if !time.is_finite() {
                return Err(invalid(format!("row {row} has non-finite TIME {time}")));
            }
            let (key, _) = keys.of(columns, i, row)?;
            let baseline = columns.baseline(i, row, antenna_count)?;
            let mut added = 0usize;
            let first_partition = self.partitions.is_empty();
            let partition = self.partitions.entry(key).or_insert_with(|| {
                added = added
                    .saturating_add(entry_bytes(PARTITION))
                    .saturating_add(Gathered::ROOTS);
                if first_partition {
                    added = added.saturating_add(node_bytes(PARTITION));
                }
                Gathered::default()
            });
            added = added.saturating_add(
                partition.observe_time(time.to_bits(), [columns.field[i], columns.scan_number[i]]),
            );
            added = added.saturating_add(
                usize::from(partition.baselines.insert(baseline))
                    .saturating_mul(entry_bytes(size_of::<OrderedBaseline>())),
            );
            if partition.last_state != Some(columns.state[i]) {
                added = added.saturating_add(
                    usize::from(partition.states.insert(columns.state[i]))
                        .saturating_mul(entry_bytes(size_of::<i32>())),
                );
                partition.last_state = Some(columns.state[i]);
            }
            partition.arrays.observe(columns.array[i]);
            partition.rows += 1;
            let scan = (columns.scan_number[i], columns.state[i]);
            if last_scan != Some(scan) {
                let first_scan = self.scan_states.is_empty();
                let states = self.scan_states.entry(scan.0).or_insert_with(|| {
                    added = added
                        .saturating_add(entry_bytes(SCAN))
                        .saturating_add(node_bytes(size_of::<i32>()));
                    if first_scan {
                        added = added.saturating_add(node_bytes(SCAN));
                    }
                    BTreeSet::new()
                });
                added = added.saturating_add(
                    usize::from(states.insert(scan.1))
                        .saturating_mul(entry_bytes(size_of::<i32>())),
                );
                last_scan = Some(scan);
            }
            if added > 0 {
                self.bytes = self.bytes.saturating_add(added);
                ensure(base.saturating_add(self.bytes))?;
            }
        }
        Ok(())
    }
}

/// Bound the scans and their tables before building them. Up to 11
/// decimal characters and 16 bytes of string capacity hold each name.
/// Only one scan's borrowed intent set is live at a time.
fn scans_bytes(states_by_number: &BTreeMap<i32, BTreeSet<i32>>, modes: &[&str]) -> usize {
    use casa_core::memory::btree_node_bytes;

    let mut entries = 0usize;
    let mut scratch = 0usize;
    let mut states = 0usize;
    for scan_states in states_by_number.values() {
        let (owned, temporary) =
            catalogue::intent_list_bytes(catalogue::scan_intents(scan_states, modes));
        entries = entries
            .saturating_add(size_of::<ScanEntry>())
            .saturating_add(16)
            .saturating_add(owned);
        scratch = scratch.max(temporary);
        states = states.saturating_add(scan_states.len());
    }
    entries
        .saturating_add(scratch)
        .saturating_add(btree_node_bytes::<i32, ScanId>(states_by_number.len()))
        .saturating_add(btree_node_bytes::<i32, ()>(states))
}

/// One partition's grid while the second pass places its rows.
struct Placing {
    times_s: Vec<f64>,
    baselines: Vec<OrderedBaseline>,
    cells: Vec<u32>,
    field_per_time: Vec<Option<FieldId>>,
    scan_per_time: Vec<Option<ScanId>>,
    rows: usize,
    /// The last row's `TIME` bits and time index.
    last_time: Option<(u64, usize)>,
    /// The partition's `STATE_ID`s, ascending.
    states: Vec<i32>,
    /// Its rows' one `ARRAY_ID`, or `None` for several.
    array: Option<i32>,
}

impl Placing {
    /// The empty grid of a partition the first pass gathered.
    fn new(gathered: Gathered) -> Result<Self, ObservationError> {
        let cell_count = gathered.checked_cell_count()?;
        let mut times_s: Vec<f64> = gathered.times.into_keys().map(f64::from_bits).collect();
        times_s.sort_by(f64::total_cmp);
        let baselines: Vec<OrderedBaseline> = gathered.baselines.into_iter().collect();
        let times = times_s.len();
        Ok(Self {
            cells: try_vec_elem(cell_count, NO_ROW, "MSv2 partition grid cells")?,
            field_per_time: try_vec_elem(times, None, "MSv2 partition field_per_time")?,
            scan_per_time: try_vec_elem(times, None, "MSv2 partition scan_per_time")?,
            times_s,
            baselines,
            rows: gathered.rows,
            last_time: None,
            states: gathered.states.into_iter().collect(),
            array: gathered.arrays.one(),
        })
    }

    /// Place chunk row `i`, MAIN row `row`, of field `field`.
    ///
    /// # Errors
    ///
    /// When its cell already holds a row, its time already holds another
    /// field or scan, or a row changed between survey and placement.
    fn place(
        &mut self,
        columns: &KeyColumns,
        i: usize,
        row: usize,
        field: FieldId,
        antenna_count: usize,
        scans: &BTreeMap<i32, ScanId>,
    ) -> Result<(), ObservationError> {
        let time = columns.time[i];
        let bits = time.to_bits();
        let t = match self.last_time {
            Some((last, t)) if last == bits => t,
            _ => {
                let t = self
                    .times_s
                    .binary_search_by(|stored| stored.total_cmp(&time))
                    .map_err(|_| {
                        invalid(format!(
                            "MAIN row {row} TIME {time} disappeared between survey and placement"
                        ))
                    })?;
                self.last_time = Some((bits, t));
                t
            }
        };
        let baseline = columns.baseline(i, row, antenna_count)?;
        let b = self.baselines.binary_search(&baseline).map_err(|_| {
            invalid(format!(
                "MAIN row {row} baseline {baseline:?} disappeared between survey and placement"
            ))
        })?;
        let cell = &mut self.cells[t * self.baselines.len() + b];
        if *cell != NO_ROW {
            return Err(ObservationError::InvalidStore {
                reason: format!(
                    "rows {} and {row} share a time and ordered baseline after partitioning; \
                     the grid has no axis for repeated acquisitions",
                    *cell
                ),
            });
        }
        *cell = u32::try_from(row)
            .ok()
            .filter(|&r| r != NO_ROW)
            .ok_or_else(|| invalid(format!("MAIN row {row} exceeds 32-bit cell index")))?;
        let scan = *scans.get(&columns.scan_number[i]).ok_or_else(|| {
            invalid(format!(
                "MAIN row {row} SCAN_NUMBER {} missing from opening scan catalogue",
                columns.scan_number[i]
            ))
        })?;
        one_per_time(
            &mut self.field_per_time[t],
            field,
            "two fields at one time of one partition",
        )?;
        one_per_time(
            &mut self.scan_per_time[t],
            scan,
            "two scans at one time of one partition",
        )
    }

    fn finish(self) -> Result<Grid, ObservationError> {
        let field_per_time = self
            .field_per_time
            .into_iter()
            .enumerate()
            .map(|(t, field)| {
                field.ok_or_else(|| {
                    invalid(format!(
                        "partition time index {t} has no placed row after placement"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let scan_per_time = self
            .scan_per_time
            .into_iter()
            .enumerate()
            .map(|(t, scan)| {
                scan.ok_or_else(|| {
                    invalid(format!(
                        "partition time index {t} has no placed scan after placement"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Grid {
            times_s: self.times_s,
            field_per_time,
            scan_per_time,
            baselines: self.baselines,
            cells: self.cells,
            rows: self.rows,
            states: self.states,
            array: self.array,
        })
    }
}

/// The opening index of a MAIN table.
#[derive(Debug, PartialEq)]
pub(super) struct Index<'a> {
    /// Every grid and its original key, in refined key order.
    pub(super) partitions: Vec<(PartitionKey<'a>, Grid)>,
    /// The scans, by ascending `SCAN_NUMBER`.
    pub(super) scans: Vec<ScanEntry>,
    /// The `STATE_ID`s MAIN's rows hold, -1 and those beyond `STATE`
    /// included.
    pub(super) states: BTreeSet<i32>,
    /// Row-to-partition classifier and contiguous partition run count.
    pub(super) classifier: RowClassifier,
    /// Upper bound on bytes retained by this index after build scratch drops.
    pub(super) held_bytes: usize,
}

impl<'a> Index<'a> {
    /// Partition `main`'s rows and place them on their grids, reading the
    /// key columns `rows_per_chunk` rows at a time.
    ///
    /// `state_modes` is each `STATE` row's `OBS_MODE`, `field_ephemeris`
    /// each `FIELD` row's `EPHEMERIS_ID`, and `antenna_count` the `ANTENNA`
    /// subtable row count.
    ///
    /// # Errors
    ///
    /// When `rows_per_chunk` is zero, a row has non-finite `TIME`, a field is
    /// not in `FIELD`, an antenna is negative or outside `ANTENNA`, two rows
    /// share a (time, baseline) cell after partitioning, a grid overflows, or
    /// MAIN has too many rows to number in 32 bits; whatever `grant` returns
    /// when it refuses.
    ///
    /// Before it allocates them, the build asks `grant` for the bytes the
    /// index will hold in all, in totals that only grow: its chunk of key
    /// columns, the survey's sets and maps (in steps, as keys come), any
    /// split keys needed to repeat the survey, then the scans and the grids.
    /// A refusal stops it with nothing more allocated.
    pub(super) fn build(
        main: &Table,
        scheme: PartitionScheme,
        (state_modes, field_ephemeris, antenna_count): (&'a [&'a str], &'a [Option<i32>], usize),
        rows_per_chunk: usize,
        grant: &mut OpeningGrant<'_>,
    ) -> Result<Self, ObservationError> {
        if rows_per_chunk == 0 {
            return Err(invalid("rows_per_chunk must be positive"));
        }
        let rows = main.row_count();
        if rows >= NO_ROW as usize {
            return Err(invalid("more than 2^32 - 1 MAIN rows"));
        }
        let chunks: Vec<Range<usize>> = (0..rows)
            .step_by(rows_per_chunk)
            .map(|start| start..start.saturating_add(rows_per_chunk).min(rows))
            .collect();
        let mode_bytes = Keys::mode_bytes(state_modes.len());
        let key_bytes = rows_per_chunk
            .min(rows)
            .saturating_mul(CHUNK_ROW_BYTES)
            .saturating_add(mode_bytes);
        let mut granted = 0usize;
        let mut ensure = |needed: usize| -> Result<(), ObservationError> {
            if needed > granted {
                let step = needed
                    .max(granted.saturating_add(granted / 2))
                    .max(granted.saturating_add(GRANT_STEP));
                if grant(step).is_err() {
                    grant(needed)?;
                    granted = needed;
                } else {
                    granted = step;
                }
            }
            Ok(())
        };
        ensure(key_bytes)?;
        let mut keys = Keys::new(scheme, state_modes, field_ephemeris);
        let mut columns = KeyColumns::default();
        let mut split_bytes = 0usize;
        let survey = loop {
            let mut survey = Survey::default();
            for chunk in &chunks {
                if keys.splits.is_empty() || chunks.len() > 1 {
                    columns.read(main, chunk.clone())?;
                }
                survey.gather(
                    &keys,
                    (&columns, chunk.start, antenna_count),
                    key_bytes.saturating_add(split_bytes),
                    &mut ensure,
                )?;
            }
            if !keys.splits.is_empty() {
                break survey;
            }
            let splits = survey
                .partitions
                .iter()
                .filter(|(_, partition)| partition.split.fields || partition.split.scans);
            let count = splits.clone().count();
            if count == 0 {
                break survey;
            }
            split_bytes = count.saturating_mul(size_of::<(RowKey, PartitionScheme)>());
            ensure(
                key_bytes
                    .saturating_add(survey.bytes)
                    .saturating_add(split_bytes),
            )?;
            keys.splits = Vec::with_capacity(count);
            keys.splits
                .extend(splits.map(|(&key, partition)| (key, partition.split)));
        };
        for partition in survey.partitions.values() {
            partition.checked_cell_count()?;
        }
        let scans_bytes = scans_bytes(&survey.scan_states, state_modes);
        let grids_bytes = survey
            .partitions
            .values()
            .map(Gathered::grid_bytes)
            .fold(0usize, usize::saturating_add);
        ensure(
            key_bytes
                .saturating_add(split_bytes)
                .saturating_add(survey.bytes)
                .saturating_add(scans_bytes)
                .saturating_add(grids_bytes),
        )?;
        let mut states = BTreeSet::new();
        for &state in survey.scan_states.values().flatten() {
            states.insert(state);
        }
        let (scans, scan_ids) = catalogue::scans(survey.scan_states, state_modes);
        let order: Vec<RowKey> = survey.partitions.keys().copied().collect();
        let mut grids = survey
            .partitions
            .into_values()
            .map(Placing::new)
            .collect::<Result<Vec<_>, _>>()?;
        let mut prev_partition: Option<usize> = None;
        let mut partition_runs = 0usize;
        for chunk in &chunks {
            if chunks.len() > 1 {
                columns.read(main, chunk.clone())?;
            }
            let mut last: Option<(RowKey, usize)> = None;
            for i in 0..columns.time.len() {
                let row = chunk.start + i;
                let (key, field) = keys.of(&columns, i, row)?;
                let partition = match last {
                    Some((known, partition)) if known == key => partition,
                    _ => {
                        let partition = order.binary_search(&key).map_err(|_| {
                            invalid(format!(
                                "MAIN row {row} partition key disappeared between survey and placement"
                            ))
                        })?;
                        last = Some((key, partition));
                        partition
                    }
                };
                if prev_partition != Some(partition) {
                    partition_runs += 1;
                    prev_partition = Some(partition);
                }
                grids[partition].place(&columns, i, row, field, antenna_count, &scan_ids)?;
            }
        }
        let partitions = order
            .iter()
            .copied()
            .zip(grids)
            .map(|(key, grid)| Ok((keys.partition_key(key), grid.finish()?)))
            .collect::<Result<Vec<_>, ObservationError>>()?;
        let classifier = RowClassifier {
            scheme,
            splits: keys.splits,
            field_ephemeris: Vec::new(),
            state_mode: keys.state_mode,
            no_mode: keys.no_mode,
            order,
            partition_runs,
        };
        let held_bytes = grids_bytes
            .saturating_add(scans_bytes)
            .saturating_add(split_bytes)
            .saturating_add(mode_bytes);
        Ok(Self {
            partitions,
            scans,
            states,
            classifier,
            held_bytes,
        })
    }
}

/// One partition's time × baseline grid and the row at each cell.
#[derive(Debug, PartialEq)]
pub(super) struct Grid {
    /// Unique times, ascending (MAIN `TIME`, seconds from MJD 0).
    pub(super) times_s: Vec<f64>,
    pub(super) field_per_time: Vec<FieldId>,
    pub(super) scan_per_time: Vec<ScanId>,
    /// Unique ordered baselines, ascending.
    pub(super) baselines: Vec<OrderedBaseline>,
    /// The MAIN row at cell `t × baselines.len() + b`, or [`NO_ROW`].
    pub(super) cells: Vec<u32>,
    /// Rows placed: cells that are not padding.
    pub(super) rows: usize,
    /// Its rows' `STATE_ID`s, ascending (−1 for rows without a state).
    pub(super) states: Vec<i32>,
    /// Its rows' one `ARRAY_ID`; `None` when they hold several.
    pub(super) array: Option<i32>,
}

impl Grid {
    /// The cells of times `times`.
    pub(super) fn cells(&self, times: Range<usize>) -> &[u32] {
        let per_time = self.baselines.len();
        &self.cells[times.start * per_time..times.end * per_time]
    }

    /// The first of its rows in time order, as CASA's iteration meets them:
    /// the lowest MAIN row of its first time.
    pub(super) fn first_time_row(&self) -> usize {
        self.cells(0..1)
            .iter()
            .copied()
            .filter(|cell| *cell != NO_ROW)
            .min()
            .expect("a partition's first time holds a row") as usize
    }
}

/// Record `value` at a time, which every row of that time must share.
fn one_per_time<T: Copy + PartialEq>(
    slot: &mut Option<T>,
    value: T,
    what: &'static str,
) -> Result<(), ObservationError> {
    if slot.is_some_and(|known| known != value) {
        return Err(ObservationError::Unsupported { what });
    }
    *slot = Some(value);
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs::File;
    use std::path::Path;

    use super::*;
    use crate::MeasurementSet;

    /// The index does not depend on how many rows each chunk reads, with
    /// either partition scheme, including a scan conflict across chunks:
    /// one row, a ragged last chunk, or all of MAIN at once.
    #[test]
    fn the_index_does_not_depend_on_the_chunk_size() {
        let root = tempfile::tempdir().expect("root");
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            File::open(archive).expect("fixture"),
        ))
        .unpack(root.path())
        .expect("unpack");
        let path = root.path().join("ms_trial.ms");
        for conflict in [false, true] {
            if conflict {
                let mut ms = MeasurementSet::open(&path).expect("edit");
                let main = ms.main_table_mut();
                let extra = main.row_count();
                main.add_row(main.row_accessor().row(0).expect("row").clone())
                    .expect("repeat time and baseline");
                main.row_accessor_mut()
                    .set_cell(
                        extra,
                        "SCAN_NUMBER",
                        casa_core::Value::Scalar(casa_core::ScalarValue::Int32(42)),
                    )
                    .expect("second scan");
                ms.save().expect("save");
            }
            let ms = MeasurementSet::open_retained_read(&path).expect("open");
            check_chunk_sizes(&ms, conflict);
        }
    }

    fn check_chunk_sizes(ms: &MeasurementSet, conflict: bool) {
        let states = super::super::metadata::read_states(ms).expect("states");
        let modes: Vec<&str> = states.iter().map(|s| s.obs_mode.as_str()).collect();
        let ephemerides = catalogue::fields_and_uvw(ms, &BTreeMap::new())
            .expect("fields")
            .ephemerides;
        let antenna_count = ms.antenna().expect("antenna").row_count();
        let main = ms.main_table();
        assert!(main.row_count() > 64, "several chunks of 7 and 64");
        for scheme in [
            PartitionScheme::default(),
            PartitionScheme {
                fields: true,
                scans: true,
            },
        ] {
            let build = |rows_per_chunk| {
                Index::build(
                    main,
                    scheme,
                    (&modes, &ephemerides, antenna_count),
                    rows_per_chunk,
                    &mut |_| Ok(()),
                )
                .expect("index")
            };
            let whole = build(usize::MAX);
            assert_eq!(whole.partitions.len(), if conflict { 2 } else { 1 });
            assert!(!whole.scans.is_empty());
            for rows_per_chunk in [1, 7, 64] {
                assert_eq!(
                    build(rows_per_chunk),
                    whole,
                    "{scheme:?}, {rows_per_chunk} rows"
                );
            }
        }
    }

    fn unpack_trial_ms(root: &Path) -> std::path::PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            File::open(archive).expect("fixture"),
        ))
        .unpack(root)
        .expect("unpack");
        root.join("ms_trial.ms")
    }

    #[test]
    fn index_rejects_non_finite_time_oob_antenna_zero_chunk_and_grid_overflow() {
        assert_eq!(
            super::super::Msv2Observation::opening_bytes(usize::MAX),
            usize::MAX
        );
        assert!(checked_grid_cells(usize::MAX, 2).is_err());
        assert!(checked_grid_cells(1 << 32, 1 << 32).is_err());

        for bad_time in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let root = tempfile::tempdir().expect("root");
            let path = unpack_trial_ms(root.path());
            let mut ms = MeasurementSet::open(&path).expect("edit");
            ms.main_table_mut()
                .row_accessor_mut()
                .set_cell(
                    0,
                    "TIME",
                    casa_core::Value::Scalar(casa_core::ScalarValue::Float64(bad_time)),
                )
                .expect("set bad time");
            ms.save().expect("save");
            let err = super::super::Msv2Observation::open(&path)
                .err()
                .expect("reject non-finite TIME");
            assert!(
                matches!(err, ObservationError::InvalidStore { ref reason } if reason.contains("TIME")),
                "{bad_time}: {err}"
            );
        }

        for col in ["ANTENNA1", "ANTENNA2"] {
            let root = tempfile::tempdir().expect("root");
            let path = unpack_trial_ms(root.path());
            let mut ms = MeasurementSet::open(&path).expect("edit");
            let oob = ms.antenna().expect("antenna").row_count() as i32;
            ms.main_table_mut()
                .row_accessor_mut()
                .set_cell(
                    0,
                    col,
                    casa_core::Value::Scalar(casa_core::ScalarValue::Int32(oob)),
                )
                .expect("set oob antenna");
            ms.save().expect("save");
            let err = super::super::Msv2Observation::open(&path)
                .err()
                .expect("reject oob antenna");
            assert!(
                matches!(err, ObservationError::InvalidStore { ref reason } if reason.contains(col)),
                "{col}: {err}"
            );
        }

        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial_ms(root.path());
        let ms = MeasurementSet::open_retained_read(&path).expect("open");
        let err = Index::build(
            ms.main_table(),
            PartitionScheme::default(),
            (&[], &[None], ms.antenna().expect("antenna").row_count()),
            0,
            &mut |_| Ok(()),
        )
        .expect_err("rows_per_chunk == 0 must fail");
        assert!(matches!(err, ObservationError::InvalidStore { .. }));
    }

    #[test]
    fn observation_core_time_scale_grid_cell_states_budget_and_receptors() {
        use super::super::{Msv2Observation, OpenOptions, partition_receptors};
        use casa_core::measures::EpochRef;
        use casa_core::{ArrayValue, ScalarValue, Value};
        use casa_observation::PartitionId;
        use ndarray::ArrayD;

        // 1. Empty TAI MS keeps TAI time_scale() instead of falling back to UTC.
        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial_ms(root.path());
        {
            let mut ms = MeasurementSet::open(&path).expect("edit");
            let existing: Vec<usize> = (0..ms.row_count()).collect();
            ms.main_table_mut().remove_rows(&existing).expect("clear");
            for col in ["TIME", "TIME_CENTROID"] {
                let mut kw = ms.main_table().column_keywords(col).expect("kw").clone();
                if let Some(Value::Record(info)) = kw.get_mut("MEASINFO") {
                    info.upsert("Ref", Value::Scalar(ScalarValue::String("TAI".into())));
                }
                ms.main_table_mut().set_column_keywords(col, kw);
            }
            ms.save().expect("save");
        }
        let empty_obs = Msv2Observation::open(&path).expect("open empty TAI MS");
        assert_eq!(empty_obs.time_scale(), EpochRef::TAI);
        assert_eq!(empty_obs.earliest_time_s(), None);
        assert_eq!(empty_obs.state_mode(-1), "");
        assert_eq!(empty_obs.state_mode(999), "");
        drop(empty_obs);

        // 2. cell_states_into guards inverted range and unknown PartitionId; open_granted
        //    does not leak speculative GRANT_STEP overshoot into post-index admission.
        let root2 = tempfile::tempdir().expect("root2");
        let path2 = unpack_trial_ms(root2.path());
        let mut peak_granted = 0usize;
        let obs = Msv2Observation::open_granted(&path2, &OpenOptions::default(), &mut |total| {
            peak_granted = peak_granted.max(total);
            Ok(())
        })
        .expect("open_granted");
        // Budget equal to the exact peak seen above (which includes GRANT_STEP during Index::build)
        // must remain sufficient and not double-charge GRANT_STEP + entries_bytes.
        let described = Msv2Observation::opening_table_bytes(&path2);
        let tables_read = super::super::held::read_bytes(obs.measurement_set());
        let setups = catalogue::setups_bytes(obs.measurement_set()).expect("setups");
        let step_ceiling = described + 2 * tables_read + setups + GRANT_STEP;
        assert!(
            peak_granted <= step_ceiling,
            "post-index admission leaked speculative GRANT_STEP: peak {peak_granted} > {step_ceiling}"
        );
        assert_eq!(obs.state_mode(0), "TARGET.ON_SOURCE");
        let mut scratch = (Vec::new(), Vec::new());
        let inverted = Range { start: 2, end: 1 };
        assert!(matches!(
            obs.cell_states_into(PartitionId(0), inverted, (&mut scratch.0, &mut scratch.1)),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            obs.cell_states_into(PartitionId(99), 0..1, (&mut scratch.0, &mut scratch.1)),
            Err(ObservationError::InvalidRequest { .. })
        ));
        drop(obs);

        // 3. grid() rejects NaN and +inf INTERVAL with InvalidStore (not multiple intervals).
        for bad_interval in [f64::NAN, f64::INFINITY] {
            let root3 = tempfile::tempdir().expect("root3");
            let path3 = unpack_trial_ms(root3.path());
            let mut ms = MeasurementSet::open(&path3).expect("edit");
            let existing: Vec<usize> = (1..ms.row_count()).collect();
            ms.main_table_mut().remove_rows(&existing).expect("one row");
            ms.main_table_mut()
                .row_accessor_mut()
                .set_cell(
                    0,
                    "INTERVAL",
                    Value::Scalar(ScalarValue::Float64(bad_interval)),
                )
                .expect("bad interval");
            ms.save().expect("save");
            let obs = Msv2Observation::open(&path3).expect("open");
            let err = obs
                .grid(PartitionId(0), "base")
                .expect_err("non-finite INTERVAL");
            assert!(
                matches!(err, ObservationError::InvalidStore { ref reason } if reason.contains("INTERVAL")),
                "{bad_interval}: {err}"
            );
        }

        // 4. partition_receptors allows same-feed NaN receptor angles across multiple baselines
        //    and rejects differing receptors across two distinct feeds.
        let mut mem =
            MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).expect("ms");
        let feed_table = mem.subtable_mut(crate::SubtableId::Feed).expect("FEED");
        for (feed_id, angle) in [(0, f64::NAN), (1, 0.5)] {
            feed_table
                .add_row(crate::subtable_rows::row_from_defs(
                    crate::schema::feed::REQUIRED_COLUMNS,
                    &[
                        ("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(0))),
                        ("FEED_ID", Value::Scalar(ScalarValue::Int32(feed_id))),
                        ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(-1))),
                        ("NUM_RECEPTORS", Value::Scalar(ScalarValue::Int32(1))),
                        (
                            "POLARIZATION_TYPE",
                            Value::Array(ArrayValue::String(
                                ArrayD::from_shape_vec(vec![1], vec!["X".into()]).unwrap(),
                            )),
                        ),
                        (
                            "RECEPTOR_ANGLE",
                            Value::Array(ArrayValue::Float64(
                                ArrayD::from_shape_vec(vec![1], vec![angle]).unwrap(),
                            )),
                        ),
                    ],
                ))
                .expect("feed row");
        }
        let feeds = catalogue::read_feeds(&mem).expect("feeds");
        let baselines = [
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            },
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(2),
            },
        ];
        assert!(partition_receptors(&feeds, &baselines, [0, 0], 0).is_ok());
        assert!(matches!(
            partition_receptors(
                &feeds,
                &[OrderedBaseline {
                    antenna1: AntennaId(0),
                    antenna2: AntennaId(0),
                }],
                [0, 1],
                0
            ),
            Err(ObservationError::Unsupported { .. })
        ));

        // 5. Negative FEED1 is rejected with InvalidStore before receptor checks.
        let root4 = tempfile::tempdir().expect("root4");
        let path4 = unpack_trial_ms(root4.path());
        let mut ms = MeasurementSet::open(&path4).expect("edit");
        ms.main_table_mut()
            .row_accessor_mut()
            .set_cell(0, "FEED1", Value::Scalar(ScalarValue::Int32(-1)))
            .expect("neg feed");
        ms.save().expect("save");
        let err = Msv2Observation::open(&path4).err().expect("neg feed");
        assert!(
            matches!(err, ObservationError::InvalidStore { ref reason } if reason.contains("negative feed")),
            "{err}"
        );
    }
}
