// SPDX-License-Identifier: LGPL-3.0-or-later
//! The catalogue of an opened observation: its antennas, fields, scans,
//! observations and partitions, with identities scoped to that opening.
//!
//! Every per-partition constant a batch needs (channel frequencies and
//! their frame, correlation products, the baseline table, the time system,
//! the data groups with their units and UVW frame) lives here once; a batch
//! links to it by [`PartitionId`] and copies none of it.

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_core::Correlation;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_core::measures::{EpochRef, MEpoch, MjdHighPrec};
use casa_core::quanta::Quantity;

use crate::ObservationError;
use crate::ephemeris::FieldEphemeris;

mod channel_order;
mod held;
mod metadata;

pub use channel_order::ChannelOrder;

pub use metadata::{
    IntentError, ProcessorEntry, ProcessorId, SourceEntry, SourceId, SourceRecord, SourceWindow,
    StateEntry, StateId, Velocity, WindowEntry, WindowId,
};

/// An antenna of one opened observation.
///
/// The number is an index into [`Catalogue::antennas`], valid only for the
/// observation that issued it. It is not a casacore `ANTENNA` row number or
/// an MSv4 antenna name, though a backend may happen to number antennas the
/// way its store does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AntennaId(pub u32);

/// A field of one opened observation: an index into [`Catalogue::fields`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldId(pub u32);

/// A scan of one opened observation: an index into [`Catalogue::scans`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScanId(pub u32);

/// An observation (an observing session) of one opened store: an index into
/// [`Catalogue::observations`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObservationId(pub u32);

/// A partition of one opened observation: an index into
/// [`Catalogue::partitions`]. A partition is one store unit (an MSv4
/// dataset; the MSv2 rows that one such dataset would hold), described by
/// its content ([`PartitionEntry`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId(pub u32);

/// An ordered antenna pair. The order is the stored one: swapping it
/// conjugates the visibility, negates UVW and swaps the cross hands, so no
/// layer reorders it in passing. Feeds are a partition key
/// ([`PartitionEntry::feeds`]), not part of the baseline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderedBaseline {
    /// First antenna (MSv2 `ANTENNA1`, MSv4 `baseline_antenna1_name`).
    pub antenna1: AntennaId,
    /// Second antenna.
    pub antenna2: AntennaId,
}

impl OrderedBaseline {
    /// Whether both antennas are the same: an autocorrelation.
    #[must_use]
    pub fn is_auto(self) -> bool {
        self.antenna1 == self.antenna2
    }
}

/// What a data group's visibilities are measured in.
///
/// Jy only where the store says so; anything else is kept as the store
/// spells it and never assumed to be a calibrated flux density.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum VisibilityUnits {
    /// Janskys.
    Jansky,
    /// A unit the store names but this contract does not interpret, kept
    /// verbatim (XRADIO's converter writes `"unkown"`).
    Declared(String),
    /// The store declares none (MSv2 `DATA` has no unit keyword).
    #[default]
    Undeclared,
}

/// One antenna of the catalogue, in native Measures and Quanta types: the
/// adapter checks the stored units and frame once, and no consumer handles
/// raw coordinates.
#[derive(Clone, Debug)]
pub struct AntennaEntry {
    /// Antenna name as stored (`ANTENNA::NAME`; in MSv4 the
    /// `antenna_name` coordinate, which XRADIO forms as `NAME_STATION`).
    pub name: String,
    /// Station or pad name.
    pub station: String,
    /// Position (geocentric ITRF in both trial stores).
    pub position: MPosition,
    /// Mount type as stored (`ALT-AZ`).
    pub mount: String,
    /// Dish diameter.
    pub dish_diameter: Quantity,
    /// `FLAG_ROW`; `None` when the store states none.
    pub flagged: Option<bool>,
}

impl AntennaEntry {
    /// Whether the antenna has an alt-az mount ([`alt_az_mount`]).
    #[must_use]
    pub fn alt_az(&self) -> bool {
        alt_az_mount(&self.mount)
    }
}

/// Whether the mount type `mount` is alt-az: it starts with `alt-az`,
/// whatever the case (MSv2 `ANTENNA::MOUNT` holds `ALT-AZ`, `alt-az` or
/// `ALT-AZ+ROTATOR`). Only an alt-az mount turns the sky by the parallactic
/// angle.
#[must_use]
pub fn alt_az_mount(mount: &str) -> bool {
    mount
        .as_bytes()
        .get(.."alt-az".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"alt-az"))
}

/// An antenna's receptors in one partition's spectral window: MSv2 `FEED`
/// rows of the window (or of every window) and the partition's feed, MSv4
/// the dataset's `antenna_xds`.
#[derive(Clone, Debug, PartialEq)]
pub struct Receptors {
    /// Polarization types in receptor order (`X`, `Y`).
    pub types: Vec<String>,
    /// Receptor angles, in the same order.
    pub angles: Vec<Quantity>,
}

/// One field of the catalogue.
#[derive(Clone, Debug)]
pub struct FieldEntry {
    /// Field name as stored. XRADIO appends the MSv2 field number
    /// (`trial_0`); the catalogue keeps what the store holds.
    pub name: String,
    /// The phase-tracking centre, in its stored frame. Fields of one
    /// opening share the frame of their data groups' UVW
    /// ([`DataGroupEntry::uvw_frame`]).
    pub phase_centre: MDirection,
    /// The epoch at which [`Self::phase_centre`] is stated, which a frame
    /// that moves with time (apparent, topocentric) needs to be converted:
    /// MSv2 `FIELD.TIME`. `None` when the store states none, as MSv4, whose
    /// phase centres are in celestial frames.
    pub reference_epoch: Option<MEpoch>,
    /// The source observed, when the store names one.
    pub source_name: Option<String>,
    /// The logical source the field observes ([`Catalogue::sources`]):
    /// MSv2 `SOURCE_ID`, never a single `SOURCE` row.
    pub source: Option<SourceId>,
    /// `CODE`.
    pub code: Option<String>,
    /// `DELAY_DIR`, in the phase centre's frame.
    pub delay_centre: Option<MDirection>,
    /// `REFERENCE_DIR`, in the phase centre's frame.
    pub reference_centre: Option<MDirection>,
    /// `FLAG_ROW`.
    pub flagged: Option<bool>,
    /// The ephemeris the field follows, when it follows one: its phase
    /// centre is then an offset from the body's direction seen from the
    /// observatory (MSv2 `EPHEMERIS_ID`; MSv4
    /// `field_and_source_ephemeris`).
    pub ephemeris: Option<Arc<FieldEphemeris>>,
}

/// One scan of the catalogue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanEntry {
    /// The scan's name as stored: MSv4 `scan_name`; for MSv2 the decimal
    /// `SCAN_NUMBER`, which is how XRADIO names it.
    pub name: String,
    /// The casacore scan number: MSv2 `SCAN_NUMBER`, or an MSv4 scan name
    /// that is a decimal integer (XRADIO's convention); `None` otherwise.
    pub number: Option<i32>,
    /// Scan intents (MSv2 `STATE::OBS_MODE` of the scan's rows; MSv4
    /// `scan_name.scan_intents`).
    pub intents: Vec<String>,
}

/// One observing session (MSv2 `OBSERVATION` row; MSv4 `observation_info`).
///
/// The archive identifiers are MSv4's; an MSv2 holds them only where an
/// importer recorded them, and the adapter reads them where XRADIO's
/// converter does. A session lacking one is not distinguished by it.
#[derive(Clone, Debug, Default)]
pub struct ObservationEntry {
    /// Telescope name (`TELESCOPE_NAME`; MSv4 `antenna_xds.telescope_name`).
    pub telescope: String,
    /// Observers (`OBSERVER`).
    pub observers: Vec<String>,
    /// Project code (`PROJECT`; MSv4 `project_UID`).
    pub project: String,
    /// The execution block's archive UID (MSv4 `execution_block_UID`; in
    /// MSv2 the `ExecBlock` UID of `OBSERVATION::SCHEDULE`).
    pub execution_block: Option<String>,
    /// The observing session's reference (MSv4 `session_reference_UID`;
    /// MSv2 keeps it only in the `ASDM_EXECBLOCK` table, which the trial
    /// adapter does not read).
    pub session_reference: Option<String>,
    /// The scheduling block's archive UID (MSv4 `scheduling_block_UID`; in
    /// MSv2 the `SchedulingBlock` UID of `OBSERVATION::SCHEDULE`).
    pub scheduling_block: Option<String>,
    /// The observation's extent as the store states it (MSv2
    /// `TIME_RANGE`), never derived from its samples: two pieces split in
    /// time from one observation keep its whole extent.
    pub time_range: Option<[MEpoch; 2]>,
    /// `RELEASE_DATE` (MSv4 `observation_info.release_date`).
    pub release_date: Option<MEpoch>,
    /// `FLAG_ROW`.
    pub flagged: Option<bool>,
}

/// Equal in every member, epochs in the same scale at the same instant;
/// an unstated member equals only an unstated one.
impl PartialEq for ObservationEntry {
    fn eq(&self, other: &Self) -> bool {
        self.telescope == other.telescope && self.same_metadata(other)
    }
}

impl ObservationEntry {
    /// Whether an explicit session or execution UID and all other session
    /// metadata agree, independent of a dataset's constituent telescope.
    /// Callers comparing overall telescope declarations must check them
    /// separately.
    #[must_use]
    pub fn same_identified_session(&self, other: &Self) -> bool {
        [&self.session_reference, &self.execution_block]
            .into_iter()
            .flatten()
            .any(|uid| !uid.trim().is_empty())
            && self.same_metadata(other)
    }

    fn same_metadata(&self, other: &Self) -> bool {
        let range = match (&self.time_range, &other.time_range) {
            (Some([a0, a1]), Some([b0, b1])) => same_epoch(a0, b0) && same_epoch(a1, b1),
            (None, None) => true,
            _ => false,
        };
        let release = match (&self.release_date, &other.release_date) {
            (Some(a), Some(b)) => same_epoch(a, b),
            (None, None) => true,
            _ => false,
        };
        self.observers == other.observers
            && self.project == other.project
            && self.execution_block == other.execution_block
            && self.session_reference == other.session_reference
            && self.scheduling_block == other.scheduling_block
            && range
            && release
            && self.flagged == other.flagged
    }

    /// Whether `other` can be the same session: the same telescope, project
    /// and observers, and the same archive identifier wherever both state
    /// one.
    #[must_use]
    pub fn same_session(&self, other: &Self) -> bool {
        let agree = |a: &Option<String>, b: &Option<String>| match (a, b) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        self.telescope == other.telescope
            && self.project == other.project
            && self.observers == other.observers
            && agree(&self.execution_block, &other.execution_block)
            && agree(&self.session_reference, &other.session_reference)
            && agree(&self.scheduling_block, &other.scheduling_block)
    }
}

/// The frame a data group's UVW are in, and the label the store wrote.
///
/// The batch's [`UvwView`](casa_core::measures::UvwView) carries only the
/// effective frame: an adapter resolves the store's convention once, at
/// opening, and refuses a store whose label it cannot resolve. For MSv2
/// that convention is CASA's: `UVW` is computed in the phase centre's frame
/// whatever its `MEASINFO` says (simulators and fillers commonly label it
/// `ITRF`, the casacore default; `fixvis` notes the label is usually wrong,
/// and XRADIO's converter relabels it the same way). MSv4 states the frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UvwFrame {
    /// The frame the UVW values are in.
    pub effective: DirectionRef,
    /// The frame the store's label names, when it names one.
    pub stored_label: Option<DirectionRef>,
}

/// One named data group of a partition: which stored variables hold its
/// visibilities, flags, weights and UVW, and their units and frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataGroupEntry {
    /// The group's name (`base` in MSv4; the trial names MSv2's `DATA`
    /// association `base` too).
    pub name: String,
    /// The visibility variable or column.
    pub visibilities: String,
    /// The flag variable or column.
    pub flags: String,
    /// The weight variable or column.
    pub weights: String,
    /// The UVW variable or column.
    pub uvw: String,
    /// The visibilities' units.
    pub units: VisibilityUnits,
    /// The UVW frame.
    pub uvw_frame: UvwFrame,
}

/// One partition: a store unit and the content that defines it.
///
/// The content keys (spectral window, correlation products, intents,
/// observation, feed pair) and the fields and scans the partition's
/// samples visit are what two stores of one observation agree on; the MSv2
/// adapter partitions rows the way XRADIO's converter does by default
/// (`DATA_DESC_ID` × `OBS_MODE` × `OBSERVATION_ID` × `EPHEMERIS_ID`, and the
/// feed pair, which MSv4 has no axis for), so the same observation opens as
/// the same partition set from either store. Cross-store matching
/// ([`Catalogue::bind_to`]) compares content, never list positions.
#[derive(Clone, Debug)]
pub struct PartitionEntry {
    /// The spectral window's name as stored.
    pub spectral_window: String,
    /// The spectral window ([`Catalogue::windows`]), with what defines it
    /// besides the channels below.
    pub window: WindowId,
    /// Channel centres in hertz.
    pub frequencies_hz: Vec<f64>,
    /// Their spectral frame.
    pub frequency_frame: FrequencyRef,
    /// Signed channel widths in hertz.
    pub channel_widths_hz: Vec<f64>,
    /// The correlation products, in stored order.
    pub correlations: Vec<Correlation>,
    /// The scan intents of every sample (MSv2 `STATE::OBS_MODE`, MSv4
    /// `scan_name.scan_intents`), sorted.
    pub intents: Vec<String>,
    /// The observing session.
    pub observation: ObservationId,
    /// The feed pair (MSv2 `FEED1`, `FEED2`) of every sample; `None` for a
    /// store without a feed axis (MSv4).
    pub feeds: Option<[u32; 2]>,
    /// The fields the partition's samples are phased to, over every data
    /// group, sorted.
    pub fields: Vec<FieldId>,
    /// The scans its samples belong to, sorted; empty for a store that
    /// names none (an MSv4 dataset without `scan_name`).
    pub scans: Vec<ScanId>,
    /// The baseline table: sample `t × baselines.len() + b` of every batch
    /// is baseline `b`.
    pub baselines: Vec<OrderedBaseline>,
    /// Time scale of the partition's times and time centroids.
    pub time_scale: EpochRef,
    /// Origin the partition's time offsets count from (MJD 0 for MSv2,
    /// the Unix epoch for MSv4 `format: unix`).
    pub time_origin: MjdHighPrec,
    /// The partition's data groups.
    pub data_groups: Vec<DataGroupEntry>,
    /// The receptors of each antenna the baselines name, in this
    /// partition's spectral window; an antenna the store states none for
    /// is absent.
    pub receptors: BTreeMap<AntennaId, Receptors>,
    /// The states its rows use ([`Catalogue::states`]), sorted: one or
    /// more `STATE` rows of the partition's `OBS_MODE`, which may differ in
    /// `CAL`, `LOAD`, `SIG`, `REF`, `SUB_SCAN` or their flag. Empty for a
    /// store without states (MSv4) or rows without one.
    pub states: Vec<StateId>,
    /// Its rows' processor ([`Catalogue::processors`]); `None` when the
    /// store states none, or names one its table does not hold (CASA's
    /// simulator writes `PROCESSOR_ID` 0 without a `PROCESSOR` row).
    pub processor: Option<ProcessorId>,
}

impl PartitionEntry {
    /// Data group `name`, with its index in [`Self::data_groups`].
    #[must_use]
    pub fn data_group(&self, name: &str) -> Option<(usize, &DataGroupEntry)> {
        self.data_groups
            .iter()
            .enumerate()
            .find(|(_, group)| group.name == name)
    }

    /// The source group for initializing derived visibilities.
    #[must_use]
    pub fn initialization_group(&self) -> Option<(usize, &DataGroupEntry)> {
        self.data_group("base")
            .or_else(|| self.data_groups.first().map(|group| (0, group)))
    }

    /// Where `correlation` is along this partition's correlation axis.
    #[must_use]
    pub fn correlation_index(&self, correlation: Correlation) -> Option<usize> {
        self.correlations.iter().position(|c| *c == correlation)
    }

    /// Whether `other` has the same spectral and product content in the
    /// same channel order: the same channel frequencies and widths (bit for
    /// bit) in the same frame, the same correlation products in the same
    /// order and the same intents ([`Self::channel_order`] is
    /// [`ChannelOrder::Same`]). Names, which converters rewrite, take no
    /// part; the keys that name other entities (observation, fields, scans)
    /// and the feed pair are compared by [`Catalogue::bind_to`] through the
    /// binding, which also accepts the channels in the reverse order, as
    /// another store may keep them.
    #[must_use]
    pub fn same_content(&self, other: &Self) -> bool {
        self.channel_order(other) == Some(ChannelOrder::Same)
    }
}

/// What an opened observation holds, without its payload.
#[derive(Clone, Debug, Default)]
pub struct Catalogue {
    /// Antennas; [`AntennaId`] indexes them.
    pub antennas: Vec<AntennaEntry>,
    /// Fields; [`FieldId`] indexes them.
    pub fields: Vec<FieldEntry>,
    /// Scans; [`ScanId`] indexes them.
    pub scans: Vec<ScanEntry>,
    /// Observing sessions; [`ObservationId`] indexes them.
    pub observations: Vec<ObservationEntry>,
    /// Partitions; [`PartitionId`] indexes them.
    pub partitions: Vec<PartitionEntry>,
    /// Spectral windows, every one the store states, a window no partition
    /// uses included; [`WindowId`] indexes them.
    pub windows: Vec<WindowEntry>,
    /// Logical sources; [`SourceId`] indexes them.
    pub sources: Vec<SourceEntry>,
    /// States; [`StateId`] indexes them.
    pub states: Vec<StateEntry>,
    /// Processors; [`ProcessorId`] indexes them.
    pub processors: Vec<ProcessorEntry>,
}

/// How far two catalogues' antennas and fields may differ and still bind
/// ([`Catalogue::bind_to`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BindingTolerance {
    /// Largest difference in any antenna position component, in metres.
    pub position_m: f64,
    /// Largest difference in a phase centre's longitude or latitude, in
    /// radians. Use `1e-12` to allow angle rounding when binding catalogues
    /// across an MSv2/MSv4 conversion.
    pub direction_rad: f64,
}

impl BindingTolerance {
    /// Zero tolerance for differences in antenna positions and field angles.
    pub const EXACT: Self = Self {
        position_m: 0.0,
        direction_rad: 0.0,
    };
}

/// One catalogue's entities as another catalogue numbers them: what
/// applying a calibration solved on one store to another needs
/// (`CalibrationBinding` in the design). Index `i` of each list is entity
/// `i` of the catalogue [`Catalogue::bind_to`] was called on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    /// Each antenna's identity in the other catalogue.
    pub antennas: Vec<AntennaId>,
    /// Each field's identity in the other catalogue.
    pub fields: Vec<FieldId>,
    /// Each scan's identity in the other catalogue.
    pub scans: Vec<ScanId>,
    /// Each observing session's identity in the other catalogue.
    pub observations: Vec<ObservationId>,
    /// Each partition's identity in the other catalogue.
    pub partitions: Vec<PartitionId>,
    /// Each partition's channels along its bound partition's: the same
    /// order, or reversed where one store keeps a window's channels
    /// descending and the other ascending ([`ChannelOrder`]). A consumer
    /// carrying per-channel values between the stores maps a channel
    /// through it.
    pub channel_orders: Vec<ChannelOrder>,
}

impl Catalogue {
    /// Partition `id`.
    ///
    /// # Panics
    ///
    /// If `id` was not issued by this catalogue.
    #[must_use]
    pub fn partition(&self, id: PartitionId) -> &PartitionEntry {
        &self.partitions[id.0 as usize]
    }

    /// Observing session `id`.
    ///
    /// # Panics
    ///
    /// If `id` was not issued by this catalogue.
    #[must_use]
    pub fn observation(&self, id: ObservationId) -> &ObservationEntry {
        &self.observations[id.0 as usize]
    }

    /// Bytes the fields' ephemerides hold, each counted once however many
    /// fields share it: what the catalogue holds beyond its entries that
    /// grows with a store's content rather than its layout.
    #[must_use]
    pub fn ephemeris_bytes(&self) -> usize {
        let mut counted: Vec<&Arc<FieldEphemeris>> = Vec::new();
        for ephemeris in self
            .fields
            .iter()
            .filter_map(|field| field.ephemeris.as_ref())
        {
            if !counted.iter().any(|known| Arc::ptr_eq(known, ephemeris)) {
                counted.push(ephemeris);
            }
        }
        counted
            .iter()
            // The shared allocation holds two reference counts beside it.
            .map(|ephemeris| {
                2 * size_of::<usize>() + size_of::<FieldEphemeris>() + ephemeris.held_bytes()
            })
            .sum()
    }

    /// Data group `name` of partition `id`, if it has one.
    #[must_use]
    pub fn data_group(&self, id: PartitionId, name: &str) -> Option<&DataGroupEntry> {
        self.partitions
            .get(id.0 as usize)?
            .data_group(name)
            .map(|(_, group)| group)
    }

    /// Every partition.
    #[must_use]
    pub fn partition_ids(&self) -> Vec<PartitionId> {
        (0..self.partitions.len())
            .map(|index| PartitionId(u32::try_from(index).expect("few partitions")))
            .collect()
    }

    /// Bind this catalogue's entities to `other`'s by content: antennas by
    /// station and position within `tolerance`, fields by phase centre
    /// (frame and angles within `tolerance`), scans by casacore number (by
    /// name when a scan has none), observing sessions by
    /// [`ObservationEntry::same_session`], and partitions by
    /// [`PartitionEntry::channel_order`] (the same channels, in the same
    /// order or reversed, which [`Binding::channel_orders`] records)
    /// together with compatible window
    /// metadata ([`WindowEntry::compatible`]: a member one store leaves
    /// unstated does not distinguish), the bound session, the
    /// bound sets of fields and of scans (scans when both stores name
    /// them) and the feed pair (when both stores have one). Names and list
    /// positions decide nothing: converters rename antennas and fields.
    ///
    /// The binding is one to one: a key one store lacks (MSv4 has no feed
    /// axis; an MSv2 may hold no archive identifiers) does not distinguish,
    /// but two entities this catalogue keeps apart never bind to one entity
    /// of `other`.
    ///
    /// # Errors
    ///
    /// When an entity of this catalogue matches none of `other`'s, or more
    /// than one, or two of them match the same one: an ambiguity is
    /// refused, never resolved by position.
    pub fn bind_to(
        &self,
        other: &Self,
        tolerance: &BindingTolerance,
    ) -> Result<Binding, ObservationError> {
        if !tolerance.position_m.is_finite()
            || tolerance.position_m < 0.0
            || !tolerance.direction_rad.is_finite()
            || tolerance.direction_rad < 0.0
        {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "binding tolerance must be finite and non-negative (got position_m={}, direction_rad={})",
                    tolerance.position_m, tolerance.direction_rad
                ),
            });
        }
        let within = |a: f64, b: f64, tolerance: f64| {
            a.is_finite() && b.is_finite() && (a - b).abs() <= tolerance
        };
        let antennas = bind_each("antenna", &self.antennas, &other.antennas, |a, b| {
            a.station == b.station
                && a.position.refer() == b.position.refer()
                && a.position
                    .as_itrf()
                    .iter()
                    .zip(b.position.as_itrf())
                    .all(|(x, y)| within(*x, y, tolerance.position_m))
        })?;
        let fields = bind_each("field", &self.fields, &other.fields, |a, b| {
            let frame = a.phase_centre.refer();
            let epoch_ok = !is_time_dependent_direction(frame)
                || match (&a.reference_epoch, &b.reference_epoch) {
                    (Some(ea), Some(eb)) => same_epoch(ea, eb),
                    _ => true,
                };
            frame == b.phase_centre.refer()
                && a.ephemeris == b.ephemeris
                && epoch_ok
                && crate::merge::separation(&a.phase_centre, &b.phase_centre)
                    <= tolerance.direction_rad
        })?;
        let scans = if self.scans.is_empty() || other.scans.is_empty() {
            Vec::new()
        } else {
            bind_each("scan", &self.scans, &other.scans, |a, b| match a.number {
                Some(number) => b.number == Some(number),
                None => b.number.is_none() && a.name == b.name,
            })?
        };
        let observations = bind_each(
            "observation",
            &self.observations,
            &other.observations,
            ObservationEntry::same_session,
        )?;
        let windows_agree = |a: WindowId, b: WindowId, order: ChannelOrder| {
            if self.windows.is_empty() && other.windows.is_empty() {
                return true;
            }
            match (
                self.windows.get(a.0 as usize),
                other.windows.get(b.0 as usize),
            ) {
                (Some(a), Some(b)) => a.compatible_in_order(b, order),
                _ => false,
            }
        };
        let partitions = bind_each("partition", &self.partitions, &other.partitions, |a, b| {
            let Some(order) = a.channel_order(b) else {
                return false;
            };
            windows_agree(a.window, b.window, order)
                && observations.get(a.observation.0 as usize) == Some(&b.observation.0)
                && (a.feeds.is_none() || b.feeds.is_none() || a.feeds == b.feeds)
                && same_set(&a.fields, &b.fields, |field| field.0, &fields)
                && (a.scans.is_empty()
                    || b.scans.is_empty()
                    || (!scans.is_empty() && same_set(&a.scans, &b.scans, |scan| scan.0, &scans)))
        })?;
        let channel_orders = self
            .partitions
            .iter()
            .zip(&partitions)
            .map(|(ours, theirs)| {
                ours.channel_order(&other.partitions[*theirs as usize])
                    .expect("bind_to binds partitions whose channel order is defined")
            })
            .collect();
        Ok(Binding {
            antennas: antennas.into_iter().map(AntennaId).collect(),
            fields: fields.into_iter().map(FieldId).collect(),
            scans: scans.into_iter().map(ScanId).collect(),
            observations: observations.into_iter().map(ObservationId).collect(),
            partitions: partitions.into_iter().map(PartitionId).collect(),
            channel_orders,
        })
    }
}

/// Whether two epochs are in the same time scale at the same instant,
/// preserving full [`MjdHighPrec`] precision and rejecting `NaN`.
pub(crate) fn same_epoch(a: &MEpoch, b: &MEpoch) -> bool {
    if a.refer() != b.refer() {
        return false;
    }
    let (av, bv) = (a.value(), b.value());
    av.day().is_finite()
        && av.frac().is_finite()
        && bv.day().is_finite()
        && bv.frac().is_finite()
        && av.day() == bv.day()
        && av.frac() == bv.frac()
}

/// Whether `frame` moves with time and therefore requires a reference epoch
/// to identify a fixed sky direction.
pub(crate) const fn is_time_dependent_direction(frame: DirectionRef) -> bool {
    !matches!(
        frame,
        DirectionRef::J2000
            | DirectionRef::ICRS
            | DirectionRef::B1950
            | DirectionRef::B1950Vla
            | DirectionRef::GALACTIC
            | DirectionRef::SUPERGAL
            | DirectionRef::ECLIPTIC
    )
}

/// Whether identities `ours`, renumbered through `binding`, are the same set
/// as `theirs`.
fn same_set<T: Copy>(ours: &[T], theirs: &[T], id: fn(T) -> u32, binding: &[u32]) -> bool {
    if ours.len() != theirs.len() {
        return false;
    }
    let renumbered: Option<Vec<u32>> = ours
        .iter()
        .map(|ours| binding.get(id(*ours) as usize).copied())
        .collect();
    renumbered.is_some_and(|mut renumbered| {
        renumbered.sort_unstable();
        if theirs.windows(2).all(|pair| id(pair[0]) <= id(pair[1])) {
            renumbered
                .into_iter()
                .eq(theirs.iter().map(|theirs| id(*theirs)))
        } else {
            let mut expected: Vec<u32> = theirs.iter().map(|theirs| id(*theirs)).collect();
            expected.sort_unstable();
            renumbered == expected
        }
    })
}

/// The index in `others` of the one entry `matches` each of `entries`, no
/// two of them the same.
fn bind_each<T>(
    what: &str,
    entries: &[T],
    others: &[T],
    matches: impl Fn(&T, &T) -> bool,
) -> Result<Vec<u32>, ObservationError> {
    let bound: Vec<u32> = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let mut found = others
                .iter()
                .enumerate()
                .filter(|(_, other)| matches(entry, other))
                .map(|(index, _)| index);
            match (found.next(), found.next()) {
                (Some(one), None) => Ok(u32::try_from(one).expect("few entries")),
                (None, _) => Err(ObservationError::InvalidRequest {
                    reason: format!("{what} {index} matches nothing in the other catalogue"),
                }),
                (Some(_), Some(_)) => Err(ObservationError::InvalidRequest {
                    reason: format!("{what} {index} matches more than one in the other catalogue"),
                }),
            }
        })
        .collect::<Result<_, _>>()?;
    let mut first = std::collections::BTreeMap::new();
    for (index, other) in bound.iter().enumerate() {
        if let Some(earlier) = first.insert(*other, index) {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "{what}s {earlier} and {index} both match {what} {other} of the other \
                     catalogue, which does not keep them apart"
                ),
            });
        }
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn session(project: &str, execution_block: Option<&str>) -> ObservationEntry {
        ObservationEntry {
            telescope: "VLA".to_string(),
            observers: vec!["someone".to_string()],
            project: project.to_string(),
            execution_block: execution_block.map(str::to_string),
            ..ObservationEntry::default()
        }
    }

    pub(super) fn partition(observation: u32, fields: &[u32], scans: &[u32]) -> PartitionEntry {
        PartitionEntry {
            spectral_window: "spw".to_string(),
            frequencies_hz: vec![1.0e9, 1.1e9],
            frequency_frame: FrequencyRef::LSRK,
            channel_widths_hz: vec![1.0e8; 2],
            correlations: vec![Correlation::XX, Correlation::YY],
            intents: vec!["TARGET".to_string()],
            observation: ObservationId(observation),
            feeds: None,
            fields: fields.iter().copied().map(FieldId).collect(),
            scans: scans.iter().copied().map(ScanId).collect(),
            baselines: Vec::new(),
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            window: WindowId(0),
            states: Vec::new(),
            processor: None,
        }
    }

    fn field(longitude: f64) -> FieldEntry {
        FieldEntry {
            name: format!("f{longitude}"),
            phase_centre: MDirection::from_angles(longitude, 0.0, DirectionRef::J2000),
            reference_epoch: None,
            source_name: None,
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: None,
        }
    }

    fn scan(number: i32) -> ScanEntry {
        ScanEntry {
            name: number.to_string(),
            number: Some(number),
            intents: Vec::new(),
        }
    }

    /// Two fields, two scans, `observations` and `partitions`.
    pub(super) fn observed(
        observations: Vec<ObservationEntry>,
        partitions: Vec<PartitionEntry>,
    ) -> Catalogue {
        Catalogue {
            fields: vec![field(0.0), field(0.1)],
            scans: vec![scan(1), scan(2)],
            observations,
            partitions,
            ..Catalogue::default()
        }
    }

    fn binds(a: &Catalogue, b: &Catalogue) -> Result<Vec<PartitionId>, ObservationError> {
        a.bind_to(b, &BindingTolerance::EXACT)
            .map(|binding| binding.partitions)
    }

    /// Equal spectral setups are told apart by everything else a partition
    /// is keyed by: its session, the fields and scans it visits, its feed
    /// pair where both stores have one, and its channel widths. A key one
    /// store lacks does not distinguish, and two entities never bind to one.
    #[test]
    fn partitions_bind_by_session_fields_scans_feeds_and_widths() {
        let one = observed(vec![session("p", None)], vec![partition(0, &[0], &[0])]);
        assert_eq!(binds(&one, &one).expect("itself"), [PartitionId(0)]);

        // Same spectrum, another session.
        let other_project = observed(vec![session("q", None)], vec![partition(0, &[0], &[0])]);
        assert!(binds(&one, &other_project).is_err(), "another project");
        let two = observed(
            vec![session("p", Some("uid://A")), session("p", Some("uid://B"))],
            vec![partition(0, &[0], &[0]), partition(1, &[0], &[0])],
        );
        assert_eq!(
            binds(&two, &two).expect("sessions apart"),
            [PartitionId(0), PartitionId(1)]
        );
        let only_b = observed(
            vec![session("p", Some("uid://B"))],
            vec![partition(0, &[0], &[0])],
        );
        assert_eq!(
            binds(&only_b, &two).expect("a subset binds to its own session"),
            [PartitionId(1)]
        );
        assert!(
            binds(&two, &only_b).is_err(),
            "session A has no counterpart"
        );
        assert!(
            binds(&two, &one).is_err(),
            "two sessions told apart by their UIDs would collapse onto one"
        );
        assert_eq!(
            binds(&one, &only_b).expect("a UID one store lacks does not distinguish"),
            [PartitionId(0)]
        );

        // Same session and spectrum, split by field and by scan.
        let by_field = observed(
            vec![session("p", None)],
            vec![partition(0, &[0], &[0, 1]), partition(0, &[1], &[0, 1])],
        );
        let both_fields = observed(
            vec![session("p", None)],
            vec![partition(0, &[0, 1], &[0, 1])],
        );
        assert!(binds(&by_field, &both_fields).is_err(), "field split");
        assert!(binds(&both_fields, &by_field).is_err(), "field split");
        let field_one = observed(vec![session("p", None)], vec![partition(0, &[1], &[0, 1])]);
        assert_eq!(
            binds(&field_one, &by_field).expect("asymmetric subset"),
            [PartitionId(1)]
        );
        let by_scan = observed(
            vec![session("p", None)],
            vec![partition(0, &[0], &[0]), partition(0, &[0], &[1])],
        );
        assert_eq!(
            binds(&by_scan, &by_scan).expect("scans apart"),
            [PartitionId(0), PartitionId(1)]
        );
        let unscanned = observed(vec![session("p", None)], vec![partition(0, &[0], &[])]);
        assert!(
            binds(&by_scan, &unscanned).is_err(),
            "two scan partitions would collapse onto one without scans"
        );

        // Feeds distinguish only where both stores have them.
        let feeds = |pair: Option<[u32; 2]>| {
            let mut entry = partition(0, &[0], &[0]);
            entry.feeds = pair;
            entry
        };
        let feed_split = observed(
            vec![session("p", None)],
            vec![feeds(Some([0, 0])), feeds(Some([1, 1]))],
        );
        assert_eq!(
            binds(&feed_split, &feed_split).expect("feeds apart"),
            [PartitionId(0), PartitionId(1)]
        );
        assert!(
            binds(&feed_split, &one).is_err(),
            "two feed pairs would collapse onto a store without feeds"
        );
        let feed_one = observed(vec![session("p", None)], vec![feeds(Some([1, 1]))]);
        assert_eq!(
            binds(&feed_one, &feed_split).expect("feed"),
            [PartitionId(1)]
        );
        assert_eq!(
            binds(&feed_one, &one).expect("no feed axis"),
            [PartitionId(0)]
        );

        // Channel widths, bit for bit.
        let mut narrow = observed(vec![session("p", None)], vec![partition(0, &[0], &[0])]);
        narrow.partitions[0].channel_widths_hz[1] = 0.9e8;
        assert!(binds(&narrow, &one).is_err(), "another channel width");
    }

    fn antenna(station: &str, x: f64) -> AntennaEntry {
        AntennaEntry {
            name: station.to_string(),
            station: station.to_string(),
            position: MPosition::new_itrf(x, 0.0, 0.0),
            mount: "ALT-AZ".to_string(),
            dish_diameter: Quantity::new(25.0, "m").expect("quantity"),
            flagged: None,
        }
    }

    #[test]
    fn binding_matches_content_and_refuses_ambiguity() {
        let mut a = Catalogue {
            antennas: vec![antenna("W1", 1.0), antenna("W2", 2.0)],
            ..Catalogue::default()
        };
        let mut b = Catalogue {
            antennas: vec![antenna("W2", 2.0), antenna("W1", 1.0 + 1e-4)],
            ..Catalogue::default()
        };
        b.antennas[0].name = "renamed".to_string();
        let tolerance = BindingTolerance {
            position_m: 1e-3,
            direction_rad: 0.0,
        };
        let binding = a.bind_to(&b, &tolerance).expect("binds");
        assert_eq!(binding.antennas, vec![AntennaId(1), AntennaId(0)]);
        assert!(
            a.bind_to(&b, &BindingTolerance::EXACT).is_err(),
            "1e-4 m off"
        );
        b.antennas.push(antenna("W1", 1.0));
        assert!(
            a.bind_to(&b, &tolerance).is_err(),
            "two W1 within tolerance"
        );
        a.antennas.push(antenna("W9", 9.0));
        assert!(a.bind_to(&b, &tolerance).is_err(), "W9 matches nothing");
    }

    #[test]
    fn bind_to_handles_ra_wrap_poles_ephemeris_wgs84_scanless_and_reversed_windows() {
        use casa_core::measures::radial_velocity::RadialVelocityRef;
        use std::f64::consts::{FRAC_PI_2, PI, TAU};

        let tol = BindingTolerance {
            position_m: 1.0,
            direction_rad: 1e-12,
        };
        // RA 0 / 2pi wrap and near-pole great-circle separation.
        let c_ra0 = Catalogue {
            fields: vec![field(0.0)],
            ..Catalogue::default()
        };
        let c_ra_wrap = Catalogue {
            fields: vec![field(TAU - 1e-13)],
            ..Catalogue::default()
        };
        assert!(c_ra0.bind_to(&c_ra_wrap, &tol).is_ok());

        let mut pole_a = field(0.0);
        pole_a.phase_centre = MDirection::from_angles(0.0, FRAC_PI_2 - 1e-14, DirectionRef::J2000);
        let mut pole_b = field(PI);
        pole_b.phase_centre = MDirection::from_angles(PI, FRAC_PI_2 - 1e-14, DirectionRef::J2000);
        assert!(
            Catalogue {
                fields: vec![pole_a],
                ..Catalogue::default()
            }
            .bind_to(
                &Catalogue {
                    fields: vec![pole_b],
                    ..Catalogue::default()
                },
                &tol
            )
            .is_ok()
        );

        // Distinct ephemerides at (0, 0) never bind.
        let ephem = |name: &str, lon: f64| {
            Arc::new(
                FieldEphemeris::new(
                    name,
                    vec![59000.0, 59001.0],
                    vec![[lon, 0.1], [lon + 0.01, 0.1]],
                    DirectionRef::J2000,
                    vec![1.0e11, 1.0e11],
                    (vec![0.0, 0.0], RadialVelocityRef::GEO),
                )
                .expect("ephemeris"),
            )
        };
        let mut mars = field(0.0);
        mars.ephemeris = Some(ephem("Mars", 0.5));
        let mut jupiter = field(0.0);
        jupiter.ephemeris = Some(ephem("Jupiter", 2.0));
        assert!(
            Catalogue {
                fields: vec![mars.clone()],
                ..Catalogue::default()
            }
            .bind_to(
                &Catalogue {
                    fields: vec![jupiter],
                    ..Catalogue::default()
                },
                &BindingTolerance::EXACT
            )
            .is_err()
        );

        // WGS84 antennas separated by 0.5 rad (~3,185 km) do not match under 1 m tolerance.
        let mut wgs_a = antenna("A0", 0.0);
        wgs_a.position = MPosition::new_wgs84(0.0, 0.0, 0.0);
        let mut wgs_b = antenna("A0", 0.0);
        wgs_b.position = MPosition::new_wgs84(0.5, 0.5, 0.0);
        assert!(
            Catalogue {
                antennas: vec![wgs_a],
                ..Catalogue::default()
            }
            .bind_to(
                &Catalogue {
                    antennas: vec![wgs_b],
                    ..Catalogue::default()
                },
                &tol
            )
            .is_err()
        );

        // Scanless MSv4 (empty other.scans) binds cleanly against scanned MSv2.
        let scanned = observed(vec![session("p", None)], vec![partition(0, &[0], &[0])]);
        let scanless = Catalogue {
            fields: scanned.fields.clone(),
            scans: Vec::new(),
            observations: scanned.observations.clone(),
            partitions: vec![partition(0, &[0], &[])],
            ..Catalogue::default()
        };
        let bound = scanned
            .bind_to(&scanless, &BindingTolerance::EXACT)
            .expect("scanless MSv4 binds");
        assert!(bound.scans.is_empty());
        assert_eq!(bound.partitions, [PartitionId(0)]);

        // Reversed window with asymmetric per-channel effective_bandwidths_hz binds.
        let mut p_desc = partition(0, &[0], &[]);
        p_desc.frequencies_hz = vec![103.0e9, 102.0e9, 101.0e9];
        p_desc.channel_widths_hz = vec![-1.0e6, -2.0e6, -3.0e6];
        let mut p_asc = partition(0, &[0], &[]);
        p_asc.frequencies_hz = vec![101.0e9, 102.0e9, 103.0e9];
        p_asc.channel_widths_hz = vec![3.0e6, 2.0e6, 1.0e6];
        let cat_desc = Catalogue {
            fields: vec![field(0.0)],
            observations: vec![session("p", None)],
            windows: vec![WindowEntry {
                effective_bandwidths_hz: Some(vec![1.0e6, 2.0e6, 3.0e6]),
                ..WindowEntry::default()
            }],
            partitions: vec![p_desc],
            ..Catalogue::default()
        };
        let cat_asc = Catalogue {
            fields: vec![field(0.0)],
            observations: vec![session("p", None)],
            windows: vec![WindowEntry {
                effective_bandwidths_hz: Some(vec![3.0e6, 2.0e6, 1.0e6]),
                ..WindowEntry::default()
            }],
            partitions: vec![p_asc],
            ..Catalogue::default()
        };
        let rev_bound = cat_desc
            .bind_to(&cat_asc, &BindingTolerance::EXACT)
            .expect("reversed window binds");
        assert_eq!(rev_bound.channel_orders, [ChannelOrder::Reversed]);
    }
}
