// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MeasurementSet v2 adapter: MAIN rows assembled onto the time ×
//! baseline grid of their partition at opening, delivered as the batches
//! MSv4 holds natively.

pub(super) mod catalogue;
#[cfg(feature = "msv4")]
pub(super) mod creation_metadata;
mod cursor;
pub(super) mod held;
mod index;
pub(super) mod integrations;
mod main_rows;
mod metadata;
pub(super) mod packed;
mod pointing;
mod standard_scratch;
mod tiled_update;
pub(super) mod update;

#[cfg(feature = "msv4")]
pub(crate) use catalogue::{metres, radians};
pub use cursor::Msv2Cursor;
#[cfg(unix)]
pub(crate) use pointing::{POLYNOMIAL_TERMS, scan_rows};

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use casa_core::measures::{EpochRef, MjdHighPrec};
use casa_observation::{
    AccessRequest, AntennaId, BoundCursor, Catalogue, DataGroupEntry, Estimate, FieldId,
    FieldSelection, GroupKey, Grouping, NaturalBlocks, Observation, ObservationError,
    ObservationId, OrderedBaseline, PartitionEntry, PartitionEstimate, PartitionId,
    PointingRequest, PointingSeries, ProcessorId, Receptors, ResolvedRequest, Roles, ScanId,
    StateId, TimeBaselineGrid, Traversal, UvwFrame, WeightRequest, WeightRule, WeightSource,
    WindowId, times_per_batch,
};
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut};

use super::{OpenOptions, heap};
use crate::{MeasurementSet, MsError};
pub(in crate::observation_io) use held::{storage_bytes, table_opening_bytes};
use index::{Grid, Index, PartitionKey, ROWS_PER_CHUNK};
pub use main_rows::{
    MainRowKeys, Msv2ScanSample, Msv2ScanSamples, visit_msv2_main_rows, visit_msv2_scan_samples,
};

/// The most rows [`Msv2Observation::grid`] reads at once.
pub(crate) const GRID_READ_ROWS: usize = ROWS_PER_CHUNK;

fn storage(error: impl Into<MsError>) -> ObservationError {
    ObservationError::Storage(Box::new(error.into()))
}

fn table_error(error: casa_tables::TableError) -> ObservationError {
    storage(MsError::from(error))
}

fn invalid(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidStore {
        reason: reason.into(),
    }
}

/// Sentinel in [`GridView::cells`] marking a padded cell with no MAIN row.
pub(in crate::observation_io) const NO_GRID_ROW: u32 = index::NO_ROW;

/// Borrowed view of one partition's opening time × baseline grid.
pub(in crate::observation_io) struct GridView<'a> {
    pub(in crate::observation_io) times_s: &'a [f64],
    pub(in crate::observation_io) field_per_time: &'a [FieldId],
    pub(in crate::observation_io) scan_per_time: &'a [ScanId],
    pub(in crate::observation_io) baselines: &'a [OrderedBaseline],
    pub(in crate::observation_io) cells: &'a [u32],
    pub(in crate::observation_io) rows: usize,
}

/// One partition of the MeasurementSet: its rows on their grid.
#[derive(Debug)]
struct Partition {
    grid: Grid,
    /// The `STATE::OBS_MODE` its rows share; empty for rows without a
    /// state.
    obs_mode: String,
    /// Its `DATA_DESCRIPTION` row.
    data_description_id: u32,
    /// The `SPECTRAL_WINDOW` row of its data description.
    spectral_window_id: u32,
    /// Whether its weights are `WEIGHT_SPECTRUM` ([`has_content`] at its
    /// first row): CASA's iterator asks again at each new spectral window,
    /// on the first row it meets there.
    spectral_weights: bool,
}

/// An opened MeasurementSet v2 and its catalogue.
///
/// Opening reads MAIN's key columns in row chunks. It partitions by
/// XRADIO's data description, observing mode, observation and ephemeris
/// keys, by feed pair and processor, and by the opening's
/// [`PartitionScheme`](super::PartitionScheme). A field or scan conflict
/// at one time splits the affected partition by that key. Rows with
/// `STATE_ID` -1 have no intents here. XRADIO uses NumPy's negative
/// index and assigns them the last state's observing mode.
///
/// Each partition's rows occupy a time × ordered-baseline grid. The
/// `base` data group associates `DATA`, `FLAG`, weights and `UVW`.
/// [`OpenOptions::weight_spectrum_unsplit`] sets the extent whose first
/// row decides whether to read `WEIGHT_SPECTRUM` or `WEIGHT`. Antenna,
/// field and observation identities are the subtable rows. Scan identities
/// are the distinct `SCAN_NUMBER`s in ascending order.
///
/// Opening checks every unit and measure reference the batches rely on:
/// `TIME` and `TIME_CENTROID` share one fixed reference (a variable
/// reference is refused); the UVW convention is resolved to the phase
/// centres' frame ([`UvwFrame`]); positions,
/// diameters, angles and frequencies are in the units their types claim.
pub struct Msv2Observation {
    ms: MeasurementSet,
    catalogue: Arc<Catalogue>,
    partitions: Vec<Partition>,
    /// Each `STATE` row's `OBS_MODE`.
    state_modes: Vec<String>,
    /// The `STATE_ID`s MAIN's rows hold.
    main_states: BTreeSet<i32>,
    /// Whether MAIN's first row has `SIGMA_SPECTRUM` content: CASA's
    /// iterator asks once per MeasurementSet.
    spectral_sigmas: bool,
    spectrum_probe: SpectrumProbe,
    /// Every `FEED` row's receptors.
    feeds: catalogue::Feeds,
    /// Each data group's visibility column and its tile shape, read when
    /// the observation opened: an estimate does not read `table.dat` again,
    /// which an update session over the same MeasurementSet rewrites as it
    /// saves each batch.
    tile_shapes: Vec<(String, Option<Vec<usize>>)>,
    tile_read_bounds: metadata::TileReadBounds,
    options: OpenOptions,
    /// The most its open tables hold: their descriptions and keywords
    /// ([`held::opening_bytes`]) and the subtables' rows the opening loaded
    /// ([`held::read_bytes`]).
    tables_bytes: usize,
}

impl Msv2Observation {
    /// Open the MeasurementSet at `path` and read its catalogue.
    ///
    /// The tables stay open with casacore read locks, and their payload
    /// rows stay on disk: the typed column fills read only the selected
    /// cells, as the production selected-observation source does.
    ///
    /// # Errors
    ///
    /// When the MeasurementSet cannot be opened, a subtable the catalogue
    /// needs is missing or malformed, a unit or measure reference is
    /// outside the trial profile, or two rows still claim the same grid
    /// cell after partitioning by processor and resolving field and scan
    /// conflicts. The grid has no axis for repeated acquisitions.
    #[cfg(unix)]
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ObservationError> {
        Self::open_with(path, &OpenOptions::default())
    }

    /// [`Self::open`] with `options`.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    #[cfg(unix)]
    pub fn open_with(
        path: impl AsRef<Path>,
        options: &OpenOptions,
    ) -> Result<Self, ObservationError> {
        let described = held::opening_bytes(path.as_ref());
        let ms = MeasurementSet::open_retained_read(path).map_err(storage)?;
        Self::open_described_on(ms, options, described, false, None)
    }

    /// [`Self::open_with`], asking `grant` for the bytes the opening will
    /// hold before it allocates them: its tables' descriptions and keywords
    /// (bounded by their files), the rows of the subtables its catalogue is
    /// read from (a table loads every row on first touch and keeps them)
    /// and what is read from them, then its index (its chunk of MAIN's key
    /// columns, the survey and any additional split keys, at most one row's
    /// survey entries beyond what was granted, then the scans and the grids)
    /// and its partitions' entries. The totals asked for only grow, a few
    /// at a time; a caller that admits
    /// memory admits each increase. An error from `grant` refuses the
    /// opening with nothing more allocated.
    /// The spectral-weight probe inspects shapes without loading array values
    /// for stored arrays, forwarding chains with stored row maps and TaQL
    /// expressions whose shapes follow from their operands. Direct flag
    /// counts and masked flattening admit one selected Boolean cell and its
    /// reader workspace at a time. When a probe has no known staging
    /// bound, this entry point refuses it before reading the whole column
    /// or table. Ordinary [`Self::open_with`] retains the value fallback.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and whatever `grant` returns.
    #[cfg(unix)]
    pub fn open_granted(
        path: impl AsRef<Path>,
        options: &OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        let described = held::opening_bytes(path.as_ref());
        grant(described)?;
        let ms = MeasurementSet::open_retained_read(path).map_err(storage)?;
        Self::open_described_on(ms, options, described, false, Some(grant))
    }

    /// The entities `ms`'s subtables state, read as opening reads them:
    /// antennas, fields, windows, sources, states, processors and observing
    /// sessions, and the frame of every data group's UVW that MAIN's `UVW`
    /// keywords give. Scans and partitions, which MAIN's rows give, are
    /// empty. How a creation plan states what reopening its MeasurementSet
    /// gives.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], for the subtables.
    pub(crate) fn subtable_catalogue(
        ms: &MeasurementSet,
    ) -> Result<(Catalogue, UvwFrame), ObservationError> {
        let windows = metadata::read_windows(ms)?;
        let sources = metadata::read_sources(ms, windows.len())?;
        let catalogue::Fields {
            entries: fields,
            uvw_frame,
            ..
        } = catalogue::fields_and_uvw(ms, &sources.ids)?;
        let subtables = Catalogue {
            antennas: catalogue::read_antennas(ms)?,
            fields,
            scans: Vec::new(),
            observations: catalogue::read_observations(ms)?,
            partitions: Vec::new(),
            windows,
            sources: sources.entries,
            states: metadata::read_states(ms)?,
            processors: metadata::read_processors(ms)?,
        };
        Ok((subtables, uvw_frame))
    }

    /// [`Self::open_granted`] on `ms`, a MeasurementSet already open for a
    /// retained read ([`MeasurementSet::open_retained_read`]), so that a
    /// caller who reads MAIN's row count to admit the opening opens it once.
    /// The caller must admit [`Self::opening_table_bytes`] before opening
    /// `ms`; this method includes those bytes in each subsequent grant.
    ///
    /// # Errors
    ///
    /// As [`Self::open_granted`].
    pub fn open_granted_on(
        ms: MeasurementSet,
        options: &OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        let described = ms.path().map_or(0, held::opening_bytes);
        grant(described)?;
        Self::open_described_on(ms, options, described, false, Some(grant))
    }

    /// Open from table descriptions whose bytes the caller already admitted.
    /// Optional catalogue prefetch occurs only after the row memory grant.
    pub(super) fn open_described_on(
        ms: MeasurementSet,
        options: &OpenOptions,
        described: usize,
        prefetch_catalogue: bool,
        mut grant: Option<&mut dyn FnMut(usize) -> Result<(), ObservationError>>,
    ) -> Result<Self, ObservationError> {
        // Boolean reduction scratch dies before the next query or index
        // growth. Reuse the previous peak and never shrink an accepted grant.
        let spectrum_probe = if grant.is_some() {
            SpectrumProbe::Bounded
        } else {
            SpectrumProbe::AllowMaterialization
        };
        let mut peak = described;
        let mut observation = Self::from_measurement_set(
            ms,
            options,
            prefetch_catalogue,
            spectrum_probe,
            &mut |total| {
                let wanted = described.saturating_add(total);
                if wanted > peak
                    && let Some(admit) = grant.as_mut()
                {
                    admit(wanted)?;
                    peak = wanted;
                }
                Ok(())
            },
        )?;
        observation.tables_bytes += described;
        Ok(observation)
    }

    fn from_measurement_set(
        ms: MeasurementSet,
        options: &OpenOptions,
        prefetch_catalogue: bool,
        spectrum_probe: SpectrumProbe,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        // The rows the catalogue's readers load stay loaded while the
        // observation is open; the entities read from them copy at most as
        // much again.
        let tables = held::read_bytes(&ms);
        grant(2 * tables)?;
        if prefetch_catalogue {
            held::prefetch_catalogue_rows(&ms);
        }
        let antennas = catalogue::read_antennas(&ms)?;
        let feeds = catalogue::read_feeds(&ms)?;
        let windows = metadata::read_windows(&ms)?;
        let sources = metadata::read_sources(&ms, windows.len())?;
        let states = metadata::read_states(&ms)?;
        let processors = metadata::read_processors(&ms)?;
        let catalogue::Fields {
            entries: fields,
            ephemerides,
            uvw_frame,
        } = catalogue::fields_and_uvw(&ms, &sources.ids)?;
        let observations = catalogue::read_observations(&ms)?;
        let main = ms.main_table();
        let time_scale = catalogue::time_scale(main)?;
        let read = 2 * tables + catalogue::setups_bytes(&ms)?;
        grant(read)?;
        let setups = catalogue::spectral_setups(&ms, options.visibility_frequency_frame)?;
        let modes = catalogue::read_state_modes(&ms)?;
        let spectral_sigmas =
            has_content(main, "SIGMA_SPECTRUM", 0, spectrum_probe, &mut |scratch| {
                grant(read.saturating_add(scratch))
            })?;
        let mut indexed = 0;
        let index = Index::build(
            main,
            options.partition_scheme,
            (&modes, &ephemerides),
            ROWS_PER_CHUNK,
            &mut |total| {
                grant(read + total)?;
                indexed = total;
                Ok(())
            },
        )?;
        let described = (feeds.largest_receptors_bytes(), antennas.len());
        // The spectral name is longer than the scalar one, so it bounds
        // either choice without reading each partition's first cell twice.
        let groups = data_groups(main, true, uvw_frame);
        let entries_bytes: usize = index
            .partitions
            .iter()
            .map(|partition| entry_bytes(partition, &setups, &groups, described))
            .sum();
        grant(read + indexed + entries_bytes)?;
        // A shape is a hint for an estimate's natural blocks: a header that
        // cannot be read leaves its group the hint's fallback, as a column
        // without tiles has, and refuses nothing until the group is read.
        let tile_shapes = visibility_columns(main)
            .map(|(_, column)| {
                let shape = main.array_column_tile_shape(column);
                (column.to_string(), shape.ok().flatten())
            })
            .collect();
        let tile_read_bounds = metadata::TileReadBounds::new(main);
        let opening = read + indexed + entries_bytes + tile_read_bounds.held_bytes();
        grant(opening)?;
        let mut partitions = Vec::new();
        let mut entries = Vec::new();
        let Index {
            partitions: indexed_grids,
            scans,
            states: main_states,
        } = index;
        let mut grids = indexed_grids.into_iter();
        let mut spectral_weights = false;
        let mut remaining_in_weight_group = 0;
        while let Some((key, grid)) = grids.next() {
            if remaining_in_weight_group == 0 {
                let (row, siblings) = weight_probe_row(
                    &key,
                    &grid,
                    grids.as_slice(),
                    options.weight_spectrum_unsplit,
                );
                spectral_weights = has_content(
                    main,
                    "WEIGHT_SPECTRUM",
                    row,
                    spectrum_probe,
                    &mut |scratch| grant(opening.saturating_add(scratch)),
                )?;
                remaining_in_weight_group = siblings;
            } else {
                remaining_in_weight_group -= 1;
            }
            let data_description_id = u32::try_from(key.data_description)
                .ok()
                .filter(|row| (*row as usize) < setups.len())
                .ok_or_else(|| {
                    invalid(format!(
                        "DATA_DESC_ID {} is not in DATA_DESCRIPTION",
                        key.data_description
                    ))
                })?;
            let setup = &setups[data_description_id as usize];
            let observation = u32::try_from(key.observation)
                .ok()
                .filter(|id| (*id as usize) < observations.len())
                .map(ObservationId)
                .ok_or_else(|| {
                    invalid(format!(
                        "OBSERVATION_ID {} is not in OBSERVATION",
                        key.observation
                    ))
                })?;
            let feed = |feed: i32| {
                u32::try_from(feed).map_err(|_| invalid(format!("negative feed {feed}")))
            };
            let receptors = partition_receptors(
                &feeds,
                &grid.baselines,
                key.feeds,
                setup.spectral_window_id as i32,
            )?;
            let feeds = [feed(key.feeds[0])?, feed(key.feeds[1])?];
            // A state or processor a row names that its table does not hold
            // (CASA's simulator writes PROCESSOR_ID 0 without a row) has no
            // entry.
            let known = |id: i32, rows: usize| usize::try_from(id).ok().filter(|id| *id < rows);
            let partition_states = grid
                .states
                .iter()
                .filter_map(|state| known(*state, states.len()))
                .map(|state| StateId(state as u32))
                .collect();
            let processor = known(key.processor, processors.len())
                .map(|processor| ProcessorId(processor as u32));
            entries.push(PartitionEntry {
                spectral_window: setup.spectral_window.clone(),
                frequencies_hz: setup.frequencies_hz.clone(),
                frequency_frame: setup.frequency_frame,
                channel_widths_hz: setup.channel_widths_hz.clone(),
                correlations: setup.correlations.clone(),
                intents: catalogue::intents(key.obs_mode),
                observation,
                feeds: Some(feeds),
                fields: super::distinct(&grid.field_per_time),
                scans: super::distinct(&grid.scan_per_time),
                baselines: grid.baselines.clone(),
                time_scale,
                time_origin: MjdHighPrec::new(0.0, 0.0),
                data_groups: data_groups(main, spectral_weights, uvw_frame),
                receptors,
                window: WindowId(setup.spectral_window_id),
                states: partition_states,
                processor,
            });
            partitions.push(Partition {
                grid,
                obs_mode: key.obs_mode.to_owned(),
                data_description_id,
                spectral_window_id: setup.spectral_window_id,
                spectral_weights,
            });
        }
        drop(grids);
        if let Some((antenna, feed, window)) = feeds.varying(&catalogue::feed_reads(&entries)) {
            tracing::warn!(
                "FEED states receptors that vary in time (first for antenna {antenna}, feed \
                 {feed}, window {window}); the last row of each antenna, feed and window is \
                 used, as casacore's MSIter uses it"
            );
        }
        Ok(Self {
            catalogue: Arc::new(Catalogue {
                antennas,
                fields,
                scans,
                observations,
                partitions: entries,
                windows,
                sources: sources.entries,
                states,
                processors,
            }),
            partitions,
            state_modes: modes,
            main_states,
            spectral_sigmas,
            spectrum_probe,
            feeds,
            tile_shapes,
            tile_read_bounds,
            options: options.clone(),
            tables_bytes: tables,
            ms,
        })
    }

    /// The catalogue.
    #[must_use]
    pub fn catalogue(&self) -> &Arc<Catalogue> {
        &self.catalogue
    }

    /// The MeasurementSet it reads.
    pub(crate) fn into_measurement_set(self) -> MeasurementSet {
        self.ms
    }

    /// The `SPECTRAL_WINDOW` row of partition `id`'s data description:
    /// the identifier XRADIO's converter names an MSv2's spectral window by
    /// (`NAME_<id>`), which the format-neutral catalogue does not carry.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn spectral_window_id(&self, id: PartitionId) -> u32 {
        self.partitions[id.0 as usize].spectral_window_id
    }

    /// The `DATA_DESCRIPTION` row of partition `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn data_description_id(&self, id: PartitionId) -> u32 {
        self.partitions[id.0 as usize].data_description_id
    }

    /// The `ARRAY_ID` the rows of partition `id` share, or `None` when they
    /// hold several: the partition key, XRADIO's, has no array. CASA's
    /// imaging iterator orders its buffers by `ARRAY_ID` first.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn array_id(&self, id: PartitionId) -> Option<i32> {
        self.partitions[id.0 as usize].grid.array
    }

    /// The `ARRAY_ID` of each MAIN row of `rows`, into `arrays` (cleared
    /// first, then one value a row): what a consumer reads for a partition
    /// whose rows hold several arrays ([`Self::array_id`]).
    ///
    /// # Errors
    ///
    /// When MAIN's `ARRAY_ID` cannot be read.
    pub fn array_ids(&self, rows: &[usize], arrays: &mut Vec<i32>) -> Result<(), ObservationError> {
        arrays.clear();
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(
                rows,
                &mut [RequiredScalarColumnDestination::new(
                    "ARRAY_ID",
                    RequiredScalarColumnValuesMut::Int32(arrays),
                )],
            )
            .map_err(table_error)
    }

    /// The `STATE::OBS_MODE` the rows of partition `id` share: partitions
    /// are keyed by the whole string, so two modes listing the same intents
    /// in another order are two partitions. Empty for the rows without a
    /// state.
    #[must_use]
    pub fn obs_mode(&self, id: PartitionId) -> &str {
        &self.partitions[id.0 as usize].obs_mode
    }

    /// The `OBS_MODE` a row of `STATE_ID` `state` is partitioned by: its
    /// `STATE` row's, or empty for -1 or a state beyond `STATE`.
    #[must_use]
    pub fn state_mode(&self, state: i32) -> &str {
        usize::try_from(state)
            .ok()
            .and_then(|row| self.state_modes.get(row))
            .map_or("", String::as_str)
    }

    /// The `STATE_ID`s MAIN's rows hold, -1 and those beyond `STATE`
    /// included.
    #[must_use]
    pub fn main_states(&self) -> &BTreeSet<i32> {
        &self.main_states
    }

    /// The bytes opening a MeasurementSet of `main_rows` MAIN rows holds
    /// when its grids are full and its times hold a few rows each: a cell
    /// and eight bytes of time tables per row, and one chunk of key
    /// columns. Padding cells, which only opening finds, and times of one
    /// or two rows hold more, which [`Self::open_granted`] asks for before
    /// it allocates them.
    #[must_use]
    pub const fn opening_bytes(main_rows: usize) -> usize {
        let chunk = if main_rows < index::ROWS_PER_CHUNK {
            main_rows
        } else {
            index::ROWS_PER_CHUNK
        };
        main_rows * (size_of::<u32>() + size_of::<f64>()) + chunk * index::CHUNK_ROW_BYTES
    }

    /// Bound the table descriptions and keywords loaded when `path` opens.
    #[must_use]
    pub fn opening_table_bytes(path: &Path) -> usize {
        held::opening_bytes(path)
    }

    /// The tables, index and catalogue retained while this observation is open.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        let partitions = self.partitions.capacity() * size_of::<Partition>()
            + self
                .partitions
                .iter()
                .map(|partition| {
                    partition.obs_mode.capacity()
                        + partition.grid.states.capacity() * size_of::<i32>()
                })
                .sum::<usize>();
        let states = super::heap::strings(&self.state_modes) + self.main_states.len() * 128;
        let tiles = self.tile_shapes.capacity() * size_of::<(String, Option<Vec<usize>>)>()
            + self
                .tile_shapes
                .iter()
                .map(|(name, shape)| {
                    name.capacity()
                        + shape
                            .as_ref()
                            .map_or(0, |shape| shape.capacity() * size_of::<usize>())
                })
                .sum::<usize>();
        self.tables_bytes
            + self.index_bytes()
            + super::heap::catalogue_bytes(&self.catalogue)
            + self.feeds.held_bytes()
            + partitions
            + states
            + tiles
            + self.tile_read_bounds.held_bytes()
    }

    /// MAIN's rows when the observation opened.
    pub(in crate::observation_io) fn main_rows(&self) -> usize {
        self.ms.main_table().row_count()
    }

    /// The MeasurementSet's path.
    pub(in crate::observation_io) fn path(&self) -> Result<&Path, ObservationError> {
        self.ms
            .path()
            .ok_or_else(|| invalid("the MeasurementSet has no path to write back to"))
    }

    /// Bytes the opening's index holds while the observation is open: each
    /// partition's grid, a MAIN row number per cell with its time and
    /// baseline tables.
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        self.partitions
            .iter()
            .map(|partition| {
                let grid = &partition.grid;
                grid.cells.capacity() * size_of::<u32>()
                    + grid.times_s.capacity() * size_of::<f64>()
                    + grid.field_per_time.capacity() * size_of::<FieldId>()
                    + grid.scan_per_time.capacity() * size_of::<ScanId>()
                    + grid.baselines.capacity() * size_of::<OrderedBaseline>()
            })
            .sum()
    }

    /// The most its open tables hold while it is open: their descriptions
    /// and keywords ([`held::opening_bytes`]) and the rows of the subtables
    /// its catalogue was read from ([`held::read_bytes`]).
    pub(crate) fn tables_bytes(&self) -> usize {
        self.tables_bytes
    }

    /// Borrow partition `id`'s opening grid without allocating or binary searching.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub(in crate::observation_io) fn grid_view(&self, id: PartitionId) -> GridView<'_> {
        let grid = &self.partitions[id.0 as usize].grid;
        GridView {
            times_s: &grid.times_s,
            field_per_time: &grid.field_per_time,
            scan_per_time: &grid.scan_per_time,
            baselines: &grid.baselines,
            cells: &grid.cells,
            rows: grid.rows,
        }
    }

    /// The MAIN row partition `id` holds at `time_s` (MAIN `TIME`, seconds
    /// from MJD 0, as its batches deliver it) on `baseline`; `None` where
    /// its grid is padded or the partition has no such time or baseline.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn main_row(&self, id: PartitionId, time_s: f64, baseline: OrderedBaseline) -> Option<u32> {
        let grid = &self.partitions[id.0 as usize].grid;
        let time = grid
            .times_s
            .binary_search_by(|stored| stored.total_cmp(&time_s))
            .ok()?;
        let baseline = grid.baselines.binary_search(&baseline).ok()?;
        let row = grid.cells[time * grid.baselines.len() + baseline];
        (row != index::NO_ROW).then_some(row)
    }

    /// The lowest physical MAIN row at `time_s` in partition `id`, or
    /// `None` when the partition has no such time. This borrows the opened
    /// row index and allocates no storage.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn first_main_row_at_time(&self, id: PartitionId, time_s: f64) -> Option<u32> {
        let grid = &self.partitions[id.0 as usize].grid;
        let time = grid
            .times_s
            .binary_search_by(|stored| stored.total_cmp(&time_s))
            .ok()?;
        grid.cells(time..time + 1)
            .iter()
            .copied()
            .filter(|row| *row != index::NO_ROW)
            .min()
    }

    /// Whether the MAIN row partition `id` holds at `time_s` on `baseline`
    /// ([`Self::main_row`]) is row-flagged (`FLAG_ROW`); `None` where no
    /// row fills the cell. The batches fold `FLAG_ROW` into every value's
    /// flag, as an MSv4 holds no row flags; this states the row flag itself,
    /// for a consumer that follows CASA's use of it, such as AW
    /// projection's reference time (CASA `getPA`), where a row whose flags
    /// are all set but whose `FLAG_ROW` is not still counts.
    ///
    /// # Errors
    ///
    /// When MAIN's `FLAG_ROW` cannot be read.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    pub fn row_flagged(
        &self,
        id: PartitionId,
        time_s: f64,
        baseline: OrderedBaseline,
    ) -> Result<Option<bool>, ObservationError> {
        let Some(row) = self.main_row(id, time_s, baseline) else {
            return Ok(None);
        };
        let mut flagged = Vec::with_capacity(1);
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(
                &[row as usize],
                &mut [RequiredScalarColumnDestination::new(
                    "FLAG_ROW",
                    RequiredScalarColumnValuesMut::Bool(&mut flagged),
                )],
            )
            .map_err(table_error)?;
        Ok(flagged.first().copied())
    }

    /// Antenna `antenna`'s receptors through feed `feed` in spectral window
    /// `window`, whatever feeds MAIN's rows name: the window's own `FEED`
    /// rows, else the rows for every window (-1), the last where `FEED`
    /// varies in time; `None` without either. These are what casacore's
    /// `MSIter::setFeedInfo` gives its iterator (`receptorAngles`) wherever
    /// `FEED`'s rows are all for every window or all name windows; where
    /// the two kinds stand together, a window without its own row keeps
    /// `MSIter`'s previous window's angles, and here takes the rows for
    /// every window (`docs/CASA (C++) bugs.md`). CASA's AW projection reads
    /// feed 0's (`feed_pa`: `receptorAngles().xyPlane(0)`), where a
    /// partition's receptors are those of the feeds its rows name.
    #[must_use]
    pub fn feed_receptors(
        &self,
        antenna: AntennaId,
        feed: i32,
        window: WindowId,
    ) -> Option<&Receptors> {
        let antenna = i32::try_from(antenna.0).ok()?;
        let window = i32::try_from(window.0).ok()?;
        self.feeds.receptors(antenna, feed, window)
    }

    /// The earliest MAIN `TIME` of any row, in seconds as stored; `None`
    /// when MAIN has no row. CASA's tclean images a list of MeasurementSets
    /// in the order of their earliest `TIME` (`mslisthelper.sort_mslist`).
    #[must_use]
    pub fn earliest_time_s(&self) -> Option<f64> {
        self.partitions
            .iter()
            .filter_map(|partition| partition.grid.times_s.first().copied())
            .reduce(f64::min)
    }

    /// The first MAIN row of partition `id`, `None` when it holds none:
    /// XRADIO's converter numbers an MSv2's partitions in the order their
    /// first rows appear.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub fn first_row(&self, id: PartitionId) -> Option<u32> {
        self.partitions[id.0 as usize]
            .grid
            .cells
            .iter()
            .copied()
            .filter(|row| *row != index::NO_ROW)
            .min()
    }

    /// The `STATE_ID`s partition `id`'s rows hold, ascending: -1 and those
    /// beyond `STATE` included, which its catalogue entry's states leave
    /// out.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    pub(crate) fn row_states(&self, id: PartitionId) -> &[i32] {
        &self.partitions[id.0 as usize].grid.states
    }

    /// The `STATE_ID` of each cell of partition `id`'s grid at times
    /// `times` (positions on it), in its batches' sample order (time, then
    /// baseline), into `states`; `rows` is scratch. A padded cell takes the
    /// state of its time's first row (every time holds one), so a row
    /// written for it keeps its partition. A batch of those times holds
    /// `states.len()` samples.
    ///
    /// # Errors
    ///
    /// Times beyond the grid, or a failed read.
    pub(crate) fn cell_states_into(
        &self,
        id: PartitionId,
        times: Range<usize>,
        (rows, states): (&mut Vec<usize>, &mut Vec<i32>),
    ) -> Result<(), ObservationError> {
        let grid = &self.partitions[id.0 as usize].grid;
        if times.end > grid.times_s.len() {
            return Err(invalid(format!(
                "times {times:?} of a grid of {} times",
                grid.times_s.len()
            )));
        }
        let cells = grid.cells(times);
        rows.clear();
        rows.extend(
            cells
                .iter()
                .filter(|&&row| row != index::NO_ROW)
                .map(|&row| row as usize),
        );
        states.clear();
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(
                rows.as_slice(),
                &mut [RequiredScalarColumnDestination::new(
                    "STATE_ID",
                    RequiredScalarColumnValuesMut::Int32(states),
                )],
            )
            .map_err(table_error)?;
        // Spread the rows' states over the cells, last first, so each is
        // read before its place is written.
        let per_time = grid.baselines.len();
        let mut read = states.len();
        states.resize(cells.len(), -1);
        for (time, cells) in cells.chunks(per_time.max(1)).enumerate().rev() {
            let held = cells.iter().filter(|row| **row != index::NO_ROW).count();
            let first = if held == 0 { -1 } else { states[read - held] };
            for (baseline, row) in cells.iter().enumerate().rev() {
                states[time * per_time + baseline] = if *row == index::NO_ROW {
                    first
                } else {
                    read -= 1;
                    states[read]
                };
            }
        }
        Ok(())
    }

    /// The MeasurementSet.
    #[must_use]
    pub fn measurement_set(&self) -> &MeasurementSet {
        &self.ms
    }

    /// Bound the rows loaded when preserving the original POINTING table.
    pub(crate) fn pointing_loaded_bytes(&self) -> usize {
        self.ms
            .subtable(crate::SubtableId::Pointing)
            .map_or(0, held::loaded_bytes)
    }

    /// The time scale of MAIN `TIME` (every partition's).
    #[must_use]
    pub fn time_scale(&self) -> EpochRef {
        self.catalogue
            .partitions
            .first()
            .map_or(EpochRef::UTC, |partition| partition.time_scale)
    }

    fn partition(
        &self,
        id: PartitionId,
    ) -> Result<(&Partition, &PartitionEntry), ObservationError> {
        match (
            self.partitions.get(id.0 as usize),
            self.catalogue.partitions.get(id.0 as usize),
        ) {
            (Some(partition), Some(entry)) => Ok((partition, entry)),
            _ => Err(ObservationError::InvalidRequest {
                reason: format!("no partition {id:?}"),
            }),
        }
    }

    #[cfg(unix)]
    pub(super) fn calibration_fields_and_scans(&self, id: PartitionId) -> (&[FieldId], &[ScanId]) {
        let grid = &self.partitions[id.0 as usize].grid;
        (&grid.field_per_time, &grid.scan_per_time)
    }

    /// What `request` costs on partition `id`, from the grid and the tile
    /// shape: every MSv2 role is a required column, so binding refuses
    /// nothing the request can ask for beyond the request's own
    /// consistency.
    fn estimate_partition(
        &self,
        request: &AccessRequest,
        id: PartitionId,
    ) -> Result<(PartitionEstimate, ResolvedRequest), ObservationError> {
        let (partition, entry) = self.partition(id)?;
        let resolved = request.resolve(
            entry,
            &partition.grid.times_s,
            &partition.grid.field_per_time,
        )?;
        let roles = request.roles;
        let spectral_sigmas =
            if roles.weights && matches!(request.weights, WeightRequest::Observed { .. }) {
                has_content(
                    self.measurement_set().main_table(),
                    "SIGMA_SPECTRUM",
                    partition.grid.first_time_row(),
                    self.spectrum_probe,
                    &mut |_| Ok(()),
                )?
            } else {
                self.spectral_sigmas
            };
        let weights = weight_source(
            request.weights,
            &entry.data_groups[resolved.data_group],
            partition.spectral_weights,
            spectral_sigmas,
        );
        let per_channel = weights.per_channel;
        let channels = request.channels.len();
        let group = &entry.data_groups[resolved.data_group];
        let (delivered, stored) = (
            resolved.correlations.products(entry).len(),
            entry.correlations.len(),
        );
        let scalars = [roles.time_centroid, roles.interval, roles.exposure]
            .into_iter()
            .filter(|wanted| *wanted)
            .count();
        let bytes_per_sample = roles.sample_bytes(channels, delivered, per_channel, scalars);
        let grid = &partition.grid;
        // The cursor's scratch: each present row's number, sample, FLAG_ROW
        // and time auxiliaries; and, when a subset is delivered, every stored
        // product of the cube roles, read before the delivered ones are
        // gathered. Padding needs none: rows are spread in place.
        let gathered = Roles {
            uvw: false,
            ..roles
        };
        let scratch_bytes_per_sample = 2 * size_of::<usize>()
            + usize::from(roles.flags)
            + 8 * scalars
            + if roles.values && group.visibilities == "FLOAT_DATA" {
                channels * stored * size_of::<f32>()
            } else {
                0
            }
            + if resolved.correlations.indices().is_some() {
                gathered.sample_bytes(channels, stored, per_channel, 0)
            } else {
                0
            };
        let per_sample = |correlations: usize| {
            usize::from(roles.values) * channels * correlations
                + usize::from(roles.flags) * channels * correlations
                + usize::from(roles.weights)
                    * if per_channel {
                        channels * correlations
                    } else {
                        correlations
                    }
                + usize::from(roles.uvw) * 3
                + scalars
        };
        let (times, baselines) = (resolved.times.len(), grid.baselines.len());
        // The selection's rows: its cells that a row fills, counted at
        // opening for the whole grid.
        let cells = times * baselines;
        let rows = if times == grid.times_s.len() {
            grid.rows
        } else {
            resolved
                .times
                .runs()
                .iter()
                .map(|run| {
                    grid.cells(run.clone())
                        .iter()
                        .filter(|row| **row != index::NO_ROW)
                        .count()
                })
                .sum()
        };
        let bytes_per_time = roles.time_bytes(0);
        let times_per_batch = times_per_batch(
            request.batch_bytes,
            baselines * (bytes_per_sample + scratch_bytes_per_sample) + bytes_per_time,
            times,
        )?;
        let tile = self
            .tile_shapes
            .iter()
            .find(|(column, _)| *column == group.visibilities)
            .and_then(|(_, shape)| shape.clone());
        let io_staging_bytes = if rows == 0 {
            0
        } else {
            self.tile_read_bounds
                .staging_bytes(group, roles, &weights)?
        };
        let estimate = PartitionEstimate {
            partition: id,
            times,
            time_runs: resolved.times.clone(),
            weights: roles.weights.then_some(weights),
            baselines,
            bytes_per_sample,
            bytes_per_time,
            scratch_bytes_per_sample,
            chunk_row_cache_bytes: 0,
            io_staging_bytes,
            decode_lane_bytes: io_staging_bytes,
            times_per_batch,
            batches: if times_per_batch == 0 {
                0
            } else {
                resolved.times.blocks(times_per_batch).count()
            },
            decode_units: rows,
            decoded_elements: rows * per_sample(stored),
            selected_elements: rows * per_sample(delivered),
            natural_blocks: match tile.as_deref() {
                // A cell tile is [correlation, channel, rows].
                Some([_, channels, rows, ..]) => NaturalBlocks {
                    times: (*rows / baselines.max(1)).max(1),
                    channels: *channels,
                },
                _ => NaturalBlocks {
                    times: 1,
                    channels: entry.frequencies_hz.len(),
                },
            },
            padded_fraction: if cells == 0 {
                0.0
            } else {
                1.0 - rows as f64 / cells as f64
            },
        };
        Ok((estimate, resolved))
    }

    /// What `request` costs ([`Observation::estimate`]).
    ///
    /// # Errors
    ///
    /// When the request names an unknown partition, data group, channel or
    /// correlation product, or budgets less than one time.
    pub fn estimate(&self, request: &AccessRequest) -> Result<Estimate, ObservationError> {
        Ok(Estimate {
            partitions: request
                .partitions
                .iter()
                .map(|&id| Ok(self.estimate_partition(request, id)?.0))
                .collect::<Result<_, ObservationError>>()?,
        })
    }

    /// Bind a traversal of `request`: one cursor per partition, whole times
    /// per batch ([`Observation::bind_read`]).
    ///
    /// # Errors
    ///
    /// As [`Self::estimate`].
    pub fn bind_read(&self, request: &AccessRequest) -> Result<Traversal<'_>, ObservationError> {
        let bound = request
            .partitions
            .iter()
            .map(|&id| self.estimate_partition(request, id))
            .collect::<Result<Vec<_>, _>>()?;
        let estimate = Estimate {
            partitions: bound.iter().map(|(estimate, _)| estimate.clone()).collect(),
        };
        let cursors = bound
            .into_iter()
            .map(|(estimate, resolved)| {
                Msv2Cursor::bind(self, request, estimate, resolved)
                    .map(|cursor| Box::new(cursor) as BoundCursor<'_>)
            })
            .collect::<Result<_, _>>()?;
        Ok(Traversal::new(cursors, estimate))
    }

    /// Partition `id`'s grid ([`Observation::grid`]): its times, fields and
    /// scans from the opening index, and the one `INTERVAL` of its rows,
    /// read in chunks of at most 262,144 rows. Padding has no
    /// row, so no interval.
    ///
    /// # Errors
    ///
    /// As [`Observation::grid`].
    pub fn grid(
        &self,
        id: PartitionId,
        data_group: &str,
    ) -> Result<TimeBaselineGrid, ObservationError> {
        let (partition, entry) = self.partition(id)?;
        if entry.data_group(data_group).is_none() {
            return Err(ObservationError::InvalidRequest {
                reason: format!("no data group {data_group} in {id:?}"),
            });
        }
        let grid = &partition.grid;
        let mut rows = grid
            .cells
            .iter()
            .filter(|&&row| row != index::NO_ROW)
            .map(|&row| row as usize);
        let main = self.ms.main_table();
        let mut interval = None;
        let mut chunk = Vec::with_capacity(GRID_READ_ROWS.min(grid.cells.len()));
        let mut values = Vec::with_capacity(chunk.capacity());
        loop {
            chunk.clear();
            chunk.extend(rows.by_ref().take(GRID_READ_ROWS));
            if chunk.is_empty() {
                break;
            }
            values.clear();
            main.required_scalar_columns_for_rows_into(
                &chunk,
                &mut [RequiredScalarColumnDestination::new(
                    "INTERVAL",
                    RequiredScalarColumnValuesMut::Float64(&mut values),
                )],
            )
            .map_err(table_error)?;
            for value in &values {
                if *interval.get_or_insert(*value) != *value {
                    return Err(ObservationError::Unsupported {
                        what: "a grid with more than one integration interval",
                    });
                }
            }
        }
        Ok(TimeBaselineGrid {
            baselines: grid.baselines.clone(),
            time_scale: entry.time_scale,
            time_origin: entry.time_origin,
            times_s: grid.times_s.clone(),
            field_per_time: grid.field_per_time.clone(),
            scan_per_time: grid.scan_per_time.clone(),
            interval_s: interval.ok_or_else(|| ObservationError::InvalidRequest {
                reason: format!("{id:?} has no rows"),
            })?,
        })
    }
}

/// The most partition `(key, grid)`'s catalogue entry holds before it is
/// built: its setup's copy, observing mode, intents, fields and scans
/// (at most one of each per time), baselines, states and data groups
/// (`groups`), and the receptors of each antenna its baselines name,
/// `antennas` at most, each at most `receptors` bytes.
fn entry_bytes(
    (key, grid): &(index::PartitionKey<'_>, index::Grid),
    setups: &[catalogue::SpectralSetup],
    groups: &[DataGroupEntry],
    (receptors, antennas): (usize, usize),
) -> usize {
    let setup = usize::try_from(key.data_description)
        .ok()
        .and_then(|row| setups.get(row))
        .map_or(0, catalogue::SpectralSetup::heap_bytes);
    let (intents, scratch) = catalogue::intent_list_bytes(catalogue::mode_intents(key.obs_mode));
    let groups: usize = groups
        .iter()
        .map(|group| size_of::<DataGroupEntry>() + heap::group_bytes(group))
        .sum();
    let receptor_count = (2 * grid.baselines.len()).min(antennas);
    size_of::<PartitionEntry>()
        + setup
        + key.obs_mode.len()
        + intents
        + scratch
        + (grid.field_per_time.len() + grid.scan_per_time.len()) * size_of::<u32>()
        + size_of_val(grid.baselines.as_slice())
        + grid.states.len() * size_of::<StateId>()
        + groups
        + casa_core::memory::btree_node_bytes::<AntennaId, Receptors>(receptor_count)
        + receptor_count * receptors
}

/// The receptors of each antenna `baselines` name, through the feed pair
/// `feeds` (`FEED1` for the first antenna, `FEED2` for the second) in
/// spectral window `window`; an antenna named through two feeds must have
/// the same receptors through both.
fn partition_receptors(
    feeds: &catalogue::Feeds,
    baselines: &[OrderedBaseline],
    pair: [i32; 2],
    window: i32,
) -> Result<BTreeMap<AntennaId, Receptors>, ObservationError> {
    let mut receptors = BTreeMap::new();
    for baseline in baselines {
        for (antenna, feed) in [(baseline.antenna1, pair[0]), (baseline.antenna2, pair[1])] {
            let id = i32::try_from(antenna.0).map_err(|_| invalid("an antenna beyond i32"))?;
            let Some(own) = feeds.receptors(id, feed, window) else {
                continue;
            };
            if receptors
                .insert(antenna, own.clone())
                .is_some_and(|known| &known != own)
            {
                return Err(ObservationError::Unsupported {
                    what: "an MSv2 antenna with different receptors through its two feeds",
                });
            }
        }
    }
    Ok(receptors)
}

impl Observation for Msv2Observation {
    fn catalogue(&self) -> &Arc<Catalogue> {
        &self.catalogue
    }

    fn estimate(&self, request: &AccessRequest) -> Result<Estimate, ObservationError> {
        Msv2Observation::estimate(self, request)
    }

    fn bind_read(&self, request: &AccessRequest) -> Result<Traversal<'_>, ObservationError> {
        Msv2Observation::bind_read(self, request)
    }

    fn grid(
        &self,
        id: PartitionId,
        data_group: &str,
    ) -> Result<TimeBaselineGrid, ObservationError> {
        Msv2Observation::grid(self, id, data_group)
    }

    fn pointing(&self, request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
        self.read_pointing(request, false)
    }

    fn aw_pointing(&self, request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
        self.read_pointing(request, true)
    }

    fn pointing_bytes(&self) -> Result<usize, ObservationError> {
        Ok(self.pointing_bound()?.0)
    }

    fn group_keys(
        &self,
        id: PartitionId,
        data_group: &str,
        grouping: Grouping,
        fields: &FieldSelection,
    ) -> Result<Option<Vec<Option<GroupKey>>>, ObservationError> {
        let (partition, entry) = self.partition(id)?;
        if entry.data_group(data_group).is_none() {
            return Err(ObservationError::InvalidRequest {
                reason: format!("{id:?} has no data group {data_group}"),
            });
        }
        let grid = &partition.grid;
        super::grouping::group_keys(
            id,
            grouping,
            &grid.times_s,
            &grid.field_per_time,
            Some(&grid.scan_per_time),
            fields,
        )
    }
}

/// What the weights role of data group `group` delivers under `request`,
/// on a MAIN with or without `WEIGHT_SPECTRUM` and `SIGMA_SPECTRUM`: the
/// group's stored weights, or 1/σ² from `SIGMA_SPECTRUM` when MAIN has both
/// it and `WEIGHT_SPECTRUM` (CASA's rule, `VisBufferImpl2`), else from
/// `SIGMA`. Every MSv2 has `SIGMA`, so no fallback is taken.
fn weight_source(
    request: WeightRequest,
    group: &DataGroupEntry,
    spectral_weights: bool,
    spectral_sigmas: bool,
) -> WeightSource {
    match request {
        WeightRequest::Stored => WeightSource {
            rule: WeightRule::Stored,
            variable: group.weights.clone(),
            per_channel: spectral_weights,
        },
        WeightRequest::InverseSigmaSquared { .. } | WeightRequest::Observed { .. } => {
            let per_channel = spectral_sigmas
                && (spectral_weights || matches!(request, WeightRequest::Observed { .. }));
            WeightSource {
                rule: WeightRule::InverseSigmaSquared,
                variable: if per_channel {
                    "SIGMA_SPECTRUM"
                } else {
                    "SIGMA"
                }
                .to_string(),
                per_channel,
            }
        }
    }
}

/// The weight extent's first row by time and then physical row number,
/// and the number of immediately following grids that share that probe.
fn weight_probe_row(
    key: &PartitionKey<'_>,
    grid: &Grid,
    later: &[(PartitionKey<'_>, Grid)],
    unsplit: bool,
) -> (usize, usize) {
    let mut first = (grid.times_s[0], grid.first_time_row());
    let mut siblings = 0;
    for (_, sibling) in later
        .iter()
        .take_while(|(other, _)| key.same_weight_partition(other, unsplit))
    {
        let candidate = (sibling.times_s[0], sibling.first_time_row());
        if candidate
            .0
            .total_cmp(&first.0)
            .then(candidate.1.cmp(&first.1))
            .is_lt()
        {
            first = candidate;
        }
        siblings += 1;
    }
    (first.1, siblings)
}

#[derive(Clone, Copy)]
enum SpectrumProbe {
    Bounded,
    AllowMaterialization,
}

/// Whether MAIN's `column` holds content at `row`, as casacore's
/// `TableColumn::hasContent` tells, by which CASA's `VisibilityIteratorImpl2`
/// picks `WEIGHT_SPECTRUM` and `SIGMA_SPECTRUM` over `WEIGHT` and `SIGMA`
/// (`weightSpectrumExists`, `sigmaSpectrumExists`): the column is there,
/// the cell is defined, and no axis of it is empty. CASA asks at the first
/// row of the rows it iterates: for `WEIGHT_SPECTRUM` again at each new
/// spectral window, for `SIGMA_SPECTRUM` once per MeasurementSet. A column
/// added and never filled holds none.
fn has_content(
    main: &casa_tables::Table,
    column: &str,
    row: usize,
    probe: SpectrumProbe,
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
) -> Result<bool, ObservationError> {
    if row >= main.row_count()
        || !main
            .schema()
            .is_some_and(|schema| schema.contains_column(column))
    {
        return Ok(false);
    }
    let Ok(cells) = main.column_accessor(column) else {
        return Ok(true);
    };
    match cells.array_cell_has_content_uncached(row) {
        Ok(has_content) => Ok(has_content),
        // A selected value read may materialize every row and every
        // unrelated column. Only unrestricted opens can use that fallback.
        Err(casa_tables::TableError::ArrayShapeUnavailable { .. }) => {
            match cells.probe_taql_array_content(row, grant) {
                Ok(Some(content)) => return Ok(content),
                Ok(None) if matches!(probe, SpectrumProbe::Bounded) => {
                    return Err(ObservationError::InvalidRequest {
                        reason: format!(
                            "cannot bound the memory needed to inspect {column} at MAIN row {row} during a budgeted MSv2 open (#1041)"
                        ),
                    });
                }
                Ok(None) => {}
                Err(casa_tables::ArrayProbeError::Refused(error)) => return Err(error),
                // As for a failed header read, leave the error for the
                // spectral read. A larger retry cannot repair storage.
                Err(casa_tables::ArrayProbeError::Read(_)) => return Ok(true),
            }
            let Ok(values) = cells.array_cells_owned_uncached(&[row]) else {
                return Ok(true);
            };
            Ok(values.first().and_then(Option::as_ref).is_some_and(|cell| {
                let shape = cell.shape();
                !shape.is_empty() && !shape.contains(&0)
            }))
        }
        // Let the subsequent spectral read report corrupt or missing storage.
        Err(_) => Ok(true),
    }
}

/// MAIN's visibility columns and the data groups they form, named as
/// XRADIO's converter names them: `base` (`DATA`), and `corrected`
/// (`CORRECTED_DATA`) and `model` (`MODEL_DATA`) where the columns exist.
fn visibility_columns(
    main: &casa_tables::Table,
) -> impl Iterator<Item = (&'static str, &'static str)> + '_ {
    let has = |column: &str| {
        main.schema()
            .is_some_and(|schema| schema.contains_column(column))
    };
    [
        (
            "base",
            if !has("DATA") && has("FLOAT_DATA") {
                "FLOAT_DATA"
            } else {
                "DATA"
            },
        ),
        ("float", "FLOAT_DATA"),
        ("corrected", "CORRECTED_DATA"),
        ("model", "MODEL_DATA"),
    ]
    .into_iter()
    .filter(move |(name, column)| {
        *name == "base" || (has(column) && (*name != "float" || has("DATA")))
    })
}

/// The data groups of a partition ([`visibility_columns`]), whose weights
/// are `WEIGHT_SPECTRUM` when `spectral_weights` says so, else `WEIGHT`.
/// Every group reads the same flags, weights and UVW.
pub(super) fn data_groups(
    main: &casa_tables::Table,
    spectral_weights: bool,
    uvw_frame: UvwFrame,
) -> Vec<DataGroupEntry> {
    let weights = if spectral_weights {
        "WEIGHT_SPECTRUM"
    } else {
        "WEIGHT"
    };
    visibility_columns(main)
        .map(|(name, column)| DataGroupEntry {
            name: name.to_string(),
            visibilities: column.to_string(),
            flags: "FLAG".to_string(),
            weights: weights.to_string(),
            uvw: "UVW".to_string(),
            units: catalogue::data_units(main, column),
            uvw_frame,
        })
        .collect()
}

#[cfg(test)]
mod tests;
