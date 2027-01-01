// SPDX-License-Identifier: LGPL-3.0-or-later
//! The namespace a calibration table persists, which calibration's
//! `CalibrationBinding` binds a table to.
//!
//! A CASA calibration table numbers antennas, fields and spectral windows
//! by the rows of its own `ANTENNA`, `FIELD` and `SPECTRAL_WINDOW`
//! subtables, which CASA's `gaincal` copies from the MeasurementSet it
//! solved. Catalogue identities are opaque and scoped to one opened store,
//! so a caltable never holds them: [`persisted_namespace`] gives the
//! subtables a caltable solved on a store carries and the row each
//! catalogue entity has there, and [`NamespaceRows`] reads such subtables
//! back as content, from a caltable or from a store, for binding the one to
//! the other.
//!
//! An MSv2's namespace is its own subtables, so a caltable written through
//! it has the rows CASA's own would have and CASA applies it to that
//! MeasurementSet unchanged. An MSv4 has no such rows: its namespace is the
//! subtables an MSv2 converted from it would hold, built from its
//! catalogue as the converter builds them.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::measures::direction::MDirection;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{ArrayValue, ScalarValue};
use casa_observation::{Catalogue, ObservationError, PartitionId};
#[cfg(unix)]
use casa_observation::{FieldId, Observation, ScanId};
use casa_tables::{Table, TableOptions};

use super::field_namespace::{fixed_direction, same_direction};
use super::msv2::catalogue::{measure_reference, phase_frames, require_units};
use super::update::storage;
use super::{Msv2Observation, OpenOptions};
use crate::columns::direction_columns::DirectionColumn;
use crate::selection::antenna_expr::StoredAntennaRow;
use crate::subtables::MsField;
use crate::{MeasurementSet, MsError, SubtableId};

/// One `ANTENNA` row, as content.
#[derive(Clone, Debug, PartialEq)]
pub struct NamespaceAntenna {
    /// `NAME`.
    pub name: String,
    /// `STATION`.
    pub station: String,
    /// `POSITION`, geocentric ITRF metres.
    pub position_m: [f64; 3],
}

/// One `FIELD` row, as content.
#[derive(Clone, Debug)]
pub struct NamespaceField {
    /// `NAME`.
    pub name: String,
    /// `PHASE_DIR`'s constant term in its frame.
    pub phase_centre: MDirection,
}

/// One `SPECTRAL_WINDOW` row, as content.
#[derive(Clone, Debug, PartialEq)]
pub struct NamespaceWindow {
    /// `NAME`.
    pub name: String,
    /// `MEAS_FREQ_REF`.
    pub frame: FrequencyRef,
    /// `CHAN_FREQ`, hertz.
    pub frequencies_hz: Vec<f64>,
    /// `CHAN_WIDTH`, hertz.
    pub widths_hz: Vec<f64>,
}

impl NamespaceWindow {
    /// Whether the persisted name is this window's name, including the
    /// XRADIO converter's suffix for its source SPECTRAL_WINDOW row.
    #[must_use]
    pub fn matches_persisted_name(&self, persisted: &Self, row: usize) -> bool {
        let base = match persisted.name.as_str() {
            "" | "none" => "spw",
            name => name,
        };
        self.name == persisted.name || self.name == format!("{base}_{row}")
    }

    /// Whether a calibration window holds this axis at the same frame:
    /// the full channel grid, or one channel at its unweighted mean with
    /// the sum of its widths. CASA can store decreasing-frequency channel
    /// widths as positive. A relative tolerance of 1e-12 allows different
    /// rounding when CASA sums the frequencies.
    #[must_use]
    pub fn describes_solution_axis(&self, calibration: &Self) -> bool {
        if self.frame != calibration.frame
            || self.frequencies_hz.len() != self.widths_hz.len()
            || calibration.frequencies_hz.len() != calibration.widths_hz.len()
        {
            return false;
        }
        let same = |a: &[f64], b: &[f64], value: fn(f64) -> f64| {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| close_hz(value(*a), value(*b)))
        };
        if same(&self.frequencies_hz, &calibration.frequencies_hz, |hz| hz)
            && same(&self.widths_hz, &calibration.widths_hz, f64::abs)
        {
            return true;
        }
        let channels = self.frequencies_hz.len();
        if channels < 2 || calibration.frequencies_hz.len() != 1 {
            return false;
        }
        let mean = self.frequencies_hz.iter().sum::<f64>() / channels as f64;
        let width = self.widths_hz.iter().map(|width| width.abs()).sum();
        close_hz(calibration.frequencies_hz[0], mean)
            && close_hz(calibration.widths_hz[0].abs(), width)
    }

    /// Whether a calibration window reduces this axis to the single middle
    /// channel (`frequencies_hz[n / 2]`) with the summed width at the same
    /// frame, as CASA's `createcaltable(singlechan=True)` writes via
    /// `NewCalTable::makeSpwSingleChan`.
    #[must_use]
    pub fn describes_middle_channel_axis(&self, calibration: &Self) -> bool {
        let channels = self.frequencies_hz.len();
        if self.frame != calibration.frame
            || channels < 2
            || self.widths_hz.len() != channels
            || calibration.frequencies_hz.len() != 1
            || calibration.widths_hz.len() != 1
        {
            return false;
        }
        let middle = self.frequencies_hz[channels / 2];
        let width = self.widths_hz.iter().map(|width| width.abs()).sum();
        close_hz(calibration.frequencies_hz[0], middle)
            && close_hz(calibration.widths_hz[0].abs(), width)
    }
}

fn close_hz(a: f64, b: f64) -> bool {
    a.is_finite() && b.is_finite() && (a - b).abs() <= 1e-12 * a.abs().max(b.abs())
}

/// The rows of a namespace's `ANTENNA`, `FIELD` and `SPECTRAL_WINDOW`
/// subtables, in row order.
#[derive(Clone, Debug)]
pub struct NamespaceRows {
    /// `ANTENNA` rows.
    pub antennas: Vec<NamespaceAntenna>,
    /// `FIELD` rows.
    pub fields: Vec<NamespaceField>,
    /// `SPECTRAL_WINDOW` rows.
    pub spectral_windows: Vec<NamespaceWindow>,
}

/// The namespace a calibration table solved on a store persists, and where
/// each entity of the store's catalogue, as one opening numbers it, is in
/// it.
pub struct PersistedNamespace {
    /// The store.
    pub source: PathBuf,
    /// The catalogue of the opening the namespace describes: the store
    /// opened with the same options numbers its entities alike.
    pub catalogue: Arc<Catalogue>,
    /// A MeasurementSet holding the subtables a caltable copies: an MSv2's
    /// own, or for an MSv4 one in memory holding no rows.
    pub subtables: MeasurementSet,
    /// Its `ANTENNA`, `FIELD` and `SPECTRAL_WINDOW` rows.
    pub rows: NamespaceRows,
    /// The `ANTENNA` row of each catalogue antenna.
    pub antennas: Vec<u32>,
    /// The `FIELD` row of each catalogue field.
    pub fields: Vec<u32>,
    /// The `SPECTRAL_WINDOW` row of each partition.
    pub spectral_windows: Vec<u32>,
    /// The `OBSERVATION` row of each observing session.
    pub observations: Vec<u32>,
}

impl PersistedNamespace {
    /// The `SPECTRAL_WINDOW` row of partition `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the store.
    #[must_use]
    pub fn spectral_window(&self, id: PartitionId) -> u32 {
        self.spectral_windows[id.0 as usize]
    }

    /// Whether `catalogue` numbers the store's entities as the namespace's
    /// opening does: the same antennas (station and position) and fields
    /// (phase centre) in order, as many sessions, and the same partitions in
    /// order, by content and session. A solve's identities translate
    /// through the namespace only then.
    #[must_use]
    pub fn describes(&self, catalogue: &Catalogue) -> bool {
        let ours = &self.catalogue;
        let same_antennas = ours.antennas.len() == catalogue.antennas.len()
            && ours.antennas.iter().zip(&catalogue.antennas).all(|(a, b)| {
                a.station == b.station
                    && a.position.refer() == b.position.refer()
                    && a.position.values() == b.position.values()
            });
        let same_fields = ours.fields.len() == catalogue.fields.len()
            && ours.fields.iter().zip(&catalogue.fields).all(|(a, b)| {
                a.phase_centre.refer() == b.phase_centre.refer()
                    && a.phase_centre.as_angles() == b.phase_centre.as_angles()
            });
        same_antennas
            && same_fields
            && ours.observations.len() == catalogue.observations.len()
            && ours.partitions.len() == catalogue.partitions.len()
            && ours
                .partitions
                .iter()
                .zip(&catalogue.partitions)
                .all(|(a, b)| {
                    a.same_content(b) && a.observation == b.observation && a.fields == b.fields
                })
    }
}

/// A visibility partition's IDs for CASA calibration-table products and
/// solution boundaries. The store-local partition index is not an SPW ID.
#[cfg(unix)]
pub struct CalibrationPartition<'a> {
    /// The persisted `SPECTRAL_WINDOW` row.
    pub window: u32,
    /// The underlying polarization and SPW combination.
    pub data_description: u32,
    /// The partition's common MSv2 `ARRAY_ID`, or zero for MSv4. `None`
    /// means more than one array occurs in the partition.
    pub array: Option<i32>,
    /// Field IDs by time for the base data group, if present.
    pub base_fields: Option<&'a [FieldId]>,
    /// Scan IDs by time, when available. If the base group is present,
    /// zipping its fields with these scans gives the pairs in its grid.
    pub scans: Option<&'a [ScanId]>,
}

/// The single observation opening used by a calibration solve and the
/// subtables it uses for CASA-format publication.
#[cfg(unix)]
pub struct CalibrationObservation<'a> {
    /// Store-neutral visibility traversal and catalogue.
    pub observation: &'a dyn Observation,
    /// The subtables that define the caltable's row numbers.
    pub subtables: &'a MeasurementSet,
    /// The legacy IDs used for solution grouping and publication, in
    /// catalogue partition order.
    pub partitions: &'a [CalibrationPartition<'a>],
    /// Whether the traversal supplies stored MSv4 weights and padding.
    pub is_msv4: bool,
    /// The observation budget remaining once its reader and subtables are held.
    pub available_bytes: usize,
}

/// Run a caltable consumer using one admitted observation opening. An MSv2
/// supplies its stored subtable row numbers. An MSv4 supplies the same
/// namespace an MSv2 conversion would persist.
/// `admit_msv2` may refuse an MSv2 from its retained table descriptions before
/// the observation indexes rows or reads subtables.
///
/// # Errors
/// When the observation is unreadable, the namespace cannot be represented
/// as CASA subtables, or the read would exceed the observation budget.
#[cfg(unix)]
pub fn with_calibration_observation<T>(
    source: &Path,
    admit_msv2: impl FnOnce(&MeasurementSet) -> Result<(), ObservationError>,
    query: impl FnOnce(CalibrationObservation<'_>) -> T,
) -> Result<T, ObservationError> {
    with_calibration_layout(source, admit_msv2, query, false)
}

/// Open the observation for a B Jones solve. MSv4 fields and timing must
/// be representable before the adapter projects calibration subtables.
///
/// # Errors
/// As [`with_calibration_observation`], and when MSv4 contains a moving
/// field or a dataset lacks the required stored timing.
#[cfg(unix)]
pub fn with_bandpass_observation<T>(
    source: &Path,
    admit_msv2: impl FnOnce(&MeasurementSet) -> Result<(), ObservationError>,
    query: impl FnOnce(CalibrationObservation<'_>) -> T,
) -> Result<T, ObservationError> {
    with_calibration_layout(source, admit_msv2, query, true)
}

#[cfg(unix)]
fn grant_checked(
    budget: usize,
    required: Option<usize>,
    what: &'static str,
) -> Result<usize, ObservationError> {
    match required {
        Some(bytes) if bytes <= budget => Ok(bytes),
        Some(bytes) => Err(ObservationError::OverBudget {
            what,
            required: bytes,
            budget,
        }),
        None => Err(ObservationError::OverBudget {
            what,
            required: usize::MAX,
            budget,
        }),
    }
}

fn checked_u32<T>(value: T, label: &str) -> Result<u32, ObservationError>
where
    T: TryInto<u32> + std::fmt::Display + Copy,
{
    value
        .try_into()
        .map_err(|_| invalid(format!("{label} index {value} is outside u32 range")))
}

#[cfg(unix)]
fn with_calibration_layout<T>(
    source: &Path,
    admit_msv2: impl FnOnce(&MeasurementSet) -> Result<(), ObservationError>,
    query: impl FnOnce(CalibrationObservation<'_>) -> T,
    require_bandpass_metadata: bool,
) -> Result<T, ObservationError> {
    let what = "calibration observation opening and persisted namespace";
    let budget = super::creation::default_memory_bytes()?;
    let mut grant = |required| grant_checked(budget, Some(required), what).map(|_| ());
    if super::is_msv4_store(source) {
        #[cfg(feature = "msv4")]
        {
            let observation =
                super::Msv4Observation::open_granted(source, &OpenOptions::default(), &mut grant)?;
            if require_bandpass_metadata {
                observation.admit_bandpass()?;
            }
            let catalogue = observation.catalogue();
            let held = observation
                .held_bytes()
                .checked_add(super::creation::subtables_bytes(catalogue))
                .and_then(|bytes| bytes.checked_add(calibration_partition_bytes(catalogue)?));
            let held = grant_checked(budget, held, what)?;
            let scan_bytes = casa_core::memory::btree_node_bytes::<i32, ()>(catalogue.scans.len());
            grant_checked(budget, held.checked_add(scan_bytes), what)?;
            validate_calibration_scan_numbers(catalogue)?;
            let (subtables, indices) = super::creation::catalogue_subtables(&observation)?;
            let partitions = indices
                .into_iter()
                .enumerate()
                .map(|(index, (window, data_description))| {
                    let partition_id = PartitionId(checked_u32(index, "partition")?);
                    let (base_fields, scans) =
                        observation.calibration_field_scan_axes(partition_id);
                    Ok(CalibrationPartition {
                        window: checked_u32(window, "spectral window")?,
                        data_description: checked_u32(data_description, "data description")?,
                        array: Some(0),
                        base_fields,
                        scans,
                    })
                })
                .collect::<Result<Vec<_>, ObservationError>>()?;
            return Ok(query(CalibrationObservation {
                observation: &observation,
                subtables: &subtables,
                partitions: &partitions,
                is_msv4: true,
                available_bytes: budget - held,
            }));
        }
        #[cfg(not(feature = "msv4"))]
        {
            let _ = require_bandpass_metadata;
            return Err(ObservationError::Unsupported {
                what: "an MSv4 store's namespace without casa-ms's msv4 feature",
            });
        }
    }
    let described = Msv2Observation::opening_table_bytes(source);
    grant(described)?;
    let ms = MeasurementSet::open_retained_read(source).map_err(storage)?;
    admit_msv2(&ms)?;
    let observation = Msv2Observation::open_described_on(
        ms,
        &OpenOptions::default(),
        described,
        true,
        Some(&mut grant),
    )?;
    let held = grant_checked(
        budget,
        calibration_partition_bytes(observation.catalogue())
            .and_then(|bytes| observation.retained_bytes().checked_add(bytes)),
        what,
    )?;
    let partitions = observation
        .catalogue()
        .partition_ids()
        .into_iter()
        .map(|partition| {
            let (fields, scans) = observation.calibration_fields_and_scans(partition);
            CalibrationPartition {
                window: observation.spectral_window_id(partition),
                data_description: observation.data_description_id(partition),
                array: observation.array_id(partition),
                base_fields: Some(fields),
                scans: Some(scans),
            }
        })
        .collect::<Vec<_>>();
    Ok(query(CalibrationObservation {
        observation: &observation,
        subtables: observation.measurement_set(),
        partitions: &partitions,
        is_msv4: false,
        available_bytes: budget - held,
    }))
}

#[cfg(unix)]
fn calibration_partition_bytes(catalogue: &Catalogue) -> Option<usize> {
    catalogue
        .partitions
        .len()
        .checked_mul(size_of::<CalibrationPartition<'_>>() + size_of::<PartitionId>())
}

#[cfg(all(unix, feature = "msv4"))]
fn validate_calibration_scan_numbers(catalogue: &Catalogue) -> Result<(), ObservationError> {
    let mut numbers = std::collections::BTreeSet::new();
    for scan in &catalogue.scans {
        let Some(number) = scan.number else {
            return Err(ObservationError::Unsupported {
                what: "MSv4 calibration requires every scan_name to be a decimal scan number",
            });
        };
        if !numbers.insert(number) {
            return Err(ObservationError::Unsupported {
                what: "MSv4 calibration cannot bind distinct scan_name values to the same CASA scan number",
            });
        }
    }
    Ok(())
}

/// Open the subtables for a calibration that uses metadata alone.
/// MSv2 retains its stored row numbers and columns. MSv4 supplies the
/// CASA namespace its MSv2 conversion would persist. Neither route reads
/// visibility values or requires the scan names to fit CASA scan numbers.
///
/// # Errors
///
/// When the store cannot be read, its namespace cannot be represented in
/// CASA subtables, an MSv4 field moves with an ephemeris, or opening an
/// MSv4 catalogue exceeds its memory grant.
pub fn calibration_subtables(source: &Path) -> Result<MeasurementSet, ObservationError> {
    calibration_subtables_with(source, false)
}

/// Open calibration subtables when a prescription depends on the stated
/// telescope of each observation. MSv2 uses its own OBSERVATION subtable.
/// In MSv4, each antenna dataset's `overall_telescope_name` supplies that
/// identity, distinct from its constituent antennas' telescope coordinates.
/// # Errors
/// As [`calibration_subtables`], and when an MSv4 telescope declaration is
/// missing or conflicting within one observing session.
pub fn calibration_subtables_with_declared_telescopes(
    source: &Path,
) -> Result<MeasurementSet, ObservationError> {
    calibration_subtables_with(source, true)
}

fn calibration_subtables_with(
    source: &Path,
    require_declared_telescopes: bool,
) -> Result<MeasurementSet, ObservationError> {
    if !super::is_msv4_store(source) {
        return MeasurementSet::open(source).map_err(storage);
    }
    #[cfg(all(feature = "msv4", unix))]
    {
        let what = "calibration subtables and their observation catalogue";
        let budget = super::creation::default_memory_bytes()?;
        let mut grant = |required| grant_checked(budget, Some(required), what).map(|_| ());
        let observation =
            super::Msv4Observation::open_granted(source, &OpenOptions::default(), &mut grant)?;
        let held = grant_checked(
            budget,
            observation
                .held_bytes()
                .checked_add(super::creation::subtables_bytes(observation.catalogue())),
            what,
        )?;
        let declared = require_declared_telescopes
            .then(|| {
                observation.declared_telescopes(&mut |bytes| {
                    grant_checked(budget, held.checked_add(bytes), what).map(|_| ())
                })
            })
            .transpose()?;
        let mut subtables = super::creation::prescribed_calibration_subtables(&observation)?;
        if let Some(telescopes) = declared {
            let mut observation = subtables.observation_mut().map_err(storage)?;
            if telescopes.len() != observation.row_count() {
                return Err(invalid(format!(
                    "declared telescope count ({}) does not match OBSERVATION rows ({})",
                    telescopes.len(),
                    observation.row_count()
                )));
            }
            for (row, name) in telescopes.into_iter().enumerate() {
                observation
                    .set_string(row, "TELESCOPE_NAME", name)
                    .map_err(storage)?;
            }
        }
        Ok(subtables)
    }
    #[cfg(not(all(feature = "msv4", unix)))]
    {
        let _ = require_declared_telescopes;
        Err(ObservationError::Unsupported {
            what: "an MSv4 calibration namespace without casa-ms's msv4 feature",
        })
    }
}

/// The namespace of the store at `source` as [`super::open`] opens it with
/// `options`, which decide its partitions: an MSv2's own subtables, its
/// catalogue's antennas, fields and sessions being their rows and each
/// partition naming its data description's spectral window; or for an
/// MSv4 the subtables its MSv2 conversion would hold, in catalogue order.
/// The store is opened again; [`PersistedNamespace::describes`] tells
/// whether another opening numbers it alike.
///
/// # Errors
///
/// When the store cannot be opened, its subtables cannot be read as
/// content (a position in other than ITRF, a measure column with a variable
/// reference), or an MSv4's catalogue holds what an MSv2's subtables cannot
/// say; an MSv4 store without casa-ms's `msv4` feature.
pub fn persisted_namespace(
    source: &Path,
    options: &OpenOptions,
) -> Result<PersistedNamespace, ObservationError> {
    let (subtables, spectral_windows, catalogue) = if super::is_msv4_store(source) {
        msv4_subtables(source, options)?
    } else {
        let observation = Msv2Observation::open_with(source, options)?;
        let catalogue = Arc::clone(observation.catalogue());
        let windows = catalogue
            .partition_ids()
            .into_iter()
            .map(|id| observation.spectral_window_id(id))
            .collect();
        (observation.into_measurement_set(), windows, catalogue)
    };
    let rows = NamespaceRows::of(&subtables)?;
    let identity = |count: usize, label: &str| -> Result<Vec<u32>, ObservationError> {
        Ok((0..checked_u32(count, label)?).collect())
    };
    Ok(PersistedNamespace {
        rows,
        antennas: identity(catalogue.antennas.len(), "antenna")?,
        fields: identity(catalogue.fields.len(), "field")?,
        spectral_windows,
        observations: identity(catalogue.observations.len(), "observation")?,
        catalogue,
        source: source.to_path_buf(),
        subtables,
    })
}

/// An MSv4's namespace: the subtables its MSv2 conversion would hold, each
/// partition's window row, and the catalogue.
#[cfg(all(feature = "msv4", unix))]
fn msv4_subtables(
    source: &Path,
    options: &OpenOptions,
) -> Result<(MeasurementSet, Vec<u32>, Arc<Catalogue>), ObservationError> {
    let observation = super::Msv4Observation::open_with(source, options)?;
    let (subtables, indices) = super::creation::catalogue_subtables(&observation)?;
    let windows = indices
        .into_iter()
        .map(|(window, _)| checked_u32(window, "spectral window"))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((subtables, windows, Arc::clone(observation.catalogue())))
}

#[cfg(not(all(feature = "msv4", unix)))]
fn msv4_subtables(
    _source: &Path,
    _options: &OpenOptions,
) -> Result<(MeasurementSet, Vec<u32>, Arc<Catalogue>), ObservationError> {
    Err(ObservationError::Unsupported {
        what: "an MSv4 store's namespace without casa-ms's msv4 feature",
    })
}

/// The antenna namespace of one store.
pub enum AntennaNamespace {
    /// Casacore ANTENNA rows in MSv2 order, with the original position
    /// values for selection in the table's own numbering.
    Msv2(Vec<StoredAntennaRow>),
    /// Antennas in MSv4 catalogue order, with positions in geocentric
    /// ITRF metres for matching against a persisted namespace.
    Msv4(Vec<NamespaceAntenna>),
}

/// Read the antenna part of a MeasurementSet's namespace. MSv2 uses the
/// ANTENNA subtable's row order and MSv4 uses catalogue order. Neither
/// opening reads or indexes visibility samples.
///
/// # Errors
/// When the store or its antenna metadata is unreadable or outside the
/// supported profile, or MSv4 support is disabled.
pub fn antenna_namespace(source: &Path) -> Result<AntennaNamespace, ObservationError> {
    if super::is_msv4_store(source) {
        #[cfg(feature = "msv4")]
        {
            let antennas = super::msv4::antenna_catalogue(source)?
                .into_iter()
                .map(|antenna| NamespaceAntenna {
                    name: antenna.name,
                    station: antenna.station,
                    position_m: antenna.position.as_itrf(),
                })
                .collect();
            return Ok(AntennaNamespace::Msv4(antennas));
        }
        #[cfg(not(feature = "msv4"))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 antenna namespace without casa-ms's msv4 feature",
        });
    }
    MeasurementSet::open(source)
        .and_then(|ms| ms.stored_antenna_rows())
        .map(AntennaNamespace::Msv2)
        .map_err(storage)
}

impl NamespaceRows {
    /// Read a persisted calibration table's antenna names and positions
    /// in its own row order, without reading the other subtables.
    ///
    /// # Errors
    /// When its ANTENNA subtable cannot be read or cannot represent its
    /// positions in geocentric ITRF metres.
    pub fn read_antennas(directory: &Path) -> Result<Vec<NamespaceAntenna>, ObservationError> {
        let table = Table::open(TableOptions::new(directory.join("ANTENNA")))
            .map_err(|error| storage(MsError::from(error)))?;
        antennas(&table)
    }

    /// Read one physical `ANTENNA` identity by its stored row number.
    /// # Errors
    /// When the row cannot be read or its position is outside the ITRF profile.
    pub fn antenna_at(table: &Table, row: usize) -> Result<NamespaceAntenna, ObservationError> {
        validate_position_column(table)?;
        antenna_row(table, row)
    }

    /// Whether the same row in two `FIELD` tables has the same fixed identity.
    /// The first table may use the XRADIO converter's suffix for the row.
    /// # Errors
    /// When a row is unreadable or uses an ephemeris or polynomial direction.
    pub fn same_fixed_field(
        observation: &Table,
        calibration: &Table,
        row: usize,
    ) -> Result<bool, ObservationError> {
        let read = |table| {
            require_units(table, "PHASE_DIR", "rad")?;
            let field = MsField::new(table);
            let name = field.name(row).map_err(storage)?;
            let direction =
                fixed_direction(table, &field, row)?.ok_or(ObservationError::Unsupported {
                    what: "matching a moving or polynomial FIELD by its fixed direction",
                })?;
            Ok::<_, ObservationError>((name, direction))
        };
        let (name, direction) = read(observation)?;
        let (persisted, reference) = read(calibration)?;
        Ok((name == persisted || name == format!("{persisted}_{row}"))
            && same_direction(&direction, &reference))
    }

    /// Prepare a reader for physical `SPECTRAL_WINDOW` identities by stored
    /// row number. It reads only the requested rows and shares the table's
    /// frequency measure descriptors across them.
    /// # Errors
    /// Construction refuses invalid units. The reader reports bad frequency
    /// metadata in the requested row.
    pub fn spectral_window_reader(
        table: &Table,
    ) -> Result<impl Fn(usize) -> Result<NamespaceWindow, ObservationError> + '_, ObservationError>
    {
        require_units(table, "CHAN_FREQ", "Hz")?;
        require_units(table, "CHAN_WIDTH", "Hz")?;
        let frequency_refs = crate::columns::frequency_columns::ChanFreqColumn::new(table);
        Ok(move |row| {
            Ok(NamespaceWindow {
                name: string(table, row, "NAME")?,
                frame: frequency_refs.frequency_reference(row).map_err(storage)?,
                frequencies_hz: floats(table, row, "CHAN_FREQ")?,
                widths_hz: floats(table, row, "CHAN_WIDTH")?,
            })
        })
    }

    /// Read the physical spectral window identities of a persisted
    /// calibration table in its row order.
    ///
    /// # Errors
    /// When the SPECTRAL_WINDOW subtable is unreadable or its frequency metadata
    /// is invalid.
    pub fn read_spectral_windows(
        directory: &Path,
    ) -> Result<Vec<NamespaceWindow>, ObservationError> {
        let table = Table::open(TableOptions::new(directory.join("SPECTRAL_WINDOW")))
            .map_err(|error| storage(MsError::from(error)))?;
        windows(&table)
    }

    /// The rows of the `ANTENNA`, `FIELD` and `SPECTRAL_WINDOW` subtables
    /// of the table at `directory`: a calibration table, or a
    /// MeasurementSet.
    ///
    /// # Errors
    ///
    /// When a subtable is missing or unreadable, or holds what the content
    /// cannot state (a position in other than ITRF, a variable reference).
    pub fn read(directory: &Path) -> Result<Self, ObservationError> {
        let open = |name: &str| {
            Table::open(TableOptions::new(directory.join(name)))
                .map_err(|error| storage(MsError::from(error)))
        };
        Self::of_tables(
            &open("ANTENNA")?,
            &open("FIELD")?,
            &open("SPECTRAL_WINDOW")?,
        )
    }

    fn of(ms: &MeasurementSet) -> Result<Self, ObservationError> {
        let subtable = |id: SubtableId| {
            ms.subtable(id)
                .ok_or_else(|| ObservationError::InvalidStore {
                    reason: format!("no {id:?} subtable"),
                })
        };
        Self::of_tables(
            subtable(SubtableId::Antenna)?,
            subtable(SubtableId::Field)?,
            subtable(SubtableId::SpectralWindow)?,
        )
    }

    fn of_tables(antenna: &Table, field: &Table, window: &Table) -> Result<Self, ObservationError> {
        Ok(Self {
            antennas: antennas(antenna)?,
            fields: fields(field)?,
            spectral_windows: windows(window)?,
        })
    }
}

fn invalid(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidStore {
        reason: reason.into(),
    }
}

fn string(table: &Table, row: usize, column: &str) -> Result<String, ObservationError> {
    match table
        .cell_accessor(row, column)
        .and_then(|cell| cell.scalar().cloned())
        .map_err(|error| storage(MsError::from(error)))?
    {
        ScalarValue::String(value) => Ok(value),
        _ => Err(invalid(format!("{column} is not a string"))),
    }
}

fn floats(table: &Table, row: usize, column: &str) -> Result<Vec<f64>, ObservationError> {
    match table
        .cell_accessor(row, column)
        .and_then(|cell| cell.array().cloned())
        .map_err(|error| storage(MsError::from(error)))?
    {
        ArrayValue::Float64(values) => Ok(values.iter().copied().collect()),
        _ => Err(invalid(format!("{column} is not a Float64 array"))),
    }
}

fn antennas(table: &Table) -> Result<Vec<NamespaceAntenna>, ObservationError> {
    validate_position_column(table)?;
    (0..table.row_count())
        .map(|row| antenna_row(table, row))
        .collect()
}

fn validate_position_column(table: &Table) -> Result<(), ObservationError> {
    require_units(table, "POSITION", "m")?;
    match measure_reference(table, "POSITION")?.as_deref() {
        None | Some("ITRF") => Ok(()),
        Some(_) => Err(ObservationError::Unsupported {
            what: "antenna positions in other than ITRF",
        }),
    }
}

fn antenna_row(table: &Table, row: usize) -> Result<NamespaceAntenna, ObservationError> {
    let position = floats(table, row, "POSITION")?;
    let position_m = <[f64; 3]>::try_from(position.as_slice())
        .map_err(|_| invalid("an ANTENNA POSITION is not three values"))?;
    Ok(NamespaceAntenna {
        name: string(table, row, "NAME")?,
        station: string(table, row, "STATION")?,
        position_m,
    })
}

fn fields(table: &Table) -> Result<Vec<NamespaceField>, ObservationError> {
    let frames = phase_frames(table)?;
    let phase_dir = DirectionColumn::phase_dir(table);
    (0..table.row_count())
        .map(|row| {
            let (longitude, latitude) = phase_dir.get_angles(row).map_err(storage)?;
            if !longitude.is_finite() || !latitude.is_finite() {
                return Err(invalid(format!(
                    "FIELD PHASE_DIR at row {row} contains a non-finite angle"
                )));
            }
            Ok(NamespaceField {
                name: string(table, row, "NAME")?,
                phase_centre: MDirection::from_angles(longitude, latitude, frames[row]),
            })
        })
        .collect()
}

fn windows(table: &Table) -> Result<Vec<NamespaceWindow>, ObservationError> {
    (0..table.row_count())
        .map(NamespaceRows::spectral_window_reader(table)?)
        .collect()
}

#[cfg(test)]
mod tests {
    use casa_core::measures::position::MPosition;
    use casa_core::quanta::Quantity;
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use casa_observation::AntennaEntry;
    use casa_tables::{ColumnSchema, TableSchema};

    use super::*;

    #[test]
    fn describes_solution_axis_accepts_full_mean_and_middle_channel_caltables() {
        let observation = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.0e9, 1.1e9, 1.2e9, 1.3e9],
            widths_hz: vec![1.0e8; 4],
        };
        assert!(observation.describes_solution_axis(&observation));
        assert!(!observation.describes_middle_channel_axis(&observation));

        let mean = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.15e9],
            widths_hz: vec![4.0e8],
        };
        assert!(observation.describes_solution_axis(&mean));
        assert!(!observation.describes_middle_channel_axis(&mean));

        let middle = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.2e9],
            widths_hz: vec![4.0e8],
        };
        assert!(!observation.describes_solution_axis(&middle));
        assert!(observation.describes_middle_channel_axis(&middle));

        let wrong_freq = NamespaceWindow {
            frequencies_hz: vec![1.25e9],
            ..middle.clone()
        };
        assert!(!observation.describes_solution_axis(&wrong_freq));
        assert!(!observation.describes_middle_channel_axis(&wrong_freq));

        let wrong_frame = NamespaceWindow {
            frame: FrequencyRef::TOPO,
            ..middle
        };
        assert!(!observation.describes_solution_axis(&wrong_frame));
        assert!(!observation.describes_middle_channel_axis(&wrong_frame));
    }

    #[test]
    fn describes_solution_axis_rejects_non_finite_and_mismatched_widths() {
        let observation = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.0e9, 1.1e9],
            widths_hz: vec![1.0e8, 1.0e8],
        };
        let inf_freq = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![f64::INFINITY],
            widths_hz: vec![2.0e8],
        };
        assert!(!observation.describes_solution_axis(&inf_freq));
        assert!(!observation.describes_middle_channel_axis(&inf_freq));

        let inf_same_len = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![f64::INFINITY, f64::NEG_INFINITY],
            widths_hz: vec![1.0e8, 1.0e8],
        };
        assert!(!observation.describes_solution_axis(&inf_same_len));

        let short_widths = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.0e9, 1.1e9],
            widths_hz: vec![2.0e8],
        };
        let single_chan = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.05e9],
            widths_hz: vec![2.0e8],
        };
        assert!(!short_widths.describes_solution_axis(&single_chan));
        let middle_chan = NamespaceWindow {
            name: "spw0".to_owned(),
            frame: FrequencyRef::LSRK,
            frequencies_hz: vec![1.1e9],
            widths_hz: vec![2.0e8],
        };
        assert!(!short_widths.describes_middle_channel_axis(&middle_chan));
    }

    #[test]
    fn persisted_namespace_describes_checks_antenna_position_frame() {
        let itrf_ant = AntennaEntry {
            name: "A0".to_owned(),
            station: "S0".to_owned(),
            position: MPosition::new_itrf(1.0, 2.0, 3.0),
            mount: "ALT-AZ".to_owned(),
            dish_diameter: Quantity::new(12.0, "m").unwrap(),
            flagged: None,
        };
        let wgs84_ant = AntennaEntry {
            position: MPosition::new_wgs84(1.0, 2.0, 3.0),
            ..itrf_ant.clone()
        };
        let itrf_cat = Catalogue {
            antennas: vec![itrf_ant],
            ..Catalogue::default()
        };
        let wgs84_cat = Catalogue {
            antennas: vec![wgs84_ant],
            ..Catalogue::default()
        };
        let ns = PersistedNamespace {
            source: PathBuf::new(),
            catalogue: Arc::new(itrf_cat.clone()),
            subtables: MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap(),
            rows: NamespaceRows {
                antennas: vec![],
                fields: vec![],
                spectral_windows: vec![],
            },
            antennas: vec![0],
            fields: vec![],
            spectral_windows: vec![],
            observations: vec![],
        };
        assert!(ns.describes(&itrf_cat));
        assert!(!ns.describes(&wgs84_cat));
    }

    #[test]
    fn namespace_fields_rejects_non_finite_phase_dir() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![2, 1]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("bad".into()))),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[f64::INFINITY], [0.0]]).into_dyn(),
                    )),
                ),
            ]))
            .unwrap();
        assert!(matches!(
            fields(&table),
            Err(ObservationError::InvalidStore { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn grant_checked_rejects_overflow_at_usize_max() {
        assert!(matches!(
            grant_checked(usize::MAX, None, "test"),
            Err(ObservationError::OverBudget {
                required: usize::MAX,
                budget: usize::MAX,
                ..
            })
        ));
    }
}
