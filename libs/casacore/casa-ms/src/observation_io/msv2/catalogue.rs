// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv2 adapter's catalogue: subtables read once at opening, and the
//! measure and unit keywords checked once so that every native view the
//! batches carry has the reference and unit its type claims.

use std::collections::{BTreeMap, BTreeSet};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_core::measures::{EpochRef, MEpoch};
use casa_core::quanta::Quantity;
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_observation::{
    AntennaEntry, AntennaId, Correlation, DataGroupEntry, FieldEntry, FieldId, ObservationEntry,
    ObservationError, PartitionEntry, Receptors, ScanEntry, ScanId, StateId, UvwFrame,
    VisibilityUnits,
};
use casa_tables::Table;

use super::{Partition, index, invalid, storage};
use crate::derived::engine::resolve_direction_reference_selected;
use crate::observation_io::heap;
use crate::subtables::SubTable;
use crate::{MeasurementSet, SubtableId};

/// A column's `MEASINFO` record, if it has one; refuses a non-record value.
fn measinfo<'t>(
    table: &'t Table,
    column: &str,
) -> Result<Option<&'t casa_core::RecordValue>, ObservationError> {
    let Some(value) = table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("MEASINFO"))
    else {
        return Ok(None);
    };
    match value {
        Value::Record(record) => Ok(Some(record)),
        _ => Err(invalid(format!("{column} MEASINFO is not a record"))),
    }
}

/// Refuse `MEASINFO` reference offsets (`RefOffMsr` / `RefOffCol`), which the
/// trial adapter does not apply.
pub(super) fn require_no_measure_offset(
    table: &Table,
    column: &str,
) -> Result<(), ObservationError> {
    let Some(record) = measinfo(table, column)? else {
        return Ok(());
    };
    if record.get("RefOffMsr").is_some() || record.get("RefOffCol").is_some() {
        return Err(ObservationError::Unsupported {
            what: "an MSv2 measure column with a reference offset (RefOffMsr/RefOffCol)",
        });
    }
    Ok(())
}

/// A column's fixed `MEASINFO.Ref`, if it names one. A variable reference
/// (`VarRefCol`) or reference offset (`RefOffMsr`/`RefOffCol`) is refused:
/// the trial's views carry one un-offset reference per batch.
pub(crate) fn measure_reference(
    table: &Table,
    column: &str,
) -> Result<Option<String>, ObservationError> {
    let Some(record) = measinfo(table, column)? else {
        return Ok(None);
    };
    if record.get("VarRefCol").is_some() {
        return Err(ObservationError::Unsupported {
            what: "an MSv2 measure column with a variable reference (VarRefCol)",
        });
    }
    if record.get("RefOffMsr").is_some() || record.get("RefOffCol").is_some() {
        return Err(ObservationError::Unsupported {
            what: "an MSv2 measure column with a reference offset (RefOffMsr/RefOffCol)",
        });
    }
    match record.get("Ref") {
        None => Ok(None),
        Some(Value::Scalar(ScalarValue::String(reference))) => Ok(Some(reference.clone())),
        Some(_) => Err(invalid(format!("{column} MEASINFO.Ref is not a string"))),
    }
}

/// Require a column's `QuantumUnits`, when present, to be `expected` in
/// every position. An absent keyword is the MeasurementSet definition's
/// unit, which is `expected`.
pub(crate) fn require_units(
    table: &Table,
    column: &str,
    expected: &str,
) -> Result<(), ObservationError> {
    let Some(value) = table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("QuantumUnits"))
    else {
        return Ok(());
    };
    match value {
        Value::Scalar(ScalarValue::String(unit)) if unit == expected => Ok(()),
        Value::Array(ArrayValue::String(units))
            if !units.is_empty() && units.iter().all(|unit| unit == expected) =>
        {
            Ok(())
        }
        Value::Scalar(ScalarValue::String(unit)) => Err(invalid(format!(
            "{column} is in [{unit:?}]; the trial adapter reads only {expected} and does not convert"
        ))),
        Value::Array(ArrayValue::String(units)) => {
            let found: Vec<&str> = units.iter().map(String::as_str).collect();
            Err(invalid(format!(
                "{column} is in {found:?}; the trial adapter reads only {expected} and does not convert"
            )))
        }
        _ => Err(invalid(format!(
            "{column} QuantumUnits is not a string or string array"
        ))),
    }
}

/// The declared visibility unit: CASA reads legacy `UNIT` first, then
/// `QuantumUnits`, taking the first nonempty scalar/array entry.
pub(super) fn data_units(table: &Table, column: &str) -> VisibilityUnits {
    let unit = table.column_keywords(column).and_then(|keywords| {
        ["UNIT", "QuantumUnits"]
            .into_iter()
            .find_map(|key| match keywords.get(key)? {
                Value::Scalar(ScalarValue::String(unit)) => {
                    let trimmed = unit.trim();
                    (!trimmed.is_empty()).then_some(trimmed)
                }
                Value::Array(ArrayValue::String(units)) => units
                    .iter()
                    .map(|unit| unit.trim())
                    .find(|unit| !unit.is_empty()),
                _ => None,
            })
    });
    match unit {
        None => VisibilityUnits::Undeclared,
        Some("Jy") => VisibilityUnits::Jansky,
        Some(unit) => VisibilityUnits::Declared(unit.to_owned()),
    }
}

/// The time scale of MAIN `TIME` and `TIME_CENTROID`, in seconds. The
/// MeasurementSet definition's default reference is UTC; another fixed
/// reference is kept, a variable one refused, and the two columns must
/// agree.
pub(super) fn time_scale(main: &Table) -> Result<EpochRef, ObservationError> {
    let time = super::metadata::epoch_scale(main, "TIME")?;
    let centroid = super::metadata::epoch_scale(main, "TIME_CENTROID")?;
    for column in ["INTERVAL", "EXPOSURE"] {
        require_units(main, column, "s")?;
    }
    if time == centroid {
        Ok(time)
    } else {
        Err(ObservationError::Unsupported {
            what: "MSv2 TIME and TIME_CENTROID in different time scales",
        })
    }
}

/// The `FIELD` subtable as the catalogue needs it.
pub(super) struct Fields {
    pub(super) entries: Vec<FieldEntry>,
    /// Each field's `EPHEMERIS_ID`, when the optional column is present.
    pub(super) ephemerides: Vec<Option<i32>>,
    /// The UVW convention the phase centres' frame resolves.
    pub(super) uvw_frame: UvwFrame,
}

/// Each `FIELD` row's `PHASE_DIR` frame: fixed for the column, or
/// variable per row (`VarRefCol`, integer or string codes, as ALMA's
/// `PhaseDir_Ref`).
pub(crate) fn phase_frames(table: &Table) -> Result<Vec<DirectionRef>, ObservationError> {
    require_units(table, "PHASE_DIR", "rad")?;
    require_no_measure_offset(table, "PHASE_DIR")?;
    (0..table.row_count())
        .map(|row| {
            resolve_direction_reference_selected(table, "FIELD", "PHASE_DIR", row).map_err(storage)
        })
        .collect()
}

/// The constant term of FIELD `column` at `row`, a direction polynomial of
/// shape `[2, NUM_POLY + 1]` (the row's `num_poly`), refused at any other
/// shape; `None` where the column is absent or the cell undefined.
fn field_angles(
    table: &Table,
    column: &str,
    row: usize,
    num_poly: i32,
) -> Result<Option<(f64, f64)>, ObservationError> {
    let Some(value) = crate::subtables::optional_array(table, row, column).map_err(storage)? else {
        return Ok(None);
    };
    let ArrayValue::Float64(values) = value else {
        return Err(invalid(format!("FIELD {column} is not a Float64 array")));
    };
    let terms = usize::try_from(num_poly)
        .ok()
        .and_then(|order| order.checked_add(1));
    if terms.is_none() || values.shape() != [2, terms.unwrap_or(0)] {
        return Err(invalid(format!(
            "FIELD {column} of row {row} has shape {:?}; NUM_POLY {num_poly} makes it [2, {}]",
            values.shape(),
            i64::from(num_poly) + 1
        )));
    }
    Ok(Some((values[[0, 0]], values[[1, 0]])))
}

/// The fields, their ephemerides, and the UVW convention; `sources` gives
/// each stored `SOURCE_ID`'s logical source.
pub(super) fn fields_and_uvw(
    ms: &MeasurementSet,
    sources: &BTreeMap<i32, casa_observation::SourceId>,
) -> Result<Fields, ObservationError> {
    let field = ms.field().map_err(storage)?;
    let field_table = ms
        .subtable(SubtableId::Field)
        .ok_or_else(|| invalid("no FIELD subtable"))?;
    // The fields share one frame: a data group has one UVW frame, and MSv4
    // one phase-centre frame. Without fields it is J2000, the definition's
    // default.
    let frames = phase_frames(field_table)?;
    let phase_frame = frames.first().copied().unwrap_or(DirectionRef::J2000);
    if frames.iter().any(|frame| *frame != phase_frame) {
        return Err(ObservationError::Unsupported {
            what: "MSv2 fields whose phase centres are in different frames",
        });
    }
    let epoch_scale = super::metadata::epoch_scale(field_table, "TIME")?;
    let ephemerides = (0..field.row_count())
        .map(|row| field.ephemeris_id(row).map_err(storage))
        .collect::<Result<Vec<_>, ObservationError>>()?;
    // What each field follows, read as today's imaging reads it: a field
    // whose `NUM_POLY` is above zero follows its polynomial instead. The
    // boundary holds every field, so a table that cannot be read refuses
    // the opening.
    let attached = crate::ephemeris::field_motions(ms, false)
        .map_err(storage)?
        .iter()
        .map(|motion| match motion {
            crate::ephemeris::FieldMotion::Fixed => Ok(None),

            crate::ephemeris::FieldMotion::Ephemeris(
                crate::ephemeris::AttachedFieldEphemeris::Inertial(series),
            ) => Ok(Some(series.clone())),
            crate::ephemeris::FieldMotion::Ephemeris(
                crate::ephemeris::AttachedFieldEphemeris::Apparent(_),
            ) => Err(invalid(
                "the inertial observation catalogue cannot store an apparent ephemeris",
            )),
            crate::ephemeris::FieldMotion::Unreadable(reason) => {
                Err(invalid(format!("the ephemeris a field follows: {reason}")))
            }
        })
        .collect::<Result<Vec<_>, ObservationError>>()?;
    if attached.len() != field.row_count() {
        return Err(invalid(format!(
            "FIELD ephemeris count {} does not match {} FIELD rows",
            attached.len(),
            field.row_count()
        )));
    }
    for column in ["DELAY_DIR", "REFERENCE_DIR"] {
        require_units(field_table, column, "rad")?;
        require_no_measure_offset(field_table, column)?;
    }
    // A delay or reference centre the row leaves undefined is unstated.
    let centre = |row: usize, column: &str, num_poly: i32| {
        let Some((longitude, latitude)) = field_angles(field_table, column, row, num_poly)? else {
            return Ok(None);
        };
        let frame = resolve_direction_reference_selected(field_table, "FIELD", column, row)
            .map_err(storage)?;
        Ok::<_, ObservationError>(Some(MDirection::from_angles(longitude, latitude, frame)))
    };
    let mut source_names: Option<BTreeMap<i32, String>> = None;
    let fields = (0..field.row_count())
        .map(|row| {
            let num_poly = field.num_poly(row).map_err(storage)?;
            let (longitude, latitude) = field_angles(field_table, "PHASE_DIR", row, num_poly)?
                .ok_or_else(|| invalid(format!("FIELD PHASE_DIR of row {row} is undefined")))?;
            let source = field.source_id(row).map_err(storage)?;
            let time_s = field.time(row).map_err(storage)?;
            let name_of_source = if source < 0 {
                None
            } else {
                let names = match &source_names {
                    Some(map) => map,
                    None => source_names.insert(read_source_names(ms)?),
                };
                names.get(&source).cloned()
            };
            Ok(FieldEntry {
                name: field.name(row).map_err(storage)?,
                phase_centre: MDirection::from_angles(longitude, latitude, frames[row]),
                reference_epoch: Some(MEpoch::from_mjd_seconds(time_s, epoch_scale)),
                source_name: name_of_source,
                source: (source >= 0)
                    .then(|| sources.get(&source).copied())
                    .flatten(),
                code: crate::subtables::optional_string(field_table, row, "CODE")
                    .map_err(storage)?,
                delay_centre: centre(row, "DELAY_DIR", num_poly)?,
                reference_centre: centre(row, "REFERENCE_DIR", num_poly)?,
                flagged: crate::subtables::optional_bool(field_table, row, "FLAG_ROW")
                    .map_err(storage)?,
                ephemeris: attached[row].clone(),
            })
        })
        .collect::<Result<_, ObservationError>>()?;
    let main = ms.main_table();
    require_units(main, "UVW", "m")?;
    let stored_label = measure_reference(main, "UVW")?
        .map(|name| {
            name.parse::<DirectionRef>()
                .map_err(|_| invalid(format!("unknown UVW reference {name}")))
        })
        .transpose()?;
    // CASA's convention: UVW are in the phase centre's frame. An ITRF label
    // (casacore's default, which simulators and fillers write) is the known
    // mislabelling; any other label must name the phase centres' frame.
    match stored_label {
        None | Some(DirectionRef::ITRF) => {}
        Some(label) if label == phase_frame => {}
        Some(_) => {
            return Err(ObservationError::Unsupported {
                what: "MSv2 UVW labelled with a celestial frame other than the phase centres'",
            });
        }
    }
    Ok(Fields {
        entries: fields,
        ephemerides,
        uvw_frame: UvwFrame {
            effective: phase_frame,
            stored_label,
        },
    })
}

/// Every `OBSERVATION` row. A MeasurementSet without one gets a single
/// empty entry, which every row's `OBSERVATION_ID` 0 then names.
pub(super) fn read_observations(
    ms: &MeasurementSet,
) -> Result<Vec<ObservationEntry>, ObservationError> {
    let observation = ms.observation().map_err(storage)?;
    if observation.row_count() == 0 {
        return Ok(vec![ObservationEntry::default()]);
    }
    let table = observation.table();
    let range_scale = super::metadata::epoch_scale(table, "TIME_RANGE")?;
    let release_scale = super::metadata::epoch_scale(table, "RELEASE_DATE")?;
    (0..observation.row_count())
        .map(|row| {
            let schedule: Vec<String> = match observation
                .optional_array(row, "SCHEDULE")
                .map_err(storage)?
            {
                None => Vec::new(),
                Some(ArrayValue::String(lines)) => lines.iter().cloned().collect(),
                Some(_) => return Err(invalid("OBSERVATION SCHEDULE is not a string array")),
            };
            let (scheduling_block, execution_block) = schedule_identifiers(&schedule);
            Ok(ObservationEntry {
                telescope: observation.string(row, "TELESCOPE_NAME").map_err(storage)?,
                observers: vec![observation.string(row, "OBSERVER").map_err(storage)?],
                project: observation.string(row, "PROJECT").map_err(storage)?,
                execution_block,
                session_reference: None,
                scheduling_block,
                time_range: super::metadata::vector(
                    observation
                        .optional_array(row, "TIME_RANGE")
                        .map_err(storage)?,
                    "TIME_RANGE",
                )?
                .map(|range| match range.as_slice() {
                    [start, end] => Ok([
                        MEpoch::from_mjd_seconds(*start, range_scale),
                        MEpoch::from_mjd_seconds(*end, range_scale),
                    ]),
                    _ => Err(invalid(format!(
                        "OBSERVATION TIME_RANGE holds {} values, not 2",
                        range.len()
                    ))),
                })
                .transpose()?,
                release_date: observation
                    .optional_f64(row, "RELEASE_DATE")
                    .map_err(storage)?
                    .map(|seconds| MEpoch::from_mjd_seconds(seconds, release_scale)),
                flagged: observation
                    .optional_bool(row, "FLAG_ROW")
                    .map_err(storage)?,
            })
        })
        .collect()
}

/// The scheduling and execution block UIDs a `SCHEDULE` cell states: those
/// of its two lines, as importasdm writes them ([`scheduled_uid`]); none
/// for a cell of another length.
pub(crate) fn schedule_identifiers(lines: &[String]) -> (Option<String>, Option<String>) {
    match lines {
        [scheduling, execution] => (
            scheduled_uid(scheduling, "SchedulingBlock"),
            scheduled_uid(execution, "ExecBlock"),
        ),
        _ => (None, None),
    }
}

/// The `SCHEDULE` cell importasdm writes for block UIDs `scheduling` and
/// `execution`, which [`schedule_identifiers`] reads back: its two lines,
/// or no line without both.
pub(crate) fn schedule_lines(scheduling: Option<&str>, execution: Option<&str>) -> Vec<String> {
    match (scheduling, execution) {
        (Some(scheduling), Some(execution)) => vec![
            format!("[SchedulingBlock {scheduling},"),
            format!("ExecBlock {execution}]"),
        ],
        _ => Vec::new(),
    }
}

/// The UID after `label` in a `SCHEDULE` line, as XRADIO's converter reads
/// one `importasdm` writes (`[SchedulingBlock uid://A001/X3571/X122,
/// ExecBlock uid://A002/X1003af4/X75a3]`, one entry per line): the word
/// characters, `/` and `:` that follow `label` and a space.
fn scheduled_uid(line: &str, label: &str) -> Option<String> {
    let start = line.find(&format!("{label} "))? + label.len() + 1;
    let uid: String = line[start..]
        .chars()
        .take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '/' | ':'))
        .collect();
    (!uid.is_empty()).then_some(uid)
}

/// The intents an `OBS_MODE` string lists.
pub(super) fn mode_intents(mode: &str) -> impl Iterator<Item = &str> {
    mode.split(',')
        .map(str::trim)
        .filter(|intent| !intent.is_empty())
}

/// The intents of the states named by a scan's rows.
pub(super) fn scan_intents<'a>(
    states: &'a BTreeSet<i32>,
    modes: &'a [&'a str],
) -> impl Iterator<Item = &'a str> {
    states
        .iter()
        .filter_map(|&state| {
            usize::try_from(state)
                .ok()
                .and_then(|state| modes.get(state).copied())
        })
        .flat_map(mode_intents)
}

/// Bound the owned intent list and the scratch used to deduplicate it.
pub(super) fn intent_list_bytes<'a>(intents: impl Iterator<Item = &'a str>) -> (usize, usize) {
    let (count, text) = intents.fold((0usize, 0usize), |(count, text), intent| {
        (count.saturating_add(1), text.saturating_add(intent.len()))
    });
    (
        text.saturating_add(count.saturating_mul(size_of::<String>())),
        casa_core::memory::btree_node_bytes::<&str, ()>(count),
    )
}

/// Copy the distinct intents, in lexical order.
fn owned_intents<'a>(intents: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut distinct = BTreeSet::new();
    for intent in intents {
        distinct.insert(intent);
    }
    let mut owned = Vec::with_capacity(distinct.len());
    owned.extend(distinct.into_iter().map(str::to_owned));
    owned
}

/// The intents an `OBS_MODE` string lists, sorted and deduplicated.
pub(super) fn intents(mode: &str) -> Vec<String> {
    owned_intents(mode_intents(mode))
}

/// Every `ANTENNA` row.
pub(super) fn read_antennas(ms: &MeasurementSet) -> Result<Vec<AntennaEntry>, ObservationError> {
    let antenna = ms.antenna().map_err(storage)?;
    let antenna_table = ms
        .subtable(SubtableId::Antenna)
        .ok_or_else(|| invalid("no ANTENNA subtable"))?;
    require_units(antenna_table, "POSITION", "m")?;
    require_units(antenna_table, "DISH_DIAMETER", "m")?;
    match measure_reference(antenna_table, "POSITION")?.as_deref() {
        None | Some("ITRF") => {}
        Some(_) => {
            return Err(ObservationError::Unsupported {
                what: "MSv2 antenna positions in other than ITRF",
            });
        }
    }
    (0..antenna.row_count())
        .map(|row| {
            let [x, y, z] = antenna_position_xyz(antenna_table, row)?;
            Ok(AntennaEntry {
                name: antenna.name(row).map_err(storage)?,
                station: antenna.station(row).map_err(storage)?,
                position: MPosition::new_itrf(x, y, z),
                mount: antenna.mount(row).map_err(storage)?,
                dish_diameter: metres(antenna.dish_diameter(row).map_err(storage)?),
                flagged: crate::subtables::optional_bool(antenna_table, row, "FLAG_ROW")
                    .map_err(storage)?,
            })
        })
        .collect()
}

fn antenna_position_xyz(table: &Table, row: usize) -> Result<[f64; 3], ObservationError> {
    let value = crate::subtables::get_array(table, row, "POSITION").map_err(storage)?;
    let ArrayValue::Float64(values) = value else {
        return Err(invalid("ANTENNA POSITION is not a Float64 array"));
    };
    if values.shape() != [3] {
        return Err(invalid(format!(
            "ANTENNA POSITION of row {row} has shape {:?}, not [3]",
            values.shape()
        )));
    }
    let mut iter = values.iter().copied();
    Ok([
        iter.next().expect("shape [3] has 3 elements"),
        iter.next().expect("shape [3] has 3 elements"),
        iter.next().expect("shape [3] has 3 elements"),
    ])
}

/// Every `FEED` row's receptors, by (antenna, feed, spectral window), the
/// window -1 standing for every window, in table order.
pub struct Feeds {
    rows: BTreeMap<(i32, i32, i32), Vec<Receptors>>,
}

/// The `FEED` rows.
pub fn read_feeds(ms: &MeasurementSet) -> Result<Feeds, ObservationError> {
    let feed = ms.feed().map_err(storage)?;
    if let Some(feed_table) = ms.subtable(SubtableId::Feed) {
        require_units(feed_table, "RECEPTOR_ANGLE", "rad")?;
    }
    let mut rows = BTreeMap::<(i32, i32, i32), Vec<Receptors>>::new();
    for row in 0..feed.row_count() {
        let key = (
            feed.i32(row, "ANTENNA_ID").map_err(storage)?,
            feed.i32(row, "FEED_ID").map_err(storage)?,
            feed.i32(row, "SPECTRAL_WINDOW_ID").map_err(storage)?,
        );
        let types: Vec<String> = match feed.array(row, "POLARIZATION_TYPE").map_err(storage)? {
            ArrayValue::String(types) if types.ndim() != 1 => {
                return Err(invalid(format!(
                    "FEED POLARIZATION_TYPE of row {row} has shape {:?}, not one axis",
                    types.shape()
                )));
            }
            ArrayValue::String(types) => types.iter().cloned().collect(),
            _ => return Err(invalid("FEED POLARIZATION_TYPE is not a string array")),
        };
        let angles: Vec<Quantity> = match feed.array(row, "RECEPTOR_ANGLE").map_err(storage)? {
            ArrayValue::Float64(angles) if angles.ndim() != 1 => {
                return Err(invalid(format!(
                    "FEED RECEPTOR_ANGLE of row {row} has shape {:?}, not one axis",
                    angles.shape()
                )));
            }
            ArrayValue::Float64(angles) => angles.iter().map(|angle| radians(*angle)).collect(),
            _ => return Err(invalid("FEED RECEPTOR_ANGLE is not a Float64 array")),
        };
        if types.len() != angles.len() {
            return Err(invalid(format!(
                "FEED row {row} has {} POLARIZATION_TYPE values and {} RECEPTOR_ANGLE values",
                types.len(),
                angles.len()
            )));
        }
        if let Some(num_receptors) = feed.optional_i32(row, "NUM_RECEPTORS").map_err(storage)?
            && i32::try_from(types.len()) != Ok(num_receptors)
        {
            return Err(invalid(format!(
                "FEED row {row} has {} receptors for NUM_RECEPTORS {num_receptors}",
                types.len()
            )));
        }
        rows.entry(key)
            .or_default()
            .push(Receptors { types, angles });
    }
    Ok(Feeds { rows })
}

impl Feeds {
    /// The retained feed lookup and all rows of receptor values it owns.
    pub(super) fn held_bytes(&self) -> usize {
        casa_core::memory::btree_node_bytes::<(i32, i32, i32), Vec<Receptors>>(self.rows.len())
            .saturating_add(
                self.rows
                    .values()
                    .map(|rows| heap::entries(rows, heap::receptors_bytes))
                    .fold(0usize, usize::saturating_add),
            )
    }

    /// Antenna `antenna`'s receptors through feed `feed` in spectral window
    /// `window`: the rows of that antenna, feed and window, else its rows
    /// for every window (-1), which the MeasurementSet definition (and
    /// casacore's `MSFeed`) makes valid for all windows. `None` without
    /// either, as for ALMA's WVR window or a window a simulator wrote no
    /// row for (#943).
    ///
    /// XRADIO's converter (1.3.1, `extract_feed_info`) and casacore's
    /// `MSIter::setFeedInfo` choose the same rows wherever a table's rows
    /// are all for every window or all name windows. Where the two kinds
    /// stand together, both take only a window's own rows (XRADIO once any
    /// row of the dataset's antennas and feeds names a window, `MSIter`
    /// once any row of the table does), so a window without its own row
    /// has none in XRADIO and keeps the previous window's angles in
    /// `MSIter`'s cache. Here the rows for every window serve it, as the
    /// definition says.
    ///
    /// A partition's receptors are one set (MSv4 holds no time
    /// dependence), so where rows of one antenna, feed and window differ,
    /// `FEED` stating receptors per time, the last row in table order is
    /// taken, as casacore's `MSIter` takes it (with a warning); XRADIO's
    /// converter refuses such rows, and a conversion reports them as a
    /// loss.
    pub fn receptors(&self, antenna: i32, feed: i32, window: i32) -> Option<&Receptors> {
        self.rows
            .get(&(antenna, feed, window))
            .or_else(|| self.rows.get(&(antenna, feed, -1)))
            .and_then(|rows| rows.last())
    }

    /// The most heap a partition's copy of one antenna's receptors holds
    /// ([`heap::receptors_bytes`]).
    pub(super) fn largest_receptors_bytes(&self) -> usize {
        self.rows
            .values()
            .flatten()
            .map(heap::receptors_bytes)
            .max()
            .unwrap_or(0)
    }

    /// The first (antenna, feed, window) whose rows differ, among the rows
    /// [`Self::receptors`] reads for `reads` (what partitions read:
    /// [`feed_reads`]): `FEED` states receptors that vary in time, of which
    /// it keeps the last. Rows no read takes (another feed's, a window's
    /// no partition is in, or rows for every window where the window has
    /// its own) do not count.
    pub(crate) fn varying(&self, reads: &BTreeSet<(i32, i32, i32)>) -> Option<(i32, i32, i32)> {
        reads
            .iter()
            .filter_map(|&(antenna, feed, window)| {
                [(antenna, feed, window), (antenna, feed, -1)]
                    .into_iter()
                    .find(|key| self.rows.contains_key(key))
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .find(|key| {
                let rows = &self.rows[key];
                rows.iter().any(|row| row != &rows[0])
            })
    }
}

/// Each (antenna, feed, window) whose receptors the partitions `entries`
/// read: every antenna their baselines name, through its side of the
/// partition's feed pair, in the partition's window. A partition without a
/// feed pair (an MSv4's) reads none.
pub(crate) fn feed_reads(entries: &[PartitionEntry]) -> BTreeSet<(i32, i32, i32)> {
    let mut reads = BTreeSet::new();
    for entry in entries {
        let Some([feed1, feed2]) = entry.feeds else {
            continue;
        };
        let Ok(window) = i32::try_from(entry.window.0) else {
            continue;
        };
        let feed1 = i32::try_from(feed1).ok();
        let feed2 = i32::try_from(feed2).ok();
        for baseline in &entry.baselines {
            if let (Ok(antenna1), Some(feed1)) = (i32::try_from(baseline.antenna1.0), feed1) {
                reads.insert((antenna1, feed1, window));
            }
            if let (Ok(antenna2), Some(feed2)) = (i32::try_from(baseline.antenna2.0), feed2) {
                reads.insert((antenna2, feed2, window));
            }
        }
    }
    reads
}

pub(crate) fn metres(value: f64) -> Quantity {
    Quantity::new(value, "m").expect("metres parse")
}

pub(crate) fn radians(value: f64) -> Quantity {
    Quantity::new(value, "rad").expect("radians parse")
}

/// First `SOURCE::NAME` for each non-negative `SOURCE_ID`, read in one pass.
fn read_source_names(ms: &MeasurementSet) -> Result<BTreeMap<i32, String>, ObservationError> {
    let Some(table) = ms.subtable(SubtableId::Source) else {
        return Ok(BTreeMap::new());
    };
    let mut names = BTreeMap::new();
    for row in 0..table.row_count() {
        let id = crate::subtables::get_i32(table, row, "SOURCE_ID").map_err(storage)?;
        if id >= 0 && !names.contains_key(&id) {
            names.insert(
                id,
                crate::subtables::get_string(table, row, "NAME").map_err(storage)?,
            );
        }
    }
    Ok(names)
}

/// The scans: MAIN's distinct `SCAN_NUMBER`s in ascending order, named by
/// their decimal number as XRADIO names them, with the `STATE::OBS_MODE`
/// intents of their rows' states (`states_by_number`, each scan's
/// `STATE_ID`s; `modes`, each `STATE` row's `OBS_MODE`); and the scan of
/// each `SCAN_NUMBER`.
pub(super) fn scans(
    states_by_number: BTreeMap<i32, BTreeSet<i32>>,
    modes: &[&str],
) -> (Vec<ScanEntry>, BTreeMap<i32, ScanId>) {
    let mut index = BTreeMap::new();
    let mut scans = Vec::with_capacity(states_by_number.len());
    for (number, states) in states_by_number {
        index.insert(
            number,
            ScanId(u32::try_from(scans.len()).expect("scans fit in u32")),
        );
        scans.push(ScanEntry {
            name: number.to_string(),
            number: Some(number),
            intents: owned_intents(scan_intents(&states, modes)),
        });
    }
    (scans, index)
}

/// The spectral window and correlation products of one data description.
pub(super) struct SpectralSetup {
    /// The `SPECTRAL_WINDOW` row.
    pub(super) spectral_window_id: u32,
    pub(super) spectral_window: String,
    pub(super) frequencies_hz: Vec<f64>,
    pub(super) frequency_frame: FrequencyRef,
    pub(super) channel_widths_hz: Vec<f64>,
    pub(super) correlations: Vec<Correlation>,
}

impl SpectralSetup {
    /// The heap a copy of the setup holds.
    pub(super) fn heap_bytes(&self) -> usize {
        self.spectral_window
            .len()
            .saturating_add(size_of_val(self.frequencies_hz.as_slice()))
            .saturating_add(size_of_val(self.channel_widths_hz.as_slice()))
            .saturating_add(size_of_val(self.correlations.as_slice()))
    }
}

/// The most [`spectral_setups`] holds: each `DATA_DESCRIPTION` row's
/// copies of its window's name, channels and widths (`NUM_CHAN` of each)
/// and its polarization's products (`NUM_CORR`), read from the rows the
/// opening loads.
pub(super) fn setups_bytes(ms: &MeasurementSet) -> Result<usize, ObservationError> {
    let descriptions = ms.data_description().map_err(storage)?;
    let windows = ms.spectral_window().map_err(storage)?;
    let polarizations = ms.polarization().map_err(storage)?;
    let mut bytes = 0usize;
    for row in 0..descriptions.row_count() {
        let window = descriptions.spectral_window_id(row).map_err(storage)?;
        let polarization = descriptions.polarization_id(row).map_err(storage)?;
        let channels = usize::try_from(window)
            .ok()
            .filter(|window| *window < windows.row_count())
            .map(|window| {
                Ok::<_, ObservationError>((
                    windows.num_chan(window).map_err(storage)?,
                    windows.name(window).map_err(storage)?.len(),
                ))
            })
            .transpose()?
            .map_or(0, |(channels, name)| {
                usize::try_from(channels)
                    .unwrap_or(0)
                    .saturating_mul(2)
                    .saturating_mul(size_of::<f64>())
                    .saturating_add(name)
            });
        let products = usize::try_from(polarization)
            .ok()
            .filter(|polarization| *polarization < polarizations.row_count())
            .map(|polarization| polarizations.num_corr(polarization).map_err(storage))
            .transpose()?
            .map_or(0, |products| {
                usize::try_from(products)
                    .unwrap_or(0)
                    .saturating_mul(size_of::<Correlation>())
            });
        bytes = bytes
            .saturating_add(size_of::<SpectralSetup>())
            .saturating_add(channels)
            .saturating_add(products);
    }
    Ok(bytes)
}

/// Every `DATA_DESCRIPTION` row's spectral setup.
pub(super) fn spectral_setups(
    ms: &MeasurementSet,
    visibility_frequency_frame: bool,
) -> Result<Vec<SpectralSetup>, ObservationError> {
    let descriptions = ms.data_description().map_err(storage)?;
    let windows = ms.spectral_window().map_err(storage)?;
    let window_table = windows.table();
    let frequency_refs = crate::columns::frequency_columns::ChanFreqColumn::new(window_table);
    require_units(window_table, "CHAN_FREQ", "Hz")?;
    require_units(window_table, "CHAN_WIDTH", "Hz")?;
    require_no_measure_offset(window_table, "CHAN_FREQ")?;
    let polarizations = ms.polarization().map_err(storage)?;
    let pol_table = polarizations.table();
    (0..descriptions.row_count())
        .map(|row| {
            let window_id = descriptions.spectral_window_id(row).map_err(storage)?;
            let window = usize::try_from(window_id)
                .map_err(|_| invalid(format!("negative SPECTRAL_WINDOW_ID {window_id}")))?;
            if window >= windows.row_count() {
                return Err(invalid(format!(
                    "DATA_DESCRIPTION row {row} names SPECTRAL_WINDOW_ID {window_id} outside SPECTRAL_WINDOW"
                )));
            }
            let spectral_window_id = u32::try_from(window)
                .map_err(|_| invalid("SPECTRAL_WINDOW_ID exceeds u32 range"))?;
            let pol_id = descriptions.polarization_id(row).map_err(storage)?;
            let polarization = usize::try_from(pol_id)
                .map_err(|_| invalid(format!("negative POLARIZATION_ID {pol_id}")))?;
            if polarization >= polarizations.row_count() {
                return Err(invalid(format!(
                    "DATA_DESCRIPTION row {row} names POLARIZATION_ID {pol_id} outside POLARIZATION"
                )));
            }
            let frequency_frame = if visibility_frequency_frame {
                frequency_refs.visibility_frequency_reference(window)
            } else {
                frequency_refs.frequency_reference(window)
            }
            .map_err(storage)?;
            let num_chan = windows.num_chan(window).map_err(storage)?;
            if num_chan < 0 {
                return Err(invalid(format!(
                    "SPECTRAL_WINDOW row {window} has negative NUM_CHAN {num_chan}"
                )));
            }
            let chan_freq = crate::subtables::get_array(window_table, window, "CHAN_FREQ")
                .map_err(storage)?;
            let frequencies_hz =
                super::metadata::per_channel(Some(chan_freq), "CHAN_FREQ", num_chan)?
                    .expect("defined CHAN_FREQ array");
            let chan_width = crate::subtables::get_array(window_table, window, "CHAN_WIDTH")
                .map_err(storage)?;
            let channel_widths_hz =
                super::metadata::per_channel(Some(chan_width), "CHAN_WIDTH", num_chan)?
                    .expect("defined CHAN_WIDTH array");
            let num_corr = polarizations.num_corr(polarization).map_err(storage)?;
            if num_corr < 0 {
                return Err(invalid(format!(
                    "POLARIZATION row {polarization} has negative NUM_CORR {num_corr}"
                )));
            }
            let corr_codes = match crate::subtables::get_array(pol_table, polarization, "CORR_TYPE")
                .map_err(storage)?
            {
                ArrayValue::Int32(codes) if codes.ndim() != 1 => {
                    return Err(invalid(format!(
                        "CORR_TYPE has shape {:?}, not one axis",
                        codes.shape()
                    )));
                }
                ArrayValue::Int32(codes) if i32::try_from(codes.len()) != Ok(num_corr) => {
                    return Err(invalid(format!(
                        "CORR_TYPE holds {} values for a polarization of NUM_CORR {num_corr}",
                        codes.len()
                    )));
                }
                ArrayValue::Int32(codes) => codes,
                _ => return Err(invalid("POLARIZATION CORR_TYPE is not an Int32 array")),
            };
            let correlations = corr_codes
                .iter()
                .map(|&code| {
                    Correlation::from_casacore_code(code)
                        .ok_or_else(|| invalid(format!("unknown CORR_TYPE {code}")))
                })
                .collect::<Result<_, _>>()?;
            Ok(SpectralSetup {
                spectral_window_id,
                spectral_window: windows.name(window).map_err(storage)?,
                frequencies_hz,
                frequency_frame,
                channel_widths_hz,
                correlations,
            })
        })
        .collect()
}

/// The most partition `(key, grid)`'s catalogue entry holds before it is
/// built: its setup's copy, observing mode, intents, fields and scans
/// (at most one of each per time), baselines, states and data groups
/// (`groups`), and the receptors of each antenna its baselines name,
/// `antennas` at most, each at most `receptors` bytes.
pub(super) fn entry_bytes(
    (key, grid): &(index::PartitionKey<'_>, index::Grid),
    setups: &[SpectralSetup],
    groups: &[DataGroupEntry],
    (receptors, antennas): (usize, usize),
) -> usize {
    let setup = usize::try_from(key.data_description)
        .ok()
        .and_then(|row| setups.get(row))
        .map_or(0, SpectralSetup::heap_bytes);
    let (intents, scratch) = intent_list_bytes(mode_intents(key.obs_mode));
    let groups = groups
        .iter()
        .map(|g| size_of::<DataGroupEntry>().saturating_add(heap::group_bytes(g)))
        .fold(0usize, usize::saturating_add);
    let receptor_count = grid.baselines.len().saturating_mul(2).min(antennas);
    let per_time_ids = grid
        .field_per_time
        .len()
        .saturating_mul(size_of::<FieldId>())
        .saturating_add(grid.scan_per_time.len().saturating_mul(size_of::<ScanId>()));
    size_of::<PartitionEntry>()
        .saturating_add(size_of::<Partition>())
        .saturating_add(setup)
        .saturating_add(key.obs_mode.len())
        .saturating_add(intents)
        .saturating_add(scratch)
        .saturating_add(per_time_ids)
        .saturating_add(size_of_val(grid.baselines.as_slice()))
        .saturating_add(grid.states.len().saturating_mul(size_of::<StateId>()))
        .saturating_add(groups)
        .saturating_add(casa_core::memory::btree_node_bytes::<AntennaId, Receptors>(
            receptor_count,
        ))
        .saturating_add(receptor_count.saturating_mul(receptors))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use casa_core::measures::{EpochRef, MEpoch};
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_observation::{
        AntennaId, ObservationError, OrderedBaseline, PartitionEntry, SourceId, VisibilityUnits,
        WindowId,
    };
    use casa_tables::{ColumnSchema, Table, TableSchema};
    use ndarray::ArrayD;

    use super::*;
    use crate::{MeasurementSet, MeasurementSetBuilder, SubtableId};

    #[test]
    fn schedule_lines_name_their_uids_as_xradio_reads_them() {
        let lines = [
            "[SchedulingBlock uid://A001/X3571/X122,",
            "ExecBlock uid://A002/X1003af4/X75a3]",
        ];
        assert_eq!(
            scheduled_uid(lines[0], "SchedulingBlock").as_deref(),
            Some("uid://A001/X3571/X122")
        );
        assert_eq!(
            scheduled_uid(lines[1], "ExecBlock").as_deref(),
            Some("uid://A002/X1003af4/X75a3")
        );
        assert_eq!(scheduled_uid("default", "ExecBlock"), None);
        assert_eq!(scheduled_uid("ExecBlock ", "ExecBlock"), None);
    }

    #[test]
    fn malformed_measinfo_offsets_and_quantum_units_are_refused() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("DATA", PrimitiveType::Float32),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);

        // Non-record MEASINFO must be refused rather than silently defaulting.
        let mut kw = RecordValue::default();
        kw.upsert("MEASINFO", Value::Scalar(ScalarValue::Int32(1)));
        table.set_column_keywords("TIME", kw);
        assert!(matches!(
            measure_reference(&table, "TIME"),
            Err(ObservationError::InvalidStore { .. })
        ));

        // Non-string MEASINFO.Ref must be refused.
        let mut kw = RecordValue::default();
        let mut info = RecordValue::default();
        info.upsert("Ref", Value::Scalar(ScalarValue::Int32(5)));
        kw.upsert("MEASINFO", Value::Record(info));
        table.set_column_keywords("TIME", kw);
        assert!(matches!(
            measure_reference(&table, "TIME"),
            Err(ObservationError::InvalidStore { .. })
        ));

        // RefOffMsr and RefOffCol must be refused as Unsupported.
        for offset_key in ["RefOffMsr", "RefOffCol"] {
            let mut kw = RecordValue::default();
            let mut info = RecordValue::default();
            info.upsert("Ref", Value::Scalar(ScalarValue::String("UTC".into())));
            info.upsert(
                offset_key,
                Value::Scalar(ScalarValue::String("OFF_COL".into())),
            );
            kw.upsert("MEASINFO", Value::Record(info));
            table.set_column_keywords("TIME", kw);
            assert!(matches!(
                measure_reference(&table, "TIME"),
                Err(ObservationError::Unsupported { .. })
            ));
            assert!(matches!(
                require_no_measure_offset(&table, "TIME"),
                Err(ObservationError::Unsupported { .. })
            ));
        }

        // Non-string or empty QuantumUnits must be refused.
        let mut kw = RecordValue::default();
        kw.upsert("QuantumUnits", Value::Scalar(ScalarValue::Int32(7)));
        table.set_column_keywords("TIME", kw);
        assert!(matches!(
            require_units(&table, "TIME", "s"),
            Err(ObservationError::InvalidStore { .. })
        ));

        let mut kw = RecordValue::default();
        kw.upsert(
            "QuantumUnits",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
            )),
        );
        table.set_column_keywords("TIME", kw);
        assert!(matches!(
            require_units(&table, "TIME", "s"),
            Err(ObservationError::InvalidStore { .. })
        ));

        // data_units skips blank leading array elements and picks the first nonempty one.
        let mut kw = RecordValue::default();
        kw.upsert(
            "QuantumUnits",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![3], vec!["".into(), "  ".into(), "Jy".into()]).unwrap(),
            )),
        );
        table.set_column_keywords("DATA", kw);
        assert_eq!(data_units(&table, "DATA"), VisibilityUnits::Jansky);

        let mut kw = RecordValue::default();
        kw.upsert(
            "QuantumUnits",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![2], vec![" ".into(), "K".into()]).unwrap(),
            )),
        );
        table.set_column_keywords("DATA", kw);
        assert_eq!(
            data_units(&table, "DATA"),
            VisibilityUnits::Declared("K".into())
        );
    }

    #[test]
    fn spectral_setups_validate_shapes_and_bounds() {
        use crate::schema;
        use crate::subtable_rows::row_from_defs;

        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).expect("ms");

        // 1. SPECTRAL_WINDOW: 2-D CHAN_FREQ and mismatched CHAN_WIDTH refused.
        let spw = ms.subtable_mut(SubtableId::SpectralWindow).expect("SPW");
        spw.remove_column("CHAN_FREQ").expect("rm CHAN_FREQ");
        spw.add_column(
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, None),
            None,
        )
        .expect("var CHAN_FREQ");
        spw.add_row(row_from_defs(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                (
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![2, 2], vec![1e9, 2e9, 3e9, 4e9]).unwrap(),
                    )),
                ),
                (
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![4], vec![1e6; 4]).unwrap(),
                    )),
                ),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4))),
            ],
        ))
        .expect("spw row");
        ms.polarization_mut()
            .expect("pol")
            .table_mut()
            .add_row(row_from_defs(
                schema::polarization::REQUIRED_COLUMNS,
                &[
                    (
                        "CORR_TYPE",
                        Value::Array(ArrayValue::Int32(
                            ArrayD::from_shape_vec(vec![1], vec![9]).unwrap(),
                        )),
                    ),
                    (
                        "CORR_PRODUCT",
                        Value::Array(ArrayValue::Int32(
                            ArrayD::from_shape_vec(vec![2, 1], vec![0, 0]).unwrap(),
                        )),
                    ),
                    ("NUM_CORR", Value::Scalar(ScalarValue::Int32(1))),
                ],
            ))
            .expect("pol row");
        ms.data_description_mut()
            .expect("dd")
            .table_mut()
            .add_row(row_from_defs(
                schema::data_description::REQUIRED_COLUMNS,
                &[
                    ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ],
            ))
            .expect("dd row");
        let err = spectral_setups(&ms, false).err().expect("2D CHAN_FREQ");
        assert!(err.to_string().contains("CHAN_FREQ"), "{err}");

        // Fix CHAN_FREQ to 1-D [4], break POLARIZATION NUM_CORR to 2 (mismatched with len 1).
        ms.spectral_window_mut()
            .expect("spw")
            .set_array(
                0,
                "CHAN_FREQ",
                ArrayValue::Float64(ArrayD::from_shape_vec(vec![4], vec![1e9; 4]).unwrap()),
            )
            .expect("fix chan_freq");
        ms.polarization_mut()
            .expect("pol")
            .set_i32(0, "NUM_CORR", 2)
            .expect("mismatch num_corr");
        let err = spectral_setups(&ms, false)
            .err()
            .expect("NUM_CORR mismatch");
        assert!(err.to_string().contains("CORR_TYPE"), "{err}");

        // OOB SPECTRAL_WINDOW_ID in DATA_DESCRIPTION returns InvalidStore.
        ms.polarization_mut()
            .expect("pol")
            .set_i32(0, "NUM_CORR", 1)
            .expect("fix num_corr");
        ms.data_description_mut()
            .expect("dd")
            .set_i32(0, "SPECTRAL_WINDOW_ID", 9)
            .expect("oob spw");
        assert!(matches!(
            spectral_setups(&ms, false),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("SPECTRAL_WINDOW_ID")
        ));
    }

    #[test]
    fn antennas_feeds_and_observations_validate_shapes() {
        use crate::schema;
        use crate::subtable_rows::row_from_defs;

        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).expect("ms");

        // 1. ANTENNA: 2-D [1, 3] POSITION is refused; strided 1-D [3] is accepted.
        let ant = ms.subtable_mut(SubtableId::Antenna).expect("ANTENNA");
        ant.remove_column("POSITION").expect("rm POSITION");
        ant.add_column(
            ColumnSchema::array_variable("POSITION", PrimitiveType::Float64, None),
            None,
        )
        .expect("var POSITION");
        ant.add_row(row_from_defs(
            schema::antenna::REQUIRED_COLUMNS,
            &[
                ("NAME", Value::Scalar(ScalarValue::String("A0".into()))),
                ("STATION", Value::Scalar(ScalarValue::String("S0".into()))),
                ("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
                ("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(12.0))),
                (
                    "POSITION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![1, 3], vec![1.0, 2.0, 3.0]).unwrap(),
                    )),
                ),
            ],
        ))
        .expect("ant row");
        assert!(matches!(
            read_antennas(&ms),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("POSITION")
        ));
        let base = ndarray::Array1::from_vec(vec![30.0_f64, 20.0, 10.0]);
        let strided = base.slice_move(ndarray::s![..;-1]).into_dyn();
        assert!(strided.as_slice().is_none(), "non-contiguous [3]");
        ms.subtable_mut(SubtableId::Antenna)
            .expect("ANTENNA")
            .row_accessor_mut()
            .set_cell(0, "POSITION", Value::Array(ArrayValue::Float64(strided)))
            .expect("set strided");
        let antennas = read_antennas(&ms).expect("strided [3] accepted");
        assert_eq!(antennas[0].position.values(), [10.0, 20.0, 30.0]);

        // 3. FEED: mismatched POLARIZATION_TYPE vs RECEPTOR_ANGLE refused.
        ms.subtable_mut(SubtableId::Feed)
            .expect("FEED")
            .add_row(row_from_defs(
                schema::feed::REQUIRED_COLUMNS,
                &[
                    ("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("FEED_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(-1))),
                    ("NUM_RECEPTORS", Value::Scalar(ScalarValue::Int32(2))),
                    (
                        "POLARIZATION_TYPE",
                        Value::Array(ArrayValue::String(
                            ArrayD::from_shape_vec(vec![2], vec!["X".into(), "Y".into()]).unwrap(),
                        )),
                    ),
                    (
                        "RECEPTOR_ANGLE",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![1], vec![0.0]).unwrap(),
                        )),
                    ),
                ],
            ))
            .expect("feed row");
        assert!(matches!(
            read_feeds(&ms),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("RECEPTOR_ANGLE")
        ));

        // 4. OBSERVATION: non-string SCHEDULE and 2-D TIME_RANGE refused.
        let obs_table = ms.subtable_mut(SubtableId::Observation).expect("OBS");
        obs_table.remove_column("SCHEDULE").expect("rm SCHEDULE");
        obs_table
            .add_column(
                ColumnSchema::array_variable("SCHEDULE", PrimitiveType::Int32, None),
                None,
            )
            .expect("int SCHEDULE");
        obs_table
            .remove_column("TIME_RANGE")
            .expect("rm TIME_RANGE");
        obs_table
            .add_column(
                ColumnSchema::array_variable("TIME_RANGE", PrimitiveType::Float64, None),
                None,
            )
            .expect("var TIME_RANGE");
        obs_table
            .add_row(row_from_defs(
                schema::observation::REQUIRED_COLUMNS,
                &[
                    (
                        "TELESCOPE_NAME",
                        Value::Scalar(ScalarValue::String("VLA".into())),
                    ),
                    ("OBSERVER", Value::Scalar(ScalarValue::String("O".into()))),
                    ("PROJECT", Value::Scalar(ScalarValue::String("P".into()))),
                    (
                        "SCHEDULE",
                        Value::Array(ArrayValue::Int32(
                            ArrayD::from_shape_vec(vec![1], vec![1]).unwrap(),
                        )),
                    ),
                ],
            ))
            .expect("obs row");
        assert!(matches!(
            read_observations(&ms),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("SCHEDULE")
        ));
        let obs_table = ms.subtable_mut(SubtableId::Observation).expect("OBS");
        obs_table
            .remove_column("SCHEDULE")
            .expect("rm bad SCHEDULE");
        obs_table
            .row_accessor_mut()
            .set_cell(
                0,
                "TIME_RANGE",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![1.0, 2.0]).unwrap(),
                )),
            )
            .expect("2D TIME_RANGE");
        assert!(matches!(
            read_observations(&ms),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("TIME_RANGE")
        ));
    }

    #[test]
    fn feed_reads_skips_u32_above_i32_max_and_field_epoch_matches_casacore() {
        let entry = PartitionEntry {
            spectral_window: String::new(),
            window: WindowId(u32::MAX),
            frequencies_hz: Vec::new(),
            frequency_frame: FrequencyRef::LSRK,
            channel_widths_hz: Vec::new(),
            correlations: Vec::new(),
            intents: Vec::new(),
            observation: casa_observation::ObservationId(0),
            feeds: Some([0, u32::MAX]),
            fields: Vec::new(),
            scans: Vec::new(),
            baselines: vec![OrderedBaseline {
                antenna1: AntennaId(u32::MAX),
                antenna2: AntennaId(0),
            }],
            time_scale: EpochRef::UTC,
            time_origin: casa_core::measures::MjdHighPrec::new(0.0, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            states: Vec::new(),
            processor: None,
        };
        assert!(
            feed_reads(&[entry]).is_empty(),
            "u32::MAX must not wrap to -1 wildcard"
        );

        let mut ms = MeasurementSet::create_memory(
            MeasurementSetBuilder::new().with_optional_subtable(SubtableId::Source),
        )
        .expect("ms");
        let epoch_s = 4_800_000_001.0_f64;
        assert_ne!(
            (epoch_s / 86_400.0).to_bits(),
            (epoch_s * (1.0 / 86_400.0)).to_bits(),
            "test epoch distinguishes division from casacore Quantity multiplication"
        );
        let dir = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 1], vec![0.5, -0.25]).unwrap(),
        ));
        ms.subtable_mut(SubtableId::Field)
            .expect("FIELD")
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("F0".into()))),
                RecordField::new("CODE", Value::Scalar(ScalarValue::String("T".into()))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("PHASE_DIR", dir.clone()),
                RecordField::new("DELAY_DIR", dir.clone()),
                RecordField::new("REFERENCE_DIR", dir),
                RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(-1))),
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(epoch_s))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .expect("field row");
        // Even if a caller passes a map with key -1, FIELD.SOURCE_ID = -1 means no source.
        let fields = fields_and_uvw(&ms, &BTreeMap::from([(-1, SourceId(0))])).expect("fields");
        let entry = &fields.entries[0];
        assert!(entry.source.is_none() && entry.source_name.is_none());
        let expected = MEpoch::from_mjd_seconds(epoch_s, EpochRef::UTC);
        let actual = entry.reference_epoch.as_ref().expect("reference_epoch");
        assert_eq!(
            actual.value().day().to_bits(),
            expected.value().day().to_bits()
        );
        assert_eq!(
            actual.value().frac().to_bits(),
            expected.value().frac().to_bits()
        );
    }
}
