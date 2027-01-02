// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `SOURCE` rows of an MSv2 a plan creates.
//!
//! A catalogue that states its sources has each logical source's records
//! written in stored order under one `SOURCE_ID` (its catalogue index),
//! each in its window (`SPECTRAL_WINDOW_ID` -1 for every window), with
//! `TRANSITION`, `REST_FREQUENCY`, `SYSVEL`, `POSITION` and `PULSAR_ID`
//! when some record states them; a record's unstated line array is an
//! undefined cell. A catalogue that states none (an MSv4's, until #976) has
//! one row per source its fields name and per window, at the first such
//! field's direction, as CASA's fillers write them and XRADIO's converter
//! looks them up, which is noted as defaulted.

use casa_core::RecordField;
use casa_core::measures::MeasFrame;
use casa_core::measures::direction::DirectionRef;
use casa_measures::table_measures::{MeasureType, TableMeasDesc};
use casa_observation::{Catalogue, FieldEntry, ObservationError, SourceRecord, SourceWindow};
use casa_tables::table_quantum::TableQuantumDesc;
use casa_tables::{ColumnSchema, Table};

use super::Loss;
use super::msv2_identity::{field_time, utc_seconds};
use super::msv2_tables::Notes;
use crate::MeasurementSet;
use crate::observation_io::update::{request_error, storage};
use crate::schema::{self, SubtableId, optional_columns};
use crate::subtable_rows::{f, f64_array, i, row_from_defs, s, string_array, subtable_mut};

/// Seconds per day, for MSv2 `TIME` (MJD seconds).
const SECONDS_PER_DAY: f64 = 86_400.0;

fn require_finite(value: f64, what: &str) -> Result<f64, ObservationError> {
    if !value.is_finite() {
        return Err(request_error(format!("{what} is not finite")));
    }
    Ok(value)
}

fn require_finite_pair(pair: [f64; 2], what: &str) -> Result<[f64; 2], ObservationError> {
    Ok([
        require_finite(pair[0], what)?,
        require_finite(pair[1], what)?,
    ])
}

fn safe_span_and_midpoint(time_range: [f64; 2]) -> Result<(f64, f64), ObservationError> {
    let start = require_finite(time_range[0], "SOURCE time range start")?;
    let end = require_finite(time_range[1], "SOURCE time range end")?;
    let span = require_finite(end - start, "SOURCE INTERVAL")?;
    let midpoint = require_finite(start + 0.5 * span, "SOURCE TIME")?;
    Ok((span, midpoint))
}

/// The sources a catalogue that states none has its fields name: each
/// name once, at its first field's direction ([`source_direction`]).
pub(super) struct NamedSources(Vec<(String, [f64; 2])>);

/// The sources `catalogue`'s fields name, when it states no sources of
/// its own, each at its first field's direction at that field's time
/// ([`field_time`] from `times`).
///
/// # Errors
///
/// A field epoch in another scale than UTC, or a body's direction that
/// cannot be evaluated.
pub(super) fn named(
    catalogue: &Catalogue,
    times: (f64, &[Option<f64>]),
) -> Result<NamedSources, ObservationError> {
    let mut named: Vec<(String, [f64; 2])> = Vec::new();
    if catalogue.sources.is_empty() {
        for (index, field) in catalogue.fields.iter().enumerate() {
            if let Some(name) = &field.source_name
                && !named.iter().any(|known| known.0 == *name)
            {
                let (time, _) = field_time(field, index, times)?;
                named.push((name.clone(), source_direction(field, time)?));
            }
        }
    }
    Ok(NamedSources(named))
}

/// A source's `DIRECTION`, from its first field (at `field_time`, MJD
/// seconds): a fixed field's phase centre, or the body a moving field
/// follows at that time (clamped to its samples), in J2000 as the column
/// states it. The source is the body; its fields are offsets from it.
fn source_direction(field: &FieldEntry, field_time: f64) -> Result<[f64; 2], ObservationError> {
    let field_time = require_finite(field_time, "SOURCE field time")?;
    let Some(ephemeris) = field.ephemeris.as_deref() else {
        if field.phase_centre.refer() != DirectionRef::J2000 {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 source directions in another frame than J2000",
            });
        }
        let (longitude, latitude) = field.phase_centre.as_angles();
        return require_finite_pair([longitude, latitude], "SOURCE DIRECTION");
    };
    let times = ephemeris.times_mjd();
    let mjd = (field_time / SECONDS_PER_DAY).clamp(times[0], times[times.len() - 1]);
    let body = crate::ephemeris::reference_direction(ephemeris, mjd, [0.0, 0.0])
        .and_then(|body| {
            body.convert_to(DirectionRef::J2000, &MeasFrame::new())
                .map_err(Into::into)
        })
        .map_err(storage)?;
    let (longitude, latitude) = body.as_angles();
    require_finite_pair([longitude, latitude], "SOURCE DIRECTION")
}

/// The `SOURCE_ID` of `field`: its logical source's, or in a catalogue
/// that states no sources the source its name names; -1 for none.
pub(super) fn field_source(catalogue: &Catalogue, field: &FieldEntry, named: &NamedSources) -> i32 {
    if let Some(source) = field.source {
        return source.0 as i32;
    }
    if !catalogue.sources.is_empty() {
        return -1;
    }
    field
        .source_name
        .as_ref()
        .and_then(|name| named.0.iter().position(|known| known.0 == *name))
        .map_or(-1, |id| id as i32)
}

/// The `SOURCE` rows of `catalogue`, each window's by its row in
/// `window_rows` (`None` for a window not written, whose records are a
/// loss), over data spanning `time_range` (MJD seconds).
pub(super) fn write(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    (named, window_rows): (&NamedSources, &[Option<i32>]),
    time_range: [f64; 2],
    notes: &mut Notes,
) -> Result<(), ObservationError> {
    if catalogue.sources.is_empty() {
        return from_fields(ms, named, window_rows, time_range, notes);
    }
    let mut retained: Vec<(i32, &str, i32, &SourceRecord)> = Vec::new();
    let mut dropped = 0usize;
    for (id, source) in catalogue.sources.iter().enumerate() {
        let source_id = i32::try_from(id).map_err(|_| request_error("SOURCE_ID overflows i32"))?;
        for record in &source.records {
            let window = match record.window {
                SourceWindow::All => -1,
                SourceWindow::Window(window) => {
                    match window_rows.get(window.0 as usize).copied().flatten() {
                        Some(row) if row >= 0 => row,
                        Some(_) => {
                            return Err(request_error("SOURCE spectral window row is negative"));
                        }
                        None => {
                            dropped += 1;
                            continue;
                        }
                    }
                }
            };
            retained.push((source_id, &source.name, window, record));
        }
    }
    let table = subtable_mut(ms, SubtableId::Source).map_err(storage)?;
    let retained_records: Vec<&SourceRecord> =
        retained.iter().map(|(_, _, _, record)| *record).collect();
    let columns = Columns::add(table, &retained_records)?;
    if retained_records.iter().any(|record| record.model.is_some()) {
        table
            .add_column(ColumnSchema::record("SOURCE_MODEL"), None)
            .map_err(storage)?;
    }
    for (source_id, name, window, record) in retained {
        let mut row = row_from_defs(
            schema::source::REQUIRED_COLUMNS,
            &required((source_id, name, window), record, time_range, notes)?,
        );
        columns.optional(&mut row, record, notes)?;
        if let Some(model) = &record.model {
            row.push(RecordField::new(
                "SOURCE_MODEL",
                casa_core::Value::Record((**model).clone()),
            ));
        }
        table.add_row(row).map_err(storage)?;
    }
    if dropped > 0 {
        notes.lost(Loss::Table(format!(
            "SOURCE records of spectral windows not written ({dropped})"
        )));
    }
    columns.describe(table)
}

/// A record's required columns: its source's `id` and `name`, the row of
/// its `window`, and its own members or MSv2's defaults.
fn required(
    (id, name, window): (i32, &str, i32),
    record: &SourceRecord,
    time_range: [f64; 2],
    notes: &mut Notes,
) -> Result<Vec<(&'static str, casa_core::Value)>, ObservationError> {
    let time = record.time.as_ref().map(utc_seconds).transpose()?;
    let direction = record
        .direction
        .as_ref()
        .map(|direction| {
            let (longitude, latitude) = direction.as_angles();
            require_finite_pair([longitude, latitude], "SOURCE DIRECTION")
        })
        .transpose()?;
    let interval_s = record
        .interval_s
        .map(|value| require_finite(value, "SOURCE INTERVAL"))
        .transpose()?;
    let proper_motion = record
        .proper_motion_rad_s
        .map(|pair| require_finite_pair(pair, "SOURCE PROPER_MOTION"))
        .transpose()?;
    let (default_interval, default_time) = if interval_s.is_none() || time.is_none() {
        safe_span_and_midpoint(time_range)?
    } else {
        (0.0, 0.0)
    };
    Ok(vec![
        (
            "CALIBRATION_GROUP",
            i(notes.or(record.calibration_group, "SOURCE CALIBRATION_GROUP", || -1)),
        ),
        (
            "CODE",
            s(&notes.or(record.code.clone(), "SOURCE CODE", String::new)),
        ),
        (
            "DIRECTION",
            f64_array(
                &notes.or(direction, "SOURCE DIRECTION", || [0.0, 0.0]),
                vec![2],
            ),
        ),
        (
            "INTERVAL",
            f(notes.or(interval_s, "SOURCE INTERVAL", || default_interval)),
        ),
        ("NAME", s(name)),
        (
            "NUM_LINES",
            i(i32::try_from(record.num_lines).map_err(|_| request_error("too many lines"))?),
        ),
        (
            "PROPER_MOTION",
            f64_array(
                &notes.or(proper_motion, "SOURCE PROPER_MOTION", || [0.0, 0.0]),
                vec![2],
            ),
        ),
        ("SOURCE_ID", i(id)),
        ("SPECTRAL_WINDOW_ID", i(window)),
        ("TIME", f(notes.or(time, "SOURCE TIME", || default_time))),
    ])
}

/// The optional `SOURCE` columns some record of the catalogue states, and
/// the one frame each measure column's records share.
struct Columns {
    direction: DirectionRef,
    transitions: bool,
    rest: Option<String>,
    /// `SYSVEL`, and its frame when stated.
    velocities: Option<Option<String>>,
    positions: bool,
    pulsars: bool,
}

impl Columns {
    /// Add to `table` the optional columns the retained `records` state,
    /// refusing a measure column whose records are in several frames.
    fn add(table: &mut Table, records: &[&SourceRecord]) -> Result<Self, ObservationError> {
        let direction = one_frame(
            records
                .iter()
                .filter_map(|record| record.direction.as_ref().map(|d| d.refer())),
            "writing MSv2 source directions in several frames",
        )?
        .unwrap_or(DirectionRef::J2000);
        let rest = one_frame(
            records
                .iter()
                .filter_map(|record| record.rest_frequencies.as_ref())
                .flatten()
                .map(|frequency| frequency.refer().as_str().to_string()),
            "writing MSv2 rest frequencies in several frames",
        )?;
        let any_rest = records
            .iter()
            .any(|record| record.rest_frequencies.is_some());
        let velocity_frame = one_frame(
            records
                .iter()
                .filter_map(|record| record.systemic_velocities.as_ref())
                .flatten()
                .map(|velocity| velocity.frame.map(|frame| frame.as_str().to_string())),
            "writing MSv2 systemic velocities in several frames, or some unstated",
        )?;
        let any_velocity = records
            .iter()
            .any(|record| record.systemic_velocities.is_some());
        let columns = Self {
            direction,
            transitions: records.iter().any(|record| record.transitions.is_some()),
            rest: rest.or_else(|| any_rest.then(|| "LSRK".to_string())),
            velocities: any_velocity.then(|| velocity_frame.flatten()),
            positions: records.iter().any(|record| record.position.is_some()),
            pulsars: records.iter().any(|record| record.pulsar_id.is_some()),
        };
        // In casacore's order (MSSourceEnums), as CASA's writers add them.
        for (name, wanted) in [
            ("POSITION", columns.positions),
            ("PULSAR_ID", columns.pulsars),
            ("REST_FREQUENCY", columns.rest.is_some()),
            ("SYSVEL", columns.velocities.is_some()),
            ("TRANSITION", columns.transitions),
        ] {
            if !wanted {
                continue;
            }
            let definition = optional_columns(SubtableId::Source)
                .iter()
                .find(|definition| definition.name == name)
                .expect("an optional SOURCE column");
            // A scalar or fixed-shape column is added with the default every
            // cell then has until its row is written: MSv2's.
            let (schema, default) = match name {
                "PULSAR_ID" => (
                    ColumnSchema::scalar(name, definition.data_type),
                    Some(i(-1)),
                ),
                "POSITION" => (
                    ColumnSchema::array_fixed(name, definition.data_type, vec![3]),
                    Some(f64_array(&[0.0; 3], vec![3])),
                ),
                _ => (
                    ColumnSchema::array_variable(name, definition.data_type, Some(1)),
                    None,
                ),
            };
            table.add_column(schema, default).map_err(storage)?;
        }
        Ok(columns)
    }

    /// Add `record`'s optional cells to `row`: a stated line array or
    /// position, and its pulsar, MSv2's default when the column is written
    /// but the record states none.
    fn optional(
        &self,
        row: &mut casa_core::RecordValue,
        record: &SourceRecord,
        notes: &mut Notes,
    ) -> Result<(), ObservationError> {
        let lines = usize::try_from(record.num_lines)
            .map_err(|_| request_error("SOURCE NUM_LINES overflows usize"))?;
        let length = |count: usize, column: &str| {
            if count == lines {
                Ok(())
            } else {
                Err(request_error(format!(
                    "a SOURCE record of {lines} lines states {count} in {column}"
                )))
            }
        };
        if let Some(transitions) = &record.transitions {
            length(transitions.len(), "TRANSITION")?;
            let names: Vec<&str> = transitions.iter().map(String::as_str).collect();
            row.push(RecordField::new(
                "TRANSITION",
                string_array(&names, vec![lines]),
            ));
        }
        if let Some(frequencies) = &record.rest_frequencies {
            length(frequencies.len(), "REST_FREQUENCY")?;
            let hz: Vec<f64> = frequencies
                .iter()
                .map(|frequency| require_finite(frequency.hz(), "SOURCE REST_FREQUENCY"))
                .collect::<Result<_, _>>()?;
            row.push(RecordField::new(
                "REST_FREQUENCY",
                f64_array(&hz, vec![lines]),
            ));
        }
        if let Some(velocities) = &record.systemic_velocities {
            length(velocities.len(), "SYSVEL")?;
            let values: Vec<f64> = velocities
                .iter()
                .map(|velocity| require_finite(velocity.value_m_s, "SOURCE SYSVEL"))
                .collect::<Result<_, _>>()?;
            row.push(RecordField::new("SYSVEL", f64_array(&values, vec![lines])));
        }
        if self.positions {
            let position = record
                .position
                .as_ref()
                .map(|position| {
                    let xyz = position.as_itrf();
                    if !xyz.iter().all(|v| v.is_finite()) {
                        return Err(request_error("SOURCE POSITION is not finite"));
                    }
                    Ok(xyz)
                })
                .transpose()?;
            let position = notes.or(position, "SOURCE POSITION", || [0.0; 3]);
            row.push(RecordField::new("POSITION", f64_array(&position, vec![3])));
        }
        if self.pulsars {
            let pulsar = notes.or(record.pulsar_id, "SOURCE PULSAR_ID", || -1);
            row.push(RecordField::new("PULSAR_ID", i(pulsar)));
        }
        Ok(())
    }

    /// Write the measure and unit descriptions of the columns written.
    fn describe(&self, table: &mut Table) -> Result<(), ObservationError> {
        TableMeasDesc::new_fixed("DIRECTION", MeasureType::Direction, self.direction.as_str())
            .write(table)
            .map_err(storage)?;
        if let Some(frame) = &self.rest {
            TableMeasDesc::new_fixed("REST_FREQUENCY", MeasureType::Frequency, frame)
                .write(table)
                .map_err(storage)?;
            TableQuantumDesc::with_unit("REST_FREQUENCY", "Hz")
                .write(table)
                .map_err(storage)?;
        }
        if let Some(frame) = &self.velocities {
            if let Some(frame) = frame {
                TableMeasDesc::new_fixed("SYSVEL", MeasureType::RadialVelocity, frame)
                    .write(table)
                    .map_err(storage)?;
            }
            TableQuantumDesc::with_unit("SYSVEL", "m/s")
                .write(table)
                .map_err(storage)?;
        }
        if self.positions {
            TableMeasDesc::new_fixed("POSITION", MeasureType::Position, "ITRF")
                .write(table)
                .map_err(storage)?;
            TableQuantumDesc::with_unit("POSITION", "m")
                .write(table)
                .map_err(storage)?;
        }
        Ok(())
    }
}

/// The one value of `frames`, `None` when there is none; several are
/// refused as `what`.
fn one_frame<T: PartialEq>(
    frames: impl Iterator<Item = T>,
    what: &'static str,
) -> Result<Option<T>, ObservationError> {
    let mut one = None;
    for frame in frames {
        match &one {
            None => one = Some(frame),
            Some(known) if *known == frame => {}
            Some(_) => return Err(ObservationError::Unsupported { what }),
        }
    }
    Ok(one)
}

/// One `SOURCE` row per source the fields name and per window written, at
/// the first such field's direction: what a catalogue without sources says
/// of them.
fn from_fields(
    ms: &mut MeasurementSet,
    named: &NamedSources,
    window_rows: &[Option<i32>],
    time_range: [f64; 2],
    notes: &mut Notes,
) -> Result<(), ObservationError> {
    if named.0.is_empty() {
        return Ok(());
    }
    let (interval, time) = safe_span_and_midpoint(time_range)?;
    notes.defaulted("SOURCE (rows written from the fields' source names)");
    let table = subtable_mut(ms, SubtableId::Source).map_err(storage)?;
    for (id, (name, direction)) in named.0.iter().enumerate() {
        let source_id = i32::try_from(id).map_err(|_| request_error("SOURCE_ID overflows i32"))?;
        let direction = require_finite_pair(*direction, "SOURCE DIRECTION")?;
        for &window in window_rows.iter().flatten() {
            if window < 0 {
                return Err(request_error("SOURCE spectral window row is negative"));
            }
            let row = row_from_defs(
                schema::source::REQUIRED_COLUMNS,
                &[
                    ("CALIBRATION_GROUP", i(-1)),
                    ("CODE", s("")),
                    ("DIRECTION", f64_array(&direction, vec![2])),
                    ("INTERVAL", f(interval)),
                    ("NAME", s(name)),
                    ("NUM_LINES", i(0)),
                    ("PROPER_MOTION", f64_array(&[0.0, 0.0], vec![2])),
                    ("SOURCE_ID", i(source_id)),
                    ("SPECTRAL_WINDOW_ID", i(window)),
                    ("TIME", f(time)),
                ],
            );
            table.add_row(row).map_err(storage)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::radial_velocity::RadialVelocityRef;
    use casa_observation::{FieldEntry, FieldEphemeris};

    use super::{SECONDS_PER_DAY, source_direction};

    /// A moving field's source is the body it follows at the field's time
    /// (clamped to the samples), not its offset; a fixed field's is its
    /// phase centre.
    #[test]
    fn a_moving_fields_source_is_its_body_at_the_fields_time() {
        let times = vec![60_000.0, 60_000.01, 60_000.02];
        let directions = vec![[1.0, 0.2], [1.01, 0.21], [1.02, 0.22]];
        let ephemeris = FieldEphemeris::new(
            "comet",
            times.clone(),
            directions.clone(),
            DirectionRef::J2000,
            vec![3.8e8; 3],
            (vec![10.0; 3], RadialVelocityRef::GEO),
        )
        .expect("an ephemeris");
        let offset = MDirection::from_angles(1.0e-5, -5.0e-6, DirectionRef::J2000);
        let field = FieldEntry {
            name: "comet".to_string(),
            phase_centre: offset.clone(),
            reference_epoch: None,
            source_name: Some("comet".to_string()),
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: Some(Arc::new(ephemeris)),
        };
        let close = |found: [f64; 2], expected: [f64; 2]| {
            assert!(
                (found[0] - expected[0]).abs() < 1.0e-12
                    && (found[1] - expected[1]).abs() < 1.0e-12,
                "{found:?} is not {expected:?}"
            );
        };
        close(
            source_direction(&field, times[1] * SECONDS_PER_DAY).expect("a direction"),
            directions[1],
        );
        close(
            source_direction(&field, (times[2] + 1.0) * SECONDS_PER_DAY).expect("clamped"),
            directions[2],
        );
        let fixed = FieldEntry {
            ephemeris: None,
            ..field
        };
        let (longitude, latitude) = offset.as_angles();
        close(
            source_direction(&fixed, 0.0).expect("a direction"),
            [longitude, latitude],
        );

        // Non-finite field_time and non-J2000 fixed fields must be rejected.
        assert!(source_direction(&fixed, f64::NAN).is_err());
        let icrs_fixed = FieldEntry {
            phase_centre: MDirection::from_angles(1.0, 0.2, DirectionRef::ICRS),
            ..fixed
        };
        assert!(source_direction(&icrs_fixed, 0.0).is_err());
    }

    #[test]
    fn dropped_window_records_do_not_poison_frames_or_optional_columns() {
        use casa_core::measures::position::MPosition;
        use casa_observation::{Catalogue, SourceEntry, SourceRecord, SourceWindow, WindowId};

        use super::super::msv2_tables::Notes;
        use super::{NamedSources, write};
        use crate::{MeasurementSet, MeasurementSetBuilder, SubtableId};

        let mut ms = MeasurementSet::create_memory(
            MeasurementSetBuilder::new().with_optional_subtable(SubtableId::Source),
        )
        .expect("ms");
        let kept = SourceRecord {
            window: SourceWindow::Window(WindowId(0)),
            time: None,
            interval_s: Some(10.0),
            calibration_group: Some(0),
            code: Some("CAL".to_string()),
            direction: Some(MDirection::from_angles(0.5, -0.25, DirectionRef::J2000)),
            proper_motion_rad_s: Some([0.0, 0.0]),
            num_lines: 0,
            transitions: None,
            rest_frequencies: None,
            systemic_velocities: None,
            position: None,
            pulsar_id: None,
            model: None,
        };
        let dropped = SourceRecord {
            window: SourceWindow::Window(WindowId(1)),
            direction: Some(MDirection::from_angles(0.5, -0.25, DirectionRef::ICRS)),
            position: Some(MPosition::new_itrf(1.0, 2.0, 3.0)),
            pulsar_id: Some(7),
            ..kept.clone()
        };
        let catalogue = Catalogue {
            sources: vec![SourceEntry {
                name: "src0".to_string(),
                records: vec![kept, dropped],
            }],
            ..Catalogue::default()
        };
        let mut notes = Notes::default();
        write(
            &mut ms,
            &catalogue,
            (&NamedSources(Vec::new()), &[Some(0), None]),
            [100.0, 110.0],
            &mut notes,
        )
        .expect("dropped ICRS/POSITION record must not fail or add columns");
        let src = ms.subtable(SubtableId::Source).expect("SOURCE");
        assert_eq!(src.row_count(), 1);
        let schema = src.schema().expect("schema");
        assert!(!schema.contains_column("POSITION"));
        assert!(!schema.contains_column("PULSAR_ID"));
        assert!(!schema.contains_column("SOURCE_MODEL"));
    }

    #[test]
    fn write_rejects_non_finite_source_values_and_overflowing_time_range() {
        use casa_observation::{Catalogue, SourceEntry, SourceRecord, SourceWindow};

        use super::super::msv2_tables::Notes;
        use super::{NamedSources, write};
        use crate::{MeasurementSet, MeasurementSetBuilder, SubtableId};

        let make_ms = || {
            MeasurementSet::create_memory(
                MeasurementSetBuilder::new().with_optional_subtable(SubtableId::Source),
            )
            .expect("ms")
        };
        let bad_record = SourceRecord {
            window: SourceWindow::All,
            time: None,
            interval_s: Some(f64::NAN),
            calibration_group: None,
            code: None,
            direction: None,
            proper_motion_rad_s: None,
            num_lines: 0,
            transitions: None,
            rest_frequencies: None,
            systemic_velocities: None,
            position: None,
            pulsar_id: None,
            model: None,
        };
        let catalogue = Catalogue {
            sources: vec![SourceEntry {
                name: "bad".to_string(),
                records: vec![bad_record],
            }],
            ..Catalogue::default()
        };
        let mut notes = Notes::default();
        assert!(
            write(
                &mut make_ms(),
                &catalogue,
                (&NamedSources(Vec::new()), &[Some(0)]),
                [0.0, 10.0],
                &mut notes,
            )
            .is_err()
        );
        // Overflowing time_range in from_fields must error rather than write Inf.
        assert!(
            write(
                &mut make_ms(),
                &Catalogue::default(),
                (
                    &NamedSources(vec![("s".to_string(), [0.0, 0.0])]),
                    &[Some(0)]
                ),
                [-f64::MAX, f64::MAX],
                &mut notes,
            )
            .is_err()
        );
    }
}
