// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `FIELD`, `OBSERVATION`, `SPECTRAL_WINDOW`, `STATE` and `PROCESSOR`
//! rows of an MSv2 a plan creates, each from its catalogue entry. A member
//! the catalogue leaves unstated is written as MSv2's default and noted
//! ([`Notes`]); a value an MSv2 cannot hold as stated (a time in another
//! scale than UTC, a field direction in another frame than J2000) is
//! refused.

use casa_core::ArrayValue;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame};
use casa_measures::table_measures::{MeasureType, TableMeasDesc, default_frequency_ref_map};
use casa_observation::{Catalogue, FieldEntry, ObservationError, PartitionEntry};
use casa_tables::ColumnSchema;

use super::msv2_sources::{self, NamedSources};
use super::msv2_tables::Notes;
use super::{HistoryRow, Loss};
use crate::MeasurementSet;
use crate::observation_io::msv2::catalogue::schedule_lines;
use crate::observation_io::update::{request_error, storage};
use crate::schema::{self, SubtableId, optional_columns};
use crate::subtable_rows::{b, f, f64_array, i, row_from_defs, s, string_array, subtable_mut};

/// Seconds per day, for MSv2 times (MJD seconds).
const SECONDS_PER_DAY: f64 = 86_400.0;

fn require_finite(value: f64, what: &str) -> Result<f64, ObservationError> {
    if !value.is_finite() {
        return Err(request_error(format!("{what} is not finite")));
    }
    Ok(value)
}

/// `epoch` as an MSv2 subtable time: MJD seconds in UTC, the scale the
/// columns this writer writes declare.
pub(super) fn utc_seconds(epoch: &MEpoch) -> Result<f64, ObservationError> {
    if epoch.refer() != EpochRef::UTC {
        return Err(ObservationError::Unsupported {
            what: "writing MSv2 subtable times in another scale than UTC",
        });
    }
    let mut offset = epoch.offset();
    while let Some(origin) = offset {
        if origin.refer() != EpochRef::UTC {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 subtable times in another scale than UTC",
            });
        }
        offset = origin.offset();
    }
    let value = if epoch.offset().is_some() || epoch.is_razing() {
        epoch
            .convert_to(EpochRef::UTC, &MeasFrame::new())
            .map_err(|error| request_error(format!("MSv2 subtable epoch cannot convert: {error}")))?
            .value()
    } else {
        epoch.value()
    };
    require_finite(
        (value.day() + value.frac()) * SECONDS_PER_DAY,
        "MSv2 subtable time",
    )
}

/// `direction`'s angles, which an MSv2 field holds in J2000 only.
fn j2000(direction: &MDirection) -> Result<[f64; 2], ObservationError> {
    if direction.refer() != DirectionRef::J2000 {
        return Err(ObservationError::Unsupported {
            what: "writing MSv2 field directions in another frame than J2000",
        });
    }
    let (longitude, latitude) = direction.as_angles();
    Ok([
        require_finite(longitude, "FIELD direction longitude")?,
        require_finite(latitude, "FIELD direction latitude")?,
    ])
}

/// The `TIME` of `field`, catalogue field `index`, and whether the field
/// states it: its epoch, or else `time`, the data's first, but for a field
/// that follows an ephemeris its own first time in `first` (by field): an
/// image without a phase centre is centred on its body at that time (#987).
///
/// # Errors
///
/// An epoch in another scale than UTC, or a non-finite time.
pub(super) fn field_time(
    field: &FieldEntry,
    index: usize,
    (time, first): (f64, &[Option<f64>]),
) -> Result<(f64, bool), ObservationError> {
    if let Some(epoch) = &field.reference_epoch {
        return Ok((utc_seconds(epoch)?, true));
    }
    let own = field
        .ephemeris
        .as_ref()
        .and_then(|_| first.get(index).copied().flatten());
    Ok((require_finite(own.unwrap_or(time), "FIELD TIME")?, false))
}

/// One `FIELD` row per catalogue field, its source named by `SOURCE_ID`
/// as [`msv2_sources`] writes them (`named`), its `TIME` as [`field_time`]
/// gives it from `times` (the data's first, and each field's first).
pub(super) fn fields(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    (named, times): (&NamedSources, (f64, &[Option<f64>])),
    notes: &mut Notes,
) -> Result<(), ObservationError> {
    let table = subtable_mut(ms, SubtableId::Field).map_err(storage)?;
    for (index, field) in catalogue.fields.iter().enumerate() {
        let phase = &field.phase_centre;
        let delay = notes.or(field.delay_centre.as_ref(), "FIELD DELAY_DIR", || phase);
        let reference = notes.or(
            field.reference_centre.as_ref(),
            "FIELD REFERENCE_DIR",
            || phase,
        );
        let direction = |centre| j2000(centre).map(|angles| f64_array(&angles, vec![2, 1]));
        let (seconds, stated) = field_time(field, index, times)?;
        let row = row_from_defs(
            schema::field::REQUIRED_COLUMNS,
            &[
                ("NAME", s(&field.name)),
                (
                    "CODE",
                    s(notes.or(field.code.as_deref(), "FIELD CODE", || "")),
                ),
                ("NUM_POLY", i(0)),
                ("DELAY_DIR", direction(delay)?),
                ("PHASE_DIR", direction(phase)?),
                ("REFERENCE_DIR", direction(reference)?),
                (
                    "SOURCE_ID",
                    i(msv2_sources::field_source(catalogue, field, named)),
                ),
                (
                    "TIME",
                    f(notes.or(stated.then_some(seconds), "FIELD TIME", || seconds)),
                ),
                (
                    "FLAG_ROW",
                    b(notes.or(field.flagged, "FIELD FLAG_ROW", || false)),
                ),
            ],
        );
        table.add_row(row).map_err(storage)?;
    }
    Ok(())
}

/// One `OBSERVATION` row per session; a session that states no extent
/// spans the times its partitions span (`ranges`, by session), edge to
/// edge.
pub(super) fn observations(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    ranges: &[[f64; 2]],
    notes: &mut Notes,
) -> Result<(), ObservationError> {
    if ranges.len() != catalogue.observations.len() {
        return Err(request_error(format!(
            "OBSERVATION time range count ({}) does not match catalogue observations ({})",
            ranges.len(),
            catalogue.observations.len()
        )));
    }
    let table = subtable_mut(ms, SubtableId::Observation).map_err(storage)?;
    for (observation, span) in catalogue.observations.iter().zip(ranges) {
        // The archive identifiers as importasdm writes them, which is how
        // the MSv2 adapter and XRADIO's converter read them back.
        let schedule = schedule_lines(
            observation.scheduling_block.as_deref(),
            observation.execution_block.as_deref(),
        );
        let schedule: Vec<&str> = schedule.iter().map(String::as_str).collect();
        let time_range = observation
            .time_range
            .as_ref()
            .map(|[start, end]| Ok::<_, ObservationError>([utc_seconds(start)?, utc_seconds(end)?]))
            .transpose()?;
        let time_range = notes.or(time_range, "OBSERVATION TIME_RANGE", || *span);
        require_finite(time_range[0], "OBSERVATION TIME_RANGE start")?;
        require_finite(time_range[1], "OBSERVATION TIME_RANGE end")?;
        let release = observation
            .release_date
            .as_ref()
            .map(utc_seconds)
            .transpose()?;
        let row = row_from_defs(
            schema::observation::REQUIRED_COLUMNS,
            &[
                (
                    "FLAG_ROW",
                    b(notes.or(observation.flagged, "OBSERVATION FLAG_ROW", || false)),
                ),
                ("LOG", string_array(&[], vec![0])),
                ("OBSERVER", s(&observation.observers.join(", "))),
                ("PROJECT", s(&observation.project)),
                (
                    "RELEASE_DATE",
                    f(notes.or(release, "OBSERVATION RELEASE_DATE", || 0.0)),
                ),
                ("SCHEDULE", string_array(&schedule, vec![schedule.len()])),
                ("SCHEDULE_TYPE", s("")),
                ("TELESCOPE_NAME", s(&observation.telescope)),
                ("TIME_RANGE", f64_array(&time_range, vec![2])),
            ],
        );
        table.add_row(row).map_err(storage)?;
    }
    Ok(())
}

fn canonical_f64_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else {
        value.to_bits()
    }
}

fn same_f64_slice(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(&x, &y)| canonical_f64_bits(x) == canonical_f64_bits(y))
}

/// Whether two partitions of one window hold its channels alike: the same
/// frame, frequencies and widths, canonicalizing `-0.0` to `+0.0`.
fn same_channels(a: &PartitionEntry, b: &PartitionEntry) -> bool {
    a.frequency_frame == b.frequency_frame
        && same_f64_slice(&a.frequencies_hz, &b.frequencies_hz)
        && same_f64_slice(&a.channel_widths_hz, &b.channel_widths_hz)
}

fn validate_partition_channels(
    entry: &PartitionEntry,
    window_name: &str,
) -> Result<(), ObservationError> {
    if entry.frequencies_hz.is_empty() {
        return Err(ObservationError::Unsupported {
            what: "writing an MSv2 spectral window without channels",
        });
    }
    if entry.channel_widths_hz.len() != entry.frequencies_hz.len() {
        return Err(request_error(format!(
            "SPECTRAL_WINDOW CHAN_WIDTH of window {window_name} holds {} values for {} channels",
            entry.channel_widths_hz.len(),
            entry.frequencies_hz.len()
        )));
    }
    if !entry.frequencies_hz.iter().all(|value| value.is_finite()) {
        return Err(request_error(format!(
            "SPECTRAL_WINDOW CHAN_FREQ of window {window_name} is not finite"
        )));
    }
    if !entry
        .channel_widths_hz
        .iter()
        .all(|value| value.is_finite())
    {
        return Err(request_error(format!(
            "SPECTRAL_WINDOW CHAN_WIDTH of window {window_name} is not finite"
        )));
    }
    Ok(())
}

/// One `SPECTRAL_WINDOW` row per catalogue window a partition uses, with
/// the channels its partitions hold, and the row of each window: `None`
/// for a window no partition uses, which has no channels to write and is a
/// loss.
pub(super) fn spectral_windows(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    notes: &mut Notes,
) -> Result<Vec<Option<i32>>, ObservationError> {
    let table = subtable_mut(ms, SubtableId::SpectralWindow).map_err(storage)?;
    let mut rows = Vec::with_capacity(catalogue.windows.len());
    let mut unused = 0;
    for (index, window) in catalogue.windows.iter().enumerate() {
        let mut partitions = catalogue
            .partitions
            .iter()
            .filter(|entry| entry.window.0 as usize == index);
        let Some(first) = partitions.next() else {
            unused += 1;
            rows.push(None);
            continue;
        };
        validate_partition_channels(first, &window.name)?;
        for entry in partitions {
            validate_partition_channels(entry, &window.name)?;
            if !same_channels(entry, first) {
                return Err(ObservationError::Unsupported {
                    what: "writing one MSv2 spectral window for partitions with different channels",
                });
            }
        }
        let channels = first.frequencies_hz.len();
        let num_chan = i32::try_from(channels)
            .map_err(|_| request_error("SPECTRAL_WINDOW NUM_CHAN overflows i32"))?;
        let widths = &first.channel_widths_hz;
        let magnitudes: Vec<f64> = widths.iter().map(|width| width.abs()).collect();
        let reference = match &window.reference_frequency {
            Some(frequency) if frequency.refer() == first.frequency_frame => Some(require_finite(
                frequency.hz(),
                "SPECTRAL_WINDOW REF_FREQUENCY",
            )?),
            Some(_) => {
                return Err(ObservationError::Unsupported {
                    what: "writing an MSv2 reference frequency in another frame than its channels",
                });
            }
            None => None,
        };
        let mut per_channel = |values: &Option<Vec<f64>>, column: &str| match values {
            Some(values) if values.len() == channels => {
                if !values.iter().all(|value| value.is_finite()) {
                    return Err(request_error(format!(
                        "{column} of window {} is not finite",
                        window.name
                    )));
                }
                Ok(values.clone())
            }
            Some(_) => Err(request_error(format!(
                "{column} of window {} holds other than its {channels} channels",
                window.name
            ))),
            None => Ok(notes.or(None, column, || magnitudes.clone())),
        };
        let effective = per_channel(
            &window.effective_bandwidths_hz,
            "SPECTRAL_WINDOW EFFECTIVE_BW",
        )?;
        let resolution = per_channel(&window.resolutions_hz, "SPECTRAL_WINDOW RESOLUTION")?;
        let total_bandwidth = require_finite(
            notes.or(
                window.total_bandwidth_hz,
                "SPECTRAL_WINDOW TOTAL_BANDWIDTH",
                || magnitudes.iter().sum(),
            ),
            "SPECTRAL_WINDOW TOTAL_BANDWIDTH",
        )?;
        let row = row_from_defs(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                ("NUM_CHAN", i(num_chan)),
                ("NAME", s(&window.name)),
                (
                    "REF_FREQUENCY",
                    f(notes.or(reference, "SPECTRAL_WINDOW REF_FREQUENCY", || {
                        first.frequencies_hz[0]
                    })),
                ),
                ("TOTAL_BANDWIDTH", f(total_bandwidth)),
                (
                    "CHAN_FREQ",
                    f64_array(&first.frequencies_hz, vec![channels]),
                ),
                ("CHAN_WIDTH", f64_array(widths, vec![channels])),
                ("EFFECTIVE_BW", ArrayValue::from_f64_vec(effective).into()),
                ("RESOLUTION", ArrayValue::from_f64_vec(resolution).into()),
                ("MEAS_FREQ_REF", i(first.frequency_frame.casacore_code())),
                (
                    "NET_SIDEBAND",
                    i(
                        notes.or(window.net_sideband, "SPECTRAL_WINDOW NET_SIDEBAND", || {
                            if widths[0] >= 0.0 { 1 } else { -1 }
                        }),
                    ),
                ),
                (
                    "FREQ_GROUP",
                    i(notes.or(window.frequency_group, "SPECTRAL_WINDOW FREQ_GROUP", || 0)),
                ),
                (
                    "FREQ_GROUP_NAME",
                    s(notes.or(
                        window.frequency_group_name.as_deref(),
                        "SPECTRAL_WINDOW FREQ_GROUP_NAME",
                        || "",
                    )),
                ),
                (
                    "IF_CONV_CHAIN",
                    i(notes.or(window.if_chain, "SPECTRAL_WINDOW IF_CONV_CHAIN", || 0)),
                ),
                (
                    "FLAG_ROW",
                    b(notes.or(window.flagged, "SPECTRAL_WINDOW FLAG_ROW", || false)),
                ),
            ],
        );
        table.add_row(row).map_err(storage)?;
        let row_id = i32::try_from(table.row_count() - 1)
            .map_err(|_| request_error("SPECTRAL_WINDOW row index overflows i32"))?;
        rows.push(Some(row_id));
    }
    if unused > 0 {
        notes.lost(Loss::Table(format!(
            "SPECTRAL_WINDOW rows no partition uses ({unused})"
        )));
    }
    for column in ["CHAN_FREQ", "REF_FREQUENCY"] {
        let (types, codes) = default_frequency_ref_map();
        TableMeasDesc::new_variable_int(
            column,
            MeasureType::Frequency,
            "MEAS_FREQ_REF",
            types,
            codes,
        )
        .and_then(|description| description.write(table))
        .map_err(storage)?;
    }
    Ok(rows)
}

/// What the `STATE` rows written say of each partition, in catalogue
/// order: the `OBS_MODE` the MSv2 reader keys its rows by, and the
/// `STATE_ID` of its state of intents, if it needs one.
pub(super) struct States {
    pub(super) modes: Vec<String>,
    pub(super) intent_states: Vec<Option<i32>>,
}

/// One `STATE` row per catalogue state, then one per `OBS_MODE` of the
/// partitions some of whose rows state intents but no state (an MSv4's),
/// as `intents` says of each, their other columns MSv2's defaults. The
/// rows that do state a state are written with it ([`super::msv2_rows`]).
pub(super) fn states(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    intents: &[bool],
    notes: &mut Notes,
) -> Result<States, ObservationError> {
    if intents.len() != catalogue.partitions.len() {
        return Err(request_error(format!(
            "STATE intent flags count ({}) does not match catalogue partitions ({})",
            intents.len(),
            catalogue.partitions.len()
        )));
    }
    let table = subtable_mut(ms, SubtableId::State).map_err(storage)?;
    for state in &catalogue.states {
        let row = row_from_defs(
            schema::state::REQUIRED_COLUMNS,
            &[
                ("OBS_MODE", s(&state.obs_mode)),
                ("CAL", f(notes.or(state.cal_k, "STATE CAL", || 0.0))),
                ("LOAD", f(notes.or(state.load_k, "STATE LOAD", || 0.0))),
                ("SIG", b(notes.or(state.signal, "STATE SIG", || true))),
                ("REF", b(notes.or(state.reference, "STATE REF", || false))),
                (
                    "SUB_SCAN",
                    i(notes.or(state.sub_scan, "STATE SUB_SCAN", || 0)),
                ),
                (
                    "FLAG_ROW",
                    b(notes.or(state.flagged, "STATE FLAG_ROW", || false)),
                ),
            ],
        );
        table.add_row(row).map_err(storage)?;
    }
    let mut stated: Vec<String> = Vec::new();
    let mut states = States {
        modes: Vec::with_capacity(catalogue.partitions.len()),
        intent_states: Vec::with_capacity(catalogue.partitions.len()),
    };
    for (entry, needs) in catalogue.partitions.iter().zip(intents) {
        let mode = match entry.states.first() {
            Some(first) => catalogue
                .states
                .get(first.0 as usize)
                .ok_or_else(|| request_error("a partition names a state the catalogue lacks"))?
                .obs_mode
                .clone(),
            None => entry.intents.join(","),
        };
        let intent_state = if *needs {
            let index = match stated.iter().position(|known| *known == mode) {
                Some(index) => index,
                None => {
                    let row = row_from_defs(
                        schema::state::REQUIRED_COLUMNS,
                        &[
                            ("OBS_MODE", s(&mode)),
                            ("SIG", b(true)),
                            ("REF", b(false)),
                            ("FLAG_ROW", b(false)),
                        ],
                    );
                    table.add_row(row).map_err(storage)?;
                    notes.defaulted("STATE CAL, LOAD, SIG, REF, SUB_SCAN and FLAG_ROW");
                    stated.push(mode.clone());
                    stated.len() - 1
                }
            };
            let state_id = catalogue
                .states
                .len()
                .checked_add(index)
                .and_then(|id| i32::try_from(id).ok())
                .ok_or_else(|| request_error("STATE row index overflows i32"))?;
            Some(state_id)
        } else {
            None
        };
        states.modes.push(mode);
        states.intent_states.push(intent_state);
    }
    Ok(states)
}

/// Which of `catalogue`'s partitions state intents but no state: of one
/// input, the partitions that need a state of intents.
#[cfg(feature = "msv4")]
pub(super) fn intent_partitions(catalogue: &Catalogue) -> Vec<bool> {
    catalogue
        .partitions
        .iter()
        .map(|entry| entry.states.is_empty() && !entry.intents.is_empty())
        .collect()
}

/// One `PROCESSOR` row per catalogue processor, `PASS_ID` among them when
/// some processor states one. Rows name theirs, -1 for none
/// ([`super::msv2_rows`]).
pub(super) fn processors(
    ms: &mut MeasurementSet,
    catalogue: &Catalogue,
    notes: &mut Notes,
) -> Result<(), ObservationError> {
    let table = subtable_mut(ms, SubtableId::Processor).map_err(storage)?;
    let passes = catalogue
        .processors
        .iter()
        .any(|processor| processor.pass_id.is_some());
    if passes {
        let definition = optional_columns(SubtableId::Processor)
            .iter()
            .find(|definition| definition.name == "PASS_ID")
            .expect("PROCESSOR's PASS_ID");
        table
            .add_column(
                ColumnSchema::scalar(definition.name, definition.data_type),
                None,
            )
            .map_err(storage)?;
    }
    for processor in &catalogue.processors {
        let row = [
            (
                "TYPE",
                s(notes.or(processor.kind.as_deref(), "PROCESSOR TYPE", || "")),
            ),
            (
                "SUB_TYPE",
                s(notes.or(processor.sub_type.as_deref(), "PROCESSOR SUB_TYPE", || "")),
            ),
            (
                "TYPE_ID",
                i(notes.or(processor.type_id, "PROCESSOR TYPE_ID", || -1)),
            ),
            (
                "MODE_ID",
                i(notes.or(processor.mode_id, "PROCESSOR MODE_ID", || -1)),
            ),
            (
                "FLAG_ROW",
                b(notes.or(processor.flagged, "PROCESSOR FLAG_ROW", || false)),
            ),
        ];
        let mut record = row_from_defs(schema::processor::REQUIRED_COLUMNS, &row);
        if passes {
            let pass = notes.or(processor.pass_id, "PROCESSOR PASS_ID", || -1);
            record.push(casa_core::RecordField::new("PASS_ID", i(pass)));
        }
        table.add_row(record).map_err(storage)?;
    }
    Ok(())
}

/// The `HISTORY` rows of `history`, in order.
pub(super) fn history(
    ms: &mut MeasurementSet,
    history: &[HistoryRow],
) -> Result<(), ObservationError> {
    let table = subtable_mut(ms, SubtableId::History).map_err(storage)?;
    for entry in history {
        require_finite(entry.time_s, "HISTORY TIME")?;
        let parameters: Vec<&str> = entry.parameters.iter().map(String::as_str).collect();
        let command: Vec<&str> = entry.command.iter().map(String::as_str).collect();
        let row = row_from_defs(
            schema::history::REQUIRED_COLUMNS,
            &[
                ("APPLICATION", s(&entry.application)),
                (
                    "APP_PARAMS",
                    string_array(&parameters, vec![parameters.len()]),
                ),
                ("CLI_COMMAND", string_array(&command, vec![command.len()])),
                ("MESSAGE", s(&entry.message)),
                ("OBJECT_ID", i(0)),
                ("OBSERVATION_ID", i(entry.observation)),
                ("ORIGIN", s(&entry.origin)),
                ("PRIORITY", s(&entry.priority)),
                ("TIME", f(entry.time_s)),
            ],
        );
        table.add_row(row).map_err(storage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use casa_core::Correlation;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};
    use casa_core::measures::{EpochRef, MEpoch, MjdHighPrec};
    use casa_observation::{
        Catalogue, FieldEntry, ObservationEntry, ObservationError, ObservationId, PartitionEntry,
        WindowEntry, WindowId,
    };

    use super::{
        SECONDS_PER_DAY, field_time, history, j2000, observations, same_channels, spectral_windows,
        states, utc_seconds,
    };
    use crate::MeasurementSet;
    use crate::builder::MeasurementSetBuilder;
    use crate::observation_io::creation::HistoryRow;
    use crate::observation_io::creation::msv2_tables::Notes;

    fn empty_ms() -> MeasurementSet {
        let dir = tempfile::tempdir().unwrap();
        MeasurementSet::create_staged(dir.path(), MeasurementSetBuilder::new()).unwrap()
    }

    fn partition(freqs: Vec<f64>, widths: Vec<f64>) -> PartitionEntry {
        PartitionEntry {
            spectral_window: "spw0".to_string(),
            window: WindowId(0),
            frequencies_hz: freqs,
            frequency_frame: FrequencyRef::TOPO,
            channel_widths_hz: widths,
            correlations: vec![Correlation::XX],
            intents: Vec::new(),
            observation: ObservationId(0),
            feeds: None,
            fields: Vec::new(),
            scans: Vec::new(),
            baselines: Vec::new(),
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            states: Vec::new(),
            processor: None,
        }
    }

    #[test]
    fn utc_seconds_resolves_offsets_and_razing_and_rejects_bad_inputs() {
        let plain = MEpoch::from_mjd(59_000.5, EpochRef::UTC);
        assert_eq!(utc_seconds(&plain).unwrap(), 59_000.5 * SECONDS_PER_DAY);

        // Chained UTC offset must be resolved, not dropped.
        let origin = MEpoch::from_mjd(59_000.5, EpochRef::UTC);
        let offset_epoch = MEpoch::from_mjd(0.25, EpochRef::UTC).with_offset(origin);
        assert_eq!(
            utc_seconds(&offset_epoch).unwrap(),
            59_000.75 * SECONDS_PER_DAY
        );

        // Razing UTC epoch discards fractional day.
        let razed = MEpoch::from_mjd(59_000.75, EpochRef::UTC).with_razing(true);
        assert_eq!(utc_seconds(&razed).unwrap(), 59_000.0 * SECONDS_PER_DAY);

        // Non-UTC offset is refused as Unsupported.
        let tai_origin = MEpoch::from_mjd(59_000.0, EpochRef::TAI);
        let bad_offset = MEpoch::from_mjd(0.25, EpochRef::UTC).with_offset(tai_origin);
        assert!(matches!(
            utc_seconds(&bad_offset),
            Err(ObservationError::Unsupported { .. })
        ));

        // Non-finite epochs are rejected.
        let nan_epoch = MEpoch::from_mjd(f64::NAN, EpochRef::UTC);
        assert!(matches!(
            utc_seconds(&nan_epoch),
            Err(ObservationError::InvalidRequest { .. })
        ));
        let inf_epoch = MEpoch::from_mjd(f64::INFINITY, EpochRef::UTC);
        assert!(matches!(
            utc_seconds(&inf_epoch),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn j2000_field_time_and_history_reject_non_finite_values() {
        let nan_dir = MDirection::from_angles(f64::NAN, 0.0, DirectionRef::J2000);
        assert!(matches!(
            j2000(&nan_dir),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let field = FieldEntry {
            name: "f0".to_string(),
            phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
            reference_epoch: None,
            source_name: None,
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: None,
        };
        assert!(matches!(
            field_time(&field, 0, (f64::NAN, &[])),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let mut ms = empty_ms();
        let bad_history = [HistoryRow {
            time_s: f64::INFINITY,
            observation: 0,
            message: "m".to_string(),
            priority: "INFO".to_string(),
            origin: "o".to_string(),
            application: "a".to_string(),
            command: Vec::new(),
            parameters: Vec::new(),
        }];
        assert!(matches!(
            history(&mut ms, &bad_history),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn observations_and_states_reject_slice_length_mismatch() {
        let mut ms = empty_ms();
        let mut catalogue = Catalogue::default();
        catalogue.observations.push(ObservationEntry::default());
        catalogue.observations.push(ObservationEntry::default());
        let mut notes = Notes::default();
        assert!(matches!(
            observations(&mut ms, &catalogue, &[[0.0, 1.0]], &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));

        catalogue
            .partitions
            .push(partition(vec![1.0e9], vec![1.0e6]));
        assert!(matches!(
            states(&mut ms, &catalogue, &[], &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn spectral_windows_validates_channels_and_canonicalizes_negative_zero() {
        let mut notes = Notes::default();
        let window = WindowEntry {
            name: "spw0".to_string(),
            ..WindowEntry::default()
        };

        // Empty frequencies refused without panicking.
        let mut ms = empty_ms();
        let mut cat = Catalogue::default();
        cat.windows.push(window.clone());
        cat.partitions.push(partition(vec![], vec![]));
        assert!(matches!(
            spectral_windows(&mut ms, &cat, &mut notes),
            Err(ObservationError::Unsupported { .. })
        ));

        // Mismatched CHAN_WIDTH length refused without panicking.
        let mut ms = empty_ms();
        cat.partitions[0] = partition(vec![1.0e9, 2.0e9], vec![1.0e6]);
        assert!(matches!(
            spectral_windows(&mut ms, &cat, &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));

        // Non-finite CHAN_FREQ, CHAN_WIDTH, and REF_FREQUENCY are rejected.
        let mut ms = empty_ms();
        cat.partitions[0] = partition(vec![f64::NAN], vec![1.0e6]);
        assert!(matches!(
            spectral_windows(&mut ms, &cat, &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let mut ms = empty_ms();
        cat.partitions[0] = partition(vec![1.0e9], vec![f64::INFINITY]);
        assert!(matches!(
            spectral_windows(&mut ms, &cat, &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let mut ms = empty_ms();
        cat.partitions[0] = partition(vec![1.0e9], vec![1.0e6]);
        cat.windows[0].reference_frequency = Some(MFrequency::new(f64::NAN, FrequencyRef::TOPO));
        assert!(matches!(
            spectral_windows(&mut ms, &cat, &mut notes),
            Err(ObservationError::InvalidRequest { .. })
        ));

        // -0.0 and +0.0 channel widths compare equal without heap allocation.
        let pos = partition(vec![1.0e9], vec![0.0]);
        let neg = partition(vec![1.0e9], vec![-0.0]);
        assert!(same_channels(&pos, &neg));
    }
}
