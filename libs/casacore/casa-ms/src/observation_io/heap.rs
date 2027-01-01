// SPDX-License-Identifier: LGPL-3.0-or-later
//! The heap a catalogue and its entities hold: every string and array at
//! its capacity, a map's nodes (`btree_node_bytes`), boxed epoch offsets,
//! and each ephemeris once. Each entity is taken apart whole, so a member
//! added to one is counted here or the build fails. Openings bound what
//! they will hold with these before they build it, and creation plans
//! charge their catalogues by them.

use casa_core::measures::MEpoch;
use casa_core::quanta::Quantity;
use casa_observation::{
    AntennaEntry, AntennaId, Catalogue, DataGroupEntry, FieldEntry, ObservationEntry,
    PartitionEntry, ProcessorEntry, Receptors, ScanEntry, SourceEntry, SourceRecord, StateEntry,
    VisibilityUnits, WindowEntry,
};

/// The heap `catalogue` holds ([`Catalogue::ephemeris_bytes`] for its
/// ephemerides).
#[must_use]
pub fn catalogue_bytes(catalogue: &Catalogue) -> usize {
    let Catalogue {
        antennas,
        fields,
        scans,
        observations,
        partitions,
        windows,
        sources,
        states,
        processors,
    } = catalogue;
    catalogue
        .ephemeris_bytes()
        .saturating_add(entries(antennas, antenna_bytes))
        .saturating_add(entries(fields, field_bytes))
        .saturating_add(entries(scans, |scan| {
            let ScanEntry {
                name,
                number: _,
                intents,
            } = scan;
            name.capacity().saturating_add(strings(intents))
        }))
        .saturating_add(entries(observations, observation_bytes))
        .saturating_add(entries(partitions, partition_bytes))
        .saturating_add(entries(windows, window_bytes))
        .saturating_add(entries(sources, |source| {
            let SourceEntry { name, records } = source;
            name.capacity()
                .saturating_add(entries(records, record_bytes))
        }))
        .saturating_add(entries(states, |state| {
            let StateEntry {
                obs_mode,
                cal_k: _,
                load_k: _,
                signal: _,
                reference: _,
                sub_scan: _,
                flagged: _,
            } = state;
            obs_mode.capacity()
        }))
        .saturating_add(entries(processors, |processor| {
            let ProcessorEntry {
                kind,
                sub_type,
                type_id: _,
                mode_id: _,
                pass_id: _,
                flagged: _,
            } = processor;
            optional(kind).saturating_add(optional(sub_type))
        }))
}

/// A vector's slots, at its capacity, and what each entry holds beyond.
pub(crate) fn entries<T>(values: &Vec<T>, held: impl Fn(&T) -> usize) -> usize {
    values
        .capacity()
        .saturating_mul(size_of::<T>())
        .saturating_add(values.iter().map(held).fold(0usize, usize::saturating_add))
}

/// The heap a vector of plain values holds.
pub(crate) fn plain<T>(values: &Vec<T>) -> usize {
    values.capacity().saturating_mul(size_of::<T>())
}

pub(crate) fn strings(values: &Vec<String>) -> usize {
    entries(values, String::capacity)
}

fn optional(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::capacity)
}

/// Heap held by an [`MEpoch`]'s optional chained `Box<MEpoch>` offset nodes.
fn epoch_bytes(epoch: &MEpoch) -> usize {
    let mut bytes = 0usize;
    let mut current = epoch.offset();
    while let Some(offset) = current {
        bytes = bytes.saturating_add(size_of::<MEpoch>());
        current = offset.offset();
    }
    bytes
}

fn optional_epoch(value: Option<&MEpoch>) -> usize {
    value.map_or(0, epoch_bytes)
}

/// A quantity's heap: its unit's name.
fn quantity(value: &Quantity) -> usize {
    value.unit().name().len()
}

fn antenna_bytes(antenna: &AntennaEntry) -> usize {
    let AntennaEntry {
        name,
        station,
        position: _,
        mount,
        dish_diameter,
        flagged: _,
    } = antenna;
    name.capacity()
        .saturating_add(station.capacity())
        .saturating_add(mount.capacity())
        .saturating_add(quantity(dish_diameter))
}

fn field_bytes(field: &FieldEntry) -> usize {
    // The ephemeris, which fields may share, is counted once for the
    // catalogue.
    let FieldEntry {
        name,
        phase_centre: _,
        reference_epoch,
        source_name,
        source: _,
        code,
        delay_centre: _,
        reference_centre: _,
        flagged: _,
        ephemeris: _,
    } = field;
    name.capacity()
        .saturating_add(optional_epoch(reference_epoch.as_ref()))
        .saturating_add(optional(source_name))
        .saturating_add(optional(code))
}

fn observation_bytes(observation: &ObservationEntry) -> usize {
    let ObservationEntry {
        telescope,
        observers,
        project,
        execution_block,
        session_reference,
        scheduling_block,
        time_range,
        release_date,
        flagged: _,
    } = observation;
    let range_bytes = time_range.as_ref().map_or(0, |[start, end]| {
        epoch_bytes(start).saturating_add(epoch_bytes(end))
    });
    telescope
        .capacity()
        .saturating_add(strings(observers))
        .saturating_add(project.capacity())
        .saturating_add(optional(execution_block))
        .saturating_add(optional(session_reference))
        .saturating_add(optional(scheduling_block))
        .saturating_add(range_bytes)
        .saturating_add(optional_epoch(release_date.as_ref()))
}

fn window_bytes(window: &WindowEntry) -> usize {
    let WindowEntry {
        name,
        reference_frequency: _,
        total_bandwidth_hz: _,
        if_chain: _,
        net_sideband: _,
        frequency_group: _,
        frequency_group_name,
        effective_bandwidths_hz,
        resolutions_hz,
        flagged: _,
    } = window;
    name.capacity()
        .saturating_add(optional(frequency_group_name))
        .saturating_add(effective_bandwidths_hz.as_ref().map_or(0, plain))
        .saturating_add(resolutions_hz.as_ref().map_or(0, plain))
}

fn record_bytes(record: &SourceRecord) -> usize {
    let SourceRecord {
        model,
        window: _,
        time,
        interval_s: _,
        code,
        calibration_group: _,
        direction: _,
        proper_motion_rad_s: _,
        position: _,
        pulsar_id: _,
        num_lines: _,
        transitions,
        rest_frequencies,
        systemic_velocities,
    } = record;
    model
        .as_ref()
        .map_or(0, |record| {
            size_of::<casa_core::RecordValue>()
                .saturating_add(2 * size_of::<usize>())
                .saturating_add(record.retained_heap_bytes().unwrap_or(usize::MAX))
        })
        .saturating_add(optional_epoch(time.as_ref()))
        .saturating_add(optional(code))
        .saturating_add(transitions.as_ref().map_or(0, strings))
        .saturating_add(rest_frequencies.as_ref().map_or(0, plain))
        .saturating_add(systemic_velocities.as_ref().map_or(0, plain))
}

/// The heap a partition entry holds.
pub(crate) fn partition_bytes(partition: &PartitionEntry) -> usize {
    let PartitionEntry {
        spectral_window,
        window: _,
        frequencies_hz,
        frequency_frame: _,
        channel_widths_hz,
        correlations,
        intents,
        observation: _,
        feeds: _,
        fields,
        scans,
        baselines,
        time_scale: _,
        time_origin: _,
        data_groups,
        receptors,
        states,
        processor: _,
    } = partition;
    spectral_window
        .capacity()
        .saturating_add(plain(frequencies_hz))
        .saturating_add(plain(channel_widths_hz))
        .saturating_add(plain(correlations))
        .saturating_add(strings(intents))
        .saturating_add(plain(fields))
        .saturating_add(plain(scans))
        .saturating_add(plain(baselines))
        .saturating_add(entries(data_groups, group_bytes))
        .saturating_add(casa_core::memory::btree_node_bytes::<AntennaId, Receptors>(
            receptors.len(),
        ))
        .saturating_add(
            receptors
                .values()
                .map(receptors_bytes)
                .fold(0usize, usize::saturating_add),
        )
        .saturating_add(plain(states))
}

/// The heap one antenna's receptor values own, excluding their map's nodes.
pub(crate) fn receptors_bytes(receptors: &Receptors) -> usize {
    let Receptors { types, angles } = receptors;
    strings(types).saturating_add(entries(angles, quantity))
}

/// The heap a data group's entry holds.
pub(crate) fn group_bytes(group: &DataGroupEntry) -> usize {
    let DataGroupEntry {
        name,
        visibilities,
        flags,
        weights,
        uvw,
        units,
        uvw_frame: _,
    } = group;
    name.capacity()
        .saturating_add(visibilities.capacity())
        .saturating_add(flags.capacity())
        .saturating_add(weights.capacity())
        .saturating_add(uvw.capacity())
        .saturating_add(units_bytes(units))
}

pub(crate) fn units_bytes(units: &VisibilityUnits) -> usize {
    match units {
        VisibilityUnits::Declared(units) => units.capacity(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use casa_core::measures::EpochRef;

    use super::*;

    #[test]
    fn entries_saturates_instead_of_overflowing() {
        let items = vec![1u8, 2u8];
        assert_eq!(entries(&items, |_| usize::MAX), usize::MAX);
    }

    #[test]
    fn epoch_bytes_counts_boxed_offset_chain_only() {
        let plain_epoch = MEpoch::from_mjd(60_000.0, EpochRef::UTC);
        assert_eq!(epoch_bytes(&plain_epoch), 0);

        let nested = plain_epoch
            .clone()
            .with_offset(plain_epoch.clone().with_offset(plain_epoch));
        assert_eq!(epoch_bytes(&nested), 2 * size_of::<MEpoch>());

        let mut catalogue = Catalogue::default();
        catalogue.observations.push(ObservationEntry {
            release_date: Some(nested),
            ..ObservationEntry::default()
        });
        let with_offset = catalogue_bytes(&catalogue);
        catalogue.observations[0].release_date = Some(MEpoch::from_mjd(60_000.0, EpochRef::UTC));
        let without_offset = catalogue_bytes(&catalogue);
        assert_eq!(with_offset - without_offset, 2 * size_of::<MEpoch>());
    }
}
