// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a catalogue holds on the heap ([`Catalogue::held_bytes`]): each
//! entry vector and, within each entry, its vectors and strings, by
//! capacity. A store's opening charges it with what else the store holds.

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_core::RecordValue;
use casa_core::quanta::Quantity;

use super::{
    AntennaEntry, AntennaId, Catalogue, DataGroupEntry, FieldEntry, ObservationEntry,
    PartitionEntry, ProcessorEntry, Receptors, ScanEntry, SourceEntry, SourceRecord, StateEntry,
    WindowEntry,
};

impl Catalogue {
    /// Bytes the catalogue holds on the heap: its entry vectors, each
    /// entry's own vectors and strings, by capacity, the fields'
    /// ephemerides ([`Self::ephemeris_bytes`]), and any deduplicated
    /// source-model records. Receptor-map nodes are bounded at minimum
    /// occupancy, including a small map's root; keys' and values' own
    /// buffers are counted by capacity.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        [
            items(&self.antennas, antenna),
            items(&self.fields, field),
            self.ephemeris_bytes(),
            items(&self.scans, scan),
            items(&self.observations, observation),
            items(&self.partitions, partition),
            items(&self.windows, window),
            items(&self.sources, source),
            source_model_bytes(&self.sources),
            items(&self.states, |state: &StateEntry| state.obs_mode.capacity()),
            items(&self.processors, processor),
        ]
        .into_iter()
        .fold(0usize, usize::saturating_add)
    }
}

/// Bytes the sources' opaque `SOURCE_MODEL` records hold, each shared `Arc`
/// counted once.
fn source_model_bytes(sources: &[SourceEntry]) -> usize {
    let mut counted: Vec<&Arc<RecordValue>> = Vec::new();
    for model in sources
        .iter()
        .flat_map(|entry| entry.records.iter())
        .filter_map(|record| record.model.as_ref())
    {
        if !counted.iter().any(|known| Arc::ptr_eq(known, model)) {
            counted.push(model);
        }
    }
    counted.iter().fold(0usize, |total, model| {
        let own = (2 * size_of::<usize>())
            .saturating_add(size_of::<RecordValue>())
            .saturating_add(model.retained_heap_bytes().unwrap_or(usize::MAX));
        total.saturating_add(own)
    })
}

/// A vector's buffer and what each of its items holds beyond itself.
fn items<T>(items: &Vec<T>, held: impl Fn(&T) -> usize) -> usize {
    items
        .capacity()
        .saturating_mul(size_of::<T>())
        .saturating_add(items.iter().map(held).fold(0usize, usize::saturating_add))
}

fn strings(strings: &Vec<String>) -> usize {
    items(strings, String::capacity)
}

fn optional(text: Option<&String>) -> usize {
    text.map_or(0, String::capacity)
}

fn quantity(quantity: &Quantity) -> usize {
    quantity.unit().name().len()
}

fn antenna(entry: &AntennaEntry) -> usize {
    entry.name.capacity()
        + entry.station.capacity()
        + entry.mount.capacity()
        + quantity(&entry.dish_diameter)
}

fn field(entry: &FieldEntry) -> usize {
    entry.name.capacity() + optional(entry.source_name.as_ref()) + optional(entry.code.as_ref())
}

fn scan(entry: &ScanEntry) -> usize {
    entry.name.capacity() + strings(&entry.intents)
}

fn observation(entry: &ObservationEntry) -> usize {
    entry.telescope.capacity()
        + strings(&entry.observers)
        + entry.project.capacity()
        + optional(entry.execution_block.as_ref())
        + optional(entry.session_reference.as_ref())
        + optional(entry.scheduling_block.as_ref())
}

fn receptors(map: &BTreeMap<AntennaId, Receptors>) -> usize {
    casa_core::memory::btree_node_bytes::<AntennaId, Receptors>(map.len()).saturating_add(
        map.values()
            .map(|receptors| strings(&receptors.types) + items(&receptors.angles, quantity))
            .fold(0usize, usize::saturating_add),
    )
}

fn data_group(entry: &DataGroupEntry) -> usize {
    entry.name.capacity()
        + entry.visibilities.capacity()
        + entry.flags.capacity()
        + entry.weights.capacity()
        + entry.uvw.capacity()
}

fn partition(entry: &PartitionEntry) -> usize {
    entry.spectral_window.capacity()
        + items(&entry.frequencies_hz, |_| 0)
        + items(&entry.channel_widths_hz, |_| 0)
        + items(&entry.correlations, |_| 0)
        + strings(&entry.intents)
        + items(&entry.fields, |_| 0)
        + items(&entry.scans, |_| 0)
        + items(&entry.baselines, |_| 0)
        + items(&entry.data_groups, data_group)
        + receptors(&entry.receptors)
        + items(&entry.states, |_| 0)
}

fn window(entry: &WindowEntry) -> usize {
    entry.name.capacity()
        + optional(entry.frequency_group_name.as_ref())
        + entry
            .effective_bandwidths_hz
            .as_ref()
            .map_or(0, |values| items(values, |_| 0))
        + entry
            .resolutions_hz
            .as_ref()
            .map_or(0, |values| items(values, |_| 0))
}

fn source(entry: &SourceEntry) -> usize {
    entry.name.capacity() + items(&entry.records, record)
}

fn record(record: &SourceRecord) -> usize {
    optional(record.code.as_ref())
        + record.transitions.as_ref().map_or(0, strings)
        + record
            .rest_frequencies
            .as_ref()
            .map_or(0, |values| items(values, |_| 0))
        + record
            .systemic_velocities
            .as_ref()
            .map_or(0, |values| items(values, |_| 0))
}

fn processor(entry: &ProcessorEntry) -> usize {
    optional(entry.kind.as_ref()) + optional(entry.sub_type.as_ref())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use casa_core::{ArrayValue, RecordField, RecordValue, Value};

    use super::*;
    use crate::SourceWindow;

    fn empty_record(model: Option<Arc<RecordValue>>) -> SourceRecord {
        SourceRecord {
            model,
            window: SourceWindow::All,
            time: None,
            interval_s: None,
            code: None,
            calibration_group: None,
            direction: None,
            proper_motion_rad_s: None,
            position: None,
            pulsar_id: None,
            num_lines: 0,
            transitions: None,
            rest_frequencies: None,
            systemic_velocities: None,
        }
    }

    #[test]
    fn held_bytes_counts_source_model_records_deduplicated_by_arc() {
        let mut model = RecordValue::default();
        model.push(RecordField::new(
            "flux",
            Value::Array(ArrayValue::from_f64_vec(vec![1.0; 1024])),
        ));
        let model = Arc::new(model);
        let expected_model = 2 * size_of::<usize>()
            + size_of::<RecordValue>()
            + model.retained_heap_bytes().expect("bounded");

        let mut catalogue = Catalogue {
            sources: vec![SourceEntry {
                name: "M51".to_string(),
                records: vec![empty_record(None), empty_record(None)],
            }],
            ..Catalogue::default()
        };
        let without_model = catalogue.held_bytes();
        catalogue.sources[0].records[0].model = Some(Arc::clone(&model));
        let with_one = catalogue.held_bytes();
        assert_eq!(with_one - without_model, expected_model);

        // Sharing the same Arc across two records counts it once.
        catalogue.sources[0].records[1].model = Some(Arc::clone(&model));
        assert_eq!(catalogue.held_bytes(), with_one);

        // A distinct Arc with identical contents is counted separately.
        let second = Arc::new((*model).clone());
        let expected_second = 2 * size_of::<usize>()
            + size_of::<RecordValue>()
            + second.retained_heap_bytes().expect("bounded");
        catalogue.sources[0].records[1].model = Some(second);
        assert_eq!(
            catalogue.held_bytes() - without_model,
            expected_model + expected_second
        );
    }
}
