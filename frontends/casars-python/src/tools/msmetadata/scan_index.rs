// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::ops::RangeInclusive;

use casa_ms::observation_io::visit_msv2_scan_samples;
use casa_ms::{MeasurementSet, MsError, MsResult};

fn tree_bytes(entries: usize, entry_bytes: usize) -> usize {
    if entries == 0 {
        return 0;
    }
    // A root may have one entry. Other B-tree nodes hold at least five, and
    // each node can hold eleven entries, twelve child pointers and a header.
    let nodes = 1 + (entries - 1) / 5;
    nodes.saturating_mul(11 * entry_bytes + 12 * size_of::<usize>() + 32)
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct ScanKey {
    pub(super) observation: i32,
    pub(super) array: i32,
    pub(super) number: i32,
}

#[derive(Default)]
pub(super) struct Scan {
    pub(super) fields: BTreeSet<i32>,
    pub(super) antennas: BTreeSet<i32>,
    pub(super) samples: BTreeSet<Sample>,
}

/// One distinct field/window/state/time tuple within a MAIN scan.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Sample {
    pub(super) time: Time,
    pub(super) field: i32,
    pub(super) spw: i32,
    pub(super) state: i32,
}

#[derive(Clone, Copy)]
pub(super) struct Time(pub(super) f64);

impl Ord for Time {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            Ordering::Equal
        } else {
            self.0.total_cmp(&other.0)
        }
    }
}

impl PartialOrd for Time {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Time {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Time {}

/// MAIN scan membership cached per attached MeasurementSet. Chunk buffers
/// read only scalar keys and never touch visibility or flag cells.
#[derive(Default)]
pub(super) struct ScanIndex {
    pub(super) scans: BTreeMap<ScanKey, Scan>,
    pub(super) baselines: BTreeSet<[i32; 2]>,
    pub(super) arrays: usize,
}

impl ScanIndex {
    pub(super) fn read(ms: &MeasurementSet) -> MsResult<Self> {
        let mut result = Self::default();
        let mut last_max_array = -1;
        visit_msv2_scan_samples(ms, |batch| {
            let mut previous_scan = None;
            let mut previous_sample = None;
            let mut scan = None;
            for row in batch.samples() {
                let row = row?;
                let [first, second] = row.antennas;
                let key = ScanKey {
                    observation: row.observation,
                    array: row.array,
                    number: row.scan,
                };
                if previous_scan != Some(key) {
                    last_max_array = last_max_array.max(key.array);
                    previous_scan = Some(key);
                    previous_sample = None;
                    scan = Some(result.scans.entry(key).or_default());
                }
                let scan = scan.as_deref_mut().expect("the current scan was inserted");
                scan.fields.insert(row.field);
                scan.antennas.extend([first, second]);
                let sample = Sample {
                    time: Time(row.time_s),
                    field: row.field,
                    spw: row.window,
                    state: row.state,
                };
                if previous_sample != Some(sample) {
                    scan.samples.insert(sample);
                    previous_sample = Some(sample);
                }
                result
                    .baselines
                    .insert([first.min(second), first.max(second)]);
            }
            Ok(())
        })?;
        result.arrays = (i64::from(last_max_array) + 1) as usize;
        Ok(result)
    }

    pub(super) fn cached_bytes(&self) -> usize {
        let baseline_bytes = tree_bytes(self.baselines.len(), size_of::<[i32; 2]>());
        let scan_bytes = tree_bytes(self.scans.len(), size_of::<(ScanKey, Scan)>());
        self.scans.values().fold(
            size_of::<Self>()
                .saturating_add(baseline_bytes)
                .saturating_add(scan_bytes),
            |total, scan| {
                total
                    .saturating_add(tree_bytes(scan.fields.len(), size_of::<i32>()))
                    .saturating_add(tree_bytes(scan.antennas.len(), size_of::<i32>()))
                    .saturating_add(tree_bytes(scan.samples.len(), size_of::<Sample>()))
            },
        )
    }

    pub(super) fn samples(&self) -> impl Iterator<Item = &Sample> {
        self.scans.values().flat_map(|scan| scan.samples.iter())
    }

    pub(super) fn fields_at_times(&self, range: &RangeInclusive<f64>) -> BTreeSet<i32> {
        let mut fields = BTreeSet::new();
        if range.is_empty() {
            return fields;
        }
        // Time leads Sample's ordering. Include every field, window and state
        // tied at either endpoint, even for a single requested instant.
        let bound = |time, id| Sample {
            time: Time(time),
            field: id,
            spw: id,
            state: id,
        };
        let lower = bound(*range.start(), i32::MIN);
        let upper = bound(*range.end(), i32::MAX);
        for scan in self.scans.values() {
            let (Some(first), Some(last)) = (scan.samples.first(), scan.samples.last()) else {
                continue;
            };
            if *last < lower || *first > upper {
                continue;
            }
            if lower <= *first && *last <= upper {
                fields.extend(&scan.fields);
            } else {
                // A scan can span gaps with no acquired samples.
                fields.extend(scan.samples.range(lower..=upper).map(|sample| sample.field));
            }
        }
        fields
    }

    pub(super) fn matching(
        &self,
        observation: i64,
        array: i64,
    ) -> impl Iterator<Item = (&ScanKey, &Scan)> {
        self.scans.iter().filter(move |(key, _)| {
            (observation < 0 || i64::from(key.observation) == observation)
                && (array < 0 || i64::from(key.array) == array)
        })
    }

    pub(super) fn check_scope(
        &self,
        ms: &MeasurementSet,
        observation: i64,
        array: i64,
        require_both: bool,
    ) -> MsResult<()> {
        let observations = ms.observation()?.row_count();
        for (name, id, count) in [
            ("Observation ID", observation, observations),
            ("Array ID", array, self.arrays),
        ] {
            if (require_both && id < 0) || id >= count as i64 {
                return Err(MsError::InvalidInput(format!(
                    "{name} {id} out of range, must be less than {count}"
                )));
            }
        }
        Ok(())
    }
}
