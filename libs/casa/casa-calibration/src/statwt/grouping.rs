// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibility-iterator chunk boundaries and per-baseline time windows.

use std::collections::BTreeMap;
use std::ops::Range;

use casa_ms::{MsResult, ResolvedMsSelectionRow};

use super::{StatWtCombine, StatWtMs, StatWtTimeBin};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Boundary {
    pub(super) scan: i32,
    pub(super) state: i32,
    pub(super) field: i32,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Baseline {
    antenna1: i32,
    antenna2: i32,
}

pub(super) struct Group<'a> {
    pub(super) rows: Vec<&'a ResolvedMsSelectionRow>,
    pub(super) exposures: Vec<f64>,
    pub(super) flag_rows: Vec<bool>,
    timestamp_indexes: Vec<usize>,
    timestamp_count: usize,
}

impl Group<'_> {
    pub(super) fn window(
        &self,
        center: usize,
        time_bin: StatWtTimeBin,
        sliding: bool,
    ) -> Range<usize> {
        match time_bin {
            StatWtTimeBin::Timestamps(count) => {
                let center = self.timestamp_indexes[center];
                let start = if sliding {
                    center.saturating_sub((count - 1) / 2)
                } else {
                    (center / count) * count
                };
                let start = start.min(self.timestamp_count.saturating_sub(count));
                let end = start.saturating_add(count);
                self.timestamp_indexes.partition_point(|&slot| slot < start)
                    ..self.timestamp_indexes.partition_point(|&slot| slot < end)
            }
            StatWtTimeBin::Seconds(_) if !sliding => 0..self.rows.len(),
            StatWtTimeBin::Seconds(width) => {
                let center = self.rows[center].time_mjd_seconds;
                let half = width / 2.0;
                self.rows
                    .partition_point(|row| row.time_mjd_seconds < center - half)
                    ..self
                        .rows
                        .partition_point(|row| row.time_mjd_seconds <= center + half)
            }
        }
    }
}

pub(super) fn groups<'a>(
    ms: &StatWtMs,
    selection: &'a [ResolvedMsSelectionRow],
    combine: StatWtCombine,
    time_bin: StatWtTimeBin,
    sliding: bool,
) -> MsResult<Vec<Group<'a>>> {
    let metadata = ms.row_metadata(selection)?;
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for (row, metadata) in selection.iter().zip(metadata) {
        let key = Boundary {
            scan: if combine.scans { 0 } else { metadata.scan },
            state: if combine.states { 0 } else { metadata.state },
            field: if combine.fields { 0 } else { row.field_id },
        };
        groups
            .entry((metadata.array, row.data_desc_id))
            .or_default()
            .push((row, key, metadata.exposure, metadata.flag_row));
    }
    ordered_from_map(groups, time_bin, sliding)
}

pub(super) type GroupedRows<'a> =
    BTreeMap<(i32, i32), Vec<(&'a ResolvedMsSelectionRow, Boundary, f64)>>;

pub(super) fn split_groups<'a>(
    rows: GroupedRows<'a>,
    time_bin: StatWtTimeBin,
    sliding: bool,
) -> MsResult<Vec<Group<'a>>> {
    let rows = rows
        .into_iter()
        .map(|(key, values)| {
            let values = values
                .into_iter()
                .map(|(row, boundary, exposure)| (row, boundary, exposure, row.flag_row))
                .collect();
            (key, values)
        })
        .collect();
    ordered_from_map(rows, time_bin, sliding)
}

type InternalGroupedRows<'a> =
    BTreeMap<(i32, i32), Vec<(&'a ResolvedMsSelectionRow, Boundary, f64, bool)>>;

fn ordered_from_map<'a>(
    mut groups: InternalGroupedRows<'a>,
    time_bin: StatWtTimeBin,
    sliding: bool,
) -> MsResult<Vec<Group<'a>>> {
    let mut ordered = Vec::new();
    for rows in groups.values_mut() {
        for &(row, _, _, _) in rows.iter() {
            if !row.time_mjd_seconds.is_finite() {
                return Err(casa_ms::MsError::InvalidInput(format!(
                    "non-finite TIME at row {}",
                    row.row_index
                )));
            }
        }
        rows.sort_unstable_by(|left, right| {
            left.0
                .time_mjd_seconds
                .total_cmp(&right.0.time_mjd_seconds)
                .then_with(|| left.1.cmp(&right.1))
                .then_with(|| left.0.row_index.cmp(&right.0.row_index))
        });
        let mut start = 0;
        for index in 1..rows.len() {
            let boundary_changed = rows[index].1 != rows[start].1;
            let start_time = rows[start].0.time_mjd_seconds;
            let time = rows[index].0.time_mjd_seconds;
            // casacore's MSInterval anchors the comparison 10 ms before
            // the first timestamp and resets that anchor for each chunk.
            let anchor = start_time - 0.01;
            let duration_elapsed = matches!(time_bin, StatWtTimeBin::Seconds(width) if !sliding && {
                let start_slot = (start_time - anchor) / width;
                let time_slot = (time - anchor) / width;
                if start_slot.is_finite() && time_slot.is_finite() {
                    time_slot.floor() > start_slot.floor()
                } else {
                    time != start_time
                }
            });
            let single_timestamp_bin_elapsed =
                matches!(time_bin, StatWtTimeBin::Timestamps(1)) && time != start_time;
            if boundary_changed || duration_elapsed || single_timestamp_bin_elapsed {
                baseline_groups(&rows[start..index], &mut ordered);
                start = index;
            }
        }
        baseline_groups(&rows[start..], &mut ordered);
    }
    ordered.sort_unstable_by_key(|group| group.rows[0].row_index);
    Ok(ordered)
}

fn baseline_groups<'a>(
    rows: &[(&'a ResolvedMsSelectionRow, Boundary, f64, bool)],
    output: &mut Vec<Group<'a>>,
) {
    let mut groups = BTreeMap::<_, Group<'_>>::new();
    let mut timestamp = 0;
    let mut previous = rows[0].0.time_mjd_seconds;
    for &(row, _, exposure, flag_row) in rows {
        let time = row.time_mjd_seconds;
        if time != previous {
            timestamp += 1;
            previous = time;
        }
        let key = Baseline {
            antenna1: row.antenna1_id.min(row.antenna2_id),
            antenna2: row.antenna1_id.max(row.antenna2_id),
        };
        let group = groups.entry(key).or_insert_with(|| Group {
            rows: vec![],
            exposures: vec![],
            flag_rows: vec![],
            timestamp_indexes: vec![],
            timestamp_count: 0,
        });
        group.rows.push(row);
        group.exposures.push(exposure);
        group.flag_rows.push(flag_row);
        group.timestamp_indexes.push(timestamp);
    }
    output.extend(groups.into_values().map(|mut group| {
        group.timestamp_count = timestamp + 1;
        group
    }));
}

#[cfg(test)]
mod grouping_tests {
    use super::*;

    fn row(row_index: usize, time_mjd_seconds: f64) -> ResolvedMsSelectionRow {
        ResolvedMsSelectionRow {
            row_index,
            field_id: 0,
            data_desc_id: 0,
            spectral_window_id: 0,
            polarization_id: 0,
            antenna1_id: 0,
            antenna2_id: 1,
            flag_row: false,
            time_mjd_seconds,
        }
    }

    #[test]
    fn rejects_non_finite_time_before_sliding_window_partition() {
        let rows = [row(0, 100.0), row(1, f64::NAN)];
        let boundary = Boundary {
            scan: 1,
            state: 0,
            field: 0,
        };
        let mut map: GroupedRows<'_> = BTreeMap::new();
        map.insert(
            (0, 0),
            vec![(&rows[0], boundary, 1.0), (&rows[1], boundary, 1.0)],
        );
        let err = split_groups(map, StatWtTimeBin::Seconds(10.0), true)
            .err()
            .unwrap();
        assert!(err.to_string().contains("non-finite TIME"), "{err}");
    }

    #[test]
    fn subnormal_duration_width_still_splits_distinct_timestamps() {
        let rows = [row(0, 100.0), row(1, 110.0)];
        let boundary = Boundary {
            scan: 1,
            state: 0,
            field: 0,
        };
        let mut map: GroupedRows<'_> = BTreeMap::new();
        map.insert(
            (0, 0),
            vec![(&rows[0], boundary, 1.0), (&rows[1], boundary, 1.0)],
        );
        let groups = split_groups(map, StatWtTimeBin::Seconds(f64::MIN_POSITIVE), false).unwrap();
        assert_eq!(groups.len(), 2);
    }
}
