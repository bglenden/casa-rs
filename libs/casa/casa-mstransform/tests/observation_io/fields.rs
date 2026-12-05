// SPDX-License-Identifier: LGPL-3.0-or-later
//! Field selection (#932, step 2): a request names the fields it reads, and
//! both adapters deliver the whole times phased to them, in batches that
//! never span a gap; the MSv2 adapter reads no other row, and the MSv4
//! adapter may keep shared chunk rows under the request's batch budget.
//! Groups are keyed over the selected times. A time split and an updater
//! take the selection as they take a time range.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{Msv4Codec, OpenOptions, open, open_update};
use casa_mstransform::convert::{ConversionOptions, LossKind, PaddingRows, to_msv4};
use casa_observation::{
    AccessRequest, BatchBuffers, FieldId, FieldSelection, Grouping, Observation, PartitionId,
    PatchValues, ReadEvent, Roles, TimeRange, TimeSelection, TimeSplit, UpdateTarget, WritableRole,
};
use casa_simulation::synthetic::{
    Antenna, Field, ObservationRequest, SpectralSetup, generate_unflagged,
};
use ndarray::Array3;

use super::{per_times, request, samples};

/// A simulated mosaic of three fields observed in turn, one integration
/// each, over twelve times, and its MSv4 conversion in `chunk`-time
/// chunks.
pub(crate) fn mosaic(root: &Path, chunk: u64) -> (PathBuf, PathBuf) {
    let mut request = ObservationRequest::vla_ppdisk(
        root.join("unused.fits"),
        root.join("mosaic.ms"),
        vec![
            Antenna::vla("VLA01", "N01", [-1_601_185.4, -5_041_977.5, 3_554_875.9]),
            Antenna::vla("VLA02", "N02", [-1_601_085.4, -5_041_977.5, 3_554_875.9]),
            Antenna::vla("VLA03", "N03", [-1_601_185.4, -5_041_877.5, 3_554_875.9]),
        ],
    );
    request.predict_model = false;
    request.start_time_mjd_seconds = 59_000.25 * 86_400.0;
    request.duration_seconds = 115.0;
    request.integration_seconds = 10.0;
    request.spectral_windows = vec![SpectralSetup {
        name: "band".to_string(),
        start_frequency_hz: 44.0e9,
        channel_width_hz: 2.0e6,
        channel_count: 4,
    }];
    request.fields = [-0.45, -0.44, -0.43]
        .iter()
        .enumerate()
        .map(|(index, dec)| Field {
            name: format!("pointing{index}"),
            phase_center_rad: [1.23, *dec],
        })
        .collect();
    generate_unflagged(&request).expect("simulate");
    let v4 = root.join(format!("mosaic-{chunk}.ps.zarr"));
    to_msv4(
        &request.output_ms,
        &v4,
        &ConversionOptions {
            data_groups: None,
            accept: vec![LossKind::Sigma, LossKind::Tables],
            batch_bytes: 1 << 20,
            workers: 1,
            chunks: [chunk, 0, 0, 0],
            codec: Msv4Codec::BloscLz4,
            padding: PaddingRows::Flagged,
            creator: "casa-rs".to_string(),
            creation_date: "2026-10-27T00:00:00+00:00".to_string(),
        },
    )
    .expect("convert");
    (request.output_ms, v4)
}

/// Each delivered time's field, by the bits of its MJD seconds.
fn fields_by_time(
    observation: &dyn Observation,
    request: &AccessRequest,
) -> BTreeMap<u64, FieldId> {
    let mut traversal = observation.bind_read(request).expect("bind");
    let mut buffers = BatchBuffers::default();
    let mut fields = BTreeMap::new();
    while let Some(event) = traversal.next(&mut buffers).expect("read") {
        if let ReadEvent::Batch(batch) = event {
            for time in 0..batch.times() {
                let mjd = batch.time.seconds_since(time, MjdHighPrec::new(0.0, 0.0));
                fields.insert(mjd.to_bits(), batch.field[time]);
            }
        }
    }
    fields
}

fn only(fields: &[u32]) -> FieldSelection {
    FieldSelection::Only(fields.iter().copied().map(FieldId).collect())
}

/// On both stores a field selection delivers exactly the whole
/// traversal's samples at the times phased to its fields, alone or with a
/// time range; every batch's times are selected, so none spans a gap; and
/// the estimate counts the selected times and their batches. A field the
/// partition never visits selects nothing.
#[test]
fn a_field_selection_delivers_whole_times_of_its_fields() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 5);
    for path in [&v2, &v4] {
        let observation = open(path, &OpenOptions::default()).expect("open");
        let catalogue = observation.catalogue();
        assert_eq!(catalogue.fields.len(), 3, "{path:?}");
        let whole_request = per_times(&*observation, request(0..4, 0), 2);
        let whole = samples(
            &mut observation.bind_read(&whole_request).expect("bind"),
            catalogue,
        )
        .expect("whole");
        let field_of = fields_by_time(&*observation, &whole_request);
        assert_eq!(field_of.len(), 12, "{path:?}");
        let grid = observation.grid(PartitionId(0), "base").expect("grid");
        for (selection, range) in [
            (only(&[0]), None),
            (only(&[1, 2]), None),
            (only(&[2]), Some(3..10)),
            (only(&[7]), None),
            (FieldSelection::All, Some(4..9)),
        ] {
            let request = AccessRequest {
                fields: selection.clone(),
                times: range.clone().map_or(TimeSelection::All, |times| {
                    TimeSelection::Within(TimeRange::of_grid(&grid, times))
                }),
                ..whole_request.clone()
            };
            let in_range = |bits: u64| {
                let index = field_of
                    .keys()
                    .position(|key| *key == bits)
                    .expect("a time");
                range.as_ref().is_none_or(|range| range.contains(&index))
            };
            let expected: BTreeMap<_, _> = whole
                .iter()
                .filter(|(key, _)| selection.holds(field_of[&key.0]) && in_range(key.0))
                .collect();
            let mut traversal = observation.bind_read(&request).expect("bind");
            let estimate = traversal.estimate.partitions[0].clone();
            let mut buffers = BatchBuffers::default();
            let mut batches = 0;
            while let Some(event) = traversal.next(&mut buffers).expect("read") {
                if let ReadEvent::Batch(batch) = event {
                    batches += 1;
                    assert!(
                        batch.field.iter().all(|field| selection.holds(*field)),
                        "{path:?} {selection:?}: a batch spans a gap"
                    );
                }
            }
            let delivered = samples(
                &mut observation.bind_read(&request).expect("bind"),
                catalogue,
            )
            .expect("read");
            assert_eq!(
                delivered.iter().collect::<BTreeMap<_, _>>(),
                expected,
                "{path:?} {selection:?} {range:?}"
            );
            let times: BTreeSet<u64> = expected.keys().map(|key| key.0).collect();
            assert_eq!(
                (estimate.times, estimate.time_runs.len(), estimate.batches),
                (times.len(), times.len(), batches),
                "{path:?} {selection:?}"
            );
        }
    }
}

/// A field selection decodes none of the other fields' times: on MSv2 the
/// rows read are the selected times' (a row is a decode unit), and on an
/// MSv4 of one-time chunks the chunks read are theirs; both as modelled.
/// In chunks of six times a selected time still decodes its whole chunk:
/// as many units, six times the elements.
#[test]
fn a_field_selection_decodes_no_unselected_time() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 1);
    let (_, coarse) = mosaic(&root.path().join("coarse"), 6);
    // Units modelled, units counted, elements modelled.
    let decoded = |path: &Path, fields: FieldSelection| {
        let observation = open(path, &OpenOptions::default()).expect("open");
        let request = AccessRequest {
            fields,
            ..per_times(&*observation, request(0..4, 0), 1)
        };
        let mut traversal = observation.bind_read(&request).expect("bind");
        let estimate = traversal.estimate.partitions[0].clone();
        let mut buffers = BatchBuffers::default();
        while traversal.next(&mut buffers).expect("read").is_some() {}
        (
            estimate.decode_units,
            traversal.counters().decode_units,
            estimate.decoded_elements,
        )
    };
    for path in [&v2, &v4] {
        let (all, _, _) = decoded(path, FieldSelection::All);
        let (one, counted, _) = decoded(path, only(&[1]));
        assert_eq!(one, counted, "{path:?}: modelled as counted");
        assert_eq!(one * 3, all, "{path:?}: a third of the units");
    }
    let (fine, _, fine_elements) = decoded(&v4, only(&[1]));
    let (one, counted, elements) = decoded(&coarse, only(&[1]));
    assert_eq!((one, counted), (fine, fine), "a unit per selected time");
    assert_eq!(elements, 6 * fine_elements, "each a six-time chunk");
}

#[test]
fn a_field_selection_reuses_a_chunk_row_when_the_batch_budget_admits_it() {
    let root = tempfile::tempdir().expect("root");
    let (_, coarse) = mosaic(root.path(), 6);
    let observation = open(&coarse, &OpenOptions::default()).expect("open");
    let request = AccessRequest {
        fields: only(&[1]),
        ..request(1..4, usize::MAX)
    };
    let probe = observation.estimate(&request).expect("estimate");
    let partition = &probe.partitions[0];
    let one_time = partition.held_bytes_per_time();
    let cache_bytes = partition.chunk_row_cache_bytes;
    assert!(cache_bytes > 0);
    let run = |budget| {
        let request = AccessRequest {
            batch_bytes: budget,
            ..request.clone()
        };
        let mut read = observation.bind_read(&request).expect("bind");
        let estimate = read.estimate.partitions[0].clone();
        let actual = samples(&mut read, observation.catalogue()).expect("samples");
        let counters = read.counters();
        assert_eq!(estimate.batches, 4);
        assert_eq!(counters.batches, estimate.batches);
        assert_eq!(counters.decode_units, estimate.decode_units);
        assert!(counters.peak_chunk_row_cache_bytes <= estimate.chunk_row_cache_bytes);
        assert!(estimate.held_bytes() <= budget);
        (estimate, counters, actual)
    };
    let (uncached, cold, before) = run(one_time + cache_bytes - 1);
    let (cached, warm, after) = run(one_time + cache_bytes);
    assert_eq!(before, after);
    assert_eq!(uncached.chunk_row_cache_bytes, 0);
    assert_eq!(cold.peak_chunk_row_cache_bytes, 0);
    assert_eq!(cached.chunk_row_cache_bytes, cache_bytes);
    assert_eq!(warm.peak_chunk_row_cache_bytes, cache_bytes);
    assert_eq!(cached.decode_units * 2, uncached.decode_units);
    assert_eq!(cached.decoded_elements * 2, uncached.decoded_elements);
}

#[test]
fn a_field_selection_can_share_chunk_rows_at_both_ends_of_a_batch() {
    let root = tempfile::tempdir().expect("root");
    let (_, coarse) = mosaic(root.path(), 4);
    let observation = open(&coarse, &OpenOptions::default()).expect("open");
    let request = AccessRequest {
        fields: only(&[0, 1]),
        ..request(0..4, usize::MAX)
    };
    let probe = observation.estimate(&request).expect("estimate");
    let per_time = probe.partitions[0].held_bytes_per_time();
    let without_cache = AccessRequest {
        batch_bytes: per_time * 2,
        ..request.clone()
    };
    let mut cold = observation.bind_read(&without_cache).expect("bind");
    let mut warm = observation.bind_read(&request).expect("bind");
    assert_eq!(warm.estimate.batches(), cold.estimate.batches());
    let expected = samples(&mut cold, observation.catalogue()).expect("uncached samples");
    let actual = samples(&mut warm, observation.catalogue()).expect("cached samples");
    assert_eq!(actual, expected);
    assert_eq!(warm.counters().decode_units, warm.estimate.decode_units());
    assert!(warm.counters().decode_units < cold.counters().decode_units);
}

#[test]
fn reused_output_buffers_leave_room_for_the_next_chunk_row_cache() {
    let root = tempfile::tempdir().expect("root");
    let (_, coarse) = mosaic(root.path(), 6);
    let observation = open(&coarse, &OpenOptions::default()).expect("open");
    let selected = AccessRequest {
        fields: only(&[1]),
        roles: Roles {
            flags: false,
            weights: false,
            uvw: false,
            ..Roles::PAYLOAD
        },
        ..request(0..4, usize::MAX)
    };
    let probe = observation.estimate(&selected).expect("estimate");
    let cost = &probe.partitions[0];
    let selected = AccessRequest {
        batch_bytes: cost.chunk_row_cache_bytes + cost.held_bytes_per_time(),
        ..selected
    };
    let full = AccessRequest {
        fields: FieldSelection::All,
        ..selected.clone()
    };
    let mut first = observation.bind_read(&full).expect("bind");
    let mut second = observation.bind_read(&selected).expect("bind");
    let cost = &second.estimate.partitions[0];
    let cache_bytes = cost.chunk_row_cache_bytes;
    let output_bytes = cost.buffer_bytes();
    let mut buffers = BatchBuffers::with_envelope(first.estimate.peak_buffer_bytes());
    assert!(first.next(&mut buffers).unwrap().is_some());
    assert!(buffers.capacity_bytes() > output_bytes);
    assert!(second.next(&mut buffers).unwrap().is_some());
    assert_eq!(second.counters().peak_chunk_row_cache_bytes, cache_bytes);
    assert!(buffers.capacity_bytes() <= output_bytes);
}

/// A field selection keys groups over its fields' times: a group that
/// combines fields holds only their times, so it is never clipped, and its
/// bins count from the first selected time. A time split of the selection tiles it and names
/// the groups it divides, as for a time range.
#[test]
fn a_field_selection_keys_groups_over_its_fields_and_splits_tile_it() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 5);
    for path in [&v2, &v4] {
        let observation = open(path, &OpenOptions::default()).expect("open");
        // Fields 1 and 2 are at 10, 20, 40, 50, 70, 80, 100 and 110 s. Bins
        // of 65 s from the first, at 10 s, hold five times and three; from
        // the grid's first time they would hold four and four.
        let grouped = AccessRequest {
            fields: only(&[1, 2]),
            grouping: Grouping::TimeBins {
                width_s: 65.0,
                combine_fields: true,
                combine_scans: true,
            },
            ..per_times(&*observation, request(0..4, 0), 2)
        };
        let mut traversal = observation.bind_read(&grouped).expect("bind");
        let mut buffers = BatchBuffers::default();
        let mut samples_per_bin = BTreeMap::<u64, usize>::new();
        while let Some(event) = traversal.next(&mut buffers).expect("read") {
            if let ReadEvent::Batch(batch) = event {
                for fragment in batch.fragments {
                    assert!(!fragment.clipped, "{path:?}: held whole");
                    *samples_per_bin.entry(fragment.key.bin).or_default() += fragment.samples.len();
                }
            }
        }
        let per_time = samples_per_bin.values().sum::<usize>() / 8;
        let times_per_bin: Vec<usize> = samples_per_bin
            .values()
            .map(|samples| samples / per_time)
            .collect();
        assert_eq!(times_per_bin, [5, 3], "{path:?}");
        let grid = observation.grid(PartitionId(0), "base").expect("grid");
        let cuts: Vec<TimeRange> = [0, 5, 12]
            .windows(2)
            .map(|pair| TimeRange::of_grid(&grid, pair[0]..pair[1]))
            .collect();
        let split = TimeSplit::plan(&*observation, &grouped, &cuts).expect("plan");
        let estimate = observation.estimate(&grouped).expect("estimate");
        let held: usize = split
            .slices()
            .iter()
            .map(|slice| observation.estimate(slice).expect("slice").partitions[0].times)
            .sum();
        assert_eq!(held, estimate.partitions[0].times, "{path:?}");
        assert_eq!(
            split.divided().len(),
            1,
            "{path:?}: the first bin spans the cut"
        );
    }
}

/// On both stores an updater bound to a field selection writes the
/// selected times and no other.
#[test]
fn a_field_selected_traversal_writes_back_its_times() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 5);
    for path in [&v2, &v4] {
        let flagged = |path: &Path| {
            let observation = open(path, &OpenOptions::default()).expect("open");
            let request = per_times(&*observation, request(0..4, 0), 2);
            let field_of = fields_by_time(&*observation, &request);
            let all = samples(
                &mut observation.bind_read(&request).expect("bind"),
                observation.catalogue(),
            )
            .expect("read");
            all.iter()
                .map(|(key, sample)| (field_of[&key.0], sample.flags.iter().all(|flag| *flag)))
                .collect::<Vec<_>>()
        };
        let before = flagged(path);
        assert!(before.iter().all(|(_, flagged)| !flagged), "{path:?}");
        {
            let session = open_update(
                path,
                &OpenOptions::default(),
                &[UpdateTarget::new("base", WritableRole::Flags)],
            )
            .expect("session");
            let request = AccessRequest {
                fields: only(&[1]),
                ..per_times(session.observation(), request(0..4, 0), 2)
            };
            let mut traversal = session.observation().bind_read(&request).expect("bind");
            let mut updater = session.updater(&request, &[0]).expect("updater");
            let mut buffers = BatchBuffers::default();
            while let Some(event) = traversal.next(&mut buffers).expect("read") {
                if let ReadEvent::Batch(batch) = event {
                    let set = Array3::from_elem(batch.shape(), true);
                    updater
                        .write(
                            &batch,
                            &[PatchValues::Flags {
                                set: Some(set.view()),
                                clear: None,
                            }],
                        )
                        .expect("write");
                }
            }
            updater.finish().expect("finish");
        }
        for (field, flagged) in flagged(path) {
            assert_eq!(flagged, field == FieldId(1), "{path:?} {field:?}");
        }
    }
}
