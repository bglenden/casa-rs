// SPDX-License-Identifier: LGPL-3.0-or-later
//! Whole-slab, missing-chunk, inner-chunk, and parallel [`ReadExecutor`] tests
//! for MSv4 observations.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{
    Msv2Observation, Msv4Codec, Msv4Observation, Msv4ProcessingSetWriter, Msv4StorageOptions,
};
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldSelection, Observation,
    ObservationError, PartitionId, ReadEvent, ReadExecutor,
};

use super::{fixture, per_times, request, stations, writer};

struct ScopedTestExecutor {
    lanes: usize,
    saw_parallel: AtomicBool,
    max_jobs: AtomicUsize,
}

impl ScopedTestExecutor {
    fn new(lanes: usize) -> Self {
        Self {
            lanes,
            saw_parallel: AtomicBool::new(false),
            max_jobs: AtomicUsize::new(0),
        }
    }
}

impl ReadExecutor for ScopedTestExecutor {
    fn concurrency(&self) -> usize {
        self.lanes
    }

    fn run_indexed(
        &self,
        count: usize,
        operation: &(dyn Fn(usize) -> Result<(), ObservationError> + Sync),
    ) -> Result<(), ObservationError> {
        self.max_jobs.fetch_max(count, Ordering::AcqRel);
        if count == 0 {
            return Ok(());
        }
        let workers = count.min(self.lanes.max(1));
        let next = AtomicUsize::new(workers);
        let active = AtomicUsize::new(0);
        let barrier = std::sync::Barrier::new(workers);
        let errors: Vec<_> = (0..count).map(|_| std::sync::Mutex::new(None)).collect();
        std::thread::scope(|scope| {
            for tid in 0..workers {
                let barrier = &barrier;
                let active = &active;
                let next = &next;
                let errors = &errors;
                scope.spawn(move || {
                    active.fetch_add(1, Ordering::AcqRel);
                    barrier.wait();
                    if active.load(Ordering::Acquire) >= 2 {
                        self.saw_parallel.store(true, Ordering::Release);
                    }
                    let res = operation(tid);
                    active.fetch_sub(1, Ordering::AcqRel);
                    if let Err(err) = res {
                        *errors[tid].lock().expect("error slot") = Some(err);
                    }
                    loop {
                        let index = next.fetch_add(1, Ordering::AcqRel);
                        if index >= count {
                            break;
                        }
                        if let Err(err) = operation(index) {
                            *errors[index].lock().expect("error slot") = Some(err);
                        }
                    }
                });
            }
        });
        for slot in errors {
            if let Some(err) = slot.into_inner().expect("error slot") {
                return Err(err);
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct RawSample {
    values: Vec<(u32, u32)>,
    flags: Vec<bool>,
    weights: Vec<u32>,
    uvw: [u64; 3],
    centroid: u64,
    interval: u64,
    exposure: u64,
    scan: String,
}

fn read_samples_with(
    observation: &dyn Observation,
    access: &AccessRequest,
    executor: Option<&dyn ReadExecutor>,
) -> (
    BTreeMap<(u64, String, String), RawSample>,
    casa_observation::IoCounters,
) {
    let mut traversal = observation.bind_read(access).expect("bind");
    let catalogue: &Arc<Catalogue> = observation.catalogue();
    let stations = stations(catalogue);
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let mut buffers = BatchBuffers::default();
    let mut all = BTreeMap::new();
    while let Some(event) = traversal.next_with(&mut buffers, executor).expect("read") {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let values = batch.group.values.expect("values");
        let flags = batch.group.flags.expect("flags");
        let weights = batch.group.weights.expect("weights");
        let uvw = batch.group.uvw.expect("uvw");
        let centroid = batch.timing.centroid.expect("centroid");
        let per_time = batch.samples_per_time();
        for sample in 0..batch.samples() {
            let coordinate = batch.sample(sample);
            let key = (
                batch
                    .time
                    .seconds_since(sample / per_time, mjd_zero)
                    .to_bits(),
                stations[coordinate.baseline.antenna1.0 as usize].clone(),
                stations[coordinate.baseline.antenna2.0 as usize].clone(),
            );
            let scan = batch.scan(sample).expect("scan");
            let cell = ndarray::s![sample, .., ..];
            let sample_val = RawSample {
                values: values
                    .slice(cell)
                    .iter()
                    .map(|c| (c.re.to_bits(), c.im.to_bits()))
                    .collect(),
                flags: flags.slice(cell).iter().copied().collect(),
                weights: weights.slice(cell).iter().map(|w| w.to_bits()).collect(),
                uvw: uvw.metres_at(sample).map(f64::to_bits),
                centroid: centroid.seconds_since(sample, mjd_zero).to_bits(),
                interval: batch.interval_s(sample).expect("interval").to_bits(),
                exposure: batch.exposure_s(sample).expect("exposure").to_bits(),
                scan: catalogue.scans[scan.0 as usize].name.clone(),
            };
            assert!(all.insert(key, sample_val).is_none());
        }
    }
    (all, traversal.counters())
}

fn write_custom_msv4(
    root: &Path,
    name: &str,
    source: &dyn Observation,
    chunks: [u64; 4],
    codec: Msv4Codec,
) -> std::path::PathBuf {
    let out = root.join(name);
    let (catalogue, grid) = writer::declaration(source, true);
    let set = Msv4ProcessingSetWriter::create(&out).expect("create");
    let options = Msv4StorageOptions {
        chunks,
        codec,
        ..writer::storage()
    };
    let mut w = set
        .dataset(&catalogue, PartitionId(0), &["base"], &grid, &options)
        .expect("declare");
    writer::write_all(&mut w, source, 4);
    writer::publish(set, w).expect("publish")
}

#[test]
fn partial_channel_trailing_chunk_and_missing_fill_match_msv2() {
    let root = tempfile::tempdir().expect("root");
    let v2 = Msv2Observation::open(fixture(root.path(), "ms_trial.ms")).expect("v2");
    let req = request(2..6, usize::MAX);
    let (expected, _) = read_samples_with(&v2, &req, None);

    for (idx, codec) in [Msv4Codec::None, Msv4Codec::BloscLz4, Msv4Codec::Zstd]
        .into_iter()
        .enumerate()
    {
        // 12 times in 5-time chunks => chunks 0..5, 5..10, and trailing partial 10..12.
        let path = write_custom_msv4(
            root.path(),
            &format!("partial_{idx}.ps.zarr"),
            &v2,
            [5, 10, 8, 4],
            codec,
        );
        let v4 = Msv4Observation::open(&path).expect("v4");
        let batched = per_times(&v4, req.clone(), 7);
        for access in [req.clone(), batched] {
            let (actual, _) = read_samples_with(&v4, &access, None);
            assert_eq!(actual, expected, "codec {codec:?}");
        }
    }

    // Remove the middle time chunk VISIBILITY/c/1/0/0/0 (`times 5..10`) to cover
    // missing fill-value chunks under partial-channel slicing.
    let v4_path = root.path().join("partial_1.ps.zarr");
    let missing_chunk = v4_path.join("ms_trial_0/VISIBILITY/c/1/0/0/0");
    assert!(missing_chunk.is_file(), "expected {missing_chunk:?}");
    std::fs::remove_file(&missing_chunk).expect("remove chunk");
    let v4_missing = Msv4Observation::open(&v4_path).expect("reopen missing");
    let (actual_missing, _) = read_samples_with(&v4_missing, &req, None);
    let mut times: Vec<u64> = actual_missing.keys().map(|(t, _, _)| *t).collect();
    times.sort_unstable();
    times.dedup();
    assert_eq!(times.len(), 12);
    for (key, sample) in &actual_missing {
        let time_idx = times.binary_search(&key.0).expect("time");
        if (5..10).contains(&time_idx) {
            assert!(
                sample
                    .values
                    .iter()
                    .all(|&(r, i)| f32::from_bits(r).is_nan() && f32::from_bits(i).is_nan()),
                "missing chunk at time {time_idx} must fill NaN"
            );
        } else {
            assert_eq!(sample.values, expected[key].values, "time {time_idx}");
        }
    }
}

#[test]
fn parallel_read_executor_matches_serial_and_uses_multiple_lanes() {
    let root = tempfile::tempdir().expect("root");
    let v2 = Msv2Observation::open(fixture(root.path(), "ms_trial.ms")).expect("v2");
    // 12 times in 4-time chunks => 3 time chunks x multiple variables.
    let path = write_custom_msv4(
        root.path(),
        "parallel.ps.zarr",
        &v2,
        [4, 10, 8, 4],
        Msv4Codec::BloscLz4,
    );
    let v4 = Msv4Observation::open(&path).expect("v4");

    let req = request(1..5, usize::MAX);
    let (serial, serial_counters) = read_samples_with(&v4, &req, None);
    let exec = ScopedTestExecutor::new(4);
    let (parallel, parallel_counters) = read_samples_with(&v4, &req, Some(&exec));
    assert!(
        exec.max_jobs.load(Ordering::Acquire) >= 6,
        "expected at least 6 decode jobs (3 chunks x multiple variables), got {}",
        exec.max_jobs.load(Ordering::Acquire)
    );
    assert!(
        exec.saw_parallel.load(Ordering::Acquire),
        "expected ReadExecutor to decode multiple jobs concurrently"
    );
    assert_eq!(parallel, serial);
    assert_eq!(parallel_counters, serial_counters);

    let subset = parallel_hands(&v4, 0);
    let (serial_subset, serial_counts) = read_samples_with(&v4, &subset, None);
    let (parallel_subset, parallel_counts) = read_samples_with(&v4, &subset, Some(&exec));
    assert_eq!(parallel_subset, serial_subset);
    assert_eq!(parallel_counts, serial_counts);
}

fn parallel_hands(observation: &dyn Observation, time: usize) -> AccessRequest {
    let grid = observation.grid(PartitionId(0), "base").unwrap();
    AccessRequest {
        fields: FieldSelection::Only(vec![grid.field_per_time[time]]),
        correlations: CorrelationRequest {
            deliver: casa_observation::Deliver::These(vec![
                casa_core::Correlation::XX,
                casa_core::Correlation::YY,
            ]),
            flags_from: casa_observation::FlagsFrom::All,
        },
        ..request(1..5, usize::MAX)
    }
}

/// Times 1 and 3 share the first four-time chunk. The run 3..10 must
/// consume its cached prefix, then decode two more chunks in parallel.
#[test]
fn separated_field_runs_reuse_chunk_rows_with_spectral_weights() {
    use casa_core::{ScalarValue, Value};
    use casa_ms::{MeasurementSet, SubtableId};
    use casa_tables::RowRange;

    let root = tempfile::tempdir().unwrap();
    let path = fixture(root.path(), "ms_trial.ms");
    let mut ms = MeasurementSet::open(&path).unwrap();
    let fields = ms.subtable_mut(SubtableId::Field).unwrap();
    let second = fields.row_accessor().row(0).unwrap().clone();
    fields.add_row(second).unwrap();
    // Ten baselines per time, before rewrite_weights removes a row at time 0.
    for (start, end) in [(10, 20), (30, 100)] {
        ms.main_table_mut()
            .fill_column_range(
                "FIELD_ID",
                RowRange::new(start, end),
                Value::Scalar(ScalarValue::Int32(1)),
            )
            .unwrap();
    }
    ms.save().unwrap();
    drop(ms);
    super::weights::rewrite_weights(&path, true);
    let v2 = Msv2Observation::open(&path).unwrap();
    let (expected, _) = read_samples_with(&v2, &parallel_hands(&v2, 1), None);
    assert_eq!(expected.len(), 80);

    let path = write_custom_msv4(
        root.path(),
        "alternating.ps.zarr",
        &v2,
        [4, 10, 8, 4],
        Msv4Codec::BloscLz4,
    );
    let v4 = Msv4Observation::open(&path).unwrap();
    let access = parallel_hands(&v4, 1);
    let (serial, counts) = read_samples_with(&v4, &access, None);
    let exec = ScopedTestExecutor::new(4);
    let (parallel, parallel_counts) = read_samples_with(&v4, &access, Some(&exec));
    assert_eq!(serial, expected);
    assert_eq!(parallel, expected);
    assert_eq!(counts, parallel_counts);
    assert!(exec.saw_parallel.load(Ordering::Acquire));
    assert_eq!(counts.batches, 2);
    assert!(counts.peak_chunk_row_cache_bytes > 0);
    // Six arrays per time chunk versus six per selected time without cache.
    assert_eq!(counts.decode_units, 3 * 6);

    let one_time = per_times(&v4, access, 1);
    let (uncached, uncached_counts) = read_samples_with(&v4, &one_time, None);
    assert_eq!(uncached, expected);
    assert_eq!(uncached_counts.peak_chunk_row_cache_bytes, 0);
    assert_eq!(uncached_counts.decode_units, 8 * 6);
}

#[test]
fn inner_axis_chunked_array_matches_msv2_serial_and_parallel() {
    let root = tempfile::tempdir().expect("root");
    let v2 = Msv2Observation::open(fixture(root.path(), "ms_trial.ms")).expect("v2");
    // Split baselines (5 of 10), frequency (4 of 8), and polarization (2 of 4).
    let path = write_custom_msv4(
        root.path(),
        "inner_chunked.ps.zarr",
        &v2,
        [4, 5, 4, 2],
        Msv4Codec::BloscLz4,
    );
    let req = request(1..7, usize::MAX);
    let (expected, _) = read_samples_with(&v2, &req, None);
    let v4 = Msv4Observation::open(&path).expect("v4");
    let (serial, serial_counters) = read_samples_with(&v4, &req, None);
    assert_eq!(serial, expected);

    let exec = ScopedTestExecutor::new(4);
    let (parallel, parallel_counters) = read_samples_with(&v4, &req, Some(&exec));
    assert_eq!(parallel, expected);
    assert_eq!(parallel_counters, serial_counters);
    assert!(exec.saw_parallel.load(Ordering::Acquire));
}

#[test]
fn streaming_codecs_partial_time_and_update_store_match_msv2() {
    let root = tempfile::tempdir().expect("root");
    let v2 = Msv2Observation::open(fixture(root.path(), "ms_trial.ms")).expect("v2");
    let narrow = request(2..6, usize::MAX);
    let full = request(0..8, usize::MAX);
    let single_ch = request(0..1, usize::MAX);
    let (exp_narrow, _) = read_samples_with(&v2, &narrow, None);
    let (exp_full, _) = read_samples_with(&v2, &full, None);
    let (exp_single, _) = read_samples_with(&v2, &single_ch, None);

    for (idx, codec) in [Msv4Codec::None, Msv4Codec::BloscLz4, Msv4Codec::Zstd]
        .into_iter()
        .enumerate()
    {
        // Full-width channel chunks (8 of 8), 5-time chunks (12 times => 5, 5, 2 trailing).
        let path = write_custom_msv4(
            root.path(),
            &format!("stream_{idx}.ps.zarr"),
            &v2,
            [5, 10, 8, 4],
            codec,
        );
        let v4 = Msv4Observation::open(&path).expect("v4");
        let exec = ScopedTestExecutor::new(4);

        // Unaligned 2-time batches exercise partial-time-slab reading across chunk boundaries
        // (both Blosc partial bstarts reads and Zstd early-stop streaming).
        for (req, expected) in [
            (&narrow, &exp_narrow),
            (&full, &exp_full),
            (&single_ch, &exp_single),
        ] {
            let unaligned = per_times(&v4, req.clone(), 2);
            let (serial, _) = read_samples_with(&v4, &unaligned, None);
            assert_eq!(&serial, expected, "serial unaligned {codec:?}");
            let (parallel, _) = read_samples_with(&v4, &unaligned, Some(&exec));
            assert_eq!(&parallel, expected, "parallel unaligned {codec:?}");
        }

        // Verify ReplacingStore (held open_update) matches bit-for-bit on narrow & full reads.
        let session = casa_ms::observation_io::open_update(
            &path,
            &casa_ms::observation_io::OpenOptions::default(),
            &[casa_observation::UpdateTarget::new(
                "base",
                casa_observation::WritableRole::Visibilities,
            )],
        )
        .expect("open update");
        let (held_narrow, _) = read_samples_with(session.observation(), &narrow, Some(&exec));
        assert_eq!(held_narrow, exp_narrow, "held narrow {codec:?}");
        let (held_full, _) = read_samples_with(session.observation(), &full, Some(&exec));
        assert_eq!(held_full, exp_full, "held full {codec:?}");
    }
}
