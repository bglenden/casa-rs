// SPDX-License-Identifier: LGPL-3.0-or-later
//! A long contiguous selection does not allocate an array of batch ranges.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use casa_ms::observation_io::Msv4Observation;
use casa_observation::{
    AccessRequest, CorrelationRequest, FieldSelection, Grouping, PartitionId, Roles, TimeSelection,
    WeightRequest,
};
use serde_json::Value;
use zarrs::array::{Array, ArraySubset};
use zarrs_filesystem::FilesystemStore;

#[global_allocator]
static HEAP: RecordingHeap = RecordingHeap;

struct RecordingHeap;
static LARGEST: AtomicUsize = AtomicUsize::new(0);

// SAFETY: forwards the allocator operations with the original arguments.
unsafe impl GlobalAlloc for RecordingHeap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller meets System's allocation requirements.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller supplies a matching pointer and layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// Expand the grid without writing visibility chunks: estimation only uses
/// coordinates and array geometry.
fn long_store(root: &Path, times: usize) -> PathBuf {
    let fixture = include_bytes!("fixtures/ms_trial/ms_trial.ps.zarr.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(fixture.as_slice()))
        .unpack(root)
        .expect("unpack trial");
    let path = root.join("ms_trial.ps.zarr");
    let dataset = path.join("ms_trial_0");
    for entry in fs::read_dir(dataset).expect("dataset") {
        let entry = entry.expect("entry");
        if !entry.file_type().expect("entry type").is_dir() {
            continue;
        }
        let header = entry.path().join("zarr.json");
        let mut metadata: Value =
            serde_json::from_slice(&fs::read(&header).expect("header")).expect("Zarr JSON");
        let Some(axis) = metadata["dimension_names"]
            .as_array()
            .and_then(|axes| axes.iter().position(|name| name == "time"))
        else {
            continue;
        };
        metadata["shape"][axis] = times.into();
        if metadata["shape"].as_array().expect("array shape").len() == 1 {
            metadata["chunk_grid"]["configuration"]["chunk_shape"][0] = times.into();
        }
        fs::write(header, metadata.to_string()).expect("resized array");
    }
    let store = Arc::new(FilesystemStore::new(&path).expect("store"));
    let subset = ArraySubset::new_with_shape(vec![times as u64]);
    let epochs: Vec<_> = (0..times).map(|i| 1_388_514_490.0 + i as f64).collect();
    Array::open(store.clone(), "/ms_trial_0/time")
        .expect("time")
        .store_array_subset(&subset, &epochs)
        .expect("time coordinates");
    for (name, label) in [("field_name", "trial_0"), ("scan_name", "1")] {
        let labels = vec![label.chars().collect::<Vec<_>>(); times];
        Array::open(store.clone(), &format!("/ms_trial_0/{name}"))
            .expect("label array")
            .store_array_subset(&subset, &labels)
            .expect("labels");
    }
    path
}

#[test]
fn the_estimator_does_not_keep_one_range_per_batch() {
    const TIMES: usize = 4096;
    let root = tempfile::tempdir().expect("root");
    let observation = Msv4Observation::open(long_store(root.path(), TIMES)).expect("open");
    let mut request = AccessRequest {
        partitions: vec![PartitionId(0)],
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: false,
            uvw: false,
            ..Roles::PAYLOAD
        },
        channels: 0..1,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    request.batch_bytes = observation
        .estimate(&request)
        .expect("whole estimate")
        .partitions[0]
        .held_bytes_per_time();
    LARGEST.store(0, Ordering::Relaxed);
    let estimate = observation
        .estimate(&request)
        .expect("one-integration batches");
    let largest = LARGEST.load(Ordering::Relaxed);
    assert_eq!(estimate.partitions[0].batches, TIMES);
    assert!(
        largest < TIMES * size_of::<std::ops::Range<usize>>() / 2,
        "estimation allocated {largest} bytes in a single block"
    );
}
