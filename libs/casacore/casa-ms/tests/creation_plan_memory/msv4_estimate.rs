// SPDX-License-Identifier: LGPL-3.0-or-later
//! A long contiguous selection does not allocate an array of batch ranges.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_ms::observation_io::Msv4Observation;
use casa_observation::{
    AccessRequest, CorrelationRequest, FieldSelection, Grouping, PartitionId, Roles, TimeSelection,
    WeightRequest,
};
use serde_json::Value;
use zarrs::array::{Array, ArraySubset};
use zarrs_filesystem::FilesystemStore;

/// Expand the grid without writing visibility chunks: estimation only uses
/// coordinates and array geometry.
fn long_store(root: &Path, times: usize) -> PathBuf {
    let fixture = include_bytes!("../fixtures/ms_trial/ms_trial.ps.zarr.tgz");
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

pub(super) fn holds_batch_estimate_workspace(root: &Path) {
    const TIMES: usize = 4096;
    let observation = Msv4Observation::open(long_store(root, TIMES)).expect("open");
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
    let (estimate, peak) = super::peak_of(|| observation.estimate(&request));
    let estimate = estimate.expect("one-integration batches");
    assert_eq!(estimate.partitions[0].batches, TIMES);
    assert!(
        peak < (TIMES * size_of::<std::ops::Range<usize>>() / 2) as u64,
        "estimate exceeded its workspace with a {peak} byte transient peak"
    );
}
