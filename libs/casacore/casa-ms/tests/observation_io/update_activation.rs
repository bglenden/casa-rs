// SPDX-License-Identifier: LGPL-3.0-or-later
//! Deferred group creation, including partially populated and interrupted stores.

use std::fs;

use casa_ms::observation_io::{OpenOptions, open_update};
use casa_observation::{
    AliasScope, BatchBuffers, PartitionId, PatchValues, ReadEvent, UpdateTarget, WritableRole,
};
use ndarray::Array3;
use num_complex::Complex32;

use super::{acquisitions, fixture, refusals::copy_dir, request};

fn create_model() -> UpdateTarget {
    UpdateTarget {
        create: true,
        ..UpdateTarget::new("model", WritableRole::Visibilities)
    }
}

#[test]
fn a_partly_present_model_inherits_the_second_partitions_flag_array() {
    let root = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let store = fixture(root.path(), "ms_trial.ps.zarr");
    let original = fixture(source.path(), "ms_trial.ps.zarr");
    open_update(&store, &OpenOptions::default(), &[create_model()])
        .unwrap()
        .initialize_msv4_targets()
        .unwrap();
    copy_dir(&original.join("ms_trial_0"), &store.join("ms_trial_1"));
    let first = acquisitions(&store, PartitionId(0), "base");
    let second = acquisitions(&store, PartitionId(1), "base");
    assert!(second.values().any(|sample| sample.flags.contains(&false)));
    let session = open_update(
        &store,
        &OpenOptions::default(),
        &[
            create_model(),
            UpdateTarget {
                aliases: AliasScope::Accept,
                ..UpdateTarget::new("model", WritableRole::Flags)
            },
        ],
    )
    .unwrap();
    let mut access = request(0..8, usize::MAX);
    access.partitions = vec![PartitionId(1)];
    assert!(session.write_bytes(&access, &[1]).unwrap() > 0);
    let mut updater = session.updater(&access, &[1]).unwrap();
    let mut reader = session.observation().bind_read(&access).unwrap();
    let mut buffers = BatchBuffers::default();
    while let Some(event) = reader.next(&mut buffers).unwrap() {
        if let ReadEvent::Batch(batch) = event {
            let flags = Array3::from_elem(batch.shape(), true);
            updater
                .write(
                    &batch,
                    &[PatchValues::Flags {
                        set: Some(flags.view()),
                        clear: None,
                    }],
                )
                .unwrap();
        }
    }
    updater.finish().unwrap();
    drop(reader);
    drop(session);

    assert_eq!(acquisitions(&store, PartitionId(0), "base"), first);
    let updated = acquisitions(&store, PartitionId(1), "base");
    let model = acquisitions(&store, PartitionId(1), "model");
    for (key, before) in second {
        assert_eq!(updated[&key].values, before.values);
        assert!(updated[&key].flags.iter().all(|flag| *flag));
        assert_eq!(model[&key].flags, updated[&key].flags);
    }
}

#[test]
fn owned_unpublished_model_is_reseeded_and_an_unowned_array_is_preserved() {
    let root = tempfile::tempdir().unwrap();
    let store = fixture(root.path(), "ms_trial.ps.zarr");
    let dataset = store.join("ms_trial_0");
    let scratch = dataset.join("VISIBILITY_MODEL");
    copy_dir(&dataset.join("VISIBILITY"), &scratch);
    let initial_header = fs::read(dataset.join("zarr.json")).unwrap();
    let array_header = fs::read(scratch.join("zarr.json")).unwrap();
    let target = create_model();

    let session = open_update(
        &store,
        &OpenOptions::default(),
        std::slice::from_ref(&target),
    )
    .unwrap();
    assert!(session.initialize_msv4_targets().is_err());
    assert_eq!(fs::read(scratch.join("zarr.json")).unwrap(), array_header);
    assert_eq!(fs::read(dataset.join("zarr.json")).unwrap(), initial_header);
    drop(session);

    let marker = scratch.join(".casars-seeding");
    fs::write(&marker, b"casa-rs pending derived visibility group\n").unwrap();
    open_update(&store, &OpenOptions::default(), &[target])
        .unwrap()
        .initialize_msv4_targets()
        .unwrap();
    assert!(!marker.exists());
    let source = acquisitions(&store, PartitionId(0), "base");
    let seeded = acquisitions(&store, PartitionId(0), "model");
    assert_eq!(seeded.len(), source.len());
    let unit = [1.0, 0.0, 0.0, 1.0].map(|value| Complex32::new(value, 0.0));
    assert!(source.values().any(|sample| {
        sample
            .values
            .as_chunks::<4>()
            .0
            .iter()
            .any(|values| *values != unit)
    }));
    for (key, sample) in seeded {
        let (values, remainder) = sample.values.as_chunks::<4>();
        assert!(
            remainder.is_empty() && values.iter().all(|values| *values == unit),
            "{key:?}"
        );
        assert_eq!(sample.flags, source[&key].flags);
    }
}

#[test]
fn seeding_admits_unselected_array_headers_from_the_held_store() {
    let root = tempfile::tempdir().unwrap();
    let source = tempfile::tempdir().unwrap();
    let store = fixture(root.path(), "ms_trial.ps.zarr");
    let small = fixture(source.path(), "ms_trial.ps.zarr");
    let access = request(0..8, usize::MAX);
    let small_bytes = open_update(&small, &OpenOptions::default(), &[create_model()])
        .unwrap()
        .write_bytes(&access, &[0])
        .unwrap();

    copy_dir(&small.join("ms_trial_0"), &store.join("ms_trial_1"));
    let header = store.join("ms_trial_1/VISIBILITY/zarr.json");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&header).unwrap()).unwrap();
    let extra_bytes = 1 << 20;
    document["attributes"]["provenance"] = serde_json::Value::String("a".repeat(extra_bytes));
    fs::write(&header, serde_json::to_vec(&document).unwrap()).unwrap();

    let session = open_update(&store, &OpenOptions::default(), &[create_model()]).unwrap();
    let held = root.path().join("held.ps.zarr");
    fs::rename(&store, &held).unwrap();
    let bytes = session.write_bytes(&access, &[0]).unwrap();
    assert!(
        bytes >= small_bytes + extra_bytes,
        "{bytes} vs {small_bytes}"
    );
    assert!(!held.join("ms_trial_1/VISIBILITY_MODEL").exists());
}
