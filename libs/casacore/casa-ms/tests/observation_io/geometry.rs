// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ops::ControlFlow;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::observation_io::{
    Msv4Observation, ObservationError, OpenOptions, visit_stored_uvw, visit_stored_uvw_until,
};
use casa_tables::{
    ColumnSchema, DataManagerKind, Table, TableError, TableOptions, TableSchema, TableWriteLock,
};
use zarrs::array::{Array, ArraySubset};
use zarrs::filesystem::FilesystemStore;

use super::fixture;

#[test]
fn stored_msv2_uvw_visits_flagged_rows_across_an_admitted_batch_boundary() {
    let root = tempfile::tempdir().unwrap();
    let path = fixture(root.path(), "ms_trial.ms");
    let mut ms = MeasurementSet::open(&path).unwrap();
    ms.main_table_mut()
        .cell_accessor_mut(0, "FLAG_ROW")
        .unwrap()
        .set(Value::Scalar(ScalarValue::Bool(true)))
        .unwrap();
    ms.save().unwrap();

    let rows: Vec<_> = (0..ms.main_table().row_count()).collect();
    let expected: Vec<[f64; 3]> = ms
        .main_table()
        .column_accessor("UVW")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap()
        .into_iter()
        .map(|cell| match cell {
            Some(ArrayValue::Float64(values)) => values.as_slice().unwrap().try_into().unwrap(),
            _ => panic!("a defined UVW triple"),
        })
        .collect();
    drop(ms);

    let mut total = 0;
    visit_stored_uvw(
        &path,
        usize::MAX,
        &mut |bytes| {
            total = total.max(bytes);
            Ok(())
        },
        &mut |_| {},
    )
    .unwrap();

    let mut actual = Vec::new();
    assert_eq!(write_attempt(&path), Some(70));
    visit_stored_uvw(&path, total - 1, &mut |_| Ok(()), &mut |uvw| {
        if actual.is_empty() {
            assert_eq!(
                write_attempt(&path),
                Some(71),
                "a writer entered a live UVW survey"
            );
        }
        actual.push(uvw)
    })
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(write_attempt(&path), Some(70));
    assert!(matches!(
        visit_stored_uvw(
            &path,
            1,
            &mut |_| panic!("unadmitted grant"),
            &mut |_| panic!("unadmitted read")
        ),
        Err(ObservationError::OverBudget { budget: 1, .. })
    ));
}

#[test]
fn stored_msv2_uvw_reads_indirect_vectors_only_after_admitting_their_extent() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("indirect.ms");
    let uvw = ColumnSchema::array_variable("UVW", PrimitiveType::Float64, Some(1));
    let mut main = Table::with_schema(TableSchema::new(vec![uvw]).unwrap());
    let expected = [[3.0, 2.0, -1.0], [0.0, -2.0, 5.0]];
    for triple in expected {
        let cell = ndarray::arr1(&triple).into_dyn();
        main.add_row(RecordValue::new(vec![RecordField::new(
            "UVW",
            Value::Array(ArrayValue::Float64(cell)),
        )]))
        .unwrap();
    }
    main.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    drop(main);
    // A large, shared manager does not enlarge the UVW cell or its reader
    // workspace. Sparse trailing storage gives a small, valid test fixture.
    std::fs::OpenOptions::new()
        .write(true)
        .open(path.join("table.f0"))
        .unwrap()
        .set_len(300 << 20)
        .unwrap();
    let budget = 4 << 20;

    let mut grants = Vec::new();
    let mut actual = Vec::new();
    visit_stored_uvw(
        &path,
        budget,
        &mut |bytes| {
            grants.push(bytes);
            Ok(())
        },
        &mut |value| actual.push(value),
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert!(grants.iter().all(|&wanted| wanted <= budget));
    let budget = grants[0];
    assert!(matches!(
        visit_stored_uvw(&path, budget, &mut |_| Ok(()), &mut |_| panic!("unadmitted UVW")),
        Err(ObservationError::OverBudget { budget: actual, .. }) if actual == budget
    ));
}

#[test]
fn an_invalid_indirect_uvw_shape_is_refused_before_delivering_the_batch() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("bad.ms");
    let uvw = ColumnSchema::array_variable("UVW", PrimitiveType::Float64, Some(1));
    let mut main = Table::with_schema(TableSchema::new(vec![uvw]).unwrap());
    for extent in [3, 1 << 20] {
        let cell = ndarray::Array1::<f64>::zeros(extent).into_dyn();
        main.add_row(RecordValue::new(vec![RecordField::new(
            "UVW",
            Value::Array(ArrayValue::Float64(cell)),
        )]))
        .unwrap();
    }
    main.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    drop(main);
    let budget = 4 << 20;
    assert!(matches!(
        visit_stored_uvw(&path, budget, &mut |_| Ok(()), &mut |_| panic!("invalid UVW batch")),
        Err(ObservationError::InvalidStore { reason }) if reason.contains("one defined Float64 triple")
    ));
}

#[test]
fn a_stopped_geometry_consumer_receives_no_more_uvw_in_either_store() {
    let root = tempfile::tempdir().unwrap();
    for name in ["ms_trial.ms", "ms_trial.ps.zarr"] {
        let path = fixture(root.path(), name);
        let mut rows = 0;
        visit_stored_uvw_until(&path, usize::MAX, &mut |_| Ok(()), &mut |_| {
            rows += 1;
            ControlFlow::Break(())
        })
        .unwrap();
        assert_eq!(rows, 1);
    }
}

const LOCK_PROBE: &str = "CASARS_TEST_UVW_WRITER_PATH";

fn write_attempt(path: &Path) -> Option<i32> {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "observation_io::geometry::independent_write_attempt",
        ])
        .env(LOCK_PROBE, path)
        .output()
        .unwrap()
        .status
        .code()
}

#[test]
fn independent_write_attempt() {
    if let Some(path) = std::env::var_os(LOCK_PROBE) {
        let code = match TableWriteLock::acquire(path, 1) {
            Ok(lock) => {
                lock.release().unwrap();
                70
            }
            Err(TableError::LockFailed { .. }) => 71,
            Err(error) => panic!("unexpected writer failure: {error}"),
        };
        std::process::exit(code);
    }
}

fn opening(path: &Path) -> (usize, usize) {
    let mut peak = 0;
    let reader = Msv4Observation::open_granted(path, &OpenOptions::default(), &mut |wanted| {
        peak = peak.max(wanted);
        Ok(())
    })
    .unwrap();
    (peak, reader.held_bytes())
}

#[test]
fn stored_msv4_uvw_follows_the_component_labels() {
    let root = tempfile::tempdir().unwrap();
    let path = fixture(root.path(), "ms_trial.ps.zarr");
    let read = || {
        let mut rows = Vec::new();
        visit_stored_uvw(&path, usize::MAX, &mut |_| Ok(()), &mut |row| {
            rows.push(row)
        })?;
        Ok::<_, ObservationError>(rows)
    };
    let original = read().unwrap();
    let storage = Arc::new(FilesystemStore::new(&path).unwrap());
    let labels = Array::open(storage, "/ms_trial_0/uvw_label").unwrap();
    let relabel = |order: [char; 3]| {
        labels
            .store_array_subset(&labels.subset_all(), order.map(|c| vec![c]).as_slice())
            .unwrap();
    };
    relabel(['v', 'w', 'u']);
    let expected: Vec<_> = original.iter().map(|&[v, w, u]| [u, v, w]).collect();
    assert_eq!(read().unwrap(), expected);

    relabel(['u', 'v', 'u']);
    assert!(
        matches!(read(), Err(ObservationError::InvalidStore { reason })
        if reason.contains("uvw_label"))
    );

    std::fs::remove_dir_all(path.join("ms_trial_0/uvw_label")).unwrap();
    assert_eq!(read().unwrap(), original);
}

#[test]
fn the_uvw_survey_releases_transient_opening_memory_before_traversing() {
    let root = tempfile::tempdir().unwrap();
    let path = fixture(root.path(), "ms_trial.ps.zarr");
    let (peak, retained) = opening(&path);
    assert!(peak > retained);
    let mut charges = Vec::new();
    let mut rows = 0;
    visit_stored_uvw(
        &path,
        peak,
        &mut |wanted| {
            charges.push(wanted);
            Ok(())
        },
        &mut |_| rows += 1,
    )
    .unwrap();
    assert_eq!(rows, 120);
    assert!(
        charges
            .windows(2)
            .any(|pair| pair[0] == peak && pair[1] == retained)
    );
}

#[cfg(unix)]
#[test]
fn stored_msv4_uvw_does_not_follow_a_processing_set_exchanged_after_opening() {
    let root = tempfile::tempdir().unwrap();
    let incoming = tempfile::tempdir_in(root.path()).unwrap();
    let path = fixture(root.path(), "ms_trial.ps.zarr");
    let replacement = fixture(incoming.path(), "ms_trial.ps.zarr");
    let storage = Arc::new(FilesystemStore::new(&replacement).unwrap());
    let uvw = Array::open(storage, "/ms_trial_0/UVW").unwrap();
    let shape = uvw.shape();
    let bogus = 1.25e8;
    uvw.store_array_subset(
        &ArraySubset::new_with_shape(shape.to_vec()),
        vec![bogus; shape.iter().product::<u64>() as usize].as_slice(),
    )
    .unwrap();
    let (_, retained) = opening(&path);
    let mut original = Vec::new();
    visit_stored_uvw(&path, usize::MAX, &mut |_| Ok(()), &mut |row| {
        original.push(row)
    })
    .unwrap();
    assert_eq!(original.len(), 120);
    assert_ne!(original[0], [bogus; 3]);

    let mut switched = false;
    let mut actual = Vec::new();
    let result = visit_stored_uvw(
        &path,
        usize::MAX,
        &mut |wanted| {
            if wanted == retained && !switched {
                std::fs::rename(&path, root.path().join("original.ps.zarr")).unwrap();
                std::fs::rename(&replacement, &path).unwrap();
                switched = true;
            }
            Ok(())
        },
        &mut |row| actual.push(row),
    );
    assert!(
        switched,
        "the path changed after opening before reading UVW"
    );
    match result {
        Ok(()) => assert_eq!(actual, original),
        Err(ObservationError::InvalidStore { reason }) => {
            assert!(reason.contains("changed"), "{reason}");
            assert!(
                actual.is_empty(),
                "nothing from the replacement is delivered"
            );
        }
        Err(error) => panic!("unexpected survey failure: {error}"),
    }
}

#[test]
fn a_wide_compressed_uvw_chunk_is_refused_before_any_triples_are_decoded() {
    let root = tempfile::tempdir().unwrap();
    let path = fixture(root.path(), "ms_trial.ps.zarr");
    let uvw_path = path.join("ms_trial_0/UVW");
    let metadata = uvw_path.join("zarr.json");
    let mut document: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&metadata).unwrap()).unwrap();
    let chunk_times: usize = 65_536;
    document["chunk_grid"]["configuration"]["chunk_shape"][0] = chunk_times.into();
    std::fs::write(metadata, serde_json::to_vec(&document).unwrap()).unwrap();
    std::fs::remove_dir_all(uvw_path.join("c")).unwrap();
    let storage = Arc::new(FilesystemStore::new(&path).unwrap());
    let uvw = Array::open(storage, "/ms_trial_0/UVW").unwrap();
    let numbers = vec![1.25_f64; chunk_times * 10 * 3];
    uvw.store_chunk(&[0, 0, 0], numbers.as_slice()).unwrap();
    drop(numbers);

    let (peak, _) = opening(&path);
    let budget = peak + (1 << 20);
    assert!(budget < chunk_times * 10 * 3 * size_of::<f64>());
    let error = visit_stored_uvw(&path, budget, &mut |_| Ok(()), &mut |_| {
        panic!("unadmitted chunk")
    })
    .unwrap_err();
    assert!(matches!(error, ObservationError::OverBudget { budget: found, .. } if found == budget));
}
