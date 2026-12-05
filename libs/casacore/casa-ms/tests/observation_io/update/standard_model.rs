// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_ms::MeasurementSet;

use super::*;

#[test]
fn a_standardstman_data_column_can_seed_an_independently_tiled_model() {
    let root = tempfile::tempdir().expect("root");
    let path = fixture(root.path(), "ms_trial.ms");
    relayout(&path, &[], DataManagerKind::StandardStMan);
    let before = read(&path, "base", 0..8);
    let target = UpdateTarget {
        create: true,
        ..UpdateTarget::new("model", WritableRole::Visibilities)
    };
    let session = open_update(&path, &OpenOptions::default(), &[target]).expect("session");
    let patch = Complex32::new(3.5, -2.0);
    let first = pass(&session, &request(1..2, 1 << 20), &[0], |batch| {
        vec![Owned::Visibilities(Array3::from_elem(batch.shape(), patch))]
    })
    .expect("write one model channel");
    let other_patch = Complex32::new(-2.0, 4.5);
    let second = pass(&session, &request(3..4, 1 << 20), &[0], |batch| {
        vec![Owned::Visibilities(Array3::from_elem(
            batch.shape(),
            other_patch,
        ))]
    })
    .expect("patch another channel without reseeding");
    assert_eq!(first.units_written, second.units_written + before.len());
    let correlations = session.observation().catalogue().partitions[0]
        .correlations
        .clone();
    assert_eq!(correlations.len(), 4);
    drop(session);

    assert_eq!(read(&path, "base", 0..8), before);
    let model = read(&path, "model", 0..8);
    assert_eq!(model.len(), before.len());
    for sample in model.values() {
        for (index, &value) in sample.values.iter().enumerate() {
            let channel = index / correlations.len();
            let correlation = correlations[index % correlations.len()];
            let expected = match channel {
                1 => patch,
                3 => other_patch,
                _ if matches!(correlation.label(), "XY" | "YX" | "RL" | "LR") => {
                    Complex32::new(0., 0.)
                }
                _ => Complex32::new(1., 0.),
            };
            assert_eq!(value, expected);
        }
    }
    let reopened = MeasurementSet::open(&path).expect("reopen MAIN");
    let managers = reopened.main_table().data_manager_info();
    assert!(managers.iter().any(|manager| {
        manager.dm_type == "StandardStMan" && manager.columns.iter().any(|column| column == "DATA")
    }));
    assert!(managers.iter().any(|manager| {
        manager.dm_type == "TiledShapeStMan" && manager.columns == ["MODEL_DATA"]
    }));
}

#[test]
fn a_packed_standardstman_model_is_refused_before_clearing_metadata() {
    let root = tempfile::tempdir().expect("root");
    let path = many_rows(root.path(), "packed-standard-data", 5, 10.0);
    as_casa_left_it(&path);
    relayout(&path, &[], DataManagerKind::StandardStMan);
    casa_tables::Table::pack_staged_multifile(&path, 4096).expect("pack MAIN");
    let before = std::fs::read(path.join("table.dat")).expect("MAIN control");
    let target = UpdateTarget {
        create: true,
        ..UpdateTarget::new("model", WritableRole::Visibilities)
    };
    let opened = open_update(&path, &OpenOptions::default(), &[target]);
    assert!(
        matches!(opened, Err(ObservationError::InvalidRequest { ref reason })
        if reason.starts_with("MODEL_DATA") && reason.contains("in place")),
        "{:?}",
        opened.map(|_| ())
    );
    assert_eq!(
        std::fs::read(path.join("table.dat")).expect("MAIN control"),
        before
    );
    let ms = MeasurementSet::open(&path).expect("reopen packed MAIN");
    let keywords = ms.main_table().keywords();
    assert!(keywords.get("SORT_COLUMNS").is_some());
    assert!(keywords.get("definedmodel_field_0").is_some());
}

#[test]
fn standardstman_data_seeds_corrected_values_alongside_a_new_model() {
    let root = tempfile::tempdir().expect("root");
    let path = fixture(root.path(), "ms_trial.ms");
    relayout(&path, &[], DataManagerKind::StandardStMan);
    let before = read(&path, "base", 0..8);
    let targets = ["corrected", "model"].map(|group| UpdateTarget {
        create: true,
        ..UpdateTarget::new(group, WritableRole::Visibilities)
    });
    let session = open_update(&path, &OpenOptions::default(), &targets).expect("session");
    let corrected = Complex32::new(-2., 3.);
    let model = Complex32::new(0.25, 0.75);
    pass(&session, &request(1..2, 1 << 20), &[0, 1], |batch| {
        vec![
            Owned::Visibilities(Array3::from_elem(batch.shape(), corrected)),
            Owned::Visibilities(Array3::from_elem(batch.shape(), model)),
        ]
    })
    .expect("stage and patch both targets");
    drop(session);
    assert_eq!(read(&path, "base", 0..8), before);
    let actual = read(&path, "corrected", 0..8);
    for (row, base) in &before {
        let mut expected = base.values.clone();
        expected[4..8].fill(corrected);
        assert_eq!(actual[row].values, expected);
    }
    for sample in read(&path, "model", 0..8).values() {
        assert_eq!(sample.values[4..8], [model; 4]);
    }
}

#[test]
fn malformed_standardstman_data_leaves_both_scratch_targets_unpublished() {
    use casa_core::{ArrayValue, Value};
    use ndarray::{ArrayD, IxDyn};

    let root = tempfile::tempdir().expect("root");
    let path = many_rows(root.path(), "malformed-standard-data", 8, 10.0);
    let mut ms = MeasurementSet::open(&path).expect("open");
    let last = ms.row_count() - 1;
    assert!(
        last >= 256,
        "the invalid row must follow the first seed batch"
    );
    ms.main_table_mut()
        .row_accessor_mut()
        .set_cell(
            last,
            "DATA",
            Value::Array(ArrayValue::Complex32(ArrayD::zeros(IxDyn(&[2, 9])))),
        )
        .expect("store a shape that disagrees with the spectral window");
    ms.save().expect("persist malformed row");
    drop(ms);
    as_casa_left_it(&path);
    relayout(&path, &[], DataManagerKind::StandardStMan);
    let control = path.join("table.dat");
    let before = std::fs::read(&control).expect("original descriptor");

    let targets = ["model", "corrected"].map(|group| UpdateTarget {
        create: true,
        ..UpdateTarget::new(group, WritableRole::Visibilities)
    });
    let session = open_update(&path, &OpenOptions::default(), &targets).expect("session");
    let access = per_times(session.observation(), request(1..2, 0), 2);
    for order in [[0, 1], [1, 0]] {
        let failure = session
            .updater(&access, &order)
            .err()
            .expect("invalid DATA");
        let message = format!("{failure:?}");
        assert!(
            message.contains(&format!("row {last}")) && message.contains("shape"),
            "{message}"
        );
        assert_eq!(std::fs::read(&control).expect("MAIN descriptor"), before);
    }
    drop(session);
    let reopened = MeasurementSet::open(&path).expect("reopen MAIN");
    let schema = reopened.main_table().schema().expect("MAIN schema");
    assert!(!schema.contains_column("MODEL_DATA"));
    assert!(!schema.contains_column("CORRECTED_DATA"));
    let metadata = reopened.main_table().keywords();
    assert!(metadata.get("SORT_COLUMNS").is_some());
    assert!(metadata.get("definedmodel_field_0").is_some());
}
