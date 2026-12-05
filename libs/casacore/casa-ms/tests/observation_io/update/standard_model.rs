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
