// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_ms::MeasurementSet;

use super::*;

#[test]
fn a_standardstman_data_column_can_seed_an_independently_tiled_model() {
    check_independent_model(DataManagerKind::StandardStMan, "StandardStMan");
}

#[test]
fn legacy_data_can_seed_an_independently_tiled_model() {
    check_independent_model(DataManagerKind::StManAipsIO, "StManAipsIO");
    check_independent_model(DataManagerKind::IncrementalStMan, "IncrementalStMan");
}

fn relayout_data(path: &std::path::Path, manager: DataManagerKind) {
    use casa_tables::{ColumnBinding, Table, TableOptions};
    let mut main = Table::open(TableOptions::new(path)).unwrap();
    main.rows().unwrap();
    main.prepare_write()
        .save_with_bindings(
            TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan),
            &std::collections::HashMap::from([(
                "DATA".to_string(),
                ColumnBinding {
                    data_manager: manager,
                    tile_shape: None,
                },
            )]),
        )
        .unwrap();
}

fn check_independent_model(manager: DataManagerKind, expected_manager: &str) {
    let root = tempfile::tempdir().expect("root");
    let path = fixture(root.path(), "ms_trial.ms");
    relayout_data(&path, manager);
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
        manager.dm_type == expected_manager && manager.columns.iter().any(|column| column == "DATA")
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
    check_corrected_seed(DataManagerKind::StandardStMan);
}

#[test]
fn incremental_data_seeds_corrected_values_alongside_a_new_model() {
    check_corrected_seed(DataManagerKind::IncrementalStMan);
}

#[test]
fn aipsio_data_seeds_corrected_values_alongside_a_new_model() {
    check_corrected_seed(DataManagerKind::StManAipsIO);
}

fn check_corrected_seed(manager: DataManagerKind) {
    let root = tempfile::tempdir().expect("root");
    let path = fixture(root.path(), "ms_trial.ms");
    relayout_data(&path, manager);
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
fn existing_standardstman_scratch_columns_keep_unselected_values() {
    let root = tempfile::tempdir().expect("root");
    let path = fixture(root.path(), "ms_trial.ms");
    let targets = ["corrected", "model"].map(|group| UpdateTarget {
        create: true,
        ..UpdateTarget::new(group, WritableRole::Visibilities)
    });
    let session = open_update(&path, &OpenOptions::default(), &targets).expect("seed session");
    let prior = [Complex32::new(5.0, -1.0), Complex32::new(0.5, -2.0)];
    pass(&session, &request(0..8, 1 << 20), &[0, 1], |batch| {
        prior
            .iter()
            .map(|&value| Owned::Visibilities(Array3::from_elem(batch.shape(), value)))
            .collect()
    })
    .expect("fill both scratch columns");
    drop(session);
    relayout(&path, &[], DataManagerKind::StandardStMan);

    let base = read(&path, "base", 0..8);
    let selected = ["CORRECTED_DATA", "MODEL_DATA"];
    let opened = MeasurementSet::open(&path).expect("reopen MAIN");
    let managers = opened.main_table().data_manager_info();
    for column in selected {
        assert!(managers.iter().any(|manager| {
            manager.dm_type == "StandardStMan" && manager.columns.iter().any(|name| name == column)
        }));
    }
    drop(opened);

    let patch = [Complex32::new(-2.0, 3.0), Complex32::new(0.25, 0.75)];
    let targets =
        ["corrected", "model"].map(|group| UpdateTarget::new(group, WritableRole::Visibilities));
    let session = open_update(&path, &OpenOptions::default(), &targets).expect("update session");
    pass(&session, &request(1..2, 1 << 20), &[0, 1], |batch| {
        patch
            .iter()
            .map(|&value| Owned::Visibilities(Array3::from_elem(batch.shape(), value)))
            .collect()
    })
    .expect("patch an existing channel in both scratch columns");
    drop(session);
    assert_eq!(read(&path, "base", 0..8), base);
    for (index, group) in ["corrected", "model"].into_iter().enumerate() {
        for sample in read(&path, group, 0..8).values() {
            let mut expected = [prior[index]; 32];
            expected[4..8].fill(patch[index]);
            assert_eq!(sample.values, expected);
        }
    }
}

fn mixed_standard_data(root: &std::path::Path) -> (std::path::PathBuf, Vec<i32>) {
    use casa_core::{ArrayValue, ScalarValue, Value};
    use casa_ms::SubtableId;
    use casa_simulation::synthetic::{
        ObservationRequest, PolarizationBasis, generate_unflagged, tutorial_vla_a_antennas,
    };
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let path = root.join("mixed-standard.ms");
    let mut antennas = tutorial_vla_a_antennas();
    antennas.truncate(4);
    let mut spec = ObservationRequest::vla_ppdisk(root.join("unused.fits"), &path, antennas);
    spec.duration_seconds = 6.0;
    spec.integration_seconds = 2.0;
    spec.predict_model = false;
    spec.polarization_setup.correlation_count = 4;
    spec.polarization_setup.basis = PolarizationBasis::Circular;
    spec.spectral_windows[0].channel_count = 3;
    let mut wide = spec.spectral_windows[0].clone();
    wide.name = "wide".into();
    wide.channel_count = 7;
    spec.spectral_windows.push(wide);
    generate_unflagged(&spec).expect("two-window source");

    let mut ms = MeasurementSet::open(&path).expect("open");
    let polarizations = ms.subtable_mut(SubtableId::Polarization).unwrap();
    let alternate_id = polarizations.row_count() as i32;
    let mut alternate = polarizations.row_accessor().row(0).unwrap().clone();
    alternate.upsert(
        "CORR_TYPE".to_string(),
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![6, 5, 7, 8]).unwrap(),
        )),
    );
    alternate.upsert(
        "CORR_PRODUCT".to_string(),
        Value::Array(ArrayValue::Int32(
            ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vec![0, 1, 0, 0, 1, 0, 1, 1]).unwrap(),
        )),
    );
    polarizations.add_row(alternate).unwrap();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .column_accessor_mut("POLARIZATION_ID")
        .unwrap()
        .set(1, Value::Scalar(ScalarValue::Int32(alternate_id)))
        .unwrap();
    let rows: Vec<_> = (0..ms.row_count()).collect();
    let mut descriptions = Vec::new();
    for &row in &rows {
        let main = ms.main_table_mut();
        let Some(Value::Scalar(ScalarValue::Int32(description))) = main
            .column_accessor("DATA_DESC_ID")
            .unwrap()
            .get(row)
            .unwrap()
        else {
            panic!("missing data description at row {row}");
        };
        descriptions.push(*description);
        let channels = [3, 7][*description as usize];
        let values = ArrayD::from_shape_fn(IxDyn(&[4, channels]), |index| {
            Complex32::new((row + index[1]) as f32, index[0] as f32)
        });
        main.column_accessor_mut("DATA")
            .unwrap()
            .set(row, Value::Array(ArrayValue::Complex32(values)))
            .unwrap();
    }
    assert!(
        descriptions
            .windows(2)
            .filter(|pair| pair[0] != pair[1])
            .count()
            > 1
    );
    ms.save().unwrap();
    drop(ms);
    relayout(&path, &[], DataManagerKind::StandardStMan);
    (path, descriptions)
}

#[test]
fn standardstman_scratch_seeding_keeps_interleaved_visibility_shapes() {
    use casa_core::ArrayValue;
    use ndarray::{ArrayD, IxDyn};

    let root = tempfile::tempdir().expect("root");
    let (path, descriptions) = mixed_standard_data(root.path());
    let targets = ["corrected", "model"].map(|group| UpdateTarget {
        create: true,
        ..UpdateTarget::new(group, WritableRole::Visibilities)
    });
    let session = open_update(&path, &OpenOptions::default(), &targets).expect("session");
    let patch = Complex32::new(-2., 3.);
    pass(&session, &request(1..2, 1 << 20), &[0, 1], |batch| {
        vec![
            Owned::Visibilities(Array3::from_elem(batch.shape(), patch)),
            Owned::Visibilities(Array3::from_elem(batch.shape(), patch)),
        ]
    })
    .expect("seed both shapes and patch one channel of the first window");
    let correlations: Vec<_> = session
        .observation()
        .catalogue()
        .partitions
        .iter()
        .map(|entry| entry.correlations.clone())
        .collect();
    assert_ne!(correlations[0], correlations[1]);
    drop(session);

    let ms = MeasurementSet::open(&path).unwrap();
    let rows: Vec<_> = (0..descriptions.len()).collect();
    let all_cells = |name| {
        ms.main_table()
            .column_accessor(name)
            .unwrap()
            .array_cells_owned_uncached(&rows)
            .unwrap()
    };
    let (data, corrected, model) = (
        all_cells("DATA"),
        all_cells("CORRECTED_DATA"),
        all_cells("MODEL_DATA"),
    );
    for (row, &description) in descriptions.iter().enumerate() {
        let channels = [3, 7][description as usize];
        let original =
            |index: ndarray::IxDyn| Complex32::new((row + index[1]) as f32, index[0] as f32);
        for (column, expected) in [
            (
                &data,
                ArrayD::from_shape_fn(IxDyn(&[4, channels]), &original),
            ),
            (
                &corrected,
                ArrayD::from_shape_fn(IxDyn(&[4, channels]), |index| {
                    if description == 0 && index[1] == 1 {
                        patch
                    } else {
                        original(index)
                    }
                }),
            ),
            (
                &model,
                ArrayD::from_shape_fn(IxDyn(&[4, channels]), |index| {
                    if description == 0 && index[1] == 1 {
                        patch
                    } else {
                        casa_ms::schema::main_table::initial_model_visibility(
                            correlations[description as usize][index[0]].casacore_code(),
                        )
                    }
                }),
            ),
        ] {
            assert_eq!(column[row], Some(ArrayValue::Complex32(expected)));
        }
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
