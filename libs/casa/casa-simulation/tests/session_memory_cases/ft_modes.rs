// SPDX-License-Identifier: LGPL-3.0-or-later
//! BOX kernel ownership and combined interferometer/total-power preparation.
use super::*;

#[test]
fn new_ft_modes_hold_their_preparation_and_retained_charges() {
    if !alone("ft_modes::new_ft_modes_hold_their_preparation_and_retained_charges") {
        return;
    }
    let policy = resources(BUDGET_320);
    charge_process_caches(policy.host(), policy.policy()).unwrap();
    let measures = casa_test_support::deterministic_measures_provider();
    let directory = tempfile::tempdir().unwrap();
    for n in [96, 768] {
        let model = directory.path().join(format!("{n}.image"));
        write_model_of(&model, 32, n);
        for (machine, grid) in [("ft", "box"), ("both", "sf"), ("both", "gjinc")] {
            let options = PredictionOptions {
                ftmachine: machine.into(),
                grid_function: grid.into(),
                ..PredictionOptions::default()
            };
            let ms = directory.path().join(format!("{machine}-{grid}-{n}.ms"));
            predict_through(&options, (&ms, &model, &measures), BUDGET_320, &[12.]);
            for _ in 0..MEASURED_RUNS {
                let result =
                    predict_through(&options, (&ms, &model, &measures), BUDGET_320, &[12.]);
                println!("{machine}/{grid}, {n} squared: {result:?}");
                assert!(result.beyond <= ALLOWANCE_BYTES as i64);
                assert!(result.during.heap <= result.during.admitted + ALLOWANCE_BYTES);
                assert!(result.kept.unadmitted().unsigned_abs() <= ALLOWANCE_BYTES);
            }
        }
    }
}

#[test]
fn interferometer_prediction_charges_a_spectral_cubes_tile_cache() {
    if !alone("ft_modes::interferometer_prediction_charges_a_spectral_cubes_tile_cache") {
        return;
    }
    let budget = 512 << 20;
    let policy = resources(budget);
    charge_process_caches(policy.host(), policy.policy()).unwrap();
    let measures = casa_test_support::deterministic_measures_provider();
    let directory = tempfile::tempdir().unwrap();
    let model = directory.path().join("cube.image");
    single_dish_model::write_model(&model, 32);
    let ms = directory.path().join("cube.ms");
    for options in [
        PredictionOptions::default(),
        PredictionOptions {
            ftmachine: "wproject".into(),
            w_planes: 4,
            ..PredictionOptions::default()
        },
    ] {
        predict_through(&options, (&ms, &model, &measures), budget, &[12.]);
        let result = predict_through(&options, (&ms, &model, &measures), budget, &[12.]);
        println!("{} 32-plane model: {result:?}", options.ftmachine);
        assert!(result.beyond <= ALLOWANCE_BYTES as i64, "{result:?}");
        assert!(result.during.heap <= result.during.admitted + ALLOWANCE_BYTES);
        assert!(result.kept.unadmitted().unsigned_abs() <= ALLOWANCE_BYTES);
    }
}

#[test]
fn tiled_model_header_defers_index_allocation_and_counts_it_for_reading() {
    if !alone("ft_modes::tiled_model_header_defers_index_allocation_and_counts_it_for_reading") {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let template = directory.path().join("coordinates.image");
    single_dish_model::write_model(&template, 1);
    let coordinates = PagedImage::<f32>::open(&template)
        .unwrap()
        .coordinates()
        .clone();
    let model = directory.path().join("many-small-tiles.image");
    let mut image = PagedImage::<f32>::create_with_tile_shape(
        vec![256, 256, 1, 320],
        vec![1, 1, 1, 16],
        coordinates,
        &model,
    )
    .unwrap();
    image.set_units("Jy/pixel").unwrap();
    image.save().unwrap();
    drop(image);

    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let model_header = casa_simulation::predict::SkyModel::open(&model).unwrap();
    let header_peak = PEAK.load(Ordering::Relaxed) - before;
    assert!(
        header_peak <= ALLOWANCE_BYTES,
        "header held {header_peak} bytes"
    );
    drop(model_header);

    let cache = 64 << 20;
    let header = PagedImage::<f32>::read_header(&model, cache).unwrap();
    let expected_indexes = 256 * 256 * 20 * (size_of::<i32>() + size_of::<bool>())
        + (cache / (16 * size_of::<f32>()))
            * (size_of::<usize>() + size_of::<u64>() + size_of::<bool>());
    assert_eq!(header.read_buffer_bytes, cache + expected_indexes);

    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    assert!(PagedImage::<f64>::open_with_cache(&model, cache).is_err());
    let wrong_type_peak = PEAK.load(Ordering::Relaxed) - before;
    assert!(
        wrong_type_peak <= ALLOWANCE_BYTES,
        "wrong-type open held {wrong_type_peak} bytes"
    );

    let before = LIVE.load(Ordering::Relaxed);
    let image = PagedImage::<f32>::open_with_cache(&model, cache).unwrap();
    let held = LIVE.load(Ordering::Relaxed) - before;
    println!(
        "header held {header_peak} bytes; bounded image held {held} bytes against {} cache bytes",
        header.read_buffer_bytes
    );
    assert!((held as usize).abs_diff(header.read_buffer_bytes) <= ALLOWANCE_BYTES as usize);
    drop(image);
}

#[test]
fn row_backed_model_reads_only_its_map_column() {
    if !alone("ft_modes::row_backed_model_reads_only_its_map_column") {
        return;
    }
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("row-backed.image");
    let shape = [64, 64, 1];
    let aux_shape = [2_097_152];
    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("map", PrimitiveType::Float32, shape.to_vec()),
        ColumnSchema::array_fixed("auxiliary", PrimitiveType::Float32, aux_shape.to_vec()),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "map",
                Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&shape), 1.25))),
            ),
            RecordField::new(
                "auxiliary",
                Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                    IxDyn(&aux_shape),
                    9.0,
                ))),
            ),
        ]))
        .unwrap();
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    drop(table);

    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let header = PagedImage::<f32>::read_header(&path, 0).unwrap();
    assert_eq!(header.shape, shape);
    assert_eq!(
        header.read_buffer_bytes,
        2 * shape.iter().product::<usize>() * size_of::<f32>()
    );
    let image = PagedImage::<f32>::open(&path).unwrap();
    let tile = image.get_slice(&[0, 0, 0], &[7, 8, 1]).unwrap();
    assert!(tile.iter().all(|&value| value == 1.25));
    let peak = PEAK.load(Ordering::Relaxed) - before;
    println!("row-backed image peak {peak} bytes beside an 8 MiB auxiliary column");
    assert!(peak <= header.read_buffer_bytes as u64 + ALLOWANCE_BYTES);
}
