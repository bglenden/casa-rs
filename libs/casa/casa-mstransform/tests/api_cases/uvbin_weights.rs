// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for weight handling in `msuvbin` and flag writeback.

use casa_core::{ArrayValue, Complex32, PrimitiveType, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_mstransform::{MsUvBinOptions, msuvbin};
use casa_tables::ColumnSchema;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

use crate::common::{NUM_CHAN, NUM_CORR, create_msexplore_fixture_ms};

#[test]
fn msuvbin_falls_back_to_weight_when_weight_spectrum_is_undefined() {
    let dir = tempdir().expect("tempdir");
    let all_undef = create_msexplore_fixture_ms(dir.path());
    let ws_def = ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2));
    {
        let mut ms = MeasurementSet::open(&all_undef).unwrap();
        ms.main_table_mut()
            .add_column(ws_def.clone(), None)
            .expect("add empty WEIGHT_SPECTRUM");
        ms.save().unwrap();
    }

    // All WEIGHT_SPECTRUM cells are undefined (None), matching mssel_test_small.ms.
    let grid_undef = dir.path().join("grid_all_undef.ms");
    let rep = msuvbin(&MsUvBinOptions {
        input_ms: all_undef,
        output_ms: grid_undef,
        imsize: [16, 16],
        cell: ["10arcsec".to_owned(), "10arcsec".to_owned()],
        ncorr: 1,
        nchan: 4,
        ..MsUvBinOptions::default()
    })
    .expect("msuvbin with all-undefined WEIGHT_SPECTRUM");
    assert!(rep.affected_cells > 0);

    // Mixed MS: row 0 undefined WEIGHT_SPECTRUM (uses WEIGHT[0]=100), row 1 defined (=12.5).
    let mixed_src_dir = dir.path().join("mixed_src");
    std::fs::create_dir_all(&mixed_src_dir).unwrap();
    let mixed = create_msexplore_fixture_ms(&mixed_src_dir);
    {
        let mut ms = MeasurementSet::open(&mixed).unwrap();
        let uvw0 = ArrayD::from_shape_vec(vec![3], vec![30.0_f64, 40.0, 0.0]).unwrap();
        let vis = |re: f32| {
            ArrayValue::Complex32(
                ArrayD::from_shape_vec(
                    IxDyn(&[NUM_CORR, NUM_CHAN]).f(),
                    vec![Complex32::new(re, 0.0); NUM_CORR * NUM_CHAN],
                )
                .unwrap(),
            )
        };
        ms.main_table_mut()
            .add_column(ws_def, None)
            .expect("add WEIGHT_SPECTRUM");
        for row in 0..4usize {
            let table = ms.main_table_mut();
            table
                .row_accessor_mut()
                .set_cell(row, "UVW", Value::Array(ArrayValue::Float64(uvw0.clone())))
                .unwrap();
            table
                .row_accessor_mut()
                .set_cell(
                    row,
                    "DATA",
                    Value::Array(vis(if row == 0 { 2.0 } else { 5.0 })),
                )
                .unwrap();
            if row >= 2 {
                table
                    .row_accessor_mut()
                    .set_cell(row, "FLAG_ROW", Value::Scalar(ScalarValue::Bool(true)))
                    .unwrap();
            }
        }
        let ws_row1 = ArrayD::from_elem(IxDyn(&[NUM_CORR, NUM_CHAN]).f(), 12.5_f32);
        ms.main_table_mut()
            .cell_accessor_mut(1, "WEIGHT_SPECTRUM")
            .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Float32(ws_row1))))
            .unwrap();
        ms.save().unwrap();
    }

    let grid_mixed = dir.path().join("grid_mixed.ms");
    msuvbin(&MsUvBinOptions {
        input_ms: mixed,
        output_ms: grid_mixed.clone(),
        imsize: [16, 16],
        cell: ["10arcsec".to_owned(), "10arcsec".to_owned()],
        ncorr: 1,
        nchan: 1,
        ..MsUvBinOptions::default()
    })
    .expect("msuvbin with mixed WEIGHT_SPECTRUM");

    let gm = MeasurementSet::open(&grid_mixed).unwrap();
    let dcol = gm
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&(0..gm.row_count()).collect::<Vec<_>>())
        .unwrap();
    let wcol = gm
        .main_table()
        .column_accessor("WEIGHT_SPECTRUM")
        .unwrap()
        .array_cells_owned(&(0..gm.row_count()).collect::<Vec<_>>())
        .unwrap();
    let mut found = None;
    for (dc, wc) in dcol.into_iter().zip(wcol) {
        if let (Some(ArrayValue::Complex32(da)), Some(ArrayValue::Float32(wa))) = (dc, wc)
            && wa[[0, 0]] > 0.0
        {
            found = Some((da[[0, 0]].re, wa[[0, 0]]));
        }
    }
    let (vis_re, weight_sum) = found.expect("non-empty binned cell");
    // ncorr=1 bins both RR (corr 0, WEIGHT=100) and LL (corr 3, WEIGHT=103): 16 ch * (203 + 25) = 3648.
    assert!(
        (weight_sum - 3648.0).abs() < 1e-4,
        "weight_sum={weight_sum}"
    );
    let expected_re = (203.0 * 2.0 + 25.0 * 5.0) / 228.0;
    assert!(
        (vis_re - expected_re).abs() < 1e-5,
        "got vis_re={vis_re} expected {expected_re}"
    );
}

#[test]
fn writeback_requires_positive_weight_on_each_input_correlation() {
    let dir = tempdir().unwrap();
    let mut options = MsUvBinOptions {
        input_ms: create_msexplore_fixture_ms(dir.path()),
        output_ms: dir.path().join("grid.ms"),
        imsize: [16, 16],
        cell: ["10arcsec".into(), "10arcsec".into()],
        ncorr: 2,
        nchan: 4,
        ..Default::default()
    };
    msuvbin(&options).unwrap();

    // CASA maps these four baselines to (8, 8) and every four channels
    // to one bin. Test the two parallel hands independently.
    let mut grid = MeasurementSet::open(&options.output_ms).unwrap();
    let mut centre = grid.main_table_mut().row_accessor_mut();
    let mut flags = ArrayD::from_elem(IxDyn(&[2, 4]).f(), false);
    flags[[0, 1]] = true;
    flags[[1, 2]] = true;
    centre
        .set_cell(8 * 16 + 8, "FLAG", Value::Array(ArrayValue::Bool(flags)))
        .unwrap();
    grid.save().unwrap();
    drop(grid);

    let mut input = MeasurementSet::open(&options.input_ms).unwrap();
    // A conflicting input spectrum does not override per-correlation WEIGHT.
    let spectrum = ArrayD::zeros(IxDyn(&[NUM_CORR, NUM_CHAN]).f());
    input
        .main_table_mut()
        .add_column(
            ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
            Some(Value::Array(ArrayValue::Float32(spectrum))),
        )
        .unwrap();
    for (row, rr, ll) in [(0, 1., 0.), (1, 0., 1.), (2, f32::NAN, -1.)] {
        let weights = ndarray::arr1(&[rr, 1., 1., ll]).into_dyn();
        input
            .main_table_mut()
            .row_accessor_mut()
            .set_cell(row, "WEIGHT", Value::Array(ArrayValue::Float32(weights)))
            .unwrap();
    }
    input.save().unwrap();
    drop(input);

    options.mode = casa_mstransform::MsUvBinMode::WriteFlagsBack;
    let report = msuvbin(&options).unwrap();
    let input = MeasurementSet::open(&options.input_ms).unwrap();
    for row in 0..4 {
        let ArrayValue::Bool(flags) = input
            .main_table()
            .row_accessor()
            .array_cell(row, "FLAG")
            .unwrap()
        else {
            panic!("expected FLAG")
        };
        for p in 0..NUM_CORR {
            for c in 0..NUM_CHAN {
                let rr = matches!(row, 0 | 3) && p == 0 && (4..8).contains(&c);
                let ll = matches!(row, 1 | 3) && p == 3 && (8..12).contains(&c);
                assert_eq!(flags[[p, c]], rr || ll, "row {row}, corr {p}, channel {c}");
            }
        }
    }
    assert_eq!(report.affected_cells, 16);
}

#[test]
fn writeback_uses_the_same_grid_edge_as_binning() {
    // For a narrow bin only the reference frequency decides whether
    // a baseline is in the grid. For a broad bin every input channel
    // maps independently, including when the reference falls outside.
    for (nchan, width, reference_hz) in [(4, "4MHz", 1_009_500_000.), (1, "200MHz", 1_099_500_000.)]
    {
        let dir = tempdir().unwrap();
        let mut options = MsUvBinOptions {
            input_ms: create_msexplore_fixture_ms(dir.path()),
            output_ms: dir.path().join("grid.ms"),
            imsize: [16, 16],
            cell: ["10arcsec".into(), "10arcsec".into()],
            ncorr: 2,
            nchan,
            start: "999.5MHz".into(),
            width: width.into(),
            ..Default::default()
        };
        let mut input = MeasurementSet::open(&options.input_ms).unwrap();
        let pixel_m = 299_792_458. / (16. * (10_f64 / 3600.).to_radians() * reference_hz);
        // The last pixel is centred 7 pixels above the origin. The
        // lowest input channel still fits at both offsets.
        for (row, (u, v)) in [(7.45, 0.), (7.53, 0.), (0., 7.45), (0., 7.53)]
            .into_iter()
            .enumerate()
        {
            let uvw = ArrayValue::from_f64_vec(vec![u * pixel_m, v * pixel_m, 0.]);
            input
                .main_table_mut()
                .row_accessor_mut()
                .set_cell(row, "UVW", Value::Array(uvw))
                .unwrap();
        }
        input.save().unwrap();
        drop(input);
        msuvbin(&options).unwrap();

        let mut grid = MeasurementSet::open(&options.output_ms).unwrap();
        for edge in [8 * 16 + 15, 15 * 16 + 8] {
            let mut flags = grid
                .main_table()
                .row_accessor()
                .array_cell(edge, "FLAG")
                .unwrap()
                .clone();
            let ArrayValue::Bool(mask) = &mut flags else {
                panic!("expected FLAG")
            };
            assert!(!mask[[1, 0]]);
            mask[[1, 0]] = true;
            grid.main_table_mut()
                .row_accessor_mut()
                .set_cell(edge, "FLAG", Value::Array(flags))
                .unwrap();
        }
        grid.save().unwrap();
        drop(grid);

        options.mode = casa_mstransform::MsUvBinMode::WriteFlagsBack;
        msuvbin(&options).unwrap();
        let input = MeasurementSet::open(&options.input_ms).unwrap();
        for row in 0..4 {
            let ArrayValue::Bool(flags) = input
                .main_table()
                .row_accessor()
                .array_cell(row, "FLAG")
                .unwrap()
            else {
                panic!("expected FLAG");
            };
            for p in 0..NUM_CORR {
                for c in 0..NUM_CHAN {
                    let mapped = nchan == 1 || (row % 2 == 0 && c < 4);
                    assert_eq!(
                        flags[[p, c]],
                        p == 3 && mapped,
                        "{width}, row {row}, corr {p}, chan {c}"
                    );
                }
            }
        }
    }
}

#[test]
fn writeback_flags_exactly_zero_grid_weights_even_if_flag_is_clear() {
    let dir = tempdir().unwrap();
    let mut options = MsUvBinOptions {
        input_ms: create_msexplore_fixture_ms(dir.path()),
        output_ms: dir.path().join("grid.ms"),
        imsize: [16, 512],
        cell: ["10arcsec".into(), "10arcsec".into()],
        ncorr: 2,
        nchan: 4,
        start: "999.5MHz".into(),
        width: "4MHz".into(),
        ..Default::default()
    };
    // Populate two grid rows on opposite sides of a block boundary.
    let pixel_m = 299_792_458. / (512. * (10_f64 / 3600.).to_radians() * 1_009_500_000.);
    let mut input = MeasurementSet::open(&options.input_ms).unwrap();
    for (row, v) in [2., -2., 2., -2.].into_iter().enumerate() {
        let uvw = ArrayValue::from_f64_vec(vec![0., v * pixel_m, 0.]);
        input
            .main_table_mut()
            .row_accessor_mut()
            .set_cell(row, "UVW", Value::Array(uvw))
            .unwrap();
    }
    input.save().unwrap();
    drop(input);
    msuvbin(&options).unwrap();

    let mut grid = MeasurementSet::open(&options.output_ms).unwrap();
    for (v, zero) in [(258, [0, 1]), (254, [1, 0])] {
        let grid_row = v * 16 + 8;
        let ArrayValue::Bool(flags) = grid
            .main_table()
            .row_accessor()
            .array_cell(grid_row, "FLAG")
            .unwrap()
        else {
            panic!("expected FLAG");
        };
        assert!(flags.iter().all(|&flag| !flag));
        // CASA tests == 0 on the grid, unlike > 0 on the input.
        let mut weights = ArrayD::from_elem(IxDyn(&[2, 4]).f(), 1.0);
        weights[zero] = if v == 258 { -0.0 } else { 0.0 };
        weights[[0, 3]] = -1.0;
        weights[[1, 2]] = f32::NAN;
        grid.main_table_mut()
            .row_accessor_mut()
            .set_cell(
                grid_row,
                "WEIGHT_SPECTRUM",
                Value::Array(ArrayValue::Float32(weights)),
            )
            .unwrap();
    }
    grid.save().unwrap();
    drop(grid);

    options.mode = casa_mstransform::MsUvBinMode::WriteFlagsBack;
    let report = msuvbin(&options).unwrap();
    let ms = MeasurementSet::open(&options.input_ms).unwrap();
    let rows = ms.main_table().row_accessor();
    for row in 0..4 {
        let ArrayValue::Bool(flags) = rows.array_cell(row, "FLAG").unwrap() else {
            panic!("expected FLAG");
        };
        for p in 0..NUM_CORR {
            for c in 0..NUM_CHAN {
                assert_eq!(
                    flags[[p, c]],
                    if row % 2 == 0 {
                        p == 0 && (4..8).contains(&c)
                    } else {
                        p == 3 && c < 4
                    },
                    "row {row}, corr {p}, channel {c}"
                );
            }
        }
    }
    assert_eq!(report.affected_cells, 16);
}
