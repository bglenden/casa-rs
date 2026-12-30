// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_coordinates::{CoordinateSystem, LinearCoordinate};

#[test]
fn a_linear_coordinate_keeps_its_scale_and_reference_through_a_record() {
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(
        LinearCoordinate::new(1, vec!["offset".into()], vec!["m".into()])
            .with_reference_pixel(vec![2.0])
            .with_reference_value(vec![10.0])
            .with_increment(vec![-3.0]),
    );
    let restored = CoordinateSystem::from_record(&coordinates.to_record()).unwrap();
    assert_eq!(restored.to_world(&[5.0]).unwrap(), vec![1.0]);
    assert_eq!(restored.to_pixel(&[1.0]).unwrap(), vec![5.0]);
}

#[test]
fn inverse_spectral_columns_keep_axis_units_and_strided_sample_order() {
    use casa_coordinates::SpectralCoordinate;
    use casa_core::measures::frequency::FrequencyRef;
    use ndarray::{array, s};

    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(
        SpectralCoordinate::new(FrequencyRef::LSRK, 1415.0, 0.125, 2.25, 1420.0)
            .with_unit("MHz")
            .with_linear_transform(-2.0)
            .unwrap(),
    );
    coordinates.add_coordinate(
        SpectralCoordinate::from_channel_frequencies(
            FrequencyRef::LSRK,
            vec![1450e6, 1443e6, 1442e6, 1420e6],
            1420e6,
        )
        .unwrap(),
    );
    let world = array![[1414.5, 1415.0, 1415.25], [1431e6, 1443e6, 1457e6]];
    let pixels = coordinates
        .to_pixel_columns(world.slice(s![.., ..;-1]))
        .unwrap();
    assert_eq!(pixels, array![[1.25, 2.25, 4.25], [-1.0, 1.0, 2.5]]);
}

fn polarized_sky(pc: ndarray::Array2<f64>) -> CoordinateSystem {
    use casa_coordinates::{
        DirectionCoordinate, Projection, ProjectionType, StokesCoordinate, StokesType,
    };
    use casa_core::measures::direction::DirectionRef;

    let mut system = CoordinateSystem::new();
    system.add_coordinate(
        DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::TAN),
            [0.0; 2],
            [-0.01, 0.02],
            [5.0, 8.0],
        )
        .with_pc_matrix(pc),
    );
    system.add_coordinate(StokesCoordinate::new(vec![
        StokesType::V,
        StokesType::I,
        StokesType::Q,
    ]));
    system
}

#[test]
fn inverse_sky_columns_keep_polarization_and_rotated_tangent_plane_together() {
    use ndarray::{array, s};

    let system = polarized_sky(array![[0.0, -1.0], [1.0, 0.0]]);
    let samples = array![[0.1_f64, -0.25, 0.04], [0.2, 0.0, -0.05], [1.0, 4.0, 2.0]];
    let world = samples.slice(s![.., ..;-1]);
    let pixels = system.to_pixel_columns(world).unwrap();
    assert_eq!(pixels.row(2), array![2.0, 0.0, 1.0]);
    // At the equator the tangent plane is (tan(lon), tan(lat)/cos(lon)).
    for (sky, pixel) in world.columns().into_iter().zip(pixels.columns()) {
        let x = 5.0 + sky[1].tan() / sky[0].cos() / 0.02;
        let y = 8.0 + sky[0].tan() / 0.01;
        assert!((pixel[0] - x).abs() < 1e-12);
        assert!((pixel[1] - y).abs() < 1e-12);
    }
}

#[test]
fn singular_sky_columns_do_not_hide_a_later_projection_error() {
    use casa_coordinates::CoordinateError;
    use ndarray::array;

    let system = polarized_sky(array![[1.0, 1.0], [1.0, 1.0]]);
    let visible = array![[0.0, 0.1], [0.0, 0.2], [1.0, 4.0]];
    assert!(matches!(
        system.to_pixel_columns(visible.view()),
        Err(CoordinateError::SingularTransform(_))
    ));
    let pixels = system.to_pixel_columns_or_nan(visible.view()).unwrap();
    assert!(
        pixels
            .row(0)
            .iter()
            .chain(pixels.row(1))
            .all(|p| p.is_nan())
    );
    assert_eq!(pixels.row(2), array![1.0, 0.0]);
    let mixed = array![[0.0, std::f64::consts::PI], [0.0, 0.0], [1.0, 4.0]];
    assert!(matches!(
        system.to_pixel_columns_or_nan(mixed.view()),
        Err(CoordinateError::ConversionFailed(_))
    ));
}

#[test]
fn direction_cosines_preserve_the_spectral_conversion_on_restore() {
    use casa_coordinates::SpectralCoordinate;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame};
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let frame = MeasFrame::new()
        .with_direction(MDirection::from_angles(
            std::f64::consts::FRAC_PI_2,
            0.0,
            DirectionRef::J2000,
        ))
        .with_position(MPosition::new_itrf(6_370_000.0, 0.0, 0.0))
        .with_epoch(MEpoch::from_mjd(50919.0, EpochRef::UTC));
    let mut system = CoordinateSystem::new();
    system.add_coordinate(
        SpectralCoordinate::new(FrequencyRef::BARY, 1.415e9, 1000.0, 0.0, 1.420405751786e9)
            .with_conversion(FrequencyRef::LSRK, frame),
    );
    let mut record = system.to_record();
    let check = |record: &RecordValue| {
        let restored = CoordinateSystem::from_record(record).unwrap();
        // CASA 6.7.6.14 coordsys.toworld at pixel zero for either representation.
        let hz = 1_415_081_738.649_56;
        assert!((restored.to_world(&[0.0]).unwrap()[0] - hz).abs() < 1e-5);
        assert!(restored.to_pixel(&[hz]).unwrap()[0].abs() < 1e-8);
    };
    check(&record);
    let mut direction = &mut record;
    for key in ["spectral0", "conversion", "direction"] {
        let Some(Value::Record(child)) = direction.get_mut(key) else {
            panic!("missing {key}")
        };
        direction = child;
    }
    for (key, component) in [("m0", 0.0), ("m1", 1.0), ("m2", 0.0)] {
        let quantity = RecordValue::new(vec![
            RecordField::new("unit", ScalarValue::String(String::new()).into()),
            RecordField::new("value", ScalarValue::Float64(component).into()),
        ]);
        direction.upsert(key, quantity.into());
    }
    check(&record);
}

#[test]
fn mapped_world_columns_keep_hidden_pixels_and_public_axis_order() {
    use casa_coordinates::{StokesCoordinate, StokesType};
    use ndarray::{array, s};

    let mut system = CoordinateSystem::new();
    system.add_coordinate(
        LinearCoordinate::new(2, Vec::new(), Vec::new())
            .with_pc_matrix(array![[2., 1.], [-1., 3.]]),
    );
    system.add_coordinate(StokesCoordinate::new(vec![StokesType::I, StokesType::Q]));
    system.remove_pixel_axis(1, 4.).unwrap();
    system.transpose_axes(&[1, 2, 0], &[1, 0]).unwrap();
    let pixels = array![[0., 1., 0.], [2., 3., -1.]];
    let world = system
        .to_world_columns(pixels.slice(s![.., ..;-1]))
        .unwrap();
    assert_eq!(world, array![[13., 9., 10.], [1., 2., 1.], [2., 10., 8.]]);
    assert!(world.view().reversed_axes().is_standard_layout());
}

#[test]
fn mixed_inputs_follow_local_axes_after_independent_permutations() {
    use casa_coordinates::CoordinateError;
    use ndarray::array;

    let mut system = CoordinateSystem::new();
    system.add_coordinate(
        LinearCoordinate::new(2, Vec::new(), Vec::new())
            .with_pc_matrix(array![[2., 1.], [-1., 3.]]),
    );
    system.add_coordinate(LinearCoordinate::new(1, Vec::new(), Vec::new()));
    let world = [7., 0., 14.];
    let pixel = [0., 5., 0.];
    // Invert (7, 0) at the reference, then retain the supplied second pixel.
    let axes = [true, false, true];
    assert_eq!(
        system.pixels_from_mixed(&world, &pixel, &axes).unwrap(),
        [3., 5., 14.]
    );
    system.transpose_axes(&[0, 1, 2], &[2, 1, 0]).unwrap();
    assert_eq!(
        system.pixels_from_mixed(&world, &pixel, &axes).unwrap(),
        [14., 5., 3.]
    );
    for (flags, reason) in [
        ([true, false, false], "duplicate pixel/world axes"),
        (
            [false, false, true],
            "each axis must be either pixel or world",
        ),
    ] {
        assert!(matches!(
            system.pixels_from_mixed(&world, &pixel, &flags),
            Err(CoordinateError::ConversionFailed(message)) if message.ends_with(reason)
        ));
    }
}
