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
