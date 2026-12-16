// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_coordinates::Projection;
use casa_core::measures::direction::DirectionRef;
use casa_images::TempImage;
use casa_lattices::TempStoragePolicy;

#[test]
fn an_aligned_grid_crossing_zero_longitude_preserves_the_mask() {
    // The two ACA simanalyze headers round the reference independently.
    // One stores the two zero SIN parameters and the other omits them.
    let coordinates = |parameters, reference, x| {
        let mut system = CoordinateSystem::new();
        system.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::with_parameters(ProjectionType::SIN, parameters),
            reference,
            [-9.69627362219072e-7, 9.69627362219072e-7],
            [x, 8.0],
        ));
        system
    };
    let source = coordinates(vec![], [6.2831823982975, -0.6108628141296097], 8.0);
    let template = |x| RegridTemplate {
        coordinates: coordinates(vec![0.0; 2], [6.283182398297499, -0.6108628141296099], x),
        shape: vec![16, 16],
    };
    let mut low = TempImage::<f32>::new(vec![16, 16], source, TempStoragePolicy::Memory).unwrap();
    let data = ArrayD::from_shape_fn(IxDyn(&[16, 16]), |at| (at[0] + at[1]) as f32);
    low.put_slice(&data, &[0; 2]).unwrap();
    let mut mask = ArrayD::from_elem(IxDyn(&[16, 16]), true);
    mask[[6, 9]] = false;
    low.put_mask("mask0", &mask).unwrap();
    low.set_default_mask("mask0").unwrap();
    let aligned = regrid(&low, &template(8.0), RegridMethod::Linear).unwrap();
    assert_eq!(aligned.mask, mask);
    assert_eq!(aligned.data, data);
    let shifted = regrid(&low, &template(8.25), RegridMethod::Linear).unwrap();
    assert!(!shifted.mask[[7, 9]]);
    assert!((shifted.data[[8, 8]] - 15.75).abs() < 1e-5);
}
