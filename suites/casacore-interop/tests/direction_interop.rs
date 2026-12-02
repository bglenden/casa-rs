// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_4, PI, TAU};

use casa_coordinates::{DirectionCoordinate, Projection, ProjectionType};
use casa_core::measures::direction::DirectionRef;
use casa_test_support::{casacore_oracle_available, direction_oracle::direction_to_pixel};

const INCREMENT: [f64; 2] = [-1e-4, 1e-4];
const REFERENCE_PIXEL: [f64; 2] = [50.25, 70.5];
const PIXEL_TOLERANCE: f64 = 1e-7;
const WORLD_TOLERANCE: f64 = 1e-12;
const PROJECTIONS: [ProjectionType; 4] = [
    ProjectionType::CAR,
    ProjectionType::CEA,
    ProjectionType::MER,
    ProjectionType::SFL,
];

fn coordinate(kind: ProjectionType, reference: [f64; 2]) -> DirectionCoordinate {
    let projection = if kind == ProjectionType::CEA {
        Projection::with_parameters(kind, vec![0.75])
    } else {
        Projection::new(kind)
    };
    DirectionCoordinate::new(
        DirectionRef::J2000,
        projection,
        reference,
        INCREMENT,
        REFERENCE_PIXEL,
    )
}

fn oracle_pixel(
    coordinate: &DirectionCoordinate,
    reference: [f64; 2],
    world: [f64; 2],
) -> [f64; 2] {
    let projection = coordinate.projection();
    direction_to_pixel(
        &projection.projection_type().to_string(),
        projection.parameters(),
        reference,
        INCREMENT,
        REFERENCE_PIXEL,
        world,
    )
    .unwrap_or_else(|error| {
        panic!("{projection:?}, reference {reference:?}, world {world:?}: {error}")
    })
}

fn assert_pixel(actual: [f64; 2], expected: [f64; 2], context: impl std::fmt::Debug) {
    assert!(
        actual
            .iter()
            .zip(expected)
            .all(|(actual, expected)| (actual - expected).abs() <= PIXEL_TOLERANCE),
        "{context:?}: pixel {actual:?}, expected {expected:?}"
    );
}

#[test]
fn native_equator_projections_round_trip_against_casacore() {
    if !casacore_oracle_available() {
        eprintln!("skipping direction parity: casacore C++ is unavailable");
        return;
    }

    for kind in PROJECTIONS {
        for declination in [-1.2, -0.4, 0.0, 0.4, 1.2] {
            let reference = [5.2, declination];
            let coordinate = coordinate(kind, reference);
            for [dx, dy] in [
                [0.0, 0.0],
                [-4.0, -3.0],
                [5.5, -2.0],
                [-2.0, 7.0],
                [4.0, 5.0],
            ] {
                let world = [reference[0] + dx * 1e-4, reference[1] + dy * 1e-4];
                let context = (kind, reference, world);
                let oracle_pixel = oracle_pixel(&coordinate, reference, world);
                assert_pixel(
                    coordinate.world_to_pixel(world).unwrap(),
                    oracle_pixel,
                    context,
                );
                let back = coordinate.pixel_to_world(oracle_pixel).unwrap();
                assert!(
                    (back[0] - world[0]).abs() <= WORLD_TOLERANCE
                        && (back[1] - world[1]).abs() <= WORLD_TOLERANCE,
                    "{context:?}: casacore pixel {oracle_pixel:?} maps back to {back:?}"
                );
            }
        }
    }
}

#[test]
fn native_longitude_seam_agrees_with_casacore() {
    if !casacore_oracle_available() {
        eprintln!("skipping direction parity: casacore C++ is unavailable");
        return;
    }

    for kind in PROJECTIONS {
        for reference in [[0.0, FRAC_PI_4], [0.2, 1.0_f64.to_radians()]] {
            let coordinate = coordinate(kind, reference);
            let antipode = [reference[0] + PI, -reference[1]];
            assert_pixel(
                coordinate.world_to_pixel(antipode).unwrap(),
                oracle_pixel(&coordinate, reference, antipode),
                (kind, reference, antipode),
            );
        }
    }
}

#[test]
fn native_poles_agree_with_casacore() {
    if !casacore_oracle_available() {
        eprintln!("skipping direction parity: casacore C++ is unavailable");
        return;
    }

    // CAR and CEA have a defined x coordinate even at a native pole. Use
    // more than one turn of longitude to exercise the reduction modulo 360°.
    let south_reference = (-1.0_f64).to_radians();
    let south_pole = (-89.0_f64).to_radians();
    for kind in [ProjectionType::CAR, ProjectionType::CEA] {
        for (declination, world) in [
            (-FRAC_PI_4, [0.0, FRAC_PI_4]),
            (-FRAC_PI_4, [3.0 * TAU, FRAC_PI_4]),
            (-FRAC_PI_4, [PI, -FRAC_PI_4]),
            (south_reference, [PI, south_pole - 1e-6]),
            (south_reference, [PI, south_pole + 1e-6]),
        ] {
            let reference = [0.0, declination];
            let coordinate = coordinate(kind, reference);
            assert_pixel(
                coordinate.world_to_pixel(world).unwrap(),
                oracle_pixel(&coordinate, reference, world),
                (kind, reference, world),
            );
        }
    }
}

#[test]
fn exact_south_pole_has_the_same_sky_direction_across_wcslib_versions() {
    let reference = [0.0, (-1.0_f64).to_radians()];
    let world = [PI, (-89.0_f64).to_radians()];
    for kind in [ProjectionType::CAR, ProjectionType::CEA] {
        let coordinate = coordinate(kind, reference);
        let pixel = coordinate.world_to_pixel(world).unwrap();
        // WCSLIB 8.9 selects positive 180 degrees here. WCSLIB 8.4's
        // ungrouped angle conversion selects zero at the same native pole.
        let expected_x = REFERENCE_PIXEL[0] + PI / INCREMENT[0];
        assert!(
            (pixel[0] - expected_x).abs() <= PIXEL_TOLERANCE,
            "{kind:?}: pixel longitude coordinate {} != {expected_x}",
            pixel[0],
        );
        if casacore_oracle_available() {
            let expected = oracle_pixel(&coordinate, reference, world);
            assert!((pixel[1] - expected[1]).abs() <= PIXEL_TOLERANCE);
            let back = coordinate.pixel_to_world(expected).unwrap();
            assert!(
                (back[0] - world[0]).abs() <= WORLD_TOLERANCE
                    && (back[1] - world[1]).abs() <= WORLD_TOLERANCE,
                "{kind:?}: casacore's exact native south pole maps back to {back:?}"
            );
        }
    }
}
