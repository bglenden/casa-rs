// SPDX-License-Identifier: LGPL-3.0-or-later
use std::path::Path;

use casa_coordinates::CoordinateSystem;
use casa_images::{RegridMethod, TempImage, fits_read::fits_section_image, get_slice};
use casa_lattices::TempStoragePolicy;
use ndarray::{ArrayD, IxDyn};

#[test]
fn short_cubic_slice_reads_a_window_and_keeps_the_outer_mask_neighbour() {
    let metadata = TempImage::new(
        vec![1; 3],
        CoordinateSystem::new(),
        TempStoragePolicy::Memory,
    )
    .unwrap();
    let image = fits_section_image(
        &[512, 4, 256],
        &metadata,
        Path::new("cube.fits"),
        |start, shape, stride| {
            // Both data and blank detection need only the line plus its cubic support.
            assert!(shape[0] <= 9 && shape[2] <= 5);
            assert_eq!((start[1], shape[1]), (3, 1));
            assert_eq!(stride, [1; 3]);
            Ok(ArrayD::from_shape_fn(IxDyn(shape), |i| {
                let x = start[0] + i[0];
                let y = start[2] + i[2];
                if (x, y) == (26, 39) {
                    f32::NAN
                } else {
                    (x * x + 2 * y * y) as f32
                }
            }))
        },
    );
    let line = get_slice(
        &image,
        &[20.25, 24.25],
        &[37.5, 37.5],
        [2, 0],
        &[0, -1, 0],
        5,
        RegridMethod::Cubic,
    )
    .unwrap();
    assert_eq!(line.mask, [true, true, true, true, false]);
    for (i, &value) in line.pixels.iter().enumerate() {
        let x = 20.25 + i as f32;
        assert_eq!(line.positions[i], [x, 37.5]);
        assert_eq!(
            value,
            if i == 4 {
                0.0
            } else {
                x * x + 2.0 * 37.5 * 37.5
            }
        );
    }
}
