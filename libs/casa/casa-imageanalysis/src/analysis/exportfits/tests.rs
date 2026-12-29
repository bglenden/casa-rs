// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_coordinates::{
    DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate, StokesCoordinate,
    StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_images::ImageHistoryEntry;

#[test]
fn export_axis_plan_places_spectral_before_stokes_when_stokeslast() {
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [1.0, 0.5],
        [-1.0e-6, 1.0e-6],
        [4.0, 5.0],
    ));
    coordinates.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    coordinates.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        372.0e9,
        1.0e6,
        0.0,
        372.0e9,
    ));

    let plan = ExportAxisPlan::build(
        &coordinates,
        &[10, 11, 1, 7],
        false,
        false,
        true,
        false,
        false,
    )
    .unwrap();
    assert_eq!(plan.kept_orig_axes, vec![0, 1, 3, 2]);
    assert_eq!(plan.output_shape, vec![10, 11, 7, 1]);
    let base_header = try_to_fits_header(&coordinates, &[10, 11, 1, 7]).unwrap();
    let keywords = build_export_keywords(&coordinates, &base_header, &plan, false, false, None)
        .unwrap()
        .into_iter()
        .collect::<HashMap<_, _>>();
    assert_eq!(
        keywords.get("CTYPE3"),
        Some(&FitsValue::String("FREQ".to_string()))
    );
    assert_eq!(
        keywords.get("CTYPE4"),
        Some(&FitsValue::String("STOKES".to_string()))
    );
}

#[test]
fn wrap_history_utf8_bytes_and_write_fits_logical_key() {
    let accented = "a".repeat(71) + "éb";
    let chunks = wrap_fits_history_text(&accented);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0], "a".repeat(71));
    assert_eq!(chunks[1], ">éb");
    assert!(chunks.iter().all(|c| c.len() <= 72));

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("logical.fits");
    let desc = ImageDescription {
        data_type: FitsImageType::Float,
        dimensions: &[2, 2],
    };
    {
        let mut fits = FitsFile::create(&path)
            .with_custom_primary(&desc)
            .open()
            .unwrap();
        let hdu = fits.primary_hdu().unwrap();
        write_fits_key(&hdu, &mut fits, "FLAGT", &FitsValue::Logical(true)).unwrap();
        write_fits_key(&hdu, &mut fits, "FLAGF", &FitsValue::Logical(false)).unwrap();
        write_history_cards(
            &mut fits,
            &[
                ImageHistoryEntry {
                    time_mjd_seconds: -1.0,
                    priority: String::new(),
                    location: String::new(),
                    message: "line1\nline2".to_string(),
                },
                ImageHistoryEntry {
                    time_mjd_seconds: 5_000_000_000.0,
                    priority: "WARN".to_string(),
                    location: "multi".to_string(),
                    message: accented,
                },
            ],
        )
        .unwrap();
        hdu.write_image(&mut fits, &[0.0_f32; 4]).unwrap();
    }
    let raw = fs::read(&path).unwrap();
    let text = String::from_utf8_lossy(&raw);
    assert!(text.contains("FLAGT   =                    T"));
    assert!(text.contains("FLAGF   =                    F"));
    let entries = casa_images::image_history_entries(&path).unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].message, "line1");
    assert_eq!(entries[1].message, "line2");
    assert_eq!(entries[2].location, "::multi");
    // CFITSIO `ffphis` scrubs non-ASCII FITS card bytes (`é` -> `"  "`) while keeping pairing intact.
    assert_eq!(entries[2].message, format!("{}  b", "a".repeat(71)));
}

#[test]
fn singleton_stokes_move_reuses_the_offset_cube_and_aligns_a_strided_mask() {
    use ndarray::{ShapeBuilder, s};

    let shape = [3, 2, 1, 4];
    let data = ArrayD::from_shape_vec(
        IxDyn(&[3, 2, 1, 5]).f(),
        (0..30).map(|i| i as f32).collect(),
    )
    .unwrap()
    .slice_move(s![.., .., .., 1..])
    .into_dyn();
    let source = data.as_ptr();
    let mask = ArrayD::from_shape_fn(IxDyn(&shape), |i| (i[0], i[1], i[3]) != (1, 0, 2));
    let prepared =
        prepare_export_pixels(data, Some(mask), &[0, 1, 3, 2], &shape, -32, 0., -1.).unwrap();
    let PreparedPixels::FloatArray(output) = prepared else {
        panic!("moving a singleton should retain the original allocation");
    };
    assert_eq!(output.as_ptr(), source);
    let pixels = output.as_slice_memory_order().unwrap();
    assert_eq!(pixels.len(), 24);
    for (i, &value) in pixels.iter().enumerate() {
        if i == 13 {
            assert!(value.is_nan());
        } else {
            assert_eq!(value, (i + 6) as f32);
        }
    }
}

#[test]
fn integer_export_keeps_blanks_with_pixels_across_a_real_plane_swap() {
    use ndarray::ShapeBuilder;

    let shape = [2, 2, 2, 3];
    let data = ArrayD::from_shape_vec(IxDyn(&shape).f(), (0..24).map(f64::from).collect()).unwrap();
    let mask = ArrayD::from_shape_fn(IxDyn(&shape).f(), |i| {
        (i[0], i[1], i[2], i[3]) != (1, 0, 1, 0)
    });
    let prepared =
        prepare_export_pixels(data, Some(mask), &[0, 1, 3, 2], &shape, 16, -32767., 32767.)
            .unwrap();
    let PreparedPixels::Short(output) = prepared else {
        panic!("expected 16-bit samples");
    };
    assert_eq!(output.blank, Some(-32768));
    assert_eq!(
        output.pixels,
        [
            0, 1, 2, 3, 8, 9, 10, 11, 16, 17, 18, 19, 4, -32768, 6, 7, 12, 13, 14, 15, 20, 21, 22,
            23
        ]
    );
}

#[test]
fn export_rejects_a_mask_that_does_not_match_the_pixel_axes() {
    let data = ArrayD::<f32>::zeros(IxDyn(&[3, 2, 1]));
    let mask = ArrayD::from_elem(IxDyn(&[3, 2]), true);
    assert!(matches!(
        prepare_export_pixels(data, Some(mask), &[0, 1], &[3, 2, 1], -32, 0., -1.),
        Err(ImageError::ShapeMismatch { .. })
    ));
}
