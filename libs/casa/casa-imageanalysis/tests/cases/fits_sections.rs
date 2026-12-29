// SPDX-License-Identifier: LGPL-3.0-or-later
use casa_coordinates::{CoordinateSystem, LinearCoordinate};
use casa_imageanalysis::analysis::{SubimageOptions, SubimagePlan};
use casa_images::{TempImage, TempStoragePolicy, fits_read::fits_section_image};
use fitsio::{
    FitsFile,
    images::{ImageDescription, ImageType},
};
use ndarray::{ArrayD, IxDyn};
use std::{cell::Cell, path::Path};
#[test]
fn complex_product_reads_fits_masks_in_sections() {
    let shape = vec![1025, 1025];
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(LinearCoordinate::new(
        2,
        vec!["X".into(), "Y".into()],
        vec!["".into(); 2],
    ));
    let metadata =
        TempImage::new(vec![1, 1], coordinates.clone(), TempStoragePolicy::Memory).unwrap();
    let largest = Cell::new(0);
    let image = fits_section_image(
        &shape,
        &metadata,
        Path::new("virtual.fits"),
        |origin, extent, _| {
            largest.set(largest.get().max(extent.iter().product()));
            let mut pixels = ArrayD::from_elem(IxDyn(extent), 1.0);
            if origin == [0, 0] {
                pixels[[0, 0]] = f32::NAN;
            }
            Ok(pixels)
        },
    );
    let plan = SubimagePlan::new(
        &image,
        None,
        SubimageOptions {
            region: None,
            dropdeg: false,
            keepaxes: &[],
        },
    )
    .unwrap();
    let mut product =
        TempImage::new(shape.clone(), coordinates, TempStoragePolicy::Memory).unwrap();
    plan.make_complex_to(&image, &image, &mut product, None)
        .unwrap();
    assert!(largest.get() > 0 && largest.get() < shape.iter().product());
    let mask = product.get_named_mask("mask0").unwrap();
    assert!(!mask[[0, 0]]);
    assert_eq!(mask.iter().filter(|&&valid| !valid).count(), 1);
}

fn integer_image(input: &Path, data_type: ImageType, codes: &[i64]) -> FitsFile {
    let mut file = FitsFile::create(input)
        .with_custom_primary(&ImageDescription {
            data_type,
            dimensions: &[2, codes.len() / 2],
        })
        .open()
        .unwrap();
    let hdu = file.primary_hdu().unwrap();
    hdu.write_image(&mut file, codes).unwrap();
    hdu.write_key(&mut file, "CTYPE1", "RA---SIN").unwrap();
    hdu.write_key(&mut file, "CTYPE2", "DEC--SIN").unwrap();
    for axis in [1, 2] {
        hdu.write_key(&mut file, &format!("CRVAL{axis}"), 0.)
            .unwrap();
        hdu.write_key(&mut file, &format!("CDELT{axis}"), 0.01)
            .unwrap();
        hdu.write_key(&mut file, &format!("CRPIX{axis}"), 1.)
            .unwrap();
    }
    file
}

#[test]
fn imsubimage_masks_integer_blanks_before_fits_scaling() {
    use casa_imageanalysis::{ImsubimageRequest, imsubimage};
    use casa_images::PagedImage;

    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("scaled.fits");
    let output = tmp.path().join("cutout.im");
    let mut file = integer_image(&input, ImageType::Short, &[15, -620, 2, -301, 6, -301]);
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "BLANK", -301).unwrap();
    hdu.write_key(&mut file, "BSCALE", 0.5).unwrap();
    hdu.write_key(&mut file, "BZERO", 9.).unwrap();
    drop(file);
    imsubimage(&ImsubimageRequest {
        imagename: input,
        outfile: output.clone(),
        box_pixels: Some("0,0,1,1".into()),
        ..Default::default()
    })
    .unwrap();
    let image = PagedImage::<f32>::open(output).unwrap();
    let pixels = image.get().unwrap();
    // -620 scales to a valid -301. The raw -301 denotes a missing pixel.
    assert_eq!(pixels[[1, 0]], -301.);
    assert!(pixels[[0, 1]].is_nan());
    assert_eq!(
        image.get_named_mask("mask0").unwrap(),
        ndarray::array![[true, false], [true, true]].into_dyn()
    );
}

#[test]
fn fits_blank_equal_to_cfitsios_undefined_code_requires_an_exact_integer_match() {
    const BLANK: i64 = 1_234_554_321;
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("collision.fits");
    let mut codes = vec![15; 16_384];
    codes[8191..8194].copy_from_slice(&[BLANK, BLANK + 1, BLANK]);
    let mut file = integer_image(&input, ImageType::Long, &codes);
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "BSCALE", -2.).unwrap();
    hdu.write_key(&mut file, "BZERO", 4.).unwrap();
    drop(file);

    let read = || casa_images::read_fits_image(&input).unwrap().pixels;
    let plain = read();
    assert_eq!(plain[[8191, 0]], plain[[0, 1]]);
    assert_eq!(plain[[0, 1]], -2_469_108_736.);
    let mut file = FitsFile::edit(&input).unwrap();
    file.primary_hdu()
        .unwrap()
        .write_key(&mut file, "BLANK", BLANK)
        .unwrap();
    drop(file);
    let masked = read();
    assert!(masked[[8191, 0]].is_nan());
    assert!(masked[[1, 1]].is_nan());
    assert_eq!(masked[[0, 1]], plain[[0, 1]]);
    assert_eq!(masked[[2, 1]], -26.);
}

#[test]
fn fits_blank_collision_keeps_low_unsigned_64_bit_values() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("unsigned.fits");
    let blank = 1_234_554_321_i64;
    let codes = [i64::MIN, i64::MIN + 1, blank, blank + 1];
    let mut file = integer_image(&input, ImageType::LongLong, &codes);
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "BZERO", 1_u64 << 63).unwrap();
    hdu.write_key(&mut file, "BLANK", blank).unwrap();
    drop(file);

    let pixels = casa_images::read_fits_image(input).unwrap().pixels;
    assert_eq!(pixels[[0, 0]], 0.);
    assert_eq!(pixels[[1, 0]], 1.);
    assert!(pixels[[0, 1]].is_nan());
    assert!(pixels[[1, 1]].is_finite());
}
