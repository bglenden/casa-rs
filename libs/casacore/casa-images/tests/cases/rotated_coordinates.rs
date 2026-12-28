// SPDX-License-Identifier: LGPL-3.0-or-later
//! A rotated direction coordinate through an image on disk.
//!
//! casacore stores a coordinate's linear transform as the transpose of the
//! FITS PC matrix (`LinearXform`), column by column. casa-rs wrote those
//! bytes but read them back as the PC itself, so an image with a rotated
//! (non-symmetric) PC read back rotated the other way, whether casa-rs or
//! CASA wrote it. Reading CASA's world coordinates from casacore's record is
//! `casa_coordinates::direction`'s test
//! `a_casacore_record_reads_to_casas_world_coordinates`.

use casa_coordinates::{
    CoordinateModel, CoordinateSystem, DirectionCoordinate, Projection, ProjectionType,
    StokesCoordinate, StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::{ArrayValue, Value};
use casa_images::PagedImage;
use casa_tables::{Table, TableOptions};

fn rotated() -> CoordinateSystem {
    let arcsec = std::f64::consts::PI / 648_000.0;
    let (s, c) = 0.3f64.sin_cos();
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(
        DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.6, -0.4],
            [-0.2 * arcsec, 0.2 * arcsec],
            [16.0, 17.0],
        )
        .with_pc_matrix(ndarray::array![[c, -s], [s, c]]),
    );
    coordinates.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    coordinates
}

#[test]
fn a_rotated_image_reads_back_with_its_world_coordinates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotated.image");
    let coordinates = rotated();
    let mut image = PagedImage::<f32>::create(vec![33, 35, 1], coordinates.clone(), &path).unwrap();
    image.save().unwrap();
    drop(image);

    let image = PagedImage::<f32>::open(&path).unwrap();
    let (CoordinateModel::Direction(ours), CoordinateModel::Direction(written)) =
        (image.coordinates().coordinate(0), coordinates.coordinate(0))
    else {
        panic!("direction coordinates");
    };
    assert_eq!(ours.pc_matrix(), written.pc_matrix());
    for pixel in [
        [0.0, 0.0, 0.0],
        [32.0, 0.0, 0.0],
        [0.0, 34.0, 0.0],
        [10.5, 3.25, 0.0],
    ] {
        assert_eq!(
            image.coordinates().to_world(&pixel).unwrap(),
            coordinates.to_world(&pixel).unwrap(),
            "{pixel:?}"
        );
    }
}

/// The stored elements are the bytes casa-rs wrote before the fix, which
/// CASA 6.7.6 reads to casa-rs's world coordinates (checked with
/// `coordsys.toworld` on such an image, #952).
#[test]
fn the_stored_matrix_is_casacores_column_by_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotated.image");
    let mut image = PagedImage::<f32>::create(vec![33, 35, 1], rotated(), &path).unwrap();
    image.save().unwrap();
    drop(image);

    let table = Table::open(TableOptions::new(&path)).unwrap();
    let Some(Value::Record(coords)) = table.keywords().get("coords") else {
        panic!("a coords keyword");
    };
    let Some(Value::Record(direction)) = coords.get("direction0") else {
        panic!("a direction coordinate");
    };
    let Some(Value::Array(ArrayValue::Float64(matrix))) = direction.get("pc") else {
        panic!("a pc matrix");
    };
    let (s, c) = 0.3f64.sin_cos();
    // casacore's matrix is the PC transposed, [[c, s], [-s, c]] ...
    assert_eq!(
        matrix.iter().copied().collect::<Vec<_>>(),
        vec![c, s, -s, c]
    );
    // ... and read from disk column by column, the PC's rows.
    assert_eq!(matrix.as_slice_memory_order().unwrap(), &[c, -s, s, c]);
}

#[test]
fn fits_crota_follows_the_latitude_axis_in_both_readers() {
    use casa_images::fits_read::{FitsToolImport, PrimaryHdu};
    use fitsio::FitsFile;
    use fitsio::images::{ImageDescription, ImageType};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotated.fits");
    let mut file = FitsFile::create(&path)
        .with_custom_primary(&ImageDescription {
            data_type: ImageType::Float,
            dimensions: &[17, 19],
        })
        .open()
        .unwrap();
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "CTYPE1", "DEC--TAN").unwrap();
    hdu.write_key(&mut file, "CTYPE2", "RA---TAN").unwrap();
    hdu.write_key(&mut file, "CROTA2", "ignored").unwrap();
    for (name, value) in [
        ("CRPIX1", 8.125),
        ("CRPIX2", 6.75),
        ("CRVAL1", 39.5),
        ("CRVAL2", 142.125),
        ("CDELT1", -0.04),
        ("CDELT2", 0.015),
        ("CROTA1", 27.0),
    ] {
        hdu.write_key(&mut file, name, value).unwrap();
    }
    drop(file);

    let direct = PrimaryHdu::open(&path).unwrap();
    let imported = FitsToolImport::open(&path, 0, 0).unwrap();
    // The direction model takes longitude first. CASA and WCSLIB give
    // these sky coordinates at the zero-based image pixel [1, 2].
    for coords in [&direct.coordinates, imported.coordinates()] {
        let direction = coords.coordinate(0);
        assert_eq!(direction.reference_pixel(), [5.75, 7.125]);
        let world = direction.to_world(&[2.0, 1.0]).unwrap();
        assert!((world[0] - 2.476889580964491).abs() < 1e-12);
        assert!((world[1] - 0.6927660411871612).abs() < 1e-12);
    }
}
