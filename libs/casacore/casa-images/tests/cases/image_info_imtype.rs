// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_coordinates::FitsHeader;
use casa_core::{RecordValue, ScalarValue, Value};
use casa_images::fits_read::{FitsToolImport, image_info_from_fits_header, read_fits_image};
use casa_images::{GaussianBeam, ImageBeamSet, ImageInfo, ImageType};
use fitsio::FitsFile;
use fitsio::images::{ImageDescription, ImageType as FitsDataType};

fn write_test_fits(path: &std::path::Path, imtype: Option<i64>) {
    let mut file = FitsFile::create(path)
        .with_custom_primary(&ImageDescription {
            data_type: FitsDataType::Float,
            dimensions: &[2, 2],
        })
        .open()
        .unwrap();
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "OBJECT", "imtype-test").unwrap();
    hdu.write_key(&mut file, "CTYPE1", "RA---SIN").unwrap();
    hdu.write_key(&mut file, "CTYPE2", "DEC--SIN").unwrap();
    for (axis, cdelt) in [(1, -0.01), (2, 0.01)] {
        hdu.write_key(&mut file, &format!("CRVAL{axis}"), 0.0)
            .unwrap();
        hdu.write_key(&mut file, &format!("CRPIX{axis}"), 1.0)
            .unwrap();
        hdu.write_key(&mut file, &format!("CDELT{axis}"), cdelt)
            .unwrap();
    }
    if let Some(code) = imtype {
        hdu.write_key(&mut file, "IMTYPE", code).unwrap();
    }
}

#[test]
fn default_image_info_uses_casacore_intensity_default() {
    assert_eq!(ImageInfo::default_image_type(), ImageType::Intensity);
    assert_eq!(ImageInfo::default().image_type, ImageType::Intensity);
    assert_eq!(
        ImageInfo::default().to_record().get("imagetype"),
        Some(&Value::Scalar(ScalarValue::String("Intensity".into())))
    );
}

#[test]
fn from_record_preserves_explicit_undefined_and_defaults_other_spellings() {
    let cases = [
        (None, ImageType::Intensity),
        (Some("Undefined"), ImageType::Undefined),
        (Some("undefined"), ImageType::Undefined),
        (Some(""), ImageType::Intensity),
        (Some("foo"), ImageType::Intensity),
        (Some(" Undefined "), ImageType::Intensity),
        (Some("SPECTRAL_INDEX"), ImageType::Intensity),
        (Some("Velocity"), ImageType::Velocity),
        (Some("Spectral Index"), ImageType::SpectralIndex),
    ];
    for (raw, expected) in cases {
        let mut rec = RecordValue::default();
        if let Some(value) = raw {
            rec.upsert(
                "imagetype",
                Value::Scalar(ScalarValue::String(value.into())),
            );
        }
        let info = ImageInfo::from_record(&rec).unwrap();
        assert_eq!(info.image_type, expected, "raw={raw:?}");
    }

    let with_beam = ImageInfo {
        beam_set: ImageBeamSet::new(GaussianBeam::new(2e-5, 1e-5, 0.35)),
        image_type: ImageType::Undefined,
        object_name: "sf".into(),
    };
    let round_trip = ImageInfo::from_record(&with_beam.to_record()).unwrap();
    assert_eq!(round_trip, with_beam);
}

#[test]
fn fits_header_defaults_absent_imtype_to_intensity_and_keeps_explicit_codes() {
    let empty = FitsHeader::new();
    assert_eq!(
        image_info_from_fits_header(&empty).image_type,
        ImageType::Intensity
    );
    for (code, expected) in [
        (0, ImageType::Beam),
        (8, ImageType::SpectralIndex),
        (9, ImageType::OpticalDepth),
        (99, ImageType::Undefined),
    ] {
        let mut header = FitsHeader::new();
        header.set("IMTYPE", casa_coordinates::FitsValue::Integer(code));
        assert_eq!(
            image_info_from_fits_header(&header).image_type,
            expected,
            "code={code}"
        );
    }
}

#[test]
fn fits_readers_default_absent_imtype_to_intensity() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("plain.fits");
    write_test_fits(&plain, None);
    let spectral = dir.path().join("spectral.fits");
    write_test_fits(&spectral, Some(8));

    assert_eq!(
        read_fits_image(&plain).unwrap().image_info.image_type,
        ImageType::Intensity
    );
    let imported = FitsToolImport::open(&plain, 0, -1).unwrap();
    assert_eq!(
        imported.image_info.get("imagetype"),
        Some(&Value::Scalar(ScalarValue::String("Intensity".into())))
    );
    assert_eq!(
        read_fits_image(&spectral).unwrap().image_info.image_type,
        ImageType::SpectralIndex
    );
    let imported_spectral = FitsToolImport::open(&spectral, 0, -1).unwrap();
    assert_eq!(
        imported_spectral.image_info.get("imagetype"),
        Some(&Value::Scalar(ScalarValue::String("Spectral Index".into())))
    );
}
