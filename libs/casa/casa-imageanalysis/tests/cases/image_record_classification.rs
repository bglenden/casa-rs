// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_core::quanta::Quantity;
use casa_core::{Complex32, RecordValue, ScalarValue, Value};
use casa_imageanalysis::analysis::TwoPointOptions;
use casa_imageanalysis::tool::attachment::{AttachedImage, no_external_open};
use casa_imageanalysis::tool::beam_ops::{FullSetBeamRequest, set_restoring_beam_full};
use casa_imageanalysis::tool::copy::{CopyImageRequest, CopyRegion, copy_image};
use casa_imageanalysis::tool::create::{
    FromShapeRequest, PixelArrayInput, create_from_array, create_from_fits, create_from_shape,
};
use casa_imageanalysis::tool::ops_transform::two_point_correlation;
use casa_imageanalysis::tool::serialization::{image_from_record, image_to_record};
use casa_imageanalysis::tool::subimage::{SubimageRequest, extract_subimage};
use casa_imageanalysis::tool::summary::{SummaryOptions, summarize_image};
use casa_images::{ImageInfo, ImagePixelType, ImageType};
use casa_tables::{Table, TableOptions};
use fitsio::FitsFile;
use fitsio::images::{ImageDescription, ImageType as FitsDataType};
use ndarray::{ArrayD, IxDyn};

fn assert_summary_imagetype(image: &AttachedImage, expected: &str) {
    let (report, _) = summarize_image(image, &SummaryOptions::default()).unwrap();
    assert_eq!(report.imagetype, expected);
    assert!(
        report.messages[0].contains(&format!("Image quantity   : {expected}")),
        "unexpected summary header:\n{}",
        report.messages[0]
    );
}

fn record_imagetype(record: &RecordValue) -> Option<&str> {
    let Value::Record(info) = record.get("imageinfo")? else {
        return None;
    };
    match info.get("imagetype") {
        Some(Value::Scalar(ScalarValue::String(value))) => Some(value.as_str()),
        _ => None,
    }
}

fn disk_imagetype(path: &Path) -> Option<String> {
    let table = Table::open_metadata_only(TableOptions::new(path)).unwrap();
    let Some(Value::Record(info)) = table.keywords().get("imageinfo") else {
        return None;
    };
    match info.get("imagetype") {
        Some(Value::Scalar(ScalarValue::String(value))) => Some(value.clone()),
        _ => None,
    }
}

fn write_minimal_fits(path: &Path, imtype: Option<i64>) {
    let mut file = FitsFile::create(path)
        .with_custom_primary(&ImageDescription {
            data_type: FitsDataType::Float,
            dimensions: &[3, 4],
        })
        .open()
        .unwrap();
    let hdu = file.primary_hdu().unwrap();
    hdu.write_key(&mut file, "OBJECT", "fits-imtype-check")
        .unwrap();
    if let Some(code) = imtype {
        hdu.write_key(&mut file, "IMTYPE", code).unwrap();
    }
}

#[test]
fn fresh_native_images_default_to_intensity_without_writing_disk_imageinfo() {
    let dir = tempfile::tempdir().unwrap();
    for pixel_type in [
        ImagePixelType::Float32,
        ImagePixelType::Float64,
        ImagePixelType::Complex32,
        ImagePixelType::Complex64,
    ] {
        for persistent in [false, true] {
            let path = if persistent {
                dir.path().join(format!("fresh-{pixel_type:?}.im"))
            } else {
                std::path::PathBuf::new()
            };
            let outfile = path.to_str().unwrap();
            let (image, _) = create_from_shape(
                &FromShapeRequest {
                    outfile,
                    shape: vec![3, 4],
                    csys_record: None,
                    linear: false,
                    overwrite: true,
                    log: false,
                    pixel_type,
                },
                false,
                &no_external_open,
            )
            .unwrap();
            if persistent {
                let table = Table::open_metadata_only(TableOptions::new(&path)).unwrap();
                assert!(table.keywords().get("imageinfo").is_none());
            }
            let record = image_to_record(&image).unwrap();
            assert_eq!(record_imagetype(&record), Some("Intensity"));
            assert_summary_imagetype(&image, "Intensity");
            let restored_path = if persistent {
                dir.path().join(format!("restored-{pixel_type:?}.im"))
            } else {
                std::path::PathBuf::new()
            };
            let restored = image_from_record(
                &record,
                restored_path.to_str().unwrap(),
                true,
                &no_external_open,
            )
            .unwrap();
            assert_eq!(
                record_imagetype(&image_to_record(&restored).unwrap()),
                Some("Intensity")
            );
            if persistent {
                assert_eq!(disk_imagetype(&restored_path).as_deref(), Some("Intensity"));
            }
        }
    }
}

#[test]
fn structure_function_real_and_complex_preserve_explicit_undefined() {
    let dir = tempfile::tempdir().unwrap();
    for is_complex in [false, true] {
        let label = if is_complex { "complex" } else { "real" };
        let pixels = if is_complex {
            PixelArrayInput::Complex(ArrayD::from_shape_fn(IxDyn(&[4, 5]), |idx| {
                let v = (idx[0] + 2 * idx[1]) as f32;
                Complex32::new(v, -v)
            }))
        } else {
            PixelArrayInput::Float(ArrayD::from_shape_fn(IxDyn(&[4, 5]), |idx| {
                (idx[0] + 2 * idx[1]) as f32
            }))
        };
        let (source, _) = create_from_array(
            "",
            pixels,
            None,
            false,
            true,
            false,
            false,
            &no_external_open,
        )
        .unwrap();
        let sf_path = dir.path().join(format!("sf-{label}.im"));
        let sf = two_point_correlation(
            &source,
            sf_path.to_str().unwrap(),
            true,
            TwoPointOptions {
                axes: &[],
                method: "STR",
                region: None,
                mask: None,
                stretch: false,
                destination: Some(&sf_path),
            },
            None,
            &no_external_open,
        )
        .unwrap();
        assert_eq!(disk_imagetype(&sf_path).as_deref(), Some("Undefined"));
        let sf_record = image_to_record(&sf).unwrap();
        assert_eq!(record_imagetype(&sf_record), Some("Undefined"));
        assert_summary_imagetype(&sf, "Undefined");

        for persistent in [false, true] {
            let fr_path = if persistent {
                dir.path().join(format!("sf-fr-{label}.im"))
            } else {
                std::path::PathBuf::new()
            };
            let restored = image_from_record(
                &sf_record,
                fr_path.to_str().unwrap(),
                true,
                &no_external_open,
            )
            .unwrap();
            assert_eq!(
                record_imagetype(&image_to_record(&restored).unwrap()),
                Some("Undefined")
            );
            assert_summary_imagetype(&restored, "Undefined");
            if persistent {
                assert_eq!(disk_imagetype(&fr_path).as_deref(), Some("Undefined"));
            }

            let sub_path = dir.path().join(format!("sf-sub-{label}-{persistent}.im"));
            let (sub, _) = extract_subimage(
                &restored,
                &SubimageRequest {
                    outfile: sub_path.to_str().unwrap(),
                    region: None,
                    mask: None,
                    dropdeg: false,
                    overwrite: true,
                    list: false,
                    stretch: false,
                    wantreturn: true,
                    keepaxes: &[],
                },
                false,
                &no_external_open,
            )
            .unwrap();
            let sub = sub.unwrap();
            assert_eq!(
                record_imagetype(&image_to_record(&sub).unwrap()),
                Some("Undefined")
            );
            assert_eq!(disk_imagetype(&sub_path).as_deref(), Some("Undefined"));
        }

        let copy_path = dir.path().join(format!("sf-copy-{label}.im"));
        let copied = copy_image(
            &CopyImageRequest {
                method: "fromimage",
                infile: sf_path.to_str().unwrap(),
                resolved_infile: &sf_path,
                outfile: copy_path.to_str().unwrap(),
                region: CopyRegion::Record(RecordValue::default()),
                region_history: "{}".into(),
                mask: String::new(),
                mask_history: String::new(),
                dropdeg: false,
                overwrite: true,
                history: false,
            },
            None,
            &no_external_open,
        )
        .unwrap();
        assert_eq!(
            record_imagetype(&image_to_record(&copied).unwrap()),
            Some("Undefined")
        );
        assert_eq!(disk_imagetype(&copy_path).as_deref(), Some("Undefined"));

        let beam_path = dir.path().join(format!("sf-beam-{label}.im"));
        let beamed = image_from_record(
            &sf_record,
            beam_path.to_str().unwrap(),
            true,
            &no_external_open,
        )
        .unwrap();
        let empty = RecordValue::default();
        set_restoring_beam_full(
            &beamed,
            &FullSetBeamRequest {
                quantities: Some([
                    Quantity::new(4.0, "arcsec").unwrap(),
                    Quantity::new(2.0, "arcsec").unwrap(),
                    Quantity::new(20.0, "deg").unwrap(),
                ]),
                beam: &empty,
                beam_history: "{}",
                input_histories: ["'4arcsec'", "'2arcsec'", "'20deg'"],
                remove: false,
                log: false,
                channel: -1,
                polarization: -1,
                imagename: "",
                imagename_path: None,
                has_axis_args: false,
            },
            false,
        )
        .unwrap();
        assert_eq!(disk_imagetype(&beam_path).as_deref(), Some("Undefined"));
        assert_eq!(
            record_imagetype(&image_to_record(&beamed).unwrap()),
            Some("Undefined")
        );
    }
}

#[test]
fn fromrecord_classifies_absent_and_explicit_imagetype_values() {
    let (base, _) = create_from_shape(
        &FromShapeRequest {
            outfile: "",
            shape: vec![2, 3],
            csys_record: None,
            linear: false,
            overwrite: true,
            log: false,
            pixel_type: ImagePixelType::Float32,
        },
        false,
        &no_external_open,
    )
    .unwrap();
    let base_record = image_to_record(&base).unwrap();
    for (raw, expected) in [
        (None, "Intensity"),
        (Some("Undefined"), "Undefined"),
        (Some("undefined"), "Undefined"),
        (Some(""), "Intensity"),
        (Some("foo"), "Intensity"),
        (Some(" Undefined "), "Intensity"),
        (Some("SPECTRAL_INDEX"), "Intensity"),
        (Some("Velocity"), "Velocity"),
    ] {
        let mut record = base_record.clone();
        let mut info = RecordValue::default();
        if let Some(value) = raw {
            info.upsert(
                "imagetype",
                Value::Scalar(ScalarValue::String(value.into())),
            );
        }
        record.upsert("imageinfo", Value::Record(info));
        let restored = image_from_record(&record, "", true, &no_external_open).unwrap();
        assert_eq!(
            record_imagetype(&image_to_record(&restored).unwrap()),
            Some(expected),
            "raw={raw:?}"
        );
    }
    let explicit = ImageInfo {
        image_type: ImageType::Undefined,
        ..ImageInfo::default()
    };
    assert_eq!(explicit.image_type, ImageType::Undefined);
    assert_eq!(ImageInfo::default().image_type, ImageType::Intensity);
}

#[test]
fn fits_without_imtype_defaults_to_intensity_across_open_import_copy_and_record() {
    let dir = tempfile::tempdir().unwrap();
    let fits_path = dir.path().join("no_imtype.fits");
    write_minimal_fits(&fits_path, None);

    let opened = AttachedImage::open(&fits_path).unwrap();
    let open_rec = image_to_record(&opened).unwrap();
    assert_eq!(record_imagetype(&open_rec), Some("Intensity"));
    assert_summary_imagetype(&opened, "Intensity");
    let from_rec = image_from_record(&open_rec, "", true, &no_external_open).unwrap();
    assert_eq!(
        record_imagetype(&image_to_record(&from_rec).unwrap()),
        Some("Intensity")
    );

    let imp_path = dir.path().join("imported.im");
    let (imported, _) = create_from_fits(
        imp_path.to_str().unwrap(),
        &fits_path,
        0,
        -1,
        false,
        true,
        false,
        &[],
        None,
        false,
        &no_external_open,
    )
    .unwrap();
    assert_eq!(
        record_imagetype(&image_to_record(&imported).unwrap()),
        Some("Intensity")
    );
    assert_eq!(disk_imagetype(&imp_path).as_deref(), Some("Intensity"));

    let copy_path = dir.path().join("copied_fits.im");
    let copied = copy_image(
        &CopyImageRequest {
            method: "fromimage",
            infile: fits_path.to_str().unwrap(),
            resolved_infile: &fits_path,
            outfile: copy_path.to_str().unwrap(),
            region: CopyRegion::Record(RecordValue::default()),
            region_history: "{}".into(),
            mask: String::new(),
            mask_history: String::new(),
            dropdeg: false,
            overwrite: true,
            history: false,
        },
        None,
        &no_external_open,
    )
    .unwrap();
    assert_eq!(
        record_imagetype(&image_to_record(&copied).unwrap()),
        Some("Intensity")
    );
    assert_eq!(disk_imagetype(&copy_path).as_deref(), Some("Intensity"));
}
