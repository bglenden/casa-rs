// SPDX-License-Identifier: LGPL-3.0-or-later

//! Image metadata inspection/mutation (`imagemetadata`) and `imhistory`.

mod history;
mod tool;

pub use history::{ImhistoryMode, ImhistoryOutcome, ImhistoryRequest, imhistory};
pub use tool::{ImageMetaDataTool, MetaDataListOutcome};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::{ImheadValue, imhead};
    use casa_coordinates::defaults::coordinate_system_for_shape;
    use casa_images::{GaussianBeam, Image, ImageBeamSet, ImageInfo};

    #[test]
    fn pending_metadata_survives_a_refusal_and_flushes_once_before_a_coordinate_change() {
        use casa_core::{ScalarValue, Value};
        use casa_images::image_history_entries;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending.im");
        let shape = [8, 8];
        let coords = coordinate_system_for_shape(&shape, false);
        let mut image = Image::create(shape.to_vec(), coords, &path).unwrap();
        let mut data = ndarray::ArrayD::zeros(ndarray::IxDyn(&shape));
        data[[2, 4]] = 5.0;
        image.put_slice(&data, &[0, 0]).unwrap();
        image.save().unwrap();
        drop(image);
        let before = image_history_entries(&path).unwrap().len();
        let mut tool = ImageMetaDataTool::new();
        tool.open(&path).unwrap();
        tool.set("OBJECT", &ImheadValue::String("Mars".into()))
            .unwrap();
        tool.add("CaseTag", &ImheadValue::Int(17)).unwrap();
        tool.remove("BMAJ", None).unwrap();
        let error = tool.add("OBSERVER", &ImheadValue::Int(1)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("OBSERVER requires a string value")
        );
        assert_eq!(
            tool.get("CaseTag").unwrap(),
            Value::Scalar(ScalarValue::Int32(17))
        );
        assert!(tool.get("casetag").is_err());
        assert_eq!(
            tool.get("maxpixpos").unwrap(),
            Value::Array(casa_core::ArrayValue::from_i32_vec(vec![2, 4]))
        );
        let before_shift = tool.get("maxpos").unwrap();
        assert_ne!(imhead(&path).unwrap().object_name, "Mars");
        assert_eq!(image_history_entries(&path).unwrap().len(), before);

        tool.set("CRPIX1", &ImheadValue::Float(2.25)).unwrap();
        assert_ne!(tool.get("maxpos").unwrap(), before_shift);
        assert_eq!(
            tool.get("crpix1").unwrap(),
            Value::Scalar(ScalarValue::Float64(2.25))
        );
        assert_eq!(imhead(&path).unwrap().object_name, "Mars");
        let entries = image_history_entries(&path).unwrap();
        let added = &entries[before..];
        assert_eq!(added.len(), 3);
        assert_eq!(added[0].location, "::ImageMetaDataRW::set");
        assert!(added[0].message.starts_with("Modified OBJECT "));
        assert_eq!(added[1].location, "::ImageMetaDataRW::_setUserDefined");
        assert_eq!(added[1].message, "Added CaseTag = 17");
        assert!(added[2].message.starts_with("Modified crpix1 "));
        tool.close();
        assert_eq!(image_history_entries(&path).unwrap().len(), entries.len());
    }

    #[test]
    fn imagemetadata_roundtrip_and_imhistory_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.im");
        let shape = [8, 8, 4, 4];
        let coords = coordinate_system_for_shape(&shape, false);
        let mut img = Image::create(shape.to_vec(), coords, &path).unwrap();
        img.add_history("Initial test creation").unwrap();
        img.save().unwrap();
        drop(img);

        let mut imd = ImageMetaDataTool::new();
        imd.open(&path).unwrap();
        let list = imd.list(false).unwrap();
        assert_eq!(
            list.record.get("imtype"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::String(
                "Intensity".into()
            )))
        );

        imd.set("object", &ImheadValue::String("NGC5921".into()))
            .unwrap();
        assert_eq!(
            imd.get("object").unwrap(),
            casa_core::Value::Scalar(casa_core::ScalarValue::String("NGC5921".into()))
        );

        imd.add("custom_tag", &ImheadValue::Int(42)).unwrap();
        assert_eq!(
            imd.get("custom_tag").unwrap(),
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(42))
        );
        imd.remove("custom_tag", None).unwrap();
        assert!(imd.get("custom_tag").is_err());

        imd.add("beammajor", &ImheadValue::String("4arcsec".into()))
            .unwrap();
        assert!(imd.get("beammajor").is_ok());
        imd.done();
        let persisted = imhead(&path).unwrap();
        assert_eq!(persisted.object_name, "NGC5921");
        assert_eq!(persisted.pixel_type, "Float32");

        let listed = imhistory(&ImhistoryRequest {
            imagename: path.clone(),
            mode: "list".into(),
            verbose: true,
            ..ImhistoryRequest::default()
        })
        .unwrap();
        match listed {
            ImhistoryOutcome::Listed { messages, logs } => {
                assert!(messages.iter().any(|m| m.contains("Initial test creation")));
                assert!(logs.iter().any(|l| l.contains("HISTORY")));
            }
            ImhistoryOutcome::Appended { .. } => panic!("expected Listed"),
        }

        imhistory(&ImhistoryRequest {
            imagename: path.clone(),
            mode: "append".into(),
            origin: "MyOrigin".into(),
            messages: vec!["Added line".into()],
            ..ImhistoryRequest::default()
        })
        .unwrap();
        let listed2 = imhistory(&ImhistoryRequest {
            imagename: path,
            mode: "list".into(),
            verbose: true,
            ..ImhistoryRequest::default()
        })
        .unwrap();
        match listed2 {
            ImhistoryOutcome::Listed { logs, .. } => {
                assert!(
                    logs.iter()
                        .any(|l| l.contains("Added line") && l.contains("MyOrigin"))
                );
            }
            ImhistoryOutcome::Appended { .. } => panic!("expected Listed"),
        }
    }

    #[test]
    fn list_emits_perplanebeams_subrecord() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ppb.im");
        let shape = [6, 6, 2, 3];
        let coords = coordinate_system_for_shape(&shape, false);
        let mut img = Image::create(shape.to_vec(), coords, &path).unwrap();
        let grid = (0..3)
            .map(|ch| {
                (0..2)
                    .map(|pol| {
                        GaussianBeam::new(
                            (2.0 + 0.5 * ch as f64).to_radians() / 3600.0,
                            (1.5 + 0.25 * pol as f64).to_radians() / 3600.0,
                            (10.0 * ch as f64).to_radians(),
                        )
                    })
                    .collect()
            })
            .collect();
        img.set_image_info(&ImageInfo {
            beam_set: ImageBeamSet::from_grid(grid),
            ..ImageInfo::default()
        })
        .unwrap();
        img.save().unwrap();
        drop(img);

        let mut imd = ImageMetaDataTool::new();
        imd.open(&path).unwrap();
        let list = imd.list(false).unwrap();
        let Some(casa_core::Value::Record(ppb)) = list.record.get("perplanebeams") else {
            panic!("expected perplanebeams in list()");
        };
        assert_eq!(
            ppb.get("nChannels"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::Int32(3)))
        );
        assert_eq!(
            ppb.get("nStokes"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::Int32(2)))
        );
        // Sorted major × minor products are 3, 3.5, 3.75, 4.375, 4.5 and 5.25.
        // The upper median is channel 1 of polarization 1, with channels varying fastest.
        let median = ppb.get("*4").expect("channel 1, polarization 1");
        assert_eq!(ppb.get("median area beam"), Some(median));
        assert_ne!(ppb.get("*5").expect("channel 2, polarization 1"), median);
        assert!(imd.get("perplanebeams").is_err());
    }
}
