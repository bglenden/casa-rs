// SPDX-License-Identifier: LGPL-3.0-or-later

//! Image metadata inspection/mutation (`imagemetadata`) and `imhistory`.

mod extrema;
mod history;
mod summary;
mod tool;

pub use history::{ImhistoryMode, ImhistoryOutcome, ImhistoryRequest, imhistory};
pub use tool::{ImageMetaDataTool, MetaDataListOutcome};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::ImheadValue;
    use casa_coordinates::defaults::coordinate_system_for_shape;
    use casa_images::{GaussianBeam, Image, ImageBeamSet, ImageInfo};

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
        assert!(ppb.get("*5").is_some());
        assert!(ppb.get("median area beam").is_some());
        assert!(imd.get("perplanebeams").is_err());
    }
}
