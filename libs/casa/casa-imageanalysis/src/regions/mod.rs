// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA `regionmanager` (`rg`), CRTF parsing, `frombcs`, `selectedchannels`,
//! and binary/table region persistence.

mod crtf;
mod frombcs;
mod manager;
mod records;
mod table_io;

pub use crtf::{from_text, from_text_file, parse_world_angle};
pub use frombcs::{
    BcsRegion, FromBcsOptions, coalesce_contiguous, from_bcs, parse_box_quadruplets,
    parse_stokes_indices, selected_channels,
};
pub use manager::RegionManager;
pub use records::{
    AbsRelMode, is_pixel_region, is_world_region, lc_slicer_record, quantity_record, wc_box_record,
    wc_circle_record, wc_compound_record, wc_concatenation_record, wc_ellipse_record,
    wc_polygon_record,
};
pub use table_io::{
    delete_from_table, from_file_to_record, from_record_to_table, from_table_to_record,
    names_in_table, to_file,
};

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::defaults::coordinate_system_for_shape;

    #[test]
    fn frombcs_and_selected_channels_match_casa_nesting_and_bounds() {
        let shape = [16, 16, 4, 20];
        let csys = coordinate_system_for_shape(&shape, false);
        let csys_rec = csys.to_record();
        let mut rg = RegionManager::new();
        rg.set_coordinates(csys_rec.clone()).unwrap();

        let chans = rg.selected_channels("<3,>=18", &shape).unwrap();
        assert_eq!(chans, vec![0, 1, 2, 18, 19]);

        // Multi-box + multi-stokes + multi-chans produces 8-leaf left-folded WCUnion.
        let union_rec = rg
            .from_bcs(
                None,
                &shape,
                &FromBcsOptions {
                    box_pixels: "1,2,3,4,5,6,7,8",
                    chans: "<5,>=15",
                    stokes: "IQV",
                    stokes_control: "a",
                    region: BcsRegion::None,
                },
            )
            .unwrap();
        assert_eq!(
            union_rec.get("name"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::String(
                "WCUnion".into()
            )))
        );
        assert!(RegionManager::is_world_region(&union_rec).unwrap());
    }

    #[test]
    fn box_slicer_and_file_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("test.rgn");
        let rg = RegionManager::new();
        let slicer = rg
            .box_region(&[1.0, 2.0], &[3.0, 4.0], &[1.0, 1.0], "abs", false, "hi")
            .unwrap();
        assert!(!RegionManager::is_pixel_region(&slicer).unwrap());
        assert!(!RegionManager::is_world_region(&slicer).unwrap());
        RegionManager::to_file(&file, &slicer).unwrap();
        let loaded = RegionManager::from_file_to_record(&file, None).unwrap();
        assert_eq!(loaded, slicer);
    }

    #[test]
    fn crtf_from_text_handles_box_ellipse_and_difference() {
        let shape = [64, 64, 4, 10];
        let csys = coordinate_system_for_shape(&shape, false);
        let rec = from_text(
            "box[[10pix, 10pix], [30pix, 30pix]], corr=[I, U]\n-ellipse[[20pix, 20pix], [5pix, 3pix], 30deg]",
            &shape,
            &csys,
            None,
        )
        .unwrap();
        assert_eq!(
            rec.get("name"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::String(
                "WCDifference".into()
            )))
        );
    }

    #[test]
    fn from_bcs_and_wbox_cache_coords_while_from_text_preserves_them() {
        let shape = [16, 16, 4, 20];
        let csys4 = coordinate_system_for_shape(&shape, false);
        let csys2 = coordinate_system_for_shape(&[16, 16], false);
        let mut rg = RegionManager::new();
        rg.from_bcs(
            Some(&csys4.to_record()),
            &shape,
            &FromBcsOptions {
                box_pixels: "1,1,4,4",
                ..FromBcsOptions::default()
            },
        )
        .unwrap();
        // Calling from_text with a 2D coordinate system must not overwrite the 4D cached coords.
        rg.from_text(
            "box[[1pix,1pix],[4pix,4pix]]",
            &[16, 16],
            Some(&csys2.to_record()),
        )
        .unwrap();
        let chans = rg
            .selected_channels("range=[1415MHz,1415.002MHz]", &shape)
            .unwrap();
        assert_eq!(chans, vec![0, 1, 2]);

        let mut rg2 = RegionManager::new();
        rg2.wbox(
            &[
                casa_core::quanta::Quantity::new(0.0, "pix").unwrap(),
                casa_core::quanta::Quantity::new(0.0, "pix").unwrap(),
            ],
            &[
                casa_core::quanta::Quantity::new(2.0, "pix").unwrap(),
                casa_core::quanta::Quantity::new(2.0, "pix").unwrap(),
            ],
            &[0, 1],
            Some(&csys4.to_record()),
            &[],
            "",
        )
        .unwrap();
        assert_eq!(
            rg2.selected_channels("range=[1415MHz,1415.002MHz]", &shape)
                .unwrap(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn crtf_signed_ra_pixel_radius_units_and_galactic_centerbox_match_casa() {
        let shape = [250, 250];
        let csys = coordinate_system_for_shape(&shape, false);
        let circ = from_text("circle[[150pix, 150pix], 10pix]", &shape, &csys, None).unwrap();
        let Some(casa_core::Value::Record(center)) = circ.get("center") else {
            panic!("missing center");
        };
        let Some(casa_core::Value::Record(lon)) = center.get("*1") else {
            panic!("missing center.*1");
        };
        let Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(lon_val))) =
            lon.get("value")
        else {
            panic!("missing lon value");
        };
        assert!(*lon_val < 0.0 && *lon_val > -std::f64::consts::PI);
        let Some(casa_core::Value::Record(rad)) = circ.get("radius") else {
            panic!("missing radius");
        };
        assert_eq!(
            rad.get("unit"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::String(
                "'".into()
            )))
        );
        let Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(rval))) =
            rad.get("value")
        else {
            panic!("missing radius value");
        };
        assert!((*rval - 10.0).abs() < 1e-12);

        let shape200 = [200, 200];
        let csys200 = coordinate_system_for_shape(&shape200, false);
        let cbox = from_text(
            "centerbox[[5781.9970685749995arcmin, -3611.1455480499999arcmin],[51.947430071arcmin, 131.55903791999981arcmin]] coord=GALACTIC",
            &shape200,
            &csys200,
            None,
        )
        .unwrap();
        let Some(casa_core::Value::Record(x_rec)) = cbox.get("x") else {
            panic!("missing x");
        };
        let Some(casa_core::Value::Array(casa_core::ArrayValue::Float64(xs))) = x_rec.get("value")
        else {
            panic!("missing x values");
        };
        assert!((xs[[0]] - 0.01475999).abs() < 1e-6);
        assert!((xs[[2]] - (-0.01433676)).abs() < 1e-6);
    }

    #[test]
    fn from_bcs_resolves_image_table_region() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("regsrc.im");
        let shape = [8, 8];
        let csys = coordinate_system_for_shape(&shape, false);
        let mut img = casa_images::Image::create(shape.to_vec(), csys.clone(), &im_path).unwrap();
        img.save().unwrap();
        drop(img);

        let mut rg = RegionManager::new();
        let box_rec = rg
            .from_bcs(
                Some(&csys.to_record()),
                &shape,
                &FromBcsOptions {
                    box_pixels: "1,2,5,6",
                    ..FromBcsOptions::default()
                },
            )
            .unwrap();
        RegionManager::from_record_to_table(&im_path, "testregion", &box_rec, false).unwrap();

        let spec = format!("{}:testregion", im_path.display());
        let resolved = rg
            .from_bcs(
                Some(&csys.to_record()),
                &shape,
                &FromBcsOptions {
                    region: BcsRegion::Text(&spec),
                    ..FromBcsOptions::default()
                },
            )
            .unwrap();
        assert_eq!(resolved, box_rec);

        let missing = format!("{}:nonexistent", im_path.display());
        assert!(
            rg.from_bcs(
                Some(&csys.to_record()),
                &shape,
                &FromBcsOptions {
                    region: BcsRegion::Text(&missing),
                    ..FromBcsOptions::default()
                },
            )
            .is_err()
        );
    }
}
