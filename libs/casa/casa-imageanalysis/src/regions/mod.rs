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

    #[test]
    fn crtf_unicode_lines_do_not_panic_and_leading_closing_bracket_errors() {
        let shape = [32, 32];
        let csys = coordinate_system_for_shape(&shape, false);
        for bad in ["αβ", "😀😀", "ééé", "]box[[1pix,1pix],[2pix,2pix]]"] {
            assert!(
                from_text(bad, &shape, &csys, None).is_err(),
                "expected error for malformed CRTF {bad:?}"
            );
        }
    }

    #[test]
    fn crtf_annulus_and_ellipse_axis_normalization_match_casa() {
        let shape = [64, 64, 4, 10];
        let csys = coordinate_system_for_shape(&shape, false);

        let ann = from_text("annulus[[10pix, 10pix], [2pix, 5pix]]", &shape, &csys, None).unwrap();
        assert_eq!(
            ann.get("name"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::String(
                "WCDifference".into()
            )))
        );
        let Some(casa_core::Value::Record(regs)) = ann.get("regions") else {
            panic!("missing annulus regions");
        };
        let extract_rad = |key: &str| -> f64 {
            let Some(casa_core::Value::Record(child)) = regs.get(key) else {
                panic!("missing {key}");
            };
            let Some(casa_core::Value::Record(rad)) = child.get("radius") else {
                panic!("missing radius");
            };
            let Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(v))) =
                rad.get("value")
            else {
                panic!("missing radius value");
            };
            *v
        };
        assert!((extract_rad("*1") - 5.0).abs() < 1e-12);
        assert!((extract_rad("*2") - 2.0).abs() < 1e-12);

        // Mixed angular units compare cleanly (30arcsec < 1arcmin).
        assert!(
            from_text(
                "annulus[[10pix, 10pix], [30arcsec, 1arcmin]]",
                &shape,
                &csys,
                None
            )
            .is_ok()
        );
        // Inverted, equal, and negative annulus radii fail.
        for bad in [
            "annulus[[10pix, 10pix], [5pix, 2pix]]",
            "annulus[[10pix, 10pix], [5pix, 5pix]]",
            "annulus[[10pix, 10pix], [-2pix, 5pix]]",
        ] {
            assert!(from_text(bad, &shape, &csys, None).is_err(), "{bad}");
        }

        // Ellipse with r1 < r2 swaps radii and rotates theta by -pi/2 to match CASA.
        let el_swapped = from_text(
            "ellipse[[10pix, 10pix], [3pix, 5pix], 30deg]",
            &shape,
            &csys,
            None,
        )
        .unwrap();
        let Some(casa_core::Value::Record(radii)) = el_swapped.get("radii") else {
            panic!("missing radii");
        };
        let Some(casa_core::Value::Record(r1)) = radii.get("*1") else {
            panic!("missing *1");
        };
        let Some(casa_core::Value::Record(r2)) = radii.get("*2") else {
            panic!("missing *2");
        };
        assert_eq!(
            r1.get("value"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::Float64(
                5.0
            )))
        );
        assert_eq!(
            r2.get("value"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::Float64(
                3.0
            )))
        );
        let Some(casa_core::Value::Record(theta)) = el_swapped.get("theta") else {
            panic!("missing theta");
        };
        let Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(theta_val))) =
            theta.get("value")
        else {
            panic!("missing theta value");
        };
        assert!((*theta_val - 30.0_f64.to_radians()).abs() < 1e-12);
    }

    #[test]
    fn crtf_rejects_invalid_radii_restfreq_angles_and_spectral_ranges() {
        let shape = [64, 64, 4, 10];
        let csys = coordinate_system_for_shape(&shape, false);

        for bad in [
            "circle[[10pix, 10pix], 5Hz]",
            "circle[[10pix, 10pix], 5]",
            "circle[[10pix, 10pix], NaNdeg]",
            "circle[[10pix, 10pix], inf arcsec]",
            "box[[1pix, 1pix], [5pix, 5pix]], restfreq=0Hz",
            "box[[1pix, 1pix], [5pix, 5pix]], restfreq=-1GHz",
            "box[[1pix, 1pix], [5pix, 5pix]], restfreq=NaNHz",
            "box[[1pix, 1pix], [5pix, 5pix]], range=[NaN Hz, 1415MHz]",
            "box[[1pix, 1pix], [5pix, 5pix]], range=[inf km/s, 0km/s]",
        ] {
            assert!(from_text(bad, &shape, &csys, None).is_err(), "{bad}");
        }

        // Zero-length spectral axis must be rejected in CRTF range=.
        assert!(
            from_text(
                "box[[1pix, 1pix], [5pix, 5pix]], range=[0pix, 0pix]",
                &[64, 64, 4, 0],
                &csys,
                None
            )
            .is_err()
        );

        // Negative circle radius normalizes via abs() like CASA.
        let circ = from_text("circle[[10pix, 10pix], -5pix]", &shape, &csys, None).unwrap();
        let Some(casa_core::Value::Record(rad)) = circ.get("radius") else {
            panic!("missing radius");
        };
        assert_eq!(
            rad.get("value"),
            Some(&casa_core::Value::Scalar(casa_core::ScalarValue::Float64(
                5.0
            )))
        );

        // Malformed / non-finite angle strings.
        let huge_dms = format!("{}.0.0", "9".repeat(310));
        for bad_angle in [
            "NaN:00:00",
            "00:inf:00",
            "12:-30:00",
            "+-12:00:00",
            "NaNdeg",
            "inf rad",
            huge_dms.as_str(),
        ] {
            assert!(parse_world_angle(bad_angle).is_err(), "{bad_angle}");
        }
    }

    #[test]
    fn frombcs_rejects_zero_shape_bad_record_empty_box_tokens_oob_stokes_and_overflow() {
        let shape = [16, 16, 4, 20];
        let csys = coordinate_system_for_shape(&shape, false);

        // Zero-length axis in shape.
        assert!(from_bcs(&csys, None, &[16, 16, 4, 0], &FromBcsOptions::default()).is_err());

        // Malformed non-empty region record.
        let mut bad_rec = casa_core::RecordValue::default();
        bad_rec.upsert(
            "foo",
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(1)),
        );
        assert!(
            from_bcs(
                &csys,
                None,
                &shape,
                &FromBcsOptions {
                    region: BcsRegion::Record(&bad_rec),
                    ..FromBcsOptions::default()
                },
            )
            .is_err()
        );

        // Empty comma fields in box quadruplets.
        assert!(parse_box_quadruplets("1,,2,3,4").is_err());
        assert!(parse_box_quadruplets("1,2,3,4,").is_err());

        // Out-of-bounds Stokes index must error instead of being silently dropped.
        assert!(parse_stokes_indices(&csys, 2, 2, "I,V").is_err());

        // coalesce_contiguous must not overflow on usize::MAX.
        assert_eq!(
            coalesce_contiguous(&[usize::MAX - 1, usize::MAX, usize::MAX]),
            vec![[usize::MAX - 1, usize::MAX]]
        );
    }

    #[test]
    fn region_manager_box_sentinels_wbox_and_wpolygon_validation() {
        let shape = [16, 16, 4, 20];
        let csys = coordinate_system_for_shape(&shape, false);
        let csys_rec = csys.to_record();
        let mut rg = RegionManager::new();

        let extract_f32_vec = |rec: &casa_core::RecordValue, key: &str| -> Vec<f32> {
            let Some(casa_core::Value::Array(casa_core::ArrayValue::Float32(arr))) = rec.get(key)
            else {
                panic!("missing {key}");
            };
            arr.iter().copied().collect()
        };

        // 2D blc with default trc=[-1] pads trc with SLICER_DEFAULT_SENTINEL.
        let b1 = rg
            .box_region(&[1.0, 2.0], &[-1.0], &[1.0], "abs", false, "")
            .unwrap();
        assert_eq!(extract_f32_vec(&b1, "blc"), vec![2.0, 3.0]);
        assert_eq!(
            extract_f32_vec(&b1, "trc"),
            vec![
                records::SLICER_DEFAULT_SENTINEL,
                records::SLICER_DEFAULT_SENTINEL
            ]
        );

        // Default blc=[-1] with 2D trc pads blc with SLICER_DEFAULT_SENTINEL.
        let b2 = rg
            .box_region(&[-1.0], &[3.0, 4.0], &[1.0], "abs", false, "")
            .unwrap();
        assert_eq!(
            extract_f32_vec(&b2, "blc"),
            vec![
                records::SLICER_DEFAULT_SENTINEL,
                records::SLICER_DEFAULT_SENTINEL
            ]
        );
        assert_eq!(extract_f32_vec(&b2, "trc"), vec![4.0, 5.0]);

        // Short positive trc pads missing trailing axis with SLICER_DEFAULT_SENTINEL.
        let b3 = rg
            .box_region(&[1.0, 2.0], &[3.0], &[1.0], "abs", false, "")
            .unwrap();
        assert_eq!(
            extract_f32_vec(&b3, "trc"),
            vec![4.0, records::SLICER_DEFAULT_SENTINEL]
        );

        // Non-finite / f32-overflow box inputs are rejected.
        assert!(
            rg.box_region(&[f64::NAN], &[1.0], &[1.0], "abs", false, "")
                .is_err()
        );
        assert!(
            rg.box_region(&[0.0], &[1.0], &[f64::INFINITY], "abs", false, "")
                .is_err()
        );
        assert!(
            rg.box_region(&[1e40], &[1.0], &[1.0], "abs", false, "")
                .is_err()
        );

        // wpolygon must not panic on 1-element pixel_axes and must reject duplicates / >2 axes / NaN.
        let q0 = casa_core::quanta::Quantity::new(0.0, "pix").unwrap();
        let q1 = casa_core::quanta::Quantity::new(1.0, "pix").unwrap();
        let q2 = casa_core::quanta::Quantity::new(2.0, "pix").unwrap();
        let qnan = casa_core::quanta::Quantity::new(f64::NAN, "pix").unwrap();
        assert!(
            rg.wpolygon(
                &[q0.clone(), q1.clone(), q2.clone()],
                &[q0.clone(), q2.clone(), q1.clone()],
                &[0],
                Some(&csys_rec),
                "abs",
                ""
            )
            .is_err()
        );
        assert!(
            rg.wpolygon(
                &[q0.clone(), q1.clone(), q2.clone()],
                &[q0.clone(), q2.clone(), q1.clone()],
                &[0, 0],
                Some(&csys_rec),
                "abs",
                ""
            )
            .is_err()
        );
        assert!(
            rg.wpolygon(
                &[q0.clone(), q1.clone(), q2.clone()],
                &[q0.clone(), q2.clone(), q1.clone()],
                &[0, 1, 2],
                Some(&csys_rec),
                "abs",
                ""
            )
            .is_err()
        );
        assert!(
            rg.wpolygon(
                &[qnan.clone(), q1.clone(), q2.clone()],
                &[q0.clone(), q2.clone(), q1.clone()],
                &[0, 1],
                Some(&csys_rec),
                "abs",
                ""
            )
            .is_err()
        );

        // wbox rejects extra absrel entries and NaN quantities, and does not cache coords on failure.
        assert!(
            rg.wbox(
                &[q0.clone(), q0.clone()],
                &[q2.clone(), q2.clone()],
                &[0, 1],
                Some(&csys_rec),
                &["abs".into(), "abs".into(), "bogus".into()],
                "",
            )
            .is_err()
        );
        assert!(rg.coordinates().is_none());
        assert!(
            rg.wbox(
                &[qnan, q0],
                &[q2.clone(), q2],
                &[0, 1],
                Some(&csys_rec),
                &[],
                "",
            )
            .is_err()
        );
    }

    #[test]
    fn records_absrel_validation_and_compound_kind_guards() {
        assert_eq!(AbsRelMode::parse("abs").unwrap(), AbsRelMode::Abs);
        assert_eq!(AbsRelMode::parse("relref").unwrap(), AbsRelMode::RelRef);
        assert_eq!(AbsRelMode::parse("relcen").unwrap(), AbsRelMode::RelCen);
        assert!(AbsRelMode::parse("relr_garbage").is_err());
        assert!(AbsRelMode::parse("relc_garbage").is_err());
        assert!(AbsRelMode::parse("rel").is_err());

        // Invalid isRegion codes and empty name are rejected.
        let mut bad_kind = casa_core::RecordValue::default();
        bad_kind.upsert(
            "isRegion",
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(99)),
        );
        bad_kind.upsert(
            "name",
            casa_core::Value::Scalar(casa_core::ScalarValue::String("WCBox".into())),
        );
        assert!(is_world_region(&bad_kind).is_err());

        let mut empty_name = casa_core::RecordValue::default();
        empty_name.upsert(
            "isRegion",
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(2)),
        );
        empty_name.upsert(
            "name",
            casa_core::Value::Scalar(casa_core::ScalarValue::String(String::new())),
        );
        assert!(is_world_region(&empty_name).is_err());

        // LCSlicer cannot participate in WCCompound / WCConcatenation.
        let rg = RegionManager::new();
        let slicer = rg
            .box_region(&[0.0, 0.0], &[2.0, 2.0], &[1.0, 1.0], "abs", false, "")
            .unwrap();
        let shape = [8, 8];
        let csys = coordinate_system_for_shape(&shape, false);
        let wc = from_text("box[[1pix,1pix],[4pix,4pix]]", &shape, &csys, None).unwrap();
        let mut lc = casa_core::RecordValue::default();
        lc.upsert(
            "isRegion",
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(1)),
        );
        lc.upsert(
            "name",
            casa_core::Value::Scalar(casa_core::ScalarValue::String("LCBox".into())),
        );

        assert!(RegionManager::make_union(&[slicer.clone(), slicer.clone()], "").is_err());
        assert!(RegionManager::intersection(&[wc.clone(), slicer.clone()], "").is_err());
        assert!(RegionManager::difference(&slicer, &slicer, "").is_err());
        assert!(RegionManager::complement(&slicer, "").is_err());
        assert!(RegionManager::concatenation(&slicer, std::slice::from_ref(&wc), "").is_err());
        // Mixing LC and WC children must also error.
        assert!(RegionManager::make_union(&[lc.clone(), wc.clone()], "").is_err());
        assert!(RegionManager::concatenation(&lc, std::slice::from_ref(&wc), "").is_err());
    }

    #[test]
    fn table_io_atomic_file_single_region_lookup_and_mask_path_safety() {
        let dir = tempfile::tempdir().unwrap();
        let shape = [8, 8];
        let csys = coordinate_system_for_shape(&shape, false);
        let wc = from_text("box[[1pix,1pix],[4pix,4pix]]", &shape, &csys, None).unwrap();

        // to_file rejects directory target and leaves no temp files after atomic write.
        assert!(RegionManager::to_file(dir.path(), &wc).is_err());
        let rgn_path = dir.path().join("single.rgn");
        RegionManager::to_file(&rgn_path, &wc).unwrap();
        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries.len(), 1);

        // Single-region file ignores region_name instead of extracting internal sub-record "coordinates".
        let loaded = RegionManager::from_file_to_record(&rgn_path, Some("coordinates")).unwrap();
        assert_eq!(loaded, wc);

        // Non-region AipsIO TableRecord file is rejected by from_file_to_record.
        let non_rgn_path = dir.path().join("not_a_region.rgn");
        let mut arbitrary = casa_core::RecordValue::default();
        arbitrary.upsert(
            "hello",
            casa_core::Value::Scalar(casa_core::ScalarValue::Int32(42)),
        );
        casa_tables::write_table_record_file(&non_rgn_path, &arbitrary).unwrap();
        assert!(RegionManager::from_file_to_record(&non_rgn_path, None).is_err());

        // Table I/O empty path guards, locked default naming, and mask path-traversal rejection.
        let empty = std::path::Path::new("");
        assert!(RegionManager::names_in_table(empty).is_err());
        assert!(RegionManager::from_record_to_table(empty, "r", &wc, false).is_err());
        assert!(RegionManager::from_table_to_record(empty, "r").is_err());
        assert!(RegionManager::delete_from_table(empty, "r").is_err());

        let im_path = dir.path().join("masksafe.im");
        let mut img = casa_images::Image::create(shape.to_vec(), csys, &im_path).unwrap();
        img.save().unwrap();
        drop(img);

        assert_eq!(
            RegionManager::from_record_to_table(&im_path, "", &wc, false).unwrap(),
            "region1"
        );
        assert_eq!(
            RegionManager::from_record_to_table(&im_path, "", &wc, false).unwrap(),
            "region2"
        );

        for bad_mask in ["../escape", "/tmp/evil", "sub/mask", "..", "."] {
            assert!(
                RegionManager::from_record_to_table(&im_path, bad_mask, &wc, true).is_err(),
                "mask name {bad_mask:?} must be rejected"
            );
        }
        assert!(!dir.path().join("escape").exists());
    }
}
