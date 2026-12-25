// SPDX-License-Identifier: LGPL-3.0-or-later

//! Integration and CASA-fixture parity tests for `linear_mosaic`, `regions`,
//! `metadata`, `masks`, and `polarization`.

use std::path::{Path, PathBuf};

use casa_core::{ScalarValue, Value};
use casa_imageanalysis::analysis::{
    ImageRegionSection, ImheadValue, ImstatRequest, ImsubimageRequest, SubimageRegion, imstat,
    imsubimage,
};
use casa_imageanalysis::linear_mosaic::{
    ImageWeightType, LinearMosaicTool, LinearMosaicType, WeightType, parse_cell_radians,
    parse_direction_string,
};
use casa_imageanalysis::masks::{MakemaskFreqs, MakemaskRequest, makemask};
use casa_imageanalysis::metadata::{
    ImageMetaDataTool, ImhistoryOutcome, ImhistoryRequest, imhistory,
};
use casa_imageanalysis::polarization::{FourierRmOptions, ImagePolTool, RmfitRequest, rmfit};
use casa_imageanalysis::regions::{
    BcsRegion, FromBcsOptions, RegionManager, from_bcs, from_text, from_text_file,
};
use casa_imageanalysis::tool::ImageHandle;
use casa_images::Image;

fn fixture_dir(subdir: &str) -> Option<PathBuf> {
    let root = std::env::var_os("CASA_RS_TESTDATA_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../target/casatestdata")
        });
    let path = root.join("unittest").join(subdir);
    if !path.is_dir() {
        eprintln!("Skipping CASA parity: missing {}", path.display());
        return None;
    }
    Some(path)
}

fn copy_dir_all(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let to = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

#[test]
fn linear_mosaic_tool_matches_casatestdata_reference_values() {
    let Some(dp) = fixture_dir("linearmosaic") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let p0_im = dp.join("pnt0_test_lmtool.image");
    let p0_pb = dp.join("pnt0_test_lmtool.pb");
    let p1_im = dp.join("pnt1_test_lmtool.image");
    let p1_pb = dp.join("pnt1_test_lmtool.pb");
    let joint = Image::open(dp.join("jointmos_test_lmtool.image.pbcor"))
        .unwrap()
        .get()
        .unwrap();
    let joint_val = joint[[512, 617, 0, 1]];

    let cell = parse_cell_radians("8arcsec").unwrap().unwrap();
    let center = parse_direction_string("J2000 19h59m28.5 +40d40m01.5").unwrap();

    // 1. pbweight
    let fn_out = dir.path().join("fn.im");
    let fn_sault = dir.path().join("fn.sault.im");
    let mut lm = LinearMosaicTool::new();
    lm.define_output_image(1024, None, cell, None, center.clone(), fn_out.clone(), None)
        .unwrap();
    lm.set_linmos_type(LinearMosaicType::PbWeight);
    lm.make_mosaic(
        &[p0_im.clone(), p1_im.clone()],
        &[p0_pb.clone(), p1_pb.clone()],
        ImageWeightType::FlatNoise,
        WeightType::Pb,
    )
    .unwrap();
    lm.sault_weight_image(&fn_sault, 0.3).unwrap();
    let fn_pix = Image::open(&fn_out).unwrap().get().unwrap()[[512, 617, 0, 1]];
    let fn_w = Image::open(dir.path().join("fn.im.weight"))
        .unwrap()
        .get()
        .unwrap()[[512, 617, 0, 1]];
    let fn_s_pix = Image::open(&fn_sault).unwrap().get().unwrap()[[512, 617, 0, 1]];
    assert!(((fn_pix - joint_val) / joint_val).abs() < 0.005);
    assert!((fn_w - 1.386_622_9).abs() < 1e-4, "got pbweight {fn_w}");
    assert_eq!(fn_pix, fn_s_pix);

    // 2. optimal
    let fs_out = dir.path().join("fs.im");
    let mut lm_opt = LinearMosaicTool::new();
    lm_opt
        .define_output_image(1024, None, cell, None, center, fs_out.clone(), None)
        .unwrap();
    lm_opt.set_linmos_type(LinearMosaicType::Optimal);
    lm_opt
        .make_mosaic(
            &[p0_im.clone(), p1_im.clone()],
            &[p0_pb.clone(), p1_pb.clone()],
            ImageWeightType::FlatNoise,
            WeightType::Pb,
        )
        .unwrap();
    let fs_w = Image::open(dir.path().join("fs.im.weight"))
        .unwrap()
        .get()
        .unwrap()[[512, 617, 0, 1]];
    assert!((fs_w - 1.037_052).abs() < 1e-4, "got optimal weight {fs_w}");

    // 3. set_output_image incremental accumulation
    let step_im = dir.path().join("step.im");
    let step_pb = dir.path().join("step.pb");
    copy_dir_all(&p0_im, &step_im);
    copy_dir_all(&p0_pb, &step_pb);
    let mut lm_step = LinearMosaicTool::new();
    lm_step
        .set_output_image(
            step_im.clone(),
            Some(step_pb.clone()),
            ImageWeightType::FlatNoise,
            WeightType::Pb,
        )
        .unwrap();
    lm_step.set_linmos_type(LinearMosaicType::PbWeight);
    lm_step
        .make_mosaic(
            &[p1_im],
            &[p1_pb],
            ImageWeightType::FlatNoise,
            WeightType::Pb,
        )
        .unwrap();
    let step_w = Image::open(&step_pb).unwrap().get().unwrap()[[512, 617, 0, 1]];
    assert!(
        (step_w - 1.386_622_9).abs() < 1e-4,
        "got step weight {step_w}"
    );
}

#[test]
fn regions_from_bcs_and_crtf_match_casatestdata_fixtures() {
    let Some(dp) = fixture_dir("rgtool") else {
        return;
    };
    let h = ImageHandle::open(&dp.join("imregion.fits")).unwrap();
    let csys = h.coordinates().clone();
    let shape = h.shape().to_vec();

    let rec = from_bcs(
        &csys,
        None,
        &shape,
        &FromBcsOptions {
            box_pixels: "1,2,3,4",
            chans: "0~4",
            stokes: "QU",
            stokes_control: "a",
            region: BcsRegion::None,
        },
    )
    .unwrap();
    assert_eq!(
        rec.get("name"),
        Some(&Value::Scalar(ScalarValue::String("WCBox".into())))
    );

    // CAS-12980 multi-difference CRTF file on Cir_X-1_sci.spw37.mfs.I.manual.fits -> 6612 npts.
    let cas_fits = dp.join("Cir_X-1_sci.spw37.mfs.I.manual.fits");
    let cas_im = ImageHandle::open(&cas_fits).unwrap();
    let crtf_path = dp.join("mynewregion.crtf");
    let crtf_rec = from_text_file(&crtf_path, cas_im.shape(), cas_im.coordinates(), None).unwrap();
    assert_eq!(
        crtf_rec.get("name"),
        Some(&Value::Scalar(ScalarValue::String("WCDifference".into())))
    );
    let rgn_dir = tempfile::tempdir().unwrap();
    let rgn_file = rgn_dir.path().join("mynewregion.rgn");
    let sub_out = rgn_dir.path().join("sub.im");
    RegionManager::to_file(&rgn_file, &crtf_rec).unwrap();
    imsubimage(&ImsubimageRequest {
        imagename: cas_fits,
        outfile: sub_out.clone(),
        region: Some(rgn_file.to_string_lossy().into_owned()),
        ..ImsubimageRequest::default()
    })
    .unwrap();
    let outcome = imstat(&ImstatRequest {
        imagename: sub_out,
        ..ImstatRequest::default()
    })
    .unwrap();
    match outcome {
        casa_imageanalysis::ImstatOutcome::Global(s) => assert_eq!(s.npts as usize, 6612),
        casa_imageanalysis::ImstatOutcome::Planes(p) => assert_eq!(p.npts[0] as usize, 6612),
    }

    // GALACTIC image + J2000 CRTF ellipse.
    let gal = Image::open(dp.join("gal.im")).unwrap();
    let el = from_text_file(
        &dp.join("testEllipse90deg.crtf"),
        gal.shape(),
        gal.coordinates(),
        None,
    )
    .unwrap();
    assert_eq!(
        el.get("name"),
        Some(&Value::Scalar(ScalarValue::String("WCEllipsoid".into())))
    );
}

#[test]
fn crtf_box_keeps_its_pixel_bounds_until_deleted_from_the_image_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reg_store.im");
    let shape = [10, 10, 1, 4];
    let cs = casa_coordinates::defaults::coordinate_system_for_shape(&shape, false);
    let region = from_text("box[[1pix,1pix],[4pix,4pix]]", &shape, &cs, None).unwrap();
    let mut im = Image::create(shape.to_vec(), cs, &path).unwrap();
    im.save().unwrap();
    drop(im);
    RegionManager::from_record_to_table(&path, "mybox", &region, false).unwrap();
    assert_eq!(RegionManager::names_in_table(&path).unwrap(), ["mybox"]);
    let saved = RegionManager::from_table_to_record(&path, "mybox")
        .unwrap()
        .expect("stored CRTF box");
    let bounds = ImageRegionSection::resolve(
        &Image::open(&path).unwrap(),
        Some(SubimageRegion::Record(&saved)),
        false,
    )
    .unwrap();
    assert_eq!(bounds.start, [1, 1, 0, 0]);
    assert_eq!(bounds.count, [4, 4, 1, 4]);
    assert_eq!(bounds.stride, [1; 4]);
    assert!(RegionManager::delete_from_table(&path, "mybox").unwrap());
    assert!(
        RegionManager::from_table_to_record(&path, "mybox")
            .unwrap()
            .is_none()
    );
    assert!(RegionManager::names_in_table(&path).unwrap().is_empty());
}

#[test]
fn metadata_and_imhistory_match_casatestdata_fixtures() {
    let Some(dp) = fixture_dir("imhistory") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let im_copy = dir.path().join("ngc5921.im");
    copy_dir_all(&dp.join("ngc5921.clean.image"), &im_copy);

    let mut imd = ImageMetaDataTool::new();
    imd.open(&im_copy).unwrap();
    assert_eq!(
        imd.list(false).unwrap().record.get("imtype"),
        Some(&Value::Scalar(ScalarValue::String("Intensity".into())))
    );
    imd.set("object", &ImheadValue::String("NGC5921_TEST".into()))
        .unwrap();
    assert_eq!(
        imd.get("object").unwrap(),
        Value::Scalar(casa_core::ScalarValue::String("NGC5921_TEST".into()))
    );
    imd.done();

    imhistory(&ImhistoryRequest {
        imagename: im_copy.clone(),
        mode: "append".into(),
        origin: "TestOrig".into(),
        messages: vec!["Integration message".into()],
        ..ImhistoryRequest::default()
    })
    .unwrap();
    let res = imhistory(&ImhistoryRequest {
        imagename: im_copy,
        mode: "list".into(),
        verbose: true,
        ..ImhistoryRequest::default()
    })
    .unwrap();
    match res {
        ImhistoryOutcome::Listed { logs, .. } => {
            assert!(
                logs.iter()
                    .any(|l| l.contains("Integration message") && l.contains("TestOrig"))
            );
        }
        ImhistoryOutcome::Appended { .. } => panic!("expected Listed"),
    }
}

#[test]
fn makemask_matches_casatestdata_copy_merge_and_expand() {
    let Some(dp) = fixture_dir("makemask") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let cube1 = dp.join("ngc5921.cube1.mask");
    let cube2 = dp.join("ngc5921.cube2.mask");
    let bmask3 = dp.join("ngc5921.cube1.bmask3");

    // 1. mergetest3 (1/0 mask + bmask + CRTF file + CRTF box)
    let merge_out = dir.path().join("merge3.mask");
    makemask(&MakemaskRequest {
        mode: "copy".into(),
        inpimage: vec![cube1.clone()],
        inpmask: vec![
            cube2.to_string_lossy().into_owned(),
            format!("{}:maskformergetest", bmask3.display()),
            dp.join("ellipse_rg.txt").to_string_lossy().into_owned(),
            "box[[130pix,135pix],[160pix,165pix]]".into(),
        ],
        output: merge_out.to_string_lossy().into_owned(),
        overwrite: true,
        ..MakemaskRequest::default()
    })
    .unwrap();
    let got = Image::open(&merge_out).unwrap().get().unwrap();
    let ref_im = Image::open(dp.join("makemask_reference/ngc5921.mergetest3.ref.mask"))
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(got.shape(), ref_im.shape());
    assert_eq!(got, ref_im);

    // 2. test11 CRTF elliptical annulus file
    let chan0 = dp.join("ngc5921.chan0.image");
    let out11 = dir.path().join("copy11.mask");
    makemask(&MakemaskRequest {
        mode: "copy".into(),
        inpimage: vec![chan0],
        inpmask: vec![
            dp.join("elliptical_annulus_crtf.txt")
                .to_string_lossy()
                .into_owned(),
        ],
        output: out11.to_string_lossy().into_owned(),
        ..MakemaskRequest::default()
    })
    .unwrap();
    let got11 = Image::open(&out11).unwrap().get().unwrap();
    let ref11 = Image::open(dp.join("makemask_reference/ngc5921.copytest11.ref.mask"))
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(got11, ref11);

    // 3. expand continuum mask onto cube channels [4, 5, 6, 7]
    let cont = dp.join("ngc5921.cont.mask");
    let exp2 = dir.path().join("expand2b.mask");
    makemask(&MakemaskRequest {
        mode: "expand".into(),
        inpimage: vec![cube1],
        inpmask: vec![cont.to_string_lossy().into_owned()],
        output: exp2.to_string_lossy().into_owned(),
        outfreqs: MakemaskFreqs::Channels(vec![4, 5, 6, 7]),
        ..MakemaskRequest::default()
    })
    .unwrap();
    let got_exp = Image::open(&exp2).unwrap().get().unwrap();
    let ref_exp = Image::open(dp.join("makemask_reference/ngc5921.expandtest2b.ref.mask"))
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(got_exp, ref_exp);
}

#[test]
fn imagepol_matches_casatestdata_equal_and_unequal_beams() {
    let Some(dp) = fixture_dir("imagepol") else {
        return;
    };
    let eq = dp.join("pol_eq_beams.fits");
    let neq = dp.join("pol_neq_beams.fits");
    let dir = tempfile::tempdir().unwrap();

    let mut po = ImagePolTool::new();
    po.open_path(&eq).unwrap();
    let sig = po.sigma(10.0).unwrap();
    assert!((sig - 1.011_903).abs() < 1e-4, "got sigma {sig}");
    assert!(
        po.lin_pol_int(true, 10.0, -1.0, None, None, None, false)
            .is_ok()
    );
    assert!(po.depol_ratio(&eq, false, 10.0, -1.0, None).is_ok());
    assert!(
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(dir.path().join("unused_mm.im")),
            ..FourierRmOptions::default()
        })
        .is_err()
    );

    // Multi-beam unequal Stokes planes must still allow sigma(), but reject Q+U combinations.
    po.open_path(&neq).unwrap();
    assert!(po.sigma(10.0).is_ok());
    assert!(
        po.lin_pol_int(false, 10.0, -1.0, None, None, None, false)
            .is_err()
    );
    assert!(po.sigma_lin_pol_int(10.0, -1.0).is_err());
}

#[test]
fn rmfit_uses_both_spectral_cubes_and_recovers_rm_and_pa0() {
    let dir = tempfile::tempdir().unwrap();
    let mut po = ImagePolTool::new();
    let inputs = [("p1.iquv", 1.40e9), ("p2.iquv", 1.45e9)].map(|(name, freq)| {
        let path = dir.path().join(name);
        po.imagepol_test_image(&path, &[40.0], 12.0, 1e-4, 4, 4, 8, freq, 32e6)
            .unwrap();
        path
    });
    let [rm, pa0, rmerr] = ["rm.im", "pa0.im", "rmerr.im"].map(|name| dir.path().join(name));
    let request = RmfitRequest {
        imagename: inputs.into(),
        rm: Some(rm.clone()),
        pa0: Some(pa0.clone()),
        rmerr: Some(rmerr.clone()),
        sigma: 1e-4,
        ..RmfitRequest::default()
    };
    for index in 0..request.imagename.len() {
        let mut invalid = request.clone();
        invalid.imagename[index] = dir.path().join("missing.iquv");
        assert!(rmfit(&invalid).is_err(), "ignored input {index}");
        assert!(!rm.exists() && !pa0.exists() && !rmerr.exists());
    }
    rmfit(&request).unwrap();
    for (path, shape, expected, tolerance) in [
        (&rm, &[4, 4][..], 40.0, 0.05),
        (&pa0, &[4, 4, 1][..], 12.0, 0.2),
        // For unit polarization the slope error is (sigma/2) / sqrt(sum((λ² - mean(λ²))²)).
        // Either band alone gives > 0.029 even when its RM and PA0 pass.
        (&rmerr, &[4, 4][..], 0.007_517, 1e-5),
    ] {
        let pixels = Image::open(path).unwrap().get().unwrap();
        assert_eq!(pixels.shape(), shape);
        for (index, &value) in pixels.indexed_iter() {
            assert!(
                (value - expected).abs() < tolerance,
                "{path:?} {index:?}: got {value}"
            );
        }
    }
}
