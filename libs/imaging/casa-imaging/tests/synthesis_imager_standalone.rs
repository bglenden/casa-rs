// SPDX-License-Identifier: LGPL-3.0-or-later
//! Standalone `synthesisimager` single-dish (`makesdimage`, `makesdpsf`, `makeimage`)
//! and error/collision/cleanup integration tests.

use casa_core::{ArrayValue as A, RecordValue as Record, ScalarValue as S, Value as V};
use casa_images::{AnyPagedImage, PagedImage};
use casa_imaging::synthesis_imager::{Imager, ImagerError, Product};
use ndarray::Array1;
use std::path::{Path, PathBuf};

fn unpack_map_ms(dest: &Path) -> PathBuf {
    let bytes = include_bytes!("data/tsdimaging_task_inputs.tar.gz");
    tar::Archive::new(flate2::read::GzDecoder::new(&bytes[..]))
        .unpack(dest)
        .expect("unpack total-power fixtures");
    dest.join("map.ms")
}

fn s(value: &str) -> V {
    V::Scalar(S::String(value.to_owned()))
}

fn i(value: i32) -> V {
    V::Scalar(S::Int32(value))
}

fn b(value: bool) -> V {
    V::Scalar(S::Bool(value))
}

fn f(value: f64) -> V {
    V::Scalar(S::Float64(value))
}

fn iarr(values: &[i32]) -> V {
    V::Array(A::Int32(Array1::from_vec(values.to_vec()).into_dyn()))
}

fn sarr(values: &[&str]) -> V {
    V::Array(A::String(
        Array1::from_vec(values.iter().map(|v| (*v).to_owned()).collect()).into_dyn(),
    ))
}

fn open_f32(path: &Path) -> PagedImage<f32> {
    let AnyPagedImage::Float32(img) = AnyPagedImage::open_with_lock(path, 1).expect("open image")
    else {
        panic!("expected Float32 image at {}", path.display());
    };
    img
}

fn read_all(img: &PagedImage<f32>) -> ndarray::ArrayD<f32> {
    let shape = img.shape().to_vec();
    img.get_slice(&[0; 4], &shape).expect("read image pixels")
}

fn make_sd_imager(
    ms: &Path,
    prefix: &Path,
    convfunc: &str,
    nchan: i32,
    minweight: f64,
    stokes: &str,
    specmode: &str,
) -> Imager {
    let mut si = Imager::default();
    let mut sel = Record::default();
    sel.upsert("msname", s(&ms.to_string_lossy()));
    sel.upsert("state", s("OBSERVE_TARGET#ON_SOURCE"));
    sel.upsert("datacolumn", s("data"));
    sel.upsert("readonly", b(true));
    si.select(sel).expect("selectdata");

    let mut imp = Record::default();
    imp.upsert("imagename", s(&prefix.to_string_lossy()));
    imp.upsert("imsize", iarr(&[40, 40]));
    imp.upsert("cell", sarr(&["3arcsec", "3arcsec"]));
    imp.upsert("phasecenter", s("J2000 18h00m00s -23d00m00s"));
    imp.upsert("stokes", s(stokes));
    imp.upsert("specmode", s(specmode));
    imp.upsert("nchan", i(nchan));
    if specmode != "mfs" {
        imp.upsert("start", i(0));
        imp.upsert("width", i(1));
    }

    let mut grid = Record::default();
    grid.upsert("gridder", s("singledish"));
    grid.upsert("imagename", s(&prefix.to_string_lossy()));
    grid.upsert("convfunc", s(convfunc));
    grid.upsert("pointingcolumntouse", s("direction"));
    grid.upsert("convertfirst", s("never"));
    grid.upsert("minweight", f(minweight));

    si.define(imp, grid).expect("defineimage");
    si
}

#[test]
fn singledish_makesdimage_makesdpsf_and_makeimage_invariants() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ms = unpack_map_ms(dir.path());

    for convfunc in ["BOX", "SF", "GAUSS", "GJINC", "PB"] {
        let root = dir.path().join(format!("sd_{convfunc}"));
        std::fs::create_dir(&root).expect("mkdir");
        let prefix = root.join("sd");
        let si = make_sd_imager(&ms, &prefix, convfunc, 3, 0.0, "I", "cube");

        assert_eq!(si.channels().expect("updatenchan"), 3);
        assert!(si.coordinates().expect("getcsys").get("coordsys").is_some());

        assert!(!si.make_sd_image().expect("makesdimage"));
        assert!(!si.make_sd_psf().expect("makesdpsf"));

        let img = open_f32(&root.join("sd.image"));
        let psf = open_f32(&root.join("sd.psf"));
        let wgt = open_f32(&root.join("sd.weight"));
        let sumwt = open_f32(&root.join("sd.sumwt"));

        assert_eq!(img.shape(), &[40, 40, 1, 3]);
        assert_eq!(psf.shape(), &[40, 40, 1, 3]);
        assert_eq!(wgt.shape(), &[40, 40, 1, 3]);
        assert_eq!(sumwt.shape(), &[1, 1, 1, 3]);
        assert_eq!(img.units(), "");
        assert_eq!(psf.units(), "");
        assert_eq!(wgt.units(), "");
        assert!(img.default_mask_name().is_none());
        assert!(psf.default_mask_name().is_none());
        assert_eq!(
            sumwt.misc_info().get("useweightimage"),
            Some(&V::Scalar(S::Bool(true)))
        );

        let img_a = read_all(&img);
        let psf_a = read_all(&psf);
        let wgt_a = read_all(&wgt);
        let sumwt_a = read_all(&sumwt);
        assert!(sumwt_a.iter().all(|&v| v == 1.0));
        assert!(img_a.iter().all(|v| v.is_finite()));
        assert!(wgt_a.iter().any(|&v| v > 0.0));
        assert_eq!(psf_a, wgt_a);

        // getImageName maps RESIDUAL -> .image on single-dish stores.
        assert_eq!(
            si.name(0, "RESIDUAL", 0).expect("RESIDUAL name"),
            std::path::absolute(root.join("sd.image"))
                .unwrap()
                .to_string_lossy()
        );
        assert_eq!(
            si.name(0, "PSF", 0).expect("PSF name"),
            std::path::absolute(root.join("sd.psf"))
                .unwrap()
                .to_string_lossy()
        );

        let mi_sd = root.join("mi_sd");
        let mi_obs = root.join("mi_obs");
        let mi_cov = root.join("mi_cov");
        let mi_psf = root.join("mi_psf");
        assert!(
            si.make_image("singledish", &mi_sd.to_string_lossy(), "", 0)
                .expect("mi sd")
        );
        assert!(
            si.make_image("singledish-observed", &mi_obs.to_string_lossy(), "", 0)
                .expect("mi obs")
        );
        assert!(
            si.make_image("coverage", &mi_cov.to_string_lossy(), "", 0)
                .expect("mi cov")
        );
        assert!(
            si.make_image("psf", &mi_psf.to_string_lossy(), "", 0)
                .expect("mi psf")
        );

        let sd_a = read_all(&open_f32(&mi_sd));
        let obs_a = read_all(&open_f32(&mi_obs));
        let cov_a = read_all(&open_f32(&mi_cov));
        let mi_psf_a = read_all(&open_f32(&mi_psf));

        assert_eq!(sd_a, obs_a);
        assert_eq!(cov_a, wgt_a);
        for ((&raw, &w), (&norm, &p)) in img_a.iter().zip(&wgt_a).zip(sd_a.iter().zip(&mi_psf_a)) {
            let expected = if w > 0.0 { raw / w } else { 0.0 };
            assert!((norm - expected).abs() < 1.0e-6);
            let expected_psf = if w > 0.0 { 1.0 } else { 0.0 };
            assert_eq!(p, expected_psf);
        }
    }
}

#[test]
fn singledish_minweight_mfs_and_flags_affect_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ms = unpack_map_ms(dir.path());

    // MFS mode collapses 3 channels into 1.
    let mfs_prefix = dir.path().join("mfs_sd");
    let si_mfs = make_sd_imager(&ms, &mfs_prefix, "SF", 1, 0.0, "I", "mfs");
    assert_eq!(si_mfs.channels().expect("mfs nchan"), 1);
    assert!(!si_mfs.make_sd_image().expect("mfs makesdimage"));
    assert_eq!(
        open_f32(&dir.path().join("mfs_sd.image")).shape(),
        &[40, 40, 1, 1]
    );

    // minweight zeroes low-weight pixels in makeimage("singledish").
    let low_prefix = dir.path().join("mw_low");
    let hi_prefix = dir.path().join("mw_hi");
    let si_low = make_sd_imager(&ms, &low_prefix, "SF", 1, 0.0, "I", "cube");
    let si_hi = make_sd_imager(&ms, &hi_prefix, "SF", 1, 5.0, "I", "cube");
    let out_low = dir.path().join("out_low");
    let out_hi = dir.path().join("out_hi");
    si_low
        .make_image("singledish", &out_low.to_string_lossy(), "", 0)
        .unwrap();
    si_hi
        .make_image("singledish", &out_hi.to_string_lossy(), "", 0)
        .unwrap();
    let nz_low = read_all(&open_f32(&out_low))
        .iter()
        .filter(|&&v| v != 0.0)
        .count();
    let nz_hi = read_all(&open_f32(&out_hi))
        .iter()
        .filter(|&&v| v != 0.0)
        .count();
    assert!(
        nz_hi < nz_low,
        "expected high minweight to zero edge pixels: {nz_hi} vs {nz_low}"
    );

    // Flagging rows in a copied MS reduces total gridded weight cleanly.
    let ms_flagged = dir.path().join("map_flagged.ms");
    copy_dir_all(&ms, &ms_flagged);
    {
        let opts = casa_tables::TableOptions::new(&ms_flagged);
        let mut table = casa_tables::Table::open(opts.clone()).expect("open table");
        let n = table.row_count();
        let mut patch = table.prepare_patch().expect("prepare patch");
        for row in (0..n).step_by(2) {
            patch
                .set_cell(row, "FLAG_ROW", b(true))
                .expect("set FLAG_ROW");
        }
        table
            .prepare_write()
            .save(opts)
            .expect("save flagged table");
    }
    let f_prefix = dir.path().join("flagged_sd");
    let si_unflagged = make_sd_imager(
        &ms,
        &dir.path().join("unflagged_sd"),
        "SF",
        3,
        0.0,
        "I",
        "cube",
    );
    let si_flagged = make_sd_imager(&ms_flagged, &f_prefix, "SF", 3, 0.0, "I", "cube");
    si_unflagged.make_sd_image().unwrap();
    si_flagged.make_sd_image().unwrap();
    let w_all: f32 = read_all(&open_f32(&dir.path().join("unflagged_sd.weight"))).sum();
    let w_half: f32 = read_all(&open_f32(&dir.path().join("flagged_sd.weight"))).sum();
    assert!(w_half > 0.0 && w_half < w_all * 0.75);
}

#[test]
fn singledish_call_order_invalid_requests_collisions_and_cleanup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ms = unpack_map_ms(dir.path());

    // 1. Call order before selectdata/defineimage.
    let fresh = Imager::default();
    assert!(fresh.make_image("observed", "out", "", 0).is_err());
    assert!(fresh.make_sd_image().is_err());
    assert!(fresh.make_sd_psf().is_err());

    let prefix = dir.path().join("sd");
    let si = make_sd_imager(&ms, &prefix, "SF", 3, 0.0, "I", "cube");

    // 2. Cross-mode interferometric methods refused on SD imager.
    assert!(si.form(Product::Psf).is_err());
    assert!(si.form(Product::Pb).is_err());
    assert!(si.form(Product::Residual).is_err());
    assert!(si.apparent_sensitivity().is_err());
    assert!(si.get_density().is_err());

    // 3. Invalid makeimage arguments.
    assert!(matches!(
        si.make_image("bogus", &dir.path().join("bad").to_string_lossy(), "", 0),
        Err(ImagerError::Runtime(_))
    ));
    assert!(matches!(
        si.make_image("observed", "", "", 0),
        Err(ImagerError::Runtime(_))
    ));
    assert!(matches!(
        si.make_image("observed", &dir.path().join("bad").to_string_lossy(), "", 1),
        Err(ImagerError::Runtime(_))
    ));
    assert!(matches!(
        si.make_image("observed", &dir.path().join("bad").to_string_lossy(), "cimg", 0),
        Err(ImagerError::Unsupported(msg)) if msg.contains("#2792")
    ));
    assert!(matches!(
        si.make_image("holography", &dir.path().join("bad").to_string_lossy(), "", 0),
        Err(ImagerError::Unsupported(msg)) if msg.contains("#2792")
    ));

    // 4. Non-existent parent directory fails cleanly and leaves zero output or staging dirs.
    let missing_dir = dir.path().join("missing_parent_check");
    std::fs::create_dir(&missing_dir).unwrap();
    let bad_dest = missing_dir.join("no_such_subdir").join("out_model");
    assert!(
        si.make_image("model", &bad_dest.to_string_lossy(), "", 0)
            .is_err()
    );
    assert!(!bad_dest.exists());
    assert_eq!(std::fs::read_dir(&missing_dir).unwrap().count(), 0);

    // 5. Output collisions: regular file, symlink, incompatible shape, incompatible coords.
    let collision_dir = dir.path().join("collisions");
    std::fs::create_dir(&collision_dir).unwrap();

    let reg_file = collision_dir.join("regular_file");
    std::fs::write(&reg_file, b"keep-me").unwrap();
    assert!(
        si.make_image("singledish", &reg_file.to_string_lossy(), "", 0)
            .is_err()
    );
    assert_eq!(std::fs::read(&reg_file).unwrap(), b"keep-me");

    #[cfg(unix)]
    {
        let link_target = collision_dir.join("real_target");
        std::fs::write(&link_target, b"real").unwrap();
        let symlink_path = collision_dir.join("symlink_out");
        std::os::unix::fs::symlink(&link_target, &symlink_path).unwrap();
        assert!(
            si.make_image("singledish", &symlink_path.to_string_lossy(), "", 0)
                .is_err()
        );
        assert_eq!(std::fs::read(&link_target).unwrap(), b"real");
    }

    // Create a valid 2-channel image, then try to overwrite it from the 3-channel imager -> refused & preserved!
    let wrong_shape = collision_dir.join("wrong_shape");
    let si_2ch = make_sd_imager(&ms, &collision_dir.join("p2"), "SF", 2, 0.0, "I", "cube");
    si_2ch
        .make_image("singledish", &wrong_shape.to_string_lossy(), "", 0)
        .unwrap();
    let before_shape = read_all(&open_f32(&wrong_shape));
    assert!(
        si.make_image("singledish", &wrong_shape.to_string_lossy(), "", 0)
            .is_err()
    );
    assert_eq!(read_all(&open_f32(&wrong_shape)), before_shape);

    // Create a 3-channel image at a shifted phase center -> incompatible coordinates refused & preserved!
    let wrong_coords = collision_dir.join("wrong_coords");
    {
        let mut si_shift = Imager::default();
        let mut sel = Record::default();
        sel.upsert("msname", s(&ms.to_string_lossy()));
        sel.upsert("state", s("OBSERVE_TARGET#ON_SOURCE"));
        sel.upsert("datacolumn", s("data"));
        sel.upsert("readonly", b(true));
        si_shift.select(sel).unwrap();
        let mut imp = Record::default();
        imp.upsert(
            "imagename",
            s(&collision_dir.join("pshift").to_string_lossy()),
        );
        imp.upsert("imsize", iarr(&[40, 40]));
        imp.upsert("cell", sarr(&["3arcsec", "3arcsec"]));
        imp.upsert("phasecenter", s("J2000 18h01m00s -23d00m00s"));
        imp.upsert("stokes", s("I"));
        imp.upsert("specmode", s("cube"));
        imp.upsert("nchan", i(3));
        imp.upsert("start", i(0));
        imp.upsert("width", i(1));
        let mut grid = Record::default();
        grid.upsert("gridder", s("singledish"));
        grid.upsert(
            "imagename",
            s(&collision_dir.join("pshift").to_string_lossy()),
        );
        grid.upsert("convfunc", s("SF"));
        si_shift.define(imp, grid).unwrap();
        si_shift
            .make_image("singledish", &wrong_coords.to_string_lossy(), "", 0)
            .unwrap();
    }
    let before_coords = read_all(&open_f32(&wrong_coords));
    assert!(
        si.make_image("singledish", &wrong_coords.to_string_lossy(), "", 0)
            .is_err()
    );
    assert_eq!(read_all(&open_f32(&wrong_coords)), before_coords);

    // Verify no leftover hidden staging directories remain anywhere in collisions/.
    for entry in std::fs::read_dir(&collision_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.starts_with('.'), "leftover staging entry {name}");
    }

    // 6. Small (<32px) image refuses PSF normalization cleanly.
    let small_prefix = dir.path().join("small_sd");
    let mut si_small = Imager::default();
    let mut sel = Record::default();
    sel.upsert("msname", s(&ms.to_string_lossy()));
    sel.upsert("state", s("OBSERVE_TARGET#ON_SOURCE"));
    sel.upsert("readonly", b(true));
    si_small.select(sel).unwrap();
    let mut imp = Record::default();
    imp.upsert("imagename", s(&small_prefix.to_string_lossy()));
    imp.upsert("imsize", iarr(&[16, 16]));
    imp.upsert("cell", sarr(&["3arcsec", "3arcsec"]));
    imp.upsert("phasecenter", s("J2000 18h00m00s -23d00m00s"));
    imp.upsert("stokes", s("I"));
    imp.upsert("specmode", s("cube"));
    imp.upsert("nchan", i(1));
    let mut grid = Record::default();
    grid.upsert("gridder", s("singledish"));
    grid.upsert("imagename", s(&small_prefix.to_string_lossy()));
    si_small.define(imp, grid).unwrap();
    assert!(
        si_small
            .make_image(
                "psf",
                &dir.path().join("small_psf").to_string_lossy(),
                "",
                0
            )
            .is_err()
    );
    assert!(!dir.path().join("small_psf").exists());
}

fn copy_dir_all(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
