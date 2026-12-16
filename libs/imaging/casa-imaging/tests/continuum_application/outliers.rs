// SPDX-License-Identifier: LGPL-3.0-or-later

//! End-to-end execution tests for multi-domain outlier runs across MT-MFS,
//! cubes, Briggs weighting, deconvolvers, gridders, mosaics, and masks (#814).

use super::*;

fn read_product_array(base: &Path, suffix: &str) -> (Vec<usize>, ArrayD<f32>) {
    let image = PagedImage::<f32>::open(PathBuf::from(format!("{}{suffix}", base.display())))
        .unwrap_or_else(|error| panic!("open {}{suffix}: {error}", base.display()));
    let shape = image.shape().to_vec();
    let values = image
        .get_slice(&vec![0; shape.len()], &shape)
        .unwrap_or_else(|error| panic!("read {}{suffix}: {error}", base.display()));
    (shape, values)
}

fn read_product_with_mask(base: &Path, suffix: &str) -> (ArrayD<f32>, Option<ArrayD<bool>>) {
    let image = PagedImage::<f32>::open(PathBuf::from(format!("{}{suffix}", base.display())))
        .unwrap_or_else(|error| panic!("open {}{suffix}: {error}", base.display()));
    let shape = image.shape().to_vec();
    let values = image.get().expect("read values");
    let mask = image
        .get_mask_slice(&vec![0; shape.len()], &shape, &vec![1; shape.len()])
        .expect("read mask");
    (values, mask)
}

fn assert_finite_product(base: &Path, suffix: &str, expected_shape: &[usize]) {
    let (shape, values) = read_product_array(base, suffix);
    assert_eq!(shape, expected_shape, "{}{suffix} shape", base.display());
    assert!(
        values.iter().all(|value| value.is_finite()),
        "{}{suffix} contains non-finite values",
        base.display()
    );
}

fn write_outlier_file(path: &Path, outlier: &Path, body: &str) {
    std::fs::write(path, format!("imagename={}\n{body}\n", outlier.display()))
        .expect("write outlier definition");
}

#[test]
fn mtmfs_2_and_3_term_and_polarized_clean_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = four_spw_vla_measurement_set(root.path());
    for nterms in [2_usize, 3] {
        let main = root.path().join(format!("mtmfs-{nterms}-main"));
        let outlier = root.path().join(format!("mtmfs-{nterms}-outlier"));
        let outlier_file = root.path().join(format!("mtmfs-{nterms}.outlier"));
        write_outlier_file(
            &outlier_file,
            &outlier,
            "imsize=[20,20]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0005rad 0.4995rad",
        );
        let req = request(
            &ms,
            &main,
            json!({
                "ddid": null, "spw": "0~3", "channel_start": null, "channel_count": null,
                "deconvolver": "mtmfs", "nterms": nterms, "niter": 3, "cycleniter": 1,
                "nmajor": 2, "gain": 0.1, "outlierfile": outlier_file,
            }),
        );
        let outcome = execute(&req).expect("multi-domain MT-MFS execution");
        assert!(outcome.total_actual_minor_iterations > 0);
        for (domain, px) in [(&main, 16_usize), (&outlier, 20_usize)] {
            let plane = [px, px, 1, 1];
            for term in 0..nterms {
                assert_finite_product(domain, &format!(".residual.tt{term}"), &plane);
                assert_finite_product(domain, &format!(".model.tt{term}"), &plane);
                assert_finite_product(domain, &format!(".image.tt{term}"), &plane);
            }
            for term in 0..(2 * nterms - 1) {
                assert_finite_product(domain, &format!(".psf.tt{term}"), &plane);
                assert_finite_product(domain, &format!(".sumwt.tt{term}"), &[1, 1, 1, 1]);
            }
            assert_finite_product(domain, ".alpha", &plane);
            assert_finite_product(domain, ".alpha.error", &plane);
        }
    }
    check_polarized_mtmfs_outlier(root.path());
}

fn check_polarized_mtmfs_outlier(root: &Path) {
    let pol_ms = full_stokes_measurement_set(root);
    let main = root.join("mtmfs-iq-main");
    let outlier = root.join("mtmfs-iq-outlier");
    let outlier_file = root.join("mtmfs-iq.outlier");
    write_outlier_file(
        &outlier_file,
        &outlier,
        "imsize=[20,20]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0005rad 0.4995rad",
    );
    let req = request(
        &pol_ms,
        &main,
        json!({
            "ddid": null, "spw": "0", "channel_start": 0, "channel_count": 2,
            "stokes": "IQ", "deconvolver": "mtmfs", "nterms": 2,
            "niter": 2, "cycleniter": 1, "nmajor": 2, "gain": 0.1,
            "outlierfile": outlier_file,
        }),
    );
    execute(&req).expect("polarized IQ multi-domain MT-MFS execution");
    for (domain, px) in [(&main, 16_usize), (&outlier, 20_usize)] {
        let plane = [px, px, 2, 1];
        for sfx in [".psf.tt0", ".residual.tt0", ".model.tt0", ".image.tt0"] {
            assert_finite_product(domain, sfx, &plane);
        }
    }
}

#[test]
fn cube_hogbom_clean_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = spectral_line_measurement_set(root.path());
    let main = root.path().join("cube-main");
    let outlier = root.path().join("cube-outlier");
    let outlier_file = root.path().join("cube.outlier");
    write_outlier_file(
        &outlier_file,
        &outlier,
        "imsize=[20,20]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0005rad 0.4995rad",
    );
    let req = request(
        &ms,
        &main,
        json!({
            "specmode": "cube", "spw": "0:0~3", "channel_start": 0, "channel_count": 4,
            "start": "0", "width": "1", "outframe": "TOPO", "deconvolver": "hogbom",
            "niter": 2, "cycleniter": 1, "nmajor": 2, "gain": 0.1,
            "outlierfile": outlier_file,
        }),
    );
    let outcome = execute(&req).expect("multi-domain cube clean");
    assert!(outcome.total_actual_minor_iterations > 0);
    for (domain, px) in [(&main, 16_usize), (&outlier, 20_usize)] {
        let cube = [px, px, 1, 4];
        for sfx in [".psf", ".residual", ".model", ".image"] {
            assert_finite_product(domain, sfx, &cube);
        }
        assert_finite_product(domain, ".sumwt", &[1, 1, 1, 4]);
    }
}

#[test]
fn briggs_clark_and_multiscale_with_larger_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = full_stokes_measurement_set(root.path());
    for deconvolver in ["clark", "multiscale"] {
        let main = root.path().join(format!("{deconvolver}-main"));
        let outlier = root.path().join(format!("{deconvolver}-outlier"));
        let outlier_file = root.path().join(format!("{deconvolver}.outlier"));
        write_outlier_file(
            &outlier_file,
            &outlier,
            "imsize=[80,80]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0005rad 0.4995rad",
        );
        let mut overrides = json!({
            "weighting": "briggs", "robust": 0.5, "deconvolver": deconvolver,
            "imsize": 64, "cell": "1arcsec", "niter": 3, "cycleniter": 1, "nmajor": 2,
            "gain": 0.1, "outlierfile": outlier_file,
        });
        if deconvolver == "multiscale" {
            overrides["scales"] = json!([0, 3]);
        }
        let outcome = execute(&request(&ms, &main, overrides)).expect("Briggs larger outlier");
        assert!(outcome.total_actual_minor_iterations > 0);
        for (domain, px) in [(&main, 64_usize), (&outlier, 80_usize)] {
            for sfx in [".psf", ".residual", ".model", ".image"] {
                assert_finite_product(domain, sfx, &[px, px, 1, 1]);
            }
            assert_finite_product(domain, ".sumwt", &[1, 1, 1, 1]);
        }
    }
}

#[test]
fn wprojection_and_mixed_gridders_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = full_stokes_measurement_set(root.path());
    for (label, main_gridder, main_w, outlier_override) in [
        ("both-wp", "wproject", 8, ""),
        ("std-wp", "standard", 1, "gridder=wproject\nwprojplanes=8\n"),
        ("wp-std", "wproject", 8, "gridder=standard\n"),
    ] {
        let main = root.path().join(format!("{label}-main"));
        let outlier = root.path().join(format!("{label}-outlier"));
        let outlier_file = root.path().join(format!("{label}.outlier"));
        let body = format!(
            "imsize=[80,80]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0005rad 0.4995rad\n{outlier_override}"
        );
        write_outlier_file(&outlier_file, &outlier, &body);
        let req = request(
            &ms,
            &main,
            json!({
                "imsize": 64, "cell": "1arcsec",
                "gridder": main_gridder, "wprojplanes": main_w,
                "niter": 2, "cycleniter": 1, "nmajor": 2, "gain": 0.1,
                "outlierfile": outlier_file,
            }),
        );
        execute(&req).unwrap_or_else(|e| panic!("{label}: {e}"));
        for (domain, px) in [(&main, 64_usize), (&outlier, 80_usize)] {
            for sfx in [".psf", ".residual", ".model", ".image"] {
                assert_finite_product(domain, sfx, &[px, px, 1, 1]);
            }
        }
    }
}

#[test]
fn mosaic_clean_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = synthetic_observation::multi_field_observation_as(root.path(), 4, 2, "ALMA");
    let main = root.path().join("mosaic-main");
    let outlier = root.path().join("mosaic-outlier");
    let outlier_file = root.path().join("mosaic.outlier");
    write_outlier_file(
        &outlier_file,
        &outlier,
        "imsize=[144,144]\ncell=[0.012arcsec,0.012arcsec]\nphasecenter=J2000 18h00m00s -23d00m00.5s",
    );
    let req = imaging::request(json!({
        "vis": ms,
        "imagename": main,
        "field": "0,1",
        "gridder": "mosaic",
        "specmode": "mfs",
        "deconvolver": "hogbom",
        "imsize": 128,
        "cell": format!("{}arcsec", synthetic_observation::CELL_ARCSEC),
        "phasecenter": "J2000 18h00m00s -23d00m00s",
        "write_pb": true,
        "niter": 2,
        "cycleniter": 1,
        "nmajor": 2,
        "gain": 0.1,
        "threshold": "0Jy",
        "outlierfile": outlier_file,
    }));
    let outcome = execute(&req).expect("multi-domain mosaic clean");
    assert!(outcome.total_actual_minor_iterations > 0);
    for (domain, px) in [(&main, 128_usize), (&outlier, 144_usize)] {
        for sfx in [".psf", ".pb", ".residual", ".model", ".image"] {
            assert_finite_product(domain, sfx, &[px, px, 1, 1]);
        }
    }
}

#[test]
fn pbmask_and_box_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = alma_primary_beam_measurement_set(root.path());
    for (label, extra, outlier_mask) in [
        ("pb", json!({ "usemask": "pb", "pbmask": 0.5 }), ""),
        (
            "user-box-pbmask",
            json!({ "usemask": "user", "mask": "box[[16pix,16pix],[47pix,47pix]]", "pbmask": 0.5 }),
            "usemask=user\nmask=circle[[32pix,32pix],12pix]\n",
        ),
    ] {
        let main = root.path().join(format!("{label}-main"));
        let outlier = root.path().join(format!("{label}-outlier"));
        let outlier_file = root.path().join(format!("{label}.outlier"));
        let body = format!(
            "imsize=[64,64]\ncell=[5arcsec,5arcsec]\nphasecenter=J2000 1.0002rad 0.5rad\n{outlier_mask}"
        );
        write_outlier_file(&outlier_file, &outlier, &body);
        let mut overrides = json!({
            "ddid": null, "spw": "0~1", "channel_start": null, "channel_count": null,
            "imsize": 64, "cell": "5arcsec", "write_pb": true,
            "niter": 2, "cycleniter": 1, "nmajor": 2, "gain": 0.1,
            "outlierfile": outlier_file,
        });
        overrides
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        execute(&request(&ms, &main, overrides)).expect("pbmask outlier clean");
        for domain in [&main, &outlier] {
            for sfx in [".psf", ".pb", ".mask", ".residual", ".model", ".image"] {
                assert_finite_product(domain, sfx, &[64, 64, 1, 1]);
            }
            let (pb, _) = read_product_with_mask(domain, ".pb");
            let (mask, _) = read_product_with_mask(domain, ".mask");
            let (model, _) = read_product_with_mask(domain, ".model");
            assert!(
                mask.iter().any(|&v| v == 0.0) && mask.iter().any(|&v| v != 0.0),
                "{label} {} mask must partially cut field",
                domain.display()
            );
            assert!(
                mask.iter()
                    .zip(pb.iter())
                    .all(|(&m, &p)| (p > 0.5) || m == 0.0),
                "{label} {} mask must vanish below pbmask",
                domain.display()
            );
            assert!(
                model
                    .iter()
                    .zip(mask.iter())
                    .all(|(&v, &m)| m != 0.0 || v == 0.0),
                "{label} {} model outside mask",
                domain.display()
            );
        }
    }
}

#[test]
fn automask_inherited_and_mixed_with_outlier() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = alma_primary_beam_measurement_set(root.path());
    for (label, outlier_mask) in [
        ("inherited", ""),
        ("mixed", "usemask=user\nmask=circle[[10pix,10pix],4pix]\n"),
    ] {
        let main = root.path().join(format!("auto-{label}-main"));
        let outlier = root.path().join(format!("auto-{label}-outlier"));
        let outlier_file = root.path().join(format!("auto-{label}.outlier"));
        let body = format!(
            "imsize=[20,20]\ncell=[1arcsec,1arcsec]\nphasecenter=J2000 1.0002rad 0.5rad\n{outlier_mask}"
        );
        write_outlier_file(&outlier_file, &outlier, &body);
        let req = request(
            &ms,
            &main,
            json!({
                "ddid": null, "spw": "0~1", "channel_start": null, "channel_count": null,
                "usemask": "auto-multithresh",
                "sidelobethreshold": 0.0, "noisethreshold": 0.0, "lownoisethreshold": 0.0,
                "negativethreshold": 0.0, "minbeamfrac": 0.0, "growiterations": 0,
                "write_pb": true, "niter": 2, "cycleniter": 1, "nmajor": 2, "gain": 0.1,
                "outlierfile": outlier_file,
            }),
        );
        execute(&req).unwrap_or_else(|e| panic!("auto-{label}: {e}"));
        for (domain, px) in [(&main, 16_usize), (&outlier, 20_usize)] {
            for sfx in [".psf", ".mask", ".residual", ".model", ".image"] {
                assert_finite_product(domain, sfx, &[px, px, 1, 1]);
            }
        }
        if label == "mixed" {
            let (mask, _) = read_product_with_mask(&outlier, ".mask");
            let (model, _) = read_product_with_mask(&outlier, ".model");
            let nonzero = mask.iter().filter(|&&v| v != 0.0).count();
            assert!(
                nonzero > 0 && nonzero < 400,
                "outlier user circle mask: {nonzero}"
            );
            assert!(
                model
                    .iter()
                    .zip(mask.iter())
                    .all(|(&v, &m)| m != 0.0 || v == 0.0),
                "mixed outlier model outside user mask"
            );
        }
    }
}

#[test]
fn outlier_clean_with_savemodel_modelcolumn_writes_summed_model_data() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = full_stokes_measurement_set(root.path());
    let main_only_ms = root.path().join("main-only.ms");
    let outlier_only_ms = root.path().join("outlier-only.ms");
    copy_dir_all(&ms, &main_only_ms);
    copy_dir_all(&ms, &outlier_only_ms);

    let main = root.path().join("savemodel-main");
    let outlier = root.path().join("savemodel-outlier");
    let outlier_file = root.path().join("savemodel.outlier");
    let outlier_phasecenter = "J2000 1.0005rad 0.4995rad";
    write_outlier_file(
        &outlier_file,
        &outlier,
        &format!("imsize=[64,64]\ncell=[1arcsec,1arcsec]\nphasecenter={outlier_phasecenter}"),
    );

    let req = request(
        &ms,
        &main,
        json!({
            "imsize": 64,
            "cell": "1arcsec",
            "deconvolver": "multiscale",
            "scales": [0, 3],
            "weighting": "briggs",
            "robust": 0.0,
            "niter": 4,
            "cycleniter": 2,
            "nmajor": 2,
            "gain": 0.1,
            "savemodel": "modelcolumn",
            "outlierfile": outlier_file,
        }),
    );
    let outcome = execute(&req).expect("multi-domain savemodel execution");
    assert!(outcome.total_actual_minor_iterations > 0);
    assert!(
        outcome
            .visibility_products
            .as_ref()
            .is_some_and(|products| products.sample_count() > 0),
        "multi-domain run writes MODEL_DATA"
    );

    let main_model_img = PathBuf::from(format!("{}.model", main.display()));
    let outlier_model_img = PathBuf::from(format!("{}.model", outlier.display()));
    execute(&request(
        &main_only_ms,
        &root.path().join("predict-main"),
        json!({
            "imsize": 64,
            "cell": "1arcsec",
            "niter": 0,
            "calcres": false,
            "startmodel": main_model_img,
            "savemodel": "modelcolumn",
        }),
    ))
    .expect("predict main model");
    execute(&request(
        &outlier_only_ms,
        &root.path().join("predict-outlier"),
        json!({
            "imsize": 64,
            "cell": "1arcsec",
            "phasecenter": outlier_phasecenter,
            "niter": 0,
            "calcres": false,
            "startmodel": outlier_model_img,
            "savemodel": "modelcolumn",
        }),
    ))
    .expect("predict outlier model");

    let read_model = |path: &Path| {
        let reopened = MeasurementSet::open(path).expect("reopen MS");
        let column = reopened
            .data_column(VisibilityDataColumn::ModelData)
            .expect("MODEL_DATA");
        (0..reopened.main_table().row_count())
            .map(|row| {
                let ArrayValue::Complex32(arr) = column.get(row).expect("MODEL_DATA row") else {
                    panic!("complex MODEL_DATA");
                };
                arr[[0, 0]]
            })
            .collect::<Vec<_>>()
    };

    let combined = read_model(&ms);
    let main_pred = read_model(&main_only_ms);
    let outlier_pred = read_model(&outlier_only_ms);
    let mut max_diff = 0.0_f32;
    let mut nonzero = 0_usize;
    for ((&got, &a), &b) in combined.iter().zip(&main_pred).zip(&outlier_pred) {
        assert!(got.re.is_finite() && got.im.is_finite());
        if got.norm() > 1.0e-9 {
            nonzero += 1;
        }
        max_diff = max_diff.max((got - (a + b)).norm());
    }
    assert!(nonzero > 0, "combined MODEL_DATA must be non-zero");
    assert!(
        max_diff <= 1.0e-5,
        "multi-domain MODEL_DATA should equal sum of per-domain predictions (max_diff={max_diff:e})"
    );
}

fn copy_dir_all(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create dir");
    for entry in std::fs::read_dir(src).expect("read dir") {
        let entry = entry.expect("dir entry");
        let target = dst.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy file");
        }
    }
}
