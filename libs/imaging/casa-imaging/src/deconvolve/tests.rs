// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    StokesCoordinate, StokesType,
};
use casa_core::measures::{direction::DirectionRef, frequency::FrequencyRef};
use casa_images::{GaussianBeam, ImageBeamSet, ImageInfo, PagedImage};
use casa_imaging_runtime::{HostResources, ResourcePolicy};
use ndarray::{ArrayD, IxDyn};
use serde_json::{Map, Value, json};

use crate::{Cancel, RunContext};

use super::{
    DeconvolveError, DeconvolveRequest, default_deconvolve_parameters, execute_deconvolve,
};

fn test_context() -> RunContext {
    RunContext {
        host: HostResources::detect().expect("host resources"),
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: 1 << 30,
        },
        cancel: Cancel::new(),
        summary: None,
    }
}

fn summary_context(prefix: &Path, niter: usize) -> (RunContext, std::path::PathBuf) {
    let path = prefix.with_extension("summary.json");
    let mut context = test_context();
    context.summary = Some(crate::SummaryTarget {
        path: path.clone(),
        request: json!({"imagename": prefix, "niter": niter}),
    });
    (context, path)
}

fn test_coordinates(channels: usize, stokes: Vec<StokesType>) -> CoordinateSystem {
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-4.848_136_8e-6, 4.848_136_8e-6],
        [32.0, 32.0],
    ));
    coords.add_coordinate(StokesCoordinate::new(stokes));
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.4e9,
        1.0e6,
        0.0,
        1.420_405_75e9,
    ));
    let _ = channels;
    coords
}

fn write_gaussian_psf_and_residual(
    prefix: &Path,
    nx: usize,
    ny: usize,
    pols: usize,
    channels: usize,
    sources: &[(usize, usize, f32)],
) {
    let stokes = match pols {
        1 => vec![StokesType::I],
        2 => vec![StokesType::I, StokesType::V],
        _ => vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
    };
    let coords = test_coordinates(channels, stokes);
    let sigma = 2.0_f64;
    let cx = nx / 2;
    let cy = ny / 2;
    let gaussian =
        |dx: f64, dy: f64| -> f32 { (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32 };

    let psf_data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, pols, channels]), |idx| {
        gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
    });
    let mut psf = PagedImage::<f32>::create(
        vec![nx, ny, pols, channels],
        coords.clone(),
        format!("{}.psf", prefix.display()),
    )
    .unwrap();
    psf.put_slice(&psf_data, &[0; 4]).unwrap();
    psf.set_units("Jy/beam").unwrap();
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    psf.set_image_info(&ImageInfo {
        beam_set: ImageBeamSet::from_grid(vec![
            vec![
                GaussianBeam {
                    major: fwhm_rad,
                    minor: fwhm_rad,
                    position_angle: 0.0,
                };
                pols
            ];
            channels
        ]),
        ..ImageInfo::default()
    })
    .unwrap();
    psf.save().unwrap();

    let res_data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, pols, channels]), |idx| {
        let ch_scale = 1.0 + 0.1 * idx[3] as f32;
        sources
            .iter()
            .map(|&(sx, sy, amp)| {
                amp * ch_scale * gaussian(idx[0] as f64 - sx as f64, idx[1] as f64 - sy as f64)
            })
            .sum()
    });
    let mut res = PagedImage::<f32>::create(
        vec![nx, ny, pols, channels],
        coords,
        format!("{}.residual", prefix.display()),
    )
    .unwrap();
    res.put_slice(&res_data, &[0; 4]).unwrap();
    res.set_units("Jy/beam").unwrap();
    res.save().unwrap();
}

fn params_with(overrides: Value) -> Map<String, Value> {
    let mut map = default_deconvolve_parameters();
    if let Some(obj) = overrides.as_object() {
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    map
}

#[test]
fn request_validation_checks_imagename_and_interactive() {
    let err =
        DeconvolveRequest::from_parameters(&params_with(json!({ "imagename": "" }))).unwrap_err();
    assert!(err.message.contains("imagename"), "{err:?}");

    let err = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": "test",
        "interactive": true
    })))
    .unwrap_err();
    assert_eq!(err.parameter, "interactive");

    let req =
        DeconvolveRequest::from_parameters(&params_with(json!({ "imagename": "test" }))).unwrap();
    assert_eq!(req.imaging.niter, 100);
}

#[test]
fn prechecks_reject_missing_inputs_startmodel_collision_and_missing_pb() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("im");
    let req =
        DeconvolveRequest::from_parameters(&params_with(json!({ "imagename": prefix }))).unwrap();
    assert!(matches!(
        execute_deconvolve(req, test_context()),
        Err(DeconvolveError::MissingInputImage { .. })
    ));

    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 1.0)]);

    let req_nsigma = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "nsigma": 3.0,
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(req_nsigma, test_context()),
        Err(DeconvolveError::MissingPrimaryBeam { .. })
    ));

    let req_mask = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "mask": dir.path().join("missing.mask").display().to_string(),
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(req_mask, test_context()),
        Err(DeconvolveError::MissingMaskImage { .. })
    ));

    let coords = test_coordinates(1, vec![StokesType::I]);
    let mut existing_model = PagedImage::<f32>::create(
        vec![32, 32, 1, 1],
        coords.clone(),
        format!("{}.model", prefix.display()),
    )
    .unwrap();
    existing_model.set_units("Jy/pixel").unwrap();
    existing_model.save().unwrap();

    let start_path = dir.path().join("start.model");
    let mut start = PagedImage::<f32>::create(vec![32, 32, 1, 1], coords, &start_path).unwrap();
    start.set_units("Jy/pixel").unwrap();
    start.save().unwrap();

    let req_col = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "startmodel": start_path,
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(req_col, test_context()),
        Err(DeconvolveError::StartModelWithExistingModel { .. })
    ));
}

#[test]
fn niter_zero_and_hogbom_produce_expected_products() {
    let dir = tempfile::tempdir().unwrap();
    let p0 = dir.path().join("dirty");
    write_gaussian_psf_and_residual(&p0, 32, 32, 1, 1, &[(16, 16, 1.0)]);

    let req0 = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": p0,
        "niter": 0,
        "restoration": false,
    })))
    .unwrap();
    let out0 = execute_deconvolve(req0, test_context()).unwrap();
    assert!(out0.zero_iterations_stop);
    assert_eq!(out0.total_minor_iterations, 0);
    assert!(dir.path().join("dirty.mask").exists());
    assert!(!dir.path().join("dirty.model").exists());
    assert!(!dir.path().join("dirty.image").exists());

    let p1 = dir.path().join("clean");
    write_gaussian_psf_and_residual(&p1, 32, 32, 1, 1, &[(16, 16, 2.0)]);
    let req1 = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": p1,
        "deconvolver": "hogbom",
        "niter": 25,
        "gain": 0.2,
    })))
    .unwrap();
    let (context, path) = summary_context(&p1, 25);
    let out1 = execute_deconvolve(req1, context).unwrap();
    assert!(!out1.zero_iterations_stop);
    assert_eq!(out1.total_minor_iterations, 25);
    assert!(out1.minor_cycles[0].final_peak_flux < out1.minor_cycles[0].initial_peak_flux);
    let products = ["residual", "model", "image", "mask"].map(|ext| p1.with_extension(ext));
    for product in &products {
        assert!(product.exists(), "missing {}", product.display());
    }
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["status"], "completed");
    assert_eq!(saved["minor_cycles"], 1);
    assert_eq!(saved["minor_iterations"], 25);
    assert_eq!(saved["stop"]["stopcode"], 1);
    assert_eq!(saved["phases"][1]["name"], "minor cycle");
    assert_eq!(saved["products"], json!(products));
}

#[test]
fn hogbom_checks_the_casa_float_threshold_before_and_during_cleaning() {
    // CASA 6.7.6.14 deconvolve, gain 1/2. The first two peaks are on
    // opposite sides of the 1% guard after rounding the threshold to Float.
    // Exactly 1% permits cleaning. An exact minor-cycle tie takes another step.
    for (threshold, peak, steps) in [
        ("2mJy", 0.002_02, 0),
        ("120uJy", 0.000_121_2, 1),
        ("25Jy", 25.25, 1),
        ("10mJy", 0.02, 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("point");
        write_gaussian_psf_and_residual(&prefix, 64, 64, 1, 1, &[(24, 36, peak)]);
        let request = DeconvolveRequest::from_parameters(&params_with(json!({
            "imagename": prefix, "niter": 3, "gain": 0.5,
            "threshold": threshold, "restoration": false,
        })))
        .unwrap();
        let outcome = execute_deconvolve(request, test_context()).unwrap();
        assert_eq!(outcome.total_minor_iterations, steps, "{threshold}");
        assert_eq!(outcome.zero_iterations_stop, steps == 0);
        assert_eq!(prefix.with_extension("model").exists(), steps > 0);
        let residual = PagedImage::<f32>::open(prefix.with_extension("residual")).unwrap();
        assert_eq!(
            residual.get().unwrap()[[24, 36, 0, 0]],
            peak / (1 << steps) as f32
        );
    }
}

thread_local! {
    pub(super) static CANCEL_AFTER_STAGING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[test]
fn cancellation_after_staging_preserves_the_previous_clean() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("clean");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 2.0)]);
    let request = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix, "niter": 2,
    })))
    .unwrap();
    execute_deconvolve(request.clone(), test_context()).unwrap();
    // Even replacing an unchanged mask would lose its marker.
    let markers = ["psf", "residual", "model", "image", "mask"].map(|ext| {
        let marker = prefix.with_extension(ext).join("original");
        std::fs::write(&marker, []).unwrap();
        marker
    });
    let (context, path) = summary_context(&prefix, 2);
    CANCEL_AFTER_STAGING.set(true);
    assert!(matches!(
        execute_deconvolve(request, context),
        Err(DeconvolveError::Cancelled)
    ));
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["status"], "cancelled");
    assert_eq!(saved["minor_cycles"], 1);
    assert_eq!(saved["minor_iterations"], 2);
    assert_eq!(saved["stop"]["stopcode"], 1);
    assert_eq!(saved["products"], json!([]));
    for marker in &markers {
        assert!(marker.exists(), "replaced {}", marker.display());
    }
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        markers.len() + 1
    );
}

#[test]
fn failed_publication_reports_only_the_members_already_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("clean");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 2.0)]);
    let request = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix, "niter": 2,
    })))
    .unwrap();
    let (context, path) = summary_context(&prefix, 2);

    // A plain file blocks the third member after the residual and model.
    let image = prefix.with_extension("image");
    std::fs::write(&image, b"keep").unwrap();
    let residual = prefix.with_extension("residual");
    let marker = residual.join("original");
    std::fs::write(&marker, []).unwrap();
    assert!(matches!(
        execute_deconvolve(request, context),
        Err(DeconvolveError::Products(_))
    ));
    let model = prefix.with_extension("model");
    assert!(!marker.exists() && residual.is_dir() && model.is_dir());
    assert_eq!(std::fs::read(image).unwrap(), b"keep");
    assert!(!prefix.with_extension("mask").exists());

    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["status"], "failed");
    assert_eq!(saved["minor_cycles"], 1);
    assert_eq!(saved["minor_iterations"], 2);
    assert_eq!(saved["stop"]["stopcode"], 1);
    assert_eq!(saved["products"], json!([residual, model]));
}

#[test]
fn multiscale_cube_and_startmodel_execute_cleanly() {
    let dir = tempfile::tempdir().unwrap();

    // Multiscale cube (2 channels)
    let pc = dir.path().join("cube_ms");
    write_gaussian_psf_and_residual(&pc, 32, 32, 1, 2, &[(16, 16, 1.5)]);
    let req_c = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": pc,
        "deconvolver": "multiscale",
        "scales": [0, 3],
        "niter": 10,
    })))
    .unwrap();
    let out_c = execute_deconvolve(req_c, test_context()).unwrap();
    assert_eq!(out_c.total_minor_iterations, 20);
    assert_eq!(out_c.plane_rows.cycles[0].len(), 2);

    // Startmodel seeding (without existing .model)
    let ps = dir.path().join("seeded");
    write_gaussian_psf_and_residual(&ps, 32, 32, 1, 1, &[(16, 16, 1.0)]);
    let start_path = dir.path().join("init.model");
    let mut start = PagedImage::<f32>::create(
        vec![32, 32, 1, 1],
        test_coordinates(1, vec![StokesType::I]),
        &start_path,
    )
    .unwrap();
    start.set_units("Jy/pixel").unwrap();
    let mut arr = ArrayD::zeros(IxDyn(&[32, 32, 1, 1]));
    arr[[16, 16, 0, 0]] = 0.25;
    start.put_slice(&arr, &[0; 4]).unwrap();
    start.save().unwrap();

    let req_s = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": ps,
        "startmodel": start_path,
        "niter": 5,
    })))
    .unwrap();
    let out_s = execute_deconvolve(req_s, test_context()).unwrap();
    assert_eq!(out_s.total_minor_iterations, 5);
    assert!((out_s.plane_rows.start_model_flux[0].1 - 0.25).abs() < 1e-4);
}

fn write_two_term_images(prefix: &Path, nx: usize, ny: usize) {
    let coords = test_coordinates(1, vec![StokesType::I]);
    let sigma = 2.0_f64;
    let cx = nx / 2;
    let cy = ny / 2;
    let gaussian =
        |dx: f64, dy: f64| -> f32 { (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32 };
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    let psf_scale = [1.0_f32, 0.0_f32, 0.05_f32];
    for (term, scale) in psf_scale.into_iter().enumerate() {
        let data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
            scale * gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
        });
        let mut img = PagedImage::<f32>::create(
            vec![nx, ny, 1, 1],
            coords.clone(),
            format!("{}.psf.tt{term}", prefix.display()),
        )
        .unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        if term == 0 {
            img.set_image_info(&ImageInfo {
                beam_set: ImageBeamSet::new(GaussianBeam {
                    major: fwhm_rad,
                    minor: fwhm_rad,
                    position_angle: 0.0,
                }),
                ..ImageInfo::default()
            })
            .unwrap();
        }
        img.save().unwrap();
    }
    for (term, amp) in [(0, 2.0_f32), (1, -0.5_f32)] {
        let data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
            amp * gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
        });
        let mut img = PagedImage::<f32>::create(
            vec![nx, ny, 1, 1],
            coords.clone(),
            format!("{}.residual.tt{term}", prefix.display()),
        )
        .unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        img.set_units(if term == 0 { "Jy/beam" } else { "K" })
            .unwrap();
        img.save().unwrap();
    }
}

#[test]
fn odd_taylor_restoration_fails_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("odd");
    write_two_term_images(&prefix, 33, 33);
    let markers = ["tt0", "tt1"].map(|term| {
        let marker = prefix
            .with_extension(format!("residual.{term}"))
            .join("original");
        std::fs::write(&marker, []).unwrap();
        marker
    });
    let request = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix, "deconvolver": "mtmfs", "nterms": 2, "scales": [0],
        "niter": 5, "gain": 0.2,
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(request, test_context()),
        Err(DeconvolveError::Products(
            casa_imaging_products::ProductsError::UnsupportedProblem
        ))
    ));
    assert!(markers.iter().all(|marker| marker.is_file()));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 5);
}

#[test]
fn mtmfs_two_terms_produces_taylor_and_spectral_index_products() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("mfs");
    write_two_term_images(&prefix, 32, 32);
    let req = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0],
        "niter": 15,
    })))
    .unwrap();
    let out = execute_deconvolve(req, test_context()).unwrap();
    assert_eq!(out.total_minor_iterations, 15);
    for (term, unit) in [(0, "Jy/beam"), (1, "K")] {
        let path = dir.path().join(format!("mfs.residual.tt{term}"));
        assert_eq!(PagedImage::<f32>::read_header(path, 0).unwrap().units, unit);
    }
    for suffix in [
        "model.tt0",
        "model.tt1",
        "image.tt0",
        "image.tt1",
        "alpha",
        "alpha.error",
        "mask",
    ] {
        assert!(
            dir.path().join(format!("mfs.{suffix}")).exists(),
            "missing mfs.{suffix}"
        );
    }
}

#[test]
fn mtmfs_full_plane_residual_updates_outside_patch() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("mt128");
    let (nx, ny) = (128, 128);
    let coords = test_coordinates(1, vec![StokesType::I]);
    let sigma = 2.5_f64;
    let cx = nx / 2;
    let cy = ny / 2;
    // Slowly decaying wing so PSF extends past the 80px patch (half-width 40).
    let psf_val = |dx: f64, dy: f64| -> f32 {
        let r2 = dx * dx + dy * dy;
        (0.8 * (-r2 / (2.0 * sigma * sigma)).exp() + 0.2 * (-r2 / (2.0 * 24.0 * 24.0)).exp()) as f32
    };
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    for (term, scale) in [1.0_f32, 0.0_f32, 0.05_f32].into_iter().enumerate() {
        let data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
            scale * psf_val(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
        });
        let mut img = PagedImage::<f32>::create(
            vec![nx, ny, 1, 1],
            coords.clone(),
            format!("{}.psf.tt{term}", prefix.display()),
        )
        .unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        if term == 0 {
            img.set_image_info(&ImageInfo {
                beam_set: ImageBeamSet::new(GaussianBeam {
                    major: fwhm_rad,
                    minor: fwhm_rad,
                    position_angle: 0.0,
                }),
                ..ImageInfo::default()
            })
            .unwrap();
        }
        img.save().unwrap();
    }
    let far_x = 12_usize;
    let far_y = 64_usize;
    let mut initial_far_res = [0.0_f32; 2];
    for (term, amp) in [(0, 2.0_f32), (1, -0.4_f32)] {
        let data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
            amp * psf_val(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
        });
        initial_far_res[term] = data[[far_x, far_y, 0, 0]];
        let mut img = PagedImage::<f32>::create(
            vec![nx, ny, 1, 1],
            coords.clone(),
            format!("{}.residual.tt{term}", prefix.display()),
        )
        .unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        img.set_units("Jy/beam").unwrap();
        img.save().unwrap();
    }

    let req = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0],
        "niter": 10,
        "gain": 0.5,
        "restoration": false,
    })))
    .unwrap();
    let out = execute_deconvolve(req, test_context()).unwrap();
    assert_eq!(out.total_minor_iterations, 10);

    let res0 = PagedImage::<f32>::open(format!("{}.residual.tt0", prefix.display())).unwrap();
    let res0_data = res0.get().unwrap();
    let far_after = res0_data[[far_x, far_y, 0, 0]];
    assert!(
        far_after.abs() < initial_far_res[0].abs() * 0.5,
        "far residual outside 80px patch should decrease: before={}, after={far_after}",
        initial_far_res[0]
    );
}

#[test]
fn blank_cube_channel_and_nonfinite_pixels_are_handled_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("cube_blank");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 3, &[(16, 16, 1.5)]);

    // Blank out channel 1 PSF (all zero), and inject NaNs into channel 2 corner.
    let psf_path = format!("{}.psf", prefix.display());
    let mut psf = PagedImage::<f32>::open(&psf_path).unwrap();
    let mut psf_arr = psf.get().unwrap();
    for x in 0..32 {
        for y in 0..32 {
            psf_arr[[x, y, 0, 1]] = 0.0;
        }
    }
    psf.put_slice(&psf_arr, &[0; 4]).unwrap();
    psf.save().unwrap();

    let res_path = format!("{}.residual", prefix.display());
    let mut res = PagedImage::<f32>::open(&res_path).unwrap();
    let mut res_arr = res.get().unwrap();
    res_arr[[0, 0, 0, 2]] = f32::NAN;
    res_arr[[1, 0, 0, 2]] = f32::INFINITY;
    res.put_slice(&res_arr, &[0; 4]).unwrap();
    res.save().unwrap();

    let req = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "deconvolver": "hogbom",
        "niter": 5,
    })))
    .unwrap();
    let out = execute_deconvolve(req, test_context()).unwrap();
    // 2 valid channels * 5 iters = 10 total minor iterations; channel 1 skipped cleanly.
    assert_eq!(out.total_minor_iterations, 10);

    let after = PagedImage::<f32>::open(&res_path).unwrap().get().unwrap();
    assert!(after.iter().all(|v| v.is_finite()));
}

#[test]
fn validation_rejects_shape_and_axis_order_mismatches() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("badshape");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 1.0)]);

    // Replace PSF with mismatched 16x16 shape.
    std::fs::remove_dir_all(format!("{}.psf", prefix.display())).unwrap();
    let mut bad_psf = PagedImage::<f32>::create(
        vec![16, 16, 1, 1],
        test_coordinates(1, vec![StokesType::I]),
        format!("{}.psf", prefix.display()),
    )
    .unwrap();
    bad_psf
        .put_slice(&ArrayD::from_elem(IxDyn(&[16, 16, 1, 1]), 1.0_f32), &[0; 4])
        .unwrap();
    bad_psf.save().unwrap();

    let req = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "niter": 5,
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(req, test_context()),
        Err(DeconvolveError::InvalidImage { .. })
    ));

    // Also test transposed-axis residual (Spectral before Direction).
    let prefix2 = dir.path().join("badaxes");
    write_gaussian_psf_and_residual(&prefix2, 32, 32, 1, 1, &[(16, 16, 1.0)]);
    std::fs::remove_dir_all(format!("{}.residual", prefix2.display())).unwrap();
    let mut bad_coords = CoordinateSystem::new();
    bad_coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.4e9,
        1.0e6,
        0.0,
        1.420_405_75e9,
    ));
    bad_coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    bad_coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-4.848_136_8e-6, 4.848_136_8e-6],
        [16.0, 16.0],
    ));
    let mut bad_res = PagedImage::<f32>::create(
        vec![1, 1, 32, 32],
        bad_coords,
        format!("{}.residual", prefix2.display()),
    )
    .unwrap();
    bad_res
        .put_slice(&ArrayD::from_elem(IxDyn(&[1, 1, 32, 32]), 0.5_f32), &[0; 4])
        .unwrap();
    bad_res.save().unwrap();
    let req2 = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix2,
        "niter": 5,
    })))
    .unwrap();
    assert!(matches!(
        execute_deconvolve(req2, test_context()),
        Err(DeconvolveError::InvalidImage { .. })
    ));
}

#[test]
fn startmodel_filters_empty_entries_and_merges_mtmfs_terms() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("sm_test");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 1.5)]);

    // Empty startmodel list entries are ignored.
    let req_empty = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "startmodel": ["", "", ""],
        "niter": 5,
        "restoration": false,
    })))
    .unwrap();
    let out = execute_deconvolve(req_empty, test_context()).unwrap();
    assert_eq!(out.total_minor_iterations, 5);

    // Multi-term: existing .model.tt0 + startmodel=["", "other.model.tt1", ""] merges cleanly,
    // and specifying a term that already exists errors out cleanly.
    let mt = dir.path().join("mt_sm");
    let coords = test_coordinates(1, vec![StokesType::I]);
    let sigma = 2.0_f64;
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    for (term, scale) in [1.0_f32, 0.0_f32, 0.05_f32].into_iter().enumerate() {
        let data = ArrayD::from_shape_fn(IxDyn(&[32, 32, 1, 1]), |idx| {
            let dx = idx[0] as f64 - 16.0;
            let dy = idx[1] as f64 - 16.0;
            scale * (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32
        });
        let mut psf = PagedImage::<f32>::create(
            vec![32, 32, 1, 1],
            coords.clone(),
            format!("{}.psf.tt{term}", mt.display()),
        )
        .unwrap();
        psf.put_slice(&data, &[0; 4]).unwrap();
        if term == 0 {
            psf.set_image_info(&ImageInfo {
                beam_set: ImageBeamSet::new(GaussianBeam {
                    major: fwhm_rad,
                    minor: fwhm_rad,
                    position_angle: 0.0,
                }),
                ..ImageInfo::default()
            })
            .unwrap();
        }
        psf.save().unwrap();
    }
    for (term, amp) in [(0, 1.5_f32), (1, -0.3_f32)] {
        let data = ArrayD::from_shape_fn(IxDyn(&[32, 32, 1, 1]), |idx| {
            let dx = idx[0] as f64 - 16.0;
            let dy = idx[1] as f64 - 16.0;
            amp * (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32
        });
        let mut res = PagedImage::<f32>::create(
            vec![32, 32, 1, 1],
            coords.clone(),
            format!("{}.residual.tt{term}", mt.display()),
        )
        .unwrap();
        res.put_slice(&data, &[0; 4]).unwrap();
        res.save().unwrap();
    }
    let mut existing_m0 = PagedImage::<f32>::create(
        vec![32, 32, 1, 1],
        coords.clone(),
        format!("{}.model.tt0", mt.display()),
    )
    .unwrap();
    let mut m0_arr = ArrayD::zeros(IxDyn(&[32, 32, 1, 1]));
    m0_arr[[16, 16, 0, 0]] = 0.5;
    existing_m0.put_slice(&m0_arr, &[0; 4]).unwrap();
    existing_m0.set_units("Jy/pixel").unwrap();
    existing_m0.save().unwrap();

    let other_tt1 = dir.path().join("other.model.tt1");
    let mut sm1 =
        PagedImage::<f32>::create(vec![32, 32, 1, 1], coords, other_tt1.display().to_string())
            .unwrap();
    let mut m1_arr = ArrayD::zeros(IxDyn(&[32, 32, 1, 1]));
    m1_arr[[16, 16, 0, 0]] = -0.2;
    sm1.put_slice(&m1_arr, &[0; 4]).unwrap();
    sm1.set_units("Jy/pixel").unwrap();
    sm1.save().unwrap();

    // Run once with empty startmodel entries + other.model.tt1 alongside existing mt.model.tt0.
    let req_merge = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": mt,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0],
        "startmodel": ["", other_tt1, ""],
        "niter": 2,
        "restoration": false,
    })))
    .unwrap();
    let merge_out = execute_deconvolve(req_merge, test_context()).unwrap();
    assert_eq!(merge_out.total_minor_iterations, 2);

    // Second run with startmodel pointing at .tt1 now collides because mt.model.tt1 exists.
    let req_collide = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": mt,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0],
        "startmodel": [other_tt1],
        "niter": 2,
    })))
    .unwrap();
    assert!(execute_deconvolve(req_collide, test_context()).is_err());
}

#[test]
fn multi_stokes_with_saved_residual_mask_does_not_panic() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("iquv");
    write_gaussian_psf_and_residual(&prefix, 32, 32, 4, 1, &[(16, 16, 1.2)]);

    let res_path = format!("{}.residual", prefix.display());
    let mut res = PagedImage::<f32>::open(&res_path).unwrap();
    res.make_mask("mask0", true, true).unwrap();
    res.save().unwrap();

    let req = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix,
        "deconvolver": "clarkstokes",
        "niter": 4,
    })))
    .unwrap();
    let out = execute_deconvolve(req, test_context()).unwrap();
    assert_eq!(out.total_minor_iterations, 16);
}

#[test]
fn standalone_products_inherit_gridding_memory_without_relabeling_the_residual() {
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};
    let pair = |required: f32| {
        RecordValue::new(vec![
            RecordField::new("memreq", Value::Scalar(ScalarValue::Float32(required))),
            RecordField::new("memavail", Value::Scalar(ScalarValue::Float32(6.0))),
        ])
    };
    for (residual, sumwt) in [(None, None), (Some(0.125), None), (Some(0.25), Some(0.125))] {
        let dir = tempfile::tempdir().unwrap();
        let image = |name| dir.path().join(format!("clean.{name}"));
        let prefix = dir.path().join("clean");
        write_gaussian_psf_and_residual(&prefix, 32, 32, 1, 1, &[(16, 16, 2.0)]);
        for (name, required) in [("residual", residual), ("sumwt", sumwt)] {
            if let Some(value) = required {
                let mut table = if name == "sumwt" {
                    let mut sum = PagedImage::<f32>::create(
                        vec![1; 4],
                        test_coordinates(1, vec![StokesType::I]),
                        image(name),
                    )
                    .unwrap();
                    sum.put_slice(&ArrayD::from_elem(IxDyn(&[1; 4]), 1.0), &[0; 4])
                        .unwrap();
                    sum
                } else {
                    PagedImage::<f32>::open(image(name)).unwrap()
                };
                table.set_units("").unwrap();
                table.set_misc_info(pair(value)).unwrap();
                table.save().unwrap();
            }
        }
        let req = DeconvolveRequest::from_parameters(&params_with(json!({
            "imagename": prefix, "deconvolver":"hogbom", "niter": 10,
        })))
        .unwrap();
        execute_deconvolve(req, test_context()).unwrap();
        let unit = if residual.is_some() { "" } else { "Jy/beam" };
        for (name, expected_unit) in [
            ("image", "Jy/beam"),
            ("model", "Jy/pixel"),
            ("residual", unit),
        ] {
            let header = PagedImage::<f32>::read_header(image(name), 0).unwrap();
            assert_eq!(header.units, expected_unit, "{name}");
            let actual = header.misc_info;
            let source = if name == "residual" {
                residual
            } else {
                sumwt.or(residual)
            };
            let expected = source.map(pair);
            for key in ["memreq", "memavail"] {
                assert_eq!(
                    actual.get(key),
                    expected.as_ref().and_then(|p| p.get(key)),
                    "{name} {key}"
                );
            }
        }
    }
}

#[test]
fn hogbom_publishes_the_off_axis_point_source_and_its_remaining_flux() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("point");
    write_gaussian_psf_and_residual(&prefix, 64, 64, 1, 1, &[(35, 29, 2.0)]);
    let request = DeconvolveRequest::from_parameters(&params_with(json!({
        "imagename": prefix, "deconvolver": "hogbom", "niter": 25, "gain": 0.2,
    })))
    .unwrap();
    let outcome = execute_deconvolve(request, test_context()).unwrap();
    assert_eq!(outcome.total_minor_iterations, 25);

    let [model, residual, restored, mask] = ["model", "residual", "image", "mask"].map(|ext| {
        let image = PagedImage::<f32>::open(prefix.with_extension(ext)).unwrap();
        assert_eq!(image.shape(), &[64, 64, 1, 1], "{ext}");
        image.get().unwrap()
    });
    assert!(mask.iter().all(|&pixel| pixel == 1.0));

    // CASA 6.7.6.14 Högbom applies updates 0 through 25 inclusive. Each
    // removes one fifth of the remaining point source. With the restoring
    // beam equal to the PSF, adding the residual recovers the dirty image.
    let remaining = 2.0 * 0.8_f64.powi(26);
    for x in 0..64 {
        for y in 0..64 {
            let index = [x, y, 0, 0];
            let r2 = (x as f64 - 35.0).powi(2) + (y as f64 - 29.0).powi(2);
            let beam = (-r2 / 8.0).exp();
            let component = if (x, y) == (35, 29) {
                2.0 - remaining
            } else {
                0.0
            };
            for (name, actual, expected) in [
                ("model", model[index], component),
                ("residual", residual[index], remaining * beam),
                ("image", restored[index], 2.0 * beam),
            ] {
                assert!(
                    (f64::from(actual) - expected).abs() < 1e-6,
                    "{name} at {index:?}: {actual} != {expected}"
                );
            }
        }
    }
}

#[test]
fn hogbom_restores_with_the_image_reference_pixel_and_fft_origin() {
    for ([nx, ny], [rx, ry]) in [
        ([32_usize, 32_usize], [17.25, 15.25]),
        ([33, 32], [16.5, 16.0]),
        ([32, 33], [16.0, 16.5]),
        ([35, 37], [17.0, 18.0]),
        ([34, 34], [17.25, 16.5]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join("point");
        // A source near the left edge also tests the circular wrap.
        write_gaussian_psf_and_residual(&prefix, nx, ny, 1, 1, &[(2, 16, 2.0)]);
        for ext in ["psf", "residual"] {
            let mut image = PagedImage::<f32>::open(prefix.with_extension(ext)).unwrap();
            image.set_reference_pixel(0, rx).unwrap();
            image.set_reference_pixel(1, ry).unwrap();
            image.save().unwrap();
        }
        let request = DeconvolveRequest::from_parameters(&params_with(json!({
            "imagename": prefix, "deconvolver": "hogbom", "niter": 25, "gain": 0.2,
        })))
        .unwrap();
        execute_deconvolve(request, test_context()).unwrap();
        let image = PagedImage::<f32>::open(prefix.with_extension("image")).unwrap();
        assert_eq!(image.shape(), &[nx, ny, 1, 1]);
        let restored = image.get().unwrap();

        // Direct circular convolution of one component. CASA samples the
        // unnormalised Gaussian at CRPIX and flips only the FFT result.
        let remaining = 2.0 * 0.8_f64.powi(26);
        let gaussian = |dx: f64, dy: f64| (-(dx * dx + dy * dy) / 8.0).exp();
        for x in 0..nx {
            for y in 0..ny {
                let kx = (x + nx.div_ceil(2) - 2) % nx;
                let ky = (y + ny.div_ceil(2) - 16) % ny;
                let expected = (2.0 - remaining) * gaussian(kx as f64 - rx, ky as f64 - ry)
                    + remaining * gaussian(x as f64 - 2.0, y as f64 - 16.0);
                let actual = restored[[x, y, 0, 0]];
                assert!(
                    (f64::from(actual) - expected).abs() < 1e-6,
                    "{nx}x{ny} at {x},{y}: {actual} != {expected}"
                );
            }
        }
    }
}

#[test]
fn odd_multiscale_only_refuses_when_restoring_a_model() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("scale");
    write_gaussian_psf_and_residual(&prefix, 33, 32, 1, 1, &[(16, 16, 2.0)]);
    let request = |threshold| {
        DeconvolveRequest::from_parameters(&params_with(json!({
            "imagename": prefix, "deconvolver": "multiscale", "scales": [0, 3],
            "threshold": threshold, "niter": 5, "restoringbeam": ["3arcsec"],
        })))
        .unwrap()
    };
    assert!(matches!(
        execute_deconvolve(request("0Jy"), test_context()),
        Err(DeconvolveError::Products(
            casa_imaging_products::ProductsError::UnsupportedProblem
        ))
    ));
    assert!(!prefix.with_extension("model").exists());
    // The requested beam is narrower than the fitted beam. CASA keeps
    // the residual unchanged, so this empty model needs no transform.
    let outcome = execute_deconvolve(request("3Jy"), test_context()).unwrap();
    assert_eq!(outcome.total_actual_minor_iterations, 0);
    let pixels = |name| {
        PagedImage::<f32>::open(prefix.with_extension(name))
            .unwrap()
            .get()
            .unwrap()
    };
    assert_eq!(pixels("image"), pixels("residual"));
}
