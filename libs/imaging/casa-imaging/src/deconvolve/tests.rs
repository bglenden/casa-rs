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
    let out1 = execute_deconvolve(req1, test_context()).unwrap();
    assert!(!out1.zero_iterations_stop);
    assert_eq!(out1.total_minor_iterations, 25);
    assert!(out1.minor_cycles[0].final_peak_flux < out1.minor_cycles[0].initial_peak_flux);
    assert!(dir.path().join("clean.model").exists());
    assert!(dir.path().join("clean.image").exists());
    assert!(dir.path().join("clean.residual").exists());
    assert!(dir.path().join("clean.mask").exists());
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

#[test]
fn mtmfs_two_terms_produces_taylor_and_spectral_index_products() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("mfs");
    let (nx, ny) = (32, 32);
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
        img.set_units("Jy/beam").unwrap();
        img.save().unwrap();
    }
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
    for suffix in [
        "model.tt0",
        "model.tt1",
        "image.tt0",
        "image.tt1",
        "residual.tt0",
        "residual.tt1",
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
