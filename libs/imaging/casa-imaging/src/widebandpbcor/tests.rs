// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    StokesCoordinate, StokesType,
};
use casa_core::measures::{direction::DirectionRef, frequency::FrequencyRef};
use casa_images::{GaussianBeam, ImageBeamSet, ImageInfo, PagedImage};
use ndarray::{ArrayD, IxDyn};
use serde_json::{Map, Value, json};

use crate::counting_heap::{SINGLE_WORKER, context};
use crate::{
    ImagingRequest, WidebandPbcorError, WidebandPbcorRequest, default_widebandpbcor_parameters,
    execute, wideband_pbcor,
};

fn params_with(overrides: Value) -> Map<String, Value> {
    let mut map = default_widebandpbcor_parameters();
    if let Some(obj) = overrides.as_object() {
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    map
}

fn write_taylor_images(
    prefix: &Path,
    shape: [usize; 2],
    ref_dir_rad: [f64; 2],
    cell_rad: f64,
    reffreq_hz: f64,
    images: &[Vec<f32>],
    residuals: &[Vec<f32>],
) {
    let [nx, ny] = shape;
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        ref_dir_rad,
        [-cell_rad, cell_rad],
        [(nx / 2) as f64, (ny / 2) as f64],
    ));
    coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        reffreq_hz,
        1.0e8,
        2.5,
        reffreq_hz,
    ));
    let info = ImageInfo {
        beam_set: ImageBeamSet::from_grid(vec![vec![GaussianBeam {
            major: cell_rad * 3.0,
            minor: cell_rad * 2.5,
            position_angle: 0.0,
        }]]),
        ..ImageInfo::default()
    };

    for (term, plane) in images.iter().enumerate() {
        let path = format!("{}.image.tt{term}", prefix.display());
        let mut data = ArrayD::zeros(IxDyn(&[nx, ny, 1, 1]));
        for x in 0..nx {
            for y in 0..ny {
                data[[x, y, 0, 0]] = plane[x * ny + y];
            }
        }
        let mut img = PagedImage::<f32>::create(vec![nx, ny, 1, 1], coords.clone(), path).unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        img.set_units("Jy/beam").unwrap();
        img.set_image_info(&info).unwrap();
        img.save().unwrap();
    }

    for (term, plane) in residuals.iter().enumerate() {
        let path = format!("{}.residual.tt{term}", prefix.display());
        let mut data = ArrayD::zeros(IxDyn(&[nx, ny, 1, 1]));
        for x in 0..nx {
            for y in 0..ny {
                data[[x, y, 0, 0]] = plane[x * ny + y];
            }
        }
        let mut img = PagedImage::<f32>::create(vec![nx, ny, 1, 1], coords.clone(), path).unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        img.set_units("Jy/beam").unwrap();
        img.set_image_info(&info).unwrap();
        img.save().unwrap();
    }
}

fn read_plane_and_mask(path: &Path, nx: usize, ny: usize) -> (Vec<f32>, Vec<bool>) {
    let img = PagedImage::<f32>::open(path).unwrap();
    let arr = img.get_slice(&[0; 4], &[nx, ny, 1, 1]).unwrap();
    let mask_arr = img
        .get_mask_slice(&[0; 4], &[nx, ny, 1, 1], &[1; 4])
        .unwrap();
    let mut vals = vec![0.0_f32; nx * ny];
    let mut mask = vec![true; nx * ny];
    for x in 0..nx {
        for y in 0..ny {
            vals[x * ny + y] = arr[&[x, y, 0, 0][..]];
            if let Some(m) = &mask_arr {
                mask[x * ny + y] = m[&[x, y, 0, 0][..]];
            }
        }
    }
    (vals, mask)
}

#[test]
fn request_validation_checks_inputs_and_lists() {
    let dir = tempfile::tempdir().unwrap();
    let ms_path = crate::counting_heap::synthetic_observation::observation(dir.path(), 4);

    assert_eq!(
        WidebandPbcorRequest::from_parameters(&params_with(json!({ "imagename": "mt" })))
            .unwrap_err()
            .parameter,
        "vis"
    );
    assert_eq!(
        WidebandPbcorRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imagename": ""
        })))
        .unwrap_err()
        .parameter,
        "imagename"
    );
    assert_eq!(
        WidebandPbcorRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imagename": "mt",
            "nterms": 0
        })))
        .unwrap_err()
        .parameter,
        "nterms"
    );
    assert_eq!(
        WidebandPbcorRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imagename": "mt",
            "nterms": 2,
            "spwlist": [0],
            "chanlist": [0],
            "weightlist": [1.0]
        })))
        .unwrap_err()
        .parameter,
        "spwlist"
    );
    let threshold_request = |threshold: &str| {
        WidebandPbcorRequest::from_parameters(&params_with(json!({
            "vis": ms_path,
            "imagename": "mt",
            "nterms": 2,
            "threshold": threshold,
            "spwlist": [0, 0],
            "chanlist": [0, 1],
            "weightlist": [1.0, 1.0]
        })))
    };
    assert_eq!(
        threshold_request("1.0mJy/beam").unwrap().threshold_jy,
        0.001
    );
    for invalid in ["0.1", "-1mJy/beam", "1K/beam", "1mJy/pixel"] {
        assert_eq!(
            threshold_request(invalid).unwrap_err().parameter,
            "threshold"
        );
    }
    assert_eq!(
        WidebandPbcorRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imagename": "mt",
            "nterms": 2,
            "spwlist": [0, 0],
            "chanlist": [0, 1],
            "weightlist": [0.0, 0.0]
        })))
        .unwrap_err()
        .parameter,
        "weightlist"
    );
}

#[cfg(unix)]
#[test]
fn calcalpha_refuses_to_replace_a_live_mask_and_can_retry_after_close() {
    use casa_tables::{LockMode, LockOptions, Table, TableOptions};

    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("held");
    write_taylor_images(
        &prefix,
        [2, 2],
        [0.0; 2],
        1.0e-5,
        1.5e9,
        &[vec![0.25; 4], vec![-0.1; 4]],
        &[vec![0.01; 4], vec![0.02; 4]],
    );
    // Even without a default, TT0 owns mask0 and mask2. The generated
    // validity fills the gap and publication must protect inactive masks.
    let mut tt0 = PagedImage::<f32>::open(prefix.with_extension("image.tt0")).unwrap();
    let saved = ArrayD::from_shape_fn(IxDyn(&[2, 2, 1, 1]), |i| i[0] < i[1]);
    tt0.put_mask_slice("mask0", &saved, &[0; 4]).unwrap();
    tt0.put_mask_slice("mask2", &saved.mapv(|v| !v), &[0; 4])
        .unwrap();
    tt0.save().unwrap();
    drop(tt0);
    let mut request = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": dir.path(), "imagename": prefix, "action": "calcalpha",
        "nterms": 2, "threshold": "0Jy",
    })))
    .unwrap();
    let ctx = context(SINGLE_WORKER);
    let out = wideband_pbcor(&request, &ctx).unwrap();
    let target = out.alpha_error_image.unwrap();
    let error = PagedImage::<f32>::open(&target).unwrap();
    assert_eq!(error.mask_names(), ["mask0", "mask2", "mask1"]);
    assert_eq!(error.default_mask_name().as_deref(), Some("mask1"));
    assert_eq!(error.get_named_mask("mask0").unwrap(), saved);
    drop(error);
    let held = Table::open_with_lock(
        TableOptions::new(target.join("mask0")),
        LockOptions::new(LockMode::AutoLocking),
    )
    .unwrap();
    request.threshold_jy = 0.5;
    let error = wideband_pbcor(&request, &ctx).unwrap_err();
    assert!(matches!(
        error,
        WidebandPbcorError::Io { path, source, .. }
            if path == target && source.kind() == std::io::ErrorKind::ResourceBusy
    ));
    drop(held);
    // Publication is atomic per image. The earlier alpha replacement succeeded.
    assert_eq!(
        read_plane_and_mask(&out.alpha_image.unwrap(), 2, 2).1,
        [false; 4]
    );
    assert_eq!(read_plane_and_mask(&target, 2, 2).1, [true; 4]);
    wideband_pbcor(&request, &ctx).unwrap();
    assert_eq!(read_plane_and_mask(&target, 2, 2).1, [false; 4]);
}

#[test]
fn cancelled_pbcor_does_not_inspect_inputs_or_publish_products() {
    let dir = tempfile::tempdir().unwrap();
    let req = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": dir.path(),
        "imagename": dir.path().join("missing"),
        "action": "pbcor",
        "nterms": 1,
        "spwlist": [0],
        "chanlist": [0],
        "weightlist": [1.0],
    })))
    .unwrap();
    let ctx = context(SINGLE_WORKER);
    ctx.cancel.cancel();
    assert!(matches!(
        wideband_pbcor(&req, &ctx),
        Err(WidebandPbcorError::Cancelled)
    ));
    assert!(dir.path().read_dir().unwrap().next().is_none());
}

#[test]
fn calcalpha_compares_saved_intensities_to_the_requested_cutoffs() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("edges");
    let floor = 1.0e-6_f32;
    let images = [
        vec![0.0, floor, floor.next_up(), 0.1_f32.next_down(), 0.1, 0.25],
        vec![-5.0e-7; 6],
        vec![0.0; 6],
    ];
    write_taylor_images(
        &prefix,
        [2, 3],
        [0.0; 2],
        1.0e-5,
        1.5e9,
        &images,
        &vec![vec![0.0; 6]; 3],
    );
    let mut request = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": dir.path(), "imagename": prefix, "action": "calcalpha",
        "nterms": 3, "threshold": "100mJy",
    })))
    .unwrap();
    let ctx = context(SINGLE_WORKER);
    let out = wideband_pbcor(&request, &ctx).unwrap();
    // The nearest Float32 to 0.1 lies above the requested threshold.
    for path in [out.alpha_image, out.alpha_error_image, out.beta_image] {
        let (_, mask) = read_plane_and_mask(&path.unwrap(), 2, 3);
        assert_eq!(mask, [false, false, false, false, true, true]);
    }

    request.threshold_jy = 0.0;
    let out = wideband_pbcor(&request, &ctx).unwrap();
    let (alpha, mask) = read_plane_and_mask(&out.alpha_image.unwrap(), 2, 3);
    assert_eq!(&mask[..3], &[false, true, true]);
    // The nearest Float32 to 1 µJy falls just below CASA's divisor floor.
    assert_eq!(alpha[1], -5.0e-7);
    assert!((alpha[2] + 0.5).abs() < 1.0e-6);
}

#[test]
fn calcalpha_keeps_finite_errors_for_small_nonzero_taylor_terms() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("errors");
    let tiny = 1.0e-25_f32;
    write_taylor_images(
        &prefix,
        [2, 3],
        [0.0; 2],
        1.0e-5,
        1.5e9,
        &[
            vec![1.0, 2.0, 1.0, 1.0, 1.0, 1.0],
            vec![tiny, -tiny, 0.0, 1.0, -0.5, 0.5],
        ],
        &[
            vec![0.0, 0.0, 0.0, tiny, 0.25, 0.75],
            vec![0.25, -0.25, 0.25, 0.0, 0.0, 0.5],
        ],
    );
    let request = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": dir.path(), "imagename": prefix, "action": "calcalpha",
        "nterms": 2, "threshold": "100mJy",
    })))
    .unwrap();
    let out = wideband_pbcor(&request, &context(SINGLE_WORKER)).unwrap();
    let (errors, mask) = read_plane_and_mask(&out.alpha_error_image.unwrap(), 2, 3);
    assert!(mask.iter().all(|&valid| valid));
    // CASA drops the TT1 residual only at exactly zero. The last pixel
    // combines independent 3/8 and 4/8 contributions in quadrature.
    assert_eq!(errors, [0.25, 0.125, 0.0, tiny, 0.125, 0.625]);
}

#[test]
fn synthetic_mtmfs_and_calcalpha_verify_polynomial_division_and_alpha_beta() {
    let dir = tempfile::tempdir().unwrap();
    let ms_path = crate::counting_heap::synthetic_observation::observation(dir.path(), 4);
    let prefix = dir.path().join("synth");

    let ctx = context(SINGLE_WORKER);
    let opened = crate::compile::opening::open_observation(
        &ms_path,
        casa_ms::observation_io::PartitionScheme::default(),
        (&ctx.host, &ctx.policy),
    )
    .unwrap();
    let cat = opened.value.catalogue();
    let (lon, lat) = cat.fields[0].phase_centre.as_angles();
    let freqs = &cat.partitions[0].frequencies_hz;
    let reffreq_hz = 0.5 * (freqs[0] + freqs[3]);
    drop(opened);

    // 32x32 image with 1.5 arcsec pixels (Q-band PB FWHM ~ 60 arcsec, so corners ~ 34 arcsec).
    let (nx, ny) = (32, 32);
    let cell_rad = (1.5_f64 / 3600.0).to_radians();
    let alpha_true = -0.7_f32;
    let beta_true = 0.25_f32;

    let mut img0 = vec![0.0_f32; nx * ny];
    let mut img1 = vec![0.0_f32; nx * ny];
    let mut img2 = vec![0.0_f32; nx * ny];
    let mut res0 = vec![0.01_f32; nx * ny];
    let mut res1 = vec![0.005_f32; nx * ny];
    let res2 = vec![0.002_f32; nx * ny];

    for x in 0..nx {
        for y in 0..ny {
            let idx = x * ny + y;
            let dx = x as f32 - 16.0;
            let dy = y as f32 - 16.0;
            let i0 = 0.05 + 1.95 * (-(dx * dx + dy * dy) / 36.0).exp();
            img0[idx] = i0;
            img1[idx] = alpha_true * i0;
            img2[idx] = (beta_true + 0.5 * alpha_true * (alpha_true - 1.0)) * i0;
            res0[idx] = 0.02;
            res1[idx] = 0.01;
        }
    }

    write_taylor_images(
        &prefix,
        [nx, ny],
        [lon, lat],
        cell_rad,
        reffreq_hz,
        &[img0.clone(), img1.clone(), img2.clone()],
        &[res0.clone(), res1.clone(), res2],
    );

    // The parent excludes the centre. Generated validity is independent.
    let saved = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |i| i[0] < i[1]);
    let mut tt0 = PagedImage::<f32>::open(prefix.with_extension("image.tt0")).unwrap();
    tt0.put_mask_slice("science", &saved, &[0; 4]).unwrap();
    tt0.set_default_mask("science").unwrap();
    tt0.save().unwrap();
    drop(tt0);

    let req3 = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": prefix.display().to_string(),
        "nterms": 3,
        "threshold": "0.5Jy",
        "action": "pbcor",
        "pbmin": 0.2,
        "spwlist": [0, 0, 0],
        "chanlist": [0, 1, 3],
        "weightlist": [1.0, 1.0, 1.0],
    })))
    .unwrap();
    let out3 = wideband_pbcor(&req3, &ctx).unwrap();
    assert_eq!(out3.reffreq_hz, reffreq_hz);
    assert_eq!(out3.pbcor_images.len(), 3);
    assert!(out3.workdirectory.as_ref().unwrap().exists());
    assert!(out3.pb_cube_image.as_ref().unwrap().exists());
    assert!(out3.pb_alpha_image.as_ref().unwrap().exists());

    let (pb0, _) = read_plane_and_mask(&out3.pb_taylor_images[0], nx, ny);
    let (pb1, _) = read_plane_and_mask(&out3.pb_taylor_images[1], nx, ny);
    let (pb2, _) = read_plane_and_mask(&out3.pb_taylor_images[2], nx, ny);
    let (c0, c0_mask) = read_plane_and_mask(&out3.pbcor_images[0], nx, ny);
    let (c1, _) = read_plane_and_mask(&out3.pbcor_images[1], nx, ny);
    let (c2, _) = read_plane_and_mask(&out3.pbcor_images[2], nx, ny);
    let (a, a_mask) = read_plane_and_mask(out3.alpha_image.as_ref().unwrap(), nx, ny);
    let (ae, _) = read_plane_and_mask(out3.alpha_error_image.as_ref().unwrap(), nx, ny);
    let (b, _) = read_plane_and_mask(out3.beta_image.as_ref().unwrap(), nx, ny);

    let center = 16 * ny + 16;
    assert!((pb0[center] - 1.0).abs() < 1e-6);
    assert!(pb1[center].abs() < 1e-6);
    assert!((c0[center] - img0[center]).abs() < 1e-5);
    assert!((a[center] - alpha_true).abs() < 1e-5);
    assert!((b[center] - beta_true).abs() < 1e-5);
    let expected_err = alpha_true.abs()
        * ((res0[center] / c0[center]).powi(2) + (res1[center] / c1[center]).powi(2)).sqrt();
    assert!((ae[center] - expected_err).abs() < 1e-5);
    assert!(a_mask[center]);

    // Off-center check: Taylor product P(x) * I_cor(x) recovers I(x) through O(x^2).
    let off = 24 * ny + 24;
    assert!(pb0[off] > 0.2 && pb0[off] < 0.99);
    assert!(pb1[off] < 0.0, "PB shrinks with frequency off-axis");
    assert!(c0_mask[off]);
    assert!((pb0[off] * c0[off] - img0[off]).abs() < 1e-5);
    assert!((pb0[off] * c1[off] + pb1[off] * c0[off] - img1[off]).abs() < 1e-5);
    assert!(
        (pb0[off] * c2[off] + pb1[off] * c1[off] + pb2[off] * c0[off] - img2[off]).abs() < 1e-5
    );

    // TT1 uses TT0's catalogue. The corrected alpha also inherits the PB.
    let corrected = PagedImage::<f32>::open(&out3.pbcor_images[1]).unwrap();
    assert_eq!(corrected.mask_names(), ["science", "mask0"]);
    assert_eq!(corrected.default_mask_name().as_deref(), Some("mask0"));
    assert_eq!(corrected.get_named_mask("science").unwrap(), saved);
    let beam = corrected.get_named_mask("mask0").unwrap();
    drop(corrected);

    let alpha_img = PagedImage::<f32>::open(out3.alpha_image.as_ref().unwrap()).unwrap();
    assert_eq!(alpha_img.units(), "");
    assert_eq!(alpha_img.mask_names(), ["science", "mask0", "mask1"]);
    assert_eq!(alpha_img.default_mask_name().as_deref(), Some("mask1"));
    assert_eq!(alpha_img.get_named_mask("science").unwrap(), saved);
    assert_eq!(alpha_img.get_named_mask("mask0").unwrap(), beam);
    drop(alpha_img);

    // Action = calcalpha with tighter threshold reduces masked true count.
    let req_ca = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": prefix.display().to_string(),
        "nterms": 3,
        "threshold": "1.5Jy",
        "reffreq": "1.5GHz",
        "action": "calcalpha",
    })))
    .unwrap();
    let out_ca = wideband_pbcor(&req_ca, &ctx).unwrap();
    assert_eq!(out_ca.reffreq_hz, 1.5e9);
    assert!(out_ca.pbcor_images.is_empty());
    let (ca_vals, ca_mask) = read_plane_and_mask(out_ca.alpha_image.as_ref().unwrap(), nx, ny);
    let true_count = ca_mask.iter().filter(|&&m| m).count();
    assert!(true_count > 0 && true_count < a_mask.iter().filter(|&&m| m).count());
    assert!((ca_vals[center] - alpha_true).abs() < 1e-5);

    // Action = calcalpha on <prefix>.pbcor also resolves <prefix>.residual.tt*.
    let req_ca_pbcor = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": format!("{}.pbcor", prefix.display()),
        "nterms": 3,
        "threshold": "1.5Jy",
        "action": "calcalpha",
    })))
    .unwrap();
    let out_ca_pbcor = wideband_pbcor(&req_ca_pbcor, &ctx).unwrap();
    let beta = PagedImage::<f32>::open(out_ca_pbcor.beta_image.as_ref().unwrap()).unwrap();
    assert_eq!(beta.default_mask_name().as_deref(), Some("mask1"));
    assert_eq!(beta.get_named_mask("mask0").unwrap(), beam);
    drop(beta);
    let (_, ca_pbcor_mask) =
        read_plane_and_mask(out_ca_pbcor.alpha_image.as_ref().unwrap(), nx, ny);
    let pbcor_true_count = ca_pbcor_mask.iter().filter(|&&m| m).count();
    assert!(pbcor_true_count > 0 && pbcor_true_count < a_mask.iter().filter(|&&m| m).count());

    // nterms = 1 check: no alpha/error/beta images generated.
    let p1 = dir.path().join("nt1");
    write_taylor_images(
        &p1,
        [nx, ny],
        [lon, lat],
        cell_rad,
        reffreq_hz,
        &[img0],
        &[res0],
    );
    let req1 = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": p1.display().to_string(),
        "nterms": 1,
        "action": "pbcor",
        "pbmin": 0.2,
        "spwlist": [0],
        "chanlist": [1],
        "weightlist": [1.0],
    })))
    .unwrap();
    let out1 = wideband_pbcor(&req1, &ctx).unwrap();
    assert_eq!(out1.pbcor_images.len(), 1);
    assert!(out1.alpha_image.is_none());
    assert!(out1.alpha_error_image.is_none());
    assert!(out1.beta_image.is_none());

    // Missing input image error check.
    let mut bad = req_ca;
    bad.imagename = dir.path().join("does_not_exist");
    assert!(matches!(
        wideband_pbcor(&bad, &ctx),
        Err(WidebandPbcorError::MissingInputImage { .. })
    ));
}

#[test]
fn parity_against_casa_6_7_6_14_on_refim_point_ms() {
    let Some(ms_path) = casa_test_support::refim_point_ms() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let im_prefix = dir.path().join("mt");

    let mut clean_map = Map::new();
    clean_map.insert("vis".into(), json!(ms_path.display().to_string()));
    clean_map.insert("imagename".into(), json!(im_prefix.display().to_string()));
    clean_map.insert("imsize".into(), json!(64));
    clean_map.insert("cell".into(), json!("40arcsec"));
    clean_map.insert("stokes".into(), json!("I"));
    clean_map.insert("specmode".into(), json!("mfs"));
    clean_map.insert("deconvolver".into(), json!("mtmfs"));
    clean_map.insert("nterms".into(), json!(3));
    clean_map.insert("niter".into(), json!(5));
    clean_map.insert("calcres".into(), json!(true));
    clean_map.insert("calcpsf".into(), json!(true));
    clean_map.insert("gridder".into(), json!("standard"));
    let clean_req = ImagingRequest::from_tclean_with_defaults(&clean_map).unwrap();
    let ctx = context(SINGLE_WORKER);
    execute(&clean_req, ctx.clone()).unwrap();

    let req = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": im_prefix.display().to_string(),
        "nterms": 3,
        "threshold": "0.1Jy",
        "action": "pbcor",
        "reffreq": "",
        "pbmin": 0.2,
        "field": "",
        "spwlist": [0, 0, 0],
        "chanlist": [2, 9, 16],
        "weightlist": [1.0, 1.0, 1.0],
    })))
    .unwrap();
    let out = wideband_pbcor(&req, &ctx).unwrap();
    assert_eq!(out.pbcor_images.len(), 3);

    // Compare against CASA 6.7.6.14 reference numbers for uniformly spaced chanlist=[2, 9, 16].
    let (_, c0_mask) = read_plane_and_mask(&out.pbcor_images[0], 64, 64);
    let c0_true = c0_mask.iter().filter(|&&m| m).count();
    assert_eq!(
        c0_true, 3149,
        "pb.tt0 > 0.2 mask count matches CASA 6.7.6.14"
    );

    let (pb1, _) = read_plane_and_mask(&out.pb_taylor_images[1], 64, 64);
    let pb1_min = pb1.iter().copied().fold(f32::INFINITY, f32::min);
    assert!(
        (pb1_min - (-0.807_013)).abs() < 1e-3,
        "pb.tt1 min {pb1_min} vs -0.807013"
    );

    let (pb2, _) = read_plane_and_mask(&out.pb_taylor_images[2], 64, 64);
    let pb2_max = pb2.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    assert!(
        (pb2_max - 0.717_467).abs() < 1e-3,
        "pb.tt2 max {pb2_max} vs 0.717467"
    );

    let (pb_alpha, pb_alpha_mask) =
        read_plane_and_mask(out.pb_alpha_image.as_ref().unwrap(), 64, 64);
    assert_eq!(pb_alpha_mask.iter().filter(|&&m| m).count(), 3149);
    let pb_alpha_min = pb_alpha.iter().copied().fold(f32::INFINITY, f32::min);
    assert!(
        (pb_alpha_min - (-3.750_291)).abs() < 5e-3,
        "pb.alpha min {pb_alpha_min} vs -3.750291"
    );

    let (c0, _) = read_plane_and_mask(&out.pbcor_images[0], 64, 64);
    let center = 32 * 64 + 32;
    assert!(
        (c0[center] - 1.014_543).abs() < 5e-3,
        "pbcor.image.tt0 center {} vs 1.014543",
        c0[center]
    );

    let (alpha, alpha_mask) = read_plane_and_mask(out.alpha_image.as_ref().unwrap(), 64, 64);
    let alpha_true_count = alpha_mask.iter().filter(|&&m| m).count();
    assert_eq!(
        alpha_true_count, 9,
        "alpha mask count matches CASA 6.7.6.14"
    );
    assert!(
        (alpha[center] - (-1.076_747)).abs() < 5e-3,
        "pbcor.image.alpha center {} vs -1.076747",
        alpha[center]
    );

    let (alpha_err, _) = read_plane_and_mask(out.alpha_error_image.as_ref().unwrap(), 64, 64);
    assert!(
        (alpha_err[center] - 0.687_929).abs() < 5e-3,
        "pbcor.image.alpha.error center {} vs 0.687929",
        alpha_err[center]
    );

    let (beta, _) = read_plane_and_mask(out.beta_image.as_ref().unwrap(), 64, 64);
    assert!(
        (beta[center] - 0.020_680).abs() < 5e-3,
        "pbcor.image.beta center {} vs 0.020680",
        beta[center]
    );

    // Non-uniformly spaced chanlist=[2, 10, 17] uses true channel frequencies (1.10, 1.50, 1.85 GHz)
    // rather than CASA's dead-Tabular-branch uniform step, so pb.tt0 still recovers the 1.475 GHz beam.
    let req_nonuniform = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": im_prefix.display().to_string(),
        "nterms": 3,
        "threshold": "0.1Jy",
        "action": "pbcor",
        "pbmin": 0.2,
        "spwlist": [0, 0, 0],
        "chanlist": [2, 10, 17],
        "weightlist": [1.0, 1.0, 1.0],
    })))
    .unwrap();
    let out_nonuniform = wideband_pbcor(&req_nonuniform, &ctx).unwrap();
    let (_, nonunif_mask) = read_plane_and_mask(&out_nonuniform.pbcor_images[0], 64, 64);
    assert_eq!(nonunif_mask.iter().filter(|&&m| m).count(), 3149);

    // Check action="calcalpha" with threshold='0.5Jy' gives mask_true == 1 (center pixel only).
    let req_ca = WidebandPbcorRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imagename": im_prefix.display().to_string(),
        "nterms": 3,
        "threshold": "0.5Jy",
        "action": "calcalpha",
    })))
    .unwrap();
    let out_ca = wideband_pbcor(&req_ca, &ctx).unwrap();
    let (_, ca_mask) = read_plane_and_mask(out_ca.alpha_image.as_ref().unwrap(), 64, 64);
    assert_eq!(ca_mask.iter().filter(|&&m| m).count(), 1);
}
