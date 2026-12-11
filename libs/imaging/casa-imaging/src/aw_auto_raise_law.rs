// SPDX-License-Identifier: LGPL-3.0-or-later

//! End-to-end application laws exercising `cf_resident_mb = auto` (#807):
//! lowering the starting floor under test so a compact EVLA catalog sweeps
//! from floor to partway raised to every cell resident across minor/refresh
//! cycles, visibility writes (`savemodel = 'modelcolumn'`), and two AW domains
//! sharing one spare.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32};
use casa_images::PagedImage;
use casa_ms::{MeasurementSet, VisibilityDataColumn};
use casa_simulation::synthetic::{
    AnalyticComponent, AnalyticSpectrum, ObservationRequest, SkyModel, SpectralSetup, generate,
    tutorial_vla_a_antennas,
};
use serde_json::{Value, json};

use crate::compile::override_automatic_cell_cache_floor;
use crate::counting_heap::{
    AMPLE, AwCellCacheRaise, Measured, admission_breach, alone, check, measure, request, warm,
};
use crate::{ApplicationDispatchError, ImagingRequest};

/// Lowered automatic floor used to exercise partial and full CF cache raises
/// on the compact two-SPW EVLA catalog.
const TEST_AUTO_FLOOR_BYTES: usize = 512 << 10;

/// Three computing workers give two streaming workers (`holders = 2`),
/// exercising multi-holder AW cache charging end to end.
const LAW_WORKERS: usize = 3;
const EXPECTED_HOLDERS: u64 = 2;

/// Compact single-field two-SPW EVLA L-band observation (10 integrations,
/// 2 × 2 channels, 1 Jy point source).
fn evla_observation(root: &Path, name: &str) -> PathBuf {
    let measurement_set = root.join(name);
    let mut antennas = tutorial_vla_a_antennas();
    let count = antennas.len() as f64;
    let centroid = antennas.iter().fold([0.0; 3], |sum, antenna| {
        [
            sum[0] + antenna.position_m[0] / count,
            sum[1] + antenna.position_m[1] / count,
            sum[2] + antenna.position_m[2] / count,
        ]
    });
    for antenna in &mut antennas {
        for (position, centre) in antenna.position_m.iter_mut().zip(centroid) {
            *position = centre + (*position - centre) / 35.0;
        }
    }
    let mut obs =
        ObservationRequest::vla_ppdisk(root.join("unused.fits"), &measurement_set, antennas);
    obs.telescope_name = "EVLA".to_string();
    obs.duration_seconds = 600.0;
    obs.integration_seconds = 60.0;
    obs.spectral_windows = [1.3e9, 1.7e9]
        .into_iter()
        .enumerate()
        .map(|(index, start_frequency_hz)| SpectralSetup {
            name: format!("auto-raise-lband-{index}"),
            start_frequency_hz,
            channel_width_hz: 8.0e6,
            channel_count: 2,
        })
        .collect();
    obs.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("auto-raise-aw".to_string()),
        components: vec![AnalyticComponent::Point {
            name: Some("point".to_string()),
            l_rad: 0.0,
            m_rad: 0.0,
            spectrum: AnalyticSpectrum {
                flux_jy: 1.0,
                spectral_index: -0.7,
                reference_frequency_hz: Some(1.5e9),
                line_peak_jy: 0.0,
                line_center_fraction: 0.5,
                line_sigma_fraction: 0.1,
                absorption_peak_jy: 0.0,
                absorption_center_fraction: 0.5,
                absorption_sigma_fraction: 0.1,
            },
        }],
    });
    generate(&obs).expect("synthesise EVLA MS");
    measurement_set
}

fn evla_surface(root: &Path) -> PathBuf {
    let path = root.join("evla.surface");
    let text = (0..=1250)
        .map(|index| {
            let radius = f64::from(index) / 100.0;
            format!(
                "{radius:.2} {:.8} {:.8}\n",
                0.028 * radius * radius,
                0.056 * radius
            )
        })
        .collect::<String>();
    std::fs::write(&path, text).expect("write EVLA surface");
    path
}

fn copy_dir_recursive(source: &Path, destination: &Path) {
    if destination.exists() {
        std::fs::remove_dir_all(destination).expect("remove stale copy");
    }
    std::fs::create_dir_all(destination).expect("create directory copy");
    for entry in std::fs::read_dir(source).expect("read directory") {
        let entry = entry.expect("directory entry");
        let file_type = entry.file_type().expect("file type");
        let target = destination.join(entry.file_name());
        if file_type.is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy file");
        }
    }
}

fn aw_request(
    ms: &Path,
    imagename: &Path,
    cache: &Path,
    surface: &Path,
    imsize: usize,
    cf_resident: Value,
    extra: Value,
) -> ImagingRequest {
    let mut values = json!({
        "vis": ms,
        "imagename": imagename,
        "imsize": imsize,
        "cell": "10arcsec",
        "weighting": "natural",
        "gridder": "awproject",
        "wprojplanes": 32,
        "aw_cf_source": "native-evla",
        "native_cf_cache": cache,
        "evla_surface": surface,
        "native_cf_policy": "generate-missing",
        "native_cf_working_size": 2048,
        "native_cf_oversampling": 4,
        "native_cf_cache_bytes": 2_147_483_648_u64,
        "native_cf_maximum_cells": 128,
        "cf_resident_mb": cf_resident,
        "normtype": "flatnoise",
    });
    if let Some(extra) = extra.as_object() {
        values
            .as_object_mut()
            .expect("AW base controls")
            .extend(extra.clone());
    }
    request(values)
}

fn write_outlier_file(path: &Path, outlier_imagename: &Path) {
    // Match main's FoV (`imsize=512, cell=10arcsec`) so both AW domains share
    // the generated native CF cache geometry while opening separate catalogs.
    std::fs::write(
        path,
        format!(
            "imagename={}\nimsize=512\ncell=10arcsec\nphasecenter=J2000 18h00m00s -23d00m10s\n",
            outlier_imagename.display()
        ),
    )
    .expect("write outlier definition");
}

fn read_image_pixels(path: &Path) -> Vec<f32> {
    let image = PagedImage::<f32>::open(path)
        .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
    let shape = image.shape().to_vec();
    image
        .get_slice(&vec![0; shape.len()], &shape)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
        .iter()
        .copied()
        .collect()
}

fn assert_images_close(label: &str, reference: &[f32], actual: &[f32], tol: f64) {
    assert_eq!(
        reference.len(),
        actual.len(),
        "{label}: image shape differs"
    );
    let mut ref_norm_sq = 0.0_f64;
    let mut diff_sq = 0.0_f64;
    for (&expected, &got) in reference.iter().zip(actual) {
        assert!(
            expected.is_finite() && got.is_finite(),
            "{label}: non-finite pixel"
        );
        let e = f64::from(expected);
        let d = f64::from(got) - e;
        ref_norm_sq += e * e;
        diff_sq += d * d;
    }
    assert!(ref_norm_sq > 0.0, "{label}: reference image is zero");
    let rel = (diff_sq / ref_norm_sq).sqrt();
    assert!(rel <= tol, "{label}: relative L2 {rel:e} exceeded {tol:e}");
}

fn read_model_data(ms: &Path) -> Vec<Complex32> {
    let reopened = MeasurementSet::open(ms).expect("reopen saved MODEL_DATA");
    let column = reopened
        .data_column(VisibilityDataColumn::ModelData)
        .expect("MODEL_DATA column");
    let rows = reopened.main_table().row_count();
    let mut values = Vec::new();
    for row in 0..rows {
        let ArrayValue::Complex32(cell) = column.get(row).expect("MODEL_DATA row") else {
            panic!("MODEL_DATA row is complex");
        };
        values.extend(cell.iter().copied());
    }
    values
}

fn assert_model_data_close(label: &str, reference: &[Complex32], actual: &[Complex32], tol: f64) {
    assert_eq!(reference.len(), actual.len(), "{label}: MODEL_DATA len");
    let mut ref_norm_sq = 0.0_f64;
    let mut diff_sq = 0.0_f64;
    for (&expected, &got) in reference.iter().zip(actual) {
        assert!(
            expected.re.is_finite()
                && expected.im.is_finite()
                && got.re.is_finite()
                && got.im.is_finite(),
            "{label}: non-finite visibility"
        );
        let er = f64::from(expected.re);
        let ei = f64::from(expected.im);
        let dr = f64::from(got.re) - er;
        let di = f64::from(got.im) - ei;
        ref_norm_sq += er * er + ei * ei;
        diff_sq += dr * dr + di * di;
    }
    assert!(ref_norm_sq > 0.0, "{label}: reference MODEL_DATA is zero");
    let rel = (diff_sq / ref_norm_sq).sqrt();
    assert!(
        rel <= tol,
        "{label}: MODEL_DATA relative L2 {rel:e} exceeded {tol:e}"
    );
}

/// Target a specific pre-raise `spare_before_bytes` directly from the full run's
/// `(AMPLE, full.aw_raises[0].spare_before_bytes)` with at most one correction
/// step when `actual_spare` differs by >512 KiB.
fn run_at_target_spare(
    mut make_request: impl FnMut(usize) -> ImagingRequest,
    label: &str,
    workers: usize,
    (base_ceiling, base_spare_before): (u64, u64),
    target_spare: u64,
    breaches: &mut Vec<String>,
) -> Measured {
    let mut ceiling = base_ceiling
        .saturating_sub(base_spare_before)
        .saturating_add(target_spare);
    for attempt in 0..2 {
        let req = make_request(attempt);
        let measured = measure(&req, workers, ceiling);
        breaches.extend(admission_breach(&format!("{label}-{attempt}"), &measured));
        if attempt == 0 {
            if let Some(raise) = measured.aw_raises.first() {
                if raise.spare_before_bytes.abs_diff(target_spare) > (512 << 10) {
                    ceiling = ceiling
                        .saturating_sub(raise.spare_before_bytes)
                        .saturating_add(target_spare);
                    continue;
                }
            } else if let Err(ApplicationDispatchError::Admission(admission)) = &measured.outcome {
                let deficit = admission.required.saturating_sub(admission.available);
                ceiling = ceiling.saturating_add(deficit).saturating_add(target_spare);
                continue;
            }
        }
        if let Err(error) = &measured.outcome {
            breaches.push(format!("{label}: {error}"));
        }
        return measured;
    }
    unreachable!("loop always returns on attempt 1")
}

fn log_raise(label: &str, raise: &AwCellCacheRaise) {
    eprintln!(
        "{label}: floor={} raised={} every={} charged_before={} charged_after={} spare_before={} \
         holders={}",
        raise.floor_bytes,
        raise.raised_bytes,
        raise.every_bytes,
        raise.charged_before_bytes,
        raise.charged_after_bytes,
        raise.spare_before_bytes,
        raise.holders,
    );
}

#[test]
fn aw_auto_raises_partway_and_to_every_cell_matching_explicit_products() {
    if !alone(
        "aw_auto_raise_law::aw_auto_raises_partway_and_to_every_cell_matching_explicit_products",
    ) {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms = evla_observation(root.path(), "aw-auto.ms");
    let surface = evla_surface(root.path());
    let cache = root.path().join("native-cf");
    warm(&ms, root.path());

    let mtmfs = json!({
        "deconvolver": "mtmfs",
        "nterms": 2,
        "niter": 4,
        "cycleniter": 2,
        "gain": 0.2,
        "threshold": "1mJy",
        "pbcor": true,
    });
    let mut breaches = Vec::new();
    let ref_base = root.path().join("ref-explicit");
    let ref_req = aw_request(
        &ms,
        &ref_base,
        &cache,
        &surface,
        512,
        json!(512),
        mtmfs.clone(),
    );
    let ref_run = check(
        &mut breaches,
        "explicit reference",
        &ref_req,
        LAW_WORKERS,
        AMPLE,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    let ref_outcome = ref_run.outcome.as_ref().expect("explicit outcome");
    assert_eq!(ref_outcome.workers, LAW_WORKERS);
    assert!(ref_outcome.major_cycle_count >= 2);
    assert!(ref_outcome.total_actual_minor_iterations > 0);
    let ref_products = [".image.tt0", ".image.tt1", ".residual.tt0", ".pb.tt0"].map(|suffix| {
        (
            suffix,
            read_image_pixels(&root.path().join(format!("ref-explicit{suffix}"))),
        )
    });
    drop(ref_run);

    let _floor = override_automatic_cell_cache_floor(TEST_AUTO_FLOOR_BYTES);

    let full_base = root.path().join("auto-full");
    let full_req = aw_request(
        &ms,
        &full_base,
        &cache,
        &surface,
        512,
        json!("auto"),
        mtmfs.clone(),
    );
    let full = check(&mut breaches, "auto full", &full_req, LAW_WORKERS, AMPLE);
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(full.aw_raises.len(), 1);
    let r_full = full.aw_raises[0];
    log_raise("mtmfs full", &r_full);
    assert_eq!(r_full.holders, EXPECTED_HOLDERS);
    assert_eq!(r_full.floor_bytes, TEST_AUTO_FLOOR_BYTES as u64);
    assert_eq!(r_full.raised_bytes, r_full.every_bytes);
    assert!(r_full.every_bytes > 4 * TEST_AUTO_FLOOR_BYTES as u64);
    let gap = r_full
        .charged_after_bytes
        .saturating_sub(r_full.charged_before_bytes);
    assert!(gap >= 2 << 20, "raise cost gap too narrow: {gap}");
    let full_outcome = full.outcome.as_ref().expect("auto full outcome");
    assert_eq!(full_outcome.workers, LAW_WORKERS);
    assert!(full_outcome.major_cycle_count >= 2);
    assert!(full_outcome.total_actual_minor_iterations > 0);
    for (suffix, ref_pix) in &ref_products {
        let got = read_image_pixels(&root.path().join(format!("auto-full{suffix}")));
        assert_images_close(&format!("full {suffix}"), ref_pix, &got, 1e-5);
    }
    drop(full);

    let low = run_at_target_spare(
        |attempt| {
            aw_request(
                &ms,
                &root.path().join(format!("auto-partial-low-{attempt}")),
                &cache,
                &surface,
                512,
                json!("auto"),
                mtmfs.clone(),
            )
        },
        "mtmfs partial low",
        LAW_WORKERS,
        (AMPLE, r_full.spare_before_bytes),
        gap / 3,
        &mut breaches,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(low.aw_raises.len(), 1);
    let r_low = low.aw_raises[0];
    log_raise("mtmfs partial low", &r_low);
    assert_eq!(r_low.holders, EXPECTED_HOLDERS);
    let low_outcome = low.outcome.as_ref().expect("low partial outcome");
    assert_eq!(low_outcome.workers, LAW_WORKERS);
    assert!(low_outcome.major_cycle_count >= 2);
    assert!(low_outcome.total_actual_minor_iterations > 0);
    let low_prefix =
        if low.aw_raises.is_empty() || root.path().join("auto-partial-low-1.image.tt0").is_dir() {
            "auto-partial-low-1"
        } else {
            "auto-partial-low-0"
        };
    for (suffix, ref_pix) in &ref_products {
        let got = read_image_pixels(&root.path().join(format!("{low_prefix}{suffix}")));
        assert_images_close(&format!("partial-low {suffix}"), ref_pix, &got, 1e-5);
    }
    drop(low);

    let high = run_at_target_spare(
        |attempt| {
            aw_request(
                &ms,
                &root.path().join(format!("auto-partial-high-{attempt}")),
                &cache,
                &surface,
                512,
                json!("auto"),
                mtmfs.clone(),
            )
        },
        "mtmfs partial high",
        LAW_WORKERS,
        (AMPLE, r_full.spare_before_bytes),
        (2 * gap) / 3,
        &mut breaches,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(high.aw_raises.len(), 1);
    let r_high = high.aw_raises[0];
    log_raise("mtmfs partial high", &r_high);
    assert_eq!(r_high.holders, EXPECTED_HOLDERS);
    assert!(
        r_low.floor_bytes < r_low.raised_bytes
            && r_low.raised_bytes < r_high.raised_bytes
            && r_high.raised_bytes < r_full.every_bytes,
        "expected monotonic partial raises: low={r_low:?} high={r_high:?} full={r_full:?}"
    );
    let high_outcome = high.outcome.as_ref().expect("high partial outcome");
    assert_eq!(high_outcome.workers, LAW_WORKERS);
    assert!(high_outcome.major_cycle_count >= 2);
    assert!(high_outcome.total_actual_minor_iterations > 0);
    let high_prefix = if root.path().join("auto-partial-high-1.image.tt0").is_dir() {
        "auto-partial-high-1"
    } else {
        "auto-partial-high-0"
    };
    for (suffix, ref_pix) in &ref_products {
        let got = read_image_pixels(&root.path().join(format!("{high_prefix}{suffix}")));
        assert_images_close(&format!("partial-high {suffix}"), ref_pix, &got, 1e-5);
    }
}

#[test]
fn aw_auto_raise_covers_visibility_write() {
    if !alone("aw_auto_raise_law::aw_auto_raise_covers_visibility_write") {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms_template = evla_observation(root.path(), "template.ms");
    let surface = evla_surface(root.path());
    let cache = root.path().join("native-cf");
    warm(&ms_template, root.path());

    let controls = json!({
        "deconvolver": "hogbom",
        "niter": 4,
        "cycleniter": 2,
        "gain": 0.2,
        "threshold": "1mJy",
        "pbcor": false,
        "savemodel": "modelcolumn",
    });
    let mut breaches = Vec::new();
    let ms_ref = root.path().join("ref.ms");
    copy_dir_recursive(&ms_template, &ms_ref);
    let ref_req = aw_request(
        &ms_ref,
        &root.path().join("ref-vis"),
        &cache,
        &surface,
        512,
        json!(512),
        controls.clone(),
    );
    let ref_run = check(
        &mut breaches,
        "vis explicit ref",
        &ref_req,
        LAW_WORKERS,
        AMPLE,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    let ref_outcome = ref_run.outcome.as_ref().expect("ref");
    assert_eq!(ref_outcome.workers, LAW_WORKERS);
    assert!(ref_outcome.major_cycle_count >= 2);
    let ref_img = read_image_pixels(&root.path().join("ref-vis.image"));
    let ref_vis = read_model_data(&ms_ref);
    drop(ref_run);

    let _floor = override_automatic_cell_cache_floor(TEST_AUTO_FLOOR_BYTES);

    let ms_full = root.path().join("full.ms");
    copy_dir_recursive(&ms_template, &ms_full);
    let full_req = aw_request(
        &ms_full,
        &root.path().join("full-vis"),
        &cache,
        &surface,
        512,
        json!("auto"),
        controls.clone(),
    );
    let full = check(&mut breaches, "vis full", &full_req, LAW_WORKERS, AMPLE);
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(full.aw_raises.len(), 1);
    let r_full = full.aw_raises[0];
    log_raise("vis full", &r_full);
    assert_eq!(r_full.holders, EXPECTED_HOLDERS);
    assert_eq!(r_full.raised_bytes, r_full.every_bytes);
    let full_outcome = full.outcome.as_ref().expect("full");
    assert_eq!(full_outcome.workers, LAW_WORKERS);
    assert!(full_outcome.major_cycle_count >= 2);
    let gap = r_full
        .charged_after_bytes
        .saturating_sub(r_full.charged_before_bytes);
    assert!(gap >= 2 << 20, "raise cost gap too narrow: {gap}");
    assert_images_close(
        "vis full .image",
        &ref_img,
        &read_image_pixels(&root.path().join("full-vis.image")),
        1e-5,
    );
    assert_model_data_close(
        "vis full MODEL_DATA",
        &ref_vis,
        &read_model_data(&ms_full),
        1e-5,
    );
    drop(full);

    let mut partial_tag = String::new();
    let partial = run_at_target_spare(
        |attempt| {
            partial_tag = format!("partial-vis-{attempt}");
            let ms_partial = root.path().join(format!("{partial_tag}.ms"));
            copy_dir_recursive(&ms_template, &ms_partial);
            aw_request(
                &ms_partial,
                &root.path().join(&partial_tag),
                &cache,
                &surface,
                512,
                json!("auto"),
                controls.clone(),
            )
        },
        "vis partial",
        LAW_WORKERS,
        (AMPLE, r_full.spare_before_bytes),
        gap / 2,
        &mut breaches,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(partial.aw_raises.len(), 1);
    let r_partial = partial.aw_raises[0];
    log_raise("vis partial", &r_partial);
    assert_eq!(r_partial.holders, EXPECTED_HOLDERS);
    assert!(
        r_partial.raised_bytes > r_partial.floor_bytes
            && r_partial.raised_bytes < r_partial.every_bytes,
        "expected partial raise, got {r_partial:?}"
    );
    let partial_outcome = partial.outcome.as_ref().expect("partial");
    assert_eq!(partial_outcome.workers, LAW_WORKERS);
    assert!(partial_outcome.major_cycle_count >= 2);
    assert_images_close(
        "vis partial .image",
        &ref_img,
        &read_image_pixels(&root.path().join(format!("{partial_tag}.image"))),
        1e-5,
    );
    assert_model_data_close(
        "vis partial MODEL_DATA",
        &ref_vis,
        &read_model_data(&root.path().join(format!("{partial_tag}.ms"))),
        1e-5,
    );
}

#[test]
fn aw_auto_raise_shares_spare_across_two_aw_domains() {
    if !alone("aw_auto_raise_law::aw_auto_raise_shares_spare_across_two_aw_domains") {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms = evla_observation(root.path(), "aw-two-domains.ms");
    let surface = evla_surface(root.path());
    let cache = root.path().join("native-cf");
    warm(&ms, root.path());

    let two_domain_req = |tag: &str, resident: Value| {
        let outlier_file = root.path().join(format!("{tag}.outliers.txt"));
        write_outlier_file(&outlier_file, &root.path().join(format!("{tag}-outlier")));
        aw_request(
            &ms,
            &root.path().join(format!("{tag}-main")),
            &cache,
            &surface,
            512,
            resident,
            json!({
                "deconvolver": "hogbom",
                "niter": 4,
                "cycleniter": 2,
                "gain": 0.2,
                "threshold": "1mJy",
                "pbcor": false,
                "outlierfile": outlier_file,
            }),
        )
    };
    let mut breaches = Vec::new();
    let ref_run = check(
        &mut breaches,
        "2-domain ref",
        &two_domain_req("ref", json!(512)),
        LAW_WORKERS,
        AMPLE,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    let ref_outcome = ref_run.outcome.as_ref().expect("ref");
    assert_eq!(ref_outcome.workers, LAW_WORKERS);
    assert!(ref_outcome.major_cycle_count >= 2);
    let ref_main = read_image_pixels(&root.path().join("ref-main.image"));
    let ref_outlier = read_image_pixels(&root.path().join("ref-outlier.image"));
    drop(ref_run);

    let _floor = override_automatic_cell_cache_floor(TEST_AUTO_FLOOR_BYTES);

    let full = check(
        &mut breaches,
        "2-domain full",
        &two_domain_req("full", json!("auto")),
        LAW_WORKERS,
        AMPLE,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(full.aw_raises.len(), 2);
    for (idx, r) in full.aw_raises.iter().enumerate() {
        log_raise(&format!("2-domain full [{idx}]"), r);
        assert_eq!(r.holders, EXPECTED_HOLDERS);
        assert_eq!(r.raised_bytes, r.every_bytes);
        assert!(r.every_bytes > 4 * TEST_AUTO_FLOOR_BYTES as u64);
    }
    let gap0 = full.aw_raises[0]
        .charged_after_bytes
        .saturating_sub(full.aw_raises[0].charged_before_bytes);
    let gap1 = full.aw_raises[1]
        .charged_after_bytes
        .saturating_sub(full.aw_raises[1].charged_before_bytes);
    assert!(gap0 >= 2 << 20 && gap1 >= 2 << 20);
    let base_spare = full.aw_raises[0].spare_before_bytes;
    assert_images_close(
        "full main",
        &ref_main,
        &read_image_pixels(&root.path().join("full-main.image")),
        1e-5,
    );
    assert_images_close(
        "full outlier",
        &ref_outlier,
        &read_image_pixels(&root.path().join("full-outlier.image")),
        1e-5,
    );
    drop(full);

    let mut case_a_tag = String::new();
    let first_only = run_at_target_spare(
        |attempt| {
            case_a_tag = format!("first-only-{attempt}");
            two_domain_req(&case_a_tag, json!("auto"))
        },
        "2-domain first partway",
        LAW_WORKERS,
        (AMPLE, base_spare),
        gap0 / 2,
        &mut breaches,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(first_only.aw_raises.len(), 2);
    log_raise("2-domain case A [0]", &first_only.aw_raises[0]);
    log_raise("2-domain case A [1]", &first_only.aw_raises[1]);
    assert_eq!(first_only.aw_raises[0].holders, EXPECTED_HOLDERS);
    assert_eq!(first_only.aw_raises[1].holders, EXPECTED_HOLDERS);
    assert_eq!(
        first_only.outcome.as_ref().expect("case A").workers,
        LAW_WORKERS
    );
    assert!(
        first_only
            .outcome
            .as_ref()
            .expect("case A")
            .major_cycle_count
            >= 2
    );
    assert!(
        first_only.aw_raises[0].raised_bytes > first_only.aw_raises[0].floor_bytes
            && first_only.aw_raises[0].raised_bytes < first_only.aw_raises[0].every_bytes
    );
    assert_eq!(
        first_only.aw_raises[1].raised_bytes,
        first_only.aw_raises[1].floor_bytes
    );
    assert_images_close(
        "case A main",
        &ref_main,
        &read_image_pixels(&root.path().join(format!("{case_a_tag}-main.image"))),
        1e-5,
    );
    assert_images_close(
        "case A outlier",
        &ref_outlier,
        &read_image_pixels(&root.path().join(format!("{case_a_tag}-outlier.image"))),
        1e-5,
    );
    drop(first_only);

    let mut case_b_tag = String::new();
    let second_partway = run_at_target_spare(
        |attempt| {
            case_b_tag = format!("second-partway-{attempt}");
            two_domain_req(&case_b_tag, json!("auto"))
        },
        "2-domain second partway",
        LAW_WORKERS,
        (AMPLE, base_spare),
        gap0 + gap1 / 2,
        &mut breaches,
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
    assert_eq!(second_partway.aw_raises.len(), 2);
    log_raise("2-domain case B [0]", &second_partway.aw_raises[0]);
    log_raise("2-domain case B [1]", &second_partway.aw_raises[1]);
    assert_eq!(second_partway.aw_raises[0].holders, EXPECTED_HOLDERS);
    assert_eq!(second_partway.aw_raises[1].holders, EXPECTED_HOLDERS);
    assert_eq!(
        second_partway.outcome.as_ref().expect("case B").workers,
        LAW_WORKERS
    );
    assert!(
        second_partway
            .outcome
            .as_ref()
            .expect("case B")
            .major_cycle_count
            >= 2
    );
    assert_eq!(
        second_partway.aw_raises[0].raised_bytes,
        second_partway.aw_raises[0].every_bytes
    );
    assert!(
        second_partway.aw_raises[1].raised_bytes > second_partway.aw_raises[1].floor_bytes
            && second_partway.aw_raises[1].raised_bytes < second_partway.aw_raises[1].every_bytes
    );
    assert_images_close(
        "case B main",
        &ref_main,
        &read_image_pixels(&root.path().join(format!("{case_b_tag}-main.image"))),
        1e-5,
    );
    assert_images_close(
        "case B outlier",
        &ref_outlier,
        &read_image_pixels(&root.path().join(format!("{case_b_tag}-outlier.image"))),
        1e-5,
    );
}
