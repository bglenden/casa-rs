// SPDX-License-Identifier: LGPL-3.0-or-later
//! End-to-end Metal admission law that folds `casa_imaging_metal::device_bytes()`
//! into live heap tracking across multi-worker heterogeneous mosaic continuum
//! and cube imaging, including tight pass/refusal checks near the bound (#794).

use casa_imaging::BackendChoice;
use casa_simulation::synthetic::{
    AnalyticComponent, AnalyticSpectrum, Field, ObservationRequest, SkyModel, SpectralSetup,
    generate, tutorial_vla_a_antennas,
};

use super::*;

const HETEROGENEOUS_CELL_ARCSEC: f64 = 0.5;

fn heterogeneous_alma_mosaic(root: &Path) -> PathBuf {
    let measurement_set = root.join("heterogeneous-alma-mosaic.ms");
    let mut antennas = tutorial_vla_a_antennas();
    antennas.truncate(12);
    let count = antennas.len() as f64;
    let centroid = antennas.iter().fold([0.0; 3], |sum, antenna| {
        [
            sum[0] + antenna.position_m[0] / count,
            sum[1] + antenna.position_m[1] / count,
            sum[2] + antenna.position_m[2] / count,
        ]
    });
    for (index, antenna) in antennas.iter_mut().enumerate() {
        for (position, centre) in antenna.position_m.iter_mut().zip(centroid) {
            *position = centre + (*position - centre) / 50.0;
        }
        antenna.dish_diameter_m = if index < 6 { 12.0 } else { 7.0 };
    }
    let mut request =
        ObservationRequest::vla_ppdisk(root.join("unused.fits"), &measurement_set, antennas);
    request.telescope_name = "ALMA".to_string();
    request.duration_seconds = 300.0;
    request.integration_seconds = 60.0;
    let [ra, dec] = request.phase_center_rad;
    let pointing_offset_rad = (10.0 / 3_600.0_f64).to_radians();
    request.fields = vec![
        Field {
            name: "p0".to_string(),
            phase_center_rad: [ra - pointing_offset_rad, dec],
        },
        Field {
            name: "p1".to_string(),
            phase_center_rad: [ra + pointing_offset_rad, dec],
        },
    ];
    request.spectral_windows = (0..16)
        .map(|spw| SpectralSetup {
            name: format!("spw-{spw}"),
            start_frequency_hz: 90.0e9 + f64::from(spw) * 1.5e9,
            channel_width_hz: 1.5e9,
            channel_count: 1,
        })
        .collect();
    let spectrum = |flux_jy: f64, spectral_index: f64| AnalyticSpectrum {
        flux_jy,
        spectral_index,
        reference_frequency_hz: Some(100.0e9),
        line_peak_jy: 0.0,
        line_center_fraction: 0.5,
        line_sigma_fraction: 0.1,
        absorption_peak_jy: 0.0,
        absorption_center_fraction: 0.5,
        absorption_sigma_fraction: 0.1,
    };
    let cell_rad = (HETEROGENEOUS_CELL_ARCSEC / 3_600.0_f64).to_radians();
    request.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("heterogeneous-mosaic".to_string()),
        components: vec![
            AnalyticComponent::Point {
                name: Some("point".to_string()),
                l_rad: -15.0 * cell_rad,
                m_rad: 10.0 * cell_rad,
                spectrum: spectrum(1.0, -0.7),
            },
            AnalyticComponent::Gaussian {
                name: Some("gaussian".to_string()),
                l_rad: 18.0 * cell_rad,
                m_rad: -12.0 * cell_rad,
                major_fwhm_rad: 6.0 * cell_rad,
                minor_fwhm_rad: 6.0 * cell_rad,
                position_angle_rad: 0.0,
                spectrum: spectrum(0.5, 0.0),
            },
        ],
    });
    generate(&request).expect("synthesise heterogeneous ALMA mosaic MS");
    measurement_set
}

fn mosaic_request(measurement_set: &Path, image_name: &Path, extra: Value) -> ImagingRequest {
    let mut controls = json!({
        "backend": "gpu",
        "gridder": "mosaic",
        "deconvolver": "hogbom",
        "cell": format!("{HETEROGENEOUS_CELL_ARCSEC}arcsec"),
        "niter": 100,
        "cycleniter": 50,
        "gain": 0.2,
        "threshold": "1mJy",
    });
    controls
        .as_object_mut()
        .expect("controls")
        .extend(extra.as_object().expect("extra").clone());
    request(measurement_set, image_name, 256, controls)
}

fn find_exact_min_ceiling(
    breaches: &mut Vec<String>,
    label: &str,
    req: &ImagingRequest,
    initial_lo: u64,
    initial_hi: u64,
) -> u64 {
    let mut lo = initial_lo;
    let mut hi = initial_hi.max(initial_lo + (1 << 20));
    let low_check = measure_on(req, 1, lo, true);
    breaches.extend(admission_breach(&format!("{label} lo"), &low_check));
    assert!(
        matches!(
            low_check.outcome,
            Err(ApplicationDispatchError::Admission(_))
        ),
        "{label}: expected refusal at lo={lo}"
    );
    let mut step = 0usize;
    loop {
        let probe = measure_on(req, 1, hi, true);
        breaches.extend(admission_breach(&format!("{label} hi {step}"), &probe));
        match probe.outcome {
            Ok(outcome) => {
                assert_eq!(outcome.summary.backend, BackendChoice::Metal);
                break;
            }
            Err(ApplicationDispatchError::Admission(Admission {
                phase,
                required,
                available,
            })) => {
                eprintln!(
                    "{label} hi step {step}: {phase} required={required} available={available}"
                );
                let gap = required.saturating_sub(available);
                hi += (gap + gap.div_ceil(3)).max(hi / 8);
                step += 1;
                assert!(step < 16, "{label} upper bound did not pass");
            }
            Err(error) => panic!("{label} unexpected failure: {error}"),
        }
    }
    while hi.saturating_sub(lo) > (256 << 10) {
        let mid = lo + (hi - lo) / 2;
        let measured = measure_on(req, 1, mid, true);
        breaches.extend(admission_breach(
            &format!("{label} probe {step}"),
            &measured,
        ));
        step += 1;
        match measured.outcome {
            Ok(outcome) => {
                assert_eq!(outcome.summary.backend, BackendChoice::Metal);
                hi = mid;
            }
            Err(ApplicationDispatchError::Admission(Admission {
                phase,
                required,
                available,
            })) => {
                eprintln!(
                    "{label} probe {step} (mid={mid}): refused at {phase} required={required} available={available}"
                );
                lo = mid;
            }
            Err(error) => panic!("{label} unexpected failure: {error}"),
        }
    }
    eprintln!("{label} converged: lo={lo}, hi={hi}");
    hi
}

/// Heterogeneous 12 m + 7 m, 16-SPW ALMA mosaic on Metal (256² continuum and
/// 8-channel cube) stays within admitted memory with `device_bytes()` folded
/// into live heap accounting, and passes/refuses tightly around its bound.
#[test]
fn heterogeneous_mosaic_stays_within_its_admission() {
    if !alone("metal::heterogeneous_mosaic_stays_within_its_admission") {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms = heterogeneous_alma_mosaic(root.path());
    warm_with(&ms, root.path(), true);

    let mut breaches = Vec::new();
    let req4 = mosaic_request(&ms, &root.path().join("mosaic-4w-ample"), json!({}));
    let m4 = check_on(
        &mut breaches,
        "metal mosaic 4w ample",
        &req4,
        4,
        AMPLE,
        true,
    );
    let max_reserved_4w = {
        let outcome4 = m4.outcome.expect("4w ample succeeds");
        assert_eq!(outcome4.summary.backend, BackendChoice::Metal);
        assert_eq!(outcome4.summary.workers, 4);
        assert!(!outcome4.minor_cycles.is_empty());
        outcome4
            .summary
            .phases
            .iter()
            .map(|p| p.peak_reserved_bytes)
            .max()
            .expect("phases")
    };

    // Verify 4-worker run tightly above its peak reservation stays on 4 workers.
    let mut ceiling_4w = max_reserved_4w + (4 << 20);
    for attempt in 0..8 {
        let tight4 = check_on(
            &mut breaches,
            &format!("metal mosaic 4w tight attempt {attempt}"),
            &mosaic_request(
                &ms,
                &root.path().join(format!("mosaic-4w-tight-{attempt}")),
                json!({}),
            ),
            4,
            ceiling_4w,
            true,
        );
        let ok = tight4.outcome.expect("4w tight succeeds");
        assert_eq!(ok.summary.backend, BackendChoice::Metal);
        if ok.summary.workers == 4 {
            break;
        }
        ceiling_4w += 4 << 20;
        assert!(attempt < 7, "4w tight fit never reached 4 workers");
    }

    // Check 4w below the bound steps down or refuses without exceeding admission.
    {
        let low4_req = mosaic_request(&ms, &root.path().join("mosaic-4w-below"), json!({}));
        let low4 = measure_on(&low4_req, 4, max_reserved_4w.saturating_sub(4 << 20), true);
        breaches.extend(admission_breach("metal mosaic 4w below", &low4));
        match low4.outcome {
            Ok(ok) => assert!(
                ok.summary.workers < 4,
                "below 4w bound must use fewer workers"
            ),
            Err(ApplicationDispatchError::Admission(_)) => {}
            Err(error) => panic!("metal mosaic 4w below unexpected error: {error}"),
        }
    }

    // Tight 1-worker pass a few MB above the bound and refusal a few MB below it.
    let max_reserved_1w = {
        let req1 = mosaic_request(&ms, &root.path().join("mosaic-1w-ample"), json!({}));
        let m1 = check_on(
            &mut breaches,
            "metal mosaic 1w ample",
            &req1,
            1,
            AMPLE,
            true,
        );
        let outcome1 = m1.outcome.expect("1w ample succeeds");
        assert_eq!(outcome1.summary.backend, BackendChoice::Metal);
        outcome1
            .summary
            .phases
            .iter()
            .map(|p| p.peak_reserved_bytes)
            .max()
            .expect("phases")
    };
    let min_1w = find_exact_min_ceiling(
        &mut breaches,
        "metal mosaic 1w min",
        &mosaic_request(&ms, &root.path().join("mosaic-1w-probe"), json!({})),
        held_by_process() + (1 << 20),
        max_reserved_1w,
    );
    {
        let tight1 = check_on(
            &mut breaches,
            "metal mosaic 1w tight pass",
            &mosaic_request(&ms, &root.path().join("mosaic-1w-tight"), json!({})),
            1,
            min_1w + (4 << 20),
            true,
        );
        let tight1_out = tight1.outcome.expect("1w tight pass");
        assert_eq!(tight1_out.summary.backend, BackendChoice::Metal);
        assert_eq!(tight1_out.summary.workers, 1);
    }

    {
        let refuse1 = measure_on(
            &mosaic_request(&ms, &root.path().join("mosaic-1w-refuse"), json!({})),
            1,
            min_1w.saturating_sub(4 << 20),
            true,
        );
        breaches.extend(admission_breach("metal mosaic 1w refuse", &refuse1));
        assert!(
            matches!(refuse1.outcome, Err(ApplicationDispatchError::Admission(_))),
            "1w below bound must be refused by admission: max_reserved_1w={max_reserved_1w}, min_1w={min_1w}"
        );
    }

    // Multi-worker Metal heterogeneous mosaic cube (8 channels across all 16 SPWs).
    {
        let cube_req = mosaic_request(
            &ms,
            &root.path().join("mosaic-cube-4w"),
            json!({
                "specmode": "cube",
                "outframe": "TOPO",
                "spw": "",
                "nchan": 8,
                "start": "90.0GHz",
                "width": "3.0GHz",
                "niter": 40,
                "cycleniter": 20,
            }),
        );
        let cube_m = check_on(
            &mut breaches,
            "metal mosaic cube 4w",
            &cube_req,
            4,
            AMPLE,
            true,
        );
        let cube_out = cube_m.outcome.expect("metal mosaic cube succeeds");
        assert_eq!(cube_out.summary.backend, BackendChoice::Metal);
        assert_eq!(cube_out.summary.workers, 4);
    }

    assert!(breaches.is_empty(), "{breaches:#?}");
}

fn full_stokes_spheroidal_ms(root: &Path) -> PathBuf {
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    let measurement_set = root.join("full-stokes-svd22.ms");
    let mut antennas = tutorial_vla_a_antennas();
    antennas.truncate(12);
    let mut request =
        ObservationRequest::vla_ppdisk(root.join("unused.fits"), &measurement_set, antennas);
    request.duration_seconds = 180.0;
    request.integration_seconds = 30.0;
    request.spectral_windows = vec![SpectralSetup {
        name: "spw-0".to_string(),
        start_frequency_hz: 44.0e9,
        channel_width_hz: 128.0e6,
        channel_count: 8,
    }];
    request.polarization_setup = PolarizationSetup {
        basis: PolarizationBasis::Linear,
        correlation_count: 4,
        source_stokes_fractional_quv: [0.2, 0.3, 0.4],
    };
    let cell_rad = (CELL_ARCSEC / 3_600.0_f64).to_radians();
    request.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("full-stokes-svd22".to_string()),
        components: vec![AnalyticComponent::Point {
            name: Some("point".to_string()),
            l_rad: -12.0 * cell_rad,
            m_rad: 8.0 * cell_rad,
            spectrum: AnalyticSpectrum {
                flux_jy: 1.0,
                spectral_index: -1.5,
                reference_frequency_hz: Some(44.5e9),
                line_peak_jy: 0.0,
                line_center_fraction: 0.5,
                line_sigma_fraction: 0.1,
                absorption_peak_jy: 0.0,
                absorption_center_fraction: 0.5,
                absorption_sigma_fraction: 0.1,
            },
        }],
    });
    generate(&request).expect("synthesise full-Stokes MS");
    measurement_set
}

/// `>= 480^2` (`imsize = 480`, padded `576^2`) full-Stokes `mtmfs` `nterms = 2`
/// standard Spheroidal Metal run admits `svd22` + `FC_SVD22_MODEL` under ample
/// memory and cleanly declines them under a tight `ResourcePolicy::Explicit`
/// budget so `device_bytes()` folded into heap accounting never breaches
/// admitted memory.
#[test]
fn standard_spheroidal_svd22_stays_within_admission() {
    if !alone("metal::standard_spheroidal_svd22_stays_within_admission") {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms = full_stokes_spheroidal_ms(root.path());
    warm_with(&ms, root.path(), true);

    let make_req = |name: &str| {
        request(
            &ms,
            &root.path().join(name),
            480,
            json!({
                "backend": "gpu",
                "gridder": "standard",
                "stokes": "IQUV",
                "deconvolver": "mtmfs",
                "nterms": 2,
                "scales": [0, 5],
                "weighting": "natural",
                "niter": 30,
                "cycleniter": 15,
                "gain": 0.2,
                "threshold": "1mJy",
            }),
        )
    };

    let mut breaches = Vec::new();
    let (ample_peak, ample_reserved) = {
        let ample = check_on(
            &mut breaches,
            "metal svd22 480 ample",
            &make_req("svd22-ample"),
            2,
            AMPLE,
            true,
        );
        let ample_out = ample.outcome.expect("ample 480^2 svd22 Metal run succeeds");
        assert_eq!(ample_out.summary.backend, BackendChoice::Metal);
        assert!(
            !ample_out.minor_cycles.is_empty(),
            "expected >= 1 minor cycle so both MC1 svd22 and MC2 FC_SVD22_MODEL run"
        );
        // 576^2 IQUV nterms=2 half-plane ([292, 577]) svd22 + svd_model adds
        // ~484 MiB to the pass peak (~226 MiB svd_lo + 32 MiB hi_hash + ~226 MiB svd_model).
        assert!(
            ample.peak > (400_i64 << 20),
            "expected ample run to activate svd22 (>400 MiB peak), got {} B",
            ample.peak
        );
        (ample.peak, ample.reserved)
    };

    // Tight explicit ceiling below half-plane svd22 (~484 MiB extra) yet well
    // above non-SVD base: Metal must cleanly decline svd22/svd_model pre-dispatch
    // and still succeed.
    let tight_budget = held_by_process() + ample_reserved.saturating_sub(420 << 20);
    {
        let tight = check_on(
            &mut breaches,
            "metal svd22 480 tight",
            &make_req("svd22-tight"),
            2,
            tight_budget,
            true,
        );
        let tight_out = tight
            .outcome
            .expect("tight explicit budget must decline svd22 cleanly and still succeed on Metal");
        assert_eq!(tight_out.summary.backend, BackendChoice::Metal);
        assert!(
            tight.reserved + (250 << 20) < ample_reserved,
            "tight budget must step down svd22 reservation: tight={} ample={}",
            tight.reserved,
            ample_reserved
        );
        assert!(
            tight.peak + (250_i64 << 20) < ample_peak,
            "tight budget must decline svd22 device allocation: tight={} ample={}",
            tight.peak,
            ample_peak
        );
    }

    assert!(breaches.is_empty(), "{breaches:#?}");
}
