// SPDX-License-Identifier: LGPL-3.0-or-later

//! Counting-allocator admission laws for standalone image-domain `deconvolve` (#3014).

use std::path::Path;

use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    StokesCoordinate, StokesType,
};
use casa_core::measures::{direction::DirectionRef, frequency::FrequencyRef};
use casa_images::{GaussianBeam, ImageBeamSet, ImageInfo, PagedImage};
use casa_imaging::{
    Cancel, DeconvolveError, DeconvolveOutcome, DeconvolveRequest, default_deconvolve_parameters,
    execute_deconvolve,
};
use casa_imaging_runtime::MinorCycleRunError;
use ndarray::{ArrayD, IxDyn};

use super::*;

/// Constant metadata and image-header allowance for standalone `deconvolve`
/// (which has no MS or table-cache warming; issue #3014 measured 13,830 B
/// above `56N` for both 128²×8 and 256²×8, and 4-worker runs add ~57 KiB
/// for the worker pool).
const METADATA_ALLOWANCE: i64 = 192 << 10;

/// Over-charge slack above proportional bound for small cubes (header/cache
/// constants and FFTW planning buffers).
const DECONVOLVE_OVER_CHARGE_RATIO: f64 = 1.5;
const DECONVOLVE_OVER_CHARGE_SLACK: u64 = 4 << 20;

fn is_admission(err: &DeconvolveError) -> bool {
    matches!(
        err,
        DeconvolveError::Admission(_)
            | DeconvolveError::MinorCycle(MinorCycleRunError::Admission(_))
    )
}

struct DeconvolveMeasured {
    outcome: Result<DeconvolveOutcome, DeconvolveError>,
    peak: i64,
    excess: i64,
    reserved: u64,
    phases: Vec<PhaseMeasure>,
}

fn test_coordinates(stokes: Vec<StokesType>) -> CoordinateSystem {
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
    coords
}

fn write_gaussian_cube(prefix: &Path, nx: usize, ny: usize, channels: usize, amp: f32) {
    let coords = test_coordinates(vec![StokesType::I]);
    let sigma = 2.0_f64;
    let cx = nx / 2;
    let cy = ny / 2;
    let gaussian =
        |dx: f64, dy: f64| -> f32 { (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32 };
    let psf_data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, channels]), |idx| {
        gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
    });
    let mut psf = PagedImage::<f32>::create(
        vec![nx, ny, 1, channels],
        coords.clone(),
        format!("{}.psf", prefix.display()),
    )
    .expect("create psf");
    psf.put_slice(&psf_data, &[0; 4]).expect("write psf");
    psf.set_units("Jy/beam").expect("psf units");
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    psf.set_image_info(&ImageInfo {
        beam_set: ImageBeamSet::from_grid(vec![
            vec![GaussianBeam {
                major: fwhm_rad,
                minor: fwhm_rad,
                position_angle: 0.0,
            }];
            channels
        ]),
        ..ImageInfo::default()
    })
    .expect("psf beam");
    psf.save().expect("save psf");

    let res_data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, channels]), |idx| {
        let ch_scale = 1.0 + 0.1 * idx[3] as f32;
        amp * ch_scale * gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
    });
    let mut res = PagedImage::<f32>::create(
        vec![nx, ny, 1, channels],
        coords,
        format!("{}.residual", prefix.display()),
    )
    .expect("create residual");
    res.put_slice(&res_data, &[0; 4]).expect("write residual");
    res.set_units("Jy/beam").expect("residual units");
    res.save().expect("save residual");
}

fn write_two_term_taylor(prefix: &Path, nx: usize, ny: usize) {
    let coords = test_coordinates(vec![StokesType::I]);
    let sigma = 2.0_f64;
    let cx = nx / 2;
    let cy = ny / 2;
    let gaussian =
        |dx: f64, dy: f64| -> f32 { (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32 };
    let fwhm_rad = sigma * 2.354_820_045 * 4.848_136_8e-6;
    for (term, scale) in [1.0_f32, 0.0_f32, 0.05_f32].into_iter().enumerate() {
        let data = ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
            scale * gaussian(idx[0] as f64 - cx as f64, idx[1] as f64 - cy as f64)
        });
        let mut img = PagedImage::<f32>::create(
            vec![nx, ny, 1, 1],
            coords.clone(),
            format!("{}.psf.tt{term}", prefix.display()),
        )
        .expect("create psf term");
        img.put_slice(&data, &[0; 4]).expect("write psf term");
        if term == 0 {
            img.set_image_info(&ImageInfo {
                beam_set: ImageBeamSet::new(GaussianBeam {
                    major: fwhm_rad,
                    minor: fwhm_rad,
                    position_angle: 0.0,
                }),
                ..ImageInfo::default()
            })
            .expect("psf beam");
        }
        img.save().expect("save psf term");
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
        .expect("create residual term");
        img.put_slice(&data, &[0; 4]).expect("write residual term");
        img.set_units("Jy/beam").expect("residual units");
        img.save().expect("save residual term");
    }
}

fn deconvolve_request(prefix: &Path, overrides: Value) -> DeconvolveRequest {
    let mut map = default_deconvolve_parameters();
    map.insert("imagename".to_string(), json!(prefix));
    map.insert("restoration".to_string(), json!(false));
    map.insert("stage_timing".to_string(), json!(true));
    if let Some(obj) = overrides.as_object() {
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    DeconvolveRequest::from_parameters(&map).expect("valid deconvolve request")
}

fn measure_deconvolve(
    request: DeconvolveRequest,
    workers: usize,
    ceiling: u64,
    cancel: Cancel,
) -> DeconvolveMeasured {
    let prior = held_by_process();
    FIXED.store(prior, Ordering::Relaxed);
    ALLOWANCE.store(0, Ordering::Relaxed);
    PEAK.store(0, Ordering::Relaxed);
    EXCESS.store(i64::MIN, Ordering::Relaxed);
    EXCESS_AT.store(0, Ordering::Relaxed);
    RESERVED_PEAK.store(0, Ordering::Relaxed);
    RECORDED.store(0, Ordering::Relaxed);
    LAST[0].store(0, Ordering::Relaxed);
    LAST[1].store(0, Ordering::Relaxed);
    PHASE_PEAK.store(0, Ordering::Relaxed);
    PHASE_RESERVED.store(0, Ordering::Relaxed);
    let _ = STARTED.get_or_init(Instant::now);
    let context = RunContext {
        host: HOST,
        policy: ResourcePolicy::Explicit {
            workers,
            memory: ceiling,
        },
        cancel,
        summary: None,
    };
    let phases = std::sync::Arc::new(Mutex::new(Vec::new()));
    let recorder = tracing_subscriber::layer::SubscriberExt::with(
        tracing_subscriber::registry(),
        PhaseRecorder {
            phases: phases.clone(),
        },
    );
    DEVICE_BASELINE.store(casa_imaging_metal::device_bytes(), Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let outcome =
        tracing::subscriber::with_default(recorder, || execute_deconvolve(request, context));
    MEASURING.store(false, Ordering::Relaxed);
    let after = held_by_process();
    assert_eq!(
        after, prior,
        "reservations must return to baseline ({prior}) on every exit, found {after}"
    );
    let phases = phases.lock().expect("phases").clone();
    DeconvolveMeasured {
        outcome,
        peak: PEAK.load(Ordering::Relaxed),
        excess: EXCESS.load(Ordering::Relaxed),
        reserved: RESERVED_PEAK.load(Ordering::Relaxed),
        phases,
    }
}

fn log_measured(label: &str, m: &DeconvolveMeasured) {
    let status = match &m.outcome {
        Ok(out) => format!(
            "Ok(iters={}, actual={})",
            out.total_minor_iterations, out.total_actual_minor_iterations
        ),
        Err(err) => format!("Err({err})"),
    };
    eprintln!(
        "{label}: peak={} B, reserved={} B, excess={} B, {status}",
        m.peak, m.reserved, m.excess
    );
    for phase in &m.phases {
        eprintln!(
            "  phase {:>24}: peak={} B, reserved={} B",
            phase.name, phase.peak, phase.reserved
        );
    }
}

fn assert_no_publication(prefix: &Path) {
    for ext in ["mask", "model", "image"] {
        assert!(
            !prefix.with_extension(ext).exists(),
            "refused run published {}",
            prefix.with_extension(ext).display()
        );
    }
}

fn dump_timeline() {
    let at = EXCESS_AT.load(Ordering::Relaxed) as i64;
    let count = RECORDED.load(Ordering::Relaxed).min(SAMPLES);
    eprintln!("  excess_at={at} ns ({count} samples):");
    for slot in &TIMELINE[..count] {
        let t = slot[0].load(Ordering::Relaxed);
        let used = slot[1].load(Ordering::Relaxed);
        let res = slot[2].load(Ordering::Relaxed);
        eprintln!(
            "    t={t:>12} used={used:>10} res={res:>10} diff={:>10}",
            used - res
        );
    }
}

fn assert_bounds(label: &str, m: &DeconvolveMeasured) {
    if m.excess > METADATA_ALLOWANCE {
        dump_timeline();
    }
    assert!(
        m.excess <= METADATA_ALLOWANCE,
        "{label}: under-charged by {} B (peak {} B, reserved {} B, allowance {METADATA_ALLOWANCE} B)",
        m.excess,
        m.peak,
        m.reserved
    );
    let bound =
        (DECONVOLVE_OVER_CHARGE_RATIO * m.peak.max(0) as f64) as u64 + DECONVOLVE_OVER_CHARGE_SLACK;
    assert!(
        m.reserved <= bound,
        "{label}: over-charged reserved {} B vs bound {bound} B (peak {} B)",
        m.reserved,
        m.peak
    );
}

fn read_image_values(path: &Path) -> Vec<f32> {
    PagedImage::<f32>::open(path)
        .expect("open image")
        .get()
        .expect("read image")
        .iter()
        .copied()
        .collect()
}

fn assert_same_products(label: &str, a: &Path, b: &Path, exts: &[&str]) {
    for ext in exts {
        let va = read_image_values(&a.with_extension(ext));
        let vb = read_image_values(&b.with_extension(ext));
        assert_eq!(va.len(), vb.len(), "{label} .{ext} length mismatch");
        for (idx, (&x, &y)) in va.iter().zip(&vb).enumerate() {
            assert_eq!(
                x.to_bits(),
                y.to_bits(),
                "{label} .{ext} pixel {idx}: {x} != {y}"
            );
        }
    }
}

fn add_mask_marker(prefix: &Path) -> std::path::PathBuf {
    let marker = prefix.with_extension("residual").join("original");
    std::fs::write(&marker, b"keep").expect("write marker");
    marker
}

/// Issue #3014 exact repro matrix for Högbom: refuse before allocating cube
/// arrays under tight budgets, refuse cleanly at just-too-small ceilings,
/// succeed at a workable budget with exact CLEAN product parity, and return
/// reservations to baseline on every exit.
#[test]
fn standalone_hogbom_refuses_before_cube_allocation_and_fits_workable_budget() {
    if !alone(
        "deconvolve::standalone_hogbom_refuses_before_cube_allocation_and_fits_workable_budget",
    ) {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    for (side, channels, niter) in [(128, 8, 0), (256, 8, 0), (128, 8, 2), (256, 8, 2)] {
        let prefix = root
            .path()
            .join(format!("tight-{side}x{channels}-n{niter}"));
        write_gaussian_cube(&prefix, side, side, channels, 2.0);
        let marker = add_mask_marker(&prefix);
        let req = deconvolve_request(&prefix, json!({ "deconvolver": "hogbom", "niter": niter }));
        let m = measure_deconvolve(req, 1, 2 << 20, Cancel::new());
        let label = format!("hogbom {side}x{side}x{channels} niter={niter} @ 2 MiB");
        log_measured(&label, &m);
        assert!(
            matches!(m.outcome, Err(DeconvolveError::Admission(_))),
            "{label}: expected admission refusal"
        );
        assert!(
            m.peak < (512 << 10),
            "{label}: allocated {} B before refusal (expected no cube allocation)",
            m.peak
        );
        assert_eq!(m.reserved, 0, "{label}: refused before taking reservation");
        assert_no_publication(&prefix);
        assert!(marker.exists(), "{label}: residual was replaced");
    }

    // Compare just-too-small vs workable budget vs ample reference on 128x128x8 niter=2.
    let ample_prefix = root.path().join("hogbom-ample");
    write_gaussian_cube(&ample_prefix, 128, 128, 8, 2.0);
    let ample_req = deconvolve_request(
        &ample_prefix,
        json!({ "deconvolver": "hogbom", "niter": 2 }),
    );
    let ample = measure_deconvolve(ample_req, 1, AMPLE, Cancel::new());
    log_measured("hogbom 128x128x8 niter=2 ample", &ample);
    let ample_out = ample.outcome.as_ref().expect("ample hogbom succeeds");
    assert_eq!(ample_out.total_minor_iterations, 16);
    assert_bounds("hogbom 128x128x8 niter=2 ample", &ample);

    let just_small_prefix = root.path().join("hogbom-just-small");
    write_gaussian_cube(&just_small_prefix, 128, 128, 8, 2.0);
    let just_small_req = deconvolve_request(
        &just_small_prefix,
        json!({ "deconvolver": "hogbom", "niter": 2 }),
    );
    let just_small = measure_deconvolve(
        just_small_req,
        1,
        ample.reserved.saturating_sub(1),
        Cancel::new(),
    );
    log_measured("hogbom 128x128x8 niter=2 reserved-1", &just_small);
    assert!(
        matches!(just_small.outcome, Err(DeconvolveError::Admission(_))),
        "reserved-1 must refuse cleanly"
    );
    assert_bounds("hogbom 128x128x8 niter=2 reserved-1", &just_small);
    assert_no_publication(&just_small_prefix);

    let fit_prefix = root.path().join("hogbom-fit");
    write_gaussian_cube(&fit_prefix, 128, 128, 8, 2.0);
    let fit_req = deconvolve_request(&fit_prefix, json!({ "deconvolver": "hogbom", "niter": 2 }));
    let fit = measure_deconvolve(fit_req, 1, ample.reserved, Cancel::new());
    log_measured("hogbom 128x128x8 niter=2 exact reserved", &fit);
    assert_eq!(
        fit.outcome
            .as_ref()
            .expect("exact reserved succeeds")
            .total_minor_iterations,
        16
    );
    assert_bounds("hogbom 128x128x8 niter=2 exact reserved", &fit);
    assert_same_products(
        "hogbom 128x128x8",
        &fit_prefix,
        &ample_prefix,
        &["model", "residual", "mask"],
    );
}

/// Standalone MEM with retained residuals: refuse before cube allocation on
/// tight budget, refuse before minor-cycle execution when workspace exceeds
/// budget, succeed at exact reserved budget with unchanged MEM products, and
/// verify minor-cycle workspace fits its phase reservation.
#[test]
fn standalone_mem_refuses_before_allocation_and_fits_phase_reservations() {
    if !alone("deconvolve::standalone_mem_refuses_before_allocation_and_fits_phase_reservations") {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let mem_controls = || json!({ "deconvolver": "mem", "niter": 2, "threshold": "0.1Jy" });
    let tight = root.path().join("mem-tight");
    write_gaussian_cube(&tight, 128, 128, 8, 2.0);
    let tight_m = measure_deconvolve(
        deconvolve_request(&tight, mem_controls()),
        1,
        2 << 20,
        Cancel::new(),
    );
    log_measured("mem 128x128x8 niter=2 @ 2 MiB", &tight_m);
    assert!(matches!(
        tight_m.outcome,
        Err(DeconvolveError::Admission(_))
    ));
    assert!(
        tight_m.peak < (512 << 10),
        "MEM allocated {} B before refusal",
        tight_m.peak
    );
    assert_eq!(tight_m.reserved, 0);
    assert_no_publication(&tight);

    let ample = root.path().join("mem-ample");
    write_gaussian_cube(&ample, 128, 128, 8, 2.0);
    let ample_m = measure_deconvolve(
        deconvolve_request(&ample, mem_controls()),
        1,
        AMPLE,
        Cancel::new(),
    );
    log_measured("mem 128x128x8 niter=2 ample", &ample_m);
    let ample_out = ample_m.outcome.as_ref().expect("ample MEM succeeds");
    assert!(ample_out.total_minor_iterations > 0);
    assert_bounds("mem 128x128x8 niter=2 ample", &ample_m);
    for phase in &ample_m.phases {
        assert!(
            phase.peak <= phase.reserved as i64 + METADATA_ALLOWANCE,
            "MEM phase {} exceeded reservation: peak {} > reserved {} + {METADATA_ALLOWANCE}",
            phase.name,
            phase.peak,
            phase.reserved
        );
    }

    // Refuse cleanly when setup + prepare fit but minor cycle does not.
    let minor_phase = ample_m
        .phases
        .iter()
        .find(|p| p.name == "minor cycle")
        .expect("minor cycle phase recorded");
    let minor_refuse = root.path().join("mem-minor-refuse");
    write_gaussian_cube(&minor_refuse, 128, 128, 8, 2.0);
    let minor_refuse_m = measure_deconvolve(
        deconvolve_request(&minor_refuse, mem_controls()),
        1,
        minor_phase.reserved.saturating_sub(1),
        Cancel::new(),
    );
    log_measured("mem 128x128x8 minor-reserved-1", &minor_refuse_m);
    assert!(
        minor_refuse_m.outcome.as_ref().is_err_and(is_admission),
        "expected admission refusal, got {:?}",
        minor_refuse_m.outcome.as_ref().err()
    );
    assert_bounds("mem 128x128x8 minor-reserved-1", &minor_refuse_m);
    assert_no_publication(&minor_refuse);

    // Succeed cleanly at exact peak reservation and match ample products bit-for-bit.
    let fit = root.path().join("mem-fit");
    write_gaussian_cube(&fit, 128, 128, 8, 2.0);
    let fit_m = measure_deconvolve(
        deconvolve_request(&fit, mem_controls()),
        1,
        ample_m.reserved,
        Cancel::new(),
    );
    log_measured("mem 128x128x8 exact reserved", &fit_m);
    assert!(fit_m.outcome.is_ok(), "MEM exact reserved must succeed");
    assert_bounds("mem 128x128x8 exact reserved", &fit_m);
    assert_same_products(
        "mem 128x128x8",
        &fit,
        &ample,
        &["model", "residual", "mask"],
    );
}

/// Scaling across image area, channel count, worker count, coupled Constant
/// and Taylor refresh overlap, existing mask admission, and cancellation/retry.
#[test]
fn standalone_deconvolve_scales_with_area_channels_and_workers() {
    if !alone("deconvolve::standalone_deconvolve_scales_with_area_channels_and_workers") {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let run_case = |label: &str, side: usize, ch: usize, workers: usize, deconvolver: &str| {
        let prefix = root.path().join(label.replace(' ', "-"));
        write_gaussian_cube(&prefix, side, side, ch, 2.0);
        let overrides = if deconvolver == "mem" {
            json!({ "deconvolver": deconvolver, "niter": 2, "threshold": "0.1Jy" })
        } else {
            json!({ "deconvolver": deconvolver, "niter": 2 })
        };
        let req = deconvolve_request(&prefix, overrides);
        let m = measure_deconvolve(req, workers, AMPLE, Cancel::new());
        log_measured(label, &m);
        assert!(m.outcome.is_ok(), "{label} failed: {:?}", m.outcome.err());
        assert_bounds(label, &m);
        (prefix, m)
    };

    // Area and channel scaling for Högbom and MEM.
    let (_, h_64_2) = run_case("hogbom 64x2 w1", 64, 2, 1, "hogbom");
    let (_, h_64_8) = run_case("hogbom 64x8 w1", 64, 8, 1, "hogbom");
    let (_, h_128_8_w1) = run_case("hogbom 128x8 w1", 128, 8, 1, "hogbom");
    let (_, h_128_8_w4) = run_case("hogbom 128x8 w4", 128, 8, 4, "hogbom");
    assert!(h_64_8.reserved > 3 * h_64_2.reserved);
    assert!(h_128_8_w1.reserved > 3 * h_64_8.reserved);
    let h_minor_w1 = h_128_8_w1
        .phases
        .iter()
        .find(|p| p.name == "minor cycle")
        .expect("hogbom w1 minor")
        .reserved;
    let h_minor_w4 = h_128_8_w4
        .phases
        .iter()
        .find(|p| p.name == "minor cycle")
        .expect("hogbom w4 minor")
        .reserved;
    assert!(
        h_minor_w4 > h_minor_w1,
        "4-worker Högbom minor reservation ({h_minor_w4}) must exceed 1-worker ({h_minor_w1})"
    );

    let (_, m_64_2) = run_case("mem 64x2 w1", 64, 2, 1, "mem");
    let (_, m_64_8) = run_case("mem 64x8 w1", 64, 8, 1, "mem");
    let (_, m_128_8_w1) = run_case("mem 128x8 w1", 128, 8, 1, "mem");
    let (_, m_128_8_w4) = run_case("mem 128x8 w4", 128, 8, 4, "mem");
    assert!(m_64_8.reserved > 2 * m_64_2.reserved);
    assert!(m_128_8_w1.reserved > 3 * m_64_8.reserved);
    let m_minor_w1 = m_128_8_w1
        .phases
        .iter()
        .find(|p| p.name == "minor cycle")
        .expect("mem w1 minor")
        .reserved;
    let m_minor_w4 = m_128_8_w4
        .phases
        .iter()
        .find(|p| p.name == "minor cycle")
        .expect("mem w4 minor")
        .reserved;
    assert!(
        m_minor_w4 > m_minor_w1,
        "4-worker MEM minor reservation ({m_minor_w4}) must exceed 1-worker ({m_minor_w1})"
    );

    // Coupled Constant (channels == 1) and two-term Taylor refresh overlap.
    let (_, _const_m) = run_case("hogbom 128x1 w1", 128, 1, 1, "hogbom");
    let taylor = root.path().join("taylor-128");
    write_two_term_taylor(&taylor, 128, 128);
    let taylor_m = measure_deconvolve(
        deconvolve_request(
            &taylor,
            json!({ "deconvolver": "mtmfs", "nterms": 2, "scales": [0], "niter": 2 }),
        ),
        1,
        AMPLE,
        Cancel::new(),
    );
    log_measured("mtmfs 128x128 nterms=2 niter=2", &taylor_m);
    assert!(taylor_m.outcome.is_ok());
    assert_bounds("mtmfs 128x128 nterms=2 niter=2", &taylor_m);

    // Cancellation before publication leaves inputs untouched, and retry succeeds.
    let cancel_prefix = root.path().join("cancel-retry");
    write_gaussian_cube(&cancel_prefix, 64, 64, 4, 2.0);
    let cancelled = Cancel::new();
    cancelled.cancel();
    let cancel_m = measure_deconvolve(
        deconvolve_request(
            &cancel_prefix,
            json!({ "deconvolver": "hogbom", "niter": 2 }),
        ),
        1,
        AMPLE,
        cancelled,
    );
    assert!(matches!(cancel_m.outcome, Err(DeconvolveError::Cancelled)));
    assert_no_publication(&cancel_prefix);
    let retry_m = measure_deconvolve(
        deconvolve_request(
            &cancel_prefix,
            json!({ "deconvolver": "hogbom", "niter": 2 }),
        ),
        1,
        AMPLE,
        Cancel::new(),
    );
    assert!(retry_m.outcome.is_ok());
    assert_bounds("retry after cancel", &retry_m);
    // Re-running reuses the existing `.mask` image and admits it before reading.
    let reuse_m = measure_deconvolve(
        deconvolve_request(
            &cancel_prefix,
            json!({ "deconvolver": "hogbom", "niter": 2 }),
        ),
        1,
        AMPLE,
        Cancel::new(),
    );
    assert!(reuse_m.outcome.is_ok());
    assert_bounds("reuse existing mask", &reuse_m);
}
