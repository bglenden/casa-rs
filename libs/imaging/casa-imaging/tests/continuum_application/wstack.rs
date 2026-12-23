// SPDX-License-Identifier: LGPL-3.0-or-later
//! End-to-end widefield `gridder="wproject"` W-stacking (`wgridder`) tests:
//! verifies automatic dispatch, far off-axis point-source recovery, CPU vs
//! Metal MT-MFS `nterms=2` parity across images/PSFs/residuals, and
//! `savemodel="modelcolumn"` parity.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use casa_imaging::availability::Unsupported;
use casa_simulation::synthetic::{
    AnalyticComponent, AnalyticSpectrum, ObservationRequest, SkyModel, SpectralSetup, generate,
    tutorial_vla_a_antennas,
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};

use super::*;

#[derive(Default)]
struct WStackTrace {
    activated: bool,
}

struct MessageCapture(Arc<Mutex<WStackTrace>>);

impl Visit for WStackTrace {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message"
            && format!("{value:?}").contains("dispatching to improved W-stacking")
        {
            self.activated = true;
        }
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for MessageCapture {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if let Ok(mut guard) = self.0.lock() {
            event.record(&mut *guard);
        }
    }
}

fn widefield_pband_ms(root: &Path, name: &str) -> PathBuf {
    let ms_path = root.join(name);
    let all_antennas = tutorial_vla_a_antennas();
    // Pick 10 antennas spanning all three VLA arms (W, E, N) so both UV
    // coverage and `w` (projected along the North-South arm at dec = -23°)
    // are strong. Scaling by 0.16x at 320 MHz gives `w_max ~ 2500 λ`,
    // `w_max * delta_n ~ 5.0` (> 2.0 threshold) with ~15 w-layers.
    let mut antennas: Vec<_> = all_antennas.into_iter().step_by(3).take(10).collect();
    let origin = antennas[0].position_m;
    for ant in &mut antennas {
        for (coord, &orig) in ant.position_m.iter_mut().zip(&origin) {
            *coord = orig + (*coord - orig) * 0.16;
        }
    }
    let mut req = ObservationRequest::vla_ppdisk(root.join("unused.fits"), &ms_path, antennas);
    req.telescope_name = "VLA".to_string();
    req.duration_seconds = 2_400.0;
    req.integration_seconds = 240.0;
    req.spectral_windows = vec![SpectralSetup {
        name: "pband".to_string(),
        start_frequency_hz: 290.0e6,
        channel_width_hz: 16.0e6,
        channel_count: 4,
    }];
    let cell_rad = (18.0_f64 / 3_600.0).to_radians();
    let spectrum = |flux_jy: f64, alpha: f64| AnalyticSpectrum {
        flux_jy,
        spectral_index: alpha,
        reference_frequency_hz: Some(314.0e6),
        line_peak_jy: 0.0,
        line_center_fraction: 0.5,
        line_sigma_fraction: 0.1,
        absorption_peak_jy: 0.0,
        absorption_center_fraction: 0.5,
        absorption_sigma_fraction: 0.1,
    };
    req.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("widefield-wstack".to_string()),
        components: vec![
            AnalyticComponent::Point {
                name: Some("center".to_string()),
                l_rad: 0.0,
                m_rad: 0.0,
                spectrum: spectrum(1.5, -0.6),
            },
            // Off-axis (140, 100 px = 0.86 deg from phase center, inside the VLA
            // P-band primary beam where PB ~ 0.65 yet w*(n-1) still creates
            // severe phase winding that smears a 2D `standard` gridder).
            AnalyticComponent::Point {
                name: Some("offaxis".to_string()),
                l_rad: -140.0 * cell_rad,
                m_rad: 100.0 * cell_rad,
                spectrum: spectrum(1.0, -0.8),
            },
        ],
    });
    generate(&req).expect("synthesise widefield P-band MS");
    ms_path
}

fn read_image_values(base: &Path, suffix: &str) -> Vec<f32> {
    let image = PagedImage::<f32>::open(PathBuf::from(format!("{}{suffix}", base.display())))
        .expect("open image product");
    let shape = image.shape().to_vec();
    image
        .get_slice(&vec![0; shape.len()], &shape)
        .expect("read image")
        .iter()
        .copied()
        .collect()
}

fn read_model_column(ms_path: &Path) -> Vec<num_complex::Complex64> {
    let ms = MeasurementSet::open(ms_path).expect("open ms");
    let row_count = ms.main_table().row_count();
    let col = ms
        .data_column(VisibilityDataColumn::ModelData)
        .expect("MODEL_DATA column");
    let mut out = Vec::new();
    for row in 0..row_count {
        let ArrayValue::Complex32(arr) = col.get(row).expect("MODEL_DATA row") else {
            panic!("MODEL_DATA row is complex");
        };
        for c in arr.iter() {
            out.push(num_complex::Complex64::new(
                f64::from(c.re),
                f64::from(c.im),
            ));
        }
    }
    out
}

fn slice_nrms(a: &[f32], b: &[f32]) -> f64 {
    assert_eq!(a.len(), b.len());
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (&x, &y) in a.iter().zip(b) {
        let d = f64::from(x) - f64::from(y);
        err_sq += d * d;
        ref_sq += f64::from(y).powi(2);
    }
    (err_sq / ref_sq.max(1e-30)).sqrt()
}

#[test]
fn widefield_wproject_mtmfs_savemodel_cpu_and_metal_match() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms_cpu = widefield_pband_ms(root.path(), "widefield-cpu.ms");
    let ms_gpu = widefield_pband_ms(root.path(), "widefield-gpu.ms");

    let make_req = |vis: &Path, imagename: &Path, backend: &str| {
        crate::imaging::request(json!({
            "vis": vis,
            "imagename": imagename,
            "imsize": [1024, 1024],
            "cell": ["18.0arcsec", "18.0arcsec"],
            "stokes": "I",
            "gridder": "wproject",
            "wprojplanes": 64,
            "deconvolver": "mtmfs",
            "nterms": 2,
            "weighting": "briggs",
            "robust": 0.0,
            "niter": 30,
            "cycleniter": 15,
            "nmajor": 2,
            "savemodel": "modelcolumn",
            "backend": backend,
            "gridprecision": "f32",
        }))
    };

    let cpu_base = root.path().join("wstack-cpu");
    let trace_state = Arc::new(Mutex::new(WStackTrace::default()));
    let subscriber = tracing_subscriber::registry().with(MessageCapture(trace_state.clone()));
    let cpu_outcome = tracing::subscriber::with_default(subscriber, || {
        casa_imaging::execute(
            &make_req(&ms_cpu, &cpu_base, "cpu"),
            context_with(ResourcePolicy::Balanced),
        )
        .expect("CPU widefield W-stacking run")
    });
    assert!(
        trace_state.lock().unwrap().activated,
        "widefield gridder=wproject imsize=1024 wprojplanes=64 must dispatch to W-stacking"
    );
    assert!(
        cpu_outcome.major_cycle_count >= 2,
        "expected >= 2 major cycles, got {}",
        cpu_outcome.major_cycle_count
    );

    // `PagedImage` arrays have shape `[nx, ny, npol, nchan]` (axis 0 = x/RA,
    // axis 1 = y/Dec), and `dx < 0`, so `(l = -320*cell, m = +240*cell)` lands
    // at pixel `(x = 512 + 320 = 832, y = 512 + 240 = 752)` -> flat index `x * 1024 + y`.
    // Verify `standard` (no w-correction) smears the off-axis source while
    // W-stacking recovers the full PB-attenuated peak at (652, 612), matching
    // `WPlanes`!
    let std_base = root.path().join("standard-ref");
    let std_req = crate::imaging::request(json!({
        "vis": &ms_cpu,
        "imagename": &std_base,
        "imsize": [1024, 1024],
        "cell": ["18.0arcsec", "18.0arcsec"],
        "stokes": "I",
        "gridder": "standard",
        "deconvolver": "mtmfs",
        "nterms": 2,
        "weighting": "briggs",
        "robust": 0.0,
        "niter": 0,
        "backend": "cpu",
    }));
    casa_imaging::execute(&std_req, context_with(ResourcePolicy::Balanced)).expect("standard");
    let std_img0 = read_image_values(&std_base, ".image.tt0");
    let std_offaxis = std_img0[652 * 1024 + 612];

    let cpu_img0 = read_image_values(&cpu_base, ".image.tt0");
    let center_px = cpu_img0[512 * 1024 + 512];
    let offaxis_px = cpu_img0[652 * 1024 + 612];
    assert!(
        center_px > 1.2 && center_px < 1.8,
        "center source flux {center_px} out of expected [1.2, 1.8] Jy range"
    );
    assert!(
        offaxis_px > 0.45 && offaxis_px > std_offaxis * 1.4,
        "W-stacking off-axis source flux {offaxis_px} must strongly beat smeared standard {std_offaxis}"
    );

    let gpu_base = root.path().join("wstack-gpu");
    let gpu_outcome = match casa_imaging::execute(
        &make_req(&ms_gpu, &gpu_base, "gpu"),
        context_with(ResourcePolicy::Balanced),
    ) {
        Ok(outcome) => outcome,
        Err(ApplicationDispatchError::Unavailable(unavailable))
            if unavailable
                .unsupported()
                .contains(&Unsupported::NoMetalDevice) =>
        {
            return;
        }
        Err(error) => panic!("Metal widefield W-stacking run failed: {error:?}"),
    };
    assert_eq!(gpu_outcome.major_cycle_count, cpu_outcome.major_cycle_count);

    for suffix in [
        ".psf.tt0",
        ".psf.tt1",
        ".psf.tt2",
        ".image.tt0",
        ".image.tt1",
        ".residual.tt0",
        ".residual.tt1",
    ] {
        let cpu_vals = read_image_values(&cpu_base, suffix);
        let gpu_vals = read_image_values(&gpu_base, suffix);
        let nrms = slice_nrms(&gpu_vals, &cpu_vals);
        assert!(
            nrms < 5.0e-4,
            "CPU vs Metal widefield W-stacking mismatch on {suffix}: NRMS={nrms:.3e}"
        );
    }

    let cpu_model = read_model_column(&ms_cpu);
    let gpu_model = read_model_column(&ms_gpu);
    assert!(!cpu_model.is_empty());
    assert_complex_agreement(&cpu_model, &gpu_model);
}
