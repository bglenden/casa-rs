// SPDX-License-Identifier: LGPL-3.0-or-later
//! Counting-allocator admission laws for widefield W-stacking final model
//! prediction after an early stop (#2980).

use casa_core::{ArrayValue, Value as CasaValue};
use casa_images::PagedImage;
use casa_ms::{MeasurementSet, VisibilityDataColumn};
use casa_simulation::synthetic::{
    AnalyticComponent, AnalyticSpectrum, ObservationRequest, SkyModel, SpectralSetup, generate,
    tutorial_vla_a_antennas,
};
use ndarray::ArrayD;
use num_complex::Complex32;

use super::*;

/// Synthetic P-band widefield MS matching #2980 (23,040 rows = 45 baselines ×
/// 16 timestamps × 32 SPWs, 16 channels, 2 correlations).
fn widefield_pband_ms(root: &Path, name: &str) -> PathBuf {
    let ms_path = root.join(name);
    let mut antennas: Vec<_> = tutorial_vla_a_antennas()
        .into_iter()
        .step_by(3)
        .take(10)
        .collect();
    let origin = antennas[0].position_m;
    for ant in &mut antennas {
        for (coord, &orig) in ant.position_m.iter_mut().zip(&origin) {
            *coord = orig + (*coord - orig) * 0.16;
        }
    }
    let mut req = ObservationRequest::vla_ppdisk(root.join("unused.fits"), &ms_path, antennas);
    req.telescope_name = "VLA".to_string();
    req.duration_seconds = 1_920.0;
    req.integration_seconds = 120.0;
    let spw_count = 32_usize;
    let channels_per_spw = 16_usize;
    let total_bw_hz = 64.0e6;
    let spw_bw_hz = total_bw_hz / spw_count as f64;
    let chan_w_hz = spw_bw_hz / channels_per_spw as f64;
    req.spectral_windows = (0..spw_count)
        .map(|s| SpectralSetup {
            name: format!("pband-{s}"),
            start_frequency_hz: 290.0e6 + s as f64 * spw_bw_hz,
            channel_width_hz: chan_w_hz,
            channel_count: channels_per_spw,
        })
        .collect();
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
        name: Some("wstack-predict-admission".to_string()),
        components: vec![
            AnalyticComponent::Point {
                name: Some("center".to_string()),
                l_rad: 0.0,
                m_rad: 0.0,
                spectrum: spectrum(1.5, -0.6),
            },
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

fn wstack_request(
    ms_path: &Path,
    image_name: &Path,
    start_model: &[PathBuf],
    extra: Value,
) -> ImagingRequest {
    let mut values = json!({
        "imsize": [1024, 1024],
        "cell": ["18arcsec", "18arcsec"],
        "stokes": "I",
        "gridder": "wproject",
        "wprojplanes": 64,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0, 6],
        "weighting": "briggs",
        "robust": 0.0,
        "datacolumn": "data",
        "backend": "cpu",
        "gridprecision": "f32",
        "niter": 10,
        "savemodel": "modelcolumn",
        "stage_timing": true,
    });
    if !start_model.is_empty() {
        values["startmodel"] = json!(start_model);
    }
    values
        .as_object_mut()
        .expect("wstack controls")
        .extend(extra.as_object().expect("overrides").clone());
    request(ms_path, image_name, 1024, values)
}

fn seed_two_term_start_model(ms_path: &Path, base: &Path) -> Vec<PathBuf> {
    let seed_req = wstack_request(
        ms_path,
        base,
        &[],
        json!({ "niter": 0, "savemodel": "none", "stage_timing": false }),
    );
    casa_imaging::execute(
        &seed_req,
        RunContext {
            host: HOST,
            ..imaging::context(ResourcePolicy::Explicit {
                workers: 3,
                memory: AMPLE,
            })
        },
    )
    .expect("seed model template");
    let tt0 = PathBuf::from(format!("{}.model.tt0", base.display()));
    let tt1 = PathBuf::from(format!("{}.model.tt1", base.display()));
    for (path, pixels) in [
        (&tt0, &[(512, 512, 1.5_f32), (652, 612, 0.8_f32)][..]),
        (&tt1, &[(512, 512, -0.5_f32), (652, 612, -0.3_f32)][..]),
    ] {
        let mut img = PagedImage::<f32>::open(path).expect("open start model term");
        for &(x, y, val) in pixels {
            let v = ArrayD::from_elem(ndarray::IxDyn(&[1; 4]), val);
            img.put_slice(&v, &[x, y, 0, 0]).expect("write model pixel");
        }
        img.save().expect("save start model term");
    }
    vec![tt0, tt1]
}

fn read_model_column(ms_path: &Path) -> Vec<Complex32> {
    let ms = MeasurementSet::open(ms_path).expect("open ms");
    let row_count = ms.main_table().row_count();
    let col = ms
        .data_column(VisibilityDataColumn::ModelData)
        .expect("MODEL_DATA column");
    let mut out = Vec::new();
    for row in 0..row_count {
        let ArrayValue::Complex32(arr) = col.get(row).expect("MODEL_DATA row") else {
            panic!("MODEL_DATA must be Complex32");
        };
        out.extend(arr.iter().copied());
    }
    out
}

fn seed_model_sentinel(ms_path: &Path, sentinel: Complex32) {
    let mut ms = MeasurementSet::open(ms_path).expect("open ms");
    let row_count = ms.main_table().row_count();
    let shape = {
        let col = ms
            .data_column(VisibilityDataColumn::ModelData)
            .expect("MODEL_DATA column");
        let ArrayValue::Complex32(arr) = col.get(0).expect("MODEL_DATA row 0") else {
            panic!("MODEL_DATA must be Complex32");
        };
        arr.shape().to_vec()
    };
    let val = CasaValue::Array(ArrayValue::Complex32(ArrayD::from_elem(
        ndarray::IxDyn(&shape),
        sentinel,
    )));
    let main = ms.main_table_mut();
    let mut cells = main.row_accessor_mut();
    for row in 0..row_count {
        cells
            .set_cell(row, "MODEL_DATA", val.clone())
            .expect("seed sentinel MODEL_DATA");
    }
    ms.save().expect("save sentinel MS");
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("mkdir dst");
    for entry in std::fs::read_dir(src).expect("read src") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir(&path, &target);
        } else {
            std::fs::copy(&path, &target).expect("copy file");
        }
    }
}

/// #2980: After an early `nsigma` stop retains a W-stacking sample store from
/// major cycle 1, mandatory fresh parent prediction drops the retained store
/// before admission and accounts for the fresh chunk store, `pending_blocks`
/// (with `NativeBlock` vector headers), output buffer, and write-back
/// provenance `VecDeque` (including partition transitions and ring capacity).
/// Also checks tuned store reuse and tight-budget forced streaming parity.
#[test]
fn wstack_early_stop_prediction_stays_within_admission() {
    if !alone("wstack::wstack_early_stop_prediction_stays_within_admission") {
        return;
    }
    let root = tempfile::tempdir().expect("test root");
    let ms_fresh = widefield_pband_ms(root.path(), "wstack-fresh.ms");
    let start_model = seed_two_term_start_model(&ms_fresh, &root.path().join("seed"));
    warm(&ms_fresh, root.path());
    let ms_tuned = root.path().join("wstack-tuned.ms");
    copy_dir(&ms_fresh, &ms_tuned);

    let mut breaches = Vec::new();
    // 1. Ample-budget early nsigma stop (exact #2980 repro shape).
    let fresh_req = wstack_request(
        &ms_fresh,
        &root.path().join("out-fresh"),
        &start_model,
        json!({ "nsigma": 1_000_000.0 }),
    );
    let fresh = check(
        &mut breaches,
        "wstack fresh early-stop",
        &fresh_req,
        3,
        AMPLE,
    );
    let fresh_outcome = fresh.outcome.as_ref().expect("fresh early-stop outcome");
    assert_eq!(fresh_outcome.major_cycle_count, 1);
    assert_eq!(fresh_outcome.total_minor_iterations, 0);
    assert!(fresh_outcome.stop.is_some());
    let fresh_phase = fresh
        .phases
        .iter()
        .find(|p| p.name == "model prediction")
        .expect("model prediction phase recorded");
    eprintln!(
        "wstack fresh model prediction: peak={} reserved={}",
        fresh_phase.peak, fresh_phase.reserved
    );
    assert!(
        fresh_phase.peak <= fresh_phase.reserved as i64,
        "fresh model prediction peak {} exceeded phase reservation {}",
        fresh_phase.peak,
        fresh_phase.reserved
    );
    let ref_model = read_model_column(&ms_fresh);
    assert!(
        ref_model.iter().any(|c| c.norm_sqr() > 1.0e-6),
        "fresh early-stop must write non-zero MODEL_DATA"
    );
    drop(fresh);

    let ms_tight = root.path().join("wstack-tight.ms");
    copy_dir(&ms_fresh, &ms_tight);

    // 2. Tuned reuse control (early threshold stop without nsigma).
    let tuned_req = wstack_request(
        &ms_tuned,
        &root.path().join("out-tuned"),
        &start_model,
        json!({ "threshold": "1000Jy", "nmajor": 2 }),
    );
    let tuned = check(
        &mut breaches,
        "wstack tuned early-stop",
        &tuned_req,
        3,
        AMPLE,
    );
    let tuned_outcome = tuned.outcome.as_ref().expect("tuned early-stop outcome");
    assert_eq!(tuned_outcome.total_minor_iterations, 0);
    let tuned_model = read_model_column(&ms_tuned);
    assert_eq!(
        tuned_model, ref_model,
        "tuned reuse and fresh parent prediction must match bitwise on continuum MS"
    );
    drop(tuned);

    // 3. Tight explicit grant forcing bounded streaming chunks on fresh prediction.
    //    Step up from the refusal floor until the run succeeds, verifying peak
    //    live allocation stays inside the explicit ceiling at every attempt.
    let sentinel = Complex32::new(-1234.5, 678.25);
    seed_model_sentinel(&ms_tight, sentinel);
    let mut budget = 64_u64 << 20;
    let mut refused_once = false;
    let mut tight_succeeded = false;
    for attempt in 0..24 {
        let req = wstack_request(
            &ms_tight,
            &root.path().join(format!("out-tight-{attempt}")),
            &start_model,
            json!({ "nsigma": 1_000_000.0 }),
        );
        let measured = measure(&req, 3, budget);
        breaches.extend(admission_breach(
            &format!("wstack tight attempt {attempt} budget={budget}"),
            &measured,
        ));
        match measured.outcome {
            Ok(outcome) => {
                assert_eq!(outcome.major_cycle_count, 1);
                assert_eq!(outcome.total_minor_iterations, 0);
                tight_succeeded = true;
                break;
            }
            Err(ApplicationDispatchError::Admission(Admission {
                phase,
                required,
                available,
                ..
            })) => {
                refused_once = true;
                assert!(
                    read_model_column(&ms_tight).iter().all(|&c| c == sentinel),
                    "admission refusal in {phase} must preserve MODEL_DATA sentinels"
                );
                let gap = required.saturating_sub(available);
                budget = budget.saturating_add(gap).saturating_add(1 << 20);
            }
            Err(other) => panic!("unexpected tight-budget failure: {other:?}"),
        }
    }
    assert!(refused_once, "expected initial tight grant to refuse");
    assert!(tight_succeeded, "tight-budget run did not converge");
    assert_eq!(
        read_model_column(&ms_tight),
        ref_model,
        "tight-budget streaming fresh prediction must match ample MODEL_DATA bitwise"
    );
    assert!(breaches.is_empty(), "{breaches:#?}");
}
