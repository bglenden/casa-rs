// SPDX-License-Identifier: LGPL-3.0-or-later
//! The session memory law of channel-band passes for oversized model cubes (#849):
//! `predict` retains only bounded model metadata when the full cube's grids exceed
//! half of free memory, and `close` executes contiguous channel-band passes within
//! `BUDGET_320`, growing admitted/retained heap by no more than `ALLOWANCE_BYTES` when
//! the model grows 10x in plane count (32 planes -> 320 planes at 640x640).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::predict_support::{bits, data, read_main};
use super::{
    ALLOWANCE_BYTES, BUDGET_320, CELL_RAD, CENTRE_RAD, CHANNEL_HZ, Closed, DirectionCoordinate,
    DirectionRef, FREQUENCY_HZ, FrequencyRef, Held, ImageCoordinates, MEASURED_RUNS,
    MeasuresProvider, NoiseSpec, PagedImage, PassSummary, PredictSpec, Projection, ProjectionType,
    Simulator, SpectralCoordinate, StokesCoordinate, StokesType, VoltagePatternSpec, alone,
    capture, charge_process_caches, configured, measured_close, resources, scan_from,
};
use ndarray::{ArrayD, IxDyn};

const PIXELS: usize = 640;
const INTEGRATIONS: usize = 20;
const BASE_PLANES: usize = 32;
const TEN_X_PLANES: usize = 320;
const ROOMY_EXTRA_BYTES: u64 = 512 << 20;

fn write_cube_model_of(path: &Path, pixels: usize, planes: usize, ms_channels: usize) {
    let mut coordinates = ImageCoordinates::new();
    coordinates.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        CENTRE_RAD,
        [-CELL_RAD, CELL_RAD],
        [(pixels / 2) as f64, (pixels / 2) as f64],
    ));
    coordinates.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    let ratio = ms_channels as f64 / planes as f64;
    let first_hz = FREQUENCY_HZ + 0.5 * (ratio - 1.0) * CHANNEL_HZ;
    coordinates.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        first_hz,
        ratio * CHANNEL_HZ,
        0.0,
        first_hz,
    ));
    let mut image = PagedImage::<f32>::create(vec![pixels, pixels, 1, planes], coordinates, path)
        .expect("create cube model");
    let centre = pixels / 2;
    let mut slice = ArrayD::<f32>::zeros(IxDyn(&[pixels, pixels, 1, 1]));
    for plane in 0..planes {
        slice.fill(0.0);
        slice[IxDyn(&[centre, centre, 0, 0])] = 1.0 + 0.05 * plane as f32;
        slice[IxDyn(&[centre + 9, centre - 4, 0, 0])] = 0.5 + 0.02 * (plane % 8) as f32;
        slice[IxDyn(&[centre - 20, centre + 18, 0, 0])] = 0.25;
        image
            .put_slice(&slice, &[0, 0, 0, plane])
            .expect("write model plane");
    }
    image.set_units("Jy/pixel").expect("units");
    image.save().expect("save cube model");
}

fn prepare_session(
    ms: &Path,
    model: &Path,
    measures: &Arc<dyn MeasuresProvider>,
    budget: u64,
    channels: usize,
) -> Simulator {
    let mut sm = configured(ms, measures, budget, channels);
    sm.observe(&scan_from(0, INTEGRATIONS)).expect("observe");
    sm.set_vp(&VoltagePatternSpec::default()).expect("setvp");
    sm.predict(&PredictSpec {
        images: vec![model.to_path_buf()],
        component_lists: Vec::new(),
        incremental: false,
    })
    .expect("predict");
    sm.set_noise(&NoiseSpec::simple(0.1)).expect("setnoise");
    sm.corrupt().expect("corrupt");
    sm
}

fn warm_case(
    label: &str,
    ms: &Path,
    model: &Path,
    measures: &Arc<dyn MeasuresProvider>,
    budget: u64,
    channels: usize,
) -> PassSummary {
    let sm = prepare_session(ms, model, measures, budget, channels);
    let (closed, pass) = capture(|| sm.close());
    closed.expect("warm close");
    let _ = std::fs::remove_dir_all(ms);
    let summary = pass.expect("warm pass summary");
    println!("{label} warm: {summary:?}");
    summary
}

fn measure_close(
    label: &str,
    ms: &Path,
    model: &Path,
    measures: &Arc<dyn MeasuresProvider>,
    budget: u64,
    channels: usize,
) -> (Held, PassSummary) {
    let mut held = Held {
        least: u64::MAX,
        most: 0,
        admitted: 0,
        left: 0,
    };
    let mut last = None;
    for run_index in 0..MEASURED_RUNS {
        let sm = prepare_session(ms, model, measures, budget, channels);
        let (Closed { heap, admitted }, pass) = measured_close(sm, ms, true);
        let summary = pass.expect("measured pass summary");
        println!(
            "{label} run {run_index}: close held {heap} bytes, admitted {admitted}; {summary:?}"
        );
        assert!(
            heap <= admitted + ALLOWANCE_BYTES,
            "{label}: close held {heap} bytes, beyond admitted {admitted} + allowance {ALLOWANCE_BYTES}"
        );
        assert!(
            admitted <= budget,
            "{label}: admitted {admitted} bytes exceeds budget {budget}"
        );
        assert!(
            heap <= budget + ALLOWANCE_BYTES,
            "{label}: close held {heap} bytes exceeds budget {budget} + allowance {ALLOWANCE_BYTES}"
        );
        held.least = held.least.min(heap);
        held.most = held.most.max(heap);
        held.admitted = held.admitted.max(admitted);
        last = Some(summary);
    }
    (held, last.expect("measured run"))
}

#[test]
fn channel_band_passes_bound_heap_as_model_planes_grow_tenfold() {
    if !alone("channel_bands::channel_band_passes_bound_heap_as_model_planes_grow_tenfold") {
        return;
    }
    let resources = resources(BUDGET_320);
    charge_process_caches(resources.host(), resources.policy()).expect("the process caches");
    let measures = casa_test_support::deterministic_measures_provider();
    let root = tempfile::tempdir().expect("temporary directory");

    let base_model: PathBuf = root.path().join("base-32p.image");
    let ten_x_model: PathBuf = root.path().join("tenx-320p.image");
    write_cube_model_of(&base_model, PIXELS, BASE_PLANES, BASE_PLANES);
    write_cube_model_of(&ten_x_model, PIXELS, TEN_X_PLANES, TEN_X_PLANES);

    // Warm once each (and verify base matches a roomy single-pass run bit-for-bit).
    let roomy_ms = root.path().join("roomy.ms");
    let roomy_sm = prepare_session(
        &roomy_ms,
        &base_model,
        &measures,
        ROOMY_EXTRA_BYTES,
        BASE_PLANES,
    );
    let (closed, roomy_pass) = capture(|| roomy_sm.close());
    closed.expect("roomy close");
    let roomy_pass = roomy_pass.expect("roomy pass summary");
    assert_eq!(
        roomy_pass.channel_bands, 1,
        "roomy pass must run in 1 band: {roomy_pass:?}"
    );

    let warm_base_ms = root.path().join("warm-base.ms");
    let warm_base_sm = prepare_session(
        &warm_base_ms,
        &base_model,
        &measures,
        BUDGET_320,
        BASE_PLANES,
    );
    let (closed, warm_base_pass) = capture(|| warm_base_sm.close());
    closed.expect("warm base close");
    let warm_base_pass = warm_base_pass.expect("warm base pass summary");
    assert!(
        warm_base_pass.channel_bands > 1,
        "base warm pass must use channel bands: {warm_base_pass:?}"
    );
    assert_eq!(
        bits(&data(&read_main(&warm_base_ms).0)),
        bits(&data(&read_main(&roomy_ms).0)),
        "channel-band base MS diverged from roomy single-pass MS"
    );
    std::fs::remove_dir_all(&roomy_ms).expect("remove roomy ms");
    std::fs::remove_dir_all(&warm_base_ms).expect("remove warm base ms");

    let warm_ten_x_ms = root.path().join("warm-tenx.ms");
    let _ = warm_case(
        "tenx",
        &warm_ten_x_ms,
        &ten_x_model,
        &measures,
        BUDGET_320,
        TEN_X_PLANES,
    );

    // Measure `MEASURED_RUNS` times each.
    let base_ms = root.path().join("base.ms");
    let (base, base_pass) = measure_close(
        "base",
        &base_ms,
        &base_model,
        &measures,
        BUDGET_320,
        BASE_PLANES,
    );
    let ten_x_ms = root.path().join("tenx.ms");
    let (ten_x, ten_x_pass) = measure_close(
        "tenx",
        &ten_x_ms,
        &ten_x_model,
        &measures,
        BUDGET_320,
        TEN_X_PLANES,
    );

    println!(
        "base (32 planes): {base:?} ({base_pass:?}); 10x (320 planes): {ten_x:?} ({ten_x_pass:?})"
    );
    assert!(
        base_pass.channel_bands > 1,
        "base must execute multiple channel bands: {base_pass:?}"
    );
    assert!(
        ten_x_pass.channel_bands > base_pass.channel_bands,
        "10x planes must execute more channel bands than base: 10x={}, base={}",
        ten_x_pass.channel_bands,
        base_pass.channel_bands
    );
    assert!(
        ten_x.least <= base.least + ALLOWANCE_BYTES,
        "10x planes heap least {} exceeded base least {} + allowance {}",
        ten_x.least,
        base.least,
        ALLOWANCE_BYTES
    );
}
