// SPDX-License-Identifier: LGPL-3.0-or-later
//! Counting-law test for fused 2-plane Metal linear-cube residual passes.

use casa_imaging_operator::{
    GridPrecision, ModeSet, PlaneRange, SpectralAxis, SpectralKernel, SpectralResampler,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BoundedSource, CHUNK_PLACEMENTS, Residency, WaveDemand, WorkerTeam,
    source_block_bytes,
};

use super::fixture::{Rows, Run, operator_of, planes, sparse_model, try_run_on, window_of_for};
use super::{alone, held_in_a_clean_window};

/// Fused 2-plane Metal linear-cube residual bypasses `BlockPrediction`,
/// `NativeSource`, and `DeviceNativeCells`, charging its `LinearCubePair`
/// sidecar for a strict net memory reduction vs `NativeResidual` while keeping
/// peak heap + device allocations within `WaveDemand::bytes + source_block_bytes`.
#[test]
fn a_fused_linear_cube_metal_pass_bypasses_block_prediction_and_fits_admission() {
    if !alone(
        "metal_fused::a_fused_linear_cube_metal_pass_bypasses_block_prediction_and_fits_admission",
    ) {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let step_hz = 1.0e5;
    let fused = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 1.5e5, 4.0 * step_hz, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    let fallback = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 1.5e5, 1.5 * step_hz, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    let operator = operator_of(32, GridPrecision::F32, fused.basis());
    let model = sparse_model(32, 2, 113);
    let prepare =
        |_: usize, p: PlaneRange| Ok(window_of_for(&operator, &model, p, BackendChoice::Metal));
    let mut rows = Rows::at(
        120,
        115,
        operator.geometry(),
        (0..12).map(|c| 1.0e9 + c as f64 * step_hz).collect(),
    );
    let block = rows.maximum_block();
    let workers = 2;
    let fused_domains = [planes(&operator, &fused, workers)];
    let fallback_domains = [planes(&operator, &fallback, workers)];
    let demand_for = |domains| WaveDemand {
        domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: step_hz,
        workers,
        backend: BackendChoice::Metal,
        device: Some(&casa_imaging_metal::MetalDriver),
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let (fused_demand, fallback_demand) =
        (demand_for(&fused_domains), demand_for(&fallback_domains));
    assert!(
        fused_demand.bytes(2) < fallback_demand.bytes(2),
        "fused linear cube ({}) must cost strictly less than NativeResidual ({})",
        fused_demand.bytes(2),
        fallback_demand.bytes(2)
    );
    let admitted = fused_demand.bytes(2) + source_block_bytes(block);
    let team = WorkerTeam::new(workers).expect("team");
    let run = Run {
        residency: Residency::All,
        workers,
        model: Some(&prepare),
        modes: ModeSet::DATA,
        native_spacing_hz: step_hz,
        backend: BackendChoice::Metal,
        ..Run::initial()
    };
    let _ = try_run_on(&fused_domains, &mut rows, &run, &team).expect("warm pass");
    std::thread::sleep(std::time::Duration::from_millis(50));
    let (heap, device) = held_in_a_clean_window("Metal fused linear cube", || {
        let before_dev = casa_imaging_metal::device_bytes();
        let (images, summary) = try_run_on(&fused_domains, &mut rows, &run, &team).expect("pass");
        assert!(summary.samples > 0 && !images.is_empty());
        casa_imaging_metal::device_bytes().saturating_sub(before_dev)
    });
    assert!(
        heap + device <= admitted,
        "Metal fused linear cube held {} (heap={heap}, device={device}) > {admitted} admitted",
        heap + device
    );
    assert!(
        rows.restricted.last().copied().unwrap_or(false),
        "eligible fused linear cube pass must restrict wave reads"
    );
}
