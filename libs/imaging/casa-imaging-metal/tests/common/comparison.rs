// SPDX-License-Identifier: LGPL-3.0-or-later
//! CPU comparisons for prediction and residual gridding on a shared sample block.

use super::{assert_close, assert_same_grids};
use casa_imaging_metal::MetalBackend;
use casa_imaging_operator::{
    CpuBackend, GridBackend, MeasurementOperator, ModeSet, PlaneRange, PreparedModelGrids,
    SampleBuffer, Tile, Work,
};
use num_complex::Complex32;

pub fn predict(
    operator: &MeasurementOperator,
    metal: &mut MetalBackend<'_>,
    buffer: &SampleBuffer,
    prepared: &PreparedModelGrids,
    label: &str,
) {
    let mut cpu = vec![Complex32::default(); buffer.block().values.len()];
    let mut device = vec![Complex32::default(); buffer.block().values.len()];
    CpuBackend::new()
        .apply(
            &buffer.block(),
            operator.cf(),
            Work::Predict {
                model: prepared,
                out: &mut cpu,
            },
        )
        .expect("cpu predict");
    metal
        .apply(
            &buffer.block(),
            operator.cf(),
            Work::Predict {
                model: prepared,
                out: &mut device,
            },
        )
        .expect("metal predict");
    assert_close(&device, &cpu, label);
    assert!(cpu.iter().any(|v| v.norm_sqr() > 0.0), "{label}");
}

pub fn residual(
    operator: &MeasurementOperator,
    metal: &mut MetalBackend<'_>,
    buffer: &SampleBuffer,
    prepared: &PreparedModelGrids,
    tile: Tile,
    label: &str,
) {
    let planes = PlaneRange::new(0, operator.basis().planes());
    let tile = Some(tile).filter(|tile| *tile != Tile::full(operator.geometry().grid_shape()));
    for keep_samples in [false, true] {
        let label = format!("{label} samples {keep_samples}");
        let mut cpu_acc = operator.accumulator(planes, tile, ModeSet::DATA);
        let mut device_acc =
            MetalBackend::accumulator(operator.accumulator_layout(planes, tile, ModeSet::DATA))
                .expect("device");
        let mut cpu = vec![Complex32::default(); buffer.block().values.len()];
        let mut device = vec![Complex32::default(); buffer.block().values.len()];
        CpuBackend::new()
            .apply(
                &buffer.block(),
                operator.cf(),
                Work::ResidualGrid {
                    model: prepared,
                    acc: &mut cpu_acc,
                    residual_out: keep_samples.then_some(cpu.as_mut_slice()),
                },
            )
            .expect("cpu residual");
        metal
            .apply(
                &buffer.block(),
                operator.cf(),
                Work::ResidualGrid {
                    model: prepared,
                    acc: &mut device_acc,
                    residual_out: keep_samples.then_some(device.as_mut_slice()),
                },
            )
            .expect("metal residual");
        assert_same_grids(&device_acc, &cpu_acc, &label);
        if keep_samples {
            assert_close(&device, &cpu, &label);
        }
    }
}
