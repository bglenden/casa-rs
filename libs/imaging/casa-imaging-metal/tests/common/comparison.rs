// SPDX-License-Identifier: LGPL-3.0-or-later
//! CPU comparisons for prediction and residual gridding on a shared sample block.

use super::{assert_close, assert_same_grids};
use casa_imaging_metal::MetalBackend;
use casa_imaging_operator::{
    CpuBackend, GridBackend, MeasurementOperator, Mode, ModeSet, PlaneRange, PreparedModelGrids,
    SampleBuffer, Tile, Work,
};
use num_complex::{Complex32, Complex64};

/// Grid `buffer` in every mode of `modes` with both backends into
/// accumulators over `tile` and compare them.
pub fn grid_both(
    operator: &MeasurementOperator,
    metal: &mut MetalBackend<'_>,
    buffer: &SampleBuffer,
    tile: Tile,
    modes: ModeSet,
    label: &str,
) {
    let planes = PlaneRange::new(0, operator.basis().planes());
    let tile = Some(tile).filter(|tile| *tile != Tile::full(operator.geometry().grid_shape()));
    let mut cpu = operator.accumulator(planes, tile, modes);
    let mut device = MetalBackend::accumulator(operator.accumulator_layout(planes, tile, modes))
        .expect("device");
    for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
        if !modes.contains(mode) {
            continue;
        }
        CpuBackend::new()
            .apply(
                &buffer.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut cpu,
                },
            )
            .expect("cpu grid");
        metal
            .apply(
                &buffer.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut device,
                },
            )
            .expect("metal grid");
    }
    assert_same_grids(&device, &cpu, label);
}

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

/// Relative L2 and maximum error over the reference peak for a nonempty grid.
pub fn grid_error_vs_f64(actual: &[Complex32], reference: &[Complex64]) -> (f64, f64) {
    assert_eq!(actual.len(), reference.len());
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    for (a, r) in actual.iter().zip(reference) {
        let diff = (Complex64::new(f64::from(a.re), f64::from(a.im)) - r).norm();
        err_sq += diff * diff;
        ref_sq += r.norm_sqr();
        max_err = max_err.max(diff);
        peak = peak.max(r.norm());
    }
    assert!(peak > 0.0 && ref_sq > 0.0, "empty reference grid");
    ((err_sq / ref_sq).sqrt(), max_err / peak)
}
