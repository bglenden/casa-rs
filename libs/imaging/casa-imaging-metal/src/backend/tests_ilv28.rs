// SPDX-License-Identifier: LGPL-3.0-or-later
//! Focused GPU parity tests for M13 `ilv28` (4-pol, 2+3-term MT-MFS) and
//! `sym8` (8-fold symmetric wide W-plane dense CF) paths.

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, GridBackend, GridGeometry, GridPadding, GridPrecision, GridScalar,
    ImageExtent, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane, ModelPrescale,
    PaddingFactor, Placement, PlaneRange, PolarizationRouting, RowContext, SampleBuffer,
    Spheroidal, WPlaneCount, WPlanes, Work,
};
use ndarray::Array2;
use num_complex::Complex32;

use super::fixed::MetalGrid;
use super::{MetalBackend, device_cells};

fn iquv_mtmfs_operator() -> MeasurementOperator {
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1e-5, 1e-5],
            reference_pixel: [32, 32],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let routing = PolarizationRouting::compile(
        &[
            Correlation::RR,
            Correlation::RL,
            Correlation::LR,
            Correlation::LL,
        ],
        &[
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesQ,
            PolarizationCoordinate::StokesU,
            PolarizationCoordinate::StokesV,
        ],
    )
    .unwrap();
    let cf = Spheroidal::new(&geometry, &routing);
    MeasurementOperator::new(
        geometry,
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    )
}

fn sample_batch(count: usize, seed: u64, scale: f32) -> SampleBuffer {
    let mut state = seed;
    let mut next_f32 = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (((state >> 40) as f32) / ((1u32 << 24) as f32)) * 2.0 - 1.0
    };
    let mut buf = SampleBuffer::new(4);
    for _ in 0..count {
        let u = f64::from(next_f32() * 1.2e4);
        let v = f64::from(next_f32() * 1.2e4);
        let spectral = next_f32() * 0.25;
        let values = [0; 4].map(|_| Complex32::new(next_f32() * scale, next_f32() * scale));
        let weights = [0; 4].map(|_| (next_f32().abs() + 0.1) * scale.min(4.0));
        buf.push(
            Placement {
                u,
                v,
                w: 0.0,
                phase: 0.0,
                plane: 0,
                spectral,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
                prediction_w_positive: false,
            },
            &values,
            &weights,
        );
    }
    buf
}

fn assert_close(label: &str, actual: &[Complex32], expected: &[Complex32]) {
    assert_eq!(actual.len(), expected.len(), "{label}: len");
    let mut max_err = 0.0_f64;
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut peak_ref = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        let dr = f64::from(a.re) - f64::from(e.re);
        let di = f64::from(a.im) - f64::from(e.im);
        max_err = max_err.max((dr * dr + di * di).sqrt());
        err_sq += dr * dr + di * di;
        let mag2 = f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        ref_sq += mag2;
        peak_ref = peak_ref.max(mag2.sqrt());
    }
    let nrms = if ref_sq > 0.0 {
        (err_sq / ref_sq).sqrt()
    } else {
        err_sq.sqrt()
    };
    assert!(
        max_err / peak_ref.max(1.0) <= 1.0e-4 && nrms <= 1.0e-5,
        "{label}: rel_peak={} nrms={nrms}",
        max_err / peak_ref.max(1.0)
    );
}

#[test]
fn ilv28_matches_cpu_across_data_psf_rescale_residual_and_twosum_exit() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    let b1 = sample_batch(1_200, 11, 1.0);
    let b2 = sample_batch(1_200, 22, 512.0); // forces ilv28 exponent bump & rescale
    let b3 = sample_batch(1_200, 33, 2.0);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    for b in [&b1, &b2] {
        let blk = b.block();
        cpu.apply(
            &blk,
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
        cpu.apply(
            &blk,
            op.cf(),
            Work::Grid {
                mode: Mode::Psf,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
    }

    let mut metal = MetalBackend::new(op.cf(), false).unwrap();
    let mut metal_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    metal
        .apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut metal_acc, None)
        .unwrap();
    {
        let (_, storage, _) = metal_acc.backend_parts();
        let grid = device_cells(storage)
            .owner()
            .downcast_ref::<std::sync::Arc<MetalGrid>>()
            .unwrap();
        assert!(grid.lock_meta().ilv28, "MC1 must enter ilv28 layout");
    }
    metal
        .apply_data_and_psf_parts(&[b2.block()], op.cf(), &mut metal_acc, None)
        .unwrap();
    metal.complete().unwrap();
    assert_close(
        "ilv28 data+psf+rescale",
        GridScalar::cells(metal_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );

    // Reuse the same ilv28 accumulator for a Residual pass (MC2+).
    let model_img = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: (0..8)
                .map(|k| {
                    Array2::from_shape_fn((64, 64), |(y, x)| {
                        if (x == 32 && y == 32) || (x == 25 && y == 40) {
                            (k + 1) as f32 * 0.25
                        } else {
                            0.0
                        }
                    })
                })
                .collect(),
        }],
    };
    let model = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
    // Reset only cells via a fresh accumulator initialized with a model.
    let mut cpu_res = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut metal_res = MetalBackend::accumulator(layout.clone()).unwrap();
    let b1_blk = b1.block();
    cpu.apply(
        &b1_blk,
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut cpu_res,
        },
    )
    .unwrap();
    cpu.apply(
        &b1_blk,
        op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut cpu_res,
        },
    )
    .unwrap();
    metal
        .apply_data_and_psf_parts(&[b1_blk], op.cf(), &mut metal_res, None)
        .unwrap();
    let b3_blk = b3.block();
    cpu.apply(
        &b3_blk,
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_res,
            residual_out: None,
        },
    )
    .unwrap();
    metal
        .apply_parts(
            &[b3_blk],
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut metal_res,
                residual_out: None,
            },
        )
        .unwrap();
    metal.complete().unwrap();
    assert_close(
        "ilv28 residual reuse",
        GridScalar::cells(metal_res.storage()),
        GridScalar::cells(cpu_res.storage()),
    );

    // Exercise CPU fallback publish (`publish_cpu_if_needed`) via deferred backend.
    let mut deferred = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_deferred_grid_completion();
    let mut def_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    deferred
        .apply_data_and_psf_parts(&[b1_blk], op.cf(), &mut def_acc, None)
        .unwrap();
    let mut ref_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply(
        &b1_blk,
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut ref_acc,
        },
    )
    .unwrap();
    cpu.apply(
        &b1_blk,
        op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut ref_acc,
        },
    )
    .unwrap();
    assert_close(
        "ilv28 deferred cpu publish",
        GridScalar::cells(def_acc.storage()),
        GridScalar::cells(ref_acc.storage()),
    );
    drop(deferred);

    // Trigger `exit_ilv28_to_twosum` with an extreme value exceeding `EXP_MAX = 120`.
    let mut extreme = SampleBuffer::new(4);
    extreme.push(
        Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: CfKey::new(0, 0),
            gradient: [0.0; 2],
            prediction_w_positive: false,
        },
        &[Complex32::new(1.0e38, 0.0); 4],
        &[1.0; 4],
    );
    metal
        .apply_parts(
            &[extreme.block()],
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut metal_res,
            },
        )
        .unwrap();
    metal.complete().unwrap();
    let (_, storage, _) = metal_res.backend_parts();
    let grid = device_cells(storage)
        .owner()
        .downcast_ref::<std::sync::Arc<MetalGrid>>()
        .unwrap();
    assert!(!grid.lock_meta().ilv28, "fallback must exit ilv28");
    let cells: &[Complex32] = GridScalar::cells(metal_res.storage());
    assert!(cells.iter().all(|c| c.re.is_finite() && c.im.is_finite()));
}

#[test]
fn wplanes_sym8_gpu_lookup_matches_cpu() {
    if !crate::available() {
        return;
    }
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [384, 384],
            increment_rad: [-1.5e-3, 1.5e-3],
            reference_pixel: [192, 192],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let routing = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .unwrap();
    let cf = WPlanes::new(&geometry, &routing, WPlaneCount::Fixed(8)).unwrap();
    let max_w = 0.25 / 1.5e-3;
    let op = MeasurementOperator::new(
        geometry,
        Basis::Constant,
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let ctx = RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0, 0],
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window: 0,
    };
    let mut buf = SampleBuffer::new(2);
    for i in 0..200_usize {
        let w = ((i as f64 / 199.0) * 2.0 - 1.0) * max_w * 0.9;
        let key = op.cf().key(&ctx, 1.0e9, w);
        let u = ((i * 73) % 100) as f64 * 0.4 - 20.0;
        let v = ((i * 41) % 100) as f64 * 0.4 - 20.0;
        buf.push(
            Placement {
                u,
                v,
                w,
                phase: 0.0,
                plane: 0,
                spectral: 0.0,
                cf: key,
                gradient: [0.0; 2],
                prediction_w_positive: w > 0.0,
            },
            &[Complex32::new(1.2, -0.7), Complex32::new(0.8, 0.5)],
            &[1.0, 1.0],
        );
    }
    let blk = buf.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    cpu.apply(
        &blk,
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut cpu_acc,
        },
    )
    .unwrap();
    let mut metal = MetalBackend::new(op.cf(), false).unwrap();
    let mut metal_acc = MetalBackend::accumulator(layout).unwrap();
    metal
        .apply_parts(
            &[blk],
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut metal_acc,
            },
        )
        .unwrap();
    metal.complete().unwrap();
    let tables = metal.kernels.read_state().tables.clone();
    let sym8_count = tables.iter().filter(|t| t.dense == 2).count();
    assert!(
        sym8_count > 0,
        "expected at least one W-plane with support >= 45 packed as sym8"
    );
    assert_close(
        "wplanes sym8",
        GridScalar::cells(metal_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
}
