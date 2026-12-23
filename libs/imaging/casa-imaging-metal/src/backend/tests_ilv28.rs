// SPDX-License-Identifier: LGPL-3.0-or-later
//! Focused GPU parity tests for M13 `ilv28` (4-pol, 2+3-term MT-MFS) path.

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, GridBackend, GridGeometry, GridPadding, GridPrecision, GridScalar,
    ImageExtent, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane, ModelPrescale,
    PaddingFactor, Placement, PlaneRange, PolarizationRouting, SampleBuffer, Spheroidal, Work,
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

    let mut metal = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(super::MetalTuning {
            enable_svd_spheroidal: false,
            ..super::MetalTuning::default()
        });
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
        .with_tuning(super::MetalTuning {
            enable_svd_spheroidal: false,
            ..super::MetalTuning::default()
        })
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
fn enable_ilv28_false_stays_planar_and_matches_ilv28_and_cpu() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    let batch = sample_batch(800, 77, 1.5);
    let blk = batch.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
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

    let mut planar = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(super::MetalTuning {
            enable_ilv28: false,
            enable_svd_spheroidal: false,
            ..super::MetalTuning::default()
        });
    let mut planar_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    planar
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut planar_acc, None)
        .unwrap();
    planar.complete().unwrap();
    {
        let (_, storage, _) = planar_acc.backend_parts();
        let grid = device_cells(storage)
            .owner()
            .downcast_ref::<std::sync::Arc<MetalGrid>>()
            .unwrap();
        assert!(
            !grid.lock_meta().ilv28,
            "enable_ilv28=false must not enter ilv28"
        );
    }
    assert_close(
        "ilv28=false vs cpu",
        GridScalar::cells(planar_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );

    let mut ilv = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(super::MetalTuning {
            enable_svd_spheroidal: false,
            ..super::MetalTuning::default()
        });
    let mut ilv_acc = MetalBackend::accumulator(layout).unwrap();
    ilv.apply_data_and_psf_parts(&[blk], op.cf(), &mut ilv_acc, None)
        .unwrap();
    ilv.complete().unwrap();
    assert_close(
        "ilv28=false vs ilv28=true",
        GridScalar::cells(planar_acc.storage()),
        GridScalar::cells(ilv_acc.storage()),
    );
}

#[test]
fn svd_decline_with_mixed_extreme_and_ordinary_block_transitions_to_twosum() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    let (_, svd_ratio) = super::svd_grid::build_svd_tables_and_ratio();
    assert!(
        svd_ratio > 1.5,
        "expected svd_ratio > 1.5 so 0.75 * 2^-89 straddles EXP_MIN, got {svd_ratio}"
    );
    let mut hold = casa_imaging_operator::CellHold::new();
    let max_1d_tap = match op.cf().taps(CfKey::default(), &mut hold) {
        casa_imaging_operator::TapLayout::SeparableReal { rows, .. } => {
            rows.iter().fold(0.0_f32, |m, &v| m.max(v.abs()))
        }
        casa_imaging_operator::TapLayout::Dense { .. } => unreachable!("Spheroidal is separable"),
    };
    let tap_abs = max_1d_tap * max_1d_tap;
    let extreme_bound = 0.75_f32 * 2.0_f32.powi(-89);
    assert!(
        super::fixed::exp_for_bound(extreme_bound).is_none(),
        "unity bound must fall below EXP_MIN"
    );
    assert!(
        super::fixed::exp_for_bound(extreme_bound * svd_ratio).is_some(),
        "svd-inflated bound must pass initial fixed-point check"
    );

    let extreme_val = extreme_bound / tap_abs;
    let mut buf = SampleBuffer::new(4);
    for i in 0..8 {
        let u = (i as f64 - 3.5) * 800.0;
        let v = (i as f64 - 3.5) * -600.0;
        buf.push(
            Placement {
                u,
                v,
                w: 0.0,
                phase: 0.0,
                plane: 0,
                spectral: 0.0,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
                prediction_w_positive: false,
            },
            &[
                Complex32::new(extreme_val, 0.0),
                Complex32::new(1.5, -0.75),
                Complex32::new(-0.5, 2.0),
                Complex32::new(0.8, 0.4),
            ],
            &[1.0; 4],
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

    // Force SVD allocation decline with `svd_budget = Some(0)` while `svd_min_cells = 0`
    // makes `svd_target` active on the initial check.
    let mut metal = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(super::MetalTuning {
            svd_min_cells: 0,
            ..super::MetalTuning::default()
        })
        .with_svd_budget(Some(0));
    let mut metal_acc = MetalBackend::accumulator(layout).unwrap();
    metal
        .apply(
            &blk,
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut metal_acc,
            },
        )
        .unwrap();
    metal.complete().unwrap();

    {
        let (_, storage, _) = metal_acc.backend_parts();
        let grid = device_cells(storage)
            .owner()
            .downcast_ref::<std::sync::Arc<MetalGrid>>()
            .unwrap();
        let meta = grid.lock_meta();
        assert!(meta.svd.is_none(), "svd_budget=0 must decline svd22");
        assert!(
            meta.blocks
                .iter()
                .all(|b| b.mode == super::fixed::BlockMode::TwoSum),
            "SVD decline with unity exp_for_bound==None must transition touched blocks to TwoSum, got {:?}",
            meta.blocks.iter().map(|b| b.mode).collect::<Vec<_>>()
        );
    }

    let metal_cells = GridScalar::cells(metal_acc.storage());
    let cpu_cells = GridScalar::cells(cpu_acc.storage());
    let nonzero_count = metal_cells
        .iter()
        .filter(|c| c.re != 0.0 || c.im != 0.0)
        .count();
    assert!(
        nonzero_count > 0,
        "ordinary blocks must not be silently dropped to all-zero fixed dispatch"
    );
    assert_close("svd decline -> TwoSum vs CPU", metal_cells, cpu_cells);
}

#[test]
fn svd_hi_overflow_poisons_grid_and_fails_complete_and_deferred_read() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    let batch = sample_batch(400, 91, 1.0);
    let blk = batch.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    // Path A: `complete()` checks hi_hash overflow, returns Err, poisons grid,
    // does NOT advance published_gen, and rejects subsequent apply calls.
    let mut metal = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_deferred_grid_completion()
        .with_tuning(super::MetalTuning {
            svd_min_cells: 0,
            ..super::MetalTuning::default()
        });
    let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
    metal
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut acc, None)
        .unwrap();
    // Wait for GPU slots to finish so mutating `hash_meta` has no GPU race,
    // without publishing the grid yet.
    for slot in 0..super::RING {
        metal.wait(slot).unwrap();
    }
    let grid = {
        let (_, storage, _) = acc.backend_parts();
        std::sync::Arc::clone(
            device_cells(storage)
                .owner()
                .downcast_ref::<std::sync::Arc<MetalGrid>>()
                .unwrap(),
        )
    };
    {
        let meta = grid.lock_meta();
        let svd = meta.svd.as_ref().expect("svd22 must be active");
        match &svd.buffers.hi {
            super::svd_hi::SvdHiBuffers::Sparse {
                meta: hash_meta, ..
            } => {
                // SAFETY: all GPU slots referencing `hash_meta` completed above.
                unsafe {
                    let s = std::slice::from_raw_parts_mut(
                        hash_meta.contents().cast::<u32>().as_ptr(),
                        4,
                    );
                    s[1] = 1;
                }
            }
            super::svd_hi::SvdHiBuffers::Dense { .. } => {
                panic!("expected sparse hi_hash initially");
            }
        }
    }
    let err = metal
        .complete()
        .expect_err("hi_hash overflow must fail complete()");
    assert!(
        matches!(err, casa_imaging_operator::OperatorError::Device(_)),
        "expected Device error, got {err:?}"
    );
    {
        let meta = grid.lock_meta();
        assert!(meta.poisoned.is_some(), "failed grid must be poisoned");
        assert!(
            meta.published_gen < meta.write_gen,
            "failed generation must not advance published_gen"
        );
    }
    let follow_up = metal.apply_data_and_psf_parts(&[blk], op.cf(), &mut acc, None);
    assert!(
        follow_up.is_err(),
        "subsequent dispatch on poisoned grid must fail"
    );

    // Path B: direct deferred `cells()` read without calling `complete()` must
    // panic rather than swallowing the overflow error and publishing corrupted cells.
    let mut metal_b = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_deferred_grid_completion()
        .with_tuning(super::MetalTuning {
            svd_min_cells: 0,
            ..super::MetalTuning::default()
        });
    let mut acc_b = MetalBackend::accumulator(layout).unwrap();
    metal_b
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut acc_b, None)
        .unwrap();
    for slot in 0..super::RING {
        metal_b.wait(slot).unwrap();
    }
    let grid_b = {
        let (_, storage, _) = acc_b.backend_parts();
        std::sync::Arc::clone(
            device_cells(storage)
                .owner()
                .downcast_ref::<std::sync::Arc<MetalGrid>>()
                .unwrap(),
        )
    };
    {
        let meta = grid_b.lock_meta();
        let svd = meta.svd.as_ref().expect("svd22 must be active");
        if let super::svd_hi::SvdHiBuffers::Sparse {
            meta: hash_meta, ..
        } = &svd.buffers.hi
        {
            // SAFETY: all GPU slots referencing `hash_meta` completed above.
            unsafe {
                let s =
                    std::slice::from_raw_parts_mut(hash_meta.contents().cast::<u32>().as_ptr(), 4);
                s[1] = 1;
            }
        }
    }
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = <f32 as GridScalar>::cells(acc_b.storage());
    }));
    assert!(
        panicked.is_err(),
        "deferred cells() read must panic on hi_hash overflow instead of publishing corrupted grid"
    );
    assert!(grid_b.lock_meta().poisoned.is_some());
    drop(acc_b);
    let _ = metal_b.complete();
}

#[test]
fn fixed_overflow_flag_poisons_deferred_read() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    let batch = sample_batch(400, 97, 1.0);
    let blk = batch.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut metal = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_deferred_grid_completion()
        .with_tuning(super::MetalTuning {
            enable_svd_spheroidal: false,
            ..super::MetalTuning::default()
        });
    let mut acc = MetalBackend::accumulator(layout).unwrap();
    metal
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut acc, None)
        .unwrap();
    for slot in 0..super::RING {
        metal.wait(slot).unwrap();
    }
    let grid = {
        let (_, storage, _) = acc.backend_parts();
        std::sync::Arc::clone(
            device_cells(storage)
                .owner()
                .downcast_ref::<std::sync::Arc<MetalGrid>>()
                .unwrap(),
        )
    };
    // SAFETY: all GPU commands referencing `overflow_flag` completed above.
    unsafe {
        *metal.overflow_flag.contents().cast::<u32>().as_ptr() = 1;
    }
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = <f32 as GridScalar>::cells(acc.storage());
    }));
    // Reset before drop/complete.
    // SAFETY: no GPU work in flight.
    unsafe {
        *metal.overflow_flag.contents().cast::<u32>().as_ptr() = 0;
    }
    assert!(
        panicked.is_err(),
        "deferred cells() read must panic when overflow_flag is set"
    );
    assert!(grid.lock_meta().poisoned.is_some());
    drop(acc);
    let _ = metal.complete();
}

#[test]
fn svd22_sparse_hi_is_bit_exact_deterministic_across_runs() {
    if !crate::available() {
        return;
    }
    let op = iquv_mtmfs_operator();
    // Cluster 1,600 samples onto two inner UV cells so signed lo wraps into
    // sparse_hi with cancelling polarizations (the RR - LL Stokes V regime).
    let mut buf = SampleBuffer::new(4);
    for i in 0..1600_usize {
        let off = (i % 17) as f64 * 0.03;
        let sign = if i % 3 == 0 { -1.0_f32 } else { 1.0_f32 };
        let base = Complex32::new(10.0 * sign + (i % 7) as f32 * 0.1, -6.0 * sign);
        buf.push(
            Placement {
                u: 0.25 + off,
                v: -0.15 + off * 0.5,
                w: 0.0,
                prediction_w_positive: false,
                phase: 0.0,
                plane: 0,
                spectral: ((i % 9) as f32 - 4.0) * 0.05,
                cf: CfKey::default(),
                gradient: [0.0; 2],
            },
            &[
                base,
                Complex32::new(0.2 * sign, -0.1 * sign),
                Complex32::new(0.2 * sign, 0.1 * sign),
                base + Complex32::new(1e-3, -1e-3),
            ],
            &[10.0, 10.0, 10.0, 10.0],
        );
    }
    let blk = buf.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let run = || {
        let mut metal =
            MetalBackend::new(op.cf(), false)
                .unwrap()
                .with_tuning(super::MetalTuning {
                    svd_min_cells: 0,
                    ..super::MetalTuning::default()
                });
        let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
        metal
            .apply_data_and_psf_parts(&[blk], op.cf(), &mut acc, None)
            .unwrap();
        metal.complete().unwrap();
        let hi_entries = {
            let (_, storage, _) = acc.backend_parts();
            let grid = device_cells(storage)
                .owner()
                .downcast_ref::<std::sync::Arc<MetalGrid>>()
                .unwrap();
            let meta = grid.lock_meta();
            meta.svd
                .as_ref()
                .expect("svd22 must activate")
                .sparse_hi
                .len()
        };
        let cells: Vec<Complex32> = GridScalar::cells(acc.storage()).to_vec();
        (hi_entries, cells)
    };

    let (hi1, c1) = run();
    let (hi2, c2) = run();
    assert!(
        hi1 > 0 && hi1 == hi2,
        "expected non-empty sparse_hi carries, got {hi1} vs {hi2}"
    );
    for (i, (a, b)) in c1.iter().zip(&c2).enumerate() {
        assert_eq!(
            (a.re.to_bits(), a.im.to_bits()),
            (b.re.to_bits(), b.im.to_bits()),
            "svd22 sparse_hi cell {i} was non-deterministic: {a:?} vs {b:?}"
        );
    }
}
