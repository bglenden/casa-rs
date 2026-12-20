// SPDX-License-Identifier: LGPL-3.0-or-later
//! #991: repeated compact-array contributions must retain scientific accuracy.

#[allow(unused_imports)]
use crate::common;

use casa_imaging_metal::MetalBackend;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, GridAccumulator, GridBackend, GridPrecision, GridScalar, Mode,
    ModeSet, Placement, PlaneRange, SampleBuffer, Work,
};
use common::{Kernels, MOSAIC_FREQUENCIES_HZ, Rng, metal, operator, operator_with_precision};
use num_complex::{Complex32, Complex64};

#[test]
fn changing_apply_boundaries_preserves_the_compensated_sum() {
    let operator = operator(Kernels::Spheroidal, Basis::Constant, &mut Rng::new(4));
    let Some(backend) = metal(&operator) else {
        return;
    };
    let mut backend = backend.with_deferred_grid_completion();
    let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let mut whole = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut streamed = MetalBackend::accumulator(layout).unwrap();
    let make = |count| {
        let mut buffer = SampleBuffer::with_capacity(2, count);
        for _ in 0..count {
            buffer.push(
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
                &[Complex32::new(1.1, -0.7); 2],
                &[0.7; 2],
            );
        }
        buffer
    };
    for (buffer, repeat, acc) in [
        (make(1 << 18), 1, &mut whole),
        (make(1 << 10), 1 << 8, &mut streamed),
    ] {
        for _ in 0..repeat {
            backend
                .apply(
                    &buffer.block(),
                    operator.cf(),
                    Work::Grid {
                        mode: Mode::Data,
                        acc,
                    },
                )
                .unwrap();
        }
        backend.complete().unwrap();
    }
    let mut error = 0.0_f64;
    let mut power = 0.0_f64;
    for (a, b) in f32::cells(whole.storage())
        .iter()
        .zip(f32::cells(streamed.storage()))
    {
        error += f64::from((*a - *b).norm_sqr());
        power += f64::from(a.norm_sqr());
    }
    let nrms = (error / power).sqrt();
    assert!(nrms <= 1e-6, "apply-boundary NRMS={nrms}");
    assert_eq!(whole.sumwt(), streamed.sumwt());
}

#[test]
fn compact_contributions_match_f64_across_applies_and_reset() {
    let operator = operator(Kernels::Spheroidal, Basis::Constant, &mut Rng::new(4));
    let Some(mut backend) = metal(&operator) else {
        return;
    };
    let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut reference = GridAccumulator::new(layout.clone(), GridPrecision::F64);
    let mut actual = MetalBackend::accumulator(layout).unwrap();
    let mut samples = SampleBuffer::with_capacity(2, 1 << 18);
    let placement = Placement {
        u: 0.0,
        v: 0.0,
        w: 0.0,
        phase: 0.0,
        plane: 0,
        spectral: 0.0,
        cf: CfKey::new(0, 0),
        gradient: [0.0; 2],
        prediction_w_positive: false,
    };
    for _ in 0..(1 << 18) {
        samples.push(placement, &[Complex32::new(1.1, -0.7); 2], &[0.7; 2]);
    }
    for iteration in 0..2 {
        reference.reset();
        actual.reset();
        for _ in 0..3 {
            for mode in [Mode::Data, Mode::Psf] {
                CpuBackend::new()
                    .apply(
                        &samples.block(),
                        operator.cf(),
                        Work::Grid {
                            mode,
                            acc: &mut reference,
                        },
                    )
                    .unwrap();
                backend
                    .apply(
                        &samples.block(),
                        operator.cf(),
                        Work::Grid {
                            mode,
                            acc: &mut actual,
                        },
                    )
                    .unwrap();
            }
        }
        backend.complete().unwrap();
        let expected = f64::cells(reference.storage());
        let mut difference = 0.0_f64;
        let mut power = 0.0_f64;
        for (a, b) in f32::cells(actual.storage()).iter().zip(expected) {
            difference += (Complex64::new(f64::from(a.re), f64::from(a.im)) - b).norm_sqr();
            power += b.norm_sqr();
        }
        let nrms = (difference / power).sqrt();
        eprintln!("iteration={iteration}, compact grid NRMS={nrms}");
        assert!(nrms < 1e-5, "compact accumulation NRMS={nrms}");
        assert_eq!(actual.sumwt(), reference.sumwt());
    }
}

/// #804: Astra's 400k-sample MosaicPb distinct-gradient probe on CPU `f32` and
/// Metal against `f64`. Compensated `f32` accumulation (#991) keeps `.weight`
/// accurate to <= 1e-6 even when every sample's pointing gradient is distinct
/// and `WeightSums` grouping cannot merge samples.
#[test]
fn mosaic_weight_with_distinct_pointing_gradients_matches_f64() {
    const SAMPLES: usize = 400_000;
    const CHUNK: usize = 16_384;

    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: MOSAIC_FREQUENCIES_HZ[0],
    };
    let mut rng = Rng::new(7);
    let f64_operator =
        operator_with_precision(Kernels::Mosaic, basis, GridPrecision::F64, &mut rng);
    let f32_operator =
        operator_with_precision(Kernels::Mosaic, basis, GridPrecision::F32, &mut rng);
    let keys = Kernels::Mosaic.keys();
    let spectral_steps = [-0.02_f32, 0.0, 0.02];

    let mut chunks = Vec::new();
    for chunk_start in (0..SAMPLES).step_by(CHUNK) {
        let len = (SAMPLES - chunk_start).min(CHUNK);
        let mut samples = SampleBuffer::with_capacity(2, len);
        for offset in 0..len {
            let index = chunk_start + offset;
            let step_a = ((index % 1024) as f32) * 1.0e-4 - 0.05 + ((index / 1024) as f32) * 1.0e-7;
            let step_b =
                (((index * 7) % 1024) as f32) * 1.0e-4 - 0.05 - ((index / 1024) as f32) * 1.0e-7;
            let w = if index % 2 == 0 { 25.0 } else { -25.0 };
            let w0 = 0.5 + (index % 997) as f32 / 997.0;
            let w1 = 0.4 + ((index * 13) % 991) as f32 / 991.0;
            samples.push(
                Placement {
                    u: 0.0,
                    v: 0.0,
                    w,
                    prediction_w_positive: w > 0.0,
                    phase: 0.0,
                    plane: 0,
                    spectral: spectral_steps[index % spectral_steps.len()],
                    cf: keys[index % keys.len()],
                    gradient: [step_a, step_b],
                },
                &[Complex32::default(); 2],
                &[w0, w1],
            );
        }
        chunks.push(samples);
    }

    let layout = f64_operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::ALL);
    let mut ref_acc = GridAccumulator::new(layout.clone(), GridPrecision::F64);
    let mut cpu_f32_acc = GridAccumulator::new(layout.clone(), GridPrecision::F32);
    let mut cpu = CpuBackend::new();

    for slice in &chunks {
        cpu.apply(
            &slice.block(),
            f64_operator.cf(),
            Work::Grid {
                mode: Mode::Weight,
                acc: &mut ref_acc,
            },
        )
        .unwrap();
        cpu.apply(
            &slice.block(),
            f32_operator.cf(),
            Work::Grid {
                mode: Mode::Weight,
                acc: &mut cpu_f32_acc,
            },
        )
        .unwrap();
    }

    let expected = f64::cells(ref_acc.storage());
    let (cpu_l2, cpu_max) =
        common::comparison::grid_error_vs_f64(f32::cells(cpu_f32_acc.storage()), expected);
    eprintln!(
        "mosaic distinct-gradient 400k CPU f32 vs f64: rel_l2={cpu_l2:e}, max_peak={cpu_max:e}"
    );
    assert!(cpu_l2 <= 1.0e-6, "CPU f32 weight rel_l2={cpu_l2:e}");
    assert!(cpu_max <= 1.0e-6, "CPU f32 weight max_peak={cpu_max:e}");

    let Some(metal_backend) = metal(&f32_operator) else {
        return;
    };
    let mut metal_backend = metal_backend.with_deferred_grid_completion();
    let mut metal_acc = MetalBackend::accumulator(layout).unwrap();
    for slice in &chunks {
        metal_backend
            .apply(
                &slice.block(),
                f32_operator.cf(),
                Work::Grid {
                    mode: Mode::Weight,
                    acc: &mut metal_acc,
                },
            )
            .unwrap();
    }
    metal_backend.complete().unwrap();

    let (metal_l2, metal_max) =
        common::comparison::grid_error_vs_f64(f32::cells(metal_acc.storage()), expected);
    eprintln!(
        "mosaic distinct-gradient 400k Metal vs f64: rel_l2={metal_l2:e}, max_peak={metal_max:e}"
    );
    assert!(metal_l2 <= 1.0e-6, "Metal weight rel_l2={metal_l2:e}");
    assert!(metal_max <= 1.0e-6, "Metal weight max_peak={metal_max:e}");
    for (actual, expected) in metal_acc.sumwt().iter().zip(ref_acc.sumwt()) {
        assert!(
            (actual - expected).abs() <= 1.0e-6 * expected.abs().max(1.0),
            "Metal sumwt mismatch: {actual} vs {expected}"
        );
    }
}

/// #991 + M9: multi-plane sample-budgeted (`262_144`) per-plane tile-dirty
/// `fold_grid_tiles` and `reset_accumulators()` reuse across major cycles
/// preserve `< 1e-5` NRMS vs `f64` CPU while keeping untouched planes zero.
#[test]
fn multi_plane_sample_budgeted_fold_and_reset_accumulators_match_f64() {
    let basis = Basis::ChannelLocal { planes: 4 };
    let mut rng = Rng::new(19);
    let f64_op = operator_with_precision(Kernels::Spheroidal, basis, GridPrecision::F64, &mut rng);
    let f32_op = operator_with_precision(Kernels::Spheroidal, basis, GridPrecision::F32, &mut rng);
    let Some(backend) = metal(&f32_op) else {
        return;
    };
    let mut backend = backend.with_deferred_grid_completion();
    let planes = PlaneRange::new(0, 4);
    let layout = f32_op.accumulator_layout(planes, None, ModeSet::DATA_PSF);
    let mut reference = GridAccumulator::new(layout.clone(), GridPrecision::F64);
    let mut actual = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut cpu = CpuBackend::new();

    let make_plane_chunk = |plane: u32, count: usize, re: f32, im: f32| {
        let mut buf = SampleBuffer::with_capacity(2, count);
        for i in 0..count {
            let phase = ((i % 13) as f64 - 6.0) * 0.05;
            buf.push(
                Placement {
                    u: 0.0,
                    v: 0.0,
                    w: 0.0,
                    phase,
                    plane,
                    spectral: 0.0,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(re, im); 2],
                &[0.85, 0.65],
            );
        }
        buf
    };

    // Cycle 0: touch planes 0 and 2 (crossing 262,144 budget on plane 0 in
    // small applies), leave planes 1 and 3 untouched.
    // Cycle 1: reset_accumulators() reuses backend + accumulator in place,
    // touch planes 1 and 3, leave planes 0 and 2 untouched, with zero new
    // device allocations once ring slots and kernels are warm.
    let mut warm_bytes = None;
    for (cycle, active_planes) in [[0_u32, 2_u32], [1_u32, 3_u32]].into_iter().enumerate() {
        reference.reset();
        backend
            .reset_accumulators(std::slice::from_mut(&mut actual))
            .unwrap();
        if let Some(expected) = warm_bytes {
            assert_eq!(
                casa_imaging_metal::device_bytes(),
                expected,
                "cycle {cycle}: reset_accumulators must not allocate or leak device memory"
            );
        }
        let chunk_a = make_plane_chunk(active_planes[0], 16_384, 1.25, -0.75);
        let chunk_b = make_plane_chunk(active_planes[1], 8_192, -0.9, 1.1);
        for _ in 0..18 {
            for mode in [Mode::Data, Mode::Psf] {
                for buf in [&chunk_a, &chunk_b] {
                    cpu.apply(
                        &buf.block(),
                        f64_op.cf(),
                        Work::Grid {
                            mode,
                            acc: &mut reference,
                        },
                    )
                    .unwrap();
                    backend
                        .apply(
                            &buf.block(),
                            f32_op.cf(),
                            Work::Grid {
                                mode,
                                acc: &mut actual,
                            },
                        )
                        .unwrap();
                }
            }
        }
        backend.complete().unwrap();
        let live_now = casa_imaging_metal::device_bytes();
        if let Some(expected) = warm_bytes {
            assert_eq!(
                live_now, expected,
                "cycle {cycle}: steady-state device_bytes must not grow across major cycles"
            );
        } else {
            warm_bytes = Some(live_now);
        }

        let (rel_l2, max_peak) = common::comparison::grid_error_vs_f64(
            f32::cells(actual.storage()),
            f64::cells(reference.storage()),
        );
        assert!(
            rel_l2 < 1.0e-5 && max_peak < 1.0e-4,
            "cycle {cycle}: rel_l2={rel_l2:e} max_peak={max_peak:e}"
        );
        assert_eq!(actual.sumwt(), reference.sumwt());

        // Untouched planes must be exact zero.
        for plane in 0..4 {
            if active_planes.contains(&(plane as u32)) {
                continue;
            }
            for pol in 0..layout.pols() {
                for term in 0..layout.terms() {
                    assert!(
                        actual
                            .block::<f32>(plane, pol, term)
                            .iter()
                            .all(|&c| c == Complex32::default()),
                        "cycle {cycle}: untouched plane {plane} pol {pol} term {term} must stay zero"
                    );
                }
            }
        }
    }
}
