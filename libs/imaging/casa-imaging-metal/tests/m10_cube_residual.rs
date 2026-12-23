// SPDX-License-Identifier: LGPL-3.0-or-later
//! Milestone 10 parity and gate tests for the fused 2-plane Metal linear-cube
//! residual kernel against `f64` CPU and `NativeResidual`.

use crate::common;
use crate::m9_parity::{PolKind, assert_grid_vs_f64, random_model, spheroidal_op, wplanes_op};

use casa_imaging_metal::MetalBackend;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, GridBackend, GridPrecision, GridScalar, MeasurementOperator, ModeSet,
    ModelImages, ModelPrescale, NativeModel, NativeRow, PlaneRange, PredictionScratch, RowContext,
    RowFlags, RowWeights, SampleBuffer, SpectralAxis, SpectralKernel, SpectralResampler,
    WeightingGeneration, Work,
};
use common::{Rng, metal};
use num_complex::{Complex32, Complex64};

#[derive(Clone, Copy)]
struct LinearCubeCase<'a> {
    name: &'a str,
    pol: PolKind,
    use_w: bool,
    half_plane: bool,
    first_hz: f64,
    inc_hz: f64,
    nchan: u32,
    native_first_hz: f64,
    native_step_hz: f64,
    native_count: usize,
    phase_shift_scale: f64,
    partial_flags: bool,
    parallel: bool,
    model_window: Option<PlaneRange>,
}

struct LinearRows {
    uvws: Vec<[f64; 3]>,
    shifts: Vec<f64>,
    freqs: Vec<f64>,
    vals: Vec<Vec<Complex32>>,
    wts: Vec<Vec<f32>>,
    flgs: Vec<Vec<bool>>,
}

type LinearLeg = Option<(u32, f64, Complex32, CfKey, bool)>;

fn build_linear_rows(
    op: &MeasurementOperator,
    case: LinearCubeCase<'_>,
    count: usize,
    rng: &mut Rng,
) -> LinearRows {
    let freqs: Vec<f64> = (0..case.native_count)
        .map(|c| case.native_first_hz + c as f64 * case.native_step_hz)
        .collect();
    let [nx, ny] = op.geometry().grid_shape();
    let [sx, sy] = op.geometry().scale();
    let top_hz = freqs
        .iter()
        .copied()
        .fold(case.first_hz, f64::max)
        .max(case.first_hz + case.inc_hz * f64::from(case.nchan));
    let npol = case.pol.npol();
    let cells = case.native_count * npol;
    let mut uvws = Vec::with_capacity(count);
    let mut shifts = Vec::with_capacity(count);
    let mut vals = Vec::with_capacity(count);
    let mut wts = Vec::with_capacity(count);
    let mut flgs = Vec::with_capacity(count);
    for r in 0..count {
        let u = rng.signed() * 0.35 * nx as f64 / sx.abs() * 299_792_458.0 / top_hz;
        let v = rng.signed() * 0.35 * ny as f64 / sy.abs() * 299_792_458.0 / top_hz;
        let w = if case.use_w {
            rng.signed() * 90.0
        } else {
            rng.signed() * 10.0
        };
        uvws.push([u, v, w]);
        shifts.push(rng.signed() * case.phase_shift_scale);
        vals.push(
            (0..cells)
                .map(|_| Complex32::new(rng.signed() as f32, rng.signed() as f32))
                .collect(),
        );
        wts.push(vec![(0.4 + rng.unit()) as f32; cells]);
        let mut row_flags = vec![false; cells];
        if case.partial_flags && case.native_count >= 4 && r % 3 == 0 {
            row_flags[npol] = true; // partial-pol flag on channel 1
        }
        flgs.push(row_flags);
    }
    LinearRows {
        uvws,
        shifts,
        freqs,
        vals,
        wts,
        flgs,
    }
}

fn pack_pair(legs: [LinearLeg; 2]) -> casa_imaging_metal::LinearCubePair {
    let mut out = casa_imaging_metal::LinearCubePair::default();
    for (slot, leg) in legs.into_iter().enumerate() {
        if let Some((plane, freq_scale, alpha, cf, w_pos)) = leg {
            let (delta, alpha, plane, cf_word) = casa_imaging_metal::LinearCubePair::pack_leg(
                plane,
                freq_scale,
                [alpha.re, alpha.im],
                cf,
                w_pos,
            )
            .expect("test leg fits packed LinearCubePair");
            out.freq_delta[slot] = delta;
            out.alpha[slot] = alpha;
            out.plane[slot] = plane;
            out.cf_group[slot] = cf_word;
        }
    }
    out
}

fn run_linear_cube_parity_case(case: LinearCubeCase<'_>, rng: &mut Rng) {
    let axis = SpectralAxis::new(case.first_hz, case.inc_hz, case.nchan).expect("axis");
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let basis = resampler.basis();
    let f64_op = if case.use_w {
        wplanes_op(case.pol, basis, GridPrecision::F64, 16)
    } else {
        spheroidal_op(case.pol, basis, GridPrecision::F64)
    };
    let f32_op = if case.use_w {
        wplanes_op(case.pol, basis, GridPrecision::F32, 16)
    } else {
        spheroidal_op(case.pol, basis, GridPrecision::F32)
    };
    let Some(metal_be) = metal(&f32_op) else {
        return;
    };
    let mut metal_be = metal_be.with_tuning(casa_imaging_metal::MetalTuning {
        enable_svd_spheroidal: false,
        ..casa_imaging_metal::MetalTuning::default()
    });
    let row_count = 64;
    let LinearRows {
        uvws,
        shifts,
        freqs,
        vals,
        wts,
        flgs,
    } = build_linear_rows(&f32_op, case, row_count, rng);
    let npol = case.pol.npol();
    let window = case.model_window.unwrap_or(PlaneRange::new(0, case.nchan));
    let full_model = random_model(&f32_op, rng);
    let model_win = ModelImages {
        first_plane: window.start,
        planes: full_model.planes[window.start as usize..window.end as usize].to_vec(),
    };
    let (cpu_model, metal_model) = if case.half_plane {
        (
            f64_op
                .prepare_model_half_plane(&model_win, ModelPrescale::Unit)
                .unwrap(),
            f32_op
                .prepare_model_half_plane(&model_win, ModelPrescale::Unit)
                .unwrap(),
        )
    } else {
        (
            f64_op
                .prepare_model(&model_win, ModelPrescale::Unit)
                .unwrap(),
            f32_op
                .prepare_model(&model_win, ModelPrescale::Unit)
                .unwrap(),
        )
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let mut cpu = CpuBackend::new();
    let mut scratch = PredictionScratch::default();
    let mut metal_scratch = PredictionScratch::default();
    metal_scratch.begin(npol);
    let mut cpu_samples = SampleBuffer::new(npol);
    let mut fused_samples = SampleBuffer::new(npol);
    let mut pairs = Vec::new();
    let mut native_cells = vec![Complex32::default(); row_count * case.native_count * npol];
    let mut row_pred = vec![Complex32::default(); case.native_count * npol];
    for r in 0..row_count {
        let row = NativeRow {
            selection_centres_hz: None,
            uvw_m: uvws[r],
            phase_shift_m: shifts[r],
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: &freqs,
            values: &vals[r],
            weights: RowWeights::Full(&wts[r]),
            flags: RowFlags::Bool(&flgs[r]),
            row_flag: false,
            context: RowContext {
                antennas: [0, 1 + (r % 5) as u32],
                antenna_types: [0, 0],
                time_s: r as f64,
                field: 0,
                spectral_window: 0,
                parallactic_angle_rad: [0.0; 2],
                native_frequency_ratio: 1.0,
                original_uvw_m: None,
            },
        };
        let first_cell = (r * case.native_count) as u32;
        resampler
            .predict_row(
                &f64_op,
                &mut cpu,
                &cpu_model,
                &row,
                &mut scratch,
                &mut row_pred,
            )
            .unwrap();
        let base = r * case.native_count * npol;
        native_cells[base..base + case.native_count * npol].copy_from_slice(&row_pred);
        let placed = resampler
            .place_prediction(&f32_op, &metal_model, &row, &mut metal_scratch)
            .unwrap();
        resampler.native_terms(&row, npol, placed, &mut metal_scratch, first_cell);
        resampler
            .place_each_sourced(&f64_op, &weighting, &row, first_cell, None, |p, v, w, s| {
                cpu_samples.push_sourced(p, v, w, s);
            })
            .unwrap();
        let ok = resampler
            .place_each_linear_pair(&f32_op, &weighting, &row, window, None, |p, v, w, legs| {
                fused_samples.push(p, v, w);
                pairs.push(pack_pair(legs));
            })
            .unwrap();
        assert!(ok, "{}: expected <= 2 planes per sample", case.name);
    }
    assert!(
        !fused_samples.is_empty(),
        "{}: empty sample block",
        case.name
    );
    let planes = PlaneRange::new(0, case.nchan);
    let (mut cpu_acc, mut metal_native_acc, mut metal_fused_acc) = if case.half_plane {
        let lay = f32_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA);
        (
            f64_op.accumulator_half_plane(planes, None, ModeSet::DATA),
            MetalBackend::accumulator(lay.clone()).unwrap(),
            MetalBackend::accumulator(lay).unwrap(),
        )
    } else {
        let lay = f32_op.accumulator_layout(planes, None, ModeSet::DATA);
        (
            f64_op.accumulator(planes, None, ModeSet::DATA),
            MetalBackend::accumulator(lay.clone()).unwrap(),
            MetalBackend::accumulator(lay).unwrap(),
        )
    };
    cpu.apply(
        &cpu_samples.block(),
        f64_op.cf(),
        Work::NativeResidualGrid {
            model: NativeModel::Host {
                cells: &native_cells,
                first: 0,
            },
            acc: &mut cpu_acc,
        },
    )
    .unwrap();
    let dev_native = MetalBackend::native_cells(native_cells.len()).unwrap();
    metal_scratch
        .apply_native(
            &mut metal_be,
            f32_op.cf(),
            &metal_model,
            casa_imaging_operator::NativeTarget::Device(&dev_native),
            false,
        )
        .unwrap();
    metal_be
        .apply(
            &cpu_samples.block(),
            f32_op.cf(),
            Work::NativeResidualGrid {
                model: NativeModel::Device(&dev_native),
                acc: &mut metal_native_acc,
            },
        )
        .unwrap();
    metal_be.complete().unwrap();

    let scoped_par = |chunks: usize, body: &(dyn Fn(usize) + Sync)| {
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..chunks).map(|i| scope.spawn(move || body(i))).collect();
            for h in handles {
                h.join().unwrap();
            }
        });
    };
    let parallel = case
        .parallel
        .then_some(&scoped_par as casa_imaging_metal::ParallelFor<'_>);
    metal_be
        .linear_cube_residual(
            &[fused_samples.block()],
            &[&pairs],
            f32_op.cf(),
            &metal_model,
            &mut metal_fused_acc,
            parallel,
        )
        .unwrap();
    metal_be.complete().unwrap();

    assert_linear_cube_matches(case.name, &metal_fused_acc, &metal_native_acc, &cpu_acc);
}

fn assert_linear_cube_matches(
    name: &str,
    metal_fused_acc: &casa_imaging_operator::GridAccumulator,
    metal_native_acc: &casa_imaging_operator::GridAccumulator,
    cpu_acc: &casa_imaging_operator::GridAccumulator,
) {
    assert_grid_vs_f64(metal_fused_acc, cpu_acc, &format!("{name} vs f64"));
    let (nrms, rel_peak) = common::comparison::grid_error_vs_f64(
        f32::cells(metal_fused_acc.storage()),
        &f32::cells(metal_native_acc.storage())
            .iter()
            .map(|c| Complex64::new(f64::from(c.re), f64::from(c.im)))
            .collect::<Vec<_>>(),
    );
    assert!(
        rel_peak <= 1.0e-4 && nrms <= 1.0e-5,
        "{name} vs Metal NativeResidual: rel_peak={rel_peak:e} nrms={nrms:e}"
    );
}

#[test]
fn linear_cube_residual_matches_f64_cpu_and_native_residual() {
    let mut rng = Rng::new(1001);
    let cases = [
        // Wide UVW scaling (nu_p / nu_sample), width = 2.0, phase_shift_m, StokesI.
        LinearCubeCase {
            name: "w2_stokesi_full_phase",
            pol: PolKind::StokesI,
            use_w: false,
            half_plane: false,
            first_hz: 1.0e9,
            inc_hz: 1.0e8,
            nchan: 4,
            native_first_hz: 0.96e9,
            native_step_hz: 0.5e8,
            native_count: 10,
            phase_shift_scale: 0.05,
            partial_flags: true,
            parallel: false,
            model_window: None,
        },
        // Fractional width = 2.5, half-plane, XxYy, descending native frequencies, parallel fill.
        LinearCubeCase {
            name: "w2p5_xxyy_hp_desc_native",
            pol: PolKind::XxYy,
            use_w: false,
            half_plane: true,
            first_hz: 1.0e9,
            inc_hz: 2.5e7,
            nchan: 4,
            native_first_hz: 1.12e9,
            native_step_hz: -1.0e7,
            native_count: 16,
            phase_shift_scale: 0.03,
            partial_flags: true,
            parallel: true,
            model_window: None,
        },
        // Full-plane IQUV width = 2.5, descending native frequencies, parallel fill.
        LinearCubeCase {
            name: "w2p5_iquv_full_desc_native",
            pol: PolKind::Iquv,
            use_w: false,
            half_plane: false,
            first_hz: 1.0e9,
            inc_hz: 2.5e7,
            nchan: 4,
            native_first_hz: 1.12e9,
            native_step_hz: -1.0e7,
            native_count: 16,
            phase_shift_scale: 0.03,
            partial_flags: true,
            parallel: true,
            model_window: None,
        },
        // Descending output axis with single-channel native row bypass.
        LinearCubeCase {
            name: "single_native_desc_axis",
            pol: PolKind::StokesI,
            use_w: false,
            half_plane: false,
            first_hz: 1.2e9,
            inc_hz: -4.0e7,
            nchan: 4,
            native_first_hz: 1.12e9,
            native_step_hz: 1.0e7,
            native_count: 1,
            phase_shift_scale: 0.04,
            partial_flags: false,
            parallel: false,
            model_window: None,
        },
        // Width = 64 (3c75_chan8 regime: interior merges, boundary 2-plane mix) + out-of-window halo.
        LinearCubeCase {
            name: "w64_stokesi_hp_windowed",
            pol: PolKind::StokesI,
            use_w: false,
            half_plane: true,
            first_hz: 1.0e9,
            inc_hz: 6.4e6,
            nchan: 3,
            native_first_hz: 0.996e9,
            native_step_hz: 1.0e5,
            native_count: 200,
            phase_shift_scale: 0.02,
            partial_flags: true,
            parallel: false,
            model_window: Some(PlaneRange::new(0, 2)),
        },
        // WPlanes dense kernels with mixed small/large supports and cross-W-plane cf keys (half-plane + IQUV full-plane).
        LinearCubeCase {
            name: "wplanes_w2_stokesi_hp",
            pol: PolKind::StokesI,
            use_w: true,
            half_plane: true,
            first_hz: 1.0e9,
            inc_hz: 2.0e8,
            nchan: 3,
            native_first_hz: 0.92e9,
            native_step_hz: 1.0e8,
            native_count: 8,
            phase_shift_scale: 0.01,
            partial_flags: false,
            parallel: false,
            model_window: None,
        },
        LinearCubeCase {
            name: "wplanes_w2_iquv_full",
            pol: PolKind::Iquv,
            use_w: true,
            half_plane: false,
            first_hz: 1.0e9,
            inc_hz: 2.0e8,
            nchan: 3,
            native_first_hz: 0.92e9,
            native_step_hz: 1.0e8,
            native_count: 8,
            phase_shift_scale: 0.01,
            partial_flags: false,
            parallel: false,
            model_window: None,
        },
    ];
    for case in cases {
        run_linear_cube_parity_case(case, &mut rng);
    }
}

#[test]
fn linear_cube_residual_rejects_narrow_and_special_axes_cleanly() {
    let op = spheroidal_op(
        PolKind::StokesI,
        Basis::ChannelLocal { planes: 4 },
        GridPrecision::F32,
    );
    let weighting = WeightingGeneration::Natural { taper: None };
    let wide_ok = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9, 2.0e7, 4).unwrap(),
        SpectralKernel::Linear,
    );
    assert!(wide_ok.supports_fused_linear_residual(1.0e7));
    assert!(!wide_ok.supports_fused_linear_residual(f64::INFINITY));
    assert!(!wide_ok.supports_fused_linear_residual(1.1e7)); // width < 2.0

    let w1 = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9, 1.0e7, 4).unwrap(),
        SpectralKernel::Linear,
    );
    assert!(!w1.supports_fused_linear_residual(1.0e7));
    let w_half = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9, 0.5e7, 4).unwrap(),
        SpectralKernel::Linear,
    );
    assert!(!w_half.supports_fused_linear_residual(1.0e7));
    let from_below = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9, 2.0e7, 4)
            .unwrap()
            .with_exact_width_from_below(),
        SpectralKernel::Linear,
    );
    assert!(!from_below.supports_fused_linear_residual(1.0e7));
    assert!(from_below.supports_fused_linear_residual(0.6e7));
    let tabular = SpectralResampler::channel_local(
        SpectralAxis::tabular(&[1.0e9, 1.02e9, 1.05e9, 1.09e9], 2.0e7).unwrap(),
        SpectralKernel::Linear,
    );
    assert!(!tabular.supports_fused_linear_residual(1.0e6));
    let legacy = wide_ok
        .clone()
        .with_legacy_prediction_axis(SpectralAxis::new(1.0e9, 2.0e7, 4).unwrap());
    assert!(!legacy.supports_fused_linear_residual(1.0e7));
    let omit = wide_ok.clone().with_terminal_plane_outside(true);
    assert!(!omit.supports_fused_linear_residual(1.0e7));

    // Verify 4-gather (width < 1) and unaligned width == 1 return Ok(false).
    let freqs: Vec<f64> = (0..6).map(|c| 0.993e9 + c as f64 * 1.0e7).collect();
    let row = NativeRow {
        selection_centres_hz: None,
        uvw_m: [100.0, -50.0, 0.0],
        phase_shift_m: 0.0,
        pointing_offset_rad: [0.0; 2],
        frequencies_hz: &freqs,
        values: &[Complex32::new(1.0, 0.0); 12],
        weights: RowWeights::Full(&[1.0; 12]),
        flags: RowFlags::Bool(&[false; 12]),
        row_flag: false,
        context: RowContext {
            antennas: [0, 1],
            antenna_types: [0, 0],
            time_s: 0.0,
            field: 0,
            spectral_window: 0,
            parallactic_angle_rad: [0.0; 2],
            native_frequency_ratio: 1.0,
            original_uvw_m: None,
        },
    };
    for (label, resampler) in [("width_1", &w1), ("width_half_4gather", &w_half)] {
        let ok = resampler
            .place_each_linear_pair(
                &op,
                &weighting,
                &row,
                PlaneRange::new(0, 4),
                None,
                |_, _, _, _| {},
            )
            .unwrap();
        assert!(!ok, "{label} must fall back (Ok(false))");
    }
}
