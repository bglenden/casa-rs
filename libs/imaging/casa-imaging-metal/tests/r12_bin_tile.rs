// SPDX-License-Identifier: LGPL-3.0-or-later
//! #2837 Wave 2 Metal 3 parity, stress, fallback, memory-law, and M4
//! performance tests for `2×2`-anchor-binned `8×8` cell-owned `Spheroidal7`
//! kernels (`bin_tile.metal` / `bin_tile.rs`) across `LinearCubeResidual`,
//! `Spread`, `SpreadDataPsf`, and `Residual` (`nterms = 1..=2`,
//! `npol ∈ {1, 2, 4}`, full-plane & Hermitian half-plane `IQUV` / `QU` / `I`).

use std::time::Instant;

use crate::common::Rng;

use casa_core::Correlation;
use casa_imaging_metal::{
    DirectFillScratch, DirectFillWork, LinearCubePair, MetalBackend, MetalTuning,
};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, GridBackend, GridGeometry, GridPadding, GridPrecision, GridScalar,
    ImageExtent, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane, ModelPrescale,
    NormalImages, PaddingFactor, Placement, PlaneRange, PolarizationRouting, SampleBuffer,
    Spheroidal, Work,
};
use ndarray::Array2;
use num_complex::Complex32;

const CIRC_IQUV: [Correlation; 4] = [
    Correlation::RR,
    Correlation::RL,
    Correlation::LR,
    Correlation::LL,
];
const LIN_IQUV: [Correlation; 4] = [
    Correlation::XX,
    Correlation::XY,
    Correlation::YX,
    Correlation::YY,
];
const STOKES_IQUV: [PolarizationCoordinate; 4] = [
    PolarizationCoordinate::StokesI,
    PolarizationCoordinate::StokesQ,
    PolarizationCoordinate::StokesU,
    PolarizationCoordinate::StokesV,
];
const STOKES_I: [PolarizationCoordinate; 1] = [PolarizationCoordinate::StokesI];
const STOKES_QU: [PolarizationCoordinate; 2] = [
    PolarizationCoordinate::StokesQ,
    PolarizationCoordinate::StokesU,
];
const RL_LR: [Correlation; 2] = [Correlation::RL, Correlation::LR];

fn make_op(
    side: usize,
    padded: bool,
    basis: Basis,
    precision: GridPrecision,
    corrs: &[Correlation],
    req: &[PolarizationCoordinate],
) -> MeasurementOperator {
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [side / 2, side / 2],
        },
        if padded {
            GridPadding::CasaComposite(PaddingFactor::TCLEAN)
        } else {
            GridPadding::None
        },
    )
    .expect("geometry");
    let routing = PolarizationRouting::compile(corrs, req).expect("routing");
    let cf = Spheroidal::new(&geom, &routing);
    MeasurementOperator::new(geom, basis, routing, Box::new(cf), precision)
}

fn random_model(op: &MeasurementOperator, range: PlaneRange, rng: &mut Rng) -> ModelImages {
    let [w, h] = op.geometry().image().shape;
    let terms = op.basis().data_terms();
    let pols = op.polarization().requested().len();
    let planes = (range.start..range.end)
        .map(|p| ModelPlane {
            images: (0..terms * pols)
                .map(|k| {
                    let mut img = Array2::<f32>::zeros((h, w));
                    for m in 0..8 {
                        let y = (h / 4 + ((m * 17 + k * 5 + p as usize * 3) % (h / 2))).min(h - 1);
                        let x = (w / 4 + ((m * 23 + k * 7 + p as usize * 11) % (w / 2))).min(w - 1);
                        img[[y, x]] = (rng.signed() * 1.5) as f32;
                    }
                    img
                })
                .collect(),
        })
        .collect();
    ModelImages {
        first_plane: range.start,
        planes,
    }
}

fn grid_nrms(a: &[Complex32], b: &[Complex32]) -> f64 {
    assert_eq!(a.len(), b.len());
    let mut err2 = 0.0_f64;
    let mut ref2 = 0.0_f64;
    for (&x, &y) in a.iter().zip(b) {
        let dr = f64::from(x.re) - f64::from(y.re);
        let di = f64::from(x.im) - f64::from(y.im);
        err2 += dr * dr + di * di;
        ref2 += f64::from(y.re).powi(2) + f64::from(y.im).powi(2);
    }
    (err2 / ref2.max(1e-30)).sqrt()
}

fn arr_nrms(got: &Array2<f32>, expected: &Array2<f32>) -> f64 {
    let mut err2 = 0.0_f64;
    let mut ref2 = 0.0_f64;
    for (&a, &b) in got.iter().zip(expected.iter()) {
        let d = f64::from(a) - f64::from(b);
        err2 += d * d;
        ref2 += f64::from(b).powi(2);
    }
    (err2 / ref2.max(1e-30)).sqrt()
}

fn assert_images_nrms(
    label: &str,
    got: &NormalImages,
    expected: &NormalImages,
    modes: ModeSet,
    tol: f64,
) {
    assert_eq!(got.planes.len(), expected.planes.len(), "{label}: planes");
    assert_eq!(got.pols, expected.pols, "{label}: pols");
    for pl in 0..got.planes.len() {
        if modes.data {
            for t in 0..got.data_terms {
                for p in 0..got.pols {
                    let n = arr_nrms(got.data(pl, t, p), expected.data(pl, t, p));
                    assert!(
                        n <= tol,
                        "{label} dirty(pl={pl},t={t},p={p}): nRMS={n:.3e} > {tol:.3e}"
                    );
                }
            }
        }
        if modes.psf {
            for t in 0..got.psf_terms {
                for p in 0..got.pols {
                    let n = arr_nrms(got.psf(pl, t, p), expected.psf(pl, t, p));
                    assert!(
                        n <= tol,
                        "{label} psf(pl={pl},t={t},p={p}): nRMS={n:.3e} > {tol:.3e}"
                    );
                }
            }
        }
    }
}

fn planar_tuning() -> MetalTuning {
    MetalTuning {
        enable_svd_spheroidal: false,
        enable_ilv28: false,
        enable_ilv46: false,
        ..MetalTuning::default()
    }
}

fn acc_layout(
    op: &MeasurementOperator,
    range: PlaneRange,
    modes: ModeSet,
    hp: bool,
) -> casa_imaging_operator::AccumulatorLayout {
    if hp {
        op.accumulator_layout_half_plane(range, None, modes)
    } else {
        op.accumulator_layout(range, None, modes)
    }
}

/// Build dense baseline-sorted clustered UV samples (guaranteed `avg >= 16`
/// samples per `2×2` anchor bin) covering both `+u` and `-u` (half-plane
/// reflection!), both `w > 0` and `w < 0`, and optional `1e6` dynamic-range
/// catastrophic cancellation spikes.
fn clustered_samples(
    op: &MeasurementOperator,
    npol: usize,
    planes: u32,
    baselines: usize,
    ch_per_row: usize,
    high_dr: bool,
    rng: &mut Rng,
) -> (SampleBuffer, Vec<LinearCubePair>, Vec<usize>) {
    let mut buf = SampleBuffer::new(npol);
    let mut pairs = Vec::new();
    let mut row_starts = Vec::new();
    let scale = op.geometry().scale();
    let max_cells = (op.geometry().grid_shape()[0] as f64) * 0.28;
    let cf = CfKey::new(0, 0);
    for b in 0..baselines {
        let plane = (b as u32) % planes;
        let sign_u = if b % 2 == 0 { 1.0 } else { -1.0 };
        let u_cell0 = sign_u * (4.0 + rng.unit() * max_cells);
        let v_cell0 = rng.signed() * max_cells;
        let w0 = if b % 3 == 0 { -25.0 } else { 25.0 };
        row_starts.push(buf.len());
        let p0 = plane;
        let p1 = if planes > 1 && b % 3 == 0 {
            (plane + 1) % planes
        } else {
            u32::MAX
        };
        for ch in 0..ch_per_row {
            let fscale = 1.0 + (ch as f64 - ch_per_row as f64 * 0.5) * 0.0005;
            let u = (u_cell0 * fscale) / scale[0];
            let v = (v_cell0 * fscale) / scale[1];
            let spectral = (ch as f32 / ch_per_row.max(1) as f32) - 0.5;
            let amp = if high_dr && ch < 2 {
                1.0e6
            } else if high_dr && (2..4).contains(&ch) {
                -1.0e6
            } else {
                1.0
            };
            let mut vals = vec![Complex32::default(); npol];
            let mut wts = vec![0.0_f32; npol];
            for p in 0..npol {
                let s = if p == 0 || p + 1 == npol { amp } else { 0.25 };
                vals[p] = Complex32::new((s * rng.signed()) as f32, (s * rng.signed()) as f32);
                wts[p] = 0.25 + (rng.unit() as f32) * 1.5;
            }
            let pl = Placement {
                u,
                v,
                w: w0,
                phase: 0.0,
                plane,
                spectral,
                cf,
                gradient: [0.0; 2],
                prediction_w_positive: w0 > 0.0,
            };
            buf.push(pl, &vals, &wts);
            let alpha0 = if p1 == u32::MAX {
                [1.0_f32, 0.0]
            } else {
                let f = (ch as f32) / (ch_per_row.max(1) as f32);
                [1.0 - f, 0.05 * f]
            };
            let alpha1 = if p1 == u32::MAX {
                [0.0_f32, 0.0]
            } else {
                let f = (ch as f32) / (ch_per_row.max(1) as f32);
                [f, -0.05 * f]
            };
            let mut lp = LinearCubePair::default();
            let (d0, a0, pl0, cg0) =
                LinearCubePair::pack_leg(p0, 1.0 / fscale, alpha0, cf, w0 > 0.0).unwrap();
            lp.freq_delta[0] = d0;
            lp.alpha[0] = a0;
            lp.plane[0] = pl0;
            lp.cf_group[0] = cg0;
            if p1 != u32::MAX {
                let (d1, a1, pl1, cg1) =
                    LinearCubePair::pack_leg(p1, 1.02 / fscale, alpha1, cf, w0 > 0.0).unwrap();
                lp.freq_delta[1] = d1;
                lp.alpha[1] = a1;
                lp.plane[1] = pl1;
                lp.cf_group[1] = cg1;
            }
            pairs.push(lp);
        }
    }
    (buf, pairs, row_starts)
}

#[test]
fn r12_bin_tile_linear_cube_parity_half_and_full_plane_direct_and_sample_buffer() {
    if !casa_imaging_metal::available() {
        return;
    }
    let mut rng = Rng::new(0xB17_C0BE);
    let cases: &[(&str, &[Correlation], &[PolarizationCoordinate], bool)] = &[
        ("circ_IQUV_hp", &CIRC_IQUV, &STOKES_IQUV, true),
        ("lin_IQUV_hp", &LIN_IQUV, &STOKES_IQUV, true),
        ("circ_IQUV_fp", &CIRC_IQUV, &STOKES_IQUV, false),
        ("rl_lr_QU_hp", &RL_LR, &STOKES_QU, true),
        ("stokes_I_hp", &[Correlation::RR], &STOKES_I, true),
    ];
    for &(label, corrs, req, hp) in cases {
        let planes = 4u32;
        let op = make_op(
            96,
            false,
            Basis::ChannelLocal { planes },
            GridPrecision::F32,
            corrs,
            req,
        );
        let range = PlaneRange::new(0, planes);
        let model_img = random_model(&op, range, &mut rng);
        let model = if hp {
            op.prepare_model_half_plane(&model_img, ModelPrescale::Unit)
                .unwrap()
        } else {
            op.prepare_model(&model_img, ModelPrescale::Unit).unwrap()
        };
        let (buf, pairs, row_starts) =
            clustered_samples(&op, corrs.len(), planes, 24, 48, false, &mut rng);
        let lay = acc_layout(&op, range, ModeSet::DATA, hp);

        // Reference: Metal planar with bin_tile disabled.
        let mut ref_backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(planar_tuning())
            .with_bin_tile(false);
        let mut ref_acc = MetalBackend::accumulator(lay.clone()).unwrap();
        ref_backend
            .linear_cube_residual(
                &[buf.block()],
                &[pairs.as_slice()],
                op.cf(),
                &model,
                &mut ref_acc,
                None,
            )
            .unwrap();
        ref_backend.complete().unwrap();

        // Candidate 1: SampleBuffer path with bin_tile enabled.
        let mut sb_backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(planar_tuning())
            .with_bin_tile(true);
        let mut sb_acc = MetalBackend::accumulator(lay.clone()).unwrap();
        sb_backend
            .linear_cube_residual(
                &[buf.block()],
                &[pairs.as_slice()],
                op.cf(),
                &model,
                &mut sb_acc,
                None,
            )
            .unwrap();
        sb_backend.complete().unwrap();

        // Candidate 2: DirectRingFiller with begin_linear_row() + 3 slices.
        let mut df_backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(planar_tuning())
            .with_bin_tile(true);
        let mut df_acc = MetalBackend::accumulator(lay).unwrap();
        let mut scratch = DirectFillScratch::new();
        {
            let mut filler = df_backend
                .begin_direct_fill(
                    op.cf(),
                    DirectFillWork::LinearCubeResidual {
                        model: &model,
                        acc: &mut df_acc,
                    },
                    buf.len(),
                )
                .unwrap()
                .expect("direct fill eligible");
            let mut slices = filler.slices_mut(3, &mut scratch);
            let block = buf.block();
            let row_count = row_starts.len();
            let mut row_ranges = Vec::with_capacity(row_count);
            for r in 0..row_count {
                let s = row_starts[r];
                let e = if r + 1 < row_count {
                    row_starts[r + 1]
                } else {
                    buf.len()
                };
                row_ranges.push(s..e);
            }
            let per_slice = row_count.div_ceil(3);
            for (si, slice) in slices.iter_mut().enumerate() {
                let rs = si * per_slice;
                let re = ((si + 1) * per_slice).min(row_count);
                for range_r in &row_ranges[rs..re] {
                    slice.begin_linear_row();
                    for idx in range_r.clone() {
                        let pl = &block.placements[idx];
                        let loc = op.geometry().locate(pl.u, pl.v, 100);
                        slice.push_linear_cube(
                            pl,
                            Some(loc),
                            &pairs[idx],
                            block.values_of(idx),
                            block.weights_of(idx),
                        );
                    }
                }
            }
            drop(slices);
            filler.commit(&mut scratch).unwrap();
        }
        df_backend.complete().unwrap();

        let ref_cells = <f32 as GridScalar>::cells(ref_acc.storage());
        let sb_cells = <f32 as GridScalar>::cells(sb_acc.storage());
        let df_cells = <f32 as GridScalar>::cells(df_acc.storage());
        let nrms_sb = grid_nrms(sb_cells, ref_cells);
        let nrms_df = grid_nrms(df_cells, ref_cells);
        assert!(
            nrms_sb <= 1.0e-5,
            "{label} SampleBuffer bin_tile nRMS={nrms_sb:.3e} > 1e-5"
        );
        assert!(
            nrms_df <= 1.0e-4,
            "{label} DirectRingFiller+row_cache bin_tile nRMS={nrms_df:.3e} > 1e-4"
        );
    }
}

#[test]
fn r12_bin_tile_spread_data_psf_and_residual_nterms_1_and_2_match_f64_cpu() {
    if !casa_imaging_metal::available() {
        return;
    }
    let mut rng = Rng::new(0xB17_7E27);
    for &nterms in &[1usize, 2usize] {
        for &(label, corrs, req, hp) in &[
            (
                "IQUV_hp",
                CIRC_IQUV.as_slice(),
                STOKES_IQUV.as_slice(),
                true,
            ),
            (
                "IQUV_fp",
                CIRC_IQUV.as_slice(),
                STOKES_IQUV.as_slice(),
                false,
            ),
            (
                "I_hp",
                [Correlation::RR].as_slice(),
                STOKES_I.as_slice(),
                true,
            ),
        ] {
            let basis = if nterms == 1 {
                Basis::Constant
            } else {
                Basis::Taylor {
                    terms: 2,
                    reference_hz: 3.0e9,
                }
            };
            let op_f32 = make_op(96, true, basis, GridPrecision::F32, corrs, req);
            let op_f64 = make_op(96, true, basis, GridPrecision::F64, corrs, req);
            let range = PlaneRange::single(0);
            let (buf, _, _) = clustered_samples(&op_f32, corrs.len(), 1, 20, 48, false, &mut rng);

            // 1. SpreadDataPsf (nterms=1 -> 1+1, nterms=2 -> 2+3)
            let dp_layout = acc_layout(&op_f32, range, ModeSet::DATA_PSF, hp);
            let mut cpu_dp = if hp {
                op_f64.accumulator_half_plane(range, None, ModeSet::DATA_PSF)
            } else {
                op_f64.accumulator(range, None, ModeSet::DATA_PSF)
            };
            let mut cpu = CpuBackend::new();
            for mode in [Mode::Data, Mode::Psf] {
                cpu.apply(
                    &buf.block(),
                    op_f64.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut cpu_dp,
                    },
                )
                .unwrap();
            }

            let mut mb_ref = MetalBackend::new(op_f32.cf(), false)
                .unwrap()
                .with_tuning(planar_tuning())
                .with_bin_tile(false);
            let mut m_dp_ref = MetalBackend::accumulator(dp_layout.clone()).unwrap();
            mb_ref
                .apply_data_and_psf_parts(&[buf.block()], op_f32.cf(), &mut m_dp_ref, None)
                .unwrap();
            mb_ref.complete().unwrap();

            let mut mb = MetalBackend::new(op_f32.cf(), false)
                .unwrap()
                .with_tuning(planar_tuning())
                .with_bin_tile(true);
            let mut m_dp = MetalBackend::accumulator(dp_layout).unwrap();
            mb.apply_data_and_psf_parts(&[buf.block()], op_f32.cf(), &mut m_dp, None)
                .unwrap();
            mb.complete().unwrap();

            let g_nrms = grid_nrms(
                <f32 as GridScalar>::cells(m_dp.storage()),
                <f32 as GridScalar>::cells(m_dp_ref.storage()),
            );
            assert!(
                g_nrms <= 1.0e-6,
                "SpreadDataPsf t={nterms} {label} UV grid(bin vs planar)={g_nrms:.3e} > 1e-6"
            );
            let cpu_dp_img = op_f64.finish(cpu_dp).unwrap();
            let ref_dp_img = op_f32.finish(m_dp_ref).unwrap();
            let m_dp_img = op_f32.finish(m_dp).unwrap();
            assert_images_nrms(
                &format!("SpreadDataPsf t={nterms} {label} vs planar"),
                &m_dp_img,
                &ref_dp_img,
                ModeSet::DATA_PSF,
                1.0e-5,
            );
            assert_images_nrms(
                &format!("SpreadDataPsf t={nterms} {label}"),
                &m_dp_img,
                &cpu_dp_img,
                ModeSet::DATA_PSF,
                1.0e-5,
            );

            // 2. Spread (Data only & Psf only)
            for (mode, mset) in [(Mode::Data, ModeSet::DATA), (Mode::Psf, ModeSet::PSF)] {
                let lay = acc_layout(&op_f32, range, mset, hp);
                let mut m_acc = MetalBackend::accumulator(lay).unwrap();
                mb.apply(
                    &buf.block(),
                    op_f32.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut m_acc,
                    },
                )
                .unwrap();
                mb.complete().unwrap();
                let got_img = op_f32.finish(m_acc).unwrap();
                assert_images_nrms(
                    &format!("Spread {mode:?} t={nterms} {label}"),
                    &got_img,
                    &cpu_dp_img,
                    mset,
                    1.0e-5,
                );
            }

            // 3. Residual (nterms=1 and nterms=2 with shared 8x8 tg_model)
            let model_img = random_model(&op_f32, range, &mut rng);
            let m_f32 = if hp {
                op_f32
                    .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
                    .unwrap()
            } else {
                op_f32
                    .prepare_model(&model_img, ModelPrescale::Unit)
                    .unwrap()
            };
            let m_f64 = if hp {
                op_f64
                    .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
                    .unwrap()
            } else {
                op_f64
                    .prepare_model(&model_img, ModelPrescale::Unit)
                    .unwrap()
            };
            let mut cpu_res = if hp {
                op_f64.accumulator_half_plane(range, None, ModeSet::DATA)
            } else {
                op_f64.accumulator(range, None, ModeSet::DATA)
            };
            cpu.apply(
                &buf.block(),
                op_f64.cf(),
                Work::ResidualGrid {
                    model: &m_f64,
                    acc: &mut cpu_res,
                    residual_out: None,
                },
            )
            .unwrap();
            let res_lay = acc_layout(&op_f32, range, ModeSet::DATA, hp);
            let mut m_res = MetalBackend::accumulator(res_lay).unwrap();
            mb.apply(
                &buf.block(),
                op_f32.cf(),
                Work::ResidualGrid {
                    model: &m_f32,
                    acc: &mut m_res,
                    residual_out: None,
                },
            )
            .unwrap();
            mb.complete().unwrap();
            assert_images_nrms(
                &format!("Residual t={nterms} {label}"),
                &op_f32.finish(m_res).unwrap(),
                &op_f64.finish(cpu_res).unwrap(),
                ModeSet::DATA,
                1.0e-4,
            );
        }
    }
}

#[test]
fn r12_bin_tile_extreme_dynamic_range_sparse_fallback_and_ring_bytes_law() {
    if !casa_imaging_metal::available() {
        return;
    }
    let mut rng = Rng::new(0x0D8A_71E6);
    let op_f32 = make_op(
        96,
        true,
        Basis::Constant,
        GridPrecision::F32,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let op_f64 = make_op(
        96,
        true,
        Basis::Constant,
        GridPrecision::F64,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let range = PlaneRange::single(0);
    let hp_lay = op_f32.accumulator_layout_half_plane(range, None, ModeSet::DATA);

    // 1. Extreme 1e6 dynamic-range cancellation inside each 2x2 bin -> TwoSum exactness!
    let (dr_buf, _, _) = clustered_samples(&op_f32, 4, 1, 16, 48, true, &mut rng);
    let mut cpu_acc = op_f64.accumulator_half_plane(range, None, ModeSet::DATA);
    CpuBackend::new()
        .apply(
            &dr_buf.block(),
            op_f64.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
    let before = casa_imaging_metal::device_bytes();
    let mut mb = MetalBackend::new(op_f32.cf(), false)
        .unwrap()
        .with_tuning(planar_tuning())
        .with_bin_tile(true);
    let mut m_acc = MetalBackend::accumulator(hp_lay.clone()).unwrap();
    mb.apply(
        &dr_buf.block(),
        op_f32.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut m_acc,
        },
    )
    .unwrap();
    mb.complete().unwrap();
    assert_images_nrms(
        "1e6 dynamic-range bin_tile TwoSum",
        &op_f32.finish(m_acc).unwrap(),
        &op_f64.finish(cpu_acc).unwrap(),
        ModeSet::DATA,
        1.0e-4,
    );

    // 2. Sparse / random UV distribution (< 16 samples/bin -> fallback cleanly to atomic path).
    let mut sparse_buf = SampleBuffer::new(4);
    let scale = op_f32.geometry().scale();
    for _ in 0..120 {
        let u = rng.signed() * 35.0 / scale[0];
        let v = rng.signed() * 35.0 / scale[1];
        let vals = [Complex32::new(rng.signed() as f32, rng.signed() as f32); 4];
        let wts = [1.0_f32; 4];
        sparse_buf.push(
            Placement {
                u,
                v,
                w: 5.0,
                phase: 0.0,
                plane: 0,
                spectral: 0.0,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
                prediction_w_positive: true,
            },
            &vals,
            &wts,
        );
    }
    let mut cpu_sp = op_f64.accumulator_half_plane(range, None, ModeSet::DATA);
    CpuBackend::new()
        .apply(
            &sparse_buf.block(),
            op_f64.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut cpu_sp,
            },
        )
        .unwrap();
    let mut m_sp = MetalBackend::accumulator(hp_lay.clone()).unwrap();
    mb.apply(
        &sparse_buf.block(),
        op_f32.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut m_sp,
        },
    )
    .unwrap();
    mb.complete().unwrap();
    assert_images_nrms(
        "sparse fallback",
        &op_f32.finish(m_sp).unwrap(),
        &op_f64.finish(cpu_sp).unwrap(),
        ModeSet::DATA,
        1.0e-5,
    );

    // 3. Counting law: total live Metal bytes after bin_tile lazy allocation stay <= admitted cap.
    let peak = casa_imaging_metal::device_bytes().saturating_sub(before);
    let bound = casa_imaging_metal::ring_bytes(4)
        + casa_imaging_metal::kernel_bytes(op_f32.cf())
        + 2 * MetalBackend::grid_bytes(&hp_lay);
    assert!(
        peak <= bound,
        "bin_tile device_bytes ({peak}) exceeded admitted bound ({bound})"
    );
}

/// Build realistic `3C75` baseline-sorted UV arcs (`n_baselines` baselines ×
/// `n_times` consecutive 5s timestamps × `n_ch` channels on 1 plane), matching
/// `TDRW0001_calibrated.ms` (`p50=46.5`, `max=153.7` cells at `960²`).
fn realistic_3c75_slot(
    op: &MeasurementOperator,
    npol: usize,
    n_baselines: usize,
    n_times: usize,
    n_ch: usize,
    rng: &mut Rng,
) -> (SampleBuffer, Vec<LinearCubePair>, Vec<usize>) {
    let mut buf = SampleBuffer::new(npol);
    let mut pairs = Vec::with_capacity(n_baselines * n_times * n_ch);
    let mut row_starts = Vec::with_capacity(n_baselines * n_times);
    let scale = op.geometry().scale();
    let max_r = (op.geometry().grid_shape()[0] as f64) * 0.14;
    let cf = CfKey::new(0, 0);
    for b in 0..n_baselines {
        let r = 8.0 + rng.unit() * max_r;
        let theta0 = rng.unit() * std::f64::consts::TAU;
        let w0 = if b % 2 == 0 { 25.0 } else { -25.0 };
        for t in 0..n_times {
            let theta = theta0 + (t as f64) * 0.00036;
            let u0 = r * theta.cos();
            let v0 = r * theta.sin();
            row_starts.push(buf.len());
            for ch in 0..n_ch {
                let fscale = 1.0 + (ch as f64) * 0.00083;
                let u = (u0 * fscale) / scale[0];
                let v = (v0 * fscale) / scale[1];
                let spectral = (ch as f32 / n_ch.max(1) as f32) - 0.5;
                let mut vals = [Complex32::default(); 4];
                let mut wts = [0.0_f32; 4];
                for p in 0..npol {
                    vals[p] = Complex32::new(rng.signed() as f32, rng.signed() as f32);
                    wts[p] = 0.5 + (rng.unit() as f32);
                }
                buf.push(
                    Placement {
                        u,
                        v,
                        w: w0,
                        phase: 0.0,
                        plane: 0,
                        spectral,
                        cf,
                        gradient: [0.0; 2],
                        prediction_w_positive: w0 > 0.0,
                    },
                    &vals[..npol],
                    &wts[..npol],
                );
                let mut lp = LinearCubePair::default();
                let (d0, a0, pl0, cg0) =
                    LinearCubePair::pack_leg(0, 1.0 / fscale, [1.0, 0.0], cf, w0 > 0.0).unwrap();
                lp.freq_delta[0] = d0;
                lp.alpha[0] = a0;
                lp.plane[0] = pl0;
                lp.cf_group[0] = cg0;
                pairs.push(lp);
            }
        }
    }
    (buf, pairs, row_starts)
}

#[allow(clippy::too_many_arguments)]
fn run_standard_3w(
    mb: &mut MetalBackend,
    op: &MeasurementOperator,
    buf: &SampleBuffer,
    pre_locs: &[casa_imaging_operator::CellLocation],
    model: Option<&casa_imaging_operator::PreparedModelGrids>,
    acc: &mut casa_imaging_operator::GridAccumulator,
    scratch: &mut DirectFillScratch,
    iters: usize,
) -> f64 {
    let block = buf.block();
    let len = buf.len();
    let per = len.div_ceil(3);
    let t0 = Instant::now();
    for _ in 0..iters {
        let work = match model {
            Some(m) => DirectFillWork::Residual { model: m, acc },
            None => DirectFillWork::DataPsf { acc },
        };
        let mut filler = mb.begin_direct_fill(op.cf(), work, len).unwrap().unwrap();
        let mut slices = filler.slices_mut(3, scratch);
        std::thread::scope(|sc| {
            for (si, slice) in slices.iter_mut().enumerate() {
                let s = si * per;
                let e = ((si + 1) * per).min(len);
                sc.spawn(move || {
                    for (offset, &loc) in pre_locs[s..e].iter().enumerate() {
                        let idx = s + offset;
                        slice.push_standard(
                            &block.placements[idx],
                            Some(loc),
                            block.values_of(idx),
                            block.weights_of(idx),
                        );
                    }
                });
            }
        });
        drop(slices);
        filler.commit(scratch).unwrap();
    }
    mb.complete().unwrap();
    t0.elapsed().as_secs_f64()
}

#[allow(clippy::too_many_arguments)]
fn run_linear_3w(
    mb: &mut MetalBackend,
    op: &MeasurementOperator,
    buf: &SampleBuffer,
    pairs: &[LinearCubePair],
    row_starts: &[usize],
    pre_locs: &[casa_imaging_operator::CellLocation],
    model: &casa_imaging_operator::PreparedModelGrids,
    acc: &mut casa_imaging_operator::GridAccumulator,
    scratch: &mut DirectFillScratch,
    iters: usize,
) -> f64 {
    let block = buf.block();
    let len = buf.len();
    let row_count = row_starts.len();
    let per_slice = row_count.div_ceil(3);
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut filler = mb
            .begin_direct_fill(
                op.cf(),
                DirectFillWork::LinearCubeResidual { model, acc },
                len,
            )
            .unwrap()
            .unwrap();
        let mut slices = filler.slices_mut(3, scratch);
        std::thread::scope(|sc| {
            for (si, slice) in slices.iter_mut().enumerate() {
                let rs = si * per_slice;
                let re = ((si + 1) * per_slice).min(row_count);
                sc.spawn(move || {
                    for r in rs..re {
                        let s = row_starts[r];
                        let e = if r + 1 < row_count {
                            row_starts[r + 1]
                        } else {
                            len
                        };
                        slice.begin_linear_row();
                        for (offset, &loc) in pre_locs[s..e].iter().enumerate() {
                            let idx = s + offset;
                            slice.push_linear_cube(
                                &block.placements[idx],
                                Some(loc),
                                &pairs[idx],
                                block.values_of(idx),
                                block.weights_of(idx),
                            );
                        }
                    }
                });
            }
        });
        drop(slices);
        filler.commit(scratch).unwrap();
    }
    mb.complete().unwrap();
    t0.elapsed().as_secs_f64()
}

/// Milestone 3 M4 performance comparison: measure `bin_tile` vs `svd22` vs
/// `ilv46` vs planar on realistic baseline-sorted 3C75 workloads (`#60`, `#54`,
/// `#39`, `#48/#52`). Run with `--ignored --nocapture`.
#[test]
#[ignore = "Milestone 3 M4 GPU throughput benchmark for #2837 Wave 2"]
fn r12_bin_tile_vs_svd22_and_ilv46_m4_probe() {
    if !casa_imaging_metal::available() {
        return;
    }
    const TOTAL_3C75_SAMPLES: f64 = 222_590_295.0;
    let mut rng = Rng::new(0x3C75_2837);
    let n_slots = 48usize;

    // 1. #60: 8ch x 800^2 (960^2 padded, [484, 961] HP) IQUV cube
    {
        let op = make_op(
            800,
            true,
            Basis::ChannelLocal { planes: 8 },
            GridPrecision::F32,
            &CIRC_IQUV,
            &STOKES_IQUV,
        );
        let range = PlaneRange::new(0, 8);
        let (buf, pairs, row_starts) = realistic_3c75_slot(&op, 4, 12, 78, 60, &mut rng);
        let pre_locs: Vec<_> = buf
            .block()
            .placements
            .iter()
            .map(|pl| op.geometry().locate(pl.u, pl.v, 100))
            .collect();
        let model = op
            .prepare_model_half_plane(&random_model(&op, range, &mut rng), ModelPrescale::Unit)
            .unwrap();
        let acc_lay = op.accumulator_layout_half_plane(range, None, ModeSet::DATA);
        let dp_lay = op.accumulator_layout_half_plane(range, None, ModeSet::DATA_PSF);
        let scale = TOTAL_3C75_SAMPLES / (n_slots as f64 * buf.len() as f64);

        for bin_on in [false, true] {
            let mut mb = MetalBackend::new(op.cf(), true)
                .unwrap()
                .with_tuning(planar_tuning())
                .with_bin_tile(bin_on)
                .with_deferred_grid_completion();
            let mut acc = MetalBackend::accumulator(acc_lay.clone()).unwrap();
            let mut dp_acc = MetalBackend::accumulator(dp_lay.clone()).unwrap();
            let mut scratch = DirectFillScratch::new();
            let _ = run_linear_3w(
                &mut mb,
                &op,
                &buf,
                &pairs,
                &row_starts,
                &pre_locs,
                &model,
                &mut acc,
                &mut scratch,
                2,
            );
            let dt = run_linear_3w(
                &mut mb,
                &op,
                &buf,
                &pairs,
                &row_starts,
                &pre_locs,
                &model,
                &mut acc,
                &mut scratch,
                n_slots,
            );
            println!(
                "#60 LinearCube (3w DF+GPU) bin_tile={bin_on:<5}: {:6.2}s/cycle",
                dt * scale
            );
            let _ = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                None,
                &mut dp_acc,
                &mut scratch,
                2,
            );
            let dt = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                None,
                &mut dp_acc,
                &mut scratch,
                n_slots,
            );
            println!(
                "#60 SpreadDataPsf (3w DF+GPU) bin_tile={bin_on:<5}: {:6.2}s/cycle",
                dt * scale
            );
        }
    }

    // 2. #54 (800^2 HP IQUV t2), #39 (480^2 HP IQUV t2), #48 (480^2 HP I t2)
    let mfs_cases: &[(&str, usize, &[Correlation], &[PolarizationCoordinate])] = &[
        ("#54_800_IQUV_t2", 800, &CIRC_IQUV, &STOKES_IQUV),
        ("#39_480_IQUV_t2", 480, &CIRC_IQUV, &STOKES_IQUV),
        ("#48_480_I_t2   ", 480, &[Correlation::RR], &STOKES_I),
    ];
    for &(name, side, corrs, req) in mfs_cases {
        let op = make_op(
            side,
            true,
            Basis::Taylor {
                terms: 2,
                reference_hz: 3.0e9,
            },
            GridPrecision::F32,
            corrs,
            req,
        );
        let range = PlaneRange::single(0);
        let (buf, _, _) = realistic_3c75_slot(&op, corrs.len(), 12, 78, 60, &mut rng);
        let pre_locs: Vec<_> = buf
            .block()
            .placements
            .iter()
            .map(|pl| op.geometry().locate(pl.u, pl.v, 100))
            .collect();
        let model = op
            .prepare_model_half_plane(&random_model(&op, range, &mut rng), ModelPrescale::Unit)
            .unwrap();
        let dp_lay = op.accumulator_layout_half_plane(range, None, ModeSet::DATA_PSF);
        let res_lay = op.accumulator_layout_half_plane(range, None, ModeSet::DATA);
        let scale = TOTAL_3C75_SAMPLES / (n_slots as f64 * buf.len() as f64);

        for (mode_label, tuning, bin_on) in [
            ("default(svd22/ilv46)", MetalTuning::default(), false),
            ("bin_tile(planar)    ", planar_tuning(), true),
        ] {
            let mut mb = MetalBackend::new(op.cf(), true)
                .unwrap()
                .with_tuning(tuning)
                .with_bin_tile(bin_on)
                .with_deferred_grid_completion();
            let mut dp_acc = MetalBackend::accumulator(dp_lay.clone()).unwrap();
            let mut res_acc = MetalBackend::accumulator(res_lay.clone()).unwrap();
            let mut scratch = DirectFillScratch::new();
            let _ = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                None,
                &mut dp_acc,
                &mut scratch,
                2,
            );
            let dt = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                None,
                &mut dp_acc,
                &mut scratch,
                n_slots,
            );
            println!(
                "{name} DataPsf  (3w DF+GPU) [{mode_label}]: {:6.2}s/cycle",
                dt * scale
            );
            let _ = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                Some(&model),
                &mut res_acc,
                &mut scratch,
                2,
            );
            let dt = run_standard_3w(
                &mut mb,
                &op,
                &buf,
                &pre_locs,
                Some(&model),
                &mut res_acc,
                &mut scratch,
                n_slots,
            );
            println!(
                "{name} Residual (3w DF+GPU) [{mode_label}]: {:6.2}s/cycle",
                dt * scale
            );
        }
    }
}
