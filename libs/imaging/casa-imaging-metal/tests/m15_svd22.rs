// SPDX-License-Identifier: LGPL-3.0-or-later
//! M15 Wave 1B tests for symmetric `M = 22` Eckart–Young Spheroidal SVD
//! accumulation, GPU `2d` post-convolution, memory counting law, and fallback.

use casa_core::Correlation;
use casa_imaging_metal::{DirectFillScratch, DirectFillWork, MetalBackend, MetalTuning};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CfKey, CpuBackend, EY21_MODES, GridBackend, GridGeometry, GridPadding, GridPrecision,
    GridScalar, ImageExtent, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane,
    ModelPrescale, Placement, PlaneRange, PolarizationRouting, SPHEROIDAL_OVERSAMPLING,
    SPHEROIDAL_SUPPORT, SPHEROIDAL_SVD_EY21_MODES, SPHEROIDAL_SVD_RANK, SampleBuffer, Spheroidal,
    SpheroidalSvd, Work,
};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u32(&mut self) -> u32 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 32) as u32
    }

    fn signed(&mut self) -> f64 {
        (f64::from(self.next_u32()) / f64::from(u32::MAX)) * 2.0 - 1.0
    }

    fn unit(&mut self) -> f64 {
        f64::from(self.next_u32()) / f64::from(u32::MAX)
    }
}

fn iquv_routing() -> PolarizationRouting {
    PolarizationRouting::compile(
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
    .unwrap()
}

fn make_sph_op(side: usize, basis: Basis, precision: GridPrecision) -> MeasurementOperator {
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    MeasurementOperator::new(geom, basis, routing, Box::new(cf), precision)
}

fn make_samples(side: usize, count: usize, planes: u32, seed: u64, scale: f32) -> SampleBuffer {
    let mut rng = Rng::new(seed);
    let inc = 1e-4_f64;
    let cell_uv = 1.0 / (side as f64 * inc);
    let span = (side as f64 * 0.36) * cell_uv;
    let mut buf = SampleBuffer::new(4);
    for i in 0..count {
        let u = rng.signed() * span;
        let v = rng.signed() * span;
        let w = if rng.unit() > 0.5 { 5.0 } else { -5.0 };
        let values = [0; 4]
            .map(|_| Complex32::new(rng.signed() as f32 * scale, rng.signed() as f32 * scale));
        let weights = [0; 4].map(|_| (rng.unit() as f32 + 0.25) * scale.min(4.0));
        buf.push(
            Placement {
                u,
                v,
                w,
                phase: rng.signed() * 0.5,
                plane: (i as u32) % planes,
                spectral: rng.signed() as f32 * 0.2,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
                prediction_w_positive: w > 0.0,
            },
            &values,
            &weights,
        );
    }
    buf
}

fn error_metrics(actual: &[Complex32], expected: &[Complex32]) -> (f64, f64) {
    assert_eq!(actual.len(), expected.len());
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        assert!(a.re.is_finite() && a.im.is_finite(), "non-finite {a:?}");
        let dr = f64::from(a.re) - f64::from(e.re);
        let di = f64::from(a.im) - f64::from(e.im);
        let d2 = dr * dr + di * di;
        let r2 = f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        err_sq += d2;
        ref_sq += r2;
        max_err = max_err.max(d2.sqrt());
        peak = peak.max(r2.sqrt());
    }
    let nrms = if ref_sq > 0.0 {
        (err_sq / ref_sq).sqrt()
    } else {
        err_sq.sqrt()
    };
    (nrms, max_err / peak.max(1.0))
}

fn m22_modes() -> [(usize, usize); 22] {
    let mut out = [(0, 0); 22];
    out[..SPHEROIDAL_SVD_EY21_MODES].copy_from_slice(&EY21_MODES);
    out[SPHEROIDAL_SVD_EY21_MODES] = (4, 2);
    out
}

/// Exact CPU reference for direct `M = 22` scatter followed by `7×7` synthesis.
fn direct_m22_reference(
    op: &MeasurementOperator,
    block: &casa_imaging_operator::SampleBlock<'_>,
    layout: &casa_imaging_operator::AccumulatorLayout,
    psf: bool,
) -> Vec<Complex32> {
    let svd = SpheroidalSvd::compute();
    let u = svd.u_f32();
    let sigma = svd.singular_values();
    let basis = svd.basis_taps();
    let modes = m22_modes();
    let [nx, ny] = layout.tile().shape;
    let cx = (op.geometry().grid_shape()[0] / 2) as i64;
    let gpols = layout.pols();
    let terms = layout.terms();
    let tile_cells = nx * ny;
    let mut out = vec![Complex64::default(); layout.cells()];
    let mut weights_m = [0.0_f64; 22];
    let os = SPHEROIDAL_OVERSAMPLING;
    let sup = SPHEROIDAL_SUPPORT as usize;
    let half = [3_u16, 3_u16];
    for i in 0..block.len() {
        let pl = &block.placements[i];
        let mut loc = op.geometry().locate(pl.u, pl.v, os);
        if !op.geometry().fits(loc, half) {
            continue;
        }
        let reflect = layout.is_half_plane() && loc.x < cx;
        if reflect {
            let two_fc = 2 * casa_imaging_operator::CellLocation::fine_centre(os);
            loc.x = op.geometry().grid_shape()[0] as i64 - loc.x;
            loc.y = op.geometry().grid_shape()[1] as i64 - loc.y;
            loc.ox = two_fc - loc.ox;
            loc.oy = two_fc - loc.oy;
        }
        let ax = (loc.x - layout.tile().origin[0] as i64) as isize;
        let ay = (loc.y - layout.tile().origin[1] as i64) as isize;
        for (m, &(r, c)) in modes.iter().enumerate() {
            let wy = f64::from(u[usize::from(loc.oy)][r]) * sigma[r];
            let wx = f64::from(u[usize::from(loc.ox)][c]) * sigma[c];
            weights_m[m] = wy * wx;
        }
        let routes = op.cf().mueller().table(pl.w > 0.0, false);
        let conj_partner = op.cf().mueller().conj_partner();
        let vals = block.values_of(i);
        let wts = block.weights_of(i);
        for (gpol, row) in routes.iter().enumerate() {
            let mut dsum = Complex64::default();
            let mut psum = 0.0_f64;
            let mut any = false;
            for (vpol, slot) in row.iter().enumerate() {
                if slot.is_some() && wts[vpol] != 0.0 {
                    let v = vals[vpol];
                    dsum += Complex64::new(f64::from(v.re), f64::from(v.im));
                    psum += f64::from(wts[vpol]);
                    any = true;
                }
            }
            if !any {
                continue;
            }
            let dst_gpol = if reflect {
                dsum = dsum.conj();
                usize::from(conj_partner[gpol])
            } else {
                gpol
            };
            let d_terms = if psf { 2 } else { terms };
            for dy in 0..sup {
                let y = (ay - 3 + dy as isize) as usize;
                for dx in 0..sup {
                    let x = (ax - 3 + dx as isize) as usize;
                    let mut tap = 0.0_f64;
                    for (m, &(r, c)) in modes.iter().enumerate() {
                        tap += weights_m[m] * f64::from(basis[r][dy]) * f64::from(basis[c][dx]);
                    }
                    let cell = y * nx + x;
                    let mut pw = 1.0_f64;
                    for t in 0..d_terms {
                        let b = ((pl.plane as usize) * gpols + dst_gpol) * terms + t;
                        out[b * tile_cells + cell] += dsum * (tap * pw);
                        pw *= f64::from(pl.spectral);
                    }
                    if psf {
                        let mut ppw = 1.0_f64;
                        for t in 2..5 {
                            let b = ((pl.plane as usize) * gpols + dst_gpol) * terms + t;
                            out[b * tile_cells + cell] += Complex64::new(psum * (tap * ppw), 0.0);
                            ppw *= f64::from(pl.spectral);
                        }
                    }
                }
            }
        }
    }
    out.into_iter()
        .map(|c| Complex32::new(c.re as f32, c.im as f32))
        .collect()
}

#[test]
fn m15_svd22_mode_set_symmetry_and_2d_image_nrms() {
    let modes = m22_modes();
    // Exact x/y symmetry and uniqueness across all 22 modes.
    for (i, &(r, c)) in modes.iter().enumerate() {
        assert!(r < SPHEROIDAL_SVD_RANK && c < SPHEROIDAL_SVD_RANK);
        assert!(modes.contains(&(c, r)), "missing symmetric twin ({c}, {r})");
        assert!(
            !modes[i + 1..].contains(&(r, c)),
            "duplicate mode ({r}, {c})"
        );
    }

    // Compute exact 2D 1/grdsf-corrected image-domain nRMS for M=22 over [-1/1.2, +1/1.2]^2.
    let svd = SpheroidalSvd::compute();
    let op = make_sph_op(64, Basis::Constant, GridPrecision::F64);
    let mut hold = casa_imaging_operator::CellHold::new();
    let casa_imaging_operator::TapLayout::SeparableReal { rows, .. } =
        op.cf().taps(CfKey::default(), &mut hold)
    else {
        panic!("expected separable spheroidal");
    };
    let nu_max = 1.0 / 1.2_f64;
    let pts = 33_usize;
    let b_resp: Vec<Vec<(f64, f64)>> = (0..SPHEROIDAL_SVD_RANK)
        .map(|r| {
            let bt = svd.basis_taps()[r].map(f64::from);
            (0..pts)
                .map(|k| {
                    let nu = -nu_max + 2.0 * nu_max * k as f64 / (pts - 1) as f64;
                    let (mut re, mut im) = (0.0_f64, 0.0_f64);
                    for (t, &w) in bt.iter().enumerate() {
                        let (s, c) =
                            (-std::f64::consts::TAU * 0.5 * nu * (t as f64 - 3.0)).sin_cos();
                        re += w * c;
                        im += w * s;
                    }
                    (re, im)
                })
                .collect()
        })
        .collect();
    let offs: Vec<usize> = (0..=100).step_by(5).collect();
    let exact_r: Vec<Vec<(f64, f64)>> = offs
        .iter()
        .map(|&o| {
            let off = (o as f64 - 50.0) / 100.0;
            (0..pts)
                .map(|k| {
                    let nu = -nu_max + 2.0 * nu_max * k as f64 / (pts - 1) as f64;
                    let (mut re, mut im) = (0.0_f64, 0.0_f64);
                    for t in 0..7 {
                        let w = f64::from(rows[o * 7 + t]);
                        let (s, c) = (-std::f64::consts::TAU * 0.5 * nu * ((t as f64 - 3.0) + off))
                            .sin_cos();
                        re += w * c;
                        im += w * s;
                    }
                    (re, im)
                })
                .collect()
        })
        .collect();
    // Apply exact 1/grdsf(nu) weight at each grid coordinate.
    let inv_grdsf: Vec<f64> = (0..pts)
        .map(|k| {
            let nu = (-nu_max + 2.0 * nu_max * k as f64 / (pts - 1) as f64).abs();
            // Sample `op.cf().image_correction()` at nearest pixel for zero duplication.
            let idx = ((nu * 32.0).round() as usize).min(32);
            op.cf().image_correction().x()[32 + idx]
        })
        .collect();
    let (mut err_sq, mut ref_sq) = (0.0_f64, 0.0_f64);
    for (ix, &ox) in offs.iter().enumerate() {
        let off_x = (ox as f64 - 50.0) / 100.0;
        for (iy, &oy) in offs.iter().step_by(2).enumerate() {
            let off_y = (oy as f64 - 50.0) / 100.0;
            let u_tbl = svd.u_f32();
            let sig = svd.singular_values();
            let w22: [f64; 22] = modes
                .map(|(r, c)| f64::from(u_tbl[oy][r]) * sig[r] * f64::from(u_tbl[ox][c]) * sig[c]);
            for u in 0..pts {
                let nux = -nu_max + 2.0 * nu_max * u as f64 / (pts - 1) as f64;
                let xe = exact_r[ix][u];
                for v in 0..pts {
                    let nuy = -nu_max + 2.0 * nu_max * v as f64 / (pts - 1) as f64;
                    let ye = exact_r[iy * 2][v];
                    let g = inv_grdsf[u] * inv_grdsf[v];
                    let er = (xe.0 * ye.0 - xe.1 * ye.1) * g;
                    let ei = (xe.0 * ye.1 + xe.1 * ye.0) * g;
                    let (mut ar, mut ai) = (0.0_f64, 0.0_f64);
                    for (m, &(r, c)) in modes.iter().enumerate() {
                        let w = w22[m];
                        let bx = b_resp[c][u];
                        let by = b_resp[r][v];
                        ar += w * (bx.0 * by.0 - bx.1 * by.1);
                        ai += w * (bx.0 * by.1 + bx.1 * by.0);
                    }
                    let (ps, pc) =
                        (-std::f64::consts::TAU * 0.5 * (nux * off_x + nuy * off_y)).sin_cos();
                    let apr = (ar * pc - ai * ps) * g;
                    let api = (ar * ps + ai * pc) * g;
                    err_sq += (apr - er).powi(2) + (api - ei).powi(2);
                    ref_sq += er * er + ei * ei;
                }
            }
        }
    }
    let nrms_2d = (err_sq / ref_sq).sqrt();
    assert!(nrms_2d <= 4.0e-4, "M=22 2D image nRMS={nrms_2d:.4e} > 4e-4");
}

#[test]
fn m15_svd22_gpu_parity_data_psf_rescale_deferred_half_plane_and_fallback() {
    if !casa_imaging_metal::available() {
        return;
    }
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let f32_op = make_sph_op(72, taylor2, GridPrecision::F32);
    let f64_op = make_sph_op(72, taylor2, GridPrecision::F64);
    let b1 = make_samples(72, 1_200, 1, 17, 1.0);
    let b2 = make_samples(72, 1_200, 1, 29, 256.0); // forces SVD22 exponent bump & rescale
    let mut cpu = CpuBackend::new();

    for half_plane in [false, true] {
        let layout = if half_plane {
            f32_op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF)
        } else {
            f32_op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF)
        };
        let mut cpu_acc = if half_plane {
            f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF)
        } else {
            f64_op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF)
        };
        for b in [&b1, &b2] {
            for mode in [Mode::Data, Mode::Psf] {
                cpu.apply(
                    &b.block(),
                    f64_op.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut cpu_acc,
                    },
                )
                .unwrap();
            }
        }
        let mut m_svd = MetalBackend::new(f32_op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                svd_min_cells: 0,
                ..MetalTuning::default()
            });
        let before = casa_imaging_metal::device_bytes();
        let mut acc_svd = MetalBackend::accumulator(layout.clone()).unwrap();
        let base_bytes = casa_imaging_metal::device_bytes();
        m_svd
            .apply_data_and_psf_parts(&[b1.block()], f32_op.cf(), &mut acc_svd, None)
            .unwrap();
        let expected_lo_bytes =
            (layout.tile().shape[0] * layout.tile().shape[1] * 28 * 22 * 4) as u64;
        let expected_svd_bytes = expected_lo_bytes + ((1_u64 << 22) * 8 + 16);
        let peak_delta = casa_imaging_metal::device_bytes() - base_bytes;
        assert!(
            peak_delta >= expected_svd_bytes,
            "hp={half_plane}: svd22 buffers ({expected_svd_bytes} B) not charged in device_bytes ({peak_delta} B)"
        );
        m_svd
            .apply_data_and_psf_parts(&[b2.block()], f32_op.cf(), &mut acc_svd, None)
            .unwrap();
        m_svd.complete().unwrap();

        let (nrms_cpu, _) = crate::common::comparison::grid_error_vs_f64(
            GridScalar::cells(acc_svd.storage()),
            f64::cells(cpu_acc.storage()),
        );
        assert!(
            nrms_cpu <= 5.0e-4,
            "hp={half_plane} svd22 vs f64 nrms={nrms_cpu:.3e}"
        );
        let ref_m22_b1 = direct_m22_reference(&f32_op, &b1.block(), &layout, true);
        let ref_m22_b2 = direct_m22_reference(&f32_op, &b2.block(), &layout, true);
        let ref_m22: Vec<Complex32> = ref_m22_b1
            .iter()
            .zip(&ref_m22_b2)
            .map(|(a, b)| a + b)
            .collect();
        let (nrms_m22, _) = error_metrics(GridScalar::cells(acc_svd.storage()), &ref_m22);
        assert!(
            nrms_m22 <= 1.0e-5,
            "hp={half_plane} svd22 vs direct M=22 nrms={nrms_m22:.3e}"
        );

        // Verify exact sumwt bits match CPU.
        for (a, e) in acc_svd.sumwt().iter().zip(cpu_acc.sumwt()) {
            assert!((a - e).abs() <= 1.0e-12 * e.abs().max(1.0));
        }

        // Deferred CPU publish fallback (`publish_svd_cpu`).
        let mut def_m = MetalBackend::new(f32_op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                svd_min_cells: 0,
                ..MetalTuning::default()
            })
            .with_deferred_grid_completion();
        let mut def_acc = MetalBackend::accumulator(layout.clone()).unwrap();
        def_m
            .apply_data_and_psf_parts(&[b1.block()], f32_op.cf(), &mut def_acc, None)
            .unwrap();
        let (def_nrms, _) = error_metrics(GridScalar::cells(def_acc.storage()), &ref_m22_b1);
        assert!(
            def_nrms <= 1.0e-5,
            "hp={half_plane} svd22 deferred CPU publish nrms={def_nrms:.3e}"
        );
        drop(def_acc);
        drop(def_m);

        // `reset_accumulators` must release SVD buffers cleanly.
        m_svd
            .reset_accumulators(std::slice::from_mut(&mut acc_svd))
            .unwrap();
        let after_reset = casa_imaging_metal::device_bytes() - base_bytes;
        assert!(
            after_reset < expected_svd_bytes,
            "hp={half_plane}: reset_accumulators did not drop svd22 buffers ({after_reset} B)"
        );

        // Non-finite fallback cleanly exits svd22 to TwoSum and stays finite.
        m_svd
            .apply_data_and_psf_parts(&[b1.block()], f32_op.cf(), &mut acc_svd, None)
            .unwrap();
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
        m_svd
            .apply_parts(
                &[extreme.block()],
                f32_op.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut acc_svd,
                },
            )
            .unwrap();
        m_svd.complete().unwrap();
        let after_exit = casa_imaging_metal::device_bytes() - base_bytes;
        assert!(
            after_exit < expected_svd_bytes,
            "hp={half_plane}: exit_svd_to_twosum did not free svd22 buffers ({after_exit} B)"
        );
        assert!(
            <f32 as GridScalar>::cells(acc_svd.storage())
                .iter()
                .all(|c| c.re.is_finite() && c.im.is_finite())
        );

        // `enable_svd_spheroidal = false` matches CPU within exact 7x7 tolerance.
        let mut off_m = MetalBackend::new(f32_op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                enable_svd_spheroidal: false,
                ..MetalTuning::default()
            });
        let mut off_acc = MetalBackend::accumulator(layout).unwrap();
        for b in [&b1, &b2] {
            off_m
                .apply_data_and_psf_parts(&[b.block()], f32_op.cf(), &mut off_acc, None)
                .unwrap();
        }
        off_m.complete().unwrap();
        let (off_nrms, _) = crate::common::comparison::grid_error_vs_f64(
            GridScalar::cells(off_acc.storage()),
            f64::cells(cpu_acc.storage()),
        );
        assert!(
            off_nrms <= 1.0e-5,
            "hp={half_plane} svd22=false vs f64 nrms={off_nrms:.3e}"
        );
        let _ = before;
    }
}

#[test]
fn m15_svd22_residual_and_linear_cube_residual_parity_and_direct_fill() {
    if !casa_imaging_metal::available() {
        return;
    }
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [32, 32],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let op = MeasurementOperator::new(
        geom,
        Basis::ChannelLocal { planes: 2 },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let planes = PlaneRange::new(0, 2);
    let model_img = ModelImages {
        first_plane: 0,
        planes: (0..2)
            .map(|p| ModelPlane {
                images: (0..4)
                    .map(|g| {
                        Array2::from_shape_fn((64, 64), |(y, x)| {
                            if x == 32 && y == 32 {
                                (p * 4 + g + 1) as f32 * 0.25
                            } else {
                                0.0
                            }
                        })
                    })
                    .collect(),
            })
            .collect(),
    };
    let model = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
    let base = make_samples(64, 800, 2, 808, 1.5);
    let blk = base.block();
    let mut lc_samples = SampleBuffer::new(4);
    for i in 0..blk.len() {
        let mut p = blk.placements[i];
        p.spectral = 0.0;
        lc_samples.push(p, blk.values_of(i), blk.weights_of(i));
    }
    let lc_blk = lc_samples.block();
    let pairs: Vec<casa_imaging_metal::LinearCubePair> = (0..lc_blk.len())
        .map(|i| {
            let (d0, a0, p0, c0) = casa_imaging_metal::LinearCubePair::pack_leg(
                0,
                0.995,
                [0.6, 0.1],
                CfKey::new(0, 0),
                lc_blk.placements[i].w > 0.0,
            )
            .unwrap();
            let (d1, a1, p1, c1) = casa_imaging_metal::LinearCubePair::pack_leg(
                1,
                1.004,
                [0.4, -0.05],
                CfKey::new(0, 0),
                lc_blk.placements[i].w > 0.0,
            )
            .unwrap();
            casa_imaging_metal::LinearCubePair {
                freq_delta: [d0, d1],
                alpha: [a0, a1],
                plane: [p0, p1],
                cf_group: [c0, c1],
            }
        })
        .collect();
    let layout = op.accumulator_layout(planes, None, ModeSet::DATA);
    let mut ref_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        });
    let mut ref_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    ref_m
        .linear_cube_residual(&[lc_blk], &[&pairs], op.cf(), &model, &mut ref_acc, None)
        .unwrap();
    ref_m.complete().unwrap();

    let mut svd_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            svd_min_cells: 0,
            ..MetalTuning::default()
        });
    let mut svd_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    svd_m
        .linear_cube_residual(&[lc_blk], &[&pairs], op.cf(), &model, &mut svd_acc, None)
        .unwrap();
    svd_m.complete().unwrap();

    let (nrms_lc, _) = error_metrics(
        GridScalar::cells(svd_acc.storage()),
        GridScalar::cells(ref_acc.storage()),
    );
    assert!(
        nrms_lc <= 5.0e-4,
        "svd22 linear_cube vs ref nrms={nrms_lc:.3e}"
    );

    // DirectRingFiller LinearCubeResidual with svd22=true matches fill() svd22=true.
    let mut dir_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            svd_min_cells: 0,
            ..MetalTuning::default()
        });
    let mut dir_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut scratch = DirectFillScratch::new();
    let mut filler = dir_m
        .begin_direct_fill(
            op.cf(),
            DirectFillWork::LinearCubeResidual {
                model: &model,
                acc: &mut dir_acc,
            },
            lc_blk.len(),
        )
        .unwrap()
        .unwrap();
    let os = filler.adjoint_oversampling();
    let geom = op.geometry();
    let mut slices = filler.slices_mut(4, &mut scratch);
    let mut cursor = 0_usize;
    let ranges: Vec<_> = slices
        .iter()
        .map(|sl| {
            let start = cursor;
            let end = (cursor + sl.capacity()).min(lc_blk.len());
            cursor = end;
            start..end
        })
        .collect();
    std::thread::scope(|s| {
        for (slice, range) in slices.iter_mut().zip(ranges) {
            let pairs_ref = &pairs;
            s.spawn(move || {
                for i in range {
                    let p = &lc_blk.placements[i];
                    let loc = geom.locate(p.u, p.v, os);
                    let _ = slice.push_linear_cube(
                        p,
                        Some(loc),
                        &pairs_ref[i],
                        lc_blk.values_of(i),
                        lc_blk.weights_of(i),
                    );
                }
            });
        }
    });
    drop(slices);
    filler.commit(&mut scratch).unwrap();
    dir_m.complete().unwrap();
    let (nrms_dir, _) = error_metrics(
        GridScalar::cells(dir_acc.storage()),
        GridScalar::cells(svd_acc.storage()),
    );
    assert!(
        nrms_dir <= 1.0e-5,
        "DirectRingFiller svd22 linear_cube vs fill() svd22 nrms={nrms_dir:.3e}"
    );
}

#[test]
fn m15_svd22_residual_and_off_grid_parity() {
    if !casa_imaging_metal::available() {
        return;
    }
    // Verify Residual (standalone, gpols=4, terms=2) matches svd22=false within 5e-4.
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let r_op = make_sph_op(64, taylor2, GridPrecision::F32);
    let r_model_img = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: (0..8)
                .map(|k| {
                    Array2::from_shape_fn((64, 64), |(y, x)| {
                        if x == 32 && y == 32 {
                            (k + 1) as f32 * 0.25
                        } else {
                            0.0
                        }
                    })
                })
                .collect(),
        }],
    };
    let r_model = r_op
        .prepare_model(&r_model_img, ModelPrescale::Unit)
        .unwrap();
    let r_samples = make_samples(64, 800, 1, 909, 1.5);
    let r_layout = r_op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let mut r_off = MetalBackend::new(r_op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        });
    let mut r_off_acc = MetalBackend::accumulator(r_layout.clone()).unwrap();
    r_off
        .apply(
            &r_samples.block(),
            r_op.cf(),
            Work::ResidualGrid {
                model: &r_model,
                acc: &mut r_off_acc,
                residual_out: None,
            },
        )
        .unwrap();
    r_off.complete().unwrap();

    let mut r_svd = MetalBackend::new(r_op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            svd_min_cells: 0,
            ..MetalTuning::default()
        });
    let mut r_svd_acc = MetalBackend::accumulator(r_layout).unwrap();
    r_svd
        .apply(
            &r_samples.block(),
            r_op.cf(),
            Work::ResidualGrid {
                model: &r_model,
                acc: &mut r_svd_acc,
                residual_out: None,
            },
        )
        .unwrap();
    r_svd.complete().unwrap();
    let (nrms_res, _) = error_metrics(
        GridScalar::cells(r_svd_acc.storage()),
        GridScalar::cells(r_off_acc.storage()),
    );
    assert!(
        nrms_res <= 5.0e-4,
        "svd22 residual vs off nrms={nrms_res:.3e}"
    );

    // Off-grid samples must be skipped cleanly by svd22 (never dumped onto cell (3, 3)).
    let mut og_samples = make_samples(64, 400, 1, 1234, 1.0);
    let cell_uv = 1.0 / (64.0 * 1e-4_f64);
    for &(u, v) in &[(100.0 * cell_uv, 0.0), (0.0, -100.0 * cell_uv)] {
        og_samples.push(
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
            &[Complex32::new(1.0e4, -1.0e4); 4],
            &[1.0; 4],
        );
    }
    let og_layout = r_op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut og_svd_acc = MetalBackend::accumulator(og_layout.clone()).unwrap();
    let mut og_off_acc = MetalBackend::accumulator(og_layout).unwrap();
    r_svd
        .apply_data_and_psf_parts(&[og_samples.block()], r_op.cf(), &mut og_svd_acc, None)
        .unwrap();
    r_svd.complete().unwrap();
    r_off
        .apply_data_and_psf_parts(&[og_samples.block()], r_op.cf(), &mut og_off_acc, None)
        .unwrap();
    r_off.complete().unwrap();
    let (nrms_og, _) = error_metrics(
        GridScalar::cells(og_svd_acc.storage()),
        GridScalar::cells(og_off_acc.storage()),
    );
    assert!(
        nrms_og <= 5.0e-4,
        "svd22 off-grid DataPsf nrms={nrms_og:.3e}"
    );
}

fn assert_dense_1_cap_gates(hi_hash_bytes: u64) {
    let op_576_c = make_sph_op(576, Basis::Constant, GridPrecision::F32);
    let b_576_c = make_samples(576, 64, 1, 11, 1.0);
    let layout_576_c = op_576_c.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let mut m_576_c = MetalBackend::new(op_576_c.cf(), false).unwrap();
    let mut acc_576_c = MetalBackend::accumulator(layout_576_c).unwrap();
    let base_576_c = casa_imaging_metal::device_bytes();
    m_576_c
        .apply_parts(
            &[b_576_c.block()],
            op_576_c.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc_576_c,
            },
        )
        .unwrap();
    m_576_c.complete().unwrap();
    let lo_576_c = 576_u64 * 576 * 8 * 22 * 4;
    let delta_576_c = casa_imaging_metal::device_bytes().saturating_sub(base_576_c);
    assert!(
        delta_576_c >= lo_576_c + hi_hash_bytes && delta_576_c < 2 * lo_576_c,
        "576x576 Dense{{terms:1}} delta={delta_576_c} expected in [{}..{})",
        lo_576_c + hi_hash_bytes,
        2 * lo_576_c
    );
    drop(acc_576_c);
    drop(m_576_c);

    let op_960_8 = make_sph_op(960, Basis::ChannelLocal { planes: 8 }, GridPrecision::F32);
    let layout_960_8 =
        op_960_8.accumulator_layout_half_plane(PlaneRange::new(0, 8), None, ModeSet::DATA);
    assert_eq!(
        casa_imaging_metal::svd22_extra_bytes(op_960_8.cf(), &layout_960_8, MetalTuning::default()),
        0,
        "8ch x 960^2 half-plane svd_lo (~2.44 GiB) exceeds 2 GiB cap and must decline svd22"
    );
    let layout_960_4 =
        op_960_8.accumulator_layout_half_plane(PlaneRange::new(0, 4), None, ModeSet::DATA);
    assert!(
        casa_imaging_metal::svd22_extra_bytes(op_960_8.cf(), &layout_960_4, MetalTuning::default())
            > (1_u64 << 30),
        "4ch x 960^2 half-plane wave (~1.22 GiB <= 2 GiB) must admit svd22"
    );
}

#[test]
fn m15_svd22_min_cells_gate_and_sparse_hi_forced_carries() {
    if !casa_imaging_metal::available() {
        return;
    }
    let hi_hash_bytes = (1_u64 << 22) * 8 + 16;

    // 1. Default MetalTuning skips svd22 on 300x300 (3c286 regression gate).
    let op_300 = make_sph_op(300, Basis::Constant, GridPrecision::F32);
    let b_300 = make_samples(300, 64, 1, 7, 1.0);
    let layout_300 = op_300.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let mut m_300 = MetalBackend::new(op_300.cf(), false).unwrap();
    let mut acc_300 = MetalBackend::accumulator(layout_300).unwrap();
    let base_300 = casa_imaging_metal::device_bytes();
    m_300
        .apply_parts(
            &[b_300.block()],
            op_300.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc_300,
            },
        )
        .unwrap();
    m_300.complete().unwrap();
    let delta_300 = casa_imaging_metal::device_bytes().saturating_sub(base_300);
    assert!(
        delta_300 < hi_hash_bytes,
        "300x300 unexpectedly allocated svd22 buffers ({delta_300} B)"
    );
    drop(acc_300);
    drop(m_300);

    // 2. Default MetalTuning admits Dense{terms:1} bounded by the 2 GiB
    //    `svd_lo` cap (#2837) and activates Ilv28 on 576x576 Taylor2 Data+PSF.
    assert_dense_1_cap_gates(hi_hash_bytes);

    let op_576 = make_sph_op(
        576,
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
        GridPrecision::F32,
    );
    let b_576 = make_samples(576, 64, 1, 11, 1.0);
    let layout_576 = op_576.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut m_576 = MetalBackend::new(op_576.cf(), false).unwrap();
    let mut acc_576 = MetalBackend::accumulator(layout_576).unwrap();
    let base_576 = casa_imaging_metal::device_bytes();
    m_576
        .apply_data_and_psf_parts(&[b_576.block()], op_576.cf(), &mut acc_576, None)
        .unwrap();
    m_576.complete().unwrap();
    let lo_576 = 576_u64 * 576 * 28 * 22 * 4;
    let delta_576 = casa_imaging_metal::device_bytes().saturating_sub(base_576);
    assert!(
        delta_576 >= lo_576 + hi_hash_bytes && delta_576 < 2 * lo_576,
        "576x576 Ilv28 delta={delta_576} expected in [{}..{})",
        lo_576 + hi_hash_bytes,
        2 * lo_576
    );
    drop(acc_576);
    drop(m_576);

    // 3. Forced positive & negative signed i32 wraps + rescale + deferred CPU publish + exit.
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let op = make_sph_op(64, taylor2, GridPrecision::F32);
    let cell_uv = 1.0 / (64.0 * 1e-4_f64);
    let make_hotspot = |amp: f32| {
        let mut buf = SampleBuffer::new(4);
        for _ in 0..16 {
            buf.push(
                Placement {
                    u: 0.0,
                    v: 0.0,
                    w: 0.0,
                    phase: 0.0,
                    plane: 0,
                    spectral: 0.1,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(amp, -amp); 4],
                &[amp.abs(); 4],
            );
            buf.push(
                Placement {
                    u: 8.0 * cell_uv,
                    v: -6.0 * cell_uv,
                    w: 0.0,
                    phase: 0.0,
                    plane: 0,
                    spectral: -0.1,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(-amp, amp); 4],
                &[amp.abs(); 4],
            );
        }
        buf
    };
    let b1 = make_hotspot(100.0);
    let b2 = make_hotspot(25_600.0);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let ref_b1 = direct_m22_reference(&op, &b1.block(), &layout, true);
    let ref_b2 = direct_m22_reference(&op, &b2.block(), &layout, true);
    let ref_both: Vec<Complex32> = ref_b1.iter().zip(&ref_b2).map(|(a, b)| a + b).collect();

    let mut m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            svd_min_cells: 0,
            ..MetalTuning::default()
        });
    let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
    let base = casa_imaging_metal::device_bytes();
    m.apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut acc, None)
        .unwrap();
    m.complete().unwrap();
    let (nrms_b1, _) = error_metrics(GridScalar::cells(acc.storage()), &ref_b1);
    assert!(nrms_b1 <= 1.0e-5, "forced-carry b1 nrms={nrms_b1:.3e}");

    // Second wave bumps exp by 8 bits -> rescale_svd22_block + sparse hi fixups.
    m.apply_data_and_psf_parts(&[b2.block()], op.cf(), &mut acc, None)
        .unwrap();
    m.complete().unwrap();
    let (nrms_both, _) = error_metrics(GridScalar::cells(acc.storage()), &ref_both);
    assert!(
        nrms_both <= 1.0e-5,
        "forced-carry rescale b1+b2 nrms={nrms_both:.3e}"
    );

    // Exit cleanly to TwoSum with active sparse_hi.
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
    m.apply_parts(
        &[extreme.block()],
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut acc,
        },
    )
    .unwrap();
    m.complete().unwrap();
    assert!(casa_imaging_metal::device_bytes().saturating_sub(base) < hi_hash_bytes);
    assert!(
        <f32 as GridScalar>::cells(acc.storage())
            .iter()
            .all(|c| c.re.is_finite() && c.im.is_finite())
    );

    // Deferred CPU publish with forced carries matches direct M=22 reference.
    let mut def_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            svd_min_cells: 0,
            ..MetalTuning::default()
        })
        .with_deferred_grid_completion();
    let mut def_acc = MetalBackend::accumulator(layout).unwrap();
    def_m
        .apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut def_acc, None)
        .unwrap();
    let (nrms_def, _) = error_metrics(GridScalar::cells(def_acc.storage()), &ref_b1);
    assert!(
        nrms_def <= 1.0e-5,
        "forced-carry deferred CPU publish nrms={nrms_def:.3e}"
    );
}

fn direct_m22_predict_reference(
    op: &MeasurementOperator,
    model: &casa_imaging_operator::PreparedModelGrids,
    block: &casa_imaging_operator::SampleBlock<'_>,
) -> Vec<[Complex64; 4]> {
    let svd = SpheroidalSvd::compute();
    let u = svd.u_f32();
    let sigma = svd.singular_values();
    let basis = svd.basis_taps();
    let modes = m22_modes();
    let os = SPHEROIDAL_OVERSAMPLING;
    let sup = SPHEROIDAL_SUPPORT as usize;
    let half = [3_u16, 3_u16];
    let mlayout = model.layout();
    let [mnx, mny] = mlayout.tile().shape;
    let [gx, _gy] = op.geometry().grid_shape();
    let cx = (gx / 2) as i64;
    let model_cells = mnx * mny;
    let mdata = <f32 as GridScalar>::cells(model.storage());
    let mut hold = casa_imaging_operator::CellHold::new();
    let casa_imaging_operator::TapLayout::SeparableReal { rows, .. } =
        op.cf().taps(CfKey::default(), &mut hold)
    else {
        panic!("expected separable spheroidal");
    };
    let mut out = Vec::with_capacity(block.len());
    let mut w_m = [0.0_f64; 22];
    for i in 0..block.len() {
        let pl = &block.placements[i];
        let mut loc = op.geometry().locate(pl.u, pl.v, os);
        if !op.geometry().fits(loc, half) {
            out.push([Complex64::default(); 4]);
            continue;
        }
        let reflect = mlayout.is_half_plane() && loc.x < cx;
        if reflect {
            let two_fc = 2 * casa_imaging_operator::CellLocation::fine_centre(os);
            loc.x = gx as i64 - loc.x;
            loc.y = op.geometry().grid_shape()[1] as i64 - loc.y;
            loc.ox = two_fc - loc.ox;
            loc.oy = two_fc - loc.oy;
        }
        let mcx = (loc.x - mlayout.tile().origin[0] as i64) as isize;
        let mcy = (loc.y - mlayout.tile().origin[1] as i64) as isize;
        let mut norm_x = 0.0_f64;
        let mut norm_y = 0.0_f64;
        for t in 0..sup {
            norm_x += f64::from(rows[usize::from(loc.ox) * sup + t]);
            norm_y += f64::from(rows[usize::from(loc.oy) * sup + t]);
        }
        let inv_norm = 1.0 / (norm_x * norm_y);
        for (m, &(r, c)) in modes.iter().enumerate() {
            w_m[m] = f64::from(u[usize::from(loc.oy)][r])
                * sigma[r]
                * f64::from(u[usize::from(loc.ox)][c])
                * sigma[c];
        }
        let routes = op.cf().mueller().table(pl.w > 0.0, true);
        let conj_partner = op.cf().mueller().conj_partner();
        let mut sums = [Complex64::default(); 4];
        for (gpol, row) in routes.iter().enumerate() {
            let src_gpol = if reflect {
                usize::from(conj_partner[gpol])
            } else {
                gpol
            };
            let mut g_sum = Complex64::default();
            for dy in 0..sup {
                let y = (mcy - 3 + dy as isize) as usize;
                if y >= mny {
                    continue;
                }
                for dx in 0..sup {
                    let x = (mcx - 3 + dx as isize) as usize;
                    if x >= mnx {
                        continue;
                    }
                    let mut tap = 0.0_f64;
                    for (m, &(r, c)) in modes.iter().enumerate() {
                        tap += w_m[m] * f64::from(basis[r][dy]) * f64::from(basis[c][dx]);
                    }
                    let base = (pl.plane as usize * 4 + src_gpol) * mlayout.terms() * model_cells
                        + y * mnx
                        + x;
                    let c0 = mdata[base];
                    let c1 = mdata[base + model_cells];
                    let sp = f64::from(pl.spectral);
                    g_sum += Complex64::new(
                        f64::from(c0.re) + f64::from(c1.re) * sp,
                        f64::from(c0.im) + f64::from(c1.im) * sp,
                    ) * tap;
                }
            }
            for (vpol, slot) in row.iter().enumerate() {
                if slot.is_some() {
                    sums[vpol] += g_sum;
                }
            }
        }
        let mut pred = [Complex64::default(); 4];
        for vpol in 0..4 {
            let val = if reflect {
                sums[vpol].conj()
            } else {
                sums[vpol]
            };
            pred[vpol] = val * inv_norm;
        }
        out.push(pred);
    }
    out
}

#[test]
fn m16_svd22_preconv_model_gather_and_predict_and_grid_parity() {
    if !casa_imaging_metal::available() {
        return;
    }
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let op = make_sph_op(72, taylor2, GridPrecision::F32);
    let model_img = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: (0..8)
                .map(|k| {
                    Array2::from_shape_fn((72, 72), |(y, x)| {
                        if (x == 36 && y == 36) || (x == 29 && y == 41) {
                            (k + 1) as f32 * 0.25
                        } else {
                            0.0
                        }
                    })
                })
                .collect(),
        }],
    };
    let samples = make_samples(72, 600, 1, 1616, 1.25);
    let blk = samples.block();
    let cell_indices: Vec<u32> = (0..blk.len() as u32)
        .map(|i| {
            if i % 11 == 0 {
                casa_imaging_operator::NO_CELL
            } else {
                i
            }
        })
        .collect();

    for half_plane in [false, true] {
        let model = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
        let layout = if half_plane {
            op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA)
        } else {
            op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA)
        };
        let [mnx, mny] = model.layout().tile().shape;
        let expected_model_svd_bytes = (mnx * mny * 8 * 22 * 8) as u64;
        let pred_ref_m22 = direct_m22_predict_reference(&op, &model, &blk);
        let mut native_ref_m22 = vec![Complex32::default(); blk.len() * 4];
        let mut res_buf = SampleBuffer::new(4);
        for i in 0..blk.len() {
            let pl = &blk.placements[i];
            let ph = Complex64::from_polar(1.0, -pl.phase);
            let mut vals = [Complex32::default(); 4];
            let wts = blk.weights_of(i);
            for vpol in 0..4 {
                if cell_indices[i] != casa_imaging_operator::NO_CELL {
                    let pv = pred_ref_m22[i][vpol] * ph;
                    native_ref_m22[cell_indices[i] as usize * 4 + vpol] =
                        Complex32::new(pv.re as f32, pv.im as f32);
                }
                let rv = Complex64::new(
                    f64::from(blk.values_of(i)[vpol].re),
                    f64::from(blk.values_of(i)[vpol].im),
                ) - pred_ref_m22[i][vpol] * f64::from(wts[vpol]);
                vals[vpol] = Complex32::new(rv.re as f32, rv.im as f32);
            }
            res_buf.push(*pl, &vals, wts);
        }
        let grid_ref_m22 = direct_m22_reference(&op, &res_buf.block(), &layout, false);

        // Baseline svd22=false predict_and_grid_residual.
        let mut off_m = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                enable_svd_spheroidal: false,
                ..MetalTuning::default()
            });
        let mut off_acc = MetalBackend::accumulator(layout.clone()).unwrap();
        let off_native = MetalBackend::native_cells(blk.len() * 4).unwrap();
        off_m
            .predict_and_grid_residual(
                &[blk],
                &[&cell_indices],
                op.cf(),
                &model,
                &mut off_acc,
                &off_native,
                None,
            )
            .unwrap();
        off_m.complete().unwrap();

        // svd22=true: first Residual allocates model_svd ONCE and charges device_bytes().
        let mut svd_m = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                svd_min_cells: 0,
                ..MetalTuning::default()
            });
        let mut svd_acc = MetalBackend::accumulator(layout.clone()).unwrap();
        let base_bytes = casa_imaging_metal::device_bytes();
        let svd_lo_bytes = (layout.tile().shape[0] * layout.tile().shape[1] * 16 * 22 * 4) as u64;
        let hi_hash_bytes = (1_u64 << 22) * 8 + 16;
        svd_m
            .apply(
                &blk,
                op.cf(),
                Work::ResidualGrid {
                    model: &model,
                    acc: &mut svd_acc,
                    residual_out: None,
                },
            )
            .unwrap();
        svd_m.complete().unwrap();
        let after_first = casa_imaging_metal::device_bytes().saturating_sub(base_bytes);
        assert!(
            after_first >= svd_lo_bytes + hi_hash_bytes + expected_model_svd_bytes,
            "hp={half_plane}: model_svd ({expected_model_svd_bytes} B) not charged in device_bytes ({after_first} B)"
        );
        let (res_nrms_m22, _) = error_metrics(GridScalar::cells(svd_acc.storage()), &grid_ref_m22);
        assert!(
            res_nrms_m22 <= 1.0e-5,
            "hp={half_plane} preconv residual_svd22 vs direct M=22 nrms={res_nrms_m22:.3e}"
        );
        let (res_nrms_off, _) = error_metrics(
            GridScalar::cells(svd_acc.storage()),
            GridScalar::cells(off_acc.storage()),
        );
        assert!(
            res_nrms_off <= 5.0e-4,
            "hp={half_plane} preconv residual_svd22 vs 7x7 nrms={res_nrms_off:.3e}"
        );

        // Second call (predict_and_grid_residual) reuses cached model_svd without growing device_bytes().
        svd_m
            .reset_accumulators(std::slice::from_mut(&mut svd_acc))
            .unwrap();
        let before_mc9 = casa_imaging_metal::device_bytes();
        let svd_native = MetalBackend::native_cells(blk.len() * 4).unwrap();
        let native_bytes = (blk.len() * 4 * size_of::<Complex32>()) as u64;
        svd_m
            .predict_and_grid_residual(
                &[blk],
                &[&cell_indices],
                op.cf(),
                &model,
                &mut svd_acc,
                &svd_native,
                None,
            )
            .unwrap();
        svd_m.complete().unwrap();
        let mc9_delta = casa_imaging_metal::device_bytes().saturating_sub(before_mc9);
        assert!(
            mc9_delta < svd_lo_bytes + hi_hash_bytes + native_bytes + expected_model_svd_bytes,
            "hp={half_plane}: model_svd was reallocated on MC9 ({mc9_delta} B)"
        );
        let (mc9_grid_m22, _) = error_metrics(GridScalar::cells(svd_acc.storage()), &grid_ref_m22);
        assert!(
            mc9_grid_m22 <= 1.0e-5,
            "hp={half_plane} predict_and_grid_residual_svd22 grid vs M=22 nrms={mc9_grid_m22:.3e}"
        );
        let (mc9_grid_off, _) = error_metrics(
            GridScalar::cells(svd_acc.storage()),
            GridScalar::cells(off_acc.storage()),
        );
        assert!(
            mc9_grid_off <= 5.0e-4,
            "hp={half_plane} predict_and_grid_residual_svd22 grid vs 7x7 nrms={mc9_grid_off:.3e}"
        );
        // SAFETY: both command buffers completed above.
        let (svd_pred_slice, off_pred_slice) =
            unsafe { (svd_native.host_cells(), off_native.host_cells()) };
        let (mc9_pred_m22, _) = error_metrics(svd_pred_slice, &native_ref_m22);
        assert!(
            mc9_pred_m22 <= 1.0e-5,
            "hp={half_plane} predict_and_grid_residual_svd22 native_out vs M=22 nrms={mc9_pred_m22:.3e}"
        );
        let (mc9_pred_off, _) = error_metrics(svd_pred_slice, off_pred_slice);
        assert!(
            mc9_pred_off <= 5.0e-4,
            "hp={half_plane} predict_and_grid_residual_svd22 native_out vs 7x7 nrms={mc9_pred_off:.3e}"
        );

        // Dropping `model` releases `model_svd` cleanly.
        drop(svd_acc);
        drop(svd_native);
        drop(off_acc);
        drop(off_native);
        drop(svd_m);
        drop(off_m);
        let before_model_drop = casa_imaging_metal::device_bytes();
        drop(model);
        let released = before_model_drop.saturating_sub(casa_imaging_metal::device_bytes());
        assert!(
            released >= expected_model_svd_bytes,
            "hp={half_plane}: dropping model released {released} B < model_svd {expected_model_svd_bytes} B"
        );
    }
}
