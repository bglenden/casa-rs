// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit parity tests for fused CPU `f64` gridding and residual paths.

use super::*;
use crate::accumulator::{GridPrecision, GridScalar, GridStorage, ModeSet, PlaneRange};
use crate::backend::{GridBackend, Work};
use crate::convolution::{DenseCell, ImageCorrection, MuellerRouting, RowContext, TapFootprint};
use crate::geometry::{GridGeometry, GridPadding, ImageExtent, PaddingFactor};
use crate::sample::{CfKey, SampleBuffer};

fn noise(i: usize) -> f64 {
    let m = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (m >> 11) as f64 / (1_u64 << 52) as f64 - 1.0
}

fn nrms(got: &[Complex64], exp: &[Complex64]) -> f64 {
    let err: f64 = got.iter().zip(exp).map(|(a, b)| (a - b).norm_sqr()).sum();
    let ref_e: f64 = exp.iter().map(|b| b.norm_sqr()).sum();
    if ref_e == 0.0 {
        err.sqrt()
    } else {
        (err / ref_e).sqrt()
    }
}

fn test_geom(side: usize) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geom")
}

struct SepCf {
    rows: Vec<f32>,
    mueller: MuellerRouting,
    correction: ImageCorrection,
    symmetry: HermitianSymmetry,
}

impl ConvolutionFunctionSet for SepCf {
    fn key(&self, _: &RowContext, _: f64, _: f64) -> CfKey {
        CfKey::default()
    }
    fn taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> TapLayout<'s> {
        TapLayout::SeparableReal {
            rows: &self.rows,
            support: 7,
            oversampling: 4,
        }
    }
    fn max_half_support(&self) -> [u16; 2] {
        [3, 3]
    }
    fn weight_taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> Option<TapLayout<'s>> {
        None
    }
    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }
    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }
    fn normalisation(&self) -> KernelNormalisation {
        KernelNormalisation::UnitSum
    }
    fn pointing_ramp(&self) -> bool {
        false
    }
    fn tap_footprint(&self) -> TapFootprint {
        TapFootprint::default()
    }
    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        self.symmetry
    }
}

struct DenseCf {
    data: DenseCell,
    psf: Option<DenseCell>,
    mueller: MuellerRouting,
    correction: ImageCorrection,
    norm: KernelNormalisation,
    edge: GridEdge,
    symmetry: HermitianSymmetry,
    ramp: bool,
    split_conj: bool,
    split_shift: bool,
    rotated: Option<(f64, f64)>,
}

impl ConvolutionFunctionSet for DenseCf {
    fn key(&self, _: &RowContext, _: f64, _: f64) -> CfKey {
        CfKey::default()
    }
    fn taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> TapLayout<'s> {
        self.data.layout()
    }
    fn psf_taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> TapLayout<'s> {
        self.psf.as_ref().unwrap_or(&self.data).layout()
    }
    fn prediction_taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> TapLayout<'s> {
        self.psf.as_ref().unwrap_or(&self.data).layout()
    }
    fn max_half_support(&self) -> [u16; 2] {
        self.data.layout().half_support()
    }
    fn weight_taps<'s>(&'s self, _: CfKey, _: &'s mut CellHold) -> Option<TapLayout<'s>> {
        None
    }
    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }
    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }
    fn normalisation(&self) -> KernelNormalisation {
        self.norm
    }
    fn pointing_ramp(&self) -> bool {
        self.ramp
    }
    fn grid_edge(&self) -> GridEdge {
        self.edge
    }
    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        self.symmetry
    }
    fn adjoint_conjugates(&self, _: CfKey, mode: Mode, w_pos: bool) -> bool {
        if self.split_conj && mode == Mode::Psf {
            !w_pos
        } else {
            w_pos
        }
    }
    fn pointing_origin_shift(&self, _: CfKey, weight: bool) -> bool {
        self.split_shift && weight
    }
    fn prediction_pointing_rotation(&self, _: CfKey) -> Option<(f64, f64)> {
        self.rotated
    }
    fn tap_id(&self, key: CfKey, usage: TapUse) -> (CfKey, TapUse) {
        if self.psf.is_some() {
            (key, usage)
        } else {
            (key, TapUse::Grid(Mode::Data))
        }
    }
    fn tap_footprint(&self) -> TapFootprint {
        TapFootprint::default()
    }
}

fn make_sep_cf(pols: usize, symmetry: HermitianSymmetry) -> SepCf {
    let fine = CellLocation::fine_rows(4);
    let rows = (0..fine * 7)
        .map(|i| (noise(i + 7) * 0.25 + 0.1) as f32)
        .collect();
    let mueller = if pols == 4 {
        MuellerRouting::scalar(&[Some(0), Some(1), Some(2), Some(3)], 4)
    } else {
        MuellerRouting::scalar(&[Some(0), Some(0)], 1)
    };
    SepCf {
        rows,
        mueller,
        correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
        symmetry,
    }
}

fn make_dense_cell(support: [u16; 2], mueller_planes: u8, seed: usize) -> DenseCell {
    let fine = CellLocation::fine_rows(4);
    let len = fine
        * fine
        * usize::from(mueller_planes)
        * usize::from(support[0])
        * usize::from(support[1]);
    let data = (0..len)
        .map(|i| Complex32::new(noise(seed + 2 * i) as f32, noise(seed + 2 * i + 1) as f32))
        .collect();
    DenseCell::new(data, support, 4, mueller_planes)
}

fn make_block(
    npol: usize,
    geom: &GridGeometry,
    gradient: [f32; 2],
    include_edge: bool,
) -> SampleBuffer {
    let mut buf = SampleBuffer::with_capacity(npol, 12);
    let [nx, _] = geom.grid_shape();
    for s in 0..8 {
        let u = if s % 2 == 0 {
            -2.3 + s as f64 * 0.4
        } else {
            1.7 + s as f64 * 0.3
        };
        let v = -1.5 + s as f64 * 0.45;
        let vals: Vec<_> = (0..npol)
            .map(|p| {
                Complex32::new(
                    noise(90 + s * 8 + 2 * p) as f32,
                    noise(91 + s * 8 + 2 * p) as f32,
                )
            })
            .collect();
        let wts: Vec<_> = (0..npol)
            .map(|p| {
                if s == 3 && p == 1 {
                    0.0
                } else {
                    0.5 + p as f32 * 0.3 + s as f32 * 0.1
                }
            })
            .collect();
        buf.push(
            Placement {
                u,
                v,
                w: if s % 2 == 0 { 5.0 } else { -5.0 },
                phase: 0.2 * s as f64,
                plane: 0,
                spectral: -0.15 + 0.05 * s as f32,
                cf: CfKey::default(),
                gradient,
                prediction_w_positive: s % 3 == 0,
            },
            &vals,
            &wts,
        );
    }
    if include_edge {
        let vals = vec![Complex32::new(0.4, -0.3); npol];
        let wts = vec![1.2_f32; npol];
        buf.push(
            Placement {
                u: (nx / 2) as f64 - 0.5,
                v: 0.0,
                w: 2.0,
                phase: 0.1,
                plane: 0,
                spectral: 0.1,
                cf: CfKey::default(),
                gradient,
                prediction_w_positive: true,
            },
            &vals,
            &wts,
        );
    }
    buf
}

fn assert_acc_close(got: &GridAccumulator, exp: &GridAccumulator, label: &str) {
    let g = f64::cells(got.storage());
    let e = f64::cells(exp.storage());
    let err = nrms(g, e);
    assert!(err <= 1e-13, "{label}: grid NRMS {err:.3e}");
    for (i, (&a, &b)) in got.sumwt().iter().zip(exp.sumwt()).enumerate() {
        assert!(
            (a - b).abs() <= 1e-14 * b.abs().max(1.0),
            "{label}: sumwt[{i}] {a} vs {b}"
        );
    }
}

fn check_data_and_psf(
    geom: &GridGeometry,
    cf: &dyn ConvolutionFunctionSet,
    buf: &SampleBuffer,
    (dt, pt): (usize, usize),
    half: bool,
    label: &str,
) {
    let pols = cf.mueller().grid_pols();
    let layout = if half {
        AccumulatorLayout::new_half_plane(
            geom.clone(),
            PlaneRange::single(0),
            pols,
            ModeSet::DATA_PSF,
            dt,
            pt,
            usize::from(cf.max_half_support()[0]),
            None,
        )
    } else {
        AccumulatorLayout::new(
            geom.clone(),
            PlaneRange::single(0),
            pols,
            ModeSet::DATA_PSF,
            dt,
            pt,
            None,
        )
    };
    let mut sep = GridAccumulator::new(layout.clone(), GridPrecision::F64);
    let mut fus = GridAccumulator::new(layout, GridPrecision::F64);
    let mut b = CpuBackend::new();
    b.apply(
        &buf.block(),
        cf,
        Work::Grid {
            mode: Mode::Data,
            acc: &mut sep,
        },
    )
    .expect("data");
    b.apply(
        &buf.block(),
        cf,
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut sep,
        },
    )
    .expect("psf");
    b.apply_data_and_psf(&buf.block(), cf, &mut fus)
        .expect("fused");
    assert_acc_close(&fus, &sep, label);
}

#[test]
fn apply_data_and_psf_matches_separate_across_separable_and_dense_modes() {
    let geom = test_geom(24);
    for (pols, half, dt, pt) in [
        (1, false, 2, 3),
        (4, false, 2, 3),
        (4, true, 2, 3),
        (4, false, 1, 1),
    ] {
        let cf = make_sep_cf(pols, HermitianSymmetry::Even);
        let buf = make_block(if pols == 4 { 4 } else { 2 }, &geom, [0.0; 2], false);
        check_data_and_psf(
            &geom,
            &cf,
            &buf,
            (dt, pt),
            half,
            &format!("sep pols={pols} half={half} ({dt},{pt})"),
        );
    }
    let d_cell = make_dense_cell([7, 5], 1, 100);
    let p_cell = make_dense_cell([7, 5], 1, 500);
    let m_cell = make_dense_cell([7, 5], 2, 900);
    let mut m2 = MuellerRouting::scalar(&[Some(0), Some(0)], 1);
    m2.adjoint[0][0] = vec![Some(0), Some(1)];
    m2.adjoint[1][0] = vec![Some(0), Some(1)];
    for (dt, pt, grad, norm, edge, sym, half) in [
        (
            1,
            1,
            [0.0, 0.0],
            KernelNormalisation::UnitSum,
            GridEdge::Whole,
            HermitianSymmetry::Even,
            false,
        ),
        (
            2,
            3,
            [0.0, 0.0],
            KernelNormalisation::RealSum,
            GridEdge::Whole,
            HermitianSymmetry::Even,
            true,
        ),
        (
            2,
            3,
            [0.27, -0.19],
            KernelNormalisation::KernelSum,
            GridEdge::Whole,
            HermitianSymmetry::General,
            true,
        ),
        (
            3,
            5,
            [0.15, 0.22],
            KernelNormalisation::RealSum,
            GridEdge::Sectioned,
            HermitianSymmetry::None,
            false,
        ),
        (
            2,
            3,
            [0.0, 0.0],
            KernelNormalisation::UnitSum,
            GridEdge::Clipped,
            HermitianSymmetry::None,
            false,
        ),
    ] {
        let cf = DenseCf {
            data: d_cell.clone(),
            psf: None,
            mueller: MuellerRouting::scalar(&[Some(0), Some(0)], 1),
            correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
            norm,
            edge,
            symmetry: sym,
            ramp: grad != [0.0; 2],
            split_conj: false,
            split_shift: false,
            rotated: None,
        };
        let buf = make_block(2, &geom, grad, edge != GridEdge::Whole);
        check_data_and_psf(
            &geom,
            &cf,
            &buf,
            (dt, pt),
            half,
            &format!("dense ({dt},{pt}) {norm:?} {edge:?} {half}"),
        );
    }
    let cf_split = DenseCf {
        data: d_cell.clone(),
        psf: Some(p_cell),
        mueller: MuellerRouting::scalar(&[Some(0), Some(0)], 1),
        correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
        norm: KernelNormalisation::KernelSum,
        edge: GridEdge::Whole,
        symmetry: HermitianSymmetry::None,
        ramp: true,
        split_conj: true,
        split_shift: true,
        rotated: None,
    };
    let buf = make_block(2, &geom, [0.2, -0.1], false);
    check_data_and_psf(
        &geom,
        &cf_split,
        &buf,
        (2, 3),
        false,
        "dense distinct psf_taps",
    );
    let cf_m2 = DenseCf {
        data: m_cell,
        psf: None,
        mueller: m2,
        correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
        norm: KernelNormalisation::KernelSum,
        edge: GridEdge::Whole,
        symmetry: HermitianSymmetry::None,
        ramp: false,
        split_conj: false,
        split_shift: false,
        rotated: None,
    };
    check_data_and_psf(&geom, &cf_m2, &buf, (2, 3), false, "dense 2 mueller planes");
}

#[test]
fn fused_4pol_7x7_and_f32_data_psf_match_scalar() {
    let geom = test_geom(24);
    let cf = make_sep_cf(4, HermitianSymmetry::Even);
    let buf = make_block(4, &geom, [0.0; 2], false);
    for (mode, dt, pt) in [
        (Mode::Data, 1, 1),
        (Mode::Data, 2, 3),
        (Mode::Psf, 1, 1),
        (Mode::Psf, 2, 3),
    ] {
        let layout = AccumulatorLayout::new(
            geom.clone(),
            PlaneRange::single(0),
            4,
            ModeSet::DATA_PSF,
            dt,
            pt,
            None,
        );
        let mut got = GridAccumulator::new(layout.clone(), GridPrecision::F64);
        let mut exp = GridAccumulator::new(layout, GridPrecision::F64);
        let mut b = CpuBackend::new();
        b.apply(
            &buf.block(),
            &cf,
            Work::Grid {
                mode,
                acc: &mut got,
            },
        )
        .expect("fused 4pol");
        let CpuGridParts {
            layout: l,
            cells,
            correction,
            mut sumwt,
        } = exp.parts_mut::<f64>();
        let terms = l.term_range(mode).expect("terms");
        let mut hold = CellHold::new();
        let mut rc = dense::RampCache::default();
        let mut rev = Vec::new();
        let mut powers = Vec::new();
        for (i, pl) in buf.block().placements.iter().enumerate() {
            let taps = cf.taps(pl.cf, &mut hold);
            let loc = l.geometry().locate(pl.u, pl.v, taps.oversampling());
            spectral_powers(&mut powers, pl.spectral, terms.len());
            let table = cf.mueller().table(pl.w > 0.0, false);
            for (gpol, row) in table.iter().enumerate() {
                let v = if mode == Mode::Data {
                    widen(buf.block().values_of(i)[gpol])
                } else {
                    Complex64::new(f64::from(buf.block().weights_of(i)[gpol]), 0.0)
                };
                let w = f64::from(buf.block().weights_of(i)[gpol]);
                if row[gpol].is_none() || w == 0.0 {
                    continue;
                }
                if let Some(s) = sumwt.as_deref_mut() {
                    for (t, &pow) in powers.iter().enumerate() {
                        s[l.block_index(0, gpol, terms.start + t)] += w * pow;
                    }
                }
                spread_mueller_terms::<f64, false>(
                    l, cells, correction, 0, gpol, &terms, &powers, loc, loc, &taps, 0, false,
                    None, v, None, false, 0, &mut rev,
                );
            }
            let _ = &mut rc;
        }
        assert_acc_close(&got, &exp, &format!("4pol {mode:?} ({dt},{pt})"));
    }
    let layout32 = AccumulatorLayout::new(
        geom,
        PlaneRange::single(0),
        4,
        ModeSet::DATA_PSF,
        2,
        3,
        None,
    );
    let mut sep32 = GridAccumulator::new(layout32.clone(), GridPrecision::F32);
    let mut fus32 = GridAccumulator::new(layout32, GridPrecision::F32);
    let mut b = CpuBackend::new();
    b.apply(
        &buf.block(),
        &cf,
        Work::Grid {
            mode: Mode::Data,
            acc: &mut sep32,
        },
    )
    .expect("d32");
    b.apply(
        &buf.block(),
        &cf,
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut sep32,
        },
    )
    .expect("p32");
    b.apply_data_and_psf(&buf.block(), &cf, &mut fus32)
        .expect("f32");
    assert_eq!(f32::cells(fus32.storage()), f32::cells(sep32.storage()));
}

#[test]
fn fused_residual_matches_separate_predict_and_grid() {
    let geom = test_geom(24);
    let check = |cf: &dyn ConvolutionFunctionSet,
                 buf: &SampleBuffer,
                 terms: usize,
                 half: bool,
                 label: &str| {
        let pols = cf.mueller().grid_pols();
        let model_layout = if half {
            AccumulatorLayout::new_half_plane(
                geom.clone(),
                PlaneRange::single(0),
                pols,
                ModeSet::DATA,
                terms,
                1,
                usize::from(cf.max_half_support()[0]),
                None,
            )
        } else {
            AccumulatorLayout::new(
                geom.clone(),
                PlaneRange::single(0),
                pols,
                ModeSet::DATA,
                terms,
                1,
                None,
            )
        };
        let m_cells = (0..model_layout.cells())
            .map(|i| Complex64::new(noise(300 + 2 * i), noise(301 + 2 * i)))
            .collect();
        let model = PreparedModelGrids::new(model_layout.clone(), GridStorage::F64(m_cells));
        let mut b = CpuBackend::new();
        let mut got = GridAccumulator::new(model_layout.clone(), GridPrecision::F64);
        let mut exp = GridAccumulator::new(model_layout, GridPrecision::F64);
        let mut got_res = vec![Complex32::default(); buf.block().len() * buf.block().npol];
        let mut exp_res = got_res.clone();
        b.apply(
            &buf.block(),
            cf,
            Work::ResidualGrid {
                model: &model,
                acc: &mut got,
                residual_out: Some(&mut got_res),
            },
        )
        .expect("fused res");
        b.residual::<f64, false>(&buf.block(), cf, &model, &mut exp, Some(&mut exp_res));
        assert_acc_close(&got, &exp, label);
        let res_err = got_res
            .iter()
            .zip(&exp_res)
            .fold(0.0_f32, |m, (a, b)| m.max((a - b).norm()));
        assert!(res_err <= 1e-6, "{label}: residual_out max diff {res_err}");
    };
    let sep4 = make_sep_cf(4, HermitianSymmetry::Even);
    let b4 = make_block(4, &geom, [0.0; 2], false);
    check(&sep4, &b4, 2, false, "sep4 pair residual");
    check(&sep4, &b4, 1, true, "sep4 single half residual");
    let d_cell = make_dense_cell([7, 5], 1, 200);
    let p_cell = make_dense_cell([7, 5], 1, 700);
    for (norm, edge, sym, half, grad, psf, rotated) in [
        (
            KernelNormalisation::UnitSum,
            GridEdge::Whole,
            HermitianSymmetry::Even,
            false,
            [0.0, 0.0],
            None,
            None,
        ),
        (
            KernelNormalisation::KernelSum,
            GridEdge::Whole,
            HermitianSymmetry::General,
            true,
            [0.21, -0.17],
            None,
            None,
        ),
        (
            KernelNormalisation::RealSum,
            GridEdge::Clipped,
            HermitianSymmetry::None,
            false,
            [0.0, 0.0],
            None,
            None,
        ),
        (
            KernelNormalisation::KernelSum,
            GridEdge::Whole,
            HermitianSymmetry::None,
            false,
            [0.21, -0.17],
            Some(p_cell),
            Some((0.6, 0.8)),
        ),
    ] {
        let cf = DenseCf {
            data: d_cell.clone(),
            psf,
            mueller: MuellerRouting::scalar(&[Some(0), Some(0)], 1),
            correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
            norm,
            edge,
            symmetry: sym,
            ramp: grad != [0.0; 2],
            split_conj: false,
            split_shift: false,
            rotated,
        };
        let b2 = make_block(2, &geom, grad, edge != GridEdge::Whole);
        check(
            &cf,
            &b2,
            2,
            half,
            &format!("dense res {norm:?} {edge:?} {half}"),
        );
    }
}

#[test]
fn unramped_dense_data_psf_beyond_ramp_segment_matches_separate() {
    let geom = test_geom(128);
    let [nx, ny] = geom.grid_shape();
    let d_cell = make_dense_cell([73, 5], 1, 901);
    let mut buf = make_block(2, &geom, [0.0; 2], false);
    let u = -5.37 / (nx as f64 * 1e-4);
    let v = 2.29 / (ny as f64 * 1e-4);
    let loc = geom.locate(u, v, 4);
    assert!(
        loc.x < (nx / 2) as i64 && loc.ox != CellLocation::fine_centre(4),
        "expected reflected placement with nonzero fine offset, got {loc:?}"
    );
    buf.push(
        Placement {
            u,
            v,
            w: 7.5,
            phase: 0.3,
            plane: 0,
            spectral: 0.12,
            cf: CfKey::default(),
            gradient: [0.0; 2],
            prediction_w_positive: true,
        },
        &[Complex32::new(0.9, -0.4), Complex32::new(-0.3, 0.7)],
        &[1.1, 0.8],
    );
    for (dt, pt) in [(1, 1), (2, 3)] {
        for sym in [HermitianSymmetry::None, HermitianSymmetry::Even] {
            let cf = DenseCf {
                data: d_cell.clone(),
                psf: None,
                mueller: MuellerRouting::scalar(&[Some(0), Some(0)], 1),
                correction: ImageCorrection::new(vec![1.0; 32], vec![1.0; 32]),
                norm: KernelNormalisation::KernelSum,
                edge: GridEdge::Whole,
                symmetry: sym,
                ramp: false,
                split_conj: false,
                split_shift: false,
                rotated: None,
            };
            check_data_and_psf(
                &geom,
                &cf,
                &buf,
                (dt, pt),
                sym != HermitianSymmetry::None,
                &format!("dense sx=73 ({dt},{pt}) {sym:?}"),
            );
        }
    }
}
