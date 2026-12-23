// SPDX-License-Identifier: LGPL-3.0-or-later

use super::taylor3::eval_work3_f32_scalar;
use super::*;
use crate::extrema::{TAYLOR_TILE_SIDE, TileSummary};
use crate::plane::PlaneShape;
use crate::taylor_window::{
    eval_rhs0_strip_f32, eval_scale_strip_f32, sub_solve_strip2_f32, sub_solve_strip3_f32,
};

const FMA_ONE_PLUS_EPS: f32 = 1.0 + f32::from_bits(0x3980_0000);

const SPECIALS: [f32; 16] = [
    0.0_f32,
    -0.0,
    1.25,
    -3.5,
    f32::NAN,
    f32::INFINITY,
    f32::NEG_INFINITY,
    1.0e-20,
    -1.0e10,
    0.333_333_34,
    -0.125,
    42.0,
    -7.75,
    FMA_ONE_PLUS_EPS,
    -FMA_ONE_PLUS_EPS,
    9.5,
];

fn mk_vec(len: usize, off: usize) -> Vec<f32> {
    (0..len)
        .map(|i| SPECIALS[(i * 3 + off) % SPECIALS.len()])
        .collect()
}

fn assert_f32_ieee_eq(actual: f32, expected: f32) {
    if actual.is_nan() && expected.is_nan() {
        return;
    }
    assert_eq!(
        actual.to_bits(),
        expected.to_bits(),
        "f32 mismatch: actual={actual} ({:#010x}) expected={expected} ({:#010x})",
        actual.to_bits(),
        expected.to_bits()
    );
}

#[test]
fn f32_avx2_sub_scan_and_taylor2_match_scalar_bit_for_bit() {
    if !has_avx2_fma() {
        return;
    }
    let sup: Vec<bool> = (0..65).map(|i| i % 5 != 2 && i % 7 != 0).collect();
    let inv2 = [1.1_f32, -0.25, -0.25, 2.3];
    let s = [FMA_ONE_PLUS_EPS, -0.3, 0.45];
    for len in 0..=65 {
        let (base0, base1) = (mk_vec(len, 0), mk_vec(len, 2));
        let (k00, k01, k02, k11) = (
            mk_vec(len, 1),
            mk_vec(len, 3),
            mk_vec(len, 5),
            mk_vec(len, 6),
        );
        let ms = &sup[..len];

        let (mut g1, mut g2, mut g3) = (base0.clone(), base0.clone(), base0.clone());
        let (mut smx, mut smn) = (f32::NEG_INFINITY, f32::INFINITY);
        // SAFETY: AVX2+FMA verified above.
        unsafe {
            sub1_f32(&mut g1, &k00, s[0]);
            sub2_f32(&mut g2, &k00, s[0], &k01, s[1]);
            sub3_f32(&mut g3, &k00, s[0], &k01, s[1], &k02, s[2]);
            scan_col_minmax_unmasked_f32(&base0, &mut smx, &mut smn);
        }
        let (mut esmx, mut esmn) = (f32::NEG_INFINITY, f32::INFINITY);
        for i in 0..len {
            assert_f32_ieee_eq(g1[i], base0[i] - s[0] * k00[i]);
            assert_f32_ieee_eq(g2[i], base0[i] - s[0] * k00[i] - s[1] * k01[i]);
            assert_f32_ieee_eq(
                g3[i],
                base0[i] - s[0] * k00[i] - s[1] * k01[i] - s[2] * k02[i],
            );
            fold_scalar_minmax_f32(base0[i], &mut esmx, &mut esmn);
        }
        assert_eq!(
            (smx.to_bits(), smn.to_bits()),
            (esmx.to_bits(), esmn.to_bits())
        );

        let (mut r0u, mut r1u, mut wu) = (base0.clone(), base1.clone(), vec![0.0_f32; len]);
        let (mut r0m, mut r1m, mut wm) = (base0.clone(), base1.clone(), vec![0.0_f32; len]);
        let (mut wux, mut wun, mut rux, mut run) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut wmx, mut wmn, mut rmx, mut rmn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        // SAFETY: AVX2+FMA verified above.
        unsafe {
            taylor2_sub_solve_unmasked_col::<true>(
                &mut r0u, &mut r1u, &k00, &k01, &k11, s[0], s[1], inv2, &mut wu, &mut wux,
                &mut wun, &mut rux, &mut run,
            );
            taylor2_sub_solve_masked_col::<true>(
                &mut r0m, &mut r1m, ms, &k00, &k01, &k11, s[0], s[1], inv2, &mut wm, &mut wmx,
                &mut wmn, &mut rmx, &mut rmn,
            );
        }
        let (mut ewux, mut ewun, mut erux, mut erun) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut ewmx, mut ewmn, mut ermx, mut ermn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        for i in 0..len {
            let nr0 = base0[i] - s[0] * k00[i] - s[1] * k01[i];
            let nr1 = base1[i] - s[0] * k01[i] - s[1] * k11[i];
            let w = eval_work2_f32_scalar(nr0, nr1, inv2);
            assert_f32_ieee_eq(r0u[i], nr0);
            assert_f32_ieee_eq(r1u[i], nr1);
            assert_f32_ieee_eq(r0m[i], nr0);
            assert_f32_ieee_eq(r1m[i], nr1);
            assert_f32_ieee_eq(wu[i], w);
            fold_scalar_minmax_f32(w, &mut ewux, &mut ewun);
            fold_scalar_minmax_f32(nr0, &mut erux, &mut erun);
            if ms[i] {
                assert_f32_ieee_eq(wm[i], w);
                fold_scalar_minmax_f32(w, &mut ewmx, &mut ewmn);
                fold_scalar_minmax_f32(nr0, &mut ermx, &mut ermn);
            }
        }
        assert_eq!(
            (wux.to_bits(), wun.to_bits()),
            (ewux.to_bits(), ewun.to_bits())
        );
        assert_eq!(
            (rux.to_bits(), run.to_bits()),
            (erux.to_bits(), erun.to_bits())
        );
        assert_eq!(
            (wmx.to_bits(), wmn.to_bits()),
            (ewmx.to_bits(), ewmn.to_bits())
        );
        assert_eq!(
            (rmx.to_bits(), rmn.to_bits()),
            (ermx.to_bits(), ermn.to_bits())
        );

        let (mut evu, mut evm) = (vec![0.0_f32; len], vec![0.0_f32; len]);
        let (mut evux, mut evun, mut erx2, mut ern2) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut evmx, mut evmn, mut erxm, mut ernm) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        // SAFETY: AVX2+FMA verified above.
        unsafe {
            taylor2_eval_unmasked_col::<true>(
                &r0u, &r1u, inv2, &mut evu, &mut evux, &mut evun, &mut erx2, &mut ern2,
            );
            taylor2_eval_masked_col::<true>(
                &r0u, &r1u, ms, inv2, &mut evm, &mut evmx, &mut evmn, &mut erxm, &mut ernm,
            );
        }
        assert_eq!(
            (evux.to_bits(), evun.to_bits()),
            (ewux.to_bits(), ewun.to_bits())
        );
        assert_eq!(
            (erx2.to_bits(), ern2.to_bits()),
            (erux.to_bits(), erun.to_bits())
        );
        assert_eq!(
            (evmx.to_bits(), evmn.to_bits()),
            (ewmx.to_bits(), ewmn.to_bits())
        );
        assert_eq!(
            (erxm.to_bits(), ernm.to_bits()),
            (ermx.to_bits(), ermn.to_bits())
        );
    }
}

#[test]
fn f32_avx2_taylor3_matches_scalar_bit_for_bit() {
    if !has_avx2_fma() {
        return;
    }
    let sup: Vec<bool> = (0..65).map(|i| i % 5 != 2 && i % 7 != 0).collect();
    let inv3 = [1.1_f32, -0.2, 0.05, -0.2, 2.1, -0.15, 0.05, -0.15, 3.2];
    let s = [FMA_ONE_PLUS_EPS, -0.3, 0.45];
    for len in 0..=65 {
        let (base0, base1, base2) = (mk_vec(len, 0), mk_vec(len, 2), mk_vec(len, 4));
        let (k00, k01, k02) = (mk_vec(len, 1), mk_vec(len, 3), mk_vec(len, 5));
        let (k11, k12, k22) = (mk_vec(len, 6), mk_vec(len, 7), mk_vec(len, 8));
        let ks: [&[f32]; 6] = [&k00, &k01, &k02, &k11, &k12, &k22];
        let ms = &sup[..len];

        let (mut a0, mut a1, mut a2, mut aw) = (
            base0.clone(),
            base1.clone(),
            base2.clone(),
            vec![0.0_f32; len],
        );
        let (mut b0, mut b1, mut b2, mut bw) = (
            base0.clone(),
            base1.clone(),
            base2.clone(),
            vec![0.0_f32; len],
        );
        let (mut awx, mut awn, mut arx, mut arn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut bwx, mut bwn, mut brx, mut brn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        // SAFETY: AVX2+FMA verified above.
        unsafe {
            taylor3_sub_solve_unmasked_col::<true>(
                &mut a0, &mut a1, &mut a2, ks, s, inv3, &mut aw, &mut awx, &mut awn, &mut arx,
                &mut arn,
            );
            taylor3_sub_solve_masked_col::<true>(
                &mut b0, &mut b1, &mut b2, ms, ks, s, inv3, &mut bw, &mut bwx, &mut bwn, &mut brx,
                &mut brn,
            );
        }
        let (mut eawx, mut eawn, mut earx, mut earn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut ebwx, mut ebwn, mut ebrx, mut ebrn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        for i in 0..len {
            let nr0 = base0[i] - s[0] * k00[i] - s[1] * k01[i] - s[2] * k02[i];
            let nr1 = base1[i] - s[0] * k01[i] - s[1] * k11[i] - s[2] * k12[i];
            let nr2 = base2[i] - s[0] * k02[i] - s[1] * k12[i] - s[2] * k22[i];
            let w = eval_work3_f32_scalar(nr0, nr1, nr2, inv3);
            assert_f32_ieee_eq(a0[i], nr0);
            assert_f32_ieee_eq(a1[i], nr1);
            assert_f32_ieee_eq(a2[i], nr2);
            assert_f32_ieee_eq(b0[i], nr0);
            assert_f32_ieee_eq(b1[i], nr1);
            assert_f32_ieee_eq(b2[i], nr2);
            assert_f32_ieee_eq(aw[i], w);
            fold_scalar_minmax_f32(w, &mut eawx, &mut eawn);
            fold_scalar_minmax_f32(nr0, &mut earx, &mut earn);
            if ms[i] {
                assert_f32_ieee_eq(bw[i], w);
                fold_scalar_minmax_f32(w, &mut ebwx, &mut ebwn);
                fold_scalar_minmax_f32(nr0, &mut ebrx, &mut ebrn);
            }
        }
        assert_eq!(
            (awx.to_bits(), awn.to_bits()),
            (eawx.to_bits(), eawn.to_bits())
        );
        assert_eq!(
            (arx.to_bits(), arn.to_bits()),
            (earx.to_bits(), earn.to_bits())
        );
        assert_eq!(
            (bwx.to_bits(), bwn.to_bits()),
            (ebwx.to_bits(), ebwn.to_bits())
        );
        assert_eq!(
            (brx.to_bits(), brn.to_bits()),
            (ebrx.to_bits(), ebrn.to_bits())
        );

        let (mut evu, mut evm) = (vec![0.0_f32; len], vec![0.0_f32; len]);
        let (mut evux, mut evun, mut erx2, mut ern2) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        let (mut evmx, mut evmn, mut erxm, mut ernm) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        // SAFETY: AVX2+FMA verified above.
        unsafe {
            taylor3_eval_unmasked_col::<true>(
                &a0, &a1, &a2, inv3, &mut evu, &mut evux, &mut evun, &mut erx2, &mut ern2,
            );
            taylor3_eval_masked_col::<true>(
                &a0, &a1, &a2, ms, inv3, &mut evm, &mut evmx, &mut evmn, &mut erxm, &mut ernm,
            );
        }
        for i in 0..len {
            let w = eval_work3_f32_scalar(a0[i], a1[i], a2[i], inv3);
            assert_f32_ieee_eq(evu[i], w);
            if ms[i] {
                assert_f32_ieee_eq(evm[i], w);
            }
        }
        assert_eq!(
            (evux.to_bits(), evun.to_bits()),
            (eawx.to_bits(), eawn.to_bits())
        );
        assert_eq!(
            (erx2.to_bits(), ern2.to_bits()),
            (earx.to_bits(), earn.to_bits())
        );
        assert_eq!(
            (evmx.to_bits(), evmn.to_bits()),
            (ebwx.to_bits(), ebwn.to_bits())
        );
        assert_eq!(
            (erxm.to_bits(), ernm.to_bits()),
            (ebrx.to_bits(), ebrn.to_bits())
        );
    }
}

#[test]
fn tile32_avx2_unmasked_and_mask32_class_match_scalar() {
    if !has_avx2_fma() {
        return;
    }
    assert_eq!(mask32_class(&[false; 32]), Mask32::AllOff);
    assert_eq!(mask32_class(&[true; 32]), Mask32::AllOn);
    let mut mixed = [true; 32];
    mixed[17] = false;
    assert_eq!(mask32_class(&mixed), Mask32::Mixed);

    let inv2 = [1.2_f32, -0.3, -0.3, 2.4];
    let mut r0: [f32; 32] = std::array::from_fn(|i| ((i as f32) * 0.37).sin() * 4.0);
    let mut r1: [f32; 32] = std::array::from_fn(|i| ((i as f32) * 0.53).cos() * 3.0);
    let k00: [f32; 32] = std::array::from_fn(|i| (i as f32) * 0.03 + 0.1);
    let k01: [f32; 32] = std::array::from_fn(|i| (i as f32) * -0.02 + 0.05);
    let k11: [f32; 32] = std::array::from_fn(|i| (i as f32) * 0.04 + 0.2);
    let (mut er0, mut er1) = (r0, r1);
    let (mut w_ev, mut w_ss) = ([0.0_f32; 32], [0.0_f32; 32]);
    let (mut emx, mut emn, mut erx, mut ern) = (
        f32::NEG_INFINITY,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::INFINITY,
    );
    // SAFETY: AVX2+FMA verified above.
    unsafe {
        taylor2_eval_tile32_unmasked::<true>(
            inv2, &r0, &r1, &mut w_ev, &mut emx, &mut emn, &mut erx, &mut ern,
        );
    }
    for i in 0..32 {
        assert_eq!(
            w_ev[i].to_bits(),
            eval_work2_f32_scalar(r0[i], r1[i], inv2).to_bits()
        );
    }
    let (mut smx, mut smn, mut srx, mut srn) = (
        f32::NEG_INFINITY,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::INFINITY,
    );
    // SAFETY: AVX2+FMA verified above.
    unsafe {
        taylor2_sub_solve_tile32_unmasked::<true>(
            0.6, -0.25, inv2, &mut r0, &mut r1, &k00, &k01, &k11, &mut w_ss, &mut smx, &mut smn,
            &mut srx, &mut srn,
        );
    }
    let (mut omx, mut omn, mut orx, mut orn) = (
        f32::NEG_INFINITY,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::INFINITY,
    );
    for i in 0..32 {
        let nr0 = er0[i] - 0.6 * k00[i] - (-0.25) * k01[i];
        let nr1 = er1[i] - 0.6 * k01[i] - (-0.25) * k11[i];
        assert_eq!(r0[i].to_bits(), nr0.to_bits());
        assert_eq!(r1[i].to_bits(), nr1.to_bits());
        let w = eval_work2_f32_scalar(nr0, nr1, inv2);
        assert_eq!(w_ss[i].to_bits(), w.to_bits());
        fold_scalar_minmax_f32(w, &mut omx, &mut omn);
        fold_scalar_minmax_f32(nr0, &mut orx, &mut orn);
    }
    assert_eq!(
        (smx.to_bits(), smn.to_bits()),
        (omx.to_bits(), omn.to_bits())
    );
    assert_eq!(
        (srx.to_bits(), srn.to_bits()),
        (orx.to_bits(), orn.to_bits())
    );
    // SAFETY: AVX2+FMA verified above.
    unsafe { taylor2_sub_only_tile32(0.6, -0.25, &mut er0, &mut er1, &k00, &k01, &k11) };
    for i in 0..32 {
        assert_eq!(er0[i].to_bits(), r0[i].to_bits());
        assert_eq!(er1[i].to_bits(), r1[i].to_bits());
    }
}

#[test]
fn taylor_window_strips_end_to_end_match_scalar() {
    let shape = PlaneShape::new(40, 70);
    let len = shape.len();
    let tiles_x = shape.nx.div_ceil(TAYLOR_TILE_SIDE);
    let tiles_y = shape.ny.div_ceil(TAYLOR_TILE_SIDE);
    let mk_plane = |seed: f32| -> Vec<f32> {
        (0..len)
            .map(|i| ((i as f32) * 0.17 + seed).sin() * 2.5)
            .collect()
    };
    let (base0, base1, base2) = (mk_plane(0.1), mk_plane(0.7), mk_plane(1.3));
    let (k00, k01, k02) = (mk_plane(2.1), mk_plane(2.9), mk_plane(3.7));
    let (k11, k12, k22) = (mk_plane(4.3), mk_plane(5.1), mk_plane(5.9));
    // Build a support mask covering all-off (y in 0..32), all-on (y in 32..64), and mixed tail.
    let mut sup = vec![false; len];
    for x in 0..shape.nx {
        for y in 0..shape.ny {
            let on = if y < 32 {
                false
            } else if y < 64 {
                true
            } else {
                (x + y) % 2 == 0
            };
            sup[x * shape.ny + y] = on;
        }
    }
    let inv2 = [1.25_f32, -0.2, -0.2, 2.1];
    let inv3 = [1.1_f32, -0.2, 0.05, -0.2, 2.1, -0.15, 0.05, -0.15, 3.2];
    let (low, high) = ([2usize, 0usize], [37usize, 68usize]);

    for sup_opt in [None, Some(sup.as_slice())] {
        let (mut r0, mut r1) = (base0.clone(), base1.clone());
        let mut wt = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut wcb = vec![TileSummary::EMPTY; tiles_x];
        let mut rt = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut rcb = vec![TileSummary::EMPTY; tiles_x];
        eval_scale_strip_f32::<true>(
            shape,
            2,
            0,
            tiles_x - 1,
            &[r0.clone(), r1.clone()],
            sup_opt,
            &inv2,
            &mut wt,
            &mut wcb,
            Some((&mut rt, &mut rcb)),
            tiles_y,
        );
        sub_solve_strip2_f32::<true>(
            shape,
            shape.ny,
            low,
            high,
            low[0],
            low[1],
            0,
            tiles_x - 1,
            &mut r0,
            &mut r1,
            sup_opt,
            &k00,
            &k01,
            &k11,
            0.55,
            -0.2,
            inv2,
            &mut wt,
            &mut wcb,
            Some((&mut rt, &mut rcb)),
            tiles_y,
        );
        // Verify updated residuals bit-for-bit against scalar.
        for x in 0..shape.nx {
            for y in 0..shape.ny {
                let idx = x * shape.ny + y;
                let (e0, e1) = if x >= low[0] && x <= high[0] && y >= low[1] && y <= high[1] {
                    (
                        base0[idx] - 0.55 * k00[idx] - (-0.2) * k01[idx],
                        base1[idx] - 0.55 * k01[idx] - (-0.2) * k11[idx],
                    )
                } else {
                    (base0[idx], base1[idx])
                };
                assert_eq!(r0[idx].to_bits(), e0.to_bits());
                assert_eq!(r1[idx].to_bits(), e1.to_bits());
            }
        }
        // Re-evaluate via eval_scale_strip_f32 & eval_rhs0_strip_f32 and check exact extrema match.
        let mut wt2 = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut wcb2 = vec![TileSummary::EMPTY; tiles_x];
        let mut rt2 = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut rcb2 = vec![TileSummary::EMPTY; tiles_x];
        eval_scale_strip_f32::<true>(
            shape,
            2,
            0,
            tiles_x - 1,
            &[r0.clone(), r1.clone()],
            sup_opt,
            &inv2,
            &mut wt2,
            &mut wcb2,
            Some((&mut rt2, &mut rcb2)),
            tiles_y,
        );
        assert_eq!(wt, wt2);
        assert_eq!(wcb, wcb2);
        assert_eq!(rt, rt2);
        assert_eq!(rcb, rcb2);

        let mut rt3 = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut rcb3 = vec![TileSummary::EMPTY; tiles_x];
        eval_rhs0_strip_f32(
            shape,
            0,
            tiles_x - 1,
            &r0,
            sup_opt,
            &mut rt3,
            &mut rcb3,
            tiles_y,
        );
        assert_eq!(rt, rt3);
        assert_eq!(rcb, rcb3);

        // 3-term strip update parity
        let (mut a0, mut a1, mut a2) = (base0.clone(), base1.clone(), base2.clone());
        let mut wt3 = vec![TileSummary::EMPTY; tiles_x * tiles_y];
        let mut wcb3 = vec![TileSummary::EMPTY; tiles_x];
        sub_solve_strip3_f32::<false>(
            shape,
            shape.ny,
            low,
            high,
            low[0],
            low[1],
            0,
            tiles_x - 1,
            &mut a0,
            &mut a1,
            &mut a2,
            sup_opt,
            [&k00, &k01, &k02, &k11, &k12, &k22],
            [0.55, -0.2, 0.15],
            inv3,
            &mut wt3,
            &mut wcb3,
            None,
            tiles_y,
        );
        for x in 0..shape.nx {
            for y in 0..shape.ny {
                let idx = x * shape.ny + y;
                let (e0, e1, e2) = if x >= low[0] && x <= high[0] && y >= low[1] && y <= high[1] {
                    (
                        base0[idx] - 0.55 * k00[idx] - (-0.2) * k01[idx] - 0.15 * k02[idx],
                        base1[idx] - 0.55 * k01[idx] - (-0.2) * k11[idx] - 0.15 * k12[idx],
                        base2[idx] - 0.55 * k02[idx] - (-0.2) * k12[idx] - 0.15 * k22[idx],
                    )
                } else {
                    (base0[idx], base1[idx], base2[idx])
                };
                assert_eq!(a0[idx].to_bits(), e0.to_bits());
                assert_eq!(a1[idx].to_bits(), e1.to_bits());
                assert_eq!(a2[idx].to_bits(), e2.to_bits());
            }
        }
    }
}
