// SPDX-License-Identifier: LGPL-3.0-or-later

use std::hint::black_box;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

use casa_core::Correlation::{XX, XY, YX, YY};
use casa_imaging_model::PolarizationCoordinate::{LinearXx, StokesI, StokesQ, StokesU, StokesV};
use num_complex::Complex64;

use super::*;
use crate::convolution::RowContext;
use crate::geometry::{GridPadding, ImageExtent, PaddingFactor};
use crate::polarization::PolarizationRouting;
use crate::spheroidal::Spheroidal;
use crate::weighting::{DensityCellRule, DensityGrid, DensityGridShape};
use crate::{GridPrecision, SpectralKernel};

fn make_op(nc: u32, npol: usize) -> MeasurementOperator {
    let g = GridGeometry::new(
        ImageExtent {
            shape: [256; 2],
            increment_rad: [-1.6e-5, 1.6e-5],
            reference_pixel: [128; 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let (c, r): (&[_], &[_]) = match npol {
        1 => (&[XX], &[LinearXx]),
        2 => (&[XX, YY], &[StokesI, StokesQ]),
        _ => (&[XX, XY, YX, YY], &[StokesI, StokesQ, StokesU, StokesV]),
    };
    let pol = PolarizationRouting::compile(c, r).unwrap();
    let cf = Box::new(Spheroidal::new(&g, &pol));
    MeasurementOperator::new(
        g,
        Basis::ChannelLocal { planes: nc },
        pol,
        cf,
        GridPrecision::F32,
    )
}

fn mk_row<'a>(
    (uvw_m, phase_shift_m): ([f64; 3], f64),
    (f, v, w, fl): (&'a [f64], &'a [Complex32], &'a [f32], &'a [bool]),
) -> NativeRow<'a> {
    let context = RowContext {
        antennas: [0, 1],
        antenna_types: [0, 0],
        time_s: 0.0,
        field: 0,
        spectral_window: 0,
        parallactic_angle_rad: [0.0; 2],
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
    };
    NativeRow {
        uvw_m,
        phase_shift_m,
        pointing_offset_rad: [0.0; 2],
        frequencies_hz: f,
        selection_centres_hz: None,
        values: v,
        weights: super::super::RowWeights::Full(w),
        flags: super::super::RowFlags::Bool(fl),
        row_flag: false,
        context,
    }
}

fn ref_place(
    r: &SpectralResampler,
    op: &MeasurementOperator,
    wt: &WeightingGeneration,
    row: &NativeRow<'_>,
    win: PlaneRange,
    slots: Option<WeightSlots<'_>>,
    mut emit: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let Some(ax) = r.linear_axis() else {
        return false;
    };
    let nat = row.frequencies_hz;
    let pair = r.prediction_pair(nat, row.selection_centres_hz);
    let act = if nat.len() > 1 && win.end > 0 {
        r.interpolated_planes(ax, Order::Linear, nat, row.selection_centres_hz)
            .and_then(|d| {
                let (s, e) = ((*d.start()).max(win.start), (*d.end()).min(win.end - 1));
                (s <= e).then(|| PlaneRange::new(s, e + 1))
            })
    } else {
        None
    };
    let nw = pair[1] - pair[0];
    let pc = if nw != 0.0 && (ax.increment_hz / nw).is_finite() {
        ax.fine_samples_per_plane((ax.increment_hz / nw).abs(), nw, pair)
    } else {
        1
    };
    let fi = ax.increment_hz / pc as f64;
    let fs = if pc > 1 {
        ax.first_hz - ax.increment_hz / 2.0 + fi / 2.0
    } else {
        ax.first_hz
    };
    let (cf, geo, basis, hp) = (op.cf(), op.geometry(), r.basis, row.phase_shift_m != 0.0);
    let (mut pred, mut bad) = (RowPlacing::new(cf, geo, row).unwrap(), false);
    let mut pcache = vec![None::<Option<(f64, f64, CfKey, bool)>>; act.map_or(0, PlaneRange::len)];
    let leg = |ch: usize, a: PlaneRange| {
        let mut o = NativeLegs::EMPTY;
        if r.prediction_channel(ax, Order::Linear, nat[ch], nw) != -1 {
            let l = (((nat[ch] - fs) / fi).floor().max(0.0) as usize)
                .min(ax.channels as usize * pc - 2);
            let fr = (nat[ch] - (fs + l as f64 * fi))
                / ((fs + (l + 1) as f64 * fi) - (fs + l as f64 * fi));
            if a.contains((l / pc) as u32) {
                o.push((l / pc) as u32, 1.0 - fr);
            }
            if a.contains(((l + 1) / pc) as u32) {
                o.push(((l + 1) / pc) as u32, fr);
            }
        }
        o
    };
    r.place_with::<false>(
        op,
        wt,
        row,
        (true, slots),
        None,
        |p, _, v, ws, src, _, f| {
            if bad {
                return;
            }
            let Some(pl) = pred.as_mut() else {
                return emit(p, v, ws, [None, None]);
            };
            if nat.len() == 1 {
                let leg = win
                    .contains(p.plane)
                    .then(|| locate_sample(cf, geo, basis, row, p.plane, (f, Some(0)), pl))
                    .flatten()
                    .map(|(q, _)| {
                        (
                            p.plane,
                            1.0,
                            Complex32::new(1.0, 0.0),
                            q.cf,
                            q.prediction_w_positive,
                        )
                    });
                return emit(p, v, ws, [leg, None]);
            }
            let Some(a) = act else {
                return emit(p, v, ws, [None, None]);
            };
            let m = match src {
                SampleSource::Channel(c) => Some(leg(c, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } if rf <= f64::EPSILON => Some(leg(l, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } if rf >= 1.0 - f64::EPSILON => Some(leg(l + 1, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } => NativeLegs::merge(leg(l, a), 1.0 - rf, leg(l + 1, a), rf),
                SampleSource::Cubic { .. } => None,
            };
            let Some(m) = m else {
                bad = true;
                return;
            };
            let (mut legs, mut n) = ([None, None], 0);
            for s in 0..2 {
                let pln = m.planes[s];
                if pln == NO_CELL {
                    break;
                }
                let idx = (pln - a.start) as usize;
                let h = pcache[idx].unwrap_or_else(|| {
                    let pz = ax.centre_hz(pln);
                    let x = locate_sample(cf, geo, basis, row, pln, (pz, None), pl)
                        .map(|(q, _)| (pz, q.phase, q.cf, q.prediction_w_positive));
                    pcache[idx] = Some(x);
                    x
                });
                if let Some((pz, pp, pcf, pw)) = h {
                    let al = if !hp || p.phase - pp == 0.0 {
                        Complex32::new(m.weights[s] as f32, 0.0)
                    } else {
                        let c = Complex64::from_polar(m.weights[s], p.phase - pp);
                        Complex32::new(c.re as f32, c.im as f32)
                    };
                    legs[n] = Some((pln, if pz == f { 1.0 } else { pz / f }, al, pcf, pw));
                    n += 1;
                }
            }
            emit(p, v, ws, legs);
        },
    )
    .unwrap();
    !bad
}

#[test]
fn fast_planes_matches_reference() {
    for inc in [1.0e6, -1.0e6] {
        let ax = SpectralAxis::new(if inc > 0.0 { 1e9 } else { 1.007e9 }, inc, 8).unwrap();
        let res = SpectralResampler::channel_local(ax.clone(), SpectralKernel::Linear);
        let cases = [
            (1.001e9, 1e5, 32),
            (1.005e9, -1e5, 32),
            (0.999e9, 2e5, 80),
            (1.01e9, -2e5, 80),
            (0.998e9, 5e5, 3),
            (1.0085e9, -5e5, 3),
            (0.95e9, 1e5, 10),
            (1.05e9, 1e5, 10),
            (0.99e9, 5e7, 4),
            (1.002e9, 1e5, 2),
            (1.0002e9, -1e5, 2),
        ];
        for (s, st, n) in cases {
            let nat: Vec<f64> = (0..n).map(|i| s + i as f64 * st).collect();
            assert_eq!(
                fast_planes(&ax, &nat, nat[1] - nat[0]),
                res.interpolated_planes(&ax, Order::Linear, &nat, None)
            );
        }
    }
}

#[test]
fn parity_covers_signs_flags_windows_and_overflow() {
    let c = |nc, npol, f0, inc, nf, ns, cnt, sh, us, (w0, w1), uvw| {
        let f: Vec<f64> = (0..cnt).map(|i| nf + i as f64 * ns).collect();
        let v: Vec<Complex32> = (0..cnt * npol)
            .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
            .collect();
        let (w, mut fl, st) = (
            vec![1.25; cnt * npol],
            vec![false; cnt * npol],
            vec![0.85; cnt],
        );
        if cnt >= 10 {
            fl[npol] = true;
            fl[3 * npol..5 * npol].fill(true);
        }
        let (op, res, row, win) = (
            make_op(nc, npol),
            SpectralResampler::channel_local(
                SpectralAxis::new(f0, inc, nc).unwrap(),
                SpectralKernel::Linear,
            ),
            mk_row((uvw, sh), (&f, &v, &w, &fl)),
            PlaneRange::new(w0, w1),
        );
        let (wt, sl) = (
            if us {
                WeightingGeneration::StoredCube
            } else {
                WeightingGeneration::Natural { taper: None }
            },
            us.then_some(WeightSlots::StoredCube(&st)),
        );
        let (mut fv, mut rv) = (Vec::new(), Vec::new());
        let ok_f = res
            .place_each_linear_pair(&op, &wt, &row, win, sl, |p, x, y, l| {
                fv.push((p, x.to_vec(), y.to_vec(), l))
            })
            .unwrap();
        let ok_r = ref_place(&res, &op, &wt, &row, win, sl, |p, x, y, l| {
            rv.push((p, x.to_vec(), y.to_vec(), l))
        });
        assert_eq!((ok_f, fv.len()), (ok_r, rv.len()));
        for (a, b) in fv.iter().zip(&rv) {
            assert_eq!((a.0, a.1.len()), (b.0, b.1.len()));
            for k in 0..a.1.len() {
                assert!((a.1[k] - b.1[k]).norm() <= 1e-5 && a.2[k].to_bits() == b.2[k].to_bits());
            }
            for s in 0..2 {
                if let (Some(x), Some(y)) = (a.3[s], b.3[s]) {
                    assert!(
                        (x.0, x.1.to_bits(), x.3, x.4) == (y.0, y.1.to_bits(), y.3, y.4)
                            && (x.2 - y.2).norm() <= 1e-5
                    );
                } else {
                    assert_eq!(a.3[s], b.3[s]);
                }
            }
        }
    };
    let (u, u2, u3) = ([150., -90., 20.], [120., -80., 10.], [2.5e4, 0., 0.]);
    let (u4, u5, f, g) = ([100., 50., 5.], [100., -50., 0.], 1e9, 1.1e9);
    let (w08, w04) = ((0, 8), (0, 4));
    c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.0, true, w08, u);
    c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.025, true, w08, u);
    c(4, 4, f, 6.4e6, 0.996e9, 1e5, 260, 1e4, true, w04, u);
    c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.025, false, w08, u);
    c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.02, true, (2, 5), u);
    c(8, 4, f, 6.4e6, 0.996e9, 1e5, 100, 0.02, true, (6, 8), u);
    c(4, 4, f, 6.4e6, 0.996e9, 1e5, 100, 0.0, true, (0, 0), u);
    c(4, 4, f, 6.4e6, 0.996e9, 1e5, 260, 0.01, true, w04, u3);
    c(4, 2, f, 2.5e7, 1.12e9, -1e7, 16, 0.03, true, w04, u2);
    c(4, 1, g, -2.5e7, 0.98e9, 1e7, 16, 0.03, true, w04, u2);
    c(4, 4, g, -2.5e7, 1.15e9, -1e7, 16, 0.03, false, w04, u2);
    c(4, 2, f, 2e7, 1.02e9, 1e7, 1, 0.02, true, w04, u4);
    c(4, 1, f, 0.5e7, 0.993e9, 1e7, 6, 0.0, false, w04, u5);
    // Exact fine-grid alignment (`rf == 0.0`) exercises endpoint fast path.
    c(8, 4, f, 6.4e6, 0.99685e9, 1e5, 512, 0.0, true, w08, u);
    // Zero-weight interior run and off-grid batch-4 flush with phase rotation.
    let fz: Vec<f64> = (0..64).map(|i| 0.99685e9 + i as f64 * 1e5).collect();
    let vz: Vec<Complex32> = (0..64 * 4)
        .map(|i| Complex32::new((i as f32 * 0.13).sin(), -(i as f32 * 0.17).cos()))
        .collect();
    let wz = vec![1.25_f32; 64 * 4];
    let flz = vec![false; 64 * 4];
    let mut stz = vec![0.85_f32; 64];
    stz[12..24].fill(0.0);
    stz[40] = 0.0;
    for sh in [0.0, 0.025] {
        for uvw in [u, [1.8e3, -1.2e3, 15.0]] {
            let op = make_op(8, 4);
            let res = SpectralResampler::channel_local(
                SpectralAxis::new(f, 6.4e6, 8).unwrap(),
                SpectralKernel::Linear,
            );
            let row = mk_row((uvw, sh), (&fz, &vz, &wz, &flz));
            let (wt, sl, win) = (
                WeightingGeneration::StoredCube,
                Some(WeightSlots::StoredCube(&stz)),
                PlaneRange::new(0, 8),
            );
            let (mut fv, mut rv) = (Vec::new(), Vec::new());
            assert!(
                res.place_each_linear_pair(&op, &wt, &row, win, sl, |p, x, y, l| {
                    fv.push((p, x.to_vec(), y.to_vec(), l));
                })
                .unwrap()
            );
            assert!(ref_place(&res, &op, &wt, &row, win, sl, |p, x, y, l| {
                rv.push((p, x.to_vec(), y.to_vec(), l));
            }));
            assert_eq!(fv.len(), rv.len());
            for (a, b) in fv.iter().zip(&rv) {
                assert_eq!(a.0, b.0);
                for k in 0..4 {
                    assert!((a.1[k] - b.1[k]).norm() <= 1e-5);
                    assert_eq!(a.2[k].to_bits(), b.2[k].to_bits());
                }
                for s in 0..2 {
                    if let (Some(x), Some(y)) = (a.3[s], b.3[s]) {
                        assert_eq!(
                            (x.0, x.1.to_bits(), x.3, x.4),
                            (y.0, y.1.to_bits(), y.3, y.4)
                        );
                        assert!((x.2 - y.2).norm() <= 1e-5);
                    } else {
                        assert_eq!(a.3[s], b.3[s]);
                    }
                }
            }
        }
    }
}

#[test]
fn cube_density_direct_cache_matches_uncached_linear_pair_bitwise() {
    let op = make_op(8, 4);
    let ax = SpectralAxis::new(1.0e9, 6.4e6, 8).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Linear);
    let channels = 64usize;
    let freqs: Vec<f64> = (0..channels).map(|c| 0.99685e9 + c as f64 * 1e5).collect();
    let values: Vec<Complex32> = (0..channels * 4)
        .map(|i| Complex32::new((i as f32 * 0.11).sin(), -(i as f32 * 0.17).cos()))
        .collect();
    let weights = vec![1.5_f32; channels * 4];
    let mut flags = vec![false; channels * 4];
    flags[7 * 4] = true;
    flags[20 * 4..22 * 4].fill(true);
    let row = mk_row(
        ([140.0, -75.0, 12.0], 0.0),
        (&freqs, &values, &weights, &flags),
    );
    let image = op.geometry().image();
    let shape = DensityGridShape {
        width: image.shape[0],
        height: image.shape[1],
        planes: 12,
        padding: 2,
        box_half_width: 0,
        increment_rad: image.increment_rad,
        rule: DensityCellRule::Cube,
        fields: None,
    };
    let mut density_buf = crate::sample::SampleBuffer::new(1);
    res.place_density(&op, &row, &shape, &mut density_buf)
        .unwrap();
    let mut grid = DensityGrid::new(shape);
    grid.accumulate(&density_buf.block());
    let wt = WeightingGeneration::density(grid, Some(0.5), None, None).unwrap();
    let slots: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();

    // Pass 1 fills cube DirectCache through place_each.
    res.place_each(
        &op,
        &wt,
        &row,
        Some(WeightSlots::DirectCache {
            slots: &slots,
            filled: false,
        }),
        |_, _, _| {},
    )
    .unwrap();
    assert!(slots.iter().any(|s| s.load(Ordering::Relaxed) != 0));

    let win = PlaneRange::new(0, 8);
    let mut cached = Vec::new();
    let mut uncached = Vec::new();
    let ok_c = res
        .place_each_linear_pair(
            &op,
            &wt,
            &row,
            win,
            Some(WeightSlots::DirectCache {
                slots: &slots,
                filled: true,
            }),
            |p, v, w, l| cached.push((p, v.to_vec(), w.to_vec(), l)),
        )
        .unwrap();
    let ok_u = res
        .place_each_linear_pair(&op, &wt, &row, win, None, |p, v, w, l| {
            uncached.push((p, v.to_vec(), w.to_vec(), l))
        })
        .unwrap();
    assert_eq!((ok_c, cached.len()), (ok_u, uncached.len()));
    assert!(!cached.is_empty());
    for (a, b) in cached.iter().zip(&uncached) {
        assert_eq!(a.0, b.0);
        assert_eq!(
            a.1.iter()
                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                .collect::<Vec<_>>(),
            b.1.iter()
                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            a.2.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            b.2.iter().map(|x| x.to_bits()).collect::<Vec<_>>()
        );
        assert_eq!(a.3, b.3);
    }

    // Partial cube DirectCache (edge + interior unflagged slots cleared to 0,
    // mimicking pass-1 RFI-adjacent or LSRK-shifted unvisited channels) must
    // still enter `place_iquv_fast` and match uncached output bitwise.
    slots[0].store(0, Ordering::Relaxed);
    slots[30].store(0, Ordering::Relaxed);
    slots[channels - 1].store(0, Ordering::Relaxed);
    let mut partial = Vec::new();
    let mut stats = PlaceStats::default();
    let ok_p = res
        .place_each_linear_pair_counted(
            &op,
            &wt,
            &row,
            win,
            Some(WeightSlots::DirectCache {
                slots: &slots,
                filled: true,
            }),
            Some(&mut stats),
            |p, v, w, l| partial.push((p, v.to_vec(), w.to_vec(), l)),
        )
        .unwrap();
    assert_eq!((ok_p, partial.len()), (ok_u, uncached.len()));
    assert_eq!(stats.iquv_fast_rows, 1);
    assert_eq!(stats.linear_fallback_rows, 0);
    assert!(stats.iquv_fast > 0);
    assert!(stats.linear_partial_cache_samples > 0);
    assert_linear_pair_located_matches_bitwise(
        &op,
        &res,
        &wt,
        &row,
        win,
        Some(WeightSlots::DirectCache {
            slots: &slots,
            filled: true,
        }),
    );
    for (a, b) in partial.iter().zip(&uncached) {
        assert_eq!(a.0, b.0);
        assert_eq!(
            a.1.iter()
                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                .collect::<Vec<_>>(),
            b.1.iter()
                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            a.2.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            b.2.iter().map(|x| x.to_bits()).collect::<Vec<_>>()
        );
        assert_eq!(a.3, b.3);
    }
}

#[test]
fn micro_bench_linear_pair_3c75_like() {
    let (op, res, win) = (
        make_op(8, 4),
        SpectralResampler::channel_local(
            SpectralAxis::new(1e9, 6.4e6, 8).unwrap(),
            SpectralKernel::Linear,
        ),
        PlaneRange::new(0, 8),
    );
    let f: Vec<f64> = (0..512).map(|c| 0.9968e9 + c as f64 * 1e5).collect();
    let u: Vec<[f64; 3]> = (0..1000)
        .map(|r| {
            let t = r as f64;
            [
                120. + (t * 0.7).sin() * 400.,
                -80. + (t * 0.5).cos() * 350.,
                (t * 0.3).sin() * 40.,
            ]
        })
        .collect();
    let v: Vec<Complex32> = (0..2048)
        .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
        .collect();
    let (w, fl, st) = (vec![1.25; 2048], vec![false; 2048], vec![0.85; 512]);
    let (mut fb, mut rb, mut ns);
    for (lbl, sh, us) in [
        ("w64_iquv_stored_nophase", 0.0, true),
        ("w64_iquv_stored_phase", 0.025, true),
        ("w64_iquv_natural_nophase", 0.0, false),
    ] {
        let wt = if us {
            WeightingGeneration::StoredCube
        } else {
            WeightingGeneration::Natural { taper: None }
        };
        let sl = us.then_some(WeightSlots::StoredCube(&st));
        let run = |is_ref: bool| {
            let (t, mut acc, mut cnt) = (Instant::now(), 0u64, 0usize);
            let mut cb = |p: Placement, x: &[Complex32], y: &[f32], l: [LinearLeg; 2]| {
                cnt += 1;
                acc = acc.wrapping_add(u64::from(p.plane));
                black_box((p.u, x[0], y[0], l[0]));
            };
            for &uvw in &u {
                let row = mk_row((uvw, sh), (&f, &v, &w, &fl));
                let ok = if is_ref {
                    ref_place(&res, &op, &wt, &row, win, sl, &mut cb)
                } else {
                    res.place_each_linear_pair(&op, &wt, &row, win, sl, &mut cb)
                        .unwrap()
                };
                assert!(ok);
            }
            (t.elapsed().as_secs_f64() * 1e3, acc, cnt)
        };
        (fb, rb, ns) = (f64::INFINITY, f64::INFINITY, 0);
        for pass in 0..6 {
            let ((fm, af, cf), (rm, ar, _)) = (run(false), run(true));
            assert_eq!(af, ar);
            if pass > 0 {
                (fb, rb, ns) = (fb.min(fm), rb.min(rm), cf);
            }
        }
        let (fn_, rn_) = (fb * 1e6 / ns as f64, rb * 1e6 / ns as f64);
        eprintln!(
            "linear_pair {lbl} ({ns}): fast={fb:.2}ms ({fn_:.1}ns) ref={rb:.2}ms ({rn_:.1}ns) {:.2}x",
            rb / fb.max(1e-9)
        );
    }
}

fn assert_linear_pair_located_matches_bitwise(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    wt: &WeightingGeneration,
    row: &NativeRow<'_>,
    win: PlaneRange,
    slots: Option<WeightSlots<'_>>,
) {
    let mut expected = Vec::new();
    let mut stats_exp = PlaceStats::default();
    let ok_exp = res
        .place_each_linear_pair_counted(
            op,
            wt,
            row,
            win,
            slots,
            Some(&mut stats_exp),
            |p, v, w, l| {
                let ov = op.cf().gridding_oversampling(p.cf);
                let loc = op.geometry().locate(p.u, p.v, ov);
                expected.push((
                    p.u.to_bits(),
                    p.v.to_bits(),
                    p.w.to_bits(),
                    p.phase.to_bits(),
                    p.plane,
                    p.spectral.to_bits(),
                    p.cf,
                    p.prediction_w_positive,
                    Some(loc),
                    v.iter()
                        .map(|z| (z.re.to_bits(), z.im.to_bits()))
                        .collect::<Vec<_>>(),
                    w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                    l.map(|x| {
                        x.map(|(pl, fs, a, cf, wp)| {
                            (pl, fs.to_bits(), a.re.to_bits(), a.im.to_bits(), cf, wp)
                        })
                    }),
                ));
            },
        )
        .unwrap();
    let mut got = Vec::new();
    let mut stats_got = PlaceStats::default();
    let ok_got = res
        .place_each_linear_pair_located_counted(
            op,
            wt,
            row,
            win,
            slots,
            Some(&mut stats_got),
            |p, loc, v, w, l| {
                got.push((
                    p.u.to_bits(),
                    p.v.to_bits(),
                    p.w.to_bits(),
                    p.phase.to_bits(),
                    p.plane,
                    p.spectral.to_bits(),
                    p.cf,
                    p.prediction_w_positive,
                    loc,
                    v.iter()
                        .map(|z| (z.re.to_bits(), z.im.to_bits()))
                        .collect::<Vec<_>>(),
                    w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                    l.map(|x| {
                        x.map(|(pl, fs, a, cf, wp)| {
                            (pl, fs.to_bits(), a.re.to_bits(), a.im.to_bits(), cf, wp)
                        })
                    }),
                ));
            },
        )
        .unwrap();
    assert_eq!(ok_got, ok_exp);
    assert_eq!(got, expected);
    assert_eq!(stats_got, stats_exp);
}

#[test]
fn linear_pair_located_counted_matches_bitwise_across_all_paths() {
    let cases = [
        (8, 4, 1.0e9, 6.4e6, 0.996e9, 1.0e5, 64, 0.0, true, (0, 8)),
        (8, 4, 1.0e9, 6.4e6, 0.996e9, 1.0e5, 64, 0.025, true, (0, 8)),
        (8, 4, 1.0e9, 6.4e6, 0.996e9, 1.0e5, 64, 0.0, false, (2, 5)),
        (4, 2, 1.0e9, 2.5e7, 1.12e9, -1.0e7, 16, 0.03, true, (0, 4)),
        (4, 1, 1.1e9, -2.5e7, 0.98e9, 1.0e7, 16, 0.03, false, (0, 4)),
        (4, 2, 1.0e9, 2.0e7, 1.02e9, 1.0e7, 1, 0.02, true, (0, 4)),
        (4, 4, 1.0e9, 6.4e6, 0.996e9, 1.0e5, 16, 0.0, true, (0, 0)),
    ];
    for (nc, npol, f0, inc, nf, ns, cnt, sh, use_stored, (w0, w1)) in cases {
        let f: Vec<f64> = (0..cnt).map(|i| nf + i as f64 * ns).collect();
        let v: Vec<Complex32> = (0..cnt * npol)
            .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
            .collect();
        let (w, mut fl, st) = (
            vec![1.25; cnt * npol],
            vec![false; cnt * npol],
            vec![0.85; cnt],
        );
        if cnt >= 10 {
            fl[npol] = true;
        }
        let op = make_op(nc, npol);
        let res = SpectralResampler::channel_local(
            SpectralAxis::new(f0, inc, nc).unwrap(),
            SpectralKernel::Linear,
        );
        let row = mk_row(([150.0, -90.0, 20.0], sh), (&f, &v, &w, &fl));
        let wt = if use_stored {
            WeightingGeneration::StoredCube
        } else {
            WeightingGeneration::Natural { taper: None }
        };
        let sl = use_stored.then_some(WeightSlots::StoredCube(&st));
        assert_linear_pair_located_matches_bitwise(
            &op,
            &res,
            &wt,
            &row,
            PlaneRange::new(w0, w1),
            sl,
        );
    }
}

#[test]
fn linear_pair_fast_path_fires_and_matches_oracle_for_npol_1_2_4() {
    let ax = SpectralAxis::new(1.0e9, 6.4e6, 8).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Linear);
    let win = PlaneRange::new(0, 8);
    let base_freqs: Vec<f64> = (0..128).map(|i| 0.996e9 + i as f64 * 2.0e5).collect();
    let gapped_freqs: Vec<f64> = (0..128)
        .filter(|c| !(30..38).contains(c) && *c != 80)
        .map(|i| 0.996e9 + i as f64 * 2.0e5)
        .collect();
    let desc_freqs: Vec<f64> = base_freqs.iter().copied().rev().collect();

    for npol in [1usize, 2, 4] {
        let op = make_op(8, npol);
        for (label, freqs, expect_fast) in [
            ("ascending", &base_freqs, true),
            ("gapped", &gapped_freqs, true),
            ("descending", &desc_freqs, false),
        ] {
            let nch = freqs.len();
            let v: Vec<Complex32> = (0..nch * npol)
                .map(|i| Complex32::new((i as f32 * 0.11).sin(), -(i as f32 * 0.17).cos()))
                .collect();
            let mut w: Vec<f32> = (0..nch * npol)
                .map(|i| 0.8 + (i % 7) as f32 * 0.15)
                .collect();
            if npol == 1 {
                w[0] = f32::MAX * 0.75; // would overflow `(w + w) * 0.5`
            }
            let mut fl = vec![false; nch * npol];
            fl[npol] = true;
            fl[10 * npol..12 * npol].fill(true);
            let st: Vec<f32> = (0..nch).map(|c| 0.5 + (c % 5) as f32 * 0.2).collect();

            for phase in [0.0, 0.025] {
                for use_stored in [true, false] {
                    let row = mk_row(([150.0, -90.0, 20.0], phase), (freqs, &v, &w, &fl));
                    let wt = if use_stored {
                        WeightingGeneration::StoredCube
                    } else {
                        WeightingGeneration::Natural { taper: None }
                    };
                    let sl = use_stored.then_some(WeightSlots::StoredCube(&st));
                    let mut stats = PlaceStats::default();
                    let (mut fv, mut rv) = (Vec::new(), Vec::new());
                    let ok_f = res
                        .place_each_linear_pair_counted(
                            &op,
                            &wt,
                            &row,
                            win,
                            sl,
                            Some(&mut stats),
                            |p, x, y, l| fv.push((p, x.to_vec(), y.to_vec(), l)),
                        )
                        .unwrap();
                    let ok_r = ref_place(&res, &op, &wt, &row, win, sl, |p, x, y, l| {
                        rv.push((p, x.to_vec(), y.to_vec(), l))
                    });
                    assert_eq!((ok_f, fv.len()), (ok_r, rv.len()));
                    assert!(!fv.is_empty(), "{label} npol={npol} phase={phase}");
                    assert_eq!(stats.fallback_npol, 0);
                    if expect_fast {
                        assert_eq!(
                            stats.iquv_fast_rows, 1,
                            "{label} npol={npol} phase={phase} stored={use_stored}"
                        );
                        assert_eq!(stats.linear_fallback_rows, 0);
                        assert!(stats.iquv_fast > 0);
                    } else {
                        assert_eq!(stats.iquv_fast_rows, 0);
                        assert_eq!(stats.fallback_desc, 1);
                    }
                    for (a, b) in fv.iter().zip(&rv) {
                        assert_eq!((a.0, a.1.len()), (b.0, b.1.len()));
                        for k in 0..npol {
                            if phase == 0.0 {
                                assert_eq!(
                                    (a.1[k].re.to_bits(), a.1[k].im.to_bits()),
                                    (b.1[k].re.to_bits(), b.1[k].im.to_bits()),
                                    "{label} npol={npol} k={k}"
                                );
                            } else {
                                assert!((a.1[k] - b.1[k]).norm() <= 1e-5);
                            }
                            assert_eq!(a.2[k].to_bits(), b.2[k].to_bits());
                        }
                        for s in 0..2 {
                            if let (Some(x), Some(y)) = (a.3[s], b.3[s]) {
                                assert_eq!(
                                    (x.0, x.1.to_bits(), x.3, x.4),
                                    (y.0, y.1.to_bits(), y.3, y.4)
                                );
                                assert!((x.2 - y.2).norm() <= 1e-5);
                            } else {
                                assert_eq!(a.3[s], b.3[s]);
                            }
                        }
                    }
                    assert_linear_pair_located_matches_bitwise(&op, &res, &wt, &row, win, sl);
                }
            }
        }
    }
}
