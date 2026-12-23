// SPDX-License-Identifier: LGPL-3.0-or-later

use std::hint::black_box;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

use casa_core::Correlation::{LL, LR, RL, RR};
use casa_imaging_model::PolarizationCoordinate::{CircularRr, StokesI, StokesQ, StokesU, StokesV};
use num_complex::Complex64;

use super::super::weights::{cube_source_channel, sample_weight};
use super::super::{PlaceStats, RowPlacing, SpectralAxis, locate_sample, sample_flagged};
use super::*;
use crate::convolution::RowContext;
use crate::geometry::{GridGeometry, GridPadding, ImageExtent, PaddingFactor};
use crate::operator::Basis;
use crate::polarization::PolarizationRouting;
use crate::sample::SampleBuffer;
use crate::spheroidal::Spheroidal;
use crate::weighting::{DensityCellRule, DensityGrid, DensityGridShape};
use crate::{GridPrecision, SpectralKernel, WeightSlots};

fn make_op(planes: u32, npol: usize) -> MeasurementOperator {
    let g = GridGeometry::new(
        ImageExtent {
            shape: [256; 2],
            increment_rad: [-1.6e-5, 1.6e-5],
            reference_pixel: [128; 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let pol = match npol {
        1 => PolarizationRouting::compile(&[RR], &[CircularRr]).unwrap(),
        2 => PolarizationRouting::compile(&[RR, LL], &[StokesI, StokesQ]).unwrap(),
        4 => PolarizationRouting::compile(&[RR, RL, LR, LL], &[StokesI, StokesQ, StokesU, StokesV])
            .unwrap(),
        _ => unreachable!("unsupported test npol {npol}"),
    };
    let cf = Box::new(Spheroidal::new(&g, &pol));
    MeasurementOperator::new(
        g,
        Basis::ChannelLocal { planes },
        pol,
        cf,
        GridPrecision::F32,
    )
}

fn row_ctx() -> RowContext {
    RowContext {
        antennas: [0, 1],
        antenna_types: [0, 0],
        time_s: 0.0,
        field: 0,
        spectral_window: 0,
        parallactic_angle_rad: [0.0; 2],
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SampleBits {
    u: u64,
    v: u64,
    w: u64,
    phase: u64,
    plane: u32,
    spectral: u32,
    cf: CfKey,
    w_pos: bool,
    loc: Option<CellLocation>,
    vals: Vec<(u32, u32)>,
    wts: Vec<u32>,
}

fn scalar_reference(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    wt: &WeightingGeneration,
    row: &NativeRow<'_>,
    stored: Option<&[f32]>,
    narrow_scale: bool,
    with_loc: bool,
) -> Vec<SampleBits> {
    let npol = op.polarization().correlations().len();
    let mut out = Vec::new();
    let mut placing = RowPlacing::new(op.cf(), op.geometry(), row)
        .unwrap()
        .unwrap();
    res.for_each_sample(row, |plane, freq_hz, source| {
        if sample_flagged(row, npol, source) {
            return;
        }
        let Some((p, loc)) = locate_sample(
            op.cf(),
            op.geometry(),
            res.basis(),
            row,
            plane,
            (freq_hz, None),
            &mut placing,
        ) else {
            return;
        };
        let weight = if let Some(s) = stored {
            s[cube_source_channel(source)]
        } else {
            sample_weight(wt, row, npol, source, &p, None, (1.0, false))
        };
        if weight <= 0.0 {
            return;
        }
        let w64 = f64::from(weight);
        let (phasor, scale) = if p.phase == 0.0 {
            (Complex64::new(w64, 0.0), Complex32::new(weight, 0.0))
        } else {
            let ph = Complex64::from_polar(w64, p.phase);
            (ph, Complex32::new(ph.re as f32, ph.im as f32))
        };
        let vals = (0..npol)
            .map(|pol| {
                let v = res.value(row, npol, source, pol);
                let z = if p.phase == 0.0 {
                    if narrow_scale {
                        Complex32::new(v.re * weight, v.im * weight)
                    } else {
                        Complex32::new(
                            (f64::from(v.re) * w64) as f32,
                            (f64::from(v.im) * w64) as f32,
                        )
                    }
                } else if narrow_scale {
                    v * scale
                } else {
                    let s = Complex64::new(f64::from(v.re), f64::from(v.im)) * phasor;
                    Complex32::new(s.re as f32, s.im as f32)
                };
                (z.re.to_bits(), z.im.to_bits())
            })
            .collect();
        out.push(SampleBits {
            u: p.u.to_bits(),
            v: p.v.to_bits(),
            w: p.w.to_bits(),
            phase: p.phase.to_bits(),
            plane: p.plane,
            spectral: p.spectral.to_bits(),
            cf: p.cf,
            w_pos: p.prediction_w_positive,
            loc: with_loc.then_some(loc),
            vals,
            wts: vec![weight.to_bits(); npol],
        });
    });
    out
}

fn collect_bits(p: Placement, loc: Option<CellLocation>, v: &[Complex32], w: &[f32]) -> SampleBits {
    SampleBits {
        u: p.u.to_bits(),
        v: p.v.to_bits(),
        w: p.w.to_bits(),
        phase: p.phase.to_bits(),
        plane: p.plane,
        spectral: p.spectral.to_bits(),
        cf: p.cf,
        w_pos: p.prediction_w_positive,
        loc,
        vals: v.iter().map(|z| (z.re.to_bits(), z.im.to_bits())).collect(),
        wts: w.iter().map(|x| x.to_bits()).collect(),
    }
}

fn check_case(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    wt: &WeightingGeneration,
    row: &NativeRow<'_>,
    stored: Option<&[f32]>,
    expect_fast: bool,
) {
    let slots = stored.map(WeightSlots::StoredCube);
    for (narrow_scale, with_loc) in [(false, false), (false, true), (true, false)] {
        let mut stats = PlaceStats::default();
        let mut got = Vec::new();
        if with_loc {
            res.place_each_located_counted(op, wt, row, slots, Some(&mut stats), |p, loc, v, w| {
                got.push(collect_bits(p, Some(loc), v, w));
            })
            .unwrap();
        } else if narrow_scale {
            res.place_each_sourced_counted(
                op,
                wt,
                row,
                0,
                slots,
                Some(&mut stats),
                |p, v, w, _| {
                    got.push(collect_bits(p, None, v, w));
                },
            )
            .unwrap();
        } else {
            res.place_each_counted(op, wt, row, slots, Some(&mut stats), |p, v, w| {
                got.push(collect_bits(p, None, v, w));
            })
            .unwrap();
        }
        let exp = scalar_reference(op, res, wt, row, stored, narrow_scale, with_loc);
        assert_eq!(
            got,
            exp,
            "narrow={narrow_scale} with_loc={with_loc} expect_fast={expect_fast} stored={}",
            stored.is_some()
        );
        if expect_fast {
            assert_eq!(stats.iquv_fast_rows, 1);
            assert_eq!(stats.scalar_fallback, 0);
            assert_eq!(stats.iquv_fast, exp.len() as u64);
        } else {
            assert_eq!(stats.iquv_fast_rows, 0);
        }
    }
}

#[test]
fn linear_fast_matches_scalar_bitwise_and_handles_fallbacks() {
    // 3c75 #60-like w=64 (8 planes, 64 native ch/plane, ascending).
    let op = make_op(8, 4);
    let ax = SpectralAxis::new(2.551e9, 1.28e8, 8).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Linear);
    let nch = 64usize;
    let freqs: Vec<f64> = (0..nch).map(|c| 2.488e9 + c as f64 * 2.0e6).collect();
    let mut values: Vec<Complex32> = (0..nch * 4)
        .map(|i| Complex32::new((i as f32 * 0.19).sin(), -(i as f32 * 0.27).cos()))
        .collect();
    values[0] = Complex32::new(f32::from_bits(1), -0.0);
    values[1] = Complex32::new(1.0e-38, -1.0e-38);
    let mut weights: Vec<f32> = (0..nch * 4).map(|i| 0.5 + (i % 7) as f32 * 0.1).collect();
    weights[4] = -1.0;
    weights[5] = -2.0;
    weights[8] = f32::NAN;
    weights[12] = 0.0;
    weights[15] = 0.0;
    let mut flags = vec![false; nch * 4];
    flags[2 * 4] = true;
    flags[3 * 4 + 3] = true;
    flags[20 * 4] = true;
    flags[21 * 4] = true;
    let mut stored: Vec<f32> = (0..nch).map(|c| 0.25 + (c % 5) as f32 * 0.3).collect();
    stored[10] = 0.0;
    stored[11] = 0.0;
    let nat_wt = WeightingGeneration::Natural { taper: None };
    let row = NativeRow {
        uvw_m: [185.25, -240.75, 33.5],
        phase_shift_m: 0.0,
        pointing_offset_rad: [0.0; 2],
        frequencies_hz: &freqs,
        selection_centres_hz: None,
        values: &values,
        weights: super::super::RowWeights::Full(&weights),
        flags: super::super::RowFlags::Bool(&flags),
        row_flag: false,
        context: row_ctx(),
    };
    check_case(&op, &res, &nat_wt, &row, Some(&stored), true);
    check_case(&op, &res, &nat_wt, &row, None, true);
    // Selection centres shifted across sub-window.
    let sub_row = NativeRow {
        frequencies_hz: &freqs[8..56],
        selection_centres_hz: Some([freqs[0], freqs[1]]),
        values: &values[8 * 4..56 * 4],
        weights: super::super::RowWeights::Full(&weights[8 * 4..56 * 4]),
        flags: super::super::RowFlags::Bool(&flags[8 * 4..56 * 4]),
        ..row
    };
    check_case(&op, &res, &nat_wt, &sub_row, Some(&stored[8..56]), true);
    check_case(&op, &res, &nat_wt, &sub_row, None, true);
    // w < 1 (per_out == 1) and exact boundary frequencies.
    let op_fine = make_op(16, 4);
    let ax_fine = SpectralAxis::new(2.490e9, 1.0e6, 16).unwrap();
    let res_fine = SpectralResampler::channel_local(ax_fine, SpectralKernel::Linear);
    check_case(&op_fine, &res_fine, &nat_wt, &row, Some(&stored), true);
    check_case(&op_fine, &res_fine, &nat_wt, &row, None, true);
    // Fallbacks: phase shift, descending frequencies.
    let phased = NativeRow {
        phase_shift_m: 0.025,
        ..row
    };
    check_case(&op, &res, &nat_wt, &phased, Some(&stored), false);
    let desc_freqs: Vec<f64> = freqs.iter().copied().rev().collect();
    let desc = NativeRow {
        frequencies_hz: &desc_freqs,
        ..row
    };
    check_case(&op, &res, &nat_wt, &desc, Some(&stored), false);
    // npol=1 and npol=2 now take the fast path bitwise across stored & natural.
    for npol in [1usize, 2] {
        let op_p = make_op(8, npol);
        let row_p = NativeRow {
            values: &values[..nch * npol],
            weights: super::super::RowWeights::Full(&weights[..nch * npol]),
            flags: super::super::RowFlags::Bool(&flags[..nch * npol]),
            ..row
        };
        check_case(&op_p, &res, &nat_wt, &row_p, Some(&stored), true);
        check_case(&op_p, &res, &nat_wt, &row_p, None, true);
        // Descending and gapped channels match scalar reference bitwise.
        let desc_p = NativeRow {
            frequencies_hz: &desc_freqs,
            ..row_p
        };
        check_case(&op_p, &res, &nat_wt, &desc_p, Some(&stored), false);
        let mut gapped_freqs = Vec::new();
        let mut gapped_vals = Vec::new();
        let mut gapped_wts = Vec::new();
        let mut gapped_fl = Vec::new();
        let mut gapped_st = Vec::new();
        for c in (0..nch).filter(|c| !(16..24).contains(c) && *c != 41) {
            gapped_freqs.push(freqs[c]);
            gapped_vals.extend_from_slice(&values[c * npol..(c + 1) * npol]);
            gapped_wts.extend_from_slice(&weights[c * npol..(c + 1) * npol]);
            gapped_fl.extend_from_slice(&flags[c * npol..(c + 1) * npol]);
            gapped_st.push(stored[c]);
        }
        let gapped_p = NativeRow {
            frequencies_hz: &gapped_freqs,
            values: &gapped_vals,
            weights: super::super::RowWeights::Full(&gapped_wts),
            flags: super::super::RowFlags::Bool(&gapped_fl),
            ..row_p
        };
        check_case(&op_p, &res, &nat_wt, &gapped_p, Some(&gapped_st), true);
        check_case(&op_p, &res, &nat_wt, &gapped_p, None, true);
    }
    // Off-grid UVW drops cleanly.
    let off = NativeRow {
        uvw_m: [1.0e9, 0.0, 0.0],
        ..row
    };
    check_case(&op, &res, &nat_wt, &off, Some(&stored), true);
}

#[test]
fn linear_fast_promotes_cube_density_direct_cache_for_npol_1_2_4() {
    let ax = SpectralAxis::new(2.551e9, 1.28e8, 8).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Linear);
    let nch = 64usize;
    let freqs: Vec<f64> = (0..nch).map(|c| 2.488e9 + c as f64 * 2.0e6).collect();
    for npol in [1usize, 2, 4] {
        let op = make_op(8, npol);
        let values: Vec<Complex32> = (0..nch * npol)
            .map(|i| Complex32::new((i as f32 * 0.17).sin(), -(i as f32 * 0.23).cos()))
            .collect();
        let weights: Vec<f32> = (0..nch * npol)
            .map(|i| 0.75 + (i % 5) as f32 * 0.2)
            .collect();
        let mut flags = vec![false; nch * npol];
        flags[5 * npol] = true;
        flags[18 * npol..20 * npol].fill(true);
        let row = NativeRow {
            uvw_m: [160.0, -195.0, 22.0],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: &freqs,
            selection_centres_hz: None,
            values: &values,
            weights: super::super::RowWeights::Full(&weights),
            flags: super::super::RowFlags::Bool(&flags),
            row_flag: false,
            context: row_ctx(),
        };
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
        let mut density_buf = SampleBuffer::new(1);
        res.place_density(&op, &row, &shape, &mut density_buf)
            .unwrap();
        let mut grid = DensityGrid::new(shape);
        grid.accumulate(&density_buf.block());
        let wt = WeightingGeneration::density(grid, Some(0.5), None, None).unwrap();
        let slots: Vec<AtomicU32> = (0..nch).map(|_| AtomicU32::new(0)).collect();

        // Pass 1 (unfilled) now takes linear_fast and populates DirectCache
        // bitwise identically to an independent CubeWeightEvaluator oracle.
        let mut p1_stats = PlaceStats::default();
        let mut p1_got = Vec::new();
        res.place_each_located_counted(
            &op,
            &wt,
            &row,
            Some(WeightSlots::DirectCache {
                slots: &slots,
                filled: false,
            }),
            Some(&mut p1_stats),
            |p, loc, v, w| p1_got.push(collect_bits(p, Some(loc), v, w)),
        )
        .unwrap();
        assert_eq!(p1_stats.iquv_fast_rows, 1);
        assert_eq!(p1_stats.scalar_fallback, 0);
        assert!(slots.iter().any(|s| s.load(Ordering::Relaxed) != 0));
        // Verify bit-for-bit equality against CubeWeightEvaluator + StoredCube.
        let eval = res.cube_weight_evaluator(2).unwrap();
        let mut ref_cube = vec![0.0_f32; nch];
        eval.evaluate_row(&res, &op, &wt, &row, &mut ref_cube)
            .unwrap();
        let mut ref_out = Vec::new();
        res.place_each_located_counted(
            &op,
            &WeightingGeneration::StoredCube,
            &row,
            Some(WeightSlots::StoredCube(&ref_cube)),
            None,
            |p, loc, v, w| ref_out.push(collect_bits(p, Some(loc), v, w)),
        )
        .unwrap();
        assert_eq!(p1_got, ref_out, "npol={npol} Pass 1 unfilled DirectCache");

        // Full and partial filled DirectCache both take linear_fast bitwise.
        for partial in [false, true] {
            if partial {
                slots[0].store(0, Ordering::Relaxed);
                slots[30].store(0, Ordering::Relaxed);
                slots[nch - 1].store(0, Ordering::Relaxed);
            }
            let dc = Some(WeightSlots::DirectCache {
                slots: &slots,
                filled: true,
            });
            for (narrow_scale, with_loc) in [(false, false), (false, true), (true, false)] {
                let mut stats = PlaceStats::default();
                let mut got = Vec::new();
                if with_loc {
                    res.place_each_located_counted(
                        &op,
                        &wt,
                        &row,
                        dc,
                        Some(&mut stats),
                        |p, loc, v, w| got.push(collect_bits(p, Some(loc), v, w)),
                    )
                    .unwrap();
                } else if narrow_scale {
                    res.place_each_sourced_counted(
                        &op,
                        &wt,
                        &row,
                        0,
                        dc,
                        Some(&mut stats),
                        |p, v, w, _| got.push(collect_bits(p, None, v, w)),
                    )
                    .unwrap();
                } else {
                    res.place_each_counted(&op, &wt, &row, dc, Some(&mut stats), |p, v, w| {
                        got.push(collect_bits(p, None, v, w));
                    })
                    .unwrap();
                }
                let mut uncached = Vec::new();
                if with_loc {
                    res.place_each_located_counted(&op, &wt, &row, None, None, |p, loc, v, w| {
                        uncached.push(collect_bits(p, Some(loc), v, w));
                    })
                    .unwrap();
                } else if narrow_scale {
                    res.place_each_sourced_counted(&op, &wt, &row, 0, None, None, |p, v, w, _| {
                        uncached.push(collect_bits(p, None, v, w));
                    })
                    .unwrap();
                } else {
                    res.place_each_counted(&op, &wt, &row, None, None, |p, v, w| {
                        uncached.push(collect_bits(p, None, v, w));
                    })
                    .unwrap();
                }
                assert_eq!(
                    got, uncached,
                    "npol={npol} partial={partial} narrow={narrow_scale} loc={with_loc}"
                );
                assert_eq!(stats.iquv_fast_rows, 1);
                assert_eq!(stats.scalar_fallback, 0);
                assert_eq!(stats.iquv_fast, uncached.len() as u64);
                if partial {
                    assert!(stats.linear_partial_cache_samples > 0);
                }
            }
        }
    }
}

#[test]
fn micro_bench_linear_fast_3c75_60_mc1() {
    let op = make_op(8, 4);
    let ax = SpectralAxis::new(2.551e9, 1.28e8, 8).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Linear);
    let nch = 64usize;
    let rows = 4000usize;
    let freqs: Vec<f64> = (0..nch).map(|c| 2.488e9 + c as f64 * 2.0e6).collect();
    let values: Vec<Complex32> = (0..nch * 4)
        .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
        .collect();
    let weights = vec![1.25_f32; nch * 4];
    let flags = vec![false; nch * 4];
    let stored = vec![0.85_f32; nch];
    let nat_wt = WeightingGeneration::Natural { taper: None };
    let uvws: Vec<[f64; 3]> = (0..rows)
        .map(|r| {
            let t = r as f64;
            [
                100.0 + (t * 0.7).sin() * 250.0,
                -80.0 + (t * 0.5).cos() * 200.0,
                15.0,
            ]
        })
        .collect();
    let mk = |uvw| NativeRow {
        uvw_m: uvw,
        phase_shift_m: 0.0,
        pointing_offset_rad: [0.0; 2],
        frequencies_hz: &freqs,
        selection_centres_hz: None,
        values: &values,
        weights: super::super::RowWeights::Full(&weights),
        flags: super::super::RowFlags::Bool(&flags),
        row_flag: false,
        context: row_ctx(),
    };
    for use_stored in [true, false] {
        let slots = use_stored.then_some(WeightSlots::StoredCube(&stored));
        let (mut fast_ms, mut scalar_ms, mut cnt) = (f64::INFINITY, f64::INFINITY, 0usize);
        for pass in 0..4 {
            let t0 = Instant::now();
            let mut acc_f = 0usize;
            for &uvw in &uvws {
                let row = mk(uvw);
                res.place_each_located_counted(&op, &nat_wt, &row, slots, None, |p, loc, v, w| {
                    acc_f += 1;
                    black_box((p.plane, loc.x, loc.ox, v[0], w[0]));
                })
                .unwrap();
            }
            let fm = t0.elapsed().as_secs_f64() * 1e3;

            let t1 = Instant::now();
            let mut acc_s = 0usize;
            for &uvw in &uvws {
                let row = mk(uvw);
                let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                    .unwrap()
                    .unwrap();
                res.for_each_sample(&row, |plane, freq_hz, source| {
                    if sample_flagged(&row, 4, source) {
                        return;
                    }
                    let Some((p, loc)) = locate_sample(
                        op.cf(),
                        op.geometry(),
                        res.basis(),
                        &row,
                        plane,
                        (freq_hz, None),
                        &mut placing,
                    ) else {
                        return;
                    };
                    let weight = if use_stored {
                        stored[cube_source_channel(source)]
                    } else {
                        sample_weight(&nat_wt, &row, 4, source, &p, None, (1.0, false))
                    };
                    if weight <= 0.0 {
                        return;
                    }
                    let w64 = f64::from(weight);
                    let mut vals = [Complex32::default(); 4];
                    for (pol, out) in vals.iter_mut().enumerate() {
                        let v = res.value(&row, 4, source, pol);
                        let z = Complex64::new(f64::from(v.re) * w64, f64::from(v.im) * w64);
                        *out = Complex32::new(z.re as f32, z.im as f32);
                    }
                    acc_s += 1;
                    black_box((p.plane, loc.x, loc.ox, vals[0], weight));
                });
            }
            let sm = t1.elapsed().as_secs_f64() * 1e3;
            assert_eq!(acc_f, acc_s);
            if pass > 0 {
                fast_ms = fast_ms.min(fm);
                scalar_ms = scalar_ms.min(sm);
                cnt = acc_f;
            }
        }
        eprintln!(
            "linear_fast_located stored={use_stored} ({cnt}): fast={fast_ms:.2}ms ({:.1}ns) scalar={scalar_ms:.2}ms ({:.1}ns) {:.2}x",
            fast_ms * 1e6 / cnt as f64,
            scalar_ms * 1e6 / cnt as f64,
            scalar_ms / fast_ms.max(1e-9),
        );
    }
}
