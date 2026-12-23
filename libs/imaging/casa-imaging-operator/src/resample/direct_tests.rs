// SPDX-License-Identifier: LGPL-3.0-or-later

use std::hint::black_box;
use std::sync::atomic::AtomicU32;
use std::time::Instant;

use casa_core::Correlation::{XX, XY, YX, YY};
use casa_imaging_model::PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
use num_complex::Complex64;

use super::super::{SpectralAxis, locate_sample};
use super::*;
use crate::convolution::RowContext;
use crate::geometry::{GridGeometry, GridPadding, ImageExtent, PaddingFactor};
use crate::operator::Basis;
use crate::polarization::PolarizationRouting;
use crate::spheroidal::Spheroidal;
use crate::weighting::{DensityCellRule, DensityGrid, DensityGridShape};
use crate::{GridPrecision, SpectralKernel, WeightSlots};

fn test_op(npol: usize) -> MeasurementOperator {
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
        1 => (&[XX], &[StokesI]),
        2 => (&[XX, YY], &[StokesI, StokesQ]),
        _ => (&[XX, XY, YX, YY], &[StokesI, StokesQ, StokesU, StokesV]),
    };
    let pol = PolarizationRouting::compile(c, r).unwrap();
    let cf = Box::new(Spheroidal::new(&g, &pol));
    MeasurementOperator::new(
        g,
        Basis::Taylor {
            reference_hz: 3.0e9,
            terms: 2,
        },
        pol,
        cf,
        GridPrecision::F32,
    )
}

#[test]
fn direct_uniform_matches_scalar_bitwise_including_edge_cases() {
    let op = test_op(4);
    let res = SpectralResampler::direct(op.basis()).unwrap();
    let channels = 67usize;
    let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 2.0e7).collect();
    let mut values: Vec<Complex32> = (0..channels * 4)
        .map(|i| Complex32::new((i as f32 * 0.17).sin(), -(i as f32 * 0.23).cos()))
        .collect();
    // Exercise subnormals, negative zero, and boundary magnitudes.
    values[0] = Complex32::new(f32::from_bits(1), -0.0);
    values[1] = Complex32::new(1.0e-38, -1.0e-38);
    let weights = vec![0.37_f32; channels * 4];
    let mut flags = vec![false; channels * 4];
    flags[4] = true;
    flags[13 * 4 + 3] = true;
    flags[65 * 4] = true;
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
        context,
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    for narrow_scale in [false, true] {
        let slots_a: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
        let slots_b: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
        for filled in [false, true] {
            let mut fast = Vec::new();
            let mut slow = Vec::new();
            let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                .unwrap()
                .unwrap();
            let used = res.try_place_direct_uniform(
                op.cf(),
                &op,
                &weighting,
                &row,
                4,
                (
                    narrow_scale,
                    Some(WeightSlots::DirectCache {
                        slots: &slots_a,
                        filled,
                    }),
                ),
                &mut placing,
                &mut |p, v, w, _, s, f| {
                    fast.push((
                        p.u.to_bits(),
                        p.v.to_bits(),
                        p.w.to_bits(),
                        p.spectral.to_bits(),
                        p.cf,
                        p.prediction_w_positive,
                        v.iter()
                            .map(|z| (z.re.to_bits(), z.im.to_bits()))
                            .collect::<Vec<_>>(),
                        w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                        (s.re.to_bits(), s.im.to_bits()),
                        f.to_bits(),
                    ));
                },
            );
            assert!(used);
            // Compare against the exact scalar formula in `place_with`.
            let mut placing_s = RowPlacing::new(op.cf(), op.geometry(), &row)
                .unwrap()
                .unwrap();
            for ch in 0..channels {
                let cached = filled.then(|| f32::from_bits(slots_b[ch].load(Ordering::Relaxed)));
                match cached {
                    Some(w) if w <= 0.0 => continue,
                    Some(_) => {}
                    None if channel_flagged(row.flags, 4, ch) => continue,
                    None => {}
                }
                let Some((p, _)) = locate_sample(
                    op.cf(),
                    op.geometry(),
                    res.basis,
                    &row,
                    0,
                    (freqs[ch], None),
                    &mut placing_s,
                ) else {
                    continue;
                };
                let weight = cached.unwrap_or_else(|| {
                    let w = sample_weight(
                        &weighting,
                        &row,
                        4,
                        Source::Channel(ch),
                        &p,
                        None,
                        (1.0, false),
                    );
                    if !filled && w > 0.0 {
                        slots_b[ch].store(w.to_bits(), Ordering::Relaxed);
                    }
                    w
                });
                if weight <= 0.0 {
                    continue;
                }
                let scale = Complex32::new(weight, 0.0);
                let w64 = f64::from(weight);
                let vals = (0..4)
                    .map(|pol| {
                        let val = row.values[ch * 4 + pol];
                        if narrow_scale {
                            ((val.re * weight).to_bits(), (val.im * weight).to_bits())
                        } else {
                            let z =
                                Complex64::new(f64::from(val.re) * w64, f64::from(val.im) * w64);
                            ((z.re as f32).to_bits(), (z.im as f32).to_bits())
                        }
                    })
                    .collect::<Vec<_>>();
                slow.push((
                    p.u.to_bits(),
                    p.v.to_bits(),
                    p.w.to_bits(),
                    p.spectral.to_bits(),
                    p.cf,
                    p.prediction_w_positive,
                    vals,
                    vec![weight.to_bits(); 4],
                    (scale.re.to_bits(), scale.im.to_bits()),
                    freqs[ch].to_bits(),
                ));
            }
            assert_eq!(fast, slow, "narrow={narrow_scale} filled={filled}");
        }
    }
}

#[test]
fn micro_bench_direct_uniform_3c75_like() {
    let op = test_op(4);
    let res = SpectralResampler::direct(op.basis()).unwrap();
    let channels = 64usize;
    let rows = 2000usize;
    let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 1.0e6).collect();
    let values: Vec<Complex32> = (0..channels * 4)
        .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
        .collect();
    let weights = vec![1.25_f32; channels * 4];
    let flags = vec![false; channels * 4];
    let slots: Vec<AtomicU32> = (0..rows * channels)
        .map(|_| AtomicU32::new(0.85_f32.to_bits()))
        .collect();
    let weighting = WeightingGeneration::Natural { taper: None };
    let uvws: Vec<[f64; 3]> = (0..rows)
        .map(|r| {
            let t = r as f64;
            [
                100.0 + (t * 0.7).sin() * 300.0,
                -80.0 + (t * 0.5).cos() * 250.0,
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
    let (mut fast_ms, mut scalar_ms, mut cnt) = (f64::INFINITY, f64::INFINITY, 0usize);
    for pass in 0..5 {
        let t0 = Instant::now();
        let mut acc_f = 0usize;
        for (r, &uvw) in uvws.iter().enumerate() {
            let row = mk(uvw);
            let sl = WeightSlots::DirectCache {
                slots: &slots[r * channels..(r + 1) * channels],
                filled: true,
            };
            res.place_each(&op, &weighting, &row, Some(sl), |p, v, w| {
                acc_f += 1;
                black_box((p.u, v[0], w[0]));
            })
            .unwrap();
        }
        let fm = t0.elapsed().as_secs_f64() * 1e3;

        let t1 = Instant::now();
        let mut acc_s = 0usize;
        for (r, &uvw) in uvws.iter().enumerate() {
            let row = mk(uvw);
            let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                .unwrap()
                .unwrap();
            let sl = WeightSlots::DirectCache {
                slots: &slots[r * channels..(r + 1) * channels],
                filled: true,
            };
            let mut vals = [Complex32::default(); 4];
            let mut wts = [0.0_f32; 4];
            for (ch, &freq_hz) in freqs.iter().enumerate() {
                let wt = sl.cached_weight(ch).unwrap();
                if wt <= 0.0 {
                    continue;
                }
                let Some((p, _)) = locate_sample(
                    op.cf(),
                    op.geometry(),
                    res.basis,
                    &row,
                    0,
                    (freq_hz, None),
                    &mut placing,
                ) else {
                    continue;
                };
                let w64 = f64::from(wt);
                for pol in 0..4 {
                    let z = row.values[ch * 4 + pol];
                    vals[pol] = Complex32::new(
                        (f64::from(z.re) * w64) as f32,
                        (f64::from(z.im) * w64) as f32,
                    );
                    wts[pol] = wt;
                }
                acc_s += 1;
                black_box((p.u, vals[0], wts[0]));
            }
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
        "direct_uniform 3c75_like ({cnt}): fast={fast_ms:.2}ms ({:.1}ns) scalar={scalar_ms:.2}ms ({:.1}ns) {:.2}x",
        fast_ms * 1e6 / cnt as f64,
        scalar_ms * 1e6 / cnt as f64,
        scalar_ms / fast_ms.max(1e-9),
    );
}

fn build_nearest_uniform_fixture(
    npol: usize,
) -> (
    MeasurementOperator,
    SpectralResampler,
    Vec<f64>,
    Vec<Complex32>,
    Vec<f32>,
    Vec<bool>,
) {
    let g = GridGeometry::new(
        ImageExtent {
            shape: [256; 2],
            increment_rad: [-1.6e-5, 1.6e-5],
            reference_pixel: [128; 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let (c, r): (&[_], &[_]) = if npol == 2 {
        (&[XX, YY], &[StokesI, StokesQ])
    } else {
        (&[XX, XY, YX, YY], &[StokesI, StokesQ, StokesU, StokesV])
    };
    let pol = PolarizationRouting::compile(c, r).unwrap();
    let cf = Box::new(Spheroidal::new(&g, &pol));
    let op = MeasurementOperator::new(
        g,
        Basis::ChannelLocal { planes: 12 },
        pol,
        cf,
        GridPrecision::F32,
    );
    let ax = SpectralAxis::new(2.0e9, 2.0e7, 12).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Nearest);
    let channels = 19usize;
    // Start below channel 0 and end past channel 11, hitting midpoints too.
    let freqs: Vec<f64> = (0..channels).map(|c| 1.97e9 + c as f64 * 1.5e7).collect();
    let mut values: Vec<Complex32> = (0..channels * npol)
        .map(|i| Complex32::new((i as f32 * 0.19).sin(), -(i as f32 * 0.29).cos()))
        .collect();
    values[0] = Complex32::new(f32::from_bits(1), -0.0);
    let weights = vec![0.43_f32; channels * npol];
    let mut flags = vec![false; channels * npol];
    flags[3 * npol] = true;
    flags[11 * npol + npol - 1] = true;
    (op, res, freqs, values, weights, flags)
}

fn scale_expected_values(
    row: &NativeRow<'_>,
    ch: usize,
    npol: usize,
    weight: f32,
    narrow_scale: bool,
) -> Vec<(u32, u32)> {
    let w64 = f64::from(weight);
    (0..npol)
        .map(|pol| {
            let val = row.values[ch * npol + pol];
            if narrow_scale {
                ((val.re * weight).to_bits(), (val.im * weight).to_bits())
            } else {
                (
                    ((f64::from(val.re) * w64) as f32).to_bits(),
                    ((f64::from(val.im) * w64) as f32).to_bits(),
                )
            }
        })
        .collect()
}

fn assert_nearest_cube_case(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    row: &NativeRow<'_>,
    npol: usize,
    padding: u32,
    narrow_scale: bool,
) {
    let image = op.geometry().image();
    let shape = DensityGridShape {
        width: image.shape[0],
        height: image.shape[1],
        planes: 12 + 2 * padding as usize,
        padding,
        box_half_width: 0,
        increment_rad: image.increment_rad,
        rule: DensityCellRule::Cube,
        fields: None,
    };
    let mut dbuf = crate::sample::SampleBuffer::new(1);
    res.place_density(op, row, &shape, &mut dbuf).unwrap();
    let mut grid = DensityGrid::new(shape);
    grid.accumulate(&dbuf.block());
    let wt_cube = WeightingGeneration::density(grid, Some(0.5), None, None).unwrap();
    let dax = res.density_axis(padding).unwrap();
    let channels = row.frequencies_hz.len();
    let slots_a: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
    let slots_b: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
    for filled in [false, true] {
        if filled {
            slots_a[5].store(ZERO_WEIGHT_BITS, Ordering::Relaxed);
            slots_b[5].store(ZERO_WEIGHT_BITS, Ordering::Relaxed);
            slots_a[6].store(0, Ordering::Relaxed);
            slots_b[6].store(0, Ordering::Relaxed);
        }
        let (mut fast, mut slow) = (Vec::new(), Vec::new());
        let mut pl_f = RowPlacing::new(op.cf(), op.geometry(), row)
            .unwrap()
            .unwrap();
        let used = res.try_place_uniform::<false>(
            op.cf(),
            op,
            &wt_cube,
            row,
            npol,
            (
                narrow_scale,
                Some(WeightSlots::DirectCache {
                    slots: &slots_a,
                    filled,
                }),
                Some(&dax),
            ),
            &mut pl_f,
            &mut |p, _, v, w, _, s, f| {
                fast.push((
                    p.plane,
                    p.u.to_bits(),
                    p.v.to_bits(),
                    p.w.to_bits(),
                    p.cf,
                    v.iter()
                        .map(|z| (z.re.to_bits(), z.im.to_bits()))
                        .collect::<Vec<_>>(),
                    w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                    (s.re.to_bits(), s.im.to_bits()),
                    f.to_bits(),
                ));
            },
        );
        assert!(used);
        let mut pl_s = RowPlacing::new(op.cf(), op.geometry(), row)
            .unwrap()
            .unwrap();
        let slot_b = WeightSlots::DirectCache {
            slots: &slots_b,
            filled,
        };
        res.for_each_sample(row, |plane, freq_hz, source| {
            let Source::Channel(ch) = source else {
                unreachable!()
            };
            if channel_flagged(row.flags, npol, ch) {
                return;
            }
            let Some((p, _)) = locate_sample(
                op.cf(),
                op.geometry(),
                res.basis,
                row,
                plane,
                (freq_hz, None),
                &mut pl_s,
            ) else {
                return;
            };
            let weight = if let Some(c) = slot_b.cached_cube_weight(ch) {
                c
            } else {
                let w = sample_weight(&wt_cube, row, npol, source, &p, Some(&dax), (1.0, false));
                slot_b.keep_cached_cube(ch, w);
                w
            };
            if weight <= 0.0 {
                return;
            }
            let scale = Complex32::new(weight, 0.0);
            slow.push((
                p.plane,
                p.u.to_bits(),
                p.v.to_bits(),
                p.w.to_bits(),
                p.cf,
                scale_expected_values(row, ch, npol, weight, narrow_scale),
                vec![weight.to_bits(); npol],
                (scale.re.to_bits(), scale.im.to_bits()),
                freq_hz.to_bits(),
            ));
        });
        assert_eq!(
            fast, slow,
            "npol={npol} pad={padding} narrow={narrow_scale} filled={filled}"
        );
        assert_eq!(
            slots_a
                .iter()
                .map(|s| s.load(Ordering::Relaxed))
                .collect::<Vec<_>>(),
            slots_b
                .iter()
                .map(|s| s.load(Ordering::Relaxed))
                .collect::<Vec<_>>(),
        );
    }
}

fn assert_nearest_natural_case(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    row: &NativeRow<'_>,
    npol: usize,
    narrow_scale: bool,
) {
    let wt_nat = WeightingGeneration::Natural { taper: None };
    let (mut fast, mut slow) = (Vec::new(), Vec::new());
    let mut pl_f = RowPlacing::new(op.cf(), op.geometry(), row)
        .unwrap()
        .unwrap();
    assert!(res.try_place_uniform::<false>(
        op.cf(),
        op,
        &wt_nat,
        row,
        npol,
        (narrow_scale, None, None),
        &mut pl_f,
        &mut |p, _, v, w, _, s, f| {
            fast.push((
                p.plane,
                p.u.to_bits(),
                p.v.to_bits(),
                v.iter()
                    .map(|z| (z.re.to_bits(), z.im.to_bits()))
                    .collect::<Vec<_>>(),
                w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                (s.re.to_bits(), s.im.to_bits()),
                f.to_bits(),
            ));
        },
    ));
    let mut pl_s = RowPlacing::new(op.cf(), op.geometry(), row)
        .unwrap()
        .unwrap();
    res.for_each_sample(row, |plane, freq_hz, source| {
        let Source::Channel(ch) = source else {
            unreachable!()
        };
        if channel_flagged(row.flags, npol, ch) {
            return;
        }
        let Some((p, _)) = locate_sample(
            op.cf(),
            op.geometry(),
            res.basis,
            row,
            plane,
            (freq_hz, None),
            &mut pl_s,
        ) else {
            return;
        };
        let weight = sample_weight(&wt_nat, row, npol, source, &p, None, (1.0, false));
        if weight <= 0.0 {
            return;
        }
        let scale = Complex32::new(weight, 0.0);
        slow.push((
            p.plane,
            p.u.to_bits(),
            p.v.to_bits(),
            scale_expected_values(row, ch, npol, weight, narrow_scale),
            vec![weight.to_bits(); npol],
            (scale.re.to_bits(), scale.im.to_bits()),
            freq_hz.to_bits(),
        ));
    });
    assert_eq!(fast, slow, "nat npol={npol} narrow={narrow_scale}");
}

#[test]
fn nearest_uniform_matches_scalar_bitwise_with_and_without_cube_cache() {
    for npol in [2usize, 4usize] {
        let (op, res, freqs, values, weights, flags) = build_nearest_uniform_fixture(npol);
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
        for narrow_scale in [false, true] {
            for padding in [0u32, 2u32] {
                assert_nearest_cube_case(&op, &res, &row, npol, padding, narrow_scale);
            }
            assert_nearest_natural_case(&op, &res, &row, npol, narrow_scale);
        }
    }
}

#[test]
fn micro_bench_nearest_uniform_mg0414_like() {
    let g = GridGeometry::new(
        ImageExtent {
            shape: [256; 2],
            increment_rad: [-1.6e-5, 1.6e-5],
            reference_pixel: [128; 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let pol = PolarizationRouting::compile(&[XX, YY], &[StokesI, StokesQ]).unwrap();
    let cf = Box::new(Spheroidal::new(&g, &pol));
    let channels = 466usize;
    let rows = 300usize;
    let op = MeasurementOperator::new(
        g,
        Basis::ChannelLocal {
            planes: channels as u32,
        },
        pol,
        cf,
        GridPrecision::F32,
    );
    let ax = SpectralAxis::new(1.4e9, 1.0e6, channels as u32).unwrap();
    let res = SpectralResampler::channel_local(ax, SpectralKernel::Nearest);
    let freqs: Vec<f64> = (0..channels).map(|c| 1.4e9 + c as f64 * 1.0e6).collect();
    let values: Vec<Complex32> = (0..channels * 2)
        .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
        .collect();
    let weights = vec![1.25_f32; channels * 2];
    let flags = vec![false; channels * 2];
    let image = op.geometry().image();
    let shape = DensityGridShape {
        width: image.shape[0],
        height: image.shape[1],
        planes: channels + 4,
        padding: 2,
        box_half_width: 0,
        increment_rad: image.increment_rad,
        rule: DensityCellRule::Cube,
        fields: None,
    };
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
    let mut dbuf = crate::sample::SampleBuffer::new(1);
    let mut grid = DensityGrid::new(shape.clone());
    for &uvw in &uvws {
        dbuf.clear();
        res.place_density(&op, &mk(uvw), &shape, &mut dbuf).unwrap();
        grid.accumulate(&dbuf.block());
    }
    let wt = WeightingGeneration::density(grid, Some(0.5), None, None).unwrap();
    let dax = res.density_axis(2).unwrap();
    let slots: Vec<AtomicU32> = (0..rows * channels)
        .map(|_| AtomicU32::new(0.85_f32.to_bits()))
        .collect();
    for filled in [true, false] {
        let (mut fast_ms, mut scalar_ms, mut cnt) = (f64::INFINITY, f64::INFINITY, 0usize);
        for pass in 0..4 {
            let t0 = Instant::now();
            let mut acc_f = 0usize;
            for (r, &uvw) in uvws.iter().enumerate() {
                let row = mk(uvw);
                let sl = filled.then(|| WeightSlots::DirectCache {
                    slots: &slots[r * channels..(r + 1) * channels],
                    filled: true,
                });
                res.place_each(&op, &wt, &row, sl, |p, v, w| {
                    acc_f += 1;
                    black_box((p.plane, v[0], w[0]));
                })
                .unwrap();
            }
            let fm = t0.elapsed().as_secs_f64() * 1e3;
            let t1 = Instant::now();
            let mut acc_s = 0usize;
            for (r, &uvw) in uvws.iter().enumerate() {
                let row = mk(uvw);
                let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                    .unwrap()
                    .unwrap();
                let sl = filled.then(|| WeightSlots::DirectCache {
                    slots: &slots[r * channels..(r + 1) * channels],
                    filled: true,
                });
                res.for_each_sample(&row, |plane, freq_hz, source| {
                    let Source::Channel(ch) = source else {
                        unreachable!()
                    };
                    if channel_flagged(row.flags, 2, ch) {
                        return;
                    }
                    let Some((p, _)) = locate_sample(
                        op.cf(),
                        op.geometry(),
                        res.basis,
                        &row,
                        plane,
                        (freq_hz, None),
                        &mut placing,
                    ) else {
                        return;
                    };
                    let w = sl
                        .and_then(|s| s.cached_cube_weight(ch))
                        .unwrap_or_else(|| {
                            sample_weight(&wt, &row, 2, source, &p, Some(&dax), (1.0, false))
                        });
                    if w <= 0.0 {
                        return;
                    }
                    acc_s += 1;
                    black_box((p.plane, row.values[ch * 2] * w, w));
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
            "nearest_uniform mg0414_like filled={filled} ({cnt}): fast={fast_ms:.2}ms ({:.1}ns) scalar={scalar_ms:.2}ms ({:.1}ns) {:.2}x",
            fast_ms * 1e6 / cnt as f64,
            scalar_ms * 1e6 / cnt as f64,
            scalar_ms / fast_ms.max(1e-9),
        );
    }
}

fn assert_located_matches_place_each_bitwise(
    op: &MeasurementOperator,
    res: &SpectralResampler,
    wt: &WeightingGeneration,
    row: &NativeRow<'_>,
) {
    let mut expected = Vec::new();
    let mut stats_exp = PlaceStats::default();
    res.place_each_counted(op, wt, row, None, Some(&mut stats_exp), |p, v, w| {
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
            loc,
            v.iter()
                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                .collect::<Vec<_>>(),
            w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
        ));
    })
    .unwrap();
    let mut got = Vec::new();
    let mut stats_got = PlaceStats::default();
    res.place_each_located_counted(op, wt, row, None, Some(&mut stats_got), |p, loc, v, w| {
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
        ));
    })
    .unwrap();
    assert!(!got.is_empty());
    assert_eq!(got, expected);
    assert_eq!(stats_got, stats_exp);
}

#[test]
fn place_each_located_counted_matches_place_each_bitwise() {
    let wt = WeightingGeneration::Natural { taper: None };
    let ctx = RowContext {
        antennas: [0, 1],
        antenna_types: [0, 0],
        time_s: 0.0,
        field: 0,
        spectral_window: 0,
        parallactic_angle_rad: [0.0; 2],
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
    };
    for npol in [1usize, 2, 4] {
        let op = test_op(npol);
        let res = SpectralResampler::direct(op.basis()).unwrap();
        let channels = 67usize;
        let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 2.0e7).collect();
        let values: Vec<Complex32> = (0..channels * npol)
            .map(|i| Complex32::new((i as f32 * 0.17).sin(), -(i as f32 * 0.23).cos()))
            .collect();
        let weights = vec![0.37_f32; channels * npol];
        let mut flags = vec![false; channels * npol];
        flags[4 * npol] = true;
        flags[65 * npol] = true;
        for phase_shift_m in [0.0, 0.025] {
            let row = NativeRow {
                uvw_m: [185.25, -240.75, 33.5],
                phase_shift_m,
                pointing_offset_rad: [0.0; 2],
                frequencies_hz: &freqs,
                selection_centres_hz: None,
                values: &values,
                weights: super::super::RowWeights::Full(&weights),
                flags: super::super::RowFlags::Bool(&flags),
                row_flag: false,
                context: ctx,
            };
            assert_located_matches_place_each_bitwise(&op, &res, &wt, &row);
        }
    }
    for npol in [2usize, 4] {
        let (op, res, freqs, values, weights, flags) = build_nearest_uniform_fixture(npol);
        for phase_shift_m in [0.0, 0.025] {
            let row = NativeRow {
                uvw_m: [185.25, -240.75, 33.5],
                phase_shift_m,
                pointing_offset_rad: [0.0; 2],
                frequencies_hz: &freqs,
                selection_centres_hz: None,
                values: &values,
                weights: super::super::RowWeights::Full(&weights),
                flags: super::super::RowFlags::Bool(&flags),
                row_flag: false,
                context: ctx,
            };
            assert_located_matches_place_each_bitwise(&op, &res, &wt, &row);
        }
    }
}

#[test]
fn micro_bench_located_uniform_direct_and_nearest() {
    let op = test_op(4);
    let res = SpectralResampler::direct(op.basis()).unwrap();
    let channels = 64usize;
    let rows = 4000usize;
    let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 1.0e6).collect();
    let values: Vec<Complex32> = (0..channels * 4)
        .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
        .collect();
    let weights = vec![1.25_f32; channels * 4];
    let flags = vec![false; channels * 4];
    let slots: Vec<AtomicU32> = (0..rows * channels)
        .map(|_| AtomicU32::new(0.85_f32.to_bits()))
        .collect();
    let weighting = WeightingGeneration::Natural { taper: None };
    let uvws: Vec<[f64; 3]> = (0..rows)
        .map(|r| {
            let t = r as f64;
            [
                100.0 + (t * 0.7).sin() * 300.0,
                -80.0 + (t * 0.5).cos() * 250.0,
                15.0,
            ]
        })
        .collect();
    let ctx = RowContext {
        antennas: [0, 1],
        antenna_types: [0, 0],
        time_s: 0.0,
        field: 0,
        spectral_window: 0,
        parallactic_angle_rad: [0.0; 2],
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
    };
    let (mut best_ms, mut cnt) = (f64::INFINITY, 0usize);
    for pass in 0..4 {
        let t0 = Instant::now();
        let mut acc = 0usize;
        for (r, &uvw) in uvws.iter().enumerate() {
            let row = NativeRow {
                uvw_m: uvw,
                phase_shift_m: 0.0,
                pointing_offset_rad: [0.0; 2],
                frequencies_hz: &freqs,
                selection_centres_hz: None,
                values: &values,
                weights: super::super::RowWeights::Full(&weights),
                flags: super::super::RowFlags::Bool(&flags),
                row_flag: false,
                context: ctx,
            };
            let sl = WeightSlots::DirectCache {
                slots: &slots[r * channels..(r + 1) * channels],
                filled: true,
            };
            res.place_each_located_counted(
                &op,
                &weighting,
                &row,
                Some(sl),
                None,
                |p, loc, v, w| {
                    acc += 1;
                    black_box((p.u, loc.x, loc.ox, v[0], w[0]));
                },
            )
            .unwrap();
        }
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        if pass > 0 {
            best_ms = best_ms.min(ms);
            cnt = acc;
        }
    }
    eprintln!(
        "direct_uniform_located 3c75_like ({cnt}): fast={best_ms:.2}ms ({:.1}ns)",
        best_ms * 1e6 / cnt as f64,
    );
}

#[test]
fn locate_4_edge_cases_match_scalar_bitwise() {
    #[cfg(target_arch = "x86_64")]
    let use_avx2 = super::super::direct_avx2::has_avx2_fma();
    #[cfg(not(target_arch = "x86_64"))]
    let use_avx2 = false;

    let run_locate =
        |bounds: UniformBounds, uvw: [f64; 3], freqs: &[f64; 4], ov: u16, with_loc: bool| {
            let got = match (with_loc, use_avx2) {
                // SAFETY: `use_avx2` is true only when `x86_64` AVX2+FMA was verified.
                (true, true) => unsafe { bounds.locate_4_inner::<true, true>(uvw, freqs, ov) },
                (false, true) => unsafe { bounds.locate_4_inner::<false, true>(uvw, freqs, ov) },
                (true, false) => unsafe { bounds.locate_4_inner::<true, false>(uvw, freqs, ov) },
                (false, false) => unsafe { bounds.locate_4_inner::<false, false>(uvw, freqs, ov) },
            };
            let exp = if with_loc {
                bounds.locate_4_scalar::<true>(uvw, freqs, ov)
            } else {
                bounds.locate_4_scalar::<false>(uvw, freqs, ov)
            };
            assert_eq!(got.mask, exp.mask, "uvw={uvw:?} freqs={freqs:?} ov={ov}");
            for k in 0..4 {
                if (exp.mask & (1u8 << k)) != 0 {
                    assert_eq!(got.us[k].to_bits(), exp.us[k].to_bits());
                    assert_eq!(got.vs[k].to_bits(), exp.vs[k].to_bits());
                    assert_eq!(got.ws[k].to_bits(), exp.ws[k].to_bits());
                    if with_loc {
                        assert_eq!(got.xs[k], exp.xs[k]);
                        assert_eq!(got.ys[k], exp.ys[k]);
                        assert_eq!(got.oxs[k], exp.oxs[k]);
                        assert_eq!(got.oys[k], exp.oys[k]);
                    }
                }
            }
        };

    // Exact `.5` half-ties (both even & odd integers, positive & negative),
    // `0.5 - 1 ULP`, `-0.0`, positive & negative W, and exact boundary clamping.
    let bounds = UniformBounds::from_grid([64, 64], [1.0, -1.0], [4, 4]).unwrap();
    let c = SPEED_OF_LIGHT_M_PER_S;
    let half_minus_ulp = f64::from_bits(0x3fdf_ffff_ffff_ffff);
    let tie_offsets = [
        -28.5,
        -28.0,
        -27.5,
        -2.5,
        -1.5,
        -0.5,
        -half_minus_ulp,
        -0.0,
        0.0,
        half_minus_ulp,
        0.5,
        1.5,
        2.5,
        27.5,
        28.0,
        28.5,
    ];
    for ov in [4u16, 8, 9, 100] {
        for w_sign in [-17.25_f64, -0.0, 0.0, 17.25] {
            for chunk in tie_offsets.chunks(4) {
                let f4 = [chunk[0] * c, chunk[1] * c, chunk[2] * c, chunk[3] * c];
                for with_loc in [false, true] {
                    run_locate(bounds, [1.0, 1.0, w_sign], &f4, ov, with_loc);
                    run_locate(bounds, [-1.0, 1.0, w_sign], &f4, ov, with_loc);
                }
            }
        }
    }

    // Exercise all 16 4-lane in/out boundary masks including `min - 1`, `min`, `max - 1`, `max`.
    let x_in = 0.0 * c;
    let x_out_lo = -29.0 * c; // rx = 32 - 29 = 3 < min_x (4)
    let x_out_hi = 28.0 * c; // rx = 32 + 28 = 60 == max_x (60)
    for mask_pat in 0u8..16 {
        let f4 = std::array::from_fn(|k| {
            if (mask_pat & (1 << k)) != 0 {
                x_in
            } else if k % 2 == 0 {
                x_out_lo
            } else {
                x_out_hi
            }
        });
        run_locate(bounds, [1.0, 0.5, -5.0], &f4, 9, true);
        run_locate(bounds, [1.0, 0.5, 5.0], &f4, 9, false);
    }

    // FMA-contraction sensitive coordinates where `u * sx + hnx` differs from `u.mul_add(sx, hnx)`.
    let fma_bounds = UniformBounds::from_grid(
        [128, 128],
        [
            1.0 + f64::from_bits(0x3e50_0000_0000_0000),
            -1.0 - f64::from_bits(0x3e50_0000_0000_0000),
        ],
        [3, 3],
    )
    .unwrap();
    let fma_freqs = [
        (1.0 + f64::from_bits(0x3e50_0000_0000_0000)) * c,
        (2.5 + f64::from_bits(0x3e50_0000_0000_0000)) * c,
        (-3.5 - f64::from_bits(0x3e50_0000_0000_0000)) * c,
        f64::NAN,
    ];
    run_locate(fma_bounds, [1.0, -1.0, -12.5], &fma_freqs, 16, true);
}

#[test]
fn nearest_spectral_and_scale_edge_cases_match_scalar_bitwise() {
    #[cfg(target_arch = "x86_64")]
    let use_avx2 = super::super::direct_avx2::has_avx2_fma();
    #[cfg(not(target_arch = "x86_64"))]
    let use_avx2 = false;

    // `nearest_4`: ascending and descending axes, exact `.5` midpoints, boundary & NaN.
    for (first, inc, chs) in [(1.0e9, 1.0e6, 16u32), (1.0e9, -1.0e6, 16u32)] {
        let cases = [
            [
                first - 0.5 * inc,
                first - 0.5000001 * inc,
                first + 0.5 * inc,
                first + 15.5 * inc,
            ],
            [
                first,
                first + 15.0 * inc,
                first + 15.4999999 * inc,
                f64::NAN,
            ],
        ];
        for f4 in cases {
            let got = if use_avx2 {
                // SAFETY: AVX2+FMA verified above.
                unsafe { nearest_4::<true>(first, inc, chs, &f4) }
            } else {
                // SAFETY: `USE_AVX2 = false`.
                unsafe { nearest_4::<false>(first, inc, chs, &f4) }
            };
            let exp = nearest_4_scalar(first, inc, chs, &f4);
            assert_eq!(got, exp, "first={first} inc={inc} f4={f4:?}");
        }
    }

    // `spectral_4`: exact f64->f32->f64 parity.
    let spec_freqs = [1.4e9, 2.0e9 + 1.0, 3.0e9, 3.0e9 - 0.25];
    let got_s = if use_avx2 {
        // SAFETY: AVX2+FMA verified above.
        unsafe { spectral_4::<true>(2.0e9, &spec_freqs) }
    } else {
        // SAFETY: `USE_AVX2 = false`.
        unsafe { spectral_4::<false>(2.0e9, &spec_freqs) }
    };
    let exp_s = spectral_4_scalar(2.0e9, &spec_freqs);
    for k in 0..4 {
        assert_eq!(got_s[k].to_bits(), exp_s[k].to_bits());
    }

    // `scale_values_zero_phase`: NPOL ∈ {1, 2, 4}, narrow ∈ {false, true}, subnormals & -0.0.
    let src_all = [
        Complex32::new(f32::from_bits(1), -0.0),
        Complex32::new(1.0e-38, -1.0e-38),
        Complex32::new(1.375, -2.625),
        Complex32::new(f32::MAX * 0.25, -f32::MIN_POSITIVE),
    ];
    for npol in [1usize, 2, 4] {
        for narrow in [false, true] {
            for weight in [0.0_f32, -0.0, 0.37, 1.0 + 2.0_f32.powi(-12)] {
                let mut got = [Complex32::default(); 4];
                let mut exp = [Complex32::default(); 4];
                if use_avx2 {
                    // SAFETY: AVX2+FMA verified above.
                    unsafe {
                        scale_values_zero_phase::<true>(
                            &src_all[..npol],
                            &mut got[..npol],
                            weight,
                            narrow,
                        );
                    }
                } else {
                    // SAFETY: `USE_AVX2 = false`.
                    unsafe {
                        scale_values_zero_phase::<false>(
                            &src_all[..npol],
                            &mut got[..npol],
                            weight,
                            narrow,
                        );
                    }
                }
                for p in 0..npol {
                    let v = src_all[p];
                    exp[p] = if narrow {
                        Complex32::new(v.re * weight, v.im * weight)
                    } else {
                        let w = f64::from(weight);
                        Complex32::new((f64::from(v.re) * w) as f32, (f64::from(v.im) * w) as f32)
                    };
                    assert_eq!(
                        (got[p].re.to_bits(), got[p].im.to_bits()),
                        (exp[p].re.to_bits(), exp[p].im.to_bits()),
                        "npol={npol} narrow={narrow} weight={weight:?} p={p}",
                    );
                }
            }
        }
    }
}
