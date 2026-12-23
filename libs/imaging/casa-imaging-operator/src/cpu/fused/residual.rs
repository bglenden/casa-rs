// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused CPU `f64` residual path sharing CF fetch, location, reach test,
//! spectral powers, pointing ramp, and reversed dense taps.

use super::*;

/// Fused `Work::ResidualGrid` for `f64` grids sharing CF fetch, location,
/// reach test, spectral powers, pointing ramp, and reversed dense taps.
pub(in crate::cpu) fn residual_f64(
    backend: &mut CpuBackend,
    block: &SampleBlock<'_>,
    cf: &dyn ConvolutionFunctionSet,
    model: &PreparedModelGrids,
    acc: &mut GridAccumulator,
    mut residual_out: Option<&mut [Complex32]>,
) {
    let npol = block.npol;
    if let Some(out) = residual_out.as_deref() {
        assert_eq!(out.len(), block.len() * npol, "residual output length");
    }
    let rule = cf.normalisation();
    let grid = backend.prediction_grid::<f64>(cf, model, npol);
    let CpuGridParts {
        layout: acc_layout,
        cells: acc_cells,
        correction,
        mut sumwt,
    } = acc.parts_mut::<f64>();
    let grid_terms = acc_layout
        .term_range(Mode::Data)
        .expect("residual gridding needs the data terms");
    let CpuBackend {
        powers,
        prediction,
        norms,
        gathered,
        residual,
        hold,
        prediction_hold,
        ramp_cache,
        rev_taps,
        ..
    } = backend;
    residual.resize(npol, Complex32::default());
    let mut scratch = Vec::new();
    let same_half = grid.layout.is_half_plane() == acc_layout.is_half_plane();
    let max_terms = grid.terms.len().max(grid_terms.len());
    for (index, placement) in block.placements.iter().enumerate() {
        let (values, weights) = (block.values_of(index), block.weights_of(index));
        let same_taps = cf.tap_id(placement.cf, TapUse::Predict)
            == cf.tap_id(placement.cf, TapUse::Grid(Mode::Data));
        let rotated = placement.gradient != [0.0; 2]
            && cf.prediction_pointing_rotation(placement.cf).is_some();
        if !(same_taps && !rotated && same_half) {
            residual_fallback_sample(
                &grid,
                acc_layout,
                acc_cells,
                correction,
                sumwt.as_deref_mut(),
                cf,
                rule,
                placement,
                &grid_terms,
                values,
                weights,
                index,
                residual_out.as_deref_mut(),
                powers,
                prediction,
                norms,
                gathered,
                residual,
                hold,
                prediction_hold,
                ramp_cache,
                rev_taps,
                &mut scratch,
            );
        } else {
            residual_shared_sample(
                &grid,
                acc_layout,
                acc_cells,
                correction,
                sumwt.as_deref_mut(),
                cf,
                rule,
                placement,
                &grid_terms,
                max_terms,
                values,
                weights,
                index,
                residual_out.as_deref_mut(),
                powers,
                prediction,
                norms,
                gathered,
                residual,
                hold,
                ramp_cache,
                rev_taps,
                &mut scratch,
            );
        }
    }
}

/// Either a pre-reversed single-Mueller dense tile or the scratch vector to reverse into.
enum RevBuf<'a> {
    Cached(&'a [Complex32], [u16; 2]),
    Scratch(&'a mut Vec<Complex32>),
}

#[allow(clippy::too_many_arguments)]
fn residual_fallback_sample(
    grid: &PredictionGrid<'_, f64>,
    acc_layout: &AccumulatorLayout,
    acc_cells: &mut [Complex64],
    correction: &mut [Complex32],
    sumwt: Option<&mut [f64]>,
    cf: &dyn ConvolutionFunctionSet,
    rule: KernelNormalisation,
    placement: &Placement,
    grid_terms: &Range<usize>,
    values: &[Complex32],
    weights: &[f32],
    index: usize,
    residual_out: Option<&mut [Complex32]>,
    powers: &mut Vec<f64>,
    prediction: &mut [Complex64],
    norms: &mut [Complex64],
    gathered: &mut Vec<(u8, Complex64, Complex64)>,
    residual: &mut [Complex32],
    hold: &mut CellHold,
    prediction_hold: &mut CellHold,
    ramp_cache: &mut dense::RampCache,
    rev_taps: &mut Vec<Complex32>,
    scratch: &mut Vec<Complex64>,
) {
    prediction.fill(Complex64::default());
    let pred_taps = cf.prediction_taps(placement.cf, prediction_hold);
    let pred_loc =
        grid.layout
            .geometry()
            .locate(placement.u, placement.v, pred_taps.oversampling());
    if grid
        .layout
        .geometry()
        .fits(pred_loc, pred_taps.half_support())
    {
        let w_pos = placement.prediction_w_positive;
        let conj = cf.prediction_conjugates(placement.cf, w_pos);
        let shift = u8::from(
            placement.gradient != [0.0; 2] && cf.pointing_origin_shift(placement.cf, false),
        );
        let rotated = (placement.gradient != [0.0; 2])
            .then(|| cf.prediction_pointing_rotation(placement.cf))
            .flatten();
        let shape = grid.layout.geometry().grid_shape();
        let reflect = grid.layout.is_half_plane() && pred_loc.x < (shape[0] / 2) as i64;
        let sym = cf.hermitian_symmetry();
        let (loc_use, conj_use, ramp) = if rotated.is_some() {
            (pred_loc, conj, None)
        } else {
            prepare_orientation(
                pred_loc, shape, reflect, sym, &pred_taps, placement, conj, shift, ramp_cache,
            )
        };
        let max_taps = if reflect && sym == HermitianSymmetry::General {
            let [sx, sy] = cf.max_half_support().map(|h| 2 * usize::from(h) + 1);
            sx * sy
        } else {
            0
        };
        spectral_powers(powers, placement.spectral, grid.terms.len());
        gather_all_pols(
            grid,
            grid.layout.planes().local(placement.plane),
            grid.routes[usize::from(w_pos)],
            &pred_taps,
            pred_loc,
            loc_use,
            conj,
            conj_use,
            ramp,
            rotated,
            placement.gradient,
            reflect,
            sym,
            max_taps,
            powers,
            prediction,
            norms,
            gathered,
            RevBuf::Scratch(rev_taps),
        );
    }
    finish_residual_values(
        values,
        weights,
        prediction,
        residual,
        placement.phase,
        residual_out,
        index,
    );
    let grid_taps = cf.taps(placement.cf, hold);
    let grid_loc = acc_layout
        .geometry()
        .locate(placement.u, placement.v, grid_taps.oversampling());
    let reach = Reach::of(
        cf,
        acc_layout.geometry(),
        (Mode::Data, placement),
        grid_loc,
        (grid_taps.half_support(), grid_taps.oversampling()),
    );
    if reach == Reach::Off {
        return;
    }
    let (sumwt_opt, clip) = targets(reach, sumwt, scratch);
    spectral_powers(powers, placement.spectral, grid_terms.len());
    spread_sample::<f64, false>(
        acc_layout,
        acc_cells,
        correction,
        sumwt_opt,
        cf,
        rule,
        placement,
        &grid_taps,
        grid_loc,
        Mode::Data,
        grid_terms,
        powers,
        residual,
        weights,
        clip,
        ramp_cache,
        rev_taps,
    );
}

#[allow(clippy::too_many_arguments)]
fn residual_shared_sample(
    grid: &PredictionGrid<'_, f64>,
    acc_layout: &AccumulatorLayout,
    acc_cells: &mut [Complex64],
    correction: &mut [Complex32],
    sumwt: Option<&mut [f64]>,
    cf: &dyn ConvolutionFunctionSet,
    rule: KernelNormalisation,
    placement: &Placement,
    grid_terms: &Range<usize>,
    max_terms: usize,
    values: &[Complex32],
    weights: &[f32],
    index: usize,
    residual_out: Option<&mut [Complex32]>,
    powers: &mut Vec<f64>,
    prediction: &mut [Complex64],
    norms: &mut [Complex64],
    gathered: &mut Vec<(u8, Complex64, Complex64)>,
    residual: &mut [Complex32],
    hold: &mut CellHold,
    ramp_cache: &mut dense::RampCache,
    rev_taps: &mut Vec<Complex32>,
    scratch: &mut Vec<Complex64>,
) {
    let taps = cf.taps(placement.cf, hold);
    let loc = acc_layout
        .geometry()
        .locate(placement.u, placement.v, taps.oversampling());
    let reach = Reach::of(
        cf,
        acc_layout.geometry(),
        (Mode::Data, placement),
        loc,
        (taps.half_support(), taps.oversampling()),
    );
    let pred_fits = reach == Reach::Whole || grid.layout.geometry().fits(loc, taps.half_support());
    if reach == Reach::Off && !pred_fits {
        prediction.fill(Complex64::default());
        finish_residual_values(
            values,
            weights,
            prediction,
            residual,
            placement.phase,
            residual_out,
            index,
        );
        return;
    }
    spectral_powers(powers, placement.spectral, max_terms);
    let (pred_powers, grid_powers) = (&powers[..grid.terms.len()], &powers[..grid_terms.len()]);
    let shape = acc_layout.geometry().grid_shape();
    let reflect = acc_layout.is_half_plane() && loc.x < (shape[0] / 2) as i64;
    let sym = cf.hermitian_symmetry();
    let shift =
        u8::from(placement.gradient != [0.0; 2] && cf.pointing_origin_shift(placement.cf, false));
    let (pred_w_pos, grid_w_pos) = (placement.prediction_w_positive, placement.w > 0.0);
    let pred_conj = cf.prediction_conjugates(placement.cf, pred_w_pos);
    let grid_conj = cf.adjoint_conjugates(placement.cf, Mode::Data, grid_w_pos);
    let (loc_use, grid_conj_use, ramp) = prepare_orientation(
        loc, shape, reflect, sym, &taps, placement, grid_conj, shift, ramp_cache,
    );
    let pred_conj_use = if reflect { !pred_conj } else { pred_conj };
    let reverse_general = reflect && sym == HermitianSymmetry::General;
    let max_taps = if reverse_general {
        let [sx, sy] = cf.max_half_support().map(|h| 2 * usize::from(h) + 1);
        sx * sy
    } else {
        0
    };
    let mut inline = [Complex32::default(); kernel::REV_TAP_INLINE];
    let mut rev_buf = if reverse_general && taps.mueller_planes() == 1 {
        let TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } = taps
        else {
            unreachable!()
        };
        let raw = dense::dense_tile(data, support, oversampling, mueller_planes, loc, 0);
        RevBuf::Cached(
            kernel::reverse_taps(raw, max_taps, &mut inline, rev_taps),
            support,
        )
    } else {
        RevBuf::Scratch(rev_taps)
    };
    prediction.fill(Complex64::default());
    if pred_fits {
        let pred_table = grid.routes[usize::from(pred_w_pos)];
        let pred_plane = grid.layout.planes().local(placement.plane);
        let fast = !grid.divide
            && matches!(taps, TapLayout::SeparableReal { support: 7, .. })
            && pred_table.len() == 4
            && matches!(grid.terms.len(), 1 | 2)
            && try_gather_7_4pol_f64(
                grid,
                pred_plane,
                pred_table,
                &taps,
                loc_use,
                reflect,
                pred_powers,
                prediction,
            );
        if !fast {
            gather_all_pols(
                grid,
                pred_plane,
                pred_table,
                &taps,
                loc,
                loc_use,
                pred_conj,
                pred_conj_use,
                ramp,
                None,
                placement.gradient,
                reflect,
                sym,
                max_taps,
                pred_powers,
                prediction,
                norms,
                gathered,
                match &mut rev_buf {
                    RevBuf::Cached(t, s) => RevBuf::Cached(t, *s),
                    RevBuf::Scratch(v) => RevBuf::Scratch(v),
                },
            );
        }
    }
    finish_residual_values(
        values,
        weights,
        prediction,
        residual,
        placement.phase,
        residual_out,
        index,
    );
    if reach == Reach::Off {
        return;
    }
    spread_residual_shared_sample(
        acc_layout,
        acc_cells,
        correction,
        sumwt,
        cf,
        rule,
        placement,
        shape,
        reach,
        reflect,
        grid_w_pos,
        grid_conj,
        grid_conj_use,
        reverse_general,
        max_taps,
        &taps,
        loc,
        loc_use,
        ramp,
        grid_terms,
        grid_powers,
        residual,
        weights,
        rev_buf,
        scratch,
    );
}

#[allow(clippy::too_many_arguments)]
fn spread_residual_shared_sample(
    acc_layout: &AccumulatorLayout,
    acc_cells: &mut [Complex64],
    correction: &mut [Complex32],
    sumwt: Option<&mut [f64]>,
    cf: &dyn ConvolutionFunctionSet,
    rule: KernelNormalisation,
    placement: &Placement,
    shape: [usize; 2],
    reach: Reach,
    reflect: bool,
    grid_w_pos: bool,
    grid_conj: bool,
    grid_conj_use: bool,
    reverse_general: bool,
    max_taps: usize,
    taps: &TapLayout<'_>,
    loc: CellLocation,
    loc_use: CellLocation,
    ramp: Option<PreparedRamp<'_>>,
    grid_terms: &Range<usize>,
    grid_powers: &[f64],
    residual: &[Complex32],
    weights: &[f32],
    mut rev_buf: RevBuf<'_>,
    scratch: &mut Vec<Complex64>,
) {
    let (mut sumwt_opt, mut clip) = targets(reach, sumwt, scratch);
    let kept = match &clip {
        Some((_, b)) if cf.grid_edge() == GridEdge::Sectioned => Some(*b),
        _ => None,
    };
    if reflect && let Some((_, b)) = clip.as_mut() {
        *b = reflect_cell_box(*b, shape);
    }
    let grid_table = cf.mueller().table(grid_w_pos, false);
    let conj_partner = cf.mueller().conj_partner();
    let grid_plane = acc_layout.planes().local(placement.plane);
    if clip.is_none()
        && try_spread_separable_7_4pol_f64(
            acc_layout,
            acc_cells,
            sumwt_opt.as_deref_mut(),
            rule,
            grid_plane,
            grid_table,
            conj_partner,
            taps,
            loc,
            loc_use,
            grid_conj,
            kept,
            reflect,
            grid_terms,
            grid_powers,
            residual,
            weights,
            Mode::Data,
        )
    {
        return;
    }
    for (gpol, row) in grid_table.iter().enumerate() {
        let mut planes = [(0_u8, Complex64::default()); 4];
        let mut used = 0;
        for (vpol, mueller_plane) in row.iter().enumerate() {
            let Some(mueller) = *mueller_plane else {
                continue;
            };
            let weight = weights[vpol];
            if weight == 0.0 {
                continue;
            }
            let base = widen(residual[vpol]);
            match planes[..used].iter_mut().find(|(m, _)| *m == mueller) {
                Some((_, sum)) => *sum += base,
                None => {
                    planes[used] = (mueller, base);
                    used += 1;
                }
            }
            if let Some(sumwt) = sumwt_opt.as_deref_mut() {
                let norm = norm_factor(rule, kernel_norm(taps, loc, kept, mueller, grid_conj));
                for (t, &pow) in grid_powers.iter().enumerate() {
                    sumwt[acc_layout.block_index(grid_plane, gpol, grid_terms.start + t)] +=
                        f64::from(weight) * pow * norm;
                }
            }
        }
        let dst_gpol = mapped_gpol(conj_partner, gpol, reflect);
        for &(mueller, base) in &planes[..used] {
            let base_use = if reflect { base.conj() } else { base };
            match &mut rev_buf {
                RevBuf::Cached(rev, support) => {
                    debug_assert_eq!(mueller, 0);
                    if clip.is_none()
                        && grid_powers.first().copied() == Some(1.0)
                        && matches!(grid_terms.len(), 2 | 3)
                    {
                        let off = acc_layout.block_offset(grid_plane, dst_gpol, grid_terms.start);
                        let bc = acc_layout.block_cells();
                        spread_rev_buf(
                            &mut acc_cells[off..off + grid_terms.len() * bc],
                            bc,
                            acc_layout.tile(),
                            loc_use,
                            rev,
                            *support,
                            grid_conj_use,
                            ramp,
                            base_use,
                            grid_powers,
                        );
                        continue;
                    }
                    for (pow, term) in grid_powers.iter().zip(grid_terms.clone()) {
                        let off = acc_layout.block_offset(grid_plane, dst_gpol, term);
                        let g = &mut acc_cells[off..off + acc_layout.block_cells()];
                        match clip.as_mut() {
                            None => kernel::spread_dense_taps_prepared::<f64, false>(
                                g,
                                correction,
                                acc_layout.tile(),
                                loc_use,
                                rev,
                                *support,
                                grid_conj_use,
                                ramp,
                                base_use * *pow,
                            ),
                            Some((sc, b)) => {
                                kernel::spread_clipped_dense_taps_prepared::<f64, false>(
                                    g,
                                    correction,
                                    (acc_layout.tile(), *b),
                                    loc_use,
                                    rev,
                                    *support,
                                    grid_conj_use,
                                    ramp,
                                    base_use * *pow,
                                    sc,
                                )
                            }
                        }
                    }
                }
                RevBuf::Scratch(rev_taps) => {
                    spread_mueller_terms::<f64, false>(
                        acc_layout,
                        acc_cells,
                        correction,
                        grid_plane,
                        dst_gpol,
                        grid_terms,
                        grid_powers,
                        loc,
                        loc_use,
                        taps,
                        mueller,
                        grid_conj_use,
                        ramp,
                        base_use,
                        clip.as_mut(),
                        reverse_general,
                        max_taps,
                        rev_taps,
                    );
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn gather_all_pols(
    grid: &PredictionGrid<'_, f64>,
    plane: usize,
    table: &[Vec<Option<u8>>],
    taps: &TapLayout<'_>,
    location: CellLocation,
    loc_use: CellLocation,
    pred_conj: bool,
    conj_use: bool,
    ramp: Option<PreparedRamp<'_>>,
    rotated_pointing: Option<(f64, f64)>,
    gradient: [f32; 2],
    reflect: bool,
    symmetry: HermitianSymmetry,
    max_taps: usize,
    powers: &[f64],
    prediction: &mut [Complex64],
    norms: &mut [Complex64],
    gathered: &mut Vec<(u8, Complex64, Complex64)>,
    mut rev_buf: RevBuf<'_>,
) {
    if grid.divide {
        norms.fill(Complex64::default());
    }
    for (gpol, row) in table.iter().enumerate() {
        let src_gpol = mapped_gpol(grid.conj_partner, gpol, reflect);
        gathered.clear();
        for (vpol, mueller_plane) in row.iter().enumerate() {
            let Some(mueller) = *mueller_plane else {
                continue;
            };
            let (sum, norm) = if let Some((_, s, n)) =
                gathered.iter().find(|(m, _, _)| *m == mueller)
            {
                (*s, *n)
            } else {
                let (s, n) = match &mut rev_buf {
                    RevBuf::Cached(rev, support) => {
                        let bc = grid.layout.block_cells();
                        let norm = if grid.divide {
                            kernel::norm(taps, location, 0, !pred_conj)
                        } else {
                            Complex64::default()
                        };
                        let sum = if grid.terms.len() == 2 && powers.len() == 2 {
                            let o0 = grid.layout.block_offset(plane, src_gpol, grid.terms.start);
                            let o1 =
                                grid.layout
                                    .block_offset(plane, src_gpol, grid.terms.start + 1);
                            kernel::gather_dense_taps_pair_prepared::<f64>(
                                &grid.cells[o0..o0 + bc],
                                &grid.cells[o1..o1 + bc],
                                grid.layout.tile(),
                                loc_use,
                                rev,
                                *support,
                                conj_use,
                                ramp,
                                [powers[0], powers[1]],
                            )
                        } else {
                            powers.iter().zip(grid.terms.clone()).fold(
                                Complex64::default(),
                                |acc, (p, t)| {
                                    let o = grid.layout.block_offset(plane, src_gpol, t);
                                    acc + kernel::gather_dense_taps_prepared::<f64>(
                                        &grid.cells[o..o + bc],
                                        grid.layout.tile(),
                                        loc_use,
                                        rev,
                                        *support,
                                        conj_use,
                                        ramp,
                                    ) * *p
                                },
                            )
                        };
                        (sum.conj(), norm)
                    }
                    RevBuf::Scratch(rev_taps) => gather_mueller_terms::<f64>(
                        GatherContext {
                            layout: grid.layout,
                            cells: grid.cells,
                            plane,
                            gpol: src_gpol,
                            terms: &grid.terms,
                            powers,
                            location,
                            loc_use,
                            taps,
                            mueller,
                            conjugate: pred_conj,
                            conj_use,
                            ramp,
                            rotated_pointing,
                            gradient,
                            divide: grid.divide,
                            reflect,
                            symmetry,
                            max_taps,
                        },
                        rev_taps,
                    ),
                };
                gathered.push((mueller, s, n));
                (s, n)
            };
            if grid.divide {
                norms[vpol] += norm;
            }
            prediction[vpol] += sum;
        }
    }
    if grid.divide {
        for (p, n) in prediction.iter_mut().zip(norms.iter()) {
            *p = if *n == Complex64::default() {
                Complex64::default()
            } else {
                *p / n
            };
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn try_gather_7_4pol_f64(
    grid: &PredictionGrid<'_, f64>,
    plane: usize,
    table: &[Vec<Option<u8>>],
    taps: &TapLayout<'_>,
    loc_use: CellLocation,
    reflect: bool,
    powers: &[f64],
    prediction: &mut [Complex64],
) -> bool {
    let TapLayout::SeparableReal {
        rows, support: 7, ..
    } = *taps
    else {
        return false;
    };
    if table.iter().any(|r| r.iter().flatten().any(|&m| m != 0)) {
        return false;
    }
    let rx = &rows[usize::from(loc_use.ox) * 7..][..7];
    let ry = &rows[usize::from(loc_use.oy) * 7..][..7];
    let (x0, y0) = kernel::block_origin(grid.layout.tile(), loc_use, [3, 3]);
    let nx = grid.layout.tile().shape[0];
    let bc = grid.layout.block_cells();
    let get = |gpol: usize, t: usize| {
        let off = grid.layout.block_offset(plane, gpol, grid.terms.start + t);
        &grid.cells[off..off + bc]
    };
    let gathered = match grid.terms.len() {
        1 => crate::cpu::simd::try_gather_separable_7_4pol_single_f64(
            [get(0, 0), get(1, 0), get(2, 0), get(3, 0)],
            nx,
            x0,
            y0,
            rx,
            ry,
        ),
        2 => crate::cpu::simd::try_gather_separable_7_4pol_pair_f64(
            [
                [get(0, 0), get(0, 1)],
                [get(1, 0), get(1, 1)],
                [get(2, 0), get(2, 1)],
                [get(3, 0), get(3, 1)],
            ],
            nx,
            x0,
            y0,
            rx,
            ry,
            [powers[0], powers[1]],
        ),
        _ => None,
    };
    let Some(sums) = gathered else { return false };
    for (gpol, row) in table.iter().enumerate() {
        let src_gpol = mapped_gpol(grid.conj_partner, gpol, reflect);
        let sum = if reflect {
            sums[src_gpol].conj()
        } else {
            sums[src_gpol]
        };
        for (vpol, m) in row.iter().enumerate() {
            if m.is_some() {
                prediction[vpol] += sum;
            }
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spread_rev_buf(
    buf: &mut [Complex64],
    bc: usize,
    tile: crate::accumulator::Tile,
    loc_use: CellLocation,
    taps: &[Complex32],
    support: [u16; 2],
    conj_use: bool,
    ramp: Option<PreparedRamp<'_>>,
    base_use: Complex64,
    powers: &[f64],
) {
    match powers.len() {
        2 if powers[0] == 1.0 => {
            let (g0, g1) = buf.split_at_mut(bc);
            kernel::spread_dense_taps_pair_prepared::<f64>(
                g0, g1, tile, loc_use, taps, support, conj_use, ramp, base_use, powers[1],
            );
        }
        3 if powers[0] == 1.0 => {
            let (g0, rest) = buf.split_at_mut(bc);
            let (g1, g2) = rest.split_at_mut(bc);
            kernel::spread_dense_taps_triple_prepared::<f64>(
                g0,
                g1,
                g2,
                tile,
                loc_use,
                taps,
                support,
                conj_use,
                ramp,
                base_use,
                [powers[1], powers[2]],
            );
        }
        _ => {
            for (g, &p) in buf.chunks_exact_mut(bc).zip(powers) {
                kernel::spread_dense_taps_prepared::<f64, false>(
                    g,
                    &mut [],
                    tile,
                    loc_use,
                    taps,
                    support,
                    conj_use,
                    ramp,
                    base_use * p,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_residual_values(
    values: &[Complex32],
    weights: &[f32],
    prediction: &[Complex64],
    residual: &mut [Complex32],
    phase: f64,
    residual_out: Option<&mut [Complex32]>,
    index: usize,
) {
    let npol = values.len();
    for vpol in 0..npol {
        let weight = f64::from(weights[vpol]);
        residual[vpol] = values[vpol] - narrow(prediction[vpol] * weight);
    }
    if let Some(out) = residual_out {
        let phasor = Complex64::from_polar(1.0, -phase);
        for vpol in 0..npol {
            let weight = f64::from(weights[vpol]);
            out[index * npol + vpol] = if weight == 0.0 {
                Complex32::default()
            } else {
                narrow(widen(residual[vpol]) * phasor / weight)
            };
        }
    }
}
