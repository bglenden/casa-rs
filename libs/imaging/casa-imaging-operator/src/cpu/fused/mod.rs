// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused CPU `f64` gridding and residual paths: single-pass `Data+PSF`,
//! 4-pol `IQUV` `7×7` separable kernels, and shared-setup `Residual`.

use std::ops::Range;

use num_complex::{Complex32, Complex64};

use super::dense::{self, DenseBlock, PreparedRamp};
use super::{
    Clip, CpuBackend, GatherContext, PredictionGrid, gather_mueller_terms, kernel, mapped_gpol,
    narrow, spectral_powers, spread_mueller_terms, spread_sample, targets, widen,
};
use crate::accumulator::{AccumulatorLayout, CpuGridParts, GridAccumulator, Mode};
use crate::backend::PreparedModelGrids;
use crate::convolution::{
    CellHold, ConvolutionFunctionSet, GridEdge, HermitianSymmetry, KernelNormalisation, TapLayout,
    TapUse,
};
use crate::edge::{CellBox, Reach};
use crate::error::OperatorError;
use crate::geometry::CellLocation;
use crate::half_plane::{reflect_anchor, reflect_cell_box, reflect_even_location};
use crate::sample::{Placement, SampleBlock};

mod residual;
#[cfg(test)]
mod tests;

pub(super) use residual::residual_f64;
use residual::spread_rev_buf;

/// Prepared per-sample tap orientation and pointing ramp shared across modes.
struct PreparedSample<'a> {
    location: CellLocation,
    loc_use: CellLocation,
    conj_use: bool,
    reflect: bool,
    conj_partner: [u8; 4],
    reverse_general: bool,
    max_taps: usize,
    kept: Option<CellBox>,
    ramp: Option<PreparedRamp<'a>>,
}

fn kernel_norm(
    taps: &TapLayout<'_>,
    location: CellLocation,
    kept: Option<CellBox>,
    mueller: u8,
    conjugate: bool,
) -> Complex64 {
    match kept {
        Some(cells) => kernel::clipped_norm(taps, location, cells, mueller, conjugate),
        None => kernel::norm(taps, location, mueller, conjugate),
    }
}

fn norm_factor(rule: KernelNormalisation, norm: Complex64) -> f64 {
    match rule {
        KernelNormalisation::UnitSum => 1.0,
        KernelNormalisation::RealSum => norm.re,
        KernelNormalisation::KernelSum => norm.norm(),
    }
}

/// Fused `Mode::Data` + `Mode::Psf` accumulation for `f64` grids.
pub(super) fn grid_data_and_psf_f64(
    backend: &mut CpuBackend,
    block: &SampleBlock<'_>,
    cf: &dyn ConvolutionFunctionSet,
    acc: &mut GridAccumulator,
) -> Result<(), OperatorError> {
    let CpuGridParts {
        layout,
        cells,
        correction,
        mut sumwt,
    } = acc.parts_mut::<f64>();
    let data_terms = layout
        .term_range(Mode::Data)
        .expect("fused data+PSF needs data terms");
    let psf_terms = layout
        .term_range(Mode::Psf)
        .expect("fused data+PSF needs PSF terms");
    let max_terms = data_terms.len().max(psf_terms.len());
    let rule = cf.normalisation();
    let CpuBackend {
        powers,
        hold,
        ramp_cache,
        rev_taps,
        ..
    } = backend;
    let mut scratch = Vec::new();
    for (index, placement) in block.placements.iter().enumerate() {
        let (values, weights) = (block.values_of(index), block.weights_of(index));
        let w_pos = placement.w > 0.0;
        let same_taps = cf.tap_id(placement.cf, TapUse::Grid(Mode::Data))
            == cf.tap_id(placement.cf, TapUse::Grid(Mode::Psf));
        let conj_d = cf.adjoint_conjugates(placement.cf, Mode::Data, w_pos);
        let conj_p = cf.adjoint_conjugates(placement.cf, Mode::Psf, w_pos);
        let has_grad = placement.gradient != [0.0; 2];
        let shift_d = u8::from(has_grad && cf.pointing_origin_shift(placement.cf, false));
        let shift_p = u8::from(has_grad && cf.pointing_origin_shift(placement.cf, true));
        if !(same_taps && conj_d == conj_p && shift_d == shift_p) {
            for (mode, terms) in [(Mode::Data, &data_terms), (Mode::Psf, &psf_terms)] {
                let taps = TapUse::Grid(mode)
                    .taps(cf, placement.cf, hold)
                    .ok_or(OperatorError::WeightKernelUnavailable { key: placement.cf })?;
                let loc = layout
                    .geometry()
                    .locate(placement.u, placement.v, taps.oversampling());
                let reach = Reach::of(
                    cf,
                    layout.geometry(),
                    (mode, placement),
                    loc,
                    (taps.half_support(), taps.oversampling()),
                );
                if reach == Reach::Off {
                    continue;
                }
                let (sumwt_opt, clip) = targets(reach, sumwt.as_deref_mut(), &mut scratch);
                spectral_powers(powers, placement.spectral, terms.len());
                spread_sample::<f64, false>(
                    layout, cells, correction, sumwt_opt, cf, rule, placement, &taps, loc, mode,
                    terms, powers, values, weights, clip, ramp_cache, rev_taps,
                );
            }
            continue;
        }
        let taps = cf.taps(placement.cf, hold);
        let loc = layout
            .geometry()
            .locate(placement.u, placement.v, taps.oversampling());
        let reach = Reach::of(
            cf,
            layout.geometry(),
            (Mode::Data, placement),
            loc,
            (taps.half_support(), taps.oversampling()),
        );
        if reach == Reach::Off {
            continue;
        }
        let (sumwt_opt, mut clip) = targets(reach, sumwt.as_deref_mut(), &mut scratch);
        spectral_powers(powers, placement.spectral, max_terms);
        let kept = match &clip {
            Some((_, box_cells)) if cf.grid_edge() == GridEdge::Sectioned => Some(*box_cells),
            _ => None,
        };
        let shape = layout.geometry().grid_shape();
        let reflect = layout.is_half_plane() && loc.x < (shape[0] / 2) as i64;
        let symmetry = cf.hermitian_symmetry();
        if reflect && let Some((_, box_cells)) = clip.as_mut() {
            *box_cells = reflect_cell_box(*box_cells, shape);
        }
        let (loc_use, conj_use, ramp) = prepare_orientation(
            loc, shape, reflect, symmetry, &taps, placement, conj_d, shift_d, ramp_cache,
        );
        let reverse_general = reflect && symmetry == HermitianSymmetry::General;
        let max_taps = if reverse_general {
            let [sx, sy] = cf.max_half_support().map(|h| 2 * usize::from(h) + 1);
            sx * sy
        } else {
            0
        };
        let sample = PreparedSample {
            location: loc,
            loc_use,
            conj_use,
            reflect,
            conj_partner: cf.mueller().conj_partner(),
            reverse_general,
            max_taps,
            kept,
            ramp,
        };
        let table = cf.mueller().table(w_pos, false);
        let plane = layout.planes().local(placement.plane);
        spread_data_and_psf_sample(
            layout,
            cells,
            correction,
            sumwt_opt,
            rule,
            plane,
            table,
            &taps,
            &sample,
            conj_d,
            &data_terms,
            &psf_terms,
            powers,
            values,
            weights,
            clip,
            rev_taps,
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn prepare_orientation<'a>(
    location: CellLocation,
    shape: [usize; 2],
    reflect: bool,
    symmetry: HermitianSymmetry,
    taps: &TapLayout<'_>,
    placement: &Placement,
    conjugate: bool,
    origin_shift: u8,
    ramp_cache: &'a mut dense::RampCache,
) -> (CellLocation, bool, Option<PreparedRamp<'a>>) {
    if !reflect {
        return (
            location,
            conjugate,
            ramp_cache.prepare(placement.gradient, location, taps, origin_shift),
        );
    }
    match symmetry {
        HermitianSymmetry::Even => (
            reflect_even_location(location, shape, taps.oversampling()),
            !conjugate,
            None,
        ),
        HermitianSymmetry::General => (
            reflect_anchor(location, shape),
            !conjugate,
            ramp_cache.prepare_reflected(placement.gradient, location, taps, origin_shift),
        ),
        HermitianSymmetry::None => unreachable!("half-plane grids require Hermitian symmetry"),
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_dp_planes_and_sumwt(
    layout: &AccumulatorLayout,
    mut sumwt: Option<&mut [f64]>,
    rule: KernelNormalisation,
    plane: usize,
    gpol: usize,
    row: &[Option<u8>],
    taps: &TapLayout<'_>,
    sample: &PreparedSample<'_>,
    conjugate: bool,
    data_terms: &Range<usize>,
    psf_terms: &Range<usize>,
    data_powers: &[f64],
    psf_powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
) -> ([(u8, Complex64, f64); 4], usize) {
    let mut planes = [(0_u8, Complex64::default(), 0.0_f64); 4];
    let mut used = 0;
    for (vpol, mueller_plane) in row.iter().enumerate() {
        let Some(mueller) = *mueller_plane else {
            continue;
        };
        let weight = weights[vpol];
        if weight == 0.0 {
            continue;
        }
        let d_base = widen(values[vpol]);
        let p_re = f64::from(weight);
        match planes[..used].iter_mut().find(|(m, _, _)| *m == mueller) {
            Some((_, d_sum, p_sum)) => {
                *d_sum += d_base;
                *p_sum += p_re;
            }
            None => {
                planes[used] = (mueller, d_base, p_re);
                used += 1;
            }
        }
        if let Some(sumwt) = sumwt.as_deref_mut() {
            let norm = norm_factor(
                rule,
                kernel_norm(taps, sample.location, sample.kept, mueller, conjugate),
            );
            for (t, &pow) in data_powers.iter().enumerate() {
                sumwt[layout.block_index(plane, gpol, data_terms.start + t)] += p_re * pow * norm;
            }
            for (t, &pow) in psf_powers.iter().enumerate() {
                sumwt[layout.block_index(plane, gpol, psf_terms.start + t)] += p_re * pow * norm;
            }
        }
    }
    (planes, used)
}

#[allow(clippy::too_many_arguments)]
fn spread_data_and_psf_sample(
    layout: &AccumulatorLayout,
    cells: &mut [Complex64],
    correction: &mut [Complex32],
    mut sumwt: Option<&mut [f64]>,
    rule: KernelNormalisation,
    plane: usize,
    table: &[Vec<Option<u8>>],
    taps: &TapLayout<'_>,
    sample: &PreparedSample<'_>,
    conjugate: bool,
    data_terms: &Range<usize>,
    psf_terms: &Range<usize>,
    powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
    mut clip: Option<Clip<'_, f64>>,
    rev_taps: &mut Vec<Complex32>,
) {
    let data_powers = &powers[..data_terms.len()];
    let psf_powers = &powers[..psf_terms.len()];
    let fast_ok =
        clip.is_none() && psf_terms.start == data_terms.end && powers.first().copied() == Some(1.0);
    if fast_ok {
        if let TapLayout::SeparableReal {
            rows, support: 7, ..
        } = *taps
            && (data_terms.len(), psf_terms.len()) == (2, 3)
            && !sample.reverse_general
            && (table.len() == 4 || table.len() == 1)
            && try_spread_7_data_psf_2_3(
                layout,
                cells,
                sumwt.as_deref_mut(),
                rule,
                plane,
                table,
                taps,
                rows,
                sample,
                conjugate,
                data_terms,
                psf_terms,
                data_powers,
                psf_powers,
                values,
                weights,
            )
        {
            return;
        }
        if matches!(*taps, TapLayout::Dense { .. }) && data_terms.len() <= 4 && psf_terms.len() <= 8
        {
            spread_dense_data_psf_sample(
                layout,
                cells,
                sumwt,
                rule,
                plane,
                table,
                taps,
                sample,
                conjugate,
                data_terms,
                psf_terms,
                data_powers,
                psf_powers,
                values,
                weights,
                rev_taps,
            );
            return;
        }
    }
    for (gpol, row) in table.iter().enumerate() {
        let (planes, used) = collect_dp_planes_and_sumwt(
            layout,
            sumwt.as_deref_mut(),
            rule,
            plane,
            gpol,
            row,
            taps,
            sample,
            conjugate,
            data_terms,
            psf_terms,
            data_powers,
            psf_powers,
            values,
            weights,
        );
        let dst_gpol = mapped_gpol(sample.conj_partner, gpol, sample.reflect);
        for &(mueller, d_base, p_re) in &planes[..used] {
            let d_use = if sample.reflect {
                d_base.conj()
            } else {
                d_base
            };
            spread_mueller_terms::<f64, false>(
                layout,
                cells,
                correction,
                plane,
                dst_gpol,
                data_terms,
                data_powers,
                sample.location,
                sample.loc_use,
                taps,
                mueller,
                sample.conj_use,
                sample.ramp,
                d_use,
                clip.as_mut(),
                sample.reverse_general,
                sample.max_taps,
                rev_taps,
            );
            spread_mueller_terms::<f64, false>(
                layout,
                cells,
                correction,
                plane,
                dst_gpol,
                psf_terms,
                psf_powers,
                sample.location,
                sample.loc_use,
                taps,
                mueller,
                sample.conj_use,
                sample.ramp,
                Complex64::new(p_re, 0.0),
                clip.as_mut(),
                sample.reverse_general,
                sample.max_taps,
                rev_taps,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spread_dense_data_psf_sample(
    layout: &AccumulatorLayout,
    cells: &mut [Complex64],
    mut sumwt: Option<&mut [f64]>,
    rule: KernelNormalisation,
    plane: usize,
    table: &[Vec<Option<u8>>],
    taps: &TapLayout<'_>,
    sample: &PreparedSample<'_>,
    conjugate: bool,
    data_terms: &Range<usize>,
    psf_terms: &Range<usize>,
    data_powers: &[f64],
    psf_powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
    rev_taps: &mut Vec<Complex32>,
) {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!()
    };
    let block_cells = layout.block_cells();
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = kernel::block_origin(layout.tile(), sample.loc_use, [sx / 2, sy / 2]);
    let nx = layout.tile().shape[0];
    let (nd, np) = (data_terms.len(), psf_terms.len());
    let mut inline = [Complex32::default(); kernel::REV_TAP_INLINE];
    for (gpol, row) in table.iter().enumerate() {
        let (planes, used) = collect_dp_planes_and_sumwt(
            layout,
            sumwt.as_deref_mut(),
            rule,
            plane,
            gpol,
            row,
            taps,
            sample,
            conjugate,
            data_terms,
            psf_terms,
            data_powers,
            psf_powers,
            values,
            weights,
        );
        for &(mueller, d_base, p_re) in &planes[..used] {
            let d_use = if sample.reflect {
                d_base.conj()
            } else {
                d_base
            };
            let tile_loc = if sample.reverse_general {
                sample.location
            } else {
                sample.loc_use
            };
            let raw = dense::dense_tile(
                data,
                support,
                oversampling,
                mueller_planes,
                tile_loc,
                mueller,
            );
            let tile_taps = if sample.reverse_general {
                kernel::reverse_taps(raw, sample.max_taps, &mut inline, rev_taps)
            } else {
                raw
            };
            let dst_gpol = mapped_gpol(sample.conj_partner, gpol, sample.reflect);
            let off = layout.block_offset(plane, dst_gpol, data_terms.start);
            let (d_buf, p_buf) =
                cells[off..off + (nd + np) * block_cells].split_at_mut(nd * block_cells);
            if d_use == Complex64::default() {
                spread_rev_buf(
                    p_buf,
                    block_cells,
                    layout.tile(),
                    sample.loc_use,
                    tile_taps,
                    support,
                    sample.conj_use,
                    sample.ramp,
                    Complex64::new(p_re, 0.0),
                    psf_powers,
                );
                continue;
            }
            if p_re == 0.0 {
                spread_rev_buf(
                    d_buf,
                    block_cells,
                    layout.tile(),
                    sample.loc_use,
                    tile_taps,
                    support,
                    sample.conj_use,
                    sample.ramp,
                    d_use,
                    data_powers,
                );
                continue;
            }
            let block = DenseBlock {
                nx,
                origin: [x0, y0],
                support: [sx, sy],
                taps: tile_taps,
                conjugate: sample.conj_use,
            };
            let mut d_slices: [&mut [Complex64]; 4] = std::array::from_fn(|_| &mut [][..]);
            let mut p_slices: [&mut [Complex64]; 8] = std::array::from_fn(|_| &mut [][..]);
            for (slot, chunk) in d_slices[..nd]
                .iter_mut()
                .zip(d_buf.chunks_exact_mut(block_cells))
            {
                *slot = chunk;
            }
            for (slot, chunk) in p_slices[..np]
                .iter_mut()
                .zip(p_buf.chunks_exact_mut(block_cells))
            {
                *slot = chunk;
            }
            let ok = match (sample.ramp, sample.conj_use) {
                (Some(r), false) => super::simd::try_spread_dense_data_psf_f64::<true, false>(
                    &mut d_slices[..nd],
                    &mut p_slices[..np],
                    &block,
                    r,
                    d_use,
                    p_re,
                    data_powers,
                    psf_powers,
                ),
                (Some(r), true) => super::simd::try_spread_dense_data_psf_f64::<true, true>(
                    &mut d_slices[..nd],
                    &mut p_slices[..np],
                    &block,
                    r,
                    d_use,
                    p_re,
                    data_powers,
                    psf_powers,
                ),
                (None, false) => super::simd::try_spread_dense_data_psf_f64::<false, false>(
                    &mut d_slices[..nd],
                    &mut p_slices[..np],
                    &block,
                    PreparedRamp::NONE,
                    d_use,
                    p_re,
                    data_powers,
                    psf_powers,
                ),
                (None, true) => super::simd::try_spread_dense_data_psf_f64::<false, true>(
                    &mut d_slices[..nd],
                    &mut p_slices[..np],
                    &block,
                    PreparedRamp::NONE,
                    d_use,
                    p_re,
                    data_powers,
                    psf_powers,
                ),
            };
            if !ok {
                spread_dense_data_psf_scalar(
                    &mut d_slices[..nd],
                    &mut p_slices[..np],
                    &block,
                    sample.ramp,
                    d_use,
                    p_re,
                    data_powers,
                    psf_powers,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn try_spread_7_data_psf_2_3(
    layout: &AccumulatorLayout,
    cells: &mut [Complex64],
    sumwt: Option<&mut [f64]>,
    rule: KernelNormalisation,
    plane: usize,
    table: &[Vec<Option<u8>>],
    taps: &TapLayout<'_>,
    rows: &[f32],
    sample: &PreparedSample<'_>,
    conjugate: bool,
    data_terms: &Range<usize>,
    psf_terms: &Range<usize>,
    data_powers: &[f64],
    psf_powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
) -> bool {
    let mut data_vals = [Complex64::default(); 4];
    let mut psf_vals_re = [0.0_f64; 4];
    for (gpol, row) in table.iter().enumerate() {
        for (vpol, mueller_plane) in row.iter().enumerate() {
            let Some(mueller) = *mueller_plane else {
                continue;
            };
            if mueller != 0 {
                return false;
            }
            let weight = weights[vpol];
            if weight == 0.0 {
                continue;
            }
            data_vals[gpol] += widen(values[vpol]);
            psf_vals_re[gpol] += f64::from(weight);
        }
    }
    if let Some(sumwt) = sumwt {
        let norm = norm_factor(
            rule,
            kernel_norm(taps, sample.location, sample.kept, 0, conjugate),
        );
        for (gpol, row) in table.iter().enumerate() {
            for (vpol, mueller_plane) in row.iter().enumerate() {
                if mueller_plane.is_none() || weights[vpol] == 0.0 {
                    continue;
                }
                let wf = f64::from(weights[vpol]);
                for (t, &pow) in data_powers.iter().enumerate() {
                    sumwt[layout.block_index(plane, gpol, data_terms.start + t)] += wf * pow * norm;
                }
                for (t, &pow) in psf_powers.iter().enumerate() {
                    sumwt[layout.block_index(plane, gpol, psf_terms.start + t)] += wf * pow * norm;
                }
            }
        }
    }
    if sample.reflect {
        let mut d_mapped = [Complex64::default(); 4];
        let mut p_mapped = [0.0_f64; 4];
        for gpol in 0..table.len() {
            let dst = usize::from(sample.conj_partner[gpol]);
            d_mapped[dst] = data_vals[gpol].conj();
            p_mapped[dst] = psf_vals_re[gpol];
        }
        data_vals = d_mapped;
        psf_vals_re = p_mapped;
    }
    let rx = &rows[usize::from(sample.loc_use.ox) * 7..][..7];
    let ry = &rows[usize::from(sample.loc_use.oy) * 7..][..7];
    let (x0, y0) = kernel::block_origin(layout.tile(), sample.loc_use, [3, 3]);
    let nx = layout.tile().shape[0];
    let block_cells = layout.block_cells();
    let pol_stride = layout.terms() * block_cells;
    let base = layout.block_offset(plane, 0, 0);
    let (data_start, psf_start) = (
        data_terms.start * block_cells,
        psf_terms.start * block_cells,
    );
    if table.len() == 4 {
        let [p0, p1, p2, p3] = split_4(&mut cells[base..base + 4 * pol_stride], pol_stride);
        let (d0, q0) = split_dp_2_3(p0, data_start, psf_start, block_cells);
        let (d1, q1) = split_dp_2_3(p1, data_start, psf_start, block_cells);
        let (d2, q2) = split_dp_2_3(p2, data_start, psf_start, block_cells);
        let (d3, q3) = split_dp_2_3(p3, data_start, psf_start, block_cells);
        if !super::simd::try_spread_separable_7_4pol_data_psf_2_3_f64(
            [d0, d1, d2, d3],
            [q0, q1, q2, q3],
            nx,
            x0,
            y0,
            rx,
            ry,
            data_vals,
            psf_vals_re,
            data_powers[1],
            [psf_powers[1], psf_powers[2]],
        ) {
            for (gpol, (dv, pv)) in data_vals.into_iter().zip(psf_vals_re).enumerate() {
                let dst_gpol = mapped_gpol(sample.conj_partner, gpol, sample.reflect);
                let off = layout.block_offset(plane, dst_gpol, data_terms.start);
                let (d, q) = split_dp_2_3(
                    &mut cells[off..off + 5 * block_cells],
                    0,
                    2 * block_cells,
                    block_cells,
                );
                spread_7_dp_2_3_scalar(
                    d,
                    q,
                    nx,
                    x0,
                    y0,
                    rx,
                    ry,
                    dv,
                    pv,
                    data_powers[1],
                    [psf_powers[1], psf_powers[2]],
                );
            }
        }
        return true;
    }
    let off = layout.block_offset(plane, 0, data_terms.start);
    let (mut d, mut q) = split_dp_2_3(
        &mut cells[off..off + 5 * block_cells],
        0,
        2 * block_cells,
        block_cells,
    );
    let [d0, d1] = &mut d;
    let [q0, q1, q2] = &mut q;
    if !super::simd::try_spread_separable_7_data_psf_2_3_f64(
        [d0, d1],
        [q0, q1, q2],
        nx,
        x0,
        y0,
        rx,
        ry,
        data_vals[0],
        psf_vals_re[0],
        data_powers[1],
        [psf_powers[1], psf_powers[2]],
    ) {
        spread_7_dp_2_3_scalar(
            d,
            q,
            nx,
            x0,
            y0,
            rx,
            ry,
            data_vals[0],
            psf_vals_re[0],
            data_powers[1],
            [psf_powers[1], psf_powers[2]],
        );
    }
    true
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` spread for 1, 2, or 3 real terms.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_4pol_f64(
    layout: &AccumulatorLayout,
    cells: &mut [Complex64],
    sumwt: Option<&mut [f64]>,
    rule: KernelNormalisation,
    plane: usize,
    table: &[Vec<Option<u8>>],
    conj_partner: [u8; 4],
    taps: &TapLayout<'_>,
    location: CellLocation,
    loc_use: CellLocation,
    conjugate: bool,
    kept: Option<CellBox>,
    reflect: bool,
    terms: &Range<usize>,
    powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
    mode: Mode,
) -> bool {
    let TapLayout::SeparableReal {
        rows, support: 7, ..
    } = *taps
    else {
        return false;
    };
    if table.len() != 4
        || powers.first().copied() != Some(1.0)
        || powers.len() != terms.len()
        || !matches!(terms.len(), 1..=3)
    {
        return false;
    }
    let mut vals = [Complex64::default(); 4];
    for (gpol, row) in table.iter().enumerate() {
        for (vpol, mueller_plane) in row.iter().enumerate() {
            let Some(mueller) = *mueller_plane else {
                continue;
            };
            if mueller != 0 {
                return false;
            }
            let weight = weights[vpol];
            if weight == 0.0 {
                continue;
            }
            vals[gpol] += widen(match mode {
                Mode::Data => values[vpol],
                Mode::Psf | Mode::Weight => Complex32::new(weight, 0.0),
            });
        }
    }
    if terms.len() == 3 && vals.iter().any(|v| v.im != 0.0) {
        return false;
    }
    let rx = &rows[usize::from(loc_use.ox) * 7..][..7];
    let ry = &rows[usize::from(loc_use.oy) * 7..][..7];
    let (x0, y0) = kernel::block_origin(layout.tile(), loc_use, [3, 3]);
    let nx = layout.tile().shape[0];
    let block_cells = layout.block_cells();
    let pol_stride = layout.terms() * block_cells;
    let base = layout.block_offset(plane, 0, 0);
    let term_start = terms.start * block_cells;
    let vals_use = if reflect {
        let mut mapped = [Complex64::default(); 4];
        for gpol in 0..4 {
            mapped[usize::from(conj_partner[gpol])] = vals[gpol].conj();
        }
        mapped
    } else {
        vals
    };
    let dispatched = {
        let [p0, p1, p2, p3] = split_4(&mut cells[base..base + 4 * pol_stride], pol_stride);
        match terms.len() {
            1 => super::simd::try_spread_separable_7_4pol_single_f64(
                [
                    split_1(p0, term_start, block_cells),
                    split_1(p1, term_start, block_cells),
                    split_1(p2, term_start, block_cells),
                    split_1(p3, term_start, block_cells),
                ],
                nx,
                x0,
                y0,
                rx,
                ry,
                vals_use,
            ),
            2 => super::simd::try_spread_separable_7_4pol_pair_f64(
                [
                    split_2(p0, term_start, block_cells),
                    split_2(p1, term_start, block_cells),
                    split_2(p2, term_start, block_cells),
                    split_2(p3, term_start, block_cells),
                ],
                nx,
                x0,
                y0,
                rx,
                ry,
                vals_use,
                powers[1],
            ),
            3 => super::simd::try_spread_separable_7_4pol_triple_real_f64(
                [
                    split_3(p0, term_start, block_cells),
                    split_3(p1, term_start, block_cells),
                    split_3(p2, term_start, block_cells),
                    split_3(p3, term_start, block_cells),
                ],
                nx,
                x0,
                y0,
                rx,
                ry,
                vals_use.map(|v| v.re),
                [powers[1], powers[2]],
            ),
            _ => false,
        }
    };
    if !dispatched {
        return false;
    }
    if let Some(sumwt) = sumwt {
        let norm = norm_factor(rule, kernel_norm(taps, location, kept, 0, conjugate));
        for (gpol, row) in table.iter().enumerate() {
            for (vpol, mueller_plane) in row.iter().enumerate() {
                if mueller_plane.is_none() || weights[vpol] == 0.0 {
                    continue;
                }
                let wf = f64::from(weights[vpol]);
                for (t, &pow) in powers.iter().enumerate() {
                    sumwt[layout.block_index(plane, gpol, terms.start + t)] += wf * pow * norm;
                }
            }
        }
    }
    true
}

fn split_1(pol: &mut [Complex64], start: usize, bc: usize) -> &mut [Complex64] {
    &mut pol[start..start + bc]
}

fn split_2(pol: &mut [Complex64], start: usize, bc: usize) -> [&mut [Complex64]; 2] {
    let (a, b) = pol[start..start + 2 * bc].split_at_mut(bc);
    [a, b]
}

fn split_3(pol: &mut [Complex64], start: usize, bc: usize) -> [&mut [Complex64]; 3] {
    let (a, rest) = pol[start..start + 3 * bc].split_at_mut(bc);
    let (b, c) = rest.split_at_mut(bc);
    [a, b, c]
}

fn split_4(slice: &mut [Complex64], stride: usize) -> [&mut [Complex64]; 4] {
    let (p0, rest) = slice.split_at_mut(stride);
    let (p1, rest) = rest.split_at_mut(stride);
    let (p2, p3) = rest.split_at_mut(stride);
    [p0, p1, p2, p3]
}

fn split_dp_2_3(
    pol: &mut [Complex64],
    data_start: usize,
    psf_start: usize,
    bc: usize,
) -> ([&mut [Complex64]; 2], [&mut [Complex64]; 3]) {
    debug_assert_eq!(psf_start, data_start + 2 * bc);
    let (d_buf, p_buf) = pol[data_start..data_start + 5 * bc].split_at_mut(2 * bc);
    let (d0, d1) = d_buf.split_at_mut(bc);
    let (p0, rest) = p_buf.split_at_mut(bc);
    let (p1, p2) = rest.split_at_mut(bc);
    ([d0, d1], [p0, p1, p2])
}

#[allow(clippy::too_many_arguments)]
fn spread_7_dp_2_3_scalar(
    data: [&mut [Complex64]; 2],
    psf: [&mut [Complex64]; 3],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    data_val: Complex64,
    psf_val_re: f64,
    data_scale1: f64,
    psf_scales: [f64; 2],
) {
    let ([d0, d1], [p0, p1, p2]) = (data, psf);
    for (iy, &wy) in ry.iter().enumerate() {
        let wy = f64::from(wy);
        let base = (y0 + iy) * nx + x0;
        let (dv0, dv1) = (data_val * wy, data_val * wy * data_scale1);
        let (pv0, pv1, pv2) = (
            psf_val_re * wy,
            psf_val_re * wy * psf_scales[0],
            psf_val_re * wy * psf_scales[1],
        );
        for (ix, &wx) in rx.iter().enumerate() {
            let wx = f64::from(wx);
            d0[base + ix] += dv0 * wx;
            d1[base + ix] += dv1 * wx;
            p0[base + ix].re += pv0 * wx;
            p1[base + ix].re += pv1 * wx;
            p2[base + ix].re += pv2 * wx;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spread_dense_data_psf_scalar(
    data_grids: &mut [&mut [Complex64]],
    psf_grids: &mut [&mut [Complex64]],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    data_value: Complex64,
    psf_value_re: f64,
    data_powers: &[f64],
    psf_powers: &[f64],
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let r = ramp.unwrap_or(PreparedRamp::NONE);
    let psf_base = Complex64::new(psf_value_re, 0.0);
    let mut row_phasor = r.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut d_start = if ramp.is_some() {
            data_value * row_phasor
        } else {
            data_value
        };
        let mut p_start = if ramp.is_some() {
            psf_base * row_phasor
        } else {
            psf_base
        };
        let mut offset = 0usize;
        for seg_taps in taps.chunks(dense::RAMP_SEGMENT) {
            for (ix, &tap) in seg_taps.iter().enumerate() {
                let w = if ramp.is_some() {
                    dense::oriented(tap, block.conjugate) * r.factors[ix]
                } else {
                    dense::oriented(tap, block.conjugate)
                };
                let (d0, p0, col) = (d_start * w, p_start * w, base + offset + ix);
                for (g, &pow) in data_grids.iter_mut().zip(data_powers) {
                    g[col] += d0 * pow;
                }
                for (g, &pow) in psf_grids.iter_mut().zip(psf_powers) {
                    g[col] += p0 * pow;
                }
            }
            offset += seg_taps.len();
            if ramp.is_some() {
                d_start *= r.segment;
                p_start *= r.segment;
            }
        }
        if ramp.is_some() {
            row_phasor *= r.step_y;
        }
    }
}
