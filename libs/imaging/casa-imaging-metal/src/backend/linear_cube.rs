// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host preparation and dispatch for the fused 2-plane linear-cube residual
//! kernel (`linear_cube_residual` / `linear_cube_residual_single`).

use std::ops::Range;

use casa_imaging_operator::{
    AccumulatorLayout, CellBox, CellLocation, CfKey, ConvolutionFunctionSet, GridAccumulator,
    GridEdge, GridGeometry, HermitianSymmetry, KernelNormalisation, Mode, OperatorError,
    PlaneRange, PreparedModelGrids, Reach, SampleBlock, TapUse,
};

use super::bounds::BoundsTracker;
use super::{Kernel, MetalBackend, ParallelFor, Readback, device_cells};
use crate::LinearCubePair;
use crate::records::{
    CONJUGATE_ADJOINT, CONJUGATE_FORWARD, CONJUGATE_PREDICTED, CONJUGATE_VALUE, DirtyBatch,
    KnownTable, KnownTables, LinearPairRecord, MAX_TERMS, P1_CONJUGATE_FORWARD,
    P1_CONJUGATE_PREDICTED, P1_PREDICTS, P1_REVERSE_TAPS_FORWARD, P1_W_POSITIVE, PREDICTS,
    PlaneDirtyRun, REVERSE_TAPS_ADJOINT, REVERSE_TAPS_FORWARD, Routes, SHIFT_POINTING_ORIGIN,
    SampleRecord, SingleSumwtRun, Targets, accumulate_sumwt, reach_for_edge, reflect_anchor,
    reflect_cell_box, reflect_even_location, tile_extent, tile_origin,
};

/// Resolved forward gather state for one output-plane leg of a
/// [`LinearCubePair`].
#[derive(Clone, Copy, Default)]
struct ResolvedLeg {
    predicts: bool,
    w_positive: bool,
    conj_forward: bool,
    conj_predicted: bool,
    reverse_taps: bool,
    dense: bool,
    table: u32,
    plane: u32,
    fine: [u16; 2],
    origin: [i32; 2],
    alpha: [f32; 2],
}

struct LegContext<'a> {
    model_layout: &'a AccumulatorLayout,
    model_geometry: &'a GridGeometry,
    model_planes: PlaneRange,
    model_hp: bool,
    same_geometry: bool,
    is_general: bool,
    cx: i64,
    shape: [usize; 2],
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn resolve_leg<'a>(
    cf: &dyn ConvolutionFunctionSet,
    known: &'a KnownTables,
    last_fwd: &mut Option<(CfKey, &'a KnownTable, [bool; 2])>,
    placement_u: f64,
    placement_v: f64,
    adj_location: CellLocation,
    adj_oversampling: u16,
    pair: &LinearCubePair,
    leg: usize,
    ctx: &LegContext<'_>,
) -> ResolvedLeg {
    let plane_global = pair.plane_index(leg);
    let alpha = pair.alpha[leg];
    if !ctx.model_planes.contains(plane_global) || (alpha[0] == 0.0 && alpha[1] == 0.0) {
        return ResolvedLeg::default();
    }
    let key = pair.cf_key(leg);
    let (forward, fwd_conj_tbl) = match *last_fwd {
        Some((k, tbl, conj)) if k == key => (tbl, conj),
        _ => {
            let tbl = &known[&cf.tap_id(key, TapUse::Predict)];
            let conj = [
                cf.prediction_conjugates(key, false),
                cf.prediction_conjugates(key, true),
            ];
            *last_fwd = Some((key, tbl, conj));
            (tbl, conj)
        }
    };
    let freq_scale = pair.freq_scale(leg);
    let location = if pair.freq_delta[leg] == 0.0
        && forward.oversampling == adj_oversampling
        && ctx.same_geometry
    {
        adj_location
    } else {
        ctx.model_geometry.locate(
            placement_u * freq_scale,
            placement_v * freq_scale,
            forward.oversampling,
        )
    };
    if !ctx.model_geometry.fits(location, forward.half_support) {
        return ResolvedLeg::default();
    }
    let reflect = ctx.model_hp && location.x < ctx.cx;
    let loc_use = if !reflect {
        location
    } else if ctx.is_general {
        reflect_anchor(location, ctx.shape)
    } else {
        reflect_even_location(location, ctx.shape, forward.oversampling)
    };
    let origin = tile_origin(ctx.model_layout, loc_use, forward.half_support, true);
    let w_positive = pair.w_positive(leg);
    let conj_forward = fwd_conj_tbl[usize::from(w_positive)] ^ reflect;
    ResolvedLeg {
        predicts: true,
        w_positive,
        conj_forward,
        conj_predicted: reflect,
        reverse_taps: reflect && ctx.is_general,
        dense: forward.dense,
        table: forward.index,
        plane: ctx.model_planes.local(plane_global) as u32,
        fine: [loc_use.ox, loc_use.oy],
        origin,
        alpha,
    }
}

/// Fill `records[j]` and `pair_out[j]` for samples `range` of `block` and
/// `pairs`, accumulating `sumwt` in `f64`, updating `dirty`, and recording
/// fixed-point bounds inline through `bounds`.
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_linear_cube(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    pairs: &[LinearCubePair],
    range: Range<usize>,
    targets: &Targets<'_>,
    sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    pair_out: &mut [LinearPairRecord],
    dirty: &mut DirtyBatch,
    bounds: Option<&mut BoundsTracker<'_>>,
) {
    let grid_edge = cf.grid_edge();
    let symmetry = cf.hermitian_symmetry();
    let rule = cf.normalisation();
    let (adj_layout, ref terms) = *targets.adjoint.as_ref().expect("linear cube has adjoint");
    let model_layout = targets.model.expect("linear cube has model");
    let adjoint_hp = adj_layout.is_half_plane();
    let model_hp = model_layout.is_half_plane();
    assert!(
        !(adjoint_hp || model_hp) || symmetry != HermitianSymmetry::None,
        "half-plane Metal grids require Hermitian symmetry"
    );
    let geometry = adj_layout.geometry();
    let model_geometry = model_layout.geometry();
    let same_geometry = std::ptr::eq(model_geometry, geometry) || model_geometry == geometry;
    if grid_edge == GridEdge::Whole
        && symmetry == HermitianSymmetry::Even
        && same_geometry
        && rule == KernelNormalisation::UnitSum
    {
        prepare_linear_cube_standard(
            cf,
            known,
            block,
            pairs,
            range,
            adj_layout,
            terms.start,
            model_layout,
            sumwt,
            records,
            pair_out,
            dirty,
            bounds,
            adjoint_hp,
            model_hp,
        );
        return;
    }
    prepare_linear_cube_general(
        cf,
        known,
        block,
        pairs,
        range,
        adj_layout,
        terms,
        model_layout,
        sumwt,
        records,
        pair_out,
        dirty,
        bounds,
        grid_edge,
        symmetry,
        rule,
        same_geometry,
        adjoint_hp,
        model_hp,
    );
}

/// Fast monomorphized path for `LinearCubeResidual` when `grid_edge == Whole`,
/// `symmetry == Even`, `same_geometry`, and `rule == UnitSum`.
#[allow(clippy::too_many_arguments)]
fn prepare_linear_cube_standard(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    pairs: &[LinearCubePair],
    range: Range<usize>,
    adj_layout: &AccumulatorLayout,
    term: usize,
    model_layout: &AccumulatorLayout,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    pair_out: &mut [LinearPairRecord],
    dirty: &mut DirtyBatch,
    mut bounds: Option<&mut BoundsTracker<'_>>,
    adjoint_hp: bool,
    model_hp: bool,
) {
    let geometry = adj_layout.geometry();
    let model_geometry = model_layout.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let leg_ctx = LegContext {
        model_layout,
        model_geometry,
        model_planes: model_layout.planes(),
        model_hp,
        same_geometry: true,
        is_general: false,
        cx,
        shape,
    };
    let tile = adj_layout.tile();
    let tile_full_clip = [[0; 2], tile.shape.map(tile_extent)];
    let mueller = cf.mueller();
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let mut dirty_run = PlaneDirtyRun::new(dirty);
    let mut sumwt_run = SingleSumwtRun::new(mueller.grid_pols());
    let mut last_adj: Option<(CfKey, &KnownTable, [bool; 2], bool)> = None;
    let mut last_fwd: Option<(CfKey, &KnownTable, [bool; 2])> = None;

    for (local, index) in range.enumerate() {
        let placement = &block.placements[index];
        let pair = &pairs[index];
        let (table, adj_conj_tbl, pointing_shift) = match last_adj {
            Some((k, tbl, conj, shift)) if k == placement.cf => (tbl, conj, shift),
            _ => {
                let tbl = &known[&cf.tap_id(placement.cf, TapUse::Grid(Mode::Data))];
                let conj = [
                    cf.adjoint_conjugates(placement.cf, Mode::Data, false),
                    cf.adjoint_conjugates(placement.cf, Mode::Data, true),
                ];
                let shift = cf.pointing_origin_shift(placement.cf, false);
                last_adj = Some((placement.cf, tbl, conj, shift));
                (tbl, conj, shift)
            }
        };
        let location = geometry.locate(placement.u, placement.v, table.oversampling);
        let whole = geometry.fits(location, table.half_support);
        let adj_reflect = adjoint_hp && location.x < cx;
        let loc_use = if adj_reflect {
            reflect_even_location(location, shape, table.oversampling)
        } else {
            location
        };
        let origin = tile_origin(adj_layout, loc_use, table.half_support, whole);
        let [clip_low, clip_high] = if whole { tile_full_clip } else { [[0; 2]; 2] };
        let w_positive = placement.w > 0.0;
        let adj_conj = adj_conj_tbl[usize::from(w_positive)];
        let l0 = if pair.plane[0] == LinearCubePair::UNUSED_PLANE {
            ResolvedLeg::default()
        } else {
            resolve_leg(
                cf,
                known,
                &mut last_fwd,
                placement.u,
                placement.v,
                location,
                table.oversampling,
                pair,
                0,
                &leg_ctx,
            )
        };
        let l1 = if pair.plane[1] == LinearCubePair::UNUSED_PLANE {
            ResolvedLeg::default()
        } else {
            resolve_leg(
                cf,
                known,
                &mut last_fwd,
                placement.u,
                placement.v,
                location,
                table.oversampling,
                pair,
                1,
                &leg_ctx,
            )
        };
        if placement.gradient != [0.0; 2] && (table.dense || l0.dense || l1.dense) {
            dirty.has_ramp = true;
        }
        let plane = adj_layout.planes().local(placement.plane) as u32;
        let (record_val, pair_val) = pack_linear_sample(
            origin,
            loc_use,
            plane,
            table.index,
            placement.gradient,
            clip_low,
            clip_high,
            (w_positive, adj_conj, adj_reflect, false, pointing_shift),
            l0,
            l1,
        );
        records[local] = record_val;
        pair_out[local] = pair_val;
        if whole {
            let lo_x = origin[0] as u32;
            let lo_y = origin[1] as u32;
            let hi_x = lo_x + 2 * u32::from(table.half_support[0]) + 1;
            let hi_y = lo_y + 2 * u32::from(table.half_support[1]) + 1;
            dirty_run.include_rect(dirty, plane, lo_x, lo_y, hi_x, hi_y);
            let weights = block.weights_of(index);
            if let Some(sw) = sumwt.as_deref_mut() {
                sumwt_run.add(
                    plane as usize,
                    w_positive,
                    weights,
                    &adjoint_routes,
                    adj_layout,
                    term,
                    sw,
                );
            }
            if let Some(tracker) = bounds.as_deref_mut()
                && tracker.is_active()
            {
                tracker.record_linear_cube(
                    plane as usize,
                    w_positive,
                    table.index,
                    placement.gradient,
                    (l0.predicts, l0.table, l0.alpha),
                    (l1.predicts, l1.table, l1.alpha),
                    block.values_of(index),
                    weights,
                );
            }
        }
    }
    dirty_run.flush(dirty);
    if let Some(sw) = sumwt {
        sumwt_run.flush(adj_layout, term, sw);
    }
}

#[allow(clippy::too_many_arguments)]
fn prepare_linear_cube_general(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    pairs: &[LinearCubePair],
    range: Range<usize>,
    adj_layout: &AccumulatorLayout,
    terms: &Range<usize>,
    model_layout: &AccumulatorLayout,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    pair_out: &mut [LinearPairRecord],
    dirty: &mut DirtyBatch,
    mut bounds: Option<&mut BoundsTracker<'_>>,
    grid_edge: GridEdge,
    symmetry: HermitianSymmetry,
    rule: KernelNormalisation,
    same_geometry: bool,
    adjoint_hp: bool,
    model_hp: bool,
) {
    let is_general = symmetry == HermitianSymmetry::General;
    let geometry = adj_layout.geometry();
    let model_geometry = model_layout.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let leg_ctx = LegContext {
        model_layout,
        model_geometry,
        model_planes: model_layout.planes(),
        model_hp,
        same_geometry,
        is_general,
        cx,
        shape,
    };
    let tile = adj_layout.tile();
    let tile_full_clip = [[0; 2], tile.shape.map(tile_extent)];
    let mueller = cf.mueller();
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let mut dirty_run = PlaneDirtyRun::new(dirty);
    let mut powers = [0.0_f64; MAX_TERMS];
    let mut last_adj: Option<(CfKey, &KnownTable, [bool; 2], bool)> = None;
    let mut last_fwd: Option<(CfKey, &KnownTable, [bool; 2])> = None;

    for (local, index) in range.enumerate() {
        let placement = &block.placements[index];
        let pair = &pairs[index];
        let (table, adj_conj_tbl, pointing_shift) = match last_adj {
            Some((k, tbl, conj, shift)) if k == placement.cf => (tbl, conj, shift),
            _ => {
                let tbl = &known[&cf.tap_id(placement.cf, TapUse::Grid(Mode::Data))];
                let conj = [
                    cf.adjoint_conjugates(placement.cf, Mode::Data, false),
                    cf.adjoint_conjugates(placement.cf, Mode::Data, true),
                ];
                let shift = cf.pointing_origin_shift(placement.cf, false);
                last_adj = Some((placement.cf, tbl, conj, shift));
                (tbl, conj, shift)
            }
        };
        let location = geometry.locate(placement.u, placement.v, table.oversampling);
        let reach = reach_for_edge(
            grid_edge,
            geometry,
            Mode::Data,
            placement,
            location,
            (table.half_support, table.oversampling),
        );
        let adj_reflect = adjoint_hp && location.x < cx;
        let loc_use = if !adj_reflect {
            location
        } else if is_general {
            reflect_anchor(location, shape)
        } else {
            reflect_even_location(location, shape, table.oversampling)
        };
        let origin = tile_origin(
            adj_layout,
            loc_use,
            table.half_support,
            reach == Reach::Whole,
        );
        let kept: Option<CellBox> = match reach {
            Reach::Clipped { cells, .. } if grid_edge == GridEdge::Sectioned => Some(cells),
            _ => None,
        };
        let ([clip_low, clip_high], weighs) = match reach {
            Reach::Whole => (tile_full_clip, true),
            Reach::Clipped { cells, weighs } => {
                let cells = if adj_reflect {
                    reflect_cell_box(cells, shape)
                } else {
                    cells
                };
                let bound = |axis: usize, edge: usize| {
                    let cell = cells[axis][edge] - tile.origin[axis] as i64;
                    tile_extent(cell.clamp(0, tile.shape[axis] as i64) as usize)
                };
                (
                    [[bound(0, 0), bound(1, 0)], [bound(0, 1), bound(1, 1)]],
                    weighs,
                )
            }
            Reach::Off => ([[0; 2]; 2], false),
        };
        let w_positive = placement.w > 0.0;
        let adj_conj = adj_conj_tbl[usize::from(w_positive)];
        let l0 = if pair.plane[0] == LinearCubePair::UNUSED_PLANE {
            ResolvedLeg::default()
        } else {
            resolve_leg(
                cf,
                known,
                &mut last_fwd,
                placement.u,
                placement.v,
                location,
                table.oversampling,
                pair,
                0,
                &leg_ctx,
            )
        };
        let l1 = if pair.plane[1] == LinearCubePair::UNUSED_PLANE {
            ResolvedLeg::default()
        } else {
            resolve_leg(
                cf,
                known,
                &mut last_fwd,
                placement.u,
                placement.v,
                location,
                table.oversampling,
                pair,
                1,
                &leg_ctx,
            )
        };
        if placement.gradient != [0.0; 2] && (table.dense || l0.dense || l1.dense) {
            dirty.has_ramp = true;
        }
        let plane = adj_layout.planes().local(placement.plane) as u32;
        let (record_val, pair_val) = pack_linear_sample(
            origin,
            loc_use,
            plane,
            table.index,
            placement.gradient,
            clip_low,
            clip_high,
            (
                w_positive,
                adj_conj,
                adj_reflect,
                is_general,
                pointing_shift,
            ),
            l0,
            l1,
        );
        records[local] = record_val;
        pair_out[local] = pair_val;
        let weights = block.weights_of(index);
        if reach != Reach::Off {
            dirty_run.include_record(dirty, &record_val, table.half_support);
        }
        if let (Some(sumwt), true) = (sumwt.as_deref_mut(), weighs) {
            accumulate_sumwt(
                cf,
                placement,
                Mode::Data,
                location,
                table,
                kept,
                adj_conj,
                rule,
                &adjoint_routes[usize::from(w_positive)],
                weights,
                adj_layout,
                plane as usize,
                terms,
                None,
                &mut powers,
                sumwt,
            );
        }
        if let Some(tracker) = bounds.as_deref_mut()
            && tracker.is_active()
            && clip_low[0] < clip_high[0]
            && clip_low[1] < clip_high[1]
        {
            tracker.record_linear_cube(
                plane as usize,
                w_positive,
                table.index,
                placement.gradient,
                (l0.predicts, l0.table, l0.alpha),
                (l1.predicts, l1.table, l1.alpha),
                block.values_of(index),
                weights,
            );
        }
    }
    dirty_run.flush(dirty);
}

/// Pre-resolved uniform table metadata for [`pack_linear_sample_located`].
#[derive(Clone, Copy)]
pub(super) struct LinearTableInfo {
    pub(super) index: u32,
    pub(super) oversampling: u16,
    pub(super) half_support: [u16; 2],
    pub(super) dense: bool,
    pub(super) conj: [bool; 2],
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn resolve_uniform_leg(
    model_layout: &AccumulatorLayout,
    model_geometry: &GridGeometry,
    model_planes: PlaneRange,
    model_hp: bool,
    cx: i64,
    shape: [usize; 2],
    placement_u: f64,
    placement_v: f64,
    adj_location: CellLocation,
    adj_oversampling: u16,
    fwd: LinearTableInfo,
    pair: &LinearCubePair,
    leg: usize,
) -> ResolvedLeg {
    let plane_global = pair.plane_index(leg);
    let alpha = pair.alpha[leg];
    if !model_planes.contains(plane_global) || (alpha[0] == 0.0 && alpha[1] == 0.0) {
        return ResolvedLeg::default();
    }
    let freq_scale = pair.freq_scale(leg);
    let location = if pair.freq_delta[leg] == 0.0 && fwd.oversampling == adj_oversampling {
        adj_location
    } else {
        model_geometry.locate(
            placement_u * freq_scale,
            placement_v * freq_scale,
            fwd.oversampling,
        )
    };
    if !model_geometry.fits(location, fwd.half_support) {
        return ResolvedLeg::default();
    }
    let reflect = model_hp && location.x < cx;
    let loc_use = if reflect {
        reflect_even_location(location, shape, fwd.oversampling)
    } else {
        location
    };
    let origin = tile_origin(model_layout, loc_use, fwd.half_support, true);
    let w_positive = pair.w_positive(leg);
    let conj_forward = fwd.conj[usize::from(w_positive)] ^ reflect;
    ResolvedLeg {
        predicts: true,
        w_positive,
        conj_forward,
        conj_predicted: reflect,
        reverse_taps: false,
        dense: fwd.dense,
        table: fwd.index,
        plane: model_planes.local(plane_global) as u32,
        fine: [loc_use.ox, loc_use.oy],
        origin,
        alpha,
    }
}

/// Result of [`pack_linear_sample_located`].
pub(super) struct PackedLinearSample {
    pub(super) record: SampleRecord,
    pub(super) pair: LinearPairRecord,
    pub(super) whole: bool,
    pub(super) l0: (bool, u32, [f32; 2]),
    pub(super) l1: (bool, u32, [f32; 2]),
    pub(super) has_ramp: bool,
}

/// Pack one `Standard` (`GridEdge::Whole`, `UnitSum`, `HermitianSymmetry::Even`,
/// `same_geometry`) linear-cube residual sample from a precomputed adjoint
/// [`CellLocation`], skipping duplicate `geometry.locate` when leg
/// `freq_delta == 0.0` and oversampling matches.
#[inline]
#[allow(clippy::too_many_arguments)]
pub(super) fn pack_linear_sample_located(
    adj_layout: &AccumulatorLayout,
    model_layout: &AccumulatorLayout,
    tile_full_clip: [[i32; 2]; 2],
    adjoint_hp: bool,
    model_hp: bool,
    pointing_shift: bool,
    adj_table: LinearTableInfo,
    fwd_table: LinearTableInfo,
    placement: &casa_imaging_operator::Placement,
    located: CellLocation,
    pair: &LinearCubePair,
) -> PackedLinearSample {
    let geometry = adj_layout.geometry();
    let model_geometry = model_layout.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let model_planes = model_layout.planes();
    let whole = geometry.fits(located, adj_table.half_support);
    let adj_reflect = adjoint_hp && located.x < cx;
    let loc_use = if adj_reflect {
        reflect_even_location(located, shape, adj_table.oversampling)
    } else {
        located
    };
    let origin = tile_origin(adj_layout, loc_use, adj_table.half_support, whole);
    let [clip_low, clip_high] = if whole { tile_full_clip } else { [[0; 2]; 2] };
    let w_positive = placement.w > 0.0;
    let adj_conj = adj_table.conj[usize::from(w_positive)];
    let l0 = if pair.plane[0] == LinearCubePair::UNUSED_PLANE {
        ResolvedLeg::default()
    } else {
        resolve_uniform_leg(
            model_layout,
            model_geometry,
            model_planes,
            model_hp,
            cx,
            shape,
            placement.u,
            placement.v,
            located,
            adj_table.oversampling,
            fwd_table,
            pair,
            0,
        )
    };
    let l1 = if pair.plane[1] == LinearCubePair::UNUSED_PLANE {
        ResolvedLeg::default()
    } else {
        resolve_uniform_leg(
            model_layout,
            model_geometry,
            model_planes,
            model_hp,
            cx,
            shape,
            placement.u,
            placement.v,
            located,
            adj_table.oversampling,
            fwd_table,
            pair,
            1,
        )
    };
    let has_ramp = placement.gradient != [0.0; 2] && (adj_table.dense || l0.dense || l1.dense);
    let plane = adj_layout.planes().local(placement.plane) as u32;
    let (record_val, pair_val) = pack_linear_sample(
        origin,
        loc_use,
        plane,
        adj_table.index,
        placement.gradient,
        clip_low,
        clip_high,
        (w_positive, adj_conj, adj_reflect, false, pointing_shift),
        l0,
        l1,
    );
    PackedLinearSample {
        record: record_val,
        pair: pair_val,
        whole,
        l0: (l0.predicts, l0.table, l0.alpha),
        l1: (l1.predicts, l1.table, l1.alpha),
        has_ramp,
    }
}

#[allow(clippy::too_many_arguments)]
fn pack_linear_sample(
    origin: [i32; 2],
    loc_use: casa_imaging_operator::CellLocation,
    plane: u32,
    table: u32,
    gradient: [f32; 2],
    clip_low: [i32; 2],
    clip_high: [i32; 2],
    (w_positive, adj_conj, adj_reflect, is_general, pointing_shift): (bool, bool, bool, bool, bool),
    l0: ResolvedLeg,
    l1: ResolvedLeg,
) -> (SampleRecord, LinearPairRecord) {
    let flags = u32::from(w_positive)
        | (u32::from(l0.w_positive) << 1)
        | if l0.predicts { PREDICTS } else { 0 }
        | if gradient != [0.0; 2] && pointing_shift {
            SHIFT_POINTING_ORIGIN
        } else {
            0
        }
        | if adj_conj ^ adj_reflect {
            CONJUGATE_ADJOINT
        } else {
            0
        }
        | if l0.conj_forward {
            CONJUGATE_FORWARD
        } else {
            0
        }
        | if adj_reflect { CONJUGATE_VALUE } else { 0 }
        | if adj_reflect && is_general {
            REVERSE_TAPS_ADJOINT
        } else {
            0
        }
        | if l0.conj_predicted {
            CONJUGATE_PREDICTED
        } else {
            0
        }
        | if l0.reverse_taps {
            REVERSE_TAPS_FORWARD
        } else {
            0
        }
        | if l1.w_positive { P1_W_POSITIVE } else { 0 }
        | if l1.predicts { P1_PREDICTS } else { 0 }
        | if l1.conj_forward {
            P1_CONJUGATE_FORWARD
        } else {
            0
        }
        | if l1.conj_predicted {
            P1_CONJUGATE_PREDICTED
        } else {
            0
        }
        | if l1.reverse_taps {
            P1_REVERSE_TAPS_FORWARD
        } else {
            0
        };
    let record = SampleRecord {
        origin,
        fine: [loc_use.ox, loc_use.oy],
        plane,
        model_plane: l0.plane,
        table,
        prediction_table: l0.table,
        prediction_fine: l0.fine,
        // Unused by `ChannelLocal` (single term); carries leg-1 table index.
        spectral: f32::from_bits(l1.table),
        flags,
        gradient,
        clip_low,
        clip_high,
    };
    let pair = LinearPairRecord {
        p0_origin: l0.origin,
        p1_origin: l1.origin,
        p1_plane: l1.plane,
        p1_fine: l1.fine,
        p0_alpha: l0.alpha,
        p1_alpha: l1.alpha,
    };
    (record, pair)
}

impl MetalBackend {
    /// Fused 2-plane linear-cube residual pass: gathers up to two output
    /// planes from `model` at each leg's plane-centre frequency UVW location
    /// with `alpha = β_p · e^{i(φ_sample − φ_p)}`, subtracts from `values`,
    /// and spreads the residual into `acc` without `BlockPrediction`,
    /// `NativeSource`, or `DeviceNativeCells`.
    ///
    /// Requires `cf.normalisation() != KernelNormalisation::KernelSum` and a
    /// single-term (channel-local) `model` and `acc`.
    ///
    /// # Errors
    ///
    /// As [`casa_imaging_operator::GridBackend::apply`].
    #[allow(clippy::too_many_arguments)]
    pub fn linear_cube_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        linear_pairs: &[&[LinearCubePair]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(
            self.kernels.matches_cf(cf),
            "a Metal backend serves the kernel set it was made for"
        );
        assert_ne!(
            cf.normalisation(),
            KernelNormalisation::KernelSum,
            "fused 2-plane linear-cube residual requires UnitSum or RealSum normalisation"
        );
        assert_eq!(
            model.layout().terms(),
            1,
            "fused 2-plane linear-cube residual expects single-term channel-local model grids"
        );
        assert_eq!(
            parts.len(),
            linear_pairs.len(),
            "linear_pairs must have one slice per SampleBlock"
        );
        for (part, pairs) in parts.iter().zip(linear_pairs) {
            assert_eq!(
                part.npol,
                cf.mueller().visibility_pols(),
                "block polarizations must match the kernel set routing"
            );
            assert_eq!(
                part.len(),
                pairs.len(),
                "linear_pairs slice length must match SampleBlock length"
            );
        }
        if parts.iter().all(SampleBlock::is_empty) {
            return Ok(());
        }
        let model_buf = self.model_copy(model)?;
        let (layout, storage, sumwt) = acc.backend_parts();
        let terms = layout
            .term_range(Mode::Data)
            .expect("residual gridding needs the data terms");
        assert_eq!(
            terms.len(),
            1,
            "fused 2-plane linear-cube residual expects single-term channel-local accumulator"
        );
        let targets = Targets {
            mode: Mode::Data,
            adjoint: Some((layout, terms)),
            psf_terms: None,
            model: Some(model.layout()),
        };
        let params = self.params(cf, &parts[0], &targets, false);
        self.run(
            Kernel::LinearCubeResidual,
            cf,
            parts,
            None,
            Some(linear_pairs),
            &targets,
            sumwt,
            Some(device_cells(storage)),
            Some(model_buf),
            None,
            Readback::None,
            false,
            params,
            parallel,
        )
    }
}
