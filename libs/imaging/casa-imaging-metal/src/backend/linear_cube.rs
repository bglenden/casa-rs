// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host preparation and dispatch for the fused 2-plane linear-cube residual
//! kernel (`linear_cube_residual` / `linear_cube_residual_single`).

use std::ops::Range;

use casa_imaging_operator::{
    AccumulatorLayout, CellBox, ConvolutionFunctionSet, GridAccumulator, GridEdge,
    HermitianSymmetry, KernelNormalisation, Mode, NO_CELL, OperatorError, PreparedModelGrids,
    Reach, SampleBlock, TapUse,
};

use super::{Kernel, MetalBackend, ParallelFor, Readback, device_cells};
use crate::LinearCubePair;
use crate::records::{
    CONJUGATE_ADJOINT, CONJUGATE_FORWARD, CONJUGATE_PREDICTED, CONJUGATE_VALUE, DirtyBatch,
    KnownTable, KnownTables, LinearPairRecord, MAX_TERMS, P1_CONJUGATE_FORWARD,
    P1_CONJUGATE_PREDICTED, P1_PREDICTS, P1_REVERSE_TAPS_FORWARD, P1_W_POSITIVE, PREDICTS,
    REVERSE_TAPS_ADJOINT, REVERSE_TAPS_FORWARD, Routes, SHIFT_POINTING_ORIGIN, SampleRecord,
    Targets, accumulate_sumwt, reach_for_edge, reflect_anchor, reflect_cell_box,
    reflect_even_location, tile_extent, tile_origin,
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

#[allow(clippy::too_many_arguments)]
fn resolve_leg(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    placement_u: f64,
    placement_v: f64,
    pair: &LinearCubePair,
    leg: usize,
    model_layout: &AccumulatorLayout,
    is_general: bool,
    cx: i64,
    shape: [usize; 2],
) -> ResolvedLeg {
    let plane_global = pair.plane[leg];
    let alpha = pair.alpha[leg];
    if plane_global == NO_CELL
        || !model_layout.planes().contains(plane_global)
        || (alpha[0] == 0.0 && alpha[1] == 0.0)
    {
        return ResolvedLeg::default();
    }
    let key = pair.cf[leg];
    let forward: &KnownTable = &known[&cf.tap_id(key, TapUse::Predict)];
    let geometry = model_layout.geometry();
    let u = placement_u * pair.freq_scale[leg];
    let v = placement_v * pair.freq_scale[leg];
    let location = geometry.locate(u, v, forward.oversampling);
    if !geometry.fits(location, forward.half_support) {
        return ResolvedLeg::default();
    }
    let reflect = model_layout.is_half_plane() && location.x < cx;
    let loc_use = if !reflect {
        location
    } else if is_general {
        reflect_anchor(location, shape)
    } else {
        reflect_even_location(location, shape, forward.oversampling)
    };
    let origin = tile_origin(model_layout, loc_use, forward.half_support, true);
    let w_positive = (pair.flags[leg] & 1) != 0;
    let conj_forward = cf.prediction_conjugates(key, w_positive) ^ reflect;
    ResolvedLeg {
        predicts: true,
        w_positive,
        conj_forward,
        conj_predicted: reflect,
        reverse_taps: reflect && is_general,
        dense: forward.dense,
        table: forward.index,
        plane: model_layout.planes().local(plane_global) as u32,
        fine: [loc_use.ox, loc_use.oy],
        origin,
        alpha,
    }
}

/// Fill `records[j]` and `pair_out[j]` for samples `range` of `block` and
/// `pairs`, accumulating `sumwt` in `f64` and recording per-plane dirty tiles.
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_linear_cube(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    pairs: &[LinearCubePair],
    range: Range<usize>,
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    pair_out: &mut [LinearPairRecord],
) -> DirtyBatch {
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
    let is_general = symmetry == HermitianSymmetry::General;
    let geometry = adj_layout.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let tile = adj_layout.tile();
    let tile_full_clip = [[0; 2], tile.shape.map(tile_extent)];
    let mueller = cf.mueller();
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let mut dirty = DirtyBatch::new(adj_layout.planes().len(), tile.shape.map(|n| n as u32));
    let mut powers = [0.0_f64; MAX_TERMS];
    let mut last_adj: Option<(casa_imaging_operator::CfKey, &KnownTable, [bool; 2], bool)> = None;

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
        let l0 = resolve_leg(
            cf,
            known,
            placement.u,
            placement.v,
            pair,
            0,
            model_layout,
            is_general,
            cx,
            shape,
        );
        let l1 = resolve_leg(
            cf,
            known,
            placement.u,
            placement.v,
            pair,
            1,
            model_layout,
            is_general,
            cx,
            shape,
        );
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
        let record = &mut records[local];
        *record = record_val;
        pair_out[local] = pair_val;
        if reach != Reach::Off {
            dirty.include(record, table.half_support);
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
                block.weights_of(index),
                adj_layout,
                plane as usize,
                terms,
                None,
                &mut powers,
                sumwt,
            );
        }
    }
    dirty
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
