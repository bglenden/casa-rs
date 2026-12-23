// SPDX-License-Identifier: LGPL-3.0-or-later
//! Two-pass packed-slice execution for diagonal gains, matrices, parang, and ionosphere.

use super::*;

pub(in crate::execute) enum PackedStep {
    GainPairs(std::ops::Range<usize>),
    MissingAntenna,
    ParallacticAngle,
    JonesMatrix {
        table_index: usize,
        matrix: polarization::JonesMatrix,
        ant1: Arc<CalibrationGrid>,
        ant2: Arc<CalibrationGrid>,
        interp: ApplyInterpolationMode,
    },
    PositionAngle {
        table_index: usize,
        ant1: Arc<CalibrationGrid>,
        ant2: Arc<CalibrationGrid>,
        interp: ApplyInterpolationMode,
    },
    Ionosphere {
        table_index: usize,
        ant1: Arc<CalibrationGrid>,
        ant2: Arc<CalibrationGrid>,
    },
}

fn complex_slice_eligible(
    g1: &CalibrationGrid,
    g2: &CalibrationGrid,
    require_fortran: bool,
) -> bool {
    let (CalibrationGrid::Complex(a), CalibrationGrid::Complex(b)) = (g1, g2) else {
        return false;
    };
    !require_fortran || (a.as_fortran_slices().is_some() && b.as_fortran_slices().is_some())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_packed_steps<const FORWARD: bool>(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    propagate_flags: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    step_meta: &[TableStepMeta],
    cache: &mut RowGeometryCache,
    scratch: &mut RowScratch,
    chunk: &mut ChunkContext,
) -> Result<bool, ApplyExecutionError> {
    let n_corr = corr_types.len();
    let eligible = n_corr <= FAST_GAIN_RECEPTOR_LIMIT
        && chain.legacy_scans.is_empty()
        && chain.steps.iter().all(|s| match *s {
            ApplyStep::Table(ti) => {
                step_meta[ti].packed_step_ok && !step_meta[ti].first_receptor_only(n_corr)
            }
            ApplyStep::ParallacticAngle => chain.parang.is_some(),
        });
    scratch.fast_gain_pairs.clear();
    scratch.packed_steps.clear();
    scratch.weight_factor_passes.clear();
    if !eligible {
        return Ok(false);
    }
    let Some(data_spw_idx) = chunk.data_spw_idx else {
        return Ok(false);
    };
    let data_spw = &plan.measurement_set_spectral_windows[data_spw_idx];
    for &step in &chain.steps {
        let ApplyStep::Table(ti) = step else {
            scratch.packed_steps.push(PackedStep::ParallacticAngle);
            continue;
        };
        let tp = &plan.calibration_tables[ti];
        let tc = &mut chunk.tables[ti];
        let last_row = tc.last_row_index;
        let applicable = tc.applies_chunk
            && tp.applicable_row_indices.as_ref().is_none_or(|rows| {
                ChunkTableCache::contains_sorted_row(
                    rows,
                    row.row_index,
                    &mut tc.applicable_cursor,
                    last_row,
                )
            });
        let available = !FORWARD
            || (tc.spw_available
                && !ChunkTableCache::contains_sorted_row(
                    &tp.unavailable_row_indices,
                    row.row_index,
                    &mut tc.unavailable_cursor,
                    last_row,
                ));
        tc.last_row_index = row.row_index;
        let applies = applicable && available;
        if !applies {
            continue;
        }
        let meta = step_meta[ti];
        let lt = &chain.tables[ti];
        if meta.pol_matrix.is_some() || meta.position_angle || meta.is_ionosphere {
            let Some((_, cal_spw_idx, _, _)) = chunk.tables[ti].header else {
                return Ok(false);
            };
            let cal_spw = &tp.calibration_spectral_windows[cal_spw_idx];
            let a1 = chunk.prepare_antenna(
                ti,
                row.antenna1,
                row,
                data_spw,
                cal_spw,
                tp,
                lt,
                meta,
                cache,
            )?;
            let a2 = chunk.prepare_antenna(
                ti,
                row.antenna2,
                row,
                data_spw,
                cal_spw,
                tp,
                lt,
                meta,
                cache,
            )?;
            let (Some(a1), Some(a2)) = (a1, a2) else {
                if chunk.antenna_missing(ti, row.antenna1)
                    || chunk.antenna_missing(ti, row.antenna2)
                {
                    if propagate_flags {
                        scratch.packed_steps.push(PackedStep::MissingAntenna);
                    }
                    continue;
                }
                return Ok(false);
            };
            let interp = if meta.resample_frequency {
                ApplyInterpolationMode::Nearest
            } else {
                tp.interp
            };
            if let Some(matrix) = meta.pol_matrix {
                if !complex_slice_eligible(&a1.0, &a2.0, true) {
                    return Ok(false);
                }
                scratch.packed_steps.push(PackedStep::JonesMatrix {
                    table_index: ti,
                    matrix,
                    ant1: a1.0,
                    ant2: a2.0,
                    interp,
                });
            } else if meta.position_angle {
                if !complex_slice_eligible(&a1.0, &a2.0, false) {
                    return Ok(false);
                }
                scratch.packed_steps.push(PackedStep::PositionAngle {
                    table_index: ti,
                    ant1: a1.0,
                    ant2: a2.0,
                    interp,
                });
            } else {
                scratch.packed_steps.push(PackedStep::Ionosphere {
                    table_index: ti,
                    ant1: a1.0,
                    ant2: a2.0,
                });
            }
            continue;
        }
        match chunk
            .resolve_fast_pair::<FORWARD>(ti, row, corr_types, data_spw, tp, lt, meta, cache)?
        {
            FastStepOutcome::Pair(pair, wf) => {
                let idx = scratch.fast_gain_pairs.len();
                scratch.fast_gain_pairs.push(pair);
                if let Some(PackedStep::GainPairs(range)) = scratch.packed_steps.last_mut() {
                    range.end = idx + 1;
                } else {
                    scratch
                        .packed_steps
                        .push(PackedStep::GainPairs(idx..idx + 1));
                }
                if let Some(f) = wf {
                    scratch.weight_factor_passes.push(f);
                }
            }
            FastStepOutcome::MissingAntenna => {
                // Match `row_apply.rs`: only flush/split pending pairs when propagating flags.
                if propagate_flags {
                    scratch.packed_steps.push(PackedStep::MissingAntenna);
                }
            }
            FastStepOutcome::Fallback => return Ok(false),
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_packed_steps<const FORWARD: bool>(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    cache: &mut RowGeometryCache,
    scratch: &mut RowScratch,
    chunk: &ChunkContext,
) -> Result<usize, ApplyExecutionError> {
    let n_corr = corr_types.len();
    let n_chan = data_slice.len() / n_corr.max(1);
    let data_spw = &plan.measurement_set_spectral_windows[chunk.data_spw_idx.expect("spw")];
    let data_channels = DataChannelGrid::all(&data_spw.channel_frequencies_hz);
    let mut newly_flagged = 0usize;
    for step in &scratch.packed_steps {
        match step {
            PackedStep::GainPairs(range) => {
                apply_complex_gain_pairs_fast_fortran::<FORWARD>(
                    &scratch.fast_gain_pairs[range.clone()],
                    row.data_desc_id,
                    corr_types,
                    data_channels,
                    n_corr,
                    n_chan,
                    data_slice,
                    flag_slice.as_deref_mut(),
                    &mut newly_flagged,
                )?;
            }
            PackedStep::MissingAntenna => {
                if let Some(flags) = flag_slice.as_deref_mut() {
                    for flag in flags.iter_mut() {
                        if !*flag {
                            *flag = true;
                            newly_flagged += 1;
                        }
                    }
                }
            }
            PackedStep::ParallacticAngle => {
                parallactic::apply_parallactic_step_slice(
                    row,
                    chain.parang.as_ref().expect("planned parallactic angle"),
                    corr_types,
                    data_slice,
                    flag_slice.as_deref_mut(),
                    &mut newly_flagged,
                    FORWARD,
                    Some(cache),
                )?;
            }
            PackedStep::JonesMatrix {
                table_index,
                matrix,
                ant1,
                ant2,
                interp,
            } => {
                let lt = &chain.tables[*table_index];
                let tp = &plan.calibration_tables[*table_index];
                let (_, cal_spw_idx, _, _) = chunk.tables[*table_index].header.expect("header");
                let cal_spw = &tp.calibration_spectral_windows[cal_spw_idx];
                let handled = matrix.apply_slice(
                    row.data_desc_id,
                    [ant1.as_ref(), ant2.as_ref()],
                    data_channels,
                    &cal_spw.channel_frequencies_hz,
                    *interp,
                    &lt.path,
                    corr_types,
                    data_slice,
                    flag_slice.as_deref_mut(),
                    &mut newly_flagged,
                    FORWARD,
                )?;
                debug_assert!(handled, "validated JonesMatrix slice eligibility");
            }
            PackedStep::PositionAngle {
                table_index,
                ant1,
                ant2,
                interp,
            } => {
                let lt = &chain.tables[*table_index];
                let tp = &plan.calibration_tables[*table_index];
                let (cal_spw_id, cal_spw_idx, _, _) =
                    chunk.tables[*table_index].header.expect("header");
                let cal_spw = &tp.calibration_spectral_windows[cal_spw_idx];
                let handled = polarization::apply_position_angle_slice(
                    row.data_desc_id,
                    row.data_spw_id,
                    cal_spw_id,
                    [ant1.as_ref(), ant2.as_ref()],
                    Some([ant1, ant2]),
                    data_channels,
                    &cal_spw.channel_frequencies_hz,
                    *interp,
                    &lt.path,
                    corr_types,
                    data_slice,
                    flag_slice.as_deref_mut(),
                    &mut newly_flagged,
                    FORWARD,
                    Some(cache),
                )?;
                debug_assert!(handled, "validated PositionAngle slice eligibility");
            }
            PackedStep::Ionosphere {
                table_index,
                ant1,
                ant2,
            } => {
                let lt = &chain.tables[*table_index];
                let tp = &plan.calibration_tables[*table_index];
                let (_, cal_spw_idx, _, _) = chunk.tables[*table_index].header.expect("header");
                let cal_spw = &tp.calibration_spectral_windows[cal_spw_idx];
                let sampling = CalibrationSamplingContext {
                    data_channels,
                    cal_frequencies_hz: &cal_spw.channel_frequencies_hz,
                    cal_ref_frequency_hz: chunk.tables[*table_index].cal_ref_freq_hz,
                    interp: tp.interp,
                    path: &lt.path,
                    engine: lt.engine.as_deref(),
                    antpos_tropo: lt.antpos_tropo.as_ref(),
                };
                lt.ionosphere.as_ref().expect("ionosphere").apply_slice(
                    row,
                    [ant1.as_ref(), ant2.as_ref()],
                    &sampling,
                    corr_types,
                    data_slice,
                    flag_slice.as_deref_mut(),
                    &mut newly_flagged,
                    FORWARD,
                    Some(cache),
                )?;
            }
        }
    }
    Ok(newly_flagged)
}

pub(in crate::execute) type PackedPriorOutcome = (usize, Option<[f32; FAST_GAIN_RECEPTOR_LIMIT]>);

#[allow(clippy::too_many_arguments)]
pub(in crate::execute) fn apply_packed_row_for_prior<const FORWARD: bool>(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    data_slice: &mut [Complex32],
    flag_slice: Option<&mut [bool]>,
    calwt: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    step_meta: &[TableStepMeta],
    cache: &mut RowGeometryCache,
    scratch: &mut RowScratch,
    chunk: &mut ChunkContext,
) -> Result<Option<PackedPriorOutcome>, ApplyExecutionError> {
    chunk.prepare_row(row, plan, chain, step_meta);
    if !prepare_packed_steps::<FORWARD>(
        row,
        corr_types,
        flag_slice.is_some(),
        plan,
        chain,
        step_meta,
        cache,
        scratch,
        chunk,
    )? {
        return Ok(None);
    }
    let newly_flagged = execute_packed_steps::<FORWARD>(
        row, corr_types, data_slice, flag_slice, plan, chain, cache, scratch, chunk,
    )?;
    let factors = calwt.then(|| {
        let mut out = [1.0_f32; FAST_GAIN_RECEPTOR_LIMIT];
        for pass in &scratch.weight_factor_passes {
            for (dst, &f) in out.iter_mut().zip(pass.iter()) {
                *dst *= f;
            }
        }
        out
    });
    Ok(Some((newly_flagged, factors)))
}
