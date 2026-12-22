// SPDX-License-Identifier: LGPL-3.0-or-later
//! Polarization calibration on visibility coherencies.

use super::*;

pub(super) fn is_cross_hand_phase(subtype: &str) -> bool {
    matches!(
        subtype,
        "X Jones" | "Xf Jones" | "Xparang Jones" | "Xfparang Jones"
    )
}

pub(super) fn apply_x_mueller(
    grid: Option<&CalibrationGrid>,
    path: &Path,
    forward: bool,
    output: &mut ApplyBuffer<'_>,
) -> Result<(), ApplyExecutionError> {
    let Some(grid) = grid else {
        return Ok(());
    };
    let CalibrationGrid::Complex(grid) = grid else {
        return Err(ApplyExecutionError::UnsupportedCalibrationTable {
            path: path.display().to_string(),
            reason: "X Mueller requires CPARAM".into(),
        });
    };
    // The legacy factory marks every computed matrix element usable.
    let value = if forward {
        grid.value_at(0, 0)
    } else {
        correcting_gain(grid.value_at(0, 0), false).0
    };
    for (index, &code) in output.correlation_types.iter().enumerate() {
        let gain = match code {
            6 | 10 => value,
            7 | 11 => value.conj(),
            _ => continue,
        };
        let mut cross_hand = output.corrected.index_axis_mut(ndarray::Axis(0), index);
        if forward {
            cross_hand.mapv_inplace(|sample| sample * gain);
        } else {
            cross_hand.mapv_inplace(|sample| sample / gain);
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum JonesMatrix {
    LinearizedLeakage,
    FullLeakage,
    General,
}

impl JonesMatrix {
    pub(super) fn from_subtype(subtype: &str) -> Option<Self> {
        match subtype {
            "D Jones" | "Df Jones" => Some(Self::LinearizedLeakage),
            "Dgen Jones" | "Dfgen Jones" | "DLLS Jones" | "DfLLS Jones" => Some(Self::FullLeakage),
            "J Jones" | "Jf Jones" => Some(Self::General),
            _ => None,
        }
    }

    pub(super) fn is_channelized(subtype: &str) -> bool {
        matches!(
            subtype,
            "Df Jones" | "Dfgen Jones" | "DfLLS Jones" | "Jf Jones"
        )
    }

    pub(super) fn parameter_shape(self) -> (usize, &'static str) {
        match self {
            Self::LinearizedLeakage | Self::FullLeakage => (2, "leakage"),
            Self::General => (4, "full Jones"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_slice(
        self,
        data_desc_id: i32,
        grids: [&CalibrationGrid; 2],
        data_channels: DataChannelGrid<'_>,
        interp: ApplyInterpolationMode,
        correlation_types: &[i32],
        data_slice: &mut [Complex32],
        mut flag_slice: Option<&mut [bool]>,
        newly_flagged_samples: &mut usize,
        forward: bool,
    ) -> Result<bool, ApplyExecutionError> {
        let (CalibrationGrid::Complex(g0), CalibrationGrid::Complex(g1)) = (grids[0], grids[1])
        else {
            return Ok(false);
        };
        let scalar = g0.channel_count <= 1 && g1.channel_count <= 1;
        if interp != ApplyInterpolationMode::Nearest && !scalar {
            return Ok(false);
        }
        let (Some((vals0, flags0)), Some((vals1, flags1))) =
            (g0.as_fortran_slices(), g1.as_fortran_slices())
        else {
            return Ok(false);
        };
        let indices = coherency_order(data_desc_id, correlation_types)?;
        let ncorr = correlation_types.len();
        let nchan = data_slice.len() / ncorr.max(1);
        let sample_grid = |vals: &[Complex32],
                           flags: &[bool],
                           rc: usize,
                           ch_count: usize,
                           rec: usize,
                           ch: usize| {
            let r = rec.min(rc.saturating_sub(1));
            let c = if ch_count <= 1 {
                0
            } else {
                data_channels.original_index(ch).min(ch_count - 1)
            };
            let off = r + c * rc;
            GainSample {
                value: vals[off],
                flagged: flags[off],
            }
        };
        let s0 = |rec, ch| sample_grid(vals0, flags0, g0.receptor_count, g0.channel_count, rec, ch);
        let s1 = |rec, ch| sample_grid(vals1, flags1, g1.receptor_count, g1.channel_count, rec, ch);
        let unity = GainSample {
            value: Complex32::ONE,
            flagged: false,
        };
        for channel in 0..nchan {
            let base = channel * ncorr;
            let values = indices.map(|index| data_slice[base + index]);
            let flags =
                indices.map(|index| flag_slice.as_deref().is_some_and(|fs| fs[base + index]));
            let (values, flags) = match self {
                Self::LinearizedLeakage => linearized(
                    values,
                    flags,
                    [s0(0, channel), s0(1, channel)],
                    [s1(0, channel), s1(1, channel)],
                    forward,
                ),
                Self::FullLeakage => full(
                    values,
                    flags,
                    [unity, s0(0, channel), s0(1, channel), unity],
                    [unity, s1(0, channel), s1(1, channel), unity],
                    forward,
                ),
                Self::General => full(
                    values,
                    flags,
                    [
                        s0(0, channel),
                        s0(1, channel),
                        s0(2, channel),
                        s0(3, channel),
                    ],
                    [
                        s1(0, channel),
                        s1(1, channel),
                        s1(2, channel),
                        s1(3, channel),
                    ],
                    forward,
                ),
            };
            for (slot, index) in indices.into_iter().enumerate() {
                data_slice[base + index] = values[slot];
                if let Some(fs) = flag_slice.as_deref_mut()
                    && flags[slot]
                    && !fs[base + index]
                {
                    fs[base + index] = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
        Ok(true)
    }

    pub(super) fn apply(
        self,
        row: &ApplyRowPlan,
        grids: [&CalibrationGrid; 2],
        sampling: &CalibrationSamplingContext<'_>,
        output: &mut ApplyBuffer<'_>,
        forward: bool,
    ) -> Result<(), ApplyExecutionError> {
        let propagate = output.propagate_flags;
        if output.corrected.ndim() == 2
            && output.corrected.strides()[0] == 1
            && output.corrected.as_slice_memory_order().is_some()
            && (!propagate
                || (output.flags.ndim() == 2
                    && output.flags.strides()[0] == 1
                    && output.flags.as_slice_memory_order().is_some()))
        {
            let data_slice = output
                .corrected
                .as_slice_memory_order_mut()
                .expect("checked fortran DATA");
            let flag_slice = propagate
                .then(|| output.flags.as_slice_memory_order_mut())
                .flatten();
            if self.apply_slice(
                row.data_desc_id,
                grids,
                sampling.data_channels,
                sampling.interp,
                output.correlation_types,
                data_slice,
                flag_slice,
                output.newly_flagged_samples,
                forward,
            )? {
                return Ok(());
            }
        }
        let indices = coherency_order(row.data_desc_id, output.correlation_types)?;
        let nchan = output.corrected.shape()[1];
        for channel in 0..nchan {
            let sample = |side: usize, receptor| {
                grids[side].sample(
                    receptor,
                    channel,
                    row.field_id,
                    [row.antenna1, row.antenna2][side],
                    row.time_seconds,
                    sampling,
                )
            };
            let values = indices.map(|index| output.corrected[[index, channel]]);
            let propagate = output.propagate_flags;
            let flags = indices.map(|index| propagate && output.flags[[index, channel]]);
            let (values, flags) = match self {
                Self::LinearizedLeakage => linearized(
                    values,
                    flags,
                    [sample(0, 0)?, sample(0, 1)?],
                    [sample(1, 0)?, sample(1, 1)?],
                    forward,
                ),
                Self::FullLeakage => {
                    let unity = GainSample {
                        value: Complex32::ONE,
                        flagged: false,
                    };
                    full(
                        values,
                        flags,
                        [unity, sample(0, 0)?, sample(0, 1)?, unity],
                        [unity, sample(1, 0)?, sample(1, 1)?, unity],
                        forward,
                    )
                }
                Self::General => full(
                    values,
                    flags,
                    [sample(0, 0)?, sample(0, 1)?, sample(0, 2)?, sample(0, 3)?],
                    [sample(1, 0)?, sample(1, 1)?, sample(1, 2)?, sample(1, 3)?],
                    forward,
                ),
            };
            for (slot, index) in indices.into_iter().enumerate() {
                output.corrected[[index, channel]] = values[slot];
                if propagate && flags[slot] && !output.flags[[index, channel]] {
                    output.flags[[index, channel]] = true;
                    *output.newly_flagged_samples += 1;
                }
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_position_angle_slice(
    data_desc_id: i32,
    grids: [&CalibrationGrid; 2],
    data_channels: DataChannelGrid<'_>,
    interp: ApplyInterpolationMode,
    correlations: &[i32],
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
    forward: bool,
) -> Result<bool, ApplyExecutionError> {
    let (CalibrationGrid::Complex(g0), CalibrationGrid::Complex(g1)) = (grids[0], grids[1]) else {
        return Ok(false);
    };
    let scalar = g0.channel_count <= 1 && g1.channel_count <= 1;
    if interp != ApplyInterpolationMode::Nearest && !scalar {
        return Ok(false);
    }
    let circular = correlations.iter().all(|code| matches!(code, 5..=8));
    let linear_order = (!circular)
        .then(|| coherency_order(data_desc_id, correlations))
        .transpose()?;
    let direction = if forward { 1.0 } else { -1.0 };
    let ncorr = correlations.len();
    let nchan = data_slice.len() / ncorr.max(1);
    let sample_at = |grid: &GainGrid, slice: Option<(&[Complex32], &[bool])>, ch: usize| {
        let c = if grid.channel_count <= 1 {
            0
        } else {
            data_channels.original_index(ch).min(grid.channel_count - 1)
        };
        if let Some((vals, flags)) = slice {
            let off = c * grid.receptor_count;
            GainSample {
                value: vals[off],
                flagged: flags[off],
            }
        } else {
            GainSample {
                value: grid.value_at(0, c),
                flagged: grid.flag_at(0, c),
            }
        }
    };
    let s0 = g0.as_fortran_slices();
    let s1 = g1.as_fortran_slices();
    let mut stack_receptors = [(0usize, 0usize); FAST_GAIN_RECEPTOR_LIMIT];
    let heap_receptors;
    let circular_receptors: &[(usize, usize)] = if linear_order.is_none() {
        if ncorr <= FAST_GAIN_RECEPTOR_LIMIT {
            for (dst, &code) in stack_receptors[..ncorr].iter_mut().zip(correlations) {
                *dst = if ncorr == 1 {
                    (0, 0)
                } else {
                    correlation_receptors(code).expect("circular correlation")
                };
            }
            &stack_receptors[..ncorr]
        } else {
            heap_receptors = correlations
                .iter()
                .map(|&code| {
                    if ncorr == 1 {
                        (0, 0)
                    } else {
                        correlation_receptors(code).expect("circular correlation")
                    }
                })
                .collect::<Vec<_>>();
            &heap_receptors
        }
    } else {
        &[]
    };
    for channel in 0..nchan {
        let base = channel * ncorr;
        let left = sample_at(g0, s0, channel);
        let right = sample_at(g1, s1, channel);
        let angles = [left, right].map(|sample| {
            if sample.flagged {
                0.0
            } else {
                direction * sample.value.re
            }
        });
        let invalid = left.flagged || right.flagged;
        if let Some(indices) = linear_order {
            let input_flagged = flag_slice
                .as_deref()
                .is_some_and(|fs| indices.into_iter().any(|index| fs[base + index]));
            let data = indices.map(|index| data_slice[base + index]);
            let rotated = parang::rotate_linear(data, angles.map(f32::sin_cos));
            for (index, value) in indices.into_iter().zip(rotated) {
                data_slice[base + index] = value;
                if (invalid || input_flagged)
                    && let Some(fs) = flag_slice.as_deref_mut()
                    && !fs[base + index]
                {
                    fs[base + index] = true;
                    *newly_flagged_samples += 1;
                }
            }
        } else {
            let diagonal = angles.map(|angle| {
                let phase = Complex32::from_polar(1.0, angle);
                [phase, phase.conj()]
            });
            for (index, &(first, second)) in circular_receptors.iter().enumerate() {
                data_slice[base + index] *= diagonal[0][first] * diagonal[1][second].conj();
                if invalid
                    && let Some(fs) = flag_slice.as_deref_mut()
                    && !fs[base + index]
                {
                    fs[base + index] = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
    }
    Ok(true)
}

pub(super) fn apply_position_angle(
    row: &ApplyRowPlan,
    grids: [&CalibrationGrid; 2],
    sampling: &CalibrationSamplingContext<'_>,
    output: &mut ApplyBuffer<'_>,
    forward: bool,
) -> Result<(), ApplyExecutionError> {
    let propagate = output.propagate_flags;
    if output.corrected.ndim() == 2
        && output.corrected.strides()[0] == 1
        && output.corrected.as_slice_memory_order().is_some()
        && (!propagate
            || (output.flags.ndim() == 2
                && output.flags.strides()[0] == 1
                && output.flags.as_slice_memory_order().is_some()))
    {
        let data_slice = output
            .corrected
            .as_slice_memory_order_mut()
            .expect("checked fortran DATA");
        let flag_slice = propagate
            .then(|| output.flags.as_slice_memory_order_mut())
            .flatten();
        if apply_position_angle_slice(
            row.data_desc_id,
            grids,
            sampling.data_channels,
            sampling.interp,
            output.correlation_types,
            data_slice,
            flag_slice,
            output.newly_flagged_samples,
            forward,
        )? {
            return Ok(());
        }
    }
    let correlations = output.correlation_types;
    let circular = correlations.iter().all(|code| matches!(code, 5..=8));
    let linear_order = (!circular)
        .then(|| coherency_order(row.data_desc_id, correlations))
        .transpose()?;
    let direction = if forward { 1.0 } else { -1.0 };
    for channel in 0..output.corrected.shape()[1] {
        let sample = |side: usize| {
            grids[side].sample(
                0,
                channel,
                row.field_id,
                [row.antenna1, row.antenna2][side],
                row.time_seconds,
                sampling,
            )
        };
        let [left, right] = [sample(0)?, sample(1)?];
        let angles = [left, right].map(|sample| {
            if sample.flagged {
                0.0
            } else {
                direction * sample.value.re
            }
        });
        let invalid = left.flagged || right.flagged;
        let input_flagged = propagate
            && linear_order.is_some_and(|indices| {
                indices
                    .into_iter()
                    .any(|index| output.flags[[index, channel]])
            });
        let mut flag = |index: usize| {
            if propagate && !output.flags[[index, channel]] {
                output.flags[[index, channel]] = true;
                *output.newly_flagged_samples += 1;
            }
        };
        if let Some(indices) = linear_order {
            let data = indices.map(|index| output.corrected[[index, channel]]);
            let rotated = parang::rotate_linear(data, angles.map(f32::sin_cos));
            for (index, value) in indices.into_iter().zip(rotated) {
                output.corrected[[index, channel]] = value;
                if invalid || input_flagged {
                    flag(index);
                }
            }
        } else {
            let diagonal = angles.map(|angle| {
                let phase = Complex32::from_polar(1.0, angle);
                [phase, phase.conj()]
            });
            for (index, &code) in correlations.iter().enumerate() {
                let (first, second) = if correlations.len() == 1 {
                    (0, 0)
                } else {
                    correlation_receptors(code).expect("circular correlation")
                };
                output.corrected[[index, channel]] *=
                    diagonal[0][first] * diagonal[1][second].conj();
                if invalid {
                    flag(index);
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn coherency_order(
    ddid: i32,
    correlations: &[i32],
) -> Result<[usize; 4], ApplyExecutionError> {
    for codes in [[5, 6, 7, 8], [9, 10, 11, 12]] {
        let indices = codes.map(|code| correlations.iter().position(|&value| value == code));
        if correlations.len() == 4
            && let [Some(a), Some(b), Some(c), Some(d)] = indices
        {
            return Ok([a, b, c, d]);
        }
    }
    Err(ApplyExecutionError::UnsupportedCorrelationLayout {
        data_desc_id: ddid,
        correlation_types: correlations
            .iter()
            .map(|&code| stokes_name(code).into())
            .collect(),
    })
}

fn linearized(
    [xx, mut xy, mut yx, yy]: [Complex32; 4],
    [fxx, fxy, fyx, fyy]: [bool; 4],
    left: [GainSample; 2],
    right: [GainSample; 2],
    forward: bool,
) -> ([Complex32; 4], [bool; 4]) {
    let terms = |pair: [GainSample; 2]| {
        if pair.iter().any(|sample| sample.flagged) {
            // JonesGenLin::setMatByOk substitutes unity for both elements.
            return [Complex32::new(1.0, 0.0); 2];
        }
        pair.map(|sample| if forward { sample.value } else { -sample.value })
    };
    let [lx, ly] = terms(left);
    let [rx, ry] = terms(right);
    xy += lx * yy;
    yx += ly * xx;
    xy += ry.conj() * xx;
    yx += rx.conj() * yy;
    let fxy = fxy || fxx || fyy || left[0].flagged || right[1].flagged;
    let fyx = fyx || fxx || fyy || left[1].flagged || right[0].flagged;
    ([xx, xy, yx, yy], [fxx, fxy, fyx, fyy])
}

fn full(
    data: [Complex32; 4],
    flags: [bool; 4],
    left: [GainSample; 4],
    right: [GainSample; 4],
    forward: bool,
) -> ([Complex32; 4], [bool; 4]) {
    let (left, left_flag) = full_matrix(left, forward);
    let (right, right_flag) = full_matrix(right, forward);
    let [a, b, c, d] = product(left, data);
    let [e, f, g, h] = right.map(|value| value.conj());
    let data = product([a, b, c, d], [e, g, f, h]);
    (
        data,
        [left_flag || right_flag || flags.into_iter().any(|flag| flag); 4],
    )
}

fn full_matrix(terms: [GainSample; 4], forward: bool) -> ([Complex32; 4], bool) {
    let values = terms.map(|sample| sample.value);
    let [a, b, c, d] = values;
    let det = a * d - b * c;
    let invertible = det.norm() > 0.0;
    if terms.into_iter().any(|sample| sample.flagged) || (!forward && !invertible) {
        (
            [
                Complex32::ONE,
                Complex32::ZERO,
                Complex32::ZERO,
                Complex32::ONE,
            ],
            true,
        )
    } else if forward {
        (values, false)
    } else {
        ([d / det, -b / det, -c / det, a / det], false)
    }
}

fn product([a, b, c, d]: [Complex32; 4], [e, f, g, h]: [Complex32; 4]) -> [Complex32; 4] {
    [a * e + b * g, a * f + b * h, c * e + d * g, c * f + d * h]
}
