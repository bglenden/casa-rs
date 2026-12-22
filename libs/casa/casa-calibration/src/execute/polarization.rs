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
        cal_frequencies_hz: &[f64],
        interp: ApplyInterpolationMode,
        path: &Path,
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
        let (Some((vals0, flags0)), Some((vals1, flags1))) =
            (g0.as_fortran_slices(), g1.as_fortran_slices())
        else {
            return Ok(false);
        };
        let indices = coherency_order(data_desc_id, correlation_types)?;
        let ncorr = correlation_types.len();
        let nchan = data_slice.len() / ncorr.max(1);
        let linear_freq = interp == ApplyInterpolationMode::NearestLinear;
        let brackets0 = (linear_freq && g0.channel_count > 1)
            .then(|| {
                build_linear_freq_brackets(
                    nchan,
                    data_channels.frequencies_hz,
                    cal_frequencies_hz,
                    g0.channel_count,
                    interp,
                    path,
                )
            })
            .transpose()?;
        let brackets1 = if linear_freq && g1.channel_count > 1 {
            if brackets0.is_some() && g1.channel_count == g0.channel_count {
                None
            } else {
                Some(build_linear_freq_brackets(
                    nchan,
                    data_channels.frequencies_hz,
                    cal_frequencies_hz,
                    g1.channel_count,
                    interp,
                    path,
                )?)
            }
        } else {
            None
        };
        let b0_ref = brackets0.as_deref();
        let b1_ref = if linear_freq && g1.channel_count > 1 {
            brackets1.as_deref().or(b0_ref)
        } else {
            None
        };
        let sample_grid = |vals: &[Complex32],
                           flags: &[bool],
                           rc: usize,
                           ch_count: usize,
                           brackets: Option<&[(usize, usize, f32)]>,
                           rec: usize,
                           ch: usize| {
            let r = rec.min(rc.saturating_sub(1));
            if ch_count <= 1 {
                return GainSample {
                    value: vals[r],
                    flagged: flags[r],
                };
            }
            if let Some(brackets) = brackets {
                let (lo, hi, frac) = brackets[ch];
                return sample_linear_slice(vals, flags, rc, r, lo, hi, frac);
            }
            let c = data_channels.original_index(ch).min(ch_count - 1);
            let off = r + c * rc;
            GainSample {
                value: vals[off],
                flagged: flags[off],
            }
        };
        let s0 = |rec, ch| {
            sample_grid(
                vals0,
                flags0,
                g0.receptor_count,
                g0.channel_count,
                b0_ref,
                rec,
                ch,
            )
        };
        let s1 = |rec, ch| {
            sample_grid(
                vals1,
                flags1,
                g1.receptor_count,
                g1.channel_count,
                b1_ref,
                rec,
                ch,
            )
        };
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
                sampling.cal_frequencies_hz,
                sampling.interp,
                sampling.path,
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

#[inline]
fn sample_linear_slice(
    vals: &[Complex32],
    flags: &[bool],
    rc: usize,
    r: usize,
    lo: usize,
    hi: usize,
    frac: f32,
) -> GainSample {
    let off_lo = r + lo * rc;
    if lo == hi {
        return GainSample {
            value: vals[off_lo],
            flagged: flags[off_lo],
        };
    }
    let off_hi = r + hi * rc;
    let low = vals[off_lo];
    let high = vals[off_hi];
    GainSample {
        value: low + (high - low) * frac,
        flagged: flags[off_lo] || flags[off_hi],
    }
}

fn build_linear_freq_brackets(
    nchan: usize,
    data_freqs: &[f64],
    cal_freqs: &[f64],
    cal_channel_count: usize,
    interp: ApplyInterpolationMode,
    path: &Path,
) -> Result<Vec<(usize, usize, f32)>, ApplyExecutionError> {
    if cal_freqs.len() != cal_channel_count {
        return Err(ApplyExecutionError::UnsupportedInterpolation {
            path: path.display().to_string(),
            interp,
            reason: "calibration frequency grid does not match CPARAM channel axis".to_string(),
        });
    }
    if nchan > data_freqs.len() {
        return Err(ApplyExecutionError::UnsupportedInterpolation {
            path: path.display().to_string(),
            interp,
            reason: "data channel index is outside the MeasurementSet SPW grid".to_string(),
        });
    }
    let last = cal_channel_count - 1;
    let ascending = cal_freqs.windows(2).all(|w| w[0] <= w[1]);
    let mut brackets = Vec::with_capacity(nchan);
    for &target_freq in data_freqs.iter().take(nchan) {
        if target_freq <= cal_freqs[0] {
            brackets.push((0, 0, 0.0));
        } else if target_freq >= cal_freqs[last] {
            brackets.push((last, last, 0.0));
        } else if ascending {
            let upper = cal_freqs[1..].partition_point(|&f| f < target_freq) + 1;
            let lower = upper - 1;
            let frac =
                ((target_freq - cal_freqs[lower]) / (cal_freqs[upper] - cal_freqs[lower])) as f32;
            brackets.push((lower, upper, frac));
        } else {
            let mut found = (last, last, 0.0);
            for upper in 1..cal_channel_count {
                if target_freq <= cal_freqs[upper] {
                    let lower = upper - 1;
                    let frac = ((target_freq - cal_freqs[lower])
                        / (cal_freqs[upper] - cal_freqs[lower]))
                        as f32;
                    found = (lower, upper, frac);
                    break;
                }
            }
            brackets.push(found);
        }
    }
    Ok(brackets)
}

fn build_position_angle_antenna_spectrum(
    grid: &GainGrid,
    nchan: usize,
    data_channels: DataChannelGrid<'_>,
    cal_frequencies_hz: &[f64],
    interp: ApplyInterpolationMode,
    path: &Path,
    direction: f32,
) -> Result<PositionAngleAntennaSpectrum, ApplyExecutionError> {
    let slice = grid.as_fortran_slices();
    let linear_freq = interp == ApplyInterpolationMode::NearestLinear && grid.channel_count > 1;
    let brackets = linear_freq
        .then(|| {
            build_linear_freq_brackets(
                nchan,
                data_channels.frequencies_hz,
                cal_frequencies_hz,
                grid.channel_count,
                interp,
                path,
            )
        })
        .transpose()?;
    let mut sc = Vec::with_capacity(nchan);
    let mut flagged = Vec::with_capacity(nchan);
    let mut all_valid = true;
    for ch in 0..nchan {
        let sample = if grid.channel_count <= 1 {
            if let Some((vals, flags)) = slice {
                GainSample {
                    value: vals[0],
                    flagged: flags[0],
                }
            } else {
                GainSample {
                    value: grid.value_at(0, 0),
                    flagged: grid.flag_at(0, 0),
                }
            }
        } else if let Some(ref br) = brackets {
            let (lo, hi, frac) = br[ch];
            if let Some((vals, flags)) = slice {
                sample_linear_slice(vals, flags, grid.receptor_count, 0, lo, hi, frac)
            } else if lo == hi {
                GainSample {
                    value: grid.value_at(0, lo),
                    flagged: grid.flag_at(0, lo),
                }
            } else {
                let low = grid.value_at(0, lo);
                let high = grid.value_at(0, hi);
                GainSample {
                    value: low + (high - low) * frac,
                    flagged: grid.flag_at(0, lo) || grid.flag_at(0, hi),
                }
            }
        } else {
            let c = data_channels.original_index(ch).min(grid.channel_count - 1);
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
        if sample.flagged {
            all_valid = false;
            sc.push((0.0_f32, 1.0_f32));
            flagged.push(true);
        } else {
            sc.push((direction * sample.value.re).sin_cos());
            flagged.push(false);
        }
    }
    Ok(PositionAngleAntennaSpectrum {
        sc,
        flagged,
        all_valid,
    })
}

#[allow(clippy::too_many_arguments)]
fn apply_position_angle_with_spectra(
    sc0: &[(f32, f32)],
    sc1: &[(f32, f32)],
    flags0: &[bool],
    flags1: &[bool],
    all_valid: bool,
    linear_order: Option<[usize; 4]>,
    circular_receptors: &[(usize, usize)],
    ncorr: usize,
    nchan: usize,
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    if let Some(indices) = linear_order {
        for channel in 0..nchan {
            let base = channel * ncorr;
            let invalid = !all_valid && (flags0[channel] || flags1[channel]);
            let input_flagged = flag_slice
                .as_deref()
                .is_some_and(|fs| indices.into_iter().any(|index| fs[base + index]));
            let data = indices.map(|index| data_slice[base + index]);
            let rotated = parang::rotate_linear(data, [sc0[channel], sc1[channel]]);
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
        }
        return;
    }
    if ncorr == 4 && circular_receptors == [(0, 0), (0, 1), (1, 0), (1, 1)] {
        for (channel, chunk) in data_slice.as_chunks_mut::<4>().0[..nchan]
            .iter_mut()
            .enumerate()
        {
            let (s0, c0) = sc0[channel];
            let (s1, c1) = sc1[channel];
            let p0 = Complex32::new(c0, s0);
            let p1 = Complex32::new(c1, s1);
            let diff = p0 * p1.conj();
            let sum = p0 * p1;
            chunk[0] *= diff;
            chunk[1] *= sum;
            chunk[2] *= sum.conj();
            chunk[3] *= diff.conj();
        }
        if !all_valid && let Some(fs) = flag_slice.as_deref_mut() {
            for (channel, flag_chunk) in fs.as_chunks_mut::<4>().0[..nchan].iter_mut().enumerate() {
                if flags0[channel] || flags1[channel] {
                    for flag in flag_chunk.iter_mut() {
                        if !*flag {
                            *flag = true;
                            *newly_flagged_samples += 1;
                        }
                    }
                }
            }
        }
        return;
    }
    for channel in 0..nchan {
        let base = channel * ncorr;
        let (s0, c0) = sc0[channel];
        let (s1, c1) = sc1[channel];
        let p0 = Complex32::new(c0, s0);
        let p1 = Complex32::new(c1, s1);
        let diagonal = [[p0, p0.conj()], [p1, p1.conj()]];
        let invalid = !all_valid && (flags0[channel] || flags1[channel]);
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

#[allow(clippy::too_many_arguments)]
fn apply_position_angle_scalar(
    g0: &GainGrid,
    g1: &GainGrid,
    direction: f32,
    linear_order: Option<[usize; 4]>,
    circular_receptors: &[(usize, usize)],
    ncorr: usize,
    nchan: usize,
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    let sample0 = |grid: &GainGrid| {
        if let Some((vals, flags)) = grid.as_fortran_slices() {
            GainSample {
                value: vals[0],
                flagged: flags[0],
            }
        } else {
            GainSample {
                value: grid.value_at(0, 0),
                flagged: grid.flag_at(0, 0),
            }
        }
    };
    let left = sample0(g0);
    let right = sample0(g1);
    let invalid = left.flagged || right.flagged;
    let sc = [left, right].map(|sample| {
        if sample.flagged {
            (0.0_f32, 1.0_f32)
        } else {
            (direction * sample.value.re).sin_cos()
        }
    });
    if let Some(indices) = linear_order {
        for channel in 0..nchan {
            let base = channel * ncorr;
            let input_flagged = flag_slice
                .as_deref()
                .is_some_and(|fs| indices.into_iter().any(|index| fs[base + index]));
            let data = indices.map(|index| data_slice[base + index]);
            let rotated = parang::rotate_linear(data, sc);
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
        }
        return;
    }
    let p0 = Complex32::new(sc[0].1, sc[0].0);
    let p1 = Complex32::new(sc[1].1, sc[1].0);
    let diagonal = [[p0, p0.conj()], [p1, p1.conj()]];
    let mut stack_factors = [Complex32::ONE; FAST_GAIN_RECEPTOR_LIMIT];
    let heap_factors;
    let factors: &[Complex32] = if ncorr <= FAST_GAIN_RECEPTOR_LIMIT {
        for (dst, &(first, second)) in stack_factors[..ncorr].iter_mut().zip(circular_receptors) {
            *dst = diagonal[0][first] * diagonal[1][second].conj();
        }
        &stack_factors[..ncorr]
    } else {
        heap_factors = circular_receptors
            .iter()
            .map(|&(first, second)| diagonal[0][first] * diagonal[1][second].conj())
            .collect::<Vec<_>>();
        &heap_factors
    };
    for chunk in data_slice.chunks_exact_mut(ncorr).take(nchan) {
        for (val, &factor) in chunk.iter_mut().zip(factors) {
            *val *= factor;
        }
    }
    if invalid && let Some(fs) = flag_slice {
        for flag in &mut fs[..nchan * ncorr] {
            if !*flag {
                *flag = true;
                *newly_flagged_samples += 1;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_position_angle_slice(
    data_desc_id: i32,
    data_spw_id: i32,
    cal_spw_id: i32,
    grids: [&CalibrationGrid; 2],
    grid_arcs: Option<[&Arc<CalibrationGrid>; 2]>,
    data_channels: DataChannelGrid<'_>,
    cal_frequencies_hz: &[f64],
    interp: ApplyInterpolationMode,
    path: &Path,
    correlations: &[i32],
    data_slice: &mut [Complex32],
    flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
    forward: bool,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<bool, ApplyExecutionError> {
    let (CalibrationGrid::Complex(g0), CalibrationGrid::Complex(g1)) = (grids[0], grids[1]) else {
        return Ok(false);
    };
    let circular = correlations.iter().all(|code| matches!(code, 5..=8));
    let linear_order = (!circular)
        .then(|| coherency_order(data_desc_id, correlations))
        .transpose()?;
    let direction = if forward { 1.0_f32 } else { -1.0_f32 };
    let ncorr = correlations.len();
    let nchan = data_slice.len() / ncorr.max(1);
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
    if g0.channel_count <= 1 && g1.channel_count <= 1 {
        apply_position_angle_scalar(
            g0,
            g1,
            direction,
            linear_order,
            circular_receptors,
            ncorr,
            nchan,
            data_slice,
            flag_slice,
            newly_flagged_samples,
        );
        return Ok(true);
    }

    let linear_freq = interp == ApplyInterpolationMode::NearestLinear;
    if data_channels.is_all()
        && let (Some([arc0, arc1]), Some(cache)) = (grid_arcs, geometry_cache)
    {
        let freq_lo = data_channels
            .frequencies_hz
            .first()
            .copied()
            .unwrap_or(0.0)
            .to_bits();
        let freq_hi = data_channels
            .frequencies_hz
            .last()
            .copied()
            .unwrap_or(0.0)
            .to_bits();
        let mode_bits = u8::from(forward) | (u8::from(linear_freq) << 1);
        let key0 = (
            Arc::as_ptr(arc0) as usize,
            data_spw_id,
            cal_spw_id,
            nchan,
            mode_bits,
            freq_lo,
            freq_hi,
        );
        let spec0 = cache.position_angle_spectrum(key0, arc0, || {
            build_position_angle_antenna_spectrum(
                g0,
                nchan,
                data_channels,
                cal_frequencies_hz,
                interp,
                path,
                direction,
            )
        })?;
        let key1 = (
            Arc::as_ptr(arc1) as usize,
            data_spw_id,
            cal_spw_id,
            nchan,
            mode_bits,
            freq_lo,
            freq_hi,
        );
        let spec1 = cache.position_angle_spectrum(key1, arc1, || {
            build_position_angle_antenna_spectrum(
                g1,
                nchan,
                data_channels,
                cal_frequencies_hz,
                interp,
                path,
                direction,
            )
        })?;
        apply_position_angle_with_spectra(
            &spec0.sc,
            &spec1.sc,
            &spec0.flagged,
            &spec1.flagged,
            spec0.all_valid && spec1.all_valid,
            linear_order,
            circular_receptors,
            ncorr,
            nchan,
            data_slice,
            flag_slice,
            newly_flagged_samples,
        );
        return Ok(true);
    }

    let spec0 = build_position_angle_antenna_spectrum(
        g0,
        nchan,
        data_channels,
        cal_frequencies_hz,
        interp,
        path,
        direction,
    )?;
    let spec1 = build_position_angle_antenna_spectrum(
        g1,
        nchan,
        data_channels,
        cal_frequencies_hz,
        interp,
        path,
        direction,
    )?;
    apply_position_angle_with_spectra(
        &spec0.sc,
        &spec1.sc,
        &spec0.flagged,
        &spec1.flagged,
        spec0.all_valid && spec1.all_valid,
        linear_order,
        circular_receptors,
        ncorr,
        nchan,
        data_slice,
        flag_slice,
        newly_flagged_samples,
    );
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_position_angle(
    row: &ApplyRowPlan,
    cal_spw_id: i32,
    grids: [&CalibrationGrid; 2],
    grid_arcs: Option<[&Arc<CalibrationGrid>; 2]>,
    sampling: &CalibrationSamplingContext<'_>,
    output: &mut ApplyBuffer<'_>,
    forward: bool,
    geometry_cache: Option<&mut RowGeometryCache>,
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
            row.data_spw_id,
            cal_spw_id,
            grids,
            grid_arcs,
            sampling.data_channels,
            sampling.cal_frequencies_hz,
            sampling.interp,
            sampling.path,
            output.correlation_types,
            data_slice,
            flag_slice,
            output.newly_flagged_samples,
            forward,
            geometry_cache,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_row() -> ApplyRowPlan {
        ApplyRowPlan {
            row_index: 0,
            data_desc_id: 0,
            data_spw_id: 0,
            field_id: 0,
            observation_id: 0,
            calibration_observation_id: 0,
            scan_number: 1,
            polarization_id: 0,
            antenna1: 0,
            antenna2: 1,
            feed1: 0,
            feed2: 0,
            time_seconds: 100.0,
            interval_seconds: 1.0,
        }
    }

    fn test_data_pair(nchan: usize) -> (ArrayD<Complex32>, ArrayD<Complex32>) {
        let vals: Vec<Complex32> = (0..4 * nchan)
            .map(|i| Complex32::new(1.0 + i as f32 * 0.13, -0.5 + i as f32 * 0.07))
            .collect();
        let df = ArrayD::from_shape_vec(IxDyn(&[4, nchan]).f(), vals).unwrap();
        let mut dc = ArrayD::from_elem(IxDyn(&[4, nchan]), Complex32::default());
        dc.assign(&df);
        (df, dc)
    }

    fn test_flag_pair(nchan: usize) -> (ArrayD<bool>, ArrayD<bool>) {
        let mut ff = ArrayD::from_elem(IxDyn(&[4, nchan]).f(), false);
        ff[[1, 1.min(nchan - 1)]] = true;
        let mut fc = ArrayD::from_elem(IxDyn(&[4, nchan]), false);
        fc.assign(&ff);
        (ff, fc)
    }

    #[test]
    fn cached_position_angle_slice_matches_generic_across_scalar_channelized_and_linear_freq() {
        let data_freqs = [1.0e9, 1.05e9, 1.12e9, 1.21e9, 1.33e9, 1.48e9];
        let cal_freqs_chan = [1.0e9, 1.15e9, 1.30e9, 1.45e9];
        let row = test_row();
        let mut cache = RowGeometryCache::default();

        let make_pa_grid = |nch: usize, offset: f32, flag_ch: Option<usize>| {
            let vals: Vec<Complex32> = (0..nch)
                .map(|c| Complex32::new(offset + c as f32 * 0.27, 0.0))
                .collect();
            let mut flags = vec![false; nch];
            if let Some(ch) = flag_ch {
                flags[ch] = true;
            }
            Arc::new(CalibrationGrid::Complex(GainGrid {
                receptor_count: 1,
                channel_count: nch,
                values: ArrayD::from_shape_vec(IxDyn(&[1, nch]).f(), vals).unwrap(),
                flags: ArrayD::from_shape_vec(IxDyn(&[1, nch]).f(), flags).unwrap(),
            }))
        };

        type PaCase<'a> = (
            &'a [i32],
            Arc<CalibrationGrid>,
            Arc<CalibrationGrid>,
            &'a [f64],
            ApplyInterpolationMode,
            bool,
        );
        let cases: Vec<PaCase<'_>> = vec![
            (
                &[5, 6, 7, 8],
                make_pa_grid(1, 0.35, None),
                make_pa_grid(1, -0.42, None),
                &[1.0e9],
                ApplyInterpolationMode::Nearest,
                false,
            ),
            (
                &[9, 10, 11, 12],
                make_pa_grid(1, 0.35, Some(0)),
                make_pa_grid(1, -0.42, None),
                &[1.0e9],
                ApplyInterpolationMode::Nearest,
                true,
            ),
            (
                &[5, 6, 7, 8],
                make_pa_grid(6, 0.15, Some(3)),
                make_pa_grid(6, -0.22, None),
                &data_freqs,
                ApplyInterpolationMode::Nearest,
                false,
            ),
            (
                &[9, 10, 11, 12],
                make_pa_grid(6, 0.15, None),
                make_pa_grid(6, -0.22, Some(2)),
                &data_freqs,
                ApplyInterpolationMode::Nearest,
                true,
            ),
            (
                &[5, 6, 7, 8],
                make_pa_grid(4, 0.25, Some(1)),
                make_pa_grid(4, -0.31, None),
                &cal_freqs_chan,
                ApplyInterpolationMode::NearestLinear,
                false,
            ),
            (
                &[9, 10, 11, 12],
                make_pa_grid(4, 0.25, None),
                make_pa_grid(4, -0.31, Some(2)),
                &cal_freqs_chan,
                ApplyInterpolationMode::NearestLinear,
                false,
            ),
        ];

        for (corrs, g0, g1, cal_freqs, interp, forward) in cases {
            let sampling = CalibrationSamplingContext {
                data_channels: DataChannelGrid::all(&data_freqs),
                cal_frequencies_hz: cal_freqs,
                cal_ref_frequency_hz: cal_freqs[0],
                interp,
                path: Path::new("/tmp/xf.cal"),
                engine: None,
                antpos_tropo: None,
            };
            // Run twice to exercise both cache miss and cache hit paths.
            for _ in 0..2 {
                let (mut df, mut dc) = test_data_pair(data_freqs.len());
                let (mut ff, mut fc) = test_flag_pair(data_freqs.len());
                let (mut nf, mut nc) = (0, 0);
                apply_position_angle(
                    &row,
                    0,
                    [g0.as_ref(), g1.as_ref()],
                    Some([&g0, &g1]),
                    &sampling,
                    &mut ApplyBuffer {
                        data_desc_id: 0,
                        correlation_types: corrs,
                        data_channels: DataChannelGrid::all(&data_freqs),
                        corrected: &mut df,
                        flags: &mut ff,
                        propagate_flags: true,
                        newly_flagged_samples: &mut nf,
                    },
                    forward,
                    Some(&mut cache),
                )
                .unwrap();
                apply_position_angle(
                    &row,
                    0,
                    [g0.as_ref(), g1.as_ref()],
                    None,
                    &sampling,
                    &mut ApplyBuffer {
                        data_desc_id: 0,
                        correlation_types: corrs,
                        data_channels: DataChannelGrid::all(&data_freqs),
                        corrected: &mut dc,
                        flags: &mut fc,
                        propagate_flags: true,
                        newly_flagged_samples: &mut nc,
                    },
                    forward,
                    None,
                )
                .unwrap();
                for (a, b) in df.iter().zip(dc.iter()) {
                    assert!((*a - *b).norm() < 1e-6, "got {a:?} vs {b:?}");
                }
                assert_eq!(ff, fc);
                assert_eq!(nf, nc);
            }
        }
    }

    #[test]
    fn jones_matrix_flat_slice_matches_generic_under_linear_frequency_interpolation() {
        let data_freqs = [1.0e9, 1.07e9, 1.15e9, 1.24e9, 1.38e9, 1.50e9];
        let cal_freqs = [1.02e9, 1.18e9, 1.34e9, 1.46e9];
        let row = test_row();
        let sampling = CalibrationSamplingContext {
            data_channels: DataChannelGrid::all(&data_freqs),
            cal_frequencies_hz: &cal_freqs,
            cal_ref_frequency_hz: cal_freqs[0],
            interp: ApplyInterpolationMode::NearestLinear,
            path: Path::new("/tmp/df.cal"),
            engine: None,
            antpos_tropo: None,
        };
        let make_grid = |rc: usize, bias: f32| {
            let vals: Vec<Complex32> = (0..rc * cal_freqs.len())
                .map(|i| Complex32::new(bias + i as f32 * 0.03, -0.04 + i as f32 * 0.015))
                .collect();
            let mut flags = vec![false; rc * cal_freqs.len()];
            flags[rc + 1] = true;
            CalibrationGrid::Complex(GainGrid {
                receptor_count: rc,
                channel_count: cal_freqs.len(),
                values: ArrayD::from_shape_vec(IxDyn(&[rc, cal_freqs.len()]).f(), vals).unwrap(),
                flags: ArrayD::from_shape_vec(IxDyn(&[rc, cal_freqs.len()]).f(), flags).unwrap(),
            })
        };
        for (mat, rc) in [
            (JonesMatrix::LinearizedLeakage, 2),
            (JonesMatrix::FullLeakage, 2),
            (JonesMatrix::General, 4),
        ] {
            let (g0, g1) = (make_grid(rc, 0.8), make_grid(rc, 0.65));
            for forward in [false, true] {
                let (mut df, mut dc) = test_data_pair(data_freqs.len());
                let (mut ff, mut fc) = test_flag_pair(data_freqs.len());
                let (mut nf, mut nc) = (0, 0);
                for (d, f, n) in [(&mut df, &mut ff, &mut nf), (&mut dc, &mut fc, &mut nc)] {
                    mat.apply(
                        &row,
                        [&g0, &g1],
                        &sampling,
                        &mut ApplyBuffer {
                            data_desc_id: 0,
                            correlation_types: &[9, 10, 11, 12],
                            data_channels: DataChannelGrid::all(&data_freqs),
                            corrected: d,
                            flags: f,
                            propagate_flags: true,
                            newly_flagged_samples: n,
                        },
                        forward,
                    )
                    .unwrap();
                }
                assert_eq!(df, dc);
                assert_eq!(ff, fc);
                assert_eq!(nf, nc);
            }
        }
    }
}
