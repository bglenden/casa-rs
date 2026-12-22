// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) struct ApplyBuffer<'a> {
    pub(super) data_desc_id: i32,
    pub(super) correlation_types: &'a [i32],
    pub(super) data_channels: DataChannelGrid<'a>,
    pub(super) corrected: &'a mut ArrayD<Complex32>,
    pub(super) flags: &'a mut ArrayD<bool>,
    pub(super) propagate_flags: bool,
    pub(super) newly_flagged_samples: &'a mut usize,
}

pub(super) enum FastGainPair {
    Complex(Arc<CalibrationGrid>, Arc<CalibrationGrid>),
    SwitchedPower {
        ant1: [GainSample; 2],
        ant2: [GainSample; 2],
    },
    GainCurve {
        ant1: FastReceptorGains,
        ant2: FastReceptorGains,
    },
    Opacity {
        denom: Complex32,
        flagged: bool,
    },
}

#[derive(Clone, Copy)]
pub(super) struct FastReceptorGains {
    pub(super) receptor_count: usize,
    pub(super) values: [f32; FAST_GAIN_RECEPTOR_LIMIT],
    pub(super) flags: [bool; FAST_GAIN_RECEPTOR_LIMIT],
}

#[derive(Clone, Copy)]
pub(super) struct FastGainSample {
    pub(super) denom: Complex32,
    pub(super) flagged: bool,
}

impl FastReceptorGains {
    pub(super) fn correcting_value(self, receptor: usize) -> (f32, bool) {
        let receptor = receptor.min(self.receptor_count.saturating_sub(1));
        let (value, flag) = correcting_gain(
            Complex32::new(self.values[receptor], 0.),
            self.flags[receptor],
        );
        (value.re, flag)
    }
}

impl FastGainPair {
    fn scalar_sample<const FORWARD: bool>(
        &self,
        receptors: (usize, usize),
    ) -> Option<FastGainSample> {
        let gain_fn = if FORWARD {
            gain_validity::forward_gain
        } else {
            correcting_gain
        };
        match self {
            Self::Complex(ant1, ant2) => {
                let (CalibrationGrid::Complex(ant1), CalibrationGrid::Complex(ant2)) =
                    (ant1.as_ref(), ant2.as_ref())
                else {
                    return None;
                };
                if ant1.channel_count > 1 || ant2.channel_count > 1 {
                    return None;
                }
                let receptor1 = receptors.0.min(ant1.receptor_count.saturating_sub(1));
                let receptor2 = receptors.1.min(ant2.receptor_count.saturating_sub(1));
                let (gain1, flag1) =
                    gain_fn(ant1.value_at(receptor1, 0), ant1.flag_at(receptor1, 0));
                let (gain2, flag2) =
                    gain_fn(ant2.value_at(receptor2, 0), ant2.flag_at(receptor2, 0));
                Some(FastGainSample {
                    denom: gain1 * gain2.conj(),
                    flagged: flag1 || flag2,
                })
            }
            Self::SwitchedPower { ant1, ant2 } => {
                let s1 = ant1[receptors.0.min(1)];
                let s2 = ant2[receptors.1.min(1)];
                let (gain1, flag1) = gain_fn(s1.value, s1.flagged);
                let (gain2, flag2) = gain_fn(s2.value, s2.flagged);
                Some(FastGainSample {
                    denom: gain1 * gain2.conj(),
                    flagged: flag1 || flag2,
                })
            }
            Self::GainCurve { ant1, ant2 } => {
                let (gain1, flag1) = ant1.correcting_value(receptors.0);
                let (gain2, flag2) = ant2.correcting_value(receptors.1);
                Some(FastGainSample {
                    denom: Complex32::new(gain1 * gain2, 0.0),
                    flagged: flag1 || flag2,
                })
            }
            Self::Opacity { denom, flagged } => Some(FastGainSample {
                denom: *denom,
                flagged: *flagged,
            }),
        }
    }

    fn channel_sample<const FORWARD: bool>(
        &self,
        receptors: (usize, usize),
        chan_index: usize,
        data_channels: DataChannelGrid<'_>,
    ) -> Option<FastGainSample> {
        match self {
            Self::Complex(ant1, ant2) => {
                let (CalibrationGrid::Complex(ant1), CalibrationGrid::Complex(ant2)) =
                    (ant1.as_ref(), ant2.as_ref())
                else {
                    return None;
                };
                if ant1.channel_count <= 1 && ant2.channel_count <= 1 {
                    return None;
                }
                let receptor1 = receptors.0.min(ant1.receptor_count.saturating_sub(1));
                let receptor2 = receptors.1.min(ant2.receptor_count.saturating_sub(1));
                let ant1_chan = if ant1.channel_count <= 1 {
                    0
                } else {
                    data_channels
                        .original_index(chan_index)
                        .min(ant1.channel_count.saturating_sub(1))
                };
                let ant2_chan = if ant2.channel_count <= 1 {
                    0
                } else {
                    data_channels
                        .original_index(chan_index)
                        .min(ant2.channel_count.saturating_sub(1))
                };
                let gain_fn = if FORWARD {
                    gain_validity::forward_gain
                } else {
                    correcting_gain
                };
                let (gain1, flag1) = gain_fn(
                    ant1.value_at(receptor1, ant1_chan),
                    ant1.flag_at(receptor1, ant1_chan),
                );
                let (gain2, flag2) = gain_fn(
                    ant2.value_at(receptor2, ant2_chan),
                    ant2.flag_at(receptor2, ant2_chan),
                );
                Some(FastGainSample {
                    denom: gain1 * gain2.conj(),
                    flagged: flag1 || flag2,
                })
            }
            Self::SwitchedPower { .. } | Self::GainCurve { .. } | Self::Opacity { .. } => None,
        }
    }
}

struct FastChannelComplexPair<'a> {
    vals1: &'a [Complex32],
    flags1: &'a [bool],
    rc1: usize,
    ch1: usize,
    vals2: &'a [Complex32],
    flags2: &'a [bool],
    rc2: usize,
    ch2: usize,
}

enum PreparedChannelPair<'a> {
    ComplexSlice(FastChannelComplexPair<'a>),
    Generic(&'a FastGainPair),
}

impl<'a> PreparedChannelPair<'a> {
    #[inline]
    fn sample<const FORWARD: bool>(
        &self,
        receptors: (usize, usize),
        chan_index: usize,
        data_channels: DataChannelGrid<'_>,
    ) -> Option<FastGainSample> {
        match self {
            Self::ComplexSlice(p) => {
                let r1 = receptors.0.min(p.rc1.saturating_sub(1));
                let r2 = receptors.1.min(p.rc2.saturating_sub(1));
                let orig = data_channels.original_index(chan_index);
                let idx1 = if p.ch1 <= 1 {
                    r1
                } else {
                    r1 + orig.min(p.ch1 - 1) * p.rc1
                };
                let idx2 = if p.ch2 <= 1 {
                    r2
                } else {
                    r2 + orig.min(p.ch2 - 1) * p.rc2
                };
                let gain_fn = if FORWARD {
                    gain_validity::forward_gain
                } else {
                    correcting_gain
                };
                let (gain1, flag1) = gain_fn(p.vals1[idx1], p.flags1[idx1]);
                let (gain2, flag2) = gain_fn(p.vals2[idx2], p.flags2[idx2]);
                Some(FastGainSample {
                    denom: gain1 * gain2.conj(),
                    flagged: flag1 || flag2,
                })
            }
            Self::Generic(pair) => {
                pair.channel_sample::<FORWARD>(receptors, chan_index, data_channels)
            }
        }
    }
}

struct ChannelPairs<'a> {
    inline: [Option<PreparedChannelPair<'a>>; MAX_INLINE_CHANNEL_PAIRS],
    inline_len: usize,
    heap: Vec<PreparedChannelPair<'a>>,
}

const MAX_INLINE_CHANNEL_PAIRS: usize = 8;

#[inline]
fn invert_scalar_denom(d: Complex32) -> Option<Complex32> {
    if !d.re.is_finite() || !d.im.is_finite() {
        return None;
    }
    let r = f64::from(d.re);
    let i = f64::from(d.im);
    let norm_sq = r * r + i * i;
    if norm_sq > 0.0 && norm_sq.is_finite() {
        let inv = norm_sq.recip();
        let out = Complex32::new((r * inv) as f32, (-i * inv) as f32);
        (out.re.is_finite() && out.im.is_finite()).then_some(out)
    } else {
        None
    }
}

#[inline]
fn div_complex_fast(v: Complex32, d: Complex32) -> Complex32 {
    if let Some(inv_d) = invert_scalar_denom(d) {
        return v * inv_d;
    }
    v / d
}

fn prepare_channel_pairs_inline(pairs: &[FastGainPair]) -> ChannelPairs<'_> {
    let mut inline = [const { None }; MAX_INLINE_CHANNEL_PAIRS];
    let mut inline_len = 0usize;
    let mut heap = Vec::new();
    for pair in pairs {
        let prepared = match pair {
            FastGainPair::Complex(ant1, ant2) => {
                if let (CalibrationGrid::Complex(g1), CalibrationGrid::Complex(g2)) =
                    (ant1.as_ref(), ant2.as_ref())
                {
                    if g1.channel_count <= 1 && g2.channel_count <= 1 {
                        continue;
                    }
                    if let (Some((vals1, flags1)), Some((vals2, flags2))) =
                        (g1.as_fortran_slices(), g2.as_fortran_slices())
                    {
                        PreparedChannelPair::ComplexSlice(FastChannelComplexPair {
                            vals1,
                            flags1,
                            rc1: g1.receptor_count,
                            ch1: g1.channel_count,
                            vals2,
                            flags2,
                            rc2: g2.receptor_count,
                            ch2: g2.channel_count,
                        })
                    } else {
                        PreparedChannelPair::Generic(pair)
                    }
                } else {
                    PreparedChannelPair::Generic(pair)
                }
            }
            FastGainPair::SwitchedPower { .. }
            | FastGainPair::GainCurve { .. }
            | FastGainPair::Opacity { .. } => continue,
        };
        if !heap.is_empty() {
            heap.push(prepared);
        } else if inline_len < MAX_INLINE_CHANNEL_PAIRS {
            inline[inline_len] = Some(prepared);
            inline_len += 1;
        } else {
            heap.reserve(pairs.len());
            for item in &mut inline {
                if let Some(prev) = item.take() {
                    heap.push(prev);
                }
            }
            inline_len = 0;
            heap.push(prepared);
        }
    }
    ChannelPairs {
        inline,
        inline_len,
        heap,
    }
}

fn prepare_channel_pairs(pairs: &[FastGainPair]) -> Vec<PreparedChannelPair<'_>> {
    let mut out = prepare_channel_pairs_inline(pairs);
    if !out.heap.is_empty() {
        return out.heap;
    }
    out.inline[..out.inline_len]
        .iter_mut()
        .filter_map(Option::take)
        .collect()
}

#[inline]
fn channel_pair_sample<const FORWARD: bool>(
    pair: &PreparedChannelPair<'_>,
    receptors: (usize, usize),
    chan_index: usize,
    orig_chan: usize,
    data_channels: DataChannelGrid<'_>,
) -> Option<FastGainSample> {
    match pair {
        PreparedChannelPair::ComplexSlice(p) => {
            let r1 = receptors.0.min(p.rc1.saturating_sub(1));
            let r2 = receptors.1.min(p.rc2.saturating_sub(1));
            let idx1 = if p.ch1 <= 1 {
                r1
            } else {
                r1 + orig_chan.min(p.ch1 - 1) * p.rc1
            };
            let idx2 = if p.ch2 <= 1 {
                r2
            } else {
                r2 + orig_chan.min(p.ch2 - 1) * p.rc2
            };
            let (gain1, flag1) = if FORWARD {
                gain_validity::forward_gain(p.vals1[idx1], p.flags1[idx1])
            } else {
                correcting_gain(p.vals1[idx1], p.flags1[idx1])
            };
            let (gain2, flag2) = if FORWARD {
                gain_validity::forward_gain(p.vals2[idx2], p.flags2[idx2])
            } else {
                correcting_gain(p.vals2[idx2], p.flags2[idx2])
            };
            Some(FastGainSample {
                denom: gain1 * gain2.conj(),
                flagged: flag1 || flag2,
            })
        }
        PreparedChannelPair::Generic(pair) => {
            pair.channel_sample::<FORWARD>(receptors, chan_index, data_channels)
        }
    }
}

pub(super) fn apply_complex_gain_pairs_fast(
    pairs: &[FastGainPair],
    forward_model: bool,
    ctx: &mut ApplyBuffer<'_>,
) -> Result<(), ApplyExecutionError> {
    if forward_model {
        apply_complex_gain_pairs_fast_impl::<true>(pairs, ctx)
    } else {
        apply_complex_gain_pairs_fast_impl::<false>(pairs, ctx)
    }
}

fn apply_complex_gain_pairs_fast_impl<const FORWARD: bool>(
    pairs: &[FastGainPair],
    ctx: &mut ApplyBuffer<'_>,
) -> Result<(), ApplyExecutionError> {
    if pairs.is_empty() {
        return Ok(());
    }
    let shape = ctx.corrected.shape();
    let corr_count = shape[0];
    let channel_count = shape[1];
    let corrected_is_fortran = ctx.corrected.ndim() == 2 && ctx.corrected.strides()[0] == 1;
    let flags_are_fortran =
        !ctx.propagate_flags || (ctx.flags.ndim() == 2 && ctx.flags.strides()[0] == 1);
    if corrected_is_fortran
        && flags_are_fortran
        && let Some(corrected) = ctx.corrected.as_slice_memory_order_mut()
    {
        let flags = (ctx.propagate_flags)
            .then(|| ctx.flags.as_slice_memory_order_mut())
            .flatten();
        return apply_complex_gain_pairs_fast_fortran::<FORWARD>(
            pairs,
            ctx.data_desc_id,
            ctx.correlation_types,
            ctx.data_channels,
            corr_count,
            channel_count,
            corrected,
            flags,
            ctx.newly_flagged_samples,
        );
    }

    let receptors_by_corr =
        fast_pair_receptors(ctx.data_desc_id, ctx.correlation_types, corr_count)?;
    let chan_pairs = prepare_channel_pairs(pairs);

    for (corr_index, &receptors) in receptors_by_corr.iter().enumerate().take(corr_count) {
        let mut scalar_denom = Complex32::new(1.0, 0.0);
        for pair in pairs {
            let Some(sample) = pair.scalar_sample::<FORWARD>(receptors) else {
                continue;
            };
            let invalid = if FORWARD {
                sample.flagged
            } else {
                fast_gain_sample_invalid(sample)
            };
            if invalid && ctx.propagate_flags {
                flag_all_channels_generic(
                    ctx.flags,
                    corr_index,
                    channel_count,
                    ctx.newly_flagged_samples,
                );
            }
            if FORWARD || sample.denom != Complex32::new(0., 0.) {
                scalar_denom *= sample.denom;
            }
        }

        for chan_index in 0..channel_count {
            let mut denom = scalar_denom;
            for pair in &chan_pairs {
                let Some(sample) = pair.sample::<FORWARD>(receptors, chan_index, ctx.data_channels)
                else {
                    continue;
                };
                let invalid = if FORWARD {
                    sample.flagged
                } else {
                    fast_gain_sample_invalid(sample)
                };
                if invalid && ctx.propagate_flags && !ctx.flags[[corr_index, chan_index]] {
                    ctx.flags[[corr_index, chan_index]] = true;
                    *ctx.newly_flagged_samples += 1;
                }
                if FORWARD || sample.denom != Complex32::new(0., 0.) {
                    denom *= sample.denom;
                }
            }
            if FORWARD {
                ctx.corrected[[corr_index, chan_index]] *= denom;
            } else {
                let dst = &mut ctx.corrected[[corr_index, chan_index]];
                *dst = div_complex_fast(*dst, denom);
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_complex_gain_pairs_fast_fortran<const FORWARD: bool>(
    pairs: &[FastGainPair],
    data_desc_id: i32,
    correlation_types: &[i32],
    data_channels: DataChannelGrid<'_>,
    corr_count: usize,
    channel_count: usize,
    corrected: &mut [Complex32],
    flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) -> Result<(), ApplyExecutionError> {
    let mut stack_receptors = [(0usize, 0usize); FAST_GAIN_RECEPTOR_LIMIT];
    let heap_receptors;
    let receptors_slice: &[(usize, usize)] = if corr_count <= FAST_GAIN_RECEPTOR_LIMIT {
        for corr_index in 0..corr_count {
            stack_receptors[corr_index] = correlation_receptors(correlation_types[corr_index])
                .ok_or_else(|| ApplyExecutionError::UnsupportedCorrelationLayout {
                    data_desc_id,
                    correlation_types: correlation_types
                        .iter()
                        .map(|code| stokes_name(*code).to_string())
                        .collect(),
                })?;
        }
        &stack_receptors[..corr_count]
    } else {
        heap_receptors = fast_pair_receptors(data_desc_id, correlation_types, corr_count)?;
        &heap_receptors
    };

    let mut stack_denoms = [Complex32::ONE; FAST_GAIN_RECEPTOR_LIMIT];
    let mut stack_invalid = [false; FAST_GAIN_RECEPTOR_LIMIT];
    let mut heap_denoms = Vec::new();
    let mut heap_invalid = Vec::new();
    let (scalar_denoms, scalar_invalid): (&mut [Complex32], &mut [bool]) =
        if corr_count <= FAST_GAIN_RECEPTOR_LIMIT {
            (
                &mut stack_denoms[..corr_count],
                &mut stack_invalid[..corr_count],
            )
        } else {
            heap_denoms.resize(corr_count, Complex32::ONE);
            heap_invalid.resize(corr_count, false);
            (&mut heap_denoms, &mut heap_invalid)
        };
    let mut any_scalar_invalid = false;
    for (corr_index, &receptors) in receptors_slice.iter().enumerate() {
        let mut scalar_denom = Complex32::ONE;
        let mut corr_invalid = false;
        for pair in pairs {
            let Some(sample) = pair.scalar_sample::<FORWARD>(receptors) else {
                continue;
            };
            let invalid = if FORWARD {
                sample.flagged
            } else {
                fast_gain_sample_invalid(sample)
            };
            corr_invalid |= invalid;
            if FORWARD || sample.denom != Complex32::ZERO {
                scalar_denom *= sample.denom;
            }
        }
        scalar_denoms[corr_index] = scalar_denom;
        scalar_invalid[corr_index] = corr_invalid;
        any_scalar_invalid |= corr_invalid;
    }

    let chan_pairs = prepare_channel_pairs_inline(pairs);
    if chan_pairs.inline_len == 0 && chan_pairs.heap.is_empty() {
        apply_scalar_denoms_fortran::<FORWARD>(
            scalar_denoms,
            scalar_invalid,
            any_scalar_invalid,
            corr_count,
            channel_count,
            corrected,
            flags,
            newly_flagged_samples,
        );
        return Ok(());
    }
    let pairs_view = if chan_pairs.heap.is_empty() {
        EitherChannelPairs::Inline(&chan_pairs.inline[..chan_pairs.inline_len])
    } else {
        EitherChannelPairs::Slice(chan_pairs.heap.as_slice())
    };
    apply_channel_pairs_fortran::<FORWARD>(
        pairs_view,
        receptors_slice,
        scalar_denoms,
        scalar_invalid,
        data_channels,
        corr_count,
        channel_count,
        corrected,
        flags,
        newly_flagged_samples,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_scalar_denoms_fortran<const FORWARD: bool>(
    scalar_denoms: &[Complex32],
    scalar_invalid: &[bool],
    any_scalar_invalid: bool,
    corr_count: usize,
    channel_count: usize,
    corrected: &mut [Complex32],
    flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    if any_scalar_invalid && let Some(flag_slice) = flags {
        for chan_flags in flag_slice.chunks_exact_mut(corr_count).take(channel_count) {
            for corr_index in 0..corr_count {
                if scalar_invalid[corr_index] && !chan_flags[corr_index] {
                    chan_flags[corr_index] = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
    }
    if corr_count == 4 {
        let [d0, d1, d2, d3] = [
            scalar_denoms[0],
            scalar_denoms[1],
            scalar_denoms[2],
            scalar_denoms[3],
        ];
        if FORWARD {
            for chunk in corrected
                .as_chunks_mut::<4>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] *= d0;
                chunk[1] *= d1;
                chunk[2] *= d2;
                chunk[3] *= d3;
            }
        } else if let (Some(i0), Some(i1), Some(i2), Some(i3)) = (
            invert_scalar_denom(d0),
            invert_scalar_denom(d1),
            invert_scalar_denom(d2),
            invert_scalar_denom(d3),
        ) {
            for chunk in corrected
                .as_chunks_mut::<4>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] *= i0;
                chunk[1] *= i1;
                chunk[2] *= i2;
                chunk[3] *= i3;
            }
        } else {
            for chunk in corrected
                .as_chunks_mut::<4>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] = div_complex_fast(chunk[0], d0);
                chunk[1] = div_complex_fast(chunk[1], d1);
                chunk[2] = div_complex_fast(chunk[2], d2);
                chunk[3] = div_complex_fast(chunk[3], d3);
            }
        }
        return;
    }
    if corr_count == 2 {
        let [d0, d1] = [scalar_denoms[0], scalar_denoms[1]];
        if FORWARD {
            for chunk in corrected
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] *= d0;
                chunk[1] *= d1;
            }
        } else if let (Some(i0), Some(i1)) = (invert_scalar_denom(d0), invert_scalar_denom(d1)) {
            for chunk in corrected
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] *= i0;
                chunk[1] *= i1;
            }
        } else {
            for chunk in corrected
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .take(channel_count)
            {
                chunk[0] = div_complex_fast(chunk[0], d0);
                chunk[1] = div_complex_fast(chunk[1], d1);
            }
        }
        return;
    }
    if FORWARD {
        for chunk in corrected.chunks_exact_mut(corr_count).take(channel_count) {
            for (dst, &denom) in chunk.iter_mut().zip(scalar_denoms.iter()) {
                *dst *= denom;
            }
        }
        return;
    }
    let mut stack_inv = [Complex32::ONE; FAST_GAIN_RECEPTOR_LIMIT];
    if corr_count <= FAST_GAIN_RECEPTOR_LIMIT
        && stack_inv[..corr_count]
            .iter_mut()
            .zip(scalar_denoms.iter())
            .all(|(dst, &d)| match invert_scalar_denom(d) {
                Some(inv) => {
                    *dst = inv;
                    true
                }
                None => false,
            })
    {
        let invs = &stack_inv[..corr_count];
        for chunk in corrected.chunks_exact_mut(corr_count).take(channel_count) {
            for (dst, &inv) in chunk.iter_mut().zip(invs) {
                *dst *= inv;
            }
        }
    } else {
        for chunk in corrected.chunks_exact_mut(corr_count).take(channel_count) {
            for (dst, &denom) in chunk.iter_mut().zip(scalar_denoms.iter()) {
                *dst = div_complex_fast(*dst, denom);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum EitherChannelPairs<'a, 'b> {
    Inline(&'a [Option<PreparedChannelPair<'b>>]),
    Slice(&'a [PreparedChannelPair<'b>]),
}

#[inline]
fn gain_well_scaled(v: Complex32, lo: f32, hi: f32) -> bool {
    let m = v.re.abs().max(v.im.abs());
    m > lo && m < hi
}

#[inline]
fn apply_div_reciprocal(v: Complex32, d: Complex32) -> Complex32 {
    let norm_sq = d.re * d.re + d.im * d.im;
    if norm_sq > 1e-30 && norm_sq.is_finite() {
        let inv = norm_sq.recip();
        Complex32::new(
            (v.re * d.re + v.im * d.im) * inv,
            (v.im * d.re - v.re * d.im) * inv,
        )
    } else {
        div_complex_fast(v, d)
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_quad_channel_exact<const FORWARD: bool>(
    active: &[Option<&FastChannelComplexPair<'_>>],
    idx: usize,
    chan_index: usize,
    chunk: &mut [Complex32; 4],
    [sd0, sd1, sd2, sd3]: [Complex32; 4],
    [si0, si1, si2, si3]: [bool; 4],
    flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    let gain_fn = if FORWARD {
        gain_validity::forward_gain
    } else {
        correcting_gain
    };
    let (mut d0, mut d1, mut d2, mut d3) = (sd0, sd1, sd2, sd3);
    let (mut i0, mut i1, mut i2, mut i3) = (si0, si1, si2, si3);
    for pair in active.iter().flatten() {
        let (g1a, f1a) = gain_fn(pair.vals1[idx], pair.flags1[idx]);
        let (g1b, f1b) = gain_fn(pair.vals1[idx + 1], pair.flags1[idx + 1]);
        let (g2a, f2a) = gain_fn(pair.vals2[idx], pair.flags2[idx]);
        let (g2b, f2b) = gain_fn(pair.vals2[idx + 1], pair.flags2[idx + 1]);
        let g2ac = g2a.conj();
        let g2bc = g2b.conj();
        let samples = [
            (g1a * g2ac, f1a || f2a),
            (g1a * g2bc, f1a || f2b),
            (g1b * g2ac, f1b || f2a),
            (g1b * g2bc, f1b || f2b),
        ];
        let dst = [&mut d0, &mut d1, &mut d2, &mut d3];
        let inv = [&mut i0, &mut i1, &mut i2, &mut i3];
        for k in 0..4 {
            let (denom, flagged) = samples[k];
            let bad = if FORWARD {
                flagged
            } else {
                flagged || denom == Complex32::ZERO
            };
            *inv[k] |= bad;
            if FORWARD || denom != Complex32::ZERO {
                *dst[k] *= denom;
            }
        }
    }
    if (i0 || i1 || i2 || i3)
        && let Some(flag_slice) = flags
    {
        let base = chan_index * 4;
        for (k, bad) in [i0, i1, i2, i3].into_iter().enumerate() {
            if bad && !flag_slice[base + k] {
                flag_slice[base + k] = true;
                *newly_flagged_samples += 1;
            }
        }
    }
    if FORWARD {
        chunk[0] *= d0;
        chunk[1] *= d1;
        chunk[2] *= d2;
        chunk[3] *= d3;
    } else {
        chunk[0] = div_complex_fast(chunk[0], d0);
        chunk[1] = div_complex_fast(chunk[1], d1);
        chunk[2] = div_complex_fast(chunk[2], d2);
        chunk[3] = div_complex_fast(chunk[3], d3);
    }
}

fn collect_exact_channel_pairs<'a>(
    chan_pairs: EitherChannelPairs<'a, 'a>,
    channel_count: usize,
) -> Option<(
    [Option<&'a FastChannelComplexPair<'a>>; MAX_INLINE_CHANNEL_PAIRS],
    usize,
)> {
    let EitherChannelPairs::Inline(items) = chan_pairs else {
        return None;
    };
    if items.len() > MAX_INLINE_CHANNEL_PAIRS {
        return None;
    }
    let mut stack = [const { None::<&FastChannelComplexPair<'_>> }; MAX_INLINE_CHANNEL_PAIRS];
    let mut count = 0usize;
    for item in items.iter().flatten() {
        let PreparedChannelPair::ComplexSlice(p) = item else {
            return None;
        };
        if p.rc1 != 2 || p.rc2 != 2 || p.ch1 != channel_count || p.ch2 != channel_count {
            return None;
        }
        stack[count] = Some(p);
        count += 1;
    }
    (count > 0).then_some((stack, count))
}

#[inline]
fn accumulate_antenna_gains_clean(
    active: &[Option<&FastChannelComplexPair<'_>>],
    idx: usize,
    gain_lo: f32,
    gain_hi: f32,
) -> Option<[Complex32; 4]> {
    let mut g1a = Complex32::ONE;
    let mut g1b = Complex32::ONE;
    let mut g2a = Complex32::ONE;
    let mut g2b = Complex32::ONE;
    for pair in active.iter().flatten() {
        let f = pair.flags1[idx] | pair.flags1[idx + 1] | pair.flags2[idx] | pair.flags2[idx + 1];
        let v1a = pair.vals1[idx];
        let v1b = pair.vals1[idx + 1];
        let v2a = pair.vals2[idx];
        let v2b = pair.vals2[idx + 1];
        if f || !gain_well_scaled(v1a, gain_lo, gain_hi)
            || !gain_well_scaled(v1b, gain_lo, gain_hi)
            || !gain_well_scaled(v2a, gain_lo, gain_hi)
            || !gain_well_scaled(v2b, gain_lo, gain_hi)
        {
            return None;
        }
        g1a *= v1a;
        g1b *= v1b;
        g2a *= v2a;
        g2b *= v2b;
    }
    Some([g1a, g1b, g2a, g2b])
}

#[inline]
fn gain_scale_bounds(count: usize) -> (f32, f32) {
    let hi = if count <= 2 {
        1e7_f32
    } else if count <= 4 {
        1e3_f32
    } else {
        1e2_f32
    };
    (hi.recip(), hi)
}

#[allow(clippy::too_many_arguments)]
fn try_apply_quad_complex_exact<const FORWARD: bool>(
    chan_pairs: EitherChannelPairs<'_, '_>,
    scalar_denoms: &[Complex32],
    scalar_invalid: &[bool],
    channel_count: usize,
    corrected: &mut [Complex32],
    mut flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) -> bool {
    let Some((stack, count)) = collect_exact_channel_pairs(chan_pairs, channel_count) else {
        return false;
    };
    let [sd0, sd1, sd2, sd3] = [
        scalar_denoms[0],
        scalar_denoms[1],
        scalar_denoms[2],
        scalar_denoms[3],
    ];
    let [si0, si1, si2, si3] = [
        scalar_invalid[0],
        scalar_invalid[1],
        scalar_invalid[2],
        scalar_invalid[3],
    ];
    let (gain_lo, gain_hi) = gain_scale_bounds(count);
    let scalar_clean = gain_well_scaled(sd0, 1e-12, 1e12)
        && gain_well_scaled(sd1, 1e-12, 1e12)
        && gain_well_scaled(sd2, 1e-12, 1e12)
        && gain_well_scaled(sd3, 1e-12, 1e12);
    let any_si = si0 || si1 || si2 || si3;
    let active = &stack[..count];
    for (chan_index, chunk) in corrected
        .as_chunks_mut::<4>()
        .0
        .iter_mut()
        .take(channel_count)
        .enumerate()
    {
        let idx = chan_index * 2;
        if scalar_clean
            && let Some([g1a, g1b, g2a, g2b]) =
                accumulate_antenna_gains_clean(active, idx, gain_lo, gain_hi)
        {
            // Fuse all channelized tables into per-antenna accumulators
            // (`2K` complex multiplies instead of `4K`), falling back to the
            // exact per-table path only for flagged or extreme-magnitude cells.
            let g2ac = g2a.conj();
            let g2bc = g2b.conj();
            let d0 = sd0 * (g1a * g2ac);
            let d1 = sd1 * (g1a * g2bc);
            let d2 = sd2 * (g1b * g2ac);
            let d3 = sd3 * (g1b * g2bc);
            if any_si && let Some(flag_slice) = flags.as_deref_mut() {
                let base = chan_index * 4;
                for (k, bad) in [si0, si1, si2, si3].into_iter().enumerate() {
                    if bad && !flag_slice[base + k] {
                        flag_slice[base + k] = true;
                        *newly_flagged_samples += 1;
                    }
                }
            }
            if FORWARD {
                chunk[0] *= d0;
                chunk[1] *= d1;
                chunk[2] *= d2;
                chunk[3] *= d3;
            } else {
                chunk[0] = apply_div_reciprocal(chunk[0], d0);
                chunk[1] = apply_div_reciprocal(chunk[1], d1);
                chunk[2] = apply_div_reciprocal(chunk[2], d2);
                chunk[3] = apply_div_reciprocal(chunk[3], d3);
            }
            continue;
        }
        apply_quad_channel_exact::<FORWARD>(
            active,
            idx,
            chan_index,
            chunk,
            [sd0, sd1, sd2, sd3],
            [si0, si1, si2, si3],
            flags.as_deref_mut(),
            newly_flagged_samples,
        );
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn try_apply_dual_complex_exact<const FORWARD: bool>(
    chan_pairs: EitherChannelPairs<'_, '_>,
    scalar_denoms: &[Complex32],
    scalar_invalid: &[bool],
    channel_count: usize,
    corrected: &mut [Complex32],
    mut flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) -> bool {
    let Some((stack, count)) = collect_exact_channel_pairs(chan_pairs, channel_count) else {
        return false;
    };
    let gain_fn = if FORWARD {
        gain_validity::forward_gain
    } else {
        correcting_gain
    };
    let [sd0, sd1] = [scalar_denoms[0], scalar_denoms[1]];
    let [si0, si1] = [scalar_invalid[0], scalar_invalid[1]];
    let (gain_lo, gain_hi) = gain_scale_bounds(count);
    let scalar_clean = gain_well_scaled(sd0, 1e-12, 1e12) && gain_well_scaled(sd1, 1e-12, 1e12);
    let any_si = si0 || si1;
    let active = &stack[..count];
    for (chan_index, chunk) in corrected
        .as_chunks_mut::<2>()
        .0
        .iter_mut()
        .take(channel_count)
        .enumerate()
    {
        let idx = chan_index * 2;
        if scalar_clean
            && let Some([g1a, g1b, g2a, g2b]) =
                accumulate_antenna_gains_clean(active, idx, gain_lo, gain_hi)
        {
            let d0 = sd0 * (g1a * g2a.conj());
            let d1 = sd1 * (g1b * g2b.conj());
            if any_si && let Some(flag_slice) = flags.as_deref_mut() {
                let base = chan_index * 2;
                if si0 && !flag_slice[base] {
                    flag_slice[base] = true;
                    *newly_flagged_samples += 1;
                }
                if si1 && !flag_slice[base + 1] {
                    flag_slice[base + 1] = true;
                    *newly_flagged_samples += 1;
                }
            }
            if FORWARD {
                chunk[0] *= d0;
                chunk[1] *= d1;
            } else {
                chunk[0] = apply_div_reciprocal(chunk[0], d0);
                chunk[1] = apply_div_reciprocal(chunk[1], d1);
            }
            continue;
        }
        let (mut d0, mut d1) = (sd0, sd1);
        let (mut i0, mut i1) = (si0, si1);
        for pair in active.iter().flatten() {
            let (g1a, f1a) = gain_fn(pair.vals1[idx], pair.flags1[idx]);
            let (g1b, f1b) = gain_fn(pair.vals1[idx + 1], pair.flags1[idx + 1]);
            let (g2a, f2a) = gain_fn(pair.vals2[idx], pair.flags2[idx]);
            let (g2b, f2b) = gain_fn(pair.vals2[idx + 1], pair.flags2[idx + 1]);
            let s0 = g1a * g2a.conj();
            let s1 = g1b * g2b.conj();
            i0 |= if FORWARD {
                f1a || f2a
            } else {
                f1a || f2a || s0 == Complex32::ZERO
            };
            i1 |= if FORWARD {
                f1b || f2b
            } else {
                f1b || f2b || s1 == Complex32::ZERO
            };
            if FORWARD || s0 != Complex32::ZERO {
                d0 *= s0;
            }
            if FORWARD || s1 != Complex32::ZERO {
                d1 *= s1;
            }
        }
        if (i0 || i1)
            && let Some(flag_slice) = flags.as_deref_mut()
        {
            let base = chan_index * 2;
            if i0 && !flag_slice[base] {
                flag_slice[base] = true;
                *newly_flagged_samples += 1;
            }
            if i1 && !flag_slice[base + 1] {
                flag_slice[base + 1] = true;
                *newly_flagged_samples += 1;
            }
        }
        if FORWARD {
            chunk[0] *= d0;
            chunk[1] *= d1;
        } else {
            chunk[0] = div_complex_fast(chunk[0], d0);
            chunk[1] = div_complex_fast(chunk[1], d1);
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn apply_channel_pairs_fortran<const FORWARD: bool>(
    chan_pairs: EitherChannelPairs<'_, '_>,
    receptors_slice: &[(usize, usize)],
    scalar_denoms: &[Complex32],
    scalar_invalid: &[bool],
    data_channels: DataChannelGrid<'_>,
    corr_count: usize,
    channel_count: usize,
    corrected: &mut [Complex32],
    mut flags: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) -> Result<(), ApplyExecutionError> {
    if corr_count == 4
        && data_channels.is_all()
        && receptors_slice == [(0, 0), (0, 1), (1, 0), (1, 1)]
        && try_apply_quad_complex_exact::<FORWARD>(
            chan_pairs,
            scalar_denoms,
            scalar_invalid,
            channel_count,
            corrected,
            flags.as_deref_mut(),
            newly_flagged_samples,
        )
    {
        return Ok(());
    }
    if corr_count == 2
        && data_channels.is_all()
        && receptors_slice == [(0, 0), (1, 1)]
        && try_apply_dual_complex_exact::<FORWARD>(
            chan_pairs,
            scalar_denoms,
            scalar_invalid,
            channel_count,
            corrected,
            flags.as_deref_mut(),
            newly_flagged_samples,
        )
    {
        return Ok(());
    }
    // Channel-major traversal matches Fortran `[corr, chan]` memory layout so
    // visibilities, flags, and multi-channel calibration grids stream unit-stride.
    for chan_index in 0..channel_count {
        let base = chan_index * corr_count;
        let orig_chan = data_channels.original_index(chan_index);
        for (corr_index, &receptors) in receptors_slice.iter().enumerate() {
            let offset = base + corr_index;
            let mut denom = scalar_denoms[corr_index];
            let mut invalid = scalar_invalid[corr_index];
            match chan_pairs {
                EitherChannelPairs::Inline(items) => {
                    for pair in items.iter().flatten() {
                        if let Some(sample) = channel_pair_sample::<FORWARD>(
                            pair,
                            receptors,
                            chan_index,
                            orig_chan,
                            data_channels,
                        ) {
                            let sample_invalid = if FORWARD {
                                sample.flagged
                            } else {
                                fast_gain_sample_invalid(sample)
                            };
                            invalid |= sample_invalid;
                            if FORWARD || sample.denom != Complex32::ZERO {
                                denom *= sample.denom;
                            }
                        }
                    }
                }
                EitherChannelPairs::Slice(items) => {
                    for pair in items {
                        if let Some(sample) = channel_pair_sample::<FORWARD>(
                            pair,
                            receptors,
                            chan_index,
                            orig_chan,
                            data_channels,
                        ) {
                            let sample_invalid = if FORWARD {
                                sample.flagged
                            } else {
                                fast_gain_sample_invalid(sample)
                            };
                            invalid |= sample_invalid;
                            if FORWARD || sample.denom != Complex32::ZERO {
                                denom *= sample.denom;
                            }
                        }
                    }
                }
            }
            if invalid
                && let Some(flag_slice) = flags.as_deref_mut()
                && !flag_slice[offset]
            {
                flag_slice[offset] = true;
                *newly_flagged_samples += 1;
            }
            if FORWARD {
                corrected[offset] *= denom;
            } else {
                corrected[offset] = div_complex_fast(corrected[offset], denom);
            }
        }
    }
    Ok(())
}

pub(super) fn fast_pair_receptors(
    data_desc_id: i32,
    correlation_types: &[i32],
    corr_count: usize,
) -> Result<Vec<(usize, usize)>, ApplyExecutionError> {
    (0..corr_count)
        .map(|corr_index| {
            correlation_receptors(correlation_types[corr_index]).ok_or_else(|| {
                ApplyExecutionError::UnsupportedCorrelationLayout {
                    data_desc_id,
                    correlation_types: correlation_types
                        .iter()
                        .map(|code| stokes_name(*code).to_string())
                        .collect(),
                }
            })
        })
        .collect::<Result<Vec<_>, _>>()
}

pub(super) fn fast_gain_sample_invalid(sample: FastGainSample) -> bool {
    sample.flagged || sample.denom == Complex32::new(0.0, 0.0)
}

pub(super) fn flag_all_channels_generic(
    flags: &mut ArrayD<bool>,
    corr_index: usize,
    channel_count: usize,
    newly_flagged_samples: &mut usize,
) {
    for flag_chan_index in 0..channel_count {
        if !flags[[corr_index, flag_chan_index]] {
            flags[[corr_index, flag_chan_index]] = true;
            *newly_flagged_samples += 1;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_fast_gain_pair(
    ant1: &Arc<CalibrationGrid>,
    ant2: &Arc<CalibrationGrid>,
    field_id: i32,
    antenna1_id: i32,
    antenna2_id: i32,
    time_seconds: f64,
    table: &LoadedCalibrationTable,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<Option<FastGainPair>, ApplyExecutionError> {
    let engine = table.engine.as_deref();
    let path = &table.path;
    let mut geometry_cache = geometry_cache;
    match (ant1.as_ref(), ant2.as_ref()) {
        (CalibrationGrid::Complex(_), CalibrationGrid::Complex(_)) => Ok(Some(
            FastGainPair::Complex(Arc::clone(ant1), Arc::clone(ant2)),
        )),
        (CalibrationGrid::SwitchedPower(a1), CalibrationGrid::SwitchedPower(a2)) => {
            Ok(Some(FastGainPair::SwitchedPower {
                ant1: [a1.sample(0), a1.sample(1)],
                ant2: [a2.sample(0), a2.sample(1)],
            }))
        }
        (CalibrationGrid::Antpos(_), CalibrationGrid::Antpos(_))
        | (CalibrationGrid::Delay(_), CalibrationGrid::Delay(_)) => Ok(None),
        (CalibrationGrid::GainCurve(ant1), CalibrationGrid::GainCurve(ant2)) => {
            let Some(ant1) = fast_gain_curve_values(
                ant1,
                engine,
                field_id,
                antenna1_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?
            else {
                return Ok(None);
            };
            let Some(ant2) = fast_gain_curve_values(
                ant2,
                engine,
                field_id,
                antenna2_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?
            else {
                return Ok(None);
            };
            Ok(Some(FastGainPair::GainCurve { ant1, ant2 }))
        }
        (CalibrationGrid::Opacity(ant1), CalibrationGrid::Opacity(ant2)) => {
            let gain1 = fast_opacity_gain(
                ant1,
                engine,
                field_id,
                antenna1_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?;
            let gain2 = fast_opacity_gain(
                ant2,
                engine,
                field_id,
                antenna2_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?;
            let (gain1, flag1) = correcting_gain(Complex32::new(gain1, 0.), ant1.flagged);
            let (gain2, flag2) = correcting_gain(Complex32::new(gain2, 0.), ant2.flagged);
            Ok(Some(FastGainPair::Opacity {
                denom: gain1 * gain2,
                flagged: flag1 || flag2,
            }))
        }
        _ => Ok(None),
    }
}

pub(super) fn reborrow_geometry_cache<'a>(
    geometry_cache: &'a mut Option<&mut RowGeometryCache>,
) -> Option<&'a mut RowGeometryCache> {
    geometry_cache.as_mut().map(|cache| &mut **cache)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn antpos_delay_ns(
    engine: &MsCalEngine,
    field: i32,
    antenna: i32,
    time_seconds: f64,
    offset_m: [f64; 3],
    path: &Path,
    tropo: Option<&TropoDelay>,
    cache: Option<&mut RowGeometryCache>,
) -> Result<f64, ApplyExecutionError> {
    let field_id = usize::try_from(field).unwrap_or(usize::MAX);
    let antenna_id = usize::try_from(antenna).unwrap_or(usize::MAX);
    let failed = |source| ApplyExecutionError::MutateMeasurementSet {
        path: path.display().to_string(),
        source,
    };
    let uvw = match cache {
        Some(cache) => {
            cache.project_itrf_offset_to_uvw(engine, time_seconds, field, antenna, offset_m)
        }
        None => engine.project_itrf_offset_to_uvw(time_seconds, field_id, antenna_id, offset_m),
    }
    .map_err(failed)?;
    let tropo_m = tropo
        .map(|tropo| tropo.metres(engine, time_seconds, field_id, antenna_id))
        .transpose()
        .map_err(failed)?
        .unwrap_or(0.0);
    Ok((uvw[2] + tropo_m) / SPEED_OF_LIGHT_M_PER_S * 1.0e9)
}

pub(super) fn fast_gain_curve_values(
    grid: &GainCurveGrid,
    engine: Option<&MsCalEngine>,
    field_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    path: &Path,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<Option<FastReceptorGains>, ApplyExecutionError> {
    if grid.receptor_count > FAST_GAIN_RECEPTOR_LIMIT {
        return Ok(None);
    }
    let Some(engine) = engine else {
        return Err(ApplyExecutionError::UnsupportedCalibrationTable {
            path: path.display().to_string(),
            reason: "EGainCurve apply requires MeasurementSet geometry".to_string(),
        });
    };
    // The sampled coefficients vary by calibration window and slice.
    // Only cache the geometry, which is independent of those coefficients.
    let elevation = if let Some(cache) = geometry_cache {
        cache.elevation(engine, time_seconds, field_id, antenna_id)
    } else {
        engine
            .azel(
                time_seconds,
                usize::try_from(field_id).unwrap_or(usize::MAX),
                usize::try_from(antenna_id).unwrap_or(usize::MAX),
            )
            .map(|(_az, elevation)| elevation)
    }
    .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
        path: path.display().to_string(),
        source,
    })?;
    let za_degrees = (std::f64::consts::FRAC_PI_2 - elevation).to_degrees();
    let mut values = [0.0_f32; FAST_GAIN_RECEPTOR_LIMIT];
    let mut flags = [false; FAST_GAIN_RECEPTOR_LIMIT];
    for receptor in 0..grid.receptor_count {
        (values[receptor], flags[receptor]) = grid.evaluate(receptor, za_degrees);
    }
    let gains = FastReceptorGains {
        receptor_count: grid.receptor_count,
        values,
        flags,
    };
    Ok(Some(gains))
}

pub(super) fn fast_opacity_gain(
    grid: &OpacityGrid,
    engine: Option<&MsCalEngine>,
    field_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    path: &Path,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<f32, ApplyExecutionError> {
    let elevation = opacity_elevation(
        engine,
        field_id,
        antenna_id,
        time_seconds,
        path,
        geometry_cache,
    )?;
    Ok(opacity_gain(grid.tau, elevation))
}

pub(super) fn opacity_elevation(
    engine: Option<&MsCalEngine>,
    field_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    path: &Path,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<f64, ApplyExecutionError> {
    let Some(engine) = engine else {
        return Err(ApplyExecutionError::UnsupportedCalibrationTable {
            path: path.display().to_string(),
            reason: "TOpac apply requires MeasurementSet geometry".to_string(),
        });
    };
    let elevation = if let Some(cache) = geometry_cache {
        cache.elevation(engine, time_seconds, field_id, antenna_id)
    } else {
        engine
            .azel(
                time_seconds,
                usize::try_from(field_id).unwrap_or(usize::MAX),
                usize::try_from(antenna_id).unwrap_or(usize::MAX),
            )
            .map(|(_az, elevation)| elevation)
    }
    .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
        path: path.display().to_string(),
        source,
    })?;
    Ok(elevation)
}
