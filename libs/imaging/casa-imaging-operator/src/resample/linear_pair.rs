// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fast per-row planner for fused two-plane linear-cube residual placement
//! ([`SpectralResampler::place_each_linear_pair`]).

use num_complex::{Complex32, Complex64};

use super::fine_grid::IntegralWidths;
use super::{
    NativeRow, Order, RowPlacing, Sampling, Source as SampleSource, SpectralAxis,
    SpectralResampler, WeightSlots, is_autocorrelation, locate_sample,
};
use crate::accumulator::PlaneRange;
use crate::error::OperatorError;
use crate::native::NO_CELL;
use crate::operator::MeasurementOperator;
use crate::sample::{CfKey, Placement};
use crate::weighting::WeightingGeneration;

/// Sentinel marking a `per_native` slot that has not been computed yet.
const UNCOMPUTED: u32 = NO_CELL - 1;
/// Stack-backed inline limit for per-native channel leg tables.
const INLINE_NATIVE: usize = 128;
/// Stack-backed inline limit for active output-plane prediction caches.
const INLINE_PLANES: usize = 64;

/// Up to two active output planes and linear interpolation weights for one
/// native channel, packed with `NO_CELL` sentinels for unused slots.
#[derive(Clone, Copy)]
struct NativeLegs {
    planes: [u32; 2],
    weights: [f64; 2],
}

impl NativeLegs {
    const EMPTY: Self = Self {
        planes: [NO_CELL; 2],
        weights: [0.0; 2],
    };

    const UNCOMPUTED: Self = Self {
        planes: [UNCOMPUTED, NO_CELL],
        weights: [0.0; 2],
    };

    #[inline]
    fn push(&mut self, plane: u32, weight: f64) -> bool {
        if weight == 0.0 {
            return true;
        }
        if self.planes[0] == plane {
            self.weights[0] += weight;
            return true;
        }
        if self.planes[0] == NO_CELL {
            self.planes[0] = plane;
            self.weights[0] = weight;
            return true;
        }
        if self.planes[1] == plane {
            self.weights[1] += weight;
            return true;
        }
        if self.planes[1] == NO_CELL {
            self.planes[1] = plane;
            self.weights[1] = weight;
            return true;
        }
        false
    }

    #[inline]
    fn scaled(self, scale: f64) -> Self {
        let mut out = Self::EMPTY;
        if self.planes[0] != NO_CELL {
            out.push(self.planes[0], self.weights[0] * scale);
        }
        if self.planes[1] != NO_CELL {
            out.push(self.planes[1], self.weights[1] * scale);
        }
        out
    }

    #[inline]
    fn merge(left: Self, left_scale: f64, right: Self, right_scale: f64) -> Option<Self> {
        let mut out = left.scaled(left_scale);
        if right.planes[0] != NO_CELL && !out.push(right.planes[0], right.weights[0] * right_scale)
        {
            return None;
        }
        if right.planes[1] != NO_CELL && !out.push(right.planes[1], right.weights[1] * right_scale)
        {
            return None;
        }
        Some(out)
    }
}

/// Cached forward prediction metadata for one active output plane in a row.
#[derive(Clone, Copy)]
enum PlaneState {
    Unvisited,
    OffGrid,
    Hit {
        plane_hz: f64,
        phase: f64,
        cf: CfKey,
        w_positive: bool,
    },
}

type LinearLeg = Option<(u32, f64, Complex32, CfKey, bool)>;

/// Fixed-capacity buffer stored inline on the stack for typical row/wave sizes.
enum InlineBuf<T: Copy, const N: usize> {
    Stack([T; N], usize),
    Heap(Vec<T>),
}

impl<T: Copy, const N: usize> InlineBuf<T, N> {
    #[inline]
    fn filled(len: usize, value: T) -> Self {
        if len <= N {
            Self::Stack([value; N], len)
        } else {
            Self::Heap(vec![value; len])
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Stack(buf, len) => &mut buf[..*len],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }
}

#[inline]
fn leg_alpha(has_phase_shift: bool, placement_phase: f64, pred_phase: f64, beta: f64) -> Complex32 {
    if !has_phase_shift {
        return Complex32::new(beta as f32, 0.0);
    }
    let delta_phase = placement_phase - pred_phase;
    if delta_phase == 0.0 {
        Complex32::new(beta as f32, 0.0)
    } else {
        let p = Complex64::from_polar(beta, delta_phase);
        Complex32::new(p.re as f32, p.im as f32)
    }
}

/// Per-row planner with direct-indexed lazy native-channel and active-plane
/// tables for fused two-plane linear-cube residual passes.
struct LinearPairPlanner<'a> {
    axis: &'a SpectralAxis,
    native_width_hz: f64,
    active: PlaneRange,
    per_channel: usize,
    fine_start: f64,
    fine_increment: f64,
    points: usize,
    per_native: InlineBuf<NativeLegs, INLINE_NATIVE>,
    plane_cache: InlineBuf<PlaneState, INLINE_PLANES>,
}

impl<'a> LinearPairPlanner<'a> {
    fn new(
        resampler: &SpectralResampler,
        axis: &'a SpectralAxis,
        native: &[f64],
        selection_centres_hz: Option<[f64; 2]>,
        model_planes: PlaneRange,
    ) -> Option<Self> {
        let degridded =
            resampler.interpolated_planes(axis, Order::Linear, native, selection_centres_hz)?;
        if model_planes.end == 0 {
            return None;
        }
        let start = (*degridded.start()).max(model_planes.start);
        let end_inclusive = (*degridded.end()).min(model_planes.end - 1);
        if start > end_inclusive {
            return None;
        }
        let active = PlaneRange::new(start, end_inclusive + 1);
        let pair = resampler.prediction_pair(native, selection_centres_hz);
        let native_width_hz = pair[1] - pair[0];
        let width = (axis.increment_hz / native_width_hz).abs();
        let per_channel = if width.is_finite() && native_width_hz != 0.0 {
            axis.fine_samples_per_plane(width, native_width_hz, pair)
        } else {
            1
        };
        let fine_increment = axis.increment_hz / per_channel as f64;
        let fine_start = if per_channel > 1 {
            axis.first_hz - axis.increment_hz / 2.0 + fine_increment / 2.0
        } else {
            axis.first_hz
        };
        Some(Self {
            axis,
            native_width_hz,
            active,
            per_channel,
            fine_start,
            fine_increment,
            points: axis.channels as usize * per_channel,
            per_native: InlineBuf::filled(native.len(), NativeLegs::UNCOMPUTED),
            plane_cache: InlineBuf::filled(active.len(), PlaneState::Unvisited),
        })
    }

    #[inline]
    fn native_legs(
        &mut self,
        resampler: &SpectralResampler,
        native: &[f64],
        channel: usize,
    ) -> NativeLegs {
        let slot = &mut self.per_native.as_mut_slice()[channel];
        if slot.planes[0] != UNCOMPUTED {
            return *slot;
        }
        let freq_hz = native[channel];
        if resampler.prediction_channel(self.axis, Order::Linear, freq_hz, self.native_width_hz)
            == -1
        {
            *slot = NativeLegs::EMPTY;
            return *slot;
        }
        let position = (freq_hz - self.fine_start) / self.fine_increment;
        let left = (position.floor().max(0.0) as usize).min(self.points - 2);
        let p0_hz = self.fine_start + left as f64 * self.fine_increment;
        let p1_hz = self.fine_start + (left + 1) as f64 * self.fine_increment;
        let fraction = (freq_hz - p0_hz) / (p1_hz - p0_hz);
        let plane0 = (left / self.per_channel) as u32;
        let plane1 = ((left + 1) / self.per_channel) as u32;
        let mut out = NativeLegs::EMPTY;
        if self.active.contains(plane0) {
            out.push(plane0, 1.0 - fraction);
        }
        if self.active.contains(plane1) {
            out.push(plane1, fraction);
        }
        *slot = out;
        out
    }

    #[inline]
    fn merge_source(
        &mut self,
        resampler: &SpectralResampler,
        native: &[f64],
        source: SampleSource,
    ) -> Option<NativeLegs> {
        match source {
            SampleSource::Channel(channel) => Some(self.native_legs(resampler, native, channel)),
            SampleSource::Pair { left, right_factor } if right_factor <= f64::EPSILON => {
                Some(self.native_legs(resampler, native, left))
            }
            SampleSource::Pair { left, right_factor } if right_factor >= 1.0 - f64::EPSILON => {
                Some(self.native_legs(resampler, native, left + 1))
            }
            SampleSource::Pair { left, right_factor } => {
                let left_legs = self.native_legs(resampler, native, left);
                let right_legs = self.native_legs(resampler, native, left + 1);
                NativeLegs::merge(left_legs, 1.0 - right_factor, right_legs, right_factor)
            }
            SampleSource::Cubic { .. } => None,
        }
    }

    #[inline]
    fn resolve_legs(
        &mut self,
        operator: &MeasurementOperator,
        basis: crate::Basis,
        row: &NativeRow<'_>,
        placing: &mut RowPlacing,
        merged: NativeLegs,
        (frequency_hz, placement_phase, has_phase_shift): (f64, f64, bool),
    ) -> [LinearLeg; 2] {
        let mut legs = [None, None];
        let mut out_len = 0usize;
        let start = self.active.start;
        let cache = self.plane_cache.as_mut_slice();
        let cf = operator.cf();
        let geometry = operator.geometry();
        for slot in 0..2 {
            let plane = merged.planes[slot];
            if plane == NO_CELL {
                break;
            }
            let beta = merged.weights[slot];
            let entry = &mut cache[(plane - start) as usize];
            let hit = match *entry {
                PlaneState::Hit {
                    plane_hz,
                    phase,
                    cf,
                    w_positive,
                } => Some((plane_hz, phase, cf, w_positive)),
                PlaneState::OffGrid => None,
                PlaneState::Unvisited => {
                    let plane_hz = self.axis.centre_hz(plane);
                    let located =
                        locate_sample(cf, geometry, basis, row, plane, (plane_hz, None), placing)
                            .map(|(pred, _)| {
                                (plane_hz, pred.phase, pred.cf, pred.prediction_w_positive)
                            });
                    *entry = match located {
                        Some((plane_hz, phase, cf, w_positive)) => PlaneState::Hit {
                            plane_hz,
                            phase,
                            cf,
                            w_positive,
                        },
                        None => PlaneState::OffGrid,
                    };
                    located
                }
            };
            let Some((plane_hz, pred_phase, pred_cf, pred_w_pos)) = hit else {
                continue;
            };
            let freq_scale = if plane_hz == frequency_hz {
                1.0
            } else {
                plane_hz / frequency_hz
            };
            let alpha = leg_alpha(has_phase_shift, placement_phase, pred_phase, beta);
            legs[out_len] = Some((plane, freq_scale, alpha, pred_cf, pred_w_pos));
            out_len += 1;
        }
        legs
    }
}

impl SpectralResampler {
    /// Whether this resampler is a uniform, non-tabular, non-converted
    /// multi-channel linear cube whose adjacent native channels separated by
    /// at most `native_spacing_hz` can reference at most two distinct output
    /// planes per placed residual sample.
    ///
    /// Callers must still fall back to
    /// [`Work::NativeResidualGrid`](crate::Work::NativeResidualGrid) for
    /// multi-domain passes, `savemodel` prediction writers, or
    /// `KernelNormalisation::KernelSum` sets.
    #[must_use]
    pub fn supports_fused_linear_residual(&self, native_spacing_hz: f64) -> bool {
        let Sampling::Interpolated(axis, Order::Linear) = &self.sampling else {
            return false;
        };
        if axis.channels <= 1
            || self.legacy_prediction_map.is_some()
            || self.omit_terminal_plane
            || axis.reporting_axis.is_some()
            || axis.tabular.is_some()
            || !native_spacing_hz.is_finite()
            || native_spacing_hz <= 0.0
        {
            return false;
        }
        let width = axis.increment_hz.abs() / native_spacing_hz.abs();
        if !width.is_finite() {
            return false;
        }
        // With `per_channel >= 2`, one output plane's fine points span
        // `(per_channel - 1) * |Δ_out| / per_channel >= |Δ_out| / 2`, which
        // bounds `native_spacing_hz` so no adjacent native pair can straddle an
        // entire output plane and touch three distinct planes.
        // `IntegralWidths::FromBelow` lowers exact integer ratios by 1.
        let min_width = match axis.integral_widths {
            IntegralWidths::FromBelow => 3.0,
            IntegralWidths::Floor | IntegralWidths::AtCoordinatePrecision => 2.0,
        };
        width >= min_width && width.floor() >= 2.0
    }

    /// Place `row` like [`Self::place_each`], also computing up to two
    /// output-plane forward gathers for each emitted linear-cube residual
    /// sample: each `Some((plane, freq_scale, alpha, cf, prediction_w_positive))`
    /// gives `plane`, `ν_p / ν_sample`, `β_p · e^{i(φ_sample − φ_p)}`, the
    /// forward CF cell key, and `prediction_w > 0` for planes in
    /// `model_planes`.
    ///
    /// Returns `Ok(true)` when every emitted sample fits in at most two
    /// distinct output planes. Returns `Ok(false)` (emitting no sample past
    /// the offender) if the resampler is not an eligible uniform linear cube
    /// or any placed sample requires more than two distinct output planes.
    ///
    /// # Errors
    ///
    /// Any row-validation or weighting error [`Self::place_each`] returns.
    #[allow(clippy::type_complexity)]
    pub fn place_each_linear_pair(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        model_planes: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        mut sample: impl FnMut(
            Placement,
            &[Complex32],
            &[f32],
            [Option<(u32, f64, Complex32, CfKey, bool)>; 2],
        ),
    ) -> Result<bool, OperatorError> {
        let Sampling::Interpolated(axis, Order::Linear) = &self.sampling else {
            return Ok(false);
        };
        if axis.channels <= 1
            || self.legacy_prediction_map.is_some()
            || self.omit_terminal_plane
            || axis.reporting_axis.is_some()
            || axis.tabular.is_some()
        {
            return Ok(false);
        }
        let npol = operator.polarization().correlations().len();
        self.validate_row(operator, row, npol)?;
        if row.row_flag || is_autocorrelation(row) {
            return Ok(true);
        }
        let native = row.frequencies_hz;
        let single_native = native.len() == 1;
        let mut planner = if single_native {
            None
        } else {
            LinearPairPlanner::new(self, axis, native, row.selection_centres_hz, model_planes)
        };
        let mut pred_placing = RowPlacing::new(operator.cf(), operator.geometry(), row)?;
        let has_phase_shift = row.phase_shift_m != 0.0;
        let mut exceeded = false;
        let cf = operator.cf();
        let geometry = operator.geometry();
        let basis = self.basis;
        self.place_with(
            operator,
            weighting,
            row,
            (true, slots),
            |placement, values, weights, source, _scale, frequency_hz| {
                if exceeded {
                    return;
                }
                let Some(placing) = pred_placing.as_mut() else {
                    sample(placement, values, weights, [None, None]);
                    return;
                };
                if single_native {
                    let leg = model_planes
                        .contains(placement.plane)
                        .then(|| {
                            locate_sample(
                                cf,
                                geometry,
                                basis,
                                row,
                                placement.plane,
                                (frequency_hz, Some(0)),
                                placing,
                            )
                            .map(|(pred, _)| {
                                (
                                    placement.plane,
                                    1.0,
                                    Complex32::new(1.0, 0.0),
                                    pred.cf,
                                    pred.prediction_w_positive,
                                )
                            })
                        })
                        .flatten();
                    sample(placement, values, weights, [leg, None]);
                    return;
                }
                let Some(planner) = planner.as_mut() else {
                    sample(placement, values, weights, [None, None]);
                    return;
                };
                let Some(merged) = planner.merge_source(self, native, source) else {
                    exceeded = true;
                    return;
                };
                if merged.planes[0] == NO_CELL {
                    sample(placement, values, weights, [None, None]);
                    return;
                }
                let legs = planner.resolve_legs(
                    operator,
                    basis,
                    row,
                    placing,
                    merged,
                    (frequency_hz, placement.phase, has_phase_shift),
                );
                sample(placement, values, weights, legs);
            },
        )?;
        Ok(!exceeded)
    }
}
