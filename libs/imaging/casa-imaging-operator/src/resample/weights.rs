// SPDX-License-Identifier: LGPL-3.0-or-later
//! Imaging-weight lookup, per-row caching, and field-ordered cube weight evaluation.

use std::sync::atomic::{AtomicU32, Ordering};

use super::{Source, SpectralAxis, is_autocorrelation};
use crate::error::OperatorError;
use crate::operator::MeasurementOperator;
use crate::sample::{CfKey, Placement};
use crate::weighting::{DensityCellRule, DensityUv, SPEED_OF_LIGHT_M_PER_S, WeightingGeneration};

use super::{NativeRow, SpectralResampler};

/// Per-row imaging weights supplied to [`SpectralResampler::place_each`] and
/// [`SpectralResampler::place_each_sourced`].
#[derive(Clone, Copy, Debug)]
pub enum WeightSlots<'a> {
    /// Cached weights of a directly sampled row across major-cycle passes,
    /// one slot per native channel holding the weight's `f32` bits, zero for
    /// a sample the pass skips (flagged, off the grid, or weighing nothing).
    ///
    /// A pass over empty slots weighs every sample and keeps its weight; a
    /// pass over `filled` ones reads the weight in place of the flag test and
    /// the density lookup.
    DirectCache {
        /// The row's slots, one per native channel.
        slots: &'a [AtomicU32],
        /// Whether an earlier pass filled them.
        filled: bool,
    },
    /// Precomputed imaging weights of one row's native channels from a
    /// field-ordered per-channel cube density pass (#1085).
    StoredCube(&'a [f32]),
}

/// Sentinel stored in a cube-density [`WeightSlots::DirectCache`] slot when a
/// visited channel evaluated to a non-positive imaging weight, distinguishing
/// a computed zero from an unvisited slot (`0`).
pub(super) const ZERO_WEIGHT_BITS: u32 = (-0.0_f32).to_bits();

impl WeightSlots<'_> {
    pub(super) fn cached_weight(self, channel: usize) -> Option<f32> {
        match self {
            Self::DirectCache {
                slots,
                filled: true,
            } => Some(f32::from_bits(slots[channel].load(Ordering::Relaxed))),
            Self::DirectCache { filled: false, .. } | Self::StoredCube(_) => None,
        }
    }

    pub(super) fn keep_cached(self, channel: usize, weight: f32) {
        if let Self::DirectCache {
            slots,
            filled: false,
        } = self
            && weight > 0.0
        {
            slots[channel].store(weight.to_bits(), Ordering::Relaxed);
        }
    }

    /// Cached per-native-channel weight for a cube-density pass; `None` when
    /// unfilled or when pass 1 did not visit `channel` (`0`).
    pub(super) fn cached_cube_weight(self, channel: usize) -> Option<f32> {
        match self {
            Self::DirectCache {
                slots,
                filled: true,
            } => match slots[channel].load(Ordering::Relaxed) {
                0 => None,
                ZERO_WEIGHT_BITS => Some(0.0),
                bits => Some(f32::from_bits(bits)),
            },
            Self::DirectCache { filled: false, .. } | Self::StoredCube(_) => None,
        }
    }

    /// Record a cube-density channel weight during an unfilled pass, encoding
    /// non-positive weights as [`ZERO_WEIGHT_BITS`] so filled passes do not
    /// recompute them.
    pub(super) fn keep_cached_cube(self, channel: usize, weight: f32) {
        if let Self::DirectCache {
            slots,
            filled: false,
        } = self
        {
            let bits = if weight > 0.0 {
                weight.to_bits()
            } else {
                ZERO_WEIGHT_BITS
            };
            slots[channel].store(bits, Ordering::Relaxed);
        }
    }
}

/// Evaluates a row's per-native-channel imaging weights against a single-field
/// cube density grid so the weights can be kept without retaining every
/// field's density cube (#1085).
#[derive(Clone, Debug, PartialEq)]
pub struct CubeWeightEvaluator {
    density_axis: SpectralAxis,
    density_wavelength_scale: f64,
    rest_aw_density: bool,
}

impl CubeWeightEvaluator {
    pub(super) fn new(
        density_axis: SpectralAxis,
        density_wavelength_scale: f64,
        rest_aw_density: bool,
    ) -> Self {
        Self {
            density_axis,
            density_wavelength_scale,
            rest_aw_density,
        }
    }

    /// Fill `out` with one `f32` imaging weight per native channel of `row`,
    /// evaluated against `weighting`'s cube density grid.
    ///
    /// Row-flagged rows and autocorrelations receive zeros.
    pub fn evaluate_row(
        &self,
        resampler: &SpectralResampler,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        out: &mut [f32],
    ) -> Result<(), OperatorError> {
        let npol = operator.polarization().correlations().len();
        resampler.validate_row(operator, row, npol)?;
        if out.len() != row.frequencies_hz.len() {
            return Err(OperatorError::Weighting {
                reason: "cube weight output slice must match row channels",
            });
        }
        match weighting {
            WeightingGeneration::Density { grid, .. }
                if grid.shape().rule == DensityCellRule::Cube => {}
            _ => {
                return Err(OperatorError::Weighting {
                    reason: "cube weight evaluator requires a cube density weighting generation",
                });
            }
        }
        if row.row_flag || is_autocorrelation(row) {
            out.fill(0.0);
            return Ok(());
        }
        for (channel, slot) in out.iter_mut().enumerate() {
            *slot = if channel_flagged(row, npol, channel) {
                0.0
            } else {
                cube_channel_weight(
                    weighting,
                    row,
                    npol,
                    channel,
                    &self.density_axis,
                    (self.density_wavelength_scale, self.rest_aw_density),
                )
            };
        }
        Ok(())
    }
}

/// Which native channel supplies the imaging weight of `source` under a
/// per-channel cube density (`BriggsCubeWeightor` takes the nearer channel).
pub(super) fn cube_source_channel(source: Source) -> usize {
    match source {
        Source::Channel(channel) => channel,
        Source::Pair { left, right_factor }
        | Source::Cubic {
            left, right_factor, ..
        } => {
            if right_factor > 0.5 {
                left + 1
            } else {
                left
            }
        }
    }
}

/// Whether any selected correlation of `channel` of `row` is flagged.
pub(super) fn channel_flagged(row: &NativeRow<'_>, npol: usize, channel: usize) -> bool {
    row.flags.channel_any_flagged(npol, channel)
}

/// `Σ factor · weight(channel)` over a cubic stencil, where a flagged
/// channel weighs nothing: CASA interpolates the imaging weights
/// `VisImagingWeight` gave each channel, zero where it is flagged
/// (`weightNatural` and its kin).
fn cubic_weight(
    row: &NativeRow<'_>,
    npol: usize,
    stencil: super::stencil::Stencil,
    weight: impl Fn(usize) -> f32,
) -> f32 {
    stencil
        .terms()
        .filter(|(channel, _)| !channel_flagged(row, npol, *channel))
        .map(|(channel, factor)| f64::from(weight(channel)) * factor)
        .sum::<f64>() as f32
}

/// The unpolarized input weight of a density sample whose flags were
/// tested: its channel's, for an interpolated pair the linear
/// interpolation of the two channels', taking one end's own at that end,
/// and for a cubic sample the cubic of its stencil's ([`cubic_weight`]).
pub(super) fn unflagged_weight(row: &NativeRow<'_>, npol: usize, source: Source) -> Option<f32> {
    let weight = |channel| unpolarized_weight(row, npol, channel);
    let weight = match source {
        Source::Cubic { stencil, .. } => cubic_weight(row, npol, stencil, weight),
        Source::Channel(channel) => weight(channel),
        Source::Pair { left, right_factor } if right_factor <= f64::EPSILON => weight(left),
        Source::Pair { left, right_factor } if right_factor >= 1.0 - f64::EPSILON => {
            weight(left + 1)
        }
        Source::Pair { left, right_factor } => {
            let (low, high) = (weight(left), weight(left + 1));
            low + (high - low) * right_factor as f32
        }
    };
    (weight.is_finite() && weight > 0.0).then_some(weight)
}

/// CASA's unpolarized input weight `(w_first + w_last)/2` of a native channel
/// (`w_0` directly for single-polarization, uniform, or per-channel weights to
/// avoid `(w + w) * 0.5` overflow).
fn unpolarized_weight(row: &NativeRow<'_>, npol: usize, channel: usize) -> f32 {
    row.weights.unpolarized_channel(npol, channel)
}

/// Cube density imaging weight of one native `channel` on `density_axis`.
pub(super) fn cube_channel_weight(
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    channel: usize,
    density_axis: &SpectralAxis,
    ctx: (f64, bool),
) -> f32 {
    let input = unpolarized_weight(row, npol, channel);
    if !input.is_finite() {
        return 0.0;
    }
    let density_plane = density_axis.nearest_channel(row.frequencies_hz[channel]);
    cube_channel_weight_with_plane(weighting, row, channel, input, density_plane, ctx)
}

/// Cube density imaging weight of one native `channel` given its precomputed
/// `density_plane` on the padded density axis (avoiding a redundant
/// `nearest_channel` lookup when the caller already computed it).
pub(super) fn cube_channel_weight_with_plane(
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    channel: usize,
    input: f32,
    density_plane: Option<u32>,
    (density_wavelength_scale, rest_aw_density): (f64, bool),
) -> f32 {
    if !input.is_finite() {
        return 0.0;
    }
    let Some(plane) =
        density_plane.and_then(|plane| weighting.density_plane(plane, row.context.field))
    else {
        return 0.0;
    };
    let frequency_hz = row.frequencies_hz[channel];
    let scale = frequency_hz / SPEED_OF_LIGHT_M_PER_S;
    let uvw_m = row.uvw_m;
    let native = Placement {
        u: uvw_m[0] * scale,
        v: uvw_m[1] * scale,
        w: 0.0,
        prediction_w_positive: false,
        phase: 0.0,
        plane,
        spectral: 0.0,
        cf: CfKey::default(),
        gradient: [0.0, 0.0],
    };
    let density_uv = if rest_aw_density {
        DensityUv::casa(
            row.context.original_uvw_m.unwrap_or(uvw_m),
            frequency_hz * row.context.native_frequency_ratio,
        )
    } else if density_wavelength_scale != 1.0 {
        DensityUv::casa(
            uvw_m.map(|metres| metres / density_wavelength_scale),
            frequency_hz * density_wavelength_scale,
        )
    } else {
        DensityUv::casa(uvw_m, frequency_hz)
    };
    weighting.imaging_weight(&native, density_uv, input)
}

/// CASA's unpolarized input weight `(w_first + w_last)/2` of a native channel.
pub(super) fn unpolarized_channel_weight(row: &NativeRow<'_>, npol: usize, channel: usize) -> f32 {
    unpolarized_weight(row, npol, channel)
}

/// The imaging weight of an unflagged sample at `placement`.
pub(super) fn sample_weight(
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    source: Source,
    placement: &Placement,
    density_axis: Option<&SpectralAxis>,
    (density_wavelength_scale, rest_aw_density): (f64, bool),
) -> f32 {
    if let Some(axis) = density_axis {
        return cube_channel_weight(
            weighting,
            row,
            npol,
            cube_source_channel(source),
            axis,
            (density_wavelength_scale, rest_aw_density),
        );
    }
    let channel_weight = |channel: usize| {
        let input = unpolarized_weight(row, npol, channel);
        if !input.is_finite() {
            return 0.0;
        }
        let frequency_hz = row.frequencies_hz[channel];
        let Some(plane) = weighting.density_plane(placement.plane, row.context.field) else {
            return 0.0;
        };
        let scale = frequency_hz / SPEED_OF_LIGHT_M_PER_S;
        let uvw_m = row.context.original_uvw_m.unwrap_or(row.uvw_m);
        let native = Placement {
            u: uvw_m[0] * scale,
            v: uvw_m[1] * scale,
            plane,
            ..*placement
        };
        let density_uv = DensityUv::casa(uvw_m, frequency_hz);
        weighting.imaging_weight(&native, density_uv, input)
    };
    match source {
        Source::Cubic { stencil, .. } => cubic_weight(row, npol, stencil, channel_weight),
        Source::Pair { left, right_factor } => {
            if right_factor <= f64::EPSILON {
                channel_weight(left)
            } else if right_factor >= 1.0 - f64::EPSILON {
                channel_weight(left + 1)
            } else {
                let (low, high) = (channel_weight(left), channel_weight(left + 1));
                low + (high - low) * right_factor as f32
            }
        }
        Source::Channel(channel) => channel_weight(channel),
    }
}
