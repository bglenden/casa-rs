// SPDX-License-Identifier: LGPL-3.0-or-later
//! VisBufferImpl2::resetWeightsUsingSigma, before every calibration apply.

use casa_core::ArrayValue;
use casa_ms::MsError;
use casa_tables::Table;

use crate::model::{CalibrationParameterFamily, CalibrationTableSummary};

use super::{
    ApplyExecutionError, FastGainPair, GainGrid, PlotWeights, correcting_gain,
    correlation_receptors, stokes_name,
};
use ndarray::{Array1, Array2, ArrayD, Axis, IxDyn, ShapeBuilder};

/// Implicit per-row weight factor when `WEIGHT_SPECTRUM` is absent.
/// Stays scalar per correlation until a channel-varying term forces expansion.
pub(super) enum ImplicitWeights {
    None,
    Uniform(Vec<f32>),
    Spectrum(ArrayD<f32>),
}

impl ImplicitWeights {
    pub(super) fn new_uniform(corr_count: usize) -> Self {
        Self::Uniform(vec![1.0_f32; corr_count])
    }

    pub(super) fn mul_uniform(&mut self, factors: &[f32]) {
        match self {
            Self::None => {}
            Self::Uniform(values) => {
                for (dst, &factor) in values.iter_mut().zip(factors) {
                    *dst *= factor;
                }
            }
            Self::Spectrum(spectrum) => {
                apply_corr_factors_array(factors, spectrum);
            }
        }
    }

    pub(super) fn mul_scalar(&mut self, factor: f32) {
        match self {
            Self::None => {}
            Self::Uniform(values) => {
                for dst in values {
                    *dst *= factor;
                }
            }
            Self::Spectrum(spectrum) => *spectrum *= factor,
        }
    }

    pub(super) fn as_spectrum_mut(&mut self, shape: &[usize]) -> Option<&mut ArrayD<f32>> {
        match self {
            Self::None => None,
            Self::Uniform(values) => {
                let channels = shape.get(1).copied().unwrap_or(0);
                let mut array = ArrayD::from_elem(IxDyn(&[values.len(), channels]).f(), 1.0_f32);
                apply_corr_factors_array(values, &mut array);
                *self = Self::Spectrum(array);
                match self {
                    Self::Spectrum(array) => Some(array),
                    _ => unreachable!(),
                }
            }
            Self::Spectrum(array) => Some(array),
        }
    }
}

fn apply_corr_factors_array(factors: &[f32], spectrum: &mut ArrayD<f32>) {
    let corr_count = factors.len();
    if corr_count == 0 {
        return;
    }
    if spectrum.ndim() == 2
        && spectrum.strides()[0] == 1
        && spectrum.shape()[0] == corr_count
        && let Some(slice) = spectrum.as_slice_memory_order_mut()
    {
        for chunk in slice.chunks_exact_mut(corr_count) {
            for (weight, &factor) in chunk.iter_mut().zip(factors) {
                *weight *= factor;
            }
        }
        return;
    }
    for (correlation, &factor) in factors.iter().enumerate() {
        spectrum
            .index_axis_mut(Axis(0), correlation)
            .mapv_inplace(|weight| weight * factor);
    }
}

pub(super) fn supports_calwt(
    summary: &CalibrationTableSummary,
    mixes_correlations: bool,
    cross_hand_phase: bool,
) -> bool {
    let subtype = summary.table_subtype.as_str();
    if super::baseline::is_subtype(subtype) || subtype == "X Mueller" {
        return false;
    }
    (summary.parameter_family == CalibrationParameterFamily::Complex
        && !mixes_correlations
        && !cross_hand_phase
        && !matches!(subtype, "GlinXph Jones" | "GlinXphf Jones"))
        || matches!(
            subtype,
            "TOpac" | "TfOpac" | "EGainCurve" | "EPowerCurve" | "B TSYS" | "G EVLASWPOW"
        )
        || crate::sd_solver::is_sky_subtype(subtype)
}

/// Calibrater uses partialMedians without takeEvenMean: an even channel count
/// takes the lower central value, not the average of the two central values.
pub(super) fn lower_median(mut values: Vec<f32>) -> f32 {
    assert!(
        !values.is_empty(),
        "weight median requires at least one channel"
    );
    let middle = (values.len() - 1) / 2;
    *values.select_nth_unstable_by(middle, f32::total_cmp).1
}

pub(super) fn from_sigma(
    mut value: ArrayValue,
    column: &str,
) -> Result<ArrayValue, ApplyExecutionError> {
    let ArrayValue::Float32(values) = &mut value else {
        return Err(ApplyExecutionError::UnsupportedParameterShape {
            path: format!("<measurement-set {column}>"),
            shape: value.shape().to_vec(),
        });
    };
    values.mapv_inplace(|sigma| if sigma > 0. { 1. / (sigma * sigma) } else { 0. });
    Ok(value)
}

pub(super) fn broadcast_spectrum(
    scalar: &ArrayValue,
    shape: &[usize],
) -> Result<ArrayValue, ApplyExecutionError> {
    match (scalar, shape) {
        (ArrayValue::Float32(values), [correlations, channels])
            if values.shape() == [*correlations] =>
        {
            Ok(ArrayValue::Float32(
                Array2::from_shape_fn((*correlations, *channels), |(correlation, _)| {
                    values[[correlation]]
                })
                .into_dyn(),
            ))
        }
        _ => Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set weight spectrum>".into(),
            shape: shape.to_vec(),
        }),
    }
}

pub(super) fn scalar_medians(
    spectrum: &ArrayValue,
    channels: Option<&[usize]>,
) -> Option<ArrayValue> {
    let ArrayValue::Float32(values) = spectrum else {
        return None;
    };
    if values.ndim() != 2 {
        return None;
    }
    let medians = values
        .axis_iter(Axis(0))
        .map(|row| {
            let selected = match channels {
                Some(channels) => channels
                    .iter()
                    .map(|&channel| row.get([channel]).copied())
                    .collect::<Option<Vec<_>>>()?,
                None => row.iter().copied().collect::<Vec<_>>(),
            };
            (!selected.is_empty()).then(|| lower_median(selected))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(ArrayValue::Float32(Array1::from_vec(medians).into_dyn()))
}

pub(super) fn has_spectrum(
    table: &Table,
    row: Option<usize>,
    column: &str,
) -> Result<bool, ApplyExecutionError> {
    if !table
        .schema()
        .is_some_and(|schema| schema.contains_column(column))
    {
        return Ok(false);
    }
    let Some(row) = row else { return Ok(false) };
    table
        .cell_accessor(row, column)
        .and_then(|cell| cell.array_shape())
        .map(|shape| shape.is_some_and(|shape| shape.iter().all(|length| *length > 0)))
        .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
            path: format!("<measurement-set {column}>"),
            source: MsError::from(source),
        })
}

#[derive(Clone, Copy)]
pub(super) struct PlotWeightColumns {
    scalar: usize,
    spectrum: Option<usize>,
    expand_sigma: bool,
}

pub(super) fn plot_weight_columns(
    table: &Table,
    first_row: Option<usize>,
    columns: &mut Vec<&str>,
    channel_weighting: bool,
) -> Result<PlotWeightColumns, ApplyExecutionError> {
    let scalar = columns.len();
    columns.push("SIGMA");
    let spectrum = if has_spectrum(table, first_row, "SIGMA_SPECTRUM")? {
        let slot = columns.len();
        columns.push("SIGMA_SPECTRUM");
        Some(slot)
    } else {
        None
    };
    let expand_sigma = channel_weighting
        && spectrum.is_none()
        && has_spectrum(table, first_row, "WEIGHT_SPECTRUM")?;
    Ok(PlotWeightColumns {
        scalar,
        spectrum,
        expand_sigma,
    })
}

impl PlotWeightColumns {
    pub(super) fn has_spectrum(self) -> bool {
        self.spectrum.is_some() || self.expand_sigma
    }

    pub(super) fn read<'a>(
        self,
        read_array: impl Fn(usize) -> Result<&'a ArrayValue, ApplyExecutionError>,
        shape: &[usize],
    ) -> Result<PlotWeights, ApplyExecutionError> {
        let read = |slot, name| from_sigma(read_array(slot)?.clone(), name);
        let scalar = read(self.scalar, "SIGMA")?;
        let spectrum = if self.expand_sigma {
            Some(broadcast_spectrum(&scalar, shape)?)
        } else {
            self.spectrum
                .map(|slot| read(slot, "SIGMA_SPECTRUM"))
                .transpose()?
        };
        Ok(PlotWeights { scalar, spectrum })
    }
}

/// Multiply every channel of each present weight spectrum by one scalar factor
/// per correlation.
pub(super) fn apply_corr_factors(
    factors: &[f32],
    weights: Option<&mut ArrayD<f32>>,
    implicit_weights: &mut ImplicitWeights,
) {
    let corr_count = factors.len();
    if corr_count == 0 {
        return;
    }
    if let Some(spectrum) = weights {
        apply_corr_factors_array(factors, spectrum);
    }
    implicit_weights.mul_uniform(factors);
}

/// Apply scalar calwt factors for a `FastGainPair` (`SwitchedPower`,
/// `GainCurve`, or `Opacity`) before pushing it onto the deferred queue.
pub(super) fn apply_fast_pair_weights(
    pair: &FastGainPair,
    ant1_swpow: Option<&super::switched_power::SwitchedPowerGrid>,
    ant2_swpow: Option<&super::switched_power::SwitchedPowerGrid>,
    correlations: &[i32],
    data_desc_id: i32,
    weights: Option<&mut ArrayD<f32>>,
    implicit_weights: &mut ImplicitWeights,
) -> Result<(), ApplyExecutionError> {
    let corr_count = correlations.len();
    let mut stack_factors = [1.0_f32; 4];
    let mut heap_factors = Vec::new();
    let factors: &mut [f32] = if corr_count <= stack_factors.len() {
        &mut stack_factors[..corr_count]
    } else {
        heap_factors.resize(corr_count, 1.0_f32);
        &mut heap_factors
    };
    match pair {
        FastGainPair::SwitchedPower { .. } => {
            let (Some(left), Some(right)) = (ant1_swpow, ant2_swpow) else {
                return Ok(());
            };
            for (corr, &code) in correlations.iter().enumerate() {
                let (r0, r1) = correlation_receptors(code).ok_or_else(|| {
                    ApplyExecutionError::UnsupportedCorrelationLayout {
                        data_desc_id,
                        correlation_types: correlations
                            .iter()
                            .map(|&code| stokes_name(code).to_string())
                            .collect(),
                    }
                })?;
                factors[corr] = left.weight_scale(r0) * right.weight_scale(r1);
            }
        }
        FastGainPair::GainCurve { ant1, ant2 } => {
            for (corr, &code) in correlations.iter().enumerate() {
                let (r0, r1) = correlation_receptors(code).ok_or_else(|| {
                    ApplyExecutionError::UnsupportedCorrelationLayout {
                        data_desc_id,
                        correlation_types: correlations
                            .iter()
                            .map(|&code| stokes_name(code).to_string())
                            .collect(),
                    }
                })?;
                let (v1, _) = ant1.correcting_value(r0);
                let (v2, _) = ant2.correcting_value(r1);
                factors[corr] = v1 * v1 * v2 * v2;
            }
        }
        FastGainPair::Opacity { denom, .. } => {
            let factor = denom.norm_sqr();
            factors.fill(factor);
        }
        FastGainPair::Complex(_, _) => return Ok(()),
    }
    apply_corr_factors(factors, weights, implicit_weights);
    Ok(())
}

/// Single-channel diagonal gains have one weight factor per correlation.
/// Apply it over the spectrum without sampling the antenna gains per bin.
/// EPowerCurve uses zero weight for a noninvertible receptor, even though
/// its Jones correction still applies any usable gain from the other antenna.
pub(super) fn apply_scalar_pair(
    first: &GainGrid,
    second: &GainGrid,
    correlations: &[i32],
    data_desc_id: i32,
    zero_weight_for_invalid_gain: bool,
    weights: Option<&mut ArrayD<f32>>,
    implicit_weights: &mut ImplicitWeights,
) -> Result<(), ApplyExecutionError> {
    let corr_count = correlations.len();
    let mut stack_factors = [0.0_f32; 4];
    let mut heap_factors = Vec::new();
    let factors: &mut [f32] = if corr_count <= stack_factors.len() {
        &mut stack_factors[..corr_count]
    } else {
        heap_factors.resize(corr_count, 0.0_f32);
        &mut heap_factors
    };
    for (correlation, &code) in correlations.iter().enumerate() {
        let (left, right) = correlation_receptors(code).ok_or_else(|| {
            ApplyExecutionError::UnsupportedCorrelationLayout {
                data_desc_id,
                correlation_types: correlations
                    .iter()
                    .map(|&code| stokes_name(code).to_string())
                    .collect(),
            }
        })?;
        let left = left.min(first.receptor_count.saturating_sub(1));
        let right = right.min(second.receptor_count.saturating_sub(1));
        let (left, left_invalid) = correcting_gain(first.value_at(left, 0), first.flag_at(left, 0));
        let (right, right_invalid) =
            correcting_gain(second.value_at(right, 0), second.flag_at(right, 0));
        factors[correlation] = if zero_weight_for_invalid_gain && (left_invalid || right_invalid) {
            0.0
        } else {
            left.norm_sqr() * right.norm_sqr()
        };
    }
    apply_corr_factors(factors, weights, implicit_weights);
    Ok(())
}
