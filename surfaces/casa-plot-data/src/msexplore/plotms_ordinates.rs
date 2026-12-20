// SPDX-License-Identifier: LGPL-3.0-or-later
//! Share selected visibility cells and channel-bin samples between plot axes.

use std::collections::HashSet;

use casa_core::{Complex32, Complex64};
use ndarray::ArrayView2;

use super::MsAxis;
use super::plotms_time_baselines::Integration;
use super::{
    ChannelBin, ComplexGrid, FloatGrid, MsAverageSpec, MsDataColumn, MsPlotSpec, MsScatterSeries,
    PlotMsInput, PreparedSelectedDataSource, VisibilityBinSamples, VisibilityColumnProjection,
    check_grid_shapes, collect_bin_samples_into, column_axis_name, compute_visibility_math,
    scatter_series_identity, weighted_visibility_mean,
};
use casa_ms::MeasurementSet;
use casa_ms::selection::ChannelRange;
use casa_ms::subtables::data_description::MsDataDescription;
use casa_mstransform::{
    WeightKind, centered_time_and_interval, sigma_from_weight, weight_from_sigma,
};

pub(super) struct VisibilityColumns<'a> {
    sources: Vec<(MsDataColumn, PreparedSelectedDataSource<'a>)>,
    axes: Vec<Option<usize>>,
    project_after_average: bool,
}

impl<'a> VisibilityColumns<'a> {
    pub(super) fn prepare(
        ms: &'a MeasurementSet,
        spec: &MsPlotSpec,
        rows: &[usize],
        input: Option<&PlotMsInput<'a>>,
    ) -> Result<Self, String> {
        let primary = spec.data_column;
        let x = input
            .and_then(|input| input.x_data_column)
            .unwrap_or(primary);
        let secondary = input
            .and_then(|input| input.secondary_y_data_column)
            .unwrap_or(primary);
        let additional = input.map_or(&[][..], |input| input.additional_ordinates);
        let kinds = std::iter::once(spec.x_axis).chain(spec.y_axes.iter().copied());
        let columns = [x, primary, secondary]
            .into_iter()
            .chain(additional.iter().map(|&(_, column)| column));
        let mut sources = Vec::new();
        let mut axes = Vec::with_capacity(spec.y_axes.len() + 1);
        for (axis, column) in kinds.zip(columns) {
            if !axis.is_visibility_math() {
                axes.push(None);
                continue;
            }
            let index = match sources.iter().position(|(existing, _)| *existing == column) {
                Some(index) => index,
                None => {
                    let index = sources.len();
                    sources.push((
                        column,
                        PreparedSelectedDataSource::new(ms, column, rows, input)?,
                    ));
                    index
                }
            };
            axes.push(Some(index));
        }
        Ok(Self {
            sources,
            axes,
            project_after_average: spec.averaging.avgchannel.is_some_and(|width| width > 1)
                || input.is_some_and(|input| input.extended_derived),
        })
    }

    pub(super) fn column(&self, ordinate: usize) -> Option<MsDataColumn> {
        self.column_on_axis(ordinate + 1)
    }

    pub(super) fn column_on_axis(&self, axis: usize) -> Option<MsDataColumn> {
        self.axes[axis].map(|index| self.sources[index].0)
    }

    pub(super) fn projection_axis(&self, index: usize, axis: MsAxis) -> MsAxis {
        if axis == MsAxis::Amplitude
            && self.axes[index].is_some_and(|source| {
                matches!(&self.sources[source].1, PreparedSelectedDataSource::Single(column)
                    if column.column == "FLOAT_DATA")
            })
        {
            MsAxis::Real
        } else {
            axis
        }
    }

    pub(super) fn grid<'b>(
        &self,
        axis: usize,
        grids: &'b [ComplexGrid],
    ) -> Option<&'b ComplexGrid> {
        self.axes[axis].map(|index| &grids[index])
    }

    pub(super) fn series_identity(
        &self,
        spec: &MsPlotSpec,
        ordinate: usize,
        group_key: &str,
        group_label: &str,
    ) -> (String, String, String) {
        let axis = spec.y_axes[ordinate];
        let (key, label, color) =
            scatter_series_identity(axis, spec.y_axes.len() > 1, group_key, group_label);
        if spec.y_axes.len() <= 2 && spec.secondary_y_axis() != Some(spec.y_axis()) {
            return (key, label, color);
        }
        let column = self.column(ordinate).unwrap_or(spec.data_column);
        let label = column_axis_name(axis, column);
        let label = if group_key == "all" {
            label
        } else {
            format!("{label} · {group_label}")
        };
        (
            format!("{ordinate}::{key}"),
            label,
            format!("{ordinate}::{color}"),
        )
    }

    pub(super) fn read_row(
        &self,
        row: usize,
        project: bool,
        grids: &mut Vec<ComplexGrid>,
    ) -> Result<(), String> {
        grids.clear();
        for (_, source) in &self.sources {
            let grid = source.row(row, project, self.project_after_average)?;
            if let Some(first) = grids.first() {
                check_grid_shapes(first, &grid)?;
            }
            grids.push(grid);
        }
        Ok(())
    }

    pub(super) fn buffers(&self) -> Vec<BinBuffer> {
        (0..self.sources.len())
            .map(|_| BinBuffer::default())
            .collect()
    }

    pub(super) fn column_weights<'b>(
        &self,
        axis_weights: impl IntoIterator<Item = Option<&'b FloatGrid>>,
    ) -> Vec<Option<&'b FloatGrid>> {
        let mut weights = Vec::new();
        for (index, spectrum) in self.axes.iter().copied().zip(axis_weights) {
            if let (Some(index), Some(spectrum)) = (index, spectrum) {
                if weights.is_empty() {
                    weights.resize(self.sources.len(), None);
                }
                weights[index] = Some(spectrum);
            }
        }
        weights
    }

    pub(super) fn samples<'b>(
        &self,
        axis: usize,
        grids: &[ComplexGrid],
        buffers: &'b [BinBuffer],
        zero_invalid_weight: bool,
    ) -> VisibilityBinSamples<'b> {
        self.axes[axis].map_or_else(VisibilityBinSamples::default, |index| {
            let buffer = &buffers[index];
            VisibilityBinSamples {
                values: &buffer.values,
                weights: &buffer.weights,
                projection: buffer.projection,
                signed_amplitude: grids[index].signed_amplitude,
                zero_invalid_weight,
            }
        })
    }
}

#[derive(Default)]
pub(super) struct BinBuffer {
    values: Vec<Complex64>,
    weights: Vec<f64>,
    projection: Option<(VisibilityColumnProjection, [Complex64; 2])>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BinSampleMask {
    Clear,
    IncludeFlagged,
    FlaggedAverage,
}

impl BinBuffer {
    pub(super) fn collect(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        weight: Option<&FloatGrid>,
        corr: usize,
        bin: &ChannelBin,
        mask: BinSampleMask,
    ) {
        self.weights.clear();
        self.projection = None;
        collect_bin_samples_into(
            grid,
            flags,
            corr,
            bin,
            mask,
            weight.map(|spectrum| (spectrum, &mut self.weights)),
            &mut self.values,
        );
        let Some((projection, model)) = grid.model.as_ref() else {
            return;
        };
        if let Some(&observed) = self.values.first() {
            debug_assert_eq!(bin.channels().count(), 1);
            self.projection = Some((
                *projection,
                [observed, model[corr * grid.chan_count + bin.start]],
            ));
        }
    }

    pub(super) fn collect_channel_average(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        spectra: [Option<&FloatGrid>; 2],
        corr: usize,
        bin: &ChannelBin,
        include_flagged: bool,
    ) {
        self.values.clear();
        self.weights.clear();
        self.projection = None;
        if let Some((projection, operands)) =
            channel_averaged_grid(grid, flags, spectra, corr, bin, include_flagged)
        {
            if let Some(projection) = projection {
                self.projection = Some((projection, operands));
            } else {
                self.values.push(operands[0]);
            }
        }
    }

    pub(super) fn normalize_vector_average(&mut self) {
        let Some(average) = vector_mean(&self.values, &self.weights) else {
            return;
        };
        self.values[0] = average;
        self.values.truncate(1);
        self.weights.clear();
    }
}

fn channel_averaged_grid(
    grid: &ComplexGrid,
    flags: &ArrayView2<'_, bool>,
    spectra: [Option<&FloatGrid>; 2],
    corr: usize,
    bin: &ChannelBin,
    include_flagged: bool,
) -> Option<(Option<VisibilityColumnProjection>, [Complex64; 2])> {
    if let Some((projection, model)) = grid.model.as_ref() {
        let operands = channel_averaged_operands(
            [grid.values.as_slice(), model.as_slice()],
            grid.chan_count,
            flags,
            spectra,
            corr,
            bin,
            include_flagged,
        )?;
        Some((Some(*projection), operands))
    } else {
        let [value] = channel_averaged_operands(
            [grid.values.as_slice()],
            grid.chan_count,
            flags,
            [spectra[0]],
            corr,
            bin,
            include_flagged,
        )?;
        Some((None, [value, Complex64::default()]))
    }
}

fn channel_averaged_operands<const N: usize>(
    inputs: [&[Complex64]; N],
    channel_count: usize,
    flags: &ArrayView2<'_, bool>,
    spectra: [Option<&FloatGrid>; N],
    corr: usize,
    bin: &ChannelBin,
    include_flagged: bool,
) -> Option<[Complex64; N]> {
    let mut sums = [Complex32::new(0.0, 0.0); N];
    let mut total_weights = [0.0_f32; N];
    let mut sample_count = 0_usize;
    for channel in bin.channels() {
        if channel >= channel_count || !include_flagged && flags[(corr, channel)] {
            continue;
        }
        let index = corr * channel_count + channel;
        // The channel iterator accumulates the selected flag class in
        // Complex32, including nonfinite values.
        for operand in 0..N {
            let value = inputs[operand][index];
            let weight = spectra[operand].map_or(1.0, |weights| weights.values[index] as f32);
            sums[operand] += Complex32::new(value.re as f32, value.im as f32) * weight;
            total_weights[operand] += weight;
        }
        sample_count += 1;
    }
    if sample_count == 0 {
        return None;
    }
    Some(std::array::from_fn(|operand| {
        let normalization = if spectra[operand].is_some() {
            total_weights[operand]
        } else {
            sample_count as f32
        };
        channel_visibility_mean(sums[operand], normalization, spectra[operand].is_some())
    }))
}

pub(super) fn channel_visibility_mean(
    sum: Complex32,
    normalization: f32,
    weighted: bool,
) -> Complex64 {
    let valid_weight = has_channel_weight(normalization);
    let mut mean = if valid_weight {
        sum / normalization
    } else {
        Complex32::default()
    };
    // CASA divides a weighted complex sum by a complex normalization.
    // A nonfinite component affects its finite partner even for a real weight.
    if weighted && valid_weight && normalization.is_finite() {
        if sum.re.is_finite() && !sum.im.is_finite() {
            mean.re = f32::NAN;
        } else if sum.im.is_finite() && !sum.re.is_finite() {
            mean.im = f32::NAN;
        }
    }
    Complex64::new(f64::from(mean.re), f64::from(mean.im))
}

fn has_channel_weight(weight: f32) -> bool {
    // Compare the signed real sum directly. Squaring it can erase a finite
    // nonzero normalization in the CASA complex-weight kernel.
    weight != 0.0 && !weight.is_nan()
}

fn vector_mean(values: &[Complex64], weights: &[f64]) -> Option<Complex64> {
    if values.is_empty() {
        return None;
    }
    if weights.is_empty() {
        return Some(values.iter().copied().sum::<Complex64>() / values.len() as f64);
    }
    let total = weights.iter().sum::<f64>();
    Some(if total > 0.0 {
        weighted_visibility_mean(values, weights, total)
    } else {
        Complex64::new(0.0, 0.0)
    })
}

#[derive(Debug, Default)]
pub(super) struct AveragedVisibility(VisibilitySamples);

#[derive(Debug, Clone, Copy, Default)]
struct WeightedVisibilityStats {
    count: usize,
    weight_sum: f64,
    weighted_sum: Complex64,
    unweighted_sum: Complex64,
    weighted_amp_sum: f64,
    unweighted_amp_sum: f64,
    weighted_sin_sum: f64,
    weighted_cos_sum: f64,
    unweighted_sin_sum: f64,
    unweighted_cos_sum: f64,
}

impl WeightedVisibilityStats {
    fn push(&mut self, value: Complex64, weight: f64) {
        let angle = value.arg();
        let amp = value.norm();
        let (sin, cos) = angle.sin_cos();
        self.count += 1;
        self.weight_sum += weight;
        self.weighted_sum += value * weight;
        self.unweighted_sum += value;
        self.weighted_amp_sum += amp * weight;
        self.unweighted_amp_sum += amp;
        self.weighted_sin_sum += sin * weight;
        self.weighted_cos_sum += cos * weight;
        self.unweighted_sin_sum += sin;
        self.unweighted_cos_sum += cos;
    }

    fn vector_mean(&self) -> Option<Complex64> {
        if self.count == 0 {
            return None;
        }
        Some(if self.weight_sum > 0.0 {
            self.weighted_sum / self.weight_sum
        } else {
            Complex64::new(0.0, 0.0)
        })
    }

    fn project(
        &self,
        axis: MsAxis,
        scalar_average: bool,
        zero_invalid_weight: bool,
    ) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        if zero_invalid_weight && (self.weight_sum <= 0.0 || self.weight_sum.is_nan()) {
            return Some(0.0);
        }
        if self.weight_sum <= 0.0 {
            return if scalar_average {
                match axis {
                    MsAxis::Amplitude => Some(self.unweighted_amp_sum / self.count as f64),
                    MsAxis::Phase => Some(
                        self.unweighted_sin_sum
                            .atan2(self.unweighted_cos_sum)
                            .to_degrees(),
                    ),
                    MsAxis::Real => Some(self.unweighted_sum.re / self.count as f64),
                    MsAxis::Imaginary => Some(self.unweighted_sum.im / self.count as f64),
                    _ => None,
                }
            } else {
                let average = self.unweighted_sum / self.count as f64;
                match axis {
                    MsAxis::Amplitude => Some(average.norm()),
                    MsAxis::Phase => Some(average.arg().to_degrees()),
                    MsAxis::Real => Some(average.re),
                    MsAxis::Imaginary => Some(average.im),
                    _ => None,
                }
            };
        }
        if scalar_average {
            match axis {
                MsAxis::Amplitude => Some(self.weighted_amp_sum / self.weight_sum),
                MsAxis::Phase => Some(
                    self.weighted_sin_sum
                        .atan2(self.weighted_cos_sum)
                        .to_degrees(),
                ),
                MsAxis::Real => Some(self.weighted_sum.re / self.weight_sum),
                MsAxis::Imaginary => Some(self.weighted_sum.im / self.weight_sum),
                _ => None,
            }
        } else {
            let average = self.weighted_sum / self.weight_sum;
            match axis {
                MsAxis::Amplitude => Some(average.norm()),
                MsAxis::Phase => Some(average.arg().to_degrees()),
                MsAxis::Real => Some(average.re),
                MsAxis::Imaginary => Some(average.im),
                _ => None,
            }
        }
    }
}

#[derive(Debug)]
enum VisibilitySamples {
    Weighted(WeightedVisibilityStats),
    ChannelMeans(Vec<ChannelVisibilityMean>),
    TimeProjection(TimeProjection),
    TimeChannelProjection(TimeChannelProjection),
}

impl Default for VisibilitySamples {
    fn default() -> Self {
        Self::Weighted(WeightedVisibilityStats::default())
    }
}

#[derive(Clone, Debug, Default)]
struct ChannelVisibilityMean {
    sum: Complex64,
    samples: usize,
}

#[derive(Clone, Debug)]
pub(super) struct TimeProjection {
    projection: Option<VisibilityColumnProjection>,
    weighted_sums: [Complex32; 2],
    total_weights: [f32; 2],
}

#[derive(Clone, Copy)]
pub(super) struct TransformedVectorSample {
    visibility: Complex32,
    model: Option<(VisibilityColumnProjection, Complex32)>,
    pub(super) channel_weight: Option<f32>,
}

impl TimeProjection {
    pub(super) fn channel_sample(
        grid: &ComplexGrid,
        spectra: [Option<&FloatGrid>; 2],
        corr: usize,
        channel: usize,
    ) -> Self {
        let index = corr * grid.chan_count + channel;
        let (projection, model_value) = grid
            .model
            .as_ref()
            .map_or((None, Complex64::default()), |(projection, model)| {
                (Some(*projection), model[index])
            });
        // DATA uses inverse variance. MODEL_DATA uses calibrated weights if the
        // iterator reads CORRECTED_DATA, and observed weights otherwise.
        let total_weights =
            spectra.map(|spectrum| spectrum.map_or(1.0, |grid| grid.values[index] as f32));
        let values = [grid.values[index], model_value];
        let weighted_sums = std::array::from_fn(|operand| {
            let value = values[operand];
            Complex32::new(value.re as f32, value.im as f32) * total_weights[operand]
        });
        Self {
            projection,
            weighted_sums,
            total_weights,
        }
    }

    pub(super) fn from_sample(value: Complex32, weight: f32) -> Self {
        Self {
            projection: None,
            weighted_sums: [value * weight, Complex32::default()],
            total_weights: [weight, 0.0],
        }
    }

    pub(super) fn from_operands(
        projection: Option<VisibilityColumnProjection>,
        value: Complex32,
        weight: f32,
        model: Complex32,
        model_weight: f32,
    ) -> Self {
        Self {
            projection,
            weighted_sums: [value * weight, model * model_weight],
            total_weights: [weight, model_weight],
        }
    }

    pub(super) fn accumulate(&mut self, sample: Self) {
        for (operand, value) in sample.weighted_sums.into_iter().enumerate() {
            self.weighted_sums[operand] += value;
            self.total_weights[operand] += sample.total_weights[operand];
        }
    }

    fn time_mean(&self, operand: usize) -> Complex32 {
        let sum = self.weighted_sums[operand];
        let weight = self.total_weights[operand];
        // AveragingTvi2 keeps the accumulated value for a nonpositive weight.
        if weight > 0.0 { sum / weight } else { sum }
    }

    pub(super) fn project(&self, axis: MsAxis) -> Option<f64> {
        self.project_after_shift(axis, None)
    }

    fn project_after_shift(&self, axis: MsAxis, phase: Option<Complex32>) -> Option<f64> {
        let means = std::array::from_fn(|operand| {
            let mean = self.time_mean(operand);
            let mean = phase.map_or(mean, |phase| phase * mean);
            Complex64::new(f64::from(mean.re), f64::from(mean.im))
        });
        self.project_operands(axis, means)
    }

    fn project_scalar(&self, axis: MsAxis) -> Option<f64> {
        use VisibilityColumnProjection::{
            ScalarRatio, ScalarResidual, VectorRatio, VectorResidual,
        };

        let visibility = self.time_mean(0);
        let model = self.time_mean(1);
        let projected = match self.projection {
            None => visibility,
            Some(VectorResidual | ScalarResidual) => visibility - model,
            Some(VectorRatio) => {
                let widen =
                    |value: Complex32| Complex64::new(f64::from(value.re), f64::from(value.im));
                let ratio =
                    VisibilityColumnProjection::complex_quotient(widen(visibility), widen(model));
                Complex32::new(ratio.re as f32, ratio.im as f32)
            }
            // CASA divides the packed amplitude and phase components for these
            // axes. Its scalar ratio uses their differences for Real and Imaginary.
            Some(ScalarRatio) if matches!(axis, MsAxis::Amplitude | MsAxis::Phase) => {
                Complex32::new(visibility.re / model.re, visibility.im / model.im)
            }
            Some(ScalarRatio) => visibility - model,
        };
        Some(f64::from(match axis {
            MsAxis::Amplitude | MsAxis::Real => projected.re,
            MsAxis::Phase => VisibilityColumnProjection::float_phase_degrees(projected.im),
            MsAxis::Imaginary => projected.im,
            _ => return None,
        }))
    }

    fn project_operands(&self, axis: MsAxis, means: [Complex64; 2]) -> Option<f64> {
        match self.projection {
            Some(projection) => projection.axis_value(axis, means, true),
            None => Some(VisibilityColumnProjection::vector_axis_value(
                axis, means[0],
            )),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct VectorTimeWeights<'a> {
    pub(super) spectra: [Option<&'a FloatGrid>; 2],
    pub(super) observed_operands: [bool; 2],
    pub(super) primary: Option<(&'a FloatGrid, WeightKind)>,
    pub(super) equal_channel_means: bool,
}

pub(super) struct ScalarTimeSample<'a> {
    pub(super) row_weight: f64,
    pub(super) channel_spectra: Option<[Option<&'a FloatGrid>; 2]>,
    pub(super) conjugate: bool,
    pub(super) preserve_float_sign: bool,
}

#[derive(Clone, Debug)]
struct TimeChannelSample {
    operands: TimeProjection,
    primary_weight: f32,
}

#[derive(Debug)]
struct TimeChannelProjection {
    channels: Vec<Option<TimeChannelSample>>,
    observed_operands: [bool; 2],
    primary_is_observed: bool,
    equal_channel_means: bool,
}

impl TimeChannelProjection {
    fn project(&self, axis: MsAxis) -> Option<f64> {
        let (operands, means, _) = self.means_and_weight()?;
        operands.project_operands(axis, means)
    }

    fn means_and_weight(&self) -> Option<(&TimeProjection, [Complex64; 2], f32)> {
        let mut usable = self.channels.iter().flatten();
        let first = usable.next()?;
        let mut sums = [Complex32::default(); 2];
        let mut totals = [0.0_f32; 2];
        let mut visibility_weight = 0.0_f32;
        let mut spectrum_weight = 0.0_f32;
        // The channel transform receives normalized Float means and the time
        // stage's spectra, including the observed weight-to-sigma round trip.
        for channel in std::iter::once(first).chain(usable) {
            visibility_weight +=
                channel_weight_after_time(channel.primary_weight, self.primary_is_observed);
            // The output WEIGHT_SPECTRUM sums the original time weights.
            spectrum_weight += channel.primary_weight;
            for (operand, sum) in sums.iter_mut().enumerate() {
                let weight = if self.equal_channel_means {
                    1.0
                } else {
                    channel_weight_after_time(
                        channel.operands.total_weights[operand],
                        self.observed_operands[operand],
                    )
                };
                *sum += channel.operands.time_mean(operand) * weight;
                totals[operand] += weight;
            }
        }
        if !has_channel_weight(visibility_weight) {
            return None;
        }
        let means = std::array::from_fn(|operand| {
            channel_visibility_mean(sums[operand], totals[operand], true)
        });
        Some((&first.operands, means, spectrum_weight))
    }
}

fn channel_weight_after_time(weight: f32, observed: bool) -> f32 {
    if observed {
        weight_from_sigma(sigma_from_weight(weight))
    } else {
        weight
    }
}

impl AveragedVisibility {
    fn weighted_mut(&mut self) -> &mut WeightedVisibilityStats {
        let VisibilitySamples::Weighted(stats) = &mut self.0 else {
            unreachable!("time channel means are combined before weighted accumulation");
        };
        stats
    }

    pub(super) fn add_weighted_value(&mut self, value: Complex64, weight: f64) {
        self.weighted_mut().push(value, weight);
    }

    pub(super) fn add_vector_time_samples(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        weights: VectorTimeWeights<'_>,
        corr: usize,
        bin: &ChannelBin,
        include_flagged: bool,
    ) -> bool {
        if bin.averaged {
            return self.add_time_channel_samples(grid, flags, weights, corr, bin);
        }
        if !include_flagged && flags[(corr, bin.start)] {
            return false;
        }
        self.add_time_projection(TimeProjection::channel_sample(
            grid,
            weights.spectra,
            corr,
            bin.start,
        ));
        true
    }

    fn add_time_projection(&mut self, sample: TimeProjection) {
        if let VisibilitySamples::TimeProjection(average) = &mut self.0 {
            average.accumulate(sample);
        } else {
            self.0 = VisibilitySamples::TimeProjection(sample);
        }
    }

    fn add_time_channel_samples(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        weights: VectorTimeWeights<'_>,
        corr: usize,
        bin: &ChannelBin,
    ) -> bool {
        if !matches!(self.0, VisibilitySamples::TimeChannelProjection(_)) {
            self.0 = VisibilitySamples::TimeChannelProjection(TimeChannelProjection {
                channels: vec![None; bin.channels().count()],
                observed_operands: weights.observed_operands,
                primary_is_observed: weights
                    .primary
                    .is_some_and(|(_, kind)| kind == WeightKind::Observed),
                equal_channel_means: weights.equal_channel_means,
            });
        }
        let VisibilitySamples::TimeChannelProjection(projection) = &mut self.0 else {
            unreachable!("time and channel projections initialize one accumulator per channel");
        };
        let mut used = false;
        for (channel, average) in bin.channels().zip(&mut projection.channels) {
            if flags[(corr, channel)] {
                continue;
            }
            let operands = TimeProjection::channel_sample(grid, weights.spectra, corr, channel);
            let primary_weight = weights.primary.map_or(1.0, |(spectrum, _)| {
                spectrum.values[corr * spectrum.chan_count + channel] as f32
            });
            if let Some(average) = average {
                average.operands.accumulate(operands);
                average.primary_weight += primary_weight;
            } else {
                *average = Some(TimeChannelSample {
                    operands,
                    primary_weight,
                });
            }
            used = true;
        }
        used
    }

    /// The CASA scalar reducer stores amplitude and phase as separate components.
    pub(super) fn add_scalar(
        &mut self,
        samples: VisibilityBinSamples<'_>,
        weight: f64,
        conjugate: bool,
        preserve_float_sign: bool,
    ) {
        let stats = self.weighted_mut();
        let sample_weights = samples
            .weights
            .iter()
            .copied()
            .chain(std::iter::repeat(weight));
        for (value, weight) in samples.values.iter().zip(sample_weights) {
            let packed = if preserve_float_sign {
                *value
            } else {
                Complex64::new(value.norm(), value.arg())
            };
            stats.push(
                if conjugate { packed.conj() } else { packed },
                super::plotms_columns::baseline_weight(weight),
            );
        }
    }

    pub(super) fn add_scalar_sample(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        options: ScalarTimeSample<'_>,
        corr: usize,
        bin: &ChannelBin,
    ) -> bool {
        let mut sample = if let Some(spectra) = options.channel_spectra {
            let Some((projection, operands)) =
                channel_averaged_grid(grid, flags, spectra, corr, bin, false)
            else {
                return false;
            };
            TimeProjection {
                projection,
                weighted_sums: operands
                    .map(|value| Complex32::new(value.re as f32, value.im as f32)),
                total_weights: [1.0; 2],
            }
        } else {
            if flags[(corr, bin.start)] {
                return false;
            }
            TimeProjection::channel_sample(grid, [None; 2], corr, bin.start)
        };
        let weight = options.row_weight as f32;
        // The scalar reducer packs complex amplitudes and phases before
        // accumulating in time. Explicit FLOAT_DATA retains its real samples.
        sample.weighted_sums = sample.weighted_sums.map(|value| {
            let value = if options.conjugate {
                value.conj()
            } else {
                value
            };
            if options.preserve_float_sign {
                value * weight
            } else {
                Complex32::new(value.norm(), value.arg()) * weight
            }
        });
        sample.total_weights = [weight; 2];
        self.add_time_projection(sample);
        true
    }

    pub(super) fn project_scalar(&self, axis: MsAxis) -> Option<f64> {
        if let VisibilitySamples::TimeProjection(average) = &self.0 {
            return average.project_scalar(axis);
        }
        let mean = self.vector_mean()?;
        match axis {
            MsAxis::Amplitude | MsAxis::Real => Some(mean.re),
            MsAxis::Phase => Some(mean.im.to_degrees()),
            MsAxis::Imaginary => Some(mean.im),
            _ => None,
        }
    }

    pub(super) fn add_channel_time_row(
        &mut self,
        grid: &ComplexGrid,
        flags: &ArrayView2<'_, bool>,
        correlation: usize,
        bin: &ChannelBin,
    ) {
        if matches!(self.0, VisibilitySamples::Weighted { .. }) {
            self.0 = VisibilitySamples::ChannelMeans(vec![
                ChannelVisibilityMean::default();
                bin.channels().count()
            ]);
        }
        let VisibilitySamples::ChannelMeans(means) = &mut self.0 else {
            unreachable!("model-only channel averaging prepares per-channel time means");
        };
        for (channel, mean) in bin.channels().zip(means) {
            let value = grid.values[correlation * grid.chan_count + channel];
            if !flags[(correlation, channel)] && value.re.is_finite() && value.im.is_finite() {
                mean.sum += value;
                mean.samples += 1;
            }
        }
    }

    pub(super) fn vector_mean(&self) -> Option<Complex64> {
        match &self.0 {
            VisibilitySamples::Weighted(stats) => stats.vector_mean(),
            VisibilitySamples::ChannelMeans(channels) => {
                let mut sum = Complex64::default();
                let mut usable = 0;
                for channel in channels.iter().filter(|channel| channel.samples > 0) {
                    sum += channel.sum / channel.samples as f64;
                    usable += 1;
                }
                (usable > 0).then(|| sum / usable as f64)
            }
            VisibilitySamples::TimeProjection(_) | VisibilitySamples::TimeChannelProjection(_) => {
                unreachable!("time operands project together")
            }
        }
    }

    pub(super) fn transformed_vector_sample(&self) -> Option<TransformedVectorSample> {
        match &self.0 {
            VisibilitySamples::TimeProjection(average) => Some(TransformedVectorSample {
                visibility: average.time_mean(0),
                model: average
                    .projection
                    .map(|projection| (projection, average.time_mean(1))),
                channel_weight: None,
            }),
            VisibilitySamples::TimeChannelProjection(average) => {
                let (sample, [visibility, model], weight) = average.means_and_weight()?;
                let narrow = |value: Complex64| Complex32::new(value.re as f32, value.im as f32);
                Some(TransformedVectorSample {
                    visibility: narrow(visibility),
                    model: sample
                        .projection
                        .map(|projection| (projection, narrow(model))),
                    channel_weight: Some(weight),
                })
            }
            _ => None,
        }
    }

    pub(super) fn add_normalized_vector_sample(
        &mut self,
        sample: TransformedVectorSample,
        weight: f32,
        conjugate: bool,
    ) {
        let weighted = |value: Complex32| {
            let value = if conjugate { value.conj() } else { value };
            // Even the first endpoint adds its contribution to positive zero.
            Complex32::default() + value * weight
        };
        let (projection, model, model_weight) = sample
            .model
            .map_or((None, Complex32::default(), 0.0), |(projection, model)| {
                (Some(projection), weighted(model), weight)
            });
        self.add_time_projection(TimeProjection {
            projection,
            weighted_sums: [weighted(sample.visibility), model],
            total_weights: [weight, model_weight],
        });
    }

    pub(super) fn add(
        &mut self,
        samples: VisibilityBinSamples<'_>,
        scalar_weight: f64,
        conjugate: bool,
        clamp_weight: bool,
    ) {
        let stats = self.weighted_mut();
        let fallback_weight = if clamp_weight {
            super::plotms_columns::baseline_weight(scalar_weight)
        } else {
            scalar_weight
        };
        if samples.weights.is_empty() {
            for value in samples.values {
                stats.push(
                    if conjugate { value.conj() } else { *value },
                    fallback_weight,
                );
            }
        } else {
            for (value, &weight) in samples.values.iter().zip(samples.weights.iter()) {
                let w = if clamp_weight {
                    super::plotms_columns::baseline_weight(weight)
                } else {
                    weight
                };
                stats.push(if conjugate { value.conj() } else { *value }, w);
            }
        }
    }

    pub(super) fn project(
        &self,
        axis: MsAxis,
        scalar: bool,
        zero_invalid_weight: bool,
    ) -> Option<f64> {
        match &self.0 {
            VisibilitySamples::Weighted(stats) => stats.project(axis, scalar, zero_invalid_weight),
            VisibilitySamples::ChannelMeans(_) => {
                let mean = self.vector_mean()?;
                compute_visibility_math(axis, &[mean], scalar)
            }
            VisibilitySamples::TimeProjection(average) => average.project(axis),
            VisibilitySamples::TimeChannelProjection(projection) => projection.project(axis),
        }
    }

    pub(super) fn project_shifted_time(&self, axis: MsAxis, phase: Complex32) -> Option<f64> {
        let VisibilitySamples::TimeProjection(average) = &self.0 else {
            return None;
        };
        average.project_after_shift(axis, Some(phase))
    }
}

pub(super) struct VisibilityTimeBounds {
    first: Integration,
    last: Integration,
    last_unflagged: Option<Integration>,
}

#[derive(Default)]
pub(super) struct BaselineIntegrationGroups {
    anchor: Option<([i32; 4], f64)>,
    ordinal: usize,
}

impl BaselineIntegrationGroups {
    pub(super) fn observe(&mut self, ids: [i32; 4], time: f64, interval: f64) -> usize {
        match self.anchor {
            Some((anchor_ids, start))
                if anchor_ids == ids && time >= start && time - start <= interval => {}
            anchor => {
                self.ordinal += usize::from(anchor.is_some());
                self.anchor = Some((ids, time));
            }
        }
        self.ordinal
    }
}

pub(super) struct ScalarSpanColumns<'a> {
    pub(super) observations: &'a [i32],
    pub(super) scans: &'a [i32],
    pub(super) fields: &'a [i32],
    pub(super) descriptions: &'a [i32],
    pub(super) times: &'a [f64],
}

pub(super) struct ScalarSpanMetadata {
    pub(super) scan: i32,
    pub(super) field: i32,
}

pub(super) struct ScalarSpanPlan {
    row_groups: Vec<Option<usize>>,
    metadata: Vec<ScalarSpanMetadata>,
}

impl ScalarSpanPlan {
    pub(super) fn new(
        columns: ScalarSpanColumns<'_>,
        descriptions: &MsDataDescription<'_>,
        averaging: &MsAverageSpec,
    ) -> Result<Self, String> {
        let interval = averaging.avgtime.unwrap_or(0.0);
        let mut row_groups = Vec::with_capacity(columns.times.len());
        let mut metadata = Vec::<ScalarSpanMetadata>::new();
        let mut groups = BaselineIntegrationGroups::default();
        let mut windows = vec![None; descriptions.row_count()];
        for (slot, &time) in columns.times.iter().enumerate() {
            let Some(window) = windows.get_mut(columns.descriptions[slot] as usize) else {
                row_groups.push(None);
                continue;
            };
            let spw = match *window {
                Some(spw) => spw,
                None => {
                    let spw = descriptions
                        .spectral_window_id(columns.descriptions[slot] as usize)
                        .map_err(|error| error.to_string())?;
                    *window = Some(spw);
                    spw
                }
            };
            let scan = columns.scans[slot];
            let field = columns.fields[slot];
            let group = groups.observe(
                [
                    columns.observations[slot],
                    if averaging.avgscan { 0 } else { scan },
                    if averaging.avgfield { 0 } else { field },
                    if averaging.avgspw { 0 } else { spw },
                ],
                time,
                interval,
            );
            if group == metadata.len() {
                metadata.push(ScalarSpanMetadata { scan, field });
            } else if metadata[group].scan != scan {
                // PlotMS marks a scalar buffer spanning scans with scan -1.
                metadata[group].scan = -1;
            }
            row_groups.push(Some(group));
        }
        Ok(Self {
            row_groups,
            metadata,
        })
    }

    pub(super) fn group(&self, row_slot: usize) -> Option<usize> {
        self.row_groups[row_slot]
    }

    pub(super) fn metadata(&self, group: usize) -> &ScalarSpanMetadata {
        &self.metadata[group]
    }
}

#[derive(Default)]
pub(super) struct VisibilityAverageShapes {
    previous: Option<(usize, usize, usize)>,
}

impl VisibilityAverageShapes {
    pub(super) fn check_shape(
        &mut self,
        average: &str,
        group: usize,
        correlations: usize,
        channels: usize,
    ) -> Result<(), String> {
        // Samples in one reduction group are consecutive in iterator order.
        if let Some((previous_group, expected_correlations, expected_channels)) = self.previous
            && previous_group == group
            && (expected_correlations, expected_channels) != (correlations, channels)
        {
            return Err(format!(
                "PlotMS {average} requires equal correlation and channel counts within a bin; expected {expected_correlations} correlations and {expected_channels} channels, found {correlations} correlations and {channels} channels",
            ));
        }
        self.previous = Some((group, correlations, channels));
        Ok(())
    }
}

pub(super) fn has_unflagged_input(
    flags: &ArrayView2<'_, bool>,
    correlations: &[(usize, String)],
    selection: Option<&[ChannelRange]>,
) -> bool {
    correlations.iter().any(|(corr, _)| {
        let unflagged = |channel| !flags[(*corr, channel)];
        match selection {
            Some(ranges) => ranges
                .iter()
                .filter_map(ChannelRange::channels)
                .flatten()
                .filter(|&channel| channel < flags.ncols())
                .any(unflagged),
            None => (0..flags.ncols()).any(unflagged),
        }
    })
}

impl VisibilityTimeBounds {
    pub(super) fn new(integration: Integration) -> Self {
        Self {
            first: integration,
            last: integration,
            last_unflagged: None,
        }
    }

    pub(super) fn observe(&mut self, integration: Integration, unflagged: bool) {
        if integration.time < self.first.time {
            self.first = integration;
        }
        if integration.time >= self.last.time {
            self.last = integration;
        }
        if unflagged
            && self
                .last_unflagged
                .is_none_or(|last| integration.time >= last.time)
        {
            self.last_unflagged = Some(integration);
        }
    }

    pub(super) fn midpoint(&self) -> Option<f64> {
        // CASA anchors on the first integration and ends at the last usable one.
        self.last_unflagged
            .map(|last| self.first.time + (last.time - self.first.time) / 2.0)
    }

    pub(super) fn buffer_integration(&self) -> Integration {
        // A fully flagged first baseline still supplies the cache's time and interval.
        let last = self.last_unflagged.unwrap_or(self.last);
        let (time, interval) = centered_time_and_interval(
            (self.first.time, self.first.interval),
            (last.time, last.interval),
        );
        Integration { time, interval }
    }
}

#[derive(Clone, Copy)]
/// Data axes retained in the enumeration of plot points.
pub struct PointDimensions {
    /// Whether points vary across selected channels.
    pub channel: bool,
    /// Whether points vary across baselines.
    pub baseline: bool,
}

pub(super) struct PointIndex {
    pub(super) row: usize,
    pub(super) channel: usize,
    pub(super) correlation: usize,
}

/// A collapsed metadata point is flagged when every selected cube cell it
/// represents is flagged.
pub(super) fn metadata_symbol_flags<'a>(
    projected: &mut Vec<bool>,
    dimensions: PointDimensions,
    rows: impl Iterator<Item = Result<super::visibility::FlagPlane<'a>, String>>,
    channels: &[ChannelBin],
    correlations: &[(usize, String)],
) -> Result<(), String> {
    projected.clear();
    projected.resize(
        if dimensions.channel {
            channels.len()
        } else {
            1
        },
        true,
    );
    for plane in rows {
        let plane = plane?;
        let flags = plane.view();
        for channel in channels {
            let slot = if dimensions.channel {
                channel.ordinal
            } else {
                0
            };
            if projected[slot] {
                projected[slot] = correlations.iter().all(|(correlation, _)| {
                    channel.channels().all(|index| flags[(*correlation, index)])
                });
            }
        }
    }
    Ok(())
}

/// Keep one sample per point in the pair's collapsed visibility shape.
#[derive(Default)]
pub(super) struct CollapsedPointMask {
    row: HashSet<(usize, usize)>,
    buffer: HashSet<(usize, usize)>,
    first_buffer_row: usize,
}

impl CollapsedPointMask {
    pub(super) fn begin_row(&mut self, row: usize, starts_buffer: bool) {
        self.row.clear();
        if starts_buffer {
            self.buffer.clear();
            self.first_buffer_row = row;
        }
    }

    pub(super) fn project_sample(
        &mut self,
        ordinate: usize,
        row: usize,
        channel: usize,
        dimensions: PointDimensions,
        [channels, correlations]: [usize; 2],
    ) -> Option<PointIndex> {
        let channel_slot = if dimensions.channel { channel } else { 0 };
        let (seen, row) = if dimensions.baseline {
            (&mut self.row, row)
        } else {
            (&mut self.buffer, self.first_buffer_row)
        };
        if !seen.insert((ordinate, channel_slot)) {
            return None;
        }
        // PlotMS uses the collapsed point's linear index for the reported
        // identifiers, including projected dimensions of the full cube.
        let channels_per_point = if dimensions.channel { channels } else { 1 };
        let index = (row - self.first_buffer_row) * channels_per_point + channel_slot;
        Some(PointIndex {
            row,
            channel: index % channels,
            correlation: index % correlations,
        })
    }
}

pub(super) fn order_series(series: &mut MsScatterSeries) {
    let point_order = |index: usize| {
        let iterator_slot = series
            .plotms_metadata
            .get(index)
            .and_then(|metadata| metadata.averaging_group);
        series.provenance[index].plotms_order(iterator_slot)
    };
    let indices = 0..series.provenance.len();
    if indices.clone().is_sorted_by_key(point_order) {
        return;
    }
    let mut order = indices.collect::<Vec<_>>();
    order.sort_unstable_by_key(|&index| point_order(index));
    series.points = order.iter().map(|&index| series.points[index]).collect();
    series.provenance = order
        .iter()
        .map(|&index| series.provenance[index].clone())
        .collect();
    if !series.plotms_metadata.is_empty() {
        series.plotms_metadata = order
            .iter()
            .map(|&index| series.plotms_metadata[index])
            .collect();
    }
    if !series.plotms_reporting_frequencies_hz.is_empty() {
        series.plotms_reporting_frequencies_hz = order
            .iter()
            .map(|&index| series.plotms_reporting_frequencies_hz[index])
            .collect();
    }
}

#[cfg(test)]
mod tests {
    use super::super::average_keys::NumericAxisStats;
    use super::*;
    use crate::msexplore::compute_weighted_visibility_math;

    #[test]
    fn weighted_visibility_stats_matches_slice_math_and_vector_mean() {
        let samples = [
            Complex64::new(1.5, -0.5),
            Complex64::new(-0.25, 2.0),
            Complex64::new(0.75, 0.25),
        ];
        let weights = [2.0, 0.5, 1.5];
        let mut stats = WeightedVisibilityStats::default();
        for (&v, &w) in samples.iter().zip(&weights) {
            stats.push(v, w);
        }
        assert!(
            (stats.vector_mean().unwrap() - vector_mean(&samples, &weights).unwrap()).norm()
                < 1e-12
        );
        for scalar in [false, true] {
            for axis in [
                MsAxis::Amplitude,
                MsAxis::Phase,
                MsAxis::Real,
                MsAxis::Imaginary,
            ] {
                let got = stats.project(axis, scalar, false).unwrap();
                let expected =
                    compute_weighted_visibility_math(axis, &samples, &weights, scalar, false)
                        .unwrap();
                assert!(
                    (got - expected).abs() < 1e-12,
                    "scalar={scalar} axis={axis:?}"
                );
            }
        }

        // Zero-weight fallback and zero_invalid_weight paths.
        let mut zero_stats = WeightedVisibilityStats::default();
        let zero_weights = [0.0, 0.0, 0.0];
        for (&v, &w) in samples.iter().zip(&zero_weights) {
            zero_stats.push(v, w);
        }
        assert_eq!(zero_stats.vector_mean().unwrap(), Complex64::new(0.0, 0.0));
        assert_eq!(
            zero_stats.project(MsAxis::Amplitude, false, true),
            Some(0.0)
        );
        for axis in [
            MsAxis::Amplitude,
            MsAxis::Phase,
            MsAxis::Real,
            MsAxis::Imaginary,
        ] {
            let got = zero_stats.project(axis, true, false).unwrap();
            let expected =
                compute_weighted_visibility_math(axis, &samples, &zero_weights, true, false)
                    .unwrap();
            assert!((got - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn numeric_axis_stats_preserves_mean_and_extremes() {
        let mut stats = NumericAxisStats::default();
        for value in [30.0, 10.0, 20.0] {
            stats.push(value);
        }
        assert_eq!(stats.count, 3);
        assert_eq!(stats.min, 10.0);
        assert_eq!(stats.max, 30.0);
        assert_eq!(stats.mean(), Some(20.0));
    }
}
