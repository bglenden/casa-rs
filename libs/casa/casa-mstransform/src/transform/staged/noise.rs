// SPDX-License-Identifier: LGPL-3.0-or-later
//! Publish scalar and channel noise on the output row's spectral grid.
use super::*;
use channel_average::AveragedStatistics;

/// Resolve the two standard spectrum columns once for the entire transform.
#[derive(Clone, Copy)]
pub(super) struct SpectrumSlots<'a> {
    names: &'a [&'static str],
    weight: Option<usize>,
    sigma: Option<usize>,
}
impl<'a> SpectrumSlots<'a> {
    pub(super) fn new(names: &'a [&'static str]) -> Self {
        Self {
            names,
            weight: names.iter().position(|&name| name == "WEIGHT_SPECTRUM"),
            sigma: names.iter().position(|&name| name == "SIGMA_SPECTRUM"),
        }
    }
    pub(super) fn cells(self, row: &[Option<ArrayValue>]) -> SpectrumCells<'_> {
        SpectrumCells {
            weight: self.weight.and_then(|i| row[i].as_ref()),
            sigma: self.sigma.and_then(|i| row[i].as_ref()),
        }
    }
    fn index(self, name: &str) -> Option<usize> {
        match name {
            "WEIGHT_SPECTRUM" => self.weight,
            "SIGMA_SPECTRUM" => self.sigma,
            _ => self.names.iter().position(|&source| source == name),
        }
    }
}

pub(super) struct RowNoise<'a> {
    pub(super) output: &'a Path,
    pub(super) row_index: usize,
    pub(super) visibility: &'a VisibilityColumns,
    pub(super) spectra: &'a SpectrumProjection,
    pub(super) partitions: Option<&'a regrid::Partitions>,
    pub(super) regrid: Option<&'a regrid::Projection<'a>>,
    pub(super) grammar: RowGrammar,
    pub(super) flags: &'a ArrayValue,
    pub(super) transformed_flags: &'a ArrayValue,
    pub(super) fft_flags: Option<&'a ArrayValue>,
    pub(super) bins: &'a [Vec<usize>],
    pub(super) kernel: Option<&'a [f32]>,
    pub(super) selected_channels: Option<&'a [usize]>,
    pub(super) slots: SpectrumSlots<'a>,
    pub(super) legacy_grid: bool,
    pub(super) legacy: bool,
    pub(super) splitting: bool,
    pub(super) averaging_time: bool,
    pub(super) unmodified_grid: bool,
    pub(super) has_continuum: bool,
    pub(super) hanning: bool,
}

impl RowNoise<'_> {
    fn undefined(
        &self,
        session: &mut MeasurementSetWriteSession,
        column: &str,
    ) -> Result<(), MsTransformError> {
        for _ in 0..self.partitions.map_or(1, regrid::Partitions::count) {
            session.push_undefined_row(column).map_err(|source| {
                MsTransformError::WriteMeasurementSet {
                    path: self.output.display().to_string(),
                    reason: source.to_string(),
                }
            })?;
        }
        Ok(())
    }
    pub(super) fn write(
        &self,
        session: &mut MeasurementSetWriteSession,
        noise: Option<(ArrayValue, ArrayValue)>,
        baseline_weights: Option<ArrayValue>,
        averaged_noise: Option<AveragedStatistics>,
        legacy_weight_spectrum: Option<Option<ArrayValue>>,
        row_spectra: &mut [Option<ArrayValue>],
    ) -> Result<(), MsTransformError> {
        let Self {
            output,
            row_index,
            visibility,
            spectra,
            partitions,
            regrid,
            grammar,
            flags,
            transformed_flags,
            bins,
            kernel,
            selected_channels,
            slots,
            legacy_grid,
            legacy,
            splitting,
            averaging_time,
            unmodified_grid,
            has_continuum,
            hanning,
            ..
        } = *self;
        let mutation_error = |source| MsTransformError::MutateMeasurementSet {
            path: output.display().to_string(),
            source: Box::new(source),
        };
        let spectra_cells = slots.cells(row_spectra);
        if let Some(weights) = baseline_weights
            && let Some((original_weight, sigma)) = &noise
        {
            let (mut original_weight, mut sigma) = (original_weight.clone(), sigma.clone());
            visibility.align_scalar_weights(&mut original_weight, &mut sigma);
            push_f32_array_row(session, "WEIGHT", &weights, output, row_index)?;
            push_f32_array_row(session, "SIGMA", &sigma, output, row_index)?;
            for &column in &spectra.output {
                self.undefined(session, column)?;
            }
            return Ok(());
        }
        let Some((weight, sigma)) = noise else {
            // CASA publishes these columns with undefined cells when the
            // transformed visibility column is FLOAT_DATA.
            for column in ["WEIGHT", "SIGMA"]
                .into_iter()
                .chain(spectra.output.iter().copied())
            {
                self.undefined(session, column)?;
            }
            return Ok(());
        };
        if let Some(parts) = partitions {
            let statistics = averaged_noise.ok_or_else(|| {
                MsTransformError::Spectrum("Missing split-regrid noise statistics.".into())
            })?;
            parts.write_noise(
                session,
                &statistics,
                transformed_flags,
                spectra.fill_standard,
                output,
                row_index,
            )?;
            if !spectra.fill_standard {
                for &column in &spectra.output {
                    self.undefined(session, column)?;
                }
            }
            return Ok(());
        }
        // TimeProjection already put the legacy weights on this grid.
        let projected_legacy_weight = legacy
            && averaging_time
            && spectra.fill_standard
            && spectra_cells.weight.is_some_and(|weight| {
                weight.shape() == flags.shape()
                    && weight.shape().get(1) == Some(&bins.len())
                    && bins
                        .iter()
                        .enumerate()
                        .all(|(i, bin)| bin.as_slice() == [i])
            });
        let (mut weight, mut sigma, task_spectra) = if let Some(kernel) = kernel {
            let corrected = visibility.corrected_becomes_data();
            let (weight, sigma) =
                unaveraged_spectra(&weight, &sigma, spectra_cells, flags, bins, corrected)
                    .map_err(mutation_error)?;
            let ArrayValue::Bool(output_flags) = transformed_flags else {
                return Err(MsTransformError::Spectrum(
                    "Spectral flags must be Bool.".into(),
                ));
            };
            let statistics =
                convolution::statistics(weight, sigma, output_flags, kernel, corrected)
                    .map_err(mutation_error)?;
            (
                statistics.weight,
                statistics.sigma,
                spectra
                    .fill_standard
                    .then_some((statistics.weight_spectrum, statistics.sigma_spectrum)),
            )
        } else if let Some(averages) = averaged_noise {
            (
                averages.weight,
                averages.sigma,
                spectra
                    .fill_standard
                    .then_some((averages.weight_spectrum, averages.sigma_spectrum)),
            )
        } else if spectra.fill_standard && !projected_legacy_weight {
            let values = unaveraged_spectra(
                &weight,
                &sigma,
                spectra_cells,
                flags,
                bins,
                visibility.corrected_becomes_data() && !averaging_time,
            )
            .map_err(mutation_error)?;
            (weight, sigma, Some(values))
        } else {
            (weight, sigma, None)
        };
        if let Some(regrid) = regrid
            && legacy_grid
        {
            regrid
                .scale_noise(&mut weight, false, hanning)
                .map_err(mutation_error)?;
            regrid
                .scale_noise(&mut sigma, true, hanning)
                .map_err(mutation_error)?;
        } else if has_continuum && unmodified_grid {
            let channels =
                (!averaging_time).then(|| selected_channels.expect("continuum channel selection"));
            continuum::mean_noise(&mut weight, spectra_cells.weight, flags, channels);
            continuum::mean_noise(&mut sigma, spectra_cells.sigma, flags, channels);
            visibility.align_scalar_weights(&mut weight, &mut sigma);
        } else if splitting && !averaging_time {
            if let Some(bin) = bins.first().filter(|bin| bin.len() > 1) {
                let width = bin[0].abs_diff(bin[bin.len() - 1]) + 1;
                legacy_split::scale_channel_noise(visibility, width, &mut weight, &mut sigma)
                    .map_err(mutation_error)?;
            }
            legacy_split::align_row_noise(visibility, &mut weight, &mut sigma)
                .map_err(mutation_error)?;
        } else if grammar == RowGrammar::Transform && unmodified_grid && !averaging_time && !legacy
        {
            visibility.align_scalar_weights(&mut weight, &mut sigma);
        }
        push_f32_array_row(session, "WEIGHT", &weight, output, row_index)?;
        push_f32_array_row(session, "SIGMA", &sigma, output, row_index)?;

        self.write_spectra(
            session,
            task_spectra,
            legacy_weight_spectrum,
            projected_legacy_weight,
            row_spectra,
        )
    }
    fn write_spectra(
        &self,
        session: &mut MeasurementSetWriteSession,
        task_spectra: Option<(ArrayValue, ArrayValue)>,
        mut legacy_weight_spectrum: Option<Option<ArrayValue>>,
        projected_legacy_weight: bool,
        row_spectra: &mut [Option<ArrayValue>],
    ) -> Result<(), MsTransformError> {
        let Self {
            output,
            row_index,
            spectra,
            regrid,
            legacy_grid,
            fft_flags,
            hanning,
            grammar,
            legacy,
            averaging_time,
            flags,
            bins,
            slots,
            ..
        } = *self;
        let mutation_error = |source| MsTransformError::MutateMeasurementSet {
            path: output.display().to_string(),
            source: Box::new(source),
        };

        let (mut task_weight, mut task_sigma) =
            task_spectra.map_or((None, None), |(weight, sigma)| (Some(weight), Some(sigma)));
        for &name in &spectra.output {
            let transformed = match name {
                _ if legacy_grid => {
                    let projector = regrid.expect("legacy spectral rewrite grid");
                    slots
                        .index(name)
                        .and_then(|index| row_spectra[index].take())
                        .map(|value| {
                            let mut output = projector.apply(value, fft_flags)?;
                            projector.scale_noise(
                                &mut output,
                                name == "SIGMA_SPECTRUM",
                                hanning,
                            )?;
                            Ok(output)
                        })
                        .transpose()
                        .map_err(mutation_error)?
                }
                "WEIGHT_SPECTRUM" if legacy_weight_spectrum.is_some() => {
                    legacy_weight_spectrum.take().flatten()
                }
                "WEIGHT_SPECTRUM" if projected_legacy_weight => slots
                    .index(name)
                    .and_then(|index| row_spectra[index].take()),
                "WEIGHT_SPECTRUM"
                    if grammar == RowGrammar::Transform && (!legacy || averaging_time) =>
                {
                    task_weight.take()
                }
                "SIGMA_SPECTRUM" if grammar == RowGrammar::Transform => task_sigma.take(),
                _ => slots
                    .index(name)
                    .and_then(|index| row_spectra[index].take())
                    .map(|value| {
                        if name == "SIGMA_SPECTRUM" {
                            transform_sigma_channels(value, flags, bins)
                        } else {
                            transform_weight_channels(value, flags, bins)
                        }
                    })
                    .transpose()
                    .map_err(mutation_error)?,
            };
            if let Some(transformed) = transformed {
                push_f32_array_row(session, name, &transformed, output, row_index)?;
            } else {
                self.undefined(session, name)?;
            }
        }
        Ok(())
    }
}
