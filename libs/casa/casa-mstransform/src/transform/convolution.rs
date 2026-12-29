// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stage selected, convolved spectra with the common MeasurementSet writer.

use std::fs;
use std::path::Path;

use casa_core::ArrayValue;
#[cfg(all(unix, feature = "msv4"))]
use ndarray::Array2;
use ndarray::{Array1, ArrayD, Axis};

use casa_tables::TableError;

use casa_ms::MeasurementSet;
use casa_ms::observation_io::creation::{Replacement, Stage};
use casa_ms::selection::RowGrammar;

use super::baseline::SpectrumBaseline;
use super::channel_average::{AveragedStatistics, sigma_from_weight, weight_from_sigma};
use super::{MsTransformError, MsTransformReport, MsTransformRequest, MsTransformTaskOptions};

/// A single-dish visibility convolution and its noise propagation kernel.
pub trait SpectrumConvolution {
    /// Initialize kernels for the original channel counts of the selected windows.
    fn prepare(&mut self, channel_counts: &[usize]) -> Result<(), String>;

    /// Replace a selected visibility cell with its convolved spectrum.
    fn apply(&mut self, data: &mut ArrayValue, flags: &ArrayD<bool>) -> Result<(), String>;

    /// Coefficients used to propagate channel weights and errors.
    fn weight_kernel(&self) -> &[f32];
}

pub(super) enum SpectrumOperator<'a> {
    Convolution(&'a mut dyn SpectrumConvolution),
    Baseline(&'a mut dyn SpectrumBaseline),
}

pub(super) struct SpectralOperation<'a> {
    pub(super) kernel: SpectrumOperator<'a>,
    pub(super) reindex: bool,
}

pub(super) fn auto_correlations(
    input: &MeasurementSet,
    selector: Option<&str>,
) -> Result<String, MsTransformError> {
    let Some(selector) = selector.filter(|text| !text.is_empty()) else {
        return Ok("*&&&".into());
    };
    let ids = input
        .signed_antenna1_indices(selector)
        .map_err(|source| MsTransformError::Spectrum(source.to_string()))?;
    let rewritten = ids
        .iter()
        .map(|antenna| format!("{antenna}&&&"))
        .collect::<Vec<_>>()
        .join(";");
    if let Some(index) = rewritten.find('-') {
        return Err(MsTransformError::Spectrum(format!(
            "Antenna Expression: Parse error at or near '-'\n(near char. {index} in string \"{rewritten}\")"
        )));
    }
    if rewritten.is_empty() {
        return Ok("*&&&".into());
    }
    Ok(rewritten)
}

pub(super) fn statistics(
    weights: ArrayValue,
    sigmas: ArrayValue,
    flags: &ArrayD<bool>,
    kernel: &[f32],
    corrected: bool,
) -> Result<AveragedStatistics, TableError> {
    let &[correlations, channels] = flags.shape() else {
        return Err(TableError::Schema(
            "Spectral flags must have two axes.".into(),
        ));
    };
    // unaveraged_spectra builds two contiguous channel grids. Use one
    // for the output weights and replace each input weight with its sigma
    // after the validity check.
    let (ArrayValue::Float32(mut weights), ArrayValue::Float32(mut sigmas)) = (weights, sigmas)
    else {
        return Err(TableError::Schema(
            "Spectral weights must be Float32.".into(),
        ));
    };
    if weights.shape() != flags.shape() || sigmas.shape() != flags.shape() {
        return Err(TableError::Schema(
            "Spectral weights and flags must match.".into(),
        ));
    }
    if corrected {
        std::mem::swap(&mut weights, &mut sigmas);
    } else {
        sigmas.mapv_inplace(weight_from_sigma);
    }
    let mut weight = Array1::zeros(correlations);
    let mut sigma = Array1::zeros(correlations);
    for (correlation, mask) in flags.axis_iter(Axis(0)).enumerate() {
        let mut spectrum = weights.index_axis_mut(Axis(0), correlation);
        let mut deviations = sigmas.index_axis_mut(Axis(0), correlation);
        let output = spectrum.as_slice_mut().expect("projected channel row");
        let values = deviations.as_slice_mut().expect("projected channel row");
        let mut centers = smooth_weights(values, output, kernel);
        // Each complete window ends at `right`. CASA omits it from the
        // scalar means for any flagged or missing contributor, even where
        // the coefficient is zero. It still writes every channel weight.
        let mut clean = 0;
        let mut valid = 0;
        let mut weight_sum = 0.;
        let mut sigma_sum = 0.;
        for (right, &flag) in mask.iter().enumerate() {
            clean = if flag || values[right] <= f32::MIN_POSITIVE {
                0
            } else {
                clean + 1
            };
            values[right] = sigma_from_weight(output[right]);
            if right + 1 >= kernel.len()
                && let Some(center) = centers.next()
                && clean >= kernel.len()
            {
                weight_sum += output[center];
                sigma_sum += values[center];
                valid += 1;
            }
        }
        if valid == 0 {
            weight_sum = spectrum.sum();
            sigma_sum = deviations.sum();
            valid = channels;
        }
        weight[correlation] = weight_sum / valid as f32;
        sigma[correlation] = sigma_sum / valid as f32;
    }
    Ok(AveragedStatistics {
        weight: ArrayValue::Float32(weight.into_dyn()),
        sigma: ArrayValue::Float32(sigma.into_dyn()),
        weight_spectrum: ArrayValue::Float32(weights),
        sigma_spectrum: ArrayValue::Float32(sigmas),
    })
}

/// Convolve the selected autocorrelation spectra and publish a complete MS.
///
/// An existing output is held for a recoverable exchange, leaving it readable
/// if the selection or convolution fails.
pub fn convolve_spectra(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    reindex: bool,
    overwrite: bool,
    kernel: &mut dyn SpectrumConvolution,
) -> Result<MsTransformReport, MsTransformError> {
    stage_spectra(
        request,
        options,
        SpectralOperation {
            kernel: SpectrumOperator::Convolution(kernel),
            reindex,
        },
        overwrite,
    )
}

/// Fit or apply selected single-dish baselines using the staged MS writer.
///
/// The caller owns the private output path and publishes it with any
/// companion baseline table only after both products have been written.
pub fn transform_baseline_spectra(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    reindex: bool,
    baseline: &mut dyn SpectrumBaseline,
) -> Result<MsTransformReport, MsTransformError> {
    spectral_product(
        request,
        options,
        SpectralOperation {
            kernel: SpectrumOperator::Baseline(baseline),
            reindex,
        },
    )
}

fn spectral_product(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    operation: SpectralOperation<'_>,
) -> Result<MsTransformReport, MsTransformError> {
    #[cfg(all(unix, feature = "msv4"))]
    if casa_ms::observation_io::is_msv4_store(&request.input_ms) {
        return super::observation::single_dish(
            request,
            options,
            operation.reindex,
            operation.kernel,
        );
    }
    super::transform_product(
        request,
        RowGrammar::Transform,
        options,
        None,
        Some(operation),
    )
}

fn stage_spectra(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    operation: SpectralOperation<'_>,
    overwrite: bool,
) -> Result<MsTransformReport, MsTransformError> {
    let destination = &request.output_ms;
    let path_error = |reason: String| MsTransformError::PrepareOutput {
        path: destination.display().to_string(),
        reason,
    };
    let name = destination
        .file_name()
        .ok_or_else(|| path_error("The output path must end in a name.".into()))?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = fs::canonicalize(parent).map_err(|error| path_error(error.to_string()))?;
    let final_path = parent.join(name);
    let input =
        fs::canonicalize(&request.input_ms).map_err(|error| path_error(error.to_string()))?;
    let existing = final_path.symlink_metadata().is_ok();
    let output = fs::canonicalize(&final_path).unwrap_or_else(|_| final_path.clone());
    if input.starts_with(&output) || output.starts_with(&input) {
        return Err(MsTransformError::SameInputOutput {
            path: destination.display().to_string(),
        });
    }
    if existing && !overwrite {
        return Err(MsTransformError::OutputExists {
            path: destination.display().to_string(),
        });
    }
    let replacement = existing
        .then(|| Replacement::hold(&final_path))
        .transpose()
        .map_err(|error| path_error(error.to_string()))?;
    let stage = Stage::reserve(&final_path, "casa-rs-spectral")
        .map_err(|error| path_error(error.to_string()))?;
    let mut physical = request.clone();
    physical.output_ms = stage.path().to_path_buf();
    let product = spectral_product(&physical, options, operation);
    let commit = product.and_then(|mut report| {
        if let Some(replacement) = replacement {
            replacement
                .publish(stage.path())
                .map_err(|error| path_error(error.to_string()))?;
        } else {
            stage
                .publish_new(&final_path)
                .map_err(|error| path_error(error.to_string()))?;
        }
        report.output_ms = destination.clone();
        Ok(report)
    });
    if commit.is_ok() {
        stage.release();
    } else {
        stage.remove();
    }
    commit
}

// MSTransformManager::plainSmoothSpectrum. Accumulate one coefficient at a
// time over contiguous channels, retaining CASA's f32 order at every center.
fn smooth_weights(values: &[f32], output: &mut [f32], kernel: &[f32]) -> std::ops::Range<usize> {
    let half = kernel.len() / 2;
    let interior = half..values.len().saturating_sub(half);
    if interior.is_empty() {
        output.copy_from_slice(values);
        return interior;
    }
    output[..half].copy_from_slice(&values[..half]);
    output[interior.end..].copy_from_slice(&values[interior.end..]);
    let sums = &mut output[interior.clone()];
    sums.fill(0.);
    for (offset, &coefficient) in kernel.iter().enumerate() {
        let square = coefficient * coefficient;
        let inputs = &values[offset..offset + sums.len()];
        for (sum, &value) in sums.iter_mut().zip(inputs) {
            // The <= test matters: a NaN weight must propagate.
            *sum += if value <= f32::MIN_POSITIVE {
                0.
            } else {
                square / value
            };
        }
    }
    for sum in sums {
        if *sum > f32::MIN_POSITIVE {
            *sum = sum.recip();
        }
    }
    interior
}

#[cfg(all(unix, feature = "msv4"))]
type SingleDishSpectrumArrays = (Array2<casa_core::Complex32>, Array2<bool>, Array2<f32>);

#[cfg(all(unix, feature = "msv4"))]
pub(super) fn process_single_dish(
    operation: &mut SpectrumOperator<'_>,
    row: impl FnOnce() -> Result<super::SpectrumRow, String>,
    values: Array2<casa_core::Complex32>,
    flags: Array2<bool>,
    mut weights: Array2<f32>,
) -> Result<SingleDishSpectrumArrays, casa_observation::ObservationError> {
    let mut data = ArrayValue::Complex32(values.into_dyn());
    let mut flags = flags.into_dyn();
    let invalid = |reason| casa_observation::ObservationError::InvalidRequest { reason };
    match operation {
        SpectrumOperator::Convolution(kernel) => {
            kernel.apply(&mut data, &flags).map_err(invalid)?;
            let coefficients = kernel.weight_kernel();
            let mut original = vec![0.; weights.ncols()];
            for mut row in weights.rows_mut() {
                let output = row.as_slice_mut().expect("selected channel row");
                original.copy_from_slice(output);
                smooth_weights(&original, output, coefficients);
            }
        }
        SpectrumOperator::Baseline(worker) => {
            worker
                .process(
                    &row().map_err(invalid)?,
                    &mut data,
                    &mut flags,
                    super::SpectrumWeights {
                        scalar: None,
                        spectrum: None,
                    },
                )
                .map_err(invalid)?;
        }
    }
    let ArrayValue::Complex32(data) = data else {
        return Err(invalid(
            "single-dish processing changed the visibility type".into(),
        ));
    };
    let data = data
        .into_dimensionality::<ndarray::Ix2>()
        .map_err(|error| casa_observation::ObservationError::InvalidRequest {
            reason: error.to_string(),
        })?;
    Ok((
        data,
        flags.into_dimensionality().expect("rank-two input"),
        weights,
    ))
}
