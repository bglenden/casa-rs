// SPDX-License-Identifier: LGPL-3.0-or-later
//! 1D spectral-axis Gaussian and boxcar smoothing matching `casatasks.sdsmooth` for `imbaseline`.

use std::f64::consts::{LN_2, TAU};

use casa_core::Complex32;
use casa_fft::RealFft2;
use casa_images::ImageError;

/// Supported 1D spectral smoothing kernels for `imbaseline(spkernel=...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpectralKernel {
    None,
    Gaussian,
    Boxcar,
}

impl SpectralKernel {
    pub(crate) fn parse(name: &str) -> Result<Self, ImageError> {
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "" | "none" => Ok(Self::None),
            "gaussian" => Ok(Self::Gaussian),
            "boxcar" => Ok(Self::Boxcar),
            _ => Err(ImageError::CasaSelection(format!(
                "Unsupported spectral smoothing kernel, {name}"
            ))),
        }
    }

    fn samples(self, width: f32, channels: usize) -> Vec<f32> {
        match self {
            Self::None => Vec::new(),
            Self::Gaussian => {
                let sigma = f64::from(width) / (8.0 * LN_2).sqrt();
                let center = channels as f64 / 2.0;
                let norm = 1.0 / (sigma * TAU.sqrt());
                (0..channels)
                    .map(|channel| {
                        let distance = (channel as f64 - center) / sigma;
                        (norm * (-0.5 * distance * distance).exp()) as f32
                    })
                    .collect()
            }
            Self::Boxcar => {
                let span = width.round() as usize;
                let mut coefficients = vec![0.0; channels];
                if (1..=channels).contains(&span) {
                    // CASA shifts the centered boxcar one channel to the right.
                    let start = (channels - span) / 2 + 1;
                    let end = (start + span).min(channels);
                    coefficients[start..end].fill(1.0 / span as f32);
                }
                coefficients
            }
        }
    }
}

pub(crate) enum SpectralConvolver {
    Direct {
        channels: usize,
        kernel: Vec<f32>,
        shift: isize,
    },
    Fft {
        channels: usize,
        fft_len: usize,
        shift: isize,
        plan: RealFft2<f32>,
        response: Vec<Complex32>,
        scratch: Vec<Complex32>,
    },
}

fn fast_even_len(n: usize) -> usize {
    (n.max(2)..)
        .find(|&m| {
            if !m.is_multiple_of(2) {
                return false;
            }
            let mut rest = m / 2;
            for p in [2, 3, 5, 7] {
                while rest % p == 0 {
                    rest /= p;
                }
            }
            rest == 1
        })
        .expect("even fast length exists")
}

impl SpectralConvolver {
    pub(crate) fn new(
        kernel: SpectralKernel,
        width: i64,
        channels: usize,
    ) -> Result<Self, ImageError> {
        if width <= 0 {
            return Err(ImageError::CasaSelection(
                "Zero or negative kernel width is not allowed.".into(),
            ));
        }
        if channels < 2 {
            return Err(ImageError::CasaSelection(
                "Spectral smoothing requires at least 2 channels.".into(),
            ));
        }
        let samples = kernel.samples(width as f32, channels);
        let first_nz = samples.iter().position(|&v| v != 0.0);
        let Some(nz_start) = first_nz else {
            return Ok(Self::Direct {
                channels,
                kernel: Vec::new(),
                shift: 0,
            });
        };
        let nz_end = samples
            .iter()
            .rposition(|&v| v != 0.0)
            .expect("nonempty nonzero")
            + 1;
        let nz_len = nz_end - nz_start;
        let shift = (channels / 2) as isize - nz_start as isize;
        let compact = samples[nz_start..nz_end].to_vec();
        if nz_len <= 128 || channels <= 128 {
            return Ok(Self::Direct {
                channels,
                kernel: compact,
                shift,
            });
        }
        let fft_len = fast_even_len(channels + nz_len - 1);
        let mut plan = RealFft2::with_threads([1, fft_len], 1)
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?
            .with_estimated_plan();
        let mut response = vec![Complex32::default(); plan.storage_len()];
        for (i, &value) in compact.iter().enumerate() {
            if i.is_multiple_of(2) {
                response[i / 2].re = value;
            } else {
                response[i / 2].im = value;
            }
        }
        plan.forward(&mut response)
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        let scratch_len = plan.storage_len();
        Ok(Self::Fft {
            channels,
            fft_len,
            shift,
            plan,
            response,
            scratch: vec![Complex32::default(); scratch_len],
        })
    }

    pub(crate) fn apply_into(
        &mut self,
        values: &[f32],
        valid: &[bool],
        output: &mut [f32],
    ) -> Result<(), ImageError> {
        match self {
            Self::Direct {
                channels,
                kernel,
                shift,
            } => {
                if kernel.is_empty() {
                    output.fill(0.0);
                    return Ok(());
                }
                let klen = kernel.len();
                let n = *channels as isize;
                let shift = *shift;
                for (channel, slot) in output.iter_mut().enumerate() {
                    let mid = channel as isize + shift;
                    let j_start = (mid + 1 - n).max(0) as usize;
                    let j_end = klen.min((mid + 1).max(0) as usize);
                    let mut sum = 0.0_f64;
                    for (j, &k) in kernel.iter().enumerate().take(j_end).skip(j_start) {
                        let idx = (mid - j as isize) as usize;
                        if valid[idx] {
                            sum += f64::from(values[idx]) * f64::from(k);
                        }
                    }
                    *slot = sum as f32;
                }
                Ok(())
            }
            Self::Fft {
                channels,
                fft_len,
                shift,
                plan,
                response,
                scratch,
            } => {
                scratch.fill(Complex32::default());
                for (i, (&value, &ok)) in values.iter().zip(valid).enumerate() {
                    if ok {
                        if i.is_multiple_of(2) {
                            scratch[i / 2].re = value;
                        } else {
                            scratch[i / 2].im = value;
                        }
                    }
                }
                plan.forward(scratch)
                    .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
                for (value, transfer) in scratch.iter_mut().zip(response.iter()) {
                    *value *= *transfer;
                }
                plan.inverse(scratch)
                    .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
                let scale = 1.0 / *fft_len as f32;
                let conv_limit = (*channels + *fft_len) as isize;
                for (c, slot) in output.iter_mut().enumerate() {
                    let pos = c as isize + *shift;
                    *slot = if pos >= 0 && pos < conv_limit && (pos as usize) < *fft_len {
                        let p = pos as usize;
                        let val = if p.is_multiple_of(2) {
                            scratch[p / 2].re
                        } else {
                            scratch[p / 2].im
                        };
                        val * scale
                    } else {
                        0.0
                    };
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference_convolve(
        kernel: SpectralKernel,
        width: i64,
        values: &[f32],
        valid: &[bool],
    ) -> Vec<f32> {
        let channels = values.len();
        let k = kernel.samples(width as f32, channels);
        (0..channels)
            .map(|c| {
                let mid = c + channels / 2;
                let start = mid.saturating_sub(channels - 1);
                let end = mid.min(channels - 1);
                let sum: f64 = (start..=end)
                    .map(|idx| {
                        let v = if valid[idx] { values[idx] } else { 0.0 };
                        f64::from(v) * f64::from(k[mid - idx])
                    })
                    .sum();
                sum as f32
            })
            .collect()
    }

    #[test]
    fn spectral_convolver_direct_and_fft_match_reference() {
        let n = 200;
        let values: Vec<f32> = (0..n).map(|i| ((i * 11) % 17) as f32 * 0.25).collect();
        let mut valid = vec![true; n];
        valid[3] = false;
        valid[120] = false;
        for (kernel, width) in [
            (SpectralKernel::Boxcar, 5),
            (SpectralKernel::Gaussian, 5),
            (SpectralKernel::Boxcar, 151),
            (SpectralKernel::Gaussian, 30),
        ] {
            let mut conv = SpectralConvolver::new(kernel, width, n).unwrap();
            let mut got = vec![0.0_f32; n];
            conv.apply_into(&values, &valid, &mut got).unwrap();
            let exp = reference_convolve(kernel, width, &values, &valid);
            for i in 0..n {
                assert!(
                    (got[i] - exp[i]).abs() < 1e-5,
                    "kernel={kernel:?} width={width} chan={i}: got={} exp={}",
                    got[i],
                    exp[i]
                );
            }
        }
    }
}
