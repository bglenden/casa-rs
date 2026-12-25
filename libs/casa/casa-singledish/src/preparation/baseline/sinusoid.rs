// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sinusoidal bases and Fourier-assisted wavenumber selection for baseline fitting.

use std::f64::consts::TAU;
use std::sync::Arc;

use casa_core::Complex32;
use casa_fft::RealFft2;
use casa_numerics::baseline::basis::{
    FftThreshold, WaveSelection, append_fft_waves, interpolate_masked_spectrum, resolve_base_waves,
    select_fft_peaks_from_amplitudes, sinusoid_terms, validate_sinusoid_waves,
};

use super::linear_fit::{FitScratch, LinearFit, PreparedDesign};

pub(super) struct PreparedSinusoid {
    channels: usize,
    waves: Vec<usize>,
    included: Vec<bool>,
    linear: LinearFit,
    design: Option<PreparedDesign>,
}

/// Wave selection for the sinusoidal single-dish baseline.
pub struct SingleDishSinusoid {
    include: WaveSelection,
    exclude: WaveSelection,
    fft: Option<Result<FftThreshold, &'static str>>,
}

impl SingleDishSinusoid {
    /// Interpret the comma-delimited wavenumbers from the direct CASA tool.
    /// The pair `first,-999` denotes an interval through Nyquist.
    pub fn from_tool(
        addwn: &str,
        rejwn: &str,
        applyfft: bool,
        fftmethod: &str,
        fftthresh: &str,
    ) -> Result<Self, String> {
        if addwn.split(',').all(str::is_empty) {
            return Err("addwn must contain at least one element.".into());
        }
        Ok(Self::new(
            WaveSelection::from_tool_text(addwn),
            WaveSelection::from_tool_text(rejwn),
            applyfft,
            fftmethod,
            fftthresh,
        ))
    }

    pub(super) fn from_variable_waves(waves: Vec<usize>) -> Self {
        Self {
            include: WaveSelection::Exact(waves),
            exclude: WaveSelection::Explicit(Vec::new()),
            fft: None,
        }
    }

    pub(super) fn variable_waves(&self) -> &[usize] {
        match &self.include {
            WaveSelection::Exact(waves) => waves,
            _ => &[],
        }
    }

    /// Construct a sinusoidal baseline model from parsed wave selectors and FFT options.
    pub fn new(
        include: WaveSelection,
        exclude: WaveSelection,
        applyfft: bool,
        fftmethod: &str,
        fftthresh: &str,
    ) -> Self {
        let fft = applyfft.then(|| {
            if fftmethod != "fft" {
                return Err("fftmethod must be 'fft' for now.");
            }
            FftThreshold::from_tool(fftthresh)
        });
        Self {
            include,
            exclude,
            fft,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn fit_in_place(
        &self,
        spectrum: &mut [f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        has_unflagged_data: bool,
        need_rms: bool,
        prepared: &mut Option<Arc<PreparedSinusoid>>,
        scratch: &mut FitScratch,
    ) -> Result<Option<(f32, bool, Vec<usize>)>, String> {
        let size = spectrum.len();
        let (mut waves, base_maximum, extended) =
            resolve_base_waves(&self.include, &self.exclude, size, self.fft.is_some())?;
        if !has_unflagged_data {
            return Ok(None);
        }
        if let Some(choice) = self.fft {
            let selected = peaks(spectrum, included, size / 2 - 1, choice?)?;
            append_fft_waves(&mut waves, &self.exclude, &selected);
        }
        let term_count = sinusoid_terms(&waves);
        if included.iter().filter(|&&value| value).count() < term_count {
            return Ok(None);
        }
        validate_sinusoid_waves(&waves, size, base_maximum, extended)?;
        let cached = prepared.as_mut().filter(|cached| {
            cached.channels == size && cached.waves == waves && cached.included == included
        });
        let mut fresh = None;
        let outcome = if let Some(entry) = cached.as_deref()
            && let Some(design) = &entry.design
        {
            entry.linear.solve_in_place_with_shared_design(
                spectrum, included, clip_sigma, max_fits, need_rms, design, scratch,
            )
        } else {
            let entry = match cached.and_then(Arc::get_mut) {
                Some(entry) => entry,
                None => fresh.insert(build_sinusoid(size, waves.clone(), included, term_count)),
            };
            entry.linear.solve_in_place(
                spectrum,
                included,
                clip_sigma,
                max_fits,
                need_rms,
                Some(&mut entry.design),
                scratch,
            )
        };
        if let Some(entry) = fresh {
            *prepared = Some(Arc::new(entry));
        }
        Ok(outcome?.map(|(rms, clipped_used)| (rms, clipped_used, waves)))
    }
}

fn peaks(
    spectrum: &[f32],
    included: &[bool],
    maximum: usize,
    threshold: FftThreshold,
) -> Result<Vec<usize>, String> {
    let samples = interpolate_masked_spectrum(spectrum, included)?;
    let mut fft = RealFft2::<f32>::with_threads([1, spectrum.len()], 1)
        .map_err(|error| error.to_string())?
        .with_estimated_plan();
    let mut storage = vec![Complex32::new(0., 0.); fft.storage_len()];
    for (i, sample) in samples.into_iter().enumerate() {
        if i.is_multiple_of(2) {
            storage[i / 2].re = sample;
        } else {
            storage[i / 2].im = sample;
        }
    }
    fft.forward(&mut storage)
        .map_err(|error| error.to_string())?;
    let scale = (2. / spectrum.len() as f64) as f32;
    let amplitudes = storage
        .into_iter()
        .map(|amplitude| amplitude.norm() * scale)
        .collect::<Vec<_>>();
    Ok(select_fft_peaks_from_amplitudes(
        &amplitudes,
        maximum,
        spectrum.len(),
        threshold,
    ))
}

fn build_sinusoid(
    channels: usize,
    waves: Vec<usize>,
    included: &[bool],
    term_count: usize,
) -> PreparedSinusoid {
    let norm = TAU / channels.saturating_sub(1).max(1) as f64;
    let mut basis = vec![0.0_f64; term_count * channels];
    let mut term = 0;
    for &wave in &waves {
        if wave == 0 {
            basis[term * channels..(term + 1) * channels].fill(1.0);
            term += 1;
        } else {
            let step = wave as f64 * norm;
            let (head, tail) = basis.split_at_mut((term + 1) * channels);
            let sin_row = &mut head[term * channels..(term + 1) * channels];
            let cos_row = &mut tail[..channels];
            for channel in 0..channels {
                let (sine, cosine) = (channel as f64 * step).sin_cos();
                sin_row[channel] = sine;
                cos_row[channel] = cosine;
            }
            term += 2;
        }
    }
    let linear = LinearFit {
        basis,
        channels,
        terms: term_count,
        unit_first_term: waves.first() == Some(&0),
        segment_ends: vec![channels],
        failure: "sakura_LSQFitSinusoidFloat() failed -- NG",
    };
    PreparedSinusoid {
        channels,
        waves,
        included: included.to_vec(),
        linear,
        design: None,
    }
}

pub(super) fn subtract(
    spectrum: &mut [f32],
    coefficients: &[f64],
    waves: &[usize],
) -> Result<(), String> {
    if waves.is_empty() || coefficients.len() != sinusoid_terms(waves) {
        return Err("Invalid sinusoidal baseline coefficients.".into());
    }
    let channels = spectrum.len();
    let norm = TAU / channels.saturating_sub(1).max(1) as f64;
    for (channel, sample) in spectrum.iter_mut().enumerate() {
        let mut fitted = 0.0_f64;
        let mut index = 0;
        let angle_base = channel as f64 * norm;
        for &wave in waves {
            if wave == 0 {
                fitted += coefficients[index];
                index += 1;
            } else {
                let (sine, cosine) = (angle_base * wave as f64).sin_cos();
                fitted += sine * coefficients[index] + cosine * coefficients[index + 1];
                index += 2;
            }
        }
        *sample -= fitted as f32;
    }
    Ok(())
}
