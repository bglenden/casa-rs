// SPDX-License-Identifier: LGPL-3.0-or-later
//! Float diagonal Jones application in CASA station order.

use std::collections::HashMap;
use std::sync::Arc;

use casa_core::Complex32;
use ndarray::{ArrayD, Ix2};

use crate::lookup::complex_from_casa_polar;

use super::{
    ApplyBuffer, ApplyExecutionError, CalibrationGrid, GainGrid, bandpass, correcting_gain,
    correlation_receptors, stokes_name,
};

#[derive(Clone, Copy)]
struct Sample {
    inverse: Complex32,
    power: f32,
    flagged: bool,
}

impl Sample {
    fn new(value: Complex32, flag: bool, form: JonesForm) -> Self {
        let value = if form == JonesForm::ReconstructPolar && !flag {
            let phase = value.im.atan2(value.re);
            let amplitude = value.re.hypot(value.im);
            complex_from_casa_polar(amplitude, phase)
        } else {
            value
        };
        // CASA measures power before inversion flags a singular Jones term.
        let power = if flag {
            1.
        } else {
            value.re * value.re + value.im * value.im
        };
        let (value, flagged) = correcting_gain(value, flag);
        let inverse = if flagged || form == JonesForm::Correction {
            value
        } else if power.is_normal() {
            Complex32::new(value.re / power, -value.im / power)
        } else {
            // Preserve the range of the scaled complex division for a very
            // small or very large finite gain.
            let re = f64::from(value.re);
            let im = f64::from(value.im);
            let norm = re * re + im * im;
            Complex32::new((re / norm) as f32, (-im / norm) as f32)
        };
        Self {
            inverse,
            power: if form == JonesForm::Correction {
                power.recip()
            } else {
                power
            },
            flagged,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum JonesForm {
    Divisor,
    ReconstructPolar,
    Correction,
}

struct OrderedGrid {
    samples: Vec<Sample>,
    receptors: usize,
    channels: usize,
}

impl OrderedGrid {
    fn from_solution(grid: &GainGrid, form: JonesForm) -> Self {
        let samples = (0..grid.receptor_count)
            .flat_map(|receptor| {
                (0..grid.channel_count).map(move |channel| {
                    Sample::new(
                        grid.value_at(receptor, channel),
                        grid.flag_at(receptor, channel),
                        form,
                    )
                })
            })
            .collect();
        Self {
            samples,
            receptors: grid.receptor_count,
            channels: grid.channel_count,
        }
    }

    fn sample(&self, receptor: usize, channel: usize) -> Sample {
        let receptor = receptor.min(self.receptors.saturating_sub(1));
        let channel = channel.min(self.channels.saturating_sub(1));
        self.samples
            .get(receptor * self.channels + channel)
            .copied()
            .unwrap_or(Sample {
                inverse: Complex32::new(1., 0.),
                power: 1.,
                flagged: true,
            })
    }
}

struct CachedGrid {
    solution: Arc<CalibrationGrid>,
    form: JonesForm,
    ordered: Arc<OrderedGrid>,
}

#[derive(Default)]
pub(super) struct Cache {
    recent: HashMap<(usize, i32), CachedGrid>,
}

#[derive(Clone, Copy)]
pub(super) struct Antenna<'a> {
    pub(super) id: i32,
    pub(super) grid: &'a Arc<CalibrationGrid>,
    pub(super) form: JonesForm,
}

impl Cache {
    fn grid(&mut self, table: usize, sample: Antenna<'_>) -> Option<Arc<OrderedGrid>> {
        let CalibrationGrid::Complex(solution) = sample.grid.as_ref() else {
            return None;
        };
        let make = || CachedGrid {
            solution: Arc::clone(sample.grid),
            form: sample.form,
            ordered: Arc::new(OrderedGrid::from_solution(solution, sample.form)),
        };
        let entry = self.recent.entry((table, sample.id)).or_insert_with(make);
        if entry.form != sample.form || !Arc::ptr_eq(&entry.solution, sample.grid) {
            *entry = make();
        }
        Some(Arc::clone(&entry.ordered))
    }
}

pub(super) struct Options<'a> {
    pub(super) table: usize,
    pub(super) calibrate_weights: bool,
    pub(super) bandpass_weights: Option<&'a [f32]>,
    pub(super) first_receptor_only: bool,
    pub(super) zero_flagged_weights: bool,
}

pub(super) fn apply(
    cache: &mut Cache,
    antennas: [Antenna<'_>; 2],
    options: Options<'_>,
    output: &mut ApplyBuffer<'_>,
    weight_spectrum: Option<&mut ArrayD<f32>>,
    implicit_weights: &mut super::weights::ImplicitWeights,
) -> Result<bool, ApplyExecutionError> {
    let Some(first) = cache.grid(options.table, antennas[0]) else {
        return Ok(false);
    };
    let Some(second) = cache.grid(options.table, antennas[1]) else {
        return Ok(false);
    };
    let uniform_weights = options.calibrate_weights
        && !options.zero_flagged_weights
        && first.channels == 1
        && second.channels == 1;
    let implicit_spectrum = if options.calibrate_weights && !uniform_weights {
        implicit_weights.as_spectrum_mut(output.corrected.shape())
    } else {
        None
    };
    let mut data = output
        .corrected
        .view_mut()
        .into_dimensionality::<Ix2>()
        .expect("validated DATA");
    let mut flags = output.propagate_flags.then(|| {
        output
            .flags
            .view_mut()
            .into_dimensionality::<Ix2>()
            .expect("validated FLAG")
    });
    let mut weights = [weight_spectrum, implicit_spectrum].map(|spectrum| {
        spectrum.map(|values| {
            values
                .view_mut()
                .into_dimensionality::<Ix2>()
                .expect("validated weight spectrum")
        })
    });
    let mut uniform_factors =
        uniform_weights.then(|| vec![1.0_f32; output.correlation_types.len()]);
    for (corr, &code) in output.correlation_types.iter().enumerate() {
        let (left, right) = if options.first_receptor_only {
            bandpass::receptors(output.correlation_types, corr)
        } else {
            correlation_receptors(code)
        }
        .ok_or_else(|| ApplyExecutionError::UnsupportedCorrelationLayout {
            data_desc_id: output.data_desc_id,
            correlation_types: output
                .correlation_types
                .iter()
                .map(|&code| stokes_name(code).to_string())
                .collect(),
        })?;
        let left_scalar = (first.channels == 1).then(|| first.sample(left, 0));
        let right_scalar = (second.channels == 1).then(|| second.sample(right, 0));
        let bandpass_power = options.bandpass_weights.map(|weights| weights[corr]);
        if let (Some(dst), Some(l), Some(r)) = (uniform_factors.as_mut(), left_scalar, right_scalar)
        {
            dst[corr] = bandpass_power.unwrap_or(l.power * r.power);
        }
        for chan in 0..data.ncols() {
            let original = output.data_channels.original_index(chan);
            let left = left_scalar.unwrap_or_else(|| first.sample(left, original));
            let right = right_scalar.unwrap_or_else(|| second.sample(right, original));
            // VisJones applies the left station first, rounding to Float
            // before applying the conjugated right station.
            let visibility = &mut data[[corr, chan]];
            *visibility *= left.inverse;
            *visibility *= right.inverse.conj();
            let flagged = left.flagged || right.flagged;
            if let Some(flags) = &mut flags
                && flagged
                && !flags[[corr, chan]]
            {
                flags[[corr, chan]] = true;
                *output.newly_flagged_samples += 1;
            }
            if options.calibrate_weights {
                let factor = if options.zero_flagged_weights && flagged {
                    0.0
                } else {
                    bandpass_power.unwrap_or(left.power * right.power)
                };
                for spectrum in weights.iter_mut().flatten() {
                    spectrum[[corr, chan]] *= factor;
                }
            }
        }
    }
    if let Some(factors) = uniform_factors {
        implicit_weights.mul_uniform(&factors);
    }
    Ok(true)
}
