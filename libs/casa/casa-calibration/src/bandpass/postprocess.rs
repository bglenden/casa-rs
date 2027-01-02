// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reference phase, normalization and gap interpolation for B solution rows.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use casa_core::Complex32;
use num_complex::Complex64;

use super::{BandpassSolutionRow, BandpassSolveControls, BandpassSolveRequest};
use crate::solve::{GainNormalization, GainSolveMode, phase_only};
use crate::solve_stats::SolveStatsBuilder;

/// Total-ordered timestamp key that canonicalizes `-0.0` to `+0.0` and keeps
/// negative timestamps in chronological order (unlike raw IEEE-754 `to_bits`).
#[derive(Clone, Copy)]
struct OrderedTime(f64);

impl OrderedTime {
    fn new(value: f64) -> Self {
        Self(if value == 0.0 { 0.0 } else { value })
    }
}

impl PartialEq for OrderedTime {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0).is_eq()
    }
}

impl Eq for OrderedTime {}

impl PartialOrd for OrderedTime {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedTime {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// Apply CASA's flex reference phase to the [receptor, channel] grid. A
/// reference must have a valid channel in every solved receptor in both
/// intervals, but its phase is removed only where it has a valid channel.
pub(super) fn reference_bandpass_rows(
    rows: &mut [BandpassSolutionRow],
    preferred: i32,
    alternates: &[i32],
    strict: bool,
    stats: &mut SolveStatsBuilder,
) {
    let mut intervals = BTreeMap::<_, Vec<usize>>::new();
    let mut receptor_counts = BTreeMap::<i32, usize>::new();
    for (index, row) in rows.iter().enumerate() {
        intervals
            .entry((row.spw_id, OrderedTime::new(row.time_seconds)))
            .or_default()
            .push(index);
        let count = receptor_counts.entry(row.spw_id).or_insert(1);
        if row.flags.iter().skip(1).step_by(2).any(|flag| !flag) {
            *count = 2;
        }
    }
    let mut choices = vec![preferred, preferred];
    choices.extend_from_slice(alternates);
    let mut previous = None::<Vec<usize>>;
    let mut previous_spw = None;
    for ((spw, _), current) in intervals {
        if previous_spw != Some(spw) {
            previous = None;
            previous_spw = Some(spw);
        }
        let prior = previous.as_deref().unwrap_or(&current);
        let receptor_count = receptor_counts[&spw];
        let candidates = if strict { &choices[..1] } else { &choices };
        let reference = candidates.iter().find_map(|&id| {
            let current_row = usable_reference(rows, &current, id, receptor_count)?;
            let previous_row = usable_reference(rows, prior, id, receptor_count)?;
            Some((id, current_row, previous_row))
        });
        let Some((refant, current_ref, previous_ref)) = reference else {
            for index in current {
                rows[index].flags.fill(true);
                rows[index].refant_id = -1;
            }
            continue;
        };
        let phases = (0..rows[current_ref].gains.len())
            .map(|index| {
                let now = channel_phase(&rows[current_ref], index);
                if previous.is_none() {
                    now
                } else {
                    now / channel_phase(&rows[previous_ref], index)
                }
            })
            .collect::<Vec<_>>();
        choices[1] = refant;
        stats.used_as_refant(spw, refant);
        for &index in &current {
            let row = &mut rows[index];
            for (gain, phase) in row.gains.iter_mut().zip(&phases) {
                *gain /= *phase;
            }
            row.refant_id = refant;
        }
        previous = Some(current);
    }
}

fn usable_reference(
    rows: &[BandpassSolutionRow],
    indices: &[usize],
    antenna: i32,
    receptors: usize,
) -> Option<usize> {
    indices
        .iter()
        .copied()
        .find(|&index| rows[index].antenna_id == antenna)
        .filter(|&index| {
            (0..receptors).all(|receptor| {
                rows[index]
                    .flags
                    .iter()
                    .skip(receptor)
                    .step_by(2)
                    .any(|flag| !flag)
            })
        })
}

fn channel_phase(row: &BandpassSolutionRow, index: usize) -> Complex32 {
    if row.flags.get(index).copied().unwrap_or(true) {
        return Complex32::new(1.0, 0.0);
    }
    match row.gains.get(index).copied() {
        Some(gain) if gain.is_finite() => phase_only(gain),
        _ => Complex32::new(1.0, 0.0),
    }
}

pub(super) fn finish_bandpass_rows(
    rows: &mut [BandpassSolutionRow],
    request: &BandpassSolveRequest,
    controls: BandpassSolveControls,
) {
    for row in rows {
        if controls.solve_mode != GainSolveMode::AmplitudePhase {
            for (gain, flagged) in row.gains.iter_mut().zip(&row.flags) {
                if *flagged {
                    *gain = Complex32::new(1.0, 0.0);
                } else if controls.solve_mode == GainSolveMode::Amplitude {
                    *gain = Complex32::new(gain.norm(), 0.0);
                }
            }
        }
        if request.normalize_average_amplitude {
            normalize_bandpass_row(row, controls.normalization);
        }
        if let Some(cuts) = request.cuts.filter(|cuts| cuts.fill_gaps > 0) {
            fill_bandpass_gaps(row, cuts.fill_gaps);
        }
    }
}

pub(super) fn normalize_bandpass_rows(rows: &mut [BandpassSolutionRow]) {
    for row in rows {
        normalize_bandpass_row(row, GainNormalization::Mean);
    }
}

/// Exact f64 median with even-mean tie-breaking matching casacore's
/// `partialMedians(..., takeEvenMean=True)`.
pub(super) fn median_f64(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let middle = values.len() / 2;
    let even = values.len().is_multiple_of(2);
    let first = values[0];
    if values
        .iter()
        .all(|value| value.to_bits() == first.to_bits())
    {
        return if even { (first + first) / 2.0 } else { first };
    }
    let (lower, upper, _) = values.select_nth_unstable_by(middle, f64::total_cmp);
    let upper = *upper;
    if even {
        let lower = lower
            .iter()
            .copied()
            .max_by(f64::total_cmp)
            .expect("nonempty even lower half");
        (lower + upper) / 2.0
    } else {
        upper
    }
}

fn normalize_bandpass_row(row: &mut BandpassSolutionRow, normalization: GainNormalization) {
    let channel_count = row
        .channel_count
        .min(row.gains.len() / 2)
        .min(row.flags.len() / 2);
    if channel_count == 0 {
        return;
    }
    let min_amp = f64::from(f32::EPSILON);
    for receptor in 0..2 {
        let mut coherent_sum = Complex64::new(0.0, 0.0);
        let mut power_sum = 0.0_f64;
        let mut powers = Vec::new();
        let mut good_count = 0usize;
        for channel in 0..channel_count {
            let index = receptor + 2 * channel;
            if row.flags.get(index).copied().unwrap_or(true) {
                continue;
            }
            let gain = row.gains[index];
            if !gain.is_finite() {
                continue;
            }
            let re = f64::from(gain.re);
            let im = f64::from(gain.im);
            let amplitude = re.hypot(im);
            if !amplitude.is_finite() || amplitude <= min_amp {
                continue;
            }
            coherent_sum += Complex64::new(re / amplitude, im / amplitude);
            let power = amplitude * amplitude;
            match normalization {
                GainNormalization::Mean => power_sum += power,
                GainNormalization::Median => powers.push(power),
            }
            good_count += 1;
        }
        if good_count <= 1 {
            continue;
        }
        let amplitude_factor = match normalization {
            GainNormalization::Mean => (power_sum / good_count as f64).sqrt(),
            GainNormalization::Median => median_f64(&mut powers).sqrt(),
        };
        if !amplitude_factor.is_finite() || amplitude_factor <= min_amp {
            continue;
        }
        let coherent_norm = coherent_sum.norm();
        let inv_phase = if coherent_norm.is_finite() && coherent_norm > min_amp {
            Complex64::new(
                coherent_sum.re / coherent_norm,
                -coherent_sum.im / coherent_norm,
            )
        } else {
            Complex64::new(1.0, 0.0)
        };
        for channel in 0..channel_count {
            let index = receptor + 2 * channel;
            let gain = row.gains[index];
            let scaled = Complex64::new(f64::from(gain.re), f64::from(gain.im)) * inv_phase
                / amplitude_factor;
            row.gains[index] = Complex32::new(scaled.re as f32, scaled.im as f32);
        }
    }
}

pub(super) fn fill_bandpass_gaps(row: &mut BandpassSolutionRow, maximum: usize) {
    let channel_count = row
        .channel_count
        .min(row.gains.len() / 2)
        .min(row.flags.len() / 2);
    for receptor in 0..2 {
        let mut last_good = None;
        for channel in 0..channel_count {
            let right = receptor + 2 * channel;
            if row.flags[right] || !row.gains[right].is_finite() {
                continue;
            }
            if let Some(left) = last_good {
                let span = channel - left;
                if span > 1 && span - 1 <= maximum {
                    let lower = row.gains[receptor + 2 * left];
                    let upper = row.gains[right];
                    for gap in left + 1..channel {
                        let fraction = (gap - left) as f32 / span as f32;
                        let index = receptor + 2 * gap;
                        row.gains[index] =
                            crate::lookup::interpolate_gain_amplitude_phase(lower, upper, fraction);
                        row.flags[index] = false;
                    }
                }
            }
            last_good = Some(channel);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn row(
        time_seconds: f64,
        antenna_id: i32,
        gains: Vec<Complex32>,
        flags: Vec<bool>,
    ) -> BandpassSolutionRow {
        let channel_count = gains.len() / 2;
        BandpassSolutionRow {
            time_seconds,
            interval_seconds: 1.0,
            field_id: 0,
            spw_id: 0,
            antenna_id,
            refant_id: -1,
            scan_number: 1,
            observation_id: 0,
            channel_count,
            gains,
            flags,
            param_errors: vec![0.0; 2 * channel_count],
            snrs: vec![10.0; 2 * channel_count],
        }
    }

    #[test]
    fn reference_bandpass_rows_orders_negative_and_signed_zero_times_and_guards_inf_refant() {
        let mut stats = SolveStatsBuilder::new(2, vec![0], &BTreeSet::from([0, 1]));
        // Put later negative timestamp (-10.0) before earlier (-20.0).
        // At -20.0 both ant 0 and ant 1 are valid; at -10.0 ant 0 is flagged so flex switches to ant 1.
        // Chronological order MUST reference -20.0 first (setting ant 1 to phi = 0.5) and then hold
        // ant 1 at phi = 0.5 in -10.0 instead of reversing the intervals.
        let g = |angle: f32| Complex32::from_polar(1.0, angle);
        let mut rows = vec![
            row(-10.0, 0, vec![g(0.0), g(0.0)], vec![true, true]),
            row(-10.0, 1, vec![g(1.2), g(1.2)], vec![false, false]),
            row(-20.0, 0, vec![g(0.3), g(0.3)], vec![false, false]),
            row(-20.0, 1, vec![g(0.8), g(0.8)], vec![false, false]),
        ];
        reference_bandpass_rows(&mut rows, 0, &[1], false, &mut stats);
        assert_eq!(rows[2].refant_id, 0);
        assert_eq!(rows[3].refant_id, 0);
        assert_eq!(rows[0].refant_id, 1);
        assert_eq!(rows[1].refant_id, 1);
        // At -20.0: ant 1 phase becomes 0.8 - 0.3 = 0.5. At -10.0: ant 1 is held at 0.5.
        assert!((rows[3].gains[0].arg() - 0.5).abs() < 1e-5);
        assert!((rows[1].gains[0].arg() - 0.5).abs() < 1e-5);

        // -0.0 and +0.0 belong to the same interval, and an unflagged Inf refant cell does not poison.
        let mut signed_zero = vec![
            row(
                -0.0,
                0,
                vec![Complex32::new(f32::INFINITY, 0.0), g(0.4)],
                vec![false, false],
            ),
            row(0.0, 1, vec![g(0.9), g(0.9)], vec![false, false]),
        ];
        reference_bandpass_rows(&mut signed_zero, 0, &[1], true, &mut stats);
        assert_eq!(signed_zero[0].refant_id, 0);
        assert_eq!(signed_zero[1].refant_id, 0);
        assert!(signed_zero[1].gains[0].is_finite());
        assert!((signed_zero[1].gains[1].arg() - 0.5).abs() < 1e-5);
    }

    #[test]
    fn normalize_bandpass_row_handles_large_amplitudes_and_skips_nonfinite_gains() {
        for mode in [GainNormalization::Mean, GainNormalization::Median] {
            // Amplitudes >= 1e20 overflow f32 when squared in f32.
            let mut r = row(
                0.0,
                0,
                vec![
                    Complex32::from_polar(1.0e20, 0.2),
                    Complex32::new(1.0, 0.0),
                    Complex32::from_polar(2.0e20, 0.4),
                    Complex32::new(1.0, 0.0),
                    Complex32::new(f32::INFINITY, 0.0),
                    Complex32::new(f32::NAN, 0.0),
                ],
                vec![false, true, false, true, false, false],
            );
            normalize_bandpass_row(&mut r, mode);
            assert!(r.gains[0].is_finite() && r.gains[2].is_finite());
            let a0 = f64::from(r.gains[0].norm());
            let a1 = f64::from(r.gains[2].norm());
            let rms = ((a0 * a0 + a1 * a1) / 2.0).sqrt();
            assert!(
                (rms - 1.0).abs() < 1e-4,
                "{mode:?}: rms={rms} a0={a0} a1={a1}"
            );
        }
    }

    #[test]
    fn fill_bandpass_gaps_skips_nonfinite_endpoints() {
        let mut r = row(
            0.0,
            0,
            vec![
                Complex32::new(2.0, 0.0),
                Complex32::new(1.0, 0.0),
                Complex32::new(1.0, 0.0),
                Complex32::new(1.0, 0.0),
                Complex32::new(f32::INFINITY, 0.0),
                Complex32::new(1.0, 0.0),
            ],
            vec![false, false, true, true, false, false],
        );
        fill_bandpass_gaps(&mut r, 2);
        // Channel 1 in receptor 0 must NOT be interpolated from the Inf endpoint at channel 2.
        assert!(r.flags[2]);
        assert!(r.gains[2].is_finite());
        // Receptor 1 has finite endpoints at channels 0 and 2 so channel 1 IS filled.
        assert!(!r.flags[3]);
        assert!((r.gains[3] - Complex32::new(1.0, 0.0)).norm() < 1e-5);
    }
}
