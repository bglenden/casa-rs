// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fit antenna polynomials to weighted baseline spectra.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use casa_core::Complex32;
use casa_numerics::invert_symmetric_positive_definite;
use num_complex::Complex64;

use super::legacy_bpoly_basis;
use super::{BPolySolutionRow, BandpassSolveCuts, BandpassSolveError, BandpassSolveRequest};
use crate::solve::{GainSolveError, control::SolveControl, grouping::SolveAccumulator};

/// Upper bound on dense normal-matrix side length (`4096 x 4096` f64 = 128 MiB)
/// so high degrees on wide spectral windows with many antennas fail cleanly
/// instead of overflowing or aborting with OOM.
const MAX_NORMAL_MATRIX_SIZE: usize = 4096;

/// Upper bound on logical frequency-grid span (`2^52`) so grid indices remain
/// exactly representable in `f64` and `usize`.
const MAX_GRID_SPAN: f64 = (1_u64 << 52) as f64;

struct VisibilitySample {
    antennas: [usize; 2],
    channel: usize,
    visibility: Complex64,
    weight: f64,
}

struct PolynomialSpectra {
    samples: [Vec<VisibilitySample>; 2],
    participation: Vec<Vec<usize>>,
}

pub(super) fn fit_interval(
    group: &SolveAccumulator,
    frequencies: &BTreeMap<i32, (&[f64], f64)>,
    antennas: &BTreeSet<i32>,
    refant: i32,
    request: &BandpassSolveRequest,
    cuts: BandpassSolveCuts,
    control: SolveControl<'_>,
) -> Result<Vec<BPolySolutionRow>, BandpassSolveError> {
    control.check()?;
    let error = |reason: &str| BandpassSolveError::FitPolynomial {
        antenna_id: refant,
        field_id: group.field_id,
        spw_id: group.spw_id,
        reason: reason.to_string(),
    };
    let amp_count = if cuts.omit_polynomial[0] {
        0
    } else {
        request
            .amplitude_degree
            .checked_add(1)
            .ok_or_else(|| error("not enough spectral channels for the requested degree"))?
    };
    let phase_count = if cuts.omit_polynomial[1] {
        0
    } else {
        request
            .phase_degree
            .checked_add(1)
            .ok_or_else(|| error("not enough spectral channels for the requested degree"))?
    };
    let count = amp_count.max(phase_count);
    let grid = FrequencyGrid::new(frequencies)
        .ok_or_else(|| error("at least two distinct channel frequencies are required"))?;
    let mut indices = frequencies
        .iter()
        .map(|(&id, &(frequencies, _))| {
            (
                id,
                frequencies
                    .iter()
                    .map(|&value| grid.index(value))
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let occupied = indices.values().flatten().copied().collect::<BTreeSet<_>>();
    if occupied.len() < count {
        return Err(error(
            "not enough spectral channels for the requested degree",
        ));
    }

    // The logical grid can span a wide gap between spectral windows.
    // Only store basis and participation entries for selected channels.
    let basis = occupied
        .iter()
        .copied()
        .map(|channel| {
            let mut values = vec![0.0; count];
            let [first, last] = grid.domain();
            legacy_bpoly_basis(first, last, grid.center(channel), &mut values);
            values
        })
        .collect::<Vec<_>>();
    let compact = occupied
        .into_iter()
        .enumerate()
        .map(|(index, slot)| (slot, index))
        .collect::<BTreeMap<_, _>>();
    for slot in indices.values_mut().flatten() {
        *slot = compact[slot];
    }
    let antenna_indices = antennas
        .iter()
        .enumerate()
        .map(|(i, &id)| (id, i))
        .collect::<BTreeMap<_, _>>();
    let PolynomialSpectra {
        samples: spectra,
        participation,
    } = collect_spectra(
        group,
        &indices,
        basis.len(),
        &antenna_indices,
        cuts,
        control,
    )?;
    if spectra.iter().all(Vec::is_empty) {
        return Ok(Vec::new());
    }
    let time = group
        .polynomial
        .as_ref()
        .and_then(|accumulation| accumulation.time())
        .unwrap_or_else(|| group.aggregate_time());
    let mut rows = antennas
        .iter()
        .map(|&antenna_id| BPolySolutionRow {
            time_seconds: (time / 86_400.0) * 86_400.0,
            interval_seconds: 0.0,
            field_id: group.field_id,
            spw_id: group.spw_id,
            antenna_id,
            scan_number: -1,
            observation_id: -1,
            valid_domain_hz: grid.domain(),
            scale_factor: Complex32::new(1.0, 0.0),
            amp_coefficients: vec![vec![0.0; amp_count]; 2],
            phase_coefficients: vec![vec![0.0; phase_count]; 2],
        })
        .collect::<Vec<_>>();

    for (receptor, samples) in spectra.iter().enumerate() {
        control.check()?;
        if samples.is_empty() {
            continue;
        }
        if samples
            .iter()
            .map(|sample| sample.channel)
            .collect::<BTreeSet<_>>()
            .len()
            < count
        {
            tracing::warn!(
                "{}",
                error("too few unflagged frequencies for a polynomial fit")
            );
            return Ok(Vec::new());
        }
        let active = samples
            .iter()
            .flat_map(|sample| sample.antennas)
            .collect::<BTreeSet<_>>();
        let phase_reference = antenna_indices
            .get(&refant)
            .filter(|index| active.contains(index))
            .or_else(|| active.first())
            .copied();
        let amp_size = active.len().checked_mul(amp_count);
        let phase_size = active
            .len()
            .saturating_sub(usize::from(phase_reference.is_some()))
            .checked_mul(phase_count);
        if amp_size.is_none_or(|size| size > MAX_NORMAL_MATRIX_SIZE)
            || phase_size.is_none_or(|size| size > MAX_NORMAL_MATRIX_SIZE)
        {
            return Err(error("BPOLY normal matrix exceeds supported dimension"));
        }
        let Some((amplitudes, phases)) = fit_coefficients(
            samples, &basis, &active, amp_count, None, control,
        )?
        .zip(fit_coefficients(
            samples,
            &basis,
            &active,
            phase_count,
            phase_reference,
            control,
        )?) else {
            tracing::warn!("{}", error("normal equations are singular"));
            return Ok(Vec::new());
        };
        for (&index, amplitude) in active.iter().zip(amplitudes.chunks(amp_count.max(1))) {
            rows[index].amp_coefficients[receptor].copy_from_slice(amplitude);
        }
        for (&index, phase) in active
            .iter()
            .filter(|&&index| Some(index) != phase_reference)
            .zip(phases.chunks(phase_count.max(1)))
        {
            rows[index].phase_coefficients[receptor].copy_from_slice(phase);
        }
        if request.normalize_average_amplitude {
            for &index in &active {
                normalize_output(&mut rows[index], receptor, &basis, &participation[index]);
            }
        }
    }
    Ok(rows)
}

struct FrequencyGrid {
    first: f64,
    step: f64,
    count: usize,
}

impl FrequencyGrid {
    fn new(frequencies: &BTreeMap<i32, (&[f64], f64)>) -> Option<Self> {
        if frequencies.is_empty() {
            return None;
        }
        let mut step = 0.0_f64;
        let mut first = f64::INFINITY;
        let mut last = f64::NEG_INFINITY;
        let mut saw_frequency = false;
        for &(channels, spacing) in frequencies.values() {
            if !spacing.is_finite() {
                return None;
            }
            for &frequency in channels {
                if !frequency.is_finite() {
                    return None;
                }
                first = first.min(frequency);
                last = last.max(frequency);
                saw_frequency = true;
            }
            let local_step = channels
                .get(1)
                .map_or(spacing, |second| (second - channels[0]).abs());
            if !local_step.is_finite() {
                return None;
            }
            step = step.max(local_step);
        }
        if !saw_frequency
            || !step.is_finite()
            || step <= 0.0
            || !first.is_finite()
            || !last.is_finite()
        {
            return None;
        }
        let span = (last - first) / step;
        if !span.is_finite() || !(0.0..=MAX_GRID_SPAN).contains(&span) {
            return None;
        }
        let count = (span + 1.5) as usize;
        if count == 0 {
            return None;
        }
        let grid = Self { first, step, count };
        let [start, end] = grid.domain();
        (start.is_finite() && end.is_finite() && start <= end).then_some(grid)
    }

    fn index(&self, frequency: f64) -> usize {
        let offset = ((frequency - self.first) / self.step + 0.5).max(0.0);
        (offset as usize).min(self.count - 1)
    }

    fn center(&self, channel: usize) -> f64 {
        self.first + channel as f64 * self.step
    }

    fn domain(&self) -> [f64; 2] {
        [self.first, self.center(self.count - 1)]
    }
}

fn collect_spectra(
    group: &SolveAccumulator,
    bins: &BTreeMap<i32, Vec<usize>>,
    occupied_channel_count: usize,
    antennas: &BTreeMap<i32, usize>,
    cuts: BandpassSolveCuts,
    control: SolveControl<'_>,
) -> Result<PolynomialSpectra, GainSolveError> {
    let mut sums = [BTreeMap::new(), BTreeMap::new()];
    let mut means = [BTreeMap::new(), BTreeMap::new()];
    let mut participation = vec![vec![0; occupied_channel_count]; antennas.len()];
    #[cfg_attr(
        not(feature = "solve-test-hooks"),
        expect(
            clippy::unused_enumerate_index,
            reason = "only test checkpoints use the index"
        )
    )]
    for (_index, (description, [a, b], receptor, spectrum)) in group
        .polynomial
        .iter()
        .flat_map(|data| data.spectra())
        .enumerate()
    {
        control.check()?;
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::PolynomialSpectrumStarted(_index));
        let Some(bins) = bins.get(&description) else {
            continue;
        };
        let (Some(&i), Some(&j)) = (antennas.get(&a), antennas.get(&b)) else {
            continue;
        };
        if i == j {
            continue;
        }
        let weight = f64::from(spectrum.weight);
        if !weight.is_finite() || weight <= 0.0 {
            continue;
        }
        for (channel, (&bin, &sample)) in
            bins.iter().zip(&spectrum.weighted_visibilities).enumerate()
        {
            if channel.is_multiple_of(256) {
                control.check()?;
            }
            if cuts.masks_polynomial_channel(channel, bins.len())
                || !sample.is_finite()
                || (sample.re == 0.0 && sample.im == 0.0)
            {
                continue;
            }
            let sample = Complex64::new(f64::from(sample.re), f64::from(sample.im));
            let (sum, total) = sums[receptor]
                .entry((i, j, bin))
                .or_insert((Complex64::default(), 0.0));
            *sum += sample;
            *total += weight;
            if cuts.normalize_visibilities {
                let (sum, total) = means[receptor]
                    .entry((i, j))
                    .or_insert((Complex64::default(), 0.0));
                *sum += sample;
                *total += weight;
            }
            participation[i][bin] += 1;
            participation[j][bin] += 1;
        }
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::PolynomialSpectrumFinished(_index));
    }
    #[cfg(feature = "solve-test-hooks")]
    control.observe(crate::solve_test_hooks::Checkpoint::PolynomialSpectraFinished);
    let [first, second] = sums;
    let [first_means, second_means] = means;
    let spectra = [(first, first_means), (second, second_means)].map(|(sum, means)| {
        sum.into_iter()
            .filter_map(|((a, b, channel), (visibility, weight))| {
                if !weight.is_finite() || weight <= 0.0 || !visibility.is_finite() {
                    return None;
                }
                let visibility = if let Some(&(sum, norm_weight)) = means.get(&(a, b)) {
                    if !norm_weight.is_finite() || norm_weight <= 0.0 || !sum.is_finite() {
                        return None;
                    }
                    let mean = sum / norm_weight;
                    if !mean.is_finite() || (mean.re == 0.0 && mean.im == 0.0) {
                        return None;
                    }
                    visibility / mean
                } else {
                    visibility
                };
                let averaged = visibility / weight;
                let norm = averaged.norm();
                (participation[a][channel] > 1
                    && participation[b][channel] > 1
                    && averaged.is_finite()
                    && norm.is_finite()
                    && norm > 0.0)
                    .then_some(VisibilitySample {
                        antennas: [a, b],
                        channel,
                        visibility: averaged,
                        weight,
                    })
            })
            .collect::<Vec<_>>()
    });
    Ok(PolynomialSpectra {
        samples: spectra,
        participation,
    })
}

fn all_connected_to(
    samples: &[VisibilitySample],
    active: &BTreeSet<usize>,
    reference: usize,
) -> bool {
    let mut adjacency = BTreeMap::<usize, Vec<usize>>::new();
    for sample in samples {
        let [a, b] = sample.antennas;
        adjacency.entry(a).or_default().push(b);
        adjacency.entry(b).or_default().push(a);
    }
    let mut visited = BTreeSet::from([reference]);
    let mut queue = VecDeque::from([reference]);
    while let Some(node) = queue.pop_front() {
        if let Some(neighbors) = adjacency.get(&node) {
            for &neighbor in neighbors {
                if visited.insert(neighbor) {
                    queue.push_back(neighbor);
                }
            }
        }
    }
    active.iter().all(|antenna| visited.contains(antenna))
}

fn equilibrate_and_invert(normal: &[f64], size: usize) -> Option<(Vec<f64>, Vec<f64>)> {
    let mut diag = Vec::with_capacity(size);
    for i in 0..size {
        let value = normal[i * size + i];
        if !value.is_finite() || value <= 0.0 {
            return None;
        }
        diag.push(value.sqrt());
    }
    let mut scaled = vec![0.0; size.checked_mul(size)?];
    for i in 0..size {
        for j in 0..size {
            let entry = normal[i * size + j] / (diag[i] * diag[j]);
            if !entry.is_finite() {
                return None;
            }
            scaled[i * size + j] = entry;
        }
    }
    let scaled_inverse = invert_symmetric_positive_definite(&scaled, size)?;
    Some((diag, scaled_inverse))
}

fn fit_coefficients(
    samples: &[VisibilitySample],
    bases: &[Vec<f64>],
    active: &BTreeSet<usize>,
    count: usize,
    phase_reference: Option<usize>,
    control: SolveControl<'_>,
) -> Result<Option<Vec<f64>>, GainSolveError> {
    control.check()?;
    let columns = active
        .iter()
        .filter(|&&index| Some(index) != phase_reference)
        .enumerate()
        .map(|(column, &index)| (index, column * count))
        .collect::<BTreeMap<_, _>>();
    let Some(size) = columns.len().checked_mul(count) else {
        return Ok(None);
    };
    if size == 0 {
        return Ok(Some(Vec::new()));
    }
    let Some(matrix_len) = size.checked_mul(size) else {
        return Ok(None);
    };
    // Every solved antenna must span at least `count` distinct channels, or its
    // `count`-column block in the normal matrix is algebraically rank-deficient.
    let mut antenna_channels = vec![BTreeSet::new(); columns.len()];
    for sample in samples {
        for antenna in sample.antennas {
            if let Some(&offset) = columns.get(&antenna) {
                antenna_channels[offset / count].insert(sample.channel);
            }
        }
    }
    if antenna_channels
        .iter()
        .any(|channels| channels.len() < count)
    {
        return Ok(None);
    }
    if let Some(reference) = phase_reference
        && !all_connected_to(samples, active, reference)
    {
        return Ok(None);
    }
    let mut max_weight = 0.0_f64;
    for sample in samples {
        if !sample.weight.is_finite() || sample.weight <= 0.0 {
            return Ok(None);
        }
        max_weight = max_weight.max(sample.weight);
    }
    if !max_weight.is_finite() || max_weight <= 0.0 {
        return Ok(None);
    }
    let phase = phase_reference.is_some();
    let signs = [1.0, if phase { -1.0 } else { 1.0 }];
    let mut fit_samples = Vec::with_capacity(samples.len());
    for sample in samples {
        let observed = if phase {
            sample.visibility.arg()
        } else {
            sample.visibility.norm().ln()
        };
        let weight = sample.weight / max_weight;
        if !observed.is_finite() || !weight.is_finite() || weight <= 0.0 {
            return Ok(None);
        }
        fit_samples.push(FitSample {
            basis: &bases[sample.channel][..count],
            terms: sample
                .antennas
                .map(|antenna| columns.get(&antenna).copied()),
            weight,
            observed,
        });
    }
    let mut normal = vec![0.0; matrix_len];
    for (index, sample) in fit_samples.iter().enumerate() {
        if index.is_multiple_of(256) {
            control.check()?;
        }
        for (left, left_sign) in sample.terms(signs) {
            for (i, &x) in sample.basis.iter().enumerate() {
                let weighted = sample.weight * left_sign * x;
                for (column, sign) in sample.terms(signs) {
                    for (j, &y) in sample.basis.iter().enumerate() {
                        normal[(left + i) * size + column + j] += weighted * sign * y;
                    }
                }
            }
        }
    }
    control.check()?;
    let Some((diag, scaled_inverse)) = equilibrate_and_invert(&normal, size) else {
        return Ok(None);
    };
    let mut coefficients = vec![0.0; size];
    let mut right = vec![0.0; size];
    // CLIC POLYANT starts phase coefficients at zero and uses the sine
    // of the baseline residual. Its normal matrix is constant across steps.
    for _ in 0..if phase { 100 } else { 1 } {
        right.fill(0.0);
        for (index, sample) in fit_samples.iter().enumerate() {
            if index.is_multiple_of(256) {
                control.check()?;
            }
            let residual = if phase {
                let predicted = sample
                    .terms(signs)
                    .map(|(offset, sign)| {
                        sign * dot(&coefficients[offset..offset + count], sample.basis)
                    })
                    .sum::<f64>();
                if !predicted.is_finite() {
                    return Ok(None);
                }
                (sample.observed - predicted).sin()
            } else {
                sample.observed
            };
            for (offset, sign) in sample.terms(signs) {
                for (index, &basis) in sample.basis.iter().enumerate() {
                    right[offset + index] += sign * sample.weight * basis * residual;
                }
            }
        }
        for (entry, &scale) in right.iter_mut().zip(&diag) {
            *entry /= scale;
            if !entry.is_finite() {
                return Ok(None);
            }
        }
        let mut update_norm = 0.0;
        for ((coefficient, &scale), row) in coefficients
            .iter_mut()
            .zip(&diag)
            .zip(scaled_inverse.chunks(size))
        {
            let update = dot(row, &right) / scale;
            if !update.is_finite() {
                return Ok(None);
            }
            *coefficient += update;
            if !coefficient.is_finite() {
                return Ok(None);
            }
            update_norm += update * update;
        }
        if !update_norm.is_finite() {
            return Ok(None);
        }
        if update_norm <= 1e-14 {
            break;
        }
    }
    Ok(Some(coefficients))
}

struct FitSample<'a> {
    basis: &'a [f64],
    terms: [Option<usize>; 2],
    weight: f64,
    observed: f64,
}

impl FitSample<'_> {
    fn terms(&self, signs: [f64; 2]) -> impl Iterator<Item = (usize, f64)> {
        self.terms
            .into_iter()
            .zip(signs)
            .filter_map(|(offset, sign)| offset.map(|offset| (offset, sign)))
    }
}

fn normalize_output(
    row: &mut BPolySolutionRow,
    receptor: usize,
    bases: &[Vec<f64>],
    participation: &[usize],
) {
    let amplitude = &mut row.amp_coefficients[receptor];
    let phase = &mut row.phase_coefficients[receptor];
    let mut log_amplitudes = Vec::new();
    let mut max_log = f64::NEG_INFINITY;
    let mut phasor = Complex64::default();
    let mut count = 0usize;
    for (basis, &coverage) in bases.iter().zip(participation) {
        if coverage > 3 {
            let log_amp = dot(amplitude, basis);
            let angle = dot(phase, basis);
            if !log_amp.is_finite() || !angle.is_finite() {
                continue;
            }
            max_log = max_log.max(log_amp);
            log_amplitudes.push(log_amp);
            phasor += Complex64::from_polar(1.0, angle);
            count += 1;
        }
    }
    if count > 0 {
        let mean_shifted = log_amplitudes
            .iter()
            .map(|&value| (value - max_log).exp())
            .sum::<f64>()
            / count as f64;
        let log_mean = max_log + mean_shifted.ln();
        if log_mean.is_finite()
            && let Some(offset) = amplitude.first_mut()
        {
            *offset -= 2.0 * log_mean;
        }
        let phase_offset = phasor.arg();
        if phase_offset.is_finite()
            && let Some(offset) = phase.first_mut()
        {
            *offset -= 2.0 * phase_offset;
        }
    }
}

fn dot(first: &[f64], second: &[f64]) -> f64 {
    first.iter().zip(second).map(|(a, b)| a * b).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bandpass::{BandpassSolveCombine, BandpassType};
    use crate::solve::{GainSolveInterval, GainSolveModelSource, RefAntSelector};
    use casa_ms::MsSelection;
    use std::path::PathBuf;

    fn dummy_bpoly_request(degamp: usize, degphase: usize) -> BandpassSolveRequest {
        BandpassSolveRequest {
            selection: MsSelection::default(),
            output_table: PathBuf::from("dummy.bpoly"),
            refant: RefAntSelector::AntennaId(0),
            prior_calibration_tables: Vec::new(),
            parang: false,
            combine: BandpassSolveCombine::default(),
            band_type: BandpassType::BPoly,
            normalize_average_amplitude: false,
            amplitude_degree: degamp,
            phase_degree: degphase,
            model_source: GainSolveModelSource::PointSource,
            solve_interval: GainSolveInterval::Infinite,
            frequency_interval: None,
            correlation_dependent_flags: false,
            smodel: [1.0, 0.0, 0.0, 0.0],
            cuts: Some(BandpassSolveCuts::CASA_DEFAULTS),
        }
    }

    #[test]
    fn frequency_grid_rejects_nan_and_overflow_spans() {
        let with_nan = [100.0e9, f64::NAN, 100.002e9];
        assert!(FrequencyGrid::new(&BTreeMap::from([(0, (with_nan.as_slice(), 1.0e6))])).is_none());

        let valid = [100.0e9, 100.001e9];
        assert!(FrequencyGrid::new(&BTreeMap::from([(0, (valid.as_slice(), f64::NAN))])).is_none());

        // Inter-SPW span (last - first) / step = 1e30 exceeds MAX_GRID_SPAN and must not saturate.
        let low_spw = [1.0, 2.0];
        let high_spw = [1.0e30];
        assert!(
            FrequencyGrid::new(&BTreeMap::from([
                (0, (low_spw.as_slice(), 1.0)),
                (1, (high_spw.as_slice(), 1.0)),
            ]))
            .is_none()
        );
    }

    #[test]
    fn fit_interval_rejects_degree_overflow_without_panicking() {
        let group = SolveAccumulator::new(0, 0, 0);
        let freqs = [100.0e9, 100.001e9, 100.002e9, 100.003e9];
        let map = BTreeMap::from([(0, (freqs.as_slice(), 1.0e6))]);
        let antennas = BTreeSet::from([0, 1, 2, 3]);
        let request = dummy_bpoly_request(usize::MAX, 1);
        let err = fit_interval(
            &group,
            &map,
            &antennas,
            0,
            &request,
            BandpassSolveCuts::CASA_DEFAULTS,
            SolveControl::default(),
        )
        .unwrap_err();
        assert!(matches!(err, BandpassSolveError::FitPolynomial { .. }));
    }

    #[test]
    fn fit_coefficients_rejects_underdetermined_antenna_disconnected_phase_and_handles_extreme_weights()
     {
        let nchan = 12usize;
        let count = 4usize;
        let bases: Vec<Vec<f64>> = (0..nchan)
            .map(|ch| {
                let mut v = vec![0.0; count];
                legacy_bpoly_basis(0.0, (nchan - 1) as f64, ch as f64, &mut v);
                v
            })
            .collect();

        // Reproduces CASA 6.7.7-19 bug Q3b: antenna 4 only appears in channel 5 for degree 3 (4 coeffs).
        let mut underdetermined = Vec::new();
        for a in 0..5usize {
            for b in a + 1..5usize {
                let chs: Vec<usize> = if a == 4 || b == 4 {
                    vec![5]
                } else {
                    (0..nchan).collect()
                };
                for ch in chs {
                    underdetermined.push(VisibilitySample {
                        antennas: [a, b],
                        channel: ch,
                        visibility: Complex64::from_polar(2.0 + 0.05 * ch as f64, 0.1 * ch as f64),
                        weight: 1.0,
                    });
                }
            }
        }
        let active5 = BTreeSet::from([0, 1, 2, 3, 4]);
        assert!(
            fit_coefficients(
                &underdetermined,
                &bases,
                &active5,
                count,
                None,
                SolveControl::default()
            )
            .unwrap()
            .is_none()
        );

        // Disconnected phase components {0,1} and {2,3} must return None.
        let mut disconnected = Vec::new();
        for ch in 0..nchan {
            for [a, b] in [[0, 1], [2, 3]] {
                disconnected.push(VisibilitySample {
                    antennas: [a, b],
                    channel: ch,
                    visibility: Complex64::from_polar(1.0, 0.2),
                    weight: 1.0,
                });
            }
        }
        let active4 = BTreeSet::from([0, 1, 2, 3]);
        assert!(
            fit_coefficients(
                &disconnected,
                &bases,
                &active4,
                2,
                Some(0),
                SolveControl::default()
            )
            .unwrap()
            .is_none()
        );

        // Scale invariance across extreme positive weights (1e-200 and 1e200).
        let make_samples = |weight: f64| {
            let mut out = Vec::new();
            for a in 0..4usize {
                for b in a + 1..4usize {
                    for ch in 0..nchan {
                        let x = 2.0 * ch as f64 / (nchan - 1) as f64 - 1.0;
                        let amp = ((0.1 * a as f64 + 0.2 * x) + (0.1 * b as f64 + 0.2 * x)).exp();
                        let phase = (0.3 * x) * (a as f64 - b as f64);
                        out.push(VisibilitySample {
                            antennas: [a, b],
                            channel: ch,
                            visibility: Complex64::from_polar(amp, phase),
                            weight,
                        });
                    }
                }
            }
            out
        };
        let unit = fit_coefficients(
            &make_samples(1.0),
            &bases,
            &active4,
            2,
            None,
            SolveControl::default(),
        )
        .unwrap()
        .unwrap();
        for extreme in [1.0e-200, 1.0e200] {
            let solved = fit_coefficients(
                &make_samples(extreme),
                &bases,
                &active4,
                2,
                None,
                SolveControl::default(),
            )
            .unwrap()
            .unwrap();
            for (u, s) in unit.iter().zip(&solved) {
                assert!((u - s).abs() < 1e-10, "weight={extreme}: {u} vs {s}");
            }
        }
    }

    #[test]
    fn normalize_output_handles_extreme_log_amplitudes_without_overflow_or_underflow() {
        let bases = vec![vec![0.5, -1.0], vec![0.5, 1.0]];
        let participation = vec![4, 4];
        for extreme_c0 in [2000.0, -2000.0] {
            let mut row = BPolySolutionRow {
                time_seconds: 0.0,
                interval_seconds: 0.0,
                field_id: 0,
                spw_id: 0,
                antenna_id: 0,
                scan_number: -1,
                observation_id: -1,
                valid_domain_hz: [100.0e9, 100.01e9],
                scale_factor: Complex32::new(1.0, 0.0),
                amp_coefficients: vec![vec![extreme_c0, 0.0], vec![0.0, 0.0]],
                phase_coefficients: vec![vec![0.5, 0.0], vec![0.0, 0.0]],
            };
            normalize_output(&mut row, 0, &bases, &participation);
            assert!(row.amp_coefficients[0][0].is_finite());
            assert!(row.amp_coefficients[0][0].abs() < 1e-10);
            assert!(row.phase_coefficients[0][0].abs() < 1e-10);
        }
    }
}
