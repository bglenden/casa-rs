// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn nearest_channel_index(
    channel_frequencies_hz: &[f64],
    frequency_hz: f64,
) -> Option<usize> {
    if !frequency_hz.is_finite() || channel_frequencies_hz.is_empty() {
        return None;
    }
    let (best_index, best_diff) = channel_frequencies_hz
        .iter()
        .enumerate()
        .filter(|(_, freq)| freq.is_finite())
        .map(|(index, channel_frequency_hz)| (index, (channel_frequency_hz - frequency_hz).abs()))
        .min_by(|left, right| left.1.total_cmp(&right.1))?;
    if channel_frequencies_hz.len() == 1 {
        return Some(best_index);
    }
    let best_freq = channel_frequencies_hz[best_index];
    let lower_neighbor = best_index
        .checked_sub(1)
        .map(|index| channel_frequencies_hz[index])
        .filter(|freq| freq.is_finite());
    let upper_neighbor = channel_frequencies_hz
        .get(best_index + 1)
        .copied()
        .filter(|freq| freq.is_finite());
    let query_delta = frequency_hz - best_freq;
    let directional_spacing = match (lower_neighbor, upper_neighbor) {
        (Some(low), Some(high)) => {
            if (low - best_freq) * query_delta > 0.0 {
                (low - best_freq).abs()
            } else if (high - best_freq) * query_delta > 0.0 {
                (high - best_freq).abs()
            } else {
                (low - best_freq).abs().min((high - best_freq).abs())
            }
        }
        (Some(neighbor), None) | (None, Some(neighbor)) => (neighbor - best_freq).abs(),
        (None, None) => return None,
    };
    (best_diff <= 0.5 * directional_spacing).then_some(best_index)
}

fn channel_center_tolerance_hz(source_channel_frequencies_hz: &[f64]) -> f64 {
    let min_spacing_hz = source_channel_frequencies_hz
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).abs())
        .filter(|spacing| spacing.is_finite() && *spacing > 0.0)
        .fold(f64::INFINITY, f64::min);
    if min_spacing_hz.is_finite() {
        min_spacing_hz * 1.0e-12
    } else {
        f64::EPSILON
    }
}

#[cfg(test)]
pub(super) fn spectral_interpolation_contributions(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    interpolation: CubeInterpolation,
    frequency_hz: f64,
) -> Vec<CubeChannelContribution> {
    let center_tolerance_hz = channel_center_tolerance_hz(source_channel_frequencies_hz);
    spectral_interpolation_contributions_with_tol(
        native_source_channel_frequencies_hz,
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        interpolation,
        frequency_hz,
        center_tolerance_hz,
        false,
    )
}

pub(super) fn spectral_model_contributions_with_tol(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    interpolation: CubeInterpolation,
    frequency_hz: f64,
    center_tolerance_hz: f64,
) -> Vec<CubeChannelContribution> {
    spectral_interpolation_contributions_with_tol(
        native_source_channel_frequencies_hz,
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        interpolation,
        frequency_hz,
        center_tolerance_hz,
        true,
    )
}

fn spectral_interpolation_contributions_with_tol(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    interpolation: CubeInterpolation,
    frequency_hz: f64,
    center_tolerance_hz: f64,
    clip_to_edge_channel: bool,
) -> Vec<CubeChannelContribution> {
    match interpolation {
        CubeInterpolation::Nearest => {
            if !frequency_hz.is_finite() || source_channel_frequencies_hz.is_empty() {
                return Vec::new();
            }
            if source_channel_frequencies_hz.len() == 1 {
                let half_width_hz = source_channel_widths_hz
                    .first()
                    .copied()
                    .filter(|w| w.is_finite())
                    .map(|w| 0.5 * w.abs())
                    .unwrap_or(f64::INFINITY);
                if (frequency_hz - source_channel_frequencies_hz[0]).abs() > half_width_hz {
                    return Vec::new();
                }
                return vec![CubeChannelContribution {
                    source_channel: 0,
                    source_frequency_hz: native_source_channel_frequencies_hz[0],
                    factor: 1.0,
                }];
            }
            nearest_channel_index(source_channel_frequencies_hz, frequency_hz)
                .map(|index| {
                    vec![CubeChannelContribution {
                        source_channel: index,
                        source_frequency_hz: native_source_channel_frequencies_hz[index],
                        factor: 1.0,
                    }]
                })
                .unwrap_or_default()
        }
        CubeInterpolation::Linear => linear_channel_contributions_with_tol(
            native_source_channel_frequencies_hz,
            source_channel_frequencies_hz,
            source_channel_widths_hz,
            frequency_hz,
            center_tolerance_hz,
            clip_to_edge_channel,
        ),
        CubeInterpolation::Cubic => cubic_channel_contributions_with_tol(
            native_source_channel_frequencies_hz,
            source_channel_frequencies_hz,
            source_channel_widths_hz,
            frequency_hz,
            center_tolerance_hz,
            clip_to_edge_channel,
        ),
    }
}

pub(super) fn build_output_channel_contributions(
    native_source_channel_frequencies_hz: &[f64],
    source_frequencies_for_interpolation: &[f64],
    source_channel_widths_for_interpolation: &[f64],
    output_frequencies_for_interpolation: &[f64],
    interpolation: CubeInterpolation,
) -> Vec<Vec<CubeChannelContribution>> {
    let center_tolerance_hz = channel_center_tolerance_hz(source_frequencies_for_interpolation);
    output_frequencies_for_interpolation
        .iter()
        .copied()
        .map(|output_frequency_hz| {
            spectral_interpolation_contributions_with_tol(
                native_source_channel_frequencies_hz,
                source_frequencies_for_interpolation,
                source_channel_widths_for_interpolation,
                interpolation,
                output_frequency_hz,
                center_tolerance_hz,
                false,
            )
        })
        .collect()
}

pub(super) fn build_source_channel_model_contributions(
    native_output_channel_frequencies_hz: &[f64],
    output_frequencies_for_interpolation: &[f64],
    output_channel_widths_for_interpolation: &[f64],
    source_frequencies_for_interpolation: &[f64],
    interpolation: CubeInterpolation,
) -> Vec<Vec<CubeChannelContribution>> {
    let center_tolerance_hz = channel_center_tolerance_hz(output_frequencies_for_interpolation);
    source_frequencies_for_interpolation
        .iter()
        .copied()
        .map(|source_frequency_hz| {
            spectral_model_contributions_with_tol(
                native_output_channel_frequencies_hz,
                output_frequencies_for_interpolation,
                output_channel_widths_for_interpolation,
                interpolation,
                source_frequency_hz,
                center_tolerance_hz,
            )
        })
        .collect()
}

pub(super) fn build_source_channel_output_map(
    source_channel_frequencies_hz: &[f64],
    output_channel_frequencies_hz: &[f64],
    output_channel_widths_hz: &[f64],
) -> Vec<Option<usize>> {
    if output_channel_frequencies_hz.is_empty() {
        return source_channel_frequencies_hz.iter().map(|_| None).collect();
    }
    if output_channel_frequencies_hz.len() == 1 {
        let center_hz = output_channel_frequencies_hz[0];
        let half_width_hz = output_channel_widths_hz
            .first()
            .copied()
            .map(|width| 0.5 * width.abs())
            .unwrap_or(f64::INFINITY);
        return source_channel_frequencies_hz
            .iter()
            .map(|frequency_hz| {
                (frequency_hz.is_finite()
                    && center_hz.is_finite()
                    && (*frequency_hz - center_hz).abs() <= half_width_hz)
                    .then_some(0)
            })
            .collect();
    }
    let first_hz = output_channel_frequencies_hz[0];
    let increment_hz = output_channel_frequencies_hz[1] - output_channel_frequencies_hz[0];
    if !(first_hz.is_finite() && increment_hz.is_finite() && increment_hz != 0.0) {
        return source_channel_frequencies_hz.iter().map(|_| None).collect();
    }
    let uniform = output_channel_frequencies_hz
        .windows(2)
        .all(|pair| ((pair[1] - pair[0]) - increment_hz).abs() <= 1.0e-6 * increment_hz.abs());
    if !uniform {
        return source_channel_frequencies_hz
            .iter()
            .copied()
            .map(|frequency_hz| nearest_channel_index(output_channel_frequencies_hz, frequency_hz))
            .collect();
    }
    let nchan = output_channel_frequencies_hz.len() as isize;
    source_channel_frequencies_hz
        .iter()
        .copied()
        .map(|frequency_hz| {
            if !frequency_hz.is_finite() {
                return None;
            }
            // Match CASA `FTMachine::matchChannel`: `Int(floor(c + 0.5))`.
            let pixel = ((frequency_hz - first_hz) / increment_hz + 0.5).floor() as isize;
            (pixel >= 0 && pixel < nchan).then_some(pixel as usize)
        })
        .collect()
}

pub(super) fn build_briggs_cube_weight_output_frequencies(
    output_channel_frequencies_hz: &[f64],
    output_channel_widths_hz: &[f64],
) -> Vec<f64> {
    if output_channel_frequencies_hz.is_empty() {
        return Vec::new();
    }
    let increment_hz = if output_channel_frequencies_hz.len() >= 2 {
        output_channel_frequencies_hz[1] - output_channel_frequencies_hz[0]
    } else {
        output_channel_widths_hz.first().copied().unwrap_or(0.0)
    };
    if !(increment_hz.is_finite() && increment_hz != 0.0) {
        return output_channel_frequencies_hz.to_vec();
    }
    let mut padded_frequencies_hz = Vec::with_capacity(output_channel_frequencies_hz.len() + 4);
    padded_frequencies_hz.push(output_channel_frequencies_hz[0] - 2.0 * increment_hz);
    padded_frequencies_hz.push(output_channel_frequencies_hz[0] - increment_hz);
    padded_frequencies_hz.extend_from_slice(output_channel_frequencies_hz);
    padded_frequencies_hz.push(
        output_channel_frequencies_hz[output_channel_frequencies_hz.len() - 1] + increment_hz,
    );
    padded_frequencies_hz.push(
        output_channel_frequencies_hz[output_channel_frequencies_hz.len() - 1] + 2.0 * increment_hz,
    );
    padded_frequencies_hz
}

pub(super) fn build_grid_channel_contributions(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    output_channel_frequencies_hz: &[f64],
    output_channel_widths_hz: &[f64],
    interpolation: CubeInterpolation,
) -> Vec<CubeGridChannelContributions> {
    let (grid_frequencies_hz, channel_map) = casa_grid_frequency_channel_map(
        source_channel_frequencies_hz,
        output_channel_frequencies_hz,
        output_channel_widths_hz,
        interpolation,
    );
    if interpolation == CubeInterpolation::Nearest
        && grid_frequencies_hz.len() == source_channel_frequencies_hz.len()
    {
        return grid_frequencies_hz
            .into_iter()
            .zip(channel_map)
            .enumerate()
            .filter_map(|(source_channel, (grid_frequency_hz, output_channel))| {
                let output_channel = output_channel?;
                let source_frequency_hz = native_source_channel_frequencies_hz
                    .get(source_channel)
                    .copied()?;
                Some(CubeGridChannelContributions {
                    output_channel,
                    grid_frequency_hz,
                    contributions: vec![CubeChannelContribution {
                        source_channel,
                        source_frequency_hz,
                        factor: 1.0,
                    }],
                })
            })
            .collect();
    }
    let center_tolerance_hz = channel_center_tolerance_hz(source_channel_frequencies_hz);
    grid_frequencies_hz
        .into_iter()
        .zip(channel_map)
        .filter_map(|(grid_frequency_hz, output_channel)| {
            let output_channel = output_channel?;
            let contributions = spectral_interpolation_contributions_with_tol(
                native_source_channel_frequencies_hz,
                source_channel_frequencies_hz,
                source_channel_widths_hz,
                interpolation,
                grid_frequency_hz,
                center_tolerance_hz,
                false,
            );
            (!contributions.is_empty()).then_some(CubeGridChannelContributions {
                output_channel,
                grid_frequency_hz,
                contributions,
            })
        })
        .collect()
}

pub(super) fn casa_grid_frequency_channel_map(
    source_channel_frequencies_hz: &[f64],
    output_channel_frequencies_hz: &[f64],
    output_channel_widths_hz: &[f64],
    interpolation: CubeInterpolation,
) -> (Vec<f64>, Vec<Option<usize>>) {
    if output_channel_frequencies_hz.is_empty() {
        return (Vec::new(), Vec::new());
    }
    if output_channel_frequencies_hz.len() == 1
        || interpolation == CubeInterpolation::Nearest
        || source_channel_frequencies_hz.len() == 1
    {
        let channel_map = build_source_channel_output_map(
            source_channel_frequencies_hz,
            output_channel_frequencies_hz,
            output_channel_widths_hz,
        );
        return (source_channel_frequencies_hz.to_vec(), channel_map);
    }

    let image_increment_hz = output_channel_frequencies_hz[1] - output_channel_frequencies_hz[0];
    let source_increment_hz = source_channel_frequencies_hz[1] - source_channel_frequencies_hz[0];
    if !(image_increment_hz.is_finite()
        && source_increment_hz.is_finite()
        && image_increment_hz != 0.0
        && source_increment_hz != 0.0)
    {
        return (
            output_channel_frequencies_hz.to_vec(),
            (0..output_channel_frequencies_hz.len()).map(Some).collect(),
        );
    }

    // Match CASA `FTMachine.cc:729` active threshold: `if (width > 1.0)`.
    let width = image_increment_hz.abs() / source_increment_hz.abs();
    if width <= 1.0 {
        return (
            output_channel_frequencies_hz.to_vec(),
            (0..output_channel_frequencies_hz.len()).map(Some).collect(),
        );
    }

    let min_vis_hz = source_channel_frequencies_hz
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    let max_vis_hz = source_channel_frequencies_hz
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    let mut min_image_hz = output_channel_frequencies_hz
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    let mut max_image_hz = output_channel_frequencies_hz
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    let image_width_hz = image_increment_hz.abs();
    if !((min_image_hz - image_width_hz / 2.0) <= max_vis_hz
        && (max_image_hz + image_width_hz / 2.0) >= min_vis_hz)
    {
        return (
            output_channel_frequencies_hz.to_vec(),
            output_channel_frequencies_hz.iter().map(|_| None).collect(),
        );
    }

    if min_image_hz < min_vis_hz
        && let Some(value) =
            nearest_bracketed_output_frequency(output_channel_frequencies_hz, min_vis_hz)
    {
        min_image_hz = value;
    }
    if max_image_hz > max_vis_hz
        && let Some(value) =
            nearest_bracketed_output_frequency(output_channel_frequencies_hz, max_vis_hz)
    {
        max_image_hz = value;
    }

    let interp_width_hz = (image_width_hz / width.floor()).copysign(source_increment_hz);
    let ninterp_f =
        (((max_image_hz - min_image_hz).abs() + image_width_hz) / interp_width_hz.abs()).ceil()
            + 2.0;
    if !ninterp_f.is_finite() || ninterp_f > regrid::MAX_REGRID_CHANNELS as f64 {
        return (
            output_channel_frequencies_hz.to_vec(),
            (0..output_channel_frequencies_hz.len()).map(Some).collect(),
        );
    }
    let ninterp = ninterp_f as usize;
    let mut first = if interp_width_hz > 0.0 {
        min_image_hz
    } else {
        max_image_hz
    };
    if interpolation == CubeInterpolation::Linear {
        first -= interp_width_hz;
    } else if interpolation == CubeInterpolation::Cubic {
        first -= 2.0 * interp_width_hz;
    }
    let start_edge_hz = image_width_hz / 2.0 - interp_width_hz.abs() / 2.0;
    if interp_width_hz > 0.0 {
        first -= start_edge_hz;
    } else {
        first += start_edge_hz;
    }
    let grid_frequencies_hz = (0..ninterp)
        .map(|index| first + index as f64 * interp_width_hz)
        .collect::<Vec<_>>();
    let half_image_width_hz = image_width_hz / 2.0;
    let out_ascending = output_channel_frequencies_hz[output_channel_frequencies_hz.len() - 1]
        >= output_channel_frequencies_hz[0];
    let channel_map = grid_frequencies_hz
        .iter()
        .copied()
        .map(|frequency_hz| {
            map_grid_frequency_to_output_channel(
                output_channel_frequencies_hz,
                out_ascending,
                half_image_width_hz,
                frequency_hz,
            )
        })
        .collect();
    (grid_frequencies_hz, channel_map)
}

fn map_grid_frequency_to_output_channel(
    output_channel_frequencies_hz: &[f64],
    ascending: bool,
    half_image_width_hz: f64,
    frequency_hz: f64,
) -> Option<usize> {
    let n = output_channel_frequencies_hz.len();
    if n == 0 || !frequency_hz.is_finite() {
        return None;
    }
    let idx = if ascending {
        output_channel_frequencies_hz.partition_point(|&out_hz| out_hz < frequency_hz)
    } else {
        output_channel_frequencies_hz.partition_point(|&out_hz| out_hz > frequency_hz)
    };
    let start = idx.saturating_sub(1);
    let end = (idx + 1).min(n);
    // Match `FTMachine.cc:777-781`: last `j` satisfying `[out - half, out + half)`.
    let mut matched = None;
    for (j, &output_hz) in output_channel_frequencies_hz
        .iter()
        .enumerate()
        .take(end)
        .skip(start)
    {
        if frequency_hz >= output_hz - half_image_width_hz
            && frequency_hz < output_hz + half_image_width_hz
        {
            matched = Some(j);
        }
    }
    matched
}

pub(super) fn nearest_bracketed_output_frequency(
    output_channel_frequencies_hz: &[f64],
    frequency_hz: f64,
) -> Option<f64> {
    output_channel_frequencies_hz
        .iter()
        .copied()
        .filter(|freq| freq.is_finite())
        .min_by(|left, right| {
            (left - frequency_hz)
                .abs()
                .total_cmp(&(right - frequency_hz).abs())
        })
}

#[cfg(test)]
pub(super) fn linear_channel_contributions(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frequency_hz: f64,
) -> Vec<CubeChannelContribution> {
    let center_tolerance_hz = channel_center_tolerance_hz(source_channel_frequencies_hz);
    linear_channel_contributions_with_tol(
        native_source_channel_frequencies_hz,
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        frequency_hz,
        center_tolerance_hz,
        false,
    )
}

#[cfg(test)]
pub(super) fn linear_channel_model_contributions(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frequency_hz: f64,
) -> Vec<CubeChannelContribution> {
    let center_tolerance_hz = channel_center_tolerance_hz(source_channel_frequencies_hz);
    linear_channel_contributions_with_tol(
        native_source_channel_frequencies_hz,
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        frequency_hz,
        center_tolerance_hz,
        true,
    )
}

/// Locate the bracketing interval `(lower_index, ascending)` for `frequency_hz`
/// on a monotonic channel axis, returning exact single-channel matches early.
enum BracketMatch {
    Empty,
    Single(usize),
    Interval(usize),
}

fn bracket_source_channel(
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frequency_hz: f64,
    center_tolerance_hz: f64,
    clip_to_edge_channel: bool,
) -> BracketMatch {
    let nchan = source_channel_frequencies_hz.len();
    if nchan == 0 || source_channel_widths_hz.len() != nchan || !frequency_hz.is_finite() {
        return BracketMatch::Empty;
    }
    if nchan == 1 {
        let center_hz = source_channel_frequencies_hz[0];
        let half_width_hz = source_channel_widths_hz[0].abs() / 2.0;
        if !(center_hz.is_finite() && half_width_hz.is_finite()) {
            return BracketMatch::Empty;
        }
        let low_edge_hz = center_hz - half_width_hz;
        let high_edge_hz = center_hz + half_width_hz;
        return if frequency_hz >= low_edge_hz && frequency_hz <= high_edge_hz {
            BracketMatch::Single(0)
        } else {
            BracketMatch::Empty
        };
    }

    let ascending = source_channel_frequencies_hz[nchan - 1] >= source_channel_frequencies_hz[0];
    let pos = if ascending {
        source_channel_frequencies_hz.partition_point(|&freq| freq < frequency_hz)
    } else {
        source_channel_frequencies_hz.partition_point(|&freq| freq > frequency_hz)
    };
    for (candidate, &center_hz) in source_channel_frequencies_hz
        .iter()
        .enumerate()
        .take(pos.min(nchan - 1) + 1)
        .skip(pos.saturating_sub(1))
    {
        if (center_hz - frequency_hz).abs() <= center_tolerance_hz {
            return BracketMatch::Single(candidate);
        }
    }

    let first_center_hz = source_channel_frequencies_hz[0];
    let last_index = nchan - 1;
    let last_center_hz = source_channel_frequencies_hz[last_index];
    if clip_to_edge_channel {
        if ascending {
            let first_outer_edge_hz = first_center_hz - source_channel_widths_hz[0].abs() / 2.0;
            let last_outer_edge_hz =
                last_center_hz + source_channel_widths_hz[last_index].abs() / 2.0;
            if first_outer_edge_hz <= frequency_hz && frequency_hz < first_center_hz {
                return BracketMatch::Single(0);
            }
            if last_center_hz < frequency_hz && frequency_hz <= last_outer_edge_hz {
                return BracketMatch::Single(last_index);
            }
        } else {
            let first_outer_edge_hz = first_center_hz + source_channel_widths_hz[0].abs() / 2.0;
            let last_outer_edge_hz =
                last_center_hz - source_channel_widths_hz[last_index].abs() / 2.0;
            if first_center_hz < frequency_hz && frequency_hz <= first_outer_edge_hz {
                return BracketMatch::Single(0);
            }
            if last_outer_edge_hz <= frequency_hz && frequency_hz < last_center_hz {
                return BracketMatch::Single(last_index);
            }
        }
    }

    if pos == 0 || pos >= nchan {
        return BracketMatch::Empty;
    }
    let lower_index = pos - 1;
    let a = source_channel_frequencies_hz[lower_index];
    let b = source_channel_frequencies_hz[pos];
    let in_bracket = if ascending {
        a <= frequency_hz && frequency_hz <= b
    } else {
        b <= frequency_hz && frequency_hz <= a
    };
    if in_bracket {
        BracketMatch::Interval(lower_index)
    } else {
        BracketMatch::Empty
    }
}

fn linear_channel_contributions_with_tol(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frequency_hz: f64,
    center_tolerance_hz: f64,
    clip_to_edge_channel: bool,
) -> Vec<CubeChannelContribution> {
    if native_source_channel_frequencies_hz.len() != source_channel_frequencies_hz.len() {
        return Vec::new();
    }
    let lower_index = match bracket_source_channel(
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        frequency_hz,
        center_tolerance_hz,
        clip_to_edge_channel,
    ) {
        BracketMatch::Empty => return Vec::new(),
        BracketMatch::Single(index) => {
            return vec![CubeChannelContribution {
                source_channel: index,
                source_frequency_hz: native_source_channel_frequencies_hz[index],
                factor: 1.0,
            }];
        }
        BracketMatch::Interval(lower_index) => lower_index,
    };

    let upper_index = lower_index + 1;
    let lower_freq = source_channel_frequencies_hz[lower_index];
    let upper_freq = source_channel_frequencies_hz[upper_index];
    let span = upper_freq - lower_freq;
    if !span.is_finite() || span == 0.0 {
        return vec![CubeChannelContribution {
            source_channel: lower_index,
            source_frequency_hz: native_source_channel_frequencies_hz[lower_index],
            factor: 1.0,
        }];
    }

    let upper_factor = ((frequency_hz - lower_freq) / span) as f32;
    let lower_factor = 1.0 - upper_factor;
    let mut contributions = Vec::with_capacity(2);
    if lower_factor > 0.0 {
        contributions.push(CubeChannelContribution {
            source_channel: lower_index,
            source_frequency_hz: native_source_channel_frequencies_hz[lower_index],
            factor: lower_factor,
        });
    }
    if upper_factor > 0.0 {
        contributions.push(CubeChannelContribution {
            source_channel: upper_index,
            source_frequency_hz: native_source_channel_frequencies_hz[upper_index],
            factor: upper_factor,
        });
    }
    contributions
}

/// 4-point Lagrange cubic polynomial interpolation weights matching casacore
/// `InterpolateArray1D::polynomialInterpolation` (and `casa-imaging-operator`'s
/// `Stencil::cubic`), shifting inward at the ends and using all available
/// points when fewer than 4 channels exist.
fn cubic_channel_contributions_with_tol(
    native_source_channel_frequencies_hz: &[f64],
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frequency_hz: f64,
    center_tolerance_hz: f64,
    clip_to_edge_channel: bool,
) -> Vec<CubeChannelContribution> {
    let nchan = source_channel_frequencies_hz.len();
    if native_source_channel_frequencies_hz.len() != nchan {
        return Vec::new();
    }
    let lower_index = match bracket_source_channel(
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        frequency_hz,
        center_tolerance_hz,
        clip_to_edge_channel,
    ) {
        BracketMatch::Empty => return Vec::new(),
        BracketMatch::Single(index) => {
            return vec![CubeChannelContribution {
                source_channel: index,
                source_frequency_hz: native_source_channel_frequencies_hz[index],
                factor: 1.0,
            }];
        }
        BracketMatch::Interval(lower_index) => lower_index,
    };

    const STENCIL: usize = 4;
    let len = nchan.min(STENCIL);
    let bracket = lower_index + 1;
    let first = if nchan <= STENCIL || bracket <= 1 {
        0
    } else if bracket < nchan - 1 {
        bracket - 2
    } else {
        nchan - STENCIL
    };

    let mut contributions = Vec::with_capacity(len);
    for i in 0..len {
        let xi = source_channel_frequencies_hz[first + i];
        let mut weight = 1.0_f64;
        let mut valid = true;
        for j in 0..len {
            if j == i {
                continue;
            }
            let xj = source_channel_frequencies_hz[first + j];
            let denom = xi - xj;
            if !denom.is_finite() || denom == 0.0 {
                valid = false;
                break;
            }
            weight *= (frequency_hz - xj) / denom;
        }
        if !valid || !weight.is_finite() {
            return linear_channel_contributions_with_tol(
                native_source_channel_frequencies_hz,
                source_channel_frequencies_hz,
                source_channel_widths_hz,
                frequency_hz,
                center_tolerance_hz,
                clip_to_edge_channel,
            );
        }
        let factor = weight as f32;
        if factor != 0.0 {
            contributions.push(CubeChannelContribution {
                source_channel: first + i,
                source_frequency_hz: native_source_channel_frequencies_hz[first + i],
                factor,
            });
        }
    }
    contributions
}
