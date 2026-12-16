// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn finalize_averaged_axis_value(
    axis: MsAxis,
    accumulator: &AveragedPointAccumulator,
    scalar_average: bool,
    avgtime_enabled: bool,
    use_x_samples: bool,
    reference_time_average: bool,
) -> Option<f64> {
    if axis.is_visibility_math() {
        let samples = if use_x_samples {
            &accumulator.x_visibility
        } else {
            &accumulator.y_visibility
        };
        return samples.project(axis, scalar_average, reference_time_average);
    }
    match axis {
        MsAxis::Time => {
            let stats = accumulator
                .numeric_axis_samples
                .iter()
                .find(|(candidate, _)| *candidate == axis)
                .map(|(_, stats)| *stats)?;
            if avgtime_enabled {
                if stats.count == 1 {
                    return Some(stats.min - accumulator.time_interval.mean()? / 2.0);
                }
                return Some(stats.min + (stats.max - stats.min) / 2.0);
            }
            stats.mean()
        }
        MsAxis::Flag => accumulator
            .has_flag_samples
            .then_some(if accumulator.any_flag_sample {
                1.0
            } else {
                0.0
            }),
        MsAxis::FlagRow => accumulator
            .has_flag_row_samples
            .then_some(if accumulator.any_flag_row { 1.0 } else { 0.0 }),
        _ => accumulator
            .numeric_axis_samples
            .iter()
            .find(|(candidate, _)| *candidate == axis)
            .and_then(|(_, stats)| stats.mean()),
    }
}
