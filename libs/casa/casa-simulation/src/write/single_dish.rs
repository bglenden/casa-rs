// SPDX-License-Identifier: LGPL-3.0-or-later
//! The total-power predictions in a write batch: after the model images
//! are degridded into DATA, each `predict` after `setoptions(ftmachine='sd')`
//! covering a row's scan adds its pointing's samples to the row, if it is an
//! unflagged autocorrelation ([`crate::predict::SingleDishPrediction`]).

use num_complex::Complex32;

use super::geometry::RowGeometry;
use crate::session::observe::Scan;
use crate::session::plan::DataPhase as DataPlan;

/// Add the total-power predictions `plan` holds to `data`, the batch's DATA
/// of `rows` (`samples` cells a row), for each run of `runs` (scan, first
/// row, rows).
pub(super) fn add_single_dish(
    (scans, rows): (&[Scan], &[RowGeometry]),
    plan: &DataPlan,
    runs: &[(usize, usize, usize)],
    (data, correlations, channel_range): (&mut [Complex32], usize, std::ops::Range<usize>),
) {
    let samples = correlations * channel_range.len();
    let sample_range = channel_range.start * correlations..channel_range.end * correlations;
    for &(scan, start, count) in runs {
        let window = scans[scan].data_description_id;
        for prediction in plan.single_dish_for_scan(scan) {
            for row in start..start + count {
                let geometry = &rows[row];
                // `SDGrid::get` predicts no row it flags, nor (here) a
                // cross-correlation.
                if geometry.antenna1 != geometry.antenna2 || geometry.flagged {
                    continue;
                }
                let values =
                    prediction.samples_at(scan, window, geometry.time_s, geometry.antenna1);
                let Some(slice) = values.get(sample_range.clone()) else {
                    continue;
                };
                for (cell, value) in data[row * samples..(row + 1) * samples]
                    .iter_mut()
                    .zip(slice)
                {
                    *cell += *value;
                }
            }
        }
    }
}
