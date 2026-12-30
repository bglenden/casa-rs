// SPDX-License-Identifier: LGPL-3.0-or-later
//! Source and opening probe rules for MSv2 weights.

use super::index::{Grid, PartitionKey};
use casa_observation::{DataGroupEntry, WeightRequest, WeightRule, WeightSource};

/// What the weights role of data group `group` delivers under `request`,
/// on a MAIN with or without `WEIGHT_SPECTRUM` and `SIGMA_SPECTRUM`: the
/// group's stored weights, or 1/σ² from `SIGMA_SPECTRUM` when MAIN has both
/// it and `WEIGHT_SPECTRUM` (CASA's rule, `VisBufferImpl2`), else from
/// `SIGMA`. Every MSv2 has `SIGMA`, so no fallback is taken.
pub(super) fn weight_source(
    request: WeightRequest,
    group: &DataGroupEntry,
    spectral_weights: bool,
    spectral_sigmas: bool,
) -> WeightSource {
    match request {
        WeightRequest::Stored => WeightSource {
            rule: WeightRule::Stored,
            variable: group.weights.clone(),
            per_channel: spectral_weights,
        },
        WeightRequest::InverseSigmaSquared { .. } | WeightRequest::Observed { .. } => {
            let per_channel = spectral_sigmas
                && (spectral_weights || matches!(request, WeightRequest::Observed { .. }));
            WeightSource {
                rule: WeightRule::InverseSigmaSquared,
                variable: if per_channel {
                    "SIGMA_SPECTRUM"
                } else {
                    "SIGMA"
                }
                .to_string(),
                per_channel,
            }
        }
    }
}

/// The weight extent's first row by time and then physical row number,
/// and the number of immediately following grids that share that probe.
pub(super) fn weight_probe_row(
    key: &PartitionKey<'_>,
    grid: &Grid,
    later: &[(PartitionKey<'_>, Grid)],
    unsplit: bool,
) -> (usize, usize) {
    let mut first = (grid.times_s[0], grid.first_time_row());
    let mut siblings = 0;
    for (_, sibling) in later
        .iter()
        .take_while(|(other, _)| key.same_weight_partition(other, unsplit))
    {
        let candidate = (sibling.times_s[0], sibling.first_time_row());
        if candidate
            .0
            .total_cmp(&first.0)
            .then(candidate.1.cmp(&first.1))
            .is_lt()
        {
            first = candidate;
        }
        siblings += 1;
    }
    (first.1, siblings)
}
