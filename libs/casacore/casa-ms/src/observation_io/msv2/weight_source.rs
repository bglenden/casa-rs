// SPDX-License-Identifier: LGPL-3.0-or-later
//! Source and opening probe rules for MSv2 weights.

use super::index::{Grid, PartitionKey};
use casa_observation::{DataGroupEntry, WeightRequest, WeightRule, WeightSource};

/// What the weights role of data group `group` delivers under `request`,
/// on a MAIN with or without `WEIGHT_SPECTRUM` and `SIGMA_SPECTRUM`:
/// - [`WeightRequest::Stored`]: the group's stored weights (`WEIGHT_SPECTRUM`
///   when `spectral_weights` is true, else `WEIGHT`);
/// - [`WeightRequest::InverseSigmaSquared`]: 1/σ² from `SIGMA_SPECTRUM` when
///   MAIN has both it and `WEIGHT_SPECTRUM` (CASA's rule, `VisBufferImpl2`),
///   else from `SIGMA`;
/// - [`WeightRequest::Observed`]: 1/σ² from `SIGMA_SPECTRUM` whenever
///   `spectral_sigmas` is true (even without `WEIGHT_SPECTRUM`), else from
///   `SIGMA`.
///
/// Every MSv2 has `SIGMA`, so no fallback is taken.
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

#[cfg(test)]
mod tests {
    use casa_core::measures::direction::DirectionRef;
    use casa_observation::{
        AntennaId, FieldId, OrderedBaseline, ScanId, SigmaFallback, UvwFrame, VisibilityUnits,
        WeightRequest, WeightRule,
    };

    use super::*;

    fn group(weights: &str) -> DataGroupEntry {
        DataGroupEntry {
            name: "base".to_string(),
            visibilities: "DATA".to_string(),
            flags: "FLAG".to_string(),
            weights: weights.to_string(),
            uvw: "UVW".to_string(),
            units: VisibilityUnits::Undeclared,
            uvw_frame: UvwFrame {
                effective: DirectionRef::J2000,
                stored_label: None,
            },
        }
    }

    fn key(ddid: i32, field: Option<i32>, processor: i32) -> PartitionKey<'static> {
        PartitionKey {
            data_description: ddid,
            obs_mode: "OBSERVE_TARGET",
            observation: 0,
            ephemeris: None,
            feeds: [0, 0],
            field,
            scan: None,
            processor,
        }
    }

    fn grid(time_s: f64, first_row: u32) -> Grid {
        Grid {
            times_s: vec![time_s],
            field_per_time: vec![FieldId(0)],
            scan_per_time: vec![ScanId(0)],
            baselines: vec![OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            }],
            cells: vec![first_row],
            rows: 1,
            states: vec![0],
            array: Some(0),
        }
    }

    #[test]
    fn weight_source_precedence_matches_stored_solve_and_observed_rules() {
        for spectral_weights in [false, true] {
            let stored_col = if spectral_weights {
                "WEIGHT_SPECTRUM"
            } else {
                "WEIGHT"
            };
            let entry = group(stored_col);
            for spectral_sigmas in [false, true] {
                let stored = weight_source(
                    WeightRequest::Stored,
                    &entry,
                    spectral_weights,
                    spectral_sigmas,
                );
                assert_eq!(stored.rule, WeightRule::Stored);
                assert_eq!(stored.variable, stored_col);
                assert_eq!(stored.per_channel, spectral_weights);

                let solve = weight_source(
                    WeightRequest::InverseSigmaSquared {
                        fallback: SigmaFallback::Refuse,
                    },
                    &entry,
                    spectral_weights,
                    spectral_sigmas,
                );
                assert_eq!(solve.rule, WeightRule::InverseSigmaSquared);
                assert_eq!(solve.per_channel, spectral_weights && spectral_sigmas);
                assert_eq!(
                    solve.variable,
                    if spectral_weights && spectral_sigmas {
                        "SIGMA_SPECTRUM"
                    } else {
                        "SIGMA"
                    }
                );

                let observed = weight_source(
                    WeightRequest::Observed {
                        fallback: SigmaFallback::Refuse,
                    },
                    &entry,
                    spectral_weights,
                    spectral_sigmas,
                );
                assert_eq!(observed.rule, WeightRule::InverseSigmaSquared);
                assert_eq!(observed.per_channel, spectral_sigmas);
                assert_eq!(
                    observed.variable,
                    if spectral_sigmas {
                        "SIGMA_SPECTRUM"
                    } else {
                        "SIGMA"
                    }
                );
            }
        }
    }

    #[test]
    fn weight_probe_row_breaks_ties_by_total_cmp_then_row_and_respects_unsplit() {
        let base_key = key(0, Some(0), 0);
        let base_grid = grid(0.0, 20);
        let later = vec![
            // Same explicit split/processor (adaptive sibling): same time +0.0, lower row 10.
            (key(0, Some(0), 0), grid(0.0, 10)),
            // Different field/processor: included only when unsplit == true; -0.0 < +0.0 by total_cmp.
            (key(0, Some(1), 1), grid(-0.0, 99)),
            // Different DDID: stops sibling scan even when unsplit == true.
            (key(1, Some(0), 0), grid(-100.0, 0)),
        ];

        assert_eq!(
            weight_probe_row(&base_key, &base_grid, &later, false),
            (10, 1)
        );
        assert_eq!(
            weight_probe_row(&base_key, &base_grid, &later, true),
            (99, 2)
        );
    }
}
