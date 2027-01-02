// SPDX-License-Identifier: LGPL-3.0-or-later
//! Upfront execution and memory plan declaration for observation-boundary flagging (#1055).

use std::collections::BTreeMap;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, Catalogue, CorrelationRequest, FieldSelection, Grouping, Observation,
    PartitionId, Roles, TimeSelection, WeightRequest,
};

use crate::{FlagDataColumn, FlagDataMode, FlagDataRequest, FlaggingError};

use super::memory::FlaggingRunPolicy;
use super::rflag_growtime::{needs_matrix_scale_check, validate_matrix_scales_preflight};

/// Order of statistics reading vs flag mutation across passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationOrder {
    /// Read-only inspection (e.g., `summary`, or `action="calculate"`).
    ReadOnly,
    /// Single-pass streaming mutation directly on delivered batches.
    DirectStream,
    /// Multi-pass execution: complete all statistics/halo/scan reads before patching flags.
    StatisticsThenPatch,
}

/// Upfront plan declared before reading payloads or mutating flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlaggingPlan {
    /// Mode scheduled by this plan.
    pub mode: FlagDataMode,
    /// Maximum fit window span in time integrations (`1` for row/sample modes).
    pub fit_window_times: usize,
    /// Time boundary halo integrations carried across batch edges.
    pub halo_times: usize,
    /// Number of sequential passes over selected partitions (`1` or `2`).
    pub passes: u8,
    /// Estimated fixed extension/histogram state bytes per group/window.
    pub extension_state_bytes: usize,
    /// Read-vs-write ordering invariant.
    pub mutation_order: MutationOrder,
    /// Primary observation data group read and patched (`"base"`, `"corrected"`, `"model"`).
    pub data_group: String,
    /// Minimum live working-set bytes required for one group window.
    pub min_working_set_bytes: usize,
}

impl FlaggingPlan {
    /// Declare the execution plan and validate admission against `policy.budget_bytes`.
    ///
    /// # Errors
    /// Returns [`FlaggingError::ObservationOverBudget`] when even a single integration/fit window
    /// exceeds `policy.budget_bytes`, before reading or modifying any store payload.
    pub(crate) fn build(
        obs: &dyn Observation,
        selection: &ObservationSelection,
        request: &FlagDataRequest,
        write_flags: bool,
        policy: FlaggingRunPolicy,
    ) -> Result<Self, FlaggingError> {
        let data_group = resolve_primary_group(request).to_string();
        let (fit_window_times, halo_times, passes, mutation_order) =
            plan_shape(request, write_flags);
        let overflow = || FlaggingError::ObservationOverBudget {
            what: "flagging working set",
            required: usize::MAX,
            budget: policy.budget_bytes,
        };

        let cat = obs.catalogue();
        let mut max_per_time_bytes = 0usize;
        let mut max_chans = 0usize;
        let mut max_sample_mask_per_time = 0usize;
        for (&pid, chans) in &selection.channels_by_partition {
            let entry = cat.partition(pid);
            let n_bl = selection.baseline_indices(pid).len().max(1);
            let n_ch = chans.len().max(1);
            let n_corr = selection
                .correlation_indices(pid)
                .map_or(entry.correlations.len(), <[usize]>::len)
                .max(1);
            max_chans = max_chans.max(n_ch);
            let sample_mask = n_bl
                .checked_mul(n_ch)
                .and_then(|v| v.checked_mul(n_corr))
                .ok_or_else(overflow)?;
            max_sample_mask_per_time = max_sample_mask_per_time.max(sample_mask);

            let roles = roles_for_mode(
                request,
                selection,
                partition_needs_scan(request, selection, !entry.scans.is_empty()),
            );
            let probe = AccessRequest {
                partitions: vec![pid],
                data_group: data_group.clone(),
                roles,
                channels: 0..entry.frequencies_hz.len(),
                times: TimeSelection::All,
                fields: casa_observation::FieldSelection::All,
                weights: WeightRequest::Stored,
                correlations: CorrelationRequest::ALL,
                grouping: Grouping::None,
                batch_bytes: usize::MAX,
            };
            let est = obs
                .estimate(&probe)
                .map_err(|e| super::map_obs_error("<obs>".as_ref(), e))?;
            if let Some(part) = est.partitions.first() {
                max_per_time_bytes = max_per_time_bytes.max(part.held_bytes_per_time());
            }
        }

        let extension_state_bytes = match request.mode {
            FlagDataMode::Rflag => {
                let hist = max_chans.checked_mul(32).ok_or_else(overflow)?;
                let growtime = if request.extendflags && request.extension_enabled && write_flags {
                    max_sample_mask_per_time
                        .checked_mul(8)
                        .ok_or_else(overflow)?
                } else {
                    0
                };
                hist.checked_add(growtime).ok_or_else(overflow)?
            }
            FlagDataMode::Extend => {
                if request.growtime > 0.0 {
                    max_sample_mask_per_time
                        .checked_mul(16)
                        .ok_or_else(overflow)?
                } else {
                    0
                }
            }
            FlagDataMode::Tfcrop if request.extendflags && request.extension_enabled => {
                max_sample_mask_per_time
                    .checked_mul(16)
                    .ok_or_else(overflow)?
            }
            _ => 0,
        };
        let tfcrop_fit_bytes = if matches!(request.mode, FlagDataMode::Tfcrop) {
            max_sample_mask_per_time
                .checked_mul(fit_window_times)
                .and_then(|v| v.checked_mul(5))
                .ok_or_else(overflow)?
        } else {
            0
        };
        let min_payload_bytes = max_per_time_bytes
            .checked_add(tfcrop_fit_bytes)
            .ok_or_else(overflow)?;
        let mask_factor = halo_times
            .checked_mul(9)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(overflow)?;
        let min_masks_and_halo = max_sample_mask_per_time
            .checked_mul(mask_factor)
            .ok_or_else(overflow)?;
        let min_working_set_bytes = min_payload_bytes
            .checked_add(min_masks_and_halo)
            .and_then(|v| v.checked_add(extension_state_bytes))
            .ok_or_else(overflow)?;

        if min_working_set_bytes > policy.budget_bytes {
            return Err(FlaggingError::ObservationOverBudget {
                what: "flagging working set",
                required: min_working_set_bytes,
                budget: policy.budget_bytes,
            });
        }

        Ok(Self {
            mode: request.mode,
            fit_window_times,
            halo_times,
            passes,
            extension_state_bytes,
            mutation_order,
            data_group,
            min_working_set_bytes,
        })
    }
}

pub(super) fn resolve_primary_group(request: &FlagDataRequest) -> &'static str {
    if !matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) {
        return "base";
    }
    match request.data_column {
        FlagDataColumn::CorrectedData | FlagDataColumn::Residual => "corrected",
        FlagDataColumn::ModelData => "model",
        _ => "base",
    }
}

fn plan_shape(request: &FlagDataRequest, write_flags: bool) -> (usize, usize, u8, MutationOrder) {
    match request.mode {
        FlagDataMode::Summary => (1, 0, 1, MutationOrder::ReadOnly),
        FlagDataMode::Rflag => {
            let win = request.rflag_window.unwrap_or(3).max(1);
            let passes = if write_flags { 2 } else { 1 };
            let order = if write_flags {
                MutationOrder::StatisticsThenPatch
            } else {
                MutationOrder::ReadOnly
            };
            (win, win.saturating_sub(1), passes, order)
        }
        FlagDataMode::Tfcrop => {
            let order = if write_flags {
                MutationOrder::StatisticsThenPatch
            } else {
                MutationOrder::ReadOnly
            };
            (1, 0, 1, order)
        }
        FlagDataMode::Extend => (
            1,
            2,
            if write_flags { 2 } else { 1 },
            if write_flags {
                MutationOrder::StatisticsThenPatch
            } else {
                MutationOrder::ReadOnly
            },
        ),
        FlagDataMode::Quack => (
            1,
            0,
            if write_flags { 2 } else { 1 },
            if write_flags {
                MutationOrder::StatisticsThenPatch
            } else {
                MutationOrder::ReadOnly
            },
        ),
        _ => (
            1,
            0,
            1,
            if write_flags {
                MutationOrder::DirectStream
            } else {
                MutationOrder::ReadOnly
            },
        ),
    }
}

pub(crate) fn partition_needs_scan(
    request: &FlagDataRequest,
    selection: &ObservationSelection,
    partition_has_scans: bool,
) -> bool {
    partition_has_scans
        || selection.scan_ranges.is_some()
        || matches!(
            request.mode,
            FlagDataMode::Quack | FlagDataMode::Extend | FlagDataMode::Tfcrop | FlagDataMode::Rflag
        )
}

pub(crate) fn roles_for_mode(
    request: &FlagDataRequest,
    selection: &ObservationSelection,
    scan: bool,
) -> Roles {
    let needs_values = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    let needs_uvw =
        matches!(request.mode, FlagDataMode::Shadow) || selection.uv_intervals.is_some();
    Roles {
        values: needs_values,
        flags: true,
        weights: true,
        uvw: needs_uvw,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan,
    }
}

pub(super) fn validate_requested_data_groups(
    cat: &Catalogue,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    primary_group: &str,
) -> Result<(), FlaggingError> {
    let needs_data_group = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    let needs_model = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        if needs_data_group && entry.data_group(primary_group).is_none() {
            return Err(match request.mode {
                FlagDataMode::Clip => FlaggingError::MissingClipColumn,
                FlagDataMode::Tfcrop => FlaggingError::MissingTfcropColumn,
                _ => FlaggingError::MissingRflagColumn,
            });
        }
        if needs_model && entry.data_group("model").is_none() {
            return Err(match request.mode {
                FlagDataMode::Clip => FlaggingError::MissingClipColumn,
                FlagDataMode::Tfcrop => FlaggingError::MissingTfcropColumn,
                _ => FlaggingError::MissingRflagColumn,
            });
        }
    }
    Ok(())
}

pub(super) fn preflight_rflag_scales(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    policy: FlaggingRunPolicy,
) -> Result<(), FlaggingError> {
    if request.rflag_window.is_none() {
        return Ok(());
    }
    if request.timedev.is_some_and(|v| v > 0.0)
        && (request.timedevscale <= 0.0 || request.timedevscale.is_nan())
    {
        return Err(FlaggingError::InvalidRFlagScale("timedevscale"));
    }
    if request.freqdev.is_some_and(|v| v > 0.0)
        && (request.freqdevscale <= 0.0 || request.freqdevscale.is_nan())
    {
        return Err(FlaggingError::InvalidRFlagScale("freqdevscale"));
    }
    if needs_matrix_scale_check(request) {
        let cat = obs.catalogue();
        let mut pids_by_spw: BTreeMap<i32, Vec<PartitionId>> = BTreeMap::new();
        for &pid in selection.channels_by_partition.keys() {
            pids_by_spw
                .entry(cat.partition(pid).window.0 as i32)
                .or_default()
                .push(pid);
        }
        validate_matrix_scales_preflight(
            obs,
            selection,
            &pids_by_spw,
            request,
            plan,
            policy,
            MjdHighPrec::new(0.0, 0.0),
        )?;
    }
    Ok(())
}

pub(super) fn shadow_supports_time_centroid(
    obs: &dyn Observation,
    pid: PartitionId,
    data_group: &str,
    base_roles: Roles,
    n_ch: usize,
) -> bool {
    let probe = AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles: Roles {
            time_centroid: true,
            ..base_roles
        },
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    obs.estimate(&probe).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::rflag_growtime::test_util::{SyntheticRowSpec, build_synthetic_ms};
    use crate::observation::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use tempfile::tempdir;

    #[test]
    fn rflag_window_usize_max_refuses_overflow_without_wrapping() {
        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "plan_overflow.ms", 2, 2, &[r]);
        let req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            rflag_window: Some(usize::MAX),
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let err = run_observation_flagdata_with_policy(
            &ms,
            &req,
            false,
            FlaggingRunPolicy {
                budget_bytes: usize::MAX,
                batch_bytes: 4096,
            },
        )
        .expect_err("rflag_window=usize::MAX must refuse via checked overflow");
        assert!(matches!(
            err,
            FlaggingError::ObservationOverBudget {
                what: "flagging working set",
                required: usize::MAX,
                budget: usize::MAX,
            }
        ));
    }

    #[test]
    fn antint_uses_base_group_and_skips_visibility_values() {
        let req = FlagDataRequest {
            mode: FlagDataMode::Antint,
            data_column: FlagDataColumn::CorrectedData,
            ..FlagDataRequest::default()
        };
        assert_eq!(resolve_primary_group(&req), "base");
        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "plan_antint.ms", 2, 2, &[r]);
        let obs = casa_ms::observation_io::open(&ms, &Default::default()).unwrap();
        let sel = ObservationSelection::resolve(obs.as_ref(), "", &req.selection).unwrap();
        let roles = roles_for_mode(&req, &sel, true);
        assert!(!roles.values);
        assert!(roles.flags);
        assert!(!roles.uvw);
    }
}
