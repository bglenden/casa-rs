// SPDX-License-Identifier: LGPL-3.0-or-later
//! Upfront execution and memory plan declaration for observation-boundary flagging (#1055).

use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, CorrelationRequest, Grouping, Observation, Roles, TimeSelection, WeightRequest,
};

use crate::{FlagDataColumn, FlagDataMode, FlagDataRequest, FlaggingError};

use super::memory::FlaggingRunPolicy;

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
        let roles = roles_for_mode(request);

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
            max_sample_mask_per_time = max_sample_mask_per_time.max(n_bl * n_ch * n_corr);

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
            if let Ok(est) = obs.estimate(&probe)
                && let Some(part) = est.partitions.first()
            {
                max_per_time_bytes = max_per_time_bytes.max(part.held_bytes_per_time());
            }
        }

        let extension_state_bytes = match request.mode {
            FlagDataMode::Rflag => max_chans * 16 * 2, // time + freq histograms
            FlagDataMode::Extend => max_sample_mask_per_time * 16,
            _ if request.extendflags
                && matches!(request.mode, FlagDataMode::Tfcrop | FlagDataMode::Rflag) =>
            {
                max_sample_mask_per_time * 16
            }
            _ => 0,
        };
        let min_payload_bytes =
            max_per_time_bytes.saturating_add(if matches!(request.mode, FlagDataMode::Tfcrop) {
                max_sample_mask_per_time * fit_window_times * 5
            } else {
                0
            });
        let min_masks_and_halo = max_sample_mask_per_time.saturating_mul(1 + halo_times * 9); // patch bool + halo (Complex32/f64 + flag)
        let min_working_set_bytes = min_payload_bytes
            .saturating_add(min_masks_and_halo)
            .saturating_add(extension_state_bytes);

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
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag | FlagDataMode::Antint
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

pub(crate) fn roles_for_mode(request: &FlagDataRequest) -> Roles {
    let needs_values = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag | FlagDataMode::Antint
    ) && !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    let needs_uvw = matches!(request.mode, FlagDataMode::Shadow)
        || request
            .selection
            .uvrange
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*");
    Roles {
        values: needs_values,
        flags: true,
        weights: true,
        uvw: needs_uvw,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    }
}
