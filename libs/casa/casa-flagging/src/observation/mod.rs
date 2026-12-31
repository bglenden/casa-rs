// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming, memory-bounded flagging execution over [`casa_observation`] (#1055).

#[cfg(test)]
mod autocorr_tests;
mod extend;
mod geometry;
mod memory;
mod plan;
mod rflag;
mod rflag_growtime;
mod streaming;
mod summary;
mod tfcrop;

use std::collections::VecDeque;
use std::path::Path;

use casa_ms::observation_io::UpdateSession;
use casa_observation::{
    AccessRequest, BatchAddress, CorrelationRequest, FieldId, FieldSelection, Grouping,
    Observation, ObservationError, PartitionId, PatchValues, Roles, ScanId, TimeSelection, Updater,
    WeightRequest,
};
use ndarray::Array3;

use crate::{FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError};

pub use memory::{FlaggingMemoryBuckets, FlaggingRunPolicy, ObservationFlagReport};
pub use plan::{FlaggingPlan, MutationOrder};

pub(crate) struct FlaggingUpdate<'s> {
    session: &'s UpdateSession,
    index: usize,
}

impl FlaggingUpdate<'_> {
    fn updater(&self, access: &AccessRequest) -> Result<Box<dyn Updater + '_>, ObservationError> {
        self.session.updater(access, &[self.index])
    }
}

/// Execute native `flagdata` over the observation boundary (`open` / `open_update`)
/// using the host default memory policy.
///
/// Works uniformly on both MSv2 and MSv4 MeasurementSets.
///
/// # Errors
/// Returns typed [`FlaggingError`] variants for unsupported parameters (`#1055`),
/// budget refusals, invalid selectors, or I/O failures.
pub fn run_observation_flagdata(
    path: &Path,
    request: &FlagDataRequest,
    write_flags: bool,
) -> Result<FlagDataReport, FlaggingError> {
    Ok(run_observation_flagdata_with_policy(
        path,
        request,
        write_flags,
        FlaggingRunPolicy::default(),
    )?
    .report)
}

/// Execute native `flagdata` over the observation boundary under an explicit memory/batch policy,
/// returning peak memory telemetry alongside the report.
///
/// # Errors
/// Returns [`FlaggingError::ObservationOverBudget`] when peak live memory would exceed `policy.budget_bytes`,
/// or [`FlaggingError::ObservationUnsupported`] for unsupported store features.
pub fn run_observation_flagdata_with_policy(
    path: &Path,
    request: &FlagDataRequest,
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<ObservationFlagReport, FlaggingError> {
    preflight(request)?;
    streaming::run_single(path, request, write_flags, policy)
}

/// Execute a list of `flagdata` agent requests sequentially over the observation boundary.
///
/// # Errors
/// Returns the first validation, budget, or storage error encountered.
pub fn run_observation_program(
    path: &Path,
    requests: &[FlagDataRequest],
    write_flags: bool,
) -> Result<Vec<Option<FlagDataReport>>, FlaggingError> {
    for (idx, req) in requests.iter().enumerate() {
        if let Some(reason) = req.automatic_average_vector {
            return Err(FlaggingError::InvalidAutomaticAverageVector(reason));
        }
        preflight(req)?;
        if !write_flags
            && requests.len() > 1
            && idx + 1 < requests.len()
            && !matches!(req.mode, FlagDataMode::Summary | FlagDataMode::Rflag)
        {
            return Err(FlaggingError::ObservationUnsupported {
                parameter: "list",
                reason: "multi-agent flagdata programs mixing mutating modes with action='calculate' require MSv2 or action='apply' (#1055)".into(),
            });
        }
    }
    if write_flags
        && casa_ms::observation_io::is_msv4_store(path)
        && requests
            .iter()
            .any(|request| request.flagbackup && request.mode != FlagDataMode::Summary)
    {
        return streaming::run_backed_program(path, requests, FlaggingRunPolicy::default());
    }

    let mut reports = Vec::with_capacity(requests.len());
    for req in requests {
        let report = streaming::run_single(path, req, write_flags, FlaggingRunPolicy::default())?;
        reports.push(Some(report.report));
    }
    Ok(reports)
}

fn preflight(request: &FlagDataRequest) -> Result<(), FlaggingError> {
    if request
        .selection
        .msselect
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "msselect",
            reason: "taql/msselect is unsupported on the observation boundary (#1055)".into(),
        });
    }
    if matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag | FlagDataMode::Antint
    ) && matches!(
        request.data_column,
        FlagDataColumn::FloatData
            | FlagDataColumn::Cparam
            | FlagDataColumn::Fparam
            | FlagDataColumn::ParamErr
            | FlagDataColumn::Snr
    ) {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "datacolumn",
            reason: format!(
                "datacolumn {} is unsupported on the observation boundary (#1055)",
                request.data_column.name()
            ),
        });
    }
    if matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && request
        .clip_channel_bins
        .as_deref()
        .is_some_and(|b| b.iter().any(|&w| w > 1))
    {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "channelavg",
            reason: "pre-averaging flagdata agents on MSv4 require transform first (#1055)".into(),
        });
    }
    if matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && request
        .clip_time_bin
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "timeavg",
            reason: "pre-averaging flagdata agents on MSv4 require transform first (#1055)".into(),
        });
    }
    Ok(())
}

pub(crate) fn any_finite_weight(
    weights: ndarray::ArrayView3<'_, f32>,
    s: usize,
    sel_chans: &[usize],
    corr_indices: &[usize],
) -> bool {
    corr_indices
        .iter()
        .any(|&p| sel_chans.iter().any(|&c| weights[[s, c, p]].is_finite()))
}

#[derive(Default, Clone, Copy)]
pub(crate) struct TimeChunkTracker {
    pub(crate) prev_field: Option<FieldId>,
    pub(crate) prev_scan: Option<ScanId>,
    pub(crate) chunk_start_s: Option<f64>,
    pub(crate) chunk_id: usize,
}

impl TimeChunkTracker {
    pub(crate) fn advance(
        &mut self,
        field: FieldId,
        scan: ScanId,
        mjd_s: f64,
        request: &FlagDataRequest,
    ) -> (usize, bool) {
        let mut broke = false;
        if self.prev_field.is_some_and(|f| f != field)
            || (!request.combinescans && self.prev_scan.is_some_and(|s| s != scan))
            || request
                .time_chunk
                .is_some_and(|tc| tc > 0.0 && self.chunk_start_s.is_some_and(|st| mjd_s - st >= tc))
        {
            broke = true;
            self.chunk_id += 1;
            self.chunk_start_s = Some(mjd_s);
        } else if self.prev_scan.is_none() {
            self.chunk_start_s = Some(mjd_s);
        }
        self.prev_field = Some(field);
        self.prev_scan = Some(scan);
        (self.chunk_id, broke)
    }
}

pub(crate) struct PendingBatchPatch {
    pub(crate) batch_ord: usize,
    pub(crate) address: BatchAddress,
    pub(crate) mask: Array3<bool>,
    pub(crate) any_changed: bool,
    pub(crate) released_times: usize,
    pub(crate) total_times: usize,
}

pub(crate) fn update_pending_queued(
    pending: &VecDeque<PendingBatchPatch>,
    tracker: &mut memory::MemoryTracker,
    label: &'static str,
) -> Result<(), FlaggingError> {
    let queued_bytes: usize = pending.iter().map(|b| b.mask.len() + 128).sum();
    tracker.set_queued(label, queued_bytes)
}

pub(crate) fn mark_skipped_time(pending: &mut VecDeque<PendingBatchPatch>, batch_ord: usize) {
    if let Some(target) = pending.iter_mut().find(|b| b.batch_ord == batch_ord) {
        target.released_times += 1;
    }
}

pub(crate) fn flush_completed_batches(
    pending: &mut VecDeque<PendingBatchPatch>,
    updater: &mut Option<Box<dyn Updater + '_>>,
    tracker: &mut memory::MemoryTracker,
    label: &'static str,
) -> Result<(), FlaggingError> {
    while pending
        .front()
        .is_some_and(|b| b.released_times >= b.total_times)
    {
        let finished = pending.pop_front().expect("front exists");
        if finished.any_changed
            && let Some(up) = updater.as_deref_mut()
        {
            up.write_at(
                &finished.address,
                &[PatchValues::Flags {
                    set: Some(finished.mask.view()),
                    clear: None,
                }],
            )
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        }
    }
    update_pending_queued(pending, tracker, label)
}

pub(crate) fn bind_uniform_updater<'s>(
    obs: &dyn Observation,
    session: Option<&'s FlaggingUpdate<'s>>,
    pids: &[PartitionId],
    data_group: &str,
    roles: Roles,
    batch_bytes: usize,
) -> Result<Option<Box<dyn Updater + 's>>, FlaggingError> {
    let Some(s) = session else {
        return Ok(None);
    };
    let Some(&first) = pids.first() else {
        return Ok(None);
    };
    let cat = obs.catalogue();
    let n_ch = cat.partition(first).frequencies_hz.len();
    if !pids
        .iter()
        .all(|&pid| cat.partition(pid).frequencies_hz.len() == n_ch)
    {
        return Ok(None);
    }
    let probe = AccessRequest {
        partitions: pids.to_vec(),
        data_group: data_group.to_string(),
        roles,
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let est = obs
        .estimate(&probe)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let min_time_bytes = est
        .partitions
        .iter()
        .map(casa_observation::PartitionEstimate::held_bytes_per_time)
        .max()
        .unwrap_or(1)
        .max(1);
    let req = AccessRequest {
        batch_bytes: batch_bytes.max(min_time_bytes),
        ..probe
    };
    s.updater(&req)
        .map(Some)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))
}

pub(crate) fn sync_model_batch(
    model_trav: &mut Option<casa_observation::Traversal<'_>>,
    model_buf: &mut casa_observation::BatchBuffers,
    expected_times: usize,
) -> Result<bool, FlaggingError> {
    let Some(m_trav) = model_trav else {
        return Ok(false);
    };
    loop {
        match m_trav
            .next(model_buf)
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
        {
            Some(casa_observation::ReadEvent::Batch(mb)) => {
                if mb.times() != expected_times {
                    return Err(FlaggingError::MutateFlags {
                        path: "<obs>".to_string(),
                        reason: "model traversal batch size diverged from visibility batch"
                            .to_string(),
                    });
                }
                return Ok(true);
            }
            Some(_) => continue,
            None => {
                return Err(FlaggingError::MutateFlags {
                    path: "<obs>".to_string(),
                    reason: "model traversal ended before visibility traversal".to_string(),
                });
            }
        }
    }
}

pub(crate) fn map_obs_error(path: &Path, err: ObservationError) -> FlaggingError {
    match err {
        ObservationError::OverBudget {
            what,
            required,
            budget,
        } => FlaggingError::ObservationOverBudget {
            what,
            required,
            budget,
        },
        ObservationError::Unsupported { what } => FlaggingError::ObservationUnsupported {
            parameter: "vis",
            reason: format!("{what} (#1055)"),
        },
        ObservationError::InvalidRequest { reason } => FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason,
        },
        other => FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason: other.to_string(),
        },
    }
}
