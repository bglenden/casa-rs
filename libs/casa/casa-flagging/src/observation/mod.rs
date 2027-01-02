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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

use casa_core::{Complex32, Correlation};
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchAddress, Catalogue, CorrelationRequest, FieldId, FieldSelection, Grouping,
    Observation, ObservationError, PartitionId, PatchValues, Roles, ScanId, TimeSelection, Updater,
    WeightRequest,
};
use ndarray::Array3;

use crate::flagging::correlation::stored_planes;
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
    request.check_cancelled()?;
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
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    for (idx, req) in requests.iter().enumerate() {
        req.check_cancelled()?;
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
    streaming::run_program(path, requests, write_flags, FlaggingRunPolicy::default())
}

fn preflight(request: &FlagDataRequest) -> Result<(), FlaggingError> {
    if let Some(reason) = request.automatic_average_vector {
        return Err(FlaggingError::InvalidAutomaticAverageVector(reason));
    }
    if !request.display_column_is_scalar {
        return Err(FlaggingError::DisplayColumnVector);
    }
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
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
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
    ) && let Some(bins) = request.clip_channel_bins.as_deref()
    {
        if bins.is_empty() {
            return Err(FlaggingError::InvalidClipChannelBins);
        }
        // In CASA flagdata, chanbin=0 passes through while chanbin=1 averages the full window.
        if bins.iter().any(|&w| w != 0) {
            return Err(FlaggingError::ObservationUnsupported {
                parameter: "channelavg",
                reason: "pre-averaging flagdata agents on MSv4 require transform first (#1055)"
                    .into(),
            });
        }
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
    let queued_bytes = pending
        .iter()
        .map(|b| b.mask.len().saturating_add(128))
        .fold(0usize, usize::saturating_add);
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
                if mb.group.values.is_none() {
                    return Err(FlaggingError::MutateFlags {
                        path: "<obs>".to_string(),
                        reason: "model traversal batch missing visibility values".to_string(),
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

const RECEPTOR_PRODUCTS: [&str; 8] = ["XX", "YY", "XY", "YX", "RR", "LL", "LR", "RL"];
const STOKES_PRODUCTS: [&str; 4] = ["I", "Q", "U", "V"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClipMetric {
    Amplitude,
    Real,
    Imaginary,
    Phase,
    SquaredMagnitude,
}

impl ClipMetric {
    pub(super) fn apply32(self, value: Complex32) -> f32 {
        match self {
            Self::Amplitude => value.norm(),
            Self::Real => value.re,
            Self::Imaginary => value.im,
            Self::Phase => value.arg(),
            Self::SquaredMagnitude => value.norm_sqr(),
        }
    }
}

const CLIP_OPERATORS: [(&str, ClipMetric); 5] = [
    ("REAL", ClipMetric::Real),
    ("IMAG", ClipMetric::Imaginary),
    ("ARG", ClipMetric::Phase),
    ("ABS", ClipMetric::Amplitude),
    ("NORM", ClipMetric::SquaredMagnitude),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StokesCombination {
    Sum,
    Difference,
    ImaginaryDifference,
}

impl StokesCombination {
    pub(super) fn apply32(self, left: Complex32, right: Complex32) -> Complex32 {
        match self {
            Self::Sum => (left + right) / 2.0,
            Self::Difference => (left - right) / 2.0,
            Self::ImaginaryDifference => ((left - right) / 2.0) / Complex32::i(),
        }
    }

    pub(super) fn apply_real(self, left: f32, right: f32) -> f32 {
        self.apply32(left.into(), right.into()).re
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClipProjection {
    Stored(usize),
    Stokes(usize, usize, StokesCombination),
}

pub(super) struct ClipCorrelationPlan {
    pub(super) metric: Option<ClipMetric>,
    pub(super) by_partition: BTreeMap<PartitionId, Vec<ClipProjection>>,
}

fn correlation_text(expression: &str) -> String {
    expression
        .split('\0')
        .next()
        .unwrap_or_default()
        .to_uppercase()
}

fn has_visibility_operator(text: &str) -> bool {
    CLIP_OPERATORS.iter().any(|(name, _)| text.contains(*name))
}

fn clip_visibility_operator(text: &str) -> Option<(ClipMetric, String)> {
    CLIP_OPERATORS.iter().find_map(|(name, metric)| {
        let (prefix, suffix) = text.split_once(*name)?;
        let products = format!("{prefix} {suffix}");
        (!CLIP_OPERATORS
            .iter()
            .any(|(other, _)| products.contains(*other)))
        .then_some((*metric, products))
    })
}

fn stored_products_with_operator(mut text: String) -> Option<String> {
    for (operator, _) in CLIP_OPERATORS {
        text = text.replace(operator, " ");
    }
    let mut products = Vec::new();
    for product in text.split(|ch: char| !ch.is_ascii_alphanumeric()) {
        match product {
            "ALL" => return None,
            "WVR" => products.push("I"),
            _ if RECEPTOR_PRODUCTS.contains(&product) || STOKES_PRODUCTS.contains(&product) => {
                products.push(product);
            }
            _ => {}
        }
    }
    Some(products.join(","))
}

fn required_products(
    text: &str,
    labels: impl Iterator<Item = &'static str>,
    decorated: bool,
) -> BTreeSet<&'static str> {
    labels
        .filter(|name| {
            (RECEPTOR_PRODUCTS.contains(name)
                || *name == "I"
                || (decorated && STOKES_PRODUCTS.contains(name)))
                && text.contains(*name)
        })
        .collect()
}

fn clip_projection(product: &str, stored: &[&str]) -> Option<ClipProjection> {
    use StokesCombination::{Difference, ImaginaryDifference, Sum};

    let plane = |name| stored.iter().rposition(|&s| s == name);
    if let Some(index) = plane(product) {
        return Some(ClipProjection::Stored(index));
    }
    let bases = match product {
        "I" => [("XX", "YY", Sum), ("RR", "LL", Sum)],
        "Q" => [("XX", "YY", Difference), ("RL", "LR", Sum)],
        "U" => [("XY", "YX", Sum), ("RL", "LR", ImaginaryDifference)],
        "V" => [("XY", "YX", ImaginaryDifference), ("RR", "LL", Difference)],
        _ => return None,
    };
    bases.into_iter().find_map(|(left, right, combination)| {
        Some(ClipProjection::Stokes(
            plane(left)?,
            plane(right)?,
            combination,
        ))
    })
}

fn clip_projections(products: &[&str], stored: &[&str], wvr: bool) -> Vec<ClipProjection> {
    let Some(first) = products.first() else {
        return Vec::new();
    };
    if stored.contains(&"I") != wvr || clip_projection(first, stored).is_none() {
        return Vec::new();
    }
    products
        .iter()
        .filter_map(|name| clip_projection(name, stored))
        .collect()
}

fn is_real_column(column: FlagDataColumn) -> bool {
    matches!(
        column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum | FlagDataColumn::FloatData
    )
}

pub(super) fn resolve_stored_agent_correlations(
    cat: &Catalogue,
    selection: &ObservationSelection,
    expression: Option<&str>,
) -> Option<BTreeMap<PartitionId, Vec<usize>>> {
    let raw = expression?;
    let mut text = correlation_text(raw);
    if text.is_empty() {
        return None;
    }
    let decorated = has_visibility_operator(&text);
    if decorated {
        text = stored_products_with_operator(text)?;
    }
    let all_labels = cat
        .partitions
        .iter()
        .flat_map(|entry| entry.correlations.iter().copied().map(Correlation::label));
    let required = required_products(&text, all_labels, decorated);
    let mut out = BTreeMap::new();
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        let mut planes = stored_planes(
            entry.correlations.iter().copied().map(Correlation::label),
            &required,
        );
        if let Some(sel) = selection.correlation_indices(pid) {
            planes.retain(|p| sel.contains(p));
        }
        out.insert(pid, planes);
    }
    Some(out)
}

pub(super) fn resolve_clip_correlations(
    path: &Path,
    cat: &Catalogue,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
) -> Result<ClipCorrelationPlan, FlaggingError> {
    let raw = request.correlation.as_deref().unwrap_or("");
    let text = correlation_text(raw);
    if text.is_empty() {
        let mut by_partition = BTreeMap::new();
        for &pid in selection.channels_by_partition.keys() {
            let entry = cat.partition(pid);
            let stored: Vec<&str> = entry
                .correlations
                .iter()
                .copied()
                .map(Correlation::label)
                .collect();
            let projections = if stored.contains(&"I") {
                Vec::new()
            } else {
                let corrs: Vec<usize> = selection
                    .correlation_indices(pid)
                    .map(<[usize]>::to_vec)
                    .unwrap_or_else(|| (0..entry.correlations.len()).collect());
                corrs.into_iter().map(ClipProjection::Stored).collect()
            };
            by_partition.insert(pid, projections);
        }
        return Ok(ClipCorrelationPlan {
            metric: None,
            by_partition,
        });
    }

    let has_op = has_visibility_operator(&text);
    let clip_op = clip_visibility_operator(&text);
    if has_op && clip_op.is_none() {
        return Err(FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason: format!("flagdata correlation {raw:?} is unimplemented in this mode (#978)"),
        });
    }
    let all_labels: Vec<&'static str> = cat
        .partitions
        .iter()
        .flat_map(|entry| entry.correlations.iter().copied().map(Correlation::label))
        .collect();
    let required = if clip_op.is_none() {
        required_products(&text, all_labels.iter().copied(), false)
    } else {
        BTreeSet::new()
    };

    let mut unknown_expr = None;
    let clip_products = if clip_op.is_some() || !required.is_empty() {
        let visibility = clip_op
            .as_ref()
            .map_or(text.as_str(), |(_, expr)| expr.as_str());
        let float_suffix = (is_real_column(request.data_column)
            && clip_op
                .as_ref()
                .is_some_and(|(metric, _)| *metric != ClipMetric::Real))
        .then(|| {
            text.split_once('_')
                .or_else(|| text.split_once(' '))
                .map_or("", |(_, rest)| rest)
        });
        let visibility = float_suffix.unwrap_or(visibility);
        let visibility = if visibility.contains("ALL") {
            all_labels
                .iter()
                .copied()
                .filter(|name| RECEPTOR_PRODUCTS.contains(name) || ["Q", "U", "V"].contains(name))
                .collect::<Vec<_>>()
                .join(",")
        } else {
            visibility.to_owned()
        };
        let wvr = visibility.contains("WVR");
        let all_store_i = !cat.partitions.is_empty()
            && cat
                .partitions
                .iter()
                .all(|e| e.correlations.iter().any(|c| c.label() == "I"));
        let products: Vec<&'static str> =
            if !wvr && ((clip_op.is_none() && required.contains("I")) || all_store_i) {
                Vec::new()
            } else {
                let stokes = if wvr {
                    &["Q", "U"][..]
                } else {
                    &STOKES_PRODUCTS
                };
                wvr.then_some("I")
                    .into_iter()
                    .chain(
                        RECEPTOR_PRODUCTS
                            .into_iter()
                            .chain(stokes.iter().copied())
                            .filter(|name| visibility.contains(*name)),
                    )
                    .collect()
            };
        if clip_op.is_some() && products.is_empty() {
            unknown_expr =
                Some(float_suffix.map_or_else(|| text.clone(), |suffix| format!("REAL {suffix}")));
        }
        Some((products, wvr))
    } else {
        None
    };

    let mut by_partition = BTreeMap::new();
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        let names: Vec<&str> = entry
            .correlations
            .iter()
            .copied()
            .map(Correlation::label)
            .collect();
        if let Some(expr) = &unknown_expr
            && !names.contains(&"I")
        {
            return Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!(
                    "Unknown polarization requested, ({expr}) supported types are: \
                     XX,YY,XY,YX,RR,LL,RL,LR,I,Q,U,V"
                ),
            });
        }
        let mut projections = if let Some((products, wvr)) = &clip_products {
            if !required.iter().all(|name| names.contains(name)) {
                Vec::new()
            } else {
                clip_projections(products, &names, *wvr)
            }
        } else {
            Vec::new()
        };
        if let Some(sel) = selection.correlation_indices(pid) {
            projections.retain(|proj| match *proj {
                ClipProjection::Stored(p) => sel.contains(&p),
                ClipProjection::Stokes(l, r, _) => sel.contains(&l) && sel.contains(&r),
            });
        }
        by_partition.insert(pid, projections);
    }

    Ok(ClipCorrelationPlan {
        metric: if is_real_column(request.data_column) {
            None
        } else {
            clip_op.map(|(m, _)| m)
        },
        by_partition,
    })
}

pub(super) fn apply_autoflag_correlation(
    cat: &Catalogue,
    selection: &mut ObservationSelection,
    request: &FlagDataRequest,
) -> Result<(), FlaggingError> {
    let Some(raw) = request.correlation.as_deref() else {
        return Ok(());
    };
    let text = correlation_text(raw);
    if text.is_empty() {
        return Ok(());
    }
    if request.mode == FlagDataMode::Extend {
        if let Some(by_part) = resolve_stored_agent_correlations(cat, selection, Some(raw)) {
            selection.correlations_by_partition = Some(by_part);
        }
        return Ok(());
    }
    if !matches!(request.mode, FlagDataMode::Tfcrop | FlagDataMode::Rflag) {
        return Ok(());
    }

    let has_op = has_visibility_operator(&text);
    let clip_op = clip_visibility_operator(&text);
    if has_op && clip_op.is_none() {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "correlation",
            reason: format!(
                "correlation expression {raw:?} is unsupported for {:?} on the observation boundary (#1055)",
                request.mode
            ),
        });
    }
    if let Some((metric, _)) = &clip_op
        && !is_real_column(request.data_column)
        && *metric != ClipMetric::Amplitude
    {
        return Err(FlaggingError::ObservationUnsupported {
            parameter: "correlation",
            reason: format!(
                "non-amplitude correlation operator in {raw:?} is unsupported for {:?} on the observation boundary (#1055)",
                request.mode
            ),
        });
    }
    let operands = clip_op
        .as_ref()
        .map_or(text.as_str(), |(_, rest)| rest.as_str());
    if operands.contains("ALL") {
        return Ok(());
    }
    if has_op {
        let wvr = operands.contains("WVR");
        let requested: Vec<&'static str> = if wvr {
            vec!["I"]
        } else {
            RECEPTOR_PRODUCTS
                .into_iter()
                .chain(STOKES_PRODUCTS)
                .filter(|name| operands.contains(*name))
                .collect()
        };
        if requested.is_empty() {
            return Err(FlaggingError::UnknownTfcropProduct(text));
        }
        for &pid in selection.channels_by_partition.keys() {
            let entry = cat.partition(pid);
            let stored: Vec<&str> = entry
                .correlations
                .iter()
                .copied()
                .map(Correlation::label)
                .collect();
            for &name in &requested {
                if STOKES_PRODUCTS.contains(&name) && !stored.contains(&name) {
                    return Err(FlaggingError::ObservationUnsupported {
                        parameter: "correlation",
                        reason: format!(
                            "derived Stokes correlation {raw:?} is unsupported for {:?} on the observation boundary (#1055)",
                            request.mode
                        ),
                    });
                }
            }
        }
        let req_set: BTreeSet<&'static str> = requested.into_iter().collect();
        let mut out = BTreeMap::new();
        for &pid in selection.channels_by_partition.keys() {
            let entry = cat.partition(pid);
            let mut planes = stored_planes(
                entry.correlations.iter().copied().map(Correlation::label),
                &req_set,
            );
            if let Some(sel) = selection.correlation_indices(pid) {
                planes.retain(|p| sel.contains(p));
            }
            out.insert(pid, planes);
        }
        selection.correlations_by_partition = Some(out);
    } else if let Some(by_part) = resolve_stored_agent_correlations(cat, selection, Some(raw)) {
        selection.correlations_by_partition = Some(by_part);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::rflag_growtime::test_util::{
        SyntheticRowSpec, build_synthetic_ms, read_flags_by_row,
    };
    use casa_core::cancellation::Cancellation;
    use tempfile::tempdir;

    #[test]
    fn preflight_rejects_chanbin_one_empty_bins_vector_avg_and_non_scalar_display() {
        let req_one = FlagDataRequest {
            mode: FlagDataMode::Clip,
            clip_channel_bins: Some(vec![1]),
            ..FlagDataRequest::default()
        };
        assert!(matches!(
            preflight(&req_one),
            Err(FlaggingError::ObservationUnsupported {
                parameter: "channelavg",
                ..
            })
        ));
        let req_zero = FlagDataRequest {
            mode: FlagDataMode::Clip,
            clip_channel_bins: Some(vec![0]),
            ..FlagDataRequest::default()
        };
        assert!(preflight(&req_zero).is_ok());
        let req_empty = FlagDataRequest {
            mode: FlagDataMode::Clip,
            clip_channel_bins: Some(vec![]),
            ..FlagDataRequest::default()
        };
        assert!(matches!(
            preflight(&req_empty),
            Err(FlaggingError::InvalidClipChannelBins)
        ));
        let req_vec = FlagDataRequest {
            automatic_average_vector: Some("channelavg"),
            ..FlagDataRequest::default()
        };
        assert!(matches!(
            preflight(&req_vec),
            Err(FlaggingError::InvalidAutomaticAverageVector("channelavg"))
        ));
        let req_disp = FlagDataRequest {
            display_column_is_scalar: false,
            ..FlagDataRequest::default()
        };
        assert!(matches!(
            preflight(&req_disp),
            Err(FlaggingError::DisplayColumnVector)
        ));
    }

    #[test]
    fn program_validates_all_agents_before_mutating_and_honors_cancellation() {
        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "prog_atomic.ms", 2, 2, &[r]);
        let before = read_flags_by_row(&ms);

        // Agent 0 would mutate flags, Agent 1 asks for missing CORRECTED_DATA -> must refuse with
        // typed MissingClipColumn and zero mutations on disk!
        let agent0 = FlagDataRequest {
            mode: FlagDataMode::Manual,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let agent1 = FlagDataRequest {
            mode: FlagDataMode::Clip,
            data_column: FlagDataColumn::CorrectedData,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let err = run_observation_program(&ms, &[agent0.clone(), agent1], true)
            .expect_err("missing column in second agent must abort before mutating");
        assert!(matches!(err, FlaggingError::MissingClipColumn));
        assert_eq!(read_flags_by_row(&ms), before);

        // Pre-cancelled single run must refuse without mutating.
        let cancel = Cancellation::new();
        cancel.cancel();
        let cancelled = FlagDataRequest {
            cancellation: Some(cancel),
            ..agent0
        };
        let err = run_observation_flagdata(&ms, &cancelled, true)
            .expect_err("cancelled request must interrupt before mutating");
        assert!(matches!(err, FlaggingError::Interrupted));
        assert_eq!(read_flags_by_row(&ms), before);
    }

    #[test]
    fn clip_honors_correlation_stokes_unflag_nan_bounds_and_signed_zeros() {
        use crate::FlagDataAction;

        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.data = vec![
            Complex32::new(-3.0, 0.0),
            Complex32::new(3.0, 0.0),
            Complex32::new(0.0, 5.0),
            Complex32::new(0.0, 5.0),
        ];
        r.weights = vec![-2.0, 0.0];
        let ms = build_synthetic_ms(tmp.path(), "clip_corr.ms", 2, 2, &[r]);

        let nan_req = FlagDataRequest {
            mode: FlagDataMode::Clip,
            clipminmax: Some([10.0, f64::NAN]),
            clipoutside: Some(true),
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_nan = run_observation_flagdata_with_policy(
            &ms,
            &nan_req,
            false,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_nan.report.changed_samples, 4);
        let all_nan_req = FlagDataRequest {
            clipminmax: Some([f64::NAN, f64::NAN]),
            ..nan_req
        };
        let rep_all_nan = run_observation_flagdata_with_policy(
            &ms,
            &all_nan_req,
            false,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_all_nan.report.changed_samples, 0);

        let w_req = FlagDataRequest {
            mode: FlagDataMode::Clip,
            data_column: FlagDataColumn::Weight,
            clipzeros: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_w =
            run_observation_flagdata_with_policy(&ms, &w_req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep_w.report.changed_samples, 2);
        assert_eq!(read_flags_by_row(&ms)[0], vec![false, true, false, true]);

        let unflag_w = FlagDataRequest {
            action: FlagDataAction::Unflag,
            ..w_req
        };
        let rep_un = run_observation_flagdata_with_policy(
            &ms,
            &unflag_w,
            true,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_un.report.changed_samples, 2);
        assert_eq!(read_flags_by_row(&ms)[0], vec![false; 4]);

        let real_xx = FlagDataRequest {
            mode: FlagDataMode::Clip,
            correlation: Some("REAL_XX".into()),
            clipzeros: true,
            clipminmax: Some([-1.0, 1.0]),
            clipoutside: Some(true),
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_rxx = run_observation_flagdata_with_policy(
            &ms,
            &real_xx,
            false,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_rxx.report.changed_samples, 2);

        let abs_i = FlagDataRequest {
            mode: FlagDataMode::Clip,
            correlation: Some("ABS_I".into()),
            clipzeros: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_i =
            run_observation_flagdata_with_policy(&ms, &abs_i, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep_i.report.changed_samples, 2);
        assert_eq!(read_flags_by_row(&ms)[0], vec![true, true, false, false]);
    }

    #[test]
    fn manual_honors_request_correlation_and_selection_spw_fallback() {
        use casa_ms::selection::MsSelection;

        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 8]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "manual_corr_spw.ms", 4, 2, &[r]);
        let req = FlagDataRequest {
            mode: FlagDataMode::Manual,
            spw: None,
            correlation: Some("XX".into()),
            selection: MsSelection {
                spw: Some("0:1~2".into()),
                ..MsSelection::default()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.changed_samples, 2);
        assert_eq!(
            read_flags_by_row(&ms)[0],
            vec![false, false, true, false, true, false, false, false]
        );
    }

    #[test]
    fn antint_matches_casa_full_spw_all_corrs_uvrange_and_missing_corrected() {
        use crate::{AntennaIntegrationOptions, FlagDataAction};
        use casa_ms::selection::MsSelection;

        let tmp = tempdir().unwrap();
        let make_row = |a1: i32, a2: i32, uvw_x: f64, flags: Vec<bool>| {
            let mut r = SyntheticRowSpec::new(a1, a2, 0, 1, 0.0, flags);
            r.uvw_x = uvw_x;
            r.weights = vec![1.0; 2];
            r
        };
        let mut fl_ref_2 = vec![false; 8];
        fl_ref_2[0] = true;
        fl_ref_2[2] = true;
        let rows_2 = vec![
            make_row(0, 1, 100.0, fl_ref_2.clone()),
            make_row(0, 2, 100.0, fl_ref_2),
            make_row(1, 2, 100.0, vec![false; 8]),
        ];
        let ms_2 = build_synthetic_ms(tmp.path(), "antint_2of4.ms", 4, 2, &rows_2);
        let req_2 = FlagDataRequest {
            mode: FlagDataMode::Antint,
            data_column: FlagDataColumn::CorrectedData,
            spw: Some("0:0~1".into()),
            correlation: Some("YY".into()),
            antint: AntennaIntegrationOptions {
                reference_antenna: "ANT0".into(),
                min_channel_fraction: 0.5,
                verbose: false,
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_2 =
            run_observation_flagdata_with_policy(&ms_2, &req_2, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep_2.report.changed_samples, 0);

        let mut fl_ref_3 = vec![false; 8];
        fl_ref_3[0] = true;
        fl_ref_3[2] = true;
        fl_ref_3[4] = true;
        let rows_3 = vec![
            make_row(0, 1, 100.0, fl_ref_3.clone()),
            make_row(0, 2, 10.0, fl_ref_3),
            make_row(1, 2, 100.0, vec![false; 8]),
        ];
        let ms_3 = build_synthetic_ms(tmp.path(), "antint_3of4.ms", 4, 2, &rows_3);

        let req_uv = FlagDataRequest {
            mode: FlagDataMode::Antint,
            selection: MsSelection {
                uvrange: Some("50~500m".into()),
                ..MsSelection::default()
            },
            antint: AntennaIntegrationOptions {
                reference_antenna: "ANT0".into(),
                min_channel_fraction: 0.5,
                verbose: false,
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_uv = run_observation_flagdata_with_policy(
            &ms_3,
            &req_uv,
            false,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_uv.report.changed_samples, 0);

        let req_yy = FlagDataRequest {
            mode: FlagDataMode::Antint,
            correlation: Some("YY".into()),
            antint: AntennaIntegrationOptions {
                reference_antenna: "ANT0".into(),
                min_channel_fraction: 0.5,
                verbose: false,
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_yy = run_observation_flagdata_with_policy(
            &ms_3,
            &req_yy,
            true,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_yy.report.changed_samples, 12);
        assert_eq!(
            read_flags_by_row(&ms_3)[2],
            vec![false, true, false, true, false, true, false, true]
        );

        let req_un = FlagDataRequest {
            action: FlagDataAction::Unflag,
            ..req_yy
        };
        let rep_un = run_observation_flagdata_with_policy(
            &ms_3,
            &req_un,
            true,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_un.report.changed_samples, 12);
        assert_eq!(read_flags_by_row(&ms_3)[2], vec![false; 8]);
    }

    #[test]
    fn autoflag_refuses_unsupported_non_amplitude_and_stokes_correlation() {
        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 8]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "autoflag_corr.ms", 4, 2, &[r]);
        for mode in [FlagDataMode::Tfcrop, FlagDataMode::Rflag] {
            for expr in ["REAL_XX", "ABS_I"] {
                let req = FlagDataRequest {
                    mode,
                    correlation: Some(expr.into()),
                    flagbackup: false,
                    ..FlagDataRequest::default()
                };
                let err = run_observation_flagdata_with_policy(
                    &ms,
                    &req,
                    false,
                    FlaggingRunPolicy::default(),
                )
                .expect_err("unsupported autoflag correlation must refuse cleanly");
                assert!(matches!(
                    err,
                    FlaggingError::ObservationUnsupported {
                        parameter: "correlation",
                        ..
                    }
                ));
            }
        }
    }

    #[cfg(feature = "msv4")]
    #[test]
    fn msv4_flagbackup_reports_created_version_name_for_single_and_program() {
        use casa_ms::observation_io::{
            Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions, OpenOptions, open,
        };
        use casa_observation::{BatchBuffers, ReadEvent};

        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let v2 = build_synthetic_ms(tmp.path(), "backup_v2.ms", 2, 2, &[r]);
        let v4_path = tmp.path().join("backup_v4.ps.zarr");
        let obs = open(&v2, &OpenOptions::default()).unwrap();
        let cat = obs.catalogue();
        let set = Msv4ProcessingSetWriter::create(&v4_path).unwrap();
        let pid = PartitionId(0);
        let grid = obs.grid(pid, "base").unwrap();
        let opts = Msv4StorageOptions {
            dataset_name: "obs_0".into(),
            creator: "casa-rs".into(),
            creation_date: "2026-11-30T00:00:00+00:00".into(),
            chunks: [4, 4, 8, 4],
            codec: Msv4Codec::BloscLz4,
        };
        let mut writer = set.dataset(cat, pid, &["base"], &grid, &opts).unwrap();
        let access = AccessRequest {
            partitions: vec![pid],
            data_group: "base".into(),
            roles: Roles::ALL,
            channels: 0..2,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            weights: WeightRequest::Stored,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let mut trav = obs.bind_read(&access).unwrap();
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).unwrap() {
            writer.write_batch(&batch).unwrap();
        }
        writer.finish().unwrap();
        let v4 = set.finish().unwrap();

        let manual = FlagDataRequest {
            mode: FlagDataMode::Manual,
            flagbackup: true,
            ..FlagDataRequest::default()
        };
        let single = run_observation_flagdata(&v4, &manual, true).unwrap();
        assert_eq!(single.backup_version.as_deref(), Some("flagdata_1"));

        let summary = FlagDataRequest {
            mode: FlagDataMode::Summary,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let prog = run_observation_program(&v4, &[manual, summary], true).unwrap();
        assert_eq!(
            prog[0].as_ref().unwrap().backup_version.as_deref(),
            Some("flagdata_2")
        );
        assert_eq!(prog[1].as_ref().unwrap().backup_version, None);
    }
}
