// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming transform execution over [`casa_observation`] (`split` / `mstransform`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use casa_core::measures::frequency::MFrequency;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_observation::{
    Catalogue, Correlation, DataGroupEntry, FieldId, Observation, OrderedBaseline, PartitionEntry,
    PartitionId, Roles, ScanId, SigmaFallback, TimeBaselineGrid, VisibilityBatch, WeightRequest,
    WindowEntry, WindowId,
};

use casa_ms::observation_io::creation::{AveragedIntervals, lockstep, name_msv4_entities};
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::{
    Msv2Observation, Msv4Observation, Msv4ProcessingSetWriter, OpenOptions, default_memory_bytes,
    is_msv4_store,
};
use casa_ms::selection::MsSelection;

use super::super::regrid::{GridBudget, ObservationWindow};
use super::super::{
    ContinuumFitOptions, MsTransformError, MsTransformReport, MsTransformRequest,
    MsTransformTaskOptions, TimeAverageOptions, TransformDataColumn, TransformOutputFormat,
};
use super::c6_refusal;
use super::stream::write_partition;
use super::write::{OutputPublishStats, map_obs_err, publish_staged_msv4, unused_sibling_stage};

enum OpenedObservation {
    Msv2(Box<Msv2Observation>),
    Msv4(Box<Msv4Observation>),
}

impl OpenedObservation {
    fn as_ref(&self) -> &dyn Observation {
        match self {
            Self::Msv2(observation) => observation.as_ref(),
            Self::Msv4(observation) => observation.as_ref(),
        }
    }

    fn msv2(&self) -> Option<&Msv2Observation> {
        match self {
            Self::Msv2(observation) => Some(observation.as_ref()),
            Self::Msv4(_) => None,
        }
    }
}

struct OpenedSource {
    observation: OpenedObservation,
    catalogue: Catalogue,
    spw_ids: Vec<i32>,
    dataset_names: Vec<String>,
}

#[derive(Clone)]
pub(super) struct ContinuumPartitionSpec {
    pub(super) fit_mask: Vec<bool>,
    pub(super) norm_freqs: Vec<f64>,
    pub(super) options: ContinuumFitOptions,
}

pub(super) enum TimeSchedule {
    Direct {
        kept_times: Vec<bool>,
        frame_anchor: Option<(f64, FieldId)>,
    },
    Averaged {
        /// Maps `(bl_out, first_in_t_idx)` -> `(out_t_idx, end_in_t_idx)`.
        bin_map: BTreeMap<(usize, usize), (usize, usize)>,
        /// For each `out_t_idx`, how many baselines must complete it.
        expected_baselines: Vec<usize>,
    },
}

pub(super) struct PartitionPlan {
    pub(super) input_pid: PartitionId,
    pub(super) out_pid: PartitionId,
    pub(super) spw_id: i32,
    pub(super) dataset_name: String,
    pub(super) read_groups: Vec<String>,
    pub(super) out_groups: Vec<String>,
    pub(super) sel_channels: Vec<usize>,
    pub(super) chan_bins: Vec<Vec<usize>>,
    pub(super) regrid: Option<ObservationWindow>,
    pub(super) weights: WeightRequest,
    pub(super) model_unit_weights: bool,
    pub(super) kept_baselines: Vec<usize>,
    pub(super) corr_indices: Vec<usize>,
    pub(super) continuum: Option<ContinuumPartitionSpec>,
    pub(super) out_grid: TimeBaselineGrid,
    pub(super) schedule: TimeSchedule,
}

impl PartitionPlan {
    pub(super) fn output_channels(&self) -> usize {
        self.regrid
            .as_ref()
            .map_or(self.chan_bins.len(), |grid| grid.frequencies().len())
    }
}

struct StageGuard(Option<PathBuf>);

impl StageGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

pub(super) fn execute(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    mut smoothing: Option<super::super::convolution::SpectrumOperator<'_>>,
) -> Result<MsTransformReport, MsTransformError> {
    let started = Instant::now();
    let memory_bytes = default_memory_bytes().map_err(map_obs_err)?;
    let batch_bytes = (16 << 20).min(memory_bytes / 8).max(1 << 20);
    let source = open_source(&request.input_ms, &request.output_ms, options.output_format)?;
    let selection = ObservationSelection::resolve(
        source.observation.as_ref(),
        &request.spw,
        &request.selection,
    )
    .map_err(|err| map_selection_error(request, err))?;

    let data_column = if options.corrected_or_data
        && request.data_column == TransformDataColumn::CorrectedData
        && selection.channels_by_partition.keys().all(|pid| {
            source
                .catalogue
                .partition(*pid)
                .data_group("corrected")
                .is_none()
        }) {
        tracing::warn!("Input corrected data group does not exist. Will use base");
        TransformDataColumn::Data
    } else {
        request.data_column
    };
    let (read_groups, out_groups, src_label, out_label) = resolve_groups(
        &request.input_ms,
        &source.catalogue,
        &selection,
        data_column,
        options.hanning,
    )?;
    let widths_by_pid = resolve_channel_widths(request, options, &source.spw_ids, &selection)?;
    let fit_spw_sel = resolve_fit_spw(source.observation.as_ref(), options.continuum.as_ref())?;

    let mut out_catalogue = source.catalogue.clone();
    out_catalogue.windows.clear();
    out_catalogue.partitions.clear();

    let mut plans = Vec::new();
    let mut intervals = BTreeMap::new();
    let mut spw_set = BTreeSet::new();
    let mut output_channels_by_spw = BTreeMap::new();
    let mut regrid_budget = GridBudget::new(memory_bytes / 4);
    // A stride may yield just one index. Resolved indices alone then
    // cannot tell us the frequency span of the selected channel.
    let explicit_stride = request.spw.contains('^');
    for (&input_pid, sel_channels) in &selection.channels_by_partition {
        options.check_cancelled()?;
        let width = widths_by_pid[&input_pid];
        let mut plan = build_partition_plan(
            &source,
            &selection,
            fit_spw_sel.as_ref(),
            request,
            options,
            input_pid,
            sel_channels,
            width,
            &read_groups,
            &out_groups,
            &mut regrid_budget,
            batch_bytes,
            &mut intervals,
        )?;
        let Some(mut plan) = plan.take() else {
            continue;
        };
        let spw_id = plan.spw_id;
        let out_chans = plan.output_channels();
        spw_set.insert(spw_id);
        output_channels_by_spw.entry(spw_id).or_insert(out_chans);
        plan.out_pid = PartitionId(out_catalogue.partitions.len() as u32);
        let entry = build_out_partition_entry(
            &source.catalogue,
            input_pid,
            out_catalogue.windows.len() as u32,
            &plan,
        );
        out_catalogue.windows.push(output_window(
            &source.catalogue,
            &entry,
            &plan,
            explicit_stride,
        ));
        out_catalogue.partitions.push(entry);
        plans.push(plan);
    }
    if plans.is_empty() {
        return Err(MsTransformError::EmptySelection {
            path: request.input_ms.display().to_string(),
        });
    }

    if plans.len() > 1
        && plans.iter().any(|plan| {
            let input_frame = source.catalogue.partition(plan.input_pid).frequency_frame;
            plan.regrid
                .as_ref()
                .is_some_and(|grid| grid.frequency_frame() != input_frame)
        })
    {
        return Err(c6_refusal(
            "outframe",
            "changing frames requires one selected spectral data partition (#2566)",
        ));
    }

    if let Some(kernel) = smoothing.as_mut() {
        let mut counts = Vec::new();
        for plan in &plans {
            let part = source.catalogue.partition(plan.input_pid);
            if plan
                .kept_baselines
                .iter()
                .any(|&b| !part.baselines[b].is_auto())
            {
                return Err(c6_refusal(
                    "infile",
                    "MSv4 spectral processing requires total-power autocorrelations (#2600)",
                ));
            }
            counts.push(plan.output_channels());
        }
        use super::super::convolution::SpectrumOperator;
        match kernel {
            SpectrumOperator::Convolution(filter) => filter
                .prepare(&counts)
                .map_err(MsTransformError::Spectrum)?,
            SpectrumOperator::Baseline(worker)
                if worker.updates_weight()
                    || worker.reads_parallel_hands()
                    || worker.reads_spectral_weights()
                    || worker.atmospheric_order() =>
            {
                return Err(c6_refusal(
                    "infile",
                    "MSv4 spectral fits require unchanged weights and unaveraged polarizations (#2600)",
                ));
            }
            SpectrumOperator::Baseline(_) => {}
        }
    }
    let out_catalogue = Arc::new(out_catalogue);
    let staged_msv4 = unused_sibling_stage(&request.output_ms)?;
    let mut guard = StageGuard(Some(staged_msv4.clone()));
    let creator = format!("casa-rs transform {}", env!("CARGO_PKG_VERSION"));
    let creation_date = casa_core::quanta::time::utc_now_iso8601();
    let set = Msv4ProcessingSetWriter::create(&staged_msv4).map_err(map_obs_err)?;
    let mut total_samples = 0usize;
    let collapse_scalar_weights = options.output_format == TransformOutputFormat::Msv2;

    for plan in &plans {
        options.check_cancelled()?;
        total_samples += write_partition(
            &set,
            source.observation.as_ref(),
            &source.catalogue,
            &out_catalogue,
            plan,
            &selection,
            request.keep_flags,
            options.uses_hanning(plan.spw_id),
            collapse_scalar_weights,
            &mut smoothing,
            &creator,
            &creation_date,
            (batch_bytes, memory_bytes),
        )?;
    }
    set.finish().map_err(map_obs_err)?;

    let report = publish_staged_msv4(
        &staged_msv4,
        request,
        options,
        OutputPublishStats {
            intervals,
            row_count: total_samples,
            elapsed_ns: started.elapsed().as_nanos() as u64,
            source_column: src_label,
            output_column: out_label,
            spectral_window_ids: spw_set.into_iter().collect(),
            output_channels_by_spw,
        },
    )?;
    if options.output_format == TransformOutputFormat::Msv4 {
        guard.disarm();
    }
    drop(guard);
    Ok(report)
}

fn open_source(
    input: &Path,
    output: &Path,
    out_format: TransformOutputFormat,
) -> Result<OpenedSource, MsTransformError> {
    let opts = OpenOptions::default();
    if is_msv4_store(input) {
        let obs = Msv4Observation::open_with(input, &opts).map_err(map_obs_err)?;
        let cat = obs.catalogue().as_ref().clone();
        let ids = cat.partition_ids();
        let spw_ids = ids
            .iter()
            .map(|id| cat.partition(*id).window.0 as i32)
            .collect();
        let dataset_names = ids
            .iter()
            .map(|id| obs.dataset_name(*id).to_string())
            .collect();
        return Ok(OpenedSource {
            observation: OpenedObservation::Msv4(Box::new(obs)),
            catalogue: cat,
            spw_ids,
            dataset_names,
        });
    }
    let obs = Msv2Observation::open_with(input, &opts).map_err(map_obs_err)?;
    let ids = obs.catalogue().partition_ids();
    let spw_ids: Vec<i32> = ids
        .iter()
        .map(|id| obs.spectral_window_id(*id) as i32)
        .collect();
    let first_rows: Vec<Option<u32>> = ids.iter().map(|id| obs.first_row(*id)).collect();
    let mut catalogue = obs.catalogue().as_ref().clone();
    if out_format == TransformOutputFormat::Msv4 {
        let windows: Vec<u32> = ids.iter().map(|id| obs.spectral_window_id(*id)).collect();
        let fields =
            obs.measurement_set()
                .field()
                .map_err(|e| MsTransformError::PrepareOutput {
                    path: input.display().to_string(),
                    reason: e.to_string(),
                })?;
        let sources = (0..catalogue.fields.len())
            .map(|r| {
                fields
                    .source_id(r)
                    .map_err(|e| MsTransformError::PrepareOutput {
                        path: input.display().to_string(),
                        reason: e.to_string(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        name_msv4_entities(&mut catalogue, &windows, &sources);
    }
    let stem = output
        .file_name()
        .map(|n| n.to_string_lossy().replace(".zarr", "").replace(".ms", ""))
        .unwrap_or_else(|| "dataset".to_string());
    let mut order: Vec<usize> = (0..first_rows.len()).collect();
    order.sort_by_key(|idx| (first_rows[*idx].unwrap_or(u32::MAX), *idx));
    let width = first_rows.len().saturating_sub(1).to_string().len();
    let mut dataset_names = vec![String::new(); first_rows.len()];
    for (num, idx) in order.into_iter().enumerate() {
        dataset_names[idx] = format!("{stem}_{num:0width$}");
    }
    Ok(OpenedSource {
        observation: OpenedObservation::Msv2(Box::new(obs)),
        catalogue,
        spw_ids,
        dataset_names,
    })
}

fn resolve_groups(
    input_path: &Path,
    catalogue: &Catalogue,
    selection: &ObservationSelection,
    data_column: TransformDataColumn,
    require_complete_groups: bool,
) -> Result<(Vec<String>, Vec<String>, String, String), MsTransformError> {
    let has_on_all = |group: &str| {
        selection
            .channels_by_partition
            .keys()
            .all(|pid| catalogue.partition(*pid).data_group(group).is_some())
    };
    let missing = |col: &str| MsTransformError::MissingDataColumn {
        path: input_path.display().to_string(),
        column: col.to_string(),
    };
    match data_column {
        TransformDataColumn::Data => {
            if !has_on_all("base") {
                return Err(missing("DATA"));
            }
            Ok((
                vec!["base".to_string()],
                vec!["base".to_string()],
                "DATA".to_string(),
                "DATA".to_string(),
            ))
        }
        TransformDataColumn::CorrectedData => {
            if !has_on_all("corrected") {
                return Err(missing("CORRECTED_DATA"));
            }
            Ok((
                vec!["corrected".to_string()],
                vec!["base".to_string()],
                "CORRECTED_DATA".to_string(),
                "DATA".to_string(),
            ))
        }
        TransformDataColumn::ModelData => {
            if !has_on_all("model") {
                return Err(missing("MODEL_DATA"));
            }
            Ok((
                vec!["model".to_string()],
                vec!["base".to_string()],
                "MODEL_DATA".to_string(),
                "DATA".to_string(),
            ))
        }
        TransformDataColumn::DataModelCorrected => {
            if !has_on_all("base") {
                return Err(missing("DATA"));
            }
            if !has_on_all("model") {
                return Err(missing("MODEL_DATA"));
            }
            if !has_on_all("corrected") {
                return Err(missing("CORRECTED_DATA"));
            }
            Ok((
                vec!["base".into(), "model".into(), "corrected".into()],
                vec!["base".into(), "model".into(), "corrected".into()],
                "DATA,MODEL_DATA,CORRECTED_DATA".to_string(),
                "DATA,MODEL_DATA,CORRECTED_DATA".to_string(),
            ))
        }
        TransformDataColumn::All => {
            let mut groups = Vec::new();
            let mut labels = Vec::new();
            for (group, col) in [
                ("base", "DATA"),
                ("corrected", "CORRECTED_DATA"),
                ("model", "MODEL_DATA"),
            ] {
                if has_on_all(group) {
                    groups.push(group.to_string());
                    labels.push(col);
                } else if require_complete_groups
                    && selection
                        .channels_by_partition
                        .keys()
                        .any(|pid| catalogue.partition(*pid).data_group(group).is_some())
                {
                    return Err(MsTransformError::ObservationParameter {
                        parameter: "datacolumn",
                        reason: format!(
                            "Hanning smoothing with datacolumn='all' requires {col} on every selected partition when it is present"
                        ),
                    });
                }
            }
            if groups.is_empty() {
                return Err(MsTransformError::NoDataColumns);
            }
            let joined = labels.join(",");
            Ok((groups.clone(), groups, joined.clone(), joined))
        }
        _ => Err(c6_refusal(
            "datacolumn",
            "FLOAT_DATA and LAG_DATA are unsupported on MSv4 (#1055)",
        )),
    }
}

fn resolve_channel_widths(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    spw_ids: &[i32],
    selection: &ObservationSelection,
) -> Result<BTreeMap<PartitionId, usize>, MsTransformError> {
    let mut distinct_spws = Vec::new();
    for pid in selection.channels_by_partition.keys() {
        let spw = spw_ids[pid.0 as usize];
        if !distinct_spws.contains(&spw) {
            distinct_spws.push(spw);
        }
    }
    let widths_per_spw: Vec<usize> = match &options.channel_widths {
        Some(widths) => {
            if widths.contains(&0) {
                return Err(MsTransformError::InvalidSplitStep);
            }
            if widths.len() > 1 && widths.len() != distinct_spws.len() {
                return Err(MsTransformError::ChannelWidthCount);
            }
            distinct_spws
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if widths.len() == 1 {
                        widths[0]
                    } else {
                        widths[i]
                    }
                })
                .collect()
        }
        None => {
            if request.width == 0 {
                return Err(MsTransformError::InvalidSplitStep);
            }
            vec![request.width; distinct_spws.len()]
        }
    };
    let mut map = BTreeMap::new();
    for &pid in selection.channels_by_partition.keys() {
        let spw = spw_ids[pid.0 as usize];
        let idx = distinct_spws.iter().position(|&s| s == spw).unwrap_or(0);
        map.insert(pid, widths_per_spw[idx]);
    }
    Ok(map)
}

fn resolve_fit_spw(
    obs: &dyn Observation,
    continuum: Option<&ContinuumFitOptions>,
) -> Result<Option<ObservationSelection>, MsTransformError> {
    let Some(cont) = continuum else {
        return Ok(None);
    };
    let spec = cont.fit_spw.trim();
    if spec.is_empty() || spec == "NONE" {
        return Ok(None);
    }
    ObservationSelection::resolve(obs, spec, &MsSelection::default())
        .map(Some)
        .map_err(|err| MsTransformError::Spectrum(format!("invalid fitspw {spec:?}: {err}")))
}

#[expect(
    clippy::too_many_arguments,
    reason = "plans one partition transform cleanly"
)]
fn build_partition_plan(
    source: &OpenedSource,
    selection: &ObservationSelection,
    fit_spw_sel: Option<&ObservationSelection>,
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    pid: PartitionId,
    sel_channels: &[usize],
    width: usize,
    read_groups: &[String],
    out_groups: &[String],
    regrid_budget: &mut GridBudget,
    batch_bytes: usize,
    intervals: &mut BTreeMap<String, AveragedIntervals>,
) -> Result<Option<PartitionPlan>, MsTransformError> {
    let entry = source.catalogue.partition(pid);
    let mut chan_bins: Vec<Vec<usize>> = sel_channels
        .chunks_exact(width)
        .map(|chunk| chunk.to_vec())
        .collect();
    if chan_bins.is_empty() {
        return Err(MsTransformError::NoCompleteChannelBins);
    }
    let spw_id = source.spw_ids[pid.0 as usize];
    let hanning = options.uses_hanning(spw_id);
    let weights = spectral_weight_request(read_groups, options.regrid.is_some(), hanning);
    let kept_baselines = selection.baseline_indices(pid).to_vec();
    let corr_indices = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let continuum = options.continuum.as_ref().and_then(|cont_opts| {
        if cont_opts.fit_spw.trim().eq_ignore_ascii_case("NONE") {
            return None;
        }
        let fit_mask: Vec<bool> = if let Some(sel) = fit_spw_sel {
            let allowed = sel.channels_by_partition.get(&pid)?;
            let allowed: BTreeSet<_> = allowed.iter().copied().collect();
            sel_channels.iter().map(|c| allowed.contains(c)).collect()
        } else {
            vec![true; sel_channels.len()]
        };
        if !fit_mask.iter().any(|&m| m) {
            return None;
        }
        let freqs: Vec<f64> = sel_channels
            .iter()
            .map(|&c| entry.frequencies_hz[c])
            .collect();
        let (min_f, max_f) = freqs
            .iter()
            .copied()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), x| {
                (a.min(x), b.max(x))
            });
        let mid = 0.5 * (min_f + max_f);
        let norm_freqs = freqs
            .into_iter()
            .map(|f| {
                if min_f == max_f {
                    0.0
                } else {
                    (f - mid) / (max_f - min_f)
                }
            })
            .collect();
        Some(ContinuumPartitionSpec {
            fit_mask,
            norm_freqs,
            options: cont_opts.clone(),
        })
    });

    let changes_frame = options
        .regrid
        .as_ref()
        .is_some_and(|regrid| ObservationWindow::changes_frame(regrid, entry));
    let in_grid = source
        .observation
        .as_ref()
        .grid(pid, &read_groups[0])
        .map_err(map_obs_err)?;
    let out_baselines: Vec<OrderedBaseline> = kept_baselines
        .iter()
        .map(|&idx| entry.baselines[idx])
        .collect();

    let (out_grid, schedule) = match options.time_averaging {
        None => scan_direct_grid(
            source.observation.as_ref(),
            &source.catalogue,
            pid,
            &read_groups[0],
            &in_grid,
            &kept_baselines,
            &out_baselines,
            sel_channels,
            &corr_indices,
            selection,
            request.keep_flags,
            weights,
            batch_bytes,
            changes_frame,
            source.observation.msv2(),
        )?,
        Some(ta) => scan_averaged_grid(
            source.observation.as_ref(),
            &source.catalogue,
            pid,
            &read_groups[0],
            &in_grid,
            &kept_baselines,
            &out_baselines,
            sel_channels,
            &chan_bins,
            &corr_indices,
            selection,
            request.keep_flags,
            ta,
            batch_bytes,
            interval_export(source, pid, request, options, intervals),
        )?,
    };

    if out_grid.times_s.is_empty() {
        return Ok(None);
    }
    if options.hanning {
        check_shared_group_roles(
            source.observation.as_ref(),
            pid,
            read_groups,
            &in_grid,
            "Hanning smoothing several data groups requires shared flags, weights, UVW, and field grid",
        )?;
    }
    let regrid = if let Some(regrid) = &options.regrid {
        if sel_channels.windows(2).any(|pair| pair[1] != pair[0] + 1) {
            return Err(c6_refusal(
                "spw",
                "MSv4 regridding currently requires contiguous input channels in each spectral window",
            ));
        }
        let anchor = match &schedule {
            TimeSchedule::Direct { frame_anchor, .. } => *frame_anchor,
            TimeSchedule::Averaged { .. } => None,
        };
        let reference = match anchor {
            Some(anchor) => {
                if out_grid
                    .field_per_time
                    .iter()
                    .any(|&field| field != anchor.1)
                {
                    return Err(c6_refusal(
                        "outframe",
                        "changing frames requires one fixed selected field (#2566)",
                    ));
                }
                let has_polynomial = source
                    .observation
                    .msv2()
                    .map(|obs| {
                        obs.measurement_set()
                            .field()?
                            .num_poly(anchor.1.0 as usize)
                            .map(|order| order != 0)
                    })
                    .transpose()
                    .map_err(|error| MsTransformError::Spectrum(error.to_string()))?
                    .unwrap_or(false);
                if has_polynomial {
                    return Err(c6_refusal(
                        "outframe",
                        "changing frames does not yet support a moving field (#2566)",
                    ));
                }
                Some((anchor.0, anchor.1.0 as usize))
            }
            None => None,
        };
        let grid = ObservationWindow::plan(
            regrid,
            entry,
            &source.catalogue,
            reference,
            &mut chan_bins,
            regrid_budget,
        )?;
        check_regrid_groups(
            source.observation.as_ref(),
            pid,
            read_groups,
            &in_grid,
            &chan_bins,
        )?;
        Some(grid)
    } else {
        None
    };

    Ok(Some(PartitionPlan {
        input_pid: pid,
        out_pid: pid,
        spw_id,
        dataset_name: source.dataset_names[pid.0 as usize].clone(),
        read_groups: read_groups.to_vec(),
        out_groups: out_groups.to_vec(),
        sel_channels: sel_channels.to_vec(),
        chan_bins,
        regrid,
        weights,
        model_unit_weights: (hanning || options.regrid.is_some()) && read_groups == ["model"],
        kept_baselines,
        corr_indices,
        continuum,
        out_grid,
        schedule,
    }))
}

fn spectral_weight_request(groups: &[String], regrid: bool, hanning: bool) -> WeightRequest {
    let regrid_observed = regrid
        && groups.iter().any(|group| group == "base")
        && !groups.iter().any(|group| group == "corrected");
    if regrid_observed || (hanning && groups == ["base"]) {
        WeightRequest::Observed {
            fallback: SigmaFallback::StoredWeights,
        }
    } else {
        WeightRequest::Stored
    }
}

fn check_regrid_groups(
    source: &dyn Observation,
    id: PartitionId,
    groups: &[String],
    grid: &TimeBaselineGrid,
    bins: &[Vec<usize>],
) -> Result<(), MsTransformError> {
    check_shared_group_roles(
        source,
        id,
        groups,
        grid,
        "regridding several data groups requires shared flags, weights, UVW, and field grid",
    )?;
    if groups.len() > 1 && bins.iter().any(|bin| bin.len() != 1) {
        return Err(c6_refusal(
            "datacolumn",
            "regridding with channel averaging currently requires one input data group",
        ));
    }
    Ok(())
}

fn check_shared_group_roles(
    source: &dyn Observation,
    id: PartitionId,
    groups: &[String],
    grid: &TimeBaselineGrid,
    reason: &str,
) -> Result<(), MsTransformError> {
    let entry = source.catalogue().partition(id);
    let (_, first) = entry.data_group(&groups[0]).expect("resolved group");
    for name in &groups[1..] {
        let (_, group) = entry.data_group(name).expect("resolved group");
        if (
            first.flags.as_str(),
            first.weights.as_str(),
            first.uvw.as_str(),
            first.uvw_frame,
        ) != (
            group.flags.as_str(),
            group.weights.as_str(),
            group.uvw.as_str(),
            group.uvw_frame,
        ) || source.grid(id, name).map_err(map_obs_err)? != *grid
        {
            return Err(c6_refusal("datacolumn", reason));
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "pass-1 metadata scan avoids buffering visibilities"
)]
fn scan_direct_grid(
    obs: &dyn Observation,
    cat: &Catalogue,
    pid: PartitionId,
    group: &str,
    in_grid: &TimeBaselineGrid,
    kept_baselines: &[usize],
    out_baselines: &[OrderedBaseline],
    sel_channels: &[usize],
    corr_indices: &[usize],
    selection: &ObservationSelection,
    keep_flags: bool,
    weights: WeightRequest,
    batch_bytes: usize,
    changes_frame: bool,
    msv2: Option<&Msv2Observation>,
) -> Result<(TimeBaselineGrid, TimeSchedule), MsTransformError> {
    let mut frame_anchor = None;
    let mut kept_times = Vec::with_capacity(in_grid.times_s.len());
    let mut out_times = Vec::new();
    let mut out_fields = Vec::new();
    let mut out_scans = Vec::new();
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let roles = Roles {
        values: false,
        flags: !keep_flags,
        weights: true,
        uvw: selection.uv_intervals.is_some(),
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    };
    lockstep::read_with_weights(
        obs,
        pid,
        &[group.to_string()],
        (roles, weights),
        (batch_bytes, None),
        |batches| {
            let b = &batches[0];
            let in_b = b.samples_per_time();
            let scans = b.scan.expect("requested scan role");
            for t in 0..b.times() {
                let field = b.field[t];
                let scan = scans[t];
                let mjd_s = b.time.seconds_since(t, mjd0);
                let time_ok = selection.field_selected(field)
                    && selection.scan_selected(cat, scan)
                    && selection.time_selected(mjd_s);
                let mut has_sample = false;
                if time_ok {
                    let find_anchor = changes_frame && (msv2.is_some() || frame_anchor.is_none());
                    for &bl in kept_baselines {
                        let s = t * in_b + bl;
                        if !sample_kept(b, s, sel_channels, corr_indices, selection, keep_flags) {
                            continue;
                        }
                        has_sample = true;
                        if !find_anchor {
                            break;
                        }
                        // MSv2 uses the first selected physical row. MSv4 stores
                        // integrations in time order and has no MAIN row IDs.
                        let row = match msv2 {
                            Some(obs) => obs.main_row(pid, mjd_s, b.baselines[bl]),
                            None => Some(0),
                        };
                        if let Some(row) = row
                            && frame_anchor.is_none_or(|(first, _, _)| row < first)
                        {
                            frame_anchor = Some((row, mjd_s, field));
                        }
                        if msv2.is_none() {
                            break;
                        }
                    }
                }
                kept_times.push(has_sample);
                if has_sample {
                    out_times.push(b.time.offsets_s()[t]);
                    out_fields.push(field);
                    out_scans.push(scan);
                }
            }
            Ok(())
        },
    )
    .map_err(map_obs_err)?;
    let grid = TimeBaselineGrid {
        time_scale: in_grid.time_scale,
        time_origin: in_grid.time_origin,
        interval_s: in_grid.interval_s,
        times_s: out_times,
        baselines: out_baselines.to_vec(),
        field_per_time: out_fields,
        scan_per_time: out_scans,
    };
    let frame_anchor = frame_anchor.map(|(_, time, field)| (time, field));
    Ok((
        grid,
        TimeSchedule::Direct {
            kept_times,
            frame_anchor,
        },
    ))
}

#[derive(Clone, Copy)]
struct ActiveBinMeta {
    bl_out: usize,
    first_in_t: usize,
    last_in_t: usize,
    bin_start_time_s: f64,
    last_time_s: f64,
    first_field: FieldId,
    first_scan: ScanId,
    first_uvw: [f64; 3],
    has_unflagged: bool,
}

type IntervalExport<'a> = (
    &'a str,
    &'a Path,
    &'a mut BTreeMap<String, AveragedIntervals>,
);

fn interval_export<'a>(
    source: &'a OpenedSource,
    pid: PartitionId,
    request: &'a MsTransformRequest,
    options: &MsTransformTaskOptions,
    intervals: &'a mut BTreeMap<String, AveragedIntervals>,
) -> Option<IntervalExport<'a>> {
    (options.output_format == TransformOutputFormat::Msv2).then_some((
        &source.dataset_names[pid.0 as usize][..],
        request.output_ms.parent().unwrap_or(Path::new(".")),
        intervals,
    ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "pass-1 time-average schedule planner"
)]
fn scan_averaged_grid(
    obs: &dyn Observation,
    cat: &Catalogue,
    pid: PartitionId,
    group: &str,
    in_grid: &TimeBaselineGrid,
    kept_baselines: &[usize],
    out_baselines: &[OrderedBaseline],
    sel_channels: &[usize],
    chan_bins: &[Vec<usize>],
    corr_indices: &[usize],
    selection: &ObservationSelection,
    keep_flags: bool,
    ta: TimeAverageOptions,
    batch_bytes: usize,
    export: Option<IntervalExport<'_>>,
) -> Result<(TimeBaselineGrid, TimeSchedule), MsTransformError> {
    let mut active: Vec<Option<ActiveBinMeta>> = vec![None; kept_baselines.len()];
    let mut finished: Vec<ActiveBinMeta> = Vec::new();
    let max_time = 0.999 * ta.interval_seconds;
    let max_uvw_sq = if ta.max_uvw_distance > 0.0 {
        ta.max_uvw_distance.powi(2)
    } else {
        f64::INFINITY
    };
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let mut in_t_cursor = 0usize;
    let roles = Roles {
        values: false,
        flags: true,
        weights: true,
        uvw: true,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    };
    lockstep::read(
        obs,
        pid,
        &[group.to_string()],
        roles,
        (batch_bytes, None),
        |batches| {
            let b = &batches[0];
            let in_b = b.samples_per_time();
            let scans = b.scan.expect("requested scan role");
            let uvw = b.group.uvw.expect("requested uvw role").metres();
            for t in 0..b.times() {
                let in_t = in_t_cursor;
                in_t_cursor += 1;
                let field = b.field[t];
                let scan = scans[t];
                let time_s = b.time.offsets_s()[t];
                let mjd_s = b.time.seconds_since(t, mjd0);
                if !(selection.field_selected(field)
                    && selection.scan_selected(cat, scan)
                    && selection.time_selected(mjd_s))
                {
                    continue;
                }
                for (bl_out, &bl_in) in kept_baselines.iter().enumerate() {
                    let s = t * in_b + bl_in;
                    if !sample_kept(b, s, sel_channels, corr_indices, selection, keep_flags) {
                        continue;
                    }
                    let uvw_s = [uvw[[s, 0]], uvw[[s, 1]], uvw[[s, 2]]];
                    let starts_new = match active[bl_out] {
                        None => true,
                        Some(prev) => {
                            bin_exceeded(prev, time_s, field, scan, uvw_s, max_time, max_uvw_sq, ta)
                        }
                    };
                    // With keepflags=false every retained input row contributes
                    // to TIME, even when projection flags every selected cell.
                    // The weighted centroid is computed separately at emission.
                    let row_all_flagged =
                        keep_flags && sample_row_all_flagged(b, s, chan_bins, corr_indices);
                    if starts_new {
                        if let Some(prev) = active[bl_out].take() {
                            finished.push(prev);
                        }
                        active[bl_out] = Some(ActiveBinMeta {
                            bl_out,
                            first_in_t: in_t,
                            last_in_t: in_t,
                            bin_start_time_s: time_s,
                            last_time_s: time_s,
                            first_field: field,
                            first_scan: scan,
                            first_uvw: uvw_s,
                            has_unflagged: !row_all_flagged,
                        });
                    } else if let Some(prev) = &mut active[bl_out] {
                        prev.last_in_t = in_t;
                        if !row_all_flagged || !prev.has_unflagged {
                            // As in AveragingTvi2, keep the first selected
                            // time even if a later row resets the weighted sums.
                            prev.has_unflagged |= !row_all_flagged;
                            prev.last_time_s = time_s;
                        }
                    }
                }
            }
            Ok(())
        },
    )
    .map_err(map_obs_err)?;
    for bin in active.into_iter().flatten() {
        finished.push(bin);
    }

    finished.sort_by(|a, b| {
        let ta_mid = 0.5 * (a.bin_start_time_s + a.last_time_s);
        let tb_mid = 0.5 * (b.bin_start_time_s + b.last_time_s);
        ta_mid
            .total_cmp(&tb_mid)
            .then_with(|| a.first_field.cmp(&b.first_field))
            .then_with(|| a.first_scan.cmp(&b.first_scan))
            .then_with(|| a.bl_out.cmp(&b.bl_out))
    });

    let mut out_times = Vec::new();
    let mut out_fields = Vec::new();
    let mut out_scans = Vec::new();
    let mut expected_baselines = Vec::new();
    let mut bin_map = BTreeMap::new();
    // The requested width (even f64::MAX for "all") decides bin
    // membership. INTERVAL spans the endpoint integrations including gaps.
    let span = |bin: &ActiveBinMeta| bin.last_time_s - bin.bin_start_time_s + in_grid.interval_s;
    let mut interval_out = finished.first().map_or(in_grid.interval_s, span);
    let mut uniform = true;
    let mut previous_key = None;
    for meta in &finished {
        uniform &= span(meta) == interval_out;
        let mid_s = 0.5 * (meta.bin_start_time_s + meta.last_time_s);
        let key = (mid_s.to_bits(), meta.first_field, meta.first_scan);
        // The sort above makes all baselines of one slot adjacent.
        if previous_key != Some(key) {
            if let Some(&prev_t) = out_times.last()
                && mid_s <= prev_t
            {
                return Err(MsTransformError::Spectrum(format!(
                    "time averaging produced non-ascending timestamps ({mid_s} <= {prev_t}) across field or scan boundaries"
                )));
            }
            out_times.push(mid_s);
            out_fields.push(meta.first_field);
            out_scans.push(meta.first_scan);
            expected_baselines.push(0);
            previous_key = Some(key);
        }
        let slot = out_times.len() - 1;
        expected_baselines[slot] += 1;
        bin_map.insert((meta.bl_out, meta.first_in_t), (slot, meta.last_in_t));
    }

    if !uniform {
        if let Some((name, directory, intervals)) = export {
            // The temporary MSv4 dataset only carries the first interval.
            // Pass the planner's exact spans to the MSv2 row writer.
            let rows = finished.iter().map(|m| {
                (
                    0.5 * (m.bin_start_time_s + m.last_time_s),
                    m.bl_out,
                    span(m),
                )
            });
            let epoch = EpochView::new(
                in_grid.time_scale,
                in_grid.time_origin,
                ndarray::aview1(&[0.]),
            );
            let origin_unix_s = epoch.seconds_since(0, MjdHighPrec::new(40_587., 0.));
            intervals.insert(
                name.to_owned(),
                AveragedIntervals::record(directory, out_baselines.len(), origin_unix_s, rows)
                    .map_err(map_obs_err)?,
            );
        } else {
            // Persisted MSv4 still requires one nominal interval (#2965).
            interval_out = ta.interval_seconds.max(in_grid.interval_s);
            tracing::warn!(
                ?pid,
                interval_out,
                "Unequal time bins share one MSv4 INTERVAL. INTERVAL and derived TIME_RANGE may be incorrect"
            );
        }
    }

    let grid = TimeBaselineGrid {
        time_scale: in_grid.time_scale,
        time_origin: in_grid.time_origin,
        interval_s: interval_out,
        times_s: out_times,
        baselines: out_baselines.to_vec(),
        field_per_time: out_fields,
        scan_per_time: out_scans,
    };
    Ok((
        grid,
        TimeSchedule::Averaged {
            bin_map,
            expected_baselines,
        },
    ))
}

#[expect(clippy::too_many_arguments, reason = "single bin break predicate")]
fn bin_exceeded(
    prev: ActiveBinMeta,
    time_s: f64,
    field: FieldId,
    scan: ScanId,
    uvw_s: [f64; 3],
    max_time: f64,
    max_uvw_sq: f64,
    ta: TimeAverageOptions,
) -> bool {
    if time_s - prev.bin_start_time_s > max_time {
        return true;
    }
    if !ta.span_fields && field != prev.first_field {
        return true;
    }
    if !ta.span_scans && scan != prev.first_scan {
        return true;
    }
    if max_uvw_sq.is_finite() {
        let disp: f64 = uvw_s
            .iter()
            .zip(prev.first_uvw)
            .map(|(a, b)| (a - b).powi(2))
            .sum();
        if disp > max_uvw_sq {
            return true;
        }
    }
    false
}

pub(super) fn sample_kept(
    batch: &VisibilityBatch<'_>,
    sample: usize,
    sel_channels: &[usize],
    corr_indices: &[usize],
    selection: &ObservationSelection,
    keep_flags: bool,
) -> bool {
    let weights = batch.group.weights.expect("requested weights role");
    let has_finite = corr_indices.iter().any(|&p| {
        sel_channels
            .iter()
            .any(|&c| weights[[sample, c, p]].is_finite())
    });
    if !has_finite {
        return false;
    }
    if selection.uv_intervals.is_some()
        && let Some(uvw) = batch.group.uvw
    {
        let m = uvw.metres();
        if !selection.uv_selected(batch.partition, m[[sample, 0]], m[[sample, 1]]) {
            return false;
        }
    }
    // CASA applies FLAG_ROW and ALL(FLAG) before selecting channels or
    // correlations. The observation cursor folds FLAG_ROW into FLAG.
    keep_flags
        || batch
            .group
            .flags
            .expect("requested flags role")
            .index_axis(ndarray::Axis(0), sample)
            .iter()
            .any(|&flag| !flag)
}

fn sample_row_all_flagged(
    batch: &VisibilityBatch<'_>,
    sample: usize,
    chan_bins: &[Vec<usize>],
    corr_indices: &[usize],
) -> bool {
    let flags = batch.group.flags.expect("requested flags role");
    let weights = batch.group.weights.expect("requested weights role");
    !corr_indices.iter().any(|&corr| {
        chan_bins.iter().any(|bin| {
            bin.iter()
                .any(|&ch| !flags[[sample, ch, corr]] && weights[[sample, ch, corr]].is_finite())
        })
    })
}

fn build_out_partition_entry(
    in_cat: &Catalogue,
    in_pid: PartitionId,
    out_window_idx: u32,
    plan: &PartitionPlan,
) -> PartitionEntry {
    let src = in_cat.partition(in_pid);
    let (out_freqs, out_widths) = if let Some(grid) = &plan.regrid {
        (grid.frequencies().to_vec(), grid.signed_widths())
    } else {
        let centres = plan
            .chan_bins
            .iter()
            .map(|bin| bin.iter().map(|&c| src.frequencies_hz[c]).sum::<f64>() / bin.len() as f64);
        let widths = plan
            .chan_bins
            .iter()
            .map(|bin| bin.iter().map(|&c| src.channel_widths_hz[c]).sum::<f64>());
        (centres.collect(), widths.collect())
    };
    let out_corrs: Vec<Correlation> = plan
        .corr_indices
        .iter()
        .map(|&i| src.correlations[i])
        .collect();
    let mut fields: Vec<FieldId> = plan.out_grid.field_per_time.clone();
    fields.sort();
    fields.dedup();
    let mut scans: Vec<ScanId> = plan.out_grid.scan_per_time.clone();
    scans.sort();
    scans.dedup();
    let mut antennas_kept = BTreeSet::new();
    for bl in &plan.out_grid.baselines {
        antennas_kept.insert(bl.antenna1);
        antennas_kept.insert(bl.antenna2);
    }
    let receptors = src
        .receptors
        .iter()
        .filter(|(ant, _)| antennas_kept.contains(ant))
        .map(|(ant, rec)| (*ant, rec.clone()))
        .collect();
    let data_groups = plan
        .read_groups
        .iter()
        .zip(&plan.out_groups)
        .map(|(in_name, out_name)| {
            let (_, dg) = src.data_group(in_name).expect("checked group");
            DataGroupEntry {
                name: out_name.clone(),
                visibilities: if out_name == "base" {
                    "VISIBILITY".to_string()
                } else {
                    format!("VISIBILITY_{}", out_name.to_uppercase())
                },
                flags: "FLAG".to_string(),
                weights: "WEIGHT".to_string(),
                uvw: "UVW".to_string(),
                units: dg.units.clone(),
                uvw_frame: dg.uvw_frame,
            }
        })
        .collect();

    PartitionEntry {
        spectral_window: src.spectral_window.clone(),
        window: WindowId(out_window_idx),
        frequencies_hz: out_freqs,
        channel_widths_hz: out_widths,
        frequency_frame: plan
            .regrid
            .as_ref()
            .map_or(src.frequency_frame, ObservationWindow::frequency_frame),
        correlations: out_corrs,
        intents: src.intents.clone(),
        observation: src.observation,
        feeds: src.feeds,
        fields,
        scans,
        baselines: plan.out_grid.baselines.clone(),
        time_scale: src.time_scale,
        time_origin: src.time_origin,
        data_groups,
        receptors,
        states: src.states.clone(),
        processor: src.processor,
    }
}

fn output_window(
    catalogue: &Catalogue,
    entry: &PartitionEntry,
    plan: &PartitionPlan,
    explicit_stride: bool,
) -> WindowEntry {
    let input = catalogue.partition(plan.input_pid);
    let source = &catalogue.windows[input.window.0 as usize];
    if let Some(grid) = &plan.regrid {
        return WindowEntry {
            name: entry.spectral_window.clone(),
            reference_frequency: Some(MFrequency::new(
                entry.frequencies_hz[0],
                entry.frequency_frame,
            )),
            total_bandwidth_hz: Some(grid.bandwidth()),
            effective_bandwidths_hz: Some(entry.channel_widths_hz.clone()),
            resolutions_hz: Some(entry.channel_widths_hz.clone()),
            ..source.clone()
        };
    }
    let rebin = |values: &Vec<f64>| {
        plan.chan_bins
            .iter()
            .map(|bin| bin.iter().map(|&c| values[c]).sum())
            .collect()
    };
    let mut window = WindowEntry {
        name: entry.spectral_window.clone(),
        total_bandwidth_hz: source
            .total_bandwidth_hz
            .map(|_| entry.channel_widths_hz.iter().map(|w| w.abs()).sum()),
        effective_bandwidths_hz: source.effective_bandwidths_hz.as_ref().map(rebin),
        resolutions_hz: source.resolutions_hz.as_ref().map(rebin),
        ..source.clone()
    };
    // CASA keeps a copied band's reference. For a contiguous channel
    // transform it takes the lower of the two end bin centres, before
    // dropping any short final bin. Strides have different footprints.
    if !explicit_stride
        && entry.frequencies_hz.len() != input.frequencies_hz.len()
        && let Some((start, end)) = super::super::contiguous_channel_range(&plan.sel_channels)
    {
        let centre = |bin: &[f64]| (bin[0] + bin[bin.len() - 1]) * 0.5;
        let mut bins = input.frequencies_hz[start..end].chunks(plan.chan_bins[0].len());
        let first = centre(bins.next().expect("at least one complete channel bin"));
        let last = bins.next_back().map_or(first, centre);
        window.reference_frequency = Some(MFrequency::new(first.min(last), entry.frequency_frame));
    }
    window
}

fn map_selection_error(
    request: &MsTransformRequest,
    err: casa_observation::ObservationError,
) -> MsTransformError {
    match err {
        casa_observation::ObservationError::InvalidRequest { reason }
            if reason.contains("MSSelectionNullSelection") || reason.contains("zero rows") =>
        {
            MsTransformError::EmptySelection {
                path: request.input_ms.display().to_string(),
            }
        }
        casa_observation::ObservationError::InvalidRequest { reason }
            if reason.to_ascii_lowercase().contains("spectral")
                || reason.to_ascii_lowercase().contains("spw") =>
        {
            MsTransformError::InvalidSpw {
                selector: request.spw.clone(),
                reason,
            }
        }
        casa_observation::ObservationError::InvalidRequest { reason } => {
            MsTransformError::Spectrum(reason)
        }
        other => map_obs_err(other),
    }
}
