// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only MSv4 `ms.getdata` execution and data-group product synthesis (#1055).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use casa_core::measures::MjdHighPrec;
use casa_core::{ArrayValue, Correlation, RecordField, RecordValue, Value};
use casa_ms::observation_io::Msv4SummarySource;
use casa_mstransform::tool_visibility::{VisibilityChannels, divide_visibility};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, Observation,
    PartitionEntry, PartitionId, ReadEvent, Roles, TimeSelection, VisibilityBatch, WeightRequest,
};
use ndarray::{Array2, ArrayD, IxDyn, ShapeBuilder};
use num_complex::Complex32;
use pyo3::PyResult;

use super::super::attachment::{msv4_error, unsupported_msv4};
use super::super::runtime_error;
use super::{
    Msv4SelectionState, ResolvedMsv4, SelectedSample, partition_request, resolve_for_state,
};
use crate::convert::value::CasaValue;

const PREFIXES: [&str; 6] = [
    "",
    "corrected_",
    "model_",
    "ratio_",
    "residual_",
    "obs_residual_",
];
const PRODUCT_SUFFIXES: [&str; 5] = ["data", "amplitude", "phase", "real", "imaginary"];

struct ProductBuffers {
    data: Option<Vec<Complex32>>,
    amplitude: Option<Vec<f32>>,
    phase: Option<Vec<f32>>,
    real: Option<Vec<f32>>,
    imaginary: Option<Vec<f32>>,
}

impl ProductBuffers {
    fn new(prefix: &str, names: &BTreeSet<String>) -> Self {
        let requested = |suffix: &str| names.contains(&format!("{prefix}{suffix}"));
        Self {
            data: requested("data").then(Vec::new),
            amplitude: requested("amplitude").then(Vec::new),
            phase: requested("phase").then(Vec::new),
            real: requested("real").then(Vec::new),
            imaginary: requested("imaginary").then(Vec::new),
        }
    }

    fn push(&mut self, value: Complex32) {
        if let Some(data) = &mut self.data {
            data.push(value);
        }
        if let Some(amplitude) = &mut self.amplitude {
            amplitude.push(value.norm());
        }
        if let Some(phase) = &mut self.phase {
            phase.push(value.arg());
        }
        if let Some(real) = &mut self.real {
            real.push(value.re);
        }
        if let Some(imaginary) = &mut self.imaginary {
            imaginary.push(value.im);
        }
    }
}

type GroupSampleKey = (u64, u32, u32);

struct GroupLookup {
    ncorr: usize,
    cells: HashMap<GroupSampleKey, Vec<Complex32>>,
}

pub(super) fn run_getdata(
    state: &Msv4SelectionState,
    name: &Path,
    reader: &Msv4SummarySource,
    items: &[String],
    increment: i64,
    ifraxis: bool,
    average: bool,
) -> PyResult<CasaValue> {
    if ifraxis {
        return Err(unsupported_msv4("ifraxis=True in MSv4 ms.getdata"));
    }
    if average {
        return Err(unsupported_msv4("average=True in MSv4 ms.getdata"));
    }
    if increment < 1 {
        return Err(runtime_error("increment must be positive"));
    }
    state.verify_source(name, reader)?;
    if items.is_empty() {
        return Ok(CasaValue::empty_record());
    }
    let names = items
        .iter()
        .map(|item| item.to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    check_supported_items(&names)?;

    let observation = reader.open_matching_observation(name).map_err(msv4_error)?;
    let Some(resolved) = resolve_for_state(state, &observation)? else {
        return Ok(CasaValue::empty_record());
    };

    let active_pids: Vec<PartitionId> = resolved
        .channels_by_partition
        .keys()
        .copied()
        .filter(|&pid| {
            let entry = observation.catalogue().partition(pid);
            !entry.frequencies_hz.is_empty() && !entry.correlations.is_empty()
        })
        .collect();
    if active_pids.is_empty() {
        return Ok(CasaValue::empty_record());
    }

    let catalogue = observation.catalogue();
    let has_corrected = active_pids
        .iter()
        .all(|&pid| catalogue.partition(pid).data_group("corrected").is_some());
    let has_model = active_pids
        .iter()
        .all(|&pid| catalogue.partition(pid).data_group("model").is_some());
    let mut collector = DataCollector::new(&names, increment as usize, has_corrected, has_model);
    let roles = collector.required_roles(state);
    let need_corrected = collector.needs_group("corrected");
    let need_model = collector.needs_group("model");

    let mut acquired = 0usize;
    let mut stride_idx = 0usize;
    let mut ref_window_axes: Option<AxisMetadata> = None;

    for pid in active_pids {
        let entry = catalogue.partition(pid);
        let ddid = resolved.dd_by_partition[&pid];
        let chan_plan = state.channels;
        let chan_range = 0..entry.frequencies_hz.len();
        let pol_indices = resolve_pol_indices(&entry.correlations, state.wanted_pol.as_deref())?;
        if let Some(plan) = chan_plan
            && plan.ranges().any(|r| r.end > chan_range.end)
        {
            return Err(runtime_error(
                "selected channels are outside the spectral window",
            ));
        }

        let corrected_map = if need_corrected {
            Some(load_group_lookup(
                &observation,
                pid,
                "corrected",
                &chan_range,
                state,
                &resolved,
            )?)
        } else {
            None
        };
        let model_map = if need_model {
            Some(load_group_lookup(
                &observation,
                pid,
                "model",
                &chan_range,
                state,
                &resolved,
            )?)
        } else {
            None
        };

        let request = AccessRequest {
            partitions: vec![pid],
            data_group: "base".into(),
            roles,
            weights: WeightRequest::Stored,
            channels: chan_range.clone(),
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: casa_ms::TARGET_BATCH_BYTES,
        };
        let mut traversal = observation.bind_read(&request).map_err(msv4_error)?;
        let mut buffers = BatchBuffers::default();
        let mut partition_emitted = false;
        while let Some(event) = traversal.next(&mut buffers).map_err(msv4_error)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            state.visit_batch(&batch, &resolved, pid, |row| {
                let row_ok = state
                    .exact_rows
                    .as_ref()
                    .is_none_or(|rows| rows.contains(&acquired));
                acquired += 1;
                if !row_ok {
                    return Ok(());
                }
                let take = stride_idx.is_multiple_of(collector.increment);
                stride_idx += 1;
                if take {
                    partition_emitted = true;
                    collector.push_row(
                        &batch,
                        &row,
                        ddid,
                        chan_plan,
                        &pol_indices,
                        corrected_map.as_ref(),
                        model_map.as_ref(),
                    )?;
                }
                Ok(())
            })?;
        }
        if partition_emitted {
            record_axis_metadata(
                &mut ref_window_axes,
                entry,
                &chan_range,
                chan_plan,
                &pol_indices,
            )?;
        }
    }
    let _ = partition_request;
    collector.into_casa_value(ref_window_axes)
}

fn load_group_lookup(
    observation: &dyn Observation,
    pid: PartitionId,
    group_name: &str,
    chan_range: &std::ops::Range<usize>,
    state: &Msv4SelectionState,
    resolved: &ResolvedMsv4,
) -> PyResult<GroupLookup> {
    let entry = observation.catalogue().partition(pid);
    let ncorr = entry.correlations.len();
    let request = AccessRequest {
        partitions: vec![pid],
        data_group: group_name.into(),
        roles: Roles {
            values: true,
            flags: false,
            weights: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: false,
        },
        weights: WeightRequest::Stored,
        channels: chan_range.clone(),
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: casa_ms::TARGET_BATCH_BYTES,
    };
    let baseline_indices = resolved
        .baselines_by_partition
        .get(&pid)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut traversal = observation.bind_read(&request).map_err(msv4_error)?;
    let mut buffers = BatchBuffers::default();
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let mut cells = HashMap::new();
    let mut retained = 0usize;
    let budget = casa_ms::observation_io::creation::default_memory_bytes()
        .unwrap_or(128 * 1024 * 1024)
        .min(128 * 1024 * 1024);
    while let Some(event) = traversal.next(&mut buffers).map_err(msv4_error)? {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let Some(values) = batch.group.values else {
            continue;
        };
        let per_time = batch.samples_per_time();
        for t in 0..batch.times() {
            if !resolved
                .clauses
                .iter()
                .all(|c| c.field_selected(batch.field[t]))
            {
                continue;
            }
            let time_s = batch.time.seconds_since(t, mjd_zero);
            if !resolved.clauses.iter().all(|c| c.time_selected(time_s))
                || state
                    .time_range_s
                    .is_some_and(|(lo, hi)| time_s < lo || time_s > hi)
            {
                continue;
            }
            for &b in baseline_indices {
                let s = t * per_time + b;
                let bl = batch.baselines[b];
                let row_vals: Vec<Complex32> = values
                    .slice(ndarray::s![s, .., ..])
                    .iter()
                    .copied()
                    .collect();
                retained += row_vals.len() * std::mem::size_of::<Complex32>() + 64;
                if retained > budget {
                    return Err(runtime_error(format!(
                        "ms.getdata {group_name} data group exceeded memory budget ({budget} bytes)"
                    )));
                }
                cells.insert((time_s.to_bits(), bl.antenna1.0, bl.antenna2.0), row_vals);
            }
        }
    }
    Ok(GroupLookup { ncorr, cells })
}

fn check_supported_items(names: &BTreeSet<String>) -> PyResult<()> {
    for item in names {
        match item.as_str() {
            "antenna1" | "antenna2" | "ifr_number" | "data_desc_id" | "field_id" | "flag_row"
            | "scan_number" | "time" | "time_centroid" | "interval" | "exposure" | "axis_info"
            | "flag" | "flag_sum" | "weight" | "sigma" | "uvw" | "u" | "v" | "w" | "uvdist" => {}
            other if split_product(other).is_some() => {}
            unsupported => {
                return Err(unsupported_msv4(&format!(
                    "ms.getdata item {unsupported:?}"
                )));
            }
        }
    }
    Ok(())
}

fn split_product(name: &str) -> Option<(&'static str, &'static str)> {
    for prefix in PREFIXES {
        if let Some(rest) = name.strip_prefix(prefix)
            && let Some(&suffix) = PRODUCT_SUFFIXES.iter().find(|&&s| s == rest)
        {
            return Some((prefix, suffix));
        }
    }
    None
}

fn prefix_available(prefix: &str, has_corrected: bool, has_model: bool) -> bool {
    match prefix {
        "" => true,
        "corrected_" => has_corrected,
        "model_" => has_model,
        "ratio_" | "residual_" => has_corrected && has_model,
        "obs_residual_" => has_model,
        _ => false,
    }
}

fn resolve_pol_indices(
    partition_corrs: &[Correlation],
    wanted: Option<&[String]>,
) -> PyResult<Vec<usize>> {
    let Some(wanted) = wanted else {
        return Ok((0..partition_corrs.len()).collect());
    };
    let mut indices = Vec::with_capacity(wanted.len());
    for label in wanted {
        let Some(pos) = partition_corrs
            .iter()
            .position(|c| c.label().eq_ignore_ascii_case(label))
        else {
            return Err(unsupported_msv4(&format!(
                "ms.selectpolarization({label}) Stokes conversion on MSv4"
            )));
        };
        indices.push(pos);
    }
    Ok(indices)
}

struct AxisMetadata {
    freqs: Vec<Vec<f64>>,
    resolutions: Vec<Vec<f64>>,
    corrs: Vec<String>,
}

fn record_axis_metadata(
    slot: &mut Option<AxisMetadata>,
    entry: &PartitionEntry,
    span: &std::ops::Range<usize>,
    plan: Option<VisibilityChannels>,
    pol_indices: &[usize],
) -> PyResult<()> {
    let freqs = &entry.frequencies_hz[span.clone()];
    let widths = &entry.channel_widths_hz[span.clone()];
    let (chan_freq, resolution) = if let Some(plan) = plan {
        let mut f_out = Vec::with_capacity(plan.count());
        let mut w_out = Vec::with_capacity(plan.count());
        for range in plan.ranges() {
            f_out.push(freqs[range.clone()].iter().sum::<f64>() / range.len() as f64);
            w_out.push(
                widths[range.clone()].iter().map(|w| w.abs()).sum::<f64>() / range.len() as f64,
            );
        }
        (f_out, w_out)
    } else {
        (freqs.to_vec(), widths.iter().map(|w| w.abs()).collect())
    };
    let corr_axis = pol_indices
        .iter()
        .map(|&i| entry.correlations[i].label().to_owned())
        .collect();
    let entry_slot = slot.get_or_insert_with(|| AxisMetadata {
        freqs: Vec::new(),
        resolutions: Vec::new(),
        corrs: corr_axis,
    });
    if entry_slot
        .freqs
        .first()
        .is_some_and(|first| first.len() != chan_freq.len())
    {
        return Err(runtime_error(
            "spectral windows have different channel counts",
        ));
    }
    entry_slot.freqs.push(chan_freq);
    entry_slot.resolutions.push(resolution);
    Ok(())
}

struct DataCollector<'a> {
    names: &'a BTreeSet<String>,
    increment: usize,
    has_corrected: bool,
    has_model: bool,
    nrows: usize,
    n_chan: Option<usize>,
    n_corr: Option<usize>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    ifr_number: Vec<i32>,
    ddid: Vec<i32>,
    field_id: Vec<i32>,
    scan_number: Vec<i32>,
    flag_row: Vec<bool>,
    time: Vec<f64>,
    time_centroid: Vec<f64>,
    interval: Vec<f64>,
    exposure: Vec<f64>,
    uvw: Vec<f64>,
    u: Vec<f64>,
    v: Vec<f64>,
    w: Vec<f64>,
    uvdist: Vec<f64>,
    flag: Vec<bool>,
    flag_sum: Option<Array2<i64>>,
    weight: Vec<f32>,
    sigma: Vec<f32>,
    products: BTreeMap<&'static str, ProductBuffers>,
}

impl<'a> DataCollector<'a> {
    fn new(
        names: &'a BTreeSet<String>,
        increment: usize,
        has_corrected: bool,
        has_model: bool,
    ) -> Self {
        let mut products = BTreeMap::new();
        for name in names {
            if let Some((prefix, _)) = split_product(name)
                && prefix_available(prefix, has_corrected, has_model)
            {
                products
                    .entry(prefix)
                    .or_insert_with(|| ProductBuffers::new(prefix, names));
            }
        }
        Self {
            names,
            increment,
            has_corrected,
            has_model,
            nrows: 0,
            n_chan: None,
            n_corr: None,
            antenna1: Vec::new(),
            antenna2: Vec::new(),
            ifr_number: Vec::new(),
            ddid: Vec::new(),
            field_id: Vec::new(),
            scan_number: Vec::new(),
            flag_row: Vec::new(),
            time: Vec::new(),
            time_centroid: Vec::new(),
            interval: Vec::new(),
            exposure: Vec::new(),
            uvw: Vec::new(),
            u: Vec::new(),
            v: Vec::new(),
            w: Vec::new(),
            uvdist: Vec::new(),
            flag: Vec::new(),
            flag_sum: None,
            weight: Vec::new(),
            sigma: Vec::new(),
            products,
        }
    }

    fn needs_group(&self, group: &str) -> bool {
        match group {
            "corrected" => {
                self.has_corrected
                    && (self.products.contains_key("corrected_")
                        || self.products.contains_key("ratio_")
                        || self.products.contains_key("residual_"))
            }
            "model" => {
                self.has_model
                    && (self.products.contains_key("model_")
                        || self.products.contains_key("ratio_")
                        || self.products.contains_key("residual_")
                        || self.products.contains_key("obs_residual_"))
            }
            _ => false,
        }
    }

    fn needs_base_values(&self) -> bool {
        self.products.contains_key("") || self.products.contains_key("obs_residual_")
    }

    fn required_roles(&self, state: &Msv4SelectionState) -> Roles {
        let needs_flags = self
            .names
            .iter()
            .any(|n| matches!(n.as_str(), "flag" | "flag_row" | "flag_sum"))
            || state.channels.is_some_and(|c| c.width() > 1);
        Roles {
            values: self.needs_base_values(),
            flags: needs_flags,
            weights: true,
            uvw: self
                .names
                .iter()
                .any(|n| matches!(n.as_str(), "uvw" | "u" | "v" | "w" | "uvdist"))
                || state.needs_uvw(),
            time_centroid: self.names.contains("time_centroid"),
            interval: self.names.contains("interval"),
            exposure: self.names.contains("exposure"),
            scan: self.names.contains("scan_number") || state.needs_scan(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_row(
        &mut self,
        batch: &VisibilityBatch<'_>,
        row: &SelectedSample,
        ddid: i32,
        chan_plan: Option<VisibilityChannels>,
        pol_indices: &[usize],
        corrected_map: Option<&GroupLookup>,
        model_map: Option<&GroupLookup>,
    ) -> PyResult<()> {
        let in_chans = batch.channel_count();
        let out_chans = chan_plan.map_or(in_chans, VisibilityChannels::count);
        let out_corr = pol_indices.len();
        if self.n_chan.is_some_and(|c| c != out_chans) || self.n_corr.is_some_and(|p| p != out_corr)
        {
            return Err(runtime_error(
                "selected rows have variable visibility cell shapes",
            ));
        }
        self.n_chan = Some(out_chans);
        self.n_corr = Some(out_corr);
        if self.nrows == 0 && self.names.contains("flag_sum") {
            self.flag_sum = Some(Array2::zeros((out_corr, out_chans).f()));
        }
        self.nrows += 1;

        self.push_row_scalars(batch, row, ddid);
        self.push_cell_arrays(
            batch,
            row,
            out_chans,
            chan_plan,
            pol_indices,
            corrected_map,
            model_map,
        );
        Ok(())
    }

    fn push_row_scalars(&mut self, batch: &VisibilityBatch<'_>, row: &SelectedSample, ddid: i32) {
        let sample = row.sample;
        let a1 = row.baseline.antenna1.0 as i32;
        let a2 = row.baseline.antenna2.0 as i32;
        if self.names.contains("antenna1") {
            self.antenna1.push(a1);
        }
        if self.names.contains("antenna2") {
            self.antenna2.push(a2);
        }
        if self.names.contains("ifr_number") {
            self.ifr_number.push(a1.wrapping_mul(1000).wrapping_add(a2));
        }
        if self.names.contains("data_desc_id") {
            self.ddid.push(ddid);
        }
        if self.names.contains("field_id") {
            self.field_id.push(row.field_id.0 as i32);
        }
        if self.names.contains("scan_number") {
            let number = row
                .scan_id
                .and_then(|id| batch.catalogue.scans[id.0 as usize].number)
                .unwrap_or(-1);
            self.scan_number.push(number);
        }
        if self.names.contains("time") {
            self.time.push(row.mjd_seconds);
        }
        if self.names.contains("time_centroid") {
            let tc = batch.timing.centroid.map_or(row.mjd_seconds, |c| {
                c.seconds_since(sample, MjdHighPrec::new(0.0, 0.0))
            });
            self.time_centroid.push(tc);
        }
        if self.names.contains("interval") {
            self.interval.push(batch.interval_s(sample).unwrap_or(0.0));
        }
        if self.names.contains("exposure") {
            self.exposure.push(batch.exposure_s(sample).unwrap_or(0.0));
        }
        if let Some(xyz) = row.uvw {
            if self.names.contains("uvw") {
                self.uvw.extend_from_slice(&xyz);
            }
            if self.names.contains("u") {
                self.u.push(xyz[0]);
            }
            if self.names.contains("v") {
                self.v.push(xyz[1]);
            }
            if self.names.contains("w") {
                self.w.push(xyz[2]);
            }
            if self.names.contains("uvdist") {
                self.uvdist.push(xyz[0].hypot(xyz[1]));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_cell_arrays(
        &mut self,
        batch: &VisibilityBatch<'_>,
        row: &SelectedSample,
        out_chans: usize,
        chan_plan: Option<VisibilityChannels>,
        pol_indices: &[usize],
        corrected_map: Option<&GroupLookup>,
        model_map: Option<&GroupLookup>,
    ) {
        let sample = row.sample;
        let need_vis = !self.products.is_empty();
        let emit_flag = self.names.contains("flag");
        let need_flag = emit_flag || self.names.contains("flag_row") || self.flag_sum.is_some();
        let emit_weight = self.names.contains("weight");
        let emit_sigma = self.names.contains("sigma");
        let need_noise = emit_weight || emit_sigma;
        let bin_noise = need_noise && chan_plan.is_some_and(|plan| plan.width() > 1);
        if need_noise && !bin_noise {
            for &pol in pol_indices {
                let (weight, sigma) = raw_row_noise(batch, sample, pol, emit_sigma);
                if emit_weight {
                    self.weight.push(weight);
                }
                if emit_sigma {
                    self.sigma.push(sigma);
                }
            }
        }
        if !need_vis && !need_flag && !bin_noise {
            return;
        }

        let key = (
            row.mjd_seconds.to_bits(),
            row.baseline.antenna1.0,
            row.baseline.antenna2.0,
        );
        let corr_cells =
            corrected_map.and_then(|m| m.cells.get(&key).map(|v| (m.ncorr, v.as_slice())));
        let model_cells =
            model_map.and_then(|m| m.cells.get(&key).map(|v| (m.ncorr, v.as_slice())));

        let mut all_flagged = true;
        let mut bins = if bin_noise {
            vec![[BinNoise::default(); 2]; pol_indices.len()]
        } else {
            Vec::new()
        };

        for chan_idx in 0..out_chans {
            let span = chan_plan.map_or(chan_idx..chan_idx + 1, |p| {
                p.ranges().nth(chan_idx).expect("checked channel bin")
            });
            for (pol_out, &pol_in) in pol_indices.iter().enumerate() {
                let bin = |cells| bin_channel_pol(batch, sample, &span, pol_in, cells);
                let (base_val, flagged, bin_w) = bin(ChannelCells::Observed);
                all_flagged &= flagged;
                if flagged && let Some(counts) = &mut self.flag_sum {
                    counts[[pol_out, chan_idx]] += 1;
                }
                if let Some(pair) = bins.get_mut(pol_out) {
                    let stats = &mut pair[usize::from(flagged)];
                    stats.weight += bin_w;
                    stats.sigma += sigma_from_weight(bin_w);
                    stats.count += 1;
                }
                if emit_flag {
                    self.flag.push(flagged);
                }
                if need_vis {
                    let corr_val = corr_cells.map(|cells| bin(ChannelCells::Corrected(cells)).0);
                    let model_val = model_cells.map(|cells| bin(ChannelCells::Model(cells)).0);
                    for (&prefix, buf) in &mut self.products {
                        let val = combine_prefix(
                            prefix,
                            base_val,
                            corr_val,
                            model_val,
                            flagged && span.len() > 1,
                        );
                        buf.push(val);
                    }
                }
            }
        }
        if self.names.contains("flag_row") {
            self.flag_row.push(all_flagged);
        }
        for [good, flagged] in bins {
            let stats = if good.count > 0 { good } else { flagged };
            let count = stats.count.max(1) as f32;
            if emit_weight {
                self.weight.push(stats.weight / count);
            }
            if emit_sigma {
                self.sigma.push(stats.sigma / count);
            }
        }
    }

    fn into_casa_value(self, axes: Option<AxisMetadata>) -> PyResult<CasaValue> {
        if self.nrows == 0 {
            return Ok(CasaValue::empty_record());
        }
        let n_corr = self.n_corr.unwrap_or(0);
        let n_chan = self.n_chan.unwrap_or(0);
        let n_rows = self.nrows;
        let shape3 = [n_corr, n_chan, n_rows];
        let shape2 = [n_corr, n_rows];
        let mut fields = Vec::new();
        let mut push = |key: &str, value: ArrayValue| {
            fields.push(RecordField::new(key, Value::Array(value)));
        };
        if self.names.contains("antenna1") {
            push("antenna1", ArrayValue::Int32(vec1d(self.antenna1)));
        }
        if self.names.contains("antenna2") {
            push("antenna2", ArrayValue::Int32(vec1d(self.antenna2)));
        }
        if self.names.contains("ifr_number") {
            push("ifr_number", ArrayValue::Int32(vec1d(self.ifr_number)));
        }
        if self.names.contains("data_desc_id") {
            push("data_desc_id", ArrayValue::Int32(vec1d(self.ddid)));
        }
        if self.names.contains("field_id") {
            push("field_id", ArrayValue::Int32(vec1d(self.field_id)));
        }
        if self.names.contains("scan_number") {
            push("scan_number", ArrayValue::Int32(vec1d(self.scan_number)));
        }
        if self.names.contains("flag_row") {
            push("flag_row", ArrayValue::Bool(vec1d(self.flag_row)));
        }
        if self.names.contains("time") {
            push("time", ArrayValue::Float64(vec1d(self.time)));
        }
        if self.names.contains("time_centroid") {
            push(
                "time_centroid",
                ArrayValue::Float64(vec1d(self.time_centroid)),
            );
        }
        if self.names.contains("interval") {
            push("interval", ArrayValue::Float64(vec1d(self.interval)));
        }
        if self.names.contains("exposure") {
            push("exposure", ArrayValue::Float64(vec1d(self.exposure)));
        }
        if self.names.contains("uvw") {
            push(
                "uvw",
                ArrayValue::Float64(shaped_f(&[3, n_rows], self.uvw)?),
            );
        }
        if self.names.contains("u") {
            push("u", ArrayValue::Float64(vec1d(self.u)));
        }
        if self.names.contains("v") {
            push("v", ArrayValue::Float64(vec1d(self.v)));
        }
        if self.names.contains("w") {
            push("w", ArrayValue::Float64(vec1d(self.w)));
        }
        if self.names.contains("uvdist") {
            push("uvdist", ArrayValue::Float64(vec1d(self.uvdist)));
        }
        if self.names.contains("flag") {
            push("flag", ArrayValue::Bool(shaped_f(&shape3, self.flag)?));
        }
        if let Some(counts) = self.flag_sum {
            push("flag_sum", ArrayValue::Int64(counts.into_dyn()));
        }
        if self.names.contains("weight") {
            push(
                "weight",
                ArrayValue::Float32(shaped_f(&shape2, self.weight)?),
            );
        }
        if self.names.contains("sigma") {
            push("sigma", ArrayValue::Float32(shaped_f(&shape2, self.sigma)?));
        }
        emit_product_fields(self.names, self.products, &shape3, &mut fields)?;
        if self.names.contains("axis_info")
            && let Some(AxisMetadata {
                freqs,
                resolutions,
                corrs,
            }) = axes
        {
            let win_count = freqs.len();
            let chan_count = freqs.first().map_or(0, Vec::len);
            let freq_axis = RecordValue::new(vec![
                RecordField::new(
                    "chan_freq",
                    Value::Array(ArrayValue::Float64(shaped_f(
                        &[chan_count, win_count],
                        freqs.into_iter().flatten().collect(),
                    )?)),
                ),
                RecordField::new(
                    "resolution",
                    Value::Array(ArrayValue::Float64(shaped_f(
                        &[chan_count, win_count],
                        resolutions.into_iter().flatten().collect(),
                    )?)),
                ),
            ]);
            let axis_info = RecordValue::new(vec![
                RecordField::new("corr_axis", Value::Array(ArrayValue::String(vec1d(corrs)))),
                RecordField::new("freq_axis", Value::Record(freq_axis)),
            ]);
            fields.push(RecordField::new("axis_info", Value::Record(axis_info)));
        }
        Ok(super::super::owned_record::visibility_record(
            RecordValue::new(fields),
        ))
    }
}

#[derive(Clone, Copy, Default)]
struct BinNoise {
    weight: f32,
    sigma: f32,
    count: usize,
}

// Conversion retains the spectrum and discards MSv2 row statistics. Estimate
// both over the full window even for a width-one channel selection. Flags
// and the requested output columns must not change the contributing cells.
fn raw_row_noise(
    batch: &VisibilityBatch<'_>,
    sample: usize,
    pol: usize,
    need_sigma: bool,
) -> (f32, f32) {
    let Some(weights) = batch.group.weights else {
        return (0.0, 0.0);
    };
    let mut weight = 0.0_f64;
    let mut sigma = 0.0_f64;
    let mut count = 0usize;
    for &w in weights.slice(ndarray::s![sample, .., pol]) {
        if w.is_finite() && w > 0.0 {
            let w = f64::from(w);
            weight += w;
            if need_sigma {
                sigma += w.sqrt().recip();
            }
            count += 1;
        }
    }
    if count == 0 {
        return (0.0, 0.0);
    }
    let n = count as f64;
    ((weight / n) as f32, (sigma / n) as f32)
}

fn sigma_from_weight(weight: f32) -> f32 {
    if weight > 0.0 {
        1.0 / weight.sqrt()
    } else {
        0.0
    }
}

fn combine_prefix(
    prefix: &str,
    base: Complex32,
    corrected: Option<Complex32>,
    model: Option<Complex32>,
    flagged_bin: bool,
) -> Complex32 {
    match prefix {
        "" => base,
        "corrected_" => corrected.unwrap_or_default(),
        "model_" => model.unwrap_or_default(),
        "ratio_" if flagged_bin => Complex32::default(),
        "ratio_" => divide_visibility(corrected.unwrap_or_default(), model.unwrap_or_default()),
        "residual_" => corrected.unwrap_or_default() - model.unwrap_or_default(),
        "obs_residual_" => base - model.unwrap_or_default(),
        _ => Complex32::default(),
    }
}

fn emit_product_fields(
    names: &BTreeSet<String>,
    mut products: BTreeMap<&'static str, ProductBuffers>,
    shape3: &[usize; 3],
    fields: &mut Vec<RecordField>,
) -> PyResult<()> {
    for prefix in PREFIXES {
        if let Some(buf) = products.remove(prefix) {
            if let Some(data) = buf.data {
                fields.push(RecordField::new(
                    format!("{prefix}data"),
                    Value::Array(ArrayValue::Complex32(shaped_f(shape3, data)?)),
                ));
            }
            for (suffix, arr) in [
                ("amplitude", buf.amplitude),
                ("phase", buf.phase),
                ("real", buf.real),
                ("imaginary", buf.imaginary),
            ] {
                if let Some(values) = arr {
                    fields.push(RecordField::new(
                        format!("{prefix}{suffix}"),
                        Value::Array(ArrayValue::Float32(shaped_f(shape3, values)?)),
                    ));
                }
            }
        } else {
            for suffix in PRODUCT_SUFFIXES {
                let key = format!("{prefix}{suffix}");
                if names.contains(&key) {
                    let empty = if suffix == "data" {
                        ArrayValue::Complex32(vec1d(Vec::new()))
                    } else {
                        ArrayValue::Float32(vec1d(Vec::new()))
                    };
                    fields.push(RecordField::new(key, Value::Array(empty)));
                }
            }
        }
    }
    Ok(())
}

enum ChannelCells<'a> {
    Observed,
    Corrected((usize, &'a [Complex32])),
    Model((usize, &'a [Complex32])),
}

fn bin_channel_pol(
    batch: &VisibilityBatch<'_>,
    sample: usize,
    span: &std::ops::Range<usize>,
    pol: usize,
    cells: ChannelCells<'_>,
) -> (Complex32, bool, f32) {
    // As in MSv2 select_channels, the model is a prediction. Average it over
    // unflagged channels without applying the measured noise weights.
    let (alt_cells, weights) = match cells {
        ChannelCells::Observed => (None, batch.group.weights),
        ChannelCells::Corrected(cells) => (Some(cells), batch.group.weights),
        ChannelCells::Model(cells) => (Some(cells), None),
    };
    let cell_val = |chan: usize| match alt_cells {
        Some((ncorr, slice)) => slice.get(chan * ncorr + pol).copied().unwrap_or_default(),
        None => batch
            .group
            .values
            .map_or(Complex32::default(), |vals| vals[[sample, chan, pol]]),
    };
    if span.len() == 1 {
        let chan = span.start;
        let flagged = batch
            .group
            .flags
            .is_some_and(|flags| flags[[sample, chan, pol]]);
        // Only wider bins consume the third result. Raw row noise is
        // estimated once from the stored window, outside this loop.
        return (cell_val(chan), flagged, 0.0);
    }
    let mut sum_val = Complex32::default();
    let mut sum_w = 0.0f32;
    let mut w_sums = [0.0f32, 0.0f32];
    let mut any_unflagged = false;
    for chan in span.clone() {
        let flagged = batch
            .group
            .flags
            .is_some_and(|flags| flags[[sample, chan, pol]]);
        let val = cell_val(chan);
        let weight = weights.map_or(1.0, |weights| weights[[sample, chan, pol]]);
        let clean_w = if weight.is_finite() && weight >= 0.0 {
            weight
        } else {
            0.0
        };
        w_sums[usize::from(flagged)] += clean_w;
        any_unflagged |= !flagged;
        if !flagged && val.is_finite() && clean_w > 0.0 {
            sum_val += val * clean_w;
            sum_w += clean_w;
        }
    }
    let avg_val = if sum_w > 0.0 {
        sum_val / sum_w
    } else {
        Complex32::default()
    };
    let bin_flag = !any_unflagged;
    let bin_weight = w_sums[usize::from(bin_flag)];
    (avg_val, bin_flag, bin_weight)
}

fn vec1d<T>(values: Vec<T>) -> ArrayD<T> {
    ndarray::Array1::from_vec(values).into_dyn()
}

fn shaped_f<T>(shape: &[usize], values: Vec<T>) -> PyResult<ArrayD<T>> {
    ArrayD::from_shape_vec(IxDyn(shape).f(), values).map_err(runtime_error)
}
