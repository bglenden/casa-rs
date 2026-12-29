// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unified observation-boundary `flagdata(mode="summary")` implementation.

use std::collections::{BTreeMap, BTreeSet};

use casa_core::Correlation;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{Catalogue, PartitionId, VisibilityBatch};

use crate::flagging::correlation::{stored_planes, summary_products};
use crate::flagging::summary::{FlagCounts, FlagSummaryBreakdown};
use crate::{FlagDataMode, FlagDataReport, FlagDataRequest, FlagSummaryOptions, FlaggingError};

// Keep selected channel counts dense while streaming. Format each report
// key once, after the last batch and only for windows with selected rows.
struct Counts {
    report: FlagSummaryBreakdown,
    channels: BTreeMap<i32, Vec<FlagCounts>>,
}

impl Counts {
    fn new(opts: FlagSummaryOptions) -> Self {
        Self {
            report: FlagSummaryBreakdown::with_options(opts),
            channels: BTreeMap::new(),
        }
    }

    fn channels(&mut self, spw: i32, len: usize) -> &mut [FlagCounts] {
        let counts = self.channels.entry(spw).or_default();
        if counts.len() < len {
            counts.resize(len, FlagCounts::default());
        }
        counts
    }

    fn finish(mut self) -> FlagSummaryBreakdown {
        self.report.set_channel_counts(self.channels);
        self.report
    }
}

pub(crate) struct SummaryAccumulator {
    overall: Counts,
    by_field: Option<BTreeMap<String, Counts>>,
    options: FlagSummaryOptions,
    autocorr: bool,
    products: Option<BTreeSet<&'static str>>,
    is_msv4: bool,
}

impl SummaryAccumulator {
    pub(crate) fn new(
        request: &FlagDataRequest,
        is_msv4: bool,
        cat: &Catalogue,
    ) -> Result<Self, FlaggingError> {
        let products = request.correlation.as_deref().and_then(|expression| {
            let labels = cat
                .partitions
                .iter()
                .flat_map(|entry| entry.correlations.iter().map(|c| c.label()));
            summary_products(expression, labels)
        });
        // CASA admits a summary when any setup has every requested product,
        // even if subsequent row or window selection excludes that setup.
        if let Some(required) = &products
            && (required.is_empty()
                || !cat.partitions.iter().any(|entry| {
                    required
                        .iter()
                        .all(|name| entry.correlations.iter().any(|c| c.label() == *name))
                }))
        {
            return Err(FlaggingError::MissingCorrelationSummary);
        }
        Ok(Self {
            overall: Counts::new(request.summary_options),
            by_field: request.summary_options.fieldcnt.then(BTreeMap::new),
            options: request.summary_options,
            autocorr: request.autocorr,
            products,
            is_msv4,
        })
    }

    pub(super) fn planes(&self, stored: &[Correlation], selected: &[usize]) -> Option<Vec<usize>> {
        let required = self.products.as_ref()?;
        let mut planes = stored_planes(stored.iter().map(|c| c.label()), required);
        planes.retain(|p| selected.contains(p));
        Some(planes)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "accumulates summary counts over one delivered observation batch"
    )]
    pub(crate) fn record_batch(
        &mut self,
        batch: &VisibilityBatch<'_>,
        cat: &Catalogue,
        pid: PartitionId,
        spw_id: i32,
        sel_chans: &[usize],
        row_correlations: &[usize],
        corr_indices: &[usize],
        selection: &ObservationSelection,
    ) -> usize {
        let mut selected_rows = 0;
        let opts = self.options;
        let kept_bls = selection.baseline_indices(pid);
        let in_b = batch.samples_per_time();
        let scans = batch.scan.expect("requested scan");
        let weights = batch.group.weights.expect("requested weights");
        let flags = batch.group.flags.expect("requested flags");
        let entry = cat.partition(pid);
        let corrs = &entry.correlations;
        let spw_key = spw_id.to_string();
        let obs_key = entry.observation.0.to_string();
        let arr_key = if self.is_msv4 { "-1" } else { "0" }.to_string();
        let mjd0 = MjdHighPrec::new(0.0, 0.0);

        for t in 0..batch.times() {
            let field_id = batch.field[t];
            let scan_id = scans[t];
            let mjd_s = batch.time.seconds_since(t, mjd0);
            if !selection.field_selected(field_id)
                || !selection.scan_selected(cat, scan_id)
                || !selection.scan_intent_selected(cat, pid, scan_id)
                || !selection.time_selected(mjd_s)
            {
                continue;
            }
            let field_name = cat.fields[field_id.0 as usize].name.clone();
            let scan_num = cat.scans[scan_id.0 as usize]
                .number
                .unwrap_or(scan_id.0 as i32)
                .to_string();

            for &bl_idx in kept_bls {
                let s = t * in_b + bl_idx;
                let bl = batch.baselines[bl_idx];
                if self.autocorr && bl.antenna1 != bl.antenna2 {
                    continue;
                }
                let has_finite = row_correlations
                    .iter()
                    .any(|&p| sel_chans.iter().any(|&c| weights[[s, c, p]].is_finite()));
                if !has_finite {
                    continue;
                }
                if selection.uv_intervals.is_some()
                    && let Some(uvw) = batch.group.uvw
                {
                    let m = uvw.metres();
                    if !selection.uv_selected(pid, m[[s, 0]], m[[s, 1]]) {
                        continue;
                    }
                }

                selected_rows += 1;
                // The agent filters products after deciding which rows were acquired.
                if corr_indices.is_empty() {
                    continue;
                }
                let a1 = &cat.antennas[bl.antenna1.0 as usize].name;
                let a2 = &cat.antennas[bl.antenna2.0 as usize].name;
                let mut field = self.by_field.as_mut().map(|fields| {
                    fields
                        .entry(field_name.clone())
                        .or_insert_with(|| Counts::new(opts))
                });
                let mut sample = FlagCounts::default();
                for &p in corr_indices {
                    let mut channels = opts.spwchan.then(|| {
                        let len = sel_chans.len();
                        (
                            self.overall.channels(spw_id, len),
                            field.as_deref_mut().map(|f| f.channels(spw_id, len)),
                        )
                    });
                    let mut product = FlagCounts::default();
                    for (sel_idx, &c) in sel_chans.iter().enumerate() {
                        let cell = FlagCounts {
                            flagged: u64::from(flags[[s, c, p]] || !weights[[s, c, p]].is_finite()),
                            total: 1,
                        };
                        product.add(cell);
                        if let Some((overall, by_field)) = &mut channels {
                            overall[sel_idx].add(cell);
                            if let Some(local) = by_field {
                                local[sel_idx].add(cell);
                            }
                        }
                    }
                    let corr = corrs[p].label();
                    for dst in std::iter::once(&mut self.overall).chain(field.as_deref_mut()) {
                        dst.report
                            .correlation
                            .entry(corr.to_string())
                            .or_default()
                            .add(product);
                        if let Some(map) = &mut dst.report.spw_correlation {
                            map.entry(format!("{spw_id}:{corr}"))
                                .or_default()
                                .add(product);
                        }
                    }
                    sample.add(product);
                }

                for dst in std::iter::once(&mut self.overall).chain(field) {
                    record_row_axes(
                        &mut dst.report,
                        sample,
                        a1,
                        a2,
                        &arr_key,
                        &field_name,
                        &obs_key,
                        &scan_num,
                        &spw_key,
                        opts,
                    );
                }
            }
        }
        selected_rows
    }

    pub(crate) fn finish(self, selected_rows: usize) -> FlagDataReport {
        let opts = self.options;
        let mut overall = self.overall.finish();
        overall.filter_entries(opts);
        if let Some(by_field) = self.by_field {
            overall.by_field = Some(
                by_field
                    .into_iter()
                    .filter(|(_, counts)| opts.includes(counts.report.overall))
                    .map(|(name, counts)| (name, counts.finish()))
                    .collect(),
            );
        }
        let flagged_samples = overall.overall.flagged as usize;
        let total_samples = overall.overall.total as usize;
        FlagDataReport {
            mode: FlagDataMode::Summary,
            selected_rows,
            changed_rows: 0,
            changed_samples: 0,
            flagged_samples,
            total_samples,
            backup_version: None,
            timedev: None,
            freqdev: None,
            rflag_report: None,
            summary: Some(overall),
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "updates all summary breakdown maps once per sample"
)]
fn record_row_axes(
    dst: &mut FlagSummaryBreakdown,
    counts: FlagCounts,
    a1: &str,
    a2: &str,
    arr_key: &str,
    field_name: &str,
    obs_key: &str,
    scan_num: &str,
    spw_key: &str,
    opts: FlagSummaryOptions,
) {
    dst.overall.add(counts);
    dst.antenna.entry(a1.to_string()).or_default().add(counts);
    if a2 != a1 {
        dst.antenna.entry(a2.to_string()).or_default().add(counts);
    }
    if opts.basecnt {
        let bl_key = format!("{a1}&&{a2}");
        dst.baseline
            .as_mut()
            .unwrap()
            .entry(bl_key)
            .or_default()
            .add(counts);
        let as1 = format!("{a1}:{scan_num}");
        dst.antenna_scan
            .as_mut()
            .unwrap()
            .entry(as1)
            .or_default()
            .add(counts);
        if a2 != a1 {
            let as2 = format!("{a2}:{scan_num}");
            dst.antenna_scan
                .as_mut()
                .unwrap()
                .entry(as2)
                .or_default()
                .add(counts);
        }
    }
    dst.array
        .entry(arr_key.to_string())
        .or_default()
        .add(counts);
    dst.field
        .entry(field_name.to_string())
        .or_default()
        .add(counts);
    dst.observation
        .entry(obs_key.to_string())
        .or_default()
        .add(counts);
    dst.scan
        .entry(scan_num.to_string())
        .or_default()
        .add(counts);
    dst.spw.entry(spw_key.to_string()).or_default().add(counts);
}
