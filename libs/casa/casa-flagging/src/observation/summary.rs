// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unified observation-boundary `flagdata(mode="summary")` implementation.

use std::collections::BTreeMap;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{Catalogue, PartitionId, VisibilityBatch};

use crate::flagging::summary::{FlagCounts, FlagSummaryBreakdown};
use crate::{FlagDataMode, FlagDataReport, FlagDataRequest};

pub(crate) struct SummaryAccumulator {
    overall: FlagSummaryBreakdown,
    by_field: Option<BTreeMap<String, FlagSummaryBreakdown>>,
    request: FlagDataRequest,
    is_msv4: bool,
}

impl SummaryAccumulator {
    pub(crate) fn new(request: &FlagDataRequest, is_msv4: bool) -> Self {
        Self {
            overall: FlagSummaryBreakdown::with_options(request.summary_options),
            by_field: request.summary_options.fieldcnt.then(BTreeMap::new),
            request: request.clone(),
            is_msv4,
        }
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
        corr_indices: &[usize],
        selection: &ObservationSelection,
    ) {
        let opts = self.request.summary_options;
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
                if self.request.autocorr && bl.antenna1 != bl.antenna2 {
                    continue;
                }
                let has_finite = corr_indices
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

                let a1 = cat.antennas[bl.antenna1.0 as usize].name.clone();
                let a2 = cat.antennas[bl.antenna2.0 as usize].name.clone();
                let mut sample_flagged = 0u64;
                let mut sample_total = 0u64;

                for &p in corr_indices {
                    let corr_name = corrs[p].label().to_string();
                    let spw_corr_key = format!("{spw_id}:{corr_name}");
                    let mut p_flagged = 0u64;
                    let mut p_total = 0u64;
                    for (sel_idx, &c) in sel_chans.iter().enumerate() {
                        let is_fl = u64::from(flags[[s, c, p]] || !weights[[s, c, p]].is_finite());
                        p_flagged += is_fl;
                        p_total += 1;
                        if opts.spwchan {
                            let ckey = format!("{spw_id}:{sel_idx}");
                            let cnt = FlagCounts {
                                flagged: is_fl,
                                total: 1,
                            };
                            self.overall
                                .spw_channel
                                .as_mut()
                                .unwrap()
                                .entry(ckey.clone())
                                .or_default()
                                .add(cnt);
                            if let Some(by_f) = &mut self.by_field {
                                by_f.entry(field_name.clone())
                                    .or_insert_with(|| FlagSummaryBreakdown::with_options(opts))
                                    .spw_channel
                                    .as_mut()
                                    .unwrap()
                                    .entry(ckey)
                                    .or_default()
                                    .add(cnt);
                            }
                        }
                    }
                    let pc = FlagCounts {
                        flagged: p_flagged,
                        total: p_total,
                    };
                    self.overall
                        .correlation
                        .entry(corr_name.clone())
                        .or_default()
                        .add(pc);
                    if opts.spwcorr {
                        self.overall
                            .spw_correlation
                            .as_mut()
                            .unwrap()
                            .entry(spw_corr_key.clone())
                            .or_default()
                            .add(pc);
                    }
                    if let Some(by_f) = &mut self.by_field {
                        let entry = by_f
                            .entry(field_name.clone())
                            .or_insert_with(|| FlagSummaryBreakdown::with_options(opts));
                        entry.correlation.entry(corr_name).or_default().add(pc);
                        if opts.spwcorr {
                            entry
                                .spw_correlation
                                .as_mut()
                                .unwrap()
                                .entry(spw_corr_key)
                                .or_default()
                                .add(pc);
                        }
                    }
                    sample_flagged += p_flagged;
                    sample_total += p_total;
                }

                let rc = FlagCounts {
                    flagged: sample_flagged,
                    total: sample_total,
                };
                record_row_axes(
                    &mut self.overall,
                    rc,
                    &a1,
                    &a2,
                    &arr_key,
                    &field_name,
                    &obs_key,
                    &scan_num,
                    &spw_key,
                    opts,
                );
                if let Some(by_f) = &mut self.by_field {
                    let entry = by_f
                        .entry(field_name.clone())
                        .or_insert_with(|| FlagSummaryBreakdown::with_options(opts));
                    record_row_axes(
                        entry,
                        rc,
                        &a1,
                        &a2,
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
    }

    pub(crate) fn finish(mut self, selected_rows: usize) -> FlagDataReport {
        let opts = self.request.summary_options;
        self.overall.filter_entries(opts);
        if let Some(mut by_field) = self.by_field {
            by_field.retain(|_, b| opts.includes(b.overall));
            self.overall.by_field = Some(by_field);
        }
        let flagged_samples = self.overall.overall.flagged as usize;
        let total_samples = self.overall.overall.total as usize;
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
            summary: Some(self.overall),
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
    opts: crate::FlagSummaryOptions,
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
