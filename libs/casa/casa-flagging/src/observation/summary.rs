// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unified observation-boundary `flagdata(mode="summary")` implementation.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use casa_core::Correlation;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{Catalogue, PartitionId, VisibilityBatch};

use crate::flagging::correlation::{stored_planes, summary_products};
use crate::flagging::summary::{FlagCounts, FlagSummaryBreakdown};
use crate::{FlagDataMode, FlagDataReport, FlagDataRequest, FlagSummaryOptions, FlaggingError};

use super::rflag_growtime::{is_time_selected, row_selected_at};

const MAP_ENTRY_BYTES: usize = 64;

fn add_str_key(map: &mut BTreeMap<String, FlagCounts>, key: &str, counts: FlagCounts) {
    if let Some(existing) = map.get_mut(key) {
        existing.add(counts);
    } else {
        map.insert(key.to_owned(), counts);
    }
}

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

    fn held_bytes(&self) -> usize {
        let r = &self.report;
        let map_entries = r
            .antenna
            .len()
            .saturating_add(r.antenna_scan.as_ref().map_or(0, BTreeMap::len))
            .saturating_add(r.array.len())
            .saturating_add(r.baseline.as_ref().map_or(0, BTreeMap::len))
            .saturating_add(r.correlation.len())
            .saturating_add(r.field.len())
            .saturating_add(r.observation.len())
            .saturating_add(r.scan.len())
            .saturating_add(r.spw.len())
            .saturating_add(r.spw_correlation.as_ref().map_or(0, BTreeMap::len));
        let chan_bytes = self
            .channels
            .values()
            .map(|v| v.len().saturating_mul(std::mem::size_of::<FlagCounts>()))
            .fold(0usize, usize::saturating_add);
        map_entries
            .saturating_mul(MAP_ENTRY_BYTES)
            .saturating_add(chan_bytes)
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
    key_buf: String,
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
            key_buf: String::with_capacity(64),
        })
    }

    pub(super) fn planes(&self, stored: &[Correlation], selected: &[usize]) -> Option<Vec<usize>> {
        let required = self.products.as_ref()?;
        let mut planes = stored_planes(stored.iter().map(|c| c.label()), required);
        planes.retain(|p| selected.contains(p));
        Some(planes)
    }

    pub(crate) fn held_bytes(&self) -> usize {
        let by_field_bytes = self.by_field.as_ref().map_or(0, |map| {
            map.values()
                .map(|c| c.held_bytes().saturating_add(MAP_ENTRY_BYTES))
                .fold(0usize, usize::saturating_add)
        });
        self.overall.held_bytes().saturating_add(by_field_bytes)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "accumulates summary counts over one delivered observation batch"
    )]
    pub(crate) fn record_batch(
        &mut self,
        path: &Path,
        batch: &VisibilityBatch<'_>,
        cat: &Catalogue,
        pid: PartitionId,
        spw_id: i32,
        sel_chans: &[usize],
        row_correlations: &[usize],
        corr_indices: &[usize],
        selection: &ObservationSelection,
    ) -> Result<usize, FlaggingError> {
        let mut selected_rows = 0;
        let opts = self.options;
        let kept_bls = selection.baseline_indices(pid);
        let in_b = batch.samples_per_time();
        let scans = batch.scan;
        let weights = batch.group.weights.expect("requested weights");
        let flags = batch.group.flags.expect("requested flags");
        let entry = cat.partition(pid);
        let corrs = &entry.correlations;
        let spw_key = spw_id.to_string();
        let obs_key = entry.observation.0.to_string();
        let arr_key = if self.is_msv4 { "-1" } else { "0" };
        let mjd0 = MjdHighPrec::new(0.0, 0.0);

        for t in 0..batch.times() {
            let field_id = batch.field[t];
            let mjd_s = batch.time.seconds_since(t, mjd0);
            let scan_key = if let Some(scans) = scans {
                let scan_id = scans[t];
                if !is_time_selected(selection, cat, pid, field_id, scan_id, mjd_s) {
                    continue;
                }
                let scan_entry = cat.scans.get(scan_id.0 as usize).ok_or_else(|| {
                    FlaggingError::MutateFlags {
                        path: path.display().to_string(),
                        reason: format!("scan ID {} out of bounds", scan_id.0),
                    }
                })?;
                if let Some(num) = scan_entry.number {
                    num.to_string()
                } else if !scan_entry.name.is_empty() {
                    scan_entry.name.clone()
                } else {
                    scan_id.0.to_string()
                }
            } else {
                if !selection.field_selected(field_id)
                    || !selection.time_selected(mjd_s)
                    || selection.scan_ranges.is_some()
                {
                    continue;
                }
                "0".to_string()
            };
            let field_name = cat
                .fields
                .get(field_id.0 as usize)
                .ok_or_else(|| FlaggingError::MutateFlags {
                    path: path.display().to_string(),
                    reason: format!("field ID {} out of bounds", field_id.0),
                })?
                .name
                .as_str();

            for &bl_idx in kept_bls {
                let s = t * in_b + bl_idx;
                let bl = batch.baselines[bl_idx];
                if self.autocorr && bl.antenna1 != bl.antenna2 {
                    continue;
                }
                if !row_selected_at(
                    batch,
                    weights,
                    s,
                    pid,
                    sel_chans,
                    row_correlations,
                    selection,
                ) {
                    continue;
                }

                selected_rows += 1;
                // The agent filters products after deciding which rows were acquired.
                if corr_indices.is_empty() {
                    continue;
                }
                let a1 = cat
                    .antennas
                    .get(bl.antenna1.0 as usize)
                    .ok_or_else(|| FlaggingError::MutateFlags {
                        path: path.display().to_string(),
                        reason: format!("antenna ID {} out of bounds", bl.antenna1.0),
                    })?
                    .name
                    .as_str();
                let a2 = cat
                    .antennas
                    .get(bl.antenna2.0 as usize)
                    .ok_or_else(|| FlaggingError::MutateFlags {
                        path: path.display().to_string(),
                        reason: format!("antenna ID {} out of bounds", bl.antenna2.0),
                    })?
                    .name
                    .as_str();
                let mut field = self.by_field.as_mut().map(|fields| {
                    if !fields.contains_key(field_name) {
                        fields.insert(field_name.to_owned(), Counts::new(opts));
                    }
                    fields.get_mut(field_name).expect("inserted field")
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
                        // On MSv4, non-finite weights are already folded into `flags` by the cursor;
                        // on MSv2, `flags` carries the true stored FLAG || FLAG_ROW bit.
                        let cell = FlagCounts {
                            flagged: u64::from(flags[[s, c, p]]),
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
                    self.key_buf.clear();
                    if opts.spwcorr {
                        let _ = write!(&mut self.key_buf, "{spw_id}:{corr}");
                    }
                    for dst in std::iter::once(&mut self.overall).chain(field.as_deref_mut()) {
                        add_str_key(&mut dst.report.correlation, corr, product);
                        if let Some(map) = &mut dst.report.spw_correlation {
                            add_str_key(map, &self.key_buf, product);
                        }
                    }
                    sample.add(product);
                }

                for dst in std::iter::once(&mut self.overall).chain(field) {
                    record_row_axes(
                        &mut dst.report,
                        &mut self.key_buf,
                        sample,
                        a1,
                        a2,
                        arr_key,
                        field_name,
                        &obs_key,
                        &scan_key,
                        &spw_key,
                        opts,
                    );
                }
            }
        }
        Ok(selected_rows)
    }

    pub(crate) fn finish(
        self,
        path: &Path,
        selected_rows: usize,
    ) -> Result<FlagDataReport, FlaggingError> {
        let opts = self.options;
        let mut overall = self.overall.finish();
        overall.filter_entries(opts);
        if let Some(by_field) = self.by_field {
            if let Some(reserved) = ["type", "name"]
                .into_iter()
                .find(|name| by_field.contains_key(*name))
            {
                return Err(FlaggingError::MutateFlags {
                    path: path.display().to_string(),
                    reason: format!(
                        "RecordRep::defineDataField - incorrect data type used for field {reserved}"
                    ),
                });
            }
            overall.by_field = Some(
                by_field
                    .into_iter()
                    .filter(|(_, counts)| opts.includes(counts.report.overall))
                    .map(|(name, counts)| (name, counts.finish()))
                    .collect(),
            );
        }
        let flagged_samples = usize::try_from(overall.overall.flagged).unwrap_or(usize::MAX);
        let total_samples = usize::try_from(overall.overall.total).unwrap_or(usize::MAX);
        Ok(FlagDataReport {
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
        })
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "updates all summary breakdown maps once per sample"
)]
fn record_row_axes(
    dst: &mut FlagSummaryBreakdown,
    key_buf: &mut String,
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
    add_str_key(&mut dst.antenna, a1, counts);
    if a2 != a1 {
        add_str_key(&mut dst.antenna, a2, counts);
    }
    if opts.basecnt {
        key_buf.clear();
        let _ = write!(key_buf, "{a1}&&{a2}");
        add_str_key(dst.baseline.as_mut().unwrap(), key_buf, counts);
        key_buf.clear();
        let _ = write!(key_buf, "{a1}:{scan_num}");
        add_str_key(dst.antenna_scan.as_mut().unwrap(), key_buf, counts);
        if a2 != a1 {
            key_buf.clear();
            let _ = write!(key_buf, "{a2}:{scan_num}");
            add_str_key(dst.antenna_scan.as_mut().unwrap(), key_buf, counts);
        }
    }
    add_str_key(&mut dst.array, arr_key, counts);
    add_str_key(&mut dst.field, field_name, counts);
    add_str_key(&mut dst.observation, obs_key, counts);
    add_str_key(&mut dst.scan, scan_num, counts);
    add_str_key(&mut dst.spw, spw_key, counts);
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, ScalarValue, Value};
    use casa_ms::MeasurementSet;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};
    use tempfile::tempdir;

    use crate::observation::rflag_growtime::test_util::{SyntheticRowSpec, build_synthetic_ms};
    use crate::observation::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use crate::{FlagDataMode, FlagDataRequest, FlagSummaryOptions, FlaggingError};

    #[test]
    fn summary_does_not_count_unflagged_nan_weight_spectrum_as_flagged_on_msv2() {
        let tmp = tempdir().unwrap();
        let seed_rows = vec![SyntheticRowSpec::new(
            0,
            1,
            0,
            1,
            0.0,
            vec![false, true, false, false],
        )];
        let seed = build_synthetic_ms(tmp.path(), "summary_nan_ws.ms", 4, 1, &seed_rows);
        let mut ms = MeasurementSet::open(&seed).unwrap();
        let ws = ArrayD::from_shape_vec(IxDyn(&[1, 4]).f(), vec![f32::NAN, 1.0, 1.0, 1.0]).unwrap();
        ms.main_table_mut()
            .add_column(
                casa_tables::ColumnSchema::array_fixed(
                    "WEIGHT_SPECTRUM",
                    casa_core::PrimitiveType::Float32,
                    vec![1, 4],
                ),
                Some(Value::Array(ArrayValue::Float32(ws))),
            )
            .unwrap();
        ms.save().unwrap();

        let req = FlagDataRequest {
            mode: FlagDataMode::Summary,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let obs =
            run_observation_flagdata_with_policy(&seed, &req, false, FlaggingRunPolicy::default())
                .unwrap();
        let leg = crate::flagdata_path(&seed, &req).unwrap();
        assert_eq!(obs.report.flagged_samples, 1);
        assert_eq!(obs.report.total_samples, 4);
        assert_eq!(obs.report.flagged_samples, leg.flagged_samples);
        assert_eq!(obs.report.total_samples, leg.total_samples);
        assert!(obs.peak_memory.aggregate_state_bytes > 0);
    }

    #[test]
    fn summary_fieldcnt_rejects_reserved_field_name() {
        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let ms_path = build_synthetic_ms(tmp.path(), "summary_reserved.ms", 2, 2, &[r]);
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        ms.subtable_mut(casa_ms::schema::SubtableId::Field)
            .unwrap()
            .cell_accessor_mut(0, "NAME")
            .unwrap()
            .set(Value::Scalar(ScalarValue::String("type".into())))
            .unwrap();
        ms.save().unwrap();

        let req = FlagDataRequest {
            mode: FlagDataMode::Summary,
            summary_options: FlagSummaryOptions {
                fieldcnt: true,
                ..FlagSummaryOptions::default()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let err = run_observation_flagdata_with_policy(
            &ms_path,
            &req,
            false,
            FlaggingRunPolicy::default(),
        )
        .expect_err("reserved field name 'type' must fail with fieldcnt=true");
        assert!(matches!(err, FlaggingError::MutateFlags { .. }));
    }
}
