// SPDX-License-Identifier: LGPL-3.0-or-later
//! Time, baseline, antenna, scan, field, and spectral-window averaging buckets
//! for [`super::build_observation_msexplore_output`].

use std::collections::BTreeMap;

use casa_core::Complex64;
use casa_core::measures::doppler::DopplerRef;
use casa_observation::{OrderedBaseline, PartitionEntry, VisibilityBatch};

use super::super::{
    AVG_TIME_BUCKET_EPSILON_SECONDS, ChannelBin, MsScatterPlotMsMetadata, MsScatterPointRef,
};
use super::helpers::{
    AxisEvalInput, PanelAccum, PointRecord, SampleIds, SeriesGroup, eval_observation_axis,
    make_series_id, panels_for_sample, series_group_for,
};
use super::{SampleEmitContext, ScatterContext, combine_column_value};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct AvgBucketKey {
    panel_rank: i32,
    panel_key: String,
    group_key: String,
    corr_slot: usize,
    bin_ordinal: usize,
    time_bucket: i64,
    scan_key: i32,
    field_key: u32,
    spw_key: u32,
    ant_or_baseline: [u32; 2],
}

pub(super) struct AvgAccumulator {
    panel_label: String,
    group_label: String,
    values: Vec<Complex64>,
    weights: Vec<f64>,
    flags: Vec<bool>,
    flag_row_any: bool,
    time_sum: f64,
    time_min_mjd_s: Option<f64>,
    time_max_mjd_s: Option<f64>,
    time_count: usize,
    interval_sum: f64,
    interval_count: usize,
    uvw_sum: [f64; 3],
    uvw_weight: f64,
    freq_sum: f64,
    freq_count: usize,
    rest_freq_hz: f64,
    doppler_ref: DopplerRef,
    scan_num: i32,
    field_id: u32,
    spw_id: u32,
    baseline: OrderedBaseline,
    obs_id: u32,
    display_channel: usize,
    first_row_ref: MsScatterPointRef,
}

impl AvgAccumulator {
    fn new(
        panel: &super::helpers::PanelIdentity,
        group: &SeriesGroup,
        partition: &PartitionEntry,
        bin: &ChannelBin,
        corr_slot: usize,
        info: &SampleEmitContext<'_>,
        doppler_ref: DopplerRef,
    ) -> Self {
        Self {
            panel_label: panel.label.clone(),
            group_label: group.label.clone(),
            values: Vec::new(),
            weights: Vec::new(),
            flags: Vec::new(),
            flag_row_any: false,
            time_sum: 0.0,
            time_min_mjd_s: None,
            time_max_mjd_s: None,
            time_count: 0,
            interval_sum: 0.0,
            interval_count: 0,
            uvw_sum: [0.0; 3],
            uvw_weight: 0.0,
            freq_sum: 0.0,
            freq_count: 0,
            rest_freq_hz: info.rest_freq_hz,
            doppler_ref,
            scan_num: info.scan_num,
            field_id: info.field_id.0,
            spw_id: partition.window.0,
            baseline: info.baseline,
            obs_id: partition.observation.0,
            display_channel: bin.display_channel(),
            first_row_ref: MsScatterPointRef {
                row: info.row_ref,
                corr: corr_slot,
                chan_start: bin.start,
                chan_end: bin.end,
            },
        }
    }
}

pub(super) fn accumulate_averaged_sample(
    batch: &VisibilityBatch<'_>,
    partition: &PartitionEntry,
    bins: &[ChannelBin],
    corr_slots: &[usize],
    info: &SampleEmitContext<'_>,
    ctx: &mut ScatterContext<'_>,
) {
    let origin = *ctx.avg_origin_time_s.get_or_insert(info.time_mjd_s);
    let time_bucket = match ctx.plot.averaging.avgtime {
        Some(width) if width > 0.0 => {
            ((info.time_mjd_s - origin + AVG_TIME_BUCKET_EPSILON_SECONDS) / width).floor() as i64
        }
        _ => info.time_mjd_s.to_bits() as i64,
    };
    let validity = batch.validity();
    let freqs = batch.frequency.hz();
    let effective_corrs: &[usize] = if ctx.correlation_required {
        corr_slots
    } else {
        &corr_slots[..1]
    };

    for &corr_slot in effective_corrs {
        let corr_label = batch.correlations[corr_slot].label();
        let mut ids = SampleIds {
            catalogue: ctx.catalogue,
            partition,
            field_id: info.field_id,
            scan_num: info.scan_num,
            baseline: info.baseline,
            time_mjd_s: info.time_mjd_s,
            corr: ctx.correlation_required.then_some((corr_label, corr_slot)),
            channel: None,
        };
        let panels = panels_for_sample(ctx.plot.iteration.iteraxis, &ids, &mut ctx.time_slots);
        let baseline_keys: [([u32; 2], bool); 2] = if ctx.plot.averaging.avgbaseline {
            [([0, 0], false), ([u32::MAX, u32::MAX], false)]
        } else if ctx.plot.averaging.avgantenna {
            [
                ([info.baseline.antenna1.0, u32::MAX], false),
                ([info.baseline.antenna2.0, u32::MAX], true),
            ]
        } else {
            [
                ([info.baseline.antenna1.0, info.baseline.antenna2.0], false),
                ([u32::MAX, u32::MAX], false),
            ]
        };
        let iter_corrs: &[usize] = if ctx.correlation_required {
            std::slice::from_ref(&corr_slot)
        } else {
            corr_slots
        };

        for bin in bins {
            ids.channel = Some(bin.display_channel());
            let series_group = series_group_for(ctx.plot.color_by, &ids);
            for &(bl_key, conjugate) in &baseline_keys {
                if bl_key == [u32::MAX, u32::MAX] {
                    continue;
                }
                for panel_id in panels.iter().flatten() {
                    let key = AvgBucketKey {
                        panel_rank: panel_id.rank,
                        panel_key: panel_id.key.clone(),
                        group_key: series_group.key.clone(),
                        corr_slot,
                        bin_ordinal: bin.ordinal,
                        time_bucket,
                        scan_key: if ctx.plot.averaging.avgscan {
                            0
                        } else {
                            info.scan_num
                        },
                        field_key: if ctx.plot.averaging.avgfield {
                            0
                        } else {
                            info.field_id.0
                        },
                        spw_key: if ctx.plot.averaging.avgspw {
                            0
                        } else {
                            partition.window.0
                        },
                        ant_or_baseline: bl_key,
                    };
                    let bucket = ctx.avg_buckets.entry(key).or_insert_with(|| {
                        AvgAccumulator::new(
                            panel_id,
                            &series_group,
                            partition,
                            bin,
                            corr_slot,
                            info,
                            ctx.doppler_ref,
                        )
                    });
                    bucket.flag_row_any |= info.flag_row;
                    let mut sample_weight_sum = 0.0;
                    for ch in bin.channels() {
                        if let Some(f) = freqs.get(ch) {
                            bucket.freq_sum += *f;
                            bucket.freq_count += 1;
                        }
                        for &c in iter_corrs {
                            let flagged =
                                batch.group.flags.is_some_and(|f| f[[info.sample, ch, c]]);
                            let finite_v = batch
                                .group
                                .values
                                .is_none_or(|v| v[[info.sample, ch, c]].is_finite());
                            let finite_w = batch
                                .group
                                .weights
                                .is_none_or(|w| w[[info.sample, ch, c]].is_finite());
                            if ctx.include_flagged {
                                if (flagged && !(finite_v && finite_w)) || !finite_v || !finite_w {
                                    continue;
                                }
                            } else if validity.excluded(info.sample, ch, c) {
                                continue;
                            }
                            bucket.flags.push(flagged);
                            let weight = batch
                                .group
                                .weights
                                .map_or(1.0, |w| f64::from(w[[info.sample, ch, c]]));
                            sample_weight_sum += weight.max(0.0);
                            bucket.weights.push(weight);
                            if let Some(vals) = batch.group.values {
                                let p = Complex64::new(
                                    f64::from(vals[[info.sample, ch, c]].re),
                                    f64::from(vals[[info.sample, ch, c]].im),
                                );
                                let m = info.model_cells.and_then(|cells| {
                                    ch.checked_sub(info.model_chan_start).and_then(|rel_ch| {
                                        cells.get(rel_ch * info.model_ncorr + c).map(|z| {
                                            Complex64::new(f64::from(z.re), f64::from(z.im))
                                        })
                                    })
                                });
                                if let Some(combined) =
                                    combine_column_value(ctx.plot.data_column, p, m)
                                {
                                    bucket.values.push(if conjugate {
                                        combined.conj()
                                    } else {
                                        combined
                                    });
                                }
                            }
                        }
                    }
                    let tw = if sample_weight_sum > 0.0 {
                        sample_weight_sum
                    } else {
                        1.0
                    };
                    bucket.time_sum += info.time_mjd_s;
                    bucket.time_min_mjd_s = Some(
                        bucket
                            .time_min_mjd_s
                            .map_or(info.time_mjd_s, |prev| prev.min(info.time_mjd_s)),
                    );
                    bucket.time_max_mjd_s = Some(
                        bucket
                            .time_max_mjd_s
                            .map_or(info.time_mjd_s, |prev| prev.max(info.time_mjd_s)),
                    );
                    bucket.time_count += 1;
                    if let Some(iv) = info.interval {
                        bucket.interval_sum += iv;
                        bucket.interval_count += 1;
                    }
                    for (sum, val) in bucket.uvw_sum.iter_mut().zip(info.uvw_m.iter()) {
                        *sum += *val * tw;
                    }
                    bucket.uvw_weight += tw;
                }
            }
        }
    }
}

pub(super) fn flush_averaged_buckets(ctx: &mut ScatterContext<'_>) -> Result<(), String> {
    let avgtime_enabled = ctx.plot.averaging.avgtime.is_some_and(|w| w > 0.0);
    let buckets = std::mem::take(&mut ctx.avg_buckets);
    for (group_idx, (key, bucket)) in buckets.into_iter().enumerate() {
        if bucket.flags.is_empty() || bucket.time_count == 0 {
            continue;
        }
        let interval = (bucket.interval_count > 0)
            .then_some(bucket.interval_sum / bucket.interval_count as f64);
        let time_mjd_s = if avgtime_enabled {
            let min_time = bucket.time_min_mjd_s.unwrap_or(bucket.time_sum);
            let max_time = bucket.time_max_mjd_s.unwrap_or(min_time);
            if bucket.time_count == 1
                && let Some(iv) = interval
            {
                min_time - iv / 2.0
            } else {
                min_time + (max_time - min_time) / 2.0
            }
        } else {
            bucket.time_sum / bucket.time_count as f64
        };
        let uvw_m = [
            bucket.uvw_sum[0] / bucket.uvw_weight.max(1e-30),
            bucket.uvw_sum[1] / bucket.uvw_weight.max(1e-30),
            bucket.uvw_sum[2] / bucket.uvw_weight.max(1e-30),
        ];
        let mean_freq_hz =
            (bucket.freq_count > 0).then_some(bucket.freq_sum / bucket.freq_count as f64);
        let mean_weight = if bucket.weights.is_empty() {
            1.0
        } else {
            bucket.weights.iter().sum::<f64>() / bucket.weights.len() as f64
        };
        let eval_ctx = AxisEvalInput {
            values: &bucket.values,
            weights: &bucket.weights,
            weight_spectrum: &bucket.weights,
            flag_any: bucket.flags.iter().any(|&f| f),
            flag_row: bucket.flag_row_any,
            mean_weight,
            time_mjd_s,
            interval,
            uvw_m,
            display_channel: bucket.display_channel,
            mean_freq_hz,
            rest_freq_hz: bucket.rest_freq_hz,
            doppler_ref: bucket.doppler_ref,
            scalar_average: ctx.plot.averaging.scalar,
            scan_num: bucket.scan_num,
            field_id: bucket.field_id,
            spw_id: bucket.spw_id,
            corr_slot: key.corr_slot,
            ant1: bucket.baseline.antenna1.0,
            ant2: bucket.baseline.antenna2.0,
            obs_id: bucket.obs_id,
        };
        let Some(x_val) = eval_observation_axis(ctx.plot.x_axis, &eval_ctx)? else {
            continue;
        };
        let series_group = SeriesGroup {
            key: key.group_key,
            label: bucket.group_label,
        };
        let meta = MsScatterPlotMsMetadata {
            channel: bucket.display_channel,
            average_time: Some(time_mjd_s),
            averaging_group: Some(group_idx),
        };
        for (y_index, &y_axis) in ctx.plot.y_axes.iter().enumerate() {
            let Some(y_val) = eval_observation_axis(y_axis, &eval_ctx)? else {
                continue;
            };
            if !x_val.is_finite() || !y_val.is_finite() {
                continue;
            }
            let (series_key, series_label) = make_series_id(y_axis, ctx.multi_y, &series_group);
            if !ctx.panels.contains_key(&key.panel_key) {
                ctx.panel_order.push(key.panel_key.clone());
            }
            let panel = ctx
                .panels
                .entry(key.panel_key.clone())
                .or_insert_with(|| PanelAccum {
                    label: bucket.panel_label.clone(),
                    rank: key.panel_rank,
                    series: BTreeMap::new(),
                    rows: 0,
                    points: 0,
                });
            panel.rows += 1;
            panel.record_point(
                PointRecord {
                    y_index,
                    y_axis,
                    series_key: &series_key,
                    color_group: &series_group.key,
                    series_label: &series_label,
                    xy: (x_val, y_val),
                    provenance: bucket.first_row_ref.clone(),
                    meta,
                },
                ctx.point_budget,
            )?;
            ctx.contributing_points += 1;
        }
    }
    Ok(())
}
