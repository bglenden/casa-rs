// SPDX-License-Identifier: LGPL-3.0-or-later
//! Nonspanning UV coverage averages over the packed observation projection.

use casa_ms::observation_io::{
    PlainSummaryError, UvCoverageSample, UvCoverageSource, summarize_uv_coverage,
};

use super::*;
use crate::msexplore::average_keys::time_average_bucket;

/// Whether the plot only needs base coordinates and whole-window, nonspanning
/// averages. The reader separately checks the requested bin covers the used
/// windows. Other plotting modes use their established route.
pub fn uses_observation_uv_coverage(spec: &MsExploreSpec) -> bool {
    let [plot] = spec.plots.as_slice() else {
        return false;
    };
    let averaging = &plot.averaging;
    plot.preset == Some(MsPlotPreset::UvCoverage)
        && plot.x_axis == MsAxis::U
        && plot.y_axes == [MsAxis::V]
        && plot.data_column == MsDataColumn::Data
        && plot.color_by == MsColorAxis::Field
        && plot.flag_edit.is_none()
        && plot.transforms == MsTransformSpec::default()
        && plot.iteration.iteraxis.is_none()
        && spec.header_items.is_empty()
        && spec.page_title.is_none()
        && spec.selection.data_description.is_none()
        && spec.selection.state.is_none()
        && !spec.selection.to_summary_options().has_selection()
        && !averaging.avgscan
        && !averaging.avgfield
        && !averaging.avgbaseline
        && !averaging.avgantenna
        && !averaging.avgspw
        && !averaging.scalar
        && averaging.avgchannel.is_some_and(|width| width > 1)
        && averaging
            .avgtime
            .is_some_and(|seconds| seconds.is_finite() && seconds > 0.0)
}

/// Prepare a whole-window UV text plot and its unselected observation summary.
/// `Ok(None)` identifies a narrower native channel bin for the general plot
/// reader. A manifest has no physical-row provenance or flag-edit action.
/// # Errors
/// When the observation cannot supply usable geometry, the read is refused,
/// or its requested output cannot be prepared.
pub fn build_observation_uv_coverage<'a>(
    spec: &MsExploreSpec,
    source: UvCoverageSource<'a>,
) -> Result<Option<(Cow<'a, ListObsSummary>, MsPlotPayload)>, PlainSummaryError> {
    let plot = &spec.plots[0];
    let mut samples = Vec::new();
    let retained_per_sample = 3 * size_of::<UvCoverageSample>()
        + casa_core::memory::btree_node_bytes::<i64, UvMean>(1)
        + 2 * size_of::<(Scope, i64, (f64, f64))>();
    let summary = summarize_uv_coverage(
        source,
        plot.averaging.avgchannel.expect("admitted channel bin"),
        retained_per_sample,
        &mut |sample| samples.push(sample),
    )?;
    let Some(summary) = summary else {
        return Ok(None);
    };
    let series = reduce(
        samples,
        &summary,
        plot.averaging.avgtime.expect("admitted duration"),
    );
    if series.is_empty() {
        return Err(plot_error(
            "UV Coverage produced no unflagged visibility points for the current selection".into(),
        ));
    }
    let mut limit = PointBudget::limited(spec.max_plot_points, true);
    let count = series.iter().map(|series| series.points.len()).sum();
    limit
        .record_points(count, "UV Coverage")
        .map_err(plot_error)?;
    let style = &plot.style;
    let payload = MsPlotPayload::Scatter(MsScatterPlotPayload {
        title: style.title.clone().unwrap_or_else(|| "UV Coverage".into()),
        x_axis: MsAxis::U,
        y_axis: MsAxis::V,
        secondary_y_axis: None,
        x_label: style
            .xlabel
            .clone()
            .unwrap_or_else(|| axis_label(MsAxis::U)),
        y_label: style
            .ylabel
            .clone()
            .unwrap_or_else(|| axis_label(MsAxis::V)),
        secondary_y_label: None,
        fixed_x_bounds: None,
        fixed_y_bounds: None,
        secondary_fixed_y_bounds: None,
        showlegend: style.showlegend,
        legend_position: style.legendposition,
        showmajorgrid: style.showmajorgrid,
        showminorgrid: style.showminorgrid,
        symbol_size_px: style.symbol_size,
        series,
        header_lines: Vec::new(),
        summary: format!("UV Coverage. Points={count}"),
    });
    let payload = compact_payload_to_budget(payload, &limit).map_err(plot_error)?;
    Ok(Some((summary, payload)))
}

fn plot_error(reason: String) -> PlainSummaryError {
    PlainSummaryError::Observation(casa_ms::observation_io::ObservationError::Storage(
        reason.into(),
    ))
}

#[derive(Clone, Copy, PartialOrd, Ord, PartialEq, Eq)]
struct Scope {
    field: i32,
    scan: i32,
    window: u32,
    baseline: [i32; 2],
    observation: i32,
}

impl From<UvCoverageSample> for Scope {
    fn from(sample: UvCoverageSample) -> Self {
        Self {
            field: sample.field,
            scan: sample.scan,
            window: sample.window,
            baseline: sample.baseline,
            observation: sample.observation,
        }
    }
}

#[derive(Default)]
struct UvMean {
    uv: [f64; 2],
    count: usize,
}

fn reduce(
    mut samples: Vec<UvCoverageSample>,
    summary: &ListObsSummary,
    interval: f64,
) -> Vec<MsScatterSeries> {
    samples.sort_by_key(|&sample| Scope::from(sample));
    let mut points = Vec::new();
    for group in samples.chunk_by(|a, b| Scope::from(*a) == Scope::from(*b)) {
        let scope = Scope::from(group[0]);
        let origin = group
            .iter()
            .map(|sample| sample.time_s)
            .fold(f64::INFINITY, f64::min);
        let mut bins = BTreeMap::<i64, UvMean>::new();
        for sample in group {
            let Some([u, v]) = sample.uv_m else {
                continue;
            };
            let bin = bins
                .entry(time_average_bucket(sample.time_s, origin, interval))
                .or_default();
            bin.uv[0] += u;
            bin.uv[1] += v;
            bin.count += 1;
        }
        points.extend(bins.into_iter().map(|(bucket, mean)| {
            let n = mean.count as f64;
            (scope, bucket, (mean.uv[0] / n, mean.uv[1] / n))
        }));
    }
    points.sort_unstable_by_key(|&(scope, bucket, _)| (scope.field, bucket, scope));
    let mut series = BTreeMap::new();
    for group in points.chunk_by(|a, b| a.0.field == b.0.field) {
        let field = group[0].0.field;
        let key = format!("field-{field}");
        let label = summary
            .fields
            .iter()
            .find(|row| row.field_id as i32 == field)
            .map_or_else(|| format!("FIELD {field}"), |row| row.name.clone());
        let (series_key, label, color_group) =
            scatter_series_identity(MsAxis::V, false, &key, &label);
        let mut points: Vec<_> = group.iter().map(|&(_, _, uv)| uv).collect();
        // Match the direct averaged plot's U ordering before sampling, with
        // equal U values in their existing logical order.
        points.sort_by(|left, right| left.0.total_cmp(&right.0));
        series.insert(
            series_key,
            MsScatterSeries {
                label,
                color_group,
                y_axis: MsAxis::V,
                y_index: 0,
                points,
                provenance: Vec::new(),
                plotms_metadata: Vec::new(),
                plotms_reporting_frequencies_hz: Vec::new(),
                plotms_averaged_ids: None,
            },
        );
    }
    series.into_values().collect()
}
