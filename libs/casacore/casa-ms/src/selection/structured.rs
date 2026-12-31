// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

struct PreparedStructuredSelection {
    field_ids: HashSet<i32>,
    spw_ddids: HashSet<i32>,
    antenna_ids: HashSet<i32>,
    baselines: HashSet<(i32, i32)>,
    uv_lambda_by_ddid: BTreeMap<i32, f64>,
    needs_antennas: bool,
    column_request: StructuredSelectionColumnRequest,
}

impl PreparedStructuredSelection {
    fn prepare(
        sel: &CompiledMsSelection,
        ms: &MeasurementSet,
        exclude_autocorrelations: bool,
    ) -> MsResult<Option<Self>> {
        if sel.field_ids.as_ref().is_some_and(Vec::is_empty)
            || sel.state_ranges.as_ref().is_some_and(Vec::is_empty)
            || sel.data_desc_ranges.as_ref().is_some_and(Vec::is_empty)
        {
            return Ok(None);
        }
        let field_ids: HashSet<i32> = sel.field_ids.iter().flatten().copied().collect();
        let spw_ddids: HashSet<i32> = sel
            .spw_data_desc_ids
            .as_deref()
            .unwrap_or_default()
            .iter()
            .copied()
            .collect();
        if sel.spw_data_desc_ids.is_some() && spw_ddids.is_empty() {
            return Ok(None);
        }
        let antenna_ids: HashSet<i32> = sel.antenna_ids.iter().copied().collect();
        let baselines: HashSet<(i32, i32)> = sel.baselines.iter().copied().collect();
        let uv_lambda_by_ddid = if sel
            .uv_ranges
            .iter()
            .any(|range| matches!(range.unit, UvUnit::Lambda(_)))
        {
            parser::ddid_to_lambda_map(ms)?
                .into_iter()
                .collect::<BTreeMap<_, _>>()
        } else {
            BTreeMap::new()
        };
        let needs_antennas = exclude_autocorrelations
            || !antenna_ids.is_empty()
            || !baselines.is_empty()
            || !sel.baseline_groups.is_empty()
            || sel.casa_baseline.is_some();
        let column_request = StructuredSelectionColumnRequest {
            field: !field_ids.is_empty(),
            data_desc: !spw_ddids.is_empty()
                || sel.data_desc_ranges.is_some()
                || !uv_lambda_by_ddid.is_empty()
                || sel
                    .casa_uv
                    .as_ref()
                    .is_some_and(|uv| uv.needs_data_desc_id()),
            antenna1: needs_antennas,
            antenna2: needs_antennas,
            time: sel.time_range.is_some() || sel.casa_time.is_some(),
            scan: sel.casa_scan_ranges.is_some(),
            state: sel.state_ranges.is_some(),
            observation: sel.casa_observation_ranges.is_some(),
            array: sel.casa_array_ranges.is_some(),
            feed: sel.casa_feed.is_some(),
            uvw: !sel.uv_ranges.is_empty() || sel.casa_uv.is_some(),
        };
        Ok(Some(Self {
            field_ids,
            spw_ddids,
            antenna_ids,
            baselines,
            uv_lambda_by_ddid,
            needs_antennas,
            column_request,
        }))
    }
}

pub(super) fn apply_structured_selection(
    sel: &CompiledMsSelection,
    ms: &MeasurementSet,
    rows_per_block: Option<usize>,
    exclude_autocorrelations: bool,
    first_only: bool,
    work: SelectionWork<'_>,
) -> MsResult<Vec<usize>> {
    let setup_started_at = Instant::now();
    if rows_per_block == Some(0) {
        return Err(MsError::InvalidInput(
            "rows_per_block must be positive".to_string(),
        ));
    }
    let Some(prepared) = PreparedStructuredSelection::prepare(sel, ms, exclude_autocorrelations)?
    else {
        return Ok(Vec::new());
    };
    let table = ms.main_table();
    let rows_per_block = rows_per_block.unwrap_or_else(|| table.row_count().max(1));
    let mut load_columns_ns = 0u64;
    let mut filter_rows_ns = 0u64;
    let mut rows = Vec::new();
    for start_row in (0..table.row_count()).step_by(rows_per_block) {
        work.check()?;
        let end_row = start_row
            .saturating_add(rows_per_block)
            .min(table.row_count());
        let block_rows = (start_row..end_row).collect::<Vec<_>>();
        let load_columns_started_at = Instant::now();
        let columns =
            load_structured_selection_columns(table, prepared.column_request, &block_rows)?;
        load_columns_ns =
            load_columns_ns.saturating_add(load_columns_started_at.elapsed().as_nanos() as u64);
        let filter_rows_started_at = Instant::now();
        for (slot, row) in block_rows.into_iter().enumerate() {
            if exclude_autocorrelations
                && columns.antenna1.as_ref().expect("requested antennas")[slot]
                    == columns.antenna2.as_ref().expect("requested antennas")[slot]
            {
                continue;
            }
            if structured_row_matches(
                slot,
                sel,
                &columns,
                &prepared.field_ids,
                &prepared.spw_ddids,
                &prepared.antenna_ids,
                &prepared.baselines,
                &prepared.uv_lambda_by_ddid,
            ) {
                rows.push(row);
                if first_only {
                    break;
                }
            }
        }
        filter_rows_ns =
            filter_rows_ns.saturating_add(filter_rows_started_at.elapsed().as_nanos() as u64);
        if first_only {
            work.finished(MsSelectionReadBlock::TimeDefault(end_row - start_row));
            if !rows.is_empty() {
                break;
            }
        }
    }

    work.check()?;
    log_selection_profile(
        "structured_selection",
        setup_started_at.elapsed().as_nanos() as u64,
        Some(format!(
            "rows={} row_count={} load_columns={:.3}s filter_rows={:.3}s requested=field:{} data_desc:{} antenna:{} time:{} scan:{} state:{} observation:{} array:{} feed:{} uvrange:{}",
            rows.len(),
            table.row_count(),
            load_columns_ns as f64 / 1_000_000_000.0,
            filter_rows_ns as f64 / 1_000_000_000.0,
            !prepared.field_ids.is_empty(),
            prepared.column_request.data_desc,
            prepared.needs_antennas,
            prepared.column_request.time,
            prepared.column_request.scan,
            sel.state_ranges.is_some(),
            prepared.column_request.observation,
            prepared.column_request.array,
            prepared.column_request.feed,
            prepared.column_request.uvw,
        )),
    );

    Ok(rows)
}

const CACHE_BLOCK_ROWS: usize = 4_096;
const CACHE_LOAD_CHUNK_ROWS: usize = 262_144;
const CACHE_PARALLEL_THRESHOLD_ROWS: usize = 65_536;

/// Lazily populated MAIN-table scalar/UVW column cache shared across repeated
/// structured selections (such as `flagdata(mode='list')`).
#[derive(Debug, Default)]
pub struct MsRowSelectionCache {
    row_count: usize,
    field: Option<Vec<i32>>,
    data_desc: Option<Vec<i32>>,
    antenna1: Option<Vec<i32>>,
    antenna2: Option<Vec<i32>>,
    time: Option<Vec<f64>>,
    time_block_bounds: Option<Vec<(f64, f64)>>,
    scan: Option<Vec<i32>>,
    state: Option<Vec<i32>>,
    observation: Option<Vec<i32>>,
    array: Option<Vec<i32>>,
    feed: Option<(Vec<i32>, Vec<i32>)>,
    uvw: Option<Vec<[f64; 3]>>,
}

impl MsRowSelectionCache {
    /// Create an empty lazy cache for a table with `row_count` rows.
    #[must_use]
    pub fn new(row_count: usize) -> Self {
        Self {
            row_count,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn cached_column_count(&self) -> usize {
        usize::from(self.field.is_some())
            + usize::from(self.data_desc.is_some())
            + usize::from(self.antenna1.is_some())
            + usize::from(self.antenna2.is_some())
            + usize::from(self.time.is_some())
            + usize::from(self.scan.is_some())
            + usize::from(self.state.is_some())
            + usize::from(self.observation.is_some())
            + usize::from(self.array.is_some())
            + usize::from(self.feed.is_some())
            + usize::from(self.uvw.is_some())
    }

    fn ensure_columns(
        &mut self,
        table: &Table,
        request: StructuredSelectionColumnRequest,
    ) -> MsResult<()> {
        let missing = StructuredSelectionColumnRequest {
            field: request.field && self.field.is_none(),
            data_desc: request.data_desc && self.data_desc.is_none(),
            antenna1: request.antenna1 && self.antenna1.is_none(),
            antenna2: request.antenna2 && self.antenna2.is_none(),
            time: request.time && self.time.is_none(),
            scan: request.scan && self.scan.is_none(),
            state: request.state && self.state.is_none(),
            observation: request.observation && self.observation.is_none(),
            array: request.array && self.array.is_none(),
            feed: request.feed && self.feed.is_none(),
            uvw: request.uvw && self.uvw.is_none(),
        };
        if !(missing.field
            || missing.data_desc
            || missing.antenna1
            || missing.antenna2
            || missing.time
            || missing.scan
            || missing.state
            || missing.observation
            || missing.array
            || missing.feed
            || missing.uvw)
        {
            return Ok(());
        }
        let n = self.row_count;
        if missing.field {
            self.field = Some(load_all_rows(table, n, load_field_ids)?);
        }
        if missing.data_desc {
            self.data_desc = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "DATA_DESC_ID", r)
            })?);
        }
        if missing.antenna1 {
            self.antenna1 = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "ANTENNA1", r)
            })?);
        }
        if missing.antenna2 {
            self.antenna2 = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "ANTENNA2", r)
            })?);
        }
        if missing.time {
            let times = load_all_rows(table, n, load_f64_column_time)?;
            let mut bounds = Vec::with_capacity(n.div_ceil(CACHE_BLOCK_ROWS));
            for block in times.chunks(CACHE_BLOCK_ROWS) {
                let mut lo = f64::INFINITY;
                let mut hi = f64::NEG_INFINITY;
                for &t in block {
                    if t.is_nan() {
                        lo = f64::NEG_INFINITY;
                        hi = f64::INFINITY;
                        break;
                    }
                    lo = lo.min(t);
                    hi = hi.max(t);
                }
                bounds.push((lo, hi));
            }
            self.time = Some(times);
            self.time_block_bounds = Some(bounds);
        }
        if missing.scan {
            self.scan = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "SCAN_NUMBER", r)
            })?);
        }
        if missing.state {
            self.state = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "STATE_ID", r)
            })?);
        }
        if missing.observation {
            self.observation = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "OBSERVATION_ID", r)
            })?);
        }
        if missing.array {
            self.array = Some(load_all_rows(table, n, |t, r| {
                load_i32_column(t, "ARRAY_ID", r)
            })?);
        }
        if missing.feed {
            let f1 = load_all_rows(table, n, |t, r| load_i32_column(t, "FEED1", r))?;
            let f2 = load_all_rows(table, n, |t, r| load_i32_column(t, "FEED2", r))?;
            self.feed = Some((f1, f2));
        }
        if missing.uvw {
            self.uvw = Some(load_all_rows(table, n, load_uvw_column)?);
        }
        Ok(())
    }
}

fn load_f64_column_time(table: &Table, rows: &[usize]) -> MsResult<Vec<f64>> {
    load_f64_column(table, "TIME", rows)
}

fn load_all_rows<T>(
    table: &Table,
    row_count: usize,
    load: impl Fn(&Table, &[usize]) -> MsResult<Vec<T>>,
) -> MsResult<Vec<T>> {
    let mut out = Vec::with_capacity(row_count);
    let mut block_rows = Vec::with_capacity(row_count.min(CACHE_LOAD_CHUNK_ROWS));
    for start in (0..row_count).step_by(CACHE_LOAD_CHUNK_ROWS) {
        let end = start.saturating_add(CACHE_LOAD_CHUNK_ROWS).min(row_count);
        block_rows.clear();
        block_rows.extend(start..end);
        out.extend(load(table, &block_rows)?);
    }
    Ok(out)
}

struct SelectionColumnViews<'a> {
    field: Option<&'a [i32]>,
    data_desc: Option<&'a [i32]>,
    antenna1: Option<&'a [i32]>,
    antenna2: Option<&'a [i32]>,
    time: Option<&'a [f64]>,
    scan: Option<&'a [i32]>,
    state: Option<&'a [i32]>,
    observation: Option<&'a [i32]>,
    array: Option<&'a [i32]>,
    feed: Option<(&'a [i32], &'a [i32])>,
    uvw: Option<&'a [[f64; 3]]>,
}

pub(super) fn apply_structured_selection_cached(
    sel: &CompiledMsSelection,
    ms: &MeasurementSet,
    cache: &mut MsRowSelectionCache,
) -> MsResult<Vec<usize>> {
    let Some(prepared) = PreparedStructuredSelection::prepare(sel, ms, false)? else {
        return Ok(Vec::new());
    };
    let column_request = prepared.column_request;
    let table = ms.main_table();
    if cache.row_count != table.row_count() {
        *cache = MsRowSelectionCache::new(table.row_count());
    }
    cache.ensure_columns(table, column_request)?;
    let views = SelectionColumnViews {
        field: column_request
            .field
            .then_some(cache.field.as_deref())
            .flatten(),
        data_desc: column_request
            .data_desc
            .then_some(cache.data_desc.as_deref())
            .flatten(),
        antenna1: column_request
            .antenna1
            .then_some(cache.antenna1.as_deref())
            .flatten(),
        antenna2: column_request
            .antenna2
            .then_some(cache.antenna2.as_deref())
            .flatten(),
        time: column_request
            .time
            .then_some(cache.time.as_deref())
            .flatten(),
        scan: column_request
            .scan
            .then_some(cache.scan.as_deref())
            .flatten(),
        state: column_request
            .state
            .then_some(cache.state.as_deref())
            .flatten(),
        observation: column_request
            .observation
            .then_some(cache.observation.as_deref())
            .flatten(),
        array: column_request
            .array
            .then_some(cache.array.as_deref())
            .flatten(),
        feed: column_request
            .feed
            .then(|| {
                cache
                    .feed
                    .as_ref()
                    .map(|(a, b)| (a.as_slice(), b.as_slice()))
            })
            .flatten(),
        uvw: column_request.uvw.then_some(cache.uvw.as_deref()).flatten(),
    };
    let time_bounds = match (
        sel.time_range,
        sel.casa_time.as_ref().and_then(TimeSelection::time_bounds),
    ) {
        (Some((a_lo, a_hi)), Some((b_lo, b_hi))) => Some((a_lo.max(b_lo), a_hi.min(b_hi))),
        (Some(bounds), None) | (None, Some(bounds)) => Some(bounds),
        (None, None) => None,
    };
    let block_bounds = time_bounds
        .filter(|_| column_request.time)
        .and(cache.time_block_bounds.as_deref());
    let row_count = cache.row_count;
    let num_blocks = row_count.div_ceil(CACHE_BLOCK_ROWS);
    let scan_block = |block_idx: usize| -> Vec<usize> {
        if let (Some((t_lo, t_hi)), Some(bounds)) = (time_bounds, block_bounds) {
            let (b_lo, b_hi) = bounds[block_idx];
            if b_hi < t_lo || b_lo > t_hi {
                return Vec::new();
            }
        }
        let start = block_idx * CACHE_BLOCK_ROWS;
        let end = (start + CACHE_BLOCK_ROWS).min(row_count);
        let mut matched = Vec::new();
        for row in start..end {
            if views_row_matches(
                row,
                sel,
                &views,
                &prepared.field_ids,
                &prepared.spw_ddids,
                &prepared.antenna_ids,
                &prepared.baselines,
                &prepared.uv_lambda_by_ddid,
            ) {
                matched.push(row);
            }
        }
        matched
    };
    if row_count >= CACHE_PARALLEL_THRESHOLD_ROWS {
        use rayon::prelude::*;
        let chunks: Vec<Vec<usize>> = (0..num_blocks).into_par_iter().map(scan_block).collect();
        let total: usize = chunks.iter().map(Vec::len).sum();
        let mut rows = Vec::with_capacity(total);
        for chunk in chunks {
            rows.extend(chunk);
        }
        Ok(rows)
    } else {
        let mut rows = Vec::new();
        for block_idx in 0..num_blocks {
            rows.extend(scan_block(block_idx));
        }
        Ok(rows)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn structured_row_matches(
    slot: usize,
    sel: &CompiledMsSelection,
    columns: &StructuredSelectionColumns,
    field_ids: &HashSet<i32>,
    spw_ddids: &HashSet<i32>,
    antenna_ids: &HashSet<i32>,
    baselines: &HashSet<(i32, i32)>,
    uv_lambda_by_ddid: &BTreeMap<i32, f64>,
) -> bool {
    let views = SelectionColumnViews {
        field: columns.field.as_deref(),
        data_desc: columns.data_desc.as_deref(),
        antenna1: columns.antenna1.as_deref(),
        antenna2: columns.antenna2.as_deref(),
        time: columns.time.as_deref(),
        scan: columns.scan.as_deref(),
        state: columns.state.as_deref(),
        observation: columns.observation.as_deref(),
        array: columns.array.as_deref(),
        feed: columns
            .feed
            .as_ref()
            .map(|(a, b)| (a.as_slice(), b.as_slice())),
        uvw: columns.uvw.as_deref(),
    };
    views_row_matches(
        slot,
        sel,
        &views,
        field_ids,
        spw_ddids,
        antenna_ids,
        baselines,
        uv_lambda_by_ddid,
    )
}

#[allow(clippy::too_many_arguments)]
fn views_row_matches(
    slot: usize,
    sel: &CompiledMsSelection,
    columns: &SelectionColumnViews<'_>,
    field_ids: &HashSet<i32>,
    spw_ddids: &HashSet<i32>,
    antenna_ids: &HashSet<i32>,
    baselines: &HashSet<(i32, i32)>,
    uv_lambda_by_ddid: &BTreeMap<i32, f64>,
) -> bool {
    if columns
        .field
        .as_ref()
        .is_some_and(|column| !field_ids.contains(&column[slot]))
    {
        return false;
    }
    if let Some(column) = columns.data_desc.as_ref() {
        let data_desc_id = column[slot];
        if (!spw_ddids.is_empty() && !spw_ddids.contains(&data_desc_id))
            || !row_id_matches(data_desc_id, &sel.data_desc_ranges)
        {
            return false;
        }
    }
    if let (Some(antenna1), Some(antenna2)) = (columns.antenna1.as_ref(), columns.antenna2.as_ref())
    {
        let pair = (antenna1[slot], antenna2[slot]);
        if (!antenna_ids.is_empty()
            && !antenna_ids.contains(&pair.0)
            && !antenna_ids.contains(&pair.1))
            || ((!baselines.is_empty() || !sel.baseline_groups.is_empty())
                && !baselines.contains(&pair)
                && !baselines.contains(&(pair.1, pair.0))
                && !sel.baseline_groups.iter().any(|(left, right)| {
                    let matches =
                        |a, b| left.binary_search(&a).is_ok() && right.binary_search(&b).is_ok();
                    matches(pair.0, pair.1) || matches(pair.1, pair.0)
                }))
            || sel.casa_baseline.as_ref().is_some_and(|selection| {
                // Existing and out-of-table IDs have distinct predicate
                // slots. Offset signed IDs into out-of-table slots without
                // changing equality between negative values.
                !selection.holds(pair.0 as usize, pair.1 as usize)
            })
        {
            return false;
        }
    }
    if let (Some((start, end)), Some(column)) = (sel.time_range, columns.time.as_ref())
        && !(start..=end).contains(&column[slot])
    {
        return false;
    }
    if let (Some(time), Some(column)) = (&sel.casa_time, columns.time.as_ref())
        && !time.holds(column[slot])
    {
        return false;
    }
    if let Some(uvw) = columns.uvw.as_ref() {
        let data_desc_id = columns
            .data_desc
            .as_ref()
            .and_then(|values| values.get(slot))
            .copied();
        if (!sel.uv_ranges.is_empty()
            && !sel
                .uv_ranges
                .iter()
                .any(|range| uv_range_matches(*range, uvw[slot], data_desc_id, uv_lambda_by_ddid)))
            || sel
                .casa_uv
                .as_ref()
                .is_some_and(|uv| !uv.holds(uvw[slot], data_desc_id))
        {
            return false;
        }
    }
    if let (Some(selection), Some((first, second))) = (&sel.casa_feed, &columns.feed)
        && !selection.holds(first[slot], second[slot])
    {
        return false;
    }
    columns
        .scan
        .as_ref()
        .is_none_or(|column| row_id_matches(column[slot], &sel.casa_scan_ranges))
        && columns
            .state
            .as_ref()
            .is_none_or(|column| row_id_matches(column[slot], &sel.state_ranges))
        && columns
            .observation
            .as_ref()
            .is_none_or(|column| row_id_matches(column[slot], &sel.casa_observation_ranges))
        && columns
            .array
            .as_ref()
            .is_none_or(|column| row_id_matches(column[slot], &sel.casa_array_ranges))
}

fn row_id_matches(id: i32, ranges: &Option<Vec<(i32, i32)>>) -> bool {
    ranges
        .as_ref()
        .is_none_or(|ranges| syntax::ranges_contain(ranges, id))
}

pub(super) fn uv_range_matches(
    range: UvSelectionRange,
    uvw_m: [f64; 3],
    data_desc_id: Option<i32>,
    uv_lambda_by_ddid: &BTreeMap<i32, f64>,
) -> bool {
    let unit_to_meters = match range.unit {
        UvUnit::Meters(scale) => scale,
        UvUnit::Lambda(scale) => {
            let Some(lambda_m) = data_desc_id
                .and_then(|id| uv_lambda_by_ddid.get(&id))
                .copied()
            else {
                return false;
            };
            lambda_m * scale
        }
    };
    let distance_squared_m2 = uvw_m[0] * uvw_m[0] + uvw_m[1] * uvw_m[1];
    if !(unit_to_meters.is_finite() && unit_to_meters > 0.0 && distance_squared_m2.is_finite()) {
        return false;
    }
    let compare = |bound: UvBound| {
        let bound_squared_m2 = (bound.value * unit_to_meters).powi(2);
        match bound.op {
            UvBoundOp::Greater => distance_squared_m2 > bound_squared_m2,
            UvBoundOp::GreaterEqual => distance_squared_m2 >= bound_squared_m2,
            UvBoundOp::Less => distance_squared_m2 < bound_squared_m2,
            UvBoundOp::LessEqual => distance_squared_m2 <= bound_squared_m2,
        }
    };
    range.lower.is_none_or(compare) && range.upper.is_none_or(compare)
}

/// The `tracing` target of the selection profile (`debug`).
pub(super) const SELECTION_PROFILE: &str = "casa_ms::selection_profile";

/// Whether the logging configuration takes the selection profile.
pub(super) fn selection_profile_enabled() -> bool {
    tracing::enabled!(target: SELECTION_PROFILE, tracing::Level::DEBUG)
}

pub(super) fn log_selection_profile(phase: &str, total_ns: u64, detail: Option<String>) {
    if !selection_profile_enabled() {
        return;
    }
    let mut line = format!(
        "[casa-ms selection] phase={phase} dt={:.3}s",
        total_ns as f64 / 1_000_000_000.0
    );
    if let Some(detail) = detail
        && !detail.is_empty()
    {
        line.push(' ');
        line.push_str(&detail);
    }
    tracing::debug!(target: SELECTION_PROFILE, "{line}");
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct StructuredSelectionColumnRequest {
    pub(super) field: bool,
    pub(super) data_desc: bool,
    pub(super) antenna1: bool,
    pub(super) antenna2: bool,
    pub(super) time: bool,
    pub(super) scan: bool,
    pub(super) state: bool,
    pub(super) observation: bool,
    pub(super) array: bool,
    pub(super) feed: bool,
    pub(super) uvw: bool,
}

#[derive(Debug, Default)]
pub(super) struct StructuredSelectionColumns {
    pub(super) field: Option<Vec<i32>>,
    pub(super) data_desc: Option<Vec<i32>>,
    pub(super) antenna1: Option<Vec<i32>>,
    pub(super) antenna2: Option<Vec<i32>>,
    pub(super) time: Option<Vec<f64>>,
    pub(super) scan: Option<Vec<i32>>,
    pub(super) state: Option<Vec<i32>>,
    pub(super) observation: Option<Vec<i32>>,
    pub(super) array: Option<Vec<i32>>,
    pub(super) feed: Option<(Vec<i32>, Vec<i32>)>,
    pub(super) uvw: Option<Vec<[f64; 3]>>,
}

pub(super) fn load_structured_selection_columns(
    table: &Table,
    request: StructuredSelectionColumnRequest,
    rows: &[usize],
) -> MsResult<StructuredSelectionColumns> {
    let mut columns = StructuredSelectionColumns::default();

    if rows.is_empty() {
        if request.field {
            columns.field = Some(Vec::new());
        }
        if request.data_desc {
            columns.data_desc = Some(Vec::new());
        }
        if request.antenna1 {
            columns.antenna1 = Some(Vec::new());
        }
        if request.antenna2 {
            columns.antenna2 = Some(Vec::new());
        }
        if request.time {
            columns.time = Some(Vec::new());
        }
        if request.scan {
            columns.scan = Some(Vec::new());
        }
        if request.state {
            columns.state = Some(Vec::new());
        }
        if request.observation {
            columns.observation = Some(Vec::new());
        }
        if request.array {
            columns.array = Some(Vec::new());
        }
        if request.feed {
            columns.feed = Some((Vec::new(), Vec::new()));
        }
        if request.uvw {
            columns.uvw = Some(Vec::new());
        }
        return Ok(columns);
    }

    if request.field {
        columns.field = Some(load_field_ids(table, rows)?);
    }
    if request.data_desc {
        columns.data_desc = Some(load_i32_column(table, "DATA_DESC_ID", rows)?);
    }
    if request.antenna1 {
        columns.antenna1 = Some(load_i32_column(table, "ANTENNA1", rows)?);
    }
    if request.antenna2 {
        columns.antenna2 = Some(load_i32_column(table, "ANTENNA2", rows)?);
    }
    if request.time {
        columns.time = Some(load_f64_column(table, "TIME", rows)?);
    }
    if request.scan {
        columns.scan = Some(load_i32_column(table, "SCAN_NUMBER", rows)?);
    }
    if request.state {
        columns.state = Some(load_i32_column(table, "STATE_ID", rows)?);
    }
    if request.observation {
        columns.observation = Some(load_i32_column(table, "OBSERVATION_ID", rows)?);
    }
    if request.array {
        columns.array = Some(load_i32_column(table, "ARRAY_ID", rows)?);
    }
    if request.feed {
        columns.feed = Some((
            load_i32_column(table, "FEED1", rows)?,
            load_i32_column(table, "FEED2", rows)?,
        ));
    }
    if request.uvw {
        columns.uvw = Some(load_uvw_column(table, rows)?);
    }

    Ok(columns)
}

pub(super) fn int_list(ids: &[i32]) -> String {
    ids.iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) fn append_csv(target: &mut Option<String>, value: &str) {
    if value.is_empty() {
        return;
    }
    match target {
        Some(existing) if !existing.is_empty() => {
            existing.push(',');
            existing.push_str(value);
        }
        _ => *target = Some(value.to_string()),
    }
}

/// Resolve spectral window IDs to DATA_DESC_IDs using the DATA_DESCRIPTION subtable.
pub(super) fn resolve_spw_to_ddid(
    ms: &MeasurementSet,
    clauses: &[syntax::SpwRange],
    channels: &mut BTreeMap<i32, ChannelSelection>,
) -> MsResult<Vec<i32>> {
    let dd = ms.data_description()?;
    let intervals = syntax::window_intervals(clauses);
    let retain_channels = clauses.iter().any(|clause| clause.channels.is_some());
    let mut matched = std::collections::BTreeSet::new();
    let mut ddids = Vec::new();
    for row in 0..dd.row_count() {
        let id = dd.spectral_window_id(row)?;
        if syntax::ranges_contain(&intervals, id) {
            ddids.push(row as i32);
            if retain_channels {
                matched.insert(id);
            }
        }
    }
    if retain_channels {
        // Keep clause order and whole-window dominance. Multiple DD rows
        // for the same SPW must not duplicate its channel segments.
        let mut selectors = Vec::new();
        for clause in clauses {
            selectors.extend(matched.range(clause.windows.clone()).map(|&spw_id| {
                syntax::SpwSelector {
                    spw_id,
                    channels: clause.channels.clone(),
                }
            }));
        }
        *channels = syntax::SpwSelector::channel_restrictions(selectors);
    }
    Ok(ddids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;

    #[test]
    fn apply_structured_selection_rejects_zero_rows_per_block() {
        let ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let err = apply_structured_selection(
            &CompiledMsSelection::default(),
            &ms,
            Some(0),
            false,
            false,
            SelectionWork::default(),
        )
        .expect_err("rows_per_block == Some(0) must return InvalidInput instead of panicking");
        assert!(matches!(err, MsError::InvalidInput(_)), "{err:?}");
    }
}
