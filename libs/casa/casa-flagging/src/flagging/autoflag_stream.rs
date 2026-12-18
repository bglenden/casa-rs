// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded baseline-batch streaming helpers for automatic and manual flagging.

use std::collections::{HashMap, HashSet};

use super::clip_time::ClipTimedRow;
use super::tfcrop::AutoflagChunk;
use super::{ArrayValue, ChangeSet, FLAG_COLUMN, MeasurementSet, Sample, sample_row_runs};

/// Bound resident sample buffers for automatic flagging to ~2k rows per batch
/// (~500k 80-byte `Sample`s ≈ 40 MB even on 256-channel/pol MSes).
pub(super) const AUTOFLAG_BATCH_ROWS: usize = 2048;

/// Target ~1M samples per batch (~80 MB resident `Sample`s), clamped to
/// `[256, 16_384]` rows so narrow-SPW VLA scans fit in a single batch.
pub(super) fn autoflag_batch_rows(ms: &MeasurementSet, sample_row: Option<usize>) -> usize {
    let Some(row) = sample_row else {
        return AUTOFLAG_BATCH_ROWS;
    };
    let Ok(accessor) = ms.main_table().column_accessor(FLAG_COLUMN) else {
        return AUTOFLAG_BATCH_ROWS;
    };
    let Ok(mut cells) = accessor.array_cells_owned_uncached(&[row]) else {
        return AUTOFLAG_BATCH_ROWS;
    };
    let count = match cells.pop().flatten() {
        Some(ArrayValue::Bool(flags)) => flags.len(),
        _ => return AUTOFLAG_BATCH_ROWS,
    };
    (1_000_000usize / count.max(1)).clamp(256, 16_384)
}

/// Bound resident flag cell buffers for manual channel/correlation/row edits.
pub(super) const WRITE_FLAG_BATCH_ROWS: usize = 4096;

/// Deduplicate selected row indices while preserving first-seen order.
pub(super) fn unique_selected_rows(selected_rows: &[usize]) -> Vec<usize> {
    let mut seen = HashSet::with_capacity(selected_rows.len());
    selected_rows
        .iter()
        .copied()
        .filter(|&row| seen.insert(row))
        .collect()
}

/// Group sorted `timed` rows into contiguous slices of whole baselines, each
/// targeting at most `max_rows` rows (never splitting a single baseline group).
pub(super) fn pack_baseline_batches(
    timed: &[ClipTimedRow],
    max_rows: usize,
) -> Vec<&[ClipTimedRow]> {
    let limit = max_rows.max(1);
    let mut batches = Vec::new();
    let mut batch_start = 0;
    let mut batch_len = 0;
    for baseline in timed.chunk_by(|left, right| left.baseline_key() == right.baseline_key()) {
        if batch_len > 0 && batch_len + baseline.len() > limit {
            batches.push(&timed[batch_start..batch_start + batch_len]);
            batch_start += batch_len;
            batch_len = 0;
        }
        batch_len += baseline.len();
    }
    if batch_len > 0 {
        batches.push(&timed[batch_start..batch_start + batch_len]);
    }
    batches
}

/// Zero-copy slice view of `samples` grouped by baseline when `samples` is
/// already ordered identically to `batch`.
pub(super) fn grouped_autoflag_slices<'a>(
    batch: &[ClipTimedRow],
    samples: &'a [Sample],
) -> Option<Vec<(AutoflagChunk, &'a [Sample])>> {
    let mut groups = Vec::new();
    let mut pos = 0usize;
    for baseline in batch.chunk_by(|left, right| left.baseline_key() == right.baseline_key()) {
        let start = pos;
        for row in baseline {
            while pos < samples.len() && samples[pos].row == row.row {
                pos += 1;
            }
        }
        if pos > start {
            groups.push((baseline[0].chunk_key(), &samples[start..pos]));
        }
    }
    (pos == samples.len()).then_some(groups)
}

/// Group batch `samples` by baseline in the order given by `batch`.
pub(super) fn grouped_autoflag_batch(
    batch: &[ClipTimedRow],
    samples: &[Sample],
) -> Vec<(AutoflagChunk, Vec<Sample>)> {
    let runs: HashMap<_, _> = sample_row_runs(samples)
        .into_iter()
        .map(|row| (row[0].row, row))
        .collect();
    batch
        .chunk_by(|left, right| left.baseline_key() == right.baseline_key())
        .map(|baseline| {
            let grouped = baseline
                .iter()
                .filter_map(|row| runs.get(&row.row).copied())
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            (baseline[0].chunk_key(), grouped)
        })
        .filter(|(_, group)| !group.is_empty())
        .collect()
}

/// Accumulate a disjoint row batch's `ChangeSet` into `total`.
pub(super) fn merge_autoflag_changes(total: &mut ChangeSet, part: ChangeSet) {
    total.changed_samples += part.changed_samples;
    total.changed_flag_row_rows += part.changed_flag_row_rows;
    total.changed_row_indices.extend(part.changed_row_indices);
    total.changed_row_indices.sort_unstable();
    total.changed_row_indices.dedup();
    total.changed_rows = total.changed_row_indices.len();
    match (&mut total.summary, part.summary) {
        (Some(acc), Some(next)) => {
            acc.flagged_samples += next.flagged_samples;
            acc.total_samples += next.total_samples;
        }
        (None, Some(next)) => total.summary = Some(next),
        _ => {}
    }
    if let Some(selected) = part.selected_rows {
        *total.selected_rows.get_or_insert(0) += selected;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_baseline_batches_never_splits_a_baseline_group() {
        let mut timed = Vec::new();
        // Three rows on baseline (0, 1), two rows on (0, 2), five rows on (1, 2).
        for row in 0..3 {
            timed.push(ClipTimedRow::integration_fixture_row(
                row,
                row as f64,
                [0, 1],
            ));
        }
        for row in 3..5 {
            timed.push(ClipTimedRow::integration_fixture_row(
                row,
                row as f64,
                [0, 2],
            ));
        }
        for row in 5..10 {
            timed.push(ClipTimedRow::integration_fixture_row(
                row,
                row as f64,
                [1, 2],
            ));
        }
        let batches = pack_baseline_batches(&timed, 4);
        assert_eq!(batches.len(), 3);
        assert_eq!(
            batches[0].iter().map(|r| r.row).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        assert_eq!(batches[1].iter().map(|r| r.row).collect::<Vec<_>>(), [3, 4]);
        assert_eq!(
            batches[2].iter().map(|r| r.row).collect::<Vec<_>>(),
            [5, 6, 7, 8, 9]
        );
    }
}
