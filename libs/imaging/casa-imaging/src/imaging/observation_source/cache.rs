// SPDX-License-Identifier: LGPL-3.0-or-later
//! Strictly budget-bounded single-run cache of immutable zero-copy
//! [`CompactBlockPayload`] visibility blocks, with optional partial-prefix
//! retention and tail resume metadata.

use std::sync::Arc;

use casa_imaging_operator::PlaneRange;
use casa_imaging_runtime::pass::{CompactBlockPayload, NativeBlock};

/// Reserved bytes for [`BlockCache`]'s traversal directory (covers resident
/// runs and typical waved cube passes without reallocating past admission).
pub(super) const CACHE_ENTRIES_OVERHEAD: u64 = 32 * size_of::<CachedTraversal>() as u64;

/// Key identifying a complete read-only visibility traversal in [`BlockCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CacheKey {
    pub(super) planes: PlaneRange,
    pub(super) restrict: bool,
    pub(super) field_filter: Option<u32>,
}

/// Per-stream cache state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CacheMode {
    Bypass,
    Record,
    Hit { entry: usize, next: usize },
}

/// Snapshot of [`super::ObservationSource`]'s single-run compact block cache.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CacheStats {
    pub(crate) budget_bytes: usize,
    pub(crate) cached_bytes: usize,
    pub(crate) cached_blocks: usize,
    pub(crate) entries: usize,
    pub(crate) hits: usize,
    pub(crate) misses: usize,
    pub(crate) ms_blocks_packed: usize,
    pub(crate) spills: usize,
}

/// Exact position where a partial cached prefix ends and tail streaming resumes.
#[derive(Clone, Debug)]
pub(super) struct ResumePoint {
    pub(super) window_index: usize,
    pub(super) after_time_s: Option<f64>,
    pub(super) field_rows: Vec<u64>,
}

struct CachedTraversal {
    key: CacheKey,
    blocks: Vec<Arc<CompactBlockPayload>>,
    bytes: usize,
    resume: Option<ResumePoint>,
}

/// Strictly budget-bounded single-run cache of zero-copy
/// `Arc<CompactBlockPayload>` blocks.
pub(super) struct BlockCache {
    budget_bytes: usize,
    allow_partial: bool,
    max_resume_bytes: usize,
    partial_stopped: bool,
    entries: Vec<CachedTraversal>,
    recording: Option<CachedTraversal>,
    pub(super) hits: usize,
    pub(super) misses: usize,
    pub(super) ms_blocks_packed: usize,
    spills: usize,
    replay_time: std::time::Duration,
}

impl BlockCache {
    #[cfg(test)]
    pub(super) fn new(budget_bytes: usize) -> Self {
        Self::with_policy(budget_bytes, false, 0)
    }

    pub(super) fn with_policy(
        budget_bytes: usize,
        allow_partial: bool,
        max_resume_bytes: usize,
    ) -> Self {
        Self {
            budget_bytes,
            allow_partial,
            max_resume_bytes,
            partial_stopped: false,
            entries: Vec::new(),
            recording: None,
            hits: 0,
            misses: 0,
            ms_blocks_packed: 0,
            spills: 0,
            replay_time: std::time::Duration::ZERO,
        }
    }

    pub(super) fn note_replay(&mut self, elapsed: std::time::Duration) {
        self.replay_time += elapsed;
    }

    fn note_spill(&mut self, reason: &'static str, projected_bytes: usize) {
        self.spills += 1;
        tracing::trace!(
            reason,
            projected_bytes,
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            spills = self.spills,
            "visibility block cache spill"
        );
    }

    fn entries_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<CachedTraversal>()
            + self.entries.iter().map(|entry| entry.bytes).sum::<usize>()
    }

    fn used_bytes(&self) -> usize {
        self.entries_bytes() + self.recording.as_ref().map_or(0, |rec| rec.bytes)
    }

    pub(super) fn find(&self, key: CacheKey) -> Option<usize> {
        self.entries.iter().position(|entry| entry.key == key)
    }

    /// Find a complete (non-partial) cached traversal matching `key`, suitable
    /// for zero-copy superset replay by restricted sub-waves without resuming
    /// a mismatched partial tail.
    pub(super) fn find_complete(&self, key: CacheKey) -> Option<usize> {
        self.entries
            .iter()
            .position(|entry| entry.key == key && entry.resume.is_none())
    }

    pub(super) fn get_block(
        &self,
        entry: usize,
        index: usize,
    ) -> Option<&Arc<CompactBlockPayload>> {
        self.entries.get(entry)?.blocks.get(index)
    }

    pub(super) fn entry_resume(&self, entry: usize) -> Option<&ResumePoint> {
        self.entries.get(entry)?.resume.as_ref()
    }

    pub(super) fn has_pending_recording(&self) -> bool {
        self.recording.is_some()
    }

    pub(super) fn set_recording_resume(
        &mut self,
        window_index: usize,
        after_time_s: Option<f64>,
        field_rows: &[u64],
    ) {
        if !self.allow_partial || self.partial_stopped {
            return;
        }
        let Some(rec) = self.recording.as_mut() else {
            return;
        };
        if let Some(resume) = rec.resume.as_mut() {
            resume.window_index = window_index;
            resume.after_time_s = after_time_s;
            resume.field_rows.clear();
            resume.field_rows.extend_from_slice(field_rows);
        } else {
            let mut copy = Vec::new();
            copy.reserve_exact(field_rows.len());
            copy.extend_from_slice(field_rows);
            rec.bytes = rec.bytes.saturating_add(copy.capacity() * size_of::<u64>());
            rec.resume = Some(ResumePoint {
                window_index,
                after_time_s,
                field_rows: copy,
            });
        }
    }

    fn entries_commit_peak(&self) -> usize {
        if self.entries.len() == self.entries.capacity() {
            (self.entries.capacity() + 1) * size_of::<CachedTraversal>()
        } else {
            0
        }
    }

    fn projected_bytes_for(&self, rec: &CachedTraversal, payload_bytes: usize) -> usize {
        let vec_peak = if rec.blocks.len() == rec.blocks.capacity() {
            (rec.blocks.capacity() + 1) * size_of::<Arc<CompactBlockPayload>>()
        } else {
            0
        };
        let resume_reserve = if self.allow_partial && rec.resume.is_none() {
            self.max_resume_bytes
        } else {
            0
        };
        self.entries_bytes()
            .saturating_add(self.entries_commit_peak())
            .saturating_add(rec.bytes)
            .saturating_add(payload_bytes)
            .saturating_add(vec_peak)
            .saturating_add(resume_reserve)
    }

    fn handle_budget_exceeded(&mut self, projected: usize) {
        if self.allow_partial {
            if self
                .recording
                .as_ref()
                .is_none_or(|rec| rec.blocks.is_empty())
            {
                self.abort_recording();
            } else {
                self.partial_stopped = true;
            }
        } else {
            self.abort_recording();
            self.note_spill("block_budget", projected);
        }
    }

    pub(super) fn begin_recording(&mut self, key: CacheKey) -> bool {
        self.abort_recording();
        if self.budget_bytes == 0 {
            return false;
        }
        let entries_peak = self.entries_commit_peak();
        let projected = self.entries_bytes().saturating_add(entries_peak);
        if projected > self.budget_bytes {
            if !self.allow_partial {
                self.note_spill("entries_capacity", projected);
            }
            return false;
        }
        self.recording = Some(CachedTraversal {
            key,
            blocks: Vec::new(),
            bytes: 0,
            resume: None,
        });
        true
    }

    /// Whether a pre-packed block of at most `max_total_bytes` fits cleanly
    /// within the remaining cache budget without spilling, enabling zero-copy
    /// direct packing into [`CompactBlockPayload`] on pass 1.
    pub(super) fn can_fit_direct(&self, max_total_bytes: usize) -> bool {
        if self.partial_stopped {
            return false;
        }
        let Some(rec) = self.recording.as_ref() else {
            return false;
        };
        self.projected_bytes_for(rec, max_total_bytes) <= self.budget_bytes
    }

    /// Append an already-built `Arc<CompactBlockPayload>` to the active
    /// recording, charging its exact [`CompactBlockPayload::total_bytes`].
    pub(super) fn push_recorded_arc(&mut self, payload: Arc<CompactBlockPayload>) -> bool {
        if self.partial_stopped {
            return false;
        }
        let Some(rec) = self.recording.as_ref() else {
            return false;
        };
        let actual = payload.total_bytes();
        let projected = self.projected_bytes_for(rec, actual);
        if projected > self.budget_bytes {
            self.handle_budget_exceeded(projected);
            return false;
        }
        let rec = self.recording.as_mut().expect("checked recording");
        if rec.blocks.len() == rec.blocks.capacity() {
            let before = rec.blocks.capacity();
            rec.blocks.reserve_exact(1);
            let added = rec.blocks.capacity().saturating_sub(before)
                * size_of::<Arc<CompactBlockPayload>>();
            rec.bytes = rec.bytes.saturating_add(added);
        }
        rec.blocks.push(payload);
        rec.bytes = rec.bytes.saturating_add(actual);
        true
    }

    /// Compress `block` into an `Arc<CompactBlockPayload>` and append it if
    /// its exact compact size fits the remaining cache budget. Returns the
    /// recorded `Arc` so the caller can share it with the pass in O(1).
    pub(super) fn record_block(&mut self, block: &NativeBlock) -> Option<Arc<CompactBlockPayload>> {
        if self.partial_stopped {
            return None;
        }
        let rec = self.recording.as_ref()?;
        if block.len() > u32::MAX as usize {
            self.abort_recording();
            self.note_spill("row_count_overflow", 0);
            return None;
        }
        let (need, weight_plan) = CompactBlockPayload::estimate_bytes_with_plan(block);
        let projected = self.projected_bytes_for(rec, need);
        if projected > self.budget_bytes {
            self.handle_budget_exceeded(projected);
            return None;
        }
        let rec = self.recording.as_mut().expect("checked recording");
        if rec.blocks.len() == rec.blocks.capacity() {
            let before = rec.blocks.capacity();
            rec.blocks.reserve_exact(1);
            let added = rec.blocks.capacity().saturating_sub(before)
                * size_of::<Arc<CompactBlockPayload>>();
            rec.bytes = rec.bytes.saturating_add(added);
        }
        let compact = Arc::new(CompactBlockPayload::from_block_with_plan(
            block,
            weight_plan,
        ));
        let actual = compact.total_bytes();
        debug_assert_eq!(actual, need);
        rec.blocks.push(Arc::clone(&compact));
        rec.bytes = rec.bytes.saturating_add(actual);
        Some(compact)
    }

    pub(super) fn finish_recording(&mut self) {
        let was_partial = self.partial_stopped;
        self.partial_stopped = false;
        let Some(mut rec) = self.recording.take() else {
            return;
        };
        if was_partial && rec.blocks.is_empty() {
            return;
        }
        if !was_partial && let Some(resume) = rec.resume.take() {
            rec.bytes = rec
                .bytes
                .saturating_sub(resume.field_rows.capacity() * size_of::<u64>());
        }
        if self.entries.len() == self.entries.capacity() {
            let peak = self.entries_commit_peak();
            let projected = self
                .entries_bytes()
                .saturating_add(rec.bytes)
                .saturating_add(peak);
            if projected > self.budget_bytes {
                if !self.allow_partial {
                    self.note_spill("commit_entries_capacity", projected);
                }
                return;
            }
            self.entries.reserve_exact(1);
        }
        let cached_blocks = rec.blocks.len();
        let cached_bytes = rec.bytes;
        self.entries.push(rec);
        tracing::trace!(
            cached_blocks,
            cached_bytes,
            partial = was_partial,
            total_cached_bytes = self.used_bytes(),
            budget_bytes = self.budget_bytes,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            "visibility block cache populated"
        );
    }

    pub(super) fn abort_recording(&mut self) {
        self.partial_stopped = false;
        self.recording = None;
    }

    pub(super) fn clear(&mut self) {
        if !self.entries.is_empty() || self.recording.is_some() {
            tracing::trace!(
                cleared_entries = self.entries.len(),
                cleared_bytes = self.used_bytes(),
                "visibility block cache cleared"
            );
        }
        self.partial_stopped = false;
        self.recording = None;
        self.entries = Vec::new();
    }

    pub(super) fn log_summary(&self) {
        if self.budget_bytes == 0 && self.hits == 0 && self.misses == 0 && self.spills == 0 {
            return;
        }
        let cached_blocks: usize = self.entries.iter().map(|entry| entry.blocks.len()).sum();
        tracing::info!(
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            cached_blocks,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            replay_seconds = self.replay_time.as_secs_f64(),
            "visibility block cache summary"
        );
    }

    #[cfg(test)]
    pub(super) fn stats(&self) -> CacheStats {
        CacheStats {
            budget_bytes: self.budget_bytes,
            cached_bytes: self.used_bytes(),
            cached_blocks: self.entries.iter().map(|entry| entry.blocks.len()).sum(),
            entries: self.entries.len(),
            hits: self.hits,
            misses: self.misses,
            ms_blocks_packed: self.ms_blocks_packed,
            spills: self.spills,
        }
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;
