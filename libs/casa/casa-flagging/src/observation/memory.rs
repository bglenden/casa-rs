// SPDX-License-Identifier: LGPL-3.0-or-later
//! Live memory accounting and execution policy for observation-boundary flagging (#1055).

use crate::{FlagDataReport, FlaggingError};

use super::plan::FlaggingPlan;

/// Live peak memory buckets required for the `#1055` Flagging Memory Gate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlaggingMemoryBuckets {
    /// Bytes held for current visibility payloads and active fit windows.
    pub payload_and_fit_windows_bytes: usize,
    /// Bytes held for batch patch masks and sliding boundary halos.
    pub masks_and_halos_bytes: usize,
    /// Bytes held for per-pass statistics / histogram / counter state.
    pub aggregate_state_bytes: usize,
    /// Bytes held by updater queues and pending write buffers.
    pub queued_updates_bytes: usize,
}

impl FlaggingMemoryBuckets {
    /// Total live bytes across all four buckets.
    #[must_use]
    pub const fn total(self) -> usize {
        self.payload_and_fit_windows_bytes
            .saturating_add(self.masks_and_halos_bytes)
            .saturating_add(self.aggregate_state_bytes)
            .saturating_add(self.queued_updates_bytes)
    }

    const fn checked_total(self) -> Option<usize> {
        let Some(sum) = self
            .payload_and_fit_windows_bytes
            .checked_add(self.masks_and_halos_bytes)
        else {
            return None;
        };
        let Some(sum) = sum.checked_add(self.aggregate_state_bytes) else {
            return None;
        };
        sum.checked_add(self.queued_updates_bytes)
    }

    fn record_max(&mut self, live: Self) {
        self.payload_and_fit_windows_bytes = self
            .payload_and_fit_windows_bytes
            .max(live.payload_and_fit_windows_bytes);
        self.masks_and_halos_bytes = self.masks_and_halos_bytes.max(live.masks_and_halos_bytes);
        self.aggregate_state_bytes = self.aggregate_state_bytes.max(live.aggregate_state_bytes);
        self.queued_updates_bytes = self.queued_updates_bytes.max(live.queued_updates_bytes);
    }
}

/// Budget and batch sizing policy for an observation-boundary flagging run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlaggingRunPolicy {
    /// Maximum allowed live bytes across all four memory buckets.
    pub budget_bytes: usize,
    /// Target byte limit for a single delivered `VisibilityBatch`.
    pub batch_bytes: usize,
}

impl Default for FlaggingRunPolicy {
    fn default() -> Self {
        let budget_bytes = casa_ms::observation_io::default_memory_bytes().unwrap_or(512 << 20);
        let batch_bytes = (16 << 20).min((budget_bytes / 4).max(1));
        Self {
            budget_bytes,
            batch_bytes,
        }
    }
}

/// Outcome of an observation-boundary flagging run including declared plan and
/// observed peak memory buckets.
#[derive(Debug, Clone, PartialEq)]
pub struct ObservationFlagReport {
    /// Standard user-facing flagging counts and summary/threshold report.
    pub report: FlagDataReport,
    /// Upfront declared plan (fit window, halo, passes, mutation order).
    pub plan: FlaggingPlan,
    /// Per-bucket peak live bytes observed during execution.
    pub peak_memory: FlaggingMemoryBuckets,
    /// Peak simultaneous total live bytes (`current.total().max(...)`).
    pub peak_total_bytes: usize,
}

/// Live tracker enforcing `budget_bytes` before allocations grow beyond budget.
#[derive(Debug, Clone)]
pub(crate) struct MemoryTracker {
    budget_bytes: usize,
    current: FlaggingMemoryBuckets,
    peak: FlaggingMemoryBuckets,
    peak_total_bytes: usize,
}

impl MemoryTracker {
    pub(crate) fn new(budget_bytes: usize) -> Self {
        Self {
            budget_bytes,
            current: FlaggingMemoryBuckets::default(),
            peak: FlaggingMemoryBuckets::default(),
            peak_total_bytes: 0,
        }
    }

    pub(crate) fn set_payload(
        &mut self,
        what: &'static str,
        bytes: usize,
    ) -> Result<(), FlaggingError> {
        let mut next = self.current;
        next.payload_and_fit_windows_bytes = bytes;
        self.commit(what, next)
    }

    pub(crate) fn set_masks(
        &mut self,
        what: &'static str,
        bytes: usize,
    ) -> Result<(), FlaggingError> {
        let mut next = self.current;
        next.masks_and_halos_bytes = bytes;
        self.commit(what, next)
    }

    pub(crate) fn set_aggregate(
        &mut self,
        what: &'static str,
        bytes: usize,
    ) -> Result<(), FlaggingError> {
        let mut next = self.current;
        next.aggregate_state_bytes = bytes;
        self.commit(what, next)
    }

    pub(crate) fn set_queued(
        &mut self,
        what: &'static str,
        bytes: usize,
    ) -> Result<(), FlaggingError> {
        let mut next = self.current;
        next.queued_updates_bytes = bytes;
        self.commit(what, next)
    }

    pub(crate) fn release_partition_scratch(&mut self) -> Result<(), FlaggingError> {
        let mut next = self.current;
        next.payload_and_fit_windows_bytes = 0;
        next.masks_and_halos_bytes = 0;
        next.queued_updates_bytes = 0;
        self.commit("release partition scratch", next)
    }

    fn commit(
        &mut self,
        what: &'static str,
        next: FlaggingMemoryBuckets,
    ) -> Result<(), FlaggingError> {
        let Some(total) = next.checked_total() else {
            return Err(FlaggingError::ObservationOverBudget {
                what,
                required: usize::MAX,
                budget: self.budget_bytes,
            });
        };
        if total > self.budget_bytes {
            return Err(FlaggingError::ObservationOverBudget {
                what,
                required: total,
                budget: self.budget_bytes,
            });
        }
        self.current = next;
        self.peak.record_max(next);
        self.peak_total_bytes = self.peak_total_bytes.max(total);
        Ok(())
    }

    pub(crate) fn peak(&self) -> (FlaggingMemoryBuckets, usize) {
        (self.peak, self.peak_total_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_refuses_usize_overflow_even_at_max_budget() {
        let mut tracker = MemoryTracker::new(usize::MAX);
        tracker.set_payload("payload", usize::MAX - 10).unwrap();
        let err = tracker
            .set_masks("masks", 11)
            .expect_err("overflowing bucket sum must refuse even at usize::MAX budget");
        assert!(matches!(
            err,
            FlaggingError::ObservationOverBudget {
                what: "masks",
                required: usize::MAX,
                budget: usize::MAX,
            }
        ));
        // Failed commit must not mutate live or peak state.
        let (peak, peak_total) = tracker.peak();
        assert_eq!(peak.masks_and_halos_bytes, 0);
        assert_eq!(peak_total, usize::MAX - 10);
    }

    #[test]
    fn tracker_peaks_and_scratch_release_preserve_aggregate() {
        let mut tracker = MemoryTracker::new(1024);
        tracker.set_aggregate("agg", 200).unwrap();
        tracker.set_payload("pay", 300).unwrap();
        tracker.set_masks("mask", 100).unwrap();
        tracker.set_queued("queue", 50).unwrap();
        assert!(tracker.set_payload("too_big", 900).is_err());

        tracker.release_partition_scratch().unwrap();
        tracker.set_payload("next_pay", 700).unwrap();
        let (peak, peak_total) = tracker.peak();
        assert_eq!(peak.aggregate_state_bytes, 200);
        assert_eq!(peak.payload_and_fit_windows_bytes, 700);
        assert_eq!(peak.masks_and_halos_bytes, 100);
        assert_eq!(peak.queued_updates_bytes, 50);
        assert_eq!(peak_total, 900);
    }
}
