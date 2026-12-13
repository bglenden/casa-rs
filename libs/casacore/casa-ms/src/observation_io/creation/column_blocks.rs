// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded, fallible reads behind generated subtable columns.
use casa_observation::ObservationError;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default)]
pub(super) struct Failure {
    failed: AtomicBool,
    error: Mutex<Option<ObservationError>>,
}

impl Failure {
    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub(super) fn record(&self, error: ObservationError) {
        let mut guard = self.error.lock().expect("subtable failure mutex");
        if guard.is_none() {
            *guard = Some(error);
            self.failed.store(true, Ordering::Release);
        }
    }

    pub(super) fn take(&self) -> Option<ObservationError> {
        self.error.lock().expect("subtable failure mutex").take()
    }
}

enum Slot<T> {
    Ready(Option<T>),
    Taken,
}

pub(super) struct RowBlock<T> {
    segment: usize,
    first: usize,
    slots: Vec<Slot<T>>,
}

impl<T> RowBlock<T> {
    pub(super) fn new() -> Self {
        Self {
            segment: 0,
            first: 0,
            slots: Vec::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.slots = Vec::new();
    }

    pub(super) fn take(
        &mut self,
        segment: usize,
        row: usize,
        load: impl FnOnce() -> Result<Vec<Option<T>>, ObservationError>,
    ) -> Result<Option<T>, ObservationError> {
        if self.segment == segment && row >= self.first && row - self.first < self.slots.len() {
            let index = row - self.first;
            if let Slot::Ready(value) = std::mem::replace(&mut self.slots[index], Slot::Taken) {
                if index + 1 == self.slots.len() {
                    self.clear();
                }
                return Ok(value);
            }
        }
        let loaded = load()?;
        let len = loaded.len();
        let mut iter = loaded.into_iter().map(Slot::Ready);
        let first = match iter.next() {
            Some(Slot::Ready(value)) => value,
            _ => None,
        };
        if len <= 1 {
            self.clear();
            return Ok(first);
        }
        self.segment = segment;
        self.first = row;
        self.slots = std::iter::once(Slot::Taken).chain(iter).collect();
        Ok(first)
    }
}
