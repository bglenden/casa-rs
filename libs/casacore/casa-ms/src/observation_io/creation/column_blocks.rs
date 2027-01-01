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
        self.failed.load(Ordering::Acquire)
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
        if self.segment == segment
            && let Some(index) = row.checked_sub(self.first)
            && index < self.slots.len()
            && let Slot::Ready(value) = std::mem::replace(&mut self.slots[index], Slot::Taken)
        {
            if index + 1 == self.slots.len() {
                self.clear();
            }
            return Ok(value);
        }
        // Release the previous block before loading the next so peak memory
        // stays within one block and failed loads retain no stale slots.
        self.clear();
        let mut iter = load()?.into_iter();
        let first = iter.next().flatten();
        if iter.len() == 0 {
            return Ok(first);
        }
        if let Some(next_row) = row.checked_add(1) {
            self.segment = segment;
            self.first = next_row;
            self.slots = iter.map(Slot::Ready).collect();
        }
        Ok(first)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use super::{Failure, RowBlock};
    use casa_observation::ObservationError;

    struct Tracked(Rc<Cell<usize>>);

    impl Tracked {
        fn new(live: &Rc<Cell<usize>>) -> Self {
            live.set(live.get() + 1);
            Self(Rc::clone(live))
        }
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.set(self.0.get() - 1);
        }
    }

    #[test]
    fn row_block_drops_previous_block_before_loading_next_or_on_error() {
        let live = Rc::new(Cell::new(0));
        let mut block = RowBlock::new();

        let first = block
            .take(0, 0, || {
                Ok(vec![
                    Some(Tracked::new(&live)),
                    Some(Tracked::new(&live)),
                    Some(Tracked::new(&live)),
                ])
            })
            .unwrap();
        assert!(first.is_some());
        drop(first);
        assert_eq!(live.get(), 2, "only unconsumed trailing slots remain live");

        // Jumping to a new segment must drop the previous block before load() runs.
        let second = block
            .take(1, 0, || {
                assert_eq!(
                    live.get(),
                    0,
                    "previous block must be freed before allocating next block"
                );
                Ok(vec![Some(Tracked::new(&live)), Some(Tracked::new(&live))])
            })
            .unwrap();
        drop(second);
        assert_eq!(live.get(), 1);

        // A failing load must also release the previously cached block.
        let err = block.take(2, 0, || {
            assert_eq!(live.get(), 0);
            Err(ObservationError::Storage("boom".into()))
        });
        assert!(err.is_err());
        assert_eq!(live.get(), 0);
    }

    #[test]
    fn row_block_handles_sequential_reread_and_usize_max() {
        let mut block = RowBlock::new();
        let mut loads = 0usize;
        let load = |values: Vec<Option<usize>>, loads: &mut usize| {
            *loads += 1;
            Ok(values)
        };
        assert_eq!(
            block
                .take(0, 10, || load(vec![Some(10), Some(11), None], &mut loads))
                .unwrap(),
            Some(10)
        );
        assert_eq!(loads, 1);
        assert_eq!(
            block.take(0, 11, || unreachable!("cached")).unwrap(),
            Some(11)
        );
        assert_eq!(block.take(0, 12, || unreachable!("cached")).unwrap(), None);
        assert!(block.slots.is_empty(), "tail hit clears backing buffer");

        // Re-reading an already-consumed row reloads cleanly.
        assert_eq!(
            block
                .take(0, 10, || load(vec![Some(10), Some(11)], &mut loads))
                .unwrap(),
            Some(10)
        );
        assert_eq!(
            block
                .take(0, 10, || load(vec![Some(10), Some(11)], &mut loads))
                .unwrap(),
            Some(10)
        );
        assert_eq!(loads, 3);

        // usize::MAX does not overflow when trailing items are returned.
        assert_eq!(
            block
                .take(0, usize::MAX, || load(
                    vec![Some(99), Some(100)],
                    &mut loads
                ))
                .unwrap(),
            Some(99)
        );
        assert!(block.slots.is_empty());
    }

    #[test]
    fn failure_records_first_error_only() {
        let failure = Failure::default();
        assert!(!failure.is_failed());
        failure.record(ObservationError::Storage("first".into()));
        failure.record(ObservationError::Storage("second".into()));
        assert!(failure.is_failed());
        assert_eq!(failure.take().unwrap().to_string(), "storage: first");
        assert!(failure.take().is_none());
    }
}
