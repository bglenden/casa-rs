// SPDX-License-Identifier: LGPL-3.0-or-later
//! The bounded two-slot stream: a producer thread fills the next block while
//! the caller consumes the current one.

use std::sync::mpsc;

use super::{
    BoundedSource, Cancel, CompactBlockLayout, NativeBlock, PassError, SourceError, WorkerTeam,
};

/// Blocks resident at once: one being consumed and one being filled.
pub const SLOTS: usize = 2;

/// Blocks a source divides one run of times into, at least, where it has
/// that many times. Filling overlaps consuming only between blocks, so a
/// pass that is one block reads and then grids, and one of a few blocks
/// waits on its first and last. On a cold `MeasurementSet` (#932), a
/// standard MFS pass of one block took 601 ms, of four 405 ms and of eight
/// 367 ms, against 497 ms on the MAIN-row route the cutover removed.
pub const OVERLAPPED_BLOCKS: usize = 8;

/// Bytes the stream's blocks and bounded handoff channels hold for a source
/// whose largest compact block layout is `layout`.
pub(super) const fn bytes_for_layout(layout: CompactBlockLayout) -> u64 {
    SLOTS as u64
        * (layout.bytes()
            + size_of::<NativeBlock>() as u64
            + size_of::<Result<NativeBlock, SourceError>>() as u64)
}

/// Traverse `source` to exhaustion, handing each filled block to `consume`
/// in source order, its rows ordered by baseline
/// ([`NativeBlock::order_rows_by_baseline`]). Returns the number of blocks
/// consumed.
///
/// The producer stops at the next block boundary after `cancel` is set or
/// `consume` fails; both threads are joined before this returns. A source
/// that fails fails the stream, though its producer stops, and closes the
/// queue of free blocks, before the consumer reads the failure.
///
/// With `timing` it logs one event under
/// [`casa_imaging_operator::DEVICE_STAGE_TIMING`] when the stream ends: the
/// blocks, the stream's seconds, the producer's time filling and ordering
/// blocks, the consumer's time in `consume`, and how long the consumer
/// waited for a filled block, which says whether reading the source is on
/// the pass's critical path.
pub(super) fn stream_blocks(
    source: &mut dyn BoundedSource,
    cancel: &Cancel,
    timing: bool,
    team: Option<&WorkerTeam>,
    mut consume: impl FnMut(&NativeBlock) -> Result<(), PassError>,
) -> Result<u64, PassError> {
    stream_blocks_owned(source, cancel, timing, team, SLOTS, |block, release| {
        consume(&block)?;
        release(block);
        Ok(())
    })
}

/// As [`stream_blocks`], but with `slots` pre-allocated blocks handed to
/// `consume` by value alongside a non-blocking `release` callback so the
/// consumer may retain a pending block across one iteration (e.g. overlapping
/// GPU execution with synchronous visibility writes) without cloning or
/// stalling the producer.
pub(super) fn stream_blocks_owned(
    source: &mut dyn BoundedSource,
    cancel: &Cancel,
    timing: bool,
    team: Option<&WorkerTeam>,
    slots: usize,
    mut consume: impl FnMut(NativeBlock, &mut dyn FnMut(NativeBlock)) -> Result<(), PassError>,
) -> Result<u64, PassError> {
    assert!(slots > 0, "source stream requires at least one slot");
    let layout = source.maximum_block_layout();
    let shape = layout.shape;
    let started = std::time::Instant::now();
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    std::thread::scope(|scope| {
        let (full_sender, full) = mpsc::sync_channel::<Result<NativeBlock, SourceError>>(slots);
        let (free_sender, free) = mpsc::sync_channel::<NativeBlock>(slots);
        for _ in 0..slots {
            free_sender
                .send(NativeBlock::with_layout(layout))
                .expect("free queue holds every slot");
        }
        let producer = std::thread::Builder::new()
            .name("imaging-source".to_string())
            .spawn_scoped(scope, move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    let mut filling = std::time::Duration::ZERO;
                    while let Ok(mut block) = free.recv() {
                        if cancel.is_cancelled() {
                            return filling;
                        }
                        let started = std::time::Instant::now();
                        let filled = match source.fill_with(&mut block, team) {
                            // Ordered here, off the consumer's path.
                            Ok(true) => {
                                block.order_rows_by_baseline();
                                Ok(block)
                            }
                            Ok(false) => return filling,
                            Err(error) => Err(error),
                        };
                        filling += started.elapsed();
                        let failed = filled.is_err();
                        if full_sender.send(filled).is_err() || failed {
                            return filling;
                        }
                    }
                    filling
                })
            })
            .map_err(|_| PassError::ProducerPanicked)?;
        let mut blocks = 0_u64;
        let mut result = Ok(());
        let mut waiting = std::time::Duration::ZERO;
        let mut consuming = std::time::Duration::ZERO;
        let mut full = full.into_iter();
        loop {
            let asked = std::time::Instant::now();
            let Some(message) = full.next() else {
                break;
            };
            waiting += asked.elapsed();
            let block = match message {
                Ok(block) => block,
                Err(error) => {
                    result = Err(PassError::Source(error));
                    break;
                }
            };
            if cancel.is_cancelled() {
                result = Err(PassError::Cancelled);
                break;
            }
            debug_assert!(
                block.len() <= shape.rows
                    && block.channels() <= shape.channels()
                    && block.correlations() <= shape.correlations
                    && block.capacity_bytes() <= layout.bytes(),
                "a source fills blocks within its maximum block"
            );
            let consumed = std::time::Instant::now();
            // A producer that has stopped, at the source's end or after
            // sending its failure, takes no more free blocks; what it sent
            // before it stopped is still read.
            let mut release = |used: NativeBlock| {
                let _ = free_sender.send(used);
            };
            if let Err(error) = consume(block, &mut release) {
                result = Err(error);
                break;
            }
            consuming += consumed.elapsed();
            blocks += 1;
        }
        drop(free_sender);
        let filling = producer.join().map_err(|_| PassError::ProducerPanicked)?;
        if timing {
            tracing::info!(
                target: casa_imaging_operator::DEVICE_STAGE_TIMING,
                blocks,
                seconds = started.elapsed().as_secs_f64(),
                fill_seconds = filling.as_secs_f64(),
                consume_seconds = consuming.as_secs_f64(),
                consumer_wait_seconds = waiting.as_secs_f64(),
                "source stream"
            );
        }
        if result.is_ok() && cancel.is_cancelled() {
            result = Err(PassError::Cancelled);
        }
        result.map(|()| blocks)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::{Event, Id, Metadata, Subscriber};

    use super::*;
    use crate::pass::{BlockShape, PlaneRange, SampleContent};

    type RecordedEvent = (String, Option<String>);

    #[derive(Default)]
    struct EventLog(Arc<Mutex<Vec<RecordedEvent>>>);

    impl EventLog {
        fn push(&self, message: String, thread_name: Option<String>) {
            self.0
                .lock()
                .expect("event log lock")
                .push((message, thread_name));
        }

        fn snapshot(&self) -> Vec<RecordedEvent> {
            self.0.lock().expect("event log lock").clone()
        }
    }

    struct MessageVisitor(Option<String>);

    impl Visit for MessageVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    impl Subscriber for EventLog {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut visitor = MessageVisitor(None);
            event.record(&mut visitor);
            let thread_name = std::thread::current().name().map(str::to_owned);
            self.push(visitor.0.unwrap_or_default(), thread_name);
        }

        fn enter(&self, _: &Id) {}

        fn exit(&self, _: &Id) {}
    }

    struct WarningSource(bool);

    impl BoundedSource for WarningSource {
        fn begin(&mut self, _: PlaneRange, _: bool, _: SampleContent) -> Result<(), SourceError> {
            Ok(())
        }

        fn fill(&mut self, _: &mut NativeBlock) -> Result<bool, SourceError> {
            if self.0 {
                return Ok(false);
            }
            self.0 = true;
            tracing::warn!("source-fill-warning");
            Ok(true)
        }

        fn maximum_block(&self) -> BlockShape {
            BlockShape {
                rows: 1,
                spectrum: casa_imaging_operator::RowSpectrum {
                    channels: 1,
                    first_spacing_hz: 0.0,
                    span_hz: 0.0,
                },
                correlations: 1,
                domains: 1,
            }
        }
    }

    #[test]
    fn source_thread_tracing_reaches_caller_default_subscriber() {
        let log = EventLog::default();
        let captured = EventLog(Arc::clone(&log.0));
        let mut source = WarningSource(false);
        let cancel = Cancel::new();
        let blocks = tracing::subscriber::with_default(captured, || {
            stream_blocks(&mut source, &cancel, false, None, |_| Ok(())).unwrap()
        });
        assert_eq!(blocks, 1);
        let events = log.snapshot();
        assert!(
            events
                .iter()
                .any(|(msg, thread)| msg.contains("source-fill-warning")
                    && thread.as_deref() == Some("imaging-source")),
            "expected warning from imaging-source thread, got {events:?}"
        );
    }

    struct MultiBlockSource {
        next: u64,
        total: u64,
    }

    impl BoundedSource for MultiBlockSource {
        fn begin(&mut self, _: PlaneRange, _: bool, _: SampleContent) -> Result<(), SourceError> {
            self.next = 0;
            Ok(())
        }

        fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
            if self.next >= self.total {
                return Ok(false);
            }
            block.reset(1, &[self.next as u32], &[0]);
            self.next += 1;
            Ok(true)
        }

        fn maximum_block(&self) -> BlockShape {
            BlockShape {
                rows: 1,
                spectrum: casa_imaging_operator::RowSpectrum {
                    channels: 1,
                    first_spacing_hz: 0.0,
                    span_hz: 0.0,
                },
                correlations: 1,
                domains: 1,
            }
        }
    }

    #[test]
    fn owned_three_slot_stream_retains_pending_block_without_deadlock() {
        let mut source = MultiBlockSource { next: 0, total: 6 };
        let cancel = Cancel::new();
        let mut pending: Option<NativeBlock> = None;
        let mut seen = Vec::new();
        let count = stream_blocks_owned(&mut source, &cancel, false, None, 3, |block, release| {
            if let Some(prev) = pending.replace(block) {
                seen.push(prev.channel_indices()[0]);
                release(prev);
            }
            Ok(())
        })
        .expect("owned stream");
        if let Some(last) = pending.take() {
            seen.push(last.channel_indices()[0]);
        }
        assert_eq!(count, 6);
        assert_eq!(seen, vec![0, 1, 2, 3, 4, 5]);
    }
}
