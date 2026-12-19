// SPDX-License-Identifier: LGPL-3.0-or-later
//! Test-only checkpoints on the calibration task worker.

use std::cell::RefCell;

/// A completed or starting unit of work, or a publication boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Checkpoint {
    /// Begin a selected applycal row batch, identified by mutation and batch index.
    ApplyBatchStarted(usize, usize),
    /// Finish staging a selected applycal row batch.
    ApplyBatchFinished(usize, usize),
    /// Begin reading one trial batch.
    ApplyTrialBatchStarted(usize),
    /// Finish processing one trial batch.
    ApplyTrialBatchFinished(usize),
    /// Applycal has staged its changes and is about to acquire MAIN for publication.
    ApplyBeforeCommit,
    /// Applycal has published MAIN and is about to record HISTORY.
    ApplyMainCommitted,
    /// A physical Multi-MS partition is about to be prepared.
    MmsPartitionStarted(usize),
    /// A physical Multi-MS partition's calculated results are private.
    MmsPartitionPrepared(usize),
    /// All Multi-MS partitions are prepared. MAIN locks are not yet held.
    MmsBeforeCommit,
    /// The accepted Multi-MS MAIN writes are complete. HISTORY is about to start.
    MmsMainCommitted,
    /// One visibility batch has been read and is about to be consumed.
    ObservationBatchStarted(usize),
    /// One visibility batch has been accumulated.
    ObservationBatchFinished(usize),
    /// The aggregation probe is about to traverse a partition.
    #[cfg(test)]
    ObservationReadStarted(u32, usize, usize),
    /// The aggregation probe has finished a partition's actual solver read.
    #[cfg(test)]
    ObservationReadFinished(u32, casa_observation::IoCounters),
    /// One batch of read-only prior-calibration inputs is about to be read.
    PriorBatchStarted(usize),
    /// One batch of read-only prior-calibration rows has been processed.
    PriorBatchFinished(usize),
    /// Start indexing selected rows for deferred prior calibration.
    DeferredPriorBatchStarted(usize),
    /// A batch of deferred prior row indices is prepared.
    DeferredPriorBatchPrepared(usize),
    /// The legacy solver is about to start its input reader thread.
    LegacyPipelineStarted,
    /// A cross-hand delay buffer has been transformed.
    DelayBufferFinished(usize),
    /// One legacy row batch is about to be accumulated.
    LegacyBatchStarted(usize),
    /// One legacy row batch has been accumulated.
    LegacyBatchFinished(usize),
    /// Begin accumulating a spectrum's time weight for sampler normalization.
    AccorSpectrumStarted(usize),
    /// Finish accumulating a sampler-normalization spectrum's time weight.
    AccorSpectrumFinished(usize),
    /// Begin accumulating one baseline response spectrum.
    BaselineSpectrumStarted(usize),
    /// Finish accumulating one baseline response spectrum.
    BaselineSpectrumFinished(usize),
    /// Start a rate row of the concatenated fringe peak scan.
    FringeSearchRowStarted(usize),
    /// Finish a rate row of the concatenated fringe peak scan.
    FringeSearchRowFinished(usize),
    /// Begin a block of input samples in the fringe hand-combination map.
    FringeCombineInputStarted(usize),
    /// A full input block has been entered into the fringe hand-combination map.
    FringeCombineInputFinished(usize),
    /// Begin a block of output samples from the fringe hand-combination map.
    FringeCombineOutputStarted(usize),
    /// The fringe hand-combination loop has consumed a full output block.
    FringeCombineOutputFinished(usize),
    /// Begin factoring a normal-matrix row during global fringe refinement.
    FringeNormalRowStarted(usize),
    /// The global fringe refinement has factored a normal-matrix row.
    FringeNormalRowFinished(usize),
    /// The bandpass solver is about to fit this channel.
    BandpassChannelStarted(usize),
    /// The bandpass solver has fitted this channel.
    BandpassChannelFinished(usize),
    /// The polynomial bandpass solver is about to process this spectrum.
    PolynomialSpectrumStarted(usize),
    /// The polynomial bandpass solver has processed this spectrum.
    PolynomialSpectrumFinished(usize),
    /// All spectra have been collected for this polynomial fit.
    PolynomialSpectraFinished,
    /// A polarization interval's next physical row batch has been read.
    PolarizationBatchRead(usize, usize),
    /// A polarization interval's row batch has been accumulated.
    PolarizationBatchFinished(usize),
    /// The iterative leakage step evaluated the residual loss.
    LeakageIterationEvaluated(usize),
    /// The iterative leakage step updated its candidate parameters.
    LeakageIterationFinished(usize),
    /// One input block of the circular-feed source polarization fit was scanned.
    CircularSourceBatchFinished(usize),
    /// The fully staged product is about to be accepted or discarded.
    BeforePublication,
    /// The final guard accepted publication.
    PublicationAccepted,
}

struct Observer {
    callback: Box<dyn Fn(Checkpoint)>,
    small_batches: bool,
}

thread_local! {
    static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

/// Observe lock-free solver checkpoints on the current thread.
pub fn with_observer<T>(
    callback: impl Fn(Checkpoint) + 'static,
    small_batches: bool,
    run: impl FnOnce() -> T,
) -> T {
    struct Reset(Option<Observer>);
    impl Drop for Reset {
        fn drop(&mut self) {
            OBSERVER.replace(self.0.take());
        }
    }
    let _reset = Reset(OBSERVER.replace(Some(Observer {
        callback: Box::new(callback),
        small_batches,
    })));
    run()
}

/// Notify the test observer at a checkpoint with no write locks held.
pub fn observe(checkpoint: Checkpoint) {
    OBSERVER.with_borrow(|observer| {
        if let Some(observer) = observer {
            (observer.callback)(checkpoint);
        }
    });
}

pub(crate) fn small_batches() -> bool {
    OBSERVER.with_borrow(|observer| {
        observer
            .as_ref()
            .is_some_and(|observer| observer.small_batches)
    })
}

pub(crate) fn is_observing() -> bool {
    OBSERVER.with_borrow(Option::is_some)
}
