// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in lock-free observation of selected-image calculation and publication.

use std::cell::RefCell;
use std::rc::Rc;

/// A selected-image checkpoint on the native task worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    /// One primary-beam correction tile has been written privately.
    PbcorTile,
    /// A physical inherited-mask tile was copied into the selection mask.
    SubimageMaskTile,
    /// A pixel tile was written to the private subimage.
    SubimagePixelTile,
    /// One block of offsets in a public PV plane has been sampled.
    PvOffsetBatch,
    /// One direction comparison block has matched on the aligned regrid path.
    AlignedDirectionBlock,
    /// One block of Gaussian feather filter pixels has been evaluated.
    FeatherFilterBlock,
    /// One block of Fourier pixels has been combined.
    FeatherCombineBlock,
    /// The staged image and HISTORY are ready for the final cancellation check.
    BeforePublication,
    /// The final cancellation check accepted publication.
    PublicationAccepted,
}

type Observer = Rc<dyn Fn(Checkpoint)>;

thread_local! {
    static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

/// Observe the test invocation's completed work on this thread.
pub fn with_observer<T>(observer: impl Fn(Checkpoint) + 'static, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Observer>);
    impl Drop for Restore {
        fn drop(&mut self) {
            OBSERVER.replace(self.0.take());
        }
    }
    let observer: Observer = Rc::new(observer);
    let _restore = Restore(OBSERVER.replace(Some(Rc::clone(&observer))));
    run()
}

pub(crate) fn observe(checkpoint: Checkpoint) {
    OBSERVER.with_borrow(|observer| {
        if let Some(observer) = observer {
            observer(checkpoint);
        }
    });
}
