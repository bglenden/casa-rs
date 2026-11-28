// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in lock-free observation of immath calculation and publication.

use std::cell::RefCell;
use std::rc::Rc;

/// An immath checkpoint on the native task worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    /// A compiled expression tile completed.
    Expression(casa_images::image_expr_test_hooks::Checkpoint),
    /// A paged input tile was converted to the requested pixel type.
    ConversionTile,
    /// A polarization tile's kernel completed.
    PolarizationTile,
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
    casa_images::image_expr_test_hooks::with_observer(
        move |checkpoint| observer(Checkpoint::Expression(checkpoint)),
        run,
    )
}

pub use casa_images::image_expr_test_hooks::Checkpoint as ExpressionCheckpoint;

pub(crate) fn active() -> bool {
    OBSERVER.with_borrow(Option::is_some)
}

pub(crate) fn observe(checkpoint: Checkpoint) {
    OBSERVER.with_borrow(|observer| {
        if let Some(observer) = observer {
            observer(checkpoint);
        }
    });
}
