// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

#[cfg(unix)]
use casa_ms::observation_io::{Msv4SummarySource, ObservationError};
use pyo3::{PyErr, PyResult, exceptions::PyNotImplementedError};

use super::{AttachedMs, runtime_error};

const SPLIT_BUSY: &str = "ms tool is busy with a timed split";

#[derive(Default)]
pub(super) struct Attachment {
    state: Mutex<AttachmentState>,
    // History's empty defaults must not wait for the attachment if called
    // reentrantly during a timed split. Only a no-op may use this bit.
    #[cfg(unix)]
    msv4: AtomicBool,
}

#[cfg_attr(
    unix,
    expect(
        clippy::large_enum_variant,
        reason = "keep the native attachment inline as before and box the MSv4 reader"
    )
)]
pub(super) enum AttachmentState {
    Native(Option<AttachedMs>),
    #[cfg(unix)]
    Msv4 {
        name: PathBuf,
        reader: Box<Msv4SummarySource>,
        state: Box<super::msv4::Msv4SelectionState>,
    },
}

impl Default for AttachmentState {
    fn default() -> Self {
        Self::Native(None)
    }
}

/// The native guard can replace or detach its MSv2 value without gaining
/// access to a different attachment format.
pub(super) struct NativeAttachment<'a>(MutexGuard<'a, AttachmentState>);

impl Deref for NativeAttachment<'_> {
    type Target = Option<AttachedMs>;

    fn deref(&self) -> &Self::Target {
        match &*self.0 {
            AttachmentState::Native(attached) => attached,
            #[cfg(unix)]
            AttachmentState::Msv4 { .. } => unreachable!("the native guard checks its variant"),
        }
    }
}

impl DerefMut for NativeAttachment<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match &mut *self.0 {
            AttachmentState::Native(attached) => attached,
            #[cfg(unix)]
            AttachmentState::Msv4 { .. } => unreachable!("the native guard checks its variant"),
        }
    }
}

pub(super) fn unsupported_msv4(what: &str) -> PyErr {
    PyNotImplementedError::new_err(format!(
        "{what} is not yet supported for MSv4 ms attachments (#1055)"
    ))
}

#[cfg(unix)]
fn native_only_error() -> PyErr {
    unsupported_msv4(
        "This ms operation (the attachment supports metadata, the unselected summary, and basic attachment methods)",
    )
}

#[cfg(unix)]
pub(super) fn msv4_error(error: ObservationError) -> PyErr {
    match error {
        ObservationError::Unsupported { what } => unsupported_msv4(what),
        ObservationError::InvalidRequest { reason } => runtime_error(reason),
        error => runtime_error(error),
    }
}

/// A timed split holds the attachment on its worker. Python signal callbacks
/// running on the caller may read its captured name and must never wait for it.
struct SplitCaller {
    attachment: *const Attachment,
    name: Arc<OnceLock<String>>,
}

thread_local! {
    static CALLERS: RefCell<Vec<SplitCaller>> = const { RefCell::new(Vec::new()) };
}

struct RestoreCaller;

impl Drop for RestoreCaller {
    fn drop(&mut self) {
        CALLERS.with_borrow_mut(|callers| callers.pop());
    }
}

impl Attachment {
    pub(super) fn lock_state(&self) -> PyResult<MutexGuard<'_, AttachmentState>> {
        if self.on_split_caller(|_| ()).is_some() {
            return self.state.try_lock().map_err(|_| runtime_error(SPLIT_BUSY));
        }
        self.state.lock().map_err(runtime_error)
    }

    pub(super) fn lock(&self) -> PyResult<NativeAttachment<'_>> {
        let state = self.lock_state()?;
        match &*state {
            AttachmentState::Native(_) => Ok(NativeAttachment(state)),
            #[cfg(unix)]
            AttachmentState::Msv4 { .. } => Err(native_only_error()),
        }
    }

    pub(super) fn reopen(&self, open: impl FnOnce() -> PyResult<AttachmentState>) -> PyResult<()> {
        let mut state = self.lock_state()?;
        self.replace(&mut state, AttachmentState::default());
        let next = open()?;
        self.replace(&mut state, next);
        Ok(())
    }

    pub(super) fn close(&self) -> PyResult<bool> {
        let mut state = self.lock_state()?;
        let previous = self.replace(&mut state, AttachmentState::default());
        Ok(match previous {
            AttachmentState::Native(ms) => ms.is_some(),
            #[cfg(unix)]
            AttachmentState::Msv4 { .. } => true,
        })
    }

    fn replace(&self, state: &mut AttachmentState, next: AttachmentState) -> AttachmentState {
        let previous = std::mem::replace(state, next);
        #[cfg(unix)]
        self.msv4.store(
            matches!(state, AttachmentState::Msv4 { .. }),
            Ordering::Release,
        );
        previous
    }

    pub(super) fn native_noop(&self) -> PyResult<bool> {
        #[cfg(unix)]
        if self.msv4.load(Ordering::Acquire) {
            return Err(native_only_error());
        }
        Ok(false)
    }

    pub(super) fn split_name(&self) -> Option<String> {
        self.on_split_caller(|name| name.get().cloned()).flatten()
    }

    pub(super) fn with_split<T>(
        &self,
        run: impl FnOnce(Arc<OnceLock<String>>) -> PyResult<T>,
    ) -> PyResult<T> {
        if self.on_split_caller(|_| ()).is_some() {
            return Err(runtime_error(SPLIT_BUSY));
        }
        let name = Arc::new(OnceLock::new());
        CALLERS.with_borrow_mut(|callers| {
            callers.push(SplitCaller {
                attachment: self,
                name: Arc::clone(&name),
            });
        });
        let _restore = RestoreCaller;
        run(name)
    }

    fn on_split_caller<T>(&self, read: impl FnOnce(&OnceLock<String>) -> T) -> Option<T> {
        CALLERS.with_borrow(|callers| {
            callers
                .iter()
                .find(|caller| std::ptr::eq(caller.attachment, self))
                .map(|caller| read(&caller.name))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Attachment;

    #[test]
    fn native_noop_does_not_wait_on_a_timed_split() {
        let attachment = Attachment::default();
        let _worker = attachment.lock_state().expect("worker owns attachment");
        attachment
            .with_split(|_| {
                assert!(!attachment.native_noop()?);
                Ok(())
            })
            .expect("the empty native operation is reentrant");
    }
}
