// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

#[cfg(unix)]
use casa_ms::observation_io::{Msv4SummarySource, ObservationError};
use pyo3::{PyErr, PyResult, exceptions::PyNotImplementedError};

use super::{AttachedMs, runtime_error};

const SPLIT_BUSY: &str = "ms tool is busy with a timed split";

#[derive(Default)]
pub(super) struct Attachment(Mutex<AttachmentState>);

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
pub(super) fn msv4_error(error: ObservationError) -> PyErr {
    match error {
        ObservationError::Unsupported { what } => unsupported_msv4(what),
        ObservationError::InvalidRequest { reason } => unsupported_msv4(&reason),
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
            return self.0.try_lock().map_err(|_| runtime_error(SPLIT_BUSY));
        }
        self.0.lock().map_err(runtime_error)
    }

    pub(super) fn lock(&self) -> PyResult<NativeAttachment<'_>> {
        let state = self.lock_state()?;
        match &*state {
            AttachmentState::Native(_) => Ok(NativeAttachment(state)),
            #[cfg(unix)]
            AttachmentState::Msv4 { .. } => Err(unsupported_msv4(
                "This ms operation (only the unselected summary and basic attachment methods are available)",
            )),
        }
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
