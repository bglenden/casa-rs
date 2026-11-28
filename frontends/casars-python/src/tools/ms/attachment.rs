// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cell::RefCell;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use pyo3::PyResult;

use super::{AttachedMs, runtime_error};

const SPLIT_BUSY: &str = "ms tool is busy with a timed split";

#[derive(Default)]
pub(super) struct Attachment(Mutex<Option<AttachedMs>>);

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
    pub(super) fn lock(&self) -> Result<MutexGuard<'_, Option<AttachedMs>>, String> {
        if self.on_split_caller(|_| ()).is_some() {
            return self.0.try_lock().map_err(|_| SPLIT_BUSY.to_owned());
        }
        self.0.lock().map_err(|error| error.to_string())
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
