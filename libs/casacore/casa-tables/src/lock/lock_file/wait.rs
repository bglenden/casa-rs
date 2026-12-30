// SPDX-License-Identifier: LGPL-3.0-or-later
//! Interruptible lock acquisition and request-list cleanup for `LockFile`.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{
    Acquisition, DelegatedTableWrite, LockFile, LockOutcome, LockType, NRREQID, SIZEINT, SIZEREQID,
    SharedLockFd, WAIT_REPORT_INTERVAL, delegated_write, fsync_fd, lock_name, read_up_to_at,
    write_all_at,
};

pub(super) struct RequestIdGuard {
    shared: Arc<SharedLockFd>,
    pid: i32,
    active: bool,
}

impl RequestIdGuard {
    pub(super) fn register(lock: &LockFile) -> Self {
        let active = lock.add_to_list && lock.shared.writable && lock.add_request_id().is_ok();
        Self {
            shared: Arc::clone(&lock.shared),
            pid: lock.pid,
            active,
        }
    }
}

impl Drop for RequestIdGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = remove_request_id_from_fd(&self.shared, self.pid);
        }
    }
}

/// Remove `pid` from the request list at the head of `shared.fd`.
pub(super) fn remove_request_id_from_fd(shared: &SharedLockFd, target_pid: i32) -> io::Result<()> {
    let _guard = shared.state();
    let fd = shared.fd;
    let mut header = [0u8; SIZEREQID];
    let n = read_up_to_at(fd, &mut header, 0)?;
    if n < SIZEINT {
        return Ok(());
    }

    let count =
        i32::from_be_bytes(header[0..4].try_into().unwrap()).clamp(0, NRREQID as i32) as usize;
    if count == 0 {
        return Ok(());
    }

    let mut found = false;
    for i in 0..count {
        let pid_offset = (1 + 2 * i) * SIZEINT;
        let pid = i32::from_be_bytes(header[pid_offset..pid_offset + 4].try_into().unwrap());
        if pid == target_pid {
            let remaining = count - i - 1;
            if remaining > 0 {
                let src_start = (1 + 2 * (i + 1)) * SIZEINT;
                let len = remaining * 2 * SIZEINT;
                header.copy_within(src_start..src_start + len, pid_offset);
            }
            let last_offset = (1 + 2 * (count - 1)) * SIZEINT;
            header[last_offset..last_offset + 2 * SIZEINT].fill(0);
            found = true;
            break;
        }
    }

    if found {
        let new_count = (count - 1) as i32;
        header[0..4].copy_from_slice(&new_count.to_be_bytes());
        write_all_at(fd, &header, 0)?;
        fsync_fd(fd)?;
    }

    Ok(())
}

fn cancelled_error(lock_type: LockType) -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        format!(
            "task cancelled while acquiring table {} lock",
            lock_name(lock_type)
        ),
    )
}

impl LockFile {
    /// Wait for `lock_type` under `reservations` while polling `cancelled`,
    /// registering this process's PID in `table.lock`'s request list while
    /// waiting so casacore `AutoLocking` holders release on inspection.
    pub(in crate::lock) fn acquire_with_reservation_interruptibly(
        &mut self,
        lock_type: LockType,
        reservations: Option<&[DelegatedTableWrite]>,
        cancelled: &dyn Fn() -> bool,
        on_contention: impl FnOnce(&Self),
    ) -> io::Result<LockOutcome> {
        if cancelled() {
            return Err(cancelled_error(lock_type));
        }

        let shared = Arc::clone(&self.shared);
        let _acquisition = {
            let mut state = shared.state();
            if !delegated_write::permits(state.delegated_write, self, reservations) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "a task provider is using this table",
                ));
            }
            state.acquisitions += 1;
            Acquisition(&shared)
        };

        let mut outcome = self.try_acquire(lock_type)?;
        if outcome == LockOutcome::HeldByAnotherProcess {
            on_contention(self);
            let table = self.path.parent().unwrap_or(&self.path).to_path_buf();
            let lock = lock_name(lock_type);
            tracing::warn!(
                table = %table.display(),
                lock,
                "table {} is locked by another process; waiting for the {lock} lock",
                table.display()
            );
            let request_guard = RequestIdGuard::register(self);
            let started = Instant::now();
            let mut last_report = Instant::now();
            while outcome == LockOutcome::HeldByAnotherProcess && !cancelled() {
                std::thread::sleep(Duration::from_millis(50));
                if last_report.elapsed() >= WAIT_REPORT_INTERVAL {
                    let waited_s = started.elapsed().as_secs_f64();
                    tracing::info!(
                        table = %table.display(),
                        lock,
                        waited_s,
                        "still waiting for the {lock} lock on table {} after {waited_s:.0} s",
                        table.display()
                    );
                    last_report = Instant::now();
                }
                if !cancelled() {
                    outcome = self.try_acquire(lock_type)?;
                }
            }
            drop(request_guard);
            if outcome.is_acquired() && !cancelled() {
                let waited_s = started.elapsed().as_secs_f64();
                tracing::info!(
                    table = %table.display(),
                    lock,
                    waited_s,
                    "acquired the {lock} lock on table {} after waiting {waited_s:.1} s",
                    table.display()
                );
            }
        }

        self.last_inspect = Instant::now();
        self.inspect_count = 0;

        if cancelled() {
            if outcome.is_acquired() {
                let _ = self.release();
            }
            return Err(cancelled_error(lock_type));
        }

        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::{Duration, Instant};

    use tempfile::TempDir;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use super::*;
    use crate::{TableError, TableWriteLock};

    const HOLD_LOCK_DIR_ENV: &str = "CASA_RS_TEST_HOLD_WRITE_LOCK_DIR";
    const HOLD_LOCK_READY_ENV: &str = "CASA_RS_TEST_HOLD_WRITE_LOCK_READY";
    const HOLD_LOCK_RELEASE_ENV: &str = "CASA_RS_TEST_HOLD_WRITE_LOCK_RELEASE";

    #[derive(Default)]
    struct LogCapture {
        messages: Mutex<Vec<String>>,
    }

    impl LogCapture {
        fn snapshot(&self) -> Vec<String> {
            self.messages
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    struct MessageVisitor<'a>(&'a mut Option<String>);

    impl Visit for MessageVisitor<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                *self.0 = Some(format!("{value:?}"));
            }
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "message" {
                *self.0 = Some(value.to_string());
            }
        }
    }

    struct CaptureSubscriber(Arc<LogCapture>);

    impl Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, _values: &Record<'_>) {}

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut message = None;
            event.record(&mut MessageVisitor(&mut message));
            if let Some(message) = message {
                self.0
                    .messages
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(message);
            }
        }

        fn enter(&self, _span: &Id) {}

        fn exit(&self, _span: &Id) {}
    }

    fn wait_for_file(path: &Path, timeout: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if path.exists() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn hold_write_lock_for_parent() {
        let Some(dir) = std::env::var_os(HOLD_LOCK_DIR_ENV) else {
            return;
        };
        let ready = std::env::var_os(HOLD_LOCK_READY_ENV).expect("ready path");
        let release = std::env::var_os(HOLD_LOCK_RELEASE_ENV).expect("release path");

        let mut lock = LockFile::create_or_open(Path::new(&dir), false, 5.0, false).unwrap();
        assert!(lock.acquire(LockType::Write, 1).unwrap().is_acquired());
        std::fs::write(&ready, b"held").unwrap();
        let release = Path::new(&release);
        if wait_for_file(release, Duration::from_secs(15))
            && std::fs::read(release).unwrap() == b"publish"
        {
            let sync = super::super::SyncData {
                nrrow: 1,
                nrcolumn: 1,
                modify_counter: 1,
                table_change_counter: 1,
                data_man_change_counters: vec![1],
            };
            lock.write_sync_data(&sync).unwrap();
        }
        let _ = lock.release();
    }

    fn spawn_write_lock_holder(dir: &Path, ready: &Path, release: &Path) -> std::process::Child {
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "lock::lock_file::wait::tests::hold_write_lock_for_parent",
            ])
            .env(HOLD_LOCK_DIR_ENV, dir)
            .env(HOLD_LOCK_READY_ENV, ready)
            .env(HOLD_LOCK_RELEASE_ENV, release)
            .spawn()
            .expect("spawn lock holder child");
        assert!(
            wait_for_file(ready, Duration::from_secs(10)),
            "child did not acquire write lock in time"
        );
        child
    }

    #[test]
    fn default_open_waits_for_a_cross_process_writer() {
        use crate::{ColumnSchema, Table, TableOptions, TableSchema};

        let tmp = TempDir::new().unwrap();
        let table_dir = tmp.path().join("table");
        let options = TableOptions::new(&table_dir);
        let schema = TableSchema::new(vec![ColumnSchema::scalar(
            "ID",
            casa_core::PrimitiveType::Int32,
        )])
        .unwrap();
        Table::with_schema(schema).save(options.clone()).unwrap();
        let ready = tmp.path().join("ready");
        let release = tmp.path().join("release");
        let mut child = spawn_write_lock_holder(&table_dir, &ready, &release);
        let watcher = LockFile::create_or_open(&table_dir, false, 5.0, false).unwrap();

        let (table, queued) = std::thread::scope(|scope| {
            let observed = scope.spawn(|| {
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut queued = false;
                while Instant::now() < deadline {
                    if watcher.read_request_count().unwrap_or(0) > 0 {
                        queued = true;
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                std::fs::write(&release, b"go").unwrap();
                queued
            });
            let table = Table::open(options).unwrap();
            (table, observed.join().unwrap())
        });
        assert!(child.wait().unwrap().success());
        assert!(queued, "the default open never registered as a waiter");
        assert!(table.has_lock(LockType::Read));
        assert_eq!(watcher.read_request_count().unwrap(), 0);
    }

    #[test]
    fn default_open_waits_for_cross_process_writer_when_control_file_is_temporarily_absent() {
        use crate::{ColumnSchema, Table, TableOptions, TableSchema};
        use casa_core::{RecordField, RecordValue, ScalarValue, Value};

        let tmp = TempDir::new().unwrap();
        let table_dir = tmp.path().join("table");
        let options = TableOptions::new(&table_dir);
        let schema = TableSchema::new(vec![ColumnSchema::scalar(
            "ID",
            casa_core::PrimitiveType::Int32,
        )])
        .unwrap();
        let mut initial = Table::with_schema(schema);
        initial
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        initial.save(options.clone()).unwrap();

        let ready = tmp.path().join("ready");
        let release = tmp.path().join("release");
        let mut child = spawn_write_lock_holder(&table_dir, &ready, &release);
        let control = table_dir.join("table.dat");
        let backup = table_dir.join("table.dat.bak");
        std::fs::rename(&control, &backup).unwrap();
        let watcher = LockFile::create_or_open(&table_dir, false, 5.0, false).unwrap();

        let (table, queued) = std::thread::scope(|scope| {
            let observed = scope.spawn(|| {
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut queued = false;
                while Instant::now() < deadline {
                    if watcher.read_request_count().unwrap_or(0) > 0 {
                        queued = true;
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                std::fs::rename(&backup, &control).unwrap();
                std::fs::write(&release, b"go").unwrap();
                queued
            });
            let table = Table::open(options).unwrap();
            (table, observed.join().unwrap())
        });
        assert!(child.wait().unwrap().success());
        assert!(queued, "the default open never registered as a waiter");
        assert!(table.has_lock(LockType::Read));
        assert_eq!(table.row_count(), 1);
    }

    #[test]
    fn interruptible_write_lock_registers_request_id_and_removes_on_cancel() {
        let _guard = crate::tracing_test_lock();
        let tmp = TempDir::new().unwrap();
        let table_dir = tmp.path().join("table");
        std::fs::create_dir_all(&table_dir).unwrap();
        drop(LockFile::create_or_open(&table_dir, true, 5.0, false).unwrap());

        let ready = tmp.path().join("ready");
        let release = tmp.path().join("release");
        let mut child = spawn_write_lock_holder(&table_dir, &ready, &release);

        let reservation = DelegatedTableWrite::acquire(&table_dir).unwrap();
        let reservations: Arc<[DelegatedTableWrite]> = Arc::from(vec![reservation]);
        let watcher = LockFile::create_or_open(&table_dir, false, 5.0, false).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));

        let saw_request = std::thread::scope(|scope| {
            let cancelled_flag = Arc::clone(&cancelled);
            let watcher_ref = &watcher;
            let cancel_watcher = scope.spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(10);
                while Instant::now() < deadline {
                    if watcher_ref.read_request_count().unwrap_or(0) >= 1 {
                        cancelled_flag.store(true, Ordering::Release);
                        return true;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                cancelled_flag.store(true, Ordering::Release);
                false
            });

            let capture = Arc::new(LogCapture::default());
            let result =
                tracing::subscriber::with_default(CaptureSubscriber(Arc::clone(&capture)), || {
                    TableWriteLock::acquire_reserved_interruptibly(
                        &table_dir,
                        &reservations,
                        &|| cancelled.load(Ordering::Acquire),
                    )
                });

            let saw_request = cancel_watcher.join().unwrap();
            assert!(
                matches!(result, Err(TableError::LockIo { .. })),
                "expected TableError::LockIo on cancel, got {result:?}"
            );
            let messages = capture.snapshot();
            assert!(
                messages
                    .iter()
                    .any(|m| m.contains("waiting for the write lock")),
                "expected wait warning in logs, got {messages:?}"
            );
            saw_request
        });

        assert!(saw_request, "waiter never wrote PID into request list");
        assert_eq!(
            watcher.read_request_count().unwrap(),
            0,
            "PID must be removed from request list after cancellation"
        );

        drop(watcher);
        drop(reservations);
        std::fs::write(&release, b"go").unwrap();
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn interruptible_write_lock_logs_under_thread_local_subscriber_and_acquires() {
        let _guard = crate::tracing_test_lock();
        let tmp = TempDir::new().unwrap();
        let table_dir = tmp.path().join("table");
        std::fs::create_dir_all(&table_dir).unwrap();
        drop(LockFile::create_or_open(&table_dir, true, 5.0, false).unwrap());

        let ready = tmp.path().join("ready");
        let release = tmp.path().join("release");
        let mut child = spawn_write_lock_holder(&table_dir, &ready, &release);

        let reservation = DelegatedTableWrite::acquire(&table_dir).unwrap();
        let reservations: Arc<[DelegatedTableWrite]> = Arc::from(vec![reservation]);
        let watcher = LockFile::create_or_open(&table_dir, false, 5.0, false).unwrap();

        let capture = Arc::new(LogCapture::default());
        let lock = std::thread::scope(|scope| {
            let watcher_ref = &watcher;
            let release_path = release.as_path();
            let releaser = scope.spawn(move || {
                let deadline = Instant::now() + Duration::from_secs(10);
                while Instant::now() < deadline {
                    if watcher_ref.read_request_count().unwrap_or(0) >= 1 {
                        std::fs::write(release_path, b"go").unwrap();
                        return true;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                std::fs::write(release_path, b"go").unwrap();
                false
            });

            let lock =
                tracing::subscriber::with_default(CaptureSubscriber(Arc::clone(&capture)), || {
                    TableWriteLock::acquire_reserved_interruptibly(
                        &table_dir,
                        &reservations,
                        &|| false,
                    )
                });
            assert!(releaser.join().unwrap());
            lock.unwrap()
        });

        assert_eq!(watcher.read_request_count().unwrap(), 0);
        let messages = capture.snapshot();
        assert!(
            messages
                .iter()
                .any(|m| m.contains("waiting for the write lock")),
            "expected wait warning, got {messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("acquired the write lock")),
            "expected acquired log, got {messages:?}"
        );

        lock.release().unwrap();
        drop(watcher);
        drop(reservations);
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn interruptible_write_lock_refuses_generation_published_by_foreign_writer() {
        let _guard = crate::tracing_test_lock();
        let tmp = TempDir::new().unwrap();
        let table_dir = tmp.path().join("table");
        std::fs::create_dir_all(&table_dir).unwrap();
        drop(LockFile::create_or_open(&table_dir, true, 5.0, false).unwrap());
        let ready = tmp.path().join("ready");
        let release = tmp.path().join("release");
        let mut writer = spawn_write_lock_holder(&table_dir, &ready, &release);

        let result = TableWriteLock::acquire_interruptibly(&table_dir, &|| {
            // This callback first runs after the waiter has observed contention
            // and sampled the publication counter. Release the lock with a write.
            if !release.exists() {
                let pending = release.with_extension("pending");
                std::fs::write(&pending, b"publish").unwrap();
                std::fs::rename(pending, &release).unwrap();
            }
            false
        });
        assert!(writer.wait().unwrap().success());
        assert!(
            matches!(result, Err(TableError::LockFailed { message, .. }) if message.contains("wrote the table while this writer waited"))
        );

        let retried = TableWriteLock::acquire_interruptibly(&table_dir, &|| false).unwrap();
        assert_eq!(retried.modify_counter().unwrap(), Some(1));
        retried.release().unwrap();
    }

    #[test]
    fn wait_report_thread_receives_thread_local_dispatcher() {
        let _guard = crate::tracing_test_lock();
        let capture = Arc::new(LogCapture::default());
        tracing::subscriber::with_default(CaptureSubscriber(Arc::clone(&capture)), || {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            let (stop, stopped) = std::sync::mpsc::channel::<()>();
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    tracing::dispatcher::with_default(&dispatch, move || {
                        if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                            stopped.recv_timeout(Duration::from_millis(5))
                        {
                            tracing::info!(
                                "still waiting for the write lock on table test after 0 s"
                            );
                        }
                    });
                });
                std::thread::sleep(Duration::from_millis(30));
                drop(stop);
            });
        });

        let messages = capture.snapshot();
        assert!(
            messages
                .iter()
                .any(|m| m.contains("still waiting for the write lock")),
            "expected thread-local subscriber to receive spawned thread log, got {messages:?}"
        );
    }
}
