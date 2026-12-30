// SPDX-License-Identifier: LGPL-3.0-or-later
//! casacore's table write lock, held across one in-place change.

use std::path::{Path, PathBuf};

#[cfg(unix)]
use super::lock_file::path_key;
#[cfg(unix)]
use super::{DelegatedTableWrite, LockFile, LockOptions, LockType, SyncData};
use crate::TableError;
#[cfg(not(unix))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(unix)]
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicU32, AtomicU64, Ordering},
};

static NEXT_WRITE_LOCK_ID: AtomicU64 = AtomicU64::new(1);

/// Casacore's in-use marker for an open table that acquires access locks
/// separately for its I/O.
pub struct TableUseLock {
    #[cfg(unix)]
    _lock_file: Option<LockFile>,
    #[cfg(unix)]
    directory: std::fs::File,
}

impl TableUseLock {
    /// Mark the table open for other processes until this guard is dropped.
    ///
    /// # Errors
    /// Returns an error if the table cannot be opened or a writer holds an
    /// access lock while this handle attaches.
    pub fn acquire(path: &Path) -> Result<Self, TableError> {
        Self::open(path, false, 1, false)
    }

    /// Marks the table open, waiting if another process holds its write lock.
    ///
    /// Like an automatic casacore open, a wait registers this process in
    /// the table's request list. The temporary read lock is released after
    /// the in-use marker is established.
    pub fn acquire_waiting(path: &Path) -> Result<Self, TableError> {
        Self::open(path, false, 0, false)
    }

    /// Mark a read-only attachment as open, waiting for a current writer.
    ///
    /// # Errors
    /// Returns an error for an unreadable table or a failed lock request.
    pub fn acquire_waiting_readonly(path: &Path) -> Result<Self, TableError> {
        Self::open(path, true, 0, false)
    }

    /// Mark a read-only attachment as open where locking is available.
    /// A read-only directory without a lock file can still be read. The
    /// guard retains the directory identity even when it cannot mark it open.
    ///
    /// # Errors
    /// Returns an error for an unreadable table or a conflicting writer.
    pub fn acquire_readonly(path: &Path) -> Result<Self, TableError> {
        Self::open(path, true, 1, false)
    }

    /// Keep a casacore read lock while a cached table identity is in use.
    /// This opens the lock and directory only, without reading table cells
    /// or descriptors. A read-only table with no lock file can be held
    /// by directory identity, as with [`Self::acquire_readonly`].
    ///
    /// # Errors
    /// A writer holds the table or its directory or lock cannot be read.
    pub fn hold_read(path: &Path) -> Result<Self, TableError> {
        Self::open(path, true, 1, true)
    }

    pub(crate) fn hold_read_waiting(path: &Path) -> Result<Self, TableError> {
        Self::open(path, true, 0, true)
    }

    /// The modification counter of the table held by this guard.
    ///
    /// # Errors
    /// The lock file's synchronization state cannot be read.
    pub fn modify_counter(&self, path: &Path) -> Result<Option<u32>, TableError> {
        #[cfg(unix)]
        if let Some(lock) = &self._lock_file {
            return lock
                .read_sync_data()
                .map(|sync| sync.map(|sync| sync.modify_counter))
                .map_err(|error| TableError::LockIo {
                    path: path.display().to_string(),
                    message: error.to_string(),
                });
        }
        #[cfg(not(unix))]
        let _ = path;
        Ok(None)
    }

    /// Whether a read-only directory has no lock file to join.
    pub fn readonly_without_lock_file(path: &Path) -> bool {
        let missing = path
            .join("table.lock")
            .symlink_metadata()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        missing
            && crate::publication::check_write_access(path).is_err_and(|error| {
                matches!(
                    error.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
                )
            })
    }

    fn open(
        path: &Path,
        readonly: bool,
        attempts: u32,
        hold_read: bool,
    ) -> Result<Self, TableError> {
        #[cfg(unix)]
        {
            let lock_io = |error: std::io::Error| TableError::LockIo {
                path: path.display().to_string(),
                message: error.to_string(),
            };
            let directory = std::fs::File::open(path).map_err(lock_io)?;
            let lock_file_missing = || {
                path.join(super::LOCK_FILE_NAME)
                    .symlink_metadata()
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            };
            let mut lock_file = match LockFile::create_or_open(
                path,
                false,
                LockOptions::default().inspection_interval,
                false,
            ) {
                Ok(lock_file) => lock_file,
                Err(error)
                    if readonly
                        && matches!(
                            error.kind(),
                            std::io::ErrorKind::PermissionDenied
                                | std::io::ErrorKind::ReadOnlyFilesystem
                        )
                        && lock_file_missing() =>
                {
                    return Ok(Self {
                        _lock_file: None,
                        directory,
                    });
                }
                Err(error) => return Err(lock_io(error)),
            };
            let outcome = lock_file
                .acquire(LockType::Read, attempts)
                .map_err(lock_io)?;
            if !outcome.is_acquired() {
                return Err(TableError::LockFailed {
                    path: path.display().to_string(),
                    message: outcome.refusal(LockType::Read, attempts),
                });
            }
            if !hold_read {
                lock_file.release().map_err(lock_io)?;
            }
            let guard = Self {
                _lock_file: Some(lock_file),
                directory,
            };
            if !guard.matches_directory(path) {
                return Err(TableError::LockFailed {
                    path: path.display().to_string(),
                    message: "table directory was replaced".into(),
                });
            }
            Ok(guard)
        }
        #[cfg(not(unix))]
        {
            let _ = (path, readonly, attempts, hold_read);
            Ok(Self {})
        }
    }

    /// Check whether the table's original directory is still at `path`.
    pub fn matches_directory(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|current| self.matches_directory_metadata(&current))
    }

    /// Check a directory entry captured without following symbolic links.
    pub fn matches_directory_metadata(&self, current: &std::fs::Metadata) -> bool {
        if !current.is_dir() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            self.directory
                .metadata()
                .is_ok_and(|old| old.dev() == current.dev() && old.ino() == current.ino())
        }
        #[cfg(not(unix))]
        {
            true
        }
    }
}

/// casacore's table write lock, held for one in-place change of a table on
/// disk.
///
/// An in-place writer takes this lock before it changes a table and holds it
/// until the change is complete or abandoned, as casacore holds a table's
/// write lock while it writes. The lock is casacore's own: the `fcntl` write
/// lock on byte 0 of the table's `table.lock`. It therefore excludes casacore
/// processes, other casa-rs processes, and every other writer on the table in
/// this process (in-process read handles may coexist and synchronize via the
/// published modify counter).
///
/// A lock another process holds, read or write, is waited for as casacore
/// waits (see [`acquire`](Self::acquire)): the waiter adds its process id to
/// the request list in `table.lock`, so a casacore process holding the table
/// open with `AutoLocking` releases its lock at its next inspection.
/// casacore throttles inspections (`LockFile::inspect` looks at the request
/// list only after 25 table accesses and the inspection interval), so a
/// lightly used holder may keep its lock until it closes the table. A
/// casa-rs process does not yet release a lock on request, so a waiter waits
/// for it to finish ([#694](https://github.com/bglenden/casa-rs/issues/694)).
/// A write lock
/// held by another handle in this process is never waited for, because that
/// handle may belong to the waiting thread: it is refused at once.
///
/// Releasing the lock after [`record_write`](Self::record_write) records the
/// change in the lock file's sync data (`TableSyncData`), as casacore does
/// when it releases a write lock, so a process holding the table open
/// re-reads it when it next takes a lock. The sync data describes the table
/// as persisted when the lock is released. Dropping the guard releases it
/// the same way: rows written before an interruption stay written, as after
/// an interrupted casacore write, and are announced.
///
/// The guard works on the table directory, not on a [`Table`](crate::Table)
/// handle, so it can be held across calls that each borrow the handle. It is
/// used with [`open_table`](Self::open_table) and with write operations
/// that take this guard explicitly. An independent automatic write is
/// refused while this guard is held in the same process.
///
/// On a file system without lock support (`fcntl` refused with `ENOLCK`, or
/// `ENOTSUP` as on macOS SMB mounts) the lock counts as acquired, with one
/// warning per lock file, as casacore does for `ENOLCK`: other handles in this
/// process are still refused, other processes are not excluded. On platforms
/// without `fcntl` locking the guard holds nothing.
///
/// # C++ equivalent
///
/// `Table::lock(FileLocker::Write, nattempts)` and `Table::unlock()` on a
/// table opened with `TableLock::UserLocking`.
pub struct TableWriteLock {
    path: PathBuf,
    lock_id: u64,
    write_epoch: u64,
    #[cfg(unix)]
    directory_key: (u64, u64),
    #[cfg(unix)]
    lock_file: Option<LockFile>,
    #[cfg(unix)]
    reservations: Option<Arc<[DelegatedTableWrite]>>,
    /// Whether a write was recorded; releasing then publishes it.
    #[cfg_attr(not(unix), allow(dead_code))]
    written: bool,
    #[cfg(unix)]
    publication: Box<WritePublication>,
}

#[cfg(unix)]
struct WritePublication {
    /// A descriptor baseline for the current unpublished write period.
    descriptor_before_write: Option<Vec<u8>>,
    /// Parsed shape of `descriptor_before_write`, when known.
    cached_shape: Mutex<Option<PersistedShape>>,
    observer: Mutex<PublicationObserver>,
}

#[cfg(unix)]
#[derive(Default)]
enum PublicationObserver {
    #[default]
    None,
    One(Weak<AtomicU32>),
    Multiple,
}

pub(crate) struct WriteSyncCheckpoint {
    written: bool,
    #[cfg(unix)]
    sync: Option<SyncData>,
    #[cfg(unix)]
    descriptor_before_write: Option<Vec<u8>>,
    #[cfg(unix)]
    cached_shape: Option<PersistedShape>,
}

impl TableWriteLock {
    /// Inspect the last published modification counter before reading data.
    ///
    /// This call takes no lock. A caller that later acquires a write lock
    /// must compare the captured counter with [`Self::modify_counter`]
    /// before acting on a previously read snapshot.
    ///
    /// # Errors
    /// Returns an error when the lock file's synchronization data cannot
    /// be read.
    pub fn read_modify_counter(table_dir: &Path) -> Result<Option<u32>, TableError> {
        #[cfg(unix)]
        {
            super::read_sync_data_from_table_dir(table_dir)
                .map(|sync| sync.map(|sync| sync.modify_counter))
                .map_err(|error| TableError::LockIo {
                    path: table_dir.display().to_string(),
                    message: error.to_string(),
                })
        }
        #[cfg(not(unix))]
        {
            let _ = table_dir;
            Ok(None)
        }
    }

    /// Whether another process still has the table open, even without a
    /// read or write lock. Check this before removing a locked table.
    pub fn is_multi_used(&self) -> bool {
        #[cfg(unix)]
        {
            self.lock_file.as_ref().is_some_and(LockFile::is_multi_used)
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    /// Whether another handle in this process also holds the table's lock file
    /// open, even without an active read or write lock.
    ///
    /// Pair this with [`Self::is_multi_used`] before deleting or replacing a
    /// locked table, matching casacore's `TableUtil::canDeleteTable` check.
    #[must_use]
    pub fn is_shared_in_process(&self) -> bool {
        #[cfg(unix)]
        {
            self.lock_file
                .as_ref()
                .is_some_and(LockFile::has_other_in_process_handles)
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    /// Take the write lock on the table at `table_dir`.
    ///
    /// `nattempts` has the meaning of [`Table::lock`](crate::Table::lock): 1 tries once without
    /// waiting, more retries once a second, and 0 waits indefinitely for
    /// another process, as casacore's default `AutoLocking` does. While it
    /// waits, this process's id is in the lock file's request list, and the
    /// wait is logged when it starts, every ten seconds and when it ends. An
    /// indefinite wait blocks in the kernel, which refuses it when it would
    /// deadlock with another waiting process. A holder in this process is
    /// never waited for.
    ///
    /// A writer that had to wait checks the lock file's sync data once it
    /// holds the lock. When another process published a write to the table
    /// while it waited, the rows and metadata the caller read beforehand are
    /// stale; casacore would re-read them, which a handle opened without
    /// locking cannot, so the lock is released and the request refused.
    ///
    /// # Errors
    ///
    /// [`TableError::LockFailed`] when another handle in this process holds
    /// the write lock, when another process still holds a conflicting lock
    /// after `nattempts` (never with 0), when waiting would deadlock, or when
    /// another process wrote the table while this writer waited; and
    /// [`TableError::LockIo`] when
    /// `table.lock` cannot be opened or `fcntl` fails for a reason other than
    /// a held lock or missing lock support.
    pub fn acquire(table_dir: impl AsRef<Path>, nattempts: u32) -> Result<Self, TableError> {
        Self::take(
            table_dir.as_ref(),
            nattempts,
            true,
            #[cfg(unix)]
            None,
            #[cfg(unix)]
            None,
        )
    }

    /// Wait interruptibly for the write lock on a table already read by the caller.
    /// Like [`Self::acquire`], refuse stale data if another process published a
    /// write while this caller waited.
    ///
    /// # Errors
    /// As [`Self::acquire`], or a lock I/O error if cancelled. Cancellation
    /// releases any acquired lock.
    #[cfg(unix)]
    pub fn acquire_interruptibly(
        table_dir: &Path,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Self, TableError> {
        Self::take(table_dir, 1, true, None, Some(cancelled))
    }

    /// Take the write lock as [`acquire`](Self::acquire) does, for a writer
    /// that reads the table afresh once it holds it (it reopens the table
    /// under the lock): a write another process published while it waited
    /// is not stale for that writer, so it is not refused.
    ///
    /// # Errors
    ///
    /// As [`acquire`](Self::acquire), except for a write published while
    /// this writer waited.
    pub fn acquire_to_reread(
        table_dir: impl AsRef<Path>,
        nattempts: u32,
    ) -> Result<Self, TableError> {
        Self::take(
            table_dir.as_ref(),
            nattempts,
            false,
            #[cfg(unix)]
            None,
            #[cfg(unix)]
            None,
        )
    }

    /// Take a write lock under this task's local reservations, then reread
    /// the table. The guard retains the reservations until it is released.
    ///
    /// # Errors
    /// As [`Self::acquire_to_reread`]. A different task's reservation
    /// refuses the request even when this process owns the underlying lock.
    #[cfg(unix)]
    pub fn acquire_reserved_to_reread(
        table_dir: &Path,
        nattempts: u32,
        reservations: &Arc<[DelegatedTableWrite]>,
    ) -> Result<Self, TableError> {
        Self::take(
            table_dir,
            nattempts,
            false,
            Some(Arc::clone(reservations)),
            None,
        )
    }

    /// Wait for a write lock under this task's local reservations, then reread
    /// the table. While waiting, poll the supplied cancellation check. The
    /// guard retains the reservations until it is released.
    ///
    /// # Errors
    /// As [`Self::acquire_to_reread`]. A different task's reservation
    /// refuses the request even when this process owns the underlying lock.
    /// Cancellation returns a lock I/O error and releases any acquired lock.
    #[cfg(unix)]
    pub fn acquire_reserved_interruptibly(
        table_dir: &Path,
        reservations: &Arc<[DelegatedTableWrite]>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Self, TableError> {
        Self::take(
            table_dir,
            1,
            false,
            Some(Arc::clone(reservations)),
            Some(cancelled),
        )
    }

    /// Lock a related table, such as an MS subtable, with the same task
    /// reservations as this guard. The related lock must be released first.
    ///
    /// # Errors
    /// As [`Self::acquire_to_reread`].
    pub fn acquire_related_to_reread(
        &self,
        table_dir: &Path,
        nattempts: u32,
    ) -> Result<Self, TableError> {
        Self::take(
            table_dir,
            nattempts,
            false,
            #[cfg(unix)]
            self.reservations.clone(),
            #[cfg(unix)]
            None,
        )
    }

    fn take(
        table_dir: &Path,
        nattempts: u32,
        refuse_stale: bool,
        #[cfg(unix)] reservations: Option<Arc<[DelegatedTableWrite]>>,
        #[cfg(unix)] cancelled: Option<&dyn Fn() -> bool>,
    ) -> Result<Self, TableError> {
        let path = table_dir.to_path_buf();
        #[cfg(unix)]
        {
            let lock_io = |error: std::io::Error| TableError::LockIo {
                path: path.display().to_string(),
                message: error.to_string(),
            };
            let lock_failed = |message: String| TableError::LockFailed {
                path: path.display().to_string(),
                message,
            };
            let directory_key = path_key(&path)
                .map_err(lock_io)?
                .ok_or_else(|| lock_failed("table directory is missing".into()))?;
            let mut lock_file = LockFile::create_or_open(
                &path,
                false,
                LockOptions::default().inspection_interval,
                false,
            )
            .map_err(lock_io)?;
            let published = (refuse_stale && (cancelled.is_some() || nattempts != 1))
                .then(|| published_modify_counter(&lock_file));
            let mut contended = false;
            let outcome = match cancelled {
                Some(cancelled) => lock_file.acquire_with_reservation_interruptibly(
                    LockType::Write,
                    reservations.as_deref(),
                    cancelled,
                    |_| contended = true,
                ),
                None => lock_file.acquire_with_reservation_observing(
                    LockType::Write,
                    nattempts,
                    reservations.as_deref(),
                    || contended = true,
                ),
            }
            .map_err(lock_io)?;
            if !outcome.is_acquired() {
                return Err(lock_failed(outcome.refusal(LockType::Write, nattempts)));
            }
            if contended
                && let Some(before) = published
                && published_modify_counter(&lock_file) != before
            {
                return Err(lock_failed(
                    "another process wrote the table while this writer waited for its \
                     write lock; reopen the table and retry"
                        .into(),
                ));
            }
            if !matches_table_identity(&path, directory_key, &lock_file) {
                return Err(lock_failed("table directory or lock was replaced".into()));
            }
            let descriptor_before_write =
                std::fs::read(path.join(crate::storage::TABLE_CONTROL_FILE)).ok();
            let lock_id = NEXT_WRITE_LOCK_ID.fetch_add(1, Ordering::Relaxed);
            Ok(Self {
                path,
                lock_id,
                write_epoch: 0,
                directory_key,
                lock_file: Some(lock_file),
                reservations,
                written: false,
                publication: Box::new(WritePublication {
                    descriptor_before_write,
                    cached_shape: Mutex::new(None),
                    observer: Mutex::default(),
                }),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (nattempts, refuse_stale);
            let lock_id = NEXT_WRITE_LOCK_ID.fetch_add(1, Ordering::Relaxed);
            Ok(Self {
                path,
                lock_id,
                write_epoch: 0,
                written: false,
            })
        }
    }

    pub(crate) fn lock_id(&self) -> u64 {
        self.lock_id
    }

    pub(crate) fn write_epoch(&self) -> u64 {
        self.write_epoch
    }

    /// The locked table directory.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Check that the current path still names the directory and lock file
    /// captured by this guard.
    #[must_use]
    pub fn matches_table_path(&self, path: &Path) -> bool {
        #[cfg(unix)]
        {
            self.lock_file
                .as_ref()
                .is_some_and(|lock| matches_table_identity(path, self.directory_key, lock))
        }
        #[cfg(not(unix))]
        {
            self.path == path
        }
    }

    /// Open a table while retaining this write guard. For the guarded table,
    /// this opens a snapshot with buffered edits under the caller's existing
    /// lock. Keep the guard alive while using that snapshot for disk I/O.
    /// A related table opens with automatic locking under this task's
    /// reservations, if any.
    ///
    /// # Errors
    /// The guarded table was replaced, the requested table cannot be opened,
    /// or a related table cannot obtain its data lock.
    pub fn open_table(&self, options: crate::TableOptions) -> Result<crate::Table, TableError> {
        #[cfg(unix)]
        {
            let lock_file = self.sync_file()?;
            let is_guarded = options.path() == self.path || self.matches_table_path(options.path());
            if is_guarded {
                let row_hint = lock_file
                    .read_sync_data()
                    .map_err(|error| self.sync_error(error))?
                    .map_or(0, |sync| sync.nrrow);
                let mut table = crate::Table::open_with_sync_row_hint(options, Some(row_hint))?;
                if !self.written {
                    table.stamp_write_lock(self.lock_id, self.write_epoch);
                    if let Some((rows, columns, data_managers)) =
                        table.retained_plain_descriptor_shape()
                    {
                        let shape = PersistedShape {
                            rows,
                            columns,
                            data_managers,
                        };
                        let mut cached = self
                            .publication
                            .cached_shape
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        *cached = Some(shape);
                    }
                }
                return Ok(table);
            }
            crate::Table::open_automatic(options, self.reservations.as_deref())
        }
        #[cfg(not(unix))]
        {
            if self.matches_table_path(options.path()) {
                let mut table = crate::Table::open_without_lock(options)?;
                if !self.written {
                    table.stamp_write_lock(self.lock_id, self.write_epoch);
                }
                return Ok(table);
            }
            crate::Table::open(options)
        }
    }

    /// Follow a directory rename while retaining this table's write lock.
    ///
    /// This updates the path used to publish synchronization data. The
    /// directory and lock inode must still be those this guard captured.
    ///
    /// # Errors
    /// The new path does not name the locked table.
    pub fn follow_directory_rename(&mut self, path: &Path) -> Result<(), TableError> {
        if !self.matches_table_path(path) {
            return Err(TableError::LockFailed {
                path: path.display().to_string(),
                message: "renamed directory does not hold this table lock".into(),
            });
        }
        self.path = path.to_path_buf();
        Ok(())
    }

    /// The modify counter the table's sync data publishes, read now; `None`
    /// when the table has no sync data.
    ///
    /// While this lock is held no other process can publish a write, so a
    /// writer that releases the lock and takes it again later compares two
    /// readings to learn whether another process wrote the table in between.
    ///
    /// # Errors
    ///
    /// [`TableError::LockIo`] when the sync data cannot be read.
    pub fn modify_counter(&self) -> Result<Option<u32>, TableError> {
        #[cfg(unix)]
        {
            let Some(lock_file) = &self.lock_file else {
                return Ok(None);
            };
            lock_file
                .read_sync_data()
                .map(|sync| sync.map(|sync| sync.modify_counter))
                .map_err(|error| TableError::LockIo {
                    path: self.path.display().to_string(),
                    message: error.to_string(),
                })
        }
        #[cfg(not(unix))]
        {
            Ok(None)
        }
    }

    /// Record that the table is, or may be, changed on disk under this lock.
    ///
    /// Call it before writing, so that a write interrupted part way is still
    /// announced. Releasing the lock then publishes the change in the sync
    /// data, describing the table as it is persisted when the lock is
    /// released (see [`release`](Self::release)); a table this writer never
    /// reached is left unrecorded and publishes nothing.
    pub fn record_write(&mut self) {
        self.written = true;
        self.write_epoch = self.write_epoch.wrapping_add(1);
    }

    #[cfg(unix)]
    pub(crate) fn observe_publication(&self, counter: &Arc<AtomicU32>) {
        let new = Arc::downgrade(counter);
        let mut observer = self
            .publication
            .observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*observer {
            PublicationObserver::None => *observer = PublicationObserver::One(new),
            PublicationObserver::One(existing) if !existing.ptr_eq(&new) => {
                // Independent snapshots can each lack the other's writes.
                // Require both to synchronize before publishing again.
                *observer = PublicationObserver::Multiple;
            }
            _ => {}
        }
    }

    #[cfg(unix)]
    fn update_observer(&self, counter: u32) {
        let observer = self
            .publication
            .observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let PublicationObserver::One(observer) = &*observer
            && let Some(observed) = observer.upgrade()
        {
            observed.store(counter, Ordering::Relaxed);
        }
    }

    pub(crate) fn checkpoint_sync(&self) -> Result<WriteSyncCheckpoint, TableError> {
        Ok(WriteSyncCheckpoint {
            written: self.written,
            #[cfg(unix)]
            descriptor_before_write: self.publication.descriptor_before_write.clone(),
            #[cfg(unix)]
            cached_shape: *self
                .publication
                .cached_shape
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            #[cfg(unix)]
            sync: self
                .sync_file()?
                .read_sync_data()
                .map_err(|error| self.sync_error(error))?,
        })
    }

    pub(crate) fn sync_recorded_write(&mut self) -> Result<(), TableError> {
        if !self.written {
            return Ok(());
        }
        #[cfg(unix)]
        {
            let lock = self.sync_file()?;
            let cached_shape = *self
                .publication
                .cached_shape
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (sync, now_bytes, shape) = publish_persisted_write_with_cache(
                lock,
                &self.path,
                self.publication.descriptor_before_write.as_deref(),
                cached_shape,
            )
            .map_err(|error| self.sync_error(error))?;
            self.update_observer(sync.modify_counter);
            self.publication.descriptor_before_write = Some(now_bytes);
            *self
                .publication
                .cached_shape
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(shape);
        }
        self.written = false;
        Ok(())
    }

    pub(crate) fn restore_sync(
        &mut self,
        previous: WriteSyncCheckpoint,
        attempted_sync: bool,
    ) -> Result<(), TableError> {
        #[cfg(unix)]
        {
            if attempted_sync {
                let lock = self.sync_file()?;
                match &previous.sync {
                    Some(sync) => lock.write_sync_data(sync),
                    None => lock.clear_sync_data(),
                }
                .map_err(|error| self.sync_error(error))?;
                self.update_observer(previous.sync.as_ref().map_or(0, |sync| sync.modify_counter));
            }
            self.publication.descriptor_before_write = previous.descriptor_before_write;
            *self
                .publication
                .cached_shape
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = previous.cached_shape;
        }
        #[cfg(not(unix))]
        let _ = attempted_sync;
        self.written = previous.written;
        self.write_epoch = self.write_epoch.wrapping_add(1);
        Ok(())
    }

    #[cfg(unix)]
    pub(crate) fn sync_file(&self) -> Result<&LockFile, TableError> {
        self.lock_file
            .as_ref()
            .filter(|file| matches_table_identity(&self.path, self.directory_key, file))
            .ok_or_else(|| self.sync_error("table directory or lock was replaced"))
    }

    #[cfg(unix)]
    fn sync_error(&self, error: impl std::fmt::Display) -> TableError {
        TableError::LockIo {
            path: self.path.display().to_string(),
            message: error.to_string(),
        }
    }

    /// Release the lock, publishing any recorded write in the sync data.
    ///
    /// The published row, column and data-manager counts describe the table
    /// as persisted, not an in-memory handle: casacore takes a reopened
    /// table's row count from the sync data and asserts that its
    /// per-data-manager counters match the table's data managers. They are
    /// read from the table's `table.dat` when this writer changed its bytes;
    /// when the file is as it was when the lock was taken, the row count
    /// published before is kept, since the file can trail it (#880).
    ///
    /// # Errors
    ///
    /// [`TableError::LockIo`] when the persisted table cannot be read, the
    /// sync data cannot be written or the lock cannot be released.
    pub fn release(mut self) -> Result<(), TableError> {
        self.release_now()
    }

    fn release_now(&mut self) -> Result<(), TableError> {
        #[cfg(unix)]
        {
            let Some(mut lock_file) = self.lock_file.take() else {
                return Ok(());
            };
            let lock_io = |error: std::io::Error| TableError::LockIo {
                path: self.path.display().to_string(),
                message: error.to_string(),
            };
            let published = if self.written {
                if matches_table_identity(&self.path, self.directory_key, &lock_file) {
                    let cached_shape = *self
                        .publication
                        .cached_shape
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    publish_persisted_write_with_cache(
                        &lock_file,
                        &self.path,
                        self.publication.descriptor_before_write.as_deref(),
                        cached_shape,
                    )
                    .map(|(sync, _, _)| self.update_observer(sync.modify_counter))
                } else {
                    Err(std::io::Error::other(
                        "table directory or lock was replaced",
                    ))
                }
            } else {
                Ok(())
            };
            let released = lock_file.release().map(|_| ());
            published.and(released).map_err(lock_io)
        }
        #[cfg(not(unix))]
        {
            Ok(())
        }
    }
}

#[cfg(unix)]
fn matches_table_identity(path: &Path, directory_key: (u64, u64), lock: &LockFile) -> bool {
    path_key(path).is_ok_and(|key| key == Some(directory_key)) && lock.matches_table_path(path)
}

/// The shape of a table as persisted in its `table.dat`, which the sync data
/// published for it must describe.
#[cfg(unix)]
#[derive(Clone, Copy)]
struct PersistedShape {
    rows: u64,
    columns: u32,
    data_managers: usize,
}

#[cfg(unix)]
impl PersistedShape {
    fn read(table_dir: &Path) -> std::io::Result<Self> {
        let bytes = std::fs::read(table_dir.join(crate::storage::TABLE_CONTROL_FILE))?;
        Self::from_bytes(table_dir, &bytes)
    }

    fn from_bytes(table_dir: &Path, bytes: &[u8]) -> std::io::Result<Self> {
        let (rows, columns, data_managers) =
            crate::storage::table_control::read_plain_table_shape_from_bytes(bytes).map_err(
                |error| {
                    std::io::Error::other(format!(
                        "read the persisted table {} to publish its write: {error}",
                        table_dir.display()
                    ))
                },
            )?;
        Ok(Self {
            rows,
            columns,
            data_managers,
        })
    }
}

#[cfg(unix)]
fn publish_persisted_write_with_cache(
    lock_file: &LockFile,
    table_dir: &Path,
    table_dat_before: Option<&[u8]>,
    cached_shape: Option<PersistedShape>,
) -> std::io::Result<(SyncData, Vec<u8>, PersistedShape)> {
    let now_bytes = std::fs::read(table_dir.join(crate::storage::TABLE_CONTROL_FILE))?;
    let unchanged = table_dat_before.is_some_and(|before| before == now_bytes.as_slice());
    let shape = match cached_shape {
        Some(shape) if unchanged => shape,
        _ => PersistedShape::from_bytes(table_dir, &now_bytes)?,
    };
    let published = lock_file.read_sync_data()?;
    let rows = match &published {
        Some(published) if unchanged => published.nrrow,
        _ => shape.rows,
    };
    let mut sync = published.unwrap_or_else(SyncData::new);
    sync.record_write(rows, shape.columns, true, &vec![true; shape.data_managers]);
    lock_file.write_sync_data(&sync)?;
    Ok((sync, now_bytes, shape))
}

/// Publish a write to the table at `table_dir` in its lock file's sync data,
/// describing the table as persisted: its row and column counts and one
/// change counter per data manager, as casacore's `PlainTable::putFile`
/// publishes them. The counters continue from the sync data the lock file
/// holds, and every data manager counts as changed. The caller holds the
/// table's write lock. Returns the published sync data.
///
/// `table_dat_before` is `table.dat` as it was before the write. A write
/// that changed the file's bytes publishes the counts it gives, which may be
/// fewer rows than before, as casacore's full `putFile` flushes `table.dat`
/// before it publishes. A write that left the file's bytes as they were (one
/// that wrote only data, stopped before it reached the file, wrote nothing,
/// or wrote the file back unchanged) keeps the row count published before,
/// as casacore's data-only `putFile` publishes the count it holds without
/// rewriting the file. The file can trail that count (#880), and publishing
/// the file's would then announce fewer rows than the storage managers hold,
/// which casacore refuses.
#[cfg(unix)]
pub(crate) fn publish_persisted_write(
    lock_file: &LockFile,
    table_dir: &Path,
    table_dat_before: Option<&[u8]>,
) -> std::io::Result<SyncData> {
    publish_persisted_write_with_cache(lock_file, table_dir, table_dat_before, None)
        .map(|(sync, _, _)| sync)
}

/// Brings the row count the lock file's sync data publishes to the rows
/// `table.dat` holds now, while the write lock is still held, and changes
/// nothing else in it: no counter moves, so the release publishes the write
/// once, as it does for every write. Nothing is done when no sync data has
/// been published (the count then reads as 0, and the table's own is used).
///
/// Subsequent I/O under the same write lock uses the new extent. This
/// matters for a reload or partial save before the write lock is released.
#[cfg(unix)]
pub(crate) fn publish_persisted_rows(
    lock_file: &LockFile,
    table_dir: &Path,
) -> std::io::Result<()> {
    let Some(mut sync) = lock_file.read_sync_data()? else {
        return Ok(());
    };
    let rows = PersistedShape::read(table_dir)?.rows;
    if sync.nrrow != rows {
        sync.nrrow = rows;
        lock_file.write_sync_data(&sync)?;
    }
    Ok(())
}

/// The modify counter the lock file's sync data publishes, `None` when it has
/// none. A read that fails means a writer was publishing at that moment, and
/// counts as `None`, so a change is still seen.
#[cfg(unix)]
fn published_modify_counter(lock_file: &LockFile) -> Option<u32> {
    lock_file
        .read_sync_data()
        .ok()
        .flatten()
        .map(|sync| sync.modify_counter)
}

impl Drop for TableWriteLock {
    fn drop(&mut self) {
        let _ = self.release_now();
    }
}

impl std::fmt::Debug for TableWriteLock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TableWriteLock")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}
