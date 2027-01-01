// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;

#[cfg(unix)]
pub(super) struct OpenLockRequest<'a> {
    pub(super) options: TableOptions,
    pub(super) lock_opts: LockOptions,
    pub(super) standard_disk_open: bool,
    pub(super) flush_buffered_mutations: bool,
    pub(super) collect_parts: bool,
    pub(super) initial_attempts: Option<u32>,
    pub(super) reservations: Option<&'a [crate::lock::DelegatedTableWrite]>,
}

impl Table {
    /// Opens an existing table from disk with locking.
    ///
    /// Opens the `table.lock` file and applies the given [`LockOptions`].
    ///
    /// - [`LockMode::PermanentLocking`]: acquires a write lock immediately;
    ///   fails if unavailable.
    /// - [`LockMode::PermanentLockingWait`]: acquires a write lock, waiting
    ///   indefinitely for another process.
    /// - [`LockMode::AutoLocking`]: acquires a read lock, waiting
    ///   indefinitely, as casacore does, while another process holds the
    ///   write lock; write operations temporarily acquire/release a write
    ///   lock.
    /// - [`LockMode::UserLocking`]: no lock is acquired until
    ///   [`lock()`](Table::lock) is called.
    /// - [`LockMode::NoLocking`]: opens without data locks or an in-use mark.
    ///
    /// A wait adds this process to the request list in `table.lock`, so a
    /// casacore holder using `AutoLocking` releases its lock at its next
    /// inspection, and is logged when it starts, every ten seconds and when
    /// it ends. A write lock held by another handle in this process is never
    /// waited for. The table's metadata is read only once the lock is held.
    ///
    /// C++ equivalent: `Table(name, TableLock(...), Table::Old)`.
    #[cfg(unix)]
    pub fn open_with_lock(
        options: TableOptions,
        lock_opts: LockOptions,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_standard(options, lock_opts, None, None)
    }

    /// Opens a locked table with an explicit limit on its initial lock wait.
    ///
    /// Acquisition uses the attempt count of [`Table::lock`]. A publisher
    /// can attach a new table in automatic mode while holding a guard
    /// without waiting for another process to release its lock.
    #[cfg(unix)]
    pub fn open_with_lock_attempts(
        options: TableOptions,
        lock_opts: LockOptions,
        attempts: u32,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_standard(options, lock_opts, Some(attempts), None)
    }

    /// Opens an existing table from disk with automatic locking while honoring
    /// this task's delegated write reservations.
    ///
    /// Acquires a normal read lock without clearing any active
    /// [`DelegatedTableWrite`](crate::lock::DelegatedTableWrite) reservation.
    ///
    /// # Errors
    /// Returns an error if the table cannot be opened or its lock cannot be
    /// acquired under `reservations`.
    #[cfg(unix)]
    pub fn open_with_reservations(
        options: TableOptions,
        reservations: &[crate::lock::DelegatedTableWrite],
    ) -> Result<Self, TableError> {
        Self::open_automatic(options, Some(reservations))
    }

    #[cfg(unix)]
    pub(crate) fn open_automatic(
        options: TableOptions,
        reservations: Option<&[crate::lock::DelegatedTableWrite]>,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_loading(
            OpenLockRequest {
                options,
                lock_opts: LockOptions::default(),
                standard_disk_open: true,
                flush_buffered_mutations: false,
                collect_parts: true,
                initial_attempts: None,
                reservations,
            },
            Self::open_without_lock,
        )
    }

    #[cfg(unix)]
    pub(super) fn open_with_lock_using(
        options: TableOptions,
        lock_opts: LockOptions,
        load: impl FnOnce(TableOptions) -> Result<Self, TableError>,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_loading(
            OpenLockRequest {
                options,
                lock_opts,
                standard_disk_open: false,
                flush_buffered_mutations: true,
                collect_parts: false,
                initial_attempts: None,
                reservations: None,
            },
            load,
        )
    }

    #[cfg(unix)]
    fn open_with_lock_standard(
        options: TableOptions,
        lock_opts: LockOptions,
        initial_attempts: Option<u32>,
        reservations: Option<&[crate::lock::DelegatedTableWrite]>,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_loading(
            OpenLockRequest {
                options,
                lock_opts,
                standard_disk_open: true,
                flush_buffered_mutations: true,
                collect_parts: true,
                initial_attempts,
                reservations,
            },
            Self::open_without_lock,
        )
    }

    #[cfg(unix)]
    pub(super) fn open_with_lock_loading(
        request: OpenLockRequest<'_>,
        load: impl FnOnce(TableOptions) -> Result<Self, TableError>,
    ) -> Result<Self, TableError> {
        let OpenLockRequest {
            options,
            lock_opts,
            standard_disk_open,
            flush_buffered_mutations,
            collect_parts,
            initial_attempts,
            reservations,
        } = request;
        if lock_opts.mode == LockMode::NoLocking {
            return load(options);
        }

        let perm = matches!(
            lock_opts.mode,
            LockMode::PermanentLocking | LockMode::PermanentLockingWait
        );
        let (lock_path, probed_plain) =
            super::reference_writes::reference_lock_target(&options.path)?;
        let mut lock_file = match LockFile::create_or_open(
            &lock_path,
            false,
            lock_opts.inspection_interval,
            perm,
        ) {
            Ok(file) => file,
            Err(error)
                if (!perm || lock_opts.read_only)
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::PermissionDenied
                            | std::io::ErrorKind::ReadOnlyFilesystem
                    )
                    && crate::TableUseLock::readonly_without_lock_file(&lock_path) =>
            {
                // Casacore can read a table on a read-only filesystem that
                // has no lock file and cannot create one.
                let parts = if collect_parts && !probed_plain {
                    Self::open_concat_parts(
                        &lock_path,
                        &lock_opts,
                        flush_buffered_mutations,
                        reservations,
                        initial_attempts,
                    )?
                } else {
                    Vec::new()
                };
                let mut table = load(options)?;
                table.automatic_parts = parts;
                return Ok(table);
            }
            Err(error) => {
                return Err(TableError::LockIo {
                    path: options.path.display().to_string(),
                    message: error.to_string(),
                });
            }
        };

        // Acquire the initial lock the mode asks for, with casacore's number
        // of attempts (`TableLockData::makeLock`, `PlainTable`).
        let permanent_lock = if lock_opts.read_only {
            LockType::Read
        } else {
            LockType::Write
        };
        let initial = match lock_opts.mode {
            LockMode::PermanentLocking => Some((permanent_lock, 1)),
            LockMode::PermanentLockingWait => Some((permanent_lock, 0)),
            LockMode::AutoLocking | LockMode::DefaultLocking => Some((LockType::Read, 0)),
            // AutoNoReadLocking skips the read lock on open; only write
            // locks are acquired.
            LockMode::AutoNoReadLocking
            | LockMode::UserLocking
            | LockMode::UserNoReadLocking
            | LockMode::NoLocking => None,
        };
        if let Some((lock_type, nattempts)) = initial {
            let nattempts = initial_attempts.unwrap_or(nattempts);
            let outcome = lock_file
                .acquire_with_reservation(lock_type, nattempts, reservations)
                .map_err(|e| TableError::LockIo {
                    path: options.path.display().to_string(),
                    message: e.to_string(),
                })?;
            if !outcome.is_acquired() {
                return Err(TableError::LockFailed {
                    path: options.path.display().to_string(),
                    message: outcome.refusal(lock_type, nattempts),
                });
            }
        }
        if !lock_file.matches_table_path(&lock_path) {
            return Err(TableError::LockFailed {
                path: options.path.display().to_string(),
                message: "table directory or lock was replaced while opening; reopen it".into(),
            });
        }

        // Read sync data BEFORE loading table metadata for every lock mode so
        // a concurrent writer publishing during an unlocked open cannot advance
        // `observed_modify_counter` past the loaded snapshot.
        let sync_data = lock_file.read_sync_data().map_err(|e| TableError::LockIo {
            path: options.path.display().to_string(),
            message: e.to_string(),
        })?;
        let preloaded_sync = standard_disk_open && initial.is_some() && lock_path == options.path;
        if !preloaded_sync
            && super::reference_writes::reference_lock_path(&options.path)? != lock_path
        {
            return Err(TableError::Storage(
                "the saved reference changed while acquiring its lock; reopen it".into(),
            ));
        }

        let mut parts = if collect_parts && !(probed_plain && preloaded_sync) {
            Self::open_concat_parts(
                &lock_path,
                &lock_opts,
                flush_buffered_mutations,
                reservations,
                initial_attempts,
            )?
        } else {
            Vec::new()
        };
        // Metadata must be read only after the initial lock is acquired. A
        // writer may publish a new table generation while this opener waits;
        // opening first would retain the stale pre-publication descriptor.
        // Ordinary open remains lazy, so retained readers do not materialize
        // row payloads here.
        let mut table = if preloaded_sync {
            Self::open_with_sync_row_hint(
                options.clone(),
                Some(sync_data.as_ref().map_or(0, |s| s.nrrow)),
            )?
        } else {
            load(options.clone())?
        };
        if preloaded_sync && !table.inner.has_cached_control_metadata() {
            if super::reference_writes::reference_lock_path(&options.path)? != lock_path {
                return Err(TableError::Storage(
                    "the saved reference changed while acquiring its lock; reopen it".into(),
                ));
            }
            if collect_parts && probed_plain {
                parts = Self::open_concat_parts(
                    &lock_path,
                    &lock_opts,
                    flush_buffered_mutations,
                    reservations,
                    initial_attempts,
                )?;
                if !parts.is_empty() {
                    // Member locks are now held; reload so member metadata is
                    // observed under those locks rather than before them.
                    table = Self::open_without_lock(options.clone())?;
                }
            }
        }
        table.inner.track_dirty_changes();

        let observed_modify_counter = sync_data.map_or(0, |sync| sync.modify_counter);

        table.lock_state = Some(LockState {
            path: lock_path,
            lock_file,
            observed_modify_counter: Arc::new(std::sync::atomic::AtomicU32::new(
                observed_modify_counter,
            )),
            options: lock_opts,
            flush_buffered_mutations,
            data_manager: options.data_manager,
            endian_format: options.endian_format,
            flushed_generation: std::sync::atomic::AtomicU64::new(table.inner.generation()),
            unpublished_write: std::sync::atomic::AtomicBool::new(false),
            table_dat_before_write: std::sync::OnceLock::new(),
            persisted_writes: std::sync::atomic::AtomicU64::new(0),
        });

        table.automatic_parts = parts;
        Ok(table)
    }

    /// Acquires a lock on the table.
    ///
    /// Re-reads the table data from disk if another handle published a
    /// change since the last synchronization, when acquiring a lock or
    /// upgrading a read lock to a write lock. A repeated read lock does not
    /// refresh; a read lock requested while the write lock is held keeps
    /// that lock and its unflushed changes, as in casacore.
    ///
    /// `nattempts`: number of lock attempts. 0 means wait indefinitely for
    /// another process, 1 means try once without waiting, and more retries
    /// once a second. A wait adds this process to the request list in
    /// `table.lock`, as casacore's does, and is logged. A write lock held by
    /// another handle in this process is never waited for.
    ///
    /// Returns `true` if the lock was acquired, `false` if it could not
    /// be acquired within the given attempts or another handle in this
    /// process holds the write lock.
    ///
    /// C++ equivalent: `Table::lock(type, nattempts)`.
    #[cfg(unix)]
    pub fn lock(&mut self, lock_type: LockType, nattempts: u32) -> Result<bool, TableError> {
        // Memory tables always succeed — no file-based locking needed.
        // C++ equivalent: MemoryTable::lock() returns True.
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return Ok(true);
        }

        if self.automatic_parts.is_empty() {
            return self.lock_self(lock_type, nattempts);
        }
        self.lock_with_automatic_parts(lock_type, nattempts)
    }

    /// Reloads the table when the lock file's sync data says a change was
    /// published since this handle last synchronized, and returns whether it
    /// did. The caller holds a lock, so no writer is publishing.
    #[cfg(unix)]
    pub(super) fn reload_if_published(&mut self) -> Result<bool, TableError> {
        let state = self
            .lock_state
            .as_ref()
            .ok_or_else(|| TableError::NotLocked {
                operation: "resync".into(),
            })?;
        state.validate_identity()?;
        let lock_io = |message: String| TableError::LockIo {
            path: state.path.display().to_string(),
            message,
        };
        let new_sync = state
            .lock_file
            .read_sync_data()
            .map_err(|e| lock_io(e.to_string()))?;
        let observed = state.observed_modify_counter();
        let needs_reload = new_sync
            .as_ref()
            .map_or(observed != 0, |sync| sync.needs_reload(observed));
        if !needs_reload {
            return Ok(false);
        }
        let new_counter = new_sync.map_or(0, |sync| sync.modify_counter);
        // Reopen the descriptor just as a fresh reader would. This drops
        // any stale cells and keeps unread cells on disk.
        let path = self
            .source_path
            .clone()
            .unwrap_or_else(|| state.path.clone());
        self.reload_disk_state_at(&path)
            .map_err(|error| TableError::LockIo {
                path: path.display().to_string(),
                message: error.to_string(),
            })?;
        self.lock_state
            .as_ref()
            .expect("open lock state")
            .observe_modify_counter(new_counter);
        Ok(true)
    }

    /// Brings a table that holds a read lock up to date with what other
    /// handles of the table (in this process or another) have published
    /// since: the lock file's sync data is read again and the table is
    /// reloaded if its modify counter moved. The lock stays held. Returns
    /// whether the table was reloaded.
    ///
    /// [`lock`](Table::lock) synchronizes on acquisition and on a read-to-
    /// write upgrade; a handle that keeps its read lock between calls uses
    /// this to see a change another handle of the same process published
    /// (casacore shares one table between them). A handle holding the write
    /// lock is the table's only writer and is left as it is.
    ///
    /// # Errors
    ///
    /// [`TableError::NotLocked`] when no lock is held.
    ///
    /// C++ equivalent: `Table::resync()` (which reads the lock file without
    /// holding a lock).
    #[cfg(unix)]
    pub fn resync_locked(&mut self) -> Result<bool, TableError> {
        if !self.automatic_parts.is_empty() {
            return self.resync_locked_with_parts();
        }
        let held = self.lock_state.as_ref().map(|state| {
            (
                state.lock_file.has_lock(LockType::Read),
                state.lock_file.has_lock(LockType::Write),
            )
        });
        match held {
            Some((true, false)) => self.reload_if_published(),
            Some((_, true)) => Ok(false),
            _ => Err(TableError::NotLocked {
                operation: "resync_locked".into(),
            }),
        }
    }

    /// The modify counter the lock file publishes now, read while a lock is
    /// held. Unlike [`locked_modify_counter`](Table::locked_modify_counter),
    /// which is the counter this handle last synchronized with, it includes a
    /// change another handle has published since, and a write this handle has
    /// published with [`publish_writes`](Table::publish_writes). `0` when
    /// nothing has been published.
    ///
    /// # Errors
    ///
    /// [`TableError::NotLocked`] when no lock is held.
    #[cfg(unix)]
    pub fn published_modify_counter(&self) -> Result<u32, TableError> {
        let state = self
            .lock_state
            .as_ref()
            .filter(|state| state.lock_file.has_lock(LockType::Read))
            .ok_or_else(|| TableError::NotLocked {
                operation: "published_modify_counter".into(),
            })?;
        Ok(state
            .lock_file
            .read_sync_data()
            .map_err(|e| TableError::LockIo {
                path: state.path.display().to_string(),
                message: e.to_string(),
            })?
            .map_or(0, |sync| sync.modify_counter))
    }

    /// Publishes the writes this handle has made to the disk under the write
    /// lock it holds, as [`unlock`](Table::unlock) does, and keeps the lock:
    /// the lock file's modify counter rises, so another process (or handle)
    /// that takes a lock next re-reads the table, and the release of the lock
    /// does not announce the same writes again. Returns whether anything was
    /// published; a handle without the write lock, or without a write on the
    /// disk that is not yet published, publishes nothing.
    ///
    /// It does not write the table: a change held only in memory stays
    /// there. A writer that persists each change when it makes it (the
    /// `table` tool) calls this to make the changes it has persisted visible,
    /// as casacore's `Table::flush` does by writing and announcing at once.
    ///
    /// C++ equivalent: the announcement made by `Table::flush()`
    /// (`PlainTable::putFile`).
    #[cfg(unix)]
    pub fn publish_writes(&mut self) -> Result<bool, TableError> {
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return Ok(false);
        }
        self.publish_pending_write()
    }

    /// Publishes the unpublished write the held write lock covers, if any.
    #[cfg(unix)]
    fn publish_pending_write(&mut self) -> Result<bool, TableError> {
        let Some(state) = self.lock_state.as_mut() else {
            return Ok(false);
        };
        if !(state.lock_file.has_lock(LockType::Write) && state.has_unpublished_write()) {
            return Ok(false);
        }
        state.validate_identity()?;
        let sync = publish_persisted_write(
            &state.lock_file,
            &state.path,
            state.table_dat_before_write.get().map(Vec::as_slice),
        )
        .map_err(|e| TableError::LockIo {
            path: state.path.display().to_string(),
            message: e.to_string(),
        })?;
        state.observe_modify_counter(sync.modify_counter);
        state
            .unpublished_write
            .store(false, std::sync::atomic::Ordering::Release);
        state.table_dat_before_write.take();
        Ok(true)
    }

    /// Releases the current lock.
    ///
    /// If a write lock was held and the table changed since it was opened,
    /// reloaded or last flushed, the table is flushed to disk first. Every
    /// write this handle made to the disk under the lock, by that flush or
    /// earlier (a [`flush`](Table::flush), a save or a write plan's in-place
    /// save), is then published in the lock file's sync data, raising its
    /// modify counter so other processes re-read the table. A write is
    /// published even when a [`resync`](Table::resync) has since reloaded
    /// the table, and even when it failed after writing part of its change.
    /// A write lock under which nothing reached the disk writes and
    /// publishes nothing, as casacore's `PlainTable::putFile` writes and
    /// announces only what changed.
    ///
    /// casacore announces each flush when it writes it; casa-rs announces the
    /// lock period's writes once, when the lock is released, or earlier when
    /// [`publish_writes`](Table::publish_writes) is called (a write already
    /// published is not announced again). Other processes read the
    /// announcement only when they take a lock, which they cannot do before
    /// the write lock is released, so they see the same change.
    ///
    /// If the flush or the publication fails, the error is returned and the
    /// lock is kept, with the write still to be published by a later
    /// `unlock` or when the table is dropped.
    ///
    /// In permanent locking modes, this is a no-op (lock is held until close).
    ///
    /// C++ equivalent: `Table::unlock()`.
    #[cfg(unix)]
    pub fn unlock(&mut self) -> Result<(), TableError> {
        self.unlock_with_metadata_only_flush(false)
    }

    /// Releases the current lock after flushing only table metadata.
    ///
    /// This preserves the existing on-disk data-manager layout and must only
    /// be used when the locked mutation changed table or column metadata, not
    /// row values.
    #[cfg(unix)]
    pub fn unlock_metadata_only(&mut self) -> Result<(), TableError> {
        self.unlock_with_metadata_only_flush(true)
    }

    /// Releases the current lock as
    /// [`unlock_metadata_only`](Self::unlock_metadata_only) does and, when
    /// that fails holding the write lock, releases it all the same: the
    /// changes not yet written are discarded, the table reloaded as it is on
    /// disk where it can be, and the lock released again, publishing
    /// whatever reached the disk. Returns the first release's error.
    ///
    /// A table held with permanent locking keeps its lock, as `unlock`
    /// keeps it, and with it its unwritten changes.
    #[cfg(unix)]
    pub fn unlock_metadata_only_or_discard(&mut self) -> Result<(), TableError> {
        let released = self.unlock_metadata_only();
        if released.is_err() && self.has_lock(LockType::Write) {
            let _ = self.resync_or_discard();
            let _ = self.unlock_metadata_only();
        }
        released
    }

    /// Reloads the table from disk, as [`resync`](Self::resync) does and,
    /// when the reload fails, discards the changes not yet written all the
    /// same: the table is left as it was in memory, but with nothing to
    /// flush, so that closing or dropping it while it holds the write lock
    /// only publishes what reached the disk and never writes the table in
    /// full. Returns the reload's error.
    ///
    /// A writer that persists its changes itself (`save_metadata_only`,
    /// `save_selected_rows`) calls this after a failure, to suppress any
    /// further attempts to write unwritten changes on close.
    #[cfg(unix)]
    pub fn resync_or_discard(&mut self) -> Result<(), TableError> {
        let reloaded = self.resync();
        if reloaded.is_err() {
            self.mark_flushed();
        }
        reloaded
    }

    /// Reloads the table from disk, as [`resync`](Self::resync) does.
    /// Without locks there is no write lock holding unflushed changes to
    /// discard.
    #[cfg(not(unix))]
    pub fn resync_or_discard(&mut self) -> Result<(), TableError> {
        self.resync()
    }

    /// Whether this locked table holds changes which have yet to reach disk.
    ///
    /// Tools backed by a separate data manager use this before flushing the
    /// table metadata and their own payload at a lock release.
    #[cfg(unix)]
    pub fn holds_unflushed_changes(&self) -> bool {
        self.lock_state
            .as_ref()
            .is_some_and(|state| state.has_unflushed_changes(&self.inner))
    }

    #[cfg(not(unix))]
    pub(super) fn holds_unflushed_changes(&self) -> bool {
        false
    }

    /// Records that the handle has nothing the disk lacks: a disk-only
    /// operation that began by counting as a change (every write operation
    /// does) was refused before it wrote anything.
    #[cfg(unix)]
    pub(super) fn mark_flushed(&self) {
        self.inner.clear_dirty_changes();
        if let Some(state) = self.lock_state.as_ref() {
            state.flushed_generation.store(
                self.inner.generation(),
                std::sync::atomic::Ordering::Release,
            );
        }
    }

    #[cfg(not(unix))]
    pub(super) fn mark_flushed(&self) {}

    #[cfg(unix)]
    fn unlock_with_metadata_only_flush(&mut self, metadata_only: bool) -> Result<(), TableError> {
        // Memory tables have no lock to release.
        // C++ equivalent: MemoryTable::unlock() is a no-op.
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return Ok(());
        }
        if self.lock_state.is_none() && !self.automatic_parts.is_empty() {
            for part in self.automatic_parts.iter_mut().rev() {
                part.unlock_with_metadata_only_flush(metadata_only)?;
            }
            return Ok(());
        }
        // Extract the info we need before borrowing self for save/schema.
        let (flush, save_opts, mode) = {
            let state = self
                .lock_state
                .as_ref()
                .ok_or_else(|| TableError::NotLocked {
                    operation: "unlock".into(),
                })?;
            let flush = state.lock_file.has_lock(LockType::Write)
                && state.has_unflushed_changes(&self.inner);
            let source = self.source_path.as_ref().unwrap_or(&state.path);
            let opts = TableOptions::new(source)
                .with_data_manager(state.data_manager)
                .with_endian_format(state.endian_format);
            (flush, opts, state.options.mode)
        };

        if matches!(
            mode,
            LockMode::PermanentLocking | LockMode::PermanentLockingWait
        ) {
            return Ok(());
        }

        // If write-locked with changes, flush them to disk while all locks
        // (including concatenation parts) remain held. The save records its
        // write before it starts, so a save that fails part way is still
        // published, by a later unlock or the drop.
        if flush {
            if self.is_named_memory_manager() || !metadata_only {
                self.flush_locked_changes(true)?;
            } else {
                self.save_metadata_only(save_opts)?;
            }
        }

        // Publish every write this lock period made to the disk (and not
        // yet published by `publish_writes`), describing the table as
        // persisted, as casacore's putFile does.
        self.publish_pending_write()?;

        for part in self.automatic_parts.iter_mut().rev() {
            part.unlock_with_metadata_only_flush(metadata_only)?;
        }

        let state = self.lock_state.as_mut().expect("lock_state present");
        let released = state.lock_file.release().map_err(|e| TableError::LockIo {
            path: state.path.display().to_string(),
            message: e.to_string(),
        })?;

        // Notify external sync hook only when a held lock was actually released.
        if released && let Some(sync) = &self.external_sync {
            sync.release();
        }

        Ok(())
    }

    /// Flush the outstanding scope while preserving the persisted layout.
    #[cfg(unix)]
    pub(super) fn flush_locked_changes(&mut self, allow_rewrite: bool) -> Result<(), TableError> {
        let Some(state) = &self.lock_state else {
            return Ok(());
        };
        let path = self
            .source_path
            .clone()
            .unwrap_or_else(|| state.path.clone());
        let root = super::reference_writes::reference_lock_path(&path)?;
        if !same_directory(&root, &state.path) {
            return Err(TableError::Storage(
                "the table's lock path changed; reopen it".into(),
            ));
        }
        state.admit_full_save(&root)?;
        self.flush_changes(&path, allow_rewrite, None)
    }

    pub(super) fn flush_source(&mut self, path: &Path) -> Result<(), TableError> {
        let root = super::reference_writes::reference_lock_path(path)?;
        #[cfg(unix)]
        let mut attempts = 1;
        #[cfg(not(unix))]
        let attempts = 1;
        #[cfg(unix)]
        if let Some(state) = &self.lock_state {
            if !same_directory(&root, &state.path) {
                return Err(TableError::Storage(
                    "the table's lock path changed; reopen it".into(),
                ));
            }
            state.admit_full_save(&root)?;
            if state.lock_file.has_lock(LockType::Write) {
                return self.flush_changes(path, true, None);
            }
            attempts = 0;
        }
        match self.inner.has_dirty_changes() {
            Some(false) => return Ok(()),
            None if !self.is_named_memory_manager() => {
                return Err(TableError::Storage(
                    "flush requires a table opened with its rows".into(),
                ));
            }
            _ => {}
        }

        let mut guard = self.acquire_current_write_lock(&root, attempts)?;
        let result = self.flush_changes(path, true, Some(&mut guard));
        let sync = guard.sync_recorded_write();
        #[cfg(unix)]
        if sync.is_ok()
            && let Some(state) = &self.lock_state
            && let Ok(counter) = guard.modify_counter()
        {
            state.observe_modify_counter(counter.unwrap_or(0));
        }
        result.and(sync).and(guard.release())
    }

    pub(super) fn acquire_current_write_lock(
        &self,
        root: &Path,
        attempts: u32,
    ) -> Result<crate::TableWriteLock, TableError> {
        let guard = crate::TableWriteLock::acquire(root, attempts)?;
        #[cfg(unix)]
        if let Some(state) = &self.lock_state
            && guard.modify_counter()?.unwrap_or(0) != state.observed_modify_counter()
        {
            return Err(TableError::LockFailed {
                path: root.display().to_string(),
                message: "table changed since this handle last synchronized; reacquire its write lock and retry".into(),
            });
        }
        Ok(guard)
    }

    fn persisted_write_stamp(&self) -> u64 {
        #[cfg(unix)]
        if let Some(state) = &self.lock_state {
            return state.persisted_writes();
        }
        crate::write_epoch()
    }

    fn flush_changes(
        &mut self,
        path: &Path,
        allow_rewrite: bool,
        mut external: Option<&mut crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        let dirty = self.inner.dirty_changes();
        if self.is_named_memory_manager() {
            let metadata = dirty.as_ref().is_none_or(|dirty| {
                dirty.has_metadata()
                    || dirty.whole
                    || dirty.appended_from.is_some()
                    || !dirty.added_columns.is_empty()
            });
            if metadata {
                use crate::storage::full_save::check_private_write_access;
                let info = path.join(crate::storage::TABLE_INFO_FILE);
                if info.exists() {
                    check_private_write_access(&info)?;
                }
            }
            let writes_before = self.persisted_write_stamp();
            let result = self.finish_memory_manager_write(metadata);
            if self.persisted_write_stamp() != writes_before
                && let Some(lock) = external
            {
                lock.record_write();
            }
            return result;
        }
        let Some(mut dirty) = dirty else {
            return self.flush_full_layout(allow_rewrite, external.as_deref());
        };
        if dirty.whole || !dirty.added_columns.is_empty() {
            return self.flush_full_layout(allow_rewrite, external.as_deref());
        }
        let metadata = dirty.has_metadata();
        if metadata || !dirty.cells.is_empty() || dirty.appended_from.is_some() {
            let root = super::reference_writes::reference_lock_path(path)?;
            self.check_flush_targets(path, &root, &dirty)?;
        }
        if metadata && !self.virtual_columns.is_empty() {
            self.check_flush_virtual_keywords(path, external.as_deref())?;
        }
        let is_reference = self.is_reference_table()?;
        if (!is_reference || !allow_rewrite)
            && self.schema().is_some_and(|schema| {
                dirty.cells.keys().any(|name| {
                    schema
                        .column(name)
                        .is_some_and(|column| matches!(column.column_type(), ColumnType::Record))
                })
            })
        {
            return self.flush_full_layout(allow_rewrite, external.as_deref());
        }
        if let Some(first) = dirty.appended_from {
            if dirty
                .cells
                .values()
                .any(|rows| rows.first().is_some_and(|&row| row < first))
            {
                return self.flush_full_layout(allow_rewrite, external.as_deref());
            }
            self.persist_buffered_append(path, first, external.as_deref_mut())?;
            dirty.cells.clear();
        }
        let mut groups = std::collections::BTreeMap::<Vec<usize>, Vec<String>>::new();
        for (column, rows) in dirty.cells {
            groups
                .entry(rows.into_iter().collect())
                .or_default()
                .push(column);
        }
        let writes_before = self.persisted_write_stamp();
        let result = (|| {
            for (rows, mut columns) in groups {
                columns.sort_unstable();
                let columns: Vec<_> = columns.iter().map(String::as_str).collect();
                self.persist_selected_rows(&columns, &rows, allow_rewrite, true)?;
            }
            if metadata {
                self.save_metadata_under_lock(TableOptions::new(path))?;
            }
            Ok(())
        })();
        if self.persisted_write_stamp() != writes_before
            && let Some(lock) = external
        {
            lock.record_write();
        }
        result
    }

    fn check_flush_virtual_keywords(
        &self,
        path: &Path,
        external: Option<&crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        let peer_open = external.is_some_and(crate::TableWriteLock::is_multi_used);
        #[cfg(unix)]
        let peer_open = peer_open || self.is_multi_used();
        let persisted = Self::open_without_lock(TableOptions::new(path))?;
        // Flushing reuses the on-disk engine objects. A raw column keyword
        // edit can change their binding without updating an open engine.
        if self
            .virtual_columns
            .iter()
            .any(|name| self.column_keywords(name) != persisted.column_keywords(name))
        {
            return Err(TableError::Storage(
                "changing virtual manager keywords requires an explicit save of the binding".into(),
            ));
        }
        if peer_open && self.keywords() != persisted.keywords() {
            return Err(TableError::Storage(
                "flush would change table keywords used by an open virtual manager".into(),
            ));
        }
        Ok(())
    }

    fn check_flush_targets(
        &self,
        path: &Path,
        root: &Path,
        dirty: &crate::table_impl::DirtyChanges,
    ) -> Result<(), TableError> {
        use crate::storage::full_save::check_private_write_access as access;
        use crate::storage::{TABLE_CONTROL_FILE, TABLE_INFO_FILE};
        access(&root.join(TABLE_CONTROL_FILE))?;
        if dirty.has_metadata() && path.join(TABLE_INFO_FILE).exists() {
            access(&path.join(TABLE_INFO_FILE))?;
        }
        let is_reference = self.is_reference_table()?;
        if is_reference && dirty.appended_from.is_some() {
            return Err(TableError::Storage(
                "flush cannot append rows through a reference table".into(),
            ));
        }
        let mut affected = HashSet::new();
        if dirty.appended_from.is_some() {
            affected.extend(self.dm_info.iter().map(|manager| manager.seq_nr));
        }
        let root_meta = if is_reference && !dirty.cells.is_empty() {
            Some(Self::open_without_lock(TableOptions::new(root))?)
        } else {
            None
        };
        let mut tiled = Vec::new();
        for (column, rows) in &dirty.cells {
            let manager = if let Some(root_table) = &root_meta {
                self.require_writable_column(column)?;
                let projection = self
                    .reference_write_projection(&[], &[column.as_str()])?
                    .ok_or_else(|| {
                        TableError::Storage("reference table projection unavailable".into())
                    })?;
                let base_column = projection.columns.first().ok_or_else(|| {
                    TableError::Storage(format!("column '{column}' has no base column"))
                })?;
                root_table.require_flush_manager(base_column)?
            } else {
                self.require_flush_manager(column)?
            };
            affected.insert(manager.seq_nr);
            if matches!(
                manager.dm_type.as_str(),
                "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan"
            ) && self
                .schema()
                .and_then(|schema| schema.column(column))
                .is_some_and(|schema| matches!(schema.column_type(), ColumnType::Array(_)))
            {
                tiled.push((column, rows));
            }
        }
        if !affected.is_empty() {
            crate::storage::full_save::check_manager_write_access(root, &affected)?;
        }
        if !tiled.is_empty() {
            let persisted = Self::open_without_lock(TableOptions::new(path))?;
            for (column, rows) in tiled {
                for &row in rows {
                    if dirty.appended_from.is_some_and(|first| row >= first) {
                        continue;
                    }
                    let shape = match self.get_array_cell(row, column) {
                        Ok(cell) => Some(cell.shape().to_vec()),
                        Err(TableError::ColumnNotFound { .. }) => None,
                        Err(error) => return Err(error),
                    };
                    if shape != persisted.array_shape_uncached(row, column)? {
                        return Err(TableError::Storage(format!(
                            "flush cannot change the shape of tiled column '{column}' at row {row}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn require_flush_manager(
        &self,
        column: &str,
    ) -> Result<&crate::storage::DataManagerInfo, TableError> {
        self.require_writable_column(column)?;
        if self.virtual_columns.contains(column) || !self.virtual_bindings.is_empty() {
            return Err(TableError::Storage(
                "flush takes physical column values".into(),
            ));
        }
        let manager = self
            .dm_info
            .iter()
            .find(|manager| manager.columns.iter().any(|name| name == column))
            .ok_or_else(|| {
                TableError::Storage(format!("column '{column}' has no persisted manager"))
            })?;
        if !matches!(
            manager.dm_type.as_str(),
            "StManAipsIO"
                | "StandardStMan"
                | "IncrementalStMan"
                | "TiledColumnStMan"
                | "TiledShapeStMan"
                | "TiledCellStMan"
                | "TiledDataStMan"
        ) {
            return Err(TableError::Storage(format!(
                "flush does not support edits to {}",
                manager.dm_type
            )));
        }
        Ok(manager)
    }

    fn flush_full_layout(
        &mut self,
        allow_rewrite: bool,
        external: Option<&crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        if allow_rewrite && let Some(options) = self.single_rewrite_options()? {
            let path = options.path.clone();
            self.save_with_write_lock(options, external)?;
            return self.reload_disk_state_at(&path);
        }
        Err(TableError::Storage(
            "unscoped table changes require an explicit write that preserves its layout".into(),
        ))
    }

    /// Returns `true` if the given lock type is currently held.
    ///
    /// Returns `false` if the table was not opened with locking.
    ///
    /// C++ equivalent: `Table::hasLock(type)`.
    #[cfg(unix)]
    pub fn has_lock(&self, lock_type: LockType) -> bool {
        // Memory tables always report holding the lock.
        // C++ equivalent: MemoryTable::hasLock() returns True.
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return true;
        }
        let own = self
            .lock_state
            .as_ref()
            .map(|state| state.lock_file.has_lock(lock_type));
        own.unwrap_or(!self.automatic_parts.is_empty())
            && self
                .automatic_parts
                .iter()
                .all(|part| part.has_lock(lock_type))
    }

    /// Return the casacore-compatible modification counter observed by this lock.
    ///
    /// The value is meaningful only while this table retains a read or write
    /// lock. It is the durable counter used by table locking to decide whether
    /// an already-open table must be reloaded after another writer commits.
    #[cfg(unix)]
    pub fn locked_modify_counter(&self) -> Result<u32, TableError> {
        let state = self
            .lock_state
            .as_ref()
            .ok_or_else(|| TableError::NotLocked {
                operation: "locked_modify_counter".into(),
            })?;
        if !state.lock_file.has_lock(LockType::Read) {
            return Err(TableError::NotLocked {
                operation: "locked_modify_counter".into(),
            });
        }
        Ok(state.observed_modify_counter())
    }

    /// Restore a default read lock yielded while acquiring a group of locks.
    /// The save preflights its generation separately. Keep staged data intact.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn restore_automatic_read_lock(&mut self) -> Result<(), TableError> {
        if !self.automatic_parts.is_empty() {
            return self.restore_automatic_read_lock_parts();
        }
        self.restore_own_automatic_read_lock()
    }

    /// Tests if the table is opened by another process.
    ///
    /// Checks the in-use indicator in the lock file. Returns `false` if the
    /// table was not opened with locking.
    ///
    /// C++ equivalent: `Table::isMultiUsed()`.
    #[cfg(unix)]
    pub fn is_multi_used(&self) -> bool {
        // Memory tables are never shared with another process.
        // C++ equivalent: MemoryTable::isMultiUsed() returns False.
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return false;
        }
        self.lock_state
            .as_ref()
            .is_some_and(|s| s.lock_file.is_multi_used())
            || self.automatic_parts.iter().any(Self::is_multi_used)
    }

    /// Returns the lock options, if locking is active.
    #[cfg(unix)]
    pub fn lock_options(&self) -> Option<&LockOptions> {
        self.lock_state.as_ref().map(|s| &s.options)
    }

    /// Checks whether another process is waiting for this automatic lock.
    ///
    /// Casacore's automatic locking checks the lock request list at the
    /// configured interval. Callers with separately buffered payloads check
    /// at the end of an operation so they can flush before releasing.
    #[cfg(unix)]
    pub fn auto_lock_release_requested(&mut self) -> Result<bool, TableError> {
        if let Some(state) = self.lock_state.as_mut()
            && matches!(
                state.options.mode.resolve(),
                LockMode::AutoLocking | LockMode::AutoNoReadLocking
            )
            && state.lock_file.has_lock(LockType::Read)
            && state
                .lock_file
                .inspect(false)
                .map_err(|error| TableError::LockIo {
                    path: state.path.display().to_string(),
                    message: error.to_string(),
                })?
        {
            return Ok(true);
        }
        for part in &mut self.automatic_parts {
            if part.auto_lock_release_requested()? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Record that this handle is about to write the table directory at
    /// `path`. Called by every persistence path before its first write.
    ///
    /// A write to the handle's own table under the write lock it holds is
    /// published when the lock is released (see [`unlock`](Table::unlock)),
    /// however the handle's state changes in between: a resync or reload
    /// does not withdraw it, and a write that fails part way is still
    /// published. A write to another directory, such as a copy, or made
    /// without the write lock, is not recorded.
    #[cfg(unix)]
    pub(super) fn note_persisted_write(&self, path: &Path) {
        crate::bump_write_epoch();
        let Some(state) = self.lock_state.as_ref() else {
            return;
        };
        if same_directory(&state.path, path) {
            state.note_persisted_write_count();
            if state.lock_file.has_lock(LockType::Write)
                && !state
                    .unpublished_write
                    .swap(true, std::sync::atomic::Ordering::AcqRel)
                && let Ok(table_dat) =
                    std::fs::read(state.path.join(crate::storage::TABLE_CONTROL_FILE))
            {
                let _ = state.table_dat_before_write.set(table_dat);
            }
        }
    }

    #[cfg(not(unix))]
    pub(super) fn note_persisted_write(&self, _path: &Path) {
        crate::bump_write_epoch();
    }

    // Default handles coordinate disk writes when the caller persists a
    // staged mutation. Explicit lock modes retain their flush semantics.
    pub(super) fn begin_buffered_mutation(&mut self, operation: &str) -> Result<bool, TableError> {
        #[cfg(unix)]
        if self
            .lock_state
            .as_ref()
            .is_some_and(|state| !state.flush_buffered_mutations)
        {
            return Ok(false);
        }
        self.begin_write_operation(operation)
    }

    pub(super) fn begin_plan_write(
        &mut self,
        operation: &str,
        guard: Option<&crate::TableWriteLock>,
    ) -> Result<bool, TableError> {
        let Some(guard) = guard else {
            return self.begin_write_operation(operation);
        };
        let path = self
            .path()
            .ok_or_else(|| TableError::Storage("table has no source path".into()))?;
        let root = super::reference_writes::reference_lock_path(path)?;
        if !guard.matches_table_path(&root) {
            return Err(TableError::LockFailed {
                path: root.display().to_string(),
                message: format!("{operation} requires the write lock on this table"),
            });
        }
        #[cfg(unix)]
        if let Some(state) = self
            .lock_state
            .as_ref()
            .filter(|state| same_directory(&state.path, &root))
            && state.options.read_only
        {
            return Err(TableError::LockFailed {
                path: root.display().to_string(),
                message: format!("{operation} cannot write through a read-only table handle"),
            });
        }
        self.validate_write_snapshot(guard)?;
        Ok(false)
    }

    /// Verify that a locked handle still describes the guarded table.
    #[doc(hidden)]
    pub fn validate_write_snapshot(&self, guard: &crate::TableWriteLock) -> Result<(), TableError> {
        #[cfg(unix)]
        if let Some(state) = &self.lock_state
            && same_directory(&state.path, guard.path())
        {
            state.validate_snapshot(guard.modify_counter()?)?;
        }
        #[cfg(not(unix))]
        let _ = guard;
        Ok(())
    }

    pub(super) fn observe_guard_publication(&self, guard: Option<&crate::TableWriteLock>) {
        #[cfg(unix)]
        if let Some(guard) = guard
            && let Some(state) = &self.lock_state
            && same_directory(&state.path, guard.path())
        {
            guard.observe_publication(&state.observed_modify_counter);
        }
        #[cfg(not(unix))]
        let _ = guard;
    }

    #[cfg(unix)]
    pub(super) fn begin_write_operation(&mut self, operation: &str) -> Result<bool, TableError> {
        if self.kind == TableKind::Memory && !self.is_named_memory_manager() {
            return Ok(false);
        }
        // In-memory mutators record their own scope. Disk edits record that
        // they need publication before the first write, even on failure.
        self.admit_write_operation(operation)
    }

    #[cfg(unix)]
    fn admit_write_operation(&mut self, operation: &str) -> Result<bool, TableError> {
        let Some(state) = self.lock_state.as_mut() else {
            return Ok(false);
        };
        if state.options.read_only {
            return Err(TableError::LockFailed {
                path: state.path.display().to_string(),
                message: format!("{operation} cannot write through a read-only table handle"),
            });
        }

        match state.options.mode {
            LockMode::NoLocking => Ok(false),
            LockMode::UserLocking | LockMode::UserNoReadLocking => {
                if state.lock_file.has_lock(LockType::Write) {
                    state.validate_identity()?;
                    Ok(false)
                } else {
                    Err(TableError::LockFailed {
                        path: state.path.display().to_string(),
                        message: format!(
                            "{operation} requires a write lock when using UserLocking"
                        ),
                    })
                }
            }
            LockMode::PermanentLocking | LockMode::PermanentLockingWait => {
                if state.lock_file.has_lock(LockType::Write) {
                    state.validate_identity()?;
                    Ok(false)
                } else {
                    Err(TableError::LockFailed {
                        path: state.path.display().to_string(),
                        message: format!(
                            "{operation} requires the permanent write lock to be held"
                        ),
                    })
                }
            }
            LockMode::AutoLocking | LockMode::AutoNoReadLocking | LockMode::DefaultLocking => {
                state.validate_identity()?;
                if state.lock_file.has_lock(LockType::Write) {
                    return Ok(false);
                }

                let had_read_lock = state.lock_file.has_lock(LockType::Read);
                let flush_buffered = state.flush_buffered_mutations;
                let has_unflushed = state.has_unflushed_changes(&self.inner);
                let outcome = state.lock_file.acquire(LockType::Write, 0).map_err(|e| {
                    TableError::LockIo {
                        path: state.path.display().to_string(),
                        message: e.to_string(),
                    }
                })?;
                if outcome.is_acquired() {
                    let sync_result = if flush_buffered && !has_unflushed {
                        self.reload_if_published().map(|_| ())
                    } else {
                        let state = self.lock_state.as_ref().expect("lock_state present");
                        state
                            .lock_file
                            .read_sync_data()
                            .map_err(|error| TableError::LockIo {
                                path: state.path.display().to_string(),
                                message: error.to_string(),
                            })
                            .and_then(|sync| {
                                state.validate_snapshot(sync.map(|sync| sync.modify_counter))
                            })
                    };
                    if let Err(error) = sync_result {
                        let state = self.lock_state.as_mut().expect("lock_state present");
                        if had_read_lock {
                            let _ = state.lock_file.downgrade_to_read();
                        } else {
                            let _ = state.lock_file.release();
                        }
                        return Err(error);
                    }
                    Ok(true)
                } else {
                    Err(TableError::LockFailed {
                        path: state.path.display().to_string(),
                        message: format!(
                            "{operation} needs a temporary write lock: {}",
                            outcome.refusal(LockType::Write, 0)
                        ),
                    })
                }
            }
        }
    }

    #[cfg(not(unix))]
    pub(super) fn begin_write_operation(&mut self, _operation: &str) -> Result<bool, TableError> {
        Ok(false)
    }

    #[cfg(unix)]
    pub(super) fn finish_write_operation<R>(
        &mut self,
        auto_unlock: bool,
        result: Result<R, TableError>,
    ) -> Result<R, TableError> {
        if !auto_unlock {
            return result;
        }

        let flush_buffered = self
            .lock_state
            .as_ref()
            .is_some_and(|state| state.flush_buffered_mutations);
        let unlock_result = if !flush_buffered {
            // The caller persisted a selected scope. Never flush other
            // buffered edits as a side effect of completing that save.
            self.publish_pending_write().and_then(|_| {
                let state = self.lock_state.as_mut().expect("automatic writer");
                state
                    .lock_file
                    .downgrade_to_read()
                    .map_err(|error| TableError::LockIo {
                        path: state.path.display().to_string(),
                        message: error.to_string(),
                    })
            })
        } else if result.is_ok() {
            self.unlock()
        } else {
            // Operation failed: publish any partial disk write and release the
            // temporary write lock without flushing unrelated buffered edits.
            self.publish_pending_write().and_then(|_| {
                let state = self.lock_state.as_mut().expect("automatic writer");
                let released = state
                    .lock_file
                    .release()
                    .map_err(|error| TableError::LockIo {
                        path: state.path.display().to_string(),
                        message: error.to_string(),
                    })?;
                if released && let Some(sync) = &self.external_sync {
                    sync.release();
                }
                Ok(())
            })
        };
        match (result, unlock_result) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(unlock_err)) => Err(unlock_err),
            (Err(op_err), Ok(())) => Err(op_err),
            (Err(op_err), Err(_unlock_err)) => Err(op_err),
        }
    }

    #[cfg(not(unix))]
    pub(super) fn finish_write_operation<R>(
        &mut self,
        _auto_unlock: bool,
        result: Result<R, TableError>,
    ) -> Result<R, TableError> {
        result
    }
}

/// Whether `a` and `b` name the same directory: the same path, or two
/// spellings of one existing directory.
pub(super) fn same_directory(a: &Path, b: &Path) -> bool {
    a == b
        || matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(a), Ok(b)) if a == b
        )
}
