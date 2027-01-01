// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

use super::locking::OpenLockRequest;
use super::*;

fn collect_concat_lock_targets(
    dir: &Path,
    root_identity: &Path,
    ancestors: &mut HashSet<PathBuf>,
    targets: &mut HashMap<PathBuf, (usize, PathBuf)>,
) -> Result<usize, TableError> {
    let identity = std::fs::canonicalize(dir).map_err(crate::storage::StorageError::from)?;
    if ancestors.len() >= 128 || !ancestors.insert(identity.clone()) {
        return Err(TableError::Storage(
            "concatenation is cyclic or exceeds the maximum nesting depth".into(),
        ));
    }

    let result = (|| {
        let paths = Table::concatenated_source_paths(dir)?.ok_or_else(|| {
            TableError::Storage("concatenation changed while opening; reopen it".into())
        })?;
        let mut max_child_height = 0usize;
        for child in paths {
            let (child_lock_path, _) = super::reference_writes::reference_lock_target(&child)?;
            let child_canon = std::fs::canonicalize(&child_lock_path)
                .map_err(crate::storage::StorageError::from)?;
            if child_canon == root_identity {
                return Err(TableError::Storage(
                    "concatenation is cyclic or exceeds the maximum nesting depth".into(),
                ));
            }
            let child_height = if Table::has_concatenated_parts(&child_lock_path)? {
                collect_concat_lock_targets(&child_lock_path, root_identity, ancestors, targets)?
            } else {
                0
            };
            max_child_height = max_child_height.max(child_height);
            targets
                .entry(child_canon)
                .and_modify(|(height, _)| *height = (*height).max(child_height))
                .or_insert((child_height, child_lock_path));
        }
        Ok(max_child_height + 1)
    })();
    ancestors.remove(&identity);
    result
}

impl Table {
    fn open_automatic_with_attempts(
        options: TableOptions,
        initial_attempts: u32,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_loading(
            OpenLockRequest {
                options,
                lock_opts: LockOptions::default(),
                standard_disk_open: true,
                flush_buffered_mutations: false,
                collect_parts: true,
                initial_attempts: Some(initial_attempts),
                reservations: None,
            },
            Self::open_without_lock,
        )
    }

    fn open_single_lock_part(
        options: TableOptions,
        lock_opts: LockOptions,
        flush_buffered_mutations: bool,
        reservations: Option<&[crate::lock::DelegatedTableWrite]>,
        initial_attempts: Option<u32>,
    ) -> Result<Self, TableError> {
        Self::open_with_lock_loading(
            OpenLockRequest {
                options,
                lock_opts,
                standard_disk_open: true,
                flush_buffered_mutations,
                collect_parts: false,
                initial_attempts,
                reservations,
            },
            Self::open_without_lock,
        )
    }

    pub(super) fn own_lock_type(&self) -> Option<LockType> {
        let state = self.lock_state.as_ref()?;
        if state.lock_file.has_lock(LockType::Write) {
            Some(LockType::Write)
        } else if state.lock_file.has_lock(LockType::Read) {
            Some(LockType::Read)
        } else {
            None
        }
    }

    pub(super) fn restore_own_lock_state(&mut self, prev: Option<LockType>) {
        let Some(state) = self.lock_state.as_mut() else {
            return;
        };
        match prev {
            None => {
                if state.lock_file.release().unwrap_or(false)
                    && let Some(sync) = &self.external_sync
                {
                    sync.release();
                }
            }
            Some(LockType::Read) if state.lock_file.has_lock(LockType::Write) => {
                let _ = state.lock_file.downgrade_to_read();
            }
            Some(LockType::Read | LockType::Write) => {}
        }
    }

    pub(super) fn lock_self(
        &mut self,
        lock_type: LockType,
        nattempts: u32,
    ) -> Result<bool, TableError> {
        self.lock_self_tracking_refresh(lock_type, nattempts)
            .map(|(acquired, _)| acquired)
    }

    pub(super) fn lock_self_tracking_refresh(
        &mut self,
        lock_type: LockType,
        nattempts: u32,
    ) -> Result<(bool, bool), TableError> {
        let prev_before_refresh = self.own_lock_type();
        let refreshed = self.refresh_replaced_lock_file(nattempts)?;

        let (already_locked, already_write_locked, needs_transition, result) = {
            let state = self
                .lock_state
                .as_mut()
                .ok_or_else(|| TableError::NotLocked {
                    operation: "lock".into(),
                })?;

            if lock_type == LockType::Write && state.options.read_only {
                let path = state.path.display().to_string();
                if refreshed {
                    self.rollback_refreshed_lock(prev_before_refresh);
                }
                return Err(TableError::LockFailed {
                    path,
                    message: "cannot acquire a write lock on a read-only table handle".into(),
                });
            }
            state.validate_identity()?;

            // The NoRead modes only spare a table the read lock it takes on
            // open (`skip_read_lock`); an explicit request takes it, as
            // casacore's `PlainTable::lock` does.
            // Other handles in this process can publish while this one holds a
            // read lock. Refresh on an upgrade before it writes stale metadata.
            // A handle that already holds the write lock keeps its unflushed
            // changes, and a repeated read lock does not synchronize.
            let already_locked = state.lock_file.has_lock(LockType::Read);
            let already_write_locked = state.lock_file.has_lock(LockType::Write);
            let needs_transition = match lock_type {
                LockType::Read => !already_locked,
                LockType::Write => !already_write_locked,
            };

            // Notify external sync hook only when a real lock transition occurs.
            if needs_transition && let Some(sync) = &self.external_sync {
                match lock_type {
                    LockType::Read => sync.acquire_read(),
                    LockType::Write => sync.acquire_write(),
                }
            }

            let result = state.lock_file.acquire(lock_type, nattempts);
            (
                already_locked,
                already_write_locked,
                needs_transition,
                result,
            )
        };

        let rollback_target = if refreshed {
            prev_before_refresh
        } else if already_write_locked {
            Some(LockType::Write)
        } else if already_locked {
            Some(LockType::Read)
        } else {
            None
        };

        let acquired = matches!(&result, Ok(outcome) if outcome.is_acquired());
        if !acquired {
            if needs_transition
                && !already_locked
                && let Some(sync) = &self.external_sync
            {
                sync.release();
            }
            if refreshed {
                self.rollback_refreshed_lock(prev_before_refresh);
            }
            let path = self
                .lock_state
                .as_ref()
                .map(|s| s.path.display().to_string())
                .unwrap_or_default();
            let acquired = result
                .map_err(|e| TableError::LockIo {
                    path,
                    message: e.to_string(),
                })?
                .is_acquired();
            return Ok((acquired, refreshed));
        }

        let identity_ok = self
            .lock_state
            .as_ref()
            .expect("open lock state")
            .validate_identity();
        if let Err(error) = identity_ok {
            self.rollback_after_lock_error(rollback_target, refreshed);
            return Err(error);
        }

        if needs_transition && let Err(error) = self.reload_if_published() {
            self.rollback_after_lock_error(rollback_target, refreshed);
            return Err(error);
        }

        Ok((true, refreshed))
    }

    fn rollback_refreshed_lock(&mut self, prev: Option<LockType>) {
        for part in self.automatic_parts.iter_mut().rev() {
            part.restore_own_lock_state(prev);
        }
        self.restore_own_lock_state(prev);
    }

    fn rollback_after_lock_error(&mut self, prev: Option<LockType>, refreshed: bool) {
        if refreshed {
            self.rollback_refreshed_lock(prev);
        } else {
            self.restore_own_lock_state(prev);
        }
    }

    fn refresh_replaced_lock_file(&mut self, attempts: u32) -> Result<bool, TableError> {
        let Some(state) = self
            .lock_state
            .as_ref()
            .filter(|state| !state.flush_buffered_mutations)
        else {
            return Ok(false);
        };
        if state.lock_file.matches_table_path(&state.path) {
            return Ok(false);
        }
        if state.lock_file.has_lock(LockType::Write) || state.has_unflushed_changes(&self.inner) {
            return Err(TableError::LockFailed {
                path: state.path.display().to_string(),
                message: "table.lock was replaced since this handle opened".into(),
            });
        }
        let old_held = state.lock_file.has_lock(LockType::Read);
        let path = self.source_path.as_deref().unwrap_or(&state.path);
        let options = TableOptions::new(path)
            .with_data_manager(state.data_manager)
            .with_endian_format(state.endian_format);
        let mut fresh = Self::open_automatic_with_attempts(options, attempts)?;
        self.lock_state = fresh.lock_state.take();
        self.automatic_parts = std::mem::take(&mut fresh.automatic_parts);
        self.replace_disk_snapshot(fresh);
        if old_held
            && !self
                .lock_state
                .as_ref()
                .is_some_and(|s| s.lock_file.has_lock(LockType::Read))
            && let Some(sync) = &self.external_sync
        {
            sync.release();
        }
        Ok(true)
    }

    pub(super) fn restore_own_automatic_read_lock(&mut self) -> Result<(), TableError> {
        let state = self
            .lock_state
            .as_mut()
            .ok_or_else(|| TableError::NotLocked {
                operation: "restore_automatic_read_lock".into(),
            })?;
        state.validate_identity()?;
        let had_lock = state.lock_file.has_lock(LockType::Read);
        let result = state
            .lock_file
            .acquire(LockType::Read, 0)
            .map_err(|error| TableError::LockIo {
                path: state.path.display().to_string(),
                message: error.to_string(),
            })?;
        if !result.is_acquired() {
            return Err(TableError::LockFailed {
                path: state.path.display().to_string(),
                message: result.refusal(LockType::Read, 0),
            });
        }
        if let Err(error) = state.validate_identity() {
            if !had_lock {
                let _ = state.lock_file.release();
            }
            return Err(error);
        }
        Ok(())
    }

    /// A saved concatenation reads physical member tables after open.
    /// Retain deduplicated, canonically ordered handles for the full lifetime
    /// of the wrapper so lock acquisition is acyclic across nested and shared
    /// concatenations.
    pub(super) fn open_concat_parts(
        path: &Path,
        lock_opts: &LockOptions,
        flush_buffered_mutations: bool,
        reservations: Option<&[crate::lock::DelegatedTableWrite]>,
        attempts: Option<u32>,
    ) -> Result<Vec<Self>, TableError> {
        if !Self::has_concatenated_parts(path)? {
            return Ok(Vec::new());
        }

        let root_identity =
            std::fs::canonicalize(path).map_err(crate::storage::StorageError::from)?;
        let mut ancestors = HashSet::new();
        let mut targets = HashMap::new();
        collect_concat_lock_targets(path, &root_identity, &mut ancestors, &mut targets)?;

        // Lock higher-level nested concatenations before lower-level leaves,
        // breaking ties by canonical lock target path for a global total order.
        let mut ordered: Vec<(usize, PathBuf, PathBuf)> = targets
            .into_iter()
            .map(|(canon, (height, open_path))| (height, canon, open_path))
            .collect();
        ordered.sort_by(|(ah, ac, _), (bh, bc, _)| {
            Reverse(*ah).cmp(&Reverse(*bh)).then_with(|| ac.cmp(bc))
        });

        let mut parts = Vec::with_capacity(ordered.len());
        for (_, _, open_path) in ordered {
            let part = Self::open_single_lock_part(
                TableOptions::new(open_path),
                lock_opts.clone(),
                flush_buffered_mutations,
                reservations,
                attempts,
            )?;
            // Skip read-only-filesystem members that have no lock file to
            // acquire, release, or synchronize.
            if part.lock_state.is_some() {
                parts.push(part);
            }
        }
        Ok(parts)
    }

    pub(super) fn lock_with_automatic_parts(
        &mut self,
        lock_type: LockType,
        attempts: u32,
    ) -> Result<bool, TableError> {
        let self_prev = self.own_lock_type();
        let mut refreshed = false;
        if self.lock_state.is_some() {
            let (acquired, did_refresh) = self.lock_self_tracking_refresh(lock_type, attempts)?;
            if !acquired {
                return Ok(false);
            }
            refreshed = did_refresh;
        }

        let part_prevs: Vec<Option<LockType>> = if refreshed {
            vec![self_prev; self.automatic_parts.len()]
        } else {
            self.automatic_parts
                .iter()
                .map(Self::own_lock_type)
                .collect()
        };

        let mut reacquired = false;
        for idx in 0..self.automatic_parts.len() {
            reacquired |= !self.automatic_parts[idx].has_lock(lock_type);
            match self.automatic_parts[idx].lock_self(lock_type, attempts) {
                Ok(true) => {}
                Ok(false) => {
                    self.rollback_concat_locks(self_prev, &part_prevs, idx, refreshed);
                    return Ok(false);
                }
                Err(error) => {
                    self.rollback_concat_locks(self_prev, &part_prevs, idx, refreshed);
                    return Err(error);
                }
            }
        }

        if reacquired
            && !self.holds_unflushed_changes()
            && let Some(path) = self.source_path.clone()
            && let Err(error) = self.reload_disk_state_at(&path)
        {
            self.rollback_concat_locks(
                self_prev,
                &part_prevs,
                self.automatic_parts.len(),
                refreshed,
            );
            return Err(error);
        }
        Ok(true)
    }

    fn rollback_concat_locks(
        &mut self,
        self_prev: Option<LockType>,
        part_prevs: &[Option<LockType>],
        acquired_count: usize,
        refreshed: bool,
    ) {
        let end = if refreshed {
            self.automatic_parts.len()
        } else {
            acquired_count
        };
        for idx in (0..end).rev() {
            self.automatic_parts[idx].restore_own_lock_state(part_prevs[idx]);
        }
        if self.lock_state.is_some() {
            self.restore_own_lock_state(self_prev);
        }
    }

    pub(super) fn resync_locked_with_parts(&mut self) -> Result<bool, TableError> {
        if !self.has_lock(LockType::Read) {
            return Err(TableError::NotLocked {
                operation: "resync_locked".into(),
            });
        }
        if self.has_lock(LockType::Write) {
            return Ok(false);
        }
        let mut reloaded = false;
        if self.lock_state.is_some() {
            reloaded |= self.reload_if_published()?;
        }
        for part in &mut self.automatic_parts {
            reloaded |= part.resync_locked()?;
        }
        if reloaded && let Some(path) = self.source_path.clone() {
            self.reload_disk_state_at(&path)
                .map_err(|error| TableError::LockIo {
                    path: path.display().to_string(),
                    message: error.to_string(),
                })?;
        }
        Ok(reloaded)
    }

    pub(super) fn restore_automatic_read_lock_parts(&mut self) -> Result<(), TableError> {
        let self_prev = self.own_lock_type();
        if self.lock_state.is_some() {
            self.restore_own_automatic_read_lock()?;
        }
        let part_prevs: Vec<Option<LockType>> = self
            .automatic_parts
            .iter()
            .map(Self::own_lock_type)
            .collect();
        for idx in 0..self.automatic_parts.len() {
            if let Err(error) = self.automatic_parts[idx].restore_own_automatic_read_lock() {
                self.rollback_concat_locks(self_prev, &part_prevs, idx, false);
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::lock::ExternalLockSync;

    fn make_scalar_table(path: &Path, ids: &[i32]) -> TableOptions {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("extra", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for &id in ids {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(id))),
                    RecordField::new("extra", Value::Scalar(ScalarValue::Int32(id * 10))),
                ]))
                .unwrap();
        }
        let opts = TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan);
        table.save(opts.clone()).unwrap();
        opts
    }

    #[test]
    fn open_with_lock_locks_concat_members_and_honors_permanent_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let a_opts = make_scalar_table(&tmp.path().join("a.tbl"), &[1]);
        let b_opts = make_scalar_table(&tmp.path().join("b.tbl"), &[2]);
        let concat_path = tmp.path().join("joined.tbl");
        let concat = Table::concat(vec![
            Table::open(a_opts.clone()).unwrap(),
            Table::open(b_opts.clone()).unwrap(),
        ])
        .unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();
        drop(concat);

        // UserLocking: members start unlocked, lock(Write) excludes member writers.
        let mut user = Table::open_with_lock(
            TableOptions::new(&concat_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert!(!user.has_lock(LockType::Read));
        assert!(user.lock(LockType::Write, 1).unwrap());
        assert!(user.has_lock(LockType::Write));
        let mut peer_a =
            Table::open_with_lock(a_opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(!peer_a.lock(LockType::Write, 1).unwrap());
        user.unlock().unwrap();
        assert!(peer_a.lock(LockType::Write, 1).unwrap());
        peer_a.unlock().unwrap();
        drop(user);

        // PermanentLocking: unlock() must not release member locks.
        let mut perm = Table::open_with_lock(
            TableOptions::new(&concat_path),
            LockOptions::new(LockMode::PermanentLocking),
        )
        .unwrap();
        assert!(perm.has_lock(LockType::Write));
        perm.unlock().unwrap();
        assert!(perm.has_lock(LockType::Write));
        assert!(!peer_a.lock(LockType::Write, 1).unwrap());
    }

    #[test]
    fn concat_diamond_symlink_and_reftable_members_deduplicate_without_self_deadlock() {
        let tmp = tempfile::tempdir().unwrap();
        let a_opts = make_scalar_table(&tmp.path().join("a.tbl"), &[1]);
        let b_opts = make_scalar_table(&tmp.path().join("b.tbl"), &[2]);
        let alias_a = tmp.path().join("alias_a.tbl");
        std::os::unix::fs::symlink(a_opts.path(), &alias_a).unwrap();

        let inner_path = tmp.path().join("inner.tbl");
        let inner = Table::concat(vec![
            Table::open(a_opts.clone()).unwrap(),
            Table::open(b_opts.clone()).unwrap(),
        ])
        .unwrap();
        inner.save(TableOptions::new(&inner_path)).unwrap();
        drop(inner);

        let outer_path = tmp.path().join("outer.tbl");
        let outer = Table::concat(vec![
            Table::open(b_opts.clone()).unwrap(),
            Table::open(TableOptions::new(&alias_a)).unwrap(),
            Table::open(TableOptions::new(&inner_path)).unwrap(),
        ])
        .unwrap();
        outer.save(TableOptions::new(&outer_path)).unwrap();
        drop(outer);

        let mut locked = Table::open_with_lock(
            TableOptions::new(&outer_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert_eq!(locked.automatic_parts.len(), 3);
        // Inner concat (height 1) precedes leaf members a.tbl and b.tbl (height 0).
        let part_paths: Vec<PathBuf> = locked
            .automatic_parts
            .iter()
            .map(|p| std::fs::canonicalize(p.path().unwrap()).unwrap())
            .collect();
        assert_eq!(
            part_paths,
            vec![
                std::fs::canonicalize(&inner_path).unwrap(),
                std::fs::canonicalize(a_opts.path()).unwrap(),
                std::fs::canonicalize(b_opts.path()).unwrap(),
            ]
        );
        assert!(locked.lock(LockType::Write, 1).unwrap());
        assert!(locked.has_lock(LockType::Write));
        locked.unlock().unwrap();
        assert!(!locked.has_lock(LockType::Write));

        // Two RefTables pointing at the same base table also deduplicate to one lock target.
        let ref1 = tmp.path().join("ref1.tbl");
        let ref2 = tmp.path().join("ref2.tbl");
        let base = Table::open(a_opts.clone()).unwrap();
        base.select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&ref1))
            .unwrap();
        base.select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&ref2))
            .unwrap();
        drop(base);
        let ref_concat = tmp.path().join("ref_concat.tbl");
        let joined = Table::concat(vec![
            Table::open(TableOptions::new(&ref1)).unwrap(),
            Table::open(TableOptions::new(&ref2)).unwrap(),
        ])
        .unwrap();
        joined.save(TableOptions::new(&ref_concat)).unwrap();
        drop(joined);

        let mut ref_locked = Table::open_with_lock(
            TableOptions::new(&ref_concat),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert_eq!(ref_locked.automatic_parts.len(), 1);
        assert!(ref_locked.lock(LockType::Write, 1).unwrap());
        ref_locked.unlock().unwrap();

        // A symlink whose name sorts AFTER a sibling (z_alias_a.tbl -> a.tbl with b.tbl)
        // must still sort by canonical path [a.tbl, b.tbl] without violating total order.
        let z_alias_a = tmp.path().join("z_alias_a.tbl");
        std::os::unix::fs::symlink(a_opts.path(), &z_alias_a).unwrap();
        let sym_concat_path = tmp.path().join("sym_order.tbl");
        let sym_concat = Table::concat(vec![
            Table::open(b_opts.clone()).unwrap(),
            Table::open(TableOptions::new(&z_alias_a)).unwrap(),
        ])
        .unwrap();
        sym_concat
            .save(TableOptions::new(&sym_concat_path))
            .unwrap();
        drop(sym_concat);

        let mut sym_locked = Table::open_with_lock(
            TableOptions::new(&sym_concat_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        let sym_part_paths: Vec<PathBuf> = sym_locked
            .automatic_parts
            .iter()
            .map(|p| std::fs::canonicalize(p.path().unwrap()).unwrap())
            .collect();
        assert_eq!(
            sym_part_paths,
            vec![
                std::fs::canonicalize(a_opts.path()).unwrap(),
                std::fs::canonicalize(b_opts.path()).unwrap(),
            ]
        );
        assert!(sym_locked.lock(LockType::Write, 1).unwrap());
        sym_locked.unlock().unwrap();
    }

    #[test]
    fn concat_lock_rolls_back_earlier_parts_and_self_on_contention() {
        let tmp = tempfile::tempdir().unwrap();
        let a_opts = make_scalar_table(&tmp.path().join("a.tbl"), &[1]);
        let b_opts = make_scalar_table(&tmp.path().join("b.tbl"), &[2]);
        let concat_path = tmp.path().join("joined.tbl");
        let concat = Table::concat(vec![
            Table::open(a_opts.clone()).unwrap(),
            Table::open(b_opts.clone()).unwrap(),
        ])
        .unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();
        drop(concat);

        let mut blocker_b =
            Table::open_with_lock(b_opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(blocker_b.lock(LockType::Write, 1).unwrap());

        // From unlocked -> Write fails on b.tbl and rolls back self and a.tbl.
        let mut concat_user = Table::open_with_lock(
            TableOptions::new(&concat_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert!(!concat_user.lock(LockType::Write, 1).unwrap());
        assert!(!concat_user.has_lock(LockType::Write));
        assert!(!concat_user.has_lock(LockType::Read));
        let mut probe_a =
            Table::open_with_lock(a_opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(probe_a.lock(LockType::Write, 1).unwrap());
        probe_a.unlock().unwrap();

        // From Read -> Write upgrade fails on b.tbl and restores Read on self and a.tbl.
        assert!(concat_user.lock(LockType::Read, 1).unwrap());
        assert!(!concat_user.lock(LockType::Write, 1).unwrap());
        assert!(concat_user.has_lock(LockType::Read));
        assert!(!concat_user.has_lock(LockType::Write));
        assert!(probe_a.lock(LockType::Write, 1).unwrap());
        probe_a.unlock().unwrap();
        blocker_b.unlock().unwrap();
    }

    #[test]
    fn concat_resync_locked_reloads_when_member_publishes() {
        let tmp = tempfile::tempdir().unwrap();
        let a_opts = make_scalar_table(&tmp.path().join("a.tbl"), &[1]);
        let b_opts = make_scalar_table(&tmp.path().join("b.tbl"), &[2]);
        let concat_path = tmp.path().join("joined.tbl");
        let concat = Table::concat(vec![
            Table::open(a_opts.clone()).unwrap(),
            Table::open(b_opts.clone()).unwrap(),
        ])
        .unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();
        drop(concat);

        let mut reader = Table::open(TableOptions::new(&concat_path)).unwrap();
        assert_eq!(
            reader.get_scalar_cell(0, "id").unwrap(),
            &ScalarValue::Int32(1)
        );

        let mut writer_a =
            Table::open_with_lock(a_opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(writer_a.lock(LockType::Write, 1).unwrap());
        writer_a
            .set_cell(0, "id", Value::Scalar(ScalarValue::Int32(77)))
            .unwrap();
        writer_a.unlock().unwrap();

        assert!(reader.resync_locked().unwrap());
        assert_eq!(
            reader.get_scalar_cell(0, "id").unwrap(),
            &ScalarValue::Int32(77)
        );
        assert!(!reader.resync_locked().unwrap());
    }

    #[test]
    fn read_only_handle_rejects_write_lock_mutations_and_guarded_plan_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let opts = make_scalar_table(&tmp.path().join("ro.tbl"), &[1]);

        for mode in [
            LockMode::AutoLocking,
            LockMode::UserLocking,
            LockMode::PermanentLocking,
        ] {
            let mut ro =
                Table::open_with_lock(opts.clone(), LockOptions::new(mode).read_only(true))
                    .unwrap();
            assert!(matches!(
                ro.lock(LockType::Write, 1),
                Err(TableError::LockFailed { .. })
            ));
            assert!(!ro.has_lock(LockType::Write));
            assert!(matches!(
                ro.set_cell(0, "id", Value::Scalar(ScalarValue::Int32(9))),
                Err(TableError::LockFailed { .. })
            ));
            assert!(matches!(
                ro.rename_column_in_place("extra", "extra2"),
                Err(TableError::LockFailed { .. })
            ));
            assert!(matches!(
                ro.prepare_patch()
                    .and_then(|mut patch| patch.save_selected_rows(&["id"], &[0])),
                Err(TableError::LockFailed { .. })
            ));
            assert!(!ro.has_lock(LockType::Write));
            assert_eq!(ro.get_scalar_cell(0, "id").unwrap(), &ScalarValue::Int32(1));
        }

        // External write guard also respects read_only handle admission.
        let mut ro = Table::open_with_lock(
            opts.clone(),
            LockOptions::new(LockMode::UserLocking).read_only(true),
        )
        .unwrap();
        let guard = crate::TableWriteLock::acquire(opts.path(), 1).unwrap();
        assert!(matches!(
            ro.prepare_patch().and_then(|patch| patch
                .using_write_lock(Some(&guard))
                .save_selected_rows(&["id"], &[0])),
            Err(TableError::LockFailed { .. })
        ));
        // Pathless table with external guard returns Storage error, not PreparedRowRequiresSchema.
        let mut memory = Table::new();
        assert!(matches!(
            memory.begin_plan_write("test", Some(&guard)),
            Err(TableError::Storage(_))
        ));
    }

    #[test]
    fn replaced_lock_file_and_reload_failure_and_sync_reset_are_handled_cleanly() {
        let tmp = tempfile::tempdir().unwrap();
        let opts = make_scalar_table(&tmp.path().join("swap.tbl"), &[1]);

        // 1. UserLocking write-lock admission & resync detect replaced table.lock.
        let mut user =
            Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(user.lock(LockType::Write, 1).unwrap());
        std::fs::rename(opts.path(), tmp.path().join("old.tbl")).unwrap();
        make_scalar_table(opts.path(), &[100]);
        assert!(matches!(
            user.set_cell(0, "id", Value::Scalar(ScalarValue::Int32(5))),
            Err(TableError::LockFailed { .. })
        ));
        assert!(matches!(
            user.lock(LockType::Write, 1),
            Err(TableError::LockFailed { .. })
        ));
        drop(user);

        // 2. lock_self rolls back acquired/upgraded lock when reload_if_published fails.
        let opts2 = make_scalar_table(&tmp.path().join("reload_err.tbl"), &[1]);
        let mut reader =
            Table::open_with_lock(opts2.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        let mut writer =
            Table::open_with_lock(opts2.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(writer.lock(LockType::Write, 1).unwrap());
        writer
            .set_cell(0, "id", Value::Scalar(ScalarValue::Int32(2)))
            .unwrap();
        writer.unlock().unwrap();

        let dat = opts2.path().join("table.dat");
        let hidden = opts2.path().join("table.dat.hidden");
        std::fs::rename(&dat, &hidden).unwrap();
        assert!(matches!(
            reader.lock(LockType::Write, 1),
            Err(TableError::LockIo { .. })
        ));
        assert!(!reader.has_lock(LockType::Write));
        assert!(!reader.has_lock(LockType::Read));
        // Another writer can immediately lock because reader rolled back.
        assert!(writer.lock(LockType::Write, 1).unwrap());
        writer.unlock().unwrap();
        std::fs::rename(&hidden, &dat).unwrap();

        // Read -> Write upgrade failure restores Read lock without keeping Write.
        assert!(reader.lock(LockType::Read, 1).unwrap());
        assert!(writer.lock(LockType::Write, 1).unwrap());
        writer
            .set_cell(0, "id", Value::Scalar(ScalarValue::Int32(3)))
            .unwrap();
        writer.unlock().unwrap();
        std::fs::rename(&dat, &hidden).unwrap();
        assert!(matches!(
            reader.lock(LockType::Write, 1),
            Err(TableError::LockIo { .. })
        ));
        assert!(reader.has_lock(LockType::Read));
        assert!(!reader.has_lock(LockType::Write));
        std::fs::rename(&hidden, &dat).unwrap();

        // 3. Stale open_with_lock handle is rejected by validate_write_snapshot,
        // and sync-data reset to None (counter 0) triggers resync_locked.
        let mut stale_auto =
            Table::open_with_lock(opts2.clone(), LockOptions::new(LockMode::AutoLocking)).unwrap();
        assert!(writer.lock(LockType::Write, 1).unwrap());
        writer
            .set_cell(0, "id", Value::Scalar(ScalarValue::Int32(4)))
            .unwrap();
        writer.unlock().unwrap();
        let guard = crate::TableWriteLock::acquire_to_reread(opts2.path(), 1).unwrap();
        assert!(matches!(
            stale_auto.validate_write_snapshot(&guard),
            Err(TableError::LockFailed { .. })
        ));
        drop(guard);

        assert!(stale_auto.resync_locked().unwrap());
        assert!(stale_auto.locked_modify_counter().unwrap() > 0);
        let lock_file = LockFile::create_or_open(opts2.path(), false, 5.0, false).unwrap();
        lock_file.clear_sync_data().unwrap();
        drop(lock_file);
        assert!(stale_auto.resync_locked().unwrap());
        assert_eq!(stale_auto.locked_modify_counter().unwrap(), 0);
    }

    #[test]
    fn reftable_flush_preflight_counter_and_failed_auto_write_invariants() {
        let tmp = tempfile::tempdir().unwrap();
        let base_opts = make_scalar_table(&tmp.path().join("base.tbl"), &[1, 2]);
        let view_path = tmp.path().join("view.tbl");
        crate::storage::CompositeStorage
            .save_ref_table(
                &view_path,
                &crate::storage::RefTableDatContents {
                    nrrow: 1,
                    big_endian: false,
                    parent_relative_path: base_opts.path().to_str().unwrap().to_string(),
                    column_name_map: vec![("renamed".into(), "id".into())],
                    column_names: vec!["renamed".into()],
                    parent_nrrow: 2,
                    row_order: true,
                    row_map: vec![1],
                },
                &TableInfo::default(),
            )
            .unwrap();

        // 1. Flushing a cell edit through a saved RefTable persists to the base table.
        let mut view = Table::open(TableOptions::new(&view_path)).unwrap();
        view.set_cell(0, "renamed", Value::Scalar(ScalarValue::Int32(88)))
            .unwrap();
        view.flush().unwrap();
        drop(view);
        let base_after = Table::open(base_opts.clone()).unwrap();
        assert_eq!(
            base_after.get_scalar_cell(0, "id").unwrap(),
            &ScalarValue::Int32(1)
        );
        assert_eq!(
            base_after.get_scalar_cell(1, "id").unwrap(),
            &ScalarValue::Int32(88)
        );
        drop(base_after);

        // 2. Failed flush preflight must not bump modify_counter.
        let opts = make_scalar_table(&tmp.path().join("preflight.tbl"), &[1]);
        let mut writer = Table::open(opts.clone()).unwrap();
        let before = crate::TableWriteLock::read_modify_counter(opts.path()).unwrap();
        writer
            .set_cell(0, "id", Value::Scalar(ScalarValue::Int32(2)))
            .unwrap();
        // Force persist_selected_rows preflight failure via row-count mismatch on disk.
        writer.inner.note_cell_change(99, "id");
        // Hide table.f0 to trigger check_flush_targets/preflight failure without touching disk.
        let f0 = opts.path().join("table.f0");
        let hidden = opts.path().join("table.f0.hidden");
        std::fs::rename(&f0, &hidden).unwrap();
        assert!(writer.flush().is_err());
        std::fs::rename(&hidden, &f0).unwrap();
        assert_eq!(
            crate::TableWriteLock::read_modify_counter(opts.path()).unwrap(),
            before
        );

        // 3. Failed AutoLocking mutation must not flush unrelated keyword edits or leak lock.
        let auto_opts = make_scalar_table(&tmp.path().join("auto_err.tbl"), &[1]);
        let mut auto =
            Table::open_with_lock(auto_opts.clone(), LockOptions::new(LockMode::AutoLocking))
                .unwrap();
        auto.keywords_mut()
            .upsert("UNRELATED", Value::Scalar(ScalarValue::Int32(55)));
        assert!(
            auto.set_cell(99, "id", Value::Scalar(ScalarValue::Int32(2)))
                .is_err()
        );
        assert!(!auto.has_lock(LockType::Write));
        let disk = Table::open(auto_opts).unwrap();
        assert!(disk.keywords().get("UNRELATED").is_none());

        // 4. Named MemoryStMan cell-only unlock must not rewrite table.dat or bump counter.
        let mem_path = tmp.path().join("named_mem.tbl");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut mem = Table::with_schema(schema);
        mem.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(1)),
        )]))
        .unwrap();
        let mut mem = mem
            .into_named_memory_manager(&mem_path, "mem", LockOptions::new(LockMode::UserLocking))
            .unwrap();
        let counter_before = crate::TableWriteLock::read_modify_counter(&mem_path).unwrap();
        assert!(mem.lock(LockType::Write, 1).unwrap());
        mem.set_cell(0, "id", Value::Scalar(ScalarValue::Int32(9)))
            .unwrap();
        mem.unlock().unwrap();
        assert_eq!(
            crate::TableWriteLock::read_modify_counter(&mem_path).unwrap(),
            counter_before
        );
    }

    #[test]
    fn drop_marked_for_delete_and_external_sync_and_retained_bytes_invariants() {
        #[derive(Clone)]
        struct Hook(Arc<Mutex<Vec<&'static str>>>);
        impl ExternalLockSync for Hook {
            fn acquire_read(&self) {
                self.0.lock().unwrap().push("acquire_read");
            }
            fn acquire_write(&self) {
                self.0.lock().unwrap().push("acquire_write");
            }
            fn release(&self) {
                self.0.lock().unwrap().push("release");
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let opts = make_scalar_table(&tmp.path().join("del.tbl"), &[1]);

        // Shared in-process handle prevents deletion on drop.
        let peer = Table::open(opts.clone()).unwrap();
        let mut marked = Table::open(opts.clone()).unwrap();
        marked.mark_for_delete();
        drop(marked);
        assert!(opts.path().exists());
        drop(peer);

        // Read-only handle refuses deletion on drop.
        let mut ro = Table::open_with_lock(
            opts.clone(),
            LockOptions::new(LockMode::AutoLocking).read_only(true),
        )
        .unwrap();
        ro.mark_for_delete();
        drop(ro);
        assert!(opts.path().exists());

        // Replaced table directory is not deleted by stale handle.
        let mut stale = Table::open(opts.clone()).unwrap();
        std::fs::rename(opts.path(), tmp.path().join("moved.tbl")).unwrap();
        make_scalar_table(opts.path(), &[99]);
        stale.mark_for_delete();
        drop(stale);
        assert!(opts.path().exists());

        // Sole writable handle removes the directory cleanly on drop.
        let mut sole = Table::open(opts.clone()).unwrap();
        sole.mark_for_delete();
        drop(sole);
        assert!(!opts.path().exists());

        // ExternalLockSync pairing across lock/unlock/contention/drop.
        let sync_opts = make_scalar_table(&tmp.path().join("sync.tbl"), &[1]);
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut handle =
            Table::open_with_lock(sync_opts.clone(), LockOptions::new(LockMode::UserLocking))
                .unwrap();
        handle.set_external_sync(Some(Box::new(Hook(Arc::clone(&events)))));
        handle.unlock().unwrap();
        assert!(events.lock().unwrap().is_empty());
        assert!(handle.lock(LockType::Read, 1).unwrap());
        assert!(handle.lock(LockType::Read, 1).unwrap());
        handle.unlock().unwrap();
        handle.unlock().unwrap();
        assert_eq!(*events.lock().unwrap(), vec!["acquire_read", "release"]);

        let mut holder =
            Table::open_with_lock(sync_opts.clone(), LockOptions::new(LockMode::UserLocking))
                .unwrap();
        assert!(holder.lock(LockType::Write, 1).unwrap());
        assert!(!handle.lock(LockType::Write, 1).unwrap());
        assert_eq!(
            *events.lock().unwrap(),
            vec!["acquire_read", "release", "acquire_write", "release"]
        );
        holder.unlock().unwrap();
        assert!(handle.lock(LockType::Read, 1).unwrap());
        drop(handle);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "acquire_read",
                "release",
                "acquire_write",
                "release",
                "acquire_read",
                "release",
            ]
        );

        // retained_owned_metadata_bytes accounts for automatic_parts on saved concatenations,
        // and retained_read_metadata_bytes accounts for DataManagerInfo::name.
        let p1 = make_scalar_table(&tmp.path().join("p1.tbl"), &[1]);
        let p2 = make_scalar_table(&tmp.path().join("p2.tbl"), &[2]);
        let joined_path = tmp.path().join("joined_bytes.tbl");
        let t1 = Table::open(p1.clone()).unwrap();
        let t2 = Table::open(p2.clone()).unwrap();
        let part_bytes = t1.retained_owned_metadata_bytes().unwrap()
            + t2.retained_owned_metadata_bytes().unwrap();
        let concat = Table::concat(vec![t1, t2]).unwrap();
        concat.save(TableOptions::new(&joined_path)).unwrap();
        drop(concat);
        let opened = Table::open(TableOptions::new(&joined_path)).unwrap();
        let concat_bytes = opened.retained_owned_metadata_bytes().unwrap();
        assert!(concat_bytes > part_bytes);

        let named_path = tmp.path().join("named_group.tbl");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut short_tbl = Table::with_schema(schema.clone());
        short_tbl
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        let short_path = tmp.path().join("short_group.tbl");
        short_tbl
            .save(
                TableOptions::new(&short_path)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_data_manager_group("g"),
            )
            .unwrap();
        let long_group = "g".repeat(256);
        short_tbl
            .save(
                TableOptions::new(&named_path)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_data_manager_group(&long_group),
            )
            .unwrap();
        let short_open = Table::open(TableOptions::new(&short_path)).unwrap();
        let long_open = Table::open(TableOptions::new(&named_path)).unwrap();
        assert!(
            long_open.retained_read_metadata_bytes().unwrap()
                >= short_open.retained_read_metadata_bytes().unwrap() + 200
        );
    }
}
