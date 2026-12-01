// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use std::collections::HashSet;

impl Table {
    /// A saved concatenation reads physical member tables after open.
    /// Retain their ordinary handles for the full lifetime of the wrapper.
    pub(super) fn open_automatic_parts(
        path: &Path,
        ancestors: Option<&mut HashSet<PathBuf>>,
        reservations: Option<&[crate::lock::DelegatedTableWrite]>,
        attempts: Option<u32>,
    ) -> Result<Vec<Self>, TableError> {
        let Some(ancestors) = ancestors else {
            return Ok(Vec::new());
        };
        if !Self::has_concatenated_parts(path)? {
            return Ok(Vec::new());
        }

        let identity = std::fs::canonicalize(path).map_err(crate::storage::StorageError::from)?;
        if ancestors.len() >= 128 || !ancestors.insert(identity.clone()) {
            return Err(TableError::Storage(
                "concatenation is cyclic or exceeds the maximum nesting depth".into(),
            ));
        }

        let paths = Self::concatenated_source_paths(path)?.ok_or_else(|| {
            TableError::Storage("concatenation changed while opening; reopen it".into())
        })?;
        let mut opened_paths = HashSet::new();
        let parts = paths
            .into_iter()
            .filter(|path| opened_paths.insert(path.clone()))
            .map(|path| {
                Self::open_automatic_part(
                    TableOptions::new(path),
                    reservations,
                    ancestors,
                    attempts,
                )
            })
            .collect();
        ancestors.remove(&identity);
        parts
    }

    pub(super) fn lock_automatic_parts(
        &mut self,
        lock_type: LockType,
        attempts: u32,
    ) -> Result<bool, TableError> {
        let mut reacquired = false;
        for part in &mut self.automatic_parts {
            reacquired |= !part.has_lock(lock_type);
            if !part.lock(lock_type, attempts)? {
                return Ok(false);
            }
        }
        if reacquired && !self.holds_unflushed_changes() {
            let path = self.source_path.clone().expect("saved concatenation");
            self.reload_disk_state_at(&path)?;
        }
        Ok(true)
    }
}
