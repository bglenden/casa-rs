// SPDX-License-Identifier: LGPL-3.0-or-later

//! Preflight replacement guard for persisted CASA images and their subtables.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use casa_tables::{
    TableError, TableWriteLock,
    publication::{
        exchange_directories, lock_table_tree_for_exclusive_replacement, rename_without_replacing,
    },
};

/// Why an existing CASA image on disk cannot be locked for replacement.
#[derive(Debug, thiserror::Error)]
pub enum ImageReplacementError {
    /// The image or one of its subtables (`mask0`, `logtable`, ...) is held
    /// open by another process or by a locked handle in this process.
    #[error("cannot replace {} while {} is open ({reason})", image.display(), table.display())]
    InUse {
        /// The top-level image directory targeted for replacement.
        image: PathBuf,
        /// The held image or subtable directory.
        table: PathBuf,
        /// Why the table was reported in use.
        reason: String,
    },
    /// Probing or locking the target image failed with an I/O error.
    #[error("locking {}: {source}", path.display())]
    Io {
        /// Path where locking failed.
        path: PathBuf,
        /// Underlying I/O or lock-file error.
        #[source]
        source: std::io::Error,
    },
}

/// Exclusive casacore write locks covering a persisted CASA image and its
/// table subtables across directory exchange (#703).
///
/// Acquiring this guard before exchanging an existing image directory prevents
/// replacing an image while a casacore reader (including one that has not yet
/// lazily opened `mask0` or `logtable`) or an open `casa-rs` handle holds it.
#[derive(Debug, Default)]
pub struct ImageReplacementLock {
    locks: Vec<TableWriteLock>,
    exchange_target_dir: bool,
    target: Option<PathBuf>,
    #[cfg(unix)]
    target_identity: Option<(u64, u64)>,
}

fn strip_trailing_separators(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        normalized.push(component.as_os_str());
    }
    normalized
}

#[cfg(unix)]
fn file_identity(metadata: &std::fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (metadata.dev(), metadata.ino())
}

impl ImageReplacementLock {
    /// Acquire exclusive replacement locks on `target` and its table subtables.
    ///
    /// Absent targets and non-directory entries (such as symlinks) record
    /// `exchange_target_dir = false` so publication uses non-replacing rename
    /// (`rename_without_replacing`), refusing concurrent creations or symlinks.
    /// Existing plain directories without `table.dat` record
    /// `exchange_target_dir = true` without table locks so atomic directory
    /// exchange preserves earlier callers' behavior.
    ///
    /// # Errors
    ///
    /// Returns [`ImageReplacementError::InUse`] when `target` or any table
    /// subtable (`mask0`, `logtable`, etc.) is held open, or
    /// [`ImageReplacementError::Io`] on a filesystem or lock-file failure.
    pub fn acquire(target: &Path) -> Result<Self, ImageReplacementError> {
        let normalized = strip_trailing_separators(target);
        let locked_target = Some(casa_tables::lexical_absolute(&normalized));
        let metadata = match normalized.symlink_metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(Self {
                    locks: Vec::new(),
                    exchange_target_dir: false,
                    target: locked_target,
                    #[cfg(unix)]
                    target_identity: None,
                });
            }
            Err(source) => {
                return Err(ImageReplacementError::Io {
                    path: normalized,
                    source,
                });
            }
        };
        if !metadata.is_dir() {
            return Ok(Self {
                locks: Vec::new(),
                exchange_target_dir: false,
                target: locked_target,
                #[cfg(unix)]
                target_identity: None,
            });
        }
        #[cfg(unix)]
        let target_identity = Some(file_identity(&metadata));
        let control = normalized.join("table.dat");
        let is_table = match control.metadata() {
            Ok(control_meta) => control_meta.is_file(),
            Err(error) if error.kind() == ErrorKind::NotFound => false,
            Err(source) => {
                return Err(ImageReplacementError::Io {
                    path: control,
                    source,
                });
            }
        };
        if !is_table {
            return Ok(Self {
                locks: Vec::new(),
                exchange_target_dir: true,
                target: locked_target,
                #[cfg(unix)]
                target_identity,
            });
        }
        let locks =
            lock_table_tree_for_exclusive_replacement(&normalized).map_err(
                |error| match error {
                    TableError::LockFailed { path, message } => ImageReplacementError::InUse {
                        image: normalized.clone(),
                        table: PathBuf::from(path),
                        reason: message,
                    },
                    TableError::LockIo { path, message } => ImageReplacementError::Io {
                        path: PathBuf::from(path),
                        source: std::io::Error::other(message),
                    },
                    other => ImageReplacementError::Io {
                        path: normalized.clone(),
                        source: std::io::Error::other(other.to_string()),
                    },
                },
            )?;
        Ok(Self {
            locks,
            exchange_target_dir: true,
            target: locked_target,
            #[cfg(unix)]
            target_identity,
        })
    }

    /// Move `staging` into `target` according to whether `target` was an
    /// existing non-symlink directory when this guard was acquired.
    ///
    /// Uses atomic directory exchange when `target` was an existing directory,
    /// or non-replacing rename otherwise so a concurrent creation or symbolic
    /// link cannot be replaced.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `staging` aliases `target`, `target` does not
    /// match the acquired lock or changed identity, or the directory swap or
    /// rename fails.
    pub fn publish_directory(&self, staging: &Path, target: &Path) -> std::io::Result<()> {
        let staging = strip_trailing_separators(staging);
        let target = strip_trailing_separators(target);
        let staging_abs = casa_tables::lexical_absolute(&staging);
        let target_abs = casa_tables::lexical_absolute(&target);
        if staging_abs == target_abs {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "staging and target refer to the same path",
            ));
        }
        if let Some(expected_target) = &self.target
            && target_abs != *expected_target
        {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "replacement lock was acquired for a different target",
            ));
        }
        #[cfg(unix)]
        if let (Ok(staging_meta), Ok(target_meta)) =
            (staging.symlink_metadata(), target.symlink_metadata())
            && file_identity(&staging_meta) == file_identity(&target_meta)
        {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "staging and target refer to the same directory",
            ));
        }
        if self.exchange_target_dir {
            let target_meta = target.symlink_metadata()?;
            if !target_meta.is_dir() {
                return Err(std::io::Error::new(
                    ErrorKind::InvalidInput,
                    "target is no longer a directory",
                ));
            }
            #[cfg(unix)]
            if let Some(expected_id) = self.target_identity
                && file_identity(&target_meta) != expected_id
            {
                return Err(std::io::Error::other(
                    "target directory changed since replacement lock was acquired",
                ));
            }
            if let Some(root_lock) = self.locks.first()
                && !root_lock.matches_table_path(&target)
            {
                return Err(std::io::Error::other(
                    "target image changed since replacement lock was acquired",
                ));
            }
            exchange_directories(&staging, &target)
        } else {
            rename_without_replacing(&staging, &target)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_directory_rejects_self_replace_and_wrong_target() {
        let dir = tempfile::tempdir().unwrap();
        let target_a = dir.path().join("a.image");
        let target_b = dir.path().join("b.image");
        let staging = dir.path().join("stage.image");
        std::fs::create_dir(&target_a).unwrap();
        std::fs::create_dir(&target_b).unwrap();
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(target_a.join("marker"), b"a").unwrap();
        std::fs::write(target_b.join("marker"), b"b").unwrap();

        let guard = ImageReplacementLock::acquire(&target_a).unwrap();
        // Self-replace must be rejected even when exchange_target_dir is true.
        let self_err = guard.publish_directory(&target_a, &target_a).unwrap_err();
        assert_eq!(self_err.kind(), ErrorKind::InvalidInput);
        // Publishing against a different target must be rejected.
        let wrong_err = guard.publish_directory(&staging, &target_b).unwrap_err();
        assert_eq!(wrong_err.kind(), ErrorKind::InvalidInput);
        assert_eq!(std::fs::read(target_a.join("marker")).unwrap(), b"a");
        assert_eq!(std::fs::read(target_b.join("marker")).unwrap(), b"b");
    }

    #[cfg(unix)]
    #[test]
    fn acquire_handles_trailing_slash_symlink_and_unreadable_dir_and_raced_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.image");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link.image");
        symlink(&real, &link).unwrap();
        let link_with_slash = PathBuf::from(format!("{}/", link.display()));
        let link_guard = ImageReplacementLock::acquire(&link_with_slash).unwrap();
        let staged = dir.path().join("staged.image");
        std::fs::create_dir(&staged).unwrap();
        assert!(
            link_guard
                .publish_directory(&staged, &link_with_slash)
                .is_err()
        );
        assert!(link.symlink_metadata().unwrap().is_symlink());

        // Replacing a plain directory with a symlink after acquire is rejected.
        let raced = dir.path().join("raced.image");
        std::fs::create_dir(&raced).unwrap();
        let raced_guard = ImageReplacementLock::acquire(&raced).unwrap();
        std::fs::remove_dir(&raced).unwrap();
        symlink(&real, &raced).unwrap();
        assert!(raced_guard.publish_directory(&staged, &raced).is_err());

        // An unreadable image directory must report Io, not silently skip locking.
        let unreadable = dir.path().join("unreadable.image");
        std::fs::create_dir(&unreadable).unwrap();
        std::fs::write(unreadable.join("table.dat"), b"dummy").unwrap();
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
        let err = ImageReplacementLock::acquire(&unreadable).unwrap_err();
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(err, ImageReplacementError::Io { .. }), "{err:?}");
    }
}
