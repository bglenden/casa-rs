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
    _locks: Vec<TableWriteLock>,
    exchange_target_dir: bool,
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
        let metadata = match target.symlink_metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(Self {
                    _locks: Vec::new(),
                    exchange_target_dir: false,
                });
            }
            Err(source) => {
                return Err(ImageReplacementError::Io {
                    path: target.to_path_buf(),
                    source,
                });
            }
        };
        if !metadata.is_dir() || !target.join("table.dat").is_file() {
            return Ok(Self {
                _locks: Vec::new(),
                exchange_target_dir: metadata.is_dir(),
            });
        }
        let locks =
            lock_table_tree_for_exclusive_replacement(target).map_err(|error| match error {
                TableError::LockFailed { path, message } => ImageReplacementError::InUse {
                    image: target.to_path_buf(),
                    table: PathBuf::from(path),
                    reason: message,
                },
                TableError::LockIo { path, message } => ImageReplacementError::Io {
                    path: PathBuf::from(path),
                    source: std::io::Error::other(message),
                },
                other => ImageReplacementError::Io {
                    path: target.to_path_buf(),
                    source: std::io::Error::other(other.to_string()),
                },
            })?;
        Ok(Self {
            _locks: locks,
            exchange_target_dir: true,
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
    /// Returns an I/O error if the directory swap or rename fails.
    pub fn publish_directory(&self, staging: &Path, target: &Path) -> std::io::Result<()> {
        if self.exchange_target_dir {
            exchange_directories(staging, target)
        } else {
            rename_without_replacing(staging, target)
        }
    }
}
