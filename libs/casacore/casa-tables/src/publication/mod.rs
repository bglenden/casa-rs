// SPDX-License-Identifier: LGPL-3.0-or-later
//! Filesystem publication of staged casacore data products.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::ffi::CString;
use std::path::{Path, PathBuf};

use crate::{TableError, TableWriteLock};

mod copy_tree;
pub use copy_tree::{
    copy_locked_external_tree, copy_locked_table_tree, copy_locked_table_tree_with_shared_files,
    preserve_replacement_tree_entries, private_table_file_metadata, table_manager_file_sequence,
    write_private_table_preserving_modes,
};

/// Replace a physical Int32 column in an exclusively owned private stage.
/// Returns `false` for unsupported layouts so the caller can use its general
/// table writer. StandardStMan retains the descriptor and bucket layout.
/// The caller must discard the stage on error and publish only on success.
/// # Errors
/// The descriptor or data buckets cannot be read or the payload cannot be
/// safely updated. A fresh Table handle must read the updated values.
#[doc(hidden)]
pub fn replace_private_int32_column(
    table: &Path,
    column: &str,
    values: &[i32],
) -> Result<bool, TableError> {
    crate::storage::row_changes::replace_private_int32_column(table, column, values)
        .map_err(Into::into)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod bound_file;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use bound_file::{
    StagedDirectoryFile, open_regular_directory_entry, open_symlink_directory_entry,
};

pub(crate) fn sync_publication_file(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::AsRawFd;

        use std::io;

        // Match casacore's ordinary fsync. File::sync_all requests a
        // device-level F_FULLFSYNC on Apple.
        loop {
            // SAFETY: the borrowed file keeps the descriptor alive.
            if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
    #[cfg(not(target_vendor = "apple"))]
    file.sync_all()
}

/// Keep a directory's filesystem identity alive without listing its entries.
///
/// # Errors
/// Returns an I/O error when the path cannot be opened as a directory.
#[cfg(unix)]
pub fn open_directory_identity(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    #[cfg(target_os = "linux")]
    let flags = libc::O_PATH | libc::O_DIRECTORY;
    #[cfg(target_os = "macos")]
    let flags = libc::O_SEARCH | libc::O_DIRECTORY;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let flags = libc::O_DIRECTORY;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(flags)
        .open(path)
}

/// Lock an existing casacore table and its physical subtables for replacement.
/// Keep the returned guards alive through publication.
///
/// # Errors
/// Returns an error for unreadable paths or any live table in the tree.
pub fn lock_table_tree_for_replacement(root: &Path) -> Result<Vec<TableWriteLock>, TableError> {
    lock_table_tree_for_replacement_with_held(root, &BTreeMap::new())
}

/// Lock an existing casacore table and its physical subtables for replacement,
/// also refusing any table currently held open in this process (even without an
/// active access lock).
///
/// Checking in-process holders before acquiring write locks avoids taking a
/// transient write lock on a parent table that is already held open. Keep the
/// returned guards alive through publication.
///
/// # Errors
/// Returns an error for unreadable paths or any table held in this process or
/// another process.
pub fn lock_table_tree_for_exclusive_replacement(
    root: &Path,
) -> Result<Vec<TableWriteLock>, TableError> {
    lock_table_tree_inner(root, &BTreeMap::new(), true)
}

/// Lock a table tree while reusing the caller's verified write guards.
/// The caller must retain both its write guards and the returned guards
/// until replacement is complete.
pub fn lock_table_tree_for_replacement_with_held(
    root: &Path,
    held: &BTreeMap<PathBuf, TableWriteLock>,
) -> Result<Vec<TableWriteLock>, TableError> {
    lock_table_tree_inner(root, held, false)
}

fn lock_table_tree_inner(
    root: &Path,
    held: &BTreeMap<PathBuf, TableWriteLock>,
    refuse_in_process_handles: bool,
) -> Result<Vec<TableWriteLock>, TableError> {
    let mut pending = vec![root.to_owned()];
    let mut locks = Vec::new();
    while let Some(directory) = pending.pop() {
        let io_error = |error: std::io::Error| TableError::LockIo {
            path: directory.display().to_string(),
            message: error.to_string(),
        };
        if directory == root || directory.join("table.dat").is_file() {
            if refuse_in_process_handles && directory_held_in_process(&directory)? {
                return Err(TableError::LockFailed {
                    path: directory.display().to_string(),
                    message: "table is held open in this process".into(),
                });
            }
            let lock = if let Some(lock) = held.get(&directory) {
                if !lock.matches_table_path(&directory) {
                    return Err(TableError::LockFailed {
                        path: directory.display().to_string(),
                        message: "table or lock was replaced".into(),
                    });
                }
                lock
            } else {
                locks.push(TableWriteLock::acquire_to_reread(&directory, 1)?);
                locks.last().expect("replacement guard was just acquired")
            };
            if lock.is_multi_used() {
                return Err(TableError::LockFailed {
                    path: directory.display().to_string(),
                    message: "table is open in another process".into(),
                });
            }
            if refuse_in_process_handles && lock.is_shared_in_process() {
                return Err(TableError::LockFailed {
                    path: directory.display().to_string(),
                    message: "table is held open in this process".into(),
                });
            }
        }
        let mut children = Vec::new();
        for entry in directory.read_dir().map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            if entry.file_type().map_err(io_error)?.is_dir() {
                children.push(entry.path());
            }
        }
        children.sort();
        children.reverse();
        pending.extend(children);
    }
    Ok(locks)
}

#[cfg(unix)]
fn directory_held_in_process(directory: &Path) -> Result<bool, TableError> {
    match crate::table_holder(directory) {
        Ok(Some(crate::TableHolder::ThisProcess)) => Ok(true),
        Ok(_) => Ok(false),
        Err(error) => Err(TableError::LockIo {
            path: directory.display().to_string(),
            message: error.to_string(),
        }),
    }
}

#[cfg(not(unix))]
fn directory_held_in_process(_: &Path) -> Result<bool, TableError> {
    Ok(false)
}

/// Check write access to an existing publication path as the current process.
///
/// # Errors
/// Returns an I/O error if the path is absent or cannot be written.
#[cfg(unix)]
pub fn check_write_access(path: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("publication path contains NUL"))?;
    // SAFETY: the C string is valid for the duration of the access check.
    let status =
        unsafe { libc::faccessat(libc::AT_FDCWD, path.as_ptr(), libc::W_OK, libc::AT_EACCESS) };
    (status == 0)
        .then_some(())
        .ok_or_else(std::io::Error::last_os_error)
}

/// Check write access to an existing publication path.
///
/// # Errors
/// Returns an I/O error if the path is absent or read-only.
#[cfg(not(unix))]
pub fn check_write_access(path: &Path) -> std::io::Result<()> {
    if path.metadata()?.permissions().readonly() {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    } else {
        Ok(())
    }
}

/// Move a staged directory to a new path without replacing it on Linux or macOS.
///
/// # Errors
/// Returns an I/O error if either path is invalid or the destination exists.
#[cfg(target_os = "macos")]
pub fn rename_without_replacing(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let from = CString::new(from.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("staging path contains NUL"))?;
    let to = CString::new(to.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("destination path contains NUL"))?;
    // SAFETY: both C strings remain valid for the duration of this call.
    let status = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    (status == 0)
        .then_some(())
        .ok_or_else(std::io::Error::last_os_error)
}

/// Move a staged directory to a new path without replacing it on Linux or macOS.
///
/// # Errors
/// Returns an I/O error if either path is invalid or the destination exists.
#[cfg(target_os = "linux")]
pub fn rename_without_replacing(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let from = CString::new(from.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("staging path contains NUL"))?;
    let to = CString::new(to.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("destination path contains NUL"))?;
    // SAFETY: both C strings remain valid for the duration of this call.
    let status = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    (status == 0)
        .then_some(())
        .ok_or_else(std::io::Error::last_os_error)
}

/// Check that the destination is absent, then move a staged directory there.
///
/// # Errors
/// Returns an I/O error if either path is invalid or the destination exists.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn rename_without_replacing(from: &Path, to: &Path) -> std::io::Result<()> {
    if to.symlink_metadata().is_ok() {
        return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists));
    }
    std::fs::rename(from, to)
}

/// Exchange the directories at `staging` and `target` in one atomic call
/// (Linux `renameat2(RENAME_EXCHANGE)`, macOS `renamex_np(RENAME_SWAP)`):
/// afterwards each path names what the other did, and no moment exists at
/// which `target` is missing. Elsewhere it is `std::io::ErrorKind::Unsupported`.
///
/// # Errors
///
/// When either path does not exist, they are on different filesystems, or
/// the filesystem cannot exchange directories.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn exchange_directories(staging: &Path, target: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let staging = CString::new(staging.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("staging path contains NUL"))?;
    let target = CString::new(target.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::other("target path contains NUL"))?;
    exchange_paths_at(libc::AT_FDCWD, &staging, &target)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn exchange_paths_at(
    directory: i32,
    staging: &std::ffi::CStr,
    target: &std::ffi::CStr,
) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    // SAFETY: both C strings and the directory descriptor stay valid.
    let status = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            directory,
            staging.as_ptr(),
            directory,
            target.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    #[cfg(target_os = "macos")]
    // SAFETY: both C strings and the directory descriptor stay valid.
    let status = unsafe {
        libc::renameatx_np(
            directory,
            staging.as_ptr(),
            directory,
            target.as_ptr(),
            libc::RENAME_SWAP,
        )
    };
    (status == 0)
        .then_some(())
        .ok_or_else(std::io::Error::last_os_error)
}

/// Exchange the directories at `staging` and `target` in one atomic call
/// (Linux `renameat2(RENAME_EXCHANGE)`, macOS `renamex_np(RENAME_SWAP)`):
/// afterwards each path names what the other did, and no moment exists at
/// which `target` is missing. Elsewhere it is `std::io::ErrorKind::Unsupported`.
///
/// # Errors
///
/// When either path does not exist, they are on different filesystems, or
/// the filesystem cannot exchange directories.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn exchange_directories(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "atomic non-empty directory exchange is unavailable",
    ))
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn open_directory_identity_accepts_directory_and_rejects_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        assert!(open_directory_identity(dir.path()).is_ok());
        let file = dir.path().join("plain.txt");
        fs::write(&file, b"data").unwrap();
        assert!(open_directory_identity(&file).is_err());
    }

    #[test]
    fn rename_without_replacing_rejects_existing_targets_and_dangling_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let existing = dir.path().join("existing");
        let dangling = dir.path().join("dangling");
        let dest = dir.path().join("dest");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("marker"), b"ok").unwrap();
        fs::create_dir(&existing).unwrap();
        symlink("nonexistent", &dangling).unwrap();

        assert!(rename_without_replacing(&src, &existing).is_err());
        assert!(rename_without_replacing(&src, &dangling).is_err());
        assert!(rename_without_replacing(&src, &src).is_err());

        rename_without_replacing(&src, &dest).unwrap();
        assert!(!src.exists());
        assert_eq!(fs::read(dest.join("marker")).unwrap(), b"ok");
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn exchange_directories_atomically_swaps_contents_and_rejects_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        let missing = dir.path().join("missing");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        fs::write(first.join("id"), b"1").unwrap();
        fs::write(second.join("id"), b"2").unwrap();

        assert!(exchange_directories(&first, &missing).is_err());
        exchange_directories(&first, &second).unwrap();
        assert_eq!(fs::read(first.join("id")).unwrap(), b"2");
        assert_eq!(fs::read(second.join("id")).unwrap(), b"1");
    }

    #[test]
    fn check_write_access_and_deterministic_tree_locking() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("table");
        for sub in ["", "Z_SUB", "A_SUB"] {
            let path = root.join(sub);
            fs::create_dir_all(&path).unwrap();
            fs::write(path.join("table.dat"), b"0").unwrap();
        }
        check_write_access(&root).unwrap();
        assert!(check_write_access(&dir.path().join("absent")).is_err());

        let locks = lock_table_tree_for_replacement(&root).unwrap();
        let names: Vec<_> = locks
            .iter()
            .map(|lock| lock.path().strip_prefix(&root).unwrap().to_path_buf())
            .collect();
        assert_eq!(
            names,
            vec![
                PathBuf::from(""),
                PathBuf::from("A_SUB"),
                PathBuf::from("Z_SUB")
            ]
        );
    }
}
