// SPDX-License-Identifier: LGPL-3.0-or-later
//! Object operations relative to a pinned processing-set directory.

use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path};
use std::ptr::NonNull;

use casa_observation::ObservationError;

use super::metadata::storage;
use super::read::Msv4Observation;

impl Msv4Observation {
    pub(in crate::observation_io) fn held_directory(&self) -> &File {
        &self.directory
    }

    /// Workspace to decode the held processing-set root's current group metadata.
    ///
    /// # Errors
    /// The root metadata's regular file or its length cannot be read.
    pub fn continuation_root_metadata_bytes(&self) -> Result<usize, ObservationError> {
        let file = read(&self.directory, OsStr::new("zarr.json")).map_err(storage)?;
        let bytes = file.metadata().map_err(storage)?.len();
        Ok(super::GROUP_METADATA_OVERHEAD
            .saturating_add(super::decoded_group_metadata_bytes(bytes)))
    }
}

fn name(value: &OsStr) -> io::Result<CString> {
    CString::new(value.as_bytes()).map_err(|_| io::Error::other("invalid Zarr object name"))
}

pub(super) fn open_at(directory: &File, name: &CStr, flags: libc::c_int) -> io::Result<File> {
    open_with_flags(directory, name, flags | libc::O_NOFOLLOW)
}

fn open_with_flags(directory: &File, name: &CStr, flags: libc::c_int) -> io::Result<File> {
    // SAFETY: the directory and name outlive openat. mode is promoted as
    // required for variadic calls and is used only with O_CREAT.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NONBLOCK,
            0o666 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a descriptor with no other owner.
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn open_child(parent: &File, name: &CStr) -> io::Result<File> {
    open_at(parent, name, libc::O_RDONLY | libc::O_DIRECTORY)
}

/// A stream of entry names from a held directory descriptor.
pub(super) struct DirectoryEntries(NonNull<libc::DIR>);

impl DirectoryEntries {
    pub(super) fn open(directory: &File) -> io::Result<Self> {
        // Opening '.' gives this stream its own directory offset.
        let scan = open_child(directory, c".")?;
        // SAFETY: scan is a live descriptor for a directory.
        let stream = unsafe { libc::fdopendir(scan.as_raw_fd()) };
        let stream = NonNull::new(stream).ok_or_else(io::Error::last_os_error)?;
        // fdopendir takes ownership on success.
        let _ = scan.into_raw_fd();
        Ok(Self(stream))
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(super) fn next_name(&mut self) -> io::Result<Option<&CStr>> {
        Ok(self.next_entry()?.map(|(name, _)| name))
    }

    /// With a directory-entry type when the filesystem supplies one.
    pub(super) fn next_entry(&mut self) -> io::Result<Option<(&CStr, Option<bool>)>> {
        loop {
            errno::set_errno(errno::Errno(0));
            // SAFETY: this traversal uniquely owns the stream. The name
            // borrows the stream and is consumed before its next read.
            let entry = unsafe { libc::readdir(self.0.as_ptr()) };
            if entry.is_null() {
                let error = errno::errno().0;
                return if error == 0 {
                    Ok(None)
                } else {
                    Err(io::Error::from_raw_os_error(error))
                };
            }
            // SAFETY: a non-null dirent contains a NUL-terminated d_name.
            let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
            if !matches!(name.to_bytes(), b"." | b"..") {
                #[cfg(any(target_os = "linux", target_vendor = "apple"))]
                // SAFETY: entry points to the current dirent until the next read.
                let kind = match unsafe { (*entry).d_type } {
                    libc::DT_UNKNOWN => None,
                    kind => Some(kind == libc::DT_DIR),
                };
                #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
                let kind = None;
                return Ok(Some((name, kind)));
            }
        }
    }
}

impl Drop for DirectoryEntries {
    fn drop(&mut self) {
        // SAFETY: this is the stream's unique owner.
        unsafe { libc::closedir(self.0.as_ptr()) };
    }
}

/// Open `path`'s directory inside `root`, creating absent directories
/// if requested. Only one opened descendant is carried between steps.
pub(super) fn subdirectory(root: &File, path: &Path, create: bool) -> io::Result<(File, bool)> {
    let mut current = root.try_clone()?;
    let mut any_created = false;
    for entry in path.components() {
        let Component::Normal(entry) = entry else {
            return Err(io::Error::other(
                "a Zarr object path must stay within the processing set",
            ));
        };
        let entry = name(entry)?;
        current = match open_child(&current, &entry) {
            Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
                // SAFETY: current names the pinned parent and entry is a C string.
                if unsafe { libc::mkdirat(current.as_raw_fd(), entry.as_ptr(), 0o777) } < 0 {
                    let error = io::Error::last_os_error();
                    if error.kind() != io::ErrorKind::AlreadyExists {
                        return Err(error);
                    }
                }
                any_created = true;
                open_child(&current, &entry)?
            }
            other => other?,
        };
    }
    Ok((current, any_created))
}

pub(super) fn read(directory: &File, file: &OsStr) -> io::Result<File> {
    let result = open_at(directory, &name(file)?, libc::O_RDONLY)?;
    if !result.metadata()?.is_file() {
        return Err(io::Error::other("a Zarr object must be a regular file"));
    }
    Ok(result)
}

/// Open a regular Zarr object without following symlinks at any depth.
pub(super) fn read_key(root: &File, key: &Path) -> io::Result<(File, u64)> {
    if !key
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(io::Error::other(
            "a Zarr object path must stay within the processing set",
        ));
    }
    #[cfg(target_vendor = "apple")]
    let file = open_with_flags(
        root,
        &name(key.as_os_str())?,
        libc::O_RDONLY | libc::O_NOFOLLOW_ANY,
    )?;
    #[cfg(not(target_vendor = "apple"))]
    let file = {
        let (parent, filename) = key
            .parent()
            .zip(key.file_name())
            .ok_or_else(|| io::Error::other("expected a relative Zarr object path"))?;
        let (directory, _) = subdirectory(root, parent, false)?;
        open_at(&directory, &name(filename)?, libc::O_RDONLY)?
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::other("a Zarr object must be a regular file"));
    }
    Ok((file, metadata.len()))
}

/// Count the Zarr headers within `depth` levels of a held directory.
pub(super) fn header_tree_summary(directory: &File, depth: usize) -> io::Result<(usize, usize)> {
    let root = header_bytes(directory)?;
    let mut max_doc = root;
    if depth > 0 {
        let mut entries = DirectoryEntries::open(directory)?;
        while let Some((name, directory_kind)) = entries.next_entry()? {
            if directory_kind == Some(false) {
                continue;
            }
            match open_child(directory, name) {
                Ok(child) => {
                    let (_, child_max) = header_tree_summary(&child, depth - 1)?;
                    max_doc = max_doc.max(child_max);
                }
                Err(error) if is_missing_directory(&error) => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok((root, max_doc))
}

fn header_bytes(directory: &File) -> io::Result<usize> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: directory is live, the name is constant, and stat points to
    // writable space for the complete C structure.
    let result = unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            c"zarr.json".as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if result < 0 {
        let error = io::Error::last_os_error();
        return if error.kind() == io::ErrorKind::NotFound {
            Ok(0)
        } else {
            Err(error)
        };
    }
    // SAFETY: fstatat succeeded and initialized stat.
    let stat = unsafe { stat.assume_init() };
    if stat.st_mode & libc::S_IFMT != libc::S_IFREG {
        return Err(io::Error::other("a Zarr header must be a regular file"));
    }
    Ok(usize::try_from(stat.st_size).unwrap_or(usize::MAX))
}

pub(super) fn is_missing_directory(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    ) || error.raw_os_error() == Some(libc::ELOOP)
}

pub(super) fn array_metadata_bytes(root: &File, array: &str) -> Result<usize, ObservationError> {
    let path = Path::new(array.trim_start_matches('/'));
    let (directory, _) = subdirectory(root, path, false).map_err(storage)?;
    let document = read(&directory, OsStr::new("zarr.json")).map_err(storage)?;
    let bytes = document.metadata().map_err(storage)?.len();
    Ok(usize::try_from(bytes).unwrap_or(usize::MAX))
}

pub(super) fn create(directory: &File, file: &OsStr) -> io::Result<File> {
    open_at(
        directory,
        &name(file)?,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
    )
}

pub(super) fn rename(directory: &File, source: &OsStr, target: &OsStr) -> io::Result<()> {
    let (source, target) = (name(source)?, name(target)?);
    // SAFETY: the held directory and both names outlive renameat.
    let result = unsafe {
        libc::renameat(
            directory.as_raw_fd(),
            source.as_ptr(),
            directory.as_raw_fd(),
            target.as_ptr(),
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub(super) fn erase(directory: &File, file: &OsStr) -> io::Result<bool> {
    let file = name(file)?;
    // SAFETY: the directory and name outlive unlinkat.
    if unsafe { libc::unlinkat(directory.as_raw_fd(), file.as_ptr(), 0) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::NotFound {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn held_reads_and_header_count_do_not_follow_directory_symlinks() {
        let scratch = tempfile::tempdir().expect("scratch");
        let root = scratch.path().join("root");
        let nested = root.join("nested");
        let outside = scratch.path().join("other");
        fs::create_dir_all(&nested).expect("nested directory");
        fs::create_dir(&outside).expect("outside directory");
        fs::write(nested.join("zarr.json"), b"inside").expect("nested header");
        fs::write(outside.join("zarr.json"), b"outside").expect("outside header");
        symlink(&outside, root.join("alias")).expect("descendant symlink");
        let directory = File::open(&root).expect("held root");

        let (_, size) = read_key(&directory, Path::new("nested/zarr.json")).expect("held header");
        assert_eq!(size, 6);
        assert!(read_key(&directory, Path::new("alias/zarr.json")).is_err());
        assert!(read_key(&directory, Path::new("../other/zarr.json")).is_err());
        assert_eq!(header_tree_summary(&directory, 1).unwrap(), (0, 6));
    }
}
