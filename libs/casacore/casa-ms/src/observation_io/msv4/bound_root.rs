// SPDX-License-Identifier: LGPL-3.0-or-later
//! Object operations relative to a pinned processing-set directory.

use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::io;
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
    // SAFETY: the directory and name outlive openat. mode is promoted as
    // required for variadic calls and is used only with O_CREAT.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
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

    pub(super) fn next_name(&mut self) -> io::Result<Option<&CStr>> {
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
                return Ok(Some(name));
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
