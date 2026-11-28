// SPDX-License-Identifier: LGPL-3.0-or-later
//! Copy complete processing-set objects from a held directory into a stage.

use std::fs::File;
use std::path::Path;

use super::super::ObservationError;

/// Copy the processing set in `source` to a fresh private `destination`.
/// Relative file and directory lookups use the held directory, including
/// when someone renames the original processing-set path. Symbolic links
/// inside the set are refused. The caller owns staging and publication.
/// A replacement preserves permissions, while a separate derived product
/// uses permissions from its normal creation environment.
///
/// # Errors
/// A directory or object cannot be read or copied, its type differs from
/// the local Zarr profile, or the host lacks descriptor-relative copying.
pub fn copy_held_msv4(
    source: &File,
    destination: &Path,
    preserve_permissions: bool,
) -> Result<(), ObservationError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        traversal::copy(source, destination, preserve_permissions)
            .map_err(|error| ObservationError::Storage(Box::new(error)))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (source, destination, preserve_permissions);
        Err(ObservationError::Unsupported {
            what: "copying a held MSv4 directory on this host",
        })
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod traversal {
    use std::ffi::{CStr, OsStr};
    use std::fs::{self, File};
    use std::io;
    use std::os::fd::{AsRawFd, IntoRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::ptr::NonNull;

    use super::super::bound_root;

    pub(super) fn copy(
        source: &File,
        destination: &Path,
        preserve_permissions: bool,
    ) -> io::Result<()> {
        let mut entries = Entries::open(source)?;
        fs::create_dir(destination)?;
        while let Some(name) = entries.next_name()? {
            let mut object = bound_root::open_at(source, name, libc::O_RDONLY)?;
            let path = destination.join(OsStr::from_bytes(name.to_bytes()));
            let metadata = object.metadata()?;
            if metadata.is_dir() {
                copy(&object, &path, preserve_permissions)?;
            } else if metadata.is_file() {
                let mut output = File::create_new(path)?;
                io::copy(&mut object, &mut output)?;
                if preserve_permissions {
                    output.set_permissions(metadata.permissions())?;
                }
            } else {
                return Err(io::Error::other(
                    "a processing set object must be a file or directory",
                ));
            }
        }
        if preserve_permissions {
            fs::set_permissions(destination, source.metadata()?.permissions())?;
        }
        Ok(())
    }

    struct Entries(NonNull<libc::DIR>);

    impl Entries {
        fn open(directory: &File) -> io::Result<Self> {
            // Opening '.' gives this stream its own directory offset.
            let scan = bound_root::open_at(directory, c".", libc::O_RDONLY | libc::O_DIRECTORY)?;
            // SAFETY: scan is a live descriptor for a directory.
            let stream = unsafe { libc::fdopendir(scan.as_raw_fd()) };
            let stream = NonNull::new(stream).ok_or_else(io::Error::last_os_error)?;
            // fdopendir takes ownership on success. Entries closes it.
            let _ = scan.into_raw_fd();
            Ok(Self(stream))
        }

        fn next_name(&mut self) -> io::Result<Option<&CStr>> {
            loop {
                // SAFETY: only this traversal advances its stream. errno
                // is local to this thread. The returned name borrows the
                // stream and must be consumed before its next read.
                let name = unsafe {
                    *errno() = 0;
                    let entry = libc::readdir(self.0.as_ptr());
                    if entry.is_null() {
                        return if *errno() == 0 {
                            Ok(None)
                        } else {
                            Err(io::Error::last_os_error())
                        };
                    }
                    CStr::from_ptr((*entry).d_name.as_ptr())
                };
                if !matches!(name.to_bytes(), b"." | b"..") {
                    return Ok(Some(name));
                }
            }
        }
    }

    impl Drop for Entries {
        fn drop(&mut self) {
            // SAFETY: this is the stream's unique owner.
            unsafe { libc::closedir(self.0.as_ptr()) };
        }
    }

    unsafe fn errno() -> *mut libc::c_int {
        #[cfg(target_os = "linux")]
        // SAFETY: libc returns the current thread's errno location.
        unsafe {
            libc::__errno_location()
        }
        #[cfg(target_os = "macos")]
        // SAFETY: libc returns the current thread's errno location.
        unsafe {
            libc::__error()
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn copy_remains_on_its_held_directory_after_a_name_switch() -> io::Result<()> {
            let scratch = tempfile::tempdir()?;
            let source = scratch.path().join("source");
            fs::create_dir_all(source.join("array/c"))?;
            fs::write(source.join("array/c/0"), b"original")?;
            let held = casa_tables::publication::open_directory_identity(&source)?;
            fs::rename(&source, scratch.path().join("displaced"))?;
            fs::create_dir_all(source.join("array/c"))?;
            fs::write(source.join("array/c/0"), b"foreign")?;

            let stage = scratch.path().join("stage");
            copy(&held, &stage, false)?;
            assert_eq!(fs::read(stage.join("array/c/0"))?, b"original");
            assert_eq!(fs::read(source.join("array/c/0"))?, b"foreign");
            Ok(())
        }
    }
}
