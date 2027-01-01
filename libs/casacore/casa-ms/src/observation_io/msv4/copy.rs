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
    use std::ffi::OsStr;
    use std::fs::{self, File};
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::path::Path;

    use super::super::bound_root;

    struct Cleanup<'a>(Option<&'a Path>);

    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            if let Some(path) = self.0 {
                remove_created_tree(path);
            }
        }
    }

    fn remove_created_tree(path: &Path) {
        let Ok(meta) = fs::symlink_metadata(path) else {
            return;
        };
        if meta.is_dir() {
            let mode = meta.permissions().mode();
            if mode & 0o700 != 0o700 {
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o700));
            }
            if let Ok(entries) = fs::read_dir(path) {
                for entry in entries.flatten() {
                    remove_created_tree(&entry.path());
                }
            }
            let _ = fs::remove_dir(path);
        } else {
            let _ = fs::remove_file(path);
        }
    }

    pub(super) fn copy(
        source: &File,
        destination: &Path,
        preserve_permissions: bool,
    ) -> io::Result<()> {
        let entries = bound_root::DirectoryEntries::open(source)?;
        fs::create_dir(destination)?;
        let mut cleanup = Cleanup(Some(destination));
        let dest_meta = fs::symlink_metadata(destination)?;
        let dest_root_id = (dest_meta.dev(), dest_meta.ino());
        copy_entries(
            source,
            entries,
            destination,
            dest_root_id,
            preserve_permissions,
        )?;
        cleanup.0 = None;
        Ok(())
    }

    fn copy_tree(
        source: &File,
        destination: &Path,
        dest_root_id: (u64, u64),
        preserve_permissions: bool,
    ) -> io::Result<()> {
        let entries = bound_root::DirectoryEntries::open(source)?;
        fs::create_dir(destination)?;
        copy_entries(
            source,
            entries,
            destination,
            dest_root_id,
            preserve_permissions,
        )
    }

    fn copy_entries(
        source: &File,
        mut entries: bound_root::DirectoryEntries,
        destination: &Path,
        dest_root_id: (u64, u64),
        preserve_permissions: bool,
    ) -> io::Result<()> {
        while let Some(name) = entries.next_name()? {
            let mut object = bound_root::open_at(source, name, libc::O_RDONLY)?;
            let path = destination.join(OsStr::from_bytes(name.to_bytes()));
            let metadata = object.metadata()?;
            if metadata.is_dir() {
                if (metadata.dev(), metadata.ino()) == dest_root_id {
                    return Err(io::Error::other(
                        "copy destination cannot lie inside source",
                    ));
                }
                copy_tree(&object, &path, dest_root_id, preserve_permissions)?;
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

    #[cfg(test)]
    mod tests {
        use std::os::unix::fs::symlink;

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

        #[test]
        fn copy_refuses_symlinks_and_cleans_up_partial_destination() -> io::Result<()> {
            let scratch = tempfile::tempdir()?;
            let source = scratch.path().join("source");
            let ro = source.join("ro");
            fs::create_dir_all(&ro)?;
            fs::write(ro.join("file"), b"payload")?;
            let outside = scratch.path().join("outside");
            fs::write(&outside, b"secret")?;
            symlink(&outside, source.join("link"))?;
            fs::set_permissions(&ro, fs::Permissions::from_mode(0o555))?;
            let held = casa_tables::publication::open_directory_identity(&source)?;

            let stage = scratch.path().join("stage");
            let result = copy(&held, &stage, true);
            fs::set_permissions(&ro, fs::Permissions::from_mode(0o755))?;
            assert!(result.is_err());
            assert!(
                fs::symlink_metadata(&stage).is_err(),
                "partial destination must be removed after failed copy"
            );
            Ok(())
        }

        #[test]
        fn copy_refuses_destination_inside_source_and_cleans_up() -> io::Result<()> {
            let scratch = tempfile::tempdir()?;
            let source = scratch.path().join("source");
            fs::create_dir_all(source.join("sub"))?;
            fs::write(source.join("sub/data"), b"keep")?;
            let held = casa_tables::publication::open_directory_identity(&source)?;

            let nested = source.join("nested_stage");
            assert!(copy(&held, &nested, false).is_err());
            assert!(fs::symlink_metadata(&nested).is_err());
            assert_eq!(fs::read(source.join("sub/data"))?, b"keep");
            Ok(())
        }

        #[test]
        fn copy_preserves_preexisting_destination_on_already_exists() -> io::Result<()> {
            let scratch = tempfile::tempdir()?;
            let source = scratch.path().join("source");
            fs::create_dir_all(&source)?;
            fs::write(source.join("a"), b"src")?;
            let stage = scratch.path().join("stage");
            fs::create_dir_all(&stage)?;
            fs::write(stage.join("marker"), b"existing")?;
            let held = casa_tables::publication::open_directory_identity(&source)?;

            let err = copy(&held, &stage, false).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read(stage.join("marker"))?, b"existing");
            Ok(())
        }
    }
}
