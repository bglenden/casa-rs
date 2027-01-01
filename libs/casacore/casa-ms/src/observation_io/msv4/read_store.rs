// SPDX-License-Identifier: LGPL-3.0-or-later
//! A Zarr reader and the directory tree its metadata preflight scans.

use std::fs;
#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
#[cfg(unix)]
use std::sync::Arc;

use casa_observation::ObservationError;
use zarrs::filesystem::FilesystemStore;
use zarrs::storage::byte_range::{ByteRange, ByteRangeIterator};
use zarrs::storage::{
    MaybeBytes, MaybeBytesIterator, ReadableStorageTraits, StorageError, StoreKey,
};

use super::metadata::storage;
#[cfg(unix)]
use super::{bound_root, store::ReplacingStore};

/// Ordinary reads use the Zarr filesystem store. A held catalogue reads
/// its coordinates, node metadata and directory entries through one root.
pub(super) enum ReadStore {
    Path(FilesystemStore),
    #[cfg(unix)]
    Held {
        root: Arc<File>,
        reader: ReplacingStore,
    },
}

impl ReadStore {
    pub(super) fn open_path(path: &Path) -> Result<Self, ObservationError> {
        Ok(Self::Path(FilesystemStore::new(path).map_err(storage)?))
    }

    #[cfg(unix)]
    pub(super) fn open_held(root: Arc<File>) -> Result<Self, ObservationError> {
        let reader = ReplacingStore::new(root.clone()).map_err(storage)?;
        Ok(Self::Held { root, reader })
    }

    pub(super) fn held_bytes(&self, path_bytes: usize) -> usize {
        size_of::<Self>().saturating_add(match self {
            Self::Path(_) => path_bytes,
            #[cfg(unix)]
            Self::Held { .. } => {
                ReplacingStore::read_handle_bytes().saturating_sub(size_of::<ReplacingStore>())
            }
        })
    }

    fn reader(&self) -> &dyn ReadableStorageTraits {
        match self {
            Self::Path(store) => store,
            #[cfg(unix)]
            Self::Held { reader, .. } => reader,
        }
    }

    /// Open `key`'s underlying file and length directly for streaming/range reads,
    /// bypassing `zarrs_filesystem`'s per-key lock table while preserving held
    /// directory pinning and chunk-read counters on [`Self::Held`].
    pub(super) fn open_object(
        &self,
        key: &StoreKey,
    ) -> Result<Option<(std::fs::File, u64)>, ObservationError> {
        match self {
            Self::Path(store) => {
                let mut open = fs::OpenOptions::new();
                open.read(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt as _;
                    open.custom_flags(libc::O_NONBLOCK);
                }
                match open.open(store.key_to_fspath(key)) {
                    Ok(file) => {
                        let metadata = file.metadata().map_err(storage)?;
                        if !metadata.is_file() {
                            return Err(storage(std::io::Error::other(
                                "a Zarr object must be a regular file",
                            )));
                        }
                        Ok(Some((file, metadata.len())))
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(storage(error)),
                }
            }
            #[cfg(unix)]
            Self::Held { reader, .. } => reader.open_object(key).map_err(storage),
        }
    }

    pub(super) fn visit_directories(
        &self,
        path: &str,
        mut visit: impl FnMut(&str) -> Result<(), ObservationError>,
    ) -> Result<(), ObservationError> {
        match self {
            Self::Path(store) => {
                let document = store.key_to_fspath(&metadata_key(path)?);
                let directory = document.parent().expect("Zarr metadata has a parent");
                for entry in fs::read_dir(directory).map_err(storage)? {
                    let entry = entry.map_err(storage)?;
                    let kind = match entry.file_type() {
                        Ok(kind) => kind,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(error) => return Err(storage(error)),
                    };
                    if (kind.is_dir() || (kind.is_symlink() && entry.path().is_dir()))
                        && let Some(name) = entry.file_name().to_str()
                    {
                        visit(name)?;
                    }
                }
            }
            #[cfg(unix)]
            Self::Held { root, .. } => {
                let relative = Path::new(path.trim_matches('/'));
                let (directory, _) =
                    bound_root::subdirectory(root, relative, false).map_err(storage)?;
                let mut entries =
                    bound_root::DirectoryEntries::open(&directory).map_err(storage)?;
                while let Some((name, directory_kind)) = entries.next_entry().map_err(storage)? {
                    let is_dir = match directory_kind {
                        Some(is_dir) => is_dir,
                        None => match bound_root::open_at(
                            &directory,
                            name,
                            libc::O_RDONLY | libc::O_DIRECTORY,
                        ) {
                            Ok(_) => true,
                            Err(error) if bound_root::is_missing_directory(&error) => false,
                            Err(error) => return Err(storage(error)),
                        },
                    };
                    if is_dir
                        && let Some(name) = std::ffi::OsStr::from_bytes(name.to_bytes()).to_str()
                    {
                        visit(name)?;
                    }
                }
            }
        }
        Ok(())
    }
}

pub(super) fn metadata_key(path: &str) -> Result<StoreKey, ObservationError> {
    let trimmed = path.trim_matches('/');
    if !trimmed.is_empty() {
        for segment in trimmed.split('/') {
            if segment.is_empty() || matches!(segment, "." | "..") || segment.contains(['\\', '\0'])
            {
                return Err(super::metadata::invalid(format!(
                    "invalid Zarr node path {path:?}"
                )));
            }
        }
    }
    let key = if trimmed.is_empty() {
        "zarr.json".into()
    } else {
        format!("{trimmed}/zarr.json")
    };
    StoreKey::new(key).map_err(storage)
}

impl ReadableStorageTraits for ReadStore {
    fn get(&self, key: &StoreKey) -> Result<MaybeBytes, StorageError> {
        self.reader().get(key)
    }

    fn get_partial(
        &self,
        key: &StoreKey,
        byte_range: ByteRange,
    ) -> Result<MaybeBytes, StorageError> {
        self.reader().get_partial(key, byte_range)
    }

    fn get_partial_many<'a>(
        &'a self,
        key: &StoreKey,
        byte_ranges: ByteRangeIterator<'a>,
    ) -> Result<MaybeBytesIterator<'a>, StorageError> {
        self.reader().get_partial_many(key, byte_ranges)
    }

    fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
        self.reader().size_key(key)
    }

    fn supports_get_partial(&self) -> bool {
        self.reader().supports_get_partial()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::ffi::{CString, OsStr};

    use super::*;

    #[test]
    fn metadata_key_rejects_traversal_and_accepts_root() {
        assert_eq!(metadata_key("").unwrap().as_str(), "zarr.json");
        assert_eq!(metadata_key("/").unwrap().as_str(), "zarr.json");
        assert_eq!(
            metadata_key("/ds/VIS").unwrap().as_str(),
            "ds/VIS/zarr.json"
        );
        for bad in [
            "../outside",
            "/ds/../outside",
            "/ds/./VIS",
            "/ds//VIS",
            "/ds/a\\b",
            "/ds/a\0b",
        ] {
            assert!(
                matches!(
                    metadata_key(bad),
                    Err(ObservationError::InvalidStore { .. })
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn path_open_object_rejects_directory_and_fifo_without_blocking() {
        let scratch = tempfile::tempdir().expect("scratch");
        fs::create_dir(scratch.path().join("subdir")).expect("subdir");
        let fifo = scratch.path().join("pipe");
        let fifo_c = CString::new(fifo.as_os_str().as_bytes()).expect("cstr");
        // SAFETY: fifo_c is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);
        fs::write(scratch.path().join("regular"), b"abc").expect("regular");

        let store = ReadStore::open_path(scratch.path()).expect("path store");
        assert!(
            store
                .open_object(&StoreKey::new("subdir").unwrap())
                .is_err()
        );
        assert!(store.open_object(&StoreKey::new("pipe").unwrap()).is_err());
        let (_, size) = store
            .open_object(&StoreKey::new("regular").unwrap())
            .expect("regular")
            .expect("present");
        assert_eq!(size, 3);
    }

    #[test]
    fn visit_directories_skips_non_utf8_names_without_lossy_collision() {
        let scratch = tempfile::tempdir().expect("scratch");
        let valid = scratch.path().join("good_\u{FFFD}");
        fs::create_dir(&valid).expect("valid utf8 dir");
        let raw = scratch.path().join(OsStr::from_bytes(b"good_\xff"));
        fs::create_dir(&raw).expect("non-utf8 dir");

        for store in [
            ReadStore::open_path(scratch.path()).expect("path store"),
            ReadStore::open_held(Arc::new(
                bound_root::open_directory(scratch.path()).expect("held dir"),
            ))
            .expect("held store"),
        ] {
            let mut seen = Vec::new();
            store
                .visit_directories("", |name| {
                    seen.push(name.to_owned());
                    Ok(())
                })
                .expect("visit");
            assert_eq!(seen, vec!["good_\u{FFFD}"]);
        }
    }
}
