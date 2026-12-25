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
        size_of::<Self>()
            + match self {
                Self::Path(_) => path_bytes,
                #[cfg(unix)]
                Self::Held { .. } => {
                    ReplacingStore::read_handle_bytes() - size_of::<ReplacingStore>()
                }
            }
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
            Self::Path(store) => match std::fs::File::open(store.key_to_fspath(key)) {
                Ok(file) => {
                    let size = file.metadata().map_err(storage)?.len();
                    Ok(Some((file, size)))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(storage(error)),
            },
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
                for entry in fs::read_dir(directory).map_err(storage)?.flatten() {
                    if entry.file_type().is_ok_and(|kind| {
                        kind.is_dir() || (kind.is_symlink() && entry.path().is_dir())
                    }) {
                        visit(&entry.file_name().to_string_lossy())?;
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
                    if is_dir {
                        visit(&std::ffi::OsStr::from_bytes(name.to_bytes()).to_string_lossy())?;
                    }
                }
            }
        }
        Ok(())
    }
}

pub(super) fn metadata_key(path: &str) -> Result<StoreKey, ObservationError> {
    let path = path.trim_matches('/');
    let key = if path.is_empty() {
        "zarr.json".into()
    } else {
        format!("{path}/zarr.json")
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
