// SPDX-License-Identifier: LGPL-3.0-or-later
//! A Zarr store whose writes replace each object whole: the new bytes go
//! to a temporary file beside the object, are synchronized, and are renamed
//! over it. A reader sees the old object or the new one, never a mixture;
//! a write that fails, or a process killed during it, leaves the old object
//! (or its absence, which reads as the fill value) and at most a stray
//! temporary file, which no Zarr key names.
//!
//! The rename is durable once its directory is synchronized: [`sync`]
//! synchronizes every directory a replacement or erasure changed, and the
//! updater calls it in bounded groups and at finish. Stray temporary files
//! are not swept.
//!
//! [`sync`]: ReplacingStore::sync
//!
//! Zarr object's reads and atomic replacements use the captured processing
//! set directory on Unix, even if its original pathname is moved. It counts chunk reads and
//! writes, so the updater's whole-unit law can be checked at the store.

use std::collections::HashSet;
use std::fs::File;
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use super::bound_root;
#[cfg(not(unix))]
use zarrs::filesystem::FilesystemStore;
use zarrs::storage::byte_range::ByteRangeIterator;
#[cfg(unix)]
use zarrs::storage::byte_range::{ByteRange, InvalidByteRangeError};
use zarrs::storage::{
    Bytes, MaybeBytes, MaybeBytesIterator, OffsetBytesIterator, ReadableStorageTraits,
    StorageError, StoreKey, StorePrefix, WritableStorageTraits,
};

/// Where an injected failure strikes a replacement (tests only).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::observation_io) enum FailurePoint {
    /// Before any byte is written.
    BeforeWrite,
    /// After the temporary file is written and synchronized, before the
    /// rename: as a process killed at that moment leaves it.
    BeforeRename,
}

/// Numbers every temporary file of this process, whichever store writes
/// it: concurrent updaters each replace through a store of their own.
static NEXT_TEMPORARY: AtomicUsize = AtomicUsize::new(0);

/// What the store did.
#[derive(Debug, Default)]
pub(super) struct StoreCounters {
    /// Chunk objects read (keys under a `c/` chunk directory).
    pub(super) chunk_reads: AtomicUsize,
    /// Objects replaced.
    pub(super) replaced: AtomicUsize,
    /// Objects erased (a chunk equal to the fill value is not stored).
    pub(super) erased: AtomicUsize,
}

// Keep a run of adjacent replacements in one directory cheap, without
// retaining a directory per (time, baseline, channel) chunk until finish.
const UPDATE_DIRECTORIES: usize = 64;

/// See the module documentation.
#[derive(Debug)]
pub(in crate::observation_io) struct ReplacingStore {
    #[cfg(not(unix))]
    inner: FilesystemStore,
    #[cfg(not(unix))]
    root: PathBuf,
    #[cfg(unix)]
    directory: Arc<File>,
    /// Names this process's temporary files apart from another process's
    /// with the same id.
    token: u32,
    /// Directories changed since the last [`Self::sync`].
    touched: Mutex<HashSet<PathBuf>>,
    pub(super) counters: Arc<StoreCounters>,
    #[cfg(test)]
    failure: std::sync::Mutex<Option<(usize, FailurePoint)>>,
}

impl ReplacingStore {
    /// Heap needed by the empty descriptor-backed store and its counters.
    #[cfg(unix)]
    pub(super) fn read_handle_bytes() -> usize {
        size_of::<Self>() + size_of::<StoreCounters>() + 4 * size_of::<usize>()
    }

    /// A store over the processing set at `root`.
    pub(super) fn new(
        #[cfg(not(unix))] root: &Path,
        #[cfg(unix)] directory: Arc<File>,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            #[cfg(unix)]
            directory,
            #[cfg(not(unix))]
            inner: FilesystemStore::new(root)
                .map_err(|error| StorageError::Other(error.to_string()))?,
            #[cfg(not(unix))]
            root: root.to_path_buf(),
            token: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.subsec_nanos()),
            touched: Mutex::new(HashSet::new()),
            counters: Arc::new(StoreCounters::default()),
            #[cfg(test)]
            failure: std::sync::Mutex::new(None),
        })
    }

    /// Called only for update windows. Group creation and flag snapshots
    /// have their own synchronization points around metadata publication.
    pub(super) fn sync_after_chunk(&self) -> Result<(), StorageError> {
        let count = self
            .touched
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        if count >= UPDATE_DIRECTORIES {
            self.sync()?;
        }
        Ok(())
    }

    /// Pending paths across all update windows. The last replacement may
    /// create every ancestor of a four-dimensional slash-separated key.
    pub(super) fn update_directory_bytes(&self, variable: &str) -> usize {
        let path_bytes = variable
            .len()
            .saturating_add("/c".len())
            .saturating_add(4 * (1 + 20)); // four decimal u64 indices
        #[cfg(not(unix))]
        let path_bytes = path_bytes.saturating_add(self.root.as_os_str().len());
        let count = UPDATE_DIRECTORIES
            .saturating_add(Path::new(variable).components().count())
            .saturating_add(5);
        Self::directory_bytes(count, path_bytes)
    }

    /// During sync the hash table and the drained vector both hold handles.
    pub(super) fn directory_bytes(count: usize, path_bytes: usize) -> usize {
        let per_entry = path_bytes
            .saturating_mul(2)
            .saturating_add(4 * size_of::<PathBuf>())
            .saturating_add(4 * size_of::<usize>());
        count.saturating_mul(per_entry)
    }

    /// Synchronize every directory a replacement or erasure changed since
    /// the last call, so the changes survive a power loss. Every directory
    /// is attempted; failed directories remain tracked for retry and the
    /// first failure is returned.
    pub(super) fn sync(&self) -> Result<(), StorageError> {
        let touched: Vec<PathBuf> = self
            .touched
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .collect();
        let mut first = Ok(());
        let mut failed = Vec::new();
        for directory in touched {
            if let Err(error) = self.sync_directory(&directory) {
                failed.push(directory);
                if first.is_ok() {
                    first = Err(error);
                }
            }
        }
        if !failed.is_empty() {
            self.touched
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(failed);
        }
        first
    }

    pub(super) fn sync_directory(&self, directory: &Path) -> Result<(), StorageError> {
        #[cfg(not(unix))]
        let handle = File::open(self.root.join(directory)).map_err(io)?;
        #[cfg(unix)]
        let (handle, _) =
            bound_root::subdirectory(&self.directory, directory, false).map_err(io)?;
        handle.sync_all().map_err(io)
    }

    /// Record that `directory`'s entries changed; `created` adds the
    /// ancestors whose entries a new directory changed.
    fn touch(&self, directory: &Path, created: bool) {
        let mut touched = self.touched.lock().unwrap_or_else(PoisonError::into_inner);
        touched.insert(directory.to_path_buf());
        if created {
            for ancestor in directory.ancestors().skip(1) {
                touched.insert(ancestor.to_path_buf());
                #[cfg(unix)]
                let root = ancestor.as_os_str().is_empty();
                #[cfg(not(unix))]
                let root = ancestor == self.root;
                if root {
                    break;
                }
            }
        }
    }

    #[cfg(unix)]
    fn object(&self, key: &StoreKey) -> Result<Option<(File, u64)>, StorageError> {
        match bound_root::read_key(&self.directory, Path::new(key.as_str())) {
            Ok(object) => Ok(Some(object)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io(error)),
        }
    }

    /// Open `key`'s underlying object and size for direct range/streaming reads,
    /// recording chunk reads identically to [`ReadableStorageTraits::get`].
    pub(super) fn open_object(&self, key: &StoreKey) -> Result<Option<(File, u64)>, StorageError> {
        self.count_read(key);
        #[cfg(unix)]
        return self.object(key);
        #[cfg(not(unix))]
        {
            match File::open(self.inner.key_to_fspath(key)) {
                Ok(file) => {
                    let metadata = file.metadata().map_err(io)?;
                    if !metadata.is_file() {
                        return Err(io(std::io::Error::other(
                            "a Zarr object must be a regular file",
                        )));
                    }
                    Ok(Some((file, metadata.len())))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(io(error)),
            }
        }
    }

    fn count_read(&self, key: &StoreKey) {
        if key.as_str().contains("/c/") {
            self.counters.chunk_reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cfg(unix)]
    fn replace(&self, key: &StoreKey, value: &Bytes) -> Result<(), StorageError> {
        let (path, name) = object_parts(key)?;
        let (dir, created) = bound_root::subdirectory(&self.directory, path, true).map_err(io)?;
        let temporary = self.temporary_name(&name.to_string_lossy());
        let temp = std::ffi::OsStr::new(&temporary);
        let mut file = bound_root::create(&dir, temp).map_err(io)?;
        file.write_all(value)
            .and_then(|()| file.sync_all())
            .map_err(|error| {
                let _ = bound_root::erase(&dir, temp);
                io(error)
            })?;
        drop(file);
        #[cfg(test)]
        if self.injected(FailurePoint::BeforeRename) {
            return Err(injected_failure());
        }
        bound_root::rename(&dir, temp, name).map_err(|error| {
            let _ = bound_root::erase(&dir, temp);
            io(error)
        })?;
        self.touch(path, created);
        Ok(())
    }

    fn temporary_name(&self, name: &str) -> String {
        format!(
            ".{name}.replacing-{}-{:08x}-{}",
            std::process::id(),
            self.token,
            NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Fail the replacement that follows `replacements` completed ones, at
    /// `point`.
    #[cfg(test)]
    pub(in crate::observation_io) fn fail_after(&self, replacements: usize, point: FailurePoint) {
        *self.failure.lock().expect("failure hook") = Some((replacements, point));
    }

    /// Whether this replacement is the injected failure at `point`: the
    /// hook's, once its count of replacements has completed.
    #[cfg(test)]
    fn injected(&self, point: FailurePoint) -> bool {
        let mut failure = self.failure.lock().expect("failure hook");
        let due = *failure == Some((self.counters.replaced.load(Ordering::Relaxed), point));
        if due {
            *failure = None;
        }
        due
    }
}

#[cfg(unix)]
fn object_parts(key: &StoreKey) -> Result<(&Path, &std::ffi::OsStr), StorageError> {
    let raw = key.as_str();
    if raw.is_empty()
        || raw.starts_with('/')
        || raw.ends_with('/')
        || raw
            .split('/')
            .any(|part| part.is_empty() || matches!(part, "." | "..") || part.contains('\0'))
    {
        return Err(StorageError::Other(
            "expected a relative Zarr object path".into(),
        ));
    }
    let path = Path::new(raw);
    path.parent()
        .zip(path.file_name())
        .ok_or_else(|| StorageError::Other("expected a relative Zarr object path".into()))
}

fn io(error: std::io::Error) -> StorageError {
    StorageError::IOError(Arc::new(error))
}

#[cfg(test)]
fn injected_failure() -> StorageError {
    io(std::io::Error::other("injected replacement failure"))
}

#[cfg(unix)]
fn read_bytes(file: &File, offset: u64, length: usize) -> Result<Bytes, StorageError> {
    let mut bytes = vec![0; length];
    file.read_exact_at(&mut bytes, offset).map_err(io)?;
    Ok(Bytes::from(bytes))
}

impl ReadableStorageTraits for ReplacingStore {
    fn get(&self, key: &StoreKey) -> Result<MaybeBytes, StorageError> {
        self.count_read(key);
        #[cfg(not(unix))]
        return self.inner.get(key);
        #[cfg(unix)]
        self.object(key)?
            .map(|(file, size)| {
                let length = usize::try_from(size)
                    .map_err(|_| StorageError::Other("the Zarr object is too large".into()))?;
                read_bytes(&file, 0, length)
            })
            .transpose()
    }

    fn get_partial_many<'a>(
        &'a self,
        key: &StoreKey,
        byte_ranges: ByteRangeIterator<'a>,
    ) -> Result<MaybeBytesIterator<'a>, StorageError> {
        self.count_read(key);
        #[cfg(not(unix))]
        return self.inner.get_partial_many(key, byte_ranges);
        #[cfg(unix)]
        {
            let Some((file, size)) = self.object(key)? else {
                return Ok(None);
            };
            let chunks = byte_ranges
                .map(|range| {
                    let bounds = match range {
                        ByteRange::FromStart(offset, Some(length)) => offset
                            .checked_add(length)
                            .filter(|&end| end <= size)
                            .map(|_| (offset, length)),
                        ByteRange::FromStart(offset, None) => {
                            size.checked_sub(offset).map(|length| (offset, length))
                        }
                        ByteRange::Suffix(length) => {
                            size.checked_sub(length).map(|offset| (offset, length))
                        }
                    };
                    let (offset, length) = bounds
                        .and_then(|(offset, length)| Some((offset, usize::try_from(length).ok()?)))
                        .ok_or_else(|| InvalidByteRangeError::new(range, size))?;
                    read_bytes(&file, offset, length)
                })
                .collect::<Vec<_>>();
            Ok(Some(Box::new(chunks.into_iter())))
        }
    }

    fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
        #[cfg(not(unix))]
        return self.inner.size_key(key);
        #[cfg(unix)]
        Ok(self.object(key)?.map(|(_, size)| size))
    }

    fn supports_get_partial(&self) -> bool {
        true
    }
}

impl WritableStorageTraits for ReplacingStore {
    fn set(&self, key: &StoreKey, value: Bytes) -> Result<(), StorageError> {
        #[cfg(test)]
        if self.injected(FailurePoint::BeforeWrite) {
            return Err(injected_failure());
        }
        #[cfg(unix)]
        self.replace(key, &value)?;
        #[cfg(not(unix))]
        {
            let path = self.inner.key_to_fspath(key);
            let directory = path.parent().unwrap_or(&self.root);
            let created = !directory.is_dir();
            std::fs::create_dir_all(directory).map_err(io)?;
            let name = path
                .file_name()
                .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
            let temporary = directory.join(self.temporary_name(&name));
            let mut file = File::create_new(&temporary).map_err(io)?;
            file.write_all(&value)
                .and_then(|()| file.sync_all())
                .map_err(|error| {
                    let _ = std::fs::remove_file(&temporary);
                    io(error)
                })?;
            drop(file);
            #[cfg(test)]
            if self.injected(FailurePoint::BeforeRename) {
                // As a killed process leaves it: the temporary file stays.
                return Err(injected_failure());
            }
            std::fs::rename(&temporary, &path).map_err(|error| {
                let _ = std::fs::remove_file(&temporary);
                io(error)
            })?;
            self.touch(directory, created);
        }
        self.counters.replaced.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn set_partial_many(
        &self,
        _key: &StoreKey,
        _offset_values: OffsetBytesIterator,
    ) -> Result<(), StorageError> {
        Err(StorageError::Unsupported(
            "partial writes: this store replaces objects whole".to_string(),
        ))
    }

    /// Erase `key`'s object (a chunk equal to the fill value is not
    /// stored). Erasing an absent object changes nothing, so only an
    /// erasure that removed a file marks its directory for [`Self::sync`].
    fn erase(&self, key: &StoreKey) -> Result<(), StorageError> {
        #[cfg(unix)]
        {
            let (path, name) = object_parts(key)?;
            match bound_root::subdirectory(&self.directory, path, false) {
                Ok((directory, _)) => {
                    if bound_root::erase(&directory, name).map_err(io)? {
                        self.touch(path, false);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(error)),
            }
        }
        #[cfg(not(unix))]
        {
            let path = self.inner.key_to_fspath(key);
            let existed = path.is_file();
            self.inner.erase(key)?;
            if existed {
                self.touch(path.parent().unwrap_or(&self.root), false);
            }
        }
        self.counters.erased.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn erase_prefix(&self, prefix: &StorePrefix) -> Result<(), StorageError> {
        #[cfg(not(unix))]
        return self.inner.erase_prefix(prefix);
        #[cfg(unix)]
        {
            let _ = prefix;
            Err(StorageError::Unsupported(
                "a bound patch erases named objects only".into(),
            ))
        }
    }

    fn supports_set_partial(&self) -> bool {
        false
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn test_store() -> (tempfile::TempDir, ReplacingStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let fd = Arc::new(bound_root::open_directory(dir.path()).expect("dir fd"));
        let store = ReplacingStore::new(fd).expect("store");
        (dir, store)
    }

    #[test]
    fn get_partial_many_rejects_out_of_bounds_and_suffix_without_allocating() {
        let (_dir, store) = test_store();
        let key = StoreKey::new("a/obj").unwrap();
        store
            .set(&key, Bytes::from(b"0123456789".as_slice()))
            .unwrap();

        let bad_ranges = [
            ByteRange::FromStart(0, Some(11)),
            ByteRange::FromStart(5, Some(6)),
            ByteRange::FromStart(u64::MAX, Some(1)),
            ByteRange::FromStart(0, Some(u64::MAX)),
            ByteRange::FromStart(11, None),
            ByteRange::Suffix(11),
            ByteRange::Suffix(u64::MAX),
        ];
        for range in bad_ranges {
            let mut iter = store
                .get_partial_many(&key, Box::new(std::iter::once(range)))
                .expect("outer ok")
                .expect("present");
            assert!(
                matches!(
                    iter.next(),
                    Some(Err(StorageError::InvalidByteRangeError(_)))
                ),
                "expected InvalidByteRangeError for {range:?}"
            );
        }

        let good_ranges = [
            ByteRange::FromStart(2, Some(4)),
            ByteRange::FromStart(10, None),
            ByteRange::Suffix(3),
            ByteRange::Suffix(10),
        ];
        let got: Vec<Vec<u8>> = store
            .get_partial_many(&key, Box::new(good_ranges.into_iter()))
            .unwrap()
            .unwrap()
            .map(|r| r.unwrap().to_vec())
            .collect();
        assert_eq!(
            got,
            vec![
                b"2345".to_vec(),
                b"".to_vec(),
                b"789".to_vec(),
                b"0123456789".to_vec()
            ]
        );
    }

    #[test]
    fn object_parts_rejects_dot_and_traversal_and_failed_erase_does_not_count() {
        let (_dir, store) = test_store();
        for bad in ["", "a/.", "a/..", "../x", "a/./b", "a/\0b"] {
            let key = StoreKey::new(bad).expect("zarrs accepts bad key");
            assert!(object_parts(&key).is_err(), "{bad:?}");
            assert!(store.erase(&key).is_err(), "erase({bad:?})");
        }
        assert_eq!(store.counters.erased.load(Ordering::Relaxed), 0);
        assert_eq!(
            ReplacingStore::directory_bytes(usize::MAX, usize::MAX),
            usize::MAX
        );
    }

    #[test]
    fn sync_retains_failed_directories_for_retry() {
        let (dir, store) = test_store();
        let key = StoreKey::new("sub/obj").unwrap();
        store.set(&key, Bytes::from(b"hi".as_slice())).unwrap();
        // Remove sub before syncing so sync_directory fails for "sub".
        std::fs::remove_dir_all(dir.path().join("sub")).expect("remove sub");
        assert!(store.sync().is_err());
        assert!(
            store.touched.lock().unwrap().contains(Path::new("sub")),
            "failed directory must remain queued for retry"
        );
        std::fs::create_dir(dir.path().join("sub")).expect("recreate sub");
        assert!(store.sync().is_ok());
        assert!(store.touched.lock().unwrap().is_empty());
    }
}
