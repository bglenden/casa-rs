// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::OsStr;
use std::fs::{self, FileType, Metadata};
use std::io::{self, ErrorKind};
use std::path::Path;

#[cfg(unix)]
use crate::lock::{LOCK_FILE_NAME, LockFile, LockOptions, read_sync_data_from_table_dir};

/// Copy a locked casacore table and its physical subtables into a private,
/// absent destination tree. Hold the source locks for the duration of the copy.
///
/// A destination table gets a fresh request list and the source's persisted
/// synchronization data. Symbolic links are copied as directory entries.
///
/// # Errors
/// Returns an error for unreadable, unsupported or uncopyable entries.
/// After failure the caller owns any partial destination.
pub fn copy_locked_table_tree(source: &Path, target: &Path) -> io::Result<()> {
    copy_tree(source, target, None, None)
}

/// Stage a locked table for replacement, sharing selected regular files at
/// its root that the staged operation will leave unchanged.
///
/// The original tree must stay locked until publication or removal of the
/// stage. The caller must select only data payloads that will retain their
/// bytes and metadata throughout staging. When a link cannot be created,
/// copy the file instead. Subtables and table locks are copied independently.
///
/// # Errors
/// Returns an error for unreadable, unsupported or uncopyable entries.
/// After failure the caller owns any partial destination.
pub fn copy_locked_table_tree_with_shared_files(
    source: &Path,
    target: &Path,
    share_file: impl Fn(&OsStr) -> bool,
) -> io::Result<()> {
    copy_tree(source, target, None, Some(&share_file))
}

/// Copy a non-table directory, retaining the table copy rules for physical
/// subtables. Copy the referents of regular-file links selected at the root.
///
/// # Errors
/// Returns an error for unreadable, unsupported or uncopyable entries.
/// After failure the caller owns any partial destination.
pub fn copy_locked_external_tree(
    source: &Path,
    target: &Path,
    follow_file_link: impl Fn(&OsStr) -> bool,
) -> io::Result<()> {
    copy_tree(source, target, Some(&follow_file_link), None)
}

/// Keep auxiliary files and access modes from a locked source tree when
/// publishing a newly written replacement. Generated casacore files retain
/// their contents. An obsolete source storage file is never reinstated.
/// # Errors
/// Returns an error if either tree cannot be inspected or the private
/// replacement cannot preserve its source's files and modes.
pub fn preserve_replacement_tree_entries(source: &Path, target: &Path) -> io::Result<()> {
    let permissions = source.symlink_metadata()?.permissions();
    let source_is_table = source.join(crate::storage::TABLE_CONTROL_FILE).is_file();
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let original = entry.path();
        let name = entry.file_name();
        let staged = target.join(&name);
        let original_type = entry.file_type()?;
        match staged.symlink_metadata() {
            Ok(metadata) if original_type.is_dir() && metadata.is_dir() => {
                preserve_replacement_tree_entries(&original, &staged)?;
            }
            Ok(metadata) if original_type.is_file() && metadata.is_file() => {
                fs::set_permissions(staged, original.symlink_metadata()?.permissions())?;
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                if !source_is_table || !managed_table_file(&name, original_type) {
                    copy_entry(&original, &staged)?;
                }
            }
            Err(error) => return Err(error),
        }
    }
    fs::set_permissions(target, permissions)
}

fn managed_table_file(name: &OsStr, file_type: FileType) -> bool {
    name.to_str().is_some_and(|name| {
        matches!(name, "table.dat" | "table.info" | "table.lock" | "table.mf")
            || file_type.is_file()
                && (name == "table.dat_tmp"
                    || crate::storage::table_control::is_staged_table_dat(name))
    }) || table_manager_file_sequence(name).is_some()
}

/// The manager sequence number in a casacore data or index filename.
pub fn table_manager_file_sequence(name: &OsStr) -> Option<u32> {
    let suffix = name.to_str()?.strip_prefix("table.f")?;
    let extension = suffix.trim_start_matches(|character: char| character.is_ascii_digit());
    if matches!(extension, "" | "i" | "asdmindex")
        || extension.strip_prefix("_TSM").is_some_and(|cube| {
            !cube.is_empty()
                && cube.bytes().all(|byte| byte.is_ascii_digit())
                && cube.parse::<u32>().is_ok()
        })
    {
        suffix[..suffix.len() - extension.len()].parse().ok()
    } else {
        None
    }
}

/// Inspect a regular storage file before mutating it in a private stage.
/// # Errors
/// The file cannot be read, is a symbolic link or is shared through hard links.
pub fn private_table_file_metadata(path: &Path) -> io::Result<Metadata> {
    let metadata = path.symlink_metadata()?;
    let shared = !metadata.is_file();
    #[cfg(unix)]
    let shared = shared || std::os::unix::fs::MetadataExt::nlink(&metadata) != 1;
    if shared {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("invalid private table storage entry {}", path.display()),
        ));
    }
    Ok(metadata)
}

/// Preserve existing managed-file modes around a write to one table in an
/// unpublished tree. Reject symbolic links before the write so a staged
/// copy cannot write through a link to a file outside the replacement.
/// Fresh readers obtain the new row count from the rebuilt descriptor.
/// # Errors
/// Returns an error for unsupported entries or if inspection, writing or
/// restoring a file mode fails. Discard the private stage on failure.
pub fn write_private_table_preserving_modes(
    table: &Path,
    write: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let mut permissions = Vec::new();
    #[cfg(unix)]
    let mut had_lock = false;
    for entry in fs::read_dir(table)? {
        let entry = entry?;
        let name = entry.file_name();
        if !managed_table_file(&name, entry.file_type()?) {
            continue;
        }
        #[cfg(unix)]
        if name == LOCK_FILE_NAME {
            had_lock = true;
        }
        let metadata = private_table_file_metadata(&entry.path())?;
        permissions.push((entry.path(), metadata.permissions()));
    }
    write()?;
    #[cfg(unix)]
    if had_lock {
        LockFile::create_or_open(
            table,
            true,
            LockOptions::default().inspection_interval,
            false,
        )?
        .clear_sync_data()?;
    }
    for (path, permission) in permissions {
        if let Err(error) = fs::set_permissions(path, permission)
            && error.kind() != ErrorKind::NotFound
        {
            return Err(error);
        }
    }
    Ok(())
}

type FileLinkSelection<'a> = Option<&'a dyn Fn(&OsStr) -> bool>;

fn copy_tree(
    source: &Path,
    target: &Path,
    external_root: FileLinkSelection<'_>,
    shared_root_files: FileLinkSelection<'_>,
) -> io::Result<()> {
    let metadata = source.symlink_metadata()?;
    if !metadata.is_dir() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "Expected a table directory",
        ));
    }
    reject_target_inside_source(source, target)?;
    copy_directory(source, target, &metadata, external_root, shared_root_files)
}

fn reject_target_inside_source(source: &Path, target: &Path) -> io::Result<()> {
    let canonical_source = source.canonicalize()?;
    let mut probe = target;
    while let Some(parent) = probe.parent() {
        let check = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if check.exists() {
            if check.canonicalize()?.starts_with(&canonical_source) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "Destination path lies inside the source directory tree",
                ));
            }
            break;
        }
        probe = parent;
    }
    Ok(())
}

fn copy_directory(
    source: &Path,
    target: &Path,
    metadata: &Metadata,
    external_root: FileLinkSelection<'_>,
    shared_root_files: FileLinkSelection<'_>,
) -> io::Result<()> {
    fs::create_dir(target)?;
    #[cfg(unix)]
    let is_table =
        external_root.is_none() && source.join(crate::storage::TABLE_CONTROL_FILE).is_file();
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        #[cfg(unix)]
        if is_table && entry.file_name() == LOCK_FILE_NAME && entry.file_type()?.is_file() {
            copy_table_lock(source, target)?;
            continue;
        }
        let path = entry.path();
        let output = target.join(entry.file_name());
        if shared_root_files.is_some_and(|share| share(&entry.file_name()))
            && entry.file_type()?.is_file()
            && fs::hard_link(&path, &output).is_ok()
        {
            continue;
        }
        if external_root.is_some_and(|follow| follow(&entry.file_name()))
            && entry.file_type()?.is_symlink()
            && path.is_file()
        {
            copy_entry(&path.canonicalize()?, &output)?;
        } else {
            copy_entry(&path, &output)?;
        }
    }
    fs::set_permissions(target, metadata.permissions())
}

#[cfg(unix)]
fn copy_table_lock(source: &Path, target: &Path) -> io::Result<()> {
    // Opening and closing a second descriptor on a POSIX lock inode releases
    // this process's locks. The reader uses the registered descriptor instead.
    let sync = read_sync_data_from_table_dir(source)?;
    let lock = LockFile::create_or_open(
        target,
        true,
        LockOptions::default().inspection_interval,
        false,
    )?;
    if let Some(sync) = sync {
        lock.write_sync_data(&sync)?;
    }
    fs::set_permissions(
        target.join(LOCK_FILE_NAME),
        source.join(LOCK_FILE_NAME).metadata()?.permissions(),
    )
}

fn copy_entry(source: &Path, target: &Path) -> io::Result<()> {
    let metadata = source.symlink_metadata()?;
    if metadata.is_symlink() {
        #[cfg(unix)]
        return std::os::unix::fs::symlink(source.read_link()?, target);
        #[cfg(not(unix))]
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "Copying symbolic links is unsupported",
        ));
    }
    if metadata.is_dir() {
        return copy_directory(source, target, &metadata, None, None);
    }
    if metadata.is_file() {
        #[cfg(target_os = "macos")]
        if try_clonefile(source, target)? {
            return Ok(());
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.blocks() < metadata.len() / 512 && copy_sparse(source, target)? {
                return Ok(());
            }
        }
        return fs::copy(source, target).map(|_| ());
    }
    Err(io::Error::new(
        ErrorKind::Unsupported,
        format!("Cannot copy table entry {}", source.display()),
    ))
}

#[cfg(target_os = "macos")]
fn try_clonefile(source: &Path, target: &Path) -> io::Result<bool> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let (Ok(src), Ok(dst)) = (
        CString::new(source.as_os_str().as_bytes()),
        CString::new(target.as_os_str().as_bytes()),
    ) else {
        return Ok(false);
    };
    // SAFETY: both paths are live NUL-terminated C strings.
    // `FSOPT_NOFOLLOW` (0x1, matching Darwin's `CLONE_NOFOLLOW`) avoids
    // following a symlink swapped in after metadata().
    if unsafe { libc::clonefile(src.as_ptr(), dst.as_ptr(), libc::FSOPT_NOFOLLOW) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if matches!(
        error.raw_os_error(),
        Some(
            libc::EXDEV
                | libc::ENOTSUP
                | libc::EOPNOTSUPP
                | libc::EINVAL
                | libc::EROFS
                | libc::EACCES
                | libc::EPERM
        )
    ) {
        return Ok(false);
    }
    Err(error)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn copy_sparse(source: &Path, target: &Path) -> io::Result<bool> {
    use std::fs::{File, OpenOptions};
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::fs::OpenOptionsExt;

    let mut input = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(source)?;
    let input_meta = input.metadata()?;
    if !input_meta.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "Table entry {} changed before sparse copy",
                source.display()
            ),
        ));
    }
    let file_len = input_meta.len();
    let mut offset = 0;
    let mut data = next_extent(&input, offset, libc::SEEK_DATA);
    if matches!(
        &data,
        Err(error)
            if error
                .raw_os_error()
                .is_some_and(|code| code == libc::EINVAL
                    || code == libc::ENOTSUP
                    || code == libc::EOPNOTSUPP)
    ) {
        return Ok(false);
    }
    let mut output = File::create_new(target)?;
    #[cfg(target_os = "macos")]
    let block_size = destination_block_size(&output)?;
    while let Some(start) = data? {
        let end = next_extent(&input, start, libc::SEEK_HOLE)?.unwrap_or(file_len);
        if end <= start || end > file_len {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "Table extent changed during copy",
            ));
        }
        let extent_len = end - start;
        input.seek(SeekFrom::Start(start))?;
        output.seek(SeekFrom::Start(start))?;
        if io::copy(&mut (&mut input).take(extent_len), &mut output)? != extent_len {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "Table extent changed during copy",
            ));
        }
        #[cfg(target_os = "macos")]
        preserve_sparse_gap(&output, offset, start, block_size)?;
        offset = end;
        data = next_extent(&input, offset, libc::SEEK_DATA);
    }
    output.set_len(file_len)?;
    #[cfg(target_os = "macos")]
    preserve_sparse_gap(&output, offset, file_len, block_size)?;
    output.set_permissions(input_meta.permissions())?;
    Ok(true)
}

#[cfg(target_os = "macos")]
fn destination_block_size(file: &std::fs::File) -> io::Result<u64> {
    use std::mem::MaybeUninit;
    use std::os::fd::AsRawFd;

    let mut stats = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: fstatfs writes the complete struct on success and the fd is live.
    let block_size = unsafe {
        if libc::fstatfs(file.as_raw_fd(), stats.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        u64::from(stats.assume_init().f_bsize)
    };
    if block_size == 0 {
        return Err(io::Error::other("Destination filesystem has no block size"));
    }
    Ok(block_size)
}

#[cfg(target_os = "macos")]
fn preserve_sparse_gap(
    file: &std::fs::File,
    start: u64,
    end: u64,
    block_size: u64,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let Some(start) = start.checked_next_multiple_of(block_size) else {
        return Ok(());
    };
    let end = end / block_size * block_size;
    if start >= end {
        return Ok(());
    }
    let (Ok(fp_offset), Ok(fp_length)) = (
        libc::off_t::try_from(start),
        libc::off_t::try_from(end - start),
    ) else {
        return Ok(());
    };
    // APFS can allocate skipped ranges when the copied file is closed.
    // Punch only ranges that the source filesystem reported as holes.
    let gap = libc::fpunchhole_t {
        fp_flags: 0,
        reserved: 0,
        fp_offset,
        fp_length,
    };
    // SAFETY: the descriptor is live and the argument uses Darwin's ABI.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PUNCHHOLE, &gap) } == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if matches!(
        error.raw_os_error(),
        Some(libc::EINVAL | libc::ENOTSUP | libc::EOPNOTSUPP | libc::ENOTTY)
    ) {
        return Ok(());
    }
    Err(error)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn next_extent(file: &std::fs::File, offset: u64, whence: libc::c_int) -> io::Result<Option<u64>> {
    use std::os::fd::AsRawFd;

    let seek_offset = libc::off_t::try_from(offset)
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "sparse extent offset overflow"))?;
    // SAFETY: this is a live file descriptor and does not outlive the call.
    let result = unsafe { libc::lseek(file.as_raw_fd(), seek_offset, whence) };
    if result >= 0 {
        return Ok(Some(result as u64));
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ENXIO) {
        return Ok(None);
    }
    Err(error)
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use std::os::unix::fs::MetadataExt;
    use std::process::Command;

    use crate::lock::{LockOutcome, LockType, SyncData};

    use super::*;

    const SOURCE_PROBE: &str = "CASA_TABLE_COPY_TEST_SOURCE";

    #[test]
    fn a_replacement_does_not_copy_descriptor_staging_files() {
        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("source");
        let replacement = scratch.path().join("replacement");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&replacement).unwrap();
        for name in [
            "table.dat",
            "table.dat_tmp",
            "table.dat_tmp.AbC123dEf456",
            "table.dat_tmp.notes",
        ] {
            fs::write(source.join(name), b"source").unwrap();
        }
        fs::write(replacement.join("table.dat"), b"replacement").unwrap();

        preserve_replacement_tree_entries(&source, &replacement).unwrap();
        assert!(!replacement.join("table.dat_tmp").exists());
        assert!(!replacement.join("table.dat_tmp.AbC123dEf456").exists());
        assert_eq!(
            fs::read(replacement.join("table.dat_tmp.notes")).unwrap(),
            b"source"
        );
        assert_eq!(
            fs::read(replacement.join("table.dat")).unwrap(),
            b"replacement"
        );
    }

    #[test]
    fn a_replacement_keeps_auxiliary_directories_and_links_with_staging_names() {
        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("source");
        let replacement = scratch.path().join("replacement");
        let auxiliary = "table.dat_tmp.observations";
        fs::create_dir_all(source.join(auxiliary)).unwrap();
        fs::write(source.join(auxiliary).join("notes"), b"observation notes").unwrap();
        fs::write(source.join("table.dat"), b"descriptor").unwrap();
        fs::create_dir(&replacement).unwrap();
        let link = "table.dat_tmp.AbC123dEf456";
        let link_target = Path::new(auxiliary).join("notes");
        std::os::unix::fs::symlink(&link_target, source.join(link)).unwrap();
        std::os::unix::fs::symlink("missing", source.join("table.dat_tmp")).unwrap();

        preserve_replacement_tree_entries(&source, &replacement).unwrap();
        assert_eq!(
            fs::read(replacement.join(&link_target)).unwrap(),
            b"observation notes"
        );
        assert_eq!(fs::read_link(replacement.join(link)).unwrap(), link_target);
        assert_eq!(
            fs::read_link(replacement.join("table.dat_tmp")).unwrap(),
            Path::new("missing")
        );
    }

    #[test]
    fn stage_shares_unchanged_root_payloads_only() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let stage = root.path().join("stage");
        let payload = "table.f2_TSM1";
        fs::create_dir_all(source.join("SUBTABLE")).unwrap();
        fs::write(source.join(payload), b"visibility").unwrap();
        fs::write(source.join("SUBTABLE").join(payload), b"subtable").unwrap();
        fs::write(source.join("table.dat"), b"original").unwrap();
        let mut guard = open_lock(&source);
        assert!(guard.acquire(LockType::Write, 1).unwrap().is_acquired());

        copy_locked_table_tree_with_shared_files(&source, &stage, |name| name == payload).unwrap();
        let inode = |path: &Path, file| fs::metadata(path.join(file)).unwrap().ino();
        assert_eq!(inode(&source, payload), inode(&stage, payload));
        assert_ne!(inode(&source, "table.lock"), inode(&stage, "table.lock"));
        assert_ne!(
            inode(&source.join("SUBTABLE"), payload),
            inode(&stage.join("SUBTABLE"), payload)
        );
        fs::write(stage.join("table.dat"), b"reframed").unwrap();
        assert_eq!(fs::read(source.join("table.dat")).unwrap(), b"original");
        fs::remove_dir_all(stage).unwrap();
        assert_eq!(fs::read(source.join(payload)).unwrap(), b"visibility");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn copy_entry_clones_regular_files_to_independent_inodes() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.bin");
        let target = root.path().join("target.bin");
        fs::write(&source, b"original visibility payload").unwrap();

        copy_entry(&source, &target).unwrap();
        assert_ne!(
            fs::metadata(&source).unwrap().ino(),
            fs::metadata(&target).unwrap().ino()
        );
        assert_eq!(fs::read(&target).unwrap(), b"original visibility payload");
        fs::write(&target, b"corrupted payload").unwrap();
        assert_eq!(fs::read(&source).unwrap(), b"original visibility payload");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn sparse_gap_rounds_inward_without_punching_adjacent_data() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("destination");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let block = destination_block_size(&file).unwrap() * 4;
        let mut expected = vec![0; (block * 5) as usize];
        expected[block as usize] = 0x9b;
        expected[(4 * block - 1) as usize] = 0xd2;
        fs::write(&path, &expected).unwrap();

        preserve_sparse_gap(&file, block + 1, 4 * block - 1, block).unwrap();
        assert_eq!(fs::read(&path).unwrap(), expected);
        assert_eq!(
            next_extent(&file, 2 * block, libc::SEEK_HOLE).unwrap(),
            Some(2 * block)
        );
    }

    #[test]
    fn copy_preserves_source_locks_and_subtable_sync_data() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("image");
        let target = root.path().join("copy");
        fs::create_dir_all(source.join("logtable")).unwrap();
        let mut guards = Vec::new();
        for (subdir, rows) in [("", 1), ("logtable", 7)] {
            let table = source.join(subdir);
            fs::write(table.join("table.dat"), [0u8]).unwrap();
            let mut guard = open_lock(&table);
            assert!(guard.acquire(LockType::Write, 1).unwrap().is_acquired());
            let mut sync = SyncData::new();
            sync.record_write(rows, 1, true, &[true]);
            guard.write_sync_data(&sync).unwrap();
            guards.push(guard);
        }

        copy_locked_table_tree(&source, &target).unwrap();
        for (subdir, rows) in [("", 1), ("logtable", 7)] {
            let sync = read_sync_data_from_table_dir(&target.join(subdir))
                .unwrap()
                .unwrap();
            assert_eq!(sync.nrrow, rows);
        }
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "publication::copy_tree::tests::source_lock_probe",
            ])
            .env(SOURCE_PROBE, &source)
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && output.contains("1 passed"),
            "{output}"
        );
        drop(guards);
    }

    #[test]
    fn source_lock_probe() {
        let Some(path) = std::env::var_os(SOURCE_PROBE) else {
            return;
        };
        for subdir in ["", "logtable"] {
            let mut lock = open_lock(&Path::new(&path).join(subdir));
            assert_eq!(
                lock.acquire(LockType::Write, 1).unwrap(),
                LockOutcome::HeldByAnotherProcess,
            );
        }
    }

    #[test]
    fn a_private_rewrite_clears_the_previous_subtable_row_count() {
        let scratch = tempfile::tempdir().unwrap();
        let table = scratch.path();
        fs::write(table.join("table.dat"), [0u8]).unwrap();
        let lock = open_lock(table);
        let mut sync = SyncData::new();
        sync.record_write(7, 1, true, &[true]);
        lock.write_sync_data(&sync).unwrap();
        drop(lock);

        write_private_table_preserving_modes(table, || fs::write(table.join("table.dat"), [1u8]))
            .unwrap();
        assert!(read_sync_data_from_table_dir(table).unwrap().is_none());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn replacement_locks_cover_published_inodes_before_rebinding() {
        use crate::publication::{exchange_directories, lock_table_tree_for_replacement};

        let scratch = tempfile::tempdir().unwrap();
        let live = scratch.path().join("live");
        let stage = scratch.path().join("stage");
        for root in [&live, &stage] {
            fs::create_dir_all(root.join("logtable")).unwrap();
            for subdir in ["", "logtable"] {
                let path = root.join(subdir);
                fs::write(path.join("table.dat"), [0u8]).unwrap();
                drop(open_lock(&path));
            }
        }
        let original = lock_table_tree_for_replacement(&live).unwrap();
        let mut replacement = lock_table_tree_for_replacement(&stage).unwrap();
        exchange_directories(&stage, &live).unwrap();

        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "publication::copy_tree::tests::source_lock_probe",
            ])
            .env(SOURCE_PROBE, &live)
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && output.contains("1 passed"),
            "{output}"
        );

        for lock in &mut replacement {
            let destination = live.join(lock.path().strip_prefix(&stage).unwrap());
            lock.follow_directory_rename(&destination).unwrap();
        }
        assert!(original.iter().all(|lock| {
            lock.matches_table_path(&stage.join(lock.path().strip_prefix(&live).unwrap()))
        }));
    }

    fn open_lock(table: &Path) -> LockFile {
        LockFile::create_or_open(table, false, 0., false).unwrap()
    }

    #[test]
    fn managed_table_file_excludes_obsolete_multifile_and_rejects_symlink_multifile() {
        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("source");
        let replacement = scratch.path().join("replacement");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&replacement).unwrap();
        fs::write(source.join("table.dat"), b"source").unwrap();
        fs::write(source.join("table.mf"), b"obsolete multifile").unwrap();
        fs::write(source.join("notes.txt"), b"keep me").unwrap();
        fs::write(replacement.join("table.dat"), b"replacement").unwrap();

        preserve_replacement_tree_entries(&source, &replacement).unwrap();
        assert!(!replacement.join("table.mf").exists());
        assert_eq!(fs::read(replacement.join("notes.txt")).unwrap(), b"keep me");

        let external = scratch.path().join("external.mf");
        fs::write(&external, b"outside").unwrap();
        std::os::unix::fs::symlink(&external, replacement.join("table.mf")).unwrap();
        let err = write_private_table_preserving_modes(&replacement, || Ok(())).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn table_manager_file_sequence_requires_unsigned_ascii_digits() {
        assert_eq!(table_manager_file_sequence(OsStr::new("table.f0")), Some(0));
        assert_eq!(
            table_manager_file_sequence(OsStr::new("table.f12_TSM3")),
            Some(12)
        );
        assert_eq!(
            table_manager_file_sequence(OsStr::new("table.f0_TSM+1")),
            None
        );
        assert_eq!(
            table_manager_file_sequence(OsStr::new("table.f0_TSM-1")),
            None
        );
        assert_eq!(
            table_manager_file_sequence(OsStr::new("table.f0_TSM")),
            None
        );
    }

    #[test]
    fn copy_locked_table_tree_rejects_destination_inside_source() {
        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("table");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("table.dat"), b"0").unwrap();
        let nested = source.join("nested");
        let err = copy_locked_table_tree(&source, &nested).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(!nested.exists());
    }

    #[test]
    fn copy_locked_table_tree_preserves_symlinked_table_lock_as_symlink() {
        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("source");
        let target = scratch.path().join("target");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("table.dat"), b"0").unwrap();
        std::os::unix::fs::symlink("missing_lock_target", source.join("table.lock")).unwrap();

        copy_locked_table_tree(&source, &target).unwrap();
        assert_eq!(
            fs::read_link(target.join("table.lock")).unwrap(),
            Path::new("missing_lock_target")
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn copy_entry_copies_sparse_files_with_leading_middle_and_trailing_holes() {
        use std::io::{Seek, SeekFrom, Write};

        let scratch = tempfile::tempdir().unwrap();
        let source = scratch.path().join("sparse.bin");
        let target = scratch.path().join("copied.bin");
        let total_len = 512 * 1024;
        {
            let mut file = fs::File::create(&source).unwrap();
            file.seek(SeekFrom::Start(64 * 1024)).unwrap();
            file.write_all(b"extent-one").unwrap();
            file.seek(SeekFrom::Start(256 * 1024)).unwrap();
            file.write_all(b"extent-two").unwrap();
            file.set_len(total_len).unwrap();
        }

        copy_entry(&source, &target).unwrap();
        let expected = fs::read(&source).unwrap();
        let actual = fs::read(&target).unwrap();
        assert_eq!(actual.len() as u64, total_len);
        assert_eq!(actual, expected);
    }
}
