// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::{CStr, CString, OsStr};
use std::fs::{File, Metadata};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
}

impl FileIdentity {
    fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
}

#[derive(Clone, Copy)]
struct RegularEntryStat {
    identity: FileIdentity,
    len: u64,
    mtime: (i64, i64),
}

fn entry_name(name: &OsStr) -> io::Result<CString> {
    if Path::new(name).file_name() != Some(name) {
        return Err(io::Error::other("expected a directory entry name"));
    }
    CString::new(name.as_bytes()).map_err(|_| io::Error::other("entry name contains NUL"))
}

fn openat_retrying(
    directory: &File,
    entry: &CStr,
    flags: i32,
    mode: libc::c_uint,
) -> io::Result<File> {
    loop {
        // SAFETY: the descriptor and entry name stay valid. The mode argument
        // is used only when O_CREAT is included in flags.
        let fd = unsafe { libc::openat(directory.as_raw_fd(), entry.as_ptr(), flags, mode) };
        if fd >= 0 {
            // SAFETY: this descriptor was opened above and has no other owner.
            return Ok(unsafe { File::from_raw_fd(fd) });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn open_entry(directory: &File, entry: &CStr, flags: i32) -> io::Result<File> {
    // The variadic mode argument uses the C integer promotion of mode_t.
    let file = openat_retrying(
        directory,
        entry,
        flags | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        0o600,
    )?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("expected a regular directory entry"));
    }
    Ok(file)
}

fn stat_regular_entry(directory: &File, entry: &CStr) -> io::Result<RegularEntryStat> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: the directory descriptor and C string stay valid; fstatat
    // initializes `stat` on success.
    let status = unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            entry.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fstatat succeeded and initialized `stat`.
    let stat = unsafe { stat.assume_init() };
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(io::Error::other("expected a regular directory entry"));
    }
    let len = u64::try_from(stat.st_size)
        .map_err(|_| io::Error::other("regular directory entry has negative size"))?;
    #[allow(
        clippy::unnecessary_cast,
        reason = "libc::stat integer widths differ across Linux and macOS"
    )]
    Ok(RegularEntryStat {
        identity: FileIdentity {
            dev: stat.st_dev as u64,
            ino: stat.st_ino as u64,
        },
        len,
        mtime: (stat.st_mtime as i64, stat.st_mtime_nsec as i64),
    })
}

/// Open a regular file in an already opened directory without following a link.
///
/// # Errors
/// Returns an I/O error for an invalid name, unreadable entry, or non-file.
pub fn open_regular_directory_entry(directory: &File, name: &OsStr) -> io::Result<File> {
    open_entry(directory, &entry_name(name)?, libc::O_RDONLY)
}

/// Keep a symbolic link's inode alive without opening its referent.
/// # Errors
/// Returns an I/O error for an invalid name, unreadable entry, or non-link.
pub fn open_symlink_directory_entry(directory: &File, name: &OsStr) -> io::Result<File> {
    let entry = entry_name(name)?;
    #[cfg(target_os = "linux")]
    let flags = libc::O_PATH | libc::O_NOFOLLOW;
    #[cfg(target_os = "macos")]
    let flags = libc::O_SYMLINK | libc::O_NONBLOCK;
    let file = openat_retrying(directory, &entry, flags | libc::O_CLOEXEC, 0)?;
    if !file.metadata()?.is_symlink() {
        return Err(io::Error::other("expected a symbolic link directory entry"));
    }
    Ok(file)
}

/// Stage a file and publish or clean it up relative to an open directory.
pub struct StagedDirectoryFile<'a> {
    directory: &'a File,
    name: CString,
    file: File,
    cleanup: Option<FileIdentity>,
}

impl<'a> StagedDirectoryFile<'a> {
    /// Make a private file in the captured directory.
    ///
    /// `directory_name` supplies the diagnostic path for a generated name.
    /// Creation itself uses the descriptor.
    ///
    /// # Errors
    /// Returns an I/O error if the directory or a new file cannot be opened.
    pub fn new(directory: &'a File, directory_name: &Path) -> io::Result<Self> {
        let generated = tempfile::Builder::new()
            .prefix(".imageexpr-")
            .disable_cleanup(true)
            .make_in(directory_name, |path| {
                let entry = entry_name(path.file_name().expect("generated staging name"))?;
                open_entry(
                    directory,
                    &entry,
                    libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
                )
            })?;
        let name = entry_name(
            generated
                .path()
                .file_name()
                .expect("generated staging name"),
        )?;
        let (file, _) = generated.into_parts();
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                // SAFETY: the directory descriptor and entry name are valid.
                unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0) };
                return Err(error);
            }
        };
        Ok(Self {
            directory,
            name,
            file,
            cleanup: Some(FileIdentity::from_metadata(&metadata)),
        })
    }

    /// The writable staging file.
    pub fn file_mut(&mut self) -> &mut File {
        &mut self.file
    }

    /// Exchange with the expected target and retain the published file handle.
    ///
    /// If the old target changed, restore it. If another change prevents safe
    /// restoration, retain the displaced file at the staging name for recovery.
    ///
    /// # Errors
    /// Returns an I/O error if identities changed or replacement failed.
    pub fn replace(&mut self, target: &OsStr, expected: &Metadata) -> io::Result<File> {
        let target = entry_name(target)?;
        if target == self.name {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "staging file cannot replace itself",
            ));
        }
        let published = self.file.try_clone()?;
        let staged = FileIdentity::from_metadata(&published.metadata()?);
        if !self.matches(&self.name, staged) {
            return Err(io::Error::other("staged file changed before publication"));
        }
        let exchange = || super::exchange_paths_at(self.directory.as_raw_fd(), &self.name, &target);
        exchange()?;
        let expected_identity = FileIdentity::from_metadata(expected);
        let expected_mtime = (expected.mtime(), expected.mtime_nsec());
        let previous = stat_regular_entry(self.directory, &self.name);
        if let Ok(current) = previous
            && current.identity == expected_identity
            && current.len == expected.len()
            && current.mtime == expected_mtime
        {
            self.cleanup = Some(current.identity);
            return Ok(published);
        }
        if self.matches(&target, staged) && exchange().is_ok() && self.matches(&self.name, staged) {
            return Err(io::Error::other("target entry changed during publication"));
        }
        self.cleanup = None;
        Err(io::Error::other(format!(
            "target entry changed during publication, recovery entry {} retained",
            self.name.to_string_lossy()
        )))
    }

    fn matches(&self, entry: &CStr, expected: FileIdentity) -> bool {
        stat_regular_entry(self.directory, entry).is_ok_and(|current| current.identity == expected)
    }
}

impl Drop for StagedDirectoryFile<'_> {
    fn drop(&mut self) {
        if self
            .cleanup
            .is_some_and(|expected| self.matches(&self.name, expected))
        {
            // SAFETY: the descriptor and entry name stay valid during cleanup.
            unsafe { libc::unlinkat(self.directory.as_raw_fd(), self.name.as_ptr(), 0) };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn a_pinned_link_keeps_its_identity_after_unlink() -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir()?;
        let directory = super::super::open_directory_identity(root.path())?;
        let entry = root.path().join("link");
        symlink("referent", &entry)?;
        let pinned = open_symlink_directory_entry(&directory, OsStr::new("link"))?;
        let before = FileIdentity::from_metadata(&entry.symlink_metadata()?);
        assert_eq!(FileIdentity::from_metadata(&pinned.metadata()?), before);
        fs::remove_file(&entry)?;
        symlink("referent", &entry)?;
        assert_eq!(FileIdentity::from_metadata(&pinned.metadata()?), before);
        assert_ne!(
            FileIdentity::from_metadata(&pinned.metadata()?),
            FileIdentity::from_metadata(&entry.symlink_metadata()?)
        );
        Ok(())
    }

    #[test]
    fn replacement_preserves_a_new_target_at_the_commit_boundary() -> io::Result<()> {
        let path = tempfile::tempdir()?;
        let captured = super::super::open_directory_identity(path.path())?;
        let target = path.path().join("target");
        fs::write(&target, "old contents")?;
        let original = File::open(&target)?;
        let mut staged = StagedDirectoryFile::new(&captured, path.path())?;
        staged.file_mut().write_all(b"write attempt")?;
        let decoy = path.path().join("decoy");
        fs::write(&decoy, "replacement")?;
        fs::rename(decoy, &target)?;
        assert!(
            staged
                .replace(OsStr::new("target"), &original.metadata()?)
                .is_err()
        );
        drop(staged);
        assert_eq!(fs::read_to_string(target)?, "replacement");
        assert_eq!(path.path().read_dir()?.count(), 1);
        Ok(())
    }

    #[test]
    fn cleanup_uses_the_open_directory_after_rename() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("original");
        let moved = parent.path().join("moved");
        fs::create_dir(&path)?;
        let captured = super::super::open_directory_identity(&path)?;
        let mut staged = StagedDirectoryFile::new(&captured, &path)?;
        staged.file_mut().write_all(b"write attempt")?;
        fs::rename(&path, &moved)?;
        fs::create_dir(&path)?;
        let decoy = path.join(OsStr::from_bytes(staged.name.to_bytes()));
        fs::write(&decoy, "unrelated contents")?;
        drop(staged);
        assert_eq!(moved.read_dir()?.count(), 0);
        assert_eq!(fs::read_to_string(decoy)?, "unrelated contents");
        Ok(())
    }

    #[test]
    fn drop_cleans_up_unreadable_staged_file_without_opening_it() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let captured = super::super::open_directory_identity(dir.path())?;
        let mut staged = StagedDirectoryFile::new(&captured, dir.path())?;
        staged.file_mut().write_all(b"secret")?;
        staged
            .file_mut()
            .set_permissions(fs::Permissions::from_mode(0o000))?;
        drop(staged);
        assert_eq!(dir.path().read_dir()?.count(), 0);
        Ok(())
    }

    #[test]
    fn replace_rejects_self_and_rolls_back_symlink_substitution() -> io::Result<()> {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir()?;
        let captured = super::super::open_directory_identity(dir.path())?;
        let target = dir.path().join("target");
        fs::write(&target, "original")?;
        let expected = fs::metadata(&target)?;
        let mut staged = StagedDirectoryFile::new(&captured, dir.path())?;
        let own_name = OsStr::from_bytes(staged.name.to_bytes()).to_owned();
        assert_eq!(
            staged.replace(&own_name, &expected).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        fs::remove_file(&target)?;
        symlink("elsewhere", &target)?;
        assert!(staged.replace(OsStr::new("target"), &expected).is_err());
        drop(staged);
        assert_eq!(fs::read_link(&target)?, Path::new("elsewhere"));
        assert_eq!(dir.path().read_dir()?.count(), 1);
        Ok(())
    }

    #[test]
    fn entry_name_rejects_traversal_and_paths() {
        for invalid in ["", ".", "..", "/", "a/b", "a/", "./a"] {
            assert!(entry_name(OsStr::new(invalid)).is_err(), "{invalid:?}");
        }
        assert!(entry_name(OsStr::new("valid.json")).is_ok());
    }
}
