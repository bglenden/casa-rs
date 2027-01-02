// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounds on what an MSv2's tables hold in memory, taken before they hold
//! it. An opened table holds its description and keywords; once a row is
//! read it loads every row, and keeps them while it is open. A bound comes
//! from a table's files and, once it is open, its rows and columns.

#[cfg(unix)]
use std::ffi::CStr;
#[cfg(not(unix))]
use std::fs;
#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::mem::MaybeUninit;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
#[cfg(unix)]
use std::ptr::NonNull;

use casa_core::RecordField;
use casa_tables::Table;

use crate::{MeasurementSet, SubtableId};

/// Bytes allowed each table held open beside its description and
/// keywords: its storage managers' headers, its lock and its handles.
const TABLE_BYTES: usize = 16 << 10;

/// Times their file's size (`table.dat`) a table's description and
/// keywords hold once parsed into records.
const DESCRIPTION_FACTOR: usize = 8;

/// Bytes a loaded cell holds beside its strings' and arrays' contents: its
/// record field, the column's name copied into it, and an array's shape.
const CELL_BYTES: usize = size_of::<RecordField>() + 96;

/// Times their files' size the tables nested in a subtable (a field's
/// ephemerides) hold loaded, their cells unknown until they are opened.
const NESTED_FACTOR: usize = 64;

/// The subtables the opening's readers load: those its catalogue is read
/// from.
const READ: [SubtableId; 10] = [
    SubtableId::Antenna,
    SubtableId::DataDescription,
    SubtableId::Feed,
    SubtableId::Field,
    SubtableId::Observation,
    SubtableId::Polarization,
    SubtableId::Processor,
    SubtableId::Source,
    SubtableId::SpectralWindow,
    SubtableId::State,
];

fn description_opening_bytes(description_len: usize) -> usize {
    TABLE_BYTES.saturating_add(DESCRIPTION_FACTOR.saturating_mul(description_len))
}

/// What opening the MeasurementSet at `path` holds before a row is read:
/// each table's description and keywords (MAIN's, every subtable's, and
/// those nested in `FIELD`: a field's ephemerides).
pub(crate) fn opening_bytes(path: &Path) -> usize {
    #[cfg(unix)]
    {
        let Some(root) = open_root_dir(path) else {
            return 0;
        };
        let mut bytes =
            regular_file_len_at(&root, c"table.dat").map_or(0, description_opening_bytes);
        for_each_entry(&root, |name| {
            let Some(child) = open_child_dir(&root, name) else {
                return;
            };
            if let Some(len) = regular_file_len_at(&child, c"table.dat") {
                bytes = bytes.saturating_add(description_opening_bytes(len));
            }
            if name.to_bytes() == b"FIELD" {
                for_each_entry(&child, |nested_name| {
                    let Some(nested) = open_child_dir(&child, nested_name) else {
                        return;
                    };
                    if let Some(len) = regular_file_len_at(&nested, c"table.dat") {
                        bytes = bytes.saturating_add(description_opening_bytes(len));
                    }
                });
            }
        });
        bytes
    }
    #[cfg(not(unix))]
    {
        let mut bytes =
            regular_file_len(&path.join("table.dat")).map_or(0, description_opening_bytes);
        let Ok(entries) = fs::read_dir(path) else {
            return bytes;
        };
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let child = entry.path();
            if let Some(len) = regular_file_len(&child.join("table.dat")) {
                bytes = bytes.saturating_add(description_opening_bytes(len));
            }
            if entry.file_name() == "FIELD" {
                let Ok(nested_entries) = fs::read_dir(&child) else {
                    continue;
                };
                for nested in nested_entries.flatten() {
                    if !nested.file_type().is_ok_and(|kind| kind.is_dir()) {
                        continue;
                    }
                    if let Some(len) = regular_file_len(&nested.path().join("table.dat")) {
                        bytes = bytes.saturating_add(description_opening_bytes(len));
                    }
                }
            }
        }
        bytes
    }
}

/// Bytes for a table's own description and managers without its subtables.
pub(in crate::observation_io) fn table_opening_bytes(path: &Path) -> usize {
    #[cfg(unix)]
    let description = open_root_dir(path)
        .and_then(|dir| regular_file_len_at(&dir, c"table.dat"))
        .unwrap_or(0);
    #[cfg(not(unix))]
    let description = regular_file_len(&path.join("table.dat")).unwrap_or(0);
    description_opening_bytes(description)
}

/// What `table` holds once its rows are loaded: a record of each row's
/// cells ([`CELL_BYTES`]) and, at most twice, its storage files' contents
/// (the rows' values, and a column's values cached apart from them).
pub(crate) fn loaded_bytes(table: &Table) -> usize {
    let columns = table.schema().map_or(0, |schema| schema.columns().len());
    let files = table.path().map_or(0, storage_bytes);
    table
        .row_count()
        .saturating_mul(columns)
        .saturating_mul(CELL_BYTES)
        .saturating_add(files.saturating_mul(2))
}

/// What the readers of `ms`'s catalogue load: the rows of the subtables
/// they read ([`loaded_bytes`]) and of the tables nested in `FIELD`.
pub(crate) fn read_bytes(ms: &MeasurementSet) -> usize {
    let field_path = ms.subtable(SubtableId::Field).and_then(Table::path);
    let mut total = 0usize;
    for id in READ {
        let Some(table) = ms.subtable(id) else {
            continue;
        };
        let entry_bytes = if id == SubtableId::Field
            && let Some(field) = field_path
        {
            let columns = table.schema().map_or(0, |schema| schema.columns().len());
            let (files, nested) = field_dir_bytes(field);
            table
                .row_count()
                .saturating_mul(columns)
                .saturating_mul(CELL_BYTES)
                .saturating_add(files.saturating_mul(2))
                .saturating_add(nested)
        } else {
            loaded_bytes(table)
        };
        total = total.saturating_add(entry_bytes);
    }
    total
}

/// Sum `FIELD`'s own storage files and any nested ephemeris tables in one
/// directory pass.
fn field_dir_bytes(field: &Path) -> (usize, usize) {
    #[cfg(unix)]
    {
        let Some(dir) = open_root_dir(field) else {
            return (0, 0);
        };
        let mut files = 0usize;
        let mut nested = 0usize;
        for_each_entry(&dir, |name| {
            if name.to_bytes().starts_with(b"table.f") {
                if let Some(len) = regular_file_len_at(&dir, name) {
                    files = files.saturating_add(len);
                }
            } else if let Some(child) = open_child_dir(&dir, name)
                && regular_file_len_at(&child, c"table.dat").is_some()
            {
                let child_bytes = TABLE_BYTES
                    .saturating_add(NESTED_FACTOR.saturating_mul(storage_bytes_dir(&child)));
                nested = nested.saturating_add(child_bytes);
            }
        });
        (files, nested)
    }
    #[cfg(not(unix))]
    {
        let Ok(entries) = fs::read_dir(field) else {
            return (0, 0);
        };
        let mut files = 0usize;
        let mut nested = 0usize;
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_file() {
                if entry.file_name().to_string_lossy().starts_with("table.f")
                    && let Ok(meta) = entry.metadata()
                {
                    files = files.saturating_add(usize::try_from(meta.len()).unwrap_or(usize::MAX));
                }
            } else if kind.is_dir() {
                let child = entry.path();
                if regular_file_len(&child.join("table.dat")).is_some() {
                    let child_bytes = TABLE_BYTES
                        .saturating_add(NESTED_FACTOR.saturating_mul(storage_bytes(&child)));
                    nested = nested.saturating_add(child_bytes);
                }
            }
        }
        (files, nested)
    }
}

/// Warm the admitted catalogue tables with one row read per table. Readers
/// still check their individual cells so an unreadable unused column does
/// not become a requirement for opening the catalogue.
pub(in crate::observation_io) fn prefetch_catalogue_rows(ms: &MeasurementSet) {
    for table in READ.iter().filter_map(|id| ms.subtable(*id)) {
        let _ = table.rows();
    }
}

/// The bytes a table directory's storage managers' files (`table.f*`)
/// hold on disk.
pub(in crate::observation_io) fn storage_bytes(directory: &Path) -> usize {
    #[cfg(unix)]
    {
        open_root_dir(directory).map_or(0, |dir| storage_bytes_dir(&dir))
    }
    #[cfg(not(unix))]
    {
        let Ok(entries) = fs::read_dir(directory) else {
            return 0;
        };
        entries
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("table.f"))
            .filter_map(|entry| entry.metadata().ok())
            .filter(fs::Metadata::is_file)
            .map(|meta| usize::try_from(meta.len()).unwrap_or(usize::MAX))
            .fold(0usize, usize::saturating_add)
    }
}

#[cfg(unix)]
fn open_root_dir(path: &Path) -> Option<File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NONBLOCK)
        .open(path)
        .ok()
}

#[cfg(unix)]
fn open_child_dir(parent: &File, name: &CStr) -> Option<File> {
    if matches!(name.to_bytes(), b"" | b"." | b"..") {
        return None;
    }
    // SAFETY: `parent` is a valid directory fd and `name` is a NUL-terminated C string
    // that outlives the syscall. `O_CREAT` is not set so no mode argument is read.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY
                | libc::O_DIRECTORY
                | libc::O_NOFOLLOW
                | libc::O_NONBLOCK
                | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return None;
    }
    // SAFETY: `openat` returned a fresh descriptor owned exclusively here.
    Some(unsafe { File::from_raw_fd(fd) })
}

#[cfg(unix)]
fn regular_file_len_at(dir: &File, name: &CStr) -> Option<usize> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `dir` is a valid directory fd, `name` is NUL-terminated, and `stat`
    // points to writable storage for `libc::stat`.
    let rc = unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return None;
    }
    // SAFETY: `fstatat` succeeded and initialized `stat`.
    let stat = unsafe { stat.assume_init() };
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return None;
    }
    let len = u64::try_from(stat.st_size).unwrap_or(0);
    Some(usize::try_from(len).unwrap_or(usize::MAX))
}

#[cfg(unix)]
struct DirStream(NonNull<libc::DIR>);

#[cfg(unix)]
impl DirStream {
    fn open(directory: &File) -> Option<Self> {
        // SAFETY: `directory` is a valid directory fd and `c"."` is a static C string.
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                c".".as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return None;
        }
        // SAFETY: `openat` returned a fresh descriptor owned exclusively here.
        let scan = unsafe { File::from_raw_fd(fd) };
        // SAFETY: `scan` is a valid open directory fd; ownership transfers on success.
        let stream = unsafe { libc::fdopendir(scan.as_raw_fd()) };
        let stream = NonNull::new(stream)?;
        let _ = scan.into_raw_fd();
        Some(Self(stream))
    }
}

#[cfg(unix)]
impl Drop for DirStream {
    fn drop(&mut self) {
        // SAFETY: `self.0` was returned by `fdopendir` and is uniquely owned here.
        unsafe { libc::closedir(self.0.as_ptr()) };
    }
}

#[cfg(unix)]
fn for_each_entry(directory: &File, mut visit: impl FnMut(&CStr)) {
    let Some(stream) = DirStream::open(directory) else {
        return;
    };
    loop {
        // SAFETY: `stream.0` is uniquely owned here; returned dirent borrows `stream`
        // only until the next `readdir` call.
        let entry = unsafe { libc::readdir(stream.0.as_ptr()) };
        if entry.is_null() {
            break;
        }
        // SAFETY: non-null `dirent` has a NUL-terminated `d_name`.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if !matches!(name.to_bytes(), b"." | b"..") {
            visit(name);
        }
    }
}

#[cfg(unix)]
fn storage_bytes_dir(directory: &File) -> usize {
    let mut bytes = 0usize;
    for_each_entry(directory, |name| {
        if name.to_bytes().starts_with(b"table.f")
            && let Some(len) = regular_file_len_at(directory, name)
        {
            bytes = bytes.saturating_add(len);
        }
    });
    bytes
}

#[cfg(not(unix))]
fn regular_file_len(path: &Path) -> Option<usize> {
    let meta = fs::symlink_metadata(path).ok()?;
    meta.file_type()
        .is_file()
        .then(|| usize::try_from(meta.len()).unwrap_or(usize::MAX))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn opening_and_storage_bytes_ignore_symlinks_and_follow_root_symlink() {
        let root = tempfile::tempdir().expect("root");
        let outside = root.path().join("outside");
        fs::create_dir(&outside).expect("outside");
        fs::write(outside.join("big.dat"), vec![0u8; 1024]).expect("big.dat");
        fs::write(outside.join("table.dat"), vec![0u8; 512]).expect("outside table.dat");
        fs::write(outside.join("table.f0"), vec![0u8; 2048]).expect("outside table.f0");

        let ms = root.path().join("sample.ms");
        fs::create_dir(&ms).expect("ms");
        fs::write(ms.join("table.dat"), vec![0u8; 100]).expect("main table.dat");
        fs::write(ms.join("table.f0"), vec![0u8; 250]).expect("main table.f0");

        let field = ms.join("FIELD");
        fs::create_dir(&field).expect("FIELD");
        fs::write(field.join("table.dat"), vec![0u8; 50]).expect("FIELD table.dat");
        fs::write(field.join("table.f0"), vec![0u8; 40]).expect("FIELD table.f0");

        let ephem = field.join("EPHEM0");
        fs::create_dir(&ephem).expect("EPHEM0");
        fs::write(ephem.join("table.dat"), vec![0u8; 20]).expect("EPHEM0 table.dat");
        fs::write(ephem.join("table.f0"), vec![0u8; 30]).expect("EPHEM0 table.f0");

        let expected_opening = description_opening_bytes(100)
            + description_opening_bytes(50)
            + description_opening_bytes(20);
        assert_eq!(opening_bytes(&ms), expected_opening);
        assert_eq!(storage_bytes(&ms), 250);
        assert_eq!(
            field_dir_bytes(&field),
            (40, TABLE_BYTES + NESTED_FACTOR * 30)
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            // Symlinks inside the MS directory must never be followed or charged.
            symlink(&outside, ms.join("ANTENNA")).expect("symlink subtable");
            symlink(&outside, field.join("EPHEM_LINK")).expect("symlink ephem");
            symlink(outside.join("big.dat"), ms.join("table.f1")).expect("symlink data");
            let sym_table = ms.join("SOURCE");
            fs::create_dir(&sym_table).expect("SOURCE");
            symlink(outside.join("big.dat"), sym_table.join("table.dat"))
                .expect("symlink table.dat");

            assert_eq!(opening_bytes(&ms), expected_opening);
            assert_eq!(table_opening_bytes(&sym_table), TABLE_BYTES);
            assert_eq!(storage_bytes(&ms), 250);
            assert_eq!(
                field_dir_bytes(&field),
                (40, TABLE_BYTES + NESTED_FACTOR * 30)
            );

            // A symlink at the MS root itself remains attachable.
            let root_link = root.path().join("linked.ms");
            symlink(&ms, &root_link).expect("root symlink");
            assert_eq!(opening_bytes(&root_link), expected_opening);
            assert_eq!(storage_bytes(&root_link), 250);
        }
    }

    #[test]
    fn description_opening_bytes_saturates_without_overflow() {
        assert_eq!(description_opening_bytes(usize::MAX), usize::MAX);
    }
}
