// SPDX-License-Identifier: LGPL-3.0-or-later
//! The same read interface for a separate data-manager file and a logical
//! file in a casacore MultiFile container.

use std::fs::{self, File, Metadata};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use casa_aipsio::AipsIo;

use super::multifile::{MultiFile, MultiFileEntry, manager_sequence, supports_multifile};
use super::table_control::{TableDatResult, read_table_dat_dispatch};

pub(super) enum DataFile {
    Separate(File),
    Packed(MultiFileEntry),
}

impl DataFile {
    pub(super) fn is_file(path: &Path) -> bool {
        match packed_member(path) {
            Ok(Some(_)) => true,
            Ok(None) => path.is_file(),
            Err(_) => false,
        }
    }

    pub(super) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        if let Some(member) = packed_member(path)? {
            return Ok(Self::Packed(member));
        }
        File::open(path).map(Self::Separate)
    }

    pub(super) fn metadata(path: &Path) -> io::Result<Metadata> {
        match packed_location(path)? {
            Some((container, _)) => fs::metadata(container),
            None => fs::metadata(path),
        }
    }

    pub(super) fn aips(path: impl AsRef<Path>) -> io::Result<AipsIo> {
        Ok(AipsIo::new_read_only(BufferedDataFile(BufReader::new(
            Self::open(path)?,
        ))))
    }

    pub(super) fn read_all(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        match Self::open(path)? {
            Self::Separate(mut file) => {
                file.read_to_end(&mut bytes)?;
            }
            Self::Packed(mut entry) => {
                let len = usize::try_from(entry.len()).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "MultiFile member exceeds address space",
                    )
                })?;
                bytes.try_reserve_exact(len).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "failed to allocate MultiFile member buffer",
                    )
                })?;
                entry.read_to_end(&mut bytes)?;
            }
        }
        Ok(bytes)
    }

    pub(super) fn len(&self) -> io::Result<u64> {
        match self {
            Self::Separate(file) => Ok(file.metadata()?.len()),
            Self::Packed(file) => Ok(file.len()),
        }
    }

    #[cfg(unix)]
    pub(super) fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        use std::os::unix::fs::FileExt;

        match self {
            Self::Separate(file) => file.read_exact_at(bytes, offset),
            Self::Packed(file) => file.read_exact_at(bytes, offset),
        }
    }

    pub(super) fn read_exact_at_or_seek(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
    ) -> io::Result<()> {
        #[cfg(unix)]
        {
            self.read_exact_at(bytes, offset)
        }
        #[cfg(windows)]
        {
            match self {
                Self::Separate(file) => {
                    use std::os::windows::fs::FileExt;

                    let mut buf = bytes;
                    let mut pos = offset;
                    while !buf.is_empty() {
                        match file.seek_read(buf, pos) {
                            Ok(0) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "failed to fill whole buffer",
                                ));
                            }
                            Ok(read) => {
                                pos = pos.checked_add(read as u64).ok_or_else(|| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidInput,
                                        "file read offset overflowed",
                                    )
                                })?;
                                buf = &mut buf[read..];
                            }
                            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(())
                }
                Self::Packed(file) => file.read_exact_at(bytes, offset),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            match self {
                Self::Separate(file) => {
                    file.seek(SeekFrom::Start(offset))?;
                    file.read_exact(bytes)
                }
                Self::Packed(file) => file.read_exact_at(bytes, offset),
            }
        }
    }
}

/// File identity for a retained data-manager layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::storage) struct DataFileStamp {
    device: u64,
    inode: u64,
    changed: (i64, i64),
    length: u64,
}

impl DataFileStamp {
    #[cfg(unix)]
    fn from_metadata(metadata: &Metadata) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;
        Some(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
            length: metadata.len(),
        })
    }

    #[cfg(not(unix))]
    fn from_metadata(_metadata: &Metadata) -> Option<Self> {
        None
    }

    pub(in crate::storage) fn read(path: &Path) -> Option<Self> {
        Self::from_metadata(&DataFile::metadata(path).ok()?)
    }

    /// Identify the handle selected for reading, without looking up its path.
    pub(in crate::storage) fn for_open_file(file: &DataFile) -> Option<Self> {
        let DataFile::Separate(file) = file else {
            return None;
        };
        Self::from_metadata(&file.metadata().ok()?)
    }

    pub(in crate::storage) fn capture(path: &Path) -> Option<Self> {
        Self::read(path)?.when_stable()
    }

    pub(in crate::storage) fn when_stable(self) -> Option<Self> {
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        let seconds = u64::try_from(self.changed.0).ok()?;
        let nanos = u32::try_from(self.changed.1).ok()?;
        if nanos >= 1_000_000_000 {
            return None;
        }
        let changed = UNIX_EPOCH.checked_add(Duration::new(seconds, nanos))?;
        // A recent external write may share the same ctime on a filesystem
        // with coarse timestamps. Leave that handle on fresh layout reads.
        let age = SystemTime::now().duration_since(changed).ok()?;
        (age >= Duration::from_secs(1)).then_some(self)
    }
}

fn packed_member(path: &Path) -> io::Result<Option<MultiFileEntry>> {
    let Some((container, member)) = packed_location(path)? else {
        return Ok(None);
    };
    MultiFile::open(&container)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
        .entry(member)
        .map(Some)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("missing MultiFile member {member}"),
            )
        })
}

fn packed_location(path: &Path) -> io::Result<Option<(std::path::PathBuf, &str)>> {
    let Some((directory, member)) = path
        .parent()
        .zip(path.file_name().and_then(|name| name.to_str()))
    else {
        return Ok(None);
    };
    let Some(sequence) = manager_sequence(member) else {
        return Ok(None);
    };
    let container = directory.join("table.mf");
    if !container.is_file() {
        return Ok(None);
    }
    let table = read_table_dat_dispatch(&directory.join(super::TABLE_CONTROL_FILE))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let TableDatResult::Plain(table) = table else {
        return Ok(None);
    };
    if !table.uses_multifile()
        || !table
            .column_set
            .data_managers
            .iter()
            .any(|manager| manager.seq_nr == sequence && supports_multifile(&manager.type_name))
    {
        return Ok(None);
    }
    Ok(Some((container, member)))
}

pub(super) trait DataRead: Read + Seek {
    fn data_len(&self) -> io::Result<u64>;
}

impl DataRead for File {
    fn data_len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
}

impl DataRead for DataFile {
    fn data_len(&self) -> io::Result<u64> {
        self.len()
    }
}

impl Read for DataFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Separate(file) => file.read(bytes),
            Self::Packed(file) => file.read(bytes),
        }
    }
}

impl Seek for DataFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Separate(file) => file.seek(position),
            Self::Packed(file) => file.seek(position),
        }
    }
}

impl Write for DataFile {
    fn write(&mut self, _data: &[u8]) -> io::Result<usize> {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BufferedDataFile(BufReader<DataFile>);

impl Read for BufferedDataFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.0.read(bytes)
    }
}

impl Seek for BufferedDataFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.0.seek(position)
    }
}

impl Write for BufferedDataFile {
    fn write(&mut self, _data: &[u8]) -> io::Result<usize> {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separate_data_file_reads_positioned_slices_and_rejects_short_eof() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("payload.bin");
        fs::write(&path, b"0123456789abcdef").unwrap();

        assert!(DataFile::is_file(&path));
        assert!(!DataFile::is_file(dir.path()));
        assert_eq!(DataFile::read_all(&path).unwrap(), b"0123456789abcdef");

        let mut file = DataFile::open(&path).unwrap();
        assert_eq!(file.len().unwrap(), 16);

        let mut buf = [0u8; 4];
        file.read_exact_at_or_seek(&mut buf, 10).unwrap();
        assert_eq!(&buf, b"abcd");

        let mut empty = [];
        file.read_exact_at_or_seek(&mut empty, 16).unwrap();

        let err = file.read_exact_at_or_seek(&mut buf, 14).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let write_err = file.write(b"x").unwrap_err();
        assert_eq!(write_err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn data_file_stamp_when_stable_rejects_invalid_and_fresh_timestamps() {
        let base = DataFileStamp {
            device: 1,
            inode: 2,
            changed: (1_000, 500),
            length: 16,
        };
        assert_eq!(base.when_stable(), Some(base));

        let invalid_nanos = DataFileStamp {
            changed: (i64::MAX, 1_000_000_000),
            ..base
        };
        assert_eq!(invalid_nanos.when_stable(), None);

        let negative_ctime = DataFileStamp {
            changed: (-1, 0),
            ..base
        };
        assert_eq!(negative_ctime.when_stable(), None);

        let future_ctime = DataFileStamp {
            changed: (i64::MAX / 2, 0),
            ..base
        };
        assert_eq!(future_ctime.when_stable(), None);
    }
}
