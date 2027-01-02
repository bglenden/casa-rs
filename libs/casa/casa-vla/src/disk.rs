// SPDX-License-Identifier: LGPL-3.0-or-later
//! Disk-based VLA logical-record reassembly.

use std::fs::File;
use std::io::{BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};

use crate::VlaError;
use crate::record::{
    AntennaDataArea, CdaId, CircularPolarization, CorrelatorDataArea, RecordControlArea,
    StokesProduct, SubarrayDataArea,
};

/// Physical archive record size in bytes.
pub const PHYSICAL_RECORD_SIZE: usize = 2048;
/// Maximum physical archive record size in bytes for on-disk export files.
pub const DISK_PHYSICAL_RECORD_SIZE: usize = 13 * PHYSICAL_RECORD_SIZE;
/// Bytes of tape header at the front of each physical record.
pub const PHYSICAL_RECORD_HEADER_SIZE: usize = 4;
/// Bytes contributed by a 2048-byte synthetic physical record to the payload.
pub const PHYSICAL_RECORD_DATA_BYTES: usize = PHYSICAL_RECORD_SIZE - PHYSICAL_RECORD_HEADER_SIZE;
/// Maximum logical-record payload accepted by the native reader.
pub const MAX_LOGICAL_RECORD_SIZE: usize = 850_000;

/// Maximum payload bytes carried by one variable-length on-disk physical record.
const DISK_PHYSICAL_RECORD_DATA_BYTES: usize =
    DISK_PHYSICAL_RECORD_SIZE - PHYSICAL_RECORD_HEADER_SIZE;
/// Minimum logical-record length in bytes (the 4-byte RCA length word itself).
const MIN_LOGICAL_RECORD_SIZE: usize = 4;

/// Header at the front of each 2048-byte physical record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskPhysicalRecordHeader {
    /// One-indexed physical-record sequence number.
    pub current: u16,
    /// Total physical records in the logical record.
    pub total: u16,
}

impl DiskPhysicalRecordHeader {
    fn parse(bytes: &[u8]) -> Self {
        Self {
            current: u16::from_be_bytes([bytes[0], bytes[1]]),
            total: u16::from_be_bytes([bytes[2], bytes[3]]),
        }
    }
}

/// A fully reassembled logical VLA archive record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalRecord {
    path: PathBuf,
    bytes: Vec<u8>,
    physical_records: u16,
}

impl LogicalRecord {
    /// Return the source archive file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Return the logical-record bytes without physical-record headers.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Return the number of physical records used to assemble this record.
    pub fn physical_records(&self) -> u16 {
        self.physical_records
    }

    /// Build a Record Control Area view.
    pub fn rca(&self) -> RecordControlArea<'_> {
        RecordControlArea::new(&self.bytes)
    }

    /// Build a Subarray Data Area view.
    pub fn sda(&self) -> Result<SubarrayDataArea<'_>, String> {
        SubarrayDataArea::from_record(&self.bytes)
    }

    /// Build an Antenna Data Area view for the selected antenna index.
    pub fn ada(&self, which: usize) -> Result<AntennaDataArea<'_>, String> {
        let rca = self.rca();
        AntennaDataArea::new(&self.bytes, rca.ada_offset_bytes(which)?)
    }

    /// Build a Correlator Data Area view for the selected CDA.
    pub fn cda(&self, which: CdaId) -> Result<CorrelatorDataArea<'_>, String> {
        let rca = self.rca();
        let sda = self.sda()?;
        CorrelatorDataArea::new(
            &self.bytes,
            rca.cda_offset_bytes(which.index())?,
            rca.cda_baseline_bytes(which.index())?,
            rca.n_antennas()?,
            sda.true_channels(which)?,
        )
    }

    /// Derive Stokes products for the selected CDA and antenna pair.
    pub fn stokes_products(
        &self,
        cda: CdaId,
        ant1: usize,
        ant2: usize,
    ) -> Result<Vec<StokesProduct>, String> {
        let sda = self.sda()?;
        let ada1 = self.ada(ant1)?;
        let ada2 = self.ada(ant2)?;
        sda.if_usage(cda)?
            .into_iter()
            .map(|usage| {
                let first = ada1.if_polarization(usage.ant1)?;
                let second = ada2.if_polarization(usage.ant2)?;
                Ok(match (first, second) {
                    (CircularPolarization::Right, CircularPolarization::Right) => StokesProduct::Rr,
                    (CircularPolarization::Left, CircularPolarization::Left) => StokesProduct::Ll,
                    (CircularPolarization::Right, CircularPolarization::Left) => StokesProduct::Rl,
                    (CircularPolarization::Left, CircularPolarization::Right) => StokesProduct::Lr,
                })
            })
            .collect()
    }
}

/// Read disk-based VLA export files and reassemble logical records.
pub struct VlaDiskReader<R> {
    path: PathBuf,
    reader: R,
    block_index: u64,
    physical_record_mode: PhysicalRecordMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PhysicalRecordMode {
    Fixed(usize),
    DiskVariable,
}

impl VlaDiskReader<BufReader<File>> {
    /// Open a disk archive file (following symlinks to regular files).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, VlaError> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path)
            .map_err(|source| VlaError::io(format!("open {}", path.display()), source))?;
        let metadata = file
            .metadata()
            .map_err(|source| VlaError::io(format!("stat {}", path.display()), source))?;
        if !metadata.is_file() {
            return Err(VlaError::invalid_archive(
                &path,
                "archive path is not a regular file",
            ));
        }
        Ok(Self::with_physical_record_size(
            path,
            BufReader::new(file),
            PhysicalRecordMode::DiskVariable,
        ))
    }
}

impl<R: Read> VlaDiskReader<R> {
    /// Create a reader from any `Read` implementation and an associated display path.
    pub fn new(path: impl Into<PathBuf>, reader: R) -> Self {
        Self::with_physical_record_size(
            path,
            reader,
            PhysicalRecordMode::Fixed(PHYSICAL_RECORD_SIZE),
        )
    }

    fn with_physical_record_size(
        path: impl Into<PathBuf>,
        reader: R,
        physical_record_mode: PhysicalRecordMode,
    ) -> Self {
        Self {
            path: path.into(),
            reader,
            block_index: 0,
            physical_record_mode,
        }
    }

    /// Read the next logical record from disk.
    pub fn next_record(&mut self) -> Result<Option<LogicalRecord>, VlaError> {
        match self.physical_record_mode {
            PhysicalRecordMode::Fixed(size) => self.next_record_fixed(size),
            PhysicalRecordMode::DiskVariable => self.next_record_disk_variable(),
        }
    }

    fn parse_initial_block(
        &self,
        block: &[u8],
    ) -> Result<Option<(DiskPhysicalRecordHeader, usize)>, VlaError> {
        let header = DiskPhysicalRecordHeader::parse(block);
        if header.current != 1 || header.total == 0 || header.total > 39 {
            return Ok(None);
        }
        let logical_words = i32::from_be_bytes([block[4], block[5], block[6], block[7]]);
        if logical_words <= 0 {
            return Ok(None);
        }
        let logical_len = usize::try_from(logical_words)
            .ok()
            .and_then(|words| words.checked_mul(2))
            .ok_or_else(|| {
                VlaError::invalid_archive(
                    &self.path,
                    format!("logical record exceeds limit: {logical_words} words"),
                )
            })?;
        if logical_len < MIN_LOGICAL_RECORD_SIZE {
            return Err(VlaError::invalid_archive(
                &self.path,
                format!("logical record too short: {logical_len} bytes"),
            ));
        }
        if logical_len > MAX_LOGICAL_RECORD_SIZE {
            return Err(VlaError::invalid_archive(
                &self.path,
                format!("logical record exceeds limit: {logical_len} bytes"),
            ));
        }
        Ok(Some((header, logical_len)))
    }

    fn next_record_fixed(
        &mut self,
        physical_record_size: usize,
    ) -> Result<Option<LogicalRecord>, VlaError> {
        loop {
            let first_block = match self.read_fixed_block(physical_record_size)? {
                Some(block) => block,
                None => return Ok(None),
            };
            let Some((header, logical_len)) = self.parse_initial_block(&first_block)? else {
                continue;
            };

            let physical_record_data_bytes = physical_record_size - PHYSICAL_RECORD_HEADER_SIZE;
            let max_capacity = usize::from(header.total).saturating_mul(physical_record_data_bytes);
            if logical_len > max_capacity {
                return Err(VlaError::invalid_archive(
                    &self.path,
                    format!(
                        "logical record truncated: {logical_len} bytes exceeds capacity {max_capacity} bytes across {} physical records",
                        header.total
                    ),
                ));
            }

            let mut bytes = vec![0_u8; logical_len];
            let first_copy = logical_len.min(physical_record_data_bytes);
            bytes[..first_copy].copy_from_slice(&first_block[4..4 + first_copy]);
            let mut written = first_copy;

            for expected in 2..=header.total {
                let block = self
                    .read_fixed_block(physical_record_size)?
                    .ok_or_else(|| {
                        VlaError::invalid_archive(
                            &self.path,
                            format!(
                                "unexpected EOF while reading logical record at block {}",
                                self.block_index
                            ),
                        )
                    })?;
                let next_header = DiskPhysicalRecordHeader::parse(&block);
                if next_header.current != expected || next_header.total != header.total {
                    return Err(VlaError::invalid_archive(
                        &self.path,
                        format!(
                            "physical-record sequence mismatch: expected ({expected},{}) got ({},{})",
                            header.total, next_header.current, next_header.total
                        ),
                    ));
                }
                let copy = (logical_len - written).min(physical_record_data_bytes);
                bytes[written..written + copy].copy_from_slice(&block[4..4 + copy]);
                written += copy;
            }

            if written != logical_len {
                return Err(VlaError::invalid_archive(
                    &self.path,
                    format!("logical record truncated: copied {written} of {logical_len} bytes"),
                ));
            }

            return Ok(Some(LogicalRecord {
                path: self.path.clone(),
                bytes,
                physical_records: header.total,
            }));
        }
    }

    fn next_record_disk_variable(&mut self) -> Result<Option<LogicalRecord>, VlaError> {
        loop {
            let first_sector = match self.read_fixed_block(PHYSICAL_RECORD_SIZE)? {
                Some(block) => block,
                None => return Ok(None),
            };
            let Some((header, logical_len)) = self.parse_initial_block(&first_sector)? else {
                continue;
            };

            let expected_records = logical_len.div_ceil(DISK_PHYSICAL_RECORD_DATA_BYTES);
            if usize::from(header.total) != expected_records {
                return Err(VlaError::invalid_archive(
                    &self.path,
                    format!(
                        "physical-record count mismatch: header claims {} records for {logical_len} bytes (expected {expected_records})",
                        header.total
                    ),
                ));
            }

            let first_record_size = if header.total == 1 {
                disk_physical_record_size_for_payload(logical_len)
            } else {
                DISK_PHYSICAL_RECORD_SIZE
            };
            let first_block = self.finish_disk_block(first_sector, first_record_size)?;

            let mut bytes = vec![0_u8; logical_len];
            let first_copy = logical_len.min(first_block.len() - PHYSICAL_RECORD_HEADER_SIZE);
            bytes[..first_copy].copy_from_slice(&first_block[4..4 + first_copy]);
            let mut written = first_copy;

            for expected in 2..=header.total {
                let remaining = logical_len - written;
                let record_size = if expected == header.total {
                    disk_physical_record_size_for_payload(remaining)
                } else {
                    DISK_PHYSICAL_RECORD_SIZE
                };
                let first_sector =
                    self.read_fixed_block(PHYSICAL_RECORD_SIZE)?
                        .ok_or_else(|| {
                            VlaError::invalid_archive(
                                &self.path,
                                format!(
                                    "unexpected EOF while reading logical record at block {}",
                                    self.block_index
                                ),
                            )
                        })?;
                let next_header = DiskPhysicalRecordHeader::parse(&first_sector);
                if next_header.current != expected || next_header.total != header.total {
                    return Err(VlaError::invalid_archive(
                        &self.path,
                        format!(
                            "physical-record sequence mismatch: expected ({expected},{}) got ({},{})",
                            header.total, next_header.current, next_header.total
                        ),
                    ));
                }
                let block = self.finish_disk_block(first_sector, record_size)?;
                let copy = remaining.min(block.len() - PHYSICAL_RECORD_HEADER_SIZE);
                bytes[written..written + copy].copy_from_slice(&block[4..4 + copy]);
                written += copy;
            }

            if written != logical_len {
                return Err(VlaError::invalid_archive(
                    &self.path,
                    format!("logical record truncated: copied {written} of {logical_len} bytes"),
                ));
            }

            return Ok(Some(LogicalRecord {
                path: self.path.clone(),
                bytes,
                physical_records: header.total,
            }));
        }
    }

    fn read_fixed_block(&mut self, block_size: usize) -> Result<Option<Vec<u8>>, VlaError> {
        let mut block = vec![0_u8; block_size];
        let mut filled = 0;
        while filled < block_size {
            let n = match self.reader.read(&mut block[filled..]) {
                Ok(n) => n,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(source) => {
                    return Err(VlaError::io(
                        format!("read VLA physical record {}", self.path.display()),
                        source,
                    ));
                }
            };
            if n == 0 {
                if filled == 0 {
                    return Ok(None);
                }
                return Err(VlaError::invalid_archive(
                    &self.path,
                    format!("partial physical record: read {filled} bytes"),
                ));
            }
            filled += n;
        }
        self.block_index += 1;
        Ok(Some(block))
    }

    fn finish_disk_block(
        &mut self,
        mut first_sector: Vec<u8>,
        total_size: usize,
    ) -> Result<Vec<u8>, VlaError> {
        if !(PHYSICAL_RECORD_SIZE..=DISK_PHYSICAL_RECORD_SIZE).contains(&total_size)
            || !total_size.is_multiple_of(PHYSICAL_RECORD_SIZE)
        {
            return Err(VlaError::invalid_archive(
                &self.path,
                format!("invalid disk physical-record size: {total_size} bytes"),
            ));
        }
        if total_size == PHYSICAL_RECORD_SIZE {
            return Ok(first_sector);
        }
        let remainder = self
            .read_fixed_block(total_size - PHYSICAL_RECORD_SIZE)?
            .ok_or_else(|| {
                VlaError::invalid_archive(
                    &self.path,
                    format!(
                        "unexpected EOF while finishing disk physical record at block {}",
                        self.block_index
                    ),
                )
            })?;
        first_sector.extend_from_slice(&remainder);
        Ok(first_sector)
    }
}

fn disk_physical_record_size_for_payload(payload_bytes: usize) -> usize {
    payload_bytes
        .saturating_add(PHYSICAL_RECORD_HEADER_SIZE)
        .div_ceil(PHYSICAL_RECORD_SIZE)
        * PHYSICAL_RECORD_SIZE
}

#[cfg(test)]
mod tests {
    use std::io::{self, Cursor, Read};

    use super::*;

    fn physical_block(current: u16, total: u16, payload: &[u8]) -> [u8; PHYSICAL_RECORD_SIZE] {
        let mut block = [0_u8; PHYSICAL_RECORD_SIZE];
        block[0..2].copy_from_slice(&current.to_be_bytes());
        block[2..4].copy_from_slice(&total.to_be_bytes());
        block[4..4 + payload.len()].copy_from_slice(payload);
        block
    }

    fn logical_record_bytes(length_bytes: usize, revision: u16, obs_day: u32) -> Vec<u8> {
        let mut bytes = vec![0_u8; length_bytes];
        bytes[0..4].copy_from_slice(&((length_bytes / 2) as i32).to_be_bytes());
        bytes[2 * 3..2 * 3 + 2].copy_from_slice(&revision.to_be_bytes());
        bytes[2 * 4..2 * 4 + 4].copy_from_slice(&obs_day.to_be_bytes());
        bytes[2 * 17..2 * 17 + 2].copy_from_slice(&27_u16.to_be_bytes());
        bytes
    }

    #[test]
    fn reads_single_physical_record() {
        let logical = logical_record_bytes(64, 26, 49_999);
        let block = physical_block(1, 1, &logical);
        let mut reader = VlaDiskReader::new("synthetic.xp1", Cursor::new(block.to_vec()));
        let record = reader.next_record().unwrap().unwrap();
        assert_eq!(record.bytes(), logical.as_slice());
        let rca = record.rca();
        assert_eq!(rca.length_bytes().unwrap(), 64);
        assert_eq!(rca.revision().unwrap(), 26);
        assert_eq!(rca.obs_day().unwrap(), 49_999);
    }

    #[test]
    fn reads_multi_physical_record_logical_record() {
        let logical = logical_record_bytes(PHYSICAL_RECORD_DATA_BYTES + 200, 27, 50_123);
        let block1 = physical_block(1, 2, &logical[..PHYSICAL_RECORD_DATA_BYTES]);
        let block2 = physical_block(2, 2, &logical[PHYSICAL_RECORD_DATA_BYTES..]);

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&block1);
        bytes.extend_from_slice(&block2);

        let mut reader = VlaDiskReader::new("synthetic.xp2", Cursor::new(bytes));
        let record = reader.next_record().unwrap().unwrap();
        assert_eq!(record.bytes(), logical.as_slice());
        assert_eq!(record.physical_records(), 2);
        assert_eq!(record.rca().length_bytes().unwrap() as usize, logical.len());
    }

    #[test]
    fn skips_blocks_until_start_of_logical_record() {
        let logical = logical_record_bytes(80, 24, 48_000);
        let junk = physical_block(0, 0, &[1, 2, 3, 4]);
        let block = physical_block(1, 1, &logical);

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&junk);
        bytes.extend_from_slice(&block);

        let mut reader = VlaDiskReader::new("synthetic.xp3", Cursor::new(bytes));
        let record = reader.next_record().unwrap().unwrap();
        assert_eq!(record.bytes(), logical.as_slice());
    }

    #[test]
    fn fixed_reader_reports_partial_physical_record_and_sequence_errors() {
        let partial = vec![0_u8; PHYSICAL_RECORD_SIZE - 1];
        let error = VlaDiskReader::new("partial.xp1", Cursor::new(partial))
            .next_record()
            .unwrap_err();
        assert!(error.to_string().contains("partial physical record"));

        let logical = logical_record_bytes(PHYSICAL_RECORD_DATA_BYTES + 10, 12, 34);
        let block1 = physical_block(1, 2, &logical[..PHYSICAL_RECORD_DATA_BYTES]);
        let block2 = physical_block(3, 2, &logical[PHYSICAL_RECORD_DATA_BYTES..]);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&block1);
        bytes.extend_from_slice(&block2);
        let error = VlaDiskReader::new("mismatch.xp1", Cursor::new(bytes))
            .next_record()
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("physical-record sequence mismatch")
        );
    }

    #[test]
    fn fixed_reader_reports_truncated_short_and_oversized_records() {
        let logical = logical_record_bytes(PHYSICAL_RECORD_DATA_BYTES + 10, 12, 34);
        let block1 = physical_block(1, 2, &logical[..PHYSICAL_RECORD_DATA_BYTES]);
        let error = VlaDiskReader::new("eof.xp1", Cursor::new(block1.to_vec()))
            .next_record()
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected EOF while reading logical record")
        );

        let mut oversized = physical_block(1, 1, &[0_u8; 16]);
        oversized[4..8].copy_from_slice(&((MAX_LOGICAL_RECORD_SIZE as i32 / 2) + 1).to_be_bytes());
        let error = VlaDiskReader::new("oversized.xp1", Cursor::new(oversized.to_vec()))
            .next_record()
            .unwrap_err();
        assert!(error.to_string().contains("logical record exceeds limit"));

        let mut too_short = physical_block(1, 1, &[0_u8; 8]);
        too_short[4..8].copy_from_slice(&1_i32.to_be_bytes());
        let error = VlaDiskReader::new("short.xp1", Cursor::new(too_short.to_vec()))
            .next_record()
            .unwrap_err();
        assert!(error.to_string().contains("logical record too short"));

        let mut over_capacity = physical_block(1, 1, &[0_u8; 8]);
        over_capacity[4..8]
            .copy_from_slice(&(((PHYSICAL_RECORD_DATA_BYTES + 4) / 2) as i32).to_be_bytes());
        let error = VlaDiskReader::new("overcap.xp1", Cursor::new(over_capacity.to_vec()))
            .next_record()
            .unwrap_err();
        assert!(error.to_string().contains("logical record truncated"));
    }

    #[test]
    fn fixed_reader_skips_nonpositive_logical_lengths_and_exposes_paths() {
        let mut zero_len = physical_block(1, 1, &[0_u8; 8]);
        zero_len[4..8].copy_from_slice(&0_i32.to_be_bytes());
        let logical = logical_record_bytes(64, 26, 49_999);
        let good = physical_block(1, 1, &logical);

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&zero_len);
        bytes.extend_from_slice(&good);
        let mut reader = VlaDiskReader::new("synthetic.xp4", Cursor::new(bytes));
        let record = reader.next_record().unwrap().unwrap();
        assert_eq!(record.path(), Path::new("synthetic.xp4"));
        assert_eq!(record.physical_records(), 1);
    }

    #[test]
    fn disk_variable_reader_reassembles_single_record_spanning_multiple_sectors() {
        for length in [
            PHYSICAL_RECORD_DATA_BYTES,
            PHYSICAL_RECORD_DATA_BYTES + 2,
            PHYSICAL_RECORD_SIZE,
            PHYSICAL_RECORD_DATA_BYTES + 300,
        ] {
            let logical = logical_record_bytes(length, 30, 50_555);
            let total_size = disk_physical_record_size_for_payload(length);
            let mut bytes = vec![0_u8; total_size];
            bytes[0..2].copy_from_slice(&1_u16.to_be_bytes());
            bytes[2..4].copy_from_slice(&1_u16.to_be_bytes());
            bytes[4..4 + logical.len()].copy_from_slice(&logical);

            let mut reader = VlaDiskReader::with_physical_record_size(
                "variable.xp1",
                Cursor::new(bytes),
                PhysicalRecordMode::DiskVariable,
            );
            let record = reader.next_record().unwrap().unwrap();
            assert_eq!(record.bytes(), logical.as_slice(), "length={length}");
            assert_eq!(record.path(), Path::new("variable.xp1"));
            assert!(reader.next_record().unwrap().is_none());
        }
    }

    #[test]
    fn disk_variable_reader_reports_invalid_sizes_record_count_and_missing_remainder() {
        let mut reader = VlaDiskReader::with_physical_record_size(
            "invalid-size.xp1",
            Cursor::new(Vec::<u8>::new()),
            PhysicalRecordMode::DiskVariable,
        );
        for bad_size in [
            0,
            PHYSICAL_RECORD_SIZE + 1,
            DISK_PHYSICAL_RECORD_SIZE + PHYSICAL_RECORD_SIZE,
        ] {
            let error = reader
                .finish_disk_block(vec![0_u8; PHYSICAL_RECORD_SIZE], bad_size)
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid disk physical-record size"),
                "bad_size={bad_size}: {error}"
            );
        }

        // Single physical record claiming more payload than 13 sectors can hold.
        let mut too_big_for_one = physical_block(1, 1, &[0_u8; 8]);
        too_big_for_one[4..8]
            .copy_from_slice(&(((DISK_PHYSICAL_RECORD_DATA_BYTES + 2) / 2) as i32).to_be_bytes());
        let error = VlaDiskReader::with_physical_record_size(
            "bad-total.xp1",
            Cursor::new(too_big_for_one.to_vec()),
            PhysicalRecordMode::DiskVariable,
        )
        .next_record()
        .unwrap_err();
        assert!(error.to_string().contains("physical-record count mismatch"));

        // Two physical records claimed for a 64-byte logical record (would leave remaining=0).
        let mut too_many = physical_block(1, 2, &logical_record_bytes(64, 26, 49_999));
        too_many[2..4].copy_from_slice(&2_u16.to_be_bytes());
        let error = VlaDiskReader::with_physical_record_size(
            "too-many.xp1",
            Cursor::new(too_many.to_vec()),
            PhysicalRecordMode::DiskVariable,
        )
        .next_record()
        .unwrap_err();
        assert!(error.to_string().contains("physical-record count mismatch"));

        let logical = logical_record_bytes(PHYSICAL_RECORD_DATA_BYTES + 10, 22, 44);
        let sector1 = physical_block(1, 1, &logical[..PHYSICAL_RECORD_DATA_BYTES]);
        let mut reader = VlaDiskReader::with_physical_record_size(
            "missing-remainder.xp1",
            Cursor::new(sector1.to_vec()),
            PhysicalRecordMode::DiskVariable,
        );
        let error = reader.next_record().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unexpected EOF while finishing disk physical record")
        );
    }

    #[test]
    fn disk_variable_reader_reports_sequence_mismatch_before_reading_remainder() {
        let logical = logical_record_bytes(DISK_PHYSICAL_RECORD_SIZE + 4_000, 21, 88);
        let mut first_record = vec![0_u8; DISK_PHYSICAL_RECORD_SIZE];
        let first_sector = physical_block(1, 2, &logical[..PHYSICAL_RECORD_DATA_BYTES]);
        let first_record_remainder = DISK_PHYSICAL_RECORD_SIZE - PHYSICAL_RECORD_SIZE;
        first_record[..PHYSICAL_RECORD_SIZE].copy_from_slice(&first_sector);
        first_record[PHYSICAL_RECORD_SIZE..].copy_from_slice(
            &logical
                [PHYSICAL_RECORD_DATA_BYTES..PHYSICAL_RECORD_DATA_BYTES + first_record_remainder],
        );

        // Only supply the first sector of the second record so sequence mismatch
        // must be detected before trying to finish the remaining sectors.
        let bad_second = physical_block(3, 2, &[0_u8; PHYSICAL_RECORD_DATA_BYTES]);

        let mut bytes = Vec::new();
        bytes.extend_from_slice(&first_record);
        bytes.extend_from_slice(&bad_second);

        let mut reader = VlaDiskReader::with_physical_record_size(
            "variable-mismatch.xp1",
            Cursor::new(bytes),
            PhysicalRecordMode::DiskVariable,
        );
        let error = reader.next_record().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("physical-record sequence mismatch")
        );
    }

    #[test]
    fn disk_physical_record_size_accounts_for_header_and_rounds_to_sector_multiple() {
        assert_eq!(
            disk_physical_record_size_for_payload(1),
            PHYSICAL_RECORD_SIZE
        );
        assert_eq!(
            disk_physical_record_size_for_payload(PHYSICAL_RECORD_DATA_BYTES),
            PHYSICAL_RECORD_SIZE
        );
        assert_eq!(
            disk_physical_record_size_for_payload(PHYSICAL_RECORD_DATA_BYTES + 2),
            PHYSICAL_RECORD_SIZE * 2
        );
        assert_eq!(
            disk_physical_record_size_for_payload(PHYSICAL_RECORD_SIZE),
            PHYSICAL_RECORD_SIZE * 2
        );
        assert_eq!(
            disk_physical_record_size_for_payload(PHYSICAL_RECORD_SIZE + 1),
            PHYSICAL_RECORD_SIZE * 2
        );
        assert_eq!(
            disk_physical_record_size_for_payload(DISK_PHYSICAL_RECORD_DATA_BYTES),
            DISK_PHYSICAL_RECORD_SIZE
        );
    }

    #[test]
    fn open_rejects_directories_and_follows_regular_file_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let error = VlaDiskReader::open(dir.path())
            .err()
            .expect("directory must fail");
        assert!(error.to_string().contains("not a regular file"));

        let archive = dir.path().join("real.xp1");
        let logical = logical_record_bytes(64, 26, 49_999);
        std::fs::write(&archive, physical_block(1, 1, &logical)).unwrap();

        #[cfg(unix)]
        {
            let link_file = dir.path().join("link.xp1");
            std::os::unix::fs::symlink(&archive, &link_file).unwrap();
            let mut reader = VlaDiskReader::open(&link_file).unwrap();
            assert_eq!(reader.next_record().unwrap().unwrap().bytes(), logical);

            let link_dir = dir.path().join("link-dir");
            std::os::unix::fs::symlink(dir.path(), &link_dir).unwrap();
            let err = VlaDiskReader::open(&link_dir)
                .err()
                .expect("dir symlink must fail");
            assert!(err.to_string().contains("not a regular file"));
        }
    }

    #[test]
    fn read_fixed_block_retries_interrupted_reads() {
        struct InterruptedOnce<R> {
            inner: R,
            interrupted: bool,
        }

        impl<R: Read> Read for InterruptedOnce<R> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if !self.interrupted {
                    self.interrupted = true;
                    return Err(io::Error::new(ErrorKind::Interrupted, "signal"));
                }
                self.inner.read(buf)
            }
        }

        let logical = logical_record_bytes(64, 26, 49_999);
        let block = physical_block(1, 1, &logical);
        let reader = InterruptedOnce {
            inner: Cursor::new(block.to_vec()),
            interrupted: false,
        };
        let mut disk_reader = VlaDiskReader::new("eintr.xp1", reader);
        assert_eq!(disk_reader.next_record().unwrap().unwrap().bytes(), logical);
    }
}
