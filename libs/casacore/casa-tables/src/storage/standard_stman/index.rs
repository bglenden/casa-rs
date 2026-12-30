// SPDX-License-Identifier: LGPL-3.0-or-later
//! The index and header of a StandardStMan file, written after its data and
//! string buckets.
//!
//! The index is casacore's `SSMIndex` AipsIO object: for each data bucket
//! its last row and its number. `SSMBase` keeps it in index buckets after
//! the data and string buckets, each of which starts with an 8-byte chain
//! header (the next index bucket twice, big-endian, -1 for the last: a
//! check number and the link) before its share of the object's bytes. The
//! writer generates the object as it streams it into those buckets, holding
//! one bucket whatever the number of data buckets.
//!
//! An index that fits half an index bucket's data area is stated to start
//! at the chain header's end ([`index_bucket_offset`]), as
//! `SSMBase::writeIndex` states it: casacore then rewrites it into the
//! other half of that bucket, not into a new one.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

use casa_aipsio::{AipsIo, ByteOrder};

use super::{
    DataFile, DataRead, SSM_HEADER_SIZE, SsmHeader, StorageError, bucket_offset,
    last_string_bucket, serialize_ssm_header,
};
use crate::storage::index_blocks::IndexBlock;

/// Bytes of an index bucket's chain header.
const CHAIN_BYTES: usize = 8;

/// Validate the byte range and stride of both inline and chained indices.
pub(super) fn index_bucket_layout(
    header: &SsmHeader,
    file_len: u64,
) -> Result<(u64, u64, u32), StorageError> {
    let bucket_size = u64::from(header.bucket_size);
    let length = u64::from(header.index_length);
    let inline = header.nr_idx_buckets <= 1 && header.idx_bucket_offset > 0;
    let offset = if inline {
        u64::from(header.idx_bucket_offset)
    } else {
        CHAIN_BYTES as u64
    };
    let count = if inline { 1 } else { header.nr_idx_buckets };
    let stride = bucket_size.saturating_sub(offset);
    if stride == 0
        || length > stride.saturating_mul(u64::from(count))
        || length.div_ceil(stride) > file_len.saturating_sub(SSM_HEADER_SIZE) / bucket_size
    {
        return Err(StorageError::FormatMismatch(
            "invalid SSM index bucket layout".into(),
        ));
    }
    Ok((offset, stride, count))
}

/// Find the data bucket for a single row using the encoded index in place.
pub(super) fn single_row_bucket(
    file: DataFile,
    header: &SsmHeader,
    index: usize,
    row: u64,
) -> Result<(DataFile, u32, u64), StorageError> {
    if index >= header.nr_indices as usize || header.first_idx_bucket < 0 {
        return Err(StorageError::FormatMismatch(
            "SSM index number out of range".into(),
        ));
    }
    let mut io =
        AipsIo::new_read_only_with_order(IndexBucketReader::new(file, header)?, header.io_order);
    for _ in 0..index {
        io.getstart("SSMIndex")?;
        skip_index_object(&mut io)?;
    }
    let version = io.getstart("SSMIndex")?;
    let n_used = io.get_u32()? as usize; // Active entries.
    io.get_u32()?; // Rows per bucket.
    io.get_i32()?; // Number of columns.
    io.getstart("SimpleOrderedMap")?;
    skip_index_object(&mut io)?;
    let last_rows = IndexBlock::read(&mut io, if version == 1 { 4 } else { 8 })?;
    let bucket_numbers = IndexBlock::read(&mut io, 4)?;
    io.getend()?;
    if n_used > last_rows.len || n_used > bucket_numbers.len {
        return Err(StorageError::FormatMismatch(format!(
            "SSM index n_used ({n_used}) exceeds block lengths (last_row={}, bucket_number={})",
            last_rows.len, bucket_numbers.len
        )));
    }
    let mut stream = io.into_inner_typed::<IndexBucketReader>()?;
    let (mut low, mut high) = (0usize, n_used);
    while low < high {
        let middle = low + (high - low) / 2;
        if last_rows.entry(&mut stream, middle)? < row {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    let slot = low;
    if slot >= n_used {
        return Err(StorageError::FormatMismatch(format!(
            "SSM index has no bucket for row {row}"
        )));
    }
    let number = bucket_numbers.entry(&mut stream, slot)? as u32;
    let start = if slot == 0 {
        0
    } else {
        last_rows
            .entry(&mut stream, slot - 1)?
            .checked_add(1)
            .ok_or_else(|| StorageError::FormatMismatch("SSM index row number overflow".into()))?
    };
    Ok((stream.file, number, start))
}

fn skip_index_object(io: &mut AipsIo) -> Result<(), StorageError> {
    let remaining = io.remaining_object_bytes()?.ok_or_else(|| {
        StorageError::FormatMismatch("SSM index object has no declared length".into())
    })?;
    io.skip_bytes(remaining)?;
    io.getend()?;
    Ok(())
}

/// Address an SSM index as one stream without assembling chained buckets.
struct IndexBucketReader {
    file: DataFile,
    bucket_size: u64,
    count: u32,
    first: u32,
    offset: u64,
    stride: u64,
    len: u64,
    pos: u64,
    current: (u32, u32),
}

impl IndexBucketReader {
    fn new(file: DataFile, header: &SsmHeader) -> Result<Self, StorageError> {
        let bucket_size = u64::from(header.bucket_size);
        let length = u64::from(header.index_length);
        let first = header.first_idx_bucket as u32;
        let (offset, stride, count) = index_bucket_layout(header, file.data_len()?)?;
        Ok(Self {
            file,
            bucket_size,
            count,
            first,
            offset,
            stride,
            len: length,
            pos: 0,
            current: (0, first),
        })
    }

    fn file_offset(&self, bucket: u32) -> io::Result<u64> {
        let physical = SSM_HEADER_SIZE + u64::from(bucket) * self.bucket_size;
        if physical + self.bucket_size > self.file.data_len()? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSM index bucket outside data file",
            ));
        }
        Ok(physical)
    }

    fn locate(&mut self, slot: u32) -> io::Result<u64> {
        if slot >= self.count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSM index bucket chain is incomplete",
            ));
        }
        if slot < self.current.0 {
            self.current = (0, self.first);
        }
        while self.current.0 < slot {
            let physical = self.file_offset(self.current.1)?;
            let mut next = [0; 4];
            self.file.seek(SeekFrom::Start(physical + 4))?;
            self.file.read_exact(&mut next)?;
            self.current = (self.current.0 + 1, u32::from_be_bytes(next));
        }
        self.file_offset(self.current.1)
    }
}

impl Read for IndexBucketReader {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len || bytes.is_empty() {
            return Ok(0);
        }
        let within_bucket = self.pos % self.stride;
        let size = (self.len - self.pos)
            .min(self.stride - within_bucket)
            .min(bytes.len() as u64) as usize;
        let physical = self.locate((self.pos / self.stride) as u32)?;
        self.file
            .seek(SeekFrom::Start(physical + self.offset + within_bucket))?;
        let read = self.file.read(&mut bytes[..size])?;
        self.pos += read as u64;
        Ok(read)
    }
}

impl Seek for IndexBucketReader {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let pos = match from {
            SeekFrom::Start(pos) => Some(pos),
            SeekFrom::Current(delta) => self.pos.checked_add_signed(delta),
            SeekFrom::End(delta) => self.len.checked_add_signed(delta),
        };
        self.pos = pos
            .filter(|&pos| pos <= self.len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek outside SSM index"))?;
        Ok(self.pos)
    }
}

impl Write for IndexBucketReader {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SSM index reader is read-only",
        ))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The header's index bucket offset for an index of `index_length` bytes in
/// buckets of `bucket_bytes` (`SSMBase::itsIdxBucketOffset`): the chain
/// header's end when the index fits half a bucket's data area, so that
/// casacore alternates between the halves when it rewrites it, and 0, the
/// index spanning whole buckets, otherwise.
pub(super) fn index_bucket_offset(index_length: usize, bucket_bytes: usize) -> u32 {
    if bucket_bytes > CHAIN_BYTES && index_length <= (bucket_bytes - CHAIN_BYTES) / 2 {
        CHAIN_BYTES as u32
    } else {
        0
    }
}

/// Write the chain header of an index bucket followed by index bucket
/// `next` (-1 for none): `next` twice, as casacore writes it.
pub(super) fn write_chain_header(bucket: &mut [u8], next: i32) {
    bucket[0..4].copy_from_slice(&next.to_be_bytes());
    bucket[4..8].copy_from_slice(&next.to_be_bytes());
}

/// What the index and header of a StandardStMan file describe.
pub(super) struct IndexLayout {
    pub(super) nrrow: usize,
    pub(super) ncol: usize,
    pub(super) rows_per_bucket: u32,
    pub(super) bucket_size: u32,
    pub(super) nr_data_buckets: usize,
    pub(super) nr_string_buckets: usize,
    pub(super) cache_size: u32,
}

/// Write the index buckets after the data and string buckets, then the
/// header, and size the file to its buckets.
pub(super) fn write_index_and_header(
    file: &mut File,
    layout: IndexLayout,
    big_endian: bool,
) -> Result<(), StorageError> {
    let IndexLayout {
        nrrow,
        ncol,
        rows_per_bucket,
        bucket_size,
        nr_data_buckets,
        nr_string_buckets,
        cache_size,
    } = layout;
    write_group_indexes(
        file,
        nrrow,
        bucket_size,
        nr_string_buckets,
        cache_size,
        &[StreamIndex {
            columns: ncol,
            rows_per_bucket,
            buckets: 0..nr_data_buckets,
        }],
        big_endian,
    )
}

pub(super) struct StreamIndex {
    pub(super) columns: usize,
    pub(super) rows_per_bucket: u32,
    pub(super) buckets: std::ops::Range<usize>,
}

pub(super) fn write_group_indexes(
    file: &mut File,
    nrrow: usize,
    bucket_size: u32,
    nr_string_buckets: usize,
    cache_size: u32,
    streams: &[StreamIndex],
    big_endian: bool,
) -> Result<(), StorageError> {
    let bucket_bytes = bucket_size as usize;
    if bucket_bytes <= CHAIN_BYTES {
        return Err(StorageError::FormatMismatch(format!(
            "StandardStMan bucket size {bucket_size} must exceed {CHAIN_BYTES} bytes"
        )));
    }
    let overflow = || StorageError::FormatMismatch("StandardStMan index limit overflow".into());
    let nr_data_buckets = streams.last().map_or(0, |stream| stream.buckets.end);
    let first_idx_bucket = nr_data_buckets
        .checked_add(nr_string_buckets)
        .ok_or_else(overflow)?;
    let mut sink = IndexBucketSink::new(file.try_clone()?, first_idx_bucket, bucket_bytes);
    for stream in streams {
        let rows = stream.rows_per_bucket as usize;
        let n_used = u32::try_from(stream.buckets.len()).map_err(|_| overflow())?;
        let nr_columns = i32::try_from(stream.columns).map_err(|_| overflow())?;
        let bucket_start = u32::try_from(stream.buckets.start).map_err(|_| overflow())?;
        let bucket_end = u32::try_from(stream.buckets.end).map_err(|_| overflow())?;
        sink = sink.write_index(
            n_used,
            stream.rows_per_bucket,
            nr_columns,
            &[],
            (0..stream.buckets.len())
                .map(|bucket| (((bucket + 1) * rows - 1).min(nrrow - 1)) as u64),
            bucket_start..bucket_end,
            big_endian,
        )?;
    }
    let (_, nr_idx_buckets, index_length) = sink.finish()?;
    let nr_buckets = first_idx_bucket
        .checked_add(nr_idx_buckets)
        .ok_or_else(overflow)?;
    let header = serialize_ssm_header(
        bucket_size,
        u32::try_from(nr_buckets).map_err(|_| overflow())?,
        0,
        -1,
        u32::try_from(nr_idx_buckets).map_err(|_| overflow())?,
        i32::try_from(first_idx_bucket).map_err(|_| overflow())?,
        index_bucket_offset(index_length, bucket_bytes),
        last_string_bucket(nr_data_buckets, nr_string_buckets)?,
        u32::try_from(index_length).map_err(|_| overflow())?,
        u32::try_from(streams.len()).map_err(|_| overflow())?,
        cache_size,
        big_endian,
    )?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header)?;
    // Bucket bytes nothing wrote are zero.
    file.set_len(bucket_offset(nr_buckets, bucket_bytes))?;
    Ok(())
}

/// The `SSMIndex` object's byte stream, laid onto the data areas of
/// consecutive index buckets of a file.
///
/// It is written front to back, except that AipsIO goes back to fill in
/// each object's length once the object ends. The bucket being filled is
/// held until the stream moves into the next; a length that falls in an
/// earlier bucket is written straight to the file.
pub(super) struct IndexBucketSink<W> {
    writer: W,
    first_bucket: usize,
    first_offset: u64,
    bucket_bytes: usize,
    /// Position in the stream.
    position: u64,
    /// Length of the stream so far.
    end: u64,
    /// The index bucket being filled (counted from the first) and its bytes.
    open: Option<(usize, Vec<u8>)>,
}

impl<W: Write + Seek + 'static> IndexBucketSink<W> {
    pub(super) fn new(writer: W, first_bucket: usize, bucket_bytes: usize) -> Self {
        Self::at_offset(
            writer,
            first_bucket,
            bucket_bytes,
            bucket_offset(first_bucket, bucket_bytes),
        )
    }

    pub(super) fn at_offset(
        writer: W,
        first_bucket: usize,
        bucket_bytes: usize,
        first_offset: u64,
    ) -> Self {
        Self {
            writer,
            first_bucket,
            first_offset,
            bucket_bytes,
            position: 0,
            end: 0,
            open: None,
        }
    }

    /// Stream the `SSMIndex` of `n_used` data buckets of `rows_per_bucket`
    /// rows, their last rows and their bucket numbers, in the file's byte
    /// order.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn write_index(
        self,
        n_used: u32,
        rows_per_bucket: u32,
        nr_columns: i32,
        free_space: &[(i32, i32)],
        last_row: impl ExactSizeIterator<Item = u64>,
        bucket_number: impl ExactSizeIterator<Item = u32>,
        big_endian: bool,
    ) -> Result<Self, StorageError> {
        let order = if big_endian {
            ByteOrder::BigEndian
        } else {
            ByteOrder::LittleEndian
        };
        let free_len = u32::try_from(free_space.len()).map_err(|_| {
            StorageError::FormatMismatch("SSM free-space entry count exceeds u32".into())
        })?;
        let last_row_len = u32::try_from(last_row.len()).map_err(|_| {
            StorageError::FormatMismatch("SSM last_row block length exceeds u32".into())
        })?;
        let bucket_number_len = u32::try_from(bucket_number.len()).map_err(|_| {
            StorageError::FormatMismatch("SSM bucket_number block length exceeds u32".into())
        })?;
        let mut io = AipsIo::new_write_only_with_order(self, order);
        // A top-level object, so it starts with AipsIO's magic number.
        io.putstart("SSMIndex", 2)?;
        io.put_u32(n_used)?;
        io.put_u32(rows_per_bucket)?;
        io.put_i32(nr_columns)?;
        // The free-space map: SimpleOrderedMap<Int, Int>.
        io.putstart("SimpleOrderedMap", 1)?;
        io.put_i32(0)?;
        io.put_u32(free_len)?;
        io.put_u32(0)?;
        for &(offset, length) in free_space {
            io.put_i32(offset)?;
            io.put_i32(length)?;
        }
        io.putend()?;
        // lastRow: a Block<Int64>.
        io.putstart("Block", 1)?;
        io.put_u32(last_row_len)?;
        for row in last_row {
            io.put_u64(row)?;
        }
        io.putend()?;
        // bucketNumber: a Block<uInt>.
        io.putstart("Block", 1)?;
        io.put_u32(bucket_number_len)?;
        for bucket in bucket_number {
            io.put_u32(bucket)?;
        }
        io.putend()?;
        io.putend()?;
        Ok(io.into_inner_typed()?)
    }

    /// Write the final index bucket and return the writer, bucket count,
    /// and serialized index length.
    pub(super) fn finish(mut self) -> io::Result<(W, usize, usize)> {
        let buckets = match &mut self.open {
            Some((bucket, bytes)) => {
                write_chain_header(bytes, -1);
                *bucket + 1
            }
            None => 0,
        };
        self.write_open()?;
        Ok((self.writer, buckets, self.end as usize))
    }

    /// File offset of index bucket `bucket`, counted from the first.
    fn bucket_start(&self, bucket: usize) -> u64 {
        self.first_offset + bucket as u64 * self.bucket_bytes as u64
    }

    fn write_open(&mut self) -> io::Result<()> {
        if let Some((bucket, bytes)) = &self.open {
            let offset = self.bucket_start(*bucket);
            self.writer.seek(SeekFrom::Start(offset))?;
            self.writer.write_all(bytes)?;
        }
        Ok(())
    }

    /// Write the open bucket and start index bucket `bucket`, the next one,
    /// chained to the one after it.
    fn open_bucket(&mut self, bucket: usize) -> io::Result<()> {
        let next = self.open.as_ref().map_or(0, |(open, _)| open + 1);
        if bucket != next {
            return Err(io::Error::other(format!(
                "SSM index stream skips from index bucket {next} to {bucket}"
            )));
        }
        let next_link = self
            .first_bucket
            .checked_add(bucket)
            .and_then(|n| n.checked_add(1))
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSM index bucket link exceeds i32",
                )
            })?;
        self.write_open()?;
        let mut bytes = self.open.take().map_or_else(Vec::new, |(_, bytes)| bytes);
        bytes.clear();
        bytes.resize(self.bucket_bytes, 0);
        write_chain_header(&mut bytes, next_link);
        self.open = Some((bucket, bytes));
        Ok(())
    }
}

impl<W: Write + Seek + 'static> Write for IndexBucketSink<W> {
    /// Write as much of `buf` as fits in the index bucket it starts in.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let data_bytes = self
            .bucket_bytes
            .checked_sub(CHAIN_BYTES)
            .filter(|&n| n > 0)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SSM index bucket size must exceed chain header",
                )
            })? as u64;
        let bucket = (self.position / data_bytes) as usize;
        let within = (self.position % data_bytes) as usize;
        let count = buf.len().min(data_bytes as usize - within);
        let chunk = &buf[..count];
        let open = self.open.as_ref().map(|(open, _)| *open);
        if open.is_some_and(|open| bucket < open) {
            let offset = self.bucket_start(bucket) + (CHAIN_BYTES + within) as u64;
            self.writer.seek(SeekFrom::Start(offset))?;
            self.writer.write_all(chunk)?;
        } else {
            if open != Some(bucket) {
                self.open_bucket(bucket)?;
            }
            let (_, bytes) = self.open.as_mut().expect("an open index bucket");
            bytes[CHAIN_BYTES + within..CHAIN_BYTES + within + count].copy_from_slice(chunk);
        }
        self.position += count as u64;
        self.end = self.end.max(self.position);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<W> Seek for IndexBucketSink<W> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "SSM index seek out of range");
        self.position = match position {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(delta) => self
                .position
                .checked_add_signed(delta)
                .ok_or_else(invalid)?,
            SeekFrom::End(delta) => self.end.checked_add_signed(delta).ok_or_else(invalid)?,
        };
        Ok(self.position)
    }
}

impl<W> Read for IndexBucketSink<W> {
    fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the SSM index stream is written, not read",
        ))
    }
}

#[cfg(test)]
mod tests {
    //! The streamed index buckets hold the bytes of the serialized index cut
    //! into the buckets' data areas, however the index falls across them.

    use super::super::serialize_ssm_index;
    use super::*;

    /// The index buckets as the in-memory writers lay them out: the
    /// serialized index in chunks, each after its chain header.
    fn chunked(index: &[u8], first_bucket: usize, bucket_bytes: usize) -> Vec<u8> {
        let chunks = index.chunks(bucket_bytes - CHAIN_BYTES).collect::<Vec<_>>();
        let mut bytes = Vec::new();
        for (number, chunk) in chunks.iter().enumerate() {
            let mut bucket = vec![0u8; bucket_bytes];
            let next = if number + 1 < chunks.len() {
                (first_bucket + number + 1) as i32
            } else {
                -1
            };
            bucket[0..4].copy_from_slice(&next.to_be_bytes());
            bucket[4..8].copy_from_slice(&next.to_be_bytes());
            bucket[CHAIN_BYTES..CHAIN_BYTES + chunk.len()].copy_from_slice(chunk);
            bytes.extend_from_slice(&bucket);
        }
        bytes
    }

    /// An index that fits half an index bucket's data area is stated to
    /// start after the chain header, as `SSMBase::writeIndex` states it; a
    /// longer one spans whole buckets. A 32 KiB bucket holds 32,760 bytes
    /// of index.
    #[test]
    fn an_index_within_half_a_bucket_starts_after_the_chain_header() {
        assert_eq!(index_bucket_offset(0, 32_768), 8);
        assert_eq!(index_bucket_offset(16_380, 32_768), 8);
        assert_eq!(index_bucket_offset(16_381, 32_768), 0);
        assert_eq!(index_bucket_offset(40_000, 32_768), 0);
        // 97-byte buckets: 89 bytes of index, of which half is 44.
        assert_eq!(index_bucket_offset(44, 97), 8);
        assert_eq!(index_bucket_offset(45, 97), 0);
    }

    #[test]
    fn a_single_row_lookup_reads_inline_and_chained_indexes_in_both_byte_orders() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("index");
        for big_endian in [false, true] {
            for bucket_size in [128, 4096] {
                let nr_data_buckets = 120;
                let rows_per_bucket = 7;
                write_index_and_header(
                    &mut File::create(&path).unwrap(),
                    IndexLayout {
                        nrrow: nr_data_buckets * rows_per_bucket as usize,
                        ncol: 1,
                        rows_per_bucket,
                        bucket_size,
                        nr_data_buckets,
                        nr_string_buckets: 0,
                        cache_size: 1,
                    },
                    big_endian,
                )
                .unwrap();
                let header =
                    super::super::parse_ssm_header(&mut DataFile::open(&path).unwrap()).unwrap();
                assert_eq!(header.nr_idx_buckets > 1, bucket_size == 128);
                for row in [0, 6, 7, 42, 483, 839] {
                    let (_, bucket, first) =
                        single_row_bucket(DataFile::open(&path).unwrap(), &header, 0, row).unwrap();
                    assert_eq!(u64::from(bucket), row / 7);
                    assert_eq!(first, row / 7 * 7);
                }
            }
        }
    }

    #[test]
    fn streamed_index_buckets_hold_the_serialized_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (rows_per_bucket, ncol, first_bucket) = (7u32, 3usize, 2usize);
        let mut bucket_counts = Vec::new();
        let mut ends_on_a_boundary = false;
        for big_endian in [false, true] {
            for bucket_bytes in [40usize, 64, 97, 128, 200] {
                for nr_data_buckets in 0..=64usize {
                    let nrrow = (nr_data_buckets * rows_per_bucket as usize).saturating_sub(3);
                    let last_row = (0..nr_data_buckets)
                        .map(|bucket| {
                            (((bucket + 1) * rows_per_bucket as usize - 1).min(nrrow - 1)) as u64
                        })
                        .collect::<Vec<_>>();
                    let bucket_number = (0..nr_data_buckets as u32).collect::<Vec<_>>();
                    let index = serialize_ssm_index(
                        nr_data_buckets as u32,
                        rows_per_bucket,
                        ncol as i32,
                        &[],
                        &last_row,
                        &bucket_number,
                        big_endian,
                    )
                    .unwrap();
                    let expected = chunked(&index, first_bucket, bucket_bytes);

                    let path = dir.path().join("index");
                    let file = File::create(&path).unwrap();
                    let (_, buckets, length) =
                        IndexBucketSink::new(file, first_bucket, bucket_bytes)
                            .write_index(
                                nr_data_buckets as u32,
                                rows_per_bucket,
                                ncol as i32,
                                &[],
                                last_row.iter().copied(),
                                bucket_number.iter().copied(),
                                big_endian,
                            )
                            .unwrap()
                            .finish()
                            .unwrap();
                    let case = format!(
                        "{nr_data_buckets} data buckets, {bucket_bytes}-byte buckets, \
                         big_endian {big_endian}"
                    );
                    assert_eq!(length, index.len(), "{case}");
                    assert_eq!(buckets * bucket_bytes, expected.len(), "{case}");
                    let written = std::fs::read(&path).unwrap();
                    let start = bucket_offset(first_bucket, bucket_bytes) as usize;
                    assert_eq!(written.len(), start + expected.len(), "{case}");
                    assert!(written[..start].iter().all(|&byte| byte == 0), "{case}");
                    assert!(written[start..] == expected[..], "{case}: bytes differ");
                    bucket_counts.push(buckets);
                    ends_on_a_boundary |= length.is_multiple_of(bucket_bytes - CHAIN_BYTES);
                }
            }
        }
        for count in [1, 2] {
            assert!(
                bucket_counts.contains(&count),
                "an index of {count} buckets"
            );
        }
        assert!(
            bucket_counts.iter().any(|&count| count >= 10),
            "a long index"
        );
        assert!(ends_on_a_boundary, "an index that fills its last bucket");
    }
}
