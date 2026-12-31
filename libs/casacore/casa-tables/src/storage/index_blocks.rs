// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read individual entries from an on-disk AipsIO index block.

use std::io::{Read, Seek, SeekFrom};

use casa_aipsio::{AipsIo, ByteOrder};

use super::StorageError;

pub(super) struct IndexBlock {
    start: u64,
    pub(super) len: usize,
    width: u32,
    order: ByteOrder,
}

impl IndexBlock {
    pub(super) fn read(io: &mut AipsIo, width: u32) -> Result<Self, StorageError> {
        if !matches!(width, 1 | 2 | 4 | 8) {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported storage index block element width {width}"
            )));
        }
        io.getstart("Block")?;
        let entries = io.get_u32()?;
        let start = io.getpos()?;
        let bytes = entries.checked_mul(width).ok_or_else(|| {
            StorageError::FormatMismatch("storage index block exceeds 32-bit length".into())
        })?;
        io.skip_bytes(bytes)?;
        io.getend()?;
        Ok(Self {
            start,
            len: entries as usize,
            width,
            order: io.byte_order(),
        })
    }

    pub(super) fn entry(
        &self,
        file: &mut (impl Read + Seek),
        index: usize,
    ) -> Result<u64, StorageError> {
        if index >= self.len {
            return Err(StorageError::FormatMismatch(
                "storage index block entry out of range".into(),
            ));
        }
        let offset = (index as u64)
            .checked_mul(u64::from(self.width))
            .and_then(|delta| self.start.checked_add(delta))
            .ok_or_else(|| {
                StorageError::FormatMismatch("storage index block offset overflow".into())
            })?;
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = [0; 8];
        let encoded = if self.order == ByteOrder::BigEndian {
            &mut bytes[8 - self.width as usize..]
        } else {
            &mut bytes[..self.width as usize]
        };
        file.read_exact(encoded)?;
        Ok(if self.order == ByteOrder::BigEndian {
            u64::from_be_bytes(bytes)
        } else {
            u64::from_le_bytes(bytes)
        })
    }

    pub(super) fn partition_point_within(
        &self,
        file: &mut (impl Read + Seek),
        limit: usize,
        mut matches: impl FnMut(u64) -> bool,
    ) -> Result<usize, StorageError> {
        if limit > self.len {
            return Err(StorageError::FormatMismatch(
                "storage index block search limit exceeds length".into(),
            ));
        }
        let (mut low, mut high) = (0, limit);
        while low < high {
            let middle = low + (high - low) / 2;
            if matches(self.entry(file, middle)?) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    pub(super) fn partition_point(
        &self,
        file: &mut (impl Read + Seek),
        matches: impl FnMut(u64) -> bool,
    ) -> Result<usize, StorageError> {
        self.partition_point_within(file, self.len, matches)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    fn encode_block(values: &[u64], width: u32, order: ByteOrder) -> Vec<u8> {
        let mut io = AipsIo::new_write_only_with_order(Cursor::new(Vec::new()), order);
        io.putstart("Block", 1).unwrap();
        io.put_u32(values.len() as u32).unwrap();
        for &value in values {
            match width {
                1 => io.put_u8(value as u8).unwrap(),
                2 => io.put_u16(value as u16).unwrap(),
                4 => io.put_u32(value as u32).unwrap(),
                8 => io.put_u64(value).unwrap(),
                _ => unreachable!(),
            }
        }
        io.putend().unwrap();
        io.into_inner_typed::<Cursor<Vec<u8>>>()
            .unwrap()
            .into_inner()
    }

    #[test]
    fn reads_entries_across_supported_widths_and_byte_orders() {
        for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
            for (width, expected) in [
                (1u32, vec![0u64, 7, 255]),
                (2, vec![0, 513, 65_535]),
                (4, vec![0, 0x0102_0304, u32::MAX as u64]),
                (8, vec![0, 0x0102_0304_0506_0708, u64::MAX]),
            ] {
                let bytes = encode_block(&expected, width, order);
                let mut io = AipsIo::new_read_only_with_order(Cursor::new(bytes), order);
                let block = IndexBlock::read(&mut io, width).unwrap();
                let mut stream = io.into_inner_typed::<Cursor<Vec<u8>>>().unwrap();
                assert_eq!(block.len, expected.len());
                for (index, &want) in expected.iter().enumerate() {
                    assert_eq!(block.entry(&mut stream, index).unwrap(), want);
                }
                assert!(block.entry(&mut stream, expected.len()).is_err());
            }
        }
    }

    #[test]
    fn rejects_unsupported_element_widths() {
        let bytes = encode_block(&[1, 2], 4, ByteOrder::BigEndian);
        for bad_width in [0, 3, 5, 9, 16] {
            let mut io = AipsIo::new_read_only(Cursor::new(bytes.clone()));
            assert!(IndexBlock::read(&mut io, bad_width).is_err());
        }
    }

    #[test]
    fn partition_point_within_respects_active_prefix_with_trailing_zeros() {
        // Casacore Block<uInt64> indices over-allocate capacity filled with zeros.
        let bytes = encode_block(&[0, 5, 10, 0, 0, 0, 0], 8, ByteOrder::BigEndian);
        let mut io = AipsIo::new_read_only(Cursor::new(bytes));
        let block = IndexBlock::read(&mut io, 8).unwrap();
        let mut stream = io.into_inner_typed::<Cursor<Vec<u8>>>().unwrap();

        assert_eq!(
            block
                .partition_point_within(&mut stream, 3, |v| v <= 7)
                .unwrap(),
            2
        );
        assert_eq!(
            block
                .partition_point_within(&mut stream, 3, |v| v <= 10)
                .unwrap(),
            3
        );
        assert_eq!(
            block
                .partition_point_within(&mut stream, 0, |_| true)
                .unwrap(),
            0
        );
        assert!(
            block
                .partition_point_within(&mut stream, block.len + 1, |_| true)
                .is_err()
        );
    }
}
