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
        file.seek(SeekFrom::Start(
            self.start + index as u64 * u64::from(self.width),
        ))?;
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

    pub(super) fn partition_point(
        &self,
        file: &mut (impl Read + Seek),
        mut matches: impl FnMut(u64) -> bool,
    ) -> Result<usize, StorageError> {
        let (mut low, mut high) = (0, self.len);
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
}
