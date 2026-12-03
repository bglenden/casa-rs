// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read raw ASDM MIME descriptors without an AsdmStMan index. Indexing seeks
//! over attachments. Replay reads only one integration, and decodes directly
//! to the caller's reusable correlation-fast cell.

mod header;
mod mime;
#[cfg(test)]
mod tests;
mod xml;

use std::fs::{File, Metadata};
use std::io::{Read, Seek, SeekFrom};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use casa_core::Complex32;
pub(crate) use casa_tables::asdm_bdf::BdfEncoding;
use casa_tables::asdm_bdf::{decode_cell_into, physical_cross_baseline};
pub(crate) use header::BdfHeader;

#[derive(Debug, thiserror::Error)]
pub(crate) enum BdfError {
    #[error("ASDM BDF I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("malformed ASDM BDF: {0}")]
    Malformed(String),
    #[error("unsupported ASDM BDF layout: {0}")]
    Unsupported(String),
    #[error(
        "ASDM BDF index, integration and decoded cell require {required} bytes, budget is {budget}"
    )]
    Budget { required: usize, budget: usize },
    #[error("ASDM BDF changed after preflight: {0}")]
    Replay(PathBuf),
}

type Result<T> = std::result::Result<T, BdfError>;

fn invalid(reason: impl std::fmt::Display) -> BdfError {
    BdfError::Malformed(reason.to_string())
}
fn unsupported(reason: impl std::fmt::Display) -> BdfError {
    BdfError::Unsupported(reason.to_string())
}
fn add(x: usize, y: usize) -> Result<usize> {
    x.checked_add(y).ok_or_else(|| invalid("size overflows"))
}
fn mul(x: usize, y: usize) -> Result<usize> {
    x.checked_mul(y).ok_or_else(|| invalid("size overflows"))
}

#[derive(Debug, Clone, Copy)]
struct Extent {
    start: u64,
    bytes: usize,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BdfIntegration {
    subset: (u32, u32),
    pub(crate) time_ns: i64,
    pub(crate) interval_ns: i64,
    pub(crate) encoding: BdfEncoding,
    /// Raw retained payload, excluding the reusable output cell.
    pub(crate) payload_bytes: usize,
    auto: Extent,
    cross: Extent,
}

#[derive(Debug, PartialEq)]
struct FileStamp {
    bytes: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl FileStamp {
    fn new(m: Metadata) -> Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            bytes: m.len(),
            modified: m.modified()?,
            #[cfg(unix)]
            identity: (m.dev(), m.ino(), m.ctime(), m.ctime_nsec()),
        })
    }
}

#[derive(Debug)]
pub(crate) struct BdfPlan {
    path: PathBuf,
    stamp: FileStamp,
    pub(crate) header: BdfHeader,
    pub(crate) integrations: Vec<BdfIntegration>,
}

impl BdfPlan {
    /// Validate XML identity, physical strides, all MIME extents and the last
    /// integration before opening a destination. No attachment is allocated.
    pub(crate) fn open(path: &Path, budget: usize) -> Result<Self> {
        let file = File::open(path)?;
        let stamp = FileStamp::new(file.metadata()?)?;
        let path = path.to_owned();
        let base = add(size_of::<Self>(), path.capacity())?;
        let (header, integrations) = mime::index(file, stamp.bytes, base, budget)?;
        Ok(Self {
            path,
            stamp,
            header,
            integrations,
        })
    }

    /// Maximum simultaneous raw payload and one decoded cell, in bytes.
    pub(crate) fn payload_high_water_bytes(&self) -> usize {
        self.integrations
            .iter()
            .map(|i| i.payload_bytes)
            .max()
            .unwrap_or(0)
            + self.header.max_cell_bytes
    }

    /// Resident header and integration index, independent of visibility payloads.
    pub(crate) fn index_bytes(&self) -> usize {
        size_of::<Self>()
            + self.path.capacity()
            + self.header.heap_bytes()
            + self.integrations.capacity() * size_of::<BdfIntegration>()
    }

    pub(crate) fn replay(&self) -> Result<BdfReader<'_>> {
        let file = File::open(&self.path)?;
        if FileStamp::new(file.metadata()?)? != self.stamp {
            return Err(BdfError::Replay(self.path.clone()));
        }
        Ok(BdfReader {
            plan: self,
            file,
            bytes: Vec::new(),
        })
    }
}

pub(crate) struct BdfReader<'a> {
    plan: &'a BdfPlan,
    file: File,
    bytes: Vec<u8>,
}

impl BdfReader<'_> {
    pub(crate) fn read(&mut self, index: usize) -> Result<BdfBatch<'_>> {
        let i = self
            .plan
            .integrations
            .get(index)
            .ok_or_else(|| invalid("integration index out of range"))?;
        if FileStamp::new(self.file.metadata()?)? != self.plan.stamp {
            return Err(BdfError::Replay(self.plan.path.clone()));
        }
        self.bytes.clear();
        self.bytes.reserve_exact(i.payload_bytes);
        self.bytes.resize(i.payload_bytes, 0);
        let (cross, auto) = self.bytes.split_at_mut(i.cross.bytes);
        for (dst, extent) in [(cross, i.cross), (auto, i.auto)] {
            self.file.seek(SeekFrom::Start(extent.start))?;
            self.file.read_exact(dst)?;
        }
        Ok(BdfBatch {
            header: &self.plan.header,
            integration: i,
            bytes: &self.bytes,
        })
    }
}

pub(crate) struct BdfBatch<'a> {
    header: &'a BdfHeader,
    integration: &'a BdfIntegration,
    bytes: &'a [u8],
}

impl BdfBatch<'_> {
    /// Decode a config-local baseline, with the lower antenna index first.
    /// Time and frequency coordinates are bound separately by the caller.
    pub(crate) fn cell_into(
        &self,
        window: usize,
        antenna1: usize,
        antenna2: usize,
        output: &mut Vec<Complex32>,
    ) -> Result<()> {
        let w = self
            .header
            .windows
            .get(window)
            .ok_or_else(|| invalid("window index out of range"))?;
        if antenna1 > antenna2 || antenna2 >= self.header.antennas {
            return Err(invalid("baseline indices out of range/order"));
        }
        let (cross, auto) = self.bytes.split_at(self.integration.cross.bytes);
        let (encoding, stride, offset, index, data, products) = if antenna1 == antenna2 {
            (
                BdfEncoding::Auto,
                self.header.auto_stride,
                w.auto_offset,
                antenna1,
                auto,
                w.auto_products.len(),
            )
        } else {
            let index = usize::try_from(physical_cross_baseline(antenna1 as u32, antenna2 as u32))
                .map_err(invalid)?;
            (
                self.integration.encoding,
                self.header.cross_stride,
                w.cross_offset,
                index,
                cross,
                w.cross_products.len(),
            )
        };
        // Header validation bounded every window/stride by its complete attachment.
        let width = encoding.unit_bytes();
        let start = (index * stride + offset) * width;
        let bytes = w.channels * encoding.units_per_channel(products).unwrap() * width;
        let slice = data
            .get(start..start + bytes)
            .ok_or_else(|| invalid("cell exceeds attachment"))?;
        decode_cell_into(
            encoding,
            self.header.order,
            products,
            w.scale,
            slice,
            output,
        )
        .ok_or_else(|| invalid("invalid visibility cell"))
    }
}
