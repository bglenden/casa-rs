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
use casa_tables::asdm_bdf::{ByteOrder, decode_cell_into, physical_cross_baseline};
pub(crate) use header::BdfHeader;

/// CASA `BdFlagger.inc:279,1318-1326` bitmask for uncorrected (`AP_UNCORRECTED`)
/// data: all 32 `bdflags.abbrev.txt` bits minus bit 1 (`WVR_APC`).
const BDF_UNCORRECTED_MASK: u32 = 0xFFFF_FFFD;
/// Combined `WVR_APC | INTEGRATION_FULLY_BLANKED` bit value ignored for
/// uncorrected data per `BdFlagger.inc:1325`.
const BDF_UNCORRECTED_IGNORE: u32 = 3;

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
    cross: Option<Extent>,
    flags: Option<Extent>,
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
    read_flags: bool,
    pub(crate) header: BdfHeader,
    pub(crate) integrations: Vec<BdfIntegration>,
}

impl BdfPlan {
    /// Validate XML identity, physical strides, all MIME extents and the last
    /// integration before opening a destination. No attachment is allocated.
    pub(crate) fn open(path: &Path, budget: usize, read_flags: bool) -> Result<Self> {
        let file = File::open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(invalid("ASDM BDF path is not a regular file"));
        }
        let stamp = FileStamp::new(meta)?;
        let path = path.to_owned();
        let base = add(size_of::<Self>(), path.capacity())?;
        let (header, integrations) = mime::index(file, stamp.bytes, base, budget, read_flags)?;
        Ok(Self {
            path,
            stamp,
            read_flags,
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
        let cross_len = i.cross.map_or(0, |e| e.bytes);
        let auto_len = i.auto.bytes;
        let (cross_buf, rest) = self.bytes.split_at_mut(cross_len);
        let (auto_buf, flags_buf) = rest.split_at_mut(auto_len);
        if let Some(extent) = i.cross {
            self.file.seek(SeekFrom::Start(extent.start))?;
            self.file.read_exact(cross_buf)?;
        }
        self.file.seek(SeekFrom::Start(i.auto.start))?;
        self.file.read_exact(auto_buf)?;
        if self.plan.read_flags
            && let Some(extent) = i.flags
        {
            self.file.seek(SeekFrom::Start(extent.start))?;
            self.file.read_exact(flags_buf)?;
        }
        Ok(BdfBatch {
            header: &self.plan.header,
            integration: i,
            cross_len,
            auto_len,
            bytes: &self.bytes,
        })
    }
}

pub(crate) struct BdfBatch<'a> {
    header: &'a BdfHeader,
    integration: &'a BdfIntegration,
    cross_len: usize,
    auto_len: usize,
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
        let cross = &self.bytes[..self.cross_len];
        let auto = &self.bytes[self.cross_len..self.cross_len + self.auto_len];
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
            if self.integration.cross.is_none() {
                return Err(invalid("cross baseline requested for AUTO_ONLY BDF"));
            }
            let index = usize::try_from(physical_cross_baseline(antenna1 as u32, antenna2 as u32))
                .map_err(invalid)?;
            (
                self.integration.encoding,
                self.header.cross_stride,
                w.cross_offset,
                index,
                cross,
                w.products.len(),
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

    /// Per-product BDF flag bitmask for `(window, antenna1, antenna2)` matching
    /// CASA's `BdFlagger.inc:279,456-590,1318-1326`. Returns `0` when the
    /// integration carries no loaded `flags.bin` attachment.
    pub(crate) fn bdf_flag_mask(
        &self,
        window: usize,
        antenna1: usize,
        antenna2: usize,
    ) -> Result<u8> {
        let flags = &self.bytes[self.cross_len + self.auto_len..];
        if flags.is_empty() {
            return Ok(0);
        }
        let w = self
            .header
            .windows
            .get(window)
            .ok_or_else(|| invalid("window index out of range"))?;
        if antenna1 > antenna2 || antenna2 >= self.header.antennas {
            return Err(invalid("baseline indices out of range/order"));
        }
        let (word_start, word_count, expand_3pol_auto) = if antenna1 == antenna2 {
            let start = self.header.flags_auto_base
                + antenna1 * self.header.flags_auto_stride
                + w.flag_auto_offset;
            (
                start,
                w.auto_products.len(),
                w.auto_products.len() == 3 && w.products.len() == 4,
            )
        } else {
            if self.integration.cross.is_none() {
                return Err(invalid("cross baseline requested for AUTO_ONLY BDF"));
            }
            let bl = usize::try_from(physical_cross_baseline(antenna1 as u32, antenna2 as u32))
                .map_err(invalid)?;
            let start = bl * self.header.flags_cross_stride + w.flag_cross_offset;
            (start, w.products.len(), false)
        };
        let byte_start = word_start * 4;
        let slice = flags
            .get(byte_start..byte_start + word_count * 4)
            .ok_or_else(|| invalid("BDF flag entry exceeds flags attachment"))?;
        let mut mask = 0_u8;
        if expand_3pol_auto {
            // 3-pol auto [XX, XY, YY] maps to 4-pol [XX, XY, YX, YY], repeating
            // the conjugate cross-hand (pol 1) for YX.
            let f0 = eval_bdf_flag(read_u32(&slice[0..4], self.header.order));
            let f1 = eval_bdf_flag(read_u32(&slice[4..8], self.header.order));
            let f2 = eval_bdf_flag(read_u32(&slice[8..12], self.header.order));
            mask |= u8::from(f0) | (u8::from(f1) << 1) | (u8::from(f1) << 2) | (u8::from(f2) << 3);
        } else {
            for (product, chunk) in slice.as_chunks::<4>().0.iter().enumerate() {
                if eval_bdf_flag(read_u32(chunk, self.header.order)) {
                    mask |= 1_u8 << product;
                }
            }
        }
        Ok(mask)
    }
}

fn eval_bdf_flag(word: u32) -> bool {
    word != BDF_UNCORRECTED_IGNORE && (word & BDF_UNCORRECTED_MASK) != 0
}

fn read_u32(bytes: &[u8], order: ByteOrder) -> u32 {
    let raw: [u8; 4] = bytes.try_into().expect("u32 chunk has 4 bytes");
    match order {
        ByteOrder::BigEndian => u32::from_be_bytes(raw),
        ByteOrder::LittleEndian => u32::from_le_bytes(raw),
    }
}

#[cfg(test)]
mod unit_tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn open_rejects_directory_and_auto_only_flag_mask_rejects_cross_baseline() {
        let dir = tempfile::tempdir().unwrap();
        assert!(matches!(
            BdfPlan::open(dir.path(), 8192, false),
            Err(BdfError::Malformed(_))
        ));

        let mut raw = Vec::new();
        raw.extend_from_slice(
            b"MIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=\"outer\"\n\n\
              --outer\nContent-Type: text/xml\nContent-Location: 1/1/1/desc.xml\n\n\
              <sdmDataHeader byteOrder=\"Little_Endian\" projectPath=\"1/1/1/\">\
              <dataOID href=\"uid://wvr\"/><numTime>1</numTime><numAntenna>2</numAntenna>\
              <correlationMode>AUTO_ONLY</correlationMode><processorType>RADIOMETER</processorType>\
              <dataStruct type=\"true\"><baseband name=\"NOBB\">\
              <spectralWindow sw=\"1\" swbb=\"NOBB\" sdPolProducts=\"I\" numSpectralPoint=\"1\" numBin=\"1\"/>\
              </baseband><flags size=\"2\" axes=\"TIM ANT\"/>\
              <autoData size=\"2\" axes=\"TIM ANT SPP\" normalized=\"true\"/>\
              </dataStruct></sdmDataHeader>\n\
              --outer\nContent-Type: multipart/related; boundary=\"inner\"\n\
              --inner\nContent-Type: text/xml\nContent-Location: 1/1/1/desc.xml\n\n\
              <sdmDataSubsetHeader projectPath=\"1/1/1/\">\
              <schedulePeriodTime><time>1000</time><interval>200</interval></schedulePeriodTime>\
              <dataStruct ref=\"true\"/><flags href=\"1/1/1/flags.bin\"/>\
              <autoData href=\"1/1/1/autoData.bin\"/></sdmDataSubsetHeader>\n\
              --inner\nContent-Type: application/octet-stream\nContent-Location: 1/1/1/flags.bin\n\n",
        );
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes());
        raw.extend_from_slice(
            b"\n--inner\nContent-Type: application/octet-stream\nContent-Location: 1/1/1/autoData.bin\n\n",
        );
        raw.extend_from_slice(&1.0f32.to_le_bytes());
        raw.extend_from_slice(&2.0f32.to_le_bytes());
        raw.extend_from_slice(b"\n--inner--\n--outer--");
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&raw).unwrap();

        let plan = BdfPlan::open(f.path(), 8192, true).unwrap();
        let mut reader = plan.replay().unwrap();
        let batch = reader.read(0).unwrap();
        assert_eq!(batch.bdf_flag_mask(0, 0, 0).unwrap(), 1);
        assert!(matches!(
            batch.bdf_flag_mask(0, 0, 1),
            Err(BdfError::Malformed(msg)) if msg.contains("AUTO_ONLY")
        ));
    }
}
