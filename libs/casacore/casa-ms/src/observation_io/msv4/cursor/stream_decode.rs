// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming, bounded-memory Zarr v3 chunk decoder for MSv4 payload arrays.
//!
//! Avoids per-chunk full-size heap allocations (and the resulting `mmap`/page-fault/
//! `munmap` churn) when reading narrow channel slices, partial time slabs, or full-band
//! chunks from local Zarr v3 arrays encoded with `bytes` (native endian), `blosc`
//! (`lz4`/`lz4hc`/`zstd`), or `zstd`:
//!
//! - Uncompressed (`bytes` only) and `BLOSC_MEMCPYED` chunks read only the requested
//!   byte ranges via `pread` directly into the caller's batch buffer without staging the
//!   full chunk.
//! - Compressed `blosc` (`noshuffle` or byte-`shuffle`, `lz4`/`lz4hc`/`zstd`) chunks
//!   decompress one Blosc split/block at a time into a small reusable per-lane buffer
//!   (typically 128 KiB–1 MiB, L1/L2-cache resident) and immediately extract the selected
//!   slices into the caller's batch buffer, or decompress directly into the batch buffer
//!   when the slice covers a contiguous full-band span. For partial time slabs, only the
//!   Blosc blocks overlapping the active time range are read from disk and decompressed.
//! - Direct `zstd` chunks decompress directly into the batch buffer for whole-chunk
//!   contiguous reads, or stream through a reusable 128 KiB buffer for narrow or partial
//!   reads, stopping once the active byte range has been produced.
//! - Any unrecognized codec chain, non-native endianness, sharding, storage transformer,
//!   or malformed chunk header falls back cleanly to `zarrs`.

use std::ffi::{c_char, c_int, c_void};
use std::fs::File;
#[cfg(not(unix))]
use std::io::{Read as _, Seek as _, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt as _;
use std::sync::Mutex;

use casa_observation::ObservationError;
use serde_json::Value;
use zarrs::array::{Array, ArrayMetadata};
use zarrs::storage::StoreKey;

use super::decode::fill_nd_slice;
use crate::observation_io::msv4::metadata::{invalid, max_chunk_charge, storage};

const BLOSC_HEADER_LEN: usize = 16;
const BLOSC_VERSION_FORMAT: u8 = 2;
const BLOSC_DOSHUFFLE: u8 = 0x01;
const BLOSC_MEMCPYED: u8 = 0x02;
const BLOSC_DOBITSHUFFLE: u8 = 0x04;
const BLOSC_FUTURE_FLAG: u8 = 0x08;
const BLOSC_DONT_SPLIT: u8 = 0x10;
const BLOSC_LZ4_FORMAT: u8 = 1;
const BLOSC_ZSTD_FORMAT: u8 = 4;
const BLOSC_COMP_VERSION_1: u8 = 1;
const BLOSC_MIN_BUFFERSIZE: usize = 128;
const BLOSC_MAX_SPLITS: usize = 16;

/// Default upper bound for one streaming scratch window (1 MiB for Blosc auto blocks).
const STREAM_BLOCK_CAP: usize = 1 << 20;
/// Streaming read window for wide strided slices on uncompressed / `BLOSC_MEMCPYED` chunks.
const UNCOMPRESSED_WINDOW_BYTES: usize = 256 << 10;
/// Streaming output buffer size for direct `zstd` frames.
const ZSTD_STREAM_OUT_BYTES: usize = 128 << 10;
/// Conservative retained `ZSTD_DCtx` + per-lane handle overhead.
const ZSTD_DCTX_BYTES: usize = 256 << 10;
/// Small fixed per-lane bookkeeping overhead (file handle, path, `StoreKey`, pool slot).
const LANE_FIXED_OVERHEAD: usize = 8 << 10;

/// Metadata summary of a Zarr v3 Blosc codec relevant to streaming decode and memory bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BloscMeta {
    pub(super) byte_shuffled: bool,
    pub(super) uses_zstd: bool,
    pub(super) blocksize_cap: usize,
}

/// Classification of an array's codec chain for fast streaming decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FastCodec {
    /// Raw native-endian `bytes` codec with no bytes-to-bytes compression.
    Uncompressed,
    /// Native-endian `bytes` + supported streaming `blosc` (`lz4`/`lz4hc`/`zstd`,
    /// `noshuffle` or byte-`shuffle`).
    Blosc(BloscMeta),
    /// Native-endian `bytes` + `zstd`.
    Zstd,
    /// Any other codec chain (bitshuffle, blosclz/zlib/snappy, big-endian, sharding,
    /// array-to-array codecs, storage transformers, optional dtypes).
    Fallback,
}

/// Inspect `array`'s V3 codec metadata to determine whether the streaming decoder applies.
pub(super) fn classify_array_codec<S: ?Sized>(array: &Array<S>, element_bytes: usize) -> FastCodec {
    let ArrayMetadata::V3(v3) = array.metadata() else {
        return FastCodec::Fallback;
    };
    if !v3.storage_transformers.is_empty()
        || array.data_type().is_optional()
        || array.data_type().fixed_size() != Some(element_bytes)
        || array.fill_value().size() != element_bytes
        || !array.codecs().array_to_array_codecs().is_empty()
    {
        return FastCodec::Fallback;
    }
    let Some(first) = v3.codecs.first() else {
        return FastCodec::Fallback;
    };
    if first.name() != "bytes" || !bytes_endian_is_native(first.configuration(), element_bytes) {
        return FastCodec::Fallback;
    }
    match v3.codecs.as_slice() {
        [_] => FastCodec::Uncompressed,
        [_, second] if second.name() == "zstd" => FastCodec::Zstd,
        [_, second] if second.name() == "blosc" => classify_blosc_config(second.configuration()),
        _ => FastCodec::Fallback,
    }
}

pub(super) fn bytes_endian_is_native(
    config: Option<&zarrs::metadata::Configuration>,
    elem: usize,
) -> bool {
    if elem <= 1 {
        return true;
    }
    let native = if cfg!(target_endian = "little") {
        "little"
    } else {
        "big"
    };
    match config.and_then(|cfg| cfg.get("endian")) {
        None => cfg!(target_endian = "little"),
        Some(value) => value.as_str() == Some(native),
    }
}

pub(super) fn classify_blosc_config(config: Option<&zarrs::metadata::Configuration>) -> FastCodec {
    let Some(cfg) = config else {
        return FastCodec::Fallback;
    };
    let cname = cfg.get("cname").and_then(Value::as_str);
    let uses_zstd = match cname {
        Some("lz4" | "lz4hc") => false,
        Some("zstd") => true,
        _ => return FastCodec::Fallback,
    };
    let shuffle = cfg.get("shuffle").and_then(Value::as_str);
    let byte_shuffled = match shuffle {
        Some("noshuffle") => false,
        Some("shuffle") => true,
        _ => return FastCodec::Fallback,
    };
    let blocksize_cap = match cfg.get("blocksize").and_then(Value::as_u64) {
        None | Some(0) => STREAM_BLOCK_CAP,
        Some(bs) => match usize::try_from(bs) {
            Ok(bs) => bs.max(BLOSC_MIN_BUFFERSIZE),
            Err(_) => return FastCodec::Fallback,
        },
    };
    FastCodec::Blosc(BloscMeta {
        byte_shuffled,
        uses_zstd,
        blocksize_cap,
    })
}

impl FastCodec {
    /// The partial decoder can keep a chunk and two copies of its time
    /// slab. A shuffled Blosc chunk that fits one block already has space
    /// for all three buffers. Otherwise use a single decoded chunk.
    fn needs_whole_fallback(self, raw: usize) -> bool {
        match self {
            Self::Blosc(meta) => !meta.byte_shuffled || raw > meta.blocksize_cap,
            Self::Zstd => true,
            _ => false,
        }
    }
}

/// Worst-case transient staging memory per decode lane for `array`.
///
/// Counting law:
/// - `Uncompressed`: at most one streaming window (`min(chunk, 256 KiB)`) plus fixed lane
///   overhead (`8 KiB`); narrow `pread` and contiguous reads use zero buffer.
/// - `Blosc` (`noshuffle`, `lz4`/`lz4hc`/`zstd`): compressed chunk (`<= chunk + 16 B`) plus
///   one reusable block buffer (`<= min(chunk, blocksize_cap)`), plus `256 KiB` `DCtx` if
///   `zstd`, plus `8 KiB`. Byte-`shuffle` adds one `unshuffle_buf` (`<= min(chunk, blocksize_cap)`).
///   Note: `chunk` is already an upper bound on compressed size because Blosc falls back to
///   `BLOSC_MEMCPYED` (`chunk + 16`) for incompressible chunks.
/// - `Zstd`: compressed chunk (`<= chunk + chunk/128 + 4 KiB` for incompressible frames) plus
///   `128 KiB` stream output buffer + `256 KiB` `DCtx` + `8 KiB`.
/// - For split or padded inner axes, also charge a decoded physical chunk
///   when the codec requires a whole-chunk fallback.
/// - `Fallback`: conservative `2 * chunk + 8 KiB` covering `zarrs`'s compressed + full
///   decompressed chunk allocations.
pub(super) fn chunk_staging_bytes<S>(array: &Array<S>) -> Result<usize, ObservationError> {
    let codec = array
        .data_type()
        .fixed_size()
        .map_or(FastCodec::Fallback, |elem| {
            classify_array_codec(array, elem)
        });
    max_chunk_charge(array, |shape, raw| {
        if raw == 0 {
            return 0;
        }
        // Cube plans can stride channels. Other payloads need a contiguous
        // time slab, so every non-time axis must span its logical extent.
        let mixed = match (shape, array.shape()) {
            ([_, b, _, p], [_, baselines, _, pols]) => b != baselines || p != pols,
            _ => shape.get(1..) != array.shape().get(1..),
        };
        let staged = streaming_bytes(codec, raw);
        if mixed && codec.needs_whole_fallback(raw) {
            staged.saturating_add(raw)
        } else {
            staged
        }
    })
}

fn streaming_bytes(codec: FastCodec, raw: usize) -> usize {
    match codec {
        FastCodec::Uncompressed => raw
            .min(UNCOMPRESSED_WINDOW_BYTES)
            .saturating_add(LANE_FIXED_OVERHEAD),
        FastCodec::Blosc(meta) => {
            let blk = raw.min(meta.blocksize_cap);
            let blocks = if meta.byte_shuffled {
                blk.saturating_mul(2)
            } else {
                blk
            };
            let zstd = if meta.uses_zstd { ZSTD_DCTX_BYTES } else { 0 };
            raw.saturating_add(BLOSC_HEADER_LEN)
                .saturating_add(blocks)
                .saturating_add(zstd)
                .saturating_add(LANE_FIXED_OVERHEAD)
        }
        FastCodec::Zstd => raw
            .saturating_add(raw / 128)
            .saturating_add(ZSTD_STREAM_OUT_BYTES)
            .saturating_add(ZSTD_DCTX_BYTES)
            .saturating_add(LANE_FIXED_OVERHEAD + 4096),
        FastCodec::Fallback => raw.saturating_mul(2).saturating_add(LANE_FIXED_OVERHEAD),
    }
}

/// Reusable per-lane scratch buffers scoped to one batch decode (`run_decode_jobs`).
///
/// Buffers retain capacity across all chunk jobs handled by a worker lane during a batch
/// (eliminating per-chunk `mmap`/page-fault/`munmap` syscalls) and are deterministically
/// dropped when the batch decode returns.
pub(super) struct DecodeScratch {
    codec: Option<FastCodec>,
    compressed: Vec<u8>,
    block_buf: Vec<u8>,
    unshuffle_buf: Vec<u8>,
    zstd_dctx: Option<zstd_safe::DCtx<'static>>,
}

impl DecodeScratch {
    pub(super) fn new() -> Self {
        Self {
            codec: None,
            compressed: Vec::new(),
            block_buf: Vec::new(),
            unshuffle_buf: Vec::new(),
            zstd_dctx: None,
        }
    }

    fn clear(&mut self) {
        *self = Self::new();
    }

    fn prepare_for(&mut self, codec: FastCodec) {
        if self.codec != Some(codec) {
            self.clear();
            self.codec = Some(codec);
        }
    }

    fn ensure_buf(buf: &mut Vec<u8>, len: usize) -> &mut [u8] {
        if buf.len() < len {
            let extra = len.saturating_sub(buf.capacity());
            if extra > 0 {
                buf.reserve_exact(extra);
            }
            buf.resize(len, 0);
        }
        &mut buf[..len]
    }
}

/// Bounded pool of at most `max_lanes` [`DecodeScratch`] buffers for parallel chunk decoding.
pub(super) struct ScratchPool {
    slots: Mutex<Vec<DecodeScratch>>,
}

impl ScratchPool {
    pub(super) fn new(max_lanes: usize) -> Self {
        Self {
            slots: Mutex::new(Vec::with_capacity(max_lanes.max(1))),
        }
    }

    pub(super) fn checkout(&self) -> ScratchLease<'_> {
        let scratch = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop()
            .unwrap_or_else(DecodeScratch::new);
        ScratchLease {
            pool: self,
            scratch: Some(scratch),
        }
    }
}

pub(super) struct ScratchLease<'a> {
    pool: &'a ScratchPool,
    scratch: Option<DecodeScratch>,
}

impl std::ops::Deref for ScratchLease<'_> {
    type Target = DecodeScratch;

    fn deref(&self) -> &Self::Target {
        self.scratch.as_ref().expect("lease holds scratch")
    }
}

impl std::ops::DerefMut for ScratchLease<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.scratch.as_mut().expect("lease holds scratch")
    }
}

impl Drop for ScratchLease<'_> {
    fn drop(&mut self) {
        if let Some(scratch) = self.scratch.take() {
            self.pool
                .slots
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(scratch);
        }
    }
}

/// Overflow-checked byte count for a C-contiguous tensor of `shape` and `element_bytes`.
pub(super) fn checked_byte_len(shape: &[usize], element_bytes: usize) -> Option<usize> {
    shape
        .iter()
        .try_fold(element_bytes, |acc, &dim| acc.checked_mul(dim))
}

pub(super) fn is_contiguous_usize(start: &[usize], shape: &[usize], full: &[usize]) -> bool {
    let Some(first_multi) = shape.iter().position(|&len| len > 1) else {
        return true;
    };
    (first_multi + 1..full.len()).all(|axis| start[axis] == 0 && shape[axis] == full[axis])
}

/// Byte-extraction plan mapping uncompressed chunk offsets `[0..chunk_bytes)` into `dst`.
#[derive(Clone, Copy, Debug)]
pub(super) enum ChunkExtractPlan {
    /// One contiguous byte interval `[src_start..src_end)` copied to `dst[dst_base..]`.
    Contiguous {
        src_start: usize,
        src_end: usize,
        dst_base: usize,
    },
    /// Periodic rows (`first_row..first_row + row_count`) of stride `src_row_stride`,
    /// extracting `[in_row_off..in_row_off + in_row_len)` from each row into `dst`.
    StridedRows {
        first_row: usize,
        row_count: usize,
        src_row_stride: usize,
        in_row_off: usize,
        in_row_len: usize,
        dst_base: usize,
        dst_row_stride: usize,
    },
}

impl ChunkExtractPlan {
    pub(super) fn build(
        phys_shape: &[usize],
        rel_start: &[usize],
        copy_shape: &[usize],
        dst_shape: &[usize],
        dst_off: &[usize],
        element_bytes: usize,
    ) -> Option<Self> {
        let rank = phys_shape.len();
        if rel_start.len() != rank
            || copy_shape.len() != rank
            || dst_shape.len() != rank
            || dst_off.len() != rank
            || element_bytes == 0
        {
            return None;
        }
        for axis in 0..rank {
            if rel_start[axis].checked_add(copy_shape[axis])? > phys_shape[axis]
                || dst_off[axis].checked_add(copy_shape[axis])? > dst_shape[axis]
            {
                return None;
            }
        }
        if copy_shape.contains(&0) {
            return Some(Self::Contiguous {
                src_start: 0,
                src_end: 0,
                dst_base: 0,
            });
        }
        if is_contiguous_usize(rel_start, copy_shape, phys_shape)
            && is_contiguous_usize(dst_off, copy_shape, dst_shape)
        {
            let src_start = flat_byte_offset(phys_shape, rel_start, element_bytes)?;
            let dst_base = flat_byte_offset(dst_shape, dst_off, element_bytes)?;
            let len = checked_byte_len(copy_shape, element_bytes)?;
            let src_end = src_start.checked_add(len)?;
            dst_base.checked_add(len)?;
            return Some(Self::Contiguous {
                src_start,
                src_end,
                dst_base,
            });
        }
        // 4D MSv4 cube [time, baseline, frequency, polarization] with full baseline & pol axes
        // and a narrow channel slice (possibly spanning multiple frequency chunks in dst).
        if rank == 4
            && rel_start[1] == 0
            && copy_shape[1] == phys_shape[1]
            && rel_start[3] == 0
            && copy_shape[3] == phys_shape[3]
            && dst_off[1] == 0
            && dst_shape[1] == phys_shape[1]
            && dst_off[3] == 0
            && dst_shape[3] == phys_shape[3]
        {
            let first_row = rel_start[0].checked_mul(phys_shape[1])?;
            let row_count = copy_shape[0].checked_mul(phys_shape[1])?;
            let pol_bytes = phys_shape[3].checked_mul(element_bytes)?;
            let src_row_stride = phys_shape[2].checked_mul(pol_bytes)?;
            let in_row_off = rel_start[2].checked_mul(pol_bytes)?;
            let in_row_len = copy_shape[2].checked_mul(pol_bytes)?;
            let dst_row_stride = dst_shape[2].checked_mul(pol_bytes)?;
            let dst_base = dst_off[0]
                .checked_mul(dst_shape[1])?
                .checked_mul(dst_row_stride)?
                .checked_add(dst_off[2].checked_mul(pol_bytes)?)?;
            if src_row_stride == 0 {
                return None;
            }
            first_row
                .checked_add(row_count)?
                .checked_mul(src_row_stride)?;
            in_row_off.checked_add(in_row_len)?;
            dst_base.checked_add(row_count.checked_mul(dst_row_stride)?)?;
            return Some(Self::StridedRows {
                first_row,
                row_count,
                src_row_stride,
                in_row_off,
                in_row_len,
                dst_base,
                dst_row_stride,
            });
        }
        None
    }

    fn active_range(&self) -> (usize, usize) {
        match *self {
            Self::Contiguous {
                src_start, src_end, ..
            } => (src_start, src_end),
            Self::StridedRows {
                first_row,
                row_count,
                src_row_stride,
                in_row_off,
                in_row_len,
                ..
            } => {
                if row_count == 0 || in_row_len == 0 {
                    (0, 0)
                } else {
                    let start = first_row * src_row_stride + in_row_off;
                    let end =
                        (first_row + row_count - 1) * src_row_stride + in_row_off + in_row_len;
                    (start, end)
                }
            }
        }
    }

    pub(super) fn overlaps(&self, blk_start: usize, blk_end: usize) -> bool {
        if blk_start >= blk_end {
            return false;
        }
        match *self {
            Self::Contiguous {
                src_start, src_end, ..
            } => blk_start < src_end && blk_end > src_start,
            Self::StridedRows {
                first_row,
                row_count,
                src_row_stride,
                in_row_off,
                in_row_len,
                ..
            } => {
                if row_count == 0 || in_row_len == 0 {
                    return false;
                }
                let r0 = (blk_start / src_row_stride).max(first_row);
                let r1 = blk_end.div_ceil(src_row_stride).min(first_row + row_count);
                for r in r0..r1 {
                    let want_start = r * src_row_stride + in_row_off;
                    let want_end = want_start + in_row_len;
                    if want_start < blk_end && want_end > blk_start {
                        return true;
                    }
                }
                false
            }
        }
    }

    pub(super) fn extract_interval(&self, block: &[u8], blk_start: usize, dst: &mut [u8]) {
        let blk_end = blk_start + block.len();
        match *self {
            Self::Contiguous {
                src_start,
                src_end,
                dst_base,
            } => {
                let ov_start = blk_start.max(src_start);
                let ov_end = blk_end.min(src_end);
                if ov_start < ov_end {
                    let len = ov_end - ov_start;
                    let s = ov_start - blk_start;
                    let d = dst_base + (ov_start - src_start);
                    dst[d..d + len].copy_from_slice(&block[s..s + len]);
                }
            }
            Self::StridedRows {
                first_row,
                row_count,
                src_row_stride,
                in_row_off,
                in_row_len,
                dst_base,
                dst_row_stride,
            } => {
                if row_count == 0 || in_row_len == 0 {
                    return;
                }
                let r0 = (blk_start / src_row_stride).max(first_row);
                let r1 = blk_end.div_ceil(src_row_stride).min(first_row + row_count);
                for r in r0..r1 {
                    let want_start = r * src_row_stride + in_row_off;
                    let want_end = want_start + in_row_len;
                    let ov_start = want_start.max(blk_start);
                    let ov_end = want_end.min(blk_end);
                    if ov_start < ov_end {
                        let len = ov_end - ov_start;
                        let s = ov_start - blk_start;
                        let d =
                            dst_base + (r - first_row) * dst_row_stride + (ov_start - want_start);
                        dst[d..d + len].copy_from_slice(&block[s..s + len]);
                    }
                }
            }
        }
    }
}

fn flat_byte_offset(shape: &[usize], indices: &[usize], element_bytes: usize) -> Option<usize> {
    let mut flat = 0usize;
    for (&idx, &extent) in indices.iter().zip(shape) {
        flat = flat.checked_mul(extent)?.checked_add(idx)?;
    }
    flat.checked_mul(element_bytes)
}

fn read_exact_at_file(file: &File, offset: u64, dst: &mut [u8]) -> Result<(), ObservationError> {
    if dst.is_empty() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        file.read_exact_at(dst, offset).map_err(storage)
    }
    #[cfg(not(unix))]
    {
        let mut handle = file;
        handle.seek(SeekFrom::Start(offset)).map_err(storage)?;
        handle.read_exact(dst).map_err(storage)
    }
}

fn checked_file_offset(base: u64, delta: usize) -> Result<u64, ObservationError> {
    let delta = u64::try_from(delta).map_err(|_| invalid("chunk file offset overflows u64"))?;
    base.checked_add(delta)
        .ok_or_else(|| invalid("chunk file offset overflows u64"))
}

/// Read an uncompressed (or `BLOSC_MEMCPYED`) payload starting at `payload_offset` in `file`
/// directly into `dst` according to `plan`.
fn read_raw_payload(
    file: &File,
    payload_offset: u64,
    plan: &ChunkExtractPlan,
    dst: &mut [u8],
    scratch: &mut DecodeScratch,
) -> Result<(), ObservationError> {
    match *plan {
        ChunkExtractPlan::Contiguous {
            src_start,
            src_end,
            dst_base,
        } => {
            let len = src_end - src_start;
            let off = checked_file_offset(payload_offset, src_start)?;
            read_exact_at_file(file, off, &mut dst[dst_base..dst_base + len])
        }
        ChunkExtractPlan::StridedRows {
            first_row,
            row_count,
            src_row_stride,
            in_row_off,
            in_row_len,
            dst_base,
            dst_row_stride,
        } => {
            if row_count == 0 || in_row_len == 0 {
                return Ok(());
            }
            // When selecting a narrow fraction of a wide row (>= 8 KiB stride, < 25% kept),
            // pread only the needed channel span per row so unselected channels are never
            // copied out of page cache. Smaller strides (e.g. FLAG/WEIGHT) win with fewer
            // 256 KiB sequential window reads.
            if src_row_stride >= 8192 && in_row_len.saturating_mul(4) < src_row_stride {
                for i in 0..row_count {
                    let off = checked_file_offset(
                        payload_offset,
                        (first_row + i) * src_row_stride + in_row_off,
                    )?;
                    let d = dst_base + i * dst_row_stride;
                    read_exact_at_file(file, off, &mut dst[d..d + in_row_len])?;
                }
                return Ok(());
            }
            // Wide selection: stream the active range in bounded 256 KiB windows.
            let (mut pos, end) = plan.active_range();
            while pos < end {
                let step = (end - pos).min(UNCOMPRESSED_WINDOW_BYTES);
                let win = DecodeScratch::ensure_buf(&mut scratch.block_buf, step);
                let off = checked_file_offset(payload_offset, pos)?;
                read_exact_at_file(file, off, win)?;
                plan.extract_interval(win, pos, dst);
                pos += step;
            }
            Ok(())
        }
    }
}

/// A chunk split across baselines or polarizations may need several strides.
/// Both offsets already point at the first selected cell. Peel off outer
/// axes until each row is contiguous in both the chunk and the batch.
fn read_raw_region(
    file: &File,
    (origin, src_shape): (usize, &[usize]),
    (dst, dst_shape): (&mut [u8], &[usize]),
    copy_shape: &[usize],
    element_bytes: usize,
    scratch: &mut DecodeScratch,
) -> Result<(), ObservationError> {
    if copy_shape.len() < 2 {
        return Err(invalid("raw strided region requires at least 2 dimensions"));
    }
    let src_stride = checked_byte_len(&src_shape[1..], element_bytes)
        .filter(|&s| s > 0)
        .ok_or_else(|| invalid("chunk stride overflows usize"))?;
    let dst_stride = checked_byte_len(&dst_shape[1..], element_bytes)
        .ok_or_else(|| invalid("destination stride overflows usize"))?;
    if copy_shape[2..] == src_shape[2..] && copy_shape[2..] == dst_shape[2..] {
        let in_row_len = checked_byte_len(&copy_shape[1..], element_bytes)
            .ok_or_else(|| invalid("row copy length overflows usize"))?;
        let rows = ChunkExtractPlan::StridedRows {
            first_row: 0,
            row_count: copy_shape[0],
            src_row_stride: src_stride,
            in_row_off: 0,
            in_row_len,
            dst_base: 0,
            dst_row_stride: dst_stride,
        };
        let origin_u64 =
            u64::try_from(origin).map_err(|_| invalid("chunk file offset overflows u64"))?;
        return read_raw_payload(file, origin_u64, &rows, dst, scratch);
    }
    for i in 0..copy_shape[0] {
        let next_origin = origin
            .checked_add(
                i.checked_mul(src_stride)
                    .ok_or_else(|| invalid("chunk offset overflows usize"))?,
            )
            .ok_or_else(|| invalid("chunk offset overflows usize"))?;
        let dst_off = i
            .checked_mul(dst_stride)
            .ok_or_else(|| invalid("destination offset overflows usize"))?;
        read_raw_region(
            file,
            (next_origin, &src_shape[1..]),
            (&mut dst[dst_off..], &dst_shape[1..]),
            &copy_shape[1..],
            element_bytes,
            scratch,
        )?;
    }
    Ok(())
}

struct BloscHeader {
    flags: u8,
    compversion: u8,
    typesize: usize,
    nbytes: usize,
    blocksize: usize,
    cbytes: usize,
}

fn parse_blosc_header(
    hdr: &[u8; BLOSC_HEADER_LEN],
    file_size: u64,
    expected_nbytes: usize,
) -> Option<BloscHeader> {
    if hdr[0] != BLOSC_VERSION_FORMAT {
        return None;
    }
    let compversion = hdr[1];
    let flags = hdr[2];
    if (flags & BLOSC_FUTURE_FLAG) != 0 {
        return None;
    }
    let typesize = usize::from(hdr[3]);
    let nbytes_i32 = i32::from_le_bytes(hdr[4..8].try_into().ok()?);
    let blocksize_i32 = i32::from_le_bytes(hdr[8..12].try_into().ok()?);
    let cbytes_i32 = i32::from_le_bytes(hdr[12..16].try_into().ok()?);
    if nbytes_i32 < 0 || blocksize_i32 <= 0 || cbytes_i32 < BLOSC_HEADER_LEN as i32 || typesize == 0
    {
        return None;
    }
    let nbytes = nbytes_i32 as usize;
    let blocksize = blocksize_i32 as usize;
    let cbytes = cbytes_i32 as usize;
    if cbytes as u64 != file_size || nbytes != expected_nbytes {
        return None;
    }
    if nbytes > 0 && blocksize > nbytes {
        return None;
    }
    Some(BloscHeader {
        flags,
        compversion,
        typesize,
        nbytes,
        blocksize,
        cbytes,
    })
}

fn read_lz4_ext_len(src: &[u8], ip: &mut usize, mut len: usize) -> Option<usize> {
    loop {
        let &b = src.get(*ip)?;
        *ip += 1;
        len = len.checked_add(usize::from(b))?;
        if b != 255 {
            return Some(len);
        }
    }
}

/// Fast pure-Rust LZ4 raw block decoder for high-compression blocks (e.g. MSv4
/// `WEIGHT` and `FLAG` chunks).
///
/// Upstream `LZ4_decompress_safe` uses an 8-byte overlapping wild-copy for
/// `offset < 16` (such as `offset = 12` on constant `float32` weights or
/// `offset = 1, 2` on boolean flags), which triggers partial store-to-load
/// forwarding stalls on Apple Silicon and modern x86 cores. Expanding short
/// repeating offsets into a 128-byte stack tile eliminates the store-forwarding
/// hazard and runs at full SIMD store bandwidth.
pub(super) fn decompress_lz4_rle(src: &[u8], dst: &mut [u8]) -> bool {
    let mut ip = 0usize;
    let mut op = 0usize;
    let src_len = src.len();
    let dst_len = dst.len();
    while ip < src_len {
        let token = src[ip];
        ip += 1;
        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            let Some(v) = read_lz4_ext_len(src, &mut ip, lit_len) else {
                return false;
            };
            lit_len = v;
        }
        if lit_len > src_len - ip || lit_len > dst_len - op {
            return false;
        }
        dst[op..op + lit_len].copy_from_slice(&src[ip..ip + lit_len]);
        ip += lit_len;
        op += lit_len;
        if ip == src_len {
            break;
        }
        if ip + 2 > src_len {
            return false;
        }
        let offset = usize::from(u16::from_le_bytes([src[ip], src[ip + 1]]));
        ip += 2;
        if offset == 0 || offset > op {
            return false;
        }
        let mut match_len = usize::from(token & 0x0f) + 4;
        if (token & 0x0f) == 15 {
            let Some(v) = read_lz4_ext_len(src, &mut ip, match_len) else {
                return false;
            };
            match_len = v;
        }
        if match_len > dst_len - op {
            return false;
        }
        if offset == 1 {
            let byte = dst[op - 1];
            dst[op..op + match_len].fill(byte);
        } else if offset >= match_len {
            dst.copy_within(op - offset..op - offset + match_len, op);
        } else if offset <= 64 && match_len >= 64 {
            let mut tile = [0u8; 128];
            let pat = &dst[op - offset..op];
            let tile_len = (128 / offset) * offset;
            for chunk in tile[..tile_len].chunks_exact_mut(offset) {
                chunk.copy_from_slice(pat);
            }
            let tile_slice = &tile[..tile_len];
            let mut chunks = dst[op..op + match_len].chunks_exact_mut(tile_len);
            for chunk in &mut chunks {
                chunk.copy_from_slice(tile_slice);
            }
            let rem = chunks.into_remainder();
            if !rem.is_empty() {
                rem.copy_from_slice(&tile_slice[..rem.len()]);
            }
        } else {
            let mut rem = match_len;
            let mut cur = op;
            let mut step = offset;
            while rem > 0 {
                let n = rem.min(step);
                dst.copy_within(cur - step..cur - step + n, cur);
                cur += n;
                rem -= n;
                if step <= 2048 {
                    step *= 2;
                }
            }
        }
        op += match_len;
    }
    op == dst_len
}

fn decompress_split(
    compformat: u8,
    src: &[u8],
    dst: &mut [u8],
    scratch_dctx: &mut Option<zstd_safe::DCtx<'static>>,
) -> bool {
    let expected = dst.len();
    if src.len() == expected {
        dst.copy_from_slice(src);
        return true;
    }
    match compformat {
        BLOSC_LZ4_FORMAT => {
            if src.len().saturating_mul(4) < expected {
                return decompress_lz4_rle(src, dst);
            }
            let Ok(src_len) = c_int::try_from(src.len()) else {
                return false;
            };
            let Ok(dst_len) = c_int::try_from(expected) else {
                return false;
            };
            // SAFETY: `src` is valid for `src_len` readable bytes and `dst` is valid for
            // `dst_len` writable bytes; `LZ4_decompress_safe` never reads or writes out of bounds.
            let decoded = unsafe {
                lz4_sys::LZ4_decompress_safe(
                    src.as_ptr().cast::<c_char>(),
                    dst.as_mut_ptr().cast::<c_char>(),
                    src_len,
                    dst_len,
                )
            };
            decoded == dst_len
        }
        BLOSC_ZSTD_FORMAT => {
            let dctx = scratch_dctx.get_or_insert_with(zstd_safe::DCtx::create);
            dctx.decompress(dst, src) == Ok(expected)
        }
        _ => false,
    }
}

/// Invert Blosc byte-shuffle on a single block (`typesize` bytes per element).
pub(super) fn byte_unshuffle(src: &[u8], dst: &mut [u8], typesize: usize) {
    let len = src.len();
    debug_assert_eq!(dst.len(), len);
    let elems = len / typesize;
    let aligned = elems * typesize;
    for byte in 0..typesize {
        let plane = &src[byte * elems..(byte + 1) * elems];
        for (i, &b) in plane.iter().enumerate() {
            dst[i * typesize + byte] = b;
        }
    }
    if aligned < len {
        dst[aligned..len].copy_from_slice(&src[aligned..len]);
    }
}

/// Determine the file byte range `[read_start..read_end)` covering compressed Blosc blocks
/// `first_blk..last_blk` (sound even if `bstarts` are non-monotonic from parallel compression).
pub(super) fn blosc_blocks_file_span(
    bstarts: &[usize],
    first_blk: usize,
    last_blk: usize,
    cbytes: usize,
) -> Option<(usize, usize)> {
    if first_blk >= last_blk || last_blk > bstarts.len() {
        return None;
    }
    let min_payload = bstarts
        .len()
        .checked_mul(4)?
        .checked_add(BLOSC_HEADER_LEN)?;
    if bstarts.iter().any(|&off| off < min_payload || off > cbytes) {
        return None;
    }
    if bstarts.windows(2).all(|w| w[0] <= w[1]) {
        let start = bstarts[first_blk];
        let end = bstarts.get(last_blk).copied().unwrap_or(cbytes);
        return (start <= end && end <= cbytes).then_some((start, end));
    }
    let mut sorted = bstarts.to_vec();
    sorted.sort_unstable();
    let mut min_off = usize::MAX;
    let mut max_off = 0usize;
    for &off in &bstarts[first_blk..last_blk] {
        min_off = min_off.min(off);
        let pos = sorted.partition_point(|&v| v <= off);
        max_off = max_off.max(sorted.get(pos).copied().unwrap_or(cbytes));
    }
    (min_off <= max_off && max_off <= cbytes).then_some((min_off, max_off))
}

fn parse_bstarts(raw: &[u8], bstarts_end: usize, cbytes: usize) -> Option<Vec<usize>> {
    let mut bstarts = Vec::with_capacity(raw.len() / 4);
    for chunk in raw.chunks_exact(4) {
        let off = i32::from_le_bytes(chunk.try_into().expect("4 bytes"));
        if off < 0 {
            return None;
        }
        let off = off as usize;
        if off < bstarts_end || off > cbytes {
            return None;
        }
        bstarts.push(off);
    }
    Some(bstarts)
}

fn next_blosc_split<'a>(comp_slice: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let len_end = pos.checked_add(4)?;
    let hdr = comp_slice.get(*pos..len_end)?;
    let sc = i32::from_le_bytes(hdr.try_into().expect("4 bytes"));
    let sc = usize::try_from(sc).ok()?;
    let data_end = len_end.checked_add(sc)?;
    let split = comp_slice.get(len_end..data_end)?;
    *pos = data_end;
    Some(split)
}

/// Stream-decode a Blosc chunk file into `dst` according to `plan`.
/// Returns `Ok(true)` when handled, or `Ok(false)` to fall back to `zarrs`.
pub(super) fn decode_blosc_file(
    file: &File,
    file_size: u64,
    expected_nbytes: usize,
    meta: BloscMeta,
    plan: &ChunkExtractPlan,
    dst: &mut [u8],
    scratch: &mut DecodeScratch,
) -> Result<bool, ObservationError> {
    if file_size < BLOSC_HEADER_LEN as u64 {
        return Ok(false);
    }
    let mut hdr_bytes = [0u8; BLOSC_HEADER_LEN];
    read_exact_at_file(file, 0, &mut hdr_bytes)?;
    let Some(hdr) = parse_blosc_header(&hdr_bytes, file_size, expected_nbytes) else {
        return Ok(false);
    };
    if hdr.nbytes == 0 {
        return Ok(true);
    }
    let (active_start, active_end) = plan.active_range();
    if active_start >= active_end {
        return Ok(true);
    }
    if hdr.cbytes > expected_nbytes.saturating_add(BLOSC_HEADER_LEN) {
        return Ok(false);
    }

    // Fast path 1: BLOSC_MEMCPYED (incompressible chunks such as noisy complex visibilities).
    if (hdr.flags & BLOSC_MEMCPYED) != 0 {
        if BLOSC_HEADER_LEN.checked_add(hdr.nbytes) != Some(hdr.cbytes) {
            return Ok(false);
        }
        read_raw_payload(file, BLOSC_HEADER_LEN as u64, plan, dst, scratch)?;
        return Ok(true);
    }

    let compformat = (hdr.flags & 0xe0) >> 5;
    let doshuffle = (hdr.flags & BLOSC_DOSHUFFLE) != 0 && hdr.typesize > 1;
    let dobitshuffle = (hdr.flags & BLOSC_DOBITSHUFFLE) != 0 && hdr.blocksize >= hdr.typesize;
    let supported_comp = matches!(compformat, BLOSC_LZ4_FORMAT | BLOSC_ZSTD_FORMAT)
        && hdr.compversion == BLOSC_COMP_VERSION_1;

    // Fast path 2: whole-chunk contiguous decode directly into `dst` for bitshuffle or other
    // compressors where split-by-split extraction does not apply.
    if dobitshuffle || !supported_comp {
        if let ChunkExtractPlan::Contiguous {
            src_start: 0,
            src_end,
            dst_base,
        } = *plan
            && src_end == hdr.nbytes
            && dst_base
                .checked_add(hdr.nbytes)
                .is_some_and(|e| e <= dst.len())
        {
            let comp = DecodeScratch::ensure_buf(&mut scratch.compressed, hdr.cbytes);
            // Keep the validated header rather than re-reading bytes 0..16 (avoids TOCTOU).
            comp[..BLOSC_HEADER_LEN].copy_from_slice(&hdr_bytes);
            read_exact_at_file(file, BLOSC_HEADER_LEN as u64, &mut comp[BLOSC_HEADER_LEN..])?;
            // SAFETY: `comp` starts with the validated `hdr_bytes` (`hdr.cbytes == comp.len()`)
            // and `dst[dst_base..dst_base + hdr.nbytes]` is in bounds; single-threaded decode.
            let decoded = unsafe {
                blosc_src::blosc_decompress_ctx(
                    comp.as_ptr().cast::<c_void>(),
                    dst[dst_base..dst_base + hdr.nbytes]
                        .as_mut_ptr()
                        .cast::<c_void>(),
                    hdr.nbytes,
                    1,
                )
            };
            if decoded >= 0 && decoded as usize == hdr.nbytes {
                return Ok(true);
            }
        }
        return Ok(false);
    }

    // Stay within the per-lane streaming budget computed from metadata.
    if hdr.blocksize > meta.blocksize_cap
        || (doshuffle && !meta.byte_shuffled)
        || (compformat == BLOSC_ZSTD_FORMAT && !meta.uses_zstd)
    {
        return Ok(false);
    }

    // Fast path 3: streaming block-by-block Blosc (LZ4/LZ4HC/Zstd, noshuffle or byte-shuffle).
    let nblocks = hdr.nbytes.div_ceil(hdr.blocksize);
    let Some(bstarts_bytes) = nblocks.checked_mul(4) else {
        return Ok(false);
    };
    let Some(bstarts_end) = BLOSC_HEADER_LEN.checked_add(bstarts_bytes) else {
        return Ok(false);
    };
    if bstarts_end > hdr.cbytes {
        return Ok(false);
    }
    let first_blk = active_start / hdr.blocksize;
    let last_blk = active_end.div_ceil(hdr.blocksize).min(nblocks);

    // Read only the needed compressed range from disk: the whole chunk for whole-time reads
    // (or small files), or just the overlapping blocks for partial time slabs.
    let (bstarts_vec, base_file_off, comp_len) =
        if (first_blk == 0 && last_blk == nblocks) || hdr.cbytes <= (256 << 10) {
            let comp = DecodeScratch::ensure_buf(&mut scratch.compressed, hdr.cbytes);
            comp[..BLOSC_HEADER_LEN].copy_from_slice(&hdr_bytes);
            read_exact_at_file(file, BLOSC_HEADER_LEN as u64, &mut comp[BLOSC_HEADER_LEN..])?;
            let Some(bstarts) = parse_bstarts(
                &comp[BLOSC_HEADER_LEN..bstarts_end],
                bstarts_end,
                hdr.cbytes,
            ) else {
                return Ok(false);
            };
            (bstarts, 0usize, hdr.cbytes)
        } else {
            let mut raw_bstarts = vec![0u8; bstarts_bytes];
            read_exact_at_file(file, BLOSC_HEADER_LEN as u64, &mut raw_bstarts)?;
            let Some(bstarts) = parse_bstarts(&raw_bstarts, bstarts_end, hdr.cbytes) else {
                return Ok(false);
            };
            let Some((span_start, span_end)) =
                blosc_blocks_file_span(&bstarts, first_blk, last_blk, hdr.cbytes)
            else {
                return Ok(false);
            };
            let len = span_end - span_start;
            let comp = DecodeScratch::ensure_buf(&mut scratch.compressed, len);
            read_exact_at_file(file, span_start as u64, comp)?;
            (bstarts, span_start, len)
        };

    decode_blosc_blocks(
        &hdr,
        compformat,
        doshuffle,
        &bstarts_vec,
        (first_blk, last_blk, base_file_off, comp_len),
        plan,
        dst,
        scratch,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_blosc_blocks(
    hdr: &BloscHeader,
    compformat: u8,
    doshuffle: bool,
    bstarts_vec: &[usize],
    (first_blk, last_blk, base_file_off, comp_len): (usize, usize, usize, usize),
    plan: &ChunkExtractPlan,
    dst: &mut [u8],
    scratch: &mut DecodeScratch,
) -> Result<bool, ObservationError> {
    let nblocks = bstarts_vec.len();
    let leftover = hdr.nbytes % hdr.blocksize;
    let dont_split = (hdr.flags & BLOSC_DONT_SPLIT) != 0;
    let DecodeScratch {
        compressed,
        block_buf,
        unshuffle_buf,
        zstd_dctx,
        ..
    } = scratch;
    let comp_slice = &compressed[..comp_len];

    for (j, &bstart) in bstarts_vec
        .iter()
        .enumerate()
        .take(last_blk)
        .skip(first_blk)
    {
        let b_start = j * hdr.blocksize;
        let leftoverblock = j == nblocks - 1 && leftover > 0;
        let bsize = if leftoverblock {
            leftover
        } else {
            hdr.blocksize
        };
        let b_end = b_start + bsize;
        if !plan.overlaps(b_start, b_end) {
            continue;
        }
        let nsplits = if !dont_split
            && hdr.typesize <= BLOSC_MAX_SPLITS
            && (bsize / hdr.typesize) >= BLOSC_MIN_BUFFERSIZE
            && !leftoverblock
        {
            hdr.typesize
        } else {
            1
        };
        if !bsize.is_multiple_of(nsplits) {
            return Ok(false);
        }
        let neblock = bsize / nsplits;
        let Some(mut pos) = bstart.checked_sub(base_file_off) else {
            return Ok(false);
        };

        if doshuffle {
            let tmp = DecodeScratch::ensure_buf(block_buf, bsize);
            for s in 0..nsplits {
                let Some(split_src) = next_blosc_split(comp_slice, &mut pos) else {
                    return Ok(false);
                };
                let dst_part = &mut tmp[s * neblock..(s + 1) * neblock];
                if !decompress_split(compformat, split_src, dst_part, zstd_dctx) {
                    return Ok(false);
                }
            }
            if let ChunkExtractPlan::Contiguous {
                src_start,
                src_end,
                dst_base,
            } = *plan
                && b_start >= src_start
                && b_end <= src_end
            {
                let d = dst_base + (b_start - src_start);
                byte_unshuffle(tmp, &mut dst[d..d + bsize], hdr.typesize);
            } else {
                let unshuf = DecodeScratch::ensure_buf(unshuffle_buf, bsize);
                byte_unshuffle(tmp, unshuf, hdr.typesize);
                plan.extract_interval(unshuf, b_start, dst);
            }
        } else {
            for s in 0..nsplits {
                let Some(split_src) = next_blosc_split(comp_slice, &mut pos) else {
                    return Ok(false);
                };
                let s_start = b_start + s * neblock;
                let s_end = s_start + neblock;
                if !plan.overlaps(s_start, s_end) {
                    continue;
                }
                if split_src.len() == neblock {
                    plan.extract_interval(split_src, s_start, dst);
                } else if let ChunkExtractPlan::Contiguous {
                    src_start,
                    src_end,
                    dst_base,
                } = *plan
                    && s_start >= src_start
                    && s_end <= src_end
                {
                    let d = dst_base + (s_start - src_start);
                    if !decompress_split(compformat, split_src, &mut dst[d..d + neblock], zstd_dctx)
                    {
                        return Ok(false);
                    }
                } else {
                    let tmp = DecodeScratch::ensure_buf(block_buf, neblock);
                    if !decompress_split(compformat, split_src, tmp, zstd_dctx) {
                        return Ok(false);
                    }
                    plan.extract_interval(tmp, s_start, dst);
                }
            }
        }
    }
    Ok(true)
}

/// Stream-decode a direct `zstd`-compressed chunk file into `dst` according to `plan`.
pub(super) fn decode_zstd_file(
    file: &File,
    file_size: u64,
    expected_nbytes: usize,
    plan: &ChunkExtractPlan,
    dst: &mut [u8],
    scratch: &mut DecodeScratch,
) -> Result<bool, ObservationError> {
    let Ok(comp_len) = usize::try_from(file_size) else {
        return Ok(false);
    };
    let (active_start, active_end) = plan.active_range();
    if active_start >= active_end {
        return Ok(true);
    }
    let max_comp = expected_nbytes
        .saturating_add(expected_nbytes / 128)
        .saturating_add(4096);
    if comp_len == 0 || comp_len > max_comp {
        return Ok(false);
    }
    let comp = DecodeScratch::ensure_buf(&mut scratch.compressed, comp_len);
    read_exact_at_file(file, 0, comp)?;

    // Whole-chunk contiguous read: decompress directly into `dst` with zero staging copy.
    if let ChunkExtractPlan::Contiguous {
        src_start: 0,
        src_end,
        dst_base,
    } = *plan
        && src_end == expected_nbytes
    {
        let comp_slice = &scratch.compressed[..comp_len];
        let dctx = scratch
            .zstd_dctx
            .get_or_insert_with(zstd_safe::DCtx::create);
        return Ok(
            dctx.decompress(&mut dst[dst_base..dst_base + expected_nbytes], comp_slice)
                == Ok(expected_nbytes),
        );
    }

    // Streaming extraction through a reusable 128 KiB L2-hot output window.
    let DecodeScratch {
        compressed,
        block_buf,
        zstd_dctx,
        ..
    } = scratch;
    let comp_slice = &compressed[..comp_len];
    let Ok(frame_size) = zstd_safe::find_frame_compressed_size(comp_slice) else {
        return Ok(false);
    };
    let single_frame = frame_size == comp_len;
    if single_frame
        && let Ok(Some(content_size)) = zstd_safe::get_frame_content_size(comp_slice)
        && content_size != expected_nbytes as u64
    {
        return Ok(false);
    }
    // RFC 8878 §3.1.1.1.1: Frame_Header_Descriptor bit 2 enables the 32-bit content checksum;
    // never stop early when a checksum is present so libzstd verifies it at frame end.
    let has_checksum = comp_slice.len() >= 5
        && comp_slice[..4] == [0x28, 0xB5, 0x2F, 0xFD]
        && (comp_slice[4] & 0x04) != 0;
    let allow_early_stop = single_frame && !has_checksum && active_end < expected_nbytes;

    let dctx = zstd_dctx.get_or_insert_with(zstd_safe::DCtx::create);
    if dctx.reset(zstd_safe::ResetDirective::SessionOnly).is_err() {
        return Ok(false);
    }
    let out_window = DecodeScratch::ensure_buf(block_buf, ZSTD_STREAM_OUT_BYTES);
    let mut in_buf = zstd_safe::InBuffer::around(comp_slice);
    let mut produced = 0usize;
    loop {
        let prev_pos = in_buf.pos;
        let mut out_buf = zstd_safe::OutBuffer::around(&mut out_window[..]);
        let Ok(hint) = dctx.decompress_stream(&mut out_buf, &mut in_buf) else {
            return Ok(false);
        };
        let written = out_buf.pos();
        if written > 0 {
            let Some(next_produced) = produced.checked_add(written) else {
                return Ok(false);
            };
            if next_produced > expected_nbytes {
                return Ok(false);
            }
            plan.extract_interval(&out_window[..written], produced, dst);
            produced = next_produced;
        }
        if hint == 0 && in_buf.pos == comp_len {
            return Ok(produced == expected_nbytes);
        }
        if allow_early_stop && produced >= active_end {
            return Ok(true);
        }
        if written == 0 && in_buf.pos == prev_pos {
            return Ok(false);
        }
    }
}

/// Attempt to stream-decode one chunk of `array` directly into `destination` without
/// allocating a full uncompressed chunk copy.
///
/// Returns `Ok(true)` if the chunk was completely decoded (or fill-valued when absent),
/// or `Ok(false)` if the caller should fall back to `zarrs`.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_stream_decode_chunk<S: ?Sized>(
    array: &Array<S>,
    open_object: impl FnOnce(&StoreKey) -> Result<Option<(File, u64)>, ObservationError>,
    chunk_indices: &[u64],
    phys_shape: &[usize],
    rel_start: &[usize],
    copy_shape: &[usize],
    destination: &mut [u8],
    dst_shape: &[usize],
    dst_off: &[usize],
    element_bytes: usize,
    scratch: &mut DecodeScratch,
) -> Result<bool, ObservationError> {
    let codec = classify_array_codec(array, element_bytes);
    if matches!(codec, FastCodec::Fallback) {
        scratch.clear();
        return Ok(false);
    }
    let plan = ChunkExtractPlan::build(
        phys_shape,
        rel_start,
        copy_shape,
        dst_shape,
        dst_off,
        element_bytes,
    );
    let Some(expected_nbytes) = checked_byte_len(phys_shape, element_bytes) else {
        scratch.clear();
        return Ok(false);
    };
    if plan.is_none() && !matches!(codec, FastCodec::Uncompressed) {
        // zarrs owns the fallback buffers. Release any previous streaming
        // job's retained storage before starting this job on the same lane.
        scratch.clear();
        return Ok(false);
    }
    scratch.prepare_for(codec);
    let key = array.chunk_key(chunk_indices);
    let Some((file, file_size)) = open_object(&key)? else {
        fill_nd_slice(
            array.fill_value().as_ne_bytes(),
            (destination, dst_shape, dst_off),
            copy_shape,
        )?;
        return Ok(true);
    };
    let handled = match (codec, plan) {
        (FastCodec::Uncompressed, plan) => {
            if file_size != expected_nbytes as u64 {
                Ok(false)
            } else if let Some(plan) = plan {
                read_raw_payload(&file, 0, &plan, destination, scratch).map(|()| true)
            } else if let (Some(src), Some(dst)) = (
                flat_byte_offset(phys_shape, rel_start, element_bytes),
                flat_byte_offset(dst_shape, dst_off, element_bytes),
            ) {
                read_raw_region(
                    &file,
                    (src, phys_shape),
                    (&mut destination[dst..], dst_shape),
                    copy_shape,
                    element_bytes,
                    scratch,
                )
                .map(|()| true)
            } else {
                Ok(false)
            }
        }
        (FastCodec::Blosc(meta), Some(plan)) => decode_blosc_file(
            &file,
            file_size,
            expected_nbytes,
            meta,
            &plan,
            destination,
            scratch,
        ),
        (FastCodec::Zstd, Some(plan)) => decode_zstd_file(
            &file,
            file_size,
            expected_nbytes,
            &plan,
            destination,
            scratch,
        ),
        _ => Ok(false),
    }?;
    if !handled {
        scratch.clear();
    }
    Ok(handled)
}

#[cfg(test)]
impl DecodeScratch {
    pub(super) fn retained_bytes(&self) -> usize {
        self.compressed.capacity() + self.block_buf.capacity() + self.unshuffle_buf.capacity()
    }
}
