// SPDX-License-Identifier: LGPL-3.0-or-later
//! Field-ordered per-channel cube density weighting and spillable weight storage
//! (#1085): grids and weighs one field's cube density at a time, stores each
//! selected `(row, native channel)` `f32` imaging weight, and releases the
//! density grid before any major-cycle pass allocates its planes.

use std::fs::File;
use std::io::{self, Write};
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
use std::mem::size_of;
use std::ops::Range;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
#[cfg(not(unix))]
use std::sync::{Mutex, PoisonError};

use casa_imaging_operator::{
    BandwidthTaper, CubeWeightEvaluator, DensityCellRule, DensityFieldKeys, DensityGrid,
    DensityGridShape, MeasurementOperator, SampleBuffer, SpectralResampler, Taper,
    WeightingGeneration,
};

use super::stream::stream_blocks;
use super::wave::chunks as wave_chunks;
use super::{
    BlockShape, BoundedSource, CHUNK_PLACEMENTS, Cancel, DENSITY_CHUNKS_PER_WORKER, NativeBlock,
    PassError, PlaneRange, SampleContent, WorkerTeam, chunk_ranges, chunk_rows, slices,
};

/// Stack buffer size in bytes (and `f32` count) for heap-free spilled weight I/O.
const IO_STACK_BYTES: usize = 64 << 10;
const IO_STACK_FLOATS: usize = IO_STACK_BYTES / size_of::<f32>();

/// Density weighting formula evaluated over each field's cube density grid
/// ([`run_per_field_cube_weight_pass`]).
#[derive(Clone, Debug, PartialEq)]
pub enum CubeDensityRule {
    /// Uniform weighting (`w / D`), optionally tapered.
    Uniform {
        /// Optional Gaussian uv taper.
        taper: Option<Taper>,
    },
    /// Normalized or bandwidth-tapered Briggs weighting (`w / (D·f² + 1)`),
    /// optionally tapered.
    Briggs {
        /// Robustness in `[-2, 2]`.
        robust: f64,
        /// Optional CASA `briggsbwtaper` factor.
        bandwidth: Option<BandwidthTaper>,
        /// Optional Gaussian uv taper.
        taper: Option<Taper>,
    },
    /// Absolute Briggs weighting (`w / (D·robust² + 2·noise²)`), optionally
    /// tapered.
    BriggsAbsolute {
        /// Robustness in `[-2, 2]`.
        robust: f64,
        /// Expected visibility noise in Jy.
        noise_jy: f64,
        /// Optional Gaussian uv taper.
        taper: Option<Taper>,
    },
}

impl CubeDensityRule {
    /// Validate rule parameters before reading any visibilities.
    pub fn validate(&self) -> Result<(), casa_imaging_operator::OperatorError> {
        match *self {
            Self::Uniform { .. } => Ok(()),
            Self::Briggs { robust, .. } => {
                if !robust.is_finite() {
                    return Err(casa_imaging_operator::OperatorError::Weighting {
                        reason: "robustness is not finite",
                    });
                }
                Ok(())
            }
            Self::BriggsAbsolute {
                robust, noise_jy, ..
            } => {
                if !(robust.is_finite() && noise_jy.is_finite()) {
                    return Err(casa_imaging_operator::OperatorError::Weighting {
                        reason: "absolute Briggs robustness and noise must be finite",
                    });
                }
                let f2 = (robust * robust) as f32;
                let d2 = (2.0 * noise_jy * noise_jy) as f32;
                if d2 == 0.0 && f2 == 0.0 {
                    return Err(casa_imaging_operator::OperatorError::Weighting {
                        reason: "absolute Briggs with robust and noise both zero divides by zero",
                    });
                }
                Ok(())
            }
        }
    }

    fn weighting(
        &self,
        grid: DensityGrid,
        workers: usize,
    ) -> Result<WeightingGeneration, casa_imaging_operator::OperatorError> {
        match *self {
            Self::Uniform { taper } => WeightingGeneration::density(grid, None, None, taper),
            Self::Briggs {
                robust,
                bandwidth,
                taper,
            } => {
                WeightingGeneration::density_parallel(grid, Some(robust), bandwidth, taper, workers)
            }
            Self::BriggsAbsolute {
                robust,
                noise_jy,
                taper,
            } => WeightingGeneration::absolute_density(grid, robust, noise_jy, taper),
        }
    }
}

/// Where [`CubeWeightStore`] keeps its per-(row, native channel) `f32`
/// imaging weights.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CubeWeightBacking {
    /// Keep every weight in a preallocated heap `Vec<f32>`.
    InMemory,
    /// Spill every weight to an unlinked temporary file inside this directory.
    Spilled(PathBuf),
}

#[derive(Clone, Copy, Debug, Default)]
struct Segment {
    offset: u64,
    rows: u64,
}

enum Backing {
    InMemory(Vec<f32>),
    #[cfg(unix)]
    Spilled(File),
    #[cfg(not(unix))]
    Spilled(Mutex<File>),
}

#[cfg(unix)]
type SpilledReader<'a> = &'a File;
#[cfg(not(unix))]
type SpilledReader<'a> = std::sync::MutexGuard<'a, File>;

impl std::fmt::Debug for Backing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InMemory(values) => f.debug_tuple("InMemory").field(&values.len()).finish(),
            Self::Spilled(_) => f.write_str("Spilled(<file>)"),
        }
    }
}

/// How a [`NativeBlock`]'s `channel_indices()` map into a partition's stored
/// channel list inside [`CubeWeightStore`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum BlockChannelMapping {
    #[default]
    Empty,
    /// Block channels match `partition_channels[start..start + block_channels]`.
    Contiguous(usize),
    /// Block channels are mapped per ordinal via `channel_map` (`usize::MAX`
    /// indicates a channel absent from the partition's stored weights).
    Gathered,
}

/// Per-(row, native channel) `f32` imaging weights produced for a per-field
/// cube density run and read by every subsequent major-cycle pass (#1085).
#[derive(Debug)]
pub struct CubeWeightStore {
    fields: DensityFieldKeys,
    partition_count: usize,
    partitions: Vec<Vec<u32>>,
    segments: Vec<Segment>,
    zero_row: Vec<f32>,
    max_entries: usize,
    total_entries: u64,
    backing: Backing,
}

impl CubeWeightStore {
    fn new(
        fields: DensityFieldKeys,
        partition_count: usize,
        max_channels: usize,
        max_entries: usize,
        backing: CubeWeightBacking,
    ) -> io::Result<Self> {
        let partition_count = partition_count.max(1);
        let partitions = (0..partition_count)
            .map(|_| Vec::with_capacity(max_channels))
            .collect();
        let segments = vec![Segment::default(); fields.count() * partition_count];
        let zero_row = vec![0.0_f32; max_channels];
        let backing = match backing {
            CubeWeightBacking::InMemory => Backing::InMemory(Vec::with_capacity(max_entries)),
            CubeWeightBacking::Spilled(dir) => {
                let needed = (max_entries as u64) * size_of::<f32>() as u64;
                let available = fs2::available_space(&dir)?;
                if available < needed {
                    return Err(io::Error::new(
                        io::ErrorKind::StorageFull,
                        format!(
                            "spilled cube weights need {needed} bytes but {} has {available} free",
                            dir.display()
                        ),
                    ));
                }
                let file = tempfile::tempfile_in(&dir)?;
                #[cfg(unix)]
                {
                    Backing::Spilled(file)
                }
                #[cfg(not(unix))]
                {
                    Backing::Spilled(Mutex::new(file))
                }
            }
        };
        Ok(Self {
            fields,
            partition_count,
            partitions,
            segments,
            zero_row,
            max_entries,
            total_entries: 0,
            backing,
        })
    }

    /// Bytes held resident by a [`CubeWeightStore`] with these bounds.
    #[must_use]
    pub const fn retained_bytes_for(
        in_memory: bool,
        max_entries: usize,
        fields: usize,
        partitions: usize,
        max_channels: usize,
    ) -> u64 {
        let partitions = if partitions == 0 { 1 } else { partitions };
        let payload = if in_memory {
            max_entries * size_of::<f32>()
        } else {
            0
        };
        let meta = partitions * (size_of::<Vec<u32>>() + max_channels * size_of::<u32>())
            + fields * partitions * size_of::<Segment>()
            + max_channels * size_of::<f32>();
        (payload + meta) as u64
    }

    /// Transient per-wave heap bytes needed to read from a store of backing
    /// kind `spilled` for blocks of shape `block` across `workers`.
    #[must_use]
    pub const fn wave_bytes_for(spilled: bool, block: BlockShape, workers: usize) -> u64 {
        let channels = block.channels();
        let map_bytes = channels * size_of::<usize>();
        let weight_bytes = if spilled {
            block.rows * channels * size_of::<f32>()
        } else {
            wave_chunks(workers) * channels * size_of::<f32>()
        };
        (map_bytes + weight_bytes) as u64
    }

    /// Whether this store spills weights to disk rather than holding them in
    /// RAM.
    #[must_use]
    pub const fn is_spilled(&self) -> bool {
        matches!(self.backing, Backing::Spilled(_))
    }

    /// Retained heap bytes held by this store.
    #[must_use]
    pub fn retained_bytes(&self) -> u64 {
        Self::retained_bytes_for(
            !self.is_spilled(),
            self.max_entries,
            self.fields.count(),
            self.partition_count,
            self.zero_row.len(),
        )
    }

    /// Transient wave bytes required by a wave reading this store.
    #[must_use]
    pub const fn wave_bytes(&self, block: BlockShape, workers: usize) -> u64 {
        Self::wave_bytes_for(self.is_spilled(), block, workers)
    }

    /// Build channel index mapping for `block` against its partition's stored
    /// channel order without allocating if `channel_map` is already sized.
    pub(super) fn prepare_block_mapping(
        &self,
        block: &NativeBlock,
        channel_map: &mut Vec<usize>,
    ) -> BlockChannelMapping {
        channel_map.clear();
        let block_channels = block.channel_indices();
        if block_channels.is_empty() {
            return BlockChannelMapping::Empty;
        }
        let partition = block.partition() as usize;
        let Some(stored) = self.partitions.get(partition) else {
            channel_map.resize(block_channels.len(), usize::MAX);
            return BlockChannelMapping::Gathered;
        };
        if let Some(start) = stored
            .windows(block_channels.len())
            .position(|window| window == block_channels)
        {
            return BlockChannelMapping::Contiguous(start);
        }
        for channel in block_channels {
            channel_map.push(stored.binary_search(channel).unwrap_or(usize::MAX));
        }
        BlockChannelMapping::Gathered
    }

    /// Read all rows' weights for a block from a spilled store into `out`
    /// (`block.len() * block.channels()` floats).
    pub(super) fn load_spilled_block(
        &self,
        block: &NativeBlock,
        mapping: BlockChannelMapping,
        channel_map: &[usize],
        out: &mut [f32],
    ) -> io::Result<()> {
        let block_channels = block.channels();
        let rows = block.len();
        debug_assert!(out.len() >= rows * block_channels);
        if rows == 0 || block_channels == 0 || mapping == BlockChannelMapping::Empty {
            out[..rows * block_channels].fill(0.0);
            return Ok(());
        }
        let Backing::Spilled(file) = &self.backing else {
            return Ok(());
        };
        let partition = block.partition() as usize;
        let stride = self.partitions.get(partition).map_or(0, Vec::len);
        if partition >= self.partition_count || stride == 0 {
            out[..rows * block_channels].fill(0.0);
            return Ok(());
        }
        #[cfg(unix)]
        let mut guard: SpilledReader<'_> = file;
        #[cfg(not(unix))]
        let mut guard: SpilledReader<'_> = file.lock().unwrap_or_else(PoisonError::into_inner);
        let mut buf = [0_u8; IO_STACK_BYTES];
        let mut idx = 0;
        while idx < rows {
            let header = block.header(idx);
            let Some(field_idx) = self.fields.index_of(header.context.field) else {
                out[idx * block_channels..(idx + 1) * block_channels].fill(0.0);
                idx += 1;
                continue;
            };
            let seg = self.segments[field_idx as usize * self.partition_count + partition];
            if header.field_row >= seg.rows {
                out[idx * block_channels..(idx + 1) * block_channels].fill(0.0);
                idx += 1;
                continue;
            }
            let start_field_row = header.field_row;
            let field = header.context.field;
            let mut end = idx + 1;
            while end < rows {
                let next = block.header(end);
                let expected = start_field_row + (end - idx) as u64;
                if next.context.field != field
                    || next.field_row != expected
                    || next.field_row >= seg.rows
                {
                    break;
                }
                end += 1;
            }
            let run_rows = end - idx;
            let first_elem = seg.offset + start_field_row * stride as u64;
            match mapping {
                BlockChannelMapping::Empty => {
                    out[idx * block_channels..end * block_channels].fill(0.0);
                }
                BlockChannelMapping::Contiguous(0) if block_channels == stride => {
                    read_f32_contiguous(
                        &mut guard,
                        first_elem,
                        &mut out[idx * block_channels..end * block_channels],
                        &mut buf,
                    )?;
                }
                BlockChannelMapping::Contiguous(ch_start) if stride <= IO_STACK_FLOATS => {
                    let batch_rows = IO_STACK_FLOATS / stride;
                    let mut done = 0;
                    while done < run_rows {
                        let count = (run_rows - done).min(batch_rows);
                        read_f32_bytes(
                            &mut guard,
                            first_elem + (done * stride) as u64,
                            count * stride,
                            &mut buf,
                        )?;
                        for r in 0..count {
                            let row_byte_base = r * stride * 4;
                            let dst = &mut out[(idx + done + r) * block_channels
                                ..(idx + done + r + 1) * block_channels];
                            for (c, slot) in dst.iter_mut().enumerate() {
                                let b = row_byte_base + (ch_start + c) * 4;
                                *slot =
                                    f32::from_ne_bytes(buf[b..b + 4].try_into().expect("4 bytes"));
                            }
                        }
                        done += count;
                    }
                }
                BlockChannelMapping::Contiguous(ch_start) => {
                    for r in 0..run_rows {
                        read_f32_contiguous(
                            &mut guard,
                            first_elem + (r * stride + ch_start) as u64,
                            &mut out[(idx + r) * block_channels..(idx + r + 1) * block_channels],
                            &mut buf,
                        )?;
                    }
                }
                BlockChannelMapping::Gathered if stride <= IO_STACK_FLOATS => {
                    let batch_rows = IO_STACK_FLOATS / stride;
                    let mut done = 0;
                    while done < run_rows {
                        let count = (run_rows - done).min(batch_rows);
                        read_f32_bytes(
                            &mut guard,
                            first_elem + (done * stride) as u64,
                            count * stride,
                            &mut buf,
                        )?;
                        for r in 0..count {
                            let row_byte_base = r * stride * 4;
                            let dst = &mut out[(idx + done + r) * block_channels
                                ..(idx + done + r + 1) * block_channels];
                            for (&mapped, slot) in channel_map.iter().zip(dst.iter_mut()) {
                                *slot = if mapped < stride {
                                    let b = row_byte_base + mapped * 4;
                                    f32::from_ne_bytes(buf[b..b + 4].try_into().expect("4 bytes"))
                                } else {
                                    0.0
                                };
                            }
                        }
                        done += count;
                    }
                }
                BlockChannelMapping::Gathered => {
                    for r in 0..run_rows {
                        let row_offset = first_elem + (r * stride) as u64;
                        let dst =
                            &mut out[(idx + r) * block_channels..(idx + r + 1) * block_channels];
                        for (&mapped, slot) in channel_map.iter().zip(dst.iter_mut()) {
                            if mapped < stride {
                                let mut one = [0.0_f32; 1];
                                read_f32_contiguous(
                                    &mut guard,
                                    row_offset + mapped as u64,
                                    &mut one,
                                    &mut buf,
                                )?;
                                *slot = one[0];
                            } else {
                                *slot = 0.0;
                            }
                        }
                    }
                }
            }
            idx = end;
        }
        Ok(())
    }

    /// Borrow or gather one row's stored weights from an in-memory store.
    pub(super) fn row_in_memory<'a>(
        &'a self,
        (partition, field, field_row): (u32, u32, u64),
        mapping: BlockChannelMapping,
        channel_map: &[usize],
        block_channels: usize,
        scratch: &'a mut [f32],
    ) -> &'a [f32] {
        let zeros = || &self.zero_row[..block_channels];
        let Backing::InMemory(values) = &self.backing else {
            return zeros();
        };
        let partition = partition as usize;
        let Some(field_idx) = self.fields.index_of(field) else {
            return zeros();
        };
        if partition >= self.partition_count {
            return zeros();
        }
        let stride = self.partitions[partition].len();
        if stride == 0 {
            return zeros();
        }
        let seg = self.segments[field_idx as usize * self.partition_count + partition];
        if field_row >= seg.rows {
            return zeros();
        }
        let base = (seg.offset + field_row * stride as u64) as usize;
        let stored_row = &values[base..base + stride];
        match mapping {
            BlockChannelMapping::Empty => zeros(),
            BlockChannelMapping::Contiguous(ch_start) => {
                &stored_row[ch_start..ch_start + block_channels]
            }
            BlockChannelMapping::Gathered => {
                for (&mapped, slot) in channel_map.iter().zip(scratch[..block_channels].iter_mut())
                {
                    *slot = stored_row.get(mapped).copied().unwrap_or(0.0);
                }
                &scratch[..block_channels]
            }
        }
    }
}

fn read_f32_bytes(
    file: &mut SpilledReader<'_>,
    elem_offset: u64,
    floats: usize,
    buf: &mut [u8; IO_STACK_BYTES],
) -> io::Result<()> {
    let byte_offset = elem_offset * size_of::<f32>() as u64;
    let dst = &mut buf[..floats * size_of::<f32>()];
    #[cfg(unix)]
    {
        file.read_exact_at(dst, byte_offset)
    }
    #[cfg(not(unix))]
    {
        file.seek(SeekFrom::Start(byte_offset))?;
        file.read_exact(dst)
    }
}

fn read_f32_contiguous(
    file: &mut SpilledReader<'_>,
    elem_offset: u64,
    out: &mut [f32],
    buf: &mut [u8; IO_STACK_BYTES],
) -> io::Result<()> {
    #[cfg(not(unix))]
    file.seek(SeekFrom::Start(elem_offset * size_of::<f32>() as u64))?;
    let mut pos = 0;
    while pos < out.len() {
        let count = (out.len() - pos).min(IO_STACK_FLOATS);
        let bytes = count * size_of::<f32>();
        #[cfg(unix)]
        file.read_exact_at(
            &mut buf[..bytes],
            (elem_offset + pos as u64) * size_of::<f32>() as u64,
        )?;
        #[cfg(not(unix))]
        file.read_exact(&mut buf[..bytes])?;
        for (i, slot) in out[pos..pos + count].iter_mut().enumerate() {
            let b = i * size_of::<f32>();
            *slot = f32::from_ne_bytes(buf[b..b + 4].try_into().expect("4 bytes"));
        }
        pos += count;
    }
    Ok(())
}

/// Bytes held by [`run_per_field_cube_weight_pass`] as `(pass_peak_bytes,
/// retained_store_bytes)`: one single-field [`DensityGrid`], its density chunk
/// buffers, one field's Briggs factors, the evaluation chunk buffers, and the
/// resulting [`CubeWeightStore`] (minus `source_block_bytes`).
#[must_use]
pub fn per_field_cube_weight_pass_bytes(
    resampler: &SpectralResampler,
    shape: &DensityGridShape,
    block: BlockShape,
    workers: usize,
    in_memory: bool,
    max_entries: usize,
    partition_count: usize,
) -> (u64, u64) {
    let single = shape.single_field();
    let fields = shape.fields.as_ref().map_or(1, DensityFieldKeys::count);
    let partition_count = partition_count.max(1);
    let max_channels = block.channels();
    let count = workers * DENSITY_CHUNKS_PER_WORKER;
    let density_pass = super::density_pass_bytes(resampler, &single, block, workers);
    let robust_f2 = (single.planes * size_of::<f64>()) as u64;
    let eval_rows = block.rows.div_ceil(count.max(1)).max(1);
    let eval_scratch = (count
        * (eval_rows * max_channels * size_of::<f32>()
            + size_of::<EvalChunk>()
            + size_of::<Result<(), PassError>>())
        + max_channels * (size_of::<usize>() + size_of::<f32>())) as u64;
    let store = CubeWeightStore::retained_bytes_for(
        in_memory,
        max_entries,
        fields,
        partition_count,
        max_channels,
    );
    let pass_peak = density_pass + robust_f2 + eval_scratch + store;
    (pass_peak, store)
}

struct EvalChunk {
    rows: Range<usize>,
    weights: Vec<f32>,
}

struct AppendState<'a> {
    store: &'a mut CubeWeightStore,
    last_segment: Option<usize>,
    scatter_row: &'a mut [f32],
    channel_map: &'a mut Vec<usize>,
}

/// Accumulate each selected field's cube density one field at a time, evaluate
/// its per-(row, native channel) `f32` imaging weights into a
/// [`CubeWeightStore`], and release the single-field density grid (#1085).
#[allow(
    clippy::too_many_arguments,
    reason = "pass entrypoint combines operator, density rule, backing budget and stream team"
)]
pub fn run_per_field_cube_weight_pass(
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    shape: DensityGridShape,
    rule: &CubeDensityRule,
    backing: CubeWeightBacking,
    max_entries: usize,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<CubeWeightStore, PassError> {
    rule.validate()?;
    if shape.rule != DensityCellRule::Cube {
        return Err(casa_imaging_operator::OperatorError::Weighting {
            reason: "field-ordered cube weight pass requires DensityCellRule::Cube",
        }
        .into());
    }
    let Some(fields) = shape.fields.clone() else {
        return Err(casa_imaging_operator::OperatorError::Weighting {
            reason: "field-ordered cube weight pass requires DensityFieldKeys",
        }
        .into());
    };
    let single_shape = shape.single_field();
    let evaluator = resampler.cube_weight_evaluator(single_shape.padding)?;
    let partition_count = source.partition_count().max(1);
    let maximum = source.maximum_block();
    let max_channels = maximum.channels();
    let mut store = CubeWeightStore::new(
        fields.clone(),
        partition_count,
        max_channels,
        max_entries,
        backing,
    )?;
    for (p, slots) in store
        .partitions
        .iter_mut()
        .enumerate()
        .take(partition_count)
    {
        if let Some(channels) = source.partition_channels(p as u32) {
            slots.extend_from_slice(channels);
        }
    }
    let mut single_grid = DensityGrid::new(single_shape.clone());
    let count = team.workers() * DENSITY_CHUNKS_PER_WORKER;
    let density_row = resampler.density_samples_per_row(&single_shape, maximum.spectrum);
    let density_rows_per_chunk = chunk_rows(density_row, maximum.rows, count, CHUNK_PLACEMENTS);
    let density_placements = density_rows_per_chunk * density_row;
    let mut density_chunks = (0..count)
        .map(|_| (0..0, SampleBuffer::with_capacity(1, density_placements)))
        .collect::<Vec<_>>();
    let eval_rows = maximum.rows.div_ceil(count.max(1)).max(1);
    let mut eval_chunks = (0..count)
        .map(|_| EvalChunk {
            rows: 0..0,
            weights: vec![0.0_f32; eval_rows * max_channels],
        })
        .collect::<Vec<_>>();
    let mut scatter_row = vec![0.0_f32; max_channels];
    let mut channel_map = Vec::with_capacity(max_channels);
    let planes = PlaneRange::new(0, operator.basis().planes());
    let mut last_segment = None;
    for (field_idx, field_key) in fields.keys().iter().copied().enumerate() {
        single_grid.clear();
        source
            .begin_for_field(planes, false, SampleContent::FlagsAndWeights, field_key)
            .map_err(PassError::Source)?;
        accumulate_field_density(
            (operator, resampler, &single_shape, field_key),
            (density_rows_per_chunk, density_placements),
            (&mut single_grid, &mut density_chunks),
            source,
            team,
            cancel,
        )?;
        let weighting = rule.weighting(single_grid, team.workers())?;
        source
            .begin_for_field(planes, false, SampleContent::FlagsAndWeights, field_key)
            .map_err(PassError::Source)?;
        let mut append = AppendState {
            store: &mut store,
            last_segment,
            scatter_row: &mut scatter_row,
            channel_map: &mut channel_map,
        };
        evaluate_field_weights(
            (operator, resampler, &evaluator, &weighting),
            (field_idx, field_key),
            &mut eval_chunks,
            &mut append,
            source,
            team,
            cancel,
        )?;
        last_segment = append.last_segment;
        single_grid = weighting
            .into_density_grid()
            .expect("weighting holds the field density grid");
    }
    if let Backing::Spilled(file) = &mut store.backing {
        #[cfg(unix)]
        file.flush()?;
        #[cfg(not(unix))]
        file.get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .flush()?;
    }
    Ok(store)
}

fn accumulate_field_density(
    (operator, resampler, single_shape, field_key): (
        &MeasurementOperator,
        &SpectralResampler,
        &DensityGridShape,
        u32,
    ),
    (rows_per_chunk, placements): (usize, usize),
    (single_grid, chunks): (&mut DensityGrid, &mut Vec<(Range<usize>, SampleBuffer)>),
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<(), PassError> {
    let count = chunks.len();
    stream_blocks(source, cancel, false, Some(team), |block| {
        for slice in slices(block.len(), count, rows_per_chunk) {
            let mut used = 0;
            for ((range, _), rows) in chunks.iter_mut().zip(chunk_ranges(slice, count)) {
                *range = rows;
                used += 1;
            }
            team.for_each_mut(&mut chunks[..used], |_, (range, buffer)| {
                buffer.clear();
                for row_idx in range.clone() {
                    if block.header(row_idx).context.field != field_key {
                        continue;
                    }
                    resampler.place_density(
                        operator,
                        &block.row(0, row_idx),
                        single_shape,
                        buffer,
                    )?;
                }
                debug_assert!(
                    buffer.capacity_bytes() == SampleBuffer::bytes(1, placements),
                    "a density chunk places within the placements it was allocated for"
                );
                Ok::<_, PassError>(())
            })?;
            for (_, buffer) in &chunks[..used] {
                single_grid.accumulate(&buffer.block());
            }
        }
        Ok(())
    })?;
    Ok(())
}

fn evaluate_field_weights(
    (operator, resampler, evaluator, weighting): (
        &MeasurementOperator,
        &SpectralResampler,
        &CubeWeightEvaluator,
        &WeightingGeneration,
    ),
    (field_idx, field_key): (usize, u32),
    eval_chunks: &mut [EvalChunk],
    append: &mut AppendState<'_>,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<(), PassError> {
    let count = eval_chunks.len();
    stream_blocks(source, cancel, false, Some(team), |block| {
        let rows = block.len();
        let channels = block.channels();
        if rows == 0 || channels == 0 {
            return Ok(());
        }
        let mut used = 0;
        for (chunk, range) in eval_chunks.iter_mut().zip(chunk_ranges(0..rows, count)) {
            chunk.rows = range;
            used += 1;
        }
        team.for_each_mut(&mut eval_chunks[..used], |_, chunk| {
            let start = chunk.rows.start;
            for row_idx in chunk.rows.clone() {
                let local = row_idx - start;
                let dst = &mut chunk.weights[local * channels..(local + 1) * channels];
                if block.header(row_idx).context.field != field_key {
                    continue;
                }
                evaluator.evaluate_row(
                    resampler,
                    operator,
                    weighting,
                    &block.row(0, row_idx),
                    dst,
                )?;
            }
            Ok::<_, PassError>(())
        })?;
        append_evaluated_block(block, field_idx, field_key, &eval_chunks[..used], append)
    })?;
    Ok(())
}

fn append_evaluated_block(
    block: &NativeBlock,
    field_idx: usize,
    field_key: u32,
    chunks: &[EvalChunk],
    append: &mut AppendState<'_>,
) -> Result<(), PassError> {
    let partition = block.partition() as usize;
    if partition >= append.store.partition_count {
        return Err(PassError::Source("block partition out of bounds".into()));
    }
    let stored_channels = &mut append.store.partitions[partition];
    if stored_channels.is_empty() {
        stored_channels.extend_from_slice(block.channel_indices());
    }
    let stride = stored_channels.len();
    let block_channels = block.channel_indices();
    let seg_index = field_idx * append.store.partition_count + partition;
    let seg = &mut append.store.segments[seg_index];
    if seg.rows == 0 {
        seg.offset = append.store.total_entries;
    } else if append.last_segment != Some(seg_index) {
        return Err(PassError::Source(
            "partitions interleaved during field-ordered cube weighting".into(),
        ));
    }
    append.last_segment = Some(seg_index);
    let direct = block_channels == stored_channels.as_slice();
    if !direct {
        append.channel_map.clear();
        for ch in block_channels {
            let pos = stored_channels
                .binary_search(ch)
                .map_err(|_| PassError::Source("block channel missing from partition".into()))?;
            append.channel_map.push(pos);
        }
    }
    let mut stack_buf = [0_u8; IO_STACK_BYTES];
    let mut stack_pos = 0;
    let (mut in_memory_vec, mut file_guard) = match &mut append.store.backing {
        Backing::InMemory(vec) => (Some(vec), None),
        #[cfg(unix)]
        Backing::Spilled(file) => (None, Some(file)),
        #[cfg(not(unix))]
        Backing::Spilled(file) => (
            None,
            Some(file.get_mut().unwrap_or_else(PoisonError::into_inner)),
        ),
    };
    let channels = block.channels();
    for chunk in chunks {
        let start = chunk.rows.start;
        for row_idx in chunk.rows.clone() {
            let header = block.header(row_idx);
            if header.context.field != field_key {
                continue;
            }
            debug_assert_eq!(header.field_row, seg.rows);
            let local = row_idx - start;
            let row_slice = if direct {
                &chunk.weights[local * channels..(local + 1) * channels]
            } else {
                append.scatter_row[..stride].fill(0.0);
                let src = &chunk.weights[local * channels..(local + 1) * channels];
                for (&dst_ch, &val) in append.channel_map.iter().zip(src) {
                    append.scatter_row[dst_ch] = val;
                }
                &append.scatter_row[..stride]
            };
            if let Some(vec) = in_memory_vec.as_deref_mut() {
                debug_assert!(vec.len() + stride <= vec.capacity());
                vec.extend_from_slice(row_slice);
            } else if let Some(file) = file_guard.as_deref_mut() {
                write_f32_buffered(file, row_slice, &mut stack_buf, &mut stack_pos)?;
            }
            seg.rows += 1;
            append.store.total_entries += stride as u64;
        }
    }
    if let Some(file) = file_guard
        && stack_pos > 0
    {
        file.write_all(&stack_buf[..stack_pos])?;
    }
    Ok(())
}

fn write_f32_buffered(
    file: &mut File,
    values: &[f32],
    buf: &mut [u8; IO_STACK_BYTES],
    pos: &mut usize,
) -> io::Result<()> {
    let row_bytes = std::mem::size_of_val(values);
    if *pos + row_bytes <= buf.len() {
        for &val in values {
            buf[*pos..*pos + 4].copy_from_slice(&val.to_ne_bytes());
            *pos += 4;
        }
        return Ok(());
    }
    if *pos > 0 {
        file.write_all(&buf[..*pos])?;
        *pos = 0;
    }
    if row_bytes <= buf.len() {
        for &val in values {
            buf[*pos..*pos + 4].copy_from_slice(&val.to_ne_bytes());
            *pos += 4;
        }
        return Ok(());
    }
    for chunk in values.chunks(IO_STACK_FLOATS) {
        let mut p = 0;
        for &val in chunk {
            buf[p..p + 4].copy_from_slice(&val.to_ne_bytes());
            p += 4;
        }
        file.write_all(&buf[..p])?;
    }
    Ok(())
}
