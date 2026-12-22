// SPDX-License-Identifier: LGPL-3.0-or-later
//! Batched 1-D column readers (`WEIGHT`, `SIGMA`, `UVW`) and single-FD paged
//! series sinks for streamed PlotMS figures.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

use casa_core::ArrayValue;
use casa_ms::MeasurementSet;
use casa_tables::{SelectedArray1DCells, SelectedArray1DCellsMut, Table};

use super::float_axis_values;
use crate::{PlotArrayDtype, PlotLayerData, PlotPayloadWriter, plot_array_view};

const SERIES_COPY_BYTES: usize = 256 * 1024;
const MULTI_SINK_MEM_BYTES: usize = 32 * 1024 * 1024;
const SPILL_MIN_TAIL_BYTES: usize = 4 * 1024;
const PAIR_BYTES: usize = 16;
const PAGE_DESCRIPTOR_BYTES: usize = std::mem::size_of::<(u64, usize)>();
const MAX_TAIL_POOL_BYTES: usize = 2 * 1024 * 1024;
const MAX_POOLED_TAIL_CAP_BYTES: usize = 64 * 1024;

/// Batched 1-D row-array block avoiding per-row `ArrayD` heap allocations on
/// lazy disk-backed tables while preserving a fallback for in-memory/edited tables.
pub(super) enum Packed1D {
    Float32 { values: Vec<f32>, axis0: usize },
    Float64 { values: Vec<f64>, axis0: usize },
    Fallback(Vec<Option<ArrayValue>>),
}

impl Packed1D {
    pub(super) fn read(table: &Table, col: &str, rows: &[usize]) -> Result<Self, String> {
        if rows.is_empty() {
            return Ok(Self::Float32 {
                values: Vec::new(),
                axis0: 0,
            });
        }
        let accessor = table.column_accessor(col).map_err(|e| e.to_string())?;
        match accessor.array_cells_1d_typed_uncached(rows) {
            Ok(SelectedArray1DCells::Float32(arr)) => Ok(Self::Float32 {
                axis0: arr.axis0_count(),
                values: arr.into_values(),
            }),
            Ok(SelectedArray1DCells::Float64(arr)) => Ok(Self::Float64 {
                axis0: arr.axis0_count(),
                values: arr.into_values(),
            }),
            Ok(_) | Err(_) => accessor
                .array_cells_owned_uncached(rows)
                .map(Self::Fallback)
                .map_err(|e| e.to_string()),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::Float32 { values, .. } => values.is_empty(),
            Self::Float64 { values, .. } => values.is_empty(),
            Self::Fallback(cells) => cells.is_empty(),
        }
    }

    pub(super) fn extract_weight_slice(
        &self,
        r_idx: usize,
        n_corr: usize,
        observed: bool,
        out: &mut Vec<f32>,
    ) -> Result<(), String> {
        out.clear();
        match self {
            Self::Float32 { values, axis0 } => {
                if *axis0 != n_corr {
                    return Err(format!(
                        "{} shape [{axis0}] does not match correlation count {n_corr}",
                        if observed { "SIGMA" } else { "WEIGHT" }
                    ));
                }
                let start = r_idx * n_corr;
                for &v in &values[start..start + n_corr] {
                    let w = if observed {
                        casa_mstransform::weight_from_sigma(v)
                    } else {
                        v
                    };
                    out.push(w);
                }
                Ok(())
            }
            Self::Float64 { values, axis0 } => {
                if *axis0 != n_corr {
                    return Err(format!(
                        "{} shape [{axis0}] does not match correlation count {n_corr}",
                        if observed { "SIGMA" } else { "WEIGHT" }
                    ));
                }
                let start = r_idx * n_corr;
                for &v in &values[start..start + n_corr] {
                    let v32 = v as f32;
                    let w = if observed {
                        casa_mstransform::weight_from_sigma(v32)
                    } else {
                        v32
                    };
                    out.push(w);
                }
                Ok(())
            }
            Self::Fallback(cells) => {
                extract_weight_slice(cells[r_idx].as_ref(), n_corr, observed, out)
            }
        }
    }
}

pub(super) fn extract_weight_slice(
    cell: Option<&ArrayValue>,
    n_corr: usize,
    observed: bool,
    out: &mut Vec<f32>,
) -> Result<(), String> {
    out.clear();
    let Some(cell) = cell else {
        return Err("missing PlotMS WEIGHT/SIGMA cell".into());
    };
    let values = float_axis_values(cell, n_corr, if observed { "SIGMA" } else { "WEIGHT" })?;
    for v in values {
        let w = if observed {
            casa_mstransform::weight_from_sigma(v as f32)
        } else {
            v as f32
        };
        out.push(w);
    }
    Ok(())
}

/// Read a batch of `UVW[3]` cells into caller-owned reusable buffers.
pub(super) fn read_block_uvw_into(
    ms: &MeasurementSet,
    rows: &[usize],
    buf: &mut Vec<f64>,
    out: &mut Vec<[f64; 3]>,
) -> Result<(), String> {
    out.clear();
    if rows.is_empty() {
        return Ok(());
    }
    let accessor = ms
        .main_table()
        .column_accessor("UVW")
        .map_err(|e| e.to_string())?;
    if let Ok(shape) =
        accessor.fill_array_cells_1d_typed_uncached(rows, SelectedArray1DCellsMut::Float64(buf))
    {
        if shape.axis0_count != 3 {
            return Err(format!(
                "expected UVW[3], got shape [{}]",
                shape.axis0_count
            ));
        }
        out.reserve(rows.len());
        let (chunks, rem) = buf.as_chunks::<3>();
        if !rem.is_empty() || chunks.len() != rows.len() {
            return Err("unexpected packed UVW buffer length".into());
        }
        out.extend_from_slice(chunks);
        return Ok(());
    }
    let cells = accessor
        .array_cells_owned_uncached(rows)
        .map_err(|e| e.to_string())?;
    out.reserve(rows.len());
    for (cell, &row) in cells.into_iter().zip(rows) {
        match cell {
            Some(ArrayValue::Float64(arr)) => {
                let slice = arr
                    .as_slice()
                    .ok_or_else(|| format!("non-contiguous UVW cell at row {row}"))?;
                if slice.len() != 3 {
                    return Err(format!("expected UVW[3] at row {row}, got {}", slice.len()));
                }
                out.push([slice[0], slice[1], slice[2]]);
            }
            _ => return Err(format!("missing DOUBLE UVW cell at row {row}")),
        }
    }
    Ok(())
}

/// Summary and binary payload descriptor for one finalized streamed series.
pub(super) struct SeriesStats {
    pub(super) label: String,
    pub(super) color_group: String,
    pub(super) points: usize,
    pub(super) bounds: [(f64, f64); 2],
    pub(super) layer: PlotLayerData,
}

struct SpillFile {
    file: File,
    len: u64,
}

impl SpillFile {
    fn create() -> Result<Self, String> {
        Ok(Self {
            file: tempfile::tempfile().map_err(|e| e.to_string())?,
            len: 0,
        })
    }

    fn append(&mut self, bytes: &[u8]) -> Result<u64, String> {
        let offset = self.len;
        self.file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| self.file.write_all(bytes))
            .map_err(|e| e.to_string())?;
        self.len += bytes.len() as u64;
        Ok(offset)
    }

    fn read_exact_at(&mut self, offset: u64, dst: &mut [u8]) -> Result<(), String> {
        self.file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| self.file.read_exact(dst))
            .map_err(|e| e.to_string())
    }
}

struct BufferedSeries {
    label: String,
    color_group: String,
    points: usize,
    bounds: Option<[(f64, f64); 2]>,
    spilled_pages: Vec<(u64, usize)>,
    tail: Vec<u8>,
}

impl BufferedSeries {
    fn new(label: String, color_group: String) -> Self {
        Self {
            label,
            color_group,
            points: 0,
            bounds: None,
            spilled_pages: Vec::new(),
            tail: Vec::new(),
        }
    }
}

#[derive(Default)]
struct TailBufferPool {
    buffers: Vec<Vec<u8>>,
    bytes: usize,
}

impl TailBufferPool {
    fn take(&mut self) -> Option<Vec<u8>> {
        let buf = self.buffers.pop()?;
        self.bytes = self.bytes.saturating_sub(buf.capacity());
        Some(buf)
    }

    fn recycle(&mut self, mut buf: Vec<u8>, max_pool_bytes: usize, max_buf_cap: usize) {
        buf.clear();
        let cap = buf.capacity();
        if cap == 0 || cap > max_buf_cap || self.bytes.saturating_add(cap) > max_pool_bytes {
            return;
        }
        self.bytes = self.bytes.saturating_add(cap);
        self.buffers.push(buf);
    }

    fn trim_to(&mut self, max_pool_bytes: usize) {
        while self.bytes > max_pool_bytes {
            let Some(buf) = self.buffers.pop() else {
                self.bytes = 0;
                break;
            };
            self.bytes = self.bytes.saturating_sub(buf.capacity());
        }
    }
}

fn effective_tail_budget(mem_limit_bytes: usize, descriptor_bytes: usize) -> usize {
    let min_budget = SPILL_MIN_TAIL_BYTES.min(mem_limit_bytes).max(PAIR_BYTES);
    mem_limit_bytes
        .saturating_sub(descriptor_bytes)
        .max(min_budget)
}

fn tail_pool_limits(tail_budget: usize) -> (usize, usize, usize) {
    let pool_budget = (tail_budget / 8).min(MAX_TAIL_POOL_BYTES);
    let max_pooled_cap = (tail_budget / 4).clamp(PAIR_BYTES, MAX_POOLED_TAIL_CAP_BYTES);
    let min_tail = SPILL_MIN_TAIL_BYTES.min(tail_budget / 4).max(PAIR_BYTES);
    (pool_budget, max_pooled_cap, min_tail)
}

fn append_tail_bytes(
    entry: &mut BufferedSeries,
    bytes: &[u8],
    pool: &mut TailBufferPool,
    tail_capacity_bytes: &mut usize,
) {
    if entry.tail.capacity() == 0
        && let Some(buf) = pool.take()
    {
        *tail_capacity_bytes = tail_capacity_bytes.saturating_add(buf.capacity());
        entry.tail = buf;
    }
    let before = entry.tail.capacity();
    entry.tail.extend_from_slice(bytes);
    let after = entry.tail.capacity();
    *tail_capacity_bytes = tail_capacity_bytes.saturating_add(after.saturating_sub(before));
}

fn push_spilled_page(
    entry: &mut BufferedSeries,
    offset: u64,
    len: usize,
    descriptor_bytes: &mut usize,
) {
    let before = entry.spilled_pages.capacity();
    entry.spilled_pages.push((offset, len));
    let after = entry.spilled_pages.capacity();
    *descriptor_bytes = descriptor_bytes.saturating_add(
        after
            .saturating_sub(before)
            .saturating_mul(PAGE_DESCRIPTOR_BYTES),
    );
}

fn spill_entry_tail(
    entry: &mut BufferedSeries,
    spill: &mut SpillFile,
    pool: &mut TailBufferPool,
    tail_capacity_bytes: &mut usize,
    descriptor_bytes: &mut usize,
    pool_budget: usize,
    max_pooled_cap: usize,
) -> Result<(), String> {
    let tail = std::mem::take(&mut entry.tail);
    let cap = tail.capacity();
    *tail_capacity_bytes = tail_capacity_bytes.saturating_sub(cap);
    if !tail.is_empty() {
        let offset = spill.append(&tail)?;
        push_spilled_page(entry, offset, tail.len(), descriptor_bytes);
    }
    pool.recycle(tail, pool_budget, max_pooled_cap);
    Ok(())
}

/// Multi-series coordinate store backed by memory up to `MULTI_SINK_MEM_BYTES`
/// and at most ONE shared temporary spill file regardless of series count.
pub(super) struct PagedSeriesStore {
    series: BTreeMap<String, BufferedSeries>,
    spill: Option<SpillFile>,
    pool: TailBufferPool,
    tail_capacity_bytes: usize,
    descriptor_bytes: usize,
    mem_limit_bytes: usize,
}

impl Default for PagedSeriesStore {
    fn default() -> Self {
        Self::with_mem_limit(MULTI_SINK_MEM_BYTES)
    }
}

impl PagedSeriesStore {
    fn with_mem_limit(mem_limit_bytes: usize) -> Self {
        Self {
            series: BTreeMap::new(),
            spill: None,
            pool: TailBufferPool::default(),
            tail_capacity_bytes: 0,
            descriptor_bytes: 0,
            mem_limit_bytes: mem_limit_bytes.max(PAIR_BYTES),
        }
    }

    #[cfg(test)]
    fn resident_bytes(&self) -> usize {
        self.tail_capacity_bytes
            .saturating_add(self.pool.bytes)
            .saturating_add(self.descriptor_bytes)
    }

    #[cfg(test)]
    fn total_tail_capacity_bytes(&self) -> usize {
        self.series
            .values()
            .map(|entry| entry.tail.capacity())
            .sum::<usize>()
            .saturating_add(self.pool.bytes)
    }

    pub(super) fn push(
        &mut self,
        key: &str,
        label: &str,
        color_group: &str,
        x_raw: f64,
        x_scaled: f64,
        y: f64,
    ) -> Result<(), String> {
        let mut pair = [0u8; PAIR_BYTES];
        pair[..8].copy_from_slice(&x_scaled.to_le_bytes());
        pair[8..].copy_from_slice(&y.to_le_bytes());
        let tail_budget = effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes);
        if self
            .tail_capacity_bytes
            .saturating_add(self.pool.bytes)
            .saturating_add(PAIR_BYTES)
            > tail_budget
        {
            self.spill_tails()?;
        }
        let entry = match self.series.get_mut(key) {
            Some(entry) => entry,
            None => self
                .series
                .entry(key.to_string())
                .or_insert_with(|| BufferedSeries::new(label.to_string(), color_group.to_string())),
        };
        append_tail_bytes(entry, &pair, &mut self.pool, &mut self.tail_capacity_bytes);
        update_bounds(&mut entry.bounds, x_raw, y);
        entry.points += 1;
        Ok(())
    }

    fn spill_tails(&mut self) -> Result<(), String> {
        let spill = match &mut self.spill {
            Some(spill) => spill,
            None => self.spill.insert(SpillFile::create()?),
        };
        let tail_budget = effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes);
        let (pool_budget, max_pooled_cap, min_tail) = tail_pool_limits(tail_budget);
        self.pool.trim_to(pool_budget);
        for entry in self.series.values_mut() {
            if entry.tail.len() >= min_tail {
                spill_entry_tail(
                    entry,
                    spill,
                    &mut self.pool,
                    &mut self.tail_capacity_bytes,
                    &mut self.descriptor_bytes,
                    pool_budget,
                    max_pooled_cap,
                )?;
            }
        }
        let target_tail_bytes =
            effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes) / 2;
        if self.tail_capacity_bytes.saturating_add(self.pool.bytes) > target_tail_bytes {
            self.pool.trim_to(0);
        }
        if self.tail_capacity_bytes > target_tail_bytes {
            let mut candidates: Vec<(usize, String)> = self
                .series
                .iter()
                .filter(|(_, entry)| entry.tail.capacity() > 0)
                .map(|(k, entry)| (entry.tail.capacity(), k.clone()))
                .collect();
            candidates.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.0));
            for (_, key) in candidates {
                if self.tail_capacity_bytes <= target_tail_bytes {
                    break;
                }
                if let Some(entry) = self.series.get_mut(&key) {
                    spill_entry_tail(
                        entry,
                        spill,
                        &mut self.pool,
                        &mut self.tail_capacity_bytes,
                        &mut self.descriptor_bytes,
                        0,
                        0,
                    )?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn push_bytes_with_bounds(
        &mut self,
        key: &str,
        label: &str,
        color_group: &str,
        bytes: &[u8],
        chunk_bounds: Option<[(f64, f64); 2]>,
        chunk_points: usize,
    ) -> Result<(), String> {
        if chunk_points == 0 {
            return Ok(());
        }
        debug_assert_eq!(bytes.len(), chunk_points * PAIR_BYTES);
        let tail_budget = effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes);
        if self
            .tail_capacity_bytes
            .saturating_add(self.pool.bytes)
            .saturating_add(bytes.len())
            > tail_budget
        {
            self.spill_tails()?;
        }
        let entry = match self.series.get_mut(key) {
            Some(entry) => entry,
            None => self
                .series
                .entry(key.to_string())
                .or_insert_with(|| BufferedSeries::new(label.to_string(), color_group.to_string())),
        };
        if bytes.len() > self.mem_limit_bytes {
            let spill = match &mut self.spill {
                Some(spill) => spill,
                None => self.spill.insert(SpillFile::create()?),
            };
            let offset = spill.append(bytes)?;
            push_spilled_page(entry, offset, bytes.len(), &mut self.descriptor_bytes);
        } else {
            append_tail_bytes(entry, bytes, &mut self.pool, &mut self.tail_capacity_bytes);
        }
        merge_bounds(&mut entry.bounds, chunk_bounds);
        entry.points += chunk_points;
        Ok(())
    }

    pub(super) fn finish_into(
        self,
        writer: &mut PlotPayloadWriter,
        conjugate: bool,
    ) -> Result<Vec<SeriesStats>, String> {
        let Self {
            series, mut spill, ..
        } = self;
        let mut out = Vec::new();
        let mut copy_buf = Vec::new();
        for entry in series.into_values() {
            let Some(bounds) = entry.bounds else {
                continue;
            };
            let start = writer.position();
            write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, false)?;
            let mut emitted_points = entry.points;
            if conjugate {
                write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, true)?;
                emitted_points *= 2;
            }
            out.push(SeriesStats {
                color_group: entry.color_group,
                label: entry.label,
                points: emitted_points,
                bounds,
                layer: make_layer(start, emitted_points),
            });
        }
        Ok(out)
    }
}

/// Multi-panel, multi-series coordinate store sharing ONE `MULTI_SINK_MEM_BYTES`
/// RAM budget and at most ONE temporary spill file across all panels (used to
/// demux `iteraxis='baseline'` and `iteraxis='corr'` in a single MS pass).
pub(super) struct PagedPanelSeriesStore<P> {
    panels: BTreeMap<P, BTreeMap<String, BufferedSeries>>,
    spill: Option<SpillFile>,
    pool: TailBufferPool,
    tail_capacity_bytes: usize,
    descriptor_bytes: usize,
    mem_limit_bytes: usize,
}

impl<P: Ord + Copy> PagedPanelSeriesStore<P> {
    pub(super) fn new() -> Self {
        Self::with_mem_limit(MULTI_SINK_MEM_BYTES)
    }

    fn with_mem_limit(mem_limit_bytes: usize) -> Self {
        Self {
            panels: BTreeMap::new(),
            spill: None,
            pool: TailBufferPool::default(),
            tail_capacity_bytes: 0,
            descriptor_bytes: 0,
            mem_limit_bytes: mem_limit_bytes.max(PAIR_BYTES),
        }
    }

    #[cfg(test)]
    fn resident_bytes(&self) -> usize {
        self.tail_capacity_bytes
            .saturating_add(self.pool.bytes)
            .saturating_add(self.descriptor_bytes)
    }

    #[cfg(test)]
    fn total_tail_capacity_bytes(&self) -> usize {
        self.panels
            .values()
            .flat_map(|series| series.values())
            .map(|entry| entry.tail.capacity())
            .sum::<usize>()
            .saturating_add(self.pool.bytes)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn push(
        &mut self,
        panel: P,
        key: &str,
        label: &str,
        color_group: &str,
        x_raw: f64,
        x_scaled: f64,
        y: f64,
    ) -> Result<(), String> {
        let mut pair = [0u8; PAIR_BYTES];
        pair[..8].copy_from_slice(&x_scaled.to_le_bytes());
        pair[8..].copy_from_slice(&y.to_le_bytes());
        let tail_budget = effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes);
        if self
            .tail_capacity_bytes
            .saturating_add(self.pool.bytes)
            .saturating_add(PAIR_BYTES)
            > tail_budget
        {
            self.spill_tails()?;
        }
        let series = self.panels.entry(panel).or_default();
        let entry = match series.get_mut(key) {
            Some(entry) => entry,
            None => series
                .entry(key.to_string())
                .or_insert_with(|| BufferedSeries::new(label.to_string(), color_group.to_string())),
        };
        append_tail_bytes(entry, &pair, &mut self.pool, &mut self.tail_capacity_bytes);
        update_bounds(&mut entry.bounds, x_raw, y);
        entry.points += 1;
        Ok(())
    }

    fn spill_tails(&mut self) -> Result<(), String> {
        let spill = match &mut self.spill {
            Some(spill) => spill,
            None => self.spill.insert(SpillFile::create()?),
        };
        let tail_budget = effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes);
        let (pool_budget, max_pooled_cap, min_tail) = tail_pool_limits(tail_budget);
        self.pool.trim_to(pool_budget);
        for series in self.panels.values_mut() {
            for entry in series.values_mut() {
                if entry.tail.len() >= min_tail {
                    spill_entry_tail(
                        entry,
                        spill,
                        &mut self.pool,
                        &mut self.tail_capacity_bytes,
                        &mut self.descriptor_bytes,
                        pool_budget,
                        max_pooled_cap,
                    )?;
                }
            }
        }
        let target_tail_bytes =
            effective_tail_budget(self.mem_limit_bytes, self.descriptor_bytes) / 2;
        if self.tail_capacity_bytes.saturating_add(self.pool.bytes) > target_tail_bytes {
            self.pool.trim_to(0);
        }
        if self.tail_capacity_bytes > target_tail_bytes {
            let mut candidates: Vec<(usize, P, String)> = self
                .panels
                .iter()
                .flat_map(|(&p, series)| {
                    series
                        .iter()
                        .filter(|(_, entry)| entry.tail.capacity() > 0)
                        .map(move |(k, entry)| (entry.tail.capacity(), p, k.clone()))
                })
                .collect();
            candidates.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.0));
            for (_, panel, key) in candidates {
                if self.tail_capacity_bytes <= target_tail_bytes {
                    break;
                }
                if let Some(entry) = self.panels.get_mut(&panel).and_then(|s| s.get_mut(&key)) {
                    spill_entry_tail(
                        entry,
                        spill,
                        &mut self.pool,
                        &mut self.tail_capacity_bytes,
                        &mut self.descriptor_bytes,
                        0,
                        0,
                    )?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish_into(
        self,
        writer: &mut PlotPayloadWriter,
        conjugate: bool,
    ) -> Result<BTreeMap<P, Vec<SeriesStats>>, String> {
        let Self {
            panels, mut spill, ..
        } = self;
        let mut out = BTreeMap::new();
        let mut copy_buf = Vec::new();
        for (panel, series) in panels {
            let mut stats = Vec::new();
            for entry in series.into_values() {
                let Some(bounds) = entry.bounds else {
                    continue;
                };
                let start = writer.position();
                write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, false)?;
                let mut emitted_points = entry.points;
                if conjugate {
                    write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, true)?;
                    emitted_points *= 2;
                }
                stats.push(SeriesStats {
                    color_group: entry.color_group,
                    label: entry.label,
                    points: emitted_points,
                    bounds,
                    layer: make_layer(start, emitted_points),
                });
            }
            out.insert(panel, stats);
        }
        Ok(out)
    }
}

fn write_entry_bytes(
    entry: &BufferedSeries,
    spill: Option<&mut SpillFile>,
    writer: &mut PlotPayloadWriter,
    copy_buf: &mut Vec<u8>,
    negate: bool,
) -> Result<(), String> {
    if !entry.spilled_pages.is_empty() {
        let spill =
            spill.ok_or_else(|| "missing spill file for streamed PlotMS series".to_string())?;
        if copy_buf.len() < SERIES_COPY_BYTES {
            copy_buf.resize(SERIES_COPY_BYTES, 0);
        }
        for &(offset, len) in &entry.spilled_pages {
            let mut rem = len;
            let mut cur = offset;
            while rem > 0 {
                let take = rem.min(copy_buf.len());
                let slice = &mut copy_buf[..take];
                spill.read_exact_at(cur, slice)?;
                if negate {
                    negate_f64_le_bytes(slice);
                }
                writer.write_bytes(slice).map_err(|e| e.to_string())?;
                cur += take as u64;
                rem -= take;
            }
        }
    }
    if !entry.tail.is_empty() {
        if negate {
            copy_buf.clear();
            copy_buf.extend_from_slice(&entry.tail);
            negate_f64_le_bytes(copy_buf);
            writer.write_bytes(copy_buf).map_err(|e| e.to_string())?;
        } else {
            writer.write_bytes(&entry.tail).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

fn negate_f64_le_bytes(bytes: &mut [u8]) {
    let (chunks, rem) = bytes.as_chunks_mut::<8>();
    debug_assert!(rem.is_empty(), "coordinate buffer must be 8-byte aligned");
    for word in chunks {
        let v = -f64::from_le_bytes(*word);
        *word = v.to_le_bytes();
    }
}

pub(super) struct SeriesSink<'w>(SeriesSinkInner<'w>);

enum SeriesSinkInner<'w> {
    Single {
        writer: &'w mut PlotPayloadWriter,
        start: u64,
        points: usize,
        bounds: Option<[(f64, f64); 2]>,
    },
    SingleConjugate {
        writer: &'w mut PlotPayloadWriter,
        entry: BufferedSeries,
        spill: Option<SpillFile>,
        descriptor_bytes: usize,
    },
    Multi {
        writer: &'w mut PlotPayloadWriter,
        store: PagedSeriesStore,
        conjugate: bool,
    },
}

impl<'w> SeriesSink<'w> {
    pub(super) fn new(writer: &'w mut PlotPayloadWriter, multi: bool) -> Self {
        Self::new_with_conjugate(writer, multi, false)
    }

    pub(super) fn new_with_conjugate(
        writer: &'w mut PlotPayloadWriter,
        multi: bool,
        conjugate: bool,
    ) -> Self {
        Self(if multi {
            SeriesSinkInner::Multi {
                writer,
                store: PagedSeriesStore::default(),
                conjugate,
            }
        } else if conjugate {
            SeriesSinkInner::SingleConjugate {
                writer,
                entry: BufferedSeries::new("All data".into(), "all".into()),
                spill: None,
                descriptor_bytes: 0,
            }
        } else {
            let start = writer.position();
            SeriesSinkInner::Single {
                writer,
                start,
                points: 0,
                bounds: None,
            }
        })
    }

    pub(super) fn write_point(
        &mut self,
        key: &str,
        label: &str,
        color_group: &str,
        x_raw: f64,
        x_scaled: f64,
        y: f64,
    ) -> Result<(), String> {
        match &mut self.0 {
            SeriesSinkInner::Single {
                writer,
                points,
                bounds,
                ..
            } => {
                writer.f64_pair(x_scaled, y).map_err(|e| e.to_string())?;
                update_bounds(bounds, x_raw, y);
                *points += 1;
                Ok(())
            }
            SeriesSinkInner::SingleConjugate {
                entry,
                spill,
                descriptor_bytes,
                ..
            } => {
                let mut pair = [0u8; PAIR_BYTES];
                pair[..8].copy_from_slice(&x_scaled.to_le_bytes());
                pair[8..].copy_from_slice(&y.to_le_bytes());
                let tail_budget = effective_tail_budget(MULTI_SINK_MEM_BYTES, *descriptor_bytes);
                if entry.tail.len().saturating_add(PAIR_BYTES) > tail_budget {
                    let s = match spill.as_mut() {
                        Some(s) => s,
                        None => spill.insert(SpillFile::create()?),
                    };
                    if !entry.tail.is_empty() {
                        let offset = s.append(&entry.tail)?;
                        push_spilled_page(entry, offset, entry.tail.len(), descriptor_bytes);
                        entry.tail.clear();
                    }
                }
                entry.tail.extend_from_slice(&pair);
                update_bounds(&mut entry.bounds, x_raw, y);
                entry.points += 1;
                Ok(())
            }
            SeriesSinkInner::Multi { store, .. } => {
                store.push(key, label, color_group, x_raw, x_scaled, y)
            }
        }
    }

    /// Write a contiguous pre-serialized slice of LE `(x_scaled, y)` pairs for a single series.
    pub(super) fn write_bytes_with_bounds(
        &mut self,
        bytes: &[u8],
        chunk_bounds: Option<[(f64, f64); 2]>,
        chunk_points: usize,
    ) -> Result<(), String> {
        if chunk_points == 0 {
            return Ok(());
        }
        debug_assert_eq!(bytes.len(), chunk_points * PAIR_BYTES);
        match &mut self.0 {
            SeriesSinkInner::Single {
                writer,
                points,
                bounds,
                ..
            } => {
                writer.write_bytes(bytes).map_err(|e| e.to_string())?;
                merge_bounds(bounds, chunk_bounds);
                *points += chunk_points;
                Ok(())
            }
            SeriesSinkInner::SingleConjugate {
                entry,
                spill,
                descriptor_bytes,
                ..
            } => {
                let tail_budget = effective_tail_budget(MULTI_SINK_MEM_BYTES, *descriptor_bytes);
                if entry.tail.len().saturating_add(bytes.len()) > tail_budget {
                    let s = match spill.as_mut() {
                        Some(s) => s,
                        None => spill.insert(SpillFile::create()?),
                    };
                    if !entry.tail.is_empty() {
                        let offset = s.append(&entry.tail)?;
                        push_spilled_page(entry, offset, entry.tail.len(), descriptor_bytes);
                        entry.tail.clear();
                    }
                }
                if bytes.len() > MULTI_SINK_MEM_BYTES {
                    let s = match spill.as_mut() {
                        Some(s) => s,
                        None => spill.insert(SpillFile::create()?),
                    };
                    let offset = s.append(bytes)?;
                    push_spilled_page(entry, offset, bytes.len(), descriptor_bytes);
                } else {
                    entry.tail.extend_from_slice(bytes);
                }
                merge_bounds(&mut entry.bounds, chunk_bounds);
                entry.points += chunk_points;
                Ok(())
            }
            SeriesSinkInner::Multi { .. } => {
                Err("write_bytes_with_bounds requires a single-series sink".into())
            }
        }
    }

    /// Append a pre-serialized LE `(x_scaled, y)` chunk to a named series on a multi-series sink.
    pub(super) fn write_series_bytes_with_bounds(
        &mut self,
        key: &str,
        label: &str,
        bytes: &[u8],
        chunk_bounds: Option<[(f64, f64); 2]>,
        chunk_points: usize,
    ) -> Result<(), String> {
        if chunk_points == 0 {
            return Ok(());
        }
        match &mut self.0 {
            SeriesSinkInner::Multi { store, .. } => {
                store.push_bytes_with_bounds(key, label, key, bytes, chunk_bounds, chunk_points)
            }
            SeriesSinkInner::Single { .. } | SeriesSinkInner::SingleConjugate { .. } => {
                self.write_bytes_with_bounds(bytes, chunk_bounds, chunk_points)
            }
        }
    }

    pub(super) fn finish(self) -> Result<Vec<SeriesStats>, String> {
        match self.0 {
            SeriesSinkInner::Single {
                start,
                points,
                bounds,
                ..
            } => {
                let Some(bounds) = bounds else {
                    return Ok(Vec::new());
                };
                Ok(vec![SeriesStats {
                    label: "All data".into(),
                    color_group: "all".into(),
                    points,
                    bounds,
                    layer: make_layer(start, points),
                }])
            }
            SeriesSinkInner::SingleConjugate {
                writer,
                entry,
                mut spill,
                ..
            } => {
                let Some(bounds) = entry.bounds else {
                    return Ok(Vec::new());
                };
                let mut copy_buf = Vec::new();
                let start = writer.position();
                write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, false)?;
                write_entry_bytes(&entry, spill.as_mut(), writer, &mut copy_buf, true)?;
                let emitted_points = entry.points * 2;
                Ok(vec![SeriesStats {
                    label: entry.label,
                    color_group: entry.color_group,
                    points: emitted_points,
                    bounds,
                    layer: make_layer(start, emitted_points),
                }])
            }
            SeriesSinkInner::Multi {
                writer,
                store,
                conjugate,
            } => store.finish_into(writer, conjugate),
        }
    }
}

pub(super) fn update_bounds(bounds: &mut Option<[(f64, f64); 2]>, x: f64, y: f64) {
    let [lo, hi] = bounds.get_or_insert([(x, f64::NAN); 2]);
    lo.0 = lo.0.min(x);
    hi.0 = hi.0.max(x);
    if y.is_finite() {
        lo.1 = lo.1.min(y);
        hi.1 = hi.1.max(y);
    }
}

pub(super) fn merge_bounds(dst: &mut Option<[(f64, f64); 2]>, src: Option<[(f64, f64); 2]>) {
    let Some([s_lo, s_hi]) = src else {
        return;
    };
    match dst {
        None => *dst = Some([s_lo, s_hi]),
        Some([d_lo, d_hi]) => {
            d_lo.0 = d_lo.0.min(s_lo.0);
            d_hi.0 = d_hi.0.max(s_hi.0);
            d_lo.1 = d_lo.1.min(s_lo.1);
            d_hi.1 = d_hi.1.max(s_hi.1);
        }
    }
}

fn make_layer(start: u64, points: usize) -> PlotLayerData {
    let view = |offset| {
        plot_array_view(
            start + offset,
            vec![points as u64],
            vec![PAIR_BYTES as u64],
            PlotArrayDtype::F64Le,
        )
    };
    PlotLayerData::Points {
        x: view(0),
        y: view(8),
    }
}

/// Fast packed loop for `BatchSums::Direct` with `DerivedOp` operands on an
/// identity channel/correlation layout (e.g., `data/model_vector` plots).
#[allow(clippy::too_many_arguments)]
pub(super) fn push_direct_derived_identity_row(
    dst: &mut [Option<super::plotms_ordinates::TimeProjection>],
    d_row: &[casa_core::Complex32],
    m_row: &[casa_core::Complex32],
    f_row: &[bool],
    n_corr: usize,
    n_chan: usize,
    proj: super::VisibilityColumnProjection,
    data_kind: casa_mstransform::WeightKind,
    model_kind: casa_mstransform::WeightKind,
    w_row: Option<&[f32]>,
    s_row: Option<&[f32]>,
    cal: &[f32],
    obs: &[f32],
) -> bool {
    use casa_mstransform::WeightKind;
    let weight = |kind: WeightKind, idx: usize, corr: usize| match kind {
        WeightKind::Unit => 1.0_f32,
        WeightKind::Calibrated => w_row.map_or(cal[corr], |spec| spec[idx]),
        WeightKind::Observed => s_row.map_or(obs[corr], |spec| {
            casa_mstransform::weight_from_sigma(spec[idx])
        }),
    };
    let mut contributed = false;
    for chan in 0..n_chan {
        let base = chan * n_corr;
        for corr in 0..n_corr {
            let idx = base + corr;
            if f_row[idx] {
                continue;
            }
            contributed = true;
            let sample = super::plotms_ordinates::TimeProjection::from_operands(
                Some(proj),
                d_row[idx],
                weight(data_kind, idx, corr),
                m_row[idx],
                weight(model_kind, idx, corr),
            );
            match &mut dst[idx] {
                Some(total) => total.accumulate(sample),
                None => dst[idx] = Some(sample),
            }
        }
    }
    contributed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotating_panels_with_spills_keep_capacity_bounded_and_match_no_spill() {
        let mem_limit = 64 * 1024;
        let num_panels = 600usize;
        let points_per_panel = 320usize; // 5,120 B/panel -> ~3 MiB total across 600 panels
        let mut spilled = PagedPanelSeriesStore::<usize>::with_mem_limit(mem_limit);
        let mut unspilled = PagedPanelSeriesStore::<usize>::with_mem_limit(usize::MAX);
        let mut peak_tail_cap = 0usize;

        for panel in 0..num_panels {
            let key = if panel % 2 == 0 { "s0" } else { "s1" };
            for pt in 0..points_per_panel {
                let x_raw = (panel * points_per_panel + pt) as f64 * 0.25;
                let x_scaled = x_raw * 2.0;
                let y = if pt % 17 == 0 {
                    f64::NAN
                } else {
                    (panel as f64) * 0.1 - (pt as f64) * 0.01
                };
                spilled
                    .push(panel, key, key, key, x_raw, x_scaled, y)
                    .expect("spilled push");
                unspilled
                    .push(panel, key, key, key, x_raw, x_scaled, y)
                    .expect("unspilled push");
                let cap = spilled.total_tail_capacity_bytes();
                assert_eq!(
                    cap,
                    spilled.tail_capacity_bytes + spilled.pool.bytes,
                    "incremental tail capacity tracking must be exact"
                );
                peak_tail_cap = peak_tail_cap.max(cap);
            }
        }

        // Confirm spills happened, page descriptors are accounted for in resident_bytes,
        // and total retained tail + pool capacity stayed tightly bounded near mem_limit.
        assert!(spilled.spill.is_some(), "expected spills to occur");
        assert!(
            spilled.descriptor_bytes > 0,
            "page descriptors must be tracked"
        );
        assert_eq!(
            spilled.resident_bytes(),
            spilled.total_tail_capacity_bytes() + spilled.descriptor_bytes
        );
        assert!(
            peak_tail_cap <= mem_limit * 2,
            "peak tail capacity {peak_tail_cap} leaked far above budget {mem_limit}"
        );
        // Empty spilled panels must retain 0 tail capacity.
        let empty_retained: usize = spilled
            .panels
            .values()
            .flat_map(|s| s.values())
            .filter(|e| e.tail.is_empty())
            .map(|e| e.tail.capacity())
            .sum();
        assert_eq!(
            empty_retained, 0,
            "empty spilled panels must drop tail buffers"
        );

        // Compare emitted payload bytes, bounds, point counts, and layer views identically.
        let file_spilled = tempfile::NamedTempFile::new().expect("temp spilled");
        let file_unspilled = tempfile::NamedTempFile::new().expect("temp unspilled");
        let stats_spilled = {
            let mut w = PlotPayloadWriter::open(file_spilled.path()).expect("writer spilled");
            let stats = spilled.finish_into(&mut w, true).expect("finish spilled");
            w.finish().expect("flush spilled");
            stats
        };
        let stats_unspilled = {
            let mut w = PlotPayloadWriter::open(file_unspilled.path()).expect("writer unspilled");
            let stats = unspilled
                .finish_into(&mut w, true)
                .expect("finish unspilled");
            w.finish().expect("flush unspilled");
            stats
        };
        assert_eq!(stats_spilled.len(), stats_unspilled.len());
        for ((p1, s1), (p2, s2)) in stats_spilled.iter().zip(stats_unspilled.iter()) {
            assert_eq!(p1, p2);
            assert_eq!(s1.len(), s2.len());
            for (a, b) in s1.iter().zip(s2.iter()) {
                assert_eq!(a.label, b.label);
                assert_eq!(a.color_group, b.color_group);
                assert_eq!(a.points, b.points);
                assert_eq!(a.bounds, b.bounds);
            }
        }
        assert_eq!(
            std::fs::read(file_spilled.path()).expect("read spilled"),
            std::fs::read(file_unspilled.path()).expect("read unspilled"),
            "spilled coordinate payload bytes must match no-spill run bit-for-bit"
        );
    }

    #[test]
    fn paged_series_store_releases_spilled_tail_capacity_across_many_series() {
        let mem_limit = 32 * 1024;
        let mut spilled = PagedSeriesStore::with_mem_limit(mem_limit);
        let mut unspilled = PagedSeriesStore::with_mem_limit(usize::MAX);
        let mut peak_tail_cap = 0usize;
        for s in 0..400usize {
            let key = format!("series-{s:04}");
            for pt in 0..200usize {
                let x = (s * 200 + pt) as f64;
                let y = (pt as f64).sin();
                spilled.push(&key, &key, &key, x, x, y).unwrap();
                unspilled.push(&key, &key, &key, x, x, y).unwrap();
                peak_tail_cap = peak_tail_cap.max(spilled.total_tail_capacity_bytes());
            }
        }
        assert!(spilled.spill.is_some());
        assert!(spilled.descriptor_bytes > 0);
        assert_eq!(
            spilled.resident_bytes(),
            spilled.total_tail_capacity_bytes() + spilled.descriptor_bytes
        );
        assert!(peak_tail_cap <= mem_limit * 2, "peak={peak_tail_cap}");
        let empty_retained: usize = spilled
            .series
            .values()
            .filter(|e| e.tail.is_empty())
            .map(|e| e.tail.capacity())
            .sum();
        assert_eq!(empty_retained, 0);

        let f1 = tempfile::NamedTempFile::new().unwrap();
        let f2 = tempfile::NamedTempFile::new().unwrap();
        {
            let mut w1 = PlotPayloadWriter::open(f1.path()).unwrap();
            let mut w2 = PlotPayloadWriter::open(f2.path()).unwrap();
            let r1 = spilled.finish_into(&mut w1, false).unwrap();
            let r2 = unspilled.finish_into(&mut w2, false).unwrap();
            w1.finish().unwrap();
            w2.finish().unwrap();
            assert_eq!(r1.len(), r2.len());
            for (a, b) in r1.iter().zip(r2.iter()) {
                assert_eq!(a.points, b.points);
                assert_eq!(a.bounds, b.bounds);
            }
        }
        assert_eq!(
            std::fs::read(f1.path()).unwrap(),
            std::fs::read(f2.path()).unwrap()
        );
    }
}
