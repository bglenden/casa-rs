// SPDX-License-Identifier: LGPL-3.0-or-later
//! Keep the last decoded time chunk row when it is shared by adjacent batches.

use super::decode::{ArrayTarget, IntoDecodeArray, decode_subset};
use super::{
    Array, CodecOptions, Extent, IoCounters, ObservationError, Range, ReadExecutor, ReadStore,
    ReadableStorageTraits, TimeRuns, chunk_cost, invalid, storage, subset,
};

pub(super) const VARIABLES: usize = 6;

#[derive(Clone, Copy)]
pub(super) enum Variable {
    Values,
    Flags,
    Weights,
    Uvw,
    Centroid,
    Exposure,
}

impl Variable {
    pub(super) fn extent(self) -> Extent {
        match self {
            Self::Values | Self::Flags | Self::Weights => Extent::Cube,
            Self::Uvw => Extent::Uvw,
            Self::Centroid | Self::Exposure => Extent::TimeBaseline,
        }
    }

    pub(super) fn data_type(self) -> &'static str {
        match self {
            Self::Values => "complex64",
            Self::Flags => "bool",
            Self::Weights => "float32",
            Self::Uvw | Self::Centroid | Self::Exposure => "float64",
        }
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct RowLayout {
    times: usize,
    capacity: usize,
}

impl RowLayout {
    pub(super) fn capacity(self) -> usize {
        self.capacity
    }

    pub(super) fn row_end(self, time: usize) -> usize {
        time.checked_div(self.times)
            .map_or(0, |row| (row + 1).saturating_mul(self.times))
    }
}

/// Cache only regular time chunk rows with more than one selection run in
/// at least one row. The bound holds the selected channels across a full
/// decoded row, including gap times, but excludes transient codec scratch.
pub(super) fn cache_layouts(
    variables: &[(Variable, &Array<ReadStore>, bool)],
    channels: &Range<usize>,
    selected: &TimeRuns,
) -> Result<[RowLayout; VARIABLES], ObservationError> {
    let mut layouts = [RowLayout::default(); VARIABLES];
    if selected.runs().len() < 2 {
        return Ok(layouts);
    }
    for &(variable, array, _) in variables {
        let metadata = serde_json::to_value(array.chunk_grid().metadata()).map_err(storage)?;
        if metadata.get("name").and_then(serde_json::Value::as_str) != Some("regular") {
            continue;
        }
        let zero = vec![0; array.shape().len()];
        let times = array.chunk_shape(&zero).map_err(storage)?[0].get() as usize;
        let shares_row = selected
            .runs()
            .windows(2)
            .any(|runs| (runs[0].end - 1) / times == runs[1].start / times);
        if shares_row {
            let logical_times = times.min(array.shape()[0] as usize);
            let one = subset(array, 0..1, channels, variable.extent());
            let width = array.data_type().fixed_size().ok_or_else(|| {
                invalid("the requested visibility variable has variable-width cells")
            })?;
            let capacity = one
                .num_elements_usize()
                .saturating_mul(width)
                .saturating_mul(logical_times);
            layouts[variable as usize] = RowLayout { times, capacity };
        }
    }
    Ok(layouts)
}

#[derive(Default)]
struct CachedRow {
    layout: RowLayout,
    times: Range<usize>,
    bytes: Box<[u8]>,
}

#[derive(Default)]
pub(super) struct CachedRows([CachedRow; VARIABLES]);

impl CachedRows {
    pub(super) fn new(layouts: [RowLayout; VARIABLES]) -> Self {
        Self(layouts.map(|layout| CachedRow {
            layout,
            ..CachedRow::default()
        }))
    }

    pub(super) fn bytes(&self) -> usize {
        self.0.iter().map(|row| row.bytes.len()).sum()
    }
}

pub(super) struct BatchDecoder<'a> {
    pub(super) options: &'a CodecOptions,
    pub(super) executor: Option<&'a dyn ReadExecutor>,
    pub(super) channels: &'a Range<usize>,
    pub(super) rows: &'a Range<usize>,
    pub(super) next_time: Option<usize>,
    pub(super) cache: &'a mut CachedRows,
    pub(super) counters: &'a mut IoCounters,
}

impl BatchDecoder<'_> {
    pub(super) fn read<T: bytemuck::Pod + Default, S: ReadableStorageTraits + ?Sized>(
        &mut self,
        variable: Variable,
        array: &Array<S>,
        target: &mut Vec<T>,
    ) -> Result<(), ObservationError>
    where
        Array<S>: IntoDecodeArray,
    {
        let width = size_of::<T>();
        let selected = subset(array, self.rows.clone(), self.channels, variable.extent());
        let elements = selected.num_elements_usize();
        if target.capacity() < elements {
            *target = Vec::new();
            target.reserve_exact(elements);
        }
        target.resize(elements, T::default());
        let destination = bytemuck::cast_slice_mut(target.as_mut_slice());
        let time_bytes = elements / self.rows.len() * width;
        let byte_range = |times: Range<usize>| {
            (times.start - self.rows.start) * time_bytes..(times.end - self.rows.start) * time_bytes
        };
        let target_array = array.as_decode_array();
        let read = |times: Range<usize>,
                    bytes: &mut [u8],
                    counters: &mut IoCounters,
                    executor: Option<&dyn ReadExecutor>| {
            let selection = subset(array, times.clone(), self.channels, variable.extent());
            counters.read_calls += 1;
            counters.decode_units += chunk_cost(array, &selection)?.0;
            decode_subset(
                ArrayTarget {
                    array: target_array,
                    data_type: variable.data_type(),
                    element_bytes: width,
                    extent: variable.extent(),
                },
                &times,
                self.channels,
                bytes,
                self.options,
                executor,
            )
        };
        let row = &mut self.cache.0[variable as usize];
        if row.layout.capacity() == 0 {
            return read(self.rows.clone(), destination, self.counters, self.executor);
        }
        let mut start = self.rows.start;
        if row.times.contains(&start) {
            let end = self.rows.end.min(row.times.end);
            let offset = (start - row.times.start) * time_bytes;
            let length = (end - start) * time_bytes;
            destination[byte_range(start..end)]
                .copy_from_slice(&row.bytes[offset..offset + length]);
            self.counters.copied_elements += length / width;
            start = end;
        }
        if start == self.rows.end {
            return Ok(());
        }
        let last_row_end = row
            .layout
            .row_end(self.rows.end - 1)
            .min(array.shape()[0] as usize);
        if self.next_time.is_some_and(|next| next < last_row_end) {
            let last_row_start = (self.rows.end - 1) / row.layout.times * row.layout.times;
            if start < last_row_start {
                read(
                    start..last_row_start,
                    &mut destination[byte_range(start..last_row_start)],
                    self.counters,
                    self.executor,
                )?;
                start = last_row_start;
            }
            if row.bytes.is_empty() {
                row.bytes = vec![0; row.layout.capacity()].into_boxed_slice();
            }
            let length = (last_row_end - last_row_start) * time_bytes;
            row.times = 0..0;
            read(
                last_row_start..last_row_end,
                &mut row.bytes[..length],
                self.counters,
                self.executor,
            )?;
            row.times = last_row_start..last_row_end;
            let offset = (start - last_row_start) * time_bytes;
            let length = (self.rows.end - start) * time_bytes;
            destination[byte_range(start..self.rows.end)]
                .copy_from_slice(&row.bytes[offset..offset + length]);
            self.counters.copied_elements += length / width;
            return Ok(());
        }
        read(
            start..self.rows.end,
            &mut destination[byte_range(start..self.rows.end)],
            self.counters,
            self.executor,
        )
    }
}
