// SPDX-License-Identifier: LGPL-3.0-or-later
//! Keep the last decoded time chunk row when it is shared by adjacent batches.

use super::decode::{ArrayTarget, IntoDecodeArray, decode_subset};
use super::{
    Array, CodecOptions, Extent, IoCounters, ObservationError, Range, ReadExecutor, ReadStore,
    ReadableStorageTraits, TimeRuns, chunk_units, invalid, storage, subset,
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
            .map_or(0, |row| row.saturating_add(1).saturating_mul(self.times))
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
        if array.chunk_grid().metadata().name() != "regular" {
            continue;
        }
        let zero = vec![0; array.shape().len()];
        let Ok(times) = usize::try_from(array.chunk_shape(&zero).map_err(storage)?[0].get()) else {
            continue;
        };
        let shares_row = selected
            .runs()
            .windows(2)
            .any(|runs| (runs[0].end - 1) / times == runs[1].start / times);
        if shares_row {
            let logical_times = times.min(usize::try_from(array.shape()[0]).unwrap_or(usize::MAX));
            let one = subset(array, 0..1, channels, variable.extent());
            let width = array.data_type().fixed_size().ok_or_else(|| {
                invalid("the requested visibility variable has variable-width cells")
            })?;
            let Some(capacity) = usize::try_from(one.num_elements())
                .ok()
                .and_then(|elems| elems.checked_mul(width))
                .and_then(|row_bytes| row_bytes.checked_mul(logical_times))
                .filter(|&bytes| bytes <= isize::MAX as usize)
            else {
                continue;
            };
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
        if self.rows.is_empty() {
            target.clear();
            return Ok(());
        }
        let width = size_of::<T>();
        let selected = subset(array, self.rows.clone(), self.channels, variable.extent());
        let elements = usize::try_from(selected.num_elements())
            .map_err(|_| invalid("selected batch element count overflows usize"))?;
        if target.capacity() < elements {
            *target = Vec::new();
            target.reserve_exact(elements);
        }
        target.resize(elements, T::default());
        let destination = bytemuck::cast_slice_mut(target.as_mut_slice());
        let time_bytes = (elements / self.rows.len())
            .checked_mul(width)
            .ok_or_else(|| invalid("batch row byte size overflows usize"))?;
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
            counters.decode_units += chunk_units(array, &selection)?;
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
        let max_times = usize::try_from(array.shape()[0]).unwrap_or(usize::MAX);
        let last_row_end = row.layout.row_end(self.rows.end - 1).min(max_times);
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use zarrs::array::{Array, ArrayBuilder, data_type};
    use zarrs::filesystem::FilesystemStore;

    use super::*;
    use crate::observation_io::msv4::read_store::ReadStore;

    #[test]
    fn row_layout_row_end_saturates_without_overflow() {
        let disabled = RowLayout::default();
        assert_eq!(disabled.row_end(0), 0);
        assert_eq!(disabled.row_end(usize::MAX), 0);

        let unit = RowLayout {
            times: 1,
            capacity: 8,
        };
        assert_eq!(unit.row_end(0), 1);
        assert_eq!(unit.row_end(usize::MAX), usize::MAX);

        let wide = RowLayout {
            times: 4,
            capacity: 32,
        };
        assert_eq!(wide.row_end(3), 4);
        assert_eq!(wide.row_end(usize::MAX), usize::MAX);
    }

    #[test]
    fn batch_decoder_empty_rows_clears_target_without_div_by_zero() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wstore = Arc::new(FilesystemStore::new(dir.path()).expect("fs store"));
        ArrayBuilder::new(vec![4, 2], vec![2, 2], data_type::float64(), 0.0_f64)
            .build(wstore, "/exposure")
            .expect("build")
            .store_metadata()
            .expect("store metadata");
        let rstore = Arc::new(ReadStore::open_path(dir.path()).expect("store"));
        let array = Array::open(rstore, "/exposure").expect("open");

        let mut cache = CachedRows::default();
        let mut counters = IoCounters::default();
        let options = CodecOptions::default();
        let channels = 0..1;
        let rows = 2..2;
        let mut decoder = BatchDecoder {
            options: &options,
            executor: None,
            channels: &channels,
            rows: &rows,
            next_time: None,
            cache: &mut cache,
            counters: &mut counters,
        };
        let mut target = vec![42.0_f64, 99.0_f64];
        decoder
            .read(Variable::Exposure, &array, &mut target)
            .expect("empty rows must succeed without panicking");
        assert!(target.is_empty());
        assert_eq!(counters.read_calls, 0);
        assert_eq!(counters.decode_units, 0);
    }

    #[test]
    fn cache_layouts_regular_and_rectilinear_grids() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wstore = Arc::new(FilesystemStore::new(dir.path()).expect("fs store"));
        ArrayBuilder::new(
            vec![8, 2, 4, 2],
            vec![4, 2, 4, 2],
            data_type::float32(),
            1.0_f32,
        )
        .build(wstore.clone(), "/regular")
        .expect("regular")
        .store_metadata()
        .expect("regular metadata");

        let rect_grid: zarrs::metadata::v3::MetadataV3 =
            serde_json::from_value(serde_json::json!({
                "name": "rectilinear",
                "configuration": {
                    "kind": "inline",
                    "chunk_shapes": [[2, 6], [2], [4], [2]]
                }
            }))
            .expect("rectilinear grid metadata");
        ArrayBuilder::new(vec![8, 2, 4, 2], rect_grid, data_type::float32(), 1.0_f32)
            .build(wstore, "/rect")
            .expect("rectilinear")
            .store_metadata()
            .expect("rect metadata");

        let rstore = Arc::new(ReadStore::open_path(dir.path()).expect("store"));
        let regular = Array::open(rstore.clone(), "/regular").expect("open regular");
        let rect = Array::open(rstore, "/rect").expect("open rect");

        // Two runs (0..1 and 2..3) share chunk row 0..4 on the regular grid.
        let shared = TimeRuns::matching(0..8, |t| t == 0 || t == 2);
        let layouts = cache_layouts(
            &[
                (Variable::Weights, &regular, true),
                (Variable::Flags, &rect, true),
            ],
            &(1..3),
            &shared,
        )
        .expect("cache layouts");
        // Regular: 4 times * 2 baselines * 2 channels * 2 pols * 4 B = 128 B.
        assert_eq!(layouts[Variable::Weights as usize].capacity(), 128);
        // Non-regular (rectilinear) is not cached.
        assert_eq!(layouts[Variable::Flags as usize].capacity(), 0);
    }
}
