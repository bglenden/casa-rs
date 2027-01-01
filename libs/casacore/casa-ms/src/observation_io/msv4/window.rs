// SPDX-License-Identifier: LGPL-3.0-or-later
//! An update's held window: the values patches assign to one chunk-row of
//! times of one variable (every baseline and product, and the channel
//! chunks the traversal reaches), held until the traversal moves past those
//! times and then written chunk by chunk.
//!
//! A chunk every element of which the patches assigned is encoded from the
//! window and replaces the stored one without reading it; a chunk they
//! assigned only partly is read once, merged and replaced; a chunk they did
//! not touch is left alone. So batches in time order read each partly
//! covered chunk at most once per window, whatever their size, and a pass
//! that supplies whole chunks reads nothing. The window counts the elements
//! assigned in each chunk as it goes, so writing it visits only the chunks
//! touched.
//!
//! The window holds what the creation writer holds for a chunk it covers
//! partly ([`super::write`]): at most one chunk-row of times of the
//! variable over the channels held, reported as
//! [`UpdateReport::held_bytes`](casa_observation::UpdateReport) for the
//! producer to budget beside its batches. An updater dropped without
//! finishing discards what its windows hold.

use std::ops::Range;

use casa_observation::ObservationError;
use num_complex::Complex32;
use zarrs::array::{Array, CodecOptions, Element, FromArrayBytes};

use super::metadata::{invalid, storage};
use super::store::ReplacingStore;

/// An element type the update writes, with its fill value from the array's
/// native-endian fill bytes.
pub(super) trait Cell: Element + Copy + Send + Sync + 'static {
    fn from_fill(bytes: &[u8]) -> Result<Self, ObservationError>;
}

impl Cell for Complex32 {
    fn from_fill(bytes: &[u8]) -> Result<Self, ObservationError> {
        let [r0, r1, r2, r3, i0, i1, i2, i3] = *bytes else {
            return Err(invalid(format!(
                "complex64 fill value has {} bytes, expected 8",
                bytes.len()
            )));
        };
        Ok(Complex32::new(
            f32::from_ne_bytes([r0, r1, r2, r3]),
            f32::from_ne_bytes([i0, i1, i2, i3]),
        ))
    }
}

impl Cell for bool {
    fn from_fill(bytes: &[u8]) -> Result<Self, ObservationError> {
        let [byte] = *bytes else {
            return Err(invalid(format!(
                "bool fill value has {} bytes, expected 1",
                bytes.len()
            )));
        };
        Ok(byte != 0)
    }
}

impl Cell for f32 {
    fn from_fill(bytes: &[u8]) -> Result<Self, ObservationError> {
        let [b0, b1, b2, b3] = *bytes else {
            return Err(invalid(format!(
                "float32 fill value has {} bytes, expected 4",
                bytes.len()
            )));
        };
        Ok(f32::from_ne_bytes([b0, b1, b2, b3]))
    }
}

/// The values assigned to one chunk-row of times.
struct Held<T> {
    /// The row's chunk index along time.
    row: u64,
    /// The dataset times it holds.
    times: Range<usize>,
    /// `[time, baseline, channel, product]` over the held channels and
    /// every baseline and product.
    values: Vec<T>,
    /// Which elements a patch assigned.
    assigned: Vec<bool>,
    /// Elements assigned in each chunk of the row, `[baseline chunk,
    /// channel chunk, product chunk]` over the held channel chunks.
    counts: Vec<usize>,
}

/// One variable's held window (module documentation).
pub(super) struct Window<T: Cell> {
    array: Array<ReplacingStore>,
    /// The array's shape `[time, baseline, channel, product]`.
    shape: [usize; 4],
    /// The regular chunk shape.
    chunk: [usize; 4],
    /// The chunk grid's shape.
    grid: [usize; 4],
    /// The channels held: whole channel chunks.
    channels: Range<usize>,
    fill: T,
    held: Option<Held<T>>,
}

impl<T: Cell> Window<T>
where
    Vec<T>: FromArrayBytes,
{
    pub(super) fn variable(&self) -> &str {
        self.array.path().as_str()
    }

    /// Bind a window to an array whose layout is already available.
    pub(super) fn new(
        array: Array<ReplacingStore>,
        channels: Range<usize>,
    ) -> Result<Self, ObservationError> {
        let path = array.path();
        if array.chunk_grid().metadata().name() != "regular" {
            return Err(ObservationError::Unsupported {
                what: "updating an MSv4 variable with a non-regular chunk grid",
            });
        }
        let dims = |values: &[u64]| -> Result<[usize; 4], ObservationError> {
            let values: Vec<usize> = values
                .iter()
                .map(|&n| {
                    usize::try_from(n).map_err(|_| {
                        invalid(format!("{path} extent {n} exceeds addressable memory"))
                    })
                })
                .collect::<Result<_, _>>()?;
            values
                .try_into()
                .map_err(|_| invalid(format!("{path} is not four-dimensional")))
        };
        let shape = dims(array.shape())?;
        let chunk = dims(
            &array
                .chunk_shape(&[0, 0, 0, 0])
                .map_err(storage)?
                .iter()
                .map(|n| n.get())
                .collect::<Vec<_>>(),
        )?;
        let grid = dims(array.chunk_grid_shape())?;
        if channels.is_empty() || channels.end > shape[2] {
            return Err(invalid(format!("channels {channels:?} are not {path}'s")));
        }
        let start = channels.start / chunk[2] * chunk[2];
        let end = channels
            .end
            .div_ceil(chunk[2])
            .saturating_mul(chunk[2])
            .min(shape[2]);
        let fill = T::from_fill(array.fill_value().as_ne_bytes())?;
        Ok(Self {
            array,
            shape,
            chunk,
            grid,
            channels: start..end,
            fill,
            held: None,
        })
    }

    /// The grid times `times` widened to whole chunk rows of the variable:
    /// the times whose chunks writing `times` may replace.
    pub(super) fn chunk_rows(&self, times: Range<usize>) -> Range<usize> {
        if times.is_empty() {
            return times;
        }
        let clamped_start = times.start.min(self.shape[0]);
        let clamped_end = times.end.min(self.shape[0]);
        if clamped_start >= clamped_end {
            return clamped_start..clamped_start;
        }
        let rows = self.chunk[0];
        clamped_start / rows * rows
            ..clamped_end
                .div_ceil(rows)
                .saturating_mul(rows)
                .min(self.shape[0])
    }

    /// The most bytes the window holds: one chunk-row of the variable over
    /// the held channels, its assignment marks and chunk counts.
    pub(super) fn held_bytes(&self) -> usize {
        let [_, baselines, _, products] = self.shape;
        self.chunk[0]
            .saturating_mul(baselines)
            .saturating_mul(self.channels.len())
            .saturating_mul(products)
            .saturating_mul(size_of::<T>().saturating_add(1))
            .saturating_add(self.chunk_count().saturating_mul(size_of::<usize>()))
    }

    /// The binding owns an array metadata copy. Replacement holds a
    /// decoded chunk beside the encoder's output capacity. Use the larger
    /// of Zstd's compression bound and Blosc's 16-byte overhead for all codecs.
    pub(super) fn workspace_bytes(&self) -> (usize, usize) {
        let raw = self
            .chunk
            .iter()
            .fold(size_of::<T>(), |n, &d| n.saturating_mul(d));
        let encoded = zstd_safe::compress_bound(raw).max(raw.saturating_add(16));
        (
            super::opening::handle_bytes(&self.array),
            raw.saturating_add(encoded),
        )
    }

    /// Chunks in one row over the held channels.
    fn chunk_count(&self) -> usize {
        self.grid[1]
            .saturating_mul(self.channels.len().div_ceil(self.chunk[2]))
            .saturating_mul(self.grid[3])
    }

    fn checked_chunk_count(&self) -> Result<usize, ObservationError> {
        self.grid[1]
            .checked_mul(self.channels.len().div_ceil(self.chunk[2]))
            .and_then(|count| count.checked_mul(self.grid[3]))
            .ok_or_else(|| {
                invalid(format!(
                    "{} row chunk count overflows usize",
                    self.variable()
                ))
            })
    }

    fn ensure_row(
        &mut self,
        row: u64,
        options: &CodecOptions,
    ) -> Result<&mut Held<T>, ObservationError> {
        if self.held.as_ref().is_none_or(|held| held.row != row) {
            self.flush(options)?;
            let row_usize = usize::try_from(row).map_err(|_| {
                invalid(format!(
                    "{} chunk row {row} overflows usize",
                    self.variable()
                ))
            })?;
            let start = row_usize.checked_mul(self.chunk[0]).ok_or_else(|| {
                invalid(format!("{} chunk row origin overflows", self.variable()))
            })?;
            let held_times = start..start.saturating_add(self.chunk[0]).min(self.shape[0]);
            let [_, baselines, _, all_products] = self.shape;
            let len = held_times
                .len()
                .checked_mul(baselines)
                .and_then(|n| n.checked_mul(self.channels.len()))
                .and_then(|n| n.checked_mul(all_products))
                .ok_or_else(|| {
                    invalid(format!(
                        "{} held window buffer overflows usize",
                        self.variable()
                    ))
                })?;
            let counts = self.checked_chunk_count()?;
            self.held = Some(Held {
                row,
                times: held_times,
                values: vec![self.fill; len],
                assigned: vec![false; len],
                counts: vec![0; counts],
            });
        }
        Ok(self.held.as_mut().expect("opened"))
    }

    /// Assign `value(sample, channel, product)` (`None` keeps what is
    /// stored) for dataset times `times`, every baseline, the array's
    /// channels `channels` and products `products`; a sample is a time's
    /// baselines in order, from `times.start`.
    pub(super) fn assign(
        &mut self,
        times: Range<usize>,
        channels: Range<usize>,
        products: &[usize],
        options: &CodecOptions,
        value: impl Fn(usize, usize, usize) -> Option<T>,
    ) -> Result<(), ObservationError> {
        let [total, baselines, _, all_products] = self.shape;
        if !times.is_empty() && times.end > total {
            return Err(crate::observation_io::update::request_error(format!(
                "times {times:?} exceed {} length {total}",
                self.variable()
            )));
        }
        if channels.start < self.channels.start || channels.end > self.channels.end {
            return Err(crate::observation_io::update::request_error(format!(
                "channels {channels:?} are outside the window's {:?}",
                self.channels
            )));
        }
        if products.iter().any(|&product| product >= all_products) {
            return Err(crate::observation_io::update::request_error(format!(
                "products {products:?} exceed {} length {all_products}",
                self.variable()
            )));
        }
        let held_channels = self.channels.len();
        let channel_start = self.channels.start;
        let chunk = self.chunk;
        let product_grid = self.grid[3];
        let channel_chunks = held_channels.div_ceil(chunk[2]);
        for time in times.clone() {
            let row = (time / chunk[0]) as u64;
            let held = self.ensure_row(row, options)?;
            for baseline in 0..baselines {
                let sample = (time - times.start) * baselines + baseline;
                let base = ((time - held.times.start) * baselines + baseline) * held_channels;
                let baseline_chunk = baseline / chunk[1];
                for (channel_index, channel) in channels.clone().enumerate() {
                    let local = channel - channel_start;
                    let chunks =
                        (baseline_chunk * channel_chunks + local / chunk[2]) * product_grid;
                    for (product_index, product) in products.iter().enumerate() {
                        if let Some(new) = value(sample, channel_index, product_index) {
                            let element = (base + local) * all_products + product;
                            held.values[element] = new;
                            if !held.assigned[element] {
                                held.assigned[element] = true;
                                held.counts[chunks + product / chunk[3]] += 1;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Assign contiguous, complete product rows without per-element indexing.
    /// Return false when the patch needs the general masked/reordered path.
    pub(super) fn assign_contiguous(
        &mut self,
        times: Range<usize>,
        channels: Range<usize>,
        products: &[usize],
        options: &CodecOptions,
        values: &[T],
    ) -> Result<bool, ObservationError> {
        let [total, baselines, _, all_products] = self.shape;
        if !times.is_empty() && times.end > total {
            return Err(crate::observation_io::update::request_error(format!(
                "times {times:?} exceed {} length {total}",
                self.variable()
            )));
        }
        if channels != self.channels
            || self.grid[3] != 1
            || !products.iter().copied().eq(0..all_products)
        {
            return Ok(false);
        }
        let Some(time_width) = baselines
            .checked_mul(self.channels.len())
            .and_then(|n| n.checked_mul(all_products))
        else {
            return Ok(false);
        };
        if times.len().checked_mul(time_width) != Some(values.len()) {
            return Ok(false);
        }
        let held_channels = self.channels.len();
        let chunk = self.chunk;
        let channel_chunks = held_channels.div_ceil(chunk[2]);
        for time in times.clone() {
            let row = (time / chunk[0]) as u64;
            let held = self.ensure_row(row, options)?;
            let destination = (time - held.times.start) * time_width;
            let source = (time - times.start) * time_width;
            held.values[destination..destination + time_width]
                .copy_from_slice(&values[source..source + time_width]);
            for baseline in 0..baselines {
                for channel_chunk in 0..channel_chunks {
                    let first = channel_chunk * chunk[2];
                    let end = (first + chunk[2]).min(held_channels);
                    let start = destination + (baseline * held_channels + first) * all_products;
                    let stop = destination + (baseline * held_channels + end) * all_products;
                    let marks = &mut held.assigned[start..stop];
                    let added = marks.iter().filter(|&&assigned| !assigned).count();
                    marks.fill(true);
                    let chunk_index = baseline / chunk[1] * channel_chunks + channel_chunk;
                    held.counts[chunk_index] += added;
                }
            }
        }
        Ok(true)
    }

    /// Write what is held, chunk by chunk, and hold nothing.
    pub(super) fn flush(&mut self, options: &CodecOptions) -> Result<(), ObservationError> {
        let Some(held) = self.held.take() else {
            return Ok(());
        };
        let store = self.array.storage();
        let first_channel_chunk = self.channels.start / self.chunk[2];
        let channel_chunks = self.channels.len().div_ceil(self.chunk[2]);
        for (index, count) in held.counts.iter().enumerate() {
            if *count == 0 {
                continue;
            }
            let product = index % self.grid[3];
            let channel = index / self.grid[3] % channel_chunks;
            let baseline = index / self.grid[3] / channel_chunks;
            let indices = [
                held.row,
                baseline as u64,
                (first_channel_chunk + channel) as u64,
                product as u64,
            ];
            self.write_chunk(&held, indices, *count, options)?;
            store.sync_after_chunk().map_err(storage)?;
        }
        Ok(())
    }

    /// Write chunk `indices` of `held`'s row, of which `assigned` elements
    /// are assigned: from the window when every in-array element is,
    /// merged into the stored chunk otherwise.
    fn write_chunk(
        &self,
        held: &Held<T>,
        indices: [u64; 4],
        assigned: usize,
        options: &CodecOptions,
    ) -> Result<(), ObservationError> {
        let bounded = self.array.chunk_subset_bounded(&indices).map_err(storage)?;
        let start: Vec<usize> = bounded
            .start()
            .iter()
            .map(|&n| {
                usize::try_from(n).map_err(|_| {
                    invalid(format!(
                        "{} chunk origin {n} exceeds addressable memory",
                        self.variable()
                    ))
                })
            })
            .collect::<Result<_, _>>()?;
        let extent = bounded.shape_usize();
        let shape = self.array.chunk_shape_usize(&indices).map_err(storage)?;
        let [_, baselines, _, products] = self.shape;
        let held_channels = self.channels.len();
        let extent_len = extent
            .iter()
            .try_fold(1_usize, |acc, &d| acc.checked_mul(d))
            .ok_or_else(|| invalid(format!("{} chunk extent overflows usize", self.variable())))?;
        let chunk_len = shape
            .iter()
            .try_fold(1_usize, |acc, &d| acc.checked_mul(d))
            .ok_or_else(|| invalid(format!("{} chunk shape overflows usize", self.variable())))?;
        let whole = assigned == extent_len;
        // A complete, unpadded chunk can borrow the held values if it is
        // contiguous across the window's time, baseline, channel and
        // product axes. Publication still happens at the window's flush.
        if whole
            && extent == shape
            && start[3] == 0
            && extent[3] == products
            && start[2] == self.channels.start
            && extent[2] == held_channels
            && (extent[0] == 1 || (start[1] == 0 && extent[1] == baselines))
        {
            let offset =
                ((start[0] - held.times.start) * baselines + start[1]) * held_channels * products;
            return self
                .array
                .store_chunk_opt(&indices, &held.values[offset..offset + assigned], options)
                .map_err(storage);
        }
        let mut chunk: Vec<T> = if whole {
            vec![self.fill; chunk_len]
        } else {
            let retrieved = self
                .array
                .retrieve_chunk_opt::<Vec<T>>(&indices, options)
                .map_err(storage)?;
            if retrieved.len() != chunk_len {
                return Err(invalid(format!(
                    "{} chunk {:?} decoded {} elements, expected {chunk_len}",
                    self.variable(),
                    indices,
                    retrieved.len()
                )));
            }
            retrieved
        };
        for t in 0..extent[0] {
            for b in 0..extent[1] {
                let row = ((start[0] + t - held.times.start) * baselines + start[1] + b)
                    * held_channels
                    + start[2]
                    - self.channels.start;
                // When the chunk is fully assigned, every in-array element
                // is present and the assignment marks need no further checks.
                if whole && start[3] == 0 && extent[3] == products && shape[3] == products {
                    let element = row * products;
                    let at = (t * shape[1] + b) * shape[2] * products;
                    let len = extent[2] * products;
                    chunk[at..at + len].copy_from_slice(&held.values[element..element + len]);
                    continue;
                }
                for f in 0..extent[2] {
                    let element = (row + f) * products + start[3];
                    let at = ((t * shape[1] + b) * shape[2] + f) * shape[3];
                    for p in 0..extent[3] {
                        if held.assigned[element + p] {
                            chunk[at + p] = held.values[element + p];
                        }
                    }
                }
            }
        }
        self.array
            .store_chunk_opt(&indices, chunk.as_slice(), options)
            .map_err(storage)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs::File;
    use std::sync::Arc;

    use zarrs::array::{ArrayBuilder, data_type};

    use super::*;

    fn test_store() -> (tempfile::TempDir, Arc<ReplacingStore>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let fd = Arc::new(File::open(dir.path()).expect("dir fd"));
        let store = Arc::new(ReplacingStore::new(fd).expect("store"));
        (dir, store)
    }

    #[test]
    fn cell_from_fill_rejects_wrong_byte_lengths() {
        assert!(matches!(
            Complex32::from_fill(&[0; 4]),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            bool::from_fill(&[]),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            f32::from_fill(&[0; 3]),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(bool::from_fill(&[1]).unwrap());
        assert!(!bool::from_fill(&[0]).unwrap());
        assert_eq!(f32::from_fill(&2.5_f32.to_ne_bytes()).unwrap(), 2.5);
    }

    #[test]
    fn window_saturates_oversized_extents_and_clamps_chunk_rows() {
        let (_dir, store) = test_store();
        let big = 1_u64 << 30;
        let array = ArrayBuilder::new(
            vec![big, big, big, 4],
            vec![big, 1, 1, 1],
            data_type::float32(),
            0.0_f32,
        )
        .build(store, "/BIG")
        .expect("array");
        let window = Window::<f32>::new(array, 0..1024).expect("window");
        assert_eq!(window.held_bytes(), usize::MAX);
        assert_eq!(window.chunk_count(), 1_usize << 42);
        // Oversized ranges clamp without overflow or inversion.
        assert_eq!(
            window.chunk_rows((big as usize + 5)..usize::MAX),
            big as usize..big as usize
        );
        assert_eq!(window.chunk_rows(0..usize::MAX), 0..big as usize);
    }

    #[test]
    fn window_rejects_non_regular_chunk_grid_and_oob_assign() {
        let (_dir, store) = test_store();
        let rectilinear_grid: zarrs::metadata::v3::MetadataV3 =
            serde_json::from_value(serde_json::json!({
                "name": "rectilinear",
                "configuration": {
                    "kind": "inline",
                    "chunk_shapes": [[2, 2], [2], [4], [2]]
                }
            }))
            .expect("rectilinear metadata");
        let rectilinear = ArrayBuilder::new(
            vec![4, 2, 4, 2],
            rectilinear_grid,
            data_type::float32(),
            0.0_f32,
        )
        .build(Arc::clone(&store), "/RECT")
        .expect("rectilinear array");
        assert!(matches!(
            Window::<f32>::new(rectilinear, 0..4),
            Err(ObservationError::Unsupported { .. })
        ));

        let regular = ArrayBuilder::new(
            vec![4, 2, 4, 2],
            vec![2, 2, 2, 2],
            data_type::float32(),
            0.0_f32,
        )
        .build(store, "/REG")
        .expect("regular array");
        let mut window = Window::<f32>::new(regular, 0..4).expect("window");
        let opts = super::super::codec_options();
        assert!(matches!(
            window.assign(3..5, 0..4, &[0, 1], &opts, |_, _, _| Some(1.0)),
            Err(ObservationError::InvalidRequest { .. })
        ));
        assert!(matches!(
            window.assign(0..2, 0..4, &[0, 2], &opts, |_, _, _| Some(1.0)),
            Err(ObservationError::InvalidRequest { .. })
        ));
        assert!(matches!(
            window.assign_contiguous(3..5, 0..4, &[0, 1], &opts, &[1.0; 32]),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }
}
