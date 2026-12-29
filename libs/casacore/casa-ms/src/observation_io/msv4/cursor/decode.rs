// SPDX-License-Identifier: LGPL-3.0-or-later
//! Whole-slab and bounded parallel Zarr v3 decoding for [`super::Msv4Cursor`].

use std::ops::Range;
use std::sync::Mutex;

use casa_observation::{ObservationError, ReadExecutor};
use zarrs::array::{
    Array, ArrayBytes, ArrayBytesDecodeIntoTarget, ArrayBytesFixedDisjointView, ArrayMetadata,
    ArraySubset, CodecOptions,
};
use zarrs::storage::ReadableStorageTraits;

use super::super::metadata::{invalid, storage};
use super::super::read_store::ReadStore;
#[cfg(unix)]
use super::super::store::ReplacingStore;
use super::stream_decode::{
    DecodeScratch, ScratchPool, classify_array_codec, try_stream_decode_chunk,
};
use super::{Extent, subset};

/// Backing Zarr array handle decoded by a scheduled slab job.
#[derive(Clone, Copy)]
pub(super) enum DecodeArray<'a> {
    Read(&'a Array<ReadStore>),
    #[cfg(unix)]
    Held(&'a Array<ReplacingStore>),
}

/// Convert a typed `zarrs::array::Array` reference into [`DecodeArray`].
pub(super) trait IntoDecodeArray {
    fn as_decode_array(&self) -> DecodeArray<'_>;
}

impl IntoDecodeArray for Array<ReadStore> {
    fn as_decode_array(&self) -> DecodeArray<'_> {
        DecodeArray::Read(self)
    }
}

#[cfg(unix)]
impl IntoDecodeArray for Array<ReplacingStore> {
    fn as_decode_array(&self) -> DecodeArray<'_> {
        DecodeArray::Held(self)
    }
}

/// Array metadata and element layout needed to schedule or decode a subset.
#[derive(Clone, Copy)]
pub(super) struct ArrayTarget<'a> {
    pub(super) array: DecodeArray<'a>,
    pub(super) data_type: &'static str,
    pub(super) element_bytes: usize,
    pub(super) extent: Extent,
}

/// One independent time-chunk-aligned decode unit targeting a disjoint byte
/// slice of a caller's batch or scratch buffer.
pub(super) struct ChunkSliceJob<'a> {
    array: DecodeArray<'a>,
    data_type: &'static str,
    element_bytes: usize,
    subset: ArraySubset,
    destination: &'a mut [u8],
}

/// Split `[rows]` of `target` along time-chunk boundaries and push one
/// disjoint [`ChunkSliceJob`] per touched time chunk row onto `jobs`.
pub(super) fn push_time_chunk_jobs<'a>(
    target: ArrayTarget<'a>,
    rows: &Range<usize>,
    channels: &Range<usize>,
    destination: &'a mut [u8],
    jobs: &mut Vec<ChunkSliceJob<'a>>,
) -> Result<(), ObservationError> {
    match target.array {
        DecodeArray::Read(inner) => {
            push_time_chunk_jobs_inner(target, inner, rows, channels, destination, jobs)
        }
        #[cfg(unix)]
        DecodeArray::Held(inner) => {
            push_time_chunk_jobs_inner(target, inner, rows, channels, destination, jobs)
        }
    }
}

/// Decode `jobs` sequentially or across `executor`, stopping at the first error.
pub(super) fn run_decode_jobs(
    jobs: Vec<ChunkSliceJob<'_>>,
    options: &CodecOptions,
    executor: Option<&dyn ReadExecutor>,
) -> Result<(), ObservationError> {
    let concurrency = executor.map_or(1, ReadExecutor::concurrency);
    if jobs.len() <= 1 || concurrency <= 1 {
        let mut scratch = DecodeScratch::new();
        for job in jobs {
            decode_single_time_slab(job, options, &mut scratch)?;
        }
        return Ok(());
    }
    let pool = ScratchPool::new(concurrency);
    let slots: Vec<Mutex<Option<ChunkSliceJob<'_>>>> =
        jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
    executor
        .expect("checked concurrency > 1")
        .run_indexed(slots.len(), &|index| {
            let job = slots[index]
                .lock()
                .expect("decode slot lock")
                .take()
                .expect("each decode slot runs once");
            let mut scratch = pool.checkout();
            decode_single_time_slab(job, options, &mut scratch)
        })
}

/// Decode one contiguous time/channel subset of `array` into `destination`,
/// parallelizing across time chunks when `executor` provides extra lanes.
pub(super) fn decode_subset(
    target: ArrayTarget<'_>,
    rows: &Range<usize>,
    channels: &Range<usize>,
    destination: &mut [u8],
    options: &CodecOptions,
    executor: Option<&dyn ReadExecutor>,
) -> Result<(), ObservationError> {
    let mut jobs = Vec::new();
    push_time_chunk_jobs(target, rows, channels, destination, &mut jobs)?;
    run_decode_jobs(jobs, options, executor)
}

fn push_time_chunk_jobs_inner<'a, S: ReadableStorageTraits + ?Sized + 'static>(
    target: ArrayTarget<'a>,
    array: &Array<S>,
    rows: &Range<usize>,
    channels: &Range<usize>,
    destination: &'a mut [u8],
    jobs: &mut Vec<ChunkSliceJob<'a>>,
) -> Result<(), ObservationError> {
    let full_subset = subset(array, rows.clone(), channels, target.extent);
    validate_array_metadata(
        array,
        target.data_type,
        target.element_bytes,
        &full_subset,
        destination.len(),
    )?;
    if rows.is_empty() || destination.is_empty() {
        return Ok(());
    }
    let time_bytes = destination.len() / rows.len();
    let chunks = array
        .chunks_in_array_subset(&full_subset)
        .map_err(storage)?
        .ok_or_else(|| invalid("the chunk grid cannot be indexed"))?;
    let mut chunk_index = chunks.start().to_vec();
    let ct_start = chunks.start()[0];
    let ct_end = ct_start + chunks.shape()[0];
    let mut rest = destination;
    let mut cursor_t = rows.start;
    for ct in ct_start..ct_end {
        chunk_index[0] = ct;
        let chunk_sub = array.chunk_subset(&chunk_index).map_err(storage)?;
        let ct0 = chunk_sub.start()[0] as usize;
        let ct1 = ct0 + chunk_sub.shape()[0] as usize;
        let ov_t0 = rows.start.max(ct0);
        let ov_t1 = rows.end.min(ct1);
        if ov_t0 >= ov_t1 {
            continue;
        }
        if ov_t0 != cursor_t {
            return Err(invalid("chunk grid time intervals are non-contiguous"));
        }
        let slice_bytes = (ov_t1 - ov_t0) * time_bytes;
        let (head, tail) = rest.split_at_mut(slice_bytes);
        rest = tail;
        cursor_t = ov_t1;
        jobs.push(ChunkSliceJob {
            array: target.array,
            data_type: target.data_type,
            element_bytes: target.element_bytes,
            subset: subset(array, ov_t0..ov_t1, channels, target.extent),
            destination: head,
        });
    }
    if cursor_t != rows.end || !rest.is_empty() {
        return Err(invalid("chunk grid did not cover all requested times"));
    }
    Ok(())
}

fn validate_array_metadata<S: ?Sized>(
    array: &Array<S>,
    data_type: &str,
    element_bytes: usize,
    subset: &ArraySubset,
    destination_len: usize,
) -> Result<(), ObservationError> {
    let ArrayMetadata::V3(metadata) = array.metadata() else {
        return Err(invalid("not a Zarr v3 array"));
    };
    if metadata.data_type.name() != data_type
        || array.data_type().fixed_size() != Some(element_bytes)
        || destination_len != subset.num_elements_usize() * element_bytes
    {
        return Err(invalid(format!(
            "decode of {} into {data_type} elements",
            metadata.data_type.name()
        )));
    }
    Ok(())
}

fn decode_single_time_slab(
    job: ChunkSliceJob<'_>,
    options: &CodecOptions,
    scratch: &mut DecodeScratch,
) -> Result<(), ObservationError> {
    match job.array {
        DecodeArray::Read(inner) => decode_single_time_slab_inner(
            inner,
            |key| inner.storage().open_object(key),
            job.data_type,
            job.element_bytes,
            &job.subset,
            job.destination,
            options,
            scratch,
        ),
        #[cfg(unix)]
        DecodeArray::Held(inner) => decode_single_time_slab_inner(
            inner,
            |key| inner.storage().open_object(key).map_err(storage),
            job.data_type,
            job.element_bytes,
            &job.subset,
            job.destination,
            options,
            scratch,
        ),
    }
}

/// True when `rel` within a C-order physical chunk of `phys_shape` forms one
/// contiguous byte interval (all axes after the first multi-element axis are
/// full chunk extents starting at 0).
fn is_single_contiguous_range(rel_start: &[u64], rel_shape: &[u64], phys_shape: &[u64]) -> bool {
    let Some(first_multi) = rel_shape.iter().position(|&len| len > 1) else {
        return true;
    };
    (first_multi + 1..phys_shape.len())
        .all(|axis| rel_start[axis] == 0 && rel_shape[axis] == phys_shape[axis])
}

fn decode_into_direct<S: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<S>,
    subset: &ArraySubset,
    element_bytes: usize,
    destination: &mut [u8],
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let shape: Vec<u64> = subset.shape().to_vec();
    let cells = unsafe_cell_slice::UnsafeCellSlice::new(destination);
    // SAFETY: the view covers the whole destination, which this job
    // borrows exclusively, so no other view of these bytes exists; the
    // element size matches the array's checked fixed size.
    let mut view = unsafe {
        ArrayBytesFixedDisjointView::new(
            cells,
            element_bytes,
            &shape,
            ArraySubset::new_with_shape(shape.clone()),
        )
    }
    .map_err(storage)?;
    array
        .retrieve_array_subset_into_opt(
            subset,
            ArrayBytesDecodeIntoTarget::Fixed(&mut view),
            options,
        )
        .map_err(storage)
}

#[allow(clippy::too_many_arguments)]
fn decode_single_time_slab_inner<S: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<S>,
    open_object: impl Fn(
        &zarrs::storage::StoreKey,
    ) -> Result<Option<(std::fs::File, u64)>, ObservationError>,
    data_type: &str,
    element_bytes: usize,
    job_subset: &ArraySubset,
    destination: &mut [u8],
    options: &CodecOptions,
    scratch: &mut DecodeScratch,
) -> Result<(), ObservationError> {
    validate_array_metadata(
        array,
        data_type,
        element_bytes,
        job_subset,
        destination.len(),
    )?;
    if destination.is_empty() {
        return Ok(());
    }
    let chunks = array
        .chunks_in_array_subset(job_subset)
        .map_err(storage)?
        .ok_or_else(|| invalid("the chunk grid cannot be indexed"))?;
    let dst_shape = usize_vec(job_subset.shape());
    if chunks.num_elements_usize() == 1 {
        let chunk_indices = chunks.start();
        let chunk_subset = array.chunk_subset(chunk_indices).map_err(storage)?;
        let phys_shape_usize = array.chunk_shape_usize(chunk_indices).map_err(storage)?;
        let overlap = chunk_subset.overlap(job_subset).map_err(storage)?;
        let rel = overlap.relative_to(chunk_subset.start()).map_err(storage)?;
        let dst_origin = overlap.relative_to(job_subset.start()).map_err(storage)?;
        let rel_start = usize_vec(rel.start());
        let copy_shape = usize_vec(rel.shape());
        let dst_off = usize_vec(dst_origin.start());
        if try_stream_decode_chunk(
            array,
            &open_object,
            chunk_indices,
            &phys_shape_usize,
            &rel_start,
            &copy_shape,
            destination,
            &dst_shape,
            &dst_off,
            element_bytes,
            scratch,
        )? {
            return Ok(());
        }
        let phys_shape_u64: Vec<u64> = phys_shape_usize.iter().map(|&d| d as u64).collect();
        if is_single_contiguous_range(rel.start(), rel.shape(), &phys_shape_u64) {
            return decode_into_direct(array, job_subset, element_bytes, destination, options);
        }
        return decode_chunk_into_slice_zarrs(
            array,
            chunk_indices,
            &phys_shape_usize,
            &rel,
            &copy_shape,
            destination,
            &dst_shape,
            &dst_off,
            element_bytes,
            options,
        );
    }

    for chunk_indices in &chunks.indices() {
        decode_chunk_into_slice(
            array,
            &open_object,
            &chunk_indices,
            job_subset,
            element_bytes,
            destination,
            &dst_shape,
            options,
            scratch,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_chunk_into_slice<S: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<S>,
    open_object: impl Fn(
        &zarrs::storage::StoreKey,
    ) -> Result<Option<(std::fs::File, u64)>, ObservationError>,
    chunk_indices: &[u64],
    job_subset: &ArraySubset,
    element_bytes: usize,
    destination: &mut [u8],
    dst_shape: &[usize],
    options: &CodecOptions,
    scratch: &mut DecodeScratch,
) -> Result<(), ObservationError> {
    let chunk_subset = array.chunk_subset(chunk_indices).map_err(storage)?;
    let phys_shape = array.chunk_shape_usize(chunk_indices).map_err(storage)?;
    let overlap = chunk_subset.overlap(job_subset).map_err(storage)?;
    if overlap.num_elements() == 0 {
        return Ok(());
    }
    let rel = overlap.relative_to(chunk_subset.start()).map_err(storage)?;
    let dst_origin = overlap.relative_to(job_subset.start()).map_err(storage)?;
    let rel_start = usize_vec(rel.start());
    let copy_shape = usize_vec(rel.shape());
    let dst_off = usize_vec(dst_origin.start());
    if try_stream_decode_chunk(
        array,
        open_object,
        chunk_indices,
        &phys_shape,
        &rel_start,
        &copy_shape,
        destination,
        dst_shape,
        &dst_off,
        element_bytes,
        scratch,
    )? {
        return Ok(());
    }
    decode_chunk_into_slice_zarrs(
        array,
        chunk_indices,
        &phys_shape,
        &rel,
        &copy_shape,
        destination,
        dst_shape,
        &dst_off,
        element_bytes,
        options,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_chunk_into_slice_zarrs<S: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<S>,
    chunk_indices: &[u64],
    phys_shape: &[usize],
    rel: &ArraySubset,
    copy_shape: &[usize],
    destination: &mut [u8],
    dst_shape: &[usize],
    dst_off: &[usize],
    element_bytes: usize,
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let rt0 = rel.start()[0];
    let rt_len = rel.shape()[0];
    if (rt0 == 0 && rt_len as usize == phys_shape[0])
        || classify_array_codec(array, element_bytes)
            .needs_whole_fallback(phys_shape.iter().product::<usize>() * element_bytes)
    {
        if let Some(bytes) = array
            .retrieve_chunk_if_exists_opt::<ArrayBytes<'static>>(chunk_indices, options)
            .map_err(storage)?
        {
            let raw = bytes.into_fixed().map_err(storage)?;
            let src_off = usize_vec(rel.start());
            copy_nd_slice(
                (&raw, phys_shape, &src_off),
                (destination, dst_shape, dst_off),
                copy_shape,
                element_bytes,
            );
        } else if !array.data_type().is_optional() && array.fill_value().size() == element_bytes {
            fill_nd_slice(
                array.fill_value().as_ne_bytes(),
                (destination, dst_shape, dst_off),
                copy_shape,
            );
        } else {
            let bytes = array
                .retrieve_chunk_opt::<ArrayBytes<'static>>(chunk_indices, options)
                .map_err(storage)?;
            let raw = bytes.into_fixed().map_err(storage)?;
            let src_off = usize_vec(rel.start());
            copy_nd_slice(
                (&raw, phys_shape, &src_off),
                (destination, dst_shape, dst_off),
                copy_shape,
                element_bytes,
            );
        }
        return Ok(());
    }
    // Decode one whole contiguous time slab `[rt0..rt0+rt_len, full inner...]`
    // so uncompressed stores issue one read and Blosc decompresses one run.
    let mut slab_start = vec![0_u64; phys_shape.len()];
    slab_start[0] = rt0;
    let mut slab_shape: Vec<u64> = phys_shape.iter().map(|&d| d as u64).collect();
    slab_shape[0] = rt_len;
    let slab_subset = ArraySubset::new_with_start_shape(slab_start, slab_shape).map_err(storage)?;
    let bytes = array
        .retrieve_chunk_subset_opt::<ArrayBytes<'static>>(chunk_indices, &slab_subset, options)
        .map_err(storage)?;
    let raw = bytes.into_fixed().map_err(storage)?;
    let mut src_shape = phys_shape.to_vec();
    src_shape[0] = rt_len as usize;
    let mut src_off = usize_vec(rel.start());
    src_off[0] = 0;
    copy_nd_slice(
        (&raw, &src_shape, &src_off),
        (destination, dst_shape, dst_off),
        copy_shape,
        element_bytes,
    );
    Ok(())
}

fn usize_vec(values: &[u64]) -> Vec<usize> {
    values.iter().map(|&v| v as usize).collect()
}

fn c_strides_bytes(shape: &[usize], element_bytes: usize) -> Vec<usize> {
    let mut strides = vec![element_bytes; shape.len()];
    for axis in (1..shape.len()).rev() {
        strides[axis - 1] = strides[axis] * shape[axis];
    }
    strides
}

fn byte_offset(offset: &[usize], strides: &[usize]) -> usize {
    offset
        .iter()
        .zip(strides)
        .map(|(&idx, &stride)| idx * stride)
        .sum()
}

fn copy_nd_slice(
    (src, src_shape, src_off): (&[u8], &[usize], &[usize]),
    (dst, dst_shape, dst_off): (&mut [u8], &[usize], &[usize]),
    copy_shape: &[usize],
    element_bytes: usize,
) {
    let rank = copy_shape.len();
    let mut outer_rank = rank - 1;
    let mut run_elems = copy_shape[outer_rank];
    while outer_rank > 0
        && copy_shape[outer_rank] == src_shape[outer_rank]
        && copy_shape[outer_rank] == dst_shape[outer_rank]
    {
        debug_assert_eq!(src_off[outer_rank], 0);
        debug_assert_eq!(dst_off[outer_rank], 0);
        outer_rank -= 1;
        run_elems *= copy_shape[outer_rank];
    }
    let run_bytes = run_elems * element_bytes;
    let src_strides = c_strides_bytes(src_shape, element_bytes);
    let dst_strides = c_strides_bytes(dst_shape, element_bytes);
    let src_base = byte_offset(src_off, &src_strides);
    let dst_base = byte_offset(dst_off, &dst_strides);
    match outer_rank {
        0 => dst[dst_base..dst_base + run_bytes]
            .copy_from_slice(&src[src_base..src_base + run_bytes]),
        1 => {
            let (s0, d0) = (src_strides[0], dst_strides[0]);
            for i0 in 0..copy_shape[0] {
                let sb = src_base + i0 * s0;
                let db = dst_base + i0 * d0;
                dst[db..db + run_bytes].copy_from_slice(&src[sb..sb + run_bytes]);
            }
        }
        2 => {
            let (s0, s1) = (src_strides[0], src_strides[1]);
            let (d0, d1) = (dst_strides[0], dst_strides[1]);
            for i0 in 0..copy_shape[0] {
                let sb0 = src_base + i0 * s0;
                let db0 = dst_base + i0 * d0;
                for i1 in 0..copy_shape[1] {
                    let sb = sb0 + i1 * s1;
                    let db = db0 + i1 * d1;
                    dst[db..db + run_bytes].copy_from_slice(&src[sb..sb + run_bytes]);
                }
            }
        }
        _ => copy_outer_recursive(
            (src, &src_strides[..outer_rank], src_base),
            (dst, &dst_strides[..outer_rank], dst_base),
            &copy_shape[..outer_rank],
            run_bytes,
        ),
    }
}

fn copy_outer_recursive(
    (src, src_strides, src_base): (&[u8], &[usize], usize),
    (dst, dst_strides, dst_base): (&mut [u8], &[usize], usize),
    dims: &[usize],
    run_bytes: usize,
) {
    if dims.is_empty() {
        dst[dst_base..dst_base + run_bytes].copy_from_slice(&src[src_base..src_base + run_bytes]);
        return;
    }
    let (&extent, rest_dims) = dims.split_first().expect("non-empty dims");
    let (&s_stride, rest_s) = src_strides.split_first().expect("non-empty src strides");
    let (&d_stride, rest_d) = dst_strides.split_first().expect("non-empty dst strides");
    for i in 0..extent {
        copy_outer_recursive(
            (src, rest_s, src_base + i * s_stride),
            (dst, rest_d, dst_base + i * d_stride),
            rest_dims,
            run_bytes,
        );
    }
}

pub(super) fn fill_nd_slice(
    elem: &[u8],
    (dst, dst_shape, dst_off): (&mut [u8], &[usize], &[usize]),
    copy_shape: &[usize],
) {
    let elem_bytes = elem.len();
    let rank = copy_shape.len();
    let mut outer_rank = rank - 1;
    let mut run_elems = copy_shape[outer_rank];
    while outer_rank > 0 && copy_shape[outer_rank] == dst_shape[outer_rank] {
        debug_assert_eq!(dst_off[outer_rank], 0);
        outer_rank -= 1;
        run_elems *= copy_shape[outer_rank];
    }
    let run_bytes = run_elems * elem_bytes;
    let dst_strides = c_strides_bytes(dst_shape, elem_bytes);
    let dst_base = byte_offset(dst_off, &dst_strides);
    fill_outer_recursive(
        elem,
        (dst, &dst_strides[..outer_rank], dst_base),
        &copy_shape[..outer_rank],
        run_bytes,
    );
}

fn fill_outer_recursive(
    elem: &[u8],
    (dst, dst_strides, dst_base): (&mut [u8], &[usize], usize),
    dims: &[usize],
    run_bytes: usize,
) {
    if dims.is_empty() {
        let slice = &mut dst[dst_base..dst_base + run_bytes];
        if elem.len() == 1 {
            slice.fill(elem[0]);
        } else {
            for cell in slice.chunks_exact_mut(elem.len()) {
                cell.copy_from_slice(elem);
            }
        }
        return;
    }
    let (&extent, rest_dims) = dims.split_first().expect("non-empty dims");
    let (&d_stride, rest_d) = dst_strides.split_first().expect("non-empty dst strides");
    for i in 0..extent {
        fill_outer_recursive(
            elem,
            (dst, rest_d, dst_base + i * d_stride),
            rest_dims,
            run_bytes,
        );
    }
}
