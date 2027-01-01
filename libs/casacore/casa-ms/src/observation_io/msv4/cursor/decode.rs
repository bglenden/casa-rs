// SPDX-License-Identifier: LGPL-3.0-or-later
//! Whole-slab and bounded parallel Zarr v3 decoding for [`super::Msv4Cursor`].

use std::ops::Range;
use std::sync::Mutex;

use casa_observation::{ObservationError, ReadExecutor};
use zarrs::array::{
    Array, ArrayBytes, ArrayBytesDecodeIntoTarget, ArrayBytesFixedDisjointView, ArrayMetadata,
    ArraySubset, CodecOptions, CodecTraits,
};
use zarrs::storage::ReadableStorageTraits;

use super::super::metadata::{invalid, storage};
use super::super::read_store::ReadStore;
#[cfg(unix)]
use super::super::store::ReplacingStore;
use super::stream_decode::{
    DecodeScratch, ScratchPool, checked_byte_len, is_contiguous_usize, try_stream_decode_chunk,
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
    if chunks.dimensionality() == 0 {
        return Err(invalid("the chunk grid has zero dimensions"));
    }
    let mut chunk_index = chunks.start().to_vec();
    let ct_start = chunks.start()[0];
    let ct_end = ct_start
        .checked_add(chunks.shape()[0])
        .ok_or_else(|| invalid("chunk grid time range overflows u64"))?;
    let rows_start_u64 = rows.start as u64;
    let rows_end_u64 = rows.end as u64;
    let mut rest = destination;
    let mut cursor_t = rows.start;
    for ct in ct_start..ct_end {
        chunk_index[0] = ct;
        let chunk_sub = array.chunk_subset(&chunk_index).map_err(storage)?;
        let ct0_u64 = chunk_sub.start()[0];
        let ct1_u64 = ct0_u64.saturating_add(chunk_sub.shape()[0]);
        let ov_t0_u64 = rows_start_u64.max(ct0_u64);
        let ov_t1_u64 = rows_end_u64.min(ct1_u64);
        if ov_t0_u64 >= ov_t1_u64 {
            continue;
        }
        let ov_t0 =
            usize::try_from(ov_t0_u64).map_err(|_| invalid("chunk time offset overflows usize"))?;
        let ov_t1 =
            usize::try_from(ov_t1_u64).map_err(|_| invalid("chunk time offset overflows usize"))?;
        if ov_t0 != cursor_t {
            return Err(invalid("chunk grid time intervals are non-contiguous"));
        }
        let slice_bytes = (ov_t1 - ov_t0)
            .checked_mul(time_bytes)
            .ok_or_else(|| invalid("time slice byte count overflows usize"))?;
        if slice_bytes > rest.len() {
            return Err(invalid("chunk grid time intervals exceed destination size"));
        }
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
    let expected_bytes = subset
        .num_elements()
        .checked_mul(element_bytes as u64)
        .and_then(|bytes| usize::try_from(bytes).ok());
    if metadata.data_type.name() != data_type
        || array.data_type().fixed_size() != Some(element_bytes)
        || expected_bytes != Some(destination_len)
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
    let chunk_count = chunks.num_elements();
    if chunk_count == 0 {
        return Err(invalid("chunk grid did not cover requested subset"));
    }
    let dst_shape = try_usize_vec(job_subset.shape())?;
    let expected_elements = job_subset.num_elements();
    if chunk_count == 1 {
        let covered = decode_chunk_into_slice(
            array,
            &open_object,
            chunks.start(),
            job_subset,
            element_bytes,
            destination,
            &dst_shape,
            options,
            scratch,
            true,
        )?;
        if covered != expected_elements {
            return Err(invalid("chunk grid did not cover requested subset"));
        }
        return Ok(());
    }

    let mut covered = 0_u64;
    for chunk_indices in &chunks.indices() {
        let part = decode_chunk_into_slice(
            array,
            &open_object,
            &chunk_indices,
            job_subset,
            element_bytes,
            destination,
            &dst_shape,
            options,
            scratch,
            false,
        )?;
        covered = covered
            .checked_add(part)
            .ok_or_else(|| invalid("covered element count overflows u64"))?;
    }
    if covered != expected_elements {
        return Err(invalid("chunk grid did not cover requested subset"));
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
    allow_direct: bool,
) -> Result<u64, ObservationError> {
    let chunk_subset = array.chunk_subset(chunk_indices).map_err(storage)?;
    let phys_shape_u64 = array.chunk_shape(chunk_indices).map_err(storage)?;
    let phys_shape = phys_shape_u64
        .iter()
        .map(|n| usize::try_from(n.get()).map_err(|_| invalid("chunk dimension overflows usize")))
        .collect::<Result<Vec<_>, _>>()?;
    let overlap = chunk_subset.overlap(job_subset).map_err(storage)?;
    let covered = overlap.num_elements();
    if covered == 0 {
        return Ok(0);
    }
    let rel = overlap.relative_to(chunk_subset.start()).map_err(storage)?;
    let dst_origin = overlap.relative_to(job_subset.start()).map_err(storage)?;
    let rel_start = try_usize_vec(rel.start())?;
    let copy_shape = try_usize_vec(rel.shape())?;
    let dst_off = try_usize_vec(dst_origin.start())?;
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
        return Ok(covered);
    }
    let whole_chunk = rel_start.iter().all(|&o| o == 0) && copy_shape == phys_shape;
    let supports_partial = array.codecs().partial_decoder_capability().partial_decode;
    if allow_direct
        && covered == job_subset.num_elements()
        && is_contiguous_usize(&rel_start, &copy_shape, &phys_shape)
        && (whole_chunk || supports_partial)
    {
        decode_into_direct(array, job_subset, element_bytes, destination, options)?;
        return Ok(covered);
    }
    decode_chunk_into_slice_zarrs(
        array,
        chunk_indices,
        &phys_shape,
        &rel,
        &rel_start,
        &copy_shape,
        destination,
        dst_shape,
        &dst_off,
        element_bytes,
        options,
        supports_partial,
    )?;
    Ok(covered)
}

#[allow(clippy::too_many_arguments)]
fn decode_chunk_into_slice_zarrs<S: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<S>,
    chunk_indices: &[u64],
    phys_shape: &[usize],
    rel: &ArraySubset,
    src_off: &[usize],
    copy_shape: &[usize],
    destination: &mut [u8],
    dst_shape: &[usize],
    dst_off: &[usize],
    element_bytes: usize,
    options: &CodecOptions,
    supports_partial: bool,
) -> Result<(), ObservationError> {
    let rt0 = rel.start()[0];
    let rt_len = rel.shape()[0];
    let rt_len_usize = copy_shape[0];
    let _phys_bytes = checked_byte_len(phys_shape, element_bytes)
        .ok_or_else(|| invalid("chunk byte size overflows usize"))?;
    if (rt0 == 0 && rt_len_usize == phys_shape[0]) || !supports_partial {
        if let Some(bytes) = array
            .retrieve_chunk_if_exists_opt::<ArrayBytes<'static>>(chunk_indices, options)
            .map_err(storage)?
        {
            let raw = bytes.into_fixed().map_err(storage)?;
            copy_nd_slice(
                (&raw, phys_shape, src_off),
                (destination, dst_shape, dst_off),
                copy_shape,
                element_bytes,
            )?;
        } else if !array.data_type().is_optional() && array.fill_value().size() == element_bytes {
            fill_nd_slice(
                array.fill_value().as_ne_bytes(),
                (destination, dst_shape, dst_off),
                copy_shape,
            )?;
        } else {
            let bytes = array
                .retrieve_chunk_opt::<ArrayBytes<'static>>(chunk_indices, options)
                .map_err(storage)?;
            let raw = bytes.into_fixed().map_err(storage)?;
            copy_nd_slice(
                (&raw, phys_shape, src_off),
                (destination, dst_shape, dst_off),
                copy_shape,
                element_bytes,
            )?;
        }
        return Ok(());
    }
    // Decode one whole contiguous time slab `[rt0..rt0+rt_len, full inner...]`
    // when the codec chain supports partial decoding (e.g. sharding or big-endian bytes).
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
    src_shape[0] = rt_len_usize;
    let mut slab_off = src_off.to_vec();
    slab_off[0] = 0;
    copy_nd_slice(
        (&raw, &src_shape, &slab_off),
        (destination, dst_shape, dst_off),
        copy_shape,
        element_bytes,
    )
}

fn try_usize_vec(values: &[u64]) -> Result<Vec<usize>, ObservationError> {
    values
        .iter()
        .map(|&v| usize::try_from(v).map_err(|_| invalid("array dimension overflows usize")))
        .collect()
}

fn c_strides_bytes(shape: &[usize], element_bytes: usize) -> Result<Vec<usize>, ObservationError> {
    let mut strides = vec![element_bytes; shape.len()];
    for axis in (1..shape.len()).rev() {
        strides[axis - 1] = strides[axis]
            .checked_mul(shape[axis])
            .ok_or_else(|| invalid("array stride overflows usize"))?;
    }
    Ok(strides)
}

fn byte_offset(offset: &[usize], strides: &[usize]) -> Result<usize, ObservationError> {
    offset
        .iter()
        .zip(strides)
        .try_fold(0usize, |acc, (&idx, &stride)| {
            let term = idx
                .checked_mul(stride)
                .ok_or_else(|| invalid("array byte offset overflows usize"))?;
            acc.checked_add(term)
                .ok_or_else(|| invalid("array byte offset overflows usize"))
        })
}

fn validate_slice_bounds(
    buf_len: usize,
    shape: &[usize],
    off: &[usize],
    copy_shape: &[usize],
    element_bytes: usize,
) -> Result<(), ObservationError> {
    let rank = copy_shape.len();
    if shape.len() != rank || off.len() != rank || element_bytes == 0 {
        return Err(invalid("N-D slice rank or element width mismatch"));
    }
    let expected = checked_byte_len(shape, element_bytes)
        .ok_or_else(|| invalid("N-D slice byte size overflows usize"))?;
    if buf_len < expected {
        return Err(invalid("decoded chunk bytes shorter than expected shape"));
    }
    for axis in 0..rank {
        let end = off[axis]
            .checked_add(copy_shape[axis])
            .ok_or_else(|| invalid("N-D slice offset overflows usize"))?;
        if end > shape[axis] {
            return Err(invalid("N-D slice exceeds array bounds"));
        }
    }
    Ok(())
}

fn copy_nd_slice(
    (src, src_shape, src_off): (&[u8], &[usize], &[usize]),
    (dst, dst_shape, dst_off): (&mut [u8], &[usize], &[usize]),
    copy_shape: &[usize],
    element_bytes: usize,
) -> Result<(), ObservationError> {
    validate_slice_bounds(src.len(), src_shape, src_off, copy_shape, element_bytes)?;
    validate_slice_bounds(dst.len(), dst_shape, dst_off, copy_shape, element_bytes)?;
    let rank = copy_shape.len();
    if rank == 0 || copy_shape.contains(&0) {
        return Ok(());
    }
    let mut outer_rank = rank - 1;
    let mut run_elems = copy_shape[outer_rank];
    while outer_rank > 0
        && copy_shape[outer_rank] == src_shape[outer_rank]
        && copy_shape[outer_rank] == dst_shape[outer_rank]
    {
        debug_assert_eq!(src_off[outer_rank], 0);
        debug_assert_eq!(dst_off[outer_rank], 0);
        outer_rank -= 1;
        run_elems = run_elems
            .checked_mul(copy_shape[outer_rank])
            .ok_or_else(|| invalid("copy run element count overflows usize"))?;
    }
    let run_bytes = run_elems
        .checked_mul(element_bytes)
        .ok_or_else(|| invalid("copy run byte count overflows usize"))?;
    let src_strides = c_strides_bytes(src_shape, element_bytes)?;
    let dst_strides = c_strides_bytes(dst_shape, element_bytes)?;
    let src_base = byte_offset(src_off, &src_strides)?;
    let dst_base = byte_offset(dst_off, &dst_strides)?;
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
    Ok(())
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
) -> Result<(), ObservationError> {
    let elem_bytes = elem.len();
    validate_slice_bounds(dst.len(), dst_shape, dst_off, copy_shape, elem_bytes)?;
    let rank = copy_shape.len();
    if rank == 0 || copy_shape.contains(&0) {
        return Ok(());
    }
    let mut outer_rank = rank - 1;
    let mut run_elems = copy_shape[outer_rank];
    while outer_rank > 0 && copy_shape[outer_rank] == dst_shape[outer_rank] {
        debug_assert_eq!(dst_off[outer_rank], 0);
        outer_rank -= 1;
        run_elems = run_elems
            .checked_mul(copy_shape[outer_rank])
            .ok_or_else(|| invalid("fill run element count overflows usize"))?;
    }
    let run_bytes = run_elems
        .checked_mul(elem_bytes)
        .ok_or_else(|| invalid("fill run byte count overflows usize"))?;
    let dst_strides = c_strides_bytes(dst_shape, elem_bytes)?;
    let dst_base = byte_offset(dst_off, &dst_strides)?;
    fill_outer_recursive(
        elem,
        (dst, &dst_strides[..outer_rank], dst_base),
        &copy_shape[..outer_rank],
        run_bytes,
    );
    Ok(())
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

#[cfg(test)]
mod tests {
    use std::ffi::{c_char, c_int};
    use std::io::Write as _;
    use std::sync::Arc;

    use zarrs::array::codec::{
        BloscCodec, BloscCompressionLevel, BloscCompressor, BloscShuffleMode, ZstdCodec,
    };
    use zarrs::array::{Array, ArrayBuilder, CodecOptions, data_type};
    use zarrs::filesystem::FilesystemStore;
    use zarrs::metadata::Configuration;

    use super::super::stream_decode::{
        BloscMeta, ChunkExtractPlan, DecodeScratch, FastCodec, blosc_blocks_file_span,
        byte_unshuffle, bytes_endian_is_native, classify_blosc_config, decode_blosc_file,
        decode_zstd_file, decompress_lz4_rle,
    };
    use super::*;

    fn zstd_compress(src: &[u8]) -> Vec<u8> {
        let mut buf = vec![0u8; zstd_safe::compress_bound(src.len())];
        let n = zstd_safe::compress(&mut buf, src, 3).expect("compress");
        buf.truncate(n);
        buf
    }

    fn write_temp_file(bytes: &[u8]) -> (tempfile::NamedTempFile, std::fs::File, u64) {
        let mut tmp = tempfile::NamedTempFile::new().expect("temp file");
        tmp.write_all(bytes).expect("write");
        tmp.flush().expect("flush");
        let file = std::fs::File::open(tmp.path()).expect("open");
        let size = file.metadata().expect("meta").len();
        (tmp, file, size)
    }

    #[test]
    fn extract_plan_handles_strided_block_straddling_and_channel_offset() {
        let phys = [2, 3, 5, 2];
        let rel_start = [0, 0, 1, 0];
        let copy_shape = [2, 3, 2, 2];
        let dst_shape = [2, 3, 4, 2];
        let dst_off = [0, 0, 1, 0];
        let elem = 4;
        let plan =
            ChunkExtractPlan::build(&phys, &rel_start, &copy_shape, &dst_shape, &dst_off, elem)
                .expect("strided plan");
        assert!(matches!(plan, ChunkExtractPlan::StridedRows { .. }));

        let full: Vec<u8> = (0u8..240).collect();
        let mut dst = vec![0xAAu8; dst_shape.iter().product::<usize>() * elem];
        let mut pos = 0;
        while pos < full.len() {
            let end = (pos + 17).min(full.len());
            if plan.overlaps(pos, end) {
                plan.extract_interval(&full[pos..end], pos, &mut dst);
            }
            pos = end;
        }
        for t in 0..2 {
            for b in 0..3 {
                let row = t * 3 + b;
                let dst_row_base = row * 4 * 2 * elem;
                assert!(
                    dst[dst_row_base..dst_row_base + 8]
                        .iter()
                        .all(|&x| x == 0xAA)
                );
                assert!(
                    dst[dst_row_base + 24..dst_row_base + 32]
                        .iter()
                        .all(|&x| x == 0xAA)
                );
                let src_slice = &full[row * 40 + 8..row * 40 + 24];
                assert_eq!(&dst[dst_row_base + 8..dst_row_base + 24], src_slice);
            }
        }
    }

    #[test]
    fn blosc_blocks_file_span_handles_monotonic_ooo_and_invalid_bounds() {
        let mono = [32, 100, 220, 400];
        assert_eq!(blosc_blocks_file_span(&mono, 1, 3, 500), Some((100, 400)));
        assert_eq!(blosc_blocks_file_span(&mono, 2, 4, 500), Some((220, 500)));

        let ooo = [220, 32, 400, 100];
        assert_eq!(blosc_blocks_file_span(&ooo, 1, 3, 500), Some((32, 500)));
        assert_eq!(blosc_blocks_file_span(&ooo, 0, 1, 500), Some((220, 400)));
        assert_eq!(blosc_blocks_file_span(&[16, 100], 0, 1, 200), None);
        // Empty or out-of-range block spans must return None without panicking.
        assert_eq!(blosc_blocks_file_span(&mono, 2, 2, 500), None);
        assert_eq!(blosc_blocks_file_span(&mono, 3, 2, 500), None);
        assert_eq!(blosc_blocks_file_span(&mono, 0, 5, 500), None);
    }

    #[test]
    fn byte_unshuffle_inverts_blosc_shuffle_with_unaligned_tail() {
        for typesize in [2usize, 4, 8] {
            let len = typesize * 13 + (typesize / 2);
            let orig: Vec<u8> = (0..len).map(|i| ((i * 37 + 11) & 0xff) as u8).collect();
            let elems = len / typesize;
            let aligned = elems * typesize;
            let mut shuffled = vec![0u8; len];
            for byte in 0..typesize {
                for i in 0..elems {
                    shuffled[byte * elems + i] = orig[i * typesize + byte];
                }
            }
            shuffled[aligned..].copy_from_slice(&orig[aligned..]);
            let mut restored = vec![0u8; len];
            byte_unshuffle(&shuffled, &mut restored, typesize);
            assert_eq!(restored, orig, "typesize {typesize}");
        }
    }

    #[test]
    fn decompress_lz4_rle_matches_liblz4_across_all_offsets() {
        for period in [1usize, 2, 3, 4, 7, 8, 12, 16, 33, 64, 70, 200] {
            let mut raw = Vec::with_capacity(131_072);
            for i in 0..131_072 {
                raw.push(((i % period) * 19 + 5) as u8);
            }
            let max_comp = unsafe { lz4_sys::LZ4_compressBound(raw.len() as c_int) } as usize;
            let mut comp = vec![0u8; max_comp];
            let clen = unsafe {
                lz4_sys::LZ4_compress_default(
                    raw.as_ptr().cast::<c_char>(),
                    comp.as_mut_ptr().cast::<c_char>(),
                    raw.len() as c_int,
                    comp.len() as c_int,
                )
            };
            assert!(clen > 0, "period {period}");
            comp.truncate(clen as usize);

            let mut out_rust = vec![0u8; raw.len()];
            assert!(decompress_lz4_rle(&comp, &mut out_rust), "period {period}");
            assert_eq!(out_rust, raw, "mismatch for period {period}");

            let mut out_c = vec![0u8; raw.len()];
            let dec = unsafe {
                lz4_sys::LZ4_decompress_safe(
                    comp.as_ptr().cast::<c_char>(),
                    out_c.as_mut_ptr().cast::<c_char>(),
                    comp.len() as c_int,
                    out_c.len() as c_int,
                )
            };
            assert_eq!(dec as usize, raw.len());
            assert_eq!(out_rust, out_c, "diff vs liblz4 for period {period}");
        }
        assert!(!decompress_lz4_rle(&[0xff], &mut [0u8; 64]));
        assert!(!decompress_lz4_rle(
            &[0x10, 0xaa, 0x00, 0x00],
            &mut [0u8; 64]
        ));
        assert!(!decompress_lz4_rle(
            &[0x10, 0xaa, 0x05, 0x00],
            &mut [0u8; 64]
        ));
    }

    #[test]
    fn zstd_streaming_drains_compressible_chunks_over_128kib_and_checks_multiframe() {
        // 256 KiB highly-compressible chunk (comp_len ~40 B) exceeds the 128 KiB stream window
        // so iteration 1 consumes all input while dctx still holds buffered output.
        let phys = [4, 64, 256, 4]; // 262,144 B with 1-byte bool flags
        let mut raw = vec![0u8; 262_144];
        for t in 0..4 {
            for b in 0..64 {
                raw[(t * 64 + b) * 1024 + 12] = ((t + b) & 1) as u8;
            }
        }
        let compressed = zstd_compress(&raw);
        assert!(compressed.len() < 4096);
        let (_tmp, file, size) = write_temp_file(&compressed);

        // Narrow channel slice across all 4 times -> StridedRows spanning nearly the whole 256 KiB.
        let plan = ChunkExtractPlan::build(
            &phys,
            &[0, 0, 3, 0],
            &[4, 64, 1, 4],
            &[4, 64, 1, 4],
            &[0, 0, 0, 0],
            1,
        )
        .expect("strided plan");
        let mut dst = vec![0xFFu8; 4 * 64 * 4];
        let mut scratch = DecodeScratch::new();
        let ok =
            decode_zstd_file(&file, size, raw.len(), &plan, &mut dst, &mut scratch).expect("ok");
        assert!(
            ok,
            "streaming zstd must drain buffered output after input EOF"
        );
        for t in 0..4 {
            for b in 0..64 {
                let row = t * 64 + b;
                assert_eq!(dst[row * 4], ((t + b) & 1) as u8);
            }
        }

        // Valid frame followed by a truncated second frame must fail (Ok(false)).
        let half = zstd_compress(&raw[..131_072]);
        let mut bad_multi = half.clone();
        bad_multi.extend_from_slice(&half[..half.len() / 2]);
        let (_tmp2, file2, size2) = write_temp_file(&bad_multi);
        assert!(
            !decode_zstd_file(&file2, size2, raw.len(), &plan, &mut dst, &mut scratch).expect("ok"),
            "truncated trailing frame must be rejected"
        );
    }

    #[test]
    fn zstd_partial_slab_verifies_checksum_truncation_content_size_and_cap() {
        let phys = [4, 16, 128, 4]; // 32,768 B
        let raw: Vec<u8> = (0..32_768).map(|i| (i * 13 % 251) as u8).collect();
        // Partial time slab: first 1 of 4 times (active_end = 8192 < 32768).
        let plan = ChunkExtractPlan::build(
            &phys,
            &[0, 0, 0, 0],
            &[1, 16, 128, 4],
            &[1, 16, 128, 4],
            &[0, 0, 0, 0],
            1,
        )
        .expect("partial plan");
        let mut dst = vec![0u8; 8192];
        let mut scratch = DecodeScratch::new();

        // 1. Zstd frame with checksum enabled (RFC 8878 bit 2) and corrupted trailing checksum.
        let mut cctx = zstd_safe::CCtx::create();
        cctx.set_parameter(zstd_safe::CParameter::ChecksumFlag(true))
            .expect("checksum flag");
        let mut with_cksum = vec![0u8; zstd_safe::compress_bound(raw.len())];
        let n = cctx.compress2(&mut with_cksum, &raw).expect("compress2");
        with_cksum.truncate(n);
        let (_ok_tmp, ok_file, ok_size) = write_temp_file(&with_cksum);
        assert!(
            decode_zstd_file(&ok_file, ok_size, raw.len(), &plan, &mut dst, &mut scratch)
                .expect("ok")
        );
        assert_eq!(dst, raw[..8192]);

        let mut bad_cksum = with_cksum.clone();
        *bad_cksum.last_mut().expect("non-empty") ^= 0xFF;
        let (_bad_tmp, bad_file, bad_size) = write_temp_file(&bad_cksum);
        assert!(
            !decode_zstd_file(
                &bad_file,
                bad_size,
                raw.len(),
                &plan,
                &mut dst,
                &mut scratch
            )
            .expect("ok"),
            "corrupt zstd checksum must not be bypassed by early stop"
        );

        // 2. Truncated frame tail after active_end must fail.
        let plain = zstd_compress(&raw);
        let truncated = &plain[..plain.len() - 4];
        let (_tr_tmp, tr_file, tr_size) = write_temp_file(truncated);
        assert!(
            !decode_zstd_file(&tr_file, tr_size, raw.len(), &plan, &mut dst, &mut scratch)
                .expect("ok"),
            "truncated zstd frame must not be bypassed by early stop"
        );

        // 3. Single frame declaring wrong content size (16 KiB instead of 32 KiB) must fail.
        let wrong_size = zstd_compress(&raw[..16_384]);
        let (_ws_tmp, ws_file, ws_size) = write_temp_file(&wrong_size);
        assert!(
            !decode_zstd_file(&ws_file, ws_size, raw.len(), &plan, &mut dst, &mut scratch)
                .expect("ok"),
            "mismatched frame content size must be rejected"
        );

        // 4. Oversized file exceeding staging budget cap must bail out without allocating.
        let oversized = vec![0u8; raw.len() + raw.len() / 128 + 4097];
        let (_ov_tmp, ov_file, ov_size) = write_temp_file(&oversized);
        assert!(
            !decode_zstd_file(&ov_file, ov_size, raw.len(), &plan, &mut dst, &mut scratch)
                .expect("ok")
        );
    }

    #[test]
    fn blosc_rejects_non_divisible_split_and_respects_min_blocksize_and_caps() {
        // classify_blosc_config must clamp 0 < blocksize < 128 up to 128 (BLOSC_MIN_BUFFERSIZE).
        let cfg: Configuration = serde_json::from_value(serde_json::json!({
            "cname": "lz4",
            "shuffle": "noshuffle",
            "blocksize": 64
        }))
        .expect("cfg");
        assert_eq!(
            classify_blosc_config(Some(&cfg)),
            FastCodec::Blosc(BloscMeta {
                byte_shuffled: false,
                uses_zstd: false,
                blocksize_cap: 128,
            })
        );

        // Non-string endian metadata must not be accepted as native.
        let bad_endian: Configuration =
            serde_json::from_value(serde_json::json!({ "endian": 123 })).expect("cfg");
        assert!(!bytes_endian_is_native(Some(&bad_endian), 4));

        // Craft a Blosc chunk where blocksize=514, typesize=4, !dont_split -> nsplits=4,
        // 514 % 4 == 2 != 0. Must return Ok(false) rather than silently leaving 2 tail bytes corrupt.
        let nbytes: i32 = 514;
        let blocksize: i32 = 514;
        let mut chunk = Vec::new();
        chunk.extend_from_slice(&[2, 1, 1 << 5, 4]); // version=2, compver=1, lz4 + !dont_split, typesize=4
        chunk.extend_from_slice(&nbytes.to_le_bytes());
        chunk.extend_from_slice(&blocksize.to_le_bytes());
        chunk.extend_from_slice(&0i32.to_le_bytes()); // cbytes placeholder
        chunk.extend_from_slice(&20i32.to_le_bytes()); // bstarts[0] = 20
        for _ in 0..4 {
            chunk.extend_from_slice(&128i32.to_le_bytes());
            chunk.extend_from_slice(&[0x55u8; 128]);
        }
        let cbytes = chunk.len() as i32;
        chunk[12..16].copy_from_slice(&cbytes.to_le_bytes());

        let (_tmp, file, size) = write_temp_file(&chunk);
        let plan = ChunkExtractPlan::build(&[1, 514], &[0, 0], &[1, 514], &[1, 514], &[0, 0], 1)
            .expect("plan");
        let meta = BloscMeta {
            byte_shuffled: false,
            uses_zstd: false,
            blocksize_cap: 1024,
        };
        let mut dst = vec![0u8; 514];
        let mut scratch = DecodeScratch::new();
        assert!(
            !decode_blosc_file(&file, size, 514, meta, &plan, &mut dst, &mut scratch).expect("ok"),
            "non-divisible bsize % nsplits must fall back to zarrs error"
        );
    }

    #[test]
    fn try_stream_clears_scratch_on_fallback_and_gzip_partial_slab_decodes_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let write_store = Arc::new(FilesystemStore::new(dir.path()).expect("fs store"));

        let blosc = BloscCodec::new(
            BloscCompressor::LZ4,
            BloscCompressionLevel::try_from(5).expect("level"),
            None,
            BloscShuffleMode::NoShuffle,
            Some(4),
        )
        .expect("blosc");
        let arr_blosc = ArrayBuilder::new(
            vec![4, 2, 8, 2],
            vec![4, 2, 8, 2],
            data_type::float32(),
            0.0_f32,
        )
        .bytes_to_bytes_codecs(vec![Arc::new(blosc)])
        .build(write_store.clone(), "/blosc")
        .expect("build blosc");
        arr_blosc.store_metadata().expect("meta");
        let data: Vec<f32> = (0..128).map(|i| i as f32 + 1.0).collect();
        arr_blosc
            .store_chunk(&[0, 0, 0, 0], &data[..])
            .expect("store chunk");

        // Blosc BitShuffle is classified as FastCodec::Fallback with partial_decode == false.
        let bitshuffle = BloscCodec::new(
            BloscCompressor::LZ4,
            BloscCompressionLevel::try_from(5).expect("level"),
            None,
            BloscShuffleMode::BitShuffle,
            Some(4),
        )
        .expect("bitshuffle");
        let arr_fb = ArrayBuilder::new(
            vec![6, 2, 4, 2],
            vec![3, 2, 4, 2],
            data_type::float32(),
            -9.0_f32,
        )
        .bytes_to_bytes_codecs(vec![Arc::new(bitshuffle)])
        .build(write_store, "/fallback")
        .expect("build fallback");
        arr_fb.store_metadata().expect("meta");
        let fb_chunk0: Vec<f32> = (0..48).map(|i| (i as f32) * 0.5).collect();
        // Store chunk 0 only; leave chunk 1 absent to exercise missing-chunk fill_value path.
        arr_fb
            .store_chunk(&[0, 0, 0, 0], &fb_chunk0[..])
            .expect("store fallback chunk");

        let read_store = Arc::new(ReadStore::open_path(dir.path()).expect("read store"));
        let ro_blosc = Array::open(read_store.clone(), "/blosc").expect("open blosc");
        let ro_fb = Array::open(read_store, "/fallback").expect("open fallback");

        // Stream-decode Blosc so scratch retains compressed/block capacity.
        let mut scratch = DecodeScratch::new();
        let mut dst = vec![0u8; 4 * 2 * 4 * 2 * 4];
        let handled = try_stream_decode_chunk(
            &ro_blosc,
            |k| ro_blosc.storage().open_object(k),
            &[0, 0, 0, 0],
            &[4, 2, 8, 2],
            &[0, 0, 0, 0],
            &[4, 2, 4, 2],
            &mut dst,
            &[4, 2, 4, 2],
            &[0, 0, 0, 0],
            4,
            &mut scratch,
        )
        .expect("blosc stream");
        assert!(handled);
        assert!(scratch.retained_bytes() > 0);

        // Switching to a Fallback (bitshuffle) array must release scratch before zarrs runs.
        let mut fb_buf = vec![0u8; 2 * 2 * 4 * 2 * 4];
        let handled_fb = try_stream_decode_chunk(
            &ro_fb,
            |k| ro_fb.storage().open_object(k),
            &[0, 0, 0, 0],
            &[3, 2, 4, 2],
            &[1, 0, 0, 0],
            &[2, 2, 4, 2],
            &mut fb_buf,
            &[2, 2, 4, 2],
            &[0, 0, 0, 0],
            4,
            &mut scratch,
        )
        .expect("fallback");
        assert!(!handled_fb);
        assert_eq!(scratch.retained_bytes(), 0);

        // End-to-end decode_subset on fallback codec spanning partial chunk 0 (rows 1..3) and missing chunk 1 (rows 3..5).
        let mut out_f32 = vec![0.0_f32; 4 * 2 * 4 * 2];
        decode_subset(
            ArrayTarget {
                array: ro_fb.as_decode_array(),
                data_type: "float32",
                element_bytes: 4,
                extent: Extent::Cube,
            },
            &(1..5),
            &(0..4),
            bytemuck::cast_slice_mut(&mut out_f32),
            &CodecOptions::default(),
            None,
        )
        .expect("fallback decode_subset");
        assert_eq!(&out_f32[..32], &fb_chunk0[16..48]);
        assert!(out_f32[32..].iter().all(|&v| v == -9.0_f32));

        // Also test single-chunk Zstd array through decode_subset for end-to-end parity.
        let zstd_store = Arc::new(FilesystemStore::new(dir.path()).expect("fs"));
        let zstd = ZstdCodec::new(3, true);
        let arr_zstd = ArrayBuilder::new(
            vec![4, 2, 4, 2],
            vec![4, 2, 4, 2],
            data_type::float32(),
            0.0_f32,
        )
        .bytes_to_bytes_codecs(vec![Arc::new(zstd)])
        .build(zstd_store, "/zstd")
        .expect("zstd");
        arr_zstd.store_metadata().expect("meta");
        let zdata: Vec<f32> = (0..64).map(|i| i as f32).collect();
        arr_zstd
            .store_chunk(&[0, 0, 0, 0], &zdata[..])
            .expect("store");
        let ro_zstd = Array::open(
            Arc::new(ReadStore::open_path(dir.path()).expect("rs")),
            "/zstd",
        )
        .expect("open zstd");
        let mut zout = vec![0.0_f32; 2 * 2 * 4 * 2];
        decode_subset(
            ArrayTarget {
                array: ro_zstd.as_decode_array(),
                data_type: "float32",
                element_bytes: 4,
                extent: Extent::Cube,
            },
            &(1..3),
            &(0..4),
            bytemuck::cast_slice_mut(&mut zout),
            &CodecOptions::default(),
            None,
        )
        .expect("zstd partial slab");
        assert_eq!(zout, zdata[16..48]);
    }

    #[test]
    fn nd_slice_and_plan_reject_bounds_and_overflow_without_panicking() {
        assert!(ChunkExtractPlan::build(&[2, 2], &[1, 0], &[2, 2], &[2, 2], &[0, 0], 4).is_none());
        assert!(
            ChunkExtractPlan::build(
                &[usize::MAX, 2],
                &[0, 0],
                &[usize::MAX, 2],
                &[usize::MAX, 2],
                &[0, 0],
                8,
            )
            .is_none()
        );
        assert!(ChunkExtractPlan::build(&[2, 2], &[0, 0], &[2, 2], &[2, 2], &[0, 0], 0).is_none());

        let mut dst = vec![0u8; 16];
        assert!(
            copy_nd_slice(
                (&[0u8; 8], &[2, 2], &[0, 0]),
                (&mut dst, &[2, 2], &[0, 0]),
                &[2, 2],
                4
            )
            .is_err()
        );
        assert!(
            copy_nd_slice(
                (&[0u8; 16], &[2, 2], &[1, 0]),
                (&mut dst, &[2, 2], &[0, 0]),
                &[2, 2],
                4
            )
            .is_err()
        );
        assert!(fill_nd_slice(&[], (&mut dst, &[2, 2], &[0, 0]), &[2, 2]).is_err());
        assert!(fill_nd_slice(&[1, 2, 3, 4], (&mut dst, &[2, 2], &[1, 0]), &[2, 2]).is_err());
        assert!(
            copy_nd_slice(
                (&[0u8; 16], &[2, 2], &[0, 0]),
                (&mut dst, &[2, 2], &[0, 0]),
                &[0, 2],
                4
            )
            .is_ok()
        );
    }
}
