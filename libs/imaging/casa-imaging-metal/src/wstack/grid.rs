// SPDX-License-Identifier: LGPL-3.0-or-later
//! Threadgroup-tiled ES gridding/degridding staging, `k`-way tile-span merge,
//! and Metal compute dispatches for [`crate::wstack::MetalWStacker`].

use std::ptr::NonNull;

use casa_imaging_operator::{
    OperatorError, TileSpan, WStackBucket, WStackExtraPol, WStackPlan, WStackSample,
    WStackSampleStore,
};
use objc2_metal::{MTLComputeCommandEncoder, MTLSize};

use crate::device::{Buffer, Device};
use crate::wstack_budget::WSTACK_STAGE_BUDGET_BYTES;

use super::WStackPipelines;
use super::fft2d::run_single_cmd;

/// Maximum samples per threadgroup work item (`512` = 8 cooperative 64-sample
/// batches per zero-atomic cell-owned `16×16` TG, keeping global atomic flushes
/// `< 0.2%` while saturating all GPU cores on dense UV core tiles).
pub(crate) const GPU_MAX_SAMPLES_PER_TILE_WORK: u32 = 512;

/// Threads per threadgroup for `wstack_degrid_tg`.
const DEGRID_TG_THREADS: usize = 128;

/// Threads per threadgroup for `wstack_grid_tg` (64 threads = 2 SIMD groups;
/// each thread owns 4 quadrant cells of the `16×16` padded tile).
const GRID_TG_THREADS: usize = 64;

/// Exact `#[repr(C)]` match to `WStackTileWorkGpu` in `kernels/wstack.metal` (72 B).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WStackTileWorkGpu {
    pub tile_x: u16,
    pub tile_y: u16,
    pub num_spans: u32,
    pub starts: [u32; 8],
    pub counts: [u32; 8],
}

const _: () = assert!(size_of::<WStackTileWorkGpu>() == 72);

/// Exact `#[repr(C)]` match to `WStackGridParams` in `kernels/wstack.metal` (72 B).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct WStackGridParamsGpu {
    pub grid_nx: u32,
    pub grid_ny: u32,
    pub layer_k: u32,
    pub w_uv: u32,
    pub beta_uv: f32,
    pub inv_half_w_uv: f32,
    pub beta_w: f32,
    pub inv_half_w_w: f32,
    pub gpols: u32,
    pub active_gpol: u32,
    pub term_offset: u32,
    pub active_terms: u32,
    pub mode_psf: u32,
    pub subtract_pred: u32,
    pub total_work: u32,
    pub w0: f32,
    pub dw: f32,
    pub n_mid_minus_1: f32,
}

const _: () = assert!(size_of::<WStackGridParamsGpu>() == 72);

/// Maximum samples that fit in [`WSTACK_STAGE_BUDGET_BYTES`] (`128 MiB`) for
/// `gpols` grid polarizations.
#[must_use]
pub(crate) fn stage_sample_capacity(gpols: usize) -> usize {
    let per_sample =
        size_of::<WStackSample>() + gpols.saturating_sub(1) * size_of::<WStackExtraPol>();
    ((WSTACK_STAGE_BUDGET_BYTES as usize) / per_sample).max(1024)
}

/// Reusable GPU sample-staging and tile-work buffers strictly capped by
/// [`WSTACK_STAGE_BUDGET_BYTES`].
pub(crate) struct LayerStager {
    sample_cap: usize,
    gpols: usize,
    pub sample_buf: Buffer,
    pub extra_buf: Buffer,
    pub work_buf: Buffer,
    work_cap: usize,
    host_works: Vec<WStackTileWorkGpu>,
}

impl LayerStager {
    pub(crate) fn new(device: &'static Device, gpols: usize) -> Result<Self, OperatorError> {
        let sample_cap = stage_sample_capacity(gpols);
        let sample_buf = device.buffer(sample_cap * size_of::<WStackSample>())?;
        let extra_bytes = if gpols > 1 {
            sample_cap * (gpols - 1) * size_of::<WStackExtraPol>()
        } else {
            16
        };
        let extra_buf = device.buffer(extra_bytes)?;
        let work_cap = 65_536;
        let work_buf = device.buffer(work_cap * size_of::<WStackTileWorkGpu>())?;
        Ok(Self {
            sample_cap,
            gpols,
            sample_buf,
            extra_buf,
            work_buf,
            work_cap,
            host_works: Vec::with_capacity(8192),
        })
    }

    pub(crate) fn device_bytes(&self) -> u64 {
        (self.sample_buf.bytes + self.extra_buf.bytes + self.work_buf.bytes) as u64
    }

    /// Stage all samples belonging to `buckets` (`<= 8` active `i0_w` buckets)
    /// into bounded `<= 128 MiB` batches, invoking `dispatch_batch` for each.
    pub(crate) fn for_each_staged_batch(
        &mut self,
        device: &'static Device,
        buckets: &[WStackBucket],
        ntx: usize,
        mut dispatch_batch: impl FnMut(&Buffer, &Buffer, &Buffer, u32) -> Result<(), OperatorError>,
    ) -> Result<(), OperatorError> {
        let total: usize = buckets.iter().map(|b| b.samples.len()).sum();
        if total == 0 {
            return Ok(());
        }
        if total <= self.sample_cap {
            let work_count = self.stage_bucket_slice(device, buckets, ntx)?;
            if work_count > 0 {
                dispatch_batch(
                    &self.sample_buf,
                    &self.extra_buf,
                    &self.work_buf,
                    work_count,
                )?;
            }
            return Ok(());
        }

        let mut start_b = 0_usize;
        while start_b < buckets.len() {
            if buckets[start_b].samples.is_empty() {
                start_b += 1;
                continue;
            }
            if buckets[start_b].samples.len() > self.sample_cap {
                self.stream_large_bucket(device, &buckets[start_b], ntx, &mut dispatch_batch)?;
                start_b += 1;
                continue;
            }
            let mut end_b = start_b + 1;
            let mut sum = buckets[start_b].samples.len();
            while end_b < buckets.len() && sum + buckets[end_b].samples.len() <= self.sample_cap {
                sum += buckets[end_b].samples.len();
                end_b += 1;
            }
            let work_count = self.stage_bucket_slice(device, &buckets[start_b..end_b], ntx)?;
            if work_count > 0 {
                dispatch_batch(
                    &self.sample_buf,
                    &self.extra_buf,
                    &self.work_buf,
                    work_count,
                )?;
            }
            start_b = end_b;
        }
        Ok(())
    }

    fn stage_bucket_slice(
        &mut self,
        device: &'static Device,
        buckets: &[WStackBucket],
        ntx: usize,
    ) -> Result<u32, OperatorError> {
        let mut base_offsets = [0_u32; 8];
        let mut cursor = 0_usize;
        let sample_dst = self.sample_buf.slice_mut::<WStackSample>(self.sample_cap);
        for (bi, b) in buckets.iter().enumerate() {
            base_offsets[bi] = cursor as u32;
            let n = b.samples.len();
            if n > 0 {
                sample_dst[cursor..cursor + n].copy_from_slice(&b.samples);
                cursor += n;
            }
        }
        if self.gpols > 1 {
            let stride = self.gpols - 1;
            let extra_dst = self
                .extra_buf
                .slice_mut::<WStackExtraPol>(self.sample_cap * stride);
            let mut e_cursor = 0_usize;
            for b in buckets {
                let n = b.extra_pols.len();
                if n > 0 {
                    extra_dst[e_cursor..e_cursor + n].copy_from_slice(&b.extra_pols);
                    e_cursor += n;
                }
            }
        }
        self.build_merged_works(buckets, &base_offsets[..buckets.len()], ntx);
        self.upload_works(device)
    }

    fn stream_large_bucket(
        &mut self,
        device: &'static Device,
        bucket: &WStackBucket,
        ntx: usize,
        dispatch_batch: &mut impl FnMut(&Buffer, &Buffer, &Buffer, u32) -> Result<(), OperatorError>,
    ) -> Result<(), OperatorError> {
        let mut tile_idx = 0_usize;
        while tile_idx < bucket.tiles.len() {
            self.host_works.clear();
            let mut staged = 0_usize;
            let stride = self.gpols.saturating_sub(1);

            while tile_idx < bucket.tiles.len() {
                let span = bucket.tiles[tile_idx];
                let count = span.count as usize;
                if count > self.sample_cap {
                    if staged > 0 {
                        let wc = self.upload_works(device)?;
                        dispatch_batch(&self.sample_buf, &self.extra_buf, &self.work_buf, wc)?;
                        self.host_works.clear();
                        staged = 0;
                    }
                    let mut rem_start = span.start as usize;
                    let mut rem_count = count;
                    while rem_count > 0 {
                        let take = rem_count.min(self.sample_cap);
                        self.copy_sample_range(bucket, rem_start, take, 0, stride);
                        self.host_works.clear();
                        push_tile_chunks(
                            &mut self.host_works,
                            span.tile_id as usize,
                            ntx,
                            0,
                            take as u32,
                        );
                        let wc = self.upload_works(device)?;
                        dispatch_batch(&self.sample_buf, &self.extra_buf, &self.work_buf, wc)?;
                        rem_start += take;
                        rem_count -= take;
                    }
                    tile_idx += 1;
                    continue;
                }
                if staged + count > self.sample_cap {
                    break;
                }
                self.copy_sample_range(bucket, span.start as usize, count, staged, stride);
                push_tile_chunks(
                    &mut self.host_works,
                    span.tile_id as usize,
                    ntx,
                    staged as u32,
                    span.count,
                );
                staged += count;
                tile_idx += 1;
            }
            if staged > 0 {
                let wc = self.upload_works(device)?;
                dispatch_batch(&self.sample_buf, &self.extra_buf, &self.work_buf, wc)?;
            }
        }
        Ok(())
    }

    fn copy_sample_range(
        &mut self,
        bucket: &WStackBucket,
        src_start: usize,
        count: usize,
        dst_start: usize,
        stride: usize,
    ) {
        let sample_dst = self.sample_buf.slice_mut::<WStackSample>(self.sample_cap);
        sample_dst[dst_start..dst_start + count]
            .copy_from_slice(&bucket.samples[src_start..src_start + count]);
        if stride > 0 {
            let extra_dst = self
                .extra_buf
                .slice_mut::<WStackExtraPol>(self.sample_cap * stride);
            extra_dst[dst_start * stride..(dst_start + count) * stride].copy_from_slice(
                &bucket.extra_pols[src_start * stride..(src_start + count) * stride],
            );
        }
    }

    /// `k`-way merge (`k <= 8`) of sorted `bucket.tiles` into fused
    /// [`WStackTileWorkGpu`] items bounded to `<= GPU_MAX_SAMPLES_PER_TILE_WORK`.
    fn build_merged_works(&mut self, buckets: &[WStackBucket], base_offsets: &[u32], ntx: usize) {
        self.host_works.clear();
        let nb = buckets.len();
        debug_assert!(nb <= 8);
        let mut cursors = [0_usize; 8];

        loop {
            let mut min_tid = u32::MAX;
            for bi in 0..nb {
                let tiles = &buckets[bi].tiles;
                if cursors[bi] < tiles.len() {
                    min_tid = min_tid.min(tiles[cursors[bi]].tile_id);
                }
            }
            if min_tid == u32::MAX {
                break;
            }
            let tx = (min_tid as usize % ntx) as u16;
            let ty = (min_tid as usize / ntx) as u16;

            let mut cur = WStackTileWorkGpu {
                tile_x: tx,
                tile_y: ty,
                ..WStackTileWorkGpu::default()
            };
            let mut cur_samples = 0_u32;

            for bi in 0..nb {
                let tiles = &buckets[bi].tiles;
                if cursors[bi] >= tiles.len() || tiles[cursors[bi]].tile_id != min_tid {
                    continue;
                }
                let TileSpan { start, count, .. } = tiles[cursors[bi]];
                cursors[bi] += 1;
                let mut rem_start = base_offsets[bi] + start;
                let mut rem_count = count;

                while rem_count > 0 {
                    let room = GPU_MAX_SAMPLES_PER_TILE_WORK - cur_samples;
                    if room == 0 || cur.num_spans >= 8 {
                        self.host_works.push(cur);
                        cur = WStackTileWorkGpu {
                            tile_x: tx,
                            tile_y: ty,
                            ..WStackTileWorkGpu::default()
                        };
                        cur_samples = 0;
                        continue;
                    }
                    let take = rem_count.min(room);
                    let sp = cur.num_spans as usize;
                    cur.starts[sp] = rem_start;
                    cur.counts[sp] = take;
                    cur.num_spans += 1;
                    cur_samples += take;
                    rem_start += take;
                    rem_count -= take;
                }
            }
            if cur.num_spans > 0 {
                self.host_works.push(cur);
            }
        }
    }

    fn upload_works(&mut self, device: &'static Device) -> Result<u32, OperatorError> {
        let n = self.host_works.len();
        if n == 0 {
            return Ok(0);
        }
        if n > self.work_cap {
            let new_cap = n.next_power_of_two();
            self.work_buf = device.buffer(new_cap * size_of::<WStackTileWorkGpu>())?;
            self.work_cap = new_cap;
        }
        self.work_buf
            .slice_mut::<WStackTileWorkGpu>(n)
            .copy_from_slice(&self.host_works);
        Ok(n as u32)
    }
}

fn push_tile_chunks(
    out: &mut Vec<WStackTileWorkGpu>,
    tile_id: usize,
    ntx: usize,
    mut start: u32,
    mut rem: u32,
) {
    let tile_x = (tile_id % ntx) as u16;
    let tile_y = (tile_id / ntx) as u16;
    while rem > 0 {
        let take = rem.min(GPU_MAX_SAMPLES_PER_TILE_WORK);
        let mut work = WStackTileWorkGpu {
            tile_x,
            tile_y,
            num_spans: 1,
            ..WStackTileWorkGpu::default()
        };
        work.starts[0] = start;
        work.counts[0] = take;
        out.push(work);
        start += take;
        rem -= take;
    }
}

/// Build [`WStackGridParamsGpu`] for one layer and term chunk.
#[allow(clippy::too_many_arguments)]
pub(crate) fn make_grid_params(
    plan: &WStackPlan,
    layer_k: usize,
    active_gpol: usize,
    term_offset: usize,
    active_terms: usize,
    mode_psf: bool,
    subtract_pred: bool,
    total_work: u32,
) -> WStackGridParamsGpu {
    let [nx, ny] = plan.geometry().grid_shape();
    WStackGridParamsGpu {
        grid_nx: nx as u32,
        grid_ny: ny as u32,
        layer_k: layer_k as u32,
        w_uv: plan.uv_kernel().width,
        beta_uv: plan.uv_kernel().beta as f32,
        inv_half_w_uv: plan.uv_kernel().inv_half_width as f32,
        beta_w: plan.w_kernel().beta as f32,
        inv_half_w_w: plan.w_kernel().inv_half_width as f32,
        gpols: plan.polarization().grid_pols() as u32,
        active_gpol: active_gpol as u32,
        term_offset: term_offset as u32,
        active_terms: active_terms as u32,
        mode_psf: u32::from(mode_psf),
        subtract_pred: u32::from(subtract_pred),
        total_work,
        w0: plan.w0() as f32,
        dw: plan.dw() as f32,
        n_mid_minus_1: plan.n_mid_minus_1() as f32,
    }
}

/// Dispatch `wstack_degrid_tg` over one staged batch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_degrid_batch(
    device: &'static Device,
    pipes: &WStackPipelines,
    params: &WStackGridParamsGpu,
    layer_grids: &Buffer,
    sample_buf: &Buffer,
    work_buf: &Buffer,
    pred_buf: &Buffer,
) -> Result<(), OperatorError> {
    let tg_bytes = (params.active_terms as usize) * 256 * 8;
    run_single_cmd(device, |encoder| {
        encoder.setComputePipelineState(&pipes.degrid_tg.state);
        let p_ptr = NonNull::from(params).cast();
        // SAFETY: buffers outlive command buffer; layout matches `wstack.metal`.
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(&layer_grids.raw), 0, 0);
            encoder.setBuffer_offset_atIndex(Some(&sample_buf.raw), 0, 1);
            encoder.setBuffer_offset_atIndex(Some(&work_buf.raw), 0, 2);
            encoder.setBuffer_offset_atIndex(Some(&pred_buf.raw), 0, 3);
            encoder.setBytes_length_atIndex(p_ptr, size_of::<WStackGridParamsGpu>(), 4);
            encoder.setThreadgroupMemoryLength_atIndex(tg_bytes, 0);
        }
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: params.total_work as usize,
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: DEGRID_TG_THREADS,
                height: 1,
                depth: 1,
            },
        );
    })
}

/// Zero `active_terms` complex `f32` grids on the GPU.
pub(crate) fn dispatch_clear_grid(
    device: &'static Device,
    pipes: &WStackPipelines,
    params: &WStackGridParamsGpu,
    layer_grids: &Buffer,
) -> Result<(), OperatorError> {
    let total_cells =
        (params.active_terms as usize) * (params.grid_nx as usize) * (params.grid_ny as usize);
    run_single_cmd(device, |encoder| {
        encoder.setComputePipelineState(&pipes.clear_grid.state);
        let p_ptr = NonNull::from(params).cast();
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(&layer_grids.raw), 0, 0);
            encoder.setBytes_length_atIndex(p_ptr, size_of::<WStackGridParamsGpu>(), 1);
        }
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: total_cells.div_ceil(256),
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: 256,
                height: 1,
                depth: 1,
            },
        );
    })
}

/// Dispatch `wstack_grid_tg` over one staged batch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_grid_batch(
    device: &'static Device,
    pipes: &WStackPipelines,
    params: &WStackGridParamsGpu,
    sample_buf: &Buffer,
    extra_buf: &Buffer,
    work_buf: &Buffer,
    pred_buf: &Buffer,
    layer_grids: &Buffer,
) -> Result<(), OperatorError> {
    run_single_cmd(device, |encoder| {
        encoder.setComputePipelineState(&pipes.grid_tg.state);
        let p_ptr = NonNull::from(params).cast();
        // SAFETY: buffers outlive command buffer; layout matches `wstack.metal`.
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(&sample_buf.raw), 0, 0);
            encoder.setBuffer_offset_atIndex(Some(&extra_buf.raw), 0, 1);
            encoder.setBuffer_offset_atIndex(Some(&work_buf.raw), 0, 2);
            encoder.setBuffer_offset_atIndex(Some(&pred_buf.raw), 0, 3);
            encoder.setBuffer_offset_atIndex(Some(&layer_grids.raw), 0, 4);
            encoder.setBytes_length_atIndex(p_ptr, size_of::<WStackGridParamsGpu>(), 5);
        }
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: params.total_work as usize,
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: GRID_TG_THREADS,
                height: 1,
                depth: 1,
            },
        );
    })
}

/// Active sample count across `store.buckets()[layer_bucket_range(k)]`.
pub(crate) fn layer_active_samples(store: &WStackSampleStore, k: usize) -> usize {
    store.buckets()[store.layer_bucket_range(k)]
        .iter()
        .map(|b| b.samples.len())
        .sum()
}
