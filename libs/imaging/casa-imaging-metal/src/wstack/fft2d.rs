// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused 4-step mixed-radix (`2^a · 3^b · 5^c`) Stockham 2D centered `f32` FFT
//! encoder for Metal W-stacking, with smooth axis planning and transparent
//! CPU-FFTW fallback for unusual non-2-3-5 grid radices.

use std::ptr::NonNull;

use casa_imaging_operator::{DeviceFailure, OperatorError, WStackCpuFft, WStackPlan};
use num_complex::Complex32;
use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_metal::{
    MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLSize,
};

use crate::device::{Buffer, Device};

use super::WStackPipelines;

/// Maximum 1D sub-transform factor length supported in threadgroup ping-pong
/// memory (`2 × (4 + 1) × 256 × 8 B = 20 KiB <= 32 KiB`).
const MAX_SUB_FACTOR: usize = 256;

/// Threads per threadgroup for all 4-step FFT kernels (`4` SIMD groups).
const FFT_TG_THREADS: usize = 128;

/// Exact `#[repr(C)]` match to `FftAxisParams` in `kernels/fft2d.metal` (48 B).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct FftAxisParamsGpu {
    pub n: u32,
    pub n1: u32,
    pub n2: u32,
    pub n_stages1: u32,
    pub n_stages2: u32,
    pub batch1: u32,
    pub batch2: u32,
    pub center_sign: f32,
    pub stages1: [u8; 8],
    pub stages2: [u8; 8],
}

const _: () = assert!(size_of::<FftAxisParamsGpu>() == 48);

/// Exact `#[repr(C)]` match to `Fft2dParams` in `kernels/fft2d.metal` (152 B).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fft2dParamsGpu {
    pub ax_x: FftAxisParamsGpu,
    pub ax_y: FftAxisParamsGpu,
    pub img_nx: u32,
    pub img_ny: u32,
    pub ox: u32,
    pub oy: u32,
    pub ref_x: f32,
    pub ref_y: f32,
    pub dx: f32,
    pub dy: f32,
    pub n_minus_1_min: f32,
    pub inv_delta_n: f32,
    pub n_mid_minus_1: f32,
    pub wk: f32,
    pub corr_w_len: u32,
    pub is_complex_sky: u32,
}

const _: () = assert!(size_of::<Fft2dParamsGpu>() == 152);

/// Plan one even axis `n = n1 * n2` where both `n1` and `n2` are smooth
/// `2^a · 3^b · 5^c` numbers in `2..=256`, or return `None` if `n` has a prime
/// factor `>= 7` or cannot split within `MAX_SUB_FACTOR`.
#[must_use]
pub(crate) fn plan_smooth_axis(n: usize) -> Option<FftAxisParamsGpu> {
    if n < 4 || !n.is_multiple_of(2) || !is_smooth_235(n) {
        return None;
    }
    // Search all divisors `d` of `n` in `2..=MAX_SUB_FACTOR` minimizing `|n1 - n2|`.
    let target = (n as f64).sqrt();
    let mut best: Option<(usize, usize)> = None;
    let mut best_score = f64::INFINITY;
    let mut d = 2_usize;
    while d * d <= n && d <= MAX_SUB_FACTOR {
        if n.is_multiple_of(d) {
            let other = n / d;
            if (2..=MAX_SUB_FACTOR).contains(&other) {
                let score = ((d as f64) - target).abs();
                if score < best_score {
                    best_score = score;
                    best = Some((d, other));
                }
            }
        }
        d += 1;
    }
    let (n1, n2) = best?;
    let (stages1, n_stages1) = factor_stages(n1)?;
    let (stages2, n_stages2) = factor_stages(n2)?;
    let batch1 = choose_batch(n1);
    let batch2 = choose_batch(n2);
    let center_sign = if (n / 2).is_multiple_of(2) {
        1.0_f32
    } else {
        -1.0_f32
    };
    Some(FftAxisParamsGpu {
        n: n as u32,
        n1: n1 as u32,
        n2: n2 as u32,
        n_stages1: n_stages1 as u32,
        n_stages2: n_stages2 as u32,
        batch1,
        batch2,
        center_sign,
        stages1,
        stages2,
    })
}

fn is_smooth_235(mut n: usize) -> bool {
    if n == 0 {
        return false;
    }
    for p in [2_usize, 3, 5] {
        while n.is_multiple_of(p) {
            n /= p;
        }
    }
    n == 1
}

/// Factor `m` into `<= 8` Stockham radices in `{4, 5, 3, 2}` (preferring
/// radix-4 over pairs of radix-2).
fn factor_stages(mut m: usize) -> Option<([u8; 8], usize)> {
    let mut stages = [0_u8; 8];
    let mut len = 0_usize;
    for r in [4_usize, 5, 3, 2] {
        while m.is_multiple_of(r) {
            if len >= 8 {
                return None;
            }
            stages[len] = r as u8;
            len += 1;
            m /= r;
        }
    }
    (m == 1 && len > 0).then_some((stages, len))
}

/// Choose parallel batch width `B ∈ {4, 8, 16}` keeping threadgroup memory
/// `2 × (B + 1) × m × 8 B <= 16 KiB` so at least 2 threadgroups stay resident
/// per Apple Silicon GPU core for full DRAM latency hiding.
const fn choose_batch(m: usize) -> u32 {
    if m <= 60 {
        16
    } else if m <= 112 {
        8
    } else {
        4
    }
}

/// Build base [`Fft2dParamsGpu`] for `plan` (`wk` is updated per `w`-layer).
pub(crate) fn base_fft_params(plan: &WStackPlan) -> (Fft2dParamsGpu, bool) {
    let [nx, ny] = plan.geometry().grid_shape();
    let [img_nx, img_ny] = plan.geometry().image().shape;
    let [ox, oy] = plan.geometry().image_origin();
    let [ref_x, ref_y] = plan.geometry().image().reference_pixel;
    let [dx, dy] = plan.geometry().image().increment_rad;

    let ax_x_opt = plan_smooth_axis(nx);
    let ax_y_opt = plan_smooth_axis(ny);
    let gpu_supported = ax_x_opt.is_some() && ax_y_opt.is_some();

    let dummy = |len: usize| FftAxisParamsGpu {
        n: len as u32,
        n1: 1,
        n2: len as u32,
        n_stages1: 0,
        n_stages2: 0,
        batch1: 1,
        batch2: 1,
        center_sign: 1.0,
        stages1: [0; 8],
        stages2: [0; 8],
    };

    let params = Fft2dParamsGpu {
        ax_x: ax_x_opt.unwrap_or_else(|| dummy(nx)),
        ax_y: ax_y_opt.unwrap_or_else(|| dummy(ny)),
        img_nx: img_nx as u32,
        img_ny: img_ny as u32,
        ox: ox as u32,
        oy: oy as u32,
        ref_x: ref_x as f32,
        ref_y: ref_y as f32,
        dx: dx as f32,
        dy: dy as f32,
        n_minus_1_min: plan.n_minus_1_min() as f32,
        inv_delta_n: (1.0 / plan.delta_n()) as f32,
        n_mid_minus_1: plan.n_mid_minus_1() as f32,
        wk: 0.0,
        corr_w_len: plan.corr_w_lut().len() as u32,
        is_complex_sky: u32::from(!plan.polarization().is_hermitian_real()),
    };
    (params, gpu_supported)
}

/// Encode all 4 fused forward passes (`model -> centered UV grid` at byte
/// offset `grid_offset`) into an active Metal command buffer.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_forward_2d(
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    pipes: &WStackPipelines,
    params: &Fft2dParamsGpu,
    model_real: &Buffer,
    model_cplx: &Buffer,
    model_byte_offset: usize,
    corr_x: &Buffer,
    corr_y: &Buffer,
    corr_w_lut: &Buffer,
    tmp_buf: &Buffer,
    grid_buf: &Buffer,
    grid_byte_offset: usize,
) {
    let p_ptr = NonNull::from(params).cast();
    let p_len = size_of::<Fft2dParamsGpu>();
    let img_ny = params.img_ny as usize;
    let nx = params.ax_x.n as usize;
    let n1x = params.ax_x.n1 as usize;
    let n2x = params.ax_x.n2 as usize;
    let b1x = params.ax_x.batch1 as usize;
    let b2x = params.ax_x.batch2 as usize;
    let n1y = params.ax_y.n1 as usize;
    let n2y = params.ax_y.n2 as usize;
    let b1y = params.ax_y.batch1 as usize;
    let b2y = params.ax_y.batch2 as usize;
    let tg_size = MTLSize {
        width: FFT_TG_THREADS,
        height: 1,
        depth: 1,
    };

    let (real_off, cplx_off) = if params.is_complex_sky != 0 {
        (0, model_byte_offset)
    } else {
        (model_byte_offset, 0)
    };

    // Pass 1: Fused w-screen + corr + X-step 1 (rows `0..img_ny`).
    encoder.setComputePipelineState(&pipes.fft_fwd_x1.state);
    // SAFETY: buffers outlive command buffer; byte offsets and struct sizes match `fft2d.metal`.
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&model_real.raw), real_off, 0);
        encoder.setBuffer_offset_atIndex(Some(&model_cplx.raw), cplx_off, 1);
        encoder.setBuffer_offset_atIndex(Some(&corr_x.raw), 0, 2);
        encoder.setBuffer_offset_atIndex(Some(&corr_y.raw), 0, 3);
        encoder.setBuffer_offset_atIndex(Some(&corr_w_lut.raw), 0, 4);
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 5);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 6);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n1x * (b1x + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: n2x.div_ceil(b1x),
            height: img_ny,
            depth: 1,
        },
        tg_size,
    );

    // Pass 2: X-step 2 (`tmp -> grid[0..img_ny, 0..nx]`).
    encoder.setComputePipelineState(&pipes.fft_fwd_x2.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 0);
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n2x * (b2x + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: n1x.div_ceil(b2x),
            height: img_ny,
            depth: 1,
        },
        tg_size,
    );

    // Pass 3: Zero-row pruned Y-step 1 (`grid -> tmp`).
    encoder.setComputePipelineState(&pipes.fft_fwd_y1.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 0);
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n1y * (b1y + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: nx.div_ceil(b1y),
            height: n2y,
            depth: 1,
        },
        tg_size,
    );

    // Pass 4: Y-step 2 (`tmp -> grid[0..ny, 0..nx]`).
    encoder.setComputePipelineState(&pipes.fft_fwd_y2.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 0);
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n2y * (b2y + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: nx.div_ceil(b2y),
            height: n1y,
            depth: 1,
        },
        tg_size,
    );
}

/// Encode all 4 fused inverse passes (`centered UV grid -> accumulate into sky_accum`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_inverse_2d(
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    pipes: &WStackPipelines,
    params: &Fft2dParamsGpu,
    grid_buf: &Buffer,
    grid_byte_offset: usize,
    tmp_buf: &Buffer,
    sky_real: &Buffer,
    sky_cplx: &Buffer,
    sky_byte_offset: usize,
) {
    let p_ptr = NonNull::from(params).cast();
    let p_len = size_of::<Fft2dParamsGpu>();
    let img_ny = params.img_ny as usize;
    let nx = params.ax_x.n as usize;
    let n1x = params.ax_x.n1 as usize;
    let n2x = params.ax_x.n2 as usize;
    let b1x = params.ax_x.batch1 as usize;
    let b2x = params.ax_x.batch2 as usize;
    let n1y = params.ax_y.n1 as usize;
    let n2y = params.ax_y.n2 as usize;
    let b1y = params.ax_y.batch1 as usize;
    let b2y = params.ax_y.batch2 as usize;
    let tg_size = MTLSize {
        width: FFT_TG_THREADS,
        height: 1,
        depth: 1,
    };

    let (real_off, cplx_off) = if params.is_complex_sky != 0 {
        (0, sky_byte_offset)
    } else {
        (sky_byte_offset, 0)
    };

    // Pass 1: Y-step 1 over full `ny`.
    encoder.setComputePipelineState(&pipes.fft_inv_y1.state);
    // SAFETY: buffers outlive command buffer; offsets and struct sizes match `fft2d.metal`.
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 0);
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n1y * (b1y + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: nx.div_ceil(b1y),
            height: n2y,
            depth: 1,
        },
        tg_size,
    );

    // Pass 2: Y-step 2 cropped to `[oy, oy + img_ny)` into `grid_buf`.
    encoder.setComputePipelineState(&pipes.fft_inv_y2.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 0);
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n2y * (b2y + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: nx.div_ceil(b2y),
            height: n1y,
            depth: 1,
        },
        tg_size,
    );

    // Pass 3: X-step 1 over cropped rows `0..img_ny`.
    encoder.setComputePipelineState(&pipes.fft_inv_x1.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 0);
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 1);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 2);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n1x * (b1x + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: n2x.div_ceil(b1x),
            height: img_ny,
            depth: 1,
        },
        tg_size,
    );

    // Pass 4: X-step 2 + crop `[ox, ox + img_nx)` + fused `exp(-2pi i w_k n')` sky accumulate.
    encoder.setComputePipelineState(&pipes.fft_inv_x2_screen.state);
    unsafe {
        encoder.setBuffer_offset_atIndex(Some(&tmp_buf.raw), 0, 0);
        encoder.setBuffer_offset_atIndex(Some(&sky_real.raw), real_off, 1);
        encoder.setBuffer_offset_atIndex(Some(&sky_cplx.raw), cplx_off, 2);
        encoder.setBytes_length_atIndex(p_ptr, p_len, 3);
        encoder.setThreadgroupMemoryLength_atIndex(2 * n2x * (b2x + 1) * 8, 0);
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: n1x.div_ceil(b2x),
            height: img_ny,
            depth: 1,
        },
        tg_size,
    );
}

/// CPU-FFTW fallback for forward screen + centered 2D FFT when `[nx, ny]`
/// contains a prime factor `>= 7` (or factor `> 256`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_forward_cpu_fft_fallback(
    device: &'static Device,
    pipes: &WStackPipelines,
    cpu_fft: &mut WStackCpuFft,
    params: &Fft2dParamsGpu,
    model_real: &Buffer,
    model_cplx: &Buffer,
    model_byte_offset: usize,
    corr_x: &Buffer,
    corr_y: &Buffer,
    corr_w_lut: &Buffer,
    grid_buf: &mut Buffer,
    grid_cell_offset: usize,
    grid_cells: usize,
) -> Result<(), OperatorError> {
    let slice = &mut grid_buf.slice_mut::<Complex32>(grid_cell_offset + grid_cells)
        [grid_cell_offset..grid_cell_offset + grid_cells];
    slice.fill(Complex32::default());

    let (real_off, cplx_off) = if params.is_complex_sky != 0 {
        (0, model_byte_offset)
    } else {
        (model_byte_offset, 0)
    };
    let grid_byte_offset = grid_cell_offset * size_of::<Complex32>();
    run_single_cmd(device, |encoder| {
        encoder.setComputePipelineState(&pipes.prep_screen_full.state);
        let p_ptr = NonNull::from(params).cast();
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(&model_real.raw), real_off, 0);
            encoder.setBuffer_offset_atIndex(Some(&model_cplx.raw), cplx_off, 1);
            encoder.setBuffer_offset_atIndex(Some(&corr_x.raw), 0, 2);
            encoder.setBuffer_offset_atIndex(Some(&corr_y.raw), 0, 3);
            encoder.setBuffer_offset_atIndex(Some(&corr_w_lut.raw), 0, 4);
            encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 5);
            encoder.setBytes_length_atIndex(p_ptr, size_of::<Fft2dParamsGpu>(), 6);
        }
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: (params.img_nx as usize).div_ceil(16),
                height: (params.img_ny as usize).div_ceil(16),
                depth: 1,
            },
            MTLSize {
                width: 16,
                height: 16,
                depth: 1,
            },
        );
    })?;

    let slice = &mut grid_buf.slice_mut::<Complex32>(grid_cell_offset + grid_cells)
        [grid_cell_offset..grid_cell_offset + grid_cells];
    cpu_fft.transform(slice, false)
}

/// CPU-FFTW fallback for centered inverse 2D FFT + GPU screen accumulate when
/// `[nx, ny]` contains a prime factor `>= 7`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_inverse_cpu_fft_fallback(
    device: &'static Device,
    pipes: &WStackPipelines,
    cpu_fft: &mut WStackCpuFft,
    params: &Fft2dParamsGpu,
    grid_buf: &mut Buffer,
    grid_cell_offset: usize,
    grid_cells: usize,
    sky_real: &Buffer,
    sky_cplx: &Buffer,
    sky_byte_offset: usize,
) -> Result<(), OperatorError> {
    let slice = &mut grid_buf.slice_mut::<Complex32>(grid_cell_offset + grid_cells)
        [grid_cell_offset..grid_cell_offset + grid_cells];
    cpu_fft.transform(slice, true)?;

    let (real_off, cplx_off) = if params.is_complex_sky != 0 {
        (0, sky_byte_offset)
    } else {
        (sky_byte_offset, 0)
    };
    let grid_byte_offset = grid_cell_offset * size_of::<Complex32>();
    run_single_cmd(device, |encoder| {
        encoder.setComputePipelineState(&pipes.accum_screen_full.state);
        let p_ptr = NonNull::from(params).cast();
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(&grid_buf.raw), grid_byte_offset, 0);
            encoder.setBuffer_offset_atIndex(Some(&sky_real.raw), real_off, 1);
            encoder.setBuffer_offset_atIndex(Some(&sky_cplx.raw), cplx_off, 2);
            encoder.setBytes_length_atIndex(p_ptr, size_of::<Fft2dParamsGpu>(), 3);
        }
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: (params.img_nx as usize).div_ceil(16),
                height: (params.img_ny as usize).div_ceil(16),
                depth: 1,
            },
            MTLSize {
                width: 16,
                height: 16,
                depth: 1,
            },
        );
    })
}

/// Submit one synchronous command buffer encoded by `encode`.
pub(crate) fn run_single_cmd(
    device: &'static Device,
    encode: impl FnOnce(&ProtocolObject<dyn MTLComputeCommandEncoder>),
) -> Result<(), OperatorError> {
    let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
    let cmd: Retained<ProtocolObject<dyn MTLCommandBuffer>> = objc2::rc::autoreleasepool(|_| {
        let cmd = device.queue.commandBuffer().ok_or(failed.clone())?;
        let encoder = cmd.computeCommandEncoder().ok_or(failed.clone())?;
        encode(&encoder);
        encoder.endEncoding();
        cmd.commit();
        Ok::<_, OperatorError>(cmd)
    })?;
    cmd.waitUntilCompleted();
    if cmd.status() == MTLCommandBufferStatus::Error {
        return Err(failed);
    }
    Ok(())
}
