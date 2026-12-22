// SPDX-License-Identifier: LGPL-3.0-or-later
//! Gate 0 empirical GPU micro-probe for Milestone 11 (#991 fixed-point Metal
//! accumulation vs current 3-grid TwoSum `atomic_float` and `atomic_ulong`
//! MSL 3.0 check).
//!
//! Also isolates the Apple M4 return-value vs discarded-return-value atomic
//! behavior discovered during Gate 0.
//!
//! Run with:
//! `CARGO_INCREMENTAL=0 cargo test -p casa-imaging-metal --release --test api -- m11_gate0_probe --ignored --nocapture`

#![cfg(all(target_os = "macos", not(coverage)))]

use std::ptr::NonNull;

use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_foundation::NSString;
use objc2_metal::{
    MTLBuffer, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLCompileOptions, MTLComputeCommandEncoder, MTLComputePipelineState,
    MTLCreateSystemDefaultDevice, MTLDevice, MTLGPUFamily, MTLLanguageVersion, MTLLibrary,
    MTLResourceOptions, MTLSize,
};

const PROBE_MSL: &str = r#"
#include <metal_stdlib>
using namespace metal;

struct ProbeSample {
    int2 origin;
    ushort2 fine;
    uint _pad0;
    float2 value;
    float spectral;
    uint _pad1;
};

struct ProbeParams {
    uint samples;
    uint nx;
    uint ny;
    uint support;
    uint gpols;
    uint nterms;
    uint stride;
    uint replicas;
    uint oversampling;
    uint dense;
    ulong cells;
    float scale;
    uint _pad;
};

static inline uint sample_index(constant ProbeParams &p, uint slot) {
    return (p.stride != 0u && slot < p.samples)
               ? uint((ulong(slot) * ulong(p.stride)) % ulong(p.samples))
               : slot;
}

static inline void accumulate_twosum_noret(device atomic_float *grid, ulong at, float value, ulong comp) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    if (value == 0.0f) return;
    float previous = atomic_fetch_add_explicit(&grid[at], value, memory_order_relaxed);
    float sum = previous + value;
    float part = sum - previous;
    float error = (previous - (sum - part)) + (value - part);
    if (isfinite(error) && error != 0.0f) {
        float low = atomic_fetch_add_explicit(&grid[comp + at], error, memory_order_relaxed);
        float low_sum = low + error;
        float low_part = low_sum - low;
        float low_error = (low - (low_sum - low_part)) + (error - low_part);
        if (isfinite(low_error) && low_error != 0.0f) {
            atomic_fetch_add_explicit(&grid[2UL * comp + at], low_error, memory_order_relaxed);
        }
    }
}

static inline void accumulate_twosum_ret(device atomic_float *grid, ulong at, float value, ulong comp, thread uint &sink) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    if (value == 0.0f) return;
    float previous = atomic_fetch_add_explicit(&grid[at], value, memory_order_relaxed);
    float sum = previous + value;
    float part = sum - previous;
    float error = (previous - (sum - part)) + (value - part);
    if (isfinite(error) && error != 0.0f) {
        float low = atomic_fetch_add_explicit(&grid[comp + at], error, memory_order_relaxed);
        float low_sum = low + error;
        float low_part = low_sum - low;
        float low_error = (low - (low_sum - low_part)) + (error - low_part);
        if (isfinite(low_error) && low_error != 0.0f) {
            float tail = atomic_fetch_add_explicit(&grid[2UL * comp + at], low_error, memory_order_relaxed);
            sink ^= as_type<uint>(tail);
        }
    }
}

static inline void accumulate_fp_carry_noret(device atomic_uint *lo, device atomic_int *hi,
                                             ulong at, float value, float scale) {
    int q = int(rint(value * scale));
    if (q == 0) return;
    uint q_lo = uint(q);
    int q_hi = q >> 31;
    uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
    int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
    if (dhi != 0) {
        atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
    }
}

static inline void accumulate_fp_carry_ret(device atomic_uint *lo, device atomic_int *hi,
                                           ulong at, float value, float scale, thread uint &sink) {
    int q = int(rint(value * scale));
    if (q == 0) return;
    uint q_lo = uint(q);
    int q_hi = q >> 31;
    uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
    int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
    if (dhi != 0) {
        int prev_hi = atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        sink ^= as_type<uint>(prev_hi);
    }
}

static inline void accumulate_fp_24hd_ret(device atomic_uint *lo, device atomic_int *hi,
                                          ulong at, float value, float scale, thread uint &sink) {
    long q = long(rint(value * scale));
    if (q == 0L) return;
    uint q_lo = uint(ulong(q) & 0xffffffffUL);
    int q_hi = int(q >> 32);
    uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
    int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
    if (dhi != 0) {
        int prev_hi = atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        sink ^= as_type<uint>(prev_hi);
    }
}

// --- Single-lane kernels (7x7 separable) ---
#define SINGLE_BODY(ACC_EXPR) \
    if (pos >= p.samples) return; \
    uint idx = sample_index(p, pos); \
    ProbeSample s = samples[idx]; \
    uint sup = p.support; \
    ulong plane_cells = ulong(p.nx) * ulong(p.ny); \
    uint sink = 0u; \
    float rx[16]; \
    uint ox_base = uint(s.fine.x) * sup; \
    uint oy_base = uint(s.fine.y) * sup; \
    for (uint ix = 0; ix < sup; ++ix) rx[ix] = rows[ox_base + ix]; \
    for (uint iy = 0; iy < sup; ++iy) { \
        float wy = rows[oy_base + iy]; \
        ulong row_cell = ulong(s.origin.y + int(iy)) * ulong(p.nx) + ulong(s.origin.x); \
        for (uint ix = 0; ix < sup; ++ix) { \
            float tap = rx[ix] * wy; \
            float2 v = s.value * tap; \
            ulong cell = row_cell + ulong(ix); \
            for (uint gp = 0; gp < p.gpols; ++gp) { \
                ulong base = ulong(gp * p.nterms) * plane_cells + cell; \
                float2 term_v = v; \
                for (uint t = 0; t < p.nterms; ++t) { \
                    ulong at = rep + 2UL * (base + ulong(t) * plane_cells); \
                    ACC_EXPR; \
                    term_v *= s.spectral; \
                } \
            } \
        } \
    } \
    if (sink == 0xdeadbeefu && pos == 0xffffffffu) out_sink[0] = sink;

kernel void k_ts_noret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                       device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                       constant ProbeParams &p [[buffer(4)]], uint pos [[thread_position_in_grid]]) {
    ulong comp = 2UL * p.cells; ulong rep = 0UL;
    SINGLE_BODY({ accumulate_twosum_noret(grid, at, term_v.x, comp); accumulate_twosum_noret(grid, at + 1UL, term_v.y, comp); })
}

kernel void k_ts_ret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                     device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                     constant ProbeParams &p [[buffer(4)]], uint pos [[thread_position_in_grid]]) {
    ulong comp = 2UL * p.cells; ulong rep = 0UL;
    SINGLE_BODY({ accumulate_twosum_ret(grid, at, term_v.x, comp, sink); accumulate_twosum_ret(grid, at + 1UL, term_v.y, comp, sink); })
}

kernel void k_1x_f32_noret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                           device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                           constant ProbeParams &p [[buffer(4)]], uint pos [[thread_position_in_grid]]) {
    ulong rep = 0UL;
    SINGLE_BODY({ atomic_fetch_add_explicit(&grid[at], term_v.x, memory_order_relaxed); atomic_fetch_add_explicit(&grid[at + 1UL], term_v.y, memory_order_relaxed); })
}

kernel void k_1x_f32_ret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                         device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                         constant ProbeParams &p [[buffer(4)]], uint pos [[thread_position_in_grid]]) {
    ulong rep = 0UL;
    SINGLE_BODY({
        sink ^= as_type<uint>(atomic_fetch_add_explicit(&grid[at], term_v.x, memory_order_relaxed));
        sink ^= as_type<uint>(atomic_fetch_add_explicit(&grid[at + 1UL], term_v.y, memory_order_relaxed));
    })
}

kernel void k_1x_u32_ret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                         device atomic_uint *lo [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                         constant ProbeParams &p [[buffer(4)]], uint pos [[thread_position_in_grid]]) {
    ulong rep = 0UL;
    SINGLE_BODY({
        sink ^= atomic_fetch_add_explicit(&lo[at], uint(int(rint(term_v.x * p.scale))), memory_order_relaxed);
        sink ^= atomic_fetch_add_explicit(&lo[at + 1UL], uint(int(rint(term_v.y * p.scale))), memory_order_relaxed);
    })
}

kernel void k_fp_carry_noret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                             device atomic_uint *lo [[buffer(2)]], device atomic_int *hi [[buffer(3)]],
                             device uint *out_sink [[buffer(4)]], constant ProbeParams &p [[buffer(5)]],
                             uint pos [[thread_position_in_grid]]) {
    ulong rep = ulong(pos & (p.replicas - 1u)) * (2UL * p.cells);
    SINGLE_BODY({ accumulate_fp_carry_noret(lo, hi, at, term_v.x, p.scale); accumulate_fp_carry_noret(lo, hi, at + 1UL, term_v.y, p.scale); })
}

kernel void k_fp_carry_ret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                           device atomic_uint *lo [[buffer(2)]], device atomic_int *hi [[buffer(3)]],
                           device uint *out_sink [[buffer(4)]], constant ProbeParams &p [[buffer(5)]],
                           uint pos [[thread_position_in_grid]]) {
    ulong rep = ulong(pos & (p.replicas - 1u)) * (2UL * p.cells);
    SINGLE_BODY({ accumulate_fp_carry_ret(lo, hi, at, term_v.x, p.scale, sink); accumulate_fp_carry_ret(lo, hi, at + 1UL, term_v.y, p.scale, sink); })
}

kernel void k_fp_24hd_ret(device const ProbeSample *samples [[buffer(0)]], device const float *rows [[buffer(1)]],
                          device atomic_uint *lo [[buffer(2)]], device atomic_int *hi [[buffer(3)]],
                          device uint *out_sink [[buffer(4)]], constant ProbeParams &p [[buffer(5)]],
                          uint pos [[thread_position_in_grid]]) {
    ulong rep = ulong(pos & (p.replicas - 1u)) * (2UL * p.cells);
    SINGLE_BODY({ accumulate_fp_24hd_ret(lo, hi, at, term_v.x, p.scale, sink); accumulate_fp_24hd_ret(lo, hi, at + 1UL, term_v.y, p.scale, sink); })
}

// --- SIMD-group dense kernels (15x15) ---
#define SIMD_BODY(ACC_EXPR) \
    uint slot = group * simdgroups + simdgroup; \
    if (slot >= p.samples) return; \
    uint idx = sample_index(p, slot); \
    ProbeSample s = samples[idx]; \
    uint sup = p.support; \
    uint taps = sup * sup; \
    ulong plane_cells = ulong(p.nx) * ulong(p.ny); \
    uint tile = uint(s.fine.y) * p.oversampling + uint(s.fine.x); \
    ulong tile_off = ulong(tile) * ulong(taps); \
    uint sink = 0u; \
    for (uint k = lane; k < taps; k += width) { \
        uint ix = k % sup; \
        uint iy = k / sup; \
        float2 tap = dense[tile_off + ulong(k)]; \
        float2 v = float2(s.value.x * tap.x - s.value.y * tap.y, \
                          s.value.x * tap.y + s.value.y * tap.x); \
        ulong cell = ulong(s.origin.y + int(iy)) * ulong(p.nx) + ulong(s.origin.x + int(ix)); \
        for (uint gp = 0; gp < p.gpols; ++gp) { \
            ulong base = ulong(gp * p.nterms) * plane_cells + cell; \
            float2 term_v = v; \
            for (uint t = 0; t < p.nterms; ++t) { \
                ulong at = rep + 2UL * (base + ulong(t) * plane_cells); \
                ACC_EXPR; \
                term_v *= s.spectral; \
            } \
        } \
    } \
    if (sink == 0xdeadbeefu && slot == 0xffffffffu) out_sink[0] = sink;

kernel void d_ts_ret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                     device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                     constant ProbeParams &p [[buffer(4)]],
                     uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                     uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong comp = 2UL * p.cells; ulong rep = 0UL;
    SIMD_BODY({ accumulate_twosum_ret(grid, at, term_v.x, comp, sink); accumulate_twosum_ret(grid, at + 1UL, term_v.y, comp, sink); })
}

kernel void d_ts_noret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                       device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                       constant ProbeParams &p [[buffer(4)]],
                       uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                       uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong comp = 2UL * p.cells; ulong rep = 0UL;
    SIMD_BODY({ accumulate_twosum_noret(grid, at, term_v.x, comp); accumulate_twosum_noret(grid, at + 1UL, term_v.y, comp); })
}

kernel void d_1x_f32_ret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                         device atomic_float *grid [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                         constant ProbeParams &p [[buffer(4)]],
                         uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                         uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong rep = 0UL;
    SIMD_BODY({
        sink ^= as_type<uint>(atomic_fetch_add_explicit(&grid[at], term_v.x, memory_order_relaxed));
        sink ^= as_type<uint>(atomic_fetch_add_explicit(&grid[at + 1UL], term_v.y, memory_order_relaxed));
    })
}

kernel void d_1x_u32_ret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                         device atomic_uint *lo [[buffer(2)]], device uint *out_sink [[buffer(3)]],
                         constant ProbeParams &p [[buffer(4)]],
                         uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                         uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong rep = 0UL;
    SIMD_BODY({
        sink ^= atomic_fetch_add_explicit(&lo[at], uint(int(rint(term_v.x * p.scale))), memory_order_relaxed);
        sink ^= atomic_fetch_add_explicit(&lo[at + 1UL], uint(int(rint(term_v.y * p.scale))), memory_order_relaxed);
    })
}

kernel void d_fp_carry_ret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                           device atomic_uint *lo [[buffer(2)]], device atomic_int *hi [[buffer(3)]],
                           device uint *out_sink [[buffer(4)]], constant ProbeParams &p [[buffer(5)]],
                           uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                           uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong rep = ulong((group * simdgroups + simdgroup) & (p.replicas - 1u)) * (2UL * p.cells);
    SIMD_BODY({ accumulate_fp_carry_ret(lo, hi, at, term_v.x, p.scale, sink); accumulate_fp_carry_ret(lo, hi, at + 1UL, term_v.y, p.scale, sink); })
}

kernel void d_fp_24hd_ret(device const ProbeSample *samples [[buffer(0)]], device const float2 *dense [[buffer(1)]],
                          device atomic_uint *lo [[buffer(2)]], device atomic_int *hi [[buffer(3)]],
                          device uint *out_sink [[buffer(4)]], constant ProbeParams &p [[buffer(5)]],
                          uint group [[threadgroup_position_in_grid]], uint simdgroup [[simdgroup_index_in_threadgroup]],
                          uint simdgroups [[simdgroups_per_threadgroup]], uint lane [[thread_index_in_simdgroup]], uint width [[threads_per_simdgroup]]) {
    ulong rep = ulong((group * simdgroups + simdgroup) & (p.replicas - 1u)) * (2UL * p.cells);
    SIMD_BODY({ accumulate_fp_24hd_ret(lo, hi, at, term_v.x, p.scale, sink); accumulate_fp_24hd_ret(lo, hi, at + 1UL, term_v.y, p.scale, sink); })
}

kernel void k_fold(device float *grid [[buffer(0)]], constant ProbeParams &p [[buffer(1)]], uint pos [[thread_position_in_grid]]) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    ulong floats = 2UL * p.cells;
    if (ulong(pos) >= floats) return;
    float h = grid[pos], l = grid[floats + pos], t = grid[2UL * floats + pos];
    float s = h + l; float sp = s - h; float e = (h - (s - sp)) + (l - sp);
    float tot = s + t; float tp = tot - s; float te = (s - (tot - tp)) + (t - tp);
    float r = e + te; float rp = r - e; float re = (e - (r - rp)) + (te - rp);
    grid[pos] = tot; grid[floats + pos] = isfinite(tot) ? r : 0.0f; grid[2UL * floats + pos] = isfinite(tot) ? re : 0.0f;
}

kernel void k_publish(device const uint *lo [[buffer(0)]], device const int *hi [[buffer(1)]],
                      device float *out [[buffer(2)]], constant ProbeParams &p [[buffer(3)]],
                      uint pos [[thread_position_in_grid]]) {
    ulong floats = 2UL * p.cells;
    if (ulong(pos) >= floats) return;
    ulong slo = 0UL; long shi = 0L;
    for (uint r = 0; r < p.replicas; ++r) {
        ulong at = ulong(r) * floats + ulong(pos);
        ulong next_lo = slo + ulong(lo[at]);
        shi += long(hi[at]) + long(next_lo >> 32);
        slo = next_lo & 0xffffffffUL;
    }
    float inv = 1.0f / p.scale;
    out[pos] = float(shi) * (4294967296.0f * inv) + float(slo) * inv;
}
"#;

#[repr(C)]
#[derive(Clone, Copy)]
struct ProbeSample {
    origin: [i32; 2],
    fine: [u16; 2],
    _pad0: u32,
    value: [f32; 2],
    spectral: f32,
    _pad1: u32,
}

const _: () = {
    assert!(size_of::<ProbeSample>() == 32);
    assert!(size_of::<ProbeParams>() == 56);
};

#[repr(C)]
#[derive(Clone, Copy)]
struct ProbeParams {
    samples: u32,
    nx: u32,
    ny: u32,
    support: u32,
    gpols: u32,
    nterms: u32,
    stride: u32,
    replicas: u32,
    oversampling: u32,
    dense: u32,
    cells: u64,
    scale: f32,
    _pad: u32,
}

fn permutation_stride(len: usize) -> u32 {
    if len <= 2 {
        return 1;
    }
    let mut step = ((len as f64) * 0.618_033_988_749_895) as usize;
    step = step.max(1).min(len - 1);
    fn gcd(mut a: usize, mut b: usize) -> usize {
        while b != 0 {
            let t = a % b;
            a = b;
            b = t;
        }
        a
    }
    while gcd(step, len) != 1 {
        step = (step + 1) % len;
        if step == 0 {
            step = 1;
        }
    }
    step as u32
}

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }
    fn unit(&mut self) -> f32 {
        (self.next_u64() >> 40) as f32 / (1u32 << 24) as f32
    }
    fn signed(&mut self) -> f32 {
        self.unit() * 2.0 - 1.0
    }
}

fn make_buffer<T: Copy>(
    device: &ProtocolObject<dyn MTLDevice>,
    data: &[T],
) -> Retained<ProtocolObject<dyn MTLBuffer>> {
    let bytes = std::mem::size_of_val(data).max(16);
    let buf = device
        .newBufferWithLength_options(bytes, MTLResourceOptions::StorageModeShared)
        .expect("alloc buffer");
    if !data.is_empty() {
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr().cast::<u8>(),
                buf.contents().cast::<u8>().as_ptr(),
                std::mem::size_of_val(data),
            );
        }
    }
    buf
}

fn make_zero_buffer(
    device: &ProtocolObject<dyn MTLDevice>,
    bytes: usize,
) -> Retained<ProtocolObject<dyn MTLBuffer>> {
    let len = bytes.max(16);
    let buf = device
        .newBufferWithLength_options(len, MTLResourceOptions::StorageModeShared)
        .expect("alloc zero buffer");
    unsafe {
        buf.contents().cast::<u8>().as_ptr().write_bytes(0, len);
    }
    buf
}

fn build_pso(
    device: &ProtocolObject<dyn MTLDevice>,
    lib: &ProtocolObject<dyn MTLLibrary>,
    name: &str,
) -> (
    Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    usize,
    usize,
) {
    let func = lib
        .newFunctionWithName(&NSString::from_str(name))
        .unwrap_or_else(|| panic!("missing kernel {name}"));
    let pso = device
        .newComputePipelineStateWithFunction_error(&func)
        .unwrap_or_else(|e| panic!("pso {name}: {e}"));
    let width = pso.threadExecutionWidth();
    let threads = 128usize.min(pso.maxTotalThreadsPerThreadgroup()) / width * width;
    (pso, threads, width)
}

type ProbePso = (
    Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    usize,
    usize,
);

fn run_kernel(
    queue: &ProtocolObject<dyn MTLCommandQueue>,
    pso: &ProbePso,
    is_simd: bool,
    buffers: &[&ProtocolObject<dyn MTLBuffer>],
    params: &ProbeParams,
    params_idx: usize,
) -> f64 {
    let (state, threads, width) = (&pso.0, pso.1, pso.2);
    objc2::rc::autoreleasepool(|_| {
        let cmd = queue.commandBuffer().unwrap();
        let enc = cmd.computeCommandEncoder().unwrap();
        enc.setComputePipelineState(state);
        for (i, buf) in buffers.iter().enumerate() {
            unsafe { enc.setBuffer_offset_atIndex(Some(*buf), 0, i) };
        }
        unsafe {
            enc.setBytes_length_atIndex(
                NonNull::from(params).cast(),
                size_of::<ProbeParams>(),
                params_idx,
            );
        }
        let samples_per_tg = if is_simd { threads / width } else { threads };
        enc.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: (params.samples as usize).div_ceil(samples_per_tg),
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: threads,
                height: 1,
                depth: 1,
            },
        );
        enc.endEncoding();
        cmd.commit();
        cmd.waitUntilCompleted();
        assert_eq!(cmd.status(), MTLCommandBufferStatus::Completed);
        (cmd.GPUEndTime() - cmd.GPUStartTime()) * 1000.0
    })
}

fn run_post(
    queue: &ProtocolObject<dyn MTLCommandQueue>,
    pso: &ProtocolObject<dyn MTLComputePipelineState>,
    threads: usize,
    buffers: &[&ProtocolObject<dyn MTLBuffer>],
    params: &ProbeParams,
    params_idx: usize,
) -> f64 {
    let floats = (2 * params.cells) as usize;
    objc2::rc::autoreleasepool(|_| {
        let cmd = queue.commandBuffer().unwrap();
        let enc = cmd.computeCommandEncoder().unwrap();
        enc.setComputePipelineState(pso);
        for (i, buf) in buffers.iter().enumerate() {
            unsafe { enc.setBuffer_offset_atIndex(Some(*buf), 0, i) };
        }
        unsafe {
            enc.setBytes_length_atIndex(
                NonNull::from(params).cast(),
                size_of::<ProbeParams>(),
                params_idx,
            );
        }
        enc.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: floats.div_ceil(threads),
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: threads,
                height: 1,
                depth: 1,
            },
        );
        enc.endEncoding();
        cmd.commit();
        cmd.waitUntilCompleted();
        assert_eq!(cmd.status(), MTLCommandBufferStatus::Completed);
        (cmd.GPUEndTime() - cmd.GPUStartTime()) * 1000.0
    })
}

fn median(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

fn sum_abs_f32(buf: &ProtocolObject<dyn MTLBuffer>, floats: usize) -> f64 {
    let s = unsafe { std::slice::from_raw_parts(buf.contents().cast::<f32>().as_ptr(), floats) };
    s.iter().map(|v| f64::from(v.abs())).sum()
}

struct Regime {
    name: &'static str,
    nx: u32,
    ny: u32,
    samples: usize,
    gpols: u32,
    nterms: u32,
    support: u32,
    oversampling: u32,
    dense: bool,
    box_radius: Option<i32>,
}

#[test]
#[ignore = "Gate 0 empirical Metal fixed-point vs TwoSum micro-probe"]
fn m11_gate0_fixed_point_vs_twosum_probe() {
    let Some(device) = MTLCreateSystemDefaultDevice() else {
        return;
    };
    if !device.supportsFamily(MTLGPUFamily::Metal3) || !device.hasUnifiedMemory() {
        return;
    }
    eprintln!(
        "=== Gate 0 GPU Probe (ret vs noret isolated) on: {} ===",
        device.name()
    );
    let queue = device.newCommandQueue().unwrap();
    let opts = MTLCompileOptions::new();
    if opts.languageVersion() < MTLLanguageVersion::Version3_0 {
        opts.setLanguageVersion(MTLLanguageVersion::Version3_0);
    }
    #[allow(deprecated)]
    opts.setFastMathEnabled(false);

    let lib = device
        .newLibraryWithSource_options_error(&NSString::from_str(PROBE_MSL), Some(&opts))
        .expect("probe library compile");
    let sink_buf = make_zero_buffer(&device, 16);
    let fold_pso = build_pso(&device, &lib, "k_fold");
    let pub_pso = build_pso(&device, &lib, "k_publish");

    let regimes = [
        Regime {
            name: "(a) Sunspot proxy 512x257, 4M in central 64x64, 7x7 sep, gpols=1 nterms=1",
            nx: 512,
            ny: 257,
            samples: 4_000_000,
            gpols: 1,
            nterms: 1,
            support: 7,
            oversampling: 100,
            dense: false,
            box_radius: Some(32),
        },
        Regime {
            name: "(b) 3C75 proxy 800x401, 2M Gaussian, 7x7 sep, gpols=4 nterms=2",
            nx: 800,
            ny: 401,
            samples: 2_000_000,
            gpols: 4,
            nterms: 2,
            support: 7,
            oversampling: 100,
            dense: false,
            box_radius: None,
        },
        Regime {
            name: "(c) W(128) proxy 2048x1025, 500k Gaussian, 15x15 dense, gpols=1 nterms=1",
            nx: 2048,
            ny: 1025,
            samples: 500_000,
            gpols: 1,
            nterms: 1,
            support: 15,
            oversampling: 16,
            dense: true,
            box_radius: None,
        },
    ];

    for r in &regimes {
        run_regime(&device, &queue, &lib, &sink_buf, &fold_pso, &pub_pso, r);
    }
}

type ProbeBuf = Retained<ProtocolObject<dyn MTLBuffer>>;

fn build_regime_inputs(device: &ProtocolObject<dyn MTLDevice>, r: &Regime) -> (ProbeBuf, ProbeBuf) {
    let mut rng = Rng(0x1234_5678_9abc_def0);
    let cx = (r.nx / 2) as i32;
    let cy = (r.ny / 2) as i32;
    let half = (r.support / 2) as i32;
    let mut samples = Vec::with_capacity(r.samples);
    for _ in 0..r.samples {
        let (ox, oy) = if let Some(rad) = r.box_radius {
            let x = cx + (rng.next_u64() % (2 * rad as u64)) as i32 - rad;
            let y = cy + (rng.next_u64() % (2 * rad as u64)) as i32 - rad;
            (
                (x - half).clamp(0, r.nx as i32 - r.support as i32),
                (y - half).clamp(0, r.ny as i32 - r.support as i32),
            )
        } else {
            let u1 = rng.unit().max(1e-6);
            let u2 = rng.unit();
            let rad = (-2.0 * u1.ln()).sqrt() * 0.12;
            let ang = std::f32::consts::TAU * u2;
            let x = cx + (rad * ang.cos() * r.nx as f32) as i32;
            let y = cy + (rad * ang.sin() * r.ny as f32) as i32;
            (
                (x - half).clamp(0, r.nx as i32 - r.support as i32),
                (y - half).clamp(0, r.ny as i32 - r.support as i32),
            )
        };
        samples.push(ProbeSample {
            origin: [ox, oy],
            fine: [
                (rng.next_u64() % r.oversampling as u64) as u16,
                (rng.next_u64() % r.oversampling as u64) as u16,
            ],
            _pad0: 0,
            value: [rng.signed() * 2.0, rng.signed() * 2.0],
            spectral: rng.signed() * 0.25,
            _pad1: 0,
        });
    }
    let sample_buf = make_buffer(device, &samples);
    let tap_buf = if r.dense {
        let n = (r.oversampling * r.oversampling * r.support * r.support) as usize;
        let data: Vec<[f32; 2]> = (0..n)
            .map(|_| [rng.signed() * 0.05, rng.signed() * 0.05])
            .collect();
        make_buffer(device, &data)
    } else {
        let n = (r.oversampling * r.support) as usize;
        let data: Vec<f32> = (0..n)
            .map(|i| 0.05 + 0.2 * ((i % r.support as usize) as f32 / r.support as f32))
            .collect();
        make_buffer(device, &data)
    };
    (sample_buf, tap_buf)
}

fn run_regime(
    device: &ProtocolObject<dyn MTLDevice>,
    queue: &ProtocolObject<dyn MTLCommandQueue>,
    lib: &ProtocolObject<dyn MTLLibrary>,
    sink_buf: &ProtocolObject<dyn MTLBuffer>,
    fold_pso: &ProbePso,
    pub_pso: &ProbePso,
    r: &Regime,
) {
    let runs = 5usize;
    eprintln!("\n--- {} ---", r.name);
    let (sample_buf, tap_buf) = build_regime_inputs(device, r);
    let cells = u64::from(r.nx) * u64::from(r.ny) * u64::from(r.gpols) * u64::from(r.nterms);
    let floats = (cells as usize) * 2;
    let base = ProbeParams {
        samples: r.samples as u32,
        nx: r.nx,
        ny: r.ny,
        support: r.support,
        gpols: r.gpols,
        nterms: r.nterms,
        stride: permutation_stride(r.samples),
        replicas: 1,
        oversampling: r.oversampling,
        dense: u32::from(r.dense),
        cells,
        scale: 1.0,
        _pad: 0,
    };
    let ts_grid = make_zero_buffer(device, floats * 12);
    let pso_ts_nr = build_pso(
        device,
        lib,
        if r.dense { "d_ts_noret" } else { "k_ts_noret" },
    );
    let pso_ts_r = build_pso(device, lib, if r.dense { "d_ts_ret" } else { "k_ts_ret" });
    let pso_f1_r = build_pso(
        device,
        lib,
        if r.dense {
            "d_1x_f32_ret"
        } else {
            "k_1x_f32_ret"
        },
    );
    let pso_u1_r = build_pso(
        device,
        lib,
        if r.dense {
            "d_1x_u32_ret"
        } else {
            "k_1x_u32_ret"
        },
    );
    let pso_fpc_r = build_pso(
        device,
        lib,
        if r.dense {
            "d_fp_carry_ret"
        } else {
            "k_fp_carry_ret"
        },
    );
    let pso_fp24_r = build_pso(
        device,
        lib,
        if r.dense {
            "d_fp_24hd_ret"
        } else {
            "k_fp_24hd_ret"
        },
    );

    let bench_buf = |pso: &ProbePso, buf: &ProtocolObject<dyn MTLBuffer>, p: &ProbeParams| {
        let _ = run_kernel(
            queue,
            pso,
            r.dense,
            &[&sample_buf, &tap_buf, buf, sink_buf],
            p,
            4,
        );
        let mut ms = Vec::with_capacity(runs);
        for _ in 0..runs {
            unsafe {
                buf.contents()
                    .cast::<u8>()
                    .as_ptr()
                    .write_bytes(0, buf.length())
            };
            ms.push(run_kernel(
                queue,
                pso,
                r.dense,
                &[&sample_buf, &tap_buf, buf, sink_buf],
                p,
                4,
            ));
        }
        (median(&mut ms), sum_abs_f32(buf, floats))
    };

    let (ts_nr_ms, ts_sum) = bench_buf(&pso_ts_nr, &ts_grid, &base);
    let fold_ms = run_post(queue, &fold_pso.0, fold_pso.1, &[&ts_grid], &base, 1);
    let (ts_r_ms, _) = bench_buf(&pso_ts_r, &ts_grid, &base);
    eprintln!(
        "  TwoSum-3grid (noret tail): acc={ts_nr_ms:6.2} ms  fold={fold_ms:4.2} ms  (1.00x)  sum|grid|={ts_sum:.3e}"
    );
    eprintln!(
        "  TwoSum-3grid (ret tail):   acc={ts_r_ms:6.2} ms  ({:.2}x vs cur)",
        ts_nr_ms / ts_r_ms
    );

    let b1 = make_zero_buffer(device, floats * 4);
    let (f1_ms, f1_sum) = bench_buf(&pso_f1_r, &b1, &base);
    let (u1_ms, _) = bench_buf(
        &pso_u1_r,
        &b1,
        &ProbeParams {
            scale: (1u64 << 25) as f32,
            ..base
        },
    );
    eprintln!(
        "  [floor] 1x f32 (ret):      acc={f1_ms:6.2} ms  ({:.2}x vs cur)  sum|grid|={f1_sum:.3e}",
        ts_nr_ms / f1_ms
    );
    eprintln!(
        "  [floor] 1x u32 (ret):      acc={u1_ms:6.2} ms  ({:.2}x vs cur)",
        ts_nr_ms / u1_ms
    );

    if !r.dense {
        let pso_nr = build_pso(device, lib, "k_1x_f32_noret");
        unsafe {
            b1.contents()
                .cast::<u8>()
                .as_ptr()
                .write_bytes(0, b1.length())
        };
        let nr_ms = run_kernel(
            queue,
            &pso_nr,
            false,
            &[&sample_buf, &tap_buf, &b1, sink_buf],
            &base,
            4,
        );
        eprintln!(
            "  [check] 1x f32 (noret 1x): acc={nr_ms:6.2} ms  ({:.2}x vs cur)  sum|grid|={:.3e}",
            ts_nr_ms / nr_ms,
            sum_abs_f32(&b1, floats)
        );
    }

    let out_b = make_zero_buffer(device, floats * 4);
    for (lbl, pso, scale) in [
        ("FP-24hd(ret)", &pso_fp24_r, (1u64 << 38) as f32),
        ("FP-32hd(ret)", &pso_fpc_r, (1u64 << 25) as f32),
    ] {
        for &rep in &[1u32, 4, 8] {
            let bytes = (rep as usize) * floats * 4;
            if bytes * 2 > 512 * 1024 * 1024 {
                continue;
            }
            let lo_b = make_zero_buffer(device, bytes);
            let hi_b = make_zero_buffer(device, bytes);
            let p = ProbeParams {
                replicas: rep,
                scale,
                ..base
            };
            let _ = run_kernel(
                queue,
                pso,
                r.dense,
                &[&sample_buf, &tap_buf, &lo_b, &hi_b, sink_buf],
                &p,
                5,
            );
            let mut ms = Vec::with_capacity(runs);
            for _ in 0..runs {
                unsafe {
                    lo_b.contents()
                        .cast::<u8>()
                        .as_ptr()
                        .write_bytes(0, lo_b.length());
                    hi_b.contents()
                        .cast::<u8>()
                        .as_ptr()
                        .write_bytes(0, hi_b.length());
                }
                ms.push(run_kernel(
                    queue,
                    pso,
                    r.dense,
                    &[&sample_buf, &tap_buf, &lo_b, &hi_b, sink_buf],
                    &p,
                    5,
                ));
            }
            let pub_ms = run_post(queue, &pub_pso.0, pub_pso.1, &[&lo_b, &hi_b, &out_b], &p, 3);
            let am = median(&mut ms);
            let fp_sum = sum_abs_f32(&out_b, floats);
            eprintln!(
                "  {lbl:<14} R={rep}: acc={am:6.2} ms  pub={pub_ms:4.2} ms  tot={:6.2} ms  (acc {:.2}x, tot {:.2}x)  sum|grid|={fp_sum:.3e}",
                am + pub_ms,
                ts_nr_ms / am,
                (ts_nr_ms + fold_ms) / (am + pub_ms)
            );
        }
    }
}
