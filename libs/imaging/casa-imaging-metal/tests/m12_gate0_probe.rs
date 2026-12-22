// SPDX-License-Identifier: LGPL-3.0-or-later
//! Gate 0 v3 Apple M4 GPU micro-probe for low-TG-footprint (`2–16 KiB`)
//! central-tile accumulation on Sunspot (`7x7` single-lane and `15x15` SIMD
//! with parallel `sincos`), preserving high threadgroup occupancy.
//!
//! Run with:
//! `CARGO_INCREMENTAL=0 cargo test -p casa-imaging-metal --release --test api -- m12_gate0_probe --ignored --nocapture`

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
    uint table;
    float2 value;
    float2 gradient;
    float weight;
    float spectral;
};

struct ProbeTable {
    uint offset;
    ushort2 support;
    ushort oversampling;
    uint _pad;
};

struct ProbeParams {
    uint samples;
    uint nx;
    uint ny;
    uint stride;
    uint tile_x0;
    uint tile_y0;
    uint chunk_iters;
    uint ramp_stride;
    float scale;
    uint _pad;
};

static inline float2 cmul(float2 a, float2 b) {
    return float2(a.x * b.x - a.y * b.y, a.x * b.y + a.y * b.x);
}

static inline float2 cis(float phase) {
    float c;
    float s = precise::sincos(phase, c);
    return float2(c, s);
}

static inline uint sample_index(constant ProbeParams &p, uint slot) {
    return (p.stride != 0u && slot < p.samples)
               ? uint((ulong(slot) * ulong(p.stride)) % ulong(p.samples))
               : slot;
}

static inline void acc_global(device atomic_uint *lo, device atomic_int *hi,
                              device atomic_uint *ovf, ulong at, float value, float scale) {
    if (value == 0.0f) return;
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(ovf, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) return;
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
    } else {
        long q = long(rint(scaled));
        ulong q_bits = ulong(q);
        uint q_lo = uint(q_bits);
        int q_hi = int(q_bits >> 32);
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
    }
}

static inline void acc_tg_lo_only(threadgroup atomic_uint *tg_lo,
                                  device atomic_uint *g_lo, device atomic_int *g_hi,
                                  device atomic_uint *ovf, uint tat, ulong gat,
                                  float value, float scale) {
    if (value == 0.0f) return;
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(ovf, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) return;
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&tg_lo[tat], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) atomic_fetch_add_explicit(&g_hi[gat], dhi, memory_order_relaxed);
    } else {
        acc_global(g_lo, g_hi, ovf, gat, value, scale);
    }
}

static inline void acc_tg_lohi(threadgroup atomic_uint *tg_lo, threadgroup atomic_int *tg_hi,
                               device atomic_uint *g_lo, device atomic_int *g_hi,
                               device atomic_uint *ovf, uint tat, ulong gat,
                               float value, float scale) {
    if (value == 0.0f) return;
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(ovf, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) return;
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&tg_lo[tat], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) atomic_fetch_add_explicit(&tg_hi[tat], dhi, memory_order_relaxed);
    } else {
        acc_global(g_lo, g_hi, ovf, gat, value, scale);
    }
}

static inline void fill_ramp_sincos(ProbeSample s, ProbeTable t, uint lane, uint width,
                                    threadgroup float2 *tg_rx) {
    uint sx = t.support.x, sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float off_x = (float(s.fine.x) - mid) / float(t.oversampling);
    float off_y = (float(s.fine.y) - mid) / float(t.oversampling);
    uint total = sx + sy;
    for (uint i = lane; i < total; i += width) {
        bool is_y = i >= sx;
        float k = is_y ? (float(int(i - sx) - int(sy / 2u)) + off_y)
                       : (float(int(i) - int(sx / 2u)) + off_x);
        tg_rx[i] = cis(k * (is_y ? s.gradient.y : s.gradient.x));
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
}

kernel void k_single_global(device const ProbeSample *samples [[buffer(0)]],
                            device const ProbeTable *tables [[buffer(1)]],
                            device const float2 *dense [[buffer(2)]],
                            device atomic_uint *lo [[buffer(3)]],
                            device atomic_int *hi [[buffer(4)]],
                            device atomic_uint *ovf [[buffer(5)]],
                            constant ProbeParams &p [[buffer(6)]],
                            uint pos [[thread_position_in_grid]]) {
    if (pos >= p.samples) return;
    ProbeSample s = samples[sample_index(p, pos)];
    ProbeTable t = tables[s.table];
    uint sx = t.support.x, sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float off_x = (float(s.fine.x) - mid) / float(t.oversampling);
    float off_y = (float(s.fine.y) - mid) / float(t.oversampling);
    float2 row = cis((-float(int(sx / 2u)) + off_x) * s.gradient.x
                   + (-float(int(sy / 2u)) + off_y) * s.gradient.y);
    float2 step_x = cis(s.gradient.x), step_y = cis(s.gradient.y);
    uint fine_rows = 2u * ((uint(t.oversampling) + 1u) / 2u) + 1u;
    ulong tile_off = ulong(t.offset) + ulong(uint(s.fine.y) * fine_rows + uint(s.fine.x)) * ulong(sx * sy);
    for (uint iy = 0u; iy < sy; ++iy) {
        float2 cur = row;
        ulong row_cell = ulong(s.origin.y + int(iy)) * ulong(p.nx) + ulong(s.origin.x);
        for (uint ix = 0u; ix < sx; ++ix) {
            float2 v = cmul(s.value, cmul(dense[tile_off + ulong(iy * sx + ix)], cur));
            ulong at = 2UL * (row_cell + ulong(ix));
            acc_global(lo, hi, ovf, at, v.x, p.scale);
            acc_global(lo, hi, ovf, at + 1UL, v.y, p.scale);
            cur = cmul(cur, step_x);
        }
        row = cmul(row, step_y);
    }
}

#define DEF_SINGLE_TG_LO(NAME, SIDE, SHIFT) \
kernel void NAME(device const ProbeSample *samples [[buffer(0)]], \
                 device const ProbeTable *tables [[buffer(1)]], \
                 device const float2 *dense [[buffer(2)]], \
                 device atomic_uint *lo [[buffer(3)]], \
                 device atomic_int *hi [[buffer(4)]], \
                 device atomic_uint *ovf [[buffer(5)]], \
                 constant ProbeParams &p [[buffer(6)]], \
                 threadgroup atomic_uint *tg_lo [[threadgroup(0)]], \
                 uint group [[threadgroup_position_in_grid]], \
                 uint tid [[thread_index_in_threadgroup]], \
                 uint tcount [[threads_per_threadgroup]]) { \
    const uint FLOATS = (SIDE) * (SIDE) * 2u; \
    for (uint i = tid; i < FLOATS; i += tcount) atomic_store_explicit(&tg_lo[i], 0u, memory_order_relaxed); \
    threadgroup_barrier(mem_flags::mem_threadgroup); \
    uint base_slot = group * (tcount * p.chunk_iters) + tid; \
    int tx0 = int(p.tile_x0), ty0 = int(p.tile_y0); \
    for (uint it = 0u; it < p.chunk_iters; ++it) { \
        uint slot = base_slot + it * tcount; \
        if (slot >= p.samples) break; \
        ProbeSample s = samples[sample_index(p, slot)]; \
        ProbeTable t = tables[s.table]; \
        uint sx = t.support.x, sy = t.support.y; \
        float mid = float((uint(t.oversampling) + 1u) / 2u); \
        float off_x = (float(s.fine.x) - mid) / float(t.oversampling); \
        float off_y = (float(s.fine.y) - mid) / float(t.oversampling); \
        float2 row = cis((-float(int(sx / 2u)) + off_x) * s.gradient.x \
                       + (-float(int(sy / 2u)) + off_y) * s.gradient.y); \
        float2 step_x = cis(s.gradient.x), step_y = cis(s.gradient.y); \
        uint fine_rows = 2u * ((uint(t.oversampling) + 1u) / 2u) + 1u; \
        ulong tile_off = ulong(t.offset) + ulong(uint(s.fine.y) * fine_rows + uint(s.fine.x)) * ulong(sx * sy); \
        for (uint iy = 0u; iy < sy; ++iy) { \
            float2 cur = row; \
            int gy = s.origin.y + int(iy); \
            int ly = gy - ty0; \
            bool y_in = uint(ly) < (SIDE); \
            ulong row_cell = ulong(gy) * ulong(p.nx); \
            for (uint ix = 0u; ix < sx; ++ix) { \
                float2 v = cmul(s.value, cmul(dense[tile_off + ulong(iy * sx + ix)], cur)); \
                int gx = s.origin.x + int(ix); \
                int lx = gx - tx0; \
                ulong gat = 2UL * (row_cell + ulong(gx)); \
                if (y_in && uint(lx) < (SIDE)) { \
                    uint tat = 2u * ((SHIFT ? (uint(ly) << SHIFT) : (uint(ly) * (SIDE))) + uint(lx)); \
                    acc_tg_lo_only(tg_lo, lo, hi, ovf, tat, gat, v.x, p.scale); \
                    acc_tg_lo_only(tg_lo, lo, hi, ovf, tat + 1u, gat + 1UL, v.y, p.scale); \
                } else { \
                    acc_global(lo, hi, ovf, gat, v.x, p.scale); \
                    acc_global(lo, hi, ovf, gat + 1UL, v.y, p.scale); \
                } \
                cur = cmul(cur, step_x); \
            } \
            row = cmul(row, step_y); \
        } \
    } \
    threadgroup_barrier(mem_flags::mem_threadgroup); \
    for (uint i = tid; i < FLOATS; i += tcount) { \
        uint t_lo = atomic_load_explicit(&tg_lo[i], memory_order_relaxed); \
        if (t_lo != 0u) { \
            uint comp = i & 1u, cell = i >> 1u; \
            uint lx = SHIFT ? (cell & ((SIDE) - 1u)) : (cell % (SIDE)); \
            uint ly = SHIFT ? (cell >> SHIFT) : (cell / (SIDE)); \
            ulong at = 2UL * (ulong(ty0 + int(ly)) * ulong(p.nx) + ulong(tx0 + int(lx))) + ulong(comp); \
            uint prev_lo = atomic_fetch_add_explicit(&lo[at], t_lo, memory_order_relaxed); \
            if (uint(prev_lo + t_lo) < prev_lo) atomic_fetch_add_explicit(&hi[at], 1, memory_order_relaxed); \
        } \
    } \
}

DEF_SINGLE_TG_LO(k_tg16_lo_single, 16u, 4u)
DEF_SINGLE_TG_LO(k_tg24_lo_single, 24u, 0u)
DEF_SINGLE_TG_LO(k_tg32_lo_single, 32u, 5u)
DEF_SINGLE_TG_LO(k_tg40_lo_single, 40u, 0u)

kernel void k_tg32_lohi_single(device const ProbeSample *samples [[buffer(0)]],
                               device const ProbeTable *tables [[buffer(1)]],
                               device const float2 *dense [[buffer(2)]],
                               device atomic_uint *lo [[buffer(3)]],
                               device atomic_int *hi [[buffer(4)]],
                               device atomic_uint *ovf [[buffer(5)]],
                               constant ProbeParams &p [[buffer(6)]],
                               threadgroup atomic_uint *tg_lo [[threadgroup(0)]],
                               threadgroup atomic_int *tg_hi [[threadgroup(1)]],
                               uint group [[threadgroup_position_in_grid]],
                               uint tid [[thread_index_in_threadgroup]],
                               uint tcount [[threads_per_threadgroup]]) {
    const uint FLOATS = 32u * 32u * 2u;
    for (uint i = tid; i < FLOATS; i += tcount) {
        atomic_store_explicit(&tg_lo[i], 0u, memory_order_relaxed);
        atomic_store_explicit(&tg_hi[i], 0, memory_order_relaxed);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    uint base_slot = group * (tcount * p.chunk_iters) + tid;
    int tx0 = int(p.tile_x0), ty0 = int(p.tile_y0);
    for (uint it = 0u; it < p.chunk_iters; ++it) {
        uint slot = base_slot + it * tcount;
        if (slot >= p.samples) break;
        ProbeSample s = samples[sample_index(p, slot)];
        ProbeTable t = tables[s.table];
        uint sx = t.support.x, sy = t.support.y;
        float mid = float((uint(t.oversampling) + 1u) / 2u);
        float off_x = (float(s.fine.x) - mid) / float(t.oversampling);
        float off_y = (float(s.fine.y) - mid) / float(t.oversampling);
        float2 row = cis((-float(int(sx / 2u)) + off_x) * s.gradient.x
                       + (-float(int(sy / 2u)) + off_y) * s.gradient.y);
        float2 step_x = cis(s.gradient.x), step_y = cis(s.gradient.y);
        uint fine_rows = 2u * ((uint(t.oversampling) + 1u) / 2u) + 1u;
        ulong tile_off = ulong(t.offset) + ulong(uint(s.fine.y) * fine_rows + uint(s.fine.x)) * ulong(sx * sy);
        for (uint iy = 0u; iy < sy; ++iy) {
            float2 cur = row;
            int gy = s.origin.y + int(iy);
            int ly = gy - ty0;
            bool y_in = uint(ly) < 32u;
            ulong row_cell = ulong(gy) * ulong(p.nx);
            for (uint ix = 0u; ix < sx; ++ix) {
                float2 v = cmul(s.value, cmul(dense[tile_off + ulong(iy * sx + ix)], cur));
                int gx = s.origin.x + int(ix);
                int lx = gx - tx0;
                ulong gat = 2UL * (row_cell + ulong(gx));
                if (y_in && uint(lx) < 32u) {
                    uint tat = 2u * ((uint(ly) << 5u) + uint(lx));
                    acc_tg_lohi(tg_lo, tg_hi, lo, hi, ovf, tat, gat, v.x, p.scale);
                    acc_tg_lohi(tg_lo, tg_hi, lo, hi, ovf, tat + 1u, gat + 1UL, v.y, p.scale);
                } else {
                    acc_global(lo, hi, ovf, gat, v.x, p.scale);
                    acc_global(lo, hi, ovf, gat + 1UL, v.y, p.scale);
                }
                cur = cmul(cur, step_x);
            }
            row = cmul(row, step_y);
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint i = tid; i < FLOATS; i += tcount) {
        uint t_lo = atomic_load_explicit(&tg_lo[i], memory_order_relaxed);
        int t_hi = atomic_load_explicit(&tg_hi[i], memory_order_relaxed);
        if (t_lo != 0u || t_hi != 0) {
            uint comp = i & 1u, cell = i >> 1u;
            uint lx = cell & 31u, ly = cell >> 5u;
            ulong at = 2UL * (ulong(ty0 + int(ly)) * ulong(p.nx) + ulong(tx0 + int(lx))) + ulong(comp);
            uint prev_lo = atomic_fetch_add_explicit(&lo[at], t_lo, memory_order_relaxed);
            int dhi = t_hi + int(uint(prev_lo + t_lo) < prev_lo);
            if (dhi != 0) atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        }
    }
}

kernel void k_simd_walk_sincos(device const ProbeSample *samples [[buffer(0)]],
                               device const ProbeTable *tables [[buffer(1)]],
                               device const float2 *dense [[buffer(2)]],
                               device atomic_uint *lo [[buffer(3)]],
                               device atomic_int *hi [[buffer(4)]],
                               device atomic_uint *ovf [[buffer(5)]],
                               constant ProbeParams &p [[buffer(6)]],
                               threadgroup float2 *tg_ramp [[threadgroup(0)]],
                               uint group [[threadgroup_position_in_grid]],
                               uint simdgroup [[simdgroup_index_in_threadgroup]],
                               uint simdgroups [[simdgroups_per_threadgroup]],
                               uint lane [[thread_index_in_simdgroup]],
                               uint width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) return;
    ProbeSample s = samples[sample_index(p, slot)];
    ProbeTable t = tables[s.table];
    uint sx = t.support.x, sy = t.support.y;
    threadgroup float2 *tg_rx = tg_ramp + simdgroup * p.ramp_stride;
    fill_ramp_sincos(s, t, lane, width, tg_rx);
    uint taps = sx * sy;
    uint fine_rows = 2u * ((uint(t.oversampling) + 1u) / 2u) + 1u;
    ulong tile_off = ulong(t.offset) + ulong(uint(s.fine.y) * fine_rows + uint(s.fine.x)) * ulong(taps);
    uint ix = lane % sx, iy = lane / sx;
    uint step_y = width / sx, step_x = width - step_y * sx;
    for (uint k = lane; k < taps; k += width) {
        float2 tap = cmul(dense[tile_off + ulong(k)], cmul(tg_rx[ix], tg_rx[sx + iy]));
        float2 v = cmul(s.value, tap);
        ulong at = 2UL * (ulong(s.origin.y + int(iy)) * ulong(p.nx) + ulong(s.origin.x + int(ix)));
        acc_global(lo, hi, ovf, at, v.x, p.scale);
        acc_global(lo, hi, ovf, at + 1UL, v.y, p.scale);
        ix += step_x; iy += step_y;
        if (ix >= sx) { ix -= sx; iy += 1u; }
    }
}

kernel void k_tg32_lo_simd_sincos(device const ProbeSample *samples [[buffer(0)]],
                                  device const ProbeTable *tables [[buffer(1)]],
                                  device const float2 *dense [[buffer(2)]],
                                  device atomic_uint *lo [[buffer(3)]],
                                  device atomic_int *hi [[buffer(4)]],
                                  device atomic_uint *ovf [[buffer(5)]],
                                  constant ProbeParams &p [[buffer(6)]],
                                  threadgroup float2 *tg_ramp [[threadgroup(0)]],
                                  threadgroup atomic_uint *tg_lo [[threadgroup(1)]],
                                  uint group [[threadgroup_position_in_grid]],
                                  uint tid [[thread_index_in_threadgroup]],
                                  uint tcount [[threads_per_threadgroup]],
                                  uint simdgroup [[simdgroup_index_in_threadgroup]],
                                  uint simdgroups [[simdgroups_per_threadgroup]],
                                  uint lane [[thread_index_in_simdgroup]],
                                  uint width [[threads_per_simdgroup]]) {
    const uint FLOATS = 32u * 32u * 2u;
    for (uint i = tid; i < FLOATS; i += tcount) atomic_store_explicit(&tg_lo[i], 0u, memory_order_relaxed);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    threadgroup float2 *tg_rx = tg_ramp + simdgroup * p.ramp_stride;
    uint base_slot = group * (simdgroups * p.chunk_iters) + simdgroup;
    int tx0 = int(p.tile_x0), ty0 = int(p.tile_y0);
    for (uint it = 0u; it < p.chunk_iters; ++it) {
        uint slot = base_slot + it * simdgroups;
        if (slot >= p.samples) break;
        ProbeSample s = samples[sample_index(p, slot)];
        ProbeTable t = tables[s.table];
        uint sx = t.support.x, sy = t.support.y;
        fill_ramp_sincos(s, t, lane, width, tg_rx);
        uint taps = sx * sy;
        uint fine_rows = 2u * ((uint(t.oversampling) + 1u) / 2u) + 1u;
        ulong tile_off = ulong(t.offset) + ulong(uint(s.fine.y) * fine_rows + uint(s.fine.x)) * ulong(taps);
        uint ix = lane % sx, iy = lane / sx;
        uint step_y = width / sx, step_x = width - step_y * sx;
        for (uint k = lane; k < taps; k += width) {
            float2 tap = cmul(dense[tile_off + ulong(k)], cmul(tg_rx[ix], tg_rx[sx + iy]));
            float2 v = cmul(s.value, tap);
            int gx = s.origin.x + int(ix), gy = s.origin.y + int(iy);
            int lx = gx - tx0, ly = gy - ty0;
            ulong gat = 2UL * (ulong(gy) * ulong(p.nx) + ulong(gx));
            if (uint(lx) < 32u && uint(ly) < 32u) {
                uint tat = 2u * ((uint(ly) << 5u) + uint(lx));
                acc_tg_lo_only(tg_lo, lo, hi, ovf, tat, gat, v.x, p.scale);
                acc_tg_lo_only(tg_lo, lo, hi, ovf, tat + 1u, gat + 1UL, v.y, p.scale);
            } else {
                acc_global(lo, hi, ovf, gat, v.x, p.scale);
                acc_global(lo, hi, ovf, gat + 1UL, v.y, p.scale);
            }
            ix += step_x; iy += step_y;
            if (ix >= sx) { ix -= sx; iy += 1u; }
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint i = tid; i < FLOATS; i += tcount) {
        uint t_lo = atomic_load_explicit(&tg_lo[i], memory_order_relaxed);
        if (t_lo != 0u) {
            uint comp = i & 1u, cell = i >> 1u;
            uint lx = cell & 31u, ly = cell >> 5u;
            ulong at = 2UL * (ulong(ty0 + int(ly)) * ulong(p.nx) + ulong(tx0 + int(lx))) + ulong(comp);
            uint prev_lo = atomic_fetch_add_explicit(&lo[at], t_lo, memory_order_relaxed);
            if (uint(prev_lo + t_lo) < prev_lo) atomic_fetch_add_explicit(&hi[at], 1, memory_order_relaxed);
        }
    }
}
"#;

#[repr(C)]
#[derive(Clone, Copy)]
struct ProbeSample {
    origin: [i32; 2],
    fine: [u16; 2],
    table: u32,
    value: [f32; 2],
    gradient: [f32; 2],
    weight: f32,
    spectral: f32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct ProbeTable {
    offset: u32,
    support: [u16; 2],
    oversampling: u16,
    _pad: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct ProbeParams {
    samples: u32,
    nx: u32,
    ny: u32,
    stride: u32,
    tile_x0: u32,
    tile_y0: u32,
    chunk_iters: u32,
    ramp_stride: u32,
    scale: f32,
    _pad: u32,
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

fn permutation_stride(len: usize) -> u32 {
    if len <= 2 {
        return 0;
    }
    let gcd = |mut a: usize, mut b: usize| {
        while b != 0 {
            (a, b) = (b, a % b);
        }
        a
    };
    let target = ((len as f64) * 0.618_033_988_749_894_9).round() as usize;
    (0..len)
        .flat_map(|d| [target + d, target.wrapping_sub(d)])
        .find(|&s| (1..len).contains(&s) && gcd(s, len) == 1)
        .unwrap() as u32
}

type ProbeBuf = Retained<ProtocolObject<dyn MTLBuffer>>;
type ProbePso = (
    Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    usize,
    usize,
);

fn make_buffer<T: Copy>(device: &ProtocolObject<dyn MTLDevice>, data: &[T]) -> ProbeBuf {
    let buf = device
        .newBufferWithLength_options(
            size_of_val(data).max(16),
            MTLResourceOptions::StorageModeShared,
        )
        .unwrap();
    unsafe {
        std::ptr::copy_nonoverlapping(
            data.as_ptr().cast::<u8>(),
            buf.contents().cast::<u8>().as_ptr(),
            size_of_val(data),
        );
    }
    buf
}
fn make_zero_buffer(device: &ProtocolObject<dyn MTLDevice>, bytes: usize) -> ProbeBuf {
    let len = bytes.max(16);
    let buf = device
        .newBufferWithLength_options(len, MTLResourceOptions::StorageModeShared)
        .unwrap();
    unsafe {
        buf.contents().cast::<u8>().as_ptr().write_bytes(0, len);
    }
    buf
}
fn zero_buf(buf: &ProtocolObject<dyn MTLBuffer>) {
    unsafe {
        buf.contents()
            .cast::<u8>()
            .as_ptr()
            .write_bytes(0, buf.length());
    }
}
fn build_pso(
    device: &ProtocolObject<dyn MTLDevice>,
    lib: &ProtocolObject<dyn MTLLibrary>,
    name: &str,
) -> ProbePso {
    let func = lib.newFunctionWithName(&NSString::from_str(name)).unwrap();
    let pso = device
        .newComputePipelineStateWithFunction_error(&func)
        .unwrap();
    let width = pso.threadExecutionWidth();
    let threads = 128usize.min(pso.maxTotalThreadsPerThreadgroup()) / width * width;
    (pso, threads, width)
}
fn publish(lo: &ProbeBuf, hi: &ProbeBuf, floats: usize, scale: f32) -> Vec<f32> {
    let lo_s = unsafe { std::slice::from_raw_parts(lo.contents().cast::<u32>().as_ptr(), floats) };
    let hi_s = unsafe { std::slice::from_raw_parts(hi.contents().cast::<i32>().as_ptr(), floats) };
    let inv = 1.0_f64 / f64::from(scale);
    (0..floats)
        .map(|i| {
            (((u64::from(hi_s[i] as u32) << 32) | u64::from(lo_s[i])) as i64 as f64 * inv) as f32
        })
        .collect()
}
fn nrms(a: &[f32], b: &[f32]) -> f64 {
    let (mut e, mut r) = (0.0_f64, 0.0_f64);
    for (&x, &y) in a.iter().zip(b) {
        let d = f64::from(x) - f64::from(y);
        e += d * d;
        r += f64::from(y) * f64::from(y);
    }
    if r > 0.0 { (e / r).sqrt() } else { e.sqrt() }
}
#[allow(clippy::too_many_arguments)]
fn bench(
    queue: &ProtocolObject<dyn MTLCommandQueue>,
    pso: &ProbePso,
    bufs: &[&ProtocolObject<dyn MTLBuffer>],
    lo: &ProbeBuf,
    hi: &ProbeBuf,
    ovf: &ProbeBuf,
    p: &ProbeParams,
    tg_lens: &[(usize, usize)],
    single: bool,
) -> (f64, u32) {
    let (state, threads, width) = (&pso.0, pso.1, pso.2);
    let per_tg = if single {
        threads * p.chunk_iters as usize
    } else {
        (threads / width) * p.chunk_iters as usize
    };
    let run_once = || {
        zero_buf(lo);
        zero_buf(hi);
        zero_buf(ovf);
        objc2::rc::autoreleasepool(|_| {
            let cmd = queue.commandBuffer().unwrap();
            let enc = cmd.computeCommandEncoder().unwrap();
            enc.setComputePipelineState(state);
            for (i, b) in bufs.iter().enumerate() {
                unsafe { enc.setBuffer_offset_atIndex(Some(*b), 0, i) };
            }
            unsafe {
                enc.setBytes_length_atIndex(NonNull::from(p).cast(), size_of::<ProbeParams>(), 6)
            };
            for &(idx, bytes) in tg_lens {
                unsafe { enc.setThreadgroupMemoryLength_atIndex(bytes, idx) };
            }
            enc.dispatchThreadgroups_threadsPerThreadgroup(
                MTLSize {
                    width: (p.samples as usize).div_ceil(per_tg),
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
    };
    let _ = run_once();
    let mut ms = [0.0; 5];
    for slot in &mut ms {
        *slot = run_once();
    }
    ms.sort_by(f64::total_cmp);
    (ms[2], unsafe {
        ovf.contents().cast::<u32>().as_ptr().read()
    })
}

#[test]
#[ignore = "Gate 0 v3 low-TG-byte Sunspot probe"]
fn m12_gate0_probe() {
    let Some(device) = MTLCreateSystemDefaultDevice() else {
        return;
    };
    if !device.supportsFamily(MTLGPUFamily::Metal3) || !device.hasUnifiedMemory() {
        return;
    }
    eprintln!("=== M12 Gate 0 v3 on: {} ===", device.name());
    let queue = device.newCommandQueue().unwrap();
    let opts = MTLCompileOptions::new();
    if opts.languageVersion() < MTLLanguageVersion::Version3_0 {
        opts.setLanguageVersion(MTLLanguageVersion::Version3_0);
    }
    #[allow(deprecated)]
    opts.setFastMathEnabled(false);
    let lib = device
        .newLibraryWithSource_options_error(&NSString::from_str(PROBE_MSL), Some(&opts))
        .expect("compile");

    let (nx, ny, nsamples, os) = (2048u32, 2048u32, 2_000_000usize, 8u16);
    let floats = (nx as usize) * (ny as usize) * 2;
    let scale = (1u64 << 22) as f32;
    let (lo, hi, ovf) = (
        make_zero_buffer(&device, floats * 4),
        make_zero_buffer(&device, floats * 4),
        make_zero_buffer(&device, 16),
    );
    let (cx, cy) = ((nx / 2) as i32, (ny / 2) as i32);
    let fine_rows = 2 * usize::from(os).div_ceil(2) + 1;
    let ctx = ProbeCtx {
        device: &device,
        queue: &queue,
        lib: &lib,
        nx,
        ny,
        nsamples,
        os,
        fine_rows,
        floats,
        scale,
        cx,
        cy,
        lo: &lo,
        hi: &hi,
        ovf: &ovf,
    };
    run_single_7x7(&ctx);
    run_simd_15x15(&ctx);
}

struct ProbeCtx<'a> {
    device: &'a ProtocolObject<dyn MTLDevice>,
    queue: &'a ProtocolObject<dyn MTLCommandQueue>,
    lib: &'a ProtocolObject<dyn MTLLibrary>,
    nx: u32,
    ny: u32,
    nsamples: usize,
    os: u16,
    fine_rows: usize,
    floats: usize,
    scale: f32,
    cx: i32,
    cy: i32,
    lo: &'a ProbeBuf,
    hi: &'a ProbeBuf,
    ovf: &'a ProbeBuf,
}

fn run_single_7x7(c: &ProbeCtx<'_>) {
    let (device, queue, lib) = (c.device, c.queue, c.lib);
    let (nx, ny, nsamples, os, fine_rows) = (c.nx, c.ny, c.nsamples, c.os, c.fine_rows);
    let (floats, scale, cx, cy) = (c.floats, c.scale, c.cx, c.cy);
    let (lo, hi, ovf) = (c.lo, c.hi, c.ovf);
    let sup = 7u16;
    let half = i32::from(sup / 2);
    let mut rng = Rng(0x2026_0007_0001);
    let dense: Vec<[f32; 2]> = (0..fine_rows * fine_rows * usize::from(sup) * usize::from(sup))
        .map(|_| [rng.signed() * 0.05, rng.signed() * 0.05])
        .collect();
    let tables = [ProbeTable {
        offset: 0,
        support: [sup, sup],
        oversampling: os,
        _pad: 0,
    }];
    let samples: Vec<ProbeSample> = (0..nsamples)
        .map(|_| {
            let x = cx + (rng.next_u64() % 64) as i32 - 32;
            let y = cy + (rng.next_u64() % 64) as i32 - 32;
            ProbeSample {
                origin: [
                    (x - half).clamp(0, nx as i32 - i32::from(sup)),
                    (y - half).clamp(0, ny as i32 - i32::from(sup)),
                ],
                fine: [
                    (rng.next_u64() % fine_rows as u64) as u16,
                    (rng.next_u64() % fine_rows as u64) as u16,
                ],
                table: 0,
                value: [rng.signed() * 2.0, rng.signed() * 2.0],
                gradient: [rng.signed() * 0.3, rng.signed() * 0.3],
                weight: 1.0,
                spectral: 0.0,
            }
        })
        .collect();
    let (sb, tb, db) = (
        make_buffer(device, &samples),
        make_buffer(device, &tables),
        make_buffer(device, &dense),
    );
    let bufs: [&ProtocolObject<dyn MTLBuffer>; 6] = [&sb, &tb, &db, lo, hi, ovf];
    let base = ProbeParams {
        samples: nsamples as u32,
        nx,
        ny,
        stride: permutation_stride(nsamples),
        tile_x0: 0,
        tile_y0: 0,
        chunk_iters: 1,
        ramp_stride: 0,
        scale,
        _pad: 0,
    };
    eprintln!("\n=== 7x7 single (2048x2048, 2M in 64x64) ===");
    let (base_ms, o0) = bench(
        queue,
        &build_pso(device, lib, "k_single_global"),
        &bufs,
        lo,
        hi,
        ovf,
        &base,
        &[],
        true,
    );
    let ref_g = publish(lo, hi, floats, scale);
    eprintln!("  single_global (base): {base_ms:6.2} ms (1.00x) ovf={o0}");
    for (lbl, name, side, tg, it) in [
        (
            "tg16_lo (2K)  it=4",
            "k_tg16_lo_single",
            16i32,
            &[(0, 16 * 16 * 8)][..],
            4u32,
        ),
        (
            "tg24_lo (4.5K)it=4",
            "k_tg24_lo_single",
            24,
            &[(0, 24 * 24 * 8)][..],
            4,
        ),
        (
            "tg32_lo (8K)  it=4",
            "k_tg32_lo_single",
            32,
            &[(0, 32 * 32 * 8)][..],
            4,
        ),
        (
            "tg32_lo (8K)  it=16",
            "k_tg32_lo_single",
            32,
            &[(0, 32 * 32 * 8)][..],
            16,
        ),
        (
            "tg32_lohi(16K)it=4",
            "k_tg32_lohi_single",
            32,
            &[(0, 32 * 32 * 8), (1, 32 * 32 * 8)][..],
            4,
        ),
        (
            "tg40_lo(12.8K)it=4",
            "k_tg40_lo_single",
            40,
            &[(0, 40 * 40 * 8)][..],
            4,
        ),
        (
            "tg40_lo(12.8K)it=16",
            "k_tg40_lo_single",
            40,
            &[(0, 40 * 40 * 8)][..],
            16,
        ),
    ] {
        let p = ProbeParams {
            tile_x0: (cx - side / 2) as u32,
            tile_y0: (cy - side / 2) as u32,
            chunk_iters: it,
            ..base
        };
        let (ms, o) = bench(
            queue,
            &build_pso(device, lib, name),
            &bufs,
            lo,
            hi,
            ovf,
            &p,
            tg,
            true,
        );
        eprintln!(
            "  {lbl:<20}: {ms:6.2} ms ({:.2}x) ovf={o} nrms={:.2e}",
            base_ms / ms,
            nrms(&publish(lo, hi, floats, scale), &ref_g)
        );
    }
}

fn run_simd_15x15(c: &ProbeCtx<'_>) {
    let (device, queue, lib) = (c.device, c.queue, c.lib);
    let (nx, ny, nsamples, os, fine_rows) = (c.nx, c.ny, c.nsamples, c.os, c.fine_rows);
    let (floats, scale, cx, cy) = (c.floats, c.scale, c.cx, c.cy);
    let (lo, hi, ovf) = (c.lo, c.hi, c.ovf);
    let sup = 15u16;
    let half = i32::from(sup / 2);
    let mut rng = Rng(0x2026_0015_0001);
    let dense: Vec<[f32; 2]> = (0..fine_rows * fine_rows * usize::from(sup) * usize::from(sup))
        .map(|_| [rng.signed() * 0.05, rng.signed() * 0.05])
        .collect();
    let tables = [ProbeTable {
        offset: 0,
        support: [sup, sup],
        oversampling: os,
        _pad: 0,
    }];
    let samples: Vec<ProbeSample> = (0..nsamples)
        .map(|_| {
            let x = cx + (rng.next_u64() % 64) as i32 - 32;
            let y = cy + (rng.next_u64() % 64) as i32 - 32;
            ProbeSample {
                origin: [
                    (x - half).clamp(0, nx as i32 - i32::from(sup)),
                    (y - half).clamp(0, ny as i32 - i32::from(sup)),
                ],
                fine: [
                    (rng.next_u64() % fine_rows as u64) as u16,
                    (rng.next_u64() % fine_rows as u64) as u16,
                ],
                table: 0,
                value: [rng.signed() * 2.0, rng.signed() * 2.0],
                gradient: [rng.signed() * 0.3, rng.signed() * 0.3],
                weight: 1.0,
                spectral: 0.0,
            }
        })
        .collect();
    let (sb, tb, db) = (
        make_buffer(device, &samples),
        make_buffer(device, &tables),
        make_buffer(device, &dense),
    );
    let bufs: [&ProtocolObject<dyn MTLBuffer>; 6] = [&sb, &tb, &db, lo, hi, ovf];
    let ramp_stride = (2 * usize::from(sup)) as u32;
    let ramp_bytes = ((4 * ramp_stride as usize) * 8).next_multiple_of(16);
    let base = ProbeParams {
        samples: nsamples as u32,
        nx,
        ny,
        stride: permutation_stride(nsamples),
        tile_x0: (cx - 16) as u32,
        tile_y0: (cy - 16) as u32,
        chunk_iters: 1,
        ramp_stride,
        scale,
        _pad: 0,
    };
    eprintln!("\n=== 15x15 SIMD sincos (2048x2048, 2M in 64x64) ===");
    let (base_ms, o0) = bench(
        queue,
        &build_pso(device, lib, "k_simd_walk_sincos"),
        &bufs,
        lo,
        hi,
        ovf,
        &base,
        &[(0, ramp_bytes)],
        false,
    );
    let ref_g = publish(lo, hi, floats, scale);
    eprintln!("  walk_sincos (base):   {base_ms:6.2} ms (1.00x) ovf={o0}");
    let p_tg = build_pso(device, lib, "k_tg32_lo_simd_sincos");
    for it in [8u32, 32, 128] {
        let p = ProbeParams {
            chunk_iters: it,
            ..base
        };
        let (ms, o) = bench(
            queue,
            &p_tg,
            &bufs,
            lo,
            hi,
            ovf,
            &p,
            &[(0, ramp_bytes), (1, 32 * 32 * 8)],
            false,
        );
        eprintln!(
            "  tg32_lo (8K) it={it:<3}:  {ms:6.2} ms ({:.2}x) ovf={o} nrms={:.2e}",
            base_ms / ms,
            nrms(&publish(lo, hi, floats, scale), &ref_g)
        );
    }
}
