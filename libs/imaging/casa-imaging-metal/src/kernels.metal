// SPDX-License-Identifier: LGPL-3.0-or-later
//
// The operator's kernel contract on the device. The host has
// already located every sample (GridGeometry::locate), checked its support
// against the tile, and computed each visibility polarization's inverse
// kernel norm and sumwt; the kernels spread, gather, form residuals, and
// write native predictions.
//
// Kernels are specialized via MSL [[function_constant]] values for:
//   - FC_GPOLS (1, 4, or 0 = dynamic)
//   - FC_NTERMS (1, 2, or 0 = dynamic)
//   - FC_RAMPED (false = zero pointing ramp / no tg_ramp)
//   - FC_HALF_PLANE (false = full-plane fast path; true = Even+General reflection)
//   - FC_SINGLE_ROUTE (true when FC_GPOLS == 1 and <= 1 route: simd_broadcast
//     register state without threadgroup(1) SimdSpreadState).
//   - FC_FIXED_POINT (true = carry-only signed 64-bit fixed-point SoA
//     (lo: atomic_uint, hi: atomic_int) with 32-bit single-sample headroom
//     (#991); false = TwoSum atomic_float fallback for non-finite/extreme inputs).
//   - FC_ILV28 (true = 28-u32/cell interleaved fixed-point layout for
//     gpols=4, 2+3 terms; false = dead-code eliminated with zero register cost).
//   - FC_CACHE_TAP (true = cache ramped CF taps in threadgroup(2) across
//     gather -> spread in residual / predict_and_grid_residual).
//   - FC_ILV46 (true = split ilv4 data + ilv6 PSF layout for gpols=1, 2(+3) terms).
//   - FC_UINT_ADDR (true = 32-bit uint grid/model addressing when < 2^31 floats).
//   - FC_TILED (true = intersect clip box with [uv_clip_low, uv_clip_high)).
//
// Grids occupy 24 B/cell: [published f32 | lo atomic_uint | hi atomic_int] in
// fixed-point mode (published once from dirty 128x128 tiles via
// `publish_fixed_to_f32`, preserving (lo, hi) until reset), or
// [high | low | tail] f32 in TwoSum fallback mode.

#include <metal_stdlib>
using namespace metal;

constant uint FC_GPOLS [[function_constant(0)]];
constant uint FC_NTERMS [[function_constant(1)]];
constant bool FC_RAMPED [[function_constant(2)]];
constant bool FC_HALF_PLANE [[function_constant(3)]];
constant bool FC_SINGLE_ROUTE [[function_constant(4)]];
constant bool FC_FIXED_POINT [[function_constant(5)]];
constant bool FC_ILV28 [[function_constant(6)]];
constant bool FC_CACHE_TAP [[function_constant(7)]];
constant bool FC_ILV46 [[function_constant(8)]];
constant bool FC_UINT_ADDR [[function_constant(9)]];
constant bool FC_TILED [[function_constant(10)]];
constant bool FC_SVD22 [[function_constant(11)]];
constant bool FC_SVD22_HAS_HI [[function_constant(12)]];
constant bool FC_SVD22_MODEL [[function_constant(13)]];

#define MAX_TERMS 16
#define MAX_POLS 4
#define MAX_ROUTES 16

// Sample::flags bit definitions (matching src/records.rs).
#define PREDICTS 4u
#define SHIFT_POINTING_ORIGIN 8u
#define CONJUGATE_ADJOINT 16u
#define CONJUGATE_FORWARD 32u
#define CONJUGATE_VALUE 64u
#define REVERSE_TAPS_ADJOINT 128u
#define CONJUGATE_PREDICTED 256u
#define REVERSE_TAPS_FORWARD 512u
#define REFLECT_PREDICTION_ANCHOR 1024u
#define P1_W_POSITIVE 2048u
#define P1_PREDICTS 4096u
#define P1_CONJUGATE_FORWARD 8192u
#define P1_CONJUGATE_PREDICTED 16384u
#define P1_REVERSE_TAPS_FORWARD 32768u

struct Sample {
    int2 origin;       // first tap, relative to the accumulator tile
    ushort2 fine;      // fine-offset rows ox, oy
    uint plane;        // accumulator-local plane
    uint model_plane;  // model-local plane
    uint table;        // kernel table
    float spectral;    // Taylor variable
    uint flags;        // routing, conjugation, reflection, and pointing flags
    float2 gradient;   // pointing phase gradient, radians per cell
    int2 clip_low;     // first tile cell a spread writes
    int2 clip_high;    // one past the last
    uint prediction_table;
    ushort2 prediction_fine;
};

struct Table {
    uint offset;            // first value in the separable or dense arena
    ushort2 support;        // taps per axis
    ushort oversampling;
    ushort mueller_planes;
    uint dense;             // 0: separable real rows; 1: dense complex tiles
};

// Distinct (grid polarization, Mueller plane) routes precomputed on the host.
struct RouteTable {
    uint count;
    uchar gpol[MAX_ROUTES];
    uchar mueller[MAX_ROUTES];
    uchar vpols[MAX_ROUTES];
};

struct Params {
    uint samples;
    uint npol;
    uint gpols;
    uint terms;             // terms per (plane, pol) of the accumulator
    uint term_base;         // first term of the mode
    uint term_count;        // terms of the mode (data terms for prediction)
    uint model_terms;       // terms per (plane, pol) of the model
    uint weighted;          // 1: spread the weight (PSF, weight image)
    uint write_residual;    // 1: hand the residual samples back
    uint lanes;             // threads per sample: 1, or the SIMD width
    uint batch_offset;      // batch index of a native prediction's first sample
    uint native;            // 1: predict into the batch / subtract the native model
    uint add;               // 1: the native model adds to the cells
    uint stride;            // slot k serves k * stride mod samples; 0: slot k
    uint2 tile_shape;
    uint2 tile_origin;
    uint2 grid_shape;
    uint2 model_shape;
    uint2 model_origin;
    RouteTable adjoint[2];  // [w > 0]
    RouteTable forward[2];
    ulong compensation;
    uint ramp_stride;       // float2 slots per SIMD group in threadgroup(0)
    uint psf_term_base;     // first PSF term for a fused data+PSF spread
    uint psf_term_count;    // PSF term count for a fused data+PSF spread (0 otherwise)
    uint bucket_offset;     // starting offset into `order` for the active bucket
    uint use_order;         // 1: indirect sample index through `order[bucket_offset + pos]`
    uint ilv28;             // 0: planar; 1: ilv28 (4-pol 2+3); 2: ilv46 (1-pol 2(+3))
    uint2 uv_clip_low;      // inclusive [x, y] UV-tile clip corner when FC_TILED
    uint2 uv_clip_high;     // exclusive [x, y] UV-tile clip corner when FC_TILED
    uint tap_cache_stride;  // float2 slots per SIMD group in threadgroup(2)
    uint _pad_tile;
};

#define NO_CELL 0xffffffffu
#define STENCIL 4u          // points of a cubic spectral interpolation

// The model at one native cell from a batch of predictions (`NativeTerm`):
// Σ factors · predicted[points], NO_CELL points skipped.
struct NativeTerm {
    uint cell;
    uint points[STENCIL];
    float factors[STENCIL];
    uint flags;             // bit vpol: flagged, the model stays zero
};

// A sample's native points (`NativeSource`).
struct NativeSource {
    uint cells[STENCIL];
    float factors[STENCIL];
    float2 scale;           // W·e^{iφ}
};

// Target native cell and de-phasing phasor e^{-iφ} for single-pass
// `predict_and_grid_residual` (16 bytes, stored inside `slot.sources`).
struct PredictOutRecord {
    uint cell;
    uint _pad;
    float2 phasor;
};

// Two output-plane forward gathers for `linear_cube_residual` (40 bytes,
// stored inside `slot.sources`). Leg 1's table index rides in
// `as_type<uint>(Sample::spectral)` and its flags in bits 11..15 of
// `Sample::flags`.
struct LinearPairRecord {
    int2 p0_origin;
    int2 p1_origin;
    uint p1_plane;
    ushort2 p1_fine;
    float2 p0_alpha;
    float2 p1_alpha;
};

// Per-SIMD-group spread route & Taylor-power state in threadgroup(1) (240 B).
struct SimdSpreadState {
    float2 carried[MAX_ROUTES];
    float powers[MAX_TERMS];
    uchar gpol[MAX_ROUTES];
    uchar mueller[MAX_ROUTES];
    uint used;
    uint _pad[3];
};

// Per-SIMD-group fused Data+PSF state in threadgroup(1) (304 B).
struct SimdSpreadDataPsfState {
    float2 carried_data[MAX_ROUTES];
    float carried_psf[MAX_ROUTES];
    float powers[MAX_TERMS];
    uchar gpol[MAX_ROUTES];
    uchar mueller[MAX_ROUTES];
    uint used;
    uint _pad[3];
};

static inline uint eff_gpols(constant Params &p) {
    return FC_GPOLS != 0u ? FC_GPOLS : p.gpols;
}

static inline uint eff_term_count(constant Params &p) {
    return FC_NTERMS != 0u ? FC_NTERMS : p.term_count;
}

static inline float2 cmul(float2 a, float2 b) {
    return float2(a.x * b.x - a.y * b.y, a.x * b.y + a.y * b.x);
}

static inline float2 cconj(float2 a) {
    return float2(a.x, -a.y);
}

static inline float2 cis(float phase) {
    float c;
    float s = precise::sincos(phase, c);
    return float2(c, s);
}

static inline bool has_ramp(Sample s, Table t) {
    if (!FC_RAMPED) {
        return false;
    }
    return (t.dense != 0u) && (s.gradient.x != 0.0f || s.gradient.y != 0.0f);
}

// Evaluate `e^{i k_x g_x}` (`0..sx`) and `e^{i k_y g_y}` (`sx..sx + sy`)
// collaboratively across the sample's SIMD group into `tg_rx` without barrier.
static inline bool fill_axis_ramp_entries(Sample s, Table t, uint lane, uint width,
                                          threadgroup float2 *tg_rx, bool reverse_taps) {
    if (!FC_RAMPED || !has_ramp(s, t)) {
        return false;
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float shift = (s.flags & SHIFT_POINTING_ORIGIN) != 0u ? 1.0f : 0.0f;
    float off_x = (float(s.fine.x) - mid - shift) / float(t.oversampling);
    float off_y = (float(s.fine.y) - mid - shift) / float(t.oversampling);
    if (FC_HALF_PLANE && reverse_taps) {
        off_x = -off_x;
        off_y = -off_y;
    }
    uint total = sx + sy;
    for (uint i = lane; i < total; i += width) {
        bool is_y = i >= sx;
        float k = is_y ? (float(int(i - sx) - int(sy / 2u)) + off_y)
                       : (float(int(i) - int(sx / 2u)) + off_x);
        tg_rx[i] = cis(k * (is_y ? s.gradient.y : s.gradient.x));
    }
    return true;
}

static inline bool fill_axis_ramp(Sample s, Table t, uint lane, uint width,
                                  threadgroup float2 *tg_rx, bool reverse_taps) {
    if (!FC_RAMPED) {
        return false;
    }
    bool ramped = fill_axis_ramp_entries(s, t, lane, width, tg_rx, reverse_taps);
    if (ramped) {
        simdgroup_barrier(mem_flags::mem_threadgroup);
    }
    return ramped;
}

struct SingleRamp {
    bool active;
    float2 row;
    float2 step_x;
    float2 step_y;
};

static inline SingleRamp init_single_ramp(Sample s, Table t, bool reverse_taps) {
    SingleRamp r;
    r.active = has_ramp(s, t);
    r.row = float2(1.0f, 0.0f);
    r.step_x = float2(1.0f, 0.0f);
    r.step_y = float2(1.0f, 0.0f);
    if (!FC_RAMPED || !r.active) {
        return r;
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float shift = (s.flags & SHIFT_POINTING_ORIGIN) != 0u ? 1.0f : 0.0f;
    float off_x = (float(s.fine.x) - mid - shift) / float(t.oversampling);
    float off_y = (float(s.fine.y) - mid - shift) / float(t.oversampling);
    if (FC_HALF_PLANE && reverse_taps) {
        off_x = -off_x;
        off_y = -off_y;
    }
    float kx0 = -float(int(sx / 2u)) + off_x;
    float ky0 = -float(int(sy / 2u)) + off_y;
    r.row = cis(kx0 * s.gradient.x + ky0 * s.gradient.y);
    r.step_x = sx > 1u ? cis(s.gradient.x) : float2(1.0f, 0.0f);
    r.step_y = sy > 1u ? cis(s.gradient.y) : float2(1.0f, 0.0f);
    return r;
}

// The kernel set chooses conjugation independently of Mueller routing.
// For half-plane General symmetry (`reverse_taps`), tap `(ix, iy)` reads
// `(sx - 1 - ix, sy - 1 - iy)` of the dense tile.
static inline float2 tap_value_base(Table t, device const float *rows, device const float2 *dense,
                                    Sample s, uint mueller, uint ix, uint iy,
                                    bool conjugate, bool reverse_taps) {
    if (t.dense == 0u) {
        uint support = t.support.x;
        float wx = rows[t.offset + uint(s.fine.x) * support + ix];
        float wy = rows[t.offset + uint(s.fine.y) * support + iy];
        return float2(wx * wy, 0.0f);
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    uint rx = (FC_HALF_PLANE && reverse_taps) ? (sx - 1u - ix) : ix;
    uint ry = (FC_HALF_PLANE && reverse_taps) ? (sy - 1u - iy) : iy;
    uint fine_centre = (uint(t.oversampling) + 1u) / 2u;
    uint fine_rows = 2u * fine_centre + 1u;
    ulong tile = (ulong(s.fine.y) * ulong(fine_rows) + ulong(s.fine.x))
                     * ulong(t.mueller_planes) + ulong(mueller);
    float2 tap = dense[ulong(t.offset) + tile * ulong(sx * sy) + ulong(ry * sx + rx)];
    if (conjugate) {
        tap = cconj(tap);
    }
    return tap;
}

static inline uint support_y(Table t) {
    return t.dense == 0u ? t.support.x : t.support.y;
}

static inline void spectral_powers(float spectral, uint count, thread float *powers) {
    float power = 1.0f;
    for (uint term = 0; term < count; ++term) {
        powers[term] = power;
        power *= spectral;
    }
}

// Each atomic add returns the preceding sum. TwoSum recovers that add's
// rounding loss, independently of the interleaving of other threads. A second
// f32 grid collects these much smaller corrections. No reassociation/FMA.
static inline void accumulate(device atomic_float *grid, ulong at, float value, ulong correction) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    if (value == 0.0f) {
        return;
    }
    float previous = atomic_fetch_add_explicit(&grid[at], value, memory_order_relaxed);
    float sum = previous + value;
    float part = sum - previous;
    float error = (previous - (sum - part)) + (value - part);
    if (isfinite(error) && error != 0.0f) {
        float low = atomic_fetch_add_explicit(&grid[correction + at], error, memory_order_relaxed);
        float low_sum = low + error;
        float low_part = low_sum - low;
        float low_error = (low - (low_sum - low_part)) + (error - low_part);
        if (isfinite(low_error) && low_error != 0.0f) {
            atomic_fetch_add_explicit(&grid[2 * correction + at], low_error, memory_order_relaxed);
        }
    }
}

// Matches FoldTile / FoldParams in backend/compensation.rs.
// Each tile covers a clipped sub-box of one 128x128 tile on one dirty plane.
struct FoldTile {
    uint plane;
    uint x0;      // tile start x in complex cells
    uint y0;      // tile start y in rows
    uint wh;      // low 16 bits: width in floats (<= 256); high 16 bits: height in rows (<= 128)
};

struct FoldParams {
    ulong count;
    uint row_stride;
    uint block_stride;
    uint gpols;
    uint terms;
    uint term_base;
    uint active_terms;
    uint tile_count;
    uint ilv28;
};

kernel void fold_grid_tiles(device float *grid [[buffer(0)]],
                            constant FoldParams &f [[buffer(1)]],
                            constant FoldTile *tiles [[buffer(2)]],
                            uint3 pos [[thread_position_in_grid]]) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    uint slices_per_tile = f.gpols * f.active_terms;
    uint tile_idx = pos.z / slices_per_tile;
    if (tile_idx >= f.tile_count) {
        return;
    }
    FoldTile t = tiles[tile_idx];
    uint width = t.wh & 0xffffu;
    uint height = t.wh >> 16u;
    if (pos.x >= width || pos.y >= height) {
        return;
    }
    uint rem = pos.z % slices_per_tile;
    uint gpol = rem / f.active_terms;
    uint term = f.term_base + (rem % f.active_terms);
    uint block = (t.plane * f.gpols + gpol) * f.terms + term;
    ulong index = ulong(block) * ulong(f.block_stride)
                + ulong(t.y0 + pos.y) * ulong(f.row_stride)
                + ulong(2u * t.x0 + pos.x);
    ulong count = f.count;
    float high = grid[index];
    float low = grid[count + index];
    float tail = grid[2 * count + index];
    float sum = high + low;
    float part = sum - high;
    float error = (high - (sum - part)) + (low - part);
    float total = sum + tail;
    float tail_part = total - sum;
    float tail_error = (sum - (total - tail_part)) + (tail - tail_part);
    float remainder = error + tail_error;
    float remainder_part = remainder - error;
    float remainder_error = (error - (remainder - remainder_part)) + (tail_error - remainder_part);
    grid[index] = total;
    // Preserve the fold's loss across applies. Clearing it here makes the
    // result depend on row/chunk boundaries even with exact inner sums.
    grid[count + index] = isfinite(total) ? remainder : 0.0f;
    grid[2 * count + index] = isfinite(total) ? remainder_error : 0.0f;
}

struct AccCtx {
    device atomic_float *grid;
    device atomic_uint *lo;
    device atomic_int *hi;
    device const float *scales;
    device atomic_uint *overflow_flag;
    ulong comp;
};

// Signed 64-bit fixed-point accumulation (#991) with carry-only `hi`.
// Samples fitting signed 32-bit `q` (|scaled| < 2^30) touch `hi` only on
// 32-bit wrap/borrow; rare finite outliers (2^30 <= |scaled| < 2^54) take the
// exact 64-bit branch without spilling or stalling.
static inline void accumulate_fp(device atomic_uint *lo, device atomic_int *hi,
                                 device atomic_uint *overflow_flag,
                                 ulong at, float value, float scale) {
    if (value == 0.0f) {
        return;
    }
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(overflow_flag, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) {
            return;
        }
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) {
            atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        }
    } else {
        long q = long(rint(scaled));
        ulong q_bits = ulong(q);
        uint q_lo = uint(q_bits);
        int q_hi = int(q_bits >> 32);
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) {
            atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        }
    }
}

static inline void accumulate_fp_u(device atomic_uint *lo, device atomic_int *hi,
                                   device atomic_uint *overflow_flag,
                                   uint at, float value, float scale) {
    if (value == 0.0f) {
        return;
    }
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(overflow_flag, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) {
            return;
        }
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) {
            atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        }
    } else {
        long q = long(rint(scaled));
        ulong q_bits = ulong(q);
        uint q_lo = uint(q_bits);
        int q_hi = int(q_bits >> 32);
        uint prev_lo = atomic_fetch_add_explicit(&lo[at], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) {
            atomic_fetch_add_explicit(&hi[at], dhi, memory_order_relaxed);
        }
    }
}

static inline void accumulate_grid(AccCtx acc, ulong at, float value, float scale) {
    if (FC_FIXED_POINT) {
        if (FC_UINT_ADDR) {
            accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, uint(at), value, scale);
        } else {
            accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at, value, scale);
        }
    } else {
        accumulate(acc.grid, at, value, acc.comp);
    }
}

static inline void accumulate_ilv4_data(AccCtx acc, constant Params &p, uint plane,
                                        ulong tile_cells, ulong cell,
                                        float2 v0, float spectral, float sc0, float sc1) {
    float2 v1 = v0 * spectral;
    if (FC_UINT_ADDR) {
        uint at = plane * (uint(tile_cells) * (2u * p.terms)) + uint(cell) * 4u;
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at, v0.x, sc0);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 1u, v0.y, sc0);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 2u, v1.x, sc1);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 3u, v1.y, sc1);
    } else {
        ulong at = ulong(plane) * (tile_cells * ulong(2u * p.terms)) + cell * 4UL;
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at, v0.x, sc0);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 1UL, v0.y, sc0);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 2UL, v1.x, sc1);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 3UL, v1.y, sc1);
    }
}

static inline void accumulate_ilv6_psf(AccCtx acc, constant Params &p, uint plane,
                                       ulong tile_cells, ulong cell,
                                       float2 pv0, float spectral, float sp2,
                                       float sc2, float sc3, float sc4) {
    float2 pv1 = pv0 * spectral;
    float2 pv2 = pv0 * sp2;
    if (FC_UINT_ADDR) {
        uint at = plane * (uint(tile_cells) * (2u * p.terms)) + uint(tile_cells) * 4u + uint(cell) * 6u;
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at, pv0.x, sc2);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 1u, pv0.y, sc2);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 2u, pv1.x, sc3);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 3u, pv1.y, sc3);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 4u, pv2.x, sc4);
        accumulate_fp_u(acc.lo, acc.hi, acc.overflow_flag, at + 5u, pv2.y, sc4);
    } else {
        ulong at = ulong(plane) * (tile_cells * ulong(2u * p.terms)) + tile_cells * 4UL + cell * 6UL;
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at, pv0.x, sc2);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 1UL, pv0.y, sc2);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 2UL, pv1.x, sc3);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 3UL, pv1.y, sc3);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 4UL, pv2.x, sc4);
        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 5UL, pv2.y, sc4);
    }
}

// Matches BlockRectParams in backend/fixed.rs (48 bytes).
struct BlockRectParams {
    ulong comp;
    ulong block_offset;
    uint row_stride;
    uint x0;
    uint y0;
    uint width;
    uint height;
    uint delta;
    float inv_scale;
    uint ilv_slot; // 0: planar SoA; else (stride << 8) | (slot + 1) for ilv28/ilv4/ilv6.
};

// Right-shift a fixed-point block's `(hi, lo)` accumulators by `p.delta` bits
// (round-to-nearest ties-away) when a later apply bumps `block_exp`.
kernel void rescale_fixed_block(device uint *lo [[buffer(0)]],
                                device int *hi [[buffer(1)]],
                                constant BlockRectParams &p [[buffer(2)]],
                                uint2 pos [[thread_position_in_grid]]) {
    if (pos.x >= p.width || pos.y >= p.height || p.delta == 0u) {
        return;
    }
    uint ilv_stride = p.ilv_slot >> 8u;
    uint ilv_lane = p.ilv_slot & 0xffu;
    ulong at = (ilv_stride != 0u)
                   ? (p.block_offset
                      + (ulong(p.y0 + pos.y) * ulong(p.row_stride) + ulong(p.x0 + pos.x))
                            * ulong(ilv_stride)
                      + ulong(ilv_lane - 1u))
                   : (p.block_offset
                      + ulong(p.y0 + pos.y) * ulong(p.row_stride)
                      + ulong(2u * p.x0 + pos.x));
    if (p.delta >= 64u) {
        lo[at] = 0u;
        hi[at] = 0;
        return;
    }
    long hi64 = long(hi[at]);
    ulong lo64 = ulong(lo[at]);
    ulong bits = (ulong(hi64) << 32) | lo64;
    bool neg = hi64 < 0L;
    ulong mag = neg ? (0UL - bits) : bits;
    ulong shifted = (mag + (1UL << (p.delta - 1u))) >> p.delta;
    ulong res = neg ? (0UL - shifted) : shifted;
    lo[at] = uint(res);
    hi[at] = int(res >> 32);
}

// Losslessly convert a fixed-point block `(hi, lo)` at `p.inv_scale` into
// TwoSum `[high | low | tail]` in-place before falling back to TwoSum.
kernel void fixed_to_twosum(device float *grid [[buffer(0)]],
                            device uint *lo [[buffer(1)]],
                            device int *hi [[buffer(2)]],
                            constant BlockRectParams &p [[buffer(3)]],
                            uint2 pos [[thread_position_in_grid]]) {
    if (pos.x >= p.width || pos.y >= p.height) {
        return;
    }
    ulong at = p.block_offset
             + ulong(p.y0 + pos.y) * ulong(p.row_stride)
             + ulong(2u * p.x0 + pos.x);
    long hi64 = long(hi[at]);
    ulong lo64 = ulong(lo[at]);
    ulong bits = (ulong(hi64) << 32) | lo64;
    bool neg = hi64 < 0L;
    ulong mag = neg ? (0UL - bits) : bits;
    float f_hi = float(mag);
    ulong f_hi_u = ulong(f_hi);
    float f_lo = (mag >= f_hi_u) ? float(mag - f_hi_u) : -float(f_hi_u - mag);
    if (neg) {
        f_hi = -f_hi;
        f_lo = -f_lo;
    }
    grid[at] = f_hi * p.inv_scale;
    lo[at] = as_type<uint>(f_lo * p.inv_scale);
    hi[at] = 0;
}

// Publish dirty fixed-point tiles from `(hi, lo)` to exposed `f32` cells
// without modifying `(hi, lo)`, preserving full fixed-point state across
// `apply -> complete -> apply` until `reset()`.
kernel void publish_fixed_to_f32(device float *grid [[buffer(0)]],
                                 constant FoldParams &f [[buffer(1)]],
                                 constant FoldTile *tiles [[buffer(2)]],
                                 device const float *inv_scales [[buffer(3)]],
                                 device const uint *lo [[buffer(4)]],
                                 device const int *hi [[buffer(5)]],
                                 uint3 pos [[thread_position_in_grid]]) {
    uint slices_per_tile = f.gpols * f.active_terms;
    uint tile_idx = pos.z / slices_per_tile;
    if (tile_idx >= f.tile_count) {
        return;
    }
    FoldTile t = tiles[tile_idx];
    uint width = t.wh & 0xffffu;
    uint height = t.wh >> 16u;
    if (pos.x >= width || pos.y >= height) {
        return;
    }
    uint rem = pos.z % slices_per_tile;
    uint gpol = rem / f.active_terms;
    uint term = f.term_base + (rem % f.active_terms);
    uint block = (t.plane * f.gpols + gpol) * f.terms + term;
    float inv_scale = inv_scales[block];
    if (inv_scale == 0.0f) {
        return;
    }
    ulong index = ulong(block) * ulong(f.block_stride)
                + ulong(t.y0 + pos.y) * ulong(f.row_stride)
                + ulong(2u * t.x0 + pos.x);
    ulong src = index;
    if (f.ilv28 == 1u) {
        uint comp = pos.x & 1u;
        if (term >= 2u && comp != 0u) {
            grid[index] = 0.0f;
            return;
        }
        uint slot = (term < 2u) ? (2u * term + comp) : (term + 2u);
        uint cx = t.x0 + (pos.x >> 1u);
        uint cy = t.y0 + pos.y;
        ulong tile_cells = ulong(f.block_stride >> 1u);
        src = (ulong(t.plane) * tile_cells + ulong(cy) * ulong(f.row_stride >> 1u) + ulong(cx)) * 28UL
            + ulong(gpol) * 7UL + ulong(slot);
    } else if (f.ilv28 == 2u) {
        uint comp = pos.x & 1u;
        uint cx = t.x0 + (pos.x >> 1u);
        uint cy = t.y0 + pos.y;
        ulong tile_cells = ulong(f.block_stride >> 1u);
        ulong cell = ulong(cy) * ulong(f.row_stride >> 1u) + ulong(cx);
        ulong pbase = ulong(t.plane) * tile_cells * (2UL * ulong(f.terms));
        if (term < 2u) {
            src = pbase + cell * 4UL + ulong(term * 2u + comp);
        } else {
            src = pbase + tile_cells * 4UL + cell * 6UL + ulong((term - 2u) * 2u + comp);
        }
    }
    long hi64 = long(hi[src]);
    ulong lo64 = ulong(lo[src]);
    ulong bits = (ulong(hi64) << 32) | lo64;
    bool neg = hi64 < 0L;
    ulong mag = neg ? (0UL - bits) : bits;
    float val = float(mag);
    if (neg) {
        val = -val;
    }
    grid[index] = val * inv_scale;
}

// Losslessly unpack an entire `ilv28` fixed-point grid (`gpols=4, terms=5`)
// into planar TwoSum `[pub | tmp_lo | tmp_hi]` before falling back to TwoSum.
kernel void ilv28_to_twosum(device float *grid [[buffer(0)]],
                            device const uint *src_lo [[buffer(1)]],
                            device const int *src_hi [[buffer(2)]],
                            device uint *dst_lo [[buffer(3)]],
                            device int *dst_hi [[buffer(4)]],
                            device const float *inv_scales [[buffer(5)]],
                            constant FoldParams &f [[buffer(6)]],
                            uint3 pos [[thread_position_in_grid]]) {
    uint nx = f.row_stride;
    uint ny = f.block_stride / nx;
    if (pos.x >= nx || pos.y >= ny || pos.z >= f.active_terms) {
        return;
    }
    ulong tile_cells = ulong(f.block_stride);
    ulong cell = ulong(pos.y) * ulong(nx) + ulong(pos.x);
    ulong cell_base = (ulong(pos.z) * tile_cells + cell) * 28UL;
    for (uint gpol = 0u; gpol < 4u; ++gpol) {
        ulong bbase = ulong(pos.z * 4u + gpol) * 5UL;
        for (uint term = 0u; term < 5u; ++term) {
            float inv = inv_scales[bbase + ulong(term)];
            ulong out_cell = 2UL * ((bbase + ulong(term)) * tile_cells + cell);
            uint comps = (term < 2u) ? 2u : 1u;
            for (uint c = 0u; c < 2u; ++c) {
                ulong dst = out_cell + ulong(c);
                if (inv == 0.0f || c >= comps) {
                    dst_lo[dst] = 0u;
                    dst_hi[dst] = 0;
                    continue;
                }
                uint slot = (term < 2u) ? (2u * term + c) : (term + 2u);
                ulong src = cell_base + ulong(gpol) * 7UL + ulong(slot);
                long hi64 = long(src_hi[src]);
                ulong lo64 = ulong(src_lo[src]);
                ulong bits = (ulong(hi64) << 32) | lo64;
                bool neg = hi64 < 0L;
                ulong mag = neg ? (0UL - bits) : bits;
                float f_hi = float(mag);
                ulong f_hi_u = ulong(f_hi);
                float f_lo = (mag >= f_hi_u) ? float(mag - f_hi_u) : -float(f_hi_u - mag);
                if (neg) {
                    f_hi = -f_hi;
                    f_lo = -f_lo;
                }
                grid[dst] = f_hi * inv;
                dst_lo[dst] = as_type<uint>(f_lo * inv);
                dst_hi[dst] = 0;
            }
        }
    }
}

// Losslessly unpack an `ilv46` fixed-point grid (`gpols=1, terms=2` or `5`)
// into planar TwoSum `[pub | dst_lo | dst_hi]` before falling back to TwoSum.
kernel void ilv46_to_twosum(device float *grid [[buffer(0)]],
                            device const uint *src_lo [[buffer(1)]],
                            device const int *src_hi [[buffer(2)]],
                            device uint *dst_lo [[buffer(3)]],
                            device int *dst_hi [[buffer(4)]],
                            device const float *inv_scales [[buffer(5)]],
                            constant FoldParams &f [[buffer(6)]],
                            uint3 pos [[thread_position_in_grid]]) {
    uint nx = f.row_stride;
    uint ny = f.block_stride / nx;
    if (pos.x >= nx || pos.y >= ny || pos.z >= f.active_terms) {
        return;
    }
    ulong tile_cells = ulong(f.block_stride);
    ulong cell = ulong(pos.y) * ulong(nx) + ulong(pos.x);
    ulong pbase = ulong(pos.z) * tile_cells * (2UL * ulong(f.terms));
    ulong bbase = ulong(pos.z) * ulong(f.terms);
    for (uint term = 0u; term < f.terms; ++term) {
        float inv = inv_scales[bbase + ulong(term)];
        ulong out_cell = 2UL * ((bbase + ulong(term)) * tile_cells + cell);
        for (uint c = 0u; c < 2u; ++c) {
            ulong dst = out_cell + ulong(c);
            if (inv == 0.0f) {
                dst_lo[dst] = 0u;
                dst_hi[dst] = 0;
                continue;
            }
            ulong src = (term < 2u)
                            ? (pbase + cell * 4UL + ulong(term * 2u + c))
                            : (pbase + tile_cells * 4UL + cell * 6UL + ulong((term - 2u) * 2u + c));
            long hi64 = long(src_hi[src]);
            ulong lo64 = ulong(src_lo[src]);
            ulong bits = (ulong(hi64) << 32) | lo64;
            bool neg = hi64 < 0L;
            ulong mag = neg ? (0UL - bits) : bits;
            float f_hi = float(mag);
            ulong f_hi_u = ulong(f_hi);
            float f_lo = (mag >= f_hi_u) ? float(mag - f_hi_u) : -float(f_hi_u - mag);
            if (neg) {
                f_hi = -f_hi;
                f_lo = -f_lo;
            }
            grid[dst] = f_hi * inv;
            dst_lo[dst] = as_type<uint>(f_lo * inv);
            dst_hi[dst] = 0;
        }
    }
}

static inline void accumulate_terms_real(AccCtx acc, ulong at, ulong block_base, ulong tile_cells,
                                         float base, float spectral, uint nterms,
                                         thread const float *powers) {
    if (FC_NTERMS == 1u) {
        float sc = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
        accumulate_grid(acc, at, base, sc);
    } else if (FC_NTERMS == 2u) {
        float sc0 = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
        float sc1 = FC_FIXED_POINT ? acc.scales[block_base + 1UL] : 1.0f;
        accumulate_grid(acc, at, base, sc0);
        accumulate_grid(acc, at + 2 * tile_cells, base * spectral, sc1);
    } else {
        for (uint term = 0; term < nterms; ++term) {
            float sc = FC_FIXED_POINT ? acc.scales[block_base + ulong(term)] : 1.0f;
            accumulate_grid(acc, at, base * powers[term], sc);
            at += 2 * tile_cells;
        }
    }
}

static inline void accumulate_terms_complex(AccCtx acc, ulong at, ulong block_base, ulong tile_cells,
                                            float2 contribution, float spectral, uint nterms,
                                            thread const float *powers) {
    if (FC_NTERMS == 1u) {
        float sc = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
        accumulate_grid(acc, at, contribution.x, sc);
        accumulate_grid(acc, at + 1, contribution.y, sc);
    } else if (FC_NTERMS == 2u) {
        float sc0 = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
        float sc1 = FC_FIXED_POINT ? acc.scales[block_base + 1UL] : 1.0f;
        accumulate_grid(acc, at, contribution.x, sc0);
        accumulate_grid(acc, at + 1, contribution.y, sc0);
        float2 v1 = contribution * spectral;
        accumulate_grid(acc, at + 2 * tile_cells, v1.x, sc1);
        accumulate_grid(acc, at + 2 * tile_cells + 1, v1.y, sc1);
    } else {
        for (uint term = 0; term < nterms; ++term) {
            float sc = FC_FIXED_POINT ? acc.scales[block_base + ulong(term)] : 1.0f;
            float2 value = contribution * powers[term];
            accumulate_grid(acc, at, value.x, sc);
            accumulate_grid(acc, at + 1, value.y, sc);
            at += 2 * tile_cells;
        }
    }
}

static inline void build_spread_state(Sample s, thread const float2 *values,
                                      device const float *weights, uint index,
                                      constant Params &p,
                                      threadgroup SimdSpreadState &st) {
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    uint used = 0;
    for (uint r = 0; r < routes.count; ++r) {
        float2 sum = float2(0.0f);
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            if (((mask >> vpol) & 1u) != 0u && weights[index * p.npol + vpol] != 0.0f) {
                sum += values[vpol];
                any = true;
            }
        }
        if (any) {
            st.carried[used] = conj_val ? cconj(sum) : sum;
            st.gpol[used] = routes.gpol[r];
            st.mueller[used] = routes.mueller[r];
            used += 1;
        }
    }
    st.used = used;
    uint nterms = eff_term_count(p);
    float power = 1.0f;
    for (uint term = 0; term < nterms; ++term) {
        st.powers[term] = power;
        power *= s.spectral;
    }
}

// Compute tight clipped tap range `[x0, x1) × [y0, y1)` intersecting the
// sample clip box with `[uv_clip_low, uv_clip_high)` when `FC_TILED` is true.
static inline int4 tile_clip_bounds(Sample s, uint sx, uint sy, constant Params &p) {
    int2 lo = FC_TILED ? max(s.clip_low, int2(p.uv_clip_low)) : s.clip_low;
    int2 hi = FC_TILED ? min(s.clip_high, int2(p.uv_clip_high)) : s.clip_high;
    return int4(max(0, lo.x - s.origin.x), min(int(sx), hi.x - s.origin.x),
                max(0, lo.y - s.origin.y), min(int(sy), hi.y - s.origin.y));
}

// Register-only SIMD-group spread when FC_SINGLE_ROUTE (gpols == 1, <= 1 route).
static inline void spread_simd_single_route_impl(Sample s, Table t,
                                                 device const float *rows, device const float2 *dense,
                                                 AccCtx acc, constant Params &p,
                                                 uint lane, uint width,
                                                 threadgroup const float2 *tg_rx, bool ramped,
                                                 threadgroup const float2 *tg_tap, bool use_cached_tap,
                                                 float2 carried0, uint mueller0) {
    uint sx = t.support.x;
    uint sy = support_y(t);
    if (sx == 0u || sy == 0u) {
        return;
    }
    int4 cb = tile_clip_bounds(s, sx, sy, p);
    if (cb.x >= cb.y || cb.z >= cb.w) {
        return;
    }
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    bool real_only = (p.weighted != 0u) && (t.dense == 0u);
    uint nterms = eff_term_count(p);
    float powers[MAX_TERMS];
    if (FC_NTERMS == 0u) {
        spectral_powers(s.spectral, nterms, powers);
    }
    ulong base_block = ulong(s.plane * p.terms + p.term_base);
    ulong base_offset = base_block * tile_cells;
    uint cw = FC_TILED ? uint(cb.y - cb.x) : sx;
    uint ch = FC_TILED ? uint(cb.w - cb.z) : sy;
    uint ox_min = FC_TILED ? uint(cb.x) : 0u;
    uint oy_min = FC_TILED ? uint(cb.z) : 0u;
    uint ctaps = cw * ch;
    uint lx = lane % cw;
    uint ly = lane / cw;
    uint step_y = width / cw;
    uint step_x = width - step_y * cw;
    float sc0 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u) ? acc.scales[base_block] : 0.0f;
    float sc1 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u) ? acc.scales[base_block + 1UL] : 0.0f;
    float sc_p0 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u)
                      ? acc.scales[base_block]
                      : 0.0f;
    float sc_p1 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u)
                      ? acc.scales[base_block + 1UL]
                      : 0.0f;
    float sc_p2 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u)
                      ? acc.scales[base_block + 2UL]
                      : 0.0f;
    for (uint k = lane; k < ctaps; k += width) {
        uint cur_ix = ox_min + lx;
        uint cur_iy = oy_min + ly;
        lx += step_x;
        ly += step_y;
        if (lx >= cw) {
            lx -= cw;
            ly += 1u;
        }
        if (!FC_TILED && (int(cur_ix) < cb.x || int(cur_ix) >= cb.y || int(cur_iy) < cb.z || int(cur_iy) >= cb.w)) {
            continue;
        }
        ulong cell = FC_UINT_ADDR
                         ? ulong(uint(s.origin.y + int(cur_iy)) * p.tile_shape.x + uint(s.origin.x + int(cur_ix)))
                         : (ulong(s.origin.y + int(cur_iy)) * ulong(p.tile_shape.x) + ulong(s.origin.x + int(cur_ix)));
        float2 tap;
        if (FC_CACHE_TAP && use_cached_tap) {
            tap = tg_tap[cur_iy * sx + cur_ix];
        } else {
            tap = tap_value_base(t, rows, dense, s, mueller0, cur_ix, cur_iy, conjugate, reverse_taps);
            if (FC_RAMPED && ramped) {
                tap = cmul(tap, cmul(tg_rx[cur_ix], tg_rx[sx + cur_iy]));
            }
        }
        if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46 && !real_only) {
            if (FC_NTERMS == 2u) {
                accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell, cmul(carried0, tap), s.spectral, sc0, sc1);
                continue;
            }
            if (FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u) {
                accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell, cmul(carried0, tap),
                                    s.spectral, s.spectral * s.spectral, sc_p0, sc_p1, sc_p2);
                continue;
            }
        }
        ulong at = 2 * (base_offset + cell);
        if (real_only) {
            accumulate_terms_real(acc, at, base_block, tile_cells, carried0.x * tap.x, s.spectral,
                                  nterms, powers);
        } else {
            float2 contribution = cmul(carried0, tap);
            accumulate_terms_complex(acc, at, base_block, tile_cells, contribution, s.spectral,
                                     nterms, powers);
        }
    }
}

static inline void spread_simd_single_route(Sample s, Table t,
                                            device const float *rows, device const float2 *dense,
                                            AccCtx acc, constant Params &p,
                                            uint lane, uint width,
                                            threadgroup const float2 *tg_rx, bool ramped,
                                            float2 carried0, uint mueller0) {
    spread_simd_single_route_impl(s, t, rows, dense, acc, p, lane, width, tg_rx, ramped,
                                  nullptr, false, carried0, mueller0);
}

static inline void spread_simd_from_state_impl(Sample s, Table t,
                                               device const float *rows, device const float2 *dense,
                                               AccCtx acc, constant Params &p,
                                               uint lane, uint width,
                                               threadgroup const float2 *tg_rx, bool ramped,
                                               threadgroup const float2 *tg_tap, bool use_cached_tap,
                                               threadgroup const SimdSpreadState &st) {
    uint used = st.used;
    if (used == 0u) {
        return;
    }
    uint sx = t.support.x;
    uint sy = support_y(t);
    if (sx == 0u || sy == 0u) {
        return;
    }
    int4 cb = tile_clip_bounds(s, sx, sy, p);
    if (cb.x >= cb.y || cb.z >= cb.w) {
        return;
    }
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    bool real_only = (p.weighted != 0u) && (t.dense == 0u);
    uint gpols = eff_gpols(p);
    uint nterms = eff_term_count(p);
    uint cw = FC_TILED ? uint(cb.y - cb.x) : sx;
    uint ch = FC_TILED ? uint(cb.w - cb.z) : sy;
    uint ox_min = FC_TILED ? uint(cb.x) : 0u;
    uint oy_min = FC_TILED ? uint(cb.z) : 0u;
    uint ctaps = cw * ch;
    uint lx = lane % cw;
    uint ly = lane / cw;
    uint step_y = width / cw;
    uint step_x = width - step_y * cw;
    for (uint k = lane; k < ctaps; k += width) {
        uint cur_ix = ox_min + lx;
        uint cur_iy = oy_min + ly;
        lx += step_x;
        ly += step_y;
        if (lx >= cw) {
            lx -= cw;
            ly += 1u;
        }
        if (!FC_TILED && (int(cur_ix) < cb.x || int(cur_ix) >= cb.y || int(cur_iy) < cb.z || int(cur_iy) >= cb.w)) {
            continue;
        }
        ulong cell = ulong(s.origin.y + int(cur_iy)) * ulong(p.tile_shape.x) + ulong(s.origin.x + int(cur_ix));
        float2 cached_tap = (FC_CACHE_TAP && use_cached_tap) ? tg_tap[cur_iy * sx + cur_ix] : float2(0.0f);
        float2 ramp = (FC_RAMPED && ramped && !(FC_CACHE_TAP && use_cached_tap))
                          ? cmul(tg_rx[cur_ix], tg_rx[sx + cur_iy])
                          : float2(1.0f, 0.0f);
        uint last_m = 0xffffffffu;
        for (uint r = 0; r < used; ++r) {
            if (!(FC_CACHE_TAP && use_cached_tap)) {
                uint m = uint(st.mueller[r]);
                if (m != last_m) {
                    cached_tap = tap_value_base(t, rows, dense, s, m, cur_ix, cur_iy, conjugate, reverse_taps);
                    if (FC_RAMPED && ramped) {
                        cached_tap = cmul(cached_tap, ramp);
                    }
                    last_m = m;
                }
            }
            ulong block_base = ulong((s.plane * gpols + uint(st.gpol[r])) * p.terms + p.term_base);
            ulong at = 2 * (block_base * tile_cells + cell);
            if (real_only) {
                float base = st.carried[r].x * cached_tap.x;
                if (FC_NTERMS == 1u) {
                    float sc = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
                    accumulate_grid(acc, at, base, sc);
                } else if (FC_NTERMS == 2u) {
                    float sc0 = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
                    float sc1 = FC_FIXED_POINT ? acc.scales[block_base + 1UL] : 1.0f;
                    accumulate_grid(acc, at, base, sc0);
                    accumulate_grid(acc, at + 2 * tile_cells, base * s.spectral, sc1);
                } else {
                    for (uint term = 0; term < nterms; ++term) {
                        float sc = FC_FIXED_POINT ? acc.scales[block_base + ulong(term)] : 1.0f;
                        accumulate_grid(acc, at, base * st.powers[term], sc);
                        at += 2 * tile_cells;
                    }
                }
            } else {
                float2 contribution = cmul(st.carried[r], cached_tap);
                if (FC_NTERMS == 1u) {
                    float sc = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
                    accumulate_grid(acc, at, contribution.x, sc);
                    accumulate_grid(acc, at + 1, contribution.y, sc);
                } else if (FC_NTERMS == 2u) {
                    float sc0 = FC_FIXED_POINT ? acc.scales[block_base] : 1.0f;
                    float sc1 = FC_FIXED_POINT ? acc.scales[block_base + 1UL] : 1.0f;
                    accumulate_grid(acc, at, contribution.x, sc0);
                    accumulate_grid(acc, at + 1, contribution.y, sc0);
                    float2 v1 = contribution * s.spectral;
                    accumulate_grid(acc, at + 2 * tile_cells, v1.x, sc1);
                    accumulate_grid(acc, at + 2 * tile_cells + 1, v1.y, sc1);
                } else {
                    for (uint term = 0; term < nterms; ++term) {
                        float sc = FC_FIXED_POINT ? acc.scales[block_base + ulong(term)] : 1.0f;
                        float2 value = contribution * st.powers[term];
                        accumulate_grid(acc, at, value.x, sc);
                        accumulate_grid(acc, at + 1, value.y, sc);
                        at += 2 * tile_cells;
                    }
                }
            }
        }
    }
}

static inline void spread_simd_from_state(Sample s, Table t,
                                          device const float *rows, device const float2 *dense,
                                          AccCtx acc, constant Params &p,
                                          uint lane, uint width,
                                          threadgroup const float2 *tg_rx, bool ramped,
                                          threadgroup const SimdSpreadState &st) {
    spread_simd_from_state_impl(s, t, rows, dense, acc, p, lane, width, tg_rx, ramped,
                                nullptr, false, st);
}

static inline void spread_single_values(Sample s, Table t, thread const float2 *values,
                                        device const float *weights, uint index,
                                        device const float *rows, device const float2 *dense,
                                        AccCtx acc, constant Params &p,
                                        SingleRamp ramp) {
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    float2 carried[MAX_ROUTES];
    uchar gpols_arr[MAX_ROUTES];
    uchar muellers[MAX_ROUTES];
    uint used = 0;
    for (uint r = 0; r < routes.count; ++r) {
        float2 sum = float2(0.0f);
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            if (((mask >> vpol) & 1u) != 0u && weights[index * p.npol + vpol] != 0.0f) {
                sum += values[vpol];
                any = true;
            }
        }
        if (any) {
            carried[used] = conj_val ? cconj(sum) : sum;
            gpols_arr[used] = routes.gpol[r];
            muellers[used] = routes.mueller[r];
            used += 1;
        }
    }
    if (used == 0u) {
        return;
    }
    uint gpols = eff_gpols(p);
    uint nterms = eff_term_count(p);
    float powers[MAX_TERMS];
    if (FC_NTERMS == 0u) {
        spectral_powers(s.spectral, nterms, powers);
    }
    uint sx = t.support.x;
    uint sy = support_y(t);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    int4 cb = tile_clip_bounds(s, sx, sy, p);
    int x0 = cb.x;
    int x1 = cb.y;
    int y0 = cb.z;
    int y1 = cb.w;
    if (y0 >= y1 || x0 >= x1) {
        return;
    }
    if (t.dense == 0u && sx <= 16u) {
        float rx[16];
        ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
        ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
        for (int ix = x0; ix < x1; ++ix) {
            rx[ix] = rows[ox_base + ulong(ix)];
        }
        if (p.weighted != 0u) {
            for (int iy = y0; iy < y1; ++iy) {
                float wy = rows[oy_base + ulong(iy)];
                ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
                for (int ix = x0; ix < x1; ++ix) {
                    float tap = rx[ix] * wy;
                    ulong cell = row_cell + ulong(ix);
                    for (uint r = 0; r < used; ++r) {
                        ulong block_base = ulong((s.plane * gpols + uint(gpols_arr[r])) * p.terms + p.term_base);
                        ulong at = 2 * (block_base * tile_cells + cell);
                        accumulate_terms_real(acc, at, block_base, tile_cells, carried[r].x * tap,
                                              s.spectral, nterms, powers);
                    }
                }
            }
        } else if (FC_FIXED_POINT && FC_NTERMS == 2u && FC_ILV28) {
            float sc0[MAX_ROUTES];
            float sc1[MAX_ROUTES];
            for (uint r = 0; r < used; ++r) {
                ulong bb = ulong(s.plane * 4u + uint(gpols_arr[r])) * 5UL;
                sc0[r] = acc.scales[bb];
                sc1[r] = acc.scales[bb + 1UL];
            }
            ulong plane_off = ulong(s.plane) * tile_cells;
            for (int iy = y0; iy < y1; ++iy) {
                float wy = rows[oy_base + ulong(iy)];
                ulong row_cell = plane_off + ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
                for (int ix = x0; ix < x1; ++ix) {
                    float tap = rx[ix] * wy;
                    ulong base_at = (row_cell + ulong(ix)) * 28UL;
                    for (uint r = 0; r < used; ++r) {
                        ulong at = base_at + ulong(gpols_arr[r]) * 7UL;
                        float2 v0 = carried[r] * tap;
                        float2 v1 = v0 * s.spectral;
                        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at, v0.x, sc0[r]);
                        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 1UL, v0.y, sc0[r]);
                        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 2UL, v1.x, sc1[r]);
                        accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 3UL, v1.y, sc1[r]);
                    }
                }
            }
        } else if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46) {
            ulong bb = ulong(s.plane * p.terms + p.term_base);
            float sc0 = acc.scales[bb];
            float sc1 = acc.scales[bb + 1UL];
            float sc2 = (FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u) ? acc.scales[bb + 2UL] : 0.0f;
            float sp2 = s.spectral * s.spectral;
            for (int iy = y0; iy < y1; ++iy) {
                float wy = rows[oy_base + ulong(iy)];
                ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
                for (int ix = x0; ix < x1; ++ix) {
                    float tap = rx[ix] * wy;
                    ulong cell = row_cell + ulong(ix);
                    float2 v = carried[0] * tap;
                    if (FC_NTERMS == 2u) {
                        accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell, v, s.spectral, sc0, sc1);
                    } else if (FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u) {
                        accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell, v, s.spectral, sp2, sc0, sc1, sc2);
                    }
                }
            }
        } else {
            for (int iy = y0; iy < y1; ++iy) {
                float wy = rows[oy_base + ulong(iy)];
                ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
                for (int ix = x0; ix < x1; ++ix) {
                    float tap = rx[ix] * wy;
                    ulong cell = row_cell + ulong(ix);
                    for (uint r = 0; r < used; ++r) {
                        ulong block_base = ulong((s.plane * gpols + uint(gpols_arr[r])) * p.terms + p.term_base);
                        ulong at = 2 * (block_base * tile_cells + cell);
                        accumulate_terms_complex(acc, at, block_base, tile_cells, carried[r] * tap,
                                                 s.spectral, nterms, powers);
                    }
                }
            }
        }
        return;
    }
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    int2 eff_lo = FC_TILED ? max(s.clip_low, int2(p.uv_clip_low)) : s.clip_low;
    int2 eff_hi = FC_TILED ? min(s.clip_high, int2(p.uv_clip_high)) : s.clip_high;
    float sc_i0 = 0.0f, sc_i1 = 0.0f, sc_i2 = 0.0f;
    if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46) {
        ulong bb = ulong(s.plane * p.terms + p.term_base);
        sc_i0 = acc.scales[bb];
        sc_i1 = acc.scales[bb + 1UL];
        if (FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u) {
            sc_i2 = acc.scales[bb + 2UL];
        }
    }
    for (uint iy = 0; iy < sy; ++iy) {
        int y = s.origin.y + int(iy);
        if (y >= eff_lo.y && y < eff_hi.y) {
            float2 cur = ramp.row;
            ulong row_cell = ulong(y) * ulong(p.tile_shape.x);
            for (uint ix = 0; ix < sx; ++ix) {
                int x = s.origin.x + int(ix);
                if (x >= eff_lo.x && x < eff_hi.x) {
                    ulong cell = row_cell + ulong(x);
                    if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46) {
                        float2 tap = tap_value_base(t, rows, dense, s, uint(muellers[0]), ix, iy, conjugate, reverse_taps);
                        if (FC_RAMPED && ramp.active) {
                            tap = cmul(tap, cur);
                        }
                        float2 contribution = cmul(carried[0], tap);
                        if (FC_NTERMS == 2u) {
                            accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell, contribution, s.spectral, sc_i0, sc_i1);
                        } else if (FC_NTERMS == 0u && p.term_base == 2u && p.term_count == 3u) {
                            accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell, contribution,
                                                s.spectral, s.spectral * s.spectral, sc_i0, sc_i1, sc_i2);
                        }
                    } else {
                        uint last_m = 0xffffffffu;
                        float2 cached_tap = float2(0.0f);
                        for (uint r = 0; r < used; ++r) {
                            uint m = uint(muellers[r]);
                            if (m != last_m) {
                                cached_tap = tap_value_base(t, rows, dense, s, m, ix, iy, conjugate, reverse_taps);
                                if (FC_RAMPED && ramp.active) {
                                    cached_tap = cmul(cached_tap, cur);
                                }
                                last_m = m;
                            }
                            float2 contribution = cmul(carried[r], cached_tap);
                            ulong block_base = ulong((s.plane * gpols + uint(gpols_arr[r])) * p.terms + p.term_base);
                            ulong at = 2 * (block_base * tile_cells + cell);
                            accumulate_terms_complex(acc, at, block_base, tile_cells, contribution,
                                                     s.spectral, nterms, powers);
                        }
                    }
                }
                if (FC_RAMPED && ramp.active) {
                    cur = cmul(cur, ramp.step_x);
                }
            }
        }
        if (FC_RAMPED && ramp.active) {
            ramp.row = cmul(ramp.row, ramp.step_y);
        }
    }
}

// Hoisted nterms sum before `cmul(tap, m_sum)` + per-Mueller tap caching.
static inline void gather_tap_ramped(Sample s, Table t, device const float *rows,
                                     device const float2 *dense, device const float2 *model,
                                     constant Params &p, constant RouteTable &routes,
                                     thread const ulong *bases, ulong grid_cells,
                                     uint ix, uint iy, ulong cell, bool conjugate,
                                     bool reverse_taps, bool apply_ramp, float2 ramp,
                                     thread float2 *sums) {
    uint nterms = eff_term_count(p);
    uint last_m = 0xffffffffu;
    float2 cached_tap = float2(0.0f);
    for (uint r = 0; r < routes.count; ++r) {
        uint m = uint(routes.mueller[r]);
        if (m != last_m) {
            cached_tap = tap_value_base(t, rows, dense, s, m, ix, iy, conjugate, reverse_taps);
            if (FC_RAMPED && apply_ramp) {
                cached_tap = cmul(cached_tap, ramp);
            }
            cached_tap = cconj(cached_tap);
            last_m = m;
        }
        ulong at = bases[r] + cell;
        float2 m_sum = model[at];
        if (FC_NTERMS == 2u) {
            m_sum += model[at + grid_cells] * s.spectral;
        } else if (FC_NTERMS == 0u && nterms > 1u) {
            float power = s.spectral;
            for (uint term = 1u; term < nterms; ++term) {
                at += grid_cells;
                m_sum += model[at] * power;
                power *= s.spectral;
            }
        }
        float2 gathered = cmul(cached_tap, m_sum);
        uchar mask = routes.vpols[r];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            if ((mask >> vpol) & 1u) {
                sums[vpol] += gathered;
            }
        }
    }
}

static inline void gather_simd(Sample s, Table t, device const float2 *inverse_norms, uint index,
                               device const float *rows, device const float2 *dense,
                               device const float2 *model, constant Params &p,
                               uint lane, uint width,
                               threadgroup const float2 *tg_rx, bool ramped,
                               thread float2 *predicted) {
    if ((s.flags & PREDICTS) == 0u) {
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            predicted[vpol] = float2(0.0f);
        }
        return;
    }
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    uint sx = t.support.x;
    uint sy = support_y(t);
    uint w_positive = (s.flags >> 1u) & 1u;
    int2 model_origin = s.origin + int2(p.tile_origin) - int2(p.model_origin);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    uint gpols = eff_gpols(p);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    bool conjugate = (s.flags & CONJUGATE_FORWARD) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    uint taps = sx * sy;
    if (sx != 0u && sy != 0u) {
        uint ix = lane % sx;
        uint iy = lane / sx;
        uint step_y = width / sx;
        uint step_x = width - step_y * sx;
        for (uint k = lane; k < taps; k += width) {
            ulong cell = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                         + ulong(model_origin.x + int(ix));
            float2 ramp = (FC_RAMPED && ramped) ? cmul(tg_rx[ix], tg_rx[sx + iy]) : float2(1.0f, 0.0f);
            gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                              ix, iy, cell, conjugate, reverse_taps, ramped, ramp, sums);
            ix += step_x;
            iy += step_y;
            if (ix >= sx) {
                ix -= sx;
                iy += 1u;
            }
        }
    }
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol]);
        if (conj_pred) {
            sum = cconj(sum);
        }
        predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
    }
}

static inline void gather_single(Sample s, Table t, device const float2 *inverse_norms, uint index,
                                 device const float *rows, device const float2 *dense,
                                 device const float2 *model, constant Params &p,
                                 SingleRamp ramp, thread float2 *predicted) {
    if ((s.flags & PREDICTS) == 0u) {
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            predicted[vpol] = float2(0.0f);
        }
        return;
    }
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    uint sx = t.support.x;
    uint sy = support_y(t);
    uint w_positive = (s.flags >> 1u) & 1u;
    int2 model_origin = s.origin + int2(p.tile_origin) - int2(p.model_origin);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    uint gpols = eff_gpols(p);
    uint nterms = eff_term_count(p);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
    if (t.dense == 0u && sx <= 16u) {
        float rx[16];
        ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
        ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
        for (uint ix = 0; ix < sx; ++ix) {
            rx[ix] = rows[ox_base + ulong(ix)];
        }
        float powers[MAX_TERMS];
        if (FC_NTERMS == 0u) {
            spectral_powers(s.spectral, nterms, powers);
        }
        for (uint iy = 0; iy < sy; ++iy) {
            float wy = rows[oy_base + ulong(iy)];
            ulong row = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                        + ulong(model_origin.x);
            for (uint ix = 0; ix < sx; ++ix) {
                float tap = rx[ix] * wy;
                ulong cell = row + ix;
                for (uint r = 0; r < routes.count; ++r) {
                    ulong at = bases[r] + cell;
                    float2 m_sum = model[at];
                    if (FC_NTERMS == 2u) {
                        m_sum += model[at + grid_cells] * s.spectral;
                    } else if (FC_NTERMS == 0u && nterms > 1u) {
                        for (uint term = 1u; term < nterms; ++term) {
                            at += grid_cells;
                            m_sum += model[at] * powers[term];
                        }
                    }
                    float2 gathered = m_sum * tap;
                    uchar mask = routes.vpols[r];
                    for (uint vpol = 0; vpol < p.npol; ++vpol) {
                        if ((mask >> vpol) & 1u) {
                            sums[vpol] += gathered;
                        }
                    }
                }
            }
        }
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            float2 sum = conj_pred ? cconj(sums[vpol]) : sums[vpol];
            predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
        }
        return;
    }
    bool conjugate = (s.flags & CONJUGATE_FORWARD) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    for (uint iy = 0; iy < sy; ++iy) {
        ulong row = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                    + ulong(model_origin.x);
        float2 cur = ramp.row;
        for (uint ix = 0; ix < sx; ++ix) {
            gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                              ix, iy, row + ix, conjugate, reverse_taps, ramp.active, cur, sums);
            if (FC_RAMPED && ramp.active) {
                cur = cmul(cur, ramp.step_x);
            }
        }
        if (FC_RAMPED && ramp.active) {
            ramp.row = cmul(ramp.row, ramp.step_y);
        }
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = conj_pred ? cconj(sums[vpol]) : sums[vpol];
        predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
    }
}

// With `p.stride` (coprime to `p.samples`), the k-th sample slot serves
// sample k * stride mod samples, optionally indirected through `order`
// within a W-plane support bucket (#716).
static inline uint sample_index(constant Params &p, device const uint *order, uint slot) {
    uint pos = (p.stride != 0u && slot < p.samples)
                   ? uint((ulong(slot) * ulong(p.stride)) % ulong(p.samples))
                   : slot;
    return p.use_order != 0u ? order[p.bucket_offset + pos] : (p.bucket_offset + pos);
}

static inline void load_spread_values(uint index, constant Params &p,
                                      device const float2 *values, device const float *weights,
                                      device const NativeSource *sources,
                                      device const float2 *native_model,
                                      thread float2 *spread_vals) {
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        spread_vals[vpol] = p.weighted != 0u ? float2(weights[index * p.npol + vpol], 0.0f)
                                             : values[index * p.npol + vpol];
    }
    if (p.native != 0u) {
        NativeSource source = sources[index];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            float2 model = float2(0.0f);
            for (uint point = 0; point < STENCIL; ++point) {
                uint cell = source.cells[point];
                if (cell != NO_CELL) {
                    model += native_model[ulong(cell) * p.npol + vpol] * source.factors[point];
                }
            }
            spread_vals[vpol] -= cmul(source.scale, model);
        }
    }
}

// Compute the single route's carried value on lane 0 when FC_SINGLE_ROUTE.
static inline void single_route_carried(Sample s, thread const float2 *values,
                                        device const float *weights, uint index,
                                        constant Params &p,
                                        thread float2 &carried0, thread uint &any0,
                                        thread uint &mueller0) {
    uint w_positive = s.flags & 1u;
    constant RouteTable &routes = p.adjoint[w_positive];
    carried0 = float2(0.0f);
    any0 = 0u;
    mueller0 = 0u;
    if (routes.count == 0u) {
        return;
    }
    uchar mask = routes.vpols[0];
    mueller0 = uint(routes.mueller[0]);
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        if (((mask >> vpol) & 1u) != 0u && weights[index * p.npol + vpol] != 0.0f) {
            carried0 += values[vpol];
            any0 = 1u;
        }
    }
    if (FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u)) {
        carried0 = cconj(carried0);
    }
}

kernel void spread(device const Sample *samples [[buffer(0)]],
                   device const float2 *values [[buffer(1)]],
                   device const float *weights [[buffer(2)]],
                   device const Table *tables [[buffer(3)]],
                   device const float *rows [[buffer(4)]],
                   device const float2 *dense [[buffer(5)]],
                   device atomic_float *grid [[buffer(6)]],
                   constant Params &p [[buffer(7)]],
                   device const NativeSource *sources [[buffer(8)]],
                   device const float2 *native_model [[buffer(9)]],
                   device const uint *order [[buffer(11)]],
                   device atomic_uint *grid_lo [[buffer(13)]],
                   device atomic_int *grid_hi [[buffer(14)]],
                   device const float *block_scales [[buffer(15)]],
                   device atomic_uint *overflow_flag [[buffer(16)]],
                   threadgroup float2 *tg_ramp [[threadgroup(0)]],
                   threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                   uint group [[threadgroup_position_in_grid]],
                   uint simdgroup [[simdgroup_index_in_threadgroup]],
                   uint simdgroups [[simdgroups_per_threadgroup]],
                   uint simd_lane [[thread_index_in_simdgroup]],
                   uint simd_width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = FC_RAMPED && fill_axis_ramp_entries(s, t, simd_lane, simd_width, tg_rx, reverse_taps);
    if (FC_SINGLE_ROUTE) {
        float2 carried0 = float2(0.0f);
        uint any0 = 0u;
        uint mueller0 = 0u;
        if (simd_lane == 0u) {
            float2 spread_vals[MAX_POLS];
            load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
            single_route_carried(s, spread_vals, weights, index, p, carried0, any0, mueller0);
        }
        carried0 = simd_broadcast(carried0, 0u);
        any0 = simd_broadcast(any0, 0u);
        mueller0 = simd_broadcast(mueller0, 0u);
        if (FC_RAMPED && ramped) {
            simdgroup_barrier(mem_flags::mem_threadgroup);
        }
        if (any0 != 0u) {
            spread_simd_single_route(s, t, rows, dense, acc, p,
                                     simd_lane, simd_width, tg_rx, ramped, carried0, mueller0);
        }
    } else {
        threadgroup SimdSpreadState *st = tg_state + simdgroup;
        if (simd_lane == 0u) {
            float2 spread_vals[MAX_POLS];
            load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
            build_spread_state(s, spread_vals, weights, index, p, *st);
        }
        simdgroup_barrier(mem_flags::mem_threadgroup);
        spread_simd_from_state(s, t, rows, dense, acc, p,
                               simd_lane, simd_width, tg_rx, ramped, *st);
    }
}

kernel void spread_single(device const Sample *samples [[buffer(0)]],
                          device const float2 *values [[buffer(1)]],
                          device const float *weights [[buffer(2)]],
                          device const Table *tables [[buffer(3)]],
                          device const float *rows [[buffer(4)]],
                          device const float2 *dense [[buffer(5)]],
                          device atomic_float *grid [[buffer(6)]],
                          constant Params &p [[buffer(7)]],
                          device const NativeSource *sources [[buffer(8)]],
                          device const float2 *native_model [[buffer(9)]],
                          device const uint *order [[buffer(11)]],
                          device atomic_uint *grid_lo [[buffer(13)]],
                          device atomic_int *grid_hi [[buffer(14)]],
                          device const float *block_scales [[buffer(15)]],
                          device atomic_uint *overflow_flag [[buffer(16)]],
                          uint position [[thread_position_in_grid]]) {
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    float2 spread_vals[MAX_POLS];
    load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
    Sample s = samples[index];
    Table t = tables[s.table];
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    SingleRamp ramp = init_single_ramp(s, t, reverse_taps);
    spread_single_values(s, t, spread_vals, weights, index, rows, dense, acc, p, ramp);
}

// Fused separable single-lane spread for initial Data + PSF passes.
kernel void spread_single_data_psf(device const Sample *samples [[buffer(0)]],
                                   device const float2 *values [[buffer(1)]],
                                   device const float *weights [[buffer(2)]],
                                   device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   device const float2 *dense [[buffer(5)]],
                                   device atomic_float *grid [[buffer(6)]],
                                   constant Params &p [[buffer(7)]],
                                   device const NativeSource *sources [[buffer(8)]],
                                   device const float2 *native_model [[buffer(9)]],
                                   device const uint *order [[buffer(11)]],
                                   device atomic_uint *grid_lo [[buffer(13)]],
                                   device atomic_int *grid_hi [[buffer(14)]],
                                   device const float *block_scales [[buffer(15)]],
                                   device atomic_uint *overflow_flag [[buffer(16)]],
                                   uint position [[thread_position_in_grid]]) {
    (void)dense;
    (void)sources;
    (void)native_model;
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    Table t = tables[s.table];
    uint sx = t.support.x;
    uint sy = support_y(t);
    int y0 = max(0, s.clip_low.y - s.origin.y);
    int y1 = min(int(sy), s.clip_high.y - s.origin.y);
    int x0 = max(0, s.clip_low.x - s.origin.x);
    int x1 = min(int(sx), s.clip_high.x - s.origin.x);
    if (t.dense != 0u || sx > 16u || y0 >= y1 || x0 >= x1) {
        return;
    }
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    float2 carried_data[MAX_ROUTES];
    float carried_psf[MAX_ROUTES];
    uchar gpols_arr[MAX_ROUTES];
    uint used = 0;
    for (uint r = 0; r < routes.count; ++r) {
        float2 data_sum = float2(0.0f);
        float psf_sum = 0.0f;
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            float weight = weights[index * p.npol + vpol];
            if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                data_sum += values[index * p.npol + vpol];
                psf_sum += weight;
                any = true;
            }
        }
        if (any) {
            carried_data[used] = conj_val ? cconj(data_sum) : data_sum;
            carried_psf[used] = psf_sum;
            gpols_arr[used] = routes.gpol[r];
            used += 1;
        }
    }
    if (used == 0u) {
        return;
    }
    uint gpols = eff_gpols(p);
    uint data_terms = eff_term_count(p);
    float powers[MAX_TERMS];
    spectral_powers(s.spectral, max(data_terms, p.psf_term_count), powers);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    float rx[16];
    ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
    ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
    for (int ix = x0; ix < x1; ++ix) {
        rx[ix] = rows[ox_base + ulong(ix)];
    }
    if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) {
        ulong pb = ulong(s.plane * p.terms);
        float sc0 = acc.scales[pb + ulong(p.term_base)];
        float sc1 = acc.scales[pb + ulong(p.term_base) + 1UL];
        float sc2 = acc.scales[pb + ulong(p.psf_term_base)];
        float sc3 = acc.scales[pb + ulong(p.psf_term_base) + 1UL];
        float sc4 = acc.scales[pb + ulong(p.psf_term_base) + 2UL];
        float sp = s.spectral;
        float sp2 = powers[2];
        for (int iy = y0; iy < y1; ++iy) {
            float wy = rows[oy_base + ulong(iy)];
            ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
            for (int ix = x0; ix < x1; ++ix) {
                float tap = rx[ix] * wy;
                ulong cell = row_cell + ulong(ix);
                accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell, carried_data[0] * tap, sp, sc0, sc1);
                accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell, float2(carried_psf[0] * tap, 0.0f),
                                    sp, sp2, sc2, sc3, sc4);
            }
        }
        return;
    }
    if (FC_FIXED_POINT && FC_ILV28) {
        float sc0[MAX_ROUTES], sc1[MAX_ROUTES], sc2[MAX_ROUTES], sc3[MAX_ROUTES], sc4[MAX_ROUTES];
        for (uint r = 0; r < used; ++r) {
            ulong pb = ulong(s.plane * 4u + uint(gpols_arr[r])) * 5UL;
            sc0[r] = acc.scales[pb];
            sc1[r] = acc.scales[pb + 1UL];
            sc2[r] = acc.scales[pb + 2UL];
            sc3[r] = acc.scales[pb + 3UL];
            sc4[r] = acc.scales[pb + 4UL];
        }
        ulong plane_off = ulong(s.plane) * tile_cells;
        float sp = s.spectral;
        float sp2 = powers[2];
        for (int iy = y0; iy < y1; ++iy) {
            float wy = rows[oy_base + ulong(iy)];
            ulong row_cell = plane_off + ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
            for (int ix = x0; ix < x1; ++ix) {
                float tap = rx[ix] * wy;
                ulong base_at = (row_cell + ulong(ix)) * 28UL;
                for (uint r = 0; r < used; ++r) {
                    ulong at = base_at + ulong(gpols_arr[r]) * 7UL;
                    float2 dv0 = carried_data[r] * tap;
                    float2 dv1 = dv0 * sp;
                    float pv0 = carried_psf[r] * tap;
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at, dv0.x, sc0[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 1UL, dv0.y, sc0[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 2UL, dv1.x, sc1[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 3UL, dv1.y, sc1[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 4UL, pv0, sc2[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 5UL, pv0 * sp, sc3[r]);
                    accumulate_fp(acc.lo, acc.hi, acc.overflow_flag, at + 6UL, pv0 * sp2, sc4[r]);
                }
            }
        }
        return;
    }
    for (int iy = y0; iy < y1; ++iy) {
        float wy = rows[oy_base + ulong(iy)];
        ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
        for (int ix = x0; ix < x1; ++ix) {
            float tap = rx[ix] * wy;
            ulong cell = row_cell + ulong(ix);
            for (uint r = 0; r < used; ++r) {
                ulong pol_base = ulong(s.plane * gpols + uint(gpols_arr[r])) * ulong(p.terms);
                ulong data_block = pol_base + ulong(p.term_base);
                ulong at = 2 * (data_block * tile_cells + cell);
                accumulate_terms_complex(acc, at, data_block, tile_cells, carried_data[r] * tap,
                                         s.spectral, data_terms, powers);
                float psf_base = carried_psf[r] * tap;
                ulong psf_block = pol_base + ulong(p.psf_term_base);
                ulong pat = 2 * (psf_block * tile_cells + cell);
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                    accumulate_grid(acc, pat, psf_base * powers[term], sc);
                    pat += 2 * tile_cells;
                }
            }
        }
    }
}

// Fused dense (or wide-separable) single-lane Data + PSF spread for small
// supports (taps <= 81), e.g., short-baseline wproject or compact mosaic/AW.
kernel void spread_single_dense_data_psf(device const Sample *samples [[buffer(0)]],
                                         device const float2 *values [[buffer(1)]],
                                         device const float *weights [[buffer(2)]],
                                         device const Table *tables [[buffer(3)]],
                                         device const float *rows [[buffer(4)]],
                                         device const float2 *dense [[buffer(5)]],
                                         device atomic_float *grid [[buffer(6)]],
                                         constant Params &p [[buffer(7)]],
                                         device const NativeSource *sources [[buffer(8)]],
                                         device const float2 *native_model [[buffer(9)]],
                                         device const uint *order [[buffer(11)]],
                                         device atomic_uint *grid_lo [[buffer(13)]],
                                         device atomic_int *grid_hi [[buffer(14)]],
                                         device const float *block_scales [[buffer(15)]],
                                         device atomic_uint *overflow_flag [[buffer(16)]],
                                         uint position [[thread_position_in_grid]]) {
    (void)sources;
    (void)native_model;
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    Table t = tables[s.table];
    uint sx = t.support.x;
    uint sy = support_y(t);
    int4 cb = tile_clip_bounds(s, sx, sy, p);
    int x0 = cb.x;
    int x1 = cb.y;
    int y0 = cb.z;
    int y1 = cb.w;
    if (y0 >= y1 || x0 >= x1) {
        return;
    }
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    float2 carried_data[MAX_ROUTES];
    float carried_psf[MAX_ROUTES];
    uchar gpols_arr[MAX_ROUTES];
    uchar muellers[MAX_ROUTES];
    uint used = 0;
    for (uint r = 0; r < routes.count; ++r) {
        float2 data_sum = float2(0.0f);
        float psf_sum = 0.0f;
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            float weight = weights[index * p.npol + vpol];
            if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                data_sum += values[index * p.npol + vpol];
                psf_sum += weight;
                any = true;
            }
        }
        if (any) {
            carried_data[used] = conj_val ? cconj(data_sum) : data_sum;
            carried_psf[used] = psf_sum;
            gpols_arr[used] = routes.gpol[r];
            muellers[used] = routes.mueller[r];
            used += 1;
        }
    }
    if (used == 0u) {
        return;
    }
    uint gpols = eff_gpols(p);
    uint data_terms = eff_term_count(p);
    float powers[MAX_TERMS];
    spectral_powers(s.spectral, max(data_terms, p.psf_term_count), powers);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    bool real_psf = (t.dense == 0u);
    SingleRamp ramp = init_single_ramp(s, t, reverse_taps);
    int2 eff_lo = FC_TILED ? max(s.clip_low, int2(p.uv_clip_low)) : s.clip_low;
    int2 eff_hi = FC_TILED ? min(s.clip_high, int2(p.uv_clip_high)) : s.clip_high;
    float sc0 = 0.0f, sc1 = 0.0f, sc2 = 0.0f, sc3 = 0.0f, sc4 = 0.0f;
    if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) {
        ulong pb = ulong(s.plane * p.terms);
        sc0 = acc.scales[pb + ulong(p.term_base)];
        sc1 = acc.scales[pb + ulong(p.term_base) + 1UL];
        sc2 = acc.scales[pb + ulong(p.psf_term_base)];
        sc3 = acc.scales[pb + ulong(p.psf_term_base) + 1UL];
        sc4 = acc.scales[pb + ulong(p.psf_term_base) + 2UL];
    }
    for (uint iy = 0; iy < sy; ++iy) {
        int y = s.origin.y + int(iy);
        if (y >= eff_lo.y && y < eff_hi.y) {
            float2 cur = ramp.row;
            ulong row_cell = ulong(y) * ulong(p.tile_shape.x);
            for (uint ix = 0; ix < sx; ++ix) {
                int x = s.origin.x + int(ix);
                if (x >= eff_lo.x && x < eff_hi.x) {
                    ulong cell = row_cell + ulong(x);
                    if (FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) {
                        float2 tap = tap_value_base(t, rows, dense, s, uint(muellers[0]), ix, iy, conjugate, reverse_taps);
                        if (FC_RAMPED && ramp.active) {
                            tap = cmul(tap, cur);
                        }
                        accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell,
                                             cmul(carried_data[0], tap), s.spectral, sc0, sc1);
                        float2 pv = real_psf ? float2(carried_psf[0] * tap.x, 0.0f) : (tap * carried_psf[0]);
                        accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell,
                                            pv, s.spectral, powers[2], sc2, sc3, sc4);
                        if (FC_RAMPED && ramp.active) {
                            cur = cmul(cur, ramp.step_x);
                        }
                        continue;
                    }
                    uint last_m = 0xffffffffu;
                    float2 cached_tap = float2(0.0f);
                    for (uint r = 0; r < used; ++r) {
                        uint m = uint(muellers[r]);
                        if (m != last_m) {
                            cached_tap = tap_value_base(t, rows, dense, s, m, ix, iy, conjugate, reverse_taps);
                            if (FC_RAMPED && ramp.active) {
                                cached_tap = cmul(cached_tap, cur);
                            }
                            last_m = m;
                        }
                        ulong pol_base = ulong(s.plane * gpols + uint(gpols_arr[r])) * ulong(p.terms);
                        ulong data_block = pol_base + ulong(p.term_base);
                        ulong at = 2 * (data_block * tile_cells + cell);
                        accumulate_terms_complex(acc, at, data_block, tile_cells,
                                                 cmul(carried_data[r], cached_tap),
                                                 s.spectral, data_terms, powers);
                        ulong psf_block = pol_base + ulong(p.psf_term_base);
                        ulong pat = 2 * (psf_block * tile_cells + cell);
                        if (real_psf) {
                            float psf_base = carried_psf[r] * cached_tap.x;
                            for (uint term = 0; term < p.psf_term_count; ++term) {
                                float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                                accumulate_grid(acc, pat, psf_base * powers[term], sc);
                                pat += 2 * tile_cells;
                            }
                        } else {
                            float2 psf_contrib = cached_tap * carried_psf[r];
                            for (uint term = 0; term < p.psf_term_count; ++term) {
                                float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                                float2 pv = psf_contrib * powers[term];
                                accumulate_grid(acc, pat, pv.x, sc);
                                accumulate_grid(acc, pat + 1, pv.y, sc);
                                pat += 2 * tile_cells;
                            }
                        }
                    }
                }
                if (FC_RAMPED && ramp.active) {
                    cur = cmul(cur, ramp.step_x);
                }
            }
        }
        if (FC_RAMPED && ramp.active) {
            ramp.row = cmul(ramp.row, ramp.step_y);
        }
    }
}

// Fused SIMD-group Data + PSF spread for large supports (wproject/mosaic/AW).
kernel void spread_simd_data_psf(device const Sample *samples [[buffer(0)]],
                                 device const float2 *values [[buffer(1)]],
                                 device const float *weights [[buffer(2)]],
                                 device const Table *tables [[buffer(3)]],
                                 device const float *rows [[buffer(4)]],
                                 device const float2 *dense [[buffer(5)]],
                                 device atomic_float *grid [[buffer(6)]],
                                 constant Params &p [[buffer(7)]],
                                 device const NativeSource *sources [[buffer(8)]],
                                 device const float2 *native_model [[buffer(9)]],
                                 device const uint *order [[buffer(11)]],
                                 device atomic_uint *grid_lo [[buffer(13)]],
                                 device atomic_int *grid_hi [[buffer(14)]],
                                 device const float *block_scales [[buffer(15)]],
                                 device atomic_uint *overflow_flag [[buffer(16)]],
                                 threadgroup float2 *tg_ramp [[threadgroup(0)]],
                                 threadgroup SimdSpreadDataPsfState *tg_state [[threadgroup(1)]],
                                 uint group [[threadgroup_position_in_grid]],
                                 uint simdgroup [[simdgroup_index_in_threadgroup]],
                                 uint simdgroups [[simdgroups_per_threadgroup]],
                                 uint simd_lane [[thread_index_in_simdgroup]],
                                 uint simd_width [[threads_per_simdgroup]]) {
    (void)sources;
    (void)native_model;
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    uint sx = t.support.x;
    uint sy = support_y(t);
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = FC_RAMPED && fill_axis_ramp_entries(s, t, simd_lane, simd_width, tg_rx, reverse_taps);

    int4 cb = tile_clip_bounds(s, sx, sy, p);
    uint taps = sx * sy;
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    uint data_terms = eff_term_count(p);
    bool real_psf = (t.dense == 0u);

    if (FC_SINGLE_ROUTE) {
        float2 data0 = float2(0.0f);
        float psf0 = 0.0f;
        uint any0 = 0u;
        uint mueller0 = 0u;
        if (simd_lane == 0u) {
            uint w_positive = s.flags & 1u;
            constant RouteTable &routes = p.adjoint[w_positive];
            if (routes.count > 0u) {
                uchar mask = routes.vpols[0];
                mueller0 = uint(routes.mueller[0]);
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    float weight = weights[index * p.npol + vpol];
                    if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                        data0 += values[index * p.npol + vpol];
                        psf0 += weight;
                        any0 = 1u;
                    }
                }
                if (FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u)) {
                    data0 = cconj(data0);
                }
            }
        }
        data0 = simd_broadcast(data0, 0u);
        psf0 = simd_broadcast(psf0, 0u);
        any0 = simd_broadcast(any0, 0u);
        mueller0 = simd_broadcast(mueller0, 0u);
        if (FC_RAMPED && ramped) {
            simdgroup_barrier(mem_flags::mem_threadgroup);
        }
        if (any0 == 0u || sx == 0u || sy == 0u || cb.x >= cb.y || cb.z >= cb.w) {
            return;
        }
        float powers[MAX_TERMS];
        spectral_powers(s.spectral, max(data_terms, p.psf_term_count), powers);
        ulong pol_base = ulong(s.plane) * ulong(p.terms);
        ulong data_block = pol_base + ulong(p.term_base);
        ulong psf_block = pol_base + ulong(p.psf_term_base);
        float sc0 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u) ? acc.scales[data_block] : 0.0f;
        float sc1 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u) ? acc.scales[data_block + 1UL] : 0.0f;
        float sc2 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) ? acc.scales[psf_block] : 0.0f;
        float sc3 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) ? acc.scales[psf_block + 1UL] : 0.0f;
        float sc4 = (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) ? acc.scales[psf_block + 2UL] : 0.0f;
        uint cw = FC_TILED ? uint(cb.y - cb.x) : sx;
        uint ch = FC_TILED ? uint(cb.w - cb.z) : sy;
        uint ox_min = FC_TILED ? uint(cb.x) : 0u;
        uint oy_min = FC_TILED ? uint(cb.z) : 0u;
        uint ctaps = cw * ch;
        uint lx = simd_lane % cw;
        uint ly = simd_lane / cw;
        uint step_y = simd_width / cw;
        uint step_x = simd_width - step_y * cw;
        for (uint k = simd_lane; k < ctaps; k += simd_width) {
            uint cur_ix = ox_min + lx;
            uint cur_iy = oy_min + ly;
            lx += step_x;
            ly += step_y;
            if (lx >= cw) {
                lx -= cw;
                ly += 1u;
            }
            if (!FC_TILED && (int(cur_ix) < cb.x || int(cur_ix) >= cb.y || int(cur_iy) < cb.z || int(cur_iy) >= cb.w)) {
                continue;
            }
            ulong cell = FC_UINT_ADDR
                             ? ulong(uint(s.origin.y + int(cur_iy)) * p.tile_shape.x + uint(s.origin.x + int(cur_ix)))
                             : (ulong(s.origin.y + int(cur_iy)) * ulong(p.tile_shape.x) + ulong(s.origin.x + int(cur_ix)));
            float2 tap = tap_value_base(t, rows, dense, s, mueller0, cur_ix, cur_iy, conjugate, reverse_taps);
            if (FC_RAMPED && ramped) {
                tap = cmul(tap, cmul(tg_rx[cur_ix], tg_rx[sx + cur_iy]));
            }
            if (FC_FIXED_POINT && FC_ILV46 && FC_NTERMS == 2u && p.psf_term_count == 3u) {
                accumulate_ilv4_data(acc, p, s.plane, tile_cells, cell, cmul(data0, tap), s.spectral, sc0, sc1);
                float2 pv = real_psf ? float2(psf0 * tap.x, 0.0f) : (tap * psf0);
                accumulate_ilv6_psf(acc, p, s.plane, tile_cells, cell, pv, s.spectral, powers[2], sc2, sc3, sc4);
                continue;
            }
            ulong at = 2 * (data_block * tile_cells + cell);
            accumulate_terms_complex(acc, at, data_block, tile_cells, cmul(data0, tap),
                                     s.spectral, data_terms, powers);
            ulong pat = 2 * (psf_block * tile_cells + cell);
            if (real_psf) {
                float psf_base = psf0 * tap.x;
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                    accumulate_grid(acc, pat, psf_base * powers[term], sc);
                    pat += 2 * tile_cells;
                }
            } else {
                float2 psf_contrib = tap * psf0;
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                    float2 pv = psf_contrib * powers[term];
                    accumulate_grid(acc, pat, pv.x, sc);
                    accumulate_grid(acc, pat + 1, pv.y, sc);
                    pat += 2 * tile_cells;
                }
            }
        }
        return;
    }

    threadgroup SimdSpreadDataPsfState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        uint w_positive = s.flags & 1u;
        bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
        constant RouteTable &routes = p.adjoint[w_positive];
        uint used = 0;
        for (uint r = 0; r < routes.count; ++r) {
            float2 data_sum = float2(0.0f);
            float psf_sum = 0.0f;
            bool any = false;
            uchar mask = routes.vpols[r];
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                float weight = weights[index * p.npol + vpol];
                if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                    data_sum += values[index * p.npol + vpol];
                    psf_sum += weight;
                    any = true;
                }
            }
            if (any) {
                st->carried_data[used] = conj_val ? cconj(data_sum) : data_sum;
                st->carried_psf[used] = psf_sum;
                st->gpol[used] = routes.gpol[r];
                st->mueller[used] = routes.mueller[r];
                used += 1;
            }
        }
        st->used = used;
        uint max_t = max(data_terms, p.psf_term_count);
        float power = 1.0f;
        for (uint term = 0; term < max_t; ++term) {
            st->powers[term] = power;
            power *= s.spectral;
        }
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    uint used = st->used;
    if (used == 0u || sx == 0u || sy == 0u || cb.x >= cb.y || cb.z >= cb.w) {
        return;
    }
    uint gpols = eff_gpols(p);
    uint cw = FC_TILED ? uint(cb.y - cb.x) : sx;
    uint ch = FC_TILED ? uint(cb.w - cb.z) : sy;
    uint ox_min = FC_TILED ? uint(cb.x) : 0u;
    uint oy_min = FC_TILED ? uint(cb.z) : 0u;
    uint ctaps = cw * ch;
    uint lx = simd_lane % cw;
    uint ly = simd_lane / cw;
    uint step_y = simd_width / cw;
    uint step_x = simd_width - step_y * cw;
    for (uint k = simd_lane; k < ctaps; k += simd_width) {
        uint cur_ix = ox_min + lx;
        uint cur_iy = oy_min + ly;
        lx += step_x;
        ly += step_y;
        if (lx >= cw) {
            lx -= cw;
            ly += 1u;
        }
        if (!FC_TILED && (int(cur_ix) < cb.x || int(cur_ix) >= cb.y || int(cur_iy) < cb.z || int(cur_iy) >= cb.w)) {
            continue;
        }
        (void)taps;
        ulong cell = ulong(s.origin.y + int(cur_iy)) * ulong(p.tile_shape.x) + ulong(s.origin.x + int(cur_ix));
        float2 ramp = (FC_RAMPED && ramped) ? cmul(tg_rx[cur_ix], tg_rx[sx + cur_iy]) : float2(1.0f, 0.0f);
        uint last_m = 0xffffffffu;
        float2 cached_tap = float2(0.0f);
        for (uint r = 0; r < used; ++r) {
            uint m = uint(st->mueller[r]);
            if (m != last_m) {
                cached_tap = tap_value_base(t, rows, dense, s, m, cur_ix, cur_iy, conjugate, reverse_taps);
                if (FC_RAMPED && ramped) {
                    cached_tap = cmul(cached_tap, ramp);
                }
                last_m = m;
            }
            ulong pol_base = ulong(s.plane * gpols + uint(st->gpol[r])) * ulong(p.terms);
            ulong data_block = pol_base + ulong(p.term_base);
            float2 data_contrib = cmul(st->carried_data[r], cached_tap);
            ulong at = 2 * (data_block * tile_cells + cell);
            for (uint term = 0; term < data_terms; ++term) {
                float sc = FC_FIXED_POINT ? acc.scales[data_block + ulong(term)] : 1.0f;
                float2 dv = data_contrib * st->powers[term];
                accumulate_grid(acc, at, dv.x, sc);
                accumulate_grid(acc, at + 1, dv.y, sc);
                at += 2 * tile_cells;
            }
            ulong psf_block = pol_base + ulong(p.psf_term_base);
            ulong pat = 2 * (psf_block * tile_cells + cell);
            if (real_psf) {
                float psf_base = st->carried_psf[r] * cached_tap.x;
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                    accumulate_grid(acc, pat, psf_base * st->powers[term], sc);
                    pat += 2 * tile_cells;
                }
            } else {
                float2 psf_contrib = cached_tap * st->carried_psf[r];
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    float sc = FC_FIXED_POINT ? acc.scales[psf_block + ulong(term)] : 1.0f;
                    float2 pv = psf_contrib * st->powers[term];
                    accumulate_grid(acc, pat, pv.x, sc);
                    accumulate_grid(acc, pat + 1, pv.y, sc);
                    pat += 2 * tile_cells;
                }
            }
        }
    }
}

// One thread per native term: the model at its cell from the batch's
// predictions, written, or added for a later image domain.
kernel void native_model(device const NativeTerm *terms [[buffer(0)]],
                         constant Params &p [[buffer(7)]],
                         device const float2 *predicted [[buffer(8)]],
                         device float2 *model [[buffer(9)]],
                         uint index [[thread_position_in_grid]]) {
    if (index >= p.samples) {
        return;
    }
    NativeTerm t = terms[index];
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 m = float2(0.0f);
        if (((t.flags >> vpol) & 1u) == 0u) {
            for (uint point = 0; point < STENCIL; ++point) {
                if (t.points[point] != NO_CELL) {
                    m += predicted[ulong(t.points[point]) * p.npol + vpol] * t.factors[point];
                }
            }
        }
        ulong at = ulong(t.cell) * p.npol + vpol;
        model[at] = p.add != 0u ? model[at] + m : m;
    }
}

static inline void write_prediction(constant Params &p, uint index,
                                    device const float2 *phasors,
                                    thread const float2 *result,
                                    device float2 *predicted) {
    if (p.native != 0u) {
        ulong at = ulong(p.batch_offset + index) * p.npol;
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            predicted[at + vpol] = cmul(result[vpol], phasors[index]);
        }
    } else {
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            predicted[index * p.npol + vpol] = result[vpol];
        }
    }
}

kernel void predict(device const Sample *samples [[buffer(0)]],
                    device const float2 *inverse_norms [[buffer(1)]],
                    device const float2 *phasors [[buffer(2)]],
                    device const Table *tables [[buffer(3)]],
                    device const float *rows [[buffer(4)]],
                    device const float2 *dense [[buffer(5)]],
                    device const float2 *model [[buffer(6)]],
                    device float2 *predicted [[buffer(8)]],
                    device const uint *order [[buffer(11)]],
                    constant Params &p [[buffer(7)]],
                    threadgroup float2 *tg_ramp [[threadgroup(0)]],
                    uint group [[threadgroup_position_in_grid]],
                    uint simdgroup [[simdgroup_index_in_threadgroup]],
                    uint simdgroups [[simdgroups_per_threadgroup]],
                    uint simd_lane [[thread_index_in_simdgroup]],
                    uint simd_width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    if ((s.flags & PREDICTS) == 0u) {
        if (simd_lane == 0u) {
            float2 zeros[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
            write_prediction(p, index, phasors, zeros, predicted);
        }
        return;
    }
    Table t = tables[s.table];
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = FC_RAMPED && fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, reverse_taps);
    float2 result[MAX_POLS];
    gather_simd(s, t, inverse_norms, index, rows, dense, model, p,
                simd_lane, simd_width, tg_rx, ramped, result);
    if (simd_lane == 0u) {
        write_prediction(p, index, phasors, result, predicted);
    }
}

kernel void predict_single(device const Sample *samples [[buffer(0)]],
                           device const float2 *inverse_norms [[buffer(1)]],
                           device const float2 *phasors [[buffer(2)]],
                           device const Table *tables [[buffer(3)]],
                           device const float *rows [[buffer(4)]],
                           device const float2 *dense [[buffer(5)]],
                           device const float2 *model [[buffer(6)]],
                           device float2 *predicted [[buffer(8)]],
                           device const uint *order [[buffer(11)]],
                           constant Params &p [[buffer(7)]],
                           uint position [[thread_position_in_grid]]) {
    if (position >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    if ((s.flags & PREDICTS) == 0u) {
        float2 zeros[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
        write_prediction(p, index, phasors, zeros, predicted);
        return;
    }
    Table t = tables[s.table];
    bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    SingleRamp ramp = init_single_ramp(s, t, reverse_taps);
    float2 result[MAX_POLS];
    gather_single(s, t, inverse_norms, index, rows, dense, model, p, ramp, result);
    write_prediction(p, index, phasors, result, predicted);
}

// A fused residual can gather a different support around the same uv
// anchor, and when adjoint/model differ in half-plane symmetry the anchor
// reflects across `grid_shape`.
static inline Sample prediction_sample(Sample s, Table grid, Table forward, constant Params &p) {
    if (FC_HALF_PLANE && ((s.flags & REFLECT_PREDICTION_ANCHOR) != 0u)) {
        int2 anchor = s.origin + int2(grid.support) / 2 + int2(p.tile_origin);
        int2 reflected = int2(p.grid_shape) - anchor;
        s.origin = reflected - int2(forward.support) / 2 - int2(p.tile_origin);
    } else {
        s.origin += int2(grid.support) / 2 - int2(forward.support) / 2;
    }
    s.fine = s.prediction_fine;
    return s;
}

// Return true when a residual SIMD dispatch can safely cache adjoint CF taps
// (with ramp multiplied in when active) across `gather_simd -> spread`.
static inline bool can_cache_residual_tap(Sample s, Table t, constant Params &p,
                                          bool rev_fwd, bool rev_adj, bool ramped) {
    if (!FC_CACHE_TAP) {
        return false;
    }
    uint w_fwd = (s.flags >> 1u) & 1u;
    uint w_adj = s.flags & 1u;
    bool conj_fwd = (s.flags & CONJUGATE_FORWARD) != 0u;
    bool conj_adj = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool route_ok = FC_SINGLE_ROUTE
                        ? (p.forward[w_fwd].count == 1u && p.adjoint[w_adj].count == 1u
                           && p.forward[w_fwd].mueller[0] == p.adjoint[w_adj].mueller[0])
                        : (t.mueller_planes == 1u);
    return (t.dense != 0u)
        && ((s.flags & PREDICTS) != 0u)
        && (s.table == s.prediction_table)
        && (s.fine.x == s.prediction_fine.x)
        && (s.fine.y == s.prediction_fine.y)
        && (rev_fwd == rev_adj)
        && ((!(FC_RAMPED && ramped)) || (conj_fwd == conj_adj))
        && route_ok
        && (t.support.x * t.support.y <= p.tap_cache_stride);
}

// Forward SIMD gather that populates `tg_tap[k]` with the adjoint-ready
// (optionally ramped) CF tap so the following spread skips the 2nd CF read.
static inline void gather_simd_cache(Sample s_fwd, Sample s_adj, Table t,
                                     device const float2 *inverse_norms, uint index,
                                     device const float *rows, device const float2 *dense,
                                     device const float2 *model, constant Params &p,
                                     uint lane, uint width,
                                     threadgroup const float2 *tg_rx, bool ramped,
                                     threadgroup float2 *tg_tap,
                                     thread float2 *predicted) {
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    uint sx = t.support.x;
    uint sy = support_y(t);
    uint w_fwd = (s_fwd.flags >> 1u) & 1u;
    int2 model_origin = s_fwd.origin + int2(p.tile_origin) - int2(p.model_origin);
    constant RouteTable &routes = p.forward[w_fwd];
    ulong grid_cells = FC_UINT_ADDR ? ulong(p.model_shape.x * p.model_shape.y)
                                    : (ulong(p.model_shape.x) * ulong(p.model_shape.y));
    uint gpols = eff_gpols(p);
    uint nterms = eff_term_count(p);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s_fwd.model_plane * gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    bool conj_fwd = (s_fwd.flags & CONJUGATE_FORWARD) != 0u;
    bool conj_adj = (s_adj.flags & CONJUGATE_ADJOINT) != 0u;
    bool rev_adj = FC_HALF_PLANE && ((s_adj.flags & REVERSE_TAPS_ADJOINT) != 0u);
    bool same_conj = (conj_fwd == conj_adj);
    uint m_shared = FC_SINGLE_ROUTE ? uint(routes.mueller[0]) : 0u;
    uint taps = sx * sy;
    if (sx != 0u && sy != 0u) {
        uint ix = lane % sx;
        uint iy = lane / sx;
        uint step_y = width / sx;
        uint step_x = width - step_y * sx;
        for (uint k = lane; k < taps; k += width) {
            float2 adj_tap = tap_value_base(t, rows, dense, s_adj, m_shared, ix, iy, conj_adj, rev_adj);
            if (FC_RAMPED && ramped) {
                adj_tap = cmul(adj_tap, cmul(tg_rx[ix], tg_rx[sx + iy]));
            }
            tg_tap[k] = adj_tap;
            float2 fwd_tap = same_conj ? cconj(adj_tap) : adj_tap;
            ulong cell = FC_UINT_ADDR
                             ? ulong(uint(model_origin.y + int(iy)) * p.model_shape.x + uint(model_origin.x + int(ix)))
                             : (ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x) + ulong(model_origin.x + int(ix)));
            for (uint r = 0; r < routes.count; ++r) {
                ulong at = bases[r] + cell;
                float2 m_sum = model[at];
                if (FC_NTERMS == 2u) {
                    m_sum += model[at + grid_cells] * s_fwd.spectral;
                } else if (FC_NTERMS == 0u && nterms > 1u) {
                    float power = s_fwd.spectral;
                    for (uint term = 1u; term < nterms; ++term) {
                        at += grid_cells;
                        m_sum += model[at] * power;
                        power *= s_fwd.spectral;
                    }
                }
                float2 gathered = cmul(fwd_tap, m_sum);
                uchar mask = routes.vpols[r];
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    if ((mask >> vpol) & 1u) {
                        sums[vpol] += gathered;
                    }
                }
            }
            ix += step_x;
            iy += step_y;
            if (ix >= sx) {
                ix -= sx;
                iy += 1u;
            }
        }
    }
    bool conj_pred = FC_HALF_PLANE && ((s_fwd.flags & CONJUGATE_PREDICTED) != 0u);
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol]);
        if (conj_pred) {
            sum = cconj(sum);
        }
        predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
    }
}

kernel void residual(device const Sample *samples [[buffer(0)]],
                     device const float2 *values [[buffer(1)]],
                     device const float *weights [[buffer(2)]],
                     device const Table *tables [[buffer(3)]],
                     device const float *rows [[buffer(4)]],
                     device const float2 *dense [[buffer(5)]],
                     device atomic_float *grid [[buffer(6)]],
                     constant Params &p [[buffer(7)]],
                     device float2 *residuals [[buffer(8)]],
                     device const float2 *model [[buffer(9)]],
                     device const float2 *inverse_norms [[buffer(10)]],
                     device const uint *order [[buffer(11)]],
                     device atomic_uint *grid_lo [[buffer(13)]],
                     device atomic_int *grid_hi [[buffer(14)]],
                     device const float *block_scales [[buffer(15)]],
                     device atomic_uint *overflow_flag [[buffer(16)]],
                     threadgroup float2 *tg_ramp [[threadgroup(0)]],
                     threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                     threadgroup float2 *tg_tap_base [[threadgroup(2)]],
                     uint group [[threadgroup_position_in_grid]],
                     uint simdgroup [[simdgroup_index_in_threadgroup]],
                     uint simdgroups [[simdgroups_per_threadgroup]],
                     uint simd_lane [[thread_index_in_simdgroup]],
                     uint simd_width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    bool rev_fwd = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = FC_RAMPED && fill_axis_ramp(prediction, forward, simd_lane, simd_width, tg_rx, rev_fwd);
    bool use_cache = can_cache_residual_tap(s, t, p, rev_fwd, rev_adj, ramped);
    threadgroup float2 *tg_tap = FC_CACHE_TAP ? (tg_tap_base + simdgroup * p.tap_cache_stride) : nullptr;
    float2 res[MAX_POLS];
    if (FC_CACHE_TAP && use_cache) {
        gather_simd_cache(prediction, s, t, inverse_norms, index, rows, dense, model, p,
                          simd_lane, simd_width, tg_rx, ramped, tg_tap, res);
    } else {
        gather_simd(prediction, forward, inverse_norms, index, rows, dense, model, p,
                    simd_lane, simd_width, tg_rx, ramped, res);
    }
    if (FC_SINGLE_ROUTE) {
        float2 carried0 = float2(0.0f);
        uint any0 = 0u;
        uint mueller0 = 0u;
        if (simd_lane == 0u) {
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                res[vpol] = values[index * p.npol + vpol] - res[vpol] * weights[index * p.npol + vpol];
            }
            if (p.write_residual != 0u) {
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    residuals[index * p.npol + vpol] = res[vpol];
                }
            }
            single_route_carried(s, res, weights, index, p, carried0, any0, mueller0);
        }
        carried0 = simd_broadcast(carried0, 0u);
        any0 = simd_broadcast(any0, 0u);
        mueller0 = simd_broadcast(mueller0, 0u);
        if (FC_RAMPED && ramped && !(FC_CACHE_TAP && use_cache)
            && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        if (any0 != 0u) {
            spread_simd_single_route_impl(s, t, rows, dense, acc, p, simd_lane, simd_width,
                                          tg_rx, ramped, tg_tap, use_cache, carried0, mueller0);
        }
    } else {
        threadgroup SimdSpreadState *st = tg_state + simdgroup;
        if (simd_lane == 0u) {
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                res[vpol] = values[index * p.npol + vpol] - res[vpol] * weights[index * p.npol + vpol];
            }
            if (p.write_residual != 0u) {
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    residuals[index * p.npol + vpol] = res[vpol];
                }
            }
            build_spread_state(s, res, weights, index, p, *st);
        }
        simdgroup_barrier(mem_flags::mem_threadgroup);
        if (FC_RAMPED && ramped && !(FC_CACHE_TAP && use_cache)
            && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        spread_simd_from_state_impl(s, t, rows, dense, acc, p, simd_lane, simd_width,
                                    tg_rx, ramped, tg_tap, use_cache, *st);
    }
}

kernel void residual_single(device const Sample *samples [[buffer(0)]],
                            device const float2 *values [[buffer(1)]],
                            device const float *weights [[buffer(2)]],
                            device const Table *tables [[buffer(3)]],
                            device const float *rows [[buffer(4)]],
                            device const float2 *dense [[buffer(5)]],
                            device atomic_float *grid [[buffer(6)]],
                            constant Params &p [[buffer(7)]],
                            device float2 *residuals [[buffer(8)]],
                            device const float2 *model [[buffer(9)]],
                            device const float2 *inverse_norms [[buffer(10)]],
                            device const uint *order [[buffer(11)]],
                            device atomic_uint *grid_lo [[buffer(13)]],
                            device atomic_int *grid_hi [[buffer(14)]],
                            device const float *block_scales [[buffer(15)]],
                            device atomic_uint *overflow_flag [[buffer(16)]],
                            uint position [[thread_position_in_grid]]) {
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    bool rev_fwd = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    SingleRamp ramp = init_single_ramp(prediction, forward, rev_fwd);
    float2 res[MAX_POLS];
    gather_single(prediction, forward, inverse_norms, index, rows, dense, model, p, ramp, res);
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        res[vpol] = values[index * p.npol + vpol] - res[vpol] * weights[index * p.npol + vpol];
    }
    if (p.write_residual != 0u) {
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            residuals[index * p.npol + vpol] = res[vpol];
        }
    }
    if (FC_RAMPED && ramp.active && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
        ramp = init_single_ramp(s, t, rev_adj);
    }
    spread_single_values(s, t, res, weights, index, rows, dense, acc, p, ramp);
}

// Under `FC_TILED`, ensure each sample writes `native_out` from exactly one
// tile: the tile owning the top-left corner of its clipped adjoint footprint,
// or tile `(0, 0)` when the adjoint footprint is empty.
static inline bool owns_native_output(Sample s, Table t, constant Params &p) {
    if (!FC_TILED) {
        return true;
    }
    int ax0 = max(s.clip_low.x, s.origin.x);
    int ay0 = max(s.clip_low.y, s.origin.y);
    int ax1 = min(s.clip_high.x, s.origin.x + int(t.support.x));
    int ay1 = min(s.clip_high.y, s.origin.y + int(support_y(t)));
    if (ax0 >= ax1 || ay0 >= ay1) {
        return p.uv_clip_low.x == 0u && p.uv_clip_low.y == 0u;
    }
    return ax0 >= int(p.uv_clip_low.x) && ax0 < int(p.uv_clip_high.x)
        && ay0 >= int(p.uv_clip_low.y) && ay0 < int(p.uv_clip_high.y);
}

// Single-pass `predict_and_grid_residual` (SIMD-group): gathers `P_shifted`,
// writes `P_shifted * e^{-iφ}` to `native_out` (even for zero-weight unflagged
// samples when `cell != NO_CELL`), and spreads `values - P_shifted * weights`.
kernel void predict_and_grid_residual(device const Sample *samples [[buffer(0)]],
                                      device const float2 *values [[buffer(1)]],
                                      device const float *weights [[buffer(2)]],
                                      device const Table *tables [[buffer(3)]],
                                      device const float *rows [[buffer(4)]],
                                      device const float2 *dense [[buffer(5)]],
                                      device atomic_float *grid [[buffer(6)]],
                                      constant Params &p [[buffer(7)]],
                                      device const PredictOutRecord *pred_out [[buffer(8)]],
                                      device const float2 *model [[buffer(9)]],
                                      device const float2 *inverse_norms [[buffer(10)]],
                                      device const uint *order [[buffer(11)]],
                                      device float2 *native_out [[buffer(12)]],
                                      device atomic_uint *grid_lo [[buffer(13)]],
                                      device atomic_int *grid_hi [[buffer(14)]],
                                      device const float *block_scales [[buffer(15)]],
                                      device atomic_uint *overflow_flag [[buffer(16)]],
                                      threadgroup float2 *tg_ramp [[threadgroup(0)]],
                                      threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                                      threadgroup float2 *tg_tap_base [[threadgroup(2)]],
                                      uint group [[threadgroup_position_in_grid]],
                                      uint simdgroup [[simdgroup_index_in_threadgroup]],
                                      uint simdgroups [[simdgroups_per_threadgroup]],
                                      uint simd_lane [[thread_index_in_simdgroup]],
                                      uint simd_width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    bool rev_fwd = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = FC_RAMPED && fill_axis_ramp(prediction, forward, simd_lane, simd_width, tg_rx, rev_fwd);
    bool use_cache = can_cache_residual_tap(s, t, p, rev_fwd, rev_adj, ramped);
    threadgroup float2 *tg_tap = FC_CACHE_TAP ? (tg_tap_base + simdgroup * p.tap_cache_stride) : nullptr;
    float2 pred[MAX_POLS];
    if (FC_CACHE_TAP && use_cache) {
        gather_simd_cache(prediction, s, t, inverse_norms, index, rows, dense, model, p,
                          simd_lane, simd_width, tg_rx, ramped, tg_tap, pred);
    } else {
        gather_simd(prediction, forward, inverse_norms, index, rows, dense, model, p,
                    simd_lane, simd_width, tg_rx, ramped, pred);
    }
    if (FC_SINGLE_ROUTE) {
        float2 carried0 = float2(0.0f);
        uint any0 = 0u;
        uint mueller0 = 0u;
        if (simd_lane == 0u) {
            PredictOutRecord po = pred_out[index];
            if (po.cell != NO_CELL && owns_native_output(s, t, p)) {
                ulong dst = ulong(po.cell) * p.npol;
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    native_out[dst + vpol] = cmul(pred[vpol], po.phasor);
                }
            }
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
            }
            single_route_carried(s, pred, weights, index, p, carried0, any0, mueller0);
        }
        carried0 = simd_broadcast(carried0, 0u);
        any0 = simd_broadcast(any0, 0u);
        mueller0 = simd_broadcast(mueller0, 0u);
        if (FC_RAMPED && ramped && !(FC_CACHE_TAP && use_cache)
            && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        if (any0 != 0u) {
            spread_simd_single_route_impl(s, t, rows, dense, acc, p, simd_lane, simd_width,
                                          tg_rx, ramped, tg_tap, use_cache, carried0, mueller0);
        }
    } else {
        threadgroup SimdSpreadState *st = tg_state + simdgroup;
        if (simd_lane == 0u) {
            PredictOutRecord po = pred_out[index];
            if (po.cell != NO_CELL && owns_native_output(s, t, p)) {
                ulong dst = ulong(po.cell) * p.npol;
                for (uint vpol = 0; vpol < p.npol; ++vpol) {
                    native_out[dst + vpol] = cmul(pred[vpol], po.phasor);
                }
            }
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
            }
            build_spread_state(s, pred, weights, index, p, *st);
        }
        simdgroup_barrier(mem_flags::mem_threadgroup);
        if (FC_RAMPED && ramped && !(FC_CACHE_TAP && use_cache)
            && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        spread_simd_from_state_impl(s, t, rows, dense, acc, p, simd_lane, simd_width,
                                    tg_rx, ramped, tg_tap, use_cache, *st);
    }
}

// Single-pass `predict_and_grid_residual` (single-lane, taps <= 81).
kernel void predict_and_grid_residual_single(device const Sample *samples [[buffer(0)]],
                                             device const float2 *values [[buffer(1)]],
                                             device const float *weights [[buffer(2)]],
                                             device const Table *tables [[buffer(3)]],
                                             device const float *rows [[buffer(4)]],
                                             device const float2 *dense [[buffer(5)]],
                                             device atomic_float *grid [[buffer(6)]],
                                             constant Params &p [[buffer(7)]],
                                             device const PredictOutRecord *pred_out [[buffer(8)]],
                                             device const float2 *model [[buffer(9)]],
                                             device const float2 *inverse_norms [[buffer(10)]],
                                             device const uint *order [[buffer(11)]],
                                             device float2 *native_out [[buffer(12)]],
                                             device atomic_uint *grid_lo [[buffer(13)]],
                                             device atomic_int *grid_hi [[buffer(14)]],
                                             device const float *block_scales [[buffer(15)]],
                                             device atomic_uint *overflow_flag [[buffer(16)]],
                                             uint position [[thread_position_in_grid]]) {
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    bool rev_fwd = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    SingleRamp ramp = init_single_ramp(prediction, forward, rev_fwd);
    float2 pred[MAX_POLS];
    gather_single(prediction, forward, inverse_norms, index, rows, dense, model, p, ramp, pred);
    PredictOutRecord po = pred_out[index];
    if (po.cell != NO_CELL && owns_native_output(s, t, p)) {
        ulong dst = ulong(po.cell) * p.npol;
        for (uint vpol = 0; vpol < p.npol; ++vpol) {
            native_out[dst + vpol] = cmul(pred[vpol], po.phasor);
        }
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
    }
    if (FC_RAMPED && ramp.active && (s.table != s.prediction_table || s.fine.x != s.prediction_fine.x || s.fine.y != s.prediction_fine.y || rev_adj != rev_fwd)) {
        ramp = init_single_ramp(s, t, rev_adj);
    }
    spread_single_values(s, t, pred, weights, index, rows, dense, acc, p, ramp);
}

// Gather one model plane directly in model-tile coordinates without reading
// `inverse_norms`, adding `cmul(sum, alpha)` into `pred`.
static inline void gather_model_simd(Sample s, Table t, int2 model_origin, uint w_positive,
                                     bool conjugate, bool conj_pred, bool reverse_taps,
                                     float2 alpha, device const float *rows,
                                     device const float2 *dense, device const float2 *model,
                                     constant Params &p, uint lane, uint width,
                                     threadgroup const float2 *tg_rx, bool ramped,
                                     thread float2 *pred) {
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    uint sx = t.support.x;
    uint sy = support_y(t);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    uint gpols = eff_gpols(p);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    uint taps = sx * sy;
    if (sx != 0u && sy != 0u) {
        uint ix = lane % sx;
        uint iy = lane / sx;
        uint step_y = width / sx;
        uint step_x = width - step_y * sx;
        for (uint k = lane; k < taps; k += width) {
            ulong cell = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                         + ulong(model_origin.x + int(ix));
            float2 ramp = (FC_RAMPED && ramped) ? cmul(tg_rx[ix], tg_rx[sx + iy]) : float2(1.0f, 0.0f);
            gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                              ix, iy, cell, conjugate, reverse_taps, ramped, ramp, sums);
            ix += step_x;
            iy += step_y;
            if (ix >= sx) {
                ix -= sx;
                iy += 1u;
            }
        }
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol]);
        if (conj_pred) {
            sum = cconj(sum);
        }
        pred[vpol] += cmul(sum, alpha);
    }
}

static inline void gather_model_single(Sample s, Table t, int2 model_origin, uint w_positive,
                                       bool conjugate, bool conj_pred, bool reverse_taps,
                                       float2 alpha, device const float *rows,
                                       device const float2 *dense, device const float2 *model,
                                       constant Params &p, SingleRamp ramp,
                                       thread float2 *pred) {
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    uint sx = t.support.x;
    uint sy = support_y(t);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    uint gpols = eff_gpols(p);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    if (t.dense == 0u && sx <= 16u) {
        float rx[16];
        ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
        ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
        for (uint ix = 0; ix < sx; ++ix) {
            rx[ix] = rows[ox_base + ulong(ix)];
        }
        for (uint iy = 0; iy < sy; ++iy) {
            float wy = rows[oy_base + ulong(iy)];
            ulong row = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                        + ulong(model_origin.x);
            for (uint ix = 0; ix < sx; ++ix) {
                float tap = rx[ix] * wy;
                ulong cell = row + ix;
                for (uint r = 0; r < routes.count; ++r) {
                    float2 gathered = model[bases[r] + cell] * tap;
                    uchar mask = routes.vpols[r];
                    for (uint vpol = 0; vpol < p.npol; ++vpol) {
                        if ((mask >> vpol) & 1u) {
                            sums[vpol] += gathered;
                        }
                    }
                }
            }
        }
    } else {
        for (uint iy = 0; iy < sy; ++iy) {
            ulong row = ulong(model_origin.y + int(iy)) * ulong(p.model_shape.x)
                        + ulong(model_origin.x);
            float2 cur = ramp.row;
            for (uint ix = 0; ix < sx; ++ix) {
                gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                                  ix, iy, row + ix, conjugate, reverse_taps, ramp.active, cur, sums);
                if (FC_RAMPED && ramp.active) {
                    cur = cmul(cur, ramp.step_x);
                }
            }
            if (FC_RAMPED && ramp.active) {
                ramp.row = cmul(ramp.row, ramp.step_y);
            }
        }
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = conj_pred ? cconj(sums[vpol]) : sums[vpol];
        pred[vpol] += cmul(sum, alpha);
    }
}

// Fused 2-plane linear-cube residual (SIMD-group): gathers up to two output
// planes directly from `model` at their plane-centre `(u_p, v_p)` locations
// with `alpha_p = β_p · e^{i(φ_sample - φ_p)}` and spreads the residual into
// the SoA `[high | low | tail]` `#991` compensated accumulator.
kernel void linear_cube_residual(device const Sample *samples [[buffer(0)]],
                                 device const float2 *values [[buffer(1)]],
                                 device const float *weights [[buffer(2)]],
                                 device const Table *tables [[buffer(3)]],
                                 device const float *rows [[buffer(4)]],
                                 device const float2 *dense [[buffer(5)]],
                                 device atomic_float *grid [[buffer(6)]],
                                 constant Params &p [[buffer(7)]],
                                 device const LinearPairRecord *pairs [[buffer(8)]],
                                 device const float2 *model [[buffer(9)]],
                                 device const uint *order [[buffer(11)]],
                                 device atomic_uint *grid_lo [[buffer(13)]],
                                 device atomic_int *grid_hi [[buffer(14)]],
                                 device const float *block_scales [[buffer(15)]],
                                 device atomic_uint *overflow_flag [[buffer(16)]],
                                 threadgroup float2 *tg_ramp [[threadgroup(0)]],
                                 threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                                 uint group [[threadgroup_position_in_grid]],
                                 uint simdgroup [[simdgroup_index_in_threadgroup]],
                                 uint simdgroups [[simdgroups_per_threadgroup]],
                                 uint simd_lane [[thread_index_in_simdgroup]],
                                 uint simd_width [[threads_per_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    LinearPairRecord lp = pairs[index];
    Table t = tables[s.table];
    threadgroup float2 *tg_rx = FC_RAMPED ? (tg_ramp + simdgroup * p.ramp_stride) : nullptr;
    bool ramped = false;
    bool ramp_valid = false;
    uint ramp_table = 0u;
    ushort2 ramp_fine = ushort2(0u);
    bool ramp_rev = false;
    float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    if ((s.flags & PREDICTS) != 0u) {
        Table t0 = tables[s.prediction_table];
        Sample s0 = s;
        s0.fine = s.prediction_fine;
        bool rev0 = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
        if (FC_RAMPED) {
            ramped = fill_axis_ramp(s0, t0, simd_lane, simd_width, tg_rx, rev0);
            ramp_valid = true;
            ramp_table = s.prediction_table;
            ramp_fine = s0.fine;
            ramp_rev = rev0;
        }
        gather_model_simd(s0, t0, lp.p0_origin, (s.flags >> 1u) & 1u,
                          (s.flags & CONJUGATE_FORWARD) != 0u,
                          FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u),
                          rev0, lp.p0_alpha, rows, dense, model, p,
                          simd_lane, simd_width, tg_rx, ramped, pred);
    }
    if ((s.flags & P1_PREDICTS) != 0u) {
        uint t1_idx = as_type<uint>(s.spectral);
        Table t1 = tables[t1_idx];
        Sample s1 = s;
        s1.fine = lp.p1_fine;
        s1.model_plane = lp.p1_plane;
        bool rev1 = FC_HALF_PLANE && ((s.flags & P1_REVERSE_TAPS_FORWARD) != 0u);
        if (FC_RAMPED && (!ramp_valid || t1_idx != ramp_table || s1.fine.x != ramp_fine.x
                          || s1.fine.y != ramp_fine.y || rev1 != ramp_rev)) {
            ramped = fill_axis_ramp(s1, t1, simd_lane, simd_width, tg_rx, rev1);
            ramp_valid = true;
            ramp_table = t1_idx;
            ramp_fine = s1.fine;
            ramp_rev = rev1;
        }
        gather_model_simd(s1, t1, lp.p1_origin, (s.flags >> 11u) & 1u,
                          (s.flags & P1_CONJUGATE_FORWARD) != 0u,
                          FC_HALF_PLANE && ((s.flags & P1_CONJUGATE_PREDICTED) != 0u),
                          rev1, lp.p1_alpha, rows, dense, model, p,
                          simd_lane, simd_width, tg_rx, ramped, pred);
    }
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    if (FC_SINGLE_ROUTE) {
        float2 carried0 = float2(0.0f);
        uint any0 = 0u;
        uint mueller0 = 0u;
        if (simd_lane == 0u) {
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
            }
            single_route_carried(s, pred, weights, index, p, carried0, any0, mueller0);
        }
        carried0 = simd_broadcast(carried0, 0u);
        any0 = simd_broadcast(any0, 0u);
        mueller0 = simd_broadcast(mueller0, 0u);
        if (FC_RAMPED && (!ramp_valid || s.table != ramp_table || s.fine.x != ramp_fine.x
                          || s.fine.y != ramp_fine.y || rev_adj != ramp_rev)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        if (any0 != 0u) {
            spread_simd_single_route(s, t, rows, dense, acc, p,
                                     simd_lane, simd_width, tg_rx, ramped, carried0, mueller0);
        }
    } else {
        threadgroup SimdSpreadState *st = tg_state + simdgroup;
        if (simd_lane == 0u) {
            for (uint vpol = 0; vpol < p.npol; ++vpol) {
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
            }
            build_spread_state(s, pred, weights, index, p, *st);
        }
        simdgroup_barrier(mem_flags::mem_threadgroup);
        if (FC_RAMPED && (!ramp_valid || s.table != ramp_table || s.fine.x != ramp_fine.x
                          || s.fine.y != ramp_fine.y || rev_adj != ramp_rev)) {
            ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx, rev_adj);
        }
        spread_simd_from_state(s, t, rows, dense, acc, p,
                               simd_lane, simd_width, tg_rx, ramped, *st);
    }
}

// Fused 2-plane linear-cube residual (single-lane, taps <= 81).
kernel void linear_cube_residual_single(device const Sample *samples [[buffer(0)]],
                                        device const float2 *values [[buffer(1)]],
                                        device const float *weights [[buffer(2)]],
                                        device const Table *tables [[buffer(3)]],
                                        device const float *rows [[buffer(4)]],
                                        device const float2 *dense [[buffer(5)]],
                                        device atomic_float *grid [[buffer(6)]],
                                        constant Params &p [[buffer(7)]],
                                        device const LinearPairRecord *pairs [[buffer(8)]],
                                        device const float2 *model [[buffer(9)]],
                                        device const uint *order [[buffer(11)]],
                                        device atomic_uint *grid_lo [[buffer(13)]],
                                        device atomic_int *grid_hi [[buffer(14)]],
                                        device const float *block_scales [[buffer(15)]],
                                        device atomic_uint *overflow_flag [[buffer(16)]],
                                        uint position [[thread_position_in_grid]]) {
    if (position >= p.samples) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    uint index = sample_index(p, order, position);
    Sample s = samples[index];
    LinearPairRecord lp = pairs[index];
    Table t = tables[s.table];
    float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    if ((s.flags & PREDICTS) != 0u) {
        Table t0 = tables[s.prediction_table];
        Sample s0 = s;
        s0.fine = s.prediction_fine;
        bool rev0 = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
        SingleRamp ramp0 = init_single_ramp(s0, t0, rev0);
        gather_model_single(s0, t0, lp.p0_origin, (s.flags >> 1u) & 1u,
                            (s.flags & CONJUGATE_FORWARD) != 0u,
                            FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u),
                            rev0, lp.p0_alpha, rows, dense, model, p, ramp0, pred);
    }
    if ((s.flags & P1_PREDICTS) != 0u) {
        uint t1_idx = as_type<uint>(s.spectral);
        Table t1 = tables[t1_idx];
        Sample s1 = s;
        s1.fine = lp.p1_fine;
        s1.model_plane = lp.p1_plane;
        bool rev1 = FC_HALF_PLANE && ((s.flags & P1_REVERSE_TAPS_FORWARD) != 0u);
        SingleRamp ramp1 = init_single_ramp(s1, t1, rev1);
        gather_model_single(s1, t1, lp.p1_origin, (s.flags >> 11u) & 1u,
                            (s.flags & P1_CONJUGATE_FORWARD) != 0u,
                            FC_HALF_PLANE && ((s.flags & P1_CONJUGATE_PREDICTED) != 0u),
                            rev1, lp.p1_alpha, rows, dense, model, p, ramp1, pred);
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
    }
    bool rev_adj = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
    SingleRamp ramp = init_single_ramp(s, t, rev_adj);
    spread_single_values(s, t, pred, weights, index, rows, dense, acc, p, ramp);
}

// Hot-tile coordinates passed via `setBytes(..., 17)` for single-lane TG40/TG32
// hotspot accumulation kernels (16 bytes).
struct HotTileParams {
    uint tile_x0;
    uint tile_y0;
    uint chunk_iters;
    uint _pad;
};

// Exact 64-bit fixed-point accumulation using threadgroup `lo` (`atomic_uint`)
// for hot-tile cells; rare 32-bit carries and >= 2^30 outliers go straight
// to global `(lo, hi)`.
static inline void accumulate_fp_tg_lo(threadgroup atomic_uint *tg_lo,
                                       device atomic_uint *g_lo, device atomic_int *g_hi,
                                       device atomic_uint *ovf, uint tat, ulong gat,
                                       float value, float scale) {
    if (value == 0.0f) {
        return;
    }
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(ovf, 1u, memory_order_relaxed);
        return;
    }
    if (fabs(scaled) < 1073741824.0f) {
        int q = int(rint(scaled));
        if (q == 0) {
            return;
        }
        uint q_lo = uint(q);
        int q_hi = (q < 0) ? -1 : 0;
        uint prev_lo = atomic_fetch_add_explicit(&tg_lo[tat], q_lo, memory_order_relaxed);
        int dhi = q_hi + int(uint(prev_lo + q_lo) < prev_lo);
        if (dhi != 0) {
            atomic_fetch_add_explicit(&g_hi[gat], dhi, memory_order_relaxed);
        }
    } else {
        accumulate_fp(g_lo, g_hi, ovf, gat, value, scale);
    }
}

// Single-lane `Spread` with a 40x40 complex `lo` threadgroup tile (12.8 KiB)
// around the hot centre when FC_FIXED_POINT && FC_SINGLE_ROUTE && FC_NTERMS == 1.
kernel void spread_single_tg40(device const Sample *samples [[buffer(0)]],
                               device const float2 *values [[buffer(1)]],
                               device const float *weights [[buffer(2)]],
                               device const Table *tables [[buffer(3)]],
                               device const float *rows [[buffer(4)]],
                               device const float2 *dense [[buffer(5)]],
                               device atomic_float *grid [[buffer(6)]],
                               constant Params &p [[buffer(7)]],
                               device const uint *order [[buffer(11)]],
                               device atomic_uint *grid_lo [[buffer(13)]],
                               device atomic_int *grid_hi [[buffer(14)]],
                               device const float *block_scales [[buffer(15)]],
                               device atomic_uint *overflow_flag [[buffer(16)]],
                               constant HotTileParams &ht [[buffer(17)]],
                               threadgroup atomic_uint *tg_lo [[threadgroup(0)]],
                               uint group [[threadgroup_position_in_grid]],
                               uint tid [[thread_index_in_threadgroup]],
                               uint tcount [[threads_per_threadgroup]]) {
    (void)grid;
    const uint SIDE = 40u;
    const uint FLOATS = SIDE * SIDE * 2u;
    for (uint i = tid; i < FLOATS; i += tcount) {
        atomic_store_explicit(&tg_lo[i], 0u, memory_order_relaxed);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    int tx0 = int(ht.tile_x0);
    int ty0 = int(ht.tile_y0);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    uint base_slot = group * (tcount * ht.chunk_iters) + tid;
    for (uint it = 0u; it < ht.chunk_iters; ++it) {
        uint slot = base_slot + it * tcount;
        if (slot >= p.samples) {
            break;
        }
        uint index = sample_index(p, order, slot);
        Sample s = samples[index];
        Table t = tables[s.table];
        float2 vals[MAX_POLS];
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            vals[vpol] = p.weighted != 0u ? float2(weights[index * p.npol + vpol], 0.0f)
                                          : values[index * p.npol + vpol];
        }
        float2 carried0 = float2(0.0f);
        uint any0 = 0u;
        uint mueller0 = 0u;
        single_route_carried(s, vals, weights, index, p, carried0, any0, mueller0);
        if (any0 == 0u) {
            continue;
        }
        uint sx = t.support.x;
        uint sy = support_y(t);
        int y0 = max(0, s.clip_low.y - s.origin.y);
        int y1 = min(int(sy), s.clip_high.y - s.origin.y);
        int x0 = max(0, s.clip_low.x - s.origin.x);
        int x1 = min(int(sx), s.clip_high.x - s.origin.x);
        if (y0 >= y1 || x0 >= x1) {
            continue;
        }
        ulong block_base = ulong(s.plane * p.terms + p.term_base);
        float sc = block_scales[block_base];
        bool use_tg_plane = (s.plane == 0u);
        ulong plane_base = 2UL * (block_base * tile_cells);
        if (t.dense == 0u && sx <= 16u) {
            float rx[16];
            ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
            ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
            for (int ix = x0; ix < x1; ++ix) {
                rx[ix] = rows[ox_base + ulong(ix)];
            }
            for (int iy = y0; iy < y1; ++iy) {
                float wy = rows[oy_base + ulong(iy)];
                int gy = s.origin.y + iy;
                int ly = gy - ty0;
                bool y_in = use_tg_plane && (uint(ly) < SIDE);
                ulong row_cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
                for (int ix = x0; ix < x1; ++ix) {
                    float tap = rx[ix] * wy;
                    int gx = s.origin.x + ix;
                    int lx = gx - tx0;
                    ulong gat = plane_base + 2UL * (row_cell + ulong(ix));
                    if (y_in && uint(lx) < SIDE) {
                        uint tat = 2u * (uint(ly) * SIDE + uint(lx));
                        if (p.weighted != 0u) {
                            accumulate_fp_tg_lo(tg_lo, grid_lo, grid_hi, overflow_flag, tat, gat, carried0.x * tap, sc);
                        } else {
                            float2 v = carried0 * tap;
                            accumulate_fp_tg_lo(tg_lo, grid_lo, grid_hi, overflow_flag, tat, gat, v.x, sc);
                            accumulate_fp_tg_lo(tg_lo, grid_lo, grid_hi, overflow_flag, tat + 1u, gat + 1UL, v.y, sc);
                        }
                    } else if (p.weighted != 0u) {
                        accumulate_fp(grid_lo, grid_hi, overflow_flag, gat, carried0.x * tap, sc);
                    } else {
                        float2 v = carried0 * tap;
                        accumulate_fp(grid_lo, grid_hi, overflow_flag, gat, v.x, sc);
                        accumulate_fp(grid_lo, grid_hi, overflow_flag, gat + 1UL, v.y, sc);
                    }
                }
            }
        } else {
            bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
            bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
            SingleRamp ramp = init_single_ramp(s, t, reverse_taps);
            for (uint iy = 0u; iy < sy; ++iy) {
                int gy = s.origin.y + int(iy);
                if (gy >= s.clip_low.y && gy < s.clip_high.y) {
                    float2 cur = ramp.row;
                    int ly = gy - ty0;
                    bool y_in = use_tg_plane && (uint(ly) < SIDE);
                    ulong row_cell = ulong(gy) * ulong(p.tile_shape.x);
                    for (uint ix = 0u; ix < sx; ++ix) {
                        int gx = s.origin.x + int(ix);
                        if (gx >= s.clip_low.x && gx < s.clip_high.x) {
                            float2 tap = tap_value_base(t, rows, dense, s, mueller0, ix, iy, conjugate, reverse_taps);
                            if (FC_RAMPED && ramp.active) {
                                tap = cmul(tap, cur);
                            }
                            float2 v = cmul(carried0, tap);
                            int lx = gx - tx0;
                            ulong gat = plane_base + 2UL * (row_cell + ulong(gx));
                            if (y_in && uint(lx) < SIDE) {
                                uint tat = 2u * (uint(ly) * SIDE + uint(lx));
                                accumulate_fp_tg_lo(tg_lo, grid_lo, grid_hi, overflow_flag, tat, gat, v.x, sc);
                                accumulate_fp_tg_lo(tg_lo, grid_lo, grid_hi, overflow_flag, tat + 1u, gat + 1UL, v.y, sc);
                            } else {
                                accumulate_fp(grid_lo, grid_hi, overflow_flag, gat, v.x, sc);
                                accumulate_fp(grid_lo, grid_hi, overflow_flag, gat + 1UL, v.y, sc);
                            }
                        }
                        if (FC_RAMPED && ramp.active) {
                            cur = cmul(cur, ramp.step_x);
                        }
                    }
                }
                if (FC_RAMPED && ramp.active) {
                    ramp.row = cmul(ramp.row, ramp.step_y);
                }
            }
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    ulong out_base = 2UL * (ulong(p.term_base) * tile_cells);
    for (uint i = tid; i < FLOATS; i += tcount) {
        uint t_lo = atomic_load_explicit(&tg_lo[i], memory_order_relaxed);
        if (t_lo != 0u) {
            uint comp = i & 1u;
            uint cell = i >> 1u;
            uint lx = cell % SIDE;
            uint ly = cell / SIDE;
            ulong at = out_base + 2UL * (ulong(ty0 + int(ly)) * ulong(p.tile_shape.x) + ulong(tx0 + int(lx))) + ulong(comp);
            uint prev_lo = atomic_fetch_add_explicit(&grid_lo[at], t_lo, memory_order_relaxed);
            if (uint(prev_lo + t_lo) < prev_lo) {
                atomic_fetch_add_explicit(&grid_hi[at], 1, memory_order_relaxed);
            }
        }
    }
}

// Single-lane fused Data+PSF spread with two 32x32 complex `lo` threadgroup
// tiles (8 KiB + 8 KiB = 16 KiB) for FC_FIXED_POINT && FC_SINGLE_ROUTE &&
// FC_NTERMS == 1 && psf_term_count == 1.
kernel void spread_single_dense_data_psf_tg32(device const Sample *samples [[buffer(0)]],
                                              device const float2 *values [[buffer(1)]],
                                              device const float *weights [[buffer(2)]],
                                              device const Table *tables [[buffer(3)]],
                                              device const float *rows [[buffer(4)]],
                                              device const float2 *dense [[buffer(5)]],
                                              device atomic_float *grid [[buffer(6)]],
                                              constant Params &p [[buffer(7)]],
                                              device const uint *order [[buffer(11)]],
                                              device atomic_uint *grid_lo [[buffer(13)]],
                                              device atomic_int *grid_hi [[buffer(14)]],
                                              device const float *block_scales [[buffer(15)]],
                                              device atomic_uint *overflow_flag [[buffer(16)]],
                                              constant HotTileParams &ht [[buffer(17)]],
                                              threadgroup atomic_uint *tg_data_lo [[threadgroup(0)]],
                                              threadgroup atomic_uint *tg_psf_lo [[threadgroup(1)]],
                                              uint group [[threadgroup_position_in_grid]],
                                              uint tid [[thread_index_in_threadgroup]],
                                              uint tcount [[threads_per_threadgroup]]) {
    (void)grid;
    const uint SIDE = 32u;
    const uint FLOATS = SIDE * SIDE * 2u;
    for (uint i = tid; i < FLOATS; i += tcount) {
        atomic_store_explicit(&tg_data_lo[i], 0u, memory_order_relaxed);
        atomic_store_explicit(&tg_psf_lo[i], 0u, memory_order_relaxed);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    int tx0 = int(ht.tile_x0);
    int ty0 = int(ht.tile_y0);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    uint base_slot = group * (tcount * ht.chunk_iters) + tid;
    for (uint it = 0u; it < ht.chunk_iters; ++it) {
        uint slot = base_slot + it * tcount;
        if (slot >= p.samples) {
            break;
        }
        uint index = sample_index(p, order, slot);
        Sample s = samples[index];
        Table t = tables[s.table];
        uint sx = t.support.x;
        uint sy = support_y(t);
        int y0 = max(0, s.clip_low.y - s.origin.y);
        int y1 = min(int(sy), s.clip_high.y - s.origin.y);
        int x0 = max(0, s.clip_low.x - s.origin.x);
        int x1 = min(int(sx), s.clip_high.x - s.origin.x);
        if (y0 >= y1 || x0 >= x1) {
            continue;
        }
        uint w_positive = s.flags & 1u;
        constant RouteTable &routes = p.adjoint[w_positive];
        if (routes.count == 0u) {
            continue;
        }
        float2 data0 = float2(0.0f);
        float psf0 = 0.0f;
        bool any = false;
        uchar mask = routes.vpols[0];
        uint mueller0 = uint(routes.mueller[0]);
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            float weight = weights[index * p.npol + vpol];
            if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                data0 += values[index * p.npol + vpol];
                psf0 += weight;
                any = true;
            }
        }
        if (!any) {
            continue;
        }
        if (FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u)) {
            data0 = cconj(data0);
        }
        ulong pol_base = ulong(s.plane) * ulong(p.terms);
        ulong data_block = pol_base + ulong(p.term_base);
        ulong psf_block = pol_base + ulong(p.psf_term_base);
        float data_sc = block_scales[data_block];
        float psf_sc = block_scales[psf_block];
        ulong data_base = 2UL * (data_block * tile_cells);
        ulong psf_base = 2UL * (psf_block * tile_cells);
        bool use_tg_plane = (s.plane == 0u);
        bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
        bool reverse_taps = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_ADJOINT) != 0u);
        bool real_psf = (t.dense == 0u);
        SingleRamp ramp = init_single_ramp(s, t, reverse_taps);
        for (uint iy = 0u; iy < sy; ++iy) {
            int gy = s.origin.y + int(iy);
            if (gy >= s.clip_low.y && gy < s.clip_high.y) {
                float2 cur = ramp.row;
                int ly = gy - ty0;
                bool y_in = use_tg_plane && (uint(ly) < SIDE);
                ulong row_cell = ulong(gy) * ulong(p.tile_shape.x);
                for (uint ix = 0u; ix < sx; ++ix) {
                    int gx = s.origin.x + int(ix);
                    if (gx >= s.clip_low.x && gx < s.clip_high.x) {
                        float2 tap = tap_value_base(t, rows, dense, s, mueller0, ix, iy, conjugate, reverse_taps);
                        if (FC_RAMPED && ramp.active) {
                            tap = cmul(tap, cur);
                        }
                        float2 dv = cmul(data0, tap);
                        float2 pv = real_psf ? float2(psf0 * tap.x, 0.0f) : (tap * psf0);
                        int lx = gx - tx0;
                        ulong cell_off = 2UL * (row_cell + ulong(gx));
                        ulong dat = data_base + cell_off;
                        ulong pat = psf_base + cell_off;
                        if (y_in && uint(lx) < SIDE) {
                            uint tat = 2u * ((uint(ly) << 5u) + uint(lx));
                            accumulate_fp_tg_lo(tg_data_lo, grid_lo, grid_hi, overflow_flag, tat, dat, dv.x, data_sc);
                            accumulate_fp_tg_lo(tg_data_lo, grid_lo, grid_hi, overflow_flag, tat + 1u, dat + 1UL, dv.y, data_sc);
                            accumulate_fp_tg_lo(tg_psf_lo, grid_lo, grid_hi, overflow_flag, tat, pat, pv.x, psf_sc);
                            if (!real_psf) {
                                accumulate_fp_tg_lo(tg_psf_lo, grid_lo, grid_hi, overflow_flag, tat + 1u, pat + 1UL, pv.y, psf_sc);
                            }
                        } else {
                            accumulate_fp(grid_lo, grid_hi, overflow_flag, dat, dv.x, data_sc);
                            accumulate_fp(grid_lo, grid_hi, overflow_flag, dat + 1UL, dv.y, data_sc);
                            accumulate_fp(grid_lo, grid_hi, overflow_flag, pat, pv.x, psf_sc);
                            if (!real_psf) {
                                accumulate_fp(grid_lo, grid_hi, overflow_flag, pat + 1UL, pv.y, psf_sc);
                            }
                        }
                    }
                    if (FC_RAMPED && ramp.active) {
                        cur = cmul(cur, ramp.step_x);
                    }
                }
            }
            if (FC_RAMPED && ramp.active) {
                ramp.row = cmul(ramp.row, ramp.step_y);
            }
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    ulong out_data_base = 2UL * (ulong(p.term_base) * tile_cells);
    ulong out_psf_base = 2UL * (ulong(p.psf_term_base) * tile_cells);
    for (uint i = tid; i < FLOATS; i += tcount) {
        uint comp = i & 1u;
        uint cell = i >> 1u;
        uint lx = cell & 31u;
        uint ly = cell >> 5u;
        ulong cell_off = 2UL * (ulong(ty0 + int(ly)) * ulong(p.tile_shape.x) + ulong(tx0 + int(lx))) + ulong(comp);
        uint d_lo = atomic_load_explicit(&tg_data_lo[i], memory_order_relaxed);
        if (d_lo != 0u) {
            ulong at = out_data_base + cell_off;
            uint prev_lo = atomic_fetch_add_explicit(&grid_lo[at], d_lo, memory_order_relaxed);
            if (uint(prev_lo + d_lo) < prev_lo) {
                atomic_fetch_add_explicit(&grid_hi[at], 1, memory_order_relaxed);
            }
        }
        uint p_lo = atomic_load_explicit(&tg_psf_lo[i], memory_order_relaxed);
        if (p_lo != 0u) {
            ulong at = out_psf_base + cell_off;
            uint prev_lo = atomic_fetch_add_explicit(&grid_lo[at], p_lo, memory_order_relaxed);
            if (uint(prev_lo + p_lo) < prev_lo) {
                atomic_fetch_add_explicit(&grid_hi[at], 1, memory_order_relaxed);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Symmetric M=22 Eckart-Young Spheroidal SVD (FC_SVD22, cell-major 22 lanes).
// ---------------------------------------------------------------------------

// Open-addressing atomic hash table for sparse signed 2^32 carries when
// FC_SVD22_HAS_HI == false (4M slots = 16 MiB keys + 16 MiB vals + 16 B meta).
#define SVD22_HI_HASH_SLOTS 4194304u
#define SVD22_HI_HASH_MASK  (SVD22_HI_HASH_SLOTS - 1u)
#define SVD22_HI_MAX_PROBES 128u

struct SvdTables {
    float a[505];      // [101][5]: sigma[r] * U[o][r]
    float b[35];       // [5][7]:   V[t][r]
    uint mode_r[22];
    uint mode_c[22];
    int map[25];       // [5][5]:   -1 for dropped corners (3,4),(4,3),(4,4)
    uint _pad[3];
};

struct SvdRescaleParams {
    ulong tile_cells;
    uint nx;
    uint ncomp;
    uint x0;
    uint y0;
    uint width;
    uint height;
    uint slot_base;
    uint slot_count;
    uint plane;
    uint delta;
    uint has_hi;
    uint _pad;
};

struct SvdPostParams {
    ulong comp_floats;
    ulong tile_cells;
    uint nx;
    uint ny;
    uint gpols;
    uint terms;
    uint ncomp;
    uint layout_code;
    uint plane;
    uint x0;
    uint y0;
    uint x1;
    uint y1;
    uint has_hi;
};

struct SvdAccCtx {
    device atomic_int *lo;
    device atomic_int *hi_dense;
    device atomic_uint *hi_keys;
    device atomic_int *hi_vals;
    device atomic_uint *hi_meta;
    device const float *scales;
    device atomic_uint *overflow_flag;
};

static inline void svd22_record_carry(device atomic_uint *hi_keys,
                                      device atomic_int *hi_vals,
                                      device atomic_uint *hi_meta,
                                      uint idx, int dhi) {
    uint key = idx + 1u;
    uint h = key;
    h ^= h >> 16u;
    h *= 0x7feb352du;
    h ^= h >> 15u;
    h *= 0x846ca68bu;
    h ^= h >> 16u;
    for (uint probe = 0u; probe < SVD22_HI_MAX_PROBES; ++probe) {
        uint slot = (h + probe) & SVD22_HI_HASH_MASK;
        uint cur = atomic_load_explicit(&hi_keys[slot], memory_order_relaxed);
        if (cur == key) {
            atomic_fetch_add_explicit(&hi_vals[slot], dhi, memory_order_relaxed);
            return;
        }
        if (cur == 0u) {
            uint expected = 0u;
            while (!atomic_compare_exchange_weak_explicit(
                    &hi_keys[slot], &expected, key,
                    memory_order_relaxed, memory_order_relaxed)) {
                if (expected == key) {
                    atomic_fetch_add_explicit(&hi_vals[slot], dhi, memory_order_relaxed);
                    return;
                }
                if (expected != 0u) {
                    break;
                }
            }
            if (expected == 0u) {
                atomic_fetch_add_explicit(&hi_meta[0], 1u, memory_order_relaxed);
                atomic_fetch_add_explicit(&hi_vals[slot], dhi, memory_order_relaxed);
                return;
            }
        }
    }
    atomic_store_explicit(&hi_meta[1], 1u, memory_order_relaxed);
}

// Signed `lo: atomic_int` representation: V = hi * 2^32 + lo with lo in [-2^31, 2^31).
// Negative sums near zero never emit sign-extension carries into `hi`.
static inline void accumulate_svd22_slot(SvdAccCtx acc, ulong cell_base,
                                         uint comp_idx, uint lane, float value, float scale) {
    if (value == 0.0f) {
        return;
    }
    float scaled = value * scale;
    if (!isfinite(scaled) || fabs(scaled) >= 18014398509481984.0f) {
        atomic_store_explicit(acc.overflow_flag, 1u, memory_order_relaxed);
        return;
    }
    int q_lo;
    int q_hi;
    if (fabs(scaled) < 1073741824.0f) {
        q_lo = int(rint(scaled));
        if (q_lo == 0) {
            return;
        }
        q_hi = 0;
    } else {
        long q = long(rint(scaled));
        ulong q_bits = ulong(q);
        q_lo = int(uint(q_bits));
        q_hi = int(q_bits >> 32u) + ((q_lo < 0) ? 1 : 0);
    }
    ulong at = cell_base + ulong(comp_idx) * 22UL + ulong(lane);
    int prev_lo = FC_UINT_ADDR
        ? atomic_fetch_add_explicit(&acc.lo[uint(at)], q_lo, memory_order_relaxed)
        : atomic_fetch_add_explicit(&acc.lo[at], q_lo, memory_order_relaxed);
    uint uprev = uint(prev_lo);
    uint uq = uint(q_lo);
    uint usum = uprev + uq;
    int carry = ((((uprev ^ usum) & (uq ^ usum)) & 0x80000000u) != 0u)
        ? ((q_lo >= 0) ? 1 : -1)
        : 0;
    int dhi = q_hi + carry;
    if (dhi != 0) {
        if (FC_SVD22_HAS_HI) {
            if (FC_UINT_ADDR) {
                atomic_fetch_add_explicit(&acc.hi_dense[uint(at)], dhi, memory_order_relaxed);
            } else {
                atomic_fetch_add_explicit(&acc.hi_dense[at], dhi, memory_order_relaxed);
            }
        } else {
            svd22_record_carry(acc.hi_keys, acc.hi_vals, acc.hi_meta, uint(at), dhi);
        }
    }
}

static inline void spread_svd22_from_state(Sample s, SvdAccCtx acc, constant Params &p,
                                           constant SvdTables &svd, uint lane,
                                           threadgroup const SimdSpreadState &st) {
    if (!FC_SVD22 || st.used == 0u || lane >= 22u
        || s.clip_low.x >= s.clip_high.x || s.clip_low.y >= s.clip_high.y) {
        return;
    }
    int ax = s.origin.x + 3;
    int ay = s.origin.y + 3;
    if (ax < 3 || ay < 3 || ax + 3 >= int(p.tile_shape.x) || ay + 3 >= int(p.tile_shape.y)) {
        return;
    }
    uint r_m = svd.mode_r[lane];
    uint c_m = svd.mode_c[lane];
    float w_m = svd.a[uint(s.fine.y) * 5u + r_m] * svd.a[uint(s.fine.x) * 5u + c_m];
    if (w_m == 0.0f) {
        return;
    }
    bool is_ilv28 = (p.ilv28 == 3u);
    uint ncomp = is_ilv28 ? 28u : (8u * p.terms);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    ulong cell = ulong(s.plane) * tile_cells
               + ulong(ay) * ulong(p.tile_shape.x)
               + ulong(ax);
    ulong cell_base = cell * ulong(ncomp) * 22UL;
    uint nterms = eff_term_count(p);
    for (uint r = 0u; r < st.used; ++r) {
        uint gpol = uint(st.gpol[r]);
        float2 v0 = st.carried[r] * w_m;
        if (is_ilv28) {
            ulong bb = ulong(s.plane * 4u + gpol) * 5UL;
            uint cbase = gpol * 7u;
            float sc0 = acc.scales[bb];
            float sc1 = acc.scales[bb + 1UL];
            float2 v1 = v0 * s.spectral;
            accumulate_svd22_slot(acc, cell_base, cbase, lane, v0.x, sc0);
            accumulate_svd22_slot(acc, cell_base, cbase + 1u, lane, v0.y, sc0);
            accumulate_svd22_slot(acc, cell_base, cbase + 2u, lane, v1.x, sc1);
            accumulate_svd22_slot(acc, cell_base, cbase + 3u, lane, v1.y, sc1);
        } else {
            ulong bb = ulong(s.plane * 4u + gpol) * ulong(p.terms);
            uint cbase = gpol * (2u * p.terms);
            if (FC_NTERMS == 1u) {
                float sc = acc.scales[bb];
                accumulate_svd22_slot(acc, cell_base, cbase, lane, v0.x, sc);
                accumulate_svd22_slot(acc, cell_base, cbase + 1u, lane, v0.y, sc);
            } else if (FC_NTERMS == 2u) {
                float sc0 = acc.scales[bb];
                float sc1 = acc.scales[bb + 1UL];
                float2 v1 = v0 * s.spectral;
                accumulate_svd22_slot(acc, cell_base, cbase, lane, v0.x, sc0);
                accumulate_svd22_slot(acc, cell_base, cbase + 1u, lane, v0.y, sc0);
                accumulate_svd22_slot(acc, cell_base, cbase + 2u, lane, v1.x, sc1);
                accumulate_svd22_slot(acc, cell_base, cbase + 3u, lane, v1.y, sc1);
            } else {
                for (uint term = 0u; term < nterms; ++term) {
                    float sc = acc.scales[bb + ulong(term)];
                    float2 vt = v0 * st.powers[term];
                    accumulate_svd22_slot(acc, cell_base, cbase + 2u * term, lane, vt.x, sc);
                    accumulate_svd22_slot(acc, cell_base, cbase + 2u * term + 1u, lane, vt.y, sc);
                }
            }
        }
    }
}

kernel void spread_svd22(device const Sample *samples [[buffer(0)]],
                         device const float2 *values [[buffer(1)]],
                         device const float *weights [[buffer(2)]],
                         device atomic_float *grid [[buffer(6)]],
                         constant Params &p [[buffer(7)]],
                         device const NativeSource *sources [[buffer(8)]],
                         device const float2 *native_model [[buffer(9)]],
                         device const uint *order [[buffer(11)]],
                         device atomic_int *grid_lo [[buffer(13)]],
                         device atomic_int *grid_hi [[buffer(14)]],
                         device const float *block_scales [[buffer(15)]],
                         device atomic_uint *overflow_flag [[buffer(16)]],
                         constant SvdTables &svd [[buffer(18)]],
                         device atomic_uint *hi_keys [[buffer(19)]],
                         device atomic_int *hi_vals [[buffer(20)]],
                         device atomic_uint *hi_meta [[buffer(21)]],
                         threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                         uint group [[threadgroup_position_in_grid]],
                         uint simdgroup [[simdgroup_index_in_threadgroup]],
                         uint simdgroups [[simdgroups_per_threadgroup]],
                         uint simd_lane [[thread_index_in_simdgroup]]) {
    (void)grid;
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        float2 spread_vals[MAX_POLS];
        load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
        build_spread_state(s, spread_vals, weights, index, p, *st);
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    SvdAccCtx acc = {grid_lo, grid_hi, hi_keys, hi_vals, hi_meta, block_scales, overflow_flag};
    spread_svd22_from_state(s, acc, p, svd, simd_lane, *st);
}

kernel void spread_data_psf_svd22(device const Sample *samples [[buffer(0)]],
                                  device const float2 *values [[buffer(1)]],
                                  device const float *weights [[buffer(2)]],
                                  device atomic_float *grid [[buffer(6)]],
                                  constant Params &p [[buffer(7)]],
                                  device const uint *order [[buffer(11)]],
                                  device atomic_int *grid_lo [[buffer(13)]],
                                  device atomic_int *grid_hi [[buffer(14)]],
                                  device const float *block_scales [[buffer(15)]],
                                  device atomic_uint *overflow_flag [[buffer(16)]],
                                  constant SvdTables &svd [[buffer(18)]],
                                  device atomic_uint *hi_keys [[buffer(19)]],
                                  device atomic_int *hi_vals [[buffer(20)]],
                                  device atomic_uint *hi_meta [[buffer(21)]],
                                  threadgroup SimdSpreadDataPsfState *tg_state [[threadgroup(1)]],
                                  uint group [[threadgroup_position_in_grid]],
                                  uint simdgroup [[simdgroup_index_in_threadgroup]],
                                  uint simdgroups [[simdgroups_per_threadgroup]],
                                  uint simd_lane [[thread_index_in_simdgroup]]) {
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    threadgroup SimdSpreadDataPsfState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        uint w_positive = s.flags & 1u;
        bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
        constant RouteTable &routes = p.adjoint[w_positive];
        uint used = 0u;
        for (uint r = 0u; r < routes.count; ++r) {
            float2 data_sum = float2(0.0f);
            float psf_sum = 0.0f;
            bool any = false;
            uchar mask = routes.vpols[r];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float weight = weights[index * p.npol + vpol];
                if (((mask >> vpol) & 1u) != 0u && weight != 0.0f) {
                    data_sum += values[index * p.npol + vpol];
                    psf_sum += weight;
                    any = true;
                }
            }
            if (any) {
                st->carried_data[used] = conj_val ? cconj(data_sum) : data_sum;
                st->carried_psf[used] = psf_sum;
                st->gpol[used] = routes.gpol[r];
                st->mueller[used] = routes.mueller[r];
                used += 1u;
            }
        }
        st->used = used;
        float sp = s.spectral;
        st->powers[0] = 1.0f;
        st->powers[1] = sp;
        st->powers[2] = sp * sp;
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    if (!FC_SVD22 || st->used == 0u || simd_lane >= 22u
        || s.clip_low.x >= s.clip_high.x || s.clip_low.y >= s.clip_high.y) {
        return;
    }
    int ax = s.origin.x + 3;
    int ay = s.origin.y + 3;
    if (ax < 3 || ay < 3 || ax + 3 >= int(p.tile_shape.x) || ay + 3 >= int(p.tile_shape.y)) {
        return;
    }
    uint r_m = svd.mode_r[simd_lane];
    uint c_m = svd.mode_c[simd_lane];
    float w_m = svd.a[uint(s.fine.y) * 5u + r_m] * svd.a[uint(s.fine.x) * 5u + c_m];
    if (w_m == 0.0f) {
        return;
    }
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    ulong cell = ulong(s.plane) * tile_cells
               + ulong(ay) * ulong(p.tile_shape.x)
               + ulong(ax);
    ulong cell_base = cell * 28UL * 22UL;
    float sp = st->powers[1];
    float sp2 = st->powers[2];
    (void)grid;
    SvdAccCtx acc = {grid_lo, grid_hi, hi_keys, hi_vals, hi_meta, block_scales, overflow_flag};
    for (uint r = 0u; r < st->used; ++r) {
        uint gpol = uint(st->gpol[r]);
        ulong bb = ulong(s.plane * 4u + gpol) * 5UL;
        uint cbase = gpol * 7u;
        float2 dv0 = st->carried_data[r] * w_m;
        float2 dv1 = dv0 * sp;
        float pv0 = st->carried_psf[r] * w_m;
        float sc0 = block_scales[bb];
        float sc1 = block_scales[bb + 1UL];
        float sc2 = block_scales[bb + 2UL];
        float sc3 = block_scales[bb + 3UL];
        float sc4 = block_scales[bb + 4UL];
        accumulate_svd22_slot(acc, cell_base, cbase, simd_lane, dv0.x, sc0);
        accumulate_svd22_slot(acc, cell_base, cbase + 1u, simd_lane, dv0.y, sc0);
        accumulate_svd22_slot(acc, cell_base, cbase + 2u, simd_lane, dv1.x, sc1);
        accumulate_svd22_slot(acc, cell_base, cbase + 3u, simd_lane, dv1.y, sc1);
        accumulate_svd22_slot(acc, cell_base, cbase + 4u, simd_lane, pv0, sc2);
        accumulate_svd22_slot(acc, cell_base, cbase + 5u, simd_lane, pv0 * sp, sc3);
        accumulate_svd22_slot(acc, cell_base, cbase + 6u, simd_lane, pv0 * sp2, sc4);
    }
}

struct SvdModelParams {
    ulong model_cells;
    uint nx;
    uint ny;
    uint ncomp;
    uint planes;
};

// Separable 2D pre-convolution of `model` into `[plane, y, x, gpol * model_terms + term, 22]`
// `float2` coefficients: exact transpose of `post_convolve_svd22`, matching
// `B_{r_m}[dy] * B_{c_m}[dx]` (with `r_m` along y and `c_m` along x).
kernel void pre_convolve_svd22_model(device float2 *model_svd [[buffer(0)]],
                                     device const float2 *model [[buffer(1)]],
                                     constant SvdTables &svd [[buffer(2)]],
                                     constant SvdModelParams &f [[buffer(3)]],
                                     uint3 tg [[threadgroup_position_in_grid]],
                                     uint tid [[thread_index_in_threadgroup]]) {
    uint z = tg.z;
    uint plane = z / f.ncomp;
    uint comp = z - plane * f.ncomp;
    if (plane >= f.planes) {
        return;
    }
    uint tg_x0 = tg.x * 32u;
    uint tg_y0 = tg.y * 32u;
    if (tg_x0 >= f.nx || tg_y0 >= f.ny) {
        return;
    }
    uint cols_out = min(32u, f.nx - tg_x0);
    uint rows_out = min(32u, f.ny - tg_y0);
    uint total_steps = rows_out + 6u;
    uint sg = tid >> 5u;
    uint lane = tid & 31u;
    ulong model_plane_base = (ulong(plane) * ulong(f.ncomp) + ulong(comp)) * f.model_cells;
    ulong out_plane_base = ulong(plane) * f.model_cells;
    threadgroup float2 tg_in[38];
    threadgroup float2 tg_x[7][5][32];
    for (uint step = 0u; step < total_steps; ++step) {
        int ay = int(tg_y0) - 3 + int(step);
        bool ay_ok = (ay >= 0 && ay < int(f.ny));
        uint ay_slot = step % 7u;
        if (ay_ok && tid < cols_out + 6u) {
            int ax = int(tg_x0) - 3 + int(tid);
            if (ax >= 0 && ax < int(f.nx)) {
                tg_in[tid] = model[model_plane_base + ulong(ay) * ulong(f.nx) + ulong(ax)];
            } else {
                tg_in[tid] = float2(0.0f);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        if (tid < cols_out) {
            if (ay_ok) {
                for (uint c = 0u; c < 5u; ++c) {
                    float2 xc = float2(0.0f);
                    for (uint k = 0u; k < 7u; ++k) {
                        xc += tg_in[tid + k] * svd.b[c * 7u + k];
                    }
                    tg_x[ay_slot][c][tid] = xc;
                }
            } else {
                for (uint c = 0u; c < 5u; ++c) {
                    tg_x[ay_slot][c][tid] = float2(0.0f);
                }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        if (step >= 6u) {
            uint y = tg_y0 + (step - 6u);
            ulong row_out_base = out_plane_base + ulong(y) * ulong(f.nx);
            for (uint dx = sg; dx < cols_out; dx += 2u) {
                if (lane < 22u) {
                    uint r_m = svd.mode_r[lane];
                    uint c_m = svd.mode_c[lane];
                    float2 acc_m = float2(0.0f);
                    for (uint k = 0u; k < 7u; ++k) {
                        uint s_idx = (step - 6u + k) % 7u;
                        acc_m += tg_x[s_idx][c_m][dx] * svd.b[r_m * 7u + k];
                    }
                    ulong out_at = ((row_out_base + ulong(tg_x0 + dx)) * ulong(f.ncomp) + ulong(comp)) * 22UL + ulong(lane);
                    model_svd[out_at] = acc_m;
                }
            }
        }
    }
}

// Single-cell coalesced `M = 22` forward gather: one `float2` load per
// `(gpol, term)` on each of the 22 active SIMD lanes, one `fma` per term, and
// one `simd_sum` per visibility polarization.
static inline void gather_svd22_model_simd(Sample s, device const float2 *inverse_norms,
                                           uint index, device const float2 *model_svd,
                                           constant SvdTables &svd, constant Params &p,
                                           uint lane, thread float2 *predicted) {
    if ((s.flags & PREDICTS) == 0u) {
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            predicted[vpol] = float2(0.0f);
        }
        return;
    }
    int2 model_origin = s.origin + int2(p.tile_origin) - int2(p.model_origin);
    int mcx = model_origin.x + 3;
    int mcy = model_origin.y + 3;
    if (mcx < 0 || mcy < 0 || mcx >= int(p.model_shape.x) || mcy >= int(p.model_shape.y)) {
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            predicted[vpol] = float2(0.0f);
        }
        return;
    }
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    float w_m = 0.0f;
    if (lane < 22u) {
        uint r_m = svd.mode_r[lane];
        uint c_m = svd.mode_c[lane];
        w_m = svd.a[uint(s.fine.y) * 5u + r_m] * svd.a[uint(s.fine.x) * 5u + c_m];
        if (w_m != 0.0f) {
            uint w_positive = (s.flags >> 1u) & 1u;
            constant RouteTable &routes = p.forward[w_positive];
            ulong model_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
            uint ncomp = 4u * p.model_terms;
            uint nterms = eff_term_count(p);
            ulong cell = ulong(s.model_plane) * model_cells
                       + ulong(mcy) * ulong(p.model_shape.x)
                       + ulong(mcx);
            ulong m_base = cell * ulong(ncomp) * 22UL + ulong(lane);
            for (uint r = 0u; r < routes.count; ++r) {
                ulong at = m_base + ulong(uint(routes.gpol[r]) * p.model_terms) * 22UL;
                float2 m_sum = model_svd[at];
                if (FC_NTERMS == 2u) {
                    m_sum += model_svd[at + 22UL] * s.spectral;
                } else if (FC_NTERMS == 0u && nterms > 1u) {
                    float power = s.spectral;
                    for (uint term = 1u; term < nterms; ++term) {
                        at += 22UL;
                        m_sum += model_svd[at] * power;
                        power *= s.spectral;
                    }
                }
                uchar mask = routes.vpols[r];
                for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                    if ((mask >> vpol) & 1u) {
                        sums[vpol] += m_sum;
                    }
                }
            }
        }
    }
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol] * w_m);
        if (conj_pred) {
            sum = cconj(sum);
        }
        predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
    }
}

kernel void residual_svd22(device const Sample *samples [[buffer(0)]],
                           device const float2 *values [[buffer(1)]],
                           device const float *weights [[buffer(2)]],
                           device const Table *tables [[buffer(3)]],
                           device const float *rows [[buffer(4)]],
                           device const float2 *dense [[buffer(5)]],
                           device atomic_float *grid [[buffer(6)]],
                           constant Params &p [[buffer(7)]],
                           device const float2 *model [[buffer(9)]],
                           device const float2 *inverse_norms [[buffer(10)]],
                           device const uint *order [[buffer(11)]],
                           device atomic_int *grid_lo [[buffer(13)]],
                           device atomic_int *grid_hi [[buffer(14)]],
                           device const float *block_scales [[buffer(15)]],
                           device atomic_uint *overflow_flag [[buffer(16)]],
                           constant SvdTables &svd [[buffer(18)]],
                           device atomic_uint *hi_keys [[buffer(19)]],
                           device atomic_int *hi_vals [[buffer(20)]],
                           device atomic_uint *hi_meta [[buffer(21)]],
                           device const float2 *model_svd [[buffer(22)]],
                           threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                           uint group [[threadgroup_position_in_grid]],
                           uint simdgroup [[simdgroup_index_in_threadgroup]],
                           uint simdgroups [[simdgroups_per_threadgroup]],
                           uint simd_lane [[thread_index_in_simdgroup]],
                           uint simd_width [[threads_per_simdgroup]]) {
    (void)grid;
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    float2 res[MAX_POLS];
    if (FC_SVD22_MODEL) {
        gather_svd22_model_simd(prediction, inverse_norms, index, model_svd, svd, p, simd_lane, res);
    } else {
        gather_simd(prediction, forward, inverse_norms, index, rows, dense, model, p,
                    simd_lane, simd_width, nullptr, false, res);
    }
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            res[vpol] = values[index * p.npol + vpol] - res[vpol] * weights[index * p.npol + vpol];
        }
        build_spread_state(s, res, weights, index, p, *st);
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    SvdAccCtx acc = {grid_lo, grid_hi, hi_keys, hi_vals, hi_meta, block_scales, overflow_flag};
    spread_svd22_from_state(s, acc, p, svd, simd_lane, *st);
}

// Single-pass `predict_and_grid_residual` using `M = 22` SVD gather + spread.
kernel void predict_and_grid_residual_svd22(device const Sample *samples [[buffer(0)]],
                                            device const float2 *values [[buffer(1)]],
                                            device const float *weights [[buffer(2)]],
                                            device const Table *tables [[buffer(3)]],
                                            device const float *rows [[buffer(4)]],
                                            device const float2 *dense [[buffer(5)]],
                                            device atomic_float *grid [[buffer(6)]],
                                            constant Params &p [[buffer(7)]],
                                            device const PredictOutRecord *pred_out [[buffer(8)]],
                                            device const float2 *model [[buffer(9)]],
                                            device const float2 *inverse_norms [[buffer(10)]],
                                            device const uint *order [[buffer(11)]],
                                            device float2 *native_out [[buffer(12)]],
                                            device atomic_int *grid_lo [[buffer(13)]],
                                            device atomic_int *grid_hi [[buffer(14)]],
                                            device const float *block_scales [[buffer(15)]],
                                            device atomic_uint *overflow_flag [[buffer(16)]],
                                            constant SvdTables &svd [[buffer(18)]],
                                            device atomic_uint *hi_keys [[buffer(19)]],
                                            device atomic_int *hi_vals [[buffer(20)]],
                                            device atomic_uint *hi_meta [[buffer(21)]],
                                            device const float2 *model_svd [[buffer(22)]],
                                            threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                                            uint group [[threadgroup_position_in_grid]],
                                            uint simdgroup [[simdgroup_index_in_threadgroup]],
                                            uint simdgroups [[simdgroups_per_threadgroup]],
                                            uint simd_lane [[thread_index_in_simdgroup]],
                                            uint simd_width [[threads_per_simdgroup]]) {
    (void)grid;
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward, p);
    float2 pred[MAX_POLS];
    if (FC_SVD22_MODEL) {
        gather_svd22_model_simd(prediction, inverse_norms, index, model_svd, svd, p, simd_lane, pred);
    } else {
        gather_simd(prediction, forward, inverse_norms, index, rows, dense, model, p,
                    simd_lane, simd_width, nullptr, false, pred);
    }
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        PredictOutRecord po = pred_out[index];
        if (po.cell != NO_CELL) {
            ulong dst = ulong(po.cell) * p.npol;
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                native_out[dst + vpol] = cmul(pred[vpol], po.phasor);
            }
        }
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
        }
        build_spread_state(s, pred, weights, index, p, *st);
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    SvdAccCtx acc = {grid_lo, grid_hi, hi_keys, hi_vals, hi_meta, block_scales, overflow_flag};
    spread_svd22_from_state(s, acc, p, svd, simd_lane, *st);
}

kernel void linear_cube_residual_svd22(device const Sample *samples [[buffer(0)]],
                                       device const float2 *values [[buffer(1)]],
                                       device const float *weights [[buffer(2)]],
                                       device const Table *tables [[buffer(3)]],
                                       device const float *rows [[buffer(4)]],
                                       device const float2 *dense [[buffer(5)]],
                                       device atomic_float *grid [[buffer(6)]],
                                       constant Params &p [[buffer(7)]],
                                       device const LinearPairRecord *pairs [[buffer(8)]],
                                       device const float2 *model [[buffer(9)]],
                                       device const uint *order [[buffer(11)]],
                                       device atomic_int *grid_lo [[buffer(13)]],
                                       device atomic_int *grid_hi [[buffer(14)]],
                                       device const float *block_scales [[buffer(15)]],
                                       device atomic_uint *overflow_flag [[buffer(16)]],
                                       constant SvdTables &svd [[buffer(18)]],
                                       device atomic_uint *hi_keys [[buffer(19)]],
                                       device atomic_int *hi_vals [[buffer(20)]],
                                       device atomic_uint *hi_meta [[buffer(21)]],
                                       threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                                       uint group [[threadgroup_position_in_grid]],
                                       uint simdgroup [[simdgroup_index_in_threadgroup]],
                                       uint simdgroups [[simdgroups_per_threadgroup]],
                                       uint simd_lane [[thread_index_in_simdgroup]],
                                       uint simd_width [[threads_per_simdgroup]]) {
    (void)grid;
    uint slot = group * simdgroups + simdgroup;
    if (slot >= p.samples) {
        return;
    }
    uint index = sample_index(p, order, slot);
    Sample s = samples[index];
    LinearPairRecord lp = pairs[index];
    float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    if ((s.flags & PREDICTS) != 0u) {
        Table t0 = tables[s.prediction_table];
        Sample s0 = s;
        s0.fine = s.prediction_fine;
        bool rev0 = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
        gather_model_simd(s0, t0, lp.p0_origin, (s.flags >> 1u) & 1u,
                          (s.flags & CONJUGATE_FORWARD) != 0u,
                          FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u),
                          rev0, lp.p0_alpha, rows, dense, model, p,
                          simd_lane, simd_width, nullptr, false, pred);
    }
    if ((s.flags & P1_PREDICTS) != 0u) {
        uint t1_idx = as_type<uint>(s.spectral);
        Table t1 = tables[t1_idx];
        Sample s1 = s;
        s1.fine = lp.p1_fine;
        s1.model_plane = lp.p1_plane;
        bool rev1 = FC_HALF_PLANE && ((s.flags & P1_REVERSE_TAPS_FORWARD) != 0u);
        gather_model_simd(s1, t1, lp.p1_origin, (s.flags >> 11u) & 1u,
                          (s.flags & P1_CONJUGATE_FORWARD) != 0u,
                          FC_HALF_PLANE && ((s.flags & P1_CONJUGATE_PREDICTED) != 0u),
                          rev1, lp.p1_alpha, rows, dense, model, p,
                          simd_lane, simd_width, nullptr, false, pred);
    }
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    if (simd_lane == 0u) {
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * weights[index * p.npol + vpol];
        }
        build_spread_state(s, pred, weights, index, p, *st);
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    SvdAccCtx acc = {grid_lo, grid_hi, hi_keys, hi_vals, hi_meta, block_scales, overflow_flag};
    spread_svd22_from_state(s, acc, p, svd, simd_lane, *st);
}

kernel void rescale_svd22_block(device int *lo [[buffer(0)]],
                                device int *hi [[buffer(1)]],
                                constant SvdRescaleParams &p [[buffer(2)]],
                                uint2 pos [[thread_position_in_grid]]) {
    uint dx = pos.x / 22u;
    uint m = pos.x - dx * 22u;
    if (dx >= p.width || pos.y >= p.height || p.delta == 0u) {
        return;
    }
    ulong cell = ulong(p.plane) * p.tile_cells
               + ulong(p.y0 + pos.y) * ulong(p.nx)
               + ulong(p.x0 + dx);
    ulong base = cell * ulong(p.ncomp) * 22UL + ulong(m);
    for (uint s = 0u; s < p.slot_count; ++s) {
        ulong at = base + ulong(p.slot_base + s) * 22UL;
        if (p.delta >= 64u) {
            lo[at] = 0;
            if (p.has_hi != 0u) {
                hi[at] = 0;
            }
            continue;
        }
        if (p.has_hi != 0u) {
            long total = (long(hi[at]) << 32) + long(lo[at]);
            bool neg = total < 0L;
            ulong mag = neg ? (0UL - ulong(total)) : ulong(total);
            ulong shifted = (mag + (1UL << (p.delta - 1u))) >> p.delta;
            ulong rbits = neg ? (0UL - shifted) : shifted;
            int new_lo = int(uint(rbits));
            int new_hi = int(rbits >> 32u) + ((new_lo < 0) ? 1 : 0);
            lo[at] = new_lo;
            hi[at] = new_hi;
        } else if (p.delta >= 32u) {
            lo[at] = 0;
        } else {
            int v = lo[at];
            bool neg = v < 0;
            uint mag = neg ? (0u - uint(v)) : uint(v);
            uint shifted = (mag + (1u << (p.delta - 1u))) >> p.delta;
            lo[at] = neg ? int(0u - shifted) : int(shifted);
        }
    }
}

kernel void post_convolve_svd22(device float *pub [[buffer(0)]],
                                device const int *lo [[buffer(1)]],
                                device const int *hi [[buffer(2)]],
                                device const float *inv_scales [[buffer(3)]],
                                constant SvdTables &svd [[buffer(4)]],
                                constant SvdPostParams &f [[buffer(5)]],
                                uint3 tg [[threadgroup_position_in_grid]],
                                uint tid [[thread_index_in_threadgroup]]) {
    uint comp = tg.z;
    if (comp >= f.ncomp) {
        return;
    }
    uint gpol;
    uint term;
    uint is_imag;
    bool zero_imag = false;
    if (f.layout_code == 3u) {
        gpol = comp / 7u;
        uint slot = comp - gpol * 7u;
        if (slot < 4u) {
            term = slot >> 1u;
            is_imag = slot & 1u;
        } else {
            term = slot - 2u;
            is_imag = 0u;
            zero_imag = true;
        }
    } else {
        uint cpg = 2u * f.terms;
        gpol = comp / cpg;
        uint rem = comp - gpol * cpg;
        term = rem >> 1u;
        is_imag = rem & 1u;
    }
    uint block = (f.plane * f.gpols + gpol) * f.terms + term;
    float inv_scale = inv_scales[block];
    if (inv_scale == 0.0f) {
        return;
    }
    uint tg_x0 = f.x0 + tg.x * 64u;
    uint tg_y0 = f.y0 + tg.y * 32u;
    if (tg_x0 >= f.x1 || tg_y0 >= f.y1) {
        return;
    }
    threadgroup float tg_in[70][22];
    threadgroup float tg_x[7][5][64];
    uint sg = tid >> 5u;
    uint lane = tid & 31u;
    uint rows_out = min(32u, f.y1 - tg_y0);
    uint total_steps = rows_out + 6u;
    ulong plane_base = ulong(f.plane) * f.tile_cells;
    ulong block_base = 2UL * ulong(block) * f.tile_cells;
    for (uint step = 0u; step < total_steps; ++step) {
        int ay = int(tg_y0) - 3 + int(step);
        bool ay_ok = (ay >= 0 && ay < int(f.ny));
        uint ay_slot = step % 7u;
        if (ay_ok) {
            ulong row_base = plane_base + ulong(ay) * ulong(f.nx);
            for (uint col = sg; col < 70u; col += 2u) {
                int ax = int(tg_x0) - 3 + int(col);
                if (lane < 22u) {
                    if (ax >= 0 && ax < int(f.nx)) {
                        ulong at = ((row_base + ulong(ax)) * ulong(f.ncomp) + ulong(comp)) * 22UL + ulong(lane);
                        float val;
                        if (f.has_hi != 0u) {
                            long total = (long(hi[at]) << 32) + long(lo[at]);
                            bool neg = total < 0L;
                            ulong mag = neg ? (0UL - ulong(total)) : ulong(total);
                            val = float(mag);
                            if (neg) {
                                val = -val;
                            }
                        } else {
                            val = float(lo[at]);
                        }
                        tg_in[col][lane] = val * inv_scale;
                    } else {
                        tg_in[col][lane] = 0.0f;
                    }
                }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        if (ay_ok) {
            for (uint r = 0u; r < 5u; ++r) {
                float xr = 0.0f;
                for (uint c = 0u; c < 5u; ++c) {
                    int m = svd.map[r * 5u + c];
                    if (m >= 0) {
                        for (uint k = 0u; k < 7u; ++k) {
                            xr += tg_in[tid + k][m] * svd.b[c * 7u + (6u - k)];
                        }
                    }
                }
                tg_x[ay_slot][r][tid] = xr;
            }
        } else {
            for (uint r = 0u; r < 5u; ++r) {
                tg_x[ay_slot][r][tid] = 0.0f;
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        if (step >= 6u) {
            uint y = tg_y0 + (step - 6u);
            uint x = tg_x0 + tid;
            if (x >= f.x0 && x < f.x1 && y >= f.y0 && y < f.y1) {
                float sum = 0.0f;
                for (uint k = 0u; k < 7u; ++k) {
                    uint s_idx = (step - 6u + k) % 7u;
                    uint ty = 6u - k;
                    for (uint r = 0u; r < 5u; ++r) {
                        sum += tg_x[s_idx][r][tid] * svd.b[r * 7u + ty];
                    }
                }
                ulong out_at = block_base + 2UL * (ulong(y) * ulong(f.nx) + ulong(x)) + ulong(is_imag);
                pub[out_at] = sum;
                if (zero_imag) {
                    pub[out_at + 1UL] = 0.0f;
                }
            }
        }
    }
}
