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
//   - FC_QUADRANT_CF (true = de-interleaved 16 x (hx+1) x (hy+1) quarter-plane
//     dense CF layout for scalar oversampling-4 even-quadrant kernels).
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
constant bool FC_QUADRANT_CF [[function_constant(14)]];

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
    uchar conj_gpol[4];     // conjugate-partner gpol under half-plane reflection (u < 0)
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

static inline uchar mapped_gpol(constant Params &p, uchar gpol, bool reflected) {
    return (FC_HALF_PLANE && reflected) ? p.conj_gpol[gpol] : gpol;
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
    if (FC_QUADRANT_CF) {
        uint sx = t.support.x;
        uint sy = t.support.y;
        uint rx = (FC_HALF_PLANE && reverse_taps) ? (sx - 1u - ix) : ix;
        uint ry = (FC_HALF_PLANE && reverse_taps) ? (sy - 1u - iy) : iy;
        int hx = int(sx >> 1u);
        int hy = int(sy >> 1u);
        int fx = int(s.fine.x) - 2;
        int fy = int(s.fine.y) - 2;
        uint qx_len = uint(hx + 1);
        ulong qstride = ulong(qx_len) * ulong(hy + 1);
        ulong y_off_pos = ulong(t.offset) + ulong((uint(fy) & 3u) << 2u) * qstride;
        ulong y_off_neg = ulong(t.offset) + ulong((uint(-fy) & 3u) << 2u) * qstride;
        ulong x_off_pos = ulong(uint(fx) & 3u) * qstride;
        ulong x_off_neg = ulong(uint(-fx) & 3u) * qstride;
        int px = int(rx) * 4 + (fx - hx * 4);
        int py = int(ry) * 4 + (fy - hy * 4);
        uint qx = uint(abs(px)) >> 2u;
        uint qy = uint(abs(py)) >> 2u;
        ulong qbase = ((py >= 0) ? y_off_pos : y_off_neg)
                    + ((px >= 0) ? x_off_pos : x_off_neg);
        float2 tap = dense[qbase + ulong(qy * qx_len + qx)];
        return conjugate ? cconj(tap) : tap;
    }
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
