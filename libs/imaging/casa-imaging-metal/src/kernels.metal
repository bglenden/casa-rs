// SPDX-License-Identifier: LGPL-3.0-or-later
//
// The operator's kernel contract on the device. The host has
// already located every sample (GridGeometry::locate), checked its support
// against the tile, and computed each visibility polarization's inverse
// kernel norm and sumwt; the kernels spread, gather and form residuals.
//
// Kernels come in SIMD-group (`spread`, `predict`, `residual`) and single-lane
// (`spread_single`, `predict_single`, `residual_single`) entry points. SIMD
// kernels collaborate across a SIMD group to tabulate separable pointing-ramp
// factors per axis in threadgroup(0) before entering tap loops; spread and
// residual also hold per-sample route/power state in threadgroup(1) to keep
// thread register pressure low. Single-lane kernels walk small supports row by
// row with complex recurrence. Grids are interleaved complex f32 in
// [plane][pol][term][y][x], updated with relaxed atomic adds.

#include <metal_stdlib>
using namespace metal;

#define MAX_TERMS 16
#define MAX_POLS 4
#define MAX_ROUTES 16

// Sample::flags bit 2: the support lies wholly on the grid, so a prediction
// gathers it; a mosaic predicts zero for a support that overruns the grid.
#define PREDICTS 4u
#define CONJUGATE_ADJOINT 16u
#define CONJUGATE_FORWARD 32u

struct Sample {
    int2 origin;       // first tap, relative to the accumulator tile
    ushort2 fine;      // fine-offset rows ox, oy
    uint plane;        // accumulator-local plane
    uint model_plane;  // model-local plane
    uint table;        // kernel table
    float spectral;    // Taylor variable
    uint flags;        // bit 0: gridding w > 0; bit 1: prediction w > 0; bit 2: PREDICTS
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
    uint stride;            // thread t serves sample t * stride mod samples; 0: sample t
    uint2 tile_shape;
    uint2 tile_origin;
    uint2 grid_shape;
    RouteTable adjoint[2];  // [w > 0]
    RouteTable forward[2];
    ulong compensation;
    uint ramp_stride;       // float2 slots per SIMD group in threadgroup(0)
    uint psf_term_base;     // first PSF term for a fused data+PSF spread
    uint psf_term_count;    // PSF term count for a fused data+PSF spread (0 otherwise)
    uint _pad;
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

// Per-SIMD-group spread route & Taylor-power state in threadgroup(1) (240 B).
struct SimdSpreadState {
    float2 carried[MAX_ROUTES];
    float powers[MAX_TERMS];
    uchar gpol[MAX_ROUTES];
    uchar mueller[MAX_ROUTES];
    uint used;
    uint _pad[3];
};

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
    return (t.dense != 0u) && (s.gradient.x != 0.0f || s.gradient.y != 0.0f);
}

// Evaluate `e^{i k_x g_x}` (`0..sx`) and `e^{i k_y g_y}` (`sx..sx + sy`)
// collaboratively across the sample's SIMD group into `tg_rx` without barrier.
static inline bool fill_axis_ramp_entries(Sample s, Table t, uint lane, uint width,
                                          threadgroup float2 *tg_rx) {
    if (!has_ramp(s, t)) {
        return false;
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float shift = (s.flags & (1u << 3)) != 0u ? 1.0f : 0.0f;
    float off_x = (float(s.fine.x) - mid - shift) / float(t.oversampling);
    float off_y = (float(s.fine.y) - mid - shift) / float(t.oversampling);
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
                                  threadgroup float2 *tg_rx) {
    bool ramped = fill_axis_ramp_entries(s, t, lane, width, tg_rx);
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

static inline SingleRamp init_single_ramp(Sample s, Table t) {
    SingleRamp r;
    r.active = has_ramp(s, t);
    r.row = float2(1.0f, 0.0f);
    r.step_x = float2(1.0f, 0.0f);
    r.step_y = float2(1.0f, 0.0f);
    if (!r.active) {
        return r;
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    float mid = float((uint(t.oversampling) + 1u) / 2u);
    float shift = (s.flags & (1u << 3)) != 0u ? 1.0f : 0.0f;
    float kx0 = -float(int(sx / 2u)) + (float(s.fine.x) - mid - shift) / float(t.oversampling);
    float ky0 = -float(int(sy / 2u)) + (float(s.fine.y) - mid - shift) / float(t.oversampling);
    r.row = cis(kx0 * s.gradient.x + ky0 * s.gradient.y);
    r.step_x = sx > 1u ? cis(s.gradient.x) : float2(1.0f, 0.0f);
    r.step_y = sy > 1u ? cis(s.gradient.y) : float2(1.0f, 0.0f);
    return r;
}

// The kernel set chooses conjugation independently of Mueller routing.
static inline float2 tap_value_base(Table t, device const float *rows, device const float2 *dense,
                                    Sample s, uint mueller, uint ix, uint iy, bool conjugate) {
    if (t.dense == 0u) {
        uint support = t.support.x;
        float wx = rows[t.offset + uint(s.fine.x) * support + ix];
        float wy = rows[t.offset + uint(s.fine.y) * support + iy];
        return float2(wx * wy, 0.0f);
    }
    uint sx = t.support.x;
    uint sy = t.support.y;
    uint fine_centre = (uint(t.oversampling) + 1u) / 2u;
    uint fine_rows = 2u * fine_centre + 1u;
    ulong tile = (ulong(s.fine.y) * ulong(fine_rows) + ulong(s.fine.x))
                     * ulong(t.mueller_planes) + ulong(mueller);
    float2 tap = dense[ulong(t.offset) + tile * ulong(sx * sy) + ulong(iy * sx + ix)];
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

// Matches Fold in backend/compensation.rs. One z slice per active
// [plane, polarization, term]. Correction grids keep their full stride.
struct Fold {
    ulong count;
    uint offset, width, row_stride, block_stride, terms, active_terms;
};

kernel void fold_grid(device float *grid [[buffer(0)]], constant Fold &f [[buffer(1)]],
                      uint3 pos [[thread_position_in_grid]]) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    if (pos.x < f.width) {
        uint block = (pos.z / f.active_terms) * f.terms + pos.z % f.active_terms;
        uint index = f.offset + block * f.block_stride + pos.y * f.row_stride + pos.x;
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
}

static inline void build_spread_state(Sample s, thread const float2 *values,
                                      device const float *weights, uint index,
                                      constant Params &p,
                                      threadgroup SimdSpreadState &st) {
    uint w_positive = s.flags & 1u;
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
            st.carried[used] = sum;
            st.gpol[used] = routes.gpol[r];
            st.mueller[used] = routes.mueller[r];
            used += 1;
        }
    }
    st.used = used;
    float power = 1.0f;
    for (uint term = 0; term < p.term_count; ++term) {
        st.powers[term] = power;
        power *= s.spectral;
    }
}

static inline void spread_simd_from_state(Sample s, Table t,
                                          device const float *rows, device const float2 *dense,
                                          device atomic_float *grid, constant Params &p,
                                          uint lane, uint width,
                                          threadgroup const float2 *tg_rx, bool ramped,
                                          threadgroup const SimdSpreadState &st) {
    uint used = st.used;
    if (used == 0u) {
        return;
    }
    uint sx = t.support.x;
    uint sy = support_y(t);
    ushort4 clip = ushort4(
        ushort(clamp(s.clip_low.x - s.origin.x, 0, int(sx))),
        ushort(clamp(s.clip_high.x - s.origin.x, 0, int(sx))),
        ushort(clamp(s.clip_low.y - s.origin.y, 0, int(sy))),
        ushort(clamp(s.clip_high.y - s.origin.y, 0, int(sy))));
    uint taps = sx * sy;
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    bool real_only = (p.weighted != 0u) && (t.dense == 0u);
    for (uint k = lane; k < taps; k += width) {
        uint ix = k % sx;
        uint iy = k / sx;
        if (ix < clip.x || ix >= clip.y || iy < clip.z || iy >= clip.w) {
            continue;
        }
        ulong cell = ulong(s.origin.y + int(iy)) * ulong(p.tile_shape.x) + ulong(s.origin.x + int(ix));
        float2 ramp = ramped ? cmul(tg_rx[ix], tg_rx[sx + iy]) : float2(1.0f, 0.0f);
        uint last_m = 0xffffffffu;
        float2 cached_tap = float2(0.0f);
        for (uint r = 0; r < used; ++r) {
            uint m = uint(st.mueller[r]);
            if (m != last_m) {
                cached_tap = tap_value_base(t, rows, dense, s, m, ix, iy, conjugate);
                if (ramped) {
                    cached_tap = cmul(cached_tap, ramp);
                }
                last_m = m;
            }
            ulong at = 2 * (ulong((s.plane * p.gpols + uint(st.gpol[r])) * p.terms + p.term_base) * tile_cells + cell);
            if (real_only) {
                float base = st.carried[r].x * cached_tap.x;
                for (uint term = 0; term < p.term_count; ++term) {
                    accumulate(grid, at, base * st.powers[term], p.compensation);
                    at += 2 * tile_cells;
                }
            } else {
                float2 contribution = cmul(st.carried[r], cached_tap);
                for (uint term = 0; term < p.term_count; ++term) {
                    float2 value = contribution * st.powers[term];
                    accumulate(grid, at, value.x, p.compensation);
                    accumulate(grid, at + 1, value.y, p.compensation);
                    at += 2 * tile_cells;
                }
            }
        }
    }
}

static inline void spread_single_values(Sample s, Table t, thread const float2 *values,
                                        device const float *weights, uint index,
                                        device const float *rows, device const float2 *dense,
                                        device atomic_float *grid, constant Params &p,
                                        SingleRamp ramp) {
    uint w_positive = s.flags & 1u;
    constant RouteTable &routes = p.adjoint[w_positive];
    float2 carried[MAX_ROUTES];
    uchar gpols[MAX_ROUTES];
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
            carried[used] = sum;
            gpols[used] = routes.gpol[r];
            muellers[used] = routes.mueller[r];
            used += 1;
        }
    }
    if (used == 0u) {
        return;
    }
    float powers[MAX_TERMS];
    spectral_powers(s.spectral, p.term_count, powers);
    uint sx = t.support.x;
    uint sy = support_y(t);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    int y0 = max(0, s.clip_low.y - s.origin.y);
    int y1 = min(int(sy), s.clip_high.y - s.origin.y);
    int x0 = max(0, s.clip_low.x - s.origin.x);
    int x1 = min(int(sx), s.clip_high.x - s.origin.x);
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
                        float base = carried[r].x * tap;
                        ulong at = 2 * (ulong((s.plane * p.gpols + uint(gpols[r])) * p.terms + p.term_base) * tile_cells + cell);
                        for (uint term = 0; term < p.term_count; ++term) {
                            accumulate(grid, at, base * powers[term], p.compensation);
                            at += 2 * tile_cells;
                        }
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
                        float2 contribution = carried[r] * tap;
                        ulong at = 2 * (ulong((s.plane * p.gpols + uint(gpols[r])) * p.terms + p.term_base) * tile_cells + cell);
                        for (uint term = 0; term < p.term_count; ++term) {
                            float2 value = contribution * powers[term];
                            accumulate(grid, at, value.x, p.compensation);
                            accumulate(grid, at + 1, value.y, p.compensation);
                            at += 2 * tile_cells;
                        }
                    }
                }
            }
        }
        return;
    }
    bool conjugate = (s.flags & CONJUGATE_ADJOINT) != 0u;
    for (uint iy = 0; iy < sy; ++iy) {
        int y = s.origin.y + int(iy);
        if (y >= s.clip_low.y && y < s.clip_high.y) {
            float2 cur = ramp.row;
            ulong row_cell = ulong(y) * ulong(p.tile_shape.x);
            for (uint ix = 0; ix < sx; ++ix) {
                int x = s.origin.x + int(ix);
                if (x >= s.clip_low.x && x < s.clip_high.x) {
                    ulong cell = row_cell + ulong(x);
                    uint last_m = 0xffffffffu;
                    float2 cached_tap = float2(0.0f);
                    for (uint r = 0; r < used; ++r) {
                        uint m = uint(muellers[r]);
                        if (m != last_m) {
                            cached_tap = tap_value_base(t, rows, dense, s, m, ix, iy, conjugate);
                            if (ramp.active) {
                                cached_tap = cmul(cached_tap, cur);
                            }
                            last_m = m;
                        }
                        float2 contribution = cmul(carried[r], cached_tap);
                        ulong at = 2 * (ulong((s.plane * p.gpols + uint(gpols[r])) * p.terms + p.term_base) * tile_cells + cell);
                        for (uint term = 0; term < p.term_count; ++term) {
                            float2 value = contribution * powers[term];
                            accumulate(grid, at, value.x, p.compensation);
                            accumulate(grid, at + 1, value.y, p.compensation);
                            at += 2 * tile_cells;
                        }
                    }
                }
                if (ramp.active) {
                    cur = cmul(cur, ramp.step_x);
                }
            }
        }
        if (ramp.active) {
            ramp.row = cmul(ramp.row, ramp.step_y);
        }
    }
}

static inline void gather_tap_ramped(Sample s, Table t, device const float *rows,
                                     device const float2 *dense, device const float2 *model,
                                     constant Params &p, constant RouteTable &routes,
                                     thread const ulong *bases, ulong grid_cells,
                                     uint ix, uint iy, ulong cell, bool conjugate,
                                     bool apply_ramp, float2 ramp, thread float2 *sums) {
    for (uint r = 0; r < routes.count; ++r) {
        float2 tap = tap_value_base(t, rows, dense, s, uint(routes.mueller[r]), ix, iy, conjugate);
        if (apply_ramp) {
            tap = cmul(tap, ramp);
        }
        tap = cconj(tap);
        float2 gathered = float2(0.0f);
        ulong at = bases[r] + cell;
        float power = 1.0f;
        for (uint term = 0; term < p.term_count; ++term) {
            gathered += cmul(tap, model[at]) * power;
            at += grid_cells;
            power *= s.spectral;
        }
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
    uint2 origin = uint2(s.origin);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.grid_shape.x) * ulong(p.grid_shape.y);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * p.gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    for (uint k = lane; k < sx * sy; k += width) {
        uint ix = k % sx;
        uint iy = k / sx;
        ulong cell = ulong(origin.y + p.tile_origin.y + iy) * ulong(p.grid_shape.x)
                     + ulong(origin.x + p.tile_origin.x + ix);
        float2 ramp = ramped ? cmul(tg_rx[ix], tg_rx[sx + iy]) : float2(1.0f, 0.0f);
        gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                          ix, iy, cell, (s.flags & CONJUGATE_FORWARD) != 0u, ramped, ramp, sums);
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol]);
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
    uint2 origin = uint2(s.origin);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.grid_shape.x) * ulong(p.grid_shape.y);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * p.gpols + uint(routes.gpol[r])) * p.model_terms) * grid_cells;
    }
    if (t.dense == 0u && sx <= 16u) {
        float rx[16];
        ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
        ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
        for (uint ix = 0; ix < sx; ++ix) {
            rx[ix] = rows[ox_base + ulong(ix)];
        }
        float powers[MAX_TERMS];
        spectral_powers(s.spectral, p.term_count, powers);
        for (uint iy = 0; iy < sy; ++iy) {
            float wy = rows[oy_base + ulong(iy)];
            ulong row = ulong(origin.y + p.tile_origin.y + iy) * ulong(p.grid_shape.x)
                        + ulong(origin.x + p.tile_origin.x);
            for (uint ix = 0; ix < sx; ++ix) {
                float tap = rx[ix] * wy;
                ulong cell = row + ix;
                for (uint r = 0; r < routes.count; ++r) {
                    float2 gathered = float2(0.0f);
                    ulong at = bases[r] + cell;
                    for (uint term = 0; term < p.term_count; ++term) {
                        gathered += model[at] * (tap * powers[term]);
                        at += grid_cells;
                    }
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
            predicted[vpol] = cmul(sums[vpol], inverse_norms[index * p.npol + vpol]);
        }
        return;
    }
    for (uint iy = 0; iy < sy; ++iy) {
        ulong row = ulong(origin.y + p.tile_origin.y + iy) * ulong(p.grid_shape.x)
                    + ulong(origin.x + p.tile_origin.x);
        float2 cur = ramp.row;
        for (uint ix = 0; ix < sx; ++ix) {
            gather_tap_ramped(s, t, rows, dense, model, p, routes, bases, grid_cells,
                              ix, iy, row + ix, (s.flags & CONJUGATE_FORWARD) != 0u, ramp.active, cur, sums);
            if (ramp.active) {
                cur = cmul(cur, ramp.step_x);
            }
        }
        if (ramp.active) {
            ramp.row = cmul(ramp.row, ramp.step_y);
        }
    }
    for (uint vpol = 0; vpol < p.npol; ++vpol) {
        predicted[vpol] = cmul(sums[vpol], inverse_norms[index * p.npol + vpol]);
    }
}

// With `p.stride` (coprime to `p.samples`), the k-th sample slot serves
// sample k * stride mod samples, a bijection that sends neighbouring slots to
// samples far apart (#716).
static inline uint permuted_index(constant Params &p, uint slot) {
    if (p.stride != 0u && slot < p.samples) {
        return uint((ulong(slot) * ulong(p.stride)) % ulong(p.samples));
    }
    return slot;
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
                   threadgroup float2 *tg_ramp [[threadgroup(0)]],
                   threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                   uint group [[threadgroup_position_in_grid]],
                   uint simdgroup [[simdgroup_index_in_threadgroup]],
                   uint simdgroups [[simdgroups_per_threadgroup]],
                   uint simd_lane [[thread_index_in_simdgroup]],
                   uint simd_width [[threads_per_simdgroup]]) {
    uint index = permuted_index(p, group * simdgroups + simdgroup);
    if (index >= p.samples) {
        return;
    }
    Sample s = samples[index];
    Table t = tables[s.table];
    threadgroup float2 *tg_rx = tg_ramp + simdgroup * p.ramp_stride;
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    bool ramped = fill_axis_ramp_entries(s, t, simd_lane, simd_width, tg_rx);
    if (simd_lane == 0u) {
        float2 spread_vals[MAX_POLS];
        load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
        build_spread_state(s, spread_vals, weights, index, p, *st);
    }
    simdgroup_barrier(mem_flags::mem_threadgroup);
    spread_simd_from_state(s, t, rows, dense, grid, p,
                           simd_lane, simd_width, tg_rx, ramped, *st);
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
                          uint position [[thread_position_in_grid]]) {
    uint index = permuted_index(p, position);
    if (index >= p.samples) {
        return;
    }
    float2 spread_vals[MAX_POLS];
    load_spread_values(index, p, values, weights, sources, native_model, spread_vals);
    Sample s = samples[index];
    Table t = tables[s.table];
    SingleRamp ramp = init_single_ramp(s, t);
    spread_single_values(s, t, spread_vals, weights, index, rows, dense, grid, p, ramp);
}

// Fused separable single-lane spread for initial Data + PSF passes: reads each
// sample's separable taps once and accumulates both complex data terms and
// real-only PSF weight terms.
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
                                   uint position [[thread_position_in_grid]]) {
    (void)dense;
    (void)sources;
    (void)native_model;
    uint index = permuted_index(p, position);
    if (index >= p.samples) {
        return;
    }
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
    constant RouteTable &routes = p.adjoint[w_positive];
    float2 carried_data[MAX_ROUTES];
    float carried_psf[MAX_ROUTES];
    uchar gpols[MAX_ROUTES];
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
            carried_data[used] = data_sum;
            carried_psf[used] = psf_sum;
            gpols[used] = routes.gpol[r];
            used += 1;
        }
    }
    if (used == 0u) {
        return;
    }
    float powers[MAX_TERMS];
    spectral_powers(s.spectral, max(p.term_count, p.psf_term_count), powers);
    ulong tile_cells = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
    float rx[16];
    ulong ox_base = ulong(t.offset) + ulong(s.fine.x) * ulong(sx);
    ulong oy_base = ulong(t.offset) + ulong(s.fine.y) * ulong(sx);
    for (int ix = x0; ix < x1; ++ix) {
        rx[ix] = rows[ox_base + ulong(ix)];
    }
    for (int iy = y0; iy < y1; ++iy) {
        float wy = rows[oy_base + ulong(iy)];
        ulong row_cell = ulong(s.origin.y + iy) * ulong(p.tile_shape.x) + ulong(s.origin.x);
        for (int ix = x0; ix < x1; ++ix) {
            float tap = rx[ix] * wy;
            ulong cell = row_cell + ulong(ix);
            for (uint r = 0; r < used; ++r) {
                ulong pol_base = ulong(s.plane * p.gpols + uint(gpols[r])) * ulong(p.terms);
                float2 contribution = carried_data[r] * tap;
                ulong at = 2 * ((pol_base + ulong(p.term_base)) * tile_cells + cell);
                for (uint term = 0; term < p.term_count; ++term) {
                    float2 value = contribution * powers[term];
                    accumulate(grid, at, value.x, p.compensation);
                    accumulate(grid, at + 1, value.y, p.compensation);
                    at += 2 * tile_cells;
                }
                float psf_base = carried_psf[r] * tap;
                ulong pat = 2 * ((pol_base + ulong(p.psf_term_base)) * tile_cells + cell);
                for (uint term = 0; term < p.psf_term_count; ++term) {
                    accumulate(grid, pat, psf_base * powers[term], p.compensation);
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
                    constant Params &p [[buffer(7)]],
                    threadgroup float2 *tg_ramp [[threadgroup(0)]],
                    uint group [[threadgroup_position_in_grid]],
                    uint simdgroup [[simdgroup_index_in_threadgroup]],
                    uint simdgroups [[simdgroups_per_threadgroup]],
                    uint simd_lane [[thread_index_in_simdgroup]],
                    uint simd_width [[threads_per_simdgroup]]) {
    uint index = permuted_index(p, group * simdgroups + simdgroup);
    if (index >= p.samples) {
        return;
    }
    Sample s = samples[index];
    if ((s.flags & PREDICTS) == 0u) {
        if (simd_lane == 0u) {
            float2 zeros[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
            write_prediction(p, index, phasors, zeros, predicted);
        }
        return;
    }
    Table t = tables[s.table];
    threadgroup float2 *tg_rx = tg_ramp + simdgroup * p.ramp_stride;
    bool ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx);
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
                           constant Params &p [[buffer(7)]],
                           uint position [[thread_position_in_grid]]) {
    uint index = permuted_index(p, position);
    if (index >= p.samples) {
        return;
    }
    Sample s = samples[index];
    if ((s.flags & PREDICTS) == 0u) {
        float2 zeros[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
        write_prediction(p, index, phasors, zeros, predicted);
        return;
    }
    Table t = tables[s.table];
    SingleRamp ramp = init_single_ramp(s, t);
    float2 result[MAX_POLS];
    gather_single(s, t, inverse_norms, index, rows, dense, model, p, ramp, result);
    write_prediction(p, index, phasors, result, predicted);
}

// A fused residual can gather a different support around the same uv
// anchor. Both origins are relative to the accumulator tile.
static inline Sample prediction_sample(Sample s, Table grid, Table forward) {
    s.origin += int2(grid.support) / 2 - int2(forward.support) / 2;
    s.fine = s.prediction_fine;
    return s;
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
                     threadgroup float2 *tg_ramp [[threadgroup(0)]],
                     threadgroup SimdSpreadState *tg_state [[threadgroup(1)]],
                     uint group [[threadgroup_position_in_grid]],
                     uint simdgroup [[simdgroup_index_in_threadgroup]],
                     uint simdgroups [[simdgroups_per_threadgroup]],
                     uint simd_lane [[thread_index_in_simdgroup]],
                     uint simd_width [[threads_per_simdgroup]]) {
    uint index = permuted_index(p, group * simdgroups + simdgroup);
    if (index >= p.samples) {
        return;
    }
    Sample s = samples[index];
    Table t = tables[s.table];
    threadgroup float2 *tg_rx = tg_ramp + simdgroup * p.ramp_stride;
    threadgroup SimdSpreadState *st = tg_state + simdgroup;
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward);
    bool ramped = fill_axis_ramp(prediction, forward, simd_lane, simd_width, tg_rx);
    float2 res[MAX_POLS];
    gather_simd(prediction, forward, inverse_norms, index, rows, dense, model, p,
                simd_lane, simd_width, tg_rx, ramped, res);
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
    if (ramped && s.table != s.prediction_table) {
        ramped = fill_axis_ramp(s, t, simd_lane, simd_width, tg_rx);
    }
    spread_simd_from_state(s, t, rows, dense, grid, p,
                           simd_lane, simd_width, tg_rx, ramped, *st);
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
                            uint position [[thread_position_in_grid]]) {
    uint index = permuted_index(p, position);
    if (index >= p.samples) {
        return;
    }
    Sample s = samples[index];
    Table t = tables[s.table];
    Table forward = tables[s.prediction_table];
    Sample prediction = prediction_sample(s, t, forward);
    SingleRamp ramp = init_single_ramp(prediction, forward);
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
    if (ramp.active && s.table != s.prediction_table) {
        ramp = init_single_ramp(s, t);
    }
    spread_single_values(s, t, res, weights, index, rows, dense, grid, p, ramp);
}
