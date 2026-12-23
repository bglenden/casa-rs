// SPDX-License-Identifier: LGPL-3.0-or-later
// Threadgroup-tiled (`8x8` anchor -> `16x16` padded) exponential-of-semicircle
// (ES) widefield W-stacking (`wgridder`) degridding and zero-atomic cell-owned
// gridding kernels.
//
// `wstack_grid_tg` assigns one thread per padded cell (256 threads = `16x16`),
// cooperatively stages 64 samples into `~5.7 KiB` threadgroup SRAM, accumulates
// in private `float2` registers with ZERO threadgroup atomics / CAS contention,
// and flushes non-zero cells ONCE per tile chunk to global `device atomic_float`.

#include <metal_stdlib>
using namespace metal;

constant uint WSTACK_TILE_SIDE = 8u;
constant uint WSTACK_PAD_SIDE = 16u;
constant uint WSTACK_PAD_LOW = 4u;
constant uint WSTACK_PAD_CELLS = 256u; // 16 * 16
constant uint WSTACK_GRID_BATCH = 64u;
constant uint WSTACK_ORIG_MASK = 0x7fffffffu;
constant float WSTACK_INV_FRAC = 1.0f / 32768.0f;
constant float WSTACK_TAU = 6.28318530717958647692f;

// Exact `#[repr(C)]` match to `casa_imaging_operator::WStackSample` (32 bytes).
struct WStackSampleGpu {
    short u_cell;
    short u_frac;
    short v_cell;
    short v_frac;
    float w_coord;
    float spectral;
    float weight;
    float vis_re;
    float vis_im;
    uint meta;
};

// Exact `#[repr(C)]` match to `casa_imaging_operator::WStackExtraPol` (12 bytes).
struct WStackExtraPolGpu {
    float weight;
    float vis_re;
    float vis_im;
};

// One threadgroup work item covering `<= 512` samples across `<= 8` active
// `i0_w` buckets for one `8x8` UV tile `(tile_x, tile_y)` (72 bytes).
struct WStackTileWorkGpu {
    ushort tile_x;
    ushort tile_y;
    uint num_spans;
    uint starts[8];
    uint counts[8];
};

struct WStackGridParams {
    uint grid_nx;
    uint grid_ny;
    uint layer_k;
    uint w_uv;
    float beta_uv;
    float inv_half_w_uv;
    float beta_w;
    float inv_half_w_w;
    uint gpols;
    uint active_gpol;
    uint term_offset;       // Starting Taylor power (`0` for Data or first PSF chunk).
    uint active_terms;      // Number of terms handled in this dispatch (`1..=3`).
    uint mode_psf;          // `0` = Data/Residual, `1` = PSF (`V = 1` with `conj(shift_phasor)`).
    uint subtract_pred;     // `1` = subtract `weight * predicted[orig * gpols + active_gpol]`.
    uint total_work;        // Number of `WStackTileWorkGpu` items.
    float w0;               // Layer 0 coordinate in wavelengths (for PSF shift phasor).
    float dw;               // Layer spacing in wavelengths.
    float n_mid_minus_1;    // `n_mid - 1 <= 0`.
};

static inline float es_eval(float x, float beta, float inv_half_w) {
    float z = x * inv_half_w;
    float t = 1.0f - z * z;
    return (t > 0.0f) ? exp(beta * (sqrt(t) - 1.0f)) : 0.0f;
}

static inline int es_eval_taps(
    float coord,
    uint width,
    float beta,
    float inv_half_w,
    thread float *out
) {
    int i0 = int(ceil(coord - 0.5f * float(width)));
    for (uint t = 0u; t < width; ++t) {
        out[t] = es_eval(float(i0 + int(t)) - coord, beta, inv_half_w);
    }
    return i0;
}

static inline float2 wstack_cis_turns(float turns) {
    float frac = turns - rint(turns);
    float c;
    float s = precise::sincos(WSTACK_TAU * frac, c);
    return float2(c, s);
}

// Fast GPU zero-fill for `active_terms` complex `f32` layer grids.
kernel void wstack_clear_grid(
    device float2 *grid [[buffer(0)]],
    constant WStackGridParams &p [[buffer(1)]],
    uint gid [[thread_position_in_grid]]
) {
    ulong total_cells = ulong(p.active_terms) * ulong(p.grid_nx) * ulong(p.grid_ny);
    if (ulong(gid) >= total_cells) {
        return;
    }
    grid[gid] = float2(0.0f, 0.0f);
}

// ============================================================================
// Threadgroup-tiled ES Degrid (`Pass A`: layer grids -> `pred[orig * gpols + active_gpol]`)
// ============================================================================
// TG memory: `active_terms * 256 * sizeof(float2)` (`2 KiB` for 1 term, `4 KiB` for 2 terms,
// `6 KiB` for 3 terms). Race-free write to `pred_out` because every sample appears in at
// most one `WStackTileWorkGpu` per `w`-layer.
kernel void wstack_degrid_tg(
    device const float2 *layer_grids [[buffer(0)]],
    device const WStackSampleGpu *samples [[buffer(1)]],
    device const WStackTileWorkGpu *works [[buffer(2)]],
    device float2 *pred_out [[buffer(3)]],
    constant WStackGridParams &p [[buffer(4)]],
    threadgroup float2 *tg_tile [[threadgroup(0)]],
    uint tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint tg_threads [[threads_per_threadgroup]]
) {
    if (tgid >= p.total_work) {
        return;
    }
    WStackTileWorkGpu w = works[tgid];
    int ox = int(w.tile_x) * int(WSTACK_TILE_SIDE) - int(WSTACK_PAD_LOW);
    int oy = int(w.tile_y) * int(WSTACK_TILE_SIDE) - int(WSTACK_PAD_LOW);
    ulong grid_cells = ulong(p.grid_nx) * ulong(p.grid_ny);
    uint n_terms = p.active_terms;

    // Cooperatively load `16x16` padded tile for `0..n_terms` into TG SRAM.
    for (uint c = tid; c < WSTACK_PAD_CELLS; c += tg_threads) {
        uint lx = c & 15u;
        uint ly = c >> 4;
        int gx = ox + int(lx);
        int gy = oy + int(ly);
        bool in_bounds = (gx >= 0 && gx < int(p.grid_nx) && gy >= 0 && gy < int(p.grid_ny));
        ulong cell = in_bounds ? (ulong(gy) * ulong(p.grid_nx) + ulong(gx)) : 0ul;
        for (uint t = 0u; t < n_terms; ++t) {
            tg_tile[t * WSTACK_PAD_CELLS + c] =
                in_bounds ? layer_grids[ulong(t) * grid_cells + cell] : float2(0.0f, 0.0f);
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    float ku[8];
    float kv[8];
    float fk = float(p.layer_k);

    for (uint sp = 0u; sp < w.num_spans; ++sp) {
        uint start = w.starts[sp];
        uint count = w.counts[sp];
        for (uint i = tid; i < count; i += tg_threads) {
            WStackSampleGpu s = samples[start + i];
            float kw = es_eval(fk - s.w_coord, p.beta_w, p.inv_half_w_w);
            if (kw == 0.0f) {
                continue;
            }
            float ug = float(s.u_cell) + float(s.u_frac) * WSTACK_INV_FRAC;
            float vg = float(s.v_cell) + float(s.v_frac) * WSTACK_INV_FRAC;
            int iu0 = es_eval_taps(ug, p.w_uv, p.beta_uv, p.inv_half_w_uv, ku);
            int iv0 = es_eval_taps(vg, p.w_uv, p.beta_uv, p.inv_half_w_uv, kv);
            uint lx0 = uint(iu0 - ox);
            uint ly0 = uint(iv0 - oy);

            float base_pow = 1.0f;
            for (uint tp = 0u; tp < p.term_offset; ++tp) {
                base_pow *= s.spectral;
            }

            float2 acc = float2(0.0f, 0.0f);
            for (uint ty = 0u; ty < p.w_uv; ++ty) {
                float wy = kv[ty];
                uint row_c = (ly0 + ty) * WSTACK_PAD_SIDE + lx0;
                float2 row_acc = float2(0.0f, 0.0f);
                for (uint tx = 0u; tx < p.w_uv; ++tx) {
                    uint c = row_c + tx;
                    float2 g_sum = tg_tile[c] * base_pow;
                    float power = base_pow * s.spectral;
                    for (uint t = 1u; t < n_terms; ++t) {
                        g_sum += tg_tile[t * WSTACK_PAD_CELLS + c] * power;
                        power *= s.spectral;
                    }
                    row_acc += g_sum * ku[tx];
                }
                acc += row_acc * wy;
            }
            uint orig = s.meta & WSTACK_ORIG_MASK;
            ulong pred_idx = ulong(orig) * ulong(p.gpols) + ulong(p.active_gpol);
            pred_out[pred_idx] += acc * kw;
        }
    }
}

static inline void wstack_flush_cell(
    device atomic_float *grid_out,
    uint grid_nx,
    uint grid_ny,
    ulong grid_cells,
    int gx,
    int gy,
    uint n_terms,
    float2 a0,
    float2 a1,
    float2 a2
) {
    if (gx < 0 || gx >= int(grid_nx) || gy < 0 || gy >= int(grid_ny)) {
        return;
    }
    ulong cell = ulong(gy) * ulong(grid_nx) + ulong(gx);
    if (a0.x != 0.0f) {
        atomic_fetch_add_explicit(&grid_out[cell * 2ul], a0.x, memory_order_relaxed);
    }
    if (a0.y != 0.0f) {
        atomic_fetch_add_explicit(&grid_out[cell * 2ul + 1ul], a0.y, memory_order_relaxed);
    }
    if (n_terms > 1u) {
        ulong b1 = (grid_cells + cell) * 2ul;
        if (a1.x != 0.0f) {
            atomic_fetch_add_explicit(&grid_out[b1], a1.x, memory_order_relaxed);
        }
        if (a1.y != 0.0f) {
            atomic_fetch_add_explicit(&grid_out[b1 + 1ul], a1.y, memory_order_relaxed);
        }
    }
    if (n_terms > 2u) {
        ulong b2 = (2ul * grid_cells + cell) * 2ul;
        if (a2.x != 0.0f) {
            atomic_fetch_add_explicit(&grid_out[b2], a2.x, memory_order_relaxed);
        }
        if (a2.y != 0.0f) {
            atomic_fetch_add_explicit(&grid_out[b2 + 1ul], a2.y, memory_order_relaxed);
        }
    }
}

// ============================================================================
// Zero-Atomic 4-Quadrant Cell-Owned Register ES Grid (`Pass B`: Data/Residual/PSF)
// ============================================================================
// Dispatched with 64 threads/TG (2 SIMD groups; thread `(cx, cy) ∈ 8x8` owns
// the 4 quadrant cells `(cx, cy)`, `(cx+8, cy)`, `(cx, cy+8)`, `(cx+8, cy+8)`
// of the `16x16` padded tile). For every `w_uv <= 8` sample, at most ONE of the
// 4 quadrant cells lies inside `[lx0..lx0+w_uv) x [ly0..ly0+w_uv)`, giving 100%
// SIMD utilization in BOTH Phase 1 (64/64 threads evaluating ES taps in parallel)
// AND Phase 2 (64/64 threads accumulating in branchless private `float2`
// registers with ZERO threadgroup atomics), flushing non-zero cells ONCE per TG.
kernel void wstack_grid_tg(
    device const WStackSampleGpu *samples [[buffer(0)]],
    device const WStackExtraPolGpu *extra_pols [[buffer(1)]],
    device const WStackTileWorkGpu *works [[buffer(2)]],
    device const float2 *pred_in [[buffer(3)]],
    device atomic_float *grid_out [[buffer(4)]],
    constant WStackGridParams &p [[buffer(5)]],
    uint tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]]
) {
    if (tgid >= p.total_work) {
        return;
    }
    WStackTileWorkGpu w = works[tgid];
    int ox = int(w.tile_x) * int(WSTACK_TILE_SIDE) - int(WSTACK_PAD_LOW);
    int oy = int(w.tile_y) * int(WSTACK_TILE_SIDE) - int(WSTACK_PAD_LOW);
    uint cx = tid & 7u;
    uint cy = tid >> 3;
    uint n_terms = p.active_terms;
    uint w_uv = p.w_uv;

    uint prefix[8];
    uint total_s = 0u;
    for (uint sp = 0u; sp < w.num_spans; ++sp) {
        prefix[sp] = total_s;
        total_s += w.counts[sp];
    }

    threadgroup uchar s_xy[WSTACK_GRID_BATCH];
    threadgroup float s_ku[WSTACK_GRID_BATCH][8];
    threadgroup float s_kv[WSTACK_GRID_BATCH][8];
    threadgroup float2 s_tv[WSTACK_GRID_BATCH][3];

    float2 a0_00 = float2(0.0f), a0_10 = float2(0.0f), a0_01 = float2(0.0f), a0_11 = float2(0.0f);
    float2 a1_00 = float2(0.0f), a1_10 = float2(0.0f), a1_01 = float2(0.0f), a1_11 = float2(0.0f);
    float2 a2_00 = float2(0.0f), a2_10 = float2(0.0f), a2_01 = float2(0.0f), a2_11 = float2(0.0f);
    float fk = float(p.layer_k);

    for (uint base = 0u; base < total_s; base += WSTACK_GRID_BATCH) {
        uint batch_n = min(WSTACK_GRID_BATCH, total_s - base);

        // Phase 1: All `batch_n` (`<= 64`) threads evaluate ES taps + term values in parallel.
        if (tid < batch_n) {
            uint gi = base + tid;
            uint sp = 0u;
            while (sp + 1u < w.num_spans && gi >= prefix[sp + 1u]) {
                ++sp;
            }
            uint sample_idx = w.starts[sp] + (gi - prefix[sp]);
            WStackSampleGpu s = samples[sample_idx];
            float kw = es_eval(fk - s.w_coord, p.beta_w, p.inv_half_w_w);

            float wt = 0.0f;
            float2 vis = float2(0.0f, 0.0f);
            if (kw != 0.0f) {
                if (p.active_gpol == 0u) {
                    wt = s.weight;
                    vis = float2(s.vis_re, s.vis_im);
                } else {
                    WStackExtraPolGpu ex = extra_pols[ulong(sample_idx) * ulong(p.gpols - 1u)
                        + ulong(p.active_gpol - 1u)];
                    wt = ex.weight;
                    vis = float2(ex.vis_re, ex.vis_im);
                }
            }

            if (kw == 0.0f || wt == 0.0f) {
                s_xy[tid] = 0xffu;
            } else {
                float2 base_val;
                if (p.mode_psf != 0u) {
                    float w_abs = p.w0 + s.w_coord * p.dw;
                    float2 shift_conj = wstack_cis_turns(-w_abs * p.n_mid_minus_1);
                    base_val = shift_conj * (wt * kw);
                } else {
                    if (p.subtract_pred != 0u) {
                        uint orig = s.meta & WSTACK_ORIG_MASK;
                        float2 pr =
                            pred_in[ulong(orig) * ulong(p.gpols) + ulong(p.active_gpol)];
                        vis -= pr * wt;
                    }
                    base_val = vis * kw;
                }

                float ug = float(s.u_cell) + float(s.u_frac) * WSTACK_INV_FRAC;
                float vg = float(s.v_cell) + float(s.v_frac) * WSTACK_INV_FRAC;
                float ku_l[8];
                float kv_l[8];
                int iu0 = es_eval_taps(ug, w_uv, p.beta_uv, p.inv_half_w_uv, ku_l);
                int iv0 = es_eval_taps(vg, w_uv, p.beta_uv, p.inv_half_w_uv, kv_l);
                uint lx0 = uint(iu0 - ox);
                uint ly0 = uint(iv0 - oy);
                s_xy[tid] = uchar((lx0 & 15u) | ((ly0 & 15u) << 4));
                for (uint t = 0u; t < w_uv; ++t) {
                    s_ku[tid][t] = ku_l[t];
                    s_kv[tid][t] = kv_l[t];
                }

                float power = 1.0f;
                for (uint tp = 0u; tp < p.term_offset; ++tp) {
                    power *= s.spectral;
                }
                for (uint t = 0u; t < n_terms; ++t) {
                    s_tv[tid][t] = base_val * power;
                    power *= s.spectral;
                }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);

        // Phase 2: All 64 threads accumulate into their 1 active quadrant cell in registers.
        for (uint j = 0u; j < batch_n; ++j) {
            uchar xy = s_xy[j];
            if (xy == 0xffu) {
                continue;
            }
            uint lx0 = uint(xy & 15u);
            uint ly0 = uint(xy >> 4);
            uint x_hi = uint(cx < lx0);
            uint y_hi = uint(cy < ly0);
            uint dx = (cx + (x_hi << 3)) - lx0;
            uint dy = (cy + (y_hi << 3)) - ly0;
            if (dx < w_uv && dy < w_uv) {
                float w2 = s_ku[j][dx] * s_kv[j][dy];
                uint q = (y_hi << 1) | x_hi;
                float w00 = (q == 0u) ? w2 : 0.0f;
                float w10 = (q == 1u) ? w2 : 0.0f;
                float w01 = (q == 2u) ? w2 : 0.0f;
                float w11 = (q == 3u) ? w2 : 0.0f;
                float2 v0 = s_tv[j][0];
                a0_00 = fma(v0, float2(w00), a0_00);
                a0_10 = fma(v0, float2(w10), a0_10);
                a0_01 = fma(v0, float2(w01), a0_01);
                a0_11 = fma(v0, float2(w11), a0_11);
                if (n_terms > 1u) {
                    float2 v1 = s_tv[j][1];
                    a1_00 = fma(v1, float2(w00), a1_00);
                    a1_10 = fma(v1, float2(w10), a1_10);
                    a1_01 = fma(v1, float2(w01), a1_01);
                    a1_11 = fma(v1, float2(w11), a1_11);
                }
                if (n_terms > 2u) {
                    float2 v2 = s_tv[j][2];
                    a2_00 = fma(v2, float2(w00), a2_00);
                    a2_10 = fma(v2, float2(w10), a2_10);
                    a2_01 = fma(v2, float2(w01), a2_01);
                    a2_11 = fma(v2, float2(w11), a2_11);
                }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    // Phase 3: Flush non-zero quadrant cell totals ONCE per threadgroup into global `grid_out`.
    ulong grid_cells = ulong(p.grid_nx) * ulong(p.grid_ny);
    wstack_flush_cell(
        grid_out, p.grid_nx, p.grid_ny, grid_cells, ox + int(cx), oy + int(cy),
        n_terms, a0_00, a1_00, a2_00
    );
    wstack_flush_cell(
        grid_out, p.grid_nx, p.grid_ny, grid_cells, ox + int(cx + 8u), oy + int(cy),
        n_terms, a0_10, a1_10, a2_10
    );
    wstack_flush_cell(
        grid_out, p.grid_nx, p.grid_ny, grid_cells, ox + int(cx), oy + int(cy + 8u),
        n_terms, a0_01, a1_01, a2_01
    );
    wstack_flush_cell(
        grid_out, p.grid_nx, p.grid_ny, grid_cells, ox + int(cx + 8u), oy + int(cy + 8u),
        n_terms, a0_11, a1_11, a2_11
    );
}
