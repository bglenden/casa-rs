// SPDX-License-Identifier: LGPL-3.0-or-later
//
// Threadgroup hot-tile single-lane accumulation kernels (`spread_single_tg40`
// and `spread_single_dense_data_psf_tg32`). Concatenated by `device.rs`.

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
