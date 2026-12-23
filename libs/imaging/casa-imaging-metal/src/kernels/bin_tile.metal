// SPDX-License-Identifier: LGPL-3.0-or-later
//
// Zero-atomic 2x2-anchor-binned 8x8 cell-owned Spheroidal7 kernels with
// in-tile TwoSum compensation (flushing both hi and lo_err to 64-bit
// fixed-point lo/hi) and deduplicated unique-leg forward model gather for
// LinearCubeResidual (#2837 Wave 2).
//
// Concatenated into the single MSL translation unit by `device.rs`.

struct BinChunk {
    uint start;
    uint count;
    int2 tile_origin;
    uint plane;
    uint leg_base;
};

struct UniqueModelLeg {
    int2 model_origin;
    uint model_plane;
    uint table;
    ushort2 fine;
    uint flags; // bit 0: w_positive, bit 1: conj_predicted
};

struct BinTileParams {
    uint chunks;
    uint unique_legs;
    uint unit_norm;
    uint _pad1;
};

static inline void bin_twosum_f2(thread float2 &hi, thread float2 &err, float2 val) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    float2 s = hi + val;
    float2 v = s - hi;
    float2 e = (hi - (s - v)) + (val - v);
    hi = s;
    err += e;
}

static inline void bin_twosum_f(thread float &hi, thread float &err, float val) {
#pragma clang fp contract(off)
#pragma clang fp reassociate(off)
    float s = hi + val;
    float v = s - hi;
    float e = (hi - (s - v)) + (val - v);
    hi = s;
    err += e;
}

static inline void bin_flush_c(AccCtx acc, ulong at, float2 hi, float2 err, float sc) {
    accumulate_grid(acc, at, hi.x, sc);
    accumulate_grid(acc, at, err.x, sc);
    accumulate_grid(acc, at + 1UL, hi.y, sc);
    accumulate_grid(acc, at + 1UL, err.y, sc);
}

static inline void bin_flush_r(AccCtx acc, ulong at, float hi, float err, float sc) {
    accumulate_grid(acc, at, hi, sc);
    accumulate_grid(acc, at, err, sc);
}

static inline void bin_load_shifted_taps(device const float *rows, uint table_offset,
                                         ushort2 fine, uint dx0, uint dy0,
                                         threadgroup float *rx_dst, threadgroup float *ry_dst) {
    ulong ox = ulong(table_offset) + ulong(fine.x) * 7UL;
    ulong oy = ulong(table_offset) + ulong(fine.y) * 7UL;
    rx_dst[0] = (dx0 == 0u) ? rows[ox + 0UL] : 0.0f;
    ry_dst[0] = (dy0 == 0u) ? rows[oy + 0UL] : 0.0f;
    for (uint k = 1u; k < 7u; ++k) {
        rx_dst[k] = rows[ox + ulong(k - dx0)];
        ry_dst[k] = rows[oy + ulong(k - dy0)];
    }
    rx_dst[7] = (dx0 == 1u) ? rows[ox + 6UL] : 0.0f;
    ry_dst[7] = (dy0 == 1u) ? rows[oy + 6UL] : 0.0f;
}

static inline void bin_route_data(Sample s, thread const float2 *vals,
                                  thread const float *wts,
                                  constant Params &p, thread float2 *out_gpol) {
    uint gpols = eff_gpols(p);
    for (uint g = 0u; g < gpols; ++g) {
        out_gpol[g] = float2(0.0f);
    }
    if (s.clip_low.x >= s.clip_high.x || s.clip_low.y >= s.clip_high.y) {
        return;
    }
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    for (uint r = 0u; r < routes.count; ++r) {
        float2 sum = float2(0.0f);
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            if (((mask >> vpol) & 1u) != 0u && wts[vpol] != 0.0f) {
                sum += vals[vpol];
                any = true;
            }
        }
        if (any) {
            uint dst = uint(mapped_gpol(p, routes.gpol[r], conj_val));
            out_gpol[dst] += conj_val ? cconj(sum) : sum;
        }
    }
}

static inline void bin_route_forward(constant RouteTable &froutes, constant Params &p,
                                     bool conj_pred, thread const float2 *gsum,
                                     thread float2 *sums) {
    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
        sums[vpol] = float2(0.0f);
    }
    for (uint r = 0u; r < froutes.count; ++r) {
        uint gp = uint(mapped_gpol(p, froutes.gpol[r], conj_pred));
        float2 val = gsum[gp];
        uchar mask = froutes.vpols[r];
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            if ((mask >> vpol) & 1u) {
                sums[vpol] += val;
            }
        }
    }
}

static inline void bin_route_data_psf(Sample s, device const float2 *values,
                                      device const float *weights, uint index,
                                      constant Params &p,
                                      thread float2 *out_data, thread float *out_psf) {
    uint gpols = eff_gpols(p);
    for (uint g = 0u; g < gpols; ++g) {
        out_data[g] = float2(0.0f);
        out_psf[g] = 0.0f;
    }
    if (s.clip_low.x >= s.clip_high.x || s.clip_low.y >= s.clip_high.y) {
        return;
    }
    uint w_positive = s.flags & 1u;
    bool conj_val = FC_HALF_PLANE && ((s.flags & CONJUGATE_VALUE) != 0u);
    constant RouteTable &routes = p.adjoint[w_positive];
    for (uint r = 0u; r < routes.count; ++r) {
        float2 dsum = float2(0.0f);
        float psum = 0.0f;
        bool any = false;
        uchar mask = routes.vpols[r];
        for (uint vpol = 0u; vpol < p.npol; ++vpol) {
            float wt = weights[index * p.npol + vpol];
            if (((mask >> vpol) & 1u) != 0u && wt != 0.0f) {
                dsum += values[index * p.npol + vpol];
                psum += wt;
                any = true;
            }
        }
        if (any) {
            uint dst = uint(mapped_gpol(p, routes.gpol[r], conj_val));
            out_data[dst] += conj_val ? cconj(dsum) : dsum;
            out_psf[dst] += psum;
        }
    }
}

// Pre-pass for LinearCubeResidual: one thread per deduplicated unique model leg
// gathers the 7x7 separable model taps once for all channels sharing that leg.
kernel void bin_gather_unique_legs(device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   constant Params &p [[buffer(7)]],
                                   device const float2 *model [[buffer(9)]],
                                   device const UniqueModelLeg *legs [[buffer(19)]],
                                   device float2 *leg_sums [[buffer(20)]],
                                   constant BinTileParams &bp [[buffer(22)]],
                                   uint pos [[thread_position_in_grid]]) {
    if (pos >= bp.unique_legs) {
        return;
    }
    UniqueModelLeg leg = legs[pos];
    Table t = tables[leg.table];
    uint w_positive = leg.flags & 1u;
    bool conj_pred = FC_HALF_PLANE && ((leg.flags & 2u) != 0u);
    constant RouteTable &routes = p.forward[w_positive];
    ulong grid_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    uint gpols = eff_gpols(p);
    ulong mbase[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        mbase[g] = ulong((leg.model_plane * gpols + g) * p.model_terms) * grid_cells;
    }
    float rx[7];
    ulong ox_base = ulong(t.offset) + ulong(leg.fine.x) * 7UL;
    ulong oy_base = ulong(t.offset) + ulong(leg.fine.y) * 7UL;
    for (uint ix = 0u; ix < 7u; ++ix) {
        rx[ix] = rows[ox_base + ulong(ix)];
    }
    float2 gsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    for (uint iy = 0u; iy < 7u; ++iy) {
        float wy = rows[oy_base + ulong(iy)];
        ulong row = ulong(leg.model_origin.y + int(iy)) * ulong(p.model_shape.x)
                  + ulong(leg.model_origin.x);
        float2 rsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
        for (uint ix = 0u; ix < 7u; ++ix) {
            float wx = rx[ix];
            ulong cell = row + ulong(ix);
            for (uint g = 0u; g < gpols; ++g) {
                rsum[g] += model[mbase[g] + cell] * wx;
            }
        }
        for (uint g = 0u; g < gpols; ++g) {
            gsum[g] += rsum[g] * wy;
        }
    }
    float2 sums[MAX_POLS];
    bin_route_forward(routes, p, conj_pred, gsum, sums);
    ulong dst_base = ulong(pos) * ulong(p.npol);
    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
        leg_sums[dst_base + ulong(vpol)] = conj_pred ? cconj(sums[vpol]) : sums[vpol];
    }
}

// 2x2-anchor-binned 8x8 cell-owned LinearCubeResidual (64 threads, 1 cell/thread,
// nterms = 1, gpols = 1..4, in-tile TwoSum + 64-bit fixed-point global flush).
kernel void bin2x2_8x8_linear_cube_residual(device const Sample *samples [[buffer(0)]],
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
                                            device const BinChunk *chunks [[buffer(18)]],
                                            device const float2 *leg_sums [[buffer(20)]],
                                            device const uint *leg_refs [[buffer(21)]],
                                            constant BinTileParams &bp [[buffer(22)]],
                                            uint group [[threadgroup_position_in_grid]],
                                            uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_v[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    float2 a[MAX_POLS], ae[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a[g] = float2(0.0f);
        ae[g] = float2(0.0f);
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            LinearPairRecord lp = pairs[index];
            uint lref = (bp.unique_legs != 0u) ? leg_refs[index] : 0xffffffffu;
            uint leg0 = lref & 0xffffu;
            uint leg1 = lref >> 16u;
            float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
            if ((s.flags & PREDICTS) != 0u) {
                if (leg0 != 0xffffu) {
                    ulong lb = ulong(ch.leg_base + leg0) * ulong(p.npol);
                    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                        pred[vpol] += cmul(leg_sums[lb + ulong(vpol)], lp.p0_alpha);
                    }
                } else {
                    Table t0 = tables[s.prediction_table];
                    Sample s0 = s;
                    s0.fine = s.prediction_fine;
                    SingleRamp r0 = {false, float2(1.0f, 0.0f), float2(1.0f, 0.0f), float2(1.0f, 0.0f)};
                    gather_model_single(s0, t0, lp.p0_origin, (s.flags >> 1u) & 1u,
                                        (s.flags & CONJUGATE_FORWARD) != 0u,
                                        FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u),
                                        false, lp.p0_alpha, rows, dense, model, p, r0, pred);
                }
            }
            if ((s.flags & P1_PREDICTS) != 0u) {
                if (leg1 != 0xffffu) {
                    ulong lb = ulong(ch.leg_base + leg1) * ulong(p.npol);
                    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                        pred[vpol] += cmul(leg_sums[lb + ulong(vpol)], lp.p1_alpha);
                    }
                } else {
                    uint t1_idx = as_type<uint>(s.spectral);
                    Table t1 = tables[t1_idx];
                    Sample s1 = s;
                    s1.fine = lp.p1_fine;
                    s1.model_plane = lp.p1_plane;
                    SingleRamp r1 = {false, float2(1.0f, 0.0f), float2(1.0f, 0.0f), float2(1.0f, 0.0f)};
                    gather_model_single(s1, t1, lp.p1_origin, (s.flags >> 11u) & 1u,
                                        (s.flags & P1_CONJUGATE_FORWARD) != 0u,
                                        FC_HALF_PLANE && ((s.flags & P1_CONJUGATE_PREDICTED) != 0u),
                                        false, lp.p1_alpha, rows, dense, model, p, r1, pred);
                }
            }
            float wts[MAX_POLS];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float wt = weights[index * p.npol + vpol];
                wts[vpol] = wt;
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * wt;
            }
            float2 routed[MAX_POLS];
            bin_route_data(s, pred, wts, p, routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v[tid][g] = routed[g];
            }
            Table t = tables[s.table];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a[g], ae[g], tg_v[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong blk = ulong((ch.plane * gpols + g) * p.terms + p.term_base);
            bin_flush_c(acc, 2UL * (blk * tc + cell), a[g], ae[g], acc.scales[blk]);
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned Spread (nterms = 1, 64 threads, Data or Psf/Weight).
kernel void bin2x2_8x8_spread_t1(device const Sample *samples [[buffer(0)]],
                                 device const float2 *values [[buffer(1)]],
                                 device const float *weights [[buffer(2)]],
                                 device const Table *tables [[buffer(3)]],
                                 device const float *rows [[buffer(4)]],
                                 device atomic_float *grid [[buffer(6)]],
                                 constant Params &p [[buffer(7)]],
                                 device const uint *order [[buffer(11)]],
                                 device atomic_uint *grid_lo [[buffer(13)]],
                                 device atomic_int *grid_hi [[buffer(14)]],
                                 device const float *block_scales [[buffer(15)]],
                                 device atomic_uint *overflow_flag [[buffer(16)]],
                                 device const BinChunk *chunks [[buffer(18)]],
                                 constant BinTileParams &bp [[buffer(22)]],
                                 uint group [[threadgroup_position_in_grid]],
                                 uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_v[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    bool real_only = (p.weighted != 0u);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    float2 a[MAX_POLS], ae[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a[g] = float2(0.0f);
        ae[g] = float2(0.0f);
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            float2 raw[MAX_POLS];
            float wts[MAX_POLS];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float wt = weights[index * p.npol + vpol];
                wts[vpol] = wt;
                raw[vpol] = real_only ? float2(wt, 0.0f) : values[index * p.npol + vpol];
            }
            float2 routed[MAX_POLS];
            bin_route_data(s, raw, wts, p, routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v[tid][g] = routed[g];
            }
            Table t = tables[s.table];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a[g], ae[g], tg_v[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong blk = ulong((ch.plane * gpols + g) * p.terms + p.term_base);
            float sc = acc.scales[blk];
            ulong at = 2UL * (blk * tc + cell);
            if (real_only) {
                bin_flush_r(acc, at, a[g].x, ae[g].x, sc);
            } else {
                bin_flush_c(acc, at, a[g], ae[g], sc);
            }
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned Spread (nterms = 2, 64 threads, 1 cell/thread).
kernel void bin2x2_8x8_spread_t2(device const Sample *samples [[buffer(0)]],
                                 device const float2 *values [[buffer(1)]],
                                 device const float *weights [[buffer(2)]],
                                 device const Table *tables [[buffer(3)]],
                                 device const float *rows [[buffer(4)]],
                                 device atomic_float *grid [[buffer(6)]],
                                 constant Params &p [[buffer(7)]],
                                 device const uint *order [[buffer(11)]],
                                 device atomic_uint *grid_lo [[buffer(13)]],
                                 device atomic_int *grid_hi [[buffer(14)]],
                                 device const float *block_scales [[buffer(15)]],
                                 device atomic_uint *overflow_flag [[buffer(16)]],
                                 device const BinChunk *chunks [[buffer(18)]],
                                 constant BinTileParams &bp [[buffer(22)]],
                                 uint group [[threadgroup_position_in_grid]],
                                 uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_v0[BATCH][MAX_POLS];
    threadgroup float2 tg_v1[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    bool real_only = (p.weighted != 0u);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    float2 a0[MAX_POLS], ae0[MAX_POLS], a1[MAX_POLS], ae1[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a0[g] = float2(0.0f);
        ae0[g] = float2(0.0f);
        a1[g] = float2(0.0f);
        ae1[g] = float2(0.0f);
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            float2 raw[MAX_POLS];
            float wts[MAX_POLS];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float wt = weights[index * p.npol + vpol];
                wts[vpol] = wt;
                raw[vpol] = real_only ? float2(wt, 0.0f) : values[index * p.npol + vpol];
            }
            float2 routed[MAX_POLS];
            bin_route_data(s, raw, wts, p, routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v0[tid][g] = routed[g];
                tg_v1[tid][g] = routed[g] * s.spectral;
            }
            Table t = tables[s.table];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a0[g], ae0[g], tg_v0[j][g] * tap);
                bin_twosum_f2(a1[g], ae1[g], tg_v1[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong blk = ulong((ch.plane * gpols + g) * p.terms + p.term_base);
            float sc0 = acc.scales[blk];
            float sc1 = acc.scales[blk + 1UL];
            ulong at0 = 2UL * (blk * tc + cell);
            ulong at1 = at0 + 2UL * tc;
            if (real_only) {
                bin_flush_r(acc, at0, a0[g].x, ae0[g].x, sc0);
                bin_flush_r(acc, at1, a1[g].x, ae1[g].x, sc1);
            } else {
                bin_flush_c(acc, at0, a0[g], ae0[g], sc0);
                bin_flush_c(acc, at1, a1[g], ae1[g], sc1);
            }
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned fused Data+PSF (nterms = 1 Data + 1 PSF, 64 threads).
kernel void bin2x2_8x8_data_psf_t1(device const Sample *samples [[buffer(0)]],
                                   device const float2 *values [[buffer(1)]],
                                   device const float *weights [[buffer(2)]],
                                   device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   device atomic_float *grid [[buffer(6)]],
                                   constant Params &p [[buffer(7)]],
                                   device const uint *order [[buffer(11)]],
                                   device atomic_uint *grid_lo [[buffer(13)]],
                                   device atomic_int *grid_hi [[buffer(14)]],
                                   device const float *block_scales [[buffer(15)]],
                                   device atomic_uint *overflow_flag [[buffer(16)]],
                                   device const BinChunk *chunks [[buffer(18)]],
                                   constant BinTileParams &bp [[buffer(22)]],
                                   uint group [[threadgroup_position_in_grid]],
                                   uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_v[BATCH][MAX_POLS];
    threadgroup float tg_w[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    float2 a[MAX_POLS], ae[MAX_POLS];
    float pa[MAX_POLS], pae[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a[g] = float2(0.0f);
        ae[g] = float2(0.0f);
        pa[g] = 0.0f;
        pae[g] = 0.0f;
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            float2 d_routed[MAX_POLS];
            float p_routed[MAX_POLS];
            bin_route_data_psf(s, values, weights, index, p, d_routed, p_routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v[tid][g] = d_routed[g];
                tg_w[tid][g] = p_routed[g];
            }
            Table t = tables[s.table];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a[g], ae[g], tg_v[j][g] * tap);
                bin_twosum_f(pa[g], pae[g], tg_w[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong pol_base = ulong(ch.plane * gpols + g) * ulong(p.terms);
            ulong dblk = pol_base + ulong(p.term_base);
            ulong pblk = pol_base + ulong(p.psf_term_base);
            bin_flush_c(acc, 2UL * (dblk * tc + cell), a[g], ae[g], acc.scales[dblk]);
            bin_flush_r(acc, 2UL * (pblk * tc + cell), pa[g], pae[g], acc.scales[pblk]);
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned fused Data+PSF (nterms = 2 Data + 3 PSF, 64 threads).
kernel void bin2x2_8x8_data_psf_t2(device const Sample *samples [[buffer(0)]],
                                   device const float2 *values [[buffer(1)]],
                                   device const float *weights [[buffer(2)]],
                                   device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   device atomic_float *grid [[buffer(6)]],
                                   constant Params &p [[buffer(7)]],
                                   device const uint *order [[buffer(11)]],
                                   device atomic_uint *grid_lo [[buffer(13)]],
                                   device atomic_int *grid_hi [[buffer(14)]],
                                   device const float *block_scales [[buffer(15)]],
                                   device atomic_uint *overflow_flag [[buffer(16)]],
                                   device const BinChunk *chunks [[buffer(18)]],
                                   constant BinTileParams &bp [[buffer(22)]],
                                   uint group [[threadgroup_position_in_grid]],
                                   uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_v0[BATCH][MAX_POLS];
    threadgroup float2 tg_v1[BATCH][MAX_POLS];
    threadgroup float tg_w0[BATCH][MAX_POLS];
    threadgroup float tg_w1[BATCH][MAX_POLS];
    threadgroup float tg_w2[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    float2 a0[MAX_POLS], ae0[MAX_POLS], a1[MAX_POLS], ae1[MAX_POLS];
    float p0[MAX_POLS], pe0[MAX_POLS], p1[MAX_POLS], pe1[MAX_POLS], p2[MAX_POLS], pe2[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a0[g] = float2(0.0f); ae0[g] = float2(0.0f);
        a1[g] = float2(0.0f); ae1[g] = float2(0.0f);
        p0[g] = 0.0f; pe0[g] = 0.0f;
        p1[g] = 0.0f; pe1[g] = 0.0f;
        p2[g] = 0.0f; pe2[g] = 0.0f;
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            float2 d_routed[MAX_POLS];
            float p_routed[MAX_POLS];
            bin_route_data_psf(s, values, weights, index, p, d_routed, p_routed);
            float sp = s.spectral;
            float sp2 = sp * sp;
            for (uint g = 0u; g < gpols; ++g) {
                tg_v0[tid][g] = d_routed[g];
                tg_v1[tid][g] = d_routed[g] * sp;
                tg_w0[tid][g] = p_routed[g];
                tg_w1[tid][g] = p_routed[g] * sp;
                tg_w2[tid][g] = p_routed[g] * sp2;
            }
            Table t = tables[s.table];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a0[g], ae0[g], tg_v0[j][g] * tap);
                bin_twosum_f2(a1[g], ae1[g], tg_v1[j][g] * tap);
                bin_twosum_f(p0[g], pe0[g], tg_w0[j][g] * tap);
                bin_twosum_f(p1[g], pe1[g], tg_w1[j][g] * tap);
                bin_twosum_f(p2[g], pe2[g], tg_w2[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong pol_base = ulong(ch.plane * gpols + g) * ulong(p.terms);
            ulong dblk = pol_base + ulong(p.term_base);
            ulong pblk = pol_base + ulong(p.psf_term_base);
            ulong dat = 2UL * (dblk * tc + cell);
            ulong pat = 2UL * (pblk * tc + cell);
            bin_flush_c(acc, dat, a0[g], ae0[g], acc.scales[dblk]);
            bin_flush_c(acc, dat + 2UL * tc, a1[g], ae1[g], acc.scales[dblk + 1UL]);
            bin_flush_r(acc, pat, p0[g], pe0[g], acc.scales[pblk]);
            bin_flush_r(acc, pat + 2UL * tc, p1[g], pe1[g], acc.scales[pblk + 1UL]);
            bin_flush_r(acc, pat + 4UL * tc, p2[g], pe2[g], acc.scales[pblk + 2UL]);
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned Residual (nterms = 1, model_terms = 1, 64 threads)
// with shared 8x8 model tile loaded once per chunk into on-chip TG SRAM.
kernel void bin2x2_8x8_residual_t1(device const Sample *samples [[buffer(0)]],
                                   device const float2 *values [[buffer(1)]],
                                   device const float *weights [[buffer(2)]],
                                   device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   device atomic_float *grid [[buffer(6)]],
                                   constant Params &p [[buffer(7)]],
                                   device const float2 *model [[buffer(9)]],
                                   device const float2 *inverse_norms [[buffer(10)]],
                                   device const uint *order [[buffer(11)]],
                                   device atomic_uint *grid_lo [[buffer(13)]],
                                   device atomic_int *grid_hi [[buffer(14)]],
                                   device const float *block_scales [[buffer(15)]],
                                   device atomic_uint *overflow_flag [[buffer(16)]],
                                   device const BinChunk *chunks [[buffer(18)]],
                                   constant BinTileParams &bp [[buffer(22)]],
                                   uint group [[threadgroup_position_in_grid]],
                                   uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_model[MAX_POLS][64];
    threadgroup float2 tg_v[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    uint model_plane = samples[order[ch.start]].model_plane;
    int2 dm = int2(p.tile_origin) - int2(p.model_origin);
    int mx = ch.tile_origin.x + dm.x + int(lx);
    int my = ch.tile_origin.y + dm.y + int(ly);
    ulong m_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    bool in_m = (mx >= 0 && mx < int(p.model_shape.x) && my >= 0 && my < int(p.model_shape.y));
    ulong mcell = in_m ? (ulong(my) * ulong(p.model_shape.x) + ulong(mx)) : 0UL;
    for (uint g = 0u; g < gpols; ++g) {
        ulong mbase = ulong((model_plane * gpols + g) * p.model_terms) * m_cells;
        tg_model[g][tid] = in_m ? model[mbase + mcell] : float2(0.0f);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    float2 a[MAX_POLS], ae[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a[g] = float2(0.0f); ae[g] = float2(0.0f);
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            Table t = tables[s.table];
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
            float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
            if ((s.flags & PREDICTS) != 0u) {
                Table tf = tables[s.prediction_table];
                float frx[7];
                ulong fox = ulong(tf.offset) + ulong(s.prediction_fine.x) * 7UL;
                ulong foy = ulong(tf.offset) + ulong(s.prediction_fine.y) * 7UL;
                for (uint ix = 0u; ix < 7u; ++ix) {
                    frx[ix] = rows[fox + ulong(ix)];
                }
                uint w_fwd = (s.flags >> 1u) & 1u;
                bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
                constant RouteTable &froutes = p.forward[w_fwd];
                float2 gsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
                for (uint iy = 0u; iy < 7u; ++iy) {
                    float wy = rows[foy + ulong(iy)];
                    uint row8 = (dy0 + iy) * 8u + dx0;
                    float2 rsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
                    for (uint ix = 0u; ix < 7u; ++ix) {
                        float wx = frx[ix];
                        uint cell8 = row8 + ix;
                        for (uint g = 0u; g < gpols; ++g) {
                            rsum[g] += tg_model[g][cell8] * wx;
                        }
                    }
                    for (uint g = 0u; g < gpols; ++g) {
                        gsum[g] += rsum[g] * wy;
                    }
                }
                float2 sums[MAX_POLS];
                bin_route_forward(froutes, p, conj_pred, gsum, sums);
                for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                    float2 sum = conj_pred ? cconj(sums[vpol]) : sums[vpol];
                    pred[vpol] = (bp.unit_norm != 0u)
                               ? sum
                               : cmul(sum, inverse_norms[index * p.npol + vpol]);
                }
            }
            float wts[MAX_POLS];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float wt = weights[index * p.npol + vpol];
                wts[vpol] = wt;
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * wt;
            }
            float2 routed[MAX_POLS];
            bin_route_data(s, pred, wts, p, routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v[tid][g] = routed[g];
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a[g], ae[g], tg_v[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong blk = ulong((ch.plane * gpols + g) * p.terms + p.term_base);
            bin_flush_c(acc, 2UL * (blk * tc + cell), a[g], ae[g], acc.scales[blk]);
        }
    }
}

// 2x2-anchor-binned 8x8 cell-owned Residual (nterms = 2, model_terms = 2, 64 threads)
// with shared 8x8 2-term model tile loaded once per chunk into on-chip TG SRAM.
kernel void bin2x2_8x8_residual_t2(device const Sample *samples [[buffer(0)]],
                                   device const float2 *values [[buffer(1)]],
                                   device const float *weights [[buffer(2)]],
                                   device const Table *tables [[buffer(3)]],
                                   device const float *rows [[buffer(4)]],
                                   device atomic_float *grid [[buffer(6)]],
                                   constant Params &p [[buffer(7)]],
                                   device const float2 *model [[buffer(9)]],
                                   device const float2 *inverse_norms [[buffer(10)]],
                                   device const uint *order [[buffer(11)]],
                                   device atomic_uint *grid_lo [[buffer(13)]],
                                   device atomic_int *grid_hi [[buffer(14)]],
                                   device const float *block_scales [[buffer(15)]],
                                   device atomic_uint *overflow_flag [[buffer(16)]],
                                   device const BinChunk *chunks [[buffer(18)]],
                                   constant BinTileParams &bp [[buffer(22)]],
                                   uint group [[threadgroup_position_in_grid]],
                                   uint tid [[thread_index_in_threadgroup]]) {
    if (group >= bp.chunks) {
        return;
    }
    AccCtx acc = {grid, grid_lo, grid_hi, block_scales, overflow_flag, p.compensation};
    BinChunk ch = chunks[group];
    const uint BATCH = 64u;
    threadgroup float2 tg_m0[MAX_POLS][64];
    threadgroup float2 tg_m1[MAX_POLS][64];
    threadgroup float2 tg_v0[BATCH][MAX_POLS];
    threadgroup float2 tg_v1[BATCH][MAX_POLS];
    threadgroup float tg_rx[BATCH][8];
    threadgroup float tg_ry[BATCH][8];

    uint gpols = eff_gpols(p);
    uint lx = tid & 7u;
    uint ly = tid >> 3u;
    uint model_plane = samples[order[ch.start]].model_plane;
    int2 dm = int2(p.tile_origin) - int2(p.model_origin);
    int mx = ch.tile_origin.x + dm.x + int(lx);
    int my = ch.tile_origin.y + dm.y + int(ly);
    ulong m_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
    bool in_m = (mx >= 0 && mx < int(p.model_shape.x) && my >= 0 && my < int(p.model_shape.y));
    ulong mcell = in_m ? (ulong(my) * ulong(p.model_shape.x) + ulong(mx)) : 0UL;
    for (uint g = 0u; g < gpols; ++g) {
        ulong mbase = ulong((model_plane * gpols + g) * p.model_terms) * m_cells;
        tg_m0[g][tid] = in_m ? model[mbase + mcell] : float2(0.0f);
        tg_m1[g][tid] = (in_m && p.model_terms >= 2u) ? model[mbase + m_cells + mcell] : float2(0.0f);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    float2 a0[MAX_POLS], ae0[MAX_POLS], a1[MAX_POLS], ae1[MAX_POLS];
    for (uint g = 0u; g < gpols; ++g) {
        a0[g] = float2(0.0f); ae0[g] = float2(0.0f);
        a1[g] = float2(0.0f); ae1[g] = float2(0.0f);
    }

    for (uint off = 0u; off < ch.count; off += BATCH) {
        uint n = min(BATCH, ch.count - off);
        if (tid < n) {
            uint index = order[ch.start + off + tid];
            Sample s = samples[index];
            uint dx0 = uint(s.origin.x - ch.tile_origin.x);
            uint dy0 = uint(s.origin.y - ch.tile_origin.y);
            Table t = tables[s.table];
            bin_load_shifted_taps(rows, t.offset, s.fine, dx0, dy0, tg_rx[tid], tg_ry[tid]);
            float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
            if ((s.flags & PREDICTS) != 0u) {
                Table tf = tables[s.prediction_table];
                float frx[7];
                ulong fox = ulong(tf.offset) + ulong(s.prediction_fine.x) * 7UL;
                ulong foy = ulong(tf.offset) + ulong(s.prediction_fine.y) * 7UL;
                for (uint ix = 0u; ix < 7u; ++ix) {
                    frx[ix] = rows[fox + ulong(ix)];
                }
                uint w_fwd = (s.flags >> 1u) & 1u;
                bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
                constant RouteTable &froutes = p.forward[w_fwd];
                float sp = s.spectral;
                float2 gsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
                for (uint iy = 0u; iy < 7u; ++iy) {
                    float wy = rows[foy + ulong(iy)];
                    uint row8 = (dy0 + iy) * 8u + dx0;
                    float2 rsum[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
                    for (uint ix = 0u; ix < 7u; ++ix) {
                        float wx = frx[ix];
                        uint cell8 = row8 + ix;
                        for (uint g = 0u; g < gpols; ++g) {
                            float2 m_sum = tg_m0[g][cell8] + tg_m1[g][cell8] * sp;
                            rsum[g] += m_sum * wx;
                        }
                    }
                    for (uint g = 0u; g < gpols; ++g) {
                        gsum[g] += rsum[g] * wy;
                    }
                }
                float2 sums[MAX_POLS];
                bin_route_forward(froutes, p, conj_pred, gsum, sums);
                for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                    float2 sum = conj_pred ? cconj(sums[vpol]) : sums[vpol];
                    pred[vpol] = (bp.unit_norm != 0u)
                               ? sum
                               : cmul(sum, inverse_norms[index * p.npol + vpol]);
                }
            }
            float wts[MAX_POLS];
            for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                float wt = weights[index * p.npol + vpol];
                wts[vpol] = wt;
                pred[vpol] = values[index * p.npol + vpol] - pred[vpol] * wt;
            }
            float2 routed[MAX_POLS];
            bin_route_data(s, pred, wts, p, routed);
            for (uint g = 0u; g < gpols; ++g) {
                tg_v0[tid][g] = routed[g];
                tg_v1[tid][g] = routed[g] * s.spectral;
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0u; j < n; ++j) {
            float tap = tg_rx[j][lx] * tg_ry[j][ly];
            for (uint g = 0u; g < gpols; ++g) {
                bin_twosum_f2(a0[g], ae0[g], tg_v0[j][g] * tap);
                bin_twosum_f2(a1[g], ae1[g], tg_v1[j][g] * tap);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }

    uint gx = uint(ch.tile_origin.x) + lx;
    uint gy = uint(ch.tile_origin.y) + ly;
    if (gx < p.tile_shape.x && gy < p.tile_shape.y) {
        ulong tc = ulong(p.tile_shape.x) * ulong(p.tile_shape.y);
        ulong cell = ulong(gy) * ulong(p.tile_shape.x) + ulong(gx);
        for (uint g = 0u; g < gpols; ++g) {
            ulong blk = ulong((ch.plane * gpols + g) * p.terms + p.term_base);
            ulong dat = 2UL * (blk * tc + cell);
            bin_flush_c(acc, dat, a0[g], ae0[g], acc.scales[blk]);
            bin_flush_c(acc, dat + 2UL * tc, a1[g], ae1[g], acc.scales[blk + 1UL]);
        }
    }
}
