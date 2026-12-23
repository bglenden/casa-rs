// SPDX-License-Identifier: LGPL-3.0-or-later
//
// Forward gather, native prediction, fused residual, predict-and-grid-residual,
// and linear-cube residual kernels. Concatenated into the single MSL TU by `device.rs`.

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
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(mapped_gpol(p, routes.gpol[r], conj_pred))) * p.model_terms) * grid_cells;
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
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s.model_plane * gpols + uint(mapped_gpol(p, routes.gpol[r], conj_pred))) * p.model_terms) * grid_cells;
    }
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
    bool conj_pred = FC_HALF_PLANE && ((s_fwd.flags & CONJUGATE_PREDICTED) != 0u);
    ulong bases[MAX_ROUTES];
    for (uint r = 0; r < routes.count; ++r) {
        bases[r] = ulong((s_fwd.model_plane * gpols + uint(mapped_gpol(p, routes.gpol[r], conj_pred))) * p.model_terms) * grid_cells;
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
        bases[r] = ulong((s.model_plane * gpols + uint(mapped_gpol(p, routes.gpol[r], conj_pred))) * p.model_terms) * grid_cells;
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
        bases[r] = ulong((s.model_plane * gpols + uint(mapped_gpol(p, routes.gpol[r], conj_pred))) * p.model_terms) * grid_cells;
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
