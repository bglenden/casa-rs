// SPDX-License-Identifier: LGPL-3.0-or-later
//
// Adjoint spread helpers and entry points (single-lane, SIMD-group, and fused
// Data + PSF). Concatenated into the single MSL translation unit by `device.rs`.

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
            st.gpol[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
            gpols_arr[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
            gpols_arr[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
            gpols_arr[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
                st->gpol[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
