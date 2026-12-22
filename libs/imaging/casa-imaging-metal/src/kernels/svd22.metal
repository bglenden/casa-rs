// SPDX-License-Identifier: LGPL-3.0-or-later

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
                st->gpol[used] = mapped_gpol(p, routes.gpol[r], conj_val);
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
    bool conj_pred = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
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
                uint gpol_m = uint(mapped_gpol(p, routes.gpol[r], conj_pred));
                ulong at = m_base + ulong(gpol_m * p.model_terms) * 22UL;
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
    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol] * w_m);
        if (conj_pred) {
            sum = cconj(sum);
        }
        predicted[vpol] = cmul(sum, inverse_norms[index * p.npol + vpol]);
    }
}

// Single-cell coalesced `M = 22` forward gather for one output-plane leg of
// `linear_cube_residual_svd22` (`p.model_terms == 1`, `gpols == 4`).
static inline void gather_svd22_linear_leg(int2 model_origin, uint model_plane, ushort2 fine,
                                           uint w_positive, bool conj_pred, float2 alpha,
                                           device const float2 *model_svd,
                                           constant SvdTables &svd, constant Params &p,
                                           uint lane, thread float2 *pred) {
    int mcx = model_origin.x + 3;
    int mcy = model_origin.y + 3;
    if (mcx < 0 || mcy < 0 || mcx >= int(p.model_shape.x) || mcy >= int(p.model_shape.y)) {
        return;
    }
    float2 sums[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    float w_m = 0.0f;
    if (lane < 22u) {
        uint r_m = svd.mode_r[lane];
        uint c_m = svd.mode_c[lane];
        w_m = svd.a[uint(fine.y) * 5u + r_m] * svd.a[uint(fine.x) * 5u + c_m];
        if (w_m != 0.0f) {
            constant RouteTable &routes = p.forward[w_positive];
            ulong model_cells = ulong(p.model_shape.x) * ulong(p.model_shape.y);
            ulong cell = ulong(model_plane) * model_cells
                       + ulong(mcy) * ulong(p.model_shape.x)
                       + ulong(mcx);
            ulong m_base = cell * (4UL * 22UL) + ulong(lane);
            for (uint r = 0u; r < routes.count; ++r) {
                uint gpol_m = uint(mapped_gpol(p, routes.gpol[r], conj_pred));
                float2 m_sum = model_svd[m_base + ulong(gpol_m) * 22UL];
                uchar mask = routes.vpols[r];
                for (uint vpol = 0u; vpol < p.npol; ++vpol) {
                    if ((mask >> vpol) & 1u) {
                        sums[vpol] += m_sum;
                    }
                }
            }
        }
    }
    for (uint vpol = 0u; vpol < p.npol; ++vpol) {
        float2 sum = simd_sum(sums[vpol] * w_m);
        if (conj_pred) {
            sum = cconj(sum);
        }
        pred[vpol] += cmul(sum, alpha);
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
    LinearPairRecord lp = pairs[index];
    float2 pred[MAX_POLS] = {float2(0.0f), float2(0.0f), float2(0.0f), float2(0.0f)};
    if ((s.flags & PREDICTS) != 0u) {
        bool conj0 = FC_HALF_PLANE && ((s.flags & CONJUGATE_PREDICTED) != 0u);
        if (FC_SVD22_MODEL) {
            gather_svd22_linear_leg(lp.p0_origin, s.model_plane, s.prediction_fine,
                                    (s.flags >> 1u) & 1u, conj0, lp.p0_alpha,
                                    model_svd, svd, p, simd_lane, pred);
        } else {
            Table t0 = tables[s.prediction_table];
            Sample s0 = s;
            s0.fine = s.prediction_fine;
            bool rev0 = FC_HALF_PLANE && ((s.flags & REVERSE_TAPS_FORWARD) != 0u);
            gather_model_simd(s0, t0, lp.p0_origin, (s.flags >> 1u) & 1u,
                              (s.flags & CONJUGATE_FORWARD) != 0u, conj0,
                              rev0, lp.p0_alpha, rows, dense, model, p,
                              simd_lane, simd_width, nullptr, false, pred);
        }
    }
    if ((s.flags & P1_PREDICTS) != 0u) {
        bool conj1 = FC_HALF_PLANE && ((s.flags & P1_CONJUGATE_PREDICTED) != 0u);
        if (FC_SVD22_MODEL) {
            gather_svd22_linear_leg(lp.p1_origin, lp.p1_plane, lp.p1_fine,
                                    (s.flags >> 11u) & 1u, conj1, lp.p1_alpha,
                                    model_svd, svd, p, simd_lane, pred);
        } else {
            uint t1_idx = as_type<uint>(s.spectral);
            Table t1 = tables[t1_idx];
            Sample s1 = s;
            s1.fine = lp.p1_fine;
            s1.model_plane = lp.p1_plane;
            bool rev1 = FC_HALF_PLANE && ((s.flags & P1_REVERSE_TAPS_FORWARD) != 0u);
            gather_model_simd(s1, t1, lp.p1_origin, (s.flags >> 11u) & 1u,
                              (s.flags & P1_CONJUGATE_FORWARD) != 0u, conj1,
                              rev1, lp.p1_alpha, rows, dense, model, p,
                              simd_lane, simd_width, nullptr, false, pred);
        }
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
