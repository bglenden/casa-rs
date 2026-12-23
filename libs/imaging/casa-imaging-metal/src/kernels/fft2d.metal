// SPDX-License-Identifier: LGPL-3.0-or-later
// Fused 4-step mixed-radix (2^a * 3^b * 5^c) Stockham 2D centered complex-to-complex
// f32 FFT kernels for improved W-stacking (`wgridder`), with zero-row/column pruning,
// checkerboard centering (zero extra fftshift passes), fused `w`-screen phase multiply
// + de-apodization, and standalone CPU-FFTW fallback screen kernels.

#include <metal_stdlib>
using namespace metal;

constant float FFT_TAU = 6.28318530717958647692f;
constant float FFT_C3 = -0.5f;
constant float FFT_S3 = 0.86602540378443864676f;
constant float FFT_C5_1 = 0.30901699437494742410f;
constant float FFT_S5_1 = 0.95105651629515357212f;
constant float FFT_C5_2 = -0.80901699437494742410f;
constant float FFT_S5_2 = 0.58778525229247312917f;

struct FftAxisParams {
    uint n;             // Total axis length `N = n1 * n2` (even).
    uint n1;            // First 4-step factor (`<= 256`).
    uint n2;            // Second 4-step factor (`<= 256`).
    uint n_stages1;     // Number of Stockham stages for `n1` (`<= 8`).
    uint n_stages2;     // Number of Stockham stages for `n2` (`<= 8`).
    uint batch1;        // Parallel columns/rows per TG for `n1` (`4, 8, or 16`).
    uint batch2;        // Parallel columns/rows per TG for `n2` (`4, 8, or 16`).
    float center_sign;  // `(-1)^(N/2)`: `+1.0` if `N % 4 == 0`, else `-1.0`.
    uchar stages1[8];   // Radices (`2, 3, 4, or 5`) multiplying to `n1`.
    uchar stages2[8];   // Radices (`2, 3, 4, or 5`) multiplying to `n2`.
};

struct Fft2dParams {
    FftAxisParams ax_x;
    FftAxisParams ax_y;
    uint img_nx;
    uint img_ny;
    uint ox;            // Image left origin in padded grid.
    uint oy;            // Image bottom origin in padded grid.
    float ref_x;
    float ref_y;
    float dx;
    float dy;
    float n_minus_1_min;
    float inv_delta_n;
    float n_mid_minus_1;
    float wk;           // Current `w`-layer coordinate in wavelengths.
    uint corr_w_len;    // Length of 1D `corr_w` LUT (`1024`).
    uint is_complex_sky;// `0` = real `float` model/sky (Stokes I), `1` = complex `float2`.
};

static inline float2 fft_cmul(float2 a, float2 b) {
    return float2(a.x * b.x - a.y * b.y, a.x * b.y + a.y * b.x);
}

static inline float2 fft_cis_turns(float turns) {
    float frac = turns - rint(turns);
    float c;
    float s = precise::sincos(FFT_TAU * frac, c);
    return float2(c, s);
}

static inline float2 fft_cis(float angle) {
    float c;
    float s = precise::sincos(angle, c);
    return float2(c, s);
}

static inline float lookup_corr_w(device const float *lut, uint lut_len, float u_norm) {
    float u = clamp(u_norm, 0.0f, 1.0f) * float(lut_len - 1u);
    uint idx = min(uint(u), lut_len - 2u);
    float frac = u - float(idx);
    return fma(lut[idx + 1u] - lut[idx], frac, lut[idx]);
}

// Compute `n(l,m) - 1 = -r^2 / (1 + sqrt(1 - r^2))` without catastrophic cancellation.
static inline float pixel_nm1(uint ix, uint iy, constant Fft2dParams &p) {
    float l = (float(ix) - p.ref_x) * p.dx;
    float m = (float(iy) - p.ref_y) * p.dy;
    float r2 = min(l * l + m * m, 0.999999f);
    return -r2 / (1.0f + sqrt(max(0.0f, 1.0f - r2)));
}

// Execute `batch` parallel length-`len` 1D Stockham FFTs in threadgroup ping-pong
// buffers `buf0`, `buf1` laid out as `[index * stride + b]` (`stride = batch + 1`).
// Returns the pointer (`buf0` or `buf1`) holding the final transformed result.
static inline threadgroup float2 *fft1d_stockham_tg(
    threadgroup float2 *buf0,
    threadgroup float2 *buf1,
    uint len,
    uint n_stages,
    const thread uchar *stages,
    uint batch,
    uint stride,
    uint tid,
    uint tg_threads,
    float sign
) {
    uint b = tid % batch;
    uint lane_k = tid / batch;
    uint k_stride = tg_threads / batch;

    threadgroup float2 *src = buf0;
    threadgroup float2 *dst = buf1;
    uint m = 1u;

    for (uint s = 0u; s < n_stages; ++s) {
        uint r = uint(stages[s]);
        uint m_next = m * r;
        uint q = len / m_next;
        uint total_bf = q * m; // == len / r
        float inv_m_next = 1.0f / float(m_next);

        for (uint idx = lane_k; idx < total_bf; idx += k_stride) {
            uint j = idx / m;
            uint k = idx - j * m;
            uint base_in = j * m + k;
            uint qm = q * m;

            float2 w1 = (m > 1u && k > 0u)
                ? fft_cis(sign * FFT_TAU * (float(k) * inv_m_next))
                : float2(1.0f, 0.0f);

            if (r == 2u) {
                float2 t0 = src[base_in * stride + b];
                float2 t1 = src[(base_in + qm) * stride + b];
                if (m > 1u && k > 0u) {
                    t1 = fft_cmul(t1, w1);
                }
                uint out0 = (j * 2u) * m + k;
                dst[out0 * stride + b] = t0 + t1;
                dst[(out0 + m) * stride + b] = t0 - t1;
            } else if (r == 4u) {
                float2 t0 = src[base_in * stride + b];
                float2 t1 = src[(base_in + qm) * stride + b];
                float2 t2 = src[(base_in + 2u * qm) * stride + b];
                float2 t3 = src[(base_in + 3u * qm) * stride + b];
                if (m > 1u && k > 0u) {
                    float2 w2 = fft_cmul(w1, w1);
                    float2 w3 = fft_cmul(w2, w1);
                    t1 = fft_cmul(t1, w1);
                    t2 = fft_cmul(t2, w2);
                    t3 = fft_cmul(t3, w3);
                }
                float2 a0 = t0 + t2;
                float2 a1 = t0 - t2;
                float2 b0 = t1 + t3;
                float2 b1 = t1 - t3;
                float2 b1_rot = float2(-sign * b1.y, sign * b1.x);
                uint out0 = (j * 4u) * m + k;
                dst[out0 * stride + b] = a0 + b0;
                dst[(out0 + m) * stride + b] = a1 + b1_rot;
                dst[(out0 + 2u * m) * stride + b] = a0 - b0;
                dst[(out0 + 3u * m) * stride + b] = a1 - b1_rot;
            } else if (r == 3u) {
                float2 t0 = src[base_in * stride + b];
                float2 t1 = src[(base_in + qm) * stride + b];
                float2 t2 = src[(base_in + 2u * qm) * stride + b];
                if (m > 1u && k > 0u) {
                    float2 w2 = fft_cmul(w1, w1);
                    t1 = fft_cmul(t1, w1);
                    t2 = fft_cmul(t2, w2);
                }
                float2 u = t1 + t2;
                float2 v = t1 - t2;
                float2 m1 = t0 + FFT_C3 * u;
                float s3 = sign * FFT_S3;
                float2 m2 = float2(-s3 * v.y, s3 * v.x);
                uint out0 = (j * 3u) * m + k;
                dst[out0 * stride + b] = t0 + u;
                dst[(out0 + m) * stride + b] = m1 + m2;
                dst[(out0 + 2u * m) * stride + b] = m1 - m2;
            } else {
                // Radix 5
                float2 t0 = src[base_in * stride + b];
                float2 t1 = src[(base_in + qm) * stride + b];
                float2 t2 = src[(base_in + 2u * qm) * stride + b];
                float2 t3 = src[(base_in + 3u * qm) * stride + b];
                float2 t4 = src[(base_in + 4u * qm) * stride + b];
                if (m > 1u && k > 0u) {
                    float2 w2 = fft_cmul(w1, w1);
                    float2 w3 = fft_cmul(w2, w1);
                    float2 w4 = fft_cmul(w2, w2);
                    t1 = fft_cmul(t1, w1);
                    t2 = fft_cmul(t2, w2);
                    t3 = fft_cmul(t3, w3);
                    t4 = fft_cmul(t4, w4);
                }
                float2 a1 = t1 + t4;
                float2 b1 = t1 - t4;
                float2 a2 = t2 + t3;
                float2 b2 = t2 - t3;
                float2 r1 = t0 + FFT_C5_1 * a1 + FFT_C5_2 * a2;
                float2 r2 = t0 + FFT_C5_2 * a1 + FFT_C5_1 * a2;
                float s1 = sign * FFT_S5_1;
                float s2 = sign * FFT_S5_2;
                float2 im1 = s1 * b1 + s2 * b2;
                float2 im2 = s2 * b1 - s1 * b2;
                float2 i1 = float2(-im1.y, im1.x);
                float2 i2 = float2(-im2.y, im2.x);
                uint out0 = (j * 5u) * m + k;
                dst[out0 * stride + b] = t0 + a1 + a2;
                dst[(out0 + m) * stride + b] = r1 + i1;
                dst[(out0 + 2u * m) * stride + b] = r2 + i2;
                dst[(out0 + 3u * m) * stride + b] = r2 - i2;
                dst[(out0 + 4u * m) * stride + b] = r1 - i1;
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        threadgroup float2 *swap = src;
        src = dst;
        dst = swap;
        m = m_next;
    }
    return src;
}

// ============================================================================
// Forward 2D Centered FFT (`model [img_ny, img_nx]` -> centered UV grid `[ny, nx]`)
// ============================================================================

// Forward Pass 1: Fused `exp(+2pi i w_k (nm1 - n_mid)) * corr * (-1)^x` + X-step 1
// (length `n1x`) + 4-step twiddle, ONLY over active rows `iy in 0..img_ny`.
// Grid dispatch: `(ceil(n2x / batch1), img_ny, 1)`, threads per TG: `(128, 1, 1)`.
kernel void fft2d_fwd_x1_screen(
    device const float *model_real [[buffer(0)]],
    device const float2 *model_cplx [[buffer(1)]],
    device const float *corr_x [[buffer(2)]],
    device const float *corr_y [[buffer(3)]],
    device const float *corr_w_lut [[buffer(4)]],
    device float2 *tmp_out [[buffer(5)]],
    constant Fft2dParams &p [[buffer(6)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint iy = tgid.y;
    if (iy >= p.img_ny) {
        return;
    }
    uint n1 = p.ax_x.n1;
    uint n2 = p.ax_x.n2;
    uint batch = p.ax_x.batch1;
    uint stride = batch + 1u;
    uint j2_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint j2 = j2_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n1 * stride;

    float cy = corr_y[iy];
    uint row_model = iy * p.img_nx;
    for (uint j1 = lane; j1 < n1; j1 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (j2 < n2) {
            uint x = j1 * n2 + j2;
            if (x >= p.ox && x < p.ox + p.img_nx) {
                uint ix = x - p.ox;
                float2 mv = (p.is_complex_sky != 0u)
                    ? model_cplx[row_model + ix]
                    : float2(model_real[row_model + ix], 0.0f);
                if (mv.x != 0.0f || mv.y != 0.0f) {
                    float nm1 = pixel_nm1(ix, iy, p);
                    float cw = lookup_corr_w(corr_w_lut, p.corr_w_len, (nm1 - p.n_minus_1_min) * p.inv_delta_n);
                    float c_tot = corr_x[ix] * cy * cw;
                    float2 ph = fft_cis_turns(p.wk * (nm1 - p.n_mid_minus_1));
                    val = fft_cmul(mv, ph) * c_tot;
                    if ((x & 1u) != 0u) {
                        val = -val;
                    }
                }
            }
        }
        buf0[j1 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_x.stages1[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n1, p.ax_x.n_stages1, stages, batch, stride, tid, tg_threads, -1.0f
    );

    if (j2 < n2) {
        float inv_nx = 1.0f / float(p.ax_x.n);
        ulong row_off = ulong(iy) * ulong(p.ax_x.n);
        for (uint k1 = lane; k1 < n1; k1 += k_stride) {
            float2 v = res[k1 * stride + b];
            float2 tw = fft_cis(-FFT_TAU * (float(k1 * j2) * inv_nx));
            tmp_out[row_off + ulong(k1) * ulong(n2) + ulong(j2)] = fft_cmul(v, tw);
        }
    }
}

// Forward Pass 2: X-step 2 (length `n2x`) + `(-1)^kx * (-1)^(nx/2)` -> `grid[iy, kx]`.
// Grid dispatch: `(ceil(n1x / batch2), img_ny, 1)`, threads per TG: `(128, 1, 1)`.
kernel void fft2d_fwd_x2(
    device const float2 *tmp_in [[buffer(0)]],
    device float2 *grid_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint iy = tgid.y;
    if (iy >= p.img_ny) {
        return;
    }
    uint n1 = p.ax_x.n1;
    uint n2 = p.ax_x.n2;
    uint batch = p.ax_x.batch2;
    uint stride = batch + 1u;
    uint k1_base = tgid.x * batch;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n2 * stride;

    // Coalesced load along contiguous `j2` for `b in 0..batch`, storing into `buf0[j2 * stride + b]`.
    ulong row_off = ulong(iy) * ulong(p.ax_x.n);
    uint active_b = min(batch, n1 - k1_base);
    uint total_load = active_b * n2;
    for (uint i = tid; i < total_load; i += tg_threads) {
        uint b_loc = i / n2;
        uint j2_loc = i - b_loc * n2;
        uint k1_loc = k1_base + b_loc;
        buf0[j2_loc * stride + b_loc] = tmp_in[row_off + ulong(k1_loc) * ulong(n2) + ulong(j2_loc)];
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_x.stages2[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n2, p.ax_x.n_stages2, stages, batch, stride, tid, tg_threads, -1.0f
    );

    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint k1 = k1_base + b;
    if (k1 < n1) {
        float csign = p.ax_x.center_sign;
        for (uint k2 = lane; k2 < n2; k2 += k_stride) {
            uint kx = k2 * n1 + k1;
            float2 v = res[k2 * stride + b] * csign;
            if ((kx & 1u) != 0u) {
                v = -v;
            }
            grid_out[row_off + ulong(kx)] = v;
        }
    }
}

// Forward Pass 3: Zero-row pruned Y-step 1 (`y in [oy, oy + img_ny)`) + `(-1)^y` + 4-step twiddle.
// Grid dispatch: `(ceil(nx / batch1_y), n2y, 1)`, threads per TG: `(128, 1, 1)`.
kernel void fft2d_fwd_y1(
    device const float2 *grid_in [[buffer(0)]],
    device float2 *tmp_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint j2 = tgid.y;
    uint n1 = p.ax_y.n1;
    uint n2 = p.ax_y.n2;
    if (j2 >= n2) {
        return;
    }
    uint nx = p.ax_x.n;
    uint batch = p.ax_y.batch1;
    uint stride = batch + 1u;
    uint kx_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint kx = kx_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n1 * stride;

    for (uint j1 = lane; j1 < n1; j1 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (kx < nx) {
            uint y = j1 * n2 + j2;
            if (y >= p.oy && y < p.oy + p.img_ny) {
                uint iy = y - p.oy;
                val = grid_in[ulong(iy) * ulong(nx) + ulong(kx)];
                if ((y & 1u) != 0u) {
                    val = -val;
                }
            }
        }
        buf0[j1 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_y.stages1[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n1, p.ax_y.n_stages1, stages, batch, stride, tid, tg_threads, -1.0f
    );

    if (kx < nx) {
        float inv_ny = 1.0f / float(p.ax_y.n);
        for (uint k1 = lane; k1 < n1; k1 += k_stride) {
            float2 v = res[k1 * stride + b];
            float2 tw = fft_cis(-FFT_TAU * (float(k1 * j2) * inv_ny));
            ulong out_row = ulong(k1 * n2 + j2);
            tmp_out[out_row * ulong(nx) + ulong(kx)] = fft_cmul(v, tw);
        }
    }
}

// Forward Pass 4: Y-step 2 + `(-1)^ky * (-1)^(ny/2)` -> final centered UV grid `[ny, nx]`.
// Grid dispatch: `(ceil(nx / batch2_y), n1y, 1)`, threads per TG: `(128, 1, 1)`.
kernel void fft2d_fwd_y2(
    device const float2 *tmp_in [[buffer(0)]],
    device float2 *grid_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint k1 = tgid.y;
    uint n1 = p.ax_y.n1;
    uint n2 = p.ax_y.n2;
    if (k1 >= n1) {
        return;
    }
    uint nx = p.ax_x.n;
    uint batch = p.ax_y.batch2;
    uint stride = batch + 1u;
    uint kx_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint kx = kx_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n2 * stride;

    for (uint j2 = lane; j2 < n2; j2 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (kx < nx) {
            ulong in_row = ulong(k1 * n2 + j2);
            val = tmp_in[in_row * ulong(nx) + ulong(kx)];
        }
        buf0[j2 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_y.stages2[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n2, p.ax_y.n_stages2, stages, batch, stride, tid, tg_threads, -1.0f
    );

    if (kx < nx) {
        float csign = p.ax_y.center_sign;
        for (uint k2 = lane; k2 < n2; k2 += k_stride) {
            uint ky = k2 * n1 + k1;
            float2 v = res[k2 * stride + b] * csign;
            if ((ky & 1u) != 0u) {
                v = -v;
            }
            grid_out[ulong(ky) * ulong(nx) + ulong(kx)] = v;
        }
    }
}

// ============================================================================
// Inverse 2D Centered FFT (`centered UV grid [ny, nx]` -> accumulate into `sky_accum`)
// ============================================================================

// Inverse Pass 1: Y-step 1 (`sign = +1`, `(-1)^y`, 4-step twiddle) over full `ny`.
kernel void fft2d_inv_y1(
    device const float2 *grid_in [[buffer(0)]],
    device float2 *tmp_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint j2 = tgid.y;
    uint n1 = p.ax_y.n1;
    uint n2 = p.ax_y.n2;
    if (j2 >= n2) {
        return;
    }
    uint nx = p.ax_x.n;
    uint batch = p.ax_y.batch1;
    uint stride = batch + 1u;
    uint kx_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint kx = kx_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n1 * stride;

    for (uint j1 = lane; j1 < n1; j1 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (kx < nx) {
            uint y = j1 * n2 + j2;
            val = grid_in[ulong(y) * ulong(nx) + ulong(kx)];
            if ((y & 1u) != 0u) {
                val = -val;
            }
        }
        buf0[j1 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_y.stages1[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n1, p.ax_y.n_stages1, stages, batch, stride, tid, tg_threads, 1.0f
    );

    if (kx < nx) {
        float inv_ny = 1.0f / float(p.ax_y.n);
        for (uint k1 = lane; k1 < n1; k1 += k_stride) {
            float2 v = res[k1 * stride + b];
            float2 tw = fft_cis(FFT_TAU * (float(k1 * j2) * inv_ny));
            ulong out_row = ulong(k1 * n2 + j2);
            tmp_out[out_row * ulong(nx) + ulong(kx)] = fft_cmul(v, tw);
        }
    }
}

// Inverse Pass 2: Y-step 2 (`sign = +1`, `(-1)^ky * (-1)^(ny/2)`) writing ONLY
// cropped rows `ky in [oy, oy + img_ny)` into `grid_out[(ky - oy) * nx + kx]`.
kernel void fft2d_inv_y2(
    device const float2 *tmp_in [[buffer(0)]],
    device float2 *grid_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint k1 = tgid.y;
    uint n1 = p.ax_y.n1;
    uint n2 = p.ax_y.n2;
    if (k1 >= n1) {
        return;
    }
    uint nx = p.ax_x.n;
    uint batch = p.ax_y.batch2;
    uint stride = batch + 1u;
    uint kx_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint kx = kx_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n2 * stride;

    for (uint j2 = lane; j2 < n2; j2 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (kx < nx) {
            ulong in_row = ulong(k1 * n2 + j2);
            val = tmp_in[in_row * ulong(nx) + ulong(kx)];
        }
        buf0[j2 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_y.stages2[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n2, p.ax_y.n_stages2, stages, batch, stride, tid, tg_threads, 1.0f
    );

    if (kx < nx) {
        float csign = p.ax_y.center_sign;
        for (uint k2 = lane; k2 < n2; k2 += k_stride) {
            uint ky = k2 * n1 + k1;
            if (ky >= p.oy && ky < p.oy + p.img_ny) {
                float2 v = res[k2 * stride + b] * csign;
                if ((ky & 1u) != 0u) {
                    v = -v;
                }
                grid_out[ulong(ky - p.oy) * ulong(nx) + ulong(kx)] = v;
            }
        }
    }
}

// Inverse Pass 3: X-step 1 (`sign = +1`, `(-1)^x`, 4-step twiddle) over cropped `iy in 0..img_ny`.
kernel void fft2d_inv_x1(
    device const float2 *grid_in [[buffer(0)]],
    device float2 *tmp_out [[buffer(1)]],
    constant Fft2dParams &p [[buffer(2)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint iy = tgid.y;
    if (iy >= p.img_ny) {
        return;
    }
    uint n1 = p.ax_x.n1;
    uint n2 = p.ax_x.n2;
    uint batch = p.ax_x.batch1;
    uint stride = batch + 1u;
    uint j2_base = tgid.x * batch;
    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint j2 = j2_base + b;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n1 * stride;

    ulong row_off = ulong(iy) * ulong(p.ax_x.n);
    for (uint j1 = lane; j1 < n1; j1 += k_stride) {
        float2 val = float2(0.0f, 0.0f);
        if (j2 < n2) {
            uint x = j1 * n2 + j2;
            val = grid_in[row_off + ulong(x)];
            if ((x & 1u) != 0u) {
                val = -val;
            }
        }
        buf0[j1 * stride + b] = val;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_x.stages1[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n1, p.ax_x.n_stages1, stages, batch, stride, tid, tg_threads, 1.0f
    );

    if (j2 < n2) {
        float inv_nx = 1.0f / float(p.ax_x.n);
        for (uint k1 = lane; k1 < n1; k1 += k_stride) {
            float2 v = res[k1 * stride + b];
            float2 tw = fft_cis(FFT_TAU * (float(k1 * j2) * inv_nx));
            tmp_out[row_off + ulong(k1) * ulong(n2) + ulong(j2)] = fft_cmul(v, tw);
        }
    }
}

// Inverse Pass 4: X-step 2 (`sign = +1`, `(-1)^kx * (-1)^(nx/2)`) + crop `[ox, ox + img_nx)`
// + fused `exp(-2pi i w_k (nm1 - n_mid))` accumulate directly into `sky_accum[iy, ix]`.
kernel void fft2d_inv_x2_screen(
    device const float2 *tmp_in [[buffer(0)]],
    device float *sky_real [[buffer(1)]],
    device float2 *sky_cplx [[buffer(2)]],
    constant Fft2dParams &p [[buffer(3)]],
    threadgroup float2 *tg_mem [[threadgroup(0)]],
    uint3 tgid [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]],
    uint3 tg_threads3 [[threads_per_threadgroup]]
) {
    uint tg_threads = tg_threads3.x;
    uint iy = tgid.y;
    if (iy >= p.img_ny) {
        return;
    }
    uint n1 = p.ax_x.n1;
    uint n2 = p.ax_x.n2;
    uint batch = p.ax_x.batch2;
    uint stride = batch + 1u;
    uint k1_base = tgid.x * batch;

    threadgroup float2 *buf0 = tg_mem;
    threadgroup float2 *buf1 = tg_mem + n2 * stride;

    ulong row_off = ulong(iy) * ulong(p.ax_x.n);
    uint active_b = min(batch, n1 - k1_base);
    uint total_load = active_b * n2;
    for (uint i = tid; i < total_load; i += tg_threads) {
        uint b_loc = i / n2;
        uint j2_loc = i - b_loc * n2;
        uint k1_loc = k1_base + b_loc;
        buf0[j2_loc * stride + b_loc] = tmp_in[row_off + ulong(k1_loc) * ulong(n2) + ulong(j2_loc)];
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);

    uchar stages[8];
    for (uint i = 0u; i < 8u; ++i) {
        stages[i] = p.ax_x.stages2[i];
    }
    threadgroup float2 *res = fft1d_stockham_tg(
        buf0, buf1, n2, p.ax_x.n_stages2, stages, batch, stride, tid, tg_threads, 1.0f
    );

    uint b = tid % batch;
    uint lane = tid / batch;
    uint k_stride = tg_threads / batch;
    uint k1 = k1_base + b;
    if (k1 < n1) {
        float csign = p.ax_x.center_sign;
        ulong sky_row = ulong(iy) * ulong(p.img_nx);
        for (uint k2 = lane; k2 < n2; k2 += k_stride) {
            uint kx = k2 * n1 + k1;
            if (kx >= p.ox && kx < p.ox + p.img_nx) {
                uint ix = kx - p.ox;
                float2 v = res[k2 * stride + b] * csign;
                if ((kx & 1u) != 0u) {
                    v = -v;
                }
                float nm1 = pixel_nm1(ix, iy, p);
                float2 ph = fft_cis_turns(-p.wk * (nm1 - p.n_mid_minus_1));
                float2 prod = fft_cmul(v, ph);
                ulong idx = sky_row + ulong(ix);
                if (p.is_complex_sky != 0u) {
                    sky_cplx[idx] += prod;
                } else {
                    sky_real[idx] += prod.x;
                }
            }
        }
    }
}

// ============================================================================
// Standalone screen kernels for CPU-FFTW fallback on non-2-3-5 grid radices
// ============================================================================

kernel void wstack_prep_screen_full(
    device const float *model_real [[buffer(0)]],
    device const float2 *model_cplx [[buffer(1)]],
    device const float *corr_x [[buffer(2)]],
    device const float *corr_y [[buffer(3)]],
    device const float *corr_w_lut [[buffer(4)]],
    device float2 *grid_out [[buffer(5)]],
    constant Fft2dParams &p [[buffer(6)]],
    uint2 gid [[thread_position_in_grid]]
) {
    uint ix = gid.x;
    uint iy = gid.y;
    if (ix >= p.img_nx || iy >= p.img_ny) {
        return;
    }
    ulong idx = ulong(iy) * ulong(p.img_nx) + ulong(ix);
    float2 mv = (p.is_complex_sky != 0u) ? model_cplx[idx] : float2(model_real[idx], 0.0f);
    float2 out_v = float2(0.0f, 0.0f);
    if (mv.x != 0.0f || mv.y != 0.0f) {
        float nm1 = pixel_nm1(ix, iy, p);
        float cw = lookup_corr_w(corr_w_lut, p.corr_w_len, (nm1 - p.n_minus_1_min) * p.inv_delta_n);
        float c_tot = corr_x[ix] * corr_y[iy] * cw;
        float2 ph = fft_cis_turns(p.wk * (nm1 - p.n_mid_minus_1));
        out_v = fft_cmul(mv, ph) * c_tot;
    }
    ulong dst = ulong(p.oy + iy) * ulong(p.ax_x.n) + ulong(p.ox + ix);
    grid_out[dst] = out_v;
}

kernel void wstack_accum_screen_full(
    device const float2 *grid_in [[buffer(0)]],
    device float *sky_real [[buffer(1)]],
    device float2 *sky_cplx [[buffer(2)]],
    constant Fft2dParams &p [[buffer(3)]],
    uint2 gid [[thread_position_in_grid]]
) {
    uint ix = gid.x;
    uint iy = gid.y;
    if (ix >= p.img_nx || iy >= p.img_ny) {
        return;
    }
    ulong src = ulong(p.oy + iy) * ulong(p.ax_x.n) + ulong(p.ox + ix);
    float2 v = grid_in[src];
    float nm1 = pixel_nm1(ix, iy, p);
    float2 ph = fft_cis_turns(-p.wk * (nm1 - p.n_mid_minus_1));
    float2 prod = fft_cmul(v, ph);
    ulong idx = ulong(iy) * ulong(p.img_nx) + ulong(ix);
    if (p.is_complex_sky != 0u) {
        sky_cplx[idx] += prod;
    } else {
        sky_real[idx] += prod.x;
    }
}
