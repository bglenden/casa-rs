// SPDX-License-Identifier: LGPL-3.0-or-later
//! Compact `(i0_w, uv_tile)`-sorted visibility sample storage for improved
//! W-stacking (`wgridder`) with exact `OwnerBytes` sizing and zero cross-layer
//! sample duplication.

use num_complex::{Complex32, Complex64};

use crate::error::OperatorError;
use crate::runner::TaskRunner;
use crate::sample::SampleBlock;

use super::plan::WStackPlan;

/// Fixed-point fractional grid-cell scaling (`1 / 32768` cell = `3e-5` cell,
/// keeping phase quantization error `< 4e-5 rad` at the image edge).
pub const UV_FRAC_SCALE: f64 = 32_768.0;
/// Bit 31 of [`WStackSample::meta`]: set when the original visibility had
/// `w < 0` and was 3D Hermitian-folded to `(-u, -v, -w)`.
pub const W_FLIPPED_BIT: u32 = 1_u32 << 31;
/// Mask extracting the original sequential sample index (`0..2^31 - 1`).
pub const ORIG_INDEX_MASK: u32 = !W_FLIPPED_BIT;
/// Maximum samples placed in one threadgroup tile work item so signed 32-bit
/// threadgroup fixed-point accumulators (`<= 2^20` per sample) can never
/// overflow (`1024 × 2^20 = 2^30 < 2^31 - 1`).
pub const MAX_SAMPLES_PER_TILE_WORK: u32 = 1024;

/// Compact 32-byte visibility sample stored once in [`WStackSampleStore`] for
/// `gpols == 1` (Stokes I / single correlation); additional grid polarizations
/// (`gpols > 1`) live in parallel sidecar arrays (`0 B` when `gpols == 1`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct WStackSample {
    /// Nearest integer grid `x` cell (`i16`).
    pub u_cell: i16,
    /// Signed fractional offset `(u - u_cell) · 32768` (`i16`).
    pub u_frac: i16,
    /// Nearest integer grid `y` cell (`i16`).
    pub v_cell: i16,
    /// Signed fractional offset `(v - v_cell) · 32768` (`i16`).
    pub v_frac: i16,
    /// Continuous `w` coordinate in layer units `(w_abs - w0) / dw`.
    pub w_coord: f32,
    /// Taylor spectral variable `(ν − ν₀)/ν₀` (`0.0` for `Constant`).
    pub spectral: f32,
    /// Grid polarization 0 combined imaging weight (`W_XX + W_YY` for Stokes I).
    pub weight: f32,
    /// Grid polarization 0 weighted, phasor- and shift-applied visibility real part.
    pub vis_re: f32,
    /// Grid polarization 0 weighted, phasor- and shift-applied visibility imaginary part.
    pub vis_im: f32,
    /// Bit 31 = `w_flipped`, bits `0..30` = original sequential sample index.
    pub meta: u32,
}

const _: () = assert!(size_of::<WStackSample>() == 32);

impl WStackSample {
    /// Reconstruct continuous grid `u` coordinate in `f64`.
    #[inline]
    #[must_use]
    pub fn u_grid(self) -> f64 {
        f64::from(self.u_cell) + f64::from(self.u_frac) / UV_FRAC_SCALE
    }

    /// Reconstruct continuous grid `v` coordinate in `f64`.
    #[inline]
    #[must_use]
    pub fn v_grid(self) -> f64 {
        f64::from(self.v_cell) + f64::from(self.v_frac) / UV_FRAC_SCALE
    }

    /// Whether the original visibility was 3D Hermitian-folded (`w < 0`).
    #[inline]
    #[must_use]
    pub const fn w_flipped(self) -> bool {
        (self.meta & W_FLIPPED_BIT) != 0
    }

    /// Original sequential sample index in `0..2^31 - 1`.
    #[inline]
    #[must_use]
    pub const fn orig_index(self) -> usize {
        (self.meta & ORIG_INDEX_MASK) as usize
    }

    /// Weighted visibility of grid polarization 0.
    #[inline]
    #[must_use]
    pub const fn vis0(self) -> Complex32 {
        Complex32::new(self.vis_re, self.vis_im)
    }
}

/// Extra grid-polarization weight and weighted visibility for `gpol >= 1`
/// (`gpols > 1`, e.g., `IQUV`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct WStackExtraPol {
    /// Combined imaging weight for this grid polarization.
    pub weight: f32,
    /// Weighted, phasor- and shift-applied visibility real part.
    pub vis_re: f32,
    /// Weighted, phasor- and shift-applied visibility imaginary part.
    pub vis_im: f32,
}

const _: () = assert!(size_of::<WStackExtraPol>() == 12);

/// Contiguous tile span inside one `i0_w` bucket.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TileSpan {
    /// Tile index `ty * ntx + tx`.
    pub tile_id: u32,
    /// Start index within the bucket's sorted samples.
    pub start: u32,
    /// Number of samples in this tile within the bucket.
    pub count: u32,
}

/// One `i0_w` bucket of samples sorted by `24×24` UV tile.
#[derive(Clone, Debug, Default)]
pub struct WStackBucket {
    /// Samples sorted by `tile_id` (`ty * ntx + tx`).
    pub samples: Vec<WStackSample>,
    /// Extra grid-polarization payloads `[sample_idx * (gpols - 1) + (gpol - 1)]`,
    /// empty when `gpols == 1`.
    pub extra_pols: Vec<WStackExtraPol>,
    /// Non-empty `(tile_id, start, count)` spans in ascending `tile_id` order.
    pub tiles: Vec<TileSpan>,
    /// Peak `|vis|` across all samples in this bucket (for fixed-point scaling).
    pub max_abs_vis: f32,
    /// Peak `weight` across all samples in this bucket (for PSF/residual scaling).
    pub max_weight: f32,
    /// Peak `|spectral|` across all samples in this bucket.
    pub max_abs_spectral: f32,
}

impl WStackBucket {
    /// Heap bytes owned by this bucket.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        (self.samples.capacity() * size_of::<WStackSample>()
            + self.extra_pols.capacity() * size_of::<WStackExtraPol>()
            + self.tiles.capacity() * size_of::<TileSpan>()) as u64
    }
}

/// Single-copy `(i0_w, uv_tile)`-sorted visibility sample store shared across
/// major cycles of one widefield W-stacking run.
#[derive(Clone, Debug)]
pub struct WStackSampleStore {
    plan: WStackPlan,
    gpols: usize,
    /// `plan.n_buckets()` buckets, each internally sorted by UV tile.
    buckets: Vec<WStackBucket>,
    /// Total admitted unflagged samples across all buckets.
    total_samples: usize,
    /// Exact `sumwt[gpol * psf_terms + term] = Σ W · s^term` in `f64`.
    sumwt: Vec<f64>,
    /// Observed minimum and maximum `|w|` in wavelengths across admitted samples.
    max_abs_w: f64,
}

impl WStackSampleStore {
    /// Exact bytes per admitted sample for `gpols` grid polarizations
    /// (`32 B` for Stokes I / single grid pol; `32 + 12·(gpols - 1)` for multi-pol).
    #[must_use]
    pub const fn bytes_per_sample(gpols: usize) -> u64 {
        size_of::<WStackSample>() as u64
            + (gpols.saturating_sub(1) as u64) * size_of::<WStackExtraPol>() as u64
    }

    /// Conservative upper bound on resident heap bytes for `n_samples` across
    /// `n_buckets` buckets with `gpols` grid polarizations (including tile-span
    /// index metadata).
    #[must_use]
    pub fn estimated_bytes(n_samples: usize, n_buckets: usize, gpols: usize) -> u64 {
        let samples = (n_samples as u64).saturating_mul(Self::bytes_per_sample(gpols));
        // Worst-case tile-span metadata is bounded by `min(n_samples, n_buckets * 65_536)`.
        let spans = (n_samples.min(n_buckets.saturating_mul(65_536)) as u64)
            .saturating_mul(size_of::<TileSpan>() as u64);
        let headers = (n_buckets as u64).saturating_mul(size_of::<WStackBucket>() as u64);
        samples.saturating_add(spans).saturating_add(headers)
    }

    /// Create an empty builder backed by `plan`.
    #[must_use]
    pub fn builder(plan: WStackPlan) -> WStackStoreBuilder {
        WStackStoreBuilder::new(plan)
    }

    /// Plan governing this store.
    #[must_use]
    pub const fn plan(&self) -> &WStackPlan {
        &self.plan
    }

    /// Number of grid polarizations stored per sample.
    #[must_use]
    pub const fn gpols(&self) -> usize {
        self.gpols
    }

    /// Total number of admitted samples across all buckets.
    #[must_use]
    pub const fn total_samples(&self) -> usize {
        self.total_samples
    }

    /// Whether the store holds zero samples.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.total_samples == 0
    }

    /// Buckets indexed by `i0_w ∈ 0..plan.n_buckets()`.
    #[must_use]
    pub fn buckets(&self) -> &[WStackBucket] {
        &self.buckets
    }

    /// Range of `i0_w` buckets contributing to `w`-layer `k`.
    #[must_use]
    pub fn layer_bucket_range(&self, k: usize) -> std::ops::Range<usize> {
        let w_w = self.plan.w_kernel().width as usize;
        let start = k.saturating_sub(w_w - 1);
        let end = (k + 1).min(self.buckets.len());
        start..end
    }

    /// `sumwt` of grid polarization `gpol` and spectral power `term`.
    #[must_use]
    pub fn sumwt_at(&self, gpol: usize, term: usize) -> f64 {
        let psf_terms = self.plan.basis().psf_terms();
        self.sumwt[gpol * psf_terms + term]
    }

    /// Maximum `|w|` in wavelengths across all admitted samples.
    #[must_use]
    pub const fn max_abs_w(&self) -> f64 {
        self.max_abs_w
    }

    /// Exact heap bytes currently owned by this store.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.plan.resident_bytes()
            + (self.buckets.capacity() * size_of::<WStackBucket>()) as u64
            + self.buckets.iter().map(WStackBucket::bytes).sum::<u64>()
            + (self.sumwt.capacity() * size_of::<f64>()) as u64
    }

    /// Extra polarization payload `(weight, vis)` for `gpol >= 1` of sample
    /// `local_idx` in `bucket`.
    #[inline]
    #[must_use]
    pub fn sample_gpol(
        &self,
        bucket: &WStackBucket,
        local_idx: usize,
        gpol: usize,
    ) -> (f32, Complex32) {
        if gpol == 0 {
            let s = bucket.samples[local_idx];
            (s.weight, s.vis0())
        } else {
            let extra = bucket.extra_pols[local_idx * (self.gpols - 1) + (gpol - 1)];
            (extra.weight, Complex32::new(extra.vis_re, extra.vis_im))
        }
    }
}

/// Incremental builder that ingests [`SampleBlock`]s directly into `i0_w`
/// buckets and sorts each bucket by `tile_side × tile_side` UV tile on [`Self::finish`].
pub struct WStackStoreBuilder {
    plan: WStackPlan,
    gpols: usize,
    partner: [u8; 4],
    pol_map: Vec<Option<u8>>,
    buckets: Vec<WStackBucket>,
    next_orig_index: usize,
    sumwt: Vec<f64>,
    max_abs_w: f64,
}

impl WStackStoreBuilder {
    /// Create an empty builder for `plan`.
    #[must_use]
    pub fn new(plan: WStackPlan) -> Self {
        let gpols = plan.polarization().grid_pols();
        let partner = plan.polarization().conj_partner().unwrap_or([0, 1, 2, 3]);
        let pol_map = plan.polarization().pol_map().to_vec();
        let psf_terms = plan.basis().psf_terms();
        let n_buckets = plan.n_buckets();
        Self {
            plan,
            gpols,
            partner,
            pol_map,
            buckets: vec![WStackBucket::default(); n_buckets],
            next_orig_index: 0,
            sumwt: vec![0.0; gpols * psf_terms],
            max_abs_w: 0.0,
        }
    }

    /// Total admitted samples ingested so far.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.next_orig_index
    }

    /// Whether no samples have been ingested yet.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.next_orig_index == 0
    }

    /// Current heap bytes owned by the builder's buckets.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.plan.resident_bytes()
            + (self.buckets.capacity() * size_of::<WStackBucket>()) as u64
            + self.buckets.iter().map(WStackBucket::bytes).sum::<u64>()
    }

    /// Ingest one [`SampleBlock`], returning the `orig_index` assigned to each
    /// sample in `block` (`u32::MAX` if dropped by `admits(w)`, out-of-grid, or
    /// zero weight).
    ///
    /// Samples are 3D Hermitian-folded when `w < 0`, multiplied by the
    /// shifted-`n_mid` scalar phasor `exp(-2πi |w| (n_mid - 1))`, and appended
    /// directly into their `i0_w` bucket.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] if total samples exceed `2^31 - 1`.
    pub fn push_block(
        &mut self,
        block: &SampleBlock<'_>,
        orig_indices_out: Option<&mut Vec<u32>>,
    ) -> Result<usize, OperatorError> {
        self.push_block_with_options(block, false, orig_indices_out)
    }

    /// As [`Self::push_block`], optionally retaining zero-weight samples (used
    /// for `savemodel='modelcolumn'` prediction on partially-flagged or
    /// zero-imaging-weight channels, which contribute zero to gridding/`sumwt`
    /// while still receiving predicted visibilities at `orig_index`).
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] if total samples exceed `2^31 - 1`.
    pub fn push_block_with_options(
        &mut self,
        block: &SampleBlock<'_>,
        keep_zero_weight: bool,
        orig_indices_out: Option<&mut Vec<u32>>,
    ) -> Result<usize, OperatorError> {
        let n_in = block.len();
        if let Some(out) = orig_indices_out {
            out.clear();
            out.resize(n_in, u32::MAX);
            return self.push_block_inner(block, keep_zero_weight, Some(out.as_mut_slice()));
        }
        self.push_block_inner(block, keep_zero_weight, None)
    }

    fn push_block_inner(
        &mut self,
        block: &SampleBlock<'_>,
        keep_zero_weight: bool,
        mut orig_out: Option<&mut [u32]>,
    ) -> Result<usize, OperatorError> {
        let [nx, ny] = self.plan.geometry().grid_shape();
        let scale = self.plan.geometry().scale();
        let half_x = (nx / 2) as f64;
        let half_y = (ny / 2) as f64;
        let npol = block.npol;
        let psf_terms = self.plan.basis().psf_terms();
        let mut accepted = 0_usize;

        for idx in 0..block.len() {
            let p = &block.placements[idx];
            if !self.plan.accepts_uvw(p.u, p.v, p.w) {
                continue;
            }
            let w_flipped = p.w < 0.0;
            let (u, v, w_abs) = if w_flipped {
                (-p.u, -p.v, -p.w)
            } else {
                (p.u, p.v, p.w)
            };
            let gx = u * scale[0] + half_x;
            let gy = v * scale[1] + half_y;
            let values = block.values_of(idx);
            let weights = block.weights_of(idx);
            let mut g_wt = [0.0_f64; 4];
            let mut g_vis = [Complex64::default(); 4];
            let mut any_wt = false;
            for vpol in 0..npol.min(self.pol_map.len()) {
                let Some(raw_gpol) = self.pol_map[vpol] else {
                    continue;
                };
                let wt = f64::from(weights[vpol]);
                if wt == 0.0 || !wt.is_finite() {
                    continue;
                }
                let val = values[vpol];
                if !val.re.is_finite() || !val.im.is_finite() {
                    continue;
                }
                let target_gpol = if w_flipped {
                    usize::from(self.partner[usize::from(raw_gpol)])
                } else {
                    usize::from(raw_gpol)
                };
                let v64 = Complex64::new(f64::from(val.re), f64::from(val.im));
                let folded_v = if w_flipped { v64.conj() } else { v64 };
                g_wt[target_gpol] += wt;
                g_vis[target_gpol] += folded_v;
                any_wt = true;
            }
            if !any_wt && !keep_zero_weight {
                continue;
            }
            if self.next_orig_index >= (ORIG_INDEX_MASK as usize) {
                return Err(OperatorError::ModelShape {
                    reason: "W-stacking sample store exceeds 2^31 - 1 samples",
                });
            }
            let orig_idx = self.next_orig_index as u32;
            self.next_orig_index += 1;
            if let Some(out) = orig_out.as_deref_mut() {
                out[idx] = orig_idx;
            }

            // `SampleBlock::values` already carries `W * V * phasor`. Multiply
            // by `conj(shift_phasor)` so the sample lives in the shifted `n - n_mid`
            // frame, making residual subtraction `vis - weight * P_raw` exact.
            let conj_shift = self.plan.shift_phasor(w_abs).conj();
            let (w_coord, bucket_idx) = self.plan.w_layer_and_bucket(w_abs);
            self.max_abs_w = self.max_abs_w.max(w_abs);

            // Accumulate `sumwt` on the ORIGINAL (un-swapped) grid polarizations
            // for exact CASA parity even under asymmetric partial flags.
            let spec = f64::from(p.spectral);
            for (g, &wt) in g_wt.iter().enumerate().take(self.gpols) {
                let orig_g = if w_flipped {
                    usize::from(self.partner[g])
                } else {
                    g
                };
                if wt != 0.0 {
                    let mut power = 1.0;
                    for slot in &mut self.sumwt[orig_g * psf_terms..][..psf_terms] {
                        *slot += wt * power;
                        power *= spec;
                    }
                }
            }

            let u_cell_f = gx.round();
            let v_cell_f = gy.round();
            let u_frac = ((gx - u_cell_f) * UV_FRAC_SCALE)
                .round()
                .clamp(-16_384.0, 16_384.0) as i16;
            let v_frac = ((gy - v_cell_f) * UV_FRAC_SCALE)
                .round()
                .clamp(-16_384.0, 16_384.0) as i16;
            let v0 = g_vis[0] * conj_shift;
            let sample = WStackSample {
                u_cell: u_cell_f as i16,
                u_frac,
                v_cell: v_cell_f as i16,
                v_frac,
                w_coord: w_coord as f32,
                spectral: p.spectral,
                weight: g_wt[0] as f32,
                vis_re: v0.re as f32,
                vis_im: v0.im as f32,
                meta: orig_idx | if w_flipped { W_FLIPPED_BIT } else { 0 },
            };

            let bucket = &mut self.buckets[bucket_idx];
            bucket.samples.push(sample);
            let mut max_v = v0.norm() as f32;
            let mut max_w = g_wt[0] as f32;
            if self.gpols > 1 {
                for g in 1..self.gpols {
                    let vg = g_vis[g] * conj_shift;
                    let wg = g_wt[g] as f32;
                    max_v = max_v.max(vg.norm() as f32);
                    max_w = max_w.max(wg);
                    bucket.extra_pols.push(WStackExtraPol {
                        weight: wg,
                        vis_re: vg.re as f32,
                        vis_im: vg.im as f32,
                    });
                }
            }
            bucket.max_abs_vis = bucket.max_abs_vis.max(max_v);
            bucket.max_weight = bucket.max_weight.max(max_w);
            bucket.max_abs_spectral = bucket.max_abs_spectral.max(p.spectral.abs());
            accepted += 1;
        }
        Ok(accepted)
    }

    /// Sort each `i0_w` bucket by `tile_side × tile_side` UV tile in parallel
    /// across `runner` and seal the store.
    ///
    /// Peak temporary sort scratch is bounded by one bucket per active lane
    /// (`~total_bytes / n_buckets` per thread), avoiding a full-store copy.
    ///
    /// # Errors
    ///
    /// Propagates runner errors (infallible for built-in runners).
    pub fn finish(self, runner: &impl TaskRunner) -> Result<WStackSampleStore, OperatorError> {
        let Self {
            plan,
            gpols,
            mut buckets,
            next_orig_index,
            sumwt,
            max_abs_w,
            ..
        } = self;
        let tile_side = plan.tile_side() as usize;
        let [ntx, nty] = plan.tile_grid_dims();
        let n_tiles = ntx * nty;

        runner.run_mut(&mut buckets, |_, bucket| {
            sort_bucket_by_tile(bucket, gpols, tile_side, ntx, n_tiles);
            Ok::<_, OperatorError>(())
        })?;

        Ok(WStackSampleStore {
            plan,
            gpols,
            buckets,
            total_samples: next_orig_index,
            sumwt,
            max_abs_w,
        })
    }
}

/// Stable `O(N)` counting sort of one `i0_w` bucket by `tile_id = (v / tile_side) * ntx + (u / tile_side)`.
fn sort_bucket_by_tile(
    bucket: &mut WStackBucket,
    gpols: usize,
    tile_side: usize,
    ntx: usize,
    n_tiles: usize,
) {
    let n = bucket.samples.len();
    bucket.tiles.clear();
    if n == 0 {
        return;
    }
    let tile_of = |s: &WStackSample| -> usize {
        let tx = (s.u_cell.max(0) as usize) / tile_side;
        let ty = (s.v_cell.max(0) as usize) / tile_side;
        (ty * ntx + tx).min(n_tiles.saturating_sub(1))
    };

    let mut counts = vec![0_u32; n_tiles];
    for s in &bucket.samples {
        counts[tile_of(s)] += 1;
    }
    let mut offsets = vec![0_u32; n_tiles];
    let mut running = 0_u32;
    for (tid, &c) in counts.iter().enumerate() {
        offsets[tid] = running;
        if c > 0 {
            bucket.tiles.push(TileSpan {
                tile_id: tid as u32,
                start: running,
                count: c,
            });
            running += c;
        }
    }

    let mut sorted = vec![WStackSample::default(); n];
    if gpols == 1 {
        for &s in &bucket.samples {
            let tid = tile_of(&s);
            let dst = offsets[tid] as usize;
            offsets[tid] += 1;
            sorted[dst] = s;
        }
    } else {
        let stride = gpols - 1;
        let mut sorted_extra = vec![WStackExtraPol::default(); n * stride];
        for (src_idx, &s) in bucket.samples.iter().enumerate() {
            let tid = tile_of(&s);
            let dst = offsets[tid] as usize;
            offsets[tid] += 1;
            sorted[dst] = s;
            let src_off = src_idx * stride;
            let dst_off = dst * stride;
            sorted_extra[dst_off..dst_off + stride]
                .copy_from_slice(&bucket.extra_pols[src_off..src_off + stride]);
        }
        bucket.extra_pols = sorted_extra;
    }
    bucket.samples = sorted;
}
