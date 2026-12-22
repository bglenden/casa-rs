// SPDX-License-Identifier: LGPL-3.0-or-later
//! Multiscale CLEAN, as CASA's `SDAlgorithmMSClean` runs
//! `MatrixCleaner::clean` (`synthesis/MeasurementEquations/MatrixCleaner.cc`).

use num_complex::Complex64;

use crate::Error;
use crate::extrema::{TILE_SIDE, TileExtremaF64, tile_extrema_bytes};
use crate::patch::{PARALLEL_AREA_THRESHOLD, subtract_cols_only, subtract_strip_extrema};
use crate::plane::{
    PlaneShape, Support, casacore_max_abs_parallel, peak_magnitude, subtract_window_bounds,
};
use crate::scales::{
    LANE_OVERHEAD_BYTES, PlaneFft, ScaleBank, active_lanes, owned_plan_bytes, plane_bytes,
    planning_bytes, run_lanes, spectrum_bytes,
};
use crate::solver::{Candidate, Delta, MinorCycleView, Next, Solver, StepEnd};

/// The scale-mask threshold of `MatrixCleaner` (`itsMaskThreshold`): a
/// scale may be centred where at least 90% of it lies inside the mask.
const SCALE_MASK_THRESHOLD: f64 = 0.9;

/// Multiscale CLEAN on one plane.
#[derive(Clone, Debug, PartialEq)]
pub struct Multiscale {
    scales: Vec<f64>,
    small_scale_bias: f64,
    fft_threads: usize,
    convolution_lanes: usize,
}

impl Multiscale {
    /// Multiscale CLEAN on scales `scales` (pixels, ascending) with CASA's
    /// small-scale bias, its scale transforms on one thread.
    #[must_use]
    pub fn new(scales: Vec<f64>, small_scale_bias: f64) -> Self {
        Self {
            scales,
            small_scale_bias,
            fft_threads: 1,
            convolution_lanes: 1,
        }
    }

    /// The solver with its scale transforms on `threads` FFTW threads: a
    /// plane cleaned alone may take its team's threads (#449).
    #[must_use]
    pub const fn with_fft_threads(mut self, threads: usize) -> Self {
        self.fft_threads = threads;
        self
    }

    /// Bound the concurrent `(scale, scale)` cross, per-scale dirty, and mask
    /// convolutions executed on the active rayon worker pool for a lone plane
    /// (#799).
    #[must_use]
    pub const fn with_convolution_lanes(mut self, lanes: usize) -> Self {
        self.convolution_lanes = if lanes == 0 { 1 } else { lanes };
        self
    }
}

/// PSF-dependent products built once per PSF for [`Multiscale`].
pub struct MultiscalePrepared {
    shape: PlaneShape,
    psf_peak: [usize; 2],
    scales: Vec<f64>,
    small_scale_bias: f64,
    fft_threads: usize,
    bank: ScaleBank,
    /// `PSF ⊛ scale_s ⊛ scale_o` for `s <= o`, peaking at the PSF peak.
    cross: Vec<Vec<f64>>,
    /// The signed peak of `PSF ⊛ scale_s ⊛ scale_s`.
    psf_scale_peak: Vec<f64>,
    /// Spectrum of PSF wrapped to the origin for terminal residual refresh.
    psf_kernel_spectrum: Vec<Complex64>,
}

impl MultiscalePrepared {
    /// Heap bytes retained by these prepared multiscale PSF products.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        multiscale_prepared_bytes(&self.scales, self.shape, self.fft_threads)
    }
}

fn multiscale_prepared_bytes(scales: &[f64], shape: PlaneShape, fft_threads: usize) -> u64 {
    let count = scales.len() as u64;
    let cross_count = count * (count + 1) / 2;
    let meta = 2 * count * size_of::<f64>() as u64 + cross_count * size_of::<Vec<f64>>() as u64;
    ScaleBank::resident_bytes(scales, shape)
        + owned_plan_bytes(shape, fft_threads)
        + cross_count * plane_bytes(shape)
        + spectrum_bytes(shape)
        + meta
}

/// Working state of one multiscale step.
pub struct MultiscaleState {
    shape: PlaneShape,
    threshold: f64,
    /// The step's residual convolved with each scale.
    dirty: Vec<Vec<f64>>,
    masks: Vec<Support>,
    /// Tiled extrema cache per scale dirty plane.
    dirty_extrema: Vec<TileExtremaF64>,
    /// The strength of the step's first component (`tmpMaximumResidual`).
    first: Option<f64>,
}

/// Position of the `(low, high)` cross term, `low <= high`, in the packed
/// upper triangle.
fn cross_index(low: usize, high: usize, scales: usize) -> usize {
    low * scales - low * (low + 1) / 2 + high
}

impl Solver for Multiscale {
    type Prepared = MultiscalePrepared;
    type State = MultiscaleState;

    fn charges_stop(&self) -> bool {
        // MatrixCleaner counts the iteration that found the stop.
        true
    }

    fn prepare(&self, view: &MinorCycleView<'_>) -> Result<MultiscalePrepared, Error> {
        let shape = view.shape;
        let psf_peak = shape.pixel(view.summary.peak());
        let mut bank = ScaleBank::new(
            &self.scales,
            self.small_scale_bias,
            shape,
            self.fft_threads,
            self.convolution_lanes,
        )?;
        let scales = bank.len();
        let psf_spectrum = bank.fft.forward(&view.psf[0])?;
        let cross_count = scales * (scales + 1) / 2;
        let mut pairs = Vec::with_capacity(cross_count);
        for low in 0..scales {
            for high in low..scales {
                pairs.push((low, high));
            }
        }
        let cross = if active_lanes(self.convolution_lanes, pairs.len()) > 1 {
            run_lanes(
                self.convolution_lanes,
                pairs.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, job| {
                    let (low, high) = pairs[job];
                    if self.scales[low] == 0.0 && self.scales[high] == 0.0 {
                        Ok(view.psf[0].clone())
                    } else {
                        bank.convolve_with(lane_fft, &psf_spectrum, &[low, high])
                    }
                },
            )?
        } else {
            let mut cross = Vec::with_capacity(cross_count);
            for (low, high) in pairs {
                // A point scale is a delta. Keep its autocorrelation
                // kernel equal to the input PSF without an FFT round trip.
                let plane = if self.scales[low] == 0.0 && self.scales[high] == 0.0 {
                    view.psf[0].clone()
                } else {
                    bank.convolve(&psf_spectrum, &[low, high])?
                };
                cross.push(plane);
            }
            cross
        };
        drop(psf_spectrum);
        let full = Support::full(shape);
        let psf_scale_peak = (0..scales)
            .map(|scale| {
                casacore_max_abs_parallel(
                    &cross[cross_index(scale, scale, scales)],
                    &full,
                    self.convolution_lanes,
                )
                .1
            })
            .collect::<Vec<_>>();
        drop(full);
        if psf_scale_peak.iter().any(|peak| *peak <= 0.0) {
            return Err(Error::NegativeScalePeak);
        }
        let mut wrapped = vec![0.0; shape.len()];
        for (index, value) in view.psf[0].iter().enumerate() {
            let [x, y] = shape.pixel(index);
            let wx = (x + shape.nx - psf_peak[0]) % shape.nx;
            let wy = (y + shape.ny - psf_peak[1]) % shape.ny;
            wrapped[shape.index(wx, wy)] = *value;
        }
        let psf_kernel_spectrum = bank.fft.forward(&wrapped)?;
        Ok(MultiscalePrepared {
            shape,
            psf_peak,
            scales: self.scales.clone(),
            small_scale_bias: self.small_scale_bias,
            fft_threads: self.fft_threads,
            bank,
            cross,
            psf_scale_peak,
            psf_kernel_spectrum,
        })
    }

    fn prepared_matches(&self, prepared: &MultiscalePrepared, view: &MinorCycleView<'_>) -> bool {
        prepared.shape == view.shape
            && prepared.psf_peak == view.shape.pixel(view.summary.peak())
            && prepared.scales == self.scales
            && prepared.small_scale_bias.to_bits() == self.small_scale_bias.to_bits()
            && prepared.fft_threads == self.fft_threads
    }

    fn prepared_bytes(&self, shape: PlaneShape, _terms: usize) -> u64 {
        multiscale_prepared_bytes(&self.scales, shape, self.fft_threads)
    }

    fn initialize(
        &self,
        prepared: &mut MultiscalePrepared,
        view: &MinorCycleView<'_>,
        residual: &[Vec<f64>],
        threshold: f64,
    ) -> Result<MultiscaleState, Error> {
        let shape = view.shape;
        let scales = prepared.bank.len();
        let residual_spectrum = prepared.bank.fft.forward(&residual[0])?;
        let dirty = if active_lanes(self.convolution_lanes, scales) > 1 {
            run_lanes(
                self.convolution_lanes,
                scales,
                || PlaneFft::new(shape, 1),
                |lane_fft, scale| {
                    if self.scales[scale] == 0.0 {
                        Ok(residual[0].clone())
                    } else {
                        prepared
                            .bank
                            .convolve_with(lane_fft, &residual_spectrum, &[scale])
                    }
                },
            )?
        } else {
            (0..scales)
                .map(|scale| {
                    if self.scales[scale] == 0.0 {
                        Ok(residual[0].clone())
                    } else {
                        prepared.bank.convolve(&residual_spectrum, &[scale])
                    }
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        drop(residual_spectrum);
        let masks = prepared.bank.masks(
            view.support,
            SCALE_MASK_THRESHOLD,
            false,
            self.convolution_lanes,
        )?;
        let dirty_extrema = dirty
            .iter()
            .zip(&masks)
            .map(|(plane, mask)| TileExtremaF64::new(plane, mask, self.convolution_lanes))
            .collect();
        Ok(MultiscaleState {
            shape,
            threshold,
            dirty,
            masks,
            dirty_extrema,
            first: None,
        })
    }

    fn next(
        &self,
        prepared: &mut MultiscalePrepared,
        state: &mut MultiscaleState,
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
    ) -> Result<Next, Error> {
        let mut best = (0.0_f64, 0_usize, 0_usize);
        for scale in 0..prepared.bank.len() {
            let (index, value) = state.dirty_extrema[scale].casacore_max_abs();
            // b·v²/P: the response at the peak selects the scale.
            let maximum = value / prepared.psf_scale_peak[scale]
                * prepared.bank.bias[scale]
                * state.dirty[scale][index];
            if maximum.abs() > best.0.abs() {
                best = (maximum, scale, index);
            }
        }
        let (maximum, scale, index) = best;
        if maximum == 0.0 {
            return Ok(Next::Stop);
        }
        let strength = maximum / prepared.bank.bias[scale] / state.dirty[scale][index];
        if !strength.is_finite() {
            return Err(Error::NonFinite);
        }
        let first = *state.first.get_or_insert(strength.abs());
        if strength.abs() < state.threshold {
            return Ok(Next::Stop);
        }
        // A component half again as strong as the step's first: diverging.
        if strength.abs() - first > first / 2.0 {
            return Ok(Next::Stop);
        }
        Ok(Next::Clean(Candidate::Pixel {
            index,
            scale,
            strength,
        }))
    }

    fn accept(
        &self,
        prepared: &mut MultiscalePrepared,
        state: &mut MultiscaleState,
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
        candidate: Candidate,
        gain: f64,
        delta: &mut Delta,
    ) -> Result<(), Error> {
        let Candidate::Pixel {
            index,
            scale,
            strength,
        } = candidate;
        let shape = state.shape;
        let flux = gain * strength;
        let [x, y] = shape.pixel(index);
        let half = shape.centre();
        // The update box is the full image centred on the component.
        let in_box = |at: usize, d: isize, half: usize, extent: usize| {
            d >= -(half as isize)
                && d < half as isize
                && (0..extent as isize).contains(&(at as isize + d))
        };
        for &(dx, dy, value) in &prepared.bank.functions[scale].samples {
            if in_box(x, dx, half[0], shape.nx) && in_box(y, dy, half[1], shape.ny) {
                let target = shape.index((x as isize + dx) as usize, (y as isize + dy) as usize);
                delta.add(0, target, flux * value);
            }
        }
        let scales = prepared.bank.len();
        if !flux.is_finite() {
            return Err(Error::NonFinite);
        }
        let Some((low, high)) =
            subtract_window_bounds(shape, shape, prepared.psf_peak, [x, y], half)
        else {
            return Ok(());
        };
        let x_count = high[0] - low[0] + 1;
        let y_len = high[1] - low[1] + 1;
        let area = x_count.saturating_mul(y_len);
        let sx0 = prepared.psf_peak[0] - (x - low[0]);
        let sy0 = prepared.psf_peak[1] - (y - low[1]);
        let tx0 = low[0] / TILE_SIDE;
        let tx1 = high[0] / TILE_SIDE;
        let tx_count = tx1 - tx0 + 1;
        let ny = shape.ny;
        let x_start = tx0 * TILE_SIDE;
        let x_end = ((tx1 + 1) * TILE_SIDE).min(shape.nx);
        let active = active_lanes(self.convolution_lanes, scales.saturating_mul(tx_count));
        let total_area = scales.saturating_mul(area);
        if total_area >= PARALLEL_AREA_THRESHOLD && active > 1 {
            let strips = if area >= 65_536 {
                (2 * active).div_ceil(scales).clamp(1, tx_count)
            } else if scales < active {
                active.div_ceil(scales).clamp(1, tx_count)
            } else {
                1
            };
            let strip_tx = tx_count.div_ceil(strips);
            let cross_all = &prepared.cross;
            let masks = &state.masks;
            let dirty_all = &mut state.dirty;
            let extrema_all = &mut state.dirty_extrema;
            rayon::in_place_scope(|scope| {
                for (other, (dirty, extrema)) in
                    dirty_all.iter_mut().zip(extrema_all.iter_mut()).enumerate()
                {
                    let cross = &cross_all[cross_index(other.min(scale), other.max(scale), scales)];
                    let support = &masks[other];
                    if support.is_empty() {
                        let col_start = low[0] * ny;
                        let col_end = (low[0] + x_count) * ny;
                        let block_cols = x_count.div_ceil(strips);
                        let mut rem = &mut dirty[col_start..col_end];
                        let mut c = low[0];
                        while !rem.is_empty() {
                            let take_cols = block_cols.min(rem.len() / ny);
                            let (chunk, rest) = rem.split_at_mut(take_cols * ny);
                            rem = rest;
                            let cs = c;
                            c += take_cols;
                            scope.spawn(move |_| {
                                subtract_cols_only(
                                    chunk,
                                    ny,
                                    ny,
                                    low,
                                    y_len,
                                    sx0,
                                    sy0,
                                    cs,
                                    &[(cross, flux)],
                                );
                            });
                        }
                        extrema.fill_empty_window(low, high);
                        continue;
                    }
                    let unmasked = support.count() == shape.len();
                    let sup_slice = support.as_slice();
                    let tiles_y = extrema.tiles_y();
                    let mut rem_dirty = &mut dirty[x_start * ny..x_end * ny];
                    let mut rem_tiles = extrema.tile_strip_mut(tx0, tx1);
                    let mut s_tx0 = tx0;
                    while s_tx0 <= tx1 {
                        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
                        let s_x_start = s_tx0 * TILE_SIDE;
                        let s_x_end = ((s_tx1 + 1) * TILE_SIDE).min(shape.nx);
                        let d_len = (s_x_end - s_x_start) * ny;
                        let t_len = (s_tx1 - s_tx0 + 1) * tiles_y;
                        let (d_chunk, d_rest) = rem_dirty.split_at_mut(d_len);
                        let (t_chunk, t_rest) = rem_tiles.split_at_mut(t_len);
                        rem_dirty = d_rest;
                        rem_tiles = t_rest;
                        let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
                        let stx0 = s_tx0;
                        scope.spawn(move |_| {
                            subtract_strip_extrema(
                                shape,
                                shape,
                                &[(cross, flux)],
                                low,
                                high,
                                sx0,
                                sy0,
                                stx0,
                                s_tx1,
                                d_chunk,
                                sup,
                                t_chunk,
                                tiles_y,
                            );
                        });
                        s_tx0 = s_tx1 + 1;
                    }
                }
            });
        } else {
            for (other, dirty) in state.dirty.iter_mut().enumerate() {
                let cross =
                    &prepared.cross[cross_index(other.min(scale), other.max(scale), scales)];
                let support = &state.masks[other];
                if support.is_empty() {
                    subtract_cols_only(
                        &mut dirty[low[0] * ny..(low[0] + x_count) * ny],
                        ny,
                        ny,
                        low,
                        y_len,
                        sx0,
                        sy0,
                        low[0],
                        &[(cross, flux)],
                    );
                    state.dirty_extrema[other].fill_empty_window(low, high);
                } else {
                    let unmasked = support.count() == shape.len();
                    let sup = (!unmasked).then_some(&support.as_slice()[x_start * ny..x_end * ny]);
                    let tiles_y = state.dirty_extrema[other].tiles_y();
                    subtract_strip_extrema(
                        shape,
                        shape,
                        &[(cross, flux)],
                        low,
                        high,
                        sx0,
                        sy0,
                        tx0,
                        tx1,
                        &mut dirty[x_start * ny..x_end * ny],
                        sup,
                        state.dirty_extrema[other].tile_strip_mut(tx0, tx1),
                        tiles_y,
                    );
                }
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        prepared: &mut MultiscalePrepared,
        state: MultiscaleState,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        delta: &Delta,
    ) -> Result<StepEnd, Error> {
        let shape = state.shape;
        drop(state);
        let refreshed = !delta.is_empty();
        if refreshed {
            // SDAlgorithmMSClean: the step's residual less the PSF convolved
            // with the step's model, by circular FFT.
            let mut spectrum = if let Some(dense) = delta.as_dense(0, shape.len()) {
                prepared.bank.fft.forward(dense)?
            } else {
                let model = delta.dense(0, shape.len());
                prepared.bank.fft.forward(&model)?
            };
            for (value, factor) in spectrum.iter_mut().zip(&prepared.psf_kernel_spectrum) {
                *value *= factor;
            }
            let predicted = prepared.bank.fft.inverse(spectrum)?;
            for (value, subtracted) in residual[0].iter_mut().zip(&predicted) {
                *value -= subtracted;
            }
        }
        Ok(StepEnd {
            peak: peak_magnitude(&residual[0], view.support),
            refreshes: usize::from(refreshed),
        })
    }

    /// Peak working state when preparing fresh PSF products: the larger of
    /// building `Prepared` (bank build, cross convolution, wrapped PSF
    /// transform) and running a step alongside it.
    fn working_bytes(&self, shape: PlaneShape, terms: usize) -> u64 {
        let scales = self.scales.len() as u64;
        let cross_count = scales * (scales + 1) / 2;
        let (plane, spectrum) = (plane_bytes(shape), spectrum_bytes(shape));
        let bank = ScaleBank::resident_bytes(&self.scales, shape)
            + owned_plan_bytes(shape, self.fft_threads);
        let cross = cross_count * plane;
        let meta =
            2 * scales * size_of::<f64>() as u64 + cross_count * size_of::<Vec<f64>>() as u64;
        let lanes = self.convolution_lanes.max(1);
        let active_cross = (lanes as u64).min(cross_count).max(1);
        let cross_lane_extra = if lanes > 1 && cross_count > 1 {
            active_cross * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        let prepare_peak = ScaleBank::bytes(&self.scales, shape, self.fft_threads, lanes)
            .max(bank + spectrum + planning_bytes(shape) + meta)
            .max(bank + cross + (1 + active_cross) * spectrum + meta + cross_lane_extra)
            .max(bank + cross + plane + spectrum + meta);
        prepare_peak
            .max(self.prepared_bytes(shape, terms) + self.working_bytes_prepared(shape, terms))
    }

    /// Peak per-step working state beyond an already-built `MultiscalePrepared`:
    /// `S` dirty planes, masks and tiled extrema caches beside their
    /// initialization transients, or the terminal refresh's prediction plane
    /// and spectrum.
    fn working_bytes_prepared(&self, shape: PlaneShape, _terms: usize) -> u64 {
        let scales = self.scales.len() as u64;
        let (plane, spectrum) = (plane_bytes(shape), spectrum_bytes(shape));
        let dirty = scales * plane;
        let masks = scales * shape.len() as u64;
        let extrema = scales * tile_extrema_bytes(shape);
        let meta = scales
            * (size_of::<Vec<f64>>() + size_of::<Support>() + size_of::<TileExtremaF64>()) as u64;
        let lanes = self.convolution_lanes.max(1);
        let active_scales = (lanes as u64).min(scales).max(1);
        let lane_extra = if lanes > 1 && scales > 1 {
            active_scales * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        (dirty + (1 + active_scales) * spectrum + lane_extra)
            .max(dirty + masks + ScaleBank::masks_bytes(shape, self.scales.len(), lanes))
            .max(dirty + masks + extrema + lane_extra)
            .max(plane + spectrum)
            + meta
    }

    /// The largest scale's support.
    fn component_cells(&self, shape: PlaneShape) -> usize {
        ScaleBank::support_cells(&self.scales, shape)
    }

    /// Twice the largest scale radius: component placement and scatter each
    /// span up to `ceil(max_scale)` inside a non-wrapping interior mask.
    fn dilation_radius(&self, _shape: PlaneShape) -> (usize, bool) {
        let max_scale = self
            .scales
            .iter()
            .copied()
            .filter(|scale| scale.is_finite())
            .fold(0.0_f64, f64::max)
            .max(0.0);
        (2 * (max_scale.ceil() as usize), false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PsfSummary;

    #[test]
    fn negative_scale_peak_stops_only_the_current_plane() {
        use crate::{CycleControls, PlaneStatistics, PlaneStop, run_plane_prepared};
        let shape = PlaneShape::new(21, 21);
        let support = Support::full(shape);
        let center = shape.index(10, 10);
        let mut residual = vec![vec![0.0; shape.len()]];
        residual[0][center] = 1.0;
        let solver = Multiscale::new(vec![0.0, 5.0], 0.6);
        let cycle = CycleControls {
            iterations: 1,
            threshold: 0.0,
            threshold_reached: false,
            gain: 0.1,
            nsigma: 0.0,
        };
        let stats = PlaneStatistics {
            peak_in_mask: 1.0,
            peak_no_mask: 1.0,
            mask_sum: shape.len(),
            noise: None,
            automask: false,
        };
        for background in [0.0, -0.4, 0.0] {
            // Each channel owns its own PSF products, as in the cube runtime.
            let mut cache = None;
            let mut psf = vec![vec![background; shape.len()]];
            psf[0][center] = 1.0;
            let summary = PsfSummary::new(&psf[0], shape).unwrap();
            let view = MinorCycleView {
                shape,
                residual: &residual,
                psf: &psf,
                summary: &summary,
                support: &support,
            };
            let out = run_plane_prepared(&solver, &mut cache, &view, &cycle, &stats, 0).unwrap();
            if background < 0.0 {
                assert_eq!(out.stop, PlaneStop::ZeroIterations);
                assert_eq!(
                    (out.iterations, out.components, out.model_flux, out.peak),
                    (0, 0, 0.0, 1.0)
                );
                assert!(cache.is_none());
            } else {
                assert_eq!((out.iterations, out.components), (1, 1));
            }
        }
    }

    #[test]
    fn the_point_scale_preserves_the_psf_and_residual() {
        let shape = PlaneShape::new(13, 9);
        let mut psf: Vec<_> = (0..shape.len())
            .map(|index| (index as f64 * 0.13).sin() * 0.1)
            .collect();
        psf[shape.index(6, 4)] = 1.0;
        let summary = PsfSummary::new(&psf, shape).unwrap();
        let residual = vec![
            (0..shape.len())
                .map(|index| (index as f64 * 0.27).cos())
                .collect(),
        ];
        let psf = vec![psf];
        let support = Support::full(shape);
        let view = MinorCycleView {
            shape,
            residual: &residual,
            psf: &psf,
            summary: &summary,
            support: &support,
        };
        for threads in [1, 4] {
            let solver = Multiscale::new(vec![0.0, 3.0], 0.6).with_fft_threads(threads);
            let mut prepared = solver.prepare(&view).unwrap();
            let state = solver
                .initialize(&mut prepared, &view, &residual, 0.0)
                .unwrap();
            assert_eq!(state.dirty[0], residual[0], "point residual");
            assert_eq!(prepared.cross[0], psf[0], "point PSF");
        }
    }

    #[test]
    fn multiscale_fused_parallel_accept_matches_serial_bit_for_bit() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let shape = PlaneShape::new(258, 259);
        let center = shape.index(129, 129);
        let mut psf = vec![0.0; shape.len()];
        for x in 0..shape.nx {
            for y in 0..shape.ny {
                let dx = x as f64 - 129.0;
                let dy = y as f64 - 129.0;
                psf[shape.index(x, y)] = (-(dx * dx + dy * dy) / 8.0).exp();
            }
        }
        psf[center] = 1.0;
        let psfs = vec![psf];
        let summary = PsfSummary::new(&psfs[0], shape).unwrap();
        let mut residual = vec![vec![0.0; shape.len()]];
        for i in 0..10 {
            residual[0][shape.index(60 + i * 15, 70 + (i % 4) * 30)] = 1.0 - i as f64 * 0.05;
        }
        let full = Support::full(shape);
        let partial = Support::new(
            shape,
            (0..shape.len())
                .map(|i| {
                    let [x, y] = shape.pixel(i);
                    (x + 2 * y) % 7 != 0
                })
                .collect(),
        );
        let empty = Support::new(shape, vec![false; shape.len()]);
        for (name, support) in [("full", &full), ("partial", &partial), ("empty", &empty)] {
            let view = MinorCycleView {
                shape,
                residual: &residual,
                psf: &psfs,
                summary: &summary,
                support,
            };
            let run_once = |lanes: usize| {
                let solver =
                    Multiscale::new(vec![0.0, 6.0, 18.0], 0.6).with_convolution_lanes(lanes);
                let mut prepared = solver.prepare(&view).unwrap();
                let mut state = solver
                    .initialize(&mut prepared, &view, &residual, 0.0)
                    .unwrap();
                let mut res = residual.clone();
                let mut delta = Delta::for_plane(1, shape.len());
                let mut cands = Vec::new();
                for _ in 0..8 {
                    let Next::Clean(cand) = solver
                        .next(&mut prepared, &mut state, &view, &mut res)
                        .unwrap()
                    else {
                        break;
                    };
                    solver
                        .accept(
                            &mut prepared,
                            &mut state,
                            &view,
                            &mut res,
                            cand,
                            0.1,
                            &mut delta,
                        )
                        .unwrap();
                    cands.push(cand);
                }
                (cands, delta, state.dirty)
            };
            let (c_ser, d_ser, dirty_ser) = run_once(1);
            let (c_par, d_par, dirty_par) = pool.install(|| run_once(4));
            assert_eq!(c_par, c_ser, "candidates mask={name}");
            assert_eq!(d_par, d_ser, "delta mask={name}");
            for s in 0..dirty_ser.len() {
                assert!(
                    dirty_par[s]
                        .iter()
                        .zip(&dirty_ser[s])
                        .all(|(a, b)| a.to_bits() == b.to_bits()),
                    "dirty mismatch mask={name} scale={s}"
                );
            }
        }
    }

    #[test]
    #[ignore = "micro-benchmark for M12 deconvolution timing"]
    fn bench_taylor_and_multiscale() {
        use crate::Taylor;
        use std::time::Instant;

        let shape = PlaneShape::new(4860, 4860);
        let terms = 2;
        let scales = vec![0.0, 5.0, 10.0];
        let support = Support::full(shape);
        let center = shape.index(2430, 2430);
        let mut psfs = vec![vec![0.0; shape.len()]; 2 * terms - 1];
        for (m, psf) in psfs.iter_mut().enumerate() {
            let amp = [1.0, 0.2, 0.05][m];
            for dx in -12_isize..=12 {
                for dy in -12_isize..=12 {
                    let r2 = (dx * dx + dy * dy) as f64;
                    let idx = shape.index((2430 + dx) as usize, (2430 + dy) as usize);
                    psf[idx] = amp * (-r2 / 8.0).exp();
                }
            }
            psf[center] = amp;
        }
        let summary = PsfSummary::new(&psfs[0], shape).unwrap();
        let mut residuals = vec![vec![0.0; shape.len()]; terms];
        for (t, res) in residuals.iter_mut().enumerate() {
            let amp = if t == 0 { 1.0 } else { -0.3 };
            for i in 0..20 {
                let cx = 2000 + i * 40;
                let cy = 2000 + (i % 5) * 120;
                res[shape.index(cx, cy)] = amp * (1.0 - i as f64 * 0.02);
            }
        }
        let view = MinorCycleView {
            shape,
            residual: &residuals,
            psf: &psfs,
            summary: &summary,
            support: &support,
        };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let solver_t = Taylor::new(terms, scales.clone(), 0.6)
            .with_fft_threads(4)
            .with_convolution_lanes(4);
        let mem_prep = solver_t.working_bytes_prepared(shape, terms);
        eprintln!(
            "taylor 4860^2 2t x 3s lanes=4 working_bytes_prepared={mem_prep} B ({:.3} GiB)",
            mem_prep as f64 / (1u64 << 30) as f64
        );
        let mem_prep_1 =
            Taylor::new(terms, scales.clone(), 0.6).working_bytes_prepared(shape, terms);
        eprintln!(
            "taylor 4860^2 2t x 3s lanes=1 working_bytes_prepared={mem_prep_1} B ({:.3} GiB)",
            mem_prep_1 as f64 / (1u64 << 30) as f64
        );

        pool.install(|| {
            let mut prepared = solver_t.prepare(&view).unwrap();
            let t_init = Instant::now();
            let mut state = solver_t
                .initialize(&mut prepared, &view, &residuals, 0.0)
                .unwrap();
            let init_ms = t_init.elapsed().as_secs_f64() * 1e3;
            let mut res_mut = residuals.clone();
            let mut delta = Delta::for_plane(terms, shape.len());
            let mut fluxes = Vec::new();
            let mut next0_ms = 0.0_f64;
            let mut next_rest = 0.0_f64;
            let mut accept_total = 0.0_f64;
            let iters = 200;
            for it in 0..iters {
                let t0 = Instant::now();
                let next = solver_t
                    .next(&mut prepared, &mut state, &view, &mut res_mut)
                    .unwrap();
                let dt = t0.elapsed().as_secs_f64() * 1e3;
                if it == 0 {
                    next0_ms = dt;
                } else {
                    next_rest += dt;
                }
                let Next::Clean(cand) = next else {
                    break;
                };
                fluxes.clear();
                solver_t.component_fluxes(&state, cand, 0.1, &mut fluxes);
                let t1 = Instant::now();
                solver_t
                    .accept(
                        &mut prepared,
                        &mut state,
                        &view,
                        &mut res_mut,
                        cand,
                        0.1,
                        &mut delta,
                    )
                    .unwrap();
                accept_total += t1.elapsed().as_secs_f64() * 1e3;
                if it == 0 || it == 19 {
                    eprintln!("  taylor it={it} cand={cand:?} fluxes={fluxes:?}");
                }
            }
            let t_fin = Instant::now();
            let end = solver_t
                .finalize(&mut prepared, state, &view, &mut res_mut, &delta)
                .unwrap();
            let fin_ms = t_fin.elapsed().as_secs_f64() * 1e3;
            eprintln!(
                "taylor 4860^2 2t x 3s patch=214 lanes=4 full-mask: init={init_ms:.1}ms next0={next0_ms:.1}ms next_1..199={next_rest:.1}ms accept_200={accept_total:.1}ms finalize={fin_ms:.3}ms peak={:.12}",
                end.peak
            );
        });

        // Masked 4860^2 (~15% circular mask) steady-state check
        let masked_sup = Support::new(
            shape,
            (0..shape.len())
                .map(|idx| {
                    let [x, y] = shape.pixel(idx);
                    let dx = x as isize - 2430;
                    let dy = y as isize - 2430;
                    dx * dx + dy * dy <= 1060 * 1060
                })
                .collect(),
        );
        let masked_view = MinorCycleView {
            support: &masked_sup,
            ..view
        };
        pool.install(|| {
            let mut prepared = solver_t.prepare(&masked_view).unwrap();
            let mut state = solver_t
                .initialize(&mut prepared, &masked_view, &residuals, 0.0)
                .unwrap();
            let mut res_mut = residuals.clone();
            let mut delta = Delta::for_plane(terms, shape.len());
            let t0 = Instant::now();
            let Next::Clean(cand) = solver_t
                .next(&mut prepared, &mut state, &masked_view, &mut res_mut)
                .unwrap()
            else {
                return;
            };
            let next0_ms = t0.elapsed().as_secs_f64() * 1e3;
            solver_t
                .accept(
                    &mut prepared,
                    &mut state,
                    &masked_view,
                    &mut res_mut,
                    cand,
                    0.1,
                    &mut delta,
                )
                .unwrap();
            eprintln!("taylor 4860^2 2t x 3s patch=214 lanes=4 15%-mask: next0={next0_ms:.1}ms");
        });

        // 3C129 geometry: 4860^2, 2t x 3s scales=[0, 20, 30] (patch=604)
    }

    #[test]
    #[ignore = "micro-benchmark for 3C129 patch=604 MT-MFS timing"]
    fn bench_taylor_4860_patch604() {
        use crate::Taylor;
        use std::time::Instant;

        let shape = PlaneShape::new(4860, 4860);
        let terms = 2;
        let support = Support::full(shape);
        let center = shape.index(2430, 2430);
        let mut psfs = vec![vec![0.0; shape.len()]; 2 * terms - 1];
        for (m, psf) in psfs.iter_mut().enumerate() {
            let amp = [1.0, 0.2, 0.05][m];
            for dx in -12_isize..=12 {
                for dy in -12_isize..=12 {
                    let r2 = (dx * dx + dy * dy) as f64;
                    let idx = shape.index((2430 + dx) as usize, (2430 + dy) as usize);
                    psf[idx] = amp * (-r2 / 8.0).exp();
                }
            }
            psf[center] = amp;
        }
        let summary = PsfSummary::new(&psfs[0], shape).unwrap();
        let mut residuals = vec![vec![0.0; shape.len()]; terms];
        for (t, res) in residuals.iter_mut().enumerate() {
            let amp = if t == 0 { 1.0 } else { -0.3 };
            for i in 0..20 {
                let cx = 2000 + i * 40;
                let cy = 2000 + (i % 5) * 120;
                res[shape.index(cx, cy)] = amp * (1.0 - i as f64 * 0.02);
            }
        }
        let view = MinorCycleView {
            shape,
            residual: &residuals,
            psf: &psfs,
            summary: &summary,
            support: &support,
        };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let c129_scales = vec![0.0, 20.0, 30.0];
        let c129_solver = Taylor::new(terms, c129_scales.clone(), 0.6)
            .with_fft_threads(4)
            .with_convolution_lanes(4);
        let c129_mem = c129_solver.working_bytes_prepared(shape, terms);
        let c129_prep_mem = c129_solver.prepared_bytes(shape, terms);
        eprintln!(
            "taylor 4860^2 2t x 3s patch=604 prepared={c129_prep_mem} B ({:.3} GiB) working_prep={c129_mem} B ({:.3} GiB)",
            c129_prep_mem as f64 / (1u64 << 30) as f64,
            c129_mem as f64 / (1u64 << 30) as f64
        );
        pool.install(|| {
            let mut prepared = c129_solver.prepare(&view).unwrap();
            let t_init = Instant::now();
            let mut state = c129_solver
                .initialize(&mut prepared, &view, &residuals, 0.0)
                .unwrap();
            let init_ms = t_init.elapsed().as_secs_f64() * 1e3;
            let mut res_mut = residuals.clone();
            let mut delta = Delta::for_plane(terms, shape.len());
            let mut next0_ms = 0.0_f64;
            let mut next_rest = 0.0_f64;
            let mut accept_total = 0.0_f64;
            for it in 0..50 {
                let t0 = Instant::now();
                let next = c129_solver
                    .next(&mut prepared, &mut state, &view, &mut res_mut)
                    .unwrap();
                let dt = t0.elapsed().as_secs_f64() * 1e3;
                if it == 0 {
                    next0_ms = dt;
                } else {
                    next_rest += dt;
                }
                let Next::Clean(cand) = next else {
                    break;
                };
                let t1 = Instant::now();
                c129_solver
                    .accept(
                        &mut prepared,
                        &mut state,
                        &view,
                        &mut res_mut,
                        cand,
                        0.1,
                        &mut delta,
                    )
                    .unwrap();
                accept_total += t1.elapsed().as_secs_f64() * 1e3;
            }
            let t_fin = Instant::now();
            let end = c129_solver
                .finalize(&mut prepared, state, &view, &mut res_mut, &delta)
                .unwrap();
            let fin_ms = t_fin.elapsed().as_secs_f64() * 1e3;
            eprintln!(
                "taylor 4860^2 2t x 3s patch=604 lanes=4 full-mask (50 it): init={init_ms:.1}ms next0={next0_ms:.1}ms next_1..49={next_rest:.1}ms accept_50={accept_total:.1}ms ({:.2}ms/it) finalize={fin_ms:.3}ms peak={:.12}",
                (next_rest + accept_total) / 50.0,
                end.peak
            );
        });
    }

    #[test]
    #[ignore = "micro-benchmark for M12 multiscale timing"]
    fn bench_multiscale_1024() {
        use std::time::Instant;

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        // Multiscale 1024^2, 3 scales (lanes=1 vs lanes=4, 3 repeats)
        let ms_shape = PlaneShape::new(1024, 1024);
        let ms_sup = Support::full(ms_shape);
        let ms_center = ms_shape.index(512, 512);
        let mut ms_psf = vec![0.0; ms_shape.len()];
        for dx in -12_isize..=12 {
            for dy in -12_isize..=12 {
                let r2 = (dx * dx + dy * dy) as f64;
                ms_psf[ms_shape.index((512 + dx) as usize, (512 + dy) as usize)] =
                    (-r2 / 8.0).exp();
            }
        }
        ms_psf[ms_center] = 1.0;
        let ms_psfs = vec![ms_psf];
        let ms_summary = PsfSummary::new(&ms_psfs[0], ms_shape).unwrap();
        let mut ms_res = vec![vec![0.0; ms_shape.len()]];
        for i in 0..20 {
            ms_res[0][ms_shape.index(300 + i * 20, 400 + (i % 4) * 50)] = 1.0 - i as f64 * 0.02;
        }
        let ms_view = MinorCycleView {
            shape: ms_shape,
            residual: &ms_res,
            psf: &ms_psfs,
            summary: &ms_summary,
            support: &ms_sup,
        };
        for lanes in [1_usize, 4] {
            let solver_m = Multiscale::new(vec![0.0, 6.0, 18.0], 0.6)
                .with_fft_threads(lanes)
                .with_convolution_lanes(lanes);
            let mut times = Vec::new();
            pool.install(|| {
                let mut prepared = solver_m.prepare(&ms_view).unwrap();
                for _ in 0..3 {
                    let mut state = solver_m
                        .initialize(&mut prepared, &ms_view, &ms_res, 0.0)
                        .unwrap();
                    let mut res_mut = ms_res.clone();
                    let mut delta = Delta::for_plane(1, ms_shape.len());
                    let t0 = Instant::now();
                    for _ in 0..20 {
                        let Next::Clean(cand) = solver_m
                            .next(&mut prepared, &mut state, &ms_view, &mut res_mut)
                            .unwrap()
                        else {
                            break;
                        };
                        solver_m
                            .accept(
                                &mut prepared,
                                &mut state,
                                &ms_view,
                                &mut res_mut,
                                cand,
                                0.1,
                                &mut delta,
                            )
                            .unwrap();
                    }
                    times.push(t0.elapsed().as_secs_f64() * 1e3);
                }
            });
            eprintln!("multiscale 1024^2 3s lanes={lanes}: 20 iters ms={times:?}");
        }
    }
}
