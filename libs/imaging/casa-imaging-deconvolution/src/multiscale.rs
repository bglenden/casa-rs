// SPDX-License-Identifier: LGPL-3.0-or-later
//! Multiscale CLEAN, as CASA's `SDAlgorithmMSClean` runs
//! `MatrixCleaner::clean` (`synthesis/MeasurementEquations/MatrixCleaner.cc`).

use num_complex::Complex64;

use crate::Error;
use crate::patch::subtract_window_parallel;
use crate::plane::{
    PlaneShape, Support, TileExtrema, casacore_max_abs_parallel, peak_magnitude,
    subtract_window_bounds, tile_extrema_bytes,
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
    dirty_extrema: Vec<TileExtrema>,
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
            .map(|(plane, mask)| TileExtrema::new(plane, mask, self.convolution_lanes))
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
        let updated = subtract_window_bounds(shape, shape, prepared.psf_peak, [x, y], half);
        let scales = prepared.bank.len();
        for (other, dirty) in state.dirty.iter_mut().enumerate() {
            let cross = &prepared.cross[cross_index(other.min(scale), other.max(scale), scales)];
            subtract_window_parallel(
                dirty,
                shape,
                cross,
                shape,
                prepared.psf_peak,
                [x, y],
                half,
                flux,
                self.convolution_lanes,
            )?;
            if let Some((low, high)) = updated {
                state.dirty_extrema[other].update_window(
                    dirty,
                    &state.masks[other],
                    low,
                    high,
                    self.convolution_lanes,
                );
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
            * (size_of::<Vec<f64>>() + size_of::<Support>() + size_of::<TileExtrema>()) as u64;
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
}
