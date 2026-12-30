// SPDX-License-Identifier: LGPL-3.0-or-later

//! Restoration: the model convolved with the restoring beam, plus the
//! residual rescaled to that beam.
//!
//! The restoring kernel is evaluated in physical radians: fitted beam widths
//! and the image cell scale share one unit system, so a multi-pixel beam
//! stays a multi-pixel kernel at any cell size.

use casa_fft::RealFft2;
use ndarray::Array2;
use num_complex::Complex64;

use crate::beam::RestoringBeam;
use crate::error::ProductsError;

const FWHM_TO_SIGMA: f64 = 1.0 / 2.354_820_045_030_949_3;

/// Build the unit-peak elliptical-Gaussian restoring kernel image.
///
/// `cell_size_rad` is the image cell scale in radians per pixel on each
/// axis: the fitted beam widths are radians, so pixel offsets must be
/// converted to radians before they are divided by the Gaussian sigmas.
#[must_use]
pub fn gaussian_beam_image(
    shape: [usize; 2],
    beam: &RestoringBeam,
    cell_size_rad: [f64; 2],
) -> Array2<f32> {
    let mut kernel = sampled_beam(shape, beam, cell_size_rad, shape.map(|n| n as f64 / 2.0));
    let peak = kernel.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    if peak > 0.0 && peak != 1.0 {
        kernel.mapv_inplace(|value| value / peak);
    }
    kernel
}

// StokesImageUtil::MakeGaussianPSF samples the continuous unit-peak beam
// at the image WCS. Between pixels its largest sample can be below one.
fn sampled_beam(
    [width, height]: [usize; 2],
    beam: &RestoringBeam,
    cell_size_rad: [f64; 2],
    [centre_x, centre_y]: [f64; 2],
) -> Array2<f32> {
    let sigma_major = (beam.major_fwhm_rad() * FWHM_TO_SIGMA).abs();
    let sigma_minor = (beam.minor_fwhm_rad() * FWHM_TO_SIGMA).abs();
    let cos_pa = beam.position_angle_rad().cos();
    let sin_pa = beam.position_angle_rad().sin();
    let mut kernel = Array2::<f32>::zeros((width, height));
    if width > 0 && height > 0 {
        let slice = kernel.as_slice_mut().expect("contiguous kernel");
        for (x, row) in slice.chunks_exact_mut(height).enumerate() {
            let dx = (x as f64 - centre_x) * cell_size_rad[0];
            let dx_cos = dx * cos_pa;
            let neg_dx_sin = -dx * sin_pa;
            for (y, slot) in row.iter_mut().enumerate() {
                let dy = (y as f64 - centre_y) * cell_size_rad[1];
                let u = dx_cos + dy * sin_pa;
                let v = neg_dx_sin + dy * cos_pa;
                let r2 = (u / sigma_minor).powi(2) + (v / sigma_major).powi(2);
                // -0.5 * 208.0 = -104.0 < ln(2^-150), so larger r2 rounds to +0.0_f32.
                if r2 <= 208.0 || r2.is_nan() {
                    *slot = (-0.5 * r2).exp() as f32;
                }
            }
        }
    }
    kernel
}

pub(crate) fn can_skip_model_convolution(model: &[f32], residual: &[f32]) -> bool {
    // FFT zero signs cannot affect addition except when the residual is -0.
    model.iter().all(|value| *value == 0.0)
        && residual
            .iter()
            .all(|value| value.to_bits() != (-0.0_f32).to_bits())
}

pub(crate) fn restore_model_plane(
    model: &[f32],
    mut residual: Vec<f32>,
    beam: &RestoringBeam,
    cell_size_rad: [f64; 2],
    fft: &mut RestorationFft,
) -> Vec<f32> {
    if can_skip_model_convolution(model, &residual) {
        return residual;
    }
    fft.convolve_beam_add_into(model, *beam, cell_size_rad, &mut residual);
    residual
}

/// The real transform and most recently used restoring and smoothing beams of a
/// publication window or a Taylor family. Keep at most one reusable spectrum of
/// each kind per worker.
pub(crate) struct RestorationFft {
    shape: [usize; 2],
    reference_pixel: [f64; 2],
    fft: RealFft2<f64>,
    beam: Option<BeamSpectrum>,
    smoothing: Option<BeamSpectrum>,
}

struct BeamSpectrum {
    beam: RestoringBeam,
    cell_size_rad: [f64; 2],
    response: Vec<Complex64>,
}

impl RestorationFft {
    // Odd-axis scale convolutions and Taylor Hessians have different
    // origins in CASA (#654, #2960). Check support only when a transform
    // is needed, so an empty model can still pass its residual through.
    pub(crate) fn cached(
        slot: &mut Option<Self>,
        shape: [usize; 2],
        odd_supported: impl FnOnce() -> bool,
        create: impl FnOnce() -> Self,
    ) -> Result<&mut Self, ProductsError> {
        match slot {
            Some(fft) => Ok(fft),
            None if (shape[0] | shape[1]) % 2 != 0 && !odd_supported() => {
                Err(ProductsError::UnsupportedProblem)
            }
            None => Ok(slot.insert(create())),
        }
    }

    pub(crate) fn new(
        shape: [usize; 2],
        reference_pixel: [f64; 2],
        total_channels: usize,
        threads: usize,
    ) -> Self {
        let mut fft = RealFft2::with_threads(shape, threads).expect("valid restoration FFT shape");
        // One output channel cannot amortize measured planning across cube planes.
        if total_channels == 1 {
            fft = fft.with_estimated_plan();
        }
        Self {
            shape,
            reference_pixel,
            fft,
            beam: None,
            smoothing: None,
        }
    }

    fn ensure_beam(&mut self, beam: RestoringBeam, cell_size_rad: [f64; 2]) {
        if self
            .beam
            .as_ref()
            .is_none_or(|cached| (cached.beam, cached.cell_size_rad) != (beam, cell_size_rad))
        {
            self.beam = None;
            let kernel = sampled_beam(self.shape, &beam, cell_size_rad, self.reference_pixel);
            let response = forward_real(
                kernel.as_slice().expect("contiguous kernel"),
                self.shape,
                &mut self.fft,
            );
            self.beam = Some(BeamSpectrum {
                beam,
                cell_size_rad,
                response,
            });
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn convolve_beam(
        &mut self,
        model: &[f32],
        beam: RestoringBeam,
        cell_size_rad: [f64; 2],
    ) -> Vec<f32> {
        self.ensure_beam(beam, cell_size_rad);
        let saved = self.beam.as_ref().expect("prepared restoring beam");
        convolve_real(model, &saved.response, self.shape, &mut self.fft)
    }

    pub(crate) fn convolve_beam_add_into(
        &mut self,
        model: &[f32],
        beam: RestoringBeam,
        cell_size_rad: [f64; 2],
        target: &mut [f32],
    ) {
        self.ensure_beam(beam, cell_size_rad);
        let saved = self.beam.as_ref().expect("prepared restoring beam");
        convolve_real_add_into(model, &saved.response, self.shape, &mut self.fft, target);
    }

    pub(crate) fn convolve_smoothing_beam(
        &mut self,
        residual: &[f32],
        smoothing_beam: RestoringBeam,
        cell_size_rad: [f64; 2],
    ) -> Result<Vec<f32>, ProductsError> {
        if self.smoothing.as_ref().is_none_or(|cached| {
            (cached.beam, cached.cell_size_rad) != (smoothing_beam, cell_size_rad)
        }) {
            self.smoothing = None;
            let response =
                if smoothing_beam.minor_fwhm_rad() <= cell_size_rad[0].hypot(cell_size_rad[1]) {
                    thin_beam_response(
                        self.shape,
                        smoothing_beam,
                        cell_size_rad,
                        self.reference_pixel,
                    )?
                } else {
                    let mut kernel = sampled_beam(
                        self.shape,
                        &smoothing_beam,
                        cell_size_rad,
                        self.reference_pixel,
                    );
                    let volume = f64::from(kernel.sum());
                    if !(volume.is_finite() && volume > 0.0) {
                        return Err(ProductsError::GeneratedNonfinite);
                    }
                    kernel.mapv_inplace(|value| (f64::from(value) / volume) as f32);
                    forward_real(
                        kernel.as_slice().expect("Gaussian kernel is contiguous"),
                        self.shape,
                        &mut self.fft,
                    )
                };
            self.smoothing = Some(BeamSpectrum {
                beam: smoothing_beam,
                cell_size_rad,
                response,
            });
        }
        let saved = self.smoothing.as_ref().expect("prepared smoothing beam");
        Ok(convolve_real(
            residual,
            &saved.response,
            self.shape,
            &mut self.fft,
        ))
    }
}

// A line Gaussian cannot be sampled by dividing pixel offsets by its
// zero width. Evaluate its unit-volume Fourier transform directly on
// the same periodic grid. The zero-width direction has unit gain.
fn thin_beam_response(
    [width, height]: [usize; 2],
    beam: RestoringBeam,
    cell: [f64; 2],
    reference: [f64; 2],
) -> Result<Vec<Complex64>, ProductsError> {
    use std::f64::consts::TAU;

    if !cell.iter().all(|v| v.is_finite() && *v > 0.0) || !reference.iter().all(|v| v.is_finite()) {
        return Err(ProductsError::GeneratedNonfinite);
    }
    let (sin, cos) = beam.position_angle_rad().sin_cos();
    let major = TAU * FWHM_TO_SIGMA * beam.major_fwhm_rad();
    let minor = TAU * FWHM_TO_SIGMA * beam.minor_fwhm_rad();
    // forward_real reads the kernel starting at the ceil-half pixel.
    let dx = reference[0] - width.div_ceil(2) as f64;
    let dy = reference[1] - height.div_ceil(2) as f64;
    let transfer = |x: f64, y: f64| {
        let (u, v) = (x / cell[0], y / cell[1]);
        let a = major * (v * cos - u * sin);
        let b = minor * (u * cos + v * sin);
        let gain = (-0.5 * (a * a + b * b)).exp();
        Complex64::from_polar(gain, -TAU * (x * dx + y * dy))
    };
    let mut response = Vec::with_capacity(width * (height / 2 + 1));
    for i in 0..width {
        let x = if i <= width / 2 {
            i as f64
        } else {
            -((width - i) as f64)
        } / width as f64;
        for j in 0..=height / 2 {
            let y = j as f64 / height as f64;
            // Both signs of each Nyquist frequency share a bin. Average
            // them so rotated or displaced beams stay Hermitian.
            let row = |x| {
                let z = transfer(x, y);
                if 2 * j == height {
                    (z + transfer(x, -y)) * 0.5
                } else {
                    z
                }
            };
            let z = row(x);
            response.push(if 2 * i == width {
                (z + row(-x)) * 0.5
            } else {
                z
            });
        }
    }
    Ok(response)
}

/// Result of rescaling one normalized residual plane to a selected beam.
///
/// The diagnostics are the first-divergence seam used by the focused CASA
/// comparator: fitted and common beams are compared before any final restored
/// image can hide whether selection or smoothing first diverged.
#[derive(Debug, Clone, PartialEq)]
pub struct ResidualBeamScaling {
    values: Vec<f32>,
    smoothing_beam: Option<RestoringBeam>,
    area_ratio: f64,
    applied: bool,
    deconvolved: bool,
}

impl ResidualBeamScaling {
    /// Borrow the scaled residual values.
    #[must_use]
    pub fn values(&self) -> &[f32] {
        &self.values
    }

    /// Return the deconvolved smoothing beam, if the beams differed.
    #[must_use]
    pub const fn smoothing_beam(&self) -> Option<RestoringBeam> {
        self.smoothing_beam
    }

    /// Return the target/source beam-area ratio.
    #[must_use]
    pub const fn area_ratio(&self) -> f64 {
        self.area_ratio
    }

    /// Return whether smoothing and beam-area scaling were applied.
    #[must_use]
    pub const fn applied(&self) -> bool {
        self.applied
    }

    /// Return whether the fitted beam deconvolves from the selected beam.
    /// When it does not (a selected beam narrower than the fitted beam on
    /// some axis), the residual is left at its own resolution, as CASA
    /// leaves it.
    #[must_use]
    pub const fn deconvolved(&self) -> bool {
        self.deconvolved
    }

    pub(crate) fn into_values(self) -> Vec<f32> {
        self.values
    }
}

enum ResidualScalingPlan {
    Early(ResidualBeamScaling),
    Convolve {
        smoothing_beam: RestoringBeam,
        area_ratio: f64,
    },
}

fn plan_residual_beam_scaling(
    residual: &[f32],
    fitted: RestoringBeam,
    selected: RestoringBeam,
) -> ResidualScalingPlan {
    let area_ratio = selected.area_sr() / fitted.area_sr();
    let unscaled = |smoothing_beam, deconvolved| {
        ResidualScalingPlan::Early(ResidualBeamScaling {
            values: residual.to_vec(),
            smoothing_beam,
            area_ratio,
            applied: false,
            deconvolved,
        })
    };
    let smoothing_beam = match selected.deconvolving_beam(fitted) {
        Ok(smoothing_beam) => smoothing_beam,
        Err(error) => {
            tracing::warn!(
                "cannot convolve the residual to the restoring beam {selected:?} from its fitted \
                 beam {fitted:?} ({error}): it keeps its own resolution, as CASA's does"
            );
            return unscaled(None, false);
        }
    };
    let Some(smoothing_beam) = smoothing_beam else {
        return unscaled(None, true);
    };
    if smoothing_beam.minor_fwhm_rad() == 0.0 {
        // The deconvolver can clamp a negative eigenvalue to zero. A
        // true line kernel accounts for the whole covariance trace.
        let trace = |b: RestoringBeam| b.major_fwhm_rad().powi(2) + b.minor_fwhm_rad().powi(2);
        let tolerance = 64.0 * f64::EPSILON * trace(selected).max(trace(fitted));
        if trace(selected) - trace(fitted) < trace(smoothing_beam) - tolerance {
            return unscaled(None, false);
        }
    }
    ResidualScalingPlan::Convolve {
        smoothing_beam,
        area_ratio,
    }
}

fn finish_rescaled(
    mut values: Vec<f32>,
    smoothing_beam: RestoringBeam,
    area_ratio: f64,
) -> ResidualBeamScaling {
    let ratio = area_ratio as f32;
    for value in &mut values {
        *value *= ratio;
    }
    ResidualBeamScaling {
        values,
        smoothing_beam: Some(smoothing_beam),
        area_ratio,
        applied: true,
        deconvolved: true,
    }
}

pub(crate) fn rescale_residual_to_beam_with_fft<'a>(
    residual: &[f32],
    shape: [usize; 2],
    cell_size_rad: [f64; 2],
    fitted: RestoringBeam,
    selected: RestoringBeam,
    get_fft: impl FnOnce() -> Result<&'a mut RestorationFft, ProductsError>,
) -> Result<ResidualBeamScaling, ProductsError> {
    match plan_residual_beam_scaling(residual, fitted, selected) {
        ResidualScalingPlan::Early(scaling) => Ok(scaling),
        ResidualScalingPlan::Convolve {
            smoothing_beam,
            area_ratio,
        } => {
            let fft = get_fft()?;
            assert_eq!(fft.shape, shape);
            let values = fft.convolve_smoothing_beam(residual, smoothing_beam, cell_size_rad)?;
            Ok(finish_rescaled(values, smoothing_beam, area_ratio))
        }
    }
}

/// Rescale a normalized residual plane from its fitted beam to a selected beam.
///
/// Deconvolve the fitted beam from the selected beam. For distinct,
/// feasible beams, convolve with unit volume and multiply by the selected
/// to fitted area ratio. This includes narrow and rank-one kernels that
/// CASA skips (#3377). When the fitted beam does not deconvolve
/// from the selected one (`GaussianDeconvolver::deconvolve` throws "Source
/// may be only (slightly) resolved in one direction", which
/// `rescaleResolution` catches), CASA warns "Cannot convolve to new beam"
/// and leaves the residual as it is; so does this, with a warning
/// ([`ResidualBeamScaling::deconvolved`]).
///
/// # Errors
///
/// Returns [`ProductsError::GeneratedNonfinite`] when the smoothing kernel
/// has no finite positive volume.
pub fn rescale_residual_to_beam(
    residual: &[f32],
    shape: [usize; 2],
    cell_size_rad: [f64; 2],
    fitted: RestoringBeam,
    selected: RestoringBeam,
) -> Result<ResidualBeamScaling, ProductsError> {
    match plan_residual_beam_scaling(residual, fitted, selected) {
        ResidualScalingPlan::Early(scaling) => Ok(scaling),
        ResidualScalingPlan::Convolve {
            smoothing_beam,
            area_ratio,
        } => {
            let mut fft = RestorationFft::new(shape, shape.map(|n| n as f64 / 2.0), 1, 1);
            let values = fft.convolve_smoothing_beam(residual, smoothing_beam, cell_size_rad)?;
            Ok(finish_rescaled(values, smoothing_beam, area_ratio))
        }
    }
}

/// Convolve one real plane with an equal-shape kernel through even-shifted
/// FFTs, matching the reconstruction owner's transform conventions, on the
/// calling thread.
///
/// # Panics
///
/// Panics if either extent is zero or odd, or if a payload length differs
/// from the shape.
#[must_use]
pub fn fft_convolve(plane: &[f32], kernel: &[f32], shape: [usize; 2]) -> Vec<f32> {
    assert!(
        shape[0] % 2 == 0 && shape[1] % 2 == 0,
        "restoration needs even image extents"
    );
    let mut fft = RealFft2::with_threads(shape, 1)
        .expect("valid restoration FFT shape")
        .with_estimated_plan();
    let response = forward_real(kernel, shape, &mut fft);
    convolve_real(plane, &response, shape, &mut fft)
}

/// Center the input in FFTW's padded real layout and transform it in place.
/// StokesImageUtil::Convolve applies FFTServer::flip(false) to the
/// circular convolution. Shift both inputs by ceil(n/2) and read the
/// inverse at floor(n/2), leaving exactly one ceil(n/2) shift per axis.
fn forward_real(
    plane: &[f32],
    [width, height]: [usize; 2],
    fft: &mut RealFft2<f64>,
) -> Vec<Complex64> {
    assert_eq!(plane.len(), width * height);
    let stride = fft.real_row_stride() / 2;
    let mut spectrum = vec![Complex64::default(); fft.storage_len()];
    let half_x = width / 2;
    let half_y = height / 2;
    if width % 2 == 0 && height % 4 == 0 {
        let quarter = half_y / 2;
        for (x, row) in spectrum.chunks_exact_mut(stride).enumerate() {
            let src_x = if x < half_x { x + half_x } else { x - half_x };
            let src_row = &plane[src_x * height..(src_x + 1) * height];
            let pairs = &mut row[..half_y];
            for (slot, &[first, second]) in pairs[..quarter]
                .iter_mut()
                .zip(src_row[half_y..].as_chunks::<2>().0)
            {
                *slot = Complex64::new(f64::from(first), f64::from(second));
            }
            for (slot, &[first, second]) in pairs[quarter..]
                .iter_mut()
                .zip(src_row[..half_y].as_chunks::<2>().0)
            {
                *slot = Complex64::new(f64::from(first), f64::from(second));
            }
        }
    } else {
        for (x, row) in spectrum.chunks_exact_mut(stride).enumerate() {
            let source = (x + width.div_ceil(2)) % width * height;
            // For odd heights the last imaginary slot is FFTW row padding.
            for (pair, slot) in row[..height.div_ceil(2)].iter_mut().enumerate() {
                let y = (2 * pair + height.div_ceil(2)) % height;
                *slot = Complex64::new(
                    f64::from(plane[source + y]),
                    f64::from(plane[source + (y + 1) % height]),
                );
            }
        }
    }
    fft.forward(&mut spectrum)
        .expect("valid restoration FFT plan");
    spectrum
}

fn transform_convolved(
    plane: &[f32],
    response: &[Complex64],
    shape: [usize; 2],
    fft: &mut RealFft2<f64>,
) -> Vec<Complex64> {
    let mut signal = forward_real(plane, shape, fft);
    for (signal, response) in signal.iter_mut().zip(response) {
        *signal *= *response;
    }
    fft.inverse(&mut signal)
        .expect("valid restoration FFT plan");
    signal
}

fn combine_convolved(
    signal: &[Complex64],
    [width, height]: [usize; 2],
    stride: usize,
    target: &mut [f32],
    mut combine: impl FnMut(&mut f32, f32),
) {
    assert_eq!(target.len(), width * height);
    let scale = 1.0 / (width * height) as f64;
    let half_x = width / 2;
    let half_y = height / 2;
    if width % 2 == 0 && height % 4 == 0 {
        let quarter = half_y / 2;
        for (x, out_row) in target.chunks_exact_mut(height).enumerate() {
            let src_x = if x < half_x { x + half_x } else { x - half_x };
            let src_row = &signal[src_x * stride..src_x * stride + half_y];
            for ([first, second], &pair) in out_row[..half_y]
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .zip(&src_row[quarter..])
            {
                combine(first, (pair.re * scale) as f32);
                combine(second, (pair.im * scale) as f32);
            }
            for ([first, second], &pair) in out_row[half_y..]
                .as_chunks_mut::<2>()
                .0
                .iter_mut()
                .zip(&src_row[..quarter])
            {
                combine(first, (pair.re * scale) as f32);
                combine(second, (pair.im * scale) as f32);
            }
        }
    } else {
        for (x, out_row) in target.chunks_exact_mut(height).enumerate() {
            let start = (x + half_x) % width * stride;
            for (y, slot) in out_row.iter_mut().enumerate() {
                let sy = (y + half_y) % height;
                let pair = signal[start + sy / 2];
                let sample = if sy % 2 == 0 { pair.re } else { pair.im };
                combine(slot, (sample * scale) as f32);
            }
        }
    }
}

fn convolve_real(
    plane: &[f32],
    response: &[Complex64],
    shape: [usize; 2],
    fft: &mut RealFft2<f64>,
) -> Vec<f32> {
    let signal = transform_convolved(plane, response, shape, fft);
    let stride = fft.real_row_stride() / 2;
    let mut output = vec![0.0_f32; shape[0] * shape[1]];
    combine_convolved(&signal, shape, stride, &mut output, |slot, sample| {
        *slot = sample;
    });
    output
}

fn convolve_real_add_into(
    plane: &[f32],
    response: &[Complex64],
    shape: [usize; 2],
    fft: &mut RealFft2<f64>,
    target: &mut [f32],
) {
    let signal = transform_convolved(plane, response, shape, fft);
    let stride = fft.real_row_stride() / 2;
    combine_convolved(&signal, shape, stride, target, |slot, sample| {
        *slot += sample;
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restoration_planning_uses_total_channels_not_window_depth() {
        let shape = [8, 16];
        for total_channels in [1, 2, 32, 512, 2048] {
            for threads in [1, 2, 4, 8] {
                let actual = RestorationFft::new(shape, [4.0, 8.0], total_channels, threads).fft;
                let expected = RealFft2::<f64>::with_threads(shape, threads).unwrap();
                let expected = if total_channels == 1 {
                    expected.with_estimated_plan()
                } else {
                    expected
                };
                assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
            }
        }
    }

    #[test]
    fn model_restoration_matches_fft_for_empty_sparse_and_dense_planes() {
        let beam = RestoringBeam::new(4.0e-6, 3.0e-6, 0.2).unwrap();
        let shape = [8, 16];
        let kernel = gaussian_beam_image(shape, &beam, [1.0e-6; 2]);
        let mut sparse = vec![0.0; 128];
        sparse[37] = -2.5;
        for model in [
            vec![0.0; 128],
            vec![-0.0; 128],
            sparse,
            (0..128)
                .map(|index| (index as f32 - 60.0) / 128.0)
                .collect(),
        ] {
            for residual in [vec![0.0; 128], vec![-0.0; 128], vec![1.25; 128]] {
                let mut expected = circular_convolution(&model, kernel.as_slice().unwrap(), shape);
                for (value, residual) in expected.iter_mut().zip(&residual) {
                    *value += residual;
                }
                for total_channels in [1, 512] {
                    for threads in [1, 4] {
                        let actual = restore_model_plane(
                            &model,
                            residual.clone(),
                            &beam,
                            [1.0e-6; 2],
                            &mut RestorationFft::new(shape, [4.0, 8.0], total_channels, threads),
                        );
                        for (actual, expected) in actual.iter().zip(&expected) {
                            assert!(
                                (*actual - *expected).abs() <= 1.0e-6 * expected.abs().max(1.0),
                                "restoration differs for {total_channels} channels: {actual} != {expected}"
                            );
                        }
                    }
                }
            }
        }
    }

    fn circular_convolution(
        plane: &[f32],
        kernel: &[f32],
        [width, height]: [usize; 2],
    ) -> Vec<f32> {
        (0..plane.len())
            .map(|output| {
                let x = output / height;
                let y = output % height;
                plane
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(sample, value)| {
                        let kx = (x + width / 2 + width - sample / height) % width;
                        let ky = (y + height / 2 + height - sample % height) % height;
                        f64::from(value) * f64::from(kernel[kx * height + ky])
                    })
                    .sum::<f64>() as f32
            })
            .collect()
    }

    #[test]
    fn restoration_reuses_the_current_beam_and_replaces_a_changed_geometry() {
        let shape = [8, 6];
        let beam = RestoringBeam::new(4.0e-6, 3.0e-6, 0.2).unwrap();
        let mut restoration = RestorationFft::new(shape, [4.0, 3.0], 1, 1);
        let mut model = vec![0.0; shape[0] * shape[1]];
        model[13] = 0.5;
        let scale = [1.0e-6; 2];
        let first = restoration.convolve_beam(&model, beam, scale);
        let original = restoration.beam.as_ref().unwrap().response.as_ptr();
        assert_eq!(first, restoration.convolve_beam(&model, beam, scale));
        assert_eq!(
            original,
            restoration.beam.as_ref().unwrap().response.as_ptr()
        );

        let scale = [1.5e-6, 1.0e-6];
        let changed = restoration.convolve_beam(&model, beam, scale);
        let kernel = gaussian_beam_image(shape, &beam, scale);
        let expected = circular_convolution(&model, kernel.as_slice().unwrap(), shape);
        assert_ne!(changed, first);
        for (actual, expected) in changed.iter().zip(expected) {
            assert!((actual - expected).abs() <= 1.0e-6);
        }

        for threads in [1, 4] {
            let actual = RestorationFft::new(shape, [4.0, 3.0], 1, threads).fft;
            let expected = RealFft2::<f64>::with_threads(shape, threads)
                .unwrap()
                .with_estimated_plan();
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        }
    }

    #[test]
    fn smoothing_beam_scaling_caches_without_evicting_restoring_beam() {
        let fitted = RestoringBeam::new(4.0e-6, 3.0e-6, 0.0).expect("source beam");
        let selected = RestoringBeam::new(8.0e-6, 6.0e-6, 0.2).expect("target beam");
        let cell_size = [1.0e-6; 2];
        for shape in [[8, 16], [8, 6]] {
            let mut fft = RestorationFft::new(shape, shape.map(|n| n as f64 / 2.0), 1, 2);
            let len = shape[0] * shape[1];
            let model: Vec<f32> = (0..len).map(|i| (i as f32 - 5.0) * 0.01).collect();
            let residual: Vec<f32> = (0..len).map(|i| (i as f32 - 3.0) * 0.02).collect();

            let convolved = fft.convolve_beam(&model, selected, cell_size);
            let beam_ptr = fft.beam.as_ref().unwrap().response.as_ptr();

            let rescale = |fft: &mut RestorationFft| {
                rescale_residual_to_beam_with_fft(
                    &residual,
                    shape,
                    cell_size,
                    fitted,
                    selected,
                    || Ok(fft),
                )
                .unwrap()
            };
            let first = rescale(&mut fft);
            let smoothing_ptr = fft.smoothing.as_ref().unwrap().response.as_ptr();
            assert_eq!(fft.beam.as_ref().unwrap().response.as_ptr(), beam_ptr);

            let second = rescale(&mut fft);
            assert_eq!(
                fft.smoothing.as_ref().unwrap().response.as_ptr(),
                smoothing_ptr
            );
            assert_eq!(fft.beam.as_ref().unwrap().response.as_ptr(), beam_ptr);
            assert_eq!(first, second);

            let standalone =
                rescale_residual_to_beam(&residual, shape, cell_size, fitted, selected).unwrap();
            assert_eq!(first.applied(), standalone.applied());
            assert_eq!(first.deconvolved(), standalone.deconvolved());
            for (actual, expected) in first.values().iter().zip(standalone.values()) {
                assert!((actual - expected).abs() <= 1.0e-6 * expected.abs().max(1.0));
            }

            let mut added = residual.clone();
            fft.convolve_beam_add_into(&model, selected, cell_size, &mut added);
            for (actual, (c, r)) in added.iter().zip(convolved.iter().zip(&residual)) {
                assert_eq!(actual.to_bits(), (c + r).to_bits());
            }
        }
    }

    #[test]
    fn gaussian_beam_image_matches_direct_exp_bit_for_bit() {
        let cell_size = [1.0e-6, 1.2e-6];
        for shape in [[8, 16], [9, 11], [6, 6]] {
            for beam in [
                RestoringBeam::new(0.2e-6, 0.1e-6, 0.3).unwrap(),
                RestoringBeam::new(8.0e-6, 5.0e-6, 0.7).unwrap(),
            ] {
                let actual = gaussian_beam_image(shape, &beam, cell_size);
                let [width, height] = shape;
                let sigma_major = (beam.major_fwhm_rad() * FWHM_TO_SIGMA).abs();
                let sigma_minor = (beam.minor_fwhm_rad() * FWHM_TO_SIGMA).abs();
                let cos_pa = beam.position_angle_rad().cos();
                let sin_pa = beam.position_angle_rad().sin();
                let mut direct = Array2::<f32>::zeros((width, height));
                for x in 0..width {
                    for y in 0..height {
                        let dx = (x as f64 - width as f64 / 2.0) * cell_size[0];
                        let dy = (y as f64 - height as f64 / 2.0) * cell_size[1];
                        let u = dx * cos_pa + dy * sin_pa;
                        let v = -dx * sin_pa + dy * cos_pa;
                        direct[(x, y)] = (-0.5
                            * ((u / sigma_minor).powi(2) + (v / sigma_major).powi(2)))
                        .exp() as f32;
                    }
                }
                let peak = direct.iter().copied().fold(f32::NEG_INFINITY, f32::max);
                if peak > 0.0 {
                    direct.mapv_inplace(|value| value / peak);
                }
                for (actual, expected) in actual.iter().zip(direct.iter()) {
                    assert_eq!(actual.to_bits(), expected.to_bits());
                }
            }
        }
    }

    #[test]
    fn identical_beams_leave_the_residual_bit_exact() {
        let beam = RestoringBeam::new(4.0e-6, 3.0e-6, 0.2).expect("beam");
        let residual = vec![0.0, 1.0, -2.0, 3.0];
        let scaling = rescale_residual_to_beam(&residual, [2, 2], [1.0e-6; 2], beam, beam).unwrap();
        assert!(!scaling.applied());
        assert_eq!(scaling.smoothing_beam(), None);
        assert_eq!(scaling.area_ratio(), 1.0);
        assert_eq!(scaling.values(), residual);
    }

    #[test]
    fn thin_smoothing_preserves_the_signed_point_profile_and_flux() {
        let shape = [64, 64];
        let cell = [1.0e-6; 2];
        for pa in [
            0.0,
            std::f64::consts::FRAC_PI_6,
            std::f64::consts::FRAC_PI_2,
        ] {
            let source = RestoringBeam::new(12e-6, 3e-6, pa).unwrap();
            let residual = gaussian_beam_image(shape, &source, cell) * -0.75;
            for major in [12e-6, 12.012e-6, 12.08e-6] {
                let target = RestoringBeam::new(major, 9e-6, pa).unwrap();
                let scaled = rescale_residual_to_beam(
                    residual.as_slice().unwrap(),
                    shape,
                    cell,
                    source,
                    target,
                )
                .unwrap();
                assert!(scaled.applied());
                let expected = gaussian_beam_image(shape, &target, cell) * -0.75;
                for (actual, expected) in scaled.values().iter().zip(expected.iter()) {
                    assert!(
                        (actual - expected).abs() < 1e-5,
                        "{pa} {major}: {actual} vs {expected}"
                    );
                }
                let flux =
                    scaled.values().iter().map(|&v| f64::from(v)).sum::<f64>() * cell[0] * cell[1]
                        / target.area_sr();
                assert!((flux + 0.75).abs() < 1e-6, "{flux}");
            }
        }
    }

    #[test]
    fn common_beam_scaling_uses_unit_volume_and_the_beam_area_ratio() {
        let source = RestoringBeam::new(4.0e-6, 3.0e-6, 0.0).expect("source beam");
        let target = RestoringBeam::new(8.0e-6, 6.0e-6, 0.0).expect("target beam");
        let shape = [32, 32];
        let mut residual = vec![0.0_f32; shape[0] * shape[1]];
        residual[(shape[0] / 2) * shape[1] + shape[1] / 2] = 1.0;

        let scaling =
            rescale_residual_to_beam(&residual, shape, [1.0e-6; 2], source, target).unwrap();
        assert!(scaling.applied());
        assert!(scaling.smoothing_beam().is_some());
        assert!((scaling.area_ratio() - 4.0).abs() < 1.0e-12);
        let sum = scaling
            .values()
            .iter()
            .map(|value| f64::from(*value))
            .sum::<f64>();
        assert!((sum - scaling.area_ratio()).abs() < 1.0e-5, "{sum}");
    }

    /// CASA's `rescaleResolution` catches the failed deconvolution of a
    /// restoring beam narrower than the fitted beam, warns, and leaves the
    /// residual at its own resolution and scale.
    #[test]
    fn a_narrower_selected_beam_leaves_the_residual_as_casa_does() {
        let fitted = RestoringBeam::new(8.0e-6, 6.0e-6, 0.0).expect("fitted beam");
        for selected in [
            RestoringBeam::new(4.0e-6, 3.0e-6, 0.0).expect("a smaller beam"),
            // A small but real negative eigenvalue clamped by the deconvolver.
            RestoringBeam::new(9.0e-6, 5.999e-6, 0.0).unwrap(),
            // Wider on one axis, narrower on the other.
            RestoringBeam::new(12.0e-6, 3.0e-6, 0.0).expect("a crossed beam"),
        ] {
            let residual = (0..16).map(|value| value as f32 - 4.0).collect::<Vec<_>>();
            let scaling =
                rescale_residual_to_beam(&residual, [4, 4], [1.0e-6; 2], fitted, selected)
                    .expect("CASA keeps the residual");
            assert!(!scaling.deconvolved() && !scaling.applied(), "{selected:?}");
            assert_eq!(scaling.smoothing_beam(), None);
            assert_eq!(scaling.values(), residual);
        }
        let wider = RestoringBeam::new(16.0e-6, 12.0e-6, 0.0).expect("a wider beam");
        assert!(
            rescale_residual_to_beam(&[1.0; 16], [4, 4], [1.0e-6; 2], fitted, wider)
                .expect("a wider beam deconvolves")
                .deconvolved()
        );
    }
}
