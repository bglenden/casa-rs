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
    let [width, height] = shape;
    let sigma_major = (beam.major_fwhm_rad() * FWHM_TO_SIGMA).abs();
    let sigma_minor = (beam.minor_fwhm_rad() * FWHM_TO_SIGMA).abs();
    let cos_pa = beam.position_angle_rad().cos();
    let sin_pa = beam.position_angle_rad().sin();
    let centre_x = width as f64 / 2.0;
    let centre_y = height as f64 / 2.0;
    let mut kernel = Array2::<f32>::zeros((width, height));
    for x in 0..width {
        for y in 0..height {
            let dx = (x as f64 - centre_x) * cell_size_rad[0];
            let dy = (y as f64 - centre_y) * cell_size_rad[1];
            let u = dx * cos_pa + dy * sin_pa;
            let v = -dx * sin_pa + dy * cos_pa;
            kernel[(x, y)] =
                (-0.5 * ((u / sigma_minor).powi(2) + (v / sigma_major).powi(2))).exp() as f32;
        }
    }
    let peak = kernel.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    if peak > 0.0 {
        kernel.mapv_inplace(|value| value / peak);
    }
    kernel
}

pub(crate) fn restore_model_plane(
    model: &[f32],
    residual: Vec<f32>,
    beam: &RestoringBeam,
    cell_size_rad: [f64; 2],
    fft: &mut RestorationFft,
) -> Vec<f32> {
    // FFT zero signs cannot affect addition except when the residual is -0.
    if model.iter().all(|value| *value == 0.0)
        && residual
            .iter()
            .all(|value| value.to_bits() != (-0.0_f32).to_bits())
    {
        return residual;
    }
    let mut restored = fft.convolve_beam(model, *beam, cell_size_rad);
    for (restored, residual) in restored.iter_mut().zip(residual) {
        *restored += residual;
    }
    restored
}

/// The real transform and most recently used restoring beam of a publication
/// window or a Taylor family. Keep at most one reusable spectrum per worker.
pub(crate) struct RestorationFft {
    shape: [usize; 2],
    fft: RealFft2<f64>,
    beam: Option<BeamSpectrum>,
}

struct BeamSpectrum {
    beam: RestoringBeam,
    cell_size_rad: [f64; 2],
    response: Vec<Complex64>,
}

impl RestorationFft {
    pub(crate) fn new(shape: [usize; 2], total_channels: usize, threads: usize) -> Self {
        let mut restoration = Self::with_threads(shape, threads);
        // One output channel cannot amortize measured planning across cube planes.
        if total_channels == 1 {
            restoration.fft = restoration.fft.with_estimated_plan();
        }
        restoration
    }

    pub(crate) fn for_taylor(shape: [usize; 2]) -> Self {
        Self::with_threads(shape, 1)
    }

    fn with_threads(shape: [usize; 2], threads: usize) -> Self {
        let fft = RealFft2::with_threads(shape, threads).expect("valid restoration FFT shape");
        Self {
            shape,
            fft,
            beam: None,
        }
    }

    pub(crate) fn convolve_beam(
        &mut self,
        model: &[f32],
        beam: RestoringBeam,
        cell_size_rad: [f64; 2],
    ) -> Vec<f32> {
        if self
            .beam
            .as_ref()
            .is_none_or(|cached| (cached.beam, cached.cell_size_rad) != (beam, cell_size_rad))
        {
            self.beam = None;
            let kernel = gaussian_beam_image(self.shape, &beam, cell_size_rad);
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
        let saved = self.beam.as_ref().expect("prepared restoring beam");
        convolve_real(model, &saved.response, self.shape, &mut self.fft)
    }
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

    /// Return whether CASA's pixel-width gate applied smoothing and scaling.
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

/// Rescale a normalized residual plane from its fitted beam to a selected beam.
///
/// This follows CASA `SIImageStore::rescaleResolution`: deconvolve the fitted
/// beam from the selected beam, skip effectively identical or sub-pixel
/// smoothing, otherwise convolve with unit volume and multiply by the
/// selected/fitted beam-area ratio. When the fitted beam does not deconvolve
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
    let area_ratio = selected.area_sr() / fitted.area_sr();
    let unscaled = |smoothing_beam, deconvolved| ResidualBeamScaling {
        values: residual.to_vec(),
        smoothing_beam,
        area_ratio,
        applied: false,
        deconvolved,
    };
    let smoothing_beam = match selected.deconvolving_beam(fitted) {
        Ok(smoothing_beam) => smoothing_beam,
        Err(error) => {
            tracing::warn!(
                "cannot convolve the residual to the restoring beam {selected:?} from its fitted \
                 beam {fitted:?} ({error}): it keeps its own resolution, as CASA's does"
            );
            return Ok(unscaled(None, false));
        }
    };
    let Some(smoothing_beam) = smoothing_beam else {
        return Ok(unscaled(None, true));
    };
    if smoothing_beam.minor_fwhm_rad() <= cell_size_rad[0].hypot(cell_size_rad[1]) {
        return Ok(unscaled(Some(smoothing_beam), true));
    }

    let mut kernel = gaussian_beam_image(shape, &smoothing_beam, cell_size_rad);
    let volume = f64::from(kernel.sum());
    if !(volume.is_finite() && volume > 0.0) {
        return Err(ProductsError::GeneratedNonfinite);
    }
    kernel.mapv_inplace(|value| (f64::from(value) / volume) as f32);
    let mut values = fft_convolve(
        residual,
        kernel.as_slice().expect("Gaussian kernel is contiguous"),
        shape,
    );
    for value in &mut values {
        *value *= area_ratio as f32;
    }
    Ok(ResidualBeamScaling {
        values,
        smoothing_beam: Some(smoothing_beam),
        area_ratio,
        applied: true,
        deconvolved: true,
    })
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
    let mut fft = RealFft2::with_threads(shape, 1).expect("valid restoration FFT shape");
    let response = forward_real(kernel, shape, &mut fft);
    convolve_real(plane, &response, shape, &mut fft)
}

/// Center the input in FFTW's padded real layout and transform it in place.
/// The half-roll in frequency space cancels between the product of the two
/// spectra and the inverse, so only the spatial half-rolls are needed.
fn forward_real(
    plane: &[f32],
    [width, height]: [usize; 2],
    fft: &mut RealFft2<f64>,
) -> Vec<Complex64> {
    assert!(
        width % 2 == 0 && height % 2 == 0,
        "restoration needs even image extents"
    );
    assert_eq!(plane.len(), width * height);
    let stride = fft.real_row_stride() / 2;
    let mut spectrum = vec![Complex64::default(); fft.storage_len()];
    for (x, row) in spectrum.chunks_exact_mut(stride).enumerate() {
        let source = (x + width / 2) % width * height;
        for (pair, slot) in row[..height / 2].iter_mut().enumerate() {
            let y = (2 * pair + height / 2) % height;
            *slot = Complex64::new(
                f64::from(plane[source + y]),
                f64::from(plane[source + (y + 1) % height]),
            );
        }
    }
    fft.forward(&mut spectrum)
        .expect("valid restoration FFT plan");
    spectrum
}

fn convolve_real(
    plane: &[f32],
    response: &[Complex64],
    [width, height]: [usize; 2],
    fft: &mut RealFft2<f64>,
) -> Vec<f32> {
    let mut signal = forward_real(plane, [width, height], fft);
    for (signal, response) in signal.iter_mut().zip(response) {
        *signal *= *response;
    }
    fft.inverse(&mut signal)
        .expect("valid restoration FFT plan");
    let stride = fft.real_row_stride() / 2;
    let scale = 1.0 / (width * height) as f64;
    let mut output = Vec::with_capacity(width * height);
    for x in 0..width {
        let start = (x + width / 2) % width * stride;
        for y in 0..height {
            let y = (y + height / 2) % height;
            let pair = signal[start + y / 2];
            let sample = if y % 2 == 0 { pair.re } else { pair.im };
            output.push((sample * scale) as f32);
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restoration_planning_uses_total_channels_not_window_depth() {
        let shape = [8, 16];
        for total_channels in [1, 2, 32, 512, 2048] {
            for threads in [1, 2, 4, 8] {
                let actual = RestorationFft::new(shape, total_channels, threads).fft;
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
                            &mut RestorationFft::new(shape, total_channels, threads),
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
        let mut restoration = RestorationFft::for_taylor(shape);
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
