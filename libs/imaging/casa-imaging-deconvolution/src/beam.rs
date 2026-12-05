// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA-style restoring-beam fitting from a PSF plane.
//!
//! This follows the `StokesImageUtil::FitGaussianPSF` workflow: find the PSF
//! peak, walk the main-lobe samples above `psfcutoff`, expand a padded square
//! window, bicubically oversample it, renormalize, collect second-pass
//! samples above the cutoff, and fit an elliptical Gaussian with damped
//! Levenberg-Marquardt refinement whose damped normal equations solve in
//! casacore `LSQFit` LDLT order. Fitted values pass through casacore's
//! Float rounding before becoming beam metadata.

use casa_numerics::{
    EllipticalGaussian, EllipticalGaussianError, common_enclosing_gaussian, deconvolving_gaussian,
    solve_symmetric_ldlt_casacore,
};
use ndarray::Array2;

use thiserror::Error;

/// Why a CASA restoring beam could not be formed or fitted from a PSF.
#[derive(Debug, Clone, Copy, PartialEq, Error)]
pub enum PsfBeamFitError {
    /// A beam's axes are not finite and positive, or its minor axis exceeds
    /// its major axis ([`RestoringBeam::new`]).
    #[error("restoring beam requires finite positive major >= minor axes")]
    InvalidBeam,
    /// Beams could not be enclosed or deconvolved
    /// ([`RestoringBeam::common_enclosing`], [`RestoringBeam::deconvolving_beam`]).
    #[error(transparent)]
    Gaussian(#[from] EllipticalGaussianError),
    /// The PSF plane holds no samples.
    #[error("PSF is empty")]
    EmptyPsf,
    /// The PSF payload's length is not the product of its shape.
    #[error("PSF payload of {len} samples does not match its shape {shape:?}")]
    ShapeMismatch {
        /// Samples in the payload.
        len: usize,
        /// The plane's `[width, height]`.
        shape: [usize; 2],
    },
    /// The PSF peak is not positive and finite.
    #[error("PSF peak is not positive and finite ({peak})")]
    PeakNotPositive {
        /// The peak sample.
        peak: f32,
    },
    /// The peak lies outside the plane's inner quarter, where
    /// `StokesImageUtil::FitGaussianPSF` refuses to fit it.
    #[error("Peak of psf is outside the inner quarter of defined image")]
    PeakOutsideInnerQuarter,
    /// The main-lobe fit samples lie on one line and cannot determine an ellipse.
    #[error("collinear PSF samples cannot determine a restoring beam")]
    CollinearMainLobe,
    /// No attempt, from `cutoff` down by factors of 1.5, fitted the main
    /// lobe (`StokesImageUtil::FitGaussianPSF`).
    #[error(
        "beam fit failed after {attempts} attempts starting from psfcutoff={cutoff:.3}: {last}"
    )]
    NotFitted {
        /// Attempts made.
        attempts: usize,
        /// The first attempt's main-lobe cutoff.
        cutoff: f32,
        /// Why the last attempt failed.
        last: FitAttemptFailure,
    },
}

/// Why one attempt of the PSF fit, at main-lobe cutoff `cutoff`, failed.
#[derive(Debug, Clone, Copy, PartialEq, Error)]
pub enum FitAttemptFailure {
    /// No main-lobe region was isolated above the cutoff.
    #[error("failed to isolate a main-lobe region at psfcutoff={cutoff:.6}")]
    NoMainLobe {
        /// The attempt's cutoff.
        cutoff: f32,
    },
    /// Too few samples lay above the cutoff to constrain the three fitted parameters.
    #[error("found only {samples} fit samples at psfcutoff={cutoff:.6}")]
    TooFewSamples {
        /// Samples found.
        samples: usize,
        /// The attempt's cutoff.
        cutoff: f32,
    },
    /// The selected samples lie on one line.
    #[error("collinear samples at psfcutoff={cutoff:.6}")]
    Collinear {
        /// The attempt's cutoff.
        cutoff: f32,
    },
    /// The Gaussian fit did not converge.
    #[error("fit failed to converge at psfcutoff={cutoff:.6}")]
    NotConverged {
        /// The attempt's cutoff.
        cutoff: f32,
    },
}

const CASA_FWHM_TO_INTERNAL: f64 = 0.600_561_204_393_224_9;
const MAX_FIT_ATTEMPTS: usize = 50;
// The fixed peak contributes no parameter constraint. A fit needs three
// independent samples in addition to that peak.
const MIN_FIT_SAMPLES: usize = 4;
const SPARSE_FIT_LIMIT: usize = 12;
const MIN_SIGMA_RAD: f64 = 1.0e-12;
const TARGET_INTERPOLATED_POINTS: usize = 3001;
const PSF_PATCH_RADIUS: usize = 20;
const REGION_PADDING: usize = 5;

/// Heap envelope for the bounded two-pass lobe extraction, excluding its
/// borrowed full PSF. The Gaussian solve uses fixed-size stack matrices.
///
/// The lobe search patch is at most `2·20 + 1` pixels per axis; the fit
/// window is the CASA window (`fit_window`) of a whole patch around the
/// image centre, where CASA's PSF peaks. On a non-square plane squaring by
/// index makes that window span the gap between the two centre pixels.
#[must_use]
pub fn psf_fit_workspace_bytes(shape: [usize; 2]) -> u64 {
    let first_samples = shape
        .map(|axis| axis.min(2 * PSF_PATCH_RADIUS + 1))
        .into_iter()
        .product::<usize>();
    let radius = PSF_PATCH_RADIUS
        .min(shape[0].saturating_sub(1))
        .min(shape[1].saturating_sub(1));
    let centre = shape.map(|axis| axis / 2);
    let (_, extent) = fit_window(
        shape,
        (
            centre[0].saturating_sub(radius),
            centre[1].saturating_sub(radius),
        ),
        (
            (centre[0] + radius).min(shape[0].saturating_sub(1)),
            (centre[1] + radius).min(shape[1].saturating_sub(1)),
        ),
    );
    let window_cells = extent[0] * extent[1];
    let resampled_cells = window_cells.max(TARGET_INTERPOLATED_POINTS);
    let index_vectors = 2 * (first_samples + resampled_cells) * size_of::<SampleIndex>();
    let image_vectors = (window_cells + resampled_cells) * size_of::<f32>();
    let fit_samples = resampled_cells * size_of::<FitSample>();
    (index_vectors
        + image_vectors
        + fit_samples
        + 3 * size_of::<Vec<u8>>()
        + 2 * size_of::<Array2<f32>>()) as u64
}

/// Circular beam used when a PSF domain has no fitted beam
/// (`SIImageStore::makeImageBeamSet`), in radians.
pub const CASA_TINY_PSF_BEAM_RAD: f64 = 1.0e-6 * std::f64::consts::PI / (180.0 * 3600.0);

/// CASA's default main-lobe cutoff used by both restoring-beam fitting and
/// the fitted-Gaussian PSF sidelobe measurement.
pub const DEFAULT_PSF_FIT_CUTOFF: f32 = 0.35;

/// One fitted restoring beam in CASA metadata semantics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RestoringBeam {
    major_fwhm_rad: f64,
    minor_fwhm_rad: f64,
    position_angle_rad: f64,
}

impl RestoringBeam {
    /// Construct a finite CASA restoring beam.
    ///
    /// The major axis must be at least the minor axis and both widths must be
    /// strictly positive. Position angle is wrapped to CASA's canonical
    /// `[-pi/2, pi/2]` interval.
    ///
    /// # Errors
    ///
    /// Returns [`PsfBeamFitError::InvalidBeam`] for non-finite,
    /// non-positive, or inverted axes.
    pub fn new(
        major_fwhm_rad: f64,
        minor_fwhm_rad: f64,
        position_angle_rad: f64,
    ) -> Result<Self, PsfBeamFitError> {
        if !major_fwhm_rad.is_finite()
            || !minor_fwhm_rad.is_finite()
            || !position_angle_rad.is_finite()
            || major_fwhm_rad <= 0.0
            || minor_fwhm_rad <= 0.0
            || major_fwhm_rad < minor_fwhm_rad
        {
            return Err(PsfBeamFitError::InvalidBeam);
        }
        Ok(Self {
            major_fwhm_rad,
            minor_fwhm_rad,
            position_angle_rad: casa_wrap_beam_position_angle(position_angle_rad),
        })
    }

    /// Major full width at half maximum in radians.
    #[must_use]
    pub const fn major_fwhm_rad(&self) -> f64 {
        self.major_fwhm_rad
    }

    /// Minor full width at half maximum in radians.
    #[must_use]
    pub const fn minor_fwhm_rad(&self) -> f64 {
        self.minor_fwhm_rad
    }

    /// Position angle measured east from north in radians.
    #[must_use]
    pub const fn position_angle_rad(&self) -> f64 {
        self.position_angle_rad
    }

    /// Return the Gaussian area in steradians.
    #[must_use]
    pub fn area_sr(self) -> f64 {
        numeric_beam(self).area()
    }

    /// Compute CASA's minimum-area common enclosing restoring beam.
    ///
    /// # Errors
    ///
    /// Returns [`PsfBeamFitError::Gaussian`] when the set is empty or
    /// contains an invalid beam.
    pub fn common_enclosing(beams: &[Self]) -> Result<Self, PsfBeamFitError> {
        Ok(restoring_beam(common_enclosing_gaussian(
            &beams.iter().copied().map(numeric_beam).collect::<Vec<_>>(),
            1.0,
        )?))
    }

    /// Compute the beam that convolves `source` to this target beam.
    ///
    /// Returns `Ok(None)` when the beams are effectively identical.
    ///
    /// # Errors
    ///
    /// Returns [`PsfBeamFitError::Gaussian`] when either beam is invalid or
    /// the target is smaller than the source.
    pub fn deconvolving_beam(self, source: Self) -> Result<Option<Self>, PsfBeamFitError> {
        Ok(deconvolving_gaussian(numeric_beam(self), numeric_beam(source))?.map(restoring_beam))
    }
}

fn numeric_beam(beam: RestoringBeam) -> EllipticalGaussian {
    EllipticalGaussian::new(
        beam.major_fwhm_rad,
        beam.minor_fwhm_rad,
        beam.position_angle_rad,
    )
}

fn restoring_beam(beam: EllipticalGaussian) -> RestoringBeam {
    RestoringBeam {
        major_fwhm_rad: beam.major,
        minor_fwhm_rad: beam.minor,
        position_angle_rad: beam.position_angle,
    }
}

/// Fit a restoring beam from one real PSF plane stored x-major.
///
/// The plane is indexed `[x * height + y]` like every normal-state primitive.
/// `cutoff` is the CASA `psfcutoff` fraction of the peak that bounds the main
/// lobe; failed fits retry at progressively lower cutoffs exactly like the
/// reference workflow. Pixel sizes are radians per pixel on each axis.
///
/// # Errors
///
/// Returns [`PsfBeamFitError::EmptyPsf`] or
/// [`PsfBeamFitError::PeakNotPositive`] for a PSF without a positive peak,
/// [`PsfBeamFitError::PeakOutsideInnerQuarter`] for one peaking away from the
/// plane's centre, [`PsfBeamFitError::CollinearMainLobe`] when the selected
/// samples cannot constrain an ellipse, or [`PsfBeamFitError::NotFitted`]
/// when no attempt converges.
pub fn fit_restoring_beam(
    psf: &[f32],
    shape: [usize; 2],
    cell_size_rad: [f64; 2],
    cutoff: f32,
) -> Result<RestoringBeam, PsfBeamFitError> {
    let (peak_index, _) = positive_peak(psf)?;
    if peak_outside_inner_quarter(peak_index, shape) {
        return Err(PsfBeamFitError::PeakOutsideInnerQuarter);
    }
    fit_main_lobe(psf, shape, cell_size_rad, cutoff)
}

/// Whether the peak lies outside the plane's inner quarter
/// (`StokesImageUtil::FitGaussianPSF`).
pub(crate) fn peak_outside_inner_quarter(peak_index: usize, shape: [usize; 2]) -> bool {
    let pixel = [peak_index / shape[1], peak_index % shape[1]];
    pixel.iter().zip(shape).any(|(&at, extent)| {
        let (at, extent) = (at as f64, extent as f64);
        at < extent / 4.0 || at > 3.0 * extent / 4.0
    })
}

/// [`fit_restoring_beam`] around the peak, wherever it lies.
pub(crate) fn fit_main_lobe(
    psf: &[f32],
    shape: [usize; 2],
    cell_size_rad: [f64; 2],
    cutoff: f32,
) -> Result<RestoringBeam, PsfBeamFitError> {
    let (peak_index, peak) = positive_peak(psf)?;
    let mut active_cutoff = cutoff.clamp(0.01, 0.99);
    let mut last = FitAttemptFailure::NotConverged {
        cutoff: active_cutoff,
    };
    let mut saw_collinear = false;
    let mut attempted_fit = false;
    for _attempt in 1..=MAX_FIT_ATTEMPTS {
        let failure =
            match extract_fit_samples(psf, shape, peak_index, peak, cell_size_rad, active_cutoff) {
                None => FitAttemptFailure::NoMainLobe {
                    cutoff: active_cutoff,
                },
                Some(FitSamples::Collinear) => {
                    saw_collinear = true;
                    FitAttemptFailure::Collinear {
                        cutoff: active_cutoff,
                    }
                }
                Some(FitSamples::Points(samples)) if samples.len() < MIN_FIT_SAMPLES => {
                    FitAttemptFailure::TooFewSamples {
                        samples: samples.len(),
                        cutoff: active_cutoff,
                    }
                }
                Some(FitSamples::Points(samples)) => {
                    attempted_fit = true;
                    if let Some(beam) = fit_gaussian_beam_casa(&samples, cell_size_rad) {
                        return Ok(beam);
                    }
                    FitAttemptFailure::NotConverged {
                        cutoff: active_cutoff,
                    }
                }
            };
        last = failure;
        active_cutoff /= 1.5;
    }
    if saw_collinear && !attempted_fit {
        return Err(PsfBeamFitError::CollinearMainLobe);
    }
    Err(PsfBeamFitError::NotFitted {
        attempts: MAX_FIT_ATTEMPTS,
        cutoff,
        last,
    })
}

/// The flat index and value of `psf`'s peak, which must be positive and
/// finite.
pub(crate) fn positive_peak(psf: &[f32]) -> Result<(usize, f32), PsfBeamFitError> {
    let (peak_index, peak) = peak_flat(psf).ok_or(PsfBeamFitError::EmptyPsf)?;
    if !(peak.is_finite() && peak > 0.0) {
        return Err(PsfBeamFitError::PeakNotPositive { peak });
    }
    Ok((peak_index, peak))
}

/// The CASA cycle-threshold sidelobe fraction of a PSF whose main lobe was
/// fitted as `beam` in pixel units (`SIImageStore::getPSFSidelobeLevel`).
///
/// CASA defines the positive sidelobe as `max(psf - fitted_gaussian)` while
/// preserving the magnitude of the most-negative original PSF sample. The
/// Gaussian is scaled to the PSF peak when measuring a normalized fraction.
#[cfg(test)]
pub(crate) fn fitted_psf_sidelobe_fraction_with_beam(
    psf: &[f32],
    shape: [usize; 2],
    beam: RestoringBeam,
) -> Result<f64, PsfBeamFitError> {
    fitted_psf_sidelobe_fraction_with_cell(psf, shape, beam, [1.0, 1.0], false)
}

/// `beam` is in units of the first direction-axis pixel; `cell` gives each
/// direction increment in the same unit, for non-square pixels.
pub(crate) fn fitted_psf_sidelobe_fraction_with_cell(
    psf: &[f32],
    shape: [usize; 2],
    beam: RestoringBeam,
    cell: [f64; 2],
    image_units: bool,
) -> Result<f64, PsfBeamFitError> {
    if psf.len() != shape[0].saturating_mul(shape[1]) {
        return Err(PsfBeamFitError::ShapeMismatch {
            len: psf.len(),
            shape,
        });
    }
    let (_, peak) = positive_peak(psf)?;
    // An existing CASA PSF keeps its image amplitude. MakeGaussianPSF
    // subtracts a unit Gaussian and the result stays in those units.
    let scale = if image_units { 1.0 } else { peak };
    // CASA's MakeGaussianPSF puts the beam at the image reference pixel,
    // not at the PSF's (possibly off-centre) maximum.
    let peak_pixel = [shape[0] / 2, shape[1] / 2];
    let sigma_major = beam.major_fwhm_rad() / 2.354_820_045_030_949_3;
    let sigma_minor = beam.minor_fwhm_rad() / 2.354_820_045_030_949_3;
    let cos_pa = beam.position_angle_rad().cos();
    let sin_pa = beam.position_angle_rad().sin();
    // Beyond 16 times the larger sigma, exp(-r²/2) <= exp(-128)
    // rounds to exactly zero in f32, before multiplication by the Gaussian scale.
    // Keep all PSF extrema, but evaluate the Gaussian only where it can matter.
    let radius = if sigma_minor > 0.0 {
        (16.0 * sigma_major.max(sigma_minor)).ceil() as usize
    } else {
        usize::MAX
    };
    let bounds = std::array::from_fn::<_, 2, _>(|axis| {
        let radius = (radius as f64 / cell[axis]).ceil() as usize;
        peak_pixel[axis].saturating_sub(radius)
            ..peak_pixel[axis]
                .saturating_add(radius)
                .saturating_add(1)
                .min(shape[axis])
    });
    let mut minimum = 0.0_f32;
    let mut maximum_delobed = 0.0_f32;
    for x in 0..shape[0] {
        let row = &psf[x * shape[1]..(x + 1) * shape[1]];
        let gaussian_columns = if bounds[0].contains(&x) {
            bounds[1].clone()
        } else {
            0..0
        };
        for &sample in row[..gaussian_columns.start]
            .iter()
            .chain(&row[gaussian_columns.end..])
        {
            minimum = minimum.min(sample);
            maximum_delobed = maximum_delobed.max(sample);
        }
        for y in gaussian_columns {
            let sample = row[y];
            minimum = minimum.min(sample);
            let dx = (x as f64 - peak_pixel[0] as f64) * cell[0];
            let dy = (y as f64 - peak_pixel[1] as f64) * cell[1];
            let u = dx * cos_pa + dy * sin_pa;
            let v = -dx * sin_pa + dy * cos_pa;
            let exponent = 0.5 * ((u / sigma_minor).powi(2) + (v / sigma_major).powi(2));
            // MakeGaussianPSF sets the saved-image Gaussian to zero at 20.
            let gaussian = if !image_units || exponent < 20.0 {
                (-exponent).exp() as f32 * scale
            } else {
                0.0
            };
            maximum_delobed = maximum_delobed.max(sample - gaussian);
        }
    }
    Ok(f64::from(minimum.abs().max(maximum_delobed)) / f64::from(scale))
}

struct FitSample {
    x_rad: f64,
    y_rad: f64,
    value: f64,
}

enum FitSamples {
    Points(Vec<FitSample>),
    Collinear,
}

#[derive(Debug, Clone, Copy)]
struct SampleIndex {
    x_index: usize,
    y_index: usize,
}

fn peak_flat(psf: &[f32]) -> Option<(usize, f32)> {
    let mut best: Option<(usize, f32)> = None;
    for (index, value) in psf.iter().enumerate() {
        match best {
            None => best = Some((index, *value)),
            Some((_, best_value)) if *value > best_value => best = Some((index, *value)),
            _ => {}
        }
    }
    best
}

#[derive(Debug, Clone)]
struct LobeSearchResult {
    samples: Vec<SampleIndex>,
    blc: (usize, usize),
    trc: (usize, usize),
}

/// The fit window's corner and extent for a lobe whose bounding box is
/// `blc..=trc` on a plane of `shape`: CASA `FindNpoints` squares the box by
/// index, both axes taking the smaller corner and the larger far corner
/// (`StokesImageUtil.cc`), and `FitGaussianPSF` expands it by
/// `expand_pixel` and clips each axis to the plane, so a non-square plane
/// can leave a non-square window.
fn fit_window(
    shape: [usize; 2],
    blc: (usize, usize),
    trc: (usize, usize),
) -> ([usize; 2], [usize; 2]) {
    let low = blc.0.min(blc.1).saturating_sub(REGION_PADDING);
    let high = trc.0.max(trc.1) + REGION_PADDING;
    let last = shape.map(|axis| high.min(axis.saturating_sub(1)));
    ([low, low], last.map(|last| last + 1 - low))
}

/// Faithful port of `StokesImageUtil::extractCasaFitSamples`.
///
/// `cutoff` is the CASA `psfcutoff` fraction of the ACTUAL PSF peak: the
/// reference workflow normalizes the local PSF by its fitted peak
/// (`lpsf /= bamp`) before walking the main lobe, so the cutoff always
/// compares against `cutoff * peak`, never a bare sample value.
fn extract_fit_samples(
    psf: &[f32],
    shape: [usize; 2],
    peak_index: usize,
    peak: f32,
    cell_size_rad: [f64; 2],
    cutoff: f32,
) -> Option<FitSamples> {
    let deltas = [cell_size_rad[0].abs(), cell_size_rad[1].abs()];
    let nrow = PSF_PATCH_RADIUS
        .min(shape[0].saturating_sub(1))
        .min(shape[1].saturating_sub(1));
    let first_pass = find_points_in_lobe(psf, shape, peak_index, nrow, cutoff * peak)?;

    let ([blc_x, blc_y], [nx, ny]) = fit_window(shape, first_pass.blc, first_pass.trc);
    let mut window = Array2::<f32>::zeros((nx, ny));
    for x in 0..nx {
        for y in 0..ny {
            window[(x, y)] = psf[(blc_x + x) * shape[1] + blc_y + y] / peak;
        }
    }

    let mut oversampling = TARGET_INTERPOLATED_POINTS / (nx * ny);
    oversampling = (oversampling as f64).sqrt() as usize;
    if oversampling == 0 {
        oversampling = 1;
    }
    let mut resampled = resample_psf(&window, oversampling);
    let (_, max_value) = peak_flat(resampled.as_slice()?)?;
    if !(max_value.is_finite() && max_value > 0.0) {
        return None;
    }
    resampled.mapv_inplace(|value| value / max_value);
    // The peak is located again after the Float division, as CASA does.
    let (peak, _) = peak_flat(resampled.as_slice()?)?;
    let resampled_peak = (peak / resampled.shape()[1], peak % resampled.shape()[1]);
    let min_len = nx.min(ny);
    let nrow_re = (oversampling * min_len).saturating_sub(1) / 2;
    let resampled_deltas = [
        deltas[0] / oversampling as f64,
        deltas[1] / oversampling as f64,
    ];
    let resampled_shape = [resampled.shape()[0], resampled.shape()[1]];
    let second_pass = find_points_in_lobe(
        resampled.as_slice()?,
        resampled_shape,
        resampled_peak.0 * resampled_shape[1] + resampled_peak.1,
        nrow_re,
        cutoff,
    )?;
    if second_pass.samples.len() >= MIN_FIT_SAMPLES
        && collinear_about_peak(&second_pass.samples, resampled_peak)
    {
        return Some(FitSamples::Collinear);
    }
    let samples = second_pass
        .samples
        .iter()
        .map(|sample| FitSample {
            x_rad: (sample.x_index as isize - resampled_peak.0 as isize) as f64
                * resampled_deltas[0],
            y_rad: (sample.y_index as isize - resampled_peak.1 as isize) as f64
                * resampled_deltas[1],
            value: resampled[[sample.x_index, sample.y_index]] as f64,
        })
        .collect::<Vec<_>>();
    Some(FitSamples::Points(samples))
}

/// The Gaussian is centred at the peak. Use the integer sample grid so the
/// collinearity check is independent of cell units and coordinate rounding.
fn collinear_about_peak(samples: &[SampleIndex], peak: (usize, usize)) -> bool {
    let offset = |sample: &SampleIndex| {
        [
            sample.x_index as i128 - peak.0 as i128,
            sample.y_index as i128 - peak.1 as i128,
        ]
    };
    let Some([dx, dy]) = samples.iter().map(offset).find(|offset| *offset != [0, 0]) else {
        return true;
    };
    samples.iter().map(offset).all(|[x, y]| dx * y == dy * x)
}

/// Port of casacore's `findPointsInLobe` main-lobe sample walk: spiral out
/// from the peak through quadrant flips and stop each ray below the cutoff.
fn find_points_in_lobe(
    psf: &[f32],
    shape: [usize; 2],
    peak_index: usize,
    nrow: usize,
    amin: f32,
) -> Option<LobeSearchResult> {
    let [width, height] = shape;
    let px = (peak_index / height) as isize;
    let py = (peak_index % height) as isize;
    let maxnpoints = (2 * nrow + 1) * (2 * nrow + 1);
    let mut samples = Vec::new();
    let mut blc = (width - 1, height - 1);
    let mut trc = (0_usize, 0_usize);
    let mut iflip = 1_isize;
    let mut jflip = 1_isize;

    'search: for jlo in 0..2 {
        jflip *= -1;
        for j in jlo..=nrow {
            let jrow = py + j as isize * jflip;
            for ilo in 0..2 {
                iflip *= -1;
                if jrow > height as isize - 1 || jrow < 0 {
                    break;
                }
                let mut inlobe = psf[(px as usize) * height + jrow as usize] > amin;
                for i in ilo..=nrow {
                    if samples.len() >= maxnpoints {
                        break 'search;
                    }
                    let irow = px + i as isize * iflip;
                    if irow > width as isize - 1 || irow < 0 {
                        break;
                    }
                    let value = psf[irow as usize * height + jrow as usize];
                    if inlobe && value < amin {
                        break;
                    }
                    if value > amin {
                        inlobe = true;
                        let ux = irow as usize;
                        let uy = jrow as usize;
                        blc.0 = blc.0.min(ux);
                        blc.1 = blc.1.min(uy);
                        trc.0 = trc.0.max(ux);
                        trc.1 = trc.1.max(uy);
                        samples.push(SampleIndex {
                            x_index: ux,
                            y_index: uy,
                        });
                    }
                }
            }
        }
    }

    if samples.is_empty() {
        return None;
    }
    Some(LobeSearchResult { samples, blc, trc })
}

fn casa_bcucof(y: [f64; 4], y1: [f64; 4], y2: [f64; 4], y12: [f64; 4]) -> [[f64; 4]; 4] {
    const WT: [[f64; 16]; 16] = [
        [
            1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            -3.0, 0.0, 0.0, 3.0, 0.0, 0.0, 0.0, 0.0, -2.0, 0.0, 0.0, -1.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            2.0, 0.0, 0.0, -2.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, -3.0, 0.0, 0.0, 3.0, 0.0, 0.0, 0.0, 0.0, -2.0, 0.0, 0.0, -1.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 2.0, 0.0, 0.0, -2.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 1.0,
        ],
        [
            -3.0, 3.0, 0.0, 0.0, -2.0, -1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, -3.0, 3.0, 0.0, 0.0, -2.0, -1.0, 0.0, 0.0,
        ],
        [
            9.0, -9.0, 9.0, -9.0, 6.0, 3.0, -3.0, -6.0, 6.0, -6.0, -3.0, 3.0, 4.0, 2.0, 1.0, 2.0,
        ],
        [
            -6.0, 6.0, -6.0, 6.0, -4.0, -2.0, 2.0, 4.0, -3.0, 3.0, 3.0, -3.0, -2.0, -1.0, -1.0,
            -2.0,
        ],
        [
            2.0, -2.0, 0.0, 0.0, 1.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
        ],
        [
            0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 2.0, -2.0, 0.0, 0.0, 1.0, 1.0, 0.0, 0.0,
        ],
        [
            -6.0, 6.0, -6.0, 6.0, -3.0, -3.0, 3.0, 3.0, -4.0, 4.0, 2.0, -2.0, -2.0, -2.0, -1.0,
            -1.0,
        ],
        [
            4.0, -4.0, 4.0, -4.0, 2.0, 2.0, -2.0, -2.0, 2.0, -2.0, -2.0, 2.0, 1.0, 1.0, 1.0, 1.0,
        ],
    ];

    let packed = [
        y[0], y[1], y[2], y[3], y1[0], y1[1], y1[2], y1[3], y2[0], y2[1], y2[2], y2[3], y12[0],
        y12[1], y12[2], y12[3],
    ];
    let mut cl = [0.0f64; 16];
    for row in 0..16 {
        for col in 0..16 {
            cl[row] += WT[row][col] * packed[col];
        }
    }
    let mut coeffs = [[0.0f64; 4]; 4];
    for row in 0..4 {
        for col in 0..4 {
            coeffs[row][col] = cl[row * 4 + col];
        }
    }
    coeffs
}

fn casa_interp_cubic(data: &Array2<f32>, x: f64, y: f64) -> f64 {
    let nx = data.shape()[0] as isize;
    let ny = data.shape()[1] as isize;
    let i = x as isize;
    let j = y as isize;
    if i <= 0 || i >= nx - 2 || j <= 0 || j >= ny - 2 {
        return casa_interp_linear(data, x, y);
    }

    let tt = x - i as f64;
    let uu = y - j as f64;

    let mut vals = [0.0f64; 4];
    let mut dx_vals = [0.0f64; 4];
    let mut dy_vals = [0.0f64; 4];
    let mut dxy_vals = [0.0f64; 4];

    vals[0] = data[(i as usize, j as usize)] as f64;
    vals[1] = data[((i + 1) as usize, j as usize)] as f64;
    vals[2] = data[((i + 1) as usize, (j + 1) as usize)] as f64;
    vals[3] = data[(i as usize, (j + 1) as usize)] as f64;

    // Interpolate2D<T=Float> evaluates these source-pixel expressions in
    // Float before assigning them to its Double derivative arrays.
    dx_vals[0] =
        f64::from(data[((i + 1) as usize, j as usize)] - data[((i - 1) as usize, j as usize)]);
    dx_vals[1] = f64::from(data[((i + 2) as usize, j as usize)] - data[(i as usize, j as usize)]);
    dx_vals[2] = f64::from(
        data[((i + 2) as usize, (j + 1) as usize)] - data[(i as usize, (j + 1) as usize)],
    );
    dx_vals[3] = f64::from(
        data[((i + 1) as usize, (j + 1) as usize)] - data[((i - 1) as usize, (j + 1) as usize)],
    );

    dy_vals[0] =
        f64::from(data[(i as usize, (j + 1) as usize)] - data[(i as usize, (j - 1) as usize)]);
    dy_vals[1] = f64::from(
        data[((i + 1) as usize, (j + 1) as usize)] - data[((i + 1) as usize, (j - 1) as usize)],
    );
    dy_vals[2] = f64::from(
        data[((i + 1) as usize, (j + 2) as usize)] - data[((i + 1) as usize, j as usize)],
    );
    dy_vals[3] = f64::from(data[(i as usize, (j + 2) as usize)] - data[(i as usize, j as usize)]);

    dxy_vals[0] = f64::from(
        data[((i + 1) as usize, (j + 1) as usize)] + data[((i - 1) as usize, (j - 1) as usize)]
            - data[((i - 1) as usize, (j + 1) as usize)]
            - data[((i + 1) as usize, (j - 1) as usize)],
    );
    dxy_vals[1] = f64::from(
        data[((i + 2) as usize, (j + 1) as usize)] + data[(i as usize, (j - 1) as usize)]
            - data[(i as usize, (j + 1) as usize)]
            - data[((i + 2) as usize, (j - 1) as usize)],
    );
    dxy_vals[2] = f64::from(
        data[((i + 2) as usize, (j + 2) as usize)] + data[(i as usize, j as usize)]
            - data[(i as usize, (j + 2) as usize)]
            - data[((i + 2) as usize, j as usize)],
    );
    dxy_vals[3] = f64::from(
        data[((i + 1) as usize, (j + 2) as usize)] + data[((i - 1) as usize, j as usize)]
            - data[((i - 1) as usize, (j + 2) as usize)]
            - data[((i + 1) as usize, j as usize)],
    );

    for axis in 0..4 {
        dx_vals[axis] /= 2.0;
        dy_vals[axis] /= 2.0;
        dxy_vals[axis] /= 4.0;
    }

    let coeffs = casa_bcucof(vals, dx_vals, dy_vals, dxy_vals);
    let mut result = 0.0f32;
    for row in (0..4).rev() {
        result = (tt * f64::from(result)
            + ((coeffs[row][3] * uu + coeffs[row][2]) * uu + coeffs[row][1]) * uu
            + coeffs[row][0]) as f32;
    }
    f64::from(result)
}

fn casa_interp_linear(data: &Array2<f32>, x: f64, y: f64) -> f64 {
    let nx = data.shape()[0];
    let ny = data.shape()[1];
    let mut i = x as usize;
    let mut j = y as usize;
    let si = nx - 1;
    let sj = ny - 1;
    if i == si {
        i -= 1;
    }
    if j == sj {
        j -= 1;
    }
    let tt = x - i as f64;
    let uu = y - j as f64;
    (1.0 - tt) * (1.0 - uu) * f64::from(data[(i, j)])
        + tt * (1.0 - uu) * f64::from(data[(i + 1, j)])
        + tt * uu * f64::from(data[(i + 1, j + 1)])
        + (1.0 - tt) * uu * f64::from(data[(i, j + 1)])
}

fn resample_psf(psf: &Array2<f32>, oversampling: usize) -> Array2<f32> {
    let nx = psf.shape()[0];
    let ny = psf.shape()[1];
    let nx_re = nx * oversampling - oversampling + 1;
    let ny_re = ny * oversampling - oversampling + 1;
    let mut resampled = Array2::<f32>::zeros((nx_re, ny_re));
    for i in 0..nx_re {
        for j in 0..ny_re {
            // StokesImageUtil::ResamplePSF performs both operands of this
            // division in Float before assigning the result to its
            // Vector<Double> interpolation position.
            let x = f64::from(i as f32 / oversampling as f32);
            let y = f64::from(j as f32 / oversampling as f32);
            resampled[(i, j)] = casa_interp_cubic(psf, x, y) as f32;
        }
    }
    resampled
}

#[derive(Debug, Clone, Copy)]
struct CasaParams {
    width_fwhm_rad: f64,
    axial_ratio: f64,
    position_angle_rad: f64,
}

fn fit_gaussian_beam_casa(samples: &[FitSample], cell_size_rad: [f64; 2]) -> Option<RestoringBeam> {
    // StokesImageUtil::FitGaussianPSF starts with a 2.5-pixel-wide
    // Gaussian at axial ratio 0.5 and a position angle of one radian.
    let mut accepted_params = CasaParams {
        width_fwhm_rad: 2.5 * cell_size_rad[0].abs().max(cell_size_rad[1].abs()),
        axial_ratio: 0.5,
        position_angle_rad: 1.0,
    };
    let (mut accepted_normal, mut accepted_known) =
        casa_normal_equations(samples, accepted_params)?;
    accepted_known.iter_mut().for_each(|value| *value = -*value);
    let sparse = samples.len() < SPARSE_FIT_LIMIT;
    if sparse && !has_three_radial_directions(samples) {
        return None;
    }
    let mut accepted_cost = casa_gaussian_cost(samples, accepted_params)?;
    let mut lambda = 1.0e-3;
    let mut step_factor = 2.0;
    let mut candidate_params = accepted_params;
    let mut candidate_delta = [0.0; 3];
    let mut first_iteration = true;
    let mut converged = false;

    for _ in 0..1_000 {
        if !first_iteration {
            let Some(candidate_cost) = casa_gaussian_cost(samples, candidate_params) else {
                // The step left the representable parameter region; keep the
                // best accepted candidate, like casacore's best-effort return.
                break;
            };
            let expected_reduction = candidate_delta
                .iter()
                .enumerate()
                .map(|(axis, delta)| {
                    delta * (lambda * delta * accepted_normal[axis][axis] + accepted_known[axis])
                })
                .sum::<f64>()
                * 0.5;
            let actual_reduction = (accepted_cost - candidate_cost) * 0.5;
            if expected_reduction > 0.0 && actual_reduction > 0.0 {
                accepted_params = candidate_params;
                accepted_cost = candidate_cost;
                let Some((normal, known)) = casa_normal_equations(samples, accepted_params) else {
                    break;
                };
                accepted_normal = normal;
                accepted_known = known;
                accepted_known.iter_mut().for_each(|value| *value = -*value);
                lambda *= 0.3;
                step_factor = 2.0;
                if accepted_known.iter().all(|value| value.abs() <= 1.0e-8) {
                    converged = true;
                    break;
                }
            } else {
                lambda *= step_factor;
                step_factor *= 2.0;
                if step_factor > 1.0e10 {
                    break;
                }
            }
        }

        let mut damped_normal = accepted_normal;
        for (axis, row) in damped_normal.iter_mut().enumerate() {
            row[axis] *= 1.0 + lambda;
        }
        let Some(solved_delta) = solve_symmetric_ldlt_casacore(damped_normal, accepted_known)
        else {
            break;
        };
        candidate_delta = solved_delta;
        candidate_params = CasaParams {
            width_fwhm_rad: accepted_params.width_fwhm_rad + candidate_delta[0],
            axial_ratio: accepted_params.axial_ratio + candidate_delta[1],
            position_angle_rad: accepted_params.position_angle_rad + candidate_delta[2],
        };
        first_iteration = false;

        let delta_norm = candidate_delta.iter().map(|v| v * v).sum::<f64>().sqrt();
        let parameter_norm = [
            accepted_params.width_fwhm_rad,
            accepted_params.axial_ratio,
            accepted_params.position_angle_rad,
        ]
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt();
        if delta_norm <= 1.0e-8 * (parameter_norm + 1.0e-8) {
            converged = true;
            break;
        }
    }
    // NonLinearFitLM::fitIt performs one final undamped Gauss-Newton solve
    // from the last candidate before returning the solution.
    let final_params = match casa_normal_equations(samples, candidate_params) {
        Some((final_normal, mut final_known)) => {
            final_known.iter_mut().for_each(|value| *value = -*value);
            match solve_symmetric_ldlt_casacore(final_normal, final_known) {
                Some(final_delta) => CasaParams {
                    width_fwhm_rad: candidate_params.width_fwhm_rad + final_delta[0],
                    axial_ratio: candidate_params.axial_ratio + final_delta[1],
                    position_angle_rad: candidate_params.position_angle_rad + final_delta[2],
                },
                None => candidate_params,
            }
        }
        None => candidate_params,
    };
    if sparse {
        let final_cost = casa_gaussian_cost(samples, final_params)?;
        let roundoff = 64.0 * f64::EPSILON * accepted_cost.max(1.0);
        // A circular optimum can leave the angle singular even when the
        // samples agree within their original Float precision.
        let sample_roundoff = samples.len() as f64 * (2.0 * f64::from(f32::EPSILON)).powi(2);
        if (!converged && final_cost > sample_roundoff) || final_cost > accepted_cost + roundoff {
            return None;
        }
    }
    casa_params_to_beam(final_params)
}

// A centered Gaussian has three quadratic coefficients. Two radial
// directions constrain only two, however many radii they contribute.
fn has_three_radial_directions(samples: &[FitSample]) -> bool {
    let different =
        |[x, y]: [f64; 2], [u, v]: [f64; 2]| (x * v - y * u).abs() > 16.0 * f64::EPSILON;
    let mut directions = samples.iter().filter_map(|sample| {
        let length = sample.x_rad.hypot(sample.y_rad);
        (length > 0.0).then(|| [sample.x_rad / length, sample.y_rad / length])
    });
    let Some(first) = directions.next() else {
        return false;
    };
    let Some(second) = directions.find(|&direction| different(first, direction)) else {
        return false;
    };
    directions.any(|direction| different(first, direction) && different(second, direction))
}

fn casa_normal_equations(
    samples: &[FitSample],
    params: CasaParams,
) -> Option<([[f64; 3]; 3], [f64; 3])> {
    let mut normal = [[0.0f64; 3]; 3];
    let mut gradient = [0.0f64; 3];
    for sample in samples {
        let (model, jacobian) =
            casa_gaussian_value_and_jacobian(params, sample.x_rad, sample.y_rad)?;
        let residual = model - sample.value;
        for row in 0..3 {
            gradient[row] += jacobian[row] * residual;
            for col in row..3 {
                normal[row][col] += jacobian[row] * jacobian[col];
            }
        }
    }
    #[allow(clippy::needless_range_loop)]
    for row in 0..3 {
        for col in 0..row {
            normal[row][col] = normal[col][row];
        }
    }
    Some((normal, gradient))
}

fn casa_gaussian_value_and_jacobian(
    params: CasaParams,
    x_rad: f64,
    y_rad: f64,
) -> Option<(f64, [f64; 3])> {
    let width = params.width_fwhm_rad;
    let ratio = params.axial_ratio;
    if !(width.is_finite()
        && width.abs() > MIN_SIGMA_RAD
        && ratio.is_finite()
        && ratio.abs() > 1.0e-6
        && params.position_angle_rad.is_finite())
    {
        return None;
    }
    let cos_pa = params.position_angle_rad.cos();
    let sin_pa = params.position_angle_rad.sin();
    let xnorm = x_rad * cos_pa + y_rad * sin_pa;
    let ynorm = -x_rad * sin_pa + y_rad * cos_pa;
    let xnorm2 = xnorm * xnorm;
    let ynorm2 = ynorm * ynorm;
    let xwidth = width * ratio;
    let xwidth2 = xwidth * xwidth * CASA_FWHM_TO_INTERNAL * CASA_FWHM_TO_INTERNAL;
    let ywidth2 = width * width * CASA_FWHM_TO_INTERNAL * CASA_FWHM_TO_INTERNAL;
    let x2w = 2.0 * xnorm / xwidth2;
    let y2w = 2.0 * ynorm / ywidth2;
    let x2w2 = x2w * xnorm;
    let y2w2 = y2w * ynorm;
    let model = (-(xnorm2 / xwidth2 + ynorm2 / ywidth2)).exp();
    let dev = model;
    let jacobian = [
        dev * ((x2w2 + y2w2) / width),
        dev * x2w2 * width / xwidth,
        -dev * (x2w * (-x_rad * sin_pa + y_rad * cos_pa)
            + y2w * (-x_rad * cos_pa - y_rad * sin_pa)),
    ];
    (model.is_finite() && jacobian.iter().all(|value| value.is_finite()))
        .then_some((model, jacobian))
}

fn casa_gaussian_cost(samples: &[FitSample], params: CasaParams) -> Option<f64> {
    if !(params.width_fwhm_rad.is_finite()
        && params.width_fwhm_rad.abs() > MIN_SIGMA_RAD
        && params.axial_ratio.is_finite()
        && params.position_angle_rad.is_finite())
    {
        return None;
    }
    let mut cost = 0.0_f64;
    let mut evaluated = true;
    for sample in samples {
        match casa_gaussian_value_and_jacobian(params, sample.x_rad, sample.y_rad) {
            Some((model, _)) => {
                let residual = model - sample.value;
                cost += residual * residual;
            }
            None => evaluated = false,
        }
    }
    (evaluated && cost.is_finite()).then_some(cost)
}

fn casa_params_to_beam(params: CasaParams) -> Option<RestoringBeam> {
    if !(params.width_fwhm_rad.is_finite()
        && params.axial_ratio.is_finite()
        && params.position_angle_rad.is_finite())
    {
        return None;
    }
    let (major, minor, pa) = if params.axial_ratio.abs() > 1.0 {
        (
            (params.width_fwhm_rad * params.axial_ratio).abs(),
            params.width_fwhm_rad.abs(),
            params.position_angle_rad - std::f64::consts::FRAC_PI_2,
        )
    } else {
        (
            params.width_fwhm_rad.abs(),
            (params.width_fwhm_rad * params.axial_ratio).abs(),
            params.position_angle_rad,
        )
    };
    let mut major = major;
    let mut minor = minor;
    let mut pa = casa_wrap_beam_position_angle(pa);
    if minor > major {
        std::mem::swap(&mut major, &mut minor);
        pa = casa_wrap_beam_position_angle(pa + std::f64::consts::FRAC_PI_2);
    }
    // StokesImageUtil::FitGaussianPSF solves in Double, then assigns the
    // fitted arcsec/arcsec/degree values to Vector<Float> before constructing
    // GaussianBeam. Preserve that rounding so metadata matches CASA's actual
    // published beam.
    let radians_to_degrees = 180.0 / std::f64::consts::PI;
    let radians_to_arcseconds = 3_600.0 * radians_to_degrees;
    Some(RestoringBeam {
        major_fwhm_rad: f64::from((major * radians_to_arcseconds) as f32) / radians_to_arcseconds,
        minor_fwhm_rad: f64::from((minor * radians_to_arcseconds) as f32) / radians_to_arcseconds,
        position_angle_rad: f64::from((pa * radians_to_degrees) as f32) / radians_to_degrees,
    })
}

fn casa_wrap_beam_position_angle(mut angle: f64) -> f64 {
    let pi = std::f64::consts::PI;
    let half_pi = std::f64::consts::FRAC_PI_2;
    let three_half_pi = 3.0 * half_pi;
    while (angle / half_pi).abs() > 1.0 {
        if angle > three_half_pi {
            angle -= 2.0 * pi;
        } else if angle > half_pi {
            angle -= pi;
        } else if angle < -three_half_pi {
            angle += 2.0 * pi;
        } else {
            angle += pi;
        }
    }
    angle
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sparse_aw_psf_fits_with_casas_initial_position_angle() {
        const SIZE: usize = 51;
        let mut psf = include_bytes!("../tests/fixtures/sparse_aw_psf.f32le")
            .chunks_exact(4)
            .map(|bytes| f32::from_le_bytes(bytes.try_into().expect("Float sample")))
            .collect::<Vec<_>>();
        let adjacent = 26 * SIZE + 26;
        let sample = psf[adjacent];
        let cell = [10.0_f64.to_radians() / 3600.0; 2];
        for value in [sample, sample.next_up(), sample.next_down()] {
            psf[adjacent] = value;
            let beam = fit_restoring_beam(&psf, [SIZE, SIZE], cell, 0.35).expect("sparse AW beam");
            let major_arcsec = beam.major_fwhm_rad().to_degrees() * 3600.0;
            let minor_arcsec = beam.minor_fwhm_rad().to_degrees() * 3600.0;
            assert!(
                (major_arcsec / 1619.6436767578125 - 1.0).abs() < 1e-3,
                "{beam:?}"
            );
            assert!(
                (minor_arcsec / 64.02716064453125 - 1.0).abs() < 1e-3,
                "{beam:?}"
            );
            assert!(
                (beam.position_angle_rad().to_degrees() - 69.26249694824219).abs() < 0.01,
                "{beam:?}"
            );
        }
    }

    /// A plane of `[20, 20]` with a unit point at `pixel`, x-major.
    fn point_at(pixel: [usize; 2]) -> Vec<f32> {
        let mut psf = vec![0.0; 400];
        psf[pixel[0] * 20 + pixel[1]] = 1.0;
        psf
    }

    /// `StokesImageUtil::FitGaussianPSF` compares the peak's pixel with a
    /// quarter of the plane and three quarters, those limits inside.
    #[test]
    fn a_peak_outside_the_inner_quarter_is_refused_as_casa_refuses_it() {
        for inside in [[5, 5], [15, 15], [10, 10]] {
            let (peak, _) = positive_peak(&point_at(inside)).unwrap();
            assert!(!peak_outside_inner_quarter(peak, [20, 20]));
        }
        for outside in [[4, 10], [16, 10], [10, 4], [10, 16]] {
            let psf = point_at(outside);
            let (peak, _) = positive_peak(&psf).unwrap();
            assert!(peak_outside_inner_quarter(peak, [20, 20]));
            assert!(matches!(
                fit_restoring_beam(&psf, [20, 20], [1.0, 1.0], 0.35),
                Err(PsfBeamFitError::PeakOutsideInnerQuarter)
            ));
        }
    }

    /// On a 1024 × 512 plane the PSF peaks at (512, 256); a lobe filling the
    /// 41-pixel search patch spans x 492‥532 and y 236‥276. Squared by
    /// index it covers 236‥532 on both axes, expanded by 5 and clipped:
    /// x 231‥537 and y 231‥511, so 307 × 281 cells, which the workspace
    /// envelope must hold (a 51-pixel square bound holds 2601).
    #[test]
    fn the_fit_envelope_covers_the_casa_window_of_a_non_square_plane() {
        assert_eq!(
            fit_window([1024, 512], (492, 236), (532, 276)),
            ([231, 231], [307, 281])
        );
        let window = 307 * 281;
        let resampled = window.max(TARGET_INTERPOLATED_POINTS);
        let at_least = (window + resampled) * size_of::<f32>()
            + resampled * size_of::<FitSample>()
            + 2 * resampled * size_of::<SampleIndex>();
        assert!(psf_fit_workspace_bytes([1024, 512]) >= at_least as u64);
        // A square plane keeps the 51-pixel window.
        assert_eq!(
            fit_window([512, 512], (236, 236), (276, 276)),
            ([231, 231], [51, 51])
        );
    }

    #[test]
    fn the_fit_grid_detects_oblique_collinearity() {
        let mut samples: Vec<_> = (10..=25)
            .map(|x| SampleIndex {
                x_index: x,
                y_index: 2 * x - 1,
            })
            .collect();
        assert!(collinear_about_peak(&samples, (20, 39)));
        samples[0].y_index += 1;
        assert!(!collinear_about_peak(&samples, (20, 39)));
    }

    #[test]
    fn a_lower_cutoff_can_recover_a_two_dimensional_fit() {
        let shape = [64, 64];
        let psf: Vec<_> = (0..64 * 64)
            .map(|index| {
                let x = (index / 64) as f32 - 32.0;
                let y = (index % 64) as f32 - 32.0;
                (-(1.2 * x * x + y * y / 512.0)).exp()
            })
            .collect();
        let cell = [1.0e-4; 2];
        assert!(matches!(
            extract_fit_samples(&psf, shape, 32 * 65, 1.0, cell, 0.35),
            Some(FitSamples::Collinear)
        ));
        let lower_cutoff = 0.35_f32 / 1.5;
        assert!(matches!(
            extract_fit_samples(&psf, shape, 32 * 65, 1.0, cell, lower_cutoff),
            Some(FitSamples::Points(samples)) if samples.len() >= MIN_FIT_SAMPLES
        ));
        let direct = fit_restoring_beam(&psf, shape, cell, lower_cutoff)
            .expect("the lower cutoff includes transverse samples");
        let retried = fit_restoring_beam(&psf, shape, cell, 0.35)
            .expect("the collinear first attempt must retry");
        assert_eq!(retried, direct);
    }

    #[test]
    fn sparse_fit_requires_independent_directions_and_convergence() {
        let cell = [1.0e-4; 2];
        let mut samples = [(0.0, 0.0), (-0.5, 0.0), (0.5, 0.0), (0.0, -0.5), (0.0, 0.5)]
            .into_iter()
            .map(|(x, y)| FitSample {
                x_rad: x * cell[0],
                y_rad: y * cell[1],
                value: if x == 0.0 && y == 0.0 { 1.0 } else { 0.95 },
            })
            .collect::<Vec<_>>();
        assert!(fit_gaussian_beam_casa(&samples, cell).is_none());
        // Equal heights in these three directions require a singular
        // quadratic form, which cannot define a converged finite ellipse.
        samples.extend([-1.0, 1.0].map(|sign| FitSample {
            x_rad: sign * 0.5 * cell[0],
            y_rad: sign * cell[1],
            value: 0.95,
        }));
        assert!(fit_gaussian_beam_casa(&samples, cell).is_none());
    }

    #[test]
    fn lm_recovers_sigma_from_dense_exact_samples() {
        // Dense exact samples of a known Gaussian through the LM alone.
        let cell = [1.0e-4_f64, 1.0e-4];
        let sigma_true = 3.0 * cell[0] / 2.354_820_045_030_949_3;
        let mut samples = Vec::new();
        for i in -30..=30 {
            for j in -30..=30 {
                let x = i as f64 * cell[0];
                let y = j as f64 * cell[0];
                let value = (-0.5 * ((x / sigma_true).powi(2) + (y / sigma_true).powi(2))).exp();
                if value > 0.35 {
                    samples.push(FitSample {
                        x_rad: x,
                        y_rad: y,
                        value,
                    });
                }
            }
        }
        let beam = fit_gaussian_beam_casa(&samples, cell).expect("LM converges");
        assert!((beam.major_fwhm_rad() - 3.0 * cell[0]).abs() <= 0.02 * 3.0 * cell[0]);
    }

    /// A circular Gaussian sampled on the native grid must recover its width
    /// through the faithful two-pass extraction and LM refinement.
    #[test]
    fn lm_fit_recovers_circular_gaussian_width() {
        for (width_px, expected) in [(3.0_f64, 3.0), (4.0, 4.0)] {
            let shape = [32_usize, 32];
            let cell = [1.0e-4_f64, 1.0e-4];
            let centre = 16.0_f64;
            let sigma = width_px * cell[0] / 2.354_820_045_030_949_3;
            let mut psf = Vec::with_capacity(shape[0] * shape[1]);
            for x in 0..shape[0] {
                for y in 0..shape[1] {
                    let dx = (x as f64 - centre) * cell[0];
                    let dy = (y as f64 - centre) * cell[1];
                    psf.push((-0.5 * ((dx / sigma).powi(2) + (dy / sigma).powi(2))).exp() as f32);
                }
            }
            let beam = fit_restoring_beam(&psf, shape, cell, 0.35).expect("fit converges");
            assert!(
                (beam.major_fwhm_rad() - expected * cell[0]).abs() <= 0.05 * expected * cell[0],
                "width {width_px}: fitted {}",
                beam.major_fwhm_rad()
            );
        }
    }

    #[test]
    fn fitted_sidelobe_removes_the_gaussian_lobe_and_preserves_signed_extrema() {
        let shape = [32_usize, 32];
        let centre = [16_usize, 16];
        let sigma = 2.0_f64;
        let mut psf = Vec::with_capacity(shape[0] * shape[1]);
        for x in 0..shape[0] {
            for y in 0..shape[1] {
                let dx = x as f64 - centre[0] as f64;
                let dy = y as f64 - centre[1] as f64;
                psf.push((-0.5 * (dx * dx + dy * dy) / (sigma * sigma)).exp() as f32);
            }
        }
        psf[3 * shape[1] + 4] = 0.2;
        psf[27 * shape[1] + 26] = -0.4;
        let beam = fit_restoring_beam(&psf, shape, [1.0, 1.0], DEFAULT_PSF_FIT_CUTOFF)
            .expect("Gaussian fit");
        let sidelobe = fitted_psf_sidelobe_fraction_with_beam(&psf, shape, beam).unwrap();
        assert!((sidelobe - 0.4).abs() <= 1.0e-6, "{sidelobe}");
    }

    #[test]
    fn bounded_gaussian_sidelobe_matches_full_plane_evaluation() {
        let shape = [257, 193];
        for (major, minor, angle) in [
            (4.0, 4.0, 0.0),
            (11.0, 1.0, 0.71),
            (1.0, 0.01, -1.4),
            (1.0e4, 1.0e3, 0.1),
            (f64::MAX, 1.0, 0.0),
            (f64::from_bits(1), f64::from_bits(1), 0.0),
        ] {
            let beam = RestoringBeam::new(major, minor, angle).unwrap();
            for (centre, peak) in [([128, 96], 1.0_f32), ([2, 189], f32::MAX)] {
                let mut psf = (0..shape[0] * shape[1])
                    .map(|index| ((index * 37 % 101) as f32 / 101.0 - 0.5) * peak)
                    .collect::<Vec<_>>();
                psf[centre[0] * shape[1] + centre[1]] = peak;
                let expected = full_plane_sidelobe_reference(&psf, shape, beam);
                let actual = fitted_psf_sidelobe_fraction_with_beam(&psf, shape, beam).unwrap();
                assert_eq!(actual.to_bits(), expected.to_bits(), "{beam:?}, {centre:?}");
            }
        }
    }

    fn full_plane_sidelobe_reference(psf: &[f32], shape: [usize; 2], beam: RestoringBeam) -> f64 {
        let (_, peak) = peak_flat(psf).unwrap();
        let centre = [shape[0] / 2, shape[1] / 2];
        let sigma_major = beam.major_fwhm_rad() / 2.354_820_045_030_949_3;
        let sigma_minor = beam.minor_fwhm_rad() / 2.354_820_045_030_949_3;
        let cos_pa = beam.position_angle_rad().cos();
        let sin_pa = beam.position_angle_rad().sin();
        let mut minimum = 0.0_f32;
        let mut maximum_delobed = 0.0_f32;
        for x in 0..shape[0] {
            for y in 0..shape[1] {
                let sample = psf[x * shape[1] + y];
                minimum = minimum.min(sample);
                let dx = x as f64 - centre[0] as f64;
                let dy = y as f64 - centre[1] as f64;
                let u = dx * cos_pa + dy * sin_pa;
                let v = -dx * sin_pa + dy * cos_pa;
                let gaussian = (-0.5 * ((u / sigma_minor).powi(2) + (v / sigma_major).powi(2)))
                    .exp() as f32
                    * peak;
                maximum_delobed = maximum_delobed.max(sample - gaussian);
            }
        }
        f64::from(minimum.abs().max(maximum_delobed)) / f64::from(peak)
    }

    #[test]
    #[ignore = "opt-in 4096-square PSF setup cost diagnostic; no elapsed-time acceptance assertion"]
    fn bounded_gaussian_sidelobe_full_size_cost() {
        let shape = [4096, 4096];
        let mut psf = vec![0.0_f32; shape[0] * shape[1]];
        psf[2048 * shape[1] + 2048] = 1.0;
        psf[0] = -0.2;
        psf[123] = 0.1;
        let beam = RestoringBeam::new(4.316, 4.232, -8.339_f64.to_radians()).unwrap();
        let start = std::time::Instant::now();
        let expected = full_plane_sidelobe_reference(std::hint::black_box(&psf), shape, beam);
        let reference_seconds = start.elapsed().as_secs_f64();
        let start = std::time::Instant::now();
        let actual =
            fitted_psf_sidelobe_fraction_with_beam(std::hint::black_box(&psf), shape, beam)
                .unwrap();
        let bounded_seconds = start.elapsed().as_secs_f64();
        assert_eq!(actual.to_bits(), expected.to_bits());
        eprintln!(
            "psf_sidelobe_cost cells={} reference_seconds={reference_seconds:.9} bounded_seconds={bounded_seconds:.9}",
            psf.len()
        );
    }

    #[test]
    fn restoring_beam_common_envelope_matches_casa_6_7_6_14() {
        let arcsec = std::f64::consts::PI / (180.0 * 3_600.0);
        let beams = [
            RestoringBeam::new(7.0 * arcsec, 4.0 * arcsec, 35_f64.to_radians()).unwrap(),
            RestoringBeam::new(6.0 * arcsec, 5.0 * arcsec, -20_f64.to_radians()).unwrap(),
        ];
        let common = RestoringBeam::common_enclosing(&beams).expect("common beam");
        assert!((common.major_fwhm_rad() / arcsec - 7.116_149_425_836_256).abs() < 1.0e-6);
        assert!((common.minor_fwhm_rad() / arcsec - 5.640_938_804_984_346).abs() < 1.0e-6);
        assert!((common.position_angle_rad().to_degrees() - 23.593_728_922_728_804).abs() < 1.0e-6);
    }

    /// #674: each way a beam cannot be formed or fitted is its own variant.
    #[test]
    fn beam_failures_are_typed() {
        let cell = [1.0e-5; 2];
        assert_eq!(
            fit_restoring_beam(&[], [0, 0], cell, DEFAULT_PSF_FIT_CUTOFF),
            Err(PsfBeamFitError::EmptyPsf)
        );
        assert_eq!(
            fit_restoring_beam(&[-1.0; 4], [2, 2], cell, DEFAULT_PSF_FIT_CUTOFF),
            Err(PsfBeamFitError::PeakNotPositive { peak: -1.0 })
        );
        let beam = RestoringBeam::new(2.0e-5, 1.0e-5, 0.0).expect("beam");
        assert_eq!(
            fitted_psf_sidelobe_fraction_with_beam(&[1.0; 3], [2, 2], beam),
            Err(PsfBeamFitError::ShapeMismatch {
                len: 3,
                shape: [2, 2]
            })
        );
        assert_eq!(
            RestoringBeam::new(1.0e-5, 2.0e-5, 0.0),
            Err(PsfBeamFitError::InvalidBeam)
        );
        assert_eq!(
            RestoringBeam::common_enclosing(&[]),
            Err(PsfBeamFitError::Gaussian(EllipticalGaussianError::EmptySet))
        );
        assert_eq!(
            beam.deconvolving_beam(RestoringBeam::new(4.0e-5, 3.0e-5, 0.0).expect("beam")),
            Err(PsfBeamFitError::Gaussian(
                EllipticalGaussianError::TargetSmallerThanSource
            ))
        );
    }
}
