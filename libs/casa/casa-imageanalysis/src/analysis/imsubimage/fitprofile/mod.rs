// SPDX-License-Identifier: LGPL-3.0-or-later

//! Fits one-dimensional spectral models along an image pixel axis.

mod axis;
mod channel_lines;
pub use channel_lines::{ChannelLineFit, ChannelLineShape, fit_channel_lines};
mod curve;
mod estimates;
mod models;
mod products;
mod results;
pub(in crate::analysis) mod selection;
mod sigma;
mod solver;

use std::{collections::BTreeMap, path::Path, sync::Arc};

use casa_core::{
    RecordValue,
    quanta::{Quantity, Unit},
};
use ndarray::IxDyn;

use casa_images::{ImageError, ImageInterface};
use casa_lattices::{TraversalCursorIter, TraversalSpec};

use super::SubimageRegion;
use axis::{ProfileAxis, automatic_divisor};
use curve::Curve;
use models::{
    LineEstimate, LineKind, PeakLists, PolynomialEstimate, ProfileModels, SpectralPolynomial,
};
use products::{Product, ProfileProducts};
use results::ProfileResults;
use selection::{Lane, MeanLane, ProfileLaneReader, ProfileSelection};
pub use sigma::ProfileSigma;
use sigma::Sigma;
use solver::{Sample, Solution};

pub(in crate::analysis) fn fit_gaussian_profile(
    samples: impl IntoIterator<Item = (f64, f64)>,
    estimates: [f64; 3],
    baseline: Option<f64>,
) -> Option<[f64; 4]> {
    let mut curve = Curve::new(
        &ProfileModels::default(),
        &[LineEstimate {
            kind: LineKind::Gaussian,
            values: estimates,
            fixed: [false; 3],
        }],
        baseline.map(|_| 0),
    );
    if let Some(baseline) = baseline {
        curve.parameters[3] = baseline;
    }
    let samples = samples
        .into_iter()
        .map(|(x, y)| Sample { x, y, weight: 1. })
        .collect::<Vec<_>>();
    let values = solver::solve_moment_gaussian(&curve, &samples)?;
    let mut fit = std::array::from_fn(|index| values.get(index).copied().unwrap_or(0.));
    fit[2] = fit[2].abs();
    (fit.iter().all(|value| value.is_finite()) && fit[2] > 0.).then_some(fit)
}

/// Pixel selection and fit controls for a set of image profiles.
pub struct ProfileFitOptions<'a> {
    /// Pixel box, image region, channel expression and Stokes selection.
    pub selection: ProfileRegion<'a>,
    /// Zero-based pixel axis, or a negative value to choose the input spectral axis.
    pub axis: i64,
    /// Additional LEL mask expression.
    pub mask: Option<&'a str>,
    /// Enable broadcasting of compatible expression masks.
    pub stretch: bool,
    /// Fit each selected spatial profile independently, otherwise fit their mean.
    pub multifit: bool,
    /// Minimum number of unmasked pixels to attempt a profile on a masked image.
    pub min_points: usize,
    /// Automatically seed at most this many Gaussian lines if estimates are absent.
    pub gaussians: usize,
    /// Optional continuum polynomial order.
    pub polynomial: Option<usize>,
    /// File containing comma-separated Gaussian peak, center, width and fixed flags.
    pub estimates_file: Option<&'a Path>,
    /// Supplied line, multiplet and spectral polynomial estimates.
    pub estimates: ProfileEstimates<'a>,
    /// Accepted ranges of amplitude, local pixel center and pixel FWHM.
    pub good_ranges: [Option<[f64; 2]>; 3],
    /// Original image pixel indices along the fit axis to include in the fit.
    pub planes: &'a [i64],
    /// Normalization divisor for a world-coordinate spectral law, or automatic.
    pub divisor: ProfileDivisor,
    /// Optional sigma image or array, broadcast along the other axes if needed.
    pub sigma: Option<ProfileSigma<'a>>,
    /// Additional artifact paths that must remain distinct from input mask operands.
    pub other_artifact: Option<&'a Path>,
    /// Attachment-local restoring beams, if different from the native table metadata.
    pub beam_record: Option<&'a RecordValue>,
    /// Keep line parameters and ordinary polynomial coefficients for the detailed log.
    pub log_details: bool,
}

/// Region expression applied before fitting profiles.
#[derive(Default)]
pub struct ProfileRegion<'a> {
    /// Inclusive direction pixel box.
    pub pixel_box: Option<&'a str>,
    /// Region record or supported region expression.
    pub region: Option<SubimageRegion<'a>>,
    /// Selected spectral channels.
    pub chans: Option<&'a str>,
    /// Selected Stokes planes.
    pub stokes: Option<&'a str>,
}

/// Abscissa normalization used by power-log and log-transformed models.
#[derive(Clone, Default)]
pub enum ProfileDivisor {
    /// Derive the divisor from the range of the selected coordinate.
    #[default]
    Automatic,
    /// Positive value in the fit axis's native units.
    Number(f64),
    /// A physical quantity convertible to the fit axis's native units.
    Quantity(Quantity),
}

/// Initial parameters for Gaussian or Lorentzian singlets and Gaussian multiplets.
#[derive(Clone, Copy, Default)]
pub struct ProfilePeaks<'a> {
    /// One peak value per component.
    pub amplitudes: &'a [f64],
    /// One center in selected profile pixels per component.
    pub centers: &'a [f64],
    /// One full width at half maximum, in pixels, per component.
    pub widths: &'a [f64],
    /// Per-component fixed flags using p, c and f for the three parameters.
    pub fixed: &'a [String],
}

impl<'a> From<ProfilePeaks<'a>> for PeakLists<'a> {
    fn from(peaks: ProfilePeaks<'a>) -> Self {
        Self {
            amplitudes: peaks.amplitudes,
            centers: peaks.centers,
            widths: peaks.widths,
            fixed: peaks.fixed,
        }
    }
}

/// Supplied profile model families and parameter constraints.
#[derive(Clone, Copy, Default)]
pub struct ProfileEstimates<'a> {
    /// Independent peaks.
    pub singlets: ProfilePeaks<'a>,
    /// One Gaussian or Lorentzian function name per singlet.
    pub functions: &'a [String],
    /// Parameters of all Gaussian multiplet components.
    pub multiplets: ProfilePeaks<'a>,
    /// Component counts for each multiplet.
    pub multiplet_sizes: &'a [i64],
    /// Multiplet amplitude ratios, center offsets and width ratios to the first line.
    pub multiplet_ties: [&'a [f64]; 3],
    /// `plp` for power-log or `ltp` for log-transformed polynomial.
    pub spectral_kind: &'a str,
    /// Initial spectral polynomial coefficients.
    pub spectral_values: &'a [f64],
    /// One fixed flag for each spectral polynomial coefficient.
    pub spectral_fixed: &'a [bool],
}

/// Destination names for the native products of a profile fit.
#[derive(Clone, Copy, Default)]
pub struct ProfileOutputNames<'a> {
    /// Model and residual image paths.
    pub spectra: [&'a str; 2],
    /// Base names for amplitude, amplitude error, center, center error, width,
    /// width error, integral and integral error images.
    pub lines: [&'a str; 8],
    /// Base names for spectral polynomial coefficient and coefficient error images.
    pub coefficients: [&'a str; 2],
    /// Output name for the normalized, broadcast sigma image.
    pub sigma: &'a str,
}

/// An image profile request with resolved axes, model representation and output names.
pub struct ImageProfileFit<'a> {
    source: &'a dyn ImageInterface<f32>,
    original_coordinates: RecordValue,
    options: ProfileFitOptions<'a>,
    selection: ProfileSelection,
    models: ProfileModels,
    automatic: usize,
    products: Vec<Product>,
}

/// Public result record with optional numerical detail for the fit report.
pub struct ImageProfileFitResult {
    /// CASA's public record, including masks, statuses, and nonlinear fit results.
    pub record: RecordValue,
    /// History messages reporting the numbers of profiles and fits.
    pub summary: [String; 5],
    /// Ordinary polynomial coefficients and errors keyed by the profile pixel.
    pub polynomials: BTreeMap<Vec<usize>, ProfilePolynomialFit>,
    /// Optional report data in exact tile traversal order.
    pub profile_reports: Vec<(Vec<usize>, ProfileReport)>,
    /// Selected Stokes plane label if the input image has a Stokes axis.
    pub stokes: Option<String>,
    /// Whether the fit produced one profile per spatial pixel.
    pub multifit: bool,
}

/// Original image location and fitter state for a detailed profile report.
pub struct ProfileReport {
    /// Original image pixels. The fitted axis has no single pixel location.
    pub position: Vec<Option<f64>>,
    /// Number of iterations for a converged fit, including range-rejected fits.
    pub iterations: Option<usize>,
    /// Line components of an accepted fit.
    pub lines: Vec<ProfileLineReport>,
    /// Power-log or log-transformed polynomial component of an accepted fit.
    pub spectral: Option<ProfileSpectralReport>,
}

/// Fitted spectral polynomial parameters and errors for the detailed profile report.
pub struct ProfileSpectralReport {
    /// `true` for power-logarithmic polynomial (`plp`), `false` for `ltp`.
    pub is_power_log: bool,
    /// Abscissa divisor `D` in axis units.
    pub divisor: f64,
    /// Fitted coefficients.
    pub values: Vec<f64>,
    /// Marginal standard errors.
    pub errors: Vec<f64>,
    /// Fixed flags per coefficient.
    pub fixed: Vec<bool>,
}

/// Fitted line parameters and marginal errors for the detailed profile report.
pub struct ProfileLineReport {
    /// Reported component type.
    pub kind: &'static str,
    /// Index of the fitted component, shared by lines in one Gaussian multiplet.
    pub component: usize,
    /// Index of this line inside a Gaussian multiplet.
    pub subcomponent: Option<usize>,
    /// Peak and standard error in input brightness units.
    pub peak: [f64; 2],
    /// Center and standard error in world units.
    pub center: [f64; 2],
    /// Center and standard error in original image pixels.
    pub pixel_center: Option<[f64; 2]>,
    /// Width and standard error in world units.
    pub fwhm: [f64; 2],
    /// Width and standard error in original image pixels.
    pub pixel_fwhm: Option<[f64; 2]>,
    /// Width in fitted channels, accounting for the selection's stride.
    pub channel_fwhm: f64,
    /// Line integral and standard error in brightness times world units.
    pub integral: [f64; 2],
    /// Fixed flags for peak, center and width.
    pub fixed: [bool; 3],
}

/// Continuum polynomial coefficients in the fitted and displayed coordinates.
pub struct ProfilePolynomialFit {
    /// Coefficients and marginal standard errors in pixel coordinates.
    pub pixel: Vec<[f64; 2]>,
    /// Coefficients and marginal standard errors in world coordinates.
    pub world: Vec<[f64; 2]>,
}

impl<'a> ImageProfileFit<'a> {
    /// Validate the selected geometry and estimates and enumerate possible products.
    ///
    /// # Errors
    /// An input selection, axis, model or estimate is invalid or unsupported.
    pub fn new(
        source: &'a dyn ImageInterface<f32>,
        coordinates: RecordValue,
        mut options: ProfileFitOptions<'a>,
        names: ProfileOutputNames<'_>,
    ) -> Result<Self, ImageError> {
        let selection = ProfileSelection::new(
            source,
            coordinates.clone(),
            std::mem::take(&mut options.selection),
            options.axis,
            options.beam_record,
        )?;
        let models = models(&mut options)?;
        if models.spectral_polynomial.is_some()
            && (options.polynomial.is_some()
                || !models.singlets.is_empty()
                || !models.multiplets.is_empty())
        {
            return Err(invalid(
                "A spectral polynomial cannot be fit simultaneously with other functions",
            ));
        }
        let automatic = if models.singlets.is_empty()
            && models.multiplets.is_empty()
            && models.spectral_polynomial.is_none()
            && options.estimates_file.is_none()
        {
            options.gaussians
        } else {
            0
        };
        let length = selection.plan.shape[selection.axis];
        let gaussian = models
            .singlets
            .iter()
            .filter(|line| matches!(line.kind, LineKind::Gaussian))
            .count();
        let fixed = Curve::new(&models, &[], None)
            .fixed
            .iter()
            .filter(|&&flag| flag)
            .count();
        let unknowns = (automatic + gaussian)
            .saturating_mul(3)
            .saturating_add(
                options
                    .polynomial
                    .map_or(0, |order| order.saturating_add(1)),
            )
            .saturating_sub(fixed);
        if unknowns >= length {
            return Err(invalid(format!(
                "There are not enough points ({length}) along the fit axis to fit {unknowns} unknowns"
            )));
        }
        if unknowns == 0
            && models.singlets.is_empty()
            && models.multiplets.is_empty()
            && models.spectral_polynomial.is_none()
        {
            return Err(invalid(
                "There is nothing to fit. Specify a line or polynomial model",
            ));
        }
        for (name, range) in ["goodamprange", "goodcenterrange", "goodfwhmrange"]
            .into_iter()
            .zip(options.good_ranges)
        {
            if let Some([low, high]) = range
                && (low.is_nan() || high.is_nan())
            {
                return Err(invalid(format!("{name} bounds must not be NaN")));
            }
        }
        let products = products::destinations(
            &names,
            &models,
            automatic,
            options.sigma.is_some(),
            options.multifit,
        );
        Ok(Self {
            source,
            original_coordinates: coordinates,
            options,
            selection,
            models,
            automatic,
            products,
        })
    }

    /// Names of the possible output products, in the order accepted by [Self::fit].
    pub fn destinations(&self) -> impl Iterator<Item = &str> {
        self.products.iter().map(|product| product.name.as_str())
    }

    /// Fit the selected profiles and write requested output products to staged paths.
    ///
    /// Returns the result record and its five fit count history messages.
    /// Some solution images are absent when no profile converges. Model, residual,
    /// and sigma products are filled in bounded image sections. The caller publishes
    /// any completed staged products at their requested destinations.
    ///
    /// # Errors
    /// Input reads, mask or sigma preparation, native metadata or output writes failed.
    pub fn fit(self, staged: &[Option<&Path>]) -> Result<ImageProfileFitResult, ImageError> {
        let axis = ProfileAxis::new(
            &self.selection,
            self.source.coordinates(),
            self.models.spectral_polynomial.is_some(),
        )?;
        let plane_mask = self.selection.selected_planes(self.options.planes)?;
        let mut reader = self.selection.reader(
            self.source,
            self.options.mask,
            self.options.stretch,
            self.destinations()
                .map(Path::new)
                .chain(self.options.other_artifact),
        )?;
        let sigma = self
            .options
            .sigma
            .map(|input| Sigma::new(input, self.source.shape(), self.selection.axis))
            .transpose()?;
        let ndim = self.source.ndim();
        let row_shape = if self.options.multifit {
            self.selection.row_shape.clone()
        } else {
            vec![1; ndim]
        };
        let nice = self.source.nice_cursor_shape();
        let tile_cursor = if self.options.multifit {
            products::bounded_tile_cursor(
                &self.selection.plan.shape,
                self.selection.axis,
                &nice,
                &self.selection.stride,
            )
        } else {
            vec![1; ndim]
        };
        let mut products = ProfileProducts::new(&self, staged, &tile_cursor)?;
        let mut results = ProfileResults::new(
            row_shape.clone(),
            &self.models,
            self.automatic,
            self.options.polynomial.is_some(),
            self.options.log_details,
        );
        let lanes = if self.options.multifit {
            self.selection.lanes
        } else {
            1
        };
        let use_previous =
            self.options.multifit && self.automatic == 0 && self.has_supplied_models();
        let mut previous = PreviousFits::new(&row_shape, lanes, &tile_cursor, use_previous);
        let cached_abscissa = if self.models.spectral_polynomial.is_some()
            && axis.is_independent_spectral()
            && lanes > 0
        {
            let length = self.selection.plan.shape[self.selection.axis];
            let world_pixel = self.world_pixel(&self.selection.position(0));
            let (x, divisor) = self.abscissa(&axis, &world_pixel, length)?;
            Some((Arc::<[f64]>::from(x), divisor))
        } else {
            None
        };
        let mut attempts = 0;
        let mut polynomials = BTreeMap::new();
        for tile in TraversalCursorIter::new(row_shape, tile_cursor, TraversalSpec::tiles()) {
            let tile = tile?;
            let tile_lanes: usize = tile.shape.iter().product();
            for inner_lane in 0..tile_lanes {
                let mut rem = inner_lane;
                let mut position = vec![0; ndim];
                for (ax, coordinate) in position.iter_mut().enumerate() {
                    let len = tile.shape[ax];
                    *coordinate = tile.position[ax] + rem % len;
                    rem /= len;
                }
                let flat_coord: usize = position
                    .iter()
                    .zip(&previous.axis_strides)
                    .map(|(&p, &s)| p * s)
                    .sum();
                let world_pixel = self.world_pixel(&position);
                let (data, weights) = self.read_fit_lane(&mut reader, sigma.as_ref(), &position)?;
                let outcome = self.fit_lane(
                    &axis,
                    &world_pixel,
                    &data,
                    weights.as_ref(),
                    &plane_mask,
                    previous.nearest(flat_coord, &position),
                    cached_abscissa.as_ref(),
                )?;
                if let Some(outcome) = &outcome {
                    attempts += 1;
                    if let Some(reports) = &mut results.profile_reports {
                        let source_position = world_pixel
                            .iter()
                            .enumerate()
                            .map(|(axis, &pixel)| {
                                (axis != self.selection.axis).then(|| {
                                    self.selection.plan.selection.start[axis] as f64
                                        + pixel * self.selection.stride[axis] as f64
                                })
                            })
                            .collect();
                        reports.push((
                            position.clone(),
                            ProfileReport {
                                position: source_position,
                                iterations: None,
                                lines: Vec::new(),
                                spectral: None,
                            },
                        ));
                    }
                    results.attempted[IxDyn(&position)] = outcome.attempted;
                    results.direction(&position, axis.direction(&world_pixel));
                    if let Some((curve, solution)) = &outcome.solution {
                        results.record_fit(
                            &position,
                            &world_pixel,
                            &axis,
                            curve,
                            solution,
                            outcome.valid,
                            outcome.divisor,
                        )?;
                        if outcome.valid
                            && self.options.log_details
                            && let Some(terms) = &curve.polynomial
                        {
                            let origin = axis.world(&world_pixel, 0.)?;
                            let increment = axis.signed_increment(&world_pixel)?;
                            let coefficients = &solution.values[terms.clone()];
                            let errors = &solution.errors[terms.clone()];
                            polynomials.insert(
                                position.clone(),
                                ProfilePolynomialFit::new(coefficients, errors, origin, increment),
                            );
                        }
                        if outcome.valid
                            && self.options.multifit
                            && self.automatic == 0
                            && self.has_supplied_models()
                        {
                            previous.push(flat_coord, &position, &solution.values);
                        }
                    }
                }
                products.write_spectrum(&position, self.selection.axis, &data, outcome.as_ref())?;
            }
        }
        let count = |flags: &casa_core::ArrayD<bool>| flags.iter().filter(|&&flag| flag).count();
        let succeeded = count(&results.succeeded);
        let converged = count(&results.converged);
        let valid = count(&results.valid);
        let summary = [
            format!("Number of profiles       = {lanes}"),
            format!("Number of fits attempted = {attempts}"),
            format!("Number succeeded         = {succeeded}"),
            format!("Number converged         = {converged}"),
            format!("Number valid             = {valid}"),
        ];
        let profile_reports = results.profile_reports.take().unwrap_or_default();
        let stokes = self.selection.stokes.clone();
        let multifit = self.options.multifit;
        let record = results.finish(&axis.unit, self.source.units(), axis.has_direction());
        products.finish(
            &self,
            staged,
            &record,
            converged > 0,
            sigma.as_ref(),
            &axis.unit,
        )?;
        Ok(ImageProfileFitResult {
            record,
            summary,
            polynomials,
            profile_reports,
            stokes,
            multifit,
        })
    }

    fn world_pixel(&self, position: &[usize]) -> Vec<f64> {
        position
            .iter()
            .enumerate()
            .map(|(axis, &pixel)| {
                if self.options.multifit || axis == self.selection.axis {
                    pixel as f64
                } else {
                    (self.selection.plan.shape[axis] - 1) as f64 * 0.5
                }
            })
            .collect()
    }

    fn read_fit_lane(
        &self,
        reader: &mut ProfileLaneReader<'_>,
        sigma: Option<&Sigma<'_>>,
        position: &[usize],
    ) -> Result<(Lane, Option<Lane>), ImageError> {
        if self.options.multifit {
            let data = reader.read(position)?;
            let weights = sigma
                .map(|sigma| sigma.lane(&self.selection, position))
                .transpose()?;
            return Ok((data, weights));
        }
        let data = reader.mean()?;
        let mean_sigma = sigma
            .map(|sigma| {
                if sigma.is_broadcast() {
                    let lane_pixel = self.selection.position(0);
                    let mut weights = sigma.lane(&self.selection, &lane_pixel)?;
                    for (valid, value) in weights.valid.iter_mut().zip(&mut weights.values) {
                        if !(*valid && *value > 0.) {
                            *valid = false;
                            *value = 0.;
                        }
                    }
                    weights.has_mask = weights.valid.iter().any(|&v| !v);
                    return Ok::<_, ImageError>(weights);
                }
                let mut mean = MeanLane::new(data.values.len());
                for lane in 0..self.selection.lanes {
                    let lane_pixel = self.selection.position(lane);
                    let mut weights = sigma.lane(&self.selection, &lane_pixel)?;
                    for (valid, &value) in weights.valid.iter_mut().zip(&weights.values) {
                        *valid &= value > 0.;
                    }
                    mean.add(&weights);
                }
                Ok::<_, ImageError>(mean.finish())
            })
            .transpose()?;
        Ok((data, mean_sigma))
    }

    fn has_supplied_models(&self) -> bool {
        !self.models.singlets.is_empty()
            || !self.models.multiplets.is_empty()
            || self.models.spectral_polynomial.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    fn fit_lane(
        &self,
        axis: &ProfileAxis<'_>,
        world_pixel: &[f64],
        data: &Lane,
        weights: Option<&Lane>,
        planes: &[bool],
        previous: Option<&[f64]>,
        cached_abscissa: Option<&(Arc<[f64]>, f64)>,
    ) -> Result<Option<FitLane>, ImageError> {
        if data.has_mask
            && data.valid.iter().filter(|&&valid| valid).count() < self.options.min_points
        {
            return Ok(None);
        }
        let (x, divisor): (Arc<[f64]>, f64) = match cached_abscissa {
            Some((cached, divisor)) => (Arc::clone(cached), *divisor),
            None => {
                let (vec_x, divisor) = self.abscissa(axis, world_pixel, data.values.len())?;
                (Arc::from(vec_x), divisor)
            }
        };
        let spectral_kind = self
            .models
            .spectral_polynomial
            .as_ref()
            .map(|poly| poly.kind);
        let logarithmic = matches!(spectral_kind, Some(SpectralPolynomial::LogTransformed));
        let power_log = matches!(spectral_kind, Some(SpectralPolynomial::PowerLog));
        let mut mask = vec![false; x.len()];
        let mut samples = Vec::with_capacity(x.len());
        for (index, &x) in x.iter().enumerate() {
            let y = f64::from(data.values[index]);
            let y = if logarithmic { y.ln() } else { y };
            let weight = weights.map_or(1., |sigma| {
                if sigma.valid[index] && sigma.values[index] > 0. {
                    f64::from(sigma.values[index]).powi(-2)
                } else {
                    0.
                }
            });
            mask[index] =
                data.valid[index] && x.is_finite() && (!power_log || x > 0.) && y.is_finite();
            if planes[index] && mask[index] && weight > 0. {
                samples.push(Sample { x, y, weight });
            }
        }

        let automatic = if self.automatic > 0 {
            let auto_included: Vec<bool> = mask
                .iter()
                .zip(planes)
                .map(|(&keep, &plane)| keep && plane)
                .collect();
            estimates::automatic(&data.values, &auto_included, self.automatic)
        } else {
            Vec::new()
        };
        let mut curve = Curve::new(&self.models, &automatic, self.options.polynomial);
        if let Some(near) = previous {
            curve.parameters.copy_from_slice(near);
        }
        let attempted = !curve.parameters.is_empty();
        let solution = attempted.then(|| solver::solve(&curve, &samples)).flatten();
        let valid = solution
            .as_ref()
            .is_some_and(|solution| self.accepts(&curve, solution, axis, world_pixel));
        Ok(Some(FitLane {
            x,
            divisor,
            mask,
            valid,
            attempted,
            logarithmic,
            solution: solution.map(|solution| (curve, solution)),
        }))
    }

    fn abscissa(
        &self,
        axis: &ProfileAxis<'_>,
        position: &[f64],
        length: usize,
    ) -> Result<(Vec<f64>, f64), ImageError> {
        let Some(law) = &self.models.spectral_polynomial else {
            return Ok(((0..length).map(|pixel| pixel as f64).collect(), 1.));
        };
        let mut x = (0..length)
            .map(|pixel| axis.native(position, pixel as f64).map(f64::abs))
            .collect::<Result<Vec<_>, _>>()?;
        let divisor = match &self.options.divisor {
            ProfileDivisor::Number(value) => *value,
            ProfileDivisor::Quantity(value) => {
                let unit = Unit::new(&axis.unit).map_err(|error| invalid(error.to_string()))?;
                value
                    .get_value_in(&unit)
                    .map_err(|error| invalid(error.to_string()))?
            }
            ProfileDivisor::Automatic => 0.,
        };
        let divisor = if divisor == 0. {
            automatic_divisor(&x)
        } else {
            divisor
        };
        if !divisor.is_finite() || divisor <= 0. {
            return Err(invalid("Abscissa divisor must be finite and positive"));
        }
        let log_x = matches!(law.kind, SpectralPolynomial::LogTransformed);
        for value in &mut x {
            *value /= divisor;
            if log_x {
                *value = value.ln();
            }
        }
        Ok((x, divisor))
    }

    fn accepts(
        &self,
        curve: &Curve,
        solution: &Solution,
        axis: &ProfileAxis<'_>,
        world_pixel: &[f64],
    ) -> bool {
        if !solution.converged
            || !solution
                .values
                .iter()
                .chain(&solution.errors)
                .all(|value| value.is_finite())
        {
            return false;
        }
        if !curve.lines.is_empty() && !axis.signed_increment(world_pixel).is_ok_and(f64::is_finite)
        {
            return false;
        }
        curve.lines.iter().all(|line| {
            let values = line.parameters(&solution.values);
            let errors = line.errors(&solution.errors);
            if !values.iter().chain(&errors).all(|value| value.is_finite())
                || !axis.world(world_pixel, values[1]).is_ok_and(f64::is_finite)
            {
                return false;
            }
            self.options
                .good_ranges
                .iter()
                .enumerate()
                .all(|(index, range)| {
                    let Some([low, high]) = *range else {
                        return true;
                    };
                    let value = if index == 2 {
                        values[index].abs()
                    } else {
                        values[index]
                    };
                    value >= low.min(high)
                        && value <= high.max(low)
                        && (index == 1 || value == 0. || (errors[index] / value).abs() <= 100.)
                })
        })
    }
}

impl ProfilePolynomialFit {
    fn new(coefficients: &[f64], errors: &[f64], origin: f64, increment: f64) -> Self {
        let pixel: Vec<_> = coefficients
            .iter()
            .zip(errors)
            .map(|(&value, &error)| [value, error])
            .collect();
        if coefficients.len() > 1 && (!increment.is_finite() || increment == 0.) {
            let mut world = vec![[f64::NAN; 2]; coefficients.len()];
            if let Some(&first) = pixel.first() {
                world[0] = first;
            }
            return Self { pixel, world };
        }
        let mut world = vec![[0_f64; 2]; coefficients.len()];
        // Substitute p = (x - origin) / increment and expand by the
        // binomial theorem. CASA reports marginal errors without covariance.
        let mut inverse_slope = 1.;
        for (order, &[coefficient, error]) in pixel.iter().enumerate() {
            let mut multiplier = inverse_slope;
            for index in (0..=order).rev() {
                world[index][0] += multiplier * coefficient;
                world[index][1] = world[index][1].hypot(multiplier * error);
                if index != 0 {
                    multiplier *= -origin * index as f64 / (order - index + 1) as f64;
                }
            }
            inverse_slope /= increment;
        }
        Self { pixel, world }
    }
}

struct FitLane {
    x: Arc<[f64]>,
    divisor: f64,
    mask: Vec<bool>,
    valid: bool,
    attempted: bool,
    logarithmic: bool,
    solution: Option<(Curve, Solution)>,
}

struct PreviousFits {
    ndim: usize,
    nparams: usize,
    row_shape: Vec<usize>,
    axis_strides: Vec<usize>,
    highest_axis: Option<usize>,
    tile_hi: usize,
    positions: Vec<usize>,
    values: Vec<f64>,
    slot_of_coord: Vec<u32>,
}

impl PreviousFits {
    fn new(row_shape: &[usize], lanes: usize, tile_cursor: &[usize], enabled: bool) -> Self {
        let mut stride = 1usize;
        let axis_strides: Vec<usize> = row_shape
            .iter()
            .map(|&len| {
                let current = stride;
                stride = stride.saturating_mul(len);
                current
            })
            .collect();
        let highest_axis = row_shape.iter().rposition(|&len| len > 1);
        let tile_hi = highest_axis.map_or(1, |hi| tile_cursor[hi].max(1));
        Self {
            ndim: row_shape.len(),
            nparams: 0,
            row_shape: row_shape.to_vec(),
            axis_strides,
            highest_axis,
            tile_hi,
            positions: Vec::new(),
            values: Vec::new(),
            slot_of_coord: if enabled {
                vec![u32::MAX; lanes]
            } else {
                Vec::new()
            },
        }
    }

    fn push(&mut self, flat_coord: usize, position: &[usize], values: &[f64]) {
        if self.nparams == 0 {
            self.nparams = values.len();
        }
        debug_assert_eq!(values.len(), self.nparams);
        let slot = (self.positions.len() / self.ndim) as u32;
        self.positions.extend_from_slice(position);
        self.values.extend_from_slice(values);
        self.slot_of_coord[flat_coord] = slot;
    }

    fn slot_values(&self, slot: u32) -> &[f64] {
        let idx = slot as usize;
        &self.values[idx * self.nparams..(idx + 1) * self.nparams]
    }

    fn nearest(&self, flat_coord: usize, target: &[usize]) -> Option<&[f64]> {
        if self.positions.is_empty() {
            return None;
        }
        let mut best_recent_slot = None;
        for (axis, &coordinate) in target[..self.ndim].iter().enumerate() {
            if self.row_shape[axis] <= 1 {
                continue;
            }
            if coordinate > 0 {
                let slot = self.slot_of_coord[flat_coord - self.axis_strides[axis]];
                if slot != u32::MAX && best_recent_slot.is_none_or(|best| slot > best) {
                    best_recent_slot = Some(slot);
                }
            }
            if coordinate + 1 < self.row_shape[axis] {
                let slot = self.slot_of_coord[flat_coord + self.axis_strides[axis]];
                if slot != u32::MAX && best_recent_slot.is_none_or(|best| slot > best) {
                    best_recent_slot = Some(slot);
                }
            }
        }
        if let Some(slot) = best_recent_slot {
            return Some(self.slot_values(slot));
        }
        let count = self.positions.len() / self.ndim;
        let mut best_slot = None;
        let mut best_dist = u128::MAX;
        for idx in (0..count).rev() {
            let pos = &self.positions[idx * self.ndim..(idx + 1) * self.ndim];
            if let Some(hi) = self.highest_axis {
                let cur_tile = target[hi] / self.tile_hi;
                let pos_tile = pos[hi] / self.tile_hi;
                if pos_tile < cur_tile {
                    let tile_end = (pos_tile + 1) * self.tile_hi - 1;
                    let outer = (target[hi].abs_diff(tile_end) as u128).pow(2);
                    if outer >= best_dist {
                        break;
                    }
                }
            }
            let distance = pos.iter().zip(target).fold(0_u128, |sum, (&left, &right)| {
                sum.saturating_add((left.abs_diff(right) as u128).pow(2))
            });
            if distance < best_dist {
                best_dist = distance;
                best_slot = Some(idx as u32);
                if distance <= 2 {
                    break;
                }
            }
        }
        best_slot.map(|slot| self.slot_values(slot))
    }
}

fn models(options: &mut ProfileFitOptions<'_>) -> Result<ProfileModels, ImageError> {
    let estimates = std::mem::take(&mut options.estimates);
    let mut singlets = PeakLists::from(estimates.singlets).singlets(estimates.functions)?;
    let multiplets = PeakLists::from(estimates.multiplets)
        .multiplets(estimates.multiplet_sizes, estimates.multiplet_ties)?;
    let spectral_polynomial = PolynomialEstimate::new(
        estimates.spectral_kind,
        estimates.spectral_values,
        estimates.spectral_fixed,
    )?;
    if let Some(path) = options.estimates_file {
        if !singlets.is_empty() || !multiplets.is_empty() || spectral_polynomial.is_some() {
            return Err(invalid(
                "Cannot specify both an estimates file and direct estimates",
            ));
        }
        singlets = estimates::read(path)?;
    }
    Ok(ProfileModels {
        singlets,
        multiplets,
        spectral_polynomial,
    })
}

fn invalid(message: impl Into<String>) -> ImageError {
    ImageError::CasaSelection(message.into())
}

#[cfg(test)]
mod tests {
    use std::f64::consts::LN_2;

    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::doppler::DopplerRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::{ArrayD, ArrayValue, Value};
    use casa_images::{Image, PagedImage};
    use ndarray::ShapeBuilder;

    use super::*;

    fn spectral_coords(spec: SpectralCoordinate) -> CoordinateSystem {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [0.0, 0.0],
        ));
        coords.add_coordinate(spec);
        coords
    }

    fn default_options<'a>() -> ProfileFitOptions<'a> {
        ProfileFitOptions {
            selection: ProfileRegion::default(),
            axis: -1,
            mask: None,
            stretch: false,
            multifit: true,
            min_points: 1,
            gaussians: 0,
            polynomial: None,
            estimates_file: None,
            estimates: ProfileEstimates::default(),
            good_ranges: [None, None, None],
            planes: &[],
            divisor: ProfileDivisor::Automatic,
            sigma: None,
            other_artifact: None,
            beam_record: None,
            log_details: false,
        }
    }

    #[test]
    fn ltp_divisor_one_and_plp_zero_frequency_channel() {
        let dir = tempfile::tempdir().unwrap();
        // GHz spectral axis (1.3..1.9 GHz) -> automatic_divisor == 1.0
        let ghz_path = dir.path().join("ghz.im");
        let spec_ghz =
            SpectralCoordinate::new(FrequencyRef::LSRK, 1.3, 0.03, 0.0, 1.42).with_unit("GHz");
        let coords_ghz = spectral_coords(spec_ghz);
        let mut img =
            PagedImage::<f32>::create(vec![1, 1, 21], coords_ghz.clone(), &ghz_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[1, 1, 21]).f(), |idx| {
            let f = 1.3 + idx[2] as f64 * 0.03;
            (7.5 * f.powf(-0.61)) as f32
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.save().unwrap();
        let mut opts = default_options();
        opts.estimates.spectral_kind = "ltp";
        opts.estimates.spectral_values = &[1.0, -0.5];
        let fit = ImageProfileFit::new(
            &img,
            coords_ghz.to_record(),
            opts,
            ProfileOutputNames::default(),
        )
        .unwrap();
        let out = fit.fit(&[]).unwrap();
        let Some(Value::Record(ltp)) = out.record.get("ltp") else {
            panic!("missing ltp record");
        };
        let Some(Value::Array(ArrayValue::Float64(sol))) = ltp.get("solution") else {
            panic!("missing ltp solution");
        };
        assert!((sol[[0, 0, 0, 0]] - 7.5_f64.ln()).abs() < 1e-5);
        assert!((sol[[0, 0, 0, 1]] + 0.61).abs() < 1e-5);

        // Hz spectral axis with channel 0 at 0.0 Hz under plp: channel 0 must be masked cleanly.
        let zero_path = dir.path().join("zero_freq.im");
        let mod_path = dir.path().join("zero_mod.im");
        let spec_zero = SpectralCoordinate::new(FrequencyRef::LSRK, 0.0, 1e8, 0.0, 0.0);
        let coords_zero = spectral_coords(spec_zero);
        let mut img_z =
            PagedImage::<f32>::create(vec![1, 1, 11], coords_zero.clone(), &zero_path).unwrap();
        let data_z = ArrayD::from_shape_fn(IxDyn(&[1, 1, 11]).f(), |idx| {
            if idx[2] == 0 {
                5.0_f32
            } else {
                let x = idx[2] as f64;
                (4.0 * x.powf(-0.7)) as f32
            }
        });
        img_z.put_slice(&data_z, &[0, 0, 0]).unwrap();
        img_z.save().unwrap();
        let mut opts_z = default_options();
        opts_z.estimates.spectral_kind = "plp";
        opts_z.estimates.spectral_values = &[4.0, -0.5];
        opts_z.divisor = ProfileDivisor::Number(1e8);
        let mod_name = mod_path.to_string_lossy().into_owned();
        let names = ProfileOutputNames {
            spectra: [&mod_name, ""],
            ..Default::default()
        };
        let fit_z = ImageProfileFit::new(&img_z, coords_zero.to_record(), opts_z, names).unwrap();
        let out_z = fit_z.fit(&[Some(&mod_path)]).unwrap();
        let Some(Value::Array(ArrayValue::Bool(valid_z))) = out_z.record.get("valid") else {
            panic!("missing valid");
        };
        assert!(valid_z[[0, 0, 0]]);
        let mod_img = Image::open(&mod_path).unwrap();
        let mod_mask = mod_img.get_mask().unwrap().expect("channel 0 masked");
        assert!(!mod_mask[[0, 0, 0]]);
        assert!(mod_mask[[0, 0, 1]]);
    }

    #[test]
    fn integral_empty_bunit_and_tiled_multifit_outsigma() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("tiled.im");
        let mod_path = dir.path().join("tiled.mod");
        let int_path = dir.path().join("tiled.int_0");
        let sig_path = dir.path().join("tiled.sig");
        let coords = spectral_coords(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1e6,
            0.0,
            1.420405751786e9,
        ));
        let mut img = PagedImage::<f32>::create_with_tile_shape(
            vec![5, 4, 21],
            vec![2, 3, 21],
            coords.clone(),
            &src_path,
        )
        .unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[5, 4, 21]).f(), |idx| {
            let amp = (idx[0] + idx[1] + 2) as f64;
            let z = (idx[2] as f64 - 10.0) / 4.0;
            (amp * (-4.0 * LN_2 * z * z).exp()) as f32
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.set_units("").unwrap();
        img.save().unwrap();

        let sigma_arr = ArrayD::from_shape_fn(IxDyn(&[21]), |idx| {
            if idx[0] == 0 { f32::INFINITY } else { 2.0_f32 }
        });
        let mut opts = default_options();
        opts.estimates.singlets = ProfilePeaks {
            amplitudes: &[3.0],
            centers: &[10.0],
            widths: &[4.0],
            fixed: &[],
        };
        opts.sigma = Some(ProfileSigma::Values(&sigma_arr));
        let mod_str = mod_path.to_string_lossy().into_owned();
        let int_prefix = dir.path().join("tiled.int").to_string_lossy().into_owned();
        let sig_str = sig_path.to_string_lossy().into_owned();
        let names = ProfileOutputNames {
            spectra: [&mod_str, ""],
            lines: ["", "", "", "", "", "", &int_prefix, ""],
            coefficients: ["", ""],
            sigma: &sig_str,
        };
        let fit = ImageProfileFit::new(&img, coords.to_record(), opts, names).unwrap();
        let out = fit
            .fit(&[Some(&mod_path), Some(&int_path), Some(&sig_path)])
            .unwrap();
        let Some(Value::Array(ArrayValue::Bool(valid))) = out.record.get("valid") else {
            panic!("missing valid");
        };
        assert!(valid.iter().all(|&v| v));

        let int_img = Image::open(&int_path).unwrap();
        assert_eq!(int_img.units(), "km/s");

        let mod_img = Image::open(&mod_path).unwrap().get().unwrap();
        for x in 0..5 {
            for y in 0..4 {
                assert!(
                    (mod_img[[x, y, 10]] - (x + y + 2) as f32).abs() < 1e-3,
                    "pixel [{x},{y}] corrupted: {}",
                    mod_img[[x, y, 10]]
                );
            }
        }
        let sig_img = Image::open(&sig_path).unwrap();
        let sig_vals = sig_img.get().unwrap();
        let sig_mask = sig_img.get_mask().unwrap().expect("inf sigma masked");
        assert!(!sig_mask[[4, 3, 0]]);
        assert!(sig_mask[[4, 3, 1]]);
        assert_eq!(sig_vals[[4, 3, 1]], 1.0);
    }

    #[test]
    fn optical_zero_freq_rejects_single_pixel_and_guards_good_ranges_and_auto_mask() {
        let dir = tempfile::tempdir().unwrap();
        let opt_path = dir.path().join("opt.im");
        let spec_opt = SpectralCoordinate::new(FrequencyRef::LSRK, 1e8, 1e7, 0.0, 1.42e9)
            .with_velocity_convention(DopplerRef::Z);
        let coords_opt = spectral_coords(spec_opt);
        let mut img =
            PagedImage::<f32>::create(vec![2, 1, 21], coords_opt.clone(), &opt_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 1, 21]).f(), |idx| {
            let center = if idx[0] == 0 { 10.0 } else { -10.0 };
            let z = (idx[2] as f64 - center) / 4.0;
            (5.0 * (-4.0 * LN_2 * z * z).exp()) as f32
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.save().unwrap();

        // NaN goodamprange must be rejected upfront.
        let mut bad_range = default_options();
        bad_range.polynomial = Some(0);
        bad_range.good_ranges[0] = Some([f64::NAN, 10.0]);
        assert!(
            ImageProfileFit::new(
                &img,
                coords_opt.to_record(),
                bad_range,
                ProfileOutputNames::default(),
            )
            .is_err()
        );

        // Pixel 1 has fixed center=-10 -> freq=0 Hz -> optical Doppler Err; fit must converge
        // and be rejected as invalid rather than aborting the whole multifit cube.
        let mut opts = default_options();
        let pfix = ["c".to_owned()];
        opts.estimates.singlets = ProfilePeaks {
            amplitudes: &[5.0],
            centers: &[-10.0],
            widths: &[4.0],
            fixed: &pfix,
        };
        let fit = ImageProfileFit::new(
            &img,
            coords_opt.to_record(),
            opts,
            ProfileOutputNames::default(),
        )
        .unwrap();
        let out = fit.fit(&[]).unwrap();
        let Some(Value::Array(ArrayValue::Bool(converged))) = out.record.get("converged") else {
            panic!("missing converged");
        };
        let Some(Value::Array(ArrayValue::Bool(valid))) = out.record.get("valid") else {
            panic!("missing valid");
        };
        assert!(converged[[1, 0, 0]]);
        assert!(!valid[[0, 0, 0]] && !valid[[1, 0, 0]]);

        // Zero-increment polynomial conversion does not divide by zero.
        let poly = ProfilePolynomialFit::new(&[2.0, 3.0], &[0.1, 0.2], 100.0, 0.0);
        assert_eq!(poly.world[0], [2.0, 0.1]);
        assert!(poly.world[1][0].is_nan());

        // End-to-end automatic seeding recovers Gaussian despite masked spike + masked NaN,
        // and !multifit broadcast sigma with +Inf matches weighted mean.
        let auto_path = dir.path().join("auto.im");
        let coords_auto = spectral_coords(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1e6,
            0.0,
            1.420405751786e9,
        ));
        let mut img_a =
            PagedImage::<f32>::create(vec![2, 1, 31], coords_auto.clone(), &auto_path).unwrap();
        let mut data_a = ArrayD::from_shape_fn(IxDyn(&[2, 1, 31]).f(), |idx| {
            let z = (idx[2] as f64 - 15.0) / 4.0;
            (10.0 + 5.0 * (-4.0 * LN_2 * z * z).exp()) as f32
        });
        let mut mask_a = ArrayD::from_elem(IxDyn(&[2, 1, 31]).f(), true);
        for x in 0..2 {
            data_a[[x, 0, 8]] = 1e6;
            mask_a[[x, 0, 8]] = false;
            data_a[[x, 0, 14]] = f32::NAN;
            mask_a[[x, 0, 14]] = false;
        }
        img_a.put_slice(&data_a, &[0, 0, 0]).unwrap();
        img_a.put_mask("mask0", &mask_a).unwrap();
        img_a.set_default_mask("mask0").unwrap();
        img_a.save().unwrap();
        let mut sig_vec = vec![1.0_f32; 31];
        sig_vec[0] = f32::INFINITY;
        let sig_arr = ArrayD::from_shape_vec(IxDyn(&[31]), sig_vec).unwrap();
        let mut opts_a = default_options();
        opts_a.multifit = false;
        opts_a.gaussians = 1;
        opts_a.polynomial = Some(0);
        opts_a.sigma = Some(ProfileSigma::Values(&sig_arr));
        let fit_a = ImageProfileFit::new(
            &img_a,
            coords_auto.to_record(),
            opts_a,
            ProfileOutputNames::default(),
        )
        .unwrap();
        let out_a = fit_a.fit(&[]).unwrap();
        let Some(Value::Record(gs)) = out_a.record.get("gs") else {
            panic!("missing gs");
        };
        let Some(Value::Array(ArrayValue::Float64(amp))) = gs.get("amp") else {
            panic!("missing amp");
        };
        assert!(
            (amp[[0, 0, 0, 0]] - 5.0).abs() < 1e-3,
            "amp={}",
            amp[[0, 0, 0, 0]]
        );

        // fit_gaussian_profile rejects zero width / non-finite input safely.
        assert!(
            fit_gaussian_profile([(0.0, 1.0), (1.0, 5.0), (2.0, 1.0)], [5.0, 1.0, 0.0], None)
                .is_none()
        );
        assert!(
            fit_gaussian_profile(
                [(0.0, f64::NAN), (1.0, 5.0), (2.0, 1.0)],
                [5.0, 1.0, 2.0],
                None
            )
            .is_none()
        );
    }
}
