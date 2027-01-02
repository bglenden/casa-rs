// SPDX-License-Identifier: LGPL-3.0-or-later

mod deconvolution;
mod estimate_seed;
mod estimates;
mod model;
mod planes;
mod products;
mod record;
mod samples;
mod summary;
mod uncertainty;

use std::path::Path;

use casa_components::ComponentList;
use casa_coordinates::{Coordinate, CoordinateModel, CoordinateType};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::quanta::{Quantity, Unit, UnitVal};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};

use crate::analysis::lel_mask::PreparedMask;
use casa_images::{ImageBeamSet, ImageError, ImageInterface, ImagePixel};

use self::estimates::Estimates;
use self::model::{FitComponent, FitGeometry};
use self::planes::{FitPlane, FitSelection};
use self::record::quantity;
use self::samples::{FitStatistics, IntensityRange};
use self::summary::{SummaryRow, format_summary};
use self::uncertainty::Noise;
use super::SubimageRegion;
use super::decompose::{SkyFit, evaluate_sky, fit_sky};
use super::findsources::components::SkyPlane;
use super::read_window::PixelSections;

/// A Float or Double input that CASA's component fitter reads as Float.
pub trait ComponentFitPixel: ImagePixel {
    /// Convert a stored sample to the Float fitting grid.
    fn fitting_value(self) -> f32;
}

impl ComponentFitPixel for f32 {
    fn fitting_value(self) -> f32 {
        self
    }
}

impl ComponentFitPixel for f64 {
    fn fitting_value(self) -> f32 {
        self as f32
    }
}

/// A noise or RMS parameter expressed in the image's units or as a quantity.
pub enum ComponentFitQuantity<'a> {
    /// RMS in input brightness units, or noise correlation width in pixels.
    Numeric(f64),
    /// RMS in a brightness unit, or the noise correlation angle.
    Quantity(&'a Quantity),
}

/// Selection, initial estimates and noise settings for Gaussian component fitting.
pub struct FitComponentsOptions<'a> {
    /// Optional pixel bounding box.
    pub pixel_box: Option<&'a str>,
    /// Optional image region.
    pub region: Option<SubimageRegion<'a>>,
    /// Optional contiguous channel range.
    pub channels: Option<&'a str>,
    /// Optional Stokes plane.
    pub stokes: Option<&'a str>,
    /// Optional Boolean image expression.
    pub mask: Option<&'a str>,
    /// Output artifact paths protected against aliasing the fitted mask.
    pub destinations: &'a [&'a Path],
    /// Broadcast a compatible singleton-axis expression mask.
    pub stretch: bool,
    /// Pixel values admitted to the fit.
    pub include_pixels: &'a [f64],
    /// Pixel values excluded from the fit.
    pub exclude_pixels: &'a [f64],
    /// Optional initial elliptical component estimates and fixed parameters.
    pub estimates: Option<&'a Path>,
    /// Initial constant level and whether to hold it fixed.
    pub zero_level: Option<(f64, bool)>,
    /// Restoring beams visible to the caller, if different from storage metadata.
    pub beams: Option<&'a ImageBeamSet>,
    /// Override the residual RMS in the uncertainty calculation.
    pub rms: Option<ComponentFitQuantity<'a>>,
    /// Collect per-plane statistics for the optional text report.
    pub report_log: bool,
    /// Correlation width for the uncertainty calculation.
    pub noise_fwhm: Option<ComponentFitQuantity<'a>>,
}

struct ModelPlane {
    channel: usize,
    model: Option<SkyFit>,
    statistics: Option<FitStatistics>,
}

/// Fitted Gaussian components, their public records and model planes.
pub struct ImageComponentFit {
    /// Convolved components in channel order, suitable for native persistence.
    pub components: ComponentList,
    /// CASA result record including convergence and optional zero-level estimates.
    pub record: RecordValue,
    selection: FitSelection,
    planes: Vec<ModelPlane>,
    summary: Vec<SummaryRow>,
    direction_frame: String,
    brightness: String,
    spectral: bool,
    correlated: bool,
    input_estimates: String,
}

impl ImageComponentFit {
    /// Fitted component estimates from the last converged plane, in the
    /// original input pixel grid.
    pub fn estimates_text(&self) -> String {
        use casa_core::quanta::casacore::stream_double;
        use std::fmt::Write;

        let Some(last) = self.summary.last() else {
            return String::new();
        };
        let mut output = String::new();
        let Value::Record(components) = self.record.get("results").expect("fit results") else {
            unreachable!("fit result component list")
        };
        for (index, row) in self
            .summary
            .iter()
            .enumerate()
            .filter(|(_, row)| row.channel == last.channel)
        {
            let name = format!("component{index}");
            let Some(Value::Record(record)) = components.get(&name) else {
                continue;
            };
            let Some(Value::Array(ArrayValue::Float64(pixel))) = record.get("pixelcoords") else {
                continue;
            };
            let (Some(&x), Some(&y)) = (
                pixel.get(ndarray::IxDyn(&[0])),
                pixel.get(ndarray::IxDyn(&[1])),
            ) else {
                continue;
            };
            let [major, minor, angle, ..] = row.convolved;
            let _ = writeln!(
                output,
                "{}, {}, {}, {} arcsec, {} arcsec, {} deg",
                stream_double(row.peak[0]),
                stream_double(x),
                stream_double(y),
                stream_double(major.to_degrees() * 3600.),
                stream_double(minor.to_degrees() * 3600.),
                stream_double(angle.to_degrees())
            );
        }
        output
    }

    /// A fit report with the estimates, fitted measurements and convergence.
    pub fn log_text(&self) -> String {
        use std::fmt::Write;

        let mut text = String::new();
        if !self.input_estimates.is_empty() {
            text.push_str("Estimates file contents\n");
            text.push_str(&self.input_estimates);
            text.push('\n');
        }
        let zero_level = self.record.get("zerooff").is_some();
        for plane in &self.planes {
            let _ = writeln!(
                text,
                "*** Details of fit for channel number {}",
                plane.channel
            );
            if let Some(statistics) = &plane.statistics {
                let _ = writeln!(text, "Number of pixels used in fit: {}", statistics.used);
                let _ = writeln!(
                    text,
                    "Input and residual image statistics (to be used as a rough guide only as to goodness of fit)"
                );
                for (name, stats) in [
                    ("input", &statistics.input),
                    ("residual", &statistics.residual),
                ] {
                    let _ = writeln!(
                        text,
                        "       --- Standard deviation of {name} image: {} {}",
                        stats.sigma(),
                        self.brightness
                    );
                    let _ = writeln!(
                        text,
                        "       --- RMS of {name} image: {} {}",
                        stats.rms(),
                        self.brightness
                    );
                }
            }
            if let Some(model) = &plane.model {
                if zero_level {
                    let _ = writeln!(
                        text,
                        "Zero level offset fit: {} +/- {} {}",
                        model.offset, model.offset_error, self.brightness
                    );
                }
            } else {
                let _ = writeln!(text, "Fit did not converge");
            }
        }
        text.push_str(&self.summary_text());
        text
    }

    /// CASA's text summary for the fitted components.
    pub fn summary_text(&self) -> String {
        let Some(first) = self.components.get(0) else {
            return String::new();
        };
        let stokes = if self.selection.region.stokes_axis.is_some() {
            self.selection.stokes.name()
        } else {
            ""
        };
        format_summary(
            self.summary.iter().copied(),
            &self.direction_frame,
            stokes,
            first.flux().unit().name(),
            &self.brightness,
            self.correlated,
            self.spectral,
        )
    }
}

/// Fit Gaussian components on one polarization and a contiguous channel range.
///
/// Fits use all valid pixels admitted by the pixel selection. If no estimate
/// file is used, CASA estimates one elliptical component independently for
/// each channel. An optional constant offset follows the fit between planes.
///
/// # Errors
/// Returns an error for invalid selectors, estimates, units or failed image reads.
pub fn fit_image_components<T: ComponentFitPixel>(
    image: &dyn ImageInterface<T>,
    options: FitComponentsOptions<'_>,
) -> Result<ImageComponentFit, ImageError> {
    if options
        .zero_level
        .is_some_and(|(offset, _)| !offset.is_finite())
    {
        return Err(ImageError::CasaSelection(
            "Zero-level offset must be finite".into(),
        ));
    }
    let selection = FitSelection::resolve(
        image,
        options.pixel_box,
        options.region,
        options.channels,
        options.stokes,
    )?;
    let range = IntensityRange::new(options.include_pixels, options.exclude_pixels)?;
    let image_info = image.image_info()?;
    let beams = options.beams.unwrap_or(&image_info.beam_set);
    let sky_coordinate = image
        .coordinates()
        .find_coordinate(CoordinateType::Direction)
        .expect("direction plane resolved");
    let CoordinateModel::Direction(direction) = image.coordinates().coordinate(sky_coordinate)
    else {
        unreachable!("direction coordinate selected by type")
    };
    let spectral = image
        .coordinates()
        .find_coordinate(CoordinateType::Spectral)
        .and_then(|index| match image.coordinates().coordinate(index) {
            CoordinateModel::Spectral(spectral) => Some(spectral),
            _ => None,
        });
    let brightness = fit_brightness(image.units());
    let increments = direction.increment();
    let pixel_width = increments[0].abs();
    if !pixel_width.is_finite() || pixel_width <= 0. {
        return Err(ImageError::InvalidMetadata(
            "Direction coordinate increment must be finite and nonzero".into(),
        ));
    }
    let pixel_per_arcsec: Vec<_> = increments
        .iter()
        .map(|increment| (std::f64::consts::PI / (180. * 3600.) / increment).abs())
        .collect();
    let rms = noise_value(options.rms, brightness, 1.)?.filter(|value| *value > 0.);
    let noise_width = noise_value(options.noise_fwhm, "rad", pixel_width)?;
    let input_estimates = options.estimates.map(Estimates::read).transpose()?;
    let seeds = input_estimates
        .as_ref()
        .map(|estimates| resolve_seeds(estimates, direction, &selection))
        .transpose()?;
    let mask = match PreparedMask::new_for_outputs(
        options.mask,
        image.shape(),
        image.coordinates(),
        options.stretch,
        options.destinations.iter().copied(),
    ) {
        Ok(mask) => mask,
        Err(err) if !options.stretch && err.to_string().contains("should not be extended") => {
            let mut progress = FitProgress::default();
            for &channel in &selection.channels {
                progress.planes.push(ModelPlane {
                    channel,
                    model: None,
                    statistics: None,
                });
            }
            return Ok(progress.finish(
                selection,
                pixel_per_arcsec,
                options.zero_level.is_some(),
                direction.conversion_direction_ref().as_str(),
                brightness,
                spectral.is_some(),
                !beams.is_empty(),
                input_estimates.map_or_else(String::new, |estimates| estimates.text),
            ));
        }
        Err(err) => return Err(err),
    };
    let reader = PixelSections {
        image,
        selection: &selection.region,
        mask,
    };
    let mut progress = FitProgress::default();
    let mut zero_level = options.zero_level;
    for &channel in &selection.channels {
        if !selection.can_fit_plane {
            progress.planes.push(ModelPlane {
                channel,
                model: None,
                statistics: None,
            });
            continue;
        }
        let data = selection.read(&reader, channel, T::fitting_value)?;
        let mut fit = fit_sky(
            data.selected_samples(&range),
            data.shape,
            seeds
                .as_ref()
                .map(|(params, fixed)| (params.as_slice(), fixed.as_slice())),
            zero_level,
        );
        if let Some(model) = &fit {
            let beam = plane_beam(beams, channel, selection.stokes_pixel)?;
            let frequency = spectral
                .map(|spectral| {
                    spectral
                        .world_frequency_hz(channel as f64)
                        .map(|hz| MFrequency::new(hz, spectral.world_frequency_ref()))
                })
                .transpose()?
                .unwrap_or_else(|| MFrequency::new(1e9, FrequencyRef::LSRK));
            let geometry = FitGeometry {
                sky: SkyPlane {
                    direction,
                    sky_order: [0, 1],
                    brightness,
                    beam,
                },
                selection: &selection,
                channel,
                frequency,
            };
            let correlation = match noise_width {
                Some(width) => (width >= pixel_width).then_some(width),
                None => beam.map(|beam| (beam.major * beam.minor).sqrt()),
            };
            let noise = Noise {
                rms: rms
                    .unwrap_or_else(|| data.selected_rms(|position| fit_value(model, position))),
                pixel_width,
                correlation,
            };
            let records = export_plane(
                &geometry,
                &data,
                model,
                &noise,
                seeds.as_ref().map(|(_, fixed)| fixed.as_slice()),
            );
            if let Ok(records) = records {
                progress.extend(records)?;
                if let Some(level) = &mut zero_level {
                    level.0 = model.offset;
                }
            } else {
                fit = None;
            }
        }
        let statistics = if options.report_log {
            fit.as_ref()
                .map(|model| data.statistics(&range, |position| fit_value(model, position)))
        } else {
            None
        };
        progress.planes.push(ModelPlane {
            channel,
            model: fit,
            statistics,
        });
    }
    Ok(progress.finish(
        selection,
        pixel_per_arcsec,
        options.zero_level.is_some(),
        direction.conversion_direction_ref().as_str(),
        brightness,
        spectral.is_some(),
        !beams.is_empty(),
        input_estimates.map_or_else(String::new, |estimates| estimates.text),
    ))
}

type ResolvedSeeds = (Vec<[f64; 9]>, Vec<[bool; 6]>);

fn resolve_seeds(
    estimates: &Estimates,
    direction: &casa_coordinates::DirectionCoordinate,
    selection: &FitSelection,
) -> Result<ResolvedSeeds, ImageError> {
    let transposed = selection.sky_axes[0] > selection.sky_axes[1];
    let lower = selection
        .sky_axes
        .map(|axis| selection.region.start[axis] as f64);
    let stride = selection.sky_stride.map(|step| step as f64);
    let parameters = estimates
        .components
        .iter()
        .map(|estimate| estimate.parameters(direction, lower, stride, transposed))
        .collect::<Result<Vec<_>, _>>()?;
    let fixed = estimates
        .components
        .iter()
        .map(|estimate| {
            let mut flags = estimate.fixed;
            if transposed {
                flags.swap(1, 2);
            }
            flags
        })
        .collect();
    Ok((parameters, fixed))
}

fn plane_beam(
    beams: &ImageBeamSet,
    channel: usize,
    stokes: usize,
) -> Result<Option<casa_images::GaussianBeam>, ImageError> {
    if beams.is_empty() {
        return Ok(None);
    }
    if (beams.n_channels() > 1 && channel >= beams.n_channels())
        || (beams.n_stokes() > 1 && stokes >= beams.n_stokes())
    {
        return Err(ImageError::InvalidMetadata(format!(
            "Beam set shape [{}, {}] does not cover channel {channel}, stokes {stokes}",
            beams.n_channels(),
            beams.n_stokes()
        )));
    }
    let beam = *beams.beam(channel, stokes);
    Ok((!beam.is_null()
        && beam.major.is_finite()
        && beam.minor.is_finite()
        && beam.position_angle.is_finite())
    .then_some(beam))
}

fn export_plane(
    geometry: &FitGeometry<'_>,
    data: &FitPlane,
    model: &SkyFit,
    noise: &Noise,
    fixed: Option<&[[bool; 6]]>,
) -> Result<Vec<FitComponent>, ImageError> {
    model
        .gaussians
        .iter()
        .enumerate()
        .map(|(i, parameters)| {
            geometry.component(
                data,
                parameters,
                fixed.map_or([false; 6], |fixed| fixed[i]),
                noise,
            )
        })
        .collect()
}

fn fit_value(fit: &SkyFit, position: [f64; 2]) -> f64 {
    fit.gaussians
        .iter()
        .map(|gaussian| evaluate_sky(gaussian, position))
        .sum::<f64>()
        + fit.offset
}

#[derive(Default)]
struct FitProgress {
    convolved: RecordValue,
    deconvolved: RecordValue,
    deconvolved_count: usize,
    components: ComponentList,
    planes: Vec<ModelPlane>,
    summary: Vec<SummaryRow>,
}

impl FitProgress {
    fn extend(&mut self, components: Vec<FitComponent>) -> Result<(), ImageError> {
        for component in components {
            let name = format!("component{}", self.components.len());
            self.convolved.upsert(
                &name,
                Value::Record(component.measurement.record(&component.shape, false)?),
            );
            if let Some(shape) = &component.deconvolved {
                self.deconvolved.upsert(
                    &name,
                    Value::Record(component.measurement.record(shape, true)?),
                );
                self.deconvolved_count += 1;
            }
            self.components.push(component.shape);
            self.summary.push(component.summary);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        mut self,
        selection: FitSelection,
        pixel_per_arcsec: Vec<f64>,
        use_zero_level: bool,
        frame: &str,
        brightness: &str,
        spectral: bool,
        correlated: bool,
        input_estimates: String,
    ) -> ImageComponentFit {
        let mut record = RecordValue::default();
        let count = Value::Scalar(ScalarValue::Int32(self.components.len() as i32));
        self.convolved.upsert("nelements", count);
        record.upsert("results", Value::Record(self.convolved));
        if self.deconvolved_count > 0 {
            self.deconvolved.upsert(
                "nelements",
                Value::Scalar(ScalarValue::Int32(self.deconvolved_count as i32)),
            );
            record.upsert("deconvolved", Value::Record(self.deconvolved));
        }
        let converged: Vec<_> = self
            .planes
            .iter()
            .map(|plane| plane.model.is_some())
            .collect();
        record.upsert(
            "converged",
            Value::Array(ArrayValue::from_bool_vec(converged)),
        );
        record.upsert(
            "pixelsperarcsec",
            Value::Array(ArrayValue::from_f64_vec(pixel_per_arcsec)),
        );
        if use_zero_level {
            for (name, values) in [
                (
                    "zerooff",
                    self.planes
                        .iter()
                        .map(|plane| plane.model.as_ref().map_or(f64::NAN, |model| model.offset))
                        .collect(),
                ),
                (
                    "zeroofferr",
                    self.planes
                        .iter()
                        .map(|plane| {
                            plane
                                .model
                                .as_ref()
                                .map_or(f64::NAN, |model| model.offset_error)
                        })
                        .collect(),
                ),
            ] {
                let mut measurement = quantity(0., brightness);
                measurement.upsert("value", Value::Array(ArrayValue::from_f64_vec(values)));
                record.upsert(name, Value::Record(measurement));
            }
        }
        ImageComponentFit {
            components: self.components,
            record,
            selection,
            planes: self.planes,
            summary: self.summary,
            direction_frame: frame.to_owned(),
            brightness: brightness.to_owned(),
            spectral,
            correlated,
            input_estimates,
        }
    }
}

fn fit_brightness(brightness: &str) -> &str {
    let rad2 = Unit::new("rad2").expect("standard unit");
    let local = [("pixel", *rad2.val()), ("beam", *rad2.val())];
    let conformant = Unit::with_local_definitions(brightness, &local).is_ok_and(|unit| {
        ["Jy/rad2", "Jy.m/s/rad2", "K"]
            .iter()
            .any(|name| unit.conformant(&Unit::new(name).expect("standard brightness unit")))
    });
    if conformant { brightness } else { "Jy/pixel" }
}

fn noise_value(
    input: Option<ComponentFitQuantity<'_>>,
    unit: &str,
    numeric_scale: f64,
) -> Result<Option<f64>, ImageError> {
    let Some(input) = input else { return Ok(None) };
    let converted = match input {
        ComponentFitQuantity::Numeric(value) => {
            if !value.is_finite() {
                return Err(ImageError::CasaSelection(
                    "Noise parameter must be finite".into(),
                ));
            }
            Some(value * numeric_scale)
        }
        ComponentFitQuantity::Quantity(quantity) => {
            if !quantity.value().is_finite() {
                return Err(ImageError::CasaSelection(
                    "Noise parameter must be finite".into(),
                ));
            }
            if unit != "rad" && quantity.value() <= 0. {
                None
            } else if unit != "rad" && quantity.unit().name().is_empty() {
                Some(quantity.value())
            } else {
                let local = [("pixel", UnitVal::NODIM), ("beam", UnitVal::NODIM)];
                let unit = Unit::with_local_definitions(unit, &local)
                    .map_err(|error| ImageError::CasaSelection(error.to_string()))?;
                let source = Unit::with_local_definitions(quantity.unit().name(), &local)
                    .map_err(|error| ImageError::CasaSelection(error.to_string()))?;
                let value = Quantity::with_unit(quantity.value(), source)
                    .get_value_in(&unit)
                    .map_err(|error| ImageError::CasaSelection(error.to_string()))?;
                Some(value)
            }
        }
    };
    if converted.is_some_and(|value| !value.is_finite()) {
        return Err(ImageError::CasaSelection(
            "Noise parameter must be finite".into(),
        ));
    }
    Ok(converted)
}

#[cfg(test)]
mod tests {
    use super::summary::{SummaryRow, format_summary};
    use casa_core::{ArrayValue, Value};

    #[test]
    fn summary_wraps_right_ascension_into_signed_degrees() {
        let text = format_summary(
            [SummaryRow {
                channel: 0,
                flux: [10.0, 0.5],
                peak: [1.0, 0.05],
                direction: [359.5_f64.to_radians(), -0.5_f64.to_radians()],
                direction_errors: [1e-5, 1e-5],
                convolved: [1e-3, 5e-4, 0.5, 1e-5, 1e-5, 0.01],
                deconvolved: [0.0; 6],
                frequency_hz: 1.415e9,
            }],
            "J2000",
            "I",
            "Jy",
            "Jy/pixel",
            false,
            true,
        );
        assert!(
            text.contains("-5.000000000e-01"),
            "unexpected summary:\n{text}"
        );
        assert!(!text.contains("3.595"), "summary did not wrap RA:\n{text}");
    }

    #[test]
    fn stretch_false_mask_shape_mismatch_returns_unconverged() {
        use casa_coordinates::{
            CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
        };
        use casa_core::measures::direction::DirectionRef;
        use casa_core::measures::frequency::FrequencyRef;
        use casa_images::PagedImage;
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("cube.im");
        let mask_path = dir.path().join("mask.im");

        let mut coords = CoordinateSystem::new();
        let arcsec = std::f64::consts::PI / 648_000.0;
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, arcsec],
            [8.0, 8.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));

        let mut cube =
            PagedImage::<f32>::create(vec![16, 16, 3], coords.clone(), &img_path).unwrap();
        cube.put_slice(
            &ArrayD::from_elem(IxDyn(&[16, 16, 3]).f(), 1.0_f32),
            &[0, 0, 0],
        )
        .unwrap();
        cube.set_units("Jy/pixel").unwrap();
        cube.save().unwrap();

        let mut mask_img = PagedImage::<f32>::create(vec![16, 16, 1], coords, &mask_path).unwrap();
        mask_img
            .put_slice(
                &ArrayD::from_elem(IxDyn(&[16, 16, 1]).f(), 1.0_f32),
                &[0, 0, 0],
            )
            .unwrap();
        mask_img.save().unwrap();

        let expr = format!("\"{}\">0", mask_path.display());
        let fit = super::fit_image_components(
            &cube,
            super::FitComponentsOptions {
                pixel_box: None,
                region: None,
                channels: None,
                stokes: None,
                mask: Some(&expr),
                destinations: &[],
                stretch: false,
                include_pixels: &[-1.0],
                exclude_pixels: &[-1.0],
                estimates: None,
                zero_level: None,
                beams: None,
                rms: None,
                report_log: false,
                noise_fwhm: None,
            },
        )
        .unwrap();
        assert!(fit.components.is_empty());
        let Some(Value::Array(ArrayValue::Bool(conv))) = fit.record.get("converged") else {
            panic!("missing converged array");
        };
        assert_eq!(conv.as_slice().unwrap(), &[false, false, false]);
    }

    fn sky_gaussian_image(
        dir: &std::path::Path,
        name: &str,
        data: ndarray::ArrayD<f32>,
        cdelt: [f64; 2],
        refpix: [f64; 2],
        spectral: bool,
        unit: &str,
    ) -> casa_images::PagedImage<f32> {
        use casa_coordinates::{
            CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
        };
        use casa_core::measures::direction::DirectionRef;
        use casa_core::measures::frequency::FrequencyRef;
        use casa_images::PagedImage;

        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            cdelt,
            refpix,
        ));
        if spectral {
            coords.add_coordinate(SpectralCoordinate::new(
                FrequencyRef::LSRK,
                1.42e9,
                1e6,
                0.0,
                1.42e9,
            ));
        }
        let shape = data.shape().to_vec();
        let mut img = PagedImage::<f32>::create(shape, coords, dir.join(name)).unwrap();
        img.put_slice(&data, &vec![0; img.ndim()]).unwrap();
        img.set_units(unit).unwrap();
        img.save().unwrap();
        img
    }

    fn base_fit_options<'a>() -> super::FitComponentsOptions<'a> {
        super::FitComponentsOptions {
            pixel_box: None,
            region: None,
            channels: None,
            stokes: None,
            mask: None,
            destinations: &[],
            stretch: false,
            include_pixels: &[-1.0],
            exclude_pixels: &[-1.0],
            estimates: None,
            zero_level: None,
            beams: None,
            rms: None,
            report_log: false,
            noise_fwhm: None,
        }
    }

    #[test]
    fn fitcomponents_includepix_survives_unmasked_nan_and_rejects_nan_bounds_and_options() {
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let arcsec = std::f64::consts::PI / 648_000.0;
        let mut data = ArrayD::from_shape_fn(IxDyn(&[33, 33]).f(), |idx| {
            let dx = idx[0] as f64 - 16.0;
            let dy = idx[1] as f64 - 16.0;
            let noise = 0.02 * (((idx[0] * 13 + idx[1] * 29) % 11) as f64 - 5.0) / 5.0;
            (5.0 * (-4.0 * std::f64::consts::LN_2 * ((dx / 6.0).powi(2) + (dy / 4.0).powi(2)))
                .exp()
                + noise) as f32
        });
        data[IxDyn(&[2, 2])] = f32::NAN;
        let img = sky_gaussian_image(
            dir.path(),
            "nan.im",
            data,
            [-arcsec, arcsec],
            [16.0, 16.0],
            false,
            "Jy/pixel",
        );

        let mut opts = base_fit_options();
        opts.include_pixels = &[-1.0, 10.0];
        opts.report_log = true;
        let fit = super::fit_image_components(&img, opts).unwrap();
        let Some(Value::Array(ArrayValue::Bool(conv))) = fit.record.get("converged") else {
            panic!("missing converged");
        };
        assert_eq!(conv.as_slice().unwrap(), &[true]);
        assert!(!fit.log_text().contains("NaN"));

        let mut nan_inc = base_fit_options();
        nan_inc.include_pixels = &[f64::NAN, 1.0];
        assert!(super::fit_image_components(&img, nan_inc).is_err());

        let mut nan_off = base_fit_options();
        nan_off.zero_level = Some((f64::NAN, false));
        assert!(super::fit_image_components(&img, nan_off).is_err());

        let mut inf_rms = base_fit_options();
        inf_rms.rms = Some(super::ComponentFitQuantity::Numeric(f64::INFINITY));
        assert!(super::fit_image_components(&img, inf_rms).is_err());

        let mut inf_nf = base_fit_options();
        inf_nf.noise_fwhm = Some(super::ComponentFitQuantity::Numeric(f64::INFINITY));
        assert!(super::fit_image_components(&img, inf_nf).is_err());
    }

    #[test]
    fn fitcomponents_exact_beam_boundary_summary_decon_pa_and_null_beam_cube() {
        use casa_images::{GaussianBeam, ImageBeamSet};
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let arcsec = std::f64::consts::PI / 648_000.0;
        // Plane 0: exact minor == beam (6" x 4" PA=0 deg) with beam 4" x 4"
        // Plane 1: resolved PA=150 deg (6" x 5" PA=150 deg) with beam 4" x 4"
        let (s150, c150) = 150.0_f64.to_radians().sin_cos();
        let data = ArrayD::from_shape_fn(IxDyn(&[33, 33, 2]).f(), |idx| {
            let dx = idx[0] as f64 - 16.0;
            let dy = idx[1] as f64 - 16.0;
            if idx[2] == 0 {
                (5.0 * (-4.0 * std::f64::consts::LN_2 * ((dx / 4.0).powi(2) + (dy / 6.0).powi(2)))
                    .exp()) as f32
            } else {
                let u = (-s150 * dx + c150 * dy) / 6.0;
                let v = (c150 * dx + s150 * dy) / 5.0;
                (5.0 * (-4.0 * std::f64::consts::LN_2 * (u * u + v * v)).exp()) as f32
            }
        });
        let img = sky_gaussian_image(
            dir.path(),
            "deconv.im",
            data,
            [-arcsec, arcsec],
            [16.0, 16.0],
            true,
            "Jy/beam",
        );

        let beam = GaussianBeam::new(4.0 * arcsec, 4.0 * arcsec, 0.0);
        let beams = ImageBeamSet::new(beam);
        let mut opts = base_fit_options();
        opts.beams = Some(&beams);
        opts.rms = Some(super::ComponentFitQuantity::Numeric(0.5));
        let fit = super::fit_image_components(&img, opts).unwrap();
        let Some(Value::Array(ArrayValue::Bool(conv))) = fit.record.get("converged") else {
            panic!("missing converged");
        };
        assert_eq!(conv.as_slice().unwrap(), &[true, true]);
        let summary = fit.summary_text();
        assert!(
            summary.contains("+1.50000e+02"),
            "DeconPA should be +150 deg, not -30 deg:\n{summary}"
        );
        assert!(
            !summary.contains("-3.00000e+01"),
            "negative DeconPA:\n{summary}"
        );

        // Per-plane beam set with null beam on channel 0 and valid beam on channel 1.
        let mixed = ImageBeamSet::from_grid(vec![vec![GaussianBeam::default()], vec![beam]]);
        let mut opts2 = base_fit_options();
        opts2.beams = Some(&mixed);
        opts2.rms = Some(super::ComponentFitQuantity::Numeric(0.5));
        let fit2 = super::fit_image_components(&img, opts2).unwrap();
        let Some(Value::Record(deconv)) = fit2.record.get("deconvolved") else {
            panic!("missing deconvolved record");
        };
        assert_eq!(
            deconv.get("nelements"),
            Some(&Value::Scalar(casa_core::ScalarValue::Int32(1)))
        );
    }

    #[test]
    fn fitcomponents_write_images_skips_unselected_and_masks_non_finite_residual() {
        use casa_images::{MutableImageInterface, PagedImage};
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let arcsec = std::f64::consts::PI / 648_000.0;
        let mut data = ArrayD::from_shape_fn(IxDyn(&[25, 25, 3]).f(), |idx| {
            let dx = idx[0] as f64 - 12.0;
            let dy = idx[1] as f64 - 12.0;
            (5.0 * (-4.0 * std::f64::consts::LN_2 * ((dx / 5.0).powi(2) + (dy / 4.0).powi(2)))
                .exp()) as f32
        });
        // Put an unmasked NaN on channel 1 outside includepix so channel 1 converges,
        // and verify residual output masks that NaN pixel instead of leaving it unmasked.
        data[IxDyn(&[1, 1, 1])] = f32::NAN;
        let img = sky_gaussian_image(
            dir.path(),
            "cube_prod.im",
            data,
            [-arcsec, arcsec],
            [12.0, 12.0],
            true,
            "Jy/pixel",
        );

        let mut opts = base_fit_options();
        opts.channels = Some("1");
        opts.include_pixels = &[-1.0, 10.0];
        let fit = super::fit_image_components(&img, opts).unwrap();

        let mut resid = PagedImage::<f32>::create(
            vec![25, 25, 3],
            img.coordinates().clone(),
            dir.path().join("resid.im"),
        )
        .unwrap();
        fit.write_images(
            &img,
            None,
            Some(&mut resid as &mut dyn MutableImageInterface<f32>),
        )
        .unwrap();
        let out = resid.get().unwrap();
        let mask = resid
            .get_mask_slice(&[0, 0, 0], &[25, 25, 3], &[1, 1, 1])
            .unwrap()
            .expect("non-finite residual pixel should create mask");
        assert!(!mask[IxDyn(&[1, 1, 1])]);
        assert!(mask[IxDyn(&[12, 12, 1])]);
        assert!(out[IxDyn(&[12, 12, 1])].abs() < 1e-4);
        assert_eq!(out[IxDyn(&[12, 12, 0])], 0.0);
        assert_eq!(out[IxDyn(&[12, 12, 2])], 0.0);
    }

    #[test]
    fn fitcomponents_rectangular_fixed_abp_and_transposed_estimates_round_trip() {
        use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
        use casa_core::measures::direction::DirectionRef;
        use casa_images::PagedImage;
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let arcsec = std::f64::consts::PI / 648_000.0;

        // 1. Rectangular pixels cdelt=[-1", 4"] with 8" x 6" PA=0 deg fixed abp
        let rect_data = ArrayD::from_shape_fn(IxDyn(&[33, 33]).f(), |idx| {
            let d_ra = -(idx[0] as f64 - 16.0) * 1.0;
            let d_dec = (idx[1] as f64 - 16.0) * 4.0;
            let u = d_dec / 8.0;
            let v = d_ra / 6.0;
            (5.0 * (-4.0 * std::f64::consts::LN_2 * (u * u + v * v)).exp()) as f32
        });
        let rect_img = sky_gaussian_image(
            dir.path(),
            "rect_pa0.im",
            rect_data,
            [-arcsec, 4.0 * arcsec],
            [16.0, 16.0],
            false,
            "Jy/pixel",
        );
        let est_path = dir.path().join("rect_est.txt");
        std::fs::write(&est_path, "5.0, 16, 16, 8arcsec, 6arcsec, 0deg, abp\n").unwrap();
        let mut opts = base_fit_options();
        opts.estimates = Some(&est_path);
        let fit = super::fit_image_components(&rect_img, opts).unwrap();
        let Some(Value::Record(results)) = fit.record.get("results") else {
            panic!("missing results");
        };
        let Some(Value::Record(c0)) = results.get("component0") else {
            panic!("missing component0");
        };
        let Some(Value::Record(peak)) = c0.get("peak") else {
            panic!("missing peak");
        };
        let Some(Value::Scalar(casa_core::ScalarValue::Float64(peak_val))) = peak.get("value")
        else {
            panic!("missing peak value");
        };
        assert!(
            (*peak_val - 5.0).abs() < 1e-3,
            "rect fixed abp peak={peak_val}"
        );

        // 2. Transposed [Dec, RA] image: estimates_text() round-trips cleanly with fixed xy.
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, arcsec],
            [16.0, 16.0],
        ));
        coords.transpose_axes(&[1, 0], &[1, 0]).unwrap();
        // Axis 0 is Dec (peak at 20), Axis 1 is RA (peak at 12).
        let tr_data = ArrayD::from_shape_fn(IxDyn(&[33, 33]).f(), |idx| {
            let d_dec = idx[0] as f64 - 20.0;
            let d_ra = idx[1] as f64 - 12.0;
            (5.0 * (-4.0 * std::f64::consts::LN_2 * ((d_ra / 4.0).powi(2) + (d_dec / 6.0).powi(2)))
                .exp()) as f32
        });
        let mut tr_img =
            PagedImage::<f32>::create(vec![33, 33], coords, dir.path().join("tr.im")).unwrap();
        tr_img.put_slice(&tr_data, &[0, 0]).unwrap();
        tr_img.set_units("Jy/pixel").unwrap();
        tr_img.save().unwrap();

        let auto_fit = super::fit_image_components(&tr_img, base_fit_options()).unwrap();
        let est_text = auto_fit.estimates_text();
        let line = est_text.trim();
        let tr_est_path = dir.path().join("tr_est.txt");
        std::fs::write(&tr_est_path, format!("{line}, xy\n")).unwrap();
        let mut tr_opts = base_fit_options();
        tr_opts.estimates = Some(&tr_est_path);
        let refit = super::fit_image_components(&tr_img, tr_opts).unwrap();
        let Some(Value::Record(refit_res)) = refit.record.get("results") else {
            panic!("missing refit results");
        };
        let Some(Value::Record(rc0)) = refit_res.get("component0") else {
            panic!("missing refit component0");
        };
        let Some(Value::Array(ArrayValue::Float64(px))) = rc0.get("pixelcoords") else {
            panic!("missing pixelcoords");
        };
        assert!(
            (px[IxDyn(&[0])] - 20.0).abs() < 1e-2,
            "axis0={}",
            px[IxDyn(&[0])]
        );
        assert!(
            (px[IxDyn(&[1])] - 12.0).abs() < 1e-2,
            "axis1={}",
            px[IxDyn(&[1])]
        );
    }
}
