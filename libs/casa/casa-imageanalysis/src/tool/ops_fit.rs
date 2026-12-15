// SPDX-License-Identifier: LGPL-3.0-or-later

//! Fitting, source finding, decomposition, histogram, profile, and bounding-box ops.

use std::fmt::Write as _;
use std::path::Path;

use casa_coordinates::CoordinateType;
use casa_core::{ArrayD, ArrayValue, Complex32, Complex64, RecordValue, ScalarValue, Value};
use casa_images::{Image, ImageInterface, MutableImageInterface, PagedImage};
use casa_lattices::TiledShape;
use ndarray::IxDyn;

use crate::analysis::imsubimage::{
    CollapsePixel, ComponentFitPixel, ComponentFitQuantity, DecompositionOptions,
    FindSourcesOptions, FitComponentsOptions, HistogramOptions, ImageComponentFit,
    ImageDecomposition, ImageMaxFit, ImageProfileFit, ImageProfileFitResult, ImageReadProfile,
    ImageRegionBounds, MaxFitOptions, ProfileDivisor, ProfileEstimates, ProfileFitOptions,
    ProfileLineReport, ProfileOutputNames, ProfileRegion, ProfileSigma, ReadProfileOptions,
    SubimageRegion, decompose_image, ensure_artifacts_do_not_overlap, find_image_sources,
    fit_image_components, fit_image_maximum, image_histogram, read_image_profile,
};
use crate::analysis::with_mask_output_paths;

use super::attachment::{AttachedImage, ExternalPathCheck, read_locked};
use super::error::{ImageToolError, ImageToolResult, ToolLogLine};
use super::handle::{ImageHandle, Storage, with_pixels, with_storage};
use super::product_helpers::with_float_image_view;
use super::publish::{NamedImageStages, publish_image_set};
use super::text_output::StagedTextOutput;

/// Profile result across real (`f32`) or complex (`Complex32`) images (`ia.getprofile`).
pub enum ProfileData {
    /// Single-precision real profile.
    Float(ImageReadProfile<f32>),
    /// Single-precision complex profile.
    Complex(ImageReadProfile<Complex32>),
}

impl ProfileData {
    /// Converts this profile into CASA's record representation plus the per-point pixel counts (`npix`).
    pub fn into_record_and_counts(self) -> (RecordValue, Vec<usize>) {
        match self {
            Self::Float(profile) => profile_to_record(profile, |values| {
                ArrayValue::Float64(profile_vector(values.into_iter().map(f64::from).collect()))
            }),
            Self::Complex(profile) => profile_to_record(profile, |values| {
                ArrayValue::Complex64(profile_vector(
                    values
                        .into_iter()
                        .map(|value| Complex64::new(value.re.into(), value.im.into()))
                        .collect(),
                ))
            }),
        }
    }
}

fn profile_to_record<T: CollapsePixel>(
    profile: ImageReadProfile<T>,
    convert_values: impl FnOnce(Vec<T>) -> ArrayValue,
) -> (RecordValue, Vec<usize>) {
    let mut record = RecordValue::default();
    for (field, values) in [
        (
            "coords",
            ArrayValue::Float64(profile_vector(profile.coordinates)),
        ),
        ("mask", ArrayValue::Bool(profile_vector(profile.mask))),
        (
            "planes",
            ArrayValue::Float64(profile_vector(profile.planes)),
        ),
        ("values", convert_values(profile.values)),
    ] {
        record.upsert(field, Value::Array(values));
    }
    record.upsert("xUnit", Value::Scalar(ScalarValue::String(profile.x_unit)));
    record.upsert("yUnit", Value::Scalar(ScalarValue::String(profile.y_unit)));
    (record, profile.counts)
}

fn profile_vector<T>(values: Vec<T>) -> ArrayD<T> {
    ArrayD::from_shape_vec(IxDyn(&[values.len()]), values).expect("one-dimensional profile")
}

/// Returns the spectral pixel axis index of `attached`, if present.
pub fn spectral_axis_index(attached: &AttachedImage) -> Option<usize> {
    let handle = attached.lock();
    with_pixels!(
        &*handle,
        storage => with_storage!(storage, img => img.find_axis(CoordinateType::Spectral))
    )
}

/// Sigma input source for `ia.fitprofile`.
pub enum ProfileSigmaInput<'a> {
    /// No per-channel sigma weighting.
    None,
    /// Explicit sigma values array.
    Values(&'a ArrayD<f32>),
    /// Path to an image supplying sigma weights.
    Path(&'a str),
}

/// Resolves the pixel and world bounding box for a region (`ia.boundingbox`).
pub fn bounding_box(
    attached: &AttachedImage,
    region: Option<SubimageRegion<'_>>,
) -> ImageToolResult<ImageRegionBounds> {
    let mut image = attached.lock();
    attached.require_pixel_read_lock(&mut image)?;
    let unsupported_precision = match &*image {
        ImageHandle::Double(_) => Some("double"),
        ImageHandle::DComplex(_) => Some("complex<double>"),
        _ => None,
    };
    if let Some(precision) = unsupported_precision {
        return Err(ImageToolError::new(format!(
            "boundingbox does not support images with {precision} precision pixel values"
        )));
    }
    match &*image {
        ImageHandle::Float(storage) => {
            Ok(storage.with_float_view(|img| ImageRegionBounds::resolve(img, region))?)
        }
        ImageHandle::Complex(storage) => {
            with_storage!(storage, img => Ok(ImageRegionBounds::resolve(img.as_ref(), region)?))
        }
        _ => unreachable!("double precision checked above"),
    }
}

/// Computes image pixel histograms (`ia.histograms`).
pub fn histograms(
    attached: &AttachedImage,
    options: HistogramOptions<'_>,
) -> ImageToolResult<RecordValue> {
    if !matches!(
        *attached.lock(),
        ImageHandle::Float(_) | ImageHandle::Double(_)
    ) {
        return Err(ImageToolError::new(
            "This method only supports real-valued images",
        ));
    }
    read_locked(attached, |handle| match handle {
        ImageHandle::Float(storage) => {
            Ok(storage.with_float_view(|img| image_histogram(img, options))?)
        }
        ImageHandle::Double(storage) => {
            with_storage!(storage, img => Ok(image_histogram(img.as_ref(), options)?))
        }
        _ => Err(ImageToolError::new(
            "This method only supports real-valued images",
        )),
    })
}

/// Decomposes emission islands / Gaussian components (`ia.decompose`).
pub fn decompose(
    attached: &AttachedImage,
    options: DecompositionOptions<'_>,
) -> ImageToolResult<ImageDecomposition> {
    read_locked(attached, |image| {
        let ImageHandle::Float(storage) = image else {
            return Err(ImageToolError::new(
                "This application supports only real-valued images",
            ));
        };
        let record = image.coordinate_record();
        Ok(storage.with_float_view(|src| decompose_image(src, record, options))?)
    })
}

/// Finds point/Gaussian sources on a sky plane (`ia.findsources`).
pub fn find_sources(
    attached: &AttachedImage,
    options: FindSourcesOptions<'_>,
) -> ImageToolResult<RecordValue> {
    read_locked(attached, |image| {
        let ImageHandle::Float(storage) = image else {
            return Err(ImageToolError::new(
                "This application supports only float-valued images",
            ));
        };
        let record = image.coordinate_record();
        Ok(storage.with_float_view(|src| find_image_sources(src, record, options))?)
    })
}

/// Fits the brightest source around a local maximum (`ia.maxfit`).
pub fn max_fit(
    attached: &AttachedImage,
    options: MaxFitOptions<'_>,
) -> ImageToolResult<ImageMaxFit> {
    with_float_image_view(attached, |view, handle| {
        let native = handle.coordinate_record();
        Ok(fit_image_maximum(view, native, options)?)
    })
    .map_err(|err| {
        if err.to_string().contains("single-precision") {
            ImageToolError::new("This method only supports float-valued images")
        } else {
            err
        }
    })
}

const PROFILE_READ_TYPE_ERROR: &str =
    "getprofile does not support images with double precision pixel values";

/// Validates the pixel type before interpreting `ia.getprofile` arguments.
pub fn check_profile_read_type(attached: &AttachedImage) -> ImageToolResult<()> {
    if matches!(
        *attached.lock(),
        ImageHandle::Float(_) | ImageHandle::Complex(_)
    ) {
        Ok(())
    } else {
        Err(ImageToolError::new(PROFILE_READ_TYPE_ERROR))
    }
}

/// Extracts a 1D collapsed profile along `options.axis` and optionally writes a text report (`ia.getprofile`).
pub fn get_profile(
    attached: &AttachedImage,
    options: ReadProfileOptions<'_>,
) -> ImageToolResult<ProfileData> {
    check_profile_read_type(attached)?;
    read_locked(attached, |source| match source {
        ImageHandle::Float(storage) => storage.with_float_view(|image| {
            read_profile_typed(attached, source, image, options).map(ProfileData::Float)
        }),
        ImageHandle::Complex(storage) => with_storage!(storage, image => {
            read_profile_typed(attached, source, image.as_ref(), options).map(ProfileData::Complex)
        }),
        _ => Err(ImageToolError::new(PROFILE_READ_TYPE_ERROR)),
    })
}

trait ProfileLogPixel: CollapsePixel {
    fn format_report_value(self) -> String;
}

impl ProfileLogPixel for f32 {
    fn format_report_value(self) -> String {
        format!("{self:10.7}")
    }
}

impl ProfileLogPixel for Complex32 {
    fn format_report_value(self) -> String {
        format!("({:.7},{:.7})", self.re, self.im)
    }
}

fn read_profile_typed<T: ProfileLogPixel>(
    attached: &AttachedImage,
    source: &ImageHandle,
    image: &dyn ImageInterface<T>,
    options: ReadProfileOptions<'_>,
) -> ImageToolResult<ImageReadProfile<T>> {
    if let Some(path) = options.logfile {
        let region_file = options.region.and_then(SubimageRegion::external_path);
        for input in source
            .path()
            .into_iter()
            .chain(
                attached
                    .operand_paths()
                    .iter()
                    .map(std::path::PathBuf::as_path),
            )
            .chain(region_file)
        {
            ensure_artifacts_do_not_overlap(path, input)?;
        }
    }
    let logfile = options.logfile;
    let region_path = match &options.region {
        Some(SubimageRegion::Text(text)) => Some(*text),
        _ => None,
    };
    let mut beams = image.image_info()?.to_record();
    attached.beam_view().apply_to(&mut beams);
    let profile = read_image_profile(image, source.coordinate_record(), &beams, options)?;
    if let Some(path) = logfile {
        let name = source
            .path()
            .map(|p| p.to_string_lossy())
            .unwrap_or_else(|| "Temporary_Image".into());
        let text = format_profile_report(&profile, &name, region_path);
        StagedTextOutput::new(path, &text, false)?.install()?;
    }
    Ok(profile)
}

fn format_profile_report<T: ProfileLogPixel>(
    profile: &ImageReadProfile<T>,
    image: &str,
    region: Option<&str>,
) -> String {
    let mut text = format!("#title: {} profile - {image}\n", profile.axis_name);
    if let Some(region) = region {
        let _ = writeln!(text, "#region : {region}");
    }
    let _ = writeln!(
        text,
        "#xUnit {}\n#yUnit {}\n# {image}\n",
        profile.x_unit, profile.y_unit
    );
    for ((&coordinate, &value), &valid) in profile
        .coordinates
        .iter()
        .zip(&profile.values)
        .zip(&profile.mask)
    {
        if valid {
            let _ = writeln!(text, "{coordinate:.7} {}", value.format_report_value());
        }
    }
    text
}

/// Parameters for `ia.fitcomponents`.
pub struct FitComponentsRequest<'a> {
    /// Pixel box string.
    pub box_selection: Option<&'a str>,
    /// Region specification.
    pub region: Option<SubimageRegion<'a>>,
    /// Channel range string.
    pub chans: Option<&'a str>,
    /// Stokes selection string.
    pub stokes: Option<&'a str>,
    /// LEL mask expression.
    pub mask: Option<&'a str>,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Include pixel value range (`[lo, hi]` or empty).
    pub includepix: &'a [f64],
    /// Exclude pixel value range (`[lo, hi]` or empty).
    pub excludepix: &'a [f64],
    /// Residual output image path (`""` omits).
    pub residual: &'a str,
    /// Model output image path (`""` omits).
    pub model: &'a str,
    /// Path to initial estimates file.
    pub estimates: Option<&'a Path>,
    /// Path to write text report logfile (`""` omits).
    pub logfile: &'a str,
    /// Append to logfile instead of replacing.
    pub append: bool,
    /// Path to write updated estimates text file (`""` omits).
    pub newestimates: &'a str,
    /// Path to write fitted component list table (`""` omits).
    pub complist: &'a str,
    /// Path to write summary text file (`""` omits).
    pub summary: &'a str,
    /// Overwrite existing output files/tables.
    pub overwrite: bool,
    /// Fit a constant zero level alongside the Gaussian components.
    pub fit_zero_level: bool,
    /// Initial zero level and whether it is held fixed.
    pub zero_level: (f64, bool),
    /// Explicit RMS noise value (`0.0` uses residual RMS).
    pub rms: Option<ComponentFitQuantity<'a>>,
    /// Noise correlation FWHM.
    pub noise_fwhm: Option<ComponentFitQuantity<'a>>,
    /// Display forms of CASA arguments that can have several input types.
    pub history: FitComponentsHistory<'a>,
    /// Record CASA command history in created outputs.
    pub record_history: bool,
}

/// Original CASA argument spellings used in fit history and reports.
pub struct FitComponentsHistory<'a> {
    /// Region representation, such as `[]` or a named region.
    pub region: &'a str,
    /// Channel selection as entered by the caller.
    pub channels: &'a str,
    /// RMS noise as entered by the caller.
    pub rms: &'a str,
    /// Noise correlation FWHM as entered by the caller.
    pub noise_fwhm: &'a str,
}

impl FitComponentsRequest<'_> {
    fn history_call(&self) -> String {
        let range = |values: &[f64]| {
            let values = values
                .iter()
                .map(|value| format!("{value:.6}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("[{values}]")
        };
        format!(
            "ia.fitcomponents(box={:?}, region={}, chans={}, stokes={:?}, mask={:?}, includepix={}, excludepix={}, residual={:?}, model={:?}, estimates={:?}, logfile={:?}, append={}, newestimates={:?}, complist={:?}, dooff={}, offset={:.6}, fixoffset={}, stretch={}, rms={}, noisefwhm={})",
            self.box_selection.unwrap_or_default(),
            self.history.region,
            self.history.channels,
            self.stokes.unwrap_or_default(),
            self.mask.unwrap_or_default(),
            range(self.includepix),
            range(self.excludepix),
            self.residual,
            self.model,
            self.estimates
                .map_or_else(|| "".into(), Path::to_string_lossy),
            self.logfile,
            self.append,
            self.newestimates,
            self.complist,
            self.fit_zero_level,
            self.zero_level.0,
            self.zero_level.1,
            self.stretch,
            self.history.rms,
            self.history.noise_fwhm,
        )
    }
}

enum FitSource<'a> {
    Borrowed(&'a AttachedImage),
    Owned(Option<Box<AttachedImage>>),
}

impl FitSource<'_> {
    fn as_ref(&self) -> &AttachedImage {
        match self {
            Self::Borrowed(a) => a,
            Self::Owned(Some(a)) => a,
            Self::Owned(None) => unreachable!("source released only after reading"),
        }
    }

    fn release(&mut self) -> bool {
        match self {
            Self::Borrowed(_) => false,
            Self::Owned(slot) => {
                drop(slot.take());
                true
            }
        }
    }

    fn allow_source_overwrite(&self) -> bool {
        matches!(self, Self::Owned(_))
    }
}

/// Fits 2D Gaussian components on selected sky planes (`ia.fitcomponents`).
pub fn fit_components(
    attached: &AttachedImage,
    request: FitComponentsRequest<'_>,
    is_external_open: ExternalPathCheck<'_>,
) -> ImageToolResult<RecordValue> {
    fit_components_impl(FitSource::Borrowed(attached), request, is_external_open)
}

/// Fits 2D Gaussian components for the `imfit` task, consuming `attached` before publishing
/// outputs so overwriting `imagename` with `model` or `residual` succeeds cleanly.
pub fn fit_components_for_task(
    attached: AttachedImage,
    request: FitComponentsRequest<'_>,
    is_external_open: ExternalPathCheck<'_>,
) -> ImageToolResult<RecordValue> {
    fit_components_impl(
        FitSource::Owned(Some(Box::new(attached))),
        request,
        is_external_open,
    )
}

fn fit_components_impl(
    mut source_handle: FitSource<'_>,
    request: FitComponentsRequest<'_>,
    is_external_open: ExternalPathCheck<'_>,
) -> ImageToolResult<RecordValue> {
    let allow_source_overwrite = source_handle.allow_source_overwrite();
    {
        let attached = source_handle.as_ref();
        if !matches!(
            *attached.lock(),
            ImageHandle::Float(_) | ImageHandle::Double(_)
        ) {
            return Err(ImageToolError::new(
                "This method only supports real valued images",
            ));
        }
    }
    let history_call = request.history_call();
    let paths = [
        request.model,
        request.residual,
        request.complist,
        request.logfile,
        request.newestimates,
        request.summary,
    ]
    .into_iter()
    .filter(|path| !path.is_empty())
    .map(Path::new)
    .collect::<Vec<_>>();
    for (index, path) in paths.iter().enumerate() {
        for peer in &paths[..index] {
            ensure_artifacts_do_not_overlap(path, peer)?;
        }
    }
    let stages = NamedImageStages::new([request.model, request.residual], true)?;
    let staged_paths = stages.paths();
    let mask_paths = [request.model, request.residual]
        .into_iter()
        .filter(|path| !path.is_empty())
        .map(Path::new)
        .chain(paths.iter().copied())
        .collect::<Vec<_>>();
    let fit = {
        let attached = source_handle.as_ref();
        with_mask_output_paths(mask_paths, || {
            read_locked(attached, |source| {
                for target in &paths {
                    let source_inputs = (!allow_source_overwrite)
                        .then_some(source.path())
                        .flatten()
                        .into_iter()
                        .chain(
                            attached
                                .operand_paths()
                                .iter()
                                .map(std::path::PathBuf::as_path),
                        );
                    for input in source_inputs {
                        ensure_artifacts_do_not_overlap(target, input)?;
                    }
                }
                let staged = [staged_paths[0], staged_paths[1]];
                match source {
                    ImageHandle::Float(storage) => storage.with_float_view(|img| {
                        fit_components_typed(
                            attached,
                            source,
                            img,
                            &request,
                            &history_call,
                            &paths,
                            staged,
                        )
                    }),
                    ImageHandle::Double(storage) => with_storage!(storage, img => {
                        fit_components_typed(attached, source, img.as_ref(), &request, &history_call, &paths, staged)
                    }),
                    _ => Err(ImageToolError::new(
                        "This method only supports real valued images",
                    )),
                }
            })
        })
    }?;
    source_handle.release();
    stages.publish(true, is_external_open)?;
    write_fit_sidecars(&fit, &request, &history_call, is_external_open)?;
    Ok(fit.record)
}

fn write_fit_sidecars(
    fit: &ImageComponentFit,
    request: &FitComponentsRequest<'_>,
    history_call: &str,
    is_external_open: ExternalPathCheck<'_>,
) -> ImageToolResult<()> {
    if !fit.components.is_empty() {
        if !request.complist.is_empty()
            && (request.overwrite || !Path::new(request.complist).exists())
        {
            publish_image_set(
                [request.complist],
                request.overwrite,
                is_external_open,
                |[path]| {
                    fit.components
                        .write_table(path.expect("component list destination"))
                        .map_err(|err| ImageToolError::new(err.to_string()))
                },
            )?;
        }
        if !request.newestimates.is_empty() {
            StagedTextOutput::new(
                Path::new(request.newestimates),
                &fit.estimates_text(),
                false,
            )?
            .install()?;
        }
        if !request.summary.is_empty() {
            StagedTextOutput::new(Path::new(request.summary), &fit.summary_text(), false)?
                .install()?;
        }
    }
    if !request.logfile.is_empty() {
        let banner = fit_performed_banner();
        let text = format!(
            "{banner}\n{history_call}\n{} fitted components\n{}",
            fit.components.len(),
            fit.log_text()
        );
        StagedTextOutput::new(Path::new(request.logfile), &text, request.append)?.install()?;
    }
    Ok(())
}

fn fit_performed_banner() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs()) as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(month <= 2);
    format!(
        "****** Fit performed at {year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02} ******"
    )
}

fn fit_components_typed<T: ComponentFitPixel>(
    attached: &AttachedImage,
    source: &ImageHandle,
    image: &dyn ImageInterface<T>,
    request: &FitComponentsRequest<'_>,
    history_call: &str,
    paths: &[&Path],
    staged: [Option<&Path>; 2],
) -> ImageToolResult<ImageComponentFit> {
    let beam_view = attached.beam_view();
    let beams = beam_view.beam_set()?;
    let fit = fit_image_components(
        image,
        FitComponentsOptions {
            pixel_box: request.box_selection,
            region: request.region,
            channels: request.chans,
            stokes: request.stokes,
            mask: request.mask,
            destinations: paths,
            stretch: request.stretch,
            include_pixels: request.includepix,
            exclude_pixels: request.excludepix,
            estimates: request.estimates,
            zero_level: request.fit_zero_level.then_some(request.zero_level),
            beams: Some(&beams),
            rms: request.rms.as_ref().map(|q| match q {
                ComponentFitQuantity::Numeric(v) => ComponentFitQuantity::Numeric(*v),
                ComponentFitQuantity::Quantity(r) => ComponentFitQuantity::Quantity(r),
            }),
            report_log: !request.logfile.is_empty(),
            noise_fwhm: request.noise_fwhm.as_ref().map(|q| match q {
                ComponentFitQuantity::Numeric(v) => ComponentFitQuantity::Numeric(*v),
                ComponentFitQuantity::Quantity(r) => ComponentFitQuantity::Quantity(r),
            }),
        },
    )?;
    let [model, residual] = staged.map(|path| {
        path.map(|path| {
            let shape = image.shape().to_vec();
            let tiled = TiledShape::new(shape.clone(), std::mem::size_of::<f32>())?;
            PagedImage::<f32>::create_with_tile_shape_and_cache(
                shape,
                tiled.tile_shape().to_vec(),
                image.coordinates().clone(),
                path,
                16 * 1024 * 1024,
            )
            .map_err(ImageToolError::from)
        })
        .transpose()
    });
    let mut model = model?;
    let mut residual = residual?;
    fit.write_images(
        image,
        model
            .as_mut()
            .map(|img| img as &mut dyn MutableImageInterface<f32>),
        residual
            .as_mut()
            .map(|img| img as &mut dyn MutableImageInterface<f32>),
    )?;
    if model.is_some() || residual.is_some() {
        let coordinate_record = source.coordinate_record();
        let mut image_info = image.image_info()?.to_record();
        beam_view.apply_to(&mut image_info);
        let source_history = source.history_entries()?;
        for mut output in [model, residual].into_iter().flatten() {
            output.set_coordinate_record(coordinate_record.clone())?;
            output.set_image_info_record(image_info.clone())?;
            let mut handle = ImageHandle::Float(Storage::Paged(Box::new(output)));
            handle.append_history_entries(&source_history)?;
            if request.record_history {
                handle.record_history("fitcomponents", history_call.to_owned())?;
            }
            handle.save()?;
        }
    }
    Ok(fit)
}

/// Request parameters for `ia.fitprofile`.
pub struct FitProfileRequest<'a> {
    /// Pixel box, channel, and Stokes strings.
    pub selection: [&'a str; 3],
    /// Optional region specification.
    pub region: Option<SubimageRegion<'a>>,
    /// Mask expression (`""` omits).
    pub mask: &'a str,
    /// Profile axis index (`< 0` selects spectral).
    pub axis: i64,
    /// Number of singlets (`< 0` emits warning).
    pub ngauss: i64,
    /// Continuum polynomial degree (`< 0` disables).
    pub poly: i64,
    /// Minimum unmasked points required per profile.
    pub min_points: i64,
    /// Path to initial estimates text file.
    pub estimates_file: &'a str,
    /// Fit every spatial pixel vs spatial average.
    pub multifit: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Analytic component estimates.
    pub estimates: ProfileEstimates<'a>,
    /// Good `[amp, center, fwhm]` bounds.
    pub good_ranges: [Option<[f64; 2]>; 3],
    /// Restrict fit to specific plane indices.
    pub planes: &'a [i64],
    /// Spectral index divisor specification.
    pub divisor: ProfileDivisor,
    /// Optional per-channel sigma weights.
    pub sigma: ProfileSigmaInput<'a>,
    /// Output image names (`model`, `residual`, lines, spectral coeffs, `outsigma`).
    pub outputs: ProfileOutputNames<'a>,
    /// Logfile output path (`""` omits).
    pub logfile: &'a str,
    /// Append to `logfile` rather than truncating.
    pub append: bool,
    /// Include full fitted parameter report lines in returned `ToolLogLine`s.
    pub log_details: bool,
    /// Region argument as displayed in CASA history and reports.
    pub region_history: &'a str,
    /// Write history into output spectra/sigma images.
    pub record_history: bool,
}

impl FitProfileRequest<'_> {
    fn history_call(&self) -> String {
        let [pixel_box, chans, stokes] = self.selection;
        let [model, residual] = self.outputs.spectra;
        format!(
            "ia.fitprofile(box={pixel_box:?}, region={}, chans={chans:?}, stokes={stokes:?}, axis={}, mask={:?}, ngauss={}, poly={}, estimates={:?}, minpts={}, multifit={}, model={model:?}, residual={residual:?})",
            self.region_history,
            self.axis,
            self.mask,
            self.ngauss,
            self.poly,
            self.estimates_file,
            self.min_points,
            self.multifit
        )
    }
}

const PROFILE_FIT_TYPE_ERROR: &str = "This method only supports Float valued images";

/// Validates the pixel type before interpreting `ia.fitprofile` arguments.
pub fn check_profile_fit_type(attached: &AttachedImage) -> ImageToolResult<()> {
    if matches!(*attached.lock(), ImageHandle::Float(_)) {
        Ok(())
    } else {
        Err(ImageToolError::new(PROFILE_FIT_TYPE_ERROR))
    }
}

/// Fits 1D spectral/axis profiles (`ia.fitprofile`).
pub fn fit_profile(
    attached: &AttachedImage,
    request: FitProfileRequest<'_>,
    is_external_open: ExternalPathCheck<'_>,
) -> ImageToolResult<(RecordValue, Vec<ToolLogLine>)> {
    check_profile_fit_type(attached)?;
    let sigma_img = match request.sigma {
        ProfileSigmaInput::Path(path) => Some(Image::open(path)?),
        _ => None,
    };
    validate_profile_log(request.logfile)?;
    let history_call = request.history_call();
    let (stages, source_name, fit) = read_locked(attached, |source| match source {
        ImageHandle::Float(storage) => storage.with_float_view(|image| {
            let name = source
                .path()
                .map_or_else(String::new, |p| p.display().to_string());
            let (stages, fit) = compute_profile_fit(
                attached,
                source,
                image,
                &request,
                sigma_img.as_ref(),
                &history_call,
            )?;
            Ok((stages, name, fit))
        }),
        _ => Err(ImageToolError::new(PROFILE_FIT_TYPE_ERROR)),
    })?;
    let mut logs: Vec<_> = fit.summary.iter().cloned().map(ToolLogLine::info).collect();
    if request.ngauss < 0 {
        logs.push(ToolLogLine::warning(
            "ngauss < 0 is meaningless. Setting ngauss = 0",
        ));
    }
    if !request.outputs.sigma.is_empty() && matches!(request.sigma, ProfileSigmaInput::None) {
        logs.push(ToolLogLine::warning(
            "Ignoring outsigma because no sigma image or array was specified",
        ));
    }
    let details = (request.log_details || !request.logfile.is_empty())
        .then(|| profile_log_text(&source_name, &request, &history_call, &fit));
    let staged_log = if let Some(details) = &details
        && !request.logfile.is_empty()
    {
        let text = if !request.estimates.spectral_kind.is_empty() {
            format!(
                "{}\n\n{}\n\n{details}",
                fit.summary.join("\n"),
                fit_performed_banner()
            )
        } else {
            format!("{}\n\n{details}", fit.summary.join("\n"))
        };
        Some(StagedTextOutput::new(
            Path::new(request.logfile),
            &text,
            request.append,
        )?)
    } else {
        None
    };
    stages.publish_with(true, is_external_open, || {
        staged_log.map_or(Ok(()), StagedTextOutput::install)
    })?;
    if let Some(details) = details
        && request.log_details
    {
        logs.push(ToolLogLine::info(details));
    }
    Ok((fit.record, logs))
}

fn compute_profile_fit(
    attachment: &AttachedImage,
    source: &ImageHandle,
    image: &dyn ImageInterface<f32>,
    request: &FitProfileRequest<'_>,
    sigma_img: Option<&Image>,
    history_call: &str,
) -> ImageToolResult<(NamedImageStages, ImageProfileFitResult)> {
    let mut beam_record = image.image_info()?.to_record();
    attachment.beam_view().apply_to(&mut beam_record);
    let [pixel_box, channels, stokes] = request.selection;
    let region_file = request.region.and_then(SubimageRegion::external_path);
    let fit = ImageProfileFit::new(
        image,
        source.coordinate_record(),
        ProfileFitOptions {
            selection: ProfileRegion {
                pixel_box: nonempty(pixel_box),
                region: request.region,
                chans: nonempty(channels),
                stokes: nonempty(stokes),
            },
            axis: request.axis,
            mask: nonempty(request.mask),
            stretch: request.stretch,
            multifit: request.multifit,
            min_points: request.min_points.max(0) as usize,
            gaussians: request.ngauss.max(0) as usize,
            polynomial: usize::try_from(request.poly).ok(),
            estimates_file: nonempty(request.estimates_file).map(Path::new),
            estimates: request.estimates,
            good_ranges: request.good_ranges,
            planes: request.planes,
            divisor: request.divisor.clone(),
            sigma: match request.sigma {
                ProfileSigmaInput::Values(values) => Some(ProfileSigma::Values(values)),
                ProfileSigmaInput::Path(_) => {
                    sigma_img.map(|img| ProfileSigma::Image(img as &dyn ImageInterface<f32>))
                }
                ProfileSigmaInput::None => None,
            },
            other_artifact: nonempty(request.logfile).map(Path::new),
            beam_record: Some(&beam_record),
            log_details: request.log_details || !request.logfile.is_empty(),
        },
        request.outputs,
    )?;
    validate_fit_paths(
        fit.destinations().chain(nonempty(request.logfile)),
        source
            .path()
            .into_iter()
            .chain(
                attachment
                    .operand_paths()
                    .iter()
                    .map(std::path::PathBuf::as_path),
            )
            .chain(sigma_img.and_then(ImageInterface::name))
            .chain(nonempty(request.estimates_file).map(Path::new))
            .chain(region_file),
    )?;
    let output_is_spectrum: Vec<_> = fit
        .destinations()
        .map(|name| request.outputs.spectra.contains(&name) || request.outputs.sigma == name)
        .collect();
    // CASA creates new model and residual spectra, but replaces solution and sigma images.
    let stages = NamedImageStages::with_replacements(
        fit.destinations()
            .map(|name| (name, !request.outputs.spectra.contains(&name))),
    )?;
    let paths = stages.paths();
    let fit = fit.fit(&paths)?;
    {
        let mut paths = paths
            .into_iter()
            .zip(output_is_spectrum)
            .filter_map(|(path, with_history)| path.filter(|_| with_history))
            .peekable();
        let prior = if paths.peek().is_some() {
            source.history_entries()?
        } else {
            Vec::new()
        };
        for path in paths {
            let mut out = Image::open(path)?;
            if out.history()?.is_empty() {
                out.append_history_entries(&prior)?;
            }
            if request.record_history {
                out.append_history_at(
                    "::image::fitprofile",
                    &["Ran ia.fitprofile".into(), history_call.to_owned()],
                )?;
            }
            out.append_history_at("::ImageProfileFitter::fit", &fit.summary)?;
            out.save()?;
        }
    }
    Ok((stages, fit))
}

fn profile_log_text(
    imagename: &str,
    request: &FitProfileRequest<'_>,
    history_call: &str,
    fit: &ImageProfileFitResult,
) -> String {
    let spectral_mode = !request.estimates.spectral_kind.is_empty();
    let mut text = if spectral_mode {
        let [pixel_box, chans, stokes] = request.selection;
        let region = if request.region_history == "''" {
            ""
        } else {
            request.region_history
        };
        let stokes_display = if stokes.is_empty() {
            fit.stokes.as_deref().unwrap_or("")
        } else {
            stokes
        };
        let mode_line = if fit.multifit {
            "Multiple profiles fit, one per pixel over selected region"
        } else {
            "Single profile fit of average over selected region"
        };
        format!(
            "Input parameters ---\n       --- imagename:           {imagename}\n       --- region:              {region}\n       --- box:                 {pixel_box}\n       --- channels:            {chans}\n       --- stokes:              {stokes_display}\n       --- mask:                {}\n       --- {mode_line}\n",
            request.mask
        )
    } else {
        format!("Input parameters ---\n{history_call}\n")
    };
    let record = &fit.record;
    let Some(Value::Array(ArrayValue::Bool(valid))) = record.get("valid") else {
        return text;
    };
    let unit = |name| match record.get(name) {
        Some(Value::Scalar(ScalarValue::String(unit))) => unit.as_str(),
        _ => "",
    };
    let (x_unit, y_unit) = (unit("xUnit"), unit("yUnit"));
    let integral_unit = if x_unit.is_empty() || y_unit.is_empty() {
        format!("{x_unit}{y_unit}")
    } else {
        format!("{x_unit}.{y_unit}")
    };
    let directions = match record.get("direction") {
        Some(Value::Array(ArrayValue::String(direction))) => Some(direction),
        _ => None,
    };
    let attempted_flags = match record.get("attempted") {
        Some(Value::Array(ArrayValue::Bool(flags))) => Some(flags),
        _ => None,
    };
    let converged_flags = match record.get("converged") {
        Some(Value::Array(ArrayValue::Bool(flags))) => Some(flags),
        _ => None,
    };
    for (pos_vec, report) in &fit.profile_reports {
        let position = pos_vec.as_slice();
        let ok = valid[IxDyn(position)];
        if spectral_mode {
            let _ = writeln!(text, "Fit   :");
            if let Some(dir) = directions.map(|d| d[IxDyn(position)].as_str())
                && !dir.is_empty()
            {
                let parts: Vec<&str> = dir.split_whitespace().collect();
                if parts.len() == 3 {
                    let (lon_lbl, lat_lbl) = if parts[0].starts_with("GALACTIC") {
                        ("Longitude", "Latitude")
                    } else {
                        ("RA", "Dec")
                    };
                    let _ = writeln!(text, "    {lon_lbl:<13}: {:>14}", parts[1]);
                    let _ = writeln!(text, "    {lat_lbl:<13}: {:>14}", parts[2]);
                } else {
                    let _ = writeln!(text, "    Direction    : {dir}");
                }
            }
            if let Some(stokes) = &fit.stokes {
                let _ = writeln!(text, "    Stokes       : {stokes}");
            }
            let coordinates = report
                .position
                .iter()
                .map(|coordinate| coordinate.map_or_else(|| " *".into(), |c| c.to_string()))
                .collect::<Vec<_>>();
            let _ = writeln!(text, "    Pixel        : [{}]", coordinates.join(", "));
            for (flags, label) in [
                (attempted_flags, "Attempted"),
                (converged_flags, "Converged"),
            ] {
                if let Some(flags) = flags {
                    let status = if flags[IxDyn(position)] { "YES" } else { "NO" };
                    let _ = writeln!(text, "    {label:<13}: {status}");
                }
            }
            if let Some(iterations) = report.iterations {
                let _ = writeln!(text, "    Iterations   : {iterations}");
            }
            let _ = writeln!(text, "    Valid        : {}", if ok { "YES" } else { "NO" });
            if ok && let Some(spec) = &report.spectral {
                let kind_name = if spec.is_power_log {
                    "POWER LOGARITHMIC POLYNOMIAL"
                } else {
                    "LOGARITHMIC TRANSFORMED POLYNOMIAL"
                };
                let _ = writeln!(text, "    Type         : {kind_name}");
                let _ = writeln!(
                    text,
                    "    Function     : {}",
                    spectral_function_expr(spec.is_power_log, spec.values.len())
                );
                let _ = writeln!(
                    text,
                    "    D            : {}{x_unit}",
                    format_cpp_sci(spec.divisor)
                );
                for (k, ((&val, &err), &fixed)) in spec
                    .values
                    .iter()
                    .zip(&spec.errors)
                    .zip(&spec.fixed)
                    .enumerate()
                {
                    let label = format!("c{k}");
                    let fx = if fixed { "(fixed)" } else { "" };
                    let _ = writeln!(text, "    {label:<13}: {} {fx}", format_val_err(val, err));
                }
            }
            continue;
        }

        let coordinates = report
            .position
            .iter()
            .map(|coordinate| coordinate.map_or_else(|| "*".into(), |c| c.to_string()))
            .collect::<Vec<_>>();
        let _ = writeln!(text, "Fit\n    Pixel        : [{}]", coordinates.join(", "));
        if let Some(direction) = directions {
            let _ = writeln!(text, "    Direction    : {}", direction[IxDyn(position)]);
        }
        for (flags, label) in [
            (attempted_flags, "Attempted"),
            (converged_flags, "Converged"),
        ] {
            if let Some(flags) = flags {
                let status = if flags[IxDyn(position)] { "YES" } else { "NO" };
                let _ = writeln!(text, "    {label:12} : {status}");
            }
        }
        if let Some(iterations) = report.iterations {
            let _ = writeln!(text, "    Iterations   : {iterations}");
        }
        let _ = writeln!(text, "    Valid        : {}", if ok { "YES" } else { "NO" });
        if !ok {
            continue;
        }
        for line in &report.lines {
            write_profile_line(&mut text, line, (x_unit, y_unit, &integral_unit));
        }
        if let Some(polynomial) = fit.polynomials.get(position) {
            let _ = writeln!(text, "    Type: POLYNOMIAL");
            for (kind, terms) in [("pixel", &polynomial.pixel), ("world", &polynomial.world)] {
                let _ = writeln!(text, "        Coefficients in {kind} coordinates");
                for (index, &[value, error]) in terms.iter().enumerate() {
                    let _ = writeln!(text, "        c{index} : {value:.12e} +/- {error:.8e}");
                }
            }
        }
        for field in record.fields() {
            if !matches!(field.name.as_str(), "plp" | "ltp") {
                continue;
            }
            let Value::Record(model) = &field.value else {
                continue;
            };
            let _ = writeln!(text, "    {}", field.name);
            for field in model.fields() {
                let Value::Array(ArrayValue::Float64(values)) = &field.value else {
                    continue;
                };
                let mut index = position.to_vec();
                index.push(0);
                let count = values.shape()[values.ndim() - 1];
                let _ = write!(text, "        {}", field.name);
                for component in 0..count {
                    index[position.len()] = component;
                    let _ = write!(text, "  {:.8e}", values[IxDyn(&index)]);
                }
                text.push('\n');
            }
        }
    }
    text
}

fn spectral_function_expr(is_power_log: bool, n: usize) -> String {
    let mut terms = Vec::new();
    let start = usize::from(is_power_log);
    for k in start..n {
        let power = k - start;
        if power == 0 {
            terms.push(format!("c{k}"));
        } else if power == 1 {
            terms.push(format!("c{k}*ln(x/D)"));
        } else {
            terms.push(format!("c{k}*(ln(x/D))**{power}"));
        }
    }
    let body = terms.join(" + ");
    if is_power_log {
        format!("c0*(x/D)**({body})")
    } else {
        body
    }
}

fn format_cpp_sci(value: f64) -> String {
    let raw = format!("{value:e}");
    raw.split_once('e')
        .and_then(|(mantissa, exp)| {
            let exp: i32 = exp.parse().ok()?;
            Some(format!("{mantissa}e{exp:+03}"))
        })
        .unwrap_or(raw)
}

fn format_val_err(val: f64, err: f64) -> String {
    let dec = if err == 0.0 || !err.is_finite() {
        if val == 0.0 {
            3
        } else {
            (2 - val.abs().log10().floor() as i32).max(0) as usize
        }
    } else {
        (1 - err.abs().log10().floor() as i32).clamp(0, 10) as usize
    };
    let e_val = if err.is_finite() { err } else { 0.0 };
    format!("{val:.dec$} +/- {e_val:.dec$}")
}

fn write_profile_line(
    text: &mut String,
    line: &ProfileLineReport,
    (x_unit, y_unit, integral_unit): (&str, &str, &str),
) {
    if line.subcomponent.is_none_or(|index| index == 0) {
        let _ = writeln!(text, "    Results for component {}:", line.component);
        let _ = writeln!(text, "        Type     : {}", line.kind);
    }
    if let Some(index) = line.subcomponent {
        let _ = writeln!(text, "        Results for subcomponent {index}:");
    }
    let [peak_fixed, center_fixed, width_fixed] = line.fixed;
    for (label, estimate, unit, fixed) in [
        ("Peak", Some(line.peak), y_unit, peak_fixed),
        ("Center", Some(line.center), x_unit, center_fixed),
        ("Center", line.pixel_center, "pixel", center_fixed),
        ("FWHM", Some(line.fwhm), x_unit, width_fixed),
        ("FWHM", line.pixel_fwhm, "pixel", width_fixed),
        (
            "Integral",
            Some(line.integral),
            integral_unit,
            peak_fixed && width_fixed,
        ),
    ] {
        let fixed = if fixed { " (fixed)" } else { "" };
        let Some([value, error]) = estimate else {
            let _ = writeln!(
                text,
                "                   Could not convert {label} to pixel"
            );
            continue;
        };
        if unit == "pixel" {
            let _ = writeln!(
                text,
                "                   {value:.12e} +/- {error:.12e} {unit}{fixed}"
            );
        } else {
            let _ = writeln!(
                text,
                "        {label:8} : {value:.12e} +/- {error:.12e} {unit}{fixed}"
            );
        }
    }
    if line.channel_fwhm <= 3. {
        let _ = writeln!(
            text,
            "        WARNING: The FWHM is at most three channel widths."
        );
    }
}

fn validate_fit_paths<'a, 'b>(
    outputs: impl IntoIterator<Item = &'a str>,
    inputs: impl IntoIterator<Item = &'b Path>,
) -> ImageToolResult<()> {
    let outputs: Vec<_> = outputs.into_iter().map(Path::new).collect();
    let inputs: Vec<_> = inputs.into_iter().collect();
    for (index, path) in outputs.iter().enumerate() {
        for other in inputs
            .iter()
            .copied()
            .chain(outputs[..index].iter().copied())
        {
            ensure_artifacts_do_not_overlap(path, other)?;
        }
    }
    Ok(())
}

fn validate_profile_log(path: &str) -> ImageToolResult<()> {
    if let Some(path) = nonempty(path).map(Path::new) {
        if path.is_dir() {
            return Err(ImageToolError::new(format!(
                "Log destination {} is a directory",
                path.display()
            )));
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
            && !parent.is_dir()
        {
            return Err(ImageToolError::new(format!(
                "Log directory {} does not exist",
                parent.display()
            )));
        }
    }
    Ok(())
}

fn nonempty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}
