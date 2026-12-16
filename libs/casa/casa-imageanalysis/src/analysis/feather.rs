// SPDX-License-Identifier: LGPL-3.0-or-later
//! Combine interferometric and low-resolution image planes in Fourier space.

use std::{io, path::Path};

use casa_coordinates::{CoordinateModel, CoordinateSystem, CoordinateType};
use casa_core::{ArrayD, Value, cancellation::Cancellation};
use casa_fft::Fft2;
use casa_tables::{Table, TableOptions};
use ndarray::{Array2, IxDyn, ShapeBuilder, Zip};
use num_complex::Complex32;

use super::axes::direction_plane_axes;
use super::image_output::Destination;
use super::selected_image::{check, publish};
use super::{SPEED_OF_LIGHT_M_S, ensure_outfile_does_not_alias_input, patch_saved_coords_keyword};
use crate::plane::PlaneIndex;
use crate::regrid::{RegridTemplate, Regridded, regrid_direction, regrid_direction_and_frequency};
use crate::{FeatherRequest, FeatherSummary};
use casa_images::resample::RegridMethod;
use casa_images::{
    AnyPagedImage, GaussianBeam, ImageBeamSet, ImageError, PagedImage, SubImage, TempImage,
};

/// Feather high- and low-resolution images on the high-resolution grid.
pub fn feather(request: &FeatherRequest) -> Result<FeatherSummary, ImageError> {
    feather_with_cancellation(request, None)
}

/// Feather images with cooperative cancellation during regridding and Fourier
/// combination, up to acceptance of the staged output.
///
/// # Errors
/// Returns [`ImageError::Interrupted`] on cancellation or the same errors as [`feather`].
pub fn feather_with_cancellation(
    request: &FeatherRequest,
    cancellation: Option<&Cancellation>,
) -> Result<FeatherSummary, ImageError> {
    check(cancellation)?;
    let high = AnyPagedImage::open(&request.highres)?;
    check(cancellation)?;
    let low = AnyPagedImage::open(&request.lowres)?;
    match (&high, &low) {
        (AnyPagedImage::Float32(high), AnyPagedImage::Float32(low)) => {
            feather_typed(high, low, request, cancellation)
        }
        _ => Err(ImageError::InvalidMetadata(
            "feather tutorial support currently requires f32 high/low images".to_string(),
        )),
    }
}

fn feather_typed(
    high: &PagedImage<f32>,
    low: &PagedImage<f32>,
    request: &FeatherRequest,
    cancellation: Option<&Cancellation>,
) -> Result<FeatherSummary, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(invalid("feather requires an output image name"));
    }
    let destination = std::path::absolute(&request.imagename).map_err(output_io)?;
    check_output(request, &destination)?;
    let destination = Destination::inspect(&destination, request.overwrite)?;
    let high_shape = high.shape().to_vec();
    let high_info = high.image_info()?;
    let low_info = low.image_info()?;
    let high_beams = &high_info.beam_set;
    let low_beams = &low_info.beam_set;
    if high_beams.is_empty() || low_beams.is_empty() {
        return Err(invalid("feather requires restoring beams on both images"));
    }
    let mut template = RegridTemplate::of(high);
    check(cancellation)?;
    let low_regridded = if high_beams.is_multi() || low_beams.is_multi() {
        // CASA pairs channel and polarization planes by pixel index before it
        // regrids the low-resolution sky plane. Retain those low-image axes.
        let paired_shape = pair_nonspatial_axes(&mut template, low)?;
        let paired = SubImage::new(low, vec![0; low.ndim()], paired_shape)?;
        regrid_direction(&paired, &template, RegridMethod::Linear, cancellation)?
    } else {
        regrid_low_single_beam(low, &mut template, cancellation)?
    };
    let Regridded {
        data: mut low_data,
        mask: low_mask,
        ..
    } = low_regridded;
    let origin = vec![0; high.ndim()];
    check(cancellation)?;
    let mut high_data = high.get_slice(&origin, &high_shape)?;
    check(cancellation)?;
    let high_mask = high.get_mask_slice(&origin, &high_shape, &vec![1; high.ndim()])?;
    let low_mask_name = low.default_mask_name();
    let low_mask = low_mask_name.as_ref().map(|_| low_mask);
    // CASA copies each default mask and replaces its invalid samples with zero
    // before they can contribute to the Fourier transform.
    check(cancellation)?;
    clear_masked_pixels(&mut high_data, high_mask.as_ref());
    check(cancellation)?;
    clear_masked_pixels(&mut low_data, low_mask.as_ref());
    if high_shape.len() < 2 {
        return Err(ImageError::InvalidMetadata(
            "feather requires at least two direction axes".to_string(),
        ));
    }
    // Feathered in the direction plane, wherever its axes are.
    let direction = direction_plane_axes(high)?;
    let planes = PlaneIndex::new(&high_shape, direction);
    let nx = high_shape[direction[0]];
    let ny = high_shape[direction[1]];
    let common = high_beams
        .single_beam()
        .zip(low_beams.single_beam())
        .map(|beams| {
            plane_transfer(
                [nx, ny],
                beams,
                high.coordinates(),
                0,
                request.into(),
                cancellation,
            )
        })
        .transpose()?;
    let beam_axes =
        [CoordinateType::Spectral, CoordinateType::Stokes].map(|kind| high.find_axis(kind));
    let mut output_data = ArrayD::<f32>::zeros(IxDyn(&high_shape).f());
    let mut output_mask = ArrayD::<bool>::from_elem(IxDyn(&high_shape).f(), true);
    for plane in 0..planes.count() {
        check(cancellation)?;
        let plane_filter;
        let transfer = if let Some(common) = &common {
            common
        } else {
            let [channel, stokes] =
                beam_axes.map(|axis| axis.map_or(0, |axis| planes.pixel(plane, axis)));
            let hi_beam = plane_beam(high_beams, channel, stokes)?;
            let lo_beam = plane_beam(low_beams, channel, stokes)?;
            plane_filter = plane_transfer(
                [nx, ny],
                (hi_beam, lo_beam),
                high.coordinates(),
                channel,
                request.into(),
                cancellation,
            )?;
            &plane_filter
        };
        let image_plane = combine_planes(
            planes.view(plane, &high_data),
            planes.view(plane, &low_data),
            transfer,
            cancellation,
        )?;
        Zip::from(planes.view_mut(plane, &mut output_data))
            .and(&image_plane)
            .for_each(|out, value| *out = value.re);
    }
    check(cancellation)?;
    clear_masked_pixels(&mut output_data, high_mask.as_ref().or(low_mask.as_ref()));
    for mask in [high_mask.as_ref(), low_mask.as_ref()]
        .into_iter()
        .flatten()
    {
        check(cancellation)?;
        Zip::from(&mut output_mask)
            .and(mask)
            .for_each(|out, valid| {
                *out = *out && *valid;
            });
    }
    check(cancellation)?;
    let mut output = TempImage::<f32>::new(
        high_shape.clone(),
        high.coordinates().clone(),
        casa_lattices::TempStoragePolicy::Auto {
            memory_budget_bytes: 64 * 1024 * 1024,
            scratch: casa_lattices::ScratchSpace::SystemTemp,
        },
    )?;
    let legacy_coordinates = high.table().keywords().get("coords").cloned();
    output.set_units(high.units())?;
    output.set_image_info(&high_info)?;
    output.set_misc_info(high.misc_info())?;
    output.put_slice(&output_data, &vec![0; output.ndim()])?;
    check(cancellation)?;
    if let Some(name) = high.default_mask_name().or(low_mask_name) {
        output.put_mask(&name, &output_mask)?;
        output.set_default_mask(&name)?;
    }
    check(cancellation)?;
    let stage = tempfile::Builder::new()
        .prefix(".casa-rs-feather-")
        .tempdir_in(
            destination
                .path()
                .parent()
                .ok_or(ImageError::NotPersistent)?,
        )
        .map_err(output_io)?;
    let product = stage.path().join("image");
    output.save_as(&product)?;
    check(cancellation)?;
    if let Some(Value::Record(coords)) = legacy_coordinates {
        patch_saved_coords_keyword(&product, coords)?;
    }
    let mut valid_pixels = 0;
    for batch in output_mask
        .as_slice_memory_order()
        .expect("contiguous feather output mask")
        .chunks(PIXEL_BATCH)
    {
        check(cancellation)?;
        valid_pixels += batch.iter().filter(|value| **value).count();
    }
    publish(&destination, stage, &product, cancellation, |existing| {
        require_image(existing, destination.path())
    })?;
    Ok(FeatherSummary {
        highres: request.highres.display().to_string(),
        lowres: request.lowres.display().to_string(),
        imagename: request.imagename.display().to_string(),
        shape: high_shape,
        sdfactor: request.sdfactor,
        valid_pixels,
    })
}

fn clear_masked_pixels(data: &mut ArrayD<f32>, mask: Option<&ArrayD<bool>>) {
    if let Some(mask) = mask {
        Zip::from(data).and(mask).for_each(|value, valid| {
            if !valid {
                *value = 0.0;
            }
        });
    }
}

fn check_output(request: &FeatherRequest, destination: &Path) -> Result<(), ImageError> {
    for input in [&request.highres, &request.lowres] {
        ensure_outfile_does_not_alias_input(destination, input)?;
        if input
            .canonicalize()
            .ok()
            .zip(
                destination
                    .parent()
                    .and_then(|parent| parent.canonicalize().ok()),
            )
            .is_some_and(|(input, parent)| parent.starts_with(input))
        {
            return Err(invalid("feather output must be outside both input images"));
        }
    }
    match destination.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(output_io(error)),
        Ok(_) if !request.overwrite => Err(invalid(format!(
            "feather output already exists: {}",
            destination.display()
        ))),
        Ok(_) => require_image(destination, destination),
    }
}

fn require_image(entry: &Path, destination: &Path) -> Result<(), ImageError> {
    if entry
        .symlink_metadata()
        .is_ok_and(|metadata| metadata.is_dir())
        && Table::open_metadata_only(TableOptions::new(entry))
            .is_ok_and(|table| table.info().table_type == "Image")
    {
        Ok(())
    } else {
        Err(invalid(format!(
            "{} is not a CASA image directory",
            destination.display()
        )))
    }
}

fn output_io(error: io::Error) -> ImageError {
    ImageError::Io(error.to_string())
}

fn regrid_low_single_beam(
    low: &PagedImage<f32>,
    template: &mut RegridTemplate,
    cancellation: Option<&Cancellation>,
) -> Result<Regridded<f32>, ImageError> {
    // CASA Feather::setSDImage linearly regrids across (dir_x, dir_y, spectral),
    // so rest-frequency differences must not block feathering matching cubes or
    // 1-channel continuum planes.
    if let (Some(target), Some(source)) = (
        template
            .coordinates
            .find_coordinate(CoordinateType::Spectral),
        low.coordinates().find_coordinate(CoordinateType::Spectral),
    ) && let [Some(out_axis), Some(in_axis)] = [
        template
            .coordinates
            .coordinate_pixel_axes(target)
            .and_then(|axes| axes.first().copied().flatten()),
        low.coordinates()
            .coordinate_pixel_axes(source)
            .and_then(|axes| axes.first().copied().flatten()),
    ] {
        let low_nchan = low.shape()[in_axis];
        let high_nchan = template.shape[out_axis];
        // Rest frequency labels velocities, not the grid of sky frequencies.
        // Normalize it on the temporary template before testing equivalence,
        // so a metadata-only difference cannot erode an aligned mask.
        if let (CoordinateModel::Spectral(high_spec), CoordinateModel::Spectral(low_spec)) = (
            template.coordinates.coordinate(target),
            low.coordinates().coordinate(source),
        ) && high_spec.world_frequency_ref() == low_spec.world_frequency_ref()
            && let Ok(patched) = high_spec
                .clone()
                .with_replaced_rest_frequency(low_spec.rest_frequency())
        {
            template
                .coordinates
                .replace_coordinate(target, CoordinateModel::Spectral(Box::new(patched)));
        }
        if low_nchan >= 2 && high_nchan >= 2 {
            return regrid_direction_and_frequency(
                low,
                template,
                RegridMethod::Linear,
                cancellation,
            );
        }
    }
    regrid_direction(low, template, RegridMethod::Linear, cancellation)
}

fn pair_nonspatial_axes(
    template: &mut RegridTemplate,
    low: &PagedImage<f32>,
) -> Result<Vec<usize>, ImageError> {
    let mut paired_shape = low.shape().to_vec();
    for kind in [CoordinateType::Spectral, CoordinateType::Stokes] {
        let (Some(target), Some(source)) = (
            template.coordinates.find_coordinate(kind),
            low.coordinates().find_coordinate(kind),
        ) else {
            continue;
        };
        let [Some(output_axis), Some(input_axis)] = [
            template
                .coordinates
                .coordinate_pixel_axes(target)
                .and_then(|axes| axes.first().copied().flatten()),
            low.coordinates()
                .coordinate_pixel_axes(source)
                .and_then(|axes| axes.first().copied().flatten()),
        ] else {
            continue;
        };
        if template.shape[output_axis] > low.shape()[input_axis] {
            return Err(invalid(
                "per-plane feather requires a low-resolution plane for each high-resolution plane",
            ));
        }
        paired_shape[input_axis] = template.shape[output_axis];
        template
            .coordinates
            .replace_coordinate(target, low.coordinates().coordinate(source).clone());
    }
    Ok(paired_shape)
}

fn plane_beam(
    beams: &ImageBeamSet,
    channel: usize,
    stokes: usize,
) -> Result<GaussianBeam, ImageError> {
    if (beams.n_channels() != 1 && channel >= beams.n_channels())
        || (beams.n_stokes() != 1 && stokes >= beams.n_stokes())
    {
        return Err(invalid(
            "restoring beam set does not conform to the image planes",
        ));
    }
    let beam = *beams.beam(channel, stokes);
    if beam.is_null() {
        return Err(invalid("a feather plane is missing its restoring beam"));
    }
    Ok(beam)
}

/// Fourier combination settings shared by feather and SDINT.
#[derive(Clone, Copy)]
pub struct FeatherOptions {
    /// Relative gain of the low-resolution plane.
    pub sdfactor: f32,
    /// Effective dish diameter in metres.
    pub effdishdiam: f32,
    /// Apply the nominal dish filter when no diameter is given.
    pub lowpassfiltersd: bool,
}
impl From<&FeatherRequest> for FeatherOptions {
    fn from(r: &FeatherRequest) -> Self {
        Self {
            sdfactor: r.sdfactor,
            effdishdiam: r.effdishdiam,
            lowpassfiltersd: r.lowpassfiltersd,
        }
    }
}

/// Combine aligned, x-major sky planes on a common grid.
///
/// # Errors
/// Returns an error for invalid dimensions, beams, or filter geometry.
pub fn feather_plane(
    shape: [usize; 2],
    high: &[f32],
    low: &[f32],
    beams: (GaussianBeam, GaussianBeam),
    coordinates: &CoordinateSystem,
    channel: usize,
    options: FeatherOptions,
) -> Result<Vec<f32>, ImageError> {
    if shape.contains(&0) || beams.0.is_null() || beams.1.is_null() {
        return Err(invalid("invalid feather geometry"));
    }
    let high = ndarray::ArrayView2::from_shape(shape, high)
        .map_err(|_| invalid("invalid high-resolution shape"))?;
    let low = ndarray::ArrayView2::from_shape(shape, low)
        .map_err(|_| invalid("invalid low-resolution shape"))?;
    let transfer = plane_transfer(shape, beams, coordinates, channel, options, None)?;
    Ok(combine_planes(high, low, &transfer, None)?
        .iter()
        .map(|z| z.re)
        .collect())
}

fn combine_planes(
    high: ndarray::ArrayView2<'_, f32>,
    low: ndarray::ArrayView2<'_, f32>,
    transfer: &PlaneTransfer,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    let (nx, ny) = high.dim();
    check(cancellation)?;
    let high_fft = centered_fft2(&high.mapv(|value| Complex32::new(value, 0.0)), cancellation)?;
    let low_fft = centered_fft2(&low.mapv(|value| Complex32::new(value, 0.0)), cancellation)?;
    let mut combined = Array2::<Complex32>::zeros((nx, ny));
    for x in 0..nx {
        for start in (0..ny).step_by(PIXEL_BATCH) {
            check(cancellation)?;
            for y in start..(start + PIXEL_BATCH).min(ny) {
                let high_weight = transfer.crossover[(x, y)];
                let low_value = transfer
                    .low_filter
                    .as_ref()
                    .map_or(low_fft[(x, y)], |filter| low_fft[(x, y)] * filter[(x, y)]);
                combined[(x, y)] = high_fft[(x, y)] * high_weight + low_value * transfer.low_scale;
            }
            #[cfg(feature = "selected-image-test-hooks")]
            crate::selected_image_test_hooks::observe(
                crate::selected_image_test_hooks::Checkpoint::FeatherCombineBlock,
            );
        }
    }
    let image_plane = centered_ifft2(&combined, cancellation)?;

    Ok(image_plane)
}

struct PlaneTransfer {
    crossover: Array2<Complex32>,
    low_filter: Option<Array2<Complex32>>,
    low_scale: f32,
}

fn plane_transfer(
    shape: [usize; 2],
    (high, low): (GaussianBeam, GaussianBeam),
    coordinates: &CoordinateSystem,
    channel: usize,
    request: FeatherOptions,
    cancellation: Option<&Cancellation>,
) -> Result<PlaneTransfer, ImageError> {
    let (low, low_filter) =
        single_dish_filter(shape, low, coordinates, channel, request, cancellation)?;
    let crossover = feather_crossover_weight(shape[0], shape[1], low, coordinates, cancellation)?;
    let low_scale = request.sdfactor * (high.area() / low.area()) as f32;
    Ok(PlaneTransfer {
        crossover,
        low_filter,
        low_scale,
    })
}

fn single_dish_filter(
    [nx, ny]: [usize; 2],
    low_beam: GaussianBeam,
    coordinates: &CoordinateSystem,
    channel: usize,
    request: FeatherOptions,
    cancellation: Option<&Cancellation>,
) -> Result<(GaussianBeam, Option<Array2<Complex32>>), ImageError> {
    if !request.effdishdiam.is_finite() {
        return Err(invalid("effective dish diameter must be finite"));
    }
    if request.effdishdiam <= 0.0 && !request.lowpassfiltersd {
        return Ok((low_beam, None));
    }
    let frequency = coordinates
        .find_coordinate(CoordinateType::Spectral)
        .map(|index| coordinates.coordinate(index))
        .and_then(|model| match model {
            CoordinateModel::Spectral(spectral) => Some(spectral),
            _ => None,
        })
        .ok_or_else(|| invalid("single-dish filtering requires a spectral coordinate"))?
        .world_frequency_hz(channel as f64)?;
    if !frequency.is_finite() || frequency <= 0.0 || low_beam.is_null() {
        return Err(invalid(
            "single-dish filtering requires a positive frequency and a restoring beam",
        ));
    }
    let diffraction = 1.22 * SPEED_OF_LIGHT_M_S / frequency;
    let diameter = if request.effdishdiam > 0.0 {
        request.effdishdiam
    } else {
        (diffraction / low_beam.major) as f32
    };
    let width = diffraction / f64::from(diameter);
    let target = GaussianBeam::new(width, width, 0.0);
    let kernel = dish_kernel(target, low_beam)?;
    let mut psf = gaussian_psf(nx, ny, kernel, coordinates, cancellation)?;
    // Sum in the same first-axis-fastest order as the transposed PSF.
    let transpose = psf.t();
    let mut values = transpose.iter();
    let mut volume = 0.0_f32;
    for _ in (0..psf.len()).step_by(PIXEL_BATCH) {
        check(cancellation)?;
        volume = values
            .by_ref()
            .take(PIXEL_BATCH)
            .fold(volume, |sum, value| sum + value.re);
    }
    if !volume.is_finite() || volume == 0.0 {
        return Err(invalid(
            "single-dish smoothing kernel has zero or nonfinite volume",
        ));
    }
    map_filter(&mut psf, cancellation, |value| value / volume)?;
    // The CASA real FFT convolution flips by ceil(n/2) on its way back
    // to the image, placing the kernel one pixel earlier on odd axes.
    let psf = shifted_plane(&psf, [nx % 2, ny % 2], cancellation)?;
    Ok((target, Some(centered_fft2(&psf, cancellation)?)))
}

fn dish_kernel(target: GaussianBeam, low: GaussianBeam) -> Result<GaussianBeam, ImageError> {
    let error = || {
        invalid("beam from the effective diameter is smaller than the original single-dish beam")
    };
    if target.major < low.major {
        // GaussianDeconvolver returns the original beam as the kernel when it
        // classifies a nearly unresolved difference as a point source.
        let (sin, cos) = low.position_angle.sin_cos();
        let minor_limit = 0.1 * target.major.min(low.minor).powi(2);
        let alpha = target.major.powi(2) - (low.major * cos).powi(2) - (low.minor * sin).powi(2);
        let beta = target.major.powi(2) - (low.major * sin).powi(2) - (low.minor * cos).powi(2);
        return if alpha > -minor_limit && beta > -minor_limit {
            Ok(low)
        } else {
            Err(error())
        };
    }
    Ok(target
        .deconvolving_beam(low)
        .map_err(|_| error())?
        .unwrap_or(low))
}

fn invalid(message: impl Into<String>) -> ImageError {
    ImageError::InvalidMetadata(message.into())
}

fn feather_crossover_weight(
    nx: usize,
    ny: usize,
    low_beam: GaussianBeam,
    coordinates: &CoordinateSystem,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    let psf = gaussian_psf(nx, ny, low_beam, coordinates, cancellation)?;
    // The crossover PSF is made by convolving an impulse at 2*(n/4),
    // with integer division, instead of the usual FFT origin at n/2.
    let crossover_shift = |size| size / 2 - 2 * (size / 4) + size % 2;
    let psf = shifted_plane(
        &psf,
        [crossover_shift(nx), crossover_shift(ny)],
        cancellation,
    )?;
    let mut transformed = centered_fft2(&psf, cancellation)?;
    let mut peak = 0.0_f32;
    for batch in transformed
        .as_slice()
        .expect("contiguous FFT")
        .chunks(PIXEL_BATCH)
    {
        check(cancellation)?;
        peak = batch.iter().map(|value| value.norm()).fold(peak, f32::max);
    }
    let peak = peak.max(1.0e-20);
    map_filter(&mut transformed, cancellation, |value| {
        Complex32::new(1.0, 0.0) - value / peak
    })?;
    Ok(transformed)
}

const PIXEL_BATCH: usize = 4096;

fn gaussian_psf(
    nx: usize,
    ny: usize,
    beam: GaussianBeam,
    coordinates: &CoordinateSystem,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    let mut psf = Array2::<Complex32>::zeros((nx, ny));
    let (x_inc, y_inc, x_ref, y_ref) = direction_axis_geometry(coordinates)?;
    let major_width = beam.major.abs().max(1.0e-12);
    let minor_width = beam.minor.abs().max(1.0e-12);
    let major_scale = 4.0 * std::f64::consts::LN_2 / major_width.powi(2);
    let minor_scale = 4.0 * std::f64::consts::LN_2 / minor_width.powi(2);
    let pa = beam.position_angle + std::f64::consts::FRAC_PI_2;
    let cos_pa = pa.cos();
    let sin_pa = pa.sin();
    for x in 0..nx {
        for start in (0..ny).step_by(PIXEL_BATCH) {
            check(cancellation)?;
            for y in start..(start + PIXEL_BATCH).min(ny) {
                let dx = (x as f64 - x_ref) * x_inc.abs();
                let dy = (y as f64 - y_ref) * y_inc.abs();
                let major = dx * cos_pa + dy * sin_pa;
                let minor = -dx * sin_pa + dy * cos_pa;
                let radius = major_scale * major.powi(2) + minor_scale * minor.powi(2);
                let value = if radius < 20.0 {
                    (-radius).exp() as f32
                } else {
                    0.0
                };
                psf[(x, y)] = Complex32::new(value, 0.0);
            }
            #[cfg(feature = "selected-image-test-hooks")]
            crate::selected_image_test_hooks::observe(
                crate::selected_image_test_hooks::Checkpoint::FeatherFilterBlock,
            );
        }
    }
    Ok(psf)
}

fn direction_axis_geometry(
    coordinates: &CoordinateSystem,
) -> Result<(f64, f64, f64, f64), ImageError> {
    let direction_index = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| ImageError::InvalidMetadata("missing direction coordinate".to_string()))?;
    let coordinate = coordinates.coordinate(direction_index);
    let increments = coordinate.increment();
    let reference_pixel = coordinate.reference_pixel();
    if increments.len() < 2 {
        return Err(ImageError::InvalidMetadata(
            "direction coordinate has fewer than two axes".to_string(),
        ));
    }
    if reference_pixel.len() < 2 {
        return Err(ImageError::InvalidMetadata(
            "direction coordinate has fewer than two reference pixels".to_string(),
        ));
    }
    Ok((
        increments[0],
        increments[1],
        reference_pixel[0],
        reference_pixel[1],
    ))
}

fn centered_fft2(
    input: &Array2<Complex32>,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    check(cancellation)?;
    let mut shifted = shift2(input, true, cancellation)?;
    check(cancellation)?;
    let mut fft = Fft2::<f32>::with_threads([shifted.shape()[0], shifted.shape()[1]], 1)
        .expect("valid feather FFT shape");
    fft.transform(
        shifted.as_slice_mut().expect("contiguous feather plane"),
        false,
    )
    .expect("valid feather FFT plan");
    check(cancellation)?;
    shift2(&shifted, false, cancellation)
}

fn centered_ifft2(
    input: &Array2<Complex32>,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    check(cancellation)?;
    let mut shifted = shift2(input, true, cancellation)?;
    check(cancellation)?;
    let mut fft = Fft2::<f32>::with_threads([shifted.shape()[0], shifted.shape()[1]], 1)
        .expect("valid feather FFT shape");
    fft.transform(
        shifted.as_slice_mut().expect("contiguous feather plane"),
        true,
    )
    .expect("valid feather FFT plan");
    check(cancellation)?;
    let scale = 1.0 / (input.shape()[0] * input.shape()[1]) as f32;
    map_filter(&mut shifted, cancellation, |value| value * scale)?;
    shift2(&shifted, false, cancellation)
}

fn map_filter(
    filter: &mut Array2<Complex32>,
    cancellation: Option<&Cancellation>,
    map: impl Fn(Complex32) -> Complex32,
) -> Result<(), ImageError> {
    for batch in filter
        .as_slice_mut()
        .expect("contiguous filter")
        .chunks_mut(PIXEL_BATCH)
    {
        check(cancellation)?;
        for value in batch {
            *value = map(*value);
        }
    }
    Ok(())
}

fn shift2(
    input: &Array2<Complex32>,
    inverse: bool,
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    let [x, y] =
        [input.shape()[0], input.shape()[1]].map(|n| if inverse { n / 2 } else { n.div_ceil(2) });
    shifted_plane(input, [x, y], cancellation)
}

fn shifted_plane(
    input: &Array2<Complex32>,
    [x_shift, y_shift]: [usize; 2],
    cancellation: Option<&Cancellation>,
) -> Result<Array2<Complex32>, ImageError> {
    let (nx, ny) = input.dim();
    let mut shifted = Vec::with_capacity(input.len());
    for x in 0..nx {
        let source_x = (x + x_shift) % nx;
        for start in (0..ny).step_by(PIXEL_BATCH) {
            check(cancellation)?;
            shifted.extend(
                (start..(start + PIXEL_BATCH).min(ny))
                    .map(|y| input[(source_x, (y + y_shift) % ny)]),
            );
        }
    }
    Ok(Array2::from_shape_vec((nx, ny), shifted).expect("valid FFT shape"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate, StokesCoordinate,
        StokesType,
    };
    use casa_core::measures::{direction::DirectionRef, frequency::FrequencyRef};
    use casa_images::ImageInfo;

    fn make_feather_test_image(
        path: &Path,
        nchan: usize,
        rest_freq_hz: f64,
        beam_arcsec: f64,
        amplitude: f32,
    ) {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [1.0, 0.5],
            [-1.0e-5, 1.0e-5],
            [8.0, 8.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            115.2712e9,
            2.5e5,
            0.0,
            rest_freq_hz,
        ));
        let shape = [16, 16, 1, nchan];
        let mut img = PagedImage::<f32>::create(shape.to_vec(), coords, path).unwrap();
        let rad = beam_arcsec * std::f64::consts::PI / (180.0 * 3600.0);
        img.set_image_info(&ImageInfo {
            beam_set: ImageBeamSet::new(GaussianBeam::new(rad, rad, 0.0)),
            ..ImageInfo::default()
        })
        .unwrap();
        img.set_units("Jy/beam").unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&shape).f(), |idx| {
            let dx = idx[0] as f32 - 8.0;
            let dy = idx[1] as f32 - 8.0;
            let chan = idx[3] as f32 + 1.0;
            amplitude * chan * (-0.5 * (dx * dx + dy * dy) / 6.0).exp()
        });
        img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
        img.save().unwrap();
    }

    fn assert_close_outputs(a: &Path, b: &Path) {
        let ia = PagedImage::<f32>::open(a).unwrap();
        let ib = PagedImage::<f32>::open(b).unwrap();
        let da = ia.get().unwrap();
        let db = ib.get().unwrap();
        let max_diff = da
            .iter()
            .zip(db.iter())
            .map(|(&x, &y)| (x - y).abs())
            .fold(0.0f32, f32::max);
        assert!(max_diff < 1e-5, "max_diff={max_diff}");
    }

    fn run_feather(out: &Path, high: &Path, low: &Path) {
        feather(&FeatherRequest {
            imagename: out.to_path_buf(),
            highres: high.to_path_buf(),
            lowres: low.to_path_buf(),
            sdfactor: 1.0,
            effdishdiam: -1.0,
            lowpassfiltersd: false,
            overwrite: true,
        })
        .unwrap();
    }

    #[test]
    fn feather_accepts_small_rest_frequency_difference_on_spectral_cube() {
        let dir = tempfile::tempdir().unwrap();
        let high = dir.path().join("high.image");
        let low_same = dir.path().join("low_same.image");
        let low_diff = dir.path().join("low_diff.image");
        let out_same = dir.path().join("out_same.image");
        let out_diff = dir.path().join("out_diff.image");

        make_feather_test_image(&high, 3, 115.271_201_8e9, 4.0, 1.0);
        make_feather_test_image(&low_same, 3, 115.271_201_8e9, 12.0, 0.8);
        make_feather_test_image(&low_diff, 3, 115.271_204_0e9, 12.0, 0.8);

        run_feather(&out_same, &high, &low_same);
        run_feather(&out_diff, &high, &low_diff);

        assert_close_outputs(&out_same, &out_diff);
    }

    #[test]
    fn feather_accepts_rest_frequency_difference_on_single_channel_continuum() {
        let dir = tempfile::tempdir().unwrap();
        let high = dir.path().join("high1.image");
        let low_same = dir.path().join("low1_same.image");
        let low_diff = dir.path().join("low1_diff.image");
        let out_same = dir.path().join("out1_same.image");
        let out_diff = dir.path().join("out1_diff.image");

        make_feather_test_image(&high, 1, 115.271_201_8e9, 4.0, 1.0);
        make_feather_test_image(&low_same, 1, 115.271_201_8e9, 12.0, 0.8);
        make_feather_test_image(&low_diff, 1, 115.271_204_0e9, 12.0, 0.8);

        run_feather(&out_same, &high, &low_same);
        run_feather(&out_diff, &high, &low_diff);

        assert_close_outputs(&out_same, &out_diff);
    }
}
