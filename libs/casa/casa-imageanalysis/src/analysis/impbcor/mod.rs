// SPDX-License-Identifier: LGPL-3.0-or-later
//! Primary-beam correction of a selected image lattice.

pub(super) mod beam;

use std::fs;
use std::io;
use std::ops::{Div, Mul};
use std::path::{Path, PathBuf};

use casa_coordinates::CoordinateType;
use casa_core::{ArrayD, RecordValue, Value, cancellation::Cancellation};
use casa_tables::{Table, TableOptions};
use ndarray::{ShapeBuilder, Zip};

use super::axes::StridedSection;
use super::image_output::Destination;
use super::imsubimage::{
    SubimagePlan, SubimageRegion, read_window::PixelSections, region::SubimageSelection,
};
use super::is_fits_file;
use super::selected_image::{SelectedMask, check, merge_mask_tile, prepare_mask, publish};
use crate::{ImpbcorRequest, ImportFitsRequest, PbcorBeam, PbcorRegion, PbcorSummary, importfits};
use beam::BeamLayout;
use casa_images::{AnyPagedImage, ImageError, ImagePixel, PagedImage};

pub(super) fn run(
    request: &ImpbcorRequest,
    cancellation: Option<&Cancellation>,
) -> Result<PbcorSummary, ImageError> {
    check(cancellation)?;
    let correction = Correction::parse(&request.mode)?;
    let destination = Destination::inspect(&destination(request)?, request.overwrite)?;
    let input = import_fits_for_reading(&request.imagename)?;
    let image = AnyPagedImage::open(
        input
            .as_ref()
            .map_or(request.imagename.as_path(), |(_, path)| path),
    )?;
    let beam_path = match &request.pbimage {
        PbcorBeam::Image(path) => Some(path.as_path()),
        PbcorBeam::Pixels(_) => None,
    };
    check(cancellation)?;
    let converted = beam_path
        .map(import_fits_for_reading)
        .transpose()?
        .flatten();
    let beam = beam_path
        .map(|path| AnyPagedImage::open(converted.as_ref().map_or(path, |(_, path)| path)))
        .transpose()?;
    match (&image, &beam) {
        (AnyPagedImage::Float32(image), Some(AnyPagedImage::Float32(beam))) => run_typed(
            image,
            Some(beam),
            request,
            correction,
            &destination,
            cancellation,
        ),
        (AnyPagedImage::Float64(image), Some(AnyPagedImage::Float64(beam))) => run_typed(
            image,
            Some(beam),
            request,
            correction,
            &destination,
            cancellation,
        ),
        (AnyPagedImage::Float32(image), None) => {
            run_typed(image, None, request, correction, &destination, cancellation)
        }
        (AnyPagedImage::Float64(image), None) => {
            run_typed(image, None, request, correction, &destination, cancellation)
        }
        _ => Err(ImageError::InvalidMetadata(
            "impbcor requires matching real-valued image pixel types".into(),
        )),
    }
}

fn import_fits_for_reading(
    path: &Path,
) -> Result<Option<(tempfile::TempDir, PathBuf)>, ImageError> {
    if !path.is_file() || !is_fits_file(path)? {
        return Ok(None);
    }
    let stage = tempfile::tempdir().map_err(output_error)?;
    let imagename = stage.path().join("image");
    importfits(&ImportFitsRequest {
        fitsimage: path.to_path_buf(),
        imagename: imagename.clone(),
        zeroblanks: false,
        ..ImportFitsRequest::default()
    })?;
    Ok(Some((stage, imagename)))
}

fn run_typed<T>(
    image: &PagedImage<T>,
    pb: Option<&PagedImage<T>>,
    request: &ImpbcorRequest,
    correction: Correction,
    destination: &Destination,
    cancellation: Option<&Cancellation>,
) -> Result<PbcorSummary, ImageError>
where
    T: ImagePixel + Into<f64> + From<f32> + Copy + Mul<Output = T> + Div<Output = T>,
{
    check(cancellation)?;
    let record = region_record(image, request.region.as_ref())?;
    let region = match request.region.as_ref() {
        Some(PbcorRegion::Text(text)) if record.is_none() && !text.trim().is_empty() => {
            Some(SubimageRegion::Text(text))
        }
        _ => record.as_ref().map(SubimageRegion::Record),
    };
    if region.is_some() {
        let supplied = |value: Option<&str>| value.is_some_and(|text| !text.trim().is_empty());
        if supplied(request.box_selection.as_deref()) {
            return Err(ImageError::CasaSelection(
                "box and regionPtr cannot be simultaneously specified".into(),
            ));
        }
        if supplied(request.chans.as_deref()) || supplied(request.stokes.as_deref()) {
            return Err(ImageError::CasaSelection(
                "regionPtr and regionName, chans, and/or stokes cannot be simultaneously specified"
                    .into(),
            ));
        }
    }
    let chans = request.chans.as_deref().map(str::trim).filter(|text| {
        !text.eq_ignore_ascii_case("ALL") && image.find_axis(CoordinateType::Spectral).is_some()
    });
    let stokes = normalize_stokes(image, request.stokes.as_deref());
    let box_pixels = request
        .box_selection
        .as_deref()
        .filter(|text| !text.trim().is_empty())
        .map(|text| normalize_box(image, text))
        .transpose()?;
    let selection = SubimageSelection::resolve(
        image,
        box_pixels.as_deref(),
        region,
        chans,
        stokes.as_deref(),
    )?;
    if selection.has_multiple_regions {
        return Err(ImageError::CasaSelection(
            "Only a single n-dimensional rectangular region is supported".into(),
        ));
    }
    let (beam, layout, pb_label) = match (&request.pbimage, pb) {
        (PbcorBeam::Pixels(values), _) => (
            Beam::Pixels(values),
            BeamLayout::for_array(image, values.shape())?,
            format!("floating-point beam array {:?}", values.shape()),
        ),
        (PbcorBeam::Image(path), Some(beam)) => (
            Beam::Image(beam),
            BeamLayout::for_image(image, beam)?,
            path.display().to_string(),
        ),
        _ => unreachable!("a named primary beam was opened before execution"),
    };
    let coords = match image.table().keywords().get("coords") {
        Some(Value::Record(record)) => Some(record.clone()),
        _ => None,
    };
    let plan = SubimagePlan::from_selection(image, coords, selection, false, &[], None)?;
    let stride = vec![1; image.ndim()];
    let selected = StridedSection {
        start: &plan.selection.start,
        shape: &plan.selection.shape,
        stride: &stride,
    };
    let mask = prepare_mask(
        image,
        &selected,
        request.mask.as_deref(),
        request.stretch,
        Some(destination.path()),
        cancellation,
    )?;
    let stage = destination.stage(".casa-rs-selected-image-")?;
    let product = stage.path().join("image");
    let mut output = PagedImage::<T>::create(plan.shape.clone(), plan.coordinates, &product)?;
    if let Some(record) = plan.coordinate_record {
        output.set_coords_record_keyword(record);
    }
    output.set_units(image.units())?;
    output.set_image_info(&plan.image_info)?;
    output.set_misc_info(image.misc_info())?;
    let reader = PixelSections {
        image,
        selection: &plan.selection,
        mask: None,
    };
    let valid_pixels = correct_tiles(
        reader,
        (beam, layout),
        (correction, request.cutoff as f32),
        (&selected, mask.as_ref()),
        &mut output,
        cancellation,
    )?;
    check(cancellation)?;
    write_history(&mut output, request, &pb_label)?;
    output.save()?;
    drop(output);
    publish(destination, stage, &product, cancellation, |existing| {
        require_image_or_empty(existing, destination.path())
    })?;
    Ok(PbcorSummary {
        imagename: request.imagename.display().to_string(),
        pbimage: pb_label,
        outfile: request.outfile.display().to_string(),
        mode: request.mode.clone(),
        cutoff: request.cutoff,
        shape: plan.shape,
        units: image.units().to_owned(),
        valid_pixels,
    })
}

enum Beam<'a, T: ImagePixel> {
    Pixels(&'a ArrayD<f64>),
    Image(&'a PagedImage<T>),
}

fn correct_tiles<T>(
    reader: PixelSections<'_, T>,
    (beam, layout): (Beam<'_, T>, BeamLayout),
    (correction, cutoff): (Correction, f32),
    (selected, explicit): (&StridedSection<'_>, Option<&ArrayD<bool>>),
    output: &mut PagedImage<T>,
    cancellation: Option<&Cancellation>,
) -> Result<usize, ImageError>
where
    T: ImagePixel + Into<f64> + From<f32> + Copy + Mul<Output = T> + Div<Output = T>,
{
    let cursor_shape = casa_images::bounded_read_cursor(reader.image.nice_cursor_shape())?;
    let mut validity = SelectedMask::new(selected.shape);
    for cursor in selected.cursors(cursor_shape) {
        check(cancellation)?;
        let cursor = cursor?;
        let start = selected.source_start(&cursor.position);
        let section = StridedSection {
            start: &start,
            shape: &cursor.shape,
            stride: selected.stride,
        };
        let (mut pixels, mut valid) = reader.read(section.start, section.shape, section.stride)?;
        merge_mask_tile(&mut valid, explicit, &cursor.position, &cursor.shape);
        let (weights, beam_mask) = match beam {
            Beam::Pixels(values) => (
                layout
                    .read_array(values, &section)
                    .mapv(|v| T::from(v as f32)),
                None,
            ),
            Beam::Image(image) => layout.read_image(image, &section)?,
        };
        correction.apply_to_window(
            &mut pixels,
            &mut valid,
            &weights,
            beam_mask.as_ref(),
            cutoff,
        )?;
        output.put_slice(&pixels, &cursor.position)?;
        validity.record(&cursor.position, valid.as_ref());
        #[cfg(feature = "selected-image-test-hooks")]
        crate::selected_image_test_hooks::observe(
            crate::selected_image_test_hooks::Checkpoint::PbcorTile,
        );
    }
    validity.finish(output, cancellation)
}

pub(super) fn normalize_stokes<T: ImagePixel>(
    image: &dyn casa_images::ImageInterface<T>,
    text: Option<&str>,
) -> Option<String> {
    text.map(str::trim)
        .map(|text| text.trim_start_matches('[').trim_end_matches(']').trim())
        .filter(|text| {
            !text.eq_ignore_ascii_case("ALL") && image.find_axis(CoordinateType::Stokes).is_some()
        })
        .map(|text| text.replace(';', ","))
}

pub(super) fn normalize_box<T: ImagePixel>(
    image: &dyn casa_images::ImageInterface<T>,
    text: &str,
) -> Result<String, ImageError> {
    let plane = super::axes::direction_plane_axes(image)?;
    text.split(',')
        .enumerate()
        .map(|(i, value)| {
            let axis_len = image.shape()[plane[i % 2]];
            let coordinate = value.trim().parse::<f64>().map_err(|_| {
                ImageError::CasaSelection(format!("invalid numeric box corner {value:?}"))
            })?;
            if !coordinate.is_finite() || !(0.0..axis_len as f64).contains(&coordinate) {
                return Err(ImageError::CasaSelection(format!(
                    "box corner {coordinate} is outside the image"
                )));
            }
            Ok((coordinate.round() as usize).min(axis_len - 1).to_string())
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|values| values.join(","))
}

fn region_record<T: ImagePixel>(
    image: &PagedImage<T>,
    region: Option<&PbcorRegion>,
) -> Result<Option<RecordValue>, ImageError> {
    match region {
        Some(PbcorRegion::Record(record)) if !record.fields().is_empty() => {
            Ok(Some(record.clone()))
        }
        Some(PbcorRegion::Text(name))
            if !name.trim().is_empty()
                && !name.contains(['[', ':', '\n'])
                && !Path::new(name).exists() =>
        {
            Ok(image.get_region_record(name.trim()).ok())
        }
        _ => Ok(None),
    }
}

#[derive(Clone, Copy)]
pub(super) enum Correction {
    Divide,
    Multiply,
}

impl Correction {
    pub(super) fn parse(mode: &str) -> Result<Self, ImageError> {
        match mode.trim().as_bytes().first().map(u8::to_ascii_lowercase) {
            Some(b'd') => Ok(Self::Divide),
            Some(b'm') => Ok(Self::Multiply),
            _ => Err(ImageError::CasaSelection(format!("Unknown mode {mode}"))),
        }
    }

    pub(super) fn apply_to_window<T>(
        self,
        data: &mut ArrayD<T>,
        validity: &mut Option<ArrayD<bool>>,
        beam: &ArrayD<T>,
        beam_mask: Option<&ArrayD<bool>>,
        cutoff: f32,
    ) -> Result<(), ImageError>
    where
        T: Copy + Into<f64> + Div<Output = T> + Mul<Output = T>,
    {
        let shape = data.raw_dim();
        let pixels = beam
            .broadcast(shape.clone())
            .ok_or_else(|| ImageError::ShapeMismatch {
                expected: data.shape().to_vec(),
                got: beam.shape().to_vec(),
            })?;
        let all_valid = || ArrayD::from_elem(shape.clone().f(), true);
        let pairs = Zip::from(data).and(pixels);
        // Negative and NaN cutoffs leave validity unchanged. Keep all-valid
        // tiles implicit unless the cutoff or a beam mask needs to update them.
        if cutoff >= 0.0 {
            let cutoff = f64::from(cutoff);
            pairs
                .and(validity.get_or_insert_with(all_valid))
                .for_each(|pixel, &pb, good| {
                    *good &= match self {
                        Self::Divide => pb.into() >= cutoff,
                        Self::Multiply => pb.into() <= cutoff,
                    };
                    *pixel = self.apply(*pixel, pb);
                });
        } else {
            pairs.for_each(|pixel, &pb| *pixel = self.apply(*pixel, pb));
        }
        if let Some(mask) = beam_mask {
            let validity = validity.get_or_insert_with(all_valid);
            let mask = mask.broadcast(shape).expect("beam and mask share a shape");
            Zip::from(validity)
                .and(mask)
                .for_each(|good, &mask| *good &= mask);
        }
        Ok(())
    }

    fn apply<T: Div<Output = T> + Mul<Output = T>>(self, image: T, beam: T) -> T {
        match self {
            Self::Divide => image / beam,
            Self::Multiply => image * beam,
        }
    }
}

fn write_history<T: ImagePixel>(
    output: &mut PagedImage<T>,
    request: &ImpbcorRequest,
    beam: &str,
) -> Result<(), ImageError> {
    let source = &request.imagename;
    if let PbcorBeam::Image(path) = &request.pbimage {
        for input in [source, path] {
            output.append_history_at(
                "::impbcor",
                &[format!("History of image {}", input.display())],
            )?;
            output.append_history_entries(&casa_images::image_history_rows(input)?)?;
            output.append_history_at(
                "::impbcor",
                &[format!("End history of image {}", input.display())],
            )?;
        }
    } else {
        output.append_history_entries(&casa_images::image_history_rows(source)?)?;
    }
    output.append_history_at("::impbcor", &[
        concat!("version: casa-rs ", env!("CARGO_PKG_VERSION")).into(),
        format!(
        "impbcor(imagename={:?}, pbimage={beam:?}, outfile={:?}, overwrite={}, box={:?}, region={:?}, chans={:?}, stokes={:?}, mask={:?}, mode={:?}, cutoff={}, stretch={})",
        source.display().to_string(), request.outfile.display().to_string(), request.overwrite,
        request.box_selection, request.region, request.chans, request.stokes, request.mask, request.mode,
        request.cutoff, request.stretch,
    )])
}

fn destination(request: &ImpbcorRequest) -> Result<PathBuf, ImageError> {
    let name = request
        .outfile
        .file_name()
        .ok_or_else(|| ImageError::CasaSelection("outfile must be specified".into()))?;
    let output = std::path::absolute(&request.outfile).map_err(output_error)?;
    let parent = output
        .parent()
        .ok_or(ImageError::NotPersistent)?
        .canonicalize()
        .map_err(output_error)?;
    let destination = parent.join(name);
    check_destination(&destination, request)?;
    Ok(destination)
}

fn check_destination(destination: &Path, request: &ImpbcorRequest) -> Result<(), ImageError> {
    let beam = match &request.pbimage {
        PbcorBeam::Image(path) => Some(path.as_path()),
        PbcorBeam::Pixels(_) => None,
    };
    for input in [Some(request.imagename.as_path()), beam]
        .into_iter()
        .flatten()
    {
        super::ensure_outfile_does_not_alias_input(destination, input)?;
        if input
            .canonicalize()
            .is_ok_and(|input| destination.starts_with(input))
        {
            return Err(ImageError::CasaSelection(
                "outfile must be outside the input image".into(),
            ));
        }
    }
    match destination.symlink_metadata() {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(output_error(error)),
    };
    if !request.overwrite {
        return Err(ImageError::CasaSelection(format!(
            "impbcor output already exists: {}",
            destination.display()
        )));
    }
    require_image_or_empty(destination, destination)
}

fn require_image_or_empty(path: &Path, destination: &Path) -> Result<(), ImageError> {
    if !path.symlink_metadata().map_err(output_error)?.is_dir()
        || !(Table::open_metadata_only(TableOptions::new(path))
            .is_ok_and(|table| table.info().table_type == "Image")
            || fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_none()))
    {
        return Err(ImageError::CasaSelection(format!(
            "{} is not a CASA image or an empty directory",
            destination.display()
        )));
    }
    Ok(())
}

fn output_error(error: io::Error) -> ImageError {
    ImageError::Io(error.to_string())
}
