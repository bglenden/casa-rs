// SPDX-License-Identifier: LGPL-3.0-or-later

//! Linear mosaicking of separately restored pointing images and primary beams.
//!
//! Exposes both the one-shot [`linearmosaic`] function and the stateful
//! [`LinearMosaicTool`] backing CASA's `linearmosaic` tool (`defineoutputimage`,
//! `setoutputimage`, `setlinmostype`, `makemosaic`, and `saultweightimage`).

mod regrid_accumulate;
mod sault;
mod tool;
mod types;

use std::fs;
use std::path::{Path, PathBuf};

use casa_core::ArrayD;
use ndarray::{IxDyn, ShapeBuilder};
use rayon::prelude::*;

use crate::RegridTemplate;
use casa_images::{Image, ImageError, ImageInfo};

pub use tool::{DefinedOutputGrid, LinearMosaicTool};
use types::invalid;
pub use types::{
    ImageWeightType, LinearMosaicType, WeightType, cell_quantity_radians, parse_cell_radians,
    parse_direction_record, parse_direction_string,
};

/// Stitch separately restored pointings into a flux-correct linear mosaic.
///
/// Each pair contains an uncorrected restored image (the `.image` from
/// `tclean`) and its primary-beam response (`.pb`). Use the same units and
/// restoring beam for all pointings. Their direction grids may differ, but
/// the direction frame and non-direction axes must match the template. Only
/// the template's shape and coordinates are used.
///
/// The output image is the sum of bilinearly regridded image-times-beam
/// products divided by the sum of bilinearly regridded squared beams. Both
/// input masks restrict a pair's contribution. The coverage image records
/// the denominator. As in CASA's optimal `linearmosaic`, the image is zero
/// where the weight is at most 1e-6 of peak coverage.
///
/// # Errors
///
/// Empty input, incompatible grids, units or beams, non-finite input on
/// valid pixels, or a failure to read or write a CASA image. Both output
/// paths must be new and distinct.
pub fn linearmosaic(
    pointings: &[(PathBuf, PathBuf)],
    template: &Path,
    output: &Path,
    output_weight: &Path,
) -> Result<(), ImageError> {
    let Some((first, _)) = pointings.first() else {
        return Err(invalid("at least one image and primary beam are required"));
    };
    let output = fresh_path(output)?;
    let output_weight = fresh_path(output_weight)?;
    if output == output_weight {
        return Err(invalid("image and weight outputs must be distinct"));
    }

    let grid = RegridTemplate::of(&Image::open(template)?);
    let first = Image::open(first)?;
    let units = first.units().to_owned();
    let info = first.image_info()?;
    drop(first);
    let shape = IxDyn(&grid.shape).f();
    let mut numerator = ArrayD::<f32>::zeros(shape.clone());
    let mut weight = ArrayD::<f32>::zeros(shape);
    for (image, primary_beam) in pointings {
        let image = Image::open(image)?;
        if image.units() != units || image.image_info()?.beam_set != info.beam_set {
            return Err(invalid(
                "all pointings must use the same units and restoring beam",
            ));
        }
        accumulate_pointing(
            &image,
            &Image::open(primary_beam)?,
            &grid,
            ImageWeightType::FlatNoise,
            WeightType::Pb,
            LinearMosaicType::Optimal,
            &mut numerator,
            &mut weight,
        )?;
    }
    normalize_and_write(
        &grid,
        &mut numerator,
        &weight,
        &output,
        &output_weight,
        &units,
        &info,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn accumulate_pointing(
    image: &Image,
    beam: &Image,
    grid: &RegridTemplate,
    image_weight_type: ImageWeightType,
    weight_type: WeightType,
    linmos_type: LinearMosaicType,
    numerator: &mut ArrayD<f32>,
    weight: &mut ArrayD<f32>,
) -> Result<(), ImageError> {
    regrid_accumulate::accumulate_pointing_fused(
        image,
        beam,
        grid,
        image_weight_type,
        weight_type,
        linmos_type,
        numerator,
        weight,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn normalize_and_write(
    grid: &RegridTemplate,
    numerator: &mut ArrayD<f32>,
    weight: &ArrayD<f32>,
    output: &Path,
    output_weight: &Path,
    units: &str,
    info: &ImageInfo,
    allow_overwrite: bool,
) -> Result<(), ImageError> {
    let ws = weight.as_slice_memory_order().expect("contiguous");
    let ns = numerator.as_slice_memory_order_mut().expect("contiguous");
    let peak = ws
        .par_chunks(16_384)
        .map(|chunk| chunk.iter().copied().fold(0.0_f32, f32::max))
        .reduce(|| 0.0_f32, f32::max);
    let cutoff = 1e-6 * peak;
    ns.par_chunks_mut(16_384)
        .zip(ws.par_chunks(16_384))
        .for_each(|(nc, wc)| {
            for (image, &w) in nc.iter_mut().zip(wc) {
                *image = if w > cutoff { *image / w } else { 0.0 };
            }
        });
    if allow_overwrite {
        let (r1, r2) = rayon::join(
            || write_image_overwriting(output, grid, numerator, None, units, info),
            || {
                write_image_overwriting(
                    output_weight,
                    grid,
                    weight,
                    None,
                    "",
                    &ImageInfo::default(),
                )
            },
        );
        r1?;
        r2
    } else {
        let (r1, r2) = rayon::join(
            || write_image_fresh(output, grid, numerator, units, info),
            || write_image_fresh(output_weight, grid, weight, "", &ImageInfo::default()),
        );
        r1?;
        r2
    }
}

fn fresh_path(path: &Path) -> Result<PathBuf, ImageError> {
    let name = path
        .file_name()
        .ok_or_else(|| invalid("missing output image name"))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let path = fs::canonicalize(parent)
        .map_err(|error| ImageError::Io(format!("{}: {error}", parent.display())))?
        .join(name);
    match path.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(path),
        Err(error) => Err(ImageError::Io(format!("{}: {error}", path.display()))),
        Ok(_) => Err(invalid(&format!(
            "output already exists: {}",
            path.display()
        ))),
    }
}

fn write_image_fresh(
    path: &Path,
    grid: &RegridTemplate,
    pixels: &ArrayD<f32>,
    units: &str,
    info: &ImageInfo,
) -> Result<(), ImageError> {
    fs::create_dir(path).map_err(|error| ImageError::Io(format!("{}: {error}", path.display())))?;
    let mut output = Image::create(grid.shape.clone(), grid.coordinates.clone(), path)?;
    output.put_slice(pixels, &vec![0; grid.shape.len()])?;
    output.set_units(units)?;
    output.set_image_info(info)?;
    output.save()
}

pub(super) fn write_image_overwriting(
    path: &Path,
    grid: &RegridTemplate,
    pixels: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    units: &str,
    info: &ImageInfo,
) -> Result<(), ImageError> {
    if path.exists() {
        fs::remove_dir_all(path)
            .map_err(|error| ImageError::Io(format!("{}: {error}", path.display())))?;
    }
    fs::create_dir_all(path)
        .map_err(|error| ImageError::Io(format!("{}: {error}", path.display())))?;
    let mut output = Image::create(grid.shape.clone(), grid.coordinates.clone(), path)?;
    output.put_slice(pixels, &vec![0; grid.shape.len()])?;
    if let Some(mask) = mask {
        output.make_mask("mask0", true, true)?;
        output.put_mask("mask0", mask)?;
    }
    output.set_units(units)?;
    output.set_image_info(info)?;
    output.save()
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::{DirectionRef, MDirection};

    fn make_pointing(
        path: &Path,
        shape: &[usize],
        value: f32,
        center: [f64; 2],
        cell: f64,
    ) -> CoordinateSystem {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            center,
            [-cell, cell],
            [shape[0] as f64 / 2.0, shape[1] as f64 / 2.0],
        ));
        let mut img = Image::create(shape.to_vec(), coords.clone(), path).unwrap();
        let data = ArrayD::from_elem(IxDyn(shape).f(), value);
        img.put_slice(&data, &vec![0; shape.len()]).unwrap();
        img.save().unwrap();
        coords
    }

    #[test]
    fn linear_mosaic_tool_optimal_pbweight_and_sault() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0.im");
        let pb0 = dir.path().join("p0.pb");
        let p1 = dir.path().join("p1.im");
        let pb1 = dir.path().join("p1.pb");
        let cell = 8.0_f64.to_radians() / 3600.0;
        make_pointing(&p0, &[8, 8], 2.0, [0.0, 0.0], cell);
        make_pointing(&pb0, &[8, 8], 0.5, [0.0, 0.0], cell);
        make_pointing(&p1, &[8, 8], 4.0, [0.0, 0.0], cell);
        make_pointing(&pb1, &[8, 8], 0.25, [0.0, 0.0], cell);

        let out_opt = dir.path().join("opt.im");
        let mut lm = LinearMosaicTool::new();
        lm.define_output_image(
            8,
            None,
            cell,
            None,
            MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
            out_opt.clone(),
            None,
        )
        .unwrap();
        lm.set_linmos_type(LinearMosaicType::Optimal);
        lm.make_mosaic(
            &[p0.clone(), p1.clone()],
            &[pb0.clone(), pb1.clone()],
            ImageWeightType::FlatNoise,
            WeightType::Pb,
        )
        .unwrap();
        let im = Image::open(&out_opt).unwrap().get().unwrap();
        let w = Image::open(dir.path().join("opt.im.weight"))
            .unwrap()
            .get()
            .unwrap();
        assert!((im[[4, 4]] - 6.4).abs() < 1e-5);
        assert!((w[[4, 4]] - 0.3125).abs() < 1e-5);

        // Step-on incremental mosaic with pbweight.
        let out_pb = dir.path().join("pb.im");
        let mut lm_pb = LinearMosaicTool::new();
        lm_pb
            .define_output_image(
                8,
                None,
                cell,
                None,
                MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
                out_pb.clone(),
                None,
            )
            .unwrap();
        lm_pb.set_linmos_type(LinearMosaicType::PbWeight);
        lm_pb
            .make_mosaic(&[p0], &[pb0], ImageWeightType::FlatNoise, WeightType::Pb)
            .unwrap();
        lm_pb
            .make_mosaic(&[p1], &[pb1], ImageWeightType::FlatNoise, WeightType::Pb)
            .unwrap();
        let im_pb = Image::open(&out_pb).unwrap().get().unwrap();
        let w_pb = Image::open(dir.path().join("pb.im.weight"))
            .unwrap()
            .get()
            .unwrap();
        assert!((im_pb[[4, 4]] - 8.0).abs() < 1e-5);
        assert!((w_pb[[4, 4]] - 0.75).abs() < 1e-5);

        let sault = dir.path().join("sault.im");
        lm_pb.sault_weight_image(&sault, 0.3).unwrap();
        let sv = Image::open(&sault).unwrap().get().unwrap();
        assert!((sv[[4, 4]] - 8.0).abs() < 1e-5);
    }
}
