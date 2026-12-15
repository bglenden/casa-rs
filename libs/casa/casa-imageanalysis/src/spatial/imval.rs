// SPDX-License-Identifier: LGPL-3.0-or-later
//! Image pixel and region value extraction task (`imval`).

use std::path::PathBuf;

use casa_coordinates::CoordinateType;
use casa_core::{ArrayD, Complex64, Value};
use casa_images::ImageError;
use ndarray::{IxDyn, ShapeBuilder};

use crate::tool::AttachedImage;
use crate::tool::ops_fit::bounding_box;
use crate::tool::pixels::ChunkData;
use crate::tool::point::{PixelScalar, pixel_value_casa};
use crate::tool::region_read::read_region_casa;

use super::common::{ResolvedRegion, TaskRegion, resolve_bcs_region, tool_error};

/// Parameters for the CASA `imval` task.
#[derive(Debug, Clone, Default)]
pub struct ImvalRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Direction pixel box (`"x0,y0,x1,y1"` or `"x,y"`).
    pub box_selection: String,
    /// Channel range string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
}

/// Numeric data array returned by [`imval`].
#[derive(Debug, Clone)]
pub enum ImvalData {
    /// Real values promoted to `f64`.
    Floats(ArrayD<f64>),
    /// Complex values promoted to `Complex64`.
    Complexes(ArrayD<Complex64>),
}

/// Extracted pixel/region values, masks, bounds, and world coordinates (`imval`).
#[derive(Debug, Clone)]
pub struct ImvalOutcome {
    /// Inclusive bottom-left corner pixel coordinates.
    pub blc: Vec<i64>,
    /// Inclusive top-right corner pixel coordinates.
    pub trc: Vec<i64>,
    /// Image brightness unit string.
    pub unit: String,
    /// Pixel values array (`1`-element for single point, or squeezed region shape).
    pub data: ImvalData,
    /// Boolean pixel validity mask matching `data` shape.
    pub mask: ArrayD<bool>,
    /// `[dir1, dir2, spectral, stokes]` axis mappings `(Option<axis_index>, axis_name)`.
    pub axes: [(Option<usize>, String); 4],
    /// World coordinates array (`shape = [...data.shape(), n_world_axes]`) for region lookups.
    pub coords: Option<ArrayD<f64>>,
}

/// Extract pixel values, masks, bounding boxes, and world coordinates (`imval`).
///
/// # Errors
/// Returns an error if the image cannot be opened, axis metadata is invalid,
/// or the region/box/chans/stokes selection is out of bounds.
pub fn imval(request: &ImvalRequest) -> Result<ImvalOutcome, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let (axes, csys) = {
        let handle = attached.lock();
        let csys = handle.coordinates().clone();
        let axes = get_image_axes(&csys);
        (axes, csys)
    };

    let region_clean = match &request.region {
        TaskRegion::None => TaskRegion::None,
        TaskRegion::Text(text) => TaskRegion::Text(text.trim().to_owned()),
        TaskRegion::Record(rec) => TaskRegion::Record(rec.clone()),
    };
    let mut box_s = request.box_selection.replace(' ', "");
    let chans_in = request.chans.replace(' ', "");
    let stokes_in = request.stokes.replace(' ', "");

    let chans_eff = if chans_in.is_empty() {
        "-1".to_owned()
    } else {
        chans_in
    };
    let stokes_eff = if stokes_in.is_empty() {
        "-1".to_owned()
    } else {
        stokes_in
    };

    if box_s.split(',').count() == 2 {
        box_s = format!("{box_s},{box_s}");
    }

    let region_empty = match &region_clean {
        TaskRegion::None => true,
        TaskRegion::Text(t) => t.is_empty(),
        TaskRegion::Record(r) => r.is_empty(),
    };
    if region_empty
        && let Some(single_pt) = single_point_coords(&box_s, &chans_eff, &stokes_eff, &axes)
    {
        let pt_f64: Vec<f64> = single_pt.iter().map(|&v| v as f64).collect();
        if let Some(pv) = pixel_value_casa(&attached, &pt_f64).map_err(tool_error)? {
            let data = match pv.value {
                PixelScalar::Float(v) => ImvalData::Floats(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![f64::from(v)]).unwrap(),
                ),
                PixelScalar::Double(v) => {
                    ImvalData::Floats(ArrayD::from_shape_vec(IxDyn(&[1]), vec![v]).unwrap())
                }
                PixelScalar::Complex(v) => ImvalData::Complexes(
                    ArrayD::from_shape_vec(
                        IxDyn(&[1]),
                        vec![Complex64::new(f64::from(v.re), f64::from(v.im))],
                    )
                    .unwrap(),
                ),
                PixelScalar::DComplex(v) => {
                    ImvalData::Complexes(ArrayD::from_shape_vec(IxDyn(&[1]), vec![v]).unwrap())
                }
            };
            let mask = ArrayD::from_shape_vec(IxDyn(&[1]), vec![pv.mask]).unwrap();
            return Ok(ImvalOutcome {
                blc: single_pt.clone(),
                trc: single_pt,
                unit: pv.unit,
                data,
                mask,
                axes,
                coords: None,
            });
        }
    }

    if box_s.is_empty() && region_empty {
        let mut ndir = 0usize;
        let mut nlin = 0usize;
        for idx in 0..csys.n_coordinates() {
            let model = csys.coordinate(idx);
            match model.coordinate_type() {
                CoordinateType::Direction => ndir += model.n_pixel_axes(),
                CoordinateType::Linear => nlin += model.n_pixel_axes(),
                _ => {}
            }
        }
        if (ndir == 2 || nlin == 2)
            && let (Some(ax0), Some(ax1)) = (axes[0].0, axes[1].0)
        {
            let refs = csys.reference_pixel();
            let rx = refs.get(ax0).copied().unwrap_or(0.0).round() as i64;
            let ry = refs.get(ax1).copied().unwrap_or(0.0).round() as i64;
            box_s = format!("{rx},{ry},{rx},{ry}");
        }
    }

    let box_arg = if box_s == "-1" || box_s.starts_with("-1,") {
        ""
    } else {
        box_s.as_str()
    };
    let chans_arg = if chans_eff == "-1" {
        ""
    } else {
        chans_eff.as_str()
    };
    let stokes_arg = if stokes_eff == "-1" {
        ""
    } else {
        stokes_eff.as_str()
    };

    let resolved = resolve_bcs_region(
        &attached,
        box_arg,
        chans_arg,
        stokes_arg,
        "a",
        &region_clean,
    )?;
    let unwrapped = unwrap_compound_first(resolved);
    let subreg = unwrapped.as_subimage_region();

    let (data_chunk, _) = read_region_casa(&attached, subreg, &[], "", false, true, false, false)
        .map_err(tool_error)?;
    let (mask_chunk, _) = read_region_casa(&attached, subreg, &[], "", false, true, true, false)
        .map_err(tool_error)?;
    let bounds = bounding_box(&attached, subreg).map_err(tool_error)?;

    let blc: Vec<i64> = bounds.lower.iter().map(|&v| v as i64).collect();
    let trc: Vec<i64> = bounds.upper.iter().map(|&v| v as i64).collect();

    let (data, data_shape) = chunk_to_imval_data(data_chunk)?;
    let mask = chunk_to_mask(mask_chunk)?;
    let coords = build_world_coords(&csys, &bounds.lower, &bounds.upper, &data_shape)?;

    let blc_f64: Vec<f64> = blc.iter().map(|&v| v as f64).collect();
    let unit = pixel_value_casa(&attached, &blc_f64)
        .map_err(tool_error)?
        .map(|p| p.unit)
        .unwrap_or_default();

    Ok(ImvalOutcome {
        blc,
        trc,
        unit,
        data,
        mask,
        axes,
        coords: Some(coords),
    })
}

fn unwrap_compound_first(resolved: ResolvedRegion) -> ResolvedRegion {
    if let ResolvedRegion::Record(ref rec) = resolved
        && let Some(Value::Record(regions)) = rec.get("regions")
        && let Some(Value::Record(first)) = regions.get("*1")
    {
        return ResolvedRegion::Record(first.clone());
    }
    resolved
}

fn get_image_axes(csys: &casa_coordinates::CoordinateSystem) -> [(Option<usize>, String); 4] {
    let mut axes: [(Option<usize>, String); 4] = Default::default();
    let mut found_first_dir = false;
    for p_axis in 0..csys.n_pixel_axes() {
        let Some((coord_idx, local)) = csys.pixel_axis_owner(p_axis) else {
            continue;
        };
        let model = csys.coordinate(coord_idx);
        let name = model.axis_names().get(local).cloned().unwrap_or_default();
        match model.coordinate_type() {
            CoordinateType::Direction | CoordinateType::Linear => {
                if !found_first_dir {
                    axes[0] = (Some(p_axis), name);
                    found_first_dir = true;
                } else if axes[1].0.is_none() {
                    axes[1] = (Some(p_axis), name);
                }
            }
            CoordinateType::Spectral if axes[2].0.is_none() => {
                axes[2] = (Some(p_axis), name);
            }
            CoordinateType::Stokes if axes[3].0.is_none() => {
                axes[3] = (Some(p_axis), name);
            }
            _ => {}
        }
    }
    axes
}

fn single_point_coords(
    box_s: &str,
    chans: &str,
    stokes: &str,
    axes: &[(Option<usize>, String); 4],
) -> Option<Vec<i64>> {
    let chan = chans.parse::<i64>().ok()?;
    let stoke = stokes.parse::<i64>().ok()?;
    if chan < 0 || stoke < 0 || box_s.contains(';') {
        return None;
    }
    let parts: Vec<&str> = box_s.split(',').collect();
    let (x, y) = match parts.as_slice() {
        [x, y] => (x.parse::<i64>().ok()?, y.parse::<i64>().ok()?),
        [x0, y0, x1, y1] if x0 == x1 && y0 == y1 => {
            (x0.parse::<i64>().ok()?, y0.parse::<i64>().ok()?)
        }
        _ => return None,
    };
    if x < 0 || y < 0 {
        return None;
    }
    let [a0, a1, a2, a3] = [axes[0].0?, axes[1].0?, axes[2].0?, axes[3].0?];
    let mut pt = vec![-1_i64; 4];
    *pt.get_mut(a0)? = x;
    *pt.get_mut(a1)? = y;
    *pt.get_mut(a2)? = chan;
    *pt.get_mut(a3)? = stoke;
    if pt.contains(&-1) { None } else { Some(pt) }
}

fn chunk_to_imval_data(chunk: ChunkData) -> Result<(ImvalData, Vec<usize>), ImageError> {
    match chunk {
        ChunkData::Floats { shape, values } => {
            let arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), values)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            Ok((ImvalData::Floats(arr), shape))
        }
        ChunkData::Complexes { shape, values } => {
            let arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), values)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            Ok((ImvalData::Complexes(arr), shape))
        }
        ChunkData::Bools { .. } => Err(ImageError::InvalidMetadata(
            "Expected numeric pixels from getregion".into(),
        )),
    }
}

fn chunk_to_mask(chunk: ChunkData) -> Result<ArrayD<bool>, ImageError> {
    match chunk {
        ChunkData::Bools { shape, values } => ArrayD::from_shape_vec(IxDyn(&shape).f(), values)
            .map_err(|e| ImageError::InvalidMetadata(e.to_string())),
        _ => Err(ImageError::InvalidMetadata(
            "Expected boolean mask from getregion".into(),
        )),
    }
}

fn build_world_coords(
    csys: &casa_coordinates::CoordinateSystem,
    blc: &[usize],
    trc: &[usize],
    data_shape: &[usize],
) -> Result<ArrayD<f64>, ImageError> {
    let ndim = blc.len();
    let count: usize = blc.iter().zip(trc).map(|(&lo, &hi)| hi - lo + 1).product();
    let n_world = csys.n_world_axes();
    let mut flat = Vec::with_capacity(count * n_world);
    let mut cursor = blc.to_vec();
    let mut pix = vec![0.0_f64; ndim];
    for _ in 0..count {
        for (row, &val) in cursor.iter().enumerate() {
            pix[row] = val as f64;
        }
        flat.extend(csys.to_world(&pix)?);
        // Increment in C-order (last axis fastest) to match _imval_iterate.
        for axis in (0..ndim).rev() {
            if cursor[axis] < trc[axis] {
                cursor[axis] += 1;
                break;
            }
            cursor[axis] = blc[axis];
        }
    }
    let mut coord_shape = data_shape.to_vec();
    coord_shape.push(n_world);
    ArrayD::from_shape_vec(IxDyn(&coord_shape), flat)
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
        StokesCoordinate, StokesType,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_images::PagedImage;

    #[test]
    fn imval_reads_single_point_and_region_with_coords() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("val.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.5, 0.2],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![4, 4, 1, 3], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[4, 4, 1, 3]).f(), |idx| {
            (idx[0] + 10 * idx[1] + 100 * idx[3]) as f32
        });
        img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
        img.set_units("Jy/beam").unwrap();
        img.save().unwrap();

        let single = imval(&ImvalRequest {
            imagename: im_path.clone(),
            box_selection: "1,2,1,2".into(),
            chans: "2".into(),
            stokes: "0".into(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(single.blc, vec![1, 2, 0, 2]);
        assert!(single.coords.is_none());
        let ImvalData::Floats(arr) = single.data else {
            panic!("expected floats");
        };
        assert!((arr[[0]] - 221.0).abs() < 1e-6);

        let reg = imval(&ImvalRequest {
            imagename: im_path,
            box_selection: "1,1,2,2".into(),
            chans: "1".into(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(reg.blc, vec![1, 1, 0, 1]);
        assert_eq!(reg.trc, vec![2, 2, 0, 1]);
        let reg_coords = reg.coords.expect("coords present for region");
        assert_eq!(reg_coords.shape(), &[2, 2, 4]);
    }
}
