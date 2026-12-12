// SPDX-License-Identifier: LGPL-3.0-or-later

//! `makemask(mode='expand')`: expanding continuum or spectral masks across channels.

use std::path::Path;

use casa_coordinates::{Coordinate, CoordinateModel, CoordinateSystem, CoordinateType};
use casa_core::ArrayD;
use casa_core::measures::doppler::MDoppler;
use casa_core::quanta::{Quantity, Unit};
use casa_images::ImageError;
use casa_images::resample::RegridMethod;
use ndarray::{Axis, IxDyn, ShapeBuilder};

use super::copy::{read_grid, resolve_copy_output};
use super::parse::{
    MakemaskFreqs, MakemaskMode, MakemaskRequest, MakemaskSummary, read_internal_mask_names,
    split_mask_target,
};
use super::regrid::{
    extract_bool_mask_as_f32, find_pixel_axis, read_image_mask_as_f32, regrid_mask_array,
    write_float_mask_image, write_internal_bool_mask,
};

struct ExpandContext<'a> {
    src_data: &'a ArrayD<f32>,
    src_mask: Option<&'a ArrayD<bool>>,
    src_coords: &'a CoordinateSystem,
    src_spec_ax: Option<usize>,
    out_coords: &'a CoordinateSystem,
    out_shape: &'a [usize],
    out_spec_ax: Option<usize>,
    regrid_method: RegridMethod,
}

pub(super) fn run_expand(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
    let inpimage = request
        .inpimage
        .first()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| ImageError::InvalidMetadata("inpimage is empty".into()))?;
    if !inpimage.is_dir() {
        return Err(ImageError::Io(format!(
            "inpimage={} does not exist",
            inpimage.display()
        )));
    }
    if request.inpmask.is_empty() || request.inpmask[0].trim().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "inpmask must be specified".into(),
        ));
    }
    if request.inpmask.len() > 1 {
        return Err(ImageError::InvalidMetadata(
            "A list for inpmask is not allowed for mode=expand".into(),
        ));
    }
    let (out_spec, out_parent, out_bmask, is_new_parent) =
        resolve_copy_output(inpimage, &request.output, request.overwrite)?;

    let (src_parent, src_bmask) = split_mask_target(request.inpmask[0].trim());
    let (src_data, src_mask, src_coords) = if src_bmask.is_empty() {
        let loaded = read_image_mask_as_f32(Path::new(src_parent))?;
        (loaded.data, loaded.mask, loaded.coords)
    } else {
        let (d, c) = extract_bool_mask_as_f32(Path::new(src_parent), src_bmask)?;
        (d, None, c)
    };
    let (out_coords, out_shape, mut out_data) = if out_parent.is_dir() && !is_new_parent {
        let loaded = read_image_mask_as_f32(&out_parent)?;
        let shp = loaded.data.shape().to_vec();
        (loaded.coords, shp, loaded.data)
    } else {
        let (c, shp) = read_grid(inpimage)?;
        (c, shp.clone(), ArrayD::<f32>::zeros(IxDyn(&shp).f()))
    };

    let regrid_method = match (
        spectral_increment_hz(&src_coords),
        spectral_increment_hz(&out_coords),
    ) {
        (Some(in_d), Some(out_d)) if out_d < in_d => RegridMethod::Nearest,
        _ => RegridMethod::Linear,
    };
    let ctx = ExpandContext {
        src_data: &src_data,
        src_mask: src_mask.as_ref(),
        src_coords: &src_coords,
        src_spec_ax: find_pixel_axis(&src_coords, CoordinateType::Spectral),
        out_coords: &out_coords,
        out_shape: &out_shape,
        out_spec_ax: find_pixel_axis(&out_coords, CoordinateType::Spectral),
        regrid_method,
    };
    expand_into_output(&ctx, &request.inpfreqs, &request.outfreqs, &mut out_data)?;

    save_expanded_mask(
        inpimage,
        &out_parent,
        &out_bmask,
        &out_coords,
        out_data,
        is_new_parent,
        request.overwrite,
    )?;

    let (masks, default_mask) = if out_bmask.is_empty() {
        (Vec::new(), None)
    } else {
        read_internal_mask_names(&out_parent)?
    };
    Ok(MakemaskSummary {
        mode: MakemaskMode::Expand,
        output: Some(out_spec),
        masks,
        default_mask,
        logs: Vec::new(),
    })
}

fn expand_into_output(
    ctx: &ExpandContext<'_>,
    inpfreqs: &MakemaskFreqs,
    outfreqs: &MakemaskFreqs,
    out_data: &mut ArrayD<f32>,
) -> Result<(), ImageError> {
    let src_nchan = ctx.src_spec_ax.map_or(1, |ax| ctx.src_data.shape()[ax]);
    let out_nchan = ctx.out_spec_ax.map_or(1, |ax| ctx.out_shape[ax]);
    match (inpfreqs, outfreqs) {
        (MakemaskFreqs::Empty, MakemaskFreqs::Empty) if src_nchan > 1 => {
            *out_data = regrid_mask_array(
                ctx.src_data,
                ctx.src_mask,
                ctx.src_coords,
                ctx.out_coords,
                ctx.out_shape,
                true,
                ctx.regrid_method,
            )?;
        }
        (MakemaskFreqs::Empty, MakemaskFreqs::Empty)
        | (MakemaskFreqs::Channels(_), MakemaskFreqs::Empty)
        | (MakemaskFreqs::Empty, MakemaskFreqs::Channels(_))
        | (MakemaskFreqs::Channels(_), MakemaskFreqs::Channels(_)) => {
            let inchans = match inpfreqs {
                MakemaskFreqs::Channels(v) if !v.is_empty() => v.clone(),
                _ => (0..src_nchan).collect(),
            };
            let outchans = match outfreqs {
                MakemaskFreqs::Channels(v) if !v.is_empty() => v.clone(),
                _ => (0..out_nchan).collect(),
            };
            let spatial = regrid_mask_array(
                ctx.src_data,
                ctx.src_mask,
                ctx.src_coords,
                ctx.out_coords,
                ctx.out_shape,
                false,
                ctx.regrid_method,
            )?;
            expand_channel_planes(
                &spatial,
                ctx.src_spec_ax,
                &inchans,
                out_data,
                ctx.out_spec_ax,
                &outchans,
            )?;
        }
        (MakemaskFreqs::Empty, MakemaskFreqs::Range(out_range))
        | (MakemaskFreqs::Channels(_), MakemaskFreqs::Range(out_range)) => {
            let inchans = match inpfreqs {
                MakemaskFreqs::Channels(v) if !v.is_empty() => {
                    if v.len() != 1 {
                        return Err(ImageError::InvalidMetadata(
                            "Mixed types in inpfreqs and outfreqs are not allowed".into(),
                        ));
                    }
                    v.clone()
                }
                _ => (0..src_nchan).collect(),
            };
            let spatial = regrid_mask_array(
                ctx.src_data,
                ctx.src_mask,
                ctx.src_coords,
                ctx.out_coords,
                ctx.out_shape,
                false,
                ctx.regrid_method,
            )?;
            let out_chans = range_to_rounded_channels(out_range, ctx.out_coords, out_nchan)?;
            expand_channel_planes(
                &spatial,
                ctx.src_spec_ax,
                &inchans,
                out_data,
                ctx.out_spec_ax,
                &out_chans,
            )?;
        }
        (MakemaskFreqs::Range(in_range), MakemaskFreqs::Range(out_range)) => {
            let [in_lo, in_hi] = parse_tilde_bounds(in_range, ctx.src_coords, src_nchan)?;
            let sliced_data = slice_spectral_axis(ctx.src_data, ctx.src_spec_ax, in_lo, in_hi);
            let sliced_mask = ctx
                .src_mask
                .map(|m| slice_spectral_axis(m, ctx.src_spec_ax, in_lo, in_hi));
            let sliced_coords = shift_spectral_crpix(ctx.src_coords, in_lo);
            let regridded = regrid_mask_array(
                &sliced_data,
                sliced_mask.as_ref(),
                &sliced_coords,
                ctx.out_coords,
                ctx.out_shape,
                true,
                ctx.regrid_method,
            )?;
            let (indlo, indhi) = nonzero_channel_edges(&regridded, ctx.out_spec_ax)?;
            let inchans: Vec<usize> = (indlo..=indhi).collect();
            let outchans = range_to_rounded_channels(out_range, ctx.out_coords, out_nchan)?;
            expand_channel_planes(
                &regridded,
                ctx.out_spec_ax,
                &inchans,
                out_data,
                ctx.out_spec_ax,
                &outchans,
            )?;
        }
        (MakemaskFreqs::Range(_), _) => {
            return Err(ImageError::InvalidMetadata(
                "Mixed types in inpfreqs and outfreqs".into(),
            ));
        }
    }
    Ok(())
}

fn save_expanded_mask(
    inpimage: &Path,
    out_parent: &Path,
    out_bmask: &str,
    out_coords: &CoordinateSystem,
    mut out_data: ArrayD<f32>,
    is_new_parent: bool,
    overwrite: bool,
) -> Result<(), ImageError> {
    if out_bmask.is_empty() {
        return write_float_mask_image(out_parent, out_coords, &out_data);
    }
    if is_new_parent {
        for v in &mut out_data {
            *v = if *v != 0.0 { 1.0 } else { 0.0 };
        }
    } else {
        for v in &mut out_data {
            *v = if (*v - 1.0).abs() < 1e-6 { 1.0 } else { 0.0 };
        }
    }
    write_internal_bool_mask(
        inpimage,
        out_parent,
        out_bmask,
        &out_data,
        is_new_parent,
        overwrite,
    )
}

fn expand_channel_planes(
    src: &ArrayD<f32>,
    src_spec_ax: Option<usize>,
    inchans: &[usize],
    dst: &mut ArrayD<f32>,
    dst_spec_ax: Option<usize>,
    outchans: &[usize],
) -> Result<(), ImageError> {
    if inchans.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "expand requires at least one input channel".into(),
        ));
    }
    let (Some(sa), Some(da)) = (src_spec_ax, dst_spec_ax) else {
        dst.assign(src);
        return Ok(());
    };
    let src_len = src.shape()[sa];
    let dst_len = dst.shape()[da];
    for &out_ch in outchans {
        if out_ch >= dst_len {
            continue;
        }
        let nearest = inchans
            .iter()
            .copied()
            .filter(|&c| c < src_len)
            .min_by_key(|&in_ch| in_ch.abs_diff(out_ch))
            .ok_or_else(|| ImageError::ShapeMismatch {
                expected: vec![src_len],
                got: inchans.to_vec(),
            })?;
        let src_plane = src.index_axis(Axis(sa), nearest);
        let mut dst_plane = dst.index_axis_mut(Axis(da), out_ch);
        dst_plane.assign(&src_plane);
    }
    Ok(())
}

fn range_to_rounded_channels(
    range_str: &str,
    coords: &CoordinateSystem,
    nchan: usize,
) -> Result<Vec<usize>, ImageError> {
    let [lo, hi] = parse_tilde_bounds(range_str, coords, nchan)?;
    Ok((lo..=hi).collect())
}

fn parse_tilde_bounds(
    range_str: &str,
    coords: &CoordinateSystem,
    nchan: usize,
) -> Result<[usize; 2], ImageError> {
    let spec_ax = find_pixel_axis(coords, CoordinateType::Spectral).ok_or_else(|| {
        ImageError::InvalidMetadata("frequency/velocity range requires a spectral axis".into())
    })?;
    let (coord_idx, _) = coords
        .pixel_axis_owner(spec_ax)
        .ok_or_else(|| ImageError::InvalidMetadata("missing spectral coordinate".into()))?;
    let CoordinateModel::Spectral(spec) = coords.coordinate(coord_idx) else {
        return Err(ImageError::InvalidMetadata(
            "expected spectral coordinate".into(),
        ));
    };
    let parts: Vec<&str> = range_str.split('~').map(str::trim).collect();
    if parts.len() != 2 {
        return Err(ImageError::InvalidMetadata(format!(
            "expected 'min~max' frequency/velocity range, got {range_str:?}"
        )));
    }
    let to_pix = |text: &str| -> Result<f64, ImageError> {
        let q = Quantity::read(text).map_err(|e| {
            ImageError::InvalidMetadata(format!("invalid spectral value {text:?}: {e}"))
        })?;
        let hz = Unit::new("Hz").expect("built-in Hz");
        let m_per_s = Unit::new("m/s").expect("built-in m/s");
        let freq_hz = if q.unit().conformant(&hz) {
            q.get_value_in(&hz)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?
        } else if q.unit().conformant(&m_per_s) {
            let v_mps = q
                .get_value_in(&m_per_s)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            let rf = spec.rest_frequency();
            MDoppler::new(v_mps / 299_792_458.0, spec.velocity_convention()).shift_frequency_hz(rf)
        } else {
            return Err(ImageError::InvalidMetadata(format!(
                "unsupported spectral unit in {text:?}"
            )));
        };
        Ok(spec.to_pixel(&[freq_hz])?[0])
    };
    let p0 = to_pix(parts[0])?;
    let p1 = to_pix(parts[1])?;
    let max_idx = nchan.saturating_sub(1) as isize;
    let r0 = p0.round() as isize;
    let r1 = p1.round() as isize;
    let lo = r0.min(r1).clamp(0, max_idx) as usize;
    let hi = r0.max(r1).clamp(0, max_idx) as usize;
    Ok([lo, hi])
}

fn slice_spectral_axis<T: Clone>(
    data: &ArrayD<T>,
    spec_ax: Option<usize>,
    lo: usize,
    hi: usize,
) -> ArrayD<T> {
    let Some(ax) = spec_ax else {
        return data.clone();
    };
    data.slice_axis(Axis(ax), ndarray::Slice::from(lo..=hi))
        .to_owned()
}

fn shift_spectral_crpix(coords: &CoordinateSystem, offset: usize) -> CoordinateSystem {
    let Some(spec_ax) = find_pixel_axis(coords, CoordinateType::Spectral) else {
        return coords.clone();
    };
    let mut rec = coords.to_record();
    let cur = coords.reference_pixel()[spec_ax];
    if let Ok((updated, _)) =
        CoordinateSystem::set_reference_pixel_in_record(&mut rec, spec_ax, cur - offset as f64)
    {
        return updated;
    }
    coords.clone()
}

fn nonzero_channel_edges(
    arr: &ArrayD<f32>,
    spec_ax: Option<usize>,
) -> Result<(usize, usize), ImageError> {
    let Some(ax) = spec_ax else {
        return Ok((0, 0));
    };
    let n = arr.shape()[ax];
    let mut first = None;
    let mut last = None;
    for ch in 0..n {
        let sum: f32 = arr.index_axis(Axis(ax), ch).iter().copied().sum();
        if sum > 0.0 {
            if first.is_none() {
                first = Some(ch);
            }
            last = Some(ch);
        }
    }
    match (first, last) {
        (Some(lo), Some(hi)) if hi >= lo => Ok((lo, hi)),
        _ => Err(ImageError::InvalidMetadata(
            "Incorrectly finding edges of input masks! Probably some logic error in the code!!!"
                .into(),
        )),
    }
}

fn spectral_increment_hz(coords: &CoordinateSystem) -> Option<f64> {
    let idx = coords.find_coordinate(CoordinateType::Spectral)?;
    let CoordinateModel::Spectral(spec) = coords.coordinate(idx) else {
        return None;
    };
    spec.increment().first().copied()
}
