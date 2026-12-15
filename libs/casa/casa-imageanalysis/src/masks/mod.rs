// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA `makemask` task implementation: `list`, `copy` (and merge), `expand`,
//! `delete`, and `setdefaultmask`.

mod copy;
mod expand;
mod parse;
mod regrid;

use std::path::Path;

use casa_images::{AnyPagedImage, ImageError};

pub use parse::{MakemaskFreqs, MakemaskMode, MakemaskRequest, MakemaskSummary, split_mask_target};

/// Execute CASA's `makemask` task (`list`, `copy`, `expand`, `delete`, `setdefaultmask`).
///
/// # Errors
///
/// Returns an error for missing input images/masks, invalid mode or frequency
/// specifications, overwrite conflicts when `overwrite == false`, or image I/O failures.
pub fn makemask(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
    let mode = MakemaskMode::parse(&request.mode)?;
    match mode {
        MakemaskMode::List => run_list(request),
        MakemaskMode::SetDefaultMask => run_setdefault(request),
        MakemaskMode::Delete => run_delete(request),
        MakemaskMode::Copy => copy::run_copy(request),
        MakemaskMode::Expand => expand::run_expand(request),
    }
}

fn run_list(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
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
    let (mut masks, default_mask) = parse::read_internal_mask_names(inpimage)?;
    masks.retain(|m| m != "T");
    let log = if masks.is_empty() {
        format!(
            "No internal (T/F) masks were found in {}",
            inpimage.display()
        )
    } else {
        let formatted: Vec<String> = masks
            .iter()
            .map(|m| {
                if default_mask.as_deref() == Some(m.as_str()) {
                    format!("'{m}'(default)")
                } else {
                    format!("'{m}'")
                }
            })
            .collect();
        format!(
            "Internal (T/F) masks in {}: {}",
            inpimage.display(),
            formatted.join(", ")
        )
    };
    Ok(MakemaskSummary {
        mode: MakemaskMode::List,
        output: None,
        masks,
        default_mask,
        logs: vec![log],
    })
}

fn run_setdefault(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
    let spec = request
        .inpmask
        .first()
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let (parent_s, bmask) = split_mask_target(spec);
    if bmask.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "Missing an internal mask name".into(),
        ));
    }
    let parent = Path::new(parent_s);
    if !parent.is_dir() {
        return Err(ImageError::Io(format!("Cannot find the image={parent_s}")));
    }
    let mut img = AnyPagedImage::open(parent)?;
    match &mut img {
        AnyPagedImage::Float32(i) => i.set_default_mask(bmask)?,
        AnyPagedImage::Float64(i) => i.set_default_mask(bmask)?,
        AnyPagedImage::Complex32(i) => i.set_default_mask(bmask)?,
        AnyPagedImage::Complex64(i) => i.set_default_mask(bmask)?,
    }
    img.save()?;
    let (masks, default_mask) = parse::read_internal_mask_names(parent)?;
    Ok(MakemaskSummary {
        mode: MakemaskMode::SetDefaultMask,
        output: None,
        masks,
        default_mask,
        logs: vec![format!("Set {bmask} as a default internal mask")],
    })
}

fn run_delete(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
    let spec = request
        .inpmask
        .first()
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let (parent_s, bmask) = split_mask_target(spec);
    if bmask.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "Missing an internal mask name".into(),
        ));
    }
    let parent = Path::new(parent_s);
    if !parent.is_dir() {
        return Err(ImageError::Io(format!("Cannot find the image={parent_s}")));
    }
    let mut img = AnyPagedImage::open(parent)?;
    let (was_default, remaining) = match &mut img {
        AnyPagedImage::Float32(i) => {
            let def = i.default_mask_name().as_deref() == Some(bmask);
            i.remove_mask(bmask)?;
            let rem = i.mask_names();
            if def && let Some(first) = rem.first() {
                i.set_default_mask(first)?;
            }
            (def, rem)
        }
        AnyPagedImage::Float64(i) => {
            let def = i.default_mask_name().as_deref() == Some(bmask);
            i.remove_mask(bmask)?;
            let rem = i.mask_names();
            if def && let Some(first) = rem.first() {
                i.set_default_mask(first)?;
            }
            (def, rem)
        }
        AnyPagedImage::Complex32(i) => {
            let def = i.default_mask_name().as_deref() == Some(bmask);
            i.remove_mask(bmask)?;
            let rem = i.mask_names();
            if def && let Some(first) = rem.first() {
                i.set_default_mask(first)?;
            }
            (def, rem)
        }
        AnyPagedImage::Complex64(i) => {
            let def = i.default_mask_name().as_deref() == Some(bmask);
            i.remove_mask(bmask)?;
            let rem = i.mask_names();
            if def && let Some(first) = rem.first() {
                i.set_default_mask(first)?;
            }
            (def, rem)
        }
    };
    img.save()?;
    let default_mask = if was_default {
        remaining.first().cloned()
    } else {
        parse::read_internal_mask_names(parent)?.1
    };
    Ok(MakemaskSummary {
        mode: MakemaskMode::Delete,
        output: None,
        masks: remaining,
        default_mask,
        logs: vec![format!("Deleting the internal mask, {bmask}")],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::defaults::coordinate_system_for_shape;
    use casa_images::Image;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn makemask_copy_expand_setdefault_delete_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("base.im");
        let shape = [8, 8, 1, 4];
        let coords = coordinate_system_for_shape(&shape, false);
        let mut img = Image::create(shape.to_vec(), coords.clone(), &im_path).unwrap();
        let mut data = ArrayD::<f32>::zeros(IxDyn(&shape).f());
        data[[4, 4, 0, 1]] = 1.0;
        img.put_slice(&data, &[0; 4]).unwrap();
        img.save().unwrap();
        drop(img);

        // Copy 1/0 image to an internal T/F mask and back.
        let out_b = format!("{}:b1", dir.path().join("with_b.im").display());
        let res = makemask(&MakemaskRequest {
            mode: "copy".into(),
            inpimage: vec![im_path.clone()],
            inpmask: vec![im_path.to_string_lossy().into_owned()],
            output: out_b.clone(),
            ..MakemaskRequest::default()
        })
        .unwrap();
        assert_eq!(res.masks, vec!["b1"]);
        assert_eq!(res.default_mask.as_deref(), Some("b1"));

        // List mode.
        let listed = makemask(&MakemaskRequest {
            mode: "list".into(),
            inpimage: vec![dir.path().join("with_b.im")],
            ..MakemaskRequest::default()
        })
        .unwrap();
        assert_eq!(listed.masks, vec!["b1"]);

        // Copy second mask, setdefaultmask, delete.
        let out_b2 = format!("{}:b2", dir.path().join("with_b.im").display());
        makemask(&MakemaskRequest {
            mode: "copy".into(),
            inpimage: vec![im_path.clone()],
            inpmask: vec![out_b.clone()],
            output: out_b2.clone(),
            ..MakemaskRequest::default()
        })
        .unwrap();
        makemask(&MakemaskRequest {
            mode: "setdefaultmask".into(),
            inpmask: vec![out_b],
            ..MakemaskRequest::default()
        })
        .unwrap();
        let del = makemask(&MakemaskRequest {
            mode: "delete".into(),
            inpmask: vec![out_b2],
            ..MakemaskRequest::default()
        })
        .unwrap();
        assert_eq!(del.masks, vec!["b1"]);

        // Expand continuum mask to cube.
        let cont_path = dir.path().join("cont.im");
        let cont_shape = [8, 8, 1, 1];
        let cont_coords = coordinate_system_for_shape(&cont_shape, false);
        let mut cont = Image::create(cont_shape.to_vec(), cont_coords, &cont_path).unwrap();
        let mut cdata = ArrayD::<f32>::zeros(IxDyn(&cont_shape).f());
        cdata[[3, 3, 0, 0]] = 1.0;
        cont.put_slice(&cdata, &[0; 4]).unwrap();
        cont.save().unwrap();
        drop(cont);

        let exp_path = dir.path().join("expanded.im");
        makemask(&MakemaskRequest {
            mode: "expand".into(),
            inpimage: vec![im_path],
            inpmask: vec![cont_path.to_string_lossy().into_owned()],
            output: exp_path.to_string_lossy().into_owned(),
            outfreqs: MakemaskFreqs::Channels(vec![1, 2]),
            ..MakemaskRequest::default()
        })
        .unwrap();
        let exp = Image::open(&exp_path).unwrap().get().unwrap();
        assert_eq!(exp[[3, 3, 0, 0]], 0.0);
        assert_eq!(exp[[3, 3, 0, 1]], 1.0);
        assert_eq!(exp[[3, 3, 0, 2]], 1.0);
        assert_eq!(exp[[3, 3, 0, 3]], 0.0);
    }

    #[test]
    fn copy_internal_mask_to_new_parent_same_mask_name_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("src.im");
        let shape = [6, 6, 1, 1];
        let coords = coordinate_system_for_shape(&shape, false);
        let mut src = Image::create(shape.to_vec(), coords, &src_path).unwrap();
        let mut mask = ArrayD::from_elem(IxDyn(&shape).f(), false);
        mask[[2, 3, 0, 0]] = true;
        src.make_mask("mask0", true, true).unwrap();
        src.put_mask("mask0", &mask).unwrap();
        src.save().unwrap();
        drop(src);

        let dst_parent = dir.path().join("dst.im");
        let res = makemask(&MakemaskRequest {
            mode: "copy".into(),
            inpimage: vec![src_path.clone()],
            inpmask: vec![format!("{}:mask0", src_path.display())],
            output: format!("{}:mask0", dst_parent.display()),
            overwrite: false,
            ..MakemaskRequest::default()
        })
        .unwrap();
        assert_eq!(res.masks, vec!["mask0"]);
        let out_mask = Image::open(&dst_parent)
            .unwrap()
            .get_mask()
            .unwrap()
            .unwrap();
        assert_eq!(out_mask, mask);
    }
}
