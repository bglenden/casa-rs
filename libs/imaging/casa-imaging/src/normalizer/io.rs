// SPDX-License-Identifier: LGPL-3.0-or-later
//! Low-level 4D/5D image access, coordinate checks, facet windowing, streaming
//! mask copies, and atomic staged image creation for modular normalization.

use crate::normalizer::{Store, StoreKind};
use crate::restart::{check_coordinates as check_wcs, product_path};
use crate::synthesis_store::{finite, invalid, open_path, open_product};
use casa_coordinates::CoordinateType;
use casa_core::{ArrayD, ScalarValue, Value};
use casa_images::{ImageError, ImageReplacementLock, PagedImage};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

pub(crate) type Image = PagedImage<f32>;

/// Product member suffix for `kind`, e.g. `"psf"` or `"psf.tt1"`.
pub(crate) fn product_name(kind: StoreKind, base: &str, term: usize) -> String {
    match kind {
        StoreKind::Single => {
            debug_assert_eq!(term, 0, "single-term store only has term 0");
            base.to_string()
        }
        StoreKind::MultiTerm { .. } => {
            if base == "gridwt" {
                "gridwt".to_string()
            } else {
                format!("{base}.tt{term}")
            }
        }
    }
}

/// Number of Taylor-indexed images for `base` under `kind`.
pub(crate) fn term_count(kind: StoreKind, base: &str) -> usize {
    match kind {
        StoreKind::Single => 1,
        StoreKind::MultiTerm { terms } => match base {
            "psf" | "sumwt" | "weight" => 2 * terms - 1,
            "pb" | "gridwt" => 1,
            "residual" | "model" => terms,
            _ => 1,
        },
    }
}

/// Validate a 4D `(nx, ny, npol, nchan)` image with standard CASA axes.
pub(crate) fn dimensions_4d(image: &Image) -> Result<[usize; 4], ImageError> {
    let &[nx, ny, npol, nchan] = image.shape() else {
        return Err(invalid("Expected a 4D synthesis image"));
    };
    let coords = image.coordinates();
    if nx == 0
        || ny == 0
        || npol == 0
        || nchan == 0
        || coords.pixel_axis_type(0) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(1) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(2) != Some(CoordinateType::Stokes)
        || coords.pixel_axis_type(3) != Some(CoordinateType::Spectral)
    {
        return Err(invalid(
            "Expected nonempty direction, Stokes and frequency axes",
        ));
    }
    Ok([nx, ny, npol, nchan])
}

/// Check that a 4D image matches `expected` dimensions.
pub(crate) fn check_4d(image: &Image, expected: [usize; 4]) -> Result<(), ImageError> {
    if dimensions_4d(image)? != expected {
        return Err(invalid("Synthesis image dimensions disagree"));
    }
    Ok(())
}

/// Compare two images' coordinate axes using CASA-style `near` tolerances,
/// allowing independent partition `obsdate` metadata while refusing any real
/// spatial, Stokes, spectral, or linear axis mismatch.
pub(crate) fn check_coordinates(a: &Image, b: &Image) -> Result<(), ImageError> {
    check_wcs(a.coordinates(), b.coordinates()).map_err(invalid)
}

/// Check that two 4D images share both dimensions and coordinate systems.
pub(crate) fn same_grid_4d(a: &Image, b: &Image) -> Result<(), ImageError> {
    check_4d(a, dimensions_4d(b)?)?;
    check_coordinates(a, b)
}

/// Validate a 4D `[nx, ny, 1, nchan]` or 5D `[nx, ny, 1, nchan, nmaps]` density
/// image, returning `[nx, ny, 1, nchan, nmaps]`.
pub(crate) fn density_dimensions(image: &Image) -> Result<[usize; 5], ImageError> {
    let coords = image.coordinates();
    let (nx, ny, nchan, nmaps) = match *image.shape() {
        [nx, ny, 1, nchan] => (nx, ny, nchan, 1),
        [nx, ny, 1, nchan, nmaps] => {
            if coords.pixel_axis_type(4) != Some(CoordinateType::Linear) {
                return Err(invalid("Expected a linear 5th axis on 5D density image"));
            }
            (nx, ny, nchan, nmaps)
        }
        _ => {
            return Err(invalid(
                "Expected a 4D or 5D single-polarization density image",
            ));
        }
    };
    if nx == 0
        || ny == 0
        || nchan == 0
        || nmaps == 0
        || coords.pixel_axis_type(0) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(1) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(2) != Some(CoordinateType::Stokes)
        || coords.pixel_axis_type(3) != Some(CoordinateType::Spectral)
    {
        return Err(invalid("Invalid density image axes or empty dimension"));
    }
    Ok([nx, ny, 1, nchan, nmaps])
}

/// Check that two density images share rank, dimensions, and coordinate systems.
pub(crate) fn same_density_grid(a: &Image, b: &Image) -> Result<(), ImageError> {
    if a.shape() != b.shape() || density_dimensions(a)? != density_dimensions(b)? {
        return Err(invalid("Density image dimensions disagree"));
    }
    check_coordinates(a, b)
}

/// Validate `facets` against spatial dimensions, returning `[facet_nx, facet_ny]`.
pub(crate) fn check_facets(shape: [usize; 4], facets: usize) -> Result<[usize; 2], ImageError> {
    if facets == 0 {
        return Err(invalid("Expected positive facet count"));
    }
    if !shape[0].is_multiple_of(facets) || !shape[1].is_multiple_of(facets) {
        return Err(invalid(format!(
            "Image size {}x{} is not divisible by {facets} facets per side",
            shape[0], shape[1]
        )));
    }
    Ok([shape[0] / facets, shape[1] / facets])
}

/// Reject symlinks before opening or overwriting a product path.
pub(crate) fn check_not_symlink(path: &Path) -> Result<(), ImageError> {
    if path.is_symlink() {
        return Err(invalid(format!(
            "Refusing symlinked synthesis product: {}",
            path.display()
        )));
    }
    Ok(())
}

/// Read one `[nx, ny, 1, 1]` plane at `(pol, chan)`.
pub(crate) fn plane_4d(
    image: &Image,
    nx: usize,
    ny: usize,
    pol: usize,
    chan: usize,
) -> Result<ArrayD<f32>, ImageError> {
    image.get_slice(&[0, 0, pol, chan], &[nx, ny, 1, 1])
}

/// Write one `[nx, ny, 1, 1]` plane at `(pol, chan)`.
pub(crate) fn put_plane_4d(
    image: &mut Image,
    data: &ArrayD<f32>,
    pol: usize,
    chan: usize,
) -> Result<(), ImageError> {
    image.put_slice(data, &[0, 0, pol, chan])
}

/// Read one facet sub-plane `[sx, sy, 1, 1]` at `(origin[0], origin[1], pol, chan)`.
pub(crate) fn facet_slice_4d(
    image: &Image,
    origin: [usize; 2],
    size: [usize; 2],
    pol: usize,
    chan: usize,
) -> Result<ArrayD<f32>, ImageError> {
    image.get_slice(
        &[origin[0], origin[1], pol, chan],
        &[size[0], size[1], 1, 1],
    )
}

/// Write one facet sub-plane `[sx, sy, 1, 1]` at `(origin[0], origin[1], pol, chan)`.
pub(crate) fn put_facet_slice_4d(
    image: &mut Image,
    data: &ArrayD<f32>,
    origin: [usize; 2],
    pol: usize,
    chan: usize,
) -> Result<(), ImageError> {
    image.put_slice(data, &[origin[0], origin[1], pol, chan])
}

/// Read one 2D density plane at `(chan, map)` from a 4D or 5D `.gridwt`.
pub(crate) fn density_plane(
    image: &Image,
    shape: [usize; 5],
    chan: usize,
    map: usize,
) -> Result<ArrayD<f32>, ImageError> {
    if image.ndim() == 5 {
        image.get_slice(&[0, 0, 0, chan, map], &[shape[0], shape[1], 1, 1, 1])
    } else {
        debug_assert_eq!(map, 0);
        image.get_slice(&[0, 0, 0, chan], &[shape[0], shape[1], 1, 1])
    }
}

/// Write one 2D density plane at `(chan, map)` into a 4D or 5D `.gridwt`.
pub(crate) fn put_density_plane(
    image: &mut Image,
    data: &ArrayD<f32>,
    chan: usize,
    map: usize,
) -> Result<(), ImageError> {
    if image.ndim() == 5 {
        image.put_slice(data, &[0, 0, 0, chan, map])
    } else {
        debug_assert_eq!(map, 0);
        image.put_slice(data, &[0, 0, 0, chan])
    }
}

/// Zero masked pixels in a single 4D plane at `(pol, chan)`.
pub(crate) fn valid_pixels_4d(
    image: &Image,
    pol: usize,
    chan: usize,
    values: &ArrayD<f32>,
) -> Result<ArrayD<f32>, ImageError> {
    let mut selected = values.clone();
    if let Some(mask) = image.get_mask_slice(&[0, 0, pol, chan], values.shape(), &[1; 4])? {
        selected.zip_mut_with(&mask, |v, &valid| {
            if !valid {
                *v = 0.;
            }
        });
    }
    Ok(selected)
}

/// Read the `useweightimage` boolean flag from a store's `sumwt` (or `sumwt.tt{term}`).
pub(crate) fn uses_weight(prefix: &Path, kind: StoreKind, term: usize) -> Result<bool, ImageError> {
    let name = product_name(kind, "sumwt", term);
    let weights = open_product(prefix, &name, false)?;
    Ok(matches!(
        weights.misc_info().get("useweightimage"),
        Some(Value::Scalar(ScalarValue::Bool(true)))
    ))
}

/// Read the entire `[facets, facets, npol, nchan]` `sumwt` array (small scalar grid).
pub(crate) fn read_sumwt(
    prefix: &Path,
    kind: StoreKind,
    term: usize,
    facets: usize,
    npol: usize,
    nchan: usize,
) -> Result<(Image, ArrayD<f32>), ImageError> {
    let name = product_name(kind, "sumwt", term);
    let image = open_product(prefix, &name, false)?;
    check_4d(&image, [facets, facets, npol, nchan])?;
    let values = image.get()?;
    finite(&values)?;
    Ok((image, values))
}

/// Discover the 4D store shape from existing `psf`, `residual`, `model`, `pb`,
/// or `weight` images (matching `SIImageStore` / `SIImageStoreMultiTerm`
/// discovery order).
pub(crate) fn discover_store_shape(
    prefix: &Path,
    kind: StoreKind,
) -> Result<[usize; 4], ImageError> {
    let candidates = ["psf", "residual", "model", "pb", "weight"];
    for base in candidates {
        let name = product_name(kind, base, 0);
        let path = product_path(prefix, &name);
        if path.is_dir() {
            check_not_symlink(&path)?;
            return dimensions_4d(&open_product(prefix, &name, false)?);
        }
    }
    Err(invalid(format!(
        "Cannot open synthesis image store at {}",
        prefix.display()
    )))
}

impl Store {
    /// Validate store configuration (`facets >= 1`, `terms >= 1`).
    pub(crate) fn validate_config(&self) -> Result<(), ImageError> {
        if self.facets == 0 {
            return Err(invalid("Expected positive facet count"));
        }
        if let StoreKind::MultiTerm { terms } = self.kind
            && terms == 0
        {
            return Err(invalid("Expected at least one Taylor term"));
        }
        Ok(())
    }

    /// Discover the store's 4D shape from `prefix`, falling back to `parts[0]`
    /// when full products have not yet been created on disk.
    pub(crate) fn shape(&self) -> Result<[usize; 4], ImageError> {
        self.validate_config()?;
        let shape = match discover_store_shape(&self.prefix, self.kind) {
            Ok(s) => s,
            Err(_) if !self.parts.is_empty() => discover_store_shape(&self.parts[0], self.kind)?,
            Err(err) => return Err(err),
        };
        check_facets(shape, self.facets)?;
        Ok(shape)
    }
}

/// A newly created product staged in a private temporary directory until all
/// checks pass and [`StagedImage::publish`] moves it into place. Dropping it
/// before publish removes the temporary directory automatically.
pub(crate) struct StagedImage {
    _dir: TempDir,
    staged_path: PathBuf,
    target_path: PathBuf,
    pub(crate) image: Option<Image>,
}

impl StagedImage {
    /// Create a zero-initialized staged image matching `template`'s shape and
    /// coordinates, optionally copying `misc_info`.
    pub(crate) fn create_like(
        target_path: PathBuf,
        template: &Image,
        copy_misc: bool,
    ) -> Result<Self, ImageError> {
        check_not_symlink(&target_path)?;
        let parent = target_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = tempfile::Builder::new()
            .prefix(".normalizer-")
            .tempdir_in(parent)
            .map_err(invalid)?;
        let staged_path = dir.path().join("image");
        PagedImage::<f32>::create(
            template.shape().to_vec(),
            template.coordinates().clone(),
            &staged_path,
        )?;
        let mut image = open_path(&staged_path, true)?;
        if copy_misc {
            image.set_misc_info(template.misc_info())?;
        }
        if !template.units().is_empty() {
            image.set_units(template.units())?;
        }
        Ok(Self {
            _dir: dir,
            staged_path,
            target_path,
            image: Some(image),
        })
    }

    pub(crate) fn image_mut(&mut self) -> &mut Image {
        self.image.as_mut().expect("staged image still open")
    }

    /// Save and atomically publish the staged image to `target_path`.
    pub(crate) fn publish(mut self) -> Result<(), ImageError> {
        if let Some(mut img) = self.image.take() {
            img.save()?;
        }
        ImageReplacementLock::default()
            .publish_directory(&self.staged_path, &self.target_path)
            .map_err(invalid)
    }
}

/// Create a brand-new generated `mask0` one `[nx, ny, 1, 1]` slice at a time
/// using public `PagedImage` mask APIs, keeping cube mask writes `O(nx * ny)`.
/// Falls back to `update_generated_mask` when `mask0` already exists or for a
/// single plane so all custom/shared/unregistered mask guards stay enforced.
pub(crate) fn write_mask0_streaming(
    dest: &mut Image,
    shape: [usize; 4],
    mut plane_mask: impl FnMut(&Image, usize, usize) -> Result<ArrayD<bool>, ImageError>,
) -> Result<(), ImageError> {
    let [nx, ny, npol, nchan] = shape;
    if npol == 1 && nchan == 1 {
        let slice = plane_mask(dest, 0, 0)?;
        return dest.update_generated_mask(&slice);
    }
    if dest.default_mask_name().is_some() || dest.mask_names().iter().any(|m| m == "mask0") {
        let mut full = ArrayD::<bool>::from_elem(ndarray::IxDyn(&[nx, ny, npol, nchan]), false);
        for pol in 0..npol {
            for chan in 0..nchan {
                let slice = plane_mask(dest, pol, chan)?;
                for x in 0..nx {
                    for y in 0..ny {
                        full[[x, y, pol, chan]] = slice[[x, y, 0, 0]];
                    }
                }
            }
        }
        return dest.update_generated_mask(&full);
    }
    let mask_path = dest.name().ok_or(ImageError::NotPersistent)?.join("mask0");
    if mask_path.is_symlink() || mask_path.try_exists().map_err(invalid)? {
        return Err(invalid("Cannot replace a custom or shared image mask"));
    }
    let result = (|| -> Result<(), ImageError> {
        for pol in 0..npol {
            for chan in 0..nchan {
                let slice = plane_mask(dest, pol, chan)?;
                dest.put_mask_slice("mask0", &slice, &[0, 0, pol, chan])?;
            }
        }
        dest.set_default_mask("mask0")
    })();
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&mask_path);
    }
    result
}

/// Copy `mask0` from `pb` onto `dest`, streaming one `[nx, ny, 1, 1]` slice at
/// a time on cubes so memory stays `O(nx * ny)`.
pub(crate) fn copy_mask0_streaming(
    pb: &Image,
    dest: &mut Image,
    shape: [usize; 4],
) -> Result<(), ImageError> {
    let [nx, ny, _, _] = shape;
    write_mask0_streaming(dest, shape, |_, pol, chan| {
        pb.get_mask_slice(&[0, 0, pol, chan], &[nx, ny, 1, 1], &[1; 4])?
            .ok_or_else(|| invalid("Primary beam mask0 missing during copy"))
    })
}
