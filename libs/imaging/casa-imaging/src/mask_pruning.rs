// SPDX-License-Identifier: LGPL-3.0-or-later
//! Plane-wise pruning of existing synthesis masks.

use casa_coordinates::CoordinateType;
use casa_images::{ImageError, ImageReplacementLock, PagedImage};
use casa_imaging_deconvolution::prune_mask_plane;
use std::path::Path;

/// Component counts before and after applying the size cut.
/// A flagged channel has -1 in both arrays.
pub struct RegionCounts {
    /// Four-connected components detected in each plane.
    pub regions: Vec<i64>,
    /// Components strictly smaller than the threshold.
    pub pruned: Vec<i64>,
}

/// Apply CASA's YAPruneRegions to a direction × Stokes I × frequency mask.
///
/// Each unflagged channel keeps the absolute values of surviving pixels.
/// Flagged planes are blank. A zero threshold copies the original data.
/// As in CASA, an absent or mismatched flag vector leaves a blank image and
/// returns no record. The input stays unchanged. Memory for the working
/// pixels and connected components scales with one plane, plus two counts
/// per channel and the image tile caches.
pub fn prune_mask_image(
    input: &Path,
    output: &Path,
    size: f64,
    flags: &[bool],
) -> Result<Option<RegionCounts>, ImageError> {
    let source = PagedImage::<f32>::open(input)?;
    let shape = source.shape().to_vec();
    let &[nx, ny, 1, nchan] = shape.as_slice() else {
        return Err(ImageError::InvalidMetadata(
            "pruneregions requires a four-axis single-polarization mask (#2754)".into(),
        ));
    };
    let coords = source.coordinates();
    if coords.pixel_axis_type(3) != Some(CoordinateType::Spectral) || !size.is_finite() {
        return Err(ImageError::InvalidMetadata(
            "pruneregions requires a final spectral axis and a finite threshold".into(),
        ));
    }
    let io = |error: std::io::Error| ImageError::Io(error.to_string());
    if output.try_exists().map_err(io)? {
        return Err(ImageError::InvalidMetadata(format!(
            "output already exists: {}",
            output.display()
        )));
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::Builder::new()
        .prefix(".pruneregions-")
        .tempdir_in(parent)
        .map_err(io)?;
    let path = staging.path().join("mask");
    let mut dest = PagedImage::<f32>::create(shape, coords.clone(), &path)?;
    let result = prune_planes(&source, &mut dest, [nx, ny, nchan], size, flags)?;
    dest.save()?;
    drop(dest);
    ImageReplacementLock::default()
        .publish_directory(&path, output)
        .map_err(io)?;
    Ok(result)
}

fn prune_planes(
    source: &PagedImage<f32>,
    dest: &mut PagedImage<f32>,
    [nx, ny, nchan]: [usize; 3],
    size: f64,
    flags: &[bool],
) -> Result<Option<RegionCounts>, ImageError> {
    if flags.len() != nchan {
        return Ok(None);
    }
    let mut counts = RegionCounts {
        regions: vec![-1; nchan],
        pruned: vec![-1; nchan],
    };
    for (chan, &flagged) in flags.iter().enumerate() {
        if flagged && size != 0.0 {
            continue;
        }
        let start = [0, 0, 0, chan];
        let mut plane = source.get_slice(&start, &[nx, ny, 1, 1])?;
        if size != 0.0 {
            let mut support: Vec<_> = plane.iter().map(|v| v.abs()).collect();
            let (n, p) = prune_mask_plane(&mut support, [nx, ny], size);
            counts.regions[chan] = n as i64;
            counts.pruned[chan] = p as i64;
            for (pixel, value) in plane.iter_mut().zip(support) {
                *pixel = value;
            }
        }
        dest.put_slice(&plane, &start)?;
    }
    if size == 0.0 {
        counts.regions.clear();
        counts.pruned.clear();
    }
    Ok(Some(counts))
}
