// SPDX-License-Identifier: LGPL-3.0-or-later
//! Local spatial deviation / statistics image generation task (`imdev`).

use std::path::{Path, PathBuf};

use casa_core::quanta::Quantity;
use casa_images::ImageError;

use crate::analysis::imsubimage::DeviationOptions;
use crate::tool::AttachedImage;
use crate::tool::ops_transform::{
    deviation_image, parse_deviation_grid, parse_deviation_interpolation,
};

use super::common::{
    TaskRegion, append_task_history, nonempty, parse_quantity, resolve_bcs_region, tool_error,
};

/// Anchor placement for the local statistics grid in `imdev`.
#[derive(Debug, Clone, Default)]
pub enum ImdevAnchor {
    /// Reference pixel (`"ref"` or empty).
    #[default]
    Reference,
    /// Explicit `[x, y]` grid anchor coordinates.
    Pixel([i64; 2]),
}

/// Box/circle window length parameter (`xlength` / `ylength`) for `imdev`.
#[derive(Debug, Clone)]
pub enum ImdevLength {
    /// Empty / omitted (valid for `ylength` to match `xlength` for circular windows).
    Empty,
    /// Numeric value in pixels.
    Pixels(i64),
    /// Physical or pixel quantity string (`"10pix"`, `"5arcsec"`).
    Quantity(String),
}

impl Default for ImdevLength {
    fn default() -> Self {
        Self::Quantity("1pix".into())
    }
}

impl ImdevLength {
    fn to_quantity(&self, name: &str) -> Result<Option<Quantity>, ImageError> {
        match self {
            Self::Empty => Ok(None),
            Self::Pixels(px) => Quantity::new(*px as f64, "pix").map(Some).map_err(|e| {
                ImageError::CasaSelection(format!("{name} is not a valid quantity: {e}"))
            }),
            Self::Quantity(text) if text.trim().is_empty() => Ok(None),
            Self::Quantity(text) => parse_quantity(text, "pix").map(Some).map_err(|e| {
                ImageError::CasaSelection(format!("{name} is not a valid quantity: {e}"))
            }),
        }
    }
}

/// Parameters for the CASA `imdev` task.
#[derive(Debug, Clone)]
pub struct ImdevRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Output deviation image path (`""` produces error or temporary).
    pub outfile: String,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Rectangular pixel box string.
    pub box_selection: String,
    /// Channel range string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
    /// LEL mask expression.
    pub mask: String,
    /// Overwrite existing `outfile`.
    pub overwrite: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Two-element grid spacing `[dx, dy]`.
    pub grid: Vec<i64>,
    /// Grid anchor pixel placement.
    pub anchor: ImdevAnchor,
    /// Window X width or circle diameter.
    pub xlength: ImdevLength,
    /// Window Y width (`Empty` implies circular window of diameter `xlength`).
    pub ylength: ImdevLength,
    /// Grid interpolation method (`"cubic"`, `"linear"`, `"nearest"`).
    pub interp: String,
    /// Local statistic (`"sigma"`, `"rms"`, `"mean"`, `"median"`, `"madm"`, `"npts"`, ...).
    pub stattype: String,
    /// Statistics algorithm (`"classic"`, `"chauvenet"`, `"fit-half"`, `"hinges-fences"`).
    pub statalg: String,
    /// Z-score cutoff for `"chauvenet"`.
    pub zscore: f64,
    /// Maximum iterations for `"chauvenet"`.
    pub maxiter: i64,
}

impl Default for ImdevRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            outfile: String::new(),
            region: TaskRegion::None,
            box_selection: String::new(),
            chans: String::new(),
            stokes: String::new(),
            mask: String::new(),
            overwrite: false,
            stretch: false,
            grid: vec![1, 1],
            anchor: ImdevAnchor::Reference,
            xlength: ImdevLength::default(),
            ylength: ImdevLength::Empty,
            interp: "cubic".into(),
            stattype: "sigma".into(),
            statalg: "classic".into(),
            zscore: -1.0,
            maxiter: -1,
        }
    }
}

/// Compute a spatially interpolated local statistics image (`imdev`).
///
/// # Errors
/// Returns an error if options are invalid, image selection fails, or statistics fail.
pub fn imdev(request: &ImdevRequest) -> Result<(), ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let reg = resolve_bcs_region(
        &attached,
        &request.box_selection,
        &request.chans,
        &request.stokes,
        "a",
        &request.region,
    )?;
    let grid = parse_deviation_grid(&request.grid).map_err(tool_error)?;
    let interpolation = parse_deviation_interpolation(&request.interp).map_err(tool_error)?;
    let anchor = match request.anchor {
        ImdevAnchor::Reference => None,
        ImdevAnchor::Pixel(pt) => Some(pt),
    };
    let x_length = request
        .xlength
        .to_quantity("xlength")?
        .ok_or_else(|| ImageError::CasaSelection("xlength must be specified".into()))?;
    let y_length = request.ylength.to_quantity("ylength")?;
    let outfile = request.outfile.trim();
    let options = DeviationOptions {
        region: reg.as_subimage_region(),
        mask: nonempty(&request.mask),
        stretch: request.stretch,
        destination: (!outfile.is_empty()).then(|| Path::new(outfile)),
        grid,
        anchor,
        x_length,
        y_length,
        interpolation,
        statistic: &request.stattype,
        algorithm: &request.statalg,
        zscore: request.zscore,
        maxiter: request.maxiter,
    };

    let out = deviation_image(
        &attached,
        outfile,
        request.overwrite,
        options,
        None,
        &|_| false,
    )
    .map_err(tool_error)?;
    drop(out);
    drop(attached);

    if !outfile.is_empty() {
        let call = format!(
            "imdev(imagename={:?}, outfile={:?}, region={}, box={:?}, chans={:?}, stokes={:?}, stattype={:?}, statalg={:?})",
            request.imagename.display().to_string(),
            outfile,
            request.region.history_repr(),
            request.box_selection,
            request.chans,
            request.stokes,
            request.stattype,
            request.statalg,
        );
        append_task_history(Path::new(outfile), "imdev", &call)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn imdev_computes_local_mean_image_and_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let out_path = dir.path().join("dev.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [4.0, 4.0],
        ));
        let mut img = PagedImage::<f32>::create(vec![8, 8], coords, &im_path).unwrap();
        let data = ArrayD::from_elem(IxDyn(&[8, 8]).f(), 4.5_f32);
        img.put_slice(&data, &[0, 0]).unwrap();
        img.save().unwrap();

        imdev(&ImdevRequest {
            imagename: im_path,
            outfile: out_path.to_string_lossy().into_owned(),
            grid: vec![2, 2],
            xlength: ImdevLength::Pixels(3),
            ylength: ImdevLength::Pixels(3),
            stattype: "mean".into(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        let dev = PagedImage::<f32>::open(&out_path).unwrap().get().unwrap();
        assert!((dev[[4, 4]] - 4.5).abs() < 1e-4);
        let hist = casa_images::image_history_entries(&out_path).unwrap();
        assert!(hist[hist.len() - 1].message.contains("imdev"));
    }
}
