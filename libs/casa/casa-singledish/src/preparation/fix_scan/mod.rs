// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish scanning-noise removal (`sdfixscan`) via Pressed-out and Basket-Weaving.

mod basket_weaving;
mod pressed_out;

use std::path::{Path, PathBuf};

use casa_imageanalysis::tool::attachment::{
    AttachedImage, conflicting_images, ensure_outfile_does_not_alias_input, in_use_by_expression,
    key as image_registry_key, registry,
};
use casa_imageanalysis::tool::metadata::set_history_casa;
use casa_imageanalysis::tool::pixels::{ChunkData, read_chunk_casa};
use casa_imageanalysis::{ImageHeaderSummary, ImsubimageRequest, imhead, imsubimage};
use casa_tables::publication::{
    exchange_directories, lock_table_tree_for_exclusive_replacement, open_directory_identity,
    rename_without_replacing,
};
use casa_tables::{Table, TableOptions};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

/// Angular or scale-factor size parameter for Pressed-out (`sdfixscan`) smoothing.
#[derive(Debug, Clone, PartialEq)]
pub enum FixScanSize {
    /// Numeric value (`arcsec` for `beamsize`, or dimensionless scale factor of `beamsize` for `smoothsize`).
    Numeric(f64),
    /// CASA angular quantity string (e.g. `"10.0arcsec"` or `"1arcmin"`).
    Quantity(String),
}

/// Settings for Sofue & Reich (1979) Pressed-out polynomial baseline subtraction.
#[derive(Debug, Clone, PartialEq)]
pub struct FixScanPressedOut {
    /// Non-negative polynomial order fitted along the scan axis.
    pub numpoly: usize,
    /// Observed beam size (numeric `arcsec` or angular quantity string).
    pub beamsize: FixScanSize,
    /// Smoothing kernel size (numeric multiplier of `beamsize` or angular quantity string).
    pub smoothsize: FixScanSize,
}

/// Processing algorithm for `sdfixscan`.
#[derive(Debug, Clone, PartialEq)]
pub enum FixScanMode {
    /// Emerson & Grave (1988) FFT-based Basket-Weaving across two or more images.
    BasketWeaving {
        /// Mask width percentage(s) in Fourier space (`> 0` covers scan direction frequencies).
        maskwidth: Vec<f64>,
    },
    /// Sofue & Reich (1979) Pressed-out polynomial subtraction on a single image.
    PressedOut(FixScanPressedOut),
}

/// Configuration for single-dish image scanning-noise removal (`sdfixscan`).
#[derive(Debug, Clone)]
pub struct SingleDishFixScan<'a> {
    /// Input single-dish image path(s) (CASA paged image or FITS).
    pub infiles: &'a [&'a Path],
    /// Processing mode and mode-specific parameters.
    pub mode: FixScanMode,
    /// Scan position angle(s) in degrees counterclockwise from the horizontal axis.
    pub direction: &'a [f64],
    /// Upper pixel-value threshold (`0.0` with `tmin == 0.0` disables thresholding).
    pub tmax: f64,
    /// Lower pixel-value threshold (`0.0` with `tmax == 0.0` disables thresholding).
    pub tmin: f64,
    /// Destination CASA image path (`""` defaults to `"sdfixscan.out.im"`).
    pub outfile: &'a Path,
    /// Replace an existing output image after successful processing.
    pub overwrite: bool,
}

/// Summary returned after publishing an `sdfixscan` product.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixScanReport {
    /// Published CASA image path.
    pub outfile: PathBuf,
    /// Output image shape.
    pub shape: Vec<usize>,
}

/// Remove raster scanning stripes from single-dish images (`sdfixscan`).
///
/// # Errors
/// Returns an error if input images, directions, smoothing sizes, or thresholds
/// are invalid, if inputs have incompatible shapes or lack direction axes,
/// or if output validation/publication fails.
pub fn fix_scan(request: &SingleDishFixScan<'_>) -> Result<FixScanReport, String> {
    let outfile = resolve_outfile(request.outfile);
    let threshold = Threshold::from_limits(request.tmin, request.tmax)?;

    match &request.mode {
        FixScanMode::PressedOut(pressed) => {
            if request.infiles.len() != 1 {
                return Err("infiles allows only one input file for pressed-out method.".into());
            }
            if request.direction.len() != 1 {
                return Err("direction allows only one direction for pressed-out method.".into());
            }
            validate_inputs_and_output(request.infiles, &outfile, request.overwrite)?;
            pressed_out::run(
                request.infiles[0],
                pressed,
                request.direction[0],
                threshold,
                &outfile,
                request.overwrite,
            )
        }
        FixScanMode::BasketWeaving { maskwidth } => {
            if request.infiles.len() < 2 {
                return Err("infiles should be a list of input images for Basket-Weaving.".into());
            }
            if request.direction.len() < 2 {
                return Err("direction must have at least two different direction.".into());
            }
            validate_inputs_and_output(request.infiles, &outfile, request.overwrite)?;
            basket_weaving::run(
                request.infiles,
                request.direction,
                maskwidth,
                threshold,
                &outfile,
                request.overwrite,
            )
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Threshold {
    pub(super) min: Option<f64>,
    pub(super) max: Option<f64>,
}

impl Threshold {
    fn from_limits(tmin: f64, tmax: f64) -> Result<Self, String> {
        if !tmin.is_finite() || !tmax.is_finite() {
            return Err("tmin and tmax must be finite numbers.".into());
        }
        if tmin == 0.0 && tmax == 0.0 {
            Ok(Self {
                min: None,
                max: None,
            })
        } else if tmin > tmax {
            tracing::info!("tmin > tmax. Swapped.");
            Ok(Self {
                min: Some(tmax),
                max: Some(tmin),
            })
        } else if tmin == tmax {
            if tmin > 0.0 {
                tracing::info!("tmin == tmax. Use tmin as minimum threshold.");
                Ok(Self {
                    min: Some(tmin),
                    max: None,
                })
            } else {
                tracing::info!("tmin == tmax. Use tmax as maximum threshold.");
                Ok(Self {
                    min: None,
                    max: Some(tmin),
                })
            }
        } else {
            Ok(Self {
                min: Some(tmin),
                max: Some(tmax),
            })
        }
    }

    pub(super) fn accepts(self, value: f64) -> bool {
        self.min.is_none_or(|lo| value >= lo) && self.max.is_none_or(|hi| value <= hi)
    }
}

pub(super) struct ImageLayout {
    pub(super) shape: Vec<usize>,
    pub(super) dir_axes: [usize; 2],
    pub(super) non_dir_axes: Vec<usize>,
    pub(super) has_mask: bool,
    pub(super) is_float32: bool,
}

pub(super) fn inspect_image_layout(path: &Path) -> Result<ImageLayout, String> {
    let summary: ImageHeaderSummary = imhead(path).map_err(|error| error.to_string())?;
    let pixel_type = summary.pixel_type.to_ascii_lowercase();
    let is_float32 = match pixel_type.as_str() {
        "float" | "float32" => true,
        "double" | "float64" => false,
        _ => {
            return Err(format!(
                "sdfixscan only supports real-valued images, got {}",
                summary.pixel_type
            ));
        }
    };
    let dir_indices: Vec<usize> = summary
        .axes
        .iter()
        .filter(|axis| axis.coordinate_type == "Direction")
        .map(|axis| axis.axis)
        .collect();
    if dir_indices.len() < 2 {
        return Err("Direction axes don't exist.".into());
    }
    let dir_axes = [dir_indices[0], dir_indices[1]];
    let non_dir_axes = (0..summary.shape.len())
        .filter(|axis| *axis != dir_axes[0] && *axis != dir_axes[1])
        .collect();
    Ok(ImageLayout {
        shape: summary.shape,
        dir_axes,
        non_dir_axes,
        has_mask: summary.has_mask,
        is_float32,
    })
}

pub(super) fn read_pixel_plane(
    attached: &AttachedImage,
    blc: &[i64],
    trc: &[i64],
    nx: usize,
    ny: usize,
) -> Result<ArrayD<f64>, String> {
    let ChunkData::Floats { values, .. } =
        read_chunk_casa(attached, blc, trc, &[], &[], false, false)
            .map_err(|error| error.to_string())?
    else {
        return Err("Expected real-valued pixel chunk.".into());
    };
    ArrayD::from_shape_vec(IxDyn(&[nx, ny]).f(), values).map_err(|error| error.to_string())
}

pub(super) fn read_mask_plane(
    attached: &AttachedImage,
    blc: &[i64],
    trc: &[i64],
    nx: usize,
    ny: usize,
) -> Result<ArrayD<bool>, String> {
    let ChunkData::Bools { values, .. } =
        read_chunk_casa(attached, blc, trc, &[], &[], false, true)
            .map_err(|error| error.to_string())?
    else {
        return Err("Expected boolean mask chunk.".into());
    };
    ArrayD::from_shape_vec(IxDyn(&[nx, ny]).f(), values).map_err(|error| error.to_string())
}

pub(super) fn for_each_plane(
    shape: &[usize],
    dir_axes: [usize; 2],
    non_dir_axes: &[usize],
    mut f: impl FnMut(&[i64], &[i64]) -> Result<(), String>,
) -> Result<(), String> {
    let mut blc = vec![0i64; shape.len()];
    let mut trc = vec![0i64; shape.len()];
    for axis in dir_axes {
        blc[axis] = 0;
        trc[axis] = (shape[axis] - 1) as i64;
    }
    if non_dir_axes.is_empty() {
        return f(&blc, &trc);
    }
    let total: usize = non_dir_axes.iter().map(|&a| shape[a]).product();
    for mut linear in 0..total {
        for &axis in non_dir_axes {
            let idx = (linear % shape[axis]) as i64;
            linear /= shape[axis];
            blc[axis] = idx;
            trc[axis] = idx;
        }
        f(&blc, &trc)?;
    }
    Ok(())
}

pub(super) struct StagedImageOutput {
    target: PathBuf,
    overwrite: bool,
    stage: tempfile::TempDir,
    pub(super) product: PathBuf,
}

impl StagedImageOutput {
    pub(super) fn prepare(
        template_input: &Path,
        outfile: &Path,
        overwrite: bool,
    ) -> Result<Self, String> {
        let target = std::path::absolute(outfile).map_err(|error| error.to_string())?;
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or_else(|| "Invalid output image path.".to_string())?;
        if !parent.is_dir() {
            return Err(format!(
                "Directory: {} does not exist and cannot be created",
                parent.display()
            ));
        }
        let stage = tempfile::Builder::new()
            .prefix(".casa-rs-sdfixscan-")
            .tempdir_in(parent)
            .map_err(|error| error.to_string())?;
        let product = stage.path().join("image");

        imsubimage(&ImsubimageRequest {
            imagename: template_input.to_path_buf(),
            outfile: product.clone(),
            overwrite: true,
            verbose: false,
            ..ImsubimageRequest::default()
        })
        .map_err(|error| error.to_string())?;

        Ok(Self {
            target,
            overwrite,
            stage,
            product,
        })
    }

    pub(super) fn publish(self, history_call: &str) -> Result<(), String> {
        {
            let attached = AttachedImage::open(&self.product).map_err(|error| error.to_string())?;
            set_history_casa(&attached, "sdfixscan", vec![history_call.to_owned()])
                .map_err(|error| error.to_string())?;
        }

        if self.target.symlink_metadata().is_err() {
            return rename_without_replacing(&self.product, &self.target)
                .map_err(|error| error.to_string());
        }
        if !self.overwrite {
            return Err(format!("Output file '{}' exists.", self.target.display()));
        }
        Table::open_metadata_only(TableOptions::new(&self.target)).map_err(|_| {
            format!(
                "Table {} already exists (and is not a true table directory)",
                self.target.display()
            )
        })?;
        let key = image_registry_key(&self.target).map_err(|error| error.to_string())?;
        let reg = registry();
        if conflicting_images(&reg, &key, 0) || in_use_by_expression(&reg, &key) {
            return Err(format!(
                "Cannot overwrite {} because table is still open",
                self.target.display()
            ));
        }
        drop(reg);
        let _locks =
            lock_table_tree_for_exclusive_replacement(&key).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        let _identity = open_directory_identity(&self.target).map_err(|error| error.to_string())?;
        exchange_directories(&self.product, &self.target).map_err(|error| error.to_string())?;
        drop(self.stage);
        Ok(())
    }
}

fn resolve_outfile(outfile: &Path) -> PathBuf {
    if outfile.as_os_str().is_empty() || outfile.to_string_lossy().trim().is_empty() {
        PathBuf::from("sdfixscan.out.im")
    } else {
        outfile.to_path_buf()
    }
}

fn validate_inputs_and_output(
    infiles: &[&Path],
    outfile: &Path,
    overwrite: bool,
) -> Result<(), String> {
    for &input in infiles {
        if input.as_os_str().is_empty() || !input.exists() {
            return Err(format!("Input image '{}' does not exist.", input.display()));
        }
    }
    if outfile.symlink_metadata().is_ok() && !overwrite {
        return Err(format!("Output file '{}' exists.", outfile.display()));
    }
    for &input in infiles {
        ensure_outfile_does_not_alias_input(outfile, input).map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_outfile_defaults_to_sdfixscan_out_im() {
        assert_eq!(
            resolve_outfile(Path::new("")),
            PathBuf::from("sdfixscan.out.im")
        );
        assert_eq!(
            resolve_outfile(Path::new("   ")),
            PathBuf::from("sdfixscan.out.im")
        );
        assert_eq!(
            resolve_outfile(Path::new("custom.im")),
            PathBuf::from("custom.im")
        );
    }

    #[test]
    fn threshold_handles_zero_swap_and_equal_bounds() {
        let none = Threshold::from_limits(0.0, 0.0).unwrap();
        assert!(none.accepts(-1e6) && none.accepts(1e6));

        let swapped = Threshold::from_limits(1.0, -0.5).unwrap();
        assert!(swapped.accepts(0.0));
        assert!(!swapped.accepts(1.1));
        assert!(!swapped.accepts(-0.6));

        let lower_only = Threshold::from_limits(0.5, 0.5).unwrap();
        assert!(lower_only.accepts(10.0) && !lower_only.accepts(0.4));

        let upper_only = Threshold::from_limits(-0.5, -0.5).unwrap();
        assert!(upper_only.accepts(-10.0) && !upper_only.accepts(0.0));
    }
}
