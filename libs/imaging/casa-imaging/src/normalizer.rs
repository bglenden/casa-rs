// SPDX-License-Identifier: LGPL-3.0-or-later
//! Saved synthesis products for modular CLEAN. Each operation takes its
//! image locks only for the call. Normalization keeps a constant number
//! of continuum planes, and transfers one plane per open part at a time.

use crate::restart::product_path;
use crate::synthesis_density::{self, Density, DensitySum};
use crate::synthesis_store::{
    check, dimensions, finite, invalid, open_product, plane, valid_pixels,
};
use casa_core::{ArrayD, ScalarValue, Value};
use casa_images::ImageError;
use casa_images::PagedImage;
use casa_imaging_deconvolution::casa_divides_plane;
use casa_imaging_model::{
    PrimaryBeamValidityPolicy, ProductBlankingPolicy, ProductNormalization,
    ProductSupportComparison,
};
use casa_imaging_products::{MosaicSensitivity, ResidualFamily};
use std::path::{Path, PathBuf};

fn same_grid(a: &PagedImage<f32>, b: &PagedImage<f32>) -> Result<(), ImageError> {
    check(a, dimensions(b)?)?;
    crate::synthesis_store::check_coordinates(a, b)
}

/// Persistent image-store identity. Handles share paths, never borrowed image locks.
#[derive(Clone, Debug)]
pub struct Store {
    /// Product name without suffix.
    pub prefix: PathBuf,
    /// Existing partition stores, in addition order.
    pub parts: Vec<PathBuf>,
}

/// Parameters of a single-term normalization pass.
#[derive(Clone, Copy)]
pub struct Parameters {
    /// Signed primary-beam threshold.
    pub limit: f32,
    /// PSF main-lobe fit cutoff.
    pub cutoff: f32,
    /// Requested residual units.
    pub mode: ProductNormalization,
}

/// Operation on a saved synthesis product.
#[derive(Clone, Copy, PartialEq)]
pub enum Operation {
    /// Normalize a PSF by its peak and update its beam.
    Psf,
    /// Divide the sensitivity image by the sum of weights.
    Weight,
    /// Compute the primary beam.
    Beam,
    /// Convert a residual, optionally in single-dish units.
    Residual(bool),
    /// Convert a model to physical units.
    Divide,
    /// Convert a model to apparent units.
    Multiply,
}

/// Product family to sum over existing part images.
#[derive(Clone, Copy)]
pub enum Gather {
    /// PSF and weights.
    Psf,
    /// Residuals only.
    Residual,
    /// Gridded weights.
    Density,
}

impl Store {
    /// Check that the store has the image used by CASA to discover its coordinates.
    fn shape(&self) -> Result<[usize; 3], ImageError> {
        let name = ["psf", "residual"]
            .into_iter()
            .find(|&name| product_path(&self.prefix, name).is_dir())
            .ok_or_else(|| invalid("Cannot open the synthesis PSF or residual (#2756)"))?;
        let shape = dimensions(&open_product(&self.prefix, name, false)?)?;
        if shape[2] != 1 {
            return Err(invalid("Expected continuum products (#2756)"));
        }
        Ok(shape)
    }

    /// Combine full-size images from the specified input partitions.
    pub fn gather(&self, what: Gather) -> Result<(), ImageError> {
        let store_shape = self.shape()?;
        if self.parts.is_empty() {
            return Ok(());
        }
        let weighted = if matches!(what, Gather::Psf) {
            self.parts
                .iter()
                .map(|part| Self::uses_weight(part))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![]
        };
        let members: &[&str] = match what {
            Gather::Psf => {
                if weighted.contains(&true) {
                    &["psf", "sumwt", "weight"]
                } else {
                    &["psf", "sumwt"]
                }
            }
            Gather::Residual => &["residual"],
            Gather::Density => &["gridwt"],
        };
        let mut results = vec![];
        for &name in members {
            let output = open_product(&self.prefix, name, true)?;
            let shape = dimensions(&output)?;
            if name == "sumwt" {
                check(&output, [1, 1, 1])?;
            } else if name != "gridwt" {
                check(&output, store_shape)?;
            }
            if shape[2] != 1 {
                return Err(invalid(
                    "Partition gathering requires continuum products (#2756)",
                ));
            }
            let mut density = if name == "gridwt" {
                Some(DensitySum::new(Density::read(&output)?))
            } else {
                None
            };
            let mut sum = plane(&output, 0)?;
            sum.fill(0.);
            for (i, part) in self.parts.iter().enumerate() {
                if name == "weight" && !weighted[i] {
                    continue;
                }
                let source = open_product(part, name, false)?;
                if name == "psf" {
                    check(&source, shape)?;
                } else {
                    same_grid(&source, &output)?;
                }
                let pixels = plane(&source, 0)?;
                if let Some(d) = &mut density {
                    d.add(Density::read(&source)?, &pixels)?;
                }
                sum += &pixels;
            }
            finite(&sum)?;
            results.push((name, output, sum, density));
        }
        for (name, mut output, sum, density) in results {
            if let Some(d) = density {
                let mut info = output.misc_info();
                d.finish(&sum, &mut info)?;
                output.set_misc_info(info)?;
            }
            if name == "sumwt"
                && let Some(&flag) = weighted.last()
            {
                let mut info = output.misc_info();
                info.upsert("useweightimage", Value::Scalar(ScalarValue::Bool(flag)));
                output.set_misc_info(info)?;
            }
            output.put_slice(&sum, &[0; 4])?;
            output.save()?;
        }
        Ok(())
    }

    /// Copy the model or density to every existing part after checking each shape.
    pub fn scatter(&self, density: bool) -> Result<String, ImageError> {
        let store_shape = self.shape()?;
        if self.parts.is_empty() {
            return Ok(String::new());
        }
        let name = if density { "gridwt" } else { "model" };
        let source = open_product(&self.prefix, name, false)?;
        let shape = dimensions(&source)?;
        if !density {
            check(&source, store_shape)?;
        }
        if shape[2] != 1 {
            return Err(invalid(
                "Only simple continuum transfers are supported (#2756)",
            ));
        }
        let raw = plane(&source, 0)?;
        let metadata = if density {
            Some(DensitySum::new(Density::read(&source)?))
        } else {
            None
        };
        let pixels = if density {
            synthesis_density::check_pixels(&raw)?;
            raw
        } else {
            valid_pixels(&source, 0, &raw)?
        };
        finite(&pixels)?;
        let mut outputs = vec![];
        for part in &self.parts {
            let output = open_product(part, name, true)?;
            same_grid(&output, &source)?;
            if let Some(d) = &metadata {
                // CASA copies the plane only. The returned global path supplies
                // the combined coefficients to synthesisimager.setweightdensity.
                d.check(Density::read(&output)?)?;
            }
            outputs.push(output);
        }
        for mut output in outputs {
            if !density {
                output.set_units("Jy/pixel")?;
            }
            output.put_slice(&pixels, &[0; 4])?;
            output.save()?;
        }
        Ok(product_path(&self.prefix, name).display().to_string())
    }

    fn uses_weight(prefix: &Path) -> Result<bool, ImageError> {
        let weights = open_product(prefix, "sumwt", false)?;
        Ok(matches!(
            weights.misc_info().get("useweightimage"),
            Some(Value::Scalar(ScalarValue::Bool(true)))
        ))
    }

    /// Fit the PSF after a separate gathering or normalization step.
    pub fn fit(&self, cutoff: f32) -> Result<(), ImageError> {
        let mut image = open_product(&self.prefix, "psf", true)?;
        let pixels = plane(&image, 0)?;
        crate::psf_fit::ensure_beam(&mut image, &pixels, cutoff)?;
        image.save()
    }

    /// Normalize one existing continuum image in place.
    pub fn normalize(&self, p: Parameters, op: Operation) -> Result<(), ImageError> {
        use Operation::*;
        let store_shape = self.shape()?;
        let name = match op {
            Psf => "psf",
            Weight => "weight",
            Beam => "pb",
            Residual(_) => "residual",
            Divide | Multiply => "model",
        };
        let weighted = Self::uses_weight(&self.prefix)?;
        if !weighted && matches!(op, Weight | Divide | Multiply) {
            return Ok(());
        }
        let mut image = open_product(&self.prefix, name, true)?;
        check(&image, store_shape)?;
        if op != Psf {
            crate::synthesis_store::check_coordinates(
                &image,
                &open_product(&self.prefix, "sumwt", false)?,
            )?;
        }
        let mut data = if op == Beam
            && let Some(part) = self.parts.first()
        {
            let input = open_product(part, "pb", false)?;
            same_grid(&image, &input)?;
            plane(&input, 0)?
        } else {
            plane(&image, 0)?
        };
        if op == Psf {
            let peak = valid_pixels(&image, 0, &data)?
                .iter()
                .copied()
                .fold(0., f32::max);
            divide(&mut data, peak);
        } else if op == Weight || matches!(op, Residual(false)) && !weighted {
            divide(&mut data, self.sum_weight()?);
        } else if weighted {
            let weight = open_product(&self.prefix, "weight", false)?;
            same_grid(&weight, &image)?;
            let w = plane(&weight, 0)?;
            let sum = if op == Residual(false) {
                self.sum_weight()?
            } else {
                1.
            };
            p.weighted(&mut data, &w, sum, op)?;
        } else if op == Beam {
            let peak = valid_pixels(&image, 0, &data)?
                .iter()
                .copied()
                .fold(f32::NEG_INFINITY, f32::max)
                .abs()
                .max(1.);
            data.mapv_inplace(|v| v / peak);
            data.mapv_inplace(|v| if v > p.limit.abs() { v } else { 0. });
        }
        finite(&data)?;
        if op == Beam && image.default_mask_name().is_none() {
            image.update_generated_mask(&data.mapv(|v| v > p.limit.abs()))?;
        }
        if matches!(op, Residual(_))
            && p.limit >= 0.
            && image.default_mask_name().is_none()
            && product_path(&self.prefix, "pb").is_dir()
        {
            let pb = open_product(&self.prefix, "pb", false)?;
            same_grid(&image, &pb)?;
            if pb.default_mask_name().as_deref() == Some("mask0")
                && let Some(mask) = pb.get_mask()?
            {
                image.update_generated_mask(&mask)?;
            }
        }
        if matches!(op, Residual(_))
            && p.limit < 0.
            && image.default_mask_name().as_deref() == Some("mask0")
        {
            image.unset_default_mask()?;
        }
        if op == Psf {
            crate::psf_fit::ensure_beam(&mut image, &data, p.cutoff)?;
        }
        if matches!(op, Divide | Multiply) {
            image.set_units("Jy/pixel")?;
        }
        image.put_slice(&data, &[0; 4])?;
        image.save()
    }

    fn sum_weight(&self) -> Result<f32, ImageError> {
        let image = open_product(&self.prefix, "sumwt", false)?;
        check(&image, [1, 1, 1])?;
        Ok(plane(&image, 0)?[[0, 0, 0, 0]])
    }
}

fn divide(data: &mut ArrayD<f32>, weight: f32) {
    if casa_divides_plane(f64::from(weight)) {
        data.mapv_inplace(|v| v / weight);
    } else {
        data.fill(0.);
    }
}

impl Parameters {
    fn weighted(
        self,
        data: &mut ArrayD<f32>,
        weights: &ArrayD<f32>,
        sum: f32,
        op: Operation,
    ) -> Result<(), ImageError> {
        use Operation::*;
        if op == Residual(true) {
            data.zip_mut_with(weights, |v, &w| *v = if w > 0. { *v / w } else { 0. });
            return Ok(());
        }
        let values = weights.iter().map(|&v| f64::from(v)).collect::<Vec<_>>();
        let Some(sensitivity) = MosaicSensitivity::try_new(&values).map_err(invalid)? else {
            if op == Residual(false) {
                divide(data, sum);
            }
            return Ok(());
        };
        if op == Beam {
            let beam = MosaicSensitivity::primary_beam_from_weight(
                &weights.iter().copied().collect::<Vec<_>>(),
            )
            .map_err(invalid)?;
            for (v, b) in data.iter_mut().zip(beam) {
                *v = if b > self.limit.abs() { b } else { 0. };
            }
            return Ok(());
        }
        let policy = PrimaryBeamValidityPolicy::new(
            // Even the smallest positive Float weight divided by the largest
            // has a square root greater than the least Float subnormal.
            self.limit.abs().max(f32::from_bits(1)),
            ProductSupportComparison::StrictlyGreater,
            ProductBlankingPolicy::Zero,
        )
        .map_err(invalid)?;
        for (i, v) in data.iter_mut().enumerate() {
            let value = f64::from(*v);
            *v = match op {
                Residual(false) => sensitivity.normalize_weighted_residual_sample(
                    value,
                    i,
                    self.mode,
                    ResidualFamily::Single,
                    f64::from(sum),
                    policy,
                ),
                Divide => sensitivity.apparent_to_physical(value, i, self.mode, policy),
                Multiply => sensitivity.physical_to_apparent(value, i, self.mode, policy),
                _ => unreachable!("unexpected weighted operation"),
            }
            .map_err(invalid)? as f32;
        }
        Ok(())
    }
}
