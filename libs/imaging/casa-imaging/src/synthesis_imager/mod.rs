// SPDX-License-Identifier: LGPL-3.0-or-later
//! Modular synthesis major cycles over the shared imaging request pipeline.
//!
//! State between calls holds validated selection/image parameters, resolved
//! coordinates, scalar frame anchors, and at most one optional saved continuum
//! weight-density snapshot (`O(nx * ny)` floats). No visibility buffers or
//! complex FFT grids are retained between calls; major-cycle passes use the
//! normal admission policy and publication streams one Float plane at a time
//! from a temporary family, plus input and output tile caches.

mod memory;
mod setup;
#[cfg(test)]
mod tests;
mod tune;

pub use memory::MemoryEstimate;
pub use setup::{PhaseCenterInput, SetDataInput, SetImageInput, SpectralAxisInput};

use crate::compile::domains::direction_model_spec;
use crate::normalizer::Store;
use crate::restart::product_path;
use crate::synthesis_density::{self, Density};
use crate::synthesis_params::{self as params, Input};
use crate::synthesis_store::{dimensions, finite, open_product, plane};
use crate::{Cancel, ImagingRequest, RunContext, detect_host};
use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::measures::direction::MDirection;
use casa_core::{ArrayValue, RecordValue as Record, ScalarValue as S, Value as V};
use casa_imaging_model::SpectralFrameAnchor;
use casa_imaging_operator::PaddingFactor;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use setup::{ModelMode, SelectionState};

type Options = Map<String, Value>;

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// One global VisImagingWeight plane, with u contiguous.
#[derive(Debug, PartialEq)]
pub(crate) struct SavedDensity {
    pub(crate) pixels: Vec<f32>,
    pub(crate) f2: f64,
    pub(crate) d2: f64,
}

/// Members of a standard-grid major pass.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Product {
    /// Point-spread function and sums of weights.
    Psf,
    /// Primary beam image.
    Pb,
    /// Residual image (without saving model visibilities).
    Residual,
    /// Final major-cycle residual (writing `MODEL_DATA` when configured).
    LastResidual,
    /// Predict into `MODEL_DATA` without publishing images.
    Predict,
}

pub(crate) struct Field {
    store: Arc<Store>,
    pub(crate) options: Options,
    pub(crate) coordinates: CoordinateSystem,
    channels: i32,
    /// `[nx, ny, npol, nchan]` resolved by `compile::prepare`.
    pub(crate) shape: [usize; 4],
    pub(crate) specmode: String,
    cube: bool,
    normalized: bool,
    pub(crate) facets: usize,
    pub(crate) chanchunks: usize,
    padding: Option<PaddingFactor>,
    pub(crate) anchor_epoch_mjd_s: f64,
    pub(crate) anchor_direction: MDirection,
    pub(crate) density: Option<Arc<SavedDensity>>,
}

/// Configuration for a single-field modular `synthesisimager` session.
#[derive(Default)]
pub struct Imager {
    pub(crate) selection: Option<SelectionState>,
    pub(crate) field: Option<Field>,
}

fn request_with_padding(
    options: &Options,
    padding: Option<PaddingFactor>,
) -> Result<(ImagingRequest, RunContext), String> {
    let mut request = ImagingRequest::from_tclean_with_defaults(options).map_err(err)?;
    request.synthesis_padding = padding;
    request.validate().map_err(err)?;
    let context = RunContext {
        host: detect_host().map_err(err)?,
        policy: request.resource_policy(),
        cancel: Cancel::new(),
        summary: None,
    };
    Ok((request, context))
}

impl Imager {
    /// Validate and store one MS selection record (`selectdata`).
    ///
    /// # Errors
    ///
    /// Returns an error if the record is invalid, the MS is missing or
    /// unreadable/unwritable, or the selection matches zero rows or channels.
    /// Existing state is preserved on failure.
    pub fn select(&mut self, record: Record) -> Result<(), String> {
        if self.selection.is_some() {
            return Err("Multiple selections require #2751".into());
        }
        let state = setup::resolve_selection(record)?;
        self.selection = Some(state);
        Ok(())
    }

    /// Validate and store one MS selection from conventional arguments (`setdata`).
    ///
    /// Uses the same shared selection validation and resolution pipeline as
    /// [`Self::select`].
    ///
    /// # Errors
    ///
    /// Returns an error on invalid selection parameters, inaccessible MS, or
    /// empty selection. Existing state is preserved on failure.
    pub fn set_data(&mut self, input: SetDataInput) -> Result<(), String> {
        self.select(setup::set_data_record(input))
    }

    /// Validate image/grid records and compile the image coordinate system
    /// (`defineimage`).
    ///
    /// # Errors
    ///
    /// Returns an error if selection has not run, parameters are invalid or
    /// unsupported, or coordinate compilation fails. Existing state is
    /// preserved and no output directories are created on failure.
    pub fn define(&mut self, image: Record, grid: Record) -> Result<(), String> {
        if self.field.is_some() {
            return Err("Multiple fields require #2751".into());
        }
        let selection = self
            .selection
            .as_ref()
            .ok_or_else(|| "SelectData has to be run before defineImage".to_string())?;
        let field = build_field(selection, image, grid)?;
        self.field = Some(field);
        Ok(())
    }

    /// Define the image coordinate system and gridding parameters from
    /// conventional arguments (`setimage`).
    ///
    /// Routes through the exact same validation and coordinate compilation
    /// logic as [`Self::define`], avoiding CASA's missing-return validation
    /// abort (`SynthesisParamsImage::verify()`).
    ///
    /// # Errors
    ///
    /// Returns an error if selection has not run, arguments are invalid or
    /// unsupported, or coordinate compilation fails. Existing state is
    /// preserved and no output directories are created on failure.
    pub fn set_image(&mut self, input: SetImageInput) -> Result<(), String> {
        let (image, grid) = setup::set_image_records(input)?;
        self.define(image, grid)
    }

    /// Retune the data selection frequency range to match the defined image
    /// spectral axis (`tuneselectdata`).
    ///
    /// # Errors
    ///
    /// Returns an error if called before selection or image definition, or if
    /// the tuned frequency range overlaps no selected channels. Existing state
    /// is preserved on failure.
    pub fn tune_select_data(&mut self) -> Result<Record, String> {
        tune::tune_select_data(self)
    }

    /// Estimate peak memory demand from the compiled native imaging plan
    /// (`estimatememory`), without touching disk.
    ///
    /// # Errors
    ///
    /// Returns an error if selection or image definition has not completed.
    pub fn estimate_memory(&self) -> Result<MemoryEstimate, String> {
        memory::estimate_memory(self)
    }

    fn field(&self) -> Result<&Field, String> {
        self.field
            .as_ref()
            .ok_or_else(|| "Call defineimage first".into())
    }

    fn field_id(&self) -> i32 {
        self.selection
            .as_ref()
            .map_or(0, |s| i32::try_from(s.first_field).unwrap_or(0))
    }

    /// CASA's wrapped coordinate system.
    pub fn coordinates(&self) -> Result<Record, String> {
        let mut out = Record::default();
        out.upsert("coordsys", self.field()?.coordinates.to_record().into());
        Ok(out)
    }

    /// Current output channel depth (`updatenchan`), or `-1` before image
    /// definition.
    pub fn channels(&self) -> Result<i32, String> {
        Ok(self.field.as_ref().map_or(-1, |f| f.channels))
    }

    /// Share the field prefix without extending lock lifetimes.
    pub fn store(&self, id: i32) -> Result<Arc<Store>, String> {
        if id != 0 {
            return Err("No such image field".into());
        }
        Ok(self.field()?.store.clone())
    }

    /// Path to an existing product of the current field.
    pub fn name(&self, id: i32, kind: &str, term: i32) -> Result<String, String> {
        let store = self.store(id)?;
        let suffix = match kind {
            "IMAGEPBCOR" => "image.pbcor".to_string(),
            "MASK" | "PSF" | "MODEL" | "RESIDUAL" | "WEIGHT" | "IMAGE" | "SUMWT" | "PB" => {
                kind.to_lowercase()
            }
            _ => return Err(format!("Unsupported image id {kind} (#2751)")),
        };
        let path = product_path(&store.prefix, &suffix);
        if term != 0 || !path.is_dir() {
            return Err("Only existing single-term images supported (#2751)".into());
        }
        Ok(std::path::absolute(path)
            .map_err(err)?
            .to_string_lossy()
            .into_owned())
    }

    /// Validate a weighting mode before changing state.
    pub fn weight(&mut self, mode: &str, robust: f64) -> Result<(), String> {
        if !matches!(mode, "natural" | "uniform" | "briggs") || !robust.is_finite() {
            return Err("Unsupported weighting (#2751)".into());
        }
        let field = self.field.as_mut().ok_or("Call defineimage first")?;
        field.options.insert("weighting".into(), json!(mode));
        field.density = None;
        field.options.insert("robust".into(), json!(robust));
        Ok(())
    }

    /// Configure local cube normalization for one full-size store.
    pub fn normalizer(&mut self, record: Record) -> Result<(), String> {
        let f = self.field.as_mut().ok_or("Call defineimage first")?;
        let p = Input(&record);
        if std::path::absolute(p.text("imagename", "")?).map_err(err)? != f.store.prefix
            || p.text("normtype", "flatnoise")? != "flatnoise"
            || record.get("partimagenames").is_some()
        {
            return Err("Expected a matching, unpartitioned flatnoise store (#2751)".into());
        }
        let limit = p.float("pblimit", 0.2)?;
        if !limit.is_finite() || limit == 0. || limit.abs() >= 1. {
            return Err("Invalid pblimit".into());
        }
        f.options.insert("pblimit".into(), json!(limit));
        f.normalized = true;
        Ok(())
    }

    /// Form the requested members through the shared dirty pass.
    pub fn form(&self, product: Product) -> Result<(), String> {
        let field = self.field()?;
        if field.shape[2] != 1 || field.facets != 1 {
            return Err("Polarized or faceted modular major cycles require #2751".into());
        }
        let selection = self
            .selection
            .as_ref()
            .ok_or_else(|| "SelectData has to be run before imaging".to_string())?;
        let prefix = &field.store.prefix;
        let parent = prefix
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let scratch = tempfile::Builder::new()
            .prefix(".major-")
            .tempdir_in(parent)
            .map_err(err)?;
        let tmp = scratch.path().join("field");
        let mut options = field.options.clone();
        options.insert("imagename".into(), json!(tmp));
        if field.cube && !field.normalized {
            return Err("Call normalizerinfo before cube imaging".into());
        }
        let model = product_path(prefix, "model");
        if model.is_symlink() && !model.try_exists().map_err(err)? {
            return Err("Broken saved model link".into());
        }
        let saved_model = if matches!(
            product,
            Product::Residual | Product::LastResidual | Product::Predict
        ) && model.try_exists().map_err(err)?
        {
            let input = open_product(prefix, "model", false).map_err(err)?;
            if dimensions(&input).map_err(err)? != field.expected("model")
                || input.default_mask_name().is_some()
            {
                return Err("Saved model requires matching dimensions and no mask (#2751)".into());
            }
            crate::restart::check_coordinates(input.coordinates(), &field.coordinates)?;
            options.insert("startmodel".into(), json!([model]));
            Some(input)
        } else {
            None
        };
        let model_column = selection.model_mode == ModelMode::Scratch;
        if product == Product::Predict {
            if !model_column {
                return Err("Prediction requires writable scratch selection (#2751)".into());
            }
            options.insert("calcres".into(), json!(false));
        }
        if matches!(product, Product::LastResidual)
            && saved_model.is_some()
            && selection.model_mode == ModelMode::Virtual
        {
            return Err("Virtual models require #2751".into());
        }
        if model_column && matches!(product, Product::Predict | Product::LastResidual) {
            if saved_model.is_none() {
                return Err("A saved model is required for MODEL_DATA (#2751)".into());
            }
            options.insert("savemodel".into(), json!("modelcolumn"));
        }
        let members: &[&'static str] = match product {
            // Validate and acquire the only generated mask before replacing siblings.
            Product::Psf if field.cube => &["pb", "psf", "sumwt"],
            Product::Psf => &["psf", "sumwt"],
            Product::Residual | Product::LastResidual => &["residual", "sumwt"],
            Product::Predict => &[],
            Product::Pb => &["pb"],
        };
        let targets = field.lock_targets(members)?;
        let (mut req, context) = request_with_padding(&options, field.padding)?;
        req.saved_density = field.density.clone();
        crate::execute_with_input(&req, context, None, !field.cube).map_err(err)?;
        field.publish(&tmp, targets)
    }

    /// CASA's standard-grid apparent sensitivity, measured using the selected weights.
    pub fn apparent_sensitivity(&self) -> Result<Record, String> {
        let field = self.field()?;
        if field.cube {
            return Err("Cube sensitivity requires #2751".into());
        }
        let (mut req, ctx) = request_with_padding(&field.options, field.padding)?;
        req.saved_density = field.density.clone();
        self.form(Product::Psf)?;
        let result = crate::apparentsens::run::sensitivity(&req, &ctx).map_err(err)?;
        let mut out = Record::default();
        out.upsert("effSens", S::Float64(result.eff_sens).into());
        out.upsert("relToNat", S::Float64(result.rel_to_nat).into());
        Ok(out)
    }

    /// Write the global density and its denominator coefficients to a CASA gridwt image.
    pub fn get_density(&self) -> Result<String, String> {
        use casa_imaging_operator::WeightingGeneration;
        let field = self.field()?;
        if field.options["weighting"] == "natural" {
            return Ok(String::new());
        }
        let targets = field.lock_targets(&["gridwt"])?;
        let prefix = &field.store.prefix;
        let dir = tempfile::Builder::new()
            .prefix(".gridwt-")
            .tempdir_in(prefix.parent().ok_or("Missing parent")?)
            .map_err(err)?;
        let tmp = dir.path().join("density");
        let (mut req, ctx) = request_with_padding(&field.options, field.padding)?;
        req.saved_density = field.density.clone();
        let field_id = self.field_id();
        crate::apparentsens::run::with_weights(&req, &ctx, |_, _, _, generation| {
            use crate::apparentsens::ApparentSensError::Native;
            let WeightingGeneration::Density { grid, robust, .. } = generation else {
                return Err(Native("Missing density".into()));
            };
            let (f2, d2) = robust
                .as_ref()
                .map_or((1.0, 0.0), |r| (r.factor(0), r.offset()));
            field
                .write_density(&tmp, field_id, grid.cells(), f2, d2)
                .map_err(Native)
        })
        .map_err(err)?;
        field.publish(&tmp, targets)?;
        Ok(product_path(prefix, "gridwt")
            .to_string_lossy()
            .into_owned())
    }

    /// Snapshot a single-field gridwt. Subsequent edits to the image do not affect this imager.
    pub fn set_density(&mut self, path: &str) -> Result<(), String> {
        let field_id = self.field_id();
        let field = self.field.as_mut().ok_or("Call defineimage first")?;
        let path = if path.is_empty() {
            product_path(&field.store.prefix, "gridwt")
        } else {
            path.into()
        };
        let image = crate::synthesis_store::open_path(&path, false).map_err(err)?;
        if dimensions(&image).map_err(err)? != field.expected("gridwt")
            || image.default_mask_name().is_some()
        {
            return Err("Expected an unmasked density on the image grid (#2751)".into());
        }
        crate::restart::check_coordinates(image.coordinates(), &field.coordinates)?;
        let density = Density::read(&image)
            .map_err(err)?
            .filter(|d| d.field == field_id)
            .ok_or("Expected one matching global field and no taper (#2751)")?;
        let (f2, d2) = (f64::from(density.f2), f64::from(density.d2));
        let data = plane(&image, 0).map_err(err)?;
        synthesis_density::check_pixels(&data).map_err(err)?;
        let pixels = data.reversed_axes().iter().copied().collect();
        field.density = Some(Arc::new(SavedDensity { pixels, f2, d2 }));
        field.options.insert("weighting".into(), json!("uniform"));
        Ok(())
    }
}

struct Target {
    member: &'static str,
    path: PathBuf,
    output: Option<casa_images::PagedImage<f32>>,
}

impl Field {
    pub(crate) fn request_from(&self, options: Options) -> Result<ImagingRequest, String> {
        let mut req = ImagingRequest::from_tclean_with_defaults(&options).map_err(err)?;
        req.synthesis_padding = self.padding;
        req.validate().map_err(err)?;
        Ok(req)
    }

    fn expected(&self, member: &str) -> [usize; 3] {
        if member == "sumwt" {
            [1, 1, self.shape[3]]
        } else if member == "gridwt" {
            [self.shape[0], self.shape[1], 1]
        } else {
            [self.shape[0], self.shape[1], self.shape[3]]
        }
    }

    // Acquire every existing destination before executing the visibility pass.
    // A rejected image must not leave a prediction written into MODEL_DATA.
    fn lock_targets(&self, members: &[&'static str]) -> Result<Vec<Target>, String> {
        let mut targets = vec![];
        for &member in members {
            let path = product_path(&self.store.prefix, member);
            if path.is_symlink() {
                return Err("Refusing linked product (#2751)".into());
            }
            let output = if path.try_exists().map_err(err)? {
                let dest = open_product(&self.store.prefix, member, true).map_err(err)?;
                if dimensions(&dest).map_err(err)? != self.expected(member) {
                    return Err("Product shape mismatch".into());
                }
                if member != "sumwt" {
                    crate::restart::check_coordinates(dest.coordinates(), &self.coordinates)?;
                }
                if dest.default_mask_name().is_some_and(|n| n != "mask0") {
                    return Err("Custom product mask (#2751)".into());
                }
                Some(dest)
            } else {
                None
            };
            targets.push(Target {
                member,
                path,
                output,
            });
        }
        Ok(targets)
    }

    fn publish(&self, tmp: &Path, locked: Vec<Target>) -> Result<(), String> {
        let mut targets = vec![];
        for Target {
            member,
            path,
            output,
        } in locked
        {
            let mut staged = open_product(tmp, member, true).map_err(err)?;
            let expected = self.expected(member);
            if dimensions(&staged).map_err(err)? != expected {
                return Err("Unexpected product shape".into());
            }
            for c in 0..expected[2] {
                finite(&plane(&staged, c).map_err(err)?).map_err(err)?;
            }
            if member == "sumwt" {
                let mut info = staged.misc_info();
                info.upsert("useweightimage", S::Bool(false).into());
                staged.set_misc_info(info).map_err(err)?;
            }
            if !self.cube {
                staged.remove_restoring_beams().map_err(err)?;
                staged.unset_default_mask().map_err(err)?;
                staged.set_units("").map_err(err)?;
            }
            staged.save().map_err(err)?;
            targets.push((member, path, staged, output));
        }
        for (member, path, staged, output) in targets {
            if let Some(mut dest) = output {
                if let Some(mask) = staged.get_mask().map_err(err)? {
                    dest.update_generated_mask(&mask).map_err(err)?;
                } else {
                    dest.unset_default_mask().map_err(err)?;
                }
                for c in 0..self.expected(member)[2] {
                    dest.put_slice(&plane(&staged, c).map_err(err)?, &[0, 0, 0, c])
                        .map_err(err)?;
                }
                dest.set_misc_info(staged.misc_info()).map_err(err)?;
                dest.set_image_info(&staged.image_info().map_err(err)?)
                    .map_err(err)?;
                dest.set_units(staged.units()).map_err(err)?;
                dest.save().map_err(err)?;
            } else {
                drop(staged);
                casa_images::ImageReplacementLock::default()
                    .publish_directory(&product_path(tmp, member), &path)
                    .map_err(err)?;
            }
        }
        Ok(())
    }

    fn write_density(
        &self,
        tmp: &Path,
        id: i32,
        cells: &[f64],
        f2: f64,
        d2: f64,
    ) -> Result<(), String> {
        let [nx, ny, _, _] = self.shape;
        if cells.len() != nx * ny {
            return Err("Unexpected density dimensions (#2751)".into());
        }
        let mut data = casa_core::ArrayD::<f32>::zeros(vec![nx, ny, 1, 1]);
        for (value, cell) in data.view_mut().reversed_axes().iter_mut().zip(cells) {
            *value = *cell as f32;
        }
        finite(&data).map_err(err)?;
        let mut image = casa_images::PagedImage::<f32>::create(
            data.shape().to_vec(),
            self.coordinates.clone(),
            product_path(tmp, "gridwt"),
        )
        .map_err(err)?;
        let info = Density {
            field: id,
            f2: f2 as f32,
            d2: d2 as f32,
        }
        .record();
        image.set_misc_info(info).map_err(err)?;
        image.put_slice(&data, &[0; 4]).map_err(err)?;
        image.save().map_err(err)
    }
}

fn build_field(selection: &SelectionState, image: Record, grid: Record) -> Result<Field, String> {
    let image = params::image(image)?;
    let grid = params::grid(grid)?;
    let (p, g) = (Input(&image), Input(&grid));
    let name = p.text("imagename", "")?;
    let gridder = g.text("gridder", "gridft")?.to_ascii_lowercase();
    let facets = g.integer("facets", 1)?;
    let chanchunks = g.integer("chanchunks", 1)?;
    let padding_val = g.float("padding", 1.2)?;
    if !padding_val.is_finite() || padding_val < 1.0 {
        return Err("padding must be finite and at least 1.0".into());
    }
    let padding = PaddingFactor::new(padding_val).map_err(err)?;
    let specmode = p.text("specmode", "mfs")?;
    let nterms = p.integer("nterms", 1)?;
    let stokes = p.text("stokes", "I")?;
    if g.text("imagename", "")? != name
        || !matches!(gridder.as_str(), "standard" | "gridft" | "ft")
        || facets < 1
        || chanchunks < 1
        || (facets > 1 && chanchunks > 1)
        || g.text("convfunc", "SF")? != "SF"
        || g.flag("useautocorr", false)?
        || g.flag("tracksource", false)?
        || !g.text("vptable", "")?.is_empty()
        || nterms != 1
        || !matches!(specmode.as_str(), "mfs" | "cube" | "cubedata")
    {
        return Err("Expected matching standard single-term grid parameters (#2751)".into());
    }
    let nchan = p.integer("nchan", 1)?;
    if nchan != -1 && nchan < 1 {
        return Err("Specify -1 or a positive channel count (#2751)".into());
    }
    let usedoubleprec = g.flag("usedoubleprec", true)?;
    let prefix = std::path::absolute(&name).map_err(err)?;

    let mut options = selection.options.clone();
    options.insert("imagename".into(), json!(prefix));
    options.insert("gridder".into(), json!("standard"));
    options.insert("facets".into(), json!(facets));
    options.insert("stokes".into(), json!(stokes));
    options.insert("specmode".into(), json!(specmode));
    options.insert("nchan".into(), json!(nchan));
    options.insert(
        "gridprecision".into(),
        json!(if usedoubleprec { "f64" } else { "f32" }),
    );
    let outframe = p.text("outframe", "")?;
    options.insert(
        "outframe".into(),
        json!(if outframe.is_empty() {
            "LSRK"
        } else {
            &outframe
        }),
    );
    options.insert("veltype".into(), json!(p.text("veltype", "radio")?));
    options.insert(
        "interpolation".into(),
        json!(g.text("interpolation", "nearest")?),
    );
    options.insert("projection".into(), json!(p.text("projection", "SIN")?));
    options.insert("imsize".into(), json!(imsize(&image)?));
    options.insert("cell".into(), json!(strings(&image, "cell")?));
    let rest = strings(&image, "restfreq")?;
    if !rest.is_empty() {
        options.insert("restfreq".into(), json!(rest));
    }
    if let Some(reffreq) = reffreq_text(&image)? {
        options.insert("reffreq".into(), json!(reffreq));
    }
    for key in ["start", "width"] {
        if let Some(value) = scalar_text(&image, key)? {
            options.insert(key.into(), json!(value));
        }
    }
    let center_field = p.integer("phasecenterfieldid", -1)?;
    let center = match center_field {
        -2 => String::new(),
        -1 => p.text("phasecenter", "")?,
        id => id.to_string(),
    };
    options.insert("phasecenter".into(), json!(center));
    let startmodel = strings(&image, "startmodel")?;
    if let [first] = startmodel.as_slice() {
        options.insert("startmodel".into(), json!(first));
    }

    let (req, ctx) = request_with_padding(&options, Some(padding))?;
    let prepared = crate::compile::prepare(&req, &ctx).map_err(err)?;
    let coordinates = prepared.deployment.main_coordinates().clone();
    let domain = &prepared.geometry.domains()[0];
    let [nx, ny] = domain.shape().pixels();
    let npol = req.stokes.len();
    let resolved_nchan = prepared.geometry.spectral().output_channels();
    let channels = i32::try_from(resolved_nchan).map_err(|_| "Channel count overflow")?;
    let (anchor_epoch_mjd_s, anchor_direction) = extract_anchor(&prepared.geometry, &coordinates)?;

    Ok(Field {
        store: Arc::new(Store::single(prefix)),
        options,
        coordinates,
        channels,
        shape: [nx, ny, npol, resolved_nchan],
        cube: specmode != "mfs",
        specmode,
        normalized: false,
        facets: facets as usize,
        chanchunks: chanchunks as usize,
        padding: Some(padding),
        anchor_epoch_mjd_s,
        anchor_direction,
        density: None,
    })
}

fn extract_anchor(
    geometry: &casa_imaging_model::GeometryInput,
    coordinates: &CoordinateSystem,
) -> Result<(f64, MDirection), String> {
    if let SpectralFrameAnchor::Conversion {
        epoch, direction, ..
    } = geometry.spectral().anchor()
    {
        return Ok((
            epoch.mjd_days() * 86_400.0,
            MDirection::from_angles(
                direction.longitude_rad(),
                direction.latitude_rad(),
                direction.frame().direction_ref(),
            ),
        ));
    }
    let dir_idx = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| "Missing direction coordinate".to_string())?;
    let dir_spec = direction_model_spec(coordinates.coordinate(dir_idx)).map_err(err)?;
    let reference = dir_spec.reference_direction();
    let direction = MDirection::from_angles(
        reference.longitude_rad(),
        reference.latitude_rad(),
        reference.frame().direction_ref(),
    );
    let epoch_mjd_s = coordinates
        .obs_info()
        .date
        .as_ref()
        .map_or(0.0, |e| e.value().as_mjd() * 86_400.0);
    Ok((epoch_mjd_s, direction))
}

fn imsize(record: &Record) -> Result<[i32; 2], String> {
    match record.get("imsize") {
        Some(V::Array(ArrayValue::Int32(a))) if a.len() == 2 => Ok([a[0], a[1]]),
        _ => Err("Expected two imsize dimensions".into()),
    }
}

fn strings(record: &Record, key: &str) -> Result<Vec<String>, String> {
    match record.get(key) {
        Some(V::Array(ArrayValue::String(a))) => Ok(a.iter().cloned().collect()),
        _ => Err(format!("Expected string list for {key}")),
    }
}

fn scalar_text(record: &Record, key: &str) -> Result<Option<String>, String> {
    match record.get(key) {
        None => Ok(None),
        Some(V::Scalar(S::String(s))) if s.is_empty() => Ok(None),
        Some(V::Scalar(S::String(s))) => Ok(Some(s.clone())),
        Some(V::Scalar(S::Int32(i))) => Ok(Some(i.to_string())),
        Some(V::Scalar(S::Int64(i))) => Ok(Some(i.to_string())),
        _ => Err(format!("Unsupported {key} value")),
    }
}

fn reffreq_text(record: &Record) -> Result<Option<String>, String> {
    match record.get("reffreq") {
        None => Ok(None),
        Some(V::Scalar(S::String(s))) if s.is_empty() => Ok(None),
        Some(V::Scalar(S::String(s))) => Ok(Some(s.clone())),
        Some(V::Record(r)) => {
            let item = match r.get("m0") {
                Some(V::Record(q)) => q,
                _ => r,
            };
            let unit = Input(item).text("unit", "")?;
            let value = match item.get("value") {
                Some(V::Scalar(S::Float64(v))) => *v,
                Some(V::Scalar(S::Float32(v))) => f64::from(*v),
                Some(V::Scalar(S::Int64(v))) => *v as f64,
                Some(V::Scalar(S::Int32(v))) => f64::from(*v),
                _ => return Err("Invalid reference frequency".into()),
            };
            Ok(Some(format!("{value}{unit}")))
        }
        _ => Err("Invalid reference frequency".into()),
    }
}
