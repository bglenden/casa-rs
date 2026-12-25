// SPDX-License-Identifier: LGPL-3.0-or-later
//! Modular and standalone `synthesisimager` state over the compiled Rust imaging runtime.
//!
//! # Memory Counting Law
//!
//! - Between calls, [`Imager`] holds no open MeasurementSet or image locks.
//!   Retained memory is bounded by validated selection/image parameters, the
//!   resolved [`CoordinateSystem`], scalar frame anchors, an optional global
//!   weighting density snapshot (`4 * nx * ny` bytes plus two `f64` scalars),
//!   an optional O(1) reloaded AW [`CfCacheSummary`] (zero pixel buffers or
//!   file locks), and for single-dish fields a small [`SingleDishField`]
//!   holding scalar kernel/spectral parameters and selected IDs.
//! - Interferometric [`Imager::form`] and [`Imager::make_image`] run through
//!   the admitted native imaging pipeline (`casa-imaging-runtime`). Publication
//!   holds at most one `4 * nx * ny` `f32` plane (two for
//!   `residual = corrected - model`) plus image tile caches.
//! - Single-dish [`Imager::make_sd_image`], [`Imager::make_sd_psf`], and
//!   [`Imager::make_image`] run through the admitted `TotalPowerGrid`
//!   (`2 * 4 * nx * ny * npol * nchan` bytes plus kernel and tap scratch),
//!   staging outputs in a sibling temporary directory and publishing atomically.

mod make_image;
mod memory;
mod setup;
mod single_dish;
#[cfg(test)]
mod tests;
mod tune;

pub use memory::MemoryEstimate;
pub use setup::{PhaseCenterInput, SetDataInput, SetImageInput, SpectralAxisInput};
pub(crate) use single_dish::SingleDishField;

use crate::compile::domains::direction_model_spec;
use crate::normalizer::Store;
use crate::restart::product_path;
use crate::synthesis_cfcache::{self, CfCacheSummary};
use crate::synthesis_density::{self, Density};
use crate::synthesis_params::{self as params, Input};
use crate::synthesis_store::{dimensions, finite, open_product, plane};
use crate::{Cancel, ImagingRequest, RunContext, detect_host};
use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::measures::direction::MDirection;
use casa_core::{ArrayValue, RecordValue as Record, ScalarValue as S, Value as V};
use casa_imaging_model::SpectralFrameAnchor;
use casa_imaging_operator::PaddingFactor;
use casa_imaging_runtime::ResourcePolicy;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use setup::{ModelMode, SelectionState};

type Options = Map<String, Value>;

pub(crate) fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Failure from a `synthesisimager` standalone operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ImagerError {
    /// Invalid input, call order, conflicting product, or I/O error.
    #[error("{0}")]
    Runtime(String),
    /// Requested option or mode is outside the supported profile, naming its issue.
    #[error("{0}")]
    Unsupported(String),
}

impl From<String> for ImagerError {
    fn from(message: String) -> Self {
        Self::Runtime(message)
    }
}

impl From<&str> for ImagerError {
    fn from(message: &str) -> Self {
        Self::Runtime(message.to_owned())
    }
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum InterferometerGridder {
    Standard,
    Wproject,
    Mosaic,
    AwProject,
}

impl InterferometerGridder {
    fn tclean_name(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Wproject => "wproject",
            Self::Mosaic => "mosaic",
            Self::AwProject => "awproject",
        }
    }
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
    pub(crate) gridder: InterferometerGridder,
    cfcache_needs_reload: bool,
    cfcache_summary: Option<CfCacheSummary>,
    normalized: bool,
    pub(crate) facets: usize,
    pub(crate) chanchunks: usize,
    pub(crate) padding: Option<PaddingFactor>,
    pub(crate) anchor_epoch_mjd_s: f64,
    pub(crate) anchor_direction: MDirection,
    pub(crate) density: Option<Arc<SavedDensity>>,
}

pub(crate) enum ActiveField {
    Interferometer(Box<Field>),
    SingleDish(Box<SingleDishField>),
}

impl ActiveField {
    fn store(&self) -> &Arc<Store> {
        match self {
            Self::Interferometer(f) => &f.store,
            Self::SingleDish(f) => &f.store,
        }
    }

    fn coordinates(&self) -> &CoordinateSystem {
        match self {
            Self::Interferometer(f) => &f.coordinates,
            Self::SingleDish(f) => &f.coordinates,
        }
    }

    fn channels(&self) -> i32 {
        match self {
            Self::Interferometer(f) => f.channels,
            Self::SingleDish(f) => f.shape.channels as i32,
        }
    }
}

/// Single-field `synthesisimager` session. Holds no open MS or image locks between calls.
#[derive(Default)]
pub struct Imager {
    pub(crate) selection: Option<SelectionState>,
    pub(crate) field: Option<ActiveField>,
}

pub(crate) fn run_context() -> Result<RunContext, String> {
    Ok(RunContext {
        host: detect_host().map_err(err)?,
        policy: ResourcePolicy::Balanced,
        cancel: Cancel::new(),
        summary: None,
    })
}

pub(crate) fn request_with_padding(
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
        if image.get("phasecenter").is_none() {
            return Err("Missing phasecenter".into());
        }
        let raw_gridder = Input(&grid).text("gridder", "standard")?;
        if raw_gridder.eq_ignore_ascii_case("awphpg") {
            return Err("HPG gridding is not supported (#2793)".into());
        }
        let explicit_rotate_pa_step = grid.get("rotatepastep").is_some();
        let image = params::image(image)?;
        let grid = params::grid(grid)?;
        let gridder_name = Input(&grid).text("gridder", "gridft")?.to_ascii_lowercase();
        if matches!(gridder_name.as_str(), "singledish" | "sd") {
            let sd = single_dish::define_single_dish(
                &selection.options,
                self.field_id(),
                &image,
                &grid,
            )?;
            self.field = Some(ActiveField::SingleDish(Box::new(sd)));
            return Ok(());
        }
        if selection.multi_field {
            return Err("Overlapping field beams require #2751".into());
        }
        let field = build_field(
            selection,
            &image,
            &grid,
            &gridder_name,
            explicit_rotate_pa_step,
        )?;
        self.field = Some(ActiveField::Interferometer(Box::new(field)));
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

    fn active_field(&self) -> Result<&ActiveField, String> {
        self.field
            .as_ref()
            .ok_or_else(|| "Call defineimage first".into())
    }

    fn interferometer_field(&self) -> Result<&Field, String> {
        match self.active_field()? {
            ActiveField::Interferometer(field) => Ok(field),
            ActiveField::SingleDish(_) => Err(
                "This operation is not supported for single-dish gridders; use makesdimage, makesdpsf, or makeimage"
                    .into(),
            ),
        }
    }

    fn modular_interferometer_field(&self) -> Result<&Field, String> {
        let field = self.interferometer_field()?;
        if field.gridder == InterferometerGridder::Mosaic {
            return Err(
                "Modular CLEAN with mosaic gridder requires #2751; use makeimage for standalone mosaic imaging"
                    .into(),
            );
        }
        Ok(field)
    }

    fn single_dish_field(&self) -> Result<&SingleDishField, ImagerError> {
        match self.active_field().map_err(ImagerError::Runtime)? {
            ActiveField::SingleDish(field) => Ok(field),
            ActiveField::Interferometer(_) => Err(ImagerError::Runtime(
                "makesdimage and makesdpsf require a single-dish gridder (gridder='singledish')"
                    .into(),
            )),
        }
    }

    fn field_id(&self) -> i32 {
        self.selection
            .as_ref()
            .map_or(0, |s| i32::try_from(s.first_field).unwrap_or(0))
    }

    /// CASA's wrapped coordinate system.
    pub fn coordinates(&self) -> Result<Record, String> {
        let mut out = Record::default();
        out.upsert(
            "coordsys",
            self.active_field()?.coordinates().to_record().into(),
        );
        Ok(out)
    }

    /// Current output channel depth (`updatenchan`), or `-1` before image
    /// definition.
    pub fn channels(&self) -> Result<i32, String> {
        Ok(self.field.as_ref().map_or(-1, ActiveField::channels))
    }

    /// Share the field prefix without extending lock lifetimes.
    pub fn store(&self, id: i32) -> Result<Arc<Store>, String> {
        if id != 0 {
            return Err("No such image field".into());
        }
        Ok(self.active_field()?.store().clone())
    }

    /// Path to an existing product of the current field.
    pub fn name(&self, id: i32, kind: &str, term: i32) -> Result<String, String> {
        let store = self.store(id)?;
        let is_sd = matches!(self.active_field()?, ActiveField::SingleDish(_));
        let suffix = match (is_sd, kind) {
            (true, "RESIDUAL") => "image".to_string(),
            (_, "IMAGEPBCOR") => "image.pbcor".to_string(),
            (_, "MASK" | "PSF" | "MODEL" | "RESIDUAL" | "WEIGHT" | "IMAGE" | "SUMWT" | "PB") => {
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
        let active = self.field.as_mut().ok_or("Call defineimage first")?;
        match active {
            ActiveField::SingleDish(_) => {
                if mode == "natural" {
                    Ok(())
                } else {
                    Err("Single-dish gridding only supports natural weighting (#2792)".into())
                }
            }
            ActiveField::Interferometer(field) => {
                field.options.insert("weighting".into(), json!(mode));
                field.density = None;
                field.options.insert("robust".into(), json!(robust));
                Ok(())
            }
        }
    }

    /// Configure local cube normalization for one full-size store.
    pub fn normalizer(&mut self, record: Record) -> Result<(), String> {
        let active = self.field.as_mut().ok_or("Call defineimage first")?;
        let p = Input(&record);
        if std::path::absolute(p.text("imagename", "")?).map_err(err)? != active.store().prefix
            || p.text("normtype", "flatnoise")? != "flatnoise"
            || record.get("partimagenames").is_some()
        {
            return Err("Expected a matching, unpartitioned flatnoise store (#2751)".into());
        }
        let limit = p.float("pblimit", 0.2)?;
        if !limit.is_finite() || limit == 0. || limit.abs() >= 1. {
            return Err("Invalid pblimit".into());
        }
        if let ActiveField::Interferometer(f) = active {
            f.options.insert("pblimit".into(), json!(limit));
            f.normalized = true;
        }
        Ok(())
    }

    /// Populate blank dry-grid convolution functions (`SynthesisImagerVi2::dryGridding`).
    /// NoOp for gridders that do not use a CF cache (such as `standard`).
    pub fn dry_gridding(&mut self, _cflist: &[String]) -> Result<(), String> {
        let active = self
            .field
            .as_mut()
            .ok_or_else(|| "Call defineimage first".to_string())?;
        let ActiveField::Interferometer(field) = active else {
            return Ok(());
        };
        if !field.uses_cf_cache() {
            return Ok(());
        }
        let (req, context) = request_with_padding(&field.options, field.padding)?;
        synthesis_cfcache::dry_gridding(&req, &context)?;
        field.cfcache_needs_reload = true;
        field.cfcache_summary = None;
        Ok(())
    }

    /// Fill the listed blank CF cache entries (`SynthesisImagerVi2::fillCFCache`).
    /// Does not require `selectdata` or `defineimage`.
    pub fn fill_cf_cache(
        cflist: &[String],
        ftmname: &str,
        cfcpath: &str,
        pstermon: bool,
        atermon: bool,
        conjbeams: bool,
        surface_path: Option<&Path>,
    ) -> Result<(), String> {
        synthesis_cfcache::fill_cf_cache(
            cflist,
            ftmname,
            cfcpath,
            pstermon,
            atermon,
            conjbeams,
            surface_path,
        )
    }

    /// Reload and strictly validate the CF cache from disk (`SynthesisImagerVi2::reloadCFCache`).
    /// NoOp for gridders that do not use a CF cache (such as `standard`).
    pub fn reload_cf_cache(&mut self) -> Result<(), String> {
        let active = self
            .field
            .as_mut()
            .ok_or_else(|| "Call defineimage first".to_string())?;
        let ActiveField::Interferometer(field) = active else {
            return Ok(());
        };
        if !field.uses_cf_cache() {
            return Ok(());
        }
        let (req, context) = request_with_padding(&field.options, field.padding)?;
        let summary = synthesis_cfcache::reload_cf_cache(&req, &context)?;
        field.cfcache_needs_reload = false;
        field.cfcache_summary = Some(summary);
        Ok(())
    }

    /// Last verified CF-cache summary retained on this imager after `reloadcfcache`.
    #[must_use]
    pub fn cfcache_summary(&self) -> Option<&CfCacheSummary> {
        match self.field.as_ref() {
            Some(ActiveField::Interferometer(field)) => field.cfcache_summary.as_ref(),
            _ => None,
        }
    }

    /// Form the requested members through the shared dirty pass.
    pub fn form(&self, product: Product) -> Result<(), String> {
        let field = self.modular_interferometer_field()?;
        if product == Product::Pb && field.uses_cf_cache() {
            // Matches CASA `SynthesisImagerVi2::makePB` when `itsMakeVP == False`:
            // AW gridders write `.weight` during `makepsf`, and `.pb` is computed
            // from it by `synthesisnormalizer.normalizeprimarybeam`.
            return Ok(());
        }
        if field.uses_cf_cache() && field.cfcache_needs_reload {
            return Err("Call reloadcfcache after drygridding and fillcfcache".into());
        }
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
            Product::Psf if field.uses_cf_cache() && field.cube => {
                &["pb", "psf", "weight", "sumwt"]
            }
            Product::Psf if field.uses_cf_cache() => &["psf", "weight", "sumwt"],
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

    /// Form a standalone image of `image_type` at `image` without creating
    /// modular CLEAN side products (CASA `SynthesisImagerVi2::makeImage`).
    ///
    /// Returns `Ok(true)` on success, matching CASA 6.7.6.14.
    pub fn make_image(
        &self,
        image_type: &str,
        image: &str,
        complex_image: &str,
        model: i32,
    ) -> Result<bool, ImagerError> {
        let active = self.active_field().map_err(ImagerError::Runtime)?;
        make_image::make_image(active, image_type, image, complex_image, model)?;
        Ok(true)
    }

    /// Grid a single-dish image into `<imagename>.image`, `.weight`, and `.sumwt`
    /// (CASA `SynthesisImagerVi2::makeSdImage(false)`).
    ///
    /// Returns `Ok(false)` on success, matching CASA 6.7.6.14.
    pub fn make_sd_image(&self) -> Result<bool, ImagerError> {
        let sd = self.single_dish_field()?;
        single_dish::make_sd_products(sd, false)?;
        Ok(false)
    }

    /// Grid a single-dish PSF into `<imagename>.psf`, `.weight`, and `.sumwt`
    /// (CASA `SynthesisImagerVi2::makeSdImage(true)`).
    ///
    /// Returns `Ok(false)` on success, matching CASA 6.7.6.14.
    pub fn make_sd_psf(&self) -> Result<bool, ImagerError> {
        let sd = self.single_dish_field()?;
        single_dish::make_sd_products(sd, true)?;
        Ok(false)
    }

    /// CASA's standard-grid apparent sensitivity, measured using the selected weights.
    pub fn apparent_sensitivity(&self) -> Result<Record, String> {
        let field = self.modular_interferometer_field()?;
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
        let field = self.modular_interferometer_field()?;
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
        let active = self.field.as_mut().ok_or("Call defineimage first")?;
        let ActiveField::Interferometer(field) = active else {
            return Err("setweightdensity is not supported for single-dish gridders".into());
        };
        if field.gridder == InterferometerGridder::Mosaic {
            return Err("Density exchange with mosaic gridder requires #2751".into());
        }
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
    pub(crate) fn uses_cf_cache(&self) -> bool {
        self.gridder == InterferometerGridder::AwProject
    }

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
                info.upsert("useweightimage", S::Bool(self.uses_cf_cache()).into());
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

fn parse_interferometer_gridder(
    gridder_name: &str,
    wprojplanes: i32,
) -> Result<InterferometerGridder, String> {
    match gridder_name {
        "standard" | "gridft" | "ft" => Ok(InterferometerGridder::Standard),
        "widefield" | "wproject" | "wprojectft" if wprojplanes == 1 => {
            Ok(InterferometerGridder::Standard)
        }
        "widefield" | "wproject" | "wprojectft" => Ok(InterferometerGridder::Wproject),
        "mosaic" | "mosaicft" | "ftmosaic" => Ok(InterferometerGridder::Mosaic),
        "awproject" | "awprojectft" | "awp" => Ok(InterferometerGridder::AwProject),
        _ => Err(
            "Expected matching standard Stokes I or AW-projection (I/RR/LL/V) single-term grids (#2751, #2793)"
                .into(),
        ),
    }
}

fn populate_field_options(
    selection: &SelectionState,
    prefix: &Path,
    image: &Record,
    grid: &Record,
    gridder: InterferometerGridder,
    wprojplanes: i32,
) -> Result<Options, String> {
    let (p, g) = (Input(image), Input(grid));
    let facets = g.integer("facets", 1)?;
    let usedoubleprec = g.flag("usedoubleprec", true)?;
    let mut options = selection.options.clone();
    options.insert("imagename".into(), json!(prefix));
    options.insert("gridder".into(), json!(gridder.tclean_name()));
    options.insert("facets".into(), json!(facets));
    options.insert("stokes".into(), json!(p.text("stokes", "I")?));
    options.insert("specmode".into(), json!(p.text("specmode", "mfs")?));
    options.insert("nchan".into(), json!(p.integer("nchan", 1)?));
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
    options.insert("imsize".into(), json!(imsize(image)?));
    options.insert("cell".into(), json!(strings(image, "cell")?));
    let rest = strings(image, "restfreq")?;
    if !rest.is_empty() {
        options.insert("restfreq".into(), json!(rest));
    }
    if let Some(reffreq) = reffreq_text(image)? {
        options.insert("reffreq".into(), json!(reffreq));
    }
    for key in ["start", "width"] {
        if let Some(value) = scalar_text(image, key)? {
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
    let startmodel = strings(image, "startmodel")?;
    if let [first] = startmodel.as_slice() {
        options.insert("startmodel".into(), json!(first));
    }
    if gridder == InterferometerGridder::Wproject {
        options.insert("wprojplanes".into(), json!(wprojplanes));
    }
    if gridder == InterferometerGridder::Mosaic {
        options.insert("usepointing".into(), json!(g.flag("usepointing", false)?));
        options.insert("conjbeams".into(), json!(g.flag("conjbeams", false)?));
    }
    options.insert("perchanweightdensity".into(), json!(false));
    options.insert("weighting".into(), json!("natural"));
    options.insert("restoration".into(), json!(false));
    Ok(options)
}

fn configure_aw_options(
    options: &mut Options,
    g: &Input<'_>,
    grid: &Record,
    explicit_rotate_pa_step: bool,
) -> Result<(), String> {
    if g.flag("mterm", false)? {
        return Err("mterm is not supported (#2793)".into());
    }
    let wprojplanes = g.integer("wprojplanes", 1)?;
    if wprojplanes < 1 {
        return Err("awproject requires wprojplanes >= 1 (#2793)".into());
    }
    let aterm = g.flag("aterm", true)?;
    let psterm = g.flag("psterm", true)?;
    if !aterm && !psterm {
        return Err("both psterm and aterm cannot be off, as CASA's AWConvFunc refuses".into());
    }
    let wbawp = g.flag("wbawp", true)?;
    let conjbeams = g.flag("conjbeams", true)?;
    let usepointing = g.flag("usepointing", false)?;
    let computepastep = g.float("computepastep", 360.0)?;
    let rotatepastep = if !aterm || !explicit_rotate_pa_step {
        360.0
    } else {
        g.float("rotatepastep", 360.0)?
    };
    let sigdev = float_vec(grid.get("pointingoffsetsigdev"))?;
    let cfcache_raw = g.text("cfcache", "")?;
    if cfcache_raw.is_empty() {
        return Err("awproject requires a cfcache path".into());
    }
    let cfcache = std::path::absolute(&cfcache_raw).map_err(err)?;
    if cfcache.is_file() {
        return Err(format!(
            "cfcache path {} is a file, expected a directory",
            cfcache.display()
        ));
    }
    std::fs::create_dir_all(&cfcache).map_err(err)?;
    options.insert("gridder".into(), json!("awproject"));
    options.insert("aw_cf_source".into(), json!("casa-import"));
    options.insert("cfcache".into(), json!(cfcache));
    options.insert("wprojplanes".into(), json!(wprojplanes));
    options.insert("aterm".into(), json!(aterm));
    options.insert("psterm".into(), json!(psterm));
    options.insert("wbawp".into(), json!(wbawp));
    options.insert("conjbeams".into(), json!(conjbeams));
    options.insert("usepointing".into(), json!(usepointing));
    options.insert("pointingoffsetsigdev".into(), json!(sigdev));
    options.insert("computepastep".into(), json!(computepastep));
    options.insert("rotatepastep".into(), json!(rotatepastep));
    options.insert("normtype".into(), json!("flatnoise"));
    Ok(())
}

fn float_vec(value: Option<&V>) -> Result<Vec<f64>, String> {
    Ok(match value {
        None => vec![],
        Some(V::Array(ArrayValue::Float32(a))) => a.iter().map(|&v| f64::from(v)).collect(),
        Some(V::Array(ArrayValue::Float64(a))) => a.iter().copied().collect(),
        Some(V::Array(ArrayValue::Int32(a))) => a.iter().map(|&v| f64::from(v)).collect(),
        Some(V::Array(ArrayValue::Int64(a))) => a.iter().map(|&v| v as f64).collect(),
        Some(V::Array(ArrayValue::Bool(a))) if a.is_empty() => vec![],
        _ => return Err("Expected numeric list for pointingoffsetsigdev".into()),
    })
}

fn build_field(
    selection: &SelectionState,
    image: &Record,
    grid: &Record,
    gridder_name: &str,
    explicit_rotate_pa_step: bool,
) -> Result<Field, String> {
    let (p, g) = (Input(image), Input(grid));
    let name = p.text("imagename", "")?;
    let wprojplanes = g.integer("wprojplanes", 1)?;
    let gridder = parse_interferometer_gridder(gridder_name, wprojplanes)?;
    let facets = g.integer("facets", 1)?;
    let chanchunks = g.integer("chanchunks", 1)?;
    let padding_val = g.float("padding", 1.2)?;
    if !padding_val.is_finite() || padding_val < 1.0 {
        return Err("padding must be finite and at least 1.0".into());
    }
    let padding = PaddingFactor::new(padding_val).map_err(err)?;
    let specmode = p.text("specmode", "mfs")?;
    let stokes = p.text("stokes", "I")?;
    let nterms = p.integer("nterms", 1)?;
    if gridder == InterferometerGridder::AwProject
        && !matches!(stokes.as_str(), "I" | "RR" | "LL" | "V")
    {
        return Err(
            "Expected matching standard Stokes I or AW-projection (I/RR/LL/V) single-term grids (#2751, #2793)"
                .into(),
        );
    }
    if g.text("imagename", "")? != name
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
    let prefix = std::path::absolute(&name).map_err(err)?;
    let mut options =
        populate_field_options(selection, &prefix, image, grid, gridder, wprojplanes)?;
    if gridder == InterferometerGridder::AwProject {
        configure_aw_options(&mut options, &g, grid, explicit_rotate_pa_step)?;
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
        gridder,
        cfcache_needs_reload: false,
        cfcache_summary: None,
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
