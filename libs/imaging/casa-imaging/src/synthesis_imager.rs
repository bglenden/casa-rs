// SPDX-License-Identifier: LGPL-3.0-or-later
//! Modular imaging over the same compiler and executor as tclean.
//! Between calls an imported density retains one Arc of 4*nx*ny bytes
//! plus two scalars. The ordinary admitted density pass owns the f64 grid. Major passes
//! use the normal admission policy. Publication streams one Float plane at
//! a time from the temporary family, plus input and output tile caches.
//! Replacing a masked cube also reads one Boolean cube to update mask0.

use crate::{
    Cancel, HostResources, ImagingRequest, RunContext,
    normalizer::Store,
    restart::product_path,
    synthesis_params::{self as params, Input},
    synthesis_store::{dimensions, finite, open_product, plane},
};
use casa_core::{ArrayValue as A, RecordValue as Record, ScalarValue as S, Value as V};
use serde_json::{Map, Value, json};
use std::{path::Path, sync::Arc};

fn err(e: impl ToString) -> String {
    e.to_string()
}
type Options = Map<String, Value>;

/// A single standard-grid MS selection and its current field.
#[derive(Default)]
pub struct Imager {
    selection: Option<Options>,
    field: Option<Field>,
    model_column: bool,
    field_id: i32,
}

struct Field {
    store: Arc<Store>,
    options: Options,
    coordinates: casa_coordinates::CoordinateSystem,
    channels: i32,
    shape: [usize; 3],
    cube: bool,
    normalized: bool,
    density: Option<Arc<SavedDensity>>,
}

/// Members of a standard-grid major pass.
#[derive(Clone, Copy, PartialEq)]
pub enum Product {
    /// PSF and sum of weights.
    Psf,
    /// Primary beam.
    Pb,
    /// Data minus the current sky prediction.
    Residual,
    /// Last major cycle, saving the model on a writable selection.
    LastResidual,
    /// Predict into MODEL_DATA without publishing images.
    Predict,
}

fn request(options: &Options) -> Result<(ImagingRequest, RunContext), String> {
    let request = ImagingRequest::from_tclean_with_defaults(options).map_err(err)?;
    let context = RunContext {
        host: HostResources::detect().map_err(err)?,
        policy: request.resource_policy(),
        cancel: Cancel::new(),
        summary: None,
    };
    Ok((request, context))
}

impl Imager {
    /// Check selection now. Never hold an MS handle across Python calls.
    pub fn select(&mut self, record: Record) -> Result<(), String> {
        if self.selection.is_some() {
            return Err("Multiple selections require #2751".into());
        }
        let selection = params::selection(record)?;
        let p = Input(&selection);
        let writable = !p.flag("readonly", true)?;
        if (writable && !p.flag("usescratch", false)?) || p.flag("incrmodel", false)? {
            return Err("Virtual and incremental models require #2751".into());
        }
        for k in ["freqbeg", "freqend", "taql"] {
            if !p.text(k, "")?.is_empty() {
                return Err(format!("{k} selection requires #2751"));
            }
        }
        let path = p.text("msname", "")?;
        if path.is_empty() {
            return Err("Missing msname".into());
        }
        let ms = casa_ms::MeasurementSet::open(Path::new(&path)).map_err(err)?;
        let selection = params::partition::selection(Input(&selection), true)?;
        let selected =
            casa_ms::selection::resolve_casa_selection_with_system_budget(&ms, &selection)
                .map_err(err)?;
        let first = selected.selected_rows.first().ok_or("No selected rows")?;
        if selected
            .selected_rows
            .iter()
            .any(|r| r.field_id != first.field_id)
        {
            return Err("Overlapping field beams require #2751".into());
        }
        let mut options = Options::new();
        for (key, name) in [
            ("spw", "spw"),
            ("field", "field"),
            ("timestr", "timerange"),
            ("state", "intent"),
            ("uvdist", "uvrange"),
            ("obs", "observation"),
            ("antenna", "antenna"),
            ("scan", "scan"),
            ("datacolumn", "datacolumn"),
        ] {
            options.insert(name.into(), json!(p.text(key, "")?));
        }
        options.insert("vis".into(), json!(std::path::absolute(path).map_err(err)?));
        self.model_column = writable;
        self.field_id = first.field_id as i32;
        self.selection = Some(options);
        Ok(())
    }

    /// Resolve the field against the selected observation without publishing products.
    pub fn define(&mut self, image: Record, grid: Record) -> Result<(), String> {
        let mut options = self.selection.clone().ok_or("Call selectdata first")?;
        if self.field.is_some() {
            return Err("Multiple fields require #2751".into());
        }
        if image.get("phasecenter").is_none() {
            return Err("Missing phasecenter".into());
        }
        let record = params::image(image)?;
        let p = Input(&record);
        let gp = params::grid(grid)?;
        let g = Input(&gp);
        let name = p.text("imagename", "")?;
        if g.text("imagename", "")? != name
            || !matches!(
                g.text("gridder", "")?.as_str(),
                "standard" | "gridft" | "ft"
            )
            || g.integer("facets", 1)? != 1
            || g.text("convfunc", "SF")? != "SF"
            || g.flag("useautocorr", false)?
            || g.flag("tracksource", false)?
            || !g.flag("usedoubleprec", true)?
            || g.float("padding", 1.2)? != 1.2
            || !g.text("vptable", "")?.is_empty()
            || p.text("stokes", "")? != "I"
            || p.integer("nterms", 1)? != 1
            || !matches!(p.text("specmode", "")?.as_str(), "mfs" | "cube")
        {
            return Err("Expected matching standard Stokes I single-term grids (#2751)".into());
        }
        let channels = p.integer("nchan", 1)?;
        if channels < 1 {
            return Err("Specify a positive channel count (#2751)".into());
        }
        for k in [
            "imagename",
            "imsize",
            "cell",
            "nchan",
            "specmode",
            "projection",
            "start",
            "width",
            "outframe",
            "restfreq",
            "veltype",
            "reffreq",
            "startmodel",
        ] {
            if let Some(v) = record.get(k) {
                let value = match v {
                    V::Scalar(S::String(s)) if s.is_empty() => continue,
                    V::Scalar(S::String(s)) => json!(s),
                    V::Scalar(S::Int32(i)) => json!(i),
                    V::Array(A::Int32(a)) => json!(a.iter().collect::<Vec<_>>()),
                    V::Array(A::String(a)) if a.is_empty() => continue,
                    V::Array(A::String(a)) if k != "startmodel" => {
                        json!(a.iter().collect::<Vec<_>>())
                    }
                    _ => return Err(format!("Unsupported {k} (#2751)")),
                };
                options.insert(k.into(), value);
            }
        }
        let field = p.integer("phasecenterfieldid", -1)?;
        if field >= 0 {
            options.insert("phasecenter".into(), json!(field));
        } else if field != -2 {
            options.insert("phasecenter".into(), json!(p.text("phasecenter", "")?));
        }
        let cube = p.text("specmode", "")? == "cube";
        let shape = [
            options["imsize"][0].as_u64().unwrap_or(0) as usize,
            options["imsize"][1].as_u64().unwrap_or(0) as usize,
            channels as usize,
        ];
        let prefix = std::path::absolute(name).map_err(err)?;
        options.insert("imagename".into(), json!(prefix));
        options.insert(
            "interpolation".into(),
            json!(g.text("interpolation", "nearest")?),
        );
        options.insert("perchanweightdensity".into(), json!(false));
        options.insert("weighting".into(), json!("natural"));
        options.insert("restoration".into(), json!(false));
        let (req, context) = request(&options)?;
        let prepared = crate::compile::prepare(&req, &context).map_err(err)?;
        let coordinates = prepared.deployment.main_coordinates().clone();
        self.field = Some(Field {
            store: Arc::new(Store {
                prefix,
                parts: vec![],
            }),
            options,
            coordinates,
            channels,
            shape,
            cube,
            normalized: false,
            density: None,
        });
        Ok(())
    }

    fn field(&self) -> Result<&Field, String> {
        self.field
            .as_ref()
            .ok_or_else(|| "Call defineimage first".into())
    }

    /// CASA's wrapped coordinate system.
    pub fn coordinates(&self) -> Result<Record, String> {
        let mut out = Record::default();
        out.upsert("coordsys", self.field()?.coordinates.to_record().into());
        Ok(out)
    }
    /// Current output depth.
    pub fn channels(&self) -> Result<i32, String> {
        Ok(self.field()?.channels)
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
            if dimensions(&input).map_err(err)? != field.shape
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
        if product == Product::Predict {
            if !self.model_column {
                return Err("Prediction requires writable scratch selection (#2751)".into());
            }
            options.insert("calcres".into(), json!(false));
        }
        if self.model_column && matches!(product, Product::Predict | Product::LastResidual) {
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
        let (mut req, context) = request(&options)?;
        req.saved_density = field.density.clone();
        crate::execute_with_input(&req, context, None, !field.cube).map_err(err)?;
        field.publish(&tmp, targets)
    }
}

struct Target {
    member: &'static str,
    path: std::path::PathBuf,
    output: Option<casa_images::PagedImage<f32>>,
}

impl Field {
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

    fn expected(&self, member: &str) -> [usize; 3] {
        if member == "sumwt" {
            [1, 1, self.shape[2]]
        } else if member == "gridwt" {
            [self.shape[0], self.shape[1], 1]
        } else {
            self.shape
        }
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
}

/// One global VisImagingWeight plane, with u contiguous.
#[derive(Debug, PartialEq)]
pub(crate) struct SavedDensity {
    pub(crate) pixels: Vec<f32>,
    pub(crate) f2: f64,
    pub(crate) d2: f64,
}

impl Imager {
    /// CASA's standard-grid apparent sensitivity, measured using the selected weights.
    pub fn apparent_sensitivity(&self) -> Result<Record, String> {
        let field = self.field()?;
        if field.cube {
            return Err("Cube sensitivity requires #2751".into());
        }
        let (mut req, ctx) = request(&field.options)?;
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
        let (mut req, ctx) = request(&field.options)?;
        req.saved_density = field.density.clone();
        crate::apparentsens::run::with_weights(&req, &ctx, |_, _, _, generation| {
            use crate::apparentsens::ApparentSensError::Native;
            let WeightingGeneration::Density { grid, robust, .. } = generation else {
                return Err(Native("Missing density".into()));
            };
            let (f2, d2) = robust
                .as_ref()
                .map_or((1.0, 0.0), |r| (r.factor(0), r.offset()));
            field
                .write_density(&tmp, self.field_id, grid.cells(), f2, d2)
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
        let info = image.misc_info();
        if !matches!(
            info.get("numfield"),
            Some(V::Scalar(S::Int32(1) | S::UInt32(1)))
        ) || info.get("dofilter").is_some()
            || !matches!(
                info.get("multimapsize"),
                Some(V::Scalar(S::Int32(1) | S::UInt32(1)))
            )
            || !matches!(
                info.get("val0"),
                Some(V::Scalar(S::Int32(0) | S::UInt32(0)))
            )
            || info.get("key0") != Some(&V::Scalar(S::String(format!("0_{}", self.field_id))))
        {
            return Err("Expected one matching global field and no taper (#2751)".into());
        }
        let coefficient = |name: &str| match info.get(name) {
            Some(V::Array(A::Float32(a))) if a.len() == 1 => {
                Ok(f64::from(*a.iter().next().unwrap()))
            }
            _ => Err(format!("Missing density coefficient {name}")),
        };
        let (f2, d2) = (coefficient("f2")?, coefficient("d2")?);
        let data = plane(&image, 0).map_err(err)?;
        finite(&data).map_err(err)?;
        if !f2.is_finite()
            || !d2.is_finite()
            || f2 < 0.0
            || d2 < 0.0
            || (d2 == 0.0 && f2 == 0.0)
            || data.iter().any(|x| *x < 0.0)
        {
            return Err("Invalid density values".into());
        }
        let pixels = data.reversed_axes().iter().copied().collect();
        field.density = Some(Arc::new(SavedDensity { pixels, f2, d2 }));
        field.options.insert("weighting".into(), json!("uniform"));
        Ok(())
    }
}

impl Field {
    fn write_density(
        &self,
        tmp: &Path,
        id: i32,
        cells: &[f64],
        f2: f64,
        d2: f64,
    ) -> Result<(), String> {
        let [nx, ny, _] = self.shape;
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
        let mut info = Record::default();
        for (key, v) in [("f2", f2), ("d2", d2)] {
            info.upsert(
                key,
                A::Float32(casa_core::ArrayD::from_elem(vec![1], v as f32)).into(),
            );
        }
        info.upsert("key0", S::String(format!("0_{id}")).into());
        info.upsert("multimapsize", S::UInt32(1).into());
        for (key, value) in [("numfield", 1), ("val0", 0)] {
            info.upsert(key, S::Int32(value).into());
        }
        image.set_misc_info(info).map_err(err)?;
        image.put_slice(&data, &[0; 4]).map_err(err)?;
        image.save().map_err(err)
    }
}
