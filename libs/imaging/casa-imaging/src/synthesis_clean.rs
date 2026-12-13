// SPDX-License-Identifier: LGPL-3.0-or-later
//! Modular minor cycles for saved, single-polarization continuum products.
//! State between calls holds paths and scalar controls only. A cycle retains
//! a constant number of planes plus the shared solver's scratch and delta.
//! Restoration adds a single kernel, result plane and real FFT workspace.

use crate::{
    compile::domains::direction_model_spec,
    restart::product_path,
    synthesis_params::Input,
    synthesis_store::{
        check, check_coordinates, dimensions, finite, invalid, open_product, plane, valid_pixels,
        write_product,
    },
};
use casa_coordinates::CoordinateType;
use casa_core::{ArrayD, ArrayValue, RecordValue as Record, ScalarValue as S, Value as V};
use casa_images::{BeamComponent, ImageError, PagedImage, StoredGaussianBeam};
use casa_imaging_deconvolution::{
    Clark, CycleControls, Hogbom, MinorCycleView, PlaneShape, PlaneStatistics, PsfSummary,
    RestoringBeam, Support, run_plane,
};
use std::path::PathBuf;
type Image = PagedImage<f32>;

/// Configuration and mask history of a modular deconvolver.
pub struct Clean {
    prefix: PathBuf,
    clark: bool,
    id: i32,
    full: bool,
    pbmask: Option<f32>,
    size: Option<[usize; 2]>,
    ready: bool,
    loaded: bool,
    previous: Option<f32>,
}

fn real(x: f64) -> V {
    S::Float32(x as f32).into()
}
fn summary(out: &mut Record, rows: usize, column: Vec<f64>) {
    let shape = [rows, column.len() / rows];
    let a = ArrayD::from_shape_vec(ndarray::IxDyn(&shape), column).expect("complete cycle column");
    out.upsert("summaryminor", ArrayValue::Float64(a).into());
}

fn cell(image: &Image) -> Result<[f64; 2], ImageError> {
    let coords = image.coordinates();
    let i = coords
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| invalid("Missing direction axes"))?;
    Ok(direction_model_spec(coords.coordinate(i))
        .map_err(invalid)?
        .increment_rad())
}

fn beam(value: &StoredGaussianBeam) -> Result<RestoringBeam, ImageError> {
    let rad =
        |key| casa_core::quanta::casacore::mvangle_radians(value.component(key)).map_err(invalid);
    RestoringBeam::new(
        rad(BeamComponent::Major)?,
        rad(BeamComponent::Minor)?,
        rad(BeamComponent::PositionAngle)?,
    )
    .map_err(invalid)
}

fn values(image: &Image) -> Result<Vec<f64>, ImageError> {
    let data = plane(image, 0)?;
    finite(&data)?;
    Ok(data.iter().map(|&x| f64::from(x)).collect())
}

struct Plane {
    image: Image,
    shape: PlaneShape,
    psf: Vec<f64>,
    summary: PsfSummary,
    residual: Vec<f64>,
    support: Support,
    valid: Support,
    sum: f32,
}

impl Clean {
    /// Parse single-term CLEAN controls. Reject options requiring other algorithms.
    pub fn new(record: Record) -> Result<Self, String> {
        let p = Input(&record);
        let name = p.text("imagename", "")?;
        if name.is_empty() {
            return Err("Please supply an image name".into());
        }
        let clark = match p.text("deconvolver", "hogbom")?.as_str() {
            "hogbom" => false,
            "clark" | "clarkstokes" => true,
            other => return Err(format!("Unsupported deconvolver {other} (#2755)")),
        };
        for key in ["mask", "startmodel", "restoringbeam"] {
            match record.get(key) {
                None => {}
                Some(V::Scalar(S::String(s))) if s.is_empty() => {}
                Some(V::Array(a)) if a.is_empty() => {}
                Some(V::Array(ArrayValue::String(a))) if a.iter().all(String::is_empty) => {}
                _ => return Err(format!("Explicit {key} requires #2755")),
            }
        }
        for k in ["pbmask", "fracofpeak"] {
            if !(0.0..1.0).contains(&p.float(k, 0.)?) {
                return Err(format!("Invalid {k}"));
            }
        }
        let pbmask = match p.text("usemask", "none")?.as_str() {
            "none" | "user" => None,
            "pb" => Some(p.float("pbmask", 0.)?),
            _ => return Err("Automatic masking requires #2755".into()),
        };
        if p.float("nsigma", 0.)? != 0. || p.flag("interactive", false)? {
            return Err("Interactive and nsigma control require #2755".into());
        }
        Ok(Self {
            prefix: name.into(),
            clark,
            id: p.integer("id", 0)?,
            full: p.flag("fullsummary", false)?,
            pbmask,
            size: None,
            ready: false,
            loaded: false,
            previous: None,
        })
    }

    /// CASA's four (Högbom) or six (Clark) Float plane estimate in KiB.
    pub fn estimate(&self, shape: &[usize]) -> usize {
        let dims = self.size.as_ref().map_or(shape, |v| v.as_slice());
        if let [x, y, ..] = dims {
            x.saturating_mul(*y)
                .saturating_mul(if self.clark { 6 } else { 4 })
                / 256
        } else {
            0
        }
    }

    fn rows(&self) -> usize {
        if self.full { 17 } else { 7 }
    }

    fn load(&self, write: bool) -> Result<Plane, ImageError> {
        let image = open_product(&self.prefix, "residual", write)?;
        let [nx, ny, n] = dimensions(&image)?;
        if n != 1 || nx % 2 != 0 || ny % 2 != 0 {
            return Err(invalid("Expected even continuum images (#2755)"));
        }
        let shape = PlaneShape::new(nx, ny);
        let residual = values(&image)?;
        let valid = match image.get_mask()? {
            Some(m) => Support::new(shape, m.iter().copied().collect()),
            None => Support::full(shape),
        };
        let (support, sum) = if product_path(&self.prefix, "mask").exists() {
            let mask = self.member("mask", &image, false)?;
            let v = values(&mask)?;
            if v.iter().any(|&x| x != 0. && x != 1.) {
                return Err(invalid("Only binary CLEAN masks are supported (#2755)"));
            }
            let sum = v.iter().sum::<f64>() as f32;
            (
                Support::new(shape, v.iter().map(|&x| sum > 0. && x > 0.).collect()),
                sum,
            )
        } else if write {
            (Support::new(shape, vec![false; nx * ny]), 0.)
        } else {
            (Support::full(shape), -1.)
        };
        let psf_image = open_product(&self.prefix, "psf", false)?;
        check(&psf_image, [nx, ny, 1])?;
        check_coordinates(&psf_image, &image)?;
        let psf = values(&psf_image)?;
        // The solver and Clark patch use first-axis pixels, even when
        // direction increments on disk are signed angular quantities.
        let [dx, dy] = cell(&psf_image)?.map(f64::abs);
        let saved = psf_image
            .stored_restoring_beam()?
            .as_ref()
            .map(|b| {
                let b = beam(b)?;
                RestoringBeam::new(
                    b.major_fwhm_rad() / dx,
                    b.minor_fwhm_rad() / dx,
                    b.position_angle_rad(),
                )
                .map_err(invalid)
            })
            .transpose()?;
        // This API passes the saved Float samples straight to CLEAN.
        // Scale by one to retain that same amplitude for the sidelobe.
        let summary = PsfSummary::with_image_peak(&psf, shape, 0.35, saved, [1., dy / dx], 1.)
            .map_err(invalid)?;
        Ok(Plane {
            image,
            shape,
            psf,
            summary,
            residual,
            support,
            valid,
            sum,
        })
    }

    fn member(&self, name: &str, reference: &Image, write: bool) -> Result<Image, ImageError> {
        let image = open_product(&self.prefix, name, write)?;
        check(&image, dimensions(reference)?)?;
        check_coordinates(&image, reference)?;
        Ok(image)
    }

    /// Measure the current PSF, mask and residual without retaining locks.
    pub fn init(&mut self) -> Result<Record, ImageError> {
        let plane = self.load(false)?;
        let statistics =
            PlaneStatistics::measure(&plane.residual, &plane.support, &plane.valid, 0., false);
        let sum = if self.previous == Some(plane.sum) && plane.sum != 0. {
            -1.
        } else {
            plane.sum
        };
        self.ready = true;
        self.previous = Some(plane.sum);
        self.size = Some([plane.shape.nx, plane.shape.ny]);
        let mut out = Record::default();
        for (k, v) in [
            ("peakresidual", statistics.peak()),
            ("peakresidualnomask", statistics.peak_no_mask),
            ("masksum", sum.into()),
            ("maxpsfsidelobe", plane.summary.sidelobe()),
            ("madrms", 0.),
            ("nsigma", 0.),
            ("nsigmathreshold", 0.),
        ] {
            out.upsert(k, real(v));
        }
        out.upsert("fullsummary", S::Bool(self.full).into());
        summary(&mut out, self.rows(), vec![]);
        Ok(out)
    }

    /// Initialize a full or PB mask, retaining existing user support.
    pub fn setup_mask(&mut self) -> Result<bool, ImageError> {
        let [nx, ny] = self
            .size
            .ok_or_else(|| invalid("Initminor Cycle has not been called yet"))?;
        if self.loaded {
            return Ok(false);
        }
        let source = open_product(&self.prefix, "residual", false)?;
        check(&source, [nx, ny, 1])?;
        let pixels = if let Some(limit) = self.pbmask {
            let pb = self.member("pb", &source, false)?;
            let response = plane(&pb, 0)?;
            finite(&response)?;
            Some(response.mapv(|v| if v > limit { 1. } else { 0. }))
        } else if !product_path(&self.prefix, "mask").exists() {
            Some(ArrayD::ones(ndarray::IxDyn(&[nx, ny, 1, 1])))
        } else {
            self.member("mask", &source, false)?;
            None
        };
        if let Some(pixels) = pixels {
            write_product(&self.prefix, "mask", &source, &pixels, "", None, None)?;
        }
        self.loaded = true;
        Ok(true)
    }

    /// Execute one controlled plane solve, then publish model and residual.
    pub fn execute(&mut self, record: Record) -> Result<Record, ImageError> {
        if !self.ready {
            return Err(invalid("Call initminorcycle first"));
        }
        let controls = controls(&record).map_err(invalid)?;
        let mut data = self.load(true)?;
        let shape = data.shape;
        let stats = PlaneStatistics::measure(&data.residual, &data.support, &data.valid, 0., false);
        let stats = PlaneStatistics {
            peak_no_mask: if data.sum <= 0. {
                0.
            } else {
                stats.peak_no_mask
            },
            ..stats
        };
        let view = MinorCycleView {
            shape,
            residual: std::slice::from_ref(&data.residual),
            psf: std::slice::from_ref(&data.psf),
            support: &data.support,
            summary: &data.summary,
        };
        let solve = if self.clark {
            run_plane(&Clark::default(), &view, &controls, &stats, 0)
        } else {
            run_plane(&Hogbom::new(true), &view, &controls, &stats, 0)
        }
        .map_err(invalid)?;
        let mut model = if product_path(&self.prefix, "model").exists() {
            Some(self.member("model", &data.image, true)?)
        } else {
            None
        };
        let mut pixels = if let Some(m) = &model {
            plane(m, 0)?
        } else {
            ArrayD::zeros(ndarray::IxDyn(data.image.shape()))
        };
        let initial = pixels.sum();
        let mut end = plane(&data.image, 0)?;
        if let Some(residual) = solve.end_residual.first() {
            for (v, x) in end.iter_mut().zip(residual) {
                *v = *x as f32;
            }
        }
        for (index, flux) in solve.delta.term(0) {
            pixels[[index / shape.ny, index % shape.ny, 0, 0]] += flux as f32;
        }
        finite(&pixels)?;
        finite(&end)?;
        if let Some(m) = model.as_mut() {
            m.set_units("Jy/pixel")?;
            m.put_slice(&pixels, &[0; 4])?;
            m.save()?;
        } else {
            write_product(
                &self.prefix,
                "model",
                &data.image,
                &pixels,
                "Jy/pixel",
                None,
                None,
            )?;
        }
        data.image.put_slice(&end, &[0; 4])?;
        data.image.save()?;
        self.ready = false;
        let mut out = Record::default();
        for key in ["iterdone", "maxcycleiterdone"] {
            out.upsert(key, S::Int32(solve.iterations as i32).into());
        }
        out.upsert("updatedmodelflag", S::Bool(solve.iterations > 0).into());
        out.upsert("peakresidual", real(solve.peak));
        let start_unmasked =
            casa_imaging_deconvolution::peak_magnitude(&data.residual, &data.valid);
        out.upsert("peakresidualnomask", real(start_unmasked));
        let mut col = vec![
            solve.iterations as f64,
            solve.peak,
            pixels.sum().into(),
            controls.threshold,
            self.id.into(),
            0.,
            0.,
        ];
        if self.full {
            let peak = end
                .iter()
                .zip(data.valid.as_slice())
                .filter(|(_, ok)| **ok)
                .fold(0f32, |p, (v, _)| p.max(v.abs()));
            col.extend([
                0.,
                0.,
                solve.start_peak,
                initial.into(),
                start_unmasked,
                peak.into(),
                data.sum.into(),
                0.,
                0.,
                solve.stop.code().into(),
            ]);
        }
        summary(&mut out, self.rows(), col);
        Ok(out)
    }

    /// Inspect a stored beam without fitting or updating the PSF.
    pub fn check_beam(&self) -> Result<(), ImageError> {
        let psf = open_product(&self.prefix, "psf", false)?;
        if dimensions(&psf)?[2] != 1 {
            return Err(invalid("Continuum PSF required (#2755)"));
        }
        if let Some(b) = psf.stored_restoring_beam()? {
            beam(&b)?;
        }
        Ok(())
    }

    /// Convolve the model with the PSF beam and add the residual.
    pub fn restore(&self) -> Result<(), ImageError> {
        let src = open_product(&self.prefix, "residual", false)?;
        let [nx, ny, n] = dimensions(&src)?;
        if n != 1 || nx % 2 != 0 || ny % 2 != 0 {
            return Err(invalid("Expected even continuum images (#2755)"));
        }
        let mut pixels = plane(&src, 0)?;
        finite(&pixels)?;
        let model = if product_path(&self.prefix, "model").exists() {
            let m = self.member("model", &src, false)?;
            let data = plane(&m, 0)?;
            finite(&data)?;
            Some(data.iter().copied().collect::<Vec<_>>())
        } else {
            None
        };
        let mut psf = open_product(&self.prefix, "psf", true)?;
        check(&psf, [nx, ny, 1])?;
        check_coordinates(&psf, &src)?;
        if psf.stored_restoring_beam()?.is_none() {
            let values = plane(&psf, 0)?;
            finite(&values)?;
            crate::psf_fit::ensure_beam(&mut psf, &values, 0.35)?;
            psf.save()?;
        }
        let saved = psf
            .stored_restoring_beam()?
            .ok_or_else(|| invalid("No PSF beam"))?;
        if let Some(plane) = model {
            let kernel = casa_imaging_products::gaussian_beam_image(
                [nx, ny],
                &beam(&saved)?,
                cell(&src)?.map(f64::abs),
            );
            let convolved = casa_imaging_products::fft_convolve(
                &plane,
                kernel.as_slice().expect("continuous kernel"),
                [nx, ny],
            );
            for (v, m) in pixels.iter_mut().zip(convolved) {
                *v += m;
            }
        }
        write_product(
            &self.prefix,
            "image",
            &src,
            &pixels,
            "Jy/beam",
            Some(&saved),
            generated_mask(&src)?.as_ref(),
        )
    }

    /// Correct the restored image on positive PB support.
    pub fn pbcor(&self) -> Result<(), ImageError> {
        if !["image", "pb"]
            .iter()
            .all(|s| product_path(&self.prefix, s).exists())
        {
            return Ok(());
        }
        let src = open_product(&self.prefix, "image", false)?;
        if dimensions(&src)?[2] != 1 {
            return Err(invalid("Continuum image required (#2755)"));
        }
        let pb = self.member("pb", &src, false)?;
        let mut data = plane(&src, 0)?;
        let response = plane(&pb, 0)?;
        finite(&response)?;
        let illuminated = valid_pixels(&pb, 0, &response)?.iter().any(|&x| x > 0.);
        data.zip_mut_with(&response, |v, &b| {
            *v = if illuminated && b > 0. { *v / b } else { 0. }
        });
        write_product(
            &self.prefix,
            "image.pbcor",
            &src,
            &data,
            "Jy/beam",
            src.stored_restoring_beam()?.as_ref(),
            generated_mask(&pb)?.as_ref(),
        )
    }
}

fn generated_mask(image: &Image) -> Result<Option<ArrayD<bool>>, ImageError> {
    if image.default_mask_name().as_deref() == Some("mask0") {
        image.get_mask()
    } else {
        Ok(None)
    }
}

fn controls(record: &Record) -> Result<CycleControls, String> {
    let p = Input(record);
    for k in [
        "cycleniter",
        "cyclethreshold",
        "loopgain",
        "thresholdreached",
        "nsigma",
    ] {
        if record.get(k).is_none() {
            return Err(format!("{k} not defined in input minor-cycle controller"));
        }
    }
    let iterations =
        usize::try_from(p.integer("cycleniter", 0)?).map_err(|_| "Invalid cycleniter")?;
    let gain = p.float("loopgain", 0.)?;
    let threshold = p.float("cyclethreshold", 0.)?;
    if !threshold.is_finite()
        || threshold < 0.
        || !(gain > 0. && gain <= 1.)
        || p.float("nsigma", 0.)? != 0.
    {
        return Err("Invalid cycle control or unsupported nsigma (#2755)".into());
    }
    Ok(CycleControls {
        iterations,
        gain: gain.into(),
        threshold: threshold.into(),
        threshold_reached: p.flag("thresholdreached", false)?,
        nsigma: 0.,
    })
}
