// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA-compatible AW convolution-function cache operations: dry-grid blank
//! cache generation (`SynthesisImagerVi2::dryGridding`), selective/full filling
//! (`SynthesisImagerVi2::fillCFCache` / `AWConvFunc::makeConvFunction2`), and
//! strict reload validation (`SynthesisImagerVi2::reloadCFCache`).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use casa_coordinates::{Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, StokesType};
use casa_core::{RecordValue, ScalarValue, Value};
use casa_images::PagedImage;
use casa_imaging_model::{EvlaAwCellRequest, EvlaDishSurface, NativeAwGrid, NativeAwRequestInput};
use num_complex::Complex32;

use super::cell_image::{
    CellMisc, read_plane_checked, required_f64, required_i32, vla_band_name, write_blank_cell,
    write_cell, write_staged_dir,
};
use super::native_cache::cell_suffix;
use super::{
    AwCatalog, AwCatalogError, AwIndexing, CELL_IMAGE_RECORD_BYTES, CacheCharge, EvlaApertureModel,
    EvlaAwWorkspace, IMAGING_PREFIX, MUELLER_ELEMENTS, WEIGHT_PREFIX, cache_error,
};
use crate::geometry::GridGeometry;
use crate::polarization::PolarizationRouting;

/// `SynthesisUtils::conjFreq`: `√(2f₀² − f²)`.
pub(super) fn conjugate_frequency(frequency_hz: f64, reference_hz: f64) -> f64 {
    (2.0 * reference_hz * reference_hz - frequency_hz * frequency_hz).sqrt()
}

/// `SynthesisUtils::nearestValue`: the first listed value at the smallest
/// distance.
pub(super) fn nearest(values: &[f64], target: f64) -> (usize, f64) {
    let mut best = (0, f64::INFINITY);
    for (index, value) in values.iter().enumerate() {
        let distance = (value - target).abs();
        if distance < best.1 {
            best = (index, distance);
        }
    }
    (best.0, values[best.0])
}

/// Default CASA `ATerm.CONVSIZE` (`TransformMachines2/ATerm.h`: `1024 * 2`).
pub const CASA_AW_CONV_SIZE: usize = 2048;
/// Default CASA `ATerm.OVERSAMPLING` when `aterm=True` (`ATerm.h`: `20`).
pub const CASA_AW_ATERM_OVERSAMPLING: usize = 20;
/// Default CASA `WTerm`/`PSTerm` oversampling when `aterm=False` (`WTerm.h`, `PSTerm.h`: `4`).
pub const CASA_AW_NO_ATERM_OVERSAMPLING: usize = 4;
/// Sky coordinate template written by `dryGridding` and read by `fillCFCache`.
pub const UVGRID_IMAGE_NAME: &str = "uvgrid.im";

/// Inputs for writing a CASA-compatible dry-grid blank CF cache.
pub struct DryGridSpec<'a> {
    /// Shape `[nx, ny, npol, nchan]` of the `uvgrid.im` coordinate template.
    pub uvgrid_shape: [usize; 4],
    /// Sky coordinate system written to `uvgrid.im`.
    pub uvgrid_coordinates: &'a CoordinateSystem,
    /// Planned PA, frequency, W, Mueller, working grid and term selections.
    pub request: &'a NativeAwRequestInput,
    /// Telescope name recorded in cell headers (`"EVLA"` or `"VLA"`).
    pub telescope: &'a str,
    /// Per-frequency-group band names (or empty to derive from frequency).
    pub band_names: &'a [String],
}

#[derive(Clone, Debug)]
struct BlankCellEntry {
    name: String,
    frequency_hz: f64,
    conj_freq_hz: f64,
    conj_stokes: u32,
    w_value: f64,
    w_increment: f64,
    pa_deg: f64,
    mueller: usize,
    conv_size: usize,
    sampling: usize,
    diameter_m: f64,
    telescope: String,
    band_name: String,
}

/// Validated selective or full CF cache fill plan.
///
/// Constructing this plan validates `uvgrid.im` and every named `CFS_`/`WTCFS_`
/// blank cell before any disk write or numerical workspace allocation begins.
#[derive(Clone, Debug)]
pub struct CfFillPlan {
    root: PathBuf,
    sky_nx: usize,
    sky_increment_rad: [f64; 2],
    ps_term: bool,
    a_term: bool,
    conj_beams: bool,
    entries: Vec<BlankCellEntry>,
}

impl CfFillPlan {
    /// Number of unique `CFS_`/`WTCFS_` cell pairs to fill.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the plan has no cells to fill.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether any cell requires the EVLA/VLA dish surface model.
    #[must_use]
    pub const fn needs_surface(&self) -> bool {
        self.a_term
    }

    /// Largest working FFT side among planned cells.
    #[must_use]
    pub fn max_working_size(&self) -> usize {
        self.entries
            .iter()
            .map(|entry| entry.conv_size)
            .max()
            .unwrap_or(0)
    }

    /// Heap bytes [`AwCatalog::fill_cf_cache`] holds at most on `workers`
    /// threads: per-worker [`EvlaAwWorkspace`] and cell-image write staging,
    /// shared FFT planning scratch, and the validated plan bookkeeping.
    #[must_use]
    pub fn generation_bytes(&self, workers: usize) -> u64 {
        if self.entries.is_empty() {
            return 0;
        }
        let workers = workers.clamp(1, self.entries.len());
        let size = self.max_working_size();
        let cells = size * size;
        let worker = EvlaAwWorkspace::bytes(size)
            + 2 * cells * size_of::<Complex32>()
            + CELL_IMAGE_RECORD_BYTES;
        let bookkeeping = self.entries.len() * size_of::<BlankCellEntry>()
            + self
                .entries
                .iter()
                .map(|entry| {
                    entry.name.capacity() + entry.telescope.capacity() + entry.band_name.capacity()
                })
                .sum::<usize>();
        (workers * worker + bookkeeping) as u64 + casa_fft::planning_bytes::<f32>(cells)
    }
}

/// Summary returned by [`AwCatalog::validate_cf_cache`] with zero retained pixel
/// buffers.
#[derive(Clone, Debug)]
pub struct CfCacheValidation {
    /// Number of paired `CFS_`/`WTCFS_` cells validated.
    pub cell_count: usize,
    /// Number of unique parallactic-angle buffers.
    pub pa_count: usize,
    /// Number of unique frequency slots.
    pub frequency_count: usize,
    /// Number of unique W planes.
    pub w_count: usize,
    /// Number of unique Mueller elements.
    pub mueller_count: usize,
    /// Common oversampling factor.
    pub oversampling: u16,
    /// Catalog memory charge breakdown for subsequent imaging passes.
    pub cache_charge: CacheCharge,
    /// Peak bytes held during reload validation (`max(opening, max_single_cell) + kept`).
    pub reload_peak_bytes: u64,
}

impl AwCatalog {
    /// Heap bytes [`Self::write_dry_grid_cache`] holds at most for `uvgrid_shape`:
    /// the zero-filled `uvgrid.im` buffer and its table write copy plus metadata
    /// records.
    #[must_use]
    pub fn dry_grid_bytes(uvgrid_shape: [usize; 4]) -> u64 {
        let pixels = uvgrid_shape
            .into_iter()
            .fold(1_usize, usize::saturating_mul);
        (2 * pixels.saturating_mul(size_of::<Complex32>()) + 2 * CELL_IMAGE_RECORD_BYTES) as u64
    }

    /// Write a CASA-compatible dry-grid blank CF cache (`uvgrid.im` and
    /// `[2, 2, 1, 1]` `CFS_*`/`WTCFS_*` stubs) into `root`, returning the sorted
    /// `CFS_*.im` names written.
    ///
    /// Every image is built in a private staging sibling and published atomically
    /// so failures never leave partial images on disk.
    ///
    /// # Errors
    ///
    /// The request is invalid, `root` cannot be created, or an image cannot be
    /// written.
    pub fn write_dry_grid_cache(
        root: impl AsRef<Path>,
        spec: &DryGridSpec<'_>,
    ) -> Result<Vec<String>, AwCatalogError> {
        let root = root.as_ref();
        spec.request
            .validate()
            .map_err(|error| cache_error(root, error.to_string()))?;
        if spec.uvgrid_shape.contains(&0) {
            return Err(cache_error(
                root,
                "uvgrid shape dimensions must be positive",
            ));
        }
        std::fs::create_dir_all(root)
            .map_err(|error| cache_error(root, format!("cannot create: {error}")))?;
        write_uvgrid(
            &root.join(UVGRID_IMAGE_NAME),
            spec.uvgrid_shape,
            spec.uvgrid_coordinates,
        )?;
        let input = spec.request;
        let frequencies: Vec<f64> = input
            .frequencies
            .iter()
            .map(|group| group.cf_frequency_hz)
            .collect();
        let mut names = Vec::with_capacity(
            input.pa_values.len()
                * input.frequencies.len()
                * input.w_values.len()
                * input.mueller_elements.len(),
        );
        for (ipa, &pa_rad) in input.pa_values.iter().enumerate() {
            for (ifreq, group) in input.frequencies.iter().enumerate() {
                let frequency = group.cf_frequency_hz;
                // CASA `AWConvFunc::makeConvFunction` always records the
                // conjugate frequency in blank CF stubs so `fillCFCache` can
                // later choose `conjbeams=True` or `False` independently.
                let radicand = 2.0 * input.reference_frequency_hz * input.reference_frequency_hz
                    - frequency * frequency;
                let conj_freq = if radicand > 0.0 {
                    nearest(&frequencies, radicand.sqrt()).1
                } else {
                    frequency
                };
                let band_name = spec
                    .band_names
                    .get(ifreq)
                    .map(String::as_str)
                    .filter(|name| !name.is_empty())
                    .unwrap_or_else(|| vla_band_name(spec.telescope, frequency));
                for (iw, &w_value) in input.w_values.iter().enumerate() {
                    for (imueller, &mueller) in input.mueller_elements.iter().enumerate() {
                        let conj_stokes = if mueller == 0 {
                            StokesType::LL as u32
                        } else {
                            StokesType::RR as u32
                        };
                        let misc = CellMisc {
                            sampling: input.grid.oversampling as f64,
                            pa_deg: pa_rad.to_degrees(),
                            mueller,
                            w_value,
                            w_increment: input.w_increment,
                            conjugate_frequency: conj_freq,
                            conjugate_mueller: conj_stokes,
                            diameter_m: input.antenna_diameter_m,
                            telescope: spec.telescope,
                            band_name,
                            rotationally_symmetric: !input.terms.aperture,
                            legacy_coordinates: None,
                            sky_increment_rad: input.grid.sky_increment_rad[1].abs(),
                            working_size: input.grid.size,
                        };
                        let suffix = cell_suffix(ipa, ifreq, iw, imueller);
                        let cfs_name = format!("{IMAGING_PREFIX}{suffix}");
                        let wt_name = format!("{WEIGHT_PREFIX}{suffix}");
                        write_blank_cell(&root.join(&cfs_name), frequency, input.grid, &misc)?;
                        write_blank_cell(&root.join(&wt_name), frequency, input.grid, &misc)?;
                        names.push(cfs_name);
                    }
                }
            }
        }
        names.sort_unstable();
        Ok(names)
    }

    /// Validate `root/uvgrid.im` and every `CFS_*`/`WTCFS_*` blank entry named in
    /// `cflist` before writing anything to disk.
    ///
    /// # Errors
    ///
    /// Both `ps_term` and `a_term` are disabled, `root` or `uvgrid.im` is missing
    /// or malformed, or any named cell is missing, non-blank, corrupt, or
    /// incompatible with its `WTCFS_` partner.
    pub fn plan_fill_cf_cache(
        root: impl AsRef<Path>,
        cflist: &[String],
        ps_term: bool,
        a_term: bool,
        conj_beams: bool,
    ) -> Result<CfFillPlan, AwCatalogError> {
        let root = root.as_ref();
        if !ps_term && !a_term {
            return Err(cache_error(
                root,
                "both psterm and aterm cannot be off, as CASA's AWConvFunc refuses",
            ));
        }
        if !root.is_dir() {
            return Err(cache_error(root, "CF cache directory does not exist"));
        }
        let (sky_nx, sky_increment_rad) = read_uvgrid(&root.join(UVGRID_IMAGE_NAME))?;
        let mut seen = HashSet::with_capacity(cflist.len());
        let mut entries = Vec::with_capacity(cflist.len());
        for raw_name in cflist {
            validate_cf_entry_name(root, raw_name)?;
            if !seen.insert(raw_name.as_str()) {
                continue;
            }
            let entry = read_blank_pair(
                root,
                raw_name,
                sky_nx,
                sky_increment_rad,
                ps_term,
                a_term,
                conj_beams,
            )?;
            entries.push(entry);
        }
        Ok(CfFillPlan {
            root: root.to_path_buf(),
            sky_nx,
            sky_increment_rad,
            ps_term,
            a_term,
            conj_beams,
            entries,
        })
    }

    /// Fill every cell in `plan`, leaving all unlisted entries in `plan`'s cache
    /// directory untouched.
    ///
    /// # Errors
    ///
    /// `plan.needs_surface()` is true without a dish surface, numerical
    /// generation fails, or a cell image cannot be written.
    pub fn fill_cf_cache(
        plan: &CfFillPlan,
        surface: Option<&EvlaDishSurface>,
        workers: usize,
    ) -> Result<(), AwCatalogError> {
        if plan.is_empty() {
            return Ok(());
        }
        let owned_dummy;
        let surface = match (plan.a_term, surface) {
            (true, Some(surface)) => surface,
            (true, None) => {
                return Err(cache_error(
                    &plan.root,
                    "aterm=True requires VLA.surface (set CASARS_EP_VLA_SURFACE or install CASA measures data)",
                ));
            }
            (false, Some(surface)) => surface,
            (false, None) => {
                owned_dummy = EvlaDishSurface::new(vec![
                    [0.0, 0.0, 0.0],
                    [6.25, 1.0, 0.32],
                    [12.5, 4.0, 0.64],
                ])
                .expect("valid fallback surface for aterm=false");
                &owned_dummy
            }
        };
        let model = EvlaApertureModel::new(surface.clone());
        let groups = group_fill_entries(&plan.entries);
        let workers = workers.clamp(1, groups.len());
        let next = Mutex::new(groups.into_iter());
        let stop = AtomicBool::new(false);
        let first_error = Mutex::new(None::<AwCatalogError>);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    fill_worker(plan, &model, &next, &stop, &first_error);
                });
            }
        });
        if let Some(error) = first_error.into_inner().expect("error lock") {
            return Err(error);
        }
        Ok(())
    }

    /// Reload and strictly validate an AW CF cache against `geometry`,
    /// `polarization`, `indexing`, and `observed_pa_rad`, without retaining any
    /// pixel buffers.
    ///
    /// Checks headers, support-within-shape (rejecting blank 2x2 dry-grid stubs),
    /// `CFS_`/`WTCFS_` pairing, complete `(PA, freq, w, Mueller)` grids, optional
    /// `uvgrid.im` geometry compatibility, pixel readability and finiteness (one
    /// plane at a time), and PA coverage for all `observed_pa_rad`.
    ///
    /// # Errors
    ///
    /// Any cell is missing, incomplete/blank, corrupt, non-finite, or
    /// incompatible with the requested image geometry, polarization, or PA
    /// schedule.
    pub fn validate_cf_cache(
        root: impl AsRef<Path>,
        indexing: AwIndexing,
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        bound_bytes: usize,
        observed_pa_rad: &[f32],
    ) -> Result<CfCacheValidation, AwCatalogError> {
        let root = root.as_ref();
        let catalog = Self::open_casa(root, indexing, geometry, polarization, bound_bytes)?;
        let uvgrid_path = root.join(UVGRID_IMAGE_NAME);
        if uvgrid_path.exists() {
            let (sky_nx, sky_inc) = read_uvgrid(&uvgrid_path)?;
            let [grid_nx, grid_ny] = geometry.grid_shape();
            let image_inc = geometry.image().increment_rad[0].abs();
            if sky_nx != grid_nx
                || sky_nx != grid_ny
                || (sky_inc[0].abs() - image_inc).abs() > 1.0e-5 * image_inc
            {
                return Err(cache_error(
                    &uvgrid_path,
                    format!(
                        "uvgrid.im geometry ({sky_nx} px, {} rad) disagrees with defined image \
                         ({grid_nx}x{grid_ny} px, {image_inc} rad)",
                        sky_inc[0].abs()
                    ),
                ));
            }
        }
        for &pa_rad in observed_pa_rad {
            if catalog.pa_cell(pa_rad).is_none() {
                return Err(cache_error(
                    root,
                    "CF cache parallactic angles do not cover selected observation within computepastep",
                ));
            }
        }
        let mut max_single_cell_bytes = 0_u64;
        for cell in &catalog.cells {
            for header in [&cell.imaging, &cell.weight] {
                let bytes = (header.shape[0] * header.shape[1] * size_of::<Complex32>()) as u64;
                max_single_cell_bytes = max_single_cell_bytes.max(bytes);
                read_plane_checked(header)?;
            }
        }
        let cache_charge = catalog.cache_charge();
        let reload_peak_bytes = cache_charge
            .opening
            .max(max_single_cell_bytes)
            .saturating_add(cache_charge.kept);
        Ok(CfCacheValidation {
            cell_count: catalog.cells.len(),
            pa_count: catalog.pa_deg.len(),
            frequency_count: catalog.frequencies_hz.len(),
            w_count: catalog.w_values.len(),
            mueller_count: catalog.mueller_elements.len(),
            oversampling: catalog.oversampling,
            cache_charge,
            reload_peak_bytes,
        })
    }
}

fn write_uvgrid(
    path: &Path,
    shape: [usize; 4],
    coordinates: &CoordinateSystem,
) -> Result<(), AwCatalogError> {
    write_staged_dir(path, |staging, _| {
        let mut image =
            PagedImage::<Complex32>::create(shape.to_vec(), coordinates.clone(), staging)
                .map_err(|error| format!("cannot create uvgrid.im: {error}"))?;
        let zeros = ndarray::ArrayD::<Complex32>::zeros(ndarray::IxDyn(&shape));
        image
            .put_slice(&zeros, &[0, 0, 0, 0])
            .map_err(|error| format!("cannot write uvgrid.im: {error}"))?;
        image
            .save()
            .map_err(|error| format!("cannot save uvgrid.im: {error}"))
    })
}

fn read_uvgrid(path: &Path) -> Result<(usize, [f64; 2]), AwCatalogError> {
    let image = PagedImage::<Complex32>::open(path)
        .map_err(|error| cache_error(path, format!("cannot open uvgrid.im: {error}")))?;
    let shape = image.shape();
    if shape.len() != 4 || shape[0] == 0 || shape[0] != shape[1] {
        return Err(cache_error(
            path,
            format!("uvgrid.im must be 4D with positive square sky axes, got {shape:?}"),
        ));
    }
    let coords = image.coordinates();
    let dir_idx = coords
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| cache_error(path, "uvgrid.im is missing its direction coordinate"))?;
    let CoordinateModel::Direction(direction) = coords.coordinate(dir_idx) else {
        return Err(cache_error(
            path,
            "uvgrid.im has invalid direction coordinate",
        ));
    };
    let inc = direction.increment();
    if inc.len() < 2
        || !inc[0].is_finite()
        || !inc[1].is_finite()
        || inc[0] == 0.0
        || inc[1] == 0.0
        || (inc[0].abs() - inc[1].abs()).abs() > 1.0e-6 * inc[1].abs()
    {
        return Err(cache_error(
            path,
            "uvgrid.im requires finite nonzero square sky increments",
        ));
    }
    Ok((shape[0], [-inc[0].abs(), inc[1].abs()]))
}

fn validate_cf_entry_name(root: &Path, name: &str) -> Result<(), AwCatalogError> {
    if name.is_empty()
        || !name.starts_with(IMAGING_PREFIX)
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
    {
        return Err(cache_error(
            root,
            format!("invalid CF cache entry name {name:?}: expected bare CFS_* filename"),
        ));
    }
    Ok(())
}

fn read_blank_pair(
    root: &Path,
    name: &str,
    sky_nx: usize,
    sky_increment_rad: [f64; 2],
    ps_term: bool,
    a_term: bool,
    conj_beams: bool,
) -> Result<BlankCellEntry, AwCatalogError> {
    let cf_path = root.join(name);
    let wt_path = root.join(format!("WT{name}"));
    let cf = read_blank_header(&cf_path)?;
    let wt = read_blank_header(&wt_path)?;
    if cf.mueller != wt.mueller
        || cf.w_value.to_bits() != wt.w_value.to_bits()
        || cf.pa_deg.to_bits() != wt.pa_deg.to_bits()
        || cf.sampling != wt.sampling
        || cf.conv_size != wt.conv_size
        || cf.frequency_hz.to_bits() != wt.frequency_hz.to_bits()
    {
        return Err(cache_error(
            &wt_path,
            "WTCFS_ blank cell disagrees with its CFS_ partner",
        ));
    }
    if a_term {
        let supported_tel = match cf.telescope.as_str() {
            "EVLA" => (0.9e9..=8.0e9).contains(&cf.frequency_hz),
            "VLA" => (0.9e9..=2.0e9).contains(&cf.frequency_hz),
            _ => false,
        };
        if !supported_tel || (cf.diameter_m - 25.0).abs() > 1.0e-3 {
            return Err(cache_error(
                &cf_path,
                format!(
                    "unsupported telescope/band/diameter ({}/{:.3} GHz/{} m) for aterm=True",
                    cf.telescope,
                    cf.frequency_hz / 1.0e9,
                    cf.diameter_m
                ),
            ));
        }
    }
    let working_cell =
        sky_increment_rad[1].abs() * cf.sampling as f64 * sky_nx as f64 / cf.conv_size as f64;
    let conj_hz = if conj_beams {
        cf.conj_freq_hz
    } else {
        cf.frequency_hz
    };
    EvlaAwCellRequest {
        size: cf.conv_size,
        sky_increment_rad: [-working_cell, working_cell],
        frequency_hz: cf.frequency_hz,
        conjugate_frequency_hz: conj_hz,
        w_wavelengths: cf.w_value,
        parallactic_angle_rad: cf.pa_deg.to_radians(),
        mueller: cf.mueller,
        oversampling: cf.sampling,
        prolate_spheroidal: ps_term,
        aperture: a_term,
    }
    .validate()
    .map_err(|error| cache_error(&cf_path, error.to_string()))?;
    Ok(BlankCellEntry {
        name: name.to_string(),
        ..cf
    })
}

fn read_blank_header(path: &Path) -> Result<BlankCellEntry, AwCatalogError> {
    let image = PagedImage::<Complex32>::open(path)
        .map_err(|error| cache_error(path, format!("cannot open blank CF image: {error}")))?;
    let shape = image.shape();
    if shape != [2, 2, 1, 1] {
        return Err(cache_error(
            path,
            format!("expected blank [2, 2, 1, 1] CF stub for filling, got {shape:?}"),
        ));
    }
    let coords = image.coordinates();
    let spectral = coords
        .find_coordinate(CoordinateType::Spectral)
        .ok_or_else(|| cache_error(path, "missing spectral coordinate"))?;
    let raw_freq = coords
        .coordinate(spectral)
        .reference_value()
        .first()
        .copied()
        .ok_or_else(|| cache_error(path, "spectral coordinate has no reference value"))?;
    let frequency_hz = f64::from(raw_freq as f32);
    if !frequency_hz.is_finite() || frequency_hz <= 0.0 {
        return Err(cache_error(
            path,
            "blank CF frequency must be finite and positive",
        ));
    }
    let misc = image.misc_info();
    let x_sup = required_i32(&misc, "Xsupport", path)?;
    let y_sup = required_i32(&misc, "Ysupport", path)?;
    if x_sup < 8 || x_sup != y_sup || x_sup % 2 != 0 {
        return Err(cache_error(
            path,
            format!(
                "blank CF Xsupport/Ysupport must be equal even integers >= 8, got ({x_sup}, {y_sup})"
            ),
        ));
    }
    let conv_size = x_sup as usize;
    let sampling_f = required_f64(&misc, "Sampling", path)?;
    if sampling_f.fract() != 0.0 || sampling_f < 1.0 || sampling_f > (conv_size / 4) as f64 {
        return Err(cache_error(
            path,
            format!(
                "blank CF Sampling must be an integer in 1..={}, got {sampling_f}",
                conv_size / 4
            ),
        ));
    }
    let sampling = sampling_f as usize;
    let mueller_i = required_i32(&misc, "MuellerElement", path)?;
    let mueller = usize::try_from(mueller_i)
        .ok()
        .filter(|&m| m < MUELLER_ELEMENTS as usize && matches!(m, 0 | 15))
        .ok_or_else(|| {
            cache_error(
                path,
                format!("unsupported MuellerElement {mueller_i} (expected 0 or 15)"),
            )
        })?;
    let w_value = required_f64(&misc, "WValue", path)?;
    let w_increment = required_f64(&misc, "WIncr", path)?;
    let pa_deg = required_f64(&misc, "ParallacticAngle", path)?;
    let conj_freq_hz = required_f64(&misc, "ConjFreq", path)?;
    let conj_poln = required_i32(&misc, "ConjPoln", path)?;
    let diameter_m = required_f64(&misc, "Diameter", path)?;
    if !w_value.is_finite()
        || w_value < 0.0
        || !w_increment.is_finite()
        || w_increment < 0.0
        || !pa_deg.is_finite()
        || !conj_freq_hz.is_finite()
        || conj_freq_hz <= 0.0
        || !diameter_m.is_finite()
        || diameter_m <= 0.0
    {
        return Err(cache_error(
            path,
            "blank CF miscinfo contains non-finite or out-of-range scalar values",
        ));
    }
    let telescope = optional_string(&misc, "TelescopeName", path)?;
    let telescope = if telescope.trim().len() < 2 {
        "EVLA".to_string()
    } else {
        telescope.trim().to_string()
    };
    let band_name = optional_string(&misc, "BandName", path)?;
    let band_name = if band_name.trim().is_empty() {
        vla_band_name(&telescope, frequency_hz).to_string()
    } else {
        band_name.trim().to_string()
    };
    let conj_stokes = u32::try_from(conj_poln).unwrap_or(if mueller == 0 {
        StokesType::LL as u32
    } else {
        StokesType::RR as u32
    });
    Ok(BlankCellEntry {
        name: String::new(),
        frequency_hz,
        conj_freq_hz,
        conj_stokes,
        w_value,
        w_increment,
        pa_deg,
        mueller,
        conv_size,
        sampling,
        diameter_m,
        telescope,
        band_name,
    })
}

fn optional_string(
    record: &RecordValue,
    name: &str,
    path: &Path,
) -> Result<String, AwCatalogError> {
    match record.get(name) {
        Some(Value::Scalar(ScalarValue::String(value))) => Ok(value.clone()),
        None => Ok(String::new()),
        Some(other) => Err(cache_error(
            path,
            format!("{name} must be a string, got {other:?}"),
        )),
    }
}

type ApertureGroupKey = (u64, u64, u64, usize, usize, usize, String);

fn group_fill_entries(entries: &[BlankCellEntry]) -> Vec<Vec<BlankCellEntry>> {
    let mut map: BTreeMap<ApertureGroupKey, Vec<BlankCellEntry>> = BTreeMap::new();
    for entry in entries {
        let key = (
            entry.pa_deg.to_bits(),
            entry.frequency_hz.to_bits(),
            entry.conj_freq_hz.to_bits(),
            entry.mueller,
            entry.conv_size,
            entry.sampling,
            entry.telescope.clone(),
        );
        map.entry(key).or_default().push(entry.clone());
    }
    map.into_values().collect()
}

fn fill_worker(
    plan: &CfFillPlan,
    model: &EvlaApertureModel,
    next: &Mutex<std::vec::IntoIter<Vec<BlankCellEntry>>>,
    stop: &AtomicBool,
    first_error: &Mutex<Option<AwCatalogError>>,
) {
    let mut workspace: Option<(usize, bool, EvlaAwWorkspace)> = None;
    loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let Some(group) = next.lock().expect("work lock").next() else {
            return;
        };
        if let Err(error) = fill_group(plan, model, &group, &mut workspace, stop) {
            stop.store(true, Ordering::Relaxed);
            first_error.lock().expect("error lock").get_or_insert(error);
            return;
        }
    }
}

fn fill_group(
    plan: &CfFillPlan,
    model: &EvlaApertureModel,
    group: &[BlankCellEntry],
    workspace: &mut Option<(usize, bool, EvlaAwWorkspace)>,
    stop: &AtomicBool,
) -> Result<(), AwCatalogError> {
    for entry in group {
        if stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        let working_cell =
            plan.sky_increment_rad[1].abs() * entry.sampling as f64 * plan.sky_nx as f64
                / entry.conv_size as f64;
        let grid = NativeAwGrid {
            size: entry.conv_size,
            sky_increment_rad: [-working_cell, working_cell],
            oversampling: entry.sampling,
        };
        let conj_hz = if plan.conj_beams {
            entry.conj_freq_hz
        } else {
            entry.frequency_hz
        };
        let request = EvlaAwCellRequest {
            size: grid.size,
            sky_increment_rad: grid.sky_increment_rad,
            frequency_hz: entry.frequency_hz,
            conjugate_frequency_hz: conj_hz,
            w_wavelengths: entry.w_value,
            parallactic_angle_rad: entry.pa_deg.to_radians(),
            mueller: entry.mueller,
            oversampling: grid.oversampling,
            prolate_spheroidal: plan.ps_term,
            aperture: plan.a_term,
        };
        let legacy_vla = entry.telescope == "VLA";
        let needs_new = workspace
            .as_ref()
            .is_none_or(|(size, vla, _)| *size != grid.size || *vla != legacy_vla);
        if needs_new {
            let built = EvlaAwWorkspace::new(model.clone(), request)?
                .with_casa_cell_layout(false, legacy_vla);
            *workspace = Some((grid.size, legacy_vla, built));
        }
        let (_, _, ws) = workspace.as_mut().expect("workspace initialized");
        ws.prepare(request)?;
        let pair = ws.realize(request)?;
        let misc = CellMisc {
            sampling: entry.sampling as f64,
            pa_deg: entry.pa_deg,
            mueller: entry.mueller,
            w_value: entry.w_value,
            w_increment: entry.w_increment,
            conjugate_frequency: conj_hz,
            conjugate_mueller: entry.conj_stokes,
            diameter_m: entry.diameter_m,
            telescope: &entry.telescope,
            band_name: &entry.band_name,
            rotationally_symmetric: !plan.a_term,
            legacy_coordinates: None,
            sky_increment_rad: working_cell,
            working_size: grid.size,
        };
        write_cell(
            &plan.root.join(&entry.name),
            &pair.imaging,
            entry.frequency_hz,
            grid,
            &misc,
        )?;
        write_cell(
            &plan.root.join(format!("WT{}", entry.name)),
            &pair.weight,
            entry.frequency_hz,
            grid,
            &misc,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GridPadding;
    use crate::geometry::ImageExtent;
    use casa_coordinates::{
        DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate, StokesCoordinate,
    };
    use casa_core::Correlation;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_imaging_model::{NativeAwFrequencyGroup, NativeAwTerms, PolarizationCoordinate};

    fn parabolic_surface() -> EvlaDishSurface {
        EvlaDishSurface::new(
            (0..=125)
                .map(|i| {
                    let r = f64::from(i) / 10.0;
                    [r, r * r / 36.0, r / 18.0]
                })
                .collect(),
        )
        .expect("surface")
    }

    fn sky_coords(sky_cell_rad: f64, freq_hz: f64) -> CoordinateSystem {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-sky_cell_rad, sky_cell_rad],
            [32.0, 32.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            freq_hz,
            1.0e6,
            0.0,
            freq_hz,
        ));
        coords
    }

    fn test_request(
        sky_cell_rad: f64,
        conv_size: usize,
        oversampling: usize,
    ) -> NativeAwRequestInput {
        let working_cell = sky_cell_rad * oversampling as f64 * 64.0 / conv_size as f64;
        let max_uvw = 1.0 / (4.0 * sky_cell_rad);
        let w_increment = 1.0 / max_uvw;
        NativeAwRequestInput {
            surface: parabolic_surface(),
            antenna_diameter_m: 25.0,
            frequencies: vec![NativeAwFrequencyGroup {
                spectral_window: 0,
                channel_frequencies_hz: vec![1.4e9],
                cf_frequency_hz: 1.4e9,
            }],
            w_values: vec![0.0, max_uvw],
            w_increment,
            pa_values: vec![0.25],
            mueller_elements: vec![0, 15],
            reference_frequency_hz: 1.4e9,
            grid: NativeAwGrid {
                size: conv_size,
                sky_increment_rad: [-working_cell, working_cell],
                oversampling,
            },
            terms: NativeAwTerms {
                aperture: true,
                w_term: true,
                prolate_spheroidal: false,
                wideband: true,
                conjugate_beams: false,
            },
            maximum_cells: 16,
        }
    }

    #[test]
    fn dry_grid_writes_casa_compatible_headers_and_selective_fill_preserves_unrelated_cells() {
        let root = tempfile::tempdir().expect("tempdir");
        let sky_cell = 10.0_f64.to_radians() / 3600.0;
        let conv_size = 64;
        let oversampling = 4;
        let req = test_request(sky_cell, conv_size, oversampling);
        let coords = sky_coords(sky_cell, 1.4e9);
        let spec = DryGridSpec {
            uvgrid_shape: [64, 64, 1, 1],
            uvgrid_coordinates: &coords,
            request: &req,
            telescope: "EVLA",
            band_names: &["EVLA_L".to_string()],
        };
        let names = AwCatalog::write_dry_grid_cache(root.path(), &spec).expect("dry grid");
        assert_eq!(
            names,
            vec![
                "CFS_0_0_CF_0_0_0.im",
                "CFS_0_0_CF_0_0_1.im",
                "CFS_0_0_CF_0_1_0.im",
                "CFS_0_0_CF_0_1_1.im",
            ]
        );
        assert!(root.path().join(UVGRID_IMAGE_NAME).is_dir());

        // Verify CASA Float32 types for Sampling/Diameter and Stokes code for ConjPoln.
        let blank = PagedImage::<Complex32>::open(root.path().join(&names[0])).expect("blank cf");
        assert_eq!(blank.shape(), &[2, 2, 1, 1]);
        let misc = blank.misc_info();
        assert!(matches!(
            misc.get("Sampling"),
            Some(Value::Scalar(ScalarValue::Float32(v))) if (*v - 4.0).abs() == 0.0
        ));
        assert!(matches!(
            misc.get("Diameter"),
            Some(Value::Scalar(ScalarValue::Float32(v))) if (*v - 25.0).abs() == 0.0
        ));
        assert!(matches!(
            misc.get("ConjPoln"),
            Some(Value::Scalar(ScalarValue::Int32(8)))
        ));
        assert!(matches!(
            misc.get("Xsupport"),
            Some(Value::Scalar(ScalarValue::Int32(64)))
        ));

        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [64, 64],
                increment_rad: [-sky_cell, sky_cell],
                reference_pixel: [32, 32],
            },
            GridPadding::None,
        )
        .expect("geometry");
        let routing = PolarizationRouting::compile(
            &[Correlation::RR, Correlation::LL],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("routing");
        let indexing = AwIndexing {
            conjugate_beams: false,
            image_reference_hz: 1.4e9,
            pa_tolerance_rad: 360.0_f32.to_radians(),
            feed_zero_angles_rad: None,
            rotation: None,
        };

        // Reload rejects unfilled blank dry-grid cache.
        assert!(
            AwCatalog::validate_cf_cache(
                root.path(),
                indexing.clone(),
                &geometry,
                &routing,
                1 << 20,
                &[0.25]
            )
            .is_err()
        );

        // Selective fill of ONLY the second entry leaves all others untouched.
        let untouched_path = root.path().join(&names[0]).join("table.dat");
        let untouched_before = std::fs::read(&untouched_path).expect("read untouched");
        let plan_one =
            AwCatalog::plan_fill_cf_cache(root.path(), &[names[1].clone()], false, true, false)
                .expect("plan one");
        assert_eq!(plan_one.len(), 1);
        AwCatalog::fill_cf_cache(&plan_one, Some(&req.surface), 1).expect("fill one");
        assert_eq!(
            std::fs::read(&untouched_path).expect("still untouched"),
            untouched_before
        );
        let filled_one =
            PagedImage::<Complex32>::open(root.path().join(&names[1])).expect("filled");
        assert!(filled_one.shape()[0] > 2);

        // Reload still rejects partially filled cache.
        assert!(
            AwCatalog::validate_cf_cache(
                root.path(),
                indexing.clone(),
                &geometry,
                &routing,
                1 << 20,
                &[0.25]
            )
            .is_err()
        );

        // Fill remaining entries without touching the already-filled entry.
        let filled_one_before =
            std::fs::read(root.path().join(&names[1]).join("table.dat")).expect("filled bytes");
        let remaining: Vec<String> = names.iter().filter(|n| **n != names[1]).cloned().collect();
        let plan_rest = AwCatalog::plan_fill_cf_cache(root.path(), &remaining, false, true, false)
            .expect("plan rest");
        assert_eq!(plan_rest.len(), 3);
        AwCatalog::fill_cf_cache(&plan_rest, Some(&req.surface), 2).expect("fill rest");
        assert_eq!(
            std::fs::read(root.path().join(&names[1]).join("table.dat")).expect("preserved"),
            filled_one_before
        );

        // Now reload succeeds cleanly!
        let valid = AwCatalog::validate_cf_cache(
            root.path(),
            indexing.clone(),
            &geometry,
            &routing,
            1 << 20,
            &[0.25],
        )
        .expect("valid complete cache");
        assert_eq!(valid.cell_count, 4);
        assert_eq!(valid.pa_count, 1);
        assert_eq!(valid.frequency_count, 1);
        assert_eq!(valid.w_count, 2);
        assert_eq!(valid.mueller_count, 2);

        // Reject incompatible geometry and corrupt pixel table cleanly.
        let wrong_geom = GridGeometry::new(
            ImageExtent {
                shape: [128, 128],
                increment_rad: [-sky_cell, sky_cell],
                reference_pixel: [64, 64],
            },
            GridPadding::None,
        )
        .expect("wrong geom");
        assert!(
            AwCatalog::validate_cf_cache(
                root.path(),
                indexing.clone(),
                &wrong_geom,
                &routing,
                1 << 20,
                &[0.25]
            )
            .is_err()
        );

        let mut corrupt = PagedImage::<Complex32>::open(root.path().join(&names[0])).expect("open");
        let mut arr = corrupt.get().expect("pixels");
        arr[[0, 0, 0, 0]] = Complex32::new(f32::NAN, 0.0);
        corrupt.put_slice(&arr, &[0, 0, 0, 0]).expect("put nan");
        corrupt.save().expect("save nan");
        assert!(
            AwCatalog::validate_cf_cache(
                root.path(),
                indexing,
                &geometry,
                &routing,
                1 << 20,
                &[0.25]
            )
            .is_err()
        );
    }

    #[test]
    fn fill_plan_rejects_invalid_and_corrupt_entries_without_writing() {
        let root = tempfile::tempdir().expect("tempdir");
        let sky_cell = 10.0_f64.to_radians() / 3600.0;
        let req = test_request(sky_cell, 64, 4);
        let coords = sky_coords(sky_cell, 1.4e9);
        let spec = DryGridSpec {
            uvgrid_shape: [64, 64, 1, 1],
            uvgrid_coordinates: &coords,
            request: &req,
            telescope: "EVLA",
            band_names: &[],
        };
        let names = AwCatalog::write_dry_grid_cache(root.path(), &spec).expect("dry grid");
        assert!(AwCatalog::plan_fill_cf_cache(root.path(), &names, false, false, false).is_err());
        assert!(
            AwCatalog::plan_fill_cf_cache(root.path(), &[String::new()], true, false, false)
                .is_err()
        );
        assert!(
            AwCatalog::plan_fill_cf_cache(
                root.path(),
                &["../escape.im".into()],
                true,
                false,
                false
            )
            .is_err()
        );
        assert!(
            AwCatalog::plan_fill_cf_cache(
                root.path(),
                &["WTCFS_0_0_CF_0_0_0.im".into()],
                true,
                false,
                false
            )
            .is_err()
        );

        // Remove WT partner of names[1] and verify mixed list [names[0], names[1]] fails before writing names[0].
        std::fs::remove_dir_all(root.path().join(format!("WT{}", names[1]))).expect("rm wt");
        assert!(
            AwCatalog::plan_fill_cf_cache(
                root.path(),
                &[names[0].clone(), names[1].clone()],
                false,
                true,
                false
            )
            .is_err()
        );
        // names[0] must remain blank [2, 2, 1, 1].
        let untouched =
            PagedImage::<Complex32>::open(root.path().join(&names[0])).expect("still blank");
        assert_eq!(untouched.shape(), &[2, 2, 1, 1]);
    }
}
