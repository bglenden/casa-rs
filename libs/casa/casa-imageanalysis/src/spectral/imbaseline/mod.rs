// SPDX-License-Identifier: LGPL-3.0-or-later
//! Spectral baseline fitting and subtraction for image cubes (`imbaseline`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use casa_coordinates::CoordinateType;
use casa_core::quanta::Quantity;
use casa_core::{ArrayD, Complex32, RecordValue};
use casa_fft::RealFft2;
use casa_images::{ImageError, PagedImage};
use casa_lattices::TiledShape;
use casa_numerics::LeastSquaresDesign;
use casa_numerics::baseline::basis::{
    FftThreshold, PolynomialFamily, WaveSelection, interpolate_masked_spectrum, merge_fft_waves,
    quantile_spline_boundaries, resolve_base_waves, select_fft_peaks_from_amplitudes,
    sinusoid_basis_matrix, sinusoid_terms, spline_piece_coefficients, truncated_power_basis_matrix,
};
use casa_numerics::baseline::clipped_fit::{
    ClippedFitResult, LinearBasisModel, PolynomialBaselineModel, PreparedPolynomialCache,
};
use casa_numerics::baseline::line_finder::MadLineFinder;

use crate::analysis::imsubimage::{GaussianConvolutionOptions, SepConvolutionOptions};
use crate::analysis::parse_image_channel_selection;
use crate::spatial::common::tool_error;
use crate::tool::beams::image_info;
use crate::tool::ops_transform::{
    ConvolveKernelInput, convolve_2d_gaussian, convolve_image, sepconvolve_image,
};
use crate::tool::{AttachedImage, ImageHandle};

use super::blparam::{
    BaselineCsvRecord, SpectrumBasisSpec, VariableBaselineTable, mask_ranges, write_bloutput_csv,
};
use super::sp_smoothing::{SpectralConvolver, SpectralKernel};

/// Parameters for the CASA `imbaseline` task.
#[derive(Debug, Clone)]
pub struct ImbaselineRequest {
    /// Input spectral line image path.
    pub imagename: PathBuf,
    /// Output continuum-subtracted image (`""` -> `<basename(imagename)>_bs`).
    pub linefile: PathBuf,
    /// Write continuum-only image (`<basename(imagename)>.cont`).
    pub output_cont: bool,
    /// Optional CSV file for best-fit baseline parameters (`""` omits).
    pub bloutput: String,
    /// Additional channel mask mode (`"list"` or `"auto"`).
    pub maskmode: String,
    /// Channels included in fitting when `maskmode == "list"`.
    pub chans: String,
    /// S/N threshold for MAD linefinder (`maskmode == "auto"`).
    pub thresh: f64,
    /// Channel averaging limit for MAD linefinder.
    pub avg_limit: i64,
    /// Minimum channel width for MAD linefinder.
    pub minwidth: i64,
    /// Edge channels to exclude at start and end of spectrum.
    pub edge: Vec<i64>,
    /// Baseline function (`"poly"`, `"chebyshev"`, `"cspline"`, `"sinusoid"`, `"variable"`).
    pub blfunc: String,
    /// Polynomial degree (`blfunc == "poly"` or `"chebyshev"`).
    pub order: i64,
    /// Number of cubic spline pieces (`blfunc == "cspline"`).
    pub npiece: i64,
    /// Automatically detect sinusoidal wavenumbers via FFT.
    pub applyfft: bool,
    /// FFT wavenumber peak threshold (numeric sigma or string like `"3sigma"`, `"top5"`).
    pub fftthresh: String,
    /// Additional wavenumbers to include (`blfunc == "sinusoid"`).
    pub addwn: Vec<i64>,
    /// Wavenumbers to exclude (`blfunc == "sinusoid"`).
    pub rejwn: Vec<i64>,
    /// Parameter file path for `blfunc == "variable"`.
    pub blparam: String,
    /// Maximum sigma-clipping iterations.
    pub clipniter: i64,
    /// Clipping threshold in sigma.
    pub clipthresh: f64,
    /// Direction smoothing kernel (`"none"`, `"gaussian"`, `"boxcar"`, `"image"`).
    pub dirkernel: String,
    /// Major axis width for `dirkernel == "gaussian"` or `"boxcar"`.
    pub major: String,
    /// Minor axis width for `dirkernel == "gaussian"` or `"boxcar"`.
    pub minor: String,
    /// Position angle for `dirkernel == "gaussian"`.
    pub pa: String,
    /// Kernel image path for `dirkernel == "image"`.
    pub kimage: String,
    /// Kernel scaling for `dirkernel == "image"`.
    pub scale: f64,
    /// Spectral smoothing kernel (`"none"`, `"gaussian"`, `"boxcar"`).
    pub spkernel: String,
    /// Spectral smoothing kernel width in channels.
    pub kwidth: i64,
}

impl Default for ImbaselineRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            linefile: PathBuf::new(),
            output_cont: false,
            bloutput: String::new(),
            maskmode: "list".into(),
            chans: String::new(),
            thresh: 5.0,
            avg_limit: 4,
            minwidth: 4,
            edge: vec![0, 0],
            blfunc: "poly".into(),
            order: 5,
            npiece: 3,
            applyfft: true,
            fftthresh: "3.0".into(),
            addwn: vec![0],
            rejwn: Vec::new(),
            blparam: String::new(),
            clipniter: 0,
            clipthresh: 3.0,
            dirkernel: "none".into(),
            major: String::new(),
            minor: String::new(),
            pa: String::new(),
            kimage: String::new(),
            scale: -1.0,
            spkernel: "none".into(),
            kwidth: 5,
        }
    }
}

/// Summary returned by [`imbaseline`].
#[derive(Debug, Clone)]
pub struct ImbaselineOutcome {
    /// Continuum-subtracted output image path.
    pub linefile: PathBuf,
    /// Continuum output image path, if `output_cont == true`.
    pub contfile: Option<PathBuf>,
    /// CSV diagnostic file path, if `bloutput` was non-empty.
    pub bloutput: Option<PathBuf>,
    /// Number of spectra processed.
    pub spectra: usize,
    /// Number of spectra successfully fitted.
    pub fitted: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirKernel {
    None,
    Gaussian,
    Boxcar,
    Image,
}

impl DirKernel {
    fn parse(name: &str) -> Result<Self, ImageError> {
        match name.trim().to_ascii_lowercase().as_str() {
            "" | "none" => Ok(Self::None),
            "gaussian" => Ok(Self::Gaussian),
            "boxcar" => Ok(Self::Boxcar),
            "image" => Ok(Self::Image),
            _ => Err(ImageError::CasaSelection(format!(
                "Unsupported direction smoothing kernel, {name}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaskMode {
    List,
    Auto,
}

impl MaskMode {
    fn parse(name: &str) -> Result<Self, ImageError> {
        match name.trim().to_ascii_lowercase().as_str() {
            "" | "list" => Ok(Self::List),
            "auto" => Ok(Self::Auto),
            _ => Err(ImageError::CasaSelection(format!(
                "Unsupported maskmode, {name}"
            ))),
        }
    }
}

enum FixedBasisConfig {
    Polynomial(PolynomialFamily, usize),
    CubicSpline(usize),
    Sinusoid {
        include: WaveSelection,
        exclude: WaveSelection,
        fft: Option<FftThreshold>,
        static_waves: Option<(Vec<usize>, Vec<f64>)>,
    },
}

enum FitPlan {
    Fixed {
        basis: FixedBasisConfig,
        clip_sigma: f64,
        max_fits: usize,
        line_finder: Option<MadLineFinder>,
    },
    Variable {
        table: VariableBaselineTable,
    },
}

struct ImageAxesLayout {
    shape: Vec<usize>,
    dir_axes: [usize; 2],
    spec_axis: usize,
    pol_axis: Option<usize>,
    nx: usize,
    ny: usize,
    nchan: usize,
    npol: usize,
}

impl ImageAxesLayout {
    fn from_attached(attached: &AttachedImage) -> Result<Self, ImageError> {
        let handle = attached.lock();
        let shape = handle.shape().to_vec();
        if shape.len() < 3 {
            return Err(ImageError::CasaSelection(format!(
                "invalid value: im_shape {shape:?}"
            )));
        }
        let coords = handle.coordinates();
        let dir_axes: Vec<usize> = coords
            .find_coordinate(CoordinateType::Direction)
            .and_then(|idx| coords.coordinate_pixel_axes(idx))
            .map(|axes| axes.into_iter().flatten().collect())
            .unwrap_or_default();
        if dir_axes.len() != 2 {
            return Err(ImageError::CasaSelection(format!(
                "invalid value: axis_dir {dir_axes:?}"
            )));
        }
        let spec_axis = coords
            .find_coordinate(CoordinateType::Spectral)
            .and_then(|idx| coords.coordinate_pixel_axes(idx))
            .and_then(|axes| axes.into_iter().flatten().next())
            .ok_or_else(|| {
                ImageError::CasaSelection("invalid value: spectral axis missing".into())
            })?;
        let pol_axis = coords
            .find_coordinate(CoordinateType::Stokes)
            .and_then(|idx| coords.coordinate_pixel_axes(idx))
            .and_then(|axes| axes.into_iter().flatten().next());
        if !matches!(spec_axis, 2 | 3)
            || pol_axis.is_some_and(|ax| !matches!(ax, 2 | 3) || ax == spec_axis)
        {
            return Err(ImageError::CasaSelection(format!(
                "invalid value: sp:{spec_axis} or pol:{pol_axis:?}"
            )));
        }
        let nchan = shape[spec_axis];
        if nchan < 10 {
            return Err(ImageError::CasaSelection(format!(
                "nchan {nchan} is too few to perform baseline subtraction"
            )));
        }
        let nx = shape[dir_axes[0]];
        let ny = shape[dir_axes[1]];
        let npol = pol_axis.map_or(1, |ax| shape[ax]);
        Ok(Self {
            shape,
            dir_axes: [dir_axes[0], dir_axes[1]],
            spec_axis,
            pol_axis,
            nx,
            ny,
            nchan,
            npol,
        })
    }
}

/// Subtract spectral baselines across an image cube (`imbaseline`).
///
/// # Errors
/// Returns an error if arguments are invalid, image geometry is unsupported,
/// smoothing fails, or image I/O fails.
pub fn imbaseline(request: &ImbaselineRequest) -> Result<ImbaselineOutcome, ImageError> {
    if request.imagename.as_os_str().is_empty() || !request.imagename.exists() {
        return Err(ImageError::CasaSelection(format!(
            "Error: file {} is not found.",
            request.imagename.display()
        )));
    }
    let dir_kernel = DirKernel::parse(&request.dirkernel)?;
    let sp_kernel = SpectralKernel::parse(&request.spkernel)?;
    validate_dir_kernel_inputs(dir_kernel, request)?;

    let linefile = resolve_linefile_path(&request.imagename, &request.linefile);
    let contfile = request
        .output_cont
        .then(|| resolve_contfile_path(&request.imagename));
    let bloutput_path =
        (!request.bloutput.trim().is_empty()).then(|| PathBuf::from(request.bloutput.trim()));

    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let layout = ImageAxesLayout::from_attached(&attached)?;
    let plan = build_fit_plan(request, layout.nchan)?;

    let (mut input_data, input_mask, coord_record, info_record, units, misc_info, history, coords) =
        read_float_cube(&attached)?;

    let (working_data, working_mask) = if dir_kernel != DirKernel::None {
        let dir_smoothed = apply_dir_smoothing(&attached, dir_kernel, request)?;
        read_float_array_and_mask(&dir_smoothed)?
    } else {
        (input_data.clone(), input_mask.clone())
    };
    drop(attached);

    let mut spectra = FlatSpectra::extract(&layout, &working_data, &working_mask);
    drop(working_data);
    drop(working_mask);

    if sp_kernel != SpectralKernel::None {
        apply_spectral_smoothing_flat(&mut spectra, sp_kernel, request.kwidth)?;
    }

    let sp_edge_mask = spectral_edge_mask(sp_kernel, request.kwidth, layout.nchan)?;
    let list_channel_mask = match MaskMode::parse(&request.maskmode)? {
        MaskMode::List if !matches!(plan, FitPlan::Variable { .. }) => {
            parse_imbaseline_chans(&request.chans, layout.nchan)?
        }
        _ => vec![true; layout.nchan],
    };
    let mut base_mask = vec![true; layout.nchan];
    for c in 0..layout.nchan {
        base_mask[c] = sp_edge_mask[c] && list_channel_mask[c];
    }

    let poly_model = match &plan {
        FitPlan::Fixed {
            basis: FixedBasisConfig::Polynomial(family, order),
            ..
        } => Some(
            PolynomialBaselineModel::new(*family, *order, layout.nchan).ok_or_else(|| {
                ImageError::CasaSelection(PolynomialBaselineModel::INVALID_ARGUMENT.into())
            })?,
        ),
        _ => None,
    };

    let fitted = fit_cube_parallel(
        &spectra,
        &base_mask,
        &plan,
        poly_model.as_ref(),
        bloutput_path.is_some(),
    )?;
    let (baselines, fitted_flags, csv_records, fitted_count) =
        (fitted.baselines, fitted.fitted, fitted.csv, fitted.count);
    drop(spectra);

    let mut cont_data = if contfile.is_some() {
        Some(ArrayD::zeros(input_data.raw_dim()))
    } else {
        None
    };
    apply_baselines_to_cubes(
        &layout,
        &baselines,
        &fitted_flags,
        &mut input_data,
        cont_data.as_mut(),
    );

    write_output_cube(
        &linefile,
        &input_data,
        input_mask.as_ref(),
        &coords,
        &coord_record,
        &info_record,
        &units,
        &misc_info,
        &history,
        Some(request),
    )?;

    if let (Some(cont_path), Some(cont_cube)) = (&contfile, &cont_data) {
        write_output_cube(
            cont_path,
            cont_cube,
            input_mask.as_ref(),
            &coords,
            &coord_record,
            &info_record,
            &units,
            &misc_info,
            &history,
            None,
        )?;
    }

    if let Some(csv_path) = &bloutput_path {
        write_bloutput_csv(csv_path, &csv_records).map_err(ImageError::InvalidMetadata)?;
    }

    Ok(ImbaselineOutcome {
        linefile,
        contfile,
        bloutput: bloutput_path,
        spectra: layout.nx * layout.ny * layout.npol,
        fitted: fitted_count,
    })
}

fn validate_dir_kernel_inputs(
    kernel: DirKernel,
    request: &ImbaselineRequest,
) -> Result<(), ImageError> {
    if kernel == DirKernel::Image
        && !request.kimage.trim().is_empty()
        && !Path::new(request.kimage.trim()).exists()
    {
        return Err(ImageError::CasaSelection(format!(
            "Error: file {} is not found.",
            request.kimage
        )));
    }
    if matches!(kernel, DirKernel::Gaussian | DirKernel::Boxcar)
        && (request.major.trim().is_empty() || request.minor.trim().is_empty())
    {
        return Err(ImageError::CasaSelection(
            "Both major and minor must be specified.".into(),
        ));
    }
    Ok(())
}

fn resolve_linefile_path(imagename: &Path, linefile: &Path) -> PathBuf {
    if !linefile.as_os_str().is_empty() {
        return linefile.to_path_buf();
    }
    let trimmed = imagename.to_string_lossy().trim_end_matches('/').to_owned();
    let base = Path::new(&trimmed)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("image");
    PathBuf::from(format!("{base}_bs"))
}

fn resolve_contfile_path(imagename: &Path) -> PathBuf {
    let trimmed = imagename.to_string_lossy().trim_end_matches('/').to_owned();
    let base = Path::new(&trimmed)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("image");
    PathBuf::from(format!("{base}.cont"))
}

fn build_fit_plan(request: &ImbaselineRequest, nchan: usize) -> Result<FitPlan, ImageError> {
    let maskmode = MaskMode::parse(&request.maskmode)?;
    let blfunc = request.blfunc.trim().to_ascii_lowercase();
    if blfunc == "variable" {
        let param_path = Path::new(request.blparam.trim());
        if request.blparam.trim().is_empty() || !param_path.exists() {
            return Err(ImageError::CasaSelection(format!(
                "input file {} does not exists",
                request.blparam
            )));
        }
        let table = VariableBaselineTable::open(param_path).map_err(ImageError::CasaSelection)?;
        table
            .validate_contexts(nchan)
            .map_err(ImageError::CasaSelection)?;
        return Ok(FitPlan::Variable { table });
    }

    if request.clipniter < 0 {
        return Err(ImageError::CasaSelection(
            "clipniter must be non-negative".into(),
        ));
    }
    if !request.clipthresh.is_finite() || request.clipthresh <= 0.0 {
        return Err(ImageError::CasaSelection(
            "clipthresh must be positive".into(),
        ));
    }
    let clip_sigma = request.clipthresh;
    let max_fits = usize::try_from(request.clipniter)
        .map_err(|_| ImageError::CasaSelection("Invalid clipniter".into()))?
        .saturating_add(1);

    let line_finder = match maskmode {
        MaskMode::List => None,
        MaskMode::Auto => Some(
            MadLineFinder::new(
                request.thresh,
                request.avg_limit,
                request.minwidth,
                &request.edge,
            )
            .map_err(ImageError::CasaSelection)?,
        ),
    };

    let basis = match blfunc.as_str() {
        "poly" => {
            let order = usize::try_from(request.order)
                .map_err(|_| ImageError::CasaSelection("order must be non-negative".into()))?;
            FixedBasisConfig::Polynomial(PolynomialFamily::Monomial, order)
        }
        "chebyshev" => {
            let order = usize::try_from(request.order)
                .map_err(|_| ImageError::CasaSelection("order must be non-negative".into()))?;
            FixedBasisConfig::Polynomial(PolynomialFamily::Chebyshev, order)
        }
        "cspline" => {
            let pieces = usize::try_from(request.npiece)
                .ok()
                .filter(|&p| p > 0)
                .ok_or_else(|| ImageError::CasaSelection("npiece must be positive.".into()))?;
            if pieces + 3 > nchan {
                return Err(ImageError::CasaSelection(
                    "sakura_CreateLSQFitContextFloat() failed -- InvalidArgument".into(),
                ));
            }
            FixedBasisConfig::CubicSpline(pieces)
        }
        "sinusoid" => {
            let include = WaveSelection::explicit(request.addwn.iter().copied())
                .map_err(ImageError::CasaSelection)?;
            let exclude = WaveSelection::explicit(request.rejwn.iter().copied())
                .map_err(ImageError::CasaSelection)?;
            let fft = if request.applyfft {
                let text = if request.fftthresh.trim().is_empty() {
                    "3.0"
                } else {
                    request.fftthresh.trim()
                };
                FftThreshold::validate(text).map_err(ImageError::CasaSelection)?;
                Some(
                    FftThreshold::from_tool(text)
                        .map_err(|e| ImageError::CasaSelection(e.into()))?,
                )
            } else {
                None
            };
            let static_waves = if fft.is_none() {
                let (waves, _, _) = resolve_base_waves(&include, &exclude, nchan, false)
                    .map_err(ImageError::CasaSelection)?;
                let basis = sinusoid_basis_matrix(nchan, &waves);
                Some((waves, basis))
            } else {
                None
            };
            FixedBasisConfig::Sinusoid {
                include,
                exclude,
                fft,
                static_waves,
            }
        }
        _ => {
            return Err(ImageError::CasaSelection(format!(
                "Unsupported blfunc, {}",
                request.blfunc
            )));
        }
    };

    Ok(FitPlan::Fixed {
        basis,
        clip_sigma,
        max_fits,
        line_finder,
    })
}

fn spectral_edge_mask(
    sp_kernel: SpectralKernel,
    kwidth: i64,
    nchan: usize,
) -> Result<Vec<bool>, ImageError> {
    let mut mask = vec![true; nchan];
    if sp_kernel != SpectralKernel::None {
        if kwidth <= 0 {
            return Err(ImageError::CasaSelection(
                "Zero or negative kernel width is not allowed.".into(),
            ));
        }
        let half = (kwidth as usize) / 2;
        if half * 2 >= nchan {
            return Err(ImageError::CasaSelection(
                "Spectral smoothing width exceeds image channel count".into(),
            ));
        }
        mask[..half].fill(false);
        mask[nchan - half..].fill(false);
    }
    Ok(mask)
}

fn parse_imbaseline_chans(text: &str, nchan: usize) -> Result<Vec<bool>, ImageError> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "0" {
        return Ok(vec![true; nchan]);
    }
    let chan_part = if let Some((spw, rest)) = trimmed.split_once(':') {
        let spw = spw.trim();
        if spw != "0" && spw != "*" {
            return Err(ImageError::CasaSelection(format!(
                "Unsupported SPW selector {trimmed:?} for image baseline"
            )));
        }
        rest.trim()
    } else {
        trimmed
    };
    if chan_part.is_empty() || chan_part == "*" {
        return Ok(vec![true; nchan]);
    }
    let selected = parse_image_channel_selection(chan_part, nchan)?;
    let mut mask = vec![false; nchan];
    for ch in selected {
        if let Some(slot) = mask.get_mut(ch) {
            *slot = true;
        }
    }
    Ok(mask)
}

fn apply_dir_smoothing(
    attached: &AttachedImage,
    kernel: DirKernel,
    request: &ImbaselineRequest,
) -> Result<AttachedImage, ImageError> {
    match kernel {
        DirKernel::None => unreachable!(),
        DirKernel::Gaussian => {
            let major = parse_quantity_or_default(&request.major, "arcsec")?;
            let minor = parse_quantity_or_default(&request.minor, "arcsec")?;
            let pa = if request.pa.trim().is_empty() {
                parse_quantity_or_default("0deg", "deg")?
            } else {
                parse_quantity_or_default(&request.pa, "deg")?
            };
            let opts = GaussianConvolutionOptions {
                axes: vec![0, 1],
                widths: [major, minor, pa],
                scale: -1.0,
                target_resolution: false,
            };
            convolve_2d_gaussian(
                attached,
                "",
                None,
                "",
                opts,
                -1.0,
                true,
                false,
                None,
                &|_| false,
            )
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))
        }
        DirKernel::Boxcar => {
            let major = parse_quantity_or_default(&request.major, "arcsec")?;
            let minor = parse_quantity_or_default(&request.minor, "arcsec")?;
            let opts = SepConvolutionOptions {
                axes: &[0, 1],
                types: &["box".into(), "box".into()],
                widths: &[minor, major],
                scale: -1.0,
                region: None,
                mask: None,
                stretch: false,
                destination: None,
            };
            sepconvolve_image(attached, "", true, opts, None, &|_| false)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))
        }
        DirKernel::Image => {
            let kpath = PathBuf::from(request.kimage.trim());
            convolve_image(
                attached,
                "",
                &ConvolveKernelInput::ImagePath(kpath),
                request.scale,
                None,
                "",
                true,
                false,
                None,
                &|_| false,
            )
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))
        }
    }
}

fn parse_quantity_or_default(text: &str, default_unit: &str) -> Result<Quantity, ImageError> {
    let trimmed = text.trim();
    if let Ok(value) = trimmed.parse::<f64>() {
        return Quantity::new(value, default_unit)
            .map_err(|e| ImageError::CasaSelection(e.to_string()));
    }
    Quantity::read(trimmed).map_err(|e| ImageError::CasaSelection(e.to_string()))
}

struct FlatSpectra {
    values: Vec<f32>,
    valid: Vec<bool>,
    nchan: usize,
    total: usize,
}

impl FlatSpectra {
    fn extract(layout: &ImageAxesLayout, data: &ArrayD<f32>, mask: &Option<ArrayD<bool>>) -> Self {
        let nchan = layout.nchan;
        let total = layout.nx * layout.ny * layout.npol;
        let mut values = vec![0.0_f32; total * nchan];
        let mut valid = vec![false; total * nchan];
        let mut idx = vec![0_usize; layout.shape.len()];
        let mut pos = 0;
        for ix in 0..layout.nx {
            idx[layout.dir_axes[0]] = ix;
            for iy in 0..layout.ny {
                idx[layout.dir_axes[1]] = iy;
                for ip in 0..layout.npol {
                    if let Some(pol_ax) = layout.pol_axis {
                        idx[pol_ax] = ip;
                    }
                    let base = pos * nchan;
                    for c in 0..nchan {
                        idx[layout.spec_axis] = c;
                        let v = data[idx.as_slice()];
                        values[base + c] = v;
                        valid[base + c] =
                            mask.as_ref().is_none_or(|m| m[idx.as_slice()]) && v.is_finite();
                    }
                    pos += 1;
                }
            }
        }
        Self {
            values,
            valid,
            nchan,
            total,
        }
    }
}

fn apply_spectral_smoothing_flat(
    spectra: &mut FlatSpectra,
    kernel: SpectralKernel,
    width: i64,
) -> Result<(), ImageError> {
    let nchan = spectra.nchan;
    let total = spectra.total;
    if total == 0 {
        return Ok(());
    }
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .min(total);
    let specs_per_worker = total.div_ceil(workers).max(1);
    let elem_chunk = specs_per_worker * nchan;
    let valid = &spectra.valid;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (val_chunk, mask_chunk) in spectra
            .values
            .chunks_mut(elem_chunk)
            .zip(valid.chunks(elem_chunk))
        {
            handles.push(scope.spawn(move || -> Result<(), ImageError> {
                let mut convolver = SpectralConvolver::new(kernel, width, nchan)?;
                let mut out = vec![0.0_f32; nchan];
                for (vals, msk) in val_chunk
                    .chunks_exact_mut(nchan)
                    .zip(mask_chunk.chunks_exact(nchan))
                {
                    convolver.apply_into(vals, msk, &mut out)?;
                    vals.copy_from_slice(&out);
                }
                Ok(())
            }));
        }
        for handle in handles {
            handle.join().expect("spectral smooth worker")?;
        }
        Ok::<(), ImageError>(())
    })
}

fn apply_baselines_to_cubes(
    layout: &ImageAxesLayout,
    baselines: &[f32],
    fitted: &[bool],
    line_data: &mut ArrayD<f32>,
    mut cont_data: Option<&mut ArrayD<f32>>,
) {
    let nchan = layout.nchan;
    let mut idx = vec![0_usize; layout.shape.len()];
    let mut pos = 0;
    for ix in 0..layout.nx {
        idx[layout.dir_axes[0]] = ix;
        for iy in 0..layout.ny {
            idx[layout.dir_axes[1]] = iy;
            for ip in 0..layout.npol {
                if let Some(pol_ax) = layout.pol_axis {
                    idx[pol_ax] = ip;
                }
                if fitted[pos] {
                    let base = pos * nchan;
                    for c in 0..nchan {
                        idx[layout.spec_axis] = c;
                        let b = baselines[base + c];
                        line_data[idx.as_slice()] -= b;
                        if let Some(cont) = cont_data.as_deref_mut() {
                            cont[idx.as_slice()] = b;
                        }
                    }
                }
                pos += 1;
            }
        }
    }
}

struct CachedCspline {
    boundaries: Vec<usize>,
    knots: Vec<f64>,
    basis: Vec<f64>,
    design: Option<LeastSquaresDesign>,
}

struct CachedSinusoid {
    basis: Vec<f64>,
    design: Option<LeastSquaresDesign>,
}

#[derive(Default)]
struct WorkerCaches {
    poly: PreparedPolynomialCache,
    fft_plan: Option<RealFft2<f32>>,
    fft_storage: Vec<Complex32>,
    fft_amplitudes: Vec<f32>,
    cspline: HashMap<(usize, Vec<bool>), CachedCspline>,
    sinusoid: HashMap<(Vec<usize>, Vec<bool>), CachedSinusoid>,
}

struct FittedCube {
    baselines: Vec<f32>,
    fitted: Vec<bool>,
    csv: Vec<BaselineCsvRecord>,
    count: usize,
}

fn fit_cube_parallel(
    spectra: &FlatSpectra,
    base_mask: &[bool],
    plan: &FitPlan,
    poly_model: Option<&PolynomialBaselineModel>,
    collect_csv: bool,
) -> Result<FittedCube, ImageError> {
    let total = spectra.total;
    let nchan = spectra.nchan;
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .min(total.max(1));
    let specs_per_worker = total.div_ceil(workers).max(1);
    let elem_chunk = specs_per_worker * nchan;
    let base_time = 4_290_000_000.0_f64;

    let mut baselines = vec![0.0_f32; total * nchan];
    let mut fitted_flags = vec![false; total];
    let mut csv_chunks: Vec<Vec<BaselineCsvRecord>> = vec![Vec::new(); workers];
    let mut fitted_total = 0usize;

    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (worker_idx, (((val_chunk, mask_chunk), out_chunk), fit_chunk)) in spectra
            .values
            .chunks(elem_chunk)
            .zip(spectra.valid.chunks(elem_chunk))
            .zip(baselines.chunks_mut(elem_chunk))
            .zip(fitted_flags.chunks_mut(specs_per_worker))
            .enumerate()
        {
            let row_offset = worker_idx * specs_per_worker;
            handles.push(scope.spawn(
                move || -> Result<(usize, Vec<BaselineCsvRecord>), ImageError> {
                    let mut caches = WorkerCaches::default();
                    let mut fitted = 0usize;
                    let mut rows = Vec::new();
                    let mut mask = vec![false; nchan];
                    for (local_idx, (((values, valid), out_slot), fit_flag)) in val_chunk
                        .chunks_exact(nchan)
                        .zip(mask_chunk.chunks_exact(nchan))
                        .zip(out_chunk.chunks_exact_mut(nchan))
                        .zip(fit_chunk.iter_mut())
                        .enumerate()
                    {
                        let global_row = row_offset + local_idx;
                        if !valid.iter().any(|&v| v) {
                            continue;
                        }
                        for ((m, &v), &b) in mask.iter_mut().zip(valid).zip(base_mask) {
                            *m = v && b;
                        }
                        let fit_out = fit_one_spectrum(
                            global_row,
                            values,
                            &mut mask,
                            plan,
                            poly_model,
                            &mut caches,
                        )?;
                        if let Some((fit, basis_spec, initial_mask)) = fit_out {
                            fitted += 1;
                            *fit_flag = true;
                            out_slot.copy_from_slice(&fit.baseline);
                            if collect_csv {
                                let clipped = initial_mask
                                    .iter()
                                    .zip(&fit.included)
                                    .filter(|(a, b)| **a && !**b)
                                    .count();
                                rows.push(BaselineCsvRecord {
                                    row: global_row,
                                    time: base_time + (global_row as f64) * 30.0,
                                    mask_ranges: mask_ranges(&fit.included),
                                    basis: basis_spec,
                                    coefficients: fit.coefficients,
                                    rms: fit.rms,
                                    clipped,
                                });
                            }
                        }
                    }
                    Ok((fitted, rows))
                },
            ));
        }
        let mut collected = Vec::with_capacity(handles.len());
        for handle in handles {
            collected.push(handle.join().expect("imbaseline worker")?);
        }
        Ok::<_, ImageError>(collected)
    })?;

    for (idx, (count, rows)) in results.into_iter().enumerate() {
        fitted_total += count;
        csv_chunks[idx] = rows;
    }

    let csv_records = csv_chunks.into_iter().flatten().collect();
    Ok(FittedCube {
        baselines,
        fitted: fitted_flags,
        csv: csv_records,
        count: fitted_total,
    })
}

type FittedSpectrum = (ClippedFitResult, SpectrumBasisSpec, Vec<bool>);

fn fit_one_spectrum(
    row_index: usize,
    values: &[f32],
    mask: &mut [bool],
    plan: &FitPlan,
    poly_model: Option<&PolynomialBaselineModel>,
    caches: &mut WorkerCaches,
) -> Result<Option<FittedSpectrum>, ImageError> {
    let nchan = values.len();
    match plan {
        FitPlan::Fixed {
            basis,
            clip_sigma,
            max_fits,
            line_finder,
        } => {
            if let Some(finder) = line_finder {
                finder
                    .exclude_lines(values, mask)
                    .map_err(ImageError::CasaSelection)?;
            }
            let initial_mask = mask.to_vec();
            fit_with_basis(
                values,
                &initial_mask,
                basis,
                poly_model,
                *clip_sigma,
                *max_fits,
                caches,
            )
            .map(|opt| opt.map(|(fit, spec)| (fit, spec, initial_mask)))
        }
        FitPlan::Variable { table } => {
            let Some(entry) = table.get(row_index, 0) else {
                return Ok(None);
            };
            if !entry.mask.is_empty() {
                let entry_mask = parse_imbaseline_chans(&entry.mask, nchan)?;
                for (m, e) in mask.iter_mut().zip(entry_mask) {
                    *m &= e;
                }
            }
            if let Some(finder) = &entry.line_finder {
                finder
                    .exclude_lines(values, mask)
                    .map_err(ImageError::CasaSelection)?;
            }
            if !mask.iter().any(|&ok| ok) {
                return Ok(None);
            }
            let initial_mask = mask.to_vec();
            let fit = match &entry.basis {
                SpectrumBasisSpec::Polynomial { family, order } => {
                    let model =
                        PolynomialBaselineModel::new(*family, *order, nchan).ok_or_else(|| {
                            ImageError::CasaSelection(
                                PolynomialBaselineModel::INVALID_ARGUMENT.into(),
                            )
                        })?;
                    model
                        .fit(
                            values,
                            &initial_mask,
                            entry.clip_sigma,
                            entry.max_fits,
                            Some(&mut caches.poly),
                        )
                        .map_err(ImageError::CasaSelection)?
                }
                SpectrumBasisSpec::CubicSpline { pieces } => fit_cubic_spline(
                    values,
                    &initial_mask,
                    *pieces,
                    entry.clip_sigma,
                    entry.max_fits,
                    &mut caches.cspline,
                )?,
                SpectrumBasisSpec::Sinusoid { waves } => fit_sinusoid_with_waves(
                    values,
                    &initial_mask,
                    waves,
                    None,
                    entry.clip_sigma,
                    entry.max_fits,
                    &mut caches.sinusoid,
                )?,
            };
            Ok(fit.map(|res| (res, entry.basis.clone(), initial_mask)))
        }
    }
}

fn fit_with_basis(
    values: &[f32],
    mask: &[bool],
    basis: &FixedBasisConfig,
    poly_model: Option<&PolynomialBaselineModel>,
    clip_sigma: f64,
    max_fits: usize,
    caches: &mut WorkerCaches,
) -> Result<Option<(ClippedFitResult, SpectrumBasisSpec)>, ImageError> {
    match basis {
        FixedBasisConfig::Polynomial(family, order) => {
            let model = poly_model.expect("precomputed polynomial model");
            let fit = model
                .fit(values, mask, clip_sigma, max_fits, Some(&mut caches.poly))
                .map_err(ImageError::CasaSelection)?;
            Ok(fit.map(|res| {
                (
                    res,
                    SpectrumBasisSpec::Polynomial {
                        family: *family,
                        order: *order,
                    },
                )
            }))
        }
        FixedBasisConfig::CubicSpline(pieces) => {
            let fit = fit_cubic_spline(
                values,
                mask,
                *pieces,
                clip_sigma,
                max_fits,
                &mut caches.cspline,
            )?;
            Ok(fit.map(|res| (res, SpectrumBasisSpec::CubicSpline { pieces: *pieces })))
        }
        FixedBasisConfig::Sinusoid {
            include,
            exclude,
            fft,
            static_waves,
        } => {
            let nchan = values.len();
            if let Some((waves, matrix)) = static_waves {
                let fit = fit_sinusoid_with_waves(
                    values,
                    mask,
                    waves,
                    Some(matrix.as_slice()),
                    clip_sigma,
                    max_fits,
                    &mut caches.sinusoid,
                )?;
                return Ok(fit.map(|res| {
                    (
                        res,
                        SpectrumBasisSpec::Sinusoid {
                            waves: waves.clone(),
                        },
                    )
                }));
            }
            let (mut waves, base_max, extended) =
                resolve_base_waves(include, exclude, nchan, fft.is_some())
                    .map_err(ImageError::CasaSelection)?;
            if let Some(threshold) = *fft {
                let maximum = (nchan / 2)
                    .checked_sub(1)
                    .ok_or_else(|| ImageError::CasaSelection("No effective wave number".into()))?;
                let peaks = fft_peaks(values, mask, maximum, threshold, caches)?;
                merge_fft_waves(&mut waves, exclude, &peaks, nchan, base_max, extended)
                    .map_err(ImageError::CasaSelection)?;
            }
            let fit = fit_sinusoid_with_waves(
                values,
                mask,
                &waves,
                None,
                clip_sigma,
                max_fits,
                &mut caches.sinusoid,
            )?;
            Ok(fit.map(|res| (res, SpectrumBasisSpec::Sinusoid { waves })))
        }
    }
}

fn fit_cubic_spline(
    values: &[f32],
    mask: &[bool],
    pieces: usize,
    clip_sigma: f64,
    max_fits: usize,
    cache: &mut HashMap<(usize, Vec<bool>), CachedCspline>,
) -> Result<Option<ClippedFitResult>, ImageError> {
    let nchan = values.len();
    let terms = pieces + 3;
    if mask.iter().filter(|&&ok| ok).count() < terms {
        return Ok(None);
    }
    let scale = (nchan - 1) as f64;
    let key = (pieces, mask.to_vec());
    if !cache.contains_key(&key) {
        if cache.len() >= 64 {
            cache.clear();
        }
        let boundaries = quantile_spline_boundaries(mask, pieces);
        let knots: Vec<f64> = boundaries[1..pieces]
            .iter()
            .map(|&idx| idx as f64 / scale)
            .collect();
        let basis = truncated_power_basis_matrix(nchan, &knots, scale);
        cache.insert(
            key.clone(),
            CachedCspline {
                boundaries,
                knots,
                basis,
                design: None,
            },
        );
    }
    let entry = cache.get_mut(&key).expect("cached cspline entry");
    let model = LinearBasisModel {
        basis_row_major: &entry.basis,
        channels: nchan,
        terms,
        segment_ends: &entry.boundaries[1..],
        failure_message: "sakura_LSQFitCubicSplineFloat() failed -- NG",
    };
    let mut fit = model
        .solve(values, mask, clip_sigma, max_fits, Some(&mut entry.design))
        .map_err(ImageError::CasaSelection)?;
    if let Some(fit) = &mut fit {
        fit.coefficients = spline_piece_coefficients(&fit.coefficients, &entry.knots, scale);
    }
    Ok(fit)
}

fn fit_sinusoid_with_waves(
    values: &[f32],
    mask: &[bool],
    waves: &[usize],
    static_basis: Option<&[f64]>,
    clip_sigma: f64,
    max_fits: usize,
    cache: &mut HashMap<(Vec<usize>, Vec<bool>), CachedSinusoid>,
) -> Result<Option<ClippedFitResult>, ImageError> {
    let nchan = values.len();
    let terms = sinusoid_terms(waves);
    if mask.iter().filter(|&&ok| ok).count() < terms {
        return Ok(None);
    }
    let key = (waves.to_vec(), mask.to_vec());
    if !cache.contains_key(&key) {
        if cache.len() >= 64 {
            cache.clear();
        }
        let basis = if static_basis.is_some() {
            Vec::new()
        } else {
            sinusoid_basis_matrix(nchan, waves)
        };
        cache.insert(
            key.clone(),
            CachedSinusoid {
                basis,
                design: None,
            },
        );
    }
    let entry = cache.get_mut(&key).expect("cached sinusoid entry");
    let basis_slice = static_basis.unwrap_or(&entry.basis);
    let segment = [nchan];
    let model = LinearBasisModel {
        basis_row_major: basis_slice,
        channels: nchan,
        terms,
        segment_ends: &segment,
        failure_message: "sakura_LSQFitSinusoidFloat() failed -- NG",
    };
    model
        .solve(values, mask, clip_sigma, max_fits, Some(&mut entry.design))
        .map_err(ImageError::CasaSelection)
}

fn fft_peaks(
    spectrum: &[f32],
    included: &[bool],
    maximum: usize,
    threshold: FftThreshold,
    caches: &mut WorkerCaches,
) -> Result<Vec<usize>, ImageError> {
    let samples =
        interpolate_masked_spectrum(spectrum, included).map_err(ImageError::CasaSelection)?;
    let nchan = spectrum.len();
    let fft = match &mut caches.fft_plan {
        Some(plan) => plan,
        None => {
            let plan = RealFft2::<f32>::with_threads([1, nchan], 1)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?
                .with_estimated_plan();
            caches.fft_plan.insert(plan)
        }
    };
    let storage_len = fft.storage_len();
    caches
        .fft_storage
        .resize(storage_len, Complex32::new(0.0, 0.0));
    caches.fft_storage.fill(Complex32::new(0.0, 0.0));
    for (i, sample) in samples.into_iter().enumerate() {
        if i.is_multiple_of(2) {
            caches.fft_storage[i / 2].re = sample;
        } else {
            caches.fft_storage[i / 2].im = sample;
        }
    }
    fft.forward(&mut caches.fft_storage)
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    let scale = (2.0 / nchan as f64) as f32;
    caches.fft_amplitudes.clear();
    caches
        .fft_amplitudes
        .extend(caches.fft_storage.iter().map(|c| c.norm() * scale));
    Ok(select_fft_peaks_from_amplitudes(
        &caches.fft_amplitudes,
        maximum,
        nchan,
        threshold,
    ))
}

#[allow(clippy::type_complexity)]
fn read_float_cube(
    attached: &AttachedImage,
) -> Result<
    (
        ArrayD<f32>,
        Option<ArrayD<bool>>,
        RecordValue,
        RecordValue,
        String,
        RecordValue,
        Vec<casa_images::ImageHistoryRow>,
        casa_coordinates::CoordinateSystem,
    ),
    ImageError,
> {
    let mut handle = attached.lock();
    attached
        .require_pixel_read_lock(&mut handle)
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    let (data, mask) = match &*handle {
        ImageHandle::Float(storage) => storage
            .with_float_view(|img| {
                let shape = img.shape();
                let data = img.get()?;
                let mask =
                    img.get_mask_slice(&vec![0; shape.len()], shape, &vec![1; shape.len()])?;
                Ok::<_, ImageError>((data, mask))
            })
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?,
        _ => {
            return Err(ImageError::CasaSelection(
                "imbaseline only supports Float-valued images".into(),
            ));
        }
    };
    let coord_rec = handle.coordinate_record();
    let mut info_rec = image_info(&handle)
        .map(|info| info.to_record())
        .unwrap_or_default();
    attached.beam_view().apply_to(&mut info_rec);
    let units = handle.units().to_owned();
    let misc = handle.misc_info();
    let history = handle
        .history_entries()
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    let coords = handle.coordinates().clone();
    Ok((
        data, mask, coord_rec, info_rec, units, misc, history, coords,
    ))
}

fn read_float_array_and_mask(
    attached: &AttachedImage,
) -> Result<(ArrayD<f32>, Option<ArrayD<bool>>), ImageError> {
    let mut handle = attached.lock();
    attached
        .require_pixel_read_lock(&mut handle)
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    match &*handle {
        ImageHandle::Float(storage) => storage
            .with_float_view(|img| {
                let shape = img.shape();
                let data = img.get()?;
                let mask =
                    img.get_mask_slice(&vec![0; shape.len()], shape, &vec![1; shape.len()])?;
                Ok::<_, ImageError>((data, mask))
            })
            .map_err(|e| ImageError::InvalidMetadata(e.to_string())),
        _ => Err(ImageError::CasaSelection(
            "imbaseline only supports Float-valued images".into(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn write_output_cube(
    path: &Path,
    data: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    coords: &casa_coordinates::CoordinateSystem,
    coord_record: &RecordValue,
    info_record: &RecordValue,
    units: &str,
    misc_info: &RecordValue,
    history: &[casa_images::ImageHistoryRow],
    history_req: Option<&ImbaselineRequest>,
) -> Result<(), ImageError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stage_dir = tempfile::tempdir_in(parent).map_err(|e| ImageError::Io(e.to_string()))?;
    let stage_path = stage_dir.path().join("imbaseline_stage.im");
    let shape = data.shape().to_vec();
    let tiled = TiledShape::new(shape.clone(), std::mem::size_of::<f32>())?;
    let mut output = PagedImage::<f32>::create_with_tile_shape_and_cache(
        shape.clone(),
        tiled.tile_shape().to_vec(),
        coords.clone(),
        &stage_path,
        16 * 1024 * 1024,
    )?;
    output.put_slice(data, &vec![0; shape.len()])?;
    if let Some(mask) = mask
        && mask.iter().any(|&ok| !ok)
    {
        output.put_mask("mask0", mask)?;
        output.set_default_mask("mask0")?;
    }
    output.set_units(units)?;
    output.set_misc_info(misc_info.clone())?;
    output.set_image_info_record(info_record.clone())?;
    output.set_coordinate_record(coord_record.clone())?;
    output.append_history_entries(history)?;
    if let Some(req) = history_req {
        let call = format!(
            "imbaseline(imagename={:?}, linefile={:?}, blfunc={:?}, maskmode={:?})",
            req.imagename.display().to_string(),
            path.display().to_string(),
            req.blfunc,
            req.maskmode,
        );
        output.append_history_at("imbaseline", &[call])?;
    }
    output.save()?;
    drop(output);

    if path.exists() {
        let backup = stage_dir.path().join("imbaseline_backup");
        std::fs::rename(path, &backup).map_err(|e| ImageError::Io(e.to_string()))?;
        if let Err(err) = std::fs::rename(&stage_path, path) {
            let _ = std::fs::rename(&backup, path);
            return Err(ImageError::Io(err.to_string()));
        }
        let _ = std::fs::remove_dir_all(&backup);
    } else {
        std::fs::rename(&stage_path, path).map_err(|e| ImageError::Io(e.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
