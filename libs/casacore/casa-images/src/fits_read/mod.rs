// SPDX-License-Identifier: LGPL-3.0-or-later
//! A primary-HDU FITS image read as `importfits` reads it: its header, the
//! coordinate system casa-coordinates makes of it, its image info and its
//! pixels.

use std::path::Path;

use casa_coordinates::{
    CoordinateError, CoordinateSystem, FitsHeader, FitsValue, ProjectionType,
    fits::{coordinate_util::fallback_fits_linear_coordinates, from_fits_header},
};
use casa_core::ArrayD;
use fitsio::{FitsFile, hdu::HduInfo, images::ImageType as FitsImageType};
use ndarray::{IxDyn, ShapeBuilder};

use crate::{GaussianBeam, ImageBeamSet, ImageError, ImageInfo, ImageType};

mod beams;
mod disk_file;
mod history;
mod tool_import;
pub(crate) use history::history_rows;
pub use history::read_cards;
pub use tool_import::SharedFitsSectionReader;
pub use tool_import::{FitsSectionReader, FitsToolImport, fits_section_image};

/// A FITS image read into memory ([`read_fits_image`]).
#[derive(Debug, Clone)]
pub struct FitsImage {
    /// The axis lengths, `NAXIS1` first.
    pub shape: Vec<usize>,
    /// The coordinate system, as `importfits` makes it.
    pub coordinates: CoordinateSystem,
    /// The header keywords casa-rs reads.
    pub header: FitsHeader,
    /// The restoring beam, image type and object name.
    pub image_info: ImageInfo,
    /// `BUNIT` with casacore's FITS unit aliases, or empty.
    pub units: String,
    /// The pixels in Fortran order, as single precision: casacore's
    /// `FITSImage` reads every `BITPIX` as `Float`. Integer `BLANK` pixels become NaN.
    pub pixels: ArrayD<f32>,
}

/// FITSImage uses TiledFileAccess's 32768-pixel tile shape.
pub fn fits_tile_shape(shape: &[usize]) -> Vec<usize> {
    let mut remaining = 32768_f32;
    let mut result = vec![1; shape.len()];
    for (axis, &length) in shape.iter().enumerate() {
        if length == 0 {
            result[axis] = 0;
            continue;
        }
        if length as f32 <= remaining {
            result[axis] = length;
            remaining /= length as f32;
        } else {
            let ideal = (remaining + 0.5) as usize;
            if length % ideal == 0 {
                result[axis] = ideal;
            } else {
                for offset in 1..ideal.min(length - ideal + 1) {
                    if length % (ideal - offset) == 0 {
                        result[axis] = ideal - offset;
                        break;
                    }
                    if length % (ideal + offset) == 0 {
                        result[axis] = ideal + offset;
                        break;
                    }
                }
            }
            break;
        }
    }
    result
}

/// Read the primary image's axis lengths without allocating its pixels.
///
/// # Errors
/// A missing, unreadable or invalid primary image/header.
pub fn fits_image_shape(path: impl AsRef<Path>) -> Result<Vec<usize>, ImageError> {
    Ok(PrimaryHdu::open(path.as_ref())?.shape)
}

/// Read the primary-HDU image of `fitsimage` into memory, as CASA's
/// `ia.newimagefromfile` opens a FITS file.
///
/// # Errors
///
/// [`ImageError`] when the file cannot be read, its primary HDU is not an
/// image, or its header does not make a coordinate system.
pub fn read_fits_image(fitsimage: impl AsRef<Path>) -> Result<FitsImage, ImageError> {
    let mut primary = PrimaryHdu::open(fitsimage.as_ref())?;
    let pixels = primary.read_image_pixels()?;
    let mut image_info = image_info_from_fits_header(&primary.header);
    if let Some((beams, _)) = beams::read_beams(&mut primary)? {
        image_info.beam_set = beams;
    }
    Ok(FitsImage {
        image_info,
        units: brightness_unit(&primary.header),
        shape: primary.shape,
        coordinates: primary.coordinates,
        header: primary.header,
        pixels,
    })
}

/// casacore `UnitMap::fromFITS`: translate alphabetic tokens, preserving
/// separators, powers and the case of non-FITS names (notably SI prefixes).
pub fn brightness_unit(header: &FitsHeader) -> String {
    let input = header.get_string("BUNIT").unwrap_or("");
    casa_coordinates::fits::canonical_unit_name(input)
}

/// An open FITS file's primary HDU, with its shape, header and coordinates
/// read.
pub struct PrimaryHdu {
    /// Open CFITSIO file handle that owns access to the image and its extensions.
    pub fits: FitsFile,
    /// Descriptor for the primary image HDU within the open file.
    pub hdu: fitsio::hdu::FitsHdu,
    /// FITS storage type before conversion to image pixels.
    pub image_type: FitsImageType,
    /// Extents in FITS axis order, with axis one varying fastest in the file.
    pub shape: Vec<usize>,
    /// Primary header keywords used for WCS and image metadata.
    pub header: FitsHeader,
    /// Decoded pixel-to-world transform. An invalid FITS axis unit or singular
    /// legacy rotation yields linear coordinates in pixel space.
    pub coordinates: CoordinateSystem,
}

impl PrimaryHdu {
    /// Opens the primary image HDU and decodes its axis lengths and WCS. I/O failures, non-image
    /// HDUs, and malformed metadata return an image error.
    pub fn open(fitsimage: &Path) -> Result<Self, ImageError> {
        let mut fits =
            FitsFile::open(fitsimage).map_err(|error| ImageError::Io(error.to_string()))?;
        let hdu = fits
            .primary_hdu()
            .map_err(|error| ImageError::Io(error.to_string()))?;
        let image_type = match &hdu.info {
            HduInfo::ImageInfo { image_type, .. } => *image_type,
            HduInfo::TableInfo { .. } | HduInfo::AnyInfo => {
                return Err(ImageError::InvalidMetadata(
                    "primary HDU is not a FITS image".to_string(),
                ));
            }
        };
        let shape = read_fits_axis_shape(&mut fits, &hdu)?;
        let header = read_primary_fits_header(&mut fits, &hdu, &shape)?;
        let coordinates = match from_fits_header(&header, &shape) {
            Err(
                CoordinateError::InvalidFitsAxisUnit { .. } | CoordinateError::SingularTransform(_),
            ) => fallback_fits_linear_coordinates(&shape),
            result => result?,
        };
        Ok(Self {
            fits,
            hdu,
            image_type,
            shape,
            header,
            coordinates,
        })
    }

    // CFITSIO uses this otherwise valid integer to mean that BLANK was
    // absent (fitsio2.h, NULL_UNDEFINED). Even its null-flag reader skips it.
    pub(super) const NULL_UNDEFINED: i64 = 1_234_554_321;

    fn read_image_pixels(&mut self) -> Result<ArrayD<f32>, ImageError> {
        if self.shape.is_empty() {
            return Err(ImageError::InvalidMetadata(
                "primary HDU has no image axes".into(),
            ));
        }
        let total = self
            .shape
            .iter()
            .try_fold(1usize, |product, &length| product.checked_mul(length))
            .ok_or_else(|| ImageError::InvalidMetadata("FITS image is too large".into()))?;
        let count = i64::try_from(total)
            .map_err(|_| ImageError::InvalidMetadata("FITS image is too large".into()))?;
        // BLANK is a stored integer code. The equivalent type reported by
        // fitsio may already be Float because of BSCALE or BZERO.
        let blank = self.header.get_int("BLANK");
        let integer_blanks = blank.is_some() && logical_bitpix(&mut self.fits)? > 0;
        let mut buffer = try_filled_vec(total, 0.0_f32, "FITS image is too large")?;
        if count > 0 {
            if integer_blanks && blank == Some(Self::NULL_UNDEFINED) {
                self.read_stored_integers_range(0, &mut buffer, None)?;
            } else {
                let (mut any_null, mut status) = (0, 0);
                // CFITSIO substitutes before scaling. Zero disables substitution
                // for float data so infinities remain distinct from NaNs.
                // SAFETY: open() left the file on its primary image. The
                // buffer is contiguous and writable for count floats.
                unsafe {
                    fitsio::sys::ffgpve(
                        self.fits.as_raw(),
                        1,
                        1,
                        count,
                        if integer_blanks { f32::NAN } else { 0.0 },
                        buffer.as_mut_ptr(),
                        &mut any_null,
                        &mut status,
                    );
                }
                fitsio::errors::check_status(status)
                    .map_err(|error| ImageError::Io(error.to_string()))?;
            }
        }
        ArrayD::from_shape_vec(IxDyn(&self.shape).f(), buffer)
            .map_err(|error| ImageError::InvalidMetadata(error.to_string()))
    }

    fn read_stored_integers_range(
        &mut self,
        offset: usize,
        pixels: &mut [f32],
        mut valid: Option<&mut [bool]>,
    ) -> Result<(), ImageError> {
        let scale = read_optional_key::<f64>(&mut self.fits, &self.hdu, "BSCALE")?.unwrap_or(1.0);
        let zero = read_optional_key::<f64>(&mut self.fits, &self.hdu, "BZERO")?.unwrap_or(0.0);
        with_unscaled_hdu(&mut self.fits, scale, zero, |fits| {
            // Adjacent codes can round to the same float, even without scaling.
            // Read both 32-bit and 64-bit storage losslessly in bounded sections.
            const BLOCK: usize = 8192;
            let mut raw = vec![0_i64; pixels.len().min(BLOCK)];
            for (index, output) in pixels.chunks_mut(BLOCK).enumerate() {
                let chunk_start = index * BLOCK;
                let first = offset
                    .checked_add(chunk_start)
                    .and_then(|value| i64::try_from(value).ok())
                    .and_then(|value| value.checked_add(1))
                    .ok_or_else(|| {
                        ImageError::InvalidMetadata("FITS pixel offset is too large".into())
                    })?;
                let len = i64::try_from(output.len()).map_err(|_| {
                    ImageError::InvalidMetadata("FITS pixel chunk is too large".into())
                })?;
                let (mut any_null, mut status) = (0, 0);
                // SAFETY: the HDU is selected with unit scaling and `raw` holds
                // at least `output.len()` i64 elements.
                unsafe {
                    fitsio::sys::ffgpv(
                        fits.as_raw(),
                        fitsio::sys::TLONGLONG as i32,
                        first,
                        len,
                        std::ptr::null_mut(),
                        raw.as_mut_ptr().cast(),
                        &mut any_null,
                        &mut status,
                    );
                }
                fitsio::errors::check_status(status)
                    .map_err(|error| ImageError::Io(error.to_string()))?;
                let chunk_len = output.len();
                let mut flags = valid
                    .as_deref_mut()
                    .map(|flags| &mut flags[chunk_start..chunk_start + chunk_len]);
                for (i, (pixel, &code)) in output.iter_mut().zip(&raw[..chunk_len]).enumerate() {
                    let (value, is_valid) = scale_integer_code(code, scale, zero);
                    *pixel = value;
                    if let Some(flags) = flags.as_deref_mut() {
                        flags[i] = is_valid;
                    }
                }
            }
            Ok(())
        })
    }

    /// Read a bounded, linear block and its FITS null flags.
    pub fn read_pixels(
        &mut self,
        start: usize,
        count: usize,
    ) -> Result<(Vec<f32>, Vec<bool>), ImageError> {
        self.fits
            .hdu(self.hdu.number)
            .map_err(|error| ImageError::Io(error.to_string()))?;
        let first = i64::try_from(start)
            .ok()
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| ImageError::InvalidMetadata("FITS pixel offset is too large".into()))?;
        let length = i64::try_from(count)
            .map_err(|_| ImageError::InvalidMetadata("FITS pixel chunk is too large".into()))?;
        if count == 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut pixels = try_filled_vec(count, 0.0_f32, "FITS pixel chunk is too large")?;
        let bitpix = logical_bitpix(&mut self.fits)?;
        if bitpix < 0 {
            let (mut any_null, mut status) = (0, 0);
            // Read raw floats without CFITSIO null substitution so IEEE +-Inf
            // remains valid and only NaN pixels are masked, matching CASA.
            // SAFETY: the file is on the selected image HDU and `pixels` is
            // writable for `count` floats.
            unsafe {
                fitsio::sys::ffgpve(
                    self.fits.as_raw(),
                    1,
                    first,
                    length,
                    0.0,
                    pixels.as_mut_ptr(),
                    &mut any_null,
                    &mut status,
                );
            }
            fitsio::errors::check_status(status)
                .map_err(|error| ImageError::Io(error.to_string()))?;
            let valid = pixels.iter().map(|value| !value.is_nan()).collect();
            return Ok((pixels, valid));
        }
        if integer_blank_collision(&mut self.fits, &self.hdu, bitpix)?.is_some() {
            let mut valid = try_filled_vec(count, true, "FITS pixel chunk is too large")?;
            self.read_stored_integers_range(start, &mut pixels, Some(&mut valid))?;
            return Ok((pixels, valid));
        }
        let mut nulls = try_filled_vec(
            count,
            0 as std::ffi::c_char,
            "FITS pixel chunk is too large",
        )?;
        let mut any_null = 0;
        let mut status = 0;
        // SAFETY: the file is open on the selected image HDU and the buffers are
        // writable for `count` elements of the types requested from CFITSIO.
        unsafe {
            fitsio::sys::ffgpf(
                self.fits.as_raw(),
                fitsio::sys::TFLOAT as i32,
                first,
                length,
                pixels.as_mut_ptr().cast(),
                nulls.as_mut_ptr(),
                &mut any_null,
                &mut status,
            );
        }
        fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
        Ok((pixels, nulls.into_iter().map(|null| null == 0).collect()))
    }

    /// Reads channel and polarization restoring beams and the original per-plane record when present.
    /// Malformed beam metadata returns an image error.
    pub fn beam_set(
        &mut self,
    ) -> Result<Option<(ImageBeamSet, casa_core::RecordValue)>, ImageError> {
        beams::read_beams(self)
    }
}

pub(super) fn try_filled_vec<T: Clone>(
    len: usize,
    value: T,
    message: &str,
) -> Result<Vec<T>, ImageError> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(len)
        .map_err(|_| ImageError::InvalidMetadata(message.into()))?;
    vec.resize(len, value);
    Ok(vec)
}

pub(super) fn logical_bitpix(fits: &mut FitsFile) -> Result<i32, ImageError> {
    let (mut bitpix, mut status) = (0, 0);
    // SAFETY: the handle is positioned on the selected image HDU and both outputs are live.
    unsafe { fitsio::sys::ffgidt(fits.as_raw(), &mut bitpix, &mut status) };
    fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
    Ok(bitpix)
}

pub(super) fn integer_blank_collision(
    fits: &mut FitsFile,
    hdu: &fitsio::hdu::FitsHdu,
    bitpix: i32,
) -> Result<Option<(f64, f64)>, ImageError> {
    if bitpix <= 0 {
        return Ok(None);
    }
    let blank = match read_optional_key::<i64>(fits, hdu, "BLANK")? {
        Some(value) => Some(value),
        None if read_optional_key::<bool>(fits, hdu, "ZIMAGE")? == Some(true) => {
            read_optional_key::<i64>(fits, hdu, "ZBLANK")?
        }
        None => None,
    };
    if blank != Some(PrimaryHdu::NULL_UNDEFINED) {
        return Ok(None);
    }
    let scale = read_optional_key::<f64>(fits, hdu, "BSCALE")?.unwrap_or(1.0);
    let zero = read_optional_key::<f64>(fits, hdu, "BZERO")?.unwrap_or(0.0);
    Ok(Some((scale, zero)))
}

pub(super) fn with_unscaled_hdu<T>(
    fits: &mut FitsFile,
    scale: f64,
    zero: f64,
    read: impl FnOnce(&mut FitsFile) -> Result<T, ImageError>,
) -> Result<T, ImageError> {
    let mut status = 0;
    // SAFETY: ffpscl only adjusts in-memory scaling on the selected HDU.
    unsafe { fitsio::sys::ffpscl(fits.as_raw(), 1.0, 0.0, &mut status) };
    fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
    let result = read(fits);
    let mut restore_status = 0;
    // SAFETY: restore the HDU's original in-memory scaling before returning.
    unsafe { fitsio::sys::ffpscl(fits.as_raw(), scale, zero, &mut restore_status) };
    match result {
        Ok(value) => {
            fitsio::errors::check_status(restore_status)
                .map_err(|error| ImageError::Io(error.to_string()))?;
            Ok(value)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn scale_integer_code(code: i64, scale: f64, zero: f64) -> (f32, bool) {
    if code == PrimaryHdu::NULL_UNDEFINED {
        (f32::NAN, false)
    } else if scale == 1.0 && zero == 0.0 {
        (code as f32, true)
    } else if scale == 1.0 && zero == (1_u64 << 63) as f64 {
        // FITS unsigned 64-bit convention. Adding BZERO in f64
        // would erase small values just above the signed minimum.
        (code.abs_diff(i64::MIN) as f32, true)
    } else {
        ((code as f64 * scale + zero) as f32, true)
    }
}

pub(super) fn read_section(
    file: &mut FitsFile,
    shape: &[usize],
    bitpix: i32,
    blank_collision: Option<(f64, f64)>,
    start: &[usize],
    count: &[usize],
    stride: &[usize],
) -> Result<ArrayD<f32>, ImageError> {
    use std::ffi::c_long;

    let invalid = || ImageError::InvalidMetadata("FITS pixel section is outside the image".into());
    let dims = shape.len();
    if start.len() != dims || count.len() != dims || stride.len() != dims {
        return Err(invalid());
    }
    let mut begin = Vec::with_capacity(dims);
    let mut end = Vec::with_capacity(dims);
    let mut increment = Vec::with_capacity(dims);
    let mut size = 1usize;
    for axis in 0..dims {
        if stride[axis] == 0 || count[axis] == 0 {
            return Err(invalid());
        }
        let last = (count[axis] - 1)
            .checked_mul(stride[axis])
            .and_then(|width| start[axis].checked_add(width))
            .filter(|last| *last < shape[axis])
            .ok_or_else(invalid)?;
        begin.push(c_long::try_from(start[axis] + 1).map_err(|_| invalid())?);
        end.push(c_long::try_from(last + 1).map_err(|_| invalid())?);
        increment.push(c_long::try_from(stride[axis]).map_err(|_| invalid())?);
        size = size.checked_mul(count[axis]).ok_or_else(invalid)?;
    }
    let mut values = try_filled_vec(size, 0.0_f32, "FITS pixel section is too large")?;
    if let Some((scale, zero)) = blank_collision {
        let mut raw = try_filled_vec(size, 0_i64, "FITS pixel section is too large")?;
        with_unscaled_hdu(file, scale, zero, |fits| {
            let (mut any_null, mut status) = (0, 0);
            // SAFETY: the FITS handle is on the selected image with unit scaling
            // and coordinate vectors and `raw` match the checked section above.
            unsafe {
                fitsio::sys::ffgsv(
                    fits.as_raw(),
                    fitsio::sys::TLONGLONG as i32,
                    begin.as_mut_ptr(),
                    end.as_mut_ptr(),
                    increment.as_mut_ptr(),
                    std::ptr::null_mut(),
                    raw.as_mut_ptr().cast(),
                    &mut any_null,
                    &mut status,
                );
            }
            fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))
        })?;
        for (pixel, code) in values.iter_mut().zip(raw) {
            *pixel = scale_integer_code(code, scale, zero).0;
        }
    } else {
        let mut null = f32::NAN;
        // FITS float pixels already encode blanks as NaN. Asking CFITSIO to
        // substitute them would also turn valid infinities into blanks.
        let null_value = if bitpix < 0 {
            std::ptr::null_mut()
        } else {
            (&mut null as *mut f32).cast()
        };
        let (mut any_null, mut status) = (0, 0);
        // SAFETY: the FITS handle is on the selected image and the coordinate
        // vectors and output buffer match the checked section above.
        unsafe {
            fitsio::sys::ffgsv(
                file.as_raw(),
                fitsio::sys::TFLOAT as i32,
                begin.as_mut_ptr(),
                end.as_mut_ptr(),
                increment.as_mut_ptr(),
                null_value,
                values.as_mut_ptr().cast(),
                &mut any_null,
                &mut status,
            );
        }
        fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
    }
    ArrayD::from_shape_vec(IxDyn(count).f(), values)
        .map_err(|error| ImageError::InvalidMetadata(error.to_string()))
}

/// Decodes the object name and any valid single restoring beam. FITS beam-axis lengths and position
/// angle are expressed in degrees.
pub fn image_info_from_fits_header(header: &FitsHeader) -> ImageInfo {
    let object_name = header.get_string("OBJECT").unwrap_or("").to_string();
    let beam_set = match (
        header.get_float("BMAJ"),
        header.get_float("BMIN"),
        header.get_float("BPA"),
    ) {
        (Some(major_deg), Some(minor_deg), Some(position_angle_deg))
            if major_deg.is_finite()
                && minor_deg.is_finite()
                && position_angle_deg.is_finite()
                && major_deg > 0.0
                && minor_deg > 0.0 =>
        {
            ImageBeamSet::new(GaussianBeam::new(
                major_deg.max(minor_deg).to_radians(),
                major_deg.min(minor_deg).to_radians(),
                position_angle_deg.to_radians(),
            ))
        }
        _ => ImageBeamSet::default(),
    };
    ImageInfo {
        beam_set,
        image_type: header
            .get_int("IMTYPE")
            .map(|value| {
                i32::try_from(value)
                    .map(ImageType::from_fits_value)
                    .unwrap_or(ImageType::Undefined)
            })
            .unwrap_or_else(ImageInfo::default_image_type),
        object_name,
    }
}

fn read_primary_fits_header(
    fits: &mut FitsFile,
    hdu: &fitsio::hdu::FitsHdu,
    shape: &[usize],
) -> Result<FitsHeader, ImageError> {
    let mut header = FitsHeader::new();
    header.set("NAXIS", FitsValue::Integer(shape.len() as i64));
    for (axis, axis_len) in shape.iter().enumerate() {
        header.set(
            format!("NAXIS{}", axis + 1),
            FitsValue::Integer(*axis_len as i64),
        );
    }
    for key in [
        "RADESYS", "RADECSYS", "SPECSYS", "BUNIT", "OBJECT", "TELESCOP", "OBSERVER",
    ] {
        if let Some(value) = read_optional_key::<String>(fits, hdu, key)? {
            header.set(key, FitsValue::String(value.trim_end().to_string()));
        }
    }
    for key in [
        "EQUINOX", "EPOCH", "RESTFRQ", "RESTFREQ", "BMAJ", "BMIN", "BPA", "LONPOLE", "LATPOLE",
    ] {
        if let Some(value) = read_optional_key::<f64>(fits, hdu, key)? {
            header.set(key, FitsValue::Float(value));
        }
    }
    for axis in 1..=shape.len() {
        let ctype_key = format!("CTYPE{axis}");
        for prefix in ["CUNIT", "CTYPE"] {
            let key = format!("{prefix}{axis}");
            if let Some(value) = read_optional_key::<String>(fits, hdu, &key)? {
                header.set(key, FitsValue::String(value.trim_end().to_string()));
            }
        }
        for prefix in ["CRVAL", "CRPIX", "CDELT"] {
            let key = format!("{prefix}{axis}");
            if let Some(value) = read_optional_key::<f64>(fits, hdu, &key)? {
                header.set(key, FitsValue::Float(value));
            }
        }
        // WCSLIB ignores malformed CROTA cards, including ones on other axes.
        let rotation = format!("CROTA{axis}");
        if let Some(value) = read_convertible_key::<f64>(fits, hdu, &rotation)? {
            header.set(rotation, FitsValue::Float(value));
        }
        let projection = header
            .get_string(&ctype_key)
            .and_then(|ctype| ctype.rsplit_once('-'))
            .and_then(|(_, code)| ProjectionType::from_name(code));
        if let Some(projection) = projection {
            let start = projection.fits_parameter_start();
            for parameter in start..start + projection.fits_parameter_defaults().len() {
                let key = format!("PV{axis}_{parameter}");
                if let Some(value) = read_optional_key::<f64>(fits, hdu, &key)? {
                    header.set(key, FitsValue::Float(value));
                }
            }
        }
    }
    for key in ["IMTYPE", "BLANK"] {
        if let Some(value) = read_optional_key::<i64>(fits, hdu, key)? {
            header.set(key, FitsValue::Integer(value));
        }
    }
    if let Some(value) = read_optional_key::<bool>(fits, hdu, "CASAMBM")? {
        header.set("CASAMBM", FitsValue::Logical(value));
    }
    // The observation date (#1017). A date card with no value (`MJD-OBS =`,
    // FITS's way to say it is unknown) or one of another type is left out,
    // as casacore warns and leaves it out, so `DATE-OBS` can still give the
    // date and the image still imports.
    for key in ["DATE-OBS", "TIMESYS"] {
        if let Some(value) = read_convertible_key::<String>(fits, hdu, key)? {
            header.set(key, FitsValue::String(value.trim_end().to_string()));
        }
    }
    if let Some(value) = read_convertible_key::<f64>(fits, hdu, "MJD-OBS")? {
        header.set("MJD-OBS", FitsValue::Float(value));
    }
    for i in 1..=shape.len() {
        for j in 1..=shape.len() {
            let pc_key = format!("PC{i}_{j}");
            if let Some(value) = read_optional_key::<f64>(fits, hdu, &pc_key)? {
                header.set(pc_key, FitsValue::Float(value));
            }
            let cd_key = format!("CD{i}_{j}");
            if let Some(value) = read_optional_key::<f64>(fits, hdu, &cd_key)? {
                header.set(cd_key, FitsValue::Float(value));
            }
        }
    }
    Ok(header)
}

fn read_fits_axis_shape(
    fits: &mut FitsFile,
    hdu: &fitsio::hdu::FitsHdu,
) -> Result<Vec<usize>, ImageError> {
    let raw_naxis = hdu
        .read_key::<i64>(fits, "NAXIS")
        .map_err(|error| ImageError::Io(error.to_string()))?;
    let naxis = usize::try_from(raw_naxis)
        .ok()
        .filter(|&n| n <= 999)
        .ok_or_else(|| ImageError::InvalidMetadata("invalid FITS NAXIS".into()))?;
    let mut shape = Vec::with_capacity(naxis);
    for axis in 1..=naxis {
        let axis_len = hdu
            .read_key::<i64>(fits, &format!("NAXIS{axis}"))
            .map_err(|error| ImageError::Io(error.to_string()))?;
        let axis_len = usize::try_from(axis_len)
            .map_err(|_| ImageError::InvalidMetadata("invalid FITS axis length".into()))?;
        shape.push(axis_len);
    }
    Ok(shape)
}

/// CFITSIO's statuses for a missing card, a card with no value, and a
/// value it cannot convert to an integer, a float or a double.
const KEY_NO_EXIST: i32 = 202;
const VALUE_UNDEFINED: i32 = 204;
const BAD_C2I: i32 = 407;
const BAD_C2D: i32 = 409;

/// Return `None` when the header lacks the optional card,
/// gives it no value, or gives a value CFITSIO cannot read as `T`; any
/// other error stands.
fn read_convertible_key<T>(
    fits: &mut FitsFile,
    hdu: &fitsio::hdu::FitsHdu,
    key: &str,
) -> Result<Option<T>, ImageError>
where
    T: fitsio::headers::ReadsKey,
{
    match hdu.read_key::<T>(fits, key) {
        Ok(value) => Ok(Some(value)),
        Err(fitsio::errors::Error::Fits(error))
            if matches!(
                error.status,
                KEY_NO_EXIST | VALUE_UNDEFINED | BAD_C2I..=BAD_C2D
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(ImageError::Io(error.to_string())),
    }
}

fn read_optional_key<T>(
    fits: &mut FitsFile,
    hdu: &fitsio::hdu::FitsHdu,
    key: &str,
) -> Result<Option<T>, ImageError>
where
    T: fitsio::headers::ReadsKey,
{
    match hdu.read_key::<T>(fits, key) {
        Ok(value) => Ok(Some(value)),
        Err(fitsio::errors::Error::Fits(error))
            if matches!(error.status, KEY_NO_EXIST | VALUE_UNDEFINED) =>
        {
            Ok(None)
        }
        Err(error) => Err(ImageError::Io(error.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MutableImageInterface, TempImage, TempStoragePolicy};
    use casa_core::{ScalarValue, Value};
    use fitsio::images::{ImageDescription, ImageType as FitsDataType};
    use fitsio::tables::{ColumnDataType, ColumnDescription};

    fn write_basic_wcs(file: &mut FitsFile, hdu: &fitsio::hdu::FitsHdu) {
        hdu.write_key(file, "CTYPE1", "RA---SIN").unwrap();
        hdu.write_key(file, "CTYPE2", "DEC--SIN").unwrap();
        for (axis, cdelt) in [(1, -0.01), (2, 0.01)] {
            hdu.write_key(file, &format!("CRVAL{axis}"), 0.0).unwrap();
            hdu.write_key(file, &format!("CRPIX{axis}"), 1.0).unwrap();
            hdu.write_key(file, &format!("CDELT{axis}"), cdelt).unwrap();
        }
    }

    fn write_casambm(file: &mut FitsFile) {
        let key = std::ffi::CString::new("CASAMBM").unwrap();
        let mut status = 0;
        // SAFETY: file is open on the primary HDU and key is NUL-terminated.
        unsafe {
            fitsio::sys::ffpkyl(
                file.as_raw(),
                key.as_ptr(),
                1,
                std::ptr::null(),
                &mut status,
            );
        }
        fitsio::errors::check_status(status).unwrap();
    }

    #[test]
    fn copy_pixels_preserves_float_infinities_and_masks_only_nan() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("inf.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        hdu.write_image(
            &mut file,
            &[1.0_f32, f32::INFINITY, f32::NEG_INFINITY, f32::NAN],
        )
        .unwrap();
        write_basic_wcs(&mut file, &hdu);
        drop(file);

        let mut import = FitsToolImport::open(&path, 0, -1).unwrap();
        let mut out = TempImage::<f32>::new(
            import.shape().to_vec(),
            import.coordinates().clone(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        import.copy_pixels(&mut out, true).unwrap();
        let pixels = out.get().unwrap();
        let mask = out.get_named_mask("mask0").unwrap();
        assert_eq!(pixels[[0, 0]], 1.0);
        assert_eq!(pixels[[1, 0]], f32::INFINITY);
        assert_eq!(pixels[[0, 1]], f32::NEG_INFINITY);
        assert_eq!(pixels[[1, 1]], 0.0);
        assert!(mask[[0, 0]] && mask[[1, 0]] && mask[[0, 1]] && !mask[[1, 1]]);
    }

    #[test]
    fn blank_null_undefined_collision_works_across_import_section_and_repeat_reads() {
        const BLANK: i64 = PrimaryHdu::NULL_UNDEFINED;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("collision.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Long,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        hdu.write_image(&mut file, &[15_i64, BLANK, BLANK + 1, -5])
            .unwrap();
        hdu.write_key(&mut file, "BSCALE", -2.0).unwrap();
        hdu.write_key(&mut file, "BZERO", 4.0).unwrap();
        hdu.write_key(&mut file, "BLANK", BLANK).unwrap();
        write_basic_wcs(&mut file, &hdu);
        drop(file);

        // 1. FitsToolImport::copy_pixels
        let mut import = FitsToolImport::open(&path, 0, -1).unwrap();
        let mut out = TempImage::<f32>::new(
            import.shape().to_vec(),
            import.coordinates().clone(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        import.copy_pixels(&mut out, false).unwrap();
        let pixels = out.get().unwrap();
        let mask = out.get_named_mask("mask0").unwrap();
        assert_eq!(pixels[[0, 0]], -26.0);
        assert!(pixels[[1, 0]].is_nan());
        assert_eq!(pixels[[0, 1]], ((BLANK + 1) as f64 * -2.0 + 4.0) as f32);
        assert_eq!(pixels[[1, 1]], 14.0);
        assert!(mask[[0, 0]] && !mask[[1, 0]] && mask[[0, 1]] && mask[[1, 1]]);

        // 2. FitsSectionReader::read (strided & full)
        let reader = FitsSectionReader::open(&path, 0, &[2, 2]).unwrap();
        let section = reader.read(&[0, 0], &[2, 2], &[1, 1]).unwrap();
        assert_eq!(section[[0, 0]], -26.0);
        assert!(section[[1, 0]].is_nan());
        assert_eq!(section[[0, 1]], ((BLANK + 1) as f64 * -2.0 + 4.0) as f32);
        assert_eq!(section[[1, 1]], 14.0);

        // 3. Repeated read_pixels after ffpscl restoration preserves BSCALE/BZERO
        let mut primary = PrimaryHdu::open(&path).unwrap();
        let (first_vals, first_mask) = primary.read_pixels(0, 4).unwrap();
        let (second_vals, second_mask) = primary.read_pixels(0, 4).unwrap();
        assert_eq!(first_vals[0], -26.0);
        assert_eq!(second_vals[0], -26.0);
        assert_eq!(first_mask, [true, false, true, true]);
        assert_eq!(second_mask, [true, false, true, true]);
    }

    #[test]
    fn tile_compressed_float_reports_implicit_mask() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("float_comp.fits");
        let spec = format!("{}[compress]", path.display());
        let mut file = FitsFile::create(spec).open().unwrap();
        let hdu = file
            .create_image(
                "IMG",
                &ImageDescription {
                    data_type: FitsDataType::Float,
                    dimensions: &[2, 2],
                },
            )
            .unwrap();
        hdu.write_image(&mut file, &[1.0_f32, 2.0, 3.0, 4.0])
            .unwrap();
        drop(file);
        let import = FitsToolImport::open(&path, 0, -1).unwrap();
        assert!(import.is_tile_compressed());
        assert!(import.has_implicit_mask());
    }

    #[test]
    fn copy_pixels_with_axes_streams_permuted_mask_and_replaces_existing_mask0() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("perm.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[3, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        // FITS shape is [2, 3] (NAXIS1=2, NAXIS2=3).
        hdu.write_image(&mut file, &[1.0_f32, f32::NAN, 3.0, 4.0, 5.0, 6.0])
            .unwrap();
        write_basic_wcs(&mut file, &hdu);
        drop(file);

        let mut import = FitsToolImport::open(&path, 0, -1).unwrap();
        assert_eq!(import.shape(), [2, 3]);
        let mut out = TempImage::<f32>::new(
            vec![3, 2],
            import.coordinates().clone(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        out.create_filled_mask("mask0", false).unwrap();
        import
            .copy_pixels_with_axes(&mut out, true, &[1, 0])
            .unwrap();
        let pixels = out.get().unwrap();
        let mask = out.get_named_mask("mask0").unwrap();
        assert_eq!(pixels[[0, 0]], 1.0);
        assert_eq!(pixels[[0, 1]], 0.0);
        assert_eq!(pixels[[2, 1]], 6.0);
        assert!(mask[[0, 0]] && !mask[[0, 1]] && mask[[2, 1]]);
        assert_eq!(out.default_mask_name().as_deref(), Some("mask0"));
    }

    #[test]
    fn beams_restores_chdu_accepts_uppercase_tunit_and_rejects_vector_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("beams_deg.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        hdu.write_image(&mut file, &[1.0_f32, 2.0, 3.0, 4.0])
            .unwrap();
        write_casambm(&mut file);
        write_basic_wcs(&mut file, &hdu);
        let cols = [
            ColumnDescription::new("BMAJ")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("BMIN")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("BPA")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("CHAN")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
            ColumnDescription::new("POL")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
        ];
        let tbl = file.create_table("BEAMS", &cols).unwrap();
        tbl.write_key(&mut file, "NCHAN", 1_i64).unwrap();
        tbl.write_key(&mut file, "NPOL", 1_i64).unwrap();
        tbl.write_key(&mut file, "TUNIT1", "DEG").unwrap();
        tbl.write_key(&mut file, "TUNIT2", "DEG").unwrap();
        tbl.write_key(&mut file, "TUNIT3", "DEG").unwrap();
        tbl.write_col(&mut file, "BMAJ", &[0.01_f32]).unwrap();
        tbl.write_col(&mut file, "BMIN", &[0.005_f32]).unwrap();
        tbl.write_col(&mut file, "BPA", &[15.0_f32]).unwrap();
        tbl.write_col(&mut file, "CHAN", &[0_i32]).unwrap();
        tbl.write_col(&mut file, "POL", &[0_i32]).unwrap();
        drop(file);

        let mut primary = PrimaryHdu::open(&path).unwrap();
        let (beams, _) = primary.beam_set().unwrap().unwrap();
        assert!(beams.is_single());
        let mut hdu_num = 0;
        // SAFETY: primary.fits is open; ffghdn writes the 1-based current HDU number.
        unsafe { fitsio::sys::ffghdn(primary.fits.as_raw(), &mut hdu_num) };
        assert_eq!(hdu_num, 1);

        // Vector BMAJ column (2E) must be rejected cleanly instead of misreading rows.
        let bad_path = dir.path().join("beams_vec.fits");
        let mut bad = FitsFile::create(&bad_path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let bhdu = bad.primary_hdu().unwrap();
        write_casambm(&mut bad);
        write_basic_wcs(&mut bad, &bhdu);
        let bad_cols = [
            ColumnDescription::new("BMAJ")
                .with_type(ColumnDataType::Float)
                .that_repeats(2)
                .create()
                .unwrap(),
            ColumnDescription::new("BMIN")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("BPA")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("CHAN")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
            ColumnDescription::new("POL")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
        ];
        let btbl = bad.create_table("BEAMS", &bad_cols).unwrap();
        btbl.write_key(&mut bad, "NCHAN", 1_i64).unwrap();
        btbl.write_key(&mut bad, "NPOL", 1_i64).unwrap();
        btbl.write_key(&mut bad, "TUNIT1", "deg").unwrap();
        btbl.write_key(&mut bad, "TUNIT2", "deg").unwrap();
        btbl.write_key(&mut bad, "TUNIT3", "deg").unwrap();
        btbl.write_col(&mut bad, "BMAJ", &[0.01_f32, 0.02_f32])
            .unwrap();
        btbl.write_col(&mut bad, "BMIN", &[0.005_f32]).unwrap();
        btbl.write_col(&mut bad, "BPA", &[15.0_f32]).unwrap();
        btbl.write_col(&mut bad, "CHAN", &[0_i32]).unwrap();
        btbl.write_col(&mut bad, "POL", &[0_i32]).unwrap();
        drop(bad);
        let mut bad_primary = PrimaryHdu::open(&bad_path).unwrap();
        assert!(bad_primary.beam_set().is_err());
    }

    #[test]
    fn null_single_beams_table_does_not_produce_invalid_restoringbeam_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("null_beam.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        hdu.write_image(&mut file, &[1.0_f32, 2.0, 3.0, 4.0])
            .unwrap();
        write_casambm(&mut file);
        write_basic_wcs(&mut file, &hdu);
        let cols = [
            ColumnDescription::new("BMAJ")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("BMIN")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("BPA")
                .with_type(ColumnDataType::Float)
                .create()
                .unwrap(),
            ColumnDescription::new("CHAN")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
            ColumnDescription::new("POL")
                .with_type(ColumnDataType::Int)
                .create()
                .unwrap(),
        ];
        let tbl = file.create_table("BEAMS", &cols).unwrap();
        tbl.write_key(&mut file, "NCHAN", 1_i64).unwrap();
        tbl.write_key(&mut file, "NPOL", 1_i64).unwrap();
        tbl.write_key(&mut file, "TUNIT1", "arcsec").unwrap();
        tbl.write_key(&mut file, "TUNIT2", "arcsec").unwrap();
        tbl.write_key(&mut file, "TUNIT3", "deg").unwrap();
        tbl.write_col(&mut file, "BMAJ", &[0.0_f32]).unwrap();
        tbl.write_col(&mut file, "BMIN", &[0.0_f32]).unwrap();
        tbl.write_col(&mut file, "BPA", &[0.0_f32]).unwrap();
        tbl.write_col(&mut file, "CHAN", &[0_i32]).unwrap();
        tbl.write_col(&mut file, "POL", &[0_i32]).unwrap();
        drop(file);

        let imported = FitsToolImport::open(&path, 0, -1).unwrap();
        assert!(imported.image_info.get("restoringbeam").is_none());
        let parsed = ImageInfo::from_record(&imported.image_info).unwrap();
        assert!(parsed.beam_set.is_empty());
    }

    #[test]
    fn image_info_header_validation_tile_shape_and_misc_wcs_filtering() {
        // Non-positive, non-finite, and inverted BMAJ/BMIN + overflowing IMTYPE.
        let mut header = FitsHeader::new();
        header.set("BMAJ", FitsValue::Float(0.0));
        header.set("BMIN", FitsValue::Float(0.0));
        header.set("BPA", FitsValue::Float(0.0));
        header.set("IMTYPE", FitsValue::Integer(1_i64 << 32));
        let info = image_info_from_fits_header(&header);
        assert!(info.beam_set.is_empty());
        assert_eq!(info.image_type, ImageType::Undefined);

        let mut inverted = FitsHeader::new();
        inverted.set("BMAJ", FitsValue::Float(0.001));
        inverted.set("BMIN", FitsValue::Float(0.002));
        inverted.set("BPA", FitsValue::Float(30.0));
        let swapped = image_info_from_fits_header(&inverted);
        let beam = swapped.beam_set.single_beam().unwrap();
        assert!(beam.major > beam.minor);

        // Zero-length axis in fits_tile_shape stays finite and non-panicking.
        assert_eq!(fits_tile_shape(&[0, 4]), vec![0, 4]);

        // Unrelated user keywords like PCD/PSC/PVT/CDA survive misc_info filtering.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("misc.fits");
        let mut file = FitsFile::create(&path)
            .with_custom_primary(&ImageDescription {
                data_type: FitsDataType::Float,
                dimensions: &[2, 2],
            })
            .open()
            .unwrap();
        let hdu = file.primary_hdu().unwrap();
        write_basic_wcs(&mut file, &hdu);
        hdu.write_key(&mut file, "PCD", 42_i64).unwrap();
        hdu.write_key(&mut file, "PSC", "catalog").unwrap();
        hdu.write_key(&mut file, "PVT", 1.5_f64).unwrap();
        hdu.write_key(&mut file, "CDA", "kept").unwrap();
        drop(file);
        let import = FitsToolImport::open(&path, 0, -1).unwrap();
        assert_eq!(
            import.misc_info.get("pcd"),
            Some(&Value::Scalar(ScalarValue::Int32(42)))
        );
        assert_eq!(
            import.misc_info.get("psc"),
            Some(&Value::Scalar(ScalarValue::String("catalog".into())))
        );
        assert_eq!(
            import.misc_info.get("pvt"),
            Some(&Value::Scalar(ScalarValue::Float64(1.5)))
        );
        assert_eq!(
            import.misc_info.get("cda"),
            Some(&Value::Scalar(ScalarValue::String("kept".into())))
        );
    }

    #[test]
    fn read_fits_image_rejects_empty_primary_hdu_and_tolerates_undefined_optional_card() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.fits");
        let file = FitsFile::create(&empty).open().unwrap();
        drop(file);
        assert!(matches!(
            read_fits_image(&empty),
            Err(ImageError::InvalidMetadata(_))
        ));

        let undef = dir.path().join("undef_bunit.fits");
        let mut header = String::new();
        for card in [
            "SIMPLE  =                    T",
            "BITPIX  =                  -32",
            "NAXIS   =                    2",
            "NAXIS1  =                    2",
            "NAXIS2  =                    2",
            "CTYPE1  = 'RA---SIN'",
            "CTYPE2  = 'DEC--SIN'",
            "CRVAL1  =                  0.0",
            "CRVAL2  =                  0.0",
            "CRPIX1  =                  1.0",
            "CRPIX2  =                  1.0",
            "CDELT1  =                -0.01",
            "CDELT2  =                 0.01",
            "BUNIT   =                     / undefined optional card",
            "END",
        ] {
            header.push_str(&format!("{card:<80}"));
        }
        while !header.len().is_multiple_of(2880) {
            header.push(' ');
        }
        let mut bytes = header.into_bytes();
        bytes.extend_from_slice(&[0u8; 2880]);
        std::fs::write(&undef, bytes).unwrap();
        let img = read_fits_image(&undef).unwrap();
        assert_eq!(img.units, "");
        assert_eq!(img.shape, [2, 2]);
    }
}
