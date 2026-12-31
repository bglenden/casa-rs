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
    const NULL_UNDEFINED: i64 = 1_234_554_321;

    fn read_image_pixels(&mut self) -> Result<ArrayD<f32>, ImageError> {
        // BLANK is a stored integer code. The equivalent type reported by
        // fitsio may already be Float because of BSCALE or BZERO.
        let blank = self.header.get_int("BLANK");
        let integer_blanks = blank.is_some()
            && self
                .hdu
                .read_key::<i32>(&mut self.fits, "BITPIX")
                .map_err(|error| ImageError::Io(error.to_string()))?
                > 0;
        let mut pixels = ArrayD::<f32>::zeros(IxDyn(&self.shape).f());
        let count = i64::try_from(pixels.len())
            .map_err(|_| ImageError::InvalidMetadata("FITS image is too large".into()))?;
        if integer_blanks && blank == Some(Self::NULL_UNDEFINED) {
            self.read_stored_integers(
                pixels
                    .as_slice_memory_order_mut()
                    .expect("new contiguous FITS array"),
            )?;
            return Ok(pixels);
        }
        let (mut any_null, mut status) = (0, 0);
        // CFITSIO substitutes before scaling. Zero disables substitution
        // for float data so infinities remain distinct from NaNs.
        // SAFETY: open() left the file on its primary image. The new
        // Fortran-order array is contiguous and writable for count floats.
        unsafe {
            fitsio::sys::ffgpve(
                self.fits.as_raw(),
                1,
                1,
                count,
                if integer_blanks { f32::NAN } else { 0.0 },
                pixels.as_mut_ptr(),
                &mut any_null,
                &mut status,
            );
        }
        fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;
        Ok(pixels)
    }

    fn read_stored_integers(&mut self, pixels: &mut [f32]) -> Result<(), ImageError> {
        use fitsio::images::ReadImage;

        let scale = read_optional_key::<f64>(&mut self.fits, &self.hdu, "BSCALE")?.unwrap_or(1.0);
        let zero = read_optional_key::<f64>(&mut self.fits, &self.hdu, "BZERO")?.unwrap_or(0.0);
        let mut status = 0;
        // SAFETY: the open primary image is read just once. ffpscl only
        // changes the current HDU's in-memory scaling, leaving the file intact.
        unsafe { fitsio::sys::ffpscl(self.fits.as_raw(), 1.0, 0.0, &mut status) };
        fitsio::errors::check_status(status).map_err(|error| ImageError::Io(error.to_string()))?;

        // Adjacent codes can round to the same float, even without scaling.
        // Read both 32-bit and 64-bit storage losslessly in bounded sections.
        const BLOCK: usize = 8192;
        for (index, output) in pixels.chunks_mut(BLOCK).enumerate() {
            let start = index * BLOCK;
            let raw =
                Vec::<i64>::read_section(&mut self.fits, &self.hdu, start..start + output.len())
                    .map_err(|error| ImageError::Io(error.to_string()))?;
            for (pixel, code) in output.iter_mut().zip(raw) {
                *pixel = if code == Self::NULL_UNDEFINED {
                    f32::NAN
                } else if scale == 1.0 && zero == 0.0 {
                    code as f32
                } else if scale == 1.0 && zero == (1_u64 << 63) as f64 {
                    // FITS unsigned 64-bit convention. Adding BZERO in f64
                    // would erase small values just above the signed minimum.
                    code.abs_diff(i64::MIN) as f32
                } else {
                    (code as f64 * scale + zero) as f32
                };
            }
        }
        Ok(())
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
        let start = i64::try_from(start)
            .ok()
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| ImageError::InvalidMetadata("FITS pixel offset is too large".into()))?;
        let length = i64::try_from(count)
            .map_err(|_| ImageError::InvalidMetadata("FITS pixel chunk is too large".into()))?;
        let mut pixels = vec![0.0_f32; count];
        let mut nulls = vec![0 as std::ffi::c_char; count];
        let mut any_null = 0;
        let mut status = 0;
        // SAFETY: the file is open on the selected image HDU and the buffers are
        // writable for `count` elements of the types requested from CFITSIO.
        unsafe {
            fitsio::sys::ffgpf(
                self.fits.as_raw(),
                fitsio::sys::TFLOAT as i32,
                start,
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

/// Decodes the object name and any valid single restoring beam. FITS beam-axis lengths and position
/// angle are expressed in degrees.
pub fn image_info_from_fits_header(header: &FitsHeader) -> ImageInfo {
    let object_name = header.get_string("OBJECT").unwrap_or("").to_string();
    let beam_set = match (
        header.get_float("BMAJ"),
        header.get_float("BMIN"),
        header.get_float("BPA"),
    ) {
        (Some(major_deg), Some(minor_deg), Some(position_angle_deg)) => {
            ImageBeamSet::new(GaussianBeam::new(
                major_deg.to_radians(),
                minor_deg.to_radians(),
                position_angle_deg.to_radians(),
            ))
        }
        _ => ImageBeamSet::default(),
    };
    ImageInfo {
        beam_set,
        image_type: header
            .get_int("IMTYPE")
            .map(|value| ImageType::from_fits_value(value as i32))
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
    let naxis = hdu
        .read_key::<i64>(fits, "NAXIS")
        .map_err(|error| ImageError::Io(error.to_string()))? as usize;
    let mut shape = Vec::with_capacity(naxis);
    for axis in 1..=naxis {
        let axis_len = hdu
            .read_key::<i64>(fits, &format!("NAXIS{axis}"))
            .map_err(|error| ImageError::Io(error.to_string()))?;
        shape.push(axis_len as usize);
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
        Err(error) => {
            let text = error.to_string();
            if text.contains("keyword not found") || text.contains("not found in header") {
                Ok(None)
            } else {
                Err(ImageError::Io(text))
            }
        }
    }
}
