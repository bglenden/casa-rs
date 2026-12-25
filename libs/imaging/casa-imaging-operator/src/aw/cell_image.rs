// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA convolution-function cell images: a cell's header and pixels as
//! `CFCache` reads them, a group's cells loaded into dense kernels, and a
//! native cell written as `CFCell::makePersistent` writes it.

use std::path::Path;
use std::sync::Arc;

use casa_coordinates::{
    CoordinateModel, CoordinateSystem, CoordinateType, LinearCoordinate, SpectralCoordinate,
    StokesCoordinate, StokesType,
};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_images::{PagedImage, resample::regrid_complex_plane};
use num_complex::Complex32;

use super::rotation::pixel_rotation;
use super::{
    AwCatalogError, CellFiles, CellHeader, Group, Loaded, MUELLER_ELEMENTS, NativeAwPlane,
    STAGING_PREFIX, cache_error,
};
use crate::convolution::DenseCell;
use crate::geometry::CellLocation;

/// `CFCache::getCFParams`: the cell's coordinates and misc info.
pub(super) fn read_header(path: &Path) -> Result<CellHeader, AwCatalogError> {
    let image = PagedImage::<Complex32>::open(path)
        .map_err(|error| cache_error(path, format!("cannot open Complex32 image: {error}")))?;
    let shape = image.shape();
    if shape.len() != 4 || shape[0] == 0 || shape[1] == 0 || shape[2..] != [1, 1] {
        return Err(cache_error(
            path,
            format!("expected [nx, ny, 1, 1], got {shape:?}"),
        ));
    }
    let coordinates = image.coordinates();
    let spectral = coordinates
        .find_coordinate(CoordinateType::Spectral)
        .ok_or_else(|| cache_error(path, "missing spectral coordinate"))?;
    let frequency = coordinates
        .coordinate(spectral)
        .reference_value()
        .first()
        .copied()
        .ok_or_else(|| cache_error(path, "spectral coordinate has no reference value"))?;
    // CASA reads the reference value into a `Float` before listing it.
    let frequency_hz = f64::from(frequency as f32);
    if !frequency_hz.is_finite() || frequency_hz <= 0.0 {
        return Err(cache_error(
            path,
            "cell frequency must be finite and positive",
        ));
    }
    let misc = image.misc_info();
    let sampling = required_f64(&misc, "Sampling", path)?;
    if sampling.fract() != 0.0 || sampling < 1.0 || sampling > f64::from(u16::MAX) {
        return Err(cache_error(path, "Sampling must be a positive integer"));
    }
    let support = [
        required_support(&misc, "Xsupport", path)?,
        required_support(&misc, "Ysupport", path)?,
    ];
    let mueller = required_i32(&misc, "MuellerElement", path)?;
    let mueller = u32::try_from(mueller)
        .ok()
        .filter(|element| *element < MUELLER_ELEMENTS)
        .ok_or_else(|| cache_error(path, "MuellerElement must lie in 0..16"))?;
    let w_value = required_f64(&misc, "WValue", path)?;
    let w_increment = required_f64(&misc, "WIncr", path)?;
    let pa_deg = required_f64(&misc, "ParallacticAngle", path)?;
    if !w_value.is_finite()
        || w_value < 0.0
        || !w_increment.is_finite()
        || w_increment < 0.0
        || !pa_deg.is_finite()
    {
        return Err(cache_error(
            path,
            "WValue, WIncr and ParallacticAngle must be finite and non-negative",
        ));
    }
    let sampling = sampling as u16;
    for axis in 0..2 {
        if (2 * usize::from(support[axis]) + 1) * usize::from(sampling) > shape[axis] {
            return Err(cache_error(path, "support does not fit the cell image"));
        }
    }
    // Native cells carry the working sky increment they were generated on;
    // CASA's own caches do not.
    let sky_increment_rad = match misc.get("CasaRsSkyIncrement") {
        Some(Value::Scalar(ScalarValue::Float64(value))) => Some(*value),
        _ => None,
    };
    if sky_increment_rad.is_some_and(|value| !value.is_finite() || value <= 0.0) {
        return Err(cache_error(
            path,
            "CasaRsSkyIncrement must be finite and positive",
        ));
    }
    let working_size = match misc.get("CasaRsWorkingSize") {
        Some(Value::Scalar(ScalarValue::Int32(value))) if *value > 0 => Some(*value as usize),
        Some(_) => {
            return Err(cache_error(path, "CasaRsWorkingSize must be positive"));
        }
        None => None,
    };
    let working_field = sky_increment_rad
        .zip(working_size)
        .map(|(increment, size)| increment * size as f64);
    let rotatable = matches!(
        coordinates.coordinate(0),
        CoordinateModel::Linear(linear) if linear.pc_matrix().shape() == [2, 2]
            && linear.pc_matrix()[[0, 0]] == 1.0
            && linear.pc_matrix()[[0, 1]] == 0.0
            && linear.pc_matrix()[[1, 0]] == 0.0
            && linear.pc_matrix()[[1, 1]] == 1.0
    );
    Ok(CellHeader {
        path: path.to_path_buf(),
        shape: [shape[0], shape[1]],
        sampling,
        support,
        mueller,
        w_value,
        w_increment,
        pa_deg,
        frequency_hz,
        working_field_rad: working_field,
        rotatable,
    })
}

fn required_support(record: &RecordValue, name: &str, path: &Path) -> Result<u16, AwCatalogError> {
    let value = required_i32(record, name, path)?;
    u16::try_from(value)
        .ok()
        .filter(|support| *support > 0)
        .ok_or_else(|| cache_error(path, format!("{name} must be positive")))
}

pub(super) fn required_f64(
    record: &RecordValue,
    name: &str,
    path: &Path,
) -> Result<f64, AwCatalogError> {
    match record.get(name) {
        Some(Value::Scalar(ScalarValue::Float64(value))) => Ok(*value),
        Some(Value::Scalar(ScalarValue::Float32(value))) => Ok(f64::from(*value)),
        Some(value) => Err(cache_error(
            path,
            format!("{name} must be floating point, got {value:?}"),
        )),
        None => Err(cache_error(path, format!("missing miscinfo field {name}"))),
    }
}

pub(super) fn required_i32(
    record: &RecordValue,
    name: &str,
    path: &Path,
) -> Result<i32, AwCatalogError> {
    match record.get(name) {
        Some(Value::Scalar(ScalarValue::Int32(value))) => Ok(*value),
        Some(Value::Scalar(ScalarValue::Int64(value))) => i32::try_from(*value)
            .map_err(|_| cache_error(path, format!("{name} is outside i32 range"))),
        Some(value) => Err(cache_error(
            path,
            format!("{name} must be integer, got {value:?}"),
        )),
        None => Err(cache_error(path, format!("missing miscinfo field {name}"))),
    }
}

/// Read the pixels of `header`'s image as a `[y][x]` plane, x fastest.
fn read_plane(header: &CellHeader) -> Result<Vec<Complex32>, AwCatalogError> {
    let image = PagedImage::<Complex32>::open(&header.path)
        .map_err(|error| cache_error(&header.path, format!("cannot open: {error}")))?;
    let pixels = image
        .get()
        .map_err(|error| cache_error(&header.path, format!("cannot read: {error}")))?;
    let [nx, ny] = header.shape;
    if pixels.shape() != [nx, ny, 1, 1] {
        return Err(cache_error(
            &header.path,
            "cell image changed shape since open",
        ));
    }
    let mut plane = Vec::with_capacity(nx * ny);
    for y in 0..ny {
        for x in 0..nx {
            plane.push(pixels[[x, y, 0, 0]]);
        }
    }
    Ok(plane)
}

/// Read one cell image's pixels and verify that every sample is finite, then
/// immediately drop the pixel buffer.
pub(super) fn read_plane_checked(header: &CellHeader) -> Result<(), AwCatalogError> {
    let plane = read_plane(header)?;
    if plane.iter().any(|value| !value.is_finite()) {
        return Err(cache_error(&header.path, "cell pixels must be finite"));
    }
    Ok(())
}

/// Load one group's persisted imaging and weight cells and tile them at
/// each kind's largest support. CASA normalizes the cells while generating
/// them; `CFCache::getCFParams` reads their saved pixels as-is.
pub(super) fn load_group(
    cells: &[CellFiles],
    group: &Group,
    sampling: u16,
    rotation_rad: f64,
    legacy_prediction_origin: bool,
) -> Result<Loaded, AwCatalogError> {
    let rotation = (rotation_rad != 0.0).then(|| pixel_rotation(rotation_rad));
    let build = |select: fn(&CellFiles) -> &CellHeader,
                 half: [u16; 2]|
     -> Result<Arc<DenseCell>, AwCatalogError> {
        let headers = cells.iter().map(select).collect::<Vec<_>>();
        let mut planes = Vec::with_capacity(headers.len());
        for header in &headers {
            let mut plane = read_plane(header)?;
            if plane.iter().any(|value| !value.is_finite()) {
                return Err(cache_error(&header.path, "cell pixels must be finite"));
            }
            if let Some(matrix) = rotation {
                plane = regrid_complex_plane(&plane, header.shape, matrix);
            }
            planes.push((plane, header.shape, header.support));
        }
        Ok(Arc::new(dense_cell_padded(
            &planes,
            half,
            sampling,
            legacy_prediction_origin,
        )))
    };
    Ok(Loaded {
        imaging: build(|cell| &cell.imaging, group.imaging_half_support)?,
        weight: build(|cell| &cell.weight, group.weight_half_support)?,
        last_use: 0,
    })
}

/// The pixel a cell's taps are read about (`AWVisResampler::DataToGrid`
/// and `GridToData`'s `convOrigin`): `shape/2` when both extents are even,
/// else `shape/2 + 1` on both axes. CASA's own crops are even
/// (`AWConvFunc::resizeCF`), but caches older CASA wrote hold odd cells,
/// centred and area-normalised at `shape/2`; CASA grids them one fine
/// sample off that centre, and so does casa-rs.
pub(super) fn convolution_origin(shape: [usize; 2]) -> [i64; 2] {
    let odd = !(shape[0].is_multiple_of(2) && shape[1].is_multiple_of(2));
    shape.map(|extent| (extent / 2 + usize::from(odd)) as i64)
}

/// The dense cell of `planes` (each `[y][x]` with its own declared half
/// support) at `half` taps each side: tap `k` at fine offset `off` reads
/// pixel `origin + k·sampling + off` about the plane's
/// [`convolution_origin`] (`accumulateToGrid.inc`:
/// `convOrigin + (Int)(sampling·ix + off)`), zero outside the plane and
/// beyond the plane's own support (`AWVisResampler` takes the support per
/// Mueller cell; the crop buffer around it is not part of the kernel).
pub(super) fn dense_cell_padded(
    planes: &[(Vec<Complex32>, [usize; 2], [u16; 2])],
    half: [u16; 2],
    sampling: u16,
    legacy_prediction_origin: bool,
) -> DenseCell {
    let support = [2 * half[0] + 1, 2 * half[1] + 1];
    let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
    let rows = CellLocation::fine_rows(sampling);
    let fine_half = i64::from(CellLocation::fine_centre(sampling));
    let mut data = Vec::with_capacity(rows * rows * planes.len() * sx * sy);
    for oy in 0..rows {
        let off_y = oy as i64 - fine_half;
        for ox in 0..rows {
            let off_x = ox as i64 - fine_half;
            for (plane, shape, plane_half) in planes {
                let origin = if legacy_prediction_origin {
                    shape.map(|extent| (extent / 2) as i64 - 1)
                } else {
                    convolution_origin(*shape)
                };
                for iy in 0..sy {
                    let ky = iy as i64 - i64::from(half[1]);
                    let y = origin[1] + ky * i64::from(sampling) + off_y;
                    for ix in 0..sx {
                        let kx = ix as i64 - i64::from(half[0]);
                        let x = origin[0] + kx * i64::from(sampling) + off_x;
                        let inside = kx.abs() <= i64::from(plane_half[0])
                            && ky.abs() <= i64::from(plane_half[1])
                            && x >= 0
                            && y >= 0
                            && (x as usize) < shape[0]
                            && (y as usize) < shape[1];
                        data.push(if inside {
                            plane[y as usize * shape[0] + x as usize]
                        } else {
                            Complex32::default()
                        });
                    }
                }
            }
        }
    }
    DenseCell::new(
        data.into_boxed_slice(),
        support,
        sampling,
        u8::try_from(planes.len()).expect("Mueller planes fit u8"),
    )
}

/// Nominal CASA VLA/EVLA band name (`EVLAAperture::getVLABandName`).
pub(super) fn vla_band_name(telescope: &str, frequency_hz: f64) -> &'static str {
    if telescope == "VLA" {
        if (0.9e9..=2.0e9).contains(&frequency_hz) {
            "VLA_L"
        } else if (4.5e9..=5.0e9).contains(&frequency_hz) {
            "VLA_C"
        } else {
            ""
        }
    } else if (0.9e9..=2.0e9).contains(&frequency_hz) {
        "EVLA_L"
    } else if (2.0e9..=4.0e9).contains(&frequency_hz) {
        "EVLA_S"
    } else if (4.0e9..=8.0e9).contains(&frequency_hz) {
        "EVLA_C"
    } else {
        ""
    }
}

/// The misc info `CFCell::makePersistent` writes.
pub(super) struct CellMisc<'a> {
    pub(super) sampling: f64,
    pub(super) pa_deg: f64,
    pub(super) mueller: usize,
    pub(super) w_value: f64,
    pub(super) w_increment: f64,
    pub(super) conjugate_frequency: f64,
    pub(super) conjugate_mueller: u32,
    pub(super) diameter_m: f64,
    pub(super) telescope: &'a str,
    pub(super) band_name: &'a str,
    pub(super) rotationally_symmetric: bool,
    pub(super) legacy_coordinates: Option<(&'a str, &'a SpectralCoordinate)>,
    /// The working sky increment and size the cell was generated on:
    /// private keys (`CasaRsSkyIncrement`, `CasaRsWorkingSize`) the loader
    /// checks against the image geometry so a cache is never reused for
    /// another one.
    pub(super) sky_increment_rad: f64,
    pub(super) working_size: usize,
}

/// Build an image directory at a private staging sibling and publish it to
/// `path` atomically, removing the staging directory on any failure.
pub(super) fn write_staged_dir(
    path: &Path,
    build: impl FnOnce(&Path, &str) -> Result<(), String>,
) -> Result<(), AwCatalogError> {
    let write_error = |detail: String| AwCatalogError::Write {
        path: path.to_path_buf(),
        detail,
    };
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_string();
    let staging = path.with_file_name(format!("{STAGING_PREFIX}{name}"));
    if staging.exists() {
        std::fs::remove_dir_all(&staging)
            .map_err(|error| write_error(format!("cannot clear a staged image: {error}")))?;
    }
    if let Err(detail) = build(&staging, &name) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(write_error(detail));
    }
    // A cell being replaced moves aside in one rename, so its name never
    // names a half-removed image either.
    let replaced = path.with_file_name(format!("{STAGING_PREFIX}replaced-{name}"));
    if replaced.exists() {
        let _ = std::fs::remove_dir_all(&replaced);
    }
    if path.exists() {
        std::fs::rename(path, &replaced)
            .map_err(|error| write_error(format!("cannot replace: {error}")))?;
    }
    if let Err(error) = std::fs::rename(&staging, path) {
        if replaced.exists() {
            let _ = std::fs::rename(&replaced, path);
        }
        let _ = std::fs::remove_dir_all(&staging);
        return Err(write_error(format!(
            "cannot publish the staged image: {error}"
        )));
    }
    if replaced.exists() {
        std::fs::remove_dir_all(&replaced)
            .map_err(|error| write_error(format!("cannot remove the replaced image: {error}")))?;
    }
    Ok(())
}

/// Write one generated plane as a CASA cell image (`CFCell::makePersistent`
/// with `SynthesisUtils::makeFTCoordSys`'s UU/VV coordinate) at `path`.
/// The image is built under [`STAGING_PREFIX`] beside it and renamed to
/// `path` only once saved, so `path` names either nothing or a complete
/// image, whenever the write stops (#739 review).
pub(super) fn write_cell(
    path: &Path,
    plane: &NativeAwPlane<'_>,
    frequency_hz: f64,
    grid: casa_imaging_model::NativeAwGrid,
    misc: &CellMisc<'_>,
) -> Result<(), AwCatalogError> {
    write_staged_dir(path, |staging, name| {
        build_cell(staging, name, Some(plane), frequency_hz, grid, misc)
    })
}

/// Write one dry-grid blank `[2, 2, 1, 1]` CASA CF stub (`CFCell::makePersistent`
/// with empty pixel storage and `Xsupport = Ysupport = grid.size`) at `path`.
pub(super) fn write_blank_cell(
    path: &Path,
    frequency_hz: f64,
    grid: casa_imaging_model::NativeAwGrid,
    misc: &CellMisc<'_>,
) -> Result<(), AwCatalogError> {
    write_staged_dir(path, |staging, name| {
        build_cell(staging, name, None, frequency_hz, grid, misc)
    })
}

/// Build the cell image of [`write_cell`] or [`write_blank_cell`] at `path`,
/// its misc info naming it `name`.
fn build_cell(
    path: &Path,
    name: &str,
    plane: Option<&NativeAwPlane<'_>>,
    frequency_hz: f64,
    grid: casa_imaging_model::NativeAwGrid,
    misc: &CellMisc<'_>,
) -> Result<(), String> {
    let write_error = |detail: String| detail;
    let (side, support, ref_pixel) = match plane {
        Some(plane) => (plane.size, plane.support, (plane.size / 2) as f64),
        None => (2, grid.size, (grid.size / 2) as f64),
    };
    // `SynthesisUtils::makeFTCoordSys`: the uv pixel step is
    // `1 / (working_size * working_sky_increment) = 1 / (oversampling * sky_nx * sky_cell)`.
    let uv_increment = if misc.legacy_coordinates.is_some() {
        grid.sky_increment_rad
            .map(|cell| 1.0 / (side as f64 * cell))
    } else {
        let increment = 1.0 / (grid.size as f64 * grid.sky_increment_rad[1].abs());
        [-increment, increment]
    };
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(
        LinearCoordinate::new(
            2,
            vec!["UU".to_string(), "VV".to_string()],
            vec!["lambda".to_string(), "lambda".to_string()],
        )
        .with_reference_value(vec![0.0, 0.0])
        .with_reference_pixel(vec![ref_pixel, ref_pixel])
        .with_increment(uv_increment.to_vec()),
    );
    let first_hand = misc.legacy_coordinates.map_or(misc.mueller == 0, |_| {
        misc.conjugate_mueller == StokesType::LL as u32
    });
    coordinates.add_coordinate(StokesCoordinate::new(vec![if first_hand {
        StokesType::RR
    } else {
        StokesType::LL
    }]));
    if let Some((_, spectral)) = misc.legacy_coordinates {
        coordinates.add_coordinate(spectral.clone());
        let mut record = coordinates.to_record();
        let reference = spectral
            .value_from_hz(frequency_hz)
            .map_err(|error| error.to_string())?;
        coordinates = CoordinateSystem::set_reference_value_in_record(&mut record, 3, reference)
            .map_err(|error| error.to_string())?
            .0;
    } else {
        coordinates.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            frequency_hz,
            1.0,
            0.0,
            frequency_hz,
        ));
    }
    let mut image = PagedImage::<Complex32>::create(vec![side, side, 1, 1], coordinates, path)
        .map_err(|error| write_error(format!("cannot create: {error}")))?;
    let mut pixels = ndarray::ArrayD::<Complex32>::zeros(ndarray::IxDyn(&[side, side, 1, 1]));
    if let Some(plane) = plane {
        for y in 0..side {
            for x in 0..side {
                pixels[[x, y, 0, 0]] = plane.values[y * side + x];
            }
        }
    }
    image
        .put_slice(&pixels, &[0, 0, 0, 0])
        .map_err(|error| write_error(format!("cannot write pixels: {error}")))?;
    let field = |name: &str, value: ScalarValue| RecordField::new(name, Value::Scalar(value));
    let band = misc
        .legacy_coordinates
        .map_or(misc.band_name, |(band, _)| band);
    image
        .set_misc_info(RecordValue::new(vec![
            field("Xsupport", ScalarValue::Int32(support as i32)),
            field("Ysupport", ScalarValue::Int32(support as i32)),
            // CASA `CFBuffer::setParams` reads `Sampling` and `Diameter` as `Float`.
            field("Sampling", ScalarValue::Float32(misc.sampling as f32)),
            field("ParallacticAngle", ScalarValue::Float64(misc.pa_deg)),
            field("MuellerElement", ScalarValue::Int32(misc.mueller as i32)),
            field("WValue", ScalarValue::Float64(misc.w_value)),
            field("WIncr", ScalarValue::Float64(misc.w_increment)),
            field("Name", ScalarValue::String(name.to_string())),
            field("ConjFreq", ScalarValue::Float64(misc.conjugate_frequency)),
            field(
                "ConjPoln",
                ScalarValue::Int32(misc.conjugate_mueller as i32),
            ),
            field("TelescopeName", ScalarValue::String(misc.telescope.into())),
            field("BandName", ScalarValue::String(band.into())),
            field("Diameter", ScalarValue::Float32(misc.diameter_m as f32)),
            field("OpCode", ScalarValue::Bool(misc.rotationally_symmetric)),
            field(
                "CasaRsSkyIncrement",
                ScalarValue::Float64(misc.sky_increment_rad),
            ),
            field(
                "CasaRsWorkingSize",
                ScalarValue::Int32(
                    i32::try_from(misc.working_size)
                        .map_err(|_| write_error("working size exceeds i32".to_string()))?,
                ),
            ),
        ]))
        .map_err(|error| write_error(format!("cannot write misc info: {error}")))?;
    image
        .save()
        .map_err(|error| write_error(format!("cannot save: {error}")))?;
    Ok(())
}
