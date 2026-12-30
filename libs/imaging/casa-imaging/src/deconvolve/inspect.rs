// SPDX-License-Identifier: LGPL-3.0-or-later

//! On-disk image discovery and metadata validation for `deconvolve` (#2698).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_coordinates::{CoordinateModel, CoordinateSystem, CoordinateType, StokesType};
use casa_core::measures::frequency::FrequencyRef;
use casa_images::PagedImage;
use casa_imaging_deconvolution::{PlaneShape, RestoringBeam, Support};
use casa_imaging_model::{DirectionCoordinateSpec, PolarizationCoordinate};
use casa_imaging_products::SavedMosaicBeam;
use casa_imaging_runtime::Reservation;

use crate::compile::ImageSpectralCoordinate;
use crate::compile::domains::direction_model_spec;
use crate::restart::{Family, complete_psf_beams, product_path, residual_pixel_beams};
use crate::{ImagingRequest, RunContext, SpecMode, UseMask};

use super::memory::{admit_resident_and_scratch, residual_mask_bytes};
use super::run::{CACHE_BYTES, DEFAULT_REST_FREQUENCY_HZ, DeconvolveError};

pub(super) struct InspectedImages {
    pub(super) family: Family,
    pub(super) shape: [usize; 2],
    pub(super) polarizations: usize,
    pub(super) channels: usize,
    pub(super) stokes: Vec<PolarizationCoordinate>,
    pub(super) direction: DirectionCoordinateSpec,
    pub(super) spectral: ImageSpectralCoordinate,
    pub(super) coordinates: CoordinateSystem,
    pub(super) object_name: String,
    pub(super) telescope: String,
    pub(super) psf_beams: Option<Arc<[RestoringBeam]>>,
    pub(super) psf_pixel_beams: Option<Arc<[RestoringBeam]>>,
    pub(super) mask_beams: Option<Arc<[RestoringBeam]>>,
    pub(super) saved_pb: Option<SavedMosaicBeam>,
    pub(super) residual_masks: Vec<Option<Support>>,
    pub(super) _residual_mask_charge: Reservation,
    pub(super) saved_residual_mask_bytes: Option<u64>,
    pub(super) read_cache_bytes: u64,
    pub(super) model_paths: Vec<Option<PathBuf>>,
    pub(super) has_existing_model: bool,
}

pub(super) fn inspect_images(
    imaging: &ImagingRequest,
    context: &RunContext,
) -> Result<InspectedImages, DeconvolveError> {
    let prefix = &imaging.imagename;
    let family = Family::of(imaging);

    for base in ["psf", "residual"] {
        for name in family.names(base) {
            let path = product_path(prefix, &name);
            if !path.exists() {
                return Err(DeconvolveError::MissingInputImage { path });
            }
        }
    }
    if imaging.usemask == UseMask::User {
        for mask_path in &imaging.mask_images {
            if !mask_path.exists() {
                return Err(DeconvolveError::MissingMaskImage {
                    path: mask_path.clone(),
                });
            }
        }
    }

    let model_names = family.names("model");
    let model_paths: Vec<Option<PathBuf>> = model_names
        .iter()
        .map(|name| {
            let path = product_path(prefix, name);
            path.exists().then_some(path)
        })
        .collect();
    let has_existing_model = model_paths.iter().any(Option::is_some);
    for (term, existing_opt) in model_paths.iter().enumerate() {
        if let Some(existing) = existing_opt
            && imaging
                .startmodel
                .get(term)
                .and_then(Option::as_ref)
                .is_some()
        {
            return Err(DeconvolveError::StartModelWithExistingModel {
                path: existing.clone(),
            });
        }
    }

    let principal_res_path = product_path(prefix, &family.names("residual")[0]);
    let res_header = PagedImage::<f32>::read_header(&principal_res_path, CACHE_BYTES)?;
    let &[nx, ny, polarizations, channels] = res_header.shape.as_slice() else {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "{principal_res_path:?} must be 4-dimensional, found shape {:?}",
                res_header.shape
            ),
        });
    };
    validate_image_axes(&res_header.coordinates, &principal_res_path)?;
    if matches!(family, Family::Taylor { .. }) && channels != 1 {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "mtmfs requires single-plane Taylor images; {principal_res_path:?} has {channels} channels"
            ),
        });
    }
    let expected_shape = [nx, ny, polarizations, channels];
    let mut read_cache_bytes = (res_header.read_buffer_bytes as u64).max(CACHE_BYTES as u64);

    for base in ["psf", "residual"] {
        for name in family.names(base) {
            let path = product_path(prefix, &name);
            let hdr = PagedImage::<f32>::read_header(&path, CACHE_BYTES)?;
            validate_shape_and_axes(&hdr.shape, &hdr.coordinates, &path, expected_shape)?;
            read_cache_bytes = read_cache_bytes.max(hdr.read_buffer_bytes as u64);
        }
    }
    for path in model_paths.iter().flatten() {
        let hdr = PagedImage::<f32>::read_header(path, CACHE_BYTES)?;
        validate_shape_and_axes(&hdr.shape, &hdr.coordinates, path, expected_shape)?;
        read_cache_bytes = read_cache_bytes.max(hdr.read_buffer_bytes as u64);
    }

    let coordinates = res_header.coordinates;
    let obs_info = coordinates.obs_info().clone();
    let direction_idx = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| DeconvolveError::InvalidImage {
            reason: "residual image has no direction coordinate".into(),
        })?;
    let direction = direction_model_spec(coordinates.coordinate(direction_idx))?;
    let stokes = extract_stokes(&coordinates)?;
    if stokes.len() != polarizations {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "residual image Stokes axis has {} entries, shape has {polarizations}",
                stokes.len()
            ),
        });
    }
    let spectral = extract_spectral(&coordinates, channels);

    let info = res_header.image_info;
    let object_name = info.object_name.clone();
    let telescope = obs_info.telescope.clone();

    let cell_rad = direction.increment_rad()[1]
        .abs()
        .max(direction.increment_rad()[0].abs());
    let mask_beams = residual_pixel_beams(&info.beam_set, channels, polarizations, cell_rad)
        .map_err(|reason| DeconvolveError::InvalidImage { reason })?;

    let masks = read_residual_masks(
        &principal_res_path,
        res_header.default_mask_name.is_some(),
        res_header.read_buffer_bytes,
        [nx, ny],
        channels,
        polarizations,
        context,
    )?;

    let psf_path = product_path(prefix, &family.names("psf")[0]);
    let psf_header = PagedImage::<f32>::read_header(&psf_path, CACHE_BYTES)?;
    let psf_beams = complete_psf_beams(&psf_header.image_info.beam_set, channels, polarizations)
        .map_err(|e| DeconvolveError::InvalidImage {
            reason: e.to_string(),
        })?;
    let psf_pixel_beams = psf_beams
        .as_ref()
        .map(|beams| {
            beams
                .iter()
                .map(|b| {
                    RestoringBeam::new(
                        b.major_fwhm_rad() / cell_rad,
                        b.minor_fwhm_rad() / cell_rad,
                        b.position_angle_rad(),
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Vec::into_boxed_slice)
                .map(Arc::from)
        })
        .transpose()
        .map_err(|e| DeconvolveError::InvalidImage {
            reason: e.to_string(),
        })?;

    let pb_name = family
        .names("pb")
        .into_iter()
        .next()
        .unwrap_or_else(|| "pb".to_string());
    let pb_path = product_path(prefix, &pb_name);
    let needs_pb = imaging.nsigma > 0.0 || imaging.usemask == UseMask::Pb || imaging.pbmask > 0.0;
    let saved_pb = if pb_path.exists() {
        let pb_header = PagedImage::<f32>::read_header(&pb_path, CACHE_BYTES)?;
        validate_shape_and_axes(
            &pb_header.shape,
            &pb_header.coordinates,
            &pb_path,
            expected_shape,
        )?;
        let _pb_charge = super::memory::admit_scratch(
            context,
            "primary beam",
            pb_header.read_buffer_bytes as u64,
        )?;
        let pb_img = PagedImage::<f32>::open_with_cache(&pb_path, CACHE_BYTES)?;
        Some(SavedMosaicBeam::new(&pb_path, &pb_img)?)
    } else if needs_pb {
        return Err(DeconvolveError::MissingPrimaryBeam { path: pb_path });
    } else {
        None
    };

    Ok(InspectedImages {
        family,
        shape: [nx, ny],
        polarizations,
        channels,
        stokes,
        direction,
        spectral,
        coordinates,
        object_name,
        telescope,
        psf_beams,
        psf_pixel_beams,
        mask_beams,
        saved_pb,
        residual_masks: masks.planes,
        _residual_mask_charge: masks.charge,
        saved_residual_mask_bytes: masks.saved_bytes,
        read_cache_bytes,
        model_paths,
        has_existing_model,
    })
}

struct ResidualMasks {
    planes: Vec<Option<Support>>,
    charge: Reservation,
    saved_bytes: Option<u64>,
}

fn read_residual_masks(
    path: &Path,
    has_default_mask: bool,
    read_buffer_bytes: usize,
    [nx, ny]: [usize; 2],
    channels: usize,
    polarizations: usize,
    context: &RunContext,
) -> Result<ResidualMasks, DeconvolveError> {
    if !has_default_mask {
        return Ok(ResidualMasks {
            planes: Vec::new(),
            charge: Reservation::none(),
            saved_bytes: None,
        });
    }
    let (retained, transient) = residual_mask_bytes([nx, ny], channels, polarizations, true);
    let mut charge = if retained > 0 {
        admit_resident_and_scratch(
            context,
            "residual mask",
            retained,
            transient.saturating_add(read_buffer_bytes as u64),
        )?
    } else {
        Reservation::none()
    };
    let mut planes = Vec::new();
    if polarizations == 1 {
        let res_img = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
        planes.reserve_exact(channels);
        for ch in 0..channels {
            let slice = res_img.get_mask_slice(&[0, 0, 0, ch], &[nx, ny, 1, 1], &[1; 4])?;
            planes.push(
                slice.map(|m| Support::new(PlaneShape::new(nx, ny), m.iter().copied().collect())),
            );
        }
        charge.retain(retained);
    }
    Ok(ResidualMasks {
        planes,
        charge,
        saved_bytes: Some((nx * ny * 4) as u64),
    })
}

fn validate_shape_and_axes(
    shape: &[usize],
    coordinates: &CoordinateSystem,
    path: &Path,
    expected_shape: [usize; 4],
) -> Result<(), DeconvolveError> {
    if shape != expected_shape {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "{path:?} has a shape mismatch: {shape:?}, expected {expected_shape:?}"
            ),
        });
    }
    validate_image_axes(coordinates, path)
}

fn validate_image_axes(coordinates: &CoordinateSystem, path: &Path) -> Result<(), DeconvolveError> {
    let direction_axes = coordinates
        .find_coordinate(CoordinateType::Direction)
        .and_then(|idx| coordinates.coordinate_pixel_axes(idx));
    if direction_axes.as_deref() != Some(&[Some(0), Some(1)]) {
        return Err(DeconvolveError::InvalidImage {
            reason: format!(
                "{path:?} has a coordinate system mismatch: expected Direction on axes [0, 1], found {direction_axes:?}"
            ),
        });
    }
    if let Some(stokes_idx) = coordinates.find_coordinate(CoordinateType::Stokes) {
        let stokes_axes = coordinates.coordinate_pixel_axes(stokes_idx);
        if stokes_axes.as_deref() != Some(&[Some(2)]) {
            return Err(DeconvolveError::InvalidImage {
                reason: format!(
                    "{path:?} has a coordinate system mismatch: expected Stokes on axis 2, found {stokes_axes:?}"
                ),
            });
        }
    }
    if let Some(spec_idx) = coordinates.find_coordinate(CoordinateType::Spectral) {
        let spec_axes = coordinates.coordinate_pixel_axes(spec_idx);
        if spec_axes.as_deref() != Some(&[Some(3)]) {
            return Err(DeconvolveError::InvalidImage {
                reason: format!(
                    "{path:?} has a coordinate system mismatch: expected Spectral on axis 3, found {spec_axes:?}"
                ),
            });
        }
    }
    Ok(())
}

pub(super) fn configure_imaging_from_disk(
    imaging: &mut ImagingRequest,
    inspected: &InspectedImages,
) {
    imaging.imsize = inspected.shape;
    imaging.stokes = inspected.stokes.clone();
    imaging.specmode = if matches!(inspected.family, Family::Single) && inspected.channels > 1 {
        SpecMode::Cube
    } else {
        SpecMode::Mfs
    };
}

fn extract_stokes(
    coordinates: &CoordinateSystem,
) -> Result<Vec<PolarizationCoordinate>, DeconvolveError> {
    let Some(idx) = coordinates.find_coordinate(CoordinateType::Stokes) else {
        return Ok(vec![PolarizationCoordinate::StokesI]);
    };
    let CoordinateModel::Stokes(stokes) = coordinates.coordinate(idx) else {
        return Ok(vec![PolarizationCoordinate::StokesI]);
    };
    stokes
        .stokes()
        .iter()
        .map(|s| match s {
            StokesType::I => Ok(PolarizationCoordinate::StokesI),
            StokesType::Q => Ok(PolarizationCoordinate::StokesQ),
            StokesType::U => Ok(PolarizationCoordinate::StokesU),
            StokesType::V => Ok(PolarizationCoordinate::StokesV),
            StokesType::RR => Ok(PolarizationCoordinate::CircularRr),
            StokesType::RL => Ok(PolarizationCoordinate::CircularRl),
            StokesType::LR => Ok(PolarizationCoordinate::CircularLr),
            StokesType::LL => Ok(PolarizationCoordinate::CircularLl),
            StokesType::XX => Ok(PolarizationCoordinate::LinearXx),
            StokesType::XY => Ok(PolarizationCoordinate::LinearXy),
            StokesType::YX => Ok(PolarizationCoordinate::LinearYx),
            StokesType::YY => Ok(PolarizationCoordinate::LinearYy),
            other => Err(DeconvolveError::InvalidImage {
                reason: format!("unsupported Stokes axis value {other:?}"),
            }),
        })
        .collect()
}

fn extract_spectral(coordinates: &CoordinateSystem, channels: usize) -> ImageSpectralCoordinate {
    let Some(idx) = coordinates.find_coordinate(CoordinateType::Spectral) else {
        return ImageSpectralCoordinate {
            frequency_reference: FrequencyRef::LSRK,
            reference_frequency_hz: DEFAULT_REST_FREQUENCY_HZ,
            increment_hz: 1.0e6,
            channel_table_hz: None,
            rest_frequency_hz: DEFAULT_REST_FREQUENCY_HZ,
            additional_rest_frequencies_hz: Vec::new(),
            undefined_frame: false,
        };
    };
    let CoordinateModel::Spectral(spec) = coordinates.coordinate(idx) else {
        unreachable!("CoordinateType::Spectral must hold CoordinateModel::Spectral");
    };
    let ref_freq = spec
        .world_frequency_hz(0.0)
        .unwrap_or(DEFAULT_REST_FREQUENCY_HZ);
    let inc = spec
        .world_increment_hz()
        .ok()
        .filter(|v| v.is_finite() && *v != 0.0)
        .unwrap_or(1.0e6);
    let rest_freqs = spec.rest_frequencies();
    let primary_rest = rest_freqs
        .first()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(DEFAULT_REST_FREQUENCY_HZ);
    let additional = rest_freqs.iter().skip(1).copied().collect();
    let table = if !spec.has_linear_mapping() && channels > 1 {
        (0..channels)
            .map(|ch| spec.world_frequency_hz(ch as f64))
            .collect::<Result<Vec<_>, _>>()
            .ok()
    } else {
        None
    };
    ImageSpectralCoordinate {
        frequency_reference: spec.frequency_ref(),
        reference_frequency_hz: ref_freq,
        increment_hz: inc,
        channel_table_hz: table,
        rest_frequency_hz: primary_rest,
        additional_rest_frequencies_hz: additional,
        undefined_frame: spec.has_undefined_frame(),
    }
}
