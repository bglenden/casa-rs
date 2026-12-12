// SPDX-License-Identifier: LGPL-3.0-or-later
//! Spectral reference frame conversion (`imreframe`).

use std::path::{Path, PathBuf};
use std::str::FromStr;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, SpectralCoordinate,
};
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::position::MPosition;
use casa_core::measures::{MeasFrame, MeasuresProvider};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{RecordValue, ScalarValue, Value};
use casa_images::resample::{RegridMethod, RegridPixel};
use casa_images::{ImageError, ImageInterface, PagedImage};
use casa_lattices::TiledShape;
use std::sync::Arc;

use crate::regrid::{Regridded, regrid_spectral_positions};
use crate::tool::beams::image_info;
use crate::tool::metadata::set_coordinate_record;
use crate::tool::subimage::{SubimageRequest, extract_subimage};
use crate::tool::{AttachedImage, ImageHandle};
use crate::with_image_storage as with_storage;

/// Parameters for the CASA `imreframe` task.
#[derive(Debug, Clone, Default)]
pub struct ImreframeRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Output image path. If empty or identical to `imagename`, updates `imagename` in-place.
    pub output: PathBuf,
    /// Target spectral reference frame (`""`, `"lsrk"`, `"lsrd"`, `"bary"`, `"geo"`, `"topo"`, `"galacto"`, `"lgroup"`, `"cmb"`).
    pub outframe: String,
    /// Optional UTC epoch override (triggers regridding when `outframe` is `"topo"` or `"geo"`).
    pub epoch: String,
    /// Optional rest frequency quantity string (default unit `"Hz"`).
    pub restfreq: String,
}

/// Summary returned by [`imreframe`].
#[derive(Debug, Clone)]
pub struct ImreframeOutcome {
    /// Output image path updated or created on disk.
    pub output: PathBuf,
    /// Resulting world frequency reference frame name.
    pub frame: String,
    /// Whether pixel interpolation (`regrid`) was performed.
    pub regridded: bool,
}

/// Convert or regrid the spectral reference frame of an image (`imreframe`).
///
/// # Errors
/// Returns an error if the image cannot be opened, has no spectral axis,
/// receives an invalid frame/epoch/restfreq, or fails I/O or measures lookup.
pub fn imreframe(
    request: &ImreframeRequest,
    measures: Option<Arc<dyn MeasuresProvider>>,
) -> Result<ImreframeOutcome, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "imagename must be specified".into(),
        ));
    }
    let outframe_trimmed = request.outframe.trim();
    let target_ref = if outframe_trimmed.is_empty() {
        None
    } else {
        Some(parse_outframe(outframe_trimmed)?)
    };
    let epoch_trimmed = request.epoch.trim();
    let restfreq_trimmed = request.restfreq.trim();
    let in_place =
        request.output.as_os_str().is_empty() || paths_match(&request.imagename, &request.output);
    let need_regrid = matches!(target_ref, Some(FrequencyRef::TOPO | FrequencyRef::GEO))
        && !epoch_trimmed.is_empty();

    let parsed_epoch = if epoch_trimmed.is_empty() {
        None
    } else {
        Some(parse_utc_epoch(epoch_trimmed)?)
    };
    let parsed_restfreq_hz = if restfreq_trimmed.is_empty() {
        None
    } else {
        Some(parse_frequency_hz(restfreq_trimmed)?)
    };

    let attached = AttachedImage::open(&request.imagename).map_err(tool_to_image_error)?;
    let mut coords = {
        let handle = attached.lock();
        handle.coordinates().clone()
    };
    let Some(spectral_coord_idx) = coords.find_coordinate(CoordinateType::Spectral) else {
        return Err(ImageError::CasaSelection(
            "Could not find spectral axis".into(),
        ));
    };
    let spectral_pixel_axis = coords
        .coordinate_pixel_axes(spectral_coord_idx)
        .and_then(|axes| axes.into_iter().flatten().next())
        .ok_or_else(|| ImageError::CasaSelection("Could not find spectral axis".into()))?;

    let frame = build_meas_frame(&coords, parsed_epoch.as_ref(), measures)?;
    if let Some(epoch) = parsed_epoch {
        coords.obs_info_mut().date = Some(epoch);
    }

    let old_spectral = match coords.coordinate(spectral_coord_idx) {
        CoordinateModel::Spectral(spec) => spec.as_ref().clone(),
        _ => unreachable!("checked spectral coordinate"),
    };

    if !need_regrid {
        return apply_metadata_reframe(
            request,
            attached,
            in_place,
            coords,
            spectral_coord_idx,
            old_spectral,
            target_ref,
            parsed_restfreq_hz,
            frame,
        );
    }

    let target = target_ref.expect("need_regrid implies TOPO or GEO");
    regrid_spectral_frame(
        request,
        attached,
        in_place,
        coords,
        spectral_coord_idx,
        spectral_pixel_axis,
        old_spectral,
        target,
        parsed_restfreq_hz,
        frame,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_metadata_reframe(
    request: &ImreframeRequest,
    attached: AttachedImage,
    in_place: bool,
    mut coords: CoordinateSystem,
    spectral_coord_idx: usize,
    old_spectral: SpectralCoordinate,
    target_ref: Option<FrequencyRef>,
    parsed_restfreq_hz: Option<f64>,
    frame: MeasFrame,
) -> Result<ImreframeOutcome, ImageError> {
    let mut updated = old_spectral;
    if let Some(rest_hz) = parsed_restfreq_hz {
        let value = updated.value_from_hz(rest_hz)?;
        updated = updated.with_rest_frequencies(vec![value]);
    }
    if let Some(target) = target_ref {
        updated = updated.with_conversion(target, frame);
    }
    let resulting_frame = updated.world_frequency_ref().as_str().to_owned();
    coords.replace_coordinate(spectral_coord_idx, updated);
    let updated_record = patch_coordinate_record(
        &attached.lock().coordinate_record(),
        &coords,
        spectral_coord_idx,
    );

    let target_attached = if in_place {
        attached
    } else {
        let out_str = request.output.to_string_lossy();
        let (copied, _) = extract_subimage(
            &attached,
            &SubimageRequest {
                outfile: &out_str,
                region: None,
                mask: None,
                dropdeg: false,
                overwrite: true,
                list: false,
                stretch: false,
                wantreturn: true,
                keepaxes: &[],
            },
            false,
            &|_| false,
        )
        .map_err(tool_to_image_error)?;
        drop(attached);
        copied.expect("wantreturn subimage")
    };
    set_coordinate_record(&target_attached, updated_record, false).map_err(tool_to_image_error)?;
    let out_path = if in_place {
        request.imagename.clone()
    } else {
        request.output.clone()
    };
    add_imreframe_history(&out_path, request)?;
    Ok(ImreframeOutcome {
        output: out_path,
        frame: resulting_frame,
        regridded: false,
    })
}

#[allow(clippy::too_many_arguments)]
fn regrid_spectral_frame(
    request: &ImreframeRequest,
    attached: AttachedImage,
    in_place: bool,
    mut coords: CoordinateSystem,
    spectral_coord_idx: usize,
    spectral_pixel_axis: usize,
    old_spectral: SpectralCoordinate,
    target: FrequencyRef,
    parsed_restfreq_hz: Option<f64>,
    frame: MeasFrame,
) -> Result<ImreframeOutcome, ImageError> {
    let old_native = old_spectral.without_conversion();
    let old_native_ref = old_native.frequency_ref();
    let old_ref_pixel = old_native.reference_pixel()[0];
    let old_ref_hz = old_native.world_frequency_hz(old_ref_pixel)?;
    let new_ref_hz = MFrequency::new(old_ref_hz, old_native_ref)
        .convert_to(target, &frame)
        .map_err(|err| ImageError::InvalidMetadata(format!("Spectral conversion failed: {err}")))?
        .hz();

    let mut target_spectral =
        rebuild_spectral_with_system(&old_native, target, parsed_restfreq_hz)?;
    target_spectral = target_spectral
        .with_reference_frequency_hz(new_ref_hz)?
        .with_conversion(target, frame.clone());

    let shape = attached.lock().shape().to_vec();
    let nchan = shape[spectral_pixel_axis];
    let positions: Vec<Option<f64>> = (0..nchan)
        .map(|ch| {
            let out_hz = target_spectral.world_frequency_hz(ch as f64).ok()?;
            let in_hz = MFrequency::new(out_hz, target)
                .convert_to(old_native_ref, &frame)
                .ok()?
                .hz();
            old_native
                .pixel_at_frequency_hz(in_hz)
                .ok()
                .filter(|px| px.is_finite())
        })
        .collect();

    coords.replace_coordinate(spectral_coord_idx, target_spectral);
    let source_record = attached.lock().coordinate_record();
    let updated_record = patch_coordinate_record(&source_record, &coords, spectral_coord_idx);

    let out_path = if in_place {
        request.imagename.clone()
    } else {
        request.output.clone()
    };
    let parent = out_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stage_dir = tempfile::tempdir_in(parent).map_err(|e| ImageError::Io(e.to_string()))?;
    let stage_path = stage_dir.path().join("imreframe_stage.im");

    {
        let handle = attached.lock();
        let mut info_rec = image_info(&handle)
            .map(|info| info.to_record())
            .unwrap_or_default();
        let beam_view = attached.beam_view();
        beam_view.apply_to(&mut info_rec);
        let history = handle.history_entries().map_err(tool_to_image_error)?;
        let units = handle.units().to_owned();
        let misc_info = handle.misc_info();

        match &*handle {
            ImageHandle::Float(storage) => storage.with_float_view(|view| {
                write_regridded_stage(
                    view,
                    spectral_pixel_axis,
                    positions,
                    coords,
                    updated_record,
                    info_rec,
                    &units,
                    misc_info,
                    &history,
                    &stage_path,
                )
            })?,
            ImageHandle::Double(storage) => with_storage!(storage, view => {
                write_regridded_stage(
                    view.as_ref(),
                    spectral_pixel_axis,
                    positions,
                    coords,
                    updated_record,
                    info_rec,
                    &units,
                    misc_info,
                    &history,
                    &stage_path,
                )
            })?,
            ImageHandle::Complex(storage) => with_storage!(storage, view => {
                write_regridded_stage(
                    view.as_ref(),
                    spectral_pixel_axis,
                    positions,
                    coords,
                    updated_record,
                    info_rec,
                    &units,
                    misc_info,
                    &history,
                    &stage_path,
                )
            })?,
            ImageHandle::DComplex(storage) => with_storage!(storage, view => {
                write_regridded_stage(
                    view.as_ref(),
                    spectral_pixel_axis,
                    positions,
                    coords,
                    updated_record,
                    info_rec,
                    &units,
                    misc_info,
                    &history,
                    &stage_path,
                )
            })?,
        }
    }
    drop(attached);
    install_staged_directory(&stage_path, &out_path)?;
    add_imreframe_history(&out_path, request)?;

    Ok(ImreframeOutcome {
        output: out_path,
        frame: target.as_str().to_owned(),
        regridded: true,
    })
}

#[allow(clippy::too_many_arguments)]
fn write_regridded_stage<T: RegridPixel + Default>(
    source: &dyn ImageInterface<T>,
    spectral_axis: usize,
    positions: Vec<Option<f64>>,
    coords: CoordinateSystem,
    updated_record: RecordValue,
    info_rec: RecordValue,
    units: &str,
    misc_info: RecordValue,
    history: &[casa_images::ImageHistoryRow],
    stage_path: &Path,
) -> Result<(), ImageError> {
    let Regridded {
        data,
        mask,
        coordinates,
        ..
    } = regrid_spectral_positions(
        source,
        spectral_axis,
        positions,
        coords,
        RegridMethod::Linear,
        None,
    )?;
    let shape = data.shape().to_vec();
    let tiled = TiledShape::new(shape.clone(), std::mem::size_of::<T>())?;
    let mut output = PagedImage::<T>::create_with_tile_shape_and_cache(
        shape.clone(),
        tiled.tile_shape().to_vec(),
        coordinates,
        stage_path,
        16 * 1024 * 1024,
    )?;
    output.put_slice(&data, &vec![0; shape.len()])?;
    if mask.iter().any(|&valid| !valid) {
        output.put_mask("mask0", &mask)?;
        output.set_default_mask("mask0")?;
    }
    output.set_units(units)?;
    output.set_misc_info(misc_info)?;
    output.set_image_info_record(info_rec)?;
    output.set_coordinate_record(updated_record)?;
    output.append_history_entries(history)?;
    output.save()?;
    Ok(())
}

fn install_staged_directory(stage_path: &Path, target: &Path) -> Result<(), ImageError> {
    if target.exists() {
        let backup = stage_path.with_file_name("imreframe_backup");
        std::fs::rename(target, &backup).map_err(|e| ImageError::Io(e.to_string()))?;
        if let Err(err) = std::fs::rename(stage_path, target) {
            let _ = std::fs::rename(&backup, target);
            return Err(ImageError::Io(err.to_string()));
        }
        let _ = std::fs::remove_dir_all(&backup);
    } else {
        std::fs::rename(stage_path, target).map_err(|e| ImageError::Io(e.to_string()))?;
    }
    Ok(())
}

fn rebuild_spectral_with_system(
    source: &SpectralCoordinate,
    target_ref: FrequencyRef,
    rest_hz: Option<f64>,
) -> Result<SpectralCoordinate, ImageError> {
    let mut sys = CoordinateSystem::new();
    sys.add_coordinate(source.clone().without_conversion());
    let sys_rec = sys.to_record();
    if let Some(Value::Record(mut spec_rec)) = sys_rec.get("spectral0").cloned() {
        spec_rec.upsert(
            "system",
            Value::Scalar(ScalarValue::String(target_ref.as_str().into())),
        );
        spec_rec.upsert(
            "frequency_ref",
            Value::Scalar(ScalarValue::String(target_ref.as_str().into())),
        );
        let mut rebuilt = SpectralCoordinate::from_record(&spec_rec)?;
        if let Some(hz) = rest_hz {
            let value = rebuilt.value_from_hz(hz)?;
            rebuilt = rebuilt.with_rest_frequencies(vec![value]);
        }
        return Ok(rebuilt);
    }
    Err(ImageError::InvalidMetadata(
        "Failed to serialize spectral coordinate record".into(),
    ))
}

fn patch_coordinate_record(
    original: &RecordValue,
    coords: &CoordinateSystem,
    spectral_idx: usize,
) -> RecordValue {
    let mut patched = original.clone();
    let fresh = coords.to_record();
    if let Some(obsdate) = fresh.get("obsdate") {
        patched.upsert("obsdate", obsdate.clone());
    }
    let key = format!("spectral{spectral_idx}");
    if let Some(spec) = fresh.get(&key) {
        patched.upsert(key, spec.clone());
    } else if let Some(spec) = fresh.get("spectral0") {
        // Fallback when maps renumber coordinate keys; replace the first spectral entry.
        for idx in 0..coords.n_coordinates() {
            let candidate = format!("spectral{idx}");
            if patched.get(&candidate).is_some() {
                patched.upsert(candidate, spec.clone());
                break;
            }
        }
    }
    patched
}

fn build_meas_frame(
    coords: &CoordinateSystem,
    override_epoch: Option<&MEpoch>,
    measures: Option<Arc<dyn MeasuresProvider>>,
) -> Result<MeasFrame, ImageError> {
    let obs = coords.obs_info();
    let direction = coords
        .find_coordinate(CoordinateType::Direction)
        .and_then(|idx| match coords.coordinate(idx) {
            CoordinateModel::Direction(dir) => {
                let ref_val = dir.reference_value();
                Some(MDirection::from_angles(
                    ref_val.first().copied().unwrap_or(0.0),
                    ref_val.get(1).copied().unwrap_or(0.0),
                    dir.direction_ref(),
                ))
            }
            _ => None,
        })
        .unwrap_or_else(|| MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));

    let position = obs
        .telescope_position
        .clone()
        .or_else(|| {
            measures.as_deref().and_then(|provider| {
                (!obs.telescope.trim().is_empty())
                    .then(|| MPosition::casa_observatory(&obs.telescope, provider))
                    .flatten()
            })
        })
        .unwrap_or_else(|| MPosition::new_itrf(0.0, 0.0, 0.0));

    let epoch = override_epoch
        .cloned()
        .or_else(|| obs.date.clone())
        .unwrap_or_else(|| MEpoch::from_mjd(0.0, EpochRef::UTC));

    let mut frame = MeasFrame::new()
        .with_direction(direction)
        .with_position(position)
        .with_epoch(epoch);
    if let Some(provider) = measures {
        frame = frame.with_measures(provider);
    }
    Ok(frame)
}

fn parse_outframe(text: &str) -> Result<FrequencyRef, ImageError> {
    FrequencyRef::from_str(text).map_err(|_| {
        ImageError::InvalidMetadata(format!("Unsupported spectral reference frame {text:?}"))
    })
}

fn parse_utc_epoch(text: &str) -> Result<MEpoch, ImageError> {
    let quantity = Quantity::read(text)
        .map_err(|err| ImageError::InvalidMetadata(format!("Invalid epoch {text:?}: {err}")))?;
    let days = if quantity.unit().name().is_empty() {
        quantity.value()
    } else {
        let day_unit = Unit::new("d").map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        quantity
            .get_value_in(&day_unit)
            .map_err(|err| ImageError::InvalidMetadata(format!("Invalid epoch {text:?}: {err}")))?
    };
    Ok(MEpoch::from_mjd(days, EpochRef::UTC))
}

fn parse_frequency_hz(text: &str) -> Result<f64, ImageError> {
    let quantity = Quantity::read(text)
        .map_err(|err| ImageError::InvalidMetadata(format!("Invalid restfreq {text:?}: {err}")))?;
    if quantity.unit().name().is_empty() {
        Ok(quantity.value())
    } else {
        let hz = Unit::new("Hz").map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        quantity
            .get_value_in(&hz)
            .map_err(|err| ImageError::InvalidMetadata(format!("Invalid restfreq {text:?}: {err}")))
    }
}

fn add_imreframe_history(path: &Path, request: &ImreframeRequest) -> Result<(), ImageError> {
    let call = format!(
        "imreframe(imagename={:?}, output={:?}, outframe={:?}, epoch={:?}, restfreq={:?})",
        request.imagename.display().to_string(),
        request.output.display().to_string(),
        request.outframe,
        request.epoch,
        request.restfreq
    );
    let _ = casa_images::add_image_history(path, "imreframe", &[call]);
    Ok(())
}

fn paths_match(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    match (left.canonicalize(), right.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

fn tool_to_image_error(err: crate::tool::ImageToolError) -> ImageError {
    ImageError::InvalidMetadata(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, ObsInfo, Projection, ProjectionType,
        SpectralCoordinate, StokesCoordinate, StokesType,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::provider::EopValues;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[derive(Debug)]
    struct TestMeasures;

    impl MeasuresProvider for TestMeasures {
        fn eop_values(&self, _utc_mjd: f64) -> Result<Option<EopValues>, String> {
            Ok(Some(EopValues {
                dut1_seconds: 0.0,
                x_arcsec: 0.0,
                y_arcsec: 0.0,
                dx_mas: 0.0,
                dy_mas: 0.0,
                is_predicted: false,
            }))
        }

        fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
            Ok(32.0)
        }

        fn utc_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, String> {
            Ok(tai_mjd - 32.0 / 86_400.0)
        }
    }

    fn make_spectral_cube(path: &Path) {
        let mut coords = CoordinateSystem::new().with_obs_info(ObsInfo {
            telescope: "VLA".into(),
            telescope_position: Some(MPosition::new_wgs84(-1.878, 0.594, 2124.0)),
            date: Some(MEpoch::from_mjd(51544.5, EpochRef::UTC)),
            ..ObsInfo::default()
        });
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [1.5, 0.5],
            [-1e-4, 1e-4],
            [1.0, 1.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e5,
            0.0,
            1.420_405_75e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 1, 8], coords, path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 2, 1, 8]).f(), |idx| idx[3] as f32 * 10.0);
        img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
        img.save().unwrap();
    }

    #[test]
    fn imreframe_sets_conversion_frame_and_restfreq_and_epoch_regrids_topo() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.im");
        let out_lsrd = dir.path().join("lsrd.im");
        let out_topo_noepoch = dir.path().join("topo0.im");
        let out_topo_epoch = dir.path().join("topo1.im");
        make_spectral_cube(&input);
        let provider: Arc<dyn MeasuresProvider> = Arc::new(TestMeasures);

        let r1 = imreframe(
            &ImreframeRequest {
                imagename: input.clone(),
                output: out_lsrd.clone(),
                outframe: "lsrd".into(),
                epoch: String::new(),
                restfreq: "1GHz".into(),
            },
            Some(provider.clone()),
        )
        .unwrap();
        assert!(!r1.regridded);
        assert_eq!(r1.frame, "LSRD");
        let opened = PagedImage::<f32>::open(&out_lsrd).unwrap();
        let CoordinateModel::Spectral(spec) = opened.coordinates().coordinate(2) else {
            panic!("expected spectral coordinate");
        };
        assert_eq!(spec.conversion_frequency_ref(), Some(FrequencyRef::LSRD));
        assert!((spec.rest_frequency_hz().unwrap() - 1e9).abs() < 1.0);

        let r2 = imreframe(
            &ImreframeRequest {
                imagename: input.clone(),
                output: out_topo_noepoch.clone(),
                outframe: "topo".into(),
                epoch: String::new(),
                restfreq: String::new(),
            },
            Some(provider.clone()),
        )
        .unwrap();
        assert!(!r2.regridded);

        let r3 = imreframe(
            &ImreframeRequest {
                imagename: input,
                output: out_topo_epoch.clone(),
                outframe: "topo".into(),
                epoch: "2000/12/25/18:30:00".into(),
                restfreq: String::new(),
            },
            Some(provider),
        )
        .unwrap();
        assert!(r3.regridded);
        let p_noepoch = PagedImage::<f32>::open(&out_topo_noepoch)
            .unwrap()
            .get()
            .unwrap();
        let p_epoch = PagedImage::<f32>::open(&out_topo_epoch)
            .unwrap()
            .get()
            .unwrap();
        assert_ne!(p_noepoch, p_epoch);
    }
}
