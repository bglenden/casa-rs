// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared compilation context for `synthesisimager` AW CF-cache operations
//! (`drygridding` and `reloadcfcache`), reusing `compile`'s observation survey,
//! spectral axis, domain coordinates and AW axis planners.

use std::path::PathBuf;

use casa_coordinates::CoordinateSystem;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwGrid, NativeAwRequestInput, NativeAwTerms, PolarizationCoordinate,
};
use casa_imaging_operator::{
    AwIndexing, CASA_AW_ATERM_OVERSAMPLING, CASA_AW_CONV_SIZE, CASA_AW_NO_ATERM_OVERSAMPLING,
    GridGeometry, GridPadding, ImageExtent, PolarizationRouting,
};

use super::spectral::FrameContext;
use super::{
    PrepareError, Surveyed, aw_plan, direction, instrument, moving_rest_frame, native_aw,
    prepare_run_domains, projection_inputs, spectral, stores,
};
use crate::{AwCfSource, Gridder, ImagingRequest, RunContext, SpecMode};

/// Resolved inputs for writing a CASA-compatible dry-grid blank CF cache.
pub(crate) struct PreparedDryGrid {
    pub(crate) cfcache: PathBuf,
    pub(crate) uvgrid_shape: [usize; 4],
    pub(crate) uvgrid_coordinates: CoordinateSystem,
    pub(crate) request: NativeAwRequestInput,
    pub(crate) telescope: String,
    pub(crate) band_names: Vec<String>,
    pub(crate) _survey: casa_imaging_runtime::Reservation,
}

/// Resolved geometry, polarization, AW indexing and observed PAs for validating
/// an on-disk CF cache during `reloadcfcache`.
pub(crate) struct PreparedReloadValidation {
    pub(crate) cfcache: PathBuf,
    pub(crate) indexing: AwIndexing,
    pub(crate) geometry: GridGeometry,
    pub(crate) polarization: PolarizationRouting,
    pub(crate) resident_bytes: usize,
    pub(crate) observed_pa_rad: Vec<f32>,
    pub(crate) _survey: casa_imaging_runtime::Reservation,
}

fn cache_err(path: impl Into<PathBuf>, detail: impl Into<String>) -> PrepareError {
    PrepareError::AwCatalog(casa_imaging_operator::AwCatalogError::Cache {
        path: path.into(),
        detail: detail.into(),
    })
}

/// Compile a `Gridder::Awproject` request into the dry-grid blank CF layout.
pub(crate) fn prepare_dry_grid(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<PreparedDryGrid, PrepareError> {
    let Gridder::Awproject(aw) = &request.gridder else {
        return Err(cache_err("", "drygridding requires gridder='awproject'"));
    };
    let cfcache = match &aw.cf_source {
        AwCfSource::CasaImport { cfcache } => cfcache.clone(),
        AwCfSource::NativeEvla {
            native_cf_cache, ..
        } => native_cf_cache.clone(),
    };
    if request.imsize[0] != request.imsize[1]
        || (request.cell[0] - request.cell[1]).abs() > 1.0e-9 * request.cell[0].abs()
    {
        return Err(cache_err(
            &cfcache,
            "AW projection requires square imsize and square cell",
        ));
    }
    let measures = casa_ms::open_measures_runtime()?;
    let mut surveyed_stores = stores::survey_stores(request, context, &measures, None)?;
    stores::one_store(&surveyed_stores, "AW dry-gridding")?;
    let continuum = (request.specmode == SpecMode::Mfs)
        .then(|| stores::continuum_band(request, &surveyed_stores))
        .transpose()?;
    let reference = stores::reference(request, &surveyed_stores)?;
    let store = &surveyed_stores[reference];
    let (catalogue, engine, survey) = (store.catalogue(), &store.engine, &store.survey);
    let centre = direction::resolve_centre(request, catalogue, survey, engine)?;
    let frame = FrameContext {
        anchor_time_mjd_seconds: survey.image_time_mjd_seconds,
        field_id: centre.field_id,
        phase: centre.phase.clone(),
        direction: centre.direction,
        engine,
    };
    let moving = moving_rest_frame(request, &centre, &frame)?;
    let spectral = spectral::prepare_axis(
        request,
        (&surveyed_stores, reference),
        continuum.as_ref(),
        &frame,
        moving.as_ref().zip(centre.ephemeris.as_ref()),
        request.reffreq,
    )?;
    let surveyed = Surveyed {
        stores: &surveyed_stores,
        reference,
        catalogue,
        msv2: store.msv2(),
        engine,
        survey,
        spectral: &spectral,
    };
    let first_cross = survey
        .first_cross
        .ok_or(PrepareError::NoCrossCorrelationRow)?;
    let telescope = catalogue
        .observations
        .get(usize::try_from(first_cross.observation_id).expect("observation row"))
        .map_or("EVLA", |obs| obs.telescope.trim())
        .to_string();
    if aw.aterm {
        if !matches!(telescope.as_str(), "EVLA" | "VLA") {
            return Err(PrepareError::NativeAwTelescope);
        }
        if instrument::dish_diameters(catalogue)
            .iter()
            .any(|diameter| (*diameter - 25.0).abs() > 1.0e-3)
        {
            return Err(PrepareError::NativeAwDishes);
        }
    }
    let observation_info = direction::observation_info(catalogue, survey, &centre, engine)?;
    let object_name = catalogue
        .fields
        .get(survey.earliest_field_id)
        .map_or("", |field| field.name.as_str());
    let projection = projection_inputs(&surveyed);
    let domains = prepare_run_domains(
        request,
        &centre,
        &spectral,
        (&surveyed_stores, reference),
        &frame,
        moving.is_some(),
        (&observation_info, object_name),
        projection,
    )?;
    let reference_frequency_hz = spectral.reference_frequency_hz;
    let raw_frequencies = native_aw::frequency_groups((reference, survey), &spectral);
    let feed_angle = native_aw::receptor_zero_angle(
        catalogue,
        store.msv2(),
        raw_frequencies[0].spectral_window,
    )? as f32;
    let frequencies = if aw.wideband() {
        raw_frequencies
    } else {
        native_aw::reference_group(raw_frequencies, reference_frequency_hz)
    };
    let band_names: Vec<String> = frequencies
        .iter()
        .map(|group| {
            catalogue
                .windows
                .get(group.spectral_window as usize)
                .map(|window| window.name.clone())
                .unwrap_or_default()
        })
        .collect();
    let sky_cell = request.cell[0].to_radians() / 3600.0;
    let planes = aw
        .wprojplanes
        .expect("validated AW request has positive wprojplanes")
        .get();
    let (w_values, w_increment) = native_aw::w_grid(planes, sky_cell);
    let oversampling = if aw.aterm {
        CASA_AW_ATERM_OVERSAMPLING
    } else {
        CASA_AW_NO_ATERM_OVERSAMPLING
    };
    let conv_size = CASA_AW_CONV_SIZE;
    let working_cell = sky_cell * oversampling as f64 * request.imsize[0] as f64 / conv_size as f64;
    let mueller_elements = dry_grid_mueller_elements(&request.stokes)?;
    // CASA `SynthesisImagerVi2::dryGridding`: when `aTermIsOff`, stop after the
    // first valid buffer so only one PA slot is created.
    let pa_values = if !aw.aterm || aw.computepastep == 360.0 {
        vec![f64::from(native_aw::feed_pa(
            &surveyed,
            first_cross.time_mjd_seconds,
            first_cross.field_id,
            feed_angle,
        )?)]
    } else {
        let first_window = survey
            .spectral_windows
            .first()
            .ok_or(PrepareError::NativeAwPaScope)?;
        let epochs = survey.window_epochs(first_window.spw_id);
        let max_pas = 1024_usize.min(epochs.len().max(1));
        let angles = epochs
            .iter()
            .filter(|epoch| epoch.has_unflagged_cross)
            .map(|epoch| {
                native_aw::feed_pa(
                    &surveyed,
                    epoch.time_mjd_seconds,
                    epoch.field_id,
                    feed_angle,
                )
            });
        native_aw::planned_pa_centres(angles, aw.pa_tolerance_rad(), max_pas)?
    };
    let uvgrid_shape = [
        request.imsize[0],
        request.imsize[1],
        request.stokes.len(),
        spectral.output_channels,
    ];
    let uvgrid_coordinates = domains[0].coordinates.clone();
    let total_cells = frequencies.len() * w_values.len() * pa_values.len() * mueller_elements.len();
    let placeholder_surface =
        EvlaDishSurface::new(vec![[0.0, 0.0, 0.0], [6.25, 1.0, 0.32], [12.5, 4.0, 0.64]])
            .expect("placeholder surface for dry-grid validation");
    let native_request = NativeAwRequestInput {
        surface: placeholder_surface,
        antenna_diameter_m: 25.0,
        frequencies,
        w_values,
        w_increment,
        pa_values,
        mueller_elements,
        reference_frequency_hz,
        grid: NativeAwGrid {
            size: conv_size,
            sky_increment_rad: [-working_cell, working_cell],
            oversampling,
        },
        terms: NativeAwTerms {
            aperture: aw.aterm,
            w_term: planes > 1,
            prolate_spheroidal: aw.psterm,
            wideband: aw.wideband(),
            conjugate_beams: aw.conjbeams,
        },
        maximum_cells: total_cells.max(1),
    };
    native_request.validate()?;
    let survey_charge = std::mem::replace(
        &mut surveyed_stores[reference].survey_charge,
        casa_imaging_runtime::Reservation::none(),
    );
    Ok(PreparedDryGrid {
        cfcache,
        uvgrid_shape,
        uvgrid_coordinates,
        request: native_request,
        telescope,
        band_names,
        _survey: survey_charge,
    })
}

/// Compile a `Gridder::Awproject` request into the validation inputs required
/// by [`casa_imaging_operator::AwCatalog::validate_cf_cache`].
pub(crate) fn prepare_reload_validation(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<PreparedReloadValidation, PrepareError> {
    let Gridder::Awproject(aw) = &request.gridder else {
        return Err(cache_err("", "reloadcfcache requires gridder='awproject'"));
    };
    let measures = casa_ms::open_measures_runtime()?;
    let mut surveyed_stores = stores::survey_stores(request, context, &measures, None)?;
    stores::one_store(&surveyed_stores, "AW reloadcfcache")?;
    let continuum = (request.specmode == SpecMode::Mfs)
        .then(|| stores::continuum_band(request, &surveyed_stores))
        .transpose()?;
    let reference = stores::reference(request, &surveyed_stores)?;
    let store = &surveyed_stores[reference];
    let (catalogue, engine, survey) = (store.catalogue(), &store.engine, &store.survey);
    let centre = direction::resolve_centre(request, catalogue, survey, engine)?;
    let frame = FrameContext {
        anchor_time_mjd_seconds: survey.image_time_mjd_seconds,
        field_id: centre.field_id,
        phase: centre.phase.clone(),
        direction: centre.direction,
        engine,
    };
    let moving = moving_rest_frame(request, &centre, &frame)?;
    let spectral = spectral::prepare_axis(
        request,
        (&surveyed_stores, reference),
        continuum.as_ref(),
        &frame,
        moving.as_ref().zip(centre.ephemeris.as_ref()),
        request.reffreq,
    )?;
    let surveyed = Surveyed {
        stores: &surveyed_stores,
        reference,
        catalogue,
        msv2: store.msv2(),
        engine,
        survey,
        spectral: &spectral,
    };
    let plan = aw_plan(request, aw, &surveyed, context)?;
    let sky_cell = request.cell[0].to_radians() / 3600.0;
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: request.imsize,
            increment_rad: [-sky_cell, sky_cell],
            reference_pixel: [request.imsize[0] / 2, request.imsize[1] / 2],
        },
        GridPadding::None,
    )
    .map_err(|_| cache_err(&plan.root, "invalid AW image geometry"))?;
    let first_part = survey
        .partitions
        .first()
        .ok_or(PrepareError::NoCrossCorrelationRow)?;
    let correlations = &catalogue.partitions[first_part.partition().0 as usize].correlations;
    let polarization =
        PolarizationRouting::compile(correlations, &request.stokes).map_err(|_| {
            cache_err(
                &plan.root,
                "requested stokes cannot be routed from selected MS correlations",
            )
        })?;
    let mut observed_pa_rad = Vec::new();
    if let Some(feed_angles) = plan.indexing.feed_zero_angles_rad.as_deref() {
        if !aw.aterm || aw.computepastep == 360.0 {
            if let Some(first_cross) = survey.first_cross {
                let spw = survey
                    .spectral_windows
                    .first()
                    .map_or(0, |window| window.spw_id);
                observed_pa_rad.push(native_aw::feed_pa(
                    &surveyed,
                    first_cross.time_mjd_seconds,
                    first_cross.field_id,
                    feed_angles[spw],
                )?);
            }
        } else {
            for window in &survey.spectral_windows {
                let feed_rad = feed_angles[window.spw_id];
                for epoch in survey.window_epochs(window.spw_id) {
                    if epoch.has_unflagged_cross {
                        observed_pa_rad.push(native_aw::feed_pa(
                            &surveyed,
                            epoch.time_mjd_seconds,
                            epoch.field_id,
                            feed_rad,
                        )?);
                    }
                }
            }
        }
    }
    let survey_charge = std::mem::replace(
        &mut surveyed_stores[reference].survey_charge,
        casa_imaging_runtime::Reservation::none(),
    );
    Ok(PreparedReloadValidation {
        cfcache: plan.root,
        indexing: plan.indexing,
        geometry,
        polarization,
        resident_bytes: plan.resident_bytes,
        observed_pa_rad,
        _survey: survey_charge,
    })
}

fn dry_grid_mueller_elements(
    stokes: &[PolarizationCoordinate],
) -> Result<Vec<usize>, PrepareError> {
    match stokes {
        [PolarizationCoordinate::StokesI]
        | [PolarizationCoordinate::StokesV]
        | [
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesV,
        ]
        | [
            PolarizationCoordinate::CircularRr,
            PolarizationCoordinate::CircularLl,
        ] => Ok(vec![0, 15]),
        [PolarizationCoordinate::CircularRr] => Ok(vec![0]),
        [PolarizationCoordinate::CircularLl] => Ok(vec![15]),
        _ => Err(PrepareError::NativeAwPolarization),
    }
}
