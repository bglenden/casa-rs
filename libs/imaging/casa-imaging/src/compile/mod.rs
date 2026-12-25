// SPDX-License-Identifier: LGPL-3.0-or-later

//! Compile an [`ImagingRequest`] against its MeasurementSets into the
//! problem specification, geometry and model lifecycle that
//! `casa_imaging_model::compile` turns into a `CompiledProblem`, with the
//! observation request, the masks and the native run's deployment.
//!
//! Compiling only reads: the deployment's file-system effects (output
//! directories, the AW cache) wait for [`Deployment::deploy`], after the
//! availability check.

#[cfg(test)]
mod aw_plan_tests;
mod awp2;
mod continuation;
pub(crate) mod direction;
pub(crate) mod domains;
mod envelope;
mod error;
mod frequency_bands;
mod instrument;
mod intents;
mod mask_image;
pub(crate) mod mask_polygon;
pub(crate) mod mvc;
mod mvc_request;
#[cfg(test)]
pub(crate) use domains::ChannelMaskBox;
#[cfg(test)]
pub(crate) use mask_image::{
    MaskImage, open_onto_itself as open_mask_image_onto_itself, read_aligned_list,
};
mod native_aw;
pub(crate) mod opening;
mod outliers;
mod partitions;
pub(crate) mod psf_view;
mod selection;
mod specification;
pub(crate) mod spectral;
mod start_model;
mod stores;
mod survey;
mod time_selection;
mod virtual_selection;
mod vptable;

pub(crate) use direction::ImageSpectralCoordinate;
pub(crate) use domains::{DomainMask, PreparedImageDomain};
pub(crate) use mvc::{CompiledTaylorView, MvcSavedPsf, MvcStart, TaylorView};
pub(crate) use opening::OpenedStore;
pub(crate) use start_model::StartModel;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::FrequencyRef;
use casa_imaging_deconvolution::ImageDomainReconstructionMaskPlans;
use casa_imaging_model::{
    CentreLaws, DensityFieldKeys, FlagPolicy, GeometryInput, ModelBounds,
    ModelLifecycleRequirements, NativeAwRequestInput, NumericPrecision, ObservationSnapshotInput,
    ObservationSourceInput, ObservationSourceProvenance, PartitionSelection, ProblemSpecification,
    SelectedColumns, SequentialContinuumTransform, UvwCoordinateLaw,
};
use casa_imaging_operator::{AwCatalog, AwIndexing, NativeCacheLock};
use casa_imaging_products::{
    AnalyticPrimaryBeamModel, CasaImageWriter, ContinuumProductControls, MinorCycleImageResponse,
    PrimaryBeamCentres,
};
use casa_imaging_runtime::Admitted;
use casa_ms::PhaseCentreEphemeris;
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::observation_io::Msv2Observation;
use casa_observation::Catalogue;

use crate::native::OpenedObservation;
use crate::{
    ApplicationNative, ApplicationPublication, ApplicationRuntime, AwCatalogDeployment, AwCfSource,
    AwProjection, BackendChoice, Deconvolver, Gridder, ImagingRequest, MeasurementSetSelection,
    NativeAwCachePolicy, RunContext, SaveModel, SpecMode, Weighting,
};
use direction::Centre;
pub use error::{OutlierProblem, PrepareError};
pub(crate) use partitions::{PartitionSelectionError, resolve_partitions};
use selection::WindowChannels;
use specification::SpecificationInputs;
use spectral::{FrameContext, PreparedSpectralAxis};
use survey::{Survey, SurveyPlan};

/// A request compiled against its MeasurementSets, before the problem
/// compiler binds the observation.
pub(crate) struct Prepared {
    pub(crate) specification: ProblemSpecification,
    pub(crate) geometry: GeometryInput,
    pub(crate) psf_view: Option<psf_view::PsfView>,
    pub(crate) model_lifecycle: ModelLifecycleRequirements,
    /// The separately coordinated Taylor view of an MVC run.
    pub(crate) mvc_taylor: Option<TaylorView>,
    pub(crate) masks: ImageDomainReconstructionMaskPlans,
    /// Static restart-mask support, including the run's clone, kept through publication.
    pub(crate) mask_resident: casa_imaging_runtime::Reservation,
    /// The main domain's start model ([`StartModel`]).
    pub(crate) start_model: Option<StartModel>,
    pub(crate) outlier_models: Vec<Option<StartModel>>,
    pub(crate) outlier_psfs: Vec<Option<crate::restart::ExistingProducts>>,
    /// The PSF, sums of weights and residual an earlier run left, which the
    /// run reads in place of forming them (`calcpsf`, `calcres`).
    pub(crate) existing: Option<crate::restart::ExistingProducts>,
    /// A direction-dependent gridder's residual units, which bind every
    /// solver.
    pub(crate) minor_cycle_image_response: Option<MinorCycleImageResponse>,
    /// The selected observation's manifest, which the problem compiles.
    pub(crate) snapshot: ObservationSnapshotInput,
    /// The observation, each of its stores opened once for compile and the
    /// run, in the manifest's order.
    pub(crate) observation: OpenedObservation,
    pub(crate) write_model_column: bool,
    /// Whether the model column's final write is CASA's `predictModel`
    /// ([`ImagingRequest::predicts_final_model`]).
    pub(crate) predicts_final_model: bool,
    pub(crate) write_corrected_data: bool,
    /// What saving the run's model as CASA's virtual model in each
    /// MeasurementSet needs, when `savemodel='virtual'`; empty otherwise.
    pub(crate) virtual_model: Vec<crate::virtual_model::VirtualModelPlan>,
    /// What the native run deploys once the availability check passes.
    pub(crate) deployment: Deployment,
    /// The charge of compile's survey of the observation, held until the
    /// problem compiles.
    pub(crate) survey: casa_imaging_runtime::Reservation,
}

/// The observation as [`prepare`] surveyed it: every store, and the
/// reference store's ([`stores::reference`]) catalogue, geometry engine and
/// selection survey; and the spectral axis.
struct Surveyed<'a> {
    stores: &'a [stores::SurveyedStore],
    /// The reference store's place in `stores`.
    reference: usize,
    catalogue: &'a Catalogue,
    /// The MeasurementSet, when the store is one.
    msv2: Option<&'a Msv2Observation>,
    engine: &'a MsCalEngine,
    survey: &'a Survey,
    spectral: &'a PreparedSpectralAxis<'a>,
}

/// The outlier file's output prefixes.
pub(crate) fn outlier_output_prefixes(
    path: &std::path::Path,
    workspace: Option<&std::path::Path>,
) -> Result<Vec<std::path::PathBuf>, PrepareError> {
    outliers::read_output_prefixes(path, workspace)
}

/// Compile `request` against its MeasurementSets.
///
/// What compile reads is admitted, not compile itself: store metadata is
/// admitted before opening, each observation opens once under its growing
/// grant ([`opening::open_observation`]), and its survey
/// ([`survey::survey`]) is admitted before reading the selected partitions.
/// The MeasurementSets are imaged in CASA's order
/// ([`stores::survey_stores`]); the image's coordinates are laid on one
/// of them ([`stores::reference`]), a continuum band spans them all.
pub(crate) fn prepare(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<Prepared, PrepareError> {
    prepare_with_view_hooks(request, context, None)
}

/// Diagnostic callbacks around preparation of the secondary Taylor view.
pub(crate) struct ViewHooks<'a> {
    pub(crate) before: &'a dyn Fn(),
    pub(crate) after: &'a dyn Fn(),
}

/// Diagnostic hooks bracket only preparation of the secondary Taylor view.
pub(crate) fn prepare_with_view_hooks(
    request: &ImagingRequest,
    context: &RunContext,
    hooks: Option<ViewHooks<'_>>,
) -> Result<Prepared, PrepareError> {
    prepare_with_input(request, context, hooks, None)
}

pub(crate) fn prepare_with_input(
    request: &ImagingRequest,
    context: &RunContext,
    hooks: Option<ViewHooks<'_>>,
    expected: Option<&std::fs::File>,
) -> Result<Prepared, PrepareError> {
    // The one Measures provider of the run: compile's geometry and the
    // batches' both evaluate with it.
    let measures = casa_ms::open_measures_runtime()?;
    let stores = stores::survey_stores(request, context, &measures, expected)?;
    let continuum = (request.specmode == SpecMode::Mfs)
        .then(|| stores::continuum_band(request, &stores))
        .transpose()?;
    // MVC surveys the selected continuum band once, then grids its major
    // cycle as a cube. Its Taylor view must use this same survey.
    let mvc_parent = ((request.mvc_output_channels.is_some() || request.mvc_auto_channels)
        && request.specmode == SpecMode::Mfs
        && request.deconvolver == Deconvolver::Mtmfs)
        .then_some(request);
    if let Some(parent) = mvc_parent {
        mvc::check_execution_scope(parent, stores[0].survey.fields.len())?;
    }
    let mvc_cube = mvc_parent
        .map(|parent| {
            mvc::cube_request(
                parent,
                continuum
                    .as_ref()
                    .expect("MVC has a continuum band")
                    .gridded
                    .edges_hz(),
                context,
            )
        })
        .transpose()?;
    let request = mvc_cube.as_ref().map_or(request, |cube| &cube.value);
    let reference = stores::reference(request, &stores)?;
    let store = &stores[reference];
    let (catalogue, engine, survey) = (store.catalogue(), &store.engine, &store.survey);
    let centre = direction::resolve_centre(request, catalogue, survey, engine)?;
    if centre.ephemeris.is_some() {
        stores::one_store(&stores, "a moving phase centre")?;
    }
    let frame = FrameContext {
        anchor_time_mjd_seconds: survey.image_time_mjd_seconds,
        field_id: centre.field_id,
        phase: centre.phase.clone(),
        direction: centre.direction,
        engine,
    };
    let moving_rest_frame = moving_rest_frame(request, &centre, &frame)?;
    let spectral = spectral::prepare_axis(
        request,
        (&stores, reference),
        continuum.as_ref(),
        &frame,
        moving_rest_frame.as_ref().zip(centre.ephemeris.as_ref()),
        request.reffreq,
    )?;
    let surveyed_observation = Surveyed {
        stores: &stores,
        reference,
        catalogue,
        msv2: store.msv2(),
        engine,
        survey,
        spectral: &spectral,
    };
    let surveyed = &surveyed_observation;
    let (continuum_transform, channels) = continuum_selection(request, surveyed, &centre)?;
    let observation_info = direction::observation_info(catalogue, survey, &centre, engine)?;
    // `msc.fieldId()(0)` of the first MeasurementSet, whichever is the
    // reference.
    let object_name = stores[0]
        .catalogue()
        .fields
        .get(stores[0].survey.earliest_field_id)
        .map_or("", |field| field.name.as_str());
    let projection = projection_inputs(surveyed);
    let mut domains = prepare_run_domains(
        request,
        &centre,
        &spectral,
        (&stores, reference),
        &frame,
        moving_rest_frame.is_some(),
        (&observation_info, object_name),
        projection,
    )?;
    let mut deployment = deployment(
        request,
        context,
        surveyed,
        &domains,
        &centre,
        &observation_info.telescope,
    )?;
    let has_primary_beam = deployment
        .publication
        .controls
        .primary_beam_model()
        .is_some();
    let instrument = instrument::scientific_instrument_model(
        &request.gridder,
        &stores
            .iter()
            .map(stores::SurveyedStore::catalogue)
            .collect::<Vec<_>>(),
    )?;
    let mvc_taylor = mvc_parent
        .map(|parent| {
            if let Some(hooks) = hooks.as_ref() {
                (hooks.before)();
            }
            let result = mvc::prepare_taylor(mvc::TaylorInputs {
                parent,
                context,
                band: continuum.as_ref().expect("MVC has a continuum band"),
                surveyed,
                frame: &frame,
                centre: &centre,
                observation_info: &observation_info,
                object_name,
                instrument,
                has_primary_beam,
            });
            if let Some(hooks) = hooks.as_ref() {
                (hooks.after)();
            }
            result
        })
        .transpose()?;
    let mut specification_inputs = specification_inputs(
        request,
        surveyed,
        instrument,
        has_primary_beam,
        continuum_transform,
    )?;
    specification_inputs.force_model = mvc_parent.is_some_and(|parent| parent.niter != 0);
    let specification = specification::specification(request, &spectral, specification_inputs)?;
    let reconstruction_planes = match request.deconvolver {
        Deconvolver::Mtmfs => request.nterms,
        _ => spectral.output_channels,
    };
    let model_samples = domains::model_samples(&domains, reconstruction_planes, &request.stokes)?;
    let continuation = continuation::prepare(
        request,
        &mut domains,
        (spectral.output_channels, reconstruction_planes),
        mvc_taylor.as_ref().and_then(|view| view.start.as_ref()),
        (context, surveyed),
        &mut deployment.publication.writer,
    )?;
    let geometry = geometry(request, &domains, &centre, &spectral);
    let psf_view = psf_view::prepare(
        request,
        &domains[0],
        centre.ephemeris.is_some(),
        surveyed,
        context,
        &specification,
        &mut deployment.publication.writer,
    )?;
    // A moving phase centre names a body and a table alike; the table, when
    // it is one, was read here.
    let phase_table = centre
        .ephemeris
        .as_ref()
        .and_then(PhaseCentreEphemeris::external_series)
        .cloned();
    let virtual_model = match request.savemodel {
        SaveModel::Virtual => {
            virtual_model_plans(request, &stores, &domains[0].coordinates, &measures)?
        }
        SaveModel::None | SaveModel::ModelColumn => Vec::new(),
    };
    let (masks, mut mask_resident) =
        domains::mask_plans(&domains, spectral.output_channels, context)?;
    mask_resident.join(continuation.mask_resident);
    let (snapshot, stores, survey_charge) =
        snapshot_input(stores, &channels, &spectral, request, &centre)?;
    Ok(Prepared {
        specification,
        geometry,
        psf_view,
        mvc_taylor,
        model_lifecycle: model_bounds(model_samples)?,

        masks,
        mask_resident,
        start_model: continuation.start_model,
        outlier_models: continuation.outlier_models,
        outlier_psfs: continuation.outlier_psfs,
        existing: continuation.existing,
        minor_cycle_image_response: minor_cycle_image_response(request)?,
        snapshot,
        observation: OpenedObservation {
            stores,
            measures,
            phase_table,
        },
        write_model_column: request.savemodel == SaveModel::ModelColumn,
        predicts_final_model: request.predicts_final_model(),
        write_corrected_data: request.save_continuum_residual,
        virtual_model,
        deployment,
        survey: survey_charge,
    })
}

fn minor_cycle_image_response(
    request: &ImagingRequest,
) -> Result<Option<MinorCycleImageResponse>, PrepareError> {
    Ok(match &request.gridder {
        Gridder::Mosaic { .. } | Gridder::Awproject(_) | Gridder::Awp2 { .. } => {
            Some(MinorCycleImageResponse::new(
                specification::normalization(request),
                specification::primary_beam_validity(request)?,
            )?)
        }
        Gridder::Standard { .. } | Gridder::Wproject { .. } => None,
    })
}

fn model_bounds(samples: usize) -> Result<ModelLifecycleRequirements, PrepareError> {
    Ok(ModelLifecycleRequirements::new(
        ModelBounds::new(samples, samples, f64::MAX, f64::MAX)?,
        NumericPrecision::F64,
    ))
}

/// The virtual model of `savemodel='virtual'` of each store: CASA saves
/// the model in each MeasurementSet of its list, each a MeasurementSet v2.
fn virtual_model_plans(
    request: &ImagingRequest,
    stores: &[stores::SurveyedStore],
    coordinates: &casa_coordinates::CoordinateSystem,
    measures: &Arc<dyn casa_core::measures::MeasuresProvider>,
) -> Result<Vec<crate::virtual_model::VirtualModelPlan>, PrepareError> {
    stores
        .iter()
        .map(|store| {
            if store.msv2().is_none() {
                return Err(PrepareError::MeasurementSet(
                    casa_ms::MsError::InvalidInput(
                        "savemodel='virtual' saves the model in a MeasurementSet v2, as CASA does"
                            .to_string(),
                    ),
                ));
            }
            let selection = store.survey.virtual_model.clone().ok_or_else(|| {
                PrepareError::MeasurementSet(casa_ms::MsError::InvalidInput(
                    "savemodel='virtual': the survey resolved no selection".to_string(),
                ))
            })?;
            Ok(crate::virtual_model::VirtualModelPlan::new(
                (request, &store.selection),
                selection,
                coordinates.clone(),
                Arc::clone(measures),
            ))
        })
        .collect()
}

/// Survey the partitions of `store` that `selection`, one MeasurementSet of
/// `request`, selects ([`survey::survey`]): the selected windows' (or MSv2
/// data description's) partitions holding a selected field and, under an
/// intent selection, a selected observing mode; their UVW when a
/// UV-distance interval or a W-projecting gridder needs it, and native AW's
/// first cross-correlation sample.
fn survey_observation(
    request: &ImagingRequest,
    selection: &MeasurementSetSelection,
    store: &OpenedStore,
    context: &RunContext,
) -> Result<(Admitted<Survey>, Columns), PrepareError> {
    let catalogue = store.catalogue();
    let selection::SpwChoice {
        windows,
        channels: spw_channels,
        ranges: spw_ranges,
    } = selection::window_choice(request, selection, store)?;
    let (row_selection, states) = selection::row_selection(selection, catalogue)?;
    let times =
        time_selection::resolve_times(selection, store, &windows, (&row_selection, &states))?;
    let row_selection = row_selection.with_times(times);
    let selected = partitions::selected(store, &windows, (&row_selection, &states))?;
    let holds = |column| selection::holds(store, &selected, column);
    let columns = Columns {
        visibility: selection::visibility_column(holds, request.datacolumn)?,
        corrected_data_present: holds(casa_imaging_model::VisibilityColumn::CorrectedData),
    };
    let candidates = partitions::candidates(store, &selected, &row_selection, columns.visibility)?;
    let spectral_windows = selection::spectral_windows(
        catalogue,
        candidates
            .partitions
            .iter()
            .map(|candidate| candidate.spectral_window),
    );
    let plan = SurveyPlan {
        observation: store.observation(),
        msv2: store.msv2(),
        candidates,
        row_selection,
        image_row_epoch: request.specmode == SpecMode::Cube
            && request.outframe == FrequencyRef::TOPO,
        w_range: request.outlierfile.is_some()
            || matches!(
                request.gridder,
                Gridder::Wproject { .. } | Gridder::Awproject(_)
            )
            || matches!(request.gridder, Gridder::Awp2 { wprojplanes: Some(count), .. } if count.get() > 1),
        track_pb_antennas: request.vis.len() == 1
            && request.specmode == SpecMode::Mfs
            && matches!(request.gridder, Gridder::Standard { .. })
            && (request.write_pb || request.pbcor)
            && instrument::mixed_alma_dish_classes(catalogue),
        track_aw_pa_epochs: matches!(&request.gridder, Gridder::Awproject(aw)
            if aw.rotatepastep != 360.0 || (aw.computepastep != 360.0
                && matches!(aw.cf_source, AwCfSource::NativeEvla { .. })))
            || matches!(request.gridder, Gridder::Awp2 { computepastep, .. }
                if computepastep < 180.0),
        first_cross: matches!(
            &request.gridder,
            Gridder::Awproject(aw) if matches!(aw.cf_source, AwCfSource::NativeEvla { .. })
        ),
    };
    let virtual_model = match (request.savemodel, store.msv2()) {
        (SaveModel::Virtual, Some(observation)) => Some(virtual_selection::resolve(
            selection,
            (store, observation),
            (&windows, &spw_channels),
            (&plan.row_selection, &states),
        )?),
        _ => None,
    };
    let mut surveyed = survey::survey(plan, spectral_windows, (&context.host, &context.policy))?;
    surveyed.value.spw_channels = spw_channels;
    surveyed.value.spw_ranges = spw_ranges;
    surveyed.value.virtual_model = virtual_model;
    Ok((surveyed, columns))
}

/// The columns compile chose for the selected partitions: the visibility
/// column imaged, and whether they hold `CORRECTED_DATA`
/// ([`selection::holds`]).
#[derive(Clone, Copy)]
struct Columns {
    visibility: casa_imaging_model::VisibilityColumn,
    corrected_data_present: bool,
}

/// The rest frame of a moving source (`cubesource`): the observatory frame
/// at the anchor time with the ephemeris's radial velocity.
fn moving_rest_frame(
    request: &ImagingRequest,
    centre: &Centre,
    frame: &FrameContext<'_>,
) -> Result<Option<MeasFrame>, PrepareError> {
    if request.specmode != SpecMode::Cubesource {
        return Ok(None);
    }
    let ephemeris = centre
        .ephemeris
        .as_ref()
        .ok_or(PrepareError::MovingPhaseCentre)?;
    let velocity = frame.engine.ephemeris_radial_velocity(
        frame.anchor_time_mjd_seconds,
        frame.field_id,
        ephemeris,
    )?;
    Ok(Some(
        frame
            .engine
            .spectral_frame_observatory_direction(
                frame.anchor_time_mjd_seconds,
                centre.phase.clone(),
            )?
            .with_radial_velocity(velocity),
    ))
}

/// Where an analytic primary beam is centred on each image domain: every
/// store's selected fields ([`direction::primary_beam_centres`]), as CASA's
/// `makePrimaryBeam` adds a beam for each field of each MeasurementSet.
fn primary_beam_centres(
    domains: &[PreparedImageDomain],
    stores: &[stores::SurveyedStore],
    centre: &Centre,
) -> Result<PrimaryBeamCentres, PrepareError> {
    let mut centres = PrimaryBeamCentres::new();
    for store in stores {
        let store_centres = direction::primary_beam_centres(
            domains,
            &store.opened.value,
            &store.survey,
            centre,
            &store.engine,
        )?;
        for (role, pixels) in store_centres {
            centres.entry(role).or_default().extend(pixels);
        }
    }
    Ok(centres)
}

/// The continuum transform of a `fitspw` request and the source channels
/// each store reads: the fit channels with the output channels, or the
/// output channels alone.
fn continuum_selection(
    request: &ImagingRequest,
    surveyed: &Surveyed<'_>,
    centre: &Centre,
) -> Result<(Option<SequentialContinuumTransform>, Vec<WindowChannels>), PrepareError> {
    let Some(fitspw) = &request.fitspw else {
        return Ok((None, surveyed.spectral.selected_source_channels.to_vec()));
    };
    stores::one_store(surveyed.stores, "continuum subtraction (fitspw)")?;
    let window = selection::one_window(&surveyed.survey.spectral_windows, "continuum subtraction")?;
    let (transform, selected) = specification::continuum_transform(
        fitspw,
        request.fitorder,
        i32::try_from(centre.field_id).expect("the centre's field id is a stored i32 FIELD_ID"),
        window,
        surveyed
            .spectral
            .window_channels(surveyed.reference, window.spw_id),
    )?;
    Ok((
        Some(transform),
        vec![BTreeMap::from([(window.spw_id, selected)])],
    ))
}

/// Frequency range and W range across every selected MeasurementSet for
/// domain and equation W/AW projection contracts.
fn projection_inputs(surveyed: &Surveyed<'_>) -> ([f64; 2], survey::WRange) {
    let frequency_range = projection_frequency_range(surveyed.stores.iter().flat_map(|store| {
        store
            .survey
            .spectral_windows
            .iter()
            .flat_map(|window| window.frequencies_hz.iter().copied())
    }));
    let w = surveyed
        .stores
        .iter()
        .map(|store| store.survey.w)
        .reduce(survey::WRange::union)
        .expect("a request images at least one MeasurementSet");
    (frequency_range, w)
}

/// The specification's inputs beyond the request: the instrument, the
/// W and AW projections over the observed W range of every store, the
/// cube's density padding and the continuum transform.
fn specification_inputs(
    request: &ImagingRequest,
    surveyed: &Surveyed<'_>,
    instrument: Option<casa_imaging_model::InstrumentModel>,
    primary_beam: bool,
    continuum_transform: Option<SequentialContinuumTransform>,
) -> Result<SpecificationInputs, PrepareError> {
    let (frequency_range, w) = projection_inputs(surveyed);
    let density_fields = match request.gridder {
        Gridder::Mosaic {
            mosweight: true, ..
        }
        | Gridder::Awp2 {
            mosweight: true, ..
        } => density_field_keys(surveyed.stores),
        _ => None,
    };
    Ok(SpecificationInputs {
        instrument,
        primary_beam,
        force_primary_beam: false,
        force_model: false,
        w_projection: match &request.gridder {
            Gridder::Wproject { wprojplanes, .. } => Some(specification::w_projection(
                *wprojplanes,
                frequency_range,
                w,
            )?),
            _ => None,
        },
        aw_projection: match &request.gridder {
            Gridder::Awproject(aw) => Some(specification::aw_projection(aw, frequency_range, w)?),
            _ => None,
        },
        mosaic_conjugate_beams: matches!(
            request.gridder,
            Gridder::Mosaic {
                conjbeams: true,
                ..
            }
        ) && surveyed.spectral.output_channels == 1,
        cube_density_padding: cube_density_padding(request, surveyed, density_fields.is_some())?,
        density_fields,
        continuum_transform,
    })
}

/// The extreme source frequencies without retaining or cloning window arrays.
pub(crate) fn projection_frequency_range(frequencies: impl Iterator<Item = f64>) -> [f64; 2] {
    frequencies.fold([f64::INFINITY, 0.0], |[low, high], frequency| {
        [low.min(frequency), high.max(frequency)]
    })
}

/// Every store's selected fields with data under their keys
/// ([`StoreKeys`](crate::imaging::StoreKeys)): `mosweight` grids a density
/// for each MeasurementSet's field apart (CASA's `msId_field`); `None`
/// without one.
fn density_field_keys(stores: &[stores::SurveyedStore]) -> Option<DensityFieldKeys> {
    let keys = crate::imaging::StoreKeys::new(
        stores.iter().map(stores::SurveyedStore::catalogue),
        Vec::new(),
    );
    DensityFieldKeys::new(stores.iter().enumerate().flat_map(|(index, store)| {
        let keys = &keys;
        store.survey.fields.iter().map(move |field| {
            let field = u32::try_from(*field).expect("a selected FIELD_ID is not negative");
            keys.field(index, field)
        })
    }))
}

/// The selected observation's manifest, one source per store, each
/// reading its `channels` (in store order): its survey's samples, the
/// channels read with each selected window's whole frequency axis, the
/// visibility column, and the weights the selected partitions hold (each
/// partition's by CASA's rule, [`partitions::stored_weights`]) and the
/// per-time frequency selection `bands` holds for its windows
/// ([`frequency_bands`]); with the stores the run reads, in the manifest's
/// order, and the charge of their surveys.
fn snapshot_input(
    stores: Vec<stores::SurveyedStore>,
    channels: &[WindowChannels],
    spectral: &PreparedSpectralAxis<'_>,
    request: &ImagingRequest,
    centre: &Centre,
) -> Result<
    (
        ObservationSnapshotInput,
        Vec<Admitted<OpenedStore>>,
        casa_imaging_runtime::Reservation,
    ),
    PrepareError,
> {
    let beam_ephemeris = if request.specmode == SpecMode::Cubesource
        && matches!(request.gridder, Gridder::Mosaic { .. })
    {
        centre.ephemeris.as_ref()
    } else {
        None
    };
    let mut sources = Vec::with_capacity(stores.len());
    let mut opened = Vec::with_capacity(stores.len());
    let mut charge = casa_imaging_runtime::Reservation::none();
    for ((store, channels), bands) in stores.into_iter().zip(channels).zip(&spectral.window_reads) {
        let visibility = store.columns.visibility;
        let weights = partitions::stored_weights(
            &store.opened.value,
            store
                .survey
                .partitions
                .iter()
                .map(PartitionSelection::partition),
            visibility,
        );
        // Each MeasurementSet's first buffers are its own.
        let beam_factors = envelope::first_buffer_beam_factors(
            (store.catalogue(), &store.engine),
            &store.survey,
            beam_ephemeris,
        )?;
        let selection =
            selection::observation_selection(store.survey, channels, &beam_factors, bands)?;
        let create_corrected =
            request.save_continuum_residual && matches!(&store.opened.value, OpenedStore::V2(_));
        sources.push(
            ObservationSourceInput::new(
                ObservationSourceProvenance::new(store.selection.vis.display().to_string()),
                selection,
                SelectedColumns::new(visibility, FlagPolicy::FlagOrFlagRow, weights),
                store.columns.corrected_data_present,
            )
            .with_corrected_data_creation(create_corrected),
        );
        opened.push(store.opened);
        charge.join(store.survey_charge);
    }
    Ok((ObservationSnapshotInput::new(sources), opened, charge))
}

/// Prepare domains and re-evaluate cube spectral coordinates and LSRK
/// conversion anchors at each outlier's own `phasecenter` when it differs from
/// the main field's (`SynthesisUtilMethods::buildCoordinateSystem` and
/// `FTMachine::initMaps`).
#[allow(clippy::too_many_arguments)]
fn prepare_run_domains(
    request: &ImagingRequest,
    centre: &Centre,
    spectral: &PreparedSpectralAxis<'_>,
    (stores, reference): (&[stores::SurveyedStore], usize),
    frame: &FrameContext<'_>,
    has_moving_rest_frame: bool,
    (observation_info, object_name): (&casa_coordinates::ObsInfo, &str),
    projection: ([f64; 2], survey::WRange),
) -> Result<Vec<PreparedImageDomain>, PrepareError> {
    let mut domains = domains::prepare_domains(
        request,
        centre,
        (
            &spectral.image,
            spectral.output_channels,
            spectral.reference_frequency_hz,
        ),
        (observation_info, object_name),
        projection,
        domains::MaskPreparation::ForRun,
    )?;
    if request.specmode != SpecMode::Cube || has_moving_rest_frame || domains.len() < 2 {
        return Ok(domains);
    }
    let main_direction = domains[0].direction.reference_direction();
    for domain in domains.iter_mut().skip(1) {
        let ref_dir = domain.direction.reference_direction();
        if ref_dir == main_direction {
            continue;
        }
        let outlier_frame = FrameContext {
            anchor_time_mjd_seconds: frame.anchor_time_mjd_seconds,
            field_id: frame.field_id,
            phase: casa_core::measures::direction::MDirection::from_angles(
                ref_dir.longitude_rad(),
                ref_dir.latitude_rad(),
                ref_dir.frame().direction_ref(),
            ),
            direction: domain.direction,
            engine: frame.engine,
        };
        let outlier_spectral = spectral::prepare_axis(
            request,
            (stores, reference),
            None,
            &outlier_frame,
            None,
            None,
        )?;
        if outlier_spectral.output_channels == spectral.output_channels {
            domain.coordinates = direction::image_coordinates(
                domain.direction,
                domain.image_size,
                &request.stokes,
                &outlier_spectral.image,
                observation_info,
            );
            domain.spectral = Some(outlier_spectral.coordinate());
        }
    }
    Ok(domains)
}

/// The image geometry: the domains, the centre laws and the spectral axis.
fn geometry(
    request: &ImagingRequest,
    domains: &[PreparedImageDomain],
    centre: &Centre,
    spectral: &PreparedSpectralAxis<'_>,
) -> GeometryInput {
    let direction_dependent = matches!(
        request.gridder,
        Gridder::Mosaic { .. } | Gridder::Awproject(_) | Gridder::Awp2 { .. }
    );
    GeometryInput::new(
        domains.iter().map(PreparedImageDomain::spec).collect(),
        CentreLaws::new(
            centre.law.clone(),
            instrument::pointing_centre_law(&request.gridder),
        ),
        if direction_dependent {
            UvwCoordinateLaw::MosaicPhaseTrackingCentre
        } else {
            UvwCoordinateLaw::PhaseTrackingCentre
        },
        spectral.coordinate(),
    )
}

/// The primary beam the products are written with: the mosaic
/// sensitivity of a direction-dependent gridder, else the telescope's
/// analytic beam when `.pb` or `.image.pbcor` is asked for.
fn primary_beam_model(
    request: &ImagingRequest,
    catalogue: &Catalogue,
    pb_antennas: &[bool],
) -> Result<Option<AnalyticPrimaryBeamModel>, PrepareError> {
    Ok(match request.gridder {
        Gridder::Mosaic { .. } | Gridder::Awproject(_) | Gridder::Awp2 { .. } => {
            Some(AnalyticPrimaryBeamModel::MosaicSensitivity)
        }
        Gridder::Standard { .. } | Gridder::Wproject { .. }
            if request.write_pb || request.pbcor =>
        {
            Some(instrument::standard_primary_beam_model(
                catalogue,
                pb_antennas,
            )?)
        }
        Gridder::Standard { .. } | Gridder::Wproject { .. } => None,
    })
}

/// The density planes on each side of a cube's axis under `mosweight`:
/// `BriggsCubeWeightor::initImgWeightCol` keeps its `allSwingPad` of 4
/// with `multiField`, since each field's density is its own, and
/// `fillImgWeightCol` adds half of it at each end (`refpix[3] += swingpad
/// / 2`). Under `multiField` its four guard planes keep frequency
/// mosaics on the joint pass even for several MeasurementSets.
const PER_FIELD_CUBE_DENSITY_PADDING: usize = 2;

/// CASA's padded per-channel density grid of a cube with per-channel
/// density, in planes on each side: under `mosweight` (`per_field`) a
/// fixed [`PER_FIELD_CUBE_DENSITY_PADDING`], else the swing the data's
/// frames give ([`envelope::cube_density_padding`]).
fn cube_density_padding(
    request: &ImagingRequest,
    surveyed: &Surveyed<'_>,
    per_field: bool,
) -> Result<Option<usize>, PrepareError> {
    let (survey, spectral) = (surveyed.survey, surveyed.spectral);
    if request.specmode == SpecMode::Cubesource && request.weighting.per_channel_density() {
        if matches!(
            request.gridder,
            Gridder::Mosaic {
                mosweight: true,
                ..
            }
        ) && request.weighting == Weighting::Briggsbwtaper
            && request.perchanweightdensity
            && per_field
        {
            // `BriggsCubeWeightor::initImgWeightCol` keeps its four guard
            // planes for a single MS under multiField even with an ephemeris.
            stores::one_store(surveyed.stores, "a cube's per-channel density weighting")?;
            return Ok(Some(PER_FIELD_CUBE_DENSITY_PADDING));
        }
        let rest_aw = matches!(request.gridder, Gridder::Awproject(_))
            && matches!(request.weighting, Weighting::Briggs | Weighting::Uniform);
        if rest_aw {
            if !request.perchanweightdensity
                || request.interpolation != casa_ms::CubeInterpolation::Cubic
                || survey.source_frequency_reference != FrequencyRef::TOPO
                || survey.fields.len() != 1
                || request.uvtaper.is_some()
            {
                return Err(PrepareError::RestAwCubeDensity);
            }
            // A single field and window contribute one channel envelope to
            // estimateSwingChanPad, so the inter-envelope swing is zero.
            return Ok(Some((spectral.output_channels / 10).clamp(1, 4)));
        }
    }
    specification::refuse_source_frame_cube_density(request)?;
    if !specification::cube_density_padded(request) {
        return Ok(None);
    }
    // BriggsCubeWeightor::initImgWeightCol sets allSwingPad=4 for
    // multiField. This never triggers its >4 split for ordinary frequency
    // mosaics. Each (MS, field) already has a distinct density key.
    if per_field && matches!(request.gridder, Gridder::Mosaic { .. }) {
        return Ok(Some(PER_FIELD_CUBE_DENSITY_PADDING));
    }
    stores::one_store(surveyed.stores, "a cube's per-channel density weighting")?;
    if per_field {
        return Ok(Some(PER_FIELD_CUBE_DENSITY_PADDING));
    }
    let (last_hz, increment_hz) = match &spectral.wcs {
        casa_imaging_model::SpectralWcs::Tabular {
            channel_centres_hz, ..
        } => {
            // CASA estimates no swing in a shared spectral frame.
            if survey.source_frequency_reference == spectral.output_frequency_reference {
                return Ok(Some(0));
            }
            if channel_centres_hz.len() == 1 {
                // A constant table has no nonzero interval to divide the
                // swing by. Retain the one guard plane per side that stock
                // CASA uses for a constant optical cube in another frame.
                return Ok(Some(1));
            }
            (
                channel_centres_hz[channel_centres_hz.len() - 1],
                direction::ImageSpectralCoordinate::tabular_increment_hz(channel_centres_hz),
            )
        }
        casa_imaging_model::SpectralWcs::Linear { .. } => (
            spectral.reference_frequency_hz
                + (spectral.output_channels - 1) as f64 * spectral.increment_hz,
            spectral.increment_hz,
        ),
    };
    Ok(Some(envelope::cube_density_padding(
        (surveyed.catalogue, surveyed.engine),
        survey,
        &envelope::OutputAxis {
            frequency_reference: spectral.output_frequency_reference,
            centres_hz: [spectral.reference_frequency_hz, last_hz],
            channels: spectral.output_channels,
            increment_hz,
        },
    )?))
}

/// The native run's runtime, product publication and AW catalog, still to
/// be deployed: no directory exists and no AW cell is generated until
/// [`Deployment::deploy`].
pub(crate) struct Deployment {
    runtime: PendingRuntime,
    publication: ApplicationPublication,
    /// Every domain's output directory.
    output_directories: Vec<PathBuf>,
    aw: Option<AwPlan>,
    awp2: Option<crate::Awp2Deployment>,
    mosaic_voltage_pattern: Option<casa_numerics::PrimaryBeam>,
}

/// The run's runtime but for its device, which the compiled problem resolves
/// ([`Deployment::deploy`]); its spill directory is made canonical on
/// deployment.
struct PendingRuntime {
    host: crate::HostResources,
    resource_policy: crate::ResourcePolicy,
    grid_precision: Option<crate::GridPrecision>,
    ft_padding: Option<casa_imaging_operator::PaddingFactor>,
    cancel: crate::Cancel,
    spill_directory: PathBuf,
    diagnostics: crate::Diagnostics,
}

/// The AW catalog a run opens and, for a native cache, the cells to bring
/// to the request's policy.
struct AwPlan {
    root: PathBuf,
    native: Option<(NativeAwCachePolicy, NativeAwRequestInput)>,
    indexing: AwIndexing,
    resident_bytes: usize,
    /// Whether the run raises the bound into the memory its workers leave
    /// (`cf_resident_mb = auto`).
    automatic: bool,
}

/// The cell cache's bound for `cf_resident_mb = auto` before the run raises
/// it into the memory its workers leave (#449).
const AUTOMATIC_CELL_CACHE_FLOOR: usize = 256 << 20;

#[cfg(test)]
static AUTOMATIC_CELL_CACHE_FLOOR_OVERRIDE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn automatic_cell_cache_floor() -> usize {
    #[cfg(test)]
    {
        let overridden =
            AUTOMATIC_CELL_CACHE_FLOOR_OVERRIDE.load(std::sync::atomic::Ordering::Relaxed);
        if overridden != 0 {
            return overridden;
        }
    }
    AUTOMATIC_CELL_CACHE_FLOOR
}

/// RAII test guard lowering `cf_resident_mb = auto`'s starting floor (#807).
#[cfg(test)]
pub(crate) struct AutomaticCellCacheFloorGuard(usize);

#[cfg(test)]
impl Drop for AutomaticCellCacheFloorGuard {
    fn drop(&mut self) {
        AUTOMATIC_CELL_CACHE_FLOOR_OVERRIDE.store(self.0, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) fn override_automatic_cell_cache_floor(bytes: usize) -> AutomaticCellCacheFloorGuard {
    assert!(bytes > 0, "automatic cell cache floor must be positive");
    let previous =
        AUTOMATIC_CELL_CACHE_FLOOR_OVERRIDE.swap(bytes, std::sync::atomic::Ordering::Relaxed);
    AutomaticCellCacheFloorGuard(previous)
}

impl Deployment {
    pub(crate) fn main_coordinates(&self) -> &casa_coordinates::CoordinateSystem {
        self.publication.writer.main_coordinates()
    }
    /// Create every domain's output directory, settle the spill directory
    /// beside the main image, bring a native AW cache to the request's
    /// policy and grid on `backend`, the device the request resolved to on
    /// the compiled problem ([`crate::availability::resolve_backend`]).
    pub(crate) fn deploy(self, backend: BackendChoice) -> Result<ApplicationNative, PrepareError> {
        for directory in &self.output_directories {
            std::fs::create_dir_all(directory).map_err(|source| PrepareError::OutputDirectory {
                path: directory.clone(),
                source,
            })?;
        }
        let PendingRuntime {
            host,
            resource_policy,
            grid_precision,
            ft_padding,
            cancel,
            spill_directory,
            diagnostics,
        } = self.runtime;
        let spill_directory =
            spill_directory
                .canonicalize()
                .map_err(|source| PrepareError::OutputDirectory {
                    path: spill_directory.clone(),
                    source,
                })?;
        Ok(ApplicationNative {
            runtime: ApplicationRuntime {
                density: None,
                host,
                resource_policy,
                backend,
                grid_precision,
                ft_padding,
                cancel,
                spill_directory,
                diagnostics,
            },
            publication: self.publication,
            awp2: self.awp2,
            mosaic_voltage_pattern: self.mosaic_voltage_pattern,
            aw_catalog: self
                .aw
                .map(|aw| aw.deploy((&host, &resource_policy)))
                .transpose()?,
        })
    }
}

impl AwPlan {
    /// Under every policy the directory is compared with the request: its
    /// request manifest, the cells the request names, and any it does not
    /// (#735: a cell's conjugate beam and its lookup depend on the whole
    /// frequency list). Reuse needs a directory generated for this request,
    /// complete and holding nothing else. Generation fills in the absent
    /// cells of a matching or empty directory and refuses any other.
    /// Regeneration clears the cache first. The loader then checks each
    /// cell's sky increment against the image.
    ///
    /// The run reads a native cache under its shared [`NativeCacheLock`],
    /// held in the deployment for as long as the run lives, since cells load
    /// lazily. It writes one only under the exclusive lock, which it cannot
    /// take while another run reads the cache. After writing, it takes the
    /// shared lock again and checks the directory once more before it keeps
    /// it (#739 review). Generation is admitted on `admission`'s host and
    /// policy before it starts and released when it ends (#738).
    fn deploy(
        self,
        admission: (&crate::HostResources, &crate::ResourcePolicy),
    ) -> Result<AwCatalogDeployment, PrepareError> {
        let (lock, generation_workers, generation_fft_threads) = match &self.native {
            Some((policy, input)) => {
                let (lock, threading) = self.bring_native(*policy, input, admission)?;
                let (workers, fft_threads) = match threading {
                    Some((workers, fft_threads)) => (Some(workers), Some(fft_threads)),
                    None => (None, None),
                };
                (Some(Arc::new(lock)), workers, fft_threads)
            }
            None => (None, None, None),
        };
        Ok(AwCatalogDeployment {
            root: self.root,
            indexing: self.indexing,
            resident_bytes: self.resident_bytes,
            automatic: self.automatic,
            _lock: lock,
            generation_workers,
            generation_fft_threads,
        })
    }

    /// Bring the native cache to `policy` for `input` and return the shared
    /// lock the run keeps while it reads it ([`Self::deploy`]), and the
    /// `(workers, fft_threads)` that generated cells, if any did.
    fn bring_native(
        &self,
        policy: NativeAwCachePolicy,
        input: &NativeAwRequestInput,
        (host, resources): (&crate::HostResources, &crate::ResourcePolicy),
    ) -> Result<(NativeCacheLock, Option<(usize, usize)>), PrepareError> {
        let root = &self.root;
        let shared = NativeCacheLock::shared(root)?;
        let state = AwCatalog::native_cache_state(root, input)?;
        let fill = match policy {
            NativeAwCachePolicy::ReuseOnly | NativeAwCachePolicy::GenerateMissing
                if state.reusable() =>
            {
                return Ok((shared, None));
            }
            NativeAwCachePolicy::GenerateMissing if state.fillable() => true,
            NativeAwCachePolicy::ReuseOnly | NativeAwCachePolicy::GenerateMissing => {
                return Err(PrepareError::AwCacheNotReusable { state });
            }
            NativeAwCachePolicy::Regenerate => false,
        };
        drop(shared);
        let exclusive = NativeCacheLock::exclusive(root)?;
        // Fit the most workers up to the policy's core count and remaining
        // cells (#708); assign leftover cores to intra-cell FFT threads
        // (`workers * fft_threads <= available_workers`) while fitting free
        // memory for the owned threaded FFTW plans. Generation gives each
        // worker a unit (#747 review).
        let cells = if fill {
            state.expected - state.present
        } else {
            state.expected
        };
        let free = casa_imaging_runtime::free_memory(host, resources);
        let available_workers = resources.workers(host);
        let workers = (1..=available_workers.min(cells))
            .rev()
            .find(|&workers| AwCatalog::generation_bytes(input, workers) <= free)
            .unwrap_or(1);
        let max_fft_threads = (available_workers / workers).max(1);
        let fft_threads = (1..=max_fft_threads)
            .rev()
            .find(|&fft_threads| {
                AwCatalog::generation_bytes_with_fft_threads(input, workers, fft_threads) <= free
            })
            .unwrap_or(1);
        let generating = casa_imaging_runtime::OwnerBytes {
            cf_cells: AwCatalog::generation_bytes_with_fft_threads(input, workers, fft_threads),
            ..Default::default()
        }
        .admit(host, resources, "native AW generation")?;
        tracing::info!(
            "generating {cells} native AW cells into {} on {workers} workers ({fft_threads} FFT threads each)",
            root.display()
        );
        AwCatalog::generate_native_with_fft_threads(root, input, fill, workers, fft_threads)?;
        drop(generating);
        drop(exclusive);
        let shared = NativeCacheLock::shared(root)?;
        let state = AwCatalog::native_cache_state(root, input)?;
        if !state.reusable() {
            // Another run replaced the cache between our write and our read.
            return Err(PrepareError::AwCacheNotReusable { state });
        }
        Ok((shared, Some((workers, fft_threads))))
    }
}

/// The native run's deployment: the runtime with the paged cube state
/// beside the main image, the product controls and image writer, and the AW
/// plan.
fn deployment(
    request: &ImagingRequest,
    context: &RunContext,
    surveyed: &Surveyed<'_>,
    domains: &[PreparedImageDomain],
    centre: &Centre,
    telescope: &str,
) -> Result<Deployment, PrepareError> {
    let saved_radial_primary_beam = vptable::prepare(request, telescope, context)?;
    let primary_beam = if saved_radial_primary_beam.is_some() {
        Some(AnalyticPrimaryBeamModel::SavedRadial)
    } else {
        primary_beam_model(request, surveyed.catalogue, &surveyed.survey.pb_antennas)?
    };
    let primary_beam_centres = match primary_beam {
        None | Some(AnalyticPrimaryBeamModel::MosaicSensitivity) => None,
        Some(_) => Some(primary_beam_centres(domains, surveyed.stores, centre)?),
    };
    let parent = |path: &Path| {
        path.parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    };
    let mut controls = ContinuumProductControls::new(request.psfcutoff as f32).map_err(|_| {
        PrepareError::PsfCutoff {
            psfcutoff: request.psfcutoff,
        }
    })?;
    if request.explicit_mvc_grid {
        controls = match request.gridder {
            crate::Gridder::Standard { .. } => controls.with_direct_taylor_sum(),
            crate::Gridder::Mosaic { .. } => controls.with_common_beam_taylor_sum(),
            _ => controls,
        };
    }
    if let Some(model) = primary_beam {
        controls = controls.with_primary_beam_model(model);
    }
    Ok(Deployment {
        runtime: PendingRuntime {
            host: context.host,
            resource_policy: context.policy,
            grid_precision: request.gridprecision,
            ft_padding: request.ft_padding,
            cancel: context.cancel.clone(),
            spill_directory: parent(&request.imagename),
            diagnostics: request.diagnostics,
        },
        publication: ApplicationPublication {
            controls,
            primary_beam_centres,
            saved_radial_primary_beam,
            vla_selection_store: (primary_beam == Some(AnalyticPrimaryBeamModel::CasaVlaBand)
                && request.specmode == SpecMode::Cube
                && matches!(
                    surveyed.spectral.output_frequency_reference,
                    FrequencyRef::BARY | FrequencyRef::TOPO
                ))
            .then_some(surveyed.reference),
            saved_mem_model: request.deconvolver == Deconvolver::Mem && request.continued_model,
            writer: CasaImageWriter::for_domains(domains.iter().map(PreparedImageDomain::output)),
        },
        output_directories: domains
            .iter()
            .map(|domain| parent(&domain.output))
            .collect(),
        awp2: awp2::plan(request, surveyed, &domains[0], context)?,
        mosaic_voltage_pattern: vptable::prepare_mosaic(request, telescope, context)?,
        aw: match &request.gridder {
            Gridder::Awproject(aw) => Some(aw_plan(request, aw, surveyed, context)?),
            _ => None,
        },
    })
}

/// The AW catalog to open: a CASA cache read as it is, or a native cache
/// in CASA's format with the input its cells are generated from.
fn aw_plan(
    request: &ImagingRequest,
    aw: &AwProjection,
    surveyed: &Surveyed<'_>,
    context: &RunContext,
) -> Result<AwPlan, PrepareError> {
    let (root, native) = match &aw.cf_source {
        AwCfSource::CasaImport { cfcache } => (cfcache.clone(), None),
        AwCfSource::NativeEvla {
            native_cf_cache,
            native_cf_policy,
            ..
        } => {
            let first_cross = surveyed
                .survey
                .first_cross
                .ok_or(PrepareError::NoCrossCorrelationRow)?;
            let input = native_aw::resolve(request, aw, surveyed, first_cross, context)?;
            input.validate()?;
            (native_cf_cache.clone(), Some((*native_cf_policy, input)))
        }
    };
    let feed_zero_angles_rad = if native.is_none() || aw.computepastep != 360.0 {
        let mut feed_zero_angles = vec![0.0; surveyed.catalogue.windows.len()];
        for window in &surveyed.survey.spectral_windows {
            let spw = u32::try_from(window.spw_id).expect("a surveyed window fits u32");
            feed_zero_angles[window.spw_id] =
                native_aw::receptor_zero_angle(surveyed.catalogue, surveyed.msv2, spw)? as f32;
        }
        Some(feed_zero_angles.into())
    } else {
        None
    };
    let rotation = aw_rotation(
        request,
        aw,
        surveyed,
        feed_zero_angles_rad.as_deref(),
        context,
    )?;
    Ok(AwPlan {
        root,
        native,
        indexing: AwIndexing {
            conjugate_beams: aw.conjbeams,
            image_reference_hz: surveyed.spectral.reference_frequency_hz,
            pa_tolerance_rad: aw.pa_tolerance_rad(),
            feed_zero_angles_rad,
            rotation,
        },
        resident_bytes: match aw.cf_resident_mb {
            Some(megabytes) => megabytes
                .checked_mul(1 << 20)
                .ok_or(PrepareError::CfResidentSize { megabytes })?,
            None => automatic_cell_cache_floor(),
        },
        automatic: aw.cf_resident_mb.is_none(),
    })
}

fn aw_rotation(
    request: &ImagingRequest,
    aw: &AwProjection,
    surveyed: &Surveyed<'_>,
    feed: Option<&[f32]>,
    context: &RunContext,
) -> Result<Option<casa_imaging_operator::AwPaRotation>, PrepareError> {
    if aw.rotatepastep == 360.0 {
        return Ok(None);
    }
    let Some(feed) = feed else {
        return Err(PrepareError::AwRotationScope);
    };
    let evla = surveyed.survey.observation_ids.iter().all(|&id| {
        surveyed
            .catalogue
            .observations
            .get(id as usize)
            .is_some_and(|observation| matches!(observation.telescope.trim(), "EVLA" | "VLA"))
    });
    let windows = &surveyed.survey.spectral_windows;
    let multi_term = request.deconvolver == Deconvolver::Mtmfs && aw.wbawp;
    let first = windows.first().ok_or(PrepareError::AwRotationScope)?.spw_id;
    let feed_angle = feed[first];
    if (!multi_term && windows.len() != 1)
        || !evla
        || !aw.aterm
        || aw.computepastep != 360.0
        || surveyed.survey.fields.len() != 1
        || request.specmode != SpecMode::Mfs
        || (request.solves() && !multi_term && request.deconvolver != Deconvolver::Hogbom)
        || request.predicts_final_model()
        || request.tclean_restart
        || request.has_start_model()
        || request.savemodel != crate::SaveModel::None
        || !request.calcpsf
        || !request.calcres
    {
        return Err(PrepareError::AwRotationScope);
    }
    if multi_term && !one_rotation_traversal_per_window(surveyed) {
        return Err(PrepareError::AwRotationScope);
    }
    let epochs = surveyed.survey.window_epochs(first);
    // CASA walks each spectral window's buffers separately. A time-only
    // rotation key is shared by windows with the same usable timeline.
    if windows.iter().skip(1).any(|window| {
        feed[window.spw_id] != feed_angle
            || rotation_times(epochs)
                .ne(rotation_times(surveyed.survey.window_epochs(window.spw_id)))
    }) {
        return Err(PrepareError::AwRotationScope);
    }
    // The vector and the Arc slice can coexist while converting it.
    let _admission = casa_imaging_runtime::OwnerBytes {
        cf_cells: (2 * epochs.len() * size_of::<(f64, f32)>() + 2 * size_of::<usize>()) as u64,
        ..Default::default()
    }
    .admit(&context.host, &context.policy, "AW rotation epochs")?;
    let mut samples = Vec::with_capacity(epochs.len());
    for (time, field) in rotation_times(epochs) {
        let pa = native_aw::feed_pa(surveyed, time, field, feed_angle)?;
        samples.push((time, pa));
    }
    Ok(Some(casa_imaging_operator::AwPaRotation {
        step_rad: f64::from(aw.rotatepastep as f32).to_radians(),
        require_repeatable_schedule: multi_term,
        samples: samples.into(),
    }))
}

// CASA walks ARRAY_ID then DATA_DESC_ID before TIME. The survey merges
// partition epochs by time, so require one chronological traversal per
// window for the Taylor passes that share the rotation schedule.
fn one_rotation_traversal_per_window(surveyed: &Surveyed<'_>) -> bool {
    let selected = &surveyed.survey.partitions;
    if surveyed.stores.len() != 1 || selected.len() != surveyed.survey.spectral_windows.len() {
        return false;
    }
    surveyed.msv2.is_none_or(|ms| {
        let Some(array) = selected
            .first()
            .and_then(|first| ms.array_id(first.partition()))
        else {
            return false;
        };
        selected
            .iter()
            .all(|part| ms.array_id(part.partition()) == Some(array))
    })
}

fn rotation_times(epochs: &[survey::Epoch]) -> impl Iterator<Item = (f64, i32)> + '_ {
    epochs
        .iter()
        .filter(|epoch| epoch.has_unflagged_cross)
        .map(|epoch| (epoch.time_mjd_seconds, epoch.field_id))
}
