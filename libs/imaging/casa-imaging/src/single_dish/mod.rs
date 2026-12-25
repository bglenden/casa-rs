// SPDX-License-Identifier: LGPL-3.0-or-later
//! Total-power imaging through the observation boundary and the shared SD gridder.
mod coordinates;
mod geometry;
mod parameters;
mod plan;
mod pointing;
mod products;
mod spectral;
mod stream;
pub(crate) use parameters::{MsSelectorStrings, resolve_ms_selection};
pub use parameters::{TotalPowerParameters, default_parameters};
pub(crate) use plan::selected_partitions;
pub use products::{
    PublishedTotalPower, TotalPowerProducts, image_observation, publish_total_power,
};
pub use spectral::{SpectralGridSpec, SpectralMode, StokesSelection};
pub(crate) use spectral::{parse_axis_value, parse_interpolation, parse_outframe, parse_veltype};

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::PathBuf;

use crate::RunContext;
use casa_coordinates::{Coordinate, CoordinateSystem, DirectionCoordinate, StokesCoordinate};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::epoch::MEpoch;
use casa_core::measures::frequency::FrequencyRef;
use casa_imaging_runtime::{Admitted, Demand, admit, charge_process_caches};
use casa_imaging_singledish::{GridFunction, GridShape, Pointing, TotalPowerImage};
use casa_ms::CubeSpecMode;
use casa_observation::{FieldId, Observation, PartitionId, PointingDirection, ScanId, WindowId};

/// Which visibility/spectrum column a total-power gridding pass reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum TotalPowerDataColumn {
    /// CASA `tsdimaging` / `SDGrid` corrected fallback: `CORRECTED_DATA`, then `FLOAT_DATA`, then `DATA`.
    #[default]
    Auto,
    /// Observed spectra: `FLOAT_DATA` or `DATA` (never `CORRECTED_DATA`).
    Observed,
    /// Strict `CORRECTED_DATA` (error if absent).
    CorrectedStrict,
    /// Strict `MODEL_DATA` (error if absent).
    ModelStrict,
}

/// Internal options distinguishing `tsdimaging` from standalone `synthesisimager` SD passes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct TotalPowerGridOptions {
    pub data_column: TotalPowerDataColumn,
    pub pointing_direction: PointingDirection,
    pub dopsf: bool,
    /// `Some(min_weight)` divides data by weight where `weight > min_weight`;
    /// `None` preserves raw unnormalized `Σ(w · value · k)` and `Σ(w · k)`.
    pub normalize_min_weight: Option<f32>,
}

impl Default for TotalPowerGridOptions {
    fn default() -> Self {
        Self {
            data_column: TotalPowerDataColumn::Auto,
            pointing_direction: PointingDirection::Beam,
            dopsf: false,
            normalize_min_weight: Some(0.0),
        }
    }
}

/// Moving-source tracking mode requested via `phasecenter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MovingSource {
    /// Track the selected field's attached ephemeris (`phasecenter="TRACKFIELD"`).
    TrackField,
    /// Track a named solar-system body (`SUN`, `MOON`, `MERCURY`..`PLUTO`).
    Body(DirectionRef),
}

/// Explicit geometry and spectral/polarization gridding requested by `tsdimaging`.
#[derive(Clone)]
pub struct TotalPowerRequest {
    /// Direction coordinate, including phase centre, signed cells and reference pixels.
    pub direction: DirectionCoordinate,
    /// Image width and height.
    pub size: [usize; 2],
    /// Native input channels when `spectral` is `None`.
    pub channels: Range<usize>,
    /// Intent selector pattern; an empty string selects all intents.
    pub intent: String,
    /// CASA's gridding function and resolved pixel parameters.
    pub kernel: GridFunction,
    /// Rest frequency override, Hz; otherwise SOURCE, then mean SPW frequency.
    pub rest_frequency_hz: Option<f64>,
    /// Selected spectral windows; empty selects all compatible windows.
    pub windows: Vec<WindowId>,
    /// Optional per-window selected channel indices (`spw='0:10~50'`).
    pub window_channels: BTreeMap<WindowId, Vec<usize>>,
    /// Selected fields; empty selects all fields.
    pub fields: Vec<FieldId>,
    /// Selected autocorrelation antennas; empty selects all antennas.
    pub antennas: Vec<casa_observation::AntennaId>,
    /// Selected scans; empty selects all scans.
    pub scans: Vec<ScanId>,
    /// Optional moving-source tracking relative to first sample direction.
    pub moving_source: Option<MovingSource>,
    /// Optional CASA spectral regridding specification (`mode`, `outframe`, `veltype`, ...).
    /// When `None`, grids `channels` natively without spectral regridding.
    pub spectral: Option<SpectralGridSpec>,
    /// Output polarization planes and flag-merging policy.
    pub stokes: StokesSelection,
}

/// The admitted scientific arrays and their coordinates, before publication.
pub struct TotalPowerOutcome {
    /// Image and weight, with the grid's retained reservation.
    pub arrays: Admitted<TotalPowerImage>,
    /// Shared image/weight WCS.
    pub coordinates: CoordinateSystem,
    /// Selected unflagged sample pointings, for raster/beam estimation.
    pub sampling: Vec<Pointing>,
    source_partition: PartitionId,
}

/// Why total-power imaging could not be prepared or run.
#[derive(Debug, thiserror::Error)]
pub enum TotalPowerError {
    /// Invalid setup, failed admission or observation/image I/O.
    #[error("tsdimaging: {0}")]
    Execution(String),
    /// A data-dependent mode outside the task's current core.
    #[error("tsdimaging: {behavior} is not implemented; see #{issue}")]
    Unsupported {
        /// Requested observable behavior.
        behavior: &'static str,
        /// Work item owning the remaining implementation.
        issue: u32,
    },
}

fn failure(error: impl std::fmt::Display) -> TotalPowerError {
    TotalPowerError::Execution(error.to_string())
}

/// Open one or more inputs with bounded admission and execute resolved CASA parameters.
///
/// # Errors
/// Invalid parameters, observation opening, admission, gridding or publication.
pub fn image_from_parameters(
    values: &serde_json::Map<String, serde_json::Value>,
    context: &RunContext,
) -> Result<PublishedTotalPower, TotalPowerError> {
    let parameters = TotalPowerParameters(values);
    charge_process_caches(&context.host, &context.policy).map_err(failure)?;
    let _metadata = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power task parameters",
            memory: 16 << 10,
        },
    )
    .map_err(failure)?;
    parameters.validate_unimplemented()?;
    let paths = parameters.inputs()?;
    if paths.len() == 1 {
        let opened = crate::compile::opening::open_observation(
            &paths[0],
            Default::default(),
            (&context.host, &context.policy),
        )
        .map_err(failure)?;
        let observation = opened.value.observation();
        let _selection = admit(
            &context.host,
            &context.policy,
            &Demand {
                phase: "total-power parameter selection",
                memory: (8 * observation.catalogue().partitions.len()) as u64,
            },
        )
        .map_err(failure)?;
        let (request, products) = parameters.request(observation, context)?;
        return image_observation(observation, &request, &products, context);
    }
    image_multi_ms(&parameters, &paths, context)
}

/// Merge sparse `tsdimaging` overrides over [`default_parameters`] and execute
/// total-power imaging.
///
/// # Errors
///
/// Invalid parameters, observation opening, admission, gridding or publication.
pub fn image_from_sparse_parameters(
    overrides: &serde_json::Map<String, serde_json::Value>,
    context: &RunContext,
) -> Result<PublishedTotalPower, TotalPowerError> {
    charge_process_caches(&context.host, &context.policy).map_err(failure)?;
    let _sparse = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power sparse parameter defaults",
            memory: 16 << 10,
        },
    )
    .map_err(failure)?;
    let mut merged = default_parameters();
    for (key, value) in overrides {
        merged.insert(key.clone(), value.clone());
    }
    image_from_parameters(&merged, context)
}

/// Resolve total-power coordinates, shape, and telescope metadata without gridding.
pub(crate) fn plan_observation(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
    context: &RunContext,
) -> Result<(CoordinateSystem, GridShape, String), TotalPowerError> {
    charge_process_caches(&context.host, &context.policy).map_err(failure)?;
    let _metadata = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power planning and coordinates",
            memory: (16 << 10) + (8 * observation.catalogue().partitions.len()) as u64,
        },
    )
    .map_err(failure)?;
    let _measures_memory = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )
    .map_err(failure)?;
    let measures = casa_ms::open_measures_runtime().map_err(failure)?;
    let partitions = plan::selected_partitions(
        observation.catalogue(),
        &request.intent,
        &request.windows,
        &request.fields,
        &request.scans,
    )?;
    let earliest = stream::earliest_selected_epoch(
        observation,
        &partitions,
        &request.fields,
        &request.antennas,
        &request.scans,
        context,
    )?;
    let anchor = if needs_anchor_epoch(observation, request)? {
        earliest.as_ref()
    } else {
        None
    };
    let plan = plan::Plan::new(observation, request, anchor, &measures)?;
    let mut coordinates = plan.coordinates;
    let catalogue = observation.catalogue();
    let source = catalogue.observation(catalogue.partition(plan.partitions[0]).observation);
    if request.spectral.is_none() {
        coordinates::set_single_channel_frame(
            &mut coordinates,
            catalogue,
            plan.partitions[0],
            &request.direction,
            earliest.as_ref(),
            &measures,
        )?;
    }
    let information = coordinates.obs_info_mut();
    information.telescope = source.telescope.clone();
    information.observer = source.observers.first().cloned().unwrap_or_default();
    information.date = earliest;
    Ok((coordinates, plan.shape, source.telescope.clone()))
}

/// Grid an observation's selected autocorrelations in the image plane.
///
/// The numerical core reads MSv2 and MSv4 through `casa-observation`.
/// Inputs stay read-only; publication is a separate final operation.
///
/// # Errors
/// Missing intent/data, incompatible spectral axes, unsupported correlation or
/// pointing cases, invalid geometry, resource admission or observation I/O.
pub fn grid_observation(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
    context: &RunContext,
) -> Result<TotalPowerOutcome, TotalPowerError> {
    grid_observation_with_options(
        observation,
        request,
        TotalPowerGridOptions::default(),
        context,
    )
}

/// Grid an observation with explicit column, pointing, PSF, and normalization policy.
pub(crate) fn grid_observation_with_options(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
    options: TotalPowerGridOptions,
    context: &RunContext,
) -> Result<TotalPowerOutcome, TotalPowerError> {
    if context.cancel.is_cancelled() {
        return Err(failure("cancelled before gridding"));
    }
    charge_process_caches(&context.host, &context.policy).map_err(failure)?;
    let mut metadata = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power planning and coordinates",
            memory: (16 << 10) + (8 * observation.catalogue().partitions.len()) as u64,
        },
    )
    .map_err(failure)?;
    let _measures_memory = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )
    .map_err(failure)?;
    let measures = casa_ms::open_measures_runtime().map_err(failure)?;
    let anchor_epoch = if needs_anchor_epoch(observation, request)? {
        let partitions = plan::selected_partitions(
            observation.catalogue(),
            &request.intent,
            &request.windows,
            &request.fields,
            &request.scans,
        )?;
        stream::earliest_selected_epoch(
            observation,
            &partitions,
            &request.fields,
            &request.antennas,
            &request.scans,
            context,
        )?
    } else {
        None
    };
    let plan = plan::Plan::new(observation, request, anchor_epoch.as_ref(), &measures)?;
    let (mut grid, _kernel_memory) = plan.grid(observation, request, context)?;
    let (sampling, sampling_memory, date) = stream::grid(
        observation,
        request,
        &plan.axis,
        options,
        context,
        &plan.partitions,
        &measures,
        &mut grid,
    )?;
    let mut arrays = match options.normalize_min_weight {
        Some(min_weight) => grid.finish_with_min_weight(min_weight),
        None => grid.finish_raw(),
    };
    arrays.reservation.join(sampling_memory);
    metadata.retain(16 << 10);
    arrays.reservation.join(metadata);
    let mut coordinates = plan.coordinates;
    let catalogue = observation.catalogue();
    let source = catalogue.observation(catalogue.partition(plan.partitions[0]).observation);
    if request.spectral.is_none() {
        coordinates::set_single_channel_frame(
            &mut coordinates,
            catalogue,
            plan.partitions[0],
            &request.direction,
            date.as_ref(),
            &measures,
        )?;
    }
    let information = coordinates.obs_info_mut();
    information.telescope = source.telescope.clone();
    information.observer = source.observers.first().cloned().unwrap_or_default();
    information.date = date;
    Ok(TotalPowerOutcome {
        arrays,
        coordinates,
        sampling,
        source_partition: plan.partitions[0],
    })
}

fn needs_anchor_epoch(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
) -> Result<bool, TotalPowerError> {
    let Some(spec) = &request.spectral else {
        return Ok(false);
    };
    if spec.specmode == CubeSpecMode::Cubedata {
        return Ok(false);
    }
    let catalogue = observation.catalogue();
    let partitions = plan::selected_partitions(
        catalogue,
        &request.intent,
        &request.windows,
        &request.fields,
        &request.scans,
    )?;
    let source_frame = catalogue.partition(partitions[0]).frequency_frame;
    let out_frame = spec.outframe.unwrap_or(FrequencyRef::LSRK);
    Ok(source_frame != out_frame
        || (out_frame != FrequencyRef::LSRK && out_frame != FrequencyRef::REST))
}

struct SurveyedMs {
    orig_index: usize,
    path: PathBuf,
    selection: parameters::MsSelection,
    partitions: Vec<PartitionId>,
    earliest_epoch: Option<MEpoch>,
    earliest_mjd_s: f64,
    windows: Vec<spectral::WindowAxis>,
    all_partitions_identical: bool,
    source_frame: FrequencyRef,
    telescope: String,
    observer: String,
    dish_m: Option<f64>,
    beam_source: products::BeamSource,
    default_unit: String,
    rest_frequency_hz: f64,
    anchor_field: FieldId,
}

/// Survey, chronologically sort, plan shared geometry/spectral axis, and
/// sequentially stream multiple MeasurementSets into one shared grid.
fn image_multi_ms(
    parameters: &TotalPowerParameters<'_>,
    paths: &[PathBuf],
    context: &RunContext,
) -> Result<PublishedTotalPower, TotalPowerError> {
    if context.cancel.is_cancelled() {
        return Err(failure("cancelled before multi-MS imaging"));
    }
    let selectors = parameters.per_ms_selectors(paths.len())?;
    let spectral_spec = parameters.spectral_spec()?;
    let stokes = parameters.stokes()?;
    let rest_override = parameters.rest_frequency_override()?;
    let sizes = parameters.list("imsize")?;
    let cells = parameters.list("cell")?;
    let phasecenter = parameters.text("phasecenter")?;

    let mut metadata = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power multi-MS survey metadata",
            memory: (32 << 10) + (paths.len() * 4096) as u64,
        },
    )
    .map_err(failure)?;
    let _measures_mem = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )
    .map_err(failure)?;
    let measures = casa_ms::open_measures_runtime().map_err(failure)?;

    let mut surveyed = survey_inputs(paths, &selectors, &stokes, rest_override, context)?;
    // Match CASA `task_tsdimaging.py::sort_vis`: chronological order by earliest timestamp.
    surveyed.sort_by(|a, b| a.earliest_mjd_s.total_cmp(&b.earliest_mjd_s));
    let rep_sorted_idx = surveyed
        .iter()
        .position(|s| s.orig_index == 0)
        .expect("representative MS present");
    let rep_rest_hz = surveyed[rep_sorted_idx].rest_frequency_hz;
    let rep_unit = surveyed[rep_sorted_idx].default_unit.clone();
    let rep_beam = surveyed[rep_sorted_idx].beam_source.clone();

    let products = parameters.products(rep_unit)?;
    let prepared = products::prepare(&products, context)?;

    let (direction, size, moving_source, axis) = resolve_multi_ms_geometry_and_axis(
        &surveyed,
        &spectral_spec,
        &sizes,
        &cells,
        phasecenter,
        rep_rest_hz,
        &measures,
        context,
    )?;

    let shape = GridShape {
        nx: size[0],
        ny: size[1],
        planes: stokes.planes.len(),
        channels: axis.nchan(),
    };
    plan::validate_grid_shape(shape, &direction)?;
    let kernel = parameters.kernel(direction.increment()[0].abs())?;
    let (mut grid, _kernel_mem) = plan::allocate_grid(
        shape,
        &direction,
        kernel,
        stokes.flag_merge,
        &surveyed[0].telescope,
        axis.reference_frequency_hz(),
        context,
    )?;

    let mut streamer = stream::StreamContext::new(axis.nchan(), size[1], context)?;
    for (sorted_idx, item) in surveyed.iter().enumerate() {
        let opened = crate::compile::opening::open_observation(
            &item.path,
            Default::default(),
            (&context.host, &context.policy),
        )
        .map_err(failure)?;
        let obs = opened.value.observation();
        if moving_source == Some(MovingSource::TrackField) {
            plan::validate_partitions(
                obs.catalogue(),
                &item.partitions,
                &item.selection.fields,
                moving_source,
                &stokes,
            )?;
        }
        let native_channels = 0..obs
            .catalogue()
            .partition(item.partitions[0])
            .frequencies_hz
            .len();
        let slice = stream::ObservationSlice {
            partitions: &item.partitions,
            fields: &item.selection.fields,
            antennas: &item.selection.antennas,
            scans: &item.selection.scans,
            window_channels: &item.selection.window_channels,
            native_channels,
        };
        let collect = sorted_idx == rep_sorted_idx
            || (sorted_idx > rep_sorted_idx && !streamer.has_sampling());
        streamer.stream_observation(
            obs,
            &slice,
            &axis,
            &direction,
            moving_source,
            &stokes,
            TotalPowerGridOptions::default(),
            &measures,
            &mut grid,
            collect,
            context,
        )?;
    }

    let (sampling, sampling_memory, date) = streamer.finish();
    let mut arrays = grid.finish();
    arrays.reservation.join(sampling_memory);
    metadata.retain(16 << 10);
    arrays.reservation.join(metadata);

    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(direction.clone());
    coords.add_coordinate(StokesCoordinate::new(stokes.planes.clone()));
    coords.add_coordinate(axis.coordinate);
    let info = coords.obs_info_mut();
    info.telescope = surveyed[0].telescope.clone();
    info.observer = surveyed[0].observer.clone();
    info.date = date;

    let outcome = TotalPowerOutcome {
        arrays,
        coordinates: coords,
        sampling,
        source_partition: surveyed[0].partitions[0],
    };
    products::publish_prepared_with_beam(
        &rep_beam, kernel, &direction, &products, context, outcome, prepared,
    )
}

type MultiMsGeometryAndAxis = (
    DirectionCoordinate,
    [usize; 2],
    Option<MovingSource>,
    spectral::ResolvedSpectralAxis,
);

/// Open the chronologically earliest MS once to resolve the shared sky geometry
/// (scanning all MSs sequentially only if `imsize`/`phasecenter` is automatic)
/// and build the shared output spectral axis.
#[allow(clippy::too_many_arguments)]
fn resolve_multi_ms_geometry_and_axis(
    surveyed: &[SurveyedMs],
    spectral_spec: &SpectralGridSpec,
    sizes: &[serde_json::Value],
    cells: &[serde_json::Value],
    phasecenter: &str,
    rep_rest_hz: f64,
    measures: &std::sync::Arc<dyn casa_core::measures::MeasuresProvider>,
    context: &RunContext,
) -> Result<MultiMsGeometryAndAxis, TotalPowerError> {
    let first = &surveyed[0];
    let opened_first = crate::compile::opening::open_observation(
        &first.path,
        Default::default(),
        (&context.host, &context.policy),
    )
    .map_err(failure)?;
    let first_obs = opened_first.value.observation();
    let (direction, size, moving_source) = geometry::resolve_direction_and_size_multi(
        first_obs.catalogue(),
        first.dish_m,
        geometry::GeometrySpec {
            size_arg: sizes,
            cell_arg: cells,
            phasecenter,
            frequency_hz: rep_rest_hz,
        },
        measures,
        context,
        |bounds, first_moving, base_frame, moving| {
            for (idx, item) in surveyed.iter().enumerate() {
                if idx == 0 {
                    geometry::accumulate_pointing_extent(
                        first_obs,
                        &item.partitions,
                        &item.selection.fields,
                        &item.selection.antennas,
                        &item.selection.scans,
                        base_frame,
                        moving,
                        measures,
                        bounds,
                        first_moving,
                        context,
                    )?;
                } else {
                    let opened = crate::compile::opening::open_observation(
                        &item.path,
                        Default::default(),
                        (&context.host, &context.policy),
                    )
                    .map_err(failure)?;
                    geometry::accumulate_pointing_extent(
                        opened.value.observation(),
                        &item.partitions,
                        &item.selection.fields,
                        &item.selection.antennas,
                        &item.selection.scans,
                        base_frame,
                        moving,
                        measures,
                        bounds,
                        first_moving,
                        context,
                    )?;
                }
            }
            Ok(())
        },
    )?;
    let (all_identical, any_chan_subsel) = surveyed_spectral_uniformity(surveyed);
    let axis = spectral::ResolvedSpectralAxis::build(
        spectral_spec,
        first_obs.catalogue(),
        &first.windows,
        first.source_frame,
        first.earliest_epoch.as_ref(),
        first.anchor_field,
        &direction,
        rep_rest_hz,
        all_identical,
        any_chan_subsel,
        measures,
    )?;
    Ok((direction, size, moving_source, axis))
}

fn survey_inputs(
    paths: &[PathBuf],
    selectors: &[parameters::MsSelectorStrings],
    stokes: &StokesSelection,
    rest_override: Option<f64>,
    context: &RunContext,
) -> Result<Vec<SurveyedMs>, TotalPowerError> {
    let mut surveyed = Vec::with_capacity(paths.len());
    for (orig_index, (path, sel_str)) in paths.iter().zip(selectors).enumerate() {
        let opened = crate::compile::opening::open_observation(
            path,
            Default::default(),
            (&context.host, &context.policy),
        )
        .map_err(failure)?;
        let obs = opened.value.observation();
        let cat = obs.catalogue();
        let selection = parameters::resolve_ms_selection(cat, sel_str)?;
        let partitions = plan::selected_partitions(
            cat,
            &selection.intent,
            &selection.windows,
            &selection.fields,
            &selection.scans,
        )?;
        plan::validate_partitions(cat, &partitions, &selection.fields, None, stokes)?;
        let earliest_epoch = stream::earliest_selected_epoch(
            obs,
            &partitions,
            &selection.fields,
            &selection.antennas,
            &selection.scans,
            context,
        )?;
        let earliest_mjd_s = earliest_epoch
            .as_ref()
            .map_or(f64::INFINITY, |e| e.value().as_mjd() * 86_400.0);
        let first_id = partitions[0];
        let entry = cat.partition(first_id);
        let obs_meta = cat.observation(entry.observation);
        let (windows, all_partitions_identical) =
            plan::collect_window_axes(cat, &partitions, &selection.window_channels);
        let dish_m = geometry::first_selected_dish_diameter_m(cat, first_id, &selection.antennas)?;
        let beam_source = products::BeamSource::from_catalogue(cat, first_id, &selection.antennas)?;
        let rest_frequency_hz = coordinates::rest_frequency(
            cat,
            first_id,
            rest_override,
            !selection.windows.is_empty(),
        )?;
        let anchor_field = entry
            .fields
            .iter()
            .copied()
            .find(|f| selection.fields.is_empty() || selection.fields.contains(f))
            .or_else(|| entry.fields.first().copied())
            .unwrap_or(FieldId(0));
        surveyed.push(SurveyedMs {
            orig_index,
            path: path.clone(),
            selection,
            partitions,
            earliest_epoch,
            earliest_mjd_s,
            windows,
            all_partitions_identical,
            source_frame: entry.frequency_frame,
            telescope: obs_meta.telescope.clone(),
            observer: obs_meta.observers.first().cloned().unwrap_or_default(),
            dish_m,
            beam_source,
            default_unit: parameters::default_brightness_unit(entry),
            rest_frequency_hz,
            anchor_field,
        });
    }
    Ok(surveyed)
}

fn surveyed_spectral_uniformity(surveyed: &[SurveyedMs]) -> (bool, bool) {
    let first_frame = surveyed[0].source_frame;
    let first_freqs = &surveyed[0].windows[0].frequencies_hz;
    let mut all_identical = surveyed[0].windows.len() == 1;
    let mut any_chan_subsel = false;
    for item in surveyed {
        if !item.all_partitions_identical
            || item.source_frame != first_frame
            || item.windows.len() != 1
            || item.windows[0].frequencies_hz != *first_freqs
        {
            all_identical = false;
        }
        if !item.selection.window_channels.is_empty() {
            any_chan_subsel = true;
        }
    }
    (all_identical, any_chan_subsel)
}
