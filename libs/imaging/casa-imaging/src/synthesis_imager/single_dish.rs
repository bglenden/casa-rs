// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish (`gridder='singledish'`) support for `synthesisimager`:
//! `defineimage`, `makesdimage`, `makesdpsf`, and `makeimage`.

use super::make_image::{
    MakeImageKind, lock_image_target, normalize_psf_cube, publish_array_atomically,
};
use super::{ImagerError, Options, err, run_context};
use crate::normalizer::Store;
use crate::restart::product_path;
use crate::single_dish::{
    MsSelectorStrings, SpectralGridSpec, SpectralMode, StokesSelection, TotalPowerDataColumn,
    TotalPowerGridOptions, TotalPowerRequest, grid_observation_with_options, parse_axis_value,
    parse_interpolation, parse_outframe, parse_veltype, plan_observation, resolve_ms_selection,
    selected_partitions,
};
use crate::synthesis_params::Input;
use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
use casa_core::measures::direction::DirectionRef;
use casa_core::quanta::casacore::mvangle_radians;
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayD, ArrayValue as A, RecordValue as Record, ScalarValue as S, Value as V};
use casa_imaging_singledish::{GridFunction, GridShape, KernelParameters};
use casa_ms::{CubeAxisValue, CubeSpecMode};
use casa_observation::{Catalogue, PointingDirection};
use ndarray::IxDyn;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Resolved single-dish field configuration held between `synthesisimager` calls.
pub(crate) struct SingleDishField {
    pub(crate) store: Arc<Store>,
    pub(crate) ms_path: PathBuf,
    pub(crate) request: TotalPowerRequest,
    pub(crate) coordinates: CoordinateSystem,
    pub(crate) shape: GridShape,
    pub(crate) telescope: String,
    pub(crate) default_data_column: TotalPowerDataColumn,
    pub(crate) pointing_direction: PointingDirection,
    pub(crate) min_weight: f32,
}

/// Resolve a single-dish field from `selectdata` + `defineimage` records.
pub(super) fn define_single_dish(
    options: &Options,
    selected_field_id: i32,
    image: &Record,
    grid: &Record,
) -> Result<SingleDishField, String> {
    let p = Input(image);
    let g = Input(grid);
    let name = p.text("imagename", "")?;
    if g.text("imagename", "")? != name {
        return Err("Gridding imagename must match image imagename".into());
    }
    if g.integer("facets", 1)? != 1 || p.integer("nterms", 1)? != 1 {
        return Err("Single-dish gridding requires facets=1 and nterms=1 (#2792)".into());
    }
    if g.flag("clipminmax", false)? {
        return Err("Single-dish clipminmax=True is not supported (#938, #2792)".into());
    }
    let min_weight = g.float("minweight", 0.0)?;
    if !min_weight.is_finite() || min_weight < 0.0 {
        return Err("minweight must be finite and non-negative".into());
    }
    let projection = p.text("projection", "SIN")?;
    if !projection.eq_ignore_ascii_case("SIN") {
        return Err("Single-dish non-SIN projection is not supported (#938)".into());
    }
    let pointing_direction = parse_pointing_column(&g.text("pointingcolumntouse", "")?)?;
    validate_sd_selection(options)?;

    let ms_path = PathBuf::from(
        options
            .get("vis")
            .and_then(serde_json::Value::as_str)
            .ok_or("Call selectdata first")?,
    );
    let context = run_context()?;
    let opened = crate::compile::opening::open_observation(
        &ms_path,
        Default::default(),
        (&context.host, &context.policy),
    )
    .map_err(err)?;
    let observation = opened.value.observation();
    let catalogue = observation.catalogue();

    let selectors = MsSelectorStrings {
        field: option_str(options, "field"),
        spw: option_str(options, "spw"),
        antenna: option_str(options, "antenna"),
        scan: option_str(options, "scan"),
        intent: option_str(options, "intent"),
        timerange: option_str(options, "timerange"),
    };
    let selection = resolve_ms_selection(catalogue, &selectors).map_err(err)?;
    let partitions = selected_partitions(
        catalogue,
        &selection.intent,
        &selection.windows,
        &selection.fields,
        &selection.scans,
    )
    .map_err(err)?;

    let size = parse_imsize(image)?;
    let cell = parse_cell_rad(image)?;
    let (frame, center) = resolve_phasecenter(catalogue, selected_field_id, image)?;
    let direction = DirectionCoordinate::new(
        frame,
        Projection::new(ProjectionType::SIN),
        center,
        [-cell[0], cell[1]],
        [(size[0] / 2) as f64, (size[1] / 2) as f64],
    );
    let kernel = parse_kernel(&g, cell[1])?;
    let stokes = StokesSelection::parse(&p.text("stokes", "I")?).map_err(err)?;
    let rest_frequency_hz = parse_restfreq(image)?;
    let first_entry = catalogue.partition(partitions[0]);
    let native_count = selection
        .window_channels
        .get(&first_entry.window)
        .filter(|v| !v.is_empty())
        .map_or(first_entry.frequencies_hz.len(), Vec::len);
    let spectral = build_spectral_spec(&p, &g, native_count)?;

    let request = TotalPowerRequest {
        direction,
        size,
        channels: 0..first_entry.frequencies_hz.len(),
        intent: selection.intent,
        kernel,
        rest_frequency_hz,
        windows: selection.windows,
        window_channels: selection.window_channels,
        fields: selection.fields,
        antennas: selection.antennas,
        scans: selection.scans,
        moving_source: None,
        spectral: Some(spectral),
        stokes,
    };
    let (coordinates, shape, telescope) =
        plan_observation(observation, &request, &context).map_err(err)?;
    let prefix = std::path::absolute(name).map_err(err)?;
    let default_data_column = parse_data_column(&option_str(options, "datacolumn"))?;
    Ok(SingleDishField {
        store: Arc::new(Store::single(prefix)),
        ms_path,
        request,
        coordinates,
        shape,
        telescope,
        default_data_column,
        pointing_direction,
        min_weight,
    })
}

/// Execute `makesdimage()` (`do_psf = false`) or `makesdpsf()` (`do_psf = true`).
///
/// Matches CASA `SynthesisImagerVi2::makeSdImage`: writes unnormalized `.image`
/// (or `.psf`), `.weight`, and `.sumwt` (`1.0` with `useweightimage = True`).
pub(super) fn make_sd_products(field: &SingleDishField, do_psf: bool) -> Result<(), ImagerError> {
    let main_suffix = if do_psf { "psf" } else { "image" };
    let img_shape = [
        field.shape.nx,
        field.shape.ny,
        field.shape.planes,
        field.shape.channels,
    ];
    let sumwt_shape = [1, 1, field.shape.planes, field.shape.channels];
    let main_path = product_path(&field.store.prefix, main_suffix);
    let weight_path = product_path(&field.store.prefix, "weight");
    let sumwt_path = product_path(&field.store.prefix, "sumwt");

    let locked_main = lock_image_target(&main_path, img_shape, &field.coordinates)?;
    let locked_weight = lock_image_target(&weight_path, img_shape, &field.coordinates)?;
    let locked_sumwt = lock_image_target(&sumwt_path, sumwt_shape, &field.coordinates)?;

    let grid_options = TotalPowerGridOptions {
        data_column: field.default_data_column,
        pointing_direction: field.pointing_direction,
        dopsf: do_psf,
        normalize_min_weight: None,
    };
    let outcome = run_single_dish_grid(field, grid_options)?;
    let main_array = if do_psf {
        &outcome.arrays.value.weight
    } else {
        &outcome.arrays.value.image
    };
    let weight_array = &outcome.arrays.value.weight;
    let sumwt_array = ArrayD::<f32>::from_elem(IxDyn(&sumwt_shape), 1.0_f32);

    let mut base_misc = Record::default();
    if !field.telescope.is_empty() {
        base_misc.upsert("INSTRUME", S::String(field.telescope.clone()).into());
    }
    let mut sumwt_misc = base_misc.clone();
    sumwt_misc.upsert("useweightimage", S::Bool(true).into());

    publish_array_atomically(
        &main_path,
        locked_main,
        main_array,
        &outcome.coordinates,
        Some(&base_misc),
    )?;
    publish_array_atomically(
        &weight_path,
        locked_weight,
        weight_array,
        &outcome.coordinates,
        Some(&base_misc),
    )?;
    publish_array_atomically(
        &sumwt_path,
        locked_sumwt,
        &sumwt_array,
        &outcome.coordinates,
        Some(&sumwt_misc),
    )?;
    Ok(())
}

/// Execute standalone `synthesisimager.makeimage` on a single-dish field.
pub(super) fn make_single_dish_image(
    field: &SingleDishField,
    kind: MakeImageKind,
    target: &Path,
) -> Result<(), ImagerError> {
    let shape = [
        field.shape.nx,
        field.shape.ny,
        field.shape.planes,
        field.shape.channels,
    ];
    if kind == MakeImageKind::Psf && (shape[0] < 32 || shape[1] < 32) {
        return Err(ImagerError::Runtime(
            "Will not normalize images less than 32 pixels".into(),
        ));
    }
    let locked = lock_image_target(target, shape, &field.coordinates)?;
    let (pixels, coords) = match kind {
        MakeImageKind::SingleDish | MakeImageKind::Corrected => {
            let outcome = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: TotalPowerDataColumn::Auto,
                    pointing_direction: field.pointing_direction,
                    dopsf: false,
                    normalize_min_weight: Some(field.min_weight),
                },
            )?;
            (outcome.arrays.value.image, outcome.coordinates)
        }
        MakeImageKind::SingleDishObserved | MakeImageKind::Observed => {
            let outcome = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: TotalPowerDataColumn::Observed,
                    pointing_direction: field.pointing_direction,
                    dopsf: false,
                    normalize_min_weight: Some(field.min_weight),
                },
            )?;
            (outcome.arrays.value.image, outcome.coordinates)
        }
        MakeImageKind::Model => {
            let outcome = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: TotalPowerDataColumn::ModelStrict,
                    pointing_direction: field.pointing_direction,
                    dopsf: false,
                    normalize_min_weight: Some(field.min_weight),
                },
            )?;
            (outcome.arrays.value.image, outcome.coordinates)
        }
        MakeImageKind::Residual => {
            let corr = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: TotalPowerDataColumn::CorrectedStrict,
                    pointing_direction: field.pointing_direction,
                    dopsf: false,
                    normalize_min_weight: None,
                },
            )?;
            let model = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: TotalPowerDataColumn::ModelStrict,
                    pointing_direction: field.pointing_direction,
                    dopsf: false,
                    normalize_min_weight: None,
                },
            )?;
            let mut diff = corr.arrays.value.image;
            let weight = &corr.arrays.value.weight;
            ndarray::Zip::from(&mut diff)
                .and(&model.arrays.value.image)
                .and(weight)
                .for_each(|d, &m, &w| {
                    *d = if w > field.min_weight {
                        (*d - m) / w
                    } else {
                        0.0
                    };
                });
            (diff, corr.coordinates)
        }
        MakeImageKind::Coverage => {
            let outcome = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: field.default_data_column,
                    pointing_direction: field.pointing_direction,
                    dopsf: true,
                    normalize_min_weight: None,
                },
            )?;
            (outcome.arrays.value.weight, outcome.coordinates)
        }
        MakeImageKind::Psf => {
            let outcome = run_single_dish_grid(
                field,
                TotalPowerGridOptions {
                    data_column: field.default_data_column,
                    pointing_direction: field.pointing_direction,
                    dopsf: true,
                    normalize_min_weight: None,
                },
            )?;
            let mut psf = outcome.arrays.value.weight.mapv(|w| {
                if w > field.min_weight {
                    1.0_f32
                } else {
                    0.0_f32
                }
            });
            normalize_psf_cube(&mut psf)?;
            (psf, outcome.coordinates)
        }
    };
    publish_array_atomically(target, locked, &pixels, &coords, None)
}

fn run_single_dish_grid(
    field: &SingleDishField,
    options: TotalPowerGridOptions,
) -> Result<crate::single_dish::TotalPowerOutcome, ImagerError> {
    let context = run_context().map_err(ImagerError::Runtime)?;
    let opened = crate::compile::opening::open_observation(
        &field.ms_path,
        Default::default(),
        (&context.host, &context.policy),
    )
    .map_err(|e| ImagerError::Runtime(err(e)))?;
    grid_observation_with_options(
        opened.value.observation(),
        &field.request,
        options,
        &context,
    )
    .map_err(|e| ImagerError::Runtime(err(e)))
}

fn option_str(options: &Options, key: &str) -> String {
    options
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn validate_sd_selection(options: &Options) -> Result<(), String> {
    if !option_str(options, "timerange").is_empty() {
        return Err("Single-dish timerange selection is not supported (#938, #2792)".into());
    }
    if !option_str(options, "uvrange").is_empty() {
        return Err("Single-dish uvrange selection is not supported (#938, #2792)".into());
    }
    if !option_str(options, "observation").is_empty() {
        return Err("Single-dish observation selection is not supported (#938, #2792)".into());
    }
    Ok(())
}

fn parse_pointing_column(raw: &str) -> Result<PointingDirection, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "direction" => Ok(PointingDirection::Beam),
        "target" => Ok(PointingDirection::Target),
        other => Err(format!(
            "Single-dish pointingcolumntouse={other:?} is not supported (#938, #2792)"
        )),
    }
}

fn parse_data_column(raw: &str) -> Result<TotalPowerDataColumn, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "corrected" | "corrected_data" => Ok(TotalPowerDataColumn::Auto),
        "data" | "float_data" | "float" => Ok(TotalPowerDataColumn::Observed),
        "model" | "model_data" => Ok(TotalPowerDataColumn::ModelStrict),
        other => Err(format!("Unsupported single-dish datacolumn {other:?}")),
    }
}

fn parse_imsize(record: &Record) -> Result<[usize; 2], String> {
    let Some(V::Array(A::Int32(sizes))) = record.get("imsize") else {
        return Err("Expected integer imsize".into());
    };
    let slice: Vec<i32> = sizes.iter().copied().collect();
    if slice.len() != 2 || slice[0] <= 0 || slice[1] <= 0 {
        return Err("Expected positive 2D imsize".into());
    }
    Ok([slice[0] as usize, slice[1] as usize])
}

fn parse_cell_rad(record: &Record) -> Result<[f64; 2], String> {
    let Some(V::Array(A::String(cells))) = record.get("cell") else {
        return Err("Expected cell quantities".into());
    };
    let rad = Unit::new("rad").map_err(err)?;
    let values: Vec<f64> = cells
        .iter()
        .map(|s| {
            let q = Quantity::read(s).map_err(err)?;
            let v = q.get_value_in(&rad).map_err(err)?.abs();
            if !v.is_finite() || v <= 0.0 {
                return Err("cellsize must be positive and finite".to_owned());
            }
            Ok(v)
        })
        .collect::<Result<Vec<f64>, String>>()?;
    if values.len() != 2 {
        return Err("Expected two cell values".into());
    }
    Ok([values[0], values[1]])
}

fn resolve_phasecenter(
    catalogue: &Catalogue,
    selected_field_id: i32,
    record: &Record,
) -> Result<(DirectionRef, [f64; 2]), String> {
    let p = Input(record);
    let field_id = p.integer("phasecenterfieldid", -1)?;
    if field_id >= 0 || field_id == -2 {
        let id = if field_id >= 0 {
            field_id as usize
        } else {
            usize::try_from(selected_field_id).unwrap_or(0)
        };
        let field = catalogue
            .fields
            .get(id)
            .ok_or_else(|| format!("phasecenter field id {id} is out of range"))?;
        let (ra, dec) = field.phase_centre.as_angles();
        return Ok((field.phase_centre.refer(), [ra, dec]));
    }
    let text = p.text("phasecenter", "")?;
    let mut parts = text.split_whitespace();
    let frame_str = parts
        .next()
        .ok_or_else(|| format!("Invalid phasecenter {text:?}"))?;
    let frame = frame_str
        .to_ascii_uppercase()
        .parse::<DirectionRef>()
        .map_err(|_| format!("Unsupported phasecenter direction frame {frame_str:?}"))?;
    let ra_q = Quantity::read(parts.next().unwrap_or_default()).map_err(err)?;
    let dec_q = Quantity::read(parts.next().unwrap_or_default()).map_err(err)?;
    let ra = mvangle_radians(&ra_q)
        .map_err(err)?
        .rem_euclid(std::f64::consts::TAU);
    let dec = mvangle_radians(&dec_q).map_err(err)?;
    if !ra.is_finite() || !dec.is_finite() || parts.next().is_some() {
        return Err(format!("Invalid phasecenter {text:?}"));
    }
    Ok((frame, [ra, dec]))
}

fn parse_kernel(g: &Input<'_>, cell_y_rad: f64) -> Result<GridFunction, String> {
    let pixel_param = |key: &str| -> Result<f64, String> {
        let text = g.text(key, "-1")?;
        let trimmed = text.trim();
        if let Ok(v) = trimmed.parse::<f64>() {
            return Ok(v);
        }
        let q = Quantity::read(trimmed).map_err(err)?;
        let unit = q.unit().name().trim();
        if unit.is_empty() || unit.eq_ignore_ascii_case("pixel") || unit.eq_ignore_ascii_case("pix")
        {
            Ok(q.value())
        } else {
            let rad = q
                .get_value_in(&Unit::new("rad").map_err(err)?)
                .map_err(err)?;
            Ok(rad / cell_y_rad)
        }
    };
    let convfunc = g.text("convfunc", "SF")?;
    GridFunction::from_casa(
        &convfunc,
        KernelParameters {
            convsupport: i64::from(g.integer("convsupport", -1)?),
            truncate: pixel_param("truncate")?,
            gwidth: pixel_param("gwidth")?,
            jwidth: pixel_param("jwidth")?,
        },
    )
    .map_err(err)
}

fn parse_restfreq(record: &Record) -> Result<Option<f64>, String> {
    let Some(V::Array(A::String(list))) = record.get("restfreq") else {
        return Ok(None);
    };
    let Some(first) = list.iter().find(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };
    let hz = Quantity::read(first)
        .map_err(err)?
        .get_value_in(&Unit::new("Hz").map_err(err)?)
        .map_err(err)?;
    if !hz.is_finite() || hz <= 0.0 {
        return Err("restfreq must be finite and positive".into());
    }
    Ok(Some(hz))
}

fn build_spectral_spec(
    p: &Input<'_>,
    g: &Input<'_>,
    native_count: usize,
) -> Result<SpectralGridSpec, String> {
    let specmode_str = p.text("specmode", "mfs")?;
    let outframe = parse_outframe(&p.text("outframe", "")?).map_err(err)?;
    let veltype = parse_veltype(&p.text("veltype", "radio")?).map_err(err)?;
    let interpolation = parse_interpolation(&g.text("interpolation", "nearest")?).map_err(err)?;
    if specmode_str == "mfs" {
        let width_ch =
            i32::try_from(native_count.max(1)).map_err(|_| "selected channel count exceeds i32")?;
        return Ok(SpectralGridSpec {
            mode: SpectralMode::Channel,
            outframe,
            veltype,
            start: Some(CubeAxisValue::Channel(0)),
            width: Some(CubeAxisValue::Channel(width_ch)),
            nchan: Some(1),
            interpolation,
            specmode: CubeSpecMode::Cube,
        });
    }
    let specmode = match specmode_str.as_str() {
        "cube" => CubeSpecMode::Cube,
        "cubedata" => CubeSpecMode::Cubedata,
        "cubesource" => {
            return Err("Single-dish specmode='cubesource' is not supported (#938)".into());
        }
        other => return Err(format!("Unsupported specmode {other:?}")),
    };
    let nchan_raw = p.integer("nchan", -1)?;
    let nchan = if nchan_raw == -1 {
        None
    } else if nchan_raw > 0 {
        Some(nchan_raw as usize)
    } else {
        return Err(format!(
            "nchan must be -1 or a positive integer, got {nchan_raw}"
        ));
    };
    let mode = infer_spectral_mode(p);
    let start_json = record_axis_to_json(p.0.get("start"));
    let width_json = record_axis_to_json(p.0.get("width"));
    let start = parse_axis_value(mode, "start", &start_json).map_err(err)?;
    let width = parse_axis_value(mode, "width", &width_json).map_err(err)?;
    Ok(SpectralGridSpec {
        mode,
        outframe,
        veltype,
        start,
        width,
        nchan,
        interpolation,
        specmode,
    })
}

fn infer_spectral_mode(p: &Input<'_>) -> SpectralMode {
    for key in ["start", "width"] {
        if let Some(V::Scalar(S::String(s))) = p.0.get(key) {
            if s.contains("Hz") {
                return SpectralMode::Frequency;
            }
            if s.contains("m/s") {
                return SpectralMode::Velocity;
            }
        }
    }
    SpectralMode::Channel
}

fn record_axis_to_json(value: Option<&V>) -> serde_json::Value {
    match value {
        Some(V::Scalar(S::Int32(i))) => json!(i),
        Some(V::Scalar(S::Int64(i))) => json!(i),
        Some(V::Scalar(S::Float32(f))) => json!(f),
        Some(V::Scalar(S::Float64(f))) => json!(f),
        Some(V::Scalar(S::String(s))) => json!(s),
        _ => json!(""),
    }
}
