// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's single-component fit to selected corrected visibilities.

mod samples;

use std::f64::consts::{FRAC_PI_2, LN_2, PI, TAU};

use casa_components::{
    ComponentShape, Ellipse, EllipseErrors, Flux, ShapeKind, ShapeTransform, SkyComponent,
    SpectralModel,
};
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::ephemeris::offset_true_angle;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::quanta::Unit;
use casa_core::{Complex64, ScalarValue};
use casa_ms::columns::direction_columns::DirectionColumn;
use casa_ms::derived::engine::raw_field_phase_direction;
use casa_ms::{MeasurementSet, MsError, MsResult, ResolvedMsSelection, SubTable};

const ARCSECOND_RAD: f64 = PI / 648_000.0;
const LIGHT_SPEED: f64 = 299_792_458.0;
const PARAMETERS: usize = 6;

/// Single-component shape supported by CASA visibility fitting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisibilityFitShape {
    /// Unresolved point source.
    Point,
    /// Elliptical Gaussian.
    Gaussian,
    /// Uniform elliptical disk.
    Disk,
}

impl VisibilityFitShape {
    /// Parses the CASA source-shape token and rejects unsupported fit models.
    pub fn parse(name: &str) -> MsResult<Self> {
        match name {
            "P" => Ok(Self::Point),
            "G" => Ok(Self::Gaussian),
            "D" => Ok(Self::Disk),
            _ => Err(invalid("unrecognized visibility component type")),
        }
    }

    fn count(self) -> usize {
        match self {
            Self::Point => 3,
            Self::Gaussian | Self::Disk => PARAMETERS,
        }
    }
}

/// Inputs shared by `uvmodelfit` and `calibrater.modelfit`.
pub struct VisibilityFitRequest<'a> {
    /// Fitted component shape.
    pub shape: VisibilityFitShape,
    /// Stokes I in Jy, east and north offsets in arcseconds, then for resolved
    /// shapes the major axis in arcseconds, minor-to-major ratio and PA in degrees.
    pub initial: &'a [f64],
    /// False entries hold parameters fixed. Omitted entries can vary.
    pub vary: &'a [bool],
    /// Maximum number of accepted fit iterations.
    pub iterations: i64,
}

/// The parameters in the task's units, and the sky component for its table.
pub struct VisibilityComponentFit {
    /// Fitted values in the order and units of [`VisibilityFitRequest::initial`].
    pub parameters: Vec<f64>,
    /// Formal errors from the inverse normal matrix, in the same units.
    pub formal_errors: Vec<f64>,
    /// The fitted component placed on the sky relative to the selected field.
    pub component: SkyComponent,
}

/// Fit one component to the selected visibilities of an open MeasurementSet.
///
/// The fit reads `CORRECTED_DATA` and leaves the selected data unchanged. A
/// negative iteration limit returns the initial component without reading samples.
///
/// # Errors
///
/// Returns an error on unreadable data, multiple selected fields, invalid
/// component parameters or a selection with no data of positive weight.
pub fn fit_visibility_component(
    ms: &MeasurementSet,
    selection: &ResolvedMsSelection,
    request: VisibilityFitRequest<'_>,
) -> MsResult<VisibilityComponentFit> {
    let field = selection
        .selected_rows
        .first()
        .ok_or_else(|| invalid("no rows in the visibility fit selection"))?
        .field_id;
    if selection
        .selected_rows
        .iter()
        .any(|row| row.field_id != field)
    {
        return Err(invalid("visibility model fitting requires a single field"));
    }
    let field_index = usize::try_from(field).map_err(|_| invalid("negative FIELD_ID"))?;
    let centre = fit_phase_centre(ms, selection, field_index)?;
    let (model, vary, count) = prepare_fit_request(&request).map_err(invalid)?;
    let (fitted, equations) = if request.iterations < 0 {
        // With a negative limit UVMod exports the initial component without reading samples.
        (model, Equations::default())
    } else {
        let iterations = usize::try_from(request.iterations).map_err(invalid)?;
        let input = samples::FitSamples::new(ms, selection)?;
        solve_model(model, iterations, |trial| input.equations(trial, &vary))?
    };
    build_fit_result(fitted, &equations, &vary, count, &centre)
}

fn prepare_fit_request(
    request: &VisibilityFitRequest<'_>,
) -> Result<(FitModel, [bool; PARAMETERS], usize), String> {
    let count = request.shape.count();
    if request.initial.len() != count || request.initial.iter().any(|number| !number.is_finite()) {
        return Err(format!(
            "the component needs {count} finite parameter values"
        ));
    }
    if request
        .vary
        .get(count..)
        .is_some_and(|extra| extra.contains(&false))
    {
        return Err("varypar selects a parameter outside the component".into());
    }
    let mut values = [0.0; PARAMETERS];
    values[..count].copy_from_slice(request.initial);
    values[5] = values[5].to_radians();
    let vary =
        std::array::from_fn(|index| index < count && request.vary.get(index) != Some(&false));
    let model = FitModel {
        shape: request.shape,
        values,
    };
    Ok((model, vary, count))
}

fn build_fit_result(
    fitted: FitModel,
    equations: &Equations,
    vary: &[bool; PARAMETERS],
    count: usize,
    centre: &MDirection,
) -> MsResult<VisibilityComponentFit> {
    let mut parameters = fitted.values[..count].to_vec();
    let mut formal_errors = equations.formal_errors(&vary[..count]);
    if count == PARAMETERS {
        parameters[5] = parameters[5].to_degrees();
        formal_errors[5] = formal_errors[5].to_degrees();
    }
    Ok(VisibilityComponentFit {
        parameters,
        formal_errors,
        component: fitted.component(centre)?,
    })
}

fn fit_phase_centre(
    ms: &MeasurementSet,
    selection: &ResolvedMsSelection,
    field_id: usize,
) -> MsResult<MDirection> {
    let direction = raw_field_phase_direction(ms, field_id)?;
    let field = ms.field()?;
    if field.num_poly(field_id)? == 0 {
        return Ok(direction);
    }
    // UVMod reads the phase centre of the first buffer in array, field,
    // data-description and time order. Its input has already been reduced to one field.
    let row_ids: Vec<_> = selection.row_indices().collect();
    let arrays = ms
        .main_table()
        .column_accessor("ARRAY_ID")?
        .scalar_cells_owned_for_rows(&row_ids)?;
    let mut first: Option<((i32, i32), f64)> = None;
    for (row, array) in selection.selected_rows.iter().zip(arrays) {
        let Some(ScalarValue::Int32(array)) = array else {
            return Err(invalid("ARRAY_ID is not an Int array identifier"));
        };
        let keys = (array, row.data_desc_id);
        let time = row.time_mjd_seconds;
        if !time.is_finite() {
            return Err(invalid("TIME must contain finite values"));
        }
        if first.is_none_or(|(earliest_keys, earliest_time)| {
            keys < earliest_keys || (keys == earliest_keys && time < earliest_time)
        }) {
            first = Some((keys, time));
        }
    }
    let epoch = first
        .ok_or_else(|| invalid("no rows in the visibility fit selection"))?
        .1;
    let reference_time = field.time(field_id)?;
    if !reference_time.is_finite() {
        return Err(invalid("FIELD TIME must be finite"));
    }
    let mut measured = DirectionColumn::phase_dir(field.table())
        .get_direction_at(field_id, epoch - reference_time)?;
    measured.set_reference(direction.refer());
    Ok(measured)
}

fn solve_model(
    mut model: FitModel,
    iterations: usize,
    mut evaluate: impl FnMut(FitModel) -> MsResult<Equations>,
) -> MsResult<(FitModel, Equations)> {
    let mut previous = evaluate(model)?;
    if !previous.chi_square.is_finite() {
        return Err(invalid(
            "visibility model fit encountered non-finite chi-square",
        ));
    }
    let mut damping = 0.001;
    let mut accepted = 0;
    // UVMod limits retries as well as accepted steps.
    for _ in 0..101 {
        if accepted >= iterations {
            break;
        }
        let mut hessian = previous.symmetric_hessian(PARAMETERS);
        for index in (0..hessian.len()).step_by(PARAMETERS + 1) {
            hessian[index] *= 1.0 + damping;
        }
        let Some(delta) =
            casa_numerics::solve_symmetric_positive_definite(&hessian, &previous.gradient)
        else {
            damping *= 10.0;
            continue;
        };
        let trial = model.update(delta.try_into().expect("one step per parameter"));
        if !trial.is_valid() {
            damping *= 10.0;
            continue;
        }
        let attempted = evaluate(trial)?;
        if !attempted.chi_square.is_finite() {
            damping *= 10.0;
            continue;
        }
        // UVMod accepts improvements and tolerates rounding at the same chi-square.
        let increase = attempted.chi_square - previous.chi_square;
        if increase < f64::EPSILON {
            model = trial;
            previous = attempted;
            damping *= 0.5;
            accepted += 1;
        } else {
            damping *= 10.0;
        }
    }
    Ok((model, previous))
}

#[derive(Clone, Copy)]
struct FitModel {
    shape: VisibilityFitShape,
    values: [f64; PARAMETERS],
}

impl FitModel {
    fn is_valid(self) -> bool {
        if !self.values.iter().all(|value| value.is_finite()) {
            return false;
        }
        if self.shape == VisibilityFitShape::Point {
            return true;
        }
        let major = self.values[3] * ARCSECOND_RAD;
        let minor = major * self.values[4];
        self.values[3] > 0.0
            && self.values[4] > 0.0
            && self.values[4] <= 1.0
            && major.is_finite()
            && minor.is_finite()
            && major > 0.0
            && minor > 0.0
            && minor <= major
    }

    fn shape_at(self, direction: MDirection) -> MsResult<ComponentShape> {
        if self.shape == VisibilityFitShape::Point {
            return Ok(ComponentShape::point(direction));
        }
        let major = self.values[3] * ARCSECOND_RAD;
        let axes = Ellipse::new(major, major * self.values[4], self.values[5]).map_err(invalid)?;
        let errors = EllipseErrors::default();
        let kind = match self.shape {
            VisibilityFitShape::Gaussian => ShapeKind::Gaussian { axes, errors },
            VisibilityFitShape::Disk => ShapeKind::Disk { axes, errors },
            VisibilityFitShape::Point => unreachable!("handled above"),
        };
        ComponentShape::new(direction, kind).map_err(invalid)
    }

    fn transform(self) -> MsResult<ShapeTransform> {
        self.shape_at(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000))?
            .transform()
            .map_err(invalid)
    }

    fn component(self, center: &MDirection) -> MsResult<SkyComponent> {
        let direction = offset_true_angle(
            center,
            [
                self.values[1] * ARCSECOND_RAD,
                self.values[2] * ARCSECOND_RAD,
            ],
        )
        .map_err(invalid)?;
        let shape = self.shape_at(direction)?;
        let mut spectrum = SpectralModel::constant(MFrequency::new(1.0e9, FrequencyRef::LSRK));
        spectrum
            .set_frequency_unit(Unit::new("GHz").expect("GHz is a unit"))
            .map_err(invalid)?;
        Ok(SkyComponent::new(
            Flux::stokes_jy(self.values[0], 0.0, 0.0, 0.0),
            shape,
            spectrum,
        ))
    }

    fn update(self, mut delta: [f64; PARAMETERS]) -> Self {
        if self.shape != VisibilityFitShape::Point {
            for index in [3, 4] {
                if delta[index] <= -0.9 * self.values[index] {
                    delta[index] = -0.9 * self.values[index];
                }
            }
        }
        let mut values = std::array::from_fn(|index| self.values[index] + delta[index]);
        if self.shape != VisibilityFitShape::Point {
            values[4] = values[4].min(1.0);
            if values[5].is_finite() && (values[5] < -FRAC_PI_2 || values[5] > FRAC_PI_2) {
                values[5] = (values[5] + FRAC_PI_2).rem_euclid(PI) - FRAC_PI_2;
            }
        }
        Self { values, ..self }
    }

    fn derivatives(
        self,
        coordinates: [f64; 3],
        frequency: f64,
        shape: f64,
    ) -> (Complex64, [Complex64; PARAMETERS]) {
        let scale = ARCSECOND_RAD * (TAU / LIGHT_SPEED) * frequency;
        let dx = coordinates[0] * scale;
        let dy = coordinates[1] * scale;
        let phase = Complex64::from_polar(1.0, dx * self.values[1] + dy * self.values[2]);
        let unit_flux = phase * shape;
        let predicted = unit_flux * self.values[0];
        let mut slopes = [Complex64::new(0.0, 0.0); PARAMETERS];
        slopes[0] = unit_flux;
        slopes[1] = Complex64::new(0.0, dx) * predicted;
        slopes[2] = Complex64::new(0.0, dy) * predicted;
        if self.shape != VisibilityFitShape::Point {
            self.shape_derivatives(
                dx / TAU,
                dy / TAU,
                predicted,
                phase * self.values[0],
                &mut slopes,
            );
        }
        (predicted, slopes)
    }

    fn shape_derivatives(
        self,
        u: f64,
        v: f64,
        predicted: Complex64,
        unshaped: Complex64,
        slopes: &mut [Complex64; PARAMETERS],
    ) {
        let (sin, cos) = self.values[5].sin_cos();
        let x = u * cos - v * sin;
        let y = u * sin + v * cos;
        let ratio = self.values[4];
        let d_major = PI * (x * ratio).hypot(y);
        let radius = self.values[3] * d_major;
        if !radius.is_finite() || radius == 0.0 {
            return;
        }
        // For a uniform disk, d/dr [2 J1(r) / r] = -2 J2(r) / r directly
        // differentiates the shape factor without an extra factor of shape
        // (unlike Gaussian where d/dr exp(-r^2 / 4 ln 2) = (-r / 2 ln 2) * shape).
        let derivative = match self.shape {
            VisibilityFitShape::Gaussian => predicted * (-radius / (2.0 * LN_2)),
            VisibilityFitShape::Disk => {
                let disk_slope = if radius <= 1.0e-8 {
                    -0.25 * radius
                } else {
                    -2.0 * libm::jn(2, radius) / radius
                };
                unshaped * disk_slope
            }
            VisibilityFitShape::Point => unreachable!("point components have no axes"),
        };
        let square = (PI * self.values[3]).powi(2);
        slopes[3] = derivative * d_major;
        slopes[4] = derivative * (square * ratio * x * x / radius);
        slopes[5] = derivative * (square * (1.0 - ratio * ratio) * x * y / radius);
    }
}

#[derive(Default)]
struct Equations {
    chi_square: f64,
    sum_weight: f64,
    gradient: [f64; PARAMETERS],
    hessian: [[f64; PARAMETERS]; PARAMETERS],
}

impl Equations {
    fn symmetric_hessian(&self, size: usize) -> Vec<f64> {
        let mut matrix = Vec::with_capacity(size * size);
        for row in 0..size {
            for column in 0..size {
                let entry = self.hessian[row.min(column)][row.max(column)];
                matrix.push(if row == column && entry == 0.0 {
                    1.0
                } else {
                    entry
                });
            }
        }
        matrix
    }

    fn formal_errors(&self, vary: &[bool]) -> Vec<f64> {
        let size = vary.len();
        let matrix = self.symmetric_hessian(size);
        let inverse = casa_numerics::invert_symmetric_positive_definite(&matrix, size);
        vary.iter()
            .enumerate()
            .map(|(index, &enabled)| {
                if enabled {
                    inverse
                        .as_ref()
                        .map_or(f64::NAN, |data| data[index * (size + 1)].sqrt())
                } else {
                    0.0
                }
            })
            .collect()
    }

    fn add(
        &mut self,
        residual: Complex64,
        slopes: &[Complex64; PARAMETERS],
        weight: f64,
        vary: &[bool; PARAMETERS],
    ) {
        self.chi_square += weight * residual.norm_sqr();
        self.sum_weight += weight;
        for (parameter, &enabled) in vary.iter().enumerate() {
            if enabled {
                let slope = slopes[parameter];
                self.gradient[parameter] += weight * (residual * slope.conj()).re;
                for column in parameter..PARAMETERS {
                    if vary[column] {
                        self.hessian[parameter][column] +=
                            weight * (slope * slopes[column].conj()).re;
                    }
                }
            }
        }
    }
}

fn invalid(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}

/// Fit one single-component visibility model to selected MSv4 data without modifying the store.
pub fn fit_visibility_component_msv4(
    path: &std::path::Path,
    selection: &casa_ms::MsSelection,
    request: VisibilityFitRequest<'_>,
) -> Result<VisibilityComponentFit, casa_ms::observation_io::ObservationError> {
    use casa_ms::observation_io::with_calibration_observation;
    use casa_observation::ObservationError;

    let (model, vary, count) = prepare_fit_request(&request)
        .map_err(|reason| ObservationError::InvalidRequest { reason })?;

    with_calibration_observation(
        path,
        |_| Ok(()),
        |input| {
            let (resolved, selected_partitions, parallel_by_partition, centre) =
                resolve_msv4_fit_context(&input, selection)?;
            let evaluate = |trial: FitModel| {
                accumulate_msv4_equations(
                    &input,
                    &resolved,
                    &selected_partitions,
                    &parallel_by_partition,
                    trial,
                    &vary,
                )
            };
            let (fitted, equations) = if request.iterations < 0 {
                (model, Equations::default())
            } else {
                let iterations = usize::try_from(request.iterations).map_err(|err| {
                    ObservationError::InvalidRequest {
                        reason: err.to_string(),
                    }
                })?;
                solve_model(model, iterations, evaluate).map_err(|err| {
                    ObservationError::InvalidRequest {
                        reason: err.to_string(),
                    }
                })?
            };
            build_fit_result(fitted, &equations, &vary, count, &centre).map_err(|err| {
                ObservationError::InvalidRequest {
                    reason: err.to_string(),
                }
            })
        },
    )?
}

type Msv4FitContext = (
    crate::solve::observation_selection::GainObservationSelection,
    Vec<casa_observation::PartitionId>,
    std::collections::BTreeMap<casa_observation::PartitionId, Vec<usize>>,
    MDirection,
);

fn resolve_msv4_fit_context(
    input: &casa_ms::observation_io::CalibrationObservation<'_>,
    selection: &casa_ms::MsSelection,
) -> Result<Msv4FitContext, casa_ms::observation_io::ObservationError> {
    use casa_observation::ObservationError;
    use std::collections::BTreeSet;

    let resolved =
        crate::solve::observation_selection::GainObservationSelection::resolve_msv4_field_scan_spw(
            input,
            selection,
            "MSv4 uvmodelfit only supports field, scan, and whole-window spw selection",
        )?;
    let catalogue = input.observation.catalogue();
    let mut selected_fields = BTreeSet::new();
    let mut selected_partitions = Vec::new();
    let mut parallel_by_partition = std::collections::BTreeMap::new();
    for id in catalogue.partition_ids() {
        let partition = catalogue.partition(id);
        let persisted = &input.partitions[id.0 as usize];
        if !resolved.holds_partition(partition, persisted) {
            continue;
        }
        selected_partitions.push(id);
        let parallel: Vec<usize> = partition
            .correlations
            .iter()
            .enumerate()
            .filter_map(|(idx, c)| matches!(c.casacore_code(), 5 | 8 | 9 | 12).then_some(idx))
            .collect();
        parallel_by_partition.insert(id, parallel);
        if let Some(fields) = persisted.base_fields {
            for (index, &field) in fields.iter().enumerate() {
                let scan_ok = persisted
                    .scans
                    .and_then(|scans| scans.get(index).copied())
                    .is_none_or(|scan| resolved.holds_scan(Some(scan)));
                if resolved.fields.holds(field) && scan_ok {
                    selected_fields.insert(field.0 as i32);
                }
            }
        }
    }
    let Some(&field_id) = selected_fields.iter().next() else {
        return Err(ObservationError::InvalidRequest {
            reason: "no rows in the visibility fit selection".into(),
        });
    };
    if selected_fields.len() != 1 {
        return Err(ObservationError::InvalidRequest {
            reason: "visibility model fitting requires a single field".into(),
        });
    }
    let field_index = usize::try_from(field_id).map_err(|_| ObservationError::InvalidRequest {
        reason: "negative FIELD_ID".into(),
    })?;
    let field_table = input
        .subtables
        .field()
        .map_err(|err| ObservationError::InvalidRequest {
            reason: err.to_string(),
        })?;
    if field_table
        .num_poly(field_index)
        .map_err(|err| ObservationError::InvalidRequest {
            reason: err.to_string(),
        })?
        != 0
    {
        return Err(ObservationError::Unsupported {
            what: "MSv4 uvmodelfit does not support polynomial FIELD phase centers",
        });
    }
    let centre = raw_field_phase_direction(input.subtables, field_index).map_err(|err| {
        ObservationError::InvalidRequest {
            reason: err.to_string(),
        }
    })?;
    Ok((resolved, selected_partitions, parallel_by_partition, centre))
}

fn accumulate_msv4_equations(
    input: &casa_ms::observation_io::CalibrationObservation<'_>,
    resolved: &crate::solve::observation_selection::GainObservationSelection,
    selected_partitions: &[casa_observation::PartitionId],
    parallel_by_partition: &std::collections::BTreeMap<casa_observation::PartitionId, Vec<usize>>,
    trial: FitModel,
    vary: &[bool; PARAMETERS],
) -> MsResult<Equations> {
    use casa_observation::{
        AccessRequest, BatchBuffers, CorrelationRequest, Grouping, ReadEvent, Roles, TimeSelection,
        WeightRequest,
    };
    use ndarray::s;

    let catalogue = input.observation.catalogue();
    let transform = trial.transform()?;
    let mut equations = Equations::default();
    for &id in selected_partitions {
        let partition = catalogue.partition(id);
        let n_corr = partition.correlations.len();
        if n_corr == 0 {
            continue;
        }
        let data_group = if partition.data_group("corrected").is_some() {
            "corrected"
        } else {
            "base"
        };
        let parallel = &parallel_by_partition[&id];
        if parallel.is_empty() {
            continue;
        }
        let request = AccessRequest {
            partitions: vec![id],
            data_group: data_group.to_owned(),
            roles: Roles {
                values: true,
                flags: true,
                weights: true,
                uvw: true,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: resolved.scans.is_some(),
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: resolved.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes: input.available_bytes,
        };
        let mut traversal = input.observation.bind_read(&request).map_err(invalid)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(invalid)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            let vals = batch
                .group
                .values
                .ok_or_else(|| invalid("MSv4 batch missing visibility values"))?;
            let flags = batch
                .group
                .flags
                .ok_or_else(|| invalid("MSv4 batch missing FLAG values"))?;
            let weights = batch
                .group
                .weights
                .ok_or_else(|| invalid("MSv4 batch missing WEIGHT values"))?;
            let uvw = batch
                .group
                .uvw
                .ok_or_else(|| invalid("MSv4 batch missing UVW values"))?;
            let [_, batch_chans, batch_corrs] = batch.shape();
            let frequencies = &partition.frequencies_hz;
            if batch_chans != frequencies.len()
                || batch_corrs != n_corr
                || parallel.iter().any(|&c| c >= batch_corrs)
            {
                return Err(invalid(
                    "MSv4 batch shape disagrees with partition metadata",
                ));
            }
            let per_time = batch.samples_per_time().max(1);
            let uvw_metres = uvw.metres();
            for time_index in 0..batch.times() {
                if !resolved.holds_scan(batch.scan.map(|scans| scans[time_index])) {
                    continue;
                }
                for (baseline_offset, baseline) in batch.baselines.iter().enumerate() {
                    if baseline.is_auto() {
                        continue;
                    }
                    let sample = time_index * per_time + baseline_offset;
                    if !weights
                        .slice(s![sample, .., ..])
                        .iter()
                        .any(|w| w.is_finite())
                    {
                        continue;
                    }
                    let coord = [
                        uvw_metres[[sample, 0]],
                        uvw_metres[[sample, 1]],
                        uvw_metres[[sample, 2]],
                    ];
                    if !coord.iter().all(|v| v.is_finite()) {
                        continue;
                    }
                    let baseline_transform = transform.at_baseline(coord);
                    for (chan, &frequency) in frequencies.iter().enumerate() {
                        if flags.slice(s![sample, chan, ..]).iter().any(|&f| f) {
                            continue;
                        }
                        let w_first = weights[[sample, chan, 0]];
                        let w_last = weights[[sample, chan, n_corr - 1]];
                        let weight = 0.5 * f64::from(w_first) + 0.5 * f64::from(w_last);
                        if !weight.is_finite() || weight <= 0.0 {
                            continue;
                        }
                        let shape = baseline_transform
                            .at_frequency(frequency)
                            .map_err(invalid)?;
                        let (predicted, slopes) = trial.derivatives(coord, frequency, shape);
                        for &corr in parallel {
                            let value = vals[[sample, chan, corr]];
                            if !value.is_finite() {
                                continue;
                            }
                            let measured = Complex64::new(f64::from(value.re), f64::from(value.im));
                            equations.add(measured - predicted, &slopes, weight, vary);
                        }
                    }
                }
            }
        }
    }
    if equations.sum_weight.is_nan() || equations.sum_weight <= 0.0 {
        return Err(invalid(
            "found no unflagged weighted visibility data to fit",
        ));
    }
    Ok(equations)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eval_model(model: FitModel, uvw: [f64; 3], frequency: f64) -> Complex64 {
        let shape = model
            .transform()
            .unwrap()
            .at_baseline(uvw)
            .at_frequency(frequency)
            .unwrap();
        model.derivatives(uvw, frequency, shape).0
    }

    #[test]
    fn analytic_jacobian_matches_finite_differences_for_point_gaussian_and_disk_past_null() {
        let cases = [
            (
                VisibilityFitShape::Point,
                [5.0, 2.0, -3.0, 0.0, 0.0, 0.0],
                [120.0, -85.0, 15.0],
                1.4e9,
            ),
            (
                VisibilityFitShape::Gaussian,
                [5.0, 0.5, -0.3, 150.0, 0.6, 30.0_f64.to_radians()],
                [120.0, -85.0, 15.0],
                1.0e9,
            ),
            // Resolved disk past the first Bessel zero (R > 3.8317, negative shape factor).
            (
                VisibilityFitShape::Disk,
                [5.0, 0.5, -0.3, 1000.0, 0.6, 30.0_f64.to_radians()],
                [120.0, -85.0, 15.0],
                1.0e9,
            ),
        ];
        for (shape, values, uvw, freq) in cases {
            let model = FitModel { shape, values };
            let factor = model
                .transform()
                .unwrap()
                .at_baseline(uvw)
                .at_frequency(freq)
                .unwrap();
            if shape == VisibilityFitShape::Disk {
                assert!(factor < 0.0, "test point must lie past first Bessel null");
            }
            let (_, slopes) = model.derivatives(uvw, freq, factor);
            let count = shape.count();
            for index in 0..count {
                let eps = 1.0e-6 * values[index].abs().max(1.0);
                let mut plus = model;
                let mut minus = model;
                plus.values[index] += eps;
                minus.values[index] -= eps;
                let numeric =
                    (eval_model(plus, uvw, freq) - eval_model(minus, uvw, freq)) / (2.0 * eps);
                let error = (slopes[index] - numeric).norm();
                let scale = numeric.norm().max(1.0);
                assert!(
                    error / scale < 1.0e-6,
                    "shape={shape:?} param={index} analytic={:?} numeric={:?} rel={}",
                    slopes[index],
                    numeric,
                    error / scale
                );
            }
        }
    }

    #[test]
    fn disk_fit_converges_past_first_bessel_null_with_exact_formal_errors() {
        let truth = FitModel {
            shape: VisibilityFitShape::Disk,
            values: [5.0, 0.5, -0.3, 1000.0, 0.6, 30.0_f64.to_radians()],
        };
        let baselines = [
            [50.0, 80.0, 0.0],
            [120.0, -30.0, 0.0],
            [-40.0, 110.0, 0.0],
            [70.0, -110.0, 0.0],
            [-90.0, 30.0, 0.0],
            [-160.0, 140.0, 0.0],
        ];
        let freqs = [1.0e9, 1.01e9, 1.02e9, 1.03e9];
        let weight = 4.0;
        let data: Vec<_> = baselines
            .iter()
            .flat_map(|&uvw| {
                freqs
                    .iter()
                    .map(move |&freq| (uvw, freq, eval_model(truth, uvw, freq)))
            })
            .collect();
        let vary = [true; PARAMETERS];
        let initial = FitModel {
            shape: VisibilityFitShape::Disk,
            values: [4.5, 0.4, -0.2, 900.0, 0.55, 25.0_f64.to_radians()],
        };
        let (fitted, equations) = solve_model(initial, 20, |trial| {
            let transform = trial.transform()?;
            let mut eq = Equations::default();
            for &(uvw, freq, measured) in &data {
                let shape = transform
                    .at_baseline(uvw)
                    .at_frequency(freq)
                    .map_err(invalid)?;
                let (predicted, slopes) = trial.derivatives(uvw, freq, shape);
                // Two parallel polarizations per sample, matching CASA's accumulation.
                for _ in 0..2 {
                    eq.add(measured - predicted, &slopes, weight, &vary);
                }
            }
            Ok(eq)
        })
        .unwrap();
        assert!(
            equations.chi_square < 1.0e-18,
            "chi2={}",
            equations.chi_square
        );
        for index in 0..PARAMETERS {
            assert!(
                (fitted.values[index] - truth.values[index]).abs() < 1.0e-6,
                "param {index}: got {}, expected {}",
                fitted.values[index],
                truth.values[index]
            );
        }
        let errors = equations.formal_errors(&vary);
        assert!(errors.iter().all(|e| e.is_finite() && *e > 0.0));
    }

    #[test]
    fn solve_model_damps_overshooting_step_to_zero_axes_without_aborting() {
        let initial = FitModel {
            shape: VisibilityFitShape::Gaussian,
            values: [5.0, 0.0, 0.0, 10.0, 0.5, 0.0],
        };
        // Exact delta == -values[3] must stay strictly positive rather than zeroing the axis.
        let stepped = initial.update([0.0, 0.0, 0.0, -10.0, -0.5, 0.0]);
        assert!(stepped.is_valid());
        assert!(stepped.values[3] > 0.0);
        assert!(stepped.values[4] > 0.0);

        // Non-finite PA step must not produce NaN via rem_euclid and is rejected by is_valid.
        let overflowed = initial.update([0.0, 0.0, 0.0, f64::INFINITY, 0.0, f64::INFINITY]);
        assert!(!overflowed.is_valid());
    }

    #[test]
    fn formal_errors_handle_fixed_zero_hessian_and_singular_covariance() {
        // Empty equations (e.g. niter < 0): varied -> 1.0, fixed -> 0.0.
        let empty = Equations::default();
        assert_eq!(
            empty.formal_errors(&[true, false, true]),
            vec![1.0, 0.0, 1.0]
        );

        // Exact rank-deficient 3x3 Hessian (col 1 == col 2) -> NaN formal errors.
        let mut singular = Equations::default();
        let slopes = [
            Complex64::new(1.0, 0.0),
            Complex64::new(0.0, 2.0),
            Complex64::new(0.0, 2.0),
            Complex64::ZERO,
            Complex64::ZERO,
            Complex64::ZERO,
        ];
        singular.add(
            Complex64::ZERO,
            &slopes,
            4.0,
            &[true, true, true, false, false, false],
        );
        let errs = singular.formal_errors(&[true, true, true]);
        assert!(errs.iter().all(|e| e.is_nan()));
    }

    #[test]
    fn solve_model_rejects_non_finite_trial_and_recovers() {
        let initial = FitModel {
            shape: VisibilityFitShape::Point,
            values: [2.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        };
        let vary = [true, false, false, false, false, false];
        let mut calls = 0usize;
        let (fitted, eq) = solve_model(initial, 5, |trial| {
            calls += 1;
            let mut eq = Equations::default();
            if calls == 2 {
                // Simulate a bad trial evaluation returning NaN chi-square; solver must damp and retry.
                eq.chi_square = f64::NAN;
                eq.sum_weight = 1.0;
                return Ok(eq);
            }
            let slopes = [
                Complex64::new(1.0, 0.0),
                Complex64::ZERO,
                Complex64::ZERO,
                Complex64::ZERO,
                Complex64::ZERO,
                Complex64::ZERO,
            ];
            let measured = Complex64::new(5.0, 0.0);
            let predicted = Complex64::new(trial.values[0], 0.0);
            eq.add(measured - predicted, &slopes, 4.0, &vary);
            Ok(eq)
        })
        .unwrap();
        assert!(
            (fitted.values[0] - 5.0).abs() < 1.0e-5,
            "got {}",
            fitted.values[0]
        );
        assert!(eq.chi_square.is_finite() && eq.chi_square < 1.0e-10);
    }
}
