// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing a session's MeasurementSet at `close`.
//!
//! One pass creates the MeasurementSet in a staging directory, fills the
//! subtables, streams MAIN through the bounded write session a batch of
//! column-shaped rows at a time, and publishes the result. The layout is
//! casa-rs's conventional one: IncrementalStMan and StandardStMan scalars,
//! TiledShapeStMan visibility columns with CASA's tile shapes, and
//! TiledColumnStMan for UVW. Following plan decision 6, MAIN has DATA but
//! no MODEL_DATA or CORRECTED_DATA. DATA is the sum of the predictions of
//! every `predict` step covering the row's scan (zero without one) plus the
//! noise of every `corrupt` step covering it.
//!
//! Before anything is written, what the pass holds is admitted against the
//! session's resource policy ([`resources`]); each batch's geometry,
//! prediction ([`prediction`]) and noise are then computed on the session's
//! worker team ([`pipeline`]).
//!
//! A session `openfromms` opened is patched in place instead ([`patch`]).

mod bands;
mod components;
mod data;
pub(crate) mod geometry;
mod grids;
pub(crate) mod mixed;
mod msv4;
mod observation_patch;
mod patch;
mod patch_ranges;
mod pipeline;
mod prediction;
mod resources;
mod single_dish;
mod subtables;
#[cfg(test)]
mod tests;

use std::time::Instant;

use casa_core::ScalarValue;
use casa_imaging_runtime::ReservationWindow;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_ms::observation_io::creation::Msv2MainWriter;
use casa_ms::schema::SubtableId;
use casa_ms::{
    MeasurementSet, MeasurementSetBuilder, MeasurementSetCreateTarget, MeasurementSetWritePlan,
    MeasurementSetWriteTelemetry, OptionalMainColumn, ScalarColumnId, VisibilityColumns,
};
use casa_tables::{StreamedScalarValues, TableInfo};

use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::PlannedScan;
use crate::session::plan::DataPlan;
use data::DataStage;
pub(crate) use geometry::ArrayGeometry;
use geometry::RowGeometry;
pub(crate) use msv4::{append_processing_set, write_processing_set};
pub(crate) use observation_patch::patch_observation;
pub(crate) use patch::patch_measurement_set;
use pipeline::{NoiseContext, Pipeline};
use resources::{MainAdmission, MainShape, NoiseScales, PipelineAdmission};

/// The readme CASA's simulator gives MAIN.
const MAIN_README: [&str; 2] = [
    "This is a MeasurementSet Table holding measurements from a Telescope",
    "This is a MeasurementSet Table holding simulated astronomical observations",
];

fn creation_error(
    what: &str,
) -> impl Fn(casa_ms::observation_io::ObservationError) -> SimulatorError + '_ {
    move |error| SimulatorError::raised(format!("{what}: {error}"))
}

fn write_error(what: &str) -> impl Fn(casa_ms::MeasurementSetWriteError) -> SimulatorError + '_ {
    move |error| SimulatorError::raised(format!("{what}: {error}"))
}

/// Create the session's MeasurementSet.
pub(crate) fn write_measurement_set(session: &Simulator) -> SimulatorResult<()> {
    if mixed::needed(session) {
        return mixed::write(session, [false; 2]);
    }
    let window = ReservationWindow::open();
    let planned = PlannedScan::of_all(session.scans()).ok_or_else(|| {
        SimulatorError::raised("only a session's planned scans make a new MeasurementSet")
    })?;
    let cell = cell_shape(session)?;
    let shape = cell.map(|cell| main_shape(session, &planned, cell));
    if let Some(shape) = shape
        && session.data_plan().has_banded_predictions()
    {
        return bands::write_fresh_bands(session, &planned, &shape, &window);
    }
    let resources = &session.options().resources;
    let prediction = match cell {
        Some(cell) => DataStage::new(session, cell, resources.prediction_backend())?,
        None => None,
    };
    // Admitted before anything is written, so a refusal leaves nothing.
    let admission = shape
        .as_ref()
        .map(|shape| resources::admit_main_write(resources, shape, prediction.as_ref()))
        .transpose()?;
    let target = MeasurementSetCreateTarget::prepare(session.path(), true)
        .map_err(write_error("prepare the MeasurementSet"))?;
    let staging = target.staging_path().to_path_buf();
    let generated = subtables::subtable_overrides(session, &planned)?;
    match shape.zip(admission) {
        Some((shape, admission)) => {
            let main = MainTarget {
                staging: &staging,
                generated: &generated,
                window: &window,
            };
            write_main((session, &planned), &main, &shape, (admission, prediction))?;
        }
        None => write_empty_ms(
            session,
            &staging,
            || Ok(generated),
            "save the MeasurementSet",
        )?,
    }
    target
        .commit()
        .map_err(write_error("publish the MeasurementSet"))
}

fn ms_builder() -> MeasurementSetBuilder {
    MeasurementSetBuilder::new()
        .with_main_column(OptionalMainColumn::Data)
        .with_optional_subtable(SubtableId::Source)
}

fn write_empty_ms(
    session: &Simulator,
    staging: &std::path::Path,
    generated: impl FnOnce() -> SimulatorResult<casa_ms::SubtableColumnOverrides>,
    save_context: &str,
) -> SimulatorResult<()> {
    Msv2MainWriter::write_empty(
        staging,
        ms_builder(),
        |ms| {
            prepare_descriptor(session, ms)?;
            generated()
        },
        |error| SimulatorError::raised(format!("create the MeasurementSet: {error}")),
        |error| SimulatorError::raised(format!("{save_context}: {error}")),
    )
}

fn prepare_descriptor(session: &Simulator, ms: &mut MeasurementSet) -> SimulatorResult<()> {
    let info = ms.main_table().info().clone();
    ms.main_table_mut().set_info(TableInfo {
        table_type: info.table_type,
        sub_type: "simulator".to_string(),
        readme: MAIN_README.iter().map(|line| (*line).to_string()).collect(),
    });
    subtables::write_subtables(ms, session)
}

/// The cell shape every scan shares: (correlations, channels).
fn cell_shape(session: &Simulator) -> SimulatorResult<Option<(usize, usize)>> {
    let mut shape = None;
    for scan in session.scans() {
        let window = &session.spectral_windows()[scan.spectral_window_id];
        let this = (
            session.correlations_for_scan(scan).len(),
            window.channel_count,
        );
        match shape {
            None => shape = Some(this),
            Some(first) if first != this => {
                return Err(SimulatorError::raised(
                    "observing spectral windows of different shapes in one MeasurementSet is not \
                     yet implemented in casa-rs",
                ));
            }
            Some(_) => {}
        }
    }
    Ok(shape)
}

/// Each polarization setup's receptors, admitted before their expansion.
pub(super) type Receptors = std::sync::Arc<casa_imaging_runtime::Admitted<Vec<Vec<[usize; 2]>>>>;

fn polarization_receptors(session: &Simulator) -> SimulatorResult<Receptors> {
    use casa_imaging_runtime::{Demand, admit};
    let polarizations = session.polarizations();
    let bytes = polarizations.len() * size_of::<Vec<[usize; 2]>>()
        + polarizations
            .iter()
            .map(|codes| codes.len() * (size_of::<[usize; 2]>() + size_of::<[i32; 2]>()))
            .sum::<usize>()
        + 256;
    let resources = &session.options().resources;
    let mut reservation = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "the simulator's polarization receptor products",
            memory: bytes as u64,
        },
    )
    .map_err(SimulatorError::admission)?;
    let value: Vec<Vec<[usize; 2]>> = polarizations
        .iter()
        .map(|codes| {
            crate::session::spectral::correlation_products(codes)
                .into_iter()
                .map(|pair| pair.map(|receptor| usize::try_from(receptor).unwrap_or(0)))
                .collect()
        })
        .collect();
    reservation.retain(
        (value.capacity() * size_of::<Vec<[usize; 2]>>()
            + value
                .iter()
                .map(|p| p.capacity() * size_of::<[usize; 2]>())
                .sum::<usize>()
            + 64) as u64,
    );
    Ok(std::sync::Arc::new(casa_imaging_runtime::Admitted {
        value,
        reservation,
    }))
}

/// MAIN as the session's planned scans make it, with cells of
/// `(correlations, channels)`.
fn main_shape<'s>(
    session: &'s Simulator,
    planned: &[PlannedScan<'_>],
    (correlations, channels): (usize, usize),
) -> MainShape<'s> {
    MainShape {
        rows: planned.iter().map(|scan| scan.rows.row_count()).sum(),
        correlations,
        channels,
        telescope: session.telescope(),
        largest_integration: planned
            .iter()
            .map(|scan| scan.rows.baseline_count())
            .max()
            .unwrap_or(0),
        antennas: planned
            .iter()
            .map(|scan| scan.rows.antenna_count)
            .max()
            .unwrap_or(0),
        generated_bytes: subtables::generated_bytes(planned),
        noise_scales: NoiseScales::of(
            session.data_plan(),
            channels,
            Some((
                planned
                    .iter()
                    .map(|scan| scan.rows.baseline_count())
                    .filter(|&rows| rows > 0)
                    .min()
                    .unwrap_or(1),
                planned
                    .iter()
                    .map(|scan| scan.rows.antenna_count)
                    .max()
                    .unwrap_or(0),
            )),
        ),
    }
}

/// Where MAIN goes: the staging directory, the subtable columns the save
/// generates (POINTING), and the window whose peak the pass reports.
struct MainTarget<'a> {
    staging: &'a std::path::Path,
    generated: &'a casa_ms::SubtableColumnOverrides,
    window: &'a ReservationWindow,
}

/// Write MAIN and save the MeasurementSet, holding `admission` until done,
/// predicting with `prediction` when the session predicts.
fn write_main<'s>(
    (session, planned): (&'s Simulator, &[PlannedScan<'_>]),
    target: &MainTarget<'_>,
    shape: &MainShape<'_>,
    (admission, prediction): (MainAdmission, Option<DataStage<'s>>),
) -> SimulatorResult<()> {
    let started = Instant::now();
    let (mut ms, mut writer) = MainWriter::create(session, target.staging, admission.plan.clone())?;
    let summary = run_main(
        session,
        planned,
        shape,
        (&admission.pipeline, prediction),
        &mut writer,
        0..session.scans().len(),
        0..shape.rows,
    )?;
    let admission = admission.pipeline;
    let batch_rows = admission.batch_rows.max(1);
    let backend = summary.backend;
    let setup = summary.setup;
    let finishing = Instant::now();
    let written = writer.finish(&mut ms, target.generated)?;
    let finish = finishing.elapsed();
    let times = &summary.times;
    let (grid_preparations, grid_prepare) = summary.grids;
    tracing::info!(
        rows = shape.rows,
        batch_rows,
        block_rows = admission.block_rows,
        batches = times.batches,
        workers = admission.cores.streaming_workers,
        policy_workers = admission.policy_cores.streaming_workers,
        backend = ?backend,
        reserved_bytes = admission.reservation.memory(),
        peak_reserved_bytes = target.window.close(),
        geometry_s = times.geometry.as_secs_f64(),
        zero_s = times.zero.as_secs_f64(),
        predict_s = times.predict.as_secs_f64(),
        block_fill_s = summary.block_fill.as_secs_f64(),
        grid_bytes = admission.grid_bytes,
        grid_preparations,
        grid_prepare_s = grid_prepare.as_secs_f64(),
        cells_s = times.cells.as_secs_f64(),
        send_wait_s = times.send.as_secs_f64(),
        setup_s = setup.as_secs_f64(),
        finish_s = finish.as_secs_f64(),
        writer_write_s = written.write_seconds,
        writer_finalize_s = written.finalize_seconds,
        bytes_written = written.bytes_written,
        channel_bands = 1_u64,
        total_s = started.elapsed().as_secs_f64(),
        "simulation pass"
    );
    Ok(())
}

struct RunSummary {
    setup: std::time::Duration,
    backend: casa_imaging_runtime::pass::BackendChoice,
    times: pipeline::StageTimes,
    grids: (usize, std::time::Duration),
    block_fill: std::time::Duration,
}

fn run_main<'s>(
    session: &'s Simulator,
    planned: &[PlannedScan<'s>],
    shape: &MainShape<'_>,
    (admission, mut prediction): (&PipelineAdmission, Option<DataStage<'s>>),
    writer: &mut impl BatchWriter,
    scan_scope: std::ops::Range<usize>,
    rows: std::ops::Range<usize>,
) -> SimulatorResult<RunSummary> {
    let started = Instant::now();
    let batch_rows = admission.batch_rows.max(1);
    if let Some(stage) = &mut prediction {
        stage.start(
            admission.block_rows,
            admission.cores.streaming_workers,
            admission.grid_bytes,
            batch_rows,
        );
    }
    let backend = prediction.as_ref().map_or_else(
        || session.options().resources.resolved_backend(false),
        DataStage::backend,
    );
    let geometry = ArrayGeometry::new(
        session.telescope(),
        session.antennas(),
        session.options().measures.clone(),
    )?
    .with_airmass(prediction.is_some() && noise_varies_by_row(session.data_plan()));
    let team = WorkerTeam::new(admission.cores.streaming_workers)
        .map_err(|error| SimulatorError::raised(format!("the worker team: {error}")))?;
    let receptors = prediction.as_ref().map(DataStage::shared_receptors);
    let mut pipeline = Pipeline::new(
        (session.scans(), planned),
        &geometry,
        &team,
        (
            prediction,
            session.data_plan(),
            NoiseContext::of(session),
            shape.noise_scales,
        ),
        (shape.correlations, shape.channels, receptors),
    );
    let integrations = planned
        .iter()
        .enumerate()
        .skip(scan_scope.start)
        .take(scan_scope.len())
        .filter(|(_, scan)| scan.rows.baseline_count() > 0)
        .flat_map(|(index, scan)| {
            scan.rows
                .integration_times_s()
                .map(move |time| (index, time))
        });
    let setup = started.elapsed();
    pipeline.write_range(writer, integrations, rows, batch_rows)?;
    let grids = pipeline.grid_preparations();
    let block_fill = pipeline.block_fill_time();
    Ok(RunSummary {
        setup,
        backend,
        grids,
        block_fill,
        times: pipeline.times,
    })
}

/// Whether any noise of `plan` has a σ that varies by row (the Tsys
/// modes), whose rows then need their antennas' airmasses and exposure.
/// Every `corrupt` covers scan 0, so its noise is all the plan's.
fn noise_varies_by_row(plan: &DataPlan) -> bool {
    plan.phases()
        .iter()
        .flat_map(|phase| phase.noise_for_scan(0))
        .any(crate::corrupt::NoiseApplication::varies_by_row)
}

/// The resolved MAIN scalar columns.
struct ScalarColumns {
    antenna1: ScalarColumnId,
    antenna2: ScalarColumnId,
    flag_row: ScalarColumnId,
    time: ScalarColumnId,
    time_centroid: ScalarColumnId,
    constants: [(ScalarColumnId, &'static str); 11],
}

/// A batch destination for the common geometry and prediction pipeline.
/// MSv2 streams scalar runs separately from its recycled payload columns.
/// MSv4 declares those coordinates before receiving whole integrations.
trait BatchWriter: Send {
    fn visibility_columns(&mut self) -> VisibilityColumns;
    fn push_scalars(
        &mut self,
        scan: PlannedScan<'_>,
        time_s: f64,
        rows: &[RowGeometry],
    ) -> SimulatorResult<()>;
    fn send(&mut self, batch: VisibilityColumns) -> SimulatorResult<()>;
}

/// A constant scalar column value buffered across integrations until it changes.
#[derive(Clone, Copy)]
enum ConstantValue {
    Int32(i32),
    Float64(f64),
}

impl ConstantValue {
    fn same(self, other: Self) -> bool {
        match (self, other) {
            (Self::Int32(a), Self::Int32(b)) => a == b,
            (Self::Float64(a), Self::Float64(b)) => a.to_bits() == b.to_bits(),
            _ => false,
        }
    }

    fn into_scalar(self) -> ScalarValue {
        match self {
            Self::Int32(value) => ScalarValue::Int32(value),
            Self::Float64(value) => ScalarValue::Float64(value),
        }
    }
}

/// MAIN's write session, cached baseline indices, and run-length coalesced
/// scalar runs across integrations and batches.
struct MainWriter {
    session: Msv2MainWriter,
    columns: ScalarColumns,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    flag_row: Vec<bool>,
    cached_baselines: Option<(usize, bool)>,
    pending_flag_row: Option<(bool, usize)>,
    pending_constants: [Option<(ConstantValue, usize)>; 11],
    variable: Option<(usize, usize)>,
    _reservation: casa_imaging_runtime::Reservation,
}

impl MainWriter {
    fn create(
        simulator: &Simulator,
        staging: &std::path::Path,
        plan: MeasurementSetWritePlan,
    ) -> SimulatorResult<(MeasurementSet, Self)> {
        // The native creation writer creates the descriptor and MAIN row
        // plans together. The simulator then adds its own subtables.
        let mut builder = ms_builder();
        for column in [
            OptionalMainColumn::ModelData,
            OptionalMainColumn::CorrectedData,
        ] {
            if plan
                .columns()
                .iter()
                .any(|planned| planned.name == column.name())
            {
                builder = builder.with_main_column(column);
            }
        }
        let (mut ms, writer) = Msv2MainWriter::create(staging, builder, plan)
            .map_err(creation_error("start the MeasurementSet creation"))?;
        std::fs::create_dir_all(staging).map_err(|error| {
            SimulatorError::raised(format!("create {}: {error}", staging.display()))
        })?;
        prepare_descriptor(simulator, &mut ms)?;
        Ok((ms, Self::from_session(writer)?))
    }

    fn from_session(session: Msv2MainWriter) -> SimulatorResult<Self> {
        let id = |name: &str| {
            session
                .scalar_column(name)
                .map_err(creation_error("MAIN scalar column"))
        };
        let constant = |name: &'static str| id(name).map(|column| (column, name));
        let columns = ScalarColumns {
            antenna1: id("ANTENNA1")?,
            antenna2: id("ANTENNA2")?,
            flag_row: id("FLAG_ROW")?,
            time: id("TIME")?,
            time_centroid: id("TIME_CENTROID")?,
            constants: [
                constant("ARRAY_ID")?,
                constant("DATA_DESC_ID")?,
                constant("EXPOSURE")?,
                constant("FEED1")?,
                constant("FEED2")?,
                constant("FIELD_ID")?,
                constant("INTERVAL")?,
                constant("OBSERVATION_ID")?,
                constant("PROCESSOR_ID")?,
                constant("SCAN_NUMBER")?,
                constant("STATE_ID")?,
            ],
        };
        Ok(Self {
            session,
            columns,
            antenna1: Vec::new(),
            antenna2: Vec::new(),
            flag_row: Vec::new(),
            cached_baselines: None,
            pending_flag_row: None,
            pending_constants: [None; 11],
            variable: None,
            _reservation: casa_imaging_runtime::Reservation::none(),
        })
    }

    fn finish(
        mut self,
        ms: &mut MeasurementSet,
        generated: &casa_ms::SubtableColumnOverrides,
    ) -> SimulatorResult<MeasurementSetWriteTelemetry> {
        let error = creation_error("MAIN scalars");
        if let Some((flagged, count)) = self.pending_flag_row.take() {
            self.session
                .push_repeated_scalar(self.columns.flag_row, ScalarValue::Bool(flagged), count)
                .map_err(&error)?;
        }
        for (slot, (column, _)) in self
            .pending_constants
            .iter_mut()
            .zip(self.columns.constants)
        {
            if let Some((value, count)) = slot.take() {
                self.session
                    .push_repeated_scalar(column, value.into_scalar(), count)
                    .map_err(&error)?;
            }
        }
        self.session
            .finish_with_subtables(ms, generated)
            .map_err(creation_error("finish the MAIN write"))
    }
}

impl BatchWriter for MainWriter {
    /// Append the scalar columns of one integration of `scan` at stored
    /// TIME `time_s`, whose rows are `rows`.
    ///
    /// Baseline indices are reused while `(antenna_count, has_autocorrelations)`
    /// stays unchanged, and uniform `FLAG_ROW` and constant metadata columns are
    /// run-length coalesced across integrations and batches until their value
    /// changes or [`Self::finish`] flushes them.
    fn push_scalars(
        &mut self,
        PlannedScan {
            scan,
            rows: planned,
        }: PlannedScan<'_>,
        time_s: f64,
        rows: &[RowGeometry],
    ) -> SimulatorResult<()> {
        let count = rows.len();
        if count == 0 {
            return Ok(());
        }
        let baseline_key = (planned.antenna_count, planned.autocorrelation_weight > 0.0);
        if self.cached_baselines != Some(baseline_key) || self.antenna1.len() != count {
            self.antenna1.clear();
            self.antenna2.clear();
            self.antenna1.reserve(count);
            self.antenna2.reserve(count);
            for row in rows {
                self.antenna1.push(row.antenna1 as i32);
                self.antenna2.push(row.antenna2 as i32);
            }
            self.cached_baselines = Some(baseline_key);
        }
        debug_assert!(
            rows.iter()
                .zip(&self.antenna1)
                .zip(&self.antenna2)
                .all(|((row, &a1), &a2)| row.antenna1 as i32 == a1 && row.antenna2 as i32 == a2)
        );
        let error = creation_error("MAIN scalars");
        let columns = &self.columns;
        let session = &mut self.session;
        session
            .push_scalar_column(
                columns.antenna1,
                StreamedScalarValues::Int32(&self.antenna1),
            )
            .map_err(&error)?;
        session
            .push_scalar_column(
                columns.antenna2,
                StreamedScalarValues::Int32(&self.antenna2),
            )
            .map_err(&error)?;
        let first_flag = rows[0].flagged;
        if rows[1..].iter().all(|row| row.flagged == first_flag) {
            match self.pending_flag_row {
                Some((current, ref mut pending)) if current == first_flag => *pending += count,
                Some((current, pending)) => {
                    session
                        .push_repeated_scalar(columns.flag_row, ScalarValue::Bool(current), pending)
                        .map_err(&error)?;
                    self.pending_flag_row = Some((first_flag, count));
                }
                None => self.pending_flag_row = Some((first_flag, count)),
            }
        } else {
            if let Some((current, pending)) = self.pending_flag_row.take() {
                session
                    .push_repeated_scalar(columns.flag_row, ScalarValue::Bool(current), pending)
                    .map_err(&error)?;
            }
            self.flag_row.clear();
            self.flag_row.reserve(count);
            for row in rows {
                self.flag_row.push(row.flagged);
            }
            session
                .push_scalar_column(columns.flag_row, StreamedScalarValues::Bool(&self.flag_row))
                .map_err(&error)?;
        }
        for column in [columns.time, columns.time_centroid] {
            session
                .push_repeated_scalar(column, ScalarValue::Float64(time_s), count)
                .map_err(&error)?;
        }
        for (slot, (column, name)) in self.pending_constants.iter_mut().zip(columns.constants) {
            let value = match name {
                "ARRAY_ID" => ConstantValue::Int32(planned.array_id),
                "DATA_DESC_ID" => ConstantValue::Int32(scan.data_description_id as i32),
                "EXPOSURE" | "INTERVAL" => ConstantValue::Float64(planned.integration_s),
                "FIELD_ID" => ConstantValue::Int32(scan.field_id as i32),
                "OBSERVATION_ID" => ConstantValue::Int32(planned.observation_id),
                "SCAN_NUMBER" => ConstantValue::Int32(scan.scan_number),
                "STATE_ID" => ConstantValue::Int32(planned.state_id as i32),
                "FEED1" | "FEED2" => ConstantValue::Int32(planned.feed_id),
                // PROCESSOR_ID.
                _ => ConstantValue::Int32(0),
            };
            match *slot {
                Some((current, ref mut pending)) if current.same(value) => *pending += count,
                Some((current, pending)) => {
                    session
                        .push_repeated_scalar(column, current.into_scalar(), pending)
                        .map_err(&error)?;
                    *slot = Some((value, count));
                }
                None => *slot = Some((value, count)),
            }
        }
        Ok(())
    }

    /// An empty batch, with the buffers of one the writer has finished with
    /// when there is one.
    fn visibility_columns(&mut self) -> VisibilityColumns {
        self.session.visibility_columns(self.variable.is_some())
    }

    /// Queue a full batch for the writer's thread; blocks while its queue is
    /// full.
    fn send(&mut self, batch: VisibilityColumns) -> SimulatorResult<()> {
        self.session
            .send_visibility_columns(batch, self.variable)
            .map_err(creation_error("MAIN visibility batch"))
    }
}
