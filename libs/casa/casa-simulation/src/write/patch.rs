// SPDX-License-Identifier: LGPL-3.0-or-later
//! Patching the MeasurementSet `openfromms` opened, at `close`.
//!
//! Every DATA step after `openfromms` covers every scan of the
//! MeasurementSet, so `close` rewrites DATA of every MAIN row in one pass
//! through the bounded selected-row mutation
//! (`MeasurementSetWritePlan::selected_row_mutation`), a batch of rows at a
//! time:
//! 1. **Rows.** The batch's ANTENNA1, ANTENNA2, FLAG_ROW and UVW are read,
//!    and FLAG when it predicts images or total power,
//!    and its DATA when the fold starts from it: when no replacing
//!    `predict` cleared the plan. A `tsys-manual` term's σ also reads TIME
//!    and EXPOSURE, and each row's antennas' airmasses at its scan's phase
//!    centre are computed once per integration, as a new MeasurementSet's
//!    geometry computes them; gains and leakage read TIME, where they take
//!    their solution.
//! 2. **Prediction and corruption**, as for a new MeasurementSet
//!    ([`super::pipeline`]): the steps covering the batch's scans are
//!    predicted into zeroed DATA, total power added and flagged samples
//!    zeroed; then the component lists' visibilities, which CASA predicts
//!    regardless of flags; then the DATA read from disk; then each
//!    scan's corruptions, gains and leakage then noise, whose draws depend
//!    only on the term, the MAIN row, the channel and the correlation.
//! 3. **Write.** DATA, and the scratch columns MAIN has, as CASA's steps
//!    leave them: CORRECTED_DATA equal to DATA, and MODEL_DATA 1 after a
//!    `predict`. casa-rs creates neither where CASA's `VisSet` would add
//!    them (plan decision 6). Nothing else is written: UVW, FLAG,
//!    FLAG_ROW, WEIGHT and SIGMA stay as they are, as CASA's simple noise
//!    leaves WEIGHT.
//!
//! Image prediction respects sample flags independently of FLAG_ROW.
//! Components and corruption act on flagged samples too. A session with no
//! DATA step writes nothing.
//!
//! On the CPU a row's prediction depends only on the row and the steps, and
//! its noise on its MAIN row, so a MeasurementSet created and then patched
//! after `openfromms` holds the DATA a single `close` writes for both
//! sessions' steps, bit for bit; an incremental `predict` adds to the DATA
//! on disk rather than within the predictor, which rounds apart.

use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use casa_core::Complex32;
use casa_core::measures::MPosition;
use casa_imaging_runtime::pass::{BackendChoice, WorkerTeam};
use casa_imaging_runtime::{
    CoreAllocation, Demand, Reservation, ReservationWindow, admit, charge_process_caches,
    free_memory,
};
use casa_ms::observation_io::{
    Msv2Acquisitions, Msv2PackedPatch, Msv2PackedRows, Msv2VisibilityBatch, Msv2VisibilityLayout,
};
use casa_ms::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, TARGET_BATCH_BYTES,
};
use casa_tables::streamed_tiled::STREAMING_TILED_COLUMN_BUFFER_BYTES;
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut};

use super::components;
use super::data::{DataBatch, DataStage};
use super::geometry::{ArrayGeometry, RowGeometry};
use super::pipeline::{MINIMUM_NOISE_JOB_ROWS, NoiseJob};
use super::resources::{NoiseScales, admit_field_grids};
use super::{cell_shape, noise_varies_by_row, write_error};
use crate::session::SessionResources;
use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::Scan;

/// The patch writer's phase, as an admission refusal names it.
const WRITER_PHASE: &str = "the simulator's MeasurementSet patch";

/// The patch pipeline's phase, as an admission refusal names it.
const PIPELINE_PHASE: &str = "the simulator's reads, prediction and noise for the patch";

/// What the patch rewrites.
#[derive(Debug, Clone, Copy)]
struct PatchShape {
    scans: usize,
    correlations: usize,
    channels: usize,
    /// Whether the fold starts from the DATA on disk.
    reads_data: bool,
    /// Whether image or total-power predictions need sample flags.
    reads_flags: bool,
    /// Preserve MODEL_DATA and CORRECTED_DATA outside selected operations.
    reads_scratch: [bool; 2],
    /// Columns written: DATA and the scratch columns kept in step.
    columns: usize,
    /// Additional typed antenna pairs held by the packed visibility adapter.
    packed_baselines: bool,
    /// Antennas of the MeasurementSet.
    antennas: usize,
    /// Whether the noise needs each row's airmasses and exposure (the Tsys
    /// modes).
    airmass: bool,
    /// Whether the corruption needs each row's TIME: gains, leakage or the
    /// Tsys modes. (The gain and leakage terms it reads hold their own
    /// admission, from `setgain` and `setleakage`.)
    times: bool,
    /// What a batch's `tsys-atm` noise holds beside the cells. The rows on
    /// disk need not come in whole integrations, so it is bounded by the
    /// rows alone.
    noise_scales: NoiseScales,
}

impl PatchShape {
    fn samples(&self) -> usize {
        self.correlations * self.channels
    }
}

/// What the patch was admitted: the mutation plan, the workers that fit,
/// the rows of a prediction block, and the memory, held until it ends.
#[derive(Debug)]
struct PatchAdmission {
    plan: MeasurementSetWritePlan,
    cores: CoreAllocation,
    block_rows: usize,
    /// Bytes the per-field model grids may hold.
    grid_bytes: u64,
    reservation: Reservation,
}

/// One close owns one MAIN lock and opens the table only after admission.
struct PatchContext<'s> {
    session: &'s Simulator,
    packed: Msv2PackedPatch,
    _opening: Reservation,
    partial_rows: bool,
}

fn lock_error(error: impl std::fmt::Display) -> SimulatorError {
    SimulatorError::raised(format!("the simulator's MAIN lock: {error}"))
}

/// Patch the session's opened MeasurementSet with its DATA steps.
pub(crate) fn patch_measurement_set(session: &Simulator) -> SimulatorResult<()> {
    let plan = session.data_plan();
    let Some(opened) = session.opened() else {
        return Err(SimulatorError::raised(
            "only a MeasurementSet openfromms opened is patched",
        ));
    };
    if plan.is_empty() {
        tracing::info!("No DATA step after openfromms: the MeasurementSet is unchanged");
        return Ok(());
    }
    if session.scans().iter().any(|scan| scan.planned().is_some()) {
        return Err(SimulatorError::raised(
            "a scan observed after openfromms cannot be patched",
        ));
    }
    let rows = session.scans().iter().map(Scan::row_count).sum::<usize>();
    if rows == 0 {
        return Ok(());
    }
    let bound_visibilities = (plan.components_only() || plan.direct_thermal_only())
        && !plan.has_query()
        && opened.acquisitions.len() == session.scans().len();
    let resources = &session.options().resources;
    let reservation = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "opening MAIN for a packed simulator patch",
            memory: Msv2PackedPatch::opening_bytes(session.path()) as u64,
        },
    )
    .map_err(SimulatorError::admission)?;
    let generation = if bound_visibilities {
        session
            .packed_generation
            .as_ref()
            .map(Result::as_ref)
            .transpose()
            .map_err(lock_error)?
    } else {
        None
    };
    let mut context = PatchContext {
        session,
        packed: Msv2PackedPatch::open(session.path(), rows, generation).map_err(lock_error)?,
        partial_rows: !bound_visibilities && plan.has_partial_rows(session.scans()),
        _opening: reservation,
    };
    if bound_visibilities {
        patch_visibilities(&mut context, &opened.acquisitions)?;
    } else if let Ok(Some(cell)) = cell_shape(session) {
        patch_range(&mut context, &PatchRows::Legacy(0..rows), cell, false)?;
    } else {
        let ranges = super::patch_ranges::plan(
            session.scans().iter().map(|scan| {
                (
                    scan.on_disk().expect("checked stored rows"),
                    (
                        session.correlations_for_scan(scan).len(),
                        session.spectral_windows()[scan.spectral_window_id].channel_count,
                    ),
                )
            }),
            resources.host(),
            resources.policy(),
        )
        .map_err(SimulatorError::admission)?;
        for (range, cell) in &ranges.value {
            patch_range(&mut context, &PatchRows::Legacy(range.clone()), *cell, true)?;
        }
        for (range, cell) in &ranges.value {
            patch_range(
                &mut context,
                &PatchRows::Legacy(range.clone()),
                *cell,
                false,
            )?;
        }
    }
    context.packed.finish().map_err(lock_error)
}

enum PatchRows {
    Legacy(Range<usize>),
    Visibilities {
        acquisitions: Msv2Acquisitions,
        scans: Range<usize>,
    },
}

impl PatchRows {
    fn len(&self) -> usize {
        match self {
            Self::Legacy(rows) => rows.len(),
            Self::Visibilities { acquisitions, .. } => acquisitions.row_count(),
        }
    }

    fn scans(&self, scans: &[Scan]) -> Range<usize> {
        match self {
            Self::Legacy(rows) => {
                scans.partition_point(|scan| scan.on_disk().expect("stored rows").end <= rows.start)
                    ..scans.partition_point(|scan| {
                        scan.on_disk().expect("stored rows").start < rows.end
                    })
            }
            Self::Visibilities { scans, .. } => scans.clone(),
        }
    }
}

fn patch_visibilities(
    context: &mut PatchContext<'_>,
    spans: &[Msv2Acquisitions],
) -> SimulatorResult<()> {
    let session = context.session;
    let resources = &session.options().resources;
    let _memory = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "selecting stored simulation acquisitions",
            memory: (spans.len() as u64)
                .saturating_mul(size_of::<(PatchRows, (usize, usize))>() as u64),
        },
    )
    .map_err(SimulatorError::admission)?;
    let mut selected = Vec::<(PatchRows, (usize, usize))>::with_capacity(spans.len());
    for (index, (scan, span)) in session.scans().iter().zip(spans).enumerate() {
        if !session.data_plan().updates_acquisition(index, scan) {
            continue;
        }
        let cell = (
            session.correlations_for_scan(scan).len(),
            session.spectral_windows()[scan.spectral_window_id].channel_count,
        );
        if let Some((
            PatchRows::Visibilities {
                acquisitions,
                scans,
            },
            previous,
        )) = selected.last_mut()
            && *previous == cell
            && scans.end == index
            && acquisitions.join(span)
        {
            scans.end += 1;
        } else {
            selected.push((
                PatchRows::Visibilities {
                    acquisitions: span.clone(),
                    scans: index..index + 1,
                },
                cell,
            ));
        }
    }
    if selected.len() > 1 {
        for (rows, cell) in &selected {
            patch_range(context, rows, *cell, true)?;
        }
    }
    for (rows, cell) in &selected {
        patch_range(context, rows, *cell, false)?;
    }
    Ok(())
}

fn patch_range(
    context: &mut PatchContext<'_>,
    rows: &PatchRows,
    (correlations, channels): (usize, usize),
    preflight: bool,
) -> SimulatorResult<()> {
    let session = context.session;
    let plan = session.data_plan();
    if let PatchRows::Legacy(row_range) = rows
        && plan.has_banded_predictions()
    {
        return super::bands::patch_existing_bands(
            session,
            &mut context.packed,
            row_range,
            (correlations, channels),
            context.partial_rows,
            preflight,
        );
    }
    let scans = session.scans();
    let scan_scope = rows.scans(scans);
    let opened = session.opened().expect("checked stored MS");
    let window = ReservationWindow::open();
    let started = Instant::now();
    let resources = &session.options().resources;
    let mut prediction = DataStage::for_scans(
        session,
        (correlations, channels),
        resources.prediction_backend(),
        scan_scope.clone(),
        context.partial_rows,
    )?;
    let writes_model = opened.model_data && plan.predicts();
    let mut columns = Vec::new();
    if matches!(rows, PatchRows::Legacy(_)) {
        columns.push("DATA");
        if opened.corrected_data {
            columns.push("CORRECTED_DATA");
        }
        if writes_model {
            columns.push("MODEL_DATA");
        }
    }
    let shape = PatchShape {
        scans: session.scans().len(),
        correlations,
        channels,
        reads_data: !plan.replaced(),
        reads_flags: plan.predicts_images() || plan.predicts_single_dish(),
        reads_scratch: [
            context.partial_rows && opened.model_data && plan.predicts(),
            context.partial_rows && opened.corrected_data,
        ],
        columns: 1 + usize::from(opened.corrected_data) + usize::from(writes_model),
        packed_baselines: matches!(rows, PatchRows::Visibilities { .. })
            && plan.direct_thermal_only(),
        antennas: session.antennas().len(),
        airmass: noise_varies_by_row(plan),
        times: plan
            .phases()
            .iter()
            .flat_map(|phase| phase.noise_for_scan(0))
            .any(crate::corrupt::NoiseApplication::needs_time)
            || plan
                .phases()
                .iter()
                .flat_map(|phase| phase.single_dish_for_scan(0))
                .any(crate::predict::SingleDishPrediction::needs_epoch)
            || plan.corrupts_by_jones()
            || plan.has_query()
            || plan
                .phases()
                .iter()
                .flat_map(|phase| phase.predictions())
                .any(|(prediction, _)| {
                    prediction.focus.is_some()
                        || prediction.tangent.refer()
                            != casa_core::measures::direction::DirectionRef::J2000
                })
            || plan
                .phases()
                .iter()
                .flat_map(|phase| phase.components_for_scan(0))
                .any(crate::predict::ComponentPrediction::needs_epoch),
        noise_scales: NoiseScales::of(plan, channels, None),
    };
    let layout = Msv2VisibilityLayout {
        cell: (correlations, channels),
        incremental: shape.reads_data,
        timed: shape.times,
        noise_antennas: shape.packed_baselines.then_some(shape.antennas),
        corrected: opened.corrected_data,
        model: writes_model,
    };
    let admission = admit_patch(
        resources,
        &shape,
        prediction.as_ref(),
        rows.len(),
        |budget| match rows {
            PatchRows::Legacy(rows) => {
                patch_plan(&shape, &columns, Some(&context.packed), budget, rows)
            }
            PatchRows::Visibilities { acquisitions, .. } => {
                context
                    .packed
                    .plan_visibilities(acquisitions, layout, budget)
            }
        },
    )?;
    if preflight {
        return Ok(());
    }
    if let Some(stage) = &mut prediction {
        stage.start(
            admission.block_rows,
            admission.cores.streaming_workers,
            admission.grid_bytes,
            admission.plan.batch_rows().max(1),
        );
    }
    let team = WorkerTeam::new(admission.cores.streaming_workers)
        .map_err(|error| SimulatorError::raised(format!("the worker team: {error}")))?;
    let batch_rows = admission.plan.batch_rows().max(1);
    let array = shape
        .airmass
        .then(|| {
            ArrayGeometry::new(
                session.telescope(),
                session.antennas(),
                session.options().measures.clone(),
            )
        })
        .transpose()?;
    let mut patch = Patch {
        session,
        shape,
        columns: &columns,
        team: &team,
        prediction,
        array,
        reader: BatchReader::default(),
        data: Vec::new(),
        // As many runs as a batch can have, as admitted.
        runs: Vec::with_capacity(most_runs(shape.scans, batch_rows)),
        cursor: scan_scope.start,
        span_offset: 0,
        scan_end: scan_scope.end,
        batches: 0,
    };
    let written = match rows {
        PatchRows::Legacy(_) => {
            context
                .packed
                .apply(admission.plan, write_error("the MAIN patch"), |batch| {
                    patch.batch(&batch)
                })?
        }
        PatchRows::Visibilities { .. } => context.packed.apply_visibilities(
            admission.plan,
            layout,
            write_error("the visibility patch"),
            |batch, values| patch.visibility_batch(batch, values),
        )?,
    };
    let (grid_preparations, grid_prepare) = patch
        .prediction
        .as_ref()
        .map_or((0, Duration::ZERO), DataStage::grid_preparations);
    tracing::info!(
        rows = rows.len(),
        columns = shape.columns,
        reads_data = shape.reads_data,
        batches = patch.batches,
        backend = ?patch.prediction.as_ref().map(DataStage::backend),
        workers = admission.cores.streaming_workers,
        block_rows = admission.block_rows,
        grid_bytes = admission.grid_bytes,
        grid_preparations,
        grid_prepare_s = grid_prepare.as_secs_f64(),
        reserved_bytes = admission.reservation.memory(),
        peak_reserved_bytes = window.close(),
        bytes_written = written.bytes_written,
        writer_write_s = written.write_seconds,
        channel_bands = 1_u64,
        total_s = started.elapsed().as_secs_f64(),
        "simulation patch"
    );
    Ok(())
}

/// The most runs of one scan a batch of `batch_rows` rows of `scans` scans
/// has: one a row at most, as when each row is a scan of its own.
fn most_runs(scans: usize, batch_rows: usize) -> usize {
    scans.min(batch_rows).max(1)
}

/// A batch's run of one scan: (scan, first row in the batch, rows).
type Run = (usize, usize, usize);

/// The patch's state across batches.
struct Patch<'s> {
    session: &'s Simulator,
    shape: PatchShape,
    columns: &'s [&'static str],
    team: &'s WorkerTeam,
    prediction: Option<DataStage<'s>>,
    /// The array's geometry, which gives each row's airmasses when the
    /// noise needs them.
    array: Option<ArrayGeometry<'s>>,
    reader: BatchReader,
    /// The batch's new DATA, `[row][channel][correlation]`.
    data: Vec<Complex32>,
    /// The batch's runs.
    runs: Vec<Run>,
    /// The first scan the next batch can reach.
    cursor: usize,
    span_offset: usize,
    scan_end: usize,
    batches: usize,
}

impl Patch<'_> {
    /// The new DATA, and the scratch columns, of MAIN rows `rows`, which
    /// follow one another.
    fn batch(
        &mut self,
        batch: &Msv2PackedRows<'_>,
    ) -> SimulatorResult<Vec<MeasurementSetMutationColumnBatch>> {
        let rows = batch.acquisition_ordinals();
        let first = rows.start;
        let count = rows.len();
        let samples = self.shape.samples();
        self.reader
            .read(batch, (self.session.antennas().len(), self.shape))?;
        self.data.clear();
        self.data.resize(count * samples, Complex32::new(0.0, 0.0));
        self.find_runs(first, count);
        if let Some(array) = &self.array {
            self.reader.fill_airmass(
                array,
                (self.session.scans(), &self.runs),
                self.shape.antennas,
            )?;
        }
        let runs = &self.runs;
        let team = self.team;
        let geometry = &self.reader.geometry;
        if let Some(stage) = &mut self.prediction {
            stage.apply(
                team,
                DataBatch {
                    rows: geometry,
                    runs,
                    first_row: first as u64,
                    flags: self
                        .shape
                        .reads_flags
                        .then_some(self.reader.flags.as_slice()),
                    stored: self.shape.reads_data.then_some(self.reader.data.as_slice()),
                },
                &mut self.data,
                &self.shape.noise_scales,
                false,
            )?;
        }
        self.batches += 1;
        Ok(self.mutation(count))
    }

    fn visibility_batch(
        &mut self,
        batch: Msv2VisibilityBatch<'_>,
        output: &mut [Complex32],
    ) -> SimulatorResult<()> {
        let geometry = &mut self.reader.geometry;
        geometry.clear();
        geometry.extend(batch.uvw_m.iter().enumerate().map(|(index, &uvw_m)| {
            let baseline = batch.baselines.get(index);
            RowGeometry {
                antenna1: baseline.map_or(0, |value| value.antenna1.0 as usize),
                antenna2: baseline.map_or(0, |value| value.antenna2.0 as usize),
                uvw_m,
                time_s: batch.time_s.get(index).copied().unwrap_or_default(),
                exposure_s: batch.exposure_s.get(index).copied().unwrap_or_default(),
                ..RowGeometry::default()
            }
        }));
        let end = batch.offset + geometry.len();
        let scans = self.session.scans();
        self.runs.clear();
        for (index, scan) in scans
            .iter()
            .enumerate()
            .take(self.scan_end)
            .skip(self.cursor)
        {
            let first = self.span_offset;
            let next = first + scan.row_count();
            let from = first.max(batch.offset);
            let to = next.min(end);
            if from < to {
                self.runs.push((index, from - batch.offset, to - from));
            }
            if next > end {
                break;
            }
            self.cursor = index + 1;
            self.span_offset = next;
        }
        if let Some(array) = &self.array {
            self.reader
                .fill_airmass(array, (scans, &self.runs), self.shape.antennas)?;
        }
        self.prediction.as_mut().expect("visibility update").apply(
            self.team,
            DataBatch {
                rows: &self.reader.geometry,
                runs: &self.runs,
                first_row: batch.first_acquisition,
                flags: None,
                stored: batch.stored,
            },
            output,
            &self.shape.noise_scales,
            false,
        )?;
        self.batches += 1;
        Ok(())
    }

    /// The batch's runs of one scan from MAIN row `first`, `count` rows,
    /// into `self.runs`. The scans' rows follow one another in MAIN order.
    fn find_runs(&mut self, first: usize, count: usize) {
        let end = first + count;
        let scans = self.session.scans();
        let rows = |scan: &Scan| scan.on_disk().expect("checked before the patch started");
        while scans
            .get(self.cursor)
            .is_some_and(|scan| rows(scan).end <= first)
        {
            self.cursor += 1;
        }
        self.runs.clear();
        for (index, scan) in scans.iter().enumerate().skip(self.cursor) {
            let range = rows(scan);
            if range.start >= end {
                break;
            }
            let (start, stop) = (range.start.max(first), range.end.min(end));
            self.runs.push((index, start - first, stop - start));
        }
    }

    /// The mutation writing the batch's DATA and scratch columns.
    fn mutation(&mut self, rows: usize) -> Vec<MeasurementSetMutationColumnBatch> {
        let cell_shape = [self.shape.correlations, self.shape.channels];
        let samples = self.shape.samples();
        let data = Arc::new(std::mem::take(&mut self.data));
        let reader = &mut self.reader;
        let prediction = self.prediction.as_ref();
        // DATA is first; the scratch columns follow it.
        let mut columns: Vec<MeasurementSetMutationColumnBatch> = self.columns[1..]
            .iter()
            .map(|&name| MeasurementSetMutationColumnBatch {
                name: name.to_string(),
                values: match name {
                    "MODEL_DATA" if !self.shape.reads_scratch[0] => {
                        MeasurementSetMutationColumnValues::Complex32Constant {
                            cell_shape,
                            value: Complex32::new(1.0, 0.0),
                            row_count: rows,
                        }
                    }
                    "CORRECTED_DATA" if !self.shape.reads_scratch[1] => {
                        MeasurementSetMutationColumnValues::Complex32Grid {
                            cell_shape,
                            values: Arc::clone(&data),
                        }
                    }
                    _ => scratch_values(reader, prediction, name, cell_shape, samples, &data),
                },
            })
            .collect();
        columns.insert(
            0,
            MeasurementSetMutationColumnBatch {
                name: "DATA".to_string(),
                values: MeasurementSetMutationColumnValues::Complex32Grid {
                    cell_shape,
                    values: data,
                },
            },
        );
        columns
    }
}

fn scratch_values(
    reader: &mut BatchReader,
    prediction: Option<&DataStage<'_>>,
    column: &str,
    cell_shape: [usize; 2],
    samples: usize,
    data: &[Complex32],
) -> MeasurementSetMutationColumnValues {
    let model = column == "MODEL_DATA";
    let mut values = std::mem::take(if model {
        &mut reader.model_data
    } else {
        &mut reader.corrected_data
    });
    let stage = prediction.expect("nonempty DATA steps");
    let one = Complex32::new(1.0, 0.0);
    for (row, dst) in values.chunks_exact_mut(samples).enumerate() {
        let changed = if model {
            stage.row_predicted(row)
        } else {
            stage.row_touched(row)
        };
        if changed {
            if model {
                dst.fill(one);
            } else {
                dst.copy_from_slice(&data[row * samples..(row + 1) * samples]);
            }
        }
    }
    MeasurementSetMutationColumnValues::Complex32Grid {
        cell_shape,
        values: Arc::new(values),
    }
}

/// The columns of a batch's rows read from disk, in buffers kept across
/// batches.
#[derive(Debug, Default)]
struct BatchReader {
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    flag_row: Vec<bool>,
    /// FLAG, `[row][channel][correlation]`, for image predictions only.
    flags: Vec<bool>,
    uvw: Vec<f64>,
    /// TIME and EXPOSURE, when the noise needs them.
    time: Vec<f64>,
    exposure: Vec<f64>,
    /// DATA, `[row][channel][correlation]`, when the fold starts from it.
    data: Vec<Complex32>,
    model_data: Vec<Complex32>,
    corrected_data: Vec<Complex32>,
    geometry: Vec<RowGeometry>,
    /// The antennas' airmasses at the last integration `fill_airmass`
    /// computed, and its scan and TIME.
    airmasses: Vec<f32>,
    airmass_at: Option<(usize, u64)>,
}

impl BatchReader {
    /// Read MAIN rows `rows` of `ms`, whose antennas are below `antennas`.
    fn read(
        &mut self,
        batch: &Msv2PackedRows<'_>,
        (antennas, shape): (usize, PatchShape),
    ) -> SimulatorResult<()> {
        let rows = batch.acquisition_ordinals();
        let error = |what: &str| {
            let what = what.to_string();
            move |error: casa_tables::TableError| {
                SimulatorError::raised(format!("read MAIN {what}: {error}"))
            }
        };
        for column in [&mut self.antenna1, &mut self.antenna2] {
            column.clear();
        }
        self.flag_row.clear();
        batch
            .read_scalars(&mut [
                RequiredScalarColumnDestination::new(
                    "ANTENNA1",
                    RequiredScalarColumnValuesMut::Int32(&mut self.antenna1),
                ),
                RequiredScalarColumnDestination::new(
                    "ANTENNA2",
                    RequiredScalarColumnValuesMut::Int32(&mut self.antenna2),
                ),
                RequiredScalarColumnDestination::new(
                    "FLAG_ROW",
                    RequiredScalarColumnValuesMut::Bool(&mut self.flag_row),
                ),
            ])
            .map_err(error("ANTENNA1, ANTENNA2 and FLAG_ROW"))?;
        self.time.clear();
        self.exposure.clear();
        if shape.airmass {
            batch
                .read_scalars(&mut [
                    RequiredScalarColumnDestination::new(
                        "TIME",
                        RequiredScalarColumnValuesMut::Float64(&mut self.time),
                    ),
                    RequiredScalarColumnDestination::new(
                        "EXPOSURE",
                        RequiredScalarColumnValuesMut::Float64(&mut self.exposure),
                    ),
                ])
                .map_err(error("TIME and EXPOSURE"))?;
        } else if shape.times {
            batch
                .read_scalars(&mut [RequiredScalarColumnDestination::new(
                    "TIME",
                    RequiredScalarColumnValuesMut::Float64(&mut self.time),
                )])
                .map_err(error("TIME"))?;
        }
        self.uvw.clear();
        batch.read_uvw(&mut self.uvw).map_err(error("UVW"))?;
        if self.uvw.len() != 3 * rows.len() {
            return Err(SimulatorError::raised(
                "read MAIN UVW: a cell does not hold 3 values",
            ));
        }
        self.flags.clear();
        if shape.reads_flags {
            batch
                .read_flags(shape.channels, &mut self.flags)
                .map_err(error("FLAG"))?;
            if self.flags.len() != rows.len() * shape.samples() {
                return Err(SimulatorError::raised(
                    "read MAIN FLAG: a cell is not of the shape its window gives",
                ));
            }
        }
        if shape.reads_data {
            self.data.clear();
            batch
                .read_visibilities("DATA", shape.channels, &mut self.data)
                .map_err(error("DATA"))?;
            if self.data.len() != rows.len() * shape.samples() {
                return Err(SimulatorError::raised(
                    "read MAIN DATA: a cell is not of the shape its window gives",
                ));
            }
        }
        for (slot, name, destination) in [
            (0, "MODEL_DATA", &mut self.model_data),
            (1, "CORRECTED_DATA", &mut self.corrected_data),
        ] {
            if !shape.reads_scratch[slot] {
                continue;
            }
            destination.clear();
            batch
                .read_visibilities(name, shape.channels, destination)
                .map_err(error(name))?;
            if destination.len() != rows.len() * shape.samples() {
                return Err(SimulatorError::raised(format!(
                    "read MAIN {name}: scratch cell shape differs"
                )));
            }
        }
        self.geometry.clear();
        for (index, row) in rows.enumerate() {
            let antenna = |value: i32| {
                usize::try_from(value)
                    .ok()
                    .filter(|&antenna| antenna < antennas)
                    .ok_or_else(|| {
                        SimulatorError::raised(format!(
                            "MAIN row {row} names antenna {value}, which ANTENNA does not have"
                        ))
                    })
            };
            let uvw = &self.uvw[3 * index..3 * index + 3];
            self.geometry.push(RowGeometry {
                antenna1: antenna(self.antenna1[index])?,
                antenna2: antenna(self.antenna2[index])?,
                uvw_m: [uvw[0], uvw[1], uvw[2]],
                flagged: self.flag_row[index],
                time_s: self.time.get(index).copied().unwrap_or(0.0),
                airmass: [f32::NAN; 2],
                exposure_s: self.exposure.get(index).copied().unwrap_or(0.0),
                ..RowGeometry::default()
            });
        }
        Ok(())
    }

    /// Give each row of the batch's `runs` the airmasses of its antennas,
    /// of the first `antennas`, at its scan's phase centre at its TIME,
    /// from `array`: computed once for each integration (scan and TIME)
    /// the rows follow one another in.
    fn fill_airmass(
        &mut self,
        array: &ArrayGeometry<'_>,
        (scans, runs): (&[Scan], &[Run]),
        antennas: usize,
    ) -> SimulatorResult<()> {
        for &(scan, start, count) in runs {
            for index in start..start + count {
                let time_s = self.geometry[index].time_s;
                if self.airmass_at != Some((scan, time_s.to_bits())) {
                    self.airmasses =
                        array.airmasses(scans[scan].phase_center_rad, time_s, antennas)?;
                    self.airmass_at = Some((scan, time_s.to_bits()));
                }
                let row = &mut self.geometry[index];
                row.airmass = [self.airmasses[row.antenna1], self.airmasses[row.antenna2]];
            }
        }
        Ok(())
    }
}

/// Admit the patch for `shape`, writing `columns`, within `resources`, the
/// pipeline predicting with `prediction` when a step predicts.
fn admit_patch(
    resources: &SessionResources,
    shape: &PatchShape,
    prediction: Option<&DataStage<'_>>,
    rows: usize,
    plan: impl Fn(usize) -> Result<MeasurementSetWritePlan, casa_ms::MeasurementSetWriteError>,
) -> SimulatorResult<PatchAdmission> {
    let (host, policy) = (resources.host(), resources.policy());
    // The patch reads the MeasurementSet through the process's table cache.
    charge_process_caches(host, policy).map_err(SimulatorError::admission)?;
    let free = free_memory(host, policy);
    // The plan holds the selected rows, and copies them once to check them.
    // Its batches aim at casa-ms's batch size, whatever the budget allows,
    // as a new MeasurementSet's tile bands do.
    let index_bytes = (rows as u64).saturating_mul(2 * size_of::<usize>() as u64);
    let index_memory = admit(
        host,
        policy,
        &Demand {
            phase: WRITER_PHASE,
            memory: index_bytes,
        },
    )
    .map_err(SimulatorError::admission)?;
    let mut writer_bytes = usize::try_from((free / 2).saturating_sub(index_bytes))
        .unwrap_or(usize::MAX)
        .min(TARGET_BATCH_BYTES);
    loop {
        let plan = plan(writer_bytes).map_err(|_| {
            SimulatorError::admission(casa_imaging_runtime::Admission {
                phase: WRITER_PHASE,
                required: index_bytes
                    + 2 * (shape.columns * shape.samples() * size_of::<Complex32>()) as u64,
                available: free,
            })
        })?;
        let mut reservation = admit(
            host,
            policy,
            &Demand {
                phase: WRITER_PHASE,
                memory: plan.maximum_resident_bytes() as u64,
            },
        )
        .map_err(SimulatorError::admission)?;
        let policy_cores = resources
            .close_cores(prediction.is_some_and(|stage| stage.backend() == BackendChoice::Metal));
        let free = free_memory(host, policy);
        let batch_rows = plan.batch_rows().max(1);
        let demand = |cores: CoreAllocation, block_rows: usize| {
            pipeline_bytes(shape, batch_rows)
                + shape
                    .noise_scales
                    .bytes(batch_rows, cores.streaming_workers)
                + prediction.map_or(0, |stage| {
                    stage.bytes(block_rows, cores.streaming_workers, batch_rows)
                })
        };
        // As `close` admits a new MeasurementSet's pipeline: a batch predicted
        // as one block when that fits with the policy's workers, else small
        // blocks with the workers shrinking first.
        let (cores, block_rows) = if demand(policy_cores, batch_rows) <= free {
            (policy_cores, batch_rows)
        } else {
            let small = prediction.map_or(batch_rows, |stage| stage.small_block_rows(batch_rows));
            let cores = (1..=policy_cores.streaming_workers)
                .rev()
                .map(|workers| policy_cores.at_most(workers))
                .find(|cores| demand(*cores, small) <= free)
                .unwrap_or_else(|| policy_cores.at_most(1));
            (cores, small)
        };
        // Prediction blocks can shrink independently, but selected-run masks,
        // original scratch columns and mutation cells live for the entire batch.
        // If those do not fit, reduce the writer's batch as well while keeping
        // the fixed tiled I/O buffer intact.
        let fixed_io = plan.tiled_column_buffer_bytes();
        let row_bytes = (plan.batch_bytes() / batch_rows).max(1);
        let next_streaming = (batch_rows / 2).max(1).saturating_mul(row_bytes);
        let next_writer_bytes = fixed_io.saturating_add(next_streaming);
        if demand(cores, block_rows) > free
            && plan.batch_rows() > 1
            && next_writer_bytes < writer_bytes
        {
            writer_bytes = next_writer_bytes;
            continue;
        }
        let pipeline = admit(
            host,
            policy,
            &Demand {
                phase: PIPELINE_PHASE,
                memory: demand(cores, block_rows),
            },
        )
        .map_err(SimulatorError::admission)?;
        reservation.join(pipeline);
        let grid_bytes = admit_field_grids(resources, prediction, &mut reservation)?;
        reservation.join(index_memory);
        return Ok(PatchAdmission {
            plan,
            cores,
            block_rows,
            grid_bytes,
            reservation,
        });
    }
}

/// The mutation of every row of `shape` writing `columns`, with
/// `available_bytes` for its batch and tile geometry from `packed`.
fn patch_plan(
    shape: &PatchShape,
    columns: &[&str],
    packed: Option<&Msv2PackedPatch>,
    available_bytes: usize,
    rows: &std::ops::Range<usize>,
) -> Result<MeasurementSetWritePlan, casa_ms::MeasurementSetWriteError> {
    let bytes_per_row = shape.samples() * size_of::<Complex32>();
    let mut tiled_column_buffer_bytes = 0usize;
    let column_plans = columns
        .iter()
        .map(|name| {
            let tile_shape = packed.and_then(|patch| patch.column_tile_shape(name).ok().flatten());
            if let Some(tile_bytes) =
                packed.and_then(|patch| patch.column_tile_bytes(name).ok().flatten())
            {
                tiled_column_buffer_bytes = tiled_column_buffer_bytes.max(tile_bytes);
            }
            MeasurementSetWriteColumnPlan {
                name: (*name).to_string(),
                bytes_per_row,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape,
                create_source_column: None,
            }
        })
        .collect();
    MeasurementSetWritePlan::selected_row_mutation(
        rows.clone().collect(),
        column_plans,
        MeasurementSetWriteResources {
            available_bytes,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes,
        },
    )
}

/// The tiled managers' I/O while the patch reads one column of a batch, or
/// writes the batch: tiles read, decoded and rewritten, which the tile
/// layout bounds and the rows do not (`casa_tables::SelectedReadFootprint`
/// leaves them out). It is charged as `close`'s writer charges a tiled
/// column's buffer; the reads and the write come one after another.
pub(super) const TILED_IO_BYTES: u64 = STREAMING_TILED_COLUMN_BUFFER_BYTES as u64;

/// Copies of a column a typed row-major read stages beside its output: the
/// cells it reorders into the output's layout (measured by
/// `tests/session_memory/patch.rs`).
pub(super) const READ_CELL_COPIES: u64 = 1;

/// Per antenna, when the noise needs airmasses: the array geometry's
/// position, and one integration's elevation and airmass, with room for the
/// measures frame of the conversion (as `close`'s geometry charges its
/// antennas' scratch).
pub(super) const AIRMASS_ANTENNA_BYTES: u64 = size_of::<MPosition>() as u64 + 64;

/// Bytes the patch holds beside its writer for batches of `batch_rows`
/// rows: the columns read (ANTENNA1, ANTENNA2, FLAG_ROW, UVW, TIME when the
/// corruption needs it, EXPOSURE when the noise needs airmasses, DATA when
/// the fold starts from it, and FLAG for image predictions) and their
/// staging, the rows' geometry, the new DATA moved by value into the
/// writer's contiguous column batch, the tiled managers' I/O, the batch's
/// runs and jobs, and the airmasses' antennas.
fn pipeline_bytes(shape: &PatchShape, batch_rows: usize) -> u64 {
    let samples = shape.samples() as u64;
    let cell = samples * size_of::<Complex32>() as u64;
    let staged = 1 + READ_CELL_COPIES;
    let scratch = shape.reads_scratch.iter().filter(|&&read| read).count() as u64 * cell;
    let read = staged
        * (if shape.reads_data { cell } else { 0 }
            + if shape.reads_flags { samples } else { 0 }
            + scratch);
    let times = staged * 8 * (u64::from(shape.times) + u64::from(shape.airmass));
    let baselines =
        u64::from(shape.packed_baselines) * size_of::<casa_observation::OrderedBaseline>() as u64;
    let row = baselines
        + 4
        + 4
        + 1
        + staged * 3 * 8
        + times
        + read
        + size_of::<RowGeometry>() as u64
        + cell;
    let antennas = if shape.airmass {
        shape.antennas as u64 * AIRMASS_ANTENNA_BYTES
    } else {
        0
    };
    batch_rows as u64 * row + TILED_IO_BYTES + run_bytes(shape.scans, batch_rows) + antennas
}

/// Bytes of a batch's runs, and of the noise and component-list jobs they
/// split into, for batches of `batch_rows` rows of `scans` scans: a run of
/// each scan the batch reaches, which may be one a row (#886 review), and
/// of each kind a job a run and one more every [`MINIMUM_NOISE_JOB_ROWS`]
/// and [`components::JOB_ROWS`] rows.
pub(super) fn run_bytes(scans: usize, batch_rows: usize) -> u64 {
    let runs = most_runs(scans, batch_rows);
    let noise_jobs = runs + batch_rows / MINIMUM_NOISE_JOB_ROWS;
    let component_jobs = runs + batch_rows / components::JOB_ROWS;
    (runs * size_of::<Run>()
        + noise_jobs * size_of::<NoiseJob<'static>>()
        + component_jobs * components::JOB_BYTES) as u64
}

#[cfg(test)]
mod tests {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    use casa_imaging_runtime::{HostResources, ResourcePolicy, process_cache_bytes};

    use super::*;
    use crate::{BackendRequest, session::plan::DataPlan};

    struct LargestAllocation;

    thread_local! {
        static LARGEST: Cell<usize> = const { Cell::new(0) };
    }

    #[global_allocator]
    static ALLOCATOR: LargestAllocation = LargestAllocation;

    // SAFETY: requests and matching deallocations are forwarded unchanged
    // to System. The counter allocates no memory and is local to the caller.
    unsafe impl GlobalAlloc for LargestAllocation {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let _ = LARGEST.try_with(|seen| seen.set(seen.get().max(layout.size())));
            // SAFETY: the caller supplied the allocator's layout.
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: this pointer and layout came from System.
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[test]
    fn refuses_the_row_index_before_allocating_it() {
        let budget = 1 << 20;
        let resources = SessionResources::pinned(
            HostResources {
                threads: 1,
                performance_cores: 1,
                available_memory: 1 << 30,
                metal: false,
            },
            ResourcePolicy::Explicit {
                workers: 1,
                memory: process_cache_bytes() + budget,
            },
            BackendRequest::Cpu,
        )
        .unwrap();
        let rows = 0..1_048_576;
        let shape = PatchShape {
            scans: 1,
            correlations: 1,
            channels: 1,
            reads_data: false,
            reads_flags: false,
            reads_scratch: [false; 2],
            columns: 1,
            packed_baselines: false,
            antennas: 1,
            airmass: false,
            times: false,
            noise_scales: NoiseScales::of(&DataPlan::default(), 1, None),
        };
        LARGEST.with(|seen| seen.set(0));
        let error = admit_patch(&resources, &shape, None, rows.len(), |budget| {
            patch_plan(&shape, &["DATA"], None, budget, &rows)
        })
        .unwrap_err();
        let largest = LARGEST.with(Cell::get);
        eprintln!("largest allocation {largest} B, residual cap {budget} B");
        let refused = error.admission_refused().expect("typed refusal");
        assert_eq!(refused.phase, WRITER_PHASE);
        assert!(refused.required > refused.available);
        assert!(
            largest < budget as usize,
            "largest allocation {largest} B exceeds {budget} B residual cap"
        );
    }
}
