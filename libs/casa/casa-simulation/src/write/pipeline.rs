// SPDX-License-Identifier: LGPL-3.0-or-later
//! MAIN's rows at `close`: each write batch's geometry, prediction and noise
//! computed on the session's worker team, then handed to the writer's
//! thread.
//!
//! Per batch of the write plan's rows (whole bands of DATA tiles):
//! 1. **Geometry.** The integrations the batch reaches beyond the rows the
//!    last batch left are computed, one job per integration:
//!    [`ArrayGeometry::integration_rows`] depends only on the scan and the
//!    time.
//! 2. **Prediction.** DATA is zeroed in the writer's recycled batch, and
//!    the rows of scans a `predict` covers are predicted into it, in blocks
//!    on the team ([`super::prediction`]); then the visibilities of the
//!    component lists covering them are added ([`super::components`]).
//! 3. **Cells and columns.** For `tsys-atm` noise, each antenna's scales,
//!    and for a `settrop` term, each antenna's phasors, for each
//!    integration the batch reaches are worked out first, on the team
//!    ([`batch_scales`]). Then, on the team at once:
//!    - each scan's gains, leakage and troposphere are applied to its rows
//!      (the troposphere through those phasors) and its noise added, a run
//!      of rows per job: a draw depends only on the term, the MAIN row, the
//!      channel and the correlation ([`crate::corrupt`]), and its σ on the
//!      term and, for the Tsys modes, the row's window, dishes, airmasses
//!      and exposure (for `tsys-atm`, through those scales, and per
//!      channel);
//!    - one job copies FLAG_ROW, UVW, WEIGHT and SIGMA from the geometry and
//!      pushes the scalar columns of the integrations computed for the
//!      batch, in MAIN order.
//! 4. **Send.** The writer's thread writes the batch while the next one is
//!    computed.
//!
//! On Metal the device adds the noise of the rows it predicts as it
//! predicts them, before their model is copied out
//! ([`super::prediction`]), and step 3 adds noise only to the rows no
//! `predict` covers. (Predicting a batch into cells of its own while its
//! noise was added, then adding the two, was measured on the CPU and
//! deleted: no faster on either test host, and 8% more CPU, #855.)
//!
//! The draws and, on the CPU, the predictions depend on no worker, batch or
//! block, so on the CPU the MeasurementSet is bitwise the same for any
//! worker count or memory budget. Metal's predictions agree with the CPU's
//! to the device's `f32` arithmetic, and how rows are split among its
//! command buffers changes their rounding, so on Metal it is the same to
//! that rounding (about 1e-7 relative). An integration that straddles two
//! batches is computed once: its unwritten rows open the next batch.

use std::time::{Duration, Instant};

use casa_core::Complex32;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_ms::VisibilityColumns;

use super::BatchWriter;
use super::data::{DataBatch, DataStage, PendingNoise};
use super::geometry::{ArrayGeometry, RowGeometry};
use super::resources::NoiseScales;
use crate::corrupt::{
    BatchScales, BatchScalesBuilder, NoiseApplication, NoiseScratch, WindowNoise,
};
use crate::session::Simulator;
use crate::session::array::Antenna;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::{PlannedScan, Scan};
use crate::session::plan::DataPhase as DataPlan;
use crate::session::spectral::SpectralWindow;

/// Jobs per worker a batch's noise is split into, so that workers
/// finishing early take more.
const NOISE_JOBS_PER_WORKER: usize = 4;

/// The fewest rows of one noise job.
pub(super) const MINIMUM_NOISE_JOB_ROWS: usize = 16;

/// What a batch's noise reads beside the plan and the rows: each scan's
/// spectral window, and the antennas' dishes.
#[derive(Clone, Copy)]
pub(super) struct NoiseContext<'a> {
    row_offset: u64,
    pub(super) scans: &'a [Scan],
    pub(super) windows: &'a [SpectralWindow],
    descriptions: &'a [crate::session::spectral::DataDescription],
    pub(super) antennas: &'a [Antenna],
}

impl<'a> NoiseContext<'a> {
    /// `session`'s scans, windows and antennas.
    pub(super) fn of(session: &'a Simulator) -> Self {
        Self {
            row_offset: session.noise_row_offset(),
            scans: session.scans(),
            windows: session.spectral_windows(),
            descriptions: session.data_descriptions(),
            antennas: session.antennas(),
        }
    }

    /// What scan `scan`'s window gives its noise.
    fn window(&self, scan: usize) -> WindowNoise {
        let window = self.scans[scan].spectral_window_id;
        self.windows[window].noise(window)
    }
}

/// One integration a batch computes the geometry of.
#[derive(Debug, Clone, Copy)]
pub(super) struct Integration {
    scan: usize,
    time_s: f64,
    /// Its first row in the pipeline's geometry.
    first: usize,
}

/// Where `close`'s time went, for the pass's summary.
#[derive(Debug, Default)]
pub(super) struct StageTimes {
    pub(super) geometry: Duration,
    /// Zeroing DATA.
    pub(super) zero: Duration,
    /// Predicting the model into DATA.
    pub(super) predict: Duration,
    /// Noise, the per-row columns and the scalar columns.
    pub(super) cells: Duration,
    /// Waiting for the writer to take a batch.
    pub(super) send: Duration,
    pub(super) batches: usize,
}

/// The rows of the batch in hand and what fills their cells and columns.
struct Rows<'s> {
    /// The same scans with the rows `observe` planned for them.
    planned: &'s [PlannedScan<'s>],
    geometry: &'s ArrayGeometry<'s>,
    team: &'s WorkerTeam,
    /// What the noise reads beside the plan.
    noise: NoiseContext<'s>,
    /// The room a batch's `tsys-atm` antenna scales are admitted.
    scales: NoiseScales,
    /// `[polarization]`: each correlation's receptors, which gains and leakage
    /// take.
    receptors: Option<super::Receptors>,
    correlations: usize,
    samples: usize,
    /// Rows of the integrations in hand: those the last batch left
    /// unwritten first, then those computed for this one.
    rows: Vec<RowGeometry>,
    /// The scan of the rows the last batch left.
    carried_scan: usize,
    /// The integrations computed for this batch.
    integrations: Vec<Integration>,
}

/// The pipeline's state across batches.
pub(super) struct Pipeline<'s> {
    rows: Rows<'s>,
    /// The model's prediction, when a `predict` covers any scan.
    prediction: Option<DataStage<'s>>,
    pub(super) times: StageTimes,
}

impl<'s> Pipeline<'s> {
    /// The pipeline for `scans`, whose planned rows are `planned`,
    /// predicting with `prediction` and corrupting by `plan` (reading
    /// `noise`, with a batch's antenna scales admitted `scales`), on cells
    /// of `(correlations, channels)` whose correlations have the receptors
    /// `receptors` (`[polarization]`).
    pub(super) fn new(
        (_scans, planned): (&'s [Scan], &'s [PlannedScan<'s>]),
        geometry: &'s ArrayGeometry<'s>,
        team: &'s WorkerTeam,
        (prediction, _plan, noise, scales): (
            Option<DataStage<'s>>,
            &'s crate::session::plan::DataPlan,
            NoiseContext<'s>,
            NoiseScales,
        ),
        (correlations, channels, receptors): (usize, usize, Option<super::Receptors>),
    ) -> Self {
        Self {
            rows: Rows {
                planned,
                geometry,
                team,
                noise,
                scales,
                receptors,
                correlations,
                samples: correlations * channels,
                rows: Vec::new(),
                carried_scan: 0,
                integrations: Vec::new(),
            },
            prediction,
            times: StageTimes::default(),
        }
    }

    /// Time the prediction spent filling blocks of native rows.
    pub(super) fn block_fill_time(&self) -> Duration {
        self.prediction
            .as_ref()
            .map_or(Duration::ZERO, DataStage::fill_time)
    }

    /// Per-field sets of grids the prediction prepared, and the time that
    /// took ([`DataStage::grid_preparations`]).
    pub(super) fn grid_preparations(&self) -> (usize, Duration) {
        self.prediction
            .as_ref()
            .map_or((0, Duration::ZERO), DataStage::grid_preparations)
    }

    /// Write every row of the scans: `next` yields each integration with
    /// rows, as (scan, stored TIME), in MAIN order.
    pub(super) fn write_range(
        &mut self,
        writer: &mut impl BatchWriter,
        mut next: impl Iterator<Item = (usize, f64)>,
        range: std::ops::Range<usize>,
        batch_rows: usize,
    ) -> SimulatorResult<()> {
        let mut first_row = range.start;
        while first_row < range.end {
            let rows = batch_rows.min(range.end - first_row);
            let started = Instant::now();
            self.rows.compute_geometry(&mut next, rows)?;
            self.times.geometry += started.elapsed();
            let started = Instant::now();
            // The batch's buffers are taken in a span of their own, so a
            // counting heap can tell the writer's batches, however many its
            // pace leaves live, from what the stages hold (#1009).
            let mut batch = tracing::trace_span!("visibility_batch").in_scope(|| {
                let mut batch = writer.visibility_columns();
                batch
                    .data
                    .resize(rows * self.rows.samples, Complex32::new(0.0, 0.0));
                batch
            });
            self.times.zero += started.elapsed();
            let runs = self.rows.segments(rows);
            let first = first_row as u64;
            let started = Instant::now();
            if let Some(stage) = &mut self.prediction {
                stage.apply(
                    self.rows.team,
                    DataBatch {
                        rows: &self.rows.rows[..rows],
                        runs: &runs,
                        first_row: first,
                        flags: None,
                        stored: None,
                    },
                    &mut batch.data,
                    &self.rows.scales,
                    true,
                )?;
            }
            self.times.predict += started.elapsed();
            let started = Instant::now();
            let pending = self
                .prediction
                .as_ref()
                .map(|stage| stage.pending_noise(&runs));
            self.rows.fill(writer, &mut batch, (first, rows), pending)?;
            self.times.cells += started.elapsed();
            let started = Instant::now();
            writer.send(batch)?;
            self.times.send += started.elapsed();
            self.times.batches += 1;
            self.rows.carry(rows);
            first_row += rows;
        }
        Ok(())
    }
}

impl Rows<'_> {
    /// Compute the integrations the next `rows` rows reach beyond those
    /// carried.
    fn compute_geometry(
        &mut self,
        next: &mut impl Iterator<Item = (usize, f64)>,
        rows: usize,
    ) -> SimulatorResult<()> {
        self.integrations.clear();
        let mut covered = self.rows.len();
        while covered < rows {
            let (scan, time_s) = next
                .next()
                .ok_or_else(|| SimulatorError::raised("the scans have fewer rows than planned"))?;
            self.integrations.push(Integration {
                scan,
                time_s,
                first: covered,
            });
            covered += self.planned[scan].rows.baseline_count();
        }
        let carried = self.rows.len();
        self.rows.resize(covered, RowGeometry::default());
        let mut jobs = Vec::with_capacity(self.integrations.len());
        let mut rest = &mut self.rows[carried..];
        for integration in &self.integrations {
            let (rows, after) =
                rest.split_at_mut(self.planned[integration.scan].rows.baseline_count());
            jobs.push((*integration, rows));
            rest = after;
        }
        let (planned, geometry) = (self.planned, self.geometry);
        self.team.for_each_mut(&mut jobs, |_, (integration, rows)| {
            geometry.integration_rows(planned[integration.scan], integration.time_s, rows)
        })
    }

    /// Fill the batch's `rows` rows, the first of which is MAIN row
    /// `first_row`: the noise of DATA but for the scans `noised` already
    /// has, the per-row columns, and the scalar columns of the integrations
    /// computed for the batch.
    fn fill(
        &self,
        writer: &mut impl BatchWriter,
        batch: &mut VisibilityColumns,
        (first_row, rows): (u64, usize),
        pending: Option<PendingNoise<'_, '_>>,
    ) -> SimulatorResult<()> {
        let VisibilityColumns {
            data,
            flag_row,
            uvw,
            weight,
            sigma,
        } = batch;
        let noised = |scan| pending.as_ref().is_some_and(|pending| pending.noised(scan));
        let scales = if let Some(pending) = &pending {
            batch_scales(
                (pending.plan, self.noise, self.team),
                (&self.rows, pending.runs),
                &noised,
                &self.scales,
            )?
        } else {
            BatchScales::default()
        };
        let mut jobs = vec![BatchJob::Columns(ColumnsJob {
            writer,
            flag_row,
            uvw,
            weight,
            sigma,
        })];
        if let Some(pending) = &pending {
            jobs.extend(
                noise_jobs(
                    (pending.plan, self.noise, self.team),
                    &self
                        .receptors
                        .as_ref()
                        .expect("noise has DATA-stage receptors")
                        .value,
                    (&self.rows, pending.runs),
                    (first_row, data),
                    (0, self.samples, &scales),
                    &noised,
                )
                .into_iter()
                .map(BatchJob::Noise),
            );
        }
        let (scans, integrations, geometry) = (self.planned, &self.integrations, &self.rows);
        let (correlations, samples) = (self.correlations, self.samples);
        self.team.for_each_mut(&mut jobs, |_, job| match job {
            BatchJob::Columns(job) => job.run(&geometry[..rows], scans, integrations, geometry),
            BatchJob::Noise(job) => {
                job.run(correlations, samples);
                Ok(())
            }
        })
    }

    /// The batch's first `rows` rows as runs of one scan: (scan, first row,
    /// rows).
    fn segments(&self, rows: usize) -> Vec<(usize, usize, usize)> {
        let carried = self
            .integrations
            .first()
            .map_or(self.rows.len(), |integration| integration.first);
        let mut segments: Vec<(usize, usize, usize)> = Vec::new();
        let mut push = |scan: usize, start: usize, end: usize| {
            let end = end.min(rows);
            if start >= end {
                return;
            }
            match segments.last_mut() {
                Some((last, _, count)) if *last == scan => *count += end - start,
                _ => segments.push((scan, start, end - start)),
            }
        };
        push(self.carried_scan, 0, carried);
        for integration in &self.integrations {
            let end = integration.first + self.planned[integration.scan].rows.baseline_count();
            push(integration.scan, integration.first, end);
        }
        segments
    }

    /// Keep the rows after the batch's first `rows` for the next batch.
    fn carry(&mut self, rows: usize) {
        if let Some(last) = self.integrations.last() {
            self.carried_scan = last.scan;
        }
        self.rows.drain(..rows);
    }
}

/// A job of a batch's fill.
enum BatchJob<'a, W> {
    Columns(ColumnsJob<'a, W>),
    Noise(NoiseJob<'a>),
}

/// The batch's per-row columns and the scalar columns of its integrations.
struct ColumnsJob<'a, W> {
    writer: &'a mut W,
    flag_row: &'a mut Vec<bool>,
    uvw: &'a mut Vec<[f64; 3]>,
    weight: &'a mut Vec<f32>,
    sigma: &'a mut Vec<f32>,
}

impl<W: BatchWriter> ColumnsJob<'_, W> {
    /// Copy the columns of `rows`, the batch's, and push the scalar columns
    /// of `integrations`, whose rows are in `geometry`.
    fn run(
        &mut self,
        rows: &[RowGeometry],
        scans: &[PlannedScan<'_>],
        integrations: &[Integration],
        geometry: &[RowGeometry],
    ) -> SimulatorResult<()> {
        for row in rows {
            self.flag_row.push(row.flagged);
            self.uvw.push(row.uvw_m);
            self.weight.push(row.weight);
            self.sigma.push(row.sigma);
        }
        for integration in integrations {
            let scan = scans[integration.scan];
            let rows = &geometry[integration.first..integration.first + scan.rows.baseline_count()];
            self.writer.push_scalars(scan, integration.time_s, rows)?;
        }
        Ok(())
    }
}

/// The noise jobs of a batch whose first row is MAIN row `first_row`: its
/// `runs`, (scan, first row, rows) of `rows` covering it in order, split
/// into jobs of about [`NOISE_JOBS_PER_WORKER`] a worker of `team`, each
/// adding its scan's noise in `plan` to its rows of `data` (`samples` a
/// row), reading `context`, but for the scans `noised` already has. A scan
/// with gains or leakage has each of its corruptions applied in order
/// instead ([`Corruption`]), its windows' correlations having the
/// receptors `receptors` (`[polarization]`).
///
/// A `tsys-atm` application's σ comes from `scales`, the batch's antenna
/// scales ([`batch_scales`]).
pub(super) fn noise_jobs<'a>(
    (plan, context, team): (&'a DataPlan, NoiseContext<'a>, &WorkerTeam),
    receptors: &'a [Vec<[usize; 2]>],
    (rows, runs): (&'a [RowGeometry], &[(usize, usize, usize)]),
    (first_row, data): (u64, &'a mut [Complex32]),
    (first_channel, samples, scales): (usize, usize, &'a BatchScales),
    noised: &dyn Fn(usize) -> bool,
) -> Vec<NoiseJob<'a>> {
    let batch_rows: usize = runs.iter().map(|&(_, _, count)| count).sum();
    let job_rows = batch_rows
        .div_ceil(team.workers() * NOISE_JOBS_PER_WORKER)
        .max(MINIMUM_NOISE_JOB_ROWS);
    // As many jobs as there are, at most a run's plus one every
    // `MINIMUM_NOISE_JOB_ROWS` rows (the patch's admission).
    let mut jobs = Vec::with_capacity(
        runs.iter()
            .filter(|&&(scan, _, _)| {
                noised_here(plan, scan, context.scans[scan].spectral_window_id, noised)
            })
            .map(|&(_, _, count)| count.div_ceil(job_rows))
            .sum(),
    );
    let mut rest = data;
    let mut position = 0;
    for &(scan, start, count) in runs {
        let (_, tail) = std::mem::take(&mut rest).split_at_mut((start - position) * samples);
        rest = tail;
        position = start + count;
        let (segment, after) = std::mem::take(&mut rest).split_at_mut(count * samples);
        rest = after;
        if !noised_here(plan, scan, context.scans[scan].spectral_window_id, noised) {
            continue;
        }
        let noise = plan.noise_for_scan(scan);
        let window = context.window(scan);
        let corruption = plan
            .needs_corruption_steps(scan, context.scans[scan].spectral_window_id)
            .then(|| {
                let window = context.scans[scan].spectral_window_id;
                Corruption {
                    plan,
                    scan,
                    window,
                    receptors: &receptors[context.descriptions
                        [context.scans[scan].data_description_id]
                        .polarization],
                }
            });
        for (index, cells) in segment.chunks_mut(job_rows * samples).enumerate() {
            let start = start + index * job_rows;
            jobs.push(NoiseJob {
                scan,
                first_row: context.row_offset + first_row + start as u64,
                first_channel,
                cells,
                rows: &rows[start..],
                noise,
                window,
                receptors: &receptors
                    [context.descriptions[context.scans[scan].data_description_id].polarization],
                antennas: context.antennas,
                scales,
                corruption,
            });
        }
    }
    jobs
}

/// Whether a batch's noise jobs take scan `scan`: it has gains or leakage,
/// or noise in `plan` that `noised` does not already have.
fn noised_here(
    plan: &DataPlan,
    scan: usize,
    window: usize,
    noised: &dyn Fn(usize) -> bool,
) -> bool {
    plan.needs_corruption_steps(scan, window)
        || (!plan.noise_for_scan(scan).is_empty() && !noised(scan))
}

/// The antenna scales the `tsys-atm` noise of a batch's jobs reads
/// ([`noise_jobs`], with the same arguments): for each run they take, those
/// its rows need for each `tsys-atm` application of its scan, worked out
/// on `team` before the jobs run, in a table with the room `bound` admits
/// for the batch's rows. Empty when no run needs any.
///
/// # Errors
///
/// A worker's failure.
pub(super) fn batch_scales<'a>(
    (plan, context, team): (&'a DataPlan, NoiseContext<'_>, &WorkerTeam),
    (rows, runs): (&[RowGeometry], &[(usize, usize, usize)]),
    noised: &dyn Fn(usize) -> bool,
    bound: &NoiseScales,
) -> SimulatorResult<BatchScales> {
    let batch_rows = runs.iter().map(|&(_, _, count)| count).sum();
    let mut scales = BatchScalesBuilder::with_capacity(bound.entries(batch_rows));
    for &(scan, start, count) in runs {
        if !noised_here(plan, scan, context.scans[scan].spectral_window_id, noised) {
            continue;
        }
        let window = context.window(scan);
        let window_id = context.scans[scan].spectral_window_id;
        let add_noise_scales =
            |applications: &'a [NoiseApplication], scales: &mut BatchScalesBuilder<'a>| {
                for application in applications {
                    let rows = rows[start..start + count]
                        .iter()
                        .map(|row| row.noise(context.antennas));
                    application.add_scales(&window, rows, scales);
                }
            };
        if plan.needs_corruption_steps(scan, context.scans[scan].spectral_window_id) {
            for (noise, jones) in plan.corruptions_for_window(scan, window_id) {
                add_noise_scales(noise, &mut scales);
                for term in jones {
                    let rows = rows[start..start + count]
                        .iter()
                        .map(|row| (row.time_s, row.antenna1, row.antenna2));
                    scales.add_phase_rows((term, window_id), rows);
                }
            }
        } else {
            add_noise_scales(plan.noise_for_scan(scan), &mut scales);
        }
    }
    if scales.is_empty() {
        return Ok(BatchScales::default());
    }
    scales.build(team.workers() * NOISE_JOBS_PER_WORKER, |jobs| {
        team.for_each_mut(jobs, |_, job| {
            job.run();
            Ok::<_, SimulatorError>(())
        })
    })
}

/// One noise job: consecutive rows of one scan.
pub(super) struct NoiseJob<'a> {
    scan: usize,
    /// The MAIN row of the first cell.
    first_row: u64,
    /// The first channel index stored in `cells`.
    first_channel: usize,
    cells: &'a mut [Complex32],
    /// The geometry of the rows, from the first.
    rows: &'a [RowGeometry],
    noise: &'a [NoiseApplication],
    /// What the scan's spectral window gives the noise.
    window: WindowNoise,
    receptors: &'a [[usize; 2]],
    /// The antennas, whose dishes the Tsys modes' σ takes.
    antennas: &'a [Antenna],
    /// The batch's `tsys-atm` antenna scales.
    scales: &'a BatchScales,
    /// With gains or leakage, the scan's corruptions, applied in order in
    /// place of `noise`.
    corruption: Option<Corruption<'a>>,
}

/// The corruptions of a scan with gains or leakage: each corrupts DATA by
/// its antenna-based terms and then adds its noise (`session::plan`).
#[derive(Clone, Copy)]
pub(super) struct Corruption<'a> {
    plan: &'a DataPlan,
    scan: usize,
    window: usize,
    /// Each correlation's receptors.
    receptors: &'a [[usize; 2]],
}

impl NoiseJob<'_> {
    /// Add the noise to every cell of `samples` samples of `correlations`
    /// correlations, or apply the scan's corruptions in order: each one's
    /// antenna-based terms, then its noise.
    pub(super) fn run(&mut self, correlations: usize, samples: usize) {
        let Some(corruption) = self.corruption else {
            let noise = self.noise;
            self.add_noise(noise, correlations, samples);
            return;
        };
        for (noise, jones) in corruption
            .plan
            .corruptions_for_window(corruption.scan, corruption.window)
        {
            for term in jones {
                for (cell, row) in self.cells.chunks_exact_mut(samples).zip(self.rows) {
                    term.apply_channels(
                        (corruption.window, row.time_s, corruption.scan),
                        (row.antenna1, row.antenna2),
                        (corruption.receptors, self.scales),
                        self.first_channel,
                        cell,
                    );
                }
            }
            self.add_noise(noise, correlations, samples);
        }
    }

    /// Add `noise` to every cell. Each application is prepared for the
    /// scan's window once, then added to every row; every sample still gets
    /// the applications in their order.
    fn add_noise(&mut self, noise: &[NoiseApplication], correlations: usize, samples: usize) {
        let mut scratch = NoiseScratch::new(self.scales);
        let mut additive = if noise
            .iter()
            .any(|application| !application.baseline.is_empty())
        {
            vec![Complex32::new(0., 0.); samples]
        } else {
            Vec::new()
        };
        for application in noise {
            let fixed = application.fixed();
            let scale = application.fixed_scale(&self.window);
            let drawn = fixed
                .is_none()
                .then(|| application.for_window(&self.window));
            for (offset, (cell, row)) in self
                .cells
                .chunks_exact_mut(samples)
                .zip(self.rows)
                .enumerate()
            {
                let corrected = !application.baseline.is_empty();
                let output = if corrected {
                    additive.fill(Complex32::new(0., 0.));
                    &mut additive[..]
                } else {
                    &mut *cell
                };
                let query = (self.window.spectral_window_id, row.time_s, self.scan);
                let antennas = (row.antenna1, row.antenna2);
                if let Some(fixed) = fixed {
                    if let Some(scale) = &scale {
                        let sigma = scale.fixed_sigma(&row.noise(self.antennas), &mut scratch);
                        fixed.add_scaled_to_cell_channels(
                            query,
                            antennas,
                            self.receptors,
                            self.first_channel,
                            output,
                            |channel| sigma.at(channel),
                        );
                    } else {
                        fixed.add_to_cell_channels(
                            query,
                            antennas,
                            self.receptors,
                            self.first_channel,
                            output,
                        );
                    }
                } else {
                    drawn.as_ref().expect("drawn noise").add_to_row_channels(
                        (self.first_row + offset as u64, &row.noise(self.antennas)),
                        (row.antenna1 == row.antenna2, correlations),
                        self.first_channel,
                        output,
                        &mut scratch,
                    );
                }
                for baseline in &application.baseline {
                    baseline.multiply_cell_channels(
                        query,
                        antennas,
                        self.receptors,
                        self.first_channel,
                        output,
                    );
                }
                if corrected {
                    for (value, noise) in cell.iter_mut().zip(additive.iter()) {
                        *value += noise;
                    }
                }
            }
        }
    }
}
