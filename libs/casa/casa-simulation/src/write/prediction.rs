// SPDX-License-Identifier: LGPL-3.0-or-later
//! The prediction stage of `close`: the model DATA of each write batch's
//! rows, degridded by the imaging runtime's block predictor on the worker
//! team.
//!
//! A scan's rows are predicted from every `predict` step covering it, their
//! predictions summed (one [`PredictionDomain`] per step, as CASA's mappers
//! sum their degrids), each row reprojected to each step's tangent point by
//! [`GridFtProjection`] as CASA's FTMachine does (`MosaicFTNew`'s
//! `girarUVW`, the others' `rotateUVW`), and through the mosaic machine
//! pointed by its kernels' phase ramp. Scans with the same steps, field and
//! phase centre share a segment, and one predictor serves a segment; it
//! is rebuilt when the batches reach a scan of another segment, after the
//! segment's per-field grids are found or prepared ([`super::grids`]). A
//! run of a segment's rows is predicted in blocks, straight into the
//! batch's DATA, which a scan no step covers leaves zero: a block is the
//! whole write batch when the budget allows, else about
//! [`SMALL_BLOCK_BYTES`] of native rows.
//!
//! On Metal the stage also corrupts the rows it predicts: the device adds
//! their scans' noise to the model in its memory, with the draws of
//! `casa_numerics::cell_noise`, before the model is copied into DATA, so
//! the host makes no pass of its own over those cells (#855). A patch after
//! `openfromms` adds the DATA on disk after the prediction, and the host
//! adds that noise after it ([`device_noise`]).
//!
//! The rows are as `observe` writes them: the row flag is FLAG_ROW, every
//! sample is unflagged with unit weight, and an autocorrelation predicts the
//! model's zero spacing (`GridFT`'s `usezero`). On the CPU a row's
//! prediction depends only on the row and the steps, not on the workers,
//! the blocks or the batches.

use std::collections::HashMap;
use std::time::Duration;

use casa_core::Complex32;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_imaging_model::GridFtProjection;
use casa_imaging_operator::{PlaneRange, RowContext, RowSpectrum};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockPredictor, BlockShape, DeviceNoise, DomainModel, DomainProjection,
    MetalNoiseRow, MetalNoiseTerm, NativeBlock, NativeRowHeader, PredictionDomain, RowAddress,
    WorkerTeam,
};
use casa_numerics::cell_noise::metal_draws_exactly;

use super::geometry::RowGeometry;
use super::grids::{FieldGridCache, GridKey};
use crate::corrupt::NoiseApplication;
use crate::predict::FtMachine;
use crate::session::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::Scan;
use crate::session::plan::DataPhase as DataPlan;
use crate::session::prediction::{FieldGrids, Prediction};

/// The noise of scan `scan` in `plan` that a stage predicting the scan may
/// add on the device ([`PredictionStage::predict`]): all of it, but none
/// when `from_disk`, the DATA on disk being added after the prediction (a
/// patch after `openfromms`), whose noise the host adds after it (#886
/// review), or when gains or leakage corrupt the scan, whose noise follows
/// them (`session::plan`).
///
/// Noise added before a value that is then cancelled keeps only the
/// precision of the sum: beside visibilities of 2²³ σ and more it is
/// rounded to steps of σ, or lost. The DATA on disk may hold such a value.
/// The component lists' and total power's visibilities, which the host
/// adds after the device's noise, are a sky model's, far below that:
/// adding them after the noise rounds each sample once, independently, and
/// the device's noise saves the host's pass (#886 follow-up: 0.34 s of a
/// 2.1 s Metal `close`).
pub(super) fn device_noise(
    plan: &DataPlan,
    scan: usize,
    window: usize,
    from_disk: bool,
) -> &[NoiseApplication] {
    if from_disk
        || plan.needs_corruption_steps(scan, window)
        || plan
            .noise_for_scan(scan)
            .iter()
            .any(|noise| noise.fixed().is_some())
    {
        &[]
    } else {
        plan.noise_for_scan(scan)
    }
}

/// Bytes of the native rows of one prediction block, about, when the budget
/// cannot hold a whole write batch's ([`super::resources`]). A block ends
/// with the device's work drained and its predictions copied out, so on
/// Metal a batch predicted as one block ran 1.5× faster than in blocks of
/// this size (#855: 1,092-row batches of 4,096 channels, about 120 rows a
/// small block).
const SMALL_BLOCK_BYTES: u64 = 16 << 20;

/// The Metal backend's stage-timing target: with it enabled at `INFO`, each
/// Metal predictor logs its dispatches, the host's preparation and the
/// device's time when it drops.
const METAL_STAGE_TIMING: &str = "casa_imaging::metal_stage_timing";

/// The scans with the same predict steps, field and phase centre: the
/// steps whose domains a predictor sums (indices of the stage's
/// predictions), the field, each row's rotation to each domain's tangent
/// point, and the pointing offset each domain's kernels ramp by.
struct Segment {
    /// Representative scan for comparing every fused prediction's epoch.
    source_scan: usize,
    steps: Vec<usize>,
    step_planes: Vec<PlaneRange>,
    field: usize,
    projections: Vec<FrameProjection>,
    timed_grids: bool,
}

/// Geometry cached at CASA's visibility-buffer epoch for a timed mosaic,
/// or at the current integration for other image machines.
struct FrameProjection {
    rotation: GridFtProjection,
    pointing_offset: Option<[f64; 2]>,
    frame_key: Option<(f64, usize)>,
}

impl FrameProjection {
    fn refresh(
        &mut self,
        prediction: &Prediction,
        scan: &Scan,
        row: u64,
        time: f64,
        antenna: usize,
        antennas: &[crate::session::array::Antenna],
    ) -> SimulatorResult<()> {
        let key = if prediction.has_timed_mosaic() {
            prediction.mosaic_buffer_frame(scan, row, time, antenna)?
        } else {
            (time, 0)
        };
        if self.frame_key == Some(key) {
            return Ok(());
        }
        let (epoch, antenna) = key;
        if prediction.has_timed_mosaic() {
            self.pointing_offset =
                prediction.mosaic_pointing_at(scan, epoch, antennas[antenna].position_itrf_m)?;
        }
        if prediction.tangent.refer() != DirectionRef::J2000 {
            let phase = prediction.phase_centre(scan);
            let source = MDirection::from_angles(phase[0], phase[1], DirectionRef::J2000);
            let initial = prediction.frame(scan)?;
            let current = initial
                .clone()
                .with_epoch(casa_core::measures::MEpoch::from_mjd(
                    epoch / 86400.,
                    casa_core::measures::EpochRef::UTC,
                ));
            self.rotation
                .recalculate_with_frame(&source, &prediction.tangent, &initial, &current)
                .map_err(|error| {
                    SimulatorError::raised(format!("simulator image-frame rotation: {error}"))
                })?;
        }
        self.frame_key = Some(key);
        Ok(())
    }
}

/// The segment of `scan`, which the predict steps `steps` of `predictions`
/// cover.
///
/// # Errors
///
/// A step without grids for the scan's field, which `predict` prepares, or
/// holds the model to prepare, for every field it covers.
fn segment_of(
    predictions: &[&Prediction],
    steps: std::ops::Range<usize>,
    scan: &Scan,
    scan_index: usize,
    correlations: &[i32],
    window_frequencies: &[f64],
) -> SimulatorResult<Segment> {
    // Header predicates can reject every row of a chunk without excluding
    // its field/window. Those steps have neither science nor a captured
    // frame there; omit their domains instead of inventing an epoch.
    // Banded steps that map no channel of this window's slice also have
    // no domain in this band pass.
    let mut selected_steps = Vec::with_capacity(steps.len());
    let mut step_planes = Vec::with_capacity(steps.len());
    for step in steps {
        if predictions[step].has_selected_chunk(scan)
            && predictions[step].matches_correlations(correlations)
            && let Some(planes) = predictions[step].plane_range_for_frequencies(window_frequencies)
        {
            selected_steps.push(step);
            step_planes.push(planes);
        }
    }
    let steps = selected_steps;
    let mut projections = Vec::with_capacity(steps.len());
    for &step in &steps {
        let prediction = predictions[step];
        if prediction.grids_for(prediction.grid_id(scan)).is_none() {
            return Err(SimulatorError::raised(format!(
                "predict prepared no grids for field {}",
                scan.field_id
            )));
        }
        // `MosaicFT` reprojects through `girarUVW`, the others through
        // `rotateUVW`.
        let phase = prediction.phase_centre(scan);
        let source = MDirection::from_angles(phase[0], phase[1], DirectionRef::J2000);
        let frame = prediction.frame(scan)?;
        let projection = match prediction.model.machine() {
            FtMachine::Mosaic => GridFtProjection::mosaic_between_directions_with_frame(
                &source,
                &prediction.tangent,
                &frame,
            ),
            FtMachine::Grid(_)
            | FtMachine::GridBox(_)
            | FtMachine::Both(_)
            | FtMachine::WProject(_) => GridFtProjection::between_directions_with_frame(
                &source,
                &prediction.tangent,
                &frame,
            ),
        }
        .map_err(|error| {
            SimulatorError::raised(format!("simulator image-frame projection: {error}"))
        })?;
        projections.push(FrameProjection {
            rotation: projection,
            pointing_offset: Some(prediction.pointing_offset_rad(scan.pointing_rad)),
            frame_key: None,
        });
    }
    Ok(Segment {
        timed_grids: steps
            .iter()
            .any(|&step| predictions[step].has_timed_grids()),
        source_scan: scan_index,
        steps,
        step_planes,
        field: scan.field_id,
        projections,
    })
}

impl Segment {
    fn matches(
        &self,
        predictions: &[&Prediction],
        scans: &[Scan],
        scan: &Scan,
        steps: std::ops::Range<usize>,
        correlations: &[i32],
        window_frequencies: &[f64],
    ) -> bool {
        let original = &scans[self.source_scan];
        self.field == scan.field_id
            && self
                .steps
                .iter()
                .copied()
                .zip(self.step_planes.iter().copied())
                .eq(steps.clone().filter_map(|step| {
                    (predictions[step].has_selected_chunk(scan)
                        && predictions[step].matches_correlations(correlations))
                    .then(|| {
                        predictions[step]
                            .plane_range_for_frequencies(window_frequencies)
                            .map(|planes| (step, planes))
                    })
                    .flatten()
                }))
            && original.pointing_rad.map(f64::to_bits) == scan.pointing_rad.map(f64::to_bits)
            && self.steps.iter().copied().all(|step| {
                predictions[step].grid_id(original) == predictions[step].grid_id(scan)
                    && predictions[step].phase_centre(original).map(f64::to_bits)
                        == predictions[step].phase_centre(scan).map(f64::to_bits)
            })
    }
}

/// The prediction stage's state across batches.
pub(super) struct PredictionStage<'s> {
    scans: &'s [Scan],
    antennas: &'s [crate::session::array::Antenna],
    backend: BackendChoice,
    correlations: usize,
    channels: usize,
    channel_range: std::ops::Range<usize>,
    /// The plan's predict steps, in order.
    predictions: Vec<&'s Prediction>,
    segments: Vec<Segment>,
    /// Each scan's segment; `None` for a scan no step covers.
    scan_segments: Vec<Option<usize>>,
    scan_offset: usize,
    /// Each spectral window's selected channel frequencies.
    frequencies: Vec<Vec<f64>>,
    /// Each antenna's dish class, which keys the mosaic machine's kernels
    /// (the other machines ignore it); empty without a mosaic step.
    antenna_types: Vec<u8>,
    /// Bytes of the model grids `predict` prepared, which a device copies.
    prepared_bytes: u64,
    /// The per-field grids `close` prepares, and the keys of the segment
    /// being selected, which it keeps.
    grids: FieldGridCache,
    keep: Vec<GridKey>,
    /// Rows of a block, once started.
    block_rows: usize,
    workers: usize,
    block: NativeBlock,
    /// Time spent filling blocks of native rows.
    fill_time: std::time::Duration,
    /// A run's noise terms and its block's rows, as the device reads them
    /// when the stage [`Self::noises_on_device`]; allocated on Metal only
    /// ([`Self::start`]).
    noise_terms: Vec<MetalNoiseTerm>,
    noise_rows: Vec<MetalNoiseRow>,
    noise_row_offset: u64,
    /// The most noise applications of one scan: the terms the device holds
    /// at most.
    most_terms: usize,
    projections: Vec<DomainProjection>,
    /// The predictor of the segment last predicted.
    predictor: Option<(usize, BlockPredictor<'s, casa_imaging::DefaultDeviceDriver>)>,
    channel_indices: Vec<u32>,
    correlation_indices: Vec<u32>,
}

impl<'s> PredictionStage<'s> {
    /// The stage for `session`'s predict steps on cells of `(correlations,
    /// channel_range.len())`, on the selected `backend`; `None` when no step predicts.
    ///
    /// # Errors
    ///
    /// A covered scan's field without grids, which `predict` prepares, or
    /// holds the model to prepare, for every field it covers.
    pub(super) fn new_band(
        session: &'s Simulator,
        correlations: usize,
        channel_range: std::ops::Range<usize>,
        backend: BackendChoice,
        plan: &'s DataPlan,
        scan_scope: std::ops::Range<usize>,
    ) -> SimulatorResult<Option<Self>> {
        let predictions: Vec<&'s Prediction> = plan
            .predictions()
            .map(|(prediction, _)| prediction)
            .collect();
        if predictions.is_empty() {
            return Ok(None);
        }
        let channels = channel_range.len();
        let frequencies: Vec<Vec<f64>> = session
            .spectral_windows()
            .iter()
            .map(|window| {
                let all = window.channel_frequencies_hz();
                if channel_range.end <= all.len() {
                    all[channel_range.clone()].to_vec()
                } else {
                    Vec::new()
                }
            })
            .collect();
        let mut keys = HashMap::new();
        let mut segments: Vec<Segment> = Vec::new();
        let mut scan_segments = Vec::with_capacity(scan_scope.len());
        // Each per-field set's visits, by their first scans: a visit is a
        // run of scans of one segment.
        let mut visits: HashMap<GridKey, Vec<usize>> = HashMap::new();
        let mut prepared_scans = 0usize;
        for (relative, scan) in session.scans()[scan_scope.clone()].iter().enumerate() {
            let index = scan_scope.start + relative;
            prepared_scans += 1;
            if scan.row_count() == 0 || !plan.selection.contains_scan(scan) {
                scan_segments.push(None);
                continue;
            }
            let steps = plan.predictions_for_scan(index);
            if steps.is_empty() {
                scan_segments.push(None);
                continue;
            }
            // Rows are phased on their field (#884); the mosaic machine's
            // kernels ramp to where the antennas point.
            let phase_centre = predictions[steps.start].phase_centre(scan);
            let window_freqs = &frequencies[scan.spectral_window_id];
            let key = (
                steps,
                scan.field_id,
                scan.spectral_window_id,
                [phase_centre, scan.pointing_rad].map(|direction| direction.map(f64::to_bits)),
            );
            // The first centre is a cheap lookup key. A later fused image
            // can carry a different epoch after append, so compare them all.
            let cached = keys.get(&key).copied().and_then(|candidate: usize| {
                if segments[candidate].matches(
                    &predictions,
                    session.scans(),
                    scan,
                    key.0.clone(),
                    session.correlations_for_scan(scan),
                    window_freqs,
                ) {
                    Some(candidate)
                } else {
                    segments.iter().position(|segment| {
                        segment.matches(
                            &predictions,
                            session.scans(),
                            scan,
                            key.0.clone(),
                            session.correlations_for_scan(scan),
                            window_freqs,
                        )
                    })
                }
            });
            let segment = match cached {
                Some(segment) => segment,
                None => {
                    segments.push(segment_of(
                        &predictions,
                        key.0.clone(),
                        scan,
                        index,
                        session.correlations_for_scan(scan),
                        window_freqs,
                    )?);
                    keys.insert(key, segments.len() - 1);
                    segments.len() - 1
                }
            };
            if segments[segment].steps.is_empty() {
                scan_segments.push(None);
                continue;
            }
            if scan_segments.last() != Some(&Some(segment)) {
                let Segment {
                    steps, step_planes, ..
                } = &segments[segment];
                for (&step, &planes) in steps.iter().zip(step_planes) {
                    let grid_id = predictions[step].grid_id(scan);
                    if matches!(
                        predictions[step].grids_for(grid_id),
                        Some(FieldGrids::PerField)
                    ) {
                        visits
                            .entry(GridKey::new(step, grid_id, planes))
                            .or_default()
                            .push(index);
                    }
                }
            }
            scan_segments.push(Some(segment));
        }
        if !scan_segments.iter().any(Option::is_some) {
            return Ok(None);
        }
        tracing::trace!(
            simulation_prepared_scans = prepared_scans as u64,
            "prepared simulator prediction scans"
        );
        // An opened MeasurementSet may have a segment a row, gathered with
        // room to spare.
        segments.shrink_to_fit();
        let prepared_bytes = predictions
            .iter()
            .map(|prediction| prediction.prepared_bytes())
            .sum();
        // A device copies each per-field set it predicts from.
        let copies = match backend {
            BackendChoice::Cpu => 1,
            BackendChoice::Metal => 2,
        };
        let costs = predictions
            .iter()
            .map(|prediction| {
                if prediction.per_field() {
                    copies * prediction.single_plane_bytes()
                } else {
                    0
                }
            })
            .collect();
        let grids = FieldGridCache::new(costs, visits.into_iter().collect());
        let largest_segment = segments
            .iter()
            .map(|segment| segment.steps.len())
            .max()
            .unwrap_or(0);
        // A mosaic step classes the antennas of its time in first-seen
        // order, so a later step's classes extend an earlier one's.
        let antenna_types = predictions
            .iter()
            .map(|prediction| prediction.antenna_types())
            .max_by_key(|types| types.len())
            .unwrap_or_default()
            .to_vec();
        let most_terms = scan_scope
            .clone()
            .map(|scan| plan.noise_for_scan(scan).len())
            .max()
            .unwrap_or(0);
        Ok(Some(Self {
            scans: session.scans(),
            antennas: session.antennas(),
            backend,
            correlations,
            channels,
            channel_range,
            predictions,
            segments,
            scan_segments,
            scan_offset: scan_scope.start,
            frequencies,
            antenna_types,
            prepared_bytes,
            grids,
            keep: Vec::with_capacity(largest_segment),
            block_rows: 0,
            workers: 0,
            block: NativeBlock::default(),
            fill_time: std::time::Duration::ZERO,
            noise_terms: Vec::new(),
            noise_rows: Vec::new(),
            noise_row_offset: session.noise_row_offset(),
            most_terms,
            projections: Vec::new(),
            predictor: None,
            channel_indices: (0..channels as u32).collect(),
            correlation_indices: (0..correlations as u32).collect(),
        }))
    }

    /// The backend the stage predicts on.
    pub(super) fn backend(&self) -> BackendChoice {
        self.backend
    }

    /// Time spent filling blocks of native rows, which the producer does
    /// alone before the team predicts them.
    pub(super) fn fill_time(&self) -> std::time::Duration {
        self.fill_time
    }

    /// Per-field sets of grids prepared so far, and the time preparing
    /// them took, part of the prediction's.
    pub(super) fn grid_preparations(&self) -> (usize, Duration) {
        self.grids.preparations()
    }

    /// Whether a step predicts scan `scan`'s rows.
    pub(super) fn predicts(&self, scan: usize) -> bool {
        self.segment_for_scan(scan).is_some()
    }

    fn segment_for_scan(&self, scan: usize) -> Option<usize> {
        self.scan_segments
            .get(scan.checked_sub(self.scan_offset)?)
            .copied()
            .flatten()
    }

    /// The most domains a segment sums.
    fn largest_domains(&self) -> usize {
        self.segments
            .iter()
            .map(|segment| segment.steps.len())
            .max()
            .unwrap_or(0)
    }

    /// Bytes of the per-field grids the segment that needs most holds at
    /// once: the least the cache is admitted with.
    pub(super) fn minimum_grid_bytes(&self) -> u64 {
        self.segments
            .iter()
            .map(|segment| {
                segment
                    .steps
                    .iter()
                    .zip(&segment.step_planes)
                    .map(|(&step, &planes)| {
                        self.grids.cost(GridKey::new(step, segment.field, planes))
                    })
                    .sum::<u64>()
            })
            .max()
            .unwrap_or(0)
    }

    /// Bytes of the per-field grids `close` may hold beyond the least it is
    /// admitted with ([`Self::bytes`]): enough to prepare each set once.
    /// `close` admits as much of them as its budget leaves free, after its
    /// workers ([`Self::start`]).
    pub(super) fn extra_grid_bytes(&self) -> u64 {
        self.grids
            .all_bytes()
            .saturating_sub(self.minimum_grid_bytes())
    }

    /// Bytes preparing a per-field set holds beside it with `workers`
    /// workers, for the step and band plane count that needs most; one set
    /// is prepared at a time.
    fn preparation_bytes(&self, workers: usize) -> u64 {
        self.segments
            .iter()
            .flat_map(|segment| {
                segment
                    .steps
                    .iter()
                    .zip(&segment.step_planes)
                    .map(|(&step, &planes)| {
                        self.predictions[step].preparation_bytes_for(planes.len(), workers)
                    })
            })
            .max()
            .unwrap_or(0)
    }

    /// The block of `rows` rows projected on `domains` domains.
    fn block_shape(&self, rows: usize, domains: usize) -> BlockShape {
        BlockShape {
            rows,
            spectrum: RowSpectrum::evenly_spaced(self.channels),
            correlations: self.correlations,
            domains,
        }
    }

    /// Rows of a small block for write batches of `batch_rows` rows: as
    /// many as [`SMALL_BLOCK_BYTES`] holds of native rows with all their
    /// samples, at most a batch and at least one. The block itself shares
    /// its rows' samples ([`NativeBlock::reset_shared`]), but what the
    /// predictor holds per row (its model cells and their output) is of
    /// that size.
    pub(super) fn small_block_rows(&self, batch_rows: usize) -> usize {
        let row = self.block_shape(1, self.largest_domains()).bytes().max(1);
        usize::try_from(SMALL_BLOCK_BYTES / row)
            .unwrap_or(usize::MAX)
            .clamp(1, batch_rows.max(1))
    }

    /// Bytes the stage holds while `close` predicts blocks of `rows` rows
    /// with `workers` workers: the predictor of the segment that needs most
    /// ([`BlockPredictor::bytes_for`]), one block of native rows sharing
    /// their samples ([`BlockShape::shared_bytes`]) and each row's
    /// projections; the per-field grids of the segment that needs most,
    /// and a set's preparation ([`Self::extra_grid_bytes`] are admitted
    /// apart); on Metal the device copy of every model grid `predict`
    /// prepared
    /// ([`casa_imaging_operator::PreparedModelGrids::device_copy`]) and a
    /// block's noise rows and the most noise terms of a scan, here and in
    /// the predictor ([`BlockPredictor::noise_bytes`]); and what it keeps
    /// across blocks ([`Self::state_bytes`]).
    pub(super) fn bytes(&self, rows: usize, workers: usize) -> u64 {
        let device = Some(casa_imaging::default_device_driver() as _);
        let predictor = self
            .segments
            .iter()
            .map(|segment| {
                BlockPredictor::bytes_for(
                    segment.steps.iter().map(|&step| {
                        let model = &self.predictions[step].model;
                        (&model.operator, &model.resampler)
                    }),
                    self.backend,
                    self.block_shape(rows, segment.steps.len()),
                    workers,
                    device,
                )
            })
            .max()
            .unwrap_or(0);
        let grids = self.minimum_grid_bytes() + self.preparation_bytes(workers);
        let domains = self.largest_domains();
        let shape = self.block_shape(rows, domains);
        let projections = (domains * size_of::<DomainProjection>()) as u64;
        let terms = self.most_terms;
        let device = match self.backend {
            BackendChoice::Cpu => 0,
            BackendChoice::Metal => {
                // The noise's rows and terms here, and the predictor's copy.
                let noise = rows * size_of::<MetalNoiseRow>() + terms * size_of::<MetalNoiseTerm>();
                self.prepared_bytes
                    + noise as u64
                    + BlockPredictor::noise_bytes(self.backend, shape, terms, device)
            }
        };
        predictor + shape.shared_bytes() + projections + grids + device + self.state_bytes()
    }

    /// Bytes the stage keeps across blocks: the predict steps, each scan's
    /// segment, of which an opened MeasurementSet may have one a row (#886
    /// review), each segment's steps, the windows' channel frequencies, the
    /// antennas' dish classes, the per-field grids' bookkeeping and a
    /// selection's domains and keys, each as allocated.
    fn state_bytes(&self) -> u64 {
        let segments: usize = self
            .segments
            .iter()
            .map(|segment| {
                segment.steps.capacity() * size_of::<usize>()
                    + segment.step_planes.capacity() * size_of::<PlaneRange>()
                    + segment.projections.capacity() * size_of::<FrameProjection>()
            })
            .sum();
        let frequencies: usize = self
            .frequencies
            .iter()
            .map(|window| window.capacity() * size_of::<f64>())
            .sum();
        let selection =
            self.largest_domains() * (size_of::<PredictionDomain<'_>>() + size_of::<GridKey>());
        (self.predictions.capacity() * size_of::<&Prediction>()
            + self.scan_segments.capacity() * size_of::<Option<usize>>()
            + self.segments.capacity() * size_of::<Segment>()
            + segments
            + self.frequencies.capacity() * size_of::<Vec<f64>>()
            + frequencies
            + self.antenna_types.capacity()
            + selection) as u64
            + self.grids.state_bytes()
    }

    /// Allocate the block of `rows` rows, predicted with `workers` workers,
    /// as [`Self::bytes`] charged it, and give the per-field grids
    /// `grid_bytes`, at least the [`Self::bytes`] charged them and at most
    /// [`Self::extra_grid_bytes`] more.
    pub(super) fn start(&mut self, rows: usize, workers: usize, grid_bytes: u64) {
        self.grids.set_capacity(grid_bytes);
        self.block_rows = rows.max(1);
        self.workers = workers.max(1);
        let domains = self.largest_domains();
        self.block = NativeBlock::shared_with_capacity(self.block_shape(self.block_rows, domains));
        self.projections = Vec::with_capacity(domains);
        if self.backend == BackendChoice::Metal {
            self.noise_rows = Vec::with_capacity(self.block_rows);
            self.noise_terms = Vec::with_capacity(self.most_terms);
        }
    }

    /// Whether the stage adds `noise`, a predicted run's, itself, on the
    /// device, as it predicts the run ([`Self::predict`]). That happens on
    /// Metal, where the model is formed in device memory, when every term
    /// has one σ for every row (`simplenoise`) and draws there exactly as on
    /// the host ([`casa_numerics::cell_noise::metal_draws_exactly`]);
    /// otherwise the host adds it after. A Tsys term, whose σ varies by row
    /// (and for `tsys-atm` by channel), is the host's: the device's terms
    /// hold one σ each.
    pub(super) fn noises_on_device(&self, noise: &[NoiseApplication]) -> bool {
        self.channel_range.start == 0
            && self.backend == BackendChoice::Metal
            && noise.iter().all(|application| {
                application
                    .uniform()
                    .is_some_and(|noise| metal_draws_exactly(noise.sigma()))
            })
    }

    /// Whether the stage added `noise`, the [`device_noise`] it was given
    /// for a run of scan `scan`, as it predicted the run: the host then
    /// adds none.
    pub(super) fn noised(&self, scan: usize, noise: &[NoiseApplication]) -> bool {
        !noise.is_empty() && self.predicts(scan) && self.noises_on_device(noise)
    }

    /// Predict each run of `runs`, (scan, first row, rows) of `rows`, into
    /// `data` (`correlations × channels` samples a row, the rows of `rows`
    /// from the first); the batch's first row is MAIN row `first_row`. Runs
    /// of scans no step covers are left as they are. When the stage
    /// [`Self::noises_on_device`], a predicted run also gets its scan's
    /// [`device_noise`], `noise(scan)`, on the device before it is copied
    /// out.
    pub(super) fn predict<'n>(
        &mut self,
        team: &WorkerTeam,
        (scans, rows): (&[Scan], &[RowGeometry]),
        runs: &[(usize, usize, usize)],
        first_row: u64,
        data: &mut [Complex32],
        noise: impl Fn(usize) -> &'n [NoiseApplication],
    ) -> SimulatorResult<()> {
        let samples = self.correlations * self.channels;
        let mut run_index = 0;
        while run_index < runs.len() {
            let (scan_index, start, mut count) = runs[run_index];
            run_index += 1;
            let Some(segment) = self.segment_for_scan(scan_index) else {
                continue;
            };
            self.fill_noise_terms(noise(scan_index));
            // Coalesce contiguous runs that share the same static segment,
            // spectral window, data description, and device noise terms so
            // single-pointing schedules with one Scan per integration do not
            // dispatch tiny per-integration GPU/CPU blocks.
            let scan = &scans[scan_index];
            if self.can_coalesce_segment(segment) {
                while run_index < runs.len() {
                    let (next_scan_index, next_start, next_count) = runs[run_index];
                    let next_scan = &scans[next_scan_index];
                    if next_start != start + count
                        || self.segment_for_scan(next_scan_index) != Some(segment)
                        || next_scan.spectral_window_id != scan.spectral_window_id
                        || next_scan.data_description_id != scan.data_description_id
                        || !self.noise_terms_match(noise(next_scan_index))
                    {
                        break;
                    }
                    count += next_count;
                    run_index += 1;
                }
            }
            let end = start + count;
            let mut block_start = start;
            while block_start < end {
                self.select(segment, scan_index, rows[block_start].time_s, team)?;
                let block_end = self.grid_block_end(
                    segment,
                    scan,
                    rows,
                    block_start,
                    (block_start + self.block_rows).min(end),
                );
                let started = std::time::Instant::now();
                self.fill_block(
                    segment,
                    scan,
                    &rows[block_start..block_end],
                    self.noise_row_offset + first_row + block_start as u64,
                )?;
                self.fill_time += started.elapsed();
                let Some((_, predictor)) = &mut self.predictor else {
                    unreachable!("selected above");
                };
                let out = &mut data[block_start * samples..block_end * samples];
                let predicted = if self.noise_terms.is_empty() {
                    predictor.predict_into(&self.block, team, out)
                } else {
                    self.noise_rows.clear();
                    self.noise_rows.extend(
                        rows[block_start..block_end]
                            .iter()
                            .zip(self.noise_row_offset + first_row + block_start as u64..)
                            .map(|(row, number)| MetalNoiseRow {
                                row: [number as u32, (number >> 32) as u32],
                                autocorrelation: u32::from(row.antenna1 == row.antenna2),
                            }),
                    );
                    let noise = DeviceNoise {
                        rows: &self.noise_rows,
                        terms: &self.noise_terms,
                    };
                    predictor.predict_into_with_noise(&self.block, team, out, noise)
                };
                predicted.map_err(|error| SimulatorError::raised(format!("predict: {error}")))?;
                block_start = block_end;
            }
        }
        Ok(())
    }

    fn fill_noise_terms(&mut self, noise: &[NoiseApplication]) {
        self.noise_terms.clear();
        if self.noises_on_device(noise) {
            // A term of σ = 0 adds nothing on either side.
            self.noise_terms.extend(
                noise
                    .iter()
                    .filter_map(NoiseApplication::uniform)
                    .filter(|noise| noise.sigma() != 0.0)
                    .map(|noise| MetalNoiseTerm {
                        key: noise.key(),
                        sigma: noise.sigma(),
                    }),
            );
        }
    }

    fn noise_terms_match(&self, noise: &[NoiseApplication]) -> bool {
        if !self.noises_on_device(noise) {
            return self.noise_terms.is_empty();
        }
        let mut iter = noise
            .iter()
            .filter_map(NoiseApplication::uniform)
            .filter(|noise| noise.sigma() != 0.0);
        for expected in &self.noise_terms {
            let Some(actual) = iter.next() else {
                return false;
            };
            if actual.key() != expected.key || actual.sigma().to_bits() != expected.sigma.to_bits()
            {
                return false;
            }
        }
        iter.next().is_none()
    }

    fn can_coalesce_segment(&self, segment: usize) -> bool {
        let seg = &self.segments[segment];
        !seg.timed_grids
            && seg.steps.iter().all(|&step| {
                let prediction = self.predictions[step];
                !prediction.has_timed_mosaic() && prediction.tangent.refer() == DirectionRef::J2000
            })
    }

    /// Keep one beam orientation in a prediction block. Static grids retain
    /// the full block; timed grids split only when their selected grid changes.
    fn grid_block_end(
        &self,
        segment: usize,
        scan: &Scan,
        rows: &[RowGeometry],
        start: usize,
        end: usize,
    ) -> usize {
        if !self.segments[segment].timed_grids {
            return end;
        }
        let mut previous = rows[start].time_s;
        for (offset, row) in rows[start + 1..end].iter().enumerate() {
            if row.time_s != previous {
                if self.keep.iter().any(|&key| {
                    self.predictions[key.step].grid_id_at(scan, row.time_s) != key.field
                }) {
                    return start + 1 + offset;
                }
                previous = row.time_s;
            }
        }
        end
    }

    /// Make the predictor `segment`'s, unless it is, for the visit at scan
    /// `scan`: its per-field grids found or prepared on `team`
    /// ([`FieldGridCache::grids`]).
    fn select(
        &mut self,
        segment: usize,
        scan: usize,
        time: f64,
        team: &WorkerTeam,
    ) -> SimulatorResult<()> {
        if self.predictor.as_ref().is_some_and(|(current, _)| {
            *current == segment
                && (!self.segments[segment].timed_grids
                    || self.keep.iter().all(|&key| {
                        self.predictions[key.step].grid_id_at(&self.scans[scan], time) == key.field
                    }))
        }) {
            return Ok(());
        }
        // The previous predictor is dropped first, so at most one is held,
        // and the grids it kept can be evicted.
        self.predictor = None;
        let segment_ref = &self.segments[segment];
        let steps = &segment_ref.steps;
        let step_planes = &segment_ref.step_planes;
        let source = &self.scans[scan];
        self.keep.clear();
        self.keep
            .extend(steps.iter().zip(step_planes).map(|(&step, &planes)| {
                GridKey::new(
                    step,
                    self.predictions[step].grid_id_at(source, time),
                    planes,
                )
            }));
        let mut domains = Vec::with_capacity(steps.len());
        for (&step, &planes) in steps.iter().zip(step_planes) {
            let prediction = self.predictions[step];
            let field = prediction.grid_id_at(source, time);
            let model = match prediction.grids_for(field) {
                Some(FieldGrids::Prepared(grids)) => DomainModel::Borrowed(grids),
                Some(FieldGrids::PerField) => DomainModel::Shared(self.grids.grids(
                    GridKey::new(step, field, planes),
                    (scan, &self.keep),
                    || prediction.prepare_field_range(field, planes, team),
                )?),
                // `segment_of` found every step's.
                None => unreachable!("a segment's steps have its field's grids"),
            };
            domains.push(PredictionDomain {
                operator: &prediction.model.operator,
                resampler: &prediction.model.resampler,
                model,
            });
        }
        let predictor = BlockPredictor::new_with_device(
            &domains,
            self.backend,
            self.block_shape(self.block_rows, domains.len()),
            self.workers,
            tracing::enabled!(target: METAL_STAGE_TIMING, tracing::Level::INFO),
            Some(casa_imaging::default_device_driver()),
        )
        .map_err(|error| SimulatorError::raised(format!("the predictor: {error}")))?;
        // The predictor keeps its own domains, and with them the grids.
        drop(domains);
        self.predictor = Some((segment, predictor));
        Ok(())
    }

    /// Fill the block with `rows` of `scan`, the first MAIN row
    /// `first_row`, projected on `segment`'s domains.
    fn fill_block(
        &mut self,
        segment: usize,
        scan: &Scan,
        rows: &[RowGeometry],
        first_row: u64,
    ) -> SimulatorResult<()> {
        let segment = &mut self.segments[segment];
        // Every row of the scan has its window's frequencies, and unit
        // weights and no sample flags, so the block keeps them once.
        self.block.reset_shared(
            segment.steps.len(),
            &self.channel_indices,
            &self.correlation_indices,
            &self.frequencies[scan.spectral_window_id],
        );
        let antenna_type = |antenna: usize| {
            // A mosaic step classed every antenna of the scans it covers.
            debug_assert!(
                self.antenna_types.is_empty() || antenna < self.antenna_types.len(),
                "antenna {antenna} has no dish class"
            );
            self.antenna_types.get(antenna).copied().unwrap_or(0)
        };
        for (offset, row) in rows.iter().enumerate() {
            self.projections.clear();
            for (&step, frame) in segment.steps.iter().zip(&mut segment.projections) {
                let prediction = self.predictions[step];
                frame.refresh(
                    prediction,
                    scan,
                    first_row + offset as u64,
                    row.time_s,
                    row.antenna1,
                    self.antennas,
                )?;
                let (mut uvw_m, mut phase_shift_m) = frame.rotation.apply(row.uvw_m);
                if let Some(focus) = &prediction.focus {
                    (uvw_m, phase_shift_m) = crate::session::focus::apply(
                        focus,
                        first_row + offset as u64,
                        row,
                        &frame.rotation,
                        prediction.distance_m,
                        uvw_m,
                        phase_shift_m,
                    );
                }
                self.projections.push(DomainProjection {
                    row_flag: frame.pointing_offset.is_none(),
                    uvw_m,
                    phase_shift_m,
                    pointing_offset_rad: frame.pointing_offset.unwrap_or([0.; 2]),
                });
            }
            let header = NativeRowHeader {
                selection_centres_hz: None,
                row_flag: row.flagged,
                context: RowContext {
                    native_frequency_ratio: 1.0,
                    original_uvw_m: Some(row.uvw_m),
                    time_s: 0.0,
                    antennas: [row.antenna1 as u32, row.antenna2 as u32],
                    antenna_types: [antenna_type(row.antenna1), antenna_type(row.antenna2)],
                    parallactic_angle_rad: [0.0, 0.0],
                    field: scan.field_id as u32,
                    spectral_window: scan.spectral_window_id as u32,
                },
                field_row: 0,
                address: RowAddress {
                    physical_row: first_row + offset as u64,
                    data_description: scan.data_description_id as i32,
                },
            };
            self.block.push_shared_row(header, &self.projections);
        }
        Ok(())
    }
}
