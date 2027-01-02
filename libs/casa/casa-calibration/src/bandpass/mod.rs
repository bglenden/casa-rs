// SPDX-License-Identifier: LGPL-3.0-or-later
//! Channelized `B Jones` and legacy polynomial `BPOLY` bandpass solving.
//!
//! The acceptance contract is downstream behavior: the resulting caltable
//! should be CASA-compatible on disk and should yield corrected visibilities
//! close to CASA's own `bandpass` when applied after the same prior gains.

pub(crate) mod bpoly;
mod metadata;
#[cfg(unix)]
pub(crate) mod observation;
pub(crate) use metadata::{
    GatherFrequencyLayout, bin_widths as solution_frequency_bin_widths, check_gather_frequency,
    write as write_solution_spectral_windows,
};
mod postprocess;

use crate::solve::control::SolveControl;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::MsError;
use casa_ms::schema::SubtableId;
use casa_ms::selection::MsSelection;
use casa_tables::{ColumnSchema, TableError, TableSchema};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::constants::{
    COL_ANTENNA1, COL_ANTENNA2, COL_CPARAM, COL_FIELD_ID, COL_FLAG, COL_INTERVAL,
    COL_OBSERVATION_ID, COL_PARAMERR, COL_SCAN_NUMBER, COL_SNR, COL_SPECTRAL_WINDOW_ID, COL_TIME,
    COL_WEIGHT,
};
use crate::selected_data::SelectedData;
use crate::session::{prepare_calibration_solve, prepare_calibration_solve_with_control};
use crate::solve::grouping::{
    SelectedSolveRow, SolveAccumulator, SolveGroupOptions, SolveInputRows,
    build_solve_groups_with_control,
};
use crate::solve::kernel::{SolveGraphOptions, SolveStart, SolvedGraphs};
use crate::solve::spectral_window_ids;
use crate::solve::{
    GainNormalization, GainSolveCombine, GainSolveInterval, GainSolveMode, GainSolveModelSource,
    GainType, RefAntSelector,
};
use crate::solve_stats::{AntennaSolution, SolveStats, SolveStatsBuilder, ToolSolveActivity};
use crate::writer::{CalibrationTableDescriptor, CalibrationTableWriter};
use bpoly::write_bpoly_caltable;
use postprocess::{normalize_bandpass_rows, reference_bandpass_rows};

/// Supported `bandpass` table families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum BandpassType {
    /// Channelized complex `B Jones` solutions stored in `CPARAM`.
    B,
    /// Legacy polynomial `BPOLY` bandpass solutions.
    BPoly,
}

/// Frequency width of a channelized `bandpass` solution bin.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
pub enum BandpassFrequencyInterval {
    /// Number of selected channels per solution.
    Channels(f64),
    /// Bandwidth divided by the first input channel's absolute width in each SPW.
    Hertz(f64),
}

impl BandpassFrequencyInterval {
    /// Read the frequency component of CASA's `solint`. The outer option
    /// denotes valid input, and the inner one denotes frequency binning.
    #[must_use]
    pub fn from_casa(text: &str) -> Option<Option<Self>> {
        use casa_core::quanta::{Quantity, Unit};
        let text = text.trim();
        let upper = text.to_ascii_uppercase();
        if upper.is_empty() || upper.contains("NONE") {
            return Some(None);
        }
        let channels = |count: f64| {
            count
                .is_finite()
                .then(|| (count > 1.0).then_some(Self::Channels(count)))
        };
        if let Some((count, _)) = upper.split_once("CH") {
            return channels(count.trim().parse().ok()?);
        }
        let quantity = text.parse::<Quantity>().ok()?;
        if quantity.unit().name().is_empty() {
            return channels(quantity.value());
        }
        let hertz = quantity.get_value_in(&Unit::new("Hz").ok()?).ok()?;
        hertz
            .is_finite()
            .then(|| (hertz > 0.).then_some(Self::Hertz(hertz)))
    }
}

/// Supported `bandpass(..., combine=...)` axes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub struct BandpassSolveCombine {
    /// Extend solves across scan boundaries.
    pub scans: bool,
    /// Extend solves across field boundaries.
    pub fields: bool,
    /// Extend solves across observation boundaries.
    #[serde(default)]
    pub observations: bool,
    /// Solve compatible spectral windows together.
    #[serde(default)]
    pub spectral_windows: bool,
}

/// The cuts CASA's `bandpass` makes in each channel's solve
/// (`SolvableVisCal::verifyConstraints` and `applySNRThreshold`) and the
/// edge channels a `BPOLY` fit leaves out (`BJonesPoly::maskedChannel`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BandpassSolveCuts {
    /// An antenna left with fewer baselines with data, once the antennas
    /// below this have been removed in turn, is not solved in the channel
    /// (`minblperant`).
    pub min_baselines_per_antenna: usize,
    /// A channel solution whose SNR is not above this is flagged
    /// (`minsnr`).
    pub min_snr: f32,
    /// Largest interior flagged gap to interpolate in a channelized B table.
    #[serde(default)]
    pub fill_gaps: usize,
    /// The percentage of a window's channels at each edge a `BPOLY` fit
    /// leaves out (`maskedge`).
    pub mask_edge_percent: f32,
    /// The number of central channels excluded from a polynomial fit.
    #[serde(default)]
    pub mask_center_channels: usize,
    /// Normalize each baseline's input spectrum by its weighted mean.
    #[serde(default)]
    pub normalize_visibilities: bool,
    /// Whether the BPOLY amplitude and phase polynomials are omitted.
    #[serde(default)]
    pub omit_polynomial: [bool; 2],
}

impl BandpassSolveCuts {
    /// CASA 6.7.6's defaults: four baselines, an SNR of three, and five
    /// percent of the channels at each edge.
    pub const CASA_DEFAULTS: Self = Self {
        min_baselines_per_antenna: 4,
        min_snr: 3.0,
        fill_gaps: 0,
        mask_edge_percent: 5.0,
        mask_center_channels: 0,
        normalize_visibilities: false,
        omit_polynomial: [false; 2],
    };

    /// Whether `channel` of `channel_count` lies in the edges a `BPOLY` fit
    /// leaves out: below `channel_count * fraction`, or above
    /// `channel_count * (1 - fraction)`, in single precision as
    /// `BJonesPoly::maskedChannel` masks them.
    fn masks_edge_channel(&self, channel: usize, channel_count: usize) -> bool {
        let fraction = (f64::from(self.mask_edge_percent) / 100.0) as f32;
        let (channel, count) = (channel as f32, channel_count as f32);
        channel < count * fraction || channel > count * (1.0 - fraction)
    }

    fn masks_polynomial_channel(&self, channel: usize, count: usize) -> bool {
        let center_count = self.mask_center_channels.min(count);
        let center_start = count / 2 - center_count / 2;
        let center_end = center_start + center_count;
        self.masks_edge_channel(channel, count) || (center_start..center_end).contains(&channel)
    }
}

/// Request for a limited `bandpass` solve.
#[derive(Debug, Clone)]
pub struct BandpassSolveRequest {
    /// MS selection applied before solving.
    pub selection: MsSelection,
    /// Output caltable path.
    pub output_table: PathBuf,
    /// Reference antenna.
    pub refant: RefAntSelector,
    /// Prior calibration tables to apply on the fly before solving.
    pub prior_calibration_tables: Vec<crate::apply::ApplyCalibrationTableSpec>,
    /// Whether to apply parallactic-angle correction before solving.
    pub parang: bool,
    /// Axes combined before solving.
    pub combine: BandpassSolveCombine,
    /// Requested output bandpass table family.
    pub band_type: BandpassType,
    /// Whether to normalize average amplitudes to unity.
    pub normalize_average_amplitude: bool,
    /// Requested amplitude polynomial degree for `BPOLY` output.
    pub amplitude_degree: usize,
    /// Requested phase polynomial degree for `BPOLY` output.
    pub phase_degree: usize,
    /// Visibility model source.
    pub model_source: GainSolveModelSource,
    /// Time interval used to group channelized solutions.
    pub solve_interval: GainSolveInterval,
    /// Optional frequency interval used to group selected channels.
    pub frequency_interval: Option<BandpassFrequencyInterval>,
    /// Keep independent flags on each correlation during the solve.
    pub correlation_dependent_flags: bool,
    /// Point-source Stokes model when requested.
    pub smodel: [f32; 4],
    /// The per-channel cuts and `BPOLY` edge mask, or none: every antenna
    /// with a baseline is solved, every solution kept and every channel
    /// fitted.
    pub cuts: Option<BandpassSolveCuts>,
}

/// Solve summary for a limited `bandpass` request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BandpassSolveReport {
    /// Output caltable path.
    pub output_table: PathBuf,
    /// CASA-visible caltable subtype.
    pub table_subtype: String,
    /// Resolved reference antenna id.
    pub refant_antenna_id: i32,
    /// Distinct fields represented in the solved table.
    pub field_ids: Vec<i32>,
    /// Distinct SPWs represented in the solved table.
    pub spectral_window_ids: Vec<i32>,
    /// Number of solution rows written.
    pub solution_row_count: usize,
    /// Number of channels in each solved row.
    pub channel_count: usize,
    /// The data the solve selected, CASA's `selectvis`.
    #[serde(default)]
    pub selected_data: SelectedData,
    /// Selection failed before any prior tables were registered.
    #[serde(default)]
    pub selection_failed: bool,
    /// How far the solve's intervals got, CASA's `solvestats`.
    #[serde(default)]
    pub solve_stats: SolveStats,
}

/// Errors returned by the limited `bandpass` solver.
#[derive(Debug, Error)]
pub enum BandpassSolveError {
    /// Shared gain/bandpass solve lifecycle failed.
    #[error(transparent)]
    SharedSolve(#[from] crate::solve::GainSolveError),
    /// Shared calibration-table persistence failed.
    #[error(transparent)]
    CalibrationTable(#[from] crate::table::CalibrationTableWriteError),
    /// Opening the MeasurementSet failed.
    #[error("failed to open MeasurementSet {path}: {source}")]
    OpenMeasurementSet {
        /// Path that was being opened.
        path: String,
        /// Underlying error.
        #[source]
        source: MsError,
    },

    /// The selection produced no rows.
    #[error("bandpass solve selection produced no rows")]
    EmptySelection,

    /// The solve requires a point-source Stokes-I model.
    #[error("unsupported smodel {smodel:?}; only [I,0,0,0] is supported in this wave")]
    UnsupportedSkyModel {
        /// Model vector passed by the caller.
        smodel: [f32; 4],
    },

    /// The selected output configuration is unsupported.
    #[error("unsupported bandpass solve configuration: {reason}")]
    UnsupportedConfiguration {
        /// Error context.
        reason: String,
    },

    /// The MS polarization layout is outside the supported diagonal surface.
    #[error(
        "unsupported correlation layout for DATA_DESC_ID {data_desc_id}: {correlation_types:?}"
    )]
    UnsupportedCorrelationLayout {
        /// Data description id.
        data_desc_id: i32,
        /// Correlation names.
        correlation_types: Vec<String>,
    },

    /// A table/column cell had an unexpected shape.
    #[error("unsupported parameter shape in {path}: {shape:?}")]
    UnsupportedParameterShape {
        /// Logical source.
        path: String,
        /// Discovered shape.
        shape: Vec<usize>,
    },

    /// Fitting a legacy BPOLY row failed.
    #[error(
        "failed to fit BPOLY row for antenna {antenna_id} field={field_id} spw={spw_id}: {reason}"
    )]
    FitPolynomial {
        /// Antenna id.
        antenna_id: i32,
        /// Field id.
        field_id: i32,
        /// Spectral window id.
        spw_id: i32,
        /// Error context.
        reason: String,
    },

    /// The solve failed because the selected data do not connect the reference
    /// antenna to at least one solved antenna.
    #[error(
        "bandpass solve could not determine a solution for antenna {antenna_id} in field={field_id} spw={spw_id}"
    )]
    UnsolvableAntenna {
        /// Antenna id.
        antenna_id: i32,
        /// Field id.
        field_id: i32,
        /// Spectral window id.
        spw_id: i32,
    },

    /// Persisting the output caltable failed.
    #[error("failed to save caltable {path}: {source}")]
    SaveCalibrationTable {
        /// Output path.
        path: String,
        /// Underlying table error.
        #[source]
        source: Box<TableError>,
    },

    /// Copying an MS subtable into the caltable failed.
    #[error("failed to copy {subtable} subtable into {path}: {source}")]
    CopySubtable {
        /// Subtable name.
        subtable: String,
        /// Destination root.
        path: String,
        /// Underlying table error.
        #[source]
        source: Box<TableError>,
    },

    /// Filesystem preparation for the output root failed.
    #[error("failed to prepare output path {path}: {reason}")]
    PrepareOutput {
        /// Output path.
        path: String,
        /// Error context.
        reason: String,
    },
}

/// Additional controls used by the direct calibrater's `setsolve(B)`.
#[derive(Clone, Copy)]
pub(crate) struct BandpassSolveControls {
    pub(crate) solve_mode: GainSolveMode,
    pub(crate) normalization: GainNormalization,
    pub(crate) preaverage_seconds: f64,
    /// VI2 reports the gather but cannot perform a BPOLY interval fit.
    pub(crate) modern_polynomial: bool,
}

impl Default for BandpassSolveControls {
    fn default() -> Self {
        Self {
            solve_mode: GainSolveMode::AmplitudePhase,
            normalization: GainNormalization::Mean,
            preaverage_seconds: -1.,
            modern_polynomial: false,
        }
    }
}

/// Solve a limited `bandpass` request from an already-open MeasurementSet.
pub(crate) fn solve_bandpass(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
    mode: crate::output::CalibrationOutputMode,
    activity: Option<&mut ToolSolveActivity>,
    controls: BandpassSolveControls,
    control: SolveControl<'_>,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    control.check()?;
    validate_bandpass_request(request)?;
    if let Some(ms_path) = ms.path() {
        validate_output_not_overlapping_ms(ms_path, &request.output_table)?;
    }
    let use_casa_solve = request.band_type == BandpassType::B || request.cuts.is_some();
    let polynomial_bandpass = request.band_type == BandpassType::BPoly
        && request.cuts.is_some()
        && !controls.modern_polynomial;
    let rotate_model = request.parang && use_casa_solve;
    let input_phase = crate::timing::Phase::start("bandpass_select_read_average");
    let context = prepare_calibration_solve_with_control(
        ms,
        &request.selection,
        &request.refant,
        &request.prior_calibration_tables,
        request.parang,
        use_casa_solve,
        (
            if use_casa_solve {
                crate::solve::grouping::PriorCalibrationMode::Bandpass {
                    share_input_flags: !request.correlation_dependent_flags && !polynomial_bandpass,
                    rotate_model,
                }
            } else {
                crate::solve::grouping::PriorCalibrationMode::Data
            },
            control,
        ),
    );
    let context = match context {
        Ok(context) => context,
        Err(crate::solve::GainSolveError::ResolveRefAnt { .. })
            if use_casa_solve && matches!(request.refant, RefAntSelector::Expression { .. }) =>
        {
            return skipped_bandpass_report(ms, request);
        }
        Err(error) if use_casa_solve && selection_rejected(&error) => {
            return skipped_bandpass_report(ms, request);
        }
        Err(error) => return Err(error.into()),
    };
    let channel_bin_widths = metadata::bin_widths(ms, &context.rows, request.frequency_interval)?;
    // Preapply already shared the input flags when requested. Flags
    // introduced by a prior remain on the affected correlations.
    let correlation_dependent_flags = request.correlation_dependent_flags
        || (use_casa_solve && context.preapplied_rows.is_some());
    let groups = build_solve_groups_with_control(
        ms,
        &context.rows,
        context.preapplied_rows.as_ref(),
        &channel_bin_widths,
        SolveGroupOptions {
            input_rows: SolveInputRows::gain(
                activity.is_some()
                    && (request.band_type == BandpassType::B || controls.modern_polynomial),
            ),
            gain_type: GainType::G,
            model_source: request.model_source,
            point_stokes: request.smodel,
            rotate_model,
            solve_interval: request.solve_interval,
            combine: GainSolveCombine {
                scans: request.combine.scans,
                fields: request.combine.fields,
                observations: request.combine.observations,
                spectral_windows: request.combine.spectral_windows,
            },
            legacy_g_receptors: false,
            channelized: true,
            polynomial_bandpass,
            preaverage_max_span: crate::solve::preaverage_span(
                request.solve_interval,
                controls.preaverage_seconds,
            ),
            robust_seed: false,
            correlation_dependent_flags,
        },
        control,
    )?;

    if groups.is_empty() {
        return Err(BandpassSolveError::EmptySelection);
    }

    drop(input_phase);
    if request.band_type == BandpassType::BPoly && request.cuts.is_some() {
        if controls.modern_polynomial
            && let Some(activity) = activity
        {
            return bpoly::modern_gather(ms, request, context, groups.into_values(), activity);
        }
        return bpoly::solve_polynomial(
            ms,
            request,
            context,
            groups.into_values(),
            &channel_bin_widths,
            activity,
            (mode, control),
        );
    }
    let kernel_phase = crate::timing::Phase::start("bandpass_solve");
    let mut solver = BandpassIntervals::new(
        ms,
        request,
        controls,
        &context.available_antennas,
        context.refant_id,
        correlation_dependent_flags,
    )?;
    let solved = control.map_groups(
        groups.into_values().collect(),
        || (),
        |(), group| solver.solve_group(group, control),
    )?;
    for (stages, rows, refants) in solved {
        solver.record(&stages, rows, &refants);
    }
    control.check()?;
    solver.stats.track_activity(activity);
    drop(kernel_phase);
    let _write_phase = crate::timing::Phase::start("bandpass_write");
    if solver.rows.is_empty() {
        return Ok(empty_report(
            request,
            context.refant_id,
            context.selected_data,
            solver.stats.finish(),
        ));
    }
    let report = match request.band_type {
        BandpassType::B => {
            solver.finish_channelized(ms, context.refant_alternates)?;
            write_bandpass_caltable(
                (ms, ms.path()),
                request,
                context.refant_id,
                &solver.rows,
                &channel_bin_widths,
                &context.rows,
                (mode, control),
            )
        }
        BandpassType::BPoly => {
            write_bpoly_caltable(ms, request, context.refant_id, &solver.rows, mode, control)
        }
    }?;
    Ok(BandpassSolveReport {
        selected_data: context.selected_data,
        solve_stats: solver.stats.finish(),
        ..report
    })
}

struct BandpassIntervals<'a> {
    request: &'a BandpassSolveRequest,
    controls: BandpassSolveControls,
    available_antennas: &'a BTreeSet<i32>,
    refant_id: i32,
    correlation_dependent_flags: bool,
    rows: Vec<BandpassSolutionRow>,
    stats: SolveStatsBuilder,
}

impl<'a> BandpassIntervals<'a> {
    fn new(
        ms: &MeasurementSet,
        request: &'a BandpassSolveRequest,
        controls: BandpassSolveControls,
        available_antennas: &'a BTreeSet<i32>,
        refant_id: i32,
        correlation_dependent_flags: bool,
    ) -> Result<Self, BandpassSolveError> {
        let stats = SolveStatsBuilder::new(
            GainType::G.polarizations(),
            spectral_window_ids(ms)?,
            available_antennas,
        );
        Ok(Self {
            request,
            controls,
            available_antennas,
            refant_id,
            correlation_dependent_flags,
            rows: Vec::new(),
            stats,
        })
    }

    /// Solve and record one interval as it closes (streaming readers).
    fn solve(
        &mut self,
        group: SolveAccumulator,
        control: SolveControl<'_>,
    ) -> Result<(), BandpassSolveError> {
        control.check()?;
        let (stages, rows, refants) = self.solve_group(group, control)?;
        self.record(&stages, rows, &refants);
        Ok(())
    }

    /// Finalize and solve one interval. Depends only on `group`, so
    /// intervals may be solved in any order or in parallel.
    fn solve_group(
        &self,
        mut group: SolveAccumulator,
        control: SolveControl<'_>,
    ) -> Result<
        (
            crate::solve_stats::OwnedIntervalStages,
            Vec<BandpassSolutionRow>,
            BTreeSet<i32>,
        ),
        BandpassSolveError,
    > {
        let request = self.request;
        match request.band_type {
            BandpassType::B => group.finalize(self.controls.solve_mode, false, true, control)?,
            BandpassType::BPoly => {
                group.finalize(GainSolveMode::AmplitudePhase, false, false, control)?
            }
        }
        let mut stages = crate::solve_stats::OwnedIntervalStages::of(
            &group,
            request
                .cuts
                .map_or(0, |cuts| cuts.min_baselines_per_antenna),
        );
        if group.single_parallel_hand && request.band_type == BandpassType::B {
            stages.with_data[1] = stages.with_data[0].clone();
        }
        let solve_mode = match request.band_type {
            BandpassType::B => self.controls.solve_mode,
            BandpassType::BPoly => GainSolveMode::AmplitudePhase,
        };
        let (mut rows, refants) = solve_bandpass_group(
            &group,
            self.available_antennas,
            self.refant_id,
            request,
            solve_mode,
            (
                self.correlation_dependent_flags,
                request.correlation_dependent_flags,
            ),
            control,
        )?;
        if request.band_type == BandpassType::BPoly && request.normalize_average_amplitude {
            normalize_bandpass_rows(&mut rows);
        }
        Ok((stages, rows, refants))
    }

    /// Record one solved interval's statistics and rows, in interval order.
    fn record(
        &mut self,
        stages: &crate::solve_stats::OwnedIntervalStages,
        rows: Vec<BandpassSolutionRow>,
        refants: &BTreeSet<i32>,
    ) {
        let request = self.request;
        self.stats.interval(&stages.as_ref());
        let solutions = rows
            .iter()
            .map(|row| AntennaSolution {
                antenna_id: row.antenna_id,
                passed: (0..2)
                    .map(|receptor| row.flags.iter().skip(receptor).step_by(2).any(|f| !f))
                    .collect(),
            })
            .collect::<Vec<_>>();
        if request.band_type == BandpassType::BPoly {
            for solution in &solutions {
                if refants.contains(&solution.antenna_id) && solution.passed.contains(&true) {
                    self.stats
                        .used_as_refant(stages.spw_id, solution.antenna_id);
                }
            }
        }
        self.stats.record_success(stages.spw_id, !rows.is_empty());
        self.stats.solutions(stages.spw_id, solutions);
        self.rows.extend(rows);
    }

    fn finish_channelized(
        &mut self,
        ms: &MeasurementSet,
        mut alternates: Vec<i32>,
    ) -> Result<(), BandpassSolveError> {
        if self.refant_id >= 0 {
            let strict = matches!(
                self.request.refant,
                RefAntSelector::Expression { strict: true, .. }
            );
            if !strict {
                let last = alternates.last().copied().unwrap_or(self.refant_id);
                let mut nearby = crate::solve::refant_distance_order(ms, last)?;
                nearby.retain(|id| *id != self.refant_id && !alternates.contains(id));
                alternates.extend(nearby);
            }
            reference_bandpass_rows(
                &mut self.rows,
                self.refant_id,
                &alternates,
                strict,
                &mut self.stats,
            );
        }
        postprocess::finish_bandpass_rows(&mut self.rows, self.request, self.controls);
        Ok(())
    }
}

fn empty_report(
    request: &BandpassSolveRequest,
    refant_id: i32,
    selected_data: SelectedData,
    solve_stats: SolveStats,
) -> BandpassSolveReport {
    BandpassSolveReport {
        output_table: request.output_table.clone(),
        table_subtype: match request.band_type {
            BandpassType::B => "B Jones",
            BandpassType::BPoly => "BPOLY",
        }
        .to_string(),
        refant_antenna_id: refant_id,
        field_ids: Vec::new(),
        spectral_window_ids: Vec::new(),
        solution_row_count: 0,
        channel_count: 0,
        selected_data,
        selection_failed: false,
        solve_stats,
    }
}

fn skipped_bandpass_report(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    let select = |selection: &MsSelection| {
        prepare_calibration_solve(
            ms,
            selection,
            &RefAntSelector::Unspecified,
            &[],
            false,
            true,
            crate::solve::grouping::PriorCalibrationMode::Data,
        )
    };
    let (selection_failed, context) = match select(&request.selection) {
        Ok(context) => (false, context),
        Err(error) if selection_rejected(&error) => (true, select(&MsSelection::default())?),
        Err(error) => return Err(error.into()),
    };
    Ok(BandpassSolveReport {
        selection_failed,
        ..empty_report(request, -1, context.selected_data, SolveStats::default())
    })
}

fn selection_rejected(error: &crate::solve::GainSolveError) -> bool {
    matches!(
        error,
        crate::solve::GainSolveError::EmptySelection
            | crate::solve::GainSolveError::OpenMeasurementSet {
                source: MsError::VersionError(_) | MsError::InvalidInput(_),
                ..
            }
    )
}

fn validate_bandpass_request(request: &BandpassSolveRequest) -> Result<(), BandpassSolveError> {
    if request.output_table.as_os_str().is_empty() {
        return Err(BandpassSolveError::PrepareOutput {
            path: String::new(),
            reason: "output table path must not be empty".to_string(),
        });
    }
    crate::solve::validate_smodel(
        request.smodel,
        request.band_type == BandpassType::B || request.cuts.is_some(),
    )?;
    crate::solve::validate_solve_interval(request.solve_interval)?;
    if let GainSolveInterval::Seconds(seconds) = request.solve_interval
        && !seconds.is_finite()
    {
        return Err(crate::solve::GainSolveError::UnsupportedSolveInterval {
            solve_interval: request.solve_interval,
        }
        .into());
    }
    match request.frequency_interval {
        Some(BandpassFrequencyInterval::Channels(count)) if !count.is_finite() => {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason: format!("non-finite channel frequency interval: {count}"),
            });
        }
        Some(BandpassFrequencyInterval::Hertz(hertz)) if !hertz.is_finite() || hertz <= 0.0 => {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason: format!("frequency interval must be finite and positive: {hertz} Hz"),
            });
        }
        _ => {}
    }
    if let Some(cuts) = request.cuts {
        if !cuts.min_snr.is_finite() {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason: format!("minsnr must be finite, got {}", cuts.min_snr),
            });
        }
        if !cuts.mask_edge_percent.is_finite() {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason: format!("maskedge must be finite, got {}", cuts.mask_edge_percent),
            });
        }
    }
    if request.band_type == BandpassType::BPoly
        && request.cuts.is_none()
        && request.frequency_interval.is_some()
    {
        return Err(BandpassSolveError::UnsupportedConfiguration {
            reason: "frequency intervals require bandtype='B'".to_string(),
        });
    }
    if request.band_type == BandpassType::BPoly
        && request.cuts.is_none()
        && matches!(
            request.refant,
            RefAntSelector::Unspecified | RefAntSelector::Expression { .. }
        )
    {
        return Err(BandpassSolveError::UnsupportedConfiguration {
            reason: "bandpass requires one reference antenna by ID or name".to_string(),
        });
    }
    if matches!(request.band_type, BandpassType::BPoly)
        && request.cuts.is_none()
        && (request.amplitude_degree > 31 || request.phase_degree > 31)
    {
        return Err(BandpassSolveError::UnsupportedConfiguration {
            reason: "BPOLY degree must be <= 31".to_string(),
        });
    }
    Ok(())
}

fn validate_output_not_overlapping_ms(
    ms_path: &Path,
    output_table: &Path,
) -> Result<(), BandpassSolveError> {
    let overlaps = crate::paths::overlap(ms_path, output_table).map_err(|error| {
        BandpassSolveError::PrepareOutput {
            path: output_table.display().to_string(),
            reason: error.to_string(),
        }
    })?;
    if overlaps {
        return Err(BandpassSolveError::PrepareOutput {
            path: output_table.display().to_string(),
            reason: format!(
                "output table overlaps input MeasurementSet {}",
                ms_path.display()
            ),
        });
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct BandpassSolutionRow {
    time_seconds: f64,
    interval_seconds: f64,
    field_id: i32,
    spw_id: i32,
    antenna_id: i32,
    refant_id: i32,
    scan_number: i32,
    observation_id: i32,
    channel_count: usize,
    gains: Vec<Complex32>,
    flags: Vec<bool>,
    param_errors: Vec<f32>,
    snrs: Vec<f32>,
}

#[derive(Debug, Clone)]
struct BPolySolutionRow {
    time_seconds: f64,
    interval_seconds: f64,
    field_id: i32,
    spw_id: i32,
    antenna_id: i32,
    scan_number: i32,
    observation_id: i32,
    valid_domain_hz: [f64; 2],
    scale_factor: Complex32,
    amp_coefficients: Vec<Vec<f64>>,
    phase_coefficients: Vec<Vec<f64>>,
}

/// Solve one bandpass interval channel by channel, both receptors of a
/// channel together as CASA's `VisCalSolver2` does for B. A channel CASA
/// cannot solve is flagged for every antenna, and an interval with no
/// solved channel gets no rows, as `Calibrater::genericGatherAndSolve` keeps
/// it only when one channel succeeds. `cuts` apply in each channel: an
/// antenna short of baselines is not solved, and a solution whose SNR is not
/// above `min_snr` is flagged.
fn solve_bandpass_group(
    group: &SolveAccumulator,
    available_antennas: &BTreeSet<i32>,
    refant_id: i32,
    request: &BandpassSolveRequest,
    solve_mode: GainSolveMode,
    (correlation_dependent_flags, independent_input_flags): (bool, bool),
    control: SolveControl<'_>,
) -> Result<(Vec<BandpassSolutionRow>, BTreeSet<i32>), BandpassSolveError> {
    let BandpassSolveRequest {
        combine,
        cuts,
        band_type,
        ..
    } = *request;
    let channel_count = group.solution_channels;
    if group.channel_graphs.len() != channel_count {
        return Err(BandpassSolveError::UnsupportedParameterShape {
            path: "bandpass solve channel graphs".to_string(),
            shape: vec![group.channel_graphs.len(), channel_count],
        });
    }
    // CASA solves the last channel first and starts each channel from the
    // last solution found (`Calibrater::genericGatherAndSolve`).
    let mut solved_channels = vec![None; channel_count];
    let mut start = None::<SolvedGraphs>;
    let mut workspace = crate::solve::kernel::SolveWorkspace::default();
    for (channel, graphs) in group.channel_graphs.iter().enumerate().rev() {
        control.check()?;
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::BandpassChannelStarted(
            channel,
        ));
        let solved = crate::solve::kernel::solve_graphs_with_workspace(
            graphs,
            GainType::G,
            solve_mode,
            SolveGraphOptions {
                refant_id,
                min_baselines_per_antenna: cuts.map_or(0, |cuts| cuts.min_baselines_per_antenna),
                group_seed: None,
                correlation_dependent_flags,
                independent_input_flags,
                defer_reference: band_type == BandpassType::B,
                robustness: None,
                control,
            },
            if band_type == BandpassType::BPoly {
                start
                    .as_ref()
                    .map_or(SolveStart::Guess, SolveStart::LegacyChannel)
            } else if channel + 1 == channel_count {
                SolveStart::BandpassGuess {
                    scalar: group.single_parallel_hand,
                    independent_input_flags,
                }
            } else {
                SolveStart::PreviousChannel(start.as_ref())
            },
            &mut workspace,
        );
        control.check()?;
        if solved.is_some() || band_type == BandpassType::B {
            start.clone_from(&solved);
        }
        solved_channels[channel] = solved;
        #[cfg(feature = "solve-test-hooks")]
        control.observe(crate::solve_test_hooks::Checkpoint::BandpassChannelFinished(channel));
    }
    // The antennas the channel solves referred their gains to.
    let refants = solved_channels
        .iter()
        .flatten()
        .map(|solved| solved.refant_id)
        .collect::<BTreeSet<_>>();
    if refants.is_empty() {
        return Ok((Vec::new(), refants));
    }
    // CASA keeps the previous formal errors and SNR when a channel fails
    // to solve, while flagging its gains. It traverses the channels backward.
    let mut channel_errors = solved_channels
        .iter()
        .rev()
        .scan(None, |previous, channel| {
            if let Some(channel) = channel {
                *previous = Some(channel);
            }
            Some(*previous)
        })
        .collect::<Vec<_>>();
    channel_errors.reverse();

    let mut antenna_ids = available_antennas.clone();
    antenna_ids.extend(group.antenna_ids.iter().copied());
    if refant_id >= 0 {
        antenna_ids.insert(refant_id);
    }
    let output_field_ids = if combine.fields && !combine.scans {
        group.field_ids.iter().copied().collect::<Vec<_>>()
    } else {
        vec![group.field_id]
    };
    let scan_number = group.scan_number();
    let interval_seconds = group.total_interval / group.sample_rows.max(1) as f64;

    let mut solution_rows = Vec::new();
    for field_id in output_field_ids {
        control.check()?;
        for antenna_id in antenna_ids.iter().copied() {
            control.check()?;
            let mut gains = Vec::with_capacity(2 * channel_count);
            let mut flags = Vec::with_capacity(2 * channel_count);
            let mut param_errors = Vec::with_capacity(2 * channel_count);
            let mut snrs = Vec::with_capacity(2 * channel_count);
            for (solved, estimates) in solved_channels.iter().zip(&channel_errors) {
                for receptor_index in 0..2 {
                    let receptor = solved
                        .as_ref()
                        .and_then(|solved| solved.receptors.get(receptor_index));
                    let snr = receptor.and_then(|fit| fit.snr.get(&antenna_id)).copied();
                    let solution = receptor
                        .and_then(|fit| fit.gains.get(&antenna_id))
                        .copied()
                        .filter(|gain| gain.is_finite());
                    let solved = receptor.is_some_and(|fit| fit.solved.contains(&antenna_id))
                        && solution.is_some();
                    let above_min_snr =
                        cuts.is_none_or(|cuts| snr.is_some_and(|snr| snr > cuts.min_snr));
                    gains.push(solution.unwrap_or(Complex32::new(1.0, 0.0)));
                    flags.push(!solved || !above_min_snr);
                    let estimates = estimates.and_then(|fit| fit.receptors.get(receptor_index));
                    param_errors.push(
                        estimates
                            .and_then(|fit| fit.param_error.get(&antenna_id))
                            .copied()
                            .unwrap_or_default(),
                    );
                    snrs.push(
                        estimates
                            .and_then(|fit| fit.snr.get(&antenna_id))
                            .copied()
                            .unwrap_or_default(),
                    );
                }
            }
            solution_rows.push(BandpassSolutionRow {
                time_seconds: group.solution_time,
                interval_seconds,
                field_id,
                spw_id: group.spw_id,
                antenna_id,
                refant_id: -1,
                scan_number,
                observation_id: group.observation_id,
                channel_count,
                gains,
                flags,
                param_errors,
                snrs,
            });
        }
    }

    Ok((solution_rows, refants))
}

fn write_bandpass_caltable(
    (ms, source): (&MeasurementSet, Option<&Path>),
    request: &BandpassSolveRequest,
    refant_id: i32,
    rows: &[BandpassSolutionRow],
    channel_bin_widths: &BTreeMap<i32, usize>,
    selected_rows: &[SelectedSolveRow],
    (mode, control): (crate::output::CalibrationOutputMode, SolveControl<'_>),
) -> Result<BandpassSolveReport, BandpassSolveError> {
    control.check()?;
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar(COL_TIME, casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar(COL_FIELD_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_SPECTRAL_WINDOW_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_ANTENNA1, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_ANTENNA2, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_INTERVAL, casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar(COL_SCAN_NUMBER, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_OBSERVATION_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::array_variable(COL_CPARAM, casa_core::PrimitiveType::Complex32, Some(2)),
        ColumnSchema::array_variable(COL_PARAMERR, casa_core::PrimitiveType::Float32, Some(2)),
        ColumnSchema::array_variable(COL_FLAG, casa_core::PrimitiveType::Bool, Some(2)),
        ColumnSchema::array_variable(COL_SNR, casa_core::PrimitiveType::Float32, Some(2)),
        // CASA declares WEIGHT but leaves it undefined in bandpass solutions.
        ColumnSchema::array_variable(COL_WEIGHT, casa_core::PrimitiveType::Float32, Some(2)),
    ])
    .expect("valid bandpass schema");
    let mut writer = CalibrationTableWriter::with_mode(
        ms,
        CalibrationTableDescriptor {
            output: &request.output_table,
            schema,
            subtype: "B Jones",
            parameter_type: Some("Complex"),
            measurement_set_name: source
                .map(|path| path.display().to_string())
                .unwrap_or_else(|| "<in-memory>".to_string()),
            include_polarization_basis: true,
            time_extra_precision_column: None,
        },
        mode,
    )?;

    for (index, row) in rows.iter().enumerate() {
        if index.is_multiple_of(256) {
            control.check()?;
        }
        let receptor_count = 2;
        writer.append(RecordValue::new(vec![
            RecordField::new(
                COL_TIME,
                Value::Scalar(ScalarValue::Float64(row.time_seconds)),
            ),
            RecordField::new(
                COL_FIELD_ID,
                Value::Scalar(ScalarValue::Int32(row.field_id)),
            ),
            RecordField::new(
                COL_SPECTRAL_WINDOW_ID,
                Value::Scalar(ScalarValue::Int32(row.spw_id)),
            ),
            RecordField::new(
                COL_ANTENNA1,
                Value::Scalar(ScalarValue::Int32(row.antenna_id)),
            ),
            RecordField::new(
                COL_ANTENNA2,
                Value::Scalar(ScalarValue::Int32(row.refant_id)),
            ),
            // CASA writes every solution's INTERVAL as 0 (`SolvableVisCal::keepNCT`).
            RecordField::new(COL_INTERVAL, Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new(
                COL_SCAN_NUMBER,
                Value::Scalar(ScalarValue::Int32(row.scan_number)),
            ),
            RecordField::new(
                COL_OBSERVATION_ID,
                Value::Scalar(ScalarValue::Int32(row.observation_id)),
            ),
            RecordField::new(
                COL_CPARAM,
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(
                        IxDyn(&[receptor_count, row.channel_count]).f(),
                        row.gains.clone(),
                    )
                    .expect("bandpass gains should reshape to receptor x channel"),
                )),
            ),
            RecordField::new(
                COL_PARAMERR,
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(
                        IxDyn(&[receptor_count, row.channel_count]).f(),
                        row.param_errors.clone(),
                    )
                    .expect("bandpass paramerr should reshape to receptor x channel"),
                )),
            ),
            RecordField::new(
                COL_FLAG,
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(
                        IxDyn(&[receptor_count, row.channel_count]).f(),
                        row.flags.clone(),
                    )
                    .expect("bandpass flags should reshape to receptor x channel"),
                )),
            ),
            RecordField::new(
                COL_SNR,
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(
                        IxDyn(&[receptor_count, row.channel_count]).f(),
                        row.snrs.clone(),
                    )
                    .expect("bandpass snr should reshape to receptor x channel"),
                )),
            ),
        ]))?;
    }

    writer.copy_subtables(&[
        (SubtableId::Observation, "OBSERVATION"),
        (SubtableId::Antenna, "ANTENNA"),
        (SubtableId::Field, "FIELD"),
        (SubtableId::History, "HISTORY"),
    ])?;
    metadata::write_from_source(
        ms,
        &writer.output_path().join("SPECTRAL_WINDOW"),
        &rows.iter().map(|row| row.spw_id).collect(),
        channel_bin_widths,
        selected_rows,
        request.combine.spectral_windows,
    )?;
    writer.save_main_with_control(control)?;

    let field_ids = rows.iter().map(|row| row.field_id).collect::<BTreeSet<_>>();
    let spw_ids = rows.iter().map(|row| row.spw_id).collect::<BTreeSet<_>>();
    let channel_count = rows.first().map(|row| row.channel_count).unwrap_or(0);
    Ok(BandpassSolveReport {
        output_table: request.output_table.clone(),
        table_subtype: "B Jones".to_string(),
        refant_antenna_id: refant_id,
        field_ids: field_ids.iter().copied().collect(),
        spectral_window_ids: spw_ids.iter().copied().collect(),
        solution_row_count: rows.len(),
        channel_count,
        selected_data: SelectedData::default(),
        selection_failed: false,
        solve_stats: SolveStats::default(),
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod review_tests {
    use super::*;

    fn valid_request(output_table: PathBuf) -> BandpassSolveRequest {
        BandpassSolveRequest {
            selection: MsSelection::default(),
            output_table,
            refant: RefAntSelector::AntennaId(0),
            prior_calibration_tables: Vec::new(),
            parang: false,
            combine: BandpassSolveCombine::default(),
            band_type: BandpassType::B,
            normalize_average_amplitude: false,
            amplitude_degree: 3,
            phase_degree: 3,
            model_source: GainSolveModelSource::PointSource,
            solve_interval: GainSolveInterval::Infinite,
            frequency_interval: None,
            correlation_dependent_flags: false,
            smodel: [1.0, 0.0, 0.0, 0.0],
            cuts: Some(BandpassSolveCuts::CASA_DEFAULTS),
        }
    }

    #[test]
    fn validate_bandpass_request_rejects_empty_output_nonfinite_intervals_and_cuts() {
        assert!(validate_bandpass_request(&valid_request(PathBuf::from("out.bcal"))).is_ok());

        let empty_out = valid_request(PathBuf::new());
        assert!(matches!(
            validate_bandpass_request(&empty_out),
            Err(BandpassSolveError::PrepareOutput { .. })
        ));

        let mut inf_time = valid_request(PathBuf::from("out.bcal"));
        inf_time.solve_interval = GainSolveInterval::Seconds(f64::INFINITY);
        assert!(validate_bandpass_request(&inf_time).is_err());

        for bad_freq in [
            BandpassFrequencyInterval::Channels(f64::NAN),
            BandpassFrequencyInterval::Channels(f64::INFINITY),
            BandpassFrequencyInterval::Hertz(0.0),
            BandpassFrequencyInterval::Hertz(-1.0e6),
            BandpassFrequencyInterval::Hertz(f64::INFINITY),
        ] {
            let mut req = valid_request(PathBuf::from("out.bcal"));
            req.frequency_interval = Some(bad_freq);
            assert!(validate_bandpass_request(&req).is_err(), "{bad_freq:?}");
        }

        let mut nan_snr = valid_request(PathBuf::from("out.bcal"));
        nan_snr.cuts.as_mut().unwrap().min_snr = f32::NAN;
        assert!(validate_bandpass_request(&nan_snr).is_err());

        let mut inf_edge = valid_request(PathBuf::from("out.bcal"));
        inf_edge.cuts.as_mut().unwrap().mask_edge_percent = f32::INFINITY;
        assert!(validate_bandpass_request(&inf_edge).is_err());
    }

    #[test]
    fn validate_output_not_overlapping_ms_rejects_same_and_nested_paths() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("input.ms");
        std::fs::create_dir_all(&ms_path).unwrap();
        assert!(validate_output_not_overlapping_ms(&ms_path, &ms_path).is_err());
        assert!(validate_output_not_overlapping_ms(&ms_path, &ms_path.join("out.bcal")).is_err());
        assert!(validate_output_not_overlapping_ms(&ms_path, &dir.path().join("out.bcal")).is_ok());
    }

    #[test]
    fn solve_bandpass_group_rejects_mismatched_channel_graphs() {
        let mut group = SolveAccumulator::new(0, 0, 0);
        group.solution_channels = 2;
        let request = valid_request(PathBuf::from("out.bcal"));
        let err = solve_bandpass_group(
            &group,
            &BTreeSet::from([0, 1]),
            0,
            &request,
            GainSolveMode::AmplitudePhase,
            (false, false),
            SolveControl::default(),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            BandpassSolveError::UnsupportedParameterShape { .. }
        ));
    }
}
