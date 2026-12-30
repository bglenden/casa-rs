// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `concat` task over the observation boundary and physical MSv2 tables.
//!
//! Inputs are ordered by their earliest integration across MSv2 and MSv4
//! stores, their weights travel with them, and an existing destination is the
//! first input (keeping or enforcing its format). Publication uses staged
//! replacement; input stores stay read-only.

#[cfg(all(unix, feature = "msv4"))]
mod msv4;
mod physical;

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use casa_core::measures::EpochView;
use casa_core::measures::MjdHighPrec;
use casa_core::quanta::{Quantity, Unit};
use casa_observation::{MergeTolerance, ObservationError};
use ndarray::ArrayView1;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, HistoryRow, Loss, LossKind,
    PaddingRows, default_memory_bytes,
};
use casa_ms::observation_io::{OpenOptions, is_msv4_store};

const SECONDS_PER_DAY: f64 = 86_400.0;

/// Maximum lockstep read batch size for MSv2 concatenation (`64 MiB`).
///
/// Larger batches amortize per-batch row/metadata reads and tiled writes.
/// Scaling by `memory_bytes / 16` (floored at the previous `16 MiB` when
/// `memory_bytes / 8` allows) keeps `CreationPlan`'s writing charge — which
/// includes `stored_weights` scratch at ~2.6×–3.8× visibility payload — well
/// below the admitted budget so tiled MAIN writers stay band-buffered.
const CONCAT_BATCH_BYTES: usize = 64 << 20;
const CONCAT_BATCH_MIN_CAP_BYTES: usize = 16 << 20;

pub(super) fn concat_batch_bytes(memory_bytes: usize) -> usize {
    (memory_bytes / 16)
        .max(CONCAT_BATCH_MIN_CAP_BYTES)
        .min(memory_bytes / 8)
        .min(CONCAT_BATCH_BYTES)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConcatFormat {
    Msv2,
    Msv4,
}

/// CASA's nine task arguments plus `outformat`, after its scalar/list coercions.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ConcatRequest {
    /// MeasurementSets to combine, in any chronological order.
    pub vis: Vec<PathBuf>,
    /// New output, or existing MeasurementSet to append to.
    pub concatvis: PathBuf,
    /// Spectral-window matching tolerance; empty means 1 Hz.
    pub freqtol: Value,
    /// Field matching tolerance; empty means 1 mas.
    pub dirtol: Value,
    /// Field-name matching, outside this simulation subset.
    pub respectname: bool,
    /// Global row sorting, outside this simulation subset.
    pub timesort: bool,
    /// Carry pointing; false deliberately empties the output table.
    pub copypointing: bool,
    /// Positive per-input weight factors, or empty for all ones.
    pub visweightscale: Vec<f64>,
    /// MSv2 field names or IDs whose ephemerides must be joined.
    pub forcesingleephemfield: Value,
    /// Output MeasurementSet format (`""`, `msv2`, or `msv4`).
    #[serde(default)]
    pub outformat: String,
}

/// What the task wrote, without retaining scientific payload in its reply.
#[derive(Debug, Serialize, JsonSchema)]
pub struct ConcatReport {
    /// Published output MeasurementSet.
    pub concatvis: PathBuf,
    /// Actual chronological inputs, including an existing destination.
    pub inputs: Vec<PathBuf>,
    /// Rows written.
    pub rows: usize,
    /// Visibility samples read, including padding omitted from the output.
    pub samples: usize,
    /// Batches of the primary data group, or input tables for a physical merge.
    pub batches: usize,
    /// Deliberate defaulting and history handling reported by the writer.
    pub notices: Vec<String>,
}

/// Concatenate MeasurementSets across MSv2 and MSv4 through the shared boundary.
///
/// All arguments and losses are checked before writing. New outputs publish
/// atomically, and appending holds the destination lock through replacement.
///
/// # Errors
///
/// Invalid arguments, unsupported behavior (named with #939 or #1055),
/// unrepresentable inputs, insufficient resources, or a storage/locking/publication
/// failure.
pub fn concat(request: &ConcatRequest) -> Result<ConcatReport, ObservationError> {
    run(request, default_memory_bytes()?, true)
}

/// As [`concat()`], within the composing application's memory limit in bytes.
///
/// This lets simulation tasks keep concatenation inside their admitted run
/// policy. It uses only the budgeted observation writer. Physical MSv2
/// merges with non-gridded rows require the standalone task.
///
/// # Errors
/// The validation, admission and publication errors of [`concat()`].
pub fn concat_with_memory(
    request: &ConcatRequest,
    memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    run(request, memory_bytes, false)
}

fn run(
    request: &ConcatRequest,
    memory_bytes: usize,
    standalone: bool,
) -> Result<ConcatReport, ObservationError> {
    validate(request)?;
    let target_format = resolve_format(request)?;
    let physical = standalone
        && target_format == ConcatFormat::Msv2
        && request.vis.iter().all(|path| !is_msv4_store(path));
    if !physical && request.forcesingleephemfield != "" {
        return Err(invalid(
            "forcesingleephemfield requires physical MSv2 inputs and output (#2782)",
        ));
    }
    let tolerance = MergeTolerance {
        frequency_hz: tolerance(&request.freqtol, "freqtol", "Hz", 1.0)?,
        direction_rad: tolerance(
            &request.dirtol,
            "dirtol",
            "rad",
            std::f64::consts::PI / 648_000_000.0,
        )?,
        ..MergeTolerance::default()
    };
    if target_format == ConcatFormat::Msv4 {
        let (output, inputs) = validate_paths(request)?;
        return write_msv4_dispatch(request, inputs, output, tolerance, memory_bytes);
    }
    let mut ranges = std::collections::BTreeMap::new();
    let inputs = ordered_inputs(request, memory_bytes, physical.then_some(&mut ranges))?;
    if physical && physical::required(request, &inputs, &ranges)? {
        return physical::write(request, &inputs, tolerance);
    }
    write_msv2(request, inputs, tolerance, memory_bytes, physical)
}

fn write_msv2(
    request: &ConcatRequest,
    inputs: Vec<CreationInput>,
    tolerance: MergeTolerance,
    memory_bytes: usize,
    physical: bool,
) -> Result<ConcatReport, ObservationError> {
    let has_msv4_input = inputs.iter().any(|input| is_msv4_store(&input.path));
    let history = HistoryRow {
        time_s: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| invalid(e.to_string()))?
            .as_secs_f64()
            + 40_587.0 * SECONDS_PER_DAY,
        observation: -1,
        message: "MeasurementSets concatenated".into(),
        priority: "NORMAL".into(),
        origin: "concat".into(),
        application: "casa-rs".into(),
        parameters: vec![serde_json::to_string(request).map_err(|e| invalid(e.to_string()))?],
        command: Vec::new(),
    };
    let options = CreationOptions {
        copy_pointing: request.copypointing,
        data_groups: None,
        // Inspect individual losses below before allowing publication.
        accept: LossKind::ALL.to_vec(),
        batch_bytes: concat_batch_bytes(memory_bytes),
        memory_bytes,
        padding: PaddingRows::Omitted,
        tolerance,
        history: vec![history],
        creation_date: String::new(),
    };
    let destination = if request.concatvis.exists() {
        Destination::Replace(request.concatvis.clone())
    } else {
        Destination::New(request.concatvis.clone())
    };
    // A physical MSv2 can represent irregular integration intervals, frame
    // references and receptor products outside the regular observation grid.
    // Only switch writers at admission, never after a write or an I/O failure.
    let plan = match CreationPlan::new(&inputs, &options, destination) {
        Err(ObservationError::Unsupported { .. }) if physical => {
            return physical::write(request, &inputs, options.tolerance);
        }
        result => result?,
    };
    if physical && plan.losses().contains(&Loss::FlagCategories) {
        drop(plan);
        return physical::write(request, &inputs, options.tolerance);
    }
    check_concat_losses(plan.losses(), has_msv4_input, false, request.copypointing)?;
    let report = plan.write()?;
    Ok(ConcatReport {
        concatvis: request.concatvis.clone(),
        inputs: inputs.into_iter().map(|i| i.path).collect(),
        rows: report.rows,
        samples: report.samples,
        batches: report.batches,
        notices: report.losses.iter().map(ToString::to_string).collect(),
    })
}

#[cfg(all(unix, feature = "msv4"))]
fn write_msv4_dispatch(
    request: &ConcatRequest,
    inputs: Vec<CreationInput>,
    existing_output: Option<PathBuf>,
    tolerance: MergeTolerance,
    memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    msv4::write_msv4(request, inputs, existing_output, tolerance, memory_bytes)
}

#[cfg(not(all(unix, feature = "msv4")))]
fn write_msv4_dispatch(
    _request: &ConcatRequest,
    _inputs: Vec<CreationInput>,
    _existing_output: Option<PathBuf>,
    _tolerance: MergeTolerance,
    _memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    Err(ObservationError::Unsupported {
        what: "MSv4 concat requires casa-mstransform's msv4 feature on Unix",
    })
}

fn resolve_format(request: &ConcatRequest) -> Result<ConcatFormat, ObservationError> {
    let requested = request.outformat.trim().to_ascii_lowercase();
    let existing = request.concatvis.exists().then(|| {
        if is_msv4_store(&request.concatvis) {
            ConcatFormat::Msv4
        } else {
            ConcatFormat::Msv2
        }
    });
    match (requested.as_str(), existing) {
        ("", Some(fmt)) => Ok(fmt),
        ("", None) | ("msv2", None) => Ok(ConcatFormat::Msv2),
        ("msv4", None) => Ok(ConcatFormat::Msv4),
        ("msv2", Some(ConcatFormat::Msv2)) => Ok(ConcatFormat::Msv2),
        ("msv4", Some(ConcatFormat::Msv4)) => Ok(ConcatFormat::Msv4),
        ("msv2", Some(ConcatFormat::Msv4)) => Err(invalid(
            "outformat: existing concatvis is an MSv4 processing set; pass outformat='msv4' or '' to append",
        )),
        ("msv4", Some(ConcatFormat::Msv2)) => Err(invalid(
            "outformat: existing concatvis is an MSv2 MeasurementSet; pass outformat='msv2' or '' to append",
        )),
        (other, _) => Err(invalid(format!(
            "outformat: unsupported value {other:?}; expected '', msv2, or msv4"
        ))),
    }
}

fn validate(request: &ConcatRequest) -> Result<(), ObservationError> {
    if request.vis.is_empty() || request.concatvis.as_os_str().is_empty() {
        return Err(invalid("vis and concatvis must name MeasurementSets"));
    }
    if request.respectname || request.timesort {
        return Err(invalid(
            "respectname and timesort outside the simulation subset (#939)",
        ));
    }
    if !request.visweightscale.is_empty() && request.visweightscale.len() != request.vis.len() {
        return Err(invalid("visweightscale must have one factor per input"));
    }
    if request
        .visweightscale
        .iter()
        .any(|&s| !(s as f32).is_finite() || (s as f32) <= 0.0)
    {
        return Err(invalid(
            "visweightscale factors must be finite and positive; zero has inconsistent CASA behavior (#939)",
        ));
    }
    Ok(())
}

fn validate_paths(
    request: &ConcatRequest,
) -> Result<(Option<PathBuf>, Vec<CreationInput>), ObservationError> {
    let output = if request.concatvis.exists() {
        Some(std::fs::canonicalize(&request.concatvis).map_err(|e| invalid(e.to_string()))?)
    } else {
        None
    };
    let parent = request
        .concatvis
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let dest = parent
        .canonicalize()
        .map_err(|e| invalid(e.to_string()))?
        .join(
            request
                .concatvis
                .file_name()
                .ok_or_else(|| invalid("concatvis must name a MeasurementSet"))?,
        );
    let mut inputs: Vec<CreationInput> = Vec::with_capacity(request.vis.len());
    for (index, path) in request.vis.iter().enumerate() {
        let path =
            std::fs::canonicalize(path).map_err(|e| invalid(format!("{}: {e}", path.display())))?;
        if inputs.iter().any(|input| input.path == path) {
            return Err(invalid("vis repeats a MeasurementSet"));
        }
        if path != dest && (dest.starts_with(&path) || path.starts_with(&dest)) {
            return Err(invalid("concatvis and vis cannot be nested"));
        }
        inputs.push(CreationInput {
            path,
            weight_scale: request.visweightscale.get(index).copied().unwrap_or(1.0),
        });
    }
    Ok((output, inputs))
}

fn ordered_inputs(
    request: &ConcatRequest,
    budget: usize,
    mut ranges: Option<&mut std::collections::BTreeMap<PathBuf, casa_ms::MeasurementSetTimeRange>>,
) -> Result<Vec<CreationInput>, ObservationError> {
    let (output, inputs) = validate_paths(request)?;
    let mut timed = Vec::with_capacity(inputs.len());
    for input in inputs {
        let time = if let Some(ranges) = ranges.as_deref_mut() {
            let range = physical::time_range(&input.path)?;
            let time = range.min_seconds;
            ranges.insert(input.path.clone(), range);
            time
        } else {
            earliest(&input.path, budget)?
        };
        timed.push((time, input));
    }
    timed.sort_by(|a, b| a.0.total_cmp(&b.0));
    if let Some(output) = output {
        if let Some(index) = timed.iter().position(|(_, input)| input.path == output) {
            if index != 0 {
                return Err(invalid(
                    "concatvis included in vis must be the chronologically first input",
                ));
            }
        } else {
            if let Some(ranges) = ranges {
                ranges.insert(output.clone(), physical::time_range(&output)?);
            }
            timed.insert(0, (f64::NEG_INFINITY, CreationInput::new(output)));
        }
    }
    Ok(timed.into_iter().map(|(_, input)| input).collect())
}

fn earliest(path: &Path, budget: usize) -> Result<f64, ObservationError> {
    let mut ledger = casa_ms::observation_io::creation::Ledger::new(budget);
    let (observation, kept): (Box<dyn casa_observation::Observation>, usize) =
        if is_msv4_store(path) {
            #[cfg(all(unix, feature = "msv4"))]
            {
                let mut granted = 0;
                let obs = casa_ms::observation_io::Msv4Observation::open_granted(
                    path,
                    &OpenOptions::default(),
                    &mut |total| {
                        if total > granted {
                            ledger.admit("concat input ordering", total - granted)?;
                            granted = total;
                        }
                        Ok(())
                    },
                )?;
                let kept = obs.held_bytes();
                ledger.trim("concat input ordering", granted, kept)?;
                (Box::new(obs), kept)
            }
            #[cfg(not(all(unix, feature = "msv4")))]
            {
                return Err(ObservationError::Unsupported {
                    what: "an MSv4 store without casa-mstransform's msv4 feature on Unix",
                });
            }
        } else {
            #[cfg(unix)]
            {
                let mut granted = 0;
                let obs = casa_ms::observation_io::Msv2Observation::open_granted(
                    path,
                    &OpenOptions::default(),
                    &mut |total| {
                        if total > granted {
                            ledger.admit("concat input ordering", total - granted)?;
                            granted = total;
                        }
                        Ok(())
                    },
                )?;
                let kept = obs.retained_bytes();
                ledger.trim("concat input ordering", granted, kept)?;
                (Box::new(obs), kept)
            }
            #[cfg(not(unix))]
            {
                let obs = casa_ms::observation_io::Msv2Observation::open_with(
                    path,
                    &OpenOptions::default(),
                )?;
                let kept = obs.retained_bytes();
                ledger.admit("concat input ordering", kept)?;
                (Box::new(obs), kept)
            }
        };
    let result = earliest_of(observation.as_ref(), &mut ledger);
    ledger.release(kept);
    result
}

pub(super) fn earliest_of(
    observation: &dyn casa_observation::Observation,
    ledger: &mut casa_ms::observation_io::creation::Ledger,
) -> Result<f64, ObservationError> {
    let catalogue = observation.catalogue();
    let mut earliest: Option<f64> = None;
    for id in catalogue.partition_ids() {
        let entry = catalogue.partition(id);
        let Some(group) = entry.data_groups.first() else {
            continue;
        };
        let weights_only = casa_observation::Roles {
            values: false,
            flags: false,
            uvw: false,
            ..casa_observation::Roles::PAYLOAD
        };
        let sizing = casa_ms::observation_io::creation::lockstep::Sizing::of(
            observation,
            id,
            std::slice::from_ref(&group.name),
            weights_only,
        )?;
        let required = casa_ms::observation_io::creation::grid_bytes(
            sizing.times(),
            sizing.samples_per_time(),
        );
        let grid = ledger.during("concat input ordering grid", required, |_| {
            observation.grid(id, &group.name)
        })?;
        let Some(offset_s) = grid.times_s.first().copied() else {
            continue;
        };
        let mjd0 = MjdHighPrec::new(0.0, 0.0);
        let time = EpochView::new(
            grid.time_scale,
            grid.time_origin,
            ArrayView1::from(&[offset_s]),
        )
        .seconds_since(0, mjd0);
        earliest = Some(earliest.map_or(time, |known| known.min(time)));
    }
    earliest.ok_or_else(|| invalid("concat input has no integrations"))
}

fn tolerance(value: &Value, name: &str, unit: &str, default: f64) -> Result<f64, ObservationError> {
    if value.as_str() == Some("") {
        return Ok(default);
    }
    let quantity = if let Some(text) = value.as_str() {
        Quantity::read(text).map_err(|e| invalid(format!("{name}: {e}")))?
    } else if let (Some(value), Some(unit)) = (value["value"].as_f64(), value["unit"].as_str()) {
        Quantity::new(value, unit).map_err(|e| invalid(format!("{name}: {e}")))?
    } else {
        return Err(invalid(format!(
            "{name} must be a frequency/direction quantity"
        )));
    };
    let converted = quantity
        .get_value_in(&Unit::new(unit).map_err(|e| invalid(e.to_string()))?)
        .map_err(|e| invalid(format!("{name}: {e}")))?;
    if !converted.is_finite() || converted < 0.0 {
        return Err(invalid(format!("{name} must be finite and non-negative")));
    }
    if (converted - default).abs() > default * 1.0e-12 {
        return Err(invalid(format!(
            "non-default {name} is outside the simulation subset (#939)"
        )));
    }
    Ok(converted)
}

pub(crate) fn invalid(message: impl Into<String>) -> ObservationError {
    ObservationError::InvalidRequest {
        reason: message.into(),
    }
}

pub(super) fn check_concat_losses(
    losses: &[Loss],
    allow_msv4_source_losses: bool,
    destination_is_msv4: bool,
    copypointing: bool,
) -> Result<(), ObservationError> {
    let unsupported: Vec<_> = losses
        .iter()
        .filter(|loss| match loss {
            Loss::Defaulted(_) => false,
            Loss::Table(name) if matches!(name.as_str(), "HISTORY" | "SORTED_TABLE") => false,
            Loss::Column(col)
                if matches!(
                    col.as_str(),
                    "OBSERVATION LOG" | "OBSERVATION SCHEDULE" | "OBSERVATION SCHEDULE_TYPE"
                ) =>
            {
                false
            }
            Loss::Table(_)
                if (allow_msv4_source_losses || destination_is_msv4) && !copypointing =>
            {
                false
            }
            Loss::SigmaDerived if allow_msv4_source_losses => false,
            Loss::Column(_) if allow_msv4_source_losses => false,
            Loss::Sigma | Loss::UnusedAntennas(_) | Loss::DataGroup(_) if destination_is_msv4 => {
                false
            }
            Loss::Table(name)
                if destination_is_msv4 && matches!(name.as_str(), "SOURCE" | "PROCESSOR") =>
            {
                false
            }
            Loss::Column(col)
                if destination_is_msv4
                    && matches!(
                        col.as_str(),
                        "SOURCE SOURCE_MODEL" | "STATE SUB_SCAN, CAL, LOAD, SIG and REF"
                    ) =>
            {
                false
            }
            _ => true,
        })
        .map(ToString::to_string)
        .collect();
    if !unsupported.is_empty() {
        return Err(invalid(format!(
            "concat cannot preserve {}; outside the simulation subset (#939)",
            unsupported.join("; ")
        )));
    }
    Ok(())
}
