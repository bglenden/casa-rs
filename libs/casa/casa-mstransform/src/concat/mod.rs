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
    let concatvis = clean_destination(&request.concatvis)?;
    let (target_format, destination_exists) = resolve_format(request, &concatvis)?;
    let physical = standalone
        && target_format == ConcatFormat::Msv2
        && request.vis.iter().all(|path| !is_msv4_store(path));
    if !physical && has_forced_ephem_fields(&request.forcesingleephemfield) {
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
        let (output, inputs) = validate_paths(request, &concatvis, destination_exists)?;
        return write_msv4_dispatch(request, &concatvis, inputs, output, tolerance, memory_bytes);
    }
    let mut ranges = std::collections::BTreeMap::new();
    let inputs = ordered_inputs(
        request,
        &concatvis,
        destination_exists,
        memory_bytes,
        physical.then_some(&mut ranges),
    )?;
    if physical && physical::required(request, &inputs, &ranges)? {
        return physical::write(request, &concatvis, destination_exists, &inputs, tolerance);
    }
    write_msv2(
        request,
        &concatvis,
        destination_exists,
        inputs,
        tolerance,
        memory_bytes,
        physical,
    )
}

fn write_msv2(
    request: &ConcatRequest,
    concatvis: &Path,
    destination_exists: bool,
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
    let destination = if destination_exists {
        Destination::Replace(concatvis.to_path_buf())
    } else {
        Destination::New(concatvis.to_path_buf())
    };
    // A physical MSv2 can represent irregular integration intervals, frame
    // references and receptor products outside the regular observation grid.
    // Only switch writers at admission, never after a write or an I/O failure.
    let plan = match CreationPlan::new(&inputs, &options, destination) {
        Err(ObservationError::Unsupported { .. }) if physical => {
            return physical::write(
                request,
                concatvis,
                destination_exists,
                &inputs,
                options.tolerance,
            );
        }
        result => result?,
    };
    if physical && plan.losses().iter().any(physical::requires_physical_loss) {
        drop(plan);
        return physical::write(
            request,
            concatvis,
            destination_exists,
            &inputs,
            options.tolerance,
        );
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
    concatvis: &Path,
    inputs: Vec<CreationInput>,
    existing_output: Option<PathBuf>,
    tolerance: MergeTolerance,
    memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    msv4::write_msv4(
        request,
        concatvis,
        inputs,
        existing_output,
        tolerance,
        memory_bytes,
    )
}

#[cfg(not(all(unix, feature = "msv4")))]
fn write_msv4_dispatch(
    _request: &ConcatRequest,
    _concatvis: &Path,
    _inputs: Vec<CreationInput>,
    _existing_output: Option<PathBuf>,
    _tolerance: MergeTolerance,
    _memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    Err(ObservationError::Unsupported {
        what: "MSv4 concat requires casa-mstransform's msv4 feature on Unix",
    })
}

pub(super) fn has_forced_ephem_fields(selection: &Value) -> bool {
    !matches!(
        selection,
        Value::String(text) if text.is_empty()
    ) && !matches!(selection, Value::Array(items) if items.is_empty())
}

#[cfg(unix)]
fn clean_destination(path: &Path) -> Result<PathBuf, ObservationError> {
    use std::os::unix::ffi::OsStrExt;
    let mut bytes = path.as_os_str().as_bytes();
    while bytes.len() > 1 && bytes.ends_with(b"/") {
        bytes = &bytes[..bytes.len() - 1];
    }
    if bytes.is_empty()
        || bytes == b"/"
        || bytes == b"."
        || bytes == b".."
        || bytes.ends_with(b"/.")
        || bytes.ends_with(b"/..")
    {
        return Err(invalid("concatvis must name a MeasurementSet"));
    }
    let cleaned = PathBuf::from(std::ffi::OsStr::from_bytes(bytes));
    if cleaned.file_name().is_none() {
        return Err(invalid("concatvis must name a MeasurementSet"));
    }
    Ok(cleaned)
}

#[cfg(not(unix))]
fn clean_destination(path: &Path) -> Result<PathBuf, ObservationError> {
    if path.as_os_str().is_empty() || path.file_name().is_none() {
        return Err(invalid("concatvis must name a MeasurementSet"));
    }
    Ok(path.to_path_buf())
}

fn inspect_existing_destination(
    concatvis: &Path,
) -> Result<Option<ConcatFormat>, ObservationError> {
    let meta = match std::fs::symlink_metadata(concatvis) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(invalid(format!("{}: {err}", concatvis.display()))),
    };
    if meta.file_type().is_symlink() {
        return Err(invalid(format!(
            "{} is not a MeasurementSet to replace: it is a link",
            concatvis.display()
        )));
    }
    if !meta.is_dir() || !casa_ms::observation_io::is_measurement_set(concatvis) {
        return Err(invalid(format!(
            "{} is not a MeasurementSet to replace",
            concatvis.display()
        )));
    }
    Ok(Some(if is_msv4_store(concatvis) {
        ConcatFormat::Msv4
    } else {
        ConcatFormat::Msv2
    }))
}

fn resolve_format(
    request: &ConcatRequest,
    concatvis: &Path,
) -> Result<(ConcatFormat, bool), ObservationError> {
    let requested = request.outformat.trim().to_ascii_lowercase();
    if !matches!(requested.as_str(), "" | "msv2" | "msv4") {
        return Err(invalid(format!(
            "outformat: unsupported value {requested:?}; expected '', msv2, or msv4"
        )));
    }
    let existing = inspect_existing_destination(concatvis)?;
    let target = match (requested.as_str(), existing) {
        ("", Some(fmt)) => fmt,
        ("", None) | ("msv2", None) => ConcatFormat::Msv2,
        ("msv4", None) => ConcatFormat::Msv4,
        ("msv2", Some(ConcatFormat::Msv2)) => ConcatFormat::Msv2,
        ("msv4", Some(ConcatFormat::Msv4)) => ConcatFormat::Msv4,
        ("msv2", Some(ConcatFormat::Msv4)) => {
            return Err(invalid(
                "outformat: existing concatvis is an MSv4 processing set; pass outformat='msv4' or '' to append",
            ));
        }
        ("msv4", Some(ConcatFormat::Msv2)) => {
            return Err(invalid(
                "outformat: existing concatvis is an MSv2 MeasurementSet; pass outformat='msv2' or '' to append",
            ));
        }
        _ => unreachable!("requested validated above"),
    };
    Ok((target, existing.is_some()))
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
    concatvis: &Path,
    destination_exists: bool,
) -> Result<(Option<PathBuf>, Vec<CreationInput>), ObservationError> {
    let output = if destination_exists {
        Some(std::fs::canonicalize(concatvis).map_err(|e| invalid(e.to_string()))?)
    } else {
        None
    };
    let parent = concatvis
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let dest = parent
        .canonicalize()
        .map_err(|e| invalid(e.to_string()))?
        .join(
            concatvis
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
    concatvis: &Path,
    destination_exists: bool,
    budget: usize,
    mut ranges: Option<&mut std::collections::BTreeMap<PathBuf, casa_ms::MeasurementSetTimeRange>>,
) -> Result<Vec<CreationInput>, ObservationError> {
    let (output, inputs) = validate_paths(request, concatvis, destination_exists)?;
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
        if !time.is_finite() {
            return Err(invalid("concat input has non-finite integration time"));
        }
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

fn is_pointing_table_loss(name: &str) -> bool {
    matches!(name, "POINTING" | "pointing_xds")
        || name.starts_with("POINTING ")
        || name.starts_with("pointing_xds ")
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
            Loss::Table(name)
                if (allow_msv4_source_losses || destination_is_msv4)
                    && !copypointing
                    && is_pointing_table_loss(name) =>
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

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue};
    use casa_ms::MeasurementSet;
    use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
    use serde_json::json;

    fn unpack_concat_fixtures() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        tar::Archive::new(flate2::read::GzDecoder::new(
            &include_bytes!(
                "../../../../casacore/casa-ms/tests/fixtures/concat/concat_inputs.tar.gz"
            )[..],
        ))
        .unpack(root.path())
        .unwrap();
        let a = root.path().join("seven.ms");
        let b = root.path().join("twelve.ms");
        (root, a, b)
    }

    fn base_request(vis: Vec<PathBuf>, concatvis: PathBuf) -> ConcatRequest {
        ConcatRequest {
            vis,
            concatvis,
            freqtol: json!(""),
            dirtol: json!(""),
            respectname: false,
            timesort: false,
            copypointing: true,
            visweightscale: vec![],
            forcesingleephemfield: json!(""),
            outformat: String::new(),
        }
    }

    fn attach_syscal(path: &Path, ant: i32, spw: i32) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("ANTENNA_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("SPECTRAL_WINDOW_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "ANTENNA_ID",
                    casa_core::Value::Scalar(ScalarValue::Int32(ant)),
                ),
                RecordField::new(
                    "SPECTRAL_WINDOW_ID",
                    casa_core::Value::Scalar(ScalarValue::Int32(spw)),
                ),
                RecordField::new("TIME", casa_core::Value::Scalar(ScalarValue::Float64(1.0))),
            ]))
            .unwrap();
        table.save(TableOptions::new(path.join("SYSCAL"))).unwrap();
        let mut main = Table::open(TableOptions::new(path)).unwrap();
        main.keywords_mut()
            .upsert("SYSCAL", casa_core::Value::table_ref("././SYSCAL"));
        main.save_keywords_atomically(path).unwrap();
    }

    #[test]
    fn check_concat_losses_only_exempts_pointing_tables_when_copypointing_false() {
        for pointing in [
            Loss::Table("POINTING".into()),
            Loss::Table("POINTING rows beyond every partition".into()),
            Loss::Table("pointing_xds".into()),
            Loss::Table("pointing_xds POINTING_TARGET".into()),
        ] {
            check_concat_losses(std::slice::from_ref(&pointing), true, false, false).unwrap();
            check_concat_losses(&[pointing], false, true, false).unwrap();
        }
        for non_pointing in [
            Loss::Table("WEATHER".into()),
            Loss::Table("SYSCAL".into()),
            Loss::Table("FLAG_CMD".into()),
            Loss::Table("ASDM_ANTENNA".into()),
            Loss::Table("weather_xds".into()),
            Loss::Table("system_calibration_xds".into()),
        ] {
            assert!(
                check_concat_losses(std::slice::from_ref(&non_pointing), false, true, false)
                    .is_err(),
                "{non_pointing} must not be swallowed when copypointing=false"
            );
            assert!(
                check_concat_losses(&[non_pointing], true, false, false).is_err(),
                "MSv4 source + copypointing=false must not swallow non-pointing table loss"
            );
        }
    }

    #[test]
    fn concat_rejects_symlinks_non_ms_and_dot_destinations_up_front() {
        let (root, a, b) = unpack_concat_fixtures();

        // Non-MS regular file and empty directory must not be mislabeled as MSv2.
        let file = root.path().join("plain.txt");
        std::fs::write(&file, b"not an ms").unwrap();
        let mut req = base_request(vec![a.clone(), b.clone()], file);
        req.outformat = "msv4".into();
        let err = concat(&req).unwrap_err().to_string();
        assert!(err.contains("is not a MeasurementSet to replace"), "{err}");

        let empty_dir = root.path().join("empty_dir");
        std::fs::create_dir(&empty_dir).unwrap();
        req.concatvis = empty_dir;
        let err = concat(&req).unwrap_err().to_string();
        assert!(err.contains("is not a MeasurementSet to replace"), "{err}");

        // Path ending in /. is rejected cleanly.
        req.outformat.clear();
        req.concatvis = root.path().join("out.ms/.");
        assert!(concat(&req).is_err());

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let dangling = root.path().join("dangling.ms");
            symlink(root.path().join("missing_target"), &dangling).unwrap();
            req.concatvis = dangling.clone();
            let err = concat(&req).unwrap_err().to_string();
            assert!(err.contains("is a link"), "{err}");
            assert!(std::fs::symlink_metadata(&dangling).is_ok());

            // Trailing slash on a symlink must still be caught as a link.
            let live = root.path().join("live_link.ms");
            symlink(&a, &live).unwrap();
            req.concatvis = PathBuf::from(format!("{}/", live.display()));
            let err = concat(&req).unwrap_err().to_string();
            assert!(err.contains("is a link"), "{err}");
        }
    }

    #[test]
    fn regular_grid_syscal_routes_to_physical_and_refuses_asymmetric_donor() {
        let (root, a, b) = unpack_concat_fixtures();
        attach_syscal(&a, 0, 0);
        attach_syscal(&b, 0, 0);
        let out = root.path().join("with_syscal.ms");
        let req = base_request(vec![a, b], out.clone());
        let report = concat(&req).unwrap();
        assert!(report.rows > 0);
        let syscal = Table::open(TableOptions::new(out.join("SYSCAL"))).unwrap();
        assert_eq!(syscal.row_count(), 2);

        // Asymmetric donor SYSCAL (absent on earlier input) must be refused instead of dropped.
        let (root2, a2, b2) = unpack_concat_fixtures();
        let t_a = physical::time_range(&a2).unwrap().min_seconds;
        let t_b = physical::time_range(&b2).unwrap().min_seconds;
        let later = if t_a <= t_b { &b2 } else { &a2 };
        attach_syscal(later, 0, 0);
        let out2 = root2.path().join("asym_syscal.ms");
        let req2 = base_request(vec![a2, b2], out2.clone());
        let err = concat(&req2).unwrap_err().to_string();
        assert!(err.contains("cannot preserve donor SYSCAL"), "{err}");
        assert!(!out2.exists());
    }

    #[test]
    fn empty_forcesingleephemfield_list_is_noop_for_non_physical_concat() {
        let (root, a, b) = unpack_concat_fixtures();
        let out = root.path().join("empty_ephem.ms");
        let mut req = base_request(vec![a, b], out.clone());
        req.forcesingleephemfield = json!([]);
        let report = concat_with_memory(&req, 256 << 20).unwrap();
        assert_eq!(MeasurementSet::open(&out).unwrap().row_count(), report.rows);
    }
}
